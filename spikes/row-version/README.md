# Spike: Row-Versioned Convert-on-Read vs Eager Startup Migration (`spikes/row-version`)

Throwaway measurement harness answering **"Can state conversion stay off the restart path?"** after `q-storage-fit` observed a `53.6 s` converting start at `100x`.

Compares **eager startup migration** against **row-versioned convert-on-read** (`lazy-writeback` and `lazy-readonly`) with one subject kind (`Task`) behind by one schema version, using real `cc_unichat.log` decode, encode, schema, and `MIGRATE` logic on generated temporary SQLite copies only.

## Usage

```bash
# Tiny fast smoke check (~2 s): 2,400 subjects (29 open), all 3 modes + parity + fail-fast + input preservation
spikes/row-version/run --smoke

# Full measurement run (1x / 10x / 100x up to 2.4M subjects with 29k open at 100x)
spikes/row-version/run
```

Optional flags (passed through to `bench.py`):
- `--scales smoke|1x,10x,100x`
- `--old-fraction FLOAT` (fraction of `Task` rows behind at v1; default `1.0` -> `30.0%` of all subjects)
- `--drain-batch INT` (rows per background drain transaction; default `1000`)
- `--reads INT` (closed behind `Task` IDs sampled per mode; default `200` for `--smoke`, `500` for full)
- `--repeats INT` (repeated read passes over sampled IDs; default `3` for `--smoke`, `5` for full)
- `--seed INT` (deterministic RNG seed; default `20261216`)

## What One Run Does

1. **Isolates environment**: `run` creates a temporary `XDG_STATE_HOME`, `XDG_CONFIG_HOME`, and `TMPDIR`, unsets `CCU_URL`/`CCU_RUN`, and cleans up all temporary files on exit. No live daemon state, private data, network, or side effects are touched.
2. **Generates pristine synthetic SQLite inputs**: builds deterministic databases at `1x` (`24,000` subjects, `290` open), `10x` (`240,000` subjects, `2,900` open), and `100x` (`2,400,000` subjects, `29,000` open) — or `smoke` (`2,400` subjects, `29` open) — across 10 real `cc_unichat` `Subject` subclasses (`Run`, `Task`, `Post`, `Decision`, `Ask`, `Record`, `Page`, `Change`, `Lane`, `Heard`) encoded with real `cc_unichat.log.row()`. Rows are interleaved in shuffled 400-row cycles across `rowid`s so behind `Task` rows (`30.0%` of subjects) span the full B-tree, with open subjects placed in the recent tail of each kind. Each input DB is finalized, hashed (SHA-256), and marked read-only (`0444`).
3. **Verifies fail-fast migration validation**: confirms that omitting a required `cc_unichat.log.MIGRATE` converter (`Task.rank`) raises `cc_unichat.log.StateError` with `0` SQLite changes.
4. **Runs three modes in separate fresh subprocesses** (each on its own writable copy of `input.db` in `WAL` + `synchronous=NORMAL` mode so process `VmRSS` / `VmHWM` peak memory is strictly isolated per mode):
   - **`eager`**: validates `log.MIGRATE`, converts every behind `Task` row (`row_version < 2`) via real `log.decode` + `log.row` in 10k-row streaming chunks inside one startup transaction, updates `state.schema`, and loads open subjects (`WHERE open = 1`) into RAM.
   - **`lazy-writeback`**: validates `log.MIGRATE`, loads only open subjects (`WHERE open = 1`), converts & persists behind open `Task` rows at startup while leaving closed behind rows at `row_version = 1`. First read of a closed behind row converts and commits it to `row_version = 2`; repeated reads hit `row_version = 2` with no migration or write. A bounded-batch background drain (`1,000` rows/tx) then converts all untouched behind rows and finalizes `state.schema`.
   - **`lazy-readonly`**: validates `log.MIGRATE`, loads only open subjects (`WHERE open = 1`) and converts behind open `Task` rows in memory with **0 SQLite writes** on the restart path. First read and pre-drain repeated reads convert closed behind rows in memory with **0 SQLite writes** (safe for read-only connections). A bounded-batch background drain then persists all conversions and finalizes `state.schema`, followed by post-drain repeated reads.
5. **Verifies exact parity and input preservation**:
   - Compares every decoded open subject at startup, every first/repeated/control read subject, and **every single row** across all `N` rows of `subjects` plus `state` metadata post-drain directly against `eager` (exact integer mismatch counts; fails non-zero if any mismatch occurs).
   - Re-hashes `input.db` after all modes finish to prove the input copy was preserved byte-for-byte.

## What One Run Prints

- **Header**: mode, host OS/CPU/Python/SQLite versions, behind subject kind (`Task`), old fraction (% of `Task` and % of all subjects), real `cc_unichat.log` hooks used, read sample size, and drain batch size.
- **Disclosed Synthetic Workload & Payload Sizes**: per scale, total & open subject counts, old total & old open counts, old `%`, input DB size (`MiB`), payload byte percentiles (`p50`/`mean`/`p95` in `B` across all subjects), `Task` v1->v2 mean payload bytes (`B`), generation time (`s`), and exact 1x per-kind breakdown.
- **Startup, Full Conversion Convergence, and Memory**: per `(scale, mode)`, startup time (`ms`/`s`), remaining behind rows after startup (count), background drain time (`ms`/`s`), total time until all conversions finish (`ms`/`s`), per-batch drain pause `p50`/`p99`/`max` (`ms`), steady RSS after startup (`MiB`), isolated process peak RSS `VmHWM` (`MiB`), and final DB+WAL size (`MiB`).
- **Closed Behind-Row Read Latency**: per `(scale, mode)`, `p50`/`p99`/`max` (`ms` per read) for first read, pre-drain repeated reads, post-drain repeated reads, and unaffected closed `Run` control reads (`p50` in `ms`).
- **Correctness, Parity vs Eager, Fail-Fast, and Input Preservation**: fail-fast `StateError` result, input DB SHA-256 preservation result, SQLite `EXPLAIN QUERY PLAN` lines confirming index use (`idx_subjects_open`, `idx_subjects_kind_ver`, PK lookup), and exact mismatch counts across open set, reads, post-drain SQLite rows, and `state` metadata.
- **Startup Speedup vs Eager**: ratio (`x faster`) for `lazy-writeback` and `lazy-readonly` at each scale.
- **Disclosed Assumptions** and **Costs This Synthetic Linux Run Cannot Establish for Mac** (APFS `F_FULLFSYNC`/WAL flush cost, cold APFS page cache & NVMe random I/O, Apple Silicon IPC vs x86_64 Linux VM, live concurrent writer/checkpoint contention, real `log-copy.db` payload skew/clustering, and launchd/process/socket restart overhead).
