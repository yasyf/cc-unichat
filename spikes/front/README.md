# Spike: Front Command Process vs Worker Pool (`spikes/front`)

Throwaway measurement harness comparing **1 command process** against **pools of 2 and 4** worker processes answering `inbox` reads while parsing real `ccu` writes and rendering dashboard snapshots over isolated local Unix-domain IPC.

## Usage

```bash
# Fast smoke check (< 15 s): exercises topologies 1, 2, 4 in both steady and burst phases
spikes/front/run --smoke

# Full bounded measurement run (~85 s across all 3 topologies)
spikes/front/run
```

Optional flags (passed through to `bench.py`): `--steady-s`, `--burst-s`, `--dashboard-rate`, `--tasks`, `--runs`, `--topologies`.

## What One Run Does

1. **Isolates environment**: `run` creates a temporary `XDG_STATE_HOME` and `XDG_CONFIG_HOME` and unsets `CCU_URL`/`CCU_RUN`, so no live daemon, config, or private data is ever read or touched.
2. **Generates synthetic state**: deterministically builds a 520-task / 800-run active drive (`1,695` synthetic subjects, plus `200` history events and per-run synthetic inbox events) in memory.
3. **Starts each topology sequentially (`1`, `2`, `4`)**: binds a private `AF_UNIX` socket (`front.sock`) in a temporary directory and spawns `1`, `2`, or `4` worker processes inheriting that shared listening socket.
4. **Exercises real `ccu` parsing & rendering on a fake backend**:
   - `inbox`: runs real `cc_unichat.cli.main` (`ccu inbox`) and `cc_unichat.daemon.mail` against synthetic unread events (~30% with 1–4 items, ~70% empty) and serializes the reply over IPC.
   - `write`: runs real `cc_unichat.cli.main` across a weighted mix of `say`, `decide`, `task`, `tell`, `schedule`, `change`, `job`, `ask`, `deliverable`, `ruling`, and `problem` (including `check_doc`, `Doc.of`, `check_options`, `Eta`, `changes.change_id`), validates via `cc_unichat.daemon.prepare` plus JSON round-trip, and returns an immediate fake ack with no disk writes, effects, or network calls.
   - `dashboard`: runs real `cc_unichat.web.project`, `web.fingerprints`, `web.history`, JSON serialization, and `zlib` gzip compression (matching `Web.stream` / `Web.snapshot`), transferring the full compressed snapshot bytes over IPC.
5. **Drives open-loop fixed arrivals in two bounded phases per topology**:
   - **Steady phase** (`20.0 s` full, `1.5 s` smoke): `790` inbox reads/min (`13.17 req/s`), `2200` parsed writes/min (`36.67 req/s`), and `120` dashboard snapshots/min (`2.00 req/s`, declared rate — 1 snapshot every `500 ms`).
   - **Burst phase** (`6.0 s` full, `1.0 s` smoke): `180 events/s` (`47.56` inbox/s + `132.44` writes/s, preserving the steady mix) alongside `2.00` dashboard snapshots/s.
6. **Measures full queue-inclusive latency and resources**: every request records `(completed_at - scheduled_at)` from its open-loop scheduled arrival time (avoiding coordinated omission) and samples `/proc/<pid>/stat`, `/proc/<pid>/status`, and `/proc/<pid>/smaps_rollup` across all workers and the driver.

## What One Run Prints

- **Header**: mode, phase durations (`s`), host CPU/Python info, synthetic state counts, steady/burst arrival rates (`req/min` and `req/s`), and IPC/backend summary.
- **Steady Phase table** and **Burst Phase table**, per topology (`1 proc`, `pool-2`, `pool-4`) and class (`inbox`, `write`, `dashboard`):
  - `Offered`, `Done`, `Err` (counts)
  - `p50 (ms)`, `p99 (ms)`, `max (ms)` (nearest-rank latency in milliseconds including queue time from scheduled arrival)
  - `>10ms misses` and `>100ms misses` (count and `%` of completed requests)
- **Worker CPU and Memory table**, per topology (summed across workers):
  - `Steady CPU (s)`, `Steady %` and `Burst CPU (s)`, `Burst %` (`100%` = 1 full core)
  - `RSS (MiB)`, `Peak HWM (MiB)`, `PSS (MiB)`
  - `Driver %` (load-generator CPU % to verify the driver is not saturated)
- **What This Harness Does Not Measure**: explicitly separates durable writes (SQLite WAL/fsync/backend serialization), macOS/Apple Silicon performance, cross-worker state sync/invalidation, real effects/network, and CLI cold process startup.
