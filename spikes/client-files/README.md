# spikes/client-files

Throwaway measurement harness for `q-api` (**Option C vs Option B**): quantifies exact CLI parity and latency when a small client supplies local input files over local pipes to a separate command process (`C`) versus today's in-process Python CLI (`B`).

## What one run does

1. Generates temporary synthetic fixtures inside a fresh `tempfile.TemporaryDirectory()` (no private data, no repo files touched, cleaned up on exit):
   - A non-git `client_work` directory with valid/invalid JSON, TOML, non-UTF-8 files, dash-prefixed filenames, subdirectories, symlinks, and (when non-root) an unreadable `chmod 000` fixture.
   - Three temporary synthetic git repositories (`repo_a`, `repo_b` with distinct HEAD commits, and `repo_unborn` with no commits) to test `context put`'s default `git rev-parse HEAD` resolution across working directories and symlinks.
   - A completely distinct, empty `server_work` working directory for the separate command process (`server.py`), verified empty after the run.
   - Two isolated fake Unix-socket backends (`backend_b` and `backend_c`) that capture submitted RPC JSON (`{kind, subject, data}`) and return deterministic synthetic replies — no live daemon, no network services, and no real effects.
2. Starts one persistent separate command process (`server.py`) in `server_work`, connected via local OS pipes (`os.pipe()`).
3. Runs each valid and invalid test case for `drive check`, `drive start`, `drive revise`, and `context put` through:
   - **Current CLI (`B`)**: today's unmodified `ccu` binary in the case's working directory against `backend_b`.
   - **Client + separate command process (`C`)**: `client.py` (stdlib-only `python -S`) in the case's working directory, which reads only the explicitly supplied file arguments (or stdin) and computes default `git rev-parse HEAD` for `context put` locally, sends one JSON request over local pipes to `server.py` (which never opens server-local paths and only consumes client-supplied bytes), and prints the returned stdout/stderr/exit status.
4. Compares `B` vs `C` on every case across five dimensions:
   - `stdout` (exact string)
   - `stderr` (exact string)
   - `exit_status` (process return code)
   - `submitted_input` (exact captured RPC payload `{kind, subject, data}`)
   - `default_git_head` (for `context put`, verifying `data["read"]` matches both `B` and the expected synthetic repo `HEAD` or `""`)
5. In full mode, runs an adversarial security check verifying `client.py` rejects unexpected server response keys (`read_file` / `path`) and never reads unsupplied files (`secret_canary.txt`).

## How to run

Smoke check (one tiny `drive check` case, finishes in seconds, exits 0):

```bash
spikes/client-files/run --smoke
```

Full parity and latency measurement:

```bash
spikes/client-files/run
```

## What it prints

- `server_startup`: one-time startup time of the separate command process (`ms`).
- `server_cwd_files`: count of files left in `server_work` (`files`, must be `0`).
- `server_arbitrary_path_rejection` (full mode): `PASS`/`FAIL` proving the client never accepts arbitrary file paths from the server.
- Per-command sections (`[drive check]`, `[drive start]`, `[drive revise]`, `[context put]`):
  - `cases`: total, valid, and invalid counts (`cases`).
  - `mismatches`: total mismatched cases and per-field counts (`stdout`, `stderr`, `exit_status`, `submitted_input`, `default_git_head`).
  - `current_cli_B_elapsed`: total, mean, p50, and p95 latency for today's CLI (`ms`).
  - `client_proc_C_elapsed`: total, mean, p50, and p95 latency for the thin client + separate command process (`ms`).
  - `speedup_B_over_C`: total elapsed ratio `B / C` (`x`).
- `mismatch_details` (printed only if any case differs): case name and exact field difference.
- `summary`: overall `total_cases` (`cases`), `total_mismatches` (`mismatches`), total and per-call elapsed times (`ms`, `ms/call`), `overall_speedup_B_over_C` (`x`), and `total_harness_elapsed` (`ms`).
