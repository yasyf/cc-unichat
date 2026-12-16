from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from generate import BASE_OPEN_1X, BASE_TOTALS_1X, InputSpec, generate_input_db, sha256_file

from schema import BEHIND_KIND

MODES = ("eager", "lazy-writeback", "lazy-readonly")
SCRIPT_DIR = Path(__file__).resolve().parent


def copy_writable(src: Path, dst: Path) -> None:
    if dst.exists():
        dst.unlink()
    for suffix in ("-wal", "-shm"):
        side = Path(f"{dst}{suffix}")
        if side.exists():
            side.unlink()
    shutil.copy2(src, dst)
    os.chmod(dst, 0o600)


def cleanup_db(path: Path) -> None:
    for p in (path, Path(f"{path}-wal"), Path(f"{path}-shm")):
        if p.exists():
            try:
                os.chmod(p, 0o600)
            except OSError:
                pass
            p.unlink()


def compare_parity_dicts(ref: dict[str, str], cand: dict[str, str]) -> int:
    keys = set(ref) | set(cand)
    return sum(1 for k in keys if ref.get(k) != cand.get(k))


def compare_sqlite_dbs(ref_db: Path, cand_db: Path) -> tuple[int, int]:
    """Return (subject_row_mismatches, state_meta_mismatches) comparing every row across both SQLite copies."""
    c_cand = sqlite3.connect(f"{cand_db.resolve().as_uri()}?mode=ro", uri=True)
    c_ref = sqlite3.connect(f"{ref_db.resolve().as_uri()}?mode=ro", uri=True)

    meta_cand = dict(c_cand.execute("select key, value from state"))
    meta_ref = dict(c_ref.execute("select key, value from state"))
    meta_mismatches = sum(1 for k in set(meta_cand) | set(meta_ref) if meta_cand.get(k) != meta_ref.get(k))

    # Sequential lockstep scan by rowid (UPDATE-only migrations preserve rowids); fall back to id-join if misaligned.
    cur_c = c_cand.execute("select id, kind, open, row_version, data from subjects order by rowid")
    cur_r = c_ref.execute("select id, kind, open, row_version, data from subjects order by rowid")
    row_mismatches = 0
    misaligned = False
    chunk = 10_000
    while True:
        rc = cur_c.fetchmany(chunk)
        rr = cur_r.fetchmany(chunk)
        if not rc and not rr:
            break
        if len(rc) != len(rr):
            misaligned = True
            break
        for row_c, row_r in zip(rc, rr):
            if row_c[0] != row_r[0]:
                misaligned = True
                break
            if row_c != row_r:
                row_mismatches += 1
        if misaligned:
            break

    c_cand.close()
    c_ref.close()

    if misaligned:
        conn = sqlite3.connect(f"{cand_db.resolve().as_uri()}?mode=ro", uri=True)
        conn.execute("attach database ? as ref", (f"{ref_db.resolve().as_uri()}?mode=ro",))
        diff_cols = conn.execute(
            """
            select count(*) from main.subjects m
            join ref.subjects r on m.id = r.id
            where m.kind != r.kind or m.open != r.open or m.row_version != r.row_version or m.data != r.data
            """
        ).fetchone()[0]
        missing = conn.execute(
            "select count(*) from ref.subjects r left join main.subjects m on m.id = r.id where m.id is null"
        ).fetchone()[0]
        extra = conn.execute(
            "select count(*) from main.subjects m left join ref.subjects r on r.id = m.id where r.id is null"
        ).fetchone()[0]
        row_mismatches = diff_cols + missing + extra
        conn.close()

    return row_mismatches, meta_mismatches


def invoke_worker(
    db_path: Path,
    mode: str,
    *,
    spec_path: Path | None,
    out_path: Path,
    parity_out: Path | None,
    drain_batch: int,
    repeats: int,
) -> dict[str, Any]:
    cmd = [
        sys.executable,
        str(SCRIPT_DIR / "worker.py"),
        "--db",
        str(db_path),
        "--mode",
        mode,
        "--out",
        str(out_path),
        "--drain-batch",
        str(drain_batch),
        "--repeats",
        str(repeats),
    ]
    if spec_path is not None:
        cmd.extend(["--spec", str(spec_path)])
    if parity_out is not None:
        cmd.extend(["--parity-out", str(parity_out)])
    subprocess.run(cmd, check=True)
    return json.loads(out_path.read_text())


def run_scale(
    scale: str,
    work_root: Path,
    *,
    old_fraction: float,
    drain_batch: int,
    sample_reads: int,
    control_reads: int,
    repeats: int,
    seed: int,
    check_fail_fast: bool,
) -> dict[str, Any]:
    scale_dir = work_root / scale
    scale_dir.mkdir(parents=True, exist_ok=True)
    input_db = scale_dir / "input.db"

    spec: InputSpec = generate_input_db(
        scale,
        input_db,
        old_fraction=old_fraction,
        sample_reads=sample_reads,
        control_reads=control_reads,
        seed=seed,
    )
    spec_path = scale_dir / "spec.json"
    spec_path.write_text(
        json.dumps(
            {
                "sample_behind_ids": spec.sample_behind_ids,
                "sample_control_ids": spec.sample_control_ids,
            }
        )
    )

    fail_fast_res: dict[str, Any] | None = None
    if check_fail_fast:
        ff_db = scale_dir / "work_failfast.db"
        copy_writable(input_db, ff_db)
        fail_fast_res = invoke_worker(
            ff_db,
            "fail-fast",
            spec_path=None,
            out_path=scale_dir / "failfast.json",
            parity_out=None,
            drain_batch=drain_batch,
            repeats=repeats,
        )
        cleanup_db(ff_db)

    # Run eager first so we retain work_eager.db as the ground-truth reference for full-DB parity checks.
    eager_db = scale_dir / "work_eager.db"
    copy_writable(input_db, eager_db)
    eager_parity_path = scale_dir / "parity_eager.json"
    results: dict[str, dict[str, Any]] = {}
    results["eager"] = invoke_worker(
        eager_db,
        "eager",
        spec_path=spec_path,
        out_path=scale_dir / "metrics_eager.json",
        parity_out=eager_parity_path,
        drain_batch=drain_batch,
        repeats=repeats,
    )
    eager_parity = json.loads(eager_parity_path.read_text())
    results["eager"]["mismatches"] = {
        "open": 0,
        "first_read": 0,
        "repeat_pre": 0,
        "repeat_post": 0,
        "control": 0,
        "db_rows": 0,
        "state_meta": 0,
    }

    for mode in ("lazy-writeback", "lazy-readonly"):
        work_db = scale_dir / f"work_{mode}.db"
        parity_path = scale_dir / f"parity_{mode}.json"
        copy_writable(input_db, work_db)
        metrics = invoke_worker(
            work_db,
            mode,
            spec_path=spec_path,
            out_path=scale_dir / f"metrics_{mode}.json",
            parity_out=parity_path,
            drain_batch=drain_batch,
            repeats=repeats,
        )
        cand_parity = json.loads(parity_path.read_text())
        db_row_mm, meta_mm = compare_sqlite_dbs(eager_db, work_db)
        metrics["mismatches"] = {
            "open": compare_parity_dicts(eager_parity["open_hashes"], cand_parity["open_hashes"]),
            "first_read": compare_parity_dicts(eager_parity["first_read_hashes"], cand_parity["first_read_hashes"]),
            "repeat_pre": compare_parity_dicts(eager_parity["repeat_pre_hashes"], cand_parity["repeat_pre_hashes"]),
            "repeat_post": compare_parity_dicts(eager_parity["repeat_post_hashes"], cand_parity["repeat_post_hashes"]),
            "control": compare_parity_dicts(eager_parity["control_hashes"], cand_parity["control_hashes"]),
            "db_rows": db_row_mm,
            "state_meta": meta_mm,
        }
        results[mode] = metrics
        cleanup_db(work_db)
        parity_path.unlink(missing_ok=True)

    # Verify input copy is byte-for-byte preserved before deleting scale temp files.
    after_sha = sha256_file(input_db)
    after_bytes = input_db.stat().st_size
    input_preserved = (after_sha == spec.sha256) and (after_bytes == spec.db_bytes)

    cleanup_db(eager_db)
    cleanup_db(input_db)
    eager_parity_path.unlink(missing_ok=True)
    shutil.rmtree(scale_dir, ignore_errors=True)

    return {
        "spec": spec,
        "fail_fast": fail_fast_res,
        "results": results,
        "input_preserved": input_preserved,
    }


def fmt_s(seconds: float) -> str:
    return f"{seconds * 1000.0:.2f} ms" if seconds < 1.0 else f"{seconds:.3f} s"


def print_report(
    scale_runs: list[dict[str, Any]],
    *,
    smoke: bool,
    old_fraction: float,
    drain_batch: int,
    sample_reads: int,
    repeats: int,
    seed: int,
) -> int:
    print("=" * 98)
    print("SPIKE: ROW-VERSIONED CONVERT-ON-READ VS EAGER STARTUP MIGRATION (spikes/row-version)")
    print("=" * 98)
    print(
        f"Mode:             {'SMOKE (tiny synthetic check)' if smoke else 'FULL (1x / 10x / 100x up to 2.4M subjects)'}"
    )
    behind_pct = BASE_TOTALS_1X[BEHIND_KIND] / sum(BASE_TOTALS_1X.values()) * 100
    print(
        f"Host:             {platform.system()} {platform.release()} ({platform.machine()}), "
        f"Python {platform.python_version()}, SQLite {sqlite3.sqlite_version}"
    )
    print(f"CPUs:             {os.cpu_count()} logical cores")
    print(
        f"Behind kind:      {BEHIND_KIND} (1 of {len(BASE_TOTALS_1X)} synthetic kinds; "
        f"{behind_pct:.1f}% of all subjects)"
    )
    print(
        f"Old fraction:     {old_fraction * 100:.1f}% of {BEHIND_KIND} rows = "
        f"{old_fraction * behind_pct:.1f}% of all subjects"
    )
    print(
        "Migration:        real cc_unichat.log.decode + log.row + log.schema + log.MIGRATE "
        "(Task.rank int->str, Task.group str|None->tuple[str,...])"
    )
    print(
        f"Read sample:      {sample_reads} closed behind {BEHIND_KIND} IDs x {repeats} repeated passes "
        f"(+ control closed Run IDs); seed={seed}"
    )
    print(f"Drain batch:      {drain_batch} rows/tx (unthrottled bounded batches; per-batch pause reported in ms)")
    print()

    # Workload & payload disclosure table
    print("--- Disclosed Synthetic Workload & Payload Sizes ---")
    print(
        f"{'Scale':<6} {'Total':>10} {'Open':>8} {'Old Total':>10} {'Old Open':>9} {'Old %':>7} "
        f"{'Input DB':>10} {'All p50/mean/p95':>20} {'Task v1->v2 mean':>18} {'Gen':>8}"
    )
    for run in scale_runs:
        spec: InputSpec = run["spec"]
        ap = spec.all_payloads
        v1 = spec.behind_v1_payloads
        v2 = run["results"]["eager"]["behind_v2_payloads"]
        db_mib = spec.db_bytes / (1024 * 1024)
        print(
            f"{spec.scale:<6} {spec.total_subjects:>10,d} {spec.open_subjects:>8,d} {spec.old_rows_total:>10,d} "
            f"{spec.old_rows_open:>9,d} {spec.old_fraction_of_all * 100:>6.1f}% "
            f"{db_mib:>7.1f} MiB "
            f"{ap.p50_b:>4d}/{ap.mean_b:>5.0f}/{ap.p95_b:>4d} B "
            f"{v1.mean_b:>6.0f}->{v2['mean_b']:<5.0f} B "
            f"{spec.gen_seconds:>6.2f} s"
        )
    last_spec: InputSpec = scale_runs[-1]["spec"]
    last_v2 = scale_runs[-1]["results"]["eager"]["behind_v2_payloads"]
    last_v1 = last_spec.behind_v1_payloads
    print(
        f"Payload byte range ({last_spec.scale}): all subjects min={last_spec.all_payloads.min_b} B / "
        f"max={last_spec.all_payloads.max_b} B | "
        f"{BEHIND_KIND} v1 min={last_v1.min_b} B / p50={last_v1.p50_b} B / p95={last_v1.p95_b} B / "
        f"max={last_v1.max_b} B | "
        f"{BEHIND_KIND} v2 min={last_v2['min_b']} B / p50={last_v2['p50_b']} B / p95={last_v2['p95_b']} B / "
        f"max={last_v2['max_b']} B"
    )
    print(
        "Per-kind share (1x base = 24,000 subjects, 290 open): "
        + ", ".join(f"{k}={v}({BASE_OPEN_1X[k]} open)" for k, v in BASE_TOTALS_1X.items())
    )
    print()

    # Main comparison table: Startup, Drain / All-Done, Memory, DB+WAL
    print("--- Startup, Full Conversion Convergence, and Memory ---")
    print(
        f"{'Scale':<6} {'Mode':<15} {'Startup':>11} {'Left@Start':>11} {'Drain':>10} {'All Done':>10} "
        f"{'Batch p50/p99/max (ms)':>23} {'RSS Start':>10} {'Peak RSS':>10} {'DB+WAL':>12}"
    )
    for run in scale_runs:
        scale = run["spec"].scale
        for mode in MODES:
            m = run["results"][mode]
            db_tot = m["db_final_mib"] + m["wal_final_mib"]
            if m["drain_batches"] > 0:
                b = m["drain_batch"]
                b_str = f"{b['p50_ms']:5.1f}/{b['p99_ms']:5.1f}/{b['max_ms']:5.1f}"
            else:
                b_str = "n/a (0 batches)"
            print(
                f"{scale:<6} {mode:<15} {fmt_s(m['startup_s']):>11} {m['remaining_after_startup']:>11,d} "
                f"{fmt_s(m['drain_s']):>10} {fmt_s(m['all_done_s']):>10} "
                f"{b_str:>23} "
                f"{m['rss_after_startup_mib']:>6.1f} MiB {m['peak_rss_mib']:>6.1f} MiB "
                f"{db_tot:>8.1f} MiB"
            )
    print()

    # Read latency comparison table
    print("--- Closed Behind-Row Read Latency (ms per read) ---")
    print(
        f"{'Scale':<6} {'Mode':<15} {'First p50/p99/max':>22} {'Repeat(pre) p50/p99/max':>24} "
        f"{'Repeat(post) p50/p99/max':>25} {'Control p50':>12}"
    )
    for run in scale_runs:
        scale = run["spec"].scale
        for mode in MODES:
            m = run["results"][mode]
            f = m["first_read"]
            rp = m["repeat_pre_drain"]
            rpost = m["repeat_post_drain"]
            c = m["control_read"]
            print(
                f"{scale:<6} {mode:<15} "
                f"{f['p50_ms']:6.3f}/{f['p99_ms']:6.3f}/{f['max_ms']:6.3f} ms "
                f"{rp['p50_ms']:6.3f}/{rp['p99_ms']:6.3f}/{rp['max_ms']:6.3f} ms "
                f"{rpost['p50_ms']:7.3f}/{rpost['p99_ms']:6.3f}/{rpost['max_ms']:6.3f} ms "
                f"{c['p50_ms']:8.3f} ms"
            )
    print()

    # Mismatches, fail-fast, query plans & input preservation
    print("--- Correctness, Parity vs Eager, Fail-Fast, and Input Preservation ---")
    total_failures = 0
    for run in scale_runs:
        spec = run["spec"]
        ff = run["fail_fast"]
        if ff is not None:
            status = "PASS" if ff["passed"] else "FAIL"
            if not ff["passed"]:
                total_failures += 1
            print(
                f"[{spec.scale}] fail-fast missing log.MIGRATE hook: {status} "
                f"(db_changes={ff['db_changes']}, error={ff['error']!r})"
            )
        preserved = run["input_preserved"]
        if not preserved:
            total_failures += 1
        print(
            f"[{spec.scale}] input copy preserved: {'PASS' if preserved else 'FAIL'} "
            f"(sha256={spec.sha256[:16]}..., size={spec.db_bytes:,d} B)"
        )
        plans = run["results"]["eager"]["query_plans"]
        print(
            f"[{spec.scale}] SQLite plans: open={plans['open_scan']} | "
            f"behind={plans['behind_scan']} | pk={plans['pk_lookup']}"
        )
        for mode in ("lazy-writeback", "lazy-readonly"):
            mm = run["results"][mode]["mismatches"]
            rem = run["results"][mode]["remaining_after_drain"]
            bad = sum(mm.values()) + rem
            if bad:
                total_failures += 1
            print(
                f"[{spec.scale}] {mode:<15} mismatches vs eager: "
                f"open={mm['open']}, first_read={mm['first_read']}, repeat_pre={mm['repeat_pre']}, "
                f"repeat_post={mm['repeat_post']}, control={mm['control']}, "
                f"post_drain_db_rows={mm['db_rows']}, state_meta={mm['state_meta']}, remaining_after_drain={rem}"
            )
    print()

    # Key speedup summary
    print("--- Startup Speedup vs Eager ---")
    for run in scale_runs:
        scale = run["spec"].scale
        es = run["results"]["eager"]["startup_s"]
        wb = run["results"]["lazy-writeback"]["startup_s"]
        ro = run["results"]["lazy-readonly"]["startup_s"]
        print(
            f"[{scale}] eager={fmt_s(es)} | lazy-writeback={fmt_s(wb)} ({es / wb:.1f}x faster) "
            f"| lazy-readonly={fmt_s(ro)} ({es / ro:.1f}x faster)"
        )
    print()

    print("--- Disclosed Assumptions ---")
    print("1. Open-only startup residency: rebuilt store keeps only open subjects in RAM (29k at 100x; 1.21% open),")
    print(
        "   loading closed rows from SQLite on demand. Today's cc_unichat.log.load_state loads all 2.4M rows into RAM."
    )
    print(
        "2. Fair eager baseline: eager streams behind rows in 10k-row chunks inside one startup transaction (avoiding"
    )
    print(
        "   materializing all 720k/2.4M rows in RAM) and uses idx_subjects_kind_ver so unaffected kinds are skipped."
    )
    print("3. Schema: subjects(id PK, kind, open, row_version, data) with partial idx_subjects_open(open) WHERE open=1")
    print(
        "   and idx_subjects_kind_ver(kind, row_version); SQLite WAL + synchronous=NORMAL matching cc_unichat/log.py."
    )
    print("4. Interleaved rowids: synthetic subjects are emitted in shuffled 400-row cycles so behind Task rows span")
    print("   the entire table B-tree, with open subjects placed in the recent tail of each kind.")
    print("5. Unthrottled drain floor: background drain commits 1,000-row batches back-to-back with 0 ms sleep; real")
    print(
        "   pacing adds inter-batch yield time on top of this floor, while per-batch p50/p99/max shows lock hold time."
    )
    print("6. Warm page cache: each mode runs on a freshly copied temp SQLite file in Linux page cache; no live state.")
    print()

    print("--- Costs This Synthetic Linux Run Cannot Establish for Mac ---")
    print("1. macOS APFS F_FULLFSYNC / fsync durability cost: Linux virtualized disk under WAL + synchronous=NORMAL")
    print("   does not fsync each commit; real Mac WAL commits, checkpoints, and F_FULLFSYNC (if enabled) can add")
    print("   milliseconds per write-back first read and per drain batch.")
    print("2. Cold APFS page cache & real Apple NVMe random I/O: copied temp DBs sit largely warm in Linux RAM;")
    print("   a real Mac restart or cold closed-row lookup after memory pressure pays real SSD random page faults.")
    print("3. Apple Silicon M-series single-core IPC & memory bandwidth vs Linux x86_64 VM: Python JSON/dataclass")
    print("   decode+encode speed and SQLite B-tree traversal scale differently across CPU microarchitectures.")
    print("4. Live concurrent writer & WAL checkpoint contention: this run is single-writer with no 180 events/s live")
    print(
        "   traffic, no concurrent reader connections, and no WAL autocheckpoint stalls colliding with drain batches."
    )
    print("5. Private log-copy.db payload skew & clustering: real logs carry skewed large payloads (up to ~315 KB")
    print(
        "   results, large Doc blocks, Change file lists) and real per-kind proportions not present in synthetic data."
    )
    print("6. Full Mac restart wall time: excludes launchd/process cold start, Python imports, socket handoff, and")
    print("   client reconnect latency outside SQLite open -> open-set ready.")
    print()

    if total_failures:
        print(f"RESULT: FAILED ({total_failures} verification check(s) failed)")
        return 1
    print("RESULT: OK (0 mismatches vs eager across all scales, fail-fast verified, input copies preserved)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Measure eager vs convert-on-read row-versioned migration.")
    parser.add_argument("--smoke", action="store_true", help="Run tiny fast smoke check (< 15 s) and exit 0.")
    parser.add_argument(
        "--scales",
        default=None,
        help="Comma-separated scales from {smoke,1x,10x,100x} (default: smoke for --smoke, else 1x,10x,100x).",
    )
    parser.add_argument(
        "--old-fraction", type=float, default=1.0, help="Fraction of Task rows at old version (default 1.0)."
    )
    parser.add_argument(
        "--drain-batch", type=int, default=1000, help="Rows per background drain transaction (default 1000)."
    )
    parser.add_argument("--reads", type=int, default=None, help="Closed behind Task IDs sampled per mode.")
    parser.add_argument("--repeats", type=int, default=None, help="Repeated read passes over sampled IDs.")
    parser.add_argument("--seed", type=int, default=20261216, help="Deterministic RNG seed.")
    args = parser.parse_args()

    if args.scales:
        scales = [s.strip() for s in args.scales.split(",") if s.strip()]
    else:
        scales = ["smoke"] if args.smoke else ["1x", "10x", "100x"]

    sample_reads = args.reads if args.reads is not None else (200 if args.smoke else 500)
    control_reads = 100 if args.smoke else 200
    repeats = args.repeats if args.repeats is not None else (3 if args.smoke else 5)

    with tempfile.TemporaryDirectory(prefix="ccu-rowver-") as td:
        work_root = Path(td)
        scale_runs = []
        for idx, scale in enumerate(scales):
            scale_runs.append(
                run_scale(
                    scale,
                    work_root,
                    old_fraction=args.old_fraction,
                    drain_batch=args.drain_batch,
                    sample_reads=sample_reads,
                    control_reads=control_reads,
                    repeats=repeats,
                    seed=args.seed,
                    check_fail_fast=(idx == 0),
                )
            )

    return print_report(
        scale_runs,
        smoke=args.smoke,
        old_fraction=args.old_fraction,
        drain_batch=args.drain_batch,
        sample_reads=sample_reads,
        repeats=repeats,
        seed=args.seed,
    )


if __name__ == "__main__":
    raise SystemExit(main())
