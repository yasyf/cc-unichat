from __future__ import annotations

import argparse
import hashlib
import json
import resource
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

from cc_unichat import log
from cc_unichat.log import StateError
from schema import BEHIND_KIND, MigrationPlan, install_migrators, load_plan, v2_table, write_meta


def proc_memory_mib() -> tuple[float, float]:
    """Return (current_rss_mib, peak_hwm_mib) from /proc/self/status with getrusage fallback."""
    rss_kib = hwm_kib = None
    status = Path("/proc/self/status")
    if status.exists():
        for line in status.read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss_kib = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                hwm_kib = int(line.split()[1])
    if rss_kib is None or hwm_kib is None:
        maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # On Linux ru_maxrss is KiB; on macOS it is bytes.
        fallback_kib = maxrss / 1024.0 if sys.platform == "darwin" else float(maxrss)
        rss_kib = fallback_kib if rss_kib is None else rss_kib
        hwm_kib = fallback_kib if hwm_kib is None else hwm_kib
    return rss_kib / 1024.0, hwm_kib / 1024.0


def db_sizes_mib(db_path: Path) -> tuple[float, float]:
    main_b = db_path.stat().st_size if db_path.exists() else 0
    wal_p = Path(f"{db_path}-wal")
    wal_b = wal_p.stat().st_size if wal_p.exists() else 0
    return main_b / (1024 * 1024), wal_b / (1024 * 1024)


def latency_stats_ms(samples_ms: list[float]) -> dict[str, float]:
    if not samples_ms:
        return {"count": 0, "mean_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0, "total_ms": 0.0}
    ordered = sorted(samples_ms)
    n = len(ordered)
    total = sum(ordered)
    return {
        "count": n,
        "mean_ms": total / n,
        "p50_ms": ordered[(n - 1) * 50 // 100],
        "p95_ms": ordered[(n - 1) * 95 // 100],
        "p99_ms": ordered[(n - 1) * 99 // 100],
        "max_ms": ordered[-1],
        "total_ms": total,
    }


def explain_plans(db: sqlite3.Connection) -> dict[str, list[str]]:
    open_plan = [
        r[3] for r in db.execute("explain query plan select id, kind, row_version, data from subjects where open = 1")
    ]
    ver_plan = [
        r[3]
        for r in db.execute(
            "explain query plan select id, kind, row_version, data from subjects "
            "where kind = ? and row_version < ? limit ?",
            (BEHIND_KIND, 2, 1000),
        )
    ]
    pk_plan = [
        r[3]
        for r in db.execute(
            "explain query plan select id, kind, row_version, data from subjects where id = ?",
            ("task-0000000",),
        )
    ]
    return {"open_scan": open_plan, "behind_scan": ver_plan, "pk_lookup": pk_plan}


def decode_row(
    table: dict[str, type[Any]],
    plan: MigrationPlan,
    sid: str,
    kind: str,
    rver: int,
    data: str,
) -> tuple[Any, bool]:
    """Decode one subject row with real cc_unichat.log.decode; return (subject, was_migrated)."""
    cls = table.get(kind)
    if cls is None:
        raise StateError(f"saved state cannot load {kind} ({sid}): unknown subject class")
    target = plan.target_versions[kind]
    if rver < target:
        moved = plan.moved_by_kind_ver.get((kind, rver), ())
        return log.decode(cls, data, plan.current_schema[kind], moved, sid), True
    return log.decode(cls, data, plan.current_schema[kind], (), sid), False


def count_remaining(db: sqlite3.Connection, plan: MigrationPlan) -> int:
    total = 0
    for kind in plan.behind_kinds:
        target = plan.target_versions[kind]
        total += db.execute(
            "select count(*) from subjects where kind = ? and row_version < ?",
            (kind, target),
        ).fetchone()[0]
    return total


def read_one(
    db: sqlite3.Connection,
    table: dict[str, type[Any]],
    plan: MigrationPlan,
    sid: str,
    *,
    writeback: bool,
) -> tuple[Any, bool]:
    row = db.execute("select id, kind, row_version, data from subjects where id = ?", (sid,)).fetchone()
    if row is None:
        raise KeyError(f"missing subject {sid}")
    rid, kind, rver, data = row
    subj, migrated = decode_row(table, plan, rid, kind, rver, data)
    if migrated and writeback:
        _, _, new_data = log.row(subj)
        target = plan.target_versions[kind]
        db.execute("begin immediate")
        with db:
            db.execute("update subjects set data = ?, row_version = ? where id = ?", (new_data, target, rid))
    return subj, migrated


def drain_all(
    db: sqlite3.Connection,
    table: dict[str, type[Any]],
    plan: MigrationPlan,
    *,
    batch_size: int,
) -> tuple[float, int, int, list[float]]:
    """Drain all remaining behind rows in bounded transactions until zero remain, then finalize schema."""
    t0 = time.perf_counter()
    converted = 0
    batch_times_ms: list[float] = []
    select_sql = "select id, kind, row_version, data from subjects where kind = ? and row_version < ? limit ?"
    update_sql = "update subjects set data = ?, row_version = ? where id = ?"

    for kind in sorted(plan.behind_kinds):
        target = plan.target_versions[kind]
        while True:
            bt0 = time.perf_counter()
            rows = db.execute(select_sql, (kind, target, batch_size)).fetchall()
            if not rows:
                break
            updates: list[tuple[str, int, str]] = []
            for sid, rkind, rver, data in rows:
                subj, _ = decode_row(table, plan, sid, rkind, rver, data)
                _, _, new_data = log.row(subj)
                updates.append((new_data, target, sid))
            db.execute("begin immediate")
            with db:
                db.executemany(update_sql, updates)
            batch_times_ms.append((time.perf_counter() - bt0) * 1000.0)
            converted += len(updates)

    db.execute("begin immediate")
    with db:
        write_meta(db, plan, finalized=True)

    return time.perf_counter() - t0, converted, len(batch_times_ms), batch_times_ms


def canonical_hash(subj: Any) -> str:
    _, kind, data = log.row(subj)
    return hashlib.sha256(f"{kind}\0{data}".encode()).hexdigest()


def run_fail_fast_check(db_path: Path) -> dict[str, Any]:
    db = sqlite3.connect(db_path, isolation_level=None, timeout=30.0)
    db.executescript("pragma journal_mode = wal; pragma synchronous = normal;")
    table = v2_table()
    raised = ""
    with install_migrators(omit=((BEHIND_KIND, "rank"),)):
        try:
            load_plan(db, table)
        except StateError as e:
            raised = str(e)
    changes = db.total_changes
    db.close()
    ok = ("Task.rank" in raised) and (changes == 0)
    return {"passed": ok, "error": raised, "db_changes": changes}


def run_mode(
    db_path: Path,
    mode: str,
    sample_behind_ids: list[str],
    sample_control_ids: list[str],
    *,
    drain_batch: int,
    repeats: int,
    eager_chunk: int = 10_000,
) -> tuple[dict[str, Any], dict[str, Any]]:
    rss_baseline, _ = proc_memory_mib()
    db = sqlite3.connect(db_path, isolation_level=None, timeout=30.0)
    db.executescript("pragma journal_mode = wal; pragma synchronous = normal;")
    plans = explain_plans(db)
    table = v2_table()

    with install_migrators():
        # --- Phase 1: Startup ---
        t_start = time.perf_counter()
        plan = load_plan(db, table)
        open_subjects: dict[str, Any] = {}
        startup_converted = 0

        if mode == "eager":
            select_sql = "select id, kind, row_version, data from subjects where kind = ? and row_version < ? limit ?"
            update_sql = "update subjects set data = ?, row_version = ? where id = ?"
            db.execute("begin immediate")
            with db:
                for kind in sorted(plan.behind_kinds):
                    target = plan.target_versions[kind]
                    while True:
                        rows = db.execute(select_sql, (kind, target, eager_chunk)).fetchall()
                        if not rows:
                            break
                        updates: list[tuple[str, int, str]] = []
                        for sid, rkind, rver, data in rows:
                            subj, _ = decode_row(table, plan, sid, rkind, rver, data)
                            _, _, new_data = log.row(subj)
                            updates.append((new_data, target, sid))
                        db.executemany(update_sql, updates)
                        startup_converted += len(updates)
                write_meta(db, plan, finalized=True)

            for sid, kind, rver, data in db.execute("select id, kind, row_version, data from subjects where open = 1"):
                subj, _ = decode_row(table, plan, sid, kind, rver, data)
                open_subjects[sid] = subj

        elif mode == "lazy-writeback":
            open_updates: list[tuple[str, int, str]] = []
            for sid, kind, rver, data in db.execute("select id, kind, row_version, data from subjects where open = 1"):
                subj, migrated = decode_row(table, plan, sid, kind, rver, data)
                open_subjects[sid] = subj
                if migrated:
                    _, _, new_data = log.row(subj)
                    open_updates.append((new_data, plan.target_versions[kind], sid))
            db.execute("begin immediate")
            with db:
                if open_updates:
                    db.executemany(
                        "update subjects set data = ?, row_version = ? where id = ?",
                        open_updates,
                    )
                    startup_converted = len(open_updates)
                write_meta(db, plan, finalized=False)

        elif mode == "lazy-readonly":
            for sid, kind, rver, data in db.execute("select id, kind, row_version, data from subjects where open = 1"):
                subj, migrated = decode_row(table, plan, sid, kind, rver, data)
                open_subjects[sid] = subj
                if migrated:
                    startup_converted += 1
        else:
            raise ValueError(f"unknown mode {mode!r}")

        startup_s = time.perf_counter() - t_start
        rss_after_startup, peak_after_startup = proc_memory_mib()
        db_startup_mib, wal_startup_mib = db_sizes_mib(db_path)
        remaining_after_startup = count_remaining(db, plan)

        # --- Phase 2: First read of closed behind rows ---
        wb_on_read = mode == "lazy-writeback"
        first_read_ms: list[float] = []
        first_read_migrated = 0
        first_read_hashes: dict[str, str] = {}
        for sid in sample_behind_ids:
            rt0 = time.perf_counter()
            subj, migrated = read_one(db, table, plan, sid, writeback=wb_on_read)
            first_read_ms.append((time.perf_counter() - rt0) * 1000.0)
            if migrated:
                first_read_migrated += 1
            first_read_hashes[sid] = canonical_hash(subj)

        # --- Phase 3: Repeated reads immediately after first read ---
        repeat_pre_ms: list[float] = []
        repeat_pre_migrated = 0
        repeat_pre_hashes: dict[str, str] = {}
        for _ in range(repeats):
            for sid in sample_behind_ids:
                rt0 = time.perf_counter()
                subj, migrated = read_one(db, table, plan, sid, writeback=wb_on_read)
                repeat_pre_ms.append((time.perf_counter() - rt0) * 1000.0)
                if migrated:
                    repeat_pre_migrated += 1
                h = canonical_hash(subj)
                if sid in repeat_pre_hashes and repeat_pre_hashes[sid] != h:
                    repeat_pre_hashes[sid] = "INCONSISTENT"
                else:
                    repeat_pre_hashes[sid] = h

        # --- Phase 4: Control reads of unaffected closed Run rows ---
        control_ms: list[float] = []
        control_hashes: dict[str, str] = {}
        for sid in sample_control_ids:
            rt0 = time.perf_counter()
            subj, _ = read_one(db, table, plan, sid, writeback=False)
            control_ms.append((time.perf_counter() - rt0) * 1000.0)
            control_hashes[sid] = canonical_hash(subj)

        # --- Phase 5: Background drain until all conversions finish ---
        if mode == "eager":
            drain_s = 0.0
            drain_converted = 0
            drain_batches = 0
            drain_batch_ms: list[float] = []
            repeat_post_ms = list(repeat_pre_ms)
            repeat_post_hashes = dict(repeat_pre_hashes)
        else:
            drain_s, drain_converted, drain_batches, drain_batch_ms = drain_all(db, table, plan, batch_size=drain_batch)
            repeat_post_ms = []
            repeat_post_hashes = {}
            for _ in range(repeats):
                for sid in sample_behind_ids:
                    rt0 = time.perf_counter()
                    subj, migrated = read_one(db, table, plan, sid, writeback=False)
                    repeat_post_ms.append((time.perf_counter() - rt0) * 1000.0)
                    if migrated:
                        raise RuntimeError(f"row {sid} still migrated after drain finished")
                    h = canonical_hash(subj)
                    if sid in repeat_post_hashes and repeat_post_hashes[sid] != h:
                        repeat_post_hashes[sid] = "INCONSISTENT"
                    else:
                        repeat_post_hashes[sid] = h

        remaining_after_drain = count_remaining(db, plan)
        rss_after_drain, peak_rss_mib = proc_memory_mib()
        db_final_mib, wal_final_mib = db_sizes_mib(db_path)

        # Compute open-set parity hashes after peak_rss_mib capture so parity overhead never inflates memory stats.
        open_hashes = {sid: canonical_hash(subj) for sid, subj in open_subjects.items()}

        # Measure v2 Task payload sizes from eager once all rows are migrated.
        behind_v2_stats: dict[str, Any] | None = None
        if mode == "eager":
            import array

            lengths = array.array(
                "I",
                (
                    len(d.encode("utf-8"))
                    for (d,) in db.execute("select data from subjects where kind = ?", (BEHIND_KIND,))
                ),
            )
            ordered = sorted(lengths)
            n = len(ordered)
            behind_v2_stats = {
                "count": n,
                "min_b": ordered[0] if n else 0,
                "p50_b": ordered[(n - 1) * 50 // 100] if n else 0,
                "mean_b": (sum(ordered) / n) if n else 0.0,
                "p95_b": ordered[(n - 1) * 95 // 100] if n else 0,
                "max_b": ordered[-1] if n else 0,
            }

        db.close()

    metrics = {
        "mode": mode,
        "startup_s": startup_s,
        "startup_ms": startup_s * 1000.0,
        "startup_converted": startup_converted,
        "open_loaded": len(open_subjects),
        "remaining_after_startup": remaining_after_startup,
        "first_read": latency_stats_ms(first_read_ms),
        "first_read_migrated": first_read_migrated,
        "repeat_pre_drain": latency_stats_ms(repeat_pre_ms),
        "repeat_pre_migrated": repeat_pre_migrated,
        "repeat_post_drain": latency_stats_ms(repeat_post_ms),
        "control_read": latency_stats_ms(control_ms),
        "drain_s": drain_s,
        "drain_converted": drain_converted,
        "drain_batches": drain_batches,
        "drain_batch": latency_stats_ms(drain_batch_ms),
        "all_done_s": startup_s + drain_s,
        "remaining_after_drain": remaining_after_drain,
        "rss_baseline_mib": rss_baseline,
        "rss_after_startup_mib": rss_after_startup,
        "peak_after_startup_mib": peak_after_startup,
        "rss_after_drain_mib": rss_after_drain,
        "peak_rss_mib": peak_rss_mib,
        "db_startup_mib": db_startup_mib,
        "wal_startup_mib": wal_startup_mib,
        "db_final_mib": db_final_mib,
        "wal_final_mib": wal_final_mib,
        "query_plans": plans,
        "behind_v2_payloads": behind_v2_stats,
    }
    parity = {
        "open_hashes": open_hashes,
        "first_read_hashes": first_read_hashes,
        "repeat_pre_hashes": repeat_pre_hashes,
        "repeat_post_hashes": repeat_post_hashes,
        "control_hashes": control_hashes,
    }
    return metrics, parity


def main() -> None:
    parser = argparse.ArgumentParser(description="Isolated worker subprocess for one row-version mode.")
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--mode", required=True, choices=("eager", "lazy-writeback", "lazy-readonly", "fail-fast"))
    parser.add_argument("--spec", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--parity-out", type=Path)
    parser.add_argument("--drain-batch", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()

    if args.mode == "fail-fast":
        res = run_fail_fast_check(args.db)
        args.out.write_text(json.dumps(res))
        return

    spec = json.loads(args.spec.read_text())
    metrics, parity = run_mode(
        args.db,
        args.mode,
        spec["sample_behind_ids"],
        spec["sample_control_ids"],
        drain_batch=args.drain_batch,
        repeats=args.repeats,
    )
    args.out.write_text(json.dumps(metrics))
    if args.parity_out is not None:
        args.parity_out.write_text(json.dumps(parity))


if __name__ == "__main__":
    main()
