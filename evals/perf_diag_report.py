"""Post-run analyzer and reporter for temporary scale-4 perf diagnostic instrumentation."""

from __future__ import annotations

import json
import math
import os
import statistics
import time
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

MISS_MS = 100.0
SQLITE_WRITE_PHASES = (
    "answer_req_sql_ms",
    "answer_next_seq_sql_ms",
    "inert_paused_sql_ms",
    "tx_begin_ms",
    "next_seq_sql_ms",
    "sql_events_insert_ms",
    "sql_fts_insert_ms",
    "sql_outbox_insert_ms",
    "sql_receipt_meta_ms",
    "sql_done_queued_del_ms",
    "persist_spend_base_ms",
    "persist_subjects_sql_ms",
    "persist_refs_ms",
    "persist_task_agg_ms",
    "persist_spend_agg_ms",
    "persist_meta_sql_ms",
    "route_refs_ms",
    "tx_commit_ms",
)


def _r(v: float | None, digits: int = 3) -> float | None:
    return None if v is None else round(float(v), digits)


def _stats(vals: Sequence[float]) -> dict[str, Any]:
    if not vals:
        return {"n": 0}
    s = sorted(float(v) for v in vals)
    n = len(s)
    return {
        "n": n,
        "min": round(s[0], 3),
        "med": round(statistics.median(s), 3),
        "p95": round(s[min(n - 1, math.ceil(0.95 * n) - 1)], 3),
        "p99": round(s[min(n - 1, math.ceil(0.99 * n) - 1)], 3),
        "max": round(s[-1], 3),
        "sum": round(sum(s), 3),
    }


def _overlap_ms(a0: int, a1: int, b0: int, b1: int) -> float:
    lo, hi = max(a0, b0), min(a1, b1)
    return (hi - lo) / 1e6 if hi > lo else 0.0


def _load_records(diag_dir: Path) -> tuple[list[dict[str, Any]], int]:
    records: list[dict[str, Any]] = []
    total_bytes = 0
    if not diag_dir.is_dir():
        return records, 0
    for f in sorted(diag_dir.glob("*.jsonl")):
        raw = f.read_bytes()
        total_bytes += len(raw)
        for line in raw.splitlines():
            if not line.strip():
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return records, total_bytes


def _calibrate_observer(tmp_dir: Path) -> dict[str, float]:
    n = 10_000
    t0 = time.monotonic_ns()
    for _ in range(n):
        time.monotonic_ns()
    t1 = time.monotonic_ns()
    ns_mono = (t1 - t0) / n

    phases: dict[str, float] = {}
    t0 = time.monotonic_ns()
    for _ in range(n):
        phases["x"] = phases.get("x", 0.0) + 0.1
    t1 = time.monotonic_ns()
    ns_phase = (t1 - t0) / n

    buf: list[dict[str, Any]] = []
    m = 2_000
    t0 = time.monotonic_ns()
    for i in range(m):
        buf.append({"type": "x", "i": i, "t0_ns": t0})
    t1 = time.monotonic_ns()
    ns_record = (t1 - t0) / m

    sample_line = (json.dumps({"type": "cli_op", "op": "cli show drive list|warm|0", "phases": {"query_sql_ms": 1.2}}) + "\n").encode()
    probe = tmp_dir / ".calib.jsonl"
    w_runs = 50
    t0 = time.monotonic_ns()
    for _ in range(w_runs):
        fd = os.open(probe, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            os.write(fd, sample_line)
        finally:
            os.close(fd)
    t1 = time.monotonic_ns()
    probe.unlink(missing_ok=True)
    ms_cli_write = ((t1 - t0) / w_runs) / 1e6

    return {
        "ns_per_monotonic_ns": round(ns_mono, 1),
        "ns_per_phase_update": round(ns_phase, 1),
        "ns_per_record_append": round(ns_record, 1),
        "ms_per_cli_diag_write": round(ms_cli_write, 4),
    }


def _find_overlaps(
    t0: int,
    t1: int,
    bg_events: Sequence[dict[str, Any]],
    *,
    pad_ns: int = 5_000_000,
    exclude_pid_t0: tuple[int, int] | None = None,
) -> list[dict[str, Any]]:
    hits: list[dict[str, Any]] = []
    for ev in bg_events:
        e0, e1 = int(ev.get("t0_ns") or 0), int(ev.get("t1_ns") or 0)
        if e1 < t0 - pad_ns or e0 > t1 + pad_ns:
            continue
        if exclude_pid_t0 is not None and (ev.get("pid"), e0) == exclude_pid_t0:
            continue
        ov = _overlap_ms(t0, t1, e0, e1)
        item: dict[str, Any] = {
            "type": ev["type"],
            "overlap_ms": round(ov, 3),
            "dur_ms": round(float(ev.get("dur_ms", (e1 - e0) / 1e6)), 3),
            "offset_start_ms": round((e0 - t0) / 1e6, 3),
        }
        if ev["type"] == "wal_checkpoint":
            item |= {"busy": ev.get("busy"), "log": ev.get("log"), "checkpointed": ev.get("checkpointed")}
        elif ev["type"] == "wal_sync":
            item |= {"wal_bytes": ev.get("wal_bytes"), "gen": ev.get("gen")}
        elif ev["type"] == "gc":
            item |= {"gen": ev.get("gen"), "collected": ev.get("collected")}
        elif ev["type"] == "bg_write":
            item |= {"drive": ev.get("drive"), "kinds": ev.get("kinds")}
        elif ev["type"] == "timer_fire":
            item |= {"drive": ev.get("drive")}
        hits.append(item)
    hits.sort(key=lambda x: (-x["overlap_ms"], -x["dur_ms"]))
    return hits


def _analyze_startup(
    client_ops: Sequence[dict[str, Any]],
    by_type: Mapping[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    starts_c = [c for c in client_ops if c["op"] == "startup"]
    ds_by_pid = {r["pid"]: r for r in by_type.get("daemon_startup", [])}
    st_started_by_pid = {r["pid"]: r for r in by_type.get("startup_started", [])}
    drives_by_pid: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for r in by_type.get("startup_drive", []):
        drives_by_pid[r["pid"]].append(r)

    per_start: list[dict[str, Any]] = []
    for c in starts_c:
        pid = c.get("pid")
        ds = ds_by_pid.get(pid) if pid is not None else None
        dr_recs = drives_by_pid.get(pid, []) if pid is not None else []
        ss = st_started_by_pid.get(pid) if pid is not None else None
        entry: dict[str, Any] = {"idx": c["idx"], "pid": pid, "wall_ms": round(c["wall_ms"], 3)}
        if ds is not None:
            ph = ds.get("phases", {})
            imp_t0 = int(ds.get("import_t0_ns") or 0)
            cmd_t0 = int(ds.get("daemon_cmd_ns") or 0)
            ready_t = int(ds.get("ready_ns") or 0)
            entry["phases_ms"] = {
                "spawn_to_import_ms": round((imp_t0 - c["t0_ns"]) / 1e6, 3) if imp_t0 else None,
                "import_to_cmd_ms": round((cmd_t0 - imp_t0) / 1e6, 3) if imp_t0 and cmd_t0 else None,
                "cfg_secrets_ms": _r(ph.get("cfg_secrets_ms", 0.0)),
                "serve_pre_store_ms": _r(ph.get("serve_pre_store_ms", 0.0)),
                "store_init_ms": _r(ph.get("store_init_ms", 0.0)),
                "store_connect_schema_ms": _r(ph.get("store_connect_schema_ms", 0.0)),
                "store_ensure_aggs_ms": _r(ph.get("store_ensure_aggs_ms", 0.0)),
                "drives_open_ms": _r(ph.get("drives_open_ms", 0.0)),
                "web_listen_ms": _r(ph.get("web_listen_ms", 0.0)),
                "running_started_ms": _r(ph.get("running_started_ms", 0.0)),
                "checkpointer_start_ms": _r(ph.get("checkpointer_start_ms", 0.0)),
                "gc_freeze_ms": _r(ph.get("gc_freeze_ms", 0.0)),
                "sock_listen_resume_ms": _r(ph.get("sock_listen_resume_ms", 0.0)),
                "readiness_poll_ms": round((c["t1_ns"] - ready_t) / 1e6, 3) if ready_t else None,
            }
            entry["counts"] = dict(ds.get("counts", {})) | {"n_drives": ds.get("n_drives", len(dr_recs))}
        if dr_recs:
            cum_phases: dict[str, float] = defaultdict(float)
            kind_counts: Counter[str] = Counter()
            total_rows = 0
            total_bytes = 0
            for d in dr_recs:
                for k, v in d.get("phases", {}).items():
                    cum_phases[k] += float(v)
                cnt = d.get("counts", {})
                total_rows += int(cnt.get("rows", 0))
                total_bytes += int(cnt.get("raw_bytes", 0))
                for k, v in (d.get("kind_counts") or {}).items():
                    kind_counts[k] += int(v)
            top5 = sorted(dr_recs, key=lambda x: x.get("dur_ms", 0.0), reverse=True)[:5]
            entry["drives_open_breakdown"] = {
                "n_drives": len(dr_recs),
                "total_rows": total_rows,
                "total_raw_mb": round(total_bytes / (1024 * 1024), 2),
                "kind_counts": dict(kind_counts.most_common()),
                "cumulative_ms": {k: round(v, 3) for k, v in sorted(cum_phases.items(), key=lambda kv: -kv[1])},
                "per_drive_ms": {
                    "total": _stats([d.get("dur_ms", 0.0) for d in dr_recs]),
                    "load_sql": _stats([d.get("phases", {}).get("load_sql_ms", 0.0) for d in dr_recs]),
                    "decode": _stats([d.get("phases", {}).get("decode_ms", 0.0) for d in dr_recs]),
                    "index_total": _stats([d.get("phases", {}).get("index_total_ms", 0.0) for d in dr_recs]),
                    "index_ordered": _stats([d.get("phases", {}).get("index_ordered_ms", 0.0) for d in dr_recs]),
                    "index_edges": _stats([d.get("phases", {}).get("index_edges_ms", 0.0) for d in dr_recs]),
                    "index_active_links": _stats([d.get("phases", {}).get("index_active_links_ms", 0.0) for d in dr_recs]),
                },
                "slowest_drives": [
                    {
                        "drive": d["drive"],
                        "dur_ms": round(d.get("dur_ms", 0.0), 3),
                        "rows": d.get("counts", {}).get("rows", 0),
                        "load_sql_ms": round(d.get("phases", {}).get("load_sql_ms", 0.0), 3),
                        "decode_ms": round(d.get("phases", {}).get("decode_ms", 0.0), 3),
                        "index_total_ms": round(d.get("phases", {}).get("index_total_ms", 0.0), 3),
                    }
                    for d in top5
                ],
            }
        if ss is not None:
            entry["running_started_breakdown"] = {
                "dur_ms": round(ss.get("dur_ms", 0.0), 3),
                "phases_ms": {k: round(v, 3) for k, v in sorted(ss.get("phases", {}).items(), key=lambda kv: -kv[1])},
                "counts": dict(ss.get("counts", {})),
            }
        per_start.append(entry)

    # Compute medians across starts
    med_phases: dict[str, float] = {}
    phase_keys = sorted({k for s in per_start for k in s.get("phases_ms", {})})
    for k in phase_keys:
        vals = [s["phases_ms"][k] for s in per_start if k in s.get("phases_ms", {}) and s["phases_ms"][k] is not None]
        if vals:
            med_phases[k] = round(statistics.median(vals), 3)
    med_open: dict[str, float] = {}
    open_keys = sorted({k for s in per_start for k in s.get("drives_open_breakdown", {}).get("cumulative_ms", {})})
    for k in open_keys:
        vals = [s["drives_open_breakdown"]["cumulative_ms"][k] for s in per_start if k in s.get("drives_open_breakdown", {}).get("cumulative_ms", {})]
        if vals:
            med_open[k] = round(statistics.median(vals), 3)
    return {
        "wall_ms": _stats([s["wall_ms"] for s in per_start]),
        "median_phases_ms": med_phases,
        "median_drives_open_cumulative_ms": dict(sorted(med_open.items(), key=lambda kv: -kv[1])),
        "per_start": per_start,
    }


def _analyze_cli(
    client_ops: Sequence[dict[str, Any]],
    by_type: Mapping[str, list[dict[str, Any]]],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    cli_by_tag = {r.get("diag_op", ""): r for r in by_type.get("cli_op", []) if r.get("diag_op")}
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    matched_by_tag: dict[str, dict[str, Any]] = {}

    for c in client_ops:
        if not c["op"].startswith("cli "):
            continue
        rec = cli_by_tag.get(c["tag"])
        entry: dict[str, Any] = {"idx": c["idx"], "wall_ms": c["wall_ms"], "t0_ns": c["t0_ns"], "t1_ns": c["t1_ns"]}
        if rec is not None:
            ph = rec.get("phases", {})
            cnt = rec.get("counts", {})
            imp_t0 = int(rec.get("import_t0_ns") or 0)
            main_t0 = int(rec.get("main_start_ns") or 0)
            main_t1 = int(rec.get("main_end_ns") or 0)
            spawn_py_ms = (imp_t0 - c["t0_ns"]) / 1e6 if imp_t0 else 0.0
            ccu_imp_ms = float(ph.get("ccu_import_ms", 0.0))
            proc_spawn_ms = (main_t0 - c["t0_ns"]) / 1e6 if main_t0 else spawn_py_ms + ccu_imp_ms
            proc_exit_ms = (c["t1_ns"] - main_t1) / 1e6 if main_t1 else 0.0
            in_proc_ms = (main_t1 - main_t0) / 1e6 if main_t0 and main_t1 else 0.0
            entry |= {
                "matched": True,
                "proc_spawn_ms": proc_spawn_ms,
                "python_exec_ms": spawn_py_ms,
                "ccu_import_ms": ccu_imp_ms,
                "diag_import_ms": float(ph.get("diag_import_ms", 0.0)),
                "ro_import_ms": float(ph.get("ro_import_ms", 0.0)),
                "cli_click_import_ms": float(ph.get("cli_click_import_ms", 0.0)),
                "db_open_ms": float(ph.get("db_open_ms", 0.0)),
                "resolve_drive_ms": float(ph.get("resolve_drive_ms", 0.0)),
                "snapshot_ms": float(ph.get("snapshot_ms", 0.0)),
                "profiles_ms": float(ph.get("profiles_ms", 0.0)),
                "query_sql_ms": float(ph.get("query_sql_ms", 0.0)),
                "query_py_ms": float(ph.get("query_py_ms", 0.0)),
                "query_total_ms": float(ph.get("query_total_ms", 0.0)),
                "format_ms": float(ph.get("format_ms", 0.0)),
                "print_ms": float(ph.get("print_ms", 0.0)),
                "proc_exit_ms": proc_exit_ms,
                "process_overhead_ms": proc_spawn_ms + proc_exit_ms,
                "in_proc_work_ms": in_proc_ms - float(ph.get("diag_import_ms", 0.0)),
                "row_count": int(cnt.get("row_count", 0)),
                "output_bytes": int(cnt.get("output_bytes", 0)),
                "hooks": int(rec.get("hooks", 0)),
            }
        else:
            entry["matched"] = False
        grouped[c["op"]].append(entry)
        matched_by_tag[c["tag"]] = entry

    summary: dict[str, Any] = {}
    fields = (
        "wall_ms", "process_overhead_ms", "proc_spawn_ms", "python_exec_ms", "ccu_import_ms",
        "diag_import_ms", "ro_import_ms", "cli_click_import_ms", "db_open_ms",
        "resolve_drive_ms", "snapshot_ms", "profiles_ms",
        "query_sql_ms", "query_py_ms", "query_total_ms", "format_ms", "print_ms",
        "proc_exit_ms", "in_proc_work_ms",
    )
    for op, rows in sorted(grouped.items()):
        m_rows = [r for r in rows if r.get("matched")]
        op_sum: dict[str, Any] = {
            "count": len(rows),
            "matched": len(m_rows),
            "wall_ms": _stats([r["wall_ms"] for r in rows]),
        }
        if m_rows:
            op_sum["phases_ms"] = {
                f: _stats([r[f] for r in m_rows])
                for f in fields
                if f != "wall_ms" and any(r.get(f, 0.0) > 0 for r in m_rows)
            }
            op_sum["row_count"] = _stats([float(r["row_count"]) for r in m_rows])
            op_sum["output_bytes"] = _stats([float(r["output_bytes"]) for r in m_rows])
            med_wall = op_sum["wall_ms"]["med"]
            med_proc = op_sum["phases_ms"].get("process_overhead_ms", {}).get("med", 0.0)
            op_sum["process_overhead_pct"] = round(100.0 * med_proc / med_wall, 1) if med_wall else 0.0
        summary[op] = op_sum
    return summary, matched_by_tag


def _analyze_web_drives(
    client_ops: Sequence[dict[str, Any]],
    by_type: Mapping[str, list[dict[str, Any]]],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    wd_by_tag = {r.get("diag_op", ""): r for r in by_type.get("web_drives", []) if r.get("diag_op")}
    grouped: dict[str, list[tuple[dict[str, Any], dict[str, Any] | None]]] = defaultdict(list)
    matched_by_tag: dict[str, dict[str, Any]] = {}

    for c in client_ops:
        if not c["op"].startswith("web drives "):
            continue
        rec = wd_by_tag.get(c["tag"])
        grouped[c["op"]].append((c, rec))
        if rec is not None:
            matched_by_tag[c["tag"]] = rec

    out: dict[str, Any] = {}
    for op, pairs in sorted(grouped.items()):
        m_pairs = [(c, r) for c, r in pairs if r is not None]
        sec: dict[str, Any] = {
            "count": len(pairs),
            "matched": len(m_pairs),
            "wall_ms": _stats([c["wall_ms"] for c, _ in pairs]),
        }
        if m_pairs:
            sec["handler_ms"] = _stats([r["dur_ms"] for _, r in m_pairs])
            sec["client_overhead_ms"] = _stats([max(0.0, c["wall_ms"] - r["dur_ms"]) for c, r in m_pairs])
            req_phases = ("http_head_ms", "http_precheck_ms", "list_drives_sql_ms", "summaries_loop_ms", "sort_ms", "encode_redact_ms", "write_drain_ms")
            sec["request_phases_ms"] = {
                p: _stats([float(r.get("phases", {}).get(p, 0.0)) for _, r in m_pairs]) for p in req_phases
            }
            cum_keys = ("sql_ms", "decode_ms", "decode_schema_ms", "decode_row_ms", "snapshot_ms", "py_ms", "rows", "queries", "root_fallback_asks")
            sec["cumulative_across_drives"] = {
                k: _stats([float(r.get("cum", {}).get(k, 0.0)) for _, r in m_pairs]) for k in cum_keys
            }
            # Cumulative per-SQL-op across requests
            all_ops = sorted({ok for _, r in m_pairs for ok in (r.get("cum", {}).get("by_op") or {})})
            by_op_sum: dict[str, Any] = {}
            for ok in all_ops:
                sqls, decs, rows_l, qs_l = [], [], [], []
                for _, r in m_pairs:
                    v = (r.get("cum", {}).get("by_op") or {}).get(ok)
                    if v is not None:
                        sqls.append(float(v[0]))
                        decs.append(float(v[1]))
                        rows_l.append(float(v[2]))
                        qs_l.append(float(v[3]))
                by_op_sum[ok] = {
                    "sql_ms": _stats(sqls),
                    "decode_ms": _stats(decs),
                    "rows_med": round(statistics.median(rows_l), 1) if rows_l else 0,
                    "queries_med": round(statistics.median(qs_l), 1) if qs_l else 0,
                }
            sec["cumulative_by_query_op"] = by_op_sum
            # Per-summary distributions: report from median request and worst (max wall) request
            ordered = sorted(m_pairs, key=lambda cr: cr[0]["wall_ms"])
            med_req = ordered[len(ordered) // 2]
            max_req = ordered[-1]
            sec["n_drives"] = max_req[1].get("n_drives", 0)
            sec["per_summary_median_request"] = {
                "wall_ms": round(med_req[0]["wall_ms"], 3),
                "idx": med_req[0]["idx"],
                "per_summary": med_req[1].get("per_summary", {}),
            }
            sec["per_summary_worst_request"] = {
                "wall_ms": round(max_req[0]["wall_ms"], 3),
                "idx": max_req[0]["idx"],
                "per_summary": max_req[1].get("per_summary", {}),
            }
        out[op] = sec
    return out, matched_by_tag


def _analyze_web_other(
    client_ops: Sequence[dict[str, Any]],
    by_type: Mapping[str, list[dict[str, Any]]],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    wr_by_tag = {r.get("diag_op", ""): r for r in by_type.get("web_read", []) if r.get("diag_op")}
    grouped: dict[str, list[tuple[dict[str, Any], dict[str, Any] | None]]] = defaultdict(list)
    matched_by_tag: dict[str, dict[str, Any]] = {}

    for c in client_ops:
        if not c["op"].startswith("web ") or c["op"].startswith("web drives "):
            continue
        rec = wr_by_tag.get(c["tag"])
        grouped[c["op"]].append((c, rec))
        if rec is not None:
            matched_by_tag[c["tag"]] = rec

    out: dict[str, Any] = {}
    for op, pairs in sorted(grouped.items()):
        m_pairs = [(c, r) for c, r in pairs if r is not None]
        sec: dict[str, Any] = {"count": len(pairs), "matched": len(m_pairs), "wall_ms": _stats([c["wall_ms"] for c, _ in pairs])}
        if m_pairs:
            sec["handler_ms"] = _stats([r["dur_ms"] for _, r in m_pairs])
            sec["sql_ms"] = _stats([float((r.get("sub") or {}).get("sql_ms", 0.0)) for _, r in m_pairs])
            sec["decode_ms"] = _stats([float((r.get("sub") or {}).get("decode_ms", 0.0)) for _, r in m_pairs])
            sec["snapshot_ms"] = _stats([float((r.get("sub") or {}).get("snapshot_ms", 0.0)) for _, r in m_pairs])
            sec["rows"] = _stats([float((r.get("sub") or {}).get("rows", 0)) for _, r in m_pairs])
            sec["queries"] = _stats([float((r.get("sub") or {}).get("queries", 0)) for _, r in m_pairs])
        out[op] = sec
    return out, matched_by_tag


def _save_entry(
    c: dict[str, Any],
    rec: dict[str, Any] | None,
    bg_events: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "op": c["op"],
        "idx": c["idx"],
        "tag": c["tag"],
        "wall_ms": round(c["wall_ms"], 3),
        "t0_ns": c["t0_ns"],
        "t1_ns": c["t1_ns"],
        "matched": rec is not None,
    }
    ov = _find_overlaps(c["t0_ns"], c["t1_ns"], bg_events)
    out["overlaps"] = ov
    out["checkpoint_overlap_ms"] = round(sum(x["overlap_ms"] for x in ov if x["type"] == "wal_checkpoint"), 3)
    out["wal_sync_overlap_ms"] = round(sum(x["overlap_ms"] for x in ov if x["type"] == "wal_sync"), 3)
    out["gc_overlap_ms"] = round(sum(x["overlap_ms"] for x in ov if x["type"] == "gc"), 3)
    out["bg_write_overlap_ms"] = round(sum(x["overlap_ms"] for x in ov if x["type"] == "bg_write"), 3)
    if rec is not None:
        ph = dict(rec.get("phases", {}))
        cnt = dict(rec.get("counts", {}))
        s0, s1 = int(rec.get("t0_ns") or 0), int(rec.get("t1_ns") or 0)
        if s0:
            ph["client_to_server_ms"] = max(0.0, (s0 - c["t0_ns"]) / 1e6)
        if s1:
            ph["server_to_client_ms"] = max(0.0, (c["t1_ns"] - s1) / 1e6)
        sqlite_total = sum(float(ph.get(k, 0.0)) for k in SQLITE_WRITE_PHASES)
        out["drive"] = rec.get("drive")
        out["handler_ms"] = round(float(rec.get("dur_ms", 0.0)), 3)
        out["phases_ms"] = {k: round(float(v), 3) for k, v in ph.items() if float(v) > 0}
        out["counts"] = cnt
        out["rollups_ms"] = {
            "sqlite_total_ms": round(sqlite_total, 3),
            "fts_insert_ms": round(float(ph.get("sql_fts_insert_ms", 0.0)), 3),
            "tx_begin_ms": round(float(ph.get("tx_begin_ms", 0.0)), 3),
            "tx_commit_ms": round(float(ph.get("tx_commit_ms", 0.0)), 3),
            "deadline_scan_ms": round(float(ph.get("deadline_scan_ms", 0.0)), 3),
            "writer_queue_ms": round(float(ph.get("writer_queue_ms", 0.0)), 3),
            "writer_return_wait_ms": round(float(ph.get("writer_return_wait_ms", 0.0)), 3),
            "reduce_ms": round(float(ph.get("reduce_ms", 0.0)) + float(ph.get("answer_trial_reduce_ms", 0.0)), 3),
            "persist_total_ms": round(float(ph.get("persist_total_ms", 0.0)), 3),
            "slots_sync_ms": round(float(ph.get("slots_sync_ms", 0.0)), 3),
            "watchers_ms": round(float(ph.get("watchers_ms", 0.0)), 3),
            "checkpoint_overlap_ms": out["checkpoint_overlap_ms"],
            "wal_sync_overlap_ms": out["wal_sync_overlap_ms"],
            "gc_overlap_ms": out["gc_overlap_ms"],
            "bg_write_overlap_ms": out["bg_write_overlap_ms"],
        }
    return out


def _summarize_save_group(entries: Sequence[dict[str, Any]]) -> dict[str, Any]:
    matched = [e for e in entries if e["matched"]]
    phase_keys = sorted({k for e in matched for k in e.get("phases_ms", {})})
    rollup_keys = sorted({k for e in matched for k in e.get("rollups_ms", {})})
    top10 = sorted(entries, key=lambda x: x["wall_ms"], reverse=True)[:10]
    return {
        "count": len(entries),
        "matched": len(matched),
        "wall_ms": _stats([e["wall_ms"] for e in entries]),
        "handler_ms": _stats([e["handler_ms"] for e in matched]) if matched else {"n": 0},
        "rollups_ms": {k: _stats([e["rollups_ms"].get(k, 0.0) for e in matched]) for k in rollup_keys},
        "phases_ms": {k: _stats([e["phases_ms"].get(k, 0.0) for e in matched]) for k in phase_keys},
        "deadline_scans_per_op": _stats([float(e.get("counts", {}).get("deadline_scans", 0)) for e in matched]) if matched else {"n": 0},
        "deadline_subjects_scanned_per_op": _stats([float(e.get("counts", {}).get("deadline_subjects_scanned", 0)) for e in matched]) if matched else {"n": 0},
        "overlap_counts": {
            "wal_checkpoint": sum(1 for e in entries if e["checkpoint_overlap_ms"] > 0),
            "wal_sync": sum(1 for e in entries if e["wal_sync_overlap_ms"] > 0),
            "gc": sum(1 for e in entries if e["gc_overlap_ms"] > 0),
            "bg_write": sum(1 for e in entries if e["bg_write_overlap_ms"] > 0),
        },
        "top_slowest": top10,
    }


def _analyze_saves(
    client_ops: Sequence[dict[str, Any]],
    by_type: Mapping[str, list[dict[str, Any]]],
    bg_events: Sequence[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    ww_by_tag = {r.get("diag_op", ""): r for r in by_type.get("web_write", []) if r.get("diag_op")}
    ww_by_req = {r.get("request_id", ""): r for r in by_type.get("web_write", []) if r.get("request_id")}
    say_by_mark = {r.get("mark", ""): r for r in by_type.get("sock_req", []) if r.get("kind") == "say" and r.get("mark")}

    ans_cold: list[dict[str, Any]] = []
    ans_warm: list[dict[str, Any]] = []
    say_all: list[dict[str, Any]] = []
    matched_by_tag: dict[str, dict[str, Any]] = {}

    for c in client_ops:
        op = c["op"]
        if op in ("answer saved cold", "answer saved warm"):
            rec = ww_by_tag.get(c["tag"]) or ww_by_req.get(f"perf-{c['idx']}")
            ent = _save_entry(c, rec, bg_events)
            (ans_cold if op == "answer saved cold" else ans_warm).append(ent)
            matched_by_tag[c["tag"]] = ent
        elif op == "say saved":
            rec = say_by_mark.get(f"perf-send-{c['idx']}")
            ent = _save_entry(c, rec, bg_events)
            say_all.append(ent)
            matched_by_tag[c["tag"]] = ent

    pub_recs = by_type.get("publish_effect", [])
    pub_summary = {
        "count": len(pub_recs),
        "dur_ms": _stats([float(r.get("dur_ms", 0.0)) for r in pub_recs]),
        "wait_durable_ms": _stats([float(r.get("wait_durable_ms", 0.0)) for r in pub_recs]),
        "executor_ms": _stats([float(r.get("executor_ms", 0.0)) for r in pub_recs]),
    }
    return {
        "answer_cold": ans_cold[0] if ans_cold else None,
        "answer_warm": _summarize_save_group(ans_warm),
        "say_cold": say_all[0] if say_all else None,
        "say_saved_all": _summarize_save_group(say_all),
        "say_saved_warm": _summarize_save_group(say_all[1:]) if len(say_all) > 1 else {"count": 0},
        "say_publish_effect": pub_summary,
    }, matched_by_tag


def _analyze_background(by_type: Mapping[str, list[dict[str, Any]]]) -> dict[str, Any]:
    ckpts = by_type.get("wal_checkpoint", [])
    wsyncs = by_type.get("wal_sync", [])
    gcs = by_type.get("gc", [])
    bgs = by_type.get("bg_write", [])
    timers = by_type.get("timer_fire", [])

    bg_by_kind: dict[str, list[float]] = defaultdict(list)
    for b in bgs:
        k = ",".join(b.get("kinds") or ["unknown"])
        bg_by_kind[k].append(float(b.get("dur_ms", 0.0)))

    gc_by_gen: dict[str, list[float]] = defaultdict(list)
    for g in gcs:
        gc_by_gen[str(g.get("gen", -1))].append(float(g.get("dur_ms", 0.0)))

    return {
        "wal_checkpoint": {
            "count": len(ckpts),
            "dur_ms": _stats([float(r.get("dur_ms", 0.0)) for r in ckpts]),
            "busy_count": sum(1 for r in ckpts if r.get("busy")),
            "log_frames": _stats([float(r.get("log", 0)) for r in ckpts]),
            "checkpointed_frames": _stats([float(r.get("checkpointed", 0)) for r in ckpts]),
        },
        "wal_sync": {
            "count": len(wsyncs),
            "dur_ms": _stats([float(r.get("dur_ms", 0.0)) for r in wsyncs]),
            "wal_bytes": _stats([float(r.get("wal_bytes", 0)) for r in wsyncs]),
        },
        "gc": {
            "count": len(gcs),
            "dur_ms": _stats([float(r.get("dur_ms", 0.0)) for r in gcs]),
            "by_gen_ms": {k: _stats(v) for k, v in sorted(gc_by_gen.items())},
            "total_collected": sum(int(r.get("collected", 0)) for r in gcs),
        },
        "bg_write": {
            "count": len(bgs),
            "dur_ms": _stats([float(r.get("dur_ms", 0.0)) for r in bgs]),
            "by_kind_ms": {k: _stats(v) for k, v in sorted(bg_by_kind.items())},
        },
        "timer_fire": {
            "count": len(timers),
            "dur_ms": _stats([float(r.get("dur_ms", 0.0)) for r in timers]),
        },
    }


def _explain_late(
    c: dict[str, Any],
    cli_map: Mapping[str, dict[str, Any]],
    wd_map: Mapping[str, dict[str, Any]],
    wo_map: Mapping[str, dict[str, Any]],
    save_map: Mapping[str, dict[str, Any]],
    sock_shows: Sequence[dict[str, Any]],
    bg_events: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    op, tag, wall = c["op"], c["tag"], c["wall_ms"]
    ov = _find_overlaps(c["t0_ns"], c["t1_ns"], bg_events)
    reasons: list[str] = []
    detail: dict[str, Any] = {}

    if tag in save_map:
        ent = save_map[tag]
        detail = {
            "drive": ent.get("drive"),
            "handler_ms": ent.get("handler_ms"),
            "rollups_ms": ent.get("rollups_ms"),
            "top_phases_ms": dict(sorted((ent.get("phases_ms") or {}).items(), key=lambda kv: -kv[1])[:12]),
            "counts": ent.get("counts"),
        }
        ph = ent.get("phases_ms") or {}
        ru = ent.get("rollups_ms") or {}
        for lbl, key in (
            ("fts_insert", "fts_insert_ms"),
            ("tx_commit", "tx_commit_ms"),
            ("tx_begin", "tx_begin_ms"),
            ("writer_queue", "writer_queue_ms"),
            ("writer_return_wait", "writer_return_wait_ms"),
            ("deadline_scans", "deadline_scan_ms"),
            ("persist_total", "persist_total_ms"),
            ("reduce", "reduce_ms"),
            ("slots_sync", "slots_sync_ms"),
            ("watchers", "watchers_ms"),
        ):
            if (v := float(ru.get(key, 0.0))) >= 5.0:
                extra = f" ({ent.get('counts', {}).get('deadline_scans', 0)} scans)" if lbl == "deadline_scans" else ""
                reasons.append(f"{lbl}={v:.1f}ms{extra}")
        for k in ("answer_req_sql_ms", "client_to_server_ms", "server_to_client_ms", "parse_flush_ms", "answer_flush_ms"):
            if (v := float(ph.get(k, 0.0))) >= 5.0:
                reasons.append(f"{k}={v:.1f}ms")
    elif tag in wd_map:
        rec = wd_map[tag]
        cum = rec.get("cum") or {}
        ph = rec.get("phases") or {}
        detail = {
            "handler_ms": round(rec["dur_ms"], 3),
            "client_overhead_ms": round(max(0.0, wall - rec["dur_ms"]), 3),
            "n_drives": rec.get("n_drives"),
            "cum": {k: (round(v, 3) if isinstance(v, float) else v) for k, v in cum.items() if k != "by_op"},
            "phases_ms": {k: round(v, 3) for k, v in ph.items()},
            "top_slowest_summaries": (rec.get("per_summary") or {}).get("top_slowest", []),
        }
        reasons.append(
            f"web_drives({rec.get('n_drives', 0)} summaries): sql={cum.get('sql_ms', 0):.1f}ms, "
            f"decode={cum.get('decode_ms', 0):.1f}ms (schema={cum.get('decode_schema_ms', 0):.1f}ms, "
            f"row={cum.get('decode_row_ms', 0):.1f}ms), snapshot={cum.get('snapshot_ms', 0):.1f}ms, "
            f"py={cum.get('py_ms', 0):.1f}ms, encode={ph.get('encode_redact_ms', 0):.1f}ms"
        )
        if (co := wall - rec["dur_ms"]) >= 10.0:
            reasons.append(f"client/http_gap={co:.1f}ms")
    elif tag in wo_map:
        rec = wo_map[tag]
        sub = rec.get("sub") or {}
        detail = {
            "path": rec.get("path"),
            "handler_ms": round(rec["dur_ms"], 3),
            "client_overhead_ms": round(max(0.0, wall - rec["dur_ms"]), 3),
            "sql_ms": round(float(sub.get("sql_ms", 0.0)), 3),
            "decode_ms": round(float(sub.get("decode_ms", 0.0)), 3),
            "snapshot_ms": round(float(sub.get("snapshot_ms", 0.0)), 3),
            "rows": sub.get("rows", 0),
            "queries": sub.get("queries", 0),
        }
        reasons.append(
            f"web_read({rec.get('path')}): handler={rec['dur_ms']:.1f}ms (sql={sub.get('sql_ms', 0):.1f}ms, "
            f"decode={sub.get('decode_ms', 0):.1f}ms, rows={sub.get('rows', 0)})"
        )
        if (co := wall - rec["dur_ms"]) >= 10.0:
            reasons.append(f"client/http_gap={co:.1f}ms")
    elif tag in cli_map and cli_map[tag].get("matched"):
        ent = cli_map[tag]
        detail = {
            k: round(ent[k], 3) if isinstance(ent[k], float) else ent[k]
            for k in (
                "process_overhead_ms", "proc_spawn_ms", "proc_exit_ms", "ro_import_ms", "cli_click_import_ms",
                "db_open_ms", "resolve_drive_ms", "snapshot_ms", "profiles_ms", "query_sql_ms", "query_py_ms",
                "query_total_ms", "format_ms", "print_ms", "row_count", "output_bytes",
            )
            if ent.get(k)
        }
        reasons.append(
            f"cli: process_overhead={ent['process_overhead_ms']:.1f}ms "
            f"(spawn={ent['proc_spawn_ms']:.1f}ms, exit={ent['proc_exit_ms']:.1f}ms), "
            f"work={ent['in_proc_work_ms']:.1f}ms "
            f"(sql={ent['query_sql_ms']:.1f}ms, py={ent['query_py_ms']:.1f}ms, "
            f"query_tot={ent['query_total_ms']:.1f}ms, rows={ent['row_count']})"
        )
    elif op == "read during search":
        # Match by timestamp overlap on sock_req kind="show"
        hit = max(
            sock_shows,
            key=lambda r: _overlap_ms(c["t0_ns"], c["t1_ns"], int(r["t0_ns"]), int(r["t1_ns"])),
            default=None,
        )
        if hit is not None and _overlap_ms(c["t0_ns"], c["t1_ns"], int(hit["t0_ns"]), int(hit["t1_ns"])) > 0:
            ph = hit.get("phases", {})
            detail = {"handler_ms": round(hit["dur_ms"], 3), "phases_ms": {k: round(v, 3) for k, v in ph.items()}}
            reasons.append(
                f"sock_show: handler={hit['dur_ms']:.1f}ms, to_thread_queue={ph.get('to_thread_queue_ms', 0):.1f}ms, "
                f"read_request={ph.get('read_request_ms', 0):.1f}ms"
            )

    for o in ov:
        if o["overlap_ms"] > 0 or o["dur_ms"] >= 5.0:
            extra = ""
            if o["type"] == "wal_checkpoint":
                extra = f" busy={o.get('busy')} log={o.get('log')} ckpted={o.get('checkpointed')}"
            elif o["type"] == "gc":
                extra = f" gen={o.get('gen')} collected={o.get('collected')}"
            elif o["type"] == "bg_write":
                extra = f" kinds={o.get('kinds')} drive={o.get('drive')}"
            reasons.append(f"overlap {o['type']}({o['overlap_ms']:.1f}ms of {o['dur_ms']:.1f}ms{extra})")

    if not reasons:
        reasons.append("unmatched/unexplained (likely OS scheduling or client-side jitter)")

    return {
        "op": op,
        "idx": c["idx"],
        "wall_ms": round(wall, 3),
        "t0_ns": c["t0_ns"],
        "t1_ns": c["t1_ns"],
        "detail": detail,
        "overlaps": ov,
        "explanation": reasons,
    }


def build_report(
    diag_dir: Path,
    client_ops: Sequence[dict[str, Any]],
    meta: Mapping[str, Any],
) -> dict[str, Any]:
    records, total_bytes = _load_records(diag_dir)
    calib = _calibrate_observer(diag_dir)
    by_type: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in records:
        by_type[str(r.get("type", "unknown"))].append(r)

    bg_events = [
        r
        for t in ("wal_checkpoint", "wal_sync", "gc", "bg_write", "timer_fire")
        for r in by_type.get(t, [])
    ]

    startup = _analyze_startup(client_ops, by_type)
    cli, cli_map = _analyze_cli(client_ops, by_type)
    web_drives, wd_map = _analyze_web_drives(client_ops, by_type)
    web_other, wo_map = _analyze_web_other(client_ops, by_type)
    saves, save_map = _analyze_saves(client_ops, by_type, bg_events)
    background = _analyze_background(by_type)

    sock_shows = [r for r in by_type.get("sock_req", []) if r.get("kind") == "show"]
    ack_ops = [c for c in client_ops if c.get("ack")]
    late_raw = sorted((c for c in ack_ops if c["wall_ms"] > MISS_MS), key=lambda x: -x["wall_ms"])
    late_operations = [_explain_late(c, cli_map, wd_map, wo_map, save_map, sock_shows, bg_events) for c in late_raw]

    # Observer effect report
    daemon_metas = [r for r in by_type.get("diag_meta", []) if r.get("role") == "daemon"]
    total_daemon_hooks = sum(int(m.get("hooks", 0)) for m in daemon_metas)
    total_daemon_records = sum(int(m.get("records", 0)) for m in daemon_metas)
    daemon_prior_flush_ms = sum(float(m.get("prior_flush_ms", 0.0)) for m in daemon_metas)
    cli_recs = by_type.get("cli_op", [])
    cli_diag_imp_med = statistics.median([float(r.get("phases", {}).get("diag_import_ms", 0.0)) for r in cli_recs]) if cli_recs else 0.0
    cli_hooks_med = statistics.median([int(r.get("hooks", 0)) for r in cli_recs]) if cli_recs else 0.0

    # Estimate per-op hook overhead
    ns_hook = calib["ns_per_monotonic_ns"] * 2 + calib["ns_per_phase_update"]
    n_drives = int(meta.get("n_drives") or 0)
    est_web_drives_ms = (n_drives * 24 * ns_hook + calib["ns_per_record_append"]) / 1e6
    est_save_ms = (45 * ns_hook + calib["ns_per_record_append"]) / 1e6
    est_startup_ms = (n_drives * 20 * ns_hook + n_drives * calib["ns_per_record_append"]) / 1e6
    est_cli_ms = cli_diag_imp_med + (cli_hooks_med * ns_hook) / 1e6 + calib["ms_per_cli_diag_write"]

    def _pct(est: float, med: float | None) -> float | None:
        return round(100.0 * est / med, 2) if med and med > 0 else None

    observer_effect = {
        "calibration": calib,
        "jsonl_total_bytes": total_bytes,
        "jsonl_total_mb": round(total_bytes / (1024 * 1024), 3),
        "total_records": len(records),
        "daemon_processes": len(daemon_metas),
        "daemon_total_hooks": total_daemon_hooks,
        "daemon_total_records": total_daemon_records,
        "daemon_est_buffer_mb": round(total_daemon_records * 1024 / (1024 * 1024), 3),
        "daemon_startup_flush_ms": round(daemon_prior_flush_ms, 3),
        "daemon_flushes_during_timed_ops": 0,
        "cli_diag_import_med_ms": round(cli_diag_imp_med, 4),
        "estimated_overhead_per_op": {
            "startup": {"est_ms": round(est_startup_ms, 3), "pct_of_median": _pct(est_startup_ms, startup["wall_ms"].get("med"))},
            "cli_show_drive_list_warm": {
                "est_ms": round(est_cli_ms, 3),
                "pct_of_median": _pct(est_cli_ms, cli.get("cli show drive list warm", {}).get("wall_ms", {}).get("med")),
            },
            "web_drives_warm": {
                "est_ms": round(est_web_drives_ms, 3),
                "pct_of_median": _pct(est_web_drives_ms, web_drives.get("web drives warm", {}).get("wall_ms", {}).get("med")),
            },
            "answer_saved_warm": {
                "est_ms": round(est_save_ms, 3),
                "pct_of_median": _pct(est_save_ms, saves["answer_warm"]["wall_ms"].get("med")),
            },
            "say_saved": {
                "est_ms": round(est_save_ms, 3),
                "pct_of_median": _pct(est_save_ms, saves["say_saved_all"]["wall_ms"].get("med")),
            },
        },
    }

    return {
        "meta": {
            **dict(meta),
            "total_ack_ops": len(ack_ops),
            "total_late_ops": len(late_operations),
        },
        "startup": startup,
        "cli": cli,
        "web_drives": web_drives,
        "web_other": web_other,
        "saves": saves,
        "background": background,
        "late_operations": late_operations,
        "observer_effect": observer_effect,
    }


def format_summary(report: Mapping[str, Any]) -> str:
    lines: list[str] = []
    meta = report["meta"]
    lines.append(
        f"=== PERF DIAGNOSTIC SUMMARY ({meta.get('events', 0):,} events, {meta.get('n_drives', 0)} drives, "
        f"{meta.get('total_late_ops', 0)}/{meta.get('total_ack_ops', 0)} late >100ms) ==="
    )

    st = report["startup"]
    lines.append(f"\n[1] STARTUP (n={st['wall_ms'].get('n', 0)}, med={st['wall_ms'].get('med')}ms, max={st['wall_ms'].get('max')}ms):")
    for k, v in sorted(st.get("median_phases_ms", {}).items(), key=lambda kv: -kv[1]):
        if v >= 1.0:
            lines.append(f"  {k:28} {v:9.1f} ms")
    if open_c := st.get("median_drives_open_cumulative_ms"):
        lines.append("  drives_open cumulative (all drives):")
        for k, v in list(open_c.items())[:10]:
            lines.append(f"    {k:26} {v:9.1f} ms")
    if st["per_start"] and (ss := st["per_start"][0].get("running_started_breakdown")):
        lines.append(f"  running.started() total={ss['dur_ms']:.1f}ms: " + ", ".join(f"{k}={v:.1f}ms" for k, v in list(ss["phases_ms"].items())[:6]))

    lines.append("\n[2] CLI LIST vs PROCESS OVERHEAD (warm medians):")
    for op, data in sorted(report["cli"].items()):
        if not op.endswith(" warm"):
            continue
        ph = data.get("phases_ms", {})
        w = data["wall_ms"].get("med", 0.0)
        p_ov = ph.get("process_overhead_ms", {}).get("med", 0.0)
        q_sql = ph.get("query_sql_ms", {}).get("med", 0.0)
        q_tot = ph.get("query_total_ms", {}).get("med", 0.0)
        rows = data.get("row_count", {}).get("med", 0.0)
        lines.append(
            f"  {op:28} wall={w:6.1f}ms (p99={data['wall_ms'].get('p99', 0):6.1f} max={data['wall_ms'].get('max', 0):6.1f}) "
            f"proc_ov={p_ov:5.1f}ms ({data.get('process_overhead_pct', 0):4.1f}%) "
            f"query_tot={q_tot:5.1f}ms sql={q_sql:5.1f}ms rows={rows:.0f}"
        )

    lines.append("\n[3] WEB DRIVES (/api/drives) SQL/DECODE:")
    for op, data in sorted(report["web_drives"].items()):
        w = data["wall_ms"]
        cum = data.get("cumulative_across_drives", {})
        lines.append(
            f"  {op:18} n={w.get('n', 0):3d} wall med={w.get('med', 0):6.1f} p99={w.get('p99', 0):6.1f} max={w.get('max', 0):6.1f}ms "
            f"(drives={data.get('n_drives', 0)}, cum_sql={cum.get('sql_ms', {}).get('med', 0):.1f}ms, "
            f"cum_dec={cum.get('decode_ms', {}).get('med', 0):.1f}ms [schema={cum.get('decode_schema_ms', {}).get('med', 0):.1f} row={cum.get('decode_row_ms', {}).get('med', 0):.1f}], "
            f"snap={cum.get('snapshot_ms', {}).get('med', 0):.1f}ms, py={cum.get('py_ms', {}).get('med', 0):.1f}ms, "
            f"rows={cum.get('rows', {}).get('med', 0):.0f}, fallback_asks={cum.get('root_fallback_asks', {}).get('max', 0):.0f})"
        )
        if op == "web drives warm":
            for qop, qd in sorted((data.get("cumulative_by_query_op") or {}).items(), key=lambda kv: -(kv[1]["sql_ms"].get("med", 0) + kv[1]["decode_ms"].get("med", 0))):
                lines.append(
                    f"    op={qop:18} sql_med={qd['sql_ms'].get('med', 0):5.1f}ms (max={qd['sql_ms'].get('max', 0):5.1f}) "
                    f"dec_med={qd['decode_ms'].get('med', 0):5.1f}ms rows={qd['rows_med']:.0f} q={qd['queries_med']:.0f}"
                )
            for tag_lbl, key_ps in (("per-summary (median req)", "per_summary_median_request"), ("per-summary (worst req)", "per_summary_worst_request")):
                ps = (data.get(key_ps) or {}).get("per_summary") or {}
                if ps.get("total_ms"):
                    t, sq, dc = ps["total_ms"], ps.get("sql_ms") or {}, ps.get("decode_ms") or {}
                    lines.append(
                        f"    {tag_lbl:24} total med={t.get('med', 0):.2f} p95={t.get('p95', 0):.2f} max={t.get('max', 0):.2f}ms | "
                        f"sql med={sq.get('med', 0):.2f} max={sq.get('max', 0):.2f} | dec med={dc.get('med', 0):.2f} max={dc.get('max', 0):.2f}ms"
                    )

    lines.append("\n[4] SAVES (cold & warm wall phases):")
    saves = report["saves"]
    for cold_lbl, cold_key in (("answer_cold", "answer_cold"), ("say_cold", "say_cold")):
        if ac := saves.get(cold_key):
            ru = ac.get("rollups_ms", {})
            lines.append(
                f"  {cold_lbl:12} wall={ac['wall_ms']:.1f}ms handler={ac.get('handler_ms', 0):.1f}ms "
                f"fts={ru.get('fts_insert_ms', 0):.1f}ms sqlite={ru.get('sqlite_total_ms', 0):.1f}ms "
                f"(begin={ru.get('tx_begin_ms', 0):.1f} commit={ru.get('tx_commit_ms', 0):.1f}) "
                f"deadlines={ru.get('deadline_scan_ms', 0):.1f}ms ({ac.get('counts', {}).get('deadline_scans', 0)}x) "
                f"w_queue={ru.get('writer_queue_ms', 0):.1f}ms ckpt_ov={ac['checkpoint_overlap_ms']:.1f}ms"
            )
    for label, key in (("answer_warm", "answer_warm"), ("say_saved", "say_saved_all")):
        sec = saves.get(key, {})
        if not sec or not sec.get("count"):
            continue
        w = sec["wall_ms"]
        ru = sec.get("rollups_ms", {})
        lines.append(
            f"  {label:12} n={w['n']:3d} wall med={w['med']:.1f} p99={w['p99']:.1f} max={w['max']:.1f}ms | "
            f"sqlite med={ru.get('sqlite_total_ms', {}).get('med', 0):.1f}/max={ru.get('sqlite_total_ms', {}).get('max', 0):.1f} "
            f"fts med={ru.get('fts_insert_ms', {}).get('med', 0):.1f}/max={ru.get('fts_insert_ms', {}).get('max', 0):.1f} "
            f"deadlines med={ru.get('deadline_scan_ms', {}).get('med', 0):.1f}/max={ru.get('deadline_scan_ms', {}).get('max', 0):.1f} "
            f"w_queue max={ru.get('writer_queue_ms', {}).get('max', 0):.1f} "
            f"ckpt_ov_cnt={sec['overlap_counts']['wal_checkpoint']}"
        )
    if (pe := saves.get("say_publish_effect")) and pe.get("count"):
        lines.append(
            f"  say_publish  n={pe['count']:3d} dur med={pe['dur_ms'].get('med', 0):.1f}/max={pe['dur_ms'].get('max', 0):.1f}ms | "
            f"wait_durable med={pe['wait_durable_ms'].get('med', 0):.1f}/max={pe['wait_durable_ms'].get('max', 0):.1f}ms | "
            f"exec med={pe['executor_ms'].get('med', 0):.1f}/max={pe['executor_ms'].get('max', 0):.1f}ms"
        )

    bg = report["background"]
    lines.append("\n[5] BACKGROUND EVENTS:")
    lines.append(
        f"  wal_checkpoint: n={bg['wal_checkpoint']['count']} med={bg['wal_checkpoint']['dur_ms'].get('med', 0)}ms "
        f"max={bg['wal_checkpoint']['dur_ms'].get('max', 0)}ms busy={bg['wal_checkpoint']['busy_count']}"
    )
    lines.append(
        f"  wal_sync:       n={bg['wal_sync']['count']} med={bg['wal_sync']['dur_ms'].get('med', 0)}ms "
        f"max={bg['wal_sync']['dur_ms'].get('max', 0)}ms"
    )
    lines.append(
        f"  gc:             n={bg['gc']['count']} max={bg['gc']['dur_ms'].get('max', 0)}ms "
        f"total={bg['gc']['dur_ms'].get('sum', 0)}ms"
    )
    lines.append(
        f"  bg_write:       n={bg['bg_write']['count']} max={bg['bg_write']['dur_ms'].get('max', 0)}ms "
        f"timer_fire: n={bg['timer_fire']['count']} max={bg['timer_fire']['dur_ms'].get('max', 0)}ms"
    )

    late = report["late_operations"]
    lines.append(f"\n[6] LATE OPERATIONS (>100ms, count={len(late)}):")
    for item in late:
        lines.append(f"  {item['op']:26} #{item['idx']:<3d} wall={item['wall_ms']:7.1f}ms -> {'; '.join(item['explanation'])}")

    oe = report["observer_effect"]
    lines.append("\n[7] OBSERVER EFFECT:")
    lines.append(
        f"  records={oe['total_records']} ({oe['jsonl_total_mb']:.3f} MB), daemon_buf_est={oe['daemon_est_buffer_mb']:.3f} MB, "
        f"startup_flush={oe['daemon_startup_flush_ms']:.2f}ms, flushes_during_ops=0"
    )
    for k, v in oe["estimated_overhead_per_op"].items():
        pct_s = "-" if v["pct_of_median"] is None else f"{v['pct_of_median']}%"
        lines.append(f"  {k:28} est={v['est_ms']:.3f}ms ({pct_s} of median)")
    return "\n".join(lines)
