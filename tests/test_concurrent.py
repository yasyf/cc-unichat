from __future__ import annotations

import importlib.util
import json
import os
import socket
import subprocess
import sys
from pathlib import Path


def load_concurrent():
    spec = importlib.util.spec_from_file_location("concurrent_reads_eval", Path(__file__).parent.parent / "evals" / "concurrent_reads.py")
    assert spec and spec.loader
    sys.modules[spec.name] = (mod := importlib.util.module_from_spec(spec))
    spec.loader.exec_module(mod)
    return mod


def _passing_report(conc):
    fast = {"n": 5, "median_ms": 20.0, "p99_ms": 40.0, "max_ms": 45.0, "misses_over_100ms": 0}
    c1, w2 = fast | {"n": 1}, fast | {"n": 2}
    ov_ok = {"total_reads": 10, "overlapping_reads": 6, "overlap_ratio": 0.6, "db_events_committed_during_reads": 12}
    p_ok = conc.classify_paused_reader(
        during_start=10.06, during_end=10.10, during_ms=40.0, during_title=conc.BEFORE_TITLE, after_title=conc.AFTER_TITLE,
        writer_start=10.0, released_at=10.8, writer_done=10.85, before_title=conc.BEFORE_TITLE, after_expected=conc.AFTER_TITLE,
    )

    def ok_surface(bucket: dict[str, float | int], *, with_ov: bool = True) -> dict[str, object]:
        return {"status": "ok", "cold": bucket, "warm": bucket, "all": bucket} | ({"overlap": ov_ok} if with_ov else {})

    r_proof = {
        "command": "ccu show", "subject": "ask-1", "verified_cold": 1, "verified_warm": 2,
        "reads": [
            {"phase": "cold", "spawn": 0, "subject": "ask-1", "verified": True},
            {"phase": "warm", "spawn": 1, "subject": "ask-1", "verified": True},
            {"phase": "warm", "spawn": 2, "subject": "ask-1", "verified": True},
        ],
    }
    w_proof = {
        "kind": "task.updated", "subject": "task-1", "verified_cold": 1, "verified_warm": 2,
        "events": [
            {"phase": "cold", "spawn": 0, "seq_before": 10, "seq": 11, "kind": "task.updated", "subject": "task-1", "priority": 100, "durable_verified": True},
            {"phase": "warm", "spawn": 1, "seq_before": 20, "seq": 21, "kind": "task.updated", "subject": "task-1", "priority": 101, "durable_verified": True},
            {"phase": "warm", "spawn": 2, "seq_before": 30, "seq": 31, "kind": "task.updated", "subject": "task-1", "priority": 102, "durable_verified": True},
        ],
    }
    return {
        "scale": 1.0,
        "arriving_events": {
            "scheduled": 20, "sent": 20, "completed": 20, "skipped": 0, "errors": 0,
            "db_seq_delta": 20, "ack": fast | {"n": 20},
        },
        "surfaces": {
            "event_apply_save": ok_surface(fast, with_ov=False) | {"overall": {"wall_median_ms": 2.0, "wall_max_ms": 15.0}},
            "startup_to_first_usable_read": {"status": "ok", "cold": c1, "warm": w2, "all": fast | {"n": 3}, "concurrent": False, "proof": r_proof},
            "startup_to_first_daemon_write": {"status": "ok", "cold": c1, "warm": w2, "all": fast | {"n": 3}, "concurrent": False, "proof": w_proof},
            "ccu_show_subject": ok_surface(fast),
            "ccu_show_summary": ok_surface(fast),
            "dashboard_render": ok_surface(fast),
        },
        "paused_writer": {
            "status": "ok", "verdict": "pass_non_blocking", "writer_paused": True, "writer_ok": True,
            "ccu_show": p_ok, "dashboard_api": p_ok,
        },
    }


def test_concurrent_eval_overlap_paused_writer_unavailable_and_gate_decisions(tmp_path: Path) -> None:
    conc = load_concurrent()

    # Tiny synthetic fixture + isolated apply-save reuse perf.py cleanly with zero defects
    fix = tmp_path / "fix.db"
    meta = conc.build_fixture(fix, 0.001)
    assert meta["decision"].startswith("dec-") and meta["decision_title"] == conc.DECISION_TITLE
    assert len(meta["active"]) == 4 and conc.meta_path(fix).is_file()
    ap = conc.measure_apply_save(0.001, rounds=2, workdir=tmp_path)
    assert ap["status"] == "ok" and not ap["defects"]
    assert ap["cold"]["n"] > 0 and ap["warm"]["n"] > 0

    # Interval overlap proof distinguishes overlapping vs disjoint read/arrival windows
    arrivals = [conc.ArrivalSample("webhook", 1.0, 1.0, 1.2, 200.0, True, 1)]
    ov_hit = conc.compute_overlap([conc.IntervalSample("warm", 1.1, 1.15, 50.0, True)], arrivals)
    ov_miss = conc.compute_overlap([conc.IntervalSample("warm", 2.0, 2.05, 50.0, True)], arrivals)
    assert ov_hit["overlapping_reads"] == 1 and ov_miss["overlapping_reads"] == 0

    # Controlled paused writer classification: pass, queued behind writer, uncommitted leak, no overlap
    common = {
        "writer_start": 10.0,
        "released_at": 10.8,
        "writer_done": 10.85,
        "before_title": conc.BEFORE_TITLE,
        "after_expected": conc.AFTER_TITLE,
    }
    p_ok = conc.classify_paused_reader(
        during_start=10.06, during_end=10.10, during_ms=40.0,
        during_title=conc.BEFORE_TITLE, after_title=conc.AFTER_TITLE, **common,
    )
    p_queued = conc.classify_paused_reader(
        during_start=10.06, during_end=10.86, during_ms=800.0,
        during_title=conc.AFTER_TITLE, after_title=conc.AFTER_TITLE, **common,
    )
    p_leak = conc.classify_paused_reader(
        during_start=10.06, during_end=10.10, during_ms=40.0,
        during_title=conc.AFTER_TITLE, after_title=conc.AFTER_TITLE, **common,
    )
    p_none = conc.classify_paused_reader(
        during_start=10.90, during_end=10.92, during_ms=20.0,
        during_title=conc.AFTER_TITLE, after_title=conc.AFTER_TITLE, **common,
    )
    assert p_ok["verdict"] == "pass_non_blocking"
    assert p_queued["verdict"] == "queued_behind_writer"
    assert p_leak["verdict"] == "uncommitted_leak"
    assert p_none["verdict"] == "no_overlap"

    # Validity rejects missing, unavailable, and no_overlap; gate also rejects >100ms misses and queued writers
    passing = _passing_report(conc)
    fast_bucket = passing["surfaces"]["ccu_show_subject"]["cold"]
    slow_bucket = fast_bucket | {"max_ms": 180.0, "misses_over_100ms": 2}
    ov_ok = passing["surfaces"]["ccu_show_subject"]["overlap"]
    assert conc.validate_report(passing) == [] and conc.sustained_load_issues(passing) == [] and conc.grade_report(passing) == []

    unavail = dict(passing, surfaces=passing["surfaces"] | {"dashboard_render": {"status": "unavailable", "error": "no chrome"}})
    assert any("dashboard_render: unavailable" in e for e in conc.validate_report(unavail))
    assert conc.grade_report(unavail)

    no_ov = dict(passing, surfaces=passing["surfaces"] | {"ccu_show_subject": passing["surfaces"]["ccu_show_subject"] | {"overlap": ov_ok | {"overlapping_reads": 0}}})
    assert any("ccu_show_subject: no_overlap" in e for e in conc.validate_report(no_ov))

    blocking = dict(
        passing,
        surfaces=passing["surfaces"] | {"ccu_show_subject": passing["surfaces"]["ccu_show_subject"] | {"cold": slow_bucket, "warm": slow_bucket}},
        paused_writer=passing["paused_writer"] | {"verdict": "queued_behind_writer", "ccu_show": p_queued},
    )
    assert conc.validate_report(blocking) == []
    gate_errs = conc.grade_report(blocking)
    assert any("ccu_show_subject" in e for e in gate_errs) and any("queued_behind_writer" in e for e in gate_errs)


def test_concurrent_eval_underdelivery_and_load_gate_regression(tmp_path: Path) -> None:
    conc = load_concurrent()
    passing = _passing_report(conc)
    fast_ack = {"n": 405, "median_ms": 12.0, "p99_ms": 40.0, "max_ms": 45.0, "misses_over_100ms": 0}

    # Reproduce observed underdelivery (45/405 arrivals, 360 skipped, 6726.6 ms worst write ack) with fast reads
    underdelivered = dict(
        passing,
        arriving_events={
            "target_rate_hz": 20.0, "window_s": 21.4, "sent_rate_hz": 2.1, "completed_rate_hz": 2.1,
            "scheduled": 405, "sent": 45, "completed": 45, "skipped": 360, "errors": 0,
            "max_in_flight_backlog": 4, "max_schedule_lag_ms": 3.7, "db_seq_delta": 70,
            "ack": {"n": 45, "median_ms": 838.0, "p99_ms": 6636.5, "max_ms": 6726.6, "misses_over_100ms": 45},
        },
    )
    assert conc.validate_report(underdelivered) == []
    load_errs = conc.sustained_load_issues(underdelivered)
    gate_errs = conc.grade_report(underdelivered)
    for token in ("skipped 360/405", "incomplete scheduled writes (45/405", "write ack > 100 ms", "6726.6 ms"):
        assert any(token in e for e in load_errs) and any(token in e for e in gate_errs)

    rendered = "\n".join(conc.format_report(underdelivered))
    assert "DIAGNOSTIC_OVERLAP: PASS" in rendered and "SUSTAINED_LOAD: FAIL:" in rendered and "CONCURRENCY_GATE: FAIL:" in rendered
    assert "VALIDITY: PASS" not in rendered
    assert any("pre-arrival (not concurrent)" in ln for ln in rendered.splitlines() if ln.startswith("startup_to_first_usable_read"))

    rep_path = tmp_path / "underdelivered.json"
    rep_path.write_text(json.dumps(underdelivered))
    script = Path(__file__).parent.parent / "evals" / "concurrent_reads.py"
    assert subprocess.run([sys.executable, str(script), "report", str(rep_path)], capture_output=True, text=True).returncode == 0
    checked = subprocess.run([sys.executable, str(script), "report", str(rep_path), "--check"], capture_output=True, text=True)
    assert checked.returncode != 0 and "skipped 360/405" in checked.stderr and "6726.6 ms" in checked.stderr

    # Every individual --check load/sample/bucket failure rejects an otherwise passing report
    cases = [
        ("missing ack", dict(passing, arriving_events=passing["arriving_events"] | {"ack": {"n": 0, "max_ms": None}})),
        ("missing overall", dict(passing, surfaces=passing["surfaces"] | {"event_apply_save": {k: v for k, v in passing["surfaces"]["event_apply_save"].items() if k != "overall"}})),
        ("skips", dict(passing, arriving_events={"scheduled": 405, "sent": 404, "completed": 404, "skipped": 1, "errors": 0, "db_seq_delta": 404, "ack": fast_ack | {"n": 404}})),
        ("write errors", dict(passing, arriving_events={"scheduled": 405, "sent": 405, "completed": 404, "skipped": 0, "errors": 1, "db_seq_delta": 404, "ack": fast_ack | {"n": 404}})),
        ("surface errors", dict(passing, surfaces=passing["surfaces"] | {"ccu_show_summary": passing["surfaces"]["ccu_show_summary"] | {"error_count": 1}})),
        ("incomplete writes", dict(passing, arriving_events={"scheduled": 405, "sent": 405, "completed": 404, "skipped": 0, "errors": 0, "db_seq_delta": 404, "ack": fast_ack | {"n": 404}})),
        ("slow write ack", dict(passing, arriving_events={"scheduled": 405, "sent": 405, "completed": 405, "skipped": 0, "errors": 0, "db_seq_delta": 405, "ack": fast_ack | {"max_ms": 105.0, "misses_over_100ms": 1}})),
        ("absent cold bucket", dict(passing, surfaces=passing["surfaces"] | {"ccu_show_subject": {k: v for k, v in passing["surfaces"]["ccu_show_subject"].items() if k != "cold"}})),
        ("absent warm bucket", dict(passing, surfaces=passing["surfaces"] | {"dashboard_render": passing["surfaces"]["dashboard_render"] | {"warm": {"n": 0, "max_ms": None}}})),
    ]
    for label, bad in cases:
        assert conc.grade_report(bad), f"--check failed to reject {label}"


def test_startup_eval_stale_socket_and_proof_regression(tmp_path: Path) -> None:
    conc = load_concurrent()
    db_path, sock, dlog = tmp_path / "log.db", tmp_path / "ccu.sock", tmp_path / "daemon.log"
    meta = conc.build_fixture(db_path, 0.001)
    ask0, task0 = meta["active"][0]["ask"], meta["active"][0]["task"]

    def leave_stale_socket() -> None:
        sock.unlink(missing_ok=True)
        with socket.socket(socket.AF_UNIX) as s:
            s.bind(str(sock))

    fake_ccu = tmp_path / "ccu"
    fake_ccu.write_text(
        f"#!{sys.executable}\n"
        "import json, os, socket, sqlite3, sys, time\n"
        "from pathlib import Path\n"
        "db_p, sock_p, mode = Path(os.environ['FAKE_DB']), Path(os.environ['FAKE_SOCK']), os.environ['FAKE_MODE']\n"
        "if sys.argv[1:] and sys.argv[1] == 'show':\n"
        "    with sqlite3.connect(f'file:{db_p}?mode=ro', uri=True) as db:\n"
        "        row = db.execute('select data from subjects where id = ?', (sys.argv[2],)).fetchone()\n"
        "    if row is None:\n"
        "        sys.exit(1)\n"
        "    print(json.dumps({'id': sys.argv[2]}))\n"
        "elif sys.argv[1:] == ['daemon']:\n"
        "    if mode == 'stale_no_listener':\n"
        "        time.sleep(30)\n"
        "    else:\n"
        "        if mode == 'delayed_durable':\n"
        "            time.sleep(0.35)\n"
        "        sock_p.unlink(missing_ok=True)\n"
        "        srv = socket.socket(socket.AF_UNIX)\n"
        "        srv.bind(str(sock_p))\n"
        "        srv.listen(8)\n"
        "        while True:\n"
        "            conn, _ = srv.accept()\n"
        "            with conn:\n"
        "                req = json.loads(conn.makefile().readline())\n"
        "                db = sqlite3.connect(db_p, timeout=10.0)\n"
        "                with db:\n"
        "                    nxt = int(db.execute('select max(seq) from events').fetchone()[0]) + 1\n"
        "                    if mode == 'delayed_durable':\n"
        "                        db.execute('insert into events values(?,?,?,?,?)', (nxt, time.time(), req['kind'], req['subject'], json.dumps(req['data'])))\n"
        "                db.close()\n"
        "                conn.sendall((json.dumps({'seq': nxt}) + '\\n').encode())\n"
    )
    fake_ccu.chmod(0o755)
    base_env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "FAKE_DB": str(db_path), "FAKE_SOCK": str(sock)}

    # 1. Stale socket + readable DB + no live daemon listener: CLI read succeeds, daemon write MUST fail
    leave_stale_socket()
    assert sock.exists()
    proc, r_s, r_p, w_s, w_p = conc.measure_startup_spawn(
        fake_ccu, base_env | {"FAKE_MODE": "stale_no_listener"}, sock, db_path,
        ask_id=ask0, task_id=task0, phase="warm", spawn_idx=1, priority=101, daemon_log=dlog, timeout_s=0.35,
    )
    try:
        assert r_s.ok and r_p["verified"] is True
        assert not w_s.ok and w_p["durable_verified"] is False
    finally:
        conc.stop_proc(proc)

    # 2. Receipt without actual durable SQLite event MUST fail verification
    leave_stale_socket()
    proc, r_s, _, w_s, w_p = conc.measure_startup_spawn(
        fake_ccu, base_env | {"FAKE_MODE": "unverified_receipt"}, sock, db_path,
        ask_id=ask0, task_id=task0, phase="cold", spawn_idx=0, priority=100, daemon_log=dlog, timeout_s=2.0,
    )
    try:
        assert r_s.ok and not w_s.ok and "not found" in w_s.error and w_p["durable_verified"] is False
    finally:
        conc.stop_proc(proc)

    # 3. Stale socket + readable DB + delayed durable daemon (cold & warm): read finishes early, write waits for durable commit
    for spawn_idx, (phase, prio) in enumerate((("cold", 100), ("warm", 101))):
        if spawn_idx == 0:
            leave_stale_socket()
        proc, r_s, r_p, w_s, w_p = conc.measure_startup_spawn(
            fake_ccu, base_env | {"FAKE_MODE": "delayed_durable"}, sock, db_path,
            ask_id=ask0, task_id=task0, phase=phase, spawn_idx=spawn_idx, priority=prio, daemon_log=dlog, timeout_s=5.0,
        )
        try:
            assert r_s.ok and r_p["verified"] is True
            assert w_s.ok and w_p["durable_verified"] is True
            assert w_p["kind"] == "task.updated" and w_p["subject"] == task0 and w_p["priority"] == prio
            assert w_p["seq"] > w_p["seq_before"] and w_s.ms >= 300.0 and r_s.end < w_s.end
        finally:
            conc.stop_proc(proc)  # leaves stale sock on disk for warm spawn

    # 4. Report enforcement: missing surface/proof fails validate & grade; >=1000ms startup fails grade (--check)
    passing = _passing_report(conc)
    w_surf = passing["surfaces"]["startup_to_first_daemon_write"]
    r_surf = passing["surfaces"]["startup_to_first_usable_read"]
    rendered = "\n".join(conc.format_report(passing))
    assert "startup_to_first_daemon_write" in rendered and "durable task.updated 3/3" in rendered

    bad_proofs = [
        ("missing write surface", dict(passing, surfaces={k: v for k, v in passing["surfaces"].items() if k != "startup_to_first_daemon_write"})),
        ("missing write proof", dict(passing, surfaces=passing["surfaces"] | {"startup_to_first_daemon_write": {k: v for k, v in w_surf.items() if k != "proof"}})),
        ("unverified write event", dict(passing, surfaces=passing["surfaces"] | {"startup_to_first_daemon_write": w_surf | {"proof": w_surf["proof"] | {"events": [w_surf["proof"]["events"][0] | {"durable_verified": False}, *w_surf["proof"]["events"][1:]]}}})),
        ("non-advancing seq", dict(passing, surfaces=passing["surfaces"] | {"startup_to_first_daemon_write": w_surf | {"proof": w_surf["proof"] | {"events": [w_surf["proof"]["events"][0] | {"seq": 10}, *w_surf["proof"]["events"][1:]]}}})),
        ("missing read proof", dict(passing, surfaces=passing["surfaces"] | {"startup_to_first_usable_read": {k: v for k, v in r_surf.items() if k != "proof"}})),
        ("mismatched spawns", dict(passing, surfaces=passing["surfaces"] | {"startup_to_first_usable_read": r_surf | {"proof": r_surf["proof"] | {"reads": [r_surf["proof"]["reads"][0] | {"spawn": 9}, *r_surf["proof"]["reads"][1:]]}}})),
    ]
    for label, bad in bad_proofs:
        assert conc.validate_report(bad), f"validate_report failed to reject {label}"
        assert conc.grade_report(bad), f"grade_report failed to reject {label}"

    for sname, bucket in (("startup_to_first_usable_read", "cold"), ("startup_to_first_daemon_write", "warm")):
        slow = dict(passing, surfaces=passing["surfaces"] | {sname: passing["surfaces"][sname] | {bucket: passing["surfaces"][sname][bucket] | {"max_ms": 1009.0}}})
        assert conc.validate_report(slow) == []
        assert any(f"{sname}.{bucket}" in e and "1009.0 ms" in e for e in conc.grade_report(slow))
