from __future__ import annotations

import importlib.util
import sys
from pathlib import Path


def load_concurrent():
    spec = importlib.util.spec_from_file_location("concurrent_reads_eval", Path(__file__).parent.parent / "evals" / "concurrent_reads.py")
    assert spec and spec.loader
    sys.modules[spec.name] = (mod := importlib.util.module_from_spec(spec))
    spec.loader.exec_module(mod)
    return mod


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
    fast_bucket = {"n": 5, "median_ms": 20.0, "p99_ms": 40.0, "max_ms": 45.0, "misses_over_100ms": 0}
    slow_bucket = fast_bucket | {"max_ms": 180.0, "misses_over_100ms": 2}
    ov_ok = {"total_reads": 10, "overlapping_reads": 6, "overlap_ratio": 0.6, "db_events_committed_during_reads": 12}

    def ok_surface(bucket: dict[str, float | int], *, with_ov: bool = True) -> dict[str, object]:
        base: dict[str, object] = {"status": "ok", "cold": bucket, "warm": bucket, "all": bucket}
        return base | ({"overlap": ov_ok} if with_ov else {})

    passing = {
        "scale": 1.0,
        "arriving_events": {"completed": 20, "db_seq_delta": 20, "ack": fast_bucket},
        "surfaces": {
            "event_apply_save": ok_surface(fast_bucket, with_ov=False)
            | {"overall": {"wall_median_ms": 2.0, "wall_max_ms": 15.0}},
            "startup_to_first_usable_read": ok_surface(fast_bucket, with_ov=False),
            "ccu_show_subject": ok_surface(fast_bucket),
            "ccu_show_summary": ok_surface(fast_bucket),
            "dashboard_render": ok_surface(fast_bucket),
        },
        "paused_writer": {
            "status": "ok",
            "verdict": "pass_non_blocking",
            "writer_paused": True,
            "writer_ok": True,
            "ccu_show": p_ok,
            "dashboard_api": p_ok,
        },
    }
    assert conc.validate_report(passing) == [] and conc.grade_report(passing) == []

    unavail = dict(passing, surfaces=passing["surfaces"] | {"dashboard_render": {"status": "unavailable", "error": "no chrome"}})
    assert any("dashboard_render: unavailable" in e for e in conc.validate_report(unavail))
    assert conc.grade_report(unavail)

    no_ov = dict(passing, surfaces=passing["surfaces"] | {"ccu_show_subject": ok_surface(fast_bucket) | {"overlap": ov_ok | {"overlapping_reads": 0}}})
    assert any("ccu_show_subject: no_overlap" in e for e in conc.validate_report(no_ov))

    blocking = dict(
        passing,
        surfaces=passing["surfaces"] | {"ccu_show_subject": ok_surface(slow_bucket)},
        paused_writer=passing["paused_writer"] | {"verdict": "queued_behind_writer", "ccu_show": p_queued},
    )
    assert conc.validate_report(blocking) == []
    gate_errs = conc.grade_report(blocking)
    assert any("ccu_show_subject" in e for e in gate_errs) and any("queued_behind_writer" in e for e in gate_errs)
