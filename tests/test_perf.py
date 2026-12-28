from __future__ import annotations

import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_perf():
    spec = importlib.util.spec_from_file_location("perf_eval", Path(__file__).parent.parent / "evals" / "perf.py")
    assert spec and spec.loader
    spec.loader.exec_module(perf := importlib.util.module_from_spec(spec))
    return perf


def test_a_slower_or_failed_candidate_fails_and_slow_or_cold_reads_are_only_named() -> None:
    perf = _load_perf()
    assert sum(1 for _ in perf.events(0.01, end=0.0)) == 8200
    base = {"cli show ask warm ms": 40.0, "web item cold ms": 120.0, "say sent ms": 30.0, "memory peak MB": 300.0}
    cand = {"cli show ask warm ms": 200.0, "web item cold ms": 400.0, "memory peak MB": 315.0}
    errors = {"say sent": "nothing sent in 60 s"}
    rows, regressed = perf.compare({"metrics": base, "errors": {}}, {"metrics": cand, "errors": errors})
    assert regressed == ["cli show ask warm ms", "say sent ms"]
    assert [row.rsplit("  ", 1)[-1].strip() for row in rows[1:]] == [
        "REGRESSED over 100 ms",
        "over 100 ms",
        "REGRESSED",
        "+5%",
        "candidate failed: nothing sent in 60 s",
    ]


def test_append_eval_scales_saved_subjects_with_fixed_active_work_and_fails_missing_or_disk_limited(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    perf = _load_perf()
    report = perf.measure_events((0.001, 0.003), rounds=2, workdir=tmp_path, label="test")
    s1, s3 = report["scales"]["0.001"], report["scales"]["0.003"]
    assert s1["status"] == "ok" and s3["status"] == "ok"
    assert not s1["defects"] and not s3["defects"]
    assert s3["history_events"] > s1["history_events"] and s3["saved_subjects"] > s1["saved_subjects"]
    assert s1["active_subjects"] == s1["active_subjects_after"] == s3["active_subjects"] == s3["active_subjects_after"]
    assert set(s1["by_kind"]) == set(perf.EVENT_KINDS)
    assert s1["overall"]["n"] == sum(k["n"] for k in s1["by_kind"].values())
    assert s1["overall"]["wall_max_ms"] >= s1["overall"]["wall_p99_ms"] >= s1["overall"]["wall_median_ms"] >= 0
    assert s1["overall"]["cpu_total_ms"] >= s1["overall"]["cpu_max_ms"] >= s1["overall"]["cpu_median_ms"] >= 0

    monkeypatch.setattr(perf.shutil, "disk_usage", lambda _: SimpleNamespace(free=1024))
    limited = perf.measure_events((100.0,), rounds=1, workdir=tmp_path)
    assert limited["scales"]["100"]["status"] == "disk_limited"

    fast = {
        "n": 20,
        "wall_median_ms": 2.0,
        "wall_p99_ms": 12.0,
        "wall_max_ms": 25.0,
        "cpu_median_ms": 1.8,
        "cpu_p99_ms": 10.0,
        "cpu_max_ms": 20.0,
        "cpu_total_ms": 40.0,
    }
    slow = fast | {"wall_median_ms": 9.0, "wall_max_ms": 120.0}

    def ok_entry(ov: dict[str, float | int]) -> dict[str, object]:
        return {
            "status": "ok",
            "history_events": 820_000,
            "saved_subjects": 80_000,
            "active_subjects": 21,
            "defects": {},
            "overall": ov,
            "by_kind": {k: fast for k in perf.EVENT_KINDS},
        }

    mixed = {"build": "cand", "scales": {"1": ok_entry(fast), "10": limited["scales"]["100"]}}
    _, failures = perf.grade_events(mixed, required_scales=(1.0, 10.0, 100.0))
    assert any("10x disk_limited" in f for f in failures) and any("100x missing" in f for f in failures)
    _, slow_fails = perf.grade_events({"build": "cand", "scales": {"1": ok_entry(slow)}}, required_scales=(1.0,))
    assert any("wall median" in f for f in slow_fails) and any("wall max" in f for f in slow_fails)
    passing = {"build": "cand", "scales": {k: ok_entry(fast) for k in ("1", "10", "100")}}
    assert perf.grade_events(passing, required_scales=(1.0, 10.0, 100.0))[1] == []
    _, cmp_fails = perf.compare_events(passing, mixed, required_scales=(1.0, 10.0, 100.0))
    assert any("10x candidate disk_limited" in f for f in cmp_fails)
    assert any("100x candidate missing" in f for f in cmp_fails)
