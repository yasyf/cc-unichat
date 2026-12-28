from __future__ import annotations

import importlib.util
from pathlib import Path


def test_a_slower_or_failed_candidate_fails_and_slow_or_cold_reads_are_only_named() -> None:
    spec = importlib.util.spec_from_file_location("perf_eval", Path(__file__).parent.parent / "evals" / "perf.py")
    spec.loader.exec_module(perf := importlib.util.module_from_spec(spec))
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
