from __future__ import annotations

import importlib.util
import json
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load_perf():
    spec = importlib.util.spec_from_file_location("perf_eval_test", ROOT / "evals" / "perf.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_perf_guards_against_timing_error_and_empty_responses() -> None:
    perf = _load_perf()
    ids = {"lane": "lane-d2", "drive": "ask-10", "ask": "ask-42"}

    # Valid scoped web responses pass
    perf.check_web("web index", (200, b'<meta name="ccu-token" content="tok">', "text/html"), ids)
    perf.check_web("web drives", (200, json.dumps({"drives": [{"id": "ask-10"}]}).encode(), "application/json"), ids)
    perf.check_web("web drive", (200, json.dumps({"id": "ask-10", "decisions": [{"id": "dec-1"}]}).encode(), "application/json"), ids)
    perf.check_web("web drive unknown", (404, json.dumps({"error": "unknown drive drive-none"}).encode(), "application/json"), ids)
    perf.check_web("web history drive", (200, json.dumps({"history": [{"seq": 1}]}).encode(), "application/json"), ids)
    perf.check_web("web history unknown", (404, json.dumps({"error": "unknown drive drive-none"}).encode(), "application/json"), ids)
    stream = f'id: 5\ndata: {json.dumps({"view": {"id": "ask-10"}, "history": [{"seq": 1}]})}\n\n'.encode()
    perf.check_web("web stream drive", (200, stream, "text/event-stream"), ids)

    # Error, empty, wrong-status, and wrong-drive responses are rejected before timing succeeds
    bad_web = [
        ("web drives", (503, b'{"error": "starting"}', "application/json")),
        ("web drives", (200, b'{"drives": []}', "application/json")),
        ("web drive", (200, b'{"id": "ask-99", "decisions": [{"id": "dec-1"}]}', "application/json")),
        ("web drive", (200, b'{"id": "ask-10", "decisions": []}', "application/json")),
        ("web drive unknown", (200, b'{"id": "drive-none"}', "application/json")),
        ("web history drive", (400, b'{"error": "drive id is required"}', "application/json")),
        ("web history drive", (200, b'{"history": []}', "application/json")),
        ("web history unknown", (200, b'{"history": []}', "application/json")),
        ("web stream drive", (200, b"", "text/event-stream")),
        ("web stream drive", (200, b'data: {"error": "starting"}\n\n', "text/event-stream")),
    ]
    for name, res in bad_web:
        with pytest.raises(RuntimeError):
            perf.timed_checked(lambda r=res: r, lambda got, n=name: perf.check_web(n, got, ids))

    # CLI error/refused/empty responses are rejected
    ok_proc = lambda out: subprocess.CompletedProcess(["ccu"], 0, out.encode(), b"")
    perf.check_cli("cli show ask", ok_proc('{"id": "ask-42"}'), ids)
    perf.check_cli("cli show unknown", ok_proc('{"unknown": "ask-0"}'), ids)
    perf.check_cli("cli search miss", ok_proc(""), ids)
    for name, proc in (
        ("cli show ask", ok_proc('{"refused": "drive id is required"}')),
        ("cli show ask", ok_proc("")),
        ("cli show unknown", ok_proc('{"id": "ask-0"}')),
        ("cli search hit", ok_proc("")),
        ("cli search miss", ok_proc('{"seq": 1}')),
        ("cli spend", ok_proc("Error: refused")),
    ):
        with pytest.raises(RuntimeError):
            perf.timed_checked(lambda p=proc: p, lambda got, n=name: perf.check_cli(n, got, ids))


def test_perf_compare_flags_candidate_errors_and_keeps_thresholds() -> None:
    perf = _load_perf()
    base = {"events": 100, "build": "b", "metrics": {"web drive cold ms": 10.0, "web drive warm ms": 10.0, "memory peak MB": 100.0}, "errors": {}}
    ok_cand = {"events": 100, "build": "c", "metrics": {"web drive cold ms": 900.0, "web drive warm ms": 75.0, "memory peak MB": 125.0}, "errors": {}}
    assert perf.compare(base, ok_cand)[1] == []

    err_cand = ok_cand | {"errors": {"web stream drive": "HTTP 503"}}
    assert perf.compare(base, err_cand)[1] == ["error:web stream drive"]

    slow_cand = ok_cand | {"metrics": ok_cand["metrics"] | {"web drive warm ms": 81.0}}
    assert perf.compare(base, slow_cand)[1] == ["web drive warm ms"]
