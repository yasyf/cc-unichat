from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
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


def test_perf_accept_catches_median_hidden_outlier_and_missing_samples() -> None:
    perf = _load_perf()
    ops = {name: perf.summarize([20.0] * min_n) for name, _, min_n in perf.ACK_OPERATIONS}
    ops["startup"] = perf.summarize([1500.0, 1600.0, 1900.0])
    ops["say sent"] = perf.summarize([150.0, 180.0, 220.0])
    clean = {"events": 100, "build": "c", "metrics": {}, "operations": ops, "errors": {}}

    # Daemon startup and delivery completion over 100 ms do not fail read/write acceptance
    _, clean_failures = perf.accept(clean)
    assert clean_failures == []

    # Outliers hidden behind <= 100 ms medians fail acceptance while relative comparison preserves median criteria
    ans_metrics, ans_ops = perf.answers([30.0, 10.0, 150.0])
    say_metrics, say_ops = perf.says([(12.0, 200.0), (14.0, 210.0), (130.0, 220.0)])
    assert ans_metrics["answer saved warm ms"] == 80.0
    assert say_metrics["say saved ms"] == 14.0

    outlier_ops = ops | ans_ops | say_ops | {"web drive warm": perf.summarize([20.0, 22.0, 25.0, 28.0, 145.0])}
    base_metrics = {
        "startup ms": 1600.0,
        "web drive warm ms": 25.0,
        "answer saved warm ms": 80.0,
        "say saved ms": 14.0,
        "say sent ms": 210.0,
    }
    base = {"events": 100, "build": "b", "metrics": base_metrics, "errors": {}}
    outlier_cand = {"events": 100, "build": "c", "metrics": base_metrics, "operations": outlier_ops, "errors": {}}

    cmp_rows, regressed = perf.compare(base, outlier_cand)
    assert regressed == []
    cmp_text = "\n".join(cmp_rows)
    assert "over 100 ms (1/5, max 145.0)" in cmp_text
    assert all("over 100 ms" not in r for r in cmp_rows if r.startswith(("startup ms", "say sent ms")))

    acc_rows, acc_failures = perf.accept(outlier_cand)
    assert len(acc_failures) == 3
    assert any("web drive warm: max 145.0 ms > 100.0 ms (1/5" in f for f in acc_failures)
    assert any("answer saved warm: max 150.0 ms > 100.0 ms (1/2" in f for f in acc_failures)
    assert any("say saved: max 130.0 ms > 100.0 ms (1/3" in f for f in acc_failures)
    acc_text = "\n".join(acc_rows)
    assert "145.0 ms (web drive warm" in acc_text
    assert "150.0 ms (answer saved warm" in acc_text

    # Missing or incomplete samples fail acceptance explicitly
    short_ops = {k: v for k, v in ops.items() if k != "read during search"} | {"cli show ask cold": perf.summarize([20.0, 25.0])}
    _, missing_failures = perf.accept(clean | {"operations": short_ops})
    assert any("read during search: missing sample (0/1)" in f for f in missing_failures)
    assert any("cli show ask cold: missing sample (2/3)" in f for f in missing_failures)


def _load_delivery():
    spec = importlib.util.spec_from_file_location("delivery_eval_test", ROOT / "evals" / "delivery.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_delivery_accept_enforces_nonmissing_search_max_and_preserves_other_gates() -> None:
    delivery = _load_delivery()
    passing_metrics: dict[str, float] = {
        **dict.fromkeys(delivery.RESPONSE_METRICS, 2.0),
        "search median ms": 2.2,
        "search max ms": 18.4,
        **dict.fromkeys(delivery.ZERO_METRICS, 0.0),
        "burst scheduled": 600.0,
        "burst measured": 600.0,
        "sustained scheduled": 30.0,
        "sustained measured": 30.0,
        "search count": 1641.0,
        "restart ms": 7042.6,
        "memory peak MB": 695.0,
    }
    clean = {"events": 820003, "build": "c", "metrics": passing_metrics, "errors": {}}

    rows, failures = delivery.accept(clean)
    assert failures == []
    assert any(r.startswith("search max ms") and r.endswith("PASS") for r in rows)

    # Search max > 100 ms fails even when all webhook responses and search median are well under 100 ms.
    slow_search = clean | {"metrics": passing_metrics | {"search max ms": 458.5}}
    slow_rows, slow_failures = delivery.accept(slow_search)
    assert slow_failures == ["search max ms: 458.5 ms > 100.0 ms"]
    assert any(r.startswith("search max ms") and r.endswith("FAIL") for r in slow_rows)

    # Missing search max ms fails explicitly.
    no_search = clean | {"metrics": {k: v for k, v in passing_metrics.items() if k != "search max ms"}}
    _, missing_failures = delivery.accept(no_search)
    assert missing_failures == ["search max ms: missing"]

    # Boundary at exactly 100.0 ms passes.
    at_limit = clean | {"metrics": passing_metrics | {"search max ms": 100.0}}
    assert delivery.accept(at_limit)[1] == []

    # Compare annotates search max ms over 100 ms without breaking relative comparison.
    cmp_rows, _ = delivery.compare(clean, slow_search)
    assert any(r.startswith("search max ms") and "over 100 ms" in r for r in cmp_rows)

    # Existing gates remain enforced.
    assert delivery.accept(None)[1] == ["missing result"]
    assert delivery.accept(clean | {"metrics": passing_metrics | {"burst max ms": 101.0}})[1] == [
        "burst max ms: 101.0 ms > 100.0 ms"
    ]
    assert delivery.accept(clean | {"metrics": passing_metrics | {"lost effects": 1.0}})[1] == ["lost effects: 1 != 0"]
    assert delivery.accept(clean | {"metrics": passing_metrics | {"search count": 0.0}})[1] == ["search count: 0 <= 0"]
    assert delivery.accept(clean | {"metrics": passing_metrics | {"burst measured": 599.0}})[1] == [
        "burst measured: 599.0 != 600.0"
    ]
    assert delivery.accept(clean | {"errors": {"search": "1 failed"}})[1] == ["error:search: 1 failed"]

