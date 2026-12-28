from __future__ import annotations

import hashlib
import hmac
import importlib.util
import sys
from pathlib import Path
from types import ModuleType


def load_delivery() -> ModuleType:
    path = Path(__file__).parent.parent / "evals" / "delivery.py"
    spec = importlib.util.spec_from_file_location("delivery_eval", path)
    assert spec and spec.loader
    sys.modules[spec.name] = (mod := importlib.util.module_from_spec(spec))
    spec.loader.exec_module(mod)
    return mod


def passing_metrics() -> dict[str, float]:
    return {
        "burst cold ms": 22.0,
        "burst median ms": 6.0,
        "burst max ms": 48.0,
        "pre-restart max ms": 12.0,
        "restart cold ms": 31.0,
        "redelivery max ms": 8.0,
        "sustained cold ms": 9.0,
        "sustained median ms": 5.0,
        "sustained max ms": 19.0,
        "response median ms": 6.0,
        "response max ms": 48.0,
        "burst scheduled": 600.0,
        "burst measured": 600.0,
        "sustained scheduled": 30.0,
        "sustained measured": 30.0,
        "missing samples": 0.0,
        "skipped samples": 0.0,
        "lost effects": 0.0,
        "duplicate effects": 0.0,
        "search count": 40.0,
        "search errors": 0.0,
        "raw leaked": 0.0,
        "restart ms": 420.0,
        "memory peak MB": 280.0,
    }


def test_signed_frame_and_separated_regression_vs_acceptance() -> None:
    delivery = load_delivery()

    frame = delivery.signed_frame(delivery.SYNTH_SECRET, "synth-burst-0000", "ci-b-0000", "synthetic pad")
    head, _, body = frame.partition(b"\r\n\r\n")
    headers = dict(line.split(": ", 1) for line in head.decode().split("\r\n")[1:])
    expected_sig = f"sha256={hmac.new(delivery.SYNTH_SECRET, body, hashlib.sha256).hexdigest()}"
    assert headers["X-Hub-Signature-256"] == expected_sig
    assert headers["X-GitHub-Delivery"] == "synth-burst-0000"
    assert delivery.RAW_MARKER.encode() in body

    good = {"metrics": passing_metrics(), "errors": {}}
    assert delivery.compare(good, good)[1] == []
    assert delivery.accept(good)[1] == []

    # Slow candidate matching a slow base passes regression (with over-100ms notes) but fails acceptance.
    slow = {
        "metrics": passing_metrics() | {"burst cold ms": 250.0, "burst max ms": 1400.0, "response max ms": 1400.0},
        "errors": {},
    }
    rows, regressed = delivery.compare(slow, slow)
    assert regressed == []
    assert any("over 100 ms" in row for row in rows)
    assert any("burst cold ms" in fail for fail in delivery.accept(slow)[1])
    assert any("response max ms" in fail for fail in delivery.accept(slow)[1])

    # Any missing result, cold/max over 100 ms, skipped/missing sample, or lost/duplicate effect fails acceptance.
    assert delivery.accept(None)[1] == ["missing result"]
    for patch, needle in (
        ({"burst cold ms": 100.1}, "burst cold ms"),
        ({"missing samples": 1.0}, "missing samples"),
        ({"skipped samples": 1.0}, "skipped samples"),
        ({"lost effects": 1.0}, "lost effects"),
        ({"duplicate effects": 1.0}, "duplicate effects"),
    ):
        bad = {"metrics": passing_metrics() | patch, "errors": {}}
        assert any(needle in fail for fail in delivery.accept(bad)[1])
    missing_metric = {
        "metrics": {k: v for k, v in passing_metrics().items() if k != "restart cold ms"},
        "errors": {},
    }
    assert any("restart cold ms: missing" in fail for fail in delivery.accept(missing_metric)[1])

    # Regression gate catches slower warm/max responses, new skipped samples, or new errors against a fast base.
    reg = {
        "metrics": passing_metrics() | {"response max ms": 250.0, "skipped samples": 1.0},
        "errors": {"burst": "err"},
    }
    assert delivery.compare(good, reg)[1] == ["response max ms", "skipped samples", "error:burst"]
