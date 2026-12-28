from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import ModuleType


def _load_eval() -> ModuleType:
    path = Path(__file__).resolve().parents[1] / "scripts" / "eval_dashboard.py"
    spec = importlib.util.spec_from_file_location("eval_dashboard", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_eval_dashboard_fixture_usage_transfer_and_goal_summary(tmp_path: Path) -> None:
    ev = _load_eval()

    # Built-in invented receipt card/page converts cleanly into a two-drive eval fixture
    card = json.loads(ev.DEFAULT_CARD.read_text(encoding="utf-8"))
    page = json.loads(ev.DEFAULT_PAGE.read_text(encoding="utf-8"))
    dec = ev.build_decision_from_card_page(card, page)
    drives = ev.build_eval_drives(dec)
    assert set(drives) == {"launch", "applet-eval"}
    assert dec["title"] == card["title"] and dec["recommended"] == "Update in place"
    assert any(b.get("kind") == "custom" for b in dec["page_blocks"])

    # Local author usage JSON normalizes token categories, dollars, and attempts without leaking paths
    usage_file = tmp_path / "local-usage.json"
    usage_file.write_text(
        json.dumps({"input_tokens": 1200, "output_tokens": 450, "cache_read": 900, "dollars": 0.42, "attempts": 2}),
        encoding="utf-8",
    )
    usage = ev.load_author_usage(usage_file)
    assert usage["supplied"] is True and usage["dollars"] == 0.42 and usage["attempts"] == 2
    assert usage["token_categories"] == {"input_tokens": 1200, "output_tokens": 450, "cache_read": 900}
    assert str(tmp_path) not in json.dumps(usage)

    # TransferTracker separates shell load vs drive click and accounts for cached subresources (0 wire bytes)
    tracker = ev.TransferTracker()
    tracker.on_request({"requestId": "1", "request": {"url": "http://127.0.0.1:9/app.js"}, "type": "Script"})
    tracker.on_served_from_cache({"requestId": "1"})
    tracker.on_response({"requestId": "1", "response": {"status": 200, "fromDiskCache": True}, "type": "Script"})
    tracker.on_finished({"requestId": "1", "encodedDataLength": 50000})
    tracker.phase = "drive_click"
    tracker.on_request(
        {"requestId": "2", "request": {"url": "http://127.0.0.1:9/api/drives/applet-eval"}, "type": "Fetch"}
    )
    tracker.on_response({"requestId": "2", "response": {"status": 200}, "type": "Fetch"})
    tracker.on_data({"requestId": "2", "dataLength": 1400})
    tracker.on_finished({"requestId": "2", "encodedDataLength": 1500})
    transfer = tracker.summarize()
    assert transfer["drive_click"] == {
        "wire_bytes": 1500,
        "decoded_bytes": 1400,
        "requests": 1,
        "cached_requests": 0,
        "uncached_requests": 1,
    }
    assert transfer["total_load"]["wire_bytes"] == 1500 and transfer["total_load"]["cached_requests"] == 1

    # Medians vs ~100ms warm goal and explicit unverified asking-run delivery
    samples = [
        {
            "viewport": "phone",
            "load": "warm",
            "timing_ms": {"drive_click_to_useful_paint": ms, "drive_click_to_kit_ready": ms - 5.0},
            "transfer": transfer,
        }
        for ms in (80.0, 92.0, 110.0)
    ]
    summary = ev.summarize_samples(samples, warm_goal_ms=100.0)
    assert summary["phone"]["warm"]["sample_count"] == 3
    assert summary["phone"]["warm"]["median_useful_paint_ms"] == 92.0
    assert summary["phone"]["warm"]["meets_warm_goal"] is True
    assert ev.UNVERIFIED_DELIVERY["status"] == "unverified" and ev.UNVERIFIED_DELIVERY["verified"] is False
