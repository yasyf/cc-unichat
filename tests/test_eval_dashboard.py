from __future__ import annotations

import importlib.util
import json
from contextlib import contextmanager
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest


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


def test_reusable_pick_and_approval_steps_correlate_without_tokens() -> None:
    ev = _load_eval()
    secret_token = "synthetic-secret-token-never-returned"

    class FakeLocator:
        def __init__(self, text: str = "", attrs: dict[str, str] | None = None, count: int = 1, on_click=None) -> None:
            self._text, self._attrs, self._count, self._on_click = text, attrs or {}, count, on_click

        @property
        def first(self) -> FakeLocator:
            return self

        def wait_for(self, **_kwargs) -> None:
            return None

        def scroll_into_view_if_needed(self) -> None:
            return None

        def click(self) -> None:
            if self._on_click:
                self._on_click()

        def inner_text(self) -> str:
            return self._text

        def get_attribute(self, name: str) -> str | None:
            return self._attrs.get(name)

        def count(self) -> int:
            return self._count

        def filter(self, **_kwargs) -> FakeLocator:
            return self

    class FakePage:
        def __init__(self, url: str, locators: dict[str, FakeLocator], response: SimpleNamespace) -> None:
            self.url = url
            self.viewport_size = {"width": 1280, "height": 800}
            self._locators = locators
            self._response = response

        def locator(self, selector: str) -> FakeLocator:
            return self._locators[selector]

        @contextmanager
        def expect_response(self, predicate, **_kwargs):
            assert predicate(self._response)
            yield SimpleNamespace(value=self._response)

    with pytest.raises(ValueError, match="non-loopback"):
        ev._require_loopback_page(SimpleNamespace(url="https://example.com/#/drives/ask-1"))

    # Native pick step returns selected choice, actual request_id, and visible receipt
    ans_req = SimpleNamespace(
        method="POST",
        post_data=json.dumps(
            {
                "drive": "applet-eval",
                "id": "d-1",
                "revision": "rev-1",
                "choice": "Update in place",
                "request_id": "req-pick-1",
            }
        ),
        headers={},
    )
    ans_resp = SimpleNamespace(
        url="http://127.0.0.1:41330/api/answers",
        status=200,
        request=ans_req,
        json=lambda: {"saved": True, "private": True, "receipt": 7},
    )
    pick_page = FakePage(
        "http://127.0.0.1:41330/#/drives/applet-eval",
        {
            "#decision-content .decision-title:not(.approval-title)": FakeLocator("Ship receipt?"),
            '.options-section .option-btn[data-choice="Update in place"]': FakeLocator(
                "Update in place", {"data-choice": "Update in place"}
            ),
            "#status-banner[data-kind='saved']": FakeLocator("Saved Ship receipt? — Update in place (receipt #7)"),
        },
        ans_resp,
    )
    fake_cd = SimpleNamespace(_assert_top_and_receipt_in_view=lambda *_a: None)
    pick_res = ev.pick_native_decision(pick_page, choice="Update in place", check_dashboard=fake_cd)
    assert pick_res["choice"] == "Update in place" and pick_res["request_id"] == "req-pick-1"
    assert pick_res["receipt"] == 7 and "receipt #7" in pick_res["visible_receipt"]

    # Invented PR approval step returns head, actual request_id, and visible receipt, never tokens
    head = "0123456789abcdef0123456789abcdef01234567"
    app_btn = FakeLocator("Approve")

    def _remove_btn() -> None:
        app_btn._count = 0

    app_btn._on_click = _remove_btn
    app_req = SimpleNamespace(
        method="POST",
        post_data=json.dumps({"action": "approve", "head": head, "request_id": "req-approve-1"}),
        headers={"x-ccu-token": secret_token},
    )
    app_resp = SimpleNamespace(
        url="http://127.0.0.1:41330/api/drives/ask-1001/lanes/approve-lane/approval?id=acme%2Fwidgets%237%400123456",
        status=200,
        request=app_req,
        json=lambda: {"request_id": "req-approve-1", "head": head, "action": "approve", "approved": True},
    )
    app_page = FakePage(
        "http://127.0.0.1:41330/#/drives/ask-1001/lanes/approve-lane/approval?id=acme%2Fwidgets%237%400123456",
        {
            ".approval-title": FakeLocator("Rename synthetic widget flag"),
            ".approval-approve": app_btn,
            ".approval-title ~ [role=status]": FakeLocator("Approved head 0123456789ab."),
        },
        app_resp,
    )
    app_res = ev.approve_pr_on_page(app_page, expected_head=head)
    assert app_res["head"] == head and app_res["request_id"] == "req-approve-1"
    assert app_res["visible_receipt"] == "Approved head 0123456789ab."
    assert secret_token not in json.dumps(app_res) and "token" not in json.dumps(app_res).lower()
