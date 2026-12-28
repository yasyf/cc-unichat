from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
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

    # Built-in invented receipt card/page converts cleanly into ID-bound two-drive eval fixtures
    card = json.loads(ev.DEFAULT_CARD.read_text(encoding="utf-8"))
    page = json.loads(ev.DEFAULT_PAGE.read_text(encoding="utf-8"))
    dec = ev.build_decision_from_card_page(card, page)
    drives = ev.build_eval_drives(dec)
    assert set(drives) == {"launch", "applet-eval"}
    assert dec["title"] == card["title"]
    assert all(isinstance(o, dict) and o["id"].startswith("opt-") and o["id"] != o["label"] for o in dec["options"])
    rec_opt = next(o for o in dec["options"] if o["label"] == "Update in place")
    assert dec["recommended"] == "Update in place"
    assert ev.recommended_option(dec) == rec_opt
    launch_dec = drives["launch"]["decisions"][0]
    assert launch_dec["recommended"] == "Window A"
    assert launch_dec["card_blocks"][1]["recommended"] == "Window A"
    assert ev.recommended_option(launch_dec) == {"id": "opt-launch-win-a", "label": "Window A"}
    assert all(
        isinstance(o, dict) and o["id"].startswith("opt-") for o in launch_dec["options"]
    )
    assert any(b.get("kind") == "custom" for b in dec["page_blocks"])

    # Local author usage JSON normalizes flat keys, token_categories, and nested tokens dicts without leaking paths
    usage_file = tmp_path / "local-usage.json"
    usage_file.write_text(
        json.dumps({"tokens": {"input": 1200, "output": 450, "cache_read": 900, "total": 2550}, "dollars": 0.42}),
        encoding="utf-8",
    )
    usage = ev.load_author_usage(usage_file)
    assert usage["supplied"] is True and usage["dollars"] == 0.42
    assert usage["token_categories"] == {"input": 1200, "output": 450, "cache_read": 900}
    assert usage["total_tokens"] == 2550
    assert str(tmp_path) not in json.dumps(usage)

    nested_file = tmp_path / "nested-usage.json"
    nested_file.write_text(
        json.dumps({"usage": {"tokens": {"input_tokens": 500, "output_tokens": 200}}, "cost_usd": 0.15, "attempts": 2}),
        encoding="utf-8",
    )
    nested = ev.load_author_usage(nested_file)
    assert nested["token_categories"] == {"input_tokens": 500, "output_tokens": 200}
    assert nested["total_tokens"] == 700 and nested["dollars"] == 0.15 and nested["attempts"] == 2

    # TransferTracker separates shell load vs drive click, handles cached subresources, and resets for same-tab warm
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
    page_sha = "a" * 64
    tracker.on_request(
        {
            "requestId": "3",
            "request": {"url": f"http://127.0.0.1:9/api/drives/applet-eval/pages/page-d-applet/{page_sha}"},
            "type": "Fetch",
        }
    )
    tracker.on_response({"requestId": "3", "response": {"status": 200}, "type": "Fetch"})
    tracker.on_data({"requestId": "3", "dataLength": 14000})
    tracker.on_finished({"requestId": "3", "encodedDataLength": 14200})
    cold_transfer = tracker.summarize()
    assert cold_transfer["drive_json"] == {
        "wire_bytes": 1500,
        "decoded_bytes": 1400,
        "requests": 1,
        "cached_requests": 0,
        "uncached_requests": 1,
    }
    assert cold_transfer["page_content"] == {
        "wire_bytes": 14200,
        "decoded_bytes": 14000,
        "requests": 1,
        "cached_requests": 0,
        "uncached_requests": 1,
    }
    assert cold_transfer["drive_click"]["wire_bytes"] == 15700 and cold_transfer["drive_click"]["requests"] == 2
    assert cold_transfer["total_load"]["wire_bytes"] == 15700 and cold_transfer["total_load"]["cached_requests"] == 1
    tracker.reset(phase="drive_click")
    assert tracker.summarize()["total_load"]["requests"] == 0
    tracker.on_request(
        {"requestId": "4", "request": {"url": "http://127.0.0.1:9/api/drives/applet-eval"}, "type": "Fetch"}
    )
    tracker.on_response({"requestId": "4", "response": {"status": 200}, "type": "Fetch"})
    tracker.on_finished({"requestId": "4", "encodedDataLength": 1500})
    warm_transfer = tracker.summarize()
    assert warm_transfer["drive_json"]["requests"] == 1 and warm_transfer["drive_json"]["wire_bytes"] == 1500
    assert warm_transfer["page_content"]["requests"] == 0 and warm_transfer["page_content"]["wire_bytes"] == 0

    # Medians vs ~100ms warm goal, separate drive/page transfer cold vs warm, eager trial, and unverified delivery
    samples = [
        {
            "viewport": "phone",
            "load": "cold",
            "trial": {"ready": True, "eager_without_scroll": True, "below_fold": True, "placement": "below_fold"},
            "timing_ms": {
                "drive_click_to_useful_paint": 95.0,
                "drive_click_to_trial_ready": 145.0,
                "drive_click_to_kit_ready": 140.0,
            },
            "transfer": cold_transfer,
        }
    ] + [
        {
            "viewport": "phone",
            "load": "warm",
            "trial": {"ready": True, "eager_without_scroll": True, "below_fold": True, "placement": "below_fold"},
            "timing_ms": {
                "drive_click_to_useful_paint": ms,
                "drive_click_to_trial_ready": ms + 40.0,
                "drive_click_to_kit_ready": ms + 35.0,
            },
            "transfer": warm_transfer,
        }
        for ms in (80.0, 92.0, 110.0)
    ]
    summary = ev.summarize_samples(samples, warm_goal_ms=100.0)
    assert summary["phone"]["cold"]["median_drive_json_requests"] == 1.0
    assert summary["phone"]["cold"]["median_page_content_requests"] == 1.0
    assert summary["phone"]["cold"]["median_page_content_wire_bytes"] == 14200
    assert summary["phone"]["warm"]["sample_count"] == 3
    assert summary["phone"]["warm"]["median_useful_paint_ms"] == 92.0
    assert summary["phone"]["warm"]["median_trial_ready_ms"] == 132.0
    assert summary["phone"]["warm"]["median_drive_json_requests"] == 1.0
    assert summary["phone"]["warm"]["median_drive_json_wire_bytes"] == 1500
    assert summary["phone"]["warm"]["median_page_content_requests"] == 0.0
    assert summary["phone"]["warm"]["median_page_content_wire_bytes"] == 0
    assert summary["phone"]["warm"]["eager_without_scroll_count"] == 3
    assert summary["phone"]["warm"]["trial_below_fold_count"] == 3
    assert summary["phone"]["warm"]["trial_in_first_viewport_count"] == 0
    assert summary["phone"]["warm"]["trial_placement"] == "below_fold"
    assert summary["phone"]["warm"]["meets_warm_goal"] is True
    assert ev.UNVERIFIED_DELIVERY["status"] == "unverified" and ev.UNVERIFIED_DELIVERY["verified"] is False


def test_reusable_id_pick_final_empty_state_and_approval_correlate_without_tokens() -> None:
    ev = _load_eval()
    secret_token = "synthetic-secret-token-never-returned"

    class FakeLocator:
        def __init__(
            self,
            text: str = "",
            attrs: dict[str, str] | None = None,
            count: int = 1,
            box: dict[str, float] | None = None,
            on_click=None,
        ) -> None:
            self._text = text
            self._attrs = attrs or {}
            self._count = count
            self._box = box or {"x": 16.0, "y": 48.0, "width": 300.0, "height": 44.0}
            self._on_click = on_click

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

        def bounding_box(self) -> dict[str, float] | None:
            return self._box if self._count > 0 else None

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
            return self._locators.get(selector, FakeLocator(count=0))

        def evaluate(self, expr: str) -> int:
            assert expr == "window.scrollY"
            return 0

        @contextmanager
        def expect_response(self, predicate, **_kwargs):
            assert predicate(self._response)
            yield SimpleNamespace(value=self._response)

    with pytest.raises(ValueError, match="non-loopback"):
        ev._require_loopback_page(SimpleNamespace(url="https://example.com/#/drives/ask-1"))

    # Native pick uses opaque option_id, correlates POST/200 option_id + server label, and verifies retained receipt
    title_loc = FakeLocator("Ship receipt?")
    receipt_loc = FakeLocator("Answered Authoritative stored label (receipt #7)", count=0)
    undo_loc = FakeLocator("Undo", count=0)
    opt_btns_loc = FakeLocator("Stale button text", count=1)

    def _retain_answered_card() -> None:
        opt_btns_loc._count = 0
        receipt_loc._count = 1
        undo_loc._count = 1

    opt_id = "opt-9f2a1c4b8e"
    ans_req = SimpleNamespace(
        method="POST",
        post_data=json.dumps(
            {
                "drive": "applet-eval",
                "id": "d-1",
                "revision": "rev-1",
                "option_id": opt_id,
                "request_id": "req-pick-1",
            }
        ),
        headers={"x-ccu-token": secret_token},
    )
    ans_resp = SimpleNamespace(
        url="http://127.0.0.1:41330/api/answers",
        status=200,
        request=ans_req,
        json=lambda: {
            "saved": True,
            "private": True,
            "receipt": 7,
            "option_id": opt_id,
            "label": "Authoritative stored label",
        },
    )
    pick_page = FakePage(
        "http://127.0.0.1:41330/#/drives/applet-eval",
        {
            "#decision-content .decision-title:not(.approval-title)": title_loc,
            "#decision-content .decision-receipt": receipt_loc,
            "#decision-content .decision-receipt .decision-undo-btn": undo_loc,
            "#decision-content .options-section .option-btn": opt_btns_loc,
            f'.options-section .option-btn[data-option-id="{opt_id}"]': FakeLocator(
                "Stale button text",
                {"data-option-id": opt_id, "data-choice": "Stale button text"},
                on_click=_retain_answered_card,
            ),
            "#status-banner[data-kind='saved']": FakeLocator(
                "Saved privately for “Ship receipt?” — “Authoritative stored label” (receipt #7)"
            ),
        },
        ans_resp,
    )
    pick_res = ev.pick_native_decision(pick_page, option_id=opt_id)
    assert pick_res["option_id"] == opt_id and pick_res["request_id"] == "req-pick-1"
    assert pick_res["label"] == "Authoritative stored label"
    assert pick_res["next_state"] == "retained_card"
    assert pick_res["card_retained"] is True and pick_res["undo_visible"] is True
    assert pick_res["receipt_matches_label"] is True and pick_res["receipt_matches_seq"] is True
    assert pick_res["receipt"] == 7 and "Authoritative stored label" in pick_res["visible_receipt"]
    assert secret_token not in json.dumps(pick_res) and "token" not in json.dumps(pick_res).lower()

    # Mismatched 200 option_id must be rejected
    bad_resp = SimpleNamespace(
        url="http://127.0.0.1:41330/api/answers",
        status=200,
        request=ans_req,
        json=lambda: {
            "saved": True,
            "private": True,
            "receipt": 8,
            "option_id": "opt-wrong",
            "label": "Authoritative stored label",
        },
    )
    bad_page = FakePage(
        "http://127.0.0.1:41330/#/drives/applet-eval",
        {
            "#decision-content .decision-title:not(.approval-title)": FakeLocator("Ship receipt?"),
            "#decision-content .decision-receipt": FakeLocator(
                "Answered Authoritative stored label (receipt #8)"
            ),
            "#decision-content .options-section .option-btn": FakeLocator(count=0),
            f'.options-section .option-btn[data-option-id="{opt_id}"]': FakeLocator(
                "Update in place", {"data-option-id": opt_id}
            ),
            "#status-banner[data-kind='saved']": FakeLocator(
                "Saved privately for “Ship receipt?” — “Authoritative stored label” (receipt #8)"
            ),
        },
        bad_resp,
    )
    with pytest.raises(AssertionError):
        ev.pick_native_decision(bad_page, option_id=opt_id)

    # Approval helper stays unchanged and never leaks tokens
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


_OBSERVER_HARNESS_JS = r"""
const observerSource = await Bun.stdin.text();
const cases = JSON.parse(process.argv[1]);

const makeRect = (x, y, w, h) => ({ left: x, top: y, right: x + w, bottom: y + h, width: w, height: h });

function makeEl({
  tag = "div",
  rect,
  text = "",
  classes = [],
  attrs = {},
  style = {},
  disabled = false,
  parent = null,
}) {
  const baseStyle = {
    visibility: "visible",
    display: "block",
    opacity: "1",
    overflowX: "visible",
    overflowY: "visible",
  };
  const el = {
    tagName: tag.toUpperCase(),
    isConnected: true,
    disabled,
    dataset: { ...(attrs.dataset || {}) },
    textContent: text,
    parentElement: parent,
    children: [],
    _classes: new Set(classes),
    _style: { ...baseStyle, ...style },
    _rect: rect,
    getBoundingClientRect() { return this._rect; },
    getClientRects() { return this._rect.width > 0 && this._rect.height > 0 ? [this._rect] : []; },
    querySelectorAll(sel) {
      const out = [];
      const visit = (n) => {
        for (const c of n.children) {
          if (matches(c, sel)) out.push(c);
          visit(c);
        }
      };
      visit(this);
      return out;
    },
    querySelector(sel) { return this.querySelectorAll(sel)[0] || null; },
    closest(sel) {
      for (let cur = this; cur; cur = cur.parentElement) if (matches(cur, sel)) return cur;
      return null;
    },
  };
  if (parent) parent.children.push(el);
  return el;
}

function matchesOne(el, part) {
  const tokens = part.trim().split(/\s+/);
  const check = (node, tok) => {
    if (!node) return false;
    if (tok === "[aria-live]") return node._classes.has("aria-live");
    if (tok === "[role='button']") return node._classes.has("role-button");
    const negDisabled = tok.includes(":not([disabled])");
    const negApproval = tok.includes(":not(.approval-title)");
    const clean = tok.replace(":not([disabled])", "").replace(":not(.approval-title)", "");
    if (negDisabled && node.disabled) return false;
    if (negApproval && node._classes.has("approval-title")) return false;
    const parts = clean.split(".");
    const tag = parts[0];
    if (tag && tag !== "#decision-content" && node.tagName.toLowerCase() !== tag.toLowerCase()) return false;
    if (tag === "#decision-content" && !node._classes.has("id-decision-content")) return false;
    for (let i = 1; i < parts.length; i += 1) {
      if (!node._classes.has(parts[i])) return false;
    }
    return true;
  };
  if (!check(el, tokens[tokens.length - 1])) return false;
  let cur = el.parentElement;
  for (let i = tokens.length - 2; i >= 0; i -= 1) {
    while (cur && !check(cur, tokens[i])) cur = cur.parentElement;
    if (!cur) return false;
    cur = cur.parentElement;
  }
  return true;
}

function matches(el, sel) {
  return sel.split(",").some((p) => matchesOne(el, p));
}

function runScenario(spec) {
  let nowMs = 10;
  const topListeners = { click: [], message: [] };
  const childListeners = { message: [] };
  const topRaf = [];
  const childRaf = [];

  const root = makeEl({ rect: makeRect(0, 0, spec.vpW, 2000), classes: ["id-decision-content"] });
  makeEl({
    tag: "h2",
    rect: makeRect(16, spec.titleY, 320, 32),
    text: spec.titleText,
    classes: ["decision-title"],
    parent: root,
  });
  if (spec.story) {
    const lead = makeEl({ rect: makeRect(16, spec.story.y, 320, 120), classes: ["decision-lead"], parent: root });
    const beat = makeEl({ rect: makeRect(16, spec.story.y, 320, 60), classes: ["pb-story-beat"], parent: lead });
    makeEl({ tag: "p", rect: makeRect(16, spec.story.y, 320, 48), text: spec.story.text, parent: beat });
  }
  if (spec.placeholderY !== undefined) {
    makeEl({
      tag: "p",
      rect: makeRect(16, spec.placeholderY, 200, 24),
      text: "Loading drive…",
      classes: ["muted-state"],
      parent: root,
    });
  }

  const trialSection = makeEl({
    tag: "section",
    rect: makeRect(16, spec.trialY, 340, spec.iframeH + 48),
    classes: ["decision-trial"],
    parent: root,
  });
  makeEl({
    rect: makeRect(16, spec.trialY, 340, 24),
    text: "Try the options",
    classes: ["decision-trial-head"],
    parent: trialSection,
  });
  const iframe = makeEl({
    tag: "iframe",
    rect: makeRect(16, spec.iframeY, 340, spec.iframeH),
    classes: ["pb-custom-frame"],
    attrs: { dataset: { kitState: spec.suspendIframe ? "loading" : "ready" } },
    parent: trialSection,
  });

  const childBody = makeEl({ rect: makeRect(0, 0, 340, spec.iframeH) });
  const live = makeEl({ rect: makeRect(0, 0, 340, spec.iframeH), classes: ["aria-live"], parent: childBody });
  makeEl({
    tag: "button",
    rect: makeRect(8, spec.ctrlY, 120, 36),
    text: "Update in place",
    parent: childBody,
  });
  makeEl({
    tag: "p",
    rect: makeRect(8, spec.contentY, 280, 40),
    text: "Receipt lands at 0.2 s and updates in place.",
    parent: live,
  });

  const topWin = {
    innerWidth: spec.vpW,
    innerHeight: spec.vpH,
    scrollY: 0,
    addEventListener(type, fn) { (topListeners[type] ||= []).push(fn); },
    postMessage(data) {
      for (const fn of topListeners.message) fn({ data, source: childWin });
    },
  };
  topWin.top = topWin;
  const childWin = {
    innerWidth: 340,
    innerHeight: spec.iframeH,
    parent: topWin,
    top: topWin,
    addEventListener(type, fn) { (childListeners[type] ||= []).push(fn); },
    postMessage(data) {
      for (const fn of childListeners.message) fn({ data, source: topWin });
    },
  };
  iframe.contentWindow = childWin;

  const topDoc = {
    documentElement: { dataset: {} },
    getElementById(id) { return id === "decision-content" ? root : null; },
    querySelectorAll(sel) { return root.querySelectorAll(sel); },
    querySelector(sel) { return root.querySelector(sel); },
    addEventListener(type, fn) { (topListeners[type] ||= []).push(fn); },
  };
  const childDoc = {
    documentElement: { dataset: { kitState: spec.suspendIframe ? "loading" : "ready", openedMs: "12" } },
    body: childBody,
    querySelectorAll(sel) { return childBody.querySelectorAll(sel); },
    querySelector(sel) { return childBody.querySelector(sel); },
  };

  const evalFn = new Function(
    "window",
    "document",
    "getComputedStyle",
    "requestAnimationFrame",
    "performance",
    observerSource
  );
  const perf = { now: () => nowMs };
  evalFn(topWin, topDoc, (el) => el._style, (fn) => topRaf.push(fn), perf);
  topWin.__ccuEval.startClickWatch("Send the upload receipt before the picture check finishes?");
  for (const fn of topListeners.click) fn();
  evalFn(childWin, childDoc, (el) => el._style, (fn) => childRaf.push(fn), perf);

  for (let step = 0; step < 10; step += 1) {
    nowMs += 8;
    for (const cb of topRaf.splice(0, topRaf.length)) cb();
    if (!spec.suspendIframe) {
      for (const cb of childRaf.splice(0, childRaf.length)) cb();
    }
  }
  return topWin.__ccuEval.snapshot();
}

const results = Object.fromEntries(cases.map((c) => [c.name, runScenario(c)]));
console.log(JSON.stringify(results));
"""


def test_eval_observer_first_viewport_nonblocking_offscreen_and_iframe_clipping() -> None:
    bun = shutil.which("bun")
    assert bun is not None, "bun is required to verify EVAL_OBSERVER_JS"
    ev = _load_eval()
    title = "Send the upload receipt before the picture check finishes?"
    cases = [
        {
            "name": "title_skeleton_only",
            "vpW": 390,
            "vpH": 844,
            "titleY": 160,
            "titleText": title,
            "story": {"y": 900, "text": "Offscreen story text that should not count in the first viewport."},
            "placeholderY": 210,
            "trialY": 960,
            "iframeY": 1000,
            "iframeH": 360,
            "ctrlY": 12,
            "contentY": 120,
        },
        {
            "name": "phone_offscreen_suspended_iframe",
            "vpW": 390,
            "vpH": 844,
            "titleY": 160,
            "titleText": title,
            "story": {"y": 210, "text": "Testers on slow phones sent pictures twice during the 4 s check."},
            "trialY": 924,
            "iframeY": 960,
            "iframeH": 360,
            "ctrlY": 12,
            "contentY": 120,
            "suspendIframe": True,
        },
        {
            "name": "desktop_heading_only_below_fold",
            "vpW": 1280,
            "vpH": 800,
            "titleY": 140,
            "titleText": title,
            "story": {"y": 190, "text": "Testers on slow phones sent pictures twice during the 4 s check."},
            "trialY": 755,
            "iframeY": 785,
            "iframeH": 360,
            "ctrlY": 20,
            "contentY": 140,
        },
        {
            "name": "iframe_internal_clip",
            "vpW": 1280,
            "vpH": 800,
            "titleY": 120,
            "titleText": title,
            "story": {"y": 170, "text": "Testers on slow phones sent pictures twice during the 4 s check."},
            "trialY": 240,
            "iframeY": 270,
            "iframeH": 120,
            "ctrlY": 12,
            "contentY": 160,
        },
        {
            "name": "in_first_viewport",
            "vpW": 1280,
            "vpH": 800,
            "titleY": 120,
            "titleText": title,
            "story": {"y": 170, "text": "Testers on slow phones sent pictures twice during the 4 s check."},
            "trialY": 240,
            "iframeY": 270,
            "iframeH": 360,
            "ctrlY": 12,
            "contentY": 120,
        },
    ]
    proc = subprocess.run(
        [bun, "-e", _OBSERVER_HARNESS_JS, json.dumps(cases)],
        input=ev.EVAL_OBSERVER_JS,
        text=True,
        capture_output=True,
        check=True,
    )
    out = json.loads(proc.stdout)

    # Title + skeleton + offscreen story must never count as useful first viewport
    skel = out["title_skeleton_only"]
    assert skel["questionMs"] is not None
    assert skel["firstViewportDone"] is False and skel["usefulPaintMs"] is None
    assert skel["trialViewport"]["belowFold"] is True

    # Phone with suspended offscreen iframe at y=924: first useful viewport finishes immediately without blocking
    phone = out["phone_offscreen_suspended_iframe"]
    assert phone["firstViewportDone"] is True
    assert phone["usefulPaintMs"] is not None and phone["firstViewport"]["scrollY"] == 0
    assert phone["initialTrialGeom"]["iframeIntersectsFirstViewport"] is False
    assert phone["initialTrialGeom"]["trialTopY"] == 924

    # Desktop seeing only trial heading: heading intersects, usable content/control clipped below 800px
    desk = out["desktop_heading_only_below_fold"]
    assert desk["done"] is True
    assert desk["trialViewport"]["headingInFirstViewport"] is True
    assert desk["trialViewport"]["usableControlInFirstViewport"] is False
    assert desk["trialViewport"]["usableContentInFirstViewport"] is False
    assert desk["trialViewport"]["belowFold"] is True

    # Content clipped by iframe's own height must still report below_fold
    clipped = out["iframe_internal_clip"]
    assert clipped["done"] is True
    assert clipped["trialViewport"]["usableControlInFirstViewport"] is True
    assert clipped["trialViewport"]["usableContentInFirstViewport"] is False
    assert clipped["trialViewport"]["belowFold"] is True

    # Usable trial control and content both intersecting first viewport through iframe clipping
    in_vp = out["in_first_viewport"]
    assert in_vp["done"] is True
    assert in_vp["trialViewport"]["usableControlInFirstViewport"] is True
    assert in_vp["trialViewport"]["usableContentInFirstViewport"] is True
    assert in_vp["trialViewport"]["belowFold"] is False
    assert in_vp["trialViewport"]["placement"] == "in_first_viewport"
