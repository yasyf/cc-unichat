from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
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

    # Medians vs ~100ms warm goal, separate trial readiness/placement, and explicit unverified delivery
    samples = [
        {
            "viewport": "phone",
            "load": "warm",
            "trial": {"ready": True, "below_fold": True, "placement": "below_fold"},
            "timing_ms": {
                "drive_click_to_useful_paint": ms,
                "drive_click_to_trial_ready": ms + 40.0,
                "drive_click_to_kit_ready": ms + 35.0,
            },
            "transfer": transfer,
        }
        for ms in (80.0, 92.0, 110.0)
    ]
    summary = ev.summarize_samples(samples, warm_goal_ms=100.0)
    assert summary["phone"]["warm"]["sample_count"] == 3
    assert summary["phone"]["warm"]["median_useful_paint_ms"] == 92.0
    assert summary["phone"]["warm"]["median_trial_ready_ms"] == 132.0
    assert summary["phone"]["warm"]["trial_below_fold_count"] == 3
    assert summary["phone"]["warm"]["trial_in_first_viewport_count"] == 0
    assert summary["phone"]["warm"]["trial_placement"] == "below_fold"
    assert summary["phone"]["warm"]["meets_warm_goal"] is True
    assert ev.UNVERIFIED_DELIVERY["status"] == "unverified" and ev.UNVERIFIED_DELIVERY["verified"] is False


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
  const rafQueue = [];
  const scheduleRaf = (fn) => rafQueue.push(fn);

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
    attrs: { dataset: { kitState: "ready" } },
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
    documentElement: { dataset: { kitState: "ready", openedMs: "12" } },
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
  evalFn(topWin, topDoc, (el) => el._style, scheduleRaf, perf);
  topWin.__ccuEval.startClickWatch("Send the upload receipt before the picture check finishes?");
  for (const fn of topListeners.click) fn();
  evalFn(childWin, childDoc, (el) => el._style, scheduleRaf, perf);

  for (let step = 0; step < 12 && rafQueue.length > 0; step += 1) {
    nowMs += 8;
    const batch = rafQueue.splice(0, rafQueue.length);
    for (const cb of batch) cb();
  }
  return topWin.__ccuEval.snapshot();
}

const results = Object.fromEntries(cases.map((c) => [c.name, runScenario(c)]));
console.log(JSON.stringify(results));
"""


def test_eval_observer_first_viewport_and_iframe_clipping() -> None:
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
            "name": "phone_trial_below_fold",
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
    assert skel["usefulPaintMs"] is None
    assert skel["trialViewport"]["belowFold"] is True

    # Phone with trial at y=924 on 844px viewport: useful first screen completes without auto-scroll; trial below fold
    phone = out["phone_trial_below_fold"]
    assert phone["done"] is True
    assert phone["usefulPaintMs"] is not None and phone["firstViewport"]["scrollY"] == 0
    assert phone["trialReadyMs"] is not None
    assert phone["trialViewport"]["belowFold"] is True
    assert phone["trialViewport"]["placement"] == "below_fold"
    assert phone["trialViewport"]["usableContentInFirstViewport"] is False
    assert phone["trialViewport"]["usableControlInFirstViewport"] is False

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
