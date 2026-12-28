#!/usr/bin/env python3
"""Rerunnable dashboard evaluation: real drive-click applet open, transfer bytes, and receipt proof.

Reuses scripts/check_dashboard.py (SyntheticStore, _make_server, _run_phone_flow, _run_desktop_flow,
and board-clock's _TIMING_OBSERVER_JS when present) without modifying product code or colliding with
check_dashboard.py timing changes.

Example commands (isolated disposable loopback only, no live sends):
  uv run --with playwright python scripts/eval_dashboard.py --samples 3
  uv run --with playwright python scripts/eval_dashboard.py --samples 5 --out /tmp/dashboard-eval.json
  uv run --with playwright python scripts/eval_dashboard.py \\
    --card /tmp/local/card.json --page /tmp/local/page.json --usage /tmp/local/usage.json

Reusable browser steps for an already-open isolated loopback Playwright Page (no timing, no tokens returned):
  pick_native_decision(page, *, choice=None, timeout_ms=5000, check_dashboard=None) -> dict
  approve_pr_on_page(page, *, expected_head=None, timeout_ms=5000) -> dict
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import shutil
import statistics
import threading
import time
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from playwright.sync_api import BrowserContext, CDPSession, Page

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = Path(__file__).resolve().parent
DEFAULT_RECEIPT_DIR = ROOT / "cc_unichat" / "plugin" / "skills" / "authoring-decisions" / "examples" / "receipt"
DEFAULT_CARD = DEFAULT_RECEIPT_DIR / "card.json"
DEFAULT_PAGE = DEFAULT_RECEIPT_DIR / "page.json"
WARM_GOAL_MS = 100.0
VIEWPORTS = (
    ("phone", {"width": 390, "height": 844}, True),
    ("desktop", {"width": 1280, "height": 800}, False),
)
TOKEN_KEYS = (
    "input_tokens",
    "output_tokens",
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "cache_read",
    "cache_write",
    "reasoning_tokens",
    "cached_tokens",
    "input",
    "output",
)

UNVERIFIED_DELIVERY: dict[str, Any] = {
    "status": "unverified",
    "verified": False,
    "backend": "synthetic_loopback",
    "reason": (
        "SyntheticStore.answer records an in-memory HTTP receipt only and cannot prove the asking run "
        "observed or resumed on the answer; requires joined daemon backend."
    ),
}

# Fallback matching board-clock's window.__ccuTiming contract when check_dashboard._TIMING_OBSERVER_JS is absent.
FALLBACK_TIMING_OBSERVER_JS = """
(() => {
  if (window !== window.top) return;
  const expected = __EXPECTED__, optional = __OPTIONAL__, tracked = [...expected, ...optional];
  const marks = {}, errors = {};
  const visible = (el) => {
    if (!el || !el.isConnected || !el.getClientRects().length) return false;
    const r = el.getBoundingClientRect(), s = getComputedStyle(el);
    return r.width > 0 && r.height > 0 && s.visibility !== "hidden" && s.display !== "none";
  };
  const hasDriveName = () => {
    const n = document.getElementById("drive-name");
    const t = n?.textContent?.trim() || "";
    return Boolean(t && t !== "Loading drive…" && t !== "Private preview" && visible(n));
  };
  const checks = {
    drive_name: hasDriveName,
    drive_content: () => {
      const sw = document.getElementById("drive-switcher"), content = document.getElementById("decision-content");
      if (!hasDriveName() || !sw || sw.disabled || !content || content.querySelector(".error-state")) return false;
      const title = content.querySelector(".decision-title:not(.approval-title)");
      if (title?.textContent?.trim() && visible(title)) return true;
      const empty = content.querySelector(".empty-state .state-title");
      return Boolean(empty?.textContent?.trim() === "No decisions waiting" && visible(empty));
    },
    decision: () => {
      const title = document.querySelector("#decision-content .decision-title:not(.approval-title)");
      const btn = document.querySelector("#decision-content .options-section .option-btn:not([disabled])");
      return Boolean(title?.textContent?.trim() && visible(title) && visible(btn));
    },
  };
  const done = () => expected.some((k) => k in errors) || expected.every((k) => k in marks);
  const sample = () => {
    const now = performance.now();
    for (const k of tracked) if (!(k in marks) && checks[k] && checks[k]()) marks[k] = now;
    if (!done()) requestAnimationFrame(sample);
  };
  window.__ccuTiming = { marks, errors, done };
  requestAnimationFrame(sample);
})();
"""

# Eval-only browser observer: measures real drive click -> first useful painted screen across host + srcdoc iframe.
EVAL_OBSERVER_JS = """
(() => {
  const visible = (el) => {
    if (!el || !el.isConnected || !el.getClientRects().length) return false;
    const r = el.getBoundingClientRect(), s = getComputedStyle(el);
    return r.width > 0 && r.height > 0 && s.visibility !== "hidden" && s.display !== "none";
  };

  if (window !== window.top) {
    let sent = false;
    const meaningfulContent = () => {
      const liveRegions = Array.from(document.querySelectorAll("[aria-live]")).filter(visible);
      const scopes = liveRegions.length ? liveRegions : [document.body];
      let textChars = 0, svgCount = 0;
      for (const root of scopes) {
        if (!root) continue;
        for (const svg of root.querySelectorAll("svg, canvas, img")) {
          if (!visible(svg)) continue;
          const r = svg.getBoundingClientRect();
          if (r.width >= 20 && r.height >= 10) svgCount += 1;
        }
        const clone = root.cloneNode(true);
        for (const el of clone.querySelectorAll("button, summary, input, select, textarea, script, style")) el.remove();
        const text = (clone.textContent || "").replace(/\\s+/g, " ").trim();
        if (text && !/^loading\\b/i.test(text)) textChars = Math.max(textChars, text.length);
      }
      return { ok: textChars >= 10 || svgCount > 0, textChars, svgCount };
    };
    const usableControl = () =>
      Array.from(document.querySelectorAll("button, input, select, textarea, summary, [role='button']")).some(
        (el) => !el.disabled && visible(el)
      );
    const tick = () => {
      if (sent) return;
      if (document.documentElement.dataset.kitState === "failed") {
        sent = true;
        window.parent.postMessage(
          { type: "ccu-eval:useful-paint", failed: document.documentElement.dataset.kitError || "failed" },
          "*"
        );
        return;
      }
      const content = meaningfulContent();
      if (content.ok && usableControl()) {
        sent = true;
        requestAnimationFrame(() => {
          window.parent.postMessage(
            {
              type: "ccu-eval:useful-paint",
              hasControl: true,
              hasContent: true,
              textChars: content.textChars,
              svgCount: content.svgCount,
              openedMs: Number(document.documentElement.dataset.openedMs) || null,
            },
            "*"
          );
        });
        return;
      }
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
    return;
  }

  let run = null;
  window.addEventListener("message", (event) => {
    if (!run || !event.data || event.data.type !== "ccu-eval:useful-paint") return;
    const frames = Array.from(document.querySelectorAll("iframe.pb-custom-frame"));
    const match = frames.find((f) => f.isConnected && f.contentWindow === event.source);
    if (!match) return;
    if (event.data.failed) {
      run.error = String(event.data.failed);
      run.done = true;
      return;
    }
    run.frameInfo = event.data;
  });

  const poll = () => {
    const cur = run;
    if (!cur || cur.done) return;
    if (cur.clickAt !== null) {
      const elapsed = performance.now() - cur.clickAt;
      const titleEl = document.querySelector("#decision-content .decision-title:not(.approval-title)");
      const rightQ = Boolean(titleEl && visible(titleEl) && titleEl.textContent.trim() === cur.expectedTitle);
      if (rightQ && cur.questionMs === null) cur.questionMs = elapsed;
      const nativeBtn = document.querySelector("#decision-content .options-section .option-btn:not([disabled])");
      if (rightQ && visible(nativeBtn) && cur.nativeControlMs === null) cur.nativeControlMs = elapsed;
      const frames = Array.from(document.querySelectorAll("iframe.pb-custom-frame")).filter(visible);
      for (const f of frames) {
        if (f.dataset.kitState === "failed") {
          cur.error = f.dataset.kitError || "failed";
          cur.done = true;
          return;
        }
      }
      if (rightQ && frames.length && frames.every((f) => f.dataset.kitState === "ready") && cur.kitReadyMs === null) {
        cur.kitReadyMs = elapsed;
      }
      if (cur.questionMs !== null && cur.nativeControlMs !== null && cur.frameInfo && cur.usefulPaintMs === null) {
        cur.usefulPaintMs = elapsed;
      }
      if (cur.usefulPaintMs !== null && cur.kitReadyMs !== null) {
        cur.done = true;
        return;
      }
    }
    requestAnimationFrame(poll);
  };

  window.__ccuEval = {
    startClickWatch(expectedTitle) {
      run = {
        expectedTitle,
        clickAt: null,
        questionMs: null,
        nativeControlMs: null,
        kitReadyMs: null,
        usefulPaintMs: null,
        frameInfo: null,
        error: null,
        done: false,
      };
      const stamp = () => {
        if (run && run.clickAt === null) run.clickAt = performance.now();
      };
      document.addEventListener("click", stamp, { capture: true, once: true });
      requestAnimationFrame(poll);
    },
    snapshot() {
      return run;
    },
  };
})();
"""


def _load_check_dashboard() -> ModuleType:
    spec = importlib.util.spec_from_file_location("check_dashboard", SCRIPTS_DIR / "check_dashboard.py")
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load {SCRIPTS_DIR / 'check_dashboard.py'}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build_decision_from_card_page(card: dict[str, Any], page: dict[str, Any], *, decision_id: str = "d-applet") -> dict:
    """Convert an authoring-decisions (card.json, page.json) pair into a SyntheticStore decision."""
    card_blocks = list(card.get("blocks") or [])
    page_blocks = list(page.get("blocks") or [])
    if not any(isinstance(b, dict) and b.get("kind") == "custom" for b in page_blocks):
        raise ValueError("page.json must include at least one custom applet block")
    opt_block = next((b for b in card_blocks if isinstance(b, dict) and b.get("kind") == "options"), {})
    options = [
        o["label"] if isinstance(o, dict) else o
        for o in (opt_block.get("options") or [])
        if (isinstance(o, dict) and isinstance(o.get("label"), str) and o["label"])
        or (isinstance(o, str) and o)
    ]
    if not options:
        raise ValueError("card.json must define at least one option label in its options block")
    recommended = opt_block.get("recommended") if isinstance(opt_block.get("recommended"), str) else None
    reason = opt_block.get("reason") if isinstance(opt_block.get("reason"), str) else ""
    title = str(page.get("title") or card.get("title") or decision_id)
    return {
        "id": decision_id,
        "title": title,
        "story": page.get("summary") if isinstance(page.get("summary"), str) else None,
        "glance": page.get("glance") if isinstance(page.get("glance"), dict) else None,
        "explanation": "",
        "reason": reason,
        "tables": [],
        "consequences": {},
        "page_url": None,
        "since": 1700001000,
        "options": options,
        "recommended": recommended,
        "blocking": 1,
        "bundle": None,
        "revision": "rev-eval-1",
        "card_blocks": card_blocks,
        "page_blocks": page_blocks,
    }


def build_eval_drives(decision: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Build two invented drives: an initial launch drive and a target applet drive opened via switcher click."""
    return {
        "launch": {
            "id": "launch",
            "name": "Launch queue",
            "waiting": 1,
            "active": True,
            "state": "waiting on synthetic schedule",
            "position": 1,
            "counts": {},
            "running": [],
            "spend": None,
            "decisions": [
                {
                    "id": "d-launch",
                    "title": "Confirm synthetic staging window?",
                    "story": "Synthetic launch drive used as the starting view before clicking the applet drive.",
                    "explanation": "",
                    "reason": "Window A keeps the synthetic queue unblocked.",
                    "tables": [],
                    "consequences": {},
                    "page_url": None,
                    "since": 1700000500,
                    "options": ["Window A", "Window B"],
                    "recommended": "Window A",
                    "blocking": 1,
                    "bundle": None,
                    "revision": "rev-launch-1",
                    "card_blocks": [
                        {"kind": "text", "text": "Start here, then open the applet drive from the switcher."},
                        {
                            "kind": "options",
                            "options": [{"label": "Window A"}, {"label": "Window B"}],
                            "recommended": "Window A",
                            "reason": "Window A keeps the synthetic queue unblocked.",
                        },
                    ],
                    "page_blocks": [],
                }
            ],
        },
        "applet-eval": {
            "id": "applet-eval",
            "name": "Receipt check",
            "waiting": 1,
            "active": True,
            "state": "evaluating decision applet",
            "position": 1,
            "counts": {},
            "running": [],
            "spend": None,
            "decisions": [decision],
        },
    }


def load_author_usage(path: Path | None) -> dict[str, Any]:
    """Normalize local authoring usage JSON (token categories, dollars, attempts) without leaking local paths."""
    if path is None:
        return {
            "supplied": False,
            "status": "not_provided",
            "token_categories": {},
            "total_tokens": None,
            "dollars": None,
            "attempts": None,
            "note": "Reused existing invented applet; pass --usage <json> to attach local authoring metrics.",
        }
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("usage JSON must be an object")
    tokens: dict[str, int] = {}
    if isinstance(raw.get("token_categories"), dict):
        for k, v in raw["token_categories"].items():
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                tokens[str(k)] = int(v)
    else:
        sources = [raw] + ([raw["usage"]] if isinstance(raw.get("usage"), dict) else [])
        for src in sources:
            for key in TOKEN_KEYS:
                val = src.get(key)
                if isinstance(val, (int, float)) and not isinstance(val, bool) and key not in tokens:
                    tokens[key] = int(val)
    dollars_raw = next(
        (
            raw[k]
            for k in ("dollars", "cost_usd", "total_cost_usd", "cost")
            if isinstance(raw.get(k), (int, float)) and not isinstance(raw.get(k), bool)
        ),
        None,
    )
    attempts_raw = next(
        (
            raw[k]
            for k in ("attempts", "runs", "n")
            if isinstance(raw.get(k), (int, float)) and not isinstance(raw.get(k), bool)
        ),
        None,
    )
    return {
        "supplied": True,
        "status": "supplied",
        "token_categories": tokens,
        "total_tokens": sum(tokens.values()) if tokens else None,
        "dollars": round(float(dollars_raw), 6) if dollars_raw is not None else None,
        "attempts": int(attempts_raw) if attempts_raw is not None else None,
    }


class TransferTracker:
    """Collect CDP Network transfer bytes and HTTP cache effects split across load phases."""

    def __init__(self) -> None:
        self.phase = "shell_load"
        self.requests: dict[str, dict[str, Any]] = {}

    def on_request(self, event: dict[str, Any]) -> None:
        rid = str(event.get("requestId") or "")
        if not rid:
            return
        url = str((event.get("request") or {}).get("url") or "")
        if not url.startswith(("http://", "https://")):
            return
        self.requests[rid] = {
            "phase": self.phase,
            "url": url,
            "type": str(event.get("type") or "Other"),
            "status": None,
            "from_cache": False,
            "revalidated": False,
            "wire_bytes": 0,
            "decoded_bytes": 0,
        }

    def on_served_from_cache(self, event: dict[str, Any]) -> None:
        rec = self.requests.get(str(event.get("requestId") or ""))
        if rec is not None:
            rec["from_cache"] = True

    def on_response(self, event: dict[str, Any]) -> None:
        rec = self.requests.get(str(event.get("requestId") or ""))
        if rec is None:
            return
        resp = event.get("response") or {}
        rec["status"] = resp.get("status")
        if event.get("type"):
            rec["type"] = str(event["type"])
        if resp.get("fromDiskCache") or resp.get("fromPrefetchCache") or resp.get("fromServiceWorker"):
            rec["from_cache"] = True
        if rec["status"] == 304:
            rec["revalidated"] = True

    def on_data(self, event: dict[str, Any]) -> None:
        rec = self.requests.get(str(event.get("requestId") or ""))
        if rec is not None:
            rec["decoded_bytes"] += max(0, int(event.get("dataLength") or 0))

    def on_finished(self, event: dict[str, Any]) -> None:
        rec = self.requests.get(str(event.get("requestId") or ""))
        if rec is None:
            return
        encoded = max(0, int(event.get("encodedDataLength") or 0))
        rec["wire_bytes"] = 0 if rec["from_cache"] else encoded
        if rec["decoded_bytes"] == 0 and encoded > 0:
            rec["decoded_bytes"] = encoded

    def attach(self, cdp: CDPSession) -> None:
        cdp.send("Network.enable")
        cdp.on("Network.requestWillBeSent", self.on_request)
        cdp.on("Network.requestServedFromCache", self.on_served_from_cache)
        cdp.on("Network.responseReceived", self.on_response)
        cdp.on("Network.dataReceived", self.on_data)
        cdp.on("Network.loadingFinished", self.on_finished)

    @staticmethod
    def _agg(items: list[dict[str, Any]]) -> dict[str, int]:
        cached = sum(1 for r in items if r["from_cache"] or r["revalidated"])
        return {
            "wire_bytes": sum(r["wire_bytes"] for r in items),
            "decoded_bytes": sum(r["decoded_bytes"] for r in items),
            "requests": len(items),
            "cached_requests": cached,
            "uncached_requests": len(items) - cached,
        }

    def summarize(self) -> dict[str, Any]:
        all_items = list(self.requests.values())
        click_items = [r for r in all_items if r["phase"] == "drive_click"]
        by_type: dict[str, dict[str, int]] = {}
        for r in all_items:
            bucket = by_type.setdefault(
                r["type"],
                {"wire_bytes": 0, "decoded_bytes": 0, "requests": 0, "cached_requests": 0},
            )
            bucket["wire_bytes"] += r["wire_bytes"]
            bucket["decoded_bytes"] += r["decoded_bytes"]
            bucket["requests"] += 1
            if r["from_cache"] or r["revalidated"]:
                bucket["cached_requests"] += 1
        return {
            "drive_click": self._agg(click_items),
            "total_load": self._agg(all_items) | {"by_type": by_type},
        }


def summarize_samples(samples: list[dict[str, Any]], *, warm_goal_ms: float = WARM_GOAL_MS) -> dict[str, Any]:
    """Compute sample counts and medians per viewport/load vs the warm goal."""
    out: dict[str, Any] = {}
    for viewport in ("phone", "desktop"):
        vp_out: dict[str, Any] = {}
        for load in ("cold", "warm"):
            group = [s for s in samples if s["viewport"] == viewport and s["load"] == load]
            if not group:
                continue
            useful = [float(s["timing_ms"]["drive_click_to_useful_paint"]) for s in group]
            kit = [
                float(s["timing_ms"]["drive_click_to_kit_ready"])
                for s in group
                if s["timing_ms"]["drive_click_to_kit_ready"] is not None
            ]
            click_bytes = [int(s["transfer"]["drive_click"]["wire_bytes"]) for s in group]
            total_bytes = [int(s["transfer"]["total_load"]["wire_bytes"]) for s in group]
            cached = [int(s["transfer"]["total_load"]["cached_requests"]) for s in group]
            row: dict[str, Any] = {
                "sample_count": len(group),
                "median_useful_paint_ms": round(float(statistics.median(useful)), 2),
                "median_kit_ready_ms": round(float(statistics.median(kit)), 2) if kit else None,
                "median_drive_click_wire_bytes": round(float(statistics.median(click_bytes))),
                "median_total_wire_bytes": round(float(statistics.median(total_bytes))),
                "median_cached_requests": round(float(statistics.median(cached)), 2),
            }
            if load == "warm":
                med = row["median_useful_paint_ms"]
                row |= {
                    "warm_goal_ms": warm_goal_ms,
                    "meets_warm_goal": med <= warm_goal_ms,
                    "delta_vs_warm_goal_ms": round(med - warm_goal_ms, 2),
                }
            vp_out[load] = row
        if vp_out:
            out[viewport] = vp_out
    return out


def _shell_observer_script(cd: ModuleType) -> str:
    tpl = getattr(cd, "_TIMING_OBSERVER_JS", FALLBACK_TIMING_OBSERVER_JS)
    expected = json.dumps(["drive_name", "drive_content", "decision"])
    return tpl.replace("__EXPECTED__", expected).replace("__OPTIONAL__", "[]")


def _measure_drive_click(
    ctx: BrowserContext,
    cd: ModuleType,
    origin: str,
    expected_title: str,
    *,
    viewport_label: str,
    viewport: dict[str, int],
    load: str,
    sample_index: int,
    target_drive_id: str = "applet-eval",
    keep_page: bool = False,
) -> tuple[dict[str, Any], Page | None]:
    page = ctx.new_page()
    bad_requests, page_errors = cd._attach_guards(page, origin)
    tracker = TransferTracker()
    cdp = ctx.new_cdp_session(page)
    tracker.attach(cdp)
    page.add_init_script(_shell_observer_script(cd))
    page.add_init_script(EVAL_OBSERVER_JS)

    page.goto(f"{origin}/", wait_until="commit")
    shell_res = page.wait_for_function(
        "() => window.__ccuTiming?.done() && { marks: window.__ccuTiming.marks, errors: window.__ccuTiming.errors }",
        polling="raf",
        timeout=15000,
    ).json_value()
    assert not shell_res.get("errors"), f"Shell timing errors ({viewport_label}/{load}): {shell_res}"

    cd._open_switcher(page)
    opt = page.locator(f"#drive-switcher-menu .switcher-option[data-drive-id='{target_drive_id}']")
    opt.wait_for(state="visible", timeout=5000)

    tracker.phase = "drive_click"
    page.evaluate("(title) => window.__ccuEval.startClickWatch(title)", expected_title)
    opt.click()
    snap = page.wait_for_function(
        "() => window.__ccuEval?.snapshot()?.done && window.__ccuEval.snapshot()",
        polling="raf",
        timeout=15000,
    ).json_value()
    assert not snap.get("error"), f"Applet open failed ({viewport_label}/{load}): {snap}"
    assert not bad_requests and not page_errors, (
        f"Guards failed ({viewport_label}/{load}): {bad_requests}, {page_errors}"
    )

    frame_info = snap.get("frameInfo") or {}
    marks = shell_res.get("marks") or {}
    kit_ready_ms = round(float(snap["kitReadyMs"]), 2) if snap.get("kitReadyMs") is not None else None
    sample = {
        "viewport": viewport_label,
        "width": viewport["width"],
        "height": viewport["height"],
        "load": load,
        "sample_index": sample_index,
        "entry": "drive_switcher_click",
        "right_question": snap["questionMs"] is not None,
        "useful_trial_content": bool(frame_info.get("hasContent")),
        "usable_trial_control": bool(frame_info.get("hasControl")),
        "native_control_ready": snap["nativeControlMs"] is not None,
        "timing_ms": {
            "drive_click_to_question": round(float(snap["questionMs"]), 2),
            "drive_click_to_native_control": round(float(snap["nativeControlMs"]), 2),
            "drive_click_to_kit_ready": kit_ready_ms,
            "drive_click_to_useful_paint": round(float(snap["usefulPaintMs"]), 2),
            "applet_internal_opened_ms": frame_info.get("openedMs"),
            "shell_nav_milestones": {
                f"{k}_ms": round(float(marks[k]), 2)
                for k in ("drive_name", "drive_content", "decision")
                if isinstance(marks.get(k), (int, float))
            },
        },
        "transfer": tracker.summarize(),
    }
    if keep_page:
        return sample, page
    page.close()
    return sample, None


LOOPBACK_HOSTS = frozenset(("127.0.0.1", "localhost", "::1"))


def _require_loopback_page(page: Page) -> str:
    parsed = urlsplit(str(getattr(page, "url", "") or ""))
    if parsed.scheme != "http" or parsed.hostname not in LOOPBACK_HOSTS:
        raise ValueError(f"Refusing non-loopback target: {parsed.scheme}://{parsed.hostname or ''}")
    return f"{parsed.scheme}://{parsed.netloc}"


def pick_native_decision(
    page: Page,
    *,
    choice: str | None = None,
    timeout_ms: int = 5000,
    check_dashboard: ModuleType | None = None,
) -> dict[str, Any]:
    """Click one native option on an isolated loopback decision page and correlate request_id + visible receipt."""
    _require_loopback_page(page)
    cd = check_dashboard or _load_check_dashboard()
    title_el = page.locator("#decision-content .decision-title:not(.approval-title)")
    title_el.wait_for(state="visible", timeout=timeout_ms)
    title = title_el.inner_text().strip()

    if choice is not None:
        pick_btn = page.locator(f".options-section .option-btn[data-choice={json.dumps(choice)}]")
    else:
        rec = page.locator(".options-section .option-btn[data-recommended='true']:not([disabled])")
        pick_btn = rec.first if rec.count() > 0 else page.locator(".options-section .option-btn:not([disabled])").first
    pick_btn.wait_for(state="visible", timeout=timeout_ms)
    selected_choice = pick_btn.get_attribute("data-choice") or pick_btn.inner_text().strip()
    pick_btn.scroll_into_view_if_needed()

    t0 = time.perf_counter()
    with page.expect_response(
        lambda r: r.request.method == "POST" and urlsplit(r.url).path == "/api/answers",
        timeout=timeout_ms,
    ) as resp_info:
        pick_btn.click()
    response = resp_info.value
    req_body = json.loads(response.request.post_data or "{}")
    assert response.status == 200, f"Native answer POST returned HTTP {response.status}"
    resp_body = response.json()

    banner = page.locator("#status-banner[data-kind='saved']")
    banner.wait_for(state="visible", timeout=timeout_ms)
    pick_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    viewport = page.viewport_size
    if viewport and "height" in viewport:
        cd._assert_top_and_receipt_in_view(page, int(viewport["height"]))

    request_id = req_body.get("request_id")
    assert isinstance(request_id, str) and request_id, f"Missing request_id in answer request: {req_body}"
    assert req_body.get("choice") == selected_choice, (req_body.get("choice"), selected_choice)
    assert resp_body.get("saved") is True, resp_body
    receipt_num = resp_body.get("receipt")
    banner_text = banner.inner_text().strip()
    matches_title = bool(title and title in banner_text)
    matches_choice = selected_choice in banner_text
    matches_receipt = receipt_num is not None and f"receipt #{receipt_num}" in banner_text
    assert matches_title and matches_choice and matches_receipt, (banner_text, title, selected_choice, receipt_num)
    return {
        "verified": True,
        "drive": req_body.get("drive"),
        "decision_id": req_body.get("id"),
        "title": title,
        "revision": req_body.get("revision"),
        "choice": selected_choice,
        "request_id": request_id,
        "receipt": receipt_num,
        "saved": True,
        "visible_receipt": banner_text,
        "banner_visible": True,
        "banner_matches_title": matches_title,
        "banner_matches_choice": matches_choice,
        "banner_matches_receipt": matches_receipt,
        "pick_to_receipt_ms": pick_ms,
    }


def approve_pr_on_page(
    page: Page,
    *,
    expected_head: str | None = None,
    timeout_ms: int = 5000,
) -> dict[str, Any]:
    """Click Approve on an isolated loopback approval page and correlate head, request_id, and visible receipt."""
    _require_loopback_page(page)
    title_el = page.locator(".approval-title")
    title_el.wait_for(state="visible", timeout=timeout_ms)
    title = title_el.inner_text().strip()
    approve_btn = page.locator(".approval-approve")
    approve_btn.wait_for(state="visible", timeout=timeout_ms)
    status_el = page.locator(".approval-title ~ [role=status]")

    t0 = time.perf_counter()
    with page.expect_response(
        lambda r: (
            r.request.method == "POST"
            and urlsplit(r.url).path.startswith("/api/drives/")
            and urlsplit(r.url).path.endswith("/approval")
        ),
        timeout=timeout_ms,
    ) as resp_info:
        approve_btn.click()
    response = resp_info.value
    req_body = json.loads(response.request.post_data or "{}")
    assert response.status == 200, f"Approval POST returned HTTP {response.status}"
    resp_body = response.json()

    action = req_body.get("action")
    head = req_body.get("head")
    request_id = req_body.get("request_id")
    assert action == "approve" and isinstance(head, str) and head and isinstance(request_id, str) and request_id, (
        req_body
    )
    if expected_head is not None:
        assert head == expected_head, (head, expected_head)
    assert (
        resp_body.get("approved") is True
        and resp_body.get("action") == "approve"
        and resp_body.get("request_id") == request_id
        and resp_body.get("head") == head
    ), resp_body

    expected_status = f"Approved head {head[:12]}."
    status_el.filter(has_text=expected_status).wait_for(state="visible", timeout=timeout_ms)
    approve_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    removed = approve_btn.count() == 0
    assert removed, "Approve button should be removed after confirmed receipt"
    visible_receipt = status_el.inner_text().strip()
    return {
        "verified": True,
        "title": title,
        "action": "approve",
        "head": head,
        "request_id": request_id,
        "approved": True,
        "visible_receipt": visible_receipt,
        "status_matches_head": expected_status in visible_receipt,
        "approve_button_removed": removed,
        "approve_to_receipt_ms": approve_ms,
    }


def _verify_trial_and_native_receipt(
    page: Page,
    cd: ModuleType,
    store: object,
    decision: dict[str, Any],
) -> dict[str, Any]:
    calls: list[dict[str, str]] = getattr(store, "calls")
    calls_before = len(calls)
    frame = page.frame_locator("iframe.pb-custom-frame")
    unpressed = frame.locator("button[aria-pressed='false']:not([disabled])")
    trial_btn = unpressed.first if unpressed.count() > 0 else frame.locator("button:not([disabled])").first
    trial_btn.click()
    time.sleep(0.05)
    trial_no_submit = len(calls) == calls_before
    assert trial_no_submit, f"Trial control must never submit an answer: {calls}"

    choice = decision.get("recommended") or decision["options"][0]
    picked = pick_native_decision(page, choice=choice, check_dashboard=cd)
    assert len(calls) == calls_before + 1, f"Expected one native answer POST, got {calls}"
    call = calls[-1]
    assert (
        call["drive"] == "applet-eval"
        and call["id"] == decision["id"]
        and call["choice"] == choice
        and call["request_id"] == picked["request_id"]
    ), call
    assert picked["receipt"] == int(getattr(store, "seq"))
    return picked | {
        "store_call_recorded": True,
        "trial_interaction_did_not_submit": trial_no_submit,
    }


def run_eval(args: argparse.Namespace) -> dict[str, Any]:
    from playwright.sync_api import sync_playwright

    cd = _load_check_dashboard()
    card_path = args.card or DEFAULT_CARD
    page_path = args.page or DEFAULT_PAGE
    card = json.loads(card_path.read_text(encoding="utf-8"))
    page_doc = json.loads(page_path.read_text(encoding="utf-8"))
    decision = build_decision_from_card_page(card, page_doc)
    author_usage = load_author_usage(args.usage)

    exe = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
    launch_kwargs: dict[str, Any] = {"headless": True}
    if exe:
        launch_kwargs["executable_path"] = exe

    store = cd.SyntheticStore()
    server = cd._make_server(store)
    origin = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    base_flows: dict[str, str] = {"reused_from": "scripts/check_dashboard.py"}
    samples: list[dict[str, Any]] = []
    receipt_checks: dict[str, dict[str, Any]] = {}

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(**launch_kwargs)
            try:
                if args.skip_base_flows:
                    base_flows |= {"phone": "skipped", "desktop": "skipped"}
                else:
                    cd._run_phone_flow(browser, origin, store, None)
                    cd._run_desktop_flow(browser, origin, store, None)
                    base_flows |= {"phone": "passed", "desktop": "passed"}

                for label, viewport, is_mobile in VIEWPORTS:
                    for idx in range(1, args.samples + 1):
                        store.reset()
                        with store.lock:
                            store.items = build_eval_drives(decision)
                        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
                        try:
                            cold, _ = _measure_drive_click(
                                ctx,
                                cd,
                                origin,
                                decision["title"],
                                viewport_label=label,
                                viewport=viewport,
                                load="cold",
                                sample_index=idx,
                            )
                            samples.append(cold)
                            keep = idx == args.samples
                            warm, warm_page = _measure_drive_click(
                                ctx,
                                cd,
                                origin,
                                decision["title"],
                                viewport_label=label,
                                viewport=viewport,
                                load="warm",
                                sample_index=idx,
                                keep_page=keep,
                            )
                            samples.append(warm)
                            if keep and warm_page is not None:
                                receipt_checks[label] = _verify_trial_and_native_receipt(
                                    warm_page, cd, store, decision
                                )
                                warm_page.close()
                        finally:
                            ctx.close()
            finally:
                browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    observer_src = (
        "check_dashboard._TIMING_OBSERVER_JS" if hasattr(cd, "_TIMING_OBSERVER_JS") else "fallback_board_clock_contract"
    )
    return {
        "command": f"uv run --with playwright python scripts/eval_dashboard.py --samples {args.samples}",
        "fixture": {
            "source": "local_supplied" if (args.card or args.page) else "builtin_receipt_example",
            "title": decision["title"],
            "options_count": len(decision["options"]),
            "recommended": decision["recommended"],
            "has_custom_applet": True,
        },
        "observer_source": observer_src,
        "author_usage": author_usage,
        "base_flows": base_flows,
        "warm_goal_ms": args.warm_goal_ms,
        "samples": samples,
        "summary": summarize_samples(samples, warm_goal_ms=args.warm_goal_ms),
        "receipt_checks": receipt_checks,
        "asking_run_delivery": dict(UNVERIFIED_DELIVERY),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Evaluate dashboard drive-click applet open, transfer bytes, and native receipt on phone/desktop."
    )
    parser.add_argument("--samples", type=int, default=3, help="Cold/warm sample pairs per viewport (default: 3).")
    parser.add_argument("--warm-goal-ms", type=float, default=WARM_GOAL_MS, help="Warm median goal in ms (100).")
    parser.add_argument("--card", type=Path, default=None, help="Local card.json to evaluate without committing.")
    parser.add_argument("--page", type=Path, default=None, help="Local page.json to evaluate without committing.")
    parser.add_argument("--usage", type=Path, default=None, help="Local author usage JSON (tokens, dollars, attempts).")
    parser.add_argument("--out", type=Path, default=None, help="Optional path to write the JSON evaluation report.")
    parser.add_argument("--skip-base-flows", action="store_true", help="Skip check_dashboard phone/desktop base flows.")
    args = parser.parse_args(argv)
    if args.samples < 1:
        parser.error("--samples must be >= 1")
    if (args.card is None) != (args.page is None):
        parser.error("--card and --page must be supplied together")

    report = run_eval(args)
    encoded = json.dumps(report, indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(encoded + "\n", encoding="utf-8")
    print(encoded)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
