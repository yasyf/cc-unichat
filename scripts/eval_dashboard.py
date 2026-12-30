#!/usr/bin/env python3
"""Rerunnable dashboard evaluation: real drive-click timing, transfer bytes, and ID-only receipt proof.

Reuses scripts/check_dashboard.py (SyntheticStore, _make_server, _run_phone_flow, _run_desktop_flow,
and board-clock's _TIMING_OBSERVER_JS when present) without modifying product code.

Example commands (isolated disposable loopback only, no live sends):
  uv run --with playwright python scripts/eval_dashboard.py --samples 3
  uv run --with playwright python scripts/eval_dashboard.py --samples 5 --out /tmp/dashboard-eval.json
  uv run --with playwright python scripts/eval_dashboard.py \\
    --card /tmp/local/card.json --page /tmp/local/page.json --usage /tmp/local/usage.json

Reusable browser steps for an already-open isolated loopback Playwright Page (no timing, no tokens returned):
  pick_native_decision(page, *, option_id=None, timeout_ms=5000, check_dashboard=None) -> dict
  approve_pr_on_page(page, *, expected_head=None, timeout_ms=5000) -> dict
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import shutil
import statistics
import threading
import time
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from playwright.sync_api import Browser, CDPSession, Page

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
TOKEN_TOTAL_KEYS = frozenset(("total", "total_tokens"))
LOOPBACK_HOSTS = frozenset(("127.0.0.1", "localhost", "::1"))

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
    return Boolean(t && t !== "Loading drive…" && t !== "No drive" && visible(n));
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

# Measures click -> useful first painted viewport (no auto-scroll, never blocked on offscreen frames)
# and separately reports trial readiness and iframe-clipped first-viewport intersection.
EVAL_OBSERVER_JS = """
(() => {
  const rectOverlap = (a, b) => {
    const left = Math.max(a.left, b.left);
    const right = Math.min(a.right, b.right);
    const top = Math.max(a.top, b.top);
    const bottom = Math.min(a.bottom, b.bottom);
    const width = Math.max(0, right - left);
    const height = Math.max(0, bottom - top);
    return { left, top, right, bottom, width, height, intersects: width > 0 && height > 0 };
  };
  const viewportRect = () => ({ left: 0, top: 0, right: window.innerWidth, bottom: window.innerHeight });
  const isRendered = (el) => {
    if (!el || !el.isConnected || !el.getClientRects().length) return false;
    const r = el.getBoundingClientRect(), s = getComputedStyle(el);
    return r.width > 0 && r.height > 0 && s.visibility !== "hidden" && s.display !== "none" && s.opacity !== "0";
  };
  const visibleClipRect = (el, bounds) => {
    if (!isRendered(el)) return null;
    const b = el.getBoundingClientRect();
    let cur = rectOverlap({ left: b.left, top: b.top, right: b.right, bottom: b.bottom }, bounds);
    if (!cur.intersects) return null;
    for (let p = el.parentElement; p && p !== document.documentElement; p = p.parentElement) {
      const ps = getComputedStyle(p);
      const clipX = /^(?:hidden|clip|scroll|auto)$/.test(ps.overflowX || "");
      const clipY = /^(?:hidden|clip|scroll|auto)$/.test(ps.overflowY || "");
      if (clipX || clipY) {
        const pr = p.getBoundingClientRect();
        cur = rectOverlap(cur, {
          left: clipX ? pr.left : cur.left,
          right: clipX ? pr.right : cur.right,
          top: clipY ? pr.top : cur.top,
          bottom: clipY ? pr.bottom : cur.bottom,
        });
        if (!cur.intersects) return null;
      }
    }
    return cur;
  };
  const isPlaceholder = (text) => /^(?:loading|opening|no drive)\\b/i.test(text);
  const toPlainRect = (r) => ({
    left: r.left,
    top: r.top,
    right: r.right,
    bottom: r.bottom,
    width: r.width,
    height: r.height,
  });

  if (window !== window.top) {
    let sentReady = false;
    const collectTrial = () => {
      const vp = viewportRect();
      const liveRegions = Array.from(document.querySelectorAll("[aria-live]")).filter(isRendered);
      const scopes = liveRegions.length ? liveRegions : [document.body];
      const contentRects = [];
      let clippedTextChars = 0, clippedSvgCount = 0;
      let rawTextChars = 0, rawSvgCount = 0;
      for (const root of scopes) {
        if (!root) continue;
        for (const vis of root.querySelectorAll("svg, canvas, img")) {
          if (!isRendered(vis)) continue;
          const vr = vis.getBoundingClientRect();
          if (vr.width >= 20 && vr.height >= 10) rawSvgCount += 1;
          const cr = visibleClipRect(vis, vp);
          if (!cr || cr.width < 20 || cr.height < 10) continue;
          clippedSvgCount += 1;
          contentRects.push({ ...toPlainRect(cr), kind: "visual", chars: 0 });
        }
        if (typeof document.createTreeWalker === "function" && typeof document.createRange === "function") {
          const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
          let node;
          while ((node = walker.nextNode())) {
            const parent = node.parentElement;
            if (!parent || parent.closest("button, summary, input, select, textarea, script, style")) continue;
            if (!isRendered(parent)) continue;
            const text = (node.nodeValue || "").replace(/\\s+/g, " ").trim();
            if (!text || isPlaceholder(text)) continue;
            rawTextChars += text.length;
            const parentClip = visibleClipRect(parent, vp);
            if (!parentClip) continue;
            const range = document.createRange();
            range.selectNodeContents(node);
            const rr = range.getBoundingClientRect();
            const cr = rectOverlap({ left: rr.left, top: rr.top, right: rr.right, bottom: rr.bottom }, parentClip);
            if (!cr.intersects || cr.width < 8 || cr.height < 6) continue;
            clippedTextChars += text.length;
            contentRects.push({ ...toPlainRect(cr), kind: "text", chars: text.length });
          }
        } else {
          for (const el of root.querySelectorAll("p, div, span, li, td, figcaption, dd, blockquote, pre")) {
            if (el.closest("button, summary, input, select, textarea, script, style")) continue;
            if (el.querySelector("p, div, li, td, button, svg, canvas, img")) continue;
            if (!isRendered(el)) continue;
            const text = (el.textContent || "").replace(/\\s+/g, " ").trim();
            if (!text || isPlaceholder(text)) continue;
            rawTextChars += text.length;
            const cr = visibleClipRect(el, vp);
            if (!cr || cr.width < 8 || cr.height < 6) continue;
            clippedTextChars += text.length;
            contentRects.push({ ...toPlainRect(cr), kind: "text", chars: text.length });
          }
        }
      }
      const controlRects = [];
      let rawControls = 0;
      for (const el of document.querySelectorAll("button, input, select, textarea, summary, [role='button']")) {
        if (el.disabled || !isRendered(el)) continue;
        rawControls += 1;
        const cr = visibleClipRect(el, vp);
        if (!cr || cr.width < 16 || cr.height < 12) continue;
        controlRects.push(toPlainRect(cr));
      }
      return {
        hasContent: clippedTextChars >= 10 || clippedSvgCount > 0,
        hasControl: controlRects.length > 0,
        unclippedHasContent: rawTextChars >= 10 || rawSvgCount > 0,
        unclippedHasControl: rawControls > 0,
        textChars: clippedTextChars,
        svgCount: clippedSvgCount,
        contentRects,
        controlRects,
        frameWidth: vp.right,
        frameHeight: vp.bottom,
        openedMs: Number(document.documentElement.dataset.openedMs) || null,
      };
    };

    window.addEventListener("message", (event) => {
      if (event.source !== window.parent || !event.data || event.data.type !== "ccu-eval:measure-trial") return;
      window.parent.postMessage({ type: "ccu-eval:trial-measured", ...collectTrial() }, "*");
    });

    const tick = () => {
      if (sentReady) return;
      if (document.documentElement.dataset.kitState === "failed") {
        sentReady = true;
        window.parent.postMessage(
          { type: "ccu-eval:trial-ready", failed: document.documentElement.dataset.kitError || "failed" },
          "*"
        );
        return;
      }
      const snap = collectTrial();
      if (snap.unclippedHasContent && snap.unclippedHasControl) {
        sentReady = true;
        window.parent.postMessage({ type: "ccu-eval:trial-ready", ...snap }, "*");
        return;
      }
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
    return;
  }

  const inspectFirstViewport = (expectedTitle) => {
    const vp = viewportRect();
    const content = document.getElementById("decision-content");
    const empty = {
      rightQuestion: false,
      meaningfulInfo: false,
      infoSources: [],
      infoTextChars: 0,
      scrollY: Math.round(window.scrollY || 0),
    };
    if (!content || content.querySelector(".error-state")) return empty;
    const titleEl = content.querySelector(".decision-title:not(.approval-title)");
    const titleText = titleEl ? (titleEl.textContent || "").trim() : "";
    const titleClip = titleEl ? visibleClipRect(titleEl, vp) : null;
    if (!titleClip || titleText !== expectedTitle) return empty;
    const infoSelectors = [
      ["story", ".decision-lead .pb-story-beat p"],
      ["story_step", ".decision-lead .pb-step-body p"],
      ["summary", ".decision-lead .pb-prose p, .decision-lead .pb-prose li"],
      ["glance", ".decision-glance .decision-glance-row p"],
      ["recommendation", ".decision-recommendation .recommendation-reason"],
      ["option", ".options-section .option-btn:not([disabled]) .option-label"],
      ["consequence", ".options-section .option-consequence"],
      ["explanation", ".decision-explanation"],
      ["evidence", ".evidence-table tbody td, .decision-blocks .pb-prose p"],
    ];
    const sources = new Set();
    let nonOptionChars = 0, totalChars = 0, visibleOptions = 0;
    for (const [kind, sel] of infoSelectors) {
      for (const el of content.querySelectorAll(sel)) {
        const cr = visibleClipRect(el, vp);
        if (!cr || cr.width < 10 || cr.height < 8) continue;
        const text = (el.textContent || "").replace(/\\s+/g, " ").trim();
        if (!text || isPlaceholder(text) || text === expectedTitle) continue;
        sources.add(kind);
        totalChars += text.length;
        if (kind === "option") visibleOptions += 1;
        else nonOptionChars += text.length;
      }
    }
    return {
      rightQuestion: true,
      meaningfulInfo: nonOptionChars >= 12 || (visibleOptions >= 2 && totalChars >= 10),
      infoSources: Array.from(sources),
      infoTextChars: totalChars,
      scrollY: Math.round(window.scrollY || 0),
    };
  };

  const inspectTrialGeometry = () => {
    const vp = viewportRect();
    const trialSection = document.querySelector("#decision-content .decision-trial");
    const trialTopY = trialSection && isRendered(trialSection)
      ? Math.round(trialSection.getBoundingClientRect().top * 10) / 10
      : null;
    const headingEl = trialSection
      ? trialSection.querySelector(".decision-trial-head, .pb-block-title")
      : null;
    const headingClip = headingEl ? visibleClipRect(headingEl, vp) : null;
    const headingInFirstViewport = Boolean(headingClip && headingClip.height >= 8);
    const iframe = Array.from(document.querySelectorAll("iframe.pb-custom-frame")).find(isRendered) || null;
    if (!iframe) {
      return {
        hasTrialFrame: false,
        trialTopY,
        iframeTopY: null,
        viewportHeight: Math.round(vp.bottom),
        scrollY: Math.round(window.scrollY || 0),
        headingInFirstViewport,
        iframeIntersectsFirstViewport: false,
      };
    }
    const fr = iframe.getBoundingClientRect();
    const cs = getComputedStyle(iframe);
    const contentBox = {
      left: fr.left + (parseFloat(cs.borderLeftWidth) || 0) + (parseFloat(cs.paddingLeft) || 0),
      top: fr.top + (parseFloat(cs.borderTopWidth) || 0) + (parseFloat(cs.paddingTop) || 0),
      right: fr.right - (parseFloat(cs.borderRightWidth) || 0) - (parseFloat(cs.paddingRight) || 0),
      bottom: fr.bottom - (parseFloat(cs.borderBottomWidth) || 0) - (parseFloat(cs.paddingBottom) || 0),
    };
    const frameClip = visibleClipRect(iframe, vp);
    const visibleFrameBox = frameClip ? rectOverlap(frameClip, contentBox) : null;
    return {
      hasTrialFrame: true,
      trialTopY,
      iframeTopY: Math.round(fr.top * 10) / 10,
      viewportHeight: Math.round(vp.bottom),
      scrollY: Math.round(window.scrollY || 0),
      headingInFirstViewport,
      iframeIntersectsFirstViewport: Boolean(
        visibleFrameBox && visibleFrameBox.intersects && visibleFrameBox.width >= 10 && visibleFrameBox.height >= 10
      ),
    };
  };

  const evaluateTrialViewport = (iframe, frameData) => {
    const vp = viewportRect();
    const geom = inspectTrialGeometry();
    const fr = iframe.getBoundingClientRect();
    const cs = getComputedStyle(iframe);
    const contentBox = {
      left: fr.left + (parseFloat(cs.borderLeftWidth) || 0) + (parseFloat(cs.paddingLeft) || 0),
      top: fr.top + (parseFloat(cs.borderTopWidth) || 0) + (parseFloat(cs.paddingTop) || 0),
      right: fr.right - (parseFloat(cs.borderRightWidth) || 0) - (parseFloat(cs.paddingRight) || 0),
      bottom: fr.bottom - (parseFloat(cs.borderBottomWidth) || 0) - (parseFloat(cs.paddingBottom) || 0),
    };
    const frameClip = visibleClipRect(iframe, vp);
    const visibleFrameBox = frameClip ? rectOverlap(frameClip, contentBox) : null;
    let visibleContentChars = 0, visibleVisuals = 0, usableControlInFirstViewport = false;
    if (visibleFrameBox && visibleFrameBox.intersects) {
      for (const r of frameData.contentRects || []) {
        const mapped = {
          left: contentBox.left + r.left,
          top: contentBox.top + r.top,
          right: contentBox.left + r.right,
          bottom: contentBox.top + r.bottom,
        };
        const hit = rectOverlap(mapped, visibleFrameBox);
        if (r.kind === "visual") {
          if (hit.intersects && hit.width >= 20 && hit.height >= 10) visibleVisuals += 1;
        } else if (hit.intersects && hit.width >= 10 && hit.height >= 8) {
          visibleContentChars += Number(r.chars) || 0;
        }
      }
      for (const r of frameData.controlRects || []) {
        const mapped = {
          left: contentBox.left + r.left,
          top: contentBox.top + r.top,
          right: contentBox.left + r.right,
          bottom: contentBox.top + r.bottom,
        };
        const hit = rectOverlap(mapped, visibleFrameBox);
        if (hit.intersects && hit.width >= 16 && hit.height >= 12) {
          usableControlInFirstViewport = true;
          break;
        }
      }
    }
    const usableContentInFirstViewport = visibleContentChars >= 10 || visibleVisuals > 0;
    const inFirstViewport = usableContentInFirstViewport && usableControlInFirstViewport;
    return {
      ready: Boolean(frameData.unclippedHasContent && frameData.unclippedHasControl),
      usableContentReady: Boolean(frameData.unclippedHasContent),
      usableControlReady: Boolean(frameData.unclippedHasControl),
      placement: inFirstViewport ? "in_first_viewport" : "below_fold",
      belowFold: !inFirstViewport,
      headingInFirstViewport: geom.headingInFirstViewport,
      iframeIntersectsFirstViewport: geom.iframeIntersectsFirstViewport,
      usableContentInFirstViewport,
      usableControlInFirstViewport,
      visibleContentChars,
      visibleVisuals,
      trialTopY: geom.trialTopY,
      iframeTopY: geom.iframeTopY,
      viewportHeight: geom.viewportHeight,
      scrollY: geom.scrollY,
    };
  };

  let run = null;
  const finishIfReady = () => {
    const cur = run;
    if (!cur || cur.done || cur.error) return;
    if (cur.firstViewportDone && cur.trialMeasured) cur.done = true;
  };

  window.addEventListener("message", (event) => {
    const cur = run;
    if (!cur || !event.data) return;
    if (event.data.type !== "ccu-eval:trial-ready" && event.data.type !== "ccu-eval:trial-measured") return;
    const frames = Array.from(document.querySelectorAll("iframe.pb-custom-frame"));
    const match = frames.find((f) => f.isConnected && f.contentWindow === event.source);
    if (!match) return;
    if (event.data.failed) {
      cur.error = String(event.data.failed);
      cur.done = true;
      return;
    }
    const elapsed = cur.clickAt !== null ? performance.now() - cur.clickAt : null;
    cur.frameInfo = event.data;
    if (event.data.type === "ccu-eval:trial-ready" && cur.trialReadyMs === null && elapsed !== null) {
      cur.trialReadyMs = elapsed;
    }
    if (event.data.type === "ccu-eval:trial-measured") {
      if (cur.trialReadyMs === null && event.data.unclippedHasContent && event.data.unclippedHasControl) {
        cur.trialReadyMs = cur.kitReadyMs !== null ? cur.kitReadyMs : elapsed;
      }
      cur.trialViewport = evaluateTrialViewport(match, event.data);
      cur.trialMeasured = true;
      if (cur.usefulPaintMs === null && cur.questionMs !== null && cur.trialViewport.usableContentInFirstViewport) {
        cur.usefulPaintMs = elapsed;
        const prevSources = (cur.firstViewport && cur.firstViewport.infoSources) || [];
        cur.firstViewport = {
          ...(cur.firstViewport || {}),
          rightQuestion: true,
          meaningfulInfo: true,
          infoSources: Array.from(new Set([...prevSources, "trial_content"])),
          scrollY: Math.round(window.scrollY || 0),
        };
        cur.initialTrialGeom = cur.initialTrialGeom || inspectTrialGeometry();
        cur.firstViewportDone = true;
      }
      finishIfReady();
    }
  });

  const poll = () => {
    const cur = run;
    if (!cur || cur.done) return;
    if (cur.clickAt !== null) {
      const elapsed = performance.now() - cur.clickAt;
      const fv = inspectFirstViewport(cur.expectedTitle);
      if (fv.rightQuestion && cur.questionMs === null) cur.questionMs = elapsed;
      if (fv.rightQuestion && fv.meaningfulInfo && !cur.usefulPaintScheduled && cur.usefulPaintMs === null) {
        cur.usefulPaintScheduled = true;
        requestAnimationFrame(() => {
          if (!run || run !== cur || cur.usefulPaintMs !== null) return;
          const painted = inspectFirstViewport(cur.expectedTitle);
          if (painted.rightQuestion && painted.meaningfulInfo) {
            cur.usefulPaintMs = performance.now() - cur.clickAt;
            cur.firstViewport = painted;
            cur.initialTrialGeom = inspectTrialGeometry();
            cur.firstViewportDone = true;
            finishIfReady();
          } else {
            cur.usefulPaintScheduled = false;
          }
        });
      }
      const nativeBtn = document.querySelector("#decision-content .options-section .option-btn:not([disabled])");
      if (fv.rightQuestion && isRendered(nativeBtn) && cur.nativeControlMs === null) {
        cur.nativeControlMs = elapsed;
        cur.nativeControlInFirstViewport = Boolean(visibleClipRect(nativeBtn, viewportRect()));
      }
      const frames = Array.from(document.querySelectorAll("iframe.pb-custom-frame")).filter(isRendered);
      for (const f of frames) {
        if (f.dataset.kitState === "failed") {
          cur.error = f.dataset.kitError || "failed";
          cur.done = true;
          return;
        }
      }
      if (cur.questionMs !== null && frames.length && frames.every((f) => f.dataset.kitState === "ready")) {
        if (cur.kitReadyMs === null) cur.kitReadyMs = elapsed;
        if (!cur.measureRequested) {
          cur.measureRequested = true;
          requestAnimationFrame(() => {
            if (!run || run !== cur || cur.done) return;
            const target = frames.find((f) => f.isConnected && f.contentWindow);
            if (target) target.contentWindow.postMessage({ type: "ccu-eval:measure-trial" }, "*");
          });
        }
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
        nativeControlInFirstViewport: false,
        kitReadyMs: null,
        trialReadyMs: null,
        usefulPaintMs: null,
        usefulPaintScheduled: false,
        measureRequested: false,
        firstViewportDone: false,
        trialMeasured: false,
        firstViewport: null,
        initialTrialGeom: null,
        trialViewport: null,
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


def _opaque_option_id(decision_id: str, label: str, used: set[str]) -> str:
    base = f"opt-{hashlib.sha256(f'{decision_id}:{label}'.encode('utf-8')).hexdigest()[:10]}"
    candidate, n = base, 2
    while candidate in used:
        candidate = f"{base}-{n}"
        n += 1
    used.add(candidate)
    return candidate


def build_decision_from_card_page(card: dict[str, Any], page: dict[str, Any], *, decision_id: str = "d-applet") -> dict:
    """Convert an authoring-decisions (card.json, page.json) pair into an ID-bound SyntheticStore decision."""
    card_blocks = list(card.get("blocks") or [])
    page_blocks = list(page.get("blocks") or [])
    if not any(isinstance(b, dict) and b.get("kind") == "custom" for b in page_blocks):
        raise ValueError("page.json must include at least one custom applet block")
    opt_block = next((b for b in card_blocks if isinstance(b, dict) and b.get("kind") == "options"), {})
    options: list[dict[str, str]] = []
    used_ids: set[str] = set()
    for raw_opt in opt_block.get("options") or []:
        if isinstance(raw_opt, dict):
            label = raw_opt.get("label")
            if not isinstance(label, str) or not label:
                continue
            raw_id = raw_opt.get("id")
            if isinstance(raw_id, str) and raw_id and raw_id not in used_ids:
                opt_id = raw_id
                used_ids.add(opt_id)
            else:
                opt_id = _opaque_option_id(decision_id, label, used_ids)
            options.append({"id": opt_id, "label": label})
        elif isinstance(raw_opt, str) and raw_opt:
            options.append({"id": _opaque_option_id(decision_id, raw_opt, used_ids), "label": raw_opt})
    if not options:
        raise ValueError("card.json must define at least one option label in its options block")
    rec_raw = opt_block.get("recommended") if isinstance(opt_block.get("recommended"), str) else None
    rec_opt = next((o for o in options if rec_raw in (o["label"], o["id"])), None) if rec_raw else None
    recommended = rec_opt["label"] if rec_opt is not None else None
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


def recommended_option(decision: dict[str, Any]) -> dict[str, str] | None:
    """Resolve the option record matching a decision's display-label recommendation."""
    rec_label = decision.get("recommended")
    if not isinstance(rec_label, str) or not rec_label:
        return None
    return next(
        (
            o
            for o in (decision.get("options") or [])
            if isinstance(o, dict) and o.get("label") == rec_label and isinstance(o.get("id"), str) and o["id"]
        ),
        None,
    )


def build_eval_drives(decision: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Build two invented drives: an initial launch drive and a target applet drive opened via switcher click."""
    launch_opts = [
        {"id": "opt-launch-win-a", "label": "Window A"},
        {"id": "opt-launch-win-b", "label": "Window B"},
    ]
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
                    "options": launch_opts,
                    "recommended": "Window A",
                    "blocking": 1,
                    "bundle": None,
                    "revision": "rev-launch-1",
                    "card_blocks": [
                        {"kind": "text", "text": "Start here, then open the applet drive from the switcher."},
                        {
                            "kind": "options",
                            "options": launch_opts,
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


def _collect_token_dict(src: object, target: dict[str, int]) -> int | None:
    if not isinstance(src, dict):
        return None
    explicit_total: int | None = None
    for k, v in src.items():
        if not isinstance(v, (int, float)) or isinstance(v, bool):
            continue
        key = str(k)
        if key in TOKEN_TOTAL_KEYS:
            if explicit_total is None:
                explicit_total = int(v)
            continue
        if key not in target:
            target[key] = int(v)
    return explicit_total


def load_author_usage(path: Path | None) -> dict[str, Any]:
    """Normalize local authoring usage JSON (token_categories, nested tokens, dollars, attempts)."""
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
    nested_usage = raw.get("usage") if isinstance(raw.get("usage"), dict) else None
    explicit_totals = [
        _collect_token_dict(raw.get("token_categories"), tokens),
        _collect_token_dict(raw.get("tokens"), tokens),
        _collect_token_dict(nested_usage.get("token_categories") if nested_usage else None, tokens),
        _collect_token_dict(nested_usage.get("tokens") if nested_usage else None, tokens),
    ]
    sources = [raw] + ([nested_usage] if nested_usage is not None else [])
    for src in sources:
        for key in TOKEN_KEYS:
            val = src.get(key)
            if isinstance(val, (int, float)) and not isinstance(val, bool) and key not in tokens:
                tokens[key] = int(val)
        for tkey in TOKEN_TOTAL_KEYS:
            val = src.get(tkey)
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                explicit_totals.append(int(val))
    fallback_total = next((t for t in explicit_totals if t is not None), None)
    dollars_raw = next(
        (
            src[k]
            for src in sources
            for k in ("dollars", "cost_usd", "total_cost_usd", "cost")
            if isinstance(src.get(k), (int, float)) and not isinstance(src.get(k), bool)
        ),
        None,
    )
    attempts_raw = next(
        (
            src[k]
            for src in sources
            for k in ("attempts", "runs", "n")
            if isinstance(src.get(k), (int, float)) and not isinstance(src.get(k), bool)
        ),
        None,
    )
    return {
        "supplied": True,
        "status": "supplied",
        "token_categories": tokens,
        "total_tokens": sum(tokens.values()) if tokens else fallback_total,
        "dollars": round(float(dollars_raw), 6) if dollars_raw is not None else None,
        "attempts": int(attempts_raw) if attempts_raw is not None else None,
    }


DRIVE_JSON_PATH_RE = re.compile(r"^/api/drives/[^/]+$")
PAGE_CONTENT_PATH_RE = re.compile(r"^/api/drives/[^/]+/pages/[^/]+/[0-9a-f]{64}$")


class TransferTracker:
    """Collect CDP Network transfer bytes and HTTP cache effects split across load phases."""

    def __init__(self) -> None:
        self.phase = "shell_load"
        self.requests: dict[str, dict[str, Any]] = {}

    def reset(self, *, phase: str = "drive_click") -> None:
        self.requests.clear()
        self.phase = phase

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
        drive_items = [r for r in click_items if DRIVE_JSON_PATH_RE.fullmatch(urlsplit(r["url"]).path)]
        page_items = [r for r in click_items if PAGE_CONTENT_PATH_RE.fullmatch(urlsplit(r["url"]).path)]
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
            "drive_json": self._agg(drive_items),
            "page_content": self._agg(page_items),
            "total_load": self._agg(all_items) | {"by_type": by_type},
        }


def summarize_samples(samples: list[dict[str, Any]], *, warm_goal_ms: float = WARM_GOAL_MS) -> dict[str, Any]:
    """Compute sample counts and medians per viewport/load vs the warm goal, with split drive/page transfer."""
    out: dict[str, Any] = {}
    for viewport in ("phone", "desktop"):
        vp_out: dict[str, Any] = {}
        for load in ("cold", "warm"):
            group = [s for s in samples if s["viewport"] == viewport and s["load"] == load]
            if not group:
                continue
            useful = [float(s["timing_ms"]["drive_click_to_useful_paint"]) for s in group]
            trial_ready = [
                float(s["timing_ms"]["drive_click_to_trial_ready"])
                for s in group
                if s["timing_ms"].get("drive_click_to_trial_ready") is not None
            ]
            kit = [
                float(s["timing_ms"]["drive_click_to_kit_ready"])
                for s in group
                if s["timing_ms"].get("drive_click_to_kit_ready") is not None
            ]
            click_bytes = [int(s["transfer"]["drive_click"]["wire_bytes"]) for s in group]
            drive_reqs = [int((s["transfer"].get("drive_json") or {}).get("requests", 0)) for s in group]
            drive_bytes = [int((s["transfer"].get("drive_json") or {}).get("wire_bytes", 0)) for s in group]
            page_reqs = [int((s["transfer"].get("page_content") or {}).get("requests", 0)) for s in group]
            page_bytes = [int((s["transfer"].get("page_content") or {}).get("wire_bytes", 0)) for s in group]
            total_bytes = [int(s["transfer"]["total_load"]["wire_bytes"]) for s in group]
            cached = [int(s["transfer"]["total_load"]["cached_requests"]) for s in group]
            trial_states = [s["trial"] for s in group if isinstance(s.get("trial"), dict)]
            row: dict[str, Any] = {
                "sample_count": len(group),
                "median_useful_paint_ms": round(float(statistics.median(useful)), 2),
                "median_trial_ready_ms": round(float(statistics.median(trial_ready)), 2) if trial_ready else None,
                "median_kit_ready_ms": round(float(statistics.median(kit)), 2) if kit else None,
                "median_drive_click_wire_bytes": round(float(statistics.median(click_bytes))),
                "median_drive_json_requests": round(float(statistics.median(drive_reqs)), 2),
                "median_drive_json_wire_bytes": round(float(statistics.median(drive_bytes))),
                "median_page_content_requests": round(float(statistics.median(page_reqs)), 2),
                "median_page_content_wire_bytes": round(float(statistics.median(page_bytes))),
                "median_total_wire_bytes": round(float(statistics.median(total_bytes))),
                "median_cached_requests": round(float(statistics.median(cached)), 2),
            }
            if trial_states:
                in_vp = sum(1 for t in trial_states if not t.get("below_fold"))
                below = sum(1 for t in trial_states if t.get("below_fold"))
                eager = sum(1 for t in trial_states if t.get("eager_without_scroll"))
                row |= {
                    "trial_in_first_viewport_count": in_vp,
                    "trial_below_fold_count": below,
                    "eager_without_scroll_count": eager,
                    "trial_placement": "in_first_viewport" if below == 0 else "below_fold" if in_vp == 0 else "mixed",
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


def _measure_host_frame_spacing(
    browser: Browser,
    *,
    viewport: dict[str, int],
    is_mobile: bool,
    frames: int = 10,
) -> dict[str, Any]:
    """Measure empty-page requestAnimationFrame spacing outside any timed drive click."""
    ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
    try:
        page = ctx.new_page()
        page.goto("about:blank")
        deltas = page.evaluate(
            """(n) => new Promise((resolve) => {
              const ts = [];
              const step = (t) => {
                ts.push(t);
                if (ts.length >= n + 1) {
                  const out = [];
                  for (let i = 1; i < ts.length; i += 1) {
                    out.push(Math.round((ts[i] - ts[i - 1]) * 100) / 100);
                  }
                  resolve(out);
                  return;
                }
                requestAnimationFrame(step);
              };
              requestAnimationFrame(step);
            })""",
            frames,
        )
        page.close()
    finally:
        ctx.close()
    vals = [float(d) for d in deltas]
    return {
        "sample_count": len(vals),
        "median_ms": round(float(statistics.median(vals)), 2) if vals else None,
        "min_ms": round(min(vals), 2) if vals else None,
        "max_ms": round(max(vals), 2) if vals else None,
        "deltas_ms": vals,
    }


def _measure_drive_click_on_page(
    page: Page,
    cd: ModuleType,
    tracker: TransferTracker,
    expected_title: str,
    *,
    viewport_label: str,
    viewport: dict[str, int],
    load: str,
    sample_index: int,
    shell_marks: dict[str, Any] | None,
    bad_requests: list[str],
    page_errors: list[str],
    target_drive_id: str = "applet-eval",
) -> dict[str, Any]:
    cd._open_switcher(page)
    opt = page.locator(f"#drive-switcher-menu .switcher-option[data-drive-id='{target_drive_id}']")
    opt.wait_for(state="visible", timeout=5000)

    tracker.phase = "drive_click"
    page.evaluate("(title) => window.__ccuEval.startClickWatch(title)", expected_title)
    opt.click()

    # Phase 1: wait ONLY for useful first painted viewport (never blocked on offscreen iframes, no auto-scroll).
    first_snap = page.wait_for_function(
        "() => (window.__ccuEval?.snapshot()?.firstViewportDone || window.__ccuEval?.snapshot()?.error) "
        "&& window.__ccuEval.snapshot()",
        polling="raf",
        timeout=15000,
    ).json_value()
    assert not first_snap.get("error"), f"First viewport open failed ({viewport_label}/{load}): {first_snap}"

    # Phase 2: prove eager page + trial start on decision open WITHOUT scrolling.
    assert page.evaluate("window.scrollY") == 0, "Expected unscrolled viewport before eager trial readiness"
    scrolled_for_trial = False
    trial_after_scroll_ms: float | None = None
    trial_snap = first_snap
    if not trial_snap.get("trialMeasured"):
        trial_snap = page.wait_for_function(
            "() => (window.__ccuEval?.snapshot()?.trialMeasured || window.__ccuEval?.snapshot()?.error) "
            "&& window.__ccuEval.snapshot()",
            polling="raf",
            timeout=15000,
        ).json_value()
    assert page.evaluate("window.scrollY") == 0, "Eager page + trial load must complete without scrolling"
    assert not trial_snap.get("error"), f"Trial readiness failed ({viewport_label}/{load}): {trial_snap}"
    assert not bad_requests and not page_errors, (
        f"Guards failed ({viewport_label}/{load}): {bad_requests}, {page_errors}"
    )

    frame_info = trial_snap.get("frameInfo") or {}
    first_vp = first_snap.get("firstViewport") or {}
    trial_vp = trial_snap.get("trialViewport") or {}
    assert trial_vp.get("ready"), f"Trial did not reach ready without scrolling ({viewport_label}/{load}): {trial_vp}"
    transfer = tracker.summarize()
    assert transfer["drive_json"]["requests"] >= 1, (
        f"Expected mutable drive GET on {viewport_label}/{load}: {transfer}"
    )
    if load == "cold":
        assert transfer["page_content"]["requests"] == 1 and transfer["page_content"]["wire_bytes"] > 0, (
            f"Expected 1 immutable page GET on cold open ({viewport_label}): {transfer}"
        )
    else:
        assert transfer["page_content"]["requests"] == 0 and transfer["page_content"]["wire_bytes"] == 0, (
            f"Expected 0 page network fetches on warm reopen ({viewport_label}): {transfer}"
        )

    marks = shell_marks or {}
    kit_raw = trial_snap.get("kitReadyMs")
    trial_raw = trial_snap.get("trialReadyMs")
    native_raw = first_snap.get("nativeControlMs")
    kit_ready_ms = round(float(kit_raw), 2) if kit_raw is not None else None
    trial_ready_ms = round(float(trial_raw), 2) if trial_raw is not None else None
    native_ms = round(float(native_raw), 2) if native_raw is not None else None

    below_fold = bool(trial_vp.get("belowFold", True))
    placement = str(trial_vp.get("placement") or "below_fold")
    content_in_first_vp = bool(trial_vp.get("usableContentInFirstViewport"))
    control_in_first_vp = bool(trial_vp.get("usableControlInFirstViewport"))
    heading_in_first_vp = bool(trial_vp.get("headingInFirstViewport"))
    iframe_in_first_vp = bool(trial_vp.get("iframeIntersectsFirstViewport"))
    trial_top_y = trial_vp.get("trialTopY")
    iframe_top_y = trial_vp.get("iframeTopY")
    first_vp_scroll_y = int(trial_vp.get("scrollY") or 0)

    trial_report = {
        "ready": bool(trial_vp.get("ready")),
        "eager_without_scroll": True,
        "usable_content_ready": bool(trial_vp.get("usableContentReady")),
        "usable_control_ready": bool(trial_vp.get("usableControlReady")),
        "placement": placement,
        "below_fold": below_fold,
        "scrolled_for_readiness": scrolled_for_trial,
        "heading_in_first_viewport": heading_in_first_vp,
        "iframe_intersects_first_viewport": iframe_in_first_vp,
        "usable_content_in_first_viewport": content_in_first_vp,
        "usable_control_in_first_viewport": control_in_first_vp,
        "trial_top_y": trial_top_y,
        "iframe_top_y": iframe_top_y,
        "viewport_height": viewport["height"],
        "first_viewport_scroll_y": first_vp_scroll_y,
    }
    return {
        "viewport": viewport_label,
        "width": viewport["width"],
        "height": viewport["height"],
        "load": load,
        "reopen_mode": "fresh_context" if load == "cold" else "same_tab_switch_away",
        "sample_index": sample_index,
        "entry": "drive_switcher_click",
        "right_question": bool(first_vp.get("rightQuestion")),
        "useful_first_viewport": bool(first_vp.get("rightQuestion") and first_vp.get("meaningfulInfo")),
        "first_viewport": {
            "right_question": bool(first_vp.get("rightQuestion")),
            "meaningful_info": bool(first_vp.get("meaningfulInfo")),
            "info_sources": list(first_vp.get("infoSources") or []),
            "info_text_chars": int(first_vp.get("infoTextChars") or 0),
            "scroll_y": int(first_vp.get("scrollY") or 0),
            "auto_scrolled": False,
        },
        "trial_ready": trial_report["ready"],
        "trial_below_fold": trial_report["below_fold"],
        "usable_trial_content_in_first_viewport": trial_report["usable_content_in_first_viewport"],
        "usable_trial_control_in_first_viewport": trial_report["usable_control_in_first_viewport"],
        "trial": trial_report,
        "native_control_ready": native_ms is not None,
        "native_control_in_first_viewport": bool(first_snap.get("nativeControlInFirstViewport")),
        "timing_ms": {
            "drive_click_to_question": round(float(first_snap["questionMs"]), 2),
            "drive_click_to_useful_paint": round(float(first_snap["usefulPaintMs"]), 2),
            "drive_click_to_trial_ready": trial_ready_ms,
            "drive_click_to_kit_ready": kit_ready_ms,
            "trial_ready_after_scroll": trial_after_scroll_ms,
            "drive_click_to_native_control": native_ms,
            "applet_internal_opened_ms": frame_info.get("openedMs"),
            "shell_nav_milestones": {
                f"{k}_ms": round(float(marks[k]), 2)
                for k in ("drive_name", "drive_content", "decision")
                if isinstance(marks.get(k), (int, float))
            },
        },
        "transfer": transfer,
    }


def _require_loopback_page(page: Page) -> str:
    parsed = urlsplit(str(getattr(page, "url", "") or ""))
    if parsed.scheme != "http" or parsed.hostname not in LOOPBACK_HOSTS:
        raise ValueError(f"Refusing non-loopback target: {parsed.scheme}://{parsed.hostname or ''}")
    return f"{parsed.scheme}://{parsed.netloc}"


def _box_in_viewport(box: dict[str, float] | None, viewport_height: int) -> bool:
    return box is not None and box["y"] >= 0 and box["y"] + box["height"] <= viewport_height


def _assert_retained_receipt_in_view(page: Page, viewport_height: int, title: str) -> str:
    retained_title = page.locator("#decision-content .decision-title:not(.approval-title)")
    assert retained_title.count() > 0 and retained_title.first.inner_text().strip() == title, (
        f"Expected answered card to stay in place with title {title!r}"
    )
    assert page.locator("#decision-content .options-section .option-btn").count() == 0, (
        "Answered card must replace option buttons with receipt"
    )
    receipt_box = page.locator("#decision-content .decision-receipt").bounding_box()
    assert _box_in_viewport(receipt_box, viewport_height), f"Retained card receipt out of view: {receipt_box}"
    return "retained_card"


def pick_native_decision(
    page: Page,
    *,
    option_id: str | None = None,
    timeout_ms: int = 5000,
    check_dashboard: ModuleType | None = None,
) -> dict[str, Any]:
    """Click one ID-bound native option on an isolated loopback page and verify option_id, request_id, and receipt."""
    _require_loopback_page(page)
    _ = check_dashboard
    title_el = page.locator("#decision-content .decision-title:not(.approval-title)")
    title_el.wait_for(state="visible", timeout=timeout_ms)
    title = title_el.inner_text().strip()

    if option_id is not None:
        assert isinstance(option_id, str) and option_id, "option_id must be a non-empty opaque option ID string"
        pick_btn = page.locator(f".options-section .option-btn[data-option-id={json.dumps(option_id)}]")
    else:
        rec = page.locator(".options-section .option-btn[data-recommended='true']:not([disabled])")
        pick_btn = rec.first if rec.count() > 0 else page.locator(".options-section .option-btn:not([disabled])").first
    pick_btn.wait_for(state="visible", timeout=timeout_ms)
    selected_option_id = pick_btn.get_attribute("data-option-id")
    assert isinstance(selected_option_id, str) and selected_option_id, (
        "Native option button missing opaque data-option-id attribute"
    )
    if option_id is not None:
        assert selected_option_id == option_id, (selected_option_id, option_id)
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

    receipt_el = page.locator("#decision-content .decision-receipt")
    receipt_el.wait_for(state="visible", timeout=timeout_ms)
    banner = page.locator("#status-banner[data-kind='saved']")
    banner.wait_for(state="visible", timeout=timeout_ms)
    pick_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    viewport = page.viewport_size
    next_state = (
        _assert_retained_receipt_in_view(page, int(viewport["height"]), title)
        if viewport and "height" in viewport
        else "retained_card"
    )

    request_id = req_body.get("request_id")
    assert isinstance(request_id, str) and request_id, f"Missing request_id in answer request: {req_body}"
    assert "choice" not in req_body, f"Answer POST must use option_id only, never choice label: {req_body}"
    assert req_body.get("option_id") == selected_option_id, (req_body.get("option_id"), selected_option_id)
    assert resp_body.get("saved") is True, resp_body
    assert resp_body.get("option_id") == selected_option_id, (resp_body.get("option_id"), selected_option_id)
    server_label = resp_body.get("label")
    assert isinstance(server_label, str) and server_label.strip(), f"Missing server-returned label: {resp_body}"
    receipt_num = resp_body.get("receipt")
    assert isinstance(receipt_num, int) and not isinstance(receipt_num, bool), resp_body
    receipt_text = receipt_el.inner_text().strip()
    receipt_matches_label = server_label in receipt_text
    receipt_matches_seq = f"receipt #{receipt_num}" in receipt_text
    assert receipt_matches_label and receipt_matches_seq, (receipt_text, server_label, receipt_num)
    undo_visible = page.locator("#decision-content .decision-receipt .decision-undo-btn").count() > 0
    banner_text = banner.inner_text().strip()
    matches_title = bool(title and title in banner_text)
    matches_label = server_label in banner_text
    matches_receipt = f"receipt #{receipt_num}" in banner_text
    assert matches_title and matches_label and matches_receipt, (banner_text, title, server_label, receipt_num)
    return {
        "verified": True,
        "drive": req_body.get("drive"),
        "decision_id": req_body.get("id"),
        "title": title,
        "revision": req_body.get("revision"),
        "option_id": selected_option_id,
        "label": server_label,
        "request_id": request_id,
        "receipt": receipt_num,
        "saved": True,
        "next_state": next_state,
        "card_retained": True,
        "undo_visible": undo_visible,
        "visible_receipt": receipt_text,
        "receipt_matches_label": receipt_matches_label,
        "receipt_matches_seq": receipt_matches_seq,
        "banner_visible": True,
        "banner_matches_title": matches_title,
        "banner_matches_label": matches_label,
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


_TRIAL_CTRL_SEL = (
    "button, [role='button'], [role='tab'], [role='radio'], [role='switch'], [role='checkbox'], "
    "input[type='checkbox'], input[type='radio'], summary"
)
_TRIAL_STATE_KEYS = (
    "aria_pressed",
    "aria_selected",
    "aria_checked",
    "aria_expanded",
    "data_state",
    "checked",
    "details_open",
)
_TRIAL_STATE_JS = """(body, arg) => {
  const sel = arg.sel, idx = arg.idx;
  const visible = (el) => {
    if (!el || !el.isConnected || el.disabled || !el.getClientRects().length) return false;
    const r = el.getBoundingClientRect(), s = getComputedStyle(el);
    return r.width > 0 && r.height > 0 && s.visibility !== "hidden" && s.display !== "none";
  };
  const stateOf = (el) => ({
    tag: el.tagName,
    text: (el.textContent || "").replace(/\\s+/g, " ").trim(),
    aria_pressed: el.getAttribute("aria-pressed"),
    aria_selected: el.getAttribute("aria-selected"),
    aria_checked: el.getAttribute("aria-checked"),
    aria_expanded: el.getAttribute("aria-expanded"),
    data_state: el.getAttribute("data-state"),
    checked: "checked" in el ? Boolean(el.checked) : null,
    details_open: el.tagName === "SUMMARY" ? Boolean(el.closest("details")?.open) : null,
  });
  const nodes = Array.from(document.querySelectorAll(sel));
  const controls = nodes.map(stateOf);
  const rank = (el) => {
    if (
      el.getAttribute("aria-pressed") === "false"
      || el.getAttribute("aria-selected") === "false"
      || el.getAttribute("aria-checked") === "false"
      || ((el.type === "checkbox" || el.type === "radio") && !el.checked)
    ) return 0;
    if (
      el.getAttribute("aria-pressed") === "true"
      || el.getAttribute("aria-selected") === "true"
      || el.getAttribute("aria-checked") === "true"
      || ((el.type === "checkbox" || el.type === "radio") && el.checked)
    ) return 2;
    return 1;
  };
  const candidates = nodes
    .map((el, i) => (visible(el) ? [rank(el), i] : null))
    .filter(Boolean)
    .sort((a, b) => a[0] - b[0] || a[1] - b[1])
    .map((pair) => pair[1]);
  const live = Array.from(document.querySelectorAll("[aria-live]"))
    .map((n) => (n.textContent || "").replace(/\\s+/g, " ").trim());
  return {
    candidates,
    target: typeof idx === "number" && idx >= 0 && idx < controls.length ? controls[idx] : null,
    controls,
    live,
  };
}"""


def _browser_build_info(browser: Browser, *, source: str, executable_path: str | None = None) -> dict[str, Any]:
    info: dict[str, Any] = {
        "source": source,
        "name": getattr(getattr(browser, "browser_type", None), "name", "chromium"),
        "version": getattr(browser, "version", None),
        "product": None,
        "revision": None,
        "user_agent": None,
        "executable_path": executable_path,
    }
    try:
        cdp = browser.new_browser_cdp_session()
        try:
            ver = cdp.send("Browser.getVersion") or {}
        finally:
            cdp.detach()
        if isinstance(ver, dict):
            info["product"] = ver.get("product")
            info["revision"] = ver.get("revision")
            info["user_agent"] = ver.get("userAgent")
    except Exception:
        pass
    return info


def _launch_chromium(playwright: Any) -> tuple[Browser, dict[str, Any]]:
    """Prefer Playwright bundled Chromium over PATH while keeping default browser isolation unchanged."""
    try:
        browser = playwright.chromium.launch(headless=True)
        return browser, _browser_build_info(browser, source="playwright_bundled")
    except Exception:
        exe = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
        if not exe:
            raise
        browser = playwright.chromium.launch(headless=True, executable_path=exe)
        return browser, _browser_build_info(browser, source="path_fallback", executable_path=exe)


def _verify_trial_and_native_receipt(
    page: Page,
    cd: ModuleType,
    store: object,
    decision: dict[str, Any],
    *,
    is_mobile: bool | None = None,
) -> dict[str, Any]:
    calls: list[dict[str, str]] = getattr(store, "calls")
    calls_before = len(calls)
    vp = page.viewport_size
    use_tap = is_mobile if is_mobile is not None else bool(vp and int(vp.get("width", 1024)) <= 640)
    interaction = "tap" if use_tap else "click"
    page.locator("iframe.pb-custom-frame").first.scroll_into_view_if_needed()
    frame = page.frame_locator("iframe.pb-custom-frame")
    frame_body = frame.locator("body")
    initial = frame_body.evaluate(_TRIAL_STATE_JS, {"sel": _TRIAL_CTRL_SEL, "idx": None})
    candidates: list[int] = list(initial.get("candidates") or [])
    assert candidates, "No visible enabled trial controls found in iframe.pb-custom-frame"

    controls_loc = frame.locator(_TRIAL_CTRL_SEL)
    trial_change: dict[str, Any] | None = None
    attempts: list[dict[str, Any]] = []
    for ctrl_idx in candidates[:3]:
        before = frame_body.evaluate(_TRIAL_STATE_JS, {"sel": _TRIAL_CTRL_SEL, "idx": ctrl_idx})
        ctrl = controls_loc.nth(ctrl_idx)
        ctrl.tap() if use_tap else ctrl.click()
        time.sleep(0.05)
        assert len(calls) == calls_before, f"Trial control must never submit an answer: {calls}"
        after = frame_body.evaluate(_TRIAL_STATE_JS, {"sel": _TRIAL_CTRL_SEL, "idx": ctrl_idx})
        target_before, target_after = before.get("target"), after.get("target")
        has_attr_state = isinstance(target_before, dict) and any(
            target_before.get(k) is not None for k in _TRIAL_STATE_KEYS
        )
        controls_changed = target_before != target_after or before.get("controls") != after.get("controls")
        live_changed = before.get("live") != after.get("live")
        changed = controls_changed if has_attr_state else (controls_changed or live_changed)
        attempt = {
            "index": ctrl_idx,
            "before": target_before,
            "after": target_after,
            "controls_changed": controls_changed,
            "live_changed": live_changed,
        }
        attempts.append(attempt)
        if changed:
            trial_change = attempt
            break
    assert trial_change is not None, (
        f"Trial {interaction} did not change control state after trying {len(attempts)} control(s): {attempts}"
    )
    trial_no_submit = len(calls) == calls_before

    target_opt = recommended_option(decision) or decision["options"][0]
    target_option_id = target_opt["id"]
    picked = pick_native_decision(page, option_id=target_option_id, check_dashboard=cd)
    assert len(calls) == calls_before + 1, f"Expected one native answer POST, got {calls}"
    call = calls[-1]
    assert (
        set(call.keys()) == cd.ANSWER_KEYS
        and call["drive"] == "applet-eval"
        and call["id"] == decision["id"]
        and call["option_id"] == target_option_id
        and "choice" not in call
        and call["request_id"] == picked["request_id"]
    ), call
    assert picked["receipt"] == int(getattr(store, "seq"))
    return picked | {
        "store_call_recorded": True,
        "trial_interaction": interaction,
        "trial_control_state_changed": True,
        "trial_control_before": trial_change["before"],
        "trial_control_after": trial_change["after"],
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

    store = cd.SyntheticStore()
    server = cd._make_server(store)
    origin = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    browser_build: dict[str, Any] = {}
    base_flows: dict[str, str] = {"reused_from": "scripts/check_dashboard.py"}
    frame_spacing: dict[str, dict[str, Any]] = {}
    samples: list[dict[str, Any]] = []
    receipt_checks: dict[str, dict[str, Any]] = {}

    try:
        with sync_playwright() as p:
            browser, browser_build = _launch_chromium(p)
            try:
                if args.skip_base_flows:
                    base_flows |= {"phone": "skipped", "desktop": "skipped"}
                else:
                    cd._run_phone_flow(browser, origin, store, None)
                    cd._run_desktop_flow(browser, origin, store, None)
                    base_flows |= {"phone": "passed", "desktop": "passed"}

                for label, viewport, is_mobile in VIEWPORTS:
                    frame_spacing[label] = _measure_host_frame_spacing(
                        browser, viewport=viewport, is_mobile=is_mobile
                    )
                    for idx in range(1, args.samples + 1):
                        store.reset()
                        with store.lock:
                            store.items = build_eval_drives(decision)
                        ctx = browser.new_context(viewport=viewport, is_mobile=is_mobile, has_touch=is_mobile)
                        try:
                            page = ctx.new_page()
                            bad_requests, page_errors = cd._attach_guards(page, origin)
                            tracker = TransferTracker()
                            cdp = ctx.new_cdp_session(page)
                            tracker.attach(cdp)
                            page.add_init_script(_shell_observer_script(cd))
                            page.add_init_script(EVAL_OBSERVER_JS)

                            page.goto(f"{origin}/", wait_until="commit")
                            shell_res = page.wait_for_function(
                                "() => window.__ccuTiming?.done() && "
                                "{ marks: window.__ccuTiming.marks, errors: window.__ccuTiming.errors }",
                                polling="raf",
                                timeout=15000,
                            ).json_value()
                            assert not shell_res.get("errors"), f"Shell timing errors ({label}/cold): {shell_res}"

                            cold = _measure_drive_click_on_page(
                                page,
                                cd,
                                tracker,
                                decision["title"],
                                viewport_label=label,
                                viewport=viewport,
                                load="cold",
                                sample_index=idx,
                                shell_marks=shell_res.get("marks") or {},
                                bad_requests=bad_requests,
                                page_errors=page_errors,
                            )
                            samples.append(cold)

                            # Switch away to launch in the same tab, reset scroll, then measure warm reopen.
                            page.evaluate("window.scrollTo(0, 0)")
                            tracker.reset(phase="switch_away")
                            cd._switch_drive(page, "launch")
                            page.locator(".decision-title", has_text="Confirm synthetic staging window?").wait_for(
                                state="visible", timeout=5000
                            )
                            page.evaluate("window.scrollTo(0, 0)")

                            tracker.reset(phase="drive_click")
                            warm = _measure_drive_click_on_page(
                                page,
                                cd,
                                tracker,
                                decision["title"],
                                viewport_label=label,
                                viewport=viewport,
                                load="warm",
                                sample_index=idx,
                                shell_marks=None,
                                bad_requests=bad_requests,
                                page_errors=page_errors,
                            )
                            samples.append(warm)

                            if idx == args.samples:
                                receipt_checks[label] = _verify_trial_and_native_receipt(
                                    page, cd, store, decision, is_mobile=is_mobile
                                )
                            page.close()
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
    rec_opt = recommended_option(decision)
    return {
        "command": f"uv run --with playwright python scripts/eval_dashboard.py --samples {args.samples}",
        "browser": browser_build,
        "fixture": {
            "source": "local_supplied" if (args.card or args.page) else "builtin_receipt_example",
            "title": decision["title"],
            "options_count": len(decision["options"]),
            "recommended": decision["recommended"],
            "recommended_option_id": rec_opt["id"] if rec_opt is not None else None,
            "has_custom_applet": True,
        },
        "observer_source": observer_src,
        "author_usage": author_usage,
        "host_frame_spacing_ms": frame_spacing,
        "base_flows": base_flows,
        "warm_goal_ms": args.warm_goal_ms,
        "samples": samples,
        "summary": summarize_samples(samples, warm_goal_ms=args.warm_goal_ms),
        "receipt_checks": receipt_checks,
        "asking_run_delivery": dict(UNVERIFIED_DELIVERY),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Evaluate dashboard drive-click applet open, transfer bytes, and ID-only receipt on phone/desktop."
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
