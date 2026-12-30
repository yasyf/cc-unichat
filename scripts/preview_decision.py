#!/usr/bin/env python3
"""Build a self-contained offline preview.html from local card.json/page.json and the built dashboard.

Inlines the actual bundled dashboard app.js and styles.css and supplies draft data to DashboardApp
via a small inline fetch stub (or StandalonePageApp for --page only), with invented surroundings,
in-memory preview answers, and strict offline CSP (zero external requests or real answers).

Usage:
  python3 scripts/preview_decision.py --card <dir>/card.json --page <dir>/page.json --out <dir>/preview.html
  python3 scripts/preview_decision.py --page <dir>/page.json --out <dir>/preview.html
"""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DIST_DASHBOARD_DIR = ROOT / "dashboard" / "dist"
PACKAGED_DASHBOARD_DIR = ROOT / "cc_unichat" / "dashboard"
REF_RE = re.compile(r"\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}")
OFFLINE_CSP = (
    "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
    "img-src data:; frame-src 'self' about:; base-uri 'none'; form-action 'none'"
)
PREVIEW_FETCH_STUB = r"""(() => {
  const state = __DATA__;
  let seq = 0;
  const saved = new Map();
  const json = (status, body) =>
    Promise.resolve(new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } }));
  const nowSec = () => Math.floor(Date.now() / 1000);
  const parseBody = (init) => {
    try { return typeof init?.body === "string" ? JSON.parse(init.body) : {}; } catch { return {}; }
  };
  const summaries = () => state.order.map((id) => {
    const d = state.drives[id];
    return { id: d.id, name: d.name, state: d.state, active: d.active, waiting: d.decisions.length };
  });
  globalThis.EventSource = undefined;
  globalThis.fetch = (input, init = {}) => {
    const raw = typeof input === "string" ? input : input instanceof URL ? input.href : String(input?.url ?? "");
    let u;
    try { u = new URL(raw, "http://preview.invalid"); } catch { return json(400, { error: "Invalid URL in offline preview." }); }
    if (u.origin !== "http://preview.invalid") return json(403, { error: "Offline preview blocks external requests." });
    const method = String(init.method || "GET").toUpperCase();
    const path = u.pathname;
    if (method === "GET" && path === "/api/drives") return json(200, { drives: summaries() });
    const dm = /^\/api\/drives\/([^/]+)(?:\/(spend|history|runs))?$/.exec(path);
    if (method === "GET" && dm) {
      let id;
      try { id = decodeURIComponent(dm[1]); } catch { return json(400, { error: "Invalid drive id." }); }
      const d = state.drives[id];
      if (!d) return json(404, { error: "Drive not found." });
      if (dm[2] === "spend") return json(200, { usd: 0, window: "today", all_time_usd: 0 });
      if (dm[2] === "history") return json(200, { history: [], more: null });
      if (dm[2] === "runs") return json(200, { runs: [], next_before: null });
      return json(200, { ...d, waiting: d.decisions.length, counts: { ...(d.counts || {}), review: d.decisions.length }, server_now: nowSec() });
    }
    if (method === "POST" && path === "/api/answers") {
      const b = parseBody(init), d = state.drives[b.drive];
      const idx = d ? d.decisions.findIndex((x) => x.id === b.id) : -1;
      const dec = idx >= 0 ? d.decisions[idx] : null;
      const opt = dec?.options?.find((o) => o.id === b.option_id);
      if (!dec || !opt) return json(404, { error: "Decision or option not found in preview." });
      const receipt = ++seq;
      const label = `${opt.label} (preview only — not sent)`;
      d.decisions.splice(idx, 1);
      d.past_decisions.unshift({ id: dec.id, title: dec.title, answer: label, answer_seq: receipt, undo_until: nowSec() + 3600, delivered_at: null });
      saved.set(`${b.drive}\0${dec.id}`, { dec, idx });
      return json(200, { saved: true, private: true, receipt, option_id: opt.id, label });
    }
    if (method === "POST" && path === "/act") {
      const b = parseBody(init), d = state.drives[b.drive];
      if (d && typeof b.action === "string" && b.action.startsWith("undo:")) {
        const decId = b.action.slice(5), entry = saved.get(`${b.drive}\0${decId}`);
        if (!entry) return json(409, { error: "Nothing to undo in preview." });
        saved.delete(`${b.drive}\0${decId}`);
        d.past_decisions = d.past_decisions.filter((p) => p.id !== decId);
        d.decisions.splice(Math.min(entry.idx, d.decisions.length), 0, entry.dec);
        return json(200, { seq: ++seq });
      }
      return json(400, { error: "Preview only — live actions are disabled." });
    }
    return json(404, { error: "Unavailable in offline preview." });
  };
})();"""


def _opaque_option_id(decision_id: str, label: str, used: set[str]) -> str:
    base = f"opt-{hashlib.sha256(f'{decision_id}:{label}'.encode()).hexdigest()[:10]}"
    candidate, n = base, 2
    while candidate in used:
        candidate = f"{base}-{n}"
        n += 1
    used.add(candidate)
    return candidate


def _safe_embed_json(payload: Any) -> str:
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    return (
        raw.replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _safe_inline_script(source: str) -> str:
    return re.sub(r"<!--", r"<\\!--", re.sub(r"</(script)", r"<\/\1", source, flags=re.I))


def _safe_inline_style(source: str) -> str:
    return re.sub(r"</(style)", r"<\/\1", source, flags=re.I)


def resolve_dashboard_dir(dashboard_dir: Path | None = None) -> Path:
    if dashboard_dir is not None:
        return dashboard_dir
    for candidate in (DIST_DASHBOARD_DIR, PACKAGED_DASHBOARD_DIR):
        if (candidate / "app.js").is_file() and (candidate / "styles.css").is_file():
            return candidate
    raise FileNotFoundError("Built dashboard assets (app.js, styles.css) not found; run `bun run build` in dashboard/.")


def build_preview_decision(
    card: dict[str, Any], page: dict[str, Any], *, decision_id: str = "dec-preview"
) -> dict[str, Any]:
    card_blocks = list(card.get("blocks") or [])
    page_blocks = list(page.get("blocks") or [])
    opt_block = next((b for b in card_blocks if isinstance(b, dict) and b.get("kind") == "options"), {})
    options: list[dict[str, str]] = []
    used_ids: set[str] = set()
    for raw_opt in opt_block.get("options") or []:
        if isinstance(raw_opt, dict):
            label = raw_opt.get("label")
            if not isinstance(label, str) or not label.strip():
                continue
            raw_id = raw_opt.get("id")
            opt_id = raw_id if isinstance(raw_id, str) and raw_id and raw_id not in used_ids else _opaque_option_id(decision_id, label, used_ids)
            used_ids.add(opt_id)
            options.append({"id": opt_id, "label": label})
        elif isinstance(raw_opt, str) and raw_opt.strip():
            options.append({"id": _opaque_option_id(decision_id, raw_opt, used_ids), "label": raw_opt})
    if not options:
        raise ValueError("card.json must define at least one option label in its options block")
    rec_raw = opt_block.get("recommended") if isinstance(opt_block.get("recommended"), str) else None
    rec_opt = next((o for o in options if rec_raw in (o["label"], o["id"])), None) if rec_raw else None
    reason = opt_block.get("reason") if isinstance(opt_block.get("reason"), str) else ""
    title = str(page.get("title") or card.get("title") or "Sample decision")
    return {
        "id": decision_id,
        "title": title,
        "story": page.get("summary") if isinstance(page.get("summary"), str) else None,
        "glance": page.get("glance") if isinstance(page.get("glance"), dict) else None,
        "reason": reason,
        "consequences": {},
        "page_url": None,
        "links": {},
        "since": 1700001000,
        "options": options,
        "recommended": rec_opt["label"] if rec_opt is not None else None,
        "blocking": 1,
        "blockers": [{"id": "preview-blocker-1", "title": "Continue sample rollout"}],
        "revision": "rev-preview-1",
        "card_blocks": card_blocks,
        "page_blocks": page_blocks,
    }


def build_preview_payload(
    card: dict[str, Any] | None, page: dict[str, Any], *, drive_name: str = "Sample review"
) -> tuple[str, dict[str, Any], str]:
    if card is None:
        title = str(page.get("title") or "Sample page")
        standalone = {
            "id": "page-preview",
            "title": title,
            "story": page.get("summary") if isinstance(page.get("summary"), str) else None,
            "glance": page.get("glance") if isinstance(page.get("glance"), dict) else None,
            "page_blocks": list(page.get("blocks") or []),
            "links": {},
        }
        return "standalone", standalone, title
    decision = build_preview_decision(card, page)
    drive = {
        "id": "preview-drive",
        "name": drive_name,
        "state": "waiting",
        "active": True,
        "waiting": 1,
        "position": 1,
        "progress": {"proven": 2, "remaining": 1},
        "counts": {"review": 1, "done": 2},
        "running": [],
        "spend": None,
        "decisions": [decision],
        "past_decisions": [],
        "questions": [],
    }
    archive = {
        "id": "preview-archive",
        "name": "Synthetic archive",
        "state": "idle",
        "active": False,
        "waiting": 0,
        "position": 1,
        "progress": {"proven": 1, "remaining": 0},
        "counts": {"review": 0, "done": 1},
        "running": [],
        "spend": None,
        "decisions": [],
        "past_decisions": [],
        "questions": [],
    }
    return "dashboard", {"drives": {"preview-drive": drive, "preview-archive": archive}, "order": ["preview-drive", "preview-archive"]}, str(decision["title"])


def render_preview_html(
    card: dict[str, Any] | None,
    page: dict[str, Any],
    *,
    dashboard_dir: Path | None = None,
    drive_name: str = "Sample review",
) -> str:
    dash = resolve_dashboard_dir(dashboard_dir)
    css = _safe_inline_style((dash / "styles.css").read_text("utf-8"))
    js = _safe_inline_script((dash / "app.js").read_text("utf-8"))
    mode, payload, raw_title = build_preview_payload(card, page, drive_name=drive_name)
    title = html.escape(REF_RE.sub(r"\2", raw_title).strip() or "Decision preview", quote=True)
    if mode == "standalone":
        bootstrap = f'    <script type="application/json" id="ccu-page">{_safe_embed_json(payload)}</script>'
    else:
        stub = PREVIEW_FETCH_STUB.replace("__DATA__", _safe_embed_json(payload))
        bootstrap = f"    <script>{stub}</script>"
    return (
        "<!doctype html>\n"
        '<html lang="en">\n'
        "  <head>\n"
        '    <meta charset="utf-8" />\n'
        '    <meta name="viewport" content="width=device-width, initial-scale=1" />\n'
        f'    <meta http-equiv="Content-Security-Policy" content="{OFFLINE_CSP}" />\n'
        '    <meta name="referrer" content="no-referrer" />\n'
        f"    <title>{title}</title>\n"
        f"    <style>{css}</style>\n"
        "  </head>\n"
        "  <body>\n"
        '    <div id="root"></div>\n'
        f"{bootstrap}\n"
        f'    <script type="module">{js}</script>\n'
        "  </body>\n"
        "</html>\n"
    )


def _load_json_obj(path: Path, label: str) -> dict[str, Any]:
    data = json.loads(path.read_text("utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{label} must be a JSON object: {path}")
    return data


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--card", type=Path, help="Path to local card.json (omit for standalone page preview)")
    parser.add_argument("--page", type=Path, required=True, help="Path to local page.json")
    parser.add_argument("--out", type=Path, help="Output preview.html path (default: <page dir>/preview.html; '-' for stdout)")
    parser.add_argument("--dashboard-dir", type=Path, help="Built dashboard dir with app.js and styles.css")
    parser.add_argument("--drive-name", default="Sample review", help="Invented drive name for preview chrome")
    args = parser.parse_args(argv)
    card = _load_json_obj(args.card, "card.json") if args.card is not None else None
    page = _load_json_obj(args.page, "page.json")
    rendered = render_preview_html(card, page, dashboard_dir=args.dashboard_dir, drive_name=args.drive_name)
    out = args.out if args.out is not None else args.page.resolve().parent / "preview.html"
    if str(out) == "-":
        sys.stdout.write(rendered)
    else:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(rendered, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
