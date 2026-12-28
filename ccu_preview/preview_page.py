from __future__ import annotations
import html, json, re, sqlite3
from pathlib import Path
from typing import Any
from urllib.parse import quote

PAGE_ID_RE = re.compile(r"page-dec-[0-9]+")
REF = re.compile(r"\{([^{}|\s]+)\|([^{}]+)\}")
# A card keeps only ccu's own doc blocks and their fields; a page's blocks were checked against cc-ui's schema when saved
# and pass whole. Supplied code stays data, and the dashboard's policy refuses any remote asset a block names.
CARD_FIELDS = {
    "text": ("text",), "story": ("happened", "matters", "rulings"), "options": ("options", "recommended", "reason"),
    "table": ("title", "text", "columns", "rows"), "visual": ("visual", "source", "caption"), "status": ("state", "text"), "change": ("change",),
}
_TONES = frozenset(("plain", "info", "good", "warn", "bad"))
_CSS = (
    "*{box-sizing:border-box}body{font:16px/1.5 system-ui,-apple-system,sans-serif;max-width:46rem;margin:0 auto;padding:1rem;color:#111;background:#fafafa}h1{font-size:1.35rem;line-height:1.25;margin:0 0 .75rem;overflow-wrap:anywhere}h2,h3{font-size:1.05rem;margin:0 0 .5rem;overflow-wrap:anywhere}.summary{margin:0 0 1rem;color:#333;overflow-wrap:anywhere}.block,.card{background:#fff;border:1px solid #e2e5e9;border-radius:10px;padding:.9rem 1rem;margin:0 0 .9rem}.tone-info{border-left:4px solid #2563eb}.tone-good{border-left:4px solid #16a34a}.tone-warn{border-left:4px solid #d97706;background:#fffbeb}.tone-bad{border-left:4px solid #dc2626;background:#fef2f2}"
    ".glance{display:grid;grid-template-columns:auto 1fr;gap:.35rem .75rem;margin:0}.glance dt{font-weight:600;color:#4b5563}.glance dd{margin:0;overflow-wrap:anywhere}.table-wrap{overflow-x:auto;-webkit-overflow-scrolling:touch;margin-top:.5rem}table{width:100%;border-collapse:collapse;font-size:.92rem}th,td{text-align:left;padding:.45rem .6rem;border-bottom:1px solid #e5e7eb;vertical-align:top;overflow-wrap:anywhere}th{background:#f3f4f6;font-weight:600}.compare{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,15rem),1fr));gap:.75rem;margin-top:.5rem}"
    ".opt{border:1px solid #d1d5db;border-radius:8px;padding:.75rem;background:#fcfcfd}.opt.rec{border-color:#2563eb;background:#eff6ff}.badge{display:inline-block;font-size:.75rem;font-weight:600;padding:.1rem .45rem;border-radius:999px;background:#dbeafe;color:#1d4ed8;margin-left:.35rem}p{margin:0 0 .5rem;white-space:pre-wrap;overflow-wrap:anywhere}p:last-child,ul:last-child{margin-bottom:0}ul{margin:.35rem 0 0;padding-left:1.2rem}figcaption{color:#4b5563;font-size:.9rem;font-style:italic}pre{overflow-x:auto;background:#f3f4f6;padding:.6rem;border-radius:6px;font-size:.85rem;margin:.4rem 0 0}@media(max-width:480px){body{padding:.75rem}.glance{grid-template-columns:1fr}}"
)

def _unwrap(val: Any) -> Any:
    if isinstance(val, dict):
        if len(val) == 1:
            if isinstance(val.get("~t"), list): return [_unwrap(x) for x in val["~t"]]
            if isinstance(val.get("~s"), list): return [_unwrap(x) for x in val["~s"]]
            if isinstance(val.get("~d"), dict): return {k: _unwrap(x) for k, x in val["~d"].items()}
        return {k: _unwrap(x) for k, x in val.items()}
    return [_unwrap(x) for x in val] if isinstance(val, list) else val

def _esc(val: Any) -> str: return html.escape(REF.sub(r"\2", str(val)), quote=True)
def _txt(val: Any) -> str: return val.strip() if isinstance(val, str) and val.strip() else ""
def _seq(val: Any) -> list[Any]: return val if isinstance(val, list) else []
def _hdr(blk: dict[str, Any], default: str = "") -> str: return f"<h2>{_esc(t)}</h2>" if (t := _txt(blk.get("title")) or default) else ""
def _paras(val: Any) -> str: return "".join(f"<p>{_esc(p.strip())}</p>" for p in re.split(r"\n{2,}", s) if p.strip()) if (s := _txt(val)) else ""

def _card_block(blk: dict[str, Any], fields: tuple[str, ...]) -> dict[str, Any]:
    out = {k: blk[k] for k in ("kind", *fields) if k in blk}
    if "options" in out: out["options"] = [{k: o[k] for k in ("label", "detail", "cost") if k in o} for o in _seq(out["options"]) if isinstance(o, dict)]
    return out

def card_blocks(raw: Any) -> list[dict[str, Any]]:
    return [_card_block(b, f) for b in _seq(_unwrap(raw)) if isinstance(b, dict) and (f := CARD_FIELDS.get(b.get("kind")))]

def page_content(raw: Any) -> tuple[list[dict[str, Any]], str | None, dict[str, str] | None]:
    page = _unwrap(raw)
    if not isinstance(page, dict):
        return [], None, None
    head = page.get("head") if isinstance(page.get("head"), dict) else {}
    raw_glance = head.get("glance")
    glance = {k: v for k in ("status", "next") if isinstance(raw_glance, dict) and (v := _txt(raw_glance.get(k)))} or None
    return _seq(page.get("blocks")), _txt(head.get("summary")) or None, glance

def _cell(val: Any) -> str:
    raw = val.get("text") if isinstance(val, dict) else val
    return _esc("" if raw is None else raw)

def _render_table(blk: dict[str, Any]) -> str:
    cols = [c for c in _seq(blk.get("columns")) if isinstance(c, (str, int, float)) and not isinstance(c, bool)]
    rows_out = [
        "<tr>" + "".join(f"<td>{_cell(c)}</td>" for c in cells) + "</tr>"
        for row in _seq(blk.get("rows")) if (cells := _seq(row.get("cells")) if isinstance(row, dict) else _seq(row))
    ]
    if not cols and not rows_out: return ""
    thead = "<thead><tr>" + "".join(f"<th>{_esc(c)}</th>" for c in cols) + "</tr></thead>" if cols else ""
    tbody = "<tbody>" + "".join(rows_out) + "</tbody>" if rows_out else ""
    return f'<section class="block">{_hdr(blk)}{_paras(blk.get("text"))}<div class="table-wrap"><table>{thead}{tbody}</table></div></section>'

def _render_compare(blk: dict[str, Any]) -> str:
    rec_label, cards = _txt(blk.get("recommended")), []
    for opt in _seq(blk.get("options")):
        if not isinstance(opt, dict) or not (name := _txt(opt.get("title")) or _txt(opt.get("label"))): continue
        is_rec = (opt.get("recommended") is True) or (bool(rec_label) and name == rec_label)
        badge = '<span class="badge">Recommended</span>' if is_rec else ""
        inner = [f"<h3>{_esc(name)}{badge}</h3>"] + [_paras(opt.get(k)) for k in ("consequence", "detail", "cost")]
        pts = [f"<li>{_esc(p.strip())}</li>" for p in _seq(opt.get("points")) if _txt(p)]
        if pts: inner.append("<ul>" + "".join(pts) + "</ul>")
        if _txt(opt.get("code")): inner.append(f"<pre><code>{_esc(opt['code'])}</code></pre>")
        cls = "opt rec" if is_rec else "opt"
        cards.append(f'<article class="{cls}">{"".join(inner)}</article>')
    return f'<section class="block">{_hdr(blk)}{_paras(blk.get("text"))}{_paras(blk.get("reason"))}<div class="compare">{"".join(cards)}</div></section>' if cards else ""

def _render_block(blk: Any) -> str:
    if not isinstance(blk, dict): return ""
    kind = blk.get("kind")
    if kind in ("text", "callout", "risk"):
        tone = blk.get("tone") if blk.get("tone") in _TONES else ("warn" if kind == "risk" else "plain")
        body = _hdr(blk, "Risk" if kind == "risk" else "") + _paras(blk.get("text"))
        cls = "block" if kind == "text" else f"block {kind} tone-{tone}"
        return f'<section class="{cls}">{body}</section>' if body else ""
    if kind == "story":
        parts = [_hdr(blk), _paras(blk.get("text"))]
        parts += [f"<p><strong>{_esc(b['label'].strip())}:</strong> {_esc(b['text'].strip())}</p>" for b in _seq(blk.get("beats")) if isinstance(b, dict) and _txt(b.get("label")) and _txt(b.get("text"))]
        parts += [f"<p><strong>{lbl}:</strong> {_esc(blk[k].strip())}</p>" for k, lbl in (("happened", "What happened"), ("matters", "Why it matters")) if _txt(blk.get(k))]
        ruls = [f"<li>{_esc(r.strip())}</li>" for r in _seq(blk.get("rulings")) if _txt(r)]
        if ruls: parts.append("<ul>" + "".join(ruls) + "</ul>")
        return f'<section class="block">{"".join(parts)}</section>' if any(parts) else ""
    if kind == "table": return _render_table(blk)
    if kind in ("compare", "options"): return _render_compare(blk)
    if kind in ("diagram", "visual", "chart", "image", "video", "before_after"):
        cap = _txt(blk.get("caption")) or (_txt(blk.get("alt")) if kind == "image" else "")
        parts = [_hdr(blk), _paras(blk.get("text"))] + ([f"<figcaption>{_esc(cap)}</figcaption>"] if cap else [])
        return f'<figure class="block">{"".join(parts)}</figure>' if any(parts) else ""
    return ""

def render_page(data: dict[str, Any], page_id: str) -> str:
    title, head = _txt(data.get("title")) or page_id, data.get("head") if isinstance(data.get("head"), dict) else {}
    summary, glance = _txt(head.get("summary")) or _txt(data.get("summary")), head.get("glance") or data.get("glance")
    parts = [f"<h1>{_esc(title)}</h1>"] + ([f'<p class="summary">{_esc(summary)}</p>'] if summary else [])
    if isinstance(glance, dict):
        tone = glance.get("tone") if glance.get("tone") in _TONES else "plain"
        items = "".join(f"<dt>{lbl}</dt><dd>{_esc(glance[k].strip())}</dd>" for k, lbl in (("status", "Status"), ("changed", "Changed"), ("next", "Next"), ("why", "Why")) if _txt(glance.get(k)))
        if items: parts.append(f'<section class="card tone-{tone}"><dl class="glance">{items}</dl></section>')
    elif _txt(glance): parts.append(f'<section class="card"><p>{_esc(_txt(glance))}</p></section>')
    parts += [out for blk in _seq(data.get("blocks")) if (out := _render_block(blk))]
    return f'<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{_esc(title)}</title><style>{_CSS}</style></head><body><main>{"".join(parts)}</main></body></html>'

def read_page_html(log_path: str | Path, page_id: str) -> str | None:
    if not isinstance(page_id, str) or not PAGE_ID_RE.fullmatch(page_id): return None
    conn = None
    try:
        conn = sqlite3.connect(f"file:{quote(str(Path(log_path).resolve()), safe='/')}?mode=ro", uri=True, timeout=1.0)
        conn.execute("PRAGMA query_only = ON")
        row = conn.execute("SELECT data FROM subjects WHERE id = ? AND kind = 'Page'", (page_id,)).fetchone()
    except (sqlite3.Error, OSError): return None
    finally:
        if conn is not None: conn.close()
    if row is None or not isinstance(row[0], str): return None
    try: data = _unwrap(json.loads(row[0]))
    except (json.JSONDecodeError, TypeError, ValueError): return None
    return render_page(data, page_id) if isinstance(data, dict) else None
