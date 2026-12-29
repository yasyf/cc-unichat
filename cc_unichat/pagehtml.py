from __future__ import annotations

import html
import json
import math
import re
from collections.abc import Callable, Mapping, Sequence
from html.parser import HTMLParser
from typing import Any
from urllib.parse import quote, urlsplit

from .doc import REF
from .run import SECRET

_CTRL_BAD = re.compile(r"[\x00-\x1f\x7f\s\\\"'<>]")
_REL_PATH = re.compile(r"^/[A-Za-z0-9][A-Za-z0-9._~/%-]*$")
_INLINE_RE = re.compile(r"`([^`\n]+)`|\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}|\[([^\]\r\n]+)\]\(([^\s)\r\n]+)\)")
_EMPH_RE = re.compile(r"\*\*([^*\n]+)\*\*|~~([^~\n]+)~~|(?:(?<=^)|(?<=[\s(]))\*([^*\n]+)\*(?=[\s).,;:!?]|$)")
_NON_FLOW = re.compile(
    r"^(?:sequenceDiagram|stateDiagram(?:-v2)?|classDiagram|erDiagram|gantt|pie|journey|gitGraph|mindmap|timeline|quadrantChart|requirementDiagram|C4\w+|sankey-beta|xychart-beta|block-beta|packet-beta)\b",
    re.I,
)
_FLOW_DIR_SKIP = re.compile(r"^(?:flowchart|graph|direction|style|classDef|class|linkStyle|click|accTitle|accDescr)\b", re.I)
_FLOW_SHAPES: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ("(((", (")))",), "pill"), ("((", ("))",), "pill"), ("([", ("])",), "pill"), ("[[", ("]]",), "box"),
    ("[(", (")]",), "cylinder"), ("{{", ("}}",), "box"), ("[/", ("/]", "\\]"), "box"), ("[\\", ("\\]", "/]"), "box"),
    ("[", ("]",), "box"), ("(", (")",), "box"), ("{", ("}",), "diamond"), (">", ("]",), "box"),
)
_PALETTE = ("#266b5c", "#2a78d6", "#eb6834", "#d99200", "#6250d6", "#d94645", "#1baf7a", "#c85b8e")
_TONES = frozenset(("plain", "info", "good", "warn", "bad"))
_CHANGE_SECS = (
    ("summary", "Summary"), ("refresher", "Refresher"), ("stored_data", "Stored data"),
    ("surprise", "Biggest surprise"), ("hate_most", "What you'll hate most"),
    ("show_me", "Show me"), ("plan", "Against the plan"), ("port", "Port"),
)

_CSS = (
    "*{box-sizing:border-box}"
    "body{margin:0;font:15px/1.6 system-ui,-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;color:#111827;background:#f8fafc;overflow-wrap:anywhere}"
    "main{max-width:52rem;margin:0 auto;padding:1.25rem 1rem 3rem;background:#fff;min-height:100vh}"
    "@media(min-width:640px){main{margin:1.5rem auto;padding:2rem 2.25rem 3rem;border:1px solid #e2e8f0;border-radius:12px;min-height:auto}}"
    "h1{margin:0 0 .75rem;font-size:1.5rem;line-height:1.25;letter-spacing:-.01em}"
    "h2{margin:1.5rem 0 .5rem;font-size:1.125rem;line-height:1.3}"
    "h3{margin:1rem 0 .4rem;font-size:1rem;line-height:1.35}"
    "h4,h5,h6{margin:.8rem 0 .35rem;font-size:.925rem;line-height:1.35}"
    "p{margin:.5rem 0}ul,ol{margin:.5rem 0;padding-left:1.35rem}li{margin:.25rem 0}"
    "a{color:#1d4ed8;text-decoration:underline;text-underline-offset:2px}a:hover{opacity:.8}"
    "code{font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace;background:#f1f5f9;padding:.1rem .3rem;border-radius:4px}"
    "pre{margin:.5rem 0;max-width:100%;overflow-x:auto;padding:.75rem .9rem;border-radius:8px;background:#f1f5f9;border:1px solid #e2e8f0}"
    "pre code{background:none;padding:0;white-space:pre}"
    "blockquote{margin:.5rem 0;padding:.2rem 0 .2rem .85rem;border-left:3px solid #cbd5e1;color:#334155}"
    "hr{border:0;border-top:1px solid #e2e8f0;margin:1rem 0}"
    "figure{margin:.75rem 0;max-width:100%}figcaption{margin-top:.4rem;font-size:.85rem;color:#475569}"
    ".eyebrow{display:inline-block;font-size:.72rem;font-weight:700;letter-spacing:.05em;text-transform:uppercase;color:#475569;margin-right:.4rem}"
    ".muted{font-size:.85rem;color:#475569}.block{margin:1rem 0;min-width:0}"
    ".badge{display:inline-block;padding:.1rem .5rem;border-radius:999px;font-size:.75rem;font-weight:600;border:1px solid #cbd5e1;background:#f1f5f9;color:#1e293b;vertical-align:middle}"
    ".badge[data-tone=info],.badge.rec{border-color:#93c5fd;background:#eff6ff;color:#1e3a8a}"
    ".badge[data-tone=good]{border-color:#86efac;background:#f0fdf4;color:#14532d}"
    ".badge[data-tone=warn]{border-color:#fcd34d;background:#fffbeb;color:#78350f}"
    ".badge[data-tone=bad]{border-color:#fca5a5;background:#fef2f2;color:#7f1d1d}"
    ".card,.glance,.callout,.risk,.custom-static{border:1px solid #e2e8f0;border-radius:8px;padding:.75rem .9rem;background:#f8fafc;margin:.65rem 0;min-width:0}"
    ".glance{display:grid;grid-template-columns:repeat(auto-fit,minmax(12rem,1fr));gap:.5rem .9rem}"
    "[data-tone=info].glance,[data-tone=info].callout,.rec-box{border-color:#93c5fd;background:#eff6ff;color:#1e3a8a}"
    "[data-tone=good].glance,[data-tone=good].callout{border-color:#86efac;background:#f0fdf4;color:#14532d}"
    "[data-tone=warn].glance,[data-tone=warn].callout,[data-tone=warn].risk{border-color:#fcd34d;background:#fffbeb;color:#78350f}"
    "[data-tone=bad].glance,[data-tone=bad].callout,[data-tone=bad].risk{border-color:#fca5a5;background:#fef2f2;color:#7f1d1d}"
    ".grid2{display:grid;grid-template-columns:1fr;gap:.75rem;margin:.5rem 0}"
    "@media(min-width:640px){.grid2{grid-template-columns:repeat(2,minmax(0,1fr))}}"
    ".grid2 .card{margin:0}.card-head{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:.4rem;margin-bottom:.35rem}"
    ".options-list,.status-list,.links-list,.check-list{list-style:none;padding:0;margin:.5rem 0;display:flex;flex-direction:column;gap:.5rem}"
    ".check-list{flex-direction:row;flex-wrap:wrap;gap:.4rem}.check-item{border:1px solid #e2e8f0;border-radius:6px;padding:.2rem .5rem;background:#fff;font-size:.82rem}"
    ".option-card{border:1px solid #e2e8f0;border-radius:8px;padding:.65rem .85rem;background:#f8fafc}"
    ".option-card[data-recommended=true]{border-color:#93c5fd;background:#eff6ff}"
    ".pt-plus::marker{color:#15803d}.pt-minus::marker{color:#b91c1c}"
    "details.fold{border:1px solid #cbd5e1;border-radius:8px;margin:.85rem 0;background:#f8fafc;overflow:hidden}"
    "details.fold>summary{cursor:pointer;padding:.65rem .9rem;font-weight:600;list-style:none;display:flex;justify-content:space-between;align-items:center;gap:.5rem}"
    "details.fold>summary::-webkit-details-marker{display:none}"
    "details.fold>summary::after{content:'Hide';font-size:.75rem;color:#1d4ed8;font-weight:600;flex-shrink:0}"
    "details.fold:not([open])>summary::after{content:'Show'}"
    ".fold-body{padding:.75rem .9rem;border-top:1px solid #e2e8f0;background:#fff}"
    ".table-wrap{max-width:100%;overflow-x:auto;border:1px solid #e2e8f0;border-radius:8px;margin:.5rem 0;background:#fff}"
    "table{width:100%;border-collapse:collapse;font-size:.88rem;text-align:left;font-variant-numeric:tabular-nums}"
    "caption{padding:.5rem .75rem;font-size:.82rem;color:#475569;text-align:left;border-bottom:1px solid #e2e8f0;background:#f8fafc}"
    "th,td{padding:.5rem .7rem;border-bottom:1px solid #e2e8f0;vertical-align:top}th{background:#f8fafc;font-weight:600}"
    "tr:last-child td{border-bottom:0}td[data-tone=good],tr[data-tone=good] td{color:#15803d}"
    "td[data-tone=warn],tr[data-tone=warn] td{color:#92400e}td[data-tone=bad],tr[data-tone=bad] td{color:#b91c1c}"
    "@media(max-width:639px){.table-wrap{border:0;background:transparent}table,caption,tbody,tr,td{display:block;width:100%}"
    "caption{border:1px solid #e2e8f0;border-radius:8px;margin-bottom:.5rem}"
    "thead{position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0,0,0,0)}"
    "tbody tr{border:1px solid #e2e8f0;border-radius:8px;padding:.55rem .7rem;margin-bottom:.55rem;background:#f8fafc}"
    "tbody td{padding:.25rem 0;border:0}tbody td+td{border-top:1px solid #e2e8f0;margin-top:.3rem;padding-top:.35rem}"
    "tbody td[data-label]::before{content:attr(data-label);display:block;font-size:.72rem;font-weight:600;color:#475569}}"
    ".diagram-stage{max-width:100%;overflow-x:auto;border:1px solid #e2e8f0;border-radius:8px;background:#fff;padding:.4rem}"
    ".diagram-stage svg{display:block;max-width:none;margin:0 auto}"
    ".chart-svg{display:block;width:100%;max-width:100%;height:auto;border:1px solid #e2e8f0;border-radius:8px;background:#fff}"
    ".code-head{display:flex;justify-content:flex-end;margin-bottom:-.35rem}.arch-dl{display:grid;gap:.35rem;margin:.5rem 0;font-size:.88rem}"
    ".arch-dl dt{font-weight:600}.arch-dl dd{margin:0 0 .35rem .85rem;color:#334155}"
    ".story-beat+.story-beat{border-top:1px solid #e2e8f0;padding-top:.45rem;margin-top:.45rem}"
    ".media-card{border:1px dashed #cbd5e1;border-radius:8px;padding:.7rem .9rem;background:#f8fafc}"
    ".tab-section{border-left:3px solid #cbd5e1;padding-left:.85rem;margin:.75rem 0}"
)


def _redact(val: Any) -> str:
    return SECRET.sub(r"\1…", str(val))


def _esc(val: Any) -> str:
    return html.escape(_redact(val), quote=True)


def _text_of(val: Any) -> str:
    return val.strip() if isinstance(val, str) and val.strip() else ""


def _num(val: Any) -> float:
    try:
        v = float(val) if val is not None and not isinstance(val, bool) else 0.0
    except (TypeError, ValueError):
        return 0.0
    return v if math.isfinite(v) else 0.0


def _tone(val: Any, default: str = "plain") -> str:
    s = str(val or "").strip().lower()
    if s in _TONES:
        return s
    if s in ("done", "merged", "live", "passed", "pass", "ok", "success", "green", "skipped", "neutral"):
        return "good"
    if s in ("failed", "fail", "blocked", "error", "red", "cancelled", "canceled", "timed_out"):
        return "bad"
    if s in ("held", "waiting", "ask", "pending", "queued", "in_progress"):
        return "warn"
    return "info" if s in ("working", "running", "planned", "todo") else default


def _safe_href(raw: Any, *, drive_id: str | None = None, allow_relative: bool = False) -> str | None:
    if not isinstance(raw, str):
        return None
    t = _redact(raw.strip())
    if not t or _CTRL_BAD.search(t) or t.startswith("//"):
        return None
    if t.startswith("https://"):
        u = urlsplit(t)
        return t if u.scheme == "https" and u.hostname and u.username is None and u.password is None else None
    if allow_relative and _REL_PATH.fullmatch(t) and ".." not in t.split("/"):
        if t.startswith("/api/pages/") and drive_id and "?" not in t:
            return f"{t}?drive={quote(drive_id, safe='')}"
        return t
    return None


def _anchor(href: str, label: str) -> str:
    ext = ' target="_blank" rel="noopener noreferrer"' if href.startswith("https://") else ""
    return f'<a href="{html.escape(href, quote=True)}"{ext}>{_esc(label)}</a>'


def _emph(raw: str) -> str:
    red = _redact(raw)
    out: list[str] = []
    pos = 0
    for m in _EMPH_RE.finditer(red):
        if m.start() > pos:
            out.append(html.escape(red[pos : m.start()], quote=True))
        if m[1] is not None:
            out.append(f"<strong>{html.escape(m[1], quote=True)}</strong>")
        elif m[2] is not None:
            out.append(f"<s>{html.escape(m[2], quote=True)}</s>")
        else:
            out.append(f"<em>{html.escape(m[3], quote=True)}</em>")
        pos = m.end()
    if pos < len(red):
        out.append(html.escape(red[pos:], quote=True))
    return "".join(out)


def _inline(text: Any, links: Mapping[str, str | None] | None, drive_id: str | None) -> str:
    s = str(text or "")
    if not s:
        return ""
    out: list[str] = []
    pos = 0
    for m in _INLINE_RE.finditer(s):
        if m.start() > pos:
            out.append(_emph(s[pos : m.start()]))
        if m[1] is not None:
            out.append(f"<code>{_esc(m[1])}</code>")
        elif m[2] is not None and m[3] is not None:
            target, label = m[2], m[3].strip()
            if not label:
                out.append(_esc(m[0]))
            else:
                raw_href = links.get(target) if links is not None else None
                href = _safe_href(raw_href, drive_id=drive_id, allow_relative=True)
                out.append(_anchor(href, label) if href else _esc(label))
        elif m[4] is not None and m[5] is not None:
            label, raw_url = m[4].strip(), m[5]
            href = _safe_href(raw_url, drive_id=drive_id, allow_relative=False)
            out.append(_anchor(href, label) if href and label else _esc(m[0]))
        pos = m.end()
    if pos < len(s):
        out.append(_emph(s[pos:]))
    return "".join(out)


def _inline_ml(text: Any, links: Mapping[str, str | None] | None, drive_id: str | None) -> str:
    lines = str(text or "").replace("\r", "").split("\n")
    return "<br>".join(_inline(line, links, drive_id) for line in lines)


def _code_box(source: Any, language: str = "") -> str:
    clean = str(source or "").rstrip("\n")
    lang = language.strip()
    head = f'<div class="code-head"><span class="badge">{_esc(lang)}</span></div>' if lang else ""
    return f"{head}<pre><code>{_esc(clean)}</code></pre>"


def _figure(body: str, caption: Any, links: Mapping[str, str | None] | None, drive_id: str | None) -> str:
    cap = _text_of(caption)
    return f"<figure>{body}<figcaption>{_inline(cap, links, drive_id)}</figcaption></figure>" if cap else body


def _table(
    columns: Any,
    rows: Any,
    *,
    links: Mapping[str, str | None] | None,
    drive_id: str | None,
    caption: Any = None,
) -> str:
    cols = [str(c) if c is not None else "" for c in columns] if isinstance(columns, list | tuple) else []
    norm: list[tuple[list[tuple[str, str | None]], str | None]] = []
    for row in rows if isinstance(rows, list | tuple) else ():
        is_m = isinstance(row, Mapping)
        cells = row.get("cells") if is_m else row
        if not isinstance(cells, list | tuple):
            continue
        rtone = _tone(row.get("tone")) if is_m and row.get("tone") in _TONES else None
        mapped = [
            (str(c.get("text", "")), _tone(c.get("tone")) if c.get("tone") in _TONES else None)
            if isinstance(c, Mapping)
            else ("" if c is None else str(c), None)
            for c in cells
        ]
        if any(t.strip() for t, _ in mapped):
            norm.append((mapped, rtone))
    if not norm:
        return ""
    ncol = max(len(cols), *(len(r) for r, _ in norm))
    has_cols = any(c.strip() for c in cols)
    parts = ['<div class="table-wrap"><table>']
    if cap := _text_of(caption):
        parts.append(f"<caption>{_inline(cap, links, drive_id)}</caption>")
    if has_cols:
        ths = "".join(f'<th scope="col">{_inline(cols[i] if i < len(cols) else "", links, drive_id)}</th>' for i in range(ncol))
        parts.append(f"<thead><tr>{ths}</tr></thead>")
    body_rows: list[str] = []
    for cells, rtone in norm:
        tds: list[str] = []
        for i in range(ncol):
            txt, ctone = cells[i] if i < len(cells) else ("", None)
            ta = f' data-tone="{ctone}"' if ctone else ""
            la = f' data-label="{_esc(cols[i].strip())}"' if has_cols and i < len(cols) and cols[i].strip() else ""
            tds.append(f"<td{ta}{la}>{_inline(txt, links, drive_id)}</td>")
        rta = f' data-tone="{rtone}"' if rtone else ""
        body_rows.append(f"<tr{rta}>{''.join(tds)}</tr>")
    parts.append(f"<tbody>{''.join(body_rows)}</tbody></table></div>")
    return "".join(parts)


def _pipe_cells(line: str) -> list[str]:
    return [c.strip() for c in line.strip().strip("|").split("|")]


def _prose(text: Any, links: Mapping[str, str | None] | None, drive_id: str | None) -> str:
    lines = str(text or "").replace("\r", "").split("\n")
    out: list[str] = []
    i, n = 0, len(lines)
    while i < n:
        line = lines[i]
        if not line.strip():
            i += 1
            continue
        if fm := re.match(r"^\s*```([^\s]*)", line):
            code: list[str] = []
            i += 1
            while i < n and not re.match(r"^\s*```", lines[i]):
                code.append(lines[i])
                i += 1
            if i < n:
                i += 1
            out.append(_code_box("\n".join(code), fm[1] or ""))
        elif hm := re.match(r"^(#{1,4})\s+(.+)", line):
            lvl = min(6, len(hm[1]) + 2)
            out.append(f"<h{lvl}>{_inline(hm[2], links, drive_id)}</h{lvl}>")
            i += 1
        elif re.match(r"^\s*([-*_])(?:\s*\1){2,}\s*$", line):
            out.append("<hr>")
            i += 1
        elif "|" in line and i + 1 < n and re.match(r"^\s*\|?\s*:?-{3}", lines[i + 1]):
            cols = _pipe_cells(line)
            rows: list[list[str]] = []
            i += 2
            while i < n and "|" in lines[i] and lines[i].strip():
                rows.append(_pipe_cells(lines[i]))
                i += 1
            if tbl := _table(cols, rows, links=links, drive_id=drive_id):
                out.append(tbl)
        elif re.match(r"^\s*(?:[-*+]\s|\d+\.\s)", line):
            ordered = bool(re.match(r"^\s*\d+\.", line))
            pat = r"^\s*\d+\.\s" if ordered else r"^\s*[-*+]\s"
            items: list[str] = []
            while i < n and re.match(pat, lines[i]):
                item = re.sub(r"^\s*(?:[-*+]|\d+\.)\s+", "", lines[i])
                item = re.sub(r"^\[([ xX])\]\s", lambda m: "✓ " if m[1].lower() == "x" else "○ ", item)
                items.append(f"<li>{_inline(item, links, drive_id)}</li>")
                i += 1
            tag = "ol" if ordered else "ul"
            out.append(f"<{tag}>{''.join(items)}</{tag}>")
        elif re.match(r"^\s*>\s?", line):
            q: list[str] = []
            while i < n and re.match(r"^\s*>", lines[i]):
                q.append(re.sub(r"^\s*>\s?", "", lines[i]))
                i += 1
            out.append(f"<blockquote>{_inline_ml(chr(10).join(q), links, drive_id)}</blockquote>")
        else:
            para = [line]
            i += 1
            while (
                i < n
                and lines[i].strip()
                and not re.match(r"^(?:#{1,4}\s|\s*```|\s*>\s?|\s*[-*+]\s|\s*\d+\.\s)", lines[i])
                and not ("|" in lines[i] and i + 1 < n and re.match(r"^\s*\|?\s*:?-{3}", lines[i + 1]))
            ):
                para.append(lines[i])
                i += 1
            out.append(f"<p>{_inline_ml(chr(10).join(para), links, drive_id)}</p>")
    return "".join(out)


class _StaticHtmlText(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.skip: list[str] = []
        self.parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        low = tag.lower()
        if low in ("script", "style"):
            self.skip.append(low)
            return
        if not self.skip:
            for k, v in attrs:
                if k.lower() in ("aria-label", "alt", "title") and v and (s := " ".join(v.split())):
                    self.parts.append(s)

    def handle_endtag(self, tag: str) -> None:
        low = tag.lower()
        if low in ("script", "style") and self.skip and self.skip[-1] == low:
            self.skip.pop()

    def handle_data(self, data: str) -> None:
        if not self.skip and (s := " ".join(data.split())):
            self.parts.append(s)


def _extract_static_html(raw: str) -> list[str]:
    p = _StaticHtmlText()
    p.feed(raw)
    p.close()
    seen: list[str] = []
    for item in p.parts:
        if not seen or seen[-1] != item:
            seen.append(item)
    return seen


def _clean_flow_label(raw: str) -> str:
    t = raw.strip()
    if len(t) >= 2 and ((t[0] == '"' and t[-1] == '"') or (t[0] == "'" and t[-1] == "'") or (t[0] == "`" and t[-1] == "`")):
        t = t[1:-1].replace('\\"', '"').replace("\\'", "'")
    t = re.sub(r"<br\s*/?>|\\n", "\n", t, flags=re.I)
    for k, v in (("#quot;", '"'), ("#amp;", "&"), ("#lt;", "<"), ("#gt;", ">"), ("#39;", "'")):
        t = re.sub(k, v, t, flags=re.I)
    return t.strip()


def _split_flow_line(line: str) -> list[str]:
    in_q, depth, start, out = False, 0, 0, []
    i = 0
    while i < len(line):
        c = line[i]
        if c == '"' and (i == 0 or line[i - 1] != "\\"):
            in_q = not in_q
        elif not in_q:
            if c == "%" and i + 1 < len(line) and line[i + 1] == "%":
                line = line[:i]
                break
            if c in "[({":
                depth += 1
            elif c in "])}" and depth > 0:
                depth -= 1
            elif c == ";" and depth == 0:
                if p := line[start:i].strip():
                    out.append(p)
                start = i + 1
        i += 1
    if tail := line[start:].strip():
        out.append(tail)
    return out


def _read_flow_node(s: str, at: int) -> tuple[str, str, str, int] | None:
    i, n = at, len(s)
    while i < n and s[i].isspace():
        i += 1
    if i >= n or not re.match(r"[A-Za-z0-9_]", s[i]):
        return None
    i0 = i
    while i < n and (
        re.match(r"[A-Za-z0-9_]", s[i])
        or (((s[i] == "-" and (i == 0 or s[i - 1] != "-")) or s[i] == ".") and i + 1 < n and re.match(r"[A-Za-z0-9_]", s[i + 1]))
    ):
        i += 1
    nid, label, shape = s[i0:i], "", "box"
    for op, closes, sh in _FLOW_SHAPES:
        if not s.startswith(op, i):
            continue
        j, in_q, depth = i + len(op), False, 0
        nest = op if len(op) == 1 and op != ">" else ""
        while j < n:
            if s[j] == '"' and (j == 0 or s[j - 1] != "\\"):
                in_q = not in_q
                j += 1
                continue
            if not in_q:
                if depth == 0 and (hit := next((c for c in closes if s.startswith(c, j)), None)):
                    label, shape, i = _clean_flow_label(s[i + len(op) : j]), sh, j + len(hit)
                    break
                if nest and s[j] == nest:
                    depth += 1
                elif nest and s[j] == closes[0] and depth > 0:
                    depth -= 1
            j += 1
        break
    if cm := re.match(r":::[A-Za-z0-9_-]+", s[i:]):
        i += cm.end()
    return nid, label, shape, i


def _read_flow_nodes(s: str, at: int) -> tuple[list[tuple[str, str, str]], int] | None:
    if (first := _read_flow_node(s, at)) is None:
        return None
    nodes, pos = [first[:3]], first[3]
    while am := re.match(r"\s*&\s*", s[pos:]):
        if (nxt := _read_flow_node(s, pos + am.end())) is None:
            break
        nodes.append(nxt[:3])
        pos = nxt[3]
    return nodes, pos


def _read_flow_arrow(s: str, at: int) -> tuple[str, bool, bool, int] | None:
    i = at
    while i < len(s) and s[i].isspace():
        i += 1
    t = s[i:]
    for pat, dashed, thick in (
        (r"^-\.\s+([\s\S]+?)\s+\.(->|-)", True, False),
        (r"^-\.([^.\n]+?)\.(->|-)", True, False),
        (r"^==\s+([\s\S]+?)\s+==+(>|=)", False, True),
        (r"^--\s+([\s\S]+?)\s+--+(>|-)", False, False),
    ):
        if m := re.match(pat, t):
            return _clean_flow_label(m[1]), dashed, thick, i + m.end()
    if not (om := re.match(r"^(<--+>|<-+\.+->|<==+>|o--+o|x--+x|-\.+->|--+>|==+>|-\.-|--+[ox]|---+|===+)", t)):
        return None
    nxt, label = i + om.end(), ""
    p = nxt
    while p < len(s) and s[p].isspace():
        p += 1
    if p < len(s) and s[p] == "|":
        j, in_q = p + 1, False
        while j < len(s) and (in_q or s[j] != "|"):
            if s[j] == '"' and (j == 0 or s[j - 1] != "\\"):
                in_q = not in_q
            j += 1
        if j < len(s) and s[j] == "|":
            label, nxt = _clean_flow_label(s[p + 1 : j]), j + 1
    op = om[1]
    return label, "." in op, "=" in op, nxt


def _extract_acc(source: str) -> tuple[str, str]:
    title = (m[1].strip() if (m := re.search(r"(?m)^\s*accTitle\s*:\s*(.+)$", source)) else "")
    if dm := re.search(r"(?m)^\s*accDescr\s*:\s*(.+)$", source):
        descr = dm[1].strip()
    elif bm := re.search(r"(?s)^\s*accDescr\s*\{([^}]*)\}", source, re.M):
        descr = " ".join(bm[1].split())
    else:
        descr = ""
    return title, descr


def _parse_flow(fmt: str, source: str) -> tuple[str, list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]] | None:
    nodes: dict[str, dict[str, Any]] = {}
    edges: list[dict[str, Any]] = []
    groups: list[dict[str, Any]] = []
    direction = "LR"

    def add_node(nid: str, lbl: str, shape: str = "box", grp: str | None = None) -> None:
        if not (cid := nid.strip()):
            return
        cl = lbl.strip()
        if cid not in nodes:
            nodes[cid] = {"id": cid, "label": cl or cid, "shape": shape, "group": grp}
        else:
            if cl and nodes[cid]["label"] == cid:
                nodes[cid]["label"] = cl
            if shape != "box" and nodes[cid]["shape"] == "box":
                nodes[cid]["shape"] = shape
            if grp and not nodes[cid]["group"]:
                nodes[cid]["group"] = grp

    lines = source.replace("\r", "").split("\n")
    if fmt == "dot":
        for raw in lines:
            line = raw.strip().rstrip(";")
            if not line or line.startswith("//") or re.match(r"^(?:di)?graph\b|\{|\}", line, re.I):
                continue
            if em := re.match(r"^([A-Za-z0-9_.-]+)\s*->\s*([A-Za-z0-9_.-]+)(?:\s*\[([^\]]*)\])?", line):
                at = em[3] or ""
                add_node(em[1], "")
                add_node(em[2], "")
                lm = re.search(r'label\s*=\s*"([^"]*)"', at)
                edges.append({"from": em[1], "to": em[2], "label": lm[1] if lm else "", "dashed": bool(re.search(r'style\s*=\s*"?dashed"?', at, re.I)), "thick": False})
            elif nm := re.match(r"^([A-Za-z0-9_.-]+)\s*\[([^\]]*)\]", line):
                lm = re.search(r'label\s*=\s*"([^"]*)"', nm[2])
                add_node(nm[1], lm[1] if lm else "")
        return (direction, list(nodes.values()), edges, groups) if nodes and edges else None

    stack: list[dict[str, Any]] = []
    saw_head = False
    for raw in lines:
        for stmt in _split_flow_line(raw):
            if not saw_head:
                if _NON_FLOW.match(stmt):
                    return None
                saw_head = True
                if hm := re.match(r"^(?:flowchart|graph)(?:\s+(LR|RL|TD|TB|BT))?$", stmt, re.I):
                    d = (hm[1] or "LR").upper()
                    direction = "TD" if d == "TB" else d
                    continue
            if sm := re.match(r"^subgraph\s+(.+)$", stmt, re.I):
                rest = sm[1].strip()
                bm = re.match(r"^([A-Za-z0-9_.-]+)\s*\[(.+)\]$", rest)
                gid = bm[1] if bm else f"sub-{len(groups) + 1}"
                gtitle = _clean_flow_label(bm[2] if bm else rest) or gid
                rec = {"id": gid, "label": gtitle, "parent": stack[-1]["id"] if stack else None}
                groups.append(rec)
                stack.append(rec)
                continue
            if re.match(r"^end$", stmt, re.I):
                if stack:
                    stack.pop()
                continue
            if _FLOW_DIR_SKIP.match(stmt) or "~~~" in stmt:
                continue
            cur_g = stack[-1]["id"] if stack else None
            if (lhs0 := _read_flow_nodes(stmt, 0)) is None:
                continue
            lhs, pos = lhs0
            while pos < len(stmt) and stmt[pos].isspace():
                pos += 1
            if pos >= len(stmt):
                for nid, lbl, sh in lhs:
                    add_node(nid, lbl, sh, cur_g)
                continue
            p_nodes, p_edges, ok = list(lhs), [], True
            while pos < len(stmt):
                arr = _read_flow_arrow(stmt, pos)
                rhs = _read_flow_nodes(stmt, arr[3]) if arr else None
                if not arr or not rhs:
                    ok = False
                    break
                elbl, dashed, thick, _ = arr
                for a, _, _ in lhs:
                    for b, _, _ in rhs[0]:
                        p_edges.append({"from": a, "to": b, "label": elbl, "dashed": dashed, "thick": thick})
                p_nodes.extend(rhs[0])
                lhs, pos = rhs
                while pos < len(stmt) and stmt[pos].isspace():
                    pos += 1
            if ok and p_edges:
                for nid, lbl, sh in p_nodes:
                    add_node(nid, lbl, sh, cur_g)
                edges.extend(p_edges)
    return (direction, list(nodes.values()), edges, groups) if nodes and edges else None


def _wrap_lines(text: str, width: int = 24) -> list[str]:
    out: list[str] = []
    for raw in str(text).split("\n"):
        words = raw.split()
        if not words:
            continue
        cur = words[0]
        for w in words[1:]:
            if len(cur) + 1 + len(w) <= width:
                cur = f"{cur} {w}"
            else:
                out.append(cur)
                cur = w
        out.append(cur)
    return out or [str(text)]


def _render_graph_svg(
    nodes: Sequence[Mapping[str, Any]],
    edges: Sequence[Mapping[str, Any]],
    *,
    direction: str = "LR",
    groups: Sequence[Mapping[str, Any]] = (),
    aria_label: str = "Diagram",
    desc: str = "",
    uid: str = "g0",
) -> str:
    if not nodes:
        return ""
    vertical, reverse = direction in ("TD", "BT"), direction in ("RL", "BT")
    id_set = {n["id"] for n in nodes}
    in_deg = {n["id"]: 0 for n in nodes}
    adj: dict[str, list[str]] = {n["id"]: [] for n in nodes}
    for e in edges:
        if e["from"] in id_set and e["to"] in id_set:
            adj[e["from"]].append(e["to"])
            in_deg[e["to"]] += 1
    layer: dict[str, int] = {}
    queue = [n["id"] for n in nodes if in_deg[n["id"]] == 0] or [nodes[0]["id"]]
    for qid in queue:
        layer[qid] = 0
    while queue:
        cur = queue.pop(0)
        nl = layer[cur] + 1
        for nxt in adj[cur]:
            if nxt not in layer or (layer[nxt] < nl < len(nodes)):
                layer[nxt] = nl
                queue.append(nxt)
    g_idx = {g["id"]: i for i, g in enumerate(groups)}
    buckets: dict[int, list[Mapping[str, Any]]] = {}
    for n in nodes:
        buckets.setdefault(layer.get(n["id"], 0), []).append(n)
    keys = sorted(buckets, reverse=reverse)
    for k in keys:
        buckets[k].sort(key=lambda n: g_idx.get(n.get("group") or "", 999))
    meta: dict[str, tuple[int, int, list[str]]] = {}
    for n in nodes:
        lines = _wrap_lines(n.get("label") or n["id"], 24)
        sub = _text_of(n.get("sub"))
        max_ch = max((len(ln) for ln in lines), default=8)
        w = max(144, min(260, math.ceil(max(max_ch, len(sub) * 0.85) * 7.4 + 28)))
        h = max(50, 22 + len(lines) * 16 + (16 if sub else 0) + (12 if n.get("shape") == "diamond" else 0))
        meta[n["id"]] = (w, h, lines)
    has_g = bool(groups and any(n.get("group") in g_idx for n in nodes))
    gap_m, gap_c, g_gap, pad_x, pad_t = (54 if vertical else 80), 24, 42, (32 if has_g else 18), (42 if has_g else 18)
    pos: dict[str, tuple[float, float, int, int]] = {}
    step_gap = lambda lst, idx: gap_c + (g_gap if lst[idx - 1].get("group") != lst[idx].get("group") and (lst[idx - 1].get("group") or lst[idx].get("group")) else 0)
    cross_spans = [
        sum((meta[n["id"]][0] if vertical else meta[n["id"]][1]) + (step_gap(buckets[k], ci) if ci else 0) for ci, n in enumerate(buckets[k]))
        for k in keys
    ]
    max_c = max([144 if vertical else 50, *cross_spans])
    m_pos = float(pad_t if vertical else pad_x)
    for li, k in enumerate(keys):
        lst = buckets[k]
        m_size = max(meta[n["id"]][1] if vertical else meta[n["id"]][0] for n in lst)
        c_pos = (pad_x if vertical else pad_t) + (max_c - cross_spans[li]) / 2
        for ci, n in enumerate(lst):
            if ci:
                c_pos += step_gap(lst, ci)
            w, h, _ = meta[n["id"]]
            pos[n["id"]] = (c_pos, m_pos + (m_size - h) / 2, w, h) if vertical else (m_pos + (m_size - w) / 2, c_pos, w, h)
            c_pos += w if vertical else h
        m_pos += m_size + gap_m
    g_boxes: list[tuple[Mapping[str, Any], float, float, float, float]] = []
    if has_g:
        by_id: dict[str, tuple[float, float, float, float]] = {}
        for g in reversed(groups):
            pts = [pos[n["id"]] for n in nodes if n.get("group") == g["id"]]
            pts += [by_id[cg["id"]] for cg in groups if cg.get("parent") == g["id"] and cg["id"] in by_id]
            if pts:
                x0, y0 = min(p[0] for p in pts), min(p[1] for p in pts)
                x1, y1 = max(p[0] + p[2] for p in pts), max(p[1] + p[3] for p in pts)
                b = (x0 - 14, y0 - 26, max(x1 - x0 + 28, len(g["label"]) * 7.2 + 24), y1 - y0 + 40)
                by_id[g["id"]] = b
                g_boxes.insert(0, (g, *b))
    all_r = [*pos.values(), *(b[1:] for b in g_boxes)]
    sx, sy = max(0.0, 18.0 - min(18.0, *(r[0] for r in all_r))), max(0.0, 18.0 - min(18.0, *(r[1] for r in all_r)))
    W = max(220, math.ceil(max(r[0] + r[2] for r in all_r) + sx + 18))
    H = max(90, math.ceil(max(r[1] + r[3] for r in all_r) + sy + 18))
    mid = f"arr-{uid}"
    parts = [
        f'<div class="diagram-stage"><svg width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" aria-label="{_esc(aria_label)}">',
        f"<title>{_esc(aria_label)}</title>",
        f"<desc>{_esc(desc or aria_label)}</desc>",
        f'<defs><marker id="{mid}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="#475569"/></marker></defs>',
        f'<g transform="translate({sx:.1f},{sy:.1f})">',
    ]
    for g, x, y, w, h in g_boxes:
        parts.append(
            f'<g><rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="10" fill="#f1f5f9" stroke="#cbd5e1" stroke-width="1.3"/>'
            f'<text x="{x + 12:.1f}" y="{y + 17:.1f}" font-size="11.5" font-weight="600" fill="#475569">{_esc(g["label"])}</text></g>'
        )
    for e in edges:
        a, b = pos.get(e["from"]), pos.get(e["to"])
        if not a or not b:
            continue
        ax, ay, aw, ah = a
        bx, by, bw, bh = b
        if e["from"] == e["to"]:
            d = f"M {ax + aw / 2:.1f} {ay:.1f} C {ax + aw / 2 - 22:.1f} {ay - 26:.1f}, {ax + aw / 2 + 22:.1f} {ay - 26:.1f}, {ax + aw / 2 + 6:.1f} {ay:.1f}"
            lx, ly = ax + aw / 2, ay - 18
        elif not vertical:
            fwd = bx >= ax
            x1, y1, x2, y2 = (ax + aw if fwd else ax), ay + ah / 2, (bx if fwd else bx + bw), by + bh / 2
            mx = (x1 + x2) / 2
            d, lx, ly = f"M {x1:.1f} {y1:.1f} C {mx:.1f} {y1:.1f}, {mx:.1f} {y2:.1f}, {x2:.1f} {y2:.1f}", mx, (y1 + y2) / 2 - 6
        else:
            dn = by >= ay
            x1, y1, x2, y2 = ax + aw / 2, (ay + ah if dn else ay), bx + bw / 2, (by if dn else by + bh)
            my = (y1 + y2) / 2
            d, lx, ly = f"M {x1:.1f} {y1:.1f} C {x1:.1f} {my:.1f}, {x2:.1f} {my:.1f}, {x2:.1f} {y2:.1f}", (x1 + x2) / 2, my - 4
        dash = ' stroke-dasharray="5 4"' if e.get("dashed") else ""
        sw = "2.4" if e.get("thick") else "1.6"
        parts.append(f'<path d="{d}" fill="none" stroke="#475569" stroke-width="{sw}"{dash} marker-end="url(#{mid})"/>')
        if elbl := _text_of(str(e.get("label") or "").replace("\n", " ")):
            pw = max(32, len(elbl) * 6.5 + 12)
            parts.append(
                f'<rect x="{lx - pw / 2:.1f}" y="{ly - 10:.1f}" width="{pw:.1f}" height="15" rx="4" fill="#fff"/>'
                f'<text x="{lx:.1f}" y="{ly + 1:.1f}" text-anchor="middle" font-size="10.5" fill="#475569">{_esc(elbl)}</text>'
            )
    for n in nodes:
        x, y, w, h = pos[n["id"]]
        _, _, lines = meta[n["id"]]
        sub = _text_of(n.get("sub"))
        cx = x + w / 2
        blk_h = len(lines) * 16 + (15 if sub else 0)
        y0 = y + (h - blk_h) / 2 + 12
        sh = n.get("shape", "box")
        if sh == "diamond":
            parts.append(f'<polygon points="{cx:.1f},{y:.1f} {x + w:.1f},{y + h / 2:.1f} {cx:.1f},{y + h:.1f} {x:.1f},{y + h / 2:.1f}" fill="#fff" stroke="#94a3b8" stroke-width="1.5"/>')
        else:
            rx = h / 2 if sh == "pill" else 10
            parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="{rx:.1f}" fill="#fff" stroke="#94a3b8" stroke-width="1.5"/>')
            if sh == "cylinder":
                parts.append(f'<ellipse cx="{cx:.1f}" cy="{y + 7:.1f}" rx="{w / 2 - 2:.1f}" ry="5" fill="#f1f5f9" stroke="#94a3b8" stroke-width="1.2"/>')
        tspans = "".join(f'<tspan x="{cx:.1f}" dy="{0 if li == 0 else 16}">{_esc(ln)}</tspan>' for li, ln in enumerate(lines))
        parts.append(f'<text x="{cx:.1f}" y="{y0:.1f}" text-anchor="middle" font-size="12.5" font-weight="600" fill="#111827">{tspans}</text>')
        if sub:
            parts.append(f'<text x="{cx:.1f}" y="{y0 + (len(lines) - 1) * 16 + 16:.1f}" text-anchor="middle" font-size="10" fill="#475569">{_esc(sub)}</text>')
    parts.append("</g></svg></div>")
    return "".join(parts)


def _render_chart(block: Mapping[str, Any], links: Mapping[str, str | None] | None, drive_id: str | None) -> str:
    spec = block.get("spec") if isinstance(block.get("spec"), Mapping) else {}
    enc = spec.get("encoding") if isinstance(spec.get("encoding"), Mapping) else {}
    mark = spec.get("mark") if isinstance(spec.get("mark"), str) else str(spec.get("mark", {}).get("type", "bar")) if isinstance(spec.get("mark"), Mapping) else "bar"
    if isinstance(block.get("data"), list):
        kind = block.get("chartType") if block.get("chartType") in ("line", "area") else "bar"
        pts = [(str(d.get("x", "")), _num(d.get("y")), str(d.get("series", "value"))) for d in block["data"] if isinstance(d, Mapping)]
    else:
        kind = mark if mark in ("line", "area") else "bar"
        xf = str((enc.get("x") or {}).get("field", "x")) if isinstance(enc.get("x"), Mapping) else "x"
        yf = str((enc.get("y") or {}).get("field", "y")) if isinstance(enc.get("y"), Mapping) else "y"
        cf = str(enc["color"]["field"]) if isinstance(enc.get("color"), Mapping) and enc["color"].get("field") else None
        vals = (spec.get("data") or {}).get("values") if isinstance(spec.get("data"), Mapping) else ()
        pts = [(str(r.get(xf, "")), _num(r.get(yf)), str(r.get(cf, "")) if cf else "value") for r in (vals or ()) if isinstance(r, Mapping)]
    xl = _text_of(block.get("xLabel")) or (_text_of(enc["x"].get("title")) if isinstance(enc.get("x"), Mapping) else "")
    yl = _text_of(block.get("yLabel")) or (_text_of(enc["y"].get("title")) if isinstance(enc.get("y"), Mapping) else "")
    if not pts:
        return '<p class="muted">No chart data.</p>'
    series = list(dict.fromkeys(s for _, _, s in pts))
    xcats = list(dict.fromkeys(x for x, _, _ in pts))
    lut = {(s, x): y for x, y, s in pts}
    max_v = max([1.0, *(max(0.0, y) for _, y, _ in pts)])
    step = (10 ** math.floor(math.log10(max_v))) / 2
    nice = math.ceil(max_v / step) * step
    w, h, pl, pr, pt_y, pb = 560, 240, 48, 18, (30 if len(series) > 1 else 16), (44 if xl else 30)
    pw, ph = w - pl - pr, h - pt_y - pb
    slot = pw / max(1, len(xcats))
    gw = min(slot * 0.72, 64 * len(series))
    bw = max(6.0, gw / len(series) - 2)
    xpos = lambda ci: pl + ci * slot + slot / 2 if kind == "bar" else (pl + pw / 2 if len(xcats) == 1 else pl + (ci / (len(xcats) - 1)) * pw)
    yat = lambda v: pt_y + ph - (max(0.0, v) / nice) * ph
    aria = _text_of(block.get("title")) or _text_of(block.get("caption")) or "Chart"
    desc = "; ".join(f"{x} ({s}): {y:g}" if len(series) > 1 else f"{x}: {y:g}" for x, y, s in pts)
    svg = [f'<svg class="chart-svg" viewBox="0 0 {w} {h}" role="img" aria-label="{_esc(aria)}"><title>{_esc(aria)}</title><desc>{_esc(desc)}</desc>']
    if len(series) > 1:
        for i, ser in enumerate(series):
            col = _PALETTE[i % len(_PALETTE)]
            svg.append(f'<rect x="{pl + i * 110}" y="8" width="10" height="10" rx="2" fill="{col}"/><text x="{pl + i * 110 + 14}" y="17" font-size="10.5" fill="#111827">{_esc(ser)}</text>')
    for i in range(5):
        v, y = nice * i / 4, yat(nice * i / 4)
        svg.append(f'<line x1="{pl}" y1="{y:.1f}" x2="{w - pr}" y2="{y:.1f}" stroke="#e2e8f0"/><text x="{pl - 8}" y="{y + 4:.1f}" text-anchor="end" font-size="10" fill="#475569">{int(v) if v.is_integer() else f"{v:.1f}"}</text>')
    svg.append(f'<line x1="{pl}" y1="{pt_y + ph}" x2="{w - pr}" y2="{pt_y + ph}" stroke="#cbd5e1"/>')
    stride = max(1, math.ceil(len(xcats) / 8))
    for ci, cat in enumerate(xcats):
        if ci % stride == 0 or (kind != "bar" and ci == len(xcats) - 1):
            svg.append(f'<text x="{xpos(ci):.1f}" y="{h - (22 if xl else 10)}" text-anchor="middle" font-size="10" fill="#475569">{_esc(cat)}</text>')
    if kind == "bar":
        for ci, cat in enumerate(xcats):
            for si, ser in enumerate(series):
                if (val := lut.get((ser, cat))) is not None:
                    bh = (max(0.0, val) / nice) * ph
                    svg.append(f'<rect x="{xpos(ci) - gw / 2 + si * (bw + 2):.1f}" y="{pt_y + ph - bh:.1f}" width="{bw:.1f}" height="{bh:.1f}" rx="3" fill="{_PALETTE[si % len(_PALETTE)]}"><title>{_esc(f"{cat}: {val:g}")}</title></rect>')
    else:
        for si, ser in enumerate(series):
            col = _PALETTE[si % len(_PALETTE)]
            sp = [(xpos(ci), yat(lut[(ser, cat)]), cat, lut[(ser, cat)]) for ci, cat in enumerate(xcats) if (ser, cat) in lut]
            if sp:
                lp = " ".join(f"{'M' if k == 0 else 'L'}{px:.1f},{py:.1f}" for k, (px, py, _, _) in enumerate(sp))
                if kind == "area":
                    svg.append(f'<path d="{lp} L{sp[-1][0]:.1f},{pt_y + ph} L{sp[0][0]:.1f},{pt_y + ph} Z" fill="{col}" fill-opacity="0.14"/>')
                svg.append(f'<path d="{lp}" fill="none" stroke="{col}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>')
                for px, py, cat, val in sp:
                    svg.append(f'<circle cx="{px:.1f}" cy="{py:.1f}" r="3.2" fill="{col}"><title>{_esc(f"{cat}: {val:g}")}</title></circle>')
    if xl:
        svg.append(f'<text x="{pl + pw / 2:.1f}" y="{h - 4}" text-anchor="middle" font-size="10.5" fill="#475569">{_esc(xl)}</text>')
    if yl:
        svg.append(f'<text x="12" y="{pt_y + ph / 2:.1f}" text-anchor="middle" font-size="10.5" fill="#475569" transform="rotate(-90 12 {pt_y + ph / 2:.1f})">{_esc(yl)}</text>')
    svg.append("</svg>")
    cols = [xl or "Item", *series] if len(series) > 1 else [xl or "Item", yl or "Value"]
    rows = [[cat, *(f"{lut[(s, cat)]:g}" if (s, cat) in lut else "" for s in series)] for cat in xcats]
    return "".join(svg) + _table(cols, rows, links=links, drive_id=drive_id)


def _render_arch(doc: Mapping[str, Any], fallback_title: str, links: Mapping[str, str | None] | None, drive_id: str | None, uid: str) -> str:
    heading = _text_of(doc.get("title")) or _text_of(doc.get("name"))
    raw_groups = [g for g in (doc.get("groups") or ()) if isinstance(g, Mapping) and isinstance(g.get("id"), str)]
    groups = [{"id": g["id"], "label": _text_of(g.get("label")) or g["id"], "parent": g.get("in") if isinstance(g.get("in"), str) else None} for g in raw_groups]
    raw_nodes = [n for n in (doc.get("nodes") or ()) if isinstance(n, Mapping) and isinstance(n.get("id"), str)]
    nodes = [
        {"id": n["id"], "label": _text_of(n.get("name")) or n["id"], "sub": _text_of(n.get("medium")) or _text_of(n.get("role")) or _text_of(n.get("kind")), "group": n.get("group") if isinstance(n.get("group"), str) else None}
        for n in raw_nodes
    ]
    edges = [
        {"from": e["from"], "to": e["to"], "label": _text_of(e.get("label")), "dashed": e.get("kind") in ("copy", "async"), "thick": False}
        for e in (doc.get("edges") or ()) if isinstance(e, Mapping) and isinstance(e.get("from"), str) and isinstance(e.get("to"), str)
    ]
    parts: list[str] = []
    if heading:
        parts.append(f"<h3>{_esc(heading)}</h3>")
    if nodes:
        desc = "; ".join(filter(None, [heading, *(f"{n['label']} ({n['sub']})" if n["sub"] else n["label"] for n in nodes)]))
        parts.append(_render_graph_svg(nodes, edges, groups=groups, aria_label=heading or fallback_title, desc=desc, uid=uid))
        dl: list[str] = []
        for n in raw_nodes:
            bits = [x for x in (_text_of(n.get("role")), _text_of(n.get("medium")), _text_of(n.get("status"))) if x]
            badges = [b["text"].strip() for b in (n.get("badges") or ()) if isinstance(b, Mapping) and isinstance(b.get("text"), str) and b["text"].strip()]
            if bits or badges:
                bhtml = " ".join(f'<span class="badge">{_esc(b)}</span>' for b in badges)
                dl.append(f"<dt>{_esc(_text_of(n.get('name')) or n['id'])} {bhtml}</dt><dd>{_inline(' · '.join(bits), links, drive_id)}</dd>")
        if dl:
            parts.append(f'<dl class="arch-dl">{"".join(dl)}</dl>')
    for st in (s for s in (doc.get("stories") or ()) if isinstance(s, Mapping) and isinstance(s.get("steps"), list)):
        if sl := _text_of(st.get("label")):
            parts.append(f"<h4>{_esc(sl)}</h4>")
        if lis := "".join(f'<li>{_inline(step.get("say", ""), links, drive_id)}</li>' for step in st["steps"] if isinstance(step, Mapping) and _text_of(step.get("say"))):
            parts.append(f"<ol>{lis}</ol>")
    if nlis := "".join(f'<li>{_inline(note["text"], links, drive_id)}</li>' for note in (doc.get("notes") or ()) if isinstance(note, Mapping) and _text_of(note.get("text"))):
        parts.append(f"<ul>{nlis}</ul>")
    return "".join(parts)


def _normalize_visual(block: Mapping[str, Any]) -> dict[str, Any]:
    vis, src, cap = _text_of(block.get("visual")), str(block.get("source") or ""), block.get("caption")
    if vis in ("chart", "compare", "arch"):
        try:
            p = json.loads(src)
            if isinstance(p, Mapping):
                if vis == "chart":
                    return (dict(p) | {"kind": "chart", "caption": cap or p.get("caption")}) if isinstance(p.get("data"), list) else {"kind": "chart", "spec": p, "caption": cap}
                if vis == "compare" and isinstance(p.get("options"), list):
                    return {"kind": "compare", "options": p["options"], "caption": cap}
                if vis == "arch":
                    return {"kind": "diagram", "arch": p, "caption": cap}
        except json.JSONDecodeError:
            return {"kind": "code", "language": "json", "source": src, "caption": cap}
    if vis == "code" or vis.startswith("code:"):
        return {"kind": "code", "language": vis[5:] if vis.startswith("code:") else "", "source": src, "caption": cap}
    return {"kind": "diagram", "format": vis, "source": src, "caption": cap} if vis in ("mermaid", "dot") else {"kind": "code", "language": vis, "source": src, "caption": cap}


def _render_media(item: Mapping[str, Any], kind: str, links: Mapping[str, str | None] | None, drive_id: str | None) -> str:
    alt = _text_of(item.get("alt")) or _text_of(item.get("title")) or _text_of(item.get("description"))
    label = f"{kind.capitalize()} description"
    href = _safe_href(item.get("src"), drive_id=drive_id, allow_relative=False)
    bits = [f'<span class="eyebrow">{label}</span>']
    bits.append(f"<span>{_inline(alt, links, drive_id)}</span>" if alt else f'<span class="muted">Read-only {kind} (external media blocked by CSP).</span>')
    if href:
        bits.append(f' · {_anchor(href, f"Open {kind}")}')
    return _figure(f'<div class="media-card">{"".join(bits)}</div>', item.get("caption"), links, drive_id)


def _render_change(
    block: Mapping[str, Any],
    links: Mapping[str, str | None] | None,
    drive_id: str | None,
    resolve_change: Callable[[str], Mapping[str, Any] | None] | None,
    uid: str,
) -> str:
    cid = _text_of(block.get("change")) or _text_of(block.get("key"))
    det = block.get("change_detail") if isinstance(block.get("change_detail"), Mapping) else (resolve_change(cid) if cid and resolve_change else None)
    src = {**(det or {}), **{k: v for k, v in block.items() if k not in ("kind", "change_detail") and v is not None}}
    secs = src.get("sections") if isinstance(src.get("sections"), Mapping) else {}
    title = _text_of(secs.get("title")) or _text_of(src.get("title"))
    branch, base = _text_of(src.get("branch")), _text_of(src.get("base"))
    url = _safe_href(src.get("url"), drive_id=drive_id, allow_relative=False)
    parts: list[str] = ['<div class="card">']
    head_bits = [f"<code>{_esc(cid)}</code>" for _ in (0,) if cid] + [f"<strong>{_esc(title)}</strong>" for _ in (0,) if title and title != cid]
    if st := _text_of(src.get("status")):
        head_bits.append(f'<span class="badge" data-tone="{_tone(src.get("tone") or st)}">{_esc(st)}</span>')
    if head_bits:
        parts.append(f'<div class="card-head">{" ".join(head_bits)}</div>')
    meta = ([f"<code>{_esc(branch)}</code> → <code>{_esc(base)}</code>"] if branch and base else [f"<code>{_esc(branch or base)}</code>"] if (branch or base) else []) + ([_anchor(url, "View pull request")] if url else [])
    if meta:
        parts.append(f'<p class="muted">{" · ".join(meta)}</p>')
    if isinstance(lead := src.get("lead"), Mapping):
        for k, lbl in (("what", "What"), ("why", "Why")):
            if v := _text_of(lead.get(k)):
                parts.append(f'<p><span class="eyebrow">{lbl}</span>{_inline(v, links, drive_id)}</p>')
    rec, reason = _text_of(src.get("recommended")), _text_of(src.get("reason"))
    if rec or reason:
        parts.append(f'<div class="card rec-box"><span class="badge rec">Recommended</span> {"<strong>" + _esc(rec) + "</strong>" if rec else ""}{"<p>" + _inline_ml(reason, links, drive_id) + "</p>" if reason else ""}</div>')
    desc = _text_of(secs.get("description")) or _text_of(src.get("body"))
    if desc:
        parts.append(_prose(desc, links, drive_id))
    norm_d = " ".join(desc.split()).lower()
    for k, lbl in _CHANGE_SECS:
        if (sv := _text_of(secs.get(k))) and " ".join(sv.split()).lower() not in norm_d:
            parts.append(f'<p><span class="eyebrow">{lbl}</span></p>{_prose(sv, links, drive_id)}')
    checks = src.get("checks")
    if isinstance(checks, Mapping):
        items = checks.get("items") if isinstance(checks.get("items"), list) else [{"name": k, "state": v} for k, v in checks.items() if isinstance(v, str)]
        if clis := "".join(f'<li class="check-item">{_esc(it.get("name", ""))} <span class="badge" data-tone="{_tone(it.get("state"))}">{_esc(it.get("state", ""))}</span></li>' for it in items if isinstance(it, Mapping) and _text_of(it.get("name"))):
            parts.append(f'<p><span class="eyebrow">Checks</span></p><ul class="check-list">{clis}</ul>')
    if isinstance(rev := src.get("review"), Mapping):
        bits = [_text_of(rev.get("decision"))] + [f"{r.get('author', '')}: {r.get('state', '')}" for r in (rev.get("reviewers") or ()) if isinstance(r, Mapping) and r.get("author")]
        if rb := [b for b in bits if b]:
            parts.append(f'<p><span class="eyebrow">Review</span>{_esc(" · ".join(rb))}</p>')
    elif isinstance(rev, str) and rev.strip():
        parts.append(f'<p><span class="eyebrow">Review</span>{_esc(rev.strip())}</p>')
    if isinstance(opts := src.get("options"), list) and opts:
        parts.append(f'<p><span class="eyebrow">Options</span>{_esc(", ".join(str(o.get("label") if isinstance(o, Mapping) else o) for o in opts))}</p>')
    for m in (m for m in (src.get("media") or ()) if isinstance(m, Mapping)):
        parts.append(_render_media(m, _text_of(m.get("kind")) or "media", links, drive_id))
    for di, diag in enumerate(d for d in (src.get("diagrams") or ()) if isinstance(d, Mapping)):
        parts.append(_render_inner({"kind": "diagram", **diag}, links, drive_id, resolve_change, f"{uid}-d{di}"))
    if isinstance(stk := src.get("stack"), Mapping) and isinstance(stk.get("items"), list):
        slis = "".join(f'<li>{_esc(it.get("key", ""))} {_esc(it.get("title", ""))}{" (current)" if it.get("current") else ""}</li>' for it in stk["items"] if isinstance(it, Mapping))
        if slis:
            parts.append(f'<p><span class="eyebrow">Stack</span></p><ol>{slis}</ol>')
    if isinstance(files := src.get("files"), list) and (fl := [f for f in files if isinstance(f, str) and f.strip()]):
        flist = f"<ul>{''.join(f'<li><code>{_esc(f)}</code></li>' for f in fl)}</ul>"
        parts.append(f'<details open class="fold"><summary>Files changed ({len(fl)})</summary><div class="fold-body">{flist}</div></details>' if len(fl) > 8 else f'<p><span class="eyebrow">Files ({len(fl)})</span></p>{flist}')
    parts.append("</div>")
    return "".join(parts)


def _render_inner(
    raw_block: Mapping[str, Any],
    links: Mapping[str, str | None] | None,
    drive_id: str | None,
    resolve_change: Callable[[str], Mapping[str, Any] | None] | None,
    uid: str,
) -> str:
    block = ({**raw_block, **_normalize_visual(raw_block)} if raw_block.get("kind") == "visual" else raw_block)
    kind = block.get("kind")
    if kind == "text":
        return _prose(block.get("text"), links, drive_id) if _text_of(block.get("text")) else ""
    if kind == "story":
        if beats := [b for b in (block.get("beats") or ()) if isinstance(b, Mapping) and _text_of(b.get("text"))]:
            return "".join(f'<div class="card"><h4>{_esc(_text_of(b.get("label")) or "Beat")}</h4>{_prose(b["text"], links, drive_id)}</div>' for b in beats)
        hap, mat = _text_of(block.get("happened")), _text_of(block.get("matters"))
        rulings = [r.strip() for r in (block.get("rulings") or ()) if isinstance(r, str) and r.strip()]
        if not (hap or mat or rulings):
            return ""
        parts = ['<div class="card">']
        if hap:
            parts.append(f'<div class="story-beat"><span class="eyebrow">What happened</span>{_inline_ml(hap, links, drive_id)}</div>')
        if mat:
            parts.append(f'<div class="story-beat"><span class="eyebrow">Why it matters</span>{_inline_ml(mat, links, drive_id)}</div>')
        if rulings:
            qs = "".join(f"<blockquote>{_inline_ml(r, links, drive_id)}</blockquote>" for r in rulings)
            parts.append(f'<details open class="fold"><summary>Your standing words ({len(rulings)})</summary><div class="fold-body">{qs}</div></details>')
        parts.append("</div>")
        return "".join(parts)
    if kind in ("callout", "risk"):
        if not _text_of(block.get("text")):
            return ""
        tone = ("bad" if block.get("tone") == "bad" else "warn") if kind == "risk" else _tone(block.get("tone"))
        ttl = _text_of(block.get("title")) or ("Risk to weigh" if kind == "risk" else "")
        return f'<aside class="{kind}" data-tone="{tone}">{"<strong>" + _esc(ttl) + "</strong>" if ttl else ""}{_prose(block["text"], links, drive_id)}</aside>'
    if kind == "table":
        return _table(block.get("columns"), block.get("rows"), links=links, drive_id=drive_id, caption=block.get("caption"))
    if kind == "options":
        opts = [o for o in (block.get("options") or ()) if isinstance(o, Mapping) and _text_of(o.get("label"))]
        rec, reason = _text_of(block.get("recommended")), _text_of(block.get("reason"))
        if not (opts or rec or reason):
            return ""
        parts: list[str] = ['<div data-readonly-options="true">']
        if rec or reason:
            parts.append(f'<div class="card rec-box"><span class="badge rec">Recommended</span> {"<strong>" + _esc(rec) + "</strong>" if rec else ""}{"<p>" + _inline_ml(reason, links, drive_id) + "</p>" if reason else ""}</div>')
        if opts:
            lis: list[str] = []
            for o in opts:
                lbl, det, cost = _text_of(o.get("label")), _text_of(o.get("detail")), _text_of(o.get("cost"))
                is_rec = bool(rec and lbl == rec)
                rb = ' <span class="badge rec">Recommended</span>' if is_rec else ""
                lis.append(
                    f'<li class="option-card"{" data-recommended=\"true\"" if is_rec else ""}>'
                    f'<div class="card-head"><strong>{_esc(lbl)}</strong>{rb}</div>'
                    f'{"<p>" + _inline_ml(det, links, drive_id) + "</p>" if det else ""}'
                    f'{"<p class=\"muted\">Cost: " + _inline(cost, links, drive_id) + "</p>" if cost else ""}</li>'
                )
            parts.append(f'<ul class="options-list">{"".join(lis)}</ul>')
        parts.append("</div>")
        return "".join(parts)
    if kind == "compare":
        opts = [o for o in (block.get("options") or ()) if isinstance(o, Mapping)]
        if not opts:
            return ""
        cards: list[str] = []
        for o in opts:
            ttl = _text_of(o.get("title")) or _text_of(o.get("name")) or "Option"
            rec_b = ' <span class="badge rec">Recommended</span>' if o.get("recommended") else ""
            cparts = [f'<article class="card"><div class="card-head"><strong>{_esc(ttl)}</strong>{rec_b}</div>']
            for k in ("consequence", "detail", "summary"):
                if v := _text_of(o.get(k)):
                    cparts.append(f"<p>{_inline(v, links, drive_id)}</p>")
            if cost := _text_of(o.get("cost")):
                cparts.append(f'<p class="muted">Cost: {_inline(cost, links, drive_id)}</p>')
            if isinstance(o.get("code"), str) and o["code"].strip():
                cparts.append(_code_box(o["code"], str(o.get("language") or "")))
            if isinstance(pts := o.get("points"), list) and pts:
                plis: list[str] = []
                for pt in pts:
                    if isinstance(pt, str) and pt.strip():
                        pm = re.match(r"^([+-])\s+", pt.strip())
                        cls = ' class="pt-plus"' if pm and pm[1] == "+" else ' class="pt-minus"' if pm else ""
                        plis.append(f"<li{cls}>{_inline(pt.strip()[pm.end() :] if pm else pt.strip(), links, drive_id)}</li>")
                if plis:
                    cparts.append(f"<ul>{''.join(plis)}</ul>")
            cparts.append("</article>")
            cards.append("".join(cparts))
        return _figure(f'<div class="grid2">{"".join(cards)}</div>', block.get("caption"), links, drive_id)
    if kind == "before_after":
        if block.get("before") is None and block.get("after") is None:
            return ""
        sides: list[str] = []
        for key, fb in (("before", "Before"), ("after", "After")):
            s = block.get(key)
            if isinstance(s, str):
                sides.append(f'<div class="card"><span class="eyebrow">{fb}</span>{_prose(s, links, drive_id)}</div>')
            elif isinstance(s, Mapping):
                lbl = _text_of(s.get("label")) or fb
                inner = _prose(s["text"], links, drive_id) if _text_of(s.get("text")) else _render_media(s, "image", links, drive_id)
                sides.append(f'<div class="card"><span class="eyebrow">{_esc(lbl)}</span>{inner}</div>')
        return _figure(f'<div class="grid2">{"".join(sides)}</div>', block.get("caption"), links, drive_id)
    if kind == "links":
        raw_items = block.get("items") if isinstance(block.get("items"), list) else block.get("links") if isinstance(block.get("links"), list) else ()
        lis = []
        for it in (x for x in raw_items if isinstance(x, Mapping)):
            if not it.get("href") and not it.get("url") and isinstance(tgt := it.get("target"), str) and tgt.strip():
                href = _safe_href(links.get(tgt.strip()) if links is not None else None, drive_id=drive_id, allow_relative=True)
            else:
                raw_h = it.get("href") or it.get("url") or ""
                pid = raw_h.strip().removeprefix("/api/pages/") if isinstance(raw_h, str) and raw_h.strip().startswith("/api/pages/") else ""
                if pid and links is not None and isinstance(mapped := links.get(pid), str):
                    href = _safe_href(mapped, drive_id=drive_id, allow_relative=True)
                else:
                    href = _safe_href(raw_h, drive_id=drive_id, allow_relative=False)
            lbl = _text_of(it.get("label")) or _text_of(it.get("title")) or (href or "")
            if not lbl:
                continue
            note = _text_of(it.get("note")) or _text_of(it.get("description"))
            nhtml = f' — <span class="muted">{_inline(note, links, drive_id)}</span>' if note else ""
            lis.append(f"<li>{_anchor(href, lbl) if href else _esc(lbl)}{nhtml}</li>")
        return f'<ul class="links-list">{"".join(lis)}</ul>' if lis else ""
    if kind == "status":
        if items := [x for x in (block.get("items") or ()) if isinstance(x, Mapping)]:
            lis = "".join(
                f'<li><span class="badge" data-tone="{_tone(it.get("state"))}">{_esc(_text_of(it.get("state")) or "status")}</span> '
                f'{"<strong>" + _inline(it["label"], links, drive_id) + "</strong> " if _text_of(it.get("label")) else ""}'
                f'{_inline(it.get("text", ""), links, drive_id)}</li>'
                for it in items
            )
            return f'<ul class="status-list">{lis}</ul>'
        st, ch, nx, why, pt, state = (_text_of(block.get(k)) for k in ("status", "changed", "next", "why", "text", "state"))
        if st or ch or nx:
            rows = [("Status", st), ("What changed", ch), ("Next", f"{nx} — {why}" if nx and why else nx), ("Note", pt if pt not in (st, nx) else "")]
            divs = "".join(f'<div><span class="eyebrow">{l}</span>{_inline(v, links, drive_id)}</div>' for l, v in rows if v)
            return f'<section class="glance" data-tone="{_tone(block.get("tone") or state or st)}">{divs}</section>'
        if state or pt:
            lbl = state or "waiting"
            return f'<p><span class="badge" data-tone="{_tone(lbl)}">{_esc(lbl)}</span> {_inline(pt, links, drive_id)}</p>'
        return ""
    if kind == "chart":
        return _figure(_render_chart(block, links, drive_id), block.get("caption"), links, drive_id)
    if kind == "diagram":
        if isinstance(arch := block.get("arch"), Mapping):
            return _figure(_render_arch(arch, _text_of(block.get("title")) or "Architecture diagram", links, drive_id, uid), block.get("caption"), links, drive_id)
        fmt = "dot" if block.get("format") == "dot" else "mermaid"
        src = str(block.get("source") or "")
        acc_t, acc_d = _extract_acc(src)
        parsed = _parse_flow(fmt, src)
        if parsed:
            direction, nodes, edges, groups = parsed
            aria = acc_t or _text_of(block.get("title")) or _text_of(block.get("caption")) or f"{fmt} diagram"
            summary = "; ".join(f"{e['from']} -> {e['to']}" + (f" ({e['label']})" if e.get("label") else "") for e in edges)
            desc = " · ".join(x for x in (acc_d, summary) if x)
            svg = _render_graph_svg(nodes, edges, direction=direction, groups=groups, aria_label=aria, desc=desc, uid=uid)
            acc_p = f'<p class="muted">{_esc(" — ".join(x for x in (acc_t, acc_d) if x))}</p>' if (acc_t or acc_d) else ""
            return _figure(svg + acc_p, block.get("caption"), links, drive_id)
        acc_p = f'<p class="muted">{_esc(" — ".join(x for x in (acc_t, acc_d) if x))}</p>' if (acc_t or acc_d) else ""
        return _figure(_code_box(src, fmt) + acc_p, block.get("caption"), links, drive_id)
    if kind == "code":
        return _figure(_code_box(block.get("source") or "", str(block.get("language") or "")), block.get("caption"), links, drive_id)
    if kind in ("image", "video"):
        return _render_media(block, kind, links, drive_id)
    if kind == "change":
        return _render_change(block, links, drive_id, resolve_change, uid)
    if kind == "tasks":
        if ts := [t for t in (block.get("tasks") or ()) if isinstance(t, Mapping)]:
            lis = "".join(
                f'<li><span class="badge" data-tone="{_tone(t.get("state"))}">{_esc(_text_of(t.get("state")) or "todo")}</span> '
                f'<strong>{_inline(t.get("title", ""), links, drive_id)}</strong>'
                f'{" · " + _esc(t["role"]) if _text_of(t.get("role")) else ""}'
                f'{" — " + _inline(t.get("detail") or t.get("text"), links, drive_id) if _text_of(t.get("detail") or t.get("text")) else ""}</li>'
                for t in ts
            )
            return f'<ul class="status-list">{lis}</ul>'
    if kind in ("progress", "path"):
        if steps := [s for s in (block.get("steps") or ()) if isinstance(s, Mapping)]:
            lis = []
            for s in steps:
                cnt = f" ({s['done']}/{s['total']})" if isinstance(s.get("done"), int) and isinstance(s.get("total"), int) else ""
                img = _render_media(s["image"], "image", links, drive_id) if isinstance(s.get("image"), Mapping) else ""
                lis.append(
                    f'<li><span class="badge" data-tone="{_tone(s.get("state"))}">{_esc(_text_of(s.get("state")) or "pending")}</span> '
                    f'<strong>{_inline(s.get("label", ""), links, drive_id)}</strong>{_esc(cnt)}'
                    f'{" — " + _inline(s["text"], links, drive_id) if _text_of(s.get("text")) else ""}{img}</li>'
                )
            tag = "ol" if kind == "path" else "ul"
            return f'<{tag} class="status-list">{"".join(lis)}</{tag}>'
    if kind == "timeline":
        if evs := [e for e in (block.get("events") or ()) if isinstance(e, Mapping)]:
            lis = "".join(
                f'<li><code>{_esc(e.get("at", ""))}</code> <span class="badge" data-tone="{_tone(e.get("tone") or e.get("kind"))}">{_esc(_text_of(e.get("kind")) or "event")}</span> '
                f'{_inline(e.get("text", ""), links, drive_id)}</li>'
                for e in evs
            )
            return f'<ul class="status-list">{lis}</ul>'
    if kind == "custom":
        static = _extract_static_html(str(block.get("html") or ""))
        cparts: list[str] = []
        if _text_of(block.get("code")):
            cparts.append('<p class="muted">Interactive preview is available in the dashboard; static text shown below.</p>')
        if static:
            cparts.append(f"<ul>{''.join(f'<li>{_esc(s)}</li>' for s in static)}</ul>" if len(static) > 1 else f"<p>{_esc(static[0])}</p>")
        if not cparts:
            return ""
        return _figure(f'<div class="custom-static" data-block-kind="custom">{"".join(cparts)}</div>', block.get("caption"), links, drive_id)
    return _figure(_prose(block["text"], links, drive_id), block.get("caption"), links, drive_id) if _text_of(block.get("text")) else ""


def _render_block(
    block: Mapping[str, Any],
    links: Mapping[str, str | None] | None,
    drive_id: str | None,
    resolve_change: Callable[[str], Mapping[str, Any] | None] | None,
    uid: str,
    *,
    bare: bool = False,
) -> str:
    kind = block.get("kind")
    inner = _render_inner(block, links, drive_id, resolve_change, uid)
    ttl = _text_of(block.get("title"))
    intro = _text_of(block.get("text")) if not bare and kind not in ("text", "callout", "risk", "status") else ""
    if not (inner or ttl or intro):
        return ""
    if not bare and kind == "text":
        return (f"<h2>{_esc(ttl)}</h2>" if ttl else "") + inner
    if kind in ("callout", "risk"):
        return inner
    parts: list[str] = []
    if not bare and ttl:
        parts.append(f"<h2>{_esc(ttl)}</h2>")
    if intro:
        parts.append(f"<p>{_inline_ml(intro, links, drive_id)}</p>")
    if inner:
        parts.append(inner)
    body = "".join(parts)
    return body if bare else f'<section class="block" data-block-kind="{_esc(kind or "")}">{body}</section>'


def render_page_html(
    page_id: str,
    title: str | None,
    story: str | None,
    glance: Mapping[str, str] | None,
    blocks: Sequence[Any],
    *,
    links: Mapping[str, str | None] | None = None,
    drive_id: str | None = None,
    resolve_change: Callable[[str], Mapping[str, Any] | None] | None = None,
) -> bytes:
    """Render a complete, static, zero-JS read-only HTML document for a page."""
    heading = _text_of(title) or page_id
    parts = [f"<h1>{_esc(REF.sub(r'\2', heading))}</h1>"]
    if story and story.strip():
        parts.append(_prose(story.strip(), links, drive_id))
    if glance:
        rows = [("Status", glance.get("status")), ("What changed", glance.get("changed")), ("Next", glance.get("next"))]
        if divs := "".join(f'<div><span class="eyebrow">{l}</span>{_inline(v, links, drive_id)}</div>' for l, v in rows if v):
            parts.append(f'<section class="glance" data-tone="{_tone(glance.get("tone"), "info")}">{divs}</section>')
    seen_groups: set[str] = set()
    for i, b in enumerate(blocks):
        if not isinstance(b, Mapping):
            continue
        if grp := _text_of(b.get("group")):
            if grp in seen_groups:
                continue
            seen_groups.add(grp)
            tabs: list[str] = []
            for j, m in enumerate(blocks):
                if isinstance(m, Mapping) and _text_of(m.get("group")) == grp:
                    if rendered := _render_block(m, links, drive_id, resolve_change, f"g{i}-{j}", bare=True):
                        tlbl = _text_of(m.get("tab")) or _text_of(m.get("title")) or str(m.get("kind") or "Section").replace("_", " ")
                        tabs.append(f'<div class="tab-section"><h3>{_esc(tlbl)}</h3>{rendered}</div>')
            if tabs:
                parts.append(f'<section class="block" data-block-kind="group"><h2>{_esc(grp)}</h2>{"".join(tabs)}</section>')
            continue
        if b.get("fold") is True:
            inner = _render_block(b, links, drive_id, resolve_change, f"f{i}", bare=True)
            sub = _text_of(b.get("text")) if b.get("kind") not in ("text", "callout", "risk", "status") else ""
            if inner or sub:
                ftitle = _text_of(b.get("title")) or str(b.get("kind") or "Details").replace("_", " ")
                sub_html = f'<p class="muted">{_inline_ml(sub, links, drive_id)}</p>' if sub else ""
                parts.append(
                    f'<details open class="fold" data-block-kind="{_esc(b.get("kind") or "")}">'
                    f"<summary><span>{_esc(ftitle)}</span></summary>"
                    f'<div class="fold-body">{sub_html}{inner}</div></details>'
                )
            continue
        if rendered := _render_block(b, links, drive_id, resolve_change, f"b{i}"):
            parts.append(rendered)
    doc = (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{_esc(REF.sub(r'\2', heading))}</title><style>{_CSS}</style></head>"
        f'<body><main>{"".join(parts)}</main></body></html>'
    )
    return doc.encode("utf-8")
