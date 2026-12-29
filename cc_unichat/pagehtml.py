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
_FLOW_ID = re.compile(r"[A-Za-z0-9_](?:[A-Za-z0-9_]|(?:(?<!-)-|\.)(?=[A-Za-z0-9_]))*")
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
    "main{max-width:52rem;margin:0 auto;padding:1rem .75rem 2.5rem;background:#fff;min-height:100vh}"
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
    ".diagram-stage{max-width:100%;border:1px solid #e2e8f0;border-radius:8px;background:#fff;padding:.35rem}"
    ".diagram-stage svg,.chart-svg{display:block;max-width:100%;height:auto;margin:0 auto}"
    ".chart-svg{border:1px solid #e2e8f0;border-radius:8px;background:#fff}"
    ".code-head{display:flex;justify-content:flex-end;margin-bottom:-.35rem}.arch-dl{display:grid;gap:.35rem;margin:.5rem 0;font-size:.88rem}"
    ".arch-dl dt{font-weight:600}.arch-dl dd{margin:0 0 .35rem .85rem;color:#334155}"
    ".story-beat+.story-beat{border-top:1px solid #e2e8f0;padding-top:.45rem;margin-top:.45rem}"
    ".media-card{border:1px dashed #cbd5e1;border-radius:8px;padding:.7rem .9rem;background:#f8fafc}"
    ".tab-section{border-left:3px solid #cbd5e1;padding-left:.85rem;margin:.75rem 0}"
)


def redact_json_str(payload: Any) -> str:
    return SECRET.sub(r"\1…", json.dumps(payload, separators=(",", ":"), ensure_ascii=False, default=sorted))


def redact_json(payload: Any) -> Any:
    return json.loads(redact_json_str(payload))


def _esc(val: Any) -> str:
    return html.escape(str(val), quote=True)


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


def _badge(label: str, tone: str | None = None, *, extra: str = "") -> str:
    cls = f"badge {extra}" if extra else "badge"
    ta = f' data-tone="{tone}"' if tone else ""
    return f'<span class="{cls}"{ta}>{_esc(label)}</span>'


def _fold(title: str, body: str, kind: str = "") -> str:
    ka = f' data-block-kind="{_esc(kind)}"' if kind else ""
    return f'<details open class="fold"{ka}><summary><span>{_esc(title)}</span></summary><div class="fold-body">{body}</div></details>'


def _anchor(href: str, label: str) -> str:
    ext = ' target="_blank" rel="noopener noreferrer"' if href.startswith("https://") else ""
    return f'<a href="{_esc(href)}"{ext}>{_esc(label)}</a>'


def _scan(pat: re.Pattern[str], text: str, on_match: Callable[[re.Match[str]], str], on_plain: Callable[[str], str]) -> str:
    out, pos = [], 0
    for m in pat.finditer(text):
        if m.start() > pos:
            out.append(on_plain(text[pos : m.start()]))
        out.append(on_match(m))
        pos = m.end()
    if pos < len(text):
        out.append(on_plain(text[pos:]))
    return "".join(out)


def _emph(raw: str) -> str:
    return _scan(
        _EMPH_RE,
        raw,
        lambda m: f"<strong>{_esc(m[1])}</strong>" if m[1] is not None else f"<s>{_esc(m[2])}</s>" if m[2] is not None else f"<em>{_esc(m[3])}</em>",
        _esc,
    )


def _code_box(source: Any, language: str = "") -> str:
    clean, lang = str(source or "").rstrip("\n"), language.strip()
    head = f'<div class="code-head">{_badge(lang)}</div>' if lang else ""
    return f"{head}<pre><code>{_esc(clean)}</code></pre>"


class _StaticHtmlText(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.skip: list[str] = []
        self.parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if (low := tag.lower()) in ("script", "style"):
            self.skip.append(low)
        elif not self.skip:
            self.parts.extend(s for k, v in attrs if k.lower() in ("aria-label", "alt", "title") and v and (s := " ".join(v.split())))

    def handle_endtag(self, tag: str) -> None:
        if (low := tag.lower()) in ("script", "style") and self.skip and self.skip[-1] == low:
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


def _skip_ws(s: str, i: int) -> int:
    while i < len(s) and s[i].isspace():
        i += 1
    return i


def _clean_flow_label(raw: str) -> str:
    t = raw.strip()
    if len(t) >= 2 and t[0] == t[-1] and t[0] in "\"'`":
        t = t[1:-1].replace('\\"', '"').replace("\\'", "'")
    t = re.sub(r"<br\s*/?>|\\n", "\n", t, flags=re.I)
    for k, v in (("#quot;", '"'), ("#amp;", "&"), ("#lt;", "<"), ("#gt;", ">"), ("#39;", "'")):
        t = re.sub(k, v, t, flags=re.I)
    return SECRET.sub(r"\1…", t).strip()


def _split_flow_line(line: str) -> list[str]:
    in_q, depth, start, out = False, 0, 0, []
    for i, c in enumerate(line):
        if c == '"' and (i == 0 or line[i - 1] != "\\"):
            in_q = not in_q
        elif not in_q:
            if c == "%" and i + 1 < len(line) and line[i + 1] == "%":
                line = line[:i]
                break
            depth += (1 if c in "[({" else -1 if c in "])}" and depth > 0 else 0)
            if c == ";" and depth == 0:
                if p := line[start:i].strip():
                    out.append(p)
                start = i + 1
    if tail := line[start:].strip():
        out.append(tail)
    return out


def _read_flow_node(s: str, at: int) -> tuple[str, str, str, int] | None:
    i, n = _skip_ws(s, at), len(s)
    if not (m := _FLOW_ID.match(s, i)):
        return None
    nid, i, label, shape = m[0], m.end(), "", "box"
    for op, closes, sh in _FLOW_SHAPES:
        if not s.startswith(op, i):
            continue
        j, in_q, depth = i + len(op), False, 0
        nest = op if len(op) == 1 and op != ">" else ""
        while j < n:
            if s[j] == '"' and (j == 0 or s[j - 1] != "\\"):
                in_q = not in_q
            elif not in_q:
                if depth == 0 and (hit := next((c for c in closes if s.startswith(c, j)), None)):
                    label, shape, i = _clean_flow_label(s[i + len(op) : j]), sh, j + len(hit)
                    break
                depth += 1 if nest and s[j] == nest else -1 if nest and s[j] == closes[0] and depth > 0 else 0
            j += 1
        break
    if cm := re.match(r":::[A-Za-z0-9_-]+", s[i:]):
        i += cm.end()
    return nid, label, shape, i


def _read_flow_nodes(s: str, at: int) -> tuple[list[tuple[str, str, str]], int] | None:
    if (first := _read_flow_node(s, at)) is None:
        return None
    nodes, pos = [first[:3]], first[3]
    while (am := re.match(r"\s*&\s*", s[pos:])) and (nxt := _read_flow_node(s, pos + am.end())) is not None:
        nodes.append(nxt[:3])
        pos = nxt[3]
    return nodes, pos


def _read_flow_arrow(s: str, at: int) -> tuple[str, bool, bool, int] | None:
    i = _skip_ws(s, at)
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
    p = _skip_ws(s, nxt)
    if p < len(s) and s[p] == "|":
        j, in_q = p + 1, False
        while j < len(s) and (in_q or s[j] != "|"):
            if s[j] == '"' and (j == 0 or s[j - 1] != "\\"):
                in_q = not in_q
            j += 1
        if j < len(s) and s[j] == "|":
            label, nxt = _clean_flow_label(s[p + 1 : j]), j + 1
    return label, "." in om[1], "=" in om[1], nxt


def _extract_acc(source: str) -> tuple[str, str]:
    title = m[1].strip() if (m := re.search(r"(?m)^\s*accTitle\s*:\s*(.+)$", source)) else ""
    if dm := re.search(r"(?m)^\s*accDescr\s*:\s*(.+)$", source):
        return title, dm[1].strip()
    if bm := re.search(r"(?s)^\s*accDescr\s*\{([^}]*)\}", source, re.M):
        return title, " ".join(bm[1].split())
    return title, ""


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
                rec = {"id": gid, "label": _clean_flow_label(bm[2] if bm else rest) or gid, "parent": stack[-1]["id"] if stack else None}
                groups.append(rec)
                stack.append(rec)
                continue
            if re.match(r"^end$", stmt, re.I):
                if stack:
                    stack.pop()
                continue
            if _FLOW_DIR_SKIP.match(stmt) or "~~~" in stmt or (lhs0 := _read_flow_nodes(stmt, 0)) is None:
                continue
            cur_g = stack[-1]["id"] if stack else None
            lhs, pos = lhs0[0], _skip_ws(stmt, lhs0[1])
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
                p_edges.extend({"from": a, "to": b, "label": elbl, "dashed": dashed, "thick": thick} for a, _, _ in lhs for b, _, _ in rhs[0])
                p_nodes.extend(rhs[0])
                lhs, pos = rhs[0], _skip_ws(stmt, rhs[1])
            if ok and p_edges:
                for nid, lbl, sh in p_nodes:
                    add_node(nid, lbl, sh, cur_g)
                edges.extend(p_edges)
    return (direction, list(nodes.values()), edges, groups) if nodes and edges else None


def _wrap_lines(text: str, width: int = 20) -> list[str]:
    out: list[str] = []
    for raw in str(text).split("\n"):
        chunks = [w[k : k + width] for w in raw.split() for k in range(0, len(w), width)]
        if not chunks:
            continue
        cur = chunks[0]
        for w in chunks[1:]:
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
    for lst in buckets.values():
        lst.sort(key=lambda n: g_idx.get(n.get("group") or "", 999))
    meta: dict[str, tuple[int, int, list[str], list[str]]] = {}
    for n in nodes:
        lines = _wrap_lines(n.get("label") or n["id"], 20)
        sub_lines = _wrap_lines(_text_of(n.get("sub")), 24) if _text_of(n.get("sub")) else []
        text_w = max([*(len(ln) * 8.0 for ln in lines), *(len(ln) * 6.6 for ln in sub_lines)], default=40.0)
        blk_h = len(lines) * 16 + len(sub_lines) * 14 + (3 if sub_lines else 0)
        sh = n.get("shape", "box")
        w, h = (max(136, math.ceil(text_w + 56)), max(64, 34 + blk_h)) if sh == "diamond" else (max(124, math.ceil(text_w + 28)), max(48, 22 + blk_h + (8 if sh == "cylinder" else 0)))
        meta[n["id"]] = (w, h, lines, sub_lines)
    has_g = bool(groups and any(n.get("group") in g_idx for n in nodes))
    parent_of = {g["id"]: g.get("parent") for g in groups}

    def g_depth(gid: str) -> int:
        d, cur, seen = 0, parent_of.get(gid), {gid}
        while cur and cur in parent_of and cur not in seen:
            seen.add(cur)
            d, cur = d + 1, parent_of.get(cur)
        return d

    ordered_groups = sorted(groups, key=lambda g: g_depth(g["id"]), reverse=True)

    def layout(vertical: bool, reverse: bool) -> tuple[Any, ...]:
        keys = sorted(buckets, reverse=reverse)
        gap_m, gap_c, g_gap = (50 if vertical else 68), (18 if vertical else 22), (32 if vertical else 38)
        pad_x, pad_t = (28 if has_g else 16), (38 if has_g else 16)
        pos: dict[str, tuple[float, float, int, int]] = {}
        step_gap = lambda lst, idx: gap_c + (g_gap if lst[idx - 1].get("group") != lst[idx].get("group") and (lst[idx - 1].get("group") or lst[idx].get("group")) else 0)
        cross_spans = [
            sum((meta[n["id"]][0] if vertical else meta[n["id"]][1]) + (step_gap(buckets[k], ci) if ci else 0) for ci, n in enumerate(buckets[k]))
            for k in keys
        ]
        max_c, m_pos = max([124 if vertical else 48, *cross_spans]), float(pad_t if vertical else pad_x)
        for li, k in enumerate(keys):
            lst = buckets[k]
            m_size = max(meta[n["id"]][1] if vertical else meta[n["id"]][0] for n in lst)
            c_pos = (pad_x if vertical else pad_t) + (max_c - cross_spans[li]) / 2
            for ci, n in enumerate(lst):
                c_pos += step_gap(lst, ci) if ci else 0
                w, h, _, _ = meta[n["id"]]
                pos[n["id"]] = (c_pos, m_pos + (m_size - h) / 2, w, h) if vertical else (m_pos + (m_size - w) / 2, c_pos, w, h)
                c_pos += w if vertical else h
            m_pos += m_size + gap_m
        g_boxes: list[tuple[Mapping[str, Any], float, float, float, float]] = []
        if has_g:
            by_id: dict[str, tuple[float, float, float, float]] = {}
            for g in ordered_groups:
                pts = [pos[n["id"]] for n in nodes if n.get("group") == g["id"]] + [by_id[cg["id"]] for cg in groups if cg.get("parent") == g["id"] and cg["id"] in by_id]
                if pts:
                    x0, y0, x1, y1 = min(p[0] for p in pts), min(p[1] for p in pts), max(p[0] + p[2] for p in pts), max(p[1] + p[3] for p in pts)
                    by_id[g["id"]] = b = (x0 - 14, y0 - 28, max(x1 - x0 + 28, len(g["label"]) * 7.8 + 26), y1 - y0 + 42)
                    g_boxes.insert(0, (g, *b))
        drawn_edges: list[tuple[Mapping[str, Any], str, float, float, str, float]] = []
        extra_r: list[tuple[float, float, float, float]] = []
        for e in edges:
            a, b = pos.get(e["from"]), pos.get(e["to"])
            if not a or not b:
                continue
            ax, ay, aw, ah = a
            bx, by, bw, bh = b
            if e["from"] == e["to"]:
                d = f"M {ax + aw / 2:.1f} {ay:.1f} C {ax + aw / 2 - 22:.1f} {ay - 26:.1f}, {ax + aw / 2 + 22:.1f} {ay - 26:.1f}, {ax + aw / 2 + 6:.1f} {ay:.1f}"
                lx, ly = ax + aw / 2, ay - 18
                extra_r.append((ax + aw / 2 - 24, ay - 28, 48, 28))
            elif not vertical:
                fwd = bx >= ax
                x1, y1, x2, y2 = (ax + aw if fwd else ax), ay + ah / 2, (bx if fwd else bx + bw), by + bh / 2
                mx = (x1 + x2) / 2
                d, lx, ly = f"M {x1:.1f} {y1:.1f} C {mx:.1f} {y1:.1f}, {mx:.1f} {y2:.1f}, {x2:.1f} {y2:.1f}", mx, (y1 + y2) / 2 - 7
            else:
                dn = by >= ay
                x1, y1, x2, y2 = ax + aw / 2, (ay + ah if dn else ay), bx + bw / 2, (by if dn else by + bh)
                my = (y1 + y2) / 2
                d, lx, ly = f"M {x1:.1f} {y1:.1f} C {x1:.1f} {my:.1f}, {x2:.1f} {my:.1f}, {x2:.1f} {y2:.1f}", (x1 + x2) / 2, my - 4
            elbl = _text_of(str(e.get("label") or "").replace("\n", " "))
            pw = max(34.0, len(elbl) * 7.0 + 14) if elbl else 0.0
            if elbl:
                extra_r.append((lx - pw / 2, ly - 11, pw, 17))
            drawn_edges.append((e, d, lx, ly, elbl, pw))
        all_r = [*pos.values(), *(b[1:] for b in g_boxes), *extra_r]
        sx, sy = 14.0 - min(r[0] for r in all_r), 14.0 - min(r[1] for r in all_r)
        return pos, g_boxes, drawn_edges, sx, sy, max(200, math.ceil(max(r[0] + r[2] for r in all_r) + sx + 14)), max(84, math.ceil(max(r[1] + r[3] for r in all_r) + sy + 14))

    vertical, reverse = direction in ("TD", "BT"), direction in ("RL", "BT")
    chosen = layout(vertical, reverse)
    if not vertical and chosen[5] > 420 and (alt := layout(True, reverse))[5] < chosen[5]:
        chosen = alt
    pos, g_boxes, drawn_edges, sx, sy, W, H = chosen
    mid = f"arr-{uid}"
    parts = [
        f'<div class="diagram-stage"><svg width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" aria-label="{_esc(aria_label)}">',
        f"<title>{_esc(aria_label)}</title><desc>{_esc(desc or aria_label)}</desc>",
        f'<defs><marker id="{mid}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="#475569"/></marker></defs>',
        f'<g transform="translate({sx:.1f},{sy:.1f})">',
    ]
    for g, x, y, w, h in g_boxes:
        parts.append(
            f'<g><rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="10" fill="#f1f5f9" stroke="#cbd5e1" stroke-width="1.3"/>'
            f'<text x="{x + 12:.1f}" y="{y + 18:.1f}" font-size="12" font-weight="600" fill="#475569">{_esc(g["label"])}</text></g>'
        )
    for e, d, lx, ly, elbl, pw in drawn_edges:
        dash = ' stroke-dasharray="5 4"' if e.get("dashed") else ""
        parts.append(f'<path d="{d}" fill="none" stroke="#475569" stroke-width="{"2.4" if e.get("thick") else "1.6"}"{dash} marker-end="url(#{mid})"/>')
        if elbl:
            parts.append(
                f'<rect x="{lx - pw / 2:.1f}" y="{ly - 11:.1f}" width="{pw:.1f}" height="17" rx="4" fill="#fff"/>'
                f'<text x="{lx:.1f}" y="{ly + 1.5:.1f}" text-anchor="middle" font-size="11" fill="#475569">{_esc(elbl)}</text>'
            )
    for n in nodes:
        x, y, w, h = pos[n["id"]]
        _, _, lines, sub_lines = meta[n["id"]]
        cx = x + w / 2
        y0 = y + (h - (len(lines) * 16 + len(sub_lines) * 14 + (3 if sub_lines else 0))) / 2 + 12.5
        sh = n.get("shape", "box")
        if sh == "diamond":
            parts.append(f'<polygon points="{cx:.1f},{y:.1f} {x + w:.1f},{y + h / 2:.1f} {cx:.1f},{y + h:.1f} {x:.1f},{y + h / 2:.1f}" fill="#fff" stroke="#94a3b8" stroke-width="1.5"/>')
        else:
            parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="{(h / 2 if sh == "pill" else 10):.1f}" fill="#fff" stroke="#94a3b8" stroke-width="1.5"/>')
            if sh == "cylinder":
                parts.append(f'<ellipse cx="{cx:.1f}" cy="{y + 7:.1f}" rx="{w / 2 - 2:.1f}" ry="5" fill="#f1f5f9" stroke="#94a3b8" stroke-width="1.2"/>')
        tspans = "".join(f'<tspan x="{cx:.1f}" dy="{0 if li == 0 else 16}">{_esc(ln)}</tspan>' for li, ln in enumerate(lines))
        parts.append(f'<text x="{cx:.1f}" y="{y0:.1f}" text-anchor="middle" font-size="13" font-weight="600" fill="#111827">{tspans}</text>')
        if sub_lines:
            stspans = "".join(f'<tspan x="{cx:.1f}" dy="{0 if li == 0 else 14}">{_esc(ln)}</tspan>' for li, ln in enumerate(sub_lines))
            parts.append(f'<text x="{cx:.1f}" y="{y0 + (len(lines) - 1) * 16 + 15:.1f}" text-anchor="middle" font-size="11" fill="#475569">{stspans}</text>')
    parts.append("</g></svg></div>")
    return "".join(parts)


def _normalize_visual(block: Mapping[str, Any]) -> dict[str, Any]:
    vis, src, cap = _text_of(block.get("visual")), str(block.get("source") or ""), block.get("caption")
    if vis in ("chart", "compare", "arch"):
        try:
            p = redact_json(json.loads(src))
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


class _Renderer:
    def __init__(
        self,
        links: Mapping[str, str | None] | None,
        drive_id: str | None,
        resolve_change: Callable[[str], Mapping[str, Any] | None] | None,
    ) -> None:
        self.links, self.drive_id, self.resolve_change, self._seq = links, drive_id, resolve_change, 0

    def next_uid(self) -> str:
        self._seq += 1
        return f"g{self._seq}"

    def safe_href(self, raw: Any, *, allow_relative: bool = False) -> str | None:
        if not isinstance(raw, str):
            return None
        t = raw.strip()
        if not t or _CTRL_BAD.search(t) or t.startswith("//"):
            return None
        if t.startswith("https://"):
            u = urlsplit(t)
            return t if u.scheme == "https" and u.hostname and u.username is None and u.password is None else None
        if allow_relative and _REL_PATH.fullmatch(t) and ".." not in t.split("/"):
            return f"{t}?drive={quote(self.drive_id, safe='')}" if t.startswith("/api/pages/") and self.drive_id and "?" not in t else t
        return None

    def inline(self, text: Any) -> str:
        if not (s := str(text or "")):
            return ""

        def on_match(m: re.Match[str]) -> str:
            if m[1] is not None:
                return f"<code>{_esc(m[1])}</code>"
            if m[2] is not None and m[3] is not None:
                if not (label := m[3].strip()):
                    return _esc(m[0])
                href = self.safe_href(self.links.get(m[2]) if self.links is not None else None, allow_relative=True)
                return _anchor(href, label) if href else _esc(label)
            label, href = m[4].strip(), self.safe_href(m[5], allow_relative=False)
            return _anchor(href, label) if href and label else _esc(m[0])

        return _scan(_INLINE_RE, s, on_match, _emph)

    def inline_ml(self, text: Any) -> str:
        return "<br>".join(self.inline(line) for line in str(text or "").replace("\r", "").split("\n"))

    def figure(self, body: str, caption: Any) -> str:
        return f"<figure>{body}<figcaption>{self.inline(cap)}</figcaption></figure>" if (cap := _text_of(caption)) else body

    def rec_box(self, rec: str, reason: str) -> str:
        return f'<div class="card rec-box">{_badge("Recommended", extra="rec")}{f" <strong>{_esc(rec)}</strong>" if rec else ""}{f"<p>{self.inline_ml(reason)}</p>" if reason else ""}</div>'

    def glance(self, rows: Sequence[tuple[str, str]], tone: str) -> str:
        divs = "".join(f'<div><span class="eyebrow">{lbl}</span>{self.inline(val)}</div>' for lbl, val in rows if val)
        return f'<section class="glance" data-tone="{tone}">{divs}</section>' if divs else ""

    def table(self, columns: Any, rows: Any, *, caption: Any = None) -> str:
        cols = [str(c) if c is not None else "" for c in columns] if isinstance(columns, list | tuple) else []
        norm: list[tuple[list[tuple[str, str | None]], str | None]] = []
        for row in rows if isinstance(rows, list | tuple) else ():
            is_m = isinstance(row, Mapping)
            cells = row.get("cells") if is_m else row
            if not isinstance(cells, list | tuple):
                continue
            rtone = _tone(row.get("tone")) if is_m and row.get("tone") in _TONES else None
            mapped = [
                (str(c.get("text", "")), _tone(c.get("tone")) if c.get("tone") in _TONES else None) if isinstance(c, Mapping) else ("" if c is None else str(c), None)
                for c in cells
            ]
            if any(t.strip() for t, _ in mapped):
                norm.append((mapped, rtone))
        if not norm:
            return ""
        ncol, has_cols = max(len(cols), *(len(r) for r, _ in norm)), any(c.strip() for c in cols)
        parts = ['<div class="table-wrap"><table>']
        if cap := _text_of(caption):
            parts.append(f"<caption>{self.inline(cap)}</caption>")
        if has_cols:
            ths = "".join(f'<th scope="col">{self.inline(cols[i] if i < len(cols) else "")}</th>' for i in range(ncol))
            parts.append(f"<thead><tr>{ths}</tr></thead>")
        body_rows: list[str] = []
        for cells, rtone in norm:
            tds = []
            for i in range(ncol):
                txt, ctone = cells[i] if i < len(cells) else ("", None)
                ta = f' data-tone="{ctone}"' if ctone else ""
                la = f' data-label="{_esc(cols[i].strip())}"' if has_cols and i < len(cols) and cols[i].strip() else ""
                tds.append(f"<td{ta}{la}>{self.inline(txt)}</td>")
            rta = f' data-tone="{rtone}"' if rtone else ""
            body_rows.append(f"<tr{rta}>{''.join(tds)}</tr>")
        parts.append(f"<tbody>{''.join(body_rows)}</tbody></table></div>")
        return "".join(parts)

    def prose(self, text: Any) -> str:
        lines, out, i = str(text or "").replace("\r", "").split("\n"), [], 0
        n = len(lines)
        pipe = lambda ln: [c.strip() for c in ln.strip().strip("|").split("|")]
        while i < n:
            line = lines[i]
            if not line.strip():
                i += 1
                continue
            if fm := re.match(r"^\s*```([^\s]*)", line):
                code, i = [], i + 1
                while i < n and not re.match(r"^\s*```", lines[i]):
                    code.append(lines[i])
                    i += 1
                i += 1 if i < n else 0
                out.append(_code_box("\n".join(code), fm[1] or ""))
            elif hm := re.match(r"^(#{1,4})\s+(.+)", line):
                lvl = min(6, len(hm[1]) + 2)
                out.append(f"<h{lvl}>{self.inline(hm[2])}</h{lvl}>")
                i += 1
            elif re.match(r"^\s*([-*_])(?:\s*\1){2,}\s*$", line):
                out.append("<hr>")
                i += 1
            elif "|" in line and i + 1 < n and re.match(r"^\s*\|?\s*:?-{3}", lines[i + 1]):
                cols, rows, i = pipe(line), [], i + 2
                while i < n and "|" in lines[i] and lines[i].strip():
                    rows.append(pipe(lines[i]))
                    i += 1
                if tbl := self.table(cols, rows):
                    out.append(tbl)
            elif re.match(r"^\s*(?:[-*+]\s|\d+\.\s)", line):
                ordered = bool(re.match(r"^\s*\d+\.", line))
                pat, items = (r"^\s*\d+\.\s" if ordered else r"^\s*[-*+]\s"), []
                while i < n and re.match(pat, lines[i]):
                    item = re.sub(r"^\s*(?:[-*+]|\d+\.)\s+", "", lines[i])
                    item = re.sub(r"^\[([ xX])\]\s", lambda m: "✓ " if m[1].lower() == "x" else "○ ", item)
                    items.append(f"<li>{self.inline(item)}</li>")
                    i += 1
                tag = "ol" if ordered else "ul"
                out.append(f"<{tag}>{''.join(items)}</{tag}>")
            elif re.match(r"^\s*>\s?", line):
                q = []
                while i < n and re.match(r"^\s*>", lines[i]):
                    q.append(re.sub(r"^\s*>\s?", "", lines[i]))
                    i += 1
                out.append(f"<blockquote>{self.inline_ml(chr(10).join(q))}</blockquote>")
            else:
                para, i = [line], i + 1
                while (
                    i < n
                    and lines[i].strip()
                    and not re.match(r"^(?:#{1,4}\s|\s*```|\s*>\s?|\s*[-*+]\s|\s*\d+\.\s)", lines[i])
                    and not ("|" in lines[i] and i + 1 < n and re.match(r"^\s*\|?\s*:?-{3}", lines[i + 1]))
                ):
                    para.append(lines[i])
                    i += 1
                out.append(f"<p>{self.inline_ml(chr(10).join(para))}</p>")
        return "".join(out)

    def media(self, item: Mapping[str, Any], kind: str) -> str:
        alt = _text_of(item.get("alt")) or _text_of(item.get("title")) or _text_of(item.get("description"))
        extra = _text_of(item.get("description"))
        href = self.safe_href(item.get("src"), allow_relative=False)
        bits = [
            f'<span class="eyebrow">{_esc(f"{kind.capitalize()} description")}</span>',
            f"<span>{self.inline(alt)}</span>" if alt else f'<span class="muted">Read-only {_esc(kind)} (external media blocked by CSP).</span>',
        ]
        if extra and extra != alt:
            bits.append(f" — <span>{self.inline(extra)}</span>")
        if href:
            bits.append(f' · {_anchor(href, f"Open {kind}")}')
        return self.figure(f'<div class="media-card">{"".join(bits)}</div>', item.get("caption"))

    def chart(self, block: Mapping[str, Any]) -> str:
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
        sttl = _text_of(spec.get("title")) or (_text_of(spec["title"].get("text")) if isinstance(spec.get("title"), Mapping) else "")
        if not pts:
            return '<p class="muted">No chart data.</p>'
        series, xcats = list(dict.fromkeys(s for _, _, s in pts)), list(dict.fromkeys(x for x, _, _ in pts))
        lut, max_v = {(s, x): y for x, y, s in pts}, max([1.0, *(max(0.0, y) for _, y, _ in pts)])
        step = (10 ** math.floor(math.log10(max_v))) / 2
        nice = math.ceil(max_v / step) * step
        ticks = [nice * i / 4 for i in range(5)]
        tick_strs = [str(int(v)) if v.is_integer() else f"{v:.1f}" for v in ticks]
        w = 420
        pl = max(48, max(len(t) for t in tick_strs) * 7 + (24 if yl else 14))
        pr = max(20, min(56, math.ceil(len(xcats[-1]) * 3.5) + 6)) if kind != "bar" else 18
        legend_rows: list[list[tuple[int, str, float]]] = []
        if len(series) > 1:
            row, rx = [], float(pl)
            for i, ser in enumerate(series):
                iw = len(ser) * 7.2 + 28
                if row and rx + iw > w - 12:
                    legend_rows.append(row)
                    row, rx = [], float(pl)
                row.append((i, ser, rx))
                rx += iw
            legend_rows.append(row)
        pt_y, pb = 14 + len(legend_rows) * 18, (46 if xl else 30)
        h = pt_y + 150 + pb
        pw, ph = w - pl - pr, h - pt_y - pb
        slot = pw / max(1, len(xcats))
        gw, bw = min(slot * 0.72, 64 * len(series)), max(6.0, min(slot * 0.72, 64 * len(series)) / len(series) - 2)
        xpos = lambda ci: pl + ci * slot + slot / 2 if kind == "bar" else (pl + pw / 2 if len(xcats) == 1 else pl + (ci / (len(xcats) - 1)) * pw)
        yat = lambda v: pt_y + ph - (max(0.0, v) / nice) * ph
        aria = _text_of(block.get("title")) or sttl or _text_of(block.get("caption")) or "Chart"
        desc = "; ".join(f"{x} ({s}): {y:g}" if len(series) > 1 else f"{x}: {y:g}" for x, y, s in pts)
        head = f"<h3>{_esc(sttl)}</h3>" if sttl and sttl != _text_of(block.get("title")) else ""
        svg = [f'<svg class="chart-svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" role="img" aria-label="{_esc(aria)}"><title>{_esc(aria)}</title><desc>{_esc(desc)}</desc>']
        for ri, row in enumerate(legend_rows):
            ly = 8 + ri * 18
            for si, ser, rx in row:
                svg.append(f'<rect x="{rx:.1f}" y="{ly}" width="10" height="10" rx="2" fill="{_PALETTE[si % len(_PALETTE)]}"/><text x="{rx + 14:.1f}" y="{ly + 9.5}" font-size="11.5" fill="#111827">{_esc(ser)}</text>')
        for v, ts in zip(ticks, tick_strs):
            y = yat(v)
            svg.append(f'<line x1="{pl}" y1="{y:.1f}" x2="{w - pr}" y2="{y:.1f}" stroke="#e2e8f0"/><text x="{pl - 8}" y="{y + 4:.1f}" text-anchor="end" font-size="11.5" fill="#475569">{ts}</text>')
        svg.append(f'<line x1="{pl}" y1="{pt_y + ph}" x2="{w - pr}" y2="{pt_y + ph}" stroke="#cbd5e1"/>')
        stride = max(1, math.ceil(len(xcats) / 6))
        for ci, cat in enumerate(xcats):
            if ci % stride == 0 or (kind != "bar" and ci == len(xcats) - 1):
                svg.append(f'<text x="{xpos(ci):.1f}" y="{h - (24 if xl else 10)}" text-anchor="middle" font-size="11.5" fill="#475569">{_esc(cat)}</text>')
        if kind == "bar":
            for ci, cat in enumerate(xcats):
                for si, ser in enumerate(series):
                    if (val := lut.get((ser, cat))) is not None:
                        bh = (max(0.0, val) / nice) * ph
                        svg.append(f'<rect x="{xpos(ci) - gw / 2 + si * (bw + 2):.1f}" y="{pt_y + ph - bh:.1f}" width="{bw:.1f}" height="{bh:.1f}" rx="3" fill="{_PALETTE[si % len(_PALETTE)]}"><title>{_esc(f"{cat}: {val:g}")}</title></rect>')
        else:
            for si, ser in enumerate(series):
                col = _PALETTE[si % len(_PALETTE)]
                if sp := [(xpos(ci), yat(lut[(ser, cat)]), cat, lut[(ser, cat)]) for ci, cat in enumerate(xcats) if (ser, cat) in lut]:
                    lp = " ".join(f"{'M' if k == 0 else 'L'}{px:.1f},{py:.1f}" for k, (px, py, _, _) in enumerate(sp))
                    if kind == "area":
                        svg.append(f'<path d="{lp} L{sp[-1][0]:.1f},{pt_y + ph} L{sp[0][0]:.1f},{pt_y + ph} Z" fill="{col}" fill-opacity="0.14"/>')
                    svg.append(f'<path d="{lp}" fill="none" stroke="{col}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>')
                    svg.extend(f'<circle cx="{px:.1f}" cy="{py:.1f}" r="3.2" fill="{col}"><title>{_esc(f"{cat}: {val:g}")}</title></circle>' for px, py, cat, val in sp)
        if xl:
            svg.append(f'<text x="{pl + pw / 2:.1f}" y="{h - 5}" text-anchor="middle" font-size="12" fill="#475569">{_esc(xl)}</text>')
        if yl:
            svg.append(f'<text x="14" y="{pt_y + ph / 2:.1f}" text-anchor="middle" font-size="12" fill="#475569" transform="rotate(-90 14 {pt_y + ph / 2:.1f})">{_esc(yl)}</text>')
        svg.append("</svg>")
        cols = [xl or "Item", *series] if len(series) > 1 else [xl or "Item", yl or "Value"]
        rows = [[cat, *(f"{lut[(s, cat)]:g}" if (s, cat) in lut else "" for s in series)] for cat in xcats]
        return head + "".join(svg) + self.table(cols, rows)

    def arch(self, doc: Mapping[str, Any], fallback_title: str) -> str:
        heading = _text_of(doc.get("title")) or _text_of(doc.get("name"))
        groups = [{"id": g["id"], "label": _text_of(g.get("label")) or g["id"], "parent": g.get("in") if isinstance(g.get("in"), str) else None} for g in (doc.get("groups") or ()) if isinstance(g, Mapping) and isinstance(g.get("id"), str)]
        raw_nodes = [n for n in (doc.get("nodes") or ()) if isinstance(n, Mapping) and isinstance(n.get("id"), str)]
        nodes = [{"id": n["id"], "label": _text_of(n.get("name")) or n["id"], "sub": _text_of(n.get("medium")) or _text_of(n.get("role")) or _text_of(n.get("kind")), "group": n.get("group") if isinstance(n.get("group"), str) else None} for n in raw_nodes]
        edges = [{"from": e["from"], "to": e["to"], "label": _text_of(e.get("label")), "dashed": e.get("kind") in ("copy", "async"), "thick": False} for e in (doc.get("edges") or ()) if isinstance(e, Mapping) and isinstance(e.get("from"), str) and isinstance(e.get("to"), str)]
        parts = [f"<h3>{_esc(heading)}</h3>"] if heading else []
        if nodes:
            desc = "; ".join(filter(None, [heading, *(f"{n['label']} ({n['sub']})" if n["sub"] else n["label"] for n in nodes)]))
            parts.append(_render_graph_svg(nodes, edges, groups=groups, aria_label=heading or fallback_title, desc=desc, uid=self.next_uid()))
            dl = []
            for n in raw_nodes:
                bits = list(dict.fromkeys(x for x in (_text_of(n.get("role")), _text_of(n.get("medium")), _text_of(n.get("kind")), _text_of(n.get("status"))) if x))
                badges = [b["text"].strip() for b in (n.get("badges") or ()) if isinstance(b, Mapping) and isinstance(b.get("text"), str) and b["text"].strip()]
                if bits or badges:
                    dl.append(f"<dt>{_esc(_text_of(n.get('name')) or n['id'])} {' '.join(_badge(b) for b in badges)}</dt><dd>{self.inline(' · '.join(bits))}</dd>")
            if dl:
                parts.append(f'<dl class="arch-dl">{"".join(dl)}</dl>')
        for st in (s for s in (doc.get("stories") or ()) if isinstance(s, Mapping) and isinstance(s.get("steps"), list)):
            if sl := _text_of(st.get("label")):
                parts.append(f"<h4>{_esc(sl)}</h4>")
            if lis := "".join(f'<li>{self.inline(step.get("say", ""))}</li>' for step in st["steps"] if isinstance(step, Mapping) and _text_of(step.get("say"))):
                parts.append(f"<ol>{lis}</ol>")
        if nlis := "".join(f'<li>{self.inline(note["text"])}</li>' for note in (doc.get("notes") or ()) if isinstance(note, Mapping) and _text_of(note.get("text"))):
            parts.append(f"<ul>{nlis}</ul>")
        return "".join(parts)

    def change(self, block: Mapping[str, Any]) -> str:
        cid = _text_of(block.get("change")) or _text_of(block.get("key"))
        raw_det = block.get("change_detail") if isinstance(block.get("change_detail"), Mapping) else (self.resolve_change(cid) if cid and self.resolve_change else None)
        det = redact_json(raw_det) if isinstance(raw_det, Mapping) else None
        src = {**(det or {}), **{k: v for k, v in block.items() if k not in ("kind", "change_detail") and v is not None}}
        secs = src.get("sections") if isinstance(src.get("sections"), Mapping) else {}
        title, branch, base = _text_of(secs.get("title")) or _text_of(src.get("title")), _text_of(src.get("branch")), _text_of(src.get("base"))
        url = self.safe_href(src.get("url"), allow_relative=False)
        parts = ['<div class="card">']
        head_bits = [f"<code>{_esc(cid)}</code>" for _ in (0,) if cid] + [f"<strong>{_esc(title)}</strong>" for _ in (0,) if title and title != cid]
        if st := _text_of(src.get("status")):
            head_bits.append(_badge(st, _tone(src.get("tone") or st)))
        if head_bits:
            parts.append(f'<div class="card-head">{" ".join(head_bits)}</div>')
        meta = ([f"<code>{_esc(branch)}</code> → <code>{_esc(base)}</code>"] if branch and base else [f"<code>{_esc(branch or base)}</code>"] if (branch or base) else []) + ([_anchor(url, "View pull request")] if url else [])
        if meta:
            parts.append(f'<p class="muted">{" · ".join(meta)}</p>')
        if isinstance(lead := src.get("lead"), Mapping):
            parts.extend(f'<p><span class="eyebrow">{lbl}</span>{self.inline(v)}</p>' for k, lbl in (("what", "What"), ("why", "Why")) if (v := _text_of(lead.get(k))))
        if (rec := _text_of(src.get("recommended"))) or (reason := _text_of(src.get("reason"))):
            parts.append(self.rec_box(rec, reason))
        desc = _text_of(secs.get("description")) or _text_of(src.get("body"))
        if desc:
            parts.append(self.prose(desc))
        norm_d = " ".join(desc.split()).lower()
        for k, lbl in _CHANGE_SECS:
            if (sv := _text_of(secs.get(k))) and " ".join(sv.split()).lower() not in norm_d:
                parts.append(f'<p><span class="eyebrow">{lbl}</span></p>{self.prose(sv)}')
        if isinstance(checks := src.get("checks"), Mapping):
            items = checks.get("items") if isinstance(checks.get("items"), list) else [{"name": k, "state": v} for k, v in checks.items() if isinstance(v, str)]
            if clis := "".join(f'<li class="check-item">{_esc(it.get("name", ""))} {_badge(str(it.get("state", "")), _tone(it.get("state")))}</li>' for it in items if isinstance(it, Mapping) and _text_of(it.get("name"))):
                parts.append(f'<p><span class="eyebrow">Checks</span></p><ul class="check-list">{clis}</ul>')
        if isinstance(rev := src.get("review"), Mapping):
            if rb := [b for b in [_text_of(rev.get("decision")), *(f"{r.get('author', '')}: {r.get('state', '')}" for r in (rev.get("reviewers") or ()) if isinstance(r, Mapping) and r.get("author"))] if b]:
                parts.append(f'<p><span class="eyebrow">Review</span>{_esc(" · ".join(rb))}</p>')
        elif isinstance(rev, str) and rev.strip():
            parts.append(f'<p><span class="eyebrow">Review</span>{_esc(rev.strip())}</p>')
        if isinstance(opts := src.get("options"), list) and opts:
            parts.append(f'<p><span class="eyebrow">Options</span>{_esc(", ".join(str(o.get("label") if isinstance(o, Mapping) else o) for o in opts))}</p>')
        parts.extend(self.media(m, _text_of(m.get("kind")) or "media") for m in (src.get("media") or ()) if isinstance(m, Mapping))
        parts.extend(self.inner({**d, "kind": "diagram"})[0] for d in (src.get("diagrams") or ()) if isinstance(d, Mapping))
        if isinstance(stk := src.get("stack"), Mapping) and isinstance(stk.get("items"), list):
            if slis := "".join(f'<li>{_esc(it.get("key", ""))} {_esc(it.get("title", ""))}{" (current)" if it.get("current") else ""}</li>' for it in stk["items"] if isinstance(it, Mapping)):
                parts.append(f'<p><span class="eyebrow">Stack</span></p><ol>{slis}</ol>')
        if isinstance(files := src.get("files"), list) and (fl := [f for f in files if isinstance(f, str) and f.strip()]):
            flist = f"<ul>{''.join(f'<li><code>{_esc(f)}</code></li>' for f in fl)}</ul>"
            parts.append(_fold(f"Files changed ({len(fl)})", flist) if len(fl) > 8 else f'<p><span class="eyebrow">Files ({len(fl)})</span></p>{flist}')
        parts.append("</div>")
        return "".join(parts)

    def inner(self, raw_block: Mapping[str, Any]) -> tuple[str, bool]:
        block = {**raw_block, **_normalize_visual(raw_block)} if raw_block.get("kind") == "visual" else raw_block
        kind = block.get("kind")
        if kind == "text":
            return (self.prose(block["text"]) if _text_of(block.get("text")) else ""), True
        if kind == "story":
            if beats := [b for b in (block.get("beats") or ()) if isinstance(b, Mapping) and _text_of(b.get("text"))]:
                return "".join(f'<div class="card"><h4>{_esc(_text_of(b.get("label")) or "Beat")}</h4>{self.prose(b["text"])}</div>' for b in beats), False
            hap, mat = _text_of(block.get("happened")), _text_of(block.get("matters"))
            rulings = [r.strip() for r in (block.get("rulings") or ()) if isinstance(r, str) and r.strip()]
            if not (hap or mat or rulings):
                return "", False
            parts = ['<div class="card">']
            if hap:
                parts.append(f'<div class="story-beat"><span class="eyebrow">What happened</span>{self.inline_ml(hap)}</div>')
            if mat:
                parts.append(f'<div class="story-beat"><span class="eyebrow">Why it matters</span>{self.inline_ml(mat)}</div>')
            if rulings:
                parts.append(_fold(f"Your standing words ({len(rulings)})", "".join(f"<blockquote>{self.inline_ml(r)}</blockquote>" for r in rulings)))
            return "".join((*parts, "</div>")), False
        if kind in ("callout", "risk"):
            txt, ttl = _text_of(block.get("text")), _text_of(block.get("title"))
            if not (txt or ttl):
                return "", True
            tone = ("bad" if block.get("tone") == "bad" else "warn") if kind == "risk" else _tone(block.get("tone"))
            head = ttl or ("Risk to weigh" if kind == "risk" else "")
            return f'<aside class="{kind}" data-tone="{tone}">{f"<strong>{_esc(head)}</strong>" if head else ""}{self.prose(txt) if txt else ""}</aside>', True
        if kind == "table":
            return self.table(block.get("columns"), block.get("rows"), caption=block.get("caption")), False
        if kind == "options":
            opts = [o for o in (block.get("options") or ()) if isinstance(o, Mapping) and _text_of(o.get("label"))]
            rec, reason = _text_of(block.get("recommended")), _text_of(block.get("reason"))
            if not (opts or rec or reason):
                return "", False
            parts = ['<div data-readonly-options="true">']
            if rec or reason:
                parts.append(self.rec_box(rec, reason))
            if opts:
                lis = []
                for o in opts:
                    lbl, det, cost = _text_of(o.get("label")), _text_of(o.get("detail")), _text_of(o.get("cost"))
                    is_rec = bool(rec and lbl == rec)
                    rec_attr = ' data-recommended="true"' if is_rec else ""
                    rec_b = f' {_badge("Recommended", extra="rec")}' if is_rec else ""
                    cost_p = f'<p class="muted">Cost: {self.inline(cost)}</p>' if cost else ""
                    lis.append(
                        f'<li class="option-card"{rec_attr}>'
                        f'<div class="card-head"><strong>{_esc(lbl)}</strong>{rec_b}</div>'
                        f'{f"<p>{self.inline_ml(det)}</p>" if det else ""}{cost_p}</li>'
                    )
                parts.append(f'<ul class="options-list">{"".join(lis)}</ul>')
            return "".join((*parts, "</div>")), False
        if kind == "compare":
            if not (opts := [o for o in (block.get("options") or ()) if isinstance(o, Mapping)]):
                return "", False
            cards = []
            for o in opts:
                ttl = _text_of(o.get("title")) or _text_of(o.get("name")) or "Option"
                rec_b = f' {_badge("Recommended", extra="rec")}' if o.get("recommended") else ""
                cparts = [f'<article class="card"><div class="card-head"><strong>{_esc(ttl)}</strong>{rec_b}</div>']
                cparts.extend(f"<p>{self.inline(v)}</p>" for k in ("consequence", "detail", "summary") if (v := _text_of(o.get(k))))
                if cost := _text_of(o.get("cost")):
                    cparts.append(f'<p class="muted">Cost: {self.inline(cost)}</p>')
                if isinstance(o.get("code"), str) and o["code"].strip():
                    cparts.append(_code_box(o["code"], str(o.get("language") or "")))
                if isinstance(pts := o.get("points"), list) and pts:
                    plis = []
                    for pt in (p.strip() for p in pts if isinstance(p, str) and p.strip()):
                        pm = re.match(r"^([+-])\s+", pt)
                        cls = ' class="pt-plus"' if pm and pm[1] == "+" else ' class="pt-minus"' if pm else ""
                        plis.append(f"<li{cls}>{self.inline(pt[pm.end() :] if pm else pt)}</li>")
                    if plis:
                        cparts.append(f"<ul>{''.join(plis)}</ul>")
                cards.append("".join((*cparts, "</article>")))
            return self.figure(f'<div class="grid2">{"".join(cards)}</div>', block.get("caption")), False
        if kind == "before_after":
            if block.get("before") is None and block.get("after") is None:
                return "", False
            sides = []
            for key, fb in (("before", "Before"), ("after", "After")):
                s = block.get(key)
                if isinstance(s, str):
                    sides.append(f'<div class="card"><span class="eyebrow">{fb}</span>{self.prose(s)}</div>')
                elif isinstance(s, Mapping):
                    lbl = _text_of(s.get("label")) or fb
                    has_txt, has_media = bool(_text_of(s.get("text"))), bool(_text_of(s.get("src")) or _text_of(s.get("alt")))
                    inner = (self.prose(s["text"]) + self.media(s, "image")) if has_txt and has_media else self.figure(self.prose(s["text"]), s.get("caption")) if has_txt else self.media(s, "image")
                    sides.append(f'<div class="card"><span class="eyebrow">{_esc(lbl)}</span>{inner}</div>')
            return self.figure(f'<div class="grid2">{"".join(sides)}</div>', block.get("caption")), False
        if kind == "links":
            raw_items = block.get("items") if isinstance(block.get("items"), list) else block.get("links") if isinstance(block.get("links"), list) else ()
            lis = []
            for it in (x for x in raw_items if isinstance(x, Mapping)):
                if not it.get("href") and not it.get("url") and isinstance(tgt := it.get("target"), str) and tgt.strip():
                    href = self.safe_href(self.links.get(tgt.strip()) if self.links is not None else None, allow_relative=True)
                else:
                    raw_h = it.get("href") or it.get("url") or ""
                    pid = raw_h.strip().removeprefix("/api/pages/") if isinstance(raw_h, str) and raw_h.strip().startswith("/api/pages/") else ""
                    href = self.safe_href(self.links[pid], allow_relative=True) if pid and self.links is not None and isinstance(self.links.get(pid), str) else self.safe_href(raw_h, allow_relative=False)
                if not (lbl := _text_of(it.get("label")) or _text_of(it.get("title")) or (href or "")):
                    continue
                note = _text_of(it.get("note")) or _text_of(it.get("description"))
                nhtml = f' — <span class="muted">{self.inline(note)}</span>' if note else ""
                lis.append(f"<li>{_anchor(href, lbl) if href else _esc(lbl)}{nhtml}</li>")
            return (f'<ul class="links-list">{"".join(lis)}</ul>' if lis else ""), False
        if kind == "status":
            if items := [x for x in (block.get("items") or ()) if isinstance(x, Mapping)]:
                lis = "".join(
                    f'<li>{_badge(_text_of(it.get("state")) or "status", _tone(it.get("state")))} '
                    f'{"<strong>" + self.inline(it["label"]) + "</strong> " if _text_of(it.get("label")) else ""}{self.inline(it.get("text", ""))}</li>'
                    for it in items
                )
                return f'<ul class="status-list">{lis}</ul>', False
            st, ch, nx, why, pt, state = (_text_of(block.get(k)) for k in ("status", "changed", "next", "why", "text", "state"))
            if st or ch or nx or why:
                rows = [("Status", st), ("What changed", ch), ("Next", f"{nx} — {why}" if nx and why else nx), ("Why", "" if nx else why), ("Note", pt if pt not in (st, nx) else "")]
                return self.glance(rows, _tone(block.get("tone") or state or st)), True
            if state or pt:
                lbl = state or "waiting"
                return f"<p>{_badge(lbl, _tone(lbl))} {self.inline(pt)}</p>", True
            return "", True
        if kind == "chart":
            return self.figure(self.chart(block), block.get("caption")), False
        if kind == "diagram":
            if isinstance(arch := block.get("arch"), Mapping):
                return self.figure(self.arch(arch, _text_of(block.get("title")) or "Architecture diagram"), block.get("caption")), False
            fmt, src = ("dot" if block.get("format") == "dot" else "mermaid"), str(block.get("source") or "")
            acc_t, acc_d = _extract_acc(src)
            acc_p = f'<p class="muted">{_esc(" — ".join(x for x in (acc_t, acc_d) if x))}</p>' if (acc_t or acc_d) else ""
            if parsed := _parse_flow(fmt, src):
                direction, nodes, edges, groups = parsed
                aria = acc_t or _text_of(block.get("title")) or _text_of(block.get("caption")) or f"{fmt} diagram"
                summary = "; ".join(f"{e['from']} -> {e['to']}" + (f" ({e['label']})" if e.get("label") else "") for e in edges)
                svg = _render_graph_svg(nodes, edges, direction=direction, groups=groups, aria_label=aria, desc=" · ".join(x for x in (acc_d, summary) if x), uid=self.next_uid())
                return self.figure(svg + acc_p, block.get("caption")), False
            return self.figure(_code_box(src, fmt) + acc_p, block.get("caption")), False
        if kind == "code":
            return self.figure(_code_box(block.get("source") or "", str(block.get("language") or "")), block.get("caption")), False
        if kind in ("image", "video"):
            return self.media(block, kind), False
        if kind == "change":
            return self.change(block), False
        if kind == "tasks":
            if ts := [t for t in (block.get("tasks") or ()) if isinstance(t, Mapping)]:
                lis = "".join(
                    f'<li>{_badge(_text_of(t.get("state")) or "todo", _tone(t.get("state")))} <strong>{self.inline(t.get("title", ""))}</strong>'
                    f'{" · " + _esc(t["role"]) if _text_of(t.get("role")) else ""}'
                    f'{" — " + self.inline(d) if (d := _text_of(t.get("detail") or t.get("text"))) else ""}</li>'
                    for t in ts
                )
                return f'<ul class="status-list">{lis}</ul>', False
            return "", False
        if kind in ("progress", "path"):
            if steps := [s for s in (block.get("steps") or ()) if isinstance(s, Mapping)]:
                lis = "".join(
                    f'<li>{_badge(_text_of(s.get("state")) or "pending", _tone(s.get("state")))} <strong>{self.inline(s.get("label", ""))}</strong>'
                    f'{_esc(f" ({s['done']}/{s['total']})") if isinstance(s.get("done"), int) and isinstance(s.get("total"), int) else ""}'
                    f'{" — " + self.inline(s["text"]) if _text_of(s.get("text")) else ""}'
                    f'{self.media(s["image"], "image") if isinstance(s.get("image"), Mapping) else ""}</li>'
                    for s in steps
                )
                tag = "ol" if kind == "path" else "ul"
                return f'<{tag} class="status-list">{lis}</{tag}>', False
            return "", False
        if kind == "timeline":
            if evs := [e for e in (block.get("events") or ()) if isinstance(e, Mapping)]:
                lis = "".join(
                    f'<li><code>{_esc(e.get("at", ""))}</code> {_badge(_text_of(e.get("kind")) or "event", _tone(e.get("tone") or e.get("kind")))} {self.inline(e.get("text", ""))}</li>'
                    for e in evs
                )
                return f'<ul class="status-list">{lis}</ul>', False
            return "", False
        if kind == "custom":
            static = _extract_static_html(str(block.get("html") or ""))
            cparts = ['<p class="muted">Interactive preview is available in the dashboard; static text shown below.</p>'] if _text_of(block.get("code")) else []
            if static:
                cparts.append(f"<ul>{''.join(f'<li>{_esc(s)}</li>' for s in static)}</ul>" if len(static) > 1 else f"<p>{_esc(static[0])}</p>")
            return (self.figure(f'<div class="custom-static" data-block-kind="custom">{"".join(cparts)}</div>', block.get("caption")) if cparts else ""), False
        return (self.figure(self.prose(block["text"]), block.get("caption")) if _text_of(block.get("text")) else ""), True

    def block(self, block: Mapping[str, Any], *, heading_tag: str = "h2", skip_title: str = "", wrap: bool = True) -> str:
        kind = block.get("kind")
        inner, consumed_text = self.inner(block)
        ttl = _text_of(block.get("title"))
        show_ttl = ttl if ttl and ttl != skip_title and kind not in ("callout", "risk") else ""
        intro = _text_of(block.get("text")) if not consumed_text else ""
        if not (inner or show_ttl or intro):
            return ""
        if wrap and kind == "text":
            return (f"<{heading_tag}>{_esc(show_ttl)}</{heading_tag}>" if show_ttl else "") + inner
        if kind in ("callout", "risk"):
            return inner
        body = "".join((
            f"<{heading_tag}>{_esc(show_ttl)}</{heading_tag}>" if show_ttl else "",
            f"<p>{self.inline_ml(intro)}</p>" if intro else "",
            inner,
        ))
        return f'<section class="block" data-block-kind="{_esc(kind or "")}">{body}</section>' if wrap else body


def render_page_html(
    payload: Mapping[str, Any],
    *,
    drive_id: str | None = None,
    resolve_change: Callable[[str], Mapping[str, Any] | None] | None = None,
    pre_redacted: bool = False,
) -> bytes:
    """Render a complete, static, zero-JS read-only HTML document for a page."""
    clean = payload if pre_redacted else redact_json(payload)
    r = _Renderer(clean.get("links"), drive_id, resolve_change)
    heading = _text_of(clean.get("title")) or str(clean.get("id") or "")
    parts = [f"<h1>{_esc(REF.sub(r'\2', heading))}</h1>"]
    if story := _text_of(clean.get("story")):
        parts.append(r.prose(story))
    if isinstance(gl := clean.get("glance"), Mapping):
        rows = [("Status", _text_of(gl.get("status"))), ("What changed", _text_of(gl.get("changed"))), ("Next", _text_of(gl.get("next")))]
        if g_html := r.glance(rows, _tone(gl.get("tone"), "info")):
            parts.append(g_html)
    blocks = clean.get("page_blocks") or ()
    seen_groups: set[str] = set()
    for b in blocks:
        if not isinstance(b, Mapping):
            continue
        if grp := _text_of(b.get("group")):
            if grp in seen_groups:
                continue
            seen_groups.add(grp)
            tabs = []
            for m in blocks:
                if isinstance(m, Mapping) and _text_of(m.get("group")) == grp:
                    tlbl = _text_of(m.get("tab")) or _text_of(m.get("title")) or str(m.get("kind") or "Section").replace("_", " ")
                    if rendered := r.block(m, heading_tag="h4", skip_title=tlbl, wrap=False):
                        tabs.append(_fold(tlbl, rendered, str(m.get("kind") or "")) if m.get("fold") is True else f'<div class="tab-section"><h3>{_esc(tlbl)}</h3>{rendered}</div>')
            if tabs:
                parts.append(f'<section class="block" data-block-kind="group"><h2>{_esc(grp)}</h2>{"".join(tabs)}</section>')
            continue
        if b.get("fold") is True:
            ftitle = _text_of(b.get("title")) or str(b.get("kind") or "Details").replace("_", " ")
            if rendered := r.block(b, heading_tag="h3", skip_title=ftitle, wrap=False):
                parts.append(_fold(ftitle, rendered, str(b.get("kind") or "")))
            continue
        if rendered := r.block(b):
            parts.append(rendered)
    doc = (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{_esc(REF.sub(r'\2', heading))}</title><style>{_CSS}</style></head>"
        f'<body><main>{"".join(parts)}</main></body></html>'
    )
    return doc.encode("utf-8")
