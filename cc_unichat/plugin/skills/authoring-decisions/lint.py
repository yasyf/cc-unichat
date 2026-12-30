"""Check a decision card and its page against the authoring-decisions rules."""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterator, Mapping
from decimal import Decimal
from html.parser import HTMLParser
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    Json = dict[str, "Json"] | list["Json"] | str | int | float | bool | None

SHOWN, STORY_WORDS, BADGE = 3, 40, "Recommended"
ANSWER_PATHS = ("kit.answer", "kit.answers", "data-kit-answer", "kit.ask", "kit.open", "postMessage")
NETWORK = re.compile(r"https?://|<script[^>]*\ssrc=|<link\b|@import|url\((?!\s*[\"']?data:)|\bfetch\(|\bimport\s*\(")
INTERNAL = re.compile(
    r"\b(?:dec|task|run|ask|ruling|page|lane)-\d+\b|\b[a-z]+_[a-z0-9_]+\b"
    r"|\b[\w-]+/[\w./-]+\.(?:py|js|ts|json|md|toml)\b|`"
)
VERDICT = re.compile(r"\brecommend|\bsuggest|\byou should\b|\bbest (?:option|choice|pick)\b", re.I)
TEXT_FIELDS = frozenset(
    "title summary status changed next why text happened matters reason label caption alt consequence detail cost"
    " xLabel yLabel before after".split()
)
SHOW_LISTS = frozenset("columns rows cells beats rulings options points steps events data".split())
JS_TOK = re.compile(
    r'//[^\n]*|/\*.*?\*/|"((?:\\.|[^"\\])*)"|\'((?:\\.|[^\'\\])*)\'|`|\$\{|\{|\}'
    r"|(?<![A-Za-z0-9_$.])((?:\d+(?:_\d+)*(?:\.\d+(?:_\d+)*)?|\.\d+)(?:e[+-]?\d+)?)(?![A-Za-z0-9_])", re.S | re.I,
)
CONTROLS = set("button input select textarea details".split())
VOID = set("area br col embed hr img input link meta source track wbr".split())
DECISION_OPT, MORE_OPTS = re.compile(r"\bdata-option\b"), re.compile(r"^\d+\s+more\s+options?$", re.I)
NUM_RE = re.compile(
    r"(?<![A-Za-z0-9_#])(?<![A-Za-z_]-)(?<!\d\.)(?<!\d,)(\d+(?:,\d{3})*(?:\.\d+)?)(?!\.\d)(?!,\d{3})"
    r"(?!(?:px|em|rem|vh|vw|dvh|svh|lvh|vmin|vmax|ch|ex|fr|deg|rad|grad|turn|pt|pc|cm|mm)\b)"
    r"(?=(?:ms|s|min|hr|h|m|d|x|k|b|kb|mb|gb|tb)?(?![A-Za-z0-9_]))", re.I,
)
NON_DISP = re.compile(
    r"(?:(?:querySelector(?:All)?|getElementById|getElementsBy\w+|closest|matches|(?:set|get|remove|has)Attribute"
    r"|(?:set|get)Property(?:Value)?|(?:add|remove)EventListener)\s*\([^)]*|\.(?:style|dataset)\.\w+\s*="
    r"|\.classList\.\w+\s*\([^)]*)$"
)
CSS_FN = re.compile(
    r"^(?:rgba?|hsla?|oklch|lab|calc|clamp|min|max|repeat|minmax|var|url|cubic-bezier"
    r"|(?:linear|radial)-gradient|translate\w*|scale\w*|rotate\w*|matrix)\s*\(.*\)$", re.I,
)
SRC_COL = re.compile(r"\b(?:source|derivation|basis|from|origin|formula)\b", re.I)
VAL_COL = re.compile(r"\b(?:value|number|figure|amount|metric|output|display)\b", re.I)
SRC_TITLE = re.compile(r"\b(?:number|source|fact)s?\b", re.I)
EMPTY_SRC = re.compile(r"[-—–.?/]+|n/?a|none|tbd|todo|unknown", re.I)


class Applet(HTMLParser):
    def __init__(self, source: str) -> None:
        super().__init__()
        self.nodes, self.shown, self.top, self.buttons, self.open, self.button = [], [], [], [], [], None
        self.feed(source)
        self.close()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        given = {k: v or "" for k, v in attrs}
        if not self.open:
            self.top.append("result" if "aria-live" in given else "other")
        if tag in CONTROLS and self.top[-1] == "other":
            self.top[-1] = "control"
        if "data-option" in given:
            btn = {"label": given["data-option"], "text": [], "hidden": "details" in self.open, "depth": len(self.open)}
            self.buttons.append(btn)
            self.button = btn
        if tag not in VOID:
            self.open.append(tag)

    def handle_endtag(self, tag: str) -> None:
        if tag in self.open:
            del self.open[len(self.open) - 1 - self.open[::-1].index(tag) :]
            if self.button is not None and len(self.open) <= self.button["depth"]:
                self.button = None

    def handle_data(self, data: str) -> None:
        if {"script", "style"} & set(self.open) or not (text := " ".join(data.split())):
            return
        self.nodes.append(text)
        if not ("summary" in self.open and "details" in self.open and MORE_OPTS.fullmatch(text)):
            self.shown.append(text)
        if self.button is not None:
            self.button["text"].append(text)


def _scan_js(code: str, pos: int = 0, stop: bool = False) -> tuple[int, list[tuple[int, str]], list[str]]:
    n, depth, lits, nums = len(code), 0, [], []
    while (m := JS_TOK.search(code, pos)) is not None:
        tok, pos = m[0], m.end()
        if (lit := m[1] if m[1] is not None else m[2]) is not None:
            lits.append((m.start(), lit))
        elif m[3] is not None:
            nums.append(format(Decimal(m[3].replace("_", "")).normalize(), "f"))
        elif tok == "`":
            j, s0, buf = pos, m.start(), []
            while j < n and code[j] != "`":
                if code[j : j + 2] == "${":
                    j, in_l, in_n = _scan_js(code, j + 2, True)
                    lits, nums = lits + in_l, nums + in_n
                    buf.append(" ")
                else:
                    buf.append(code[j : (j := j + (2 if code[j] == "\\" else 1))])
            lits.append((s0, "".join(buf)))
            pos = j + 1
        elif stop and tok in ("{", "}"):
            if tok == "}" and depth == 0:
                return pos, lits, nums
            depth += 1 if tok == "{" else -1
    return n, lits, nums


def js_display(code: str, lits: list[tuple[int, str]] | None = None) -> Iterator[str]:
    for pos, lit in _scan_js(code)[1] if lits is None else lits:
        if (s := lit.strip()) and not (NON_DISP.search(code[max(0, pos - 96) : pos]) or CSS_FN.fullmatch(s)):
            if not (s[0] in "#.[" and " " not in s and "<" not in s):
                yield from Applet(lit).shown


def numbers_in(text: str) -> list[str]:
    return [format(Decimal(m[1].replace(",", "")).normalize(), "f") for m in NUM_RE.finditer(text)]


def is_decision_applet(page: Mapping[str, Any]) -> bool:
    return isinstance(bs := page.get("blocks"), list | tuple) and any(
        isinstance(b, Mapping) and b.get("kind") == "custom" and DECISION_OPT.search(f"{b.get('html')}{b.get('code')}")
        for b in bs
    )


def _source_table(blocks: list[Any]) -> tuple[int | None, dict[str, list[str]], list[str]]:
    found = fb = None
    for i, b in enumerate(blocks):
        if isinstance(b, Mapping) and b.get("kind") == "table":
            cols = [str(c) for c in (b.get("columns") or ())]
            if len(cols) >= 2 and (j := next((k for k, c in enumerate(cols) if SRC_COL.search(c)), None)) is not None:
                found = (i, b, cols, j)
                break
            fb = fb or ((i, b) if SRC_TITLE.search(str(b.get("title", ""))) else None)
    if found is None:
        return (fb[0], {}, [f"source table {fb[1].get('title')!r} needs a Source column"]) if fb else (None, {}, [])
    idx, table, cols, src_i = found
    val_i = next((j for j, c in enumerate(cols) if j != src_i and VAL_COL.search(c)), src_i - 1 if src_i else 1)
    sources, problems = {}, []
    for r_i, row in enumerate(table.get("rows", ())):
        raw = row.get("cells", ()) if isinstance(row, Mapping) else row if isinstance(row, list | tuple) else ()
        cells = [c if isinstance(c, str) else str(c.get("text", "")) if isinstance(c, Mapping) else "" for c in raw]
        val, src = (cells[k].strip() if k < len(cells) else "" for k in (val_i, src_i))
        if not src or EMPTY_SRC.fullmatch(src) or src.casefold() == val.casefold() or not re.search("[A-Za-z]{2}", src):
            problems.append(f"source table row {r_i + 1} ({val or 'empty'}) needs an input fact or derivation")
        else:
            for num in numbers_in(val):
                sources.setdefault(num, []).append(src) if src not in sources.get(num, ()) else None
    return idx, sources, problems


def number_audit(page: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[str]]:
    if not is_decision_applet(page):
        return [], []
    blocks = list(page.get("blocks", ()))
    src_idx, sources, problems = _source_table(blocks)
    pairs = [(k, v) for k in ("title", "summary") if isinstance(v := page.get(k), str)]
    pairs += [("glance", v) for v in (page.get("glance") or {}).values() if isinstance(v, str)]
    found: list[tuple[str, str]] = []
    for i, b in enumerate(blocks):
        if i != src_idx and isinstance(b, Mapping):
            if b.get("kind") == "custom":
                code = str(b.get("code", ""))
                _, lits, code_nums = _scan_js(code)
                hdr = [v for k in ("title", "text") if isinstance(v := b.get(k), str)]
                pairs += [("applet", s) for s in (*hdr, *Applet(str(b.get("html", ""))).shown, *js_display(code, lits))]
                found += [("applet code", n) for n in code_nums]
            else:
                pairs += [(f"blocks[{i}] ({b.get('kind', 'block')})", s) for s in strings(b, data_nums=True)]
    shown: dict[str, list[str]] = {}
    for w, num in [(w, n) for w, t in pairs for n in numbers_in(t)] + found:
        shown.setdefault(num, []).append(w) if w not in shown.get(num, ()) else None
    entries = [{"number": n, "where": w, "source": "; ".join(sources[n])} for n, w in shown.items() if n in sources]
    if missing := [f"{n} ({', '.join(w)})" for n, w in shown.items() if n not in sources]:
        no_tbl = "add a folded 'Where the numbers come from' table (Measure, Value, Source)"
        tail = no_tbl if src_idx is None else "list each with its input fact(s) or derivation"
        problems.append(f"unsourced number(s): {', '.join(missing)}; {tail}")
    return entries, problems


def strings(doc: Json, *, data_nums: bool = False, in_data: bool = False) -> Iterator[str]:
    if isinstance(doc, str):
        yield doc
    elif isinstance(doc, list | tuple):
        yield from (s for item in doc for s in strings(item, data_nums=data_nums, in_data=in_data))
    elif isinstance(doc, Mapping):
        if doc.get("kind") == "custom":
            js = (n for n in js_display(doc.get("code", "")) if " " in n and re.search(r"[A-Za-z]{3}", n))
            yield from (*Applet(doc.get("html", "")).nodes, *js, doc.get("title", ""))
            return
        for k, v in doc.items():
            if data_nums and in_data and k in ("x", "y") and type(v) in (int, float):
                yield str(v)
            elif k in TEXT_FIELDS and isinstance(v, str | Mapping):
                yield from strings(v, data_nums=data_nums)
            elif k in SHOW_LISTS or (not data_nums and isinstance(v, dict | list)):
                yield from strings(v, data_nums=data_nums, in_data=k == "data")


def sentences(text: str) -> Iterator[str]:
    for part in re.split(r"(?<=[.!?])\s+", text):
        if len(words := re.findall(r"[a-z0-9']+", part.lower())) >= 5:
            yield " ".join(words)


def card_problems(card: dict[str, Json], labels: list[str], block: dict[str, Json]) -> Iterator[str]:
    if not card.get("title", "").endswith("?"):
        yield "card title must be the question, ending in '?'"
    first = card["blocks"][0]
    if first.get("kind") not in ("story", "text"):
        yield "card must open with a short story or text line, above its table and choices"
    elif len(" ".join(strings(first)).split()) > STORY_WORDS:
        yield f"card's opening story runs past {STORY_WORDS} words"
    if len(labels) < 2 or len(set(labels)) != len(labels):
        yield "card needs every real option, at least two, each label distinct"
    yield from (f"option label {label!r} is longer than four words" for label in labels if len(label.split()) > 4)
    if not labels or block.get("recommended") != labels[0]:
        yield "'recommended' must name the first option, verbatim"
    if not block.get("reason"):
        yield "options block needs a one-line 'reason', drawn beside the buttons"
    for table in (b for b in card["blocks"] if b.get("kind") == "table"):
        if (names := [row[0] for row in table.get("rows", []) if row]) != labels:
            yield f"card table's first column {names} must list the option labels in card order"


def applet_problems(applet: dict[str, Json], labels: list[str]) -> Iterator[str]:
    source = applet.get("html", "") + applet.get("css", "") + applet.get("code", "")
    yield from (f"applet uses {p}; answers happen only on the card's buttons" for p in ANSWER_PATHS if p in source)
    if found := NETWORK.search(source):
        yield f"applet loads {found[0]!r}; the frame has no network, so build on the pieces it holds"
    parsed = Applet(applet.get("html", ""))
    if (named := [b["label"] for b in parsed.buttons]) != labels:
        yield f"applet's data-option buttons {named} must be every card label, in card order"
    for i, button in enumerate(parsed.buttons):
        if " ".join(t for t in button["text"] if not (i == 0 and t == BADGE)) != button["label"]:
            yield f"applet button for {button['label']!r} reads {' '.join(button['text'])!r}; show its label alone"
    shown = [b["label"] for b in parsed.buttons if not b["hidden"]]
    wanted = range(2, SHOWN + 1) if len(labels) > SHOWN else [len(labels)]
    if len(shown) not in wanted or shown != labels[: len(shown)]:
        yield f"applet shows {shown}; show the best two or three and put the rest in one <details>"
    if not re.fullmatch(r"(control )+result( other)*", " ".join(parsed.top)):
        yield f"applet's top level runs {parsed.top}; put its controls first and one aria-live result directly after"


def applet_error(page: Mapping[str, Any], no_applet: str | None = None) -> str | None:
    if isinstance(no_applet, str) and no_applet.strip():
        return None
    for b in (b for b in page.get("blocks") or () if isinstance(b, Mapping)):
        if b.get("kind") == "custom" and isinstance(c := b.get("code"), str) and c.strip():
            return None
        arch = None if b.get("fold") or b.get("kind") != "diagram" else b.get("arch")
        if isinstance(arch, Mapping) and isinstance(st := arch.get("stories"), list | tuple) and len(st) >= 2:
            return None
    return "decision pages need an interactive applet (custom code or unfolded multi-story arch) or --no-applet REASON"


CARD_VISUALS = frozenset("arch mermaid chart compare dot code".split())


def visual_error(card: Mapping[str, Any], no_visual: str | None = None) -> str | None:
    if no_visual is not None:
        if isinstance(no_visual, str) and no_visual.strip():
            return None
        return "decision card needs a visual block or nonblank --no-visual REASON"
    for b in (b for b in card.get("blocks") or () if isinstance(b, Mapping)):
        v, s, c = b.get("visual"), b.get("source"), b.get("caption")
        ok_v = isinstance(v, str) and (v in CARD_VISUALS or (v.startswith("code:") and bool(v[5:].strip())))
        if b.get("kind") == "visual" and ok_v and isinstance(s, str) and s.strip() and isinstance(c, str) and c.strip():
            return None
    return "decision card needs a visual block or --no-visual REASON"


def check(
    card: dict[str, Json], page: dict[str, Json], *, no_applet: str | None = None, no_visual: str | None = None
) -> list[str]:
    picks = [b for b in card.get("blocks", []) if b.get("kind") == "options"]
    if len(picks) != 1:
        return ["card needs exactly one options block"]
    labels = [o.get("label", "") for o in picks[0].get("options", [])]
    problems = list(card_problems(card, labels, picks[0]))
    if page.get("title") != card["title"]:
        problems.append("page title must repeat the card title verbatim")
    blocks = page.get("blocks", [])
    if any(b.get("kind") == "options" for b in blocks):
        problems.append("page must not carry an options block; the card already carries the answer control")
    if any(b.get("kind") == "table" and [r[0] for r in b.get("rows", []) if r] == labels for b in blocks):
        problems.append("page repeats the card's table of choices; the card already lists them")
    for compare in (b for b in blocks if b.get("kind") == "compare"):
        if (titles := [o.get("title") for o in compare.get("options", [])]) != labels:
            problems.append(f"compare titles {titles} must be the card labels, in card order")
    if err := applet_error(page, no_applet):
        problems.append(err)
    if err := visual_error(card, no_visual):
        problems.append(err)
    problems += [p for b in blocks if b.get("kind") == "custom" for p in applet_problems(b, labels)]
    problems += number_audit(page)[1]
    seen: dict[str, str] = {}
    for where, doc in (("card", card), ("page", page)):
        for text in strings(doc):
            if INTERNAL.search(text):
                problems.append(f"{where} shows an internal name: {text!r}")
            if VERDICT.search(text) and text != BADGE:
                problems.append(f"{where} recommends outside the options block: {text!r}")
            for sentence in sentences(text) if text != card["title"] else ():
                if sentence in seen:
                    problems.append(f"{where} repeats a sentence from the {seen[sentence]}: {text!r}")
                seen.setdefault(sentence, where)
    return problems


if __name__ == "__main__":
    a, opts, i = sys.argv[1:], {}, 2
    while i + 1 < len(a) and a[i] in ("--no-applet", "--no-visual") and a[i] not in opts:
        opts[a[i]], i = a[i + 1], i + 2
    if len(a) < 2 or i != len(a):
        sys.exit("usage: lint.py CARD PAGE [--no-applet REASON] [--no-visual REASON]")
    docs = (json.loads(Path(p).read_text()) for p in a[:2])
    sys.exit("\n".join(check(*docs, no_applet=opts.get("--no-applet"), no_visual=opts.get("--no-visual"))) or None)
