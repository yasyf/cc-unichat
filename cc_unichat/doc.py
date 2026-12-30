from __future__ import annotations

import inspect
import json
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Literal, get_args

REF = re.compile(r"\{([^{}|\s]+)\|([^{}]+)\}")
MARKDOWN_LINK = re.compile(r"\[([^\]\n]+)\]\([^)\s]+\)")
BAD_TITLE = re.compile(
    r"(?i)^(?:brief\s+title|short\s+heading|summary\s+of\s+the\s+request|title\s+for\s+quick)\b"
    r"|^(?:ask|task|run):\s*"
    r"|\b(?:reply\s+with\s+the\s+heading\b|oops,\s*i\s+need\s+only\b|need\s+to\s+answer\b\?)"
    r"|\b(?:dec|ask|run|task)-\d+\b|\.$|\w{3}\.\s"
)
BAD_ID = re.compile(
    r"\b(?=[0-9a-fA-F]*[a-fA-F])(?=[0-9a-fA-F]*\d)[0-9a-fA-F]{7,}\b"
    r"|\b[a-z][a-z0-9_]*(?:(?:\.[a-z][a-z0-9_]*)+:[A-Za-z0-9_.-]+|:[A-Za-z][A-Za-z0-9_.-]*)"
)
CTRL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
DOUBLED = re.compile(r"(.{4,}?)(?:\s*\1)+")
LABEL_CHARS = 30
TITLE_CHARS = 150
MANUAL = "manual"


def clean_title(text: str | None) -> str:
    if not text:
        return ""
    s = CTRL.sub("", text).strip()
    if "\n" not in s and len(s) <= 240 and (m := DOUBLED.fullmatch(s)):
        return m.group(1).strip()
    return s


@lru_cache(maxsize=4096)
def usable_title(text: str | None, source: str | None = None) -> bool:
    s = clean_title(text)
    if not s or "\n" in s or len(s) > 120 or BAD_TITLE.search(s) or BAD_ID.search(s):
        return False
    if "**" in s or "```" in s or ";" in s or s.startswith(("#", "- ", "* ", "{", "[", "~/", "/")):
        return False
    word = r"[^\W\d_]+(?:['’][^\W\d_]+)*"
    cands = [w.lower() for w in re.findall(word, s)[1:] if w[0].isupper() and not w.isupper()] if source else []
    if source and len(cands) >= 2 and any(
        w != w.lower()
        for part in re.split(r"(?:[.!?]+[\"'”’)\]]*(?:\s|$)|\n+)", source)
        for w in re.findall(word, part)[1:]
    ):
        lo = set(filter(str.islower, src := re.findall(word, source))) - {w.lower() for w in src if not w.islower()}
        if sum(w in lo for w in cands) >= 2:
            return False
    kept = " ".join(t for t in s.split() if not any(c.isdigit() or c in "_-\u2011/." for c in t))
    words = re.findall(word, kept)
    small = frozenset("a an and as at by for from in into nor of off on onto or per the to up via vs with".split())
    capped = sum(len(w) > 1 and w[0].isupper() and w[1:].islower() for w in words)
    upper = sum(len(w) > 1 and w.isupper() for w in words)
    return capped < 2 or capped + upper < 3 or any(w.islower() and w not in small for w in words)


def title_rules() -> str:
    patterns = (p.pattern for p in (BAD_TITLE, BAD_ID, CTRL, DOUBLED))
    srcs = (s[s.index("def ") :] for fn in (clean_title, usable_title) for s in (inspect.getsource(fn),))
    return "\n".join((*patterns, *srcs))


VISUALS = ("arch", "mermaid", "chart", "compare", "dot", "code")
Mark = Literal["working", "waiting", "blocked", "failed", "done"]
STATES = get_args(Mark)
BLOCK_FIELDS: dict[str, tuple[tuple[str, ...], str]] = {
    "text": (("text",), "non-empty text"),
    "story": (("happened", "matters"), "happened and matters"),
    "options": (("options",), "options (at least two)"),
    "table": (("columns", "rows"), "non-empty columns and rows"),
    "visual": (("visual", "source", "caption"), "visual, source and caption (one line on what the picture shows)"),
    "status": (("state", "text"), f"state ({', '.join(STATES)}) and text"),
    "change": (("change",), "change"),
}


class Refused(Exception):
    """A failure the same effect meets again however often it runs: it is reported once and never retried."""


class DocError(Refused, ValueError):
    pass


def doc_refs(raw: Mapping[str, Any]) -> tuple[str, ...]:
    try:
        return tuple(dict.fromkeys(Doc.of(raw).refs))
    except DocError:
        return ()


def doc_cited(raw: Mapping[str, Any]) -> tuple[str, ...]:
    about = (raw["about"],) if isinstance(raw.get("about"), str) and raw["about"] else ()
    return tuple(dict.fromkeys((*about, *(target for target, _ in REF.findall(json.dumps(raw))))))


@dataclass(frozen=True)
class Text:
    text: str


@dataclass(frozen=True)
class Story:
    happened: str
    matters: str
    rulings: tuple[str, ...] = ()


@dataclass(frozen=True)
class Option:
    label: str
    detail: str = ""
    cost: str = ""


@dataclass(frozen=True)
class Options:
    options: tuple[Option, ...]
    recommended: str | None = None
    reason: str = ""


@dataclass(frozen=True)
class Table:
    columns: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]


@dataclass(frozen=True)
class Visual:
    visual: str
    source: str
    caption: str


@dataclass(frozen=True)
class Status:
    state: Mark
    text: str


@dataclass(frozen=True)
class Change:
    change: str


Block = Text | Story | Options | Table | Visual | Status | Change


@dataclass(frozen=True)
class Doc:
    """What an agent says: a title and blocks every channel draws in its own way.

    Raw docs are JSON objects ``{"title": str, "blocks": [{"kind": ..., ...}]}``. A text block may refer to a
    subject or a URL as ``{target|words}``; each channel resolves the reference for its own surface.
    """

    title: str
    blocks: tuple[Block, ...]

    @classmethod
    def of(cls, raw: Mapping[str, Any]) -> Doc:
        """Decode and check a raw doc, raising DocError naming the first problem."""
        match raw:
            case {"blocks": [_, *_] as blocks} if isinstance(title := raw.get("title", ""), str):
                doc = cls(title=title, blocks=tuple(block(b) for b in blocks))
            case _:
                raise DocError('a doc is {"title": ..., "blocks": [...]} with at least one block')
        kinds = [type(b) for b in doc.blocks]
        if kinds.count(Options) > 1 or kinds.count(Table) > 1:
            raise DocError("a doc carries at most one options block and one table, as one Slack message does")
        if Options in kinds and not doc.title and Change not in kinds:
            raise DocError("a doc with options needs a title, the question, unless a change block's card asks it")
        if len(doc.title) > TITLE_CHARS:
            raise DocError(f"title: {len(doc.title)} characters exceeds max {TITLE_CHARS} characters")
        if Change in kinds and set(kinds) - {Change, Options, Status} or kinds.count(Change) > 1:
            raise DocError("a change block is the whole PR card: one per doc, beside only its options and status")
        return doc

    @property
    def options(self) -> Options | None:
        return next((b for b in self.blocks if isinstance(b, Options)), None)

    @property
    def refs(self) -> Iterator[str]:
        return (target for text in self.texts for target, _ in REF.findall(text))

    @property
    def texts(self) -> Iterator[str]:
        for b in self.blocks:
            match b:
                case Text(text=text) | Status(text=text):
                    yield text
                case Story(happened=happened, matters=matters, rulings=rulings):
                    yield from (happened, matters, *rulings)
                case Options(options=options, reason=reason):
                    yield from (part for o in options for part in (o.detail, o.cost))
                    if reason:
                        yield reason
                case Table(rows=rows):
                    yield from (text for row in rows for text in row)
                case Visual(caption=caption):
                    yield caption


def block(raw: Mapping[str, Any]) -> Block:
    match raw:
        case {"kind": "text", "text": str(text)} if text.strip():
            return Text(text)
        case {"kind": "story", "happened": str(happened), "matters": str(matters)}:
            return Story(happened, matters, tuple(raw.get("rulings", ())))
        case {"kind": "options", "options": [_, _, *_] as options}:
            opts = tuple(map(option, options))
            labels = [o.label for o in opts]
            if bad := next(((i, len(x)) for i, x in enumerate(labels) if not 0 < len(x) <= LABEL_CHARS), None):
                raise DocError(f"options[{bad[0]}]['label']: {bad[1]} characters (1 to {LABEL_CHARS} characters)")
            if len(set(labels)) < len(labels):
                raise DocError(f"each option appears once: {labels}")
            if (recommended := raw.get("recommended")) is not None and recommended not in labels:
                raise DocError(f"the recommended option {recommended!r} is not one of {labels}")
            if (reason := raw.get("reason")) and recommended is None:
                raise DocError("a reason goes with a recommended option")
            return Options(opts, recommended, str(reason or "").strip())
        case {"kind": "table", "columns": [_, *_] as columns, "rows": [_, *_] as rows}:
            if bad := [row for row in rows if len(row) != len(columns)]:
                raise DocError(f"each row has one cell per column {list(columns)}: {bad}")
            return Table(tuple(columns), tuple(tuple(row) for row in rows))
        case {"kind": "visual", "visual": str(kind), "source": str(source), "caption": str(caption)}:
            if kind.split(":")[0] not in VISUALS:
                raise DocError(f"{kind} is no kind of visual: {', '.join(VISUALS)}, code as code:<language>")
            return Visual(kind, source, caption)
        case {"kind": "status", "state": str(state), "text": str(text)} if state in STATES:
            return Status(state, text)
        case {"kind": "change", "change": str(change)}:
            return Change(change)
        case {"kind": str(kind)} if kind in BLOCK_FIELDS:
            fields, needs = BLOCK_FIELDS[kind]
            lacks = [f for f in fields if raw.get(f) is None]
            why = f"lacks {', '.join(lacks)}" if lacks else f"got {raw!r}"
            raise DocError(f"{'an' if kind[0] in 'aeiou' else 'a'} {kind} block needs {needs}; this one {why}")
    raise DocError(f"not a doc block: {raw!r}")


def option(raw: Mapping[str, str]) -> Option:
    match raw:
        case {"label": str(label)}:
            return Option(label, raw.get("detail", ""), raw.get("cost", ""))
    raise DocError(f'an option is {{"label": ..., "detail": ..., "cost": ...}}: {raw!r}')


def check_options(raw: Mapping[str, Any], reasons: bool = False) -> None:
    """Refuse unknown option fields, and with `reasons` a recommended option that does not say why."""
    for b in bs if isinstance(bs := raw.get("blocks"), list | tuple) else ():
        if isinstance(b, Mapping) and b.get("kind") == "options":
            for o in b["options"] if isinstance(b.get("options"), list | tuple) else ():
                if isinstance(o, Mapping) and (bad := sorted(o.keys() - {"label", "detail", "cost", "quiet"})):
                    raise DocError(f"an option takes only label, detail, cost and quiet, not {bad}: {o!r}")
            if reasons and b.get("recommended") is not None and not str(b.get("reason") or "").strip():
                raise DocError("a recommended option needs a reason explaining why")


def _index(token: str, length: int, pointer: str) -> int:
    if not (token == "0" or (token.isascii() and token.isdigit() and not token.startswith("0"))):
        raise DocError(f"field {pointer!r}: invalid list index {token!r}")
    if (i := int(token)) >= length:
        raise DocError(f"field {pointer!r}: index {i} out of range")
    return i


def patch_field(raw: Mapping[str, Any], pointer: str, value: Any) -> dict[str, Any]:
    if not isinstance(pointer, str) or not pointer.startswith("/"):
        raise DocError("field must be a JSON Pointer starting with '/' (e.g. /blocks/1/text)")
    parts = pointer[1:].split("/")
    if any("~" in p.replace("~0", "").replace("~1", "") for p in parts):
        raise DocError(f"invalid JSON Pointer escape in {pointer!r}")
    if (tokens := [p.replace("~1", "/").replace("~0", "~") for p in parts]) == ["blocks"]:
        raise DocError("cannot replace /blocks wholesale; point to one field inside a block")
    out: Any = json.loads(json.dumps(raw))
    cur: Any = out
    for i, tok in enumerate(tokens):
        if isinstance(cur, dict) and tok in cur:
            key: str | int = tok
        elif isinstance(cur, list):
            key = _index(tok, len(cur), pointer)
        else:
            raise DocError(f"field {pointer!r} does not exist")
        if i + 1 == len(tokens):
            cur[key] = json.loads(json.dumps(value))
        else:
            cur = cur[key]
    return out


def patch_decide(raw: Mapping[str, Any], pointer: str, value: Any) -> dict[str, Any]:
    patched = patch_field(raw, pointer, value)
    if not Doc.of(patched).options:
        raise DocError("a decision carries one options block: the buttons the owner taps")
    check_options(patched, reasons=True)
    return patched
