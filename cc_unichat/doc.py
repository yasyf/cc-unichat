from __future__ import annotations

import inspect
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Literal, get_args

from .effects import Refused

REF = re.compile(r"\{([^{}|\s]+)\|([^{}]+)\}")
MARKDOWN_LINK = re.compile(r"\[([^\]\n]+)\]\([^)\s]+\)")
BAD_TITLE = re.compile(
    r"(?i)^(?:brief\s+title|short\s+heading|summary\s+of\s+the\s+request|title\s+for\s+quick)\b"
    r"|^(?:ask|task|run):\s*"
    r"|\b(?:reply\s+with\s+the\s+heading\b|oops,\s*i\s+need\s+only\b|need\s+to\s+answer\b\?)"
    r"|\b(?:dec|ask|run|task)-\d+\b"
)
CTRL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
DOUBLED = re.compile(r"(.{4,}?)(?:\s*\1)+")
MINOR = frozenset("a an and as at by for from in into nor of off on onto or per the to up via vs with".split())
TITLE_STRIP = "()[]\"'“”‘’.,:;!?—–"
LABEL_CHARS = 30
TITLE_CHARS = 150


def clean_title(text: str | None) -> str:
    if not text:
        return ""
    s = CTRL.sub("", text).strip()
    if "\n" not in s and len(s) <= 240 and (m := DOUBLED.fullmatch(s)):
        s = m.group(1).strip()
    if "\n" in s or not (words := s.split()):
        return s
    parts = [c for w in words for p in w.split("-") if (c := p.strip(TITLE_STRIP)) and any(ch.isalpha() for ch in c)]
    titled = sum(len(c) > 1 and c[0].isupper() and c[1:].islower() for c in parts)
    if titled < 3 or any(c.islower() and c not in MINOR for c in parts):
        return s

    def low(p: str) -> str:
        c = p.strip(TITLE_STRIP)
        return p.lower() if len(c) > 1 and c[0].isupper() and c[1:].islower() and not c.startswith(("I'", "I’")) else p

    first = words[0].split("-")
    head = "-".join((first[0], *(low(p) for p in first[1:])))
    return " ".join((head, *("-".join(low(p) for p in w.split("-")) for w in words[1:])))


def usable_title(text: str | None) -> bool:
    s = clean_title(text)
    if not s or "\n" in s or len(s) > 120:
        return False
    if "**" in s or "```" in s or ";" in s or s.startswith(("#", "- ", "* ", "{", "[", "~/", "/")):
        return False
    return BAD_TITLE.search(s) is None


def title_rules() -> str:
    return "\n".join(
        (
            BAD_TITLE.pattern,
            CTRL.pattern,
            DOUBLED.pattern,
            " ".join(sorted(MINOR)),
            inspect.getsource(clean_title),
            inspect.getsource(usable_title),
        )
    )


VISUALS = ("arch", "mermaid", "chart", "compare", "dot", "code")
Mark = Literal["working", "waiting", "blocked", "failed", "done"]
STATES = get_args(Mark)


class DocError(Refused, ValueError):
    pass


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
            case {"blocks": [_, *_] as blocks}:
                doc = cls(title=raw.get("title", ""), blocks=tuple(block(b) for b in blocks))
            case _:
                raise DocError('a doc is {"title": ..., "blocks": [...]} with at least one block')
        kinds = [type(b) for b in doc.blocks]
        if kinds.count(Options) > 1 or kinds.count(Table) > 1:
            raise DocError("a doc carries at most one options block and one table, as one Slack message does")
        if Options in kinds and not doc.title and Change not in kinds:
            raise DocError("a doc with options needs a title, the question, unless a change block's card asks it")
        if len(doc.title) > TITLE_CHARS:
            raise DocError(f"a title runs at most {TITLE_CHARS} characters")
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
            if long := [label for label in labels if not 0 < len(label) <= LABEL_CHARS]:
                raise DocError(f"button labels run 1 to {LABEL_CHARS} characters; put the rest in detail: {long}")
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
    raise DocError(f"not a doc block: {raw!r}")


def option(raw: Mapping[str, str]) -> Option:
    match raw:
        case {"label": str(label)}:
            return Option(label, raw.get("detail", ""), raw.get("cost", ""))
    raise DocError(f'an option is {{"label": ..., "detail": ..., "cost": ...}}: {raw!r}')


def check_options(raw: Mapping[str, Any], reasons: bool = False) -> None:
    """Refuse unknown option fields, and with `reasons` a recommended option that does not say why."""
    for b in (b for b in raw["blocks"] if b["kind"] == "options"):
        for o in b["options"]:
            if bad := sorted(o.keys() - {"label", "detail", "cost", "quiet"}):
                raise DocError(f"an option takes only label, detail, cost and quiet, not {bad}: {o!r}")
        if reasons and b.get("recommended") is not None and not str(b.get("reason") or "").strip():
            raise DocError("a recommended option needs a reason explaining why")
