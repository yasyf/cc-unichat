"""Check a decision card and its page against the authoring-decisions rules.

Usage: python3 lint.py card.json page.json

Prints one line per broken rule and exits 1, or exits 0 when both files pass. It checks only what code can check:
whether each picture fits its option, and whether each control changes what an option leads to, stay the author's job.
"""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterator
from html.parser import HTMLParser
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    Json = dict[str, "Json"] | list["Json"] | str | int | float | bool | None

SHOWN, STORY_WORDS, BADGE = 3, 40, "Recommended"
ANSWER_PATHS = ("kit.answer", "kit.answers", "data-kit-answer", "kit.ask", "kit.open", "postMessage")
NETWORK = re.compile(r"https?://|<script[^>]*\ssrc=|<link\b|@import|url\((?!\s*[\"']?data:)|\bfetch\(|\bimport\s*\(")
INTERNAL = re.compile(
    r"\b(?:dec|task|run|ask|ruling|page|lane)-\d+\b"
    r"|\b[a-z]+_[a-z0-9_]+\b"
    r"|\b[\w-]+/[\w./-]+\.(?:py|js|ts|json|md|toml)\b"
    r"|`"
)
VERDICT = re.compile(r"\brecommend|\bsuggest|\byou should\b|\bbest (?:option|choice|pick)\b", re.I)
TEXT_FIELDS = ("title", "summary", "status", "next", "text", "happened", "matters", "reason", "label", "caption")
JS_TOKEN = re.compile(r'//[^\n]*|/\*.*?\*/|"((?:\\.|[^"\\])*)"|\'((?:\\.|[^\'\\])*)\'|`((?:\\.|[^`\\])*)`', re.S)
CONTROLS = {"button", "input", "select", "textarea", "details"}
VOID = {"area", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"}


class Applet(HTMLParser):
    def __init__(self, source: str) -> None:
        super().__init__()
        self.nodes: list[str] = []
        self.top: list[str] = []
        self.buttons: list[dict[str, Json]] = []
        self.open: list[str] = []
        self.button: dict[str, Json] | None = None
        self.feed(source)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        given = {k: v or "" for k, v in attrs}
        if not self.open:
            self.top.append("result" if "aria-live" in given else "other")
        if tag in CONTROLS and self.top[-1] == "other":
            self.top[-1] = "control"
        if "data-option" in given:
            hidden = "details" in self.open
            self.buttons.append({"label": given["data-option"], "text": [], "hidden": hidden, "depth": len(self.open)})
            self.button = self.buttons[-1]
        if tag not in VOID:
            self.open.append(tag)

    def handle_endtag(self, tag: str) -> None:
        if tag not in self.open:
            return
        del self.open[len(self.open) - 1 - self.open[::-1].index(tag) :]
        if self.button is not None and len(self.open) <= self.button["depth"]:
            self.button = None

    def handle_data(self, data: str) -> None:
        if {"script", "style"} & set(self.open) or not (text := " ".join(data.split())):
            return
        self.nodes.append(text)
        if self.button is not None:
            self.button["text"].append(text)


def js_text(code: str) -> Iterator[str]:
    for match in JS_TOKEN.finditer(code):
        if (literal := next((g for g in match.groups() if g is not None), None)) is None:
            continue
        for node in Applet(re.sub(r"\$\{[^}]*\}", " ", literal)).nodes:
            if " " in node and re.search(r"[A-Za-z]{3}", node):
                yield node


def strings(doc: Json) -> Iterator[str]:
    if isinstance(doc, list):
        for item in doc:
            yield from strings(item)
        return
    if not isinstance(doc, dict):
        return
    if doc.get("kind") == "custom":
        yield from (*Applet(doc.get("html", "")).nodes, *js_text(doc.get("code", "")), doc.get("title", ""))
        return
    for key, value in doc.items():
        if key in TEXT_FIELDS and isinstance(value, str):
            yield value
        elif key in ("rows", "columns", "points"):
            yield from (c for row in value for c in (row if isinstance(row, list) else [row]) if isinstance(c, str))
        elif isinstance(value, (dict, list)):
            yield from strings(value)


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


def check(card: dict[str, Json], page: dict[str, Json]) -> list[str]:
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
    if not (applets := [b for b in blocks if b.get("kind") == "custom"]):
        problems.append("page needs a custom applet that lets him try each option")
    problems += [p for applet in applets for p in applet_problems(applet, labels)]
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
    sys.exit("\n".join(check(*(json.loads(Path(p).read_text()) for p in sys.argv[1:3]))) or None)
