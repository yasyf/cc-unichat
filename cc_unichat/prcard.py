from __future__ import annotations

import re
import unicodedata
from collections.abc import Mapping, Sequence
from typing import Any

from .doc import Options

REFRESHER_HEADINGS = ("refresher", "eli5", "in plain words", "context")
HATE_HEADINGS = ("what you'll hate most", "what you will hate most", "what you'll hate the most")
PLAN_HEADINGS = ("against the plan", "differs from the plan", "plan deviations")
TITLE_CHARS = 140
LEAD_LABELS = (("why", "Why this exists"), ("what", "What changes"), ("downstream", "Downstream"))
EMOJI_MARKS = {chr(0xFE0E), chr(0xFE0F), chr(0x20E3), *map(chr, range(0x1F3FB, 0x1F400))}

KIND_WORD = re.compile(r"(?:Fix|New|Cleanup|Port):\s*", re.IGNORECASE)
CONVENTIONAL = re.compile(r"[a-z]+(?:\([^)]*\))?!?:\s*")
SCOPED = re.compile(r"[a-z0-9][a-z0-9_./-]*:\s*(?=\S)")
HEADING = re.compile(r"#{1,2}[ \t]+(.+?)[ \t#]*")
FENCE_LINE = re.compile(r"[ \t]*```")
COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
CODE = re.compile(r"(^[ \t]*```.*?^[ \t]*```|`[^`\n]*`)", re.DOTALL | re.MULTILINE)
TRAILER = re.compile(r"[A-Za-z][A-Za-z0-9]*(?:-[A-Za-z0-9]+)+:[ \t]+\S.*")
HTML_TAG = re.compile(
    r"</?(?:a|b|br|code|del|details|div|em|h[1-6]|hr|i|img|ins|kbd|li|ol|p|picture|pre|source|span|strong|sub"
    r"|summary|sup|table|tbody|td|th|thead|tr|ul)(?:\s[^<>]*)?/?>",
    re.IGNORECASE,
)
STORED_HEADING = re.compile(r"migrat|\bhow (?:the )?old\b|data[- ]location|stored data")
REFRESHER_HEADING = re.compile(r"^#{2,3}[ \t]+(?:Refresher|ELI5)[ \t]*$", re.MULTILINE | re.IGNORECASE)
NEXT_HEADING = re.compile(r"^#{1,3}[ \t]", re.MULTILINE)
SENTENCES = re.compile(r"(?<=[.!?])\s+")
PARENTHETICAL = re.compile(r"\s*\([^()\n]*\)")
NOTHING = re.compile(
    r"(?:none|nothing(?: differ(?:s|ed))?|no (?:departures?|deviations?)(?: from the plan)?|n/a)[.!]?", re.IGNORECASE
)
RECORD_ID = re.compile(
    r"\b(?:cc-notes|ccn|cci)\s+(?:task|note|answer|doc|plan|log|record|seq|row)s?\b"
    r"|\bcci\s+#?\d+"
    r"|\b(?=[0-9a-f]*[a-f])(?=[0-9a-f]*\d)[0-9a-f]{7,40}\b"
    r"|(?<![\d,.$#])\b\d{6,}\b(?![,.]\d)"
    r"|\b[ojm]\d{1,5}\b"
    r"|\brmw[0-9a-z]{4,}\b|\bcard-[0-9a-z][0-9a-z-]*"
)


def card(change: Mapping[str, Any], waits: str, options: Options | None) -> dict[str, Any]:
    prs = change["prs"]
    leads = [f"**{headline(pr)}**\n{lead}" if len(prs) > 1 else lead for pr in prs if (lead := lead_words(pr))]
    stack, summary = ("", "") if len(prs) == 1 else stack_words(prs[0])
    drawn = {"status": "info", "title": titled(stack or headline(prs[0])), "prs": [row(pr) for pr in prs]}
    if body := "\n\n".join(filter(None, [change.get("changed"), *leads, summary])):
        drawn["body"] = body
    if options:
        drawn |= {"status": "needs_you", "options": [o.label for o in options.options], "waits": waits}
        drawn |= {"recommended": options.recommended} if options.recommended else {}
    return drawn


def row(pr: Mapping[str, Any]) -> dict[str, Any]:
    body = body_of(pr["body"])
    found = {heading: without_html(text) for heading, text in sections(body).items()}
    drawn = {"url": pr["url"], "title": plain_title(pr["title"]), "summary": words(found, "summary")}
    drawn |= {"refresher": words(found, *REFRESHER_HEADINGS) or comment_refresher(pr.get("comments", ()))}
    drawn |= {"stored_data": next((w for h in found if STORED_HEADING.search(h) and (w := words(found, h))), "")}
    drawn |= {"surprise": words(found, "biggest surprise"), "hate_most": words(found, *HATE_HEADINGS)}
    drawn |= {"show_me": words(found, "show me"), "plan": words(found, *PLAN_HEADINGS), "port": words(found, "port")}
    drawn |= {"description": body.strip(), "staging": " ".join(str(pr.get("staging") or "").split())}
    return {key: value for key, value in drawn.items() if value or key in ("plan", "refresher")}


def titled(title: str) -> str:
    words = " ".join(title.split())
    while len(words.encode("utf-16-le")) // 2 > TITLE_CHARS:
        words = f"{words.rsplit(' ', 1)[0]}…" if " " in words else f"{words[: TITLE_CHARS - 1]}…"
    return words


def headline(pr: Mapping[str, Any]) -> str:
    return (pr.get("lead") or {}).get("headline") or plain_title(pr["title"])


def lead_words(pr: Mapping[str, Any]) -> str:
    lead = pr.get("lead") or {}
    return "\n".join(f"**{label}:** {lead[key]}" for key, label in LEAD_LABELS if lead.get(key))


def stack_words(pr: Mapping[str, Any]) -> tuple[str, str]:
    text = without_records(without_html(sections(body_of(pr["body"])).get("the stack", ""))).strip()
    title, _, rest = text.partition("\n")
    return title.strip(), " ".join(rest.split())


def is_emoji(char: str) -> bool:
    return unicodedata.category(char) in {"So", "Cf"} or char in EMOJI_MARKS


def plain_title(title: str) -> str:
    if (scoped := SCOPED.match(title)) and is_emoji(title[scoped.end()]):
        title = title[scoped.end() :]
    plain = " ".join("".join(char for char in title if not is_emoji(char)).split())
    for prefix in (KIND_WORD, CONVENTIONAL):
        plain = plain[match.end() :] if (match := prefix.match(plain)) else plain
    return plain


def body_of(body: str | None) -> str:
    body = COMMENT.sub("", body or "").replace("\r\n", "\n").rstrip()
    rest, _, last = body.rpartition("\n\n")
    return rest if rest and all(TRAILER.fullmatch(line.strip()) for line in last.splitlines()) else body


def sections(body: str) -> dict[str, str]:
    found: dict[str | None, str] = {}
    heading, lines, fenced = None, [], False
    for line in body.splitlines():
        if FENCE_LINE.match(line):
            fenced = not fenced
        elif not fenced and (match := HEADING.fullmatch(line)):
            found.setdefault(heading, "\n".join(lines))
            heading, lines = match[1].strip().rstrip(":").lower().replace("’", "'"), []
            continue
        lines.append(line)
    found.setdefault(heading, "\n".join(lines))
    return {h: text for h, text in found.items() if h is not None}


def without_records(text: str) -> str:
    out, fenced = [], False
    for line in text.splitlines():
        if FENCE_LINE.match(line):
            fenced = not fenced
        elif not fenced and line.strip():
            clean = PARENTHETICAL.sub(lambda m: "" if RECORD_ID.search(m[0]) else m[0], line)
            line = " ".join(p for p in SENTENCES.split(clean) if not RECORD_ID.search(p)).strip()
        elif not fenced:
            line = ""
        out.append(line)
    return "\n".join(out)


def without_html(text: str) -> str:
    return "".join(part if i % 2 else HTML_TAG.sub("", part) for i, part in enumerate(CODE.split(text)))


def words(found: Mapping[str, str], *headings: str) -> str:
    text = without_records(next((found[h] for h in headings if h in found), "")).strip()
    return "" if NOTHING.fullmatch(text) else text


def comment_refresher(comments: Sequence[str]) -> str:
    for body in reversed(comments):
        if heading := REFRESHER_HEADING.search(body):
            return without_records(without_html(NEXT_HEADING.split(body[heading.end() :], maxsplit=1)[0])).strip()
    return ""
