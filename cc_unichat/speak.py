from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from . import config, reduce
from .doc import MARKDOWN_LINK, REF, Change, Doc, DocError, Text
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Post, Run, State, Subject, Wait, until
from .reduce import HANDLERS, Result, addressed, on, permalink, publish, settle, withdraw

VOICE, ROLES = ("voice/rules.md", "voice/examples.md", "voice/gold.md"), ("owner", "side")
WORDLESS, BARE_NUMBER = re.compile(r"\{([^{}|\s]+)\}"), re.compile(r"(?<![\w&/#])#\d+\b")
RAW_URL = re.compile(r"https?://[^\s<>()|,]*[^\s<>()|,.;:!?]")
LINK_LINE = re.compile(rf"^\s*(?:[-*•]\s*)?(?:{REF.pattern}|{MARKDOWN_LINK.pattern})\s*$")
MD_URL, ADDRESS = re.compile(r"\[([^\]\n]+)\]\((https://[^)\s]+)\)"), re.compile(rf"[UW][A-Z0-9]+$|{WEB}|https://")
REWRITE_WORDS, AUTHOR_SECONDS = 50, 30.0
NOWHERE = "--to {} is no thread or person: give a Slack permalink, a person's Slack id, or an ask, decision or post"


def unfurled(hosts: list[str]) -> re.Pattern[str]:
    return re.compile(rf"^\s*https://[\w.-]*(?:{'|'.join(map(re.escape, hosts)) or '(?!)'})/\S+\s*$")


UNFURLS = unfurled(config.settings()["speak"]["unfurls"])


def prefix() -> str:
    return "\n\n".join(map(config.text, VOICE))


def system(role: str) -> str:
    return f"{prefix()}\n\n{config.text(f'roles/{role}.md')}"


def worker_rules(role: str) -> str:
    return "" if role in ROLES else config.text("roles/worker.md").strip()


def told(role: str) -> str:
    return "\n".join(filter(None, (config.text(f"roles/{role}.md").strip(), worker_rules(role))))


def flat(doc: Mapping[str, Any]) -> str:
    drawn = Doc.of(doc)
    return "\n".join(MARKDOWN_LINK.sub(r"\1", REF.sub(r"\2", text)) for text in (drawn.title, *drawn.texts) if text)


def words(doc: Mapping[str, Any]) -> int:
    return len(RAW_URL.sub("", REF.sub(r"\2", " ".join(Doc.of(doc).texts))).split())


def problems(doc: Doc, state: State) -> list[str]:
    found: list[str] = []
    for text in (doc.title, *doc.texts):
        found += [f"{{{target}}} has no words: write what it is for after a |" for target in WORDLESS.findall(text)]
        found += [
            f"{{{target}|{words}}} names nothing: refer to a URL or to a decision, ask or post by its id"
            for target, words in REF.findall(text)
            if not target.startswith("https://") and target not in state.subjects
        ]
        lines = MARKDOWN_LINK.sub("", WORDLESS.sub("", REF.sub("", text))).splitlines()
        found += [f"a raw URL: {url}" for line in lines if not UNFURLS.match(line) for url in RAW_URL.findall(line)]
        found += [f"a bare number: {number}" for line in lines for number in BARE_NUMBER.findall(line)]
        tail = [line for line in text.splitlines() if line.strip()][-2:]
        if len(tail) == 2 and all(LINK_LINE.match(line) for line in tail):
            found.append("a list of links at the bottom: put each link on the words that name it")
    return found


def thread(subjects: Mapping[str, Subject], to: str | None) -> str | None:
    match subjects.get(to):
        case Post(ref=ref, to=address):
            return ref or address or ""
        case Decision(ask=ask) as dec:
            return card.ref if (card := reduce.active_card(subjects, dec)) else thread(subjects, ask)
        case Ask(source=source):
            return source if permalink(source) or source.startswith(WEB) else ""
    return to if ADDRESS.match(to or "") else None


def withdrawal(state: State, raw: Mapping[str, Any], withdrawn: str) -> str:
    doc, refs = Doc.of(raw), []
    first = (doc.title.strip() or next((t.strip() for t in doc.texts if t.strip()), "withdrawn")).splitlines()[0]
    for txt in (doc.title, *doc.texts):
        for t, w in (*REF.findall(txt), *((u, w) for w, u in MD_URL.findall(txt))):
            s = state.subjects.get(t)
            live = type(s).__name__ in ("Post", "Page") and not getattr(s, "gone", False) and s.about != withdrawn
            if t != withdrawn and (w := w.strip()) and (isinstance(s, Decision) or t.startswith("https://") or live):
                refs.append(((0 if s.open else 1) if isinstance(s, Decision) else 2, t, w))
    plain = MARKDOWN_LINK.sub(r"\1", REF.sub(r"\2", first)).strip()
    if not refs:
        return (plain if REF.search(first) or MD_URL.search(first) else first)[:120].rstrip()
    _, t, w = min(refs, key=lambda item: item[0])
    if (f"{{{t}|" in first or f"]({t})" in first) and len(plain) <= 120:
        return first
    head = plain[:120].rstrip()
    return f"{{{t}|{head}}}" if head.casefold() == w.casefold() else f"{head} — {{{t}|{w}}}"


@on("say")
def say(state: State, event: Event) -> Result:
    data, withdrawn = event.data, event.data.get("withdraws")
    supersedes = withdrawn if isinstance(state.subjects.get(withdrawn or ""), Post) else None
    id, apart, to = f"post-{event.seq}", bool(data.get("apart")), thread(state.subjects, data.get("to"))
    if supersedes and not to and not apart:
        to = (o := state[supersedes]).to or (o.ref if not reduce.post_place(o).startswith("root:") else None)
        apart = not to
    kw = {"done": bool(data.get("done")), "lands": float(e) if (e := data.get("eta")) is not None else None}
    post, effects = addressed(state, event, id, event.subject, data["doc"], to, apart, supersedes=supersedes, **kw), []
    if withdrawn and not supersedes:
        state, closed = withdraw(state, event, withdrawn, withdrawal(state, data["doc"], withdrawn))
        state, woken = settle(state, state[withdrawn].lane, event)
        effects = [*closed, *woken]
    lane = reduce.lane_of(state, event.subject) if ("run", None) in data.items() else None
    work = reduce.lane_work(state)[2].get(lane, set()) - ({event.subject} if kw["done"] else set()) if lane else set()
    if operator := bool(lane and lane in state.subjects and (state[lane].run or work)):
        state = reduce.deliver(state, lane, event, ask.id if (ask := reduce.owning(state, event.subject)) else None)
    d, ch = body(post.doc), any(type(b) is Change for b in Doc.of(post.doc).blocks)
    state, more = (publish if ch else released)(state, event, post)
    more += [] if ch else [Effect("judge", {"question": "advice", "about": post.id})]
    by, told = state.subjects.get(data.get("run") or ""), not ch and "task" not in d
    if told and isinstance(by, Run) and by.model and "opus" not in by.model:
        held = Effect("publish", {"post": id})
        state = state.put(replace(state[id], draft=True, wait=Wait(deadline=event.at + AUTHOR_SECONDS)))
        more = [Effect("author", {"post": id, "doc": d}) if e == held else e for e in more]
    elif told and edits(state, post):
        more.append(Effect("rewrite", {"post": post.id, "doc": d}))
    state, woken = settle(state, lane, event) if operator else (state, [])
    return state, [*effects, *more, *woken]


core_published = HANDLERS["post.published"]


@on("post.published")
def replied_in_thread(state: State, event: Event) -> Result:
    state, effects = core_published(state, event)
    post = state[event.subject]
    if post.folded or not (thread := post.doc.get("thread")) or f"{post.id}.thread" in state.subjects:
        return state, effects
    reply = Post(id=f"{post.id}.thread", wait=OWNER, about=post.about, channel=post.channel, doc=thread, at=event.at)
    state, more = publish(state, event, replace(reply, to=event.data["ref"]))
    return state, [*effects, *more]


@on("post.authored")
def authored(state: State, event: Event) -> Result:
    p = state.subjects.get(event.subject)
    if not isinstance(p, Post) or not p.draft or p.gone or p.folded:
        return state, []
    n = event.data["doc"]
    doc = {**p.doc, **n} if kept(state, p, n, event.data["was"]) else p.doc
    state, effects = publish(state, event, replace(p, doc=doc, draft=False))
    return state, [*effects, *([Effect("rewrite", {"post": p.id, "doc": body(doc)})] if edits(state, state[p.id]) else [])]


@on("post.rewritten")
def rewritten(state: State, event: Event) -> Result:
    p, n = state.subjects.get(event.subject), event.data.get("doc")
    if not isinstance(p, Post) or p.gone or p.folded or not p.ref or not state[p.about].open:
        return state, []
    sup = (q for q in state.of(Post) if q.supersedes == p.id and not (q.gone or q.returned) and (q.ref or q.open))
    if reduce.post_place(p) in map(reduce.post_place, sup) or not kept(state, p, n, event.data["was"]):
        return state, []
    return publish(state, event, replace(p, doc={**p.doc, **n}, tries=0))


def body(doc: Mapping[str, Any]) -> dict[str, Any]:
    return {k: doc[k] for k in doc if k != "thread"}


def edits(state: State, post: Post) -> bool:
    lane, live = reduce.lane_of(state, post.about), state.live(Ask)
    ours = any(a.lane == lane and not (post.done and a.id == post.about) for a in live)
    return bool(lane) and ours and words(body(post.doc)) >= REWRITE_WORDS


def kept(state: State, p: Post, n: Any, w: Mapping[str, Any]) -> bool:
    try:
        d, o = Doc.of(n), Doc.of(w)
        a, b = ([s for k in x.blocks if isinstance(k, Text) and REF.fullmatch(s := k.text.strip())] for x in (d, o))
        gen = not o.title.strip() and bool(d.title.strip()) and "\n" not in d.title
        keep, keys = n.get("title") == w.get("title") or gen, set(w) | ({"title"} if gen else set())
        fixed = [[k.get("kind") if k.get("kind") == "text" else k for k in x["blocks"]] for x in (n, w)]
        same = body(p.doc) == w and fixed[0] == fixed[1] and set(d.refs) == set(o.refs) and a == b
        return same and keep and set(n) == keys and n != w and not problems(d, state)
    except (DocError, TypeError, AttributeError):
        return False


def released(state: State, event: Event, post: Post) -> Result:
    state, effects = publish(state, event, post)
    if isinstance(about := state[post.about], Decision):
        return state, effects
    if isinstance(about, Ask) and post.done:
        return state.put(replace(about, wait=until(post.id))), effects
    found, lane = reduce.owning(state, post.about), reduce.lane_of(state, post.about)
    if found is None or not state[found.id].open or lane is None:
        return state, effects
    state, more = settle(state, lane, event)
    return state, [*effects, *more]
