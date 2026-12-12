from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from . import config, reduce
from .doc import MARKDOWN_LINK, REF, Change, Doc, DocError, Text
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Post, State, Subject, Task, until
from .reduce import HANDLERS, RULES, Result, addressed, advise, on, permalink, publish, returned, settle, withdraw

VOICE, ROLES = ("voice/rules.md", "voice/examples.md", "voice/gold.md"), ("owner", "side")
WORDLESS, BARE_NUMBER = re.compile(r"\{([^{}|\s]+)\}"), re.compile(r"(?<![\w&/#])#\d+\b")
RAW_URL = re.compile(r"https?://[^\s<>()|,]*[^\s<>()|,.;:!?]")
LINK_LINE = re.compile(rf"^\s*(?:[-*•]\s*)?(?:{REF.pattern}|{MARKDOWN_LINK.pattern})\s*$")
MD_URL, ADDRESS = re.compile(r"\[([^\]\n]+)\]\((https://[^)\s]+)\)"), re.compile(rf"[UW][A-Z0-9]+$|{WEB}|https://")
NOWHERE = "--to {} is no thread or person: give a Slack permalink, a person's Slack id, or an ask, decision or post"


def unfurled(hosts: list[str]) -> re.Pattern[str]:
    return re.compile(rf"^\s*https://[\w.-]*(?:{'|'.join(map(re.escape, hosts)) or '(?!)'})/\S+\s*$")


UNFURLS = unfurled(config.settings()["speak"]["unfurls"])


def prefix() -> str:
    return "\n\n".join(map(config.text, VOICE))


def system(role: str) -> str:
    return f"{prefix()}\n\n{config.text(f'roles/{role}.md')}"


def told(role: str) -> str:
    return config.text(f"roles/{role}.md").strip()


def flat(doc: Mapping[str, Any]) -> str:
    drawn = Doc.of(doc)
    return "\n".join(MARKDOWN_LINK.sub(r"\1", REF.sub(r"\2", text)) for text in (drawn.title, *drawn.texts) if text)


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


unaddressed = RULES["say"] = lambda s, _, d: (
    None if not (to := d.get("to")) or thread(s, to) is not None else NOWHERE.format(to)
)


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
    d, ch = {k: post.doc[k] for k in post.doc if k != "thread"}, any(type(b) is Change for b in Doc.of(post.doc).blocks)
    state, more = (publish if ch else released)(state, event, post)
    more += [] if ch else [Effect("judge", {"question": "advice", "about": post.id})]
    more += [] if ch or "task" in d else [Effect("rewrite", {"post": post.id, "doc": d})]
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


@on("post.rewritten")
def rewritten(state: State, event: Event) -> Result:
    p, n, w = state.subjects.get(event.subject), event.data.get("doc"), event.data.get("was")
    if not isinstance(p, Post) or p.gone or p.folded or not p.ref:
        return state, []
    sup = (q for q in state.of(Post) if q.supersedes == p.id and not (q.gone or q.returned) and (q.ref or q.open))
    if {k: p.doc[k] for k in p.doc if k != "thread"} != w or reduce.post_place(p) in map(reduce.post_place, sup):
        return state, []
    try:
        d, o = Doc.of(n), Doc.of(w)
        if not isinstance(d.title, str):
            raise DocError("title must be text")
        a, b = ([s for k in x.blocks if isinstance(k, Text) and REF.fullmatch(s := k.text.strip())] for x in (d, o))
        gen = not o.title.strip() and bool(d.title.strip()) and "\n" not in d.title
        keep = n.get("title") == w.get("title") or gen
        keys = set(w) | ({"title"} if gen else set())
        ok = keep and set(n) == keys and n != w and not problems(d, state) and set(d.refs) == set(o.refs) and a == b
    except (DocError, TypeError):
        ok = False
    return publish(state, event, replace(p, doc={**p.doc, **n}, tries=0)) if ok else (state, [])


core_failed = HANDLERS["effect.failed"]


@on("effect.failed")
def failed(state: State, event: Event) -> Result:
    state, effects = core_failed(state, event)
    refused = event.data.get("refused")
    if event.data["kind"] != "publish" or refused is None or not state[refused["post"]].open:
        return state, effects
    why = f"it could not be delivered, and sending it again would fail the same way: {event.data['error']}"
    state, more = returned(state, event, state[refused["post"]], [why])
    return state, [*effects, *more]


@on("judge:post")
def checked(state: State, event: Event) -> Result:
    post = state.subjects.get(event.subject)
    if isinstance(post, Post) and post.open and post.draft:
        state, effects = released(state, event, post)
        return advise(state, event), [*effects, Effect("judge", {"question": "advice", "about": post.id})]
    return advise(state, event), []


on("judge:advice")(lambda state, event: (advise(state, event), []))


def released(state: State, event: Event, post: Post) -> Result:
    if "task" in post.doc:
        return reduce.schedule(state.put(replace(post, wait=None), Task(wait=OWNER, **post.doc["task"])), event)
    state, effects = publish(state, event, replace(post, draft=False))
    if isinstance(about := state[post.about], Decision):
        return state, effects
    if isinstance(about, Ask) and post.done:
        return state.put(replace(about, wait=until(post.id))), effects
    found, lane = reduce.owning(state, post.about), reduce.lane_of(state, post.about)
    if found is None or not state[found.id].open or lane is None:
        return state, effects
    state, more = settle(state, lane, event)
    return state, [*effects, *more]
