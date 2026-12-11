from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from . import config, reduce
from .doc import MARKDOWN_LINK, REF, Change, Doc, DocError, Text
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Post, State, Subject, Task, dashboard, until
from .reduce import HANDLERS, RULES, Result, addressed, advise, on, permalink, publish, returned, settle, withdraw

VOICE, ROLES = ("voice/rules.md", "voice/examples.md", "voice/gold.md"), ("owner", "side")
WORDLESS, RAW_URL = re.compile(r"\{([^{}|\s]+)\}"), re.compile(r"https?://[^\s<>()|,]*[^\s<>()|,.;:!?]")
BARE_NUMBER = re.compile(r"(?<![\w&/#])#\d+\b")
LINK_LINE = re.compile(rf"^\s*(?:[-*•]\s*)?(?:{REF.pattern}|{MARKDOWN_LINK.pattern})\s*$")
NOWHERE = "--to {} is no thread or person: give a Slack permalink, a person's Slack id, or an ask, decision or post"
ADDRESS = re.compile(rf"[UW][A-Z0-9]+$|{WEB}|https://")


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
        case Decision(ask=ask):
            ps = [p for p in subjects.values() if isinstance(p, Post) and p.about == to and p.ref]
            return next((p.ref for p in ps if not (p.gone or p.folded)), None) or thread(subjects, ask)
        case Ask(source=source):
            return source if permalink(source) or source.startswith(WEB) else ""
    return to if ADDRESS.match(to or "") else None


unaddressed = RULES["say"] = lambda s, _, d: (
    None if not (to := d.get("to")) or thread(s, to) is not None else NOWHERE.format(to)
)


def dest_of(ch: str, to: str | None, ref: str | None = None) -> tuple[str, ...]:
    if (where := to or ch).startswith(WEB):
        return ("web", where)
    if to:
        return ("thread", permalink(to, True) or to) if to.startswith("https://") else ("dm", to)
    root = permalink(ref, True) if ref else None
    return ("thread", root or ref) if ref and permalink(ref) not in (None, root) else ("root", ch)


def in_place(state: State, event: Event, old: Post, to: str | None, apart: bool) -> bool:
    bad = not old.ref or old.gone or "task" in old.doc or "task" in event.data["doc"]
    owner = state.subjects.get(old.about)
    if (
        bad
        or isinstance(owner, Decision)
        or type(owner).__name__ == "Page"
        or any("message_not_found" in w for w in old.returned)
    ):
        return False
    lane = reduce.lane_of(state, event.subject)
    ch = state[lane].channel if lane and lane in state.subjects else dashboard(event.subject)
    if reduce.lane_of(state, old.about) != lane or old.channel != ch:
        return False
    od = dest_of(old.channel, old.to, old.ref)
    if apart or to:
        return od == (("root", ch) if apart else dest_of(ch, to))
    without, ask = state.drop(old.id), reduce.owning(state, event.subject)
    if od[0] == "dm":
        return False
    src = ask.source if ask else ""
    if ask and src.startswith("https://") and f"/archives/{ch}/" in src and not reduce.answered_in_thread(without, ask):
        return permalink(old.ref, True) == permalink(src, True)
    same = old.about == event.subject or (ask is not None and reduce.owning(state, old.about) == ask)
    return od[0] != "thread" or same or od == dest_of(ch, reduce.place(without, event.subject))


@on("say")
def say(state: State, event: Event) -> Result:
    data, withdrawn = event.data, event.data.get("withdraws")
    old = state.subjects.get(withdrawn or "")
    supersedes = withdrawn if isinstance(old, Post) else None
    id, apart, to = f"post-{event.seq}", bool(data.get("apart")), thread(state.subjects, data.get("to"))
    lands, effects = (float(eta) if (eta := data.get("eta")) is not None else None), []
    if isinstance(old, Post) and in_place(state, event, old, to, apart):
        about = old.about if event.subject == old.id else event.subject
        done = (old.done if about == old.about else False) or bool(data.get("done"))
        kw = dict(about=about, doc=data["doc"], wait=OWNER, tries=0, draft=False, returned=(), folded=False)
        post = replace(old, **kw, cover=None, supersedes=None, done=done, lands=old.lands if lands is None else lands)
    else:
        kw = dict(done=bool(data.get("done")), lands=lands, supersedes=supersedes)
        post = addressed(state, event, id, event.subject, data["doc"], to, apart, **kw)
        if withdrawn and not supersedes:
            why = (data["doc"].get("title") or "").strip() or next(
                (t for b in data["doc"]["blocks"] if (t := (b.get("text") or "").strip())), "withdrawn"
            )
            state, closed = withdraw(state, event, withdrawn, why.splitlines()[0][:120])
            state, woken = settle(state, state[withdrawn].lane, event)
            effects = [*closed, *woken]
    operator = ("run", None) in data.items() and (lane := reduce.lane_of(state, event.subject))
    if operator:
        state = reduce.deliver(state, lane, event, ask.id if (ask := reduce.owning(state, event.subject)) else None)
    d, ch = {k: post.doc[k] for k in post.doc if k != "thread"}, any(type(b) is Change for b in Doc.of(post.doc).blocks)
    state, more = (publish if ch else released)(state, event, post)
    more += [] if ch else [Effect("judge", {"question": "advice", "about": post.id})]
    more += [] if ch or "task" in d else [Effect("rewrite", {"post": post.id, "doc": d})]
    if operator:
        state, woken = settle(state, lane, event)
        more = [*more, *woken]
    return state, [*effects, *more]


core_published = HANDLERS["post.published"]


@on("post.published")
def replied_in_thread(state: State, event: Event) -> Result:
    state, effects = core_published(state, event)
    post = state[event.subject]
    if post.folded or post.gone or not (thread := post.doc.get("thread")):
        return state, effects
    if isinstance(ex := state.subjects.get(f"{post.id}.thread"), Post):
        if ex.ref and not ex.gone and ex.doc != thread:
            state, more = publish(state, event, replace(ex, doc=thread, folded=False, cover=None, tries=0))
            return state, [*effects, *more]
        return state, effects
    reply = Post(id=f"{post.id}.thread", wait=OWNER, about=post.about, channel=post.channel, doc=thread, at=event.at)
    state, more = publish(state, event, replace(reply, to=event.data["ref"]))
    return state, [*effects, *more]


@on("post.rewritten")
def rewritten(state: State, event: Event) -> Result:
    post, n, w = state.subjects.get(event.subject), event.data.get("doc"), event.data.get("was")
    cur = {k: v for k, v in post.doc.items() if k != "thread"} if isinstance(post, Post) else None
    sup = any(p.supersedes == event.subject and not p.gone for p in state.of(Post))
    if not isinstance(post, Post) or post.gone or post.folded or not post.ref or sup or cur != w:
        return state, []
    try:
        d, o = Doc.of(n), Doc.of(w)
        a, b = ([s for k in x.blocks if isinstance(k, Text) and REF.fullmatch(s := k.text.strip())] for x in (d, o))
        ok = set(n) == set(w) and n != w and not problems(d, state) and set(d.refs) == set(o.refs) and a == b
    except (DocError, TypeError):
        ok = False
    return publish(state, event, replace(post, doc={**post.doc, **n}, tries=0)) if ok else (state, [])


core_failed = HANDLERS["effect.failed"]


@on("effect.failed")
def failed(state: State, event: Event) -> Result:
    state, effects = core_failed(state, event)
    refused = event.data.get("refused")
    if event.data["kind"] == "retract" and refused is not None:
        if isinstance(p := state.subjects.get(refused["post"]), Post) and p.gone and p.open:
            return state.put(replace(p, wait=None)), effects
        return state, effects
    if event.data["kind"] != "publish" or refused is None or not state[refused["post"]].open:
        return state, effects
    why = f"it could not be delivered, and sending it again would fail the same way: {event.data['error']}"
    state, more = returned(state, event, state[refused["post"]], [why])
    return state, [*effects, *more]


@on("judge:post")
def checked(state: State, event: Event) -> Result:
    post = state.subjects.get(event.subject)
    effects: list[Effect] = []
    if isinstance(post, Post) and post.open and post.draft:
        state, effects = released(state, event, post)
        effects = [*effects, Effect("judge", {"question": "advice", "about": post.id})]
    return advise(state, event), effects


on("judge:advice")(lambda state, event: (advise(state, event), []))


def released(state: State, event: Event, post: Post) -> Result:
    if "task" in post.doc:
        return reduce.schedule(state.put(replace(post, wait=None), Task(wait=OWNER, **post.doc["task"])), event)
    if isinstance(state[post.about], Decision):
        return publish(state, event, replace(post, draft=False))
    found, lane = reduce.owning(state, post.about), reduce.lane_of(state, post.about)
    state, effects = publish(state, event, replace(post, draft=False))
    if isinstance(about := state[post.about], Ask) and post.done and about.open:
        return state.put(replace(about, wait=until(post.id))), effects
    if found is None or not state[found.id].open or lane is None:
        return state, effects
    state, more = settle(state, lane, event)
    return state, [*effects, *more]
