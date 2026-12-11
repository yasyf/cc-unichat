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


def live_ref(subjects: Mapping[str, Subject], ref: str | None) -> bool:
    if not ref or not (k := permalink(ref)):
        return True
    ps = [p for p in subjects.values() if isinstance(p, Post) and p.ref]
    gone = {permalink(p.ref) for p in ps if p.gone} - {permalink(p.ref) for p in ps if not p.gone}
    return k not in gone and permalink(ref, True) not in gone


def thread(subjects: Mapping[str, Subject], to: str | None) -> str | None:
    match subjects.get(to):
        case Post(gone=True):
            return None
        case Post(ref=ref, to=address):
            return found if live_ref(subjects, found := ref or address or "") else None
        case Decision(ask=ask):
            ps = [p for p in subjects.values() if isinstance(p, Post) and p.about == to and p.ref]
            return next((p.ref for p in ps if not (p.gone or p.folded)), None) or thread(subjects, ask)
        case Ask(source=source):
            ok = permalink(source) or source.startswith(WEB)
            return (source if live_ref(subjects, source) else None) if ok else ""
    return to if ADDRESS.match(to or "") and live_ref(subjects, to) else None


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


def needs_source(state: State, subject: str, drop_id: str) -> tuple[str | None, str, Ask | None, str]:
    lane = reduce.lane_of(state, subject)
    ch = state[lane].channel if lane and lane in state.subjects else dashboard(subject)
    ask = reduce.owning(state, subject)
    src = ask.source if ask else ""
    in_ch = bool(ask and src.startswith("https://") and f"/archives/{ch}/" in src)
    return lane, ch, ask, src if in_ch and not reduce.answered_in_thread(state.drop(drop_id), ask) else ""


def in_place(state: State, event: Event, old: Post, to: str | None, apart: bool) -> bool:
    bad = not old.ref or old.gone or "task" in old.doc or "task" in event.data["doc"]
    owner = state.subjects.get(old.about)
    uned = any(t in w for w in old.returned for t in ("message_not_found", "cant_update_message"))
    if bad or isinstance(owner, Decision) or type(owner).__name__ == "Page" or uned:
        return False
    lane, ch, ask, src = needs_source(state, event.subject, old.id)
    old_ask, sub = reduce.owning(state, old.about), event.subject
    cross = sub != old.id and old_ask is not None and (ask != old_ask or (old.done and sub != old.about))
    if reduce.lane_of(state, old.about) != lane or old.channel != ch or cross:
        return False
    od = dest_of(old.channel, old.to, old.ref)
    if apart or to:
        return od == (("root", ch) if apart else dest_of(ch, to))
    if od[0] == "dm":
        return False
    if src:
        return reduce.post_place(old) == permalink(src, True)
    same = old.about == sub or (ask is not None and old_ask == ask)
    return od[0] != "thread" or same or od == dest_of(ch, reduce.place(state.drop(old.id), sub))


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
        kw |= dict(retiring=False, cover=None, supersedes=None, done=done, lands=old.lands if lands is None else lands)
        post = replace(old, **kw)
    else:
        if isinstance(old, Post) and not to and not apart:
            src = needs_source(state, event.subject, old.id)[3]
            is_dm = bool(old.to and re.fullmatch(r"[UW][A-Z0-9]+", old.to))
            if not is_dm and (not src or reduce.post_place(old) == permalink(src, True)):
                cand = old.to or (old.ref if not reduce.post_place(old).startswith("root:") else None)
                to, apart = (cand if live_ref(state.subjects, cand) else None), False
                apart = not to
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
    if post.folded or post.gone or post.retiring:
        return state, effects
    if (par := reduce.detail_parent(state, post)) is not None and not par.gone and not par.folded:
        if not (want := par.doc.get("thread")):
            if post.ref and reduce.can_retract(state, post):
                state, more = reduce.retract(state, event, replace(post, tries=1))
                return state, [*effects, *more]
            return state, effects
        if post.doc != want:
            upd = replace(post, doc=want, folded=False, cover=None, retiring=False, tries=0)
            return (r := publish(state, event, upd))[0], [*effects, *r[1]]
        return state, effects
    pre = f"{post.id}.thread"
    existing = sorted(
        (p for p in state.of(Post) if not p.gone and (p.id == pre or p.id.startswith(f"{pre}."))), key=reduce.post_key
    )
    if not (thread_doc := post.doc.get("thread")):
        for ex in existing:
            if ex.ref and reduce.can_retract(state, ex):
                state, more = reduce.retract(state, event, replace(ex, tries=1))
                effects += more
            elif not ex.ref and ex.open:
                state = state.put(replace(ex, retiring=True))
        return state, effects
    if existing:
        ex = existing[-1]
        if ex.ref and (ex.doc != thread_doc or ex.folded or ex.retiring):
            upd = replace(ex, about=post.about, doc=thread_doc, folded=False, cover=None, retiring=False, tries=0)
            return (r := publish(state, event, upd))[0], [*effects, *r[1]]
        return state, effects
    tid = pre if pre not in state.subjects else f"{pre}.{event.seq}"
    reply = Post(id=tid, wait=OWNER, about=post.about, channel=post.channel, doc=thread_doc, at=event.at)
    return (r := publish(state, event, replace(reply, to=event.data["ref"])))[0], [*effects, *r[1]]


@on("post.rewritten")
def rewritten(state: State, event: Event) -> Result:
    post, n, w = state.subjects.get(event.subject), event.data.get("doc"), event.data.get("was")
    cur = {k: v for k, v in post.doc.items() if k != "thread"} if isinstance(post, Post) else None
    sup = any(p.supersedes == event.subject and not p.gone for p in state.of(Post))
    if not isinstance(post, Post) or post.gone or post.retiring or post.folded or not post.ref or sup or cur != w:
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
    refused, kind = event.data.get("refused"), event.data["kind"]
    p = state.subjects.get(refused.get("post") or "") if isinstance(refused, Mapping) else None
    if kind == "publish" and isinstance(p, Post) and (p.gone or p.retiring):
        if not p.ref and p.retiring:
            return state.put(replace(p, wait=None, gone=True, retiring=False, folded=False, cover=None)), []
        return state, []
    state, effects = core_failed(state, event)
    if kind == "retract" and isinstance(p, Post) and p.retiring and not p.gone:
        return (r := reduce.retract_failed(state, event, p))[0], [*effects, *r[1]]
    if kind != "publish" or refused is None or not state[refused["post"]].open:
        return state, effects
    why = f"it could not be delivered, and sending it again would fail the same way: {event.data['error']}"
    return (r := returned(state, event, state[refused["post"]], [why]))[0], [*effects, *r[1]]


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
