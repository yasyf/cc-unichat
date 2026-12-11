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
    found, subs = [], state.subjects
    bad = "{{{0}|{1}}} names nothing: refer to a URL or to a decision, ask or post by its id"
    for text in (doc.title, *doc.texts):
        found += [f"{{{t}}} has no words: write what it is for after a |" for t in WORDLESS.findall(text)]
        found += [bad.format(t, w) for t, w in REF.findall(text) if not t.startswith("https://") and t not in subs]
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
            ps = (p for p in subjects.values() if isinstance(p, Post) and p.about == to and p.ref)
            return next((p.ref for p in ps if not (p.gone or p.folded)), None) or thread(subjects, ask)
        case Ask(source=source):
            ok = permalink(source) or source.startswith(WEB)
            return (source if live_ref(subjects, source) else None) if ok else ""
    return to if ADDRESS.match(to or "") and live_ref(subjects, to) else None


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


def dest_of(ch: str, to: str | None, ref: str | None = None) -> str:
    if (m := reduce.PERMALINK.search(ref or "")) and m[3] and f"{m[3]}{m[4]}" != m[2]:
        return f"{m[1]}/{m[3]}{m[4]}"
    if to:
        return to if to.startswith(WEB) else (permalink(to, True) or to) if to.startswith("https://") else f"dm:{to}"
    return ch if ch.startswith(WEB) else f"root:{m[1] if m else ch}"


def need_src(state: State, subject: str, drop: str) -> tuple[str | None, str, Ask | None, str]:
    lane, ask = reduce.lane_of(state, subject), reduce.owning(state, subject)
    ch = state[lane].channel if lane and lane in state.subjects else dashboard(subject)
    ok = bool(ask and (src := ask.source).startswith("https://") and f"/archives/{ch}/" in src)
    return lane, ch, ask, src if ok and not reduce.answered_in_thread(state.drop(drop), ask) else ""


def in_place(state: State, event: Event, old: Post, to: str | None, apart: bool) -> bool:
    bad = not old.ref or old.gone or "task" in old.doc or "task" in event.data["doc"]
    owner, uned = state.subjects.get(old.about), any("cant_update_message" in w for w in old.returned)
    if bad or isinstance(owner, Decision) or type(owner).__name__ == "Page" or uned:
        return False
    lane, ch, ask, src = need_src(state, event.subject, old.id)
    old_ask, sub, sub_s = reduce.owning(state, old.about), event.subject, state.subjects.get(event.subject)
    cross = sub != old.id and (isinstance(sub_s, Post) or ask != old_ask or (old.done and sub != old.about))
    if reduce.lane_of(state, old.about) != lane or old.channel != ch or cross:
        return False
    od = dest_of(old.channel, old.to, old.ref)
    if apart or to or sub == old.id or od.startswith("dm:"):
        return od == dest_of(ch, None if apart else to) if apart or to else sub == old.id
    if src:
        return reduce.post_place(old) == permalink(src, True)
    same = old.about == sub or (ask is not None and old_ask == ask)
    return od.startswith(("root:", WEB)) or same or od == dest_of(ch, reduce.place(state.drop(old.id), sub))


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
        kw = dict(about=about, doc=data["doc"], wait=OWNER, tries=1, draft=False, returned=(), folded=False)
        post = replace(old, **kw, cover=None, supersedes=None, done=done, lands=old.lands if lands is None else lands)
    else:
        if isinstance(old, Post) and not to and not apart:
            src, dm = need_src(state, event.subject, old.id)[3], bool(old.to and re.fullmatch(r"[UW][A-Z0-9]+", old.to))
            if not dm and (not src or reduce.post_place(old) == permalink(src, True)):
                cand = old.to or (old.ref if not reduce.post_place(old).startswith("root:") else None)
                to, apart = (cand, False) if cand and live_ref(state.subjects, cand) else (None, True)
        kw = dict(done=bool(data.get("done")), lands=lands, supersedes=supersedes)
        post = addressed(state, event, id, event.subject, data["doc"], to, apart, **kw)
        if withdrawn and not supersedes:
            state, closed = withdraw(state, event, withdrawn, withdrawal(state, data["doc"], withdrawn))
            state, woken = settle(state, state[withdrawn].lane, event)
            effects = [*closed, *woken]
    operator = ("run", None) in data.items() and (lane := reduce.lane_of(state, event.subject))
    if operator:
        state = reduce.deliver(state, lane, event, ask.id if (ask := reduce.owning(state, post.about)) else None)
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
    if (post := state[event.subject]).folded or post.gone:
        return state, effects
    base, sep, tail = post.id.partition(".thread")
    if sep and (not tail or tail.startswith(".")) and isinstance(par := state.subjects.get(base), Post):
        ex, par = (post, par) if not (par.gone or par.folded) else (None, None)
    else:
        pre, par = f"{post.id}.thread", post
        live = [p for p in state.of(Post) if not p.gone and (p.id == pre or p.id.startswith(f"{pre}."))]
        if (ex := max(live, key=reduce.post_key) if live else None) is None:
            if not (want := post.doc.get("thread")):
                return state, effects
            tid = pre if pre not in state.subjects else f"{pre}.{event.seq}"
            reply = Post(id=tid, wait=OWNER, about=post.about, channel=post.channel, doc=want, at=event.at)
            return (r := publish(state, event, replace(reply, to=event.data["ref"])))[0], [*effects, *r[1]]
    if par is None or not ex.ref:
        return state, effects
    want = par.doc.get("thread") or {"blocks": [{"kind": "text", "text": f"Updated in {{{par.id}|the post above}}."}]}
    if ex.doc == want and not ex.folded:
        return state, effects
    r = publish(state, event, replace(ex, about=par.about, doc=want, folded=False, cover=None, tries=1))
    return r[0], [*effects, *r[1]]


@on("post.rewritten")
def rewritten(state: State, event: Event) -> Result:
    p, n, w = state.subjects.get(event.subject), event.data.get("doc"), event.data.get("was")
    if not isinstance(p, Post) or p.gone or p.folded or p.returned or not p.ref:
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
    refused, kind = event.data.get("refused"), event.data["kind"]
    if kind == "publish" and refused and isinstance(p := state.subjects.get(refused["post"]), Post) and p.gone:
        return state, []
    state, effects = core_failed(state, event)
    if kind != "publish" or refused is None or not (p := state[refused["post"]]).open:
        return state, effects
    err = event.data["error"]
    why = f"it could not be delivered, and sending it again would fail the same way: {err}"
    if p.ref and "message_not_found" in err:
        p = replace(p, gone=True, folded=False, cover=None, kept=False)
    elif p.ref and "cant_update_message" in err:
        p = replace(p, returned=(why,))
    return (r := returned(state, event, p, [why]))[0], [*effects, *r[1]]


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
    if isinstance(about, Ask) and post.done and about.open:
        return state.put(replace(about, wait=until(post.id))), effects
    found, lane = reduce.owning(state, post.about), reduce.lane_of(state, post.about)
    if found is None or not state[found.id].open or lane is None:
        return state, effects
    state, more = settle(state, lane, event)
    return state, [*effects, *more]
