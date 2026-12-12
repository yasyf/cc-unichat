from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from dataclasses import asdict, replace
from typing import Any

from . import hosts, model, prcard
from .doc import Change, Doc
from .hosts import CURSOR, JOB, META, capped, deps, holds, host, queued, reachable, run_fenced, running, seq
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, until

JUDGE_LEASE, RUN_LEASE, CHECK_LEASE, HEARTBEAT_LIMIT = 20.0, 600.0, 60.0, 3
PUBLISH_LEASE, PUBLISH_TRIES, RELEASE_LEASE, RELEASE_TRIES, UNDO_WINDOW = 30.0, 3, 120.0, 3, 600.0
UNDO_PASSED = "the ten minutes to undo this answer have passed; reply in the thread to change it"
MAIN = "lane-main"
CCI_LANE = re.compile(r"[\w.:/-]+(?:@[\w.-]+)?")
CHECKBACK_WHY = (
    "A pull request wakes you when it merges, closes, goes red or gets a review, so this check-back is not needed."
)

Result = tuple[State, list[Effect]]
HANDLERS: dict[str, Callable[[State, Event], Result]] = {}
BEFORE: list[Callable[[State, Event, str], State]] = []
AFTER: list[Callable[[State, State, Event, list[Effect]], Result]] = []
WAKE: dict[type, Callable[[State, Event, Any], Result]] = {}
RULES: dict[str, Callable[[Mapping[str, Subject], str, Mapping[str, Any]], str | None]] = {}


def on(kind: str) -> Callable[[Callable[[State, Event], Result]], Callable[[State, Event], Result]]:
    return lambda handler: HANDLERS.update({kind: handler}) or handler


def post_id(event: Event) -> str | None:
    if event.kind in ("post.published", "deadline.fired"):
        return event.subject
    r = event.data.get("refused") if event.kind == "effect.failed" and event.data.get("kind") == "publish" else None
    return r.get("post") if isinstance(r, Mapping) else None


def applied(state: State, event: Event) -> Result:
    if (rule := RULES.get(event.kind)) and (why := rule(state.subjects, event.subject, event.data)):
        raise PermissionError(why)
    return HANDLERS[event.kind](state, event)


def reduce(state: State, event: Event) -> Result:
    current = state
    if (id := post_id(event)) and id not in current.subjects:
        for restore in BEFORE:
            current = restore(current, event, id)
    try:
        new, effects = applied(current, event)
        lid = lane_of(new, event.subject) or lane_of(new, event.data.get("run") or "")
        if (line := event.data.get("ledger")) and isinstance(lane := new.subjects.get(lid or ""), Lane):
            new = new.put(replace(lane, ledger=(*lane.ledger, line)))
    except Exception as error:
        missed = event.kind == "decision.undone" and isinstance(error, PermissionError)
        new, effects = (state if missed else state.defect(f"{event.kind}:{type(error).__name__}")), []
    for after in AFTER:
        new, effects = after(state, new, event, effects)
    new = sync_lanes(state, new)
    return replace(new, seq=event.seq), effects


def start(ev: Event, role: str, about: str, lane: str | None, name: str | None = None, **kw: Any) -> tuple[Run, Effect]:
    asks, host, lease = kw.pop("asks", frozenset()), kw.pop("host", None), Wait(deadline=ev.at + RUN_LEASE)
    run = Run(id=name or f"run-{ev.seq}", wait=lease, role=role, about=about, lane=lane, host=host, asks=asks)
    return run, Effect("run.start", {"run": run.id, "role": role, "about": about, "lane": lane, **kw})


def release(state: State, event: Event, id: str, stream: str, tries: int = 0) -> Result:
    held = model.Release(id=f"release-{id}", wait=Wait(deadline=event.at + RELEASE_LEASE), stream=stream, tries=tries)
    return state.put(held), [Effect("host.release", {"release": held.id, "stream": stream})]


def publish(state: State, event: Event, post: Post) -> Result:
    fresh = {"tries": min(post.tries, 1), "returned": ()} if not post.open else {}
    post = replace(post, wait=Wait(deadline=event.at + PUBLISH_LEASE), **fresh)
    return state.put(post), [Effect("publish", {"post": post.id})]


def advise(state: State, event: Event) -> State:
    sub = state.subjects.get(event.subject)
    lane_id = getattr(sub, "lane", None) or (lane_of(state, sub.about) if hasattr(sub, "about") else None)
    if not event.data.get("note") or not lane_id or lane_id not in state.subjects:
        return state
    return deliver(state, lane_id, event, wake=False, live=True)


def owning(state: State, id: str) -> Ask | None:
    subject = state.subjects.get(id)
    ask = subject if isinstance(subject, Ask) else state.subjects.get(getattr(subject, "ask", None) or "")
    return ask if isinstance(ask, Ask) else None


def lane_of(state: State, id: str) -> str | None:
    subject = state.subjects.get(id)
    return subject.id if isinstance(subject, Lane) else getattr(subject, "lane", None)


def lane_of_run(state: State, run: Run) -> str | None:
    return run.lane or lane_of(state, run.about)


def lane_stopped(state: State, id: str | None) -> bool:
    return bool(id and isinstance(ln := state.subjects.get(id), Lane) and ln.stopped is not None)


def stopped_msg(s: Mapping[str, Subject], id: str | None) -> str | None:
    sub = s.get(id or "")
    lid = sub.id if isinstance(sub, Lane) else getattr(sub, "lane", None)
    ln = s.get(lid or "")
    return f"{lid} is stopped: {ln.stopped}" if isinstance(ln, Lane) and ln.stopped is not None else None


def surviving_fallback(state: State, lane_id: str) -> str:
    cur, seen = lane_id, set()
    while cur and cur not in seen and isinstance(ln := state.subjects.get(cur), Lane):
        if ln.stopped is None:
            return cur
        seen.add(cur)
        cur = ln.parent or ""
    return MAIN


def post_key(post: Post) -> tuple[int, int, float, str]:
    r = post.id.split("-", 1)[1] if "-" in post.id else ""
    h, t = r.split(".", 1)[0], r.rsplit(".", 1)[-1]
    n = h if h.isdigit() else t if "." in r and t.isdigit() else ""
    return (0, int(n), post.at, post.id) if n else (1, 0, post.at, post.id)


def paged(sub: Subject | None) -> str | None:
    return None if sub is None or isinstance(sub, Ask | Post | Run) else getattr(sub, "about", None)


def answered_in_thread(state: State, ask: Ask) -> bool:
    get, src = state.subjects.get, permalink(ask.source, True) if ask.source.startswith((WEB, "https://")) else None
    seen = {p.id for p in told(state, ask)}
    for p in state.of(Post):
        if p.returned or p.gone or not (p.ref or p.open):
            continue
        mine = p.id in seen or owning(state, paged(get(p.about)) or "") == ask
        if mine and (src is None or permalink(p.ref or p.to, True) == src):
            return True
    return False


def is_card(post: Post, dec: Decision) -> bool:
    p, d = (any(b.get("kind") == "options" for b in doc.get("blocks", ())) for doc in (post.doc, dec.doc))
    return p or not d


def decision_cards(subjects: Mapping[str, Subject], dec: Decision) -> list[Post]:
    ps = (p for p in subjects.values() if isinstance(p, Post) and p.about == dec.id and not (p.gone or p.folded))
    return [p for p in ps if is_card(p, dec)]


def active_card(subjects: Mapping[str, Subject], dec: Decision) -> Post | None:
    ps = [p for p in subjects.values() if isinstance(p, Post) and p.about == dec.id and p.ref and not p.gone]
    live = [p for p in ps if not p.folded and is_card(p, dec)] or [p for p in ps if not p.folded]
    return max([p for p in live if is_root(p)] or live, key=post_key) if live else None


def is_root(p: Post) -> bool:
    return not (p.to or "").startswith("https://") and (not p.ref or permalink(p.ref) in (None, permalink(p.ref, True)))


def thread_key(p: Post) -> str:
    return permalink(p.to if (p.to or "").startswith("https://") else p.ref, True) or ""


def fold_blocked(s: Mapping[str, Subject], p: Post, fold: Collection[str] = (), cover: str | None = None) -> str | None:
    if isinstance(d := s.get(p.about), Decision) and d.open and is_card(p, d):
        return f"{p.id} is the card for {d.id}, which keeps its card form"
    live = [q for q in s.values() if isinstance(q, Post) and q.ref and not (q.gone or q.folded)]
    live = [q for q in live if q.channel == p.channel and q.id not in fold and q.id != p.id]
    roots = {q.about for q in live if is_root(q) and isinstance(d := s.get(q.about), Decision) and is_card(q, d)}
    c = s[cover] if cover and s.get(cover) in live and valid_cover(State(subjects=s), p, cover) else None
    kept = roots | ({t for t in (*Doc.of(c.doc).refs, paged(s.get(c.about)) or "") if t != c.about} if c else set())
    refs = (t for t in (*Doc.of(p.doc).refs, paged(s.get(p.about)) or "") if t not in kept and t != p.about)
    if cid := next((t for t in refs if isinstance(d := s.get(t), Decision) and d.open), None):
        return f"{p.id} carries open decision {cid}'s buttons"
    k = thread_key(p) if is_root(p) else ""
    if not (k and (under := [q for q in live if not is_root(q) and thread_key(q) == k])):
        return None
    decs = {d.id for q in under if isinstance(d := s.get(q.about), Decision) and d.open}
    later = any(is_root(q) and q.about == p.about and post_key(q) > post_key(p) for q in live)
    blocked = bool(decs - roots) or (any(q.about == p.about for q in under) and not later)
    return f"{p.id} is a thread root whose only covering post is in its own thread" if blocked else None


def place(state: State, about: str, to: str | None = None, apart: bool = False) -> str | None:
    sub, lane = (get := state.subjects.get)(about), lane_of(state, about)
    under = paged(sub)
    ask = owning(state, about) or (owning(state, under) if under else None)
    ch = state[lane].channel if lane and lane in state.subjects else model.dashboard(about)
    web, s = ch.startswith(WEB), ask.source if ask is not None else ""
    ok = s.startswith((WEB, "https://")) if web else s.startswith("https://") and f"/archives/{ch}/" in s
    if to or apart or (ok and ask is not None and not answered_in_thread(state, ask)):
        return to or (None if apart else s)
    if not web and not isinstance(sub, Decision) and not isinstance(get(under or ""), Decision):
        return None
    ok_p = (p for p in state.of(Post) if p.channel == ch and not (p.to or p.gone or p.folded))
    roots = sorted((p for p in ok_p if (p.ref or "").startswith((WEB, "https://")) and is_root(p)), key=post_key)[::-1]
    own = {t for t in (about, under) if t and not isinstance(get(t), Lane)} - ({ask.id} if ask else set())
    if found := next((p.ref for p in roots if p.about in own), None):
        return found
    if ok and permalink(s) in (None, permalink(s, True)):
        return s
    return next((p.ref for p in roots if ask and p.about == ask.id), None)


def addressed(
    s: State, ev: Event, id: str, about: str, doc: Mapping[str, Any], to: str | None = None, apart: bool = False, **kw
) -> Post:
    ch = s[lane].channel if (lane := lane_of(s, about)) else model.dashboard(about)
    dst = place(s, about, to, apart)
    opts = any(b.get("kind") == "options" for b in doc.get("blocks", ()))
    if isinstance(s.subjects.get(about), Decision) and opts and (dst or "").startswith("https://"):
        dst = None
    return Post(id=id, wait=OWNER, about=about, channel=ch, doc=doc, at=ev.at, to=dst, **kw)


def redraw(state: State, event: Event, about: str, doc: Mapping[str, Any] | None = None) -> Result:
    effects, sub = [], state.subjects.get(about)
    posts = [p for p in state.of(Post) if p.about == about and not (p.draft or p.gone) and (p.ref or not p.folded)]
    for drawn in posts:
        if doc is not None:
            if isinstance(sub, Decision) and not is_card(drawn, sub):
                continue
            tail = [b for b in drawn.doc["blocks"] if b.get("kind") == "status"]
            drawn = replace(drawn, doc={**doc, "blocks": [*doc["blocks"], *tail]})
        state, more = publish(state, event, drawn)
        effects += more
    return state, effects


def replace_card(state: State, event: Event, dec: Decision, doc: Mapping[str, Any]) -> Result:
    state = state.put(dec := replace(dec, doc=doc))
    cards = [p for p in decision_cards(state.subjects, dec) if not p.draft]
    roots = [p for p in cards if is_root(p)]
    keep = max(roots, key=lambda p: (bool(p.ref or p.open), post_key(p))) if roots else None
    src = keep or (max(cards, key=post_key) if cards else None)
    tail = [b for b in src.doc["blocks"] if b.get("kind") == "status"] if src else []
    body, raw = ({**doc, "blocks": [*doc["blocks"], *tail]} if tail else doc), f"post-{event.seq}"
    nid = keep.id if keep else raw if raw not in state.subjects else f"{raw}.{dec.id}"
    fold = [p for p in cards if p.id != nid and (bool(keep and keep.ref) or not p.ref)]
    kept = replace(keep, doc=body, tries=keep.tries if keep.ref else 1, returned=()) if keep else None
    state, folded = fold_posts(state, event, fold, nid)
    state, posted = publish(state, event, kept or addressed(state, event, nid, dec.id, body, apart=True))
    return state, [*folded, *posted]


def undo_until(state: State, id: str) -> float | None:
    return u.wait.deadline if (u := state.subjects.get(f"undo-{id}")) and u.open else None


def put_decision(state: State, event: Event, decision: Decision) -> State:
    uid = f"undo-{decision.id}"
    if decision.open or decision.closed is not None:
        return state.drop(uid).put(decision)
    return state.put(decision, model.Undo(id=uid, wait=Wait(deadline=event.at + UNDO_WINDOW), decision=decision.id))


def sync_posts(state: State, event: Event, posts: Collection[Post]) -> Result:
    effects: list[Effect] = []
    for post in posts:
        state, more = publish(state, event, post) if post.ref else (state.put(replace(post, wait=None)), [])
        effects += more
    return state, effects


def fold_posts(state: State, event: Event, posts: Collection[Post], cover: str | None = None) -> Result:
    return sync_posts(state, event, [replace(p, folded=True, cover=cover, kept=False) for p in posts])


def withdraw(state: State, event: Event, id: str, why: str = "withdrawn") -> Result:
    decision = isinstance(s := state[id], Decision)
    updated = replace(s, wait=None, closed=why, closed_at=event.at) if decision else replace(s, wait=None)
    state = put_decision(state, event, updated) if decision else state.put(updated)
    fenced: list[Effect] = []
    if decision:
        state, fenced = fence_dependents(state, event, (id,), reopen=False)
        state, sched = schedule(state, event)
        fenced += sched
    posts = [p for p in state.of(Post) if p.about == id and not p.gone]
    state, more = sync_posts(state, event, posts) if decision else fold_posts(state, event, posts)
    return state, [*fenced, *more]


def post_place(post: Post) -> str:
    if (m := PERMALINK.search(post.ref or "")) and m[3] and f"{m[3]}{m[4]}" != m[2]:
        return f"{m[1]}/{m[3]}{m[4]}"
    if post.to and not re.fullmatch(r"[UW][A-Z0-9]+", post.to):
        return permalink(post.to, True) or post.to
    return f"root:{m[1]}" if m else f"root:{post.channel}"


def valid_cover(state: State, post: Post, cover: str | None, *, pending: bool = False) -> str | None:
    c, get = state.subjects.get(cover or ""), state.subjects.get
    if not isinstance(c, Post) or c.id in (post.id, f"{post.id}.thread") or post_key(c) <= post_key(post):
        return None
    if c.gone or c.folded or c.draft or c.returned:
        return None
    dp, dc = isinstance(sp := get(post.about), Decision), isinstance(sc := get(c.about), Decision)
    if dp != dc:
        return None
    if dp and ((cp := is_card(post, sp)) or is_card(c, sc)):
        ok = cp and is_card(c, sc) and c.about == post.about and (c.ref or (pending and is_root(c) and c.open))
        return c.id if ok and (is_root(c) or post_place(c) == post_place(post)) else None
    return c.id if c.ref and post_place(c) == post_place(post) else None


def follow_cover(state: State, id: str, cur: str | None, links: Mapping[str, str] | None = None) -> str | None:
    seen, get = {id}, state.subjects.get
    while cur and cur not in seen:
        if (cur not in links) if links is not None else not (isinstance(t := get(cur), Post) and t.folded):
            return cur
        seen.add(cur)
        cur = links[cur] if links is not None else t.cover
    return None if cur in seen else cur


def tidy(state: State, event: Event, fold: tuple[str, ...], covers: Mapping[str, str] | None = None) -> Result:
    plan, cmap, ids = {}, covers or {}, list(dict.fromkeys(fold))
    for id in sorted(ids, key=lambda i: post_key(state[i]), reverse=True):
        p = state[id]
        if not (p.gone or (p.folded and valid_cover(state, p, p.cover))):
            live = valid_cover(state, p, follow_cover(state, id, cmap.get(id), plan))
            if live and not fold_blocked(state.subjects, p, {*plan, id}, live):
                plan[id] = live
    folded = [replace(state[i], folded=True, cover=plan[i], kept=False) for i in ids if i in plan]
    return sync_posts(state, event, folded)


def returned(state: State, event: Event, post: Post, why: list[str]) -> Result:
    state = state.put(replace(post, wait=None, returned=tuple(why) if not post.ref else post.returned))
    ask, lane = owning(state, post.about), lane_of(state, post.about)
    if lane_stopped(state, lane):
        return state, []
    if ask and ask.lane in state.subjects and (ask.open or (post.done and not post.ref)):
        return reopen(state, event, ask)
    return settle(deliver(state, lane, event), lane, event) if lane and lane in state.subjects else (state, [])


def reopen(state: State, event: Event, ask: Ask) -> Result:
    if lane_stopped(state, ask.lane):
        return state, []
    return settle(deliver(state.put(replace(ask, front=None, wait=OWNER)), ask.lane, event, ask.id), ask.lane, event)


def deliver(state: State, lane: str, ev: Event, ask: str | None = None, wake: bool = True, live: bool = False) -> State:
    if lane_stopped(state, lane):
        return state
    about = state[lane]
    if live and (run := state.subjects.get(about.run or "")) and run.open:
        inbox = run.inbox if ev.seq in run.inbox else (*run.inbox, ev.seq)
        wakes, asks = run.wakes | ({ev.seq} if wake else set()), run.asks | ({ask} if ask else set())
        return state.put(replace(run, inbox=inbox, wakes=wakes, asks=asks))
    if not wake:
        return state if ev.seq in about.held + about.pending else state.put(replace(about, held=(*about.held, ev.seq)))
    return state.put(replace(about, pending=(*about.pending, ev.seq), asks=about.asks | ({ask} if ask else set())))


def child_of(s: Subject) -> str | None:
    if isinstance(s, Post):
        return s.about if s.draft or s.done else None
    return s.parent if isinstance(s, Ask) else getattr(s, "ask", None)


def waiting(state: State, ask: Ask) -> set[str]:
    return {s.id for s in state.subjects.values() if s.open and child_of(s) == ask.id}


def live_by(state: State) -> tuple[dict[str, list[Subject]], set[str]]:
    raw, heard, asks, kids, seen = defaultdict(list), set(), [], {}, set()
    for s in state.subjects.values():
        if s.open and isinstance(s, Run):
            for aid in s.asks if s.role == "owner" else (s.about,) if s.role == "side" else ():
                raw[aid].append(s)
        elif s.open and (p := child_of(s)) is not None:
            raw[p].append(s)
        if s.open and isinstance(s, Ask):
            asks.append(s.id)
            raw[s.id] += [t for i in s.wait.until if (t := state.subjects.get(i)) and t.open and not isinstance(t, Run)]
        if isinstance(s, Post) and not s.returned:
            cur = getattr(state.subjects.get(s.about), "ask", None) or s.about
            while cur and cur not in heard:
                heard.add(cur)
                cur = a.parent if isinstance(a := state.subjects.get(cur), Ask) else None
    for stack in ([(r, False)] for r in asks):
        while stack:
            aid, done = stack.pop()
            if done:
                kids[aid] = list({s.id: s for s in raw[aid]}.values())
            elif aid not in seen:
                seen.add(aid)
                stack += [(aid, True), *((s.id, False) for s in raw[aid] if isinstance(s, Ask) and s.id not in seen)]
    return kids, heard


def task_stopped(state: State, run: Run) -> bool:
    return (
        (isinstance(about := state.subjects.get(run.about), Task) and not about.open)
        or run_fenced(state, run)
        or lane_stopped(state, lane_of_run(state, run))
    )


def stopped_outcome(state: State, run: Run) -> dict[str, str]:
    if isinstance(task := state.subjects.get(run.about), Task) and not task.open and task.outcome == "stopped":
        return {"outcome": "stopped", "result": f"stopped: {task.why}"}
    if isinstance(ln := state.subjects.get(lane_of_run(state, run) or ""), Lane) and ln.stopped is not None:
        return {"outcome": "stopped", "result": f"stopped: {ln.stopped}"}
    return {}


def task_eta(needs: Mapping[str, Any]) -> float | None:
    return float(eta) if isinstance(eta := needs.get("eta"), int | float) and not isinstance(eta, bool) else None


def live_tasks(state: State, ask: Ask) -> list[Task]:
    ids = {ask.id} | {a.id for a in state.live(Ask) if a.parent == ask.id}
    tasks = (t for t in state.live(Task) if t.ask in ids and t.lane == ask.lane)
    return [t for t in tasks if t.wait.deadline is None and t.role != "parent"]


def owner_ask(state: State, ask: Ask) -> bool:
    return ask.parent is None and (ask.source == ask.id or ask.source not in state.subjects)


def updates_for(state: State, ask: Ask) -> list[Post]:
    get = state.subjects.get
    ps = (p for p in told(state, ask) if not (p.returned or p.draft or p.gone or p.id.endswith(".thread")))
    return [p for p in ps if (p.ref or p.open) and not isinstance(get(p.about), Decision)]


def told(state: State, ask: Ask) -> list[Post]:
    tied = {s.id for s in state.subjects.values() if ask.id in (getattr(s, "ask", 0), getattr(s, "parent", 0))}
    return [p for p in state.of(Post) if p.about in tied | {ask.id}]


def unanswered(state: State, post: Post) -> list[Ask]:
    told = {getattr(s, k, None) for s in state.subjects.values() for k in ("ask", "parent")}
    at, told = permalink(post.to or post.ref, True), told | {p.about for p in state.of(Post) if not p.returned}
    return [a for a in state.live(Ask) if a.id not in told and permalink(a.source) and permalink(a.source, True) == at]


def settle(state: State, lane_id: str, event: Event) -> Result:
    """Wake the lane if it has news, then wait each ask on what is open under it, or on the owner once nothing is."""
    if lane_stopped(state, lane_id):
        return state, []
    asks, effects, lane = [a for a in state.live(Ask) if a.lane == lane_id and a.front is None], [], state[lane_id]
    if lane.run is None and lane.pending:
        run_id = f"run-{event.seq}.{lane_id}" if f"run-{event.seq}" in state.subjects else f"run-{event.seq}"
        events = list(dict.fromkeys((*lane.held, *lane.pending)))
        run, effect = start(event, "owner", lane_id, lane_id, name=run_id, asks=lane.asks, events=events)
        lane, effects = replace(lane, run=run.id, pending=(), asks=frozenset(), held=()), [*effects, effect]
        state = state.put(run)
    state = state.put(replace(lane, wait=until(lane.run) if lane.run else OWNER))
    for ask in (state[a.id] for a in asks):
        on = waiting(state, ask) | ({lane.run} if lane.run else set())
        state = state.put(replace(ask, wait=until(*on) if on else OWNER))
    return state, effects


def route(state: State, event: Event, ask: Ask, lane_id: str) -> Result:
    data = event.data
    up = state[state[ask.parent].lane] if ask.parent and ask.parent in state.subjects else None
    up_f = {"parent": up.id, "context": up.context, "indexed": up.indexed} if up else {}
    ch, rk = up.channel if up else model.dashboard(lane_id), data.get("rank", up.rank if up else 2)
    lane = state.subjects.get(lane_id) or Lane(id=lane_id, wait=OWNER, channel=ch, rank=rk, **up_f)
    if data.get("channel") and lane.channel.startswith(WEB):
        lane = replace(lane, channel=data["channel"])
    ask = replace(ask, project=data.get("project"), priorities=tuple(data.get("priorities", ())))
    if lane.stopped is not None:
        if owner_ask(state, ask) and ask.source != ask.id:
            target = surviving_fallback(state, lane_id)
            note = ask.brief or f"({lane_id} is stopped: {lane.stopped})"
            return route(state, event, replace(ask, brief=note), target)
        return state.put(lane, replace(ask, lane=lane_id, front=None, wait=None, stopped=lane.stopped)), []
    if lane.run and ask.source != ask.id and ask.source not in state.subjects:
        run, effect = start(event, "side", ask.id, lane_id, events=[seq(ask.id)], fork=lane.run)
        told = replace(live := state[lane.run], inbox=(*live.inbox, seq(ask.id)))
        return state.put(lane, run, told, replace(ask, lane=lane_id, front=run.id, wait=until(run.id))), [effect]
    state = state.put(lane, replace(ask, lane=lane_id, front=None, wait=OWNER))
    own = lane.run is not None and data.get("run") == lane.run
    return settle(deliver(state, lane_id, event, ask.id, wake=not own), lane_id, event)


def fence_task(
    state: State,
    event: Event,
    task: Task,
    *,
    after: tuple[str, ...] | None = None,
    close: str | None = None,
    why: str | None = None,
    needs: Mapping[str, Any] = (),
) -> Result:
    live = [r for r in state.live(Run) if r.about == task.id and r.role != "judge"]
    held, active = [r.id for r in live if r.held is not None], [r for r in live if r.held is None]
    stopped = [replace(r, lapses=max(r.lapses, 1), wait=Wait(deadline=event.at + CHECK_LEASE)) for r in active]
    kw = (
        dict(wait=None, outcome=close, why=close if why is None else why)
        if close is not None
        else dict(wait=OWNER, outcome=None, why=None, after=task.after if after is None else after)
    )
    drop_k = () if close is not None else ("handoff", "cleanup_obligation")
    base_needs = {k: v for k, v in task.needs.items() if k not in drop_k}
    nt = replace(task, needs={**base_needs, **dict(needs), "fence_seq": event.seq}, **kw)
    state = state.drop(*held).put(nt, *stopped) if held else state.put(nt, *stopped)
    return state, [Effect("run.stop", {"run": r.id}) for r in active]


def fence_dependents(state: State, event: Event, roots: Collection[str], *, reopen: bool = True) -> Result:
    by_dep: dict[str, list[str]] = defaultdict(list)
    for t in state.of(Task):
        for d in deps(t):
            by_dep[d].append(t.id)
    effects: list[Effect] = []
    reached = reachable(roots, by_dep.__getitem__) - set(roots)
    for tid in sorted(reached, key=lambda i: (seq(i), i)):
        cur = state[tid]
        owner = state.subjects.get(cur.needs.get("work") or "") if cur.needs.get("work") else cur
        is_ho = isinstance(owner, Task) and bool(owner.needs.get("handoff_of"))
        ho_open = is_ho and (owner.open or any(n.open for n in child_nodes(state, owner)))
        creators = hosts.teardown_creators(state, owner) if isinstance(owner, Task) else ()
        creator_hit = any(c in reached for c in creators)
        td_done = (
            not cur.open
            and cur.outcome == "handed_off"
            and isinstance(owner, Task)
            and bool(owner.needs.get("handoff"))
        )
        if cur.open or (reopen and not (td_done and not creator_hit) and (not is_ho or ho_open)):
            gen = {"gen_seq": event.seq} if reopen and cur is owner and creator_hit else ()
            state, more = fence_task(state, event, cur, needs=gen)
            effects += more
        else:
            stale = dict(cur.needs.get("stale_upstreams") or {}) | dict.fromkeys(roots, event.seq)
            state = state.put(replace(cur, needs={**cur.needs, "stale_upstreams": stale}))
    return sync_waits(state)[0], effects


def child_nodes(state: State, work: Task, after_id: str | None = None) -> list[Task]:
    ids = list(work.needs.get("children") or ())
    ids = ids[ids.index(after_id) + 1 :] if after_id in ids else ids
    return [t for i in ids if isinstance(t := state.subjects.get(i), Task)]


def close_children(state: State, event: Event, task: Task, outcome: str, why: str) -> Result:
    node = task.needs.get("node")
    work = task if node == "work" else state.subjects.get(task.needs.get("work") or "")
    if not isinstance(work, Task):
        return state, []
    effects: list[Effect] = []
    for child in [n for n in child_nodes(state, work, None if node == "work" else task.id) if n.open]:
        state, more = fence_task(state, event, child, close=outcome, why=why)
        effects += more
    return state, effects


def rework_or_fail(
    state: State, event: Event, node: Task, reason: str, failures: list[dict[str, Any]], *, reworkable: bool
) -> Result:
    if not isinstance(work := state.subjects.get(node.needs.get("work") or ""), Task):
        return complete_task(state, event, node, "rejected", why=reason)
    reworks, cap = int(work.needs.get("reworks", 0)), int(work.needs.get("max_rework", 2))
    hist = [*(work.needs.get("history") or ()), {"round": reworks, "node": node.id, "failures": failures}]
    if reworkable and reworks < cap:
        wn = {**work.needs, "reworks": reworks + 1, "failures": failures, "history": hist}
        state, effects = state.put(replace(work, wait=OWNER, outcome=None, why=None, needs=wn)), []
        for child in [node, *child_nodes(state, work, node.id)]:
            state, more = fence_task(state, event, state[child.id])
            effects += more
        return sync_waits(state)[0], effects
    if not work.needs.get("block_successors", True):
        return complete_task(state, event, replace(node, needs={**node.needs, "advised": failures}), "ok")
    state, ce = close_children(state, event, node, "rejected", reason)
    state, more = complete_task(state, event, node, "rejected", why=reason, wake=True)
    return state, [*ce, *more]


def finish_task_run(
    state: State, event: Event, task: Task, run: Run, outcome: str, text: str | None, data: Mapping[str, Any]
) -> Result:
    node = task.needs.get("node")
    if outcome != "stopped":
        if node == "check" and outcome != "ok":
            cid = task.needs.get("check_id", task.id)
            fail = [{"id": cid, "kind": "check", "status": outcome, "detail": text or outcome}]
            return rework_or_fail(state, event, task, text or f"check {cid} {outcome}", fail, reworkable=True)
        if node == "review":
            if run.role != task.role or outcome != "ok":
                d = text or f"reviewer {run.id} ended {outcome}"
                fail = [{"id": "review", "kind": "review", "status": "error", "detail": d}]
                return rework_or_fail(state, event, task, d, fail, reworkable=False)
            from . import drive

            ok, reworkable, summary, fails = drive.evaluate_verdict(task, data, text)
            if ok:
                return complete_task(state, event, replace(task, needs={**task.needs, "verdict": summary}), "ok")
            return rework_or_fail(state, event, task, summary, fails, reworkable=reworkable)
    ce: list[Effect] = []
    if outcome == "stopped" or (node == "work" and outcome != "ok"):
        state, ce = close_children(state, event, task, outcome, text or f"{node or 'task'} {task.id} {outcome}")
    state, more = complete_task(state, event, task, outcome, why=text if outcome == "stopped" else None)
    return state, [*ce, *more]


def sync_waits(state: State, scan: hosts.Scan | None = None) -> tuple[State, list[Task]]:
    sc = hosts.Scan(state) if scan is None else scan
    updates, blocked = [], []
    for t in (t for t in state.live(Task) if deps(t) and t.wait.deadline is None and t.role != "parent"):
        live = [r for r in state.live(Run) if r.about == t.id and r.role != "judge" and not run_fenced(state, r)]
        waiting, failed = sc.blockers(t)
        if waiting or failed:
            al = set(t.needs.get("always_after") or ())
            al_wait = [d for d in waiting if d in al]
            wd_decs, op_decs, _ = sc.decision_gates(t) if al else ((), (), ())
            keep = al_wait or (list(op_decs) if not wd_decs else [])
            want = until(*keep) if keep and failed else OWNER if failed else until(*waiting)
            if not any(r.held is None for r in live) and t.wait != want:
                updates.append(nt := replace(t, wait=want))
                if failed and not keep:
                    blocked.append(nt)
        elif not live and any(not isinstance(s := state.subjects.get(i), Run) or not s.open for i in t.wait.until):
            updates.append(replace(t, wait=OWNER))
    return (state.put(*updates) if updates else state), blocked


def cleanup_target(state: State, task: Task, td: Task) -> tuple[str, str | None, str]:
    raw = task.needs.get("handoff_owner") or td.needs.get("owner")
    if not raw and isinstance(ln := state.subjects.get(td.lane), Lane):
        raw = ln.cleanup_owner
    who = raw.strip() if isinstance(raw, str) and raw.strip() else None
    if who and isinstance(ol := state.subjects.get(who), Lane) and ol.stopped is None:
        return who, None, who
    ext = surviving_owner(state, td.lane, who)
    target = task.lane if not lane_stopped(state, task.lane) else td.lane
    return target, ext, (target if target != td.lane else (ext or "operator"))


def copy_handoff_nodes(state: State, td: Task, ht: Task, *, same_lane: bool) -> State:
    if not (nodes := child_nodes(state, td)):
        return state.put(ht)
    base = {"item": td.needs.get("item", td.id), "order": td.needs.get("order", 0), "work": ht.id}
    n_keys = ("node", "check_id", "command", "host", "ref", "fp", "criteria", "isolated")
    w_keys = ("item", "order", "max_rework", "block_successors", "criteria")
    prev, kids, extra = ht.id, [], []
    for n in nodes:
        nid = f"{ht.id}.check.{n.needs['check_id']}" if n.needs.get("node") == "check" else f"{ht.id}.review"
        keep = {k: n.needs[k] for k in n_keys if k in n.needs}
        keep |= {"pool_limit": n.needs["pool_limit"]} if same_lane and "pool_limit" in n.needs else {}
        kw = dict(ask=ht.ask, lane=ht.lane, rank=ht.rank, role=n.role, repo=n.repo, brief=n.brief, priority=ht.priority)
        extra.append(Task(id=nid, wait=until(prev), after=(prev,), needs=base | keep, **kw))
        kids.append(nid)
        prev = nid
    w_needs = (
        ht.needs | {k: td.needs[k] for k in w_keys if k in td.needs} | {"node": "work", "reworks": 0, "children": kids}
    )
    return state.put(replace(ht, needs=w_needs), *extra)


def handoff_blocked_teardowns(
    state: State, event: Event, scan: hosts.Scan | None = None
) -> tuple[State, list[Effect], hosts.Scan]:
    sc, effects = (hosts.Scan(state) if scan is None else scan), []
    while True:
        found = False
        for td in sorted(state.live(Task), key=lambda t: (seq(t.id), t.id)):
            if td.wait.deadline is not None or td.role == "parent" or lane_stopped(state, td.lane) or td.id in sc.live:
                continue
            orig = state.subjects.get(ho_id) if isinstance(ho_id := td.needs.get("handoff_of"), str) else None
            al = set(td.needs.get("always_after") or ())
            if isinstance(orig, Task):
                src = orig
            elif al and hosts.teardown_creators(state, td) and all(sc.dep_state(d, always=True) == "ready" for d in al):
                src = td
            else:
                continue
            wd_decs, op_decs, ok_decs = sc.decision_gates(td)
            if not wd_decs and "cleanup_obligation" in td.needs:
                td = replace(td, needs={k: v for k, v in td.needs.items() if k != "cleanup_obligation"})
                state = sc.state = state.put(td)
            term = [d for d in deps(td) if d not in al and sc.terminal_dep(d)]
            if not wd_decs and (isinstance(orig, Task) or op_decs or not term):
                continue
            gen_seq = int(td.needs.get("gen_seq", src.needs.get("gen_seq", 0)))
            target, ext, owner_name = cleanup_target(state, td, src)
            blk = hosts.blocked_by(state, td, sc)
            term_blk = {d: blk.get(d, sc.dep_state(d)) for d in term} | {d: sc.dep_state(d) for d in wd_decs}
            creators = ", ".join(hosts.teardown_creators(state, src)) or src.id
            why_blk = ", ".join(f"{d} ({st})" for d, st in term_blk.items())
            extra = {"to": ext} if ext and ext != "operator" else {}
            if wd_decs:
                ob = dict(
                    status="approval_required",
                    owner=owner_name,
                    lane=target,
                    blocked_by=term_blk,
                    withdrawn=list(wd_decs),
                    gen_seq=gen_seq,
                )
                prev = td.needs.get("cleanup_obligation")
                surfaced = isinstance(prev, Mapping) and all(
                    prev.get(k) == ob[k] for k in ("status", "gen_seq", "withdrawn")
                )
                if prev != ob:
                    state = sc.state = state.put(replace(td, needs={**td.needs, "cleanup_obligation": ob}))
                if not surfaced:
                    text = (
                        f"Cleanup approval required for {src.id} ({creators}, owner={owner_name}): gated teardown "
                        f"did not run because {why_blk}. Reapprove before teardown can proceed."
                    )
                    effects.append(Effect("operator.tell", {"about": src.id, "lane": target, "text": text, **extra}))
                continue
            found, why = True, f"gated teardown blocked by {why_blk}; handed off"
            hid = f"{td.id}.handoff" if f"{td.id}.handoff" not in state.subjects else f"{td.id}.handoff.{event.seq}"
            td_src = state[td.id]
            state, ce = close_children(state, event, td_src, "handed_off", why)
            held = [r.id for r in state.live(Run) if r.about == td.id and r.role != "judge" and r.held is not None]
            td_needs = {k: v for k, v in state[td.id].needs.items() if k != "cleanup_obligation"} | {"handoff": hid}
            closed = replace(state[td.id], wait=None, outcome="handed_off", why=why, needs=td_needs)
            state = state.drop(*held).put(closed) if held else state.put(closed)
            brief = (
                f"Surviving cleanup handoff for {td.id} ({creators}): gated teardown did not run because "
                f"{why_blk}. Verify state and perform safe teardown without running unapproved gated actions."
            )
            h_needs: dict[str, Any] = dict(
                handoff_of=td.id, gen_seq=gen_seq, handoff_seq=event.seq, blocked_by=term_blk
            )
            h_needs |= ({"handoff_owner": ext} if ext else {}) | (
                {"pool_limit": td.needs["pool_limit"]} if target == td.lane and "pool_limit" in td.needs else {}
            )
            aid = td.ask if target == td.lane else f"ask-handoff-{td.id}.{target}"
            if target != td.lane:
                ask = state.subjects.get(aid) or Ask(
                    id=aid, wait=OWNER, words=f"Cleanup handoff for {td.id}", source=aid, lane=target
                )
                state = state.put(replace(ask, wait=OWNER, stopped=None) if not ask.open else ask)
            rank = state[target].rank if target in state.subjects else td.rank
            h_kw = dict(id=hid, wait=OWNER, ask=aid, lane=target, rank=rank, role="operator", repo=td.repo)
            ht = Task(**h_kw, brief=brief, needs=h_needs, after=ok_decs, priority=td.priority)
            state = copy_handoff_nodes(state, td_src, ht, same_lane=target == td.lane)
            sc = hosts.Scan(state)
            state, _ = sync_waits(state, sc)
            effects += [*ce, Effect("operator.tell", {"about": td.id, "lane": target, "text": brief, **extra})]
            if target != td.lane and target in state.subjects:
                state, woken = settle(deliver(state, target, event, aid), target, event)
                effects += woken
            if td.lane in state.subjects:
                state, settled = settle(state, td.lane, event)
                effects += settled
            sc.state = state
            break
        if not found:
            break
    return state, effects, sc


def schedule(state: State, event: Event) -> Result:
    sc = hosts.Scan(state)
    state, _ = sync_waits(state, sc)
    sc.state = state
    state, effects, sc = handoff_blocked_teardowns(state, event, sc)
    for task in queued(state, sc):
        busy, cap = running(state, task)
        if capped(task.role) and len(busy) >= cap:
            want = until(*busy) if busy else OWNER
            if task.wait != want:
                state = state.put(replace(task, wait=want))
            continue
        own = task.id == f"task-{event.seq}"
        h = "local" if task.role == JOB and task.needs.get("host") == "local" else None
        run, effect = start(event, task.role, task.id, task.lane, None if own else f"run-{event.seq}-{task.id}", host=h)
        state, effects = state.put(run, replace(task, wait=until(run.id))), [*effects, effect]
    return state, effects


def complete_task(
    state: State, event: Event, task: Task, outcome: str, *, why: str | None = None, wake: bool | None = None
) -> Result:
    closed = replace(task, wait=None, outcome=outcome, **({"why": why} if why is not None else {}))
    state, newly_blocked = sync_waits(state.put(closed))
    has_down = outcome == "ok" and any(
        t.lane == task.lane
        and (task.id in deps(t) or any((ht := hosts.handoff_target(state, d)) and ht.id == task.id for d in deps(t)))
        for t in state.live(Task)
    )
    yield_for = state.subjects.get(task.needs.get("for") or "")
    if (caller := state.subjects.get(task.needs.get("follow") or "")) and caller.open:
        return state, []
    effects: list[Effect] = []
    for bt in newly_blocked:
        if bt.lane != task.lane and bt.lane in state.subjects and not lane_stopped(state, bt.lane):
            state, woken = settle(deliver(state, bt.lane, event, bt.ask), bt.lane, event)
            effects += woken
    if not (isinstance(yield_for, Task) and yield_for.open and outcome == "ok"):
        state = deliver(state, task.lane, event, task.ask, wake=(not has_down) if wake is None else wake)
    state, more = settle(state, task.lane, event)
    return state, [*effects, *more]


def unheard(state: State, ask: Ask, heard: Collection[str]) -> bool:
    return owner_ask(state, ask) and ask.source != ask.id and ask.open and ask.id not in heard


def retried(state: State, event: Event, run: Run) -> State:
    """A turn that fails, or leaves an owner's message unheard, runs once more with it; the next miss is tallied."""
    turns = [r for r in state.of(Run) if r.role == "owner" and r.lane == run.lane and r.finished is not None]
    turns = sorted(turns, key=lambda r: r.finished)[::-1]
    busy, (kids, heard), active = bool(state[run.lane].pending), live_by(state), {}
    for aid, own in kids.items():
        active[aid] = state[aid].wait.deadline is not None or any(not isinstance(s, Ask) or active[s.id] for s in own)
    for id in run.asks or {None}:
        lost = isinstance(ask := state.subjects.get(id), Ask) and unheard(state, ask, heard) and not active[ask.id]
        if run.outcome == "ok" and not lost:
            continue
        missed = [(id in r.asks if id else not r.asks) and (lost or r.outcome != "ok") for r in turns]
        if not (missed + [False]).index(False) % 2:
            state = state.defect("owner.unanswered" if run.outcome == "ok" else "turn.failed")
        elif busy:
            state = state.put(replace(lane := state[run.lane], asks=lane.asks | {id} - {None}))
        else:
            state = deliver(state, run.lane, event, id)
    return state


def ended(state: State, event: Event, run: Run, outcome: str, reason: str | None = None) -> Result:
    data = event.data
    run = replace(run, wait=None, outcome=outcome, tokens=data.get("tokens", {}), dollars=data.get("dollars", 0.0))
    text = data.get("result") if data.get("result") is not None else reason
    run = replace(run, model=data.get("model", run.model), session=data.get("session"), result=text)
    state = state.put(replace(run, finished=event.at, context=data.get("context", run.context)))
    match run.role:
        case "side":
            ask = state[run.about]
            if lane_stopped(state, run.lane):
                return (state.put(replace(ask, front=None)) if ask.front == run.id else state), []
            done = {p.id for p in state.live(Post) if p.about == ask.id and p.done}
            if ask.open and not done:
                return reopen(state, event, ask)
            state = state.put(replace(ask, front=None, wait=until(*done))) if ask.open else state
            return deliver(state, run.lane, event, wake=False), []
        case "owner":
            state = state.put(replace(state[run.lane], run=None))
            if lane_stopped(state, run.lane):
                return state, []
            for s in (s for s in run.inbox[run.read :] if s in run.wakes or f"ask-{s}" not in state.subjects):
                state = deliver(state, run.lane, replace(event, seq=s), wake=s in run.wakes)
            return settle(retried(state, event, run), run.lane, event)
        case _:
            task, effects, kept = state[run.about], [], False
            if task.open and not run_fenced(state, run):
                if task.needs.get("yielded_run") == run.id:
                    clean = {k: v for k, v in task.needs.items() if k != "yielded_run"}
                    state, blocked = sync_waits(state.put(replace(task, wait=OWNER, needs=clean)))
                    if blocked:
                        state = deliver(state, task.lane, event, task.ask)
                        state, effects = settle(state, task.lane, event)
                else:
                    tried = [r.outcome for r in state.of(Run) if r.about == task.id and not run_fenced(state, r)].count(
                        outcome
                    )
                    lost = outcome == "lost"
                    kept = lost and host(run) == "remote"
                    state = state.defect(f"host.lost:{host(run)}") if lost else state
                    if tried == 1 and (outcome == "unstarted" or lost):
                        state = state.put(replace(task, wait=OWNER))
                    else:
                        state, effects = finish_task_run(state, event, task, run, outcome, text, data)
            state, more = schedule(state, event)
            lid = lane_of_run(state, run)
            ls = lane_stopped(state, lid)
            if ls and outcome == "lost" and host(run) == "local" and "stop did not finish" in (text or ""):
                note = f"Local run {run.id} in stopped {lid} did not confirm stop; verify pid={run.pid}."
                state, told = notify_cleanup(state, event, lid, state[lid].cleanup_owner, note)
                effects += told
            keep_ws = kept and not ls
            if run.stream is None or not holds(run) or keep_ws:
                if keep_ws or (run.stream is None and holds(run) and (run.workspace or run.host)):
                    state = state.put(replace(state[run.id], released=False))
                return state, [*effects, *more]
            state, released = release(state, event, run.id, run.stream)
            return state, [*effects, *more, *released]


@on("owner.said")
def said(state: State, event: Event) -> Result:
    if any(ask.source == event.subject for ask in state.of(Ask)):
        return state, []
    lease = Wait(deadline=event.at + JUDGE_LEASE)
    ask = Ask(id=f"ask-{event.seq}", wait=lease, words=event.data["text"], source=event.subject)
    eff = Effect("judge", {"question": "route", "about": ask.id, "channel": event.data.get("channel")})
    return state.put(ask), [eff]


@on("judge.answered")
def answered(state: State, event: Event) -> Result:
    handler = HANDLERS.get(f"judge:{event.data['question']}")
    return handler(state, event) if handler else (advise(state, event), [])


@on("judge:route")
def routed(state: State, event: Event) -> Result:
    ask = state[event.subject]
    return route(state, event, ask, event.data["lane"]) if ask.open and ask.lane is None else (state, [])


@on("deadline.fired")
def fired(state: State, event: Event) -> Result:
    subject = state[event.subject]
    if not subject.open or subject.wait.deadline != event.data["deadline"]:
        return state, []
    match subject:
        case Ask():
            card = state.subjects.get(subject.about or "")
            return route(state, event, subject, card.lane if isinstance(card, Decision) else MAIN)
        case Run(stream=None):
            if task_stopped(state, subject):
                out = stopped_outcome(state, subject)
                return ended(state, event, subject, out.get("outcome", "stopped"), out.get("result", "stopped"))
            return ended(state, event, subject, "lost", "lost: run never started")
        case Run():
            stopped = task_stopped(state, subject)
            if subject.lapses >= HEARTBEAT_LIMIT:
                why = "lost: stop did not finish" if stopped else f"lost: no heartbeat ({HEARTBEAT_LIMIT - 1} checks)"
                return ended(state, event, subject, "lost", why)
            lapsed = replace(subject, lapses=subject.lapses + 1, wait=Wait(deadline=event.at + CHECK_LEASE))
            act = "run.stop" if stopped or subject.lapses >= HEARTBEAT_LIMIT - 1 else "run.check"
            return state.put(lapsed), [Effect(act, {"run": subject.id})]
        case Post() if subject.draft or subject.tries < PUBLISH_TRIES:
            return publish(state, event, replace(subject, draft=False, tries=subject.tries + 1))
        case Post():
            state, about = state.put(replace(subject, wait=None)).defect("post.lost"), state[subject.about]
            if subject.folded or subject.gone or (subject.ref and not about.open):
                return state, []
            return returned(state, event, subject, [f"it could not be delivered after {subject.tries} tries"])
        case model.Release():
            over, rid = subject.tries + 1 >= RELEASE_TRIES, subject.id.removeprefix("release-")
            state = state.defect("host.unreleased") if over else state
            state, more = release(state, event, rid, subject.stream, subject.tries + 1)
            if (
                over
                and isinstance(r := state.subjects.get(rid), Run)
                and lane_stopped(state, lid := lane_of_run(state, r))
            ):
                note = f"{subject.id} for {lid} failed {subject.tries + 1}x ({r.host}, {r.workspace})"
                state, told = notify_cleanup(state, event, lid, state[lid].cleanup_owner, note)
                more += told
            return state, more
        case model.Undo():
            cards = [p for p in decision_cards(state.subjects, state[subject.decision]) if p.ref and not p.draft]
            return sync_posts(state.put(replace(subject, wait=None)), event, cards)
        case Task() if lane_stopped(state, subject.lane):
            return state.put(replace(subject, wait=None, outcome="stopped", why=state[subject.lane].stopped)), []
        case Task() if not state[subject.ask].open:
            return state.put(replace(subject, wait=None, outcome="due")), []
        case Task():
            state = deliver(state.put(replace(subject, wait=None, outcome="due")), subject.lane, event, subject.ask)
            return settle(state, subject.lane, event)
        case _ if wake := next((WAKE[t] for t in type(subject).__mro__ if t in WAKE), None):
            return wake(state, event, subject)
    raise model.Stall(subject.id)


def follow(run: Run, offset: int) -> Effect:
    return Effect("run.follow", {"run": run.id, "stream": run.stream, "offset": offset})


@on("run.started")
def started(state: State, event: Event) -> Result:
    run, data = state[event.subject], event.data
    if not run.open and (run.stream is not None or data.get("stream") is None):
        return state, []
    lid = lane_of_run(state, run)
    ls = lane_stopped(state, lid)
    fresh, stopped = run.stream is None and data.get("stream") is not None, not run.open or task_stopped(state, run)
    ws = ["workspace"] * (run.open or ls)
    kept = {k: data[k] for k in ("host", "attach", "model", "stream", *ws) if k in data}
    lease = Wait(deadline=event.at + (CHECK_LEASE if stopped else RUN_LEASE)) if run.open or ls else None
    state, rel = (state, []) if run.open or ls or not holds(run) else release(state, event, run.id, data["stream"])
    lapses, fin = (max(run.lapses, 1), None if not run.open else run.finished) if ls else (run.lapses, run.finished)
    run = replace(
        run,
        **kept,
        pid=data.get("pid"),
        wait=lease,
        lapses=lapses,
        finished=fin,
        read=max(run.read, data.get("read", 0)),
    )
    stop = [Effect("run.stop", {"run": run.id}), *([] if ls or host(run) == CURSOR else rel)]
    state = state.put(run)
    if ls and (own := surviving_owner(state, lid, state[lid].cleanup_owner)):
        note = f"Late launch {run.id} in stopped {lid} (host={run.host}, workspace={run.workspace}); stopping."
        state, told = notify_cleanup(state, event, lid, own, note)
        stop += told
    return state, stop if stopped else [follow(run, 0)] if fresh else []


@on("daemon.started")
def daemon_started(state: State, event: Event) -> Result:
    live, d = [r for r in state.live(Run) if r.held is None and not task_stopped(state, r)], event.data
    filled, seen, has_seen = d.get("answered_at", {}), set(d.get("following", ())), "following" in d
    stopping = set(d.get("stopping", ()))
    updates: list[Subject] = [replace(r, lapses=0, wait=Wait(deadline=event.at + RUN_LEASE)) for r in live]
    updates += [replace(state[id], answered_at=at) for id, at in filled.items()]
    effects = [Effect("run.check", {"run": r.id}) for r in live if r.stream is not None]
    effects += [follow(r, 0) for r in live if r.stream is not None and has_seen and r.id not in seen]
    effects += [
        Effect("run.stop", {"run": r.id})
        for r in state.live(Run)
        if r.held is None and r.stream is not None and task_stopped(state, r) and r.id not in stopping
    ]
    stale = [x for x in state.of(Decision) if not x.open and x.answer is not None and x.closed is None]
    stale = [x for x in stale if f"undo-{x.id}" not in state.subjects]
    cards: dict[str, list[Post]] = defaultdict(list)
    for p in state.of(Post) if stale else ():
        if p.ref and not (p.draft or p.gone or p.folded):
            cards[p.about].append(p)
    for dec in stale:
        landed = (ch := getattr(dec, "change", None)) is not None and not state[ch].open
        answered = filled.get(dec.id, dec.answered_at)
        deadline = answered + UNDO_WINDOW if not landed and answered is not None else None
        wait = Wait(deadline=deadline) if deadline is not None and deadline > event.at else None
        updates.append(model.Undo(id=f"undo-{dec.id}", wait=wait, decision=dec.id))
        for p in () if wait or landed else cards[dec.id]:
            updates.append(replace(p, wait=Wait(deadline=event.at + PUBLISH_LEASE)))
            effects.append(Effect("publish", {"post": p.id}))
    return (state.put(*updates) if updates else state), effects


@on("run.alive")
def alive(state: State, event: Event) -> Result:
    if not (run := state[event.subject]).open or task_stopped(state, run):
        return state, []
    data, lease, step = event.data, Wait(deadline=event.at + RUN_LEASE), event.data.get("progress") or run.progress
    stepped = event.at if step != run.progress else run.stepped
    run = replace(run, wait=lease, progress=step, stepped=stepped, pid=data.get("pid", run.pid))
    run = replace(run, lapses=0, context=data.get("context", run.context))
    effects = [follow(run, data["offset"])] if "offset" in data else []
    hours = getattr(state.subjects.get("budget"), "long_run_hours", None)
    over = hours and hours > 0 and not run.warned and run.started is not None
    if over and event.at - run.started >= float(hours) * 3600:
        lane = state.subjects.get(run.lane or "")
        target = lane.parent if isinstance(lane, Lane) and run.role == "owner" else run.lane
        warned = state.put(replace(run, warned=True))
        if target and target in state.subjects:
            ask = owning(state, run.about)
            state, woken = settle(deliver(warned, target, event, ask.id if ask else None), target, event)
            return state, [*effects, *woken]
        return warned.defect("run.long"), effects
    return state.put(run), effects


HANDLERS["box.ran"] = lambda s, e: (s.defect("box.failed") if e.data["exit"] is None else s, [])
HANDLERS["run.ended"] = lambda s, e: ended(s, e, r, e.data["outcome"]) if (r := s[e.subject]).open else (s, [])


def label(state: State, doc: Mapping[str, Any]) -> str:
    if (drawn := Doc.of(doc)).title:
        return drawn.title
    change = next(b.change for b in drawn.blocks if isinstance(b, Change))
    return prcard.card(asdict(state[change]), "", None)["title"]


def decide_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if why := stopped_msg(subjects, subject):
        return why
    if (old_id := data.get("replaces")) is None:
        return None
    if type(old := subjects.get(old_id)) is not Decision:
        return f"{old_id} is not a {'replaceable ' if isinstance(old, Decision) else ''}decision"
    if not old.open or old.answer is not None:
        return f"{old_id} is already {'answered' if old.answer is not None else 'closed'}"
    if old.ask is not None:
        opened = isinstance(ask := subjects.get(old.ask), Ask) and ask.source == old.ask
        ok = subject == old.ask or (opened and old.ask == f"ask-{old_id.removeprefix('dec-')}" and subject == old.lane)
        return None if ok else f"{old_id} belongs to {old.ask}, not {subject}"
    target = subjects.get(subject)
    lane = target.id if isinstance(target, Lane) else target.lane if isinstance(target, Ask | model.Record) else None
    return None if lane == old.lane else f"{old_id} belongs to {old.lane}, not {subject}"


RULES["decide"] = decide_rule


@on("decide")
def decide(state: State, event: Event) -> Result:
    target, doc = state[event.subject], event.data["doc"]
    match target:
        case Ask(id=ask_id, lane=str(lane)):
            pass
        case Lane(id=lane):
            ask_id = f"ask-{event.seq}" if event.data.get("opens") and "replaces" not in event.data else None
            ask = [Ask(id=ask_id, wait=OWNER, words=label(state, doc), source=ask_id, lane=lane)] if ask_id else []
            state = state.put(*ask)
        case model.Record(id=rec_id, lane=str(lane)) if lane in state.subjects:
            ask_id, doc = None, doc if doc.get("about") else {**doc, "about": rec_id}
        case _:
            raise ValueError(f"{event.subject} cannot own a decision")
    if (old_id := event.data.get("replaces")) is not None:
        return replace_card(state, event, state[old_id], doc)
    decision = Decision(id=f"dec-{event.seq}", wait=OWNER, ask=ask_id, lane=lane, doc=doc)
    state = state.put(decision)
    card = addressed(state, event, f"post-{event.seq}", decision.id, doc, apart=bool(event.data.get("apart")))
    state, effects = publish(state, event, card)
    return state, [*effects, Effect("judge", {"question": "advice", "about": card.id})]


@on("decision.answered")
@on("decision.undone")
def decided(state: State, event: Event) -> Result:
    decision, undo = state[event.subject], event.kind == "decision.undone"
    if undo and lane_stopped(state, decision.lane):
        return state, []
    if (decision.open or decision.answer is None or decision.closed is not None) if undo else not decision.open:
        return state, []
    wait, answer, at = (OWNER, None, None) if undo else (None, event.data["answer"], event.at)
    updated = replace(decision, wait=wait, answer=answer, answered_at=at, picked=())
    state, drawn = redraw(put_decision(state, event, updated), event, decision.id)
    if undo:
        state, woken = fence_dependents(state, event, (decision.id,), reopen=True)
    else:
        state, _ = sync_waits(state)
        state, woken = schedule(state, event)
    options = [o for b in decision.doc.get("blocks", ()) for o in b.get("options", ())]
    picked = [o for o in options if o["label"] == answer]
    asks = [Effect("judge", {"question": "picks", "about": decision.id})] if options and not undo and not picked else []
    quiet = any(o.get("quiet") for o in picked)
    state = deliver(state, decision.lane, event, decision.ask, wake=not quiet, live=True)
    if quiet and isinstance(ask := state.subjects.get(decision.ask or ""), Ask) and not waiting(state, ask):
        state = state.put(replace(ask, wait=None)) if ask.open else state
    state, effects = settle(state, decision.lane, event)
    return state, [*drawn, *woken, *effects, *asks]


@on("judge:picks")
def picks(state: State, event: Event) -> Result:
    decision = state[event.subject]
    if decision.open or decision.answer != event.data["answer"]:
        return state, []
    picked = tuple(p) if isinstance(p := event.data["picked"], list) else (p,) * bool(p)
    updated = state.put(replace(decision, picked=picked))
    return redraw(updated, event, decision.id) if picked != decision.picked else (updated, [])


def has_cycle(
    subjects: Mapping[str, Subject],
    node: str,
    start_deps: Collection[str],
    extra: Mapping[str, Collection[str]] | None = None,
) -> bool:
    def adj(u: str) -> Collection[str]:
        if extra and u in extra:
            return extra[u]
        return deps(n) if isinstance(n := subjects.get(u), Task) else ()

    return node in reachable(start_deps, adj)


def valid_deps(
    subjects: Mapping[str, Subject], lane: str | Collection[str] | None, after: Any, self_id: str | None = None
) -> str | None:
    if not isinstance(after, list | tuple) or not all(isinstance(d, str) and d for d in after):
        return "--after expects task or decision ids"
    ids = tuple(dict.fromkeys(after))
    lanes = {lane} if isinstance(lane, str) else set(lane or ())
    for d in ids:
        if not isinstance(t := subjects.get(d), Task | Decision):
            return f"{'unknown ' if t is None else ''}dependency {d} is not a task or decision"
        if lanes and t.lane not in lanes:
            return f"dependency {d} is outside {lane if isinstance(lane, str) else ', '.join(sorted(lanes))}"
        if isinstance(t, Task) and (
            t.role == "parent" or (t.open and t.wait.deadline is not None) or t.outcome == "due"
        ):
            return f"dependency {d} is not schedulable work"
        if isinstance(t, Task) and t.needs.get("dropped"):
            return f"dependency {d} was dropped"
        if isinstance(t, Task) and t.needs.get("node") in ("work", "check"):
            work = t if t.needs.get("node") == "work" else subjects.get(t.needs.get("work") or "")
            if isinstance(work, Task) and (kids := work.needs.get("children")) and kids[-1] != t.id:
                return f"dependency {d} is gated by {kids[-1]}; depend on {kids[-1]}"
        if isinstance(t, Decision) and not t.open and (t.answer is None or t.closed is not None):
            return f"dependency {d} is already closed without an answer"
    return f"cyclic dependency involving {self_id}" if self_id and has_cycle(subjects, self_id, ids) else None


def task_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if why := stopped_msg(subjects, subject):
        return why
    ask = subjects.get(subject)
    needs = data.get("needs") if isinstance(data.get("needs"), Mapping) else {}
    raw_after = data.get("after") if "after" in data else needs.get("after")
    if "priority" in data or raw_after is not None:
        if "at" in data or data.get("role") == "parent":
            return "check-back and parent tasks cannot use --after or --priority"
        if "priority" in data and type(data["priority"]) is not int:
            return "priority must be an integer"
        if raw_after is not None and (
            why := valid_deps(subjects, ask.lane if isinstance(ask, Ask) else None, raw_after)
        ):
            return why
    if needs.get("yield") or needs.get("for"):
        if data.get("role") != JOB or "at" in data:
            return "--at and --yield cannot be combined" if "at" in data else "only a job can satisfy a worker yield"
        if not isinstance(ask, Ask) or not ask.lane:
            return f"{subject} is not an ask"
        rid, raw_for, yld = data.get("run"), needs.get("for"), bool(needs.get("yield"))
        run = subjects.get(rid) if isinstance(rid, str) else None
        ok_run = isinstance(run, Run) and run.open
        cid = run.about if yld and ok_run else raw_for if not yld and isinstance(raw_for, str) else ""
        caller = subjects.get(cid)
        if not (isinstance(caller, Task) and caller.open and caller.role not in (JOB, "parent")):
            return "--yield requires an open worker task run" if yld else f"{raw_for!r} is not an open worker task"
        if raw_for is not None and raw_for != caller.id:
            return f"--yield target {raw_for} does not match run's task {caller.id}"
        if not yld and rid and not (ok_run and run.about == caller.id):
            return f"run {rid} does not own {caller.id}"
        if caller.lane != ask.lane:
            return f"{caller.id} is outside {ask.lane}"
        if has_cycle(subjects, caller.id, raw_after or ()):
            return f"cyclic dependency: {caller.id} cannot yield to a job that depends on it"
    return None


def task_updated_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(t := subjects.get(subject), Task):
        return f"{subject} is not a task"
    if not t.open or t.role == "parent" or t.wait.deadline is not None:
        return f"{subject} is already closed" if not t.open else f"{subject} is not schedulable work"
    if "priority" not in data and "after" not in data:
        return "pass --priority, --after, or --clear-after"
    if "priority" in data and type(data["priority"]) is not int:
        return "priority must be an integer"
    if "after" in data:
        if t.needs.get("node") in ("work", "check", "review") and not (
            t.needs.get("handoff_of") or t.needs.get("cleanup_obligation")
        ):
            return f"cannot edit dependencies of drive node {subject} via schedule; use ccu drive revise"
        live = (r for r in subjects.values() if isinstance(r, Run) and r.open and r.held is None and r.role != "judge")
        if any(r.about == t.id for r in live):
            return f"cannot change dependencies of {subject} once a run exists"
        if (al := set(t.needs.get("always_after") or ())) and isinstance(data["after"], list | tuple):
            if drop := sorted(al - set(data["after"])):
                return f"cannot drop teardown dependency {', '.join(drop)} from {subject}"
        ho = subjects.get(t.needs.get("handoff_of") or "")
        lanes: str | set[str] = {t.lane, ho.lane} if isinstance(ho, Task) else t.lane
        return valid_deps(subjects, lanes, data["after"], t.id)
    return None


RULES["task"] = task_rule
RULES["task.updated"] = task_updated_rule


@on("task")
def task(state: State, event: Event) -> Result:
    ask, data = state[event.subject], event.data
    needs, id, caller = dict(data.get("needs") or {}), f"task-{event.seq}", None
    raw_after = tuple(dict.fromkeys([*(data.get("after") or ()), *(needs.pop("after", ()) or ())]))
    if needs.get("yield") or needs.get("for"):
        caller = state[state[data["run"]].about] if needs.get("yield") else state[needs["for"]]
        needs = {k: v for k, v in needs.items() if k != "yield"} | {"for": caller.id}
    fields = dict(ask=ask.id, lane=ask.lane, brief=data["brief"], needs=needs, group=data.get("group"))
    fields |= dict(
        rank=state[ask.lane].rank, role=data.get("role", "builder"), repo=data.get("repo"), effort=data.get("effort")
    )
    fields |= {k: data[k] for k in ("advances", "pick", "priority") if k in data} | (
        {"after": raw_after} if raw_after else {}
    )
    if fields["role"] == "parent":
        pa, n = ask.parent, fields["needs"]
        up, fyi, done = state[pa].lane if pa else state[ask.lane].parent, bool(n.get("fyi")), bool(n.get("done"))
        state = state.put(Task(id=id, wait=None if fyi else until(up), outcome="forwarded" if fyi else None, **fields))
        state = state.put(replace(state[ask.id], wait=None)) if done and ask.open else state
        return (state, []) if done and ask.open and pa else settle(deliver(state, up, event, pa), up, event)
    if "at" in data:
        asked = Effect("judge", {"question": "checkback_note", "about": id})
        return state.put(Task(id=id, wait=Wait(deadline=data["at"]), **fields)), [asked]
    state = state.put(Task(id=id, wait=OWNER, **fields))
    if caller is not None:
        rid = data.get("run") or next(
            (r.id for r in state.live(Run) if r.about == caller.id and r.role != "judge"), None
        )
        c_needs = dict(caller.needs) | ({"yielded_run": rid} if rid is not None else {})
        state = state.put(replace(caller, after=tuple(dict.fromkeys((*deps(caller), id))), needs=c_needs))
    state, effects = schedule(state, event)
    judged = state[ask.lane].context and fields["role"] != JOB
    return state, [*effects, *([Effect("judge", {"question": "advice", "about": id})] if judged else [])]


@on("task.updated")
def update_task(state: State, event: Event) -> Result:
    data = event.data
    fields = {k: data[k] for k in ("priority",) if k in data}
    fields |= {"after": tuple(dict.fromkeys(data["after"]))} if "after" in data else {}
    return schedule(state.put(replace(state[event.subject], **fields)), event)


@on("task.stopped")
def stop_task(state: State, event: Event) -> Result:
    if not (task := state[event.subject]).open:
        return state, []
    runs = [r for r in state.live(Run) if r.about == task.id and r.role != "judge"]
    lease = Wait(deadline=event.at + CHECK_LEASE)
    stopped = [replace(r, held=None, lapses=max(r.lapses, 1), wait=lease) for r in runs]
    out = "answered" if (parent_task := task.role == "parent") else "stopped"
    state = state.put(replace(task, wait=None, outcome=out, why=event.data["why"]), *stopped)
    state, ce = close_children(state, event, task, "stopped", event.data["why"])
    state, more = schedule(state, event)
    left = isinstance(ask := state.subjects.get(task.ask), Ask) and ask.open and not waiting(state, ask)
    if parent_task or (state[task.lane].run is None and left):
        state = deliver(state, task.lane, event, task.ask)
    state, effects = settle(state, task.lane, event)
    return state, [*effects, *ce, *more, *(Effect("run.stop", {"run": r.id}) for r in runs)]


@on("judge:checkback")
def checkback(state: State, event: Event) -> Result:
    if not event.data["redundant"]:
        return state, []
    return stop_task(state, replace(event, data={**event.data, "why": CHECKBACK_WHY}))


HANDLERS["judge:checkback_note"] = lambda s, e: (advise(s, e) if s[e.subject].open else s, [])


@on("tell")
def tell(state: State, event: Event) -> Result:
    lane = state[state[event.subject].lane]
    if event.data.get("operator") or "to" in event.data:
        told = {"about": event.subject, "lane": lane.id, "text": event.data["text"]}
        return state, [Effect("operator.tell", told | ({"to": event.data["to"]} if "to" in event.data else {}))]
    return deliver(state, lane.id, event, wake=False, live=True), []


def tell_refusal(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(subjects.get(subject), Run):
        return "ccu tell runs inside a ccu run"
    if (to := data.get("to")) is not None and not (isinstance(to, str) and CCI_LANE.fullmatch(to)):
        return f"--to names one cci lane, as LANE or LANE@DRIVE, not {to!r}"
    if to is not None and to.partition("@")[0].lower() in ("owner", "all", "owner-relay"):
        return f"{to} reaches the owner, who hears a lane only through ccu say, decide and page"
    return None


RULES["tell"] = tell_refusal
HANDLERS["inbox.read"] = lambda s, e: (s.put(replace(s[e.subject], read=e.data["read"])), [])


@on("lane.asked")
def asked(state: State, event: Event) -> Result:
    id, d = f"ask-{event.seq}", event.data
    src = state[d["from"]] if "from" in d else None
    words, brief, origin = (src.words, d["text"], src.origin or src.id) if src else (d["text"], None, None)
    extra = {k: d.get(k) for k in ("about", "parent")} | {"deliverable": d.get("deliverable", ""), "origin": origin}
    ask = Ask(id=id, wait=OWNER, words=words, brief=brief, source=id, **extra)
    return route(state.put(ask), event, ask, event.subject)


HANDLERS["ask.deliverable"] = lambda s, e: (s.put(replace(s[e.subject], deliverable=e.data["deliverable"])), [])
RULES["lane.asked"] = lambda s, sub, d: (
    stopped_msg(s, sub)
    or (None if "from" not in d or isinstance(s.get(d["from"]), Ask) else f"{d['from']} is not an ask")
)


@on("ruling")
def ruling(state: State, event: Event) -> Result:
    r = model.Ruling(id=f"ruling-{event.seq}", wait=None, words=event.data["words"], scope=event.subject, at=event.at)
    return state.put(replace(r, supersedes=event.data.get("supersedes"), source=event.data.get("source", ""))), []


PERMALINK = re.compile(r"/archives/([^/?]+)/p(\d+)(?:\?[^#]*\bthread_ts=(\d+)\.(\d+))?")


def permalink(ref: str | None, thread: bool = False) -> str | None:
    if not (found := PERMALINK.search(ref or "")):
        return ref if thread else None
    return f"{found[1]}/{found[3]}{found[4]}" if thread and found[3] else f"{found[1]}/{found[2]}"


def about(state: State, root: str) -> Subject | None:
    if ask := next((a for a in state.of(Ask) if permalink(a.source) == root), None):
        return ask
    posts = list(state.of(Post))
    post = next((p for p in posts if permalink(p.ref) == root), None) or next(
        (p for p in reversed(posts) if permalink(p.to) == root), None
    )
    return state[post.about] if post else None


def named(state: State, ref: str) -> str | None:
    """The id of the subject REF names: its id, the Slack link or message frame of the message that opened it or of
    its post, or the one id REF begins, as ask-64875 begins ask-64875.defect-64636.0."""
    if ref in state.subjects:
        return ref
    frame = ref.removeprefix("message:").replace(".", "") if ref.startswith("message:") else None
    if (key := permalink(ref) or frame) and (found := about(state, key)):
        return found.id
    longer = [id for id in state.subjects if id.startswith(f"{ref}.")]
    return longer[0] if len(longer) == 1 else None


def legacy_card(state: State, event: Event, id: str) -> State:
    parent_id, sep, dec_id = id.partition(".")
    parent, dec = state.subjects.get(parent_id), state.subjects.get(dec_id)
    if not (sep and isinstance(parent, Post) and isinstance(dec, Decision) and dec_id in Doc.of(parent.doc).refs):
        return state
    to = parent.to or parent.ref
    card = Post(id=id, wait=None, about=dec_id, channel=parent.channel, doc=dec.doc, at=parent.at, to=to)
    return state.put(card)


BEFORE.append(legacy_card)


@on("post.published")
def published(state: State, event: Event) -> Result:
    was = state[event.subject]
    post = replace(was, wait=None, ref=event.data["ref"], drawn=event.data.get("drawn"), returned=())
    state, effects = state.put(post), []
    for _ in event.data.get("undrawn", ()):
        state = state.defect("picture.failed")
    about, is_dec = state[post.about], isinstance(state[post.about], Decision)
    withdrawn, no_undo = is_dec and about.closed is not None, is_dec and undo_until(state, about.id) is None
    stale = no_undo and (post.drawn or "").endswith(":undo")
    if not was.ref:
        covered = [p for p in state.of(Post) if p.folded and p.cover == post.id and p.ref and not p.gone]
        state, effects = sync_posts(state, event, covered)
    if is_dec and is_card(post, about) and is_root(post) and not (post.folded or post.gone):
        live = [p for p in decision_cards(state.subjects, about) if p.id != post.id]
        if newer := [p for p in live if is_root(p) and p.ref and post_key(p) > post_key(post)]:
            state, more = fold_posts(state, event, [post], max(newer, key=post_key).id)
            return state, [*effects, *more]
        if dupes := [p for p in live if not is_root(p) or post_key(p) < post_key(post)]:
            state, more = fold_posts(state, event, dupes, post.id)
            effects += more
    if post.gone or stale or (not was.ref and (post.folded or withdrawn or (is_dec and about.answer is not None))):
        updated = replace(post, gone=False, folded=post.folded if withdrawn else True) if post.gone else post
        state, more = publish(state, event, updated)
        return state, [*effects, *more]
    if post.folded:
        return state, effects
    if (old := state.subjects.get(post.supersedes or "")) and not (old.gone or old.folded):
        state, more = tidy(state, event, (old.id,), {old.id: post.id})
        effects += more
    if post.done and isinstance(about, Ask) and about.open:
        state = state.put(replace(about, wait=None))
    if is_dec:
        parent_id, sep, dec_id = post.id.partition(".")
        parent = state.subjects.get(parent_id) if not was.ref and sep and dec_id == post.about else None
        if isinstance(parent, Post) and parent.ref and not parent.gone:
            state, more = publish(state, event, parent)
            effects += more
        return state, effects
    for id in dict.fromkeys(Doc.of(post.doc).refs):
        if not (isinstance(d := state.subjects.get(id), Decision) and d.open) or f"{post.id}.{id}" in state.subjects:
            continue
        if not any(is_root(p) and (p.ref or p.open or p.returned) for p in decision_cards(state.subjects, d)):
            card = Post(id=f"{post.id}.{id}", wait=OWNER, about=id, channel=post.channel, doc=d.doc, at=event.at)
            state, more = publish(state, event, card)
            effects += more
    return state, effects


@on("host.released")
def host_released(state: State, event: Event) -> Result:
    rid = event.subject.removeprefix("release-")
    if isinstance(r := state.subjects.get(rid), Run):
        state = state.put(replace(r, released=not bool(event.data.get("shared"))))
    return state.drop(event.subject), []


def valid_cleanup_owner(subjects: Mapping[str, Subject], lane_id: str, owner: Any) -> str | None:
    if owner is None:
        return None
    if not isinstance(owner, str) or not (who := owner.strip()):
        return "cleanup --owner must be a non-empty surviving owner outside the stopped lane"
    if who == lane_id or who.partition("@")[0] == lane_id:
        return f"{who} is inside stopped lane {lane_id} and cannot own cleanup"
    if (sub := subjects.get(who)) is not None:
        if isinstance(sub, Lane):
            return f"{who} is stopped and cannot own cleanup" if sub.stopped is not None else None
        if isinstance(sub, Run | Task | Ask):
            if sub.lane == lane_id or stopped_msg(subjects, sub.lane):
                return f"{who} is inside a stopped lane and cannot own cleanup"
            return None if sub.open else f"{who} is not active and cannot own cleanup"
        return f"{who} is not a surviving owner"
    if who.lower() in ("none", "all", "owner-relay") or not CCI_LANE.fullmatch(who):
        return f"{who!r} is not a valid surviving cleanup owner"
    return f"{who} is not a known surviving lane" if who.startswith("lane-") and "@" not in who else None


def surviving_owner(state: State, lane_id: str, owner: str | None) -> str | None:
    return owner if owner and valid_cleanup_owner(state.subjects, lane_id, owner) is None else None


def lane_stop_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(subjects.get(subject), Lane):
        return f"{subject} is not a lane"
    if subject in (MAIN, META):
        return f"cannot stop controlling lane {subject}"
    if not isinstance(why := data.get("why"), str) or not why.strip():
        return "stop-lane needs a non-empty why"
    return valid_cleanup_owner(subjects, subject, data.get("owner"))


RULES["lane.stopped"] = lane_stop_rule


def notify_cleanup(state: State, event: Event, lane_id: str, owner: str | None, text: str) -> Result:
    t = state.subjects.get(owner or "")
    lid = t.id if isinstance(t, Lane) else t.lane if isinstance(t, Run | Task | Ask) and t.open else None
    if lid and lid != lane_id and not lane_stopped(state, lid):
        return settle(deliver(state, lid, event, t.id if isinstance(t, Ask) else None), lid, event)
    extra = {"to": owner} if owner and owner != "operator" else {}
    return state, [Effect("operator.tell", {"about": lane_id, "lane": lane_id, "text": text, **extra})]


def lane_resources(state: State, lane_id: str, released_ids: Collection[str] = ()) -> dict[str, Any]:
    def res_key(r: Run) -> tuple[str, str] | None:
        hk = host(r)
        if hk in ("remote", "box") and (r.workspace or r.host):
            return "workspace", r.workspace or r.host or r.id
        if hk == "cursor" and (r.host or "").startswith("cursor:"):
            return "cursor", r.host.removeprefix("cursor:")
        if r.open and r.stream is None and r.held is None:
            return "pending_launch", r.id
        return ("local", r.id) if hk == "local" and (r.open or r.stream or r.pid) else None

    lane = state.subjects.get(lane_id)
    owner = surviving_owner(state, lane_id, lane.cleanup_owner) if isinstance(lane, Lane) else None
    rels = {rel.id.removeprefix("release-") for rel in state.live(model.Release)}
    groups: dict[tuple[str, str], list[Run]] = defaultdict(list)
    other_by: dict[tuple[str, str], list[Run]] = defaultdict(list)
    runs: list[Run] = []
    for r in sorted((r for r in state.of(Run) if r.role != "judge"), key=lambda r: seq(r.id)):
        same = lane_of_run(state, r) == lane_id
        if same:
            runs.append(r)
        if k := res_key(r):
            if same:
                groups[k].append(r)
            elif r.open and k[0] in ("workspace", "cursor"):
                other_by[k].append(r)

    done_states = ("local_stopped", "shared_elsewhere", "released_recorded", "unstarted", "released_unconfirmed")
    resources, unresolved = [], []
    for (kind, rid), grp in sorted(groups.items()):
        lh, last, others = [r.id for r in grp if r.open], grp[-1], other_by.get((kind, rid), [])
        rec_rel = last.released is True or (last.released is None and f"release-{last.id}" in released_ids)
        unconf = kind == "local" and last.outcome == "lost" and "stop did not finish" in (last.result or "")
        states = (
            (kind == "pending_launch", "launch_in_flight"),
            (bool(lh), "stopping"),
            (kind == "local", "stop_unconfirmed" if unconf else "local_stopped"),
            (any(r.id in rels for r in grp), "releasing"),
            (bool(others), "shared_elsewhere"),
            (rec_rel, "released_recorded"),
            (last.released is False or (last.outcome == "lost" and host(last) == "remote"), "retained"),
            (last.outcome == "unstarted", "unstarted"),
            (True, "released_unconfirmed" if last.released is None and last.outcome == "ok" else "stopped_unverified"),
        )
        st = next(name for ok, name in states if ok)
        absent, unres = st == "released_recorded", st not in done_states
        ol = lane_of_run(state, others[0]) if others and not lh else lane_id
        co = ol if others and not lh else (owner or ("daemon" if unres else None))
        own = {"lane": ol, "cleanup_owner": co, "held_by": [*lh, *(r.id for r in others)]}
        row = {"id": rid, "kind": kind, "host": "local" if kind == "local" else last.host, "runs": [r.id for r in grp]}
        resources.append(row | {"recorded_state": st, "verified_absent": absent, "ownership": own})
        if unres:
            unresolved.append(rid)

    lt, safe = [t for t in state.live(Task) if t.lane == lane_id], ("shared_elsewhere", "unstarted")
    rel_ok = not any(
        x["kind"] != "local" and not x["verified_absent"] and x["recorded_state"] not in safe for x in resources
    )
    conf = {
        "queued_work": not any(t.wait.deadline is None for t in lt),
        "checkbacks": not any(t.wait.deadline is not None for t in lt),
        "open_cards": not any(d.lane == lane_id for d in state.live(Decision)),
        "active_lane_runs": not any(r.open for r in runs),
        "harness_resources_released": rel_ok,
        "external_cloud_resources": False,
    }
    untracked = [r.id for r in runs if (r.open or r.stream) and r.role not in ("owner", "side", "judge")]
    unk = {
        "external_cloud_launches": "unknown",
        "reason": "External cloud launches outside ccu's harness are unverified; harness release is not teardown.",
        "untracked_execution_runs": untracked,
    }
    return {
        "resources": resources,
        "unresolved": sorted(unresolved),
        "confirmed_absence": conf,
        "unknown_coverage": unk,
    }


def assign_cleanup(state: State, event: Event, lane_id: str, why: str, owner: str | None) -> Result:
    unres = lane_resources(state, lane_id)["unresolved"]
    note = f"Cleanup for stopped {lane_id} ({why}): unresolved={unres}, external_cloud=unknown."
    effects: list[Effect] = []
    for old in [t for t in state.live(Task) if t.needs.get("cleanup_for") == lane_id and t.lane != owner]:
        why_re = f"reassigned to {owner or 'operator'}"
        state, more = fence_task(state, event, old, close="stopped", why=why_re)
        if isinstance(oa := state.subjects.get(f"ask-cleanup-{lane_id}.{old.lane}"), Ask) and oa.open:
            state = state.put(replace(oa, wait=None, stopped=why_re))
        state, sw = settle(state, old.lane, event)
        effects += [*more, *sw]
    if owner and isinstance(ln := state.subjects.get(owner), Lane) and ln.stopped is None:
        aid, tid = f"ask-cleanup-{lane_id}.{owner}", f"task-cleanup-{lane_id}.{owner}"
        ask = state.subjects.get(aid) or Ask(
            id=aid, wait=OWNER, words=f"Verify cleanup for {lane_id}", source=aid, lane=owner
        )
        ask = replace(ask, wait=OWNER, stopped=None) if not ask.open else ask
        needs = {"cleanup_for": lane_id, "unresolved": unres, "external_cloud": "unknown"}
        cur = state.subjects.get(tid)
        task = (
            replace(cur, brief=note, needs={**cur.needs, **needs})
            if isinstance(cur, Task) and cur.open
            else Task(id=tid, wait=OWNER, ask=aid, lane=owner, rank=ln.rank, role="operator", brief=note, needs=needs)
        )
        state, sched = schedule(state.put(ask, task), event)
        state, woken = settle(deliver(state, owner, event, aid), owner, event)
        return state, [*effects, *sched, *woken]
    msg = note if owner else f"Stopped {lane_id} ({why}): unresolved={unres}, external AWS unknown; pass --owner."
    state, told = notify_cleanup(state, event, lane_id, owner, msg)
    return state, [*effects, *told]


@on("lane.stopped")
def stop_lane(state: State, event: Event) -> Result:
    from . import changes

    lane_id, why = event.subject, event.data["why"].strip()
    owner = raw.strip() if isinstance(raw := event.data.get("owner"), str) and raw.strip() else None
    lane: Lane = state[lane_id]
    eff_owner = owner or surviving_owner(state, lane_id, lane.cleanup_owner)
    lane = replace(lane, stopped=why, stopped_at=lane.stopped_at or event.at, cleanup_owner=eff_owner)
    lane = replace(lane, pending=(), held=(), asks=frozenset())
    updates: list[Subject] = [lane]
    effects, undo_decs, lease = [], [], Wait(deadline=event.at + CHECK_LEASE)
    for s in state.subjects.values():
        if not s.open:
            continue
        match s:
            case Task(lane=ln) if ln == lane_id:
                updates.append(replace(s, wait=None, outcome="stopped", why=why))
            case Ask(lane=ln) if ln == lane_id:
                updates.append(replace(s, wait=None, front=None, stopped=why))
            case model.Undo(decision=did) if isinstance(d := state.subjects.get(did), Decision) and d.lane == lane_id:
                updates.append(replace(s, wait=None))
                undo_decs.append(did)
            case Run() if lane_of_run(state, s) == lane_id:
                if s.role == "judge" or (s.held is not None and s.stream is None):
                    updates.append(
                        replace(s, wait=None, held=None, outcome="stopped", result=f"stopped: {why}", finished=event.at)
                    )
                    if s.id == lane.run:
                        lane = updates[0] = replace(lane, run=None)
                else:
                    updates.append(replace(s, held=None, lapses=max(s.lapses, 1), wait=lease))
                    effects += [Effect("run.stop", {"run": s.id})] if s.stream is not None else []
            case _ if getattr(s, "lane", None) == lane_id and type(s).__name__ == "Change":
                effects.append(changes.read(s)) if s.queued else updates.append(replace(s, wait=None))
            case _ if getattr(s, "lane", None) == lane_id and type(s).__name__ in ("Curation", "Idle"):
                updates.append(replace(s, wait=None))
    state = state.put(*updates)
    for did in undo_decs:
        cards = [p for p in decision_cards(state.subjects, state[did]) if p.ref and not p.draft]
        state, more = sync_posts(state, event, cards)
        effects += more
    for d in [d for d in state.live(Decision) if d.lane == lane_id]:
        state, more = withdraw(state, event, d.id, f"lane stopped: {why}")
        effects += more
    state, clean_eff = assign_cleanup(state, event, lane_id, why, eff_owner)
    effects += clean_eff
    deps_ln = [
        ln for ln in state.of(Lane) if ln.id != lane_id and ln.stopped is not None and ln.cleanup_owner == lane_id
    ]
    for dep in deps_ln:
        nxt = surviving_owner(state, dep.id, owner)
        state = state.put(replace(dep, cleanup_owner=nxt))
        tail = f"reassigned to {nxt}." if nxt else "reassignment required."
        msg = f"Cleanup owner {lane_id} for stopped {dep.id} stopped; {tail}"
        effects.append(Effect("operator.tell", {"about": dep.id, "lane": dep.id, "text": msg}))
        state, re_eff = assign_cleanup(state, event, dep.id, dep.stopped, nxt)
        effects += re_eff
    state, more = schedule(state, event)
    return state, [*effects, *more]


HANDLERS |= dict.fromkeys(
    ("transport.heard", "reacted", "post.retracted", "person.said", "owner.reacted"), lambda s, e: (s, [])
)


@on("effect.failed")
def effect_failed(state: State, event: Event) -> Result:
    kind, refused = event.data["kind"], event.data.get("refused")
    state = state if kind == "host.release" else state.defect(f"effect.failed:{kind}")
    lid = event.data.get("lane") or (refused.get("lane") if isinstance(refused, Mapping) else None)
    lanes = () if kind != "canvas" else state.of(Lane) if lid is None else [state.subjects.get(lid)]
    stuck = [replace(ln, canvassing=False, canvas=None) for ln in lanes if isinstance(ln, Lane) and ln.canvassing]
    return (state.put(*stuck) if stuck else state), []


def lane_work(state: State) -> tuple[list[Lane], dict[str, set[str]], dict[str, set[str]], set[str], list[Any]]:
    lanes, decs, work, direct, devs = [], {}, {}, set(), []
    parents = {a.parent for a in state.live(Ask) if a.parent}
    for s in state.subjects.values():
        if s.wait is None:
            lanes += [s] if type(s) is Lane else []
        elif type(s) is Lane:
            lanes.append(s)
            direct.update((s.id,) if s.run else ())
        elif type(s) is model.Record and s.kind == "deviation":
            devs.append(s)
        elif not (type(s) is Run and s.role == "judge") and (
            isinstance(s, Ask | Task | Decision | Post | Run) or getattr(s, "ask", None) is not None
        ):
            if lid := lane_of(state, s.about) if type(s) is Post else getattr(s, "lane", None):
                work.setdefault(lid, set()).add(s.id)
                if isinstance(s, Decision):
                    decs.setdefault(lid, set()).add(s.id)
                if (type(s) is not Ask and not (type(s) is Task and s.role == "parent")) or (
                    type(s) is Ask and (s.wait.owner or s.front or s.wait.deadline is not None or s.id in parents)
                ):
                    direct.add(lid)
    return lanes, decs, work, direct, devs


def closed_child(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    already = {e.data["post"] for e in effects if e.kind == "publish"}
    for old in (a for a in before.live(Ask) if (cur := state.subjects.get(a.id)) and not cur.open):
        if old.parent and isinstance(p := state.subjects.get(old.parent), Ask) and p.lane and p.lane in state.subjects:
            state, more = settle(deliver(state, p.lane, event, p.id), p.lane, event)
            effects = [*effects, *more]
        for post in state.of(Post):
            if not post.ref or post.draft or post.gone or post.id in already:
                continue
            owner = owning(state, post.about) or owning(state, paged(state.subjects.get(post.about)) or "")
            if owner and owner.id == old.id and any(b.get("kind") == "status" for b in post.doc.get("blocks", ())):
                state, more = publish(state, event, post)
                effects, _ = [*effects, *more], already.add(post.id)
    if parents := [t for t in state.live(Task) if t.role == "parent"]:
        direct = lane_work(state)[3]
        for t in parents:
            if any(up not in direct for up in t.wait.until):
                state = state.put(replace(t, wait=None, outcome="stopped", why="parent lane idle without replying"))
                state, more = settle(deliver(state, t.lane, event, t.ask), t.lane, event)
                effects, _ = [*effects, *more], direct.add(t.lane)
    return state, effects


def sync_lanes(before: State, state: State) -> State:
    if before.subjects is state.subjects:
        return state
    lanes, decs, work, _, devs = lane_work(state)
    waits = {}
    for ln in lanes:
        if ln.run:
            waits[ln.id] = until(ln.run)
        elif d := decs.get(ln.id):
            waits[ln.id] = Wait(until=frozenset(work.get(ln.id, set()) | d), owner=True)
        else:
            waits[ln.id] = until(*wk) if (wk := work.get(ln.id)) else None
    moved: list[Subject] = [replace(ln, wait=waits[ln.id]) for ln in lanes if waits[ln.id] != ln.wait]
    moved += [replace(r, wait=None) for r in devs if waits.get(r.lane, True) is None and r.wait == until(r.lane)]
    return state.put(*moved) if moved else state


def undo_rule(s: Mapping[str, Subject], id: str, _: Mapping[str, Any]) -> str | None:
    if why := stopped_msg(s, id):
        return why
    d, u = s.get(id), s.get(f"undo-{id}")
    if not isinstance(d, Decision) or d.open or d.answer is None or d.closed is not None or (u and u.open):
        return None
    return UNDO_PASSED


RULES["decision.undone"] = undo_rule

AFTER.append(closed_child)
