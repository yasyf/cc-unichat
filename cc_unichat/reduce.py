from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import asdict, replace
from typing import Any

from . import hosts, model, prcard
from .doc import Change, Doc
from .hosts import CURSOR, JOB, META, blockers, capped, deps, holds, host, queued, run_fenced, running, seq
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


def surviving_fallback(state: State, lane_id: str) -> str:
    cur, seen = lane_id, set()
    while cur and cur not in seen:
        seen.add(cur)
        ln = state.subjects.get(cur)
        if not isinstance(ln, Lane):
            break
        if ln.stopped is None:
            return cur
        cur = ln.parent or ""
    return MAIN


def post_key(post: Post) -> tuple[int, int, float, str]:
    r = post.id.split("-", 1)[1] if "-" in post.id else ""
    h, t = r.split(".", 1)[0], r.rsplit(".", 1)[-1]
    n = h if h.isdigit() else t if "." in r and t.isdigit() else ""
    return (0, int(n), post.at, post.id) if n else (1, 0, post.at, post.id)


def answered_in_thread(state: State, ask: Ask) -> bool:
    get, src = state.subjects.get, permalink(ask.source, True) if ask.source.startswith((WEB, "https://")) else None
    seen = {p.id for p in told(state, ask)}
    for p in state.of(Post):
        if p.returned or p.gone or not (p.ref or p.open):
            continue
        x = get(p.about)
        mine = p.id in seen or (
            not isinstance(x, Ask | Post | Run) and owning(state, getattr(x, "about", "") or "") == ask
        )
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


def root_blocked(subjects: Mapping[str, Subject], post: Post, folding: Collection[str] = ()) -> bool:
    if not (is_root(post) and (k := thread_key(post))):
        return False
    live = [p for p in subjects.values() if isinstance(p, Post) and p.ref and not (p.gone or p.folded)]
    live = [p for p in live if p.channel == post.channel and p.id not in folding]
    if not (under := [q for q in live if not is_root(q) and thread_key(q) == k]):
        return False
    decs = {d.id for q in under if isinstance(d := subjects.get(q.about), Decision) and d.open}
    hidden = any(not any(p.about == id and is_root(p) and is_card(p, subjects[id]) for p in live) for id in decs)
    later = any(is_root(q) and q.about == post.about and post_key(q) > post_key(post) for q in live)
    return hidden or (any(q.about == post.about for q in under) and not later)


def place(state: State, about: str, to: str | None = None, apart: bool = False) -> str | None:
    sub, lane = (get := state.subjects.get)(about), lane_of(state, about)
    under = None if sub is None or isinstance(sub, Ask | Post | Run) else getattr(sub, "about", None)
    ask = owning(state, about) or (owning(state, under) if under else None)
    ch = state[lane].channel if lane and lane in state.subjects else model.dashboard(about)
    web, s = ch.startswith(WEB), ask.source if ask is not None else ""
    ok = s.startswith((WEB, "https://")) if web else s.startswith("https://") and f"/archives/{ch}/" in s
    if to or apart or (ok and ask is not None and not answered_in_thread(state, ask)):
        return to or (None if apart else s)
    if not web and not isinstance(sub, Decision) and not isinstance(get(under or ""), Decision):
        return None
    ok_p = (p for p in state.of(Post) if p.channel == ch and not (p.to or p.gone))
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


def live_cards(state: State, about: str) -> list[Post]:
    return [p for p in state.of(Post) if p.about == about and p.ref and not (p.draft or p.gone or p.folded)]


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
    effects, plan, cmap, ids = [], {}, covers or {}, list(dict.fromkeys(fold))
    for id in sorted(ids, key=lambda i: post_key(state[i]), reverse=True):
        p = state[id]
        if p.gone or (p.folded and valid_cover(state, p, p.cover)) or root_blocked(state.subjects, p, {*plan, id}):
            continue
        if live := valid_cover(state, p, follow_cover(state, id, cmap.get(id), plan)):
            plan[id] = live
    for id in (i for i in ids if i in plan):
        state, more = fold_posts(state, event, [state[id]], plan[id])
        effects += more
    return state, effects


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
    state: State, event: Event, task: Task, *, after: tuple[str, ...] | None = None, close: str | None = None
) -> Result:
    live = [r for r in state.live(Run) if r.about == task.id and r.role != "judge"]
    held, active = [r.id for r in live if r.held is not None], [r for r in live if r.held is None]
    stopped = [replace(r, lapses=max(r.lapses, 1), wait=Wait(deadline=event.at + CHECK_LEASE)) for r in active]
    needs = {k: v for k, v in task.needs.items() if k != "handoff" or close is not None} | {"fence_seq": event.seq}
    kw = (
        dict(wait=None, outcome=close, why=close)
        if close is not None
        else dict(wait=OWNER, outcome=None, why=None, after=task.after if after is None else after)
    )
    nt = replace(task, needs=needs, **kw)
    state = state.drop(*held).put(nt, *stopped) if held else state.put(nt, *stopped)
    return state, [Effect("run.stop", {"run": r.id}) for r in active]


def teardown_started(state: State, td: Task) -> bool:
    if not td.open:
        return True
    gen = td.needs.get("gen_seq", 0)
    return any(
        r.about == td.id
        and r.role != "judge"
        and r.held is None
        and seq(r.id) >= gen
        and (r.open or r.outcome != "unstarted")
        for r in state.of(Run)
    )


def fence_dependents(state: State, event: Event, roots: Collection[str], *, reopen: bool = True) -> Result:
    seen, frontier, reached, effects = set(roots), set(roots), [], []
    while frontier:
        nxt = [t for t in state.of(Task) if t.id not in seen and any(d in frontier for d in deps(t))]
        frontier = {t.id for t in nxt}
        seen |= frontier
        reached.extend(nxt)
    gens = hosts.generations(state)
    ordered = sorted(reached, key=lambda t: (gens[t.id], seq(t.id), t.id))
    started_tds = [
        (hosts.teardown_creators(td), hosts.ancestors(state, td.id))
        for td in state.of(Task)
        if reopen and hosts.teardown_creators(td) and teardown_started(state, td)
    ]
    invalidated: set[str] = set(roots)
    for t in ordered:
        cur = state[t.id]
        if not any(d in invalidated for d in deps(cur)):
            continue
        if reopen and started_tds:
            t_anc = hosts.ancestors(state, cur.id)
            if any(
                cur.id in td_anc and any(c in t_anc and c not in invalidated for c in cs) for cs, td_anc in started_tds
            ):
                if cur.open:
                    state, more = fence_task(state, event, cur, close="stopped")
                    state = state.put(replace(state[cur.id], why="resource already torn down"))
                    if cur.needs.get("node") == "work":
                        state, ce = close_item_nodes(
                            state, event, state[cur.id], "stopped", "resource already torn down"
                        )
                        more += ce
                    effects += more
                else:
                    stale = dict(cur.needs.get("stale_upstreams") or {}) | dict.fromkeys(roots, event.seq)
                    state = state.put(replace(cur, needs={**cur.needs, "stale_upstreams": stale}))
                continue
        creators = hosts.teardown_creators(cur)
        if cur.open or (reopen and (not creators or any(c in invalidated for c in creators))):
            invalidated.add(cur.id)
            state, more = fence_task(state, event, cur)
            if reopen and creators and any(c in invalidated for c in creators):
                state = state.put(replace(state[cur.id], needs={**state[cur.id].needs, "gen_seq": event.seq}))
            effects += more
        else:
            stale = dict(cur.needs.get("stale_upstreams") or {}) | dict.fromkeys(roots, event.seq)
            state = state.put(replace(cur, needs={**cur.needs, "stale_upstreams": stale}))
    return sync_waits(state)[0], effects


def item_nodes(state: State, work: Task, after_id: str | None = None) -> list[Task]:
    ids = [*(work.needs.get("checks") or ()), *([r] if (r := work.needs.get("review")) else ())]
    ids = ids[ids.index(after_id) + 1 :] if after_id in ids else ids
    return [t for i in ids if isinstance(t := state.subjects.get(i), Task)]


def close_item_nodes(
    state: State, event: Event, work: Task, outcome: str, why: str, *, after_id: str | None = None
) -> Result:
    effects: list[Effect] = []
    for node in [n for n in item_nodes(state, work, after_id) if n.open]:
        state, more = fence_task(state, event, node, close=outcome)
        state, effects = state.put(replace(state[node.id], why=why)), effects + more
    return state, effects


def rework_or_fail(
    state: State, event: Event, node: Task, reason: str, failures: list[dict[str, Any]], *, reworkable: bool
) -> Result:
    if not isinstance(work := state.subjects.get(node.needs.get("work") or ""), Task):
        return complete_task(state, event, node, "rejected", why=reason)
    reworks, cap, rnd = (
        int(work.needs.get("reworks", 0)),
        int(work.needs.get("max_rework", 2)),
        int(work.needs.get("round", 0)),
    )
    hist = [*(work.needs.get("history") or ()), {"round": rnd, "node": node.id, "failures": failures}]
    if reworkable and reworks < cap:
        wn = {**work.needs, "round": rnd + 1, "reworks": reworks + 1, "failures": failures, "history": hist}
        state, effects = state.put(replace(work, wait=OWNER, outcome=None, why=None, needs=wn)), []
        for child in [node, *item_nodes(state, work, node.id)]:
            state, more = fence_task(state, event, state[child.id])
            state, effects = (
                state.put(replace(state[child.id], needs={**state[child.id].needs, "round": rnd + 1})),
                effects + more,
            )
        for td in sorted(state.of(Task), key=lambda t: (seq(t.id), t.id)):
            if not td.open and work.id in hosts.teardown_creators(td):
                for nt in (td, *item_nodes(state, td)):
                    state, more = fence_task(state, event, state[nt.id])
                    effects += more
                state = state.put(replace(state[td.id], needs={**state[td.id].needs, "gen_seq": event.seq}))
        return sync_waits(state)[0], effects
    if not work.needs.get("block_successors", True):
        return complete_task(state, event, replace(node, needs={**node.needs, "advised": failures}), "ok")
    state, ce = close_item_nodes(state, event, work, "rejected", reason, after_id=node.id)
    state, more = complete_task(state, event, node, "rejected", why=reason, wake=True)
    return state, [*ce, *more]


def finish_task_run(
    state: State, event: Event, task: Task, run: Run, outcome: str, text: str | None, data: Mapping[str, Any]
) -> Result:
    node = task.needs.get("node")
    if outcome == "stopped":
        work = task if node == "work" else state.subjects.get(task.needs.get("work") or "")
        ce: list[Effect] = []
        if isinstance(work, Task):
            state, ce = close_item_nodes(
                state, event, work, "stopped", text or "stopped", after_id=None if node == "work" else task.id
            )
        state, more = complete_task(state, event, task, "stopped", why=text)
        return state, [*ce, *more]
    if node == "check":
        if outcome == "ok":
            return complete_task(state, event, task, "ok")
        cid = task.needs.get("check_id", task.id)
        fail = [{"id": cid, "kind": "check", "status": outcome, "detail": text or outcome}]
        return rework_or_fail(state, event, task, text or f"check {cid} {outcome}", fail, reworkable=True)
    if node == "review":
        if run.role != task.role or outcome != "ok":
            detail = text or f"reviewer {run.id} ended {outcome}"
            return rework_or_fail(
                state,
                event,
                task,
                detail,
                [{"id": "review", "kind": "review", "status": "error", "detail": detail}],
                reworkable=False,
            )
        from . import drive

        ok, reworkable, summary, fails = drive.evaluate_verdict(task, data, text)
        if ok:
            return complete_task(state, event, replace(task, needs={**task.needs, "verdict": summary}), "ok")
        return rework_or_fail(state, event, task, summary, fails, reworkable=reworkable)
    ce = []
    if node == "work" and outcome != "ok":
        state, ce = close_item_nodes(state, event, task, outcome, text or f"work {task.id} {outcome}")
    state, more = complete_task(state, event, task, outcome)
    return state, [*ce, *more]


def sync_waits(state: State) -> tuple[State, list[Task]]:
    updates: list[Subject] = []
    drop_held: list[str] = []
    newly_blocked: list[Task] = []
    for t in (t for t in state.live(Task) if deps(t) and t.wait.deadline is None and t.role != "parent"):
        live = [r for r in state.live(Run) if r.about == t.id and r.role != "judge" and not run_fenced(state, r)]
        waiting, failed = blockers(state, t)
        if waiting or failed:
            drop_held.extend(r.id for r in live if r.held is not None)
            al = set(t.needs.get("always_after") or ())
            al_wait = [d for d in waiting if d in al]
            want = until(*al_wait) if al_wait and failed else OWNER if failed else until(*waiting)
            if not any(r.held is None for r in live) and t.wait != want:
                updates.append(nt := replace(t, wait=want))
                if failed and not al_wait:
                    newly_blocked.append(nt)
        elif not live and any(not isinstance(s := state.subjects.get(i), Run) or not s.open for i in t.wait.until):
            updates.append(replace(t, wait=OWNER))
    if drop_held or updates:
        state = state.drop(*drop_held).put(*updates) if drop_held else state.put(*updates)
    return state, newly_blocked


def res_label(res: Any) -> str:
    return res.strip() if isinstance(res, str) else str(res.get("name") or res.get("kind") or "resource").strip()


def creator_work(state: State, tid: str) -> Task | None:
    if not isinstance(t := state.subjects.get(tid), Task):
        return None
    return w if isinstance(w := state.subjects.get(t.needs.get("work") or ""), Task) else t


def teardown_item_task(state: State, creator: Task, ref: str) -> Task | None:
    drv, head = creator.needs.get("drive"), creator.id.partition(".")[0]
    for cand in (ref, f"task-{drv}.{ref}" if drv is not None else "", f"{head}.{ref}" if "." in creator.id else ""):
        if cand and isinstance(t := state.subjects.get(cand), Task) and t.id != creator.id:
            return t
    return next(
        (
            t
            for t in sorted(state.of(Task), key=lambda x: (seq(x.id), x.id))
            if t.id != creator.id
            and t.lane == creator.lane
            and t.ask == creator.ask
            and t.needs.get("item") == ref
            and t.needs.get("node", "work") == "work"
        ),
        None,
    )


def teardown_target(state: State, creator: Task, raw: Any) -> tuple[str | None, Task | None, str | None]:
    if isinstance(raw, Mapping):
        ti = raw.get("item").strip() if isinstance(raw.get("item"), str) and raw.get("item").strip() else None
        ow = raw.get("owner").strip() if isinstance(raw.get("owner"), str) and raw.get("owner").strip() else None
        return ti, (teardown_item_task(state, creator, ti) if ti else None), ow
    if isinstance(raw, str) and (s := raw.strip()):
        if (td := teardown_item_task(state, creator, s)) is not None:
            return td.needs.get("item") or s, td, None
        return None, None, s
    return None, None, None


def creator_resources(
    state: State, creator: Task, td: Task | None = None, *, direct: bool = False
) -> tuple[list[str], list[str]]:
    resources, owners, ctd, item = [], [], creator.needs.get("teardown"), (td.needs.get("item") if td else None)
    for res in creator.needs.get("resources") or ():
        rtd = res["teardown"] if isinstance(res, Mapping) and "teardown" in res else ctd
        ti, target, ow = teardown_target(state, creator, rtd)
        if direct:
            if target is not None:
                continue
        elif td is not None:
            if (target is not None and target.id != td.id) or (target is None and item is not None and ti != item):
                continue
        if (lbl := res_label(res)) and lbl not in resources:
            resources.append(lbl)
        if ow and ow not in owners:
            owners.append(ow)
    return resources, owners


def teardown_meta(state: State, td: Task) -> tuple[list[str], list[str], list[str]]:
    seen: list[Task] = []
    for cid in hosts.teardown_creators(td):
        if (c := creator_work(state, cid)) is not None and c not in seen:
            seen.append(c)
    for t in sorted(state.of(Task), key=lambda x: (seq(x.id), x.id)):
        if t.lane == td.lane and t.needs.get("resources") and t not in seen and creator_resources(state, t, td)[0]:
            seen.append(t)
    creators, resources, owners = [], [], []
    for c in seen:
        rs, ows = creator_resources(state, c, td)
        if rs:
            creators.append(c.id)
            resources.extend(r for r in rs if r not in resources)
            owners.extend(o for o in ows if o not in owners)
    return (creators or [c.id for c in seen]), resources, owners


def task_runs(state: State, tid: str, since: int = 0) -> list[Run]:
    return sorted(
        (
            r
            for r in state.of(Run)
            if r.about == tid
            and r.role != "judge"
            and seq(r.id) >= since
            and not (r.held is not None and r.stream is None)
            and (r.open or r.outcome != "unstarted")
        ),
        key=lambda r: (seq(r.id), r.id),
    )


def run_ref(r: Run) -> dict[str, Any]:
    return {"task": r.about, "run": r.id, "outcome": r.outcome or "stopping"} | {
        k: v
        for k, v in (("host", r.host), ("stream", r.stream), ("workspace", r.workspace), ("pid", r.pid))
        if v is not None
    }


def creator_ran(state: State, task: Task, since: int = 0) -> bool:
    return (since == 0 and not task.open and task.outcome not in (None, "stopped", "superseded")) or bool(
        task_runs(state, task.id, since)
    )


def td_since(state: State, td: Task) -> int:
    if not (gen := int(td.needs.get("gen_seq") or 0)):
        return 0
    prior_ok = any(
        r.about == td.id and r.role != "judge" and r.outcome == "ok" and seq(r.id) < gen for r in state.of(Run)
    ) or any(
        (t.needs.get("cleanup_handoff") or t.needs.get("handoff_of")) == td.id
        and not t.open
        and t.outcome == "ok"
        and any(r.about == t.id and r.outcome == "ok" and seq(r.id) < gen for r in state.of(Run))
        for t in state.of(Task)
    )
    return gen if prior_ok else 0


def obligation_evidence(
    state: State, creators: Sequence[str], td: Task | None, ht: Task | None, since: int = 0
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    c_runs, ev, seen_runs = [], [], set()

    def add_run(kind: str, r: Run, *, creator: bool = False) -> None:
        if r.id in seen_runs:
            return
        ref = run_ref(r)
        seen_runs.add(r.id)
        if creator:
            c_runs.append(ref)
        ev.append({"kind": kind, **ref, **({"result": r.result} if r.result else {})})

    for cid in creators:
        for r in task_runs(state, cid, since):
            add_run("creator_run", r, creator=True)
        if isinstance(c := state.subjects.get(cid), Task):
            for node in item_nodes(state, c):
                for r in task_runs(state, node.id, since):
                    add_run(node.needs.get("node", "node"), r)
            ev.extend({"kind": "research", "task": cid, "ref": ref} for ref in c.needs.get("research") or ())
    for extra_t, kind in ((td, "teardown_run"), (ht, "handoff_run")):
        if extra_t is not None:
            for r in task_runs(state, extra_t.id, since if extra_t is td else 0):
                add_run(kind, r)
    if td is not None:
        ev.extend(row for row in hosts.dep_evidence(state, td) if not (row.get("run") and row["run"] in seen_runs))
    return c_runs, ev


def obligation_gates(
    state: State, td: Task | None, ht: Task | None, creators: Collection[str] = ()
) -> dict[str, dict[str, Any]]:
    gates: dict[str, dict[str, Any]] = (
        {str(k): {"status": str(v)} for k, v in blk.items()}
        if ht is not None and isinstance(blk := ht.needs.get("blocked_by"), Mapping)
        else {}
    )
    if td is not None:
        al, cset = set(td.needs.get("always_after") or ()), set(creators)
        for d in deps(td):
            if d in al or (not al and (w := creator_work(state, d)) is not None and w.id in cset):
                continue
            match state.subjects.get(d):
                case Decision() as dec if dec.open or dec.closed is not None or dec.answer is None:
                    gates[d] = {"kind": "decision", "status": "open" if dec.open else "withdrawn"}
                case Task() as dep if dep.open or dep.outcome != "ok":
                    gates[d] = {"kind": "task", "status": "open" if dep.open else (dep.outcome or "failed")}
                case None:
                    gates[d] = {"kind": "missing", "status": "missing"}
        if not td.open and td.outcome == "ok" and (gid := td.needs.get("gate")) and gid != td.id:
            if isinstance(gt := state.subjects.get(gid), Task) and (gt.open or gt.outcome != "ok"):
                gates[gid] = {"kind": "verification", "status": "open" if gt.open else (gt.outcome or "failed")}
    for gid, row in gates.items():
        match state.subjects.get(gid):
            case Decision() as dec:
                row.setdefault("kind", "decision")
                row |= {"reason": dec.closed} if dec.closed and "reason" not in row else {}
                if title := (dec.title or dec.doc.get("title")):
                    row.setdefault("title", title)
            case Task() as dep:
                row.setdefault("kind", "task")
                row |= {"reason": dep.why} if dep.why and "reason" not in row else {}
    return gates


def handoff_blocked_teardowns(state: State, event: Event) -> Result:
    effects: list[Effect] = []
    while True:
        found = False
        for td in sorted(state.live(Task), key=lambda t: (seq(t.id), t.id)):
            if td.wait.deadline is not None or td.role == "parent" or lane_stopped(state, td.lane):
                continue
            al = set(td.needs.get("always_after") or ())
            if not al or not hosts.teardown_creators(td):
                continue
            if any(r.about == td.id and r.role != "judge" and r.held is None for r in state.live(Run)):
                continue
            if not all(hosts.dep_state(state, d, always=True) == "ready" for d in al):
                continue
            if not (term := [d for d in deps(td) if d not in al and hosts.terminal_dep(state, d)]):
                continue
            found = True
            creators, resources, owners = teardown_meta(state, td)
            blk = hosts.blocked_by(state, td)
            term_blk = {d: blk.get(d, hosts.dep_state(state, d)) for d in term}
            why_blk = ", ".join(f"{d} ({st})" for d, st in term_blk.items())
            why = f"gated teardown blocked by {why_blk}; handed off"
            hid = f"{td.id}.handoff" if f"{td.id}.handoff" not in state.subjects else f"{td.id}.handoff.{event.seq}"
            target = next(
                (o for o in owners if isinstance(ln := state.subjects.get(o), Lane) and ln.stopped is None),
                td.lane,
            )
            ext = next((o for o in owners if o != target and surviving_owner(state, td.lane, o)), None)
            state, ce = close_item_nodes(state, event, td, "handed_off", why)
            held = [r.id for r in state.live(Run) if r.about == td.id and r.role != "judge" and r.held is not None]
            closed = replace(
                state[td.id], wait=None, outcome="handed_off", why=why, needs={**state[td.id].needs, "handoff": hid}
            )
            state = state.drop(*held).put(closed) if held else state.put(closed)
            res_txt = ", ".join(resources) or ", ".join(creators) or td.id
            brief = (
                f"Surviving cleanup handoff for {td.id} ({res_txt}): gated teardown did not run because "
                f"{why_blk}. Verify resource state and perform safe teardown without running unapproved gated actions."
            )
            c_runs, ev = obligation_evidence(state, creators, closed, None, td_since(state, closed))
            gates = obligation_gates(state, closed, None, creators)
            h_needs: dict[str, Any] = {
                "cleanup_handoff": td.id,
                "handoff_of": td.id,
                "source_lane": td.lane,
                "creators": creators,
                "creator_runs": c_runs,
                "evidence": ev,
                "blocked_by": term_blk,
                "gates": gates,
                "resources": resources,
            }
            if ext:
                h_needs["handoff_owner"] = ext
            if target == td.lane and "pool_limit" in td.needs:
                h_needs["pool_limit"] = td.needs["pool_limit"]
            if target == td.lane:
                aid = td.ask
            else:
                aid = f"ask-handoff-{td.id}.{target}"
                ask = state.subjects.get(aid) or Ask(
                    id=aid, wait=OWNER, words=f"Cleanup handoff for {td.id}", source=aid, lane=target
                )
                state = state.put(replace(ask, wait=OWNER, stopped=None) if not ask.open else ask)
            rank = state[target].rank if target in state.subjects else td.rank
            ht = Task(
                id=hid,
                wait=OWNER,
                ask=aid,
                lane=target,
                rank=rank,
                role="operator",
                brief=brief,
                needs=h_needs,
                priority=td.priority,
            )
            state = state.put(ht)
            extra = {"to": ext} if ext and ext != "operator" else {}
            effects += [*ce, Effect("operator.tell", {"about": td.id, "lane": target, "text": brief, **extra})]
            if target != td.lane and target in state.subjects:
                state, woken = settle(deliver(state, target, event, aid), target, event)
                effects += woken
            if td.lane in state.subjects:
                state, settled = settle(state, td.lane, event)
                effects += settled
        if not found:
            break
        state, _ = sync_waits(state)
    return state, effects


def schedule(state: State, event: Event) -> Result:
    state, _ = sync_waits(state)
    state, effects = handoff_blocked_teardowns(state, event)
    for task in queued(state):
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
    state, _ = sync_waits(state.put(closed))
    has_down = outcome == "ok" and any(task.id in deps(t) for t in state.live(Task))
    yield_for = state.subjects.get(task.needs.get("for") or "")
    quiet_yield = isinstance(yield_for, Task) and yield_for.open and outcome == "ok"
    if (caller := state.subjects.get(task.needs.get("follow") or "")) and caller.open:
        return state, []
    if not quiet_yield:
        state = deliver(state, task.lane, event, task.ask, wake=(not has_down) if wake is None else wake)
    return settle(state, task.lane, event)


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
            if (
                lane_stopped(state, lid)
                and outcome == "lost"
                and host(run) == "local"
                and "stop did not finish" in (text or "")
            ):
                note = f"Local run {run.id} in stopped {lid} did not confirm stop; verify pid={run.pid}."
                state, told = notify_cleanup(state, event, lid, state[lid].cleanup_owner, note)
                effects += told
            keep_ws = kept and not lane_stopped(state, lid)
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
            over = subject.tries + 1 >= RELEASE_TRIES
            state = state.defect("host.unreleased") if over else state
            rid = subject.id.removeprefix("release-")
            state, more = release(state, event, rid, subject.stream, subject.tries + 1)
            if (
                over
                and isinstance(r := state.subjects.get(rid), Run)
                and lane_stopped(state, lid := lane_of_run(state, r))
            ):
                note = f"{subject.id} for {lid} failed {subject.tries + 1}x ({r.host}, {r.workspace})"
                state, told = notify_cleanup(state, event, lid, state[lid].cleanup_owner, note)
                more = [*more, *told]
            return state, more
        case model.Undo():
            return sync_posts(state.put(replace(subject, wait=None)), event, live_cards(state, subject.decision))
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
    if lane_stopped(state, lid):
        kept = {k: data[k] for k in ("host", "workspace", "attach", "model", "stream") if k in data}
        lease = Wait(deadline=event.at + CHECK_LEASE)
        late = replace(
            run,
            **kept,
            pid=data.get("pid"),
            wait=lease,
            lapses=max(run.lapses, 1),
            finished=None if not run.open else run.finished,
            read=max(run.read, data.get("read", 0)),
        )
        state, effects = state.put(late), [Effect("run.stop", {"run": run.id})]
        if own := surviving_owner(state, lid, state[lid].cleanup_owner):
            note = f"Late launch {run.id} in stopped {lid} (host={late.host}, workspace={late.workspace}); stopping."
            state, told = notify_cleanup(state, event, lid, own, note)
            effects = [*effects, *told]
        return state, effects
    fresh, stopped = run.stream is None and data.get("stream") is not None, not run.open or task_stopped(state, run)
    kept = {k: data[k] for k in ("host", "attach", "model", "stream", *(["workspace"] * run.open)) if k in data}
    lease = Wait(deadline=event.at + (CHECK_LEASE if stopped else RUN_LEASE)) if run.open else None
    state, rel = (state, []) if run.open or not holds(run) else release(state, event, run.id, data["stream"])
    run = replace(run, **kept, pid=data.get("pid"), wait=lease, read=max(run.read, data.get("read", 0)))
    stop = [Effect("run.stop", {"run": run.id}), *([] if host(run) == CURSOR else rel)]
    return state.put(run), stop if stopped else [follow(run, 0)] if fresh else []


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
    target = subjects.get(subject)
    lane = target.id if isinstance(target, Lane) else target.lane if isinstance(target, Ask | model.Record) else None
    if lane and isinstance(ln := subjects.get(lane), Lane) and ln.stopped is not None:
        return f"{lane} is stopped: {ln.stopped}"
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


def valid_priority(value: Any) -> str | None:
    return None if type(value) is int else "priority must be an integer"


def has_cycle(
    subjects: Mapping[str, Subject], node: str, start_deps: Collection[str], extra: Mapping[str, Collection[str]] = {}
) -> bool:
    seen, stack = set(), list(start_deps)
    while stack:
        if (cur := stack.pop()) == node:
            return True
        if cur not in seen:
            seen.add(cur)
            stack.extend(extra[cur] if cur in extra else deps(n) if isinstance(n := subjects.get(cur), Task) else ())
    return False


def valid_deps(subjects: Mapping[str, Subject], lane: str | None, after: Any, self_id: str | None = None) -> str | None:
    if not isinstance(after, list | tuple) or not all(isinstance(d, str) and d for d in after):
        return "--after expects task or decision ids"
    ids = tuple(dict.fromkeys(after))
    for d in ids:
        if self_id and d == self_id:
            return f"cyclic dependency: {self_id} cannot depend on itself"
        if not isinstance(target := subjects.get(d), Task | Decision):
            return (
                f"unknown dependency {d}: not a task or decision"
                if target is None
                else f"dependency {d} is not a task or decision"
            )
        if lane and target.lane != lane:
            return f"dependency {d} is outside {lane}"
        if isinstance(target, Task) and (
            target.role == "parent" or (target.open and target.wait.deadline is not None) or target.outcome == "due"
        ):
            return f"dependency {d} is not schedulable work"
        if isinstance(target, Decision) and not target.open and (target.answer is None or target.closed is not None):
            return f"dependency {d} is already closed without an answer"
    if self_id and has_cycle(subjects, self_id, ids):
        return f"cyclic dependency involving {self_id}"
    return None


def yield_target(subjects: Mapping[str, Subject], run_id: str | None) -> Task | None:
    if not (isinstance(r := subjects.get(run_id or ""), Run) and r.open):
        return None
    t = subjects.get(r.about)
    return t if isinstance(t, Task) and t.open and t.role not in (JOB, "parent") else None


def task_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    ask = subjects.get(subject)
    if isinstance(ask, Ask) and isinstance(ln := subjects.get(ask.lane or ""), Lane) and ln.stopped is not None:
        return f"{ask.lane} is stopped: {ln.stopped}"
    needs = data.get("needs") if isinstance(data.get("needs"), Mapping) else {}
    raw_after = data.get("after") if "after" in data else needs.get("after")
    if "priority" in data or raw_after is not None:
        if "at" in data or data.get("role") == "parent":
            return "check-back and parent tasks cannot use --after or --priority"
        if "priority" in data and (why := valid_priority(data["priority"])):
            return why
        if raw_after is not None and (
            why := valid_deps(subjects, ask.lane if isinstance(ask, Ask) else None, raw_after)
        ):
            return why
    if needs.get("yield") or needs.get("for"):
        if data.get("role") != JOB or "at" in data:
            return "--at and --yield cannot be combined" if "at" in data else "only a job can satisfy a worker yield"
        if not isinstance(ask, Ask) or not ask.lane:
            return f"{subject} is not an ask"
        rid, raw_for = data.get("run"), needs.get("for")
        caller = (
            yield_target(subjects, rid)
            if needs.get("yield")
            else subjects.get(raw_for)
            if isinstance(raw_for, str)
            else None
        )
        if not (isinstance(caller, Task) and caller.open and caller.role not in (JOB, "parent")):
            return (
                "--yield requires an open worker task run"
                if needs.get("yield")
                else f"{raw_for!r} is not an open worker task"
            )
        if raw_for is not None and raw_for != caller.id:
            return f"--yield target {raw_for} does not match run's task {caller.id}"
        if (
            not needs.get("yield")
            and rid
            and not (isinstance(r := subjects.get(rid), Run) and r.open and r.about == caller.id)
        ):
            return f"run {rid} does not own {caller.id}"
        if caller.lane != ask.lane:
            return f"{caller.id} is outside {ask.lane}"
        if has_cycle(subjects, caller.id, ("__yield__",), {"__yield__": raw_after or ()}):
            return f"cyclic dependency: {caller.id} cannot yield to a job that depends on it"
    return None


def task_updated_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(target := subjects.get(subject), Task):
        return f"{subject} is not a task"
    if not target.open:
        return f"{subject} is already closed"
    if target.role == "parent" or target.wait.deadline is not None:
        return f"{subject} is not schedulable work"
    if "priority" not in data and "after" not in data:
        return "pass --priority, --after, or --clear-after"
    if "priority" in data and (why := valid_priority(data["priority"])):
        return why
    if "after" in data:
        if any(
            isinstance(r, Run) and r.open and r.held is None and r.about == target.id and r.role != "judge"
            for r in subjects.values()
        ):
            return f"cannot change dependencies of {subject} once a run exists"
        return valid_deps(subjects, target.lane, data["after"], target.id)
    return None


RULES["task"] = task_rule
RULES["task.updated"] = task_updated_rule


@on("task")
def task(state: State, event: Event) -> Result:
    ask, data = state[event.subject], event.data
    needs, id, caller = dict(data.get("needs") or {}), f"task-{event.seq}", None
    raw_after = tuple(dict.fromkeys([*(data.get("after") or ()), *(needs.pop("after", ()) or ())]))
    if needs.get("yield") or needs.get("for"):
        caller = yield_target(state.subjects, data.get("run")) if needs.get("yield") else state[needs["for"]]
        needs = {k: v for k, v in needs.items() if k != "yield"} | {"for": caller.id}
    fields = dict(ask=ask.id, lane=ask.lane, brief=data["brief"], needs=needs, group=data.get("group"))
    fields |= dict(rank=state[ask.lane].rank, role=data.get("role", "builder"), repo=data.get("repo"))
    fields |= dict(effort=data.get("effort")) | {k: data[k] for k in ("advances", "pick") if k in data}
    if raw_after:
        fields["after"] = raw_after
    if "priority" in data:
        fields["priority"] = data["priority"]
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
    task, data = state[event.subject], event.data
    fields: dict[str, Any] = {}
    if "priority" in data:
        fields["priority"] = data["priority"]
    if "after" in data:
        fields["after"] = tuple(dict.fromkeys(data["after"]))
    return schedule(state.put(replace(task, **fields)), event)


@on("task.stopped")
def stop_task(state: State, event: Event) -> Result:
    if not (task := state[event.subject]).open:
        return state, []
    runs = [r for r in state.live(Run) if r.about == task.id and r.role != "judge"]
    lease = Wait(deadline=event.at + CHECK_LEASE)
    stopped = [replace(r, held=None, lapses=max(r.lapses, 1), wait=lease) for r in runs]
    out = "answered" if (parent_task := task.role == "parent") else "stopped"
    state = state.put(replace(task, wait=None, outcome=out, why=event.data["why"]), *stopped)
    ce: list[Effect] = []
    if (node := task.needs.get("node")) in ("work", "check", "review"):
        work = task if node == "work" else state.subjects.get(task.needs.get("work") or "")
        if isinstance(work, Task):
            state, ce = close_item_nodes(
                state, event, work, "stopped", event.data["why"], after_id=None if node == "work" else task.id
            )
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
    f"{sub} is stopped: {ln.stopped}"
    if isinstance(ln := s.get(sub), Lane) and ln.stopped is not None
    else None
    if isinstance(s.get(d.get("from", "")), Ask) or "from" not in d
    else f"{d['from']} is not an ask"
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
        for covered in [p for p in state.of(Post) if p.folded and p.cover == post.id and p.ref and not p.gone]:
            state, more = publish(state, event, covered)
            effects += more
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
            if sub.lane == lane_id or (isinstance(ln := subjects.get(sub.lane or ""), Lane) and ln.stopped is not None):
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


def declared_obligations(state: State, lane_id: str) -> list[dict[str, Any]]:
    resolved_keys: set[str] = set()
    elsewhere_held: set[str] = set()
    claimed_here: set[str] = set()
    for t in state.of(Task):
        if cf := t.needs.get("cleanup_for"):
            keys = {
                o["handoff_of"]
                for o in (t.needs.get("declared_obligations") or ())
                if isinstance(o, Mapping) and o.get("handoff_of")
            }
            if cf == lane_id:
                claimed_here |= keys
            if ro := t.needs.get("resolved_obligations"):
                resolved_keys |= {k for k in ro if isinstance(k, str)}
            if not t.open and t.outcome == "ok":
                resolved_keys |= keys
            elif t.open and cf != lane_id and not lane_stopped(state, t.lane):
                elsewhere_held |= keys

    def td_resolved(td: Task) -> bool:
        gate = state.subjects.get(td.needs.get("gate") or td.id)
        return not td.open and td.outcome == "ok" and isinstance(gate, Task) and not gate.open and gate.outcome == "ok"

    def build_ob(
        key: str,
        src: str,
        resources: list[str],
        creators: list[str],
        owners: list[str],
        td: Task | None,
        ht: Task | None,
        since: int,
        *,
        from_handoff: bool = False,
    ) -> dict[str, Any]:
        c_runs, ev = obligation_evidence(state, creators, td, ht, since)
        gates = obligation_gates(state, td, ht, creators)
        ob: dict[str, Any] = {
            "handoff_of": key,
            "source_lane": src,
            "resources": resources,
            "creators": creators,
            "creator_runs": c_runs,
            "evidence": ev,
            "gates": gates,
            "blocked_by": {k: v["status"] for k, v in gates.items()},
        }
        if ht is not None:
            ob["handoff_task"] = ht.id
            if from_handoff:
                h_runs = [run_ref(r) for r in task_runs(state, ht.id)]
                ob |= {"handoff_state": "running" if h_runs else "pending"} | (
                    {"handoff_runs": h_runs} if h_runs else {}
                )
        elif td is not None:
            td_runs = [run_ref(r) for r in task_runs(state, td.id, since)]
            ob |= {"teardown_state": "running" if td_runs else "pending"} | (
                {"teardown_runs": td_runs} if td_runs else {}
            )
        return ob | ({"declared_owners": owners} if owners else {})

    by_key: dict[str, dict[str, Any]] = {}
    ordered = sorted(state.of(Task), key=lambda x: (seq(x.id), x.id))

    for ht in ordered:
        td_id = ht.needs.get("cleanup_handoff") or ht.needs.get("handoff_of")
        if ht.lane != lane_id or ht.outcome == "ok" or not td_id or td_id in resolved_keys or td_id in elsewhere_held:
            continue
        td = s if isinstance(s := state.subjects.get(td_id), Task) else None
        if td is not None and (td_resolved(td) or (td.needs.get("handoff") and td.needs.get("handoff") != ht.id)):
            continue
        since = td_since(state, td) if td is not None else 0
        creators, resources, owners = teardown_meta(state, td) if td is not None else ([], [], [])
        for cid in ht.needs.get("creators") or ():
            if (w := creator_work(state, cid)) is not None and w.id not in creators:
                creators.append(w.id)
        for r in ht.needs.get("resources") or ():
            if (lbl := res_label(r)) and lbl not in resources:
                resources.append(lbl)
        if td is None and not resources:
            for cid in creators:
                if isinstance(c := state.subjects.get(cid), Task):
                    rs, ows = creator_resources(state, c)
                    resources.extend(r for r in rs if r not in resources)
                    owners.extend(o for o in ows if o not in owners)
        src = td.lane if td is not None else (ht.needs.get("source_lane") or ht.lane)
        by_key[td_id] = build_ob(td_id, src, resources, creators, owners, td, ht, since, from_handoff=True)

    td_cands: dict[str, Task] = {}
    for t in ordered:
        if (
            t.lane != lane_id
            or t.needs.get("cleanup_handoff")
            or t.needs.get("handoff_of")
            or t.needs.get("cleanup_for")
        ):
            continue
        if t.needs.get("node", "work") == "work" and hosts.teardown_creators(t):
            td_cands[t.id] = t
        for res in t.needs.get("resources") or ():
            rtd = res["teardown"] if isinstance(res, Mapping) and "teardown" in res else t.needs.get("teardown")
            if (target := teardown_target(state, t, rtd)[1]) is not None and target.lane == lane_id:
                td_cands[target.id] = target

    for td_id, td in sorted(td_cands.items(), key=lambda kv: (seq(kv[0]), kv[0])):
        if td_id in by_key or td_id in resolved_keys or td_id in elsewhere_held or td_resolved(td):
            continue
        ht = s if isinstance(s := state.subjects.get(td.needs.get("handoff") or ""), Task) else None
        if ht is not None and (
            (not ht.open and ht.outcome == "ok")
            or (ht.open and not lane_stopped(state, ht.lane))
            or (ht.lane != lane_id and lane_stopped(state, ht.lane) and td_id not in claimed_here)
        ):
            continue
        since = td_since(state, td)
        all_creators, all_resources, all_owners = teardown_meta(state, td)
        active = [
            cid
            for cid in all_creators
            if isinstance(c := state.subjects.get(cid), Task) and creator_ran(state, c, since)
        ]
        if not active:
            continue
        resources, owners = [], []
        for cid in active:
            rs, ows = creator_resources(state, state[cid], td)
            resources.extend(r for r in rs if r not in resources)
            owners.extend(o for o in ows if o not in owners)
        by_key[td.id] = build_ob(
            td.id, td.lane, resources or all_resources, active, owners or all_owners, td, ht, since
        )

    for c in ordered:
        if (
            c.lane != lane_id
            or not c.needs.get("resources")
            or c.needs.get("cleanup_handoff")
            or c.needs.get("handoff_of")
            or c.needs.get("cleanup_for")
            or c.id in by_key
            or c.id in resolved_keys
            or c.id in elsewhere_held
            or not creator_ran(state, c, 0)
        ):
            continue
        resources, owners = creator_resources(state, c, direct=True)
        if resources:
            by_key[c.id] = build_ob(c.id, c.lane, resources, [c.id], owners, None, None, 0)

    return list(by_key.values())


def format_obligations(obs: Sequence[Mapping[str, Any]]) -> str:
    if not obs:
        return ""
    parts: list[str] = []
    for o in obs:
        res = ", ".join(o.get("resources") or ()) or o["handoff_of"]
        cruns = ", ".join(r["run"] for r in o.get("creator_runs") or ()) or ", ".join(o.get("creators") or ())
        gates = ", ".join(f"{k} ({v})" for k, v in (o.get("blocked_by") or {}).items())
        ev = ", ".join(
            dict.fromkeys(
                ref
                for x in (o.get("evidence") or ())
                if (ref := x.get("stream") or x.get("run") or x.get("id") or x.get("ref"))
            )
        )
        bits = [
            f"handoff_of={o['handoff_of']}",
            *(
                f"{k}={v}"
                for k, v in (
                    ("prior", o.get("handoff_task")),
                    ("creator_runs", cruns),
                    ("evidence", ev),
                    ("gates", gates),
                )
                if v
            ),
        ]
        parts.append(f"{res} [{', '.join(bits)}]")
    return (
        f" Declared obligations: {'; '.join(parts)}. "
        "Verify resource state and perform safe teardown without automatic destruction "
        "or bypassing withdrawn/unapproved gates."
    )


def lane_resources(state: State, lane_id: str, released_ids: Collection[str] = ()) -> dict[str, Any]:
    lane = state.subjects.get(lane_id)
    owner = surviving_owner(state, lane_id, lane.cleanup_owner) if isinstance(lane, Lane) else None
    runs = sorted(
        (r for r in state.of(Run) if r.role != "judge" and lane_of_run(state, r) == lane_id), key=lambda r: seq(r.id)
    )
    rels = {rel.id.removeprefix("release-") for rel in state.live(model.Release)}
    live_all = [r for r in state.live(Run) if r.role != "judge"]
    groups: dict[tuple[str, str], list[Run]] = defaultdict(list)
    for r in runs:
        hk = host(r)
        if hk in ("remote", "box") and (r.workspace or r.host):
            groups[("workspace", r.workspace or r.host or r.id)].append(r)
        elif hk == "cursor" and (r.host or "").startswith("cursor:"):
            groups[("cursor", r.host.removeprefix("cursor:"))].append(r)
        elif r.open and r.stream is None and r.held is None:
            groups[("pending_launch", r.id)].append(r)
        elif hk == "local" and (r.open or r.stream is not None or r.pid is not None):
            groups[("local", r.id)].append(r)

    resources, unresolved, retained = [], [], []
    for (kind, rid), grp in sorted(groups.items()):
        lh, last = [r.id for r in grp if r.open], grp[-1]
        others = (
            [r for r in live_all if (r.workspace or r.host) == rid and lane_of_run(state, r) != lane_id]
            if kind == "workspace"
            else [r for r in live_all if r.host == f"cursor:{rid}" and lane_of_run(state, r) != lane_id]
            if kind == "cursor"
            else []
        )
        if kind == "pending_launch":
            st, absent, unres, ret = "launch_in_flight", False, True, False
        elif kind == "local":
            unconf = not last.open and last.outcome == "lost" and "stop did not finish" in (last.result or "")
            st, absent, unres, ret = (
                ("stopping", False, True, False)
                if last.open
                else ("stop_unconfirmed", False, True, True)
                if unconf
                else ("local_stopped", False, False, False)
            )
        else:
            rec_rel = last.released is True or (last.released is None and f"release-{last.id}" in released_ids)
            st, absent, unres, ret = (
                ("stopping", False, True, False)
                if lh
                else ("releasing", False, True, False)
                if any(r.id in rels for r in grp)
                else ("shared_elsewhere", False, False, False)
                if others
                else ("released_recorded", True, False, False)
                if rec_rel
                else ("retained", False, True, True)
                if last.released is False or (last.outcome == "lost" and host(last) == "remote")
                else ("unstarted", False, False, False)
                if last.outcome == "unstarted"
                else ("released_unconfirmed", False, False, False)
                if last.released is None and last.outcome == "ok"
                else ("stopped_unverified", False, True, True)
            )
        ol = lane_of_run(state, others[0]) if others and not lh else lane_id
        own = {
            "lane": ol,
            "cleanup_owner": ol if others and not lh else (owner or ("daemon" if unres else None)),
            "held_by": [*lh, *(r.id for r in others)],
        }
        ex = (
            {"workspace": last.workspace}
            if kind == "workspace"
            else {"agent_id": rid}
            if kind == "cursor"
            else {"pid": last.pid}
            if kind == "local"
            else {}
        )
        row = {"id": rid, "kind": kind, "host": "local" if kind == "local" else last.host, **ex}
        resources.append(
            row | {"runs": [r.id for r in grp], "recorded_state": st, "verified_absent": absent, "ownership": own}
        )
        unresolved.extend([rid] if unres else ())
        retained.extend([rid] if ret else ())

    lt = [t for t in state.live(Task) if t.lane == lane_id]
    rel_ok = not any(
        x["kind"] in ("workspace", "cursor", "pending_launch")
        and not x["verified_absent"]
        and x["recorded_state"] not in ("shared_elsewhere", "unstarted")
        for x in resources
    )
    conf = {
        "queued_work": not any(t.wait.deadline is None for t in lt),
        "checkbacks": not any(t.wait.deadline is not None for t in lt),
        "open_cards": not any(d.lane == lane_id for d in state.live(Decision)),
        "active_lane_runs": not any(r.open for r in runs),
        "harness_resources_released": rel_ok,
        "external_cloud_resources": False,
    }
    unk = {
        "external_cloud_launches": "unknown",
        "reason": "External cloud launches outside ccu's harness are unverified; harness release is not teardown.",
        "untracked_execution_runs": [
            r.id for r in runs if (r.open or r.stream) and r.role not in ("owner", "side", "judge")
        ],
    }
    obs = declared_obligations(state, lane_id)
    for ob in obs:
        unresolved.extend(ob["resources"] or [ob["handoff_of"]])
    return {
        "resources": resources,
        "unresolved": sorted(dict.fromkeys(unresolved)),
        "retained": sorted(dict.fromkeys(retained)),
        "declared_obligations": obs,
        "confirmed_absence": conf,
        "unknown_coverage": unk,
    }


def assign_cleanup(state: State, event: Event, lane_id: str, why: str, owner: str | None) -> Result:
    info = lane_resources(state, lane_id)
    obs = info["declared_obligations"]
    obs_txt = format_obligations(obs)
    note = f"Cleanup for stopped {lane_id} ({why}): unresolved={info['unresolved']}, external_cloud=unknown.{obs_txt}"
    effects: list[Effect] = []
    done_ok = [t for t in state.of(Task) if t.needs.get("cleanup_for") == lane_id and not t.open and t.outcome == "ok"]
    for old in [t for t in state.live(Task) if t.needs.get("cleanup_for") == lane_id and t.lane != owner]:
        why_re = f"reassigned to {owner or 'operator'}"
        state, more = fence_task(state, event, old, close="stopped")
        state = state.put(replace(state[old.id], why=why_re))
        if (
            isinstance(oa := state.subjects.get(old.ask), Ask)
            and oa.open
            and oa.id == f"ask-cleanup-{lane_id}.{old.lane}"
        ):
            state = state.put(replace(oa, wait=None, stopped=why_re))
        state, sw = settle(state, old.lane, event)
        effects += [*more, *sw]
    if done_ok and not info["unresolved"] and not obs:
        return state, effects
    if owner and isinstance(ln := state.subjects.get(owner), Lane) and ln.stopped is None:
        aid, tid = f"ask-cleanup-{lane_id}.{owner}", f"task-cleanup-{lane_id}.{owner}"
        ask = state.subjects.get(aid) or Ask(
            id=aid, wait=OWNER, words=f"Verify cleanup for {lane_id}", source=aid, lane=owner
        )
        ask = replace(ask, wait=OWNER, stopped=None) if not ask.open else ask
        needs: dict[str, Any] = {"cleanup_for": lane_id, "unresolved": info["unresolved"], "external_cloud": "unknown"}
        if obs:
            needs["declared_obligations"] = obs
        cur = state.subjects.get(tid)
        prev_res = (
            sorted(
                {
                    *(k for k in (cur.needs.get("resolved_obligations") or ()) if isinstance(k, str)),
                    *(
                        o["handoff_of"]
                        for o in (cur.needs.get("declared_obligations") or ())
                        if isinstance(o, Mapping) and o.get("handoff_of") and not cur.open and cur.outcome == "ok"
                    ),
                }
            )
            if isinstance(cur, Task)
            else []
        )
        if prev_res:
            needs["resolved_obligations"] = prev_res
        task = (
            replace(cur, brief=note, needs={k: v for k, v in cur.needs.items() if k != "declared_obligations"} | needs)
            if isinstance(cur, Task) and cur.open
            else Task(id=tid, wait=OWNER, ask=aid, lane=owner, rank=ln.rank, role="operator", brief=note, needs=needs)
        )
        state, sched = schedule(state.put(ask, task), event)
        state, woken = settle(deliver(state, owner, event, aid), owner, event)
        return state, [*effects, *sched, *woken]
    if owner:
        state, told = notify_cleanup(state, event, lane_id, owner, note)
        return state, [*effects, *told]
    alert = f"Stopped {lane_id} ({why}): unresolved={info['unresolved']}, external AWS unknown; pass --owner.{obs_txt}"
    return state, [*effects, Effect("operator.tell", {"about": lane_id, "lane": lane_id, "text": alert})]


@on("lane.stopped")
def stop_lane(state: State, event: Event) -> Result:
    from . import changes

    lane_id, why = event.subject, event.data["why"].strip()
    owner = raw.strip() if isinstance(raw := event.data.get("owner"), str) and raw.strip() else None
    lane: Lane = state[lane_id]
    eff_owner = owner or surviving_owner(state, lane_id, lane.cleanup_owner)
    lane = replace(
        lane,
        stopped=why,
        stopped_at=lane.stopped_at or event.at,
        cleanup_owner=eff_owner,
        pending=(),
        held=(),
        asks=frozenset(),
    )
    updates: list[Subject] = [lane]
    effects: list[Effect] = []
    updates += [replace(t, wait=None, outcome="stopped", why=why) for t in state.live(Task) if t.lane == lane_id]
    updates += [
        replace(s, wait=None)
        for s in state.subjects.values()
        if s.open and type(s).__name__ in ("Curation", "Idle") and getattr(s, "lane", None) == lane_id
    ]
    updates += [replace(a, wait=None, front=None, stopped=why) for a in state.live(Ask) if a.lane == lane_id]
    undo_decs = [
        d.id
        for u in state.live(model.Undo)
        if isinstance(d := state.subjects.get(u.decision), Decision) and d.lane == lane_id
    ]
    updates += [replace(state[f"undo-{did}"], wait=None) for did in undo_decs]
    for c in [
        s
        for s in state.subjects.values()
        if s.open and type(s).__name__ == "Change" and getattr(s, "lane", None) == lane_id
    ]:
        effects.append(changes.read(c)) if c.queued else updates.append(replace(c, wait=None))
    lease = Wait(deadline=event.at + CHECK_LEASE)
    for r in (r for r in state.live(Run) if lane_of_run(state, r) == lane_id):
        if r.role == "judge" or (r.held is not None and r.stream is None):
            updates.append(
                replace(r, wait=None, held=None, outcome="stopped", result=f"stopped: {why}", finished=event.at)
            )
            lane = updates[0] = replace(lane, run=None) if r.id == lane.run else lane
        else:
            updates.append(replace(r, held=None, lapses=max(r.lapses, 1), wait=lease))
            effects.extend([Effect("run.stop", {"run": r.id})] if r.stream is not None else ())
    state = state.put(*updates)
    for did in undo_decs:
        state, more = sync_posts(state, event, live_cards(state, did))
        effects += more
    for d in [d for d in state.live(Decision) if d.lane == lane_id]:
        state, more = withdraw(state, event, d.id, f"lane stopped: {why}")
        effects += more
    state, clean_eff = assign_cleanup(state, event, lane_id, why, eff_owner)
    effects += clean_eff
    for dep_ln in [
        ln for ln in state.of(Lane) if ln.id != lane_id and ln.stopped is not None and ln.cleanup_owner == lane_id
    ]:
        nxt = surviving_owner(state, dep_ln.id, owner)
        state = state.put(replace(dep_ln, cleanup_owner=nxt))
        dep_done = any(
            t.needs.get("cleanup_for") == dep_ln.id and not t.open and t.outcome == "ok" for t in state.of(Task)
        )
        dep_info = lane_resources(state, dep_ln.id)
        if dep_done and not dep_info["unresolved"] and not dep_info["declared_obligations"]:
            continue
        msg = f"Cleanup owner {lane_id} for stopped {dep_ln.id} stopped; " + (
            f"reassigned to {nxt}." if nxt else "reassignment required."
        )
        effects.append(Effect("operator.tell", {"about": dep_ln.id, "lane": dep_ln.id, "text": msg}))
        state, re_eff = assign_cleanup(state, event, dep_ln.id, dep_ln.stopped, nxt)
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
            sub = state.subjects.get(post.about)
            under = None if sub is None or isinstance(sub, Ask | Post | Run) else getattr(sub, "about", None)
            owner = owning(state, post.about) or (owning(state, under) if under else None)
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
    d, u = s.get(id), s.get(f"undo-{id}")
    if isinstance(d, Decision) and isinstance(ln := s.get(d.lane), Lane) and ln.stopped is not None:
        return f"{d.lane} is stopped: {ln.stopped}"
    if not isinstance(d, Decision) or d.open or d.answer is None or d.closed is not None or (u and u.open):
        return None
    return UNDO_PASSED


RULES["decision.undone"] = undo_rule

AFTER.append(closed_child)
