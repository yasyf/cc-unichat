from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from dataclasses import asdict, replace
from typing import Any

from . import model, prcard
from .doc import Change, Doc
from .hosts import BOX, CURSOR, JOB, capped, holds, host, queued, running, seq
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, until

JUDGE_LEASE, RUN_LEASE, CHECK_LEASE, HEARTBEAT_LIMIT = 20.0, 600.0, 60.0, 3
PUBLISH_LEASE, PUBLISH_TRIES, RELEASE_LEASE, RELEASE_TRIES, UNDO_WINDOW = 30.0, 3, 120.0, 3, 600.0
UNDO_PASSED = "the ten minutes to undo this answer have passed; reply in the thread to change it"
KEPT_WHY, MAIN = "kept workspace after worker loss; verify teardown or hand off to named owner", "lane-main"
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
    if event.kind == "effect.failed" and event.data.get("kind") == "publish":
        return refused.get("post") if isinstance(refused := event.data.get("refused"), Mapping) else None
    return None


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
        if (line := event.data.get("ledger")) and (
            lid := lane_of(new, event.subject) or lane_of(new, event.data.get("run") or "")
        ):
            if isinstance(lane := new.subjects.get(lid), Lane):
                new = new.put(replace(lane, ledger=(*lane.ledger, line)))
    except Exception as error:
        missed = event.kind == "decision.undone" and isinstance(error, PermissionError)
        new, effects = (state if missed else state.defect(f"{event.kind}:{type(error).__name__}")), []
    for after in AFTER:
        new, effects = after(state, new, event, effects)
    new = sync_lanes(state, new)
    return replace(new, seq=event.seq), effects


def start(
    event: Event, role: str, about: str, lane: str | None, name: str | None = None, **brief: Any
) -> tuple[Run, Effect]:
    asks, h = brief.pop("asks", frozenset()), brief.pop("host", None)
    run = Run(
        id=name or f"run-{event.seq}",
        wait=Wait(deadline=event.at + RUN_LEASE),
        role=role,
        about=about,
        lane=lane,
        host=h,
        asks=asks,
    )
    return run, Effect("run.start", {"run": run.id, "role": role, "about": about, "lane": lane, **brief})


def release(state: State, event: Event, id: str, stream: str, tries: int = 0) -> Result:
    rid, w = id if id.startswith(("release-", "res-")) else f"release-{id}", Wait(deadline=event.at + RELEASE_LEASE)
    old = state.subjects.get(rid)
    if isinstance(old, model.Release):
        held = replace(old, wait=w, stream=stream or old.stream, tries=tries, status="releasing")
    else:
        held = model.Release(id=rid, wait=w, stream=stream, tries=tries)
    return state.put(held), [Effect("host.release", {"release": held.id, "stream": held.stream})]


def _ref_of(data: Mapping[str, Any], prov: str) -> str:
    h, w = data.get("host"), data.get("workspace")
    if prov == CURSOR and isinstance(h, str) and h.startswith(f"{CURSOR}:"):
        return h.removeprefix(f"{CURSOR}:")
    return str(w or "")


def _settle_rel(state: State, event: Event, items: Collection[model.Release]) -> Result:
    effects: list[Effect] = []
    for rel in (r for r in items if r.open):
        state, more = release(state, event, rel.id, rel.stream, rel.tries)
        effects += more
    return state, effects


def _put_unver(state: State, items: Collection[model.Release], at: float) -> State:
    w = Wait(deadline=at + RELEASE_LEASE)
    return state.put(*(replace(r, status="unverified", why=KEPT_WHY, wait=w) for r in items))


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


def post_key(post: Post) -> tuple[int, int, float, str]:
    part = post.id.split("-", 1)[1].split(".", 1)[0] if "-" in post.id else ""
    return (0, int(part), post.at, post.id) if part.isdigit() else (1, 0, post.at, post.id)


def answered_in_thread(state: State, ask: Ask) -> bool:
    get, src = state.subjects.get, permalink(ask.source, True) if ask.source.startswith((WEB, "https://")) else None
    seen = {p.id for p in told(state, ask)}
    for p in state.of(Post):
        if p.returned or p.gone or not (p.ref or p.open) or "task" in p.doc:
            continue
        x = get(p.about)
        mine = p.id in seen or (
            not isinstance(x, Ask | Post | Run) and owning(state, getattr(x, "about", "") or "") == ask
        )
        if mine and (src is None or permalink(p.ref or p.to, True) == src):
            return True
    return False


def place(state: State, about: str, to: str | None = None, apart: bool = False) -> str | None:
    sub, lane = (get := state.subjects.get)(about), lane_of(state, about)
    under = None if sub is None or isinstance(sub, Ask | Post | Run) else getattr(sub, "about", None)
    ask = owning(state, about) or (owning(state, under) if under else None)
    channel = state[lane].channel if lane and lane in state.subjects else model.dashboard(about)
    web, s = channel.startswith(WEB), ask.source if ask is not None else ""
    ok = s.startswith((WEB, "https://")) if web else s.startswith("https://") and f"/archives/{channel}/" in s
    if to or apart or (ok and ask is not None and not answered_in_thread(state, ask)):
        return to or (None if apart else s)
    if not web and not isinstance(sub, Decision) and not isinstance(get(under or ""), Decision):
        return None
    roots = [
        p
        for p in state.of(Post)
        if p.channel == channel and not (p.to or p.gone) and (p.ref or "").startswith((WEB, "https://"))
    ]
    roots = sorted((p for p in roots if permalink(p.ref) in (None, permalink(p.ref, True))), key=post_key, reverse=True)
    own = {t for t in (about, under) if t and not isinstance(get(t), Lane)} - ({ask.id} if ask else set())
    if found := next((p.ref for p in roots if p.about in own), None):
        return found
    if ok and permalink(s) in (None, permalink(s, True)):
        return s
    return next((p.ref for p in roots if ask and p.about == ask.id), None)


def addressed(
    state: State, event: Event, id: str, about: str, doc: Mapping[str, Any], *pos: Any, **fields: Any
) -> Post:
    to, apart = pos[0] if pos else fields.pop("to", None), pos[1] if len(pos) > 1 else fields.pop("apart", False)
    ch = state[lane].channel if (lane := lane_of(state, about)) else model.dashboard(about)
    return Post(
        id=id, wait=OWNER, about=about, channel=ch, doc=doc, at=event.at, to=place(state, about, to, apart), **fields
    )


def redraw(state: State, event: Event, about: str, doc: Mapping[str, Any] | None = None) -> Result:
    effects: list[Effect] = []
    posts = [p for p in state.of(Post) if p.about == about and not (p.draft or p.gone) and (p.ref or not p.folded)]
    for drawn in posts:
        if doc is not None:
            tail = [b for b in drawn.doc["blocks"] if b.get("kind") == "status"]
            drawn = replace(drawn, doc={**doc, "blocks": [*doc["blocks"], *tail]})
        state, more = publish(state, event, drawn)
        effects += more
    return state, effects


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
    posts = [p for p in state.of(Post) if p.about == id and not p.gone]
    return sync_posts(state, event, posts) if decision else fold_posts(state, event, posts)


def post_place(post: Post) -> str:
    if (m := PERMALINK.search(post.ref or "")) and m[3] and f"{m[3]}{m[4]}" != m[2]:
        return f"{m[1]}/{m[3]}{m[4]}"
    if post.to and not re.fullmatch(r"[UW][A-Z0-9]+", post.to):
        return permalink(post.to, True) or post.to
    return f"root:{m[1]}" if m else f"root:{post.channel}"


def valid_cover(state: State, post: Post, cover: str | None) -> str | None:
    c, get = state.subjects.get(cover or ""), state.subjects.get
    ok = isinstance(c, Post) and c.id not in (post.id, f"{post.id}.thread") and bool(c.ref)
    ok = ok and isinstance(get(c.about), Decision) == isinstance(get(post.about), Decision)
    ok = ok and not (c.gone or c.folded or c.draft or c.returned)
    return c.id if ok and post_place(c) == post_place(post) and post_key(c) > post_key(post) else None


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
        post = state[id]
        if not post.gone and not (post.folded and valid_cover(state, post, post.cover)):
            if live := valid_cover(state, post, follow_cover(state, id, cmap.get(id), plan)):
                plan[id] = live
    for id in (i for i in ids if i in plan):
        state, more = fold_posts(state, event, [state[id]], plan[id])
        effects += more
    return state, effects


def returned(state: State, event: Event, post: Post, why: list[str]) -> Result:
    state = state.put(replace(post, wait=None, returned=tuple(why) if not post.ref else post.returned))
    ask, lane = owning(state, post.about), lane_of(state, post.about)
    if ask and ask.lane in state.subjects and (ask.open or (post.done and not post.ref)):
        return reopen(state, event, ask)
    return settle(deliver(state, lane, event), lane, event) if lane and lane in state.subjects else (state, [])


def reopen(state: State, event: Event, ask: Ask) -> Result:
    return settle(deliver(state.put(replace(ask, front=None, wait=OWNER)), ask.lane, event, ask.id), ask.lane, event)


def deliver(state: State, lane: str, ev: Event, ask: str | None = None, wake: bool = True, live: bool = False) -> State:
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
    return None if isinstance(s, model.Release) else s.parent if isinstance(s, Ask) else getattr(s, "ask", None)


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
    return isinstance(about := state.subjects.get(run.about), Task) and not about.open


def stopped_outcome(state: State, run: Run) -> dict[str, str]:
    if isinstance(task := state.subjects.get(run.about), Task) and not task.open and task.outcome == "stopped":
        return {"outcome": "stopped", "result": f"stopped: {task.why}"}
    return {}


def task_eta(needs: Mapping[str, Any]) -> float | None:
    return float(eta) if isinstance(eta := needs.get("eta"), int | float) and not isinstance(eta, bool) else None


def live_tasks(state: State, ask: Ask) -> list[Task]:
    ids = {ask.id} | {a.id for a in state.live(Ask) if a.parent == ask.id}
    return [
        t
        for t in state.live(Task)
        if t.ask in ids and t.lane == ask.lane and t.wait.deadline is None and t.role != "parent"
    ]


def owner_ask(state: State, ask: Ask) -> bool:
    return ask.parent is None and (ask.source == ask.id or ask.source not in state.subjects)


def updates_for(state: State, ask: Ask) -> list[Post]:
    ps = [p for p in told(state, ask) if not (p.returned or p.draft or p.gone) and (p.ref or p.open)]
    return [
        p
        for p in ps
        if not p.id.endswith(".thread")
        and not isinstance(state.subjects.get(p.about), Decision)
        and "task" not in p.doc
    ]


def told(state: State, ask: Ask) -> list[Post]:
    tied = {s.id for s in state.subjects.values() if ask.id in (getattr(s, "ask", 0), getattr(s, "parent", 0))}
    return [p for p in state.of(Post) if p.about in tied | {ask.id}]


def unanswered(state: State, post: Post) -> list[Ask]:
    told = {getattr(s, k, None) for s in state.subjects.values() for k in ("ask", "parent")}
    at, told = permalink(post.to or post.ref, True), told | {p.about for p in state.of(Post) if not p.returned}
    return [a for a in state.live(Ask) if a.id not in told and permalink(a.source) and permalink(a.source, True) == at]


def settle(state: State, lane_id: str, event: Event) -> Result:
    """Wake the lane if it has news, then wait each ask on what is open under it, or on the owner once nothing is."""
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
    data, up = event.data, state[state[ask.parent].lane] if ask.parent and ask.parent in state.subjects else None
    lane = state.subjects.get(lane_id) or Lane(
        id=lane_id,
        wait=OWNER,
        channel=up.channel if up else model.dashboard(lane_id),
        rank=data.get("rank", up.rank if up else 2),
        **({"parent": up.id, "context": up.context, "indexed": up.indexed} if up else {}),
    )
    if data.get("channel") and lane.channel.startswith(WEB):
        lane = replace(lane, channel=data["channel"])
    ask = replace(ask, project=data.get("project"), priorities=tuple(data.get("priorities", ())))
    if lane.run and ask.source != ask.id and ask.source not in state.subjects:
        run, effect = start(event, "side", ask.id, lane_id, events=[seq(ask.id)], fork=lane.run)
        told = replace(live := state[lane.run], inbox=(*live.inbox, seq(ask.id)))
        return state.put(lane, run, told, replace(ask, lane=lane_id, front=run.id, wait=until(run.id))), [effect]
    state = state.put(lane, replace(ask, lane=lane_id, front=None, wait=OWNER))
    own = lane.run is not None and data.get("run") == lane.run
    return settle(deliver(state, lane_id, event, ask.id, wake=not own), lane_id, event)


def schedule(state: State, event: Event) -> Result:
    effects: list[Effect] = []
    for task in queued(state):
        hosts, cap = running(state, task)
        if capped(task.role) and len(hosts) >= cap:
            state = state.put(replace(task, wait=until(*hosts)))
            continue
        own = task.id == f"task-{event.seq}"
        h = "local" if task.role == JOB and task.needs.get("host") == "local" else None
        run, effect = start(event, task.role, task.id, task.lane, None if own else f"run-{event.seq}-{task.id}", host=h)
        state, effects = state.put(run, replace(task, wait=until(run.id))), [*effects, effect]
    return state, effects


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
    d, text = event.data, event.data.get("result") if event.data.get("result") is not None else reason
    meta = {k: d[k] for k in ("host", "workspace", "stream") if k in d and getattr(run, k) is None}
    run = replace(run, **meta, wait=None, outcome=outcome, tokens=d.get("tokens", {}), dollars=d.get("dollars", 0.0))
    run = replace(run, model=d.get("model", run.model), session=d.get("session"), result=text, finished=event.at)
    state = state.put(run := replace(run, context=d.get("context", run.context)))
    owned = [r for r in state.live(model.Release) if r.run == run.id]
    if run.role in ("side", "owner"):
        state, rel_eff = _settle_rel(state, event, owned)
        if run.role == "side":
            ask, done = state[run.about], {p.id for p in state.live(Post) if p.about == run.about and p.done}
            if ask.open and not done:
                state, more = reopen(state, event, ask)
                return state, [*more, *rel_eff]
            state = state.put(replace(ask, front=None, wait=until(*done))) if ask.open else state
            return deliver(state, run.lane, event, wake=False), rel_eff
        state = state.put(replace(state[run.lane], run=None))
        for s in (s for s in run.inbox[run.read :] if s in run.wakes or f"ask-{s}" not in state.subjects):
            state = deliver(state, run.lane, replace(event, seq=s), wake=s in run.wakes)
        state, more = settle(retried(state, event, run), run.lane, event)
        return state, [*more, *rel_eff]
    task, effects, kept = state[run.about], [], False
    if task.open:
        tried = [r.outcome for r in state.of(Run) if r.about == task.id].count(outcome)
        lost, kept = outcome == "lost", outcome == "lost" and host(run) == "remote"
        state = state.defect(f"host.lost:{host(run)}") if lost else state
        if tried == 1 and (outcome == "unstarted" or lost):
            state = state.put(replace(task, wait=OWNER))
        else:
            state = state.put(replace(task, wait=None, outcome=outcome))
            rest = task.needs.get("batch") and outcome == "ok" and any(t.ask == task.ask for t in state.live(Task))
            if not ((caller := state.subjects.get(task.needs.get("follow"))) and caller.open):
                state, effects = settle(deliver(state, task.lane, event, task.ask, wake=not rest), task.lane, event)
    state, more = schedule(state, event)
    rs = state.subjects.get(f"release-{run.id}")
    rs = rs if isinstance(rs, model.Release) else next((r for r in owned if r.id.startswith("release-")), None)
    if rs and (ref := _ref_of(d, rs.provider)):
        state = state.put(rs := replace(rs, ref=ref, stream=run.stream or rs.stream))
    state, rel_eff = _settle_rel(state, event, [r for r in owned if r is not rs])
    if not state[task.id].open and (tied := [r for r in state.live(model.Release) if r.wait == until(task.id)]):
        if kept:
            state = _put_unver(state, tied, event.at)
            state, rs = (state.drop(rs.id), None) if rs and rs.open and not rs.ref else (state, rs)
        else:
            state, more_r = _settle_rel(state, event, tied)
            rel_eff += more_r
    out, live = [*effects, *more, *rel_eff], bool(rs and rs.open)
    if rs and rs.status == "handed_off":
        return state, out
    if d.get("allocated") is False or (run.stream is None and run.host is None and outcome == "ok"):
        return (state.drop(rs.id) if live else state), out
    if kept:
        if live:
            st = (
                state.put(replace(rs, wait=until(task.id)))
                if state[task.id].open
                else _put_unver(state, [rs], event.at)
            )
            state = st
        return state, out
    if not holds(run) or (run.stream is None and not live):
        return state, out
    state, released = release(state, event, rs.id if rs else run.id, run.stream or "")
    return state, [*out, *released]


@on("owner.said")
def said(state: State, event: Event) -> Result:
    if any(ask.source == event.subject for ask in state.of(Ask)):
        return state, []
    lease = Wait(deadline=event.at + JUDGE_LEASE)
    ask = Ask(id=f"ask-{event.seq}", wait=lease, words=event.data["text"], source=event.subject)
    return state.put(ask), [
        Effect("judge", {"question": "route", "about": ask.id, "channel": event.data.get("channel")})
    ]


@on("judge.answered")
def answered(state: State, event: Event) -> Result:
    handler = HANDLERS.get(f"judge:{event.data['question']}")
    return handler(state, event) if handler else (advise(state, event), [])


@on("judge:route")
def routed(state: State, event: Event) -> Result:
    ask = state[event.subject]
    if not ask.open or ask.lane is not None:
        return state, []
    return route(state, event, ask, event.data["lane"])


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
            return ended(state, event, subject, "lost", "lost: run never started")
        case Run():
            stopped = task_stopped(state, subject)
            if subject.lapses >= HEARTBEAT_LIMIT:
                why = "lost: stop did not finish" if stopped else f"lost: no heartbeat ({HEARTBEAT_LIMIT - 1} checks)"
                return ended(state, event, subject, "lost", why)
            lapsed = replace(subject, lapses=subject.lapses + 1, wait=Wait(deadline=event.at + CHECK_LEASE))
            act = "run.stop" if stopped or subject.lapses >= HEARTBEAT_LIMIT - 1 else "run.check"
            return state.put(lapsed), [Effect(act, {"run": subject.id})]
        case Post() if "task" in subject.doc:
            return schedule(state.put(replace(subject, wait=None), Task(wait=OWNER, **subject.doc["task"])), event)
        case Post() if subject.draft or subject.tries < PUBLISH_TRIES:
            return publish(state, event, replace(subject, draft=False, tries=subject.tries + 1))
        case Post():
            state, about = state.put(replace(subject, wait=None)).defect("post.lost"), state[subject.about]
            if subject.folded or subject.gone or (subject.ref and not about.open):
                return state, []
            return returned(state, event, subject, [f"it could not be delivered after {subject.tries} tries"])
        case model.Release():
            w = Wait(deadline=event.at + RELEASE_LEASE)
            if subject.status == "unverified":
                return state.put(replace(subject, tries=subject.tries + 1, wait=w)), []
            state = state.defect("host.unreleased") if subject.tries + 1 >= RELEASE_TRIES else state
            return release(state, event, subject.id, subject.stream, subject.tries + 1)
        case model.Undo():
            ps = [p for p in state.of(Post) if p.about == subject.decision and p.ref]
            cards = [p for p in ps if not (p.draft or p.gone or p.folded)]
            return sync_posts(state.put(replace(subject, wait=None)), event, cards)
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
    ref = _ref_of(data, CURSOR if host(run) == CURSOR else BOX) if holds(run) else ""
    if not run.open:
        if not (run.stream is None and data.get("host") is not None and holds(run)):
            return state, []
        if isinstance(rel := state.subjects.get(f"release-{run.id}"), model.Release):
            if rel.status == "handed_off":
                return state, []
            state = state.put(replace(rel, ref=ref or rel.ref))
        return release(state, event, run.id, data["stream"])
    fresh, stopped = run.stream is None and data.get("stream") is not None, task_stopped(state, run)
    kept = {key: data[key] for key in ("host", "workspace", "attach", "model", "stream") if key in data}
    lease = Wait(deadline=event.at + (CHECK_LEASE if stopped else RUN_LEASE))
    run = replace(run, **kept, pid=data.get("pid"), wait=lease, read=max(run.read, data.get("read", 0)))
    if holds(run) and ref:
        rid = f"release-{run.id}"
        prev = next(
            (r for r in state.live(model.Release) if r.id != rid and r.task == run.about and r.ref == ref), None
        )
        if prev is not None:
            upd = replace(prev, run=run.id, status="owned", stream=run.stream or prev.stream, wait=until(run.id))
            state = state.drop(rid).put(upd)
        elif isinstance(rel := state.subjects.get(rid), model.Release) and rel.open:
            state = state.put(replace(rel, ref=ref, stream=run.stream or rel.stream))
    return state.put(run), [Effect("run.stop", {"run": run.id})] if stopped else [follow(run, 0)] if fresh else []


@on("daemon.started")
def daemon_started(state: State, event: Event) -> Result:
    live = [r for r in state.live(Run) if r.held is None and not task_stopped(state, r)]
    filled = event.data.get("answered_at", {})
    updates: list[Subject] = [replace(r, lapses=0, wait=Wait(deadline=event.at + RUN_LEASE)) for r in live]
    updates += [replace(state[id], answered_at=at) for id, at in filled.items()]
    seen, has_seen = set(event.data.get("following", ())), "following" in event.data
    effects = [Effect("run.check", {"run": r.id}) for r in live if r.stream is not None]
    effects += [follow(r, 0) for r in live if r.stream is not None and has_seen and r.id not in seen]
    stale = [d for d in state.of(Decision) if not d.open and d.answer is not None and d.closed is None]
    stale = [d for d in stale if f"undo-{d.id}" not in state.subjects]
    cards: dict[str, list[Post]] = defaultdict(list)
    for p in state.of(Post) if stale else ():
        if p.ref and not (p.draft or p.gone or p.folded):
            cards[p.about].append(p)
    for d in stale:
        landed = (ch := getattr(d, "change", None)) is not None and not state[ch].open
        answered = filled.get(d.id, d.answered_at)
        deadline = answered + UNDO_WINDOW if not landed and answered is not None else None
        wait = Wait(deadline=deadline) if deadline is not None and deadline > event.at else None
        updates.append(model.Undo(id=f"undo-{d.id}", wait=wait, decision=d.id))
        for p in () if wait or landed else cards[d.id]:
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
    effects = [follow(run, event.data["offset"])] if "offset" in event.data else []
    hours = getattr(state.subjects.get("budget"), "long_run_hours", None)
    over = hours and hours > 0 and not run.warned and run.started is not None
    if over and event.at - run.started >= float(hours) * 3600:
        lane = state.subjects.get(run.lane or "")
        target = lane.parent if isinstance(lane, Lane) and run.role == "owner" else run.lane
        warned = state.put(replace(run, warned=True))
        if target and target in state.subjects:
            ask = owning(state, run.about)
            pushed = deliver(warned, target, event, ask.id if ask else None)
            state, woken = settle(pushed, target, event)
            return state, [*effects, *woken]
        return warned.defect("run.long"), effects
    return state.put(run), effects


HANDLERS["box.ran"] = lambda s, e: (s.defect("box.failed") if e.data["exit"] is None else s, [])


@on("run.ended")
def run_ended(state: State, event: Event) -> Result:
    if (r := state[event.subject]).open:
        return ended(state, event, r, event.data["outcome"])
    rel, st = state.subjects.get(f"release-{r.id}"), event.data.get("stream")
    handed = isinstance(rel, model.Release) and rel.status == "handed_off"
    return release(state, event, r.id, st) if st and holds(r) and not handed else (state, [])


def label(state: State, doc: Mapping[str, Any]) -> str:
    if (drawn := Doc.of(doc)).title:
        return drawn.title
    change = next(b.change for b in drawn.blocks if isinstance(b, Change))
    return prcard.card(asdict(state[change]), "", None)["title"]


def decide_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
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
        decision = replace(state[old_id], doc=doc)
        return redraw(state.put(decision), event, decision.id, decision.doc)
    decision = Decision(id=f"dec-{event.seq}", wait=OWNER, ask=ask_id, lane=lane, doc=doc)
    state = state.put(decision)
    card = addressed(state, event, f"post-{event.seq}", decision.id, doc, apart=bool(event.data.get("apart")))
    state, effects = publish(state, event, card)
    return state, [*effects, Effect("judge", {"question": "advice", "about": card.id})]


@on("decision.answered")
@on("decision.undone")
def decided(state: State, event: Event) -> Result:
    decision, undo = state[event.subject], event.kind == "decision.undone"
    if (decision.open or decision.answer is None or decision.closed is not None) if undo else not decision.open:
        return state, []
    wait, answer, at = (OWNER, None, None) if undo else (None, event.data["answer"], event.at)
    updated = replace(decision, wait=wait, answer=answer, answered_at=at, picked=())
    state, drawn = redraw(put_decision(state, event, updated), event, decision.id)
    options = [o for b in decision.doc.get("blocks", ()) for o in b.get("options", ())]
    picked = [o for o in options if o["label"] == answer]
    asks = [Effect("judge", {"question": "picks", "about": decision.id})] if options and not undo and not picked else []
    quiet = any(o.get("quiet") for o in picked)
    state = deliver(state, decision.lane, event, decision.ask, wake=not quiet, live=True)
    if quiet and isinstance(ask := state.subjects.get(decision.ask or ""), Ask) and not waiting(state, ask):
        state = state.put(replace(ask, wait=None)) if ask.open else state
    state, effects = settle(state, decision.lane, event)
    return state, [*drawn, *effects, *asks]


@on("judge:picks")
def picks(state: State, event: Event) -> Result:
    decision = state[event.subject]
    if decision.open or decision.answer != event.data["answer"]:
        return state, []
    picked = tuple(p) if isinstance(p := event.data["picked"], list) else (p,) * bool(p)
    updated = state.put(replace(decision, picked=picked))
    return redraw(updated, event, decision.id) if picked != decision.picked else (updated, [])


@on("task")
def task(state: State, event: Event) -> Result:
    ask, data = state[event.subject], event.data
    fields = dict(ask=ask.id, lane=ask.lane, brief=data["brief"], needs=data.get("needs", {}), group=data.get("group"))
    fields |= dict(rank=state[ask.lane].rank, role=data.get("role", "builder"), repo=data.get("repo"))
    fields |= dict(effort=data.get("effort")) | {k: data[k] for k in ("advances", "pick") if k in data}
    id = f"task-{event.seq}"
    if fields["role"] == "parent":
        pa, n = ask.parent, fields["needs"]
        up, fyi, done = state[pa].lane if pa else state[ask.lane].parent, bool(n.get("fyi")), bool(n.get("done"))
        state = state.put(Task(id=id, wait=None if fyi else until(up), outcome="forwarded" if fyi else None, **fields))
        state = state.put(replace(state[ask.id], wait=None)) if done and ask.open else state
        return (state, []) if done and ask.open and pa else settle(deliver(state, up, event, pa), up, event)
    if "at" in data:
        asked = Effect("judge", {"question": "checkback_note", "about": id})
        return state.put(Task(id=id, wait=Wait(deadline=data["at"]), **fields)), [asked]
    state, effects = schedule(state.put(Task(id=id, wait=OWNER, **fields)), event)
    judged = state[ask.lane].context and fields["role"] != JOB
    return state, [*effects, *([Effect("judge", {"question": "advice", "about": id})] if judged else [])]


@on("task.stopped")
def stop_task(state: State, event: Event) -> Result:
    task, data = state[event.subject], event.data
    followup, handoff = data.get("followup"), data.get("handoff")
    if not task.open and not followup and not handoff:
        return state, []
    runs = [r for r in state.live(Run) if r.about == task.id and r.role != "judge"] if task.open else []
    effects, parent_task, w = [], False, Wait(deadline=event.at + CHECK_LEASE)
    if task.open:
        stopped = [replace(r, held=None, lapses=max(r.lapses, 1), wait=w) for r in runs]
        out = "answered" if (parent_task := task.role == "parent") else "stopped"
        state = state.put(replace(task, wait=None, outcome=out, why=data["why"]), *stopped)
    owned = [r for r in state.live(model.Release) if r.task == task.id or r.run in {x.id for x in runs}]
    if handoff and owned:
        state = state.put(*(replace(r, wait=None, status="handed_off", owner=handoff, why=data["why"]) for r in owned))
    else:
        for rel in (r for r in owned if r.wait == until(task.id)):
            if rel.provider == BOX and rel.ref:
                state = _put_unver(state, [rel], event.at)
            else:
                state, more = _settle_rel(state, event, [rel])
                effects += more
    if followup:
        role = data.get("role") or "operator"
        repo = data.get("repo") or (task.repo if role == "implement" else None)
        open_res = [r.id for r in owned if (cur := state.subjects.get(r.id)) and cur.open]
        needs = {"from_stop": task.id, "stop_why": data["why"]} | ({"resources": open_res} if open_res else {})
        meta = dict(ask=task.ask, lane=task.lane, brief=followup, needs=needs, rank=task.rank, role=role, repo=repo)
        state, more = schedule(state.put(Task(id=f"task-{event.seq}", wait=OWNER, **meta)), event)
        effects += more
    left = isinstance(ask := state.subjects.get(task.ask), Ask) and ask.open and not waiting(state, ask)
    unver = any(isinstance(c := state.subjects.get(r.id), model.Release) and c.status == "unverified" for r in owned)
    if parent_task or (state[task.lane].run is None and left) or unver:
        state = deliver(state, task.lane, event, task.ask)
    state, more = settle(state, task.lane, event)
    return state, [*effects, *more, *(Effect("run.stop", {"run": r.id}) for r in runs)]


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
RULES["lane.asked"] = lambda s, _, d: (
    None if isinstance(s.get(d.get("from", "")), Ask) or "from" not in d else (f"{d['from']} is not an ask")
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
    post = replace(was, wait=None, ref=event.data["ref"], drawn=event.data.get("drawn"))
    state, effects = state.put(post), []
    for _ in event.data.get("undrawn", ()):
        state = state.defect("picture.failed")
    about = state[post.about]
    is_dec = isinstance(about, Decision)
    withdrawn, no_undo = is_dec and about.closed is not None, is_dec and undo_until(state, about.id) is None
    stale = no_undo and (post.drawn or "").endswith(":undo")
    if not was.ref:
        for covered in [p for p in state.of(Post) if p.folded and p.cover == post.id and p.ref and not p.gone]:
            state, more = publish(state, event, covered)
            effects += more
    if post.gone or stale or (not was.ref and (post.folded or withdrawn or (no_undo and about.answer is not None))):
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
    if isinstance(about, Decision):
        parent_id, sep, dec_id = post.id.partition(".")
        parent = state.subjects.get(parent_id) if not was.ref and sep and dec_id == post.about else None
        if isinstance(parent, Post) and parent.ref and not parent.gone:
            state, more = publish(state, event, parent)
            effects += more
        return state, effects
    thread = post.to if post.to and post.to.startswith("https://") else post.ref
    key = permalink(thread, thread=True)
    for id in dict.fromkeys(Doc.of(post.doc).refs):
        if not (isinstance(decision := state.subjects.get(id), Decision) and decision.open):
            continue
        live = [p for p in state.of(Post) if p.about == id and not (p.gone or p.folded)]
        if any(permalink(p.ref or p.to, True) == key for p in live):
            continue
        card = Post(id=f"{post.id}.{id}", wait=OWNER, about=id, channel=post.channel, doc=decision.doc, at=event.at)
        state, folded = fold_posts(state, event, [p for p in live if p.to is None], card.id)
        state, more = publish(state, event, replace(card, to=thread))
        effects += [*folded, *more]
    return state, effects


@on("host.released")
def host_released(state: State, event: Event) -> Result:
    if not isinstance(rel := state.subjects.get(event.subject), model.Release):
        return state, []
    if rel.id.startswith("release-"):
        return state.drop(rel.id), []
    return state.put(replace(rel, wait=None, status="released", why=event.data.get("proof") or rel.why)), []


@on("resource.claimed")
def resource_claimed(state: State, event: Event) -> Result:
    t, d = state[event.subject], event.data
    if not isinstance(t, Run | Task | Ask | Lane):
        raise ValueError(f"{event.subject} cannot own a resource")
    runs = (r.id for r in state.live(Run) if r.about == t.id and r.role != "judge")
    rid = t.id if isinstance(t, Run) else next(runs, None)
    task = state.subjects.get(t.about) if isinstance(t, Run) else t if isinstance(t, Task) else None
    tid = task.id if isinstance(task, Task) else None
    aid = task.ask if isinstance(task, Task) else t.id if isinstance(t, Ask) else None
    aid = t.about if aid is None and isinstance(t, Run) and isinstance(state.subjects.get(t.about), Ask) else aid
    lid = t.id if isinstance(t, Lane) else lane_of(state, t.id)
    lid = lid or (lane_of(state, t.about) if isinstance(t, Run) else None)
    own = rid if rid and state[rid].open else tid if tid and state[tid].open else None
    w = until(own) if own else Wait(deadline=event.at + RELEASE_LEASE)
    m = dict(run=rid, task=tid, ask=aid, lane=lid, repo=d.get("repo") or getattr(task, "repo", None), why=d.get("note"))
    rel = model.Release(id=f"res-{event.seq}", wait=w, stream="", provider=d["provider"], ref=d["ref"], status="owned")
    return state.put(replace(rel, **m)), []


@on("resource.verify")
@on("resource.unverified")
@on("resource.handed_off")
def resource_event(state: State, event: Event) -> Result:
    if not (isinstance(r := state.subjects.get(event.subject), model.Release) and r.open):
        return state, []
    match event.kind:
        case "resource.verify":
            if proof := event.data.get("proof"):
                return state.put(replace(r, wait=None, status="released", why=proof)), []
            return release(state, event, r.id, r.stream, r.tries)
        case "resource.handed_off":
            why = event.data.get("why") or r.why
            return state.put(replace(r, wait=None, status="handed_off", owner=event.data["owner"], why=why)), []
        case _:
            w = Wait(deadline=event.at + RELEASE_LEASE)
            state = state.put(replace(r, status="unverified", why=event.data["why"], wait=w))
            if r.lane in state.subjects:
                return settle(deliver(state, r.lane, event, r.ask), r.lane, event)
            return state, []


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
            isinstance(s, Ask | Task | Decision | Post | Run)
            or (isinstance(s, model.Release) and s.status == "unverified")
            or (not isinstance(s, model.Release) and getattr(s, "ask", None) is not None)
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
    waits: dict[str, Wait | None] = {}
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


def _undo_rule(s: Mapping[str, Subject], id: str, _: Mapping[str, Any]) -> str | None:
    if not isinstance(d := s.get(id), Decision) or d.open or d.answer is None or d.closed is not None:
        return None
    return None if (u := s.get(f"undo-{id}")) and u.open else UNDO_PASSED


RULES["decision.undone"] = _undo_rule

AFTER.append(closed_child)
