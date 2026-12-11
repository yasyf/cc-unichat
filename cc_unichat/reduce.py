from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import asdict, replace
from typing import Any

from . import model, prcard
from .doc import Change, Doc
from .hosts import BOX, JOB, PROFILES, VALID_REPO, capped, holds, host, queued, running, seq
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, until

JUDGE_LEASE, RUN_LEASE, CHECK_LEASE, HEARTBEAT_LIMIT = 20.0, 600.0, 60.0, 3
PUBLISH_LEASE, PUBLISH_TRIES, RELEASE_LEASE, RELEASE_TRIES, UNDO_WINDOW = 30.0, 3, 120.0, 3, 600.0
UNDO_PASSED = "the ten minutes to undo this answer have passed; reply in the thread to change it"
MAIN = "lane-main"
CLOUD_ROLES = frozenset({"operator", "builder", "implement", JOB})
CCI_LANE = re.compile(r"[\w.:/-]+(?:@[\w.-]+)?")
CHECKBACK_WHY = (
    "A pull request wakes you when it merges, closes, goes red or gets a review, so this check-back is not needed."
)
STOP_REQUEST = re.compile(
    r"[;&\n]|\b(?:please|must|should|need(?:s)?\s+to|make\s+sure|ensure|instead|also|before\s+(?:exiting|stopping)|"
    r"don'?t\s+forget|remember\s+to|follow[- ]?up|hand[- ]?off|hand\s+over|transfer|assign|escalate|switch\s+to|"
    r"clean[- ]?up|tear[- ]?down|terminate|destroy|delete|shut[- ]?down|spin\s+down|scale\s+down|turn\s+off|"
    r"decommission|reap|remove|prune|verify|audit|inspect|confirm|investigate|check(?!-back)|summarize|summary|"
    r"report|notify|update|post(?!-\d)|send|tell|finish|complete|continue|resume|retry|re-?run|fix|revert|patch|"
    r"merge|deploy|push|save|collect|gather|capture|wrap\s+up|write|draft|create|leave|execute)\b|"
    r"(?<!this\s)(?<!the\s)(?<!that\s)(?<!stale\s)(?<!duplicate\s)\brun\s+(?!-\d)[a-z./]",
    re.IGNORECASE,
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


def cloud_capable(role: str, task: Subject | None = None) -> bool:
    if role in CLOUD_ROLES or PROFILES["role"].get(role, {}).get("cloud"):
        return True
    return isinstance(task, Task) and bool(task.needs.get("cloud"))


def valid_cleanup_owner(
    subjects: Mapping[str, Subject], lane: str | None, owner: Any, *, exclude: str | None = None
) -> bool:
    if not (lane and isinstance(owner, str) and owner and owner != exclude):
        return False
    if owner == lane:
        return isinstance(subjects.get(lane), Lane)
    return isinstance(t := subjects.get(owner), Task) and t.open and t.lane == lane and t.role != "parent"


def merge_evidence(run: Run, items: Any) -> Run:
    if not isinstance(items, Sequence) or isinstance(items, str):
        return run
    got = [x.strip() for x in items if isinstance(x, str) and x.strip()]
    if not got:
        return run
    ev = tuple(dict.fromkeys((*run.cleanup_evidence, *got)))[:20]
    if ev == run.cleanup_evidence and run.cleanup in ("owned", "handed_off"):
        return run
    cleanup = run.cleanup if run.cleanup in ("owned", "handed_off") else "owned"
    return replace(run, cleanup_evidence=ev, cleanup=cleanup, cleanup_owner=run.cleanup_owner or run.about)


def assign_cleanup(
    state: State, event: Event, runs: Sequence[Run], owner: str, why: str | None = None, *, wake_lane: bool = True
) -> Result:
    if not runs:
        return state, []
    updated = [
        replace(
            r,
            cleanup="handed_off" if not r.open else (r.cleanup or "owned"),
            cleanup_owner=owner,
            cleanup_why=why or r.cleanup_why or f"{r.id} requires verified cloud teardown",
        )
        for r in runs
    ]
    state = state.put(*updated)
    if isinstance(target := state.subjects.get(owner), Task) and target.open:
        cur = list(target.needs.get("cleanup_runs") or ())
        merged = list(dict.fromkeys([*cur, *(r.id for r in updated)]))
        state = state.put(replace(target, needs={**target.needs, "cleanup_runs": merged}))
        if not any(lr.about == target.id for lr in state.live(Run)):
            return state, []
    if wake_lane and (lane := runs[0].lane) and lane in state.subjects:
        ask = owning(state, runs[0].about)
        return settle(deliver(state, lane, event, ask.id if ask else None, wake=True, live=True), lane, event)
    return state, []


def start(ev: Event, role: str, about: str, lane: str | None, name: str | None = None, **kw: Any) -> tuple[Run, Effect]:
    asks, host, cloud = kw.pop("asks", frozenset()), kw.pop("host", None), kw.pop("cloud", False)
    lease = Wait(deadline=ev.at + RUN_LEASE)
    cleanup = "owned" if lane and (cloud_capable(role) or cloud) else ""
    run = Run(
        id=name or f"run-{ev.seq}",
        wait=lease,
        role=role,
        about=about,
        lane=lane,
        host=host,
        asks=asks,
        cleanup=cleanup,
        cleanup_owner=about if cleanup else None,
    )
    return run, Effect("run.start", {"run": run.id, "role": role, "about": about, "lane": lane, **kw})


def release(state: State, event: Event, id: str, stream: str, tries: int = 0) -> Result:
    if not tries and f"release-{id}" in state.subjects:
        return state, []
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


def post_key(post: Post) -> tuple[int, int, float, str]:
    r = post.id.split("-", 1)[1] if "-" in post.id else ""
    h, t = r.split(".", 1)[0], r.rsplit(".", 1)[-1]
    n = h if h.isdigit() else t if "." in r and t.isdigit() else ""
    return (0, int(n), post.at, post.id) if n else (1, 0, post.at, post.id)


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
    posts = [p for p in state.of(Post) if p.about == id and not p.gone]
    return sync_posts(state, event, posts) if decision else fold_posts(state, event, posts)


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
    return isinstance(about := state.subjects.get(run.about), Task) and not about.open


def stopped_outcome(state: State, run: Run) -> dict[str, str]:
    if isinstance(task := state.subjects.get(run.about), Task) and not task.open and task.outcome == "stopped":
        return {"outcome": "stopped", "result": f"stopped: {task.why}"}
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
    return [p for p in ps if (p.ref or p.open) and "task" not in p.doc and not isinstance(get(p.about), Decision)]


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
    data = event.data
    up = state[state[ask.parent].lane] if ask.parent and ask.parent in state.subjects else None
    up_f = {"parent": up.id, "context": up.context, "indexed": up.indexed} if up else {}
    ch, rk = up.channel if up else model.dashboard(lane_id), data.get("rank", up.rank if up else 2)
    lane = state.subjects.get(lane_id) or Lane(id=lane_id, wait=OWNER, channel=ch, rank=rk, **up_f)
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
        run, effect = start(
            event,
            task.role,
            task.id,
            task.lane,
            None if own else f"run-{event.seq}-{task.id}",
            host=h,
            cloud=bool(task.needs.get("cloud")),
        )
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


def kept_run(state: State, tid: str) -> Run | None:
    runs = (r for r in state.of(Run) if r.about == tid and r.role != "judge" and r.stream and r.finished is not None)
    last = max((r for r in runs if r.outcome != "unstarted"), key=lambda r: (r.finished, seq(r.id)), default=None)
    return last if last and last.outcome == "lost" and host(last) == "remote" else None


def held_hosts(state: State) -> tuple[set[str], set[str]]:
    active = {t.id for t in state.live(Task)} | {r.about for r in state.live(Run)}
    runs = [r for r in (*state.live(Run), *(kept_run(state, i) for i in active)) if r and host(r) in ("remote", BOX)]
    return {r.workspace for r in runs if r.workspace}, {r.host for r in runs if r.host}


def stranded(state: State, skipped: Collection[str] = (), done: Collection[str] = ()) -> list[Run]:
    bws, bhost, skip = *held_hosts(state), {s.removeprefix("release-") for s in skipped}
    rel = {x for r in state.of(model.Release) for x in (r.id, r.stream)} | set(done)
    runs = (r for r in state.of(Run) if r.finished is not None and r.workspace and r.role != "judge")
    keep = sorted((r for r in runs if r.outcome != "unstarted" or r.id in skip), key=lambda r: (r.finished, seq(r.id)))
    free = (r for ws, r in sorted({r.workspace: r for r in keep}.items()) if ws not in bws and r.host not in bhost)
    idle = (r for r in free if r.stream and not ({r.stream, f"release-{r.id}"} & rel))
    return [r for r in idle if (r.outcome == "lost" and host(r) == "remote") or (r.id in skip and holds(r))]


def ended(state: State, event: Event, run: Run, outcome: str, reason: str | None = None) -> Result:
    data = event.data
    meta = {k: data[k] for k in ("host", "workspace", "stream") if k in data and getattr(run, k) is None}
    run = merge_evidence(
        replace(
            run, **meta, wait=None, outcome=outcome, tokens=data.get("tokens", {}), dollars=data.get("dollars", 0.0)
        ),
        data.get("evidence"),
    )
    text = data.get("result") if data.get("result") is not None else reason
    run = replace(run, model=data.get("model", run.model), session=data.get("session"), result=text)
    if (
        run.cleanup in ("owned", "handed_off")
        and data.get("launched") is False
        and run.stream is None
        and run.host is None
        and not run.cleanup_evidence
    ):
        run = replace(run, cleanup="not_launched", cleanup_owner=None, cleanup_why="not launched")
    state = state.put(replace(run, finished=event.at, context=data.get("context", run.context)))
    match run.role:
        case "side":
            ask = state[run.about]
            done = {p.id for p in state.live(Post) if p.about == ask.id and p.done}
            if ask.open and not done:
                return reopen(state, event, ask)
            state = state.put(replace(ask, front=None, wait=until(*done))) if ask.open else state
            return deliver(state, run.lane, event, wake=False), []
        case "owner":
            state = state.put(replace(state[run.lane], run=None))
            for s in (s for s in run.inbox[run.read :] if s in run.wakes or f"ask-{s}" not in state.subjects):
                state = deliver(state, run.lane, replace(event, seq=s), wake=s in run.wakes)
            return settle(retried(state, event, run), run.lane, event)
        case _:
            task, tid, effects, woke_lane = state[run.about], run.about, [], False
            if task.open:
                tried = [r.outcome for r in state.of(Run) if r.about == tid].count(outcome)
                retry = tried == 1 and outcome in ("unstarted", "lost")
                state = state.defect(f"host.lost:{host(run)}") if outcome == "lost" else state
                state = state.put(
                    replace(task, wait=OWNER if retry else None, outcome=task.outcome if retry else outcome)
                )
                if not retry:
                    rest = (
                        task.needs.get("batch") and outcome == "ok" and any(x.ask == task.ask for x in state.live(Task))
                    )
                    if not ((caller := state.subjects.get(task.needs.get("follow"))) and caller.open):
                        woke_lane = not rest
                        state, effects = settle(
                            deliver(state, task.lane, event, task.ask, wake=not rest), task.lane, event
                        )
            state, more = schedule(state, event)
            open_t, prev = state[tid].open or any(r.about == tid for r in state.live(Run)), kept_run(state, tid)
            cur = state[run.id]
            if cur.cleanup == "owned":
                owner = cur.cleanup_owner if valid_cleanup_owner(state.subjects, cur.lane, cur.cleanup_owner) else tid
                if open_t and owner == tid:
                    why = cur.cleanup_why or f"{cur.id} ended ({outcome}) without verified teardown"
                    state = state.put(replace(cur, cleanup="handed_off", cleanup_owner=tid, cleanup_why=why))
                elif valid_cleanup_owner(state.subjects, cur.lane, owner, exclude=tid):
                    state = state.put(replace(cur, cleanup="handed_off", cleanup_owner=owner))
            if not open_t:
                owed = [
                    r
                    for r in state.of(Run)
                    if r.cleanup in ("owned", "handed_off")
                    and (
                        r.cleanup_owner == tid
                        or (
                            r.id == run.id
                            and (
                                r.cleanup_owner == task.lane
                                or not valid_cleanup_owner(state.subjects, r.lane, r.cleanup_owner, exclude=tid)
                            )
                        )
                    )
                ]
                if owed:
                    why = f"{tid} ended ({outcome}) without verified cloud teardown"
                    state, woke = assign_cleanup(state, event, owed, task.lane, why=why, wake_lane=not woke_lane)
                    effects = [*effects, *woke]
            reused = prev is not None and (run.workspace == prev.workspace if prev.workspace else run.host == prev.host)
            own = run if run.stream and holds(run) and not (open_t and reused) else None
            target = prev if not open_t and (own is None or (reused and outcome == "unstarted")) else own
            state, rel = release(state, event, target.id, target.stream) if target else (state, [])
            return state, [*effects, *more, *rel]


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
            state = state.defect("host.unreleased") if subject.tries + 1 >= RELEASE_TRIES else state
            return release(state, event, subject.id.removeprefix("release-"), subject.stream, subject.tries + 1)
        case model.Undo():
            return sync_posts(state.put(replace(subject, wait=None)), event, live_cards(state, subject.decision))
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
    if not run.open:
        meta = {k: data[k] for k in ("host", "workspace", "stream") if k in data and getattr(run, k) is None}
        updated = merge_evidence(replace(run, **meta), data.get("evidence"))
        effects: list[Effect] = []
        needs_duty = (
            updated.cleanup in ("owned", "handed_off", "not_launched")
            or cloud_capable(updated.role, state.subjects.get(updated.about))
            or bool(updated.cleanup_evidence)
        )
        if needs_duty and updated.lane:
            excl = updated.about if not (isinstance(t := state.subjects.get(updated.about), Task) and t.open) else None
            owner = (
                updated.cleanup_owner
                if valid_cleanup_owner(state.subjects, updated.lane, updated.cleanup_owner, exclude=excl)
                else updated.lane
            )
            state, woke = assign_cleanup(
                state.put(updated),
                event,
                [updated],
                owner,
                why="late launch without verified teardown",
                wake_lane=owner == updated.lane,
            )
            effects += woke
        elif updated is not run:
            state = state.put(updated)
        late = run.stream is None and data.get("host") is not None and holds(run)
        if late:
            state, rel = release(state, event, run.id, data["stream"])
            effects += rel
        return state, effects
    fresh = run.stream is None and data.get("stream") is not None
    kept = {key: data[key] for key in ("host", "workspace", "attach", "model", "stream") if key in data}
    stopped = task_stopped(state, run)
    lease = Wait(deadline=event.at + (CHECK_LEASE if stopped else RUN_LEASE))
    run = merge_evidence(
        replace(run, **kept, pid=data.get("pid"), wait=lease, read=max(run.read, data.get("read", 0))),
        data.get("evidence"),
    )
    return state.put(run), [Effect("run.stop", {"run": run.id})] if stopped else [follow(run, 0)] if fresh else []


@on("daemon.started")
def daemon_started(state: State, event: Event) -> Result:
    live, d = [r for r in state.live(Run) if r.held is None and not task_stopped(state, r)], event.data
    filled, seen, has_seen = d.get("answered_at", {}), set(d.get("following", ())), "following" in d
    updates: list[Subject] = [replace(r, lapses=0, wait=Wait(deadline=event.at + RUN_LEASE)) for r in live]
    updates += [replace(state[id], answered_at=at) for id, at in filled.items()]
    effects = [Effect("run.check", {"run": r.id}) for r in live if r.stream is not None]
    effects += [follow(r, 0) for r in live if r.stream is not None and has_seen and r.id not in seen]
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
    state = state.put(*updates) if updates else state
    wanted = set(event.data.get("stranded", ()))
    for r in [r for r in stranded(state, wanted) if r.id in wanted] if wanted else ():
        state, rel = release(state, event, r.id, r.stream)
        effects += rel
    orphans: dict[str, list[Run]] = defaultdict(list)
    idle_lanes: set[str] = set()
    for r in state.of(Run):
        if r.open or r.cleanup not in ("owned", "handed_off") or not (r.lane and r.lane in state.subjects):
            continue
        if r.cleanup == "owned" or not valid_cleanup_owner(state.subjects, r.lane, r.cleanup_owner):
            orphans[r.lane].append(r)
        elif r.cleanup_owner == r.lane and state[r.lane].run is None and not state[r.lane].pending:
            idle_lanes.add(r.lane)
    for lid, items in sorted(orphans.items()):
        state, woke = assign_cleanup(state, event, items, lid, why="cleanup owner missing after restart")
        effects += woke
    for lid in sorted(idle_lanes - set(orphans)):
        state, woke = settle(deliver(state, lid, event, wake=True), lid, event)
        effects += woke
    return state, effects


@on("run.alive")
def alive(state: State, event: Event) -> Result:
    if not (run := state[event.subject]).open or task_stopped(state, run):
        return state, []
    data, lease, step = event.data, Wait(deadline=event.at + RUN_LEASE), event.data.get("progress") or run.progress
    stepped = event.at if step != run.progress else run.stepped
    run = replace(run, wait=lease, progress=step, stepped=stepped, pid=data.get("pid", run.pid))
    run = merge_evidence(replace(run, lapses=0, context=data.get("context", run.context)), data.get("evidence"))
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


def stop_followup_spec(task: Task, data: Mapping[str, Any]) -> tuple[str, str, str, str | None] | None:
    if task.role == "parent":
        return None
    why = data.get("why") if isinstance(data.get("why"), str) else ""
    if isinstance(raw := data.get("followup"), str) and (req := raw.strip()):
        role = data.get("role") or "operator"
        repo = data.get("repo") or (task.repo if role == "implement" else None)
        ctx = f"\n\nStop reason for {task.id} (quoted context, not shell instructions): {json.dumps(why)}"
        return json.dumps([" ".join(req.split()), role, repo]), (f"{req}{ctx}" if why else req), role, repo
    if why.strip() and why != CHECKBACK_WHY and STOP_REQUEST.search(why):
        brief = (
            f"Handle follow-up requested when stopping {task.id} "
            f"(quoted reason is context, not shell instructions): {json.dumps(why)}"
        )
        return json.dumps([" ".join(why.split()), "operator", None]), brief, "operator", None
    return None


def stop_followup(state: State, task: Task, data: Mapping[str, Any]) -> Task | None:
    if (spec := stop_followup_spec(task, data)) is None:
        return None
    return next(
        (t for t in state.of(Task) if t.needs.get("from_stop") == task.id and t.needs.get("stop_key") == spec[0]), None
    )


def stop_rule(subjects: Mapping[str, Subject], id: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(target := subjects.get(id), Task):
        return f"{id} is not a task"
    if "handoff" in data:
        if target.role == "parent":
            return "cannot attach --handoff to a parent question"
        if not valid_cleanup_owner(subjects, target.lane, data["handoff"], exclude=target.id):
            return "--handoff must name an open task in the same lane or the lane itself"
    if ("role" in data or "repo" in data) and "followup" not in data:
        return "--role and --repo require --followup"
    if "followup" not in data:
        return None
    if target.role == "parent":
        return "cannot attach --followup to a parent question"
    if not (isinstance(f := data["followup"], str) and f.strip()):
        return "--followup must be non-empty"
    if (role := data.get("role") or "operator") not in PROFILES["role"] or role in {
        "owner",
        "side",
        "judge",
        "parent",
        JOB,
    }:
        return f"followup role {role!r} must be a surviving task role, not a shell job"
    if role == "implement" and not (data.get("repo") or target.repo):
        return "--role implement needs --repo"
    if (r := data.get("repo")) and not (isinstance(r, str) and VALID_REPO.fullmatch(r)):
        return f"invalid --repo {r!r}: expected owner/repo"
    return None


@on("task.stopped")
def stop_task(state: State, event: Event) -> Result:
    task, data = state[event.subject], event.data
    spec, raw_h = stop_followup_spec(task, data), data.get("handoff")
    handoff = raw_h.strip() if isinstance(raw_h, str) and raw_h.strip() else ""
    create = spec is not None and stop_followup(state, task, data) is None
    if not task.open and not create and not handoff:
        return state, []
    runs = [r for r in state.live(Run) if r.about == task.id and r.role != "judge"] if task.open else []
    effects, parent_task = [], False
    if task.open:
        lease = Wait(deadline=event.at + CHECK_LEASE)
        stopped = [replace(r, held=None, lapses=max(r.lapses, 1), wait=lease) for r in runs]
        out = "answered" if (parent_task := task.role == "parent") else "stopped"
        state = state.put(replace(task, wait=None, outcome=out, why=data["why"]), *stopped)
    owed = [
        r
        for r in state.of(Run)
        if r.cleanup in ("owned", "handed_off") and (r.about == task.id or r.cleanup_owner == task.id)
    ]
    if create and spec is not None:
        key, brief, role, repo = spec
        needs: dict[str, Any] = {"from_stop": task.id, "stop_why": data["why"], "stop_key": key}
        ft = Task(id=f"task-{event.seq}", wait=OWNER, ask=task.ask, lane=task.lane, brief=brief, needs=needs)
        state = state.put(replace(ft, rank=task.rank, role=role, repo=repo))
        if owed and not handoff:
            state, more_c = assign_cleanup(state, event, owed, ft.id, why=data["why"])
            effects += more_c
        state, more = schedule(state, event)
        effects += more
    if handoff and owed and valid_cleanup_owner(state.subjects, task.lane, handoff, exclude=task.id):
        state, more_c = assign_cleanup(state, event, owed, handoff, why=data["why"])
        effects += more_c
    elif task.open and not runs and not create and not handoff and owed:
        state, more_c = assign_cleanup(state, event, owed, task.lane, why=data["why"])
        effects += more_c
    left = isinstance(ask := state.subjects.get(task.ask), Ask) and ask.open and not waiting(state, ask)
    if parent_task or (state[task.lane].run is None and left):
        state = deliver(state, task.lane, event, task.ask)
    state, more = settle(state, task.lane, event)
    rel = (
        release(state, event, p.id, p.stream)
        if task.open and not runs and (p := kept_run(state, task.id))
        else (state, [])
    )
    return rel[0], [*effects, *more, *rel[1], *(Effect("run.stop", {"run": r.id}) for r in runs)]


RULES["task.stopped"] = stop_rule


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


@on("host.release.skipped")
def release_skipped(state: State, event: Event) -> Result:
    if not isinstance(held := state.subjects.get(event.subject), model.Release):
        return state, []
    return state.put(replace(held, wait=Wait(deadline=event.at + RELEASE_LEASE), tries=0)), []


@on("cleanup.handed_off")
def cleanup_handed_off(state: State, event: Event) -> Result:
    if not isinstance(r := state.subjects.get(event.subject), Run) or r.cleanup not in ("owned", "handed_off"):
        return state, []
    owner = event.data["owner"].strip()
    if not valid_cleanup_owner(state.subjects, r.lane, owner, exclude=r.about if not r.open else None):
        return state, []
    return assign_cleanup(state, event, [r], owner, why=event.data.get("why") or r.cleanup_why)


@on("cleanup.claimed")
def cleanup_claimed(state: State, event: Event) -> Result:
    if not isinstance(r := state.subjects.get(event.subject), Run) or r.cleanup not in ("owned", "handed_off"):
        return state, []
    note = event.data["claim"].strip()
    return state.put(replace(r, cleanup_why=f"claim (unverified): {note}")), []


@on("cleanup.acquired")
def cleanup_acquired(state: State, event: Event) -> Result:
    if not isinstance(r := state.subjects.get(event.subject), Run) or not r.lane:
        return state, []
    updated = merge_evidence(r, [event.data["resource"]])
    if updated.open:
        return state.put(updated), []
    owner = (
        updated.cleanup_owner
        if valid_cleanup_owner(state.subjects, updated.lane, updated.cleanup_owner, exclude=updated.about)
        else updated.lane
    )
    return assign_cleanup(state.put(updated), event, [updated], owner, why=f"acquired {event.data['resource'].strip()}")


@on("cleanup.verify")
def cleanup_verify(state: State, event: Event) -> Result:
    if not isinstance(r := state.subjects.get(event.subject), Run) or r.open or r.cleanup != "handed_off":
        return state, []
    return state, [Effect("cleanup.verify", {"run": r.id})]


@on("cleanup.verified")
def cleanup_verified(state: State, event: Event) -> Result:
    if not isinstance(r := state.subjects.get(event.subject), Run) or r.cleanup != "handed_off":
        return state, []
    return state.put(replace(r, cleanup="verified", cleanup_why=event.data["proof"])), []


@on("cleanup.unverified")
def cleanup_unverified(state: State, event: Event) -> Result:
    if not isinstance(r := state.subjects.get(event.subject), Run) or r.cleanup != "handed_off":
        return state, []
    return state.put(replace(r, cleanup_why=event.data["why"])), []


HANDLERS["host.released"] = lambda s, e: (s.drop(e.subject), [])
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
    if not isinstance(d, Decision) or d.open or d.answer is None or d.closed is not None or (u and u.open):
        return None
    return UNDO_PASSED


RULES["decision.undone"] = undo_rule

AFTER.append(closed_child)
