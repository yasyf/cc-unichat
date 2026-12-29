from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import asdict, replace
from typing import Any

from . import hosts, model, pi, prcard
from .doc import Change, Doc, DocError, patch_decide, patch_field
from .hosts import JOB, META, blockers, boxed, capped, deps, host, queued, reachable, run_fenced, running, seq
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Hold, Lane, Post, Run, State, Subject, Task, Wait, until

JUDGE_LEASE, RUN_LEASE, CHECK_LEASE, HEARTBEAT_LIMIT, HOLD_MAX = 20.0, 600.0, 60.0, 3, 86400.0
PUBLISH_LEASE, PUBLISH_TRIES, RELEASE_LEASE, RELEASE_TRIES, UNDO_WINDOW, WARM_BOX = 30.0, 3, 120.0, 3, 600.0, 900.0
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
RULES: dict[str, Callable[[model.Subjects, str, Mapping[str, Any]], str | None]] = {}
CCI_CURSOR: list[Callable[[State, str, int], State | None]] = []


def _cci_pos(data: Mapping[str, Any]) -> tuple[str, int] | None:
    pos = data.get("_cci")
    if isinstance(pos, list | tuple) and len(pos) == 2 and isinstance(pos[0], str) and type(pos[1]) is int and pos[1] >= 0:
        return pos[0], pos[1]
    return None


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
        if (cci_pos := _cci_pos(event.data)) is not None and CCI_CURSOR[0](current, *cci_pos) is None:
            return replace(state, seq=event.seq), []
        new, effects = applied(current, event)
        if cci_pos is not None and (moved := CCI_CURSOR[0](new, *cci_pos)) is not None:
            new = moved
        lid = lane_of(new, event.subject) or lane_of(new, event.data.get("run") or "")
        if (line := event.data.get("ledger")) and isinstance(lane := new.subjects.get(lid or ""), Lane):
            new = new.put(replace(lane, ledger=(*lane.ledger, line)))
    except Exception as error:
        missed = event.kind == "decision.undone" and isinstance(error, PermissionError)
        new, effects = (state if missed else state.defect(f"{event.kind}:{type(error).__name__}")), []
    for after in AFTER:
        new, effects = after(state, new, event, effects)
    new = sync_lanes(state, handoff_box(new, effects))
    return replace(new, seq=event.seq), effects


def start(ev: Event, role: str, about: str, lane: str | None, name: str | None = None, **kw: Any) -> tuple[Run, Effect]:
    asks, host, lease = kw.pop("asks", frozenset()), kw.pop("host", None), Wait(deadline=ev.at + RUN_LEASE)
    run = Run(id=name or f"run-{ev.seq}", wait=lease, role=role, about=about, lane=lane, host=host, asks=asks)
    return run, Effect("run.start", {"run": run.id, "role": role, "about": about, "lane": lane, **kw})


def release(state: State, event: Event, id: str, stream: str, tries: int = 0, after: float | None = None) -> Result:
    due = Wait(deadline=event.at + RELEASE_LEASE if after is None else after)
    held = model.Release(id=f"release-{id}", wait=due, stream=stream, tries=tries, release_after=after)
    return state.put(held), [Effect("host.release", {"release": held.id, "stream": stream})] if after is None else []


def held_workspaces(state: State) -> set[str]:
    held: set[str] = set()
    for s in state.active.values():
        if not s.open:
            continue
        if isinstance(s, Run) and s.workspace:
            held.add(s.workspace)
        elif isinstance(s, Task) and not lane_stopped(state, s.lane) and (rids := state.linked("run_of", s.id)):
            runs = [state[rid] for rid in rids]
            lost = [
                r for r in runs
                if r.workspace and r.outcome == "lost" and r.stream and r.released is not True
                and host(r) == "remote" and not run_fenced(state, r)
            ]
            if lost:
                latest = max((seq(o.id) for o in runs if o.workspace and o.outcome != "lost"), default=-1)
                held.update(r.workspace for r in lost if r.workspace and seq(r.id) >= latest)
    return held


def workspace_held(state: State, ws: str | None) -> bool:
    return bool(ws) and ws in held_workspaces(state)


def keep_box(state: State, r: Subject | None) -> bool:
    if not (isinstance(r, Run) and r.driver == pi.DRIVER and r.outcome in ("ok", "failed") and r.session):
        return False
    prof = hosts.PROFILES["role"].get(r.role, {})
    review = isinstance(t := state.subjects.get(r.about), Task) and t.needs.get("node") == "review"
    return not lane_stopped(state, lane_of_run(state, r)) and prof.get("resume", True) and not review


def releasing_workspaces(state: State, *, active: bool = False) -> set[str]:
    live = (x.id.removeprefix("release-") for x in state.live(model.Release) if not active or x.release_after is None)
    return {r.workspace for id in live if isinstance(r := state.subjects.get(id), Run) and r.workspace}


PiPool = tuple[dict[str, list[Run]], dict[tuple[str, str | None, str], list[Run]], set[str]]


def pi_pool(state: State, *, warm: bool = False) -> PiPool:
    unavail = releasing_workspaces(state, active=warm) | held_workspaces(state)
    by_about: defaultdict[str, list[Run]] = defaultdict(list)
    by_ask: defaultdict[tuple[str, str | None, str], list[Run]] = defaultdict(list)
    for rid in state.linked("pi_kept", ""):
        if (r := state[rid]).workspace not in unavail:
            by_about[r.about].append(r)
            if isinstance(pt := state.subjects.get(r.about), Task) and not pt.needs.get("node"):
                by_ask[(pt.ask, pt.repo, pt.role)].append(r)
    return by_about, by_ask, unavail


def prior_pi(
    state: State, about: str, *, kept_only: bool = True, warm: bool = False, _pool: PiPool | None = None
) -> Run | None:
    if not isinstance(task := state.subjects.get(about), Task) or (kept_only and not state.linked("pi_kept", "")):
        return None

    def pick(runs: Iterable[Run]) -> Run | None:
        return max(runs, key=lambda r: (r.finished or 0.0, seq(r.id), -state.subjects.ordinal(r.id)), default=None)

    by_about, by_ask, unavail = (_pool or pi_pool(state, warm=warm)) if kept_only else ({}, {}, set())

    def of(tids: Iterable[str]) -> Run | None:
        if kept_only:
            return pick(r for tid in tids for r in by_about.get(tid, ()) if r.workspace not in unavail)
        return pick(
            r for tid in tids for rid in state.linked("run_of", tid)
            if (r := state[rid]).driver == pi.DRIVER and r.finished is not None
            and r.outcome in ("ok", "failed") and r.head
        )

    if same := of((task.id,)):
        return same
    if task.needs.get("node") is not None:
        return None
    after = {
        *task.after,
        *(w for d in task.after if isinstance(dt := state.subjects.get(d), Task) and (w := dt.needs.get("work"))),
    }
    dep_tids = [
        d for d in after
        if isinstance(pt := state.subjects.get(d), Task)
        and pt.repo == task.repo and pt.role == task.role and pt.needs.get("node") != "review"
    ]
    if dep := of(dep_tids):
        return dep
    if kept_only:
        return pick(r for r in by_ask.get((task.ask, task.repo, task.role), ()) if r.workspace not in unavail)
    ask_tids = state.linked("of_ask", task.ask) if task.ask else (t.id for t in state.of(Task) if t.ask == task.ask)
    return of(
        tid for tid in ask_tids
        if isinstance(pt := state.subjects.get(tid), Task)
        and pt.repo == task.repo and pt.role == task.role and not pt.needs.get("node")
    )


def handoff_box(state: State, effects: list[Effect]) -> State:
    starts = [
        (eff.data["run"], eff.data["about"])
        for eff in effects
        if eff.kind == "run.start"
        and (prof := hosts.PROFILES["role"].get(role := eff.data["role"], {})).get("host") == "remote"
        and not state[eff.data["run"]].workspace
        and isinstance(task := state.subjects.get(eff.data["about"]), Task)
        and pi.is_pi(role, prof, task_model=task.model)
    ]
    warm_left = sum(1 for r in state.live(model.Release) if r.release_after is not None) if starts else 0
    if not warm_left or not state.linked("pi_kept", ""):
        return state
    pool = pi_pool(state, warm=True)
    for rid, about in starts:
        if not warm_left:
            break
        prior = prior_pi(state, about, warm=True, _pool=pool)
        if prior and prior.workspace and keep_box(state, prior):
            rel = state.subjects.get(f"release-{prior.id}")
            if isinstance(rel, model.Release) and rel.release_after is not None:
                nxt = replace(
                    state[rid], host=prior.host, workspace=prior.workspace, session=prior.session, driver=pi.DRIVER
                )
                state = state.drop(rel.id).put(nxt)
                pool[2].add(prior.workspace)
                warm_left -= 1
    return state


def release_runs(state: State, event: Event, run: Run, fence: int, drain: bool) -> Result:
    targets = [run] if run.stream is not None and boxed(run) else []
    if run.stream is None and run.workspace and boxed(run):
        owned = (r for r in state.of(Run) if r.workspace == run.workspace and r.stream and r.released is False)
        targets += sorted(owned, key=lambda r: (r.finished or 0.0, seq(r.id)), reverse=True)
    if drain and seq(run.id) >= fence and host(run) == "remote":
        live = any(r.about == run.about and r.role != "judge" and seq(r.id) >= fence for r in state.live(Run))
        prev = (
            ()
            if live
            else (r for i in state.linked("run_of", run.about) if (r := state[i]).outcome == "lost" and r.stream)
        )
        prev = (r for r in prev if not r.open and r.workspace and r.released is not True and seq(r.id) >= fence)
        targets += sorted(prev, key=lambda r: (r.finished or 0.0, seq(r.id), r.id), reverse=True)
    seen, effects = releasing_workspaces(state) if targets else set(), []
    for t in targets:
        if t.stream and f"release-{t.id}" not in state.subjects and t.workspace not in seen:
            if t.workspace and (seen.add(t.workspace) or workspace_held(state, t.workspace)):
                state = state.put(replace(state[t.id], released=False))
            else:
                due = (event.at if t.finished is None else t.finished) + WARM_BOX
                warm = t.workspace and run.outcome != "lost" and keep_box(state, t) and due > event.at
                state = state.put(replace(state[t.id], released=False)) if warm else state
                state, one = release(state, event, t.id, t.stream, after=due if warm else None)
                effects += one
    return state, effects


def publish(state: State, event: Event, post: Post) -> Result:
    fresh = {"tries": min(post.tries, 1), "returned": ()} if not post.open else {}
    post = replace(post, wait=Wait(deadline=event.at + PUBLISH_LEASE), **fresh)
    return state.put(post), [Effect("publish", {"post": post.id})]


def advise(state: State, event: Event) -> State:
    sub = state.subjects.get(event.subject)
    lane_id = getattr(sub, "lane", None) or (lane_of(state, sub.about) if hasattr(sub, "about") else None)
    if not event.data.get("note") or not lane_id or lane_id not in state.subjects:
        return state
    return deliver(state, lane_id, event, wake=False, live=isinstance(sub, Task))


def owning(state: State, id: str) -> Ask | None:
    subject = state.subjects.get(id)
    ask = subject if isinstance(subject, Ask) else state.subjects.get(getattr(subject, "ask", None) or "")
    return ask if isinstance(ask, Ask) else None


def drive_of(subjects: model.Subjects, id: str | None) -> Ask | None:
    match sub := subjects.get(id or ""):
        case Ask(mail=str()):
            return sub
        case Ask(parent=up, about=about, lane=lane):
            for cand in (up, getattr(subjects.get(about or ""), "ask", None), lane):
                if cand and (found := drive_of(subjects, cand)) is not None:
                    return found
        case Decision(ask=up, lane=lane):
            return drive_of(subjects, up or lane)
        case Task(ask=up) | Run(about=up):
            return drive_of(subjects, up)
        case Lane(id=lane):
            if isinstance(subjects, model.Subjects):
                drives = ((a, subjects.ordinal(i)) for i in subjects.links.get(("ask_mail_any", ""), ()) if (a := subjects[i]).lane == lane)
            else:
                drives = ((a, n) for n, a in enumerate(subjects.values()) if isinstance(a, Ask) and a.mail and a.lane == lane)
            return max(drives, key=lambda p: (p[0].open, seq(p[0].id), -p[1]), default=(None, 0))[0]
    return None


def drive_named(subjects: model.Subjects, ref: str) -> Ask | None:
    if (found := drive_of(subjects, ref)) is not None:
        return found
    drives = (a for i in subjects.links.get(("ask_mail_any", ""), ()) if (a := subjects[i]).mail == ref)
    return max(drives, key=lambda a: (a.open, seq(a.id), -subjects.ordinal(a.id)), default=None)


def drive_mail(ask_id: str) -> dict[str, str]:
    return {"mail": f"ccu-{ask_id}", "operator": "operator"}


def mail(drive: Ask, about: str, lane: str, text: str, **extra: str) -> Effect:
    box = {"mail": drive.mail, "operator": f"{drive.operator}@{drive.mail}"}
    return Effect("operator.tell", {"about": about, "lane": lane, "text": text} | box | extra)


def lane_of(state: State, id: str) -> str | None:
    subject = state.subjects.get(id)
    return subject.id if isinstance(subject, Lane) else getattr(subject, "lane", None)


def drive_lane(state: State, id: str) -> str | None:
    return lane_of(state, id) or lane_of(state, getattr(state.subjects.get(id), "about", None) or "")


def lane_of_run(state: State, run: Run) -> str | None:
    return run.lane or lane_of(state, run.about)


def lane_stopped(state: State, id: str | None) -> bool:
    return bool(id and isinstance(ln := state.subjects.get(id), Lane) and ln.stopped is not None)


def lane_inactive(state: State, id: str | None) -> bool:
    return bool(id and isinstance(ln := state.subjects.get(id), Lane) and (ln.stopped, ln.paused) != (None, None))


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
    src = permalink(ask.source, True) if ask.source.startswith((WEB, "https://")) else None
    targets = {ask.id, *state.linked("of_ask", ask.id)}
    pages = {gid for t in targets for gid in state.linked("page_about", t)}
    about = targets | set(state.linked("ask_parent", ask.id)) | set(state.linked("lane_parent", ask.id)) | pages
    for pid in {i for t in about for i in state.linked("post_ok", t)}:
        p = state[pid]
        if not p.gone and (p.ref or p.open) and (src is None or permalink(p.ref or p.to, True) == src):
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
    own = {t for t in (about, under) if t and not isinstance(get(t), Lane)} - ({ask.id} if ask else set())
    targets = own | ({ask.id} if ask else set())
    posts = (state[i] for t in targets for k in ("post_ok", "post_ret") for i in state.linked(k, t))
    ok_p = (p for p in posts if p.channel == ch and not (p.to or p.gone or p.folded))
    roots = sorted((p for p in ok_p if (p.ref or "").startswith((WEB, "https://")) and is_root(p)), key=post_key)[::-1]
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


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=sorted).encode()).hexdigest()


def redraw(state: State, event: Event, about: str, doc: Mapping[str, Any] | None = None) -> Result:
    effects, sub = [], state.subjects.get(about)
    pids = sorted((*state.linked("post_ok", about), *state.linked("post_ret", about)), key=state.subjects.ordinal)
    posts = [p for pid in pids if not ((p := state[pid]).draft or p.gone) and (p.ref or not p.folded)]
    for p in posts:
        drawn = p
        if doc is not None:
            if isinstance(sub, Decision) and not is_card(drawn, sub):
                continue
            tail = [b for b in drawn.doc["blocks"] if b.get("kind") == "status"]
            drawn = replace(drawn, doc={**doc, "blocks": [*doc["blocks"], *tail]})
        if doc is None or drawn.ref:
            state, more = publish(state, event, drawn)
            effects += more
        elif drawn.open and drawn.doc != p.doc:
            state = state.put(replace(drawn, drawn=digest(drawn.doc)))
    return state, effects


def replace_card(state: State, event: Event, dec: Decision, doc: Mapping[str, Any], in_place: bool = False) -> Result:
    state = state.put(dec := replace(dec, doc=doc))
    cards = [p for p in decision_cards(state.subjects, dec) if not p.draft]
    pool = [p for p in cards if is_root(p)] or (cards if in_place else [])
    keep = max(pool, key=lambda p: (bool(p.ref or p.open), post_key(p))) if pool else None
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
    if decision and not lane_stopped(state, s.lane):
        state, fenced = fence_dependents(state, event, (id,), reopen=True)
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
    keep = isinstance(a := state[post.about], Decision) and a.open and is_card(post, a)
    if post.folded or post.gone or (post.ref and not keep):
        return state.put(replace(post, wait=None)), []
    state = state.put(replace(post, wait=None, returned=post.returned if post.ref else tuple(why)))
    ask, lane = owning(state, post.about), lane_of(state, post.about)
    if ask and ask.lane in state.subjects and (ask.open or (post.done and not post.ref)):
        return reopen(state, event, ask)
    return settle(deliver(state, lane, event), lane, event) if lane and lane in state.subjects else (state, [])


def reopen(state: State, event: Event, ask: Ask) -> Result:
    if lane_inactive(state, ask.lane):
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
    pending = about.pending if ev.seq in about.pending else (*about.pending, ev.seq)
    return state.put(replace(about, pending=pending, asks=about.asks | ({ask} if ask else set())))


def ask_kids(state: State, ask: Ask) -> list[Subject]:
    if not ask.open:
        return []
    get = state.subjects.get
    out: dict[str, Subject] = {i: s for i in state.linked("run_ask", ask.id) if (s := get(i)) is not None}
    out |= {i: s for i in state.linked("child", ask.id) if (s := get(i)) is not None}
    out |= {t.id: t for i in ask.wait.until if (t := get(i)) and t.open and not isinstance(t, Run)}
    return sorted(out.values(), key=lambda s: state.subjects.ordinal(s.id))


def waiting(state: State, ask: Ask) -> set[str]:
    return set(state.linked("child", ask.id))


def live_by(state: State, asks: Iterable[str] | None = None) -> tuple[dict[str, list[Subject]], set[str]]:
    raw, kids, seen = {}, {}, set()
    roots = (
        (a.id for a in state.live(Ask))
        if asks is None
        else (i for i in asks if isinstance(a := state.subjects.get(i), Ask) and a.open)
    )
    for stack in ([(aid, False)] for aid in roots):
        while stack:
            aid, done = stack.pop()
            if done:
                kids[aid] = raw[aid]
            elif aid not in seen:
                seen.add(aid)
                raw[aid] = own = ask_kids(state, state[aid])
                stack += [(aid, True), *((s.id, False) for s in own if isinstance(s, Ask) and s.id not in seen)]
    return kids, {aid for aid in kids if state.linked("heard", aid)}


def task_stopped(state: State, run: Run) -> bool:
    about = state.subjects.get(run.about)
    if (isinstance(about, Task) and not about.open) or run_fenced(state, run):
        return True
    if not lane_stopped(state, lane_of_run(state, run)):
        return False
    return not (isinstance(about, Task) and (about.ask, about.needs.get("item")) in hosts.teardowns(state, about.lane))


def stopped_outcome(state: State, run: Run) -> dict[str, str]:
    if isinstance(task := state.subjects.get(run.about), Task) and not task.open and task.outcome == "stopped":
        return {"outcome": "stopped", "result": f"stopped: {task.why}"}
    if task_stopped(state, run) and isinstance(ln := state.subjects.get(lane_of_run(state, run) or ""), Lane):
        return {"outcome": "stopped", "result": f"stopped: {ln.stopped}"} if ln.stopped is not None else {}
    return {}


def task_eta(needs: Mapping[str, Any]) -> float | None:
    return float(eta) if isinstance(eta := needs.get("eta"), int | float) and not isinstance(eta, bool) else None


def live_tasks(state: State, ask: Ask) -> list[Task]:
    ids = {ask.id} | {aid for aid in state.linked("ask_parent", ask.id) if state[aid].open}
    tids = {tid for aid in ids for tid in state.linked("ask", aid)}
    tasks = (state[tid] for tid in sorted(tids, key=state.subjects.ordinal))
    return [t for t in tasks if t.lane == ask.lane and t.wait.deadline is None and t.role != "parent"]


def owner_ask(state: State, ask: Ask) -> bool:
    return ask.parent is None and (ask.source == ask.id or ask.source not in state.subjects)


def updates_for(state: State, ask: Ask) -> list[Post]:
    get = state.subjects.get
    ps = (p for p in told(state, ask) if not (p.returned or p.draft or p.gone or p.id.endswith(".thread")))
    return [p for p in ps if (p.ref or p.open) and not isinstance(get(p.about), Decision)]


def told(state: State, ask: Ask) -> list[Post]:
    return [state[pid] for pid in sorted(state.linked("post_told", ask.id), key=state.subjects.ordinal)]


def unanswered(state: State, post: Post) -> list[Ask]:
    told = {getattr(s, k, None) for s in state.subjects.values() for k in ("ask", "parent")}
    at, told = permalink(post.to or post.ref, True), told | {p.about for p in state.of(Post) if not p.returned}
    return [a for a in state.live(Ask) if a.id not in told and permalink(a.source) and permalink(a.source, True) == at]


def settle(state: State, lane_id: str, event: Event) -> Result:
    """Wake the lane if it has news, then wait each ask on what is open under it, or on the owner once nothing is."""
    if lane_inactive(state, lane_id):
        return state, []
    lane, effects, updates = state[lane_id], [], []
    asks = [
        a for aid in sorted(state.linked("lane_ask", lane_id), key=state.subjects.ordinal) if (a := state[aid]).front is None
    ]
    started = lane.run is None and bool(lane.pending)
    if started:
        run_id = f"run-{event.seq}.{lane_id}" if f"run-{event.seq}" in state.subjects else f"run-{event.seq}"
        events = list(dict.fromkeys((*lane.held, *lane.pending)))
        run, effect = start(event, "owner", lane_id, lane_id, name=run_id, asks=lane.asks, events=events)
        lane, effects = replace(lane, run=run.id, pending=(), asks=frozenset(), held=()), [effect]
        updates.append(run)
    lw = until(lane.run) if lane.run else OWNER
    if started or lane.wait != lw:
        updates.append(replace(lane, wait=lw))
    run_set = (lane.run,) if lane.run else ()
    for ask in asks:
        kids = state.linked("child", ask.id)
        want = until(*kids, *run_set) if (kids or run_set) else OWNER
        if ask.wait != want:
            updates.append(replace(ask, wait=want))
    return (state.put(*updates) if updates else state), effects


def resident_lane(lane: Lane, live: Run | None = None) -> bool:
    owner = hosts.PROFILES["role"]["owner"]
    if owner.get("host") != "local":
        return False
    if live is not None and live.driver is not None:
        return live.driver == pi.DRIVER
    if lane.driver is not None:
        return lane.driver == pi.DRIVER
    return pi.is_resident("owner", owner, lane.model)


def advance_read(run: Run, consumed: Collection[int]) -> int:
    read, got = run.read, set(consumed)
    while read < len(run.inbox) and run.inbox[read] in got:
        read += 1
    return read


def mark_read(run: Run, new_read: int, at: float) -> Run:
    if new_read <= run.read:
        return run
    times = dict(run.read_at) | {str(s): at for s in run.inbox[run.read : new_read] if str(s) not in run.read_at}
    return replace(run, read=new_read, read_at=times)


def mail_origin(state: State, d: Decision, event: Event, *, wake_owner: bool = True) -> tuple[State, Run | None]:
    if not d.run or lane_stopped(state, d.lane):
        return state, None
    if not isinstance(o := state.subjects.get(d.run), Run) or not o.open or o.held is not None:
        return state, None
    if not hosts.DRIVE.get() and (od := drive_of(state.subjects, o.id)) is not None and (drv := drive_of(state.subjects, d.id)) is not None and od.id != drv.id:
        return state, None
    if lane_stopped(state, o.lane) if o.role == "owner" else task_stopped(state, o):
        return state, None
    inbox = o.inbox if event.seq in o.inbox else (*o.inbox, event.seq)
    wakes = o.wakes | ({event.seq} if wake_owner or o.role != "owner" else set())
    return (state if inbox == o.inbox and wakes == o.wakes else state.put(replace(o, inbox=inbox, wakes=wakes))), o


def _reopen_drive(state: State, lane_id: str, *, skip: str = "") -> tuple[State, Ask | None]:
    drv = drive_of(state.subjects, lane_id)
    if drv is None and (dr := hosts.DRIVE.get()) and isinstance(root := state.subjects.get(dr), Ask) and root.lane == lane_id:
        drv = root
    if drv is None or drv.id == skip or drv.open or drv.stopped is not None or drv.deleted:
        return state, None
    reopened = replace(drv, front=None, wait=OWNER)
    return state.put(reopened), reopened


def _early_replies(state: State, root_id: str, project: str | None, priorities: tuple[str, ...]) -> list[Ask]:
    return [
        replace(a, about=None, project=project, priorities=priorities)
        for i in sorted(state.linked("ask_about", root_id), key=seq)
        if isinstance(a := state.subjects.get(i), Ask) and a.open and a.lane is None
    ]


def route(state: State, event: Event, ask: Ask, lane_id: str) -> Result:
    data = event.data
    up = state[state[ask.parent].lane] if ask.parent and ask.parent in state.subjects else None
    up_f = {"parent": up.id, "context": up.context, "indexed": up.indexed} if up else {}
    ch, rk = up.channel if up else model.dashboard(lane_id), data.get("rank", up.rank if up else 2)
    lane = state.subjects.get(lane_id) or Lane(id=lane_id, wait=OWNER, channel=ch, rank=rk, **up_f)
    if data.get("channel") and lane.channel.startswith(WEB):
        lane = replace(lane, channel=data["channel"])
    proj, prios = data.get("project"), tuple(data.get("priorities", ()))
    ask = replace(ask, project=proj, priorities=prios)
    if lane.stopped is not None:
        if owner_ask(state, ask) and ask.source != ask.id:
            target = surviving_fallback(state, lane_id)
            scoped = bool(hosts.DRIVE.get()) or getattr(state.subjects.get("budget"), "scoped", False)
            if not scoped or (isinstance(tl := state.subjects.get(target), Lane) and tl.stopped is None and tl.paused is None):
                note = ask.brief or f"({lane_id} is stopped: {lane.stopped})"
                return route(state, event, replace(ask, brief=note), target)
        early = _early_replies(state, ask.id, proj, prios)
        done = [replace(a, lane=lane_id, front=None, wait=None, stopped=lane.stopped) for a in (ask, *early)]
        return state.put(lane, *done), []
    if lane.paused is None:
        state, _ = _reopen_drive(state, lane_id, skip=ask.id)
    early = _early_replies(state, ask.id, proj, prios)
    batch = (ask, *early)
    if lane.run and ask.source != ask.id and ask.source not in state.subjects:
        live, seqs = state[lane.run], [seq(a.id) for a in batch]
        inbox = (*live.inbox, *(s for s in seqs if s not in live.inbox))
        if resident_lane(lane, live):
            told = replace(live, inbox=inbox, wakes=live.wakes | set(seqs), asks=live.asks | {a.id for a in batch})
            steer = Effect("run.steer", {"run": live.id, "lane": lane_id, "seqs": seqs, "mode": "steer"})
            effs = [steer] if live.stream else []
            placed = [replace(a, lane=lane_id, front=None, wait=until(live.id)) for a in batch]
            return state.put(lane, told, *placed), effs
        extra_asks = {"asks": frozenset(a.id for a in early)} if early else {}
        run, effect = start(event, "side", ask.id, lane_id, events=seqs, fork=lane.run, **extra_asks)
        told = replace(live, inbox=inbox)
        placed = [replace(a, lane=lane_id, front=run.id, wait=until(run.id)) for a in batch]
        return state.put(lane, run, told, *placed), [effect]
    state = state.put(lane, *(replace(a, lane=lane_id, front=None, wait=OWNER) for a in batch))
    own = lane.run is not None and data.get("run") == lane.run
    for a in batch:
        state = deliver(state, lane_id, replace(event, seq=seq(a.id)) if early else event, a.id, wake=not own)
    return settle(state, lane_id, event)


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
    nt = replace(task, needs={**task.needs, **dict(needs), "fence_seq": event.seq}, **kw)
    state = state.drop(*held).put(nt, *stopped) if held else state.put(nt, *stopped)
    return state, [Effect("run.stop", {"run": r.id}) for r in active]


def fence_dependents(state: State, event: Event, roots: Collection[str], *, reopen: bool = True) -> Result:
    by_dep: dict[str, list[str]] = defaultdict(list)
    for t in state.of(Task):
        for d in deps(t):
            by_dep[d].append(t.id)
    effects: list[Effect] = []
    for tid in sorted(reachable(roots, by_dep.__getitem__) - set(roots), key=lambda i: (seq(i), i)):
        if reopen or state[tid].open:
            state, more = fence_task(state, event, state[tid])
            effects += more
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
    if "pending" in work.needs:
        state = state.put(replace(work, needs={k: v for k, v in work.needs.items() if k != "pending"}))
    effects: list[Effect] = []
    for child in [n for n in child_nodes(state, work, None if node == "work" else task.id) if n.open]:
        state, more = fence_task(state, event, child, close=outcome, why=why)
        effects += more
    return state, effects


def rework_or_fail(state: State, event: Event, node: Task, reason: str, failures: list[dict[str, Any]]) -> Result:
    if not isinstance(work := state.subjects.get(node.needs.get("work") or ""), Task):
        return complete_task(state, event, node, "rejected", why=reason)
    reworks, cap = int(work.needs.get("reworks", 0)), int(work.needs.get("max_rework", 2))
    if (sp := work.needs.get("pending")) is not None:
        want = {f"{work.id}.check.{c['id']}": c["fp"] for c in sp.get("checks", ())} | (
            {f"{work.id}.review": rev["fp"]} if (rev := sp.get("review")) else {}
        )
        if node.id not in want or (reworks >= cap and node.needs.get("fp") != want[node.id]):
            return flush_pending(state, event, work)
    hist = [*(work.needs.get("history") or ()), {"round": reworks, "node": node.id, "failures": failures}]
    if reworks < cap:
        wn = {"reworks": reworks + 1, "failures": failures, "history": hist}
        state, effects = fence_task(state, event, work, needs=wn)
        for child in child_nodes(state, work):
            state, more = fence_task(state, event, state[child.id])
            effects += more
        return sync_waits(state)[0], effects
    state = state.put(replace(work, needs={**work.needs, "failures": failures, "history": hist}))
    if not work.needs.get("block_successors", True):
        return complete_task(state, event, node, "advised", why=reason)
    state, ce = close_children(state, event, node, "rejected", reason)
    state, more = complete_task(state, event, node, "rejected", why=reason, wake=True)
    return state, [*ce, *more]


def finish_task_run(state: State, event: Event, task: Task, run: Run, outcome: str, text: str | None) -> Result:
    from . import drive

    node, clean = task.needs.get("node"), (text or "").strip()
    unstarted = node in ("check", "review") and (outcome == "unstarted" or (outcome == "lost" and run.stream is None))
    if unstarted:
        work = state.subjects.get(task.needs.get("work") or "")
        if isinstance(work, Task) and (sp := work.needs.get("pending")) is not None:
            want = {f"{work.id}.check.{c['id']}": c["fp"] for c in sp.get("checks", ())}
            if task.needs.get("fp") != ((sp.get("review") or {}).get("fp") if node == "review" else want.get(task.id)):
                return flush_pending(state, event, work)
    elif outcome != "stopped":
        if node == "check" and outcome != "ok":
            cid = task.needs.get("check_id", task.id)
            fail = [{"id": cid, "kind": "check", "status": outcome, "detail": clean or outcome}]
            return rework_or_fail(state, event, task, clean or f"check {cid} {outcome}", fail)
        elif node == "review":
            if run.role != task.role or outcome != "ok":
                if run.role != task.role:
                    d = f"reviewer {run.id} ran as {run.role}, expected {task.role}"
                else:
                    body = clean.removeprefix(f"{outcome}:").strip()
                    d = f"review {outcome}: {body}" if body else f"reviewer {run.id} ended {outcome}"
                fail = [{"id": "review", "kind": "review", "status": "error", "detail": d}]
                return rework_or_fail(state, event, task, d, fail)
            ok, summary, fails = drive.evaluate_verdict(task, text)
            return complete_task(state, event, task, "ok") if ok else rework_or_fail(state, event, task, summary, fails)
    ce: list[Effect] = []
    why = clean or f"{node or 'task'} {task.id} {outcome}"
    if outcome == "stopped" or unstarted or (node == "work" and outcome != "ok"):
        state, ce = close_children(state, event, task, outcome, why)
    note = why if unstarted else text if outcome == "stopped" else None
    state, more = complete_task(state, event, task, outcome, why=note, wake=True if unstarted else None)
    return state, [*ce, *more]


def sync_waits(state: State) -> tuple[State, list[Task]]:
    updates, blocked = [], []
    runs = [r for r in state.live(Run) if r.role != "judge" and not run_fenced(state, r)]
    for t in (t for t in state.live(Task) if deps(t) and t.wait.deadline is None and t.role != "parent"):
        live = [r for r in runs if r.about == t.id]
        waiting, failed = blockers(state, t)
        if waiting or failed:
            if not any(r.held is None for r in live) and t.wait != (want := OWNER if failed else until(*waiting)):
                updates.append(nt := replace(t, wait=want))
                blocked.extend([nt] if failed else ())
        elif not live and any(
            not isinstance(s := state.subjects.get(i), Run | Hold) or not s.open for i in t.wait.until
        ):
            updates.append(replace(t, wait=OWNER))
    return (state.put(*updates) if updates else state), blocked


def flush_pending(state: State, event: Event, work: Task, outcome: str = "ok", wake: bool | None = None) -> Result:
    from . import drive

    state, fe, _, gate = drive.sync_nodes(state, event, work, fencing=True)
    if "pending" in state[work.id].needs:
        return state, fe
    g = state[gate]
    state, more = (
        settle(sync_waits(state)[0], work.lane, event)
        if g.open
        else complete_task(state, event, g, g.outcome or outcome, why=g.why, wake=wake)
    )
    return state, [*fe, *more]


def schedule(state: State, event: Event) -> Result:
    effects: list[Effect] = []
    for w in [t for t in state.working(Task) if "pending" in t.needs and not lane_inactive(state, t.lane)]:
        state, more = flush_pending(state, event, w)
        effects += more
    state, _ = sync_waits(state)
    updates, occ = [], hosts.occupancy(state) if (cand := queued(state)) else {}
    box_hold = isinstance(h := state.subjects.get(hosts.HOLD_BOX), Hold) and h.open
    for task in cand:
        if box_hold and hosts.boxed(task):
            if task.wait != (want := until(hosts.HOLD_BOX)):
                updates.append(replace(task, wait=want))
            continue
        held, cap = running(state, task, occ=occ)
        if capped(task.role) and len(held) >= cap:
            if task.wait != (want := until(*held) if held else OWNER):
                updates.append(replace(task, wait=want))
            continue
        own = task.id == f"task-{event.seq}"
        h = "local" if task.role == JOB and task.needs.get("host") == "local" else None
        run, effect = start(event, task.role, task.id, task.lane, None if own else f"run-{event.seq}-{task.id}", host=h)
        if capped(run.role):
            occ.setdefault(None if run.role == JOB else task.lane, []).append((run.id, task))
        updates += [run, replace(task, wait=until(run.id))]
        effects.append(effect)
    return (state.put(*updates) if updates else state), effects


def complete_task(
    state: State, event: Event, task: Task, outcome: str, *, why: str | None = None, wake: bool | None = None
) -> Result:
    state = state.put(replace(task, wait=None, outcome=outcome, **({"why": why} if why is not None else {})))
    work = state.subjects.get(task.needs.get("work") or "")
    if outcome in ("ok", "advised") and isinstance(work, Task) and "pending" in work.needs:
        return flush_pending(state, event, work, outcome, wake)
    state, blocked = sync_waits(state)
    has_down = outcome in ("ok", "advised") and any(task.id in deps(t) for t in state.live(Task))
    yield_for = state.subjects.get(task.needs.get("for") or "")
    if (caller := state.subjects.get(task.needs.get("follow") or "")) and caller.open:
        return state, []
    if not (isinstance(yield_for, Task) and yield_for.open and not blocked):
        state = deliver(state, task.lane, event, task.ask, wake=(not has_down) if wake is None else wake)
    elif isinstance(yr := state.subjects.get(yield_for.needs.get("yielded_run") or ""), Run) and yr.open:
        state = state.put(replace(yr, inbox=(*yr.inbox, event.seq)))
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
    hold = data.get("hold") if outcome == "unstarted" and isinstance(data.get("hold"), Mapping) else None
    until_at = float(hold["until"]) if hold and isinstance(hold.get("until"), int | float) else 0.0
    holding = until_at > event.at
    outcome = "held" if holding else outcome
    run = replace(run, wait=None, outcome=outcome, tokens=data.get("tokens", {}), dollars=data.get("dollars", 0.0))
    if consumed := data.get("consumed"):
        run = mark_read(run, advance_read(run, consumed), event.at)
    text = data.get("result") if data.get("result") is not None else reason
    run = replace(run, model=data.get("model", run.model), session=data.get("session") or run.session, result=text)
    run = replace(run, finished=event.at, context=data.get("context", run.context), head=data.get("head"))
    state = state.put(run)
    if holding:
        prev, cap = state.subjects.get(hosts.HOLD_BOX), min(until_at, event.at + HOLD_MAX)
        due = max(cap, prev.wait.deadline) if isinstance(prev, Hold) and prev.open and prev.wait.deadline else cap
        why = str(hold.get("why") or "Box start limit")
        state = state.put(Hold(id=hosts.HOLD_BOX, wait=Wait(deadline=due), why=why))
    match run.role:
        case "side":
            ask = state[run.about]
            extras = [a for i in sorted(run.asks, key=seq) if isinstance(a := state.subjects.get(i), Ask) and a.front == run.id]
            if lane_stopped(state, run.lane):
                clear = [replace(a, front=None) for a in (ask, *extras) if a.front == run.id]
                return (state.put(*clear) if clear else state), []
            done = {p.id for p in state.live(Post) if p.about == ask.id and p.done}
            if ask.open and not done:
                if not extras:
                    return reopen(state, event, ask)
                if lane_inactive(state, run.lane):
                    return state, []
                state = state.put(*(replace(a, front=None, wait=OWNER) for a in (ask, *extras)))
                for a in (ask, *extras):
                    state = deliver(state, run.lane, replace(event, seq=seq(a.id)), a.id)
                return settle(state, run.lane, event)
            updates = [replace(a, front=None, wait=until(*done) if done else OWNER) for a in (ask, *extras) if a.open]
            state = state.put(*updates) if updates else state
            return deliver(state, run.lane, event, wake=False), []
        case "owner":
            ln = state[run.lane]
            sid = (run.session or ln.session) if ln.stopped is None and resident_lane(ln, run) else ln.session
            state = state.put(replace(ln, run=None, session=sid))
            if lane_stopped(state, run.lane):
                return state, []
            for s in (s for s in run.inbox[run.read :] if s in run.wakes or f"ask-{s}" not in state.subjects):
                aid = f"ask-{s}" if f"ask-{s}" in state.subjects else None
                state = deliver(state, run.lane, replace(event, seq=s), aid, wake=s in run.wakes)
            return settle(retried(state, event, run), run.lane, event)
        case _:
            task, effects, kept, retry = state[run.about], [], False, False
            fence = task.needs.get("fence_seq", 0)
            unread = run.inbox[run.read :]
            yielded = task.needs.get("yielded_run") == run.id and bool(blockers(state, task)[0] or unread)
            if task.open and seq(run.id) >= fence:
                if yielded:
                    clean = {k: v for k, v in task.needs.items() if k != "yielded_run"}
                    state, _ = sync_waits(state.put(replace(task, wait=OWNER, needs=clean)))
                elif holding:
                    state = state.put(replace(task, wait=until(hosts.HOLD_BOX)))
                else:
                    same = (state[i] for i in state.linked("run_of", task.id) if seq(i) >= fence)
                    tried = sum(r.outcome == outcome for r in same)
                    lost, retry = outcome == "lost", tried == 1 and outcome in ("unstarted", "lost")
                    kept = retry and lost and host(run) == "remote" and run.stream is not None
                    state = state.defect(f"host.lost:{host(run)}") if lost else state
                    if retry:
                        state = state.put(replace(task, wait=OWNER))
                    else:
                        state, effects = finish_task_run(state, event, task, run, outcome, text)
            state, more = schedule(state, event)
            lid = lane_of_run(state, run)
            ls = lane_stopped(state, lid)
            if ls and outcome == "lost" and host(run) == "local" and "stop did not finish" in (text or ""):
                state, told = notify_cleanup(state, event, lid)
                effects += told
            if (keep_ws := kept and not ls) or (run.stream is None and boxed(run) and (run.workspace or run.host)):
                state = state.put(replace(state[run.id], released=False))
            drain = not (retry or yielded or holding)
            state, released = (state, []) if keep_ws else release_runs(state, event, run, fence, drain)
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
            why = [f"it could not be delivered after {subject.tries} tries"]
            return returned(state.defect("post.lost"), event, subject, why)
        case model.Release() if subject.release_after is not None:
            return release(state, event, subject.id.removeprefix("release-"), subject.stream)
        case model.Release():
            over, rid = subject.tries + 1 >= RELEASE_TRIES, subject.id.removeprefix("release-")
            state = state.defect("host.unreleased") if over else state
            state, more = release(state, event, rid, subject.stream, subject.tries + 1)
            if (
                over
                and isinstance(r := state.subjects.get(rid), Run)
                and lane_stopped(state, lid := lane_of_run(state, r))
            ):
                state, told = notify_cleanup(state, event, lid)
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
        case Hold():
            freed = [replace(t, wait=OWNER) for t in state.live(Task) if subject.id in t.wait.until]
            return schedule(state.put(replace(subject, wait=None), *freed), event)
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
    fresh, stopped = run.stream is None and data.get("stream") is not None, not run.open or task_stopped(state, run)
    ls = stopped and lane_stopped(state, lid)
    ws = ["workspace"] * (run.open or ls)
    kept = {k: data[k] for k in ("host", "attach", "model", "stream", "session", "driver", *ws) if k in data}
    lease = Wait(deadline=event.at + (CHECK_LEASE if stopped else RUN_LEASE)) if run.open or ls else None
    state, rel = (state, []) if run.open or ls or not boxed(run) else release(state, event, run.id, data["stream"])
    lapses, fin = (max(run.lapses, 1), None if not run.open else run.finished) if ls else (run.lapses, run.finished)
    run = replace(run, **kept, pid=data.get("pid"), wait=lease, lapses=lapses, finished=fin)
    run = replace(run, read=max(run.read, data.get("read", 0)))
    stop = [Effect("run.stop", {"run": run.id}), *([] if ls else rel)]
    state = state.put(run)
    if run.role == "owner" and not ls and isinstance(ln := state.subjects.get(run.lane or ""), Lane):
        driver = data["driver"] if "driver" in data else ln.driver
        sid = (run.session or ln.session) if resident_lane(ln, run) else ln.session
        if sid != ln.session or driver != ln.driver:
            state = state.put(replace(ln, session=sid, driver=driver))
    if ls:
        state, told = notify_cleanup(state, event, lid)
        stop += told
    return state, stop if stopped else [follow(run, 0)] if fresh else []


@on("daemon.started")
def daemon_started(state: State, event: Event) -> Result:
    live, d = [r for r in state.live(Run) if r.held is None and not task_stopped(state, r)], event.data
    filled, seen, has_seen = d.get("answered_at", {}), set(d.get("following", ())), "following" in d
    stopping = set(d.get("stopping", ()))
    updates: list[Subject] = [replace(r, lapses=0, wait=Wait(deadline=event.at + RUN_LEASE)) for r in live]
    seqs = d.get("answer_seq", {})
    fills = (state[id] for id in filled | seqs)
    updates += [
        replace(x, answered_at=filled.get(x.id, x.answered_at), answer_seq=seqs.get(x.id, x.answer_seq)) for x in fills
    ]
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


@on("host.woke")
def host_woke(state: State, event: Event) -> Result:
    live = [r for r in state.live(Run) if r.held is None and r.stream and not task_stopped(state, r) and boxed(r)]
    updates = [replace(r, lapses=0, wait=Wait(deadline=event.at + RUN_LEASE)) for r in live]
    return (state.put(*updates) if updates else state), [Effect("run.check", {"run": r.id}) for r in live]


@on("run.alive")
def alive(state: State, event: Event) -> Result:
    if not (run := state[event.subject]).open or task_stopped(state, run):
        return state, []
    data, lease, step = event.data, Wait(deadline=event.at + RUN_LEASE), event.data.get("progress") or run.progress
    stepped = event.at if step != run.progress else run.stepped
    run = replace(run, wait=lease, progress=step, stepped=stepped, pid=data.get("pid", run.pid))
    run = replace(run, lapses=0, context=data.get("context", run.context))
    if consumed := data.get("consumed"):
        run = mark_read(run, advance_read(run, consumed), event.at)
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
HANDLERS["slots.available"] = lambda s, e: schedule(s, e)


def label(state: State, doc: Mapping[str, Any]) -> str:
    if (drawn := Doc.of(doc)).title:
        return drawn.title
    change = next(b.change for b in drawn.blocks if isinstance(b, Change))
    return prcard.card(asdict(state[change]), "", None)["title"]


def decide_rule(subjects: model.Subjects, subject: str, data: Mapping[str, Any]) -> str | None:
    if why := stopped_msg(subjects, subject):
        return why
    if (run_id := data.get("run")) is not None:
        if not (isinstance(run_id, str) and run_id):
            return "run must be a non-empty string"
        if not isinstance(origin := subjects.get(run_id), Run):
            return f"{run_id} is not a run in this drive"
        if not hosts.DRIVE.get():
            od, td = drive_of(subjects, origin.id), drive_of(subjects, subject)
            if od is not None and td is not None and od.id != td.id:
                return f"{origin.id} does not belong to {td.id}"
    if (req := data.get("request_id")) is not None:
        if not (isinstance(req, str) and req and isinstance(data.get("run"), str) and data["run"]):
            return "request_id and run must be non-empty strings"
        if not isinstance(subjects.get(subject), Ask):
            return f"{subject} is not an ask"
    correct = "correct" in data or "field" in data
    if correct:
        if not (isinstance(data.get("correct"), str) and isinstance(data.get("field"), str) and "value" in data):
            return "--correct needs DECISION, --field POINTER and JSON_VALUE"
        if any(k in data for k in ("doc", "item", "replaces", "apart")):
            return "--correct takes only JSON_VALUE, DECISION and --field"
        old_id = data["correct"]
    elif (old_id := data.get("replaces")) is None:
        return None
    if type(old := subjects.get(old_id)) is not Decision:
        return f"{old_id} is not a {'replaceable ' if isinstance(old, Decision) else ''}decision"
    if not old.open or old.answer is not None:
        return f"{old_id} is already {'answered' if old.answer is not None else 'closed'}"
    if old.ask is not None:
        opened = isinstance(ask := subjects.get(old.ask), Ask) and ask.source == old.ask
        ok = subject == old.ask or (opened and old.ask == f"ask-{old_id.removeprefix('dec-')}" and subject == old.lane)
        if not ok:
            return f"{old_id} belongs to {old.ask}, not {subject}"
    else:
        t = subjects.get(subject)
        lane = t.id if isinstance(t, Lane) else t.lane if isinstance(t, Ask | model.Record) else None
        if lane != old.lane:
            return f"{old_id} belongs to {old.lane}, not {subject}"
    if correct:
        try:
            patch_decide(old.doc, data["field"], data["value"])
        except DocError as error:
            return str(error)
    return None


RULES["decide"] = decide_rule


@on("decide")
def decide(state: State, event: Event) -> Result:
    if (cid := event.data.get("correct")) is not None:
        old = state[cid]
        patched = patch_field(old.doc, event.data["field"], event.data["value"])
        return replace_card(state, event, old, patched, in_place=True)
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
    req = event.data.get("request_id")
    run = event.data.get("run") or None
    decision = Decision(id=f"dec-{event.seq}", wait=OWNER, ask=ask_id, lane=lane, doc=doc, run=run, request_id=req)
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
    wait, answer, at, seq = (OWNER, None, None, None) if undo else (None, event.data["answer"], event.at, event.seq)
    updated = replace(decision, wait=wait, answer=answer, answered_at=at, answer_seq=seq, picked=())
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
    if not undo and answer is not None:
        state, _ = mail_origin(state, decision, event, wake_owner=not quiet)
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


def valid_deps(subjects: Mapping[str, Subject], lane: str | None, after: Any, self_id: str | None = None) -> str | None:
    if not isinstance(after, list | tuple) or not all(isinstance(d, str) and d for d in after):
        return "--after expects task or decision ids"
    ids = tuple(dict.fromkeys(after))
    for d in ids:
        if not isinstance(t := subjects.get(d), Task | Decision):
            return f"{'unknown ' if t is None else ''}dependency {d} is not a task or decision"
        if lane and t.lane != lane:
            return f"dependency {d} is outside {lane}"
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
    raw_after = data.get("after")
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
        if t.needs.get("node") in ("work", "check", "review"):
            return f"cannot edit dependencies of drive node {subject} via schedule; use ccu drive revise"
        live = (r for r in subjects.values() if isinstance(r, Run) and r.open and r.held is None and r.role != "judge")
        if any(r.about == t.id for r in live):
            return f"cannot change dependencies of {subject} once a run exists"
        return valid_deps(subjects, t.lane, data["after"], t.id)
    return None


RULES["task"] = task_rule
RULES["task.updated"] = task_updated_rule


@on("task")
def task(state: State, event: Event) -> Result:
    ask, data = state[event.subject], event.data
    needs, id, caller = dict(data.get("needs") or {}), f"task-{event.seq}", None
    raw_after = tuple(dict.fromkeys(data.get("after") or ()))
    if needs.get("yield") or needs.get("for"):
        caller = state[state[data["run"]].about] if needs.get("yield") else state[needs["for"]]
        needs = {k: v for k, v in needs.items() if k != "yield"} | {"for": caller.id}
    fields = {k: data.get(k) for k in ("group", "repo", "effort", "model")} | {"role": data.get("role", "builder")}
    fields |= dict(ask=ask.id, lane=ask.lane, brief=data["brief"], needs=needs, rank=state[ask.lane].rank)
    fields |= {k: data[k] for k in ("advances", "pick", "priority") if k in data}
    fields |= {"after": raw_after} if raw_after else {}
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


def task_runs(subjects: Mapping[str, Subject], tid: str) -> list[Run]:
    cand = (
        (subjects[i] for i in sorted(subjects.links.get(("run_about", tid), ()), key=subjects.ordinal))
        if isinstance(subjects, model.Subjects)
        else (s for s in subjects.values() if isinstance(s, Run) and s.open and s.about == tid and s.role != "judge")
    )
    return [r for r in cand if isinstance(r, Run)]


def current_task_run(subjects: Mapping[str, Subject], task: Task) -> Run | None:
    if not task.open:
        return None
    fence = task.needs.get("fence_seq", 0)
    runs = [r for r in task_runs(subjects, task.id) if seq(r.id) >= fence]
    return runs[-1] if runs else None


def expected_run_refusal(
    subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any], *, allow_queued: bool = False
) -> str | None:
    if "expected_run" not in data:
        return None
    expected = data["expected_run"]
    if expected is None and allow_queued:
        if not (isinstance(t := subjects.get(subject), Task) and t.open):
            return f"{subject} is not an open task"
        if t.role == "parent":
            return f"{subject} is a parent task"
        return f"{subject} already has an active run, not queued" if task_runs(subjects, t.id) else None
    if not isinstance(expected, str) or not expected:
        return f"expected_run must be a non-empty run id, not {expected!r}"
    if not (isinstance(t := subjects.get(subject), Task) and t.open):
        return f"{subject} is not an open task"
    if (cur := current_task_run(subjects, t)) is None:
        return f"{subject} has no current run (expected {expected})"
    return None if cur.id == expected else f"{subject} is currently on {cur.id}, not {expected}"


RULES["task.stopped"] = lambda s, sub, d: expected_run_refusal(s, sub, d, allow_queued=True)


@on("task.stopped")
def stop_task(state: State, event: Event) -> Result:
    if not (task := state[event.subject]).open:
        return state, []
    if "expected_run" in event.data:
        expected = event.data["expected_run"]
        runs = [] if expected is None else [state[expected]]
    else:
        runs = [r for r in state.live(Run) if r.about == task.id and r.role != "judge"]
    lease = Wait(deadline=event.at + CHECK_LEASE)
    stopped = [replace(r, held=None, lapses=max(r.lapses, 1), wait=lease) for r in runs]
    state = state.put(replace(task, wait=None, outcome="stopped", why=event.data["why"]), *stopped)
    state, ce = close_children(state, event, task, "stopped", event.data["why"])
    state, more = schedule(state, event)
    left = isinstance(ask := state.subjects.get(task.ask), Ask) and ask.open and not waiting(state, ask)
    if state[task.lane].run is None and left:
        state = deliver(state, task.lane, event, task.ask)
    state, effects = settle(state, task.lane, event)
    return state, [*effects, *ce, *more, *(Effect("run.stop", {"run": r.id}) for r in runs)]


def pi_steerable(run: Run) -> bool:
    live = run.open and run.held is None and run.stream is not None
    return live and run.role not in ("owner", "judge") and run.driver == pi.DRIVER


def reads_mail(run: Run, task: Task | None = None) -> bool:
    if pi_steerable(run):
        return True
    prof = hosts.PROFILES["role"].get(run.role, {})
    if run.driver == pi.DRIVER or not (prof.get("plugin") and hosts.local(run)):
        return False
    return run.stream is not None or not pi.is_pi(run.role, prof, task_model=task.model if task else None)


def can_steer(state: State, run: Run) -> bool:
    if run.role == "owner":
        return isinstance(ln := state.subjects.get(run.lane), Lane) and ln.stopped is None and resident_lane(ln, run)
    t = state.subjects.get(run.about)
    return pi_steerable(run) and not task_stopped(state, run) and isinstance(t, Task) and t.role != "parent"


def answer_rule(subjects: model.Subjects, subject: str, data: Mapping[str, Any]) -> str | None:
    if why := expected_run_refusal(subjects, subject, data):
        return why
    if not (isinstance(t := subjects.get(subject), Task) and t.open):
        return f"{subject} is not an open task"
    if data.get("expected_run") is not None:
        ok = (cur := current_task_run(subjects, t)) is not None and reads_mail(cur, t)
    else:
        runs = (r for r in subjects.values() if isinstance(r, Run) and r.open and r.about == t.id)
        ok = t.role == "parent" or any(reads_mail(r, t) for r in runs)
    if ok:
        return None
    return f"{subject} has no run that reads mail mid-run; ccu stop it and queue the answer as a new task"


RULES["task.answered"] = answer_rule


@on("task.answered")
def answer_task(state: State, event: Event) -> Result:
    task = state[event.subject]
    if (expected := event.data.get("expected_run")) is not None:
        run = state[expected]
        return state.put(replace(run, inbox=(*run.inbox, event.seq))), []
    if task.role != "parent":
        run = next(r for r in state.live(Run) if r.about == task.id and reads_mail(r, task))
        return state.put(replace(run, inbox=(*run.inbox, event.seq))), []
    state = state.put(replace(task, wait=None, outcome="answered", why=event.data["text"]))
    state, more = schedule(state, event)
    state, effects = settle(deliver(state, task.lane, event, task.ask), task.lane, event)
    return state, [*effects, *more]


@on("judge:checkback")
def checkback(state: State, event: Event) -> Result:
    if not event.data["redundant"]:
        return state, []
    return stop_task(state, replace(event, data={**event.data, "why": CHECKBACK_WHY}))


HANDLERS["judge:checkback_note"] = lambda s, e: (advise(s, e) if s[e.subject].open else s, [])


@on("tell")
def tell(state: State, event: Event) -> Result:
    lane, drive = state[state[event.subject].lane], drive_of(state.subjects, event.subject)
    state = state.put(replace(state[done], wait=None)) if (done := event.data.get("done")) else state
    if event.data.get("operator") or "to" in event.data:
        to = {"to": event.data["to"]} if "to" in event.data else {}
        return state, [mail(drive, event.subject, lane.id, event.data["text"], **to)]
    return deliver(state, lane.id, event, wake=False, live=True), []


def tell_refusal(subjects: model.Subjects, subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(run := subjects.get(subject), Run):
        return "ccu tell runs inside a ccu run"
    ask = subjects.get(data.get("done", ""))
    if "done" in data and not (isinstance(ask, Ask) and ask.open and ask.lane == run.lane):
        return f"--done names an open ask of your lane, not {data['done']!r}"
    if (to := data.get("to")) is not None and not (isinstance(to, str) and CCI_LANE.fullmatch(to)):
        return f"--to names one cci lane, as LANE or LANE@DRIVE, not {to!r}"
    if to is not None and to.partition("@")[0].lower() in ("owner", "all", "owner-relay"):
        return f"{to} reaches the owner, who hears a lane only through ccu say, decide and page"
    if (data.get("operator") or to is not None) and drive_of(subjects, subject) is None:
        return f"--operator and --to mail from a drive's own namespace, and {subject} works in no drive"
    return None


RULES["tell"] = tell_refusal
HANDLERS["inbox.read"] = lambda s, e: (s.put(mark_read(r := s[e.subject], max(r.read, e.data["read"]), e.at)), [])


def operator_bound_rule(subjects: model.Subjects, subject: str, data: Mapping[str, Any]) -> str | None:
    if (drv := drive_named(subjects, subject)) is None or not (drv.mail and drv.operator):
        return f"{subject} names no drive"
    if (session := data.get("session")) in (None, ""):
        return None
    if not isinstance(session, str) or not (sid := session.strip()):
        return "session must be a non-empty string or null"
    if not drv.open:
        return f"{drv.id} is closed"
    if why := stopped_msg(subjects, drv.lane):
        return why
    if drv.lane and isinstance(ln := subjects.get(drv.lane), Lane) and ln.paused is not None:
        return f"{drv.lane} is paused: {ln.paused}"
    other = next(
        (
            a.id
            for a in subjects.values()
            if isinstance(a, Ask) and a.open and a.id != drv.id and a.operator_session == sid
        ),
        None,
    )
    return f"session {sid!r} is already bound to {other}" if other else None


def drive_pause_target(subjects: model.Subjects, subject: str) -> tuple[Ask | None, Lane | None]:
    if (drv := drive_named(subjects, subject)) is not None:
        return drv, ln if drv.lane and isinstance(ln := subjects.get(drv.lane), Lane) else None
    if isinstance(sub := subjects.get(subject), Ask) and sub.lane and isinstance(ln := subjects.get(sub.lane), Lane):
        return sub, ln
    if isinstance(ln := subjects.get(subject), Lane):
        asks = (a for a in subjects.values() if isinstance(a, Ask) and a.lane == ln.id)
        return max(asks, key=lambda a: (a.open, seq(a.id)), default=None), ln
    return None, None


def drive_pause_rule(subjects: model.Subjects, subject: str, data: Mapping[str, Any]) -> str | None:
    drv, ln = drive_pause_target(subjects, subject)
    if drv is None or ln is None:
        return f"{subject} names no drive"
    return f"{drv.id} is closed" if not drv.open else stopped_msg(subjects, ln.id)


RULES |= {"operator.bound": operator_bound_rule, "drive.paused": drive_pause_rule, "drive.resumed": drive_pause_rule}


@on("operator.bound")
def bind_operator(state: State, event: Event) -> Result:
    drv = drive_named(state.subjects, event.subject)
    session = (s.strip() or None) if isinstance(s := event.data.get("session"), str) else None
    return (state if drv.operator_session == session else state.put(replace(drv, operator_session=session))), []


@on("drive.paused")
def pause_drive(state: State, event: Event) -> Result:
    drv, ln = drive_pause_target(state.subjects, event.subject)
    why = (s.strip() if isinstance(s := event.data.get("why"), str) else "") or "paused"
    updates: list[Subject] = [replace(ln, paused=why)] if ln.paused is None else []
    updates += [replace(drv, operator_session=None)] if drv.operator_session is not None else []
    return (state.put(*updates) if updates else state), []


@on("drive.resumed")
def resume_drive(state: State, event: Event) -> Result:
    _, ln = drive_pause_target(state.subjects, event.subject)
    if ln.paused is None:
        return state, []
    state, more = schedule(state.put(replace(ln, paused=None)), event)
    state, settled = settle(state, ln.id, event)
    return state, [*more, *settled]


@on("lane.asked")
def asked(state: State, event: Event) -> Result:
    id, d = f"ask-{event.seq}", event.data
    extra = {k: d.get(k) for k in ("about", "parent")} | {"deliverable": d.get("deliverable", "")}
    ask = Ask(id=id, wait=OWNER, words=d["text"], source=id, **extra)
    return route(state.put(ask), event, ask, event.subject)


HANDLERS["ask.deliverable"] = lambda s, e: (s.put(replace(s[e.subject], deliverable=e.data["deliverable"])), [])
RULES["lane.asked"] = lambda s, sub, d: stopped_msg(s, sub)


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
    sent, sep, _ = (post.drawn or "").partition("/")
    stale_doc = sent != digest(post.doc) if sep else (not was.ref and was.drawn is not None and post.drawn != was.drawn)
    stale = (no_undo and (post.drawn or "").endswith(":undo")) or stale_doc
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
    rid, ok = event.subject.removeprefix("release-"), not (event.data.get("shared") or event.data.get("kept"))
    if isinstance(r := state.subjects.get(rid), Run):
        ws = (event.data.get("workspace") or r.workspace) if ok else None
        sibs = (replace(s, released=True) for s in state.of(Run) if ws and s.workspace == ws)
        state = state.put(*(s for s in sibs if not s.open), replace(r, released=ok))
    return state.drop(event.subject), []


def cleanup_owner(subjects: Mapping[str, Subject], lane_id: str, *candidates: Any) -> str:
    for raw in candidates:
        if isinstance(raw, str) and (who := raw.strip()) and who != lane_id:
            if who == MAIN or (isinstance(ln := subjects.get(who), Lane) and ln.stopped is None):
                return who
    return MAIN


def lane_stop_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(subjects.get(subject), Lane):
        return f"{subject} is not a lane"
    if subject in (MAIN, META):
        return f"cannot stop controlling lane {subject}"
    if not isinstance(why := data.get("why"), str) or not why.strip():
        return "stop-lane needs a non-empty why"
    return None


RULES["lane.stopped"] = lane_stop_rule


def notify_cleanup(state: State, event: Event, lane_id: str) -> Result:
    owner = cleanup_owner(state.subjects, lane_id, state[lane_id].cleanup_owner)
    if owner not in state.subjects:
        state = state.put(Lane(id=owner, wait=OWNER, channel=model.dashboard(owner)))
    return settle(deliver(state, owner, event), owner, event)


@on("lane.stopped")
def stop_lane(state: State, event: Event) -> Result:
    from . import changes

    lane_id, why = event.subject, event.data["why"].strip()
    lane: Lane = state[lane_id]
    prev_session, prev_driver = lane.session, lane.driver
    eff_owner = cleanup_owner(state.subjects, lane_id, event.data.get("owner"), lane.cleanup_owner)
    lane = replace(lane, stopped=why, stopped_at=lane.stopped_at or event.at, cleanup_owner=eff_owner, session=None)
    lane = replace(lane, pending=(), held=(), asks=frozenset())
    updates: list[Subject] = [lane]
    effects, undo_decs, lease, tds = [], [], Wait(deadline=event.at + CHECK_LEASE), hosts.teardowns(state, lane_id)
    owner_run: Run | None = None
    stopping_owner = False
    keep = {t.id for t in state.live(Task) if t.lane == lane_id and (t.ask, t.needs.get("item")) in tds}
    for s in state.live(Subject):
        match s:
            case Task(lane=ln) if ln == lane_id and s.id not in keep:
                updates.append(replace(s, wait=None, outcome="stopped", why=why))
            case Ask(lane=ln) if ln == lane_id:
                updates.append(replace(s, wait=None, front=None, stopped=why))
            case model.Undo(decision=did) if isinstance(d := state.subjects.get(did), Decision) and d.lane == lane_id:
                updates.append(replace(s, wait=None))
                undo_decs.append(did)
            case Run() if lane_of_run(state, s) == lane_id and s.about not in keep:
                if s.role == "owner":
                    owner_run = s
                if s.role == "judge" or (s.held is not None and s.stream is None):
                    updates.append(
                        replace(s, wait=None, held=None, outcome="stopped", result=f"stopped: {why}", finished=event.at)
                    )
                    if s.id == lane.run:
                        lane = updates[0] = replace(lane, run=None)
                else:
                    old_dl = s.wait.deadline
                    wait = s.wait if s.lapses >= 1 and old_dl is not None and old_dl < lease.deadline else lease
                    updates.append(replace(s, held=None, lapses=max(s.lapses, 1), wait=wait))
                    if s.stream is not None:
                        effects.append(Effect("run.stop", {"run": s.id}))
                        stopping_owner = stopping_owner or s.role == "owner"
            case _ if getattr(s, "lane", None) == lane_id and type(s).__name__ == "Change":
                effects.append(changes.read(s)) if s.queued else updates.append(replace(s, wait=None))
            case _ if getattr(s, "lane", None) == lane_id and type(s).__name__ in ("Curation", "Idle"):
                updates.append(replace(s, wait=None))
    local_owner = hosts.PROFILES["role"]["owner"].get("host") == "local"
    if local_owner and (prev_driver == pi.DRIVER or resident_lane(lane, owner_run)) and not stopping_owner:
        effects.append(Effect("lane.stop", {"lane": lane_id, "session": prev_session}))
    state = state.put(*updates)
    for did in undo_decs:
        cards = [p for p in decision_cards(state.subjects, state[did]) if p.ref and not p.draft]
        state, more = sync_posts(state, event, cards)
        effects += more
    for d in [d for d in state.live(Decision) if d.lane == lane_id]:
        state, more = withdraw(state, event, d.id, f"lane stopped: {why}")
        effects += more
    deps_ln = sorted(
        (ln for ln in state.of(Lane) if ln.id != lane_id and ln.stopped is not None and ln.cleanup_owner == lane_id),
        key=lambda ln: ln.id,
    )
    for dep in deps_ln:
        state = state.put(replace(dep, cleanup_owner=eff_owner))
        msg = f"Cleanup owner {lane_id} for stopped {dep.id} stopped; reassigned to {eff_owner}."
        if found := drive_of(state.subjects, dep.id) or drive_of(state.subjects, eff_owner):
            effects.append(mail(found, dep.id, dep.id, msg))
        else:
            state = state if eff_owner in state.subjects else state.put(Lane(id=eff_owner, wait=None, channel=model.dashboard(eff_owner)))
            state = deliver(state, eff_owner, event, wake=False, live=True)
    state, sched = schedule(state, event)
    return state, [*effects, *sched]


HANDLERS |= dict.fromkeys(
    ("transport.heard", "reacted", "post.retracted", "person.said", "owner.reacted", "canvas.drawn"),
    lambda s, e: (s, []),
)


@on("effect.failed")
def effect_failed(state: State, event: Event) -> Result:
    kind, refused = event.data["kind"], event.data.get("refused")
    state = state if kind in ("host.release", "run.check") else state.defect(f"effect.failed:{kind}")
    if kind == "publish" and refused is not None and state[refused["post"]].open:
        why = f"it could not be delivered, and sending it again would fail the same way: {event.data['error']}"
        return returned(state, event, state[refused["post"]], [why])
    return state, []


def lane_work(state: State) -> tuple[list[Lane], set[str], dict[str, set[str]], set[str], list[Any]]:
    lanes = [state[lid] for lid in sorted(state.linked("lane", ""), key=state.subjects.ordinal)]
    decs, work, direct, devs = set(), {}, set(), []
    parents = {a.parent for a in state.live(Ask) if a.parent}
    for s in state.active.values():
        if not s.open:
            continue
        if type(s) is Lane:
            direct.update((s.id,) if s.run else ())
        elif type(s) is model.Record and s.kind == "deviation":
            devs.append(s)
        elif not (type(s) is Run and s.role == "judge") and (
            isinstance(s, Ask | Task | Decision | Post | Run) or getattr(s, "ask", None) is not None
        ):
            if lid := lane_of(state, s.about) if type(s) is Post else getattr(s, "lane", None):
                work.setdefault(lid, set()).add(s.id)
                if isinstance(s, Decision):
                    decs.add(lid)
                if (type(s) is not Ask and not (type(s) is Task and s.role == "parent")) or (
                    type(s) is Ask and (s.wait.owner or s.front or s.wait.deadline is not None or s.id in parents)
                ):
                    direct.add(lid)
    return lanes, decs, work, direct, devs


def closed_child(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    already = {e.data["post"] for e in effects if e.kind == "publish"}
    asks = (old for i in state.changed(before) if isinstance(old := before.subjects.get(i), Ask) and old.open)
    for old in (a for a in asks if (cur := state.subjects.get(a.id)) and not cur.open):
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
            stopped = next((up for up in t.wait.until if lane_stopped(state, up)), None)
            if stopped or any(up not in direct for up in t.wait.until):
                why = (
                    f"parent lane stopped: {state[stopped].stopped}" if stopped else "parent lane idle without replying"
                )
                state = state.put(replace(t, wait=None, outcome="stopped", why=why))
                state, more = settle(deliver(state, t.lane, event, t.ask), t.lane, event)
                effects, _ = [*effects, *more], direct.add(t.lane)
    return state, effects


def sync_lanes(before: State, state: State) -> State:
    if before.subjects is state.subjects:
        return state
    lanes, decs, work, _, devs = lane_work(state)
    waits = {}
    for ln in lanes:
        wk = work.get(ln.id)
        waits[ln.id] = until(ln.run) if ln.run else Wait(frozenset(wk), owner=ln.id in decs) if wk else None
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


def steer_live(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    if before.subjects is state.subjects:
        return state, effects
    steered, extra = {e.data["run"] for e in effects if e.kind == "run.steer"}, []
    dr = {"drive": d} if (d := hosts.DRIVE.get()) else {}
    for r in state.live(Run):
        if r.stream is None or r.id in steered or not can_steer(state, r):
            continue
        prev = before.subjects.get(r.id)
        if not isinstance(prev, Run):
            continue
        if prev.stream is None and len(r.inbox) > r.read:
            seqs, mode = list(r.inbox[r.read :]), "steer"
        elif seqs := [s for s in r.inbox[len(prev.inbox) :] if s not in prev.inbox]:
            mode = "steer" if r.role != "owner" or any(s in r.wakes for s in seqs) else "follow_up"
        else:
            continue
        extra.append(Effect("run.steer", {"run": r.id, "lane": r.lane, "seqs": seqs, "mode": mode} | dr))
    return state, [*effects, *extra]


def _impossible_dep(sub: Subject | None) -> bool:
    if isinstance(sub, Task):
        return not sub.open and sub.outcome not in ("ok", "advised")
    return isinstance(sub, Decision) and not sub.open and (sub.answer is None or sub.closed is not None)


def _bad_dep(state: State, task: Task, dep_id: str) -> bool:
    always = dep_id in (task.needs.get("always_after") or ())
    st = hosts.dep_state(state, dep_id, always=always, yield_for=task.id)
    if st not in ("ready", "waiting"):
        return True
    return st == "waiting" and not always and isinstance(s := state.subjects.get(dep_id), Task) and hosts.failed_ancestor(state, s)


def blocked_deps(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    if before.subjects is state.subjects or event.kind == "daemon.started":
        return state, effects
    by_lane: dict[str, set[str]] = {}
    rewait: dict[str, Task] = {}
    for k in state.changed(before):
        was, now = before.subjects.get(k), state.subjects.get(k)
        if _impossible_dep(now) and not _impossible_dep(was):
            for tid in state.linked("dep", k):
                t = state[tid]
                if t.wait.deadline is None and t.role != "parent" and k in blockers(state, t)[1]:
                    by_lane.setdefault(t.lane, set()).add(t.ask)
                    live = any((r := state[i]).held is None and not run_fenced(state, r) for i in state.linked("run_about", tid))
                    if t.wait != OWNER and not live:
                        rewait[tid] = replace(t, wait=OWNER)
        elif isinstance(now, Task) and now.open and now.wait.deadline is None and now.role != "parent" and now.after:
            old = deps(was) if isinstance(was, Task) and was.open else ()
            if any(_bad_dep(state, now, d) for d in deps(now) if d not in old):
                by_lane.setdefault(now.lane, set()).add(now.ask)
    state = state.put(*rewait.values()) if rewait else state
    if not by_lane:
        return state, effects
    started = {e.data["lane"] for e in effects if e.kind == "run.start" and e.data.get("role") == "owner"}
    for lid, asks in by_lane.items():
        if lane_inactive(state, lid) or not isinstance(ln := state.subjects.get(lid), Lane):
            continue
        if ln.run is not None and (
            (event.kind == "say" and (event.data.get("run") == ln.run or "run" not in event.data))
            or (event.kind == "task.stopped" and event.data.get("run") == ln.run)
        ):
            continue
        live = r if ln.run and isinstance(r := state.subjects.get(ln.run), Run) and r.open else None
        if lid in started or (live is not None and event.seq in live.wakes):
            if live is not None and live.asks and not asks <= live.asks:
                state = state.put(replace(live, asks=live.asks | asks))
        elif event.seq in ln.pending:
            if ln.asks and not asks <= ln.asks:
                state = state.put(replace(ln, asks=ln.asks | asks))
        else:
            for aid in sorted(asks):
                state = deliver(state, lid, event, aid)
            state, more = settle(state, lid, event)
            effects = [*effects, *more]
    return state, effects


AFTER.extend([closed_child, blocked_deps, steer_live])
