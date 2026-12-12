from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from dataclasses import asdict, replace
from typing import Any

from . import hosts, model, prcard
from .doc import Change, Doc
from .hosts import BOX, CURSOR, JOB, META, RELEASE_TRIES, capped, holds, host, lane_of_run, queued, running, seq
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, until

JUDGE_LEASE, RUN_LEASE, CHECK_LEASE, HEARTBEAT_LIMIT = 20.0, 600.0, 60.0, 3
PUBLISH_LEASE, PUBLISH_TRIES, RELEASE_LEASE, UNDO_WINDOW = 30.0, 3, 120.0, 600.0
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


def claim_ok(val: str | None) -> bool:
    return isinstance(val, str) and val.startswith("ok:")


def wait_tag(rel: model.Release) -> str:
    return f"rel:{rel.id}@{rel.gen}"


def run_resource(run: Run) -> str | None:
    return run.workspace or (run.host.removeprefix(f"{CURSOR}:") if (run.host or "").startswith(f"{CURSOR}:") else None)


def retained(s: State, tid: str, before: str | None = None, *, released: bool = False) -> Run | None:
    rs = [r for r in s.of(Run) if r.about == tid and not r.open and r.stream and r.workspace and host(r) == "remote"]
    rs = [r for r in rs if r.id != before and seq(r.id) < seq(before)] if before and rs else rs
    r = max(rs, key=lambda r: (r.finished or 0.0, seq(r.id)), default=None)
    return r if r and r.outcome == "lost" and (released or not claim_ok(r.claims.get(r.workspace))) else None


def same_retained(s: State, run: Run, ws: str | None) -> bool:
    return bool(ws) and (ret := retained(s, run.about, run.id, released=True)) is not None and ret.workspace == ws


def workspace_holder(s: State, ws: str | None, *, cursor: bool = False) -> str | None:
    if not ws:
        return None
    if cursor:
        return next((r.id for r in s.live(Run) if r.host == f"{CURSOR}:{ws}"), None)
    if live := next((r.id for r in s.live(Run) if r.workspace == ws), None):
        return live
    return next((k.id for t in s.live(Task) if (k := retained(s, t.id)) and k.workspace == ws), None)


def workspace_held(s: State, ws: str | None) -> bool:
    return workspace_holder(s, ws) is not None


def release_target(s: State, rel: model.Release) -> tuple[str | None, bool]:
    if rel.workspace:
        return rel.workspace, False
    r = hosts.release_run(s, rel.id)
    return (res, not r.workspace) if r is not None and (res := run_resource(r)) else (None, False)


def release_ws(s: State, rel: model.Release) -> str | None:
    ws, is_cur = release_target(s, rel)
    return None if is_cur else ws


def release(
    state: State, event: Event, id: str, stream: str, tries: int = 0, ws: str | None = None, gen: int = 0
) -> Result:
    rid = id if id.startswith("release-") else f"release-{id}"
    dup = bool(ws) and any(release_ws(state, rel) == ws for rel in state.live(model.Release))
    if not tries and (rid in state.subjects or workspace_held(state, ws) or dup):
        return state, []
    held = model.Release(
        id=rid,
        wait=Wait(deadline=event.at + RELEASE_LEASE),
        stream=stream,
        tries=tries,
        workspace=ws,
        seq=event.seq,
        gen=gen if tries else event.seq,
    )
    return state.put(held), [Effect("host.release", {"release": held.id, "stream": stream})]


def set_claim(run: Run, ws: str, val: str) -> Run:
    return replace(run, claims={**run.claims, ws: val})


def hand_off(run: Run, ws: str | None) -> Run:
    if not (isinstance(ws, str) and ws):
        return run
    claims = {k: v for k, v in run.claims.items() if k != ws} if ws in run.claims else run.claims
    return replace(run, handed=run.handed | {ws}, claims=claims)


def stop_run(run: Run, why: str, at: float) -> Run:
    return replace(run, wait=None, held=None, outcome="stopped", result=f"stopped: {why}", finished=at)


def verified(state: State, run: Run, ws: str | None = None) -> bool:
    live_rels = [x for x in state.live(model.Release) if hosts.release_run(state, x.id) == run]
    if ws is not None:
        is_cur = (run.host or "").startswith(f"{CURSOR}:") and run.workspace is None
        return claim_ok(run.claims.get(ws)) and not any(release_target(state, x) == (ws, is_cur) for x in live_rels)
    targets = set(run.claims) | ({res} if (res := run_resource(run)) else set())
    targets |= {t for x in live_rels if (t := release_target(state, x)[0])}
    return bool(targets) and not live_rels and all(claim_ok(run.claims.get(k)) for k in targets)


def settle_releases(
    state: State,
    dropped: list[model.Release],
    ws: str | None,
    value: str,
    *,
    is_cur: bool = False,
    skip: str | None = None,
) -> State:
    tags = {wait_tag(x) for x in dropped}
    state = state.drop(*(x.id for x in dropped))
    live_tags = {wait_tag(x) for x in state.live(model.Release)}
    touched: dict[str, Run] = {}

    def update(r: Run, key: str) -> None:
        if r.id == skip or not key:
            return
        cur = touched.get(r.id, r)
        prev = cur.claims.get(key)
        if prev in live_tags and prev not in tags:
            return
        if prev not in tags and claim_ok(prev) and not claim_ok(value):
            return
        touched[r.id] = set_claim(cur, key, value)

    for r in state.of(Run):
        for cws, cval in r.claims.items():
            if cval in tags:
                update(r, cws)
    for x in dropped:
        if (r := hosts.release_run(state, x.id)) is not None:
            xws = x.workspace or (ws if x.id == dropped[0].id else None) or (run_resource(r) if is_cur else None)
            if xws:
                update(r, xws)
    return state.put(*touched.values()) if touched else state


def tracked_release(state: State, event: Event, id: str, stream: str, ws: str | None = None) -> Result:
    if (cur := hosts.release_run(state, id)) is None:
        return release(state, event, id, stream, ws=ws)
    if ws and (holder := workspace_holder(state, ws)) is not None:
        return state.put(set_claim(cur, ws, f"xfer:{holder}")), []
    if ws and (dup := next((x for x in state.live(model.Release) if release_ws(state, x) == ws), None)) is not None:
        return state.put(set_claim(cur, ws, wait_tag(dup))), []
    rid = id if id.startswith("release-") else f"release-{id}"
    state, rel = release(state, event, id, stream, ws=ws)
    if (res := ws or run_resource(cur)) and isinstance(live := state.subjects.get(rid), model.Release) and live.open:
        state = state.put(set_claim(state[cur.id], res, wait_tag(live)))
    return state, rel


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


def stopped_why(s: Mapping[str, Subject], id: str | None) -> str | None:
    ln = s.get(id) if id else None
    return f"{id} is stopped: {ln.stopped}" if isinstance(ln, Lane) and ln.stopped is not None else None


def lane_stopped(state: State, id: str | None) -> bool:
    return stopped_why(state.subjects, id) is not None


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
        if p.returned or p.gone or not (p.ref or p.open) or "task" in p.doc:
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
    return (isinstance(about := state.subjects.get(run.about), Task) and not about.open) or lane_stopped(
        state, lane_of_run(state, run)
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
            note = ask.brief or f"({lane_id} is stopped: {lane.stopped})"
            return route(state, event, replace(ask, brief=note), cleanup_target(state, lane_id, lane.cleanup_owner))
        return state.put(lane, replace(ask, lane=lane_id, front=None, wait=None, stopped=lane.stopped)), []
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


def claimed_ws(state: State, run: Run, data: Mapping[str, Any]) -> tuple[str, str] | None:
    stream, ws = data.get("stream"), data.get("workspace")
    ok = run.stream is None and host(run) in ("remote", BOX)
    fresh = isinstance(stream, str) and isinstance(ws, str) and bool(ws) and ws not in run.handed
    return (stream, ws) if ok and fresh and not same_retained(state, run, ws) else None


def ended(state: State, event: Event, run: Run, outcome: str, reason: str | None = None) -> Result:
    data, claimed = event.data, claimed_ws(state, run, event.data)
    run = replace(hand_off(run, claimed[1]), stream=claimed[0]) if claimed else run
    if not run.open:
        if not claimed:
            return state, []
        state, rel = tracked_release(state.put(run), event, run.id, claimed[0], claimed[1])
        state, told = ensure_cleanup(state, event, lane_of_run(state, run))
        return state, [*rel, *told]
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
            t, effects, kept, lid = state[run.about], [], False, lane_of_run(state, run)
            if t.open:
                tried = [r.outcome for r in state.of(Run) if r.about == t.id].count(outcome)
                lost, retry = outcome == "lost", tried == 1 and outcome in ("unstarted", "lost")
                kept = lost and retry and host(run) == "remote" and bool(run.workspace)
                state = state.defect(f"host.lost:{host(run)}") if lost else state
                state = state.put(replace(t, wait=OWNER if retry else None, outcome=None if retry else outcome))
                if not retry and not ((c := state.subjects.get(t.needs.get("follow"))) and c.open):
                    rest = outcome == "ok" and t.needs.get("batch") and any(x.ask == t.ask for x in state.live(Task))
                    state, effects = settle(deliver(state, t.lane, event, t.ask, wake=not rest), t.lane, event)
            if outcome == "lost" and host(run) == "local" and "stop did not finish" in (text or ""):
                state, told = ensure_cleanup(state, event, lid)
                effects += told
            keep_ws = kept and not lane_stopped(state, lid)
            busy = state[t.id].open or any(r.about == t.id and r.role != "judge" for r in state.live(Run))
            rel_ws = claimed[1] if claimed else run.workspace
            targets = [(run, rel_ws)] if run.stream is not None and holds(run) and not keep_ws else []
            if not busy and (ret := retained(state, t.id)) and ret.id != run.id and ret.workspace != rel_ws:
                targets.append((ret, ret.workspace))
            for x, xws in targets:
                state, rel = tracked_release(state, event, x.id, x.stream, xws)
                effects += rel
            state, more = schedule(state, event)
            return state, [*effects, *more]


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
            out = stopped_outcome(state, subject) if task_stopped(state, subject) else {}
            return ended(
                state, event, subject, out.get("outcome", "lost"), out.get("result", "lost: run never started")
            )
        case Run():
            stopped = task_stopped(state, subject)
            if subject.lapses >= HEARTBEAT_LIMIT:
                why = "lost: stop did not finish" if stopped else f"lost: no heartbeat ({HEARTBEAT_LIMIT - 1} checks)"
                return ended(state, event, subject, "lost", why)
            lapsed = replace(subject, lapses=subject.lapses + 1, wait=Wait(deadline=event.at + CHECK_LEASE))
            act = "run.stop" if stopped or subject.lapses >= HEARTBEAT_LIMIT - 1 else "run.check"
            return state.put(lapsed), [Effect(act, {"run": subject.id})]
        case Post() if "task" in subject.doc:
            t = Task(wait=OWNER, **subject.doc["task"])
            if lane_stopped(state, t.lane):
                t = replace(t, wait=None, outcome="stopped", why=state[t.lane].stopped)
            return schedule(state.put(replace(subject, wait=None), t), event)
        case Post() if subject.draft or subject.tries < PUBLISH_TRIES:
            return publish(state, event, replace(subject, draft=False, tries=subject.tries + 1))
        case Post():
            state, about = state.put(replace(subject, wait=None)).defect("post.lost"), state[subject.about]
            if subject.folded or subject.gone or (subject.ref and not about.open):
                return state, []
            return returned(state, event, subject, [f"it could not be delivered after {subject.tries} tries"])
        case model.Release():
            tries = subject.tries + 1
            state = state.defect("host.unreleased") if tries == RELEASE_TRIES else state
            state, more = release(state, event, subject.id, subject.stream, tries, subject.workspace, gen=subject.gen)
            if tries == RELEASE_TRIES:
                hit = [r for r in state.of(Run) if wait_tag(subject) in r.claims.values()]
                if (own := hosts.release_run(state, subject.id)) is not None and not (
                    subject.workspace and claim_ok(own.claims.get(subject.workspace))
                ):
                    hit.append(own)
                for lid in sorted({lid for r in hit if (lid := lane_of_run(state, r))}):
                    state, told = ensure_cleanup(state, event, lid)
                    more = [*more, *told]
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
    lid, ws = lane_of_run(state, run), data.get("workspace")
    fresh, stopped = run.stream is None and data.get("stream") is not None, not run.open or task_stopped(state, run)
    kept = {k: data[k] for k in ("host", "attach", "model", "stream", *(["workspace"] * run.open)) if k in data}
    lease = Wait(deadline=event.at + (CHECK_LEASE if stopped else RUN_LEASE)) if run.open else None
    is_cur = not ws and isinstance(h := data.get("host"), str) and h.startswith(f"{CURSOR}:")
    res = ws or (h.removeprefix(f"{CURSOR}:") if is_cur else None)
    if (
        run.open
        and res
        and (stale := [x for x in state.live(model.Release) if release_target(state, x) == (res, is_cur)])
    ):
        state = settle_releases(state, stale, res, f"xfer:{run.id}", is_cur=is_cur, skip=run.id)
    can_rel = not run.open and holds(run) and not (ws and (ws in run.handed or same_retained(state, run, ws)))
    if run.open:
        claims = {k: v for k, v in run.claims.items() if k != res} if res else run.claims
        run = replace(run, claims=claims, handed=frozenset())
    elif can_rel:
        run = hand_off(run, res)
    pid = run.pid if run.pid is not None else data.get("pid")
    run = replace(run, **kept, pid=pid, wait=lease, read=max(run.read, data.get("read", 0)))
    if not run.open and fresh and host(run) == "local":
        run = replace(run, late_local=True)
    state = state.put(run)
    state, rel = tracked_release(state, event, run.id, data["stream"], ws) if can_rel else (state, [])
    state, told = ensure_cleanup(state, event, lid) if fresh else (state, [])
    stop = [Effect("run.stop", {"run": run.id}), *([] if host(run) == CURSOR else rel), *told]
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
    run = replace(
        run, wait=lease, progress=step, stepped=stepped, pid=data["pid"] if data.get("pid") is not None else run.pid
    )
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
HANDLERS["run.ended"] = lambda s, e: ended(s, e, s[e.subject], e.data["outcome"])


def label(state: State, doc: Mapping[str, Any]) -> str:
    if (drawn := Doc.of(doc)).title:
        return drawn.title
    change = next(b.change for b in drawn.blocks if isinstance(b, Change))
    return prcard.card(asdict(state[change]), "", None)["title"]


def decide_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    target = subjects.get(subject)
    lane = target.id if isinstance(target, Lane) else target.lane if isinstance(target, Ask | model.Record) else None
    if why := stopped_why(subjects, lane):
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
    if not (task := state[event.subject]).open:
        return state, []
    runs = [r for r in state.live(Run) if r.about == task.id and r.role != "judge"]
    lease = Wait(deadline=event.at + CHECK_LEASE)
    stopped = [replace(r, held=None, lapses=max(r.lapses, 1), wait=lease) for r in runs]
    out = "answered" if (parent_task := task.role == "parent") else "stopped"
    state = state.put(replace(task, wait=None, outcome=out, why=event.data["why"]), *stopped)
    left = isinstance(ask := state.subjects.get(task.ask), Ask) and ask.open and not waiting(state, ask)
    if parent_task or (state[task.lane].run is None and left):
        state = deliver(state, task.lane, event, task.ask)
    state, effects = settle(state, task.lane, event)
    r = None if runs else retained(state, task.id)
    state, rel = tracked_release(state, event, r.id, r.stream, r.workspace) if r else (state, [])
    return state, [*effects, *rel, *(Effect("run.stop", {"run": r.id}) for r in runs)]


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
RULES["task"] = lambda s, sub, _: stopped_why(s, getattr(s.get(sub), "lane", None))
RULES["lane.asked"] = lambda s, sub, d: (
    stopped_why(s, sub)
    or (None if isinstance(s.get(d.get("from", "")), Ask) or "from" not in d else f"{d['from']} is not an ask")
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
    if not (isinstance(rel := state.subjects.get(event.subject), model.Release) and rel.open):
        return state, []
    rws, is_cur = release_target(state, rel)
    ws = rws or (event.data.get("workspace") if isinstance(event.data.get("workspace"), str) else None)
    is_cur = is_cur or (isinstance(h := event.data.get("host"), str) and h.startswith(f"{CURSOR}:"))
    ok = not bool(event.data.get("shared"))
    if ok:
        clear = bool(ws) and workspace_holder(state, ws, cursor=is_cur) is None
        same = (
            [x for x in state.live(model.Release) if x.id != rel.id and release_target(state, x) == (ws, is_cur)]
            if clear
            else []
        )
        return settle_releases(state, [rel, *same], ws, f"ok:{event.seq}", is_cur=is_cur), []
    if holder := workspace_holder(state, ws, cursor=is_cur):
        return settle_releases(state, [rel], ws, f"xfer:{holder}", is_cur=is_cur), []
    other = next(
        (x for x in state.live(model.Release) if x.id != rel.id and release_target(state, x) == (ws, is_cur)), None
    )
    val = wait_tag(other) if other is not None else "unverified"
    return settle_releases(state, [rel], ws, val, is_cur=is_cur), []


def live_lane(subjects: Mapping[str, Subject], id: str | None) -> bool:
    return bool(id and (id == MAIN or (isinstance(ln := subjects.get(id), Lane) and ln.stopped is None)))


def cleanup_target(state: State, lane_id: str, owner: str | None = None) -> str:
    if owner != lane_id and live_lane(state.subjects, owner):
        return owner
    cur, seen = getattr(state.subjects.get(lane_id), "parent", None), {lane_id}
    while cur and cur not in seen:
        if live_lane(state.subjects, cur):
            return cur
        seen.add(cur)
        cur = getattr(state.subjects.get(cur), "parent", None)
    return MAIN


def lane_stop_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(subjects.get(subject), Lane):
        return f"{subject} is not a lane"
    if subject in (MAIN, META):
        return f"cannot stop controlling lane {subject}"
    if not isinstance(why := data.get("why"), str) or not why.strip():
        return "stop-lane needs a non-empty why"
    if (owner := data.get("owner")) is None:
        return None
    who = owner.strip() if isinstance(owner, str) else ""
    if who and who != subject and live_lane(subjects, who):
        return None
    return f"{owner!r} must be a surviving live ccu lane or {MAIN}"


RULES["lane.stopped"] = lane_stop_rule


def claim_row(
    state: State,
    r: Run,
    ws: str | None,
    *,
    is_cur: bool,
    rels: list[model.Release],
    stopped_at: float | None,
    stopped_seq: int | None,
) -> tuple[bool | str | None, str | None, bool]:
    val = r.claims.get(ws) if ws else None
    live = [x for x in rels if (release_target(state, x) == (ws, is_cur) if ws else not x.workspace)]
    if isinstance(val, str) and val.startswith("rel:"):
        ref = state.subjects.get(val[4:].rpartition("@")[0])
        if isinstance(ref, model.Release) and ref.open and wait_tag(ref) == val and ref not in live:
            live = [*live, ref]
    if live:
        return ("releasing" if any(x.tries < RELEASE_TRIES for x in live) else "failed"), None, True
    if claim_ok(val):
        ok = (
            stopped_seq is None
            or int(val[3:]) >= stopped_seq
            or (r.outcome == "stopped" and (r.finished is None or stopped_at is None or r.finished >= stopped_at))
        )
        return True, None, ok
    if isinstance(val, str) and val.startswith("xfer:"):
        return "transferred", val[5:], True
    if val is not None:
        return False, None, True
    ret = (
        not is_cur
        and bool(ws)
        and isinstance(t := state.subjects.get(r.about), Task)
        and t.open
        and retained(state, t.id) == r
        and r.workspace == ws
    )
    if ret or (not r.open and r.stream is None and holds(r) and (r.workspace or r.host)):
        return False, None, True
    stop_fail = host(r) == "local" and r.outcome == "lost" and "stop did not finish" in (r.result or "")
    return None, None, r.open or r.late_local or stop_fail


def cleanup_runs(state: State, lane_id: str) -> list[dict[str, Any]]:
    lane = state.subjects.get(lane_id)
    stopped_at = lane.stopped_at if isinstance(lane, Lane) else None
    stopped_seq = lane.stopped_seq if isinstance(lane, Lane) else None
    live_rels: dict[str, list[model.Release]] = defaultdict(list)
    for rel in state.live(model.Release):
        if (r := hosts.release_run(state, rel.id)) is not None and lane_of_run(state, r) == lane_id:
            live_rels[r.id].append(rel)
    runs = sorted(
        (r for r in state.of(Run) if r.role != "judge" and lane_of_run(state, r) == lane_id),
        key=lambda r: seq(r.id),
    )
    out: list[dict[str, Any]] = []
    for r in runs:
        rels = sorted(live_rels.get(r.id, ()), key=lambda x: x.id)
        prim = next((x for x in rels if x.id == f"release-{r.id}"), None)
        extra = [x for x in rels if x is not prim]
        h, is_cur = r.host or "", (r.host or "").startswith(f"{CURSOR}:")
        ws = r.workspace or (prim.workspace if prim else None) or (h.removeprefix(f"{CURSOR}:") if is_cur else None)
        base = {"id": r.id, "role": r.role, "outcome": r.outcome}
        has_main = (
            r.open
            or ws is not None
            or prim is not None
            or ((r.pid is not None or r.host is not None or r.late_local) and not extra and not r.claims)
        )

        def add(target: str | None, cur_flag: bool, rel_list: list[model.Release], meta: dict[str, Any]) -> bool:
            st, holder, keep = claim_row(
                state, r, target, is_cur=cur_flag, rels=rel_list, stopped_at=stopped_at, stopped_seq=stopped_seq
            )
            if not keep:
                return False
            tail = ({"agent": target} if cur_flag else {"workspace": target}) if target else {}
            out.append(base | meta | {"released": st} | tail | ({"holder": holder} if holder else {}))
            return True

        emitted = has_main and add(ws, is_cur, rels, {"host": r.host, "pid": r.pid})
        seen = {ws} if ws and (emitted or has_main) else set()
        row_meta = {"host": None, "pid": None} if emitted else {"host": r.host, "pid": r.pid}
        for rel in extra:
            if not (ews := rel.workspace) or ews not in seen:
                if add(ews, False, rels if ews else [rel], row_meta) and ews:
                    seen.add(ews)
        for cws in r.claims:
            if cws not in seen and add(cws, is_cur and cws == ws, rels, row_meta):
                seen.add(cws)
    return out


def cleanup_tasks(state: State, lane_id: str | None = None) -> list[Task]:
    return [
        t
        for t in state.live(Task)
        if (cf := t.needs.get("cleanup_for")) and (lane_id is None or cf == lane_id) and not lane_stopped(state, t.lane)
    ]


def cleanup_waiting(state: State, lane_id: str) -> bool:
    busy = {r.about for r in state.live(Run) if r.held is None}
    return any(t.id not in busy for t in cleanup_tasks(state, lane_id))


def cleanup_wait_ids(state: State, task: Task) -> set[str]:
    cf = task.needs["cleanup_for"]
    other = {o.id for o in cleanup_tasks(state, cf) if o.id != task.id}
    return hosts.cleanup_blockers(state, cf) | {r.id for r in state.live(Run) if r.held is None and r.about in other}


def needs_cleanup(state: State, lane_id: str) -> bool:
    tasks = [t for t in state.of(Task) if t.needs.get("cleanup_for") == lane_id]
    last = max(tasks, key=lambda t: seq(t.id), default=None)
    return bool(hosts.cleanup_blockers(state, lane_id)) or not (last and not last.open and last.outcome == "ok")


def ensure_lane(state: State, lane_id: str) -> State:
    if lane_id in state.subjects:
        return state
    return state.put(Lane(id=lane_id, wait=OWNER, channel=model.dashboard(lane_id)))


def ensure_cleanup(state: State, event: Event, lid: str | None) -> Result:
    if not (lane_stopped(state, lid) and not cleanup_waiting(state, lid)):
        return state, []
    owner = cleanup_target(state, lid, state[lid].cleanup_owner)
    return assign_cleanup(state, event, lid, state[lid].stopped, owner, fresh=True)


def notify_cleanup(state: State, event: Event, lane_id: str) -> Result:
    owner = cleanup_target(state, lane_id, state[lane_id].cleanup_owner)
    return settle(deliver(ensure_lane(state, owner), owner, event), owner, event)


def assign_cleanup(state: State, event: Event, lane_id: str, why: str, owner: str, *, fresh: bool = False) -> Result:
    effects: list[Effect] = []
    for old in [t for t in cleanup_tasks(state, lane_id) if t.lane != owner]:
        why_re = f"reassigned to {owner}"
        state, more = stop_task(state, replace(event, subject=old.id, data={"why": why_re}))
        if isinstance(oa := state.subjects.get(old.ask), Ask) and oa.open and not waiting(state, oa):
            state = state.put(replace(oa, wait=None, stopped=why_re))
        effects += more
    state = ensure_lane(state, owner)
    brief = (
        f"Verify cleanup for stopped {lane_id} ({why}): report harness resources from cleanup_runs; "
        "external cloud resources are unknown absent verified teardown evidence."
    )
    needs = {"cleanup_for": lane_id, "external_cloud": "unknown"}
    unheld = {r.about for r in state.live(Run) if r.held is None} if fresh else set()
    if cur := next((t for t in cleanup_tasks(state, lane_id) if t.lane == owner and t.id not in unheld), None):
        blks = cleanup_wait_ids(state, cur)
        has_run = any(r.about == cur.id for r in state.live(Run))
        wait = cur.wait if has_run else (until(*blks) if blks else OWNER)
        state = state.put(replace(cur, brief=brief, needs={**cur.needs, **needs}, wait=wait))
    else:
        aid, tid = f"ask-{event.seq}.cleanup.{lane_id}", f"task-{event.seq}.cleanup.{lane_id}"
        ask = Ask(id=aid, wait=OWNER, words=f"Verify cleanup for {lane_id}", source=aid, lane=owner)
        task = Task(
            id=tid, wait=OWNER, ask=aid, lane=owner, rank=state[owner].rank, role="operator", brief=brief, needs=needs
        )
        blks = cleanup_wait_ids(state, task)
        state = state.put(ask, replace(task, wait=until(*blks) if blks else OWNER))
    state, sched = schedule(state, event)
    state, settled = settle(state, owner, event)
    return state, [*effects, *sched, *settled]


@on("lane.stopped")
def stop_lane(state: State, event: Event) -> Result:
    from . import changes

    lane_id, why = event.subject, event.data["why"].strip()
    explicit = raw.strip() or None if isinstance(raw := event.data.get("owner"), str) else None
    lane: Lane = state[lane_id]
    eff_owner = cleanup_target(state, lane_id, explicit or lane.cleanup_owner)
    lane = replace(
        lane,
        stopped=why,
        stopped_at=lane.stopped_at or event.at,
        stopped_seq=lane.stopped_seq or event.seq,
        cleanup_owner=eff_owner,
        pending=(),
        held=(),
        asks=frozenset(),
    )
    updates: list[Subject] = [lane]
    effects, undo_decs, closed_tasks, lease = [], [], set(), Wait(deadline=event.at + CHECK_LEASE)
    for s in list(state.subjects.values()):
        if not s.open:
            continue
        if isinstance(s, Run) and lane_of_run(state, s) == lane_id:
            if s.role == "judge" or (s.held is not None and s.stream is None):
                updates.append(stop_run(s, why, event.at))
                if s.role != "judge" and isinstance(state.subjects.get(s.about), Task):
                    closed_tasks.add(s.about)
                lane = updates[0] = replace(lane, run=None) if s.id == lane.run else lane
            else:
                updates.append(replace(s, held=None, lapses=max(s.lapses, 1), wait=lease))
                effects += [Effect("run.stop", {"run": s.id})] if s.stream is not None else []
        elif (
            isinstance(s, model.Undo)
            and isinstance(d := state.subjects.get(s.decision), Decision)
            and d.lane == lane_id
        ):
            updates.append(replace(s, wait=None))
            undo_decs.append(d.id)
        elif getattr(s, "lane", None) != lane_id:
            continue
        elif isinstance(s, Task):
            updates.append(replace(s, wait=None, outcome="stopped", why=why))
            closed_tasks.add(s.id)
        elif isinstance(s, Ask):
            updates.append(replace(s, wait=None, front=None, stopped=why))
        elif isinstance(s, changes.Change):
            if s.queued:
                updates.append(replace(s, wait=Wait(deadline=max(s.active, event.at) + changes.IDLE)))
                effects.append(changes.read(s))
            else:
                updates.append(replace(s, wait=None))
        elif type(s).__name__ == "Curation":
            updates.append(replace(s, wait=None))
    state = state.put(*updates)
    busy_tasks = {r.about for r in state.live(Run) if r.role != "judge" and lane_of_run(state, r) == lane_id}
    for tid in sorted(closed_tasks - busy_tasks):
        if ret := retained(state, tid):
            state, rel = tracked_release(state, event, ret.id, ret.stream, ret.workspace)
            effects += rel
    cards = [p for did in undo_decs for p in decision_cards(state.subjects, state[did]) if p.ref and not p.draft]
    state, more = sync_posts(state, event, cards)
    effects += more
    for d in [d for d in state.live(Decision) if d.lane == lane_id]:
        state, more = withdraw(state, event, d.id, f"lane stopped: {why}")
        effects += more
    if needs_cleanup(state, lane_id):
        state, clean_eff = assign_cleanup(state, event, lane_id, why, eff_owner)
        effects += clean_eff
    deps = [ln for ln in state.of(Lane) if ln.id != lane_id and ln.stopped is not None and ln.cleanup_owner == lane_id]
    for dep in deps:
        nxt = cleanup_target(state, dep.id, explicit)
        state = state.put(replace(dep, cleanup_owner=nxt))
        if needs_cleanup(state, dep.id):
            msg = f"Cleanup owner {lane_id} for stopped {dep.id} stopped; reassigned to {nxt}."
            state, re_eff = assign_cleanup(state, event, dep.id, dep.stopped, nxt)
            effects += [Effect("operator.tell", {"about": dep.id, "lane": dep.id, "text": msg}), *re_eff]
    return state, effects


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


def lane_work(state: State) -> tuple[list[Lane], set[str], dict[str, set[str]], set[str], list[Any]]:
    lanes, decs, work, direct, devs = [], set(), {}, set(), []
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
                    decs.add(lid)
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
        wk = work.get(ln.id)
        waits[ln.id] = until(ln.run) if ln.run else Wait(frozenset(wk), owner=ln.id in decs) if wk else None
    moved: list[Subject] = [replace(ln, wait=waits[ln.id]) for ln in lanes if waits[ln.id] != ln.wait]
    moved += [replace(r, wait=None) for r in devs if waits.get(r.lane, True) is None and r.wait == until(r.lane)]
    return state.put(*moved) if moved else state


def sync_cleanup(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    busy, ready = {r.about for r in state.live(Run)}, False
    for t in (t for t in cleanup_tasks(state) if t.id not in busy):
        blks = cleanup_wait_ids(state, t)
        if t.wait != (want := until(*blks) if blks else OWNER):
            state, ready = state.put(replace(t, wait=want)), ready or not blks
    if not ready:
        return state, effects
    state, more = schedule(state, event)
    return state, [*effects, *more]


def undo_rule(s: Mapping[str, Subject], id: str, _: Mapping[str, Any]) -> str | None:
    d, u = s.get(id), s.get(f"undo-{id}")
    if isinstance(d, Decision) and (why := stopped_why(s, d.lane)):
        return why
    if not isinstance(d, Decision) or d.open or d.answer is None or d.closed is not None or (u and u.open):
        return None
    return UNDO_PASSED


RULES["decision.undone"] = undo_rule

AFTER.extend([closed_child, sync_cleanup])
