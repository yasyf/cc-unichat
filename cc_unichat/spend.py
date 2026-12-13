from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from . import reduce
from .changes import Approval, Change, PastQueue, read, setting
from .hosts import META, PROFILES, capped, generations, holds, local, queued, runnable, running, seq, task_order
from .meta import Defect
from .model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, dashboard, until
from .reduce import AFTER, HANDLERS, JUDGE_LEASE, RUN_LEASE, WAKE, Result, addressed, on, publish

BUDGET, DEFAULT, RAISE, KEEP = "budget", PROFILES["budget"], "Raise", "Keep the stop"
RANKS = {"0": "incident", "1": "priority", "2": "other", "meta": "meta"}
KINDS = {"cache_creation_input": "cache_write", "cache_read_input": "cache_read"}
core_decided = {k: reduce.HANDLERS[k] for k in ("decision.answered", "decision.undone")}


@dataclass(frozen=True, kw_only=True)
class Budget(Subject):
    ceilings: Mapping[str, float]
    meta: float
    zone: str
    long_run_hours: float | None = None
    caps: Mapping[str, int] | int | None = None
    job_caps: int | None = None
    repo_caps: Mapping[str, Mapping[str, int]] = field(default_factory=dict)


@dataclass(frozen=True, kw_only=True)
class Raise(Decision):
    key: str
    day: str
    amount: float
    label: str


def budget(state: State) -> Budget:
    ceilings = {str(r): float(d) for r, d in DEFAULT["ceilings"].items()}
    default = Budget(id=BUDGET, wait=None, ceilings=ceilings, meta=DEFAULT["meta"], zone=DEFAULT["zone"])
    return state.subjects.get(BUDGET) or default


def bounds(at: float, zone: str) -> tuple[float, float]:
    day = datetime.fromtimestamp(at, tz := ZoneInfo(zone)).date()
    return datetime.combine(day, time(), tz).timestamp(), datetime.combine(day + timedelta(1), time(), tz).timestamp()


def today(at: float, zone: str) -> str:
    return datetime.fromtimestamp(at, ZoneInfo(zone)).date().isoformat()


def clock(state: State, ts: float, fmt: str = "%a %-I:%M %p %Z") -> str:
    return datetime.fromtimestamp(ts, ZoneInfo(budget(state).zone)).strftime(fmt)


def lane_of(state: State, id: str) -> str | None:
    match state.subjects.get(id):
        case Defect():
            return META
        case Run(lane=None, about=about) | Post(about=about):
            return lane_of(state, about)
    return reduce.lane_of(state, id)


def answered_card(state: State, ask: Ask) -> Decision | None:
    if ask.origin and isinstance(src := state.subjects.get(ask.origin), Ask) and (card := answered_card(state, src)):
        return card
    if not isinstance(card := state.subjects.get(ask.about or ""), Decision):
        return None
    if ask.lane is None or (card.answer is not None and ask.words.strip().casefold() == card.answer.strip().casefold()):
        return card
    if ask.open or any(
        not isinstance(s, Ask | Run | Defect) and ask.id in (getattr(s, "ask", None), getattr(s, "about", None))
        for s in state.subjects.values()
    ):
        return None
    return card


def ask_of(state: State, id: str) -> str | None:
    match sub := state.subjects.get(id):
        case Ask(id=aid):
            return aid
        case Run(about=about, asks=asks) if isinstance(state.subjects.get(about), Lane):
            found = [a for aid in asks if isinstance(a := state.subjects.get(aid), Ask)]
            real = [a for a in found if answered_card(state, a) is None] or found
            return real[0].id if len(real) == 1 else None
        case _ if about := getattr(sub, "about", None):
            return ask_of(state, about)
    return found.id if (found := reduce.owning(state, id)) else None


def rank(state: State, run: Run | None = None) -> str:
    found = state.subjects.get((lane := META if run is None else lane_of(state, run.id)) or "")
    return str(found.rank) if isinstance(found, Lane) else "0" if run and lane is None and run.role == "judge" else "2"


def spent(state: State, at: float, zone: str) -> list[Run]:
    start, end = bounds(at, zone)
    done = [r for r in state.of(Run) if r.finished is not None and start <= r.finished < end]
    return [*done, *(r for r in state.live(Run) if r.held is None)]


def day_raises(state: State, key: str, day: str) -> tuple[list[Raise], list[Raise]]:
    of = [r for r in state.of(Raise) if r.key == key and r.day == day]
    bases = sorted((r for r in of if not r.label), key=lambda r: seq(r.id))
    return bases, [r for r in of if r.label and (not bases or seq(r.id) >= seq(bases[-1].id))]


def raise_delta(r: Raise, ans: str | None = None) -> float | None:
    t = r.answer if ans is None else ans
    m = re.fullmatch(rf"{RAISE} \$(\d+(?:,\d{{3}})*) today", t) if isinstance(t, str) else None
    return r.amount if r.label and t == r.label else float(m[1].replace(",", "")) if m else None


def allowance(state: State, key: str, at: float) -> float:
    return budget(state).meta * ceiling(state, rank(state), at) if key == "meta" else budget(state).ceilings[key]


def ceiling(state: State, key: str, at: float) -> float:
    bases, after = day_raises(state, key, today(at, budget(state).zone))
    total = (bases[-1].amount if bases else allowance(state, key, at)) + sum(d for r in after if (d := raise_delta(r)))
    return min(total, ceiling(state, rank(state), at)) if key == "meta" else total


def ceiling_refusal(state: State, subject: str, data: Mapping[str, Any], at: float, local: bool = True) -> str | None:
    if not local or data.get("run"):
        return "only a local operator session may change today's meta ceiling"
    if subject != BUDGET:
        return f"expected subject {BUDGET}, not {subject}"
    amt, src, day = data.get("ceiling"), data.get("source"), data.get("day")
    if type(amt) not in (int, float) or not (0 < amt < float("inf")):
        return "ceiling must be a positive dollar amount"
    if not isinstance(src, str) or not (src := src.strip()):
        return "source must name the owner authorization"
    if day != (cur := today(at, zone := budget(state).zone)):
        return f"day must be today ({cur} in {zone}), not {day!r}"
    if float(amt) > (cap := ceiling(state, key := rank(state), at)):
        return f"meta ceiling ${amt:,.2f} exceeds rank {key} ceiling ${cap:,.2f}"
    if prev := next((r for r in day_raises(state, "meta", day)[0] if r.closed == src), None):
        how = f"applied for {day}" if prev.amount == float(amt) else f"used on {day} for ${prev.amount:,.2f}, not"
        return f"authorization {src!r} was already {how} ${float(amt):,.2f}"
    return None


def used(state: State, key: str, at: float) -> float:
    runs = spent(state, at, budget(state).zone)
    return sum(r.dollars for r in runs if (lane_of(state, r.id) == META if key == "meta" else rank(state, r) == key))


def stopped(state: State, run: Run, at: float) -> tuple[str, Wait] | None:
    for key in (rank(state, run), *(("meta",) if lane_of(state, run.id) == META else ())):
        if used(state, key, at) >= ceiling(state, key, at):
            return key, until(BUDGET)
    live = (r for r in state.live(Run) if r.held is None and r.id != run.id and local(r))
    locals = [r.id for r in live if run.role not in ("owner", "side") or r.role in ("owner", "side")]
    if local(run) and len(locals) >= PROFILES["hosts"]["local"] and not answers_owner(state, run):
        return "local", until(*locals)
    if capped(run.role) and isinstance(task := state.subjects.get(run.about), Task):
        held, cap = running(state, task, exclude=run.id)
        if len(held) >= cap:
            return "host", until(*held)
    return None


def answers_owner(state: State, run: Run) -> bool:
    ids = {*run.asks, run.about}
    mine = (a for a in state.live(Ask) if a.id in ids or (run.role == "owner" and a.lane == run.lane))
    said = [a for a in mine if a.source != a.id and a.source not in state.subjects]
    return any(not any(p.ref for p in reduce.told(state, ask)) for ask in said)


def late_usage(run: Run, data: Mapping[str, Any]) -> dict[str, Any]:
    paid = (data.get("dollars") or 0) > 0 or any(v > 0 for v in (data.get("tokens") or {}).values())
    if run.open or run.dollars > 0 or any(v > 0 for v in run.tokens.values()) or not paid:
        return {}
    return {k: data[k] for k in ("dollars", "tokens", "session", "model") if data.get(k) is not None}


def record(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    was, d = before.subjects.get(event.subject), event.data
    if event.kind in ("run.alive", "run.ended", "deadline.fired", "run.usage") and isinstance(was, Run):
        late = event.kind == "run.usage"
        if not (cur := state.subjects.get(was.id) if (bool(late_usage(was, d)) if late else was.open) else None):
            return state, effects
        dollars = was.dollars if d.get("dollars") is None else d["dollars"]
        tokens = Counter(was.tokens if d.get("tokens") is None else d["tokens"])
        session = d.get("session") if (late or event.kind == "run.ended") and d.get("tokens") else None
        for earlier in [r for r in before.of(Run) if session is not None and r.session == session and r.id != was.id]:
            dollars -= earlier.dollars
            tokens.subtract(earlier.tokens)
        extra = {k: getattr(cur, k) or d.get(k) for k in (("model", "session") if late else ())}
        return state.put(replace(cur, dollars=dollars, tokens=dict(tokens), **extra)), effects
    if event.kind in ("judge.answered", "post.rewritten") and (calls := d.get("spent")):
        lane = lane_of(state, event.subject)
        for n, call in enumerate(calls):
            tokens = {f"{call['model']}/{KINDS.get(kind, kind)}": count for kind, count in call["tokens"].items()}
            run = Run(id=f"run-{event.seq}.jev{n}", wait=None, role="judge", about=event.subject, lane=lane)
            fields = dict(model=call["model"], tokens=tokens, dollars=call["dollars"], outcome="ok", finished=event.at)
            state = state.put(replace(run, started=event.at, **fields))
    return state, effects


def run_order(state: State, gens: Mapping[str, int], r: Run) -> tuple[str, bool, int, int, int, int, str]:
    t = state.subjects.get(r.about)
    order = task_order(gens, t) if isinstance(t, Task) else (0, 0, seq(r.id), 0)
    return (rank(state, r), lane_of(state, r.id) == META, *order, r.id)


def gate(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    fresh = {e.data["run"]: e.data for e in effects if e.kind == "run.start" and e.data["run"] in state.subjects}
    state = state.put(*(replace(state[id], held=dict(data)) for id, data in fresh.items())) if fresh else state
    for n, effect in enumerate([e for e in effects if e.kind == "judge"]):
        if (about := state.subjects.get(effect.data.get("about") or "")) is None:
            continue
        run = Run(id=f"run-{event.seq}.judge{n}", wait=until(BUDGET), role="judge", about=about.id, held=effect.data)
        run = replace(run, lane=lane_of(state, about.id))
        if stopped(state.put(run), run, event.at):
            binds = about.open and not isinstance(about, Task) and effect.data["question"] not in ("advice", "picks")
            wait_run = [replace(about, wait=until(run.id))] if binds else []
            state, fresh[run.id] = state.put(run, *wait_run), run.held
            effects = [e for e in effects if e is not effect]
    b, mrank, old_mrank = before.subjects.get(BUDGET), rank(state), rank(before)
    rolled = bool(b and b.wait and b.wait.deadline is not None and event.at >= b.wait.deadline)
    base_set = event.kind == "budget.ceiling" and f"dec-{event.seq}.meta" in state.subjects
    sub = state.subjects.get(f"ask-{event.seq}" if event.kind == "owner.said" else event.subject)
    rid = sub.about if isinstance(sub, Ask) else event.subject
    target = r if isinstance(r := before.subjects.get(rid or ""), Raise) else None
    held = [r for r in state.live(Run) if r.held is not None]
    if not (held or base_set or b is not state.subjects.get(BUDGET) or mrank != old_mrank or target or rolled):
        return state, effects
    plan, old = budget(state), budget(before)
    day, cur = today(event.at, plan.zone), state[target.id] if target else None
    changed = {k for k in plan.ceilings if plan.ceilings[k] != old.ceilings.get(k)}
    changed |= {"meta"} if mrank != old_mrank or plan.meta != old.meta or mrank in changed else set()
    reopened = cur if target and not target.open and cur.open else None
    raised = {target.key} if target and target.open and not cur.open and (raise_delta(cur) or 0) > 0 else set()
    meta_moved = ceiling(state, "meta", event.at) != ceiling(before, "meta", event.at)
    meta_drop = bool(
        (
            reopened
            and reopened.key == mrank
            and (meta_moved or used(state, mrank, event.at) >= ceiling(state, mrank, event.at))
        )
        or (mrank in raised and meta_moved)
    )
    drop = changed | ({reopened.key} if reopened else set()) | ({"meta"} if meta_drop else set())
    if base_set or drop or rolled or (target and target.day != day) or plan.zone != old.zone:
        for r in [r for r in state.of(Raise) if r.label]:
            sup = (base_set and r.key == "meta") or (r.open and r.key in drop and r is not reopened)
            why = "expired" if r.day != day else "superseded" if sup else None
            if why and (r.open or ((u := state.subjects.get(f"undo-{r.id}")) and u.open)):
                ev = replace(event, subject=u.id, data={"deadline": u.wait.deadline}) if not r.open else event
                state, more = reduce.withdraw(state, event, r.id, why) if r.open else reduce.fired(state, ev)
                effects, rolled = [*effects, *more], rolled or why == "expired"
    lost = {r.key for r in before.live(Raise) if r.day == day and not state[r.id].open and state[r.id].answer is None}
    spent_up = (
        event.kind in ("run.alive", "run.ended", "deadline.fired", "run.usage")
        and isinstance(sr := state.subjects.get(event.subject), Run)
        and sr.dollars != getattr(before.subjects.get(event.subject), "dollars", 0.0)
    ) or (event.kind in ("judge.answered", "post.rewritten") and bool(event.data.get("spent")))
    stopping, released, gens = set(), [], generations(state)
    touched = raised | changed | lost | ({"meta"} if base_set or meta_moved else set())
    for run in sorted(held, key=lambda r: run_order(state, gens, r)):
        if reduce.lane_stopped(state, lid := reduce.lane_of_run(state, run)):
            done = replace(run, wait=None, held=None, outcome="stopped", result=f"stopped: {state[lid].stopped}")
            state, stopping = state.put(replace(done, finished=event.at)), stopping | {run.id}
            continue
        if isinstance(t := state.subjects.get(run.about), Task) and not runnable(state, t):
            state, stopping = reduce.sync_waits(state.drop(run.id))[0], stopping | {run.id}
            continue
        if (why := stopped(state, run, event.at)) is None:
            if run.role == "judge":
                about, state = state.subjects.get(run.about), state.drop(run.id)
                if about is not None and about.wait == until(run.id):
                    state = state.put(replace(about, wait=Wait(deadline=event.at + JUDGE_LEASE)))
                released.append(Effect("judge", run.held))
            else:
                state = state.put(replace(run, held=None, started=event.at, wait=Wait(deadline=event.at + RUN_LEASE)))
                released += [] if run.id in fresh else [Effect("run.start", run.held)]
            continue
        key, wait = why
        state, stopping = state.put(replace(run, wait=wait)), stopping | {run.id}
        if wait.until == {BUDGET} and BUDGET not in state.subjects:
            state = state.put(replace(plan, wait=Wait(deadline=bounds(event.at, plan.zone)[1])))
        rkeys = {rank(state, run), *(("meta",) if lane_of(state, run.id) == META else ())}
        if wait.until == {BUDGET} and (run.id in fresh or run.wait != wait or rolled or (touched & rkeys)):
            state, told = tell(state, event, run, key, day)
            released += told
    effects = [*(e for e in effects if e.kind != "run.start" or e.data["run"] not in stopping), *released]
    if reopened or touched or spent_up or (fresh.keys() & stopping) or event.kind in ("task.stopped", "lane.stopped"):
        for r in [r for r in state.live(Raise) if r.day == day]:
            if (doc := raise_doc(state, r.key, event.at, r.amount, r.label)) != r.doc:
                state, more = reduce.redraw(state.put(replace(r, doc=doc)), event, r.id, doc)
                effects = [*(e for e in effects if e not in more), *more]
    return state, effects


def raise_doc(state: State, key: str, at: float, amount: float, label: str) -> dict[str, Any]:
    kind, cap, usd, zone = RANKS[key], ceiling(state, key, at), used(state, key, at), budget(state).zone
    happened = f"{kind.title()} work spent ${usd:,.2f} today against its ${cap:,.2f} ceiling, so its new runs wait."
    matters = f"They start at midnight ({zone}) unless you raise it for today."
    info = dict(ask=None, lane=META, doc={}, key=key, day=today(at, zone), amount=amount, label=label, answer=label)
    next_cap = ceiling(after := state.put(Raise(id=f"dec-{1 << 60}.s", wait=None, **info)), key, at)
    waiting = [r for r in state.live(Run) if r.held is not None and stopped(state, r, at) == (key, until(BUDGET))]
    other_ok = key != "meta" or used(after, rank(state), at) < ceiling(after, rank(state), at)
    starts = next_cap > usd and other_ok and all(stopped(after, r, at) is None for r in waiting)
    detail = "Waiting runs start now." if starts else f"Raises to ${next_cap:,.2f}; runs still wait."
    pick = {"label": label, "detail": detail, "cost": f"up to ${amount:,.0f} more today"}
    opts = [pick, {"label": KEEP, "detail": "Waiting runs start at midnight."}]
    blocks = [{"kind": "story", "happened": happened, "matters": matters}, {"kind": "options", "options": opts}]
    return {"title": f"Today's {kind} work reached its spend ceiling", "blocks": blocks}


def tell(state: State, event: Event, run: Run, key: str, day: str) -> Result:
    ask = ask_of(state, run.id) or max((a.id for a in state.of(Ask) if a.lane == run.lane), key=seq, default=None)
    blocked = any(r.open or r.answer == KEEP or raise_delta(r) == 0 for r in day_raises(state, key, day)[1])
    if not run.lane or run.lane not in state.subjects or blocked or not isinstance(state.subjects.get(ask or ""), Ask):
        return state, []
    amount = allowance(state, key, event.at)
    doc = raise_doc(state, key, event.at, amount, label := f"{RAISE} ${amount:,.0f} today")
    rid = f"{r}.card" if (r := f"dec-{event.seq}.{key}") in state.subjects else r
    r = Raise(id=rid, wait=OWNER, ask=ask, lane=run.lane, doc=doc, key=key, day=day, amount=amount, label=label)
    return publish(s := state.put(r), event, addressed(s, event, f"post-{event.seq}.{rid}", rid, doc))


@on("decision.answered")
@on("decision.undone")
def raise_decided(state: State, event: Event) -> Result:
    if isinstance(r := state.subjects.get(event.subject), Raise):
        ans = event.data.get("answer")
        bad = event.kind == "decision.answered" and (not r.open or (ans != KEEP and raise_delta(r, ans) is None))
        if bad or r.day != today(event.at, budget(state).zone):
            return state, []
    return core_decided[event.kind](state, event)


@on("budget.configured")
def configured(state: State, event: Event) -> Result:
    was = state.subjects.get(BUDGET)
    data, ceilings = event.data, {str(rank): float(dollars) for rank, dollars in event.data["ceilings"].items()}
    wait, get = Wait(deadline=bounds(event.at, data["zone"])[1]), data.get
    optional = {k: get(k) for k in ("caps", "long_run_hours", "job_caps")} | {"repo_caps": get("repo_caps") or {}}
    plan = Budget(id=BUDGET, wait=wait, ceilings=ceilings, meta=data["meta"], zone=data["zone"], **optional)
    lane = state.subjects.get(META) or Lane(id=META, wait=OWNER, channel=dashboard(META))
    state = state.put(plan, replace(lane, channel=data.get("channel", lane.channel)))
    regrade = [read(c) for c in state.live(Change) if c.kind is None and not setting(c.repo, "approval", True)]
    widened = was is not None and (plan.job_caps, plan.repo_caps) != (was.job_caps, was.repo_caps)
    state, more = reduce.schedule(state, event) if widened else (state, [])
    return state, [*regrade, *more]


@on("budget.ceiling")
def meta_ceiling(state: State, event: Event) -> Result:
    if ceiling_refusal(state, event.subject, event.data, event.at) is not None:
        return state, []
    day, amt, src = event.data["day"], float(event.data["ceiling"]), event.data["source"].strip()
    doc = {"title": f"Meta ceiling ${amt:,.2f} on {day}", "blocks": []}
    info = dict(ask=None, lane=META, doc=doc, key="meta", day=day, amount=amt, label="", closed=src, closed_at=event.at)
    return state.put(Raise(id=f"dec-{event.seq}.meta", wait=None, **info)), []


@on("run.held")
def unlaunched(state: State, event: Event) -> Result:
    r = state[event.subject]
    if (
        not r.open
        or r.held is not None
        or not state[r.about].open
        or reduce.lane_stopped(state, reduce.lane_of_run(state, r))
    ):
        return state, []
    return state.put(replace(r, held=dict(event.data), started=None)), []


HANDLERS["run.usage"] = lambda s, _: (s, [])
AFTER.extend([record, gate])
WAKE[Budget] = lambda s, e, p: (s.put(replace(p, wait=Wait(deadline=bounds(e.at, p.zone)[1]))), [])


def model_of(run: Run) -> str | None:
    by: Counter[str] = Counter()
    for k, n in () if run.model else run.tokens.items():
        if m := k.partition("/")[0] if "/" in k else "":
            by[m] += n
    return run.model or (max(by, key=by.__getitem__) if by else None)


def summary(state: State, at: float) -> dict[str, Any]:
    plan, (start, end) = budget(state), bounds(at, budget(state).zone)
    runs = spent(state, at, plan.zone)
    total, kinds = sum(r.dollars for r in runs), defaultdict(int)
    by: dict[str, dict[str, float]] = {k: defaultdict(float) for k in ("lane", "role", "model", "class", "ask")}
    for r in runs:
        if r.dollars:
            lane = lane_of(state, r.id)
            cols = {"lane": lane, "role": r.role, "model": model_of(r), "class": "meta" if lane == META else "product"}
            for k, v in (cols | {"ask": ask_of(state, r.id)}).items():
                by[k][v or "unknown"] += r.dollars
        for key, count in r.tokens.items():
            kinds[key.rpartition("/")[2]] += count
    merged = [c for c in state.of(Change) if c.status == "merged" and start <= c.active < end]
    answered = {p.about for p in state.of(Post) if p.done and start <= p.at < end}
    product = by["class"].get("product", 0.0)
    caps = {RANKS[key]: [used(state, key, at), ceiling(state, key, at)] for key in [*plan.ceilings, "meta"]}
    out = {"day": today(at, plan.zone), "dollars": total, "by": {k: dict(v) for k, v in by.items()}}
    out |= {"tokens": dict(kinds), "ceilings": caps, "per_merged_change": product / len(merged) if merged else None}
    out |= {"per_answered_ask": product / len(answered) if answered else None}
    return out | {"meta_share": by["class"].get("meta", 0.0) / total if total else 0.0, **hosts(state, at)}


def hosts(state: State, at: float) -> dict[str, Any]:
    (start, end), runs = bounds(at, zone := budget(state).zone), spent(state, at, zone)
    loc = [
        {"run": r.id, "role": r.role, "about": r.about, "started": r.started, "finished": r.finished}
        for r in state.of(Run)
        if local(r) and r.started is not None and r.started < end and (r.finished or end) >= start
    ]
    rel = sum(1 for r in runs if r.finished is not None and r.stream and holds(r))
    return {"released": rel, "held": sorted(r.id for r in state.live(Run) if r.held is not None), "local": loc}


def age(started: float | None, at: float) -> str:
    if started is None:
        return "starting"
    s = max(0, int(at - started))
    return f"{s}s" if s < 60 else f"{s // 60}m" if s < 3600 else f"{s // 3600}h{(s % 3600) // 60}m"


def live(state: State, at: float) -> str:
    from . import hosts, pages

    def ref(id: str) -> str:
        return s.change if isinstance(s := state.subjects.get(id), Approval | PastQueue) else id

    lanes = []
    for ln in sorted(state.live(Lane), key=lambda x: x.id):
        asks = [a for a in state.live(Ask) if a.lane == ln.id]
        kids = [ref(s.id) for s in (*state.live(Decision), *state.live(Change), *state.live(Task)) if s.lane == ln.id]
        owner = any(d.lane == ln.id for d in state.live(Decision))
        on = [*filter(None, [ln.run]), *sorted(ln.wait.until), *(ref(i) for a in asks for i in sorted(a.wait.until))]
        on = list(dict.fromkeys([*on, *kids, *(("owner",) if owner else ())]))
        if on:
            lanes.append(f"  {ln.id}  waiting: {', '.join(on[:5])}" + (f" (+{len(on) - 5})" if len(on) > 5 else ""))
    runs = []
    for r in sorted((r for r in state.live(Run) if r.held is None), key=lambda r: (r.started or at, r.id)):
        box = f"{r.host} ({r.workspace})" if r.host and r.workspace and r.workspace != r.host else r.host or r.workspace
        tail = f"  {box}" if box else ""
        runs.append(f"  {r.id}  {r.role}  {r.lane or lane_of(state, r.id) or '-'}  {age(r.started, at)}{tail}")
    gens = generations(state)
    queue = [
        f"  {t.id}  {t.role}  {t.lane}  {(t.title or t.brief.strip().split('\n', 1)[0] or t.id)[:60]}"
        for t in queued(state)
    ] + [
        f"  {r.id}  {r.role}  {r.lane or lane_of(state, r.id) or '-'}  "
        f"held ({'spend' if r.wait and BUDGET in r.wait.until else 'slot'}, {r.about})"
        for r in sorted((r for r in state.live(Run) if r.held is not None), key=lambda r: run_order(state, gens, r))
    ]
    blocked = [
        f"  {t.id}  {t.role}  {t.lane}  blocked by {', '.join(f'{k} ({v})' for k, v in blk.items())}"
        for t in sorted(state.live(Task), key=lambda t: seq(t.id))
        if (blk := hosts.blocked_by(state, t))
    ]
    cards = []
    for d in sorted(state.live(Decision), key=lambda d: (d.lane, d.id)):
        pr = isinstance(d, Approval | PastQueue)
        cid, ch = (d.change, state.subjects.get(d.change)) if pr else (d.id, None)
        title = (ch.title if isinstance(ch, Change) and ch.title else d.title or d.doc.get("title") or cid)[:60]
        cards.append(f"  {cid}  {'pr' if pr else 'decision'}  {d.lane}  {title}")
    idle = [pages.idle_text(*e, one_line=True) for e in pages.idle_entries(state, at)]
    parts = (("Lanes", lanes), ("Running", runs), ("Queued", queue), *(("Blocked", blocked),) * bool(blocked))
    parts = (*parts, ("Open cards", cards), *(("Idle asks", idle),) * bool(idle))
    return "\n".join(f"{name} ({len(rows)}):\n" + "\n".join(rows) if rows else f"{name}: none" for name, rows in parts)


def brief(out: Mapping[str, Any], top: int = 10) -> str:
    def usd(x: float | None) -> str:
        return "-" if x is None else f"${x:,.2f}"

    def ranked(by: Mapping[str, float], n: int | None = None) -> list[str]:
        rows = sorted(by.items(), key=lambda kv: (-kv[1], kv[0]))
        rest = [f"  +{len(rows) - n} more  {usd(sum(v for _, v in rows[n:]))}"] if n is not None and rows[n:] else []
        return [f"  {k}  {usd(v)}" for k, v in rows[:n]] + rest

    caps = [
        f"  {name}  {usd(u)} / {usd(c)}" + ("  OVER" if u > c else "  AT CEILING" if u == c else "")
        for name, (u, c) in out["ceilings"].items()
    ]
    by = out["by"]
    head = [f"Spend {out['day']}: {usd(out['dollars'])}", "Ceilings:", *caps]
    sections = ((f"By lane ({len(by['lane'])})", "lane", top), ("By role", "role", None), ("By model", "model", None))
    rows = [s for title, k, n in sections for s in (f"{title}:", *ranked(by[k], n))]
    tail = [f"Per merged change: {usd(out['per_merged_change'])}", f"Per answered ask: {usd(out['per_answered_ask'])}"]
    return "\n".join([*head, *rows, *tail, f"Meta share: {out['meta_share']:.0%}"])
