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
from .hosts import LOCAL, META, PROFILES, capped, holds, local, queued, running, seq
from .meta import Defect
from .model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, dashboard, until
from .reduce import AFTER, JUDGE_LEASE, RUN_LEASE, WAKE, Result, addressed, on, publish

BUDGET, DEFAULT, RAISE, KEEP = "budget", PROFILES["budget"], "Raise", "Keep the stop"
RANKS = {"0": "incident", "1": "priority", "2": "other", "meta": "meta"}
KINDS = {"cache_creation_input": "cache_write", "cache_read_input": "cache_read"}
USAGE_V, USAGE_FIELDS = 2, ("dollars", "tokens", "session", "usage_key", "model")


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


def rank(state: State, run: Run) -> str:
    found = state.subjects.get((lane := lane_of(state, run.id)) or "")
    return str(found.rank) if isinstance(found, Lane) else "0" if lane is None and run.role == "judge" else "2"


def spent(state: State, at: float, zone: str) -> list[Run]:
    start, end = bounds(at, zone)
    done = [r for r in state.of(Run) if r.finished is not None and start <= r.finished < end]
    return [*done, *(r for r in state.live(Run) if r.held is None)]


def ceiling(state: State, key: str, at: float) -> float:
    day, typed = today(at, budget(state).zone), re.compile(rf"{RAISE} \$([\d,]+) today")
    raises = [(r, typed.fullmatch(r.answer or "")) for r in state.of(Raise) if r.key == key and r.day == day]
    raised = [r.amount if r.answer == r.label else float(m[1].replace(",", "")) for r, m in raises if m]
    return allowance(state, key, at) + sum(raised)


def allowance(state: State, key: str, at: float) -> float:
    plan, rank = budget(state), str(getattr(state.subjects.get(META), "rank", 2))
    return plan.meta * ceiling(state, rank, at) if key == "meta" else plan.ceilings[key]


def used(state: State, key: str, at: float) -> float:
    runs = spent(state, at, budget(state).zone)
    return sum(r.dollars for r in runs if (lane_of(state, r.id) == META if key == "meta" else rank(state, r) == key))


def stopped(state: State, run: Run, at: float) -> tuple[str, Wait] | None:
    for key in (rank(state, run), *(("meta",) if lane_of(state, run.id) == META else ())):
        if used(state, key, at) >= ceiling(state, key, at):
            return key, until(BUDGET)
    live = (r for r in state.live(Run) if r.held is None and r.id != run.id and local(r))
    locals = [r.id for r in live if run.role not in ("owner", "side") or r.role in ("owner", "side")]
    if local(run) and len(locals) >= LOCAL and not answers_owner(state, run):
        return "local", until(*locals)
    if capped(run.role) and isinstance(task := state.subjects.get(run.about), Task):
        held, cap = running(state, task)
        if len(hosts := [id for id in held if id != run.id]) >= cap:
            return "host", until(*hosts)
    return None


def answers_owner(state: State, run: Run) -> bool:
    ids = {*run.asks, run.about}
    mine = (a for a in state.live(Ask) if a.id in ids or (run.role == "owner" and a.lane == run.lane))
    said = [a for a in mine if a.source != a.id and a.source not in state.subjects]
    return any(not any(p.ref for p in reduce.told(state, ask)) for ask in said)


def bound(per: Mapping[str, tuple[int, float]], cums: list[tuple[int, float]], leg: float, at: int = 1 << 62) -> float:
    terms = [t + sum(x for a, x in per.values() if s <= a < at) for s, t in cums if s <= at]
    return max([leg + sum(x for a, x in per.values() if a < at), *terms])


def usage_update(
    state: State, run: Run, data: Mapping[str, Any], at_seq: int, *, late: bool = False, alive: bool = False
) -> tuple[float, dict[str, int], Mapping[str, Any] | None] | None:
    if run.open == late:
        return None
    vals: dict[str, float] = {k: int(v) for k, v in (data.get("tokens") or {}).items() if int(v) > 0}
    vals |= {"": d} if (d := float(data.get("dollars") or 0)) > 0 else {}
    if not vals:
        return None if late else (run.dollars, dict(run.tokens), run.usage)
    final, prev = not late and not alive, run.usage or {}
    uk, sess, prev_g = data.get("usage_key") or None, data.get("session") or None, prev.get("g") or run.session
    g = (uk.partition(":")[0] or sess) if uk and ":" in uk else (sess or prev_g)
    p0 = {k: dict(v) for k, v in (prev.get("p") or {}).items()}
    c0, l0 = list(prev.get("c") or ()), dict(prev.get("l") or {})
    pk = (uk if ":" in uk else f"{g}:{uk}" if g else uk) if uk else None if g and not alive else run.id
    pk = next(iter(p0)) if not uk and alive and len(p0) == 1 else pk
    if run.usage is None:
        base = [(k, v) for k, v in (("", run.dollars), *run.tokens.items()) if v]
        l0 |= {k: v for k, v in base if v < 0}
        p0 |= {pk or run.id: pos} if (pos := {k: v for k, v in base if v > 0}) else {}
    for old_k in {run.id, *((pk,) if pk else ())} & p0.keys() if final else ():
        p0 |= {old_k: left} if (left := {k: v for k, v in p0.pop(old_k).items() if k not in vals}) else {}
    changed = bool(g and g != prev_g and (run.dollars or run.tokens))
    if pk and pk != run.id and run.id in p0:
        old, cur = p0.pop(run.id), p0.get(pk, {})
        p0[pk], changed = {k: max(cur.get(k, 0), old.get(k, 0)) for k in cur | old}, True
    peers = [r for r in state.of(Run) if r.id == run.id or (g and (r.usage["g"] if r.usage else r.session) == g)]
    my_u, ra = {"p": p0, "c": c0, "l": l0}, (run.admitted if run.admitted is not None else seq(run.id))
    dst, keep, deltas = dict(p0.get(pk) or {}) if pk is not None else {}, {}, {}
    for k, v in vals.items():
        eps, per, cper, cums, leg, rec = (1e-12 if not k else 0), {}, {}, [], 0.0, 0.0
        for r in peers:
            rv = r.dollars if not k else r.tokens.get(k, 0)
            rec += 0.0 if final and r.id == run.id else rv
            if (u := my_u if r.id == run.id else r.usage) is None:
                leg += rv
                continue
            a = r.admitted if r.admitted is not None else seq(r.id)
            leg += (u.get("l") or {}).get(k, 0)
            for rpk, row in (u.get("p") or {}).items():
                if mv := row.get(k):
                    for target in (per, *(() if r.open else (cper,))):
                        oa, ov = target.get(rpk, (a, 0.0))
                        target[rpk] = (min(oa, a), max(ov, mv))
            cums += [(cs, cv) for cs, row in u.get("c") or () if (cv := row.get(k))]
        if pk is not None:
            oa, ov = per.get(pk, (ra, 0.0))
            ca, cv = (oa, ov) if alive else cper.get(pk, (ra, 0.0))
            if v > max(dst.get(k, 0), cv) + eps or (v > dst.get(k, 0) + eps and ra < ca):
                dst[k], changed = max(dst.get(k, 0), v), True
            per[pk] = (min(oa, ra), max(ov, v))
        elif v > bound(cper, cums, leg, at_seq) + eps:
            keep[k], changed = v, True
            cums.append((at_seq, v))
        if (delta := bound(per, cums, leg) - rec) > eps:
            deltas[k] = delta
    p0 |= {pk: dst} if pk is not None and dst else {}
    c0 += [[at_seq, keep]] if keep else []
    if late and not changed and not deltas:
        return None
    dollars = (deltas.get("", 0.0) if final else run.dollars + deltas.get("", 0.0)) if "" in vals else run.dollars
    base_t = {k: v for k, v in run.tokens.items() if not (final and k in vals)}
    tokens = base_t | {k: int(v) if final else base_t.get(k, 0) + int(v) for k, v in deltas.items() if k}
    new_u = {"g": g} | {k: v for k, v in (("p", p0), ("c", c0), ("l", l0)) if v}
    return dollars, tokens, new_u


def record(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    was = before.subjects.get(event.subject)
    if event.kind in ("run.alive", "run.ended", "deadline.fired", "run.usage") and isinstance(was, Run):
        late, cur = event.kind == "run.usage", state.subjects.get(was.id)
        if cur is None or was.open == late:
            return state, effects
        d, alive = event.data, event.kind == "run.alive"
        if late or was.usage is not None or d.get("usage_v") or d.get("usage_key") or (alive and d.get("session")):
            if not (up := usage_update(before, was, d, event.seq, late=late, alive=alive)):
                return state, effects
            model = (cur.model or d.get("model")) if late else cur.model
            return state.put(replace(cur, dollars=up[0], tokens=up[1], usage=up[2], model=model)), effects
        dollars, tokens = d.get("dollars", was.dollars), Counter(d.get("tokens", was.tokens))
        session = d.get("session") if event.kind == "run.ended" and d.get("tokens") else None
        for earlier in [r for r in before.of(Run) if session is not None and r.session == session]:
            dollars -= earlier.dollars
            tokens.subtract(earlier.tokens)
        return state.put(replace(cur, dollars=dollars, tokens=dict(tokens))), effects
    if event.kind not in ("judge.answered", "post.rewritten"):
        return state, effects
    lane = lane_of(state, event.subject)
    for n, call in enumerate(event.data.get("spent", [])):
        tokens = {f"{call['model']}/{KINDS.get(kind, kind)}": count for kind, count in call["tokens"].items()}
        run = Run(id=f"run-{event.seq}.jev{n}", wait=None, role="judge", about=event.subject, lane=lane)
        fields = dict(model=call["model"], tokens=tokens, dollars=call["dollars"], outcome="ok", finished=event.at)
        state = state.put(replace(run, started=event.at, **fields))
    return state, effects


def gate(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    fresh = {e.data["run"]: e.data for e in effects if e.kind == "run.start" and e.data["run"] in state.subjects}
    state = state.put(*(replace(state[id], held=dict(data)) for id, data in fresh.items()))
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
    if not (held := [r for r in state.live(Run) if r.held is not None]):
        return state, effects
    stopping, released = set(), []
    for run in sorted(held, key=lambda r: (rank(state, r), lane_of(state, r.id) == META, seq(r.id))):
        if (why := stopped(state, run, event.at)) is None:
            if run.role == "judge":
                about, state = state.subjects.get(run.about), state.drop(run.id)
                if about is not None and about.wait == until(run.id):
                    state = state.put(replace(about, wait=Wait(deadline=event.at + JUDGE_LEASE)))
                released.append(Effect("judge", run.held))
            else:
                seen = frozenset() if event.kind != "run.held" else run.released
                lease = Wait(deadline=event.at + RUN_LEASE)
                up = replace(run, held=None, started=event.at, admitted=event.seq, wait=lease, released=seen)
                state = state.put(up)
                released += [] if run.id in fresh else [Effect("run.start", run.held)]
            continue
        key, wait = why
        if wait.until == {BUDGET} and BUDGET not in state.subjects:
            state = state.put(replace(budget(state), wait=Wait(deadline=bounds(event.at, budget(state).zone)[1])))
        state, stopping = state.put(replace(run, wait=wait)), stopping | {run.id}
        if run.id in fresh and wait.until == {BUDGET}:
            state, told = tell(state, event, run, key)
            released += told
    return state, [*(e for e in effects if e.kind != "run.start" or e.data["run"] not in stopping), *released]


def tell(state: State, event: Event, run: Run, key: str) -> Result:
    day, plan = today(event.at, budget(state).zone), budget(state)
    ask = ask_of(state, run.id) or max((a.id for a in state.of(Ask) if a.lane == run.lane), key=seq, default=None)
    if not run.lane or run.lane not in state.subjects or any(r.key == key and r.day == day for r in state.of(Raise)):
        return state, []
    if not isinstance(state.subjects.get(ask or ""), Ask):
        return state, []
    cap, amount, kind = ceiling(state, key, event.at), allowance(state, key, event.at), RANKS[key]
    label, usd, who = f"{RAISE} ${amount:,.0f} today", used(state, key, event.at), kind.capitalize()
    happened = f"{who} work spent ${usd:,.2f} today against its ${cap:,.2f} ceiling, so its new runs wait."
    matters = f"They start at midnight ({plan.zone}) unless you raise it for today."
    opts = [
        {"label": label, "detail": "Waiting runs start now.", "cost": f"up to ${amount:,.0f} more today"},
        {"label": KEEP, "detail": "Waiting runs start at midnight."},
    ]
    blocks = [{"kind": "story", "happened": happened, "matters": matters}, {"kind": "options", "options": opts}]
    doc = {"title": f"Today's {kind} work reached its spend ceiling", "blocks": blocks}
    info = dict(ask=ask, lane=run.lane, doc=doc, key=key, day=day, amount=amount, label=label)
    state = state.put(raised := Raise(id=f"dec-{event.seq}.{key}", wait=OWNER, **info))
    return publish(state, event, addressed(state, event, f"post-{event.seq}.{raised.id}", raised.id, doc))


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


@on("run.held")
def unlaunched(state: State, event: Event) -> Result:
    run, rel = state[event.subject], []
    if c := reduce.claimed_ws(run, event.data):
        state, rel = reduce.release(state, event, f"{run.id}.{event.seq}", c[0], ws=c[1])
        state = state.put(run := replace(run, released=run.released | {c[1]}))
    if not run.open or run.held is not None or not state[run.about].open:
        return state, rel
    held = {k: v for k, v in event.data.items() if k not in ("stream", "workspace")}
    return state.put(replace(run, held=held, started=None, admitted=None)), rel


@on("run.usage")
def late_usage(state: State, event: Event) -> Result:
    if not (run := state[event.subject]).open and (c := reduce.claimed_ws(run, event.data)):
        run = replace(run, stream=c[0], released=run.released | {c[1]})
        return reduce.release(state.put(run), event, run.id, c[0], ws=c[1])
    return state, []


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
    queue = [
        f"  {t.id}  {t.role}  {t.lane}  {(t.title or t.brief.strip().split('\n', 1)[0] or t.id)[:60]}"
        for t in queued(state)
    ] + [
        f"  {r.id}  {r.role}  {r.lane or lane_of(state, r.id) or '-'}  "
        f"held ({'spend' if r.wait and BUDGET in r.wait.until else 'slot'}, {r.about})"
        for r in sorted((r for r in state.live(Run) if r.held is not None), key=lambda r: (rank(state, r), seq(r.id)))
    ]
    cards = []
    for d in sorted(state.live(Decision), key=lambda d: (d.lane, d.id)):
        pr = isinstance(d, Approval | PastQueue)
        cid, ch = (d.change, state.subjects.get(d.change)) if pr else (d.id, None)
        title = (ch.title if isinstance(ch, Change) and ch.title else d.title or d.doc.get("title") or cid)[:60]
        cards.append(f"  {cid}  {'pr' if pr else 'decision'}  {d.lane}  {title}")
    parts = (("Lanes", lanes), ("Running", runs), ("Queued", queue), ("Open cards", cards))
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
