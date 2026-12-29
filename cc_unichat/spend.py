from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from . import changes, config, model, reduce
from . import hosts as host
from .changes import RED, Approval, Change, PastQueue, read, setting
from .hosts import JOB, META, PROFILES, capped, local, seq
from .meta import Defect
from .model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait, dashboard, until
from .reduce import AFTER, HANDLERS, JUDGE_LEASE, RUN_LEASE, WAKE, Result, addressed, on, publish

BUDGET, DEFAULT, RAISE, KEEP = "budget", PROFILES["budget"], "Raise", "Keep the stop"
RAISED = re.compile(rf"{RAISE} \$([\d,]+) today")
RANKS = {"0": "incident", "1": "priority", "2": "other", "meta": "meta"}
KINDS = {"cache_creation_input": "cache_write", "cache_read_input": "cache_read"}
Book = tuple[Collection[str] | None, dict[str, float], Mapping[str, float], list[Run]]


@dataclass(frozen=True, kw_only=True)
class Budget(Subject):
    ceilings: Mapping[str, float]
    meta: float
    zone: str
    drive: float | None = None
    meta_base: float | None = None
    long_run_hours: float | None = None
    caps: Mapping[str, int] | int | None = None
    job_caps: int | None = None
    repo_caps: Mapping[str, Mapping[str, int]] = field(default_factory=dict)
    scoped: bool = False


@dataclass(frozen=True, kw_only=True)
class Raise(Decision):
    key: str
    day: str
    amount: float
    label: str

    def edges(self) -> set[tuple[str, str]]:
        return super().edges() | {("raise_day", self.day)}


def config_data(raw: Mapping[str, Any] | None = None, *, scoped: bool = False) -> dict[str, Any]:
    rc = {n: dict(c) for n, r in changes.REPOS.items() if isinstance(c := r.config.get("caps"), Mapping)}
    cfg = config.merged(DEFAULT, mb) if isinstance(mb := config.machine().get("budget"), Mapping) else dict(DEFAULT)
    if isinstance(rb := (raw or {}).get("budget"), Mapping):
        cfg = config.merged(cfg, rb)
    if rc:
        cfg["repo_caps"] = config.merged(cur, rc) if isinstance(cur := cfg.get("repo_caps"), Mapping) else rc
    return cfg | {"scoped": True} if scoped else cfg


def budget(state: State) -> Budget:
    ceilings = {str(r): float(d) for r, d in DEFAULT["ceilings"].items()}
    floats = {k: float(v) for k in ("drive", "meta_base") if (v := DEFAULT.get(k)) is not None}
    default = Budget(id=BUDGET, wait=None, ceilings=ceilings, meta=DEFAULT["meta"], zone=DEFAULT["zone"], **floats)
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
    if not isinstance(card := state.subjects.get(ask.about or ""), Decision):
        return None
    if ask.lane is None or (card.answer is not None and ask.words.strip().casefold() == card.answer.strip().casefold()):
        return card
    if ask.open or any(not isinstance(state[i], Defect) for i in state.linked("of_ask", ask.id)):
        return None
    return None if any(state.linked(k, ask.id) for k in ("post_ok", "post_ret", "page_about")) else card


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


def drives(state: State) -> set[str]:
    return {t.ask for t in state.of(Task) if t.needs.get("node") == "work"}


def ask_drives(
    state: State, works: Collection[str] | None, ids: Iterable[str | None]
) -> dict[str | None, str | None]:
    found: dict[str | None, str | None] = {}
    for start in ids:
        path, aid = [start], start
        while (
            aid not in found
            and isinstance(ask := state.subjects.get(aid or ""), Ask)
            and not (aid in works if works is not None else state.linked("work_ask", aid))
        ):
            aid = ask.parent or (getattr(state.subjects.get(ask.about), "ask", None) if ask.about else None)
            path.append(aid)
        hit = found[aid] if aid in found else aid if isinstance(state.subjects.get(aid or ""), Ask) else None
        found |= dict.fromkeys(path, hit)
    return found


def ask_drive(state: State, works: Collection[str] | None, aid: str | None) -> str | None:
    return ask_drives(state, works, (aid,))[aid]


def key_of(state: State, run: Run, works: Collection[str] | None = None) -> str:
    if (r := rank(state, run)) != "2" or (works is not None and not works):
        return r
    ids = run.asks if isinstance(state.subjects.get(run.about), Lane) else (ask_of(state, run.about),)
    found = {d for aid in ids if (d := ask_drive(state, works, aid))}
    return next(iter(found)) if len(found) == 1 else r


def drive_name(state: State, key: str) -> str:
    ask = state[key]
    return (ask.title or ask.words).strip().split("\n", 1)[0]


def spent(state: State, at: float, zone: str) -> list[Run]:
    start, end = bounds(at, zone)
    days = range(int(start // 86400), int(end // 86400) + 1)
    ids = {r.id for r in state.live(Run) if r.held is None} | {i for d in days for i in state.linked("run_day", str(d))}
    runs = (state[i] for i in sorted(ids, key=state.subjects.ordinal))
    return [r for r in runs if r.finished is None or start <= r.finished < end]


def raises_on(state: State, day: str) -> list[Raise]:
    return [state[i] for i in state.linked("raise_day", day)]


def raised(raises: Iterable[Raise], day: str) -> dict[str, float]:
    adds: dict[str, float] = defaultdict(float)
    for r in raises:
        if r.day == day and (m := RAISED.fullmatch(r.answer or "")):
            adds[r.key] += r.amount if r.answer == r.label else float(m[1].replace(",", ""))
    return adds


def has_meta(state: State) -> bool:
    return not budget(state).scoped or isinstance(state.subjects.get(META), Lane)


def keys_of(state: State, run: Run, works: Collection[str] | None = None) -> tuple[str, ...]:
    return (key_of(state, run, works), *(("meta",) if lane_of(state, run.id) == META else ()))


def ceiling(state: State, key: str, at: float, adds: Mapping[str, float] | None = None) -> float:
    if key == "meta" and not has_meta(state):
        return 0.0
    day = today(at, budget(state).zone)
    rs = raised(raises_on(state, day), day) if adds is None else adds
    return max(0.0, allowance(state, key, at, rs) + rs.get(key, 0.0))


def allowance(state: State, key: str, at: float, adds: Mapping[str, float] | None = None) -> float:
    plan, mr = budget(state), str(getattr(state.subjects.get(META), "rank", 2))
    if key == "meta":
        if not has_meta(state):
            return 0.0
        return plan.meta * ceiling(state, mr, at, adds) if plan.meta_base is None else plan.meta_base
    return plan.ceilings.get(key, plan.ceilings["2"] if key in RANKS or plan.drive is None else plan.drive)


def tally(
    state: State, runs: Iterable[Run], works: Collection[str] | None = None, out: dict[str, float] | None = None
) -> dict[str, float]:
    by_key = defaultdict(float) if out is None else out
    for r in (r for r in runs if r.dollars):
        for k in keys_of(state, r, works):
            by_key[k] += r.dollars
    return by_key


def scoped(state: State, key: str, at: float) -> dict[str, Any]:
    if not isinstance(state.subjects.get(key), Ask):
        return {"unknown": key}
    zone = budget(state).zone
    by_key = tally(state, spent(state, at, zone))
    head = {"drive": key, "name": drive_name(state, key), "day": today(at, zone)}
    return head | {"dollars": by_key.get(key, 0.0), "ceiling": ceiling(state, key, at)}


def stopped(state: State, run: Run, at: float, book: Book | None = None) -> tuple[str, Wait] | None:
    if book is None:
        ws, runs = None if rank(state, run) == "2" else set(), spent(state, at, z := budget(state).zone)
        day = today(at, z)
        book = (ws, tally(state, runs, ws), raised(raises_on(state, day), day), [r for r in runs if r.open])
    works, by_key, adds, active = book
    task = state.subjects.get(run.about)
    if not (isinstance(task, Task) and (run.role, task.role, task.needs.get("node")) == (JOB, JOB, "check")):
        for key in keys_of(state, run, works):
            if by_key.get(key, 0.0) >= ceiling(state, key, at, adds):
                return key, until(BUDGET)
    slots, owner_only = host.SLOT_COUNTS.get(), run.role in ("owner", "side")
    live = (r for r in active if r.id != run.id and local(r))
    locals = [r.id for r in live if not owner_only or r.role in ("owner", "side")]
    l_cap = slots.cap("local") if slots else PROFILES["hosts"]["local"]
    if local(run) and not answers_owner(state, run):
        if len(locals) >= l_cap:
            return "local", until(*locals)
        if slots and slots.blocked("local", len(locals), l_cap, owner_only=owner_only):
            return "local", until(*locals) if locals else until("slots")
    if capped(run.role) and isinstance(task, Task):
        occ = host.occupancy(state, active, exclude=run.id)
        held, cap = host.running(state, task, occ=occ)
        if len(held) >= cap:
            return "host", until(*held)
        if run.role == JOB and slots and slots.blocked("job", len(occ.get(None, ())), slots.cap("job", cap)):
            return "host", until(*held) if held else until("slots")
    if host.boxed(run) and isinstance(h := state.subjects.get(host.HOLD_BOX), model.Hold) and h.open:
        return host.HOLD_BOX, until(host.HOLD_BOX)
    return None


def answers_owner(state: State, run: Run) -> bool:
    ids = {*run.asks, run.about}
    mine = (a for a in state.live(Ask) if a.id in ids or (run.role == "owner" and a.lane == run.lane))
    said = [a for a in mine if a.source != a.id and a.source not in state.subjects]
    return any(not any(p.ref for p in reduce.told(state, ask)) for ask in said)


def has_usage(dollars: float | None, tokens: Mapping[str, int] | None) -> bool:
    return (dollars or 0) > 0 or any(v > 0 for v in (tokens or {}).values())


def late_usage(run: Run, data: Mapping[str, Any]) -> dict[str, Any]:
    settled = run.usage in ("scoped", "cumulative") or (run.usage is None and has_usage(run.dollars, run.tokens))
    if run.open or settled or not has_usage(data.get("dollars"), data.get("tokens")):
        return {}
    keys = ("dollars", "tokens", "session", "model", "scoped")
    return {k: data[k] for k in keys if data.get(k) is not None and (k != "scoped" or data[k])}


def record(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    was, d = before.subjects.get(event.subject), event.data
    if event.kind in ("run.alive", "run.ended", "deadline.fired", "run.usage") and isinstance(was, Run):
        late = event.kind == "run.usage"
        if not (cur := state.subjects.get(was.id) if (bool(late_usage(was, d)) if late else was.open) else None):
            return state, effects
        raw_usd, raw_tok = d.get("dollars"), d.get("tokens")
        paid = has_usage(raw_usd, raw_tok)
        take = paid and (late or event.kind in ("run.alive", "run.ended"))
        dollars = was.dollars if not take or raw_usd is None else max(0.0, float(raw_usd))
        tokens = dict(was.tokens if not take or raw_tok is None else {k: max(0, v) for k, v in raw_tok.items()})
        if not (paid and (late or event.kind == "run.ended")):
            partial = has_usage(dollars, tokens) and (event.kind == "run.alive" or not cur.open)
            kind, sid = "partial" if partial else was.usage, cur.session or d.get("session") or was.session
            return state.put(replace(cur, dollars=dollars, tokens=tokens, usage=kind, session=sid)), effects
        is_scoped, sid = bool(d.get("scoped")), d.get("session") or was.session
        pids = sorted(before.linked("run_session", sid), key=before.subjects.ordinal) if sid else ()
        peers = [before[i] for i in pids if i != was.id]
        by_start = all(r.started is not None for r in (was, *peers))

        def order(r: Run) -> tuple[float, int, str] | tuple[int, str]:
            return (r.started, seq(r.id), r.id) if by_start and r.started is not None else (seq(r.id), r.id)

        earlier = [r for r in peers if order(r) < order(was)]
        later_cum = [
            r
            for r in peers
            if order(r) > order(was)
            and (r.usage == "cumulative" or (r.usage is None and not r.open and has_usage(r.dollars, r.tokens)))
        ]
        def totals(runs: Iterable[Run], init: Mapping[str, int] = ()) -> tuple[float, Counter[str]]:
            return sum(r.dollars for r in runs), sum((Counter(r.tokens) for r in runs), Counter(init))

        ear_usd, ear_tok = totals(earlier)
        if later_cum:
            cut = order(max(later_cum, key=order))
            covered = [r for r in peers if order(r) <= cut or (not is_scoped and (r.open or r.usage == "partial"))]
            base_usd, base_tok = (was.dollars, dict(was.tokens)) if was.session == sid else (0.0, {})
            cov_usd, cov_tok = totals(covered, base_tok)
            cov_usd += base_usd
            if raw_usd is not None:
                dollars = base_usd + max(0.0, (ear_usd + dollars if is_scoped else dollars) - cov_usd)
            if raw_tok is not None:
                tokens = base_tok | {
                    k: base_tok.get(k, 0) + ex
                    for k, v in tokens.items()
                    if (ex := max(0, (ear_tok[k] + v if is_scoped else v) - cov_tok[k]))
                }
        elif not is_scoped and (sub := [r for r in peers if order(r) < order(was) or r.open or r.usage == "partial"]):
            sub_usd, sub_tok = totals(sub)
            dollars = max(0.0, dollars - sub_usd) if raw_usd is not None else dollars
            tokens = {k: max(0, v - sub_tok[k]) for k, v in tokens.items()} if raw_tok is not None else tokens
        kind, sess = "scoped" if is_scoped else "cumulative", cur.session or d.get("session") or was.session
        extra = {"model": cur.model or d.get("model")} if late else {}
        return state.put(replace(cur, dollars=dollars, tokens=tokens, usage=kind, session=sess, **extra)), effects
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
    order = host.task_order(gens, t) if isinstance(t, Task) else (0, 0, seq(r.id), 0)
    return (rank(state, r), lane_of(state, r.id) == META, *order, r.id)


def gate(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    fresh = {e.data["run"]: e.data for e in effects if e.kind == "run.start" and e.data["run"] in state.subjects}
    state = state.put(*(replace(state[id], held=dict(data)) for id, data in fresh.items())) if fresh else state
    js = enumerate(e for e in effects if e.kind == "judge")
    judges = [(n, e) for n, e in js if e.data.get("about") in state.subjects]
    held, raises = [r for r in state.live(Run) if r.held is not None], list(state.live(Raise))
    if not (judges or held or raises):
        return state, effects
    day = today(event.at, z := budget(state).zone)
    raises = [r for r in raises if r.day == day]
    if not (judges or held or raises):
        return state, effects
    runs, all_raises = spent(state, event.at, z), raises_on(state, day)
    by_key, adds, active = tally(state, runs), raised(all_raises, day), [r for r in runs if r.open]
    book: Book = (None, by_key, adds, active)
    for n, effect in judges:
        about = state[effect.data["about"]]
        run = Run(id=f"run-{event.seq}.judge{n}", wait=until(BUDGET), role="judge", about=about.id, held=effect.data)
        run = replace(run, lane=lane_of(state, about.id))
        if stopped(state.put(run), run, event.at, book):
            binds = about.open and not isinstance(about, Task) and effect.data["question"] not in ("advice", "picks")
            wait_run = [replace(about, wait=until(run.id))] if binds else []
            state, fresh[run.id], held = state.put(run, *wait_run), run.held, [*held, run]
            effects = [e for e in effects if e is not effect]
    blocked = {r.key for r in all_raises if r.open or r.answer is not None} if held else set()
    held_tasks = [t for r in held if isinstance(t := state.subjects.get(r.about), Task)]
    stopping, released, gens = set(), [], host.generations(state, held_tasks) if held_tasks else {}
    for run in sorted(held, key=lambda r: run_order(state, gens, r)):
        if reduce.lane_stopped(state, lid := reduce.lane_of_run(state, run)) and reduce.task_stopped(state, run):
            done = replace(run, wait=None, held=None, outcome="stopped", result=f"stopped: {state[lid].stopped}")
            state = state.put(done := replace(done, finished=event.at))
            tally(state, (done,), None, by_key)
        elif isinstance(t := state.subjects.get(run.about), Task) and not host.runnable(state, t):
            state = reduce.sync_waits(state.drop(run.id))[0]
        elif (why := stopped(state, run, event.at, book)) is None:
            if run.role == "judge":
                about, state = state.subjects.get(run.about), state.drop(run.id)
                if about is not None and about.wait == until(run.id):
                    state = state.put(replace(about, wait=Wait(deadline=event.at + JUDGE_LEASE)))
                released.append(Effect("judge", run.held))
            else:
                launched = replace(run, held=None, started=event.at, wait=Wait(deadline=event.at + RUN_LEASE))
                state = state.put(launched)
                active.append(launched)
                tally(state, (launched,), None, by_key)
                released += [] if run.id in fresh else [Effect("run.start", run.held)]
            continue
        else:
            key, wait = why
            if wait.until == {BUDGET} and BUDGET not in state.subjects:
                state = state.put(replace(budget(state), wait=Wait(deadline=bounds(event.at, z)[1])))
            drop = {"host": None, "workspace": None, "session": None} if run.stream is None and run.workspace else {}
            state = state if run.wait == wait and not drop else state.put(replace(run, wait=wait, **drop))
            if wait.until == {BUDGET} and key not in blocked:
                state, told = tell(state, event, run, key, day, book)
                released, blocked = released + told, blocked | ({key} if told else set())
        stopping |= {run.id}
        if run.stream is None and run.workspace:
            state, rel = reduce.release_runs(state, event, run, 0, True)
            released += rel
    effects = [*(e for e in effects if e.kind != "run.start" or e.data["run"] not in stopping), *released]
    for r in raises:
        if (usd := by_key.get(r.key, 0.0)) >= (cap := ceiling(state, r.key, event.at, adds)):
            if (doc := raise_doc(state, r.key, cap, usd, r.amount, r.label)) != r.doc:
                state, more = reduce.redraw(state.put(replace(r, doc=doc)), event, r.id, doc)
                effects = [*(e for e in effects if e not in more), *more]
    return state, effects


def raise_doc(state: State, key: str, cap: float, usd: float, amount: float, label: str) -> dict[str, Any]:
    who = f"{RANKS[key].title()} work" if key in RANKS else f"Drive {drive_name(state, key)}"
    happened = f"{who} spent ${usd:,.2f} today against its ${cap:,.2f} ceiling, so its new runs wait."
    matters = f"They start at midnight ({budget(state).zone}) unless you raise it for today."
    detail = "Waiting runs start now." if cap + amount > usd else f"Raises to ${cap + amount:,.2f}; runs still wait."
    opts = [
        {"label": label, "detail": detail, "cost": f"up to ${amount:,.0f} more today"},
        {"label": KEEP, "detail": "Waiting runs start at midnight."},
    ]
    blocks = [{"kind": "story", "happened": happened, "matters": matters}, {"kind": "options", "options": opts}]
    return {"title": f"{who} reached its spend ceiling", "blocks": blocks}


def tell(state: State, event: Event, run: Run, key: str, day: str, book: Book) -> Result:
    if not run.lane or run.lane not in state.subjects:
        return state, []
    ask = (
        ask_of(state, run.id)
        or (key if key not in RANKS else None)
        or max(state.linked("ask_lane", run.lane), key=seq, default=None)
    )
    if not isinstance(state.subjects.get(ask or ""), Ask):
        return state, []
    amount, cap = allowance(state, key, event.at, book[2]), ceiling(state, key, event.at, book[2])
    doc = raise_doc(state, key, cap, book[1].get(key, 0.0), amount, label := f"{RAISE} ${amount:,.0f} today")
    rid = f"dec-{event.seq}.{key}"
    card = Raise(id=rid, wait=OWNER, ask=ask, lane=run.lane, doc=doc, key=key, day=day, amount=amount, label=label)
    return publish(s := state.put(card), event, addressed(s, event, f"post-{event.seq}.{rid}", rid, doc))


@on("budget.configured")
def configured(state: State, event: Event) -> Result:
    was = state.subjects.get(BUDGET)
    data, ceilings = event.data, {str(rank): float(dollars) for rank, dollars in event.data["ceilings"].items()}
    wait, get = Wait(deadline=bounds(event.at, data["zone"])[1]), data.get
    is_scoped = bool(get("scoped", was.scoped if was is not None else False))
    lane = state.subjects.get(META) or (None if is_scoped else Lane(id=META, wait=OWNER, channel=dashboard(META)))
    floats = {
        k: float(v)
        for k in ("drive", "meta_base")
        if (v := get(k)) is not None and (k != "meta_base" or lane is not None)
    }
    optional = {k: get(k) for k in ("caps", "long_run_hours", "job_caps")} | {"repo_caps": get("repo_caps") or {}}
    meta = float(data["meta"]) if lane is not None else 0.0
    plan = Budget(
        id=BUDGET, wait=wait, ceilings=ceilings, meta=meta, zone=data["zone"], scoped=is_scoped, **optional, **floats
    )
    meta_put = (replace(lane, channel=data.get("channel", lane.channel)),) if lane is not None else ()
    state = state.put(plan, *meta_put)
    regrade = [read(c) for c in state.live(Change) if c.kind is None and not setting(c.repo, "approval", True)]
    widened = was is not None and (plan.job_caps, plan.repo_caps) != (was.job_caps, was.repo_caps)
    state, more = reduce.schedule(state, event) if widened else (state, [])
    return state, [*regrade, *more]


@on("run.held")
def unlaunched(state: State, event: Event) -> Result:
    r = state[event.subject]
    if not r.open or r.held is not None or not state[r.about].open or reduce.task_stopped(state, r):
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


def summary(state: State, at: float, runs: list[Run] | None = None) -> dict[str, Any]:
    plan, (start, end) = budget(state), bounds(at, budget(state).zone)
    runs = spent(state, at, plan.zone) if runs is None else runs
    total, kinds, by_key = sum(r.dollars for r in runs), defaultdict(int), tally(state, runs)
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
    product, meta = by["class"].get("product", 0.0), by["class"].get("meta", 0.0)
    meta_key = ("meta",) if has_meta(state) else ()
    caps = {
        RANKS[k] if k in RANKS else f"drive {drive_name(state, k)} ({k})": [by_key[k], ceiling(state, k, at)]
        for k in (*plan.ceilings, *sorted((k for k in by_key if k not in RANKS), key=seq), *meta_key)
    }
    out = {"day": today(at, plan.zone), "dollars": total, "by": {k: dict(v) for k, v in by.items()}}
    out |= {"tokens": dict(kinds), "ceilings": caps, "per_merged_change": product / len(merged) if merged else None}
    out |= {"per_answered_ask": product / len(answered) if answered else None}
    return out | {"meta_share": meta / total if total else 0.0, **hosts(state, at)}


def hosts(state: State, at: float) -> dict[str, Any]:
    (start, end), runs = bounds(at, zone := budget(state).zone), spent(state, at, zone)
    loc = [
        {"run": r.id, "role": r.role, "about": r.about, "started": r.started, "finished": r.finished}
        for r in state.of(Run)
        if local(r) and r.started is not None and r.started < end and (r.finished or end) >= start
    ]
    rel = sum(1 for r in runs if r.finished is not None and r.stream and host.boxed(r))
    return {"released": rel, "held": sorted(r.id for r in state.live(Run) if r.held is not None), "local": loc}


def age(started: float | None, at: float) -> str:
    if started is None:
        return "starting"
    s = max(0, int(at - started))
    return f"{s}s" if s < 60 else f"{s // 60}m" if s < 3600 else f"{s // 3600}h{(s % 3600) // 60}m"


def why_held(r: Run) -> str:
    ids = r.wait.until if r.wait else ()
    return "spend" if BUDGET in ids else "quota" if host.HOLD_BOX in ids else "slot"


def card_row(state: State, d: Decision) -> str:
    pr = isinstance(d, Approval | PastQueue)
    cid, ch = (d.change, state.subjects.get(d.change)) if pr else (d.id, None)
    title = (ch.title if isinstance(ch, Change) and ch.title else d.title or d.doc.get("title") or cid)[:60]
    return f"  {cid}  {'pr' if pr else 'decision'}  {d.lane}  {title}"


def hold_row(state: State, h: model.Hold) -> str:
    return f"  {h.id}  {h.why}" + (f", frees {clock(state, h.wait.deadline)}" if h.wait.deadline is not None else "")


def section(name: str, rows: list[str], total: int | None = None, top: int | None = None) -> str:
    if not rows:
        return f"{name}: none"
    more = [f"  +{len(rows) - top} more"] if top is not None and len(rows) > top else []
    return "\n".join([f"{name} ({len(rows) if total is None else total}):", *rows[:top], *more])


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
    held = [r for r in state.live(Run) if r.held is not None]
    gens = host.generations(state, [t for r in held if isinstance(t := state.subjects.get(r.about), Task)])
    queue = [
        f"  {t.id}  {t.role}  {t.lane}  {(t.title or t.brief.strip().split('\n', 1)[0] or t.id)[:60]}"
        for t in host.queued(state)
    ] + [
        f"  {r.id}  {r.role}  {r.lane or lane_of(state, r.id) or '-'}  held ({why_held(r)}, {r.about})"
        for r in sorted(held, key=lambda r: run_order(state, gens, r))
    ]
    holds = [hold_row(state, h) for h in sorted(state.live(model.Hold), key=lambda h: h.id) if h.wait.deadline]
    blocked = [
        f"  {t.id}  {t.role}  {t.lane}  blocked by {', '.join(f'{k} ({v})' for k, v in blk.items())}"
        for t in sorted(state.live(Task), key=lambda t: (seq(t.id), t.id))
        if (blk := host.blocked_by(state, t))
    ]
    cards = [card_row(state, d) for d in sorted(state.live(Decision), key=lambda d: (d.lane, d.id))]
    parts = (("Lanes", lanes), ("Running", runs), ("Queued", queue), *(("Holds", holds),) * bool(holds))
    parts = (*parts, *(("Blocked", blocked),) * bool(blocked), ("Open cards", cards))
    return "\n".join(section(name, rows) for name, rows in parts)


def attention(state: State, top: int = 10) -> str:
    subs = list(state.opened.values())
    runs = [s for s in subs if isinstance(s, Run) and s.role != "judge"]
    held = Counter(why_held(r) for r in runs if r.held is not None)
    stops = sorted((why, n) for why, n in held.items() if why != "slot")
    tasks = [s for s in subs if isinstance(s, Task) and s.id not in {r.about for r in runs}]
    stuck = sorted(((t, f) for t in tasks if (f := host.blockers(state, t)[1])), key=lambda x: (seq(x[0].id), x[0].id))
    ready = sum(host.runnable(state, t) for t in tasks)
    pauses = sorted(state.live(model.Hold), key=lambda h: h.id)
    red = sorted((c for c in state.live(Change) if RED & set(c.checks.values())), key=lambda c: c.id)
    cards = [card_row(state, d) for d in sorted(state.live(Decision), key=lambda d: (d.lane, d.id))]
    holds = [hold_row(state, h) for h in pauses] + [f"  {n} run{'s' * (n > 1)} held for {why}" for why, n in stops]
    blocked = [
        f"  {t.id}  {t.role}  {t.lane}  blocked by {', '.join(f'{d} ({host.dep_state(state, d)})' for d in f)}"
        for t, f in stuck
    ]
    faults = [f"  {c.id}  {c.lane}  red: {', '.join(n for n, v in c.checks.items() if v in RED)}" for c in red]
    parts = (("Waiting on you", cards, None), ("Holds", holds, len(pauses) + sum(n for _, n in stops)))
    parts += (("Blocked", blocked, None), ("Faults", faults, None))
    quiet = (
        f"{len(runs) - held.total()} running, {ready + held['slot']} ready to start, "
        f"{len(tasks) - ready - len(stuck)} waiting on other work, {sum(isinstance(s, Lane) for s in subs)} open lanes"
    )
    tail = f"Quiet: {quiet}; `ccu show --all` lists every row."
    return "\n".join([*(section(n, r, t, top) for n, r, t in parts), tail])
