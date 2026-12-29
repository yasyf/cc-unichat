from __future__ import annotations

import json
import re
from collections.abc import Callable, Collection, Iterable, Mapping
from contextvars import ContextVar
from typing import Any

from . import config
from .model import Decision, Lane, Run, State, Task

PROFILES = config.settings()
CAPS = {int(rank): cap for rank, cap in PROFILES["caps"].items()}
LOCAL, BOXES = PROFILES["hosts"]["local"], PROFILES["hosts"]["boxes"]
META, JOB, BOX, HOLD_BOX = "lane-meta", "job", "box", "hold-box"
EVIDENCE_CHARS = 200_000
VALID_REPO = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$")
VALID_REF = re.compile(r"^[A-Za-z0-9._/][A-Za-z0-9._/@~^+-]*$")
Slots = dict[str | None, list[tuple[str, Task | None]]]
SLOT_COUNTS: ContextVar[Any] = ContextVar("ccu_slot_counts", default=None)
DRIVE: ContextVar[str] = ContextVar("ccu_drive", default="")


def reachable(starts: Iterable[str], adj: Callable[[str], Iterable[str]]) -> set[str]:
    seen, stack = set(), list(starts)
    while stack:
        if (cur := stack.pop()) not in seen:
            seen.add(cur)
            stack.extend(adj(cur))
    return seen


def valid_work(
    role: Any, opts: Mapping[str, Any], *, local: bool = True, roles: Collection[str] | None = None
) -> list[str]:
    repo, effort, model, cmd, ref = (opts.get(k) for k in ("repo", "effort", "model", "command", "ref"))
    if role == JOB:
        from . import changes  # changes imports hosts

        hk = BOX if opts.get("host") is None else opts.get("host")
        checks = [
            (not isinstance(cmd, str) or not cmd.strip(), "a job needs a command"),
            (hk not in (BOX, "local"), f"unknown job host {hk}: expected box or local"),
            (hk == "local" and not local, "a remote run may schedule only box jobs"),
            (ref is not None and (not isinstance(ref, str) or not VALID_REF.fullmatch(ref)), f"invalid --ref {ref!r}"),
            (isinstance(ref, str) and re.fullmatch(r"[0-9a-fA-F]{7,39}", ref), f"--ref {ref!r}: use full 40-char SHA"),
            (hk == "local" and bool(ref) and not repo, "--ref with --host local requires --repo"),
            (hk == "local" and isinstance(repo, str) and not changes.repo(repo).clone, changes.NO_CLONE.format(repo)),
            (effort is not None, "job cannot set effort"),
            (model is not None, "job cannot set model"),
        ]
    else:
        allowed = PROFILES["role"] if roles is None else roles
        if not isinstance(role, str) or role not in allowed:
            return [f"unknown role {role}: expected one of {', '.join(allowed)}"]
        bad = [k for k in ("command", "host", "ref") if opts.get(k) is not None]
        bad_model = model is not None and (
            not isinstance(model, str) or not model.strip() or any(c.isspace() for c in model) or model == "pi:"
        )
        checks = [
            (role == "implement" and not (isinstance(repo, str) and repo.strip()), "--role implement needs --repo"),
            (effort not in (None, "high", "xhigh"), f"invalid effort {effort!r}: expected high or xhigh"),
            (bad_model, f"invalid model {model!r}"),
            (bool(bad), f"{role} worker cannot set {', '.join(bad)}"),
        ]
    bad_repo = repo is not None and (not isinstance(repo, str) or not VALID_REPO.fullmatch(repo))
    if bad_repo and not (role == "implement" and not (isinstance(repo, str) and repo.strip())):
        checks.append((True, f"invalid --repo {repo!r}: expected owner/repo"))
    return [msg for failed, msg in checks if failed]


def deps(task: Task) -> tuple[str, ...]:
    return tuple(dict.fromkeys(d for d in task.after if isinstance(d, str) and d))


def generations(state: State, tasks: Iterable[Task] | None = None) -> dict[str, int]:
    memo: dict[str, int] = {}

    def depth(tid: str, stack: frozenset[str] = frozenset()) -> int:
        if tid in memo:
            return memo[tid]
        if not isinstance(t := state.subjects.get(tid), Task) or tid in stack:
            return 0
        nxt = stack | {tid}
        g = max((depth(d, nxt) + 1 for d in deps(t) if isinstance(state.subjects.get(d), Task)), default=0)
        return memo.setdefault(tid, g)

    return {t.id: depth(t.id) for t in (state.of(Task) if tasks is None else tasks)}


def run_fenced(state: State, run: Run) -> bool:
    return isinstance(t := state.subjects.get(run.about), Task) and seq(run.id) < t.needs.get("fence_seq", 0)


def latest_run(state: State, task_id: str) -> Run | None:
    fence = t.needs.get("fence_seq", 0) if isinstance(t := state.subjects.get(task_id), Task) else 0
    runs = (
        r
        for rid in sorted(state.linked("run_of", task_id), key=state.subjects.ordinal)
        if (r := state[rid]).role != "judge" and r.finished is not None
    )
    return max((r for r in runs if seq(r.id) >= fence), key=lambda r: (r.finished or 0.0, seq(r.id)), default=None)


def gate_result(state: State, task: Task) -> str | None:
    if task.outcome == "advised" and task.why:
        return task.why
    return last.result if (last := latest_run(state, task.id)) and last.result is not None else task.why


def dep_state(state: State, dep_id: str, *, always: bool = False, yield_for: str | None = None) -> str:
    match state.subjects.get(dep_id):
        case Task(role="parent"):
            return "invalid"
        case Task() as t:
            if always:
                return "ready" if not t.open or failed_ancestor(state, t) else "waiting"
            ok = t.outcome in ("ok", "advised") or (yield_for is not None and t.needs.get("for") == yield_for)
            return "waiting" if t.open else "ready" if ok else (t.outcome or "failed")
        case Decision() as d:
            return "waiting" if d.open else "ready" if d.answer is not None and d.closed is None else "withdrawn"
        case _:
            return "missing"


def blockers(state: State, task: Task) -> tuple[list[str], list[str]]:
    w, f, always = [], [], set(task.needs.get("always_after") or ())
    for d in deps(task):
        if (st := dep_state(state, d, always=d in always, yield_for=task.id)) != "ready":
            (w if st == "waiting" else f).append(d)
    return w, f


def blocked_by(state: State, task: Task) -> dict[str, str]:
    w, f = blockers(state, task)
    if not (w or f):
        return {}
    out: dict[str, str] = {}
    for d in deps(task):
        if d in f:
            out[d] = dep_state(state, d)
        elif d in w:
            if isinstance(s := state.subjects[d], Decision):
                out[d] = "open"
            else:
                busy = any(state[rid].held is None for rid in state.linked("run_about", d))
                out[d] = "running" if busy else "blocked" if any(blockers(state, s)) else "queued"
    return out


def failed_ancestor(state: State, task: Task) -> bool:
    def adj(u: str) -> list[str]:
        return blockers(state, t)[0] if isinstance(t := state.subjects.get(u), Task) else []

    nodes = {task.id} | reachable(blockers(state, task)[0], adj)
    return any(blockers(state, s)[1] for i in nodes if isinstance(s := state.subjects.get(i), Task))


def runnable(state: State, task: Task) -> bool:
    return (
        task.open and task.wait.deadline is None and task.role != "parent"
        and not task.needs.get("asked") and not any(blockers(state, task))
    )


def task_order(gens: Mapping[str, int], task: Task) -> tuple[int, int, int, int]:
    return (-task.priority, -gens.get(task.id, 0), seq(task.id), task.needs.get("order", 0))


def teardowns(state: State, lane_id: str) -> set[tuple[str, str]]:
    return {
        (state[tid].ask, state[tid].needs["teardown"])
        for tid in state.linked("teardown_work", lane_id)
        if any(
            (r := state[rid]).role != "judge" and (r.started is not None or r.stream)
            for rid in state.linked("run_of", tid)
        )
    }


def queued(state: State) -> list[Task]:
    busy = {r.about for r in state.live(Run) if r.role != "judge" and not run_fenced(state, r)}
    live = [t for t in state.live(Task) if t.id not in busy]
    lanes = [ln for i in {t.lane for t in live} if isinstance(ln := state.subjects.get(i), Lane)]
    stopped = {ln.id for ln in lanes if ln.stopped is not None}
    paused = {ln.id for ln in lanes if ln.paused is not None}
    tds = {k for lid in stopped for k in teardowns(state, lid)}
    live = [t for t in live if t.lane not in paused and (t.lane not in stopped or (t.ask, t.needs.get("item")) in tds)]
    gens = generations(state, waiting := [t for t in live if runnable(state, t)])
    return sorted(waiting, key=lambda t: (t.rank, t.lane == META, *task_order(gens, t), t.id))


def work_ref(task: Task, head: str | None, remote: bool) -> str | None:
    return head if head and (task.repo or (remote and PROFILES["hosts"].get("box_checkout"))) else task.needs.get("ref")


def dep_evidence(state: State, task: Task, *, inline: bool = True) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for d in deps(task):
        match state.subjects.get(d):
            case Task(wait=None) as dep:
                wid = dep.needs.get("work") if dep.needs.get("node") in ("check", "review") else None
                src = w if isinstance(w := state.subjects.get(wid or ""), Task) else dep
                last = latest_run(state, src.id)
                head = last.head if last else None
                row = {"id": src.id, "kind": "task", "role": src.role, "title": src.title or src.brief[:160]}
                if task.needs.get("node") == "review" and src.id == task.needs.get("work"):
                    row |= {"brief": src.brief} | ({"work": sw} if (sw := src.needs.get("shared_work")) else {})
                extra: dict[str, Any] = {
                    "outcome": src.outcome,
                    "run": last.id if last else None,
                    **({"result": last.result if last else src.why} if inline else {}),
                }
                ref = work_ref(src, head, bool(last and host(last) != "local"))
                extra |= ({"repo": src.repo} if src.repo else {}) | ({"ref": ref} if ref else {})
                if chks := [
                    {"id": c.needs.get("check_id", c.id), "outcome": c.outcome}
                    | (
                        {"result": gate_result(state, c)}
                        if inline
                        else {"task": c.id, "run": cr.id if (cr := latest_run(state, c.id)) else None}
                    )
                    | ({"repo": c.repo} if c.repo else {})
                    | ({"ref": r} if (r := work_ref(c, head, c.needs.get("host", BOX) != "local")) else {})
                    for cid in src.needs.get("children") or ()
                    if isinstance(c := state.subjects.get(cid), Task) and not c.open and c.needs.get("node") == "check"
                ]:
                    extra["checks"] = chks
                if src.id != dep.id:
                    gr = latest_run(state, dep.id)
                    gate = {"gate_result": gate_result(state, dep)} if inline else {"gate_run": gr.id if gr else None}
                    extra |= {"gate": dep.id, "gate_outcome": dep.outcome} | gate
                rows.append(row | extra)
            case Decision(wait=None, answer=str() as ans, closed=None) as dec:
                row = {"id": dec.id, "kind": "decision", "title": dec.title or dec.doc.get("title")}
                rows.append(row | {"answer": ans, "picked": list(dec.picked)})
    if inline and len(json.dumps(rows, default=sorted)) > EVIDENCE_CHARS:
        return dep_evidence(state, task, inline=False)
    return rows


def seq(id: str) -> int:
    return int(head) if (head := id.split("-")[1].split(".")[0] if "-" in id else "").isdigit() else 0


def pool_cap(state: State, task: Task, pool: str) -> int:
    budget, lane = state.subjects.get("budget"), state.subjects.get(task.lane)
    repo_name = task.repo or (lane.context.partition(":")[0] if isinstance(lane, Lane) and lane.context else None)
    rc = getattr(budget, "repo_caps", None) or {}
    if repo_name and isinstance(over := rc.get(repo_name), Mapping) and pool in over:
        return int(over[pool])
    if pool == "jobs":
        base = int(jc) if (jc := getattr(budget, "job_caps", None)) is not None else BOXES
        return s.cap("job", base) if (s := SLOT_COUNTS.get()) else base
    caps = getattr(budget, "caps", None)
    return caps if isinstance(caps, int) else int(caps[str(task.rank)]) if caps else CAPS[task.rank]


def drive_key(task: Task) -> int | None:
    return seq(task.id) if task.needs.get("node") and "." in task.id else None


def occupancy(state: State, runs: Iterable[Run] | None = None, *, exclude: str | None = None) -> Slots:
    occ: Slots = {}
    live = (
        (state[i] for i in sorted(state.linked("live_run", ""), key=state.subjects.ordinal)) if runs is None else runs
    )
    for r in (r for r in live if r.held is None and r.id != exclude):
        if r.role == JOB:
            occ.setdefault(None, []).append((r.id, t if isinstance(t := state.subjects.get(r.about), Task) else None))
        if capped(r.role) and isinstance(t := state.subjects.get(r.about), Task) and t.role != JOB:
            occ.setdefault(t.lane, []).append((r.id, t))
    return occ


def running(state: State, task: Task, *, exclude: str | None = None, occ: Slots | None = None) -> tuple[list[str], int]:
    pool = (occupancy(state, exclude=exclude) if occ is None else occ).get(None if task.role == JOB else task.lane, ())
    held, cap = [r for r, _ in pool], pool_cap(state, task, "jobs" if task.role == JOB else "agents")
    if lim := task.needs.get("pool_limit"):
        dlim, drive = min(cap, int(lim)), drive_key(task)
        dheld = held if drive is None else [r for r, t in pool if t and t.lane == task.lane and drive_key(t) == drive]
        return (dheld, dlim) if drive is None or len(dheld) >= dlim or len(held) < cap else (held, cap)
    return held, cap


def capped(role: str) -> bool:
    return role not in ("owner", "side", "judge", "parent")


def host(run: Run) -> str | None:
    if run.role == JOB:
        return "local" if run.host == "local" else BOX
    return PROFILES["role"].get(run.role, {}).get("host")


def local(run: Run) -> bool:
    return host(run) == "local"


def boxed(subject: Task | Run) -> bool:
    if isinstance(subject, Run):
        return host(subject) in ("remote", BOX)
    if subject.role == JOB:
        return subject.needs.get("host") != "local"
    return PROFILES["role"].get(subject.role, {}).get("host") == "remote"


def lane_caps(state: State, lane: Lane) -> dict[str, Any]:
    live = [state[rid] for rid in sorted(state.linked("live_run", ""), key=state.subjects.ordinal)]
    occ, t = occupancy(state, live), Task(id="", wait=None, ask="", lane=lane.id, brief="", rank=lane.rank)
    s, j_cap = SLOT_COUNTS.get(), pool_cap(state, t, "jobs")
    j_in = s.count("job") if s else len(occ.get(None, ()))
    l_in = s.count("local") if s else sum(1 for r in live if local(r))
    l_cap = s.cap("local") if s else PROFILES["hosts"]["local"]
    return {
        "agents": {"in_use": len(occ.get(lane.id, ())), "cap": pool_cap(state, t, "agents"), "scope": "lane"},
        "jobs": {"in_use": j_in, "cap": s.cap("job", j_cap) if s else j_cap, "scope": "shared"},
        "local": {"in_use": l_in, "cap": l_cap, "scope": "machine"},
    }


def parse_json(raw: bytes | str) -> dict[str, Any]:
    try:
        return val if isinstance(val := json.loads(raw), dict) else {}
    except ValueError:
        return {}


def price(
    model: str, usage: Mapping[str, Any], prices: Mapping[str, Mapping[str, float]] = PROFILES["prices"]
) -> float:
    rates = prices.get(model) or next((r for family, r in prices.items() if family in model), prices["opus"])
    counts = usage | (usage.get("cache_creation") or {})
    geo = 1.1 if usage.get("inference_geo") == "us" else 1.0
    return geo * sum(counts.get(k, 0) * rate for k, rate in rates.items()) / 1_000_000


def repo_key(raw: str) -> str:
    u = raw.strip().lower().removeprefix("https://").removeprefix("http://").removeprefix("www.")
    return u.rstrip("/").removesuffix(".git").rstrip("/")
