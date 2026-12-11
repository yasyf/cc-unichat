from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import fields, replace
from typing import Any, Literal

from .model import OWNER, Ask, Decision, Run, State, Subject, Task, Wait, until

TokenState = Literal["ready", "waiting", "blocked", "invalid"]
YIELD_JOB = "__yield_job__"


def normalize_deps(raw: Any) -> tuple[str, ...]:
    if not isinstance(raw, list | tuple):
        return ()
    return tuple(dict.fromkeys(d for d in raw if isinstance(d, str) and d.strip()))


def deps(task: Task) -> tuple[str, ...]:
    """Return deduplicated dependency token ids declared on a task."""
    raw = (getattr(task, "after", None), task.needs.get("after"), getattr(task, "deps", None))
    return tuple(dict.fromkeys(d for part in raw for d in normalize_deps(part)))


def token_state(subjects: Mapping[str, Subject], id: str) -> TokenState:
    """Classify one dependency token as ready, waiting, blocked, or invalid."""
    match subjects.get(id):
        case Task(role="parent"):
            return "invalid"
        case Decision(wait=Wait()) | Task(wait=Wait()):
            return "waiting"
        case Decision(answer=str(), closed=None) | Task(outcome="ok"):
            return "ready"
        case Decision() | Task():
            return "blocked"
        case _:
            return "invalid"


def partition(state: State, task: Task) -> tuple[list[str], list[str]]:
    """Split unsatisfied dependency tokens of task into (waiting, failed) lists."""
    waiting, failed = [], []
    for d in deps(task):
        if (st := token_state(state.subjects, d)) != "ready":
            (waiting if st == "waiting" else failed).append(d)
    return waiting, failed


def blockers(state: State, task: Task) -> tuple[str, ...]:
    """Return open dependency token ids that currently hold a task."""
    return tuple(partition(state, task)[0])


def token_status(state: State, id: str) -> str:
    """Return human-readable status of one dependency token for DAG blocked_by views."""
    match s := state.subjects.get(id):
        case None:
            return "missing"
        case Decision(wait=Wait()):
            return "waiting"
        case Decision(answer=str(), closed=None):
            return "answered"
        case Decision():
            return "withdrawn"
        case Task(wait=None):
            return s.outcome or "failed"
        case Task():
            if any(r.about == id and r.held is None for r in state.live(Run)):
                return "running"
            return "blocked" if any(partition(state, s)) else "queued"
        case _:
            return "invalid"


def failed_dep(state: State, task: Task) -> tuple[str, str] | None:
    """Return the first terminally unsatisfied dependency (id, reason), if any."""
    if not (failed := partition(state, task)[1]):
        return None
    d, s = failed[0], state.subjects.get(failed[0])
    why = "withdrawn" if isinstance(s, Decision) else (s.outcome or "closed") if isinstance(s, Task) else "invalid"
    return d, why


def ready(state: State, task: Task) -> bool:
    """Return True iff every dependency token of task is satisfied."""
    return not any(partition(state, task))


def has_cycle(
    subjects: Mapping[str, Subject], node: str, new_deps: Iterable[str], extra: Mapping[str, Iterable[str]] = {}
) -> bool:
    """Return True if adding edges node -> new_deps (with provisional extra edges) introduces a cycle."""
    seen, todo = set(), list(new_deps)
    while todo:
        if (cur := todo.pop()) == node:
            return True
        if cur not in seen:
            seen.add(cur)
            todo.extend(extra[cur] if cur in extra else deps(t) if isinstance(t := subjects.get(cur), Task) else ())
    return False


def validate_edges(
    subjects: Mapping[str, Subject],
    task_id: str,
    raw_deps: Any,
    *,
    lane: str,
    extra: Mapping[str, Iterable[str]] = {},
) -> str | None:
    """Validate dependency edges for a task; return a refusal reason or None."""
    if not isinstance(raw_deps, list | tuple):
        return "dependencies must be a list of ids"
    cleaned: list[str] = []
    for raw in raw_deps:
        if not isinstance(raw, str) or not raw.strip():
            return f"invalid dependency {raw!r}"
        if raw == task_id:
            return f"cycle: {task_id} cannot depend on itself"
        if raw not in extra:
            if (target := subjects.get(raw)) is None:
                return f"unknown dependency {raw}"
            if not isinstance(target, Decision) and not (isinstance(target, Task) and target.role != "parent"):
                return f"{raw} is not a task or decision"
            if isinstance(target, Task) and target.open and target.wait.deadline is not None:
                return f"{raw} is a check-back, not a work dependency"
            if target.lane != lane:
                return f"{raw} is outside {lane}"
            if token_state(subjects, raw) == "blocked":
                return f"{raw} is already closed without succeeding"
        cleaned.append(raw)
    if task_id and has_cycle(subjects, task_id, cleaned, extra):
        return f"cycle: adding dependencies on {task_id} creates a cycle"
    return None


def yield_target(subjects: Mapping[str, Subject], run_id: str | None) -> Task | None:
    """Return the open non-job, non-parent worker Task owned by run_id, or None."""
    if not (isinstance(r := subjects.get(run_id or ""), Run) and r.open):
        return None
    t = subjects.get(r.about)
    return t if isinstance(t, Task) and t.open and t.role not in ("job", "parent") else None


def with_deps(task: Task, add: Iterable[str], **extra: Any) -> Task:
    """Return task with dependency token ids appended (using Task.after when present, else needs['after'])."""
    merged = tuple(dict.fromkeys((*deps(task), *add)))
    if any(f.name == "after" for f in fields(task)):
        kw: dict[str, Any] = {"after": merged, "needs": dict(task.needs) | extra}
        return replace(task, **kw)
    return replace(task, needs=dict(task.needs) | {"after": list(merged)} | extra)


def event_after(data: Mapping[str, Any]) -> tuple[bool, Any]:
    needs = data.get("needs") if isinstance(data.get("needs"), Mapping) else {}
    if "after" in data and "after" in needs:
        a, b = data["after"], needs["after"]
        return True, ([*a, *b] if isinstance(a, list | tuple) and isinstance(b, list | tuple) else a)
    return (True, data["after"]) if "after" in data else (True, needs["after"]) if "after" in needs else (False, None)


def task_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    """Validate --after and --yield edges on a task event (supports top-level data['after'] and needs['after'])."""
    if (needs := data.get("needs")) is not None and not isinstance(needs, Mapping):
        return "needs must be a mapping"
    needs, ask, (has_after, raw_after) = needs or {}, subjects.get(subject), event_after(data)
    if has_after:
        if "at" in data:
            return "--at and --after cannot be combined"
        if data.get("role") == "parent":
            return "parent messages cannot have --after dependencies"
        if not isinstance(ask, Ask) or not ask.lane:
            return f"{subject} is not an ask"
        if err := validate_edges(subjects, "", raw_after, lane=ask.lane):
            return err
    if not (needs.get("yield") or needs.get("for")):
        return None
    if data.get("role") != "job":
        return "only a computational job can satisfy a worker yield"
    if "at" in data:
        return "--at and --yield cannot be combined"
    if not isinstance(ask, Ask) or not ask.lane:
        return f"{subject} is not an ask"
    if needs.get("yield"):
        if (caller := yield_target(subjects, data.get("run"))) is None:
            return "--yield requires an open worker task run"
        if "for" in needs and needs["for"] != caller.id:
            return f"--yield target {needs['for']} does not match run's task {caller.id}"
    else:
        caller = subjects.get(raw_for) if isinstance(raw_for := needs["for"], str) else None
        if not (isinstance(caller, Task) and caller.open and caller.role not in ("job", "parent")):
            return f"{raw_for!r} is not an open worker task"
        if (rid := data.get("run")) and not (
            isinstance(r := subjects.get(rid), Run) and r.open and r.about == caller.id
        ):
            return f"run {rid} does not own {caller.id}"
    if caller.lane != ask.lane:
        return f"{caller.id} is outside {ask.lane}"
    if has_cycle(subjects, caller.id, (YIELD_JOB,), extra={YIELD_JOB: normalize_deps(raw_after)}):
        return f"cycle: {caller.id} cannot yield to a job that depends on it"
    return None


def sync(state: State) -> tuple[State, list[Task]]:
    """Reconcile open tasks' waits against dependency tokens; block terminally unsatisfied tasks."""
    blocked: list[Task] = []
    while True:
        newly, drop = [], []
        for t in (t for t in state.live(Task) if deps(t) and t.role != "parent" and t.wait.deadline is None):
            if (bad := failed_dep(state, t)) is not None:
                newly.append(replace(t, wait=None, outcome="blocked", why=f"dependency {bad[0]} {bad[1]}"))
                drop.extend(r.id for r in state.live(Run) if r.about == t.id and r.held is not None)
        if not newly:
            break
        state, blocked = (state.drop(*drop).put(*newly) if drop else state.put(*newly)), [*blocked, *newly]
    updates, drop_held = [], []
    for t in (t for t in state.live(Task) if deps(t) and t.role != "parent" and t.wait.deadline is None):
        live_runs = [r for r in state.live(Run) if r.about == t.id and r.role != "judge"]
        if wait_on := blockers(state, t):
            drop_held.extend(r.id for r in live_runs if r.held is not None)
            if not any(r.held is None for r in live_runs) and t.wait != (want := until(*wait_on)):
                updates.append(replace(t, wait=want))
        elif not live_runs and any(not isinstance(s := state.subjects.get(i), Run) or not s.open for i in t.wait.until):
            updates.append(replace(t, wait=OWNER))
    if drop_held or updates:
        state = state.drop(*drop_held).put(*updates) if drop_held else state.put(*updates)
    return state, blocked


def evidence(state: State, task: Task) -> list[dict[str, Any]]:
    """Build durable evidence rows for a task's completed dependency tokens."""
    rows: list[dict[str, Any]] = []
    for id in deps(task):
        match state.subjects.get(id):
            case Task(wait=None) as dep:
                runs = [r for r in state.of(Run) if r.about == dep.id and r.role != "judge" and r.finished is not None]
                last = max(runs, key=lambda r: (r.finished or 0.0, int(r.id.split("-")[1].split(".")[0])), default=None)
                row = {"id": dep.id, "kind": "task", "role": dep.role, "title": dep.title or dep.brief[:160]}
                out = {
                    "outcome": dep.outcome,
                    "run": last.id if last else None,
                    "result": last.result if last else dep.why,
                }
                rows.append(row | out)
            case Decision(wait=None, answer=str() as ans, closed=None) as dec:
                row = {"id": dec.id, "kind": "decision", "title": dec.title or dec.doc.get("title")}
                rows.append(row | {"answer": ans, "picked": list(dec.picked)})
    return rows
