from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

import anyio

from . import hosts, reduce
from .effects import Outcome, executor
from .hosts import JOB, PROFILES, host
from .model import OWNER, Effect, Event, Record, Run, State, Subject, Task, Wait, until

DEFAULT_MAX_REWORK, MAX_REWORK_LIMIT, CHECK_LEASE = 2, 5, 120.0
FORBIDDEN_REVIEWER = frozenset({"owner", "side", "parent", JOB})
ALLOWED_LABELS = frozenset({"unconfirmed", "provisional", "proposed"})
EVIDENCE_RE = re.compile(r"```json:ccu-evidence\s*\n(.*?)\n```", re.S)
VERDICT_RE = re.compile(r"```json:ccu-verdict\s*\n(.*?)\n```", re.S)

Validator = Callable[[Mapping[str, Any], Mapping[str, Any], State], Awaitable[dict[str, Any]]]
VALIDATORS: dict[str, Validator] = {}


@dataclass(frozen=True)
class CheckSpec:
    """Per-item validation and judgment contract read by the check control flow."""

    deterministic: tuple[Mapping[str, Any], ...] = ()
    judgment: tuple[Mapping[str, Any], ...] = ()
    block_successors: bool = True
    reviewer_role: str = "review"
    max_rework: int = DEFAULT_MAX_REWORK


@dataclass(frozen=True, kw_only=True)
class Check(Subject):
    """State machine for deterministic checks, second-worker judgment, and bounded rework of one Task."""

    task: str
    ask: str
    lane: str
    phase: str = "deterministic"
    verdict: str | None = None
    block_successors: bool = True
    reviewer_role: str = "review"
    max_rework: int = DEFAULT_MAX_REWORK
    round: int = 0
    reworks: int = 0
    review_retries: int = 0
    worker_run: str | None = None
    reviewer_run: str | None = None
    deterministic: tuple[Mapping[str, Any], ...] = ()
    judgment: tuple[Mapping[str, Any], ...] = ()
    failures: tuple[Mapping[str, Any], ...] = ()
    history: tuple[Mapping[str, Any], ...] = ()
    evidence: Mapping[str, Any] = field(default_factory=dict)


def check_id(task_id: str) -> str:
    return f"check-{task_id}"


def register_validator(kind: str, fn: Validator) -> None:
    """Register a named deterministic validator for drive-starter check specs."""
    VALIDATORS[kind] = fn


def normalize_judgment(raw: Any) -> tuple[Mapping[str, Any], ...]:
    out: list[dict[str, str]] = []
    for i, item in enumerate(raw or ()):
        if isinstance(item, str) and item.strip():
            out.append({"id": f"criterion-{i + 1}", "criterion": item.strip()})
        elif isinstance(item, Mapping):
            cid, text = str(item.get("id") or "").strip(), str(item.get("criterion") or "").strip()
            out.append({"id": cid, "criterion": text})
    return tuple(out)


def spec_of(task: Task) -> CheckSpec | None:
    """Extract a Task's CheckSpec from its item contract field (106051 hookup) or task.needs['checks']."""
    raw = getattr(task, "checks", None) or getattr(task, "acceptance", None) or task.needs.get("checks")
    if isinstance(raw, CheckSpec):
        return raw if raw.deterministic or raw.judgment else None
    if not isinstance(raw, Mapping):
        return None
    det = tuple(dict(c) for c in raw.get("deterministic") or () if isinstance(c, Mapping))
    jud = normalize_judgment(raw.get("judgment"))
    if not det and not jud:
        return None
    cap = min(max(0, int(raw.get("max_rework", DEFAULT_MAX_REWORK))), MAX_REWORK_LIMIT)
    return CheckSpec(
        deterministic=det,
        judgment=jud,
        block_successors=bool(raw.get("block_successors", True)),
        reviewer_role=str(raw.get("reviewer_role", "review")),
        max_rework=cap,
    )


def deps_of(task: Task) -> tuple[str, ...]:
    """Return predecessor Task IDs from a Task's graph field (105025 hookup) or task.needs['after']."""
    raw = getattr(task, "after", None) or getattr(task, "depends_on", None) or task.needs.get("after") or ()
    return tuple(raw) if isinstance(raw, list | tuple) else ()


def refusal(state: State, ask_id: str, data: Mapping[str, Any]) -> str | None:
    """Validate check contract and dependency graph fields on task submission."""
    needs = data.get("needs") or {}
    if not isinstance(needs, Mapping):
        return None
    if (after := needs.get("after")) is not None:
        if not isinstance(after, list) or not all(isinstance(d, str) and d for d in after):
            return "needs.after must be a list of task ids"
        ask = state.subjects.get(ask_id)
        lane = getattr(ask, "lane", None)
        for dep_id in after:
            if not isinstance(dep := state.subjects.get(dep_id), Task):
                return f"dependency {dep_id} is not a task"
            if lane and dep.lane != lane:
                return f"dependency {dep_id} is outside {lane}"
    if (raw := needs.get("checks")) is None:
        return None
    if not isinstance(raw, Mapping):
        return "needs.checks must be an object"
    if "block_successors" in raw and not isinstance(raw["block_successors"], bool):
        return "needs.checks.block_successors must be a boolean"
    if (mr := raw.get("max_rework", DEFAULT_MAX_REWORK)) is not None:
        if type(mr) is not int or mr < 0 or mr > MAX_REWORK_LIMIT:
            return f"needs.checks.max_rework must be an integer between 0 and {MAX_REWORK_LIMIT}"
    role = raw.get("reviewer_role", "review")
    if not isinstance(role, str) or role not in PROFILES["role"] or role in FORBIDDEN_REVIEWER:
        return f"invalid reviewer_role {role!r}"
    seen_det: set[str] = set()
    if (det := raw.get("deterministic", ())) is not None:
        if not isinstance(det, list | tuple):
            return "needs.checks.deterministic must be a list"
        for item in det:
            if not isinstance(item, Mapping):
                return "each deterministic check must be an object"
            cid, kind = item.get("id"), item.get("kind")
            if not isinstance(cid, str) or not cid.strip() or cid in seen_det:
                return f"deterministic check requires a unique non-empty id, got {cid!r}"
            if not isinstance(kind, str) or kind not in VALIDATORS:
                return f"unknown deterministic check kind {kind!r}"
            seen_det.add(cid)
    seen_jud: set[str] = set()
    if (jud := raw.get("judgment", ())) is not None:
        if not isinstance(jud, list | tuple):
            return "needs.checks.judgment must be a list"
        for item in normalize_judgment(jud) if len(jud) == len(normalize_judgment(jud)) else ():
            if not item["id"] or not item["criterion"] or item["id"] in seen_jud:
                return f"judgment criterion requires unique id and text, got {item!r}"
            seen_jud.add(item["id"])
        if len(seen_jud) != len(jud):
            return "each judgment criterion must be a non-empty string or {id, criterion}"
    return None


def blocks_successor(state: State, dep_id: str) -> bool:
    """True when a closed predecessor blocks downstream successors under its acceptance switch."""
    if not isinstance(dep := state.subjects.get(dep_id), Task):
        return True
    if dep.open:
        return False
    if isinstance(chk := state.subjects.get(check_id(dep_id)), Check):
        return chk.verdict not in ("passed", "advised")
    return dep.outcome != "ok"


def dep_status(state: State, task: Task) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return (open_predecessors, blocking_failed_predecessors) for a Task."""
    deps = deps_of(task)
    open_deps = tuple(d for d in deps if isinstance(s := state.subjects.get(d), Task) and s.open)
    blocked = tuple(d for d in deps if d not in open_deps and blocks_successor(state, d))
    return open_deps, blocked


def awaiting_check(state: State, task_id: str) -> bool:
    chk = state.subjects.get(check_id(task_id))
    return isinstance(chk, Check) and chk.open and chk.phase in ("deterministic", "judgment")


def runnable(state: State, task: Task) -> bool:
    """True when a live Task is neither awaiting a Check nor waiting/blocked on DAG predecessors."""
    if awaiting_check(state, task.id):
        return False
    open_deps, blocked = dep_status(state, task)
    return not open_deps and not blocked


def initial_wait(state: State, task: Task) -> Wait:
    open_deps, _ = dep_status(state, task)
    return until(*open_deps) if open_deps else OWNER


def acceptance_result(state: State, task_id: str) -> dict[str, Any] | None:
    """Read-only acceptance summary for graph dispatchers (105025), contracts (106051), and projections."""
    if not isinstance(chk := state.subjects.get(check_id(task_id)), Check):
        return None
    return {
        "check": chk.id,
        "task": chk.task,
        "phase": chk.phase,
        "verdict": chk.verdict,
        "block_successors": chk.block_successors,
        "blocks": blocks_successor(state, task_id),
        "round": chk.round,
        "reworks": chk.reworks,
        "max_rework": chk.max_rework,
        "deterministic": list(chk.deterministic),
        "judgment": list(chk.judgment),
        "failures": list(chk.failures),
    }


def predecessor_advisories(state: State, task: Task) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for dep_id in deps_of(task):
        if isinstance(chk := state.subjects.get(check_id(dep_id)), Check) and chk.verdict == "advised":
            out.append({"task": dep_id, "check": chk.id, "verdict": chk.verdict, "failures": list(chk.failures)})
    return out


def extract_json(text: str | None, pattern: re.Pattern[str]) -> dict[str, Any] | None:
    if not text:
        return None
    if m := pattern.search(text):
        parsed = hosts.parse_json(m.group(1).strip())
        return parsed if parsed else None
    parsed = hosts.parse_json(text.strip())
    return parsed if parsed else None


def extract_evidence(data: Mapping[str, Any], text: str | None) -> dict[str, Any]:
    if isinstance(ev := data.get("evidence"), Mapping):
        return dict(ev)
    if (parsed := extract_json(text, EVIDENCE_RE)) is None:
        return {}
    if isinstance(inner := parsed.get("evidence"), Mapping):
        return dict(inner)
    return parsed if EVIDENCE_RE.search(text or "") else {}


def extract_verdict(data: Mapping[str, Any], text: str | None) -> dict[str, Any] | None:
    if isinstance(v := data.get("verdict"), Mapping):
        return dict(v)
    if (parsed := extract_json(text, VERDICT_RE)) is None:
        return None
    return parsed if isinstance(parsed.get("criteria"), Mapping) or VERDICT_RE.search(text or "") else None


def evaluate_judgment(
    criteria: tuple[Mapping[str, Any], ...], data: Mapping[str, Any], text: str | None
) -> tuple[tuple[dict[str, Any], ...], tuple[dict[str, Any], ...], bool]:
    """Validate structured judgment verdict; never treat a plain nonempty string as passing quality."""
    verdict = extract_verdict(data, text)
    if not isinstance(verdict, Mapping) or not isinstance(got := verdict.get("criteria"), Mapping):
        ids = ", ".join(c["id"] for c in criteria)
        miss = (
            {
                "id": "judgment",
                "kind": "judgment",
                "status": "missing_evidence",
                "detail": f"missing verdict for {ids}",
            },
        )
        return miss, miss, False
    results, failures, missing_any = [], [], False
    for crit in criteria:
        cid = crit["id"]
        entry = got.get(cid)
        if not isinstance(entry, Mapping) or type(entry.get("passed")) is not bool:
            row = {"id": cid, "kind": "judgment", "status": "missing_evidence", "detail": f"missing verdict for {cid}"}
            results.append(row)
            failures.append(row)
            missing_any = True
            continue
        ev = entry.get("evidence")
        if not isinstance(ev, str) or len(ev.strip().split()) < 2:
            row = {"id": cid, "kind": "judgment", "status": "missing_evidence", "detail": f"missing evidence for {cid}"}
            results.append(row)
            failures.append(row)
            missing_any = True
            continue
        status = "passed" if entry["passed"] else "failed"
        row = {"id": cid, "kind": "judgment", "status": status, "detail": ev.strip()}
        results.append(row)
        if not entry["passed"]:
            failures.append(row)
    if not failures and verdict.get("passed") is False:
        reason = str(verdict.get("summary") or "reviewer rejected overall verdict").strip()
        row = {"id": "judgment", "kind": "judgment", "status": "failed", "detail": reason}
        results.append(row)
        failures.append(row)
    return tuple(results), tuple(failures), not missing_any


def sync_dependents(state: State, closed_task_id: str) -> State:
    updates: list[Subject] = []
    for task in state.live(Task):
        if closed_task_id not in deps_of(task):
            continue
        open_deps, _ = dep_status(state, task)
        new_wait = until(*open_deps) if open_deps else OWNER
        if new_wait != task.wait:
            updates.append(replace(task, wait=new_wait))
    return state.put(*updates) if updates else state


def start_judgment(state: State, event: Event, task: Task, chk: Check) -> reduce.Result:
    suffix = f".t{chk.review_retries}" if chk.review_retries else ""
    name = f"run-{event.seq}-{chk.id}.r{chk.round}{suffix}"
    run, effect = reduce.start(event, chk.reviewer_role, chk.id, task.lane, name=name)
    updated_chk = replace(chk, phase="judgment", reviewer_run=run.id, wait=until(run.id))
    updated_task = replace(task, wait=until(chk.id))
    return state.put(run, updated_chk, updated_task), [effect]


def finish_task(state: State, event: Event, task: Task, outcome: str, *, wake: bool | None = None) -> reduce.Result:
    state = sync_dependents(state, task.id)
    batch = task.needs.get("batch") and outcome == "ok"
    rest = batch and any(t.ask == task.ask for t in state.live(Task))
    if (caller := state.subjects.get(task.needs.get("follow") or "")) and caller.open:
        return state, []
    do_wake = (not rest) if wake is None else wake
    state = reduce.deliver(state, task.lane, event, task.ask, wake=do_wake)
    return reduce.settle(state, task.lane, event)


def task_closed(state: State, event: Event, task: Task, outcome: str) -> reduce.Result:
    if isinstance(chk := state.subjects.get(check_id(task.id)), Check) and chk.open:
        state = state.put(replace(chk, wait=None, phase="failed", verdict="failed"))
    return finish_task(state, event, task, outcome)


def accept(state: State, event: Event, task: Task, chk: Check) -> reduce.Result:
    entry = {
        "round": chk.round,
        "worker_run": chk.worker_run,
        "reviewer_run": chk.reviewer_run,
        "phase": "passed",
        "failures": [],
    }
    closed_chk = replace(chk, wait=None, phase="passed", verdict="passed", failures=(), history=(*chk.history, entry))
    closed_task = replace(task, wait=None, outcome="ok")
    state = state.put(closed_chk, closed_task)
    state, effects = finish_task(state, event, closed_task, "ok")
    state, more = reduce.schedule(state, event)
    return state, [*effects, *more]


def fail_check(
    state: State,
    event: Event,
    task: Task,
    chk: Check,
    failures: tuple[Mapping[str, Any], ...],
    *,
    reworkable: bool,
) -> reduce.Result:
    entry = {
        "round": chk.round,
        "worker_run": chk.worker_run,
        "reviewer_run": chk.reviewer_run,
        "phase": chk.phase,
        "failures": list(failures),
    }
    history = (*chk.history, entry)
    if reworkable and chk.reworks < min(chk.max_rework, MAX_REWORK_LIMIT):
        rework_chk = replace(
            chk,
            phase="rework",
            round=chk.round + 1,
            reworks=chk.reworks + 1,
            review_retries=0,
            reviewer_run=None,
            failures=failures,
            history=history,
            wait=until(task.id),
        )
        state = state.put(rework_chk, replace(task, wait=OWNER))
        return reduce.schedule(state, event)
    if chk.block_successors:
        why = "; ".join(f"{f['id']} ({f['status']}): {f['detail']}" for f in failures)[:500]
        closed_chk = replace(chk, wait=None, phase="failed", verdict="failed", failures=failures, history=history)
        closed_task = replace(task, wait=None, outcome="rejected", why=why)
        state = state.put(closed_chk, closed_task)
        state, effects = finish_task(state, event, closed_task, "rejected", wake=True)
        state, more = reduce.schedule(state, event)
        return state, [*effects, *more]
    closed_chk = replace(chk, wait=None, phase="advised", verdict="advised", failures=failures, history=history)
    closed_task = replace(task, wait=None, outcome="ok")
    state = state.put(closed_chk, closed_task)
    state, effects = finish_task(state, event, closed_task, "ok")
    state, more = reduce.schedule(state, event)
    return state, [*effects, *more]


def worker_completed(state: State, event: Event, task: Task, run: Run) -> reduce.Result:
    spec = spec_of(task)
    assert spec is not None
    cid = check_id(task.id)
    prev = state.subjects.get(cid)
    ev = extract_evidence(event.data, run.result)
    if isinstance(prev, Check):
        chk = replace(
            prev,
            worker_run=run.id,
            reviewer_run=None,
            review_retries=0,
            deterministic=(),
            judgment=(),
            evidence=ev,
        )
    else:
        chk = Check(
            id=cid,
            wait=Wait(deadline=event.at + CHECK_LEASE),
            task=task.id,
            ask=task.ask,
            lane=task.lane,
            block_successors=spec.block_successors,
            reviewer_role=spec.reviewer_role,
            max_rework=spec.max_rework,
            worker_run=run.id,
            evidence=ev,
        )
    if spec.deterministic:
        det_chk = replace(chk, phase="deterministic", wait=Wait(deadline=event.at + CHECK_LEASE))
        state = state.put(det_chk, replace(task, wait=until(det_chk.id)))
        eff = Effect("check.run", {"check": det_chk.id, "task": task.id, "round": det_chk.round, "run": run.id})
        return state, [eff]
    return start_judgment(state, event, task, chk)


def review_ended(
    state: State, event: Event, run: Run, outcome: str, text: str | None
) -> tuple[State, list[Effect], bool]:
    chk = state.subjects.get(run.about)
    if not (isinstance(chk, Check) and chk.open and chk.phase == "judgment" and chk.reviewer_run == run.id):
        return state, [], False
    task = state.subjects.get(chk.task)
    if not (isinstance(task, Task) and task.open):
        return state.put(replace(chk, wait=None, phase="stopped", verdict="stopped")), [], False
    lost = outcome == "lost"
    kept = lost and host(run) == "remote"
    state = state.defect(f"host.lost:{host(run)}") if lost else state
    if outcome in ("unstarted", "lost") and chk.review_retries == 0:
        state, effects = start_judgment(state, event, task, replace(chk, review_retries=1))
        return state, effects, kept
    if outcome != "ok":
        detail = f"reviewer {run.id} ended {outcome}: {text or 'no details'}"
        fail = ({"id": "judgment", "kind": "judgment", "status": "error", "detail": detail},)
        state, effects = fail_check(state, event, task, replace(chk, judgment=fail), fail, reworkable=False)
        return state, effects, kept
    spec = spec_of(task)
    assert spec is not None
    results, failures, reworkable = evaluate_judgment(spec.judgment, event.data, text)
    chk = replace(chk, judgment=results)
    if not failures:
        state, effects = accept(state, event, task, chk)
        return state, effects, kept
    state, effects = fail_check(state, event, task, chk, failures, reworkable=reworkable)
    return state, effects, kept


def stop_check(state: State, event: Event, task: Task) -> tuple[State, list[Effect]]:
    if not (isinstance(chk := state.subjects.get(check_id(task.id)), Check) and chk.open):
        return sync_dependents(state, task.id), []
    runs = [r for r in state.live(Run) if r.about == chk.id and r.role != "judge"]
    lease = Wait(deadline=event.at + reduce.CHECK_LEASE)
    stopped = [replace(r, held=None, lapses=max(r.lapses, 1), wait=lease) for r in runs]
    closed_chk = replace(chk, wait=None, phase="stopped", verdict="stopped")
    state = sync_dependents(state.put(closed_chk, *stopped), task.id)
    return state, [Effect("run.stop", {"run": r.id}) for r in runs]


@reduce.on("check.evaluated")
def evaluated(state: State, event: Event) -> reduce.Result:
    chk = state.subjects.get(event.subject)
    if not (isinstance(chk, Check) and chk.open and chk.phase == "deterministic"):
        return state, []
    if event.data.get("round") != chk.round or event.data.get("run") != chk.worker_run:
        return state, []
    task = state.subjects.get(chk.task)
    if not (isinstance(task, Task) and task.open):
        return state.put(replace(chk, wait=None, phase="stopped", verdict="stopped")), []
    spec = spec_of(task)
    assert spec is not None
    raw_results = event.data.get("results")
    if not isinstance(raw_results, list) or not raw_results:
        miss = (
            {
                "id": "deterministic",
                "kind": "deterministic",
                "status": "missing_evidence",
                "detail": "no check results",
            },
        )
        return fail_check(state, event, task, replace(chk, deterministic=miss), miss, reworkable=True)
    results = tuple(dict(r) for r in raw_results if isinstance(r, Mapping))
    seen_ids = {r.get("id") for r in results}
    missing = [
        {
            "id": c["id"],
            "kind": c["kind"],
            "status": "missing_evidence",
            "detail": f"check {c['id']} produced no result",
        }
        for c in spec.deterministic
        if c["id"] not in seen_ids
    ]
    all_results = (*results, *missing)
    failures = tuple(r for r in all_results if r.get("status") != "passed")
    chk = replace(chk, deterministic=all_results)
    if failures or event.data.get("passed") is False:
        if not failures:
            failures = ({"id": "deterministic", "kind": "deterministic", "status": "failed", "detail": "check failed"},)
        return fail_check(state, event, task, chk, failures, reworkable=True)
    if spec.judgment:
        return start_judgment(state, event, task, replace(chk, failures=()))
    return accept(state, event, task, chk)


def wake_check(state: State, event: Event, chk: Check) -> reduce.Result:
    if not (isinstance(task := state.subjects.get(chk.task), Task) and task.open):
        return state.put(replace(chk, wait=None, phase="stopped", verdict="stopped")), []
    fail = ({"id": chk.phase, "kind": chk.phase, "status": "error", "detail": f"{chk.phase} check timed out"},)
    return fail_check(state, event, task, chk, fail, reworkable=False)


reduce.WAKE[Check] = wake_check


def projection_extra(state: State, subject: Subject) -> dict[str, Any]:
    if isinstance(subject, Task):
        out: dict[str, Any] = {}
        if isinstance(chk := state.subjects.get(check_id(subject.id)), Check) and (chk.failures or chk.history):
            out["check_feedback"] = {
                "check": chk.id,
                "round": chk.round,
                "reworks": chk.reworks,
                "max_rework": chk.max_rework,
                "failures": list(chk.failures),
                "history": list(chk.history),
            }
        if adv := predecessor_advisories(state, subject):
            out["predecessor_advisories"] = adv
        return out
    if isinstance(subject, Check):
        task, worker = state.subjects.get(subject.task), state.subjects.get(subject.worker_run or "")
        spec = spec_of(task) if isinstance(task, Task) else None
        return {
            "review": {
                "task": task.id if isinstance(task, Task) else subject.task,
                "brief": task.brief if isinstance(task, Task) else "",
                "worker_run": subject.worker_run,
                "worker_result": worker.result if isinstance(worker, Run) else None,
                "evidence": dict(subject.evidence),
                "deterministic": list(subject.deterministic),
                "criteria": list(spec.judgment) if spec else [],
                "verdict_format": {
                    "passed": True,
                    "criteria": {"<id>": {"passed": True, "evidence": "<concrete evidence>"}},
                },
            }
        }
    return {}


def valid_image(data: bytes) -> bool:
    if not data:
        return False
    if data.startswith((b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff", b"GIF87a", b"GIF89a")):
        return True
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return True
    head = data[:512].lstrip().lower()
    return (head.startswith(b"<svg") or b"<svg" in head) and b"</svg>" in data.lower()


async def validate_quote(spec: Mapping[str, Any], evidence: Mapping[str, Any], state: State) -> dict[str, Any]:
    cid = spec["id"]
    items = evidence.get(cid, evidence.get("quotes"))
    if not isinstance(items, list) or not items:
        return {"id": cid, "kind": "quote", "status": "missing_evidence", "detail": f"missing quote evidence for {cid}"}
    sources: dict[str, str] = {k: str(v) for k, v in (spec.get("sources") or {}).items()}
    if isinstance(src := spec.get("source"), str):
        sources.setdefault("default", src)
    files = {k: str(v) for k, v in (spec.get("source_files") or {}).items()}
    if isinstance(sf := spec.get("source_file"), str):
        files.setdefault("default", sf)
    for name, path in files.items():
        if await (p := anyio.Path(path)).is_file():
            sources[name] = await p.read_text()
    errors: list[str] = []
    for entry in items:
        if not isinstance(entry, Mapping) or not isinstance(q := entry.get("quote"), str) or not q.strip():
            errors.append("quote entry missing non-empty quote text")
            continue
        name = str(entry.get("source") or ("default" if "default" in sources else next(iter(sources), "")))
        if name not in sources:
            errors.append(f"authoritative source {name!r} not found")
        elif q not in sources[name]:
            errors.append(f"quote not found verbatim in {name!r}: {q[:120]!r}")
    if errors:
        return {"id": cid, "kind": "quote", "status": "failed", "detail": "; ".join(errors)}
    return {"id": cid, "kind": "quote", "status": "passed", "detail": f"verified {len(items)} quote(s)"}


async def validate_record(spec: Mapping[str, Any], evidence: Mapping[str, Any], state: State) -> dict[str, Any]:
    cid = spec["id"]
    items = evidence.get(cid, evidence.get("records"))
    if not isinstance(items, list) or not items:
        return {
            "id": cid,
            "kind": "record",
            "status": "missing_evidence",
            "detail": f"missing record evidence for {cid}",
        }
    confirmed = {r.id for r in state.of(Record) if r.commit and r.status != "failed"} | set(spec.get("confirmed", ()))
    allowed = frozenset(str(x).strip().lower() for x in spec.get("allowed_labels", ALLOWED_LABELS))
    bad: list[str] = []
    for entry in items:
        if isinstance(entry, str):
            rid, label = entry.strip(), None
        elif isinstance(entry, Mapping):
            rid, label = str(entry.get("id") or "").strip(), entry.get("label")
        else:
            bad.append("invalid record entry")
            continue
        if not rid:
            bad.append("empty record id")
        elif rid in confirmed:
            continue
        elif isinstance(label, str) and label.strip().lower() in allowed:
            continue
        else:
            bad.append(f"{rid} ({f'invalid label {label!r}' if label else 'unconfirmed and unlabeled'})")
    if bad:
        return {"id": cid, "kind": "record", "status": "failed", "detail": "; ".join(bad)}
    return {"id": cid, "kind": "record", "status": "passed", "detail": f"verified {len(items)} record reference(s)"}


async def validate_rendered_images(
    spec: Mapping[str, Any], evidence: Mapping[str, Any], state: State
) -> dict[str, Any]:
    cid = spec["id"]
    raw = evidence.get(cid, evidence.get("images"))
    if isinstance(raw, Mapping):
        named = {str(k): str(v) for k, v in raw.items() if isinstance(v, str)}
    elif isinstance(raw, list):
        named = {
            str(x["name"]): str(x["path"]) for x in raw if isinstance(x, Mapping) and x.get("name") and x.get("path")
        }
    else:
        named = {}
    if not named:
        return {
            "id": cid,
            "kind": "rendered_images",
            "status": "missing_evidence",
            "detail": f"missing image evidence for {cid}",
        }
    bad = [f"{name}: missing required image" for name in spec.get("required", ()) if name not in named]
    for name, path in named.items():
        if not await (p := anyio.Path(path)).is_file():
            bad.append(f"{name}: file not found ({path})")
        elif not valid_image(await p.read_bytes()):
            bad.append(f"{name}: invalid or empty rendered image ({path})")
    if bad:
        return {"id": cid, "kind": "rendered_images", "status": "failed", "detail": "; ".join(bad)}
    return {
        "id": cid,
        "kind": "rendered_images",
        "status": "passed",
        "detail": f"verified {len(named)} rendered image(s)",
    }


async def validate_glossary(spec: Mapping[str, Any], evidence: Mapping[str, Any], state: State) -> dict[str, Any]:
    cid = spec["id"]
    raw = evidence.get(cid, evidence.get("glossary"))
    if not isinstance(raw, Mapping) or not raw:
        return {
            "id": cid,
            "kind": "glossary",
            "status": "missing_evidence",
            "detail": f"missing glossary evidence for {cid}",
        }
    defs = raw["definitions"] if isinstance(raw.get("definitions"), Mapping) else raw
    extra_terms = raw.get("terms") if isinstance(raw.get("terms"), list) else ()
    terms = list(dict.fromkeys([*spec.get("terms", ()), *[t for t in extra_terms if isinstance(t, str) and t.strip()]]))
    if not terms:
        return {"id": cid, "kind": "glossary", "status": "missing_evidence", "detail": f"no terms to verify for {cid}"}
    by_key = {k.strip().casefold(): v for k, v in defs.items() if isinstance(k, str)}
    bad: list[str] = []
    for term in terms:
        defn = by_key.get(term.strip().casefold())
        if (
            not isinstance(defn, str)
            or len(defn.strip().split()) < 2
            or defn.strip().casefold() == term.strip().casefold()
        ):
            bad.append(f"{term} ({'missing' if defn is None else 'trivial definition'})")
    if bad:
        return {"id": cid, "kind": "glossary", "status": "failed", "detail": f"glossary gaps: {', '.join(bad)}"}
    return {"id": cid, "kind": "glossary", "status": "passed", "detail": f"covered {len(terms)} glossary term(s)"}


async def validate_command(spec: Mapping[str, Any], evidence: Mapping[str, Any], state: State) -> dict[str, Any]:
    cid = spec["id"]
    argv, cmd = spec.get("argv"), spec.get("command")
    if not (isinstance(argv, list) and argv) and not (isinstance(cmd, str) and cmd.strip()):
        return {"id": cid, "kind": "command", "status": "failed", "detail": f"check {cid} missing argv or command"}
    timeout = min(float(spec.get("timeout", 30.0)), 300.0)
    cwd = spec.get("cwd")
    if isinstance(argv, list) and argv:
        proc = await asyncio.create_subprocess_exec(
            *map(str, argv),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=cwd,
        )
    else:
        proc = await asyncio.create_subprocess_shell(
            str(cmd),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=cwd,
        )
    payload = json.dumps({"evidence": evidence}, default=sorted).encode()
    try:
        out, err = await asyncio.wait_for(proc.communicate(payload), timeout)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        return {"id": cid, "kind": "command", "status": "failed", "detail": f"command timed out after {timeout}s"}
    text = (err or out).decode(errors="replace").strip()[:300]
    if proc.returncode == 0:
        return {"id": cid, "kind": "command", "status": "passed", "detail": text or "exit 0"}
    return {"id": cid, "kind": "command", "status": "failed", "detail": f"exit {proc.returncode}: {text or 'failed'}"}


VALIDATORS |= {
    "quote": validate_quote,
    "record": validate_record,
    "rendered_images": validate_rendered_images,
    "glossary": validate_glossary,
    "command": validate_command,
}


@executor("check.run")
async def run_checks(id: str, effect: Effect, state: State) -> Outcome | None:
    data = effect.data
    chk = state.subjects.get(data["check"])
    task = state.subjects.get(data["task"])
    if not (isinstance(chk, Check) and chk.open and chk.phase == "deterministic" and isinstance(task, Task)):
        return None
    if chk.round != data["round"] or chk.worker_run != data["run"]:
        return None
    spec = spec_of(task)
    if spec is None:
        return None
    results: list[dict[str, Any]] = []
    for item in spec.deterministic:
        try:
            res = await VALIDATORS[item["kind"]](item, chk.evidence, state)
        except Exception as error:
            res = {
                "id": item["id"],
                "kind": item["kind"],
                "status": "error",
                "detail": f"{type(error).__name__}: {error}",
            }
        results.append(res)
    passed = all(r["status"] == "passed" for r in results)
    return "check.evaluated", chk.id, {"round": data["round"], "run": data["run"], "passed": passed, "results": results}
