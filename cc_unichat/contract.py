from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import Any

from . import doc
from .hosts import JOB, seq
from .model import Decision, Effect, Event, Post, Record, State, Subject, Task, until
from .reduce import RULES, Result, deliver, on, settle

CHECK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
CHECK_KINDS, DOC_KINDS, UNVERIFIED = (
    frozenset({"evidence", "job", "doc", "record"}),
    frozenset({"say", "decide", "page"}),
    "unverified",
)
CHECK_KEYS = {
    "evidence": frozenset({"id", "kind", "summary"}),
    "job": frozenset({"id", "kind", "summary"}),
    "doc": frozenset({"id", "kind", "summary", "doc_kind", "blocks"}),
    "record": frozenset({"id", "kind", "summary", "record_kind", "merged"}),
}


def non_empty(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a non-empty string")
    return value.strip()


def normalize_check(raw: Any, i: int) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise ValueError(f"checks[{i}] must be a JSON object")
    cid = non_empty(raw.get("id"), f"checks[{i}].id")
    if not CHECK_ID.fullmatch(cid):
        raise ValueError(f"checks[{i}].id {cid!r} must match {CHECK_ID.pattern}")
    if (kind := raw.get("kind")) not in CHECK_KINDS:
        raise ValueError(f"checks[{i}].kind must be one of {', '.join(sorted(CHECK_KINDS))}")
    if extra := sorted(set(raw) - CHECK_KEYS[kind]):
        raise ValueError(f"checks[{i}] has unexpected field {extra[0]!r} for kind {kind!r}")
    out: dict[str, Any] = {"id": cid, "kind": kind}
    if "summary" in raw:
        out["summary"] = non_empty(raw["summary"], f"checks[{i}].summary")
    if kind == "doc":
        if (dk := raw.get("doc_kind", "say")) not in DOC_KINDS:
            raise ValueError(f"checks[{i}].doc_kind must be one of {', '.join(sorted(DOC_KINDS))}")
        out["doc_kind"] = dk
        if "blocks" in raw:
            if not isinstance(bs := raw["blocks"], list | tuple) or not bs:
                raise ValueError(f"checks[{i}].blocks must be a non-empty list of block kinds")
            out["blocks"] = [non_empty(b, f"checks[{i}].blocks[{j}]") for j, b in enumerate(bs)]
    elif kind == "record":
        if "record_kind" in raw:
            out["record_kind"] = non_empty(raw["record_kind"], f"checks[{i}].record_kind")
        if "merged" in raw:
            if not isinstance(raw["merged"], bool):
                raise ValueError(f"checks[{i}].merged must be a boolean")
            out["merged"] = raw["merged"]
    return out


def normalize_contract(data: Mapping[str, Any]) -> dict[str, Any]:
    """Validate and normalize per-item deliverable, acceptance criteria, and required checks."""
    out: dict[str, Any] = {}
    if (deliv := data.get("deliverable")) not in (None, ""):
        out["deliverable"] = non_empty(deliv, "deliverable")
    if (acc := data.get("acceptance")) is not None:
        if not isinstance(acc, list | tuple):
            raise ValueError("acceptance must be a list of non-empty strings")
        out["acceptance"] = tuple(non_empty(x, f"acceptance[{i}]") for i, x in enumerate(acc))
    if (raw := data.get("checks")) is not None:
        if not isinstance(raw, list | tuple):
            raise ValueError("checks must be a list of check objects")
        checks = tuple(normalize_check(c, i) for i, c in enumerate(raw))
        ids = [c["id"] for c in checks]
        if dup := next((c for i, c in enumerate(ids) if c in ids[:i]), None):
            raise ValueError(f"duplicate required check id {dup!r}")
        out["checks"] = checks
    return out


def parse_verifies(raw: Any) -> tuple[str, str]:
    """Parse a TASK:CHECK verification reference into (task_id, check_id)."""
    if isinstance(raw, Mapping):
        tid, cid = raw.get("task"), raw.get("check")
    elif isinstance(raw, str) and ":" in raw:
        tid, _, cid = raw.partition(":")
    else:
        raise ValueError("verifies must be TASK:CHECK or {task, check}")
    tid, cid = non_empty(tid, "verifies.task"), non_empty(cid, "verifies.check")
    if not CHECK_ID.fullmatch(cid):
        raise ValueError(f"invalid check id {cid!r}")
    return tid, cid


def check_spec(task: Task, check_id: str) -> Mapping[str, Any] | None:
    return next((c for c in task.checks if c["id"] == check_id), None)


def has_contract(task: Task) -> bool:
    """True when a task defines a per-item deliverable, acceptance criteria, or required checks."""
    return bool(task.deliverable or task.acceptance or task.checks)


def waiting_on_checks(state: State, task: Task) -> bool:
    """True when an open contracted task waits solely on open verification check jobs."""
    ids = task.wait.until if task.open and task.checks and task.wait else frozenset()
    return bool(ids) and all(isinstance(s := state.subjects.get(i), Task) and s.role == JOB for i in ids)


def creates_cycle(subjects: Mapping[str, Subject], task_id: str, job_id: str) -> bool:
    seen, stack = {task_id}, [job_id]
    while stack:
        if (cur := stack.pop()) in seen:
            return True
        seen.add(cur)
        if isinstance(t := subjects.get(cur), Task):
            stack.extend(str(e["subject"]) for e in t.evidence.values() if isinstance(e.get("subject"), str))
    return False


def validate_doc_payload(raw: Any, spec: Mapping[str, Any]) -> str | None:
    if not isinstance(raw, Mapping):
        return "doc must be a JSON object"
    kind = spec.get("doc_kind", "say")
    try:
        if kind == "page":
            from . import pages

            if pages.installed():
                pages.check(raw)
            else:
                bs = raw.get("blocks")
                if not (isinstance(raw.get("title"), str) and raw["title"].strip()):
                    return "page needs a non-empty title"
                if not (
                    isinstance(bs, list | tuple) and bs and all(isinstance(b, Mapping) and b.get("kind") for b in bs)
                ):
                    return "page needs at least one block with a kind"
                if opts := [b for b in bs if b.get("kind") == "options" and isinstance(b.get("options"), list | tuple)]:
                    doc.check_options({"blocks": opts})
        else:
            parsed = doc.Doc.of(raw)
            doc.check_options(raw, reasons=kind == "decide")
            if (kind == "decide") != bool(parsed.options):
                return "decide doc requires an options block" if kind == "decide" else "say doc cannot include options"
    except doc.DocError as err:
        return str(err)
    present = {b.get("kind") for b in raw.get("blocks", ()) if isinstance(b, Mapping)}
    missing = [k for k in spec.get("blocks", ()) if k not in present]
    return f"missing required block kind: {', '.join(missing)}" if missing else None


def check_result(state: State, task: Task, spec: Mapping[str, Any]) -> dict[str, Any]:
    """Deterministically evaluate one required check on a task against current state."""
    cid, kind = spec["id"], spec["kind"]
    base: dict[str, Any] = {"id": cid, "kind": kind} | ({"summary": spec["summary"]} if "summary" in spec else {})
    if (ev := task.evidence.get(cid)) is None:
        return base | {"status": "missing", "reason": "no evidence submitted"}
    sid = str(ev.get("subject") or "")
    sub = state.subjects.get(sid)
    match kind:
        case "evidence":
            note = str(ev.get("summary") or "").strip()
            refs = [r for r in ev.get("refs", ()) if isinstance(r, str) and r.strip()]
            extra = ({"evidence": note} if note else {}) | ({"refs": refs} if refs else {})
            ok = ev.get("ok", True) is True and bool(note)
            return (
                base
                | ({"status": "passed"} if ok else {"status": "failed", "reason": note or "reported failed"})
                | extra
            )
        case "job":
            if not isinstance(sub, Task) or sub.role != JOB:
                return base | {"status": "failed", "subject": sid, "reason": f"{sid or 'missing'} is not a job task"}
            if sub.open:
                return base | {"status": "pending", "subject": sid, "reason": f"job {sid} running"}
            why = f"job {sid} {sub.outcome or 'failed'}" + (f" ({sub.why})" if sub.why else "")
            return (
                base
                | {"subject": sid}
                | ({"status": "passed"} if sub.outcome == "ok" else {"status": "failed", "reason": why})
            )
        case "doc":
            if "doc" in ev:
                err = validate_doc_payload(ev["doc"], spec)
                return base | ({"status": "passed"} if err is None else {"status": "failed", "reason": err})
            if isinstance(sub, Post) and (sub.gone or sub.returned):
                err = f"post {sid} was retracted or returned"
            elif isinstance(sub, Decision) and sub.closed is not None:
                err = f"decision {sid} is closed"
            elif isinstance(sub, Post | Decision) or (sub is not None and type(sub).__name__ == "Page"):
                err = validate_doc_payload(sub.doc, spec)
            else:
                err = f"{sid or 'missing'} is not a doc subject"
            return (
                base | {"subject": sid} | ({"status": "passed"} if err is None else {"status": "failed", "reason": err})
            )
        case _:
            if not isinstance(sub, Record):
                err = f"record {sid or 'missing'} not found"
            elif (want := spec.get("record_kind")) and sub.kind != want:
                err = f"record {sid} is {sub.kind}, expected {want}"
            elif spec.get("merged") and not sub.commit:
                err = f"record {sid} is not merged yet"
            else:
                err = None
            return (
                base | {"subject": sid} | ({"status": "passed"} if err is None else {"status": "failed", "reason": err})
            )


def evaluate(state: State, task: Task) -> dict[str, Any]:
    """Evaluate all required checks on a task and return aggregate status, buckets, and per-check results."""
    rows = [check_result(state, task, spec) for spec in task.checks]
    buckets = {st: [r["id"] for r in rows if r["status"] == st] for st in ("passed", "pending", "failed", "missing")}
    jobs = list(dict.fromkeys(r["subject"] for r in rows if r["status"] == "pending" and "subject" in r))
    miss = [f"missing required checks: {', '.join(buckets['missing'])}"] if buckets["missing"] else []
    fails = [f"{r['id']} ({r.get('reason', 'failed')})" for r in rows if r["status"] == "failed"]
    fail = [f"failed required checks: {'; '.join(fails)}"] if fails else []
    status = "none" if not rows else "failed" if (fail or miss) else "pending" if buckets["pending"] else "passed"
    return buckets | {
        "status": status,
        "pending_jobs": jobs,
        "checks": rows,
        "reason": "; ".join([*miss, *fail]) or None,
    }


def satisfied(state: State, task: Task | str) -> bool:
    """Narrow DAG-integration hook: True iff task closed successfully with all required checks passed."""
    t = state.subjects.get(task) if isinstance(task, str) else task
    return (
        isinstance(t, Task)
        and not t.open
        and t.outcome == "ok"
        and (not t.checks or evaluate(state, t)["status"] == "passed")
    )


def unsatisfied(state: State, deps: Iterable[str]) -> list[str]:
    """Return prerequisite task IDs from deps that do not yet satisfy successful completion."""
    return [dep for dep in deps if not satisfied(state, dep)]


def summary(state: State, task: Task) -> dict[str, Any] | None:
    """Observable contract and check summary for show/projection/pages/web; None for ordinary tasks."""
    if not has_contract(task):
        return None
    ev = evaluate(state, task)
    out = {k: ev[k] for k in ("status", "passed", "pending", "failed", "missing", "checks")}
    out |= {"deliverable": task.deliverable, "acceptance": list(task.acceptance), "satisfied": satisfied(state, task)}
    return out | ({"reason": ev["reason"]} if ev["reason"] else {})


def rule_task(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if any(k in data for k in ("deliverable", "acceptance", "checks")):
        if "at" in data:
            return "--at cannot be combined with deliverable, acceptance, or checks"
        try:
            normalize_contract(data)
        except ValueError as err:
            return str(err)
    needs = data.get("needs") if isinstance(data.get("needs"), Mapping) else {}
    if (ver := needs.get("verifies")) is not None:
        if data.get("role", "builder") != JOB:
            return "verifies is only valid on job tasks"
        try:
            tid, cid = parse_verifies(ver)
        except ValueError as err:
            return str(err)
        if not isinstance(target := subjects.get(tid), Task):
            return f"{tid} is not a task"
        if not target.open:
            return f"{tid} is already closed"
        if (ask := subjects.get(subject)) is not None and getattr(ask, "lane", None) not in (None, target.lane):
            return f"{tid} is outside this ask's lane"
        if (spec := check_spec(target, cid)) is None:
            return f"{tid} has no required check {cid!r}"
        if spec["kind"] != "job":
            return f"{tid}:{cid} has kind {spec['kind']!r}, expected 'job'"
    return None


def rule_evidence(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(task := subjects.get(subject), Task):
        return f"{subject} is not a task"
    if not task.open:
        return f"{subject} is already closed"
    if not isinstance(cid := data.get("check"), str) or (spec := check_spec(task, cid)) is None:
        return f"{subject} has no required check {cid!r} (defined: {', '.join(c['id'] for c in task.checks) or 'none'})"
    match spec["kind"]:
        case "evidence":
            if not isinstance(data.get("summary"), str) or not data["summary"].strip():
                return f"evidence check {cid!r} requires a non-empty summary"
            if "ok" in data and not isinstance(data["ok"], bool):
                return "ok must be a boolean"
            if "refs" in data and not (
                isinstance(rs := data["refs"], list | tuple) and all(isinstance(r, str) and r.strip() for r in rs)
            ):
                return "refs must be a list of non-empty strings"
        case "job":
            if not isinstance(jid := data.get("subject"), str) or not jid:
                return f"job check {cid!r} requires --subject TASK"
            if not isinstance(job := subjects.get(jid), Task) or job.role != JOB:
                return f"{jid} is not a job task"
            if job.lane != task.lane:
                return f"{jid} is outside {subject}'s lane"
            if creates_cycle(subjects, task.id, jid):
                return f"linking {jid} to {subject}:{cid} would create a verification cycle"
        case "doc":
            has_doc, has_sub = "doc" in data, isinstance(data.get("subject"), str) and bool(data["subject"])
            if not has_doc and not has_sub:
                return f"doc check {cid!r} requires --doc JSON or --subject ID"
            if has_doc and not isinstance(data["doc"], Mapping):
                return "doc must be a JSON object"
            if has_sub and (sub := subjects.get(data["subject"])) is not None:
                if getattr(sub, "lane", task.lane) not in (None, task.lane):
                    return f"{data['subject']} is outside {subject}'s lane"
        case "record":
            if not isinstance(data.get("subject"), str) or not data["subject"].strip():
                return f"record check {cid!r} requires --subject RECORD_ID"
    return None


RULES["task"], RULES["task.evidence"] = rule_task, rule_evidence


def resolve_task(state: State, event: Event, task: Task) -> Result:
    ev = evaluate(state, task)
    if ev["status"] == "pending":
        return state.put(replace(task, wait=until(*ev["pending_jobs"]))), []
    final = "ok" if ev["status"] == "passed" else UNVERIFIED
    state = state.put(replace(task, wait=None, outcome=final, why=None if final == "ok" else ev["reason"]))
    batch = task.needs.get("batch") and final == "ok"
    rest = batch and any(t.ask == task.ask for t in state.live(Task))
    if (caller := state.subjects.get(task.needs.get("follow"))) and caller.open:
        return state, []
    return settle(deliver(state, task.lane, event, task.ask, wake=not rest), task.lane, event)


def settle_waiters(state: State, event: Event, finished_id: str) -> Result:
    effects: list[Effect] = []
    waiters = sorted(
        (t for t in state.live(Task) if t.wait and finished_id in t.wait.until and waiting_on_checks(state, t)),
        key=lambda t: seq(t.id),
    )
    for parent in waiters:
        state, more = resolve_task(state, event, parent)
        effects += more
    return state, effects


def link_verifies(state: State, event: Event, job_id: str, needs: Mapping[str, Any]) -> State:
    if (ver := needs.get("verifies")) is None:
        return state
    tid, cid = parse_verifies(ver)
    if isinstance(target := state.subjects.get(tid), Task) and target.open and check_spec(target, cid):
        entry = {"subject": job_id, "at": event.at} | ({"run": event.data["run"]} if event.data.get("run") else {})
        updated = replace(target, evidence={**target.evidence, cid: entry})
        if waiting_on_checks(state, target) and (jobs := evaluate(state.put(updated), updated)["pending_jobs"]):
            updated = replace(updated, wait=until(*jobs))
        return state.put(updated)
    return state


@on("task.evidence")
def evidence_recorded(state: State, event: Event) -> Result:
    task, data = state[event.subject], event.data
    entry = {"at": event.at} | {
        k: data[k] for k in ("ok", "summary", "refs", "doc", "subject", "run") if data.get(k) is not None
    }
    updated = replace(task, evidence={**task.evidence, data["check"]: entry})
    state = state.put(updated)
    return resolve_task(state, event, updated) if waiting_on_checks(state, updated) else (state, [])
