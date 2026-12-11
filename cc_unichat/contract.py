from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import Any

from . import doc
from .hosts import JOB, seq
from .model import Decision, Effect, Event, Post, Record, State, Subject, Task, until
from .reduce import RULES, Result, complete_task, on

CHECK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
CHECK_KINDS, DOC_KINDS, UNVERIFIED = (
    frozenset({"evidence", "job", "doc", "record"}),
    frozenset({"say", "decide", "page"}),
    "unverified",
)
BASE = frozenset({"id", "kind", "summary"})
CHECK_KEYS = {
    "evidence": BASE,
    "job": BASE,
    "doc": BASE | {"doc_kind", "blocks"},
    "record": BASE | {"record_kind", "merged"},
}


def _fail(ok: bool, msg: str) -> None:
    if not ok:
        raise ValueError(msg)


def _str(v: Any, label: str) -> str:
    _fail(isinstance(v, str) and bool(v.strip()), f"{label} must be a non-empty string")
    return v.strip()


def normalize_check(raw: Any, i: int) -> dict[str, Any]:
    _fail(isinstance(raw, Mapping), f"checks[{i}] must be a JSON object")
    cid = _str(raw.get("id"), f"checks[{i}].id")
    _fail(bool(CHECK_ID.fullmatch(cid)), f"checks[{i}].id {cid!r} must match {CHECK_ID.pattern}")
    kind = raw.get("kind")
    _fail(kind in CHECK_KINDS, f"checks[{i}].kind must be one of {', '.join(sorted(CHECK_KINDS))}")
    extra = sorted(set(raw) - CHECK_KEYS[kind])
    _fail(not extra, f"checks[{i}] has unexpected field {extra[0]!r} for kind {kind!r}" if extra else "")
    out: dict[str, Any] = {"id": cid, "kind": kind}
    if "summary" in raw:
        out["summary"] = _str(raw["summary"], f"checks[{i}].summary")
    if kind == "doc":
        dk = raw.get("doc_kind", "say")
        _fail(dk in DOC_KINDS, f"checks[{i}].doc_kind must be one of {', '.join(sorted(DOC_KINDS))}")
        out["doc_kind"] = dk
        if "blocks" in raw:
            bs = raw["blocks"]
            _fail(
                isinstance(bs, list | tuple) and bool(bs), f"checks[{i}].blocks must be a non-empty list of block kinds"
            )
            out["blocks"] = [_str(b, f"checks[{i}].blocks[{j}]") for j, b in enumerate(bs)]
    elif kind == "record":
        if "record_kind" in raw:
            out["record_kind"] = _str(raw["record_kind"], f"checks[{i}].record_kind")
        if "merged" in raw:
            _fail(isinstance(raw["merged"], bool), f"checks[{i}].merged must be a boolean")
            out["merged"] = raw["merged"]
    return out


def normalize_contract(data: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if (deliv := data.get("deliverable")) not in (None, ""):
        out["deliverable"] = _str(deliv, "deliverable")
    if (acc := data.get("acceptance")) is not None:
        _fail(isinstance(acc, list | tuple), "acceptance must be a list of non-empty strings")
        out["acceptance"] = tuple(_str(x, f"acceptance[{i}]") for i, x in enumerate(acc))
    if (raw := data.get("checks")) is not None:
        _fail(isinstance(raw, list | tuple), "checks must be a list of check objects")
        checks = tuple(normalize_check(c, i) for i, c in enumerate(raw))
        ids = [c["id"] for c in checks]
        dup = next((c for i, c in enumerate(ids) if c in ids[:i]), None)
        _fail(dup is None, f"duplicate required check id {dup!r}")
        out["checks"] = checks
    return out


def parse_verifies(raw: Any) -> tuple[str, str]:
    if isinstance(raw, Mapping):
        tid, cid = raw.get("task"), raw.get("check")
    elif isinstance(raw, str) and ":" in raw:
        tid, _, cid = raw.partition(":")
    else:
        raise ValueError("verifies must be TASK:CHECK or {task, check}")
    tid, cid = _str(tid, "verifies.task"), _str(cid, "verifies.check")
    _fail(bool(CHECK_ID.fullmatch(cid)), f"invalid check id {cid!r}")
    return tid, cid


def check_spec(task: Task, check_id: str) -> Mapping[str, Any] | None:
    return next((c for c in task.checks if c["id"] == check_id), None)


def has_contract(task: Task) -> bool:
    return bool(task.deliverable or task.acceptance or task.checks)


def waiting_on_checks(state: State, task: Task) -> bool:
    ids = task.wait.until if task.open and task.checks and task.wait else frozenset()
    return bool(ids) and all(isinstance(s := state.subjects.get(i), Task) and s.role == JOB for i in ids)


def _cycle(subjects: Mapping[str, Subject], task_id: str, job_id: str) -> bool:
    seen, stack = {task_id}, [job_id]
    while stack:
        if (cur := stack.pop()) in seen:
            return True
        seen.add(cur)
        if isinstance(t := subjects.get(cur), Task):
            stack.extend(str(e["subject"]) for e in t.evidence.values() if isinstance(e.get("subject"), str))
    return False


def _validate_doc(raw: Any, spec: Mapping[str, Any]) -> str | None:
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


def _verdict(base: Mapping[str, Any], err: str | None, **extra: Any) -> dict[str, Any]:
    return dict(base) | extra | ({"status": "passed"} if err is None else {"status": "failed", "reason": err})


def check_result(state: State, task: Task, spec: Mapping[str, Any]) -> dict[str, Any]:
    cid, kind = spec["id"], spec["kind"]
    base: dict[str, Any] = {"id": cid, "kind": kind} | ({"summary": spec["summary"]} if "summary" in spec else {})
    if (ev := task.evidence.get(cid)) is None:
        return base | {"status": "missing", "reason": "no evidence submitted"}
    sid, sub = (s := str(ev.get("subject") or "")), state.subjects.get(s)
    if kind == "evidence":
        note, refs = (
            str(ev.get("summary") or "").strip(),
            [r for r in ev.get("refs", ()) if isinstance(r, str) and r.strip()],
        )
        err = None if ev.get("ok", True) is True and note else note or "reported failed"
        return _verdict(base, err, **({"evidence": note} if note else {}) | ({"refs": refs} if refs else {}))
    if kind == "job":
        if not isinstance(sub, Task) or sub.role != JOB:
            return _verdict(base, f"{sid or 'missing'} is not a job task", subject=sid)
        if sub.open:
            return base | {"status": "pending", "subject": sid, "reason": f"job {sid} running"}
        why = (
            None
            if sub.outcome == "ok"
            else f"job {sid} {sub.outcome or 'failed'}" + (f" ({sub.why})" if sub.why else "")
        )
        return _verdict(base, why, subject=sid)
    if kind == "doc":
        if "doc" in ev:
            return _verdict(base, _validate_doc(ev["doc"], spec))
        err = (
            f"post {sid} was retracted or returned"
            if isinstance(sub, Post) and (sub.gone or sub.returned)
            else f"decision {sid} is closed"
            if isinstance(sub, Decision) and sub.closed is not None
            else _validate_doc(sub.doc, spec)
            if isinstance(sub, Post | Decision) or (sub is not None and type(sub).__name__ == "Page")
            else f"{sid or 'missing'} is not a doc subject"
        )
        return _verdict(base, err, subject=sid)
    err = (
        f"record {sid or 'missing'} not found"
        if not isinstance(sub, Record)
        else f"record {sid} is {sub.kind}, expected {spec['record_kind']}"
        if spec.get("record_kind") and sub.kind != spec["record_kind"]
        else f"record {sid} is not merged yet"
        if spec.get("merged") and not sub.commit
        else None
    )
    return _verdict(base, err, subject=sid)


def evaluate(state: State, task: Task) -> dict[str, Any]:
    rows = [check_result(state, task, spec) for spec in task.checks]
    b = {st: [r["id"] for r in rows if r["status"] == st] for st in ("passed", "pending", "failed", "missing")}
    jobs = list(dict.fromkeys(r["subject"] for r in rows if r["status"] == "pending" and "subject" in r))
    fails = [f"{r['id']} ({r.get('reason', 'failed')})" for r in rows if r["status"] == "failed"]
    parts = [
        *(["missing required checks: " + ", ".join(b["missing"])] if b["missing"] else ()),
        *(["failed required checks: " + "; ".join(fails)] if fails else ()),
    ]
    st = "none" if not rows else "failed" if parts else "pending" if b["pending"] else "passed"
    return b | {"status": st, "pending_jobs": jobs, "checks": rows, "reason": "; ".join(parts) or None}


def satisfied(state: State, task: Task | str) -> bool:
    t = state.subjects.get(task) if isinstance(task, str) else task
    return (
        isinstance(t, Task)
        and not t.open
        and t.outcome == "ok"
        and (not t.checks or evaluate(state, t)["status"] == "passed")
    )


def unsatisfied(state: State, deps: Iterable[str]) -> list[str]:
    return [dep for dep in deps if not satisfied(state, dep)]


def summary(state: State, task: Task) -> dict[str, Any] | None:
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
        return None if spec["kind"] == "job" else f"{tid}:{cid} has kind {spec['kind']!r}, expected 'job'"
    return None


def rule_evidence(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(task := subjects.get(subject), Task):
        return f"{subject} is not a task"
    if not task.open:
        return f"{subject} is already closed"
    if not isinstance(cid := data.get("check"), str) or (spec := check_spec(task, cid)) is None:
        return f"{subject} has no required check {cid!r} (defined: {', '.join(c['id'] for c in task.checks) or 'none'})"
    k = spec["kind"]
    if k == "evidence":
        if not isinstance(data.get("summary"), str) or not data["summary"].strip():
            return f"evidence check {cid!r} requires a non-empty summary"
        if "ok" in data and not isinstance(data["ok"], bool):
            return "ok must be a boolean"
        rs = data.get("refs")
        if "refs" in data and not (isinstance(rs, list | tuple) and all(isinstance(r, str) and r.strip() for r in rs)):
            return "refs must be a list of non-empty strings"
    elif k == "job":
        jid = data.get("subject")
        if not isinstance(jid, str) or not jid:
            return f"job check {cid!r} requires --subject TASK"
        if not isinstance(job := subjects.get(jid), Task) or job.role != JOB:
            return f"{jid} is not a job task"
        if job.lane != task.lane:
            return f"{jid} is outside {subject}'s lane"
        if _cycle(subjects, task.id, jid):
            return f"linking {jid} to {subject}:{cid} would create a verification cycle"
    elif k == "doc":
        has_doc, has_sub = "doc" in data, isinstance(data.get("subject"), str) and bool(data["subject"])
        if not has_doc and not has_sub:
            return f"doc check {cid!r} requires --doc JSON or --subject ID"
        if has_doc and not isinstance(data["doc"], Mapping):
            return "doc must be a JSON object"
        sub = subjects.get(data["subject"]) if has_sub else None
        if sub is not None and getattr(sub, "lane", task.lane) not in (None, task.lane):
            return f"{data['subject']} is outside {subject}'s lane"
    elif not isinstance(data.get("subject"), str) or not data["subject"].strip():
        return f"record check {cid!r} requires --subject RECORD_ID"
    return None


RULES["task.evidence"] = rule_evidence


def resolve_task(state: State, event: Event, task: Task) -> Result:
    ev = evaluate(state, task)
    if ev["status"] == "pending":
        return state.put(replace(task, wait=until(*ev["pending_jobs"]))), []
    final = "ok" if ev["status"] == "passed" else UNVERIFIED
    return complete_task(state, event, task, final, why=None if final == "ok" else ev["reason"])


def settle_waiters(state: State, event: Event, finished_id: str) -> Result:
    effects: list[Effect] = []
    waiters = (t for t in state.live(Task) if t.wait and finished_id in t.wait.until and waiting_on_checks(state, t))
    for parent in sorted(waiters, key=lambda t: seq(t.id)):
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
    keep = ("ok", "summary", "refs", "doc", "subject", "run")
    entry = {"at": event.at} | {k: data[k] for k in keep if data.get(k) is not None}
    updated = replace(task, evidence={**task.evidence, data["check"]: entry})
    state = state.put(updated)
    return resolve_task(state, event, updated) if waiting_on_checks(state, updated) else (state, [])
