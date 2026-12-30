from __future__ import annotations

import functools
import hashlib
import json
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from importlib.resources import files
from typing import Any

from jsonschema import Draft202012Validator

from . import hosts, reduce
from .hosts import BOX, JOB, PROFILES, parse_json, seq
from .model import OWNER, Ask, Event, Lane, Run, State, Subject, Task, until

SCHEMA = json.loads(files(__package__).joinpath("drive.schema.json").read_text())
VERDICT_RE = re.compile(r"```(?:json:)?ccu-verdict\s*\n(.*?)\n[ \t]*```", re.S)
TASK_ROLES = frozenset(PROFILES["role"]) - {"owner", "side", "parent", JOB}
KIND_KEYS = frozenset(SCHEMA["$defs"]["kind_fields"]["properties"])
SPEC_KEYS = KIND_KEYS | frozenset(("kind", "after", "needs"))
TASK_IMMUTABLE = ("brief", "role", "repo", "effort", "model", "group", "advances", "pick")
NEEDS_IMMUTABLE = ("max_rework", "block_successors", "teardown", "command", "host", "ref")
DEFAULT_REWORK, DEAD = 2, frozenset(("stopped", "failed", "rejected", "unstarted"))
RUNTIME_NEEDS = ("reworks", "failures", "history", "fence_seq", "yielded_run", "children", "pending")
MUTABLE_NEEDS = ("criteria", "pool_limit", "limits", "spec", "shared_work")
NO_EVENT = Event(0, 0.0, "", "", {})
Chk = Callable[..., bool]


class DriveError(ValueError):
    """Raised when a drive definition or revision fails validation before any state is written."""

    def __init__(self, issues: Sequence[tuple[str, str, str]]) -> None:
        self.issues = tuple(issues)
        super().__init__("drive preflight failed:\n" + "\n".join(f"- [{i}] ({c}): {m}" for i, c, m in self.issues))


@functools.cache
def validator(root: str) -> Draft202012Validator:
    return Draft202012Validator(SCHEMA if root == "start" else SCHEMA | {"$ref": f"#/$defs/{root}"})


def schema_issue(raw: Any, err: Any, fallback: str) -> tuple[str, str, str]:
    path = list(err.absolute_path)
    msg = (
        f"reserved needs key {err.instance!r}"
        if err.validator == "not" and path and path[-1] == "needs"
        else "verify must be true or reviewer role string"
        if err.validator == "anyOf" and path and path[-1] == "verify"
        else err.message
    )
    if not path:
        return fallback, "schema", msg
    head, tail = str(path[0]), path[1:]
    if head == "items" and tail and isinstance(idx := tail[0], int):
        item = raw["items"][idx]
        iid = item.get("id") if isinstance(item, Mapping) else None
        ok_id = isinstance(iid, str) and bool(iid.strip()) and tail[1:] != ["id"]
        loc, sub = (iid.strip(), tail[1:]) if ok_id else (f"items[{idx}]", tail[1:])
    elif head in ("kinds", "limits") and tail:
        loc, sub = f"{head}.{tail[0]}", tail[1:]
    else:
        loc, sub = head, tail
    if sub and not (len(sub) == 1 and sub[0] in ("verify", "needs") and msg != err.message):
        prefix = "".join(f"[{p}]" if isinstance(p, int) else f".{p}" for p in sub).lstrip(".")
        msg = f"{prefix}: {msg}"
    return loc, "schema", msg


def validate_schema(raw: Any, root: str, fallback: str) -> None:
    if errs := sorted(validator(root).iter_errors(raw), key=lambda e: tuple(map(str, e.absolute_path))):
        raise DriveError([schema_issue(raw, err, fallback) for err in errs])


def walk(v: Any) -> Any:
    if isinstance(v, Mapping):
        return {str(k): walk(x) for k, x in sorted(v.items(), key=lambda kv: str(kv[0]))}
    return [walk(x) for x in v] if isinstance(v, list | tuple) else v


def digest(v: Any) -> str:
    return hashlib.sha256(json.dumps(walk(v), sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]


def checker() -> tuple[list[tuple[str, str, str]], Chk]:
    out: list[tuple[str, str, str]] = []
    return out, lambda ok, i, m, c="schema": bool(ok) or bool(out.append((i, c, m)))


def work_kids(work: Task) -> tuple[str, ...]:
    return tuple(work.needs.get("children") or ())


def work_gate(work: Task) -> str:
    kids = work_kids(work)
    return kids[-1] if kids else work.id


def yield_deps(subjects: Mapping[str, Subject], id: str) -> tuple[str, ...]:
    after = t.after if isinstance(t := subjects.get(id), Task) else ()
    return tuple(d for d in after if isinstance(s := subjects.get(d), Task) and s.needs.get("for") == id)


def ask_works(subjects: Mapping[str, Subject], ask_id: str) -> list[Task]:
    ws = [t for t in subjects.values() if isinstance(t, Task) and t.ask == ask_id and t.needs.get("node") == "work"]
    return sorted(ws, key=lambda t: (t.needs.get("order", 0), seq(t.id), t.id))


def substantive(v: str) -> bool:
    return sum(any(c.isalnum() for c in w) for w in v.split()) >= 2


def verdict_marked(body: str | None) -> bool:
    return bool(body and ("ccu-verdict" in body or ((s := body.strip()).startswith("{") and '"verdict"' in s)))


def evaluate_verdict(review_task: Task | None, body: str | None) -> tuple[bool, str, list[dict[str, Any]]]:
    """Validate reviewer pass/fail verdict with reasons; never treat plain, malformed, or thin output as passing."""

    def bad(status: str, detail: str) -> tuple[bool, str, list[dict[str, Any]]]:
        return False, detail[:500], [{"id": "review", "kind": "review", "status": status, "detail": detail}]

    if len(blocks := VERDICT_RE.findall(body or "")) > 1:
        return bad("missing_evidence", "ambiguous review output: multiple verdict blocks")
    v = parse_json(blocks[0] if blocks else (body or ""))
    crit = ", ".join(c["id"] for c in (review_task.needs.get("criteria") or () if review_task else ())) or "review"
    if "verdict" not in v:
        excerpt = " ".join((body or "").split())[:200]
        base = f"missing verdict for {crit}"
        return bad("missing_evidence", f"{base}: {excerpt}" if excerpt else f"{base} (empty review output)")
    if type(v.get("verdict")) is not str or v["verdict"] not in ("pass", "fail"):
        return bad("missing_evidence", f"invalid verdict {v.get('verdict')!r}")
    raw = v.get("failed") if v["verdict"] == "fail" and "failed" in v else v.get("reasons")
    reasons = [s for r in raw if isinstance(r, str) and (s := r.strip())] if isinstance(raw, list) else []
    if v["verdict"] == "fail":
        if not reasons:
            return bad("missing_evidence", "review failed without reasons")
        fails = [{"id": "review", "kind": "review", "status": "failed", "detail": r} for r in reasons]
        return False, "; ".join(reasons)[:500], fails
    if "failed" in v and v["failed"] != []:
        return bad("missing_evidence", f"pass verdict with failed reasons: {v['failed']!r}")
    if not isinstance(raw, list) or not raw or len(reasons) != len(raw) or not all(substantive(r) for r in reasons):
        detail = f"thin or missing reasons for {crit}: {raw!r}" if raw is not None else f"missing reasons for {crit}"
        return bad("missing_evidence", detail)
    return True, "; ".join(reasons)[:500], []


def parse_items(raw_items: Sequence[Mapping[str, Any]], chk: Chk) -> dict[str, Mapping[str, Any]]:
    out: dict[str, Mapping[str, Any]] = {}
    for e in raw_items:
        if chk((iid := e["id"]) not in out, iid, f"duplicate item id {iid!r}"):
            out[iid] = e
    return out


def validate_fields(
    eff: Mapping[str, Any], loc: str, chk: Chk, *, local: bool = True, partial: bool = False
) -> dict[str, Any]:
    def report(errs: Sequence[str], prefix: str = "") -> None:
        for err in errs:
            chk(False, loc, f"{prefix}{err}", "permission" if "box jobs" in err else "schema")

    role, repo, ref = eff.get("worker"), eff.get("repo"), eff.get("ref")
    if role is None and not partial:
        chk(False, loc, "missing worker role")
    elif role is not None or any(eff.get(k) is not None for k in ("repo", "effort", "model", "command", "host", "ref")):
        r_eff = role or (JOB if any(eff.get(k) is not None for k in ("command", "host", "ref")) else "builder")
        opts = dict(eff) | ({"command": "ok"} if partial and r_eff == JOB and eff.get("command") is None else {})
        opts |= {"repo": "a/b"} if partial and r_eff == "implement" and repo is None else {}
        report(hosts.valid_work(r_eff, opts, local=local, roles=TASK_ROLES))

    crit = [
        {"id": f"c{i}", "text": e["text"].strip()} | ({"check": e["check"].strip()} if "check" in e else {})
        for i, e in enumerate(eff.get("criteria") or (), 1)
    ]
    jobs, seen = [], set()
    for e in eff.get("checks") or ():
        cid, ccmd, chk_h = e["id"], e["command"].strip(), e.get("host")
        ok_id = chk(cid not in seen, loc, f"duplicate check id {cid!r}")
        jerrs = hosts.valid_work(JOB, dict(command=ccmd, host=chk_h, repo=repo, ref=ref), local=local)
        report(jerrs, f"check {cid}: ")
        if ok_id and not jerrs:
            seen.add(cid)
            row = dict(id=cid, command=ccmd, host=chk_h or BOX, repo=repo, ref=ref)
            jobs.append(row | {"fp": digest(row)})
    for ck in (c["check"] for c in crit if "check" in c):
        chk(ck in seen, loc, f"unknown check {ck!r} in criteria", "unverified_criteria")
    unchecked = [{"id": c["id"], "text": c["text"]} for c in crit if "check" not in c]
    verify = eff.get("verify")
    want_rev, rrole = (
        (True, verify.strip()) if isinstance(verify, str) else (verify is True or bool(unchecked), "review")
    )
    review = None
    if want_rev and chk(rrole in TASK_ROLES, loc, f"invalid reviewer {rrole!r}"):
        if rrole == "implement" and not partial:
            report(hosts.valid_work(rrole, {"repo": repo}, local=local, roles=TASK_ROLES), "verify: ")
        extra = {k: v for k, v in (("repo", repo), ("ref", ref)) if v}
        fp_ex = extra | ({"work": w} if (w := eff.get("work")) else {})
        fp = digest(dict(role=rrole, criteria=unchecked, checks=[j["fp"] for j in jobs]) | fp_ex)
        review = dict(role=rrole, criteria=unchecked, fp=fp) | extra
    mr = DEFAULT_REWORK if (v := eff.get("max_rework")) is None else int(v)
    bs = True if (v := eff.get("block_successors")) is None else v
    return dict(role=role, crit=crit, checks=jobs, review=review, mr=mr, bs=bs)


def merge_kinds(
    base: Mapping[str, Mapping[str, Any]], raw_kinds: Mapping[str, Any], chk: Chk, *, local: bool = True
) -> tuple[dict[str, dict[str, Any]], set[str]]:
    kinds, deleted = {k: dict(v) for k, v in base.items()}, set()
    for name, spec in raw_kinds.items():
        loc = f"kinds.{name}"
        if spec is None:
            if chk(name in kinds, loc, f"unknown kind {name!r}"):
                kinds.pop(name)
                deleted.add(name)
        else:
            merged = {k: v for k, v in (kinds.get(name, {}) | spec).items() if v is not None}
            if chk(name in kinds or bool(merged), loc, "kind must have at least one non-null field"):
                validate_fields(merged, loc, chk, local=local, partial=True)
                kinds[name] = merged
    return kinds, deleted


def compile_drive(
    raw: Any,
    *,
    local: bool = True,
    subjects: Mapping[str, Subject] | None = None,
    lane: str | None = None,
    base_seq: int = 0,
    kinds: Mapping[str, Mapping[str, Any]] | None = None,
    existing: Mapping[str, Task] | None = None,
) -> dict[str, Any]:
    """Validate and compile one drive definition into ordinary tasks/jobs or raise DriveError."""
    validate_schema(raw, "start", "drive")
    issues, chk = checker()
    deliverable = raw["deliverable"].strip()
    limits = {k: int(v) for k, v in raw.get("limits", {}).items()}
    kmap = kinds if kinds is not None else merge_kinds({}, raw.get("kinds") or {}, chk, local=local)[0]
    entries, own_prefix = parse_items(raw["items"], chk), f"task-{base_seq}." if base_seq else ""
    subs, ex_map = subjects or {}, existing or {}
    gates = {i: work_gate(w) for i, w in ex_map.items() if w.outcome in DEAD}
    dead_ids = set(gates)

    def is_dropped(ref: str) -> bool:
        t = subs.get(ref if ref.startswith(own_prefix) else f"{own_prefix}{ref}") if own_prefix else None
        return isinstance(t, Task) and (
            bool(t.needs.get("dropped"))
            or (existing is not None and (i := t.needs.get("item")) is not None and i not in existing)
        )

    specs, extra, raw_deps, base_state = [], {}, {}, State(subjects=subs)
    live = active_runs(base_state) if ex_map else None
    for idx, (iid, e) in enumerate(entries.items()):
        deps_i = raw_deps[iid] = []
        for d in dict.fromkeys(x.strip() for x in e.get("after") or ()):
            if d in entries or d in dead_ids:
                deps_i.append(d)
                continue
            why = (
                f"dependency {d!r} was dropped"
                if is_dropped(d)
                else f"use item id, not {d!r}"
                if own_prefix and d.startswith(own_prefix)
                else reduce.valid_deps(subs, lane, [d])
                if d in subs
                else f"unknown dependency {d!r}"
            )
            if chk(why is None, iid, why or "", "unknown_endpoint"):
                deps_i.append(d)
        brief, kname = e["brief"].strip(), e.get("kind")
        kspec = kmap.get(kname) if kname is not None else None
        chk(kname is None or kspec is not None, iid, f"unknown kind {kname!r}")
        eff = dict(kspec or ()) | {k: e[k] for k in e.keys() & KIND_KEYS}
        user_needs = dict(e.get("needs") or {})
        if "eta" in user_needs and not math.isfinite(user_needs["eta"]):
            chk(False, iid, "bad eta")
        kf = validate_fields(eff, iid, chk, local=local)
        role, cjobs, rev = kf["role"], kf["checks"], kf["review"]
        wid, lw = f"task-{base_seq}.{iid}", ex_map.get(iid)
        want_kids = (*(f"{wid}.check.{c['id']}" for c in cjobs), *((f"{wid}.review",) * bool(rev)))
        for nid in (wid, *want_kids):
            if (ex := subs.get(nid)) is not None:
                nk = "review" if nid == f"{wid}.review" else "check"
                own = isinstance(ex, Task) and (ex.needs.get("work"), ex.needs.get("node")) == (wid, nk)
                ok = lw is not None and (ex is lw if nid == wid else own)
                chk(ok, iid, f"generated task id {nid!r} collides with existing subject", "collision")
        spec = {k: walk(e[k]) for k in e if k in SPEC_KEYS and (kname is not None or e[k] is not None)}
        cmd = eff.get("command") if role == JOB else None
        opt = {
            "criteria": kf["crit"] or None,
            "shared_work": eff.get("work"),
            "pool_limit": limits.get("jobs" if role == JOB else "workers"),
            "limits": dict(limits) or None,
            "teardown": eff.get("teardown"),
            "spec": spec or None,
            **({"command": cmd.strip(), "host": eff.get("host") or BOX, "ref": eff.get("ref") or None} if cmd else {}),
        }
        meta = dict(item=iid, node="work", order=idx, reworks=0, max_rework=kf["mr"], block_successors=kf["bs"])
        tf = dict(
            brief=brief,
            needs=user_needs | meta | {k: v for k, v in opt.items() if v is not None},
            role=role or "",
            priority=int(e.get("priority", 0)),
            repo=eff.get("repo"),
            effort=eff.get("effort"),
            model=eff.get("model"),
            group=e.get("group"),
            advances=e.get("advances") or "",
            pick=e.get("pick") or "",
        )
        sp = dict(id=iid, work_id=wid, task=tf, checks=cjobs, review=rev)
        if lw is not None and wid in subs:
            ns, _, _, gates[iid] = sync_nodes(base_state, NO_EVENT, lw, sp, limits, live=live)
            kids = work_kids(ns[wid])
        else:
            kids, gates[iid] = want_kids, want_kids[-1] if want_kids else wid
        prev = wid
        for cid in kids:
            extra[cid], prev = (prev,), cid
        specs.append(sp)

    for sp in specs:
        extra[sp["work_id"]] = tuple(dict.fromkeys(gates.get(d, d) for d in raw_deps[sp["id"]]))

    td_owners: dict[str, list[str]] = {}
    td_of = {i: ex_map[i].needs.get("teardown") for i in dead_ids} | {
        sp["id"]: sp["task"]["needs"].get("teardown") for sp in specs
    }
    for owner_iid, td in td_of.items():
        if not isinstance(td, str) or (
            td in dead_ids and (ex := ex_map.get(owner_iid)) is not None and ex.needs.get("teardown") == td
        ):
            continue
        if td not in entries:
            why = f"teardown {td!r} was dropped" if is_dropped(td) else f"teardown {td!r} undefined"
            chk(False, owner_iid, why, "missing_teardown")
        else:
            td_wid, og = f"task-{base_seq}.{td}", gates[owner_iid]
            extra[td_wid] = tuple(dict.fromkeys([*extra[td_wid], og]))
            td_owners.setdefault(td, []).append(og)

    graph = {k: tuple(dict.fromkeys((*v, *yield_deps(subs, k)))) for k, v in extra.items()}
    for sp in specs:
        sp["deps"] = extra[sp["work_id"]]
        if owners := td_owners.get(sp["id"]):
            sp["task"]["needs"]["always_after"] = [
                d for d in sp["deps"] if any(reduce.has_cycle(subs, og, (d,), extra) for og in owners)
            ]
        if reduce.has_cycle(subs, sp["work_id"], graph[sp["work_id"]], graph):
            chk(False, sp["id"], f"cycle {sp['id']!r}", "cycle")
    if issues:
        raise DriveError(issues)
    gen0 = [sp["id"] for sp in specs if not sp["deps"]]
    return dict(deliverable=deliverable, kinds=kmap, items=specs, first_generation=gen0, limits=limits, gates=gates)


def active_runs(state: State) -> set[str]:
    return {r.about for r in state.live(Run) if r.held is None and r.role != "judge" and not hosts.run_fenced(state, r)}


def sync_nodes(
    state: State,
    event: Event,
    work: Task,
    sp: Mapping[str, Any] | None = None,
    limits: Mapping[str, int] | None = None,
    *,
    fencing: bool = False,
    live: set[str] | None = None,
) -> tuple[State, list[Any], bool, str]:
    if sp is None:
        sp, limits = work.needs["pending"], work.needs.get("limits") or ()
    item, lim, kids, old_g = work.needs["item"], dict(limits or ()), work_kids(work), work_gate(work)
    jlim, wlim = ({"pool_limit": lim[s]} if s in lim else {} for s in ("jobs", "workers"))
    desired: list[tuple[str, str, str, str | None, dict[str, Any]]] = []
    for c in sp.get("checks", ()):
        ex = dict(node="check", check_id=c["id"], command=c["command"], host=c["host"], fp=c["fp"]) | jlim
        ex |= {"ref": c["ref"]} if c.get("ref") else {}
        desired.append((f"{work.id}.check.{c['id']}", JOB, f"Check {item}:{c['id']}: {c['command']}", c["repo"], ex))
    if rev := sp.get("review"):
        crit = [dict(c) for c in rev["criteria"]]
        lines = [f"- {c['id']}: {c['text']}" for c in crit]
        head = f"Review {item} against criteria:\n" + "\n".join(lines) if lines else f"Review {item} result and checks."
        fmt = 'End with one ```json:ccu-verdict block: {"verdict": "pass"|"fail", "reasons": ["<passing evidence>"]}'
        fmt += '; on fail also include "failed": ["<failed evidence>"].'
        rx = dict(node="review", criteria=crit, fp=rev["fp"]) | wlim | ({"ref": r} if (r := rev.get("ref")) else {})
        desired.append((f"{work.id}.review", rev["role"], f"{head}\n\n{fmt}", rev.get("repo"), rx))

    children, steps, dirty, prev = [nid for nid, *_ in desired], [], False, work.id
    for nid, role, brief, repo, ex in desired:
        cur = state.subjects.get(nid)
        ok_cur = isinstance(cur, Task) and (cur.open or cur.outcome != "superseded")
        keep = ok_cur and cur.needs.get("fp") == ex["fp"] and cur.after == (prev,) and not dirty
        dirty |= not keep
        steps.append((keep, nid, role, brief, repo, ex))
        prev = nid
    removed = [dt for i in kids if i not in children and isinstance(dt := state.subjects.get(i), Task)]
    dirty |= any(dt.open or dt.outcome in ("ok", "advised") for dt in removed)

    live = active_runs(state) if live is None else live
    busy = any(nid in live for keep, nid, *_ in steps if not keep) or any(dt.id in live for dt in removed)
    for nid in kids if busy else (nid for keep, nid, *_ in steps if keep):
        if isinstance(cur := state.subjects.get(nid), Task) and cur.open:
            pl = lim.get("jobs" if cur.role == JOB else "workers")
            nn = {k: v for k, v in cur.needs.items() if k != "pool_limit"} | ({"pool_limit": pl} if pl else {})
            if cur.priority != work.priority or nn != cur.needs:
                state = state.put(replace(cur, priority=work.priority, needs=nn))
    if busy:
        wn = {**state[work.id].needs, "pending": {k: v for k in ("checks", "review") if (v := sp.get(k))}}
        state = state.put(replace(state[work.id], needs=wn)) if wn != state[work.id].needs else state
        return state, [], False, old_g

    effects, prev = [], work.id
    base = {"item": item, "order": work.needs.get("order", 0), "work": work.id}
    base_kw = dict(ask=work.ask, lane=work.lane, rank=work.rank, priority=work.priority)
    for keep, nid, role, brief, repo, raw_ex in steps:
        if not keep:
            ex = raw_ex | ({"fence_seq": event.seq} if fencing else {})
            kw = dict(wait=until(prev) if state[prev].open else OWNER, role=role, repo=repo, brief=brief)
            if isinstance(cur := state.subjects.get(nid), Task):
                state, e1 = reduce.fence_task(state, event, cur, after=(prev,))
                effects += e1
                nn = {k: v for k, v in state[nid].needs.items() if k not in ("pool_limit", "ref")} | ex
                nt = replace(state[nid], priority=work.priority, needs=nn, **kw)
            else:
                title = f"Review {item}" if ex["node"] == "review" else None
                nt = Task(id=nid, title=title, after=(prev,), needs=base | ex, **base_kw, **kw)
            state = state.put(nt)
        prev = nid
    for dt in removed:
        if dt.open:
            state, e1 = reduce.fence_task(state, event, dt, close="superseded")
            effects += e1
    wn = {k: v for k, v in state[work.id].needs.items() if k not in ("children", "pending")} | (
        {"children": children} if children else {}
    )
    state = state.put(replace(state[work.id], needs=wn)) if wn != state[work.id].needs else state
    if fencing and prev != old_g:
        for t in [t for t in state.of(Task) if old_g in t.after and t.needs.get("work") != work.id]:
            na = tuple(dict.fromkeys(prev if d == old_g else d for d in t.after))
            al = list(dict.fromkeys(prev if d == old_g else d for d in (t.needs.get("always_after") or ())))
            state = state.put(replace(t, after=na, needs={**t.needs, "always_after": al} if al else t.needs))
    if fencing and (dirty or prev != old_g) and not state[work.id].open and state[prev].open:
        state, more = reduce.fence_dependents(state, event, (prev,), reopen=False)
        effects += more
    return state, effects, dirty, prev


def drive_asks(subjects: Mapping[str, Subject], lane_id: str) -> list[str]:
    ts = (t for t in subjects.values() if isinstance(t, Task) and t.lane == lane_id and t.needs.get("node") == "work")
    return sorted({t.ask for t in ts if t.open or (isinstance(a := subjects.get(t.ask), Ask) and a.open)}, key=seq)


def fail(item: str, code: str, msg: str) -> Any:
    raise DriveError([(item, code, msg)])


def target_lane(subjects: Mapping[str, Subject], subject: str) -> tuple[Lane, Ask | None]:
    t = subjects.get(subject)
    if isinstance(t, Ask):
        if not t.open or not isinstance(ln := subjects.get(t.lane or ""), Lane):
            fail(subject, "permission", f"{subject} {'is already closed' if not t.open else 'has no lane yet'}")
    elif isinstance(t, Lane):
        ln, t = t, None
    else:
        fail(subject, "permission", f"{subject} is not a lane or ask")
    if ln.stopped is not None:
        fail(ln.id, "permission", f"{ln.id} is stopped: {ln.stopped}")
    if ln.paused is not None:
        fail(ln.id, "permission", f"{ln.id} is paused: {ln.paused}")
    return ln, t


def pack_item(sp: Mapping[str, Any]) -> dict[str, Any]:
    return {"id": sp["id"], "work_id": sp["work_id"], "task": sp["task"]} | {
        k: list(v) if k == "deps" else v for k in ("deps", "checks", "review") if (v := sp.get(k))
    }


def next_work(
    cur: Task, sp: Mapping[str, Any], started: bool, subjects: Mapping[str, Subject], *, rewait: bool = False
) -> Task:
    rt = {k: cur.needs[k] for k in RUNTIME_NEEDS if k in cur.needs}
    new_n = dict(sp["task"]["needs"])
    if started:
        kept = {k: v for k, v in cur.needs.items() if k not in MUTABLE_NEEDS}
        kept |= {k: new_n[k] for k in MUTABLE_NEEDS if k in new_n}
        return replace(cur, priority=sp["task"]["priority"], needs=kept | rt)
    after = tuple(dict.fromkeys((*sp.get("deps", ()), *yield_deps(subjects, cur.id))))
    w = (until(*after) if after else OWNER) if rewait else cur.wait
    return replace(cur, wait=w, after=after, **{**sp["task"], "needs": new_n | rt})


def plan_start(
    subjects: Mapping[str, Subject], subject: str, raw: Any, *, local: bool = True, base_seq: int
) -> dict[str, Any]:
    lane, ask = target_lane(subjects, subject)
    if ask is not None and ask_works(subjects, ask.id):
        fail(ask.id, "duplicate", f"{ask.id} already has a drive; use ccu drive revise")
    if ask is None and (active := drive_asks(subjects, lane.id)):
        fail(lane.id, "duplicate", f"{lane.id} already has an active drive ({', '.join(active)}); use ccu drive revise")
    plan = compile_drive(raw, local=local, subjects=subjects, lane=lane.id, base_seq=base_seq)
    opt = {"limits": plan["limits"], "kinds": walk(plan["kinds"])}
    return {
        "lane_id": lane.id,
        "ask_id": ask.id if ask is not None else f"ask-{base_seq}",
        "deliverable": plan["deliverable"],
        "items": [pack_item(sp) for sp in plan["items"]],
    } | {k: v for k, v in opt.items() if v}


def check_summary(state: State, doc: Mapping[str, Any]) -> dict[str, Any]:
    lane, items, limits = state[doc["lane_id"]], doc.get("items", ()), doc.get("limits", {})
    n, w = len(items), sum(1 for sp in items if not sp.get("deps"))
    repos = [sp["task"]["repo"] for sp in items if sp["task"]["role"] != JOB] or [None]
    base = Task(id="", wait=None, ask="", lane=lane.id, brief="", rank=lane.rank)
    cap = max(hosts.pool_cap(state, replace(base, repo=r), "agents") for r in repos)
    eff = min(cap, limits["workers"]) if "workers" in limits else cap
    line = f"ok: {n} item{'s' * (n != 1)}, first-generation width {w}, worker limit {eff}"
    return dict(ok=True, items=n, first_generation=w, worker_limit=eff, text=line)


def plan_revise(subjects: Mapping[str, Subject], subject: str, raw: Any, *, local: bool = True) -> dict[str, Any]:
    lane, ask = target_lane(subjects, subject)
    validate_schema(raw, "revise", "revise")
    if ask is None:
        active = drive_asks(subjects, lane.id)
        if len(active) != 1 or not isinstance(ask := subjects.get(active[0]), Ask):
            why = f"has multiple active drives ({', '.join(active)}); target ask" if active else "has no active drive"
            fail(lane.id, "schema", f"{lane.id} {why}")
    if not (works := ask_works(subjects, ask.id)):
        fail(ask.id, "schema", f"{ask.id} has no drive; use ccu drive start")

    issues, chk = checker()
    new_kinds, deleted_kinds = merge_kinds(ask.kinds, raw.get("kinds") or {}, chk, local=local)

    base_state = State(subjects=subjects)
    runs = [r for r in base_state.of(Run) if r.role != "judge"]
    started_about = {r.about for r in runs if r.held is None or r.started or r.finished}
    held_about = {r.about for r in runs if r.open and r.held}
    running = active_runs(base_state)
    by_dep: dict[str, list[str]] = {}
    for t in base_state.of(Task):
        for d in hosts.deps(t):
            by_dep.setdefault(d, []).append(t.id)

    base_seq, by_item = seq(works[0].id), {w.needs["item"]: w for w in works}
    live = {i: w for i, w in by_item.items() if not w.needs.get("dropped") and w.outcome not in DEAD}
    started = {i for i, w in live.items() if not w.open or bool({w.id, *work_kids(w)} & started_about)}

    drop_ids: list[str] = []
    own_tids = {nid for w in works for nid in (w.id, *work_kids(w))}
    for iid in dict.fromkeys(x.strip() for x in raw.get("drop") or ()):
        if (w := by_item.get(iid)) is None:
            chk(False, iid, f"unknown item {iid!r}", "unknown_endpoint")
        elif w.needs.get("dropped") or w.outcome in DEAD or iid in started:
            why = "dropped" if w.needs.get("dropped") else "closed" if w.outcome in DEAD else "started"
            chk(False, iid, f"cannot drop {why} item {iid!r}", "started")
        else:
            drop_ids.append(iid)
            for nid in (w.id, *work_kids(w)):
                if ext := sorted(tid for tid in by_dep.get(nid, ()) if tid not in own_tids and subjects[tid].open):
                    chk(False, iid, f"cannot drop item {iid!r}: referenced by {', '.join(ext)}", "unknown_endpoint")
    drop_set, patches, added = set(drop_ids), {}, []
    for iid, p in parse_items(raw.get("items") or (), chk).items():
        if not chk(iid not in drop_set, iid, f"item {iid!r} cannot be both dropped and edited"):
            continue
        if (w := by_item.get(iid)) is None:
            added.append(p)
        elif w.needs.get("dropped"):
            chk(False, iid, f"cannot edit dropped item {iid!r}", "started")
        elif w.outcome in DEAD:
            chk(False, iid, f"cannot edit closed item {iid!r} ({w.outcome})", "started")
        else:
            patches[iid] = p

    existing = {i: w for i, w in by_item.items() if not w.needs.get("dropped") and i not in drop_set}
    merged_items: list[dict[str, Any]] = []
    for iid, w in live.items():
        if iid in drop_set:
            continue
        item = (
            {"id": iid, "brief": w.brief, "priority": w.priority}
            | {k: v for k, v in (("group", w.group), ("advances", w.advances), ("pick", w.pick)) if v}
            | dict(w.needs.get("spec") or {})
            | dict(patches.get(iid) or ())
        )
        if (kn := item.get("kind")) in deleted_kinds:
            chk(False, iid, f"cannot remove kind {kn!r} used by item {iid!r}")
        merged_items.append(item)
    merged_items.extend(added)
    if issues:
        raise DriveError(issues)

    cur_lim = next((dict(w.needs["limits"]) for w in live.values() if w.needs.get("limits")), {})
    rl = raw["limits"] if "limits" in raw else cur_lim
    new_lim = {} if rl is None else {k: int(v) for k, v in (cur_lim | rl).items() if v is not None}
    deliv = raw["deliverable"] if "deliverable" in raw else (ask.deliverable or ask.words)
    cand: dict[str, Any] = dict(deliverable=deliv, items=merged_items) | ({"limits": new_lim} if new_lim else {})
    compiled = compile_drive(
        cand, local=local, subjects=subjects, lane=lane.id, base_seq=base_seq, kinds=new_kinds, existing=existing
    )

    gmap = {work_gate(w): compiled["gates"][i] for i, w in existing.items()}
    changed: list[dict[str, Any]] = []
    for sp in compiled["items"]:
        iid, work = sp["id"], existing.get(sp["id"])
        tf, nn = sp["task"], sp["task"]["needs"]
        if (td := nn.get("teardown")) in started and (work is None or work.needs.get("teardown") != td):
            chk(False, iid, f"teardown {td!r} already started", "started")
        if work is None:
            for d in sp["deps"]:
                if isinstance(t := subjects.get(d), Task) and t.outcome in DEAD and d not in nn.get("always_after", ()):
                    chk(False, iid, f"{d} already closed {t.outcome}, so {iid!r} after it would never run", "started")
            changed.append(pack_item(sp))
            continue
        if iid in started:
            bad = ["worker" if k == "role" else k for k in TASK_IMMUTABLE if getattr(work, k) != tf[k]]
            bad += [k for k in NEEDS_IMMUTABLE if work.needs.get(k) != nn.get(k)]
            yd = set(yield_deps(subjects, work.id))
            if {gmap.get(d, d) for d in work.after if d not in yd} != set(sp["deps"]) or {
                gmap.get(d, d) for d in work.needs.get("always_after") or ()
            } != set(nn.get("always_after") or ()):
                bad.append("after")
            if ((work.needs.get("spec") or {}).get("needs") or {}) != ((nn.get("spec") or {}).get("needs") or {}):
                bad.append("needs")
            chk(not bad, iid, f"started item {iid!r} cannot edit {', '.join(sorted(bad))}", "started")
        old_kids, old_g = work_kids(work), work_gate(work)
        updated = next_work(work, sp, iid in started, subjects)
        work_state = base_state if updated == work else base_state.put(updated)
        ns, _, dirty, new_g = sync_nodes(work_state, NO_EVENT, updated, sp, compiled["limits"], live=running)
        if iid in patches and (dead := [ns[n].outcome for n in work_kids(ns[updated.id]) if ns[n].outcome in DEAD]):
            chk(False, iid, f"cannot edit closed item {iid!r} ({dead[0]})", "started")
        if dirty or new_g != old_g:
            desc = hosts.reachable((old_g,), lambda u: by_dep.get(u, ())) - {old_g, *old_kids}
            if hit := sorted(tid for tid in desc if tid in running):
                names = [
                    f"{st.needs['item']} ({tid})"
                    if isinstance(st := subjects.get(tid), Task) and st.needs.get("item")
                    else tid
                    for tid in hit
                ]
                chk(False, iid, f"cannot edit item {iid!r}: affects running successor(s) {', '.join(names)}", "running")
        if (iid not in started and work.id in held_about) or (
            ns is not base_state and ns.subjects != base_state.subjects
        ):
            changed.append(pack_item(sp))
    if issues:
        raise DriveError(issues)

    kd = {
        k: c for k in (raw.get("kinds") or ()) if k in new_kinds and (c := walk(new_kinds[k])) != walk(ask.kinds.get(k))
    }
    opt = {
        "deliverable": compiled["deliverable"] if compiled["deliverable"] != ask.deliverable else "",
        "drop": [by_item[iid].id for iid in drop_ids],
        "started": sorted(sp["id"] for sp in changed if sp["id"] in started),
        "items": changed,
        "limits": compiled["limits"] if changed else {},
        "kinds": kd,
        "deleted": sorted(deleted_kinds),
    }
    return {"lane_id": lane.id, "ask_id": ask.id} | {k: v for k, v in opt.items() if v}


def apply_plans(state: State, event: Event, doc: Mapping[str, Any], *, fencing: bool) -> reduce.Result:
    lane: Lane = state[doc["lane_id"]]
    dps, effects = doc["plans"] if "plans" in doc else (doc,), []
    for dp in dps:
        aid, started, limits = dp["ask_id"], set(dp.get("started", ())), dp.get("limits", {})
        if aid not in state.subjects:
            deliv = dp["deliverable"]
            ask = Ask(id=aid, wait=OWNER, words=deliv, source=aid, lane=lane.id, deliverable=deliv)
            r = state.subjects.get(rid) if (rid := event.data.get("run")) and rid == lane.run else None
            if isinstance(r, Run) and r.open and not r.asks and not any(a.lane == lane.id for a in state.live(Ask)):
                state = state.put(replace(r, asks=frozenset({aid})))
        else:
            ask = replace(state[aid], deliverable=dp["deliverable"]) if "deliverable" in dp else state[aid]
        kd, dd = dp.get("kinds") or doc.get("kinds") or {}, dp.get("deleted") or doc.get("deleted") or ()
        if kd or dd:
            kinds = {k: v for k, v in ask.kinds.items() if k not in dd} | {k: walk(v) for k, v in kd.items()}
            ask = replace(ask, kinds=kinds)
        if event.kind == "drive.started" and not any(a.lane == lane.id and a.mail for a in state.live(Ask)):
            want: dict[str, Any] = {k: v for k, v in reduce.drive_mail(aid).items() if getattr(ask, k) is None}
            if "mail" in want:
                want["mail_anchored"] = True
            ask = replace(ask, **want) if want else ask
        if ask is not state.subjects.get(aid):
            state = state.put(ask)
        for wid in dp.get("drop", ()):
            for nid in (wid, *work_kids(state[wid])):
                if isinstance(t := state.subjects.get(nid), Task) and t.open:
                    state, e1 = reduce.fence_task(
                        state, event, t, close="stopped", why="dropped by revise", needs={"dropped": True}
                    )
                    effects += e1
        for sp in dp.get("items", ()):
            iid, wid, deps = sp["id"], sp["work_id"], tuple(sp.get("deps", ()))
            if (cur := state.subjects.get(wid)) is None:
                w = until(*deps) if deps else OWNER
                kw = dict(id=wid, wait=w, ask=aid, lane=lane.id, rank=lane.rank, after=deps)
                updated = Task(**kw, **{**sp["task"], "needs": dict(sp["task"]["needs"])})
            else:
                if iid not in started and (
                    held := [r.id for r in state.live(Run) if r.about == wid and r.held and r.role != "judge"]
                ):
                    state = state.drop(*held)
                updated = next_work(cur, sp, iid in started, state.subjects, rewait=True)
            state, e1, _, _ = sync_nodes(
                state.put(updated), event, updated, sp, limits, fencing=fencing and cur is not None
            )
            effects += e1

    state, more = reduce.schedule(state, event)
    for dp in dps:
        aid = dp["ask_id"]
        if state[aid].open:
            on_wait = reduce.waiting(state, state[aid]) | ({state[lane.id].run} if state[lane.id].run else set())
            state = state.put(replace(state[aid], wait=until(*on_wait) if on_wait else OWNER))
    return state, [*effects, *more]


@reduce.on("drive.started")
def start_drive(state: State, event: Event) -> reduce.Result:
    doc = event.data.get("plan") or plan_start(state.subjects, event.subject, event.data["drive"], base_seq=event.seq)
    return apply_plans(state, event, doc, fencing=False)


@reduce.on("drive.revised")
def revise_drive(state: State, event: Event) -> reduce.Result:
    doc = event.data.get("plan") or plan_revise(state.subjects, event.subject, event.data["revise"])
    return apply_plans(state, event, doc, fencing=True)


def reply(state: State, ask_id: str) -> dict[str, Any]:
    tasks = {t.needs["item"]: t.id for t in ask_works(state.subjects, ask_id) if t.outcome not in DEAD}
    return {"seq": state.seq, "ask": ask_id, "tasks": tasks}


def unfinished_teardown(state: State, lane_id: str) -> list[str]:
    tds, ok = hosts.teardowns(state, lane_id), ("ok", "advised")
    works = [t for t in state.of(Task) if t.lane == lane_id and t.needs.get("node") == "work"]
    unfinished = [t for t in works if any(state[i].outcome not in ok for i in (t.id, *work_kids(t)))]
    return sorted({t.needs["item"] for t in unfinished if (t.ask, t.needs["item"]) in tds})


def card_ask(a: Subject | None) -> bool:
    return isinstance(a, Ask) and any(c.get("id") == "card" for k in a.kinds.values() for c in k.get("checks") or ())


def decide_data(state: State, subject: str, data: Mapping[str, Any]) -> str | Mapping[str, Any]:
    if "correct" in data or "field" in data:
        return "--correct cannot be combined with --item" if "item" in data else data
    t, item = state.subjects.get(subject), data.get("item")
    asks = (a for a in state.live(Ask) if isinstance(t, Lane) and a.lane == t.id and card_ask(a))
    strict = t if card_ask(t) else min(asks, key=lambda a: seq(a.id), default=None)
    if strict is not None and (not isinstance(t, Ask) or not isinstance(item, str) or not item or "doc" in data):
        return (
            f"{strict.id} defines a card check; use: ccu decide {strict.id} --item ITEM\n"
            f"For unrelated questions: ccu ask {strict.lane or 'LANE'} WORDS then ccu decide NEW_ASK DOC"
        )
    if item is None:
        return data
    work = next((w for w in ask_works(state.subjects, subject) if w.needs.get("item") == item), None)
    if work is None or work.needs.get("dropped") or f"{work.id}.check.card" not in work_kids(work):
        return f"item {item!r} on {subject} is not a card-producing item"
    if "pending" in work.needs or any(state[n].open or state[n].outcome != "ok" for n in (work.id, *work_kids(work))):
        return f"item {item!r} on {subject} has not passed"
    raw = parse_json(wrun.result or "") if (wrun := hosts.latest_run(state, work.id)) and wrun.outcome == "ok" else {}
    if not isinstance(card := raw.get("card", raw), dict) or not card:
        return f"item {item!r} on {subject} has no valid JSON card result"
    return {**data, "doc": card}
