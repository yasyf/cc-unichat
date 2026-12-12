from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any

from . import context, hosts, reduce
from .hosts import BOX, JOB, PROFILES, VALID_REF, VALID_REPO, latest_run, parse_json, seq
from .model import OWNER, Ask, Event, Lane, Run, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
VERDICT_RE = re.compile(r"```json:ccu-verdict\s*\n(.*?)\n```", re.S)
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
FORBIDDEN_REV = frozenset({"owner", "side", "parent", JOB})
TOP_KEYS = frozenset("deliverable items kinds limits".split())
REVISE_KEYS = frozenset("deliverable items kinds drop limits".split())
LIMIT_KEYS = frozenset(("workers", "jobs"))
CRIT_KEYS, CHECK_KEYS = frozenset(("text", "check")), frozenset(("id", "command", "host"))
KIND_KEYS = frozenset(
    "worker repo effort command host ref criteria checks verify max_rework block_successors teardown".split()
)
NON_KIND = frozenset("id brief kind after priority advances pick group needs".split())
ITEM_KEYS = KIND_KEYS | NON_KIND
SPEC_KEYS = KIND_KEYS | frozenset(("kind", "after", "needs"))
STARTED_KIND_KEYS = frozenset(("criteria", "checks", "verify"))
STARTED_EDIT_KEYS = STARTED_KIND_KEYS | frozenset(("id", "priority"))
RESERVED_NEEDS = frozenset(
    "after always_after pool_limit command host ref yield for yielded_run follow fyi done cleanup_for unresolved fp "
    "external_cloud drive item node order reworks max_rework block_successors children criteria check_id work isolated "
    "fence_seq failures history verdict kind spec teardown limits agent_id steer dropped".split()
)
DEFAULT_REWORK, MAX_REWORK, DEAD = 2, 5, frozenset(("stopped", "failed", "rejected"))
ARTIFACT_KEYS = frozenset("path ref uri digest content text data files format media_type".split())
FORBIDDEN_VERIFIER = frozenset(
    "thought_trail reasoning chain_of_thought scratchpad transcript stream earlier_runs progress result session "
    "brief ledger editorial instructions coordinator_notes notes events projection rulings lineage open tasks runs "
    "deliverables advances pick words".split()
)
RUNTIME_NEEDS = ("reworks", "failures", "history", "fence_seq", "yielded_run")
MUTABLE_NEEDS = ("criteria", "pool_limit", "limits", "spec")
Chk = Callable[..., bool]


class DriveError(ValueError):
    """Raised when a drive definition or revision fails validation before any state is written."""

    def __init__(self, issues: Sequence[tuple[str, str, str]]) -> None:
        self.issues = tuple(issues)
        super().__init__("drive preflight failed:\n" + "\n".join(f"- [{i}] ({c}): {m}" for i, c, m in self.issues))


def text(v: Any) -> str | None:
    return v.strip() if isinstance(v, str) and v.strip() else None


def is_name(v: Any) -> bool:
    return isinstance(v, str) and bool(NAME_RE.fullmatch(v))


def walk(v: Any, skip: frozenset[str] = frozenset()) -> Any:
    if isinstance(v, Mapping):
        return {str(k): walk(x, skip) for k, x in sorted(v.items(), key=lambda kv: str(kv[0])) if str(k) not in skip}
    return [walk(x, skip) for x in v] if isinstance(v, list | tuple) else v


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


def ask_works(subjects: Mapping[str, Subject], ask_id: str) -> list[Task]:
    ws = [t for t in subjects.values() if isinstance(t, Task) and t.ask == ask_id and t.needs.get("node") == "work"]
    return sorted(ws, key=lambda t: (t.needs.get("order", 0), seq(t.id), t.id))


def combine_fields(base: Mapping[str, Any], over: Mapping[str, Any]) -> dict[str, Any]:
    return {k: over[k] if k in over else base[k] for k in (base.keys() | over.keys()) - NON_KIND}


def effective_fields(state: State, work: Task) -> dict[str, Any]:
    kname = work.needs.get("kind")
    ask = state.subjects.get(work.ask) if kname else None
    kf = ask.kinds.get(kname, {}) if isinstance(ask, Ask) else {}
    return combine_fields(kf, work.needs.get("spec") or {})


def build_review(
    crit: Sequence[Mapping[str, str]], jobs: Sequence[Mapping[str, Any]], verify: Any
) -> dict[str, Any] | None:
    unchecked = [{"id": c["id"], "text": c["text"]} for c in crit if "check" not in c]
    rrole = "review" if verify in (None, True) else text(verify) or "review"
    if not (bool(unchecked) if verify is None else (verify is True or bool(text(verify)))):
        return None
    fp = digest(dict(role=rrole, criteria=unchecked, checks=[j["fp"] for j in jobs]))
    return dict(role=rrole, criteria=unchecked, fp=fp)


def compile_spec(eff: Mapping[str, Any]) -> dict[str, Any]:
    repo, ref = (v if isinstance(v := eff.get(k), str) else None for k in ("repo", "ref"))
    crit = [
        {"id": f"c{i}", "text": t} | ({"check": ck} if (ck := text(e.get("check"))) else {})
        for i, e in enumerate(eff.get("criteria") or (), 1)
        if isinstance(e, Mapping) and (t := text(e.get("text")))
    ]
    jobs = [
        row | {"fp": digest(row)}
        for e in eff.get("checks") or ()
        if isinstance(e, Mapping) and (cid := text(e.get("id"))) and (ccmd := text(e.get("command")))
        for row in (dict(id=cid, command=ccmd, host=e.get("host") or BOX, repo=repo, ref=ref),)
    ]
    return dict(crit=crit, checks=jobs, review=build_review(crit, jobs, eff.get("verify")))


def work_projection(state: State, work: Task) -> dict[str, Any]:
    ask = state.subjects.get(work.ask)
    goal = context.deliverable_of(ask) if isinstance(ask, Ask) and not ask.deliverable else ""
    chks = [
        {"id": c.needs.get("check_id", c.id), "command": c.needs["command"], "host": c.needs.get("host", BOX)}
        | ({"ref": r} if (r := c.needs.get("ref")) else {})
        for c in reduce.child_nodes(state, work)
        if c.needs.get("node") == "check" and "command" in c.needs
    ]
    pairs = (
        ("deliverable", goal),
        ("criteria", work.needs.get("criteria")),
        ("checks", chks),
        ("teardown", text(work.needs.get("teardown"))),
    )
    return {k: v for k, v in pairs if v}


def verifier_input(state: State, review_task: Task) -> dict[str, Any]:
    """Build isolated reviewer input: artifact, criteria, and check results only."""
    wid = review_task.needs.get("work") or ""
    work, last = state.subjects.get(wid), latest_run(state, wid)
    raw: Any = last.result if last else None
    if isinstance(raw, str) and (parsed := parse_json(raw)):
        raw = parsed
    art = raw
    if isinstance(raw, Mapping):
        kept = {str(k): walk(v, FORBIDDEN_VERIFIER) for k, v in raw.items() if str(k) in ARTIFACT_KEYS}
        art = kept or walk(raw, FORBIDDEN_VERIFIER)
    chks = []
    if isinstance(work, Task):
        for c in reduce.child_nodes(state, work):
            if c.needs.get("node") == "check":
                r = latest_run(state, c.id)
                chks.append(
                    {"id": c.needs.get("check_id", c.id), "outcome": c.outcome, "result": r.result if r else c.why}
                )
    fmt = {"passed": True, "criteria": {"<id>": {"passed": True, "evidence": "<concrete evidence>"}}}
    crit = walk(review_task.needs.get("criteria") or [], FORBIDDEN_VERIFIER)
    return {"artifact": art, "criteria": crit, "verdict_format": fmt} | ({"checks": chks} if chks else {})


def evaluate_verdict(
    review_task: Task, data: Mapping[str, Any], body: str | None
) -> tuple[bool, bool, str, list[dict[str, Any]]]:
    """Validate structured independent reviewer verdict; never treat plain text as passing."""

    def row(cid: str, st: str, d: str) -> dict[str, Any]:
        return {"id": cid, "kind": "review", "status": st, "detail": d}

    v = data.get("verdict") if isinstance(data.get("verdict"), Mapping) else None
    if v is None and body:
        p = parse_json(m.group(1).strip() if (m := VERDICT_RE.search(body)) else body.strip())
        v = p if isinstance(p.get("criteria"), Mapping) or "passed" in p else None
    crit = review_task.needs.get("criteria") or ()
    if not isinstance(v, Mapping):
        msg = f"missing verdict for {', '.join(c['id'] for c in crit) or 'review'}"
        return False, False, msg, [row("review", "missing_evidence", msg)]
    got = v.get("criteria") if isinstance(v.get("criteria"), Mapping) else {}
    fallback = [("review", {"passed": v.get("passed"), "evidence": v.get("summary") or v.get("evidence")})]
    fails = []
    for cid, e in [(c["id"], got.get(c["id"])) for c in crit] or fallback:
        ev = str(e.get("evidence") or "").strip() if isinstance(e, Mapping) else ""
        if not isinstance(e, Mapping) or type(e.get("passed")) is not bool:
            fails.append(row(cid, "missing_evidence", f"missing verdict {cid}"))
        elif len(ev.split()) < 2 and (e["passed"] or crit):
            fails.append(row(cid, "missing_evidence", f"missing evidence {cid}"))
        elif not e["passed"]:
            fails.append(row(cid, "failed", ev or "review rejected"))
    if crit and not fails and v.get("passed") is False:
        fails.append(row("review", "failed", str(v.get("summary") or "rejected")))
    if not fails:
        return True, False, str(v.get("summary") or "review passed"), []
    reworkable = all(f["status"] != "missing_evidence" for f in fails)
    return False, reworkable, "; ".join(f"{f['id']} ({f['status']}): {f['detail']}" for f in fails)[:500], fails


def parse_items(raw_items: Any, chk: Chk, *, allow_empty: bool = False) -> list[tuple[str, Mapping[str, Any]]]:
    if not chk(isinstance(raw_items, list) and (allow_empty or bool(raw_items)), "items", "items must be non-empty"):
        return []
    entries, seen = [], set()
    for i, e in enumerate(raw_items):
        if chk(isinstance(e, Mapping), f"items[{i}]", "item must be object") and chk(
            is_name(iid := text(e.get("id"))), f"items[{i}]", f"invalid id {e.get('id')!r}"
        ):
            if iid and chk(iid not in seen, iid, f"duplicate item id {iid!r}"):
                seen.add(iid)
                entries.append((iid, e))
    return entries


def validate_fields(
    eff: Mapping[str, Any], loc: str, chk: Chk, *, local: bool = True, partial: bool = False
) -> dict[str, Any]:
    def report(errs: Sequence[str], prefix: str = "") -> None:
        for err in errs:
            chk(False, loc, f"{prefix}{err}", "permission" if "box jobs" in err else "schema")

    role, repo, effort, cmd, hk, ref = (eff.get(k) for k in ("worker", "repo", "effort", "command", "host", "ref"))
    if role is not None and not isinstance(role, str):
        chk(False, loc, "worker must be role string")
        role = None
    elif role is None and not partial:
        chk(False, loc, "missing worker role")
    elif role is not None or any(x is not None for x in (repo, effort, cmd, hk, ref)):
        r_eff = role or (JOB if any(x is not None for x in (cmd, hk, ref)) else "builder")
        opts = dict(eff) | ({"command": "ok"} if partial and r_eff == JOB and cmd is None else {})
        opts |= {"repo": "a/b"} if partial and r_eff == "implement" and repo is None else {}
        report(hosts.valid_work(r_eff, opts, local=local, roles=TASK_ROLES))

    mr = DEFAULT_REWORK if (mr_raw := eff.get("max_rework")) is None else mr_raw
    mr = mr if chk(type(mr) is int and 0 <= mr <= MAX_REWORK, loc, f"max_rework 0..{MAX_REWORK}") else DEFAULT_REWORK
    bs = True if (bs_raw := eff.get("block_successors")) is None else bs_raw
    bs = bs if chk(isinstance(bs, bool), loc, "block_successors must be bool") else True
    if (td := eff.get("teardown")) is not None and partial:
        chk(is_name(td), loc, f"teardown must be item id string, not {td!r}")

    r_ok = repo if isinstance(repo, str) and VALID_REPO.fullmatch(repo) else None
    ref_ok = ref if isinstance(ref, str) and VALID_REF.fullmatch(ref) else None
    crit: list[dict[str, str]] = []
    if (rc := eff.get("criteria")) is not None and chk(isinstance(rc, list), loc, "criteria must be list"):
        for i, e in enumerate(rc, 1):
            if chk(isinstance(e, Mapping), loc, f"criteria[{i - 1}] must be {{text, check?}}"):
                chk(not (ex := sorted(set(e) - CRIT_KEYS)), loc, f"criteria[{i - 1}] unknown: {', '.join(ex)}")
                t, ck = text(e.get("text")), text(e["check"]) if "check" in e else None
                chk(bool(t) and ("check" not in e or bool(ck)), loc, f"criteria[{i - 1}] needs text and valid check")
                if t:
                    crit.append({"id": f"c{i}", "text": t} | ({"check": ck} if ck else {}))
    jobs, seen = [], set()
    if (raw := eff.get("checks")) is not None and chk(isinstance(raw, list), loc, "checks must be list"):
        for i, e in enumerate(raw):
            if chk(isinstance(e, Mapping), loc, f"checks[{i}] must be {{id, command, host?}}"):
                chk(not (ex := sorted(set(e) - CHECK_KEYS)), loc, f"checks[{i}] unknown: {', '.join(ex)}")
                cid, ccmd, chk_h = text(e.get("id")), text(e.get("command")), e.get("host")
                ok_id = chk(is_name(cid) and cid not in seen, loc, f"bad or duplicate check id {e.get('id')!r}")
                jerrs = hosts.valid_work(JOB, dict(command=ccmd, host=chk_h, repo=r_ok, ref=ref_ok), local=local)
                report(jerrs, f"check {cid or i}: ")
                if ok_id and not jerrs and cid and ccmd:
                    seen.add(cid)
                    row = dict(id=cid, command=ccmd, host=chk_h or BOX, repo=r_ok, ref=ref_ok)
                    jobs.append(row | {"fp": digest(row)})
    for ck in (c["check"] for c in crit if "check" in c):
        chk(ck in seen, loc, f"unknown check {ck!r} in criteria", "unverified_criteria")
    unchecked = [{"id": c["id"], "text": c["text"]} for c in crit if "check" not in c]
    verify, rrole = eff.get("verify"), "review"
    if verify is None:
        want_rev = bool(unchecked)
    elif verify is True:
        want_rev = True
    elif verify is False:
        want_rev = False
        if unchecked:
            chk(False, loc, "criteria without check require verification", "unverified_criteria")
        else:
            chk(False, loc, "verify must be true or reviewer role string")
    elif rv := text(verify):
        want_rev, rrole = True, rv
    else:
        want_rev = chk(False, loc, "verify must be true or reviewer role string")
    review = None
    if want_rev and chk(rrole in PROFILES["role"] and rrole not in FORBIDDEN_REV, loc, f"invalid reviewer {rrole!r}"):
        review = build_review(crit, jobs, verify)
    return dict(role=role, crit=crit, checks=jobs, review=review, mr=mr, bs=bs)


def merge_kinds(
    base: Mapping[str, Mapping[str, Any]], raw_kinds: Any, chk: Chk, *, local: bool = True, patch: bool = False
) -> tuple[dict[str, dict[str, Any]], set[str]]:
    kinds, deleted = {k: dict(v) for k, v in base.items()}, set()
    if not chk(isinstance(raw_kinds, Mapping) and (not patch or bool(raw_kinds)), "kinds", "kinds must be object"):
        return kinds, deleted
    for name, spec in raw_kinds.items():
        loc = f"kinds.{name}"
        if not chk(is_name(name), loc, f"invalid kind {name!r}"):
            continue
        if patch and spec is None:
            if chk(name in kinds, loc, f"unknown kind {name!r}"):
                kinds.pop(name)
                deleted.add(name)
        elif chk(isinstance(spec, Mapping) and bool(spec), loc, "kind must be non-empty object"):
            chk(not (ex := sorted(set(spec) - KIND_KEYS)), loc, f"unknown field(s): {', '.join(ex)}")
            merged = {k: v for k, v in kinds.get(name, {}).items() if spec.get(k, True) is not None} if patch else {}
            merged |= {k: walk(v) for k, v in spec.items() if k in KIND_KEYS and v is not None}
            if chk((patch and name in kinds) or bool(merged), loc, "kind must have at least one non-null field"):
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
    ctx: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate and compile one drive definition into ordinary tasks/jobs or raise DriveError."""
    if not isinstance(raw, Mapping):
        raise DriveError([("drive", "schema", "drive must be an object with deliverable and items")])
    ctx, (issues, chk) = ctx or {}, checker()
    chk(not (ex := sorted(set(raw) - TOP_KEYS)), "drive", f"unknown field(s): {', '.join(ex)}")
    for req in ("deliverable", "items"):
        chk(req in raw, req, f"missing required field {req!r}")
    deliverable = text(raw.get("deliverable")) or ""
    chk("deliverable" not in raw or bool(deliverable), "deliverable", "deliverable must be non-empty")
    limits: dict[str, int] = {}
    if "limits" in raw and chk(isinstance(rl := raw["limits"], Mapping), "limits", "limits must be an object"):
        chk(not (ex := sorted(set(rl) - LIMIT_KEYS)), "limits", f"unknown limit(s): {', '.join(ex)}")
        for k in sorted(LIMIT_KEYS & set(rl)):
            if chk(type(v := rl[k]) is int and v >= 1, f"limits.{k}", f"limits.{k} must be int >= 1"):
                limits[k] = v

    kmap = {k: dict(v) for k, v in ctx["kinds"].items()} if "kinds" in ctx else {}
    if "kinds" not in ctx and "kinds" in raw:
        kmap = merge_kinds({}, raw["kinds"], chk, local=local)[0]

    dead, dropped, live = ctx.get("dead", {}), ctx.get("dropped", frozenset()), ctx.get("live") or {}
    entries = parse_items(raw.get("items"), chk) if "items" in raw else []
    seen_ids, own_prefix = {i for i, _ in entries}, f"task-{base_seq}." if base_seq else ""
    prereqs, ext_deps = ({i: [] for i, _ in entries} for _ in range(2))
    for iid, e in entries:
        if (af := e.get("after")) is None:
            continue
        if chk(isinstance(af, list) and all(text(d) for d in af), iid, "after must be list of ids"):
            for d in dict.fromkeys(x.strip() for x in af):
                if d in seen_ids:
                    prereqs[iid].append(d)
                elif d in dropped:
                    chk(False, iid, f"dependency {d!r} was dropped", "unknown_endpoint")
                elif d in dead:
                    if (dg := work_gate(dead[d])) not in ext_deps[iid]:
                        ext_deps[iid].append(dg)
                elif own_prefix and d.startswith(own_prefix):
                    chk(False, iid, f"use item id, not {d!r}", "unknown_endpoint")
                elif subjects is not None and d in subjects:
                    why = reduce.valid_deps(subjects, lane, [d])
                    if chk(why is None, iid, why or "", "unknown_endpoint") and d not in ext_deps[iid]:
                        ext_deps[iid].append(d)
                else:
                    chk(False, iid, f"unknown dependency {d!r}", "unknown_endpoint")

    teardowns, specs, gates = [], [], {}
    for idx, (iid, e) in enumerate(entries):
        chk(not (ex := sorted(set(e) - ITEM_KEYS)), iid, f"unknown field(s): {', '.join(ex)}")
        chk(bool(brief := text(e.get("brief")) or ""), iid, "brief must be non-empty")
        kname = e.get("kind")
        kspec = kmap[kname] if isinstance(kname, str) and kname in kmap else None
        if kname is not None and not isinstance(kname, str):
            chk(False, iid, f"kind must be string, not {kname!r}")
        else:
            chk(kname is None or kspec is not None, iid, f"unknown kind {kname!r}")
        eff = combine_fields(kspec or {}, e)
        prio = e.get("priority", 0) if chk(type(e.get("priority", 0)) is int, iid, "priority must be int") else 0
        for pf in ("advances", "pick", "group"):
            chk(e.get(pf) is None or isinstance(e.get(pf), str), iid, f"{pf} must be string")
        user_needs: dict[str, Any] = {}
        if (rn := e.get("needs")) is not None and chk(isinstance(rn, Mapping), iid, "needs must be object"):
            chk(not (bad_n := sorted(set(rn) & RESERVED_NEEDS)), iid, f"reserved needs: {', '.join(bad_n)}")
            if "eta" in rn:
                eta = rn["eta"]
                chk(isinstance(eta, int | float) and not isinstance(eta, bool) and math.isfinite(eta), iid, "bad eta")
            user_needs = {str(k): v for k, v in rn.items() if str(k) not in RESERVED_NEEDS}
        kf = validate_fields(eff, iid, chk, local=local)
        role, cjobs, rev = kf["role"], kf["checks"], kf["review"]
        wid = f"task-{base_seq}.{iid}"
        if subjects is not None and wid in subjects and live.get(iid) is not subjects[wid]:
            chk(False, iid, f"generated task id {wid!r} collides with existing subject", "collision")
        live_w = live.get(iid)
        gid = f"{wid}.review" if rev else (f"{wid}.check.{cjobs[-1]['id']}" if cjobs else wid)
        gates[iid] = work_gate(live_w) if isinstance(live_w, Task) and not live_w.open else gid
        if (td := eff.get("teardown")) is not None:
            teardowns.append((iid, td, gates[iid]))
        spec = {k: walk(e[k]) for k in e if k in SPEC_KEYS and (kname is not None or e[k] is not None)}
        meta = dict(item=iid, node="work", order=idx, reworks=0, max_rework=kf["mr"], block_successors=kf["bs"])
        opt = dict(
            criteria=kf["crit"] or None,
            pool_limit=limits.get("jobs" if role == JOB else "workers"),
            limits=dict(limits) or None,
            teardown=td if isinstance(td, str) else None,
            kind=kname if isinstance(kname, str) else None,
            spec=spec or None,
        )
        needs = user_needs | meta | {k: v for k, v in opt.items() if v is not None}
        if role == JOB and (cmd := text(eff.get("command"))):
            needs |= {"command": cmd, "host": eff.get("host") or BOX} | ({"ref": r} if (r := eff.get("ref")) else {})
        tf = dict(brief=brief, needs=needs, role=role or "", priority=prio)
        tf |= {k: v if isinstance(v := eff.get(k), str) else None for k in ("repo", "effort")}
        tf |= {"group": v if isinstance(v := e.get("group"), str) else None}
        tf |= {k: v if isinstance(v := e.get(k), str) else "" for k in ("advances", "pick")}
        specs.append(dict(id=iid, work_id=wid, task=tf, checks=cjobs, review=rev))

    extra: dict[str, Sequence[str]] = {}
    for sp in specs:
        iid = sp["id"]
        extra[sp["work_id"]] = tuple(dict.fromkeys([*(gates[d] for d in prereqs[iid]), *ext_deps[iid]]))
        prev = sp["work_id"]
        if isinstance(lw := live.get(iid), Task) and not lw.open:
            for cid in work_kids(lw):
                extra[cid], prev = (prev,), cid
        else:
            for c in sp["checks"]:
                cid = f"{sp['work_id']}.check.{c['id']}"
                extra[cid], prev = (prev,), cid
            if sp["review"]:
                extra[f"{sp['work_id']}.review"] = (prev,)

    always_map: dict[str, list[str]] = {i: [] for i, _ in entries}
    for d_iid, dw in dead.items():
        if isinstance(td := dw.needs.get("teardown"), str) and td not in dead:
            teardowns.append((d_iid, td, work_gate(dw)))
    for iid, td, og in teardowns:
        err = (
            f"teardown must be item id, not {td!r}"
            if not is_name(td)
            else f"teardown {td!r} undefined"
            if td not in seen_ids
            else None
        )
        if chk(err is None, iid, err or "", "missing_teardown") and isinstance(td, str):
            ds = [d for d in extra[f"task-{base_seq}.{td}"] if reduce.has_cycle(subjects or {}, og, (d,), extra)]
            always_map[td] = list(dict.fromkeys([*always_map[td], og, *ds]))

    for sp in specs:
        iid, always = sp["id"], tuple(always_map[sp["id"]])
        sp["deps"] = extra[sp["work_id"]] = tuple(dict.fromkeys([*extra[sp["work_id"]], *always]))
        if always:
            sp["task"]["needs"]["always_after"] = list(always)
    for sp in specs:
        if reduce.has_cycle(subjects or {}, sp["work_id"], sp["deps"], extra):
            chk(False, sp["id"], f"cycle {sp['id']!r}", "cycle")
    if issues:
        raise DriveError(issues)
    gen0 = [sp["id"] for sp in specs if not sp["deps"]]
    return dict(deliverable=deliverable, kinds=kmap, items=specs, first_generation=gen0, limits=limits)


def desired_children(
    work_id: str, item: str, sp: Mapping[str, Any], limits: Mapping[str, int]
) -> list[tuple[str, str, str, str | None, dict[str, Any]]]:
    jlim, wlim = ({"pool_limit": limits[s]} if s in limits else {} for s in ("jobs", "workers"))
    desired: list[tuple[str, str, str, str | None, dict[str, Any]]] = []
    for c in sp.get("checks", ()):
        ex = dict(node="check", check_id=c["id"], command=c["command"], host=c["host"], fp=c["fp"]) | jlim
        ex |= {"ref": c["ref"]} if c.get("ref") else {}
        desired.append((f"{work_id}.check.{c['id']}", JOB, f"Check {item}:{c['id']}: {c['command']}", c["repo"], ex))
    if rev := sp.get("review"):
        rx = dict(node="review", criteria=[dict(c) for c in rev["criteria"]], fp=rev["fp"], isolated=True) | wlim
        desired.append((f"{work_id}.review", rev["role"], f"Review {item} against criteria", None, rx))
    return desired


def repoint_gate(state: State, wid: str, old_g: str, new_g: str) -> State:
    for t in [t for t in state.live(Task) if old_g in t.after and t.needs.get("work") != wid]:
        na = tuple(dict.fromkeys(new_g if d == old_g else d for d in t.after))
        al = list(dict.fromkeys(new_g if d == old_g else d for d in (t.needs.get("always_after") or ())))
        state = state.put(replace(t, after=na, needs={**t.needs, "always_after": al} if al else t.needs))
    return state


def sync_nodes(
    state: State,
    event: Event,
    work: Task,
    sp: Mapping[str, Any],
    limits: Mapping[str, int] | None = None,
    *,
    fencing: bool = False,
    force: bool = False,
    old_kids: Sequence[str] | None = None,
) -> tuple[State, list[Any], str]:
    kids, lims = list(work_kids(work) if old_kids is None else old_kids), limits or {}
    jlim, wlim = ({"pool_limit": lims[s]} if s in lims else {} for s in ("jobs", "workers"))

    def keep_open(cur: Task, lim: Mapping[str, int]) -> State:
        nn = {k: v for k, v in cur.needs.items() if k != "pool_limit"} | lim
        if cur.priority != work.priority or nn != cur.needs:
            return state.put(replace(cur, priority=work.priority, needs=nn))
        return state

    if not work.open:
        for nid in kids:
            if isinstance(cur := state.subjects.get(nid), Task) and cur.open:
                state = keep_open(cur, jlim if cur.needs.get("node") == "check" else wlim)
        return state, [], kids[-1] if kids else work.id
    effects, item, prev, dirty, active = [], work.needs["item"], work.id, force, set(kids)
    base = {"item": item, "order": work.needs.get("order", 0), "work": work.id}
    base_kw = dict(ask=work.ask, lane=work.lane, rank=work.rank, priority=work.priority)
    desired = desired_children(work.id, item, sp, lims)
    children = [nid for nid, *_ in desired]
    for nid, role, brief, repo, raw_ex in desired:
        ex = raw_ex | ({"fence_seq": event.seq} if fencing else {})
        cur = state.subjects.get(nid)
        keep = (
            not dirty
            and isinstance(cur, Task)
            and nid in active
            and cur.open
            and cur.needs.get("fp") == raw_ex["fp"]
            and cur.after == (prev,)
        )
        dirty |= not keep
        if keep and isinstance(cur, Task):
            state = keep_open(cur, jlim if role == JOB else wlim)
        elif isinstance(cur, Task):
            state, e1 = reduce.fence_task(state, event, cur, after=(prev,))
            effects += e1
            t = state[nid]
            nn = {k: v for k, v in t.needs.items() if k not in ("pool_limit", "ref", "verdict")} | base | ex
            state = state.put(
                replace(t, wait=until(prev), role=role, repo=repo, brief=brief, priority=work.priority, needs=nn)
            )
        else:
            nt = Task(
                id=nid, wait=until(prev), role=role, repo=repo, brief=brief, after=(prev,), needs=base | ex, **base_kw
            )
            state = state.put(nt)
        prev = nid
    for dt in (t for i in kids if i not in children and isinstance(t := state.subjects.get(i), Task)):
        if dt.open or dt.outcome != "superseded":
            state, e1 = reduce.fence_task(state, event, dt, close="superseded")
            effects += e1
    wn = {k: v for k, v in state[work.id].needs.items() if k != "children"} | (
        {"children": children} if children else {}
    )
    return (state.put(replace(state[work.id], needs=wn)) if wn != state[work.id].needs else state), effects, prev


def sync_ask(state: State, aid: str) -> State:
    if not isinstance(ask := state.subjects.get(aid), Ask) or not ask.open or ask.front is not None:
        return state
    run = state[ask.lane].run if ask.lane and ask.lane in state.subjects else None
    on = reduce.waiting(state, ask) | ({run} if run else set())
    return state.put(replace(ask, wait=until(*on) if on else OWNER))


def sync_work(state: State, event: Event, work: Task) -> reduce.Result:
    sp = compile_spec(effective_fields(state, work))
    crit = sp["crit"] or None
    if work.needs.get("criteria") != crit:
        nn = {k: v for k, v in work.needs.items() if k != "criteria"} | ({"criteria": crit} if crit else {})
        state, work = state.put(wn := replace(work, needs=nn)), wn
    old_g = work_gate(work)
    state, effects, new_g = sync_nodes(state, event, work, sp, work.needs.get("limits"), fencing=True, force=True)
    if new_g != old_g:
        state = repoint_gate(state, work.id, old_g, new_g)
    return sync_ask(state, work.ask), effects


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
    return ln, t


def pack_item(sp: Mapping[str, Any]) -> dict[str, Any]:
    return {"id": sp["id"], "work_id": sp["work_id"], "task": sp["task"]} | {
        k: list(v) if k == "deps" else v for k in ("deps", "checks", "review") if (v := sp.get(k))
    }


def next_work(cur: Task, sp: Mapping[str, Any], started: bool, wait: Any = None) -> Task:
    rt = {k: cur.needs[k] for k in RUNTIME_NEEDS if k in cur.needs}
    new_n = dict(sp["task"]["needs"])
    if started:
        kept = {k: v for k, v in cur.needs.items() if k not in MUTABLE_NEEDS}
        kept |= {k: new_n[k] for k in MUTABLE_NEEDS if k in new_n}
        return replace(cur, priority=sp["task"]["priority"], needs=kept | rt)
    kids = {"children": list(cur.needs["children"])} if wait is None and "children" in cur.needs else {}
    w, after = cur.wait if wait is None else wait, tuple(sp.get("deps", ()))
    return replace(cur, wait=w, after=after, **{**sp["task"], "needs": new_n | rt | kids})


def children_changed(
    subjects: Mapping[str, Subject], work: Task, sp: Mapping[str, Any], limits: Mapping[str, int]
) -> bool:
    kids, prio = work_kids(work), sp["task"]["priority"]
    if not work.open:
        return any(
            isinstance(c := subjects.get(nid), Task)
            and c.open
            and (
                c.priority != prio
                or c.needs.get("pool_limit") != limits.get("jobs" if c.needs.get("node") == "check" else "workers")
            )
            for nid in kids
        )
    desired = desired_children(work.id, work.needs["item"], sp, limits)
    if [nid for nid, *_ in desired] != list(kids):
        return True
    prev = work.id
    for nid, _, _, _, raw_ex in desired:
        cur = subjects.get(nid)
        if not (isinstance(cur, Task) and cur.open and cur.needs.get("fp") == raw_ex["fp"] and cur.after == (prev,)):
            return True
        if cur.priority != prio or cur.needs.get("pool_limit") != raw_ex.get("pool_limit"):
            return True
        prev = nid
    return False


def plan_start(
    subjects: Mapping[str, Subject], subject: str, raw: Any, *, local: bool = True, base_seq: int
) -> dict[str, Any]:
    lane, ask = target_lane(subjects, subject)
    if ask is not None and ask_works(subjects, ask.id):
        fail(ask.id, "duplicate", f"{ask.id} already has a drive; use ccu drive revise")
    if ask is None and (active := drive_asks(subjects, lane.id)):
        fail(lane.id, "duplicate", f"{lane.id} already has an active drive ({', '.join(active)}); use ccu drive revise")
    plan = compile_drive(raw, local=local, subjects=subjects, lane=lane.id, base_seq=base_seq)
    doc: dict[str, Any] = {
        "lane_id": lane.id,
        "ask_id": ask.id if ask is not None else f"ask-{base_seq}",
        "deliverable": plan["deliverable"],
        "items": [pack_item(sp) for sp in plan["items"]],
    }
    return (
        doc
        | ({"kinds": plan["kinds"]} if plan["kinds"] else {})
        | ({"limits": plan["limits"]} if plan["limits"] else {})
    )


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
    if not isinstance(raw, Mapping):
        fail("revise", "schema", "revise spec must be a JSON object")
    issues, chk = checker()
    chk(not (ex := sorted(set(raw) - REVISE_KEYS)), "revise", f"unknown field(s): {', '.join(ex)}")
    chk(any(k in raw for k in REVISE_KEYS), "revise", f"revise needs one of {', '.join(sorted(REVISE_KEYS))}")
    active, target_ask = drive_asks(subjects, lane.id), None
    if ask is not None:
        if chk(bool(ask_works(subjects, ask.id)), ask.id, f"{ask.id} has no drive; use ccu drive start"):
            target_ask = ask
    elif len(active) == 1 and isinstance(found := subjects.get(active[0]), Ask):
        target_ask = found
    else:
        why = f"has multiple active drives ({', '.join(active)}); target ask" if active else "has no active drive"
        chk(False, lane.id, f"{lane.id} {why}")
    old_kinds = {k: dict(v) for k, v in target_ask.kinds.items()} if target_ask is not None else {}
    new_kinds, deleted_kinds = dict(old_kinds), set()
    if "kinds" in raw:
        new_kinds, deleted_kinds = merge_kinds(old_kinds, raw["kinds"], chk, local=local, patch=True)
    if issues or target_ask is None:
        raise DriveError(issues)

    runs = [r for r in subjects.values() if isinstance(r, Run) and r.role != "judge"]
    started_about = {r.about for r in runs if r.held is None or r.started or r.finished}
    held_about = {r.about for r in runs if r.open and r.held}
    works = ask_works(subjects, target_ask.id)
    base_seq = seq(works[0].id)
    dropped_w = {w.needs["item"]: w for w in works if w.needs.get("dropped")}
    dead = {w.needs["item"]: w for w in works if not w.needs.get("dropped") and w.outcome in DEAD}
    live = {w.needs["item"]: w for w in works if not w.needs.get("dropped") and w.outcome not in DEAD}
    started = {i for i, w in live.items() if not w.open or bool({w.id, *work_kids(w)} & started_about)}

    drop_ids: list[str] = []
    if "drop" in raw and chk(
        isinstance(rd := raw["drop"], list) and all(text(x) for x in rd), "drop", "drop must be list"
    ):
        for iid in dict.fromkeys(x.strip() for x in rd):
            if iid in dropped_w or iid in dead or iid in started:
                why = "dropped" if iid in dropped_w else "closed" if iid in dead else "started"
                chk(False, iid, f"cannot drop {why} item {iid!r}", "started")
            elif chk(iid in live, iid, f"unknown item {iid!r}", "unknown_endpoint"):
                drop_ids.append(iid)
    drop_set, patches, added = set(drop_ids), {}, []
    own_tids = {nid for w in works for nid in (w.id, *work_kids(w))}
    for iid in drop_ids:
        nids = {live[iid].id, *work_kids(live[iid])}
        if ext := sorted(
            t.id
            for t in subjects.values()
            if isinstance(t, Task) and t.open and t.id not in own_tids and nids & set(t.after)
        ):
            chk(False, iid, f"cannot drop item {iid!r}: referenced by {', '.join(ext)}", "unknown_endpoint")
    if "items" in raw:
        for iid, p in parse_items(raw["items"], chk, allow_empty=True):
            if not chk(iid not in drop_set, iid, f"item {iid!r} cannot be both dropped and edited"):
                continue
            if iid in dropped_w:
                chk(False, iid, f"cannot edit dropped item {iid!r}", "started")
            elif iid in dead:
                chk(False, iid, f"cannot edit closed item {iid!r} ({dead[iid].outcome})", "started")
            elif iid in live:
                if iid in started:
                    chk(not (ex := sorted(set(p) - ITEM_KEYS)), iid, f"unknown field(s): {', '.join(ex)}")
                    bad = sorted((set(p) & ITEM_KEYS) - STARTED_EDIT_KEYS)
                    chk(not bad, iid, f"started item {iid!r} cannot edit {', '.join(bad)}", "started")
                patches[iid] = p
            else:
                added.append(p)

    merged_items: list[dict[str, Any]] = []
    for iid, w in live.items():
        if iid in drop_set:
            continue
        old_item = {"id": iid, "brief": w.brief, "priority": w.priority} | dict(w.needs.get("spec") or {})
        old_item |= {k: v for k, v in (("group", w.group), ("advances", w.advances), ("pick", w.pick)) if v}
        new_item = dict(old_item)
        for k, v in (patches.get(iid) or {}).items():
            if k == "kind" and v is None:
                new_item.pop("kind", None)
            elif k != "id":
                new_item[k] = [] if k == "after" and v is None else v
        kn = new_item.get("kind")
        if kn is not None and not isinstance(kn, str):
            chk(False, iid, f"kind must be string, not {kn!r}")
        elif isinstance(kn, str) and kn in deleted_kinds:
            chk(False, iid, f"cannot remove kind {kn!r} used by item {iid!r}")
        if iid in started and "kinds" in raw and isinstance(kn, str):
            b0 = walk(combine_fields(old_kinds.get(kn, {}), old_item))
            b1 = walk(combine_fields(new_kinds.get(kn, {}), new_item))
            if bad := sorted(k for k in (KIND_KEYS - STARTED_KIND_KEYS) if b0.get(k) != b1.get(k)):
                chk(False, iid, f"started item {iid!r} cannot edit {', '.join(bad)} via kind {kn!r}", "started")
        merged_items.append(new_item)
    merged_items.extend(dict(p) for p in added)
    if issues:
        raise DriveError(issues)

    cur_lim = next((dict(w.needs["limits"]) for w in works if w.needs.get("limits")), {})
    rl = raw["limits"] if "limits" in raw else cur_lim
    new_lim: Any = {} if rl is None else rl
    if isinstance(rl, Mapping):
        new_lim = {k: v for k, v in (cur_lim | dict(rl)).items() if v is not None}
    deliv = raw["deliverable"] if "deliverable" in raw else (target_ask.deliverable or target_ask.words)
    cand: dict[str, Any] = dict(deliverable=deliv, items=merged_items)
    if new_lim or ("limits" in raw and rl is not None and not isinstance(rl, Mapping)):
        cand["limits"] = new_lim
    all_dropped = [*dropped_w.items(), *((i, live[i]) for i in drop_ids)]
    dropped_refs = frozenset(ref for i, w in all_dropped for ref in (i, w.id, *work_kids(w)))
    kept_live = {i: w for i, w in live.items() if i not in drop_set}
    ctx = dict(kinds=new_kinds, dead=dead, dropped=dropped_refs, live=kept_live)
    compiled = compile_drive(cand, local=local, subjects=subjects, lane=lane.id, base_seq=base_seq, ctx=ctx)

    changed: list[dict[str, Any]] = []
    for sp in compiled["items"]:
        iid = sp["id"]
        td = sp["task"]["needs"].get("teardown")
        old_td = kept_live[iid].needs.get("teardown") if iid in kept_live else None
        if isinstance(td, str) and td in started and td != old_td:
            chk(False, iid, f"started item {td!r} cannot be added as teardown", "started")
        if iid not in kept_live:
            changed.append(pack_item(sp))
            continue
        work = kept_live[iid]
        w_upd = (iid not in started and work.id in held_about) or next_work(work, sp, iid in started) != work
        if w_upd or children_changed(subjects, work, sp, compiled["limits"]):
            changed.append(pack_item(sp))
    if issues:
        raise DriveError(issues)

    opt = {
        "deliverable": compiled["deliverable"] if compiled["deliverable"] != target_ask.deliverable else "",
        "drop": [live[iid].id for iid in drop_ids],
        "started": sorted(sp["id"] for sp in changed if sp["id"] in started),
        "items": changed,
        "limits": compiled["limits"] if changed else {},
    }
    doc: dict[str, Any] = {"lane_id": lane.id, "ask_id": target_ask.id} | {k: v for k, v in opt.items() if v}
    if walk(new_kinds) != walk(old_kinds):
        doc["kinds"] = new_kinds
    return doc


def apply_plan(state: State, event: Event, doc: Mapping[str, Any], *, fencing: bool) -> reduce.Result:
    lane, aid, started, limits = (
        state[doc["lane_id"]],
        doc["ask_id"],
        set(doc.get("started", ())),
        doc.get("limits", {}),
    )
    if aid not in state.subjects:
        deliv = doc["deliverable"]
        ask = Ask(
            id=aid, wait=OWNER, words=deliv, source=aid, lane=lane.id, deliverable=deliv, kinds=doc.get("kinds", {})
        )
        state = state.put(ask)
    elif upd := {k: doc[k] for k in ("deliverable", "kinds") if k in doc}:
        state = state.put(replace(state[aid], **upd))
    effects, gate_changes = [], {}
    for wid in doc.get("drop", ()):
        for nid in (wid, *work_kids(state[wid])):
            if isinstance(t := state.subjects.get(nid), Task) and t.open:
                state, e1 = reduce.fence_task(
                    state, event, t, close="stopped", why="dropped by revise", needs={"dropped": True}
                )
                effects += e1
    for sp in doc.get("items", ()):
        iid, wid, deps = sp["id"], sp["work_id"], tuple(sp.get("deps", ()))
        w = until(*deps) if deps else OWNER
        if (cur := state.subjects.get(wid)) is None:
            kw = dict(id=wid, wait=w, ask=aid, lane=lane.id, rank=lane.rank, after=deps)
            updated, old_g, old_kids = Task(**kw, **{**sp["task"], "needs": dict(sp["task"]["needs"])}), None, None
        else:
            old_g, old_kids = work_gate(cur), work_kids(cur)
            if iid not in started and (
                held := [r.id for r in state.live(Run) if r.about == wid and r.held and r.role != "judge"]
            ):
                state = state.drop(*held)
            updated = next_work(cur, sp, iid in started, w)
        skw = dict(fencing=fencing and cur is not None, old_kids=old_kids)
        state, e1, new_g = sync_nodes(state.put(updated), event, updated, sp, limits, **skw)
        effects += e1
        if old_g is not None and new_g != old_g:
            gate_changes[old_g] = (wid, new_g)

    for old_g, (wid, new_g) in gate_changes.items():
        state = repoint_gate(state, wid, old_g, new_g)
    state, more = reduce.schedule(state, event)
    return sync_ask(state, aid), [*effects, *more]


@reduce.on("drive.started")
def start_drive(state: State, event: Event) -> reduce.Result:
    doc = event.data.get("plan") or plan_start(state.subjects, event.subject, event.data["drive"], base_seq=event.seq)
    return apply_plan(state, event, doc, fencing=False)


@reduce.on("drive.revised")
def revise_drive(state: State, event: Event) -> reduce.Result:
    doc = event.data.get("plan") or plan_revise(state.subjects, event.subject, event.data["revise"])
    return apply_plan(state, event, doc, fencing=True)


def reply(state: State, kind: str, subject: str, data: Mapping[str, Any]) -> dict[str, Any]:
    target = state.subjects[subject]
    lid = target.id if isinstance(target, Lane) else target.lane
    assert lid is not None
    if kind == "drive.started":
        aid = subject if isinstance(target, Ask) else f"ask-{state.seq}"
        return {"seq": state.seq, "ask": aid, "tasks": {t.needs["item"]: t.id for t in ask_works(state.subjects, aid)}}
    aid = target.id if isinstance(target, Ask) else drive_asks(state.subjects, lid)[0]
    tasks = {t.needs["item"]: t.id for t in ask_works(state.subjects, aid) if t.outcome not in DEAD}
    out: dict[str, Any] = {"seq": state.seq, "lane": lid, "ask": aid, "tasks": tasks}
    if isinstance(rk := (data.get("revise") or {}).get("kinds"), Mapping):
        out["kinds"] = [k for k in sorted(rk) if k in state[aid].kinds]
    return out
