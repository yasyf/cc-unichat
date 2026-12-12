from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any

from . import hosts, reduce
from .hosts import BOX, JOB, PROFILES, VALID_REF, VALID_REPO, deps, latest_run, parse_json, seq
from .model import OWNER, Ask, Event, Lane, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
VERDICT_RE = re.compile(r"```json:ccu-verdict\s*\n(.*?)\n```", re.S)
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
FORBIDDEN_REV = frozenset({"owner", "side", "parent", JOB})
TOP_KEYS = frozenset("deliverable items kinds limits".split())
LIMIT_KEYS = frozenset(("workers", "jobs"))
CRIT_KEYS, CHECK_KEYS = frozenset(("text", "check")), frozenset(("id", "command", "host"))
KIND_KEYS = frozenset(
    "worker repo effort command host ref criteria checks verify max_rework block_successors resources teardown".split()
)
ITEM_KEYS = KIND_KEYS | frozenset("id brief kind after priority advances pick group needs".split())
RESERVED_NEEDS = frozenset(
    "after always_after pool_limit command host ref yield for yielded_run follow fyi done cleanup_for unresolved "
    "external_cloud drive item node order round reworks max_rework block_successors gate children checks review "
    "criteria check_id work fp isolated fence_seq failures history advised verdict stale_upstreams kind kind_revision "
    "spec overrides resources teardown produces card doc research verify limits agent_id steer dropped".split()
)
DEFAULT_REWORK, MAX_REWORK = 2, 5
ARTIFACT_KEYS = frozenset("path ref uri digest content text data files format media_type".split())
FORBIDDEN_VERIFIER = frozenset(
    "thought_trail reasoning chain_of_thought scratchpad transcript stream earlier_runs progress result session "
    "brief ledger editorial instructions coordinator_notes notes events projection rulings lineage open tasks runs "
    "deliverables advances pick words".split()
)
Chk = Callable[..., bool]


class DriveError(ValueError):
    """Raised when a drive definition fails validation before any state is written."""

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


def work_gate(work: Task) -> str:
    kids = work.needs.get("children") or ()
    return kids[-1] if kids else work.id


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
    ok_res = (raw_res := eff.get("resources")) is None or (isinstance(raw_res, list) and all(text(r) for r in raw_res))
    chk(ok_res, loc, "resources must be list of non-empty strings")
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
        fp = digest(dict(role=rrole, criteria=unchecked, checks=[j["fp"] for j in jobs]))
        review = dict(role=rrole, criteria=tuple(unchecked), fp=fp)
    res = [r.strip() for r in raw_res] if ok_res and raw_res else []
    return dict(role=role, crit=crit, checks=jobs, review=review, mr=mr, bs=bs, resources=res)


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
            merged |= {k: v for k, v in spec.items() if k in KIND_KEYS and v is not None}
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
) -> dict[str, Any]:
    """Validate and compile one drive definition into ordinary tasks/jobs or raise DriveError."""
    if not isinstance(raw, Mapping):
        raise DriveError([("drive", "schema", "drive must be an object with deliverable and items")])
    issues, chk = checker()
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

    ln = subjects.get(lane) if lane and subjects else None
    base_k = {k: dict(v.get("fields", v)) for k, v in ln.kinds.items()} if isinstance(ln, Lane) else {}
    kmap = merge_kinds(base_k, raw["kinds"], chk, local=local)[0] if "kinds" in raw else base_k

    entries = parse_items(raw.get("items"), chk) if "items" in raw else []
    seen_ids = {i for i, _ in entries}
    prereqs, ext_deps = ({i: [] for i, _ in entries} for _ in range(2))
    for iid, e in entries:
        if (af := e.get("after")) is None:
            continue
        if chk(isinstance(af, list) and all(text(d) for d in af), iid, "after must be list of ids"):
            for d in dict.fromkeys(x.strip() for x in af):
                if d in seen_ids:
                    prereqs[iid].append(d)
                elif subjects is not None and d in subjects:
                    why = reduce.valid_deps(subjects, lane, [d])
                    if chk(why is None, iid, why or "", "unknown_endpoint") and d not in ext_deps[iid]:
                        ext_deps[iid].append(d)
                else:
                    chk(False, iid, f"unknown dependency {d!r}", "unknown_endpoint")

    res_checks, specs, gates = [], [], {}
    for idx, (iid, e) in enumerate(entries):
        chk(not (ex := sorted(set(e) - ITEM_KEYS)), iid, f"unknown field(s): {', '.join(ex)}")
        chk(bool(brief := text(e.get("brief")) or ""), iid, "brief must be non-empty")
        kname = e.get("kind")
        kspec = kmap[kname] if isinstance(kname, str) and kname in kmap else None
        if kname is not None and not isinstance(kname, str):
            chk(False, iid, f"kind must be string, not {kname!r}")
        else:
            chk(kname is None or kspec is not None, iid, f"unknown kind {kname!r}")
        eff = {k: e[k] if k in e else (kspec or {})[k] for k in KIND_KEYS if k in e or k in (kspec or {})}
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
        if kf["resources"] or eff.get("teardown") is not None:
            res_checks.append((iid, eff.get("teardown")))
        wid = f"task-{base_seq}.{iid}"
        cids = [f"{wid}.check.{c['id']}" for c in cjobs]
        gid = gates[iid] = f"{wid}.review" if rev else (cids[-1] if cids else wid)
        meta = dict(item=iid, node="work", order=idx, reworks=0, max_rework=kf["mr"], block_successors=kf["bs"])
        opt = dict(
            criteria=kf["crit"] or None,
            pool_limit=limits.get("jobs" if role == JOB else "workers"),
            limits=dict(limits) or None,
            resources=kf["resources"] or None,
            teardown=td if isinstance(td := eff.get("teardown"), str) else None,
        )
        needs = user_needs | meta | {k: v for k, v in opt.items() if v is not None}
        if role == JOB and (cmd := text(eff.get("command"))):
            needs |= {"command": cmd, "host": eff.get("host") or BOX} | ({"ref": r} if (r := eff.get("ref")) else {})
        if kspec is not None:
            needs |= {"kind": kname} | ({"overrides": ov} if (ov := {k: e[k] for k in KIND_KEYS if k in e}) else {})
        tf = dict(brief=brief, needs=needs, role=role or "", priority=prio)
        tf |= {k: v if isinstance(v := eff.get(k), str) else None for k in ("repo", "effort")}
        tf |= {"group": v if isinstance(v := e.get("group"), str) else None}
        tf |= {k: v if isinstance(v := e.get(k), str) else "" for k in ("advances", "pick")}
        specs.append(dict(id=iid, work_id=wid, gate_id=gid, task=tf, checks=cjobs, review=rev))

    always_map: dict[str, list[str]] = {i: [] for i, _ in entries}
    for iid, td in res_checks:
        err = (
            "requires downstream teardown item id"
            if td is None
            else f"teardown must be item id, not {td!r}"
            if not isinstance(td, str) or not text(td)
            else f"teardown {td!r} undefined"
            if td not in seen_ids
            else None
            if td != iid and reduce.has_cycle({}, iid, prereqs[td], prereqs)
            else f"teardown {td!r} not downstream of {iid!r}"
        )
        if chk(err is None, iid, f"resource safety: {err}", "missing_teardown") and isinstance(td, str):
            ds = [d for d in prereqs[td] if d == iid or reduce.has_cycle({}, iid, prereqs[d], prereqs)]
            always_map[td] = list(dict.fromkeys([*always_map[td], *(gates[dep] for dep in (iid, *ds))]))

    extra: dict[str, Sequence[str]] = {}
    for sp in specs:
        iid, always = sp["id"], tuple(always_map[sp["id"]])
        sp["deps"] = tuple(dict.fromkeys([*(gates[d] for d in prereqs[iid]), *ext_deps[iid], *always]))
        if always:
            sp["task"]["needs"]["always_after"] = list(always)
        extra[sp["work_id"]], prev = sp["deps"], sp["work_id"]
        for c in sp["checks"]:
            cid = f"{sp['work_id']}.check.{c['id']}"
            extra[cid], prev = (prev,), cid
        if sp["review"]:
            extra[f"{sp['work_id']}.review"] = (prev,)
    for sp in specs:
        if reduce.has_cycle(subjects or {}, sp["work_id"], sp["deps"], extra):
            chk(False, sp["id"], f"cycle {sp['id']!r}", "cycle")
    if issues:
        raise DriveError(issues)
    gen0 = [sp["id"] for sp in specs if not sp["deps"]]
    return dict(deliverable=deliverable, kinds=kmap, items=specs, first_generation=gen0, limits=limits)


def sync_nodes(
    state: State,
    event: Event,
    work: Task,
    checks: Sequence[Mapping[str, Any]],
    review: Mapping[str, Any] | None,
    *,
    limits: Mapping[str, int] | None = None,
    fencing: bool = False,
) -> tuple[State, list[Any], bool, str]:
    effects, item, dirty, prev = [], work.needs["item"], False, work.id
    lims = dict(limits) if limits is not None else dict(work.needs.get("limits") or {})
    if limits is None and not lims:
        for t in (work, *reduce.child_nodes(state, work)):
            if (v := t.needs.get("pool_limit")) is not None:
                lims.setdefault("jobs" if t.role == JOB else "workers", int(v))
    base = {"item": item, "order": work.needs.get("order", 0), "work": work.id}
    base_kw = dict(ask=work.ask, lane=work.lane, rank=work.rank, priority=work.priority)
    jlim, wlim = ({"pool_limit": lims[s]} if s in lims else {} for s in ("jobs", "workers"))
    desired = []
    for c in checks:
        ex = dict(node="check", check_id=c["id"], command=c["command"], host=c["host"], fp=c["fp"]) | jlim
        ex |= {"ref": c["ref"]} if c.get("ref") else {}
        desired.append((f"{work.id}.check.{c['id']}", JOB, f"Check {item}:{c['id']}: {c['command']}", c["repo"], ex))
    if review:
        rx = dict(node="review", criteria=[dict(c) for c in review["criteria"]], fp=review["fp"], isolated=True) | wlim
        desired.append((f"{work.id}.review", review["role"], f"Review {item} against criteria", None, rx))
    children = [nid for nid, *_ in desired]
    old_g = work_gate(work)
    for nid, role, brief, repo, raw_ex in desired:
        ex = raw_ex | ({"fence_seq": event.seq} if fencing else {})
        cur = state.subjects.get(nid)
        ok_cur = isinstance(cur, Task) and (cur.open or cur.outcome == "ok")
        keep = ok_cur and cur.needs.get("fp") == ex["fp"] and cur.after == (prev,) and not dirty
        if keep and cur.open:
            nn = {k: v for k, v in cur.needs.items() if k != "pool_limit"}
            nn |= {"pool_limit": ex["pool_limit"]} if "pool_limit" in ex else {}
            if cur.priority != work.priority or nn != cur.needs:
                state = state.put(replace(cur, priority=work.priority, needs=nn))
        elif not keep:
            dirty = True
            if isinstance(cur, Task):
                state, e1 = reduce.fence_task(state, event, cur, after=(prev,))
                effects += e1
                t = state[nid]
                nn = {k: v for k, v in t.needs.items() if k not in ("pool_limit", "ref")} | ex
                state = state.put(replace(t, role=role, repo=repo, brief=brief, priority=work.priority, needs=nn))
            else:
                w = until(prev) if state[prev].open else OWNER
                nt = Task(id=nid, wait=w, role=role, repo=repo, brief=brief, after=(prev,), needs=base | ex, **base_kw)
                state = state.put(nt)
        prev = nid
    for dt in [n for n in reduce.child_nodes(state, work) if n.id not in children]:
        if dt.open:
            state, e1 = reduce.fence_task(state, event, dt, close="superseded")
            effects, dirty = effects + e1, True
        elif dt.outcome == "ok":
            dirty = True
    if not fencing or dirty or prev != old_g:
        wn = {k: v for k, v in state[work.id].needs.items() if k != "children"} | (
            {"children": children} if children else {}
        )
        state = state.put(replace(state[work.id], needs=wn))
        if fencing and prev != old_g:
            for t in [t for t in state.of(Task) if old_g in deps(t) and t.id not in children]:
                al = [prev if d == old_g else d for d in (t.needs.get("always_after") or ())]
                na = tuple(prev if d == old_g else d for d in t.after)
                state = state.put(replace(t, after=na, needs={**t.needs, "always_after": al} if al else t.needs))
    return state, effects, dirty or prev != old_g, prev


def merge_kind(prev: Mapping[str, Any] | None, data: Mapping[str, Any]) -> dict[str, Any]:
    out = {} if prev is None or data.get("replace") else dict(prev.get("fields", {}))
    for k in KIND_KEYS & set(data):
        out.pop(k, None) if data[k] is None else out.__setitem__(k, data[k])
    return out


def put_kind(kinds: dict[str, Mapping[str, Any]], name: str, spec: Mapping[str, Any]) -> int | None:
    clean, prev = walk(merge_kind(None, spec)), kinds.get(name)
    if prev and walk(prev.get("fields", {})) == clean:
        return None
    rev = (prev["revision"] if prev else 0) + 1
    kinds[name] = {"revision": rev, "fields": clean}
    return rev


def drive_rule(
    subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any], *, local: bool = True
) -> str | None:
    target = subjects.get(subject)
    if isinstance(target, Ask) and (not target.open or target.lane is None):
        return f"{subject} is already closed" if not target.open else f"{subject} has no lane yet"
    if not isinstance(target, Ask | Lane):
        return f"{subject} is not a lane or ask"
    if why := reduce.stopped_msg(subjects, subject):
        return why
    lid = target.id if isinstance(target, Lane) else target.lane
    try:
        compile_drive(data.get("drive"), local=local, subjects=subjects, lane=lid)
    except DriveError as err:
        return str(err)
    return None


def kind_rule(subjects: Mapping[str, Subject], lane_id: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(ln := subjects.get(lane_id), Lane):
        return f"{lane_id} is not a lane"
    if why := reduce.stopped_msg(subjects, lane_id):
        return why
    if not is_name(name := data.get("name")):
        return f"invalid kind name {name!r}"
    if ex := sorted(set(data) - {"name", "replace", "run", "ledger", *KIND_KEYS}):
        return f"unknown kind field(s): {', '.join(ex)}"
    merged = merge_kind(ln.kinds.get(name), data)
    if name not in ln.kinds and not merged:
        return f"kind {name} needs at least one non-null field"
    issues, chk = checker()
    validate_fields(merged, f"kinds.{name}", chk, partial=True)
    return str(DriveError(issues)) if issues else None


reduce.RULES["drive.started"] = drive_rule
reduce.RULES["kind.defined"] = kind_rule


@reduce.on("drive.started")
def start_drive(state: State, event: Event) -> reduce.Result:
    target = state[event.subject]
    lane = target if isinstance(target, Lane) else state[target.lane]
    plan = compile_drive(event.data["drive"], subjects=state.subjects, lane=lane.id, base_seq=event.seq)
    aid, deliv = f"ask-{event.seq}", plan["deliverable"]
    if isinstance(target, Lane):
        ask = Ask(id=aid, wait=OWNER, words=deliv, source=aid, lane=lane.id, deliverable=deliv)
    else:
        ask = replace(target, deliverable=deliv)
    kinds = dict(lane.kinds)
    for name, spec in plan["kinds"].items():
        put_kind(kinds, name, spec)
    state = state.put(replace(lane, kinds=kinds), ask)
    for sp in plan["items"]:
        w = until(*sp["deps"]) if sp["deps"] else OWNER
        work = Task(id=sp["work_id"], wait=w, ask=ask.id, lane=lane.id, rank=lane.rank, after=sp["deps"], **sp["task"])
        state, _, _, _ = sync_nodes(state.put(work), event, work, sp["checks"], sp["review"], limits=plan["limits"])
    state, more = reduce.schedule(state, event)
    on_wait = reduce.waiting(state, state[ask.id]) | ({state[lane.id].run} if state[lane.id].run else set())
    return state.put(replace(state[ask.id], wait=until(*on_wait) if on_wait else OWNER)), more


@reduce.on("kind.defined")
def define_kind(state: State, event: Event) -> reduce.Result:
    lane: Lane = state[event.subject]
    name, kinds = event.data["name"], dict(lane.kinds)
    merged = merge_kind(kinds.get(name), event.data)
    if put_kind(kinds, name, merged) is None:
        return state, []
    state, effects, roots = state.put(replace(lane, kinds=kinds)), [], set()
    works = [
        t for t in state.of(Task) if t.lane == lane.id and t.needs.get("node") == "work" and t.needs.get("kind") == name
    ]
    for work in sorted(works, key=lambda t: (seq(t.id), t.needs.get("order", 0), t.id)):
        over = work.needs.get("overrides") or {}
        eff = {k: over[k] if k in over else merged[k] for k in KIND_KEYS if k in over or k in merged}
        eff |= {"worker": work.role} | ({"repo": work.repo} if work.repo else {})
        kf = validate_fields(eff, work.id, lambda ok, *_: bool(ok))
        wn = {k: v for k, v in work.needs.items() if k != "criteria"} | ({"criteria": kf["crit"]} if kf["crit"] else {})
        work = replace(work, needs=wn)
        state = state.put(work)
        state, e1, dirty, gate = sync_nodes(state, event, work, kf["checks"], kf["review"], fencing=True)
        effects += e1
        if dirty:
            roots.add(gate)
    if roots:
        state, f_eff = reduce.fence_dependents(state, event, roots, reopen=False)
        state, more = reduce.schedule(state, event)
        effects += [*f_eff, *more]
    return state, effects
