from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import replace
from typing import Any

from . import context, doc, reduce
from .hosts import BOX, JOB, PROFILES, VALID_REPO, deps, job_errors, latest_run, parse_json, reachable, seq
from .model import OWNER, Ask, Event, Lane, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
VERDICT_RE = re.compile(r"```json:ccu-verdict\s*\n(.*?)\n```", re.S)
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
VALID_ROLES, FORBIDDEN_REV = TASK_ROLES | {JOB}, frozenset({"owner", "side", "parent", JOB})
TOP_KEYS = frozenset("deliverable kinds items edges limits".split())
LIMIT_KEYS = frozenset(("workers", "jobs", "local"))
WORKER_KEYS = frozenset("role repo effort command host ref".split())
KIND_FIELDS = ("worker", "produces", "criteria", "checks", "verify")
PROMPT_KEYS = ("criteria", "acceptance", "resources", "teardown")
KIND_KEYS = frozenset(
    (*KIND_FIELDS, *"deliverable acceptance resources teardown card max_rework block_successors reviewer_role".split())
)
ITEM_KEYS = KIND_KEYS | frozenset(
    "id brief kind after priority advances pick group repo effort command host ref needs research doc".split()
)
CARD_WORDS, DEFAULT_REWORK, MAX_REWORK = frozenset(("card", "decision", "decision_card")), 2, 5
ARTIFACT_KEYS = frozenset("path ref uri digest content text data files format produces media_type".split())
FORBIDDEN_VERIFIER = frozenset(
    "thought_trail reasoning chain_of_thought scratchpad transcript stream earlier_runs progress result session "
    "brief ledger editorial instructions coordinator_notes notes events projection rulings lineage open tasks runs "
    "deliverables advances pick words".split()
)
Chk = Callable[..., bool]
Node = tuple[str, str, str | None, dict[str, Any]]


class DriveError(ValueError):
    """Raised when a drive definition fails validation before any state is written."""

    def __init__(self, issues: Sequence[tuple[str, str, str]]) -> None:
        self.issues = tuple(issues)
        super().__init__("drive preflight failed:\n" + "\n".join(f"- [{i}] ({c}): {m}" for i, c, m in self.issues))


def text(v: Any) -> str | None:
    return v.strip() if isinstance(v, str) and v.strip() else None


def as_text(v: Any) -> str | None:
    return text(v.get("text") or v.get("criterion") or v.get("summary") if isinstance(v, Mapping) else v)


def is_name(v: Any) -> bool:
    return isinstance(v, str) and bool(NAME_RE.fullmatch(v))


def digest(v: Any) -> str:
    return hashlib.sha256(json.dumps(v, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]


def checker() -> tuple[list[tuple[str, str, str]], Chk]:
    issues: list[tuple[str, str, str]] = []

    def chk(ok: bool, item: str, msg: str, code: str = "schema") -> bool:
        if not ok:
            issues.append((item, code, msg))
        return ok

    return issues, chk


def scrub(v: Any) -> Any:
    if isinstance(v, Mapping):
        return {str(k): scrub(x) for k, x in sorted(v.items()) if str(k) not in FORBIDDEN_VERIFIER}
    return [scrub(x) for x in v] if isinstance(v, list | tuple) else v


def verifier_input(state: State, review_task: Task) -> dict[str, Any]:
    """Build isolated reviewer input: artifact, criteria, and check results only."""
    wid = review_task.needs.get("work") or ""
    work, last = state.subjects.get(wid), latest_run(state, wid)
    raw: Any = last.result if last else None
    if isinstance(raw, str) and (parsed := parse_json(raw)):
        raw = parsed
    art = raw
    if isinstance(raw, Mapping):
        art = {str(k): scrub(v) for k, v in raw.items() if str(k) in ARTIFACT_KEYS} or scrub(raw)
    chks = []
    if isinstance(work, Task):
        for c in reduce.child_nodes(state, work):
            if c.needs.get("node") == "check":
                r = latest_run(state, c.id)
                chks.append(
                    {"id": c.needs.get("check_id", c.id), "outcome": c.outcome, "result": r.result if r else c.why}
                )
    fmt = {"passed": True, "criteria": {"<id>": {"passed": True, "evidence": "<concrete evidence>"}}}
    out = {"artifact": art, "criteria": scrub(review_task.needs.get("criteria") or []), "verdict_format": fmt}
    return out | ({"checks": chks} if chks else {})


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


def parse_worker(raw: Any, loc: str, chk: Chk) -> tuple[str | None, dict[str, Any]]:
    if isinstance(raw, str):
        role, opts = raw.strip(), {}
    elif isinstance(raw, Mapping):
        chk(not (ex := sorted(set(raw) - WORKER_KEYS)), loc, f"unknown worker field {ex[:1]}")
        role, opts = text(raw.get("role")) or "", {k: v for k, v in raw.items() if k != "role"}
    else:
        chk(False, loc, "worker must be role or object")
        return None, {}
    hint = "; mark cards with card: true" if role == "card" else ""
    return (role, opts) if chk(role in VALID_ROLES, loc, f"unknown worker role {role!r}{hint}") else (None, opts)


def parse_criteria(eff: Mapping[str, Any], loc: str, chk: Chk) -> tuple[list[dict[str, str]], list[str]]:
    crit, crefs, rc, acc = [], [], eff.get("criteria"), eff.get("acceptance")
    rows = [rc] if isinstance(rc, str) else rc if isinstance(rc, list | tuple) else None
    if isinstance(rc, Mapping):
        rows = [{"id": str(k), "text": v} for k, v in sorted(rc.items())]
    if rc is not None and chk(rows is not None, loc, "invalid criteria"):
        for i, e in enumerate(rows or (), 1):
            if chk(bool(t := as_text(e)), loc, f"invalid criteria[{i - 1}]"):
                cid = (text(e.get("id")) if isinstance(e, Mapping) else None) or f"c{i}"
                ref = text(e.get("check")) if isinstance(e, Mapping) else None
                crit.append({"id": cid, "text": t or ""} | ({"check": ref} if ref else {}))
                crefs += [ref] if ref else []
    if acc is not None and chk(isinstance(acc, list | tuple) and all(text(x) for x in acc), loc, "invalid acceptance"):
        crit += [{"id": f"c{i}", "text": x.strip()} for i, x in enumerate(acc, len(crit) + 1)]
    return crit, crefs


def combine_fields(base: Mapping[str, Any], over: Mapping[str, Any]) -> dict[str, Any]:
    return {k: over[k] if k in over else base[k] for k in KIND_KEYS if k in over or k in base}


def effective_fields(state: State, work: Task) -> dict[str, Any]:
    kname = work.needs.get("kind")
    ln = state.subjects.get(work.lane) if kname else None
    kf = ln.kinds.get(kname, {}).get("fields", {}) if isinstance(ln, Lane) else {}
    return combine_fields(kf, work.needs.get("overrides") or {})


def item_policy(eff: Mapping[str, Any], loc: str, chk: Chk) -> tuple[int, bool]:
    rc = eff.get("checks")
    mr = eff.get("max_rework", rc.get("max_rework", DEFAULT_REWORK) if isinstance(rc, Mapping) else DEFAULT_REWORK)
    ok_mr = chk(type(mr) is int and 0 <= mr <= MAX_REWORK, loc, f"max_rework 0..{MAX_REWORK}")
    bs = eff.get("block_successors", rc.get("block_successors", True) if isinstance(rc, Mapping) else True)
    ok_bs = chk(isinstance(bs, bool), loc, "block_successors must be bool")
    chk(eff.get("card") is None or isinstance(eff.get("card"), bool), loc, "card must be bool")
    return mr if ok_mr else DEFAULT_REWORK, bs if ok_bs else True


def bad_teardown(
    td: Any, iid: str = "", seen_ids: Collection[str] | None = None, down: Collection[str] = ()
) -> str | None:
    if text(td):
        return None
    ow, tdi = (td.get("owner"), td.get("item")) if isinstance(td, Mapping) and td else (None, None)
    errs = (
        (ow is None and tdi is None, "needs owner or downstream item"),
        (ow is not None and not text(ow), "teardown.owner blank"),
        (
            tdi is not None and (not text(tdi) or (seen_ids is not None and tdi not in seen_ids)),
            f"teardown.item {tdi!r} undefined",
        ),
        (
            tdi is not None and seen_ids is not None and (tdi == iid or tdi not in down),
            f"teardown.item {tdi!r} not downstream",
        ),
    )
    return next((m for hit, m in errs if hit), None)


def check_worker_opts(
    role: str | None, repo: Any, effort: Any, cmd: Any, hk: Any, ref: Any, loc: str, chk: Chk, *, local: bool = True
) -> None:
    chk(effort is None or effort in ("high", "xhigh"), loc, f"invalid effort {effort!r}")
    if role == JOB:
        for m in job_errors(cmd, hk, repo, ref, local):
            chk(False, loc, m)
    else:
        chk(repo is None or (isinstance(repo, str) and bool(VALID_REPO.fullmatch(repo))), loc, f"bad repo {repo!r}")
        chk(role != "implement" or bool(repo), loc, "implement worker requires repo")


def check_resources(
    eff: Mapping[str, Any],
    loc: str,
    iid: str,
    chk: Chk,
    *,
    seen_ids: Collection[str] | None = None,
    down: Collection[str] = (),
) -> list[str]:
    raw_res, itd, td_items = eff.get("resources"), eff.get("teardown"), []
    if seen_ids is None and "teardown" in eff and (bad := bad_teardown(itd)):
        chk(False, loc, f"invalid teardown ({bad})", "missing_teardown")
    if raw_res is None or not chk(isinstance(raw_res, list | tuple), loc, "resources must be list") or not raw_res:
        return td_items
    for i, res in enumerate(raw_res):
        if not chk(bool(text(res) or (isinstance(res, Mapping) and res)), loc, f"resources[{i}] is empty"):
            continue
        has_td = isinstance(res, Mapping) and "teardown" in res
        td = res["teardown"] if has_td else itd
        if text(td) or (seen_ids is None and not has_td):
            continue
        lbl = res.strip() if isinstance(res, str) else str(res.get("name") or res.get("kind") or f"resources[{i}]")
        bad = bad_teardown(td, iid, seen_ids, down)
        tdi = td.get("item") if isinstance(td, Mapping) else None
        if chk(bad is None, loc, f"resource {lbl!r} lacks teardown ({bad})", "missing_teardown") and tdi:
            td_items.append(tdi)
    return td_items


def kind_works(subjects: Mapping[str, Subject], lane_id: str, name: str) -> list[Task]:
    works = (
        t
        for t in subjects.values()
        if isinstance(t, Task) and t.lane == lane_id and t.needs.get("node") == "work" and t.needs.get("kind") == name
    )
    return sorted(works, key=lambda t: (seq(t.id), t.needs.get("order", 0), t.id))


def drive_graph(subjects: Mapping[str, Subject], work: Task) -> tuple[dict[str, Task], set[str]]:
    pfx, by_dep, items = f"{work.id.partition('.')[0]}.", {}, {}
    for t in subjects.values():
        if isinstance(t, Task):
            for d in deps(t):
                by_dep.setdefault(d, []).append(t.id)
            if t.id.startswith(pfx) and t.needs.get("node") == "work" and (iid := t.needs.get("item")):
                items[iid] = t
    by_id = {t.id: iid for iid, t in items.items()}
    down = {by_id[tid] for tid in reachable([work.id], lambda u: by_dep.get(u, ())) if tid != work.id and tid in by_id}
    return items, down


def validate_work(
    subjects: Mapping[str, Subject], work: Task, eff: Mapping[str, Any], chk: Chk, *, local: bool = True
) -> tuple[int, bool, list[Node], list[Task]]:
    if "worker" in eff:
        role, wopts = parse_worker(eff["worker"], work.id, chk)
        repo, ef = wopts.get("repo", work.repo), wopts.get("effort", work.effort)
        cmd, hk, ref = (wopts.get(k, work.needs.get(k)) for k in ("command", "host", "ref"))
        check_worker_opts(role, repo, ef, cmd, hk, ref, work.id, chk, local=local)
    mr, bs = item_policy(eff, work.id, chk)
    nodes = resolve_checks(eff, work.id, chk, repo=work.repo, local=local)
    items, down = drive_graph(subjects, work)
    gate, td_tasks = (work.needs.get("children") or [work.id])[-1], []
    for tdi in check_resources(eff, work.id, work.needs["item"], chk, seen_ids=items, down=down):
        td_task = items[tdi]
        already = gate in (td_task.needs.get("always_after") or ())
        if chk(already or td_task.open, work.id, f"teardown.item {tdi!r} is already closed", "missing_teardown"):
            td_tasks.append(td_task)
    return mr, bs, nodes, td_tasks


def work_projection(state: State, work: Task) -> dict[str, Any]:
    eff, out = effective_fields(state, work), {}
    crit, _ = parse_criteria(eff, work.id, lambda ok, *_: ok)
    kids = reduce.child_nodes(state, work)
    seen = {(c["id"], c["text"]) for c in crit}
    for k in kids:
        if k.needs.get("node") == "review":
            crit += [dict(c) for c in (k.needs.get("criteria") or ()) if (c["id"], c["text"]) not in seen]
    chks = [
        {"id": c.needs.get("check_id", c.id), "command": c.needs["command"], "host": c.needs.get("host", BOX)}
        | ({"ref": ref} if (ref := c.needs.get("ref")) else {})
        for c in kids
        if c.needs.get("node") == "check" and "command" in c.needs
    ]
    if isinstance(ask := state.subjects.get(work.ask), Ask) and (goal := context.deliverable_of(ask)):
        out["deliverable"] = goal
    out |= ({"criteria": crit} if crit else {}) | ({"checks": chks} if chks else {})
    if isinstance(res := eff.get("resources"), list | tuple) and res:
        out["resources"] = list(res)
    if isinstance(td := eff.get("teardown"), Mapping) and td:
        out["teardown"] = dict(td)
    elif td_t := text(td):
        out["teardown"] = td_t
    return out


def resolve_checks(
    eff: Mapping[str, Any], loc: str, chk: Chk, *, repo: str | None = None, local: bool = True
) -> list[Node]:
    crit, crefs = parse_criteria(eff, loc, chk)

    prod = eff.get("produces") if eff.get("produces") is not None else eff.get("deliverable")
    raw, verify, rrole = eff.get("checks"), eff.get("verify"), str(eff.get("reviewer_role") or "review")
    nodes: list[Node] = []
    jud, seen, want_rev, entries = [], set(), False, []
    if isinstance(raw, list | tuple):
        entries = [(None, e) for e in raw]
    elif isinstance(raw, Mapping) and ("deterministic" in raw or "judgment" in raw):
        det, rj = raw.get("deterministic") or (), raw.get("judgment") or ()
        if chk(isinstance(det, list | tuple) and isinstance(rj, list | tuple), loc, "det/judgment must be lists"):
            entries = [(None, e) for e in det]
            for i, j in enumerate(rj, 1):
                if chk(bool(t := as_text(j)), loc, f"invalid judgment[{i - 1}]"):
                    jid = (text(j.get("id")) if isinstance(j, Mapping) else None) or f"j{i}"
                    jud.append({"id": jid, "text": t or ""})
                    want_rev = True
        rrole = rr if isinstance(rr := raw.get("reviewer_role"), str) else rrole
    elif isinstance(raw, Mapping):
        entries = [(str(k), v) for k, v in raw.items()]
    elif raw is not None:
        chk(False, loc, "checks must be list or mapping")

    for i, (key, e) in enumerate(entries):
        e = {"command": e} if isinstance(e, str) and text(e) else ({} if isinstance(e, str) else e)
        if not chk(isinstance(e, Mapping) and bool(set(e) - {"id"}), loc, f"empty check[{i}]"):
            continue
        cid = key or text(e.get("id")) or f"check-{i + 1}"
        if not chk(e.get("kind") not in ("doc", "record"), loc, f"obsolete check kind {e.get('kind')!r}"):
            continue
        if (cmd := text(e.get("command"))) is not None:
            hk, r, ref = e.get("host"), e.get("repo", repo), e.get("ref")
            errs = [m for m in job_errors(cmd, hk, r, ref, local) if not chk(False, loc, m)]
            if chk(is_name(cid) and cid not in seen, loc, f"bad check id {cid!r}") and not errs:
                seen.add(cid)
                ex: dict[str, Any] = {"node": "check", "check_id": cid, "command": cmd, "host": hk or BOX}
                ex |= {"ref": ref} if ref else {}
                ex["fp"] = digest(ex | {"repo": r, "produces": prod})
                nodes.append((f".check.{cid}", JOB, r, ex))
        elif chk(
            e.get("kind") in ("review", "verify", "judgment") or e.get("mode") == "verify",
            loc,
            f"check {cid!r} needs command",
        ):
            want_rev = True
            seen.add(cid)
            if t := as_text(e):
                jud.append({"id": cid, "text": t})

    if isinstance(verify, bool):
        want_rev |= verify
    elif isinstance(verify, str | Mapping) and verify:
        rr = verify if isinstance(verify, str) else verify.get("role") or verify.get("reviewer_role")
        want_rev, rrole = True, text(rr) or rrole
    elif verify is not None:
        chk(False, loc, "verify must be bool, role, or mapping")

    ok_rev = rrole in PROFILES["role"] and rrole not in FORBIDDEN_REV
    if want_rev and chk(ok_rev, loc, f"invalid reviewer_role {rrole!r}"):
        rc_t = [dict(c) for c in (jud or crit)]
        fp = digest({"role": rrole, "criteria": rc_t, "produces": prod, "verify": verify})
        rx = {"node": "review", "criteria": rc_t, "fp": fp, "isolated": True}
        nodes.append((".review", rrole, None, rx))
    chk(not crit or bool(nodes), loc, f"criteria with no check or review on {loc}", "unverified_criteria")
    for cid in crefs:
        chk(cid in seen, loc, f"unknown check {cid!r} in criteria", "unverified_criteria")
    return nodes


def compile_drive(
    raw: Any,
    *,
    local: bool = True,
    subjects: Mapping[str, Subject] | None = None,
    lane: str | None = None,
    base_seq: int = 0,
) -> dict[str, Any]:
    """Validate and compile one drive definition into ordinary tasks/jobs or raise DriveError."""
    issues, chk = checker()

    def ok_keys(m: Mapping[str, Any], allowed: frozenset[str], loc: str) -> None:
        if ex := sorted(set(m) - allowed):
            chk(False, loc, f"unknown field(s): {', '.join(ex)}")

    if not isinstance(raw, Mapping):
        raise DriveError([("drive", "schema", "drive must be an object with deliverable and items")])
    ok_keys(raw, TOP_KEYS, "drive")
    for req in ("deliverable", "items"):
        chk(req in raw, req, f"missing required field {req!r}")
    deliverable = text(raw.get("deliverable")) or ""
    chk("deliverable" not in raw or bool(deliverable), "deliverable", "deliverable must be non-empty")

    limits: dict[str, int] = {}
    if isinstance(rl := raw.get("limits"), Mapping):
        ok_keys(rl, LIMIT_KEYS, "limits")
        for k in LIMIT_KEYS & set(rl):
            if chk(type(v := rl[k]) is int and v >= 1, f"limits.{k}", f"limits.{k} must be int >= 1"):
                limits[k] = v
    elif "limits" in raw:
        chk(False, "limits", "limits must be an object")

    ln = subjects.get(lane) if lane and subjects else None
    kinds = {k: dict(v.get("fields", v)) for k, v in ln.kinds.items()} if isinstance(ln, Lane) else {}
    if isinstance(rk := raw.get("kinds"), Mapping):
        for name, spec in rk.items():
            loc = f"kinds.{name}"
            ok_s = isinstance(spec, Mapping) and bool(spec)
            if chk(is_name(name), loc, f"invalid kind {name!r}") and chk(ok_s, loc, "kind must be non-empty"):
                ok_keys(spec, KIND_KEYS, loc)
                clean = merge_kind(None, spec)
                chk(bool(clean), loc, "kind must be non-empty")
                if "worker" in spec:
                    parse_worker(spec["worker"], loc, chk)
                if isinstance(ln, Lane) and name in ln.kinds:
                    prev = ln.kinds[name].get("fields", {})
                    chk(
                        clean == prev,
                        loc,
                        f"kind {name!r} already defined on {lane}; use a new name or revise explicitly",
                        "kind_conflict",
                    )
                else:
                    kinds[name] = clean
    elif "kinds" in raw:
        chk(False, "kinds", "kinds must be an object")

    raw_items = raw.get("items")
    ok_items = isinstance(raw_items, list | tuple) and bool(raw_items)
    chk("items" not in raw or ok_items, "items", "items must be non-empty list")
    entries, seen_ids = [], set()
    for i, e in enumerate(raw_items if isinstance(raw_items, list | tuple) else ()):
        if chk(isinstance(e, Mapping), f"items[{i}]", "item must be object"):
            iid = text(e.get("id"))
            if chk(is_name(iid), f"items[{i}]", f"invalid id {e.get('id')!r}"):
                assert iid is not None
                if chk(iid not in seen_ids, iid, f"duplicate item id {iid!r}"):
                    seen_ids.add(iid)
                    entries.append((iid, e))

    prereqs, ext_deps, succs = ({i: [] for i, _ in entries} for _ in range(3))

    def add_edge(src: str, dst: str, loc: str) -> None:
        chk(dst in seen_ids, loc, f"unknown target {dst!r}", "unknown_endpoint")
        if src in seen_ids:
            if dst in seen_ids and src not in prereqs[dst]:
                prereqs[dst].append(src)
                succs[src].append(dst)
        elif subjects is not None and src in subjects:
            why = reduce.valid_deps(subjects, lane, [src])
            if chk(why is None, loc, why or "", "unknown_endpoint") and dst in seen_ids and src not in ext_deps[dst]:
                ext_deps[dst].append(src)
        else:
            chk(False, loc, f"unknown source {src!r}", "unknown_endpoint")

    if isinstance(re_list := raw.get("edges"), list | tuple):
        for i, ed in enumerate(re_list):
            ok_ed = isinstance(ed, Mapping) and set(ed) == {"from", "to"}
            ok_ed = ok_ed and bool(text(ed.get("from")) and text(ed.get("to")))
            if chk(ok_ed, f"edges[{i}]", "edge must be {from, to}"):
                add_edge(ed["from"].strip(), ed["to"].strip(), f"edges[{i}]")
    elif "edges" in raw:
        chk(False, "edges", "edges must be a list")
    for iid, e in entries:
        if "after" in e:
            af = e["after"]
            if chk(isinstance(af, list | tuple) and all(text(d) for d in af), iid, "after must be list"):
                for d in af:
                    add_edge(d.strip(), iid, iid)
    in_cyc: set[str] = set()
    for n, _ in entries:
        if n not in in_cyc and n in (down := reachable(succs[n], succs.__getitem__)):
            in_cyc |= down & reachable(prereqs[n], prereqs.__getitem__)
            chk(False, n, f"dependency cycle involving {n}", "cycle")

    roles, cards, res_checks, specs, gates = {}, [], [], [], {}
    for idx, (iid, e) in enumerate(entries):
        ok_keys(e, ITEM_KEYS, iid)
        chk(bool(brief := text(e.get("brief")) or ""), iid, "brief must be non-empty")
        kspec = kinds[kname] if isinstance(kname := e.get("kind"), str) and kname in kinds else {}
        chk(kname is None or bool(kspec), iid, f"unknown kind {kname!r}")
        eff = combine_fields(kspec, e)
        if "worker" in eff:
            role, wopts = parse_worker(eff["worker"], iid, chk)
        else:
            chk(False, iid, "missing worker role")
            role, wopts = None, {}
        if role:
            roles[iid] = role
        prio = e.get("priority", 0) if chk(type(e.get("priority", 0)) is int, iid, "priority must be int") else 0
        bneeds = dict(rn) if isinstance(rn := e.get("needs"), Mapping) else {}
        chk(rn is None or isinstance(rn, Mapping), iid, "needs must be object")
        repo, effort = e.get("repo", wopts.get("repo")), e.get("effort", wopts.get("effort"))
        cmd, hk, ref = (e.get(k, wopts.get(k, bneeds.get(k))) for k in ("command", "host", "ref"))
        check_worker_opts(role, repo, effort, cmd, hk, ref, iid, chk, local=local)
        mr, bs = item_policy(eff, iid, chk)
        nodes = resolve_checks(eff, iid, chk, repo=repo, local=local)
        if "doc" in e and chk(isinstance(rd := e["doc"], Mapping), iid, "card doc must be object"):
            try:
                ok_doc = bool(doc.Doc.of(rd).options and doc.check_options(rd, reasons=True) is None)
                chk(ok_doc, iid, "card doc needs options")
            except (doc.DocError, TypeError) as err:
                chk(False, iid, f"invalid card doc: {err}")
        prod = eff.get("produces") if eff.get("produces") is not None else eff.get("deliverable")
        cword = (
            prod if isinstance(prod, str) else prod.get("kind") or prod.get("type") if isinstance(prod, Mapping) else ""
        )
        rs = e.get("research", ())
        ok_rs = chk(isinstance(rs, list | tuple) and all(text(r) for r in rs), iid, "research must be strings")
        if bool(eff.get("card")) or str(cword or "").strip().lower() in CARD_WORDS or "doc" in e:
            cards.append((iid, [r.strip() for r in rs] if ok_rs else []))
        res_checks.append((iid, eff))

        wid = f"task-{base_seq}.{iid}"
        gates[iid] = f"{wid}{nodes[-1][0]}" if nodes else wid
        lim = limits.get("jobs" if role == JOB else "workers")
        needs = bneeds | {"item": iid, "node": "work", "order": idx, "reworks": 0}
        needs |= {"max_rework": mr, "block_successors": bs} | ({"pool_limit": lim} if lim else {})
        if role == JOB and text(cmd):
            needs |= {"command": cmd.strip(), "host": hk or BOX} | ({"ref": ref} if ref else {})
        if kspec:
            needs["kind"] = kname
        if ov := {k: e[k] for k in (KIND_KEYS if kspec else PROMPT_KEYS) if k in e}:
            needs["overrides"] = ov
        grp = e.get("group") if isinstance(e.get("group"), str) else None
        tf = {"brief": brief, "needs": needs, "role": role or "", "repo": repo, "effort": effort, "priority": prio}
        tf |= {"group": grp, "advances": str(e.get("advances") or ""), "pick": str(e.get("pick") or "")}
        specs.append({"id": iid, "work_id": wid, "task": tf, "nodes": nodes})

    always_map: dict[str, list[str]] = {i: [] for i, _ in entries}
    for iid, eff in res_checks:
        for tdi in check_resources(
            eff, iid, iid, chk, seen_ids=seen_ids, down=reachable(succs[iid], succs.__getitem__)
        ):
            always_map[tdi] += [gates[iid]] if gates[iid] not in always_map[tdi] else []
    for iid, refs in cards:
        has_rs = bool(refs) or any(roles.get(a) == "research" for a in reachable(prereqs[iid], prereqs.__getitem__))
        chk(has_rs, iid, f"card {iid!r} lacks research", "unsupported_card")
    if issues:
        raise DriveError(issues)

    for sp in specs:
        iid, always = sp["id"], tuple(always_map[sp["id"]])
        sp["deps"] = tuple(dict.fromkeys([*(gates[d] for d in prereqs[iid]), *ext_deps[iid], *always]))
        if always:
            sp["task"]["needs"]["always_after"] = list(always)
    gen0 = [sp["id"] for sp in specs if not sp["deps"] and sp["task"]["role"] in TASK_ROLES]
    return {"deliverable": deliverable, "kinds": kinds, "items": specs, "first_generation": gen0, "limits": limits}


def sync_nodes(
    state: State,
    event: Event,
    work: Task,
    nodes: Sequence[Node],
    *,
    limits: Mapping[str, int] | None = None,
    fencing: bool = False,
) -> tuple[State, list[Any], bool, str]:
    effects, item, dirty, prev, lims = [], work.needs["item"], False, work.id, limits or {}
    base = {"item": item, "order": work.needs.get("order", 0), "work": work.id}
    base_kw = dict(ask=work.ask, lane=work.lane, rank=work.rank, priority=work.priority)
    children = [f"{work.id}{s}" for s, *_ in nodes]
    old_kids = work.needs.get("children") or ()
    old_g = old_kids[-1] if old_kids else work.id
    for nid, (_, role, repo, raw_ex) in zip(children, nodes):
        brief = (
            f"Check {item}:{raw_ex['check_id']}: {raw_ex['command']}"
            if raw_ex["node"] == "check"
            else f"Review {item} against criteria"
        )
        lim = lims.get("jobs" if role == JOB else "workers")
        ex = raw_ex | ({"fence_seq": event.seq} if fencing else {}) | ({"pool_limit": lim} if lim else {})
        cur = state.subjects.get(nid)
        if not (isinstance(cur, Task) and cur.needs.get("fp") == ex["fp"] and cur.after == (prev,) and not dirty):
            dirty = True
            if isinstance(cur, Task):
                state, e1 = reduce.fence_task(state, event, cur, after=(prev,), needs=ex)
                effects += e1
                state = state.put(replace(state[nid], role=role, repo=repo, brief=brief))
            else:
                w = until(prev) if state[prev].open else OWNER
                nt = Task(id=nid, wait=w, role=role, repo=repo, brief=brief, after=(prev,), needs=base | ex, **base_kw)
                state = state.put(nt)
        prev = nid
    for dt in [n for n in reduce.child_nodes(state, work) if n.id not in children]:
        state, e1 = reduce.fence_task(state, event, dt, close="superseded")
        effects, dirty = effects + e1, True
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
    clean, prev = merge_kind(None, spec), kinds.get(name)
    if prev and prev.get("fields") == clean:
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


def kind_rule(
    subjects: Mapping[str, Subject], lane_id: str, data: Mapping[str, Any], *, local: bool = True
) -> str | None:
    if not isinstance(ln := subjects.get(lane_id), Lane):
        return f"{lane_id} is not a lane"
    if why := reduce.stopped_msg(subjects, lane_id):
        return why
    if not is_name(name := data.get("name")):
        return f"invalid kind name {name!r}"
    if ex := sorted(set(data) - {"name", "replace", "run", "ledger", *KIND_KEYS}):
        return f"unknown kind field(s): {', '.join(ex)}"
    if "replace" in data and not isinstance(data["replace"], bool):
        return "replace must be bool"
    if name not in ln.kinds and not any(data.get(k) is not None for k in KIND_FIELDS):
        return f"kind {name} needs at least one of {', '.join(KIND_FIELDS)}"
    issues, chk = checker()
    loc, merged = f"kinds.{name}", merge_kind(ln.kinds.get(name), data)
    chk(bool(merged), loc, "kind must be non-empty")
    if "worker" in merged:
        _, wopts = parse_worker(merged["worker"], loc, chk)
        check_worker_opts(None, wopts.get("repo"), wopts.get("effort"), None, None, None, loc, chk, local=local)
    item_policy(merged, loc, chk)
    resolve_checks(merged, loc, chk, local=local)
    check_resources(merged, loc, name, chk)
    for work in kind_works(subjects, lane_id, name):
        validate_work(subjects, work, combine_fields(merged, work.needs.get("overrides") or {}), chk, local=local)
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
        state, _, _, _ = sync_nodes(state.put(work), event, work, sp["nodes"], limits=plan["limits"])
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
    state, effects, roots, rewired = state.put(replace(lane, kinds=kinds)), [], set(), False
    for work in kind_works(state.subjects, lane.id, name):
        issues, chk = checker()
        mr, bs, nodes, td_tasks = validate_work(state.subjects, work, effective_fields(state, work), chk)
        if issues:
            raise DriveError(issues)
        if work.needs.get("max_rework") != mr or work.needs.get("block_successors") != bs:
            work = replace(work, needs=work.needs | {"max_rework": mr, "block_successors": bs})
            state = state.put(work)
        state, e1, dirty, gate = sync_nodes(state, event, work, nodes, fencing=True)
        effects += e1
        for td in td_tasks:
            td = state[td.id]
            al = list(td.needs.get("always_after") or ())
            if gate not in al:
                na = tuple(dict.fromkeys((*td.after, gate)))
                state = state.put(replace(td, after=na, needs=td.needs | {"always_after": [*al, gate]}))
                rewired = True
        if dirty:
            roots.add(gate)
    if roots or rewired:
        if roots:
            state, f_eff = reduce.fence_dependents(state, event, roots, reopen=False)
            effects += f_eff
        state, more = reduce.schedule(state, event)
        state, settled = reduce.settle(state, lane.id, event)
        effects += [*more, *settled]
    return state, effects
