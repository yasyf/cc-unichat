from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any

from . import doc, reduce
from .hosts import BOX, JOB, PROFILES, VALID_REPO, deps, job_errors, latest_run, reachable, seq
from .model import OWNER, Ask, Event, Lane, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
VERDICT_RE = re.compile(r"```json:ccu-verdict\s*\n(.*?)\n```", re.S)
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
VALID_ROLES, FORBIDDEN_REV = TASK_ROLES | {JOB}, frozenset({"owner", "side", "parent", JOB})
TOP_KEYS = frozenset("deliverable kinds items edges limits".split())
LIMIT_KEYS, WORKER_KEYS = (
    frozenset(("workers", "jobs", "local")),
    frozenset("role repo effort command host ref".split()),
)
KIND_FIELDS = ("worker", "produces", "criteria", "checks", "verify")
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


def scrub(v: Any) -> Any:
    if isinstance(v, Mapping):
        return {str(k): scrub(x) for k, x in sorted(v.items()) if str(k) not in FORBIDDEN_VERIFIER}
    return [scrub(x) for x in v] if isinstance(v, list | tuple) else v


def verifier_input(state: State, review_task: Task) -> dict[str, Any]:
    """Build isolated reviewer input: artifact, criteria, and check results only."""
    wid = review_task.needs.get("work") or ""
    work, last = state.subjects.get(wid), latest_run(state, wid)
    raw = last.result if last else None
    if isinstance(raw, str):
        try:
            raw = p if isinstance(p := json.loads(raw), Mapping) else raw
        except ValueError:
            pass
    if isinstance(raw, Mapping):
        art = {str(k): scrub(v) for k, v in raw.items() if str(k) in ARTIFACT_KEYS} or scrub(raw)
    else:
        art = raw
    cids = (work.needs.get("checks") or ()) if isinstance(work, Task) else ()
    chks = [
        {
            "id": c.needs.get("check_id", c.id),
            "outcome": c.outcome,
            "result": r.result if (r := latest_run(state, i)) else c.why,
        }
        for i in cids
        if isinstance(c := state.subjects.get(i), Task)
    ]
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
        try:
            p = json.loads(m.group(1).strip() if (m := VERDICT_RE.search(body)) else body.strip())
            v = p if isinstance(p, Mapping) and (isinstance(p.get("criteria"), Mapping) or "passed" in p) else None
        except ValueError:
            pass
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


def resolve_checks(
    eff: Mapping[str, Any], loc: str, chk: Chk, *, repo: str | None = None, local: bool = True
) -> tuple[list[dict[str, str]], list[dict[str, Any]], dict[str, Any] | None]:
    crit, crefs, rc, acc = [], [], eff.get("criteria"), eff.get("acceptance")
    rows = [rc] if isinstance(rc, str) else rc if isinstance(rc, list | tuple) else None
    if isinstance(rc, Mapping):
        rows = [{"id": str(k), "text": v} for k, v in sorted(rc.items())]
    if rc is not None and chk(rows is not None, loc, "invalid criteria"):
        for i, e in enumerate(rows or (), 1):
            if chk(bool(t := as_text(e)), loc, f"invalid criteria[{i - 1}]"):
                cid = (text(e.get("id")) if isinstance(e, Mapping) else None) or f"c{i}"
                crit.append({"id": cid, "text": t or ""})
                crefs += [r] if isinstance(e, Mapping) and (r := text(e.get("check"))) else []
    if acc is not None and chk(isinstance(acc, list | tuple) and all(text(x) for x in acc), loc, "invalid acceptance"):
        crit += [{"id": f"c{i}", "text": x.strip()} for i, x in enumerate(acc, len(crit) + 1)]

    prod = eff.get("produces") if eff.get("produces") is not None else eff.get("deliverable")
    raw, verify, rrole = eff.get("checks"), eff.get("verify"), str(eff.get("reviewer_role") or "review")
    jobs, jud, seen, want_rev = [], [], set(), False
    entries: list[tuple[str | None, Any]] = [(None, e) for e in raw] if isinstance(raw, list | tuple) else []
    if isinstance(raw, Mapping) and ("deterministic" in raw or "judgment" in raw):
        det, rj = raw.get("deterministic") or (), raw.get("judgment") or ()
        if chk(isinstance(det, list | tuple) and isinstance(rj, list | tuple), loc, "det/judgment must be lists"):
            entries = [(None, e) for e in det]
            for i, j in enumerate(rj, 1):
                spec = {"kind": "judgment", "text": j} if isinstance(j, str) else None
                entries.append((f"j{i}", {**j, "kind": "judgment"} if isinstance(j, Mapping) else spec))
        rrole = rr if isinstance(rr := raw.get("reviewer_role"), str) else rrole
    elif isinstance(raw, Mapping):
        entries = [(str(k), v) for k, v in raw.items()]
    elif raw is not None and not isinstance(raw, list | tuple):
        chk(False, loc, "checks must be list or mapping")

    for i, (key, e) in enumerate(entries):
        e = {"command": e} if isinstance(e, str) and text(e) else ({} if isinstance(e, str) else e)
        if not chk(isinstance(e, Mapping) and bool(set(e) - {"id"}), loc, f"empty check[{i}]"):
            continue
        is_j = e.get("kind") == "judgment" and bool(key)
        cid = (text(e.get("id")) or key if is_j else key or text(e.get("id"))) or f"check-{i + 1}"
        if not chk(e.get("kind") not in ("doc", "record"), loc, f"obsolete check kind {e.get('kind')!r}"):
            continue
        if (cmd := text(e.get("command"))) is not None:
            hk, r, ref = e.get("host"), e.get("repo", repo), e.get("ref")
            errs = job_errors(cmd, hk, r, ref, local)
            for m in errs:
                chk(False, loc, m)
            if chk(is_name(cid) and cid not in seen, loc, f"bad check id {cid!r}") and not errs:
                seen.add(cid)
                j = {"id": cid, "command": cmd, "host": hk or BOX, "repo": r, "ref": ref}
                jobs.append(j | {"fp": digest(j | {"produces": prod})})
        elif chk(
            e.get("kind") in ("review", "verify", "judgment") or e.get("mode") == "verify",
            loc,
            f"check {cid!r} needs command",
        ):
            if is_j and not chk(bool(as_text(e)), loc, f"invalid judgment {cid!r}"):
                continue
            want_rev = True
            seen.add(cid)
            if t := as_text(e):
                jud.append({"id": cid, "text": t})

    if isinstance(verify, bool):
        want_rev |= verify
    elif isinstance(verify, str | Mapping) and verify:
        rr = verify if isinstance(verify, str) else verify.get("role") or verify.get("reviewer_role")
        want_rev, rrole = True, text(rr) or rrole
    else:
        chk(verify is None, loc, "verify must be bool, role, or mapping")

    review = None
    ok_rev = rrole in PROFILES["role"] and rrole not in FORBIDDEN_REV
    if want_rev and chk(ok_rev, loc, f"invalid reviewer_role {rrole!r}"):
        rc_t = tuple(jud or crit)
        fp = digest({"role": rrole, "criteria": rc_t, "produces": prod, "verify": verify})
        review = {"role": rrole, "criteria": rc_t, "fp": fp}
    chk(not crit or bool(jobs or review), loc, f"criteria with no check or review on {loc}", "unverified_criteria")
    for cid in crefs:
        chk(cid in seen, loc, f"unknown check {cid!r} in criteria", "unverified_criteria")
    return crit, jobs, review


def teardown_err(td: Any, iid: str, seen_ids: set[str], down: set[str]) -> tuple[str | None, str | None]:
    if not isinstance(td, Mapping) or not td:
        return None, "needs owner or downstream item"
    ow, tdi = td.get("owner"), td.get("item")
    if ow is None and tdi is None:
        return None, "needs owner or downstream item"
    if ow is not None and not text(ow):
        return None, "teardown.owner blank"
    if tdi is not None and (not isinstance(tdi, str) or tdi not in seen_ids):
        return None, f"teardown.item {tdi!r} undefined"
    if tdi is not None and (tdi == iid or tdi not in down):
        return None, f"teardown.item {tdi!r} not downstream"
    return tdi, None


def compile_drive(
    raw: Any,
    *,
    local: bool = True,
    subjects: Mapping[str, Subject] | None = None,
    lane: str | None = None,
    base_seq: int = 0,
) -> dict[str, Any]:
    """Validate and compile one drive definition into ordinary tasks/jobs or raise DriveError."""
    issues: list[tuple[str, str, str]] = []

    def chk(ok: bool, item: str, msg: str, code: str = "schema") -> bool:
        if not ok:
            issues.append((item, code, msg))
        return ok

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
                kinds[name] = dict(spec)
    elif "kinds" in raw:
        chk(False, "kinds", "kinds must be an object")
    kworkers = {k: parse_worker(s["worker"], f"kinds.{k}", chk) for k, s in kinds.items() if "worker" in s}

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
    edge_pairs: list[tuple[str, str, str]] = []
    if isinstance(re_list := raw.get("edges"), list | tuple):
        for i, ed in enumerate(re_list):
            ok_ed = isinstance(ed, Mapping) and set(ed) == {"from", "to"}
            ok_ed = ok_ed and bool(text(ed.get("from")) and text(ed.get("to")))
            if chk(ok_ed, f"edges[{i}]", "edge must be {from, to}"):
                edge_pairs.append((ed["from"].strip(), ed["to"].strip(), f"edges[{i}]"))
    elif "edges" in raw:
        chk(False, "edges", "edges must be a list")
    for iid, e in entries:
        if "after" in e:
            af = e["after"]
            if chk(isinstance(af, list | tuple) and all(text(d) for d in af), iid, "after must be list"):
                edge_pairs.extend((d.strip(), iid, iid) for d in af)
    for src, dst, loc in edge_pairs:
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
        eff = {k: e[k] if k in e else kspec[k] for k in KIND_KEYS if k in e or k in kspec}
        if "worker" in e:
            role, wopts = parse_worker(e["worker"], iid, chk)
        elif isinstance(kname, str) and kname in kworkers:
            role, wopts = kworkers[kname]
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
        chk(effort is None or effort in ("high", "xhigh"), iid, f"invalid effort {effort!r}")
        if role == JOB:
            for m in job_errors(cmd, hk, repo, ref, local):
                chk(False, iid, m)
        else:
            ok_r = repo is None or (isinstance(repo, str) and bool(VALID_REPO.fullmatch(repo)))
            chk(ok_r, iid, f"bad repo {repo!r}")
            chk(role != "implement" or bool(repo), iid, "implement worker requires repo")
        rc = eff.get("checks")
        mr = eff.get("max_rework", rc.get("max_rework", DEFAULT_REWORK) if isinstance(rc, Mapping) else DEFAULT_REWORK)
        ok_mr = chk(type(mr) is int and 0 <= mr <= MAX_REWORK, iid, f"max_rework 0..{MAX_REWORK}")
        bs = eff.get("block_successors", rc.get("block_successors", True) if isinstance(rc, Mapping) else True)
        ok_bs = chk(isinstance(bs, bool), iid, "block_successors must be bool")
        crit, cjobs, rev = resolve_checks(eff, iid, chk, repo=repo, local=local)
        if "doc" in e and chk(isinstance(rd := e["doc"], Mapping), iid, "card doc must be object"):
            try:
                ok_doc = bool(doc.Doc.of(rd).options and doc.check_options(rd, reasons=True) is None)
                chk(ok_doc, iid, "card doc needs options")
            except (doc.DocError, TypeError) as err:
                chk(False, iid, f"invalid card doc: {err}")
        prod = eff.get("produces") if eff.get("produces") is not None else eff.get("deliverable")
        chk((raw_card := eff.get("card")) is None or isinstance(raw_card, bool), iid, "card must be bool")
        cword = prod.strip().lower() if isinstance(prod, str) else ""
        if isinstance(prod, Mapping):
            cword = str(prod.get("kind") or prod.get("type") or "").lower()
        rs = e.get("research", ())
        ok_rs = chk(isinstance(rs, list | tuple) and all(text(r) for r in rs), iid, "research must be strings")
        refs, is_card = ([r.strip() for r in rs] if ok_rs else []), bool(raw_card) or cword in CARD_WORDS or "doc" in e
        if is_card:
            cards.append((iid, refs))
        raw_res = eff.get("resources")
        if raw_res is not None and chk(isinstance(raw_res, list | tuple), iid, "resources must be list") and raw_res:
            res_checks.append((iid, list(raw_res), eff.get("teardown")))

        wid = f"task-{base_seq}.{iid}"
        gid = gates[iid] = f"{wid}.review" if rev else f"{wid}.check.{cjobs[-1]['id']}" if cjobs else wid
        needs = bneeds | {"drive": base_seq, "item": iid, "node": "work", "order": idx, "round": 0, "reworks": 0}
        needs |= {"max_rework": mr if ok_mr else DEFAULT_REWORK, "block_successors": bs if ok_bs else True, "gate": gid}
        opt = {"produces": prod, "resources": raw_res, "teardown": eff.get("teardown"), "doc": e.get("doc")}
        opt |= {"pool_limit": limits.get("jobs" if role == JOB else "workers"), "card": True if is_card else None}
        needs |= {k: v for k, v in (opt | {"research": refs or None}).items() if v is not None}
        if role == JOB and text(cmd):
            needs |= {"command": cmd.strip(), "host": hk or BOX} | ({"ref": ref} if ref else {})
        if kspec:
            needs |= {"kind": kname} | ({"overrides": ov} if (ov := {k: e[k] for k in KIND_KEYS if k in e}) else {})
        grp = e.get("group") if isinstance(e.get("group"), str) else None
        tf = {"brief": brief, "needs": needs, "role": role or "", "repo": repo, "effort": effort, "priority": prio}
        tf |= {"group": grp, "advances": str(e.get("advances") or ""), "pick": str(e.get("pick") or "")}
        specs.append({"id": iid, "work_id": wid, "task": tf, "criteria": crit, "checks": cjobs, "review": rev})

    always_map: dict[str, list[str]] = {i: [] for i, _ in entries}
    for iid, rlist, itd in res_checks:
        down = reachable(succs[iid], succs.__getitem__)
        for i, res in enumerate(rlist):
            if not chk(bool(text(res) or (isinstance(res, Mapping) and res)), iid, f"resources[{i}] is empty"):
                continue
            td = res["teardown"] if isinstance(res, Mapping) and "teardown" in res else itd
            if text(td):
                continue
            lbl = res.strip() if isinstance(res, str) else str(res.get("name") or res.get("kind") or f"resources[{i}]")
            tdi, err = teardown_err(td, iid, seen_ids, down)
            ok_td = chk(err is None, iid, f"resource {lbl!r} lacks teardown ({err})", "missing_teardown")
            if ok_td and tdi and gates[iid] not in always_map[tdi]:
                always_map[tdi].append(gates[iid])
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
    cjobs: Sequence[Mapping[str, Any]],
    rev: Mapping[str, Any] | None,
    *,
    crit: Sequence[Mapping[str, Any]] = (),
    limits: Mapping[str, int] = (),
    fencing: bool = False,
    kind_rev: int | None = None,
) -> tuple[State, list[Any], bool, str]:
    effects, item, dirty, prev = [], work.needs["item"], False, work.id
    base = {k: work.needs.get(k, 0) for k in ("drive", "item", "round", "order")} | {"work": work.id}
    fx = {"fence_seq": event.seq} if fencing else {}
    jlim, wlim = ({"pool_limit": limits[s]} if s in limits else {} for s in ("jobs", "workers"))
    desired = []
    for c in cjobs:
        ex = {"node": "check", "check_id": c["id"], "command": c["command"], "host": c["host"], "fp": c["fp"]} | fx
        ex |= jlim | ({"ref": c["ref"]} if c["ref"] else {})
        desired.append((f"{work.id}.check.{c['id']}", JOB, f"Check {item}:{c['id']}: {c['command']}", c["repo"], ex))
    if rev:
        rx = {"node": "review", "criteria": [dict(c) for c in rev["criteria"]], "fp": rev["fp"], "isolated": True} | fx
        desired.append((f"{work.id}.review", rev["role"], f"Review {item} against criteria", None, rx | wlim))
    wanted = {nid for nid, *_ in desired}
    base_kw = dict(ask=work.ask, lane=work.lane, rank=work.rank, priority=work.priority)
    for nid, role, brief, repo, ex in desired:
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
    old_ids = [*(work.needs.get("checks") or ()), *([r] if (r := work.needs.get("review")) else ())]
    for dead in [i for i in old_ids if i not in wanted]:
        if isinstance(dt := state.subjects.get(dead), Task):
            state, e1 = reduce.fence_task(state, event, dt, close="superseded")
            effects, dirty = effects + e1, True
    old_g = work.needs.get("gate") or work.id
    if not fencing or dirty or prev != old_g:
        new_c, new_r = [f"{work.id}.check.{c['id']}" for c in cjobs], (f"{work.id}.review" if rev else None)
        wn = {k: v for k, v in state[work.id].needs.items() if k not in ("checks", "review", "criteria")}
        wn["gate"] = prev
        for k, v in (("checks", new_c), ("review", new_r), ("criteria", list(crit)), ("kind_revision", kind_rev)):
            if v:
                wn[k] = v
        state = state.put(replace(state[work.id], needs=wn))
        if fencing and prev != old_g:
            for t in list(state.of(Task)):
                if old_g in deps(t) and t.id not in (*new_c, new_r):
                    al = [prev if d == old_g else d for d in (t.needs.get("always_after") or ())]
                    na = tuple(prev if d == old_g else d for d in t.after)
                    state = state.put(replace(t, after=na, needs={**t.needs, "always_after": al} if al else t.needs))
    return state, effects, dirty or prev != old_g, prev


def merge_kind(prev: Mapping[str, Any] | None, data: Mapping[str, Any]) -> dict[str, Any]:
    out = {} if prev is None or data.get("replace") else dict(prev.get("fields", {}))
    for k in KIND_KEYS & set(data):
        out.pop(k, None) if data[k] is None else out.__setitem__(k, data[k])
    return out


def drive_rule(
    subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any], *, local: bool = True
) -> str | None:
    target = subjects.get(subject)
    if isinstance(target, Ask) and (not target.open or target.lane is None):
        return f"{subject} is already closed" if not target.open else f"{subject} has no lane yet"
    if not isinstance(target, Ask | Lane):
        return f"{subject} is not a lane or ask"
    lid = target.id if isinstance(target, Lane) else target.lane
    if lid and isinstance(ln := subjects.get(lid), Lane) and ln.stopped is not None:
        return f"{lid} is stopped: {ln.stopped}"
    try:
        compile_drive(data.get("drive"), local=local, subjects=subjects, lane=lid)
    except DriveError as err:
        return str(err)
    return None


def kind_rule(subjects: Mapping[str, Subject], lane_id: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(ln := subjects.get(lane_id), Lane):
        return f"{lane_id} is not a lane"
    if ln.stopped is not None:
        return f"{lane_id} is stopped: {ln.stopped}"
    if not is_name(name := data.get("name")):
        return f"invalid kind name {name!r}"
    if ex := sorted(set(data) - {"name", "replace", "run", "ledger", *KIND_KEYS}):
        return f"unknown kind field(s): {', '.join(ex)}"
    if name not in ln.kinds and not any(data.get(k) is not None for k in KIND_FIELDS):
        return f"kind {name} needs at least one of {', '.join(KIND_FIELDS)}"
    issues, merged = [], merge_kind(ln.kinds.get(name), data)

    def chk(ok: bool, item: str, msg: str, code: str = "schema") -> bool:
        if not ok:
            issues.append((item, code, msg))
        return ok

    if "worker" in merged:
        parse_worker(merged["worker"], f"kinds.{name}", chk)
    resolve_checks(merged, f"kinds.{name}", chk)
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
        clean = {k: v for k, v in spec.items() if k in KIND_KEYS and v is not None}
        prev = kinds.get(name)
        if not prev or prev.get("fields") != clean:
            kinds[name] = {"revision": (prev["revision"] if prev else 0) + 1, "fields": clean}
    state = state.put(replace(lane, kinds=kinds), ask)
    for sp in plan["items"]:
        w = until(*sp["deps"]) if sp["deps"] else OWNER
        work = Task(id=sp["work_id"], wait=w, ask=ask.id, lane=lane.id, rank=lane.rank, after=sp["deps"], **sp["task"])
        state, _, _, _ = sync_nodes(
            state.put(work), event, work, sp["checks"], sp["review"], crit=sp["criteria"], limits=plan["limits"]
        )
    state, more = reduce.schedule(state, event)
    on_wait = reduce.waiting(state, state[ask.id]) | ({state[lane.id].run} if state[lane.id].run else set())
    return state.put(replace(state[ask.id], wait=until(*on_wait) if on_wait else OWNER)), more


@reduce.on("kind.defined")
def define_kind(state: State, event: Event) -> reduce.Result:
    lane: Lane = state[event.subject]
    name, prev = event.data["name"], lane.kinds.get(event.data["name"])
    merged = merge_kind(prev, event.data)
    if prev and prev.get("fields") == merged:
        return state, []
    rev = (prev["revision"] + 1) if prev else 1
    state = state.put(replace(lane, kinds={**lane.kinds, name: {"revision": rev, "fields": merged}}))
    effects, roots = [], set()
    works = [
        t for t in state.of(Task) if t.lane == lane.id and t.needs.get("node") == "work" and t.needs.get("kind") == name
    ]
    for work in sorted(works, key=lambda t: (seq(t.id), t.needs.get("order", 0), t.id)):
        over = work.needs.get("overrides") or {}
        eff = {k: over[k] if k in over else merged[k] for k in KIND_KEYS if k in over or k in merged}
        crit, cjobs, rev_spec = resolve_checks(eff, work.id, lambda *_: True, repo=work.repo)
        state, e1, dirty, gate = sync_nodes(state, event, work, cjobs, rev_spec, crit=crit, fencing=True, kind_rev=rev)
        effects += e1
        if dirty:
            roots.add(gate)
    if roots:
        state, f_eff = reduce.fence_dependents(state, event, roots, reopen=False)
        state, more = reduce.schedule(state, event)
        effects += [*f_eff, *more]
    return state, effects
