from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any

from . import doc, reduce
from .hosts import BOX, JOB, PROFILES, VALID_REF, VALID_REPO, deps, latest_run, seq
from .model import OWNER, Ask, Event, Lane, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
VALID_ROLES, FORBIDDEN_REV = TASK_ROLES | {JOB}, frozenset({"owner", "side", "parent", JOB})
TOP_KEYS, LIMIT_KEYS = (
    frozenset("deliverable kinds items edges limits".split()),
    frozenset(("workers", "jobs", "local")),
)
WORKER_KEYS = frozenset("role repo effort command host ref".split())
KIND_FIELDS = ("worker", "produces", "criteria", "checks", "verify")
KIND_KEYS = frozenset(
    (*KIND_FIELDS, "deliverable", "acceptance", "resources", "teardown", "card", "max_rework", "block_successors")
) | frozenset(("reviewer_role",))
ITEM_KEYS = KIND_KEYS | frozenset(
    "id brief kind after priority advances pick group repo effort command host ref needs research doc".split()
)
CARD_WORDS, DEFAULT_REWORK, MAX_REWORK = frozenset(("card", "decision", "decision_card")), 2, 5
VERDICT_RE = re.compile(r"```json:ccu-verdict\s*\n(.*?)\n```", re.S)
ARTIFACT_KEYS = frozenset("path ref uri digest content text data files format produces media_type".split())
FORBIDDEN_VERIFIER = frozenset(
    "thought_trail reasoning chain_of_thought scratchpad transcript stream earlier_runs progress result session "
    "brief ledger editorial instructions coordinator_notes notes events projection rulings lineage open tasks runs "
    "deliverables advances pick words".split()
)
Bad = Callable[[str, str, str], None]


class DriveError(ValueError):
    """Raised when a drive definition fails validation before any state is written."""

    def __init__(self, issues: Sequence[tuple[str, str, str]]) -> None:
        self.issues = tuple(issues)
        super().__init__("drive preflight failed:\n" + "\n".join(f"- [{i}] ({c}): {m}" for i, c, m in self.issues))


def text(v: Any) -> str | None:
    return v.strip() if isinstance(v, str) and v.strip() else None


def canonical(v: Any) -> Any:
    if isinstance(v, Mapping):
        return {str(k): canonical(x) for k, x in sorted(v.items(), key=lambda kv: str(kv[0]))}
    return [canonical(x) for x in v] if isinstance(v, list | tuple) else v


def digest(v: Any) -> str:
    return hashlib.sha256(json.dumps(canonical(v), sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]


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
    art = (
        ({str(k): scrub(v) for k, v in raw.items() if str(k) in ARTIFACT_KEYS} or scrub(raw))
        if isinstance(raw, Mapping)
        else raw
    )
    chks = [
        {
            "id": c.needs.get("check_id", c.id),
            "outcome": c.outcome,
            "result": r.result if (r := latest_run(state, cid)) else c.why,
        }
        for cid in ((work.needs.get("checks") or ()) if isinstance(work, Task) else ())
        if isinstance(c := state.subjects.get(cid), Task)
    ]
    fmt = {"passed": True, "criteria": {"<id>": {"passed": True, "evidence": "<concrete evidence>"}}}
    return {
        "artifact": art,
        "criteria": scrub(canonical(review_task.needs.get("criteria") or [])),
        "verdict_format": fmt,
    } | ({"checks": chks} if chks else {})


def evaluate_verdict(
    review_task: Task, data: Mapping[str, Any], body: str | None
) -> tuple[bool, bool, str, list[dict[str, Any]]]:
    """Validate structured independent reviewer verdict; never treat plain text as passing."""

    def row(cid: str, st: str, detail: str) -> dict[str, Any]:
        return {"id": cid, "kind": "review", "status": st, "detail": detail}

    verdict = data.get("verdict") if isinstance(data.get("verdict"), Mapping) else None
    if verdict is None and body:
        try:
            p = json.loads(m.group(1).strip() if (m := VERDICT_RE.search(body)) else body.strip())
            verdict = (
                p if isinstance(p, Mapping) and (isinstance(p.get("criteria"), Mapping) or "passed" in p) else None
            )
        except ValueError:
            pass
    criteria = review_task.needs.get("criteria") or ()
    if not isinstance(verdict, Mapping):
        msg = f"missing verdict for {', '.join(c['id'] for c in criteria) or 'review'}"
        return False, False, msg, [row("review", "missing_evidence", msg)]
    got, fails, miss = verdict.get("criteria") if isinstance(verdict.get("criteria"), Mapping) else {}, [], False
    for c in criteria:
        cid, e = c["id"], got.get(c["id"])
        if not isinstance(e, Mapping) or type(e.get("passed")) is not bool:
            fails.append(row(cid, "missing_evidence", f"missing verdict {cid}"))
            miss = True
        elif not isinstance(ev := e.get("evidence"), str) or len(ev.strip().split()) < 2:
            fails.append(row(cid, "missing_evidence", f"missing evidence {cid}"))
            miss = True
        elif not e["passed"]:
            fails.append(row(cid, "failed", ev.strip()))
    if not criteria:
        ev = str(verdict.get("summary") or verdict.get("evidence") or "").strip()
        if type(verdict.get("passed")) is not bool or (verdict["passed"] and len(ev.split()) < 2):
            return False, False, "missing review verdict", [row("review", "missing_evidence", "missing review verdict")]
        if not verdict["passed"]:
            fails.append(row("review", "failed", ev or "review rejected"))
    elif not fails and verdict.get("passed") is False:
        fails.append(row("review", "failed", str(verdict.get("summary") or "rejected")))
    if not fails:
        return True, False, str(verdict.get("summary") or "review passed"), []
    return False, not miss, "; ".join(f"{f['id']} ({f['status']}): {f['detail']}" for f in fails)[:500], fails


def check_job_opts(loc: str, bad: Bad, cmd: Any, hk: Any, repo: Any, ref: Any, local: bool) -> bool:
    before = []
    if not text(cmd):
        before.append("job requires command")
    if hk is not None and hk not in (BOX, "local") or (not local and hk == "local"):
        before.append(f"invalid job host {hk!r}")
    if repo is not None and (not isinstance(repo, str) or not VALID_REPO.fullmatch(repo)):
        before.append(f"invalid repo {repo!r}")
    if ref is not None and (not isinstance(ref, str) or not VALID_REF.fullmatch(ref)):
        before.append(f"invalid ref {ref!r}")
    for msg in before:
        bad(loc, "schema", msg)
    return not before


def parse_worker(raw: Any, loc: str, bad: Bad) -> tuple[str | None, dict[str, Any]]:
    if isinstance(raw, str):
        role, opts = raw.strip(), {}
    elif isinstance(raw, Mapping):
        if ex := sorted(set(raw) - WORKER_KEYS):
            bad(loc, "schema", f"unknown worker field {ex[0]!r}")
        role, opts = text(raw.get("role")) or "", {k: v for k, v in raw.items() if k != "role"}
    else:
        return bad(loc, "schema", "worker must be a role string or object") or (None, {})
    if role not in VALID_ROLES:
        hint = "; mark cards with card: true" if role == "card" else ""
        return bad(loc, "schema", f"unknown worker role {role!r}{hint}") or (None, opts)
    return role, opts


def resolve_checks(
    eff: Mapping[str, Any], loc: str, bad: Bad, *, repo: str | None = None, local: bool = True
) -> tuple[list[dict[str, str]], list[dict[str, Any]], dict[str, Any] | None]:
    crit, crefs = [], []
    if isinstance(raw_c := eff.get("criteria"), str):
        crit.append({"id": "c1", "text": t}) if (t := text(raw_c)) else bad(loc, "schema", "blank criteria")
    elif isinstance(raw_c, list | tuple):
        for i, e in enumerate(raw_c, 1):
            if isinstance(e, Mapping) and e:
                txt = text(e.get("text") or e.get("criterion") or e.get("summary")) or json.dumps(canonical(e))
                crit.append({"id": text(e.get("id")) or f"c{i}", "text": txt})
                crefs.extend([r] if (r := text(e.get("check"))) else ())
            elif t := text(e):
                crit.append({"id": f"c{i}", "text": t})
            else:
                bad(loc, "schema", f"invalid criteria[{i - 1}]")
    elif isinstance(raw_c, Mapping):
        for k, v in sorted(raw_c.items()):
            crit.append({"id": str(k), "text": t}) if (t := text(v)) else bad(loc, "schema", f"invalid criteria.{k}")
    elif raw_c is not None:
        bad(loc, "schema", "criteria must be string, list, or mapping")
    if (acc := eff.get("acceptance")) is not None:
        if isinstance(acc, list | tuple) and all(text(x) for x in acc):
            crit.extend({"id": f"c{i}", "text": x.strip()} for i, x in enumerate(acc, len(crit) + 1))
        else:
            bad(loc, "schema", "acceptance must be non-empty strings")

    prod = eff.get("produces") if eff.get("produces") is not None else eff.get("deliverable")
    raw, verify, rrole = eff.get("checks"), eff.get("verify"), str(eff.get("reviewer_role") or "review")
    jobs, jud, seen, want_rev, entries = [], [], set(), False, []
    if isinstance(raw, list | tuple):
        entries = [(None, e) for e in raw]
    elif isinstance(raw, Mapping) and any(k in raw for k in ("deterministic", "judgment")):
        det, rj = raw.get("deterministic") or (), raw.get("judgment") or ()
        if not (isinstance(det, list | tuple) and isinstance(rj, list | tuple)):
            bad(loc, "schema", "checks.deterministic and checks.judgment must be lists")
        else:
            entries = [(None, e) for e in det]
            for i, j in enumerate(rj, 1):
                t = (
                    text(j)
                    if isinstance(j, str)
                    else text(j.get("criterion") or j.get("text"))
                    if isinstance(j, Mapping)
                    else None
                )
                jid = (text(j.get("id")) if isinstance(j, Mapping) else None) or f"j{i}"
                if t:
                    jud.append({"id": jid, "text": t})
                    want_rev = True
                else:
                    bad(loc, "schema", f"invalid checks.judgment[{i - 1}]")
        rrole = rr if isinstance(rr := raw.get("reviewer_role"), str) else rrole
    elif isinstance(raw, Mapping):
        entries = [(str(k), v) for k, v in raw.items()]
    elif raw is not None:
        bad(loc, "schema", "checks must be list or mapping")

    for i, (key, e) in enumerate(entries):
        e = {"command": e} if isinstance(e, str) and text(e) else ({} if isinstance(e, str) else e)
        if not isinstance(e, Mapping) or not (set(e) - {"id"}):
            bad(loc, "schema", f"empty check[{i}]")
            continue
        cid = key or text(e.get("id")) or f"check-{i + 1}"
        if e.get("kind") in ("doc", "record"):
            bad(loc, "schema", f"obsolete check kind {e['kind']!r}; use check job or independent review")
        elif (cmd := text(e.get("command"))) is not None:
            hk, r, ref = e.get("host"), e.get("repo", repo), e.get("ref")
            if not (isinstance(cid, str) and NAME_RE.fullmatch(cid)) or cid in seen:
                bad(loc, "schema", f"invalid or duplicate check id {cid!r}")
            elif check_job_opts(loc, bad, cmd, hk, r, ref, local):
                seen.add(cid)
                fp = digest({"id": cid, "command": cmd, "host": hk or BOX, "repo": r, "ref": ref, "produces": prod})
                jobs.append({"id": cid, "command": cmd, "host": hk or BOX, "repo": r, "ref": ref, "fp": fp})
        elif e.get("kind") in ("review", "verify", "judgment") or e.get("mode") == "verify":
            want_rev = True
            seen.add(cid)
            if t := text(e.get("criterion") or e.get("text") or e.get("summary")):
                jud.append({"id": cid, "text": t})
        else:
            bad(loc, "schema", f"check {cid!r} requires command or review mode")

    if isinstance(verify, bool):
        want_rev |= verify
    elif rv := text(verify):
        want_rev, rrole = True, rv
    elif isinstance(verify, Mapping) and verify:
        want_rev, rrole = (
            True,
            rr if isinstance(rr := verify.get("role") or verify.get("reviewer_role"), str) else rrole,
        )
    elif verify is not None:
        bad(loc, "schema", "verify must be bool, role string, or mapping")

    review = None
    if want_rev:
        if rrole not in PROFILES["role"] or rrole in FORBIDDEN_REV:
            bad(loc, "schema", f"invalid reviewer_role {rrole!r}")
        else:
            rc = tuple(jud or crit)
            review = {
                "role": rrole,
                "criteria": rc,
                "fp": digest({"role": rrole, "criteria": rc, "produces": prod, "verify": verify}),
            }
    if crit and not (jobs or review):
        bad(loc, "unverified_criteria", f"criteria with no check or review on {loc}")
    for cid in crefs:
        if cid not in seen:
            bad(loc, "unverified_criteria", f"unknown check {cid!r} in criteria on {loc}")
    return crit, jobs, review


def reachable(start: str, adj: Mapping[str, Sequence[str]]) -> set[str]:
    seen, stack = set(), list(adj.get(start, ()))
    while stack:
        if (cur := stack.pop()) not in seen:
            seen.add(cur)
            stack.extend(adj.get(cur, ()))
    return seen


def find_cycles(nodes: Sequence[str], adj: Mapping[str, Sequence[str]]) -> list[list[str]]:
    color, path, found, seen = {}, [], [], set()

    def dfs(u: str) -> None:
        color[u] = 1
        path.append(u)
        for v in adj.get(u, ()):
            if color.get(v, 0) == 1 and (k := frozenset((c := [*path[path.index(v) :], v])[:-1])) not in seen:
                seen.add(k)
                found.append(c)
            elif color.get(v, 0) == 0:
                dfs(v)
        path.pop()
        color[u] = 2

    for n in nodes:
        if color.get(n, 0) == 0:
            dfs(n)
    return found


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

    def bad(item: str, code: str, msg: str) -> None:
        issues.append((item, code, msg))

    if not isinstance(raw, Mapping):
        raise DriveError([("drive", "schema", "drive must be an object with deliverable and items")])
    if ex := sorted(set(raw) - TOP_KEYS):
        bad("drive", "schema", f"unknown field(s): {', '.join(ex)}")
    for req in ("deliverable", "items"):
        if req not in raw:
            bad(req, "schema", f"missing required field {req!r}")
    deliverable = text(raw.get("deliverable")) or ""
    if "deliverable" in raw and not deliverable:
        bad("deliverable", "schema", "deliverable must be non-empty")

    limits: dict[str, int] = {}
    if isinstance(rl := raw.get("limits"), Mapping):
        if ex := sorted(set(rl) - LIMIT_KEYS):
            bad("limits", "schema", f"unknown limit(s): {', '.join(ex)}")
        for k in LIMIT_KEYS & set(rl):
            limits.__setitem__(k, v) if type(v := rl[k]) is int and v >= 1 else bad(
                f"limits.{k}", "schema", f"limits.{k} must be int >= 1"
            )
    elif "limits" in raw:
        bad("limits", "schema", "limits must be an object")

    ln = subjects.get(lane) if lane and subjects else None
    kinds = {k: dict(v.get("fields", v)) for k, v in ln.kinds.items()} if isinstance(ln, Lane) else {}
    kworkers: dict[str, tuple[str | None, dict[str, Any]]] = {}
    if isinstance(rk := raw.get("kinds"), Mapping):
        for name, spec in rk.items():
            loc = f"kinds.{name}"
            if not (isinstance(name, str) and NAME_RE.fullmatch(name)):
                bad(loc, "schema", f"invalid kind name {name!r}")
            elif not isinstance(spec, Mapping) or not spec:
                bad(loc, "schema", f"kind {name!r} must be a non-empty object")
            else:
                if ex := sorted(set(spec) - KIND_KEYS):
                    bad(loc, "schema", f"unknown field(s): {', '.join(ex)}")
                if "worker" in spec:
                    kworkers[name] = parse_worker(spec["worker"], loc, bad)
                kinds[name] = dict(spec)
    elif "kinds" in raw:
        bad("kinds", "schema", "kinds must be an object")
    for name, spec in kinds.items():
        if name not in kworkers and "worker" in spec:
            kworkers[name] = parse_worker(spec["worker"], f"kinds.{name}", bad)

    raw_items = raw.get("items")
    if "items" in raw and (not isinstance(raw_items, list | tuple) or not raw_items):
        bad("items", "schema", "items must be a non-empty list")
    entries, seen_ids = [], set()
    for i, e in enumerate(raw_items if isinstance(raw_items, list | tuple) else ()):
        if not isinstance(e, Mapping):
            bad(f"items[{i}]", "schema", "item must be an object")
        elif not (isinstance(iid := text(e.get("id")), str) and NAME_RE.fullmatch(iid)):
            bad(f"items[{i}]", "schema", f"invalid item id {e.get('id')!r}")
        elif iid in seen_ids:
            bad(iid, "schema", f"duplicate item id {iid!r}")
        else:
            seen_ids.add(iid)
            entries.append((iid, e))

    prereqs, ext_deps, succs = ({i: [] for i, _ in entries} for _ in range(3))

    def add_edge(src: str, dst: str, loc: str) -> None:
        if dst not in seen_ids:
            bad(loc, "unknown_endpoint", f"unknown target {dst!r}")
        if src in seen_ids:
            if dst in seen_ids and src not in prereqs[dst]:
                prereqs[dst].append(src)
                succs[src].append(dst)
        elif subjects is not None and src in subjects:
            if why := reduce.valid_deps(subjects, lane, [src]):
                bad(loc, "unknown_endpoint", why)
            elif dst in seen_ids and src not in ext_deps[dst]:
                ext_deps[dst].append(src)
        else:
            bad(loc, "unknown_endpoint", f"unknown source {src!r}")

    if isinstance(re_list := raw.get("edges"), list | tuple):
        for i, edge in enumerate(re_list):
            if (
                not isinstance(edge, Mapping)
                or set(edge) != {"from", "to"}
                or not ((s := text(edge.get("from"))) and (d := text(edge.get("to"))))
            ):
                bad(f"edges[{i}]", "schema", "edge must be {'from': ID, 'to': ID}")
            else:
                add_edge(s, d, f"edges[{i}]")
    elif "edges" in raw:
        bad("edges", "schema", "edges must be a list")

    for iid, e in entries:
        if "after" in e:
            if isinstance(af := e["after"], list | tuple) and all(text(d) for d in af):
                for dep in af:
                    add_edge(dep.strip(), iid, iid)
            else:
                bad(iid, "schema", "after must be a list of item ids")
    for cyc in find_cycles([i for i, _ in entries], succs):
        bad(cyc[0], "cycle", f"dependency cycle: {' -> '.join(cyc)}")

    roles, cards, res_checks, specs, gates = {}, [], [], [], {}
    for idx, (iid, e) in enumerate(entries):
        if ex := sorted(set(e) - ITEM_KEYS):
            bad(iid, "schema", f"unknown field(s): {', '.join(ex)}")
        if not (brief := text(e.get("brief")) or ""):
            bad(iid, "schema", "brief must be non-empty")
        kspec = kinds[kname] if isinstance(kname := e.get("kind"), str) and kname in kinds else {}
        if kname is not None and not kspec:
            bad(iid, "schema", f"unknown kind {kname!r}")
        eff = {k: e[k] if k in e else kspec[k] for k in KIND_KEYS if k in e or k in kspec}
        role, wopts = (
            parse_worker(e["worker"], iid, bad)
            if "worker" in e
            else kworkers[kname]
            if isinstance(kname, str) and kname in kworkers
            else (bad(iid, "schema", "missing worker role") or (None, {}))
        )
        if role:
            roles[iid] = role
        prio = e.get("priority", 0)
        if type(prio) is not int:
            bad(iid, "schema", "priority must be int")
            prio = 0
        bneeds = dict(rn) if isinstance(rn := e.get("needs"), Mapping) else {}
        if rn is not None and not isinstance(rn, Mapping):
            bad(iid, "schema", "needs must be an object")
        repo, effort = e.get("repo", wopts.get("repo")), e.get("effort", wopts.get("effort"))
        cmd, hk, ref = (e.get(k, wopts.get(k, bneeds.get(k))) for k in ("command", "host", "ref"))
        if effort is not None and effort not in ("high", "xhigh"):
            bad(iid, "schema", f"invalid effort {effort!r}")
        if role == JOB:
            check_job_opts(iid, bad, cmd, hk, repo, ref, local)
        else:
            if repo is not None and (not isinstance(repo, str) or not VALID_REPO.fullmatch(repo)):
                bad(iid, "schema", f"invalid repo {repo!r}")
            if role == "implement" and not repo:
                bad(iid, "schema", "implement worker requires repo")
        rc = eff.get("checks")
        mr = eff.get("max_rework", rc.get("max_rework", DEFAULT_REWORK) if isinstance(rc, Mapping) else DEFAULT_REWORK)
        if type(mr) is not int or not 0 <= mr <= MAX_REWORK:
            bad(iid, "schema", f"max_rework must be 0..{MAX_REWORK}")
            mr = DEFAULT_REWORK
        bs = eff.get("block_successors", rc.get("block_successors", True) if isinstance(rc, Mapping) else True)
        if not isinstance(bs, bool):
            bad(iid, "schema", "block_successors must be bool")
            bs = True
        crit, cjobs, rev = resolve_checks(eff, iid, bad, repo=repo, local=local)
        if "doc" in e:
            if not isinstance(rd := e["doc"], Mapping):
                bad(iid, "schema", "card doc must be an object")
            else:
                try:
                    if not (doc.Doc.of(rd).options and doc.check_options(rd, reasons=True) is None):
                        bad(iid, "schema", "card doc requires options")
                except (doc.DocError, TypeError) as err:
                    bad(iid, "schema", f"invalid card doc: {err}")
        prod = eff.get("produces") if eff.get("produces") is not None else eff.get("deliverable")
        if (raw_card := eff.get("card")) is not None and not isinstance(raw_card, bool):
            bad(iid, "schema", "card must be bool")
        cprod = (isinstance(prod, str) and prod.strip().lower() in CARD_WORDS) or (
            isinstance(prod, Mapping) and str(prod.get("kind") or prod.get("type") or "").lower() in CARD_WORDS
        )
        is_card = bool(raw_card) or cprod or "doc" in e
        if "research" in e and not (isinstance(rs := e["research"], list | tuple) and all(text(r) for r in rs)):
            bad(iid, "schema", "research must be non-empty strings")
            refs: list[str] = []
        else:
            refs = [r.strip() for r in e.get("research", ())]
        if is_card:
            cards.append((iid, refs))
        if (raw_res := eff.get("resources")) is not None:
            if not isinstance(raw_res, list | tuple):
                bad(iid, "schema", "resources must be a list")
            elif raw_res:
                res_checks.append((iid, list(raw_res), eff.get("teardown")))

        wid, cids = f"task-{base_seq}.{iid}", [f"task-{base_seq}.{iid}.check.{c['id']}" for c in cjobs]
        rid = f"{wid}.review" if rev else None
        gid = gates[iid] = rid or (cids[-1] if cids else wid)
        opt = {
            "checks": cids or None,
            "review": rid,
            "produces": canonical(prod) if prod is not None else None,
            "criteria": crit or None,
            "pool_limit": limits.get("jobs" if role == JOB else "workers"),
            "resources": raw_res,
            "teardown": eff.get("teardown"),
            "card": True if is_card else None,
            "research": refs or None,
            "doc": e.get("doc"),
        }
        needs = bneeds | {
            "drive": base_seq,
            "item": iid,
            "node": "work",
            "order": idx,
            "max_rework": mr,
            "block_successors": bs,
            "round": 0,
            "reworks": 0,
            "gate": gid,
        }
        needs |= {k: v for k, v in opt.items() if v is not None}
        if role == JOB and text(cmd):
            needs |= {"command": cmd.strip(), "host": hk or BOX} | ({"ref": ref} if ref else {})
        if kspec:
            needs |= {"kind": kname} | ({"overrides": ov} if (ov := {k: e[k] for k in KIND_KEYS if k in e}) else {})
        tfields = {
            "brief": brief,
            "needs": needs,
            "role": role or "",
            "repo": repo,
            "effort": effort,
            "priority": prio,
            "group": e.get("group") if isinstance(e.get("group"), str) else None,
            "advances": str(e.get("advances") or ""),
            "pick": str(e.get("pick") or ""),
        }
        specs.append({"id": iid, "work_id": wid, "gate_id": gid, "task": tfields, "checks": cjobs, "review": rev})

    always_map: dict[str, list[str]] = {i: [] for i, _ in entries}
    for iid, rlist, itd in res_checks:
        down = reachable(iid, succs)
        for i, res in enumerate(rlist):
            if not (text(res) or (isinstance(res, Mapping) and res)):
                bad(iid, "schema", f"resources[{i}] is empty")
                continue
            td = res["teardown"] if isinstance(res, Mapping) and "teardown" in res else itd
            lbl = res.strip() if isinstance(res, str) else str(res.get("name") or res.get("kind") or f"resources[{i}]")
            if text(td):
                continue
            ow, tdi = (td.get("owner"), td.get("item")) if isinstance(td, Mapping) and td else (None, None)
            err = (
                "must name teardown owner or downstream item"
                if not isinstance(td, Mapping) or not td or (ow is None and tdi is None)
                else "teardown.owner must be non-empty"
                if ow is not None and not text(ow)
                else f"teardown.item {tdi!r} is not defined"
                if tdi is not None and (not isinstance(tdi, str) or tdi not in seen_ids)
                else f"teardown.item {tdi!r} must be downstream of {iid!r}"
                if tdi is not None and (tdi == iid or tdi not in down)
                else None
            )
            if err:
                bad(iid, "missing_teardown", f"resource {lbl!r} lacks teardown ({err})")
            elif tdi and gates[iid] not in always_map[tdi]:
                always_map[tdi].append(gates[iid])

    for iid, refs in cards:
        if not refs and not any(roles.get(a) == "research" for a in reachable(iid, prereqs)):
            bad(iid, "unsupported_card", f"card {iid!r} has no supporting research")
    if issues:
        raise DriveError(issues)

    for sp in specs:
        iid, always = sp["id"], tuple(always_map[sp["id"]])
        sp["deps"] = tuple(dict.fromkeys([*(gates[d] for d in prereqs[iid]), *ext_deps[iid], *always]))
        if always:
            sp["task"] = {**sp["task"], "needs": {**sp["task"]["needs"], "always_after": list(always)}}
    gen0 = [sp["id"] for sp in specs if not sp["deps"] and sp["task"]["role"] in TASK_ROLES]
    return {"deliverable": deliverable, "kinds": kinds, "items": specs, "first_generation": gen0, "limits": limits}


def sync_nodes(
    state: State,
    event: Event,
    work: Task,
    cjobs: Sequence[Mapping[str, Any]],
    rev: Mapping[str, Any] | None,
    *,
    limits: Mapping[str, int] = (),
    fencing: bool = False,
) -> tuple[State, list[Any], bool, str]:
    effects, item, dirty, prev = [], work.needs["item"], False, work.id
    base = {k: work.needs.get(k, 0) for k in ("drive", "item", "round", "order")} | {"work": work.id}
    f_ex = {"fence_seq": event.seq} if fencing else {}
    jlim = {"pool_limit": limits["jobs"]} if "jobs" in limits else {}
    wlim = {"pool_limit": limits["workers"]} if "workers" in limits else {}
    desired: list[tuple[str, str, str, str | None, dict[str, Any]]] = [
        (
            f"{work.id}.check.{cj['id']}",
            JOB,
            f"Check {item}:{cj['id']}: {cj['command']}",
            cj["repo"],
            {"node": "check", "check_id": cj["id"], "command": cj["command"], "host": cj["host"], "fp": cj["fp"]}
            | ({"ref": cj["ref"]} if cj["ref"] else {})
            | f_ex
            | jlim,
        )
        for cj in cjobs
    ]
    if rev:
        desired.append(
            (
                f"{work.id}.review",
                rev["role"],
                f"Review {item} against criteria",
                None,
                {"node": "review", "criteria": [dict(c) for c in rev["criteria"]], "fp": rev["fp"], "isolated": True}
                | f_ex
                | wlim,
            )
        )
    wanted = {nid for nid, *_ in desired}
    for nid, role, brief, repo, ex in desired:
        cur = state.subjects.get(nid)
        if not (isinstance(cur, Task) and cur.needs.get("fp") == ex["fp"] and cur.after == (prev,) and not dirty):
            dirty = True
            if isinstance(cur, Task):
                state, e1 = reduce.fence_task(state, event, cur, after=(prev,))
                effects += e1
                state = state.put(
                    replace(state[nid], role=role, repo=repo, brief=brief, needs={**state[nid].needs, **ex})
                )
            else:
                w = until(prev) if state[prev].open else OWNER
                state = state.put(
                    Task(
                        id=nid,
                        wait=w,
                        ask=work.ask,
                        lane=work.lane,
                        rank=work.rank,
                        role=role,
                        repo=repo,
                        brief=brief,
                        after=(prev,),
                        priority=work.priority,
                        needs=base | ex,
                    )
                )
        prev = nid
    old_ids = [*(work.needs.get("checks") or ()), *([r] if (r := work.needs.get("review")) else ())]
    for dead in [i for i in old_ids if i not in wanted]:
        if isinstance(dt := state.subjects.get(dead), Task):
            state, e1 = reduce.fence_task(state, event, dt, close="superseded")
            effects, dirty = effects + e1, True
    return state, effects, dirty, prev


def kind_rec(name: str, fields: Mapping[str, Any], rev: int) -> dict[str, Any]:
    clean = canonical({k: v for k, v in fields.items() if k in KIND_KEYS and v is not None})
    return {"name": name, "revision": rev, "fields": clean, "digest": digest(clean)}


def merge_kind(prev: Mapping[str, Any] | None, data: Mapping[str, Any]) -> dict[str, Any]:
    out = {} if prev is None or data.get("replace") else dict(prev.get("fields", {}))
    for k in KIND_KEYS:
        if k in data:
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
    if lid and isinstance(ln := subjects.get(lid), Lane) and getattr(ln, "stopped", None) is not None:
        return f"{lid} is stopped: {ln.stopped}"
    try:
        compile_drive(data.get("drive"), local=local, subjects=subjects, lane=lid)
    except DriveError as err:
        return str(err)
    return None


def kind_rule(subjects: Mapping[str, Subject], lane_id: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(ln := subjects.get(lane_id), Lane):
        return f"{lane_id} is not a lane"
    if getattr(ln, "stopped", None) is not None:
        return f"{lane_id} is stopped: {ln.stopped}"
    if not (isinstance(name := data.get("name"), str) and NAME_RE.fullmatch(name)):
        return f"invalid kind name {name!r}"
    if ex := sorted(set(data) - {"name", "replace", "run", "ledger", *KIND_KEYS}):
        return f"unknown kind field(s): {', '.join(ex)}"
    if name not in ln.kinds and not any(data.get(k) is not None for k in KIND_FIELDS):
        return f"kind {name} needs at least one of {', '.join(KIND_FIELDS)}"
    issues, merged = [], merge_kind(ln.kinds.get(name), data)

    def bad(item: str, code: str, msg: str) -> None:
        issues.append((item, code, msg))

    if "worker" in merged:
        parse_worker(merged["worker"], f"kinds.{name}", bad)
    resolve_checks(merged, f"kinds.{name}", bad)
    return str(DriveError(issues)) if issues else None


reduce.RULES["drive.started"] = drive_rule
reduce.RULES["kind.defined"] = kind_rule


@reduce.on("drive.started")
def start_drive(state: State, event: Event) -> reduce.Result:
    target = state[event.subject]
    lane = target if isinstance(target, Lane) else state[target.lane]
    plan = compile_drive(event.data["drive"], subjects=state.subjects, lane=lane.id, base_seq=event.seq)
    aid = f"ask-{event.seq}"
    ask = (
        Ask(id=aid, wait=OWNER, words=plan["deliverable"], source=aid, lane=lane.id, deliverable=plan["deliverable"])
        if isinstance(target, Lane)
        else replace(target, deliverable=plan["deliverable"])
    )
    kinds = dict(lane.kinds)
    for name, spec in plan["kinds"].items():
        prev = kinds.get(name)
        rec = kind_rec(name, spec, (prev["revision"] if prev else 0) + 1)
        if not prev or prev["digest"] != rec["digest"]:
            kinds[name] = rec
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
    name, prev = event.data["name"], lane.kinds.get(event.data["name"])
    merged = merge_kind(prev, event.data)
    rec = kind_rec(name, merged, (prev["revision"] + 1) if prev else 1)
    if prev and prev["digest"] == rec["digest"]:
        return state, []
    state, effects, roots = state.put(replace(lane, kinds={**lane.kinds, name: rec})), [], set()
    works = [
        t for t in state.of(Task) if t.lane == lane.id and t.needs.get("node") == "work" and t.needs.get("kind") == name
    ]
    for work in sorted(works, key=lambda t: (seq(t.id), t.needs.get("order", 0), t.id)):
        over = work.needs.get("overrides") or {}
        eff = {k: over[k] if k in over else merged[k] for k in KIND_KEYS if k in over or k in merged}
        crit, cjobs, rev = resolve_checks(eff, work.id, lambda *_: None, repo=work.repo)
        old_g = work.needs.get("gate") or work.id
        state, e1, dirty, new_g = sync_nodes(state, event, work, cjobs, rev, fencing=True)
        effects += e1
        if dirty or new_g != old_g:
            new_c, new_r = [f"{work.id}.check.{c['id']}" for c in cjobs], (f"{work.id}.review" if rev else None)
            wn = {k: v for k, v in work.needs.items() if k not in ("checks", "review")}
            wn |= {"gate": new_g, "kind_revision": rec["revision"]} | ({"checks": new_c} if new_c else {})
            wn |= ({"review": new_r} if new_r else {}) | ({"criteria": crit} if crit else {})
            state = state.put(replace(work, needs=wn))
            if new_g != old_g:
                for t in list(state.of(Task)):
                    if old_g in deps(t) and t.id not in (*new_c, new_r):
                        al = [new_g if d == old_g else d for d in (t.needs.get("always_after") or ())]
                        na = tuple(new_g if d == old_g else d for d in t.after)
                        state = state.put(
                            replace(t, after=na, needs={**t.needs, "always_after": al} if al else t.needs)
                        )
            roots.add(new_g)
    if roots:
        state, f_eff = reduce.fence_dependents(state, event, roots, reopen=False)
        state, more = reduce.schedule(state, event)
        effects += [*f_eff, *more]
    return state, effects
