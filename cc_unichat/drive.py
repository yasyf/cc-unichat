from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import replace
from typing import Any

from . import doc, hosts, reduce
from .effects import Outcome, executor
from .hosts import BOX, JOB, PROFILES, VALID_REPO, deps, job_errors, latest_run, parse_json, reachable, seq
from .model import OWNER, Ask, Decision, Effect, Event, Lane, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
VERDICT_RE = re.compile(r"```json:ccu-verdict\s*\n(.*?)\n```", re.S)
CARD_FENCE_RE = re.compile(r"```(?:json(?::[\w-]+)?)?\s*\n(.*?)\n```", re.S)
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
VALID_ROLES, FORBIDDEN_REV = TASK_ROLES | {JOB}, frozenset({"owner", "side", "parent", JOB})
TOP_KEYS = frozenset("deliverable kinds items edges limits".split())
LIMIT_KEYS = frozenset(("workers", "jobs", "local"))
WORKER_KEYS = frozenset("role repo effort command host ref".split())
KIND_FIELDS = ("worker", "produces", "criteria", "checks", "verify")
KIND_KEYS = frozenset(
    (*KIND_FIELDS, *"deliverable acceptance resources teardown card max_rework block_successors reviewer_role".split())
)
ITEM_KEYS = KIND_KEYS | frozenset(
    "id brief kind after priority advances pick group repo effort command host ref needs".split()
)
DEFAULT_REWORK, MAX_REWORK, CARD_FAULT_CAP = 2, 5, 3
CARD_BRIEF = (
    "Return a decision card JSON document in your final reply grounded in the upstream evidence "
    '({"title": "...", "blocks": [{"kind": "story", ...}, {"kind": "visual", ...}, '
    '{"kind": "options", "options": [...], "recommended": "...", "reason": "..."}]}). '
    "Include an options block with at least two options and a reason for any recommendation. "
    "Do not post the card yourself; the daemon validates, renders visuals, verifies checks, and posts it."
)
ARTIFACT_KEYS = frozenset("path ref uri digest content text data files format produces media_type".split())
FORBIDDEN_VERIFIER = frozenset(
    "thought_trail reasoning chain_of_thought scratchpad transcript stream earlier_runs progress result session "
    "brief ledger editorial instructions coordinator_notes notes events projection rulings lineage open tasks runs "
    "deliverables advances pick words".split()
)
Chk = Callable[..., bool]
Node = tuple[str, str, str, str | None, dict[str, Any]]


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


def scrub(v: Any, keep: Collection[str] = ()) -> Any:
    if isinstance(v, Mapping):
        return {
            str(k): scrub(x, keep) for k, x in sorted(v.items()) if str(k) in keep or str(k) not in FORBIDDEN_VERIFIER
        }
    return [scrub(x, keep) for x in v] if isinstance(v, list | tuple) else v


def verifier_input(state: State, review_task: Task) -> dict[str, Any]:
    """Build isolated reviewer input: artifact, criteria, and check results only."""
    wid = review_task.needs.get("work") or ""
    work, last = state.subjects.get(wid), latest_run(state, wid)
    if isinstance(work, Task) and isinstance(cd := work.needs.get("card_doc"), Mapping):
        art: Any = scrub(cd, keep={"rulings"})
    else:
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


def parse_card(data: Mapping[str, Any], body: str | None) -> tuple[dict[str, Any] | None, str | None]:
    """Extract and validate a worker-returned decision card document via the shared decide rules."""
    hint = 'return a JSON decision card {"title": ..., "blocks": [...]} with an options block'
    raw: Any = data.get("doc") if isinstance(data.get("doc"), Mapping) else None
    if raw is None and isinstance(body, str) and (txt := body.strip()):
        found, err = [], None
        for cand in (txt, *(m.group(1).strip() for m in CARD_FENCE_RE.finditer(txt))):
            try:
                if isinstance(p := json.loads(cand), Mapping):
                    found.append(p)
            except ValueError as e:
                err = str(e)
        raw = next(
            (p for p in found if "blocks" in p or isinstance(p.get("doc"), Mapping)), found[0] if found else None
        )
        if raw is None:
            return None, f"invalid card JSON ({err}): {hint}" if err else f"missing card JSON: {hint}"
    if not isinstance(raw, Mapping):
        return None, f"missing card JSON: {hint}"
    raw = raw["doc"] if "blocks" not in raw and isinstance(raw.get("doc"), Mapping) else raw
    try:
        doc.check_doc(raw, decide=True, reasons=True)
    except (doc.DocError, TypeError) as err:
        return None, str(err)
    return {k: raw[k] for k in ("title", "blocks", "thread") if k in raw}, None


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


def resolve_checks(
    eff: Mapping[str, Any], loc: str, chk: Chk, *, repo: str | None = None, local: bool = True
) -> list[Node]:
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
                nodes.append((f".check.{cid}", JOB, f"Check {{item}}:{cid}: {cmd}", r, ex))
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
        nodes.append((".review", rrole, "Review {item} against criteria", None, rx))
    chk(not crit or bool(nodes), loc, f"criteria with no check or review on {loc}", "unverified_criteria")
    for cid in crefs:
        chk(cid in seen, loc, f"unknown check {cid!r} in criteria", "unverified_criteria")
    if eff.get("card") is True:
        nodes.append((".card", "card", "Post decision card for {item}", None, {"node": "card", "fp": "card"}))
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
                kinds[name] = dict(spec)
                if "worker" in spec:
                    parse_worker(spec["worker"], loc, chk)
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

    cards, res_checks, specs, gates = [], [], [], {}
    for idx, (iid, e) in enumerate(entries):
        ok_keys(e, ITEM_KEYS, iid)
        chk(bool(brief := text(e.get("brief")) or ""), iid, "brief must be non-empty")
        kspec = kinds[kname] if isinstance(kname := e.get("kind"), str) and kname in kinds else {}
        chk(kname is None or bool(kspec), iid, f"unknown kind {kname!r}")
        eff = {k: e[k] if k in e else kspec[k] for k in KIND_KEYS if k in e or k in kspec}
        if "worker" in eff:
            role, wopts = parse_worker(eff["worker"], iid, chk)
        else:
            chk(False, iid, "missing worker role")
            role, wopts = None, {}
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
        nodes = resolve_checks(eff, iid, chk, repo=repo, local=local)
        chk((raw_card := eff.get("card")) is None or isinstance(raw_card, bool), iid, "card must be bool")
        is_card = raw_card is True
        if is_card:
            cards.append(iid)
        raw_res = eff.get("resources")
        if raw_res is not None and chk(isinstance(raw_res, list | tuple), iid, "resources must be list") and raw_res:
            res_checks.append((iid, list(raw_res), eff.get("teardown")))

        wid = f"task-{base_seq}.{iid}"
        gates[iid] = f"{wid}{nodes[-1][0]}" if nodes else wid
        lim = limits.get("jobs" if role == JOB else "workers")
        needs = bneeds | {"item": iid, "node": "work", "order": idx, "reworks": 0}
        needs |= {"max_rework": mr if ok_mr else DEFAULT_REWORK, "block_successors": bs if ok_bs else True}
        needs |= ({"pool_limit": lim} if lim else {}) | ({"card": True} if is_card else {})
        if role == JOB and text(cmd):
            needs |= {"command": cmd.strip(), "host": hk or BOX} | ({"ref": ref} if ref else {})
        if kspec:
            needs |= {"kind": kname} | ({"overrides": ov} if (ov := {k: e[k] for k in KIND_KEYS if k in e}) else {})
        grp = e.get("group") if isinstance(e.get("group"), str) else None
        tf = {"brief": brief, "needs": needs, "role": role or "", "repo": repo, "effort": effort, "priority": prio}
        tf |= {"group": grp, "advances": str(e.get("advances") or ""), "pick": str(e.get("pick") or "")}
        specs.append({"id": iid, "work_id": wid, "task": tf, "nodes": nodes})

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
            ow, tdi = (td.get("owner"), td.get("item")) if isinstance(td, Mapping) and td else (None, None)
            errs = (
                (ow is None and tdi is None, "needs owner or downstream item"),
                (ow is not None and not text(ow), "teardown.owner blank"),
                (
                    tdi is not None and (not isinstance(tdi, str) or tdi not in seen_ids),
                    f"teardown.item {tdi!r} undefined",
                ),
                (tdi is not None and (tdi == iid or tdi not in down), f"teardown.item {tdi!r} not downstream"),
            )
            bad = next((m for hit, m in errs if hit), None)
            if chk(bad is None, iid, f"resource {lbl!r} lacks teardown ({bad})", "missing_teardown") and tdi:
                always_map[tdi] += [gates[iid]] if gates[iid] not in always_map[tdi] else []
    for iid in cards:
        has_up = bool(prereqs[iid]) or bool(subjects and any(isinstance(subjects.get(d), Task) for d in ext_deps[iid]))
        chk(has_up, iid, f"card {iid!r} requires an upstream item", "unsupported_card")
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
    for nid, (_, role, brief_t, repo, raw_ex) in zip(children, nodes):
        brief = brief_t.format(item=item)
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


def kind_rule(subjects: Mapping[str, Subject], lane_id: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(ln := subjects.get(lane_id), Lane):
        return f"{lane_id} is not a lane"
    if why := reduce.stopped_msg(subjects, lane_id):
        return why
    if not is_name(name := data.get("name")):
        return f"invalid kind name {name!r}"
    if ex := sorted(set(data) - {"name", "replace", "run", "ledger", *KIND_KEYS}):
        return f"unknown kind field(s): {', '.join(ex)}"
    if name not in ln.kinds and not any(data.get(k) is not None for k in KIND_FIELDS):
        return f"kind {name} needs at least one of {', '.join(KIND_FIELDS)}"
    issues, chk = checker()
    merged = merge_kind(ln.kinds.get(name), data)
    if "worker" in merged:
        parse_worker(merged["worker"], f"kinds.{name}", chk)
    chk(merged.get("card") is None or isinstance(merged.get("card"), bool), f"kinds.{name}", "card must be bool")
    if merged.get("card") is True:
        works = (
            t for t in subjects.values() if isinstance(t, Task) and t.lane == lane_id and t.needs.get("kind") == name
        )
        for t in works:
            if (t.needs.get("overrides") or {}).get("card") is not False and not any(
                isinstance(subjects.get(d), Task) for d in deps(t)
            ):
                chk(False, t.needs.get("item", t.id), f"card {t.id!r} requires an upstream item", "unsupported_card")
    resolve_checks(merged, f"kinds.{name}", chk)
    return str(DriveError(issues)) if issues else None


reduce.RULES["drive.started"] = drive_rule
reduce.RULES["kind.defined"] = kind_rule
core_decide_rule = reduce.RULES["decide"]
core_decide = reduce.HANDLERS["decide"]


def card_live(subjects: Mapping[str, Subject], card_id: Any, attempt: Any) -> Task | None:
    c = subjects.get(card_id or "")
    if not (isinstance(c, Task) and c.needs.get("node") == "card" and c.open and c.needs.get("attempt") == attempt):
        return None
    ln = subjects.get(c.lane)
    return None if isinstance(ln, Lane) and ln.stopped is not None else c


def card_stale(subjects: Mapping[str, Subject], e: Effect) -> bool:
    return e.kind == "card.post" and card_live(subjects, e.data.get("card"), e.data.get("attempt")) is None


def card_decide_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if (cid := data.get("card")) is not None:
        if card_live(subjects, cid, data.get("attempt")) is None:
            return None
        if (rep := data.get("replaces")) and not (isinstance(old := subjects.get(rep), Decision) and old.open):
            return core_decide_rule(subjects, subject, {k: v for k, v in data.items() if k != "replaces"})
    return core_decide_rule(subjects, subject, data)


reduce.RULES["decide"] = card_decide_rule


def card_withdrawn(state: State, card: Subject | None) -> bool:
    did = card.needs.get("decision") if isinstance(card, Task) and card.needs.get("node") == "card" else None
    return isinstance(dec := state.subjects.get(did or ""), Decision) and dec.closed is not None


def card_evidence(state: State, work: Task) -> list[Any]:
    def up(uid: str) -> list[str]:
        match state.subjects.get(uid):
            case Task() as t:
                did = t.needs.get("decision") if t.needs.get("node") == "card" else None
                return [*deps(t), *([did] if did else ())]
            case Decision() as d if (c := hosts.decision_card(state, d.id)) is not None:
                return [c.id, *([did] if (did := c.needs.get("decision")) else ())]
            case _:
                return []

    rows: list[Any] = []
    for aid in sorted(reachable(deps(work), up) - {work.id}):
        match state.subjects.get(aid):
            case Task() as t if t.needs.get("node") == "card":
                rows.append(("card", aid, t.outcome, t.needs.get("decision")))
            case Task() as t if t.needs.get("node") == "review":
                rows.append(("review", aid, t.outcome, t.needs.get("advised")))
            case Task() as t:
                last = latest_run(state, aid)
                rows.append(("task", aid, t.outcome, last.result if last else t.why, t.needs.get("advised")))
            case Decision() as d:
                rows.append(("decision", aid, d.answer, d.closed, d.doc))
            case _:
                rows.append(("missing", aid))
    return rows


def card_digest(state: State, work: Subject | None, raw: Mapping[str, Any]) -> str:
    return digest({"doc": raw, "evidence": card_evidence(state, work) if isinstance(work, Task) else []})


def maybe_post_card(state: State, event: Event, card: Task) -> reduce.Result:
    cn = {k: v for k, v in card.needs.items() if k not in reduce.CARD_TRANSIENT}
    if card_withdrawn(state, card):
        return state.put(replace(card, wait=None, outcome="ok", why=None, needs=cn)), []
    work = state.subjects.get(card.needs.get("work") or "")
    if not isinstance(work, Task) or not isinstance(raw := work.needs.get("card_doc"), Mapping):
        return state.put(replace(card, wait=None, outcome="failed", why="missing card document", needs=cn)), []
    dec, cur_dig = state.subjects.get(card.needs.get("decision") or ""), card_digest(state, work, raw)
    changed = cur_dig != card.needs.get("posted_digest")
    if isinstance(dec, Decision) and not changed:
        return state.put(replace(card, wait=None, outcome="ok", why=None, needs=cn)), []
    replaces = dec.id if isinstance(dec, Decision) and dec.open and changed else None
    updated = replace(card, wait=OWNER, outcome=None, why=None, needs=cn | {"attempt": event.seq})
    payload = {"card": card.id, "work": work.id, "ask": card.ask, "lane": card.lane, "doc": raw, "attempt": event.seq}
    return state.put(updated), [Effect("card.post", payload | ({"replaces": replaces} if replaces else {}))]


def card_host_fault(state: State, event: Event) -> reduce.Result:
    if (card := card_live(state.subjects, event.data.get("card"), event.data.get("attempt"))) is None:
        return state, []
    err = str(event.data.get("error") or "card renderer fault")
    faults, reported = int(card.needs.get("host_faults", 0)) + 1, int(card.needs.get("host_reported", 0))
    tell = reported < CARD_FAULT_CAP and (reported == 0 or err != card.needs.get("host_error"))
    cn = {**card.needs, "host_error": err, "host_faults": faults, "host_reported": reported + int(tell)}
    msg = f"Card {card.id} paused on host renderer fault ({err}); pending effect retained for recovery."
    eff = [Effect("operator.tell", {"about": card.id, "lane": card.lane, "text": msg})] if tell else []
    return state.put(replace(card, needs=cn)), eff


@reduce.on("card.failed")
def card_failed(state: State, event: Event) -> reduce.Result:
    if (card := card_live(state.subjects, event.subject, event.data.get("attempt"))) is None:
        return state, []
    err = str(event.data.get("error") or "card check failed")
    fails = [{"id": "card", "kind": "card", "status": "failed", "detail": err}]
    state, effects = reduce.rework_or_fail(state, event, card, err, fails, reworkable=True)
    state, sched = reduce.schedule(state, event)
    state, woken = reduce.settle(state, card.lane, event)
    return state, [*effects, *sched, *woken]


@reduce.on("decide")
def card_decide(state: State, event: Event) -> reduce.Result:
    if (card_id := event.data.get("card")) is None:
        return core_decide(state, event)
    if (card := card_live(state.subjects, card_id, event.data.get("attempt"))) is None:
        return state, []
    cn = {k: v for k, v in card.needs.items() if k not in reduce.CARD_TRANSIENT}
    old_did, ev, rep = card.needs.get("decision"), event, event.data.get("replaces")
    work = state.subjects.get(card.needs.get("work") or "")
    cur_dig, old = card_digest(state, work, event.data["doc"]), state.subjects.get(rep) if rep else None
    effects, fenced, answered = [], [], isinstance(old, Decision) and not old.open
    if (
        not card_withdrawn(state, card)
        and (rep is None or (isinstance(old, Decision) and old.closed is None))
        and not (answered and cur_dig == card.needs.get("posted_digest"))
    ):
        if answered:
            rep, ev = None, replace(event, data={k: v for k, v in event.data.items() if k != "replaces"})
        state, effects = core_decide(state, ev)
        dec_id = rep or f"dec-{event.seq}"
        if old_did and old_did != dec_id:
            state, fenced = reduce.fence_dependents(state, event, (old_did,), reopen=True)
        hist = list(dict.fromkeys([*(card.needs.get("decisions") or ()), dec_id]))
        cn |= {"decision": dec_id, "decisions": hist, "posted_digest": cur_dig}
    state = state.put(replace(card, wait=None, outcome="ok", why=None, needs=cn))
    state, sched = reduce.schedule(state, event)
    state, woken = reduce.settle(state, card.lane, event)
    return state, [*effects, *fenced, *sched, *woken]


@executor("card.post")
async def post_card(id: str, effect: Effect, state: State) -> Outcome | None:
    from . import daemon

    data = effect.data
    card_id, attempt, raw = data["card"], data["attempt"], data["doc"]
    if (card := card_live(state.subjects, card_id, attempt)) is None:
        return None
    if card_withdrawn(state, card):
        return "decide", card.ask, {"doc": raw, "card": card_id, "attempt": attempt}
    replaces = data.get("replaces")
    if replaces and isinstance(old := state.subjects.get(replaces), Decision) and not old.open:
        replaces = None
    decide_data = {"doc": raw, **({"replaces": replaces} if replaces else {})}
    if why := core_decide_rule(state.subjects, card.ask, decide_data):
        return "card.failed", card_id, {"attempt": attempt, "error": why}
    if bad := await daemon.draw_visuals(raw, raise_host=True):
        return "card.failed", card_id, {"attempt": attempt, "error": "\n".join(bad)}
    return "decide", card.ask, decide_data | {"card": card_id, "attempt": attempt}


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
    state, effects, roots = state.put(replace(lane, kinds=kinds)), [], set()
    works = [
        t for t in state.of(Task) if t.lane == lane.id and t.needs.get("node") == "work" and t.needs.get("kind") == name
    ]
    for work in sorted(works, key=lambda t: (seq(t.id), t.needs.get("order", 0), t.id)):
        if card_withdrawn(state, state.subjects.get(f"{work.id}.card")):
            continue
        over = work.needs.get("overrides") or {}
        eff = {k: over[k] if k in over else merged[k] for k in KIND_KEYS if k in over or k in merged}
        if (is_card := eff.get("card") is True) != bool(work.needs.get("card")):
            wn = {k: v for k, v in work.needs.items() if k != "card"} | ({"card": True} if is_card else {})
            state = state.put(work := replace(work, needs=wn))
            if is_card and not work.open and not isinstance(work.needs.get("card_doc"), Mapping):
                state, e0 = reduce.fence_task(state, event, work)
                effects, work = effects + e0, state[work.id]
        nodes = resolve_checks(eff, work.id, lambda *_: True, repo=work.repo)
        state, e1, dirty, gate = sync_nodes(state, event, work, nodes, fencing=True)
        effects += e1
        if dirty:
            roots.add(gate)
    if roots:
        state, f_eff = reduce.fence_dependents(state, event, roots, reopen=False)
        state, more = reduce.schedule(state, event)
        state, settled = reduce.settle(state, lane.id, event)
        effects += [*f_eff, *more, *settled]
    return state, effects
