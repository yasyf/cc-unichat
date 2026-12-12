from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any

from . import doc, reduce
from .changes import Change
from .hosts import BOX, JOB, PROFILES, VALID_REF, VALID_REPO, deps, latest_run, parse_json, seq
from .model import OWNER, Ask, Event, Lane, Run, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
VALID_ROLES, FORBIDDEN_REV = TASK_ROLES | {JOB}, frozenset({"owner", "side", "parent", JOB})
TOP_KEYS, LIMIT_KEYS = (
    frozenset("deliverable kinds items edges limits".split()),
    frozenset(("workers", "jobs", "local")),
)
WORKER_KEYS = frozenset("role repo effort command host ref".split())
KIND_FIELDS = ("worker", "produces", "criteria", "checks", "verify")
KIND_KEYS = frozenset((*KIND_FIELDS, "deliverable", "acceptance", "resources", "teardown", "card", "max_rework")) | {
    "block_successors",
    "reviewer_role",
}
ITEM_KEYS = KIND_KEYS | frozenset(
    "id brief kind after priority advances pick group repo effort command host ref needs research doc".split()
)
CARD_WORDS, DEFAULT_REWORK, MAX_REWORK = frozenset(("card", "decision", "decision_card")), 2, 5
VERDICT_RE = re.compile(r"```json:ccu-verdict\s*\n(.*?)\n```", re.S)
CODE_ROLES = frozenset(("implement", "builder", "rote"))
FULL_SHA = re.compile(r"^[0-9a-fA-F]{40}$")
REV_EM = r"_\*\*|\*\*_|\*{1,3}|_{1,2}"
REV_KEY = r"repo|branch|head(?:[_ ]sha)?"
REV_ITEM_RE = re.compile(
    rf"^(?:(?P<em1>{REV_EM})(?P<ek>{REV_KEY})(?:(?P<em2>{REV_EM})\s*:\s*|\s*:\s*(?P<em3>{REV_EM})(?:\s+|(?=`)))"
    rf"|(?P<k>{REV_KEY})\s*:\s*)(?P<v>`[^\s`]+`|\S+)$",
    re.I,
)
REV_SEP_RE = re.compile(r"\s*(?:[,;]\s*(?:and\s+)?|\s+and\s+)\s*", re.I)
REV_PAREN_RE = re.compile(r"\s*\(\s*(?:and\s+)?([^()]+?)\s*\)$", re.I)
PIN_KEYS = frozenset(("repo", "ref", "branch", "rev_error"))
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


class RevisionError(ValueError):
    """Raised when a code work item's pushed revision is missing, invalid, or unavailable."""


def text(v: Any) -> str | None:
    return v.strip() if isinstance(v, str) and v.strip() else None


def is_name(v: Any) -> bool:
    return isinstance(v, str) and bool(NAME_RE.fullmatch(v))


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


def validate_revision(
    rp: str | None, raw_sha: str | None, br: str | None, work_id: str
) -> tuple[dict[str, str] | None, str | None]:
    if not raw_sha:
        return None, f"missing pushed work revision (40-char head sha) for {work_id}"
    if not FULL_SHA.fullmatch(raw_sha):
        return None, f"invalid pushed work head sha {raw_sha!r} (expected 40-char hex)"
    if not rp or not VALID_REPO.fullmatch(rp):
        return None, f"missing or invalid pushed work repo {rp!r} for {work_id}"
    if br is not None and (not VALID_REF.fullmatch(br) or ".." in br):
        return None, f"invalid pushed work branch {br!r} for {work_id}"
    return {"repo": rp, "sha": raw_sha.lower()} | ({"branch": br} if br else {}), None


def strip_code(v: str) -> str:
    return v[1:-1].strip() if len(v) > 2 and v[0] == v[-1] == "`" and "`" not in v[1:-1] else v


def parse_rev_line(line: str) -> list[tuple[str, str]]:
    s = re.sub(r"^[-*]\s+", "", line.strip())
    if len(s) > 2 and (
        (s[0] == s[-1] == "_" and not s.startswith("__") and not s.endswith("__"))
        or (s[0] == s[-1] == "*" and not s.endswith("**") and (not s.startswith("**") or s.startswith("***")))
    ):
        s = s[1:-1].strip()
    if s.endswith(("`.", ").")):
        s = s[:-1]
    parts = [s[: pm.start()], pm.group(1)] if (pm := REV_PAREN_RE.search(s)) else [s]
    items: list[tuple[str, str]] = []
    for raw_part in (p for part in parts for p in REV_SEP_RE.split(part)):
        if not (m := REV_ITEM_RE.match(strip_code(raw_part))):
            return []
        if (em1 := m.group("em1")) is not None and (m.group("em2") or m.group("em3")) != em1[::-1]:
            return []
        k = (m.group("ek") or m.group("k")).lower()
        items.append(("head" if k.startswith("head") else k, strip_code(m.group("v"))))
    return items


def parse_revision(raw: Any) -> tuple[dict[str, str], str | None]:
    if not isinstance(raw, str):
        return {}, None
    found: dict[str, str] = {}
    for line in raw.splitlines():
        for k, val in parse_rev_line(line):
            if (prev := found.get(k)) is not None and (prev.lower() != val.lower() if k != "branch" else prev != val):
                return found, f"ambiguous pushed work {k}: {prev!r} vs {val!r}"
            found[k] = val
    return found, None


def change_evidence(
    state: State, work: Task, work_run: Run
) -> tuple[list[tuple[str, dict[str, str]]] | None, str | None]:
    rec = work.needs.get("reported")
    if not (isinstance(rec, Mapping) and rec.get("run") == work_run.id and (raw := rec.get("changes"))):
        return None, None
    rows: list[tuple[str, dict[str, str]]] = []
    for cid, info in sorted(raw.items()):
        rh, rp, rb = str(info.get("head") or ""), str(info.get("repo") or ""), text(info.get("branch"))
        if isinstance(chg := state.subjects.get(cid), Change) and chg.head.lower() == rh.lower():
            rp, rb = chg.home or rp, rb or chg.branch
        rev, err = validate_revision(rp, rh, rb, work.id)
        if err or rev is None:
            return None, err
        rows.append((cid, rev))
    return rows, None


def work_check_repos(state: State, work: Task) -> set[str]:
    return {t.repo for t in reduce.item_nodes(state, work) if t.needs.get("node") == "check" and t.repo}


def resolve_revision(state: State, work: Task, work_run: Run) -> tuple[bool, dict[str, str] | None, str | None]:
    if work.role not in CODE_ROLES:
        return False, None, None
    check_repos = work_check_repos(state, work)
    required = work.role == "implement" or bool(work.repo or check_repos)
    found, err = parse_revision(work_run.result)
    rows, chg_err = change_evidence(state, work, work_run) if not err else (None, None)
    if err := err or chg_err:
        return True, None, err
    if not found and not rows:
        msg = f"missing pushed work revision (40-char head sha) for {work.id} ({work_run.id})"
        return (True, None, msg) if required else (False, None, None)
    matched, branches = rows or [], set()
    if rows:
        if "head" in found:
            if not FULL_SHA.fullmatch(found["head"]):
                return True, None, f"invalid pushed work head sha {found['head']!r} (expected 40-char hex)"
            matched = [(c, r) for c, r in rows if r["sha"] == found["head"].lower()]
            if not matched:
                return True, None, f"mismatched pushed work head for {work.id}: {found['head'].lower()}"
        if "repo" in found and ("head" in found or len({(r["repo"].lower(), r["sha"]) for _, r in matched}) == 1):
            matched = [(c, r) for c, r in matched if r["repo"].lower() == found["repo"].lower()]
            if not matched:
                return True, None, f"mismatched pushed work repo for {work.id}: {found['repo']}"
        if len({(r["repo"].lower(), r["sha"]) for _, r in matched}) > 1:
            prs = ", ".join(c for c, _ in matched)
            return True, None, f"ambiguous pushed work revision for {work.id}: multiple PRs ({prs})"
        branches = {r["branch"] for _, r in matched if "branch" in r}
        if "branch" in found and branches and found["branch"] not in branches:
            return True, None, f"mismatched pushed work branch for {work.id}: {found['branch']}"
    default_repo = work.repo or (next(iter(check_repos)) if len(check_repos) == 1 else None)
    rp = found.get("repo") or (matched[0][1]["repo"] if matched else None) or default_repo
    br = found.get("branch") or (next(iter(branches)) if len(branches) == 1 else None)
    return True, *validate_revision(rp, found.get("head") or (matched[0][1]["sha"] if matched else None), br, work.id)


def apply_pin(task: Task, pin: Mapping[str, Any]) -> Task:
    return replace(task, needs={k: v for k, v in task.needs.items() if k not in PIN_KEYS} | dict(pin))


def freeze_revision(state: State, work: Task, work_run: Run) -> State:
    """Freeze a completed work attempt's exact repo and 40-hex SHA onto its check and review children."""
    req, rev, err = resolve_revision(state, work, work_run)
    if not req:
        return state
    pin: dict[str, str] = (
        {"rev_error": err or f"missing pushed work revision for {work.id}"}
        if err or rev is None
        else {"repo": rev["repo"], "ref": rev["sha"]} | ({"branch": rev["branch"]} if "branch" in rev else {})
    )
    wn = {k: v for k, v in work.needs.items() if k != "reported"} | {"pinned": pin}
    return state.put(replace(work, needs=wn), *(apply_pin(c, pin) for c in reduce.item_nodes(state, work)))


def work_revision(state: State, task: Task) -> tuple[bool, dict[str, str] | None, str | None]:
    """Return the frozen revision pinned onto a check or review task on work completion."""
    if task.needs.get("node") not in ("check", "review"):
        return False, None, None
    work = state.subjects.get(task.needs.get("work") or "")
    if not isinstance(work, Task) or work.role not in CODE_ROLES:
        return False, None, None
    required = work.role == "implement" or bool(work.repo or work_check_repos(state, work))
    if work.open or work.outcome != "ok":
        return (required, None, f"missing completed work run for {work.id}") if required else (False, None, None)
    if err := text(task.needs.get("rev_error")):
        return True, None, err
    raw_sha, rp, br = text(task.needs.get("ref")), text(task.needs.get("repo")), text(task.needs.get("branch"))
    if rp is not None and raw_sha is not None:
        return True, *validate_revision(rp, raw_sha, br, work.id)
    if required or rp is not None or br is not None:
        return True, None, f"missing pushed work revision (40-char head sha) for {work.id}"
    return False, None, None


def verifier_input(state: State, review_task: Task, *, revision: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Build isolated reviewer input: artifact, bound revision, criteria, and check results only."""
    wid = review_task.needs.get("work") or ""
    req, rev, err = work_revision(state, review_task)
    if req and (err or rev is None):
        raise RevisionError(err or f"missing pushed work revision for {wid}")
    work, last = state.subjects.get(wid), latest_run(state, wid)
    raw = last.result if last else None
    if isinstance(raw, str) and (parsed := parse_json(raw)):
        raw = parsed
    kept = {str(k): scrub(v) for k, v in raw.items() if str(k) in ARTIFACT_KEYS} if isinstance(raw, Mapping) else None
    art = (kept or scrub(raw)) if isinstance(raw, Mapping) else raw
    chks = [
        {
            "id": c.needs.get("check_id", c.id),
            "outcome": c.outcome,
            "result": r.result if (r := latest_run(state, c.id)) else c.why,
        }
        for c in (reduce.item_nodes(state, work) if isinstance(work, Task) else ())
        if c.needs.get("node") == "check"
    ]
    fmt = {"passed": True, "criteria": {"<id>": {"passed": True, "evidence": "<concrete evidence>"}}}
    crit = scrub(canonical(review_task.needs.get("criteria") or []))
    bound = (dict(rev) | (dict(revision) if revision else {})) if rev else (dict(revision) if revision else None)
    return (
        {"artifact": art, "criteria": crit, "verdict_format": fmt}
        | ({"revision": bound} if bound else {})
        | ({"checks": chks} if chks else {})
    )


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
    criteria = review_task.needs.get("criteria") or ()
    if not isinstance(v, Mapping):
        msg = f"missing verdict for {', '.join(c['id'] for c in criteria) or 'review'}"
        return False, False, msg, [row("review", "missing_evidence", msg)]
    got, fails, miss = v.get("criteria") if isinstance(v.get("criteria"), Mapping) else {}, [], False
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
        ev = str(v.get("summary") or v.get("evidence") or "").strip()
        if type(v.get("passed")) is not bool or (v["passed"] and len(ev.split()) < 2):
            return False, False, "missing verdict", [row("review", "missing_evidence", "missing verdict")]
        if not v["passed"]:
            fails.append(row("review", "failed", ev or "review rejected"))
    elif not fails and v.get("passed") is False:
        fails.append(row("review", "failed", str(v.get("summary") or "rejected")))
    if not fails:
        return True, False, str(v.get("summary") or "review passed"), []
    return False, not miss, "; ".join(f"{f['id']} ({f['status']}): {f['detail']}" for f in fails)[:500], fails


def check_job(loc: str, chk: Chk, cmd: Any, hk: Any, repo: Any, ref: Any, local: bool) -> bool:
    ok = chk(bool(text(cmd)), loc, "job requires command")
    ok &= chk(hk is None or (hk in (BOX, "local") and (local or hk != "local")), loc, f"invalid host {hk!r}")
    ok &= chk(repo is None or (isinstance(repo, str) and bool(VALID_REPO.fullmatch(repo))), loc, f"bad repo {repo!r}")
    return ok & chk(ref is None or (isinstance(ref, str) and bool(VALID_REF.fullmatch(ref))), loc, f"bad ref {ref!r}")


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
    rows = (
        [rc]
        if isinstance(rc, str)
        else [{"id": str(k), "text": v} for k, v in sorted(rc.items())]
        if isinstance(rc, Mapping)
        else rc
        if isinstance(rc, list | tuple)
        else ()
    )
    chk(rc is None or isinstance(rc, str | list | tuple | Mapping), loc, "invalid criteria")
    for i, e in enumerate(rows, 1):
        if isinstance(e, Mapping) and (t := text(e.get("text") or e.get("criterion") or e.get("summary"))):
            crit.append({"id": text(e.get("id")) or f"c{i}", "text": t})
            crefs += [r] if (r := text(e.get("check"))) else []
        elif chk(bool(t := text(e)), loc, f"invalid criteria[{i - 1}]"):
            crit.append({"id": f"c{i}", "text": t or ""})
    if acc is not None and chk(isinstance(acc, list | tuple) and all(text(x) for x in acc), loc, "invalid acceptance"):
        crit += [{"id": f"c{i}", "text": x.strip()} for i, x in enumerate(acc, len(crit) + 1)]

    prod = eff.get("produces") if eff.get("produces") is not None else eff.get("deliverable")
    raw, verify, rrole = eff.get("checks"), eff.get("verify"), str(eff.get("reviewer_role") or "review")
    jobs, jud, seen, want_rev, entries = [], [], set(), False, []
    if isinstance(raw, list | tuple):
        entries = [(None, e) for e in raw]
    elif isinstance(raw, Mapping) and any(k in raw for k in ("deterministic", "judgment")):
        det, rj = raw.get("deterministic") or (), raw.get("judgment") or ()
        if chk(isinstance(det, list | tuple) and isinstance(rj, list | tuple), loc, "det/judgment must be lists"):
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
                if chk(bool(t), loc, f"invalid judgment[{i - 1}]"):
                    jud.append({"id": jid, "text": t or ""})
                    want_rev = True
        rrole = rr if isinstance(rr := raw.get("reviewer_role"), str) else rrole
    elif isinstance(raw, Mapping):
        entries = [(str(k), v) for k, v in raw.items()]
    else:
        chk(raw is None, loc, "checks must be list or mapping")

    for i, (key, e) in enumerate(entries):
        e = {"command": e} if isinstance(e, str) and text(e) else ({} if isinstance(e, str) else e)
        if not chk(isinstance(e, Mapping) and bool(set(e) - {"id"}), loc, f"empty check[{i}]"):
            continue
        cid = key or text(e.get("id")) or f"check-{i + 1}"
        if not chk(e.get("kind") not in ("doc", "record"), loc, f"obsolete check kind {e.get('kind')!r}"):
            continue
        if (cmd := text(e.get("command"))) is not None:
            hk, r, ref = e.get("host"), e.get("repo", repo), e.get("ref")
            if chk(is_name(cid) and cid not in seen, loc, f"bad check id {cid!r}") and check_job(
                loc, chk, cmd, hk, r, ref, local
            ):
                seen.add(cid)
                fp = digest({"id": cid, "command": cmd, "host": hk or BOX, "repo": r, "ref": ref, "produces": prod})
                jobs.append({"id": cid, "command": cmd, "host": hk or BOX, "repo": r, "ref": ref, "fp": fp})
        elif chk(
            e.get("kind") in ("review", "verify", "judgment") or e.get("mode") == "verify",
            loc,
            f"check {cid!r} needs command",
        ):
            want_rev = True
            seen.add(cid)
            if t := text(e.get("criterion") or e.get("text") or e.get("summary")):
                jud.append({"id": cid, "text": t})

    if isinstance(verify, bool):
        want_rev |= verify
    elif rv := text(verify):
        want_rev, rrole = True, rv
    elif isinstance(verify, Mapping) and verify:
        want_rev, rrole = (
            True,
            rr if isinstance(rr := verify.get("role") or verify.get("reviewer_role"), str) else rrole,
        )
    else:
        chk(verify is None, loc, "verify must be bool, role, or mapping")

    review = None
    if want_rev and chk(
        rrole in PROFILES["role"] and rrole not in FORBIDDEN_REV, loc, f"invalid reviewer_role {rrole!r}"
    ):
        rc_t = tuple(jud or crit)
        review = {
            "role": rrole,
            "criteria": rc_t,
            "fp": digest({"role": rrole, "criteria": rc_t, "produces": prod, "verify": verify}),
        }
    chk(not crit or bool(jobs or review), loc, f"criteria with no check or review on {loc}", "unverified_criteria")
    for cid in crefs:
        chk(cid in seen, loc, f"unknown check {cid!r} in criteria", "unverified_criteria")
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

    def chk(ok: bool, item: str, msg: str, code: str = "schema") -> bool:
        if not ok:
            issues.append((item, code, msg))
        return ok

    if not isinstance(raw, Mapping):
        raise DriveError([("drive", "schema", "drive must be an object with deliverable and items")])
    chk(not (ex := sorted(set(raw) - TOP_KEYS)), "drive", f"unknown field(s): {', '.join(ex)}")
    for req in ("deliverable", "items"):
        chk(req in raw, req, f"missing required field {req!r}")
    deliverable = text(raw.get("deliverable")) or ""
    chk("deliverable" not in raw or bool(deliverable), "deliverable", "deliverable must be non-empty")

    limits: dict[str, int] = {}
    if isinstance(rl := raw.get("limits"), Mapping):
        chk(not (ex := sorted(set(rl) - LIMIT_KEYS)), "limits", f"unknown limit(s): {', '.join(ex)}")
        for k in LIMIT_KEYS & set(rl):
            if chk(type(v := rl[k]) is int and v >= 1, f"limits.{k}", f"limits.{k} must be int >= 1"):
                limits[k] = v
    else:
        chk("limits" not in raw, "limits", "limits must be an object")

    ln = subjects.get(lane) if lane and subjects else None
    kinds = {k: dict(v.get("fields", v)) for k, v in ln.kinds.items()} if isinstance(ln, Lane) else {}
    if isinstance(rk := raw.get("kinds"), Mapping):
        for name, spec in rk.items():
            loc = f"kinds.{name}"
            if chk(is_name(name), loc, f"invalid kind {name!r}") and chk(
                isinstance(spec, Mapping) and bool(spec), loc, "kind must be non-empty"
            ):
                chk(not (ex := sorted(set(spec) - KIND_KEYS)), loc, f"unknown field(s): {', '.join(ex)}")
                kinds[name] = dict(spec)
    else:
        chk("kinds" not in raw, "kinds", "kinds must be an object")
    kworkers = {k: parse_worker(s["worker"], f"kinds.{k}", chk) for k, s in kinds.items() if "worker" in s}

    raw_items = raw.get("items")
    chk(
        "items" not in raw or (isinstance(raw_items, list | tuple) and bool(raw_items)),
        "items",
        "items must be non-empty list",
    )
    entries, seen_ids = [], set()
    for i, e in enumerate(raw_items if isinstance(raw_items, list | tuple) else ()):
        if chk(isinstance(e, Mapping), f"items[{i}]", "item must be object"):
            if chk(is_name(iid := text(e.get("id"))), f"items[{i}]", f"invalid id {e.get('id')!r}"):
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
            ok = (
                isinstance(ed, Mapping)
                and set(ed) == {"from", "to"}
                and bool(text(ed.get("from")) and text(ed.get("to")))
            )
            if chk(ok, f"edges[{i}]", "edge must be {from, to}"):
                add_edge(ed["from"].strip(), ed["to"].strip(), f"edges[{i}]")
    else:
        chk("edges" not in raw, "edges", "edges must be a list")
    for iid, e in entries:
        if "after" in e and chk(
            isinstance(af := e["after"], list | tuple) and all(text(d) for d in af), iid, "after must be list"
        ):
            for d in af:
                add_edge(d.strip(), iid, iid)
    for cyc in find_cycles([i for i, _ in entries], succs):
        chk(False, cyc[0], f"dependency cycle: {' -> '.join(cyc)}", "cycle")

    roles, cards, res_checks, specs, gates = {}, [], [], [], {}
    for idx, (iid, e) in enumerate(entries):
        chk(not (ex := sorted(set(e) - ITEM_KEYS)), iid, f"unknown field(s): {', '.join(ex)}")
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
            check_job(iid, chk, cmd, hk, repo, ref, local)
        else:
            chk(repo is None or (isinstance(repo, str) and bool(VALID_REPO.fullmatch(repo))), iid, f"bad repo {repo!r}")
            chk(role != "implement" or bool(repo), iid, "implement worker requires repo")
        rc = eff.get("checks")
        mr = eff.get("max_rework", rc.get("max_rework", DEFAULT_REWORK) if isinstance(rc, Mapping) else DEFAULT_REWORK)
        mr = (
            mr if chk(type(mr) is int and 0 <= mr <= MAX_REWORK, iid, f"max_rework 0..{MAX_REWORK}") else DEFAULT_REWORK
        )
        bs = eff.get("block_successors", rc.get("block_successors", True) if isinstance(rc, Mapping) else True)
        bs = bs if chk(isinstance(bs, bool), iid, "block_successors must be bool") else True
        crit, cjobs, rev = resolve_checks(eff, iid, chk, repo=repo, local=local)
        if "doc" in e and chk(isinstance(rd := e["doc"], Mapping), iid, "card doc must be object"):
            try:
                chk(
                    bool(doc.Doc.of(rd).options and doc.check_options(rd, reasons=True) is None),
                    iid,
                    "card doc needs options",
                )
            except (doc.DocError, TypeError) as err:
                chk(False, iid, f"invalid card doc: {err}")
        prod = eff.get("produces") if eff.get("produces") is not None else eff.get("deliverable")
        chk((raw_card := eff.get("card")) is None or isinstance(raw_card, bool), iid, "card must be bool")
        cprod = (isinstance(prod, str) and prod.strip().lower() in CARD_WORDS) or (
            isinstance(prod, Mapping) and str(prod.get("kind") or prod.get("type") or "").lower() in CARD_WORDS
        )
        ok_rs = chk(
            isinstance(rs := e.get("research", ()), list | tuple) and all(text(r) for r in rs),
            iid,
            "research must be strings",
        )
        refs, is_card = ([r.strip() for r in rs] if ok_rs else []), bool(raw_card) or cprod or "doc" in e
        if is_card:
            cards.append((iid, refs))
        if (
            (raw_res := eff.get("resources")) is not None
            and chk(isinstance(raw_res, list | tuple), iid, "resources must be list")
            and raw_res
        ):
            res_checks.append((iid, list(raw_res), eff.get("teardown")))

        wid, cids = f"task-{base_seq}.{iid}", [f"task-{base_seq}.{iid}.check.{c['id']}" for c in cjobs]
        rid = f"{wid}.review" if rev else None
        gid = gates[iid] = rid or (cids[-1] if cids else wid)
        meta = dict(
            drive=base_seq,
            item=iid,
            node="work",
            order=idx,
            max_rework=mr,
            block_successors=bs,
            round=0,
            reworks=0,
            gate=gid,
        )
        opt = dict(
            checks=cids or None,
            review=rid,
            produces=canonical(prod) if prod is not None else None,
            criteria=crit or None,
            pool_limit=limits.get("jobs" if role == JOB else "workers"),
            resources=raw_res,
            teardown=eff.get("teardown"),
            card=True if is_card else None,
            research=refs or None,
            doc=e.get("doc"),
        )
        needs = bneeds | meta | {k: v for k, v in opt.items() if v is not None}
        if role == JOB and text(cmd):
            needs |= {"command": cmd.strip(), "host": hk or BOX} | ({"ref": ref} if ref else {})
        if kspec:
            needs |= {"kind": kname} | ({"overrides": ov} if (ov := {k: e[k] for k in KIND_KEYS if k in e}) else {})
        grp = e.get("group") if isinstance(e.get("group"), str) else None
        tf = dict(brief=brief, needs=needs, role=role or "", repo=repo, effort=effort, priority=prio, group=grp)
        tf |= {"advances": str(e.get("advances") or ""), "pick": str(e.get("pick") or "")}
        specs.append({"id": iid, "work_id": wid, "gate_id": gid, "task": tf, "checks": cjobs, "review": rev})

    always_map: dict[str, list[str]] = {i: [] for i, _ in entries}
    for iid, rlist, itd in res_checks:
        down = reachable(iid, succs)
        for i, res in enumerate(rlist):
            if not chk(bool(text(res) or (isinstance(res, Mapping) and res)), iid, f"resources[{i}] is empty"):
                continue
            td = res["teardown"] if isinstance(res, Mapping) and "teardown" in res else itd
            if text(td):
                continue
            lbl = res.strip() if isinstance(res, str) else str(res.get("name") or res.get("kind") or f"resources[{i}]")
            ow, tdi = (td.get("owner"), td.get("item")) if isinstance(td, Mapping) and td else (None, None)
            err = (
                "needs owner or downstream item"
                if not isinstance(td, Mapping) or not td or (ow is None and tdi is None)
                else "teardown.owner blank"
                if ow is not None and not text(ow)
                else f"teardown.item {tdi!r} undefined"
                if tdi is not None and (not isinstance(tdi, str) or tdi not in seen_ids)
                else f"teardown.item {tdi!r} not downstream"
                if tdi is not None and (tdi == iid or tdi not in down)
                else None
            )
            if (
                chk(err is None, iid, f"resource {lbl!r} lacks teardown ({err})", "missing_teardown")
                and tdi
                and gates[iid] not in always_map[tdi]
            ):
                always_map[tdi].append(gates[iid])
    for iid, refs in cards:
        chk(
            bool(refs) or any(roles.get(a) == "research" for a in reachable(iid, prereqs)),
            iid,
            f"card {iid!r} lacks research",
            "unsupported_card",
        )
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
    fx = {"fence_seq": event.seq} if fencing else {}
    jlim, wlim = ({"pool_limit": limits[s]} if s in limits else {} for s in ("jobs", "workers"))
    desired = [
        (
            f"{work.id}.check.{c['id']}",
            JOB,
            f"Check {item}:{c['id']}: {c['command']}",
            c["repo"],
            {"node": "check", "check_id": c["id"], "command": c["command"], "host": c["host"], "fp": c["fp"]}
            | ({"ref": c["ref"]} if c["ref"] else {})
            | fx
            | jlim,
        )
        for c in cjobs
    ]
    if rev:
        rx = {"node": "review", "criteria": [dict(c) for c in rev["criteria"]], "fp": rev["fp"], "isolated": True}
        desired.append((f"{work.id}.review", rev["role"], f"Review {item} against criteria", None, rx | fx | wlim))
    wanted = {nid for nid, *_ in desired}
    pin = work.needs.get("pinned") if not work.open and work.outcome == "ok" else None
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
                kw = dict(
                    ask=work.ask, lane=work.lane, rank=work.rank, role=role, repo=repo, brief=brief, after=(prev,)
                )
                state = state.put(
                    Task(
                        id=nid,
                        wait=until(prev) if state[prev].open else OWNER,
                        priority=work.priority,
                        needs=base | ex,
                        **kw,
                    )
                )
            if pin is not None:
                state = state.put(apply_pin(state[nid], pin))
        prev = nid
    for dt in (t for t in reduce.item_nodes(state, work) if t.id not in wanted):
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
    ask = (
        Ask(id=aid, wait=OWNER, words=deliv, source=aid, lane=lane.id, deliverable=deliv)
        if isinstance(target, Lane)
        else replace(target, deliverable=deliv)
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
        crit, cjobs, rev = resolve_checks(eff, work.id, lambda *_: True, repo=work.repo)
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
