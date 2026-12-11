from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from . import doc, reduce
from .hosts import BOX, JOB, PROFILES, VALID_REF, VALID_REPO
from .model import OWNER, Ask, Event, Lane, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
VALID_ROLES = TASK_ROLES | {JOB}
TOP_KEYS = frozenset(("deliverable", "kinds", "items", "edges", "limits"))
LIMIT_KEYS = frozenset(("workers", "jobs", "local"))
KIND_FIELDS = ("worker", "produces", "criteria", "checks", "verify")
KIND_KEYS = frozenset((*KIND_FIELDS, "deliverable", "acceptance", "resources", "teardown", "card"))
ITEM_KEYS = KIND_KEYS | frozenset(
    "id brief kind after priority advances pick group repo effort command host ref batch needs research doc".split()
)
WORKER_KEYS = frozenset(("role", "repo", "effort", "command", "host", "ref", "batch"))
CHECK_KINDS, DOC_KINDS = frozenset(("evidence", "job", "doc", "record")), frozenset(("say", "decide", "page"))
CARD_WORDS = frozenset(("card", "decision", "decision_card"))
REVIEW_KEYS = frozenset(("deterministic", "judgment", "block_successors", "reviewer_role", "max_rework"))
Add = Callable[..., None]


@dataclass(frozen=True)
class Issue:
    """One preflight validation failure naming the offending item and correction."""

    item: str
    code: str
    message: str
    fix: str


class PreflightError(ValueError):
    """Raised when a drive definition fails preflight validation before any work is created."""

    def __init__(self, issues: Sequence[Issue]) -> None:
        self.issues = tuple(issues)
        super().__init__(format_issues(self.issues))


@dataclass(frozen=True)
class DriveItem:
    """Validated starting item ready to dispatch into the task DAG."""

    id: str
    role: str
    deps: tuple[str, ...]
    task: Mapping[str, Any]
    card: bool


@dataclass(frozen=True)
class DrivePlan:
    """Validated drive definition returned by preflight and consumed by dispatch."""

    deliverable: str
    kinds: Mapping[str, Mapping[str, Any]]
    items: tuple[DriveItem, ...]
    first_generation: tuple[str, ...]
    limits: Mapping[str, int]


def format_issues(issues: Sequence[Issue]) -> str:
    """Format preflight issues with offending item, reason, and correction."""
    lines = (f"- [{i.item}] ({i.code}): {i.message} -> Fix: {i.fix}" for i in issues)
    return "drive preflight failed:\n" + "\n".join(lines)


def text_of(val: Any) -> str | None:
    return val.strip() if isinstance(val, str) and val.strip() else None


def check_worker(raw: Any, item: str, bad: Add) -> tuple[str | None, dict[str, Any]]:
    if isinstance(raw, str):
        role, opts = raw.strip(), {}
    elif isinstance(raw, Mapping):
        if extra := sorted(set(raw) - WORKER_KEYS):
            bad(item, f"unknown worker field {extra[0]!r}", f"use {', '.join(sorted(WORKER_KEYS))}")
        role, opts = text_of(raw.get("role")) or "", {k: v for k, v in raw.items() if k != "role"}
    else:
        bad(item, "worker must be a role or object", "set worker to a role or {'role': ...}")
        return None, {}
    if role not in VALID_ROLES:
        hint = "; mark cards with card: true" if role == "card" else ""
        bad(item, f"unknown worker role {role!r}", f"use {', '.join(sorted(VALID_ROLES))}{hint}")
        return None, opts
    return role, opts


def check_checks(raw: Any, item: str, bad: Add) -> tuple[bool, set[str], bool]:
    ids, decide_doc = set(), False
    if raw is None:
        return False, ids, False
    if isinstance(raw, list | tuple):
        for idx, e in enumerate(raw):
            loc = f"{item}.checks[{idx}]"
            if isinstance(e, str):
                if not e.strip():
                    bad(item, f"{loc} is blank", f"provide a check in {loc}")
            elif not isinstance(e, Mapping) or not (set(e) - {"id"}):
                bad(item, f"{loc} has no check spec", f"add kind, command, or criteria in {loc}")
            else:
                if (cid := e.get("id")) is not None:
                    if not isinstance(cid, str) or not NAME_RE.fullmatch(cid):
                        bad(item, f"{loc}.id {cid!r} is invalid", "use [A-Za-z0-9._-] (1-64 chars)")
                    elif cid in ids:
                        bad(item, f"duplicate check id {cid!r}", f"use unique check ids on {item!r}")
                    else:
                        ids.add(cid)
                if (ck := e.get("kind")) in CHECK_KINDS and cid is None:
                    bad(item, f"{loc} of kind {ck!r} needs 'id'", f"add 'id' to {loc}")
                if ck == "doc" and (dk := e.get("doc_kind", "say")) not in DOC_KINDS:
                    bad(item, f"{loc}.doc_kind {dk!r} is invalid", "use say, decide, or page")
                decide_doc |= ck == "doc" and e.get("doc_kind") == "decide"
        return bool(raw), ids, decide_doc
    if isinstance(raw, Mapping):
        if raw and set(raw) <= REVIEW_KEYS and any(k in raw for k in ("deterministic", "judgment")):
            det, jud = raw.get("deterministic") or (), raw.get("judgment") or ()
            if not (isinstance(det, list | tuple) and isinstance(jud, list | tuple)):
                bad(item, "deterministic/judgment checks must be lists", f"pass lists in {item}.checks")
                return False, ids, False
            return bool(det or jud), ids, False
        for k, v in raw.items():
            if not isinstance(k, str) or not NAME_RE.fullmatch(k):
                bad(item, f"invalid check id {k!r}", "use [A-Za-z0-9._-] (1-64 chars)")
            elif not (text_of(v) or (isinstance(v, Mapping) and v)):
                bad(item, f"check {k!r} is empty", f"define {k!r} on {item!r}")
            else:
                ids.add(k)
        return bool(raw), ids, False
    bad(item, "checks must be list or mapping", f"define checks as list/object on {item!r}")
    return False, ids, False


def check_criteria(criteria: Any, acceptance: Any, item: str, bad: Add) -> tuple[bool, list[str]]:
    has_any, refs = False, []
    if isinstance(criteria, str):
        if not (has_any := bool(criteria.strip())):
            bad(item, "criteria string is blank", f"fill or omit {item}.criteria")
    elif isinstance(criteria, list | tuple):
        for idx, e in enumerate(criteria):
            if isinstance(e, Mapping) and e:
                refs += [r] if (r := text_of(e.get("check"))) else []
            elif not text_of(e):
                bad(item, f"{item}.criteria[{idx}] is invalid", f"use non-empty string/object in {item}.criteria")
        has_any = bool(criteria)
    elif isinstance(criteria, Mapping):
        has_any = bool(criteria)
    elif criteria is not None:
        bad(item, "criteria must be string, list, or mapping", f"fix {item}.criteria")
    if acceptance is not None:
        if not isinstance(acceptance, list | tuple) or not all(text_of(x) for x in acceptance):
            bad(item, "acceptance must be non-empty strings", f"fix {item}.acceptance")
        else:
            has_any |= bool(acceptance)
    return has_any, refs


def check_teardown(raw: Any, item: str, valid_ids: set[str], downstream: set[str]) -> str | None:
    if text_of(raw):
        return None
    if not isinstance(raw, Mapping) or not raw:
        return "must name a teardown owner or downstream teardown item"
    owner, td_item = raw.get("owner"), raw.get("item")
    if owner is not None and not text_of(owner):
        return "teardown.owner must be a non-empty string"
    if td_item is not None and (not isinstance(td_item, str) or td_item not in valid_ids):
        return f"teardown.item {td_item!r} is not a defined item"
    if td_item is not None and (td_item == item or td_item not in downstream):
        return f"teardown.item {td_item!r} must be downstream of {item!r}"
    return None if (owner is not None or td_item is not None) else "teardown needs 'owner' or downstream 'item'"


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
            if color.get(v, 0) == 1 and (key := frozenset((cyc := [*path[path.index(v) :], v])[:-1])) not in seen:
                seen.add(key)
                found.append(cyc)
            elif color.get(v, 0) == 0:
                dfs(v)
        path.pop()
        color[u] = 2

    for n in nodes:
        if color.get(n, 0) == 0:
            dfs(n)
    return found


def validate(raw: Any, *, local: bool = True) -> DrivePlan:
    """Validate one drive definition completely before creating any runnable work."""
    issues: list[Issue] = []

    def bad(item: str, msg: str, fix: str, code: str = "schema") -> None:
        issues.append(Issue(item, code, msg, fix))

    if not isinstance(raw, Mapping):
        bad("drive", "drive must be a JSON object", "pass deliverable, kinds, items, edges, limits")
        raise PreflightError(issues)
    if extra := sorted(set(raw) - TOP_KEYS):
        bad("drive", f"unknown field(s): {', '.join(extra)}", f"use {', '.join(sorted(TOP_KEYS))}")
    for req in sorted(TOP_KEYS - set(raw)):
        bad(req, f"missing required field {req!r}", f"add {req!r} to the drive definition")
    deliverable = text_of(raw.get("deliverable")) or ""
    if "deliverable" in raw and not deliverable:
        bad("deliverable", "deliverable must be non-empty", "describe what done means")

    limits: dict[str, int] = {}
    if isinstance(raw_lim := raw.get("limits"), Mapping):
        if extra := sorted(set(raw_lim) - LIMIT_KEYS):
            bad("limits", f"unknown limit(s): {', '.join(extra)}", f"use {', '.join(sorted(LIMIT_KEYS))}")
        for k in ("workers", "jobs", "local"):
            if k in raw_lim and not (type(v := raw_lim[k]) is int and v >= 1):
                bad(f"limits.{k}", f"limits.{k} must be int >= 1", f"set limits.{k} >= 1")
            elif k in raw_lim:
                limits[k] = raw_lim[k]
        if "workers" not in raw_lim:
            bad("limits.workers", "missing required worker limit", "set limits.workers >= 1")
    elif "limits" in raw:
        bad("limits", "limits must be an object", "set limits to {'workers': N, ...}")

    kinds, kind_workers = {}, {}
    if isinstance(raw_kinds := raw.get("kinds"), Mapping):
        for name, spec in raw_kinds.items():
            loc = f"kinds.{name}"
            if not isinstance(name, str) or not NAME_RE.fullmatch(name):
                bad(loc, f"invalid kind name {name!r}", "use [A-Za-z0-9._-] (1-64 chars)")
            elif not isinstance(spec, Mapping) or not spec:
                bad(loc, f"kind {name!r} must be a non-empty object", f"define fields on {loc}")
            else:
                if extra := sorted(set(spec) - KIND_KEYS):
                    bad(loc, f"unknown field(s): {', '.join(extra)}", f"remove {', '.join(extra)}")
                if "worker" in spec:
                    kind_workers[name] = check_worker(spec["worker"], loc, bad)
                kinds[name] = dict(spec)
    elif "kinds" in raw:
        bad("kinds", "kinds must be an object", "set kinds to a mapping (or {})")

    raw_items = raw.get("items")
    if "items" in raw and (not isinstance(raw_items, list | tuple) or not raw_items):
        bad("items", "items must be a non-empty list", "add starting items to items")
    entries, seen_ids = [], set()
    for idx, entry in enumerate(raw_items if isinstance(raw_items, list | tuple) else ()):
        if not isinstance(entry, Mapping):
            bad(f"items[{idx}]", "item must be an object", f"fix items[{idx}]")
        elif not (iid := text_of(entry.get("id"))) or not NAME_RE.fullmatch(iid):
            bad(f"items[{idx}]", f"invalid item id {entry.get('id')!r}", "use [A-Za-z0-9._-] (1-64 chars)")
        elif iid in seen_ids:
            bad(iid, f"duplicate item id {iid!r}", "give every item a unique id")
        else:
            seen_ids.add(iid)
            entries.append((iid, entry))

    prereqs: dict[str, list[str]] = {iid: [] for iid, _ in entries}
    succs: dict[str, list[str]] = {iid: [] for iid, _ in entries}
    raw_in = {iid: 0 for iid, _ in entries}

    def add_edge(src: str, dst: str, loc: str) -> None:
        if dst in raw_in:
            raw_in[dst] += 1
        if src not in seen_ids:
            bad(loc, f"unknown source {src!r} (to {dst!r})", f"define {src!r} or fix {loc}", "unknown_endpoint")
        if dst not in seen_ids:
            bad(loc, f"unknown target {dst!r} (from {src!r})", f"define {dst!r} or fix {loc}", "unknown_endpoint")
        if src in seen_ids and dst in seen_ids and src not in prereqs[dst]:
            prereqs[dst].append(src)
            succs[src].append(dst)

    if isinstance(raw_edges := raw.get("edges"), list | tuple):
        for idx, edge in enumerate(raw_edges):
            loc = f"edges[{idx}]"
            if not isinstance(edge, Mapping) or set(edge) != {"from", "to"}:
                bad(loc, "edge must be {'from': ID, 'to': ID}", f"fix {loc}")
            elif not ((src := text_of(edge.get("from"))) and (dst := text_of(edge.get("to")))):
                bad(loc, "edge endpoints must be non-empty", f"set from and to on {loc}")
            else:
                add_edge(src, dst, loc)
    elif "edges" in raw:
        bad("edges", "edges must be a list", "set edges to a list of {'from', 'to'} (or [])")

    for iid, entry in entries:
        if "after" in entry:
            if not isinstance(after := entry["after"], list | tuple) or not all(text_of(d) for d in after):
                bad(iid, "after must be a list of item ids", f"fix {iid}.after")
            else:
                for dep in after:
                    add_edge(dep.strip(), iid, iid)

    for cyc in find_cycles([iid for iid, _ in entries], succs):
        chain = " -> ".join(cyc)
        bad(cyc[0], f"dependency cycle: {chain}", f"remove or reverse an edge in {chain}", "cycle")

    roles, cards, res_checks, built = {}, [], [], []
    for iid, entry in entries:
        if extra := sorted(set(entry) - ITEM_KEYS):
            bad(iid, f"unknown field(s): {', '.join(extra)}", f"remove {', '.join(extra)} from {iid!r}")
        if not (brief := text_of(entry.get("brief")) or ""):
            bad(iid, "brief must be non-empty", f"add a non-empty 'brief' to {iid!r}")
        kname, kspec = entry.get("kind"), {}
        if kname is not None and not (isinstance(kname, str) and kname in kinds):
            bad(iid, f"unknown kind {kname!r}", f"define {kname!r} or use: {', '.join(sorted(kinds)) or 'none'}")
        elif isinstance(kname, str):
            kspec = kinds[kname]

        def eff(key: str) -> Any:
            return entry[key] if key in entry else kspec.get(key)

        if "worker" in entry:
            role, wopts = check_worker(entry["worker"], iid, bad)
        elif isinstance(kname, str) and kname in kind_workers:
            role, wopts = kind_workers[kname]
        else:
            role, wopts = None, {}
            bad(iid, "missing worker role", f"set 'worker' on {iid!r}" + (f" or kind {kname!r}" if kspec else ""))
        if role is not None:
            roles[iid] = role

        if type(priority := entry.get("priority", 0)) is not int:
            bad(iid, "priority must be an integer", f"set {iid}.priority to int")
            priority = 0
        raw_needs = entry.get("needs")
        if raw_needs is not None and not isinstance(raw_needs, Mapping):
            bad(iid, "needs must be an object", f"set {iid}.needs to an object")
        base_needs = dict(raw_needs) if isinstance(raw_needs, Mapping) else {}
        repo, effort = entry.get("repo", wopts.get("repo")), entry.get("effort", wopts.get("effort"))
        command = entry.get("command", wopts.get("command", base_needs.get("command")))
        host_kind = entry.get("host", wopts.get("host", base_needs.get("host")))
        ref = entry.get("ref", wopts.get("ref", base_needs.get("ref")))
        batch = entry.get("batch", wopts.get("batch", False))

        if not isinstance(batch, bool):
            bad(iid, "batch must be a boolean", f"set {iid}.batch to bool")
        if effort is not None and effort not in ("high", "xhigh"):
            bad(iid, f"invalid effort {effort!r}", "use 'high' or 'xhigh'")
        if repo is not None and (not isinstance(repo, str) or not VALID_REPO.fullmatch(repo)):
            bad(iid, f"invalid repo {repo!r}", "use owner/repo format")
        if role == "implement" and not repo:
            bad(iid, "implement worker requires repo", f"set 'repo' on {iid!r}")
        if role == JOB:
            if not text_of(command):
                bad(iid, "job worker requires command", f"set 'command' on {iid!r}")
            if host_kind is not None and host_kind not in (BOX, "local"):
                bad(iid, f"unknown job host {host_kind!r}", "use 'box' or 'local'")
            if not local and host_kind == "local":
                bad(iid, "remote run may schedule only box jobs", f"set {iid}.host to 'box'")
            if ref is not None and (not isinstance(ref, str) or not VALID_REF.fullmatch(ref)):
                bad(iid, f"invalid ref {ref!r}", f"set {iid}.ref to a valid git ref")

        has_crit, crit_refs = check_criteria(eff("criteria"), eff("acceptance"), iid, bad)
        has_chk, chk_ids, decide_doc = check_checks(eff("checks"), iid, bad)
        raw_ver = eff("verify")
        if raw_ver is not None and not isinstance(raw_ver, bool | str | Mapping):
            bad(iid, "verify must be bool, string, or mapping", f"fix or omit {iid}.verify")
        ver = (
            raw_ver
            if isinstance(raw_ver, bool)
            else bool(text_of(raw_ver) or (isinstance(raw_ver, Mapping) and raw_ver))
        )
        if has_crit and not (has_chk or ver):
            where = f" on {iid!r} (or kind {kname!r})" if kspec else f" on {iid!r}"
            bad(iid, "criteria with no check or verification", f"add checks or verify{where}", "unverified_criteria")
        for cid in crit_refs:
            if cid not in chk_ids:
                bad(iid, f"unknown check {cid!r} in criteria", f"define {cid!r} in {iid}.checks", "unverified_criteria")

        if "doc" in entry:
            try:
                if not (doc.Doc.of(entry["doc"]).options and not doc.check_options(entry["doc"], reasons=True)):
                    bad(iid, "card doc requires an options block", f"add options to {iid}.doc")
            except (doc.DocError, TypeError) as err:
                bad(iid, f"invalid card doc: {err}", f"fix {iid}.doc")

        if (raw_card := eff("card")) is not None and not isinstance(raw_card, bool):
            bad(iid, "card must be a boolean", f"set {iid}.card to bool")
        card_prod = any(
            isinstance(p, str)
            and p.strip().lower() in CARD_WORDS
            or isinstance(p, Mapping)
            and str(p.get("kind") or p.get("type") or "").strip().lower() in CARD_WORDS
            for p in (eff("produces"), eff("deliverable"))
        )
        is_card = bool(raw_card) or card_prod or decide_doc or "doc" in entry
        research_refs: list[str] = []
        if "research" in entry:
            if not isinstance(rs := entry["research"], list | tuple) or not all(text_of(r) for r in rs):
                bad(iid, "research must be non-empty strings", f"fix {iid}.research")
            else:
                research_refs = [r.strip() for r in rs]
        if is_card:
            cards.append((iid, research_refs))

        if (raw_res := eff("resources")) is not None:
            if not isinstance(raw_res, list | tuple):
                bad(iid, "resources must be a list", f"list resources in {iid}.resources")
            elif raw_res:
                res_checks.append((iid, list(raw_res), eff("teardown")))

        needs: dict[str, Any] = base_needs | {"drive_item": iid} | ({"batch": True} if batch else {})
        if role == JOB and text_of(command):
            needs |= {"command": command.strip(), "host": host_kind or BOX} | ({"ref": ref} if ref else {})
        if kspec:
            over = {k: entry[k] for k in KIND_FIELDS if k in entry}
            needs |= {"kind": kname} | ({"overrides": over} if over else {})
        else:
            needs |= {k: entry[k] for k in (*KIND_FIELDS, "deliverable", "acceptance") if k in entry}
        extras = {
            "resources": raw_res,
            "teardown": eff("teardown"),
            "card": True if is_card else None,
            "research": research_refs or None,
            "doc": entry.get("doc"),
        }
        needs |= {k: v for k, v in extras.items() if v is not None}
        task = {
            "brief": brief,
            "needs": needs,
            "role": role or "",
            "repo": repo,
            "effort": effort,
            "priority": priority,
            "group": entry.get("group") if isinstance(entry.get("group"), str) else None,
            "advances": str(entry.get("advances") or ""),
            "pick": str(entry.get("pick") or ""),
        }
        built.append(DriveItem(iid, role or "", tuple(prereqs[iid]), task, is_card))

    for iid, res_list, item_td in res_checks:
        down = reachable(iid, succs)
        for idx, res in enumerate(res_list):
            if not (text_of(res) or (isinstance(res, Mapping) and res)):
                bad(iid, f"{iid}.resources[{idx}] is empty", f"describe resource {idx}")
                continue
            label = (
                res.strip()
                if isinstance(res, str)
                else str(res.get("name") or res.get("kind") or res.get("id") or f"resources[{idx}]")
            )
            td = res["teardown"] if isinstance(res, Mapping) and "teardown" in res else item_td
            if (why := check_teardown(td, iid, seen_ids, down)) is not None:
                fix = f"add teardown owner or downstream item on {iid!r}"
                bad(iid, f"resource {label!r} lacks teardown ({why})", fix, "missing_teardown")

    for iid, refs in cards:
        if not refs and not any(roles.get(a) == "research" for a in reachable(iid, prereqs)):
            fix = f"add edge from a research item to {iid!r} or cite {iid}.research"
            bad(iid, f"card {iid!r} has no supporting research", fix, "unsupported_card")

    gen0 = tuple(it.id for it in built if raw_in[it.id] == 0 and it.role in TASK_ROLES)
    if (wlim := limits.get("workers")) is not None and entries and len(gen0) < wlim:
        msg = f"first generation has {len(gen0)} worker(s), narrower than limits.workers ({wlim})"
        fix = f"add {wlim - len(gen0)} gen-0 worker(s) or lower limits.workers"
        bad("limits.workers", msg, fix, "narrow_first_gen")

    if issues:
        raise PreflightError(issues)
    return DrivePlan(deliverable=deliverable, kinds=kinds, items=tuple(built), first_generation=gen0, limits=limits)


def drive_rule(
    subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any], *, local: bool = True
) -> str | None:
    """Validate drive.started target and definition before any event is logged."""
    target = subjects.get(subject)
    if isinstance(target, Ask) and (not target.open or target.lane is None):
        return f"{subject} is already closed" if not target.open else f"{subject} has no lane yet"
    if not isinstance(target, Ask | Lane):
        return f"{subject} is not a lane or ask"
    try:
        validate(data.get("drive"), local=local)
    except PreflightError as err:
        return str(err)
    return None


reduce.RULES["drive.started"] = drive_rule


@reduce.on("drive.started")
def start_drive(state: State, event: Event) -> reduce.Result:
    """Atomically create a validated drive's ask (if needed), tasks, edges, and schedule runnable work."""
    plan, target = validate(event.data["drive"]), state[event.subject]
    if isinstance(target, Lane):
        aid = f"ask-{event.seq}"
        ask = Ask(id=aid, wait=OWNER, words=plan.deliverable, source=aid, lane=target.id, deliverable=plan.deliverable)
        lane = target
    else:
        ask, lane = replace(target, deliverable=plan.deliverable), state[target.lane]
    state, effects = state.put(ask), []
    if (kind_handler := reduce.HANDLERS.get("kind.defined")) is not None:
        for name, spec in plan.kinds.items():
            if kf := {k: v for k, v in spec.items() if k in KIND_FIELDS}:
                ev = Event(event.seq, event.at, "kind.defined", lane.id, {"name": name, **kf})
                state, more = kind_handler(state, ev)
                effects += more
    ids = {it.id: f"task-{event.seq}.{it.id}" for it in plan.items}
    tasks = [
        Task(
            id=ids[it.id],
            wait=until(*(ids[d] for d in it.deps)) if it.deps else OWNER,
            ask=ask.id,
            lane=lane.id,
            rank=lane.rank,
            after=tuple(ids[d] for d in it.deps),
            **it.task,
        )
        for it in plan.items
    ]
    state, more = reduce.schedule(state.put(*tasks), event)
    on_wait = reduce.waiting(state, state[ask.id]) | ({state[lane.id].run} if state[lane.id].run else set())
    return state.put(replace(state[ask.id], wait=until(*on_wait) if on_wait else OWNER)), [*effects, *more]
