from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any, NamedTuple

from . import doc, reduce
from .hosts import BOX, JOB, PROFILES, VALID_REF, VALID_REPO
from .model import OWNER, Ask, Event, Lane, State, Subject, Task, until

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
TASK_ROLES = frozenset(r for r in PROFILES["role"] if r not in ("owner", "side"))
VALID_ROLES = TASK_ROLES | {JOB}
TOP_KEYS = frozenset("deliverable kinds items edges limits".split())
LIMIT_KEYS = frozenset(("workers", "jobs", "local"))
WORKER_KEYS = frozenset("role repo effort command host ref batch".split())
KIND_FIELDS = ("worker", "produces", "criteria", "checks", "verify")
KIND_KEYS = frozenset((*KIND_FIELDS, "deliverable", "acceptance", "resources", "teardown", "card"))
ITEM_KEYS = KIND_KEYS | frozenset(
    "id brief kind after priority advances pick group repo effort command host ref batch needs research doc".split()
)
CHECK_KINDS = frozenset(("evidence", "job", "doc", "record"))
CARD_WORDS = frozenset(("card", "decision", "decision_card"))
REVIEW_KEYS = frozenset(("deterministic", "judgment", "block_successors", "reviewer_role", "max_rework"))
Bad = Callable[..., None]


class Issue(NamedTuple):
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


class DriveItem(NamedTuple):
    """Validated starting item ready to dispatch into the task DAG."""

    id: str
    deps: tuple[str, ...]
    task: Mapping[str, Any]


class DrivePlan(NamedTuple):
    """Validated drive definition returned by preflight and consumed by dispatch."""

    deliverable: str
    kinds: Mapping[str, Mapping[str, Any]]
    items: tuple[DriveItem, ...]
    first_generation: tuple[str, ...]
    limits: Mapping[str, int]


def format_issues(issues: Sequence[Issue]) -> str:
    """Format preflight issues with offending item, reason, and correction."""
    return "drive preflight failed:\n" + "\n".join(
        f"- [{i.item}] ({i.code}): {i.message} -> Fix: {i.fix}" for i in issues
    )


def text_of(val: Any) -> str | None:
    return val.strip() if isinstance(val, str) and val.strip() else None


def valid_name(val: Any) -> bool:
    return isinstance(val, str) and bool(NAME_RE.fullmatch(val))


def check_worker(raw: Any, item: str, bad: Bad) -> tuple[str | None, dict[str, Any]]:
    if isinstance(raw, str):
        role, opts = raw.strip(), {}
    elif isinstance(raw, Mapping):
        if ex := sorted(set(raw) - WORKER_KEYS):
            bad(item, f"unknown worker field {ex[0]!r}", f"use {', '.join(sorted(WORKER_KEYS))}")
        role, opts = text_of(raw.get("role")) or "", {k: v for k, v in raw.items() if k != "role"}
    else:
        bad(item, "worker must be a role or object", "set worker to a role or {'role': ...}")
        return None, {}
    if role not in VALID_ROLES:
        hint = "; mark cards with card: true" if role == "card" else ""
        bad(item, f"unknown worker role {role!r}", f"use {', '.join(sorted(VALID_ROLES))}{hint}")
        return None, opts
    return role, opts


def check_checks(raw: Any, item: str, bad: Bad) -> tuple[bool, set[str], bool]:
    if raw is None:
        return False, set(), False
    if isinstance(raw, list | tuple):
        ids, decide = set(), False
        for i, e in enumerate(raw):
            if isinstance(e, str):
                if not e.strip():
                    bad(item, f"{item}.checks[{i}] is blank", f"provide a check in {item}.checks[{i}]")
            elif not isinstance(e, Mapping) or not (set(e) - {"id"}):
                bad(item, f"{item}.checks[{i}] has no check spec", f"define {item}.checks[{i}]")
            else:
                cid = e.get("id")
                if cid is not None and (not valid_name(cid) or cid in ids):
                    bad(item, f"invalid or duplicate check id {cid!r}", f"use unique valid ids on {item!r}")
                elif cid is not None:
                    ids.add(cid)
                if e.get("kind") in CHECK_KINDS and cid is None:
                    bad(item, f"{item}.checks[{i}] requires 'id'", f"add 'id' to {item}.checks[{i}]")
                decide |= e.get("kind") == "doc" and e.get("doc_kind") == "decide"
        return bool(raw), ids, decide
    if isinstance(raw, Mapping):
        if raw and set(raw) <= REVIEW_KEYS and any(k in raw for k in ("deterministic", "judgment")):
            det, jud = raw.get("deterministic") or (), raw.get("judgment") or ()
            if not (isinstance(det, list | tuple) and isinstance(jud, list | tuple)):
                bad(item, "deterministic/judgment checks must be lists", f"fix {item}.checks")
                return False, set(), False
            return bool(det or jud), set(), False
        ok = {k for k, v in raw.items() if valid_name(k) and (text_of(v) or (isinstance(v, Mapping) and v))}
        if len(ok) != len(raw):
            bad(item, "invalid check mapping entry", f"use valid ids and non-empty specs in {item}.checks")
        return bool(raw), ok, False
    bad(item, "checks must be list or mapping", f"fix {item}.checks")
    return False, set(), False


def check_criteria(criteria: Any, acceptance: Any, item: str, bad: Bad) -> tuple[bool, list[str]]:
    has_any, refs = False, []
    if isinstance(criteria, str):
        if not (has_any := bool(criteria.strip())):
            bad(item, "criteria string is blank", f"fill or omit {item}.criteria")
    elif isinstance(criteria, list | tuple):
        for i, e in enumerate(criteria):
            if isinstance(e, Mapping) and e:
                refs += [r] if (r := text_of(e.get("check"))) else []
            elif not text_of(e):
                bad(item, f"{item}.criteria[{i}] is invalid", f"use non-empty string/object in {item}.criteria")
        has_any = bool(criteria)
    elif isinstance(criteria, Mapping):
        has_any = bool(criteria)
    elif criteria is not None:
        bad(item, "criteria must be string, list, or mapping", f"fix {item}.criteria")
    if acceptance is not None:
        if isinstance(acceptance, list | tuple) and all(text_of(x) for x in acceptance):
            has_any |= bool(acceptance)
        else:
            bad(item, "acceptance must be non-empty strings", f"fix {item}.acceptance")
    return has_any, refs


def check_teardown(raw: Any, item: str, valid_ids: set[str], downstream: set[str]) -> str | None:
    if text_of(raw):
        return None
    if not isinstance(raw, Mapping) or not raw:
        return "must name a teardown owner or downstream teardown item"
    owner, td = raw.get("owner"), raw.get("item")
    if owner is not None and not text_of(owner):
        return "teardown.owner must be non-empty"
    if td is not None and (not isinstance(td, str) or td not in valid_ids):
        return f"teardown.item {td!r} is not a defined item"
    if td is not None and (td == item or td not in downstream):
        return f"teardown.item {td!r} must be downstream of {item!r}"
    return None if (owner is not None or td is not None) else "teardown needs 'owner' or downstream 'item'"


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
        bad("drive", "drive must be an object", "pass deliverable, kinds, items, edges, limits")
        raise PreflightError(issues)
    if ex := sorted(set(raw) - TOP_KEYS):
        bad("drive", f"unknown field(s): {', '.join(ex)}", f"use {', '.join(sorted(TOP_KEYS))}")
    for req in sorted(TOP_KEYS - set(raw)):
        bad(req, f"missing required field {req!r}", f"add {req!r} to the drive definition")
    deliverable = text_of(raw.get("deliverable")) or ""
    if "deliverable" in raw and not deliverable:
        bad("deliverable", "deliverable must be non-empty", "describe what done means")

    limits: dict[str, int] = {}
    if isinstance(rl := raw.get("limits"), Mapping):
        if ex := sorted(set(rl) - LIMIT_KEYS):
            bad("limits", f"unknown limit(s): {', '.join(ex)}", f"use {', '.join(sorted(LIMIT_KEYS))}")
        for k in LIMIT_KEYS & set(rl):
            if type(v := rl[k]) is int and v >= 1:
                limits[k] = v
            else:
                bad(f"limits.{k}", f"limits.{k} must be int >= 1", f"set limits.{k} >= 1")
        if "workers" not in rl:
            bad("limits.workers", "missing required worker limit", "set limits.workers >= 1")
    elif "limits" in raw:
        bad("limits", "limits must be an object", "set limits to {'workers': N, ...}")

    kinds, kind_workers = {}, {}
    if isinstance(rk := raw.get("kinds"), Mapping):
        for name, spec in rk.items():
            loc = f"kinds.{name}"
            if not valid_name(name):
                bad(loc, f"invalid kind name {name!r}", "use [A-Za-z0-9._-] (1-64 chars)")
            elif not isinstance(spec, Mapping) or not spec:
                bad(loc, f"kind {name!r} must be a non-empty object", f"define fields on {loc}")
            else:
                if ex := sorted(set(spec) - KIND_KEYS):
                    bad(loc, f"unknown field(s): {', '.join(ex)}", f"remove {', '.join(ex)}")
                if "worker" in spec:
                    kind_workers[name] = check_worker(spec["worker"], loc, bad)
                kinds[name] = dict(spec)
    elif "kinds" in raw:
        bad("kinds", "kinds must be an object", "set kinds to a mapping (or {})")

    raw_items = raw.get("items")
    if "items" in raw and (not isinstance(raw_items, list | tuple) or not raw_items):
        bad("items", "items must be a non-empty list", "add starting items to items")
    entries, seen_ids = [], set()
    for i, e in enumerate(raw_items if isinstance(raw_items, list | tuple) else ()):
        if not isinstance(e, Mapping):
            bad(f"items[{i}]", "item must be an object", f"fix items[{i}]")
        elif not valid_name(iid := text_of(e.get("id"))):
            bad(f"items[{i}]", f"invalid item id {e.get('id')!r}", "use [A-Za-z0-9._-] (1-64 chars)")
        elif iid in seen_ids:
            bad(iid, f"duplicate item id {iid!r}", "give every item a unique id")
        else:
            assert iid is not None
            seen_ids.add(iid)
            entries.append((iid, e))

    prereqs: dict[str, list[str]] = {i: [] for i, _ in entries}
    succs: dict[str, list[str]] = {i: [] for i, _ in entries}
    raw_in = {i: 0 for i, _ in entries}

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

    if isinstance(re_list := raw.get("edges"), list | tuple):
        for i, edge in enumerate(re_list):
            loc = f"edges[{i}]"
            if not isinstance(edge, Mapping) or set(edge) != {"from", "to"}:
                bad(loc, "edge must be {'from': ID, 'to': ID}", f"fix {loc}")
            elif (src := text_of(edge.get("from"))) and (dst := text_of(edge.get("to"))):
                add_edge(src, dst, loc)
            else:
                bad(loc, "edge endpoints must be non-empty", f"set from and to on {loc}")
    elif "edges" in raw:
        bad("edges", "edges must be a list", "set edges to a list of {'from', 'to'} (or [])")

    for iid, e in entries:
        if "after" in e:
            if isinstance(af := e["after"], list | tuple) and all(text_of(d) for d in af):
                for dep in af:
                    add_edge(dep.strip(), iid, iid)
            else:
                bad(iid, "after must be a list of item ids", f"fix {iid}.after")

    for cyc in find_cycles([i for i, _ in entries], succs):
        chain = " -> ".join(cyc)
        bad(cyc[0], f"dependency cycle: {chain}", f"remove or reverse an edge in {chain}", "cycle")

    roles, cards, res_checks, built = {}, [], [], []
    for iid, e in entries:
        if ex := sorted(set(e) - ITEM_KEYS):
            bad(iid, f"unknown field(s): {', '.join(ex)}", f"remove {', '.join(ex)} from {iid!r}")
        if not (brief := text_of(e.get("brief")) or ""):
            bad(iid, "brief must be non-empty", f"add a non-empty 'brief' to {iid!r}")
        kname, kspec = e.get("kind"), {}
        if kname is not None and not (isinstance(kname, str) and kname in kinds):
            bad(iid, f"unknown kind {kname!r}", f"define {kname!r} or use: {', '.join(sorted(kinds)) or 'none'}")
        elif isinstance(kname, str):
            kspec = kinds[kname]

        def eff(k: str) -> Any:
            return e[k] if k in e else kspec.get(k)

        if "worker" in e:
            role, wopts = check_worker(e["worker"], iid, bad)
        elif isinstance(kname, str) and kname in kind_workers:
            role, wopts = kind_workers[kname]
        else:
            role, wopts = None, {}
            bad(iid, "missing worker role", f"set 'worker' on {iid!r}" + (f" or kind {kname!r}" if kspec else ""))
        if role is not None:
            roles[iid] = role

        if type(priority := e.get("priority", 0)) is not int:
            bad(iid, "priority must be an integer", f"set {iid}.priority to int")
            priority = 0
        base_needs = dict(rn) if isinstance(rn := e.get("needs"), Mapping) else {}
        if rn is not None and not isinstance(rn, Mapping):
            bad(iid, "needs must be an object", f"fix {iid}.needs")
        repo, effort = e.get("repo", wopts.get("repo")), e.get("effort", wopts.get("effort"))
        cmd = e.get("command", wopts.get("command", base_needs.get("command")))
        hk = e.get("host", wopts.get("host", base_needs.get("host")))
        ref, batch = e.get("ref", wopts.get("ref", base_needs.get("ref"))), e.get("batch", wopts.get("batch", False))
        if not isinstance(batch, bool):
            bad(iid, "batch must be bool", f"set {iid}.batch to bool")
        if effort is not None and effort not in ("high", "xhigh"):
            bad(iid, f"invalid effort {effort!r}", "use 'high' or 'xhigh'")
        if repo is not None and (not isinstance(repo, str) or not VALID_REPO.fullmatch(repo)):
            bad(iid, f"invalid repo {repo!r}", "use owner/repo format")
        if role == "implement" and not repo:
            bad(iid, "implement worker requires repo", f"set 'repo' on {iid!r}")
        if role == JOB:
            if not text_of(cmd):
                bad(iid, "job worker requires command", f"set 'command' on {iid!r}")
            if hk is not None and hk not in (BOX, "local"):
                bad(iid, f"unknown job host {hk!r}", "use 'box' or 'local'")
            if not local and hk == "local":
                bad(iid, "remote run may schedule only box jobs", f"set {iid}.host to 'box'")
            if ref is not None and (not isinstance(ref, str) or not VALID_REF.fullmatch(ref)):
                bad(iid, f"invalid ref {ref!r}", f"set {iid}.ref to a valid git ref")

        has_crit, crit_refs = check_criteria(eff("criteria"), eff("acceptance"), iid, bad)
        has_chk, chk_ids, decide_doc = check_checks(eff("checks"), iid, bad)
        rv = eff("verify")
        if rv is not None and not isinstance(rv, bool | str | Mapping):
            bad(iid, "verify must be bool, string, or mapping", f"fix {iid}.verify")
        ver = rv if isinstance(rv, bool) else bool(text_of(rv) or (isinstance(rv, Mapping) and rv))
        if has_crit and not (has_chk or ver):
            where = f" on {iid!r} (or kind {kname!r})" if kspec else f" on {iid!r}"
            bad(iid, "criteria with no check or verification", f"add checks or verify{where}", "unverified_criteria")
        for cid in crit_refs:
            if cid not in chk_ids:
                bad(iid, f"unknown check {cid!r} in criteria", f"define {cid!r} in {iid}.checks", "unverified_criteria")

        if "doc" in e:
            if not isinstance(rd := e["doc"], Mapping):
                bad(iid, "card doc must be an object", f"fix {iid}.doc")
            else:
                try:
                    if not (doc.Doc.of(rd).options and doc.check_options(rd, reasons=True) is None):
                        bad(iid, "card doc requires an options block", f"add options to {iid}.doc")
                except (doc.DocError, TypeError) as err:
                    bad(iid, f"invalid card doc: {err}", f"fix {iid}.doc")

        if (raw_card := eff("card")) is not None and not isinstance(raw_card, bool):
            bad(iid, "card must be bool", f"set {iid}.card to bool")
        card_prod = any(
            (isinstance(p, str) and p.strip().lower() in CARD_WORDS)
            or (isinstance(p, Mapping) and str(p.get("kind") or p.get("type") or "").strip().lower() in CARD_WORDS)
            for p in (eff("produces"), eff("deliverable"))
        )
        is_card = bool(raw_card) or card_prod or decide_doc or "doc" in e
        refs: list[str] = []
        if "research" in e:
            if isinstance(rs := e["research"], list | tuple) and all(text_of(r) for r in rs):
                refs = [r.strip() for r in rs]
            else:
                bad(iid, "research must be non-empty strings", f"fix {iid}.research")
        if is_card:
            cards.append((iid, refs))
        if (raw_res := eff("resources")) is not None:
            if isinstance(raw_res, list | tuple):
                if raw_res:
                    res_checks.append((iid, list(raw_res), eff("teardown")))
            else:
                bad(iid, "resources must be a list", f"fix {iid}.resources")

        needs: dict[str, Any] = base_needs | {"drive_item": iid} | ({"batch": True} if batch else {})
        if role == JOB and text_of(cmd):
            needs |= {"command": cmd.strip(), "host": hk or BOX} | ({"ref": ref} if ref else {})
        if kspec:
            over = {k: e[k] for k in KIND_FIELDS if k in e}
            needs |= {"kind": kname} | ({"overrides": over} if over else {})
        else:
            needs |= {k: e[k] for k in (*KIND_FIELDS, "deliverable", "acceptance") if k in e}
        opt_fields = {
            "resources": raw_res,
            "teardown": eff("teardown"),
            "card": True if is_card else None,
            "research": refs or None,
            "doc": e.get("doc"),
        }
        needs |= {k: v for k, v in opt_fields.items() if v is not None}
        task = {
            "brief": brief,
            "needs": needs,
            "role": role or "",
            "repo": repo,
            "effort": effort,
            "priority": priority,
            "group": e.get("group") if isinstance(e.get("group"), str) else None,
            "advances": str(e.get("advances") or ""),
            "pick": str(e.get("pick") or ""),
        }
        built.append(DriveItem(iid, tuple(prereqs[iid]), task))

    for iid, res_list, item_td in res_checks:
        down = reachable(iid, succs)
        for i, res in enumerate(res_list):
            if not (text_of(res) or (isinstance(res, Mapping) and res)):
                bad(iid, f"{iid}.resources[{i}] is empty", f"describe resource {i}")
                continue
            label = (
                res.strip()
                if isinstance(res, str)
                else str(res.get("name") or res.get("kind") or res.get("id") or f"resources[{i}]")
            )
            td = res["teardown"] if isinstance(res, Mapping) and "teardown" in res else item_td
            if (why := check_teardown(td, iid, seen_ids, down)) is not None:
                fix = f"add teardown owner or downstream item on {iid!r}"
                bad(iid, f"resource {label!r} lacks teardown ({why})", fix, "missing_teardown")

    for iid, refs in cards:
        if not refs and not any(roles.get(a) == "research" for a in reachable(iid, prereqs)):
            fix = f"add edge from a research item to {iid!r} or cite {iid}.research"
            bad(iid, f"card {iid!r} has no supporting research", fix, "unsupported_card")

    gen0 = tuple(it.id for it in built if raw_in[it.id] == 0 and it.task["role"] in TASK_ROLES)
    if (wlim := limits.get("workers")) is not None and entries and len(gen0) < wlim:
        msg = f"first generation has {len(gen0)} worker(s), narrower than limits.workers ({wlim})"
        fix = f"add {wlim - len(gen0)} gen-0 worker(s) or lower limits.workers"
        bad("limits.workers", msg, fix, "narrow_first_gen")

    if issues:
        raise PreflightError(issues)
    return DrivePlan(deliverable, kinds, tuple(built), gen0, limits)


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
            kf = {k: spec[k] for k in KIND_FIELDS if k in spec}
            kf |= {"produces": spec["deliverable"]} if "produces" not in kf and "deliverable" in spec else {}
            kf |= {"criteria": spec["acceptance"]} if "criteria" not in kf and "acceptance" in spec else {}
            if kf:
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
