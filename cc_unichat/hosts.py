from __future__ import annotations

import asyncio
import json
import os
import re
from collections.abc import AsyncIterator, Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from . import config
from .model import Decision, Lane, Run, State, Task

PROFILES = config.settings()
CAPS = {int(rank): cap for rank, cap in PROFILES["caps"].items()}
LOCAL, BOXES = PROFILES["hosts"]["local"], PROFILES["hosts"]["boxes"]
META, CURSOR, CURSOR_API, JOB, BOX, HOLD_BOX = "lane-meta", "cursor", "https://api.cursor.com", "job", "box", "hold-box"
EVIDENCE_CHARS = 200_000
TERMINAL = frozenset({"FINISHED", "ERROR", "CANCELLED", "EXPIRED", "ARCHIVED"})
CURSOR_OWNERS = frozenset(o.lower() for o in PROFILES["hosts"].get("cursor_owners", ()))
CURSOR_ENVS: dict[str, dict[str, str]] = {}
ENV_INFLIGHT: dict[str, asyncio.Task[dict[str, str]]] = {}
VALID_REPO = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$")
VALID_REF = re.compile(r"^[A-Za-z0-9._/][A-Za-z0-9._/@~^+-]*$")
SSE = tuple[str | None, str, dict[str, Any]]
Slots = dict[str | None, list[tuple[str, Task | None]]]


def reachable(starts: Iterable[str], adj: Callable[[str], Iterable[str]]) -> set[str]:
    seen, stack = set(), list(starts)
    while stack:
        if (cur := stack.pop()) not in seen:
            seen.add(cur)
            stack.extend(adj(cur))
    return seen


def valid_work(
    role: Any, opts: Mapping[str, Any], *, local: bool = True, roles: Collection[str] | None = None
) -> list[str]:
    repo, effort, cmd, ref = (opts.get(k) for k in ("repo", "effort", "command", "ref"))
    if role == JOB:
        from . import changes  # changes imports hosts

        hk = BOX if opts.get("host") is None else opts.get("host")
        checks = [
            (not isinstance(cmd, str) or not cmd.strip(), "a job needs a command"),
            (hk not in (BOX, "local"), f"unknown job host {hk}: expected box or local"),
            (hk == "local" and not local, "a remote run may schedule only box jobs"),
            (ref is not None and (not isinstance(ref, str) or not VALID_REF.fullmatch(ref)), f"invalid --ref {ref!r}"),
            (isinstance(ref, str) and re.fullmatch(r"[0-9a-fA-F]{7,39}", ref), f"--ref {ref!r}: use full 40-char SHA"),
            (hk == "local" and bool(ref) and not repo, "--ref with --host local requires --repo"),
            (hk == "local" and isinstance(repo, str) and not changes.repo(repo).clone, changes.NO_CLONE.format(repo)),
            (effort is not None, "job cannot set effort"),
        ]
    else:
        allowed = PROFILES["role"] if roles is None else roles
        if not isinstance(role, str) or role not in allowed:
            return [f"unknown role {role}: expected one of {', '.join(allowed)}"]
        bad = [k for k in ("command", "host", "ref") if opts.get(k) is not None]
        checks = [
            (role == "implement" and not (isinstance(repo, str) and repo.strip()), "--role implement needs --repo"),
            (effort not in (None, "high", "xhigh"), f"invalid effort {effort!r}: expected high or xhigh"),
            (bool(bad), f"{role} worker cannot set {', '.join(bad)}"),
        ]
    bad_repo = repo is not None and (not isinstance(repo, str) or not VALID_REPO.fullmatch(repo))
    if bad_repo and not (role == "implement" and not (isinstance(repo, str) and repo.strip())):
        checks.append((True, f"invalid --repo {repo!r}: expected owner/repo"))
    return [msg for failed, msg in checks if failed]


def deps(task: Task) -> tuple[str, ...]:
    return tuple(dict.fromkeys(d for d in task.after if isinstance(d, str) and d))


def generations(state: State) -> dict[str, int]:
    memo: dict[str, int] = {}

    def depth(tid: str, stack: frozenset[str] = frozenset()) -> int:
        if tid in memo:
            return memo[tid]
        if not isinstance(t := state.subjects.get(tid), Task) or tid in stack:
            return 0
        nxt = stack | {tid}
        g = max((depth(d, nxt) + 1 for d in deps(t) if isinstance(state.subjects.get(d), Task)), default=0)
        return memo.setdefault(tid, g)

    return {t.id: depth(t.id) for t in state.of(Task)}


def run_fenced(state: State, run: Run) -> bool:
    return isinstance(t := state.subjects.get(run.about), Task) and seq(run.id) < t.needs.get("fence_seq", 0)


def latest_run(state: State, task_id: str) -> Run | None:
    fence = t.needs.get("fence_seq", 0) if isinstance(t := state.subjects.get(task_id), Task) else 0
    runs = (r for r in state.of(Run) if r.about == task_id and r.role != "judge" and r.finished is not None)
    return max((r for r in runs if seq(r.id) >= fence), key=lambda r: (r.finished or 0.0, seq(r.id)), default=None)


def gate_result(state: State, task: Task) -> str | None:
    if task.outcome == "advised" and task.why:
        return task.why
    return last.result if (last := latest_run(state, task.id)) and last.result is not None else task.why


def dep_state(state: State, dep_id: str, *, always: bool = False, yield_for: str | None = None) -> str:
    match state.subjects.get(dep_id):
        case Task(role="parent"):
            return "invalid"
        case Task() as t:
            if always:
                return "ready" if not t.open or failed_ancestor(state, t) else "waiting"
            ok = t.outcome in ("ok", "advised") or (yield_for is not None and t.needs.get("for") == yield_for)
            return "waiting" if t.open else "ready" if ok else (t.outcome or "failed")
        case Decision() as d:
            return "waiting" if d.open else "ready" if d.answer is not None and d.closed is None else "withdrawn"
        case _:
            return "missing"


def blockers(state: State, task: Task) -> tuple[list[str], list[str]]:
    w, f, always = [], [], set(task.needs.get("always_after") or ())
    for d in deps(task):
        if (st := dep_state(state, d, always=d in always, yield_for=task.id)) != "ready":
            (w if st == "waiting" else f).append(d)
    return w, f


def blocked_by(state: State, task: Task) -> dict[str, str]:
    w, f = blockers(state, task)
    if not (w or f):
        return {}
    out: dict[str, str] = {}
    for d in deps(task):
        if d in f:
            out[d] = dep_state(state, d)
        elif d in w:
            if isinstance(s := state.subjects[d], Decision):
                out[d] = "open"
            else:
                out[d] = "running" if d in state.running_about else "blocked" if any(blockers(state, s)) else "queued"
    return out


def failed_ancestor(state: State, task: Task) -> bool:
    def adj(u: str) -> list[str]:
        return blockers(state, t)[0] if isinstance(t := state.subjects.get(u), Task) else []

    nodes = {task.id} | reachable(blockers(state, task)[0], adj)
    return any(blockers(state, s)[1] for i in nodes if isinstance(s := state.subjects.get(i), Task))


def runnable(state: State, task: Task) -> bool:
    return task.open and task.wait.deadline is None and task.role != "parent" and not any(blockers(state, task))


def task_order(gens: Mapping[str, int], task: Task) -> tuple[int, int, int, int]:
    return (-task.priority, -gens.get(task.id, 0), seq(task.id), task.needs.get("order", 0))


def teardowns(state: State, lane_id: str) -> set[tuple[str, str]]:
    works = [t for t in state.of(Task) if t.lane == lane_id and t.needs.get("node") == "work"]
    ran = {r.about for r in state.of(Run) if r.role != "judge" and (r.started is not None or r.stream)}
    return {(t.ask, d) for t in works if t.id in ran and not t.needs.get("dropped") and (d := t.needs.get("teardown"))}


def queued(state: State) -> list[Task]:
    busy = {r.about for r in state.live(Run) if r.role != "judge" and not run_fenced(state, r)}
    stopped, gens = {ln.id for ln in state.of(Lane) if ln.stopped is not None}, generations(state)
    live = [t for t in state.live(Task) if t.id not in busy]
    tds = {k for lid in stopped & {t.lane for t in live} for k in teardowns(state, lid)}
    live = [t for t in live if t.lane not in stopped or (t.ask, t.needs.get("item")) in tds]
    waiting = [t for t in live if runnable(state, t)]
    return sorted(waiting, key=lambda t: (t.rank, t.lane == META, *task_order(gens, t), t.id))


def work_ref(task: Task, head: str | None, remote: bool) -> str | None:
    return head if head and (task.repo or (remote and PROFILES["hosts"].get("box_checkout"))) else task.needs.get("ref")


def dep_evidence(state: State, task: Task, *, inline: bool = True) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for d in deps(task):
        match state.subjects.get(d):
            case Task(wait=None) as dep:
                wid = dep.needs.get("work") if dep.needs.get("node") in ("check", "review") else None
                src = w if isinstance(w := state.subjects.get(wid or ""), Task) else dep
                last = latest_run(state, src.id)
                head = last.head if last else None
                row = {"id": src.id, "kind": "task", "role": src.role, "title": src.title or src.brief[:160]}
                if task.needs.get("node") == "review" and src.id == task.needs.get("work"):
                    row |= {"brief": src.brief} | ({"work": sw} if (sw := src.needs.get("shared_work")) else {})
                extra: dict[str, Any] = {
                    "outcome": src.outcome,
                    "run": last.id if last else None,
                    **({"result": last.result if last else src.why} if inline else {}),
                }
                ref = work_ref(src, head, bool(last and host(last) != "local"))
                extra |= ({"repo": src.repo} if src.repo else {}) | ({"ref": ref} if ref else {})
                if chks := [
                    {"id": c.needs.get("check_id", c.id), "outcome": c.outcome}
                    | (
                        {"result": gate_result(state, c)}
                        if inline
                        else {"task": c.id, "run": cr.id if (cr := latest_run(state, c.id)) else None}
                    )
                    | ({"repo": c.repo} if c.repo else {})
                    | ({"ref": r} if (r := work_ref(c, head, c.needs.get("host", BOX) != "local")) else {})
                    for cid in src.needs.get("children") or ()
                    if isinstance(c := state.subjects.get(cid), Task) and not c.open and c.needs.get("node") == "check"
                ]:
                    extra["checks"] = chks
                if src.id != dep.id:
                    gr = latest_run(state, dep.id)
                    gate = {"gate_result": gate_result(state, dep)} if inline else {"gate_run": gr.id if gr else None}
                    extra |= {"gate": dep.id, "gate_outcome": dep.outcome} | gate
                rows.append(row | extra)
            case Decision(wait=None, answer=str() as ans, closed=None) as dec:
                row = {"id": dec.id, "kind": "decision", "title": dec.title or dec.doc.get("title")}
                rows.append(row | {"answer": ans, "picked": list(dec.picked)})
    if inline and len(json.dumps(rows, default=sorted)) > EVIDENCE_CHARS:
        return dep_evidence(state, task, inline=False)
    return rows


def seq(id: str) -> int:
    return int(head) if (head := id.split("-")[1].split(".")[0] if "-" in id else "").isdigit() else 0


def pool_cap(state: State, task: Task, pool: str) -> int:
    budget, lane = state.subjects.get("budget"), state.subjects.get(task.lane)
    repo_name = task.repo or (lane.context.partition(":")[0] if isinstance(lane, Lane) and lane.context else None)
    rc = getattr(budget, "repo_caps", None) or {}
    if repo_name and isinstance(over := rc.get(repo_name), Mapping) and pool in over:
        return int(over[pool])
    if pool == "jobs":
        return int(jc) if (jc := getattr(budget, "job_caps", None)) is not None else BOXES
    caps = getattr(budget, "caps", None)
    return caps if isinstance(caps, int) else int(caps[str(task.rank)]) if caps else CAPS[task.rank]


def drive_key(task: Task) -> int | None:
    return seq(task.id) if task.needs.get("node") and "." in task.id else None


def occupancy(state: State, runs: Iterable[Run] | None = None, *, exclude: str | None = None) -> Slots:
    occ: Slots = {}
    for r in (r for r in (state.live(Run) if runs is None else runs) if r.held is None and r.id != exclude):
        if r.role == JOB:
            occ.setdefault(None, []).append((r.id, t if isinstance(t := state.subjects.get(r.about), Task) else None))
        if capped(r.role) and isinstance(t := state.subjects.get(r.about), Task) and t.role != JOB:
            occ.setdefault(t.lane, []).append((r.id, t))
    return occ


def running(state: State, task: Task, *, exclude: str | None = None, occ: Slots | None = None) -> tuple[list[str], int]:
    pool = (occupancy(state, exclude=exclude) if occ is None else occ).get(None if task.role == JOB else task.lane, ())
    held, cap = [r for r, _ in pool], pool_cap(state, task, "jobs" if task.role == JOB else "agents")
    if lim := task.needs.get("pool_limit"):
        dlim, drive = min(cap, int(lim)), drive_key(task)
        dheld = held if drive is None else [r for r, t in pool if t and t.lane == task.lane and drive_key(t) == drive]
        return (dheld, dlim) if drive is None or len(dheld) >= dlim or len(held) < cap else (held, cap)
    return held, cap


def capped(role: str) -> bool:
    return role not in ("owner", "side", "judge", "parent")


def host(run: Run) -> str | None:
    if run.role == JOB:
        return "local" if run.host == "local" else BOX
    return PROFILES["role"].get(run.role, {}).get("host")


def local(run: Run) -> bool:
    return host(run) == "local"


def boxed(subject: Task | Run) -> bool:
    if isinstance(subject, Run):
        return host(subject) in ("remote", BOX)
    if subject.role == JOB:
        return subject.needs.get("host") != "local"
    return PROFILES["role"].get(subject.role, {}).get("host") == "remote"


def lane_caps(state: State, lane: Lane) -> dict[str, Any]:
    live = [r for r in state.live(Run) if r.held is None]
    occ, t = occupancy(state, live), Task(id="", wait=None, ask="", lane=lane.id, brief="", rank=lane.rank)
    return {
        "agents": {"in_use": len(occ.get(lane.id, ())), "cap": pool_cap(state, t, "agents"), "scope": "lane"},
        "jobs": {"in_use": len(occ.get(None, ())), "cap": pool_cap(state, t, "jobs"), "scope": "shared"},
        "local": {"in_use": sum(1 for r in live if local(r)), "cap": PROFILES["hosts"]["local"], "scope": "machine"},
    }


def holds(run: Run) -> bool:
    return host(run) in ("remote", CURSOR, BOX)


def parse_json(raw: bytes | str) -> dict[str, Any]:
    try:
        return val if isinstance(val := json.loads(raw), dict) else {}
    except ValueError:
        return {}


def price(
    model: str, usage: Mapping[str, Any], prices: Mapping[str, Mapping[str, float]] = PROFILES["prices"]
) -> float:
    rates = prices.get(model) or next((r for family, r in prices.items() if family in model), prices["opus"])
    counts = usage | (usage.get("cache_creation") or {})
    geo = 1.1 if usage.get("inference_geo") == "us" else 1.0
    return geo * sum(counts.get(k, 0) * rate for k, rate in rates.items()) / 1_000_000


def repo_key(raw: str) -> str:
    u = raw.strip().lower().removeprefix("https://").removeprefix("http://").removeprefix("www.")
    return u.rstrip("/").removesuffix(".git").rstrip("/")


def single_repo(env: Mapping[str, Any], key: str) -> bool:
    return [repo_key(str(r.get("url") or "")) for r in env.get("repos", ())] == [key]


def cursor_error(r: httpx.Response) -> tuple[str | None, str]:
    body = parse_json(r.content)
    err = raw if isinstance(raw := body.get("error"), Mapping) else body
    code = str(c) if (c := err.get("code")) else None
    detail = ": ".join(str(v) for k in ("code", "message") if (v := err.get(k)))
    return code, f"HTTP {r.status_code}" + (f" {detail}" if detail else "")


@dataclass
class CursorCloud:
    api_key: str
    transport: httpx.AsyncBaseTransport | None = None

    async def call(self, method: str, path: str, *, ok: tuple[int, ...] = (), **kw: Any) -> httpx.Response:
        hdrs = {"Authorization": f"Bearer {self.api_key}", **kw.pop("headers", {})}
        async with httpx.AsyncClient(base_url=CURSOR_API, headers=hdrs, transport=self.transport, timeout=30.0) as c:
            r = await c.request(method, path, **kw)
            return r if r.status_code in ok else r.raise_for_status()

    async def agent(self, aid: str) -> dict[str, Any] | None:
        r = await self.call("GET", f"/v1/agents/{aid}", ok=(404,))
        return None if r.status_code == 404 else {"agent": (a := r.json()), "run": {"id": a.get("latestRunId")}}

    async def create(
        self, text: str, *, model: Mapping[str, Any], env: Mapping[str, Any], name: str = "", agent_id: str = ""
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"prompt": {"text": text}, "model": dict(model), "env": dict(env)}
        body |= ({"name": name[:100]} if name else {}) | ({"agentId": agent_id} if agent_id else {})
        err: Exception = RuntimeError(f"agent {agent_id} missing after 409")
        try:
            r = await self.call("POST", "/v1/agents", ok=(409,) if agent_id else (), json=body)
            if r.status_code != 409:
                return r.json()
        except (httpx.RequestError, httpx.HTTPStatusError, ValueError) as e:
            if not agent_id or (isinstance(e, httpx.HTTPStatusError) and e.response.status_code < 500):
                raise
            err = e
        if found := await self.agent(agent_id):
            return found
        raise err

    async def find_environments(self, key: str) -> list[dict[str, Any]]:
        found, cursor = [], {}
        while True:
            page = (await self.call("GET", "/v1/environments", params={"limit": 100, **cursor})).json()
            found += [e for e in page["items"] if single_repo(e, key)]
            if not (cursor := {"cursor": page["nextCursor"]} if page.get("nextCursor") else {}):
                break
        return found

    async def create_environment(self, repo: str, slug: str, key: str) -> dict[str, str]:
        url = f"https://github.com/{repo}"
        body = {"owner": "personal", "name": slug, "repos": [{"url": url}], "repoFile": {"url": url}}
        try:
            r = await self.call("POST", "/v1/environments", ok=(409,), json=body)
            if r.status_code == 409:
                if len(again := await self.find_environments(key)) == 1:
                    return {"type": "cloud", "id": str(again[0]["id"])}
                err = e if isinstance(e := parse_json(r.content).get("error"), Mapping) else {}
                if not again and (eid := err.get("environmentId")):
                    got = await self.call("GET", f"/v1/environments/{eid}", ok=(404,))
                    if got.status_code == 200 and single_repo(parse_json(got.content), key):
                        return {"type": "cloud", "id": str(eid)}
                raise RuntimeError(f"Cursor environment create failed for {repo}: {cursor_error(r)[1]}")
        except httpx.HTTPError as err:
            why = cursor_error(err.response)[1] if isinstance(err, httpx.HTTPStatusError) else repr(err)
            raise RuntimeError(f"Cursor environment create failed for {repo}: {why}") from err
        if not (eid := parse_json(r.content).get("id")):
            raise RuntimeError(f"Cursor environment create failed for {repo}: response missing id")
        return {"type": "cloud", "id": str(eid)}

    async def resolve_environment(self, repo: str, slug: str, owner: str) -> dict[str, str]:
        try:
            key = f"github.com/{slug}"
            if len(found := await self.find_environments(key)) == 1:
                env = {"type": "cloud", "id": str(found[0]["id"])}
            elif found:
                msg = f"{len(found)} Cursor environments hold only {repo}; its unichat config must name one"
                raise RuntimeError(msg)
            elif owner.lower() in CURSOR_OWNERS:
                env = await self.create_environment(repo, slug, key)
            else:
                why = f"auto-create is only for {', '.join(sorted(CURSOR_OWNERS))} repos; " if CURSOR_OWNERS else ""
                raise RuntimeError(f"0 Cursor environments hold only {repo}; {why}its unichat config must name one")
            CURSOR_ENVS[slug] = env
            return env
        finally:
            if ENV_INFLIGHT.get(slug) is asyncio.current_task():
                ENV_INFLIGHT.pop(slug, None)

    async def environment(self, repo: str) -> dict[str, str]:
        owner, sep, name = repo.strip().partition("/")
        if not (owner and sep and name and "/" not in name):
            raise RuntimeError(f"invalid repository {repo!r}; expected owner/name")
        slug = f"{owner}/{name}".lower()
        if (cached := CURSOR_ENVS.get(slug)) is not None:
            return dict(cached)
        if (pending := ENV_INFLIGHT.get(slug)) is None:
            pending = asyncio.create_task(self.resolve_environment(f"{owner}/{name}", slug, owner))
            ENV_INFLIGHT[slug] = pending
            pending.add_done_callback(lambda t: None if t.cancelled() else t.exception())
        return dict(await asyncio.shield(pending))

    async def followup(self, aid: str, text: str, *, steer: bool = False) -> dict[str, Any]:
        body = {"prompt": {"text": text}} | ({"delivery": "steer"} if steer else {})
        r = await self.call("POST", f"/v1/agents/{aid}/runs", ok=(409,), json=body)
        if r.status_code == 409 and "agent_archived" in r.text:
            await self.call("POST", f"/v1/agents/{aid}/unarchive")
            r = await self.call("POST", f"/v1/agents/{aid}/runs", ok=(409,), json=body)
        if r.status_code == 409 and not steer:
            return await self.followup(aid, text, steer=True)
        return r.raise_for_status().json()

    async def status(self, aid: str, rid: str | None = None) -> dict[str, Any]:
        if not rid and not (rid := (a := (await self.call("GET", f"/v1/agents/{aid}")).json()).get("latestRunId")):
            return a
        return (await self.call("GET", f"/v1/agents/{aid}/runs/{rid}")).json()

    async def usage_scoped(self, aid: str, rid: str | None = None) -> tuple[dict[str, Any], float, bool]:
        r = await self.call("GET", f"/v1/agents/{aid}/usage", ok=(404,), params={"runId": rid} if rid else None)
        b = {} if r.status_code == 404 else r.json()
        runs = b["runs"] if rid and isinstance(b.get("runs"), list) else None
        hit = (x for x in runs or () if rid in (ids := (x.get("runId"), x.get("id"))) or not (any(ids) or runs[1:]))
        src = (next(hit, None) or {}) if runs is not None else {"usage": b.get("totalUsage"), "cost": b.get("cost")}
        u, c = src.get("usage") or {}, src.get("cost") or {}
        return u, float(c.get("chargedCents", c.get("rawCostCents", 0.0))) / 100, runs is not None

    async def stream(self, aid: str, *, last_event_id: str | None = None) -> AsyncIterator[SSE]:
        hdrs = {"Authorization": f"Bearer {self.api_key}", "Accept": "text/event-stream"}
        hdrs |= {"Last-Event-ID": last_event_id} if last_event_id else {}
        async with httpx.AsyncClient(base_url=CURSOR_API, headers=hdrs, transport=self.transport) as c:
            async with c.stream("GET", f"/v1/agents/{aid}/stream", timeout=httpx.Timeout(30.0, read=120.0)) as r:
                if r.status_code in (409, 410):
                    return
                r.raise_for_status()
                ev: dict[str, Any] = {"data": []}
                async for line in r.aiter_lines():
                    if not line and (ev["data"] or "event" in ev):
                        yield ev.get("id"), ev.get("event", "message"), parse_json("\n".join(ev["data"]))
                        ev = {"data": []}
                    elif (k := line.partition(":")[0]) in ("id", "event"):
                        ev[k] = line.partition(":")[2].strip()
                    elif line.startswith("data:"):
                        ev["data"].append(line[5:].lstrip())
                if ev["data"] or "event" in ev:
                    yield ev.get("id"), ev.get("event", "message"), parse_json("\n".join(ev["data"]))

    async def cancel(self, aid: str, rid: str | None = None) -> None:
        if rid := rid or (await self.call("GET", f"/v1/agents/{aid}")).json().get("latestRunId"):
            await self.call("POST", f"/v1/agents/{aid}/runs/{rid}/cancel", ok=(409,))

    async def archive(self, aid: str) -> None:
        await self.call("POST", f"/v1/agents/{aid}/archive")


def cursor_client() -> CursorCloud:
    key = os.environ.get("CURSOR_API_KEY", "").strip()
    if not key and (path := Path.home() / ".config/cursor/api-key").exists():
        key = path.read_text().strip()
    if not key:
        raise RuntimeError("CURSOR_API_KEY is not set and ~/.config/cursor/api-key is missing")
    return CursorCloud(key)
