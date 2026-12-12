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
META, CURSOR, CURSOR_API, JOB, BOX = "lane-meta", "cursor", "https://api.cursor.com", "job", "box"
TERMINAL = frozenset({"FINISHED", "ERROR", "CANCELLED", "EXPIRED", "ARCHIVED"})
CURSOR_OWNERS = frozenset(o.lower() for o in PROFILES["hosts"].get("cursor_owners", ()))
CURSOR_ENVS: dict[str, dict[str, str]] = {}
ENV_INFLIGHT: dict[str, asyncio.Task[dict[str, str]]] = {}
VALID_REPO = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$")
VALID_REF = re.compile(r"^[A-Za-z0-9._/][A-Za-z0-9._/@~^+-]*$")
SSE = tuple[str | None, str, dict[str, Any]]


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
        hk = BOX if opts.get("host") is None else opts.get("host")
        checks = [
            (not isinstance(cmd, str) or not cmd.strip(), "a job needs a command"),
            (hk not in (BOX, "local"), f"unknown job host {hk}: expected box or local"),
            (hk == "local" and not local, "a remote run may schedule only box jobs"),
            (ref is not None and (not isinstance(ref, str) or not VALID_REF.fullmatch(ref)), f"invalid --ref {ref!r}"),
            (hk == "local" and bool(ref) and not repo, "--ref with --host local requires --repo"),
            (effort is not None, "job cannot set effort"),
        ]
    else:
        allowed = PROFILES["role"] if roles is None else roles
        if not isinstance(role, str) or role not in allowed:
            return [f"unknown role {role}: expected one of {', '.join(allowed)}"]
        bad = [k for k in ("command", "host", "ref") if opts.get(k) is not None]
        checks = [
            (role == "implement" and not (isinstance(repo, str) and repo.strip()), "--role implement needs --repo"),
            (
                effort is not None and effort not in ("high", "xhigh"),
                f"invalid effort {effort!r}: expected high or xhigh",
            ),
            (bool(bad), f"{role} worker cannot set {', '.join(bad)}"),
        ]
    bad_repo = repo is not None and (not isinstance(repo, str) or not VALID_REPO.fullmatch(repo))
    if bad_repo and not (role == "implement" and not (isinstance(repo, str) and repo.strip())):
        checks.append((True, f"invalid --repo {repo!r}: expected owner/repo"))
    return [msg for failed, msg in checks if failed]


def deps(task: Task) -> tuple[str, ...]:
    raw = (*task.after, *(a if isinstance(a := task.needs.get("after"), list | tuple) else ()))
    return tuple(dict.fromkeys(d for d in raw if isinstance(d, str) and d))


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


def dep_state(state: State, dep_id: str, *, always: bool = False) -> str:
    match state.subjects.get(dep_id):
        case Task(role="parent"):
            return "invalid"
        case Task() as t:
            if always:
                return "ready" if not t.open or failed_ancestor(state, t) else "waiting"
            return "waiting" if t.open else "ready" if t.outcome == "ok" else (t.outcome or "failed")
        case Decision() as d:
            return "waiting" if d.open else "ready" if d.answer is not None and d.closed is None else "withdrawn"
        case _:
            return "missing"


def blockers(state: State, task: Task) -> tuple[list[str], list[str]]:
    w, f, always = [], [], set(task.needs.get("always_after") or ())
    for d in deps(task):
        if (st := dep_state(state, d, always=d in always)) != "ready":
            (w if st == "waiting" else f).append(d)
    return w, f


def blocked_by(state: State, task: Task) -> dict[str, str]:
    w, f = blockers(state, task)
    if not (w or f):
        return {}
    live = {r.about for r in state.live(Run) if r.held is None and r.role != "judge"}
    out: dict[str, str] = {}
    for d in deps(task):
        if d in f:
            out[d] = dep_state(state, d)
        elif d in w:
            if isinstance(s := state.subjects[d], Decision):
                out[d] = "open"
            else:
                out[d] = "running" if d in live else "blocked" if any(blockers(state, s)) else "queued"
    return out


def ancestors(state: State, task_id: str) -> set[str]:
    if not isinstance(t := state.subjects.get(task_id), Task):
        return set()
    return reachable(deps(t), lambda u: deps(n) if isinstance(n := state.subjects.get(u), Task) else ())


def handoff_of(task: Task) -> str | None:
    ref = task.needs.get("handoff_of")
    return ref if isinstance(ref, str) and ref else None


def is_cleanup(task: Task) -> bool:
    return bool(task.needs.get("always_after")) and handoff_of(task) is None


def teardown_creators(state: State, td: Task) -> tuple[str, ...]:
    if not is_cleanup(td) or not (item := td.needs.get("item")):
        return ()
    anc = ancestors(state, td.id)
    found = [
        t.id
        for t in state.of(Task)
        if t.id in anc and t.ask == td.ask and t.needs.get("node") == "work" and t.needs.get("teardown") == item
    ]
    return tuple(sorted(found, key=lambda i: (seq(i), i)))


def cleanup_state(state: State, td: Task, *, before: int | None = None) -> tuple[set[str], set[str]]:
    if not (cs := teardown_creators(state, td)):
        return set(), set()
    bad = {h["run"] for h in td.needs.get("history") or () if isinstance(h, Mapping) and h.get("run")}
    if (last := latest_run(state, td.id)) and any(
        isinstance(c := state.subjects.get(k), Task) and c.outcome in ("rejected", "failed", "stopped")
        for k in td.needs.get("children") or ()
    ):
        bad.add(last.id)
    attempts: list[tuple[int, bool, Collection[str]]] = [
        (seq(r.id), not r.open and r.outcome == "ok" and r.id not in bad, cs)
        for r in state.of(Run)
        if r.about == td.id and r.role != "judge" and r.held is None and (r.open or r.outcome != "unstarted")
    ]
    for ht in state.of(Task):
        if handoff_of(ht) == td.id:
            hc = ht.needs.get("creators")
            sc = [c for c in hc if c in cs] if isinstance(hc, list | tuple) and hc else cs
            attempts.append((seq(ht.id), not ht.open and ht.outcome == "ok", sc))
    torn, cleaned = set(), set()
    for cid in cs:
        life = int(c.needs.get("fence_seq", 0)) if isinstance(c := state.subjects.get(cid), Task) else 0
        for s, ok, sc in attempts:
            if cid in sc and s >= life and (before is None or s < before):
                torn.add(cid)
                if ok:
                    cleaned.add(cid)
    return torn, cleaned


def uncleaned_creators(state: State, td: Task) -> list[str]:
    cleaned = cleanup_state(state, td)[1]
    return [c for c in teardown_creators(state, td) if c not in cleaned]


def unsettled_handoffs(state: State, td: Task) -> list[Task]:
    hts = (t for t in state.of(Task) if handoff_of(t) == td.id and (t.open or t.outcome != "ok"))
    return sorted(hts, key=lambda t: (seq(t.id), t.id))


def live_cleanup_runs(state: State, task: Task) -> list[str]:
    live = [r for r in state.live(Run) if r.role != "judge" and r.held is None]
    if is_cleanup(task):
        return [r.id for r in live if r.about == task.id]
    life = int(task.needs.get("fence_seq", 0))
    return [
        r.id
        for r in live
        if isinstance(td := state.subjects.get(r.about), Task)
        and task.id in teardown_creators(state, td)
        and seq(r.id) < life
    ]


def failed_ancestor(state: State, task: Task) -> bool:
    def adj(u: str) -> list[str]:
        return blockers(state, t)[0] if isinstance(t := state.subjects.get(u), Task) else []

    nodes = {task.id} | reachable(blockers(state, task)[0], adj)
    live = {r.about for r in state.live(Run) if r.role != "judge" and r.held is None}
    if nodes & live:
        return False
    return any(blockers(state, s)[1] for i in nodes if isinstance(s := state.subjects.get(i), Task))


def runnable(state: State, task: Task) -> bool:
    ok = task.open and task.wait.deadline is None and task.role != "parent"
    return ok and not any(blockers(state, task)) and not live_cleanup_runs(state, task)


def task_order(gens: Mapping[str, int], task: Task) -> tuple[int, int, int, int]:
    return (-gens.get(task.id, 0), -task.priority, seq(task.id), task.needs.get("order", 0))


def queued(state: State) -> list[Task]:
    busy = {r.about for r in state.live(Run) if r.role != "judge" and not run_fenced(state, r)}
    stopped, gens = {ln.id for ln in state.of(Lane) if ln.stopped is not None}, generations(state)
    waiting = [t for t in state.live(Task) if t.id not in busy and t.lane not in stopped and runnable(state, t)]
    return sorted(waiting, key=lambda t: (t.rank, t.lane == META, *task_order(gens, t), t.id))


def dep_evidence(state: State, task: Task) -> list[dict[str, Any]]:
    stale: set[str] = set()
    if is_cleanup(task):
        before = None if task.open else (seq(last.id) if (last := latest_run(state, task.id)) else None)
        stale = cleanup_state(state, task, before=before)[1]
    rows: list[dict[str, Any]] = []
    for d in deps(task):
        if stale and (d in stale or bool(ancestors(state, d) & stale)):
            continue
        match state.subjects.get(d):
            case Task(wait=None) as dep:
                last = latest_run(state, dep.id)
                row = {"id": dep.id, "kind": "task", "role": dep.role, "title": dep.title or dep.brief[:160]}
                extra = {
                    "outcome": dep.outcome,
                    "run": last.id if last else None,
                    "result": last.result if last else dep.why,
                }
                rows.append(row | extra)
            case Decision(wait=None, answer=str() as ans, closed=None) as dec:
                row = {"id": dec.id, "kind": "decision", "title": dec.title or dec.doc.get("title")}
                rows.append(row | {"answer": ans, "picked": list(dec.picked)})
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


def drive_key(task: Task) -> Any:
    if (d := task.needs.get("drive")) is not None:
        return d
    return seq(task.id) if task.needs.get("node") and "." in task.id else None


def running(state: State, task: Task, *, exclude: str | None = None) -> tuple[list[str], int]:
    live = [r for r in state.live(Run) if r.held is None and r.id != exclude]
    if task.role == JOB:
        held, cap = [r.id for r in live if r.role == JOB], pool_cap(state, task, "jobs")
    else:
        pool = {t.id for t in state.of(Task) if t.lane == task.lane and t.role != JOB}
        held = [r.id for r in live if r.about in pool and capped(r.role)]
        cap = pool_cap(state, task, "agents")
    if lim := task.needs.get("pool_limit"):
        dlim = min(cap, int(lim))
        if (drive := drive_key(task)) is None:
            return held, dlim
        dheld = [
            r
            for r in held
            if isinstance(t := state.subjects.get(state[r].about), Task)
            and t.lane == task.lane
            and drive_key(t) == drive
        ]
        if len(dheld) >= dlim or len(held) < cap:
            return dheld, dlim
    return held, cap


def capped(role: str) -> bool:
    return role not in ("owner", "side", "judge", "parent")


def host(run: Run) -> str | None:
    if run.role == JOB:
        return "local" if run.host == "local" else BOX
    return PROFILES["role"].get(run.role, {}).get("host")


def local(run: Run) -> bool:
    return host(run) == "local"


def lane_caps(state: State, lane: Lane) -> dict[str, Any]:
    used, cap = running(state, Task(id="", wait=None, ask="", lane=lane.id, brief="", rank=lane.rank))
    jobs, job_cap = running(state, Task(id="", wait=None, ask="", lane=lane.id, brief="", rank=lane.rank, role=JOB))
    loc = sum(1 for r in state.live(Run) if r.held is None and local(r))
    return {
        "agents": {"in_use": len(used), "cap": cap, "scope": "lane"},
        "jobs": {"in_use": len(jobs), "cap": job_cap, "scope": "shared"},
        "local": {"in_use": loc, "cap": PROFILES["hosts"]["local"], "scope": "machine"},
    }


def holds(run: Run) -> bool:
    return host(run) in ("remote", CURSOR, BOX)


def parse_json(raw: bytes | str) -> dict[str, Any]:
    try:
        return val if isinstance(val := json.loads(raw), dict) else {}
    except ValueError:
        return {}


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
        r = await self.call("POST", f"/v1/agents/{aid}/runs", ok=() if steer else (409,), json=body)
        return await self.followup(aid, text, steer=True) if r.status_code == 409 else r.json()

    async def status(self, aid: str, rid: str | None = None) -> dict[str, Any]:
        if not rid and not (rid := (a := (await self.call("GET", f"/v1/agents/{aid}")).json()).get("latestRunId")):
            return a
        return (await self.call("GET", f"/v1/agents/{aid}/runs/{rid}")).json()

    async def usage(self, aid: str, rid: str | None = None) -> tuple[dict[str, Any], float]:
        r = await self.call("GET", f"/v1/agents/{aid}/usage", ok=(404,), params={"runId": rid} if rid else None)
        b = {} if r.status_code == 404 else r.json()
        row = b["runs"][0] if rid and b.get("runs") else {}
        u, c = (row.get("usage") if row else b.get("totalUsage")) or {}, row.get("cost") or b.get("cost") or {}
        return u, float(c.get("chargedCents", c.get("rawCostCents", 0.0))) / 100

    async def stream(self, aid: str, *, last_event_id: str | None = None) -> AsyncIterator[SSE]:
        hdrs = {"Authorization": f"Bearer {self.api_key}", "Accept": "text/event-stream"}
        hdrs |= {"Last-Event-ID": last_event_id} if last_event_id else {}
        async with httpx.AsyncClient(base_url=CURSOR_API, headers=hdrs, transport=self.transport) as c:
            async with c.stream("GET", f"/v1/agents/{aid}/stream", timeout=None) as r:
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
