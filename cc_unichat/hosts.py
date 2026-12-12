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


CardMap = Mapping[str, Task]


def decision_cards(subjects: Mapping[str, Any]) -> dict[str, Task]:
    cards: dict[str, Task] = {}
    for s in subjects.values():
        if isinstance(s, Task) and s.needs.get("node") == "card" and s.outcome != "superseded":
            for did in (s.needs.get("decision"), *(s.needs.get("decisions") or ())):
                if did:
                    cards.setdefault(did, s)
    return cards


def card_map(subjects: Mapping[str, Any], cards: CardMap | None = None) -> CardMap:
    return decision_cards(subjects) if cards is None else cards


def dec_state(s: Any) -> str:
    if not isinstance(s, Decision):
        return "missing"
    return "waiting" if s.open else "ready" if s.answer is not None and s.closed is None else "withdrawn"


def dep_target(state: State, dep_id: str, *, cards: CardMap | None = None) -> str:
    s = state.subjects.get(dep_id)
    if isinstance(s, Decision) and (c := card_map(state.subjects, cards).get(dep_id)) is not None:
        s, dep_id = c, c.id
    ok = isinstance(s, Task) and s.needs.get("node") == "card" and not s.open and s.outcome == "ok"
    return did if ok and (did := s.needs.get("decision")) else dep_id


def dep_state(state: State, dep_id: str, *, always: bool = False, cards: CardMap | None = None) -> str:
    match state.subjects.get(dep_id):
        case Task(role="parent"):
            return "invalid"
        case Task() as t:
            if always:
                return "ready" if not t.open or failed_ancestor(state, t, cards=cards) else "waiting"
            if not t.open and t.outcome == "ok" and t.needs.get("node") == "card":
                return dec_state(state.subjects.get(did)) if (did := t.needs.get("decision")) else "failed"
            return "waiting" if t.open else "ready" if t.outcome == "ok" else (t.outcome or "failed")
        case Decision() as d:
            if not always and (c := card_map(state.subjects, cards).get(d.id)) is not None:
                return dep_state(state, c.id, cards=cards)
            return dec_state(d)
        case _:
            return "missing"


def blockers(state: State, task: Task, *, cards: CardMap | None = None) -> tuple[list[str], list[str]]:
    ds = deps(task)
    if not ds:
        return [], []
    if cards is None and any(isinstance(state.subjects.get(d), Decision) for d in ds):
        cards = decision_cards(state.subjects)
    w, f, always = [], [], set(task.needs.get("always_after") or ())
    for d in ds:
        if (st := dep_state(state, d, always=d in always, cards=cards)) != "ready":
            (w if st == "waiting" else f).append(d if d in always else dep_target(state, d, cards=cards))
    return w, f


def card_status(task: Task) -> str | None:
    if not (task.open and task.needs.get("node") == "card"):
        return None
    if task.wait.deadline is not None and task.needs.get("host_error"):
        return "host_fault"
    return "posting" if task.needs.get("attempt") else None


def is_checkback(task: Task) -> bool:
    return task.open and task.wait.deadline is not None and not task.wait.until and task.needs.get("node") != "card"


def blocked_by(
    state: State, task: Task, *, cards: CardMap | None = None, live: Collection[str] | None = None
) -> dict[str, str]:
    ds = deps(task)
    if not ds:
        return {}
    cards = card_map(state.subjects, cards)
    w, f = blockers(state, task, cards=cards)
    if not (w or f):
        return {}
    if live is None:
        live = {r.about for r in state.live(Run) if r.held is None and r.role != "judge"}
    always, out = set(task.needs.get("always_after") or ()), {}
    for raw in ds:
        d = raw if raw in always else dep_target(state, raw, cards=cards)
        if d in f:
            out[d] = dep_state(state, d, cards=cards)
        elif d in w:
            if isinstance(s := state.subjects[d], Decision):
                out[d] = "open"
            elif cs := card_status(s):
                out[d] = cs
            else:
                out[d] = "running" if d in live else "blocked" if any(blockers(state, s, cards=cards)) else "queued"
    return out


def failed_ancestor(state: State, task: Task, *, cards: CardMap | None = None) -> bool:
    cards = card_map(state.subjects, cards)

    def adj(u: str) -> list[str]:
        return blockers(state, t, cards=cards)[0] if isinstance(t := state.subjects.get(u), Task) else []

    nodes = {task.id} | reachable(blockers(state, task, cards=cards)[0], adj)
    return any(blockers(state, s, cards=cards)[1] for i in nodes if isinstance(s := state.subjects.get(i), Task))


def runnable(state: State, task: Task, *, cards: CardMap | None = None) -> bool:
    ok = task.open and task.wait.deadline is None and task.role != "parent"
    return ok and not card_status(task) and not any(blockers(state, task, cards=cards))


def task_order(gens: Mapping[str, int], task: Task) -> tuple[int, int, int, int]:
    return (-gens.get(task.id, 0), -task.priority, seq(task.id), task.needs.get("order", 0))


def queued(state: State, *, cards: CardMap | None = None) -> list[Task]:
    busy = {r.about for r in state.live(Run) if r.role != "judge" and not run_fenced(state, r)}
    stopped, gens = {ln.id for ln in state.of(Lane) if ln.stopped is not None}, generations(state)
    cands = [t for t in state.live(Task) if t.id not in busy and t.lane not in stopped]
    cards = card_map(state.subjects, cards) if cands else {}
    waiting = [t for t in cands if runnable(state, t, cards=cards)]
    return sorted(waiting, key=lambda t: (t.rank, t.lane == META, *task_order(gens, t), t.id))


def dep_graph(subjects: Mapping[str, Any], *, cards: CardMap | None = None) -> dict[str, list[str]]:
    by_dep, cards = {}, card_map(subjects, cards)
    for t in subjects.values():
        if not isinstance(t, Task) or not (ds := deps(t)):
            continue
        always = set(t.needs.get("always_after") or ())
        for d in ds:
            by_dep.setdefault(d, []).append(t.id)
            if d in always:
                continue
            s = subjects.get(d)
            c = (
                s
                if isinstance(s, Task) and s.needs.get("node") == "card"
                else cards.get(d)
                if isinstance(s, Decision)
                else None
            )
            if c is not None:
                for extra in (c.id, c.needs.get("decision")):
                    if extra and extra != d:
                        by_dep.setdefault(extra, []).append(t.id)
    return by_dep


def required_waits(subjects: Mapping[str, Any], task: Task, *, cards: CardMap | None = None) -> set[str]:
    if task.needs.get("node") in ("check", "review", "card"):
        return set(deps(task))
    ds = deps(task)
    if not ds:
        return set()
    st, cards = State(subjects=subjects), card_map(subjects, cards)
    req = set(task.needs.get("always_after") or ()) & set(ds)
    for d in ds:
        s = subjects.get(d)
        card = isinstance(s, Decision) or (isinstance(s, Task) and s.needs.get("node") == "card")
        if (card and dep_state(st, d, cards=cards) in ("waiting", "ready")) or (
            isinstance(s, Task) and s.open and s.needs.get("for") == task.id
        ):
            req.add(d)
    return req


def dep_evidence(state: State, task: Task, *, cards: CardMap | None = None) -> list[dict[str, Any]]:
    ds = deps(task)
    if not ds:
        return []
    if cards is None and any(isinstance(state.subjects.get(d), Decision) for d in ds):
        cards = decision_cards(state.subjects)
    rows: list[dict[str, Any]] = []
    for d in ds:
        match state.subjects.get(dep_target(state, d, cards=cards)):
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
