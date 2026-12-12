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
        if isinstance(ho := t.needs.get("handoff_of"), str) and isinstance(state.subjects.get(ho), Task):
            g = max(g, depth(ho, nxt))
        return memo.setdefault(tid, g)

    return {t.id: depth(t.id) for t in state.of(Task)}


def run_fenced(state: State, run: Run) -> bool:
    return isinstance(t := state.subjects.get(run.about), Task) and seq(run.id) < t.needs.get("fence_seq", 0)


def latest_run(state: State, task_id: str, *, min_seq: int | None = None, max_seq: int | None = None) -> Run | None:
    fence = t.needs.get("fence_seq", 0) if isinstance(t := state.subjects.get(task_id), Task) else 0
    lo = (min_seq or 0) if max_seq is not None else max(fence, min_seq or 0)
    runs = (
        r
        for r in state.of(Run)
        if r.about == task_id
        and r.role != "judge"
        and r.finished is not None
        and lo <= seq(r.id) <= (max_seq if max_seq is not None else seq(r.id))
    )
    return max(runs, key=lambda r: (r.finished or 0.0, seq(r.id)), default=None)


def handoff_target(state: State, dep_id: str) -> Task | None:
    s = state.subjects.get(dep_id)
    if not (isinstance(s, Task) and not s.open and s.outcome == "handed_off"):
        return None
    td = state.subjects.get(s.needs.get("work") or "") if s.needs.get("node") in ("check", "review") else s
    if not (
        isinstance(td, Task) and (hid := td.needs.get("handoff")) and isinstance(ht := state.subjects.get(hid), Task)
    ):
        return None
    kids = ht.needs.get("children") or ()
    return gate if kids and isinstance(gate := state.subjects.get(kids[-1]), Task) else ht


def teardown_creators(state: State, task: Task) -> tuple[str, ...]:
    if not task.needs.get("always_after"):
        return ()
    if isinstance(item := task.needs.get("item"), str):
        found = tuple(
            t.id
            for t in sorted(state.of(Task), key=lambda t: (seq(t.id), t.id))
            if t.ask == task.ask and t.needs.get("teardown") == item and not t.needs.get("dropped")
        )
        if found:
            return found
    return tuple(task.needs.get("always_after") or ())


class Scan:
    def __init__(self, state: State) -> None:
        self.state = state
        self.live = {r.about for r in state.live(Run) if r.role != "judge" and r.held is None}
        self._blk: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
        self._fail: dict[str, bool] = {}
        self._dec: dict[str, frozenset[str]] = {}

    def dep_state(self, dep_id: str, *, always: bool = False) -> str:
        match self.state.subjects.get(dep_id):
            case Task(role="parent"):
                return "invalid"
            case Task() as s:
                t = handoff_target(self.state, dep_id) or s
                if always:
                    return "ready" if not t.open or self.failed_ancestor(t) else "waiting"
                return "waiting" if t.open else "ready" if t.outcome == "ok" else (t.outcome or "failed")
            case Decision() as d:
                return "waiting" if d.open else "ready" if d.answer is not None and d.closed is None else "withdrawn"
            case _:
                return "missing"

    def blockers(self, task: Task, _stack: frozenset[str] = frozenset()) -> tuple[list[str], list[str]]:
        if (hit := self._blk.get(task.id)) is not None:
            return list(hit[0]), list(hit[1])
        w, f, always, cyc = [], [], set(task.needs.get("always_after") or ()), False
        for d in deps(task):
            ht = handoff_target(self.state, d)
            if d in always and isinstance(s := self.state.subjects.get(d), Task) and s.role != "parent":
                t = ht or s
                hit_f, c = (True, False) if not t.open else self._failed(t, _stack)
                st, cyc = ("ready" if hit_f else "waiting"), cyc | c
            else:
                st = self.dep_state(d)
            if st != "ready":
                target = ht.id if ht else d
                if target not in (bucket := w if st == "waiting" else f):
                    bucket.append(target)
        if not cyc:
            self._blk[task.id] = (tuple(w), tuple(f))
        return w, f

    def _failed(self, task: Task, stack: frozenset[str]) -> tuple[bool, bool]:
        if task.id in self._fail:
            return self._fail[task.id], False
        if task.id in self.live or task.id in stack:
            if task.id in self.live:
                self._fail[task.id] = False
            return False, task.id in stack
        nxt, cyc = stack | {task.id}, False
        w, f = self.blockers(task, nxt)
        if f:
            return self._fail.setdefault(task.id, True), False
        for d in w:
            if isinstance(s := self.state.subjects.get(d), Task):
                hit, c = self._failed(s, nxt)
                if hit:
                    return self._fail.setdefault(task.id, True), False
                cyc |= c
        if not cyc:
            self._fail[task.id] = False
        return False, cyc

    def failed_ancestor(self, task: Task) -> bool:
        return self._failed(task, frozenset())[0]

    def terminal_dep(self, dep_id: str) -> bool:
        if (st := self.dep_state(dep_id)) == "ready":
            return False
        t = handoff_target(self.state, dep_id) or self.state.subjects.get(dep_id)
        return st != "waiting" or (isinstance(t, Task) and self.failed_ancestor(t))

    def _decs(self, node_id: str, stack: frozenset[str]) -> tuple[frozenset[str], bool]:
        if (hit := self._dec.get(node_id)) is not None:
            return hit, False
        if node_id in stack:
            return frozenset(), True
        s = handoff_target(self.state, node_id) or self.state.subjects.get(node_id)
        if isinstance(s, Decision) or (s is None and node_id.startswith("dec-")):
            return self._dec.setdefault(node_id, frozenset((node_id,))), False
        if not isinstance(s, Task):
            return self._dec.setdefault(node_id, frozenset()), False
        nxt, s_al, found, cyc = stack | {node_id}, set(s.needs.get("always_after") or ()), set(), False
        for d in (d for d in deps(s) if d not in s_al):
            ds, c = self._decs(d, nxt)
            found, cyc = found | ds, cyc | c
        res = frozenset(found)
        if not cyc:
            self._dec[node_id] = res
        return res, cyc

    def decision_gates(self, task: Task) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
        al, found = set(task.needs.get("always_after") or ()), set()
        for d in (d for d in deps(task) if d not in al):
            found |= self._decs(d, frozenset((task.id,)))[0]
        by = {d: self.dep_state(d) for d in sorted(found)}
        return (
            tuple(d for d, s in by.items() if s in ("withdrawn", "missing")),
            tuple(d for d, s in by.items() if s == "waiting"),
            tuple(d for d, s in by.items() if s == "ready"),
        )


def dep_state(state: State, dep_id: str, *, always: bool = False, scan: Scan | None = None) -> str:
    return (Scan(state) if scan is None else scan).dep_state(dep_id, always=always)


def blockers(state: State, task: Task, scan: Scan | None = None) -> tuple[list[str], list[str]]:
    return (Scan(state) if scan is None else scan).blockers(task)


def blocked_by(state: State, task: Task, scan: Scan | None = None) -> dict[str, str]:
    sc = Scan(state) if scan is None else scan
    w, f = sc.blockers(task)
    if not (w or f):
        return {}
    out: dict[str, str] = {}
    for raw in deps(task):
        d = ht.id if (ht := handoff_target(state, raw)) else raw
        if d in out:
            continue
        if d in f:
            out[d] = sc.dep_state(d)
        elif d in w:
            s = state.subjects[d]
            out[d] = (
                "open"
                if isinstance(s, Decision)
                else "running"
                if d in sc.live
                else "blocked"
                if any(sc.blockers(s))
                else "queued"
            )
    return out


def failed_ancestor(state: State, task: Task, scan: Scan | None = None) -> bool:
    return (Scan(state) if scan is None else scan).failed_ancestor(task)


def terminal_dep(state: State, dep_id: str, scan: Scan | None = None) -> bool:
    return (Scan(state) if scan is None else scan).terminal_dep(dep_id)


def runnable(state: State, task: Task, scan: Scan | None = None) -> bool:
    return task.open and task.wait.deadline is None and task.role != "parent" and not any(blockers(state, task, scan))


def task_order(gens: Mapping[str, int], task: Task) -> tuple[int, int, int, int]:
    return (-gens.get(task.id, 0), -task.priority, seq(task.id), task.needs.get("order", 0))


def queued(state: State, scan: Scan | None = None) -> list[Task]:
    sc = Scan(state) if scan is None else scan
    busy = {r.about for r in state.live(Run) if r.role != "judge" and not run_fenced(state, r)}
    stopped, gens = {ln.id for ln in state.of(Lane) if ln.stopped is not None}, generations(state)
    waiting = [t for t in state.live(Task) if t.id not in busy and t.lane not in stopped and runnable(state, t, sc)]
    return sorted(waiting, key=lambda t: (t.rank, t.lane == META, *task_order(gens, t), t.id))


def dep_evidence(state: State, task: Task) -> list[dict[str, Any]]:
    def row(dep: Task, last: Run | None, extra: Mapping[str, Any] = (), *, run_out: bool = False) -> dict[str, Any]:
        base = {"id": dep.id, "kind": "task", "role": dep.role, "title": dep.title or dep.brief[:160]}
        out = last.outcome if last and (run_out or dep.open) else dep.outcome
        res = {"outcome": out, "run": last.id if last else None, "result": last.result if last else dep.why}
        return base | res | dict(extra)

    rows: list[dict[str, Any]] = []
    for d in deps(task):
        ht = handoff_target(state, d)
        match ht or state.subjects.get(d):
            case Task(wait=None) as dep:
                rows.append(row(dep, latest_run(state, dep.id), {"handoff_of": d} if ht else ()))
            case Decision(wait=None, answer=str() as ans, closed=None) as dec:
                base = {"id": dec.id, "kind": "decision", "title": dec.title or dec.doc.get("title")}
                rows.append(base | {"answer": ans, "picked": list(dec.picked)})
    ho = state.subjects.get(task.needs.get("handoff_of") or "")
    td, max_seq, gen_seq = (
        (ho, task.needs.get("handoff_seq"), int(task.needs.get("gen_seq", 0)))
        if isinstance(ho, Task)
        else (task, None, int(task.needs.get("gen_seq", 0)))
    )
    by_id = {r["id"]: r for r in rows}
    for cid in teardown_creators(state, td):
        if not isinstance(dep := state.subjects.get(cid), Task):
            continue
        last = latest_run(state, cid, min_seq=gen_seq, max_seq=max_seq)
        if last is None and (gen_seq > 0 or dep.open):
            continue
        ex: dict[str, Any] = {"lane": dep.lane} | ({"repo": dep.repo} if dep.repo else {})
        if last is not None:
            ex |= {k: v for k, v in (("host", last.host), ("workspace", last.workspace)) if v}
            ex |= {k: v for k, v in (("pid", last.pid), ("released", last.released)) if v is not None}
        if cid in by_id:
            by_id[cid].update(ex)
        else:
            rows.append(by_id.setdefault(cid, row(dep, last, ex, run_out=max_seq is not None)))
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
    return seq(task.id) if (task.needs.get("node") or task.needs.get("handoff_of")) and "." in task.id else None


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
