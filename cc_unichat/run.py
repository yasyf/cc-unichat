from __future__ import annotations

import asyncio
import json
import math
import os
import re
import select
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import time
import tomllib
import uuid
from collections import Counter, defaultdict
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import aclosing, asynccontextmanager, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field
from datetime import datetime
from itertools import groupby
from pathlib import Path
from typing import Any, BinaryIO

import httpx

from . import codex, config, context, effects, hosts, reduce, spend
from .changes import CHANGE_ID, REPOS, Approval, Change, identities, repo, spawned, tail
from .effects import HOME, Outcome, Refused, executor
from .hosts import BOX, CURSOR, JOB, PROFILES, TERMINAL, CursorCloud, cursor_client, lane_caps, parse_json, seq
from .log import Log
from .model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Record, Release, Ruling, Run, State, Subject, Task
from .pages import AskSummary, ask_status, ask_summaries, deliverable_items, runs_by, slotless
from .speak import ROLES, flat, prefix, system, told

WARM, ALIVE, STEP, EXIT, PRICES = 240.0, 30.0, 2.0, '{"type":"ccu.exit","code":', PROFILES["prices"]
SENT: dict[str, tuple[str, dict[str, Any]]] = {}
KEYS: dict[str, float] = {}
RENEWING: dict[str, asyncio.Task[None]] = {}
REFRESHING: dict[Path, asyncio.Lock] = {}
RENEW, RENEW_TIMEOUT = PROFILES["hosts"]["renew_before"], 120.0
REMOTE_CONFIG_TTL, REMOTE_CONFIG_TIMEOUT = 300.0, 30.0
CLAIM_TIMEOUT, CLAIM_MARGIN, STEP_PROBE_TIMEOUT = 480.0, 30.0, 30.0
CLAIM_SH = 't="$0.$$"; echo $$ > "$t" && ln "$t" "$0" 2>/dev/null && rm -f "$t" || { rm -f "$t"; exit 97; }; exec "$@"'
ACTIVE_POOL_STATES = frozenset({"claimed", "prepared", "failed"})
ATTACHING: dict[str, asyncio.Task[Outcome]] = {}
CLAIMING: dict[str, ClaimHandle] = {}
CLAIM_LOCKS: dict[str, tuple[asyncio.Lock, int]] = {}
CLAIM_GATE: ContextVar[tuple[Path, ClaimHandle] | None] = ContextVar("ccu_claim_gate", default=None)
CTX: ContextVar[DaemonCtx | None] = ContextVar("ccu_ctx", default=None)
ClaimNote = tuple[str, str | None, str]
CCU, DROP = "git+https://github.com/yasyf/cc-unichat.git", frozenset({"tokens", "dollars", "session", "offset"})
USAGE = {"input": "input_tokens", "output": "output_tokens", "cache_read": "cache_read_input_tokens"}
USAGE |= {"cache_write": "cache_creation_input_tokens"}
LANE_QUIET = frozenset({"pending", "held", "run", "wait", "asks"})
ITEM_QUIET, RUN_QUIET = frozenset({"wait"}), frozenset({"wait", "dollars"})
ROW_FIELDS = tuple("id kind role status outcome title words supersedes head ready queued checks".split())
PLUGIN = Path(__file__).with_name("plugin")
Spool = tuple[dict[str, Any], int, Any, Any, str | None, dict[Any, tuple[float, dict[str, int]]], int, str | None]


def warm_run(state: State, about: str, now: float, *, cursor: bool = False, since: float = 0.0) -> Run | None:
    ended = [r for r in state.of(Run) if r.about == about and r.finished]
    ended = [r for r in ended if bool(r.host and r.host.startswith(f"{CURSOR}:")) is cursor]
    r = max(ended, key=lambda run: run.finished, default=None)
    window = codex.WARM if r and codex.is_codex(r.model or "") else WARM
    ok = r and r.outcome == "ok" and r.session and now - r.finished < window and (r.started or 0.0) >= since
    return None if not ok or (cursor and f"release-{r.id}" in state.subjects) else r


def warm(state: State, about: str, now: float, *, cursor: bool = False, since: float = 0.0) -> str | None:
    return r.session if (r := warm_run(state, about, now, cursor=cursor, since=since)) else None


def task_row(state: State, t: Task) -> dict[str, Any]:
    r = next((r for r in reversed(list(state.live(Run))) if r.about == t.id and r.role != "judge"), None)
    st = ("held" if r.held is not None else "running") if r else "queued"
    row: dict[str, Any] = {"task": t.id, "role": t.role, "title": t.title or t.brief[:160], "status": st}
    if r is not None:
        row |= {"run": r.id} | ({"host": r.host} if r.host else {}) | ({"progress": r.progress} if r.progress else {})
        row |= {k: spend.clock(state, v) for k, v in (("started", r.started), ("stepped", r.stepped)) if v is not None}
    return row | ({"lands": spend.clock(state, eta)} if (eta := reduce.task_eta(t.needs)) is not None else {})


def ask_facts(state: State, ask: object) -> dict[str, Any]:
    if not (isinstance(ask, Ask) and (ask.source == ask.id or ask.source not in state.subjects)):
        return {}
    live = sorted(reduce.live_tasks(state, ask), key=lambda t: seq(t.id))
    last: dict[str, Any] | None = None
    if pub := [p for p in reduce.updates_for(state, ask) if p.ref]:
        last = {"post": (p := pub[-1]).id, "at": spend.clock(state, p.at), "summary": flat(p.doc)[:200]}
        last |= {"lands": spend.clock(state, p.lands)} if p.lands is not None else {}
    return {"running": [task_row(state, t) for t in live], "last_told": last}


def short_row(item: Mapping[str, Any]) -> dict[str, Any]:
    return {k: item[k] for k in ROW_FIELDS if item.get(k) is not None}


def open_row(state: State, s: Subject, show_run: bool, summaries: Mapping[str, AskSummary]) -> dict[str, Any]:
    raw: dict[str, Any] = {"id": s.id, "kind": type(s).__name__.lower(), "title": s.title or None}
    match s:
        case Ask():
            raw |= {"words": s.words, "status": ask_status(s, summaries)[0]}
        case Approval():
            raw |= {"title": s.title or state[s.change].title or None}
        case Decision():
            raw |= {"title": s.title or s.doc.get("title") or None}
        case Change():
            raw |= {"status": s.status, "head": s.head, "ready": s.ready, "queued": s.queued}
            raw |= {"checks": s.verdict or repo(s.repo).gate(s)}
        case Record():
            raw |= {"status": s.status}
    return short_row(raw) | (ask_facts(state, s) if show_run else {})


def subject_row(s: Subject) -> dict[str, Any]:
    skip = ("brief", "ledger", "briefed") if isinstance(s, Lane) else ()
    return {k: v for k, v in asdict(s).items() if k not in skip}


def lineage_set(edges: Sequence[tuple[str, str]], *seeds: str) -> set[str]:
    up: dict[str, set[str]] = defaultdict(set)
    down: dict[str, set[str]] = defaultdict(set)
    for parent, child in edges:
        up[child].add(parent)
        down[parent].add(child)

    def walk(adj: Mapping[str, set[str]]) -> set[str]:
        found, todo = set(seeds), list(set(seeds))
        while todo:
            todo.extend(fresh := adj[todo.pop()] - found)
            found |= fresh
        return found

    return walk(up) | walk(down)


def ruling_scopes(state: State, subject: Subject, seen: set[str], lane: str | None) -> set[str]:
    lane_edges = [(ln.parent, ln.id) for ln in state.of(Lane) if ln.parent]
    lane_edges += [
        (up.lane, a.lane)
        for a in state.of(Ask)
        if a.lane and a.parent and isinstance(up := state.subjects.get(a.parent), Ask) and up.lane and up.lane != a.lane
    ]
    family = lineage_set(lane_edges, lane) if lane else set()
    if isinstance(subject, Lane):
        ask_edges = [(a.parent, a.id) for a in state.of(Ask) if a.parent and a.lane in family]
        return seen | family | lineage_set(ask_edges, *(a.id for a in state.live(Ask) if a.lane in family))
    ask_edges = [(a.parent, a.id) for a in state.of(Ask) if a.parent]
    aid = subject.id if isinstance(subject, Ask) else getattr(subject, "ask", None)
    return seen | family | (lineage_set(ask_edges, aid) if aid else set())


def projection(state: State, about: str) -> dict[str, Any]:
    subject = state[about]
    ids = [about, getattr(subject, "ask", None), getattr(subject, "lane", None)]
    line = [state[id] for id in dict.fromkeys(ids) if id in state.subjects]
    seen, lane = {s.id for s in line}, next((s.id for s in line if isinstance(s, Lane)), None)
    work = [s for s in state.subjects.values() if s.open and lane and getattr(s, "lane", None) == lane]
    asks = {a.id for a in state.live(Ask) if a.lane == lane}
    all_tasks = [t for t in state.of(Task) if t.ask in asks and t.id not in seen]
    owners = [r for r in state.of(Run) if r.about == lane and r.role == "owner" and r.outcome == "ok"]
    last = max(owners, key=lambda r: r.finished or 0.0) if owners else None
    after = (last.started or 0.0) if last else 0.0
    live_tasks = {t.id for t in all_tasks if t.outcome != "stopped"}
    fresh = [r for r in state.of(Run) if r.about in live_tasks and r.role != "judge" and r.finished is not None]
    unseen = {r.about for r in fresh if last is None or r.finished > after}
    tasks = [t for t in all_tasks if t.open or t.id in unseen]
    runs = [r for r in state.of(Run) if r.about in {t.id for t in tasks if t.open} and r.role != "judge"]
    scopes, rulings = ruling_scopes(state, subject, seen, lane), list(state.of(Ruling))
    sup = {s for r in rulings if (s := r.supersedes) and s != r.id and re.fullmatch(r"ruling-[0-9]+", s)}
    applying = [r for r in rulings if r.id not in sup and (r.scope in scopes or r.scope not in state.subjects)]
    out = {"subject": subject_row(subject), "lineage": [subject_row(s) for s in line[1:]]}
    is_lane, summaries = isinstance(subject, Lane), ask_summaries(state, runs_by(state))
    rows = [open_row(state, s, is_lane, summaries) for s in work if s.id not in seen and not isinstance(s, Task | Run)]
    told = [
        {"id": t.id, "role": t.role, "title": t.title or t.brief[:160], "outcome": t.outcome}
        | {k: v for k, v in (("advances", t.advances), ("pick", t.pick)) if v}
        | ({"wakes": spend.clock(state, t.wait.deadline)} if t.open and t.wait.deadline else {})
        | ({"slots_all_busy": n} if (n := len(slotless(state, t))) else {})
        for t in tasks
    ]
    slim = [{"id": r.id, "role": r.role, "outcome": r.outcome, "dollars": r.dollars} for r in runs]
    out |= {"open": rows, "tasks": told, "runs": slim} | ({"caps": lane_caps(state, subject)} if is_lane else {})
    tries = [r for r in state.of(Run) if r.about == about and r.finished is not None and isinstance(subject, Task)]
    earlier = [{"run": r.id, "outcome": r.outcome, "result": r.result, "progress": r.progress} for r in tries]
    out |= ({"earlier_runs": earlier} if tries else {}) | {"rulings": [asdict(r) for r in applying]}
    if is_lane and (done := [r for r in fresh if r.finished > after and r.result is not None]):
        done.sort(key=lambda r: (r.finished or 0.0, seq(r.id)))
        out["returns"] = [{"task": r.about, "run": r.id, "outcome": r.outcome, "result": r.result} for r in done]
    bound = state[lane] if lane and isinstance(state.subjects.get(lane), Lane) else None
    out |= {"ledger": list(recent)} if bound and (recent := bound.ledger[bound.briefed :]) else {}
    out |= {"brief": bound.brief} if bound and bound.brief else {}
    return out | ({"context": context.index_rows(state, bound.context)} if bound and bound.context else {})


def normalized(proj: Mapping[str, Any]) -> dict[str, Any]:
    raw: dict[str, Any] = json.loads(json.dumps(proj, default=sorted))
    out: dict[str, Any] = {}
    for key, value in raw.items():
        if key == "returns":
            continue
        if key == "subject" and isinstance(value, dict):
            out[key] = {k: v for k, v in value.items() if k not in LANE_QUIET}
        elif id_list(value):
            skip = RUN_QUIET if key == "runs" else ITEM_QUIET
            out[key] = [{k: v for k, v in item.items() if k not in skip} for item in value]
        else:
            out[key] = value
    return out


def id_list(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(item, Mapping) and "id" in item for item in value)


def replay_remembering_sent(log: Log) -> State:
    state = log.replay()
    SENT.update(log.sent())
    return state


def projection_diff(before: Mapping[str, Any], after: Mapping[str, Any]) -> dict[str, Any]:
    old, new = normalized(before), normalized(after)
    delta: dict[str, Any] = {}
    for key in dict.fromkeys((*old, *new)):
        was, now = old.get(key), new.get(key)
        if was == now:
            continue
        if not (id_list(was or []) and id_list(now or [])):
            delta[key] = None if now is None else "changed"
            continue
        prev, kept = {item["id"]: item for item in was or []}, {item["id"] for item in now or []}
        moved = [item for item in now or [] if prev.get(item["id"]) != item]
        rows = [short_row(item) for item in moved]
        delta[key] = rows + [{"id": id, "removed": True} for id in prev if id not in kept]
    return delta


def live_session(live: Run) -> str:
    if not live.stream:
        raise RuntimeError(f"{live.id} has no stream")
    with Path(live.stream).open("rb") as lines:
        for line in lines:
            if isinstance(tid := parse_json(line).get("thread_id"), str) and tid:
                return tid
    raise RuntimeError(f"{live.id} has no thread_id in {live.stream}")


def command(
    role: str,
    resume: str | None,
    local: bool,
    model: str | None = None,
    project_rules: str = "",
    root: bool = True,
    fork: str | None = None,
) -> tuple[list[str], bytes]:
    from .cli import usage

    if fork is not None:
        base = command("owner", None, local, model, project_rules, root=root)[0][:-1]
        return [*base, "-c", codex.gate(PROFILES["role"][role]["verbs"]), "--ephemeral", "fork", fork, "-"], b""
    session, profile = PROFILES["session"], PROFILES["role"][role]

    lead = system(role) if role in ROLES else f"{prefix()}\n\n{told(role)}"
    lead = f"{lead}\n\n{config.text('roles/running.md')}" if role == "owner" else lead
    verbs = profile.get("verbs", ["problem", "tell"])
    lead = f"{lead}\n\n<usage>\n{usage() if role == 'owner' else usage(*verbs)}\n</usage>"
    rules = "\n\n".join([lead, *filter(None, (*(r.rules() for r in REPOS.values()), project_rules))])
    if codex.is_codex(picked := profile["model"]):
        if profile.get("plugin"):
            skills = "\n\n".join(p.read_text().strip() for p in sorted((PLUGIN / "skills").glob("*/SKILL.md")))
            rules = f"{rules}\n\n{skills}" if skills else rules
        inst = codex.instructions_file(p) if (p := profile.get("instructions")) else None
        mcp = [f"mcp_servers.{name}={codex.mcp_server(spec)}" for name, spec in profile.get("mcp", {}).items()]
        cfg = [*profile.get("codex_config", ()), *mcp]
        return codex.argv(picked, profile["effort"], rules, resume=resume, instructions=inst, config=cfg), b""
    excluded = [str(Path.home() / ".claude" / "CLAUDE.md"), str(HOME / "checkouts/**")]
    extra = {"claudeMdExcludes": excluded} if local else {}
    tools = [",".join(names) for names in (session["disallowed"], session["denied"]) if names]
    denied = [arg for names in tools for arg in ("--disallowedTools", names)]
    argv = ["claude", "-p", *session["args"], *denied, "--model", profile["model"], "--effort", profile["effort"]]
    argv += ["--strict-mcp-config"] if profile.get("strict_mcp", True) else []
    if (role != "owner" or root) and (advisor := (model if model and role == "owner" else profile.get("advisor"))):
        argv += ["--advisor", advisor]
    argv += ["--plugin-dir", str(PLUGIN)] if profile.get("plugin") else []
    argv += ["--settings", json.dumps(session["settings"] | extra), *profile.get("args", ())]
    argv += ["--mcp-config", json.dumps({"mcpServers": profile.get("mcp", {})}), *(("--resume", resume) * bool(resume))]
    return [*session["prelude"], str(len(lead := rules.encode())), *argv], lead


async def remember_secrets(*, fresh: bool = False) -> list[str]:
    missing: list[str] = []
    for name in sorted(config.settings()["secrets"].keys() - config.kept()):
        if value := await config.secret(name, fresh=fresh):
            os.environ[name] = value
        else:
            missing.append(name)
    return missing


async def inherited_env() -> dict[str, str]:
    await remember_secrets()
    blocked, prefixes = config.kept(), ("CLAUDE_CODE_SESSION", "CLAUDECODE")
    return {k: v for k, v in os.environ.items() if k not in blocked and not k.startswith(prefixes)}


async def environment(run: str, role: str) -> dict[str, str]:
    inherited = await inherited_env()
    session, profile = PROFILES["session"], PROFILES["role"][role]
    packs = os.pathsep.join([*session["packs"], *([str(PLUGIN)] if profile.get("plugin") else [])])
    repos = os.pathsep.join(str(r.clone) for r in REPOS.values() if r.clone)
    hooks = {
        "HOOKS_CCU": str(Path(sys.executable).with_name("ccu")),
        "HOOKS_CCU_RUN": run,
        "HOOKS_CCN_REPOS": repos,
        "HOOKS_CCN_LEDGER_NOTE": "off",
        "CAPT_HOOK_PACKS": packs,
    }
    extra = {"CODEX_HOME": str(codex.prepare_home(HOME / "codex"))} if codex.is_codex(profile["model"]) else {}
    return inherited | session["env"] | profile.get("env", {}) | {"CCU_RUN": run} | hooks | extra


def returned(state: State, event: Event) -> dict[str, Any]:
    pid = f"post-{event.seq}" if event.kind == "say" else reduce.post_id(event) or event.subject
    if isinstance(p := state.subjects.get(pid), Post) and (p.returned or event.kind == "deadline.fired" and not p.open):
        return {"returned": list(p.returned) or [f"it could not be updated after {p.tries} tries"], "doc": p.doc}
    if event.kind == "effect.failed":
        op = state.subjects.get(f"ctx-op-{event.subject.partition('.')[0]}")
        if isinstance(op, context.Pending):
            return {"context": asdict(op)}
    if event.kind == "run.alive" and isinstance(r := state.subjects.get(event.subject), Run) and r.warned:
        hours = round((event.at - r.started) / 3600, 1) if r.started is not None else 0.0
        return {"long_running": {"task": r.about, "hours": hours, "host": r.host}}
    if event.kind == "deadline.fired" and isinstance(task := state.subjects.get(event.subject), Task):
        return {"task": task.id, "brief": task.brief}
    if event.kind in ("run.ended", "deadline.fired") and isinstance(r := state.subjects.get(event.subject), Run):
        if r.open or not isinstance(task := state.subjects.get(r.about), Task):
            return {}
        runs, named = {x.id for x in state.of(Run) if x.about == task.id}, set(CHANGE_ID.findall(task.brief))
        live_for = {f"{c.home or c.repo}#{c.number}" for c in state.live(Change)}
        changes = [
            open_row(state, c, False, {})
            for c in state.of(Change)
            if c.run in runs
            or (c.id in named and (c.open or c.id not in live_for))
            or (c.open and f"{c.home or c.repo}#{c.number}" in named)
        ]
        log = Path(r.stream).with_suffix(".log") if r.stream and r.outcome != "ok" and not r.result else None
        why = {"why": lines[-1]} if log and log.is_file() and (lines := log.read_text().strip().splitlines()) else {}
        return {"task": task.id, "outcome": task.outcome} | ({"changes": changes} if changes else {}) | why
    return {}


def prompt(
    state: State,
    data: Mapping[str, Any],
    resumed: bool = False,
    *,
    changed: Mapping[str, Any] | None = None,
    notes: Mapping[str, str] | None = None,
) -> bytes:
    from .cli import usage

    log, run = Log(HOME / "log.db"), state[data["run"]]
    inbox = [s for s in run.inbox[run.read :] if s not in data.get("events", [])]
    evs = log.events([*data.get("events", []), *inbox])
    log.db.close()
    clean = [{k: v for k, v in e.data.items() if k not in DROP} if e.kind == "run.ended" else e.data for e in evs]
    events = [asdict(e) | {"data": d} | returned(state, e) for e, d in zip(evs, clean)]
    about, ended = data["about"], [r for r in state.of(Run) if r.about == data["about"] and r.finished]
    ctx = max(ended, key=lambda r: r.finished).context if ended else 0
    resumed_body = ({"changed": changed} if changed else {}) | {"session": {"context": ctx}}
    cold: dict[str, Any] = (
        {"role": f"{told('side')}\n\n<usage>\n{usage(*PROFILES['role']['side']['verbs'])}\n</usage>", "ask": about}
        if data["role"] == "side"
        else {"projection": projection(state, about)}
    )
    cold |= {"notes": notes} if notes else {}
    lane = isinstance(state.subjects.get(about), Lane)
    goals = deliverable_items(state, about) if lane else []
    running = [row for t in state.live(Task) if lane and t.lane == about and "run" in (row := task_row(state, t))]
    now = {"now": spend.clock(state, time.time(), "%a %b %-d, %-I:%M %p %Z"), "events": events}
    now |= {"posting": config.text("voice/turn.md").strip()} if data["role"] in ROLES else {}
    head = ({"deliverables": goals} if goals else {}) | now | ({"running": running} if running else {})
    return json.dumps(head | (resumed_body if resumed else cold), default=sorted).encode()


JOB_PY = (
    "import json, subprocess, sys\n"
    "p = subprocess.Popen(['bash', '-lc', sys.argv[1]], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,"
    " text=True, errors='replace')\n"
    "out = ''\n"
    "for line in p.stdout or ():\n"
    "    out = (out + line)[-32000:]\n"
    "    print(json.dumps({'type': 'job.out', 'text': line.rstrip('\\r\\n')}), flush=True)\n"
    "code = p.wait()\n"
    "rec = {'type': 'result', 'subtype': 'success' if code == 0 else 'error', 'is_error': code != 0,"
    " 'result': out or f'exit {code}', 'exit': code}\n"
    "print(json.dumps(rec), flush=True)\n"
    "sys.exit(code)\n"
)


def box_script(command: str, ref: str | None = None, repo: str | None = None) -> str:
    hosts = PROFILES["hosts"]
    if repo is None and ref is None:
        return command
    checkout, baked = hosts.get("box_checkout", ""), hosts.get("box_repo", "")
    if repo is None or (baked and repo.lower() == baked.lower()):
        if not checkout:
            raise RuntimeError("ccu box needs --repo or [hosts] box_checkout")
        at = f"cd {checkout}"
    else:
        tree, url = f"~/box/{shlex.quote(repo.rpartition('/')[2])}", shlex.quote(f"https://github.com/{repo}")
        at = f"git init -q {tree} && cd {tree} && git remote add origin {url}"
    fetch = f"git fetch -q --depth 1 origin {shlex.quote(ref or 'HEAD')} && git checkout -q FETCH_HEAD"
    return f"{at} && {fetch} && {command}"


async def keyed(machine: str, only: list[str] | None = None) -> None:
    if only != []:
        await output(*remote("keys", "push", *(["--only", ",".join(only)] if only else []), machine))


Read = dict[str, tuple[int, list[str], int | None]]


def box_lines(state: State, task: str, seen: Read) -> tuple[list[str], int | None]:
    """A box job's printed lines across its retried runs, split as httpx splits them, and its exit once it has one.

    seen keeps each run's read offset, lines and exit, so a follower reads only what was appended."""
    lines: list[str] = []
    for r in sorted((r for r in state.of(Run) if r.about == task), key=lambda r: seq(r.id)):
        offset, out, code = seen.get(r.id, (0, [], None))
        if r.stream and Path(r.stream).is_file():
            with open(r.stream, "rb") as spool:
                spool.seek(offset)
                chunk = spool.read()
            done, offset = chunk[: chunk.rfind(b"\n") + 1], offset + chunk.rfind(b"\n") + 1
            for event in map(parse_json, done.splitlines()):
                if event.get("type") == "job.out":
                    out = [*out, *((event.get("text") or "").splitlines() or [""])]
                code = event.get("exit", code) if event.get("type") == "result" else code
                code = event["code"] if event.get("type") == "ccu.exit" and code is None else code
        seen[r.id] = offset, out, code
        lines += out
        if r.open:
            return lines, None
        if r.outcome in ("ok", "failed"):
            return lines, 1 if code is None else code
        lines.append(f"ccu box: {r.id} ended {r.outcome}: {r.result}")
    return lines, None if not isinstance(t := state.subjects.get(task), Task) or t.open else 1


def remote(*verb: str) -> list[str]:
    cc = tomllib.loads((HOME / "config.toml").read_text())["remote"]
    return [*cc["command"], *verb, *cc.get("flags", [])]


async def sync_remote_config(root: Path, rel_cfg: Path, clone: Path, ref: str, now: float) -> None:
    (versions := root.parent / f".{root.name}.d").mkdir(parents=True, exist_ok=True)
    sha = await context.fetch(clone, ref, track=False)
    tree_key = (await context.git(clone, "rev-parse", f"{sha}:tools")).strip()
    if (m := root / ".ccu-refreshed").is_file() and (root / rel_cfg).is_file() and m.read_text().strip() == tree_key:
        os.utime(m, (now, now))
        return
    tag = uuid.uuid4().hex[:8]
    staged, tar_path = versions / f"{sha[:12]}-{tag}", versions / f".archive-{tag}.tar"
    staged.mkdir(parents=True)
    try:
        await context.git(clone, "archive", "--format=tar", "-o", str(tar_path), sha, "--", "tools")
        with tarfile.open(tar_path) as archive:
            archive.extractall(staged, filter="tar")
        if not (staged / rel_cfg).is_file():
            raise RuntimeError(f"refreshed tree at {sha[:12]} missing {rel_cfg}")
        (stamp := staged / ".ccu-refreshed").write_text(f"{tree_key}\n")
        os.utime(stamp, (now, now))
        (link := root.parent / f".{root.name}.link.{tag}").symlink_to(Path(versions.name) / staged.name)
        if not root.is_symlink() and root.exists():
            os.rename(root, versions / f"prev-{tag}")
        os.replace(link, root)
    except BaseException:
        shutil.rmtree(staged, ignore_errors=True)
        raise
    finally:
        tar_path.unlink(missing_ok=True)
    others = [p for p in versions.iterdir() if p != staged and not p.name.startswith(".") and p.is_dir()]
    for old in sorted(others, key=lambda p: p.stat().st_mtime, reverse=True)[1:]:
        shutil.rmtree(old, ignore_errors=True)


async def refresh_remote_config(argv: Sequence[str] | None = None, *, timeout: float = REMOTE_CONFIG_TIMEOUT) -> None:
    args = remote("status") if argv is None else argv
    try:
        cfg = Path(args[args.index("--config") + 1]).expanduser()
        parts = cfg.relative_to(HOME).parts
    except (ValueError, IndexError):
        return
    if len(parts) < 2 or not cfg.is_file():
        return
    text = cfg.read_text()
    spec = m[1].split(" #", 1)[0].strip().strip("'\"") if (m := re.search(r"^repository:\s*(.+)", text, re.M)) else ""
    ref = m[1].split(" #", 1)[0].strip().strip("'\"") if (m := re.search(r"^ref:\s*(.+)", text, re.M)) else ""
    slug = hosts.repo_key(spec).removeprefix("github.com/")
    if not (ref and (clone := next((r.clone for n, r in REPOS.items() if r.clone and n.lower() == slug), None))):
        return
    root, rel_cfg = HOME / parts[0], Path(*parts[1:])
    async with REFRESHING.setdefault(root, asyncio.Lock()):
        now, cfg = time.time(), root / rel_cfg
        probe = marker if (marker := root / ".ccu-refreshed").is_file() else cfg
        if cfg.is_file() and now - probe.stat().st_mtime < REMOTE_CONFIG_TTL:
            return
        try:
            await asyncio.wait_for(sync_remote_config(root, rel_cfg, clone, ref, now), timeout)
        except Exception as error:
            if probe.exists():
                os.utime(probe, (t := time.time(), t))
            msg = f"ccu: remote config refresh failed ({spec}@{ref}); keeping existing copy"
            print(f"{msg}: {type(error).__name__}: {error}", file=sys.stderr)


@dataclass
class DaemonCtx:
    now: Callable[[], float]
    state: Callable[[], State]
    pending_starts: Callable[[str], list[str]]
    cleared: list[str]


@dataclass
class ClaimHandle:
    aborted: bool = False
    proc: asyncio.subprocess.Process | None = None
    done: asyncio.Event = field(default_factory=asyncio.Event)


@asynccontextmanager
async def claim_lock(id: str) -> AsyncIterator[None]:
    lock, count = CLAIM_LOCKS.get(id) or (asyncio.Lock(), 0)
    CLAIM_LOCKS[id] = (lock, count + 1)
    try:
        async with lock:
            yield
    finally:
        lock, count = CLAIM_LOCKS.pop(id)
        if count > 1:
            CLAIM_LOCKS[id] = (lock, count - 1)


def live_state(fallback: State) -> State:
    return ctx.state() if (ctx := CTX.get()) else fallback


def mark_clear(id: str) -> None:
    if (ctx := CTX.get()) and id not in ctx.cleared:
        ctx.cleared.append(id)


def now_for(run: Run) -> float:
    return (
        ctx.now()
        if (ctx := CTX.get())
        else run.started
        if run.started is not None and run.started < 1e9
        else time.time()
    )


def claim_deadline(run: Run, now: float) -> float:
    end = now + CLAIM_TIMEOUT
    s = run.started + CLAIM_TIMEOUT if run.started is not None else end
    w = run.wait.deadline - CLAIM_MARGIN if run.wait and run.wait.deadline is not None else end
    return min(end, s, w)


def clear_claim(id: str) -> None:
    runs = HOME / "runs"
    for p in (runs / f"{id}.claim", *runs.glob(f"{id}.cpid*")):
        p.unlink(missing_ok=True)


def abort_claim(run_id: str) -> asyncio.subprocess.Process | None:
    if not (handle := CLAIMING.get(run_id)):
        return None
    handle.aborted = True
    if handle.proc and handle.proc.returncode is None:
        with suppress(ProcessLookupError):
            os.killpg(handle.proc.pid, signal.SIGKILL)
        return handle.proc
    return None


def check_claim(handle: ClaimHandle, deadline: float, me: Run, step: str) -> float:
    if handle.aborted:
        raise RuntimeError("claim aborted before pool claim")
    if (remaining := deadline - now_for(me)) <= 0:
        raise TimeoutError(f"pool claim deadline exceeded ({step})")
    return remaining


async def run_claim(pid_file: Path, handle: ClaimHandle, argv: Sequence[str]) -> bytes:
    if handle.aborted:
        raise RuntimeError("claim aborted")
    pipe = asyncio.subprocess.PIPE
    p = await asyncio.create_subprocess_exec(
        "sh", "-c", CLAIM_SH, str(pid_file), *argv, stdout=pipe, stderr=pipe, start_new_session=True
    )
    handle.proc = p
    try:
        if handle.aborted:
            raise RuntimeError("claim aborted")
        out, err = await p.communicate()
    except BaseException:
        if p.returncode is None:
            with suppress(ProcessLookupError):
                os.killpg(p.pid, signal.SIGKILL)
            await p.wait()
        raise
    finally:
        if handle.proc is p:
            handle.proc = None
    if p.returncode == 97:
        raise RuntimeError("duplicate claim refused")
    if p.returncode:
        raise RuntimeError(f"{' '.join(argv[:2])} exited {p.returncode}: {tail(out, err).strip()}")
    return out


async def kill_claim(pid_file: Path, step: str) -> bool:
    with suppress(FileExistsError):
        with pid_file.open("xb") as f:
            f.write(b"0\n")
        return True
    if not (pid := read_pid(pid_file)) or pid <= 0 or not living(pid):
        return True
    code, shown = await spawned("ps", "-ww", "-o", "command=", "-p", str(pid))
    if code or (not re.search(rf"(?:^|\s){re.escape(step)}(?:\s|$)", shown) and str(pid_file) not in shown):
        return True
    for sig, tries in ((signal.SIGTERM, 10), (signal.SIGKILL, 20)):
        with suppress(ProcessLookupError):
            os.killpg(pid, sig)
        for _ in range(tries):
            if not living(pid):
                with suppress(ProcessLookupError):
                    os.killpg(pid, signal.SIGKILL)
                return True
            await effects.wait(0.05)
    return not living(pid)


async def remote_list(argv: Sequence[str], key: str, timeout: float = STEP_PROBE_TIMEOUT) -> list[Mapping[str, Any]]:
    raw = await asyncio.wait_for(output(*argv), timeout)
    doc = json.loads(raw)
    if not isinstance(doc, Mapping) or key not in doc:
        raise RuntimeError(f"missing {key} in {' '.join(argv[:3])} output")
    items = doc[key]
    if items is not None and not (isinstance(items, list) and all(isinstance(x, Mapping) for x in items)):
        raise RuntimeError(f"invalid {key} in {' '.join(argv[:3])} output")
    return items or []


async def try_remote_list(
    argv: Sequence[str], key: str, timeout: float = STEP_PROBE_TIMEOUT
) -> tuple[list[Mapping[str, Any]] | None, str]:
    try:
        return await remote_list(argv, key, timeout), ""
    except Exception as error:
        return None, f"{type(error).__name__}: {error}"


async def precheck_claim(step: str, deadline: float, me: Run, handle: ClaimHandle) -> None:
    ws_list, ws_err = await try_remote_list(
        remote("status"), "workspaces", min(STEP_PROBE_TIMEOUT, check_claim(handle, deadline, me, step))
    )
    if ws_list is None:
        raise RuntimeError(f"claim refused: pre-claim status unavailable for {step}: {ws_err}")
    pool_list, pool_err = await try_remote_list(
        remote("orca", "pool", "status"), "members", min(STEP_PROBE_TIMEOUT, check_claim(handle, deadline, me, step))
    )
    if pool_list is None:
        raise RuntimeError(f"claim refused: pre-claim pool status unavailable for {step}: {pool_err}")
    if any(w.get("name") == step for w in ws_list) or any(
        m.get("lane") == step or m.get("name") == step for m in pool_list
    ):
        raise RuntimeError(f"claim refused: workspace {step} already exists")


def ws_issues(
    ws: str, member: Mapping[str, Any] | None, rows: list[Mapping[str, Any]] | None, missing_ws: str
) -> list[str]:
    issues: list[str] = []
    if member is not None and (mstate := member.get("state")) not in ACTIVE_POOL_STATES:
        issues.append(f"pool member {ws} is {mstate or 'unknown'}")
    if rows is not None:
        if not rows:
            issues.append(f"workspace {ws} missing from status (no machine)")
        else:
            if len(rows) > 1:
                issues.append(f"duplicate status entries for {ws}")
            if any(w.get("unverified") for w in rows):
                issues.append(f"workspace {ws} is unverified")
            if any(not (isinstance(m := w.get("machine"), str) and m.strip()) for w in rows):
                issues.append(f"workspace {ws} has no machine")
    if ws == missing_ws and not any("no machine" in x for x in issues):
        issues.append(f"workspace {ws} has no machine")
    return issues


async def reconcile_claim(stream: Path, step: str, state: State, run: Run, *, missing_ws: str = "") -> list[ClaimNote]:
    raw = parse_json(p.read_bytes()) if (p := stream.with_suffix(".claim")).is_file() else {}
    valid = raw.get("workspace") == step and raw.get("run") == run.id
    dead = await kill_claim(stream.with_suffix(".cpid"), step)
    ws_list, ws_err = await try_remote_list(remote("status"), "workspaces")
    pool_list, pool_err = await try_remote_list(remote("orca", "pool", "status"), "members")
    state = live_state(state)

    ws_rows: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for w in ws_list or ():
        if isinstance(name := w.get("name"), str) and name:
            ws_rows[name].append(w)
    pool_by_name = {m["name"]: m for m in pool_list or () if isinstance(m.get("name"), str) and m["name"]}
    pool_matches = [m for m in pool_list or () if m.get("lane") == step]
    pool_names = [m["name"] for m in pool_matches if isinstance(m.get("name"), str) and m["name"]]
    step_ok = step in ws_rows and (step not in pool_by_name or pool_by_name[step].get("lane") == step)
    all_names = list(dict.fromkeys([*pool_names, *([step] if step_ok else ()), *([missing_ws] if missing_ws else ())]))

    errs = [e for e in (ws_err and f"status: {ws_err}", pool_err and f"orca pool status: {pool_err}") if e]
    amb = [
        x
        for x in (
            None if dead else f"surviving pool claim for {step} could not be stopped",
            None if valid else f"corrupt claim record for {step}",
            None if not valid or raw.get("proven") is True else f"pre-claim absence unproven for {step}",
            f"lookup failed for {step} ({'; '.join(errs)})" if errs else None,
            f"pool member for {step} missing workspace name" if len(pool_names) < len(pool_matches) else None,
            f"multiple workspaces matched {step}: {', '.join(all_names) or step}"
            if len(all_names) > 1 or len(pool_matches) > 1
            else None,
        )
        if x
    ]
    candidates = [ws for ws in all_names if not reduce.workspace_held(state, ws)]
    if not candidates:
        return [("", None, "; ".join(amb))] if amb else []
    matched = {m["name"]: m for m in pool_matches if isinstance(m.get("name"), str) and m["name"]}
    out: list[ClaimNote] = []
    for ws in candidates:
        rows = ws_rows.get(ws, []) if ws_list is not None else None
        out.append(("", ws, "; ".join([*amb, *ws_issues(ws, matched.get(ws), rows, missing_ws)])))
    return out


def claim_extra(obs: Sequence[ClaimNote]) -> dict[str, Any]:
    if not obs:
        return {}
    if len(obs) == 1:
        st, ws, amb = obs[0]
        return {"stream": st} | ({"workspace": ws} if ws else {}) | ({"ambiguous": amb} if amb else {})
    return {"claims": [{"stream": st, "workspace": ws, "ambiguous": amb} for st, ws, amb in obs]}


async def pending_claim(head: Mapping[str, Any], stream: Path, step: str, state: State, me: Run) -> list[ClaimNote]:
    ws, _ = box_claim(head, state, me)
    if ws is not None:
        return [(str(stream) if head else "", ws, "")]
    if not head and stream.with_suffix(".claim").is_file():
        return await reconcile_claim(stream, step, state, me)
    return []


def claim_ids_for(run: Run) -> list[str]:
    ids = list(ctx.pending_starts(run.id)) if (ctx := CTX.get()) else []
    fallback = not ids
    if (runs := HOME / "runs").is_dir():
        parts = run.id.split("-")
        prefix = f"{parts[1].split('.')[0]}." if len(parts) > 1 and parts[1].split(".")[0].isdigit() else ""
        for p in sorted(runs.glob("*.claim")):
            if (cid := p.stem) in ids:
                continue
            raw = parse_json(p.read_bytes())
            if raw.get("run") == run.id or (fallback and not raw.get("run") and prefix and cid.startswith(prefix)):
                ids.append(cid)
    return ids


async def output(*argv: str) -> bytes:
    if gate := CLAIM_GATE.get():
        return await run_claim(gate[0], gate[1], argv)
    code, said = await spawned(*argv)
    if code:
        raise RuntimeError(f"{' '.join(argv[:2])} exited {code}: {said.strip()}")
    return said.encode()


async def fetched(tree: Path) -> str:
    said = ""
    for _ in range(3):
        code, said = await spawned("git", "-C", str(tree), "fetch", "-q", "--no-tags", "--refmap=", "origin", "HEAD")
        if not code:
            return "FETCH_HEAD"
    now, why = time.strftime("%Y-%m-%d %H:%M:%S %Z"), f" ({s})" if (s := " ".join(said.split())) else ""
    print(f"{now} ccu: warning: fetch failed for {tree}{why}; using origin/HEAD", file=sys.stderr, flush=True)
    return "origin/HEAD"


async def checkout(id: str, clone: Path, name: str, ref: str | None = None) -> Path:
    tree = HOME / "checkouts" / id / name.rpartition("/")[2]
    if tree.exists():
        await output("git", "-C", str(clone), "worktree", "remove", "--force", str(tree))
    await output("git", "-C", str(clone), "worktree", "add", "-q", "--detach", "--no-checkout", str(tree))
    if ref:
        await output("git", "-C", str(tree), "fetch", "-q", "--no-tags", "--refmap=", "origin", ref)
    await output("git", "-C", str(tree), "reset", "-q", "--hard", "FETCH_HEAD" if ref else await fetched(tree))
    return tree


async def checkouts(id: str) -> list[Path]:
    return [await checkout(id, r.clone, r.name) for r in REPOS.values() if r.clone]


def detach(
    argv: list[str],
    stream: Path,
    stdin: bytes,
    gate: Path,
    env: Mapping[str, str] | None = None,
    trees: Sequence[Path] = (),
) -> int:
    if gate.exists():
        return int(gate.read_text())
    claim = 'set -C; { echo $$ > "$0"; } 2> /dev/null || exit 0; set +C'
    tidy = "".join(f"git -C {shlex.quote(str(t))} worktree remove --force {shlex.quote(str(t))}; " for t in trees)
    tidy += f"rmdir {shlex.quote(str(trees[0].parent))}; " if trees else ""
    script = f"{claim}; tidy() {{ :; {tidy}}}; trap 'tidy; exit 143' TERM; \"$@\"; echo '{EXIT}'$?'}}'; tidy"
    fed = stream.with_suffix(".in")
    fed.write_bytes(stdin)
    with fed.open("rb") as feed, stream.open("ab") as out, stream.with_suffix(".log").open("ab") as log:
        argv, cwd = ["sh", "-c", script, str(gate), *argv], trees[0] if trees else stream.parent
        return subprocess.Popen(argv, stdin=feed, stdout=out, stderr=log, env=env, cwd=cwd, start_new_session=True).pid


def header(stream: Path) -> tuple[dict[str, Any], int]:
    if not stream.is_file():
        return {}, 0
    with stream.open("rb") as lines:
        line = lines.readline()
    return parse_json(line) if line.endswith(b"\n") else {}, len(line)


def box_claim(head: Mapping[str, Any], state: State, run: Run, found: Any = None) -> tuple[str | None, bool]:
    ws, job = head.get("workspace"), run.role == JOB
    ret = None if job or not ws else reduce.retained(state, run.about)
    reused = not job and bool(found or head.get("kept") or (ret and ret.workspace == ws))
    return (ws if host_driver(head) is BOX_HOST and isinstance(ws, str) and ws and not reused else None), reused


def claim_stopped(handle: ClaimHandle, state: State, me: Run) -> bool:
    cur = live_state(state)
    return (
        handle.aborted or not isinstance(r := cur.subjects.get(me.id), Run) or not r.open or reduce.task_stopped(cur, r)
    )


@executor("run.start")
async def start(id: str, effect: Effect, state: State) -> Outcome | None:
    async with claim_lock(id):
        state = live_state(state)
        me = state[effect.data["run"]]
        remote_box = hosts.host(me) in ("remote", BOX)
        handle = ClaimHandle()
        if remote_box:
            CLAIMING[me.id] = handle
        try:
            return await start_once(id, effect, state, handle, remote_box)
        finally:
            if CLAIMING.get(me.id) is handle:
                CLAIMING.pop(me.id, None)
            handle.done.set()


async def start_once(id: str, effect: Effect, state: State, handle: ClaimHandle, remote_box: bool) -> Outcome | None:
    data, stream, me = effect.data, HOME / "runs" / f"{id}.jsonl", state[effect.data["run"]]
    gate, head = stream.with_suffix(".pid"), header(stream)[0]
    claim_file, pid_file = stream.with_suffix(".claim"), stream.with_suffix(".cpid")
    is_job, step, had_head = me.role == JOB, "ccu-" + id.replace(".", "-"), bool(head)
    if not gate.exists() and remote_box and (not me.open or reduce.task_stopped(state, me)):
        obs = await pending_claim(head, stream, step, state, me)
        if obs or claim_file.is_file():
            mark_clear(id)
        if obs:
            return "run.ended", me.id, {"outcome": "unstarted", "result": "stopped before launch"} | claim_extra(obs)
        return ("run.ended", me.id, {"outcome": "stopped", **reduce.stopped_outcome(state, me)}) if me.open else None
    if not gate.exists() and not head.get("agent_id") and spend.stopped(state, me, time.time()):
        obs = await pending_claim(head, stream, step, state, me)
        if obs or claim_file.is_file():
            mark_clear(id)
        return "run.held", me.id, dict(data) | claim_extra(obs)
    stream.parent.mkdir(parents=True, exist_ok=True)
    profile = None if is_job else PROFILES["role"][me.role]
    read = 0 if is_job else len(me.inbox)
    bound = None if is_job else lane if isinstance(lane := state.subjects.get(data.get("lane") or ""), Lane) else None
    found: dict[str, Any] | None = None
    claimed_attempt, missing_ws = False, ""
    try:
        project_rules = await context.rules_for(bound.context) if bound and bound.context else ""
        if profile and profile["host"] == CURSOR:
            if not head.get("agent_id"):
                await remember_secrets()
                task, client = state[data["about"]], cursor_client()
                aid = data.get("agent_id") or task.needs.get("agent_id")
                aid = aid or (warm(state, task.id, time.time(), cursor=True) if profile.get("resume", True) else None)
                text, env = prompt(state, data).decode(), None
                if aid:
                    res = await client.followup(aid, text, steer=bool(data.get("steer") or task.needs.get("steer")))
                    rid, url = (res.get("run") or {}).get("id") or res.get("runId"), None
                else:
                    target = repo(task.repo)
                    prior = sorted(
                        (r for r in state.of(Run) if r.about == task.id and r.role != "judge" and r.id != data["run"]),
                        key=lambda r: seq(r.id),
                    )
                    unstarted = [r.id for i, r in enumerate(prior) if all(x.outcome == "unstarted" for x in prior[i:])]
                    anchor = unstarted[0] if unstarted else data["run"]
                    src = ask.source if isinstance(ask := state.subjects.get(task.ask), Ask) else ""
                    want = f"bc-{uuid.uuid5(uuid.NAMESPACE_URL, f'{src}:{anchor}')}"
                    full = "\n\n".join(filter(None, (told(data["role"]), target.rules(), project_rules, text)))
                    effort = task.effort or profile["effort"]
                    model = {"id": profile["model"], "params": [{"id": "reasoning_effort", "value": effort}]}
                    named, slug = target.config.get("cursor_env"), task.repo.strip().lower()
                    res = await client.agent(want) if unstarted else None
                    if res is None:
                        cached, run_name = not named and slug in hosts.CURSOR_ENVS, f"{data['run']} {task.brief}"
                        env = {"type": "cloud", "name": named} if named else await client.environment(task.repo)
                        try:
                            res = await client.create(full, model=model, env=env, name=run_name, agent_id=want)
                        except httpx.HTTPStatusError as err:
                            code, _ = hosts.cursor_error(err.response)
                            if not cached or not (err.response.status_code == 404 or code == "environment_not_found"):
                                raise
                            if hosts.CURSOR_ENVS.get(slug) == env:
                                hosts.CURSOR_ENVS.pop(slug, None)
                            env = await client.environment(task.repo)
                            res = await client.create(full, model=model, env=env, name=run_name, agent_id=want)
                    aid, rid, url = res["agent"]["id"], res["run"]["id"], res["agent"].get("url")
                head = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:{aid}", "agent_id": aid}
                head |= {"run_id": rid, "url": url, "model": profile["model"]} | ({"env": env} if env else {})
                stream.write_text(json.dumps(head) + "\n")
            started = {"stream": str(stream), "pid": None, "host": head["host"], "model": head["model"], "read": read}
            return "run.started", data["run"], started
        if is_job:
            task: Task = state[data["about"]]
            sprite, ref, cmd = task.needs.get("host", BOX) != "local", task.needs.get("ref"), task.needs["command"]
            trees: list[Path] = []
            if not sprite and task.repo and not gate.exists():
                if not ((target := REPOS.get(task.repo)) and target.clone):
                    raise RuntimeError(f"{task.repo} has no local clone configured for --host local")
                trees = [await checkout(id, target.clone, target.name, ref)]
            elif not sprite and ref and not task.repo:
                raise ValueError("--ref with --host local requires --repo")
            fork, stdin = None, b""
        else:
            sprite, owner = profile["host"] == "remote", data["role"] == "owner"
            resuming = not sprite and profile.get("resume", True)
            since = bound.curated if owner and bound else 0.0
            prior = warm_run(state, data["about"], time.time(), since=since) if resuming else None
            resume, events_only, changed = prior.session if prior else None, False, None
            if owner:
                current = projection(state, data["about"])
                if prior is not None:
                    sent_run, sent = SENT.get(data["about"], (None, {}))
                    if sent_run == prior.id:
                        changed, events_only = projection_diff(sent, current), True
                    else:
                        resume = None
                if not gate.exists():
                    SENT[data["about"]] = (data["run"], current)
            cold = owner and not events_only and bound and bound.context
            notes = await context.notes_for(bound.context, bound.id) if cold else None
            body = prompt(state, data, resumed=events_only, changed=changed, notes=notes)
            picked, root = bound.model if bound else None, not (bound and bound.parent)
            found = await kept(state, data["about"]) if sprite and not had_head else None
            resume = found["session"] if found and not found["step"] else resume
            fork = live_session(state[data["fork"]]) if data.get("fork") else None
            argv, lead = command(data["role"], resume, not sprite, picked, project_rules, root=root, fork=fork)
            trees = await checkouts(id) if not sprite and profile.get("checkout") and not gate.exists() else []
            stdin = lead + body
        if not sprite:
            head = {"type": "ccu.start", "host": "local"}
            head |= {"model": profile["model"]} if profile and codex.is_codex(profile["model"]) else {}
            head |= {"base": codex.token_usage(HOME / "codex", fork)} if fork else {}
        elif found:
            head = {"type": "ccu.start", "host": found["host"], "workspace": found["workspace"], "kept": True}
            head["step"] = found["step"] or step
        elif not had_head:
            if claim_file.is_file():
                claimed_attempt = True
                raise RuntimeError(f"interrupted during pool claim for {step}")
            deadline = claim_deadline(me, now_for(me))
            check_claim(handle, deadline, me, step)
            cur = live_state(state)
            if reduce.workspace_held(cur, step) or any(reduce.release_ws(cur, r) == step for r in cur.live(Release)):
                raise RuntimeError(f"claim refused: workspace {step} is already owned")
            claim = remote("pool", "claim", step)
            await refresh_remote_config(
                claim, timeout=min(REMOTE_CONFIG_TIMEOUT, check_claim(handle, deadline, me, step))
            )
            await precheck_claim(step, deadline, me, handle)
            remaining = check_claim(handle, deadline, me, step)
            if claim_stopped(handle, state, me):
                raise RuntimeError("claim aborted before pool claim")
            rec = {"workspace": step, "run": me.id, "at": now_for(me), "deadline": deadline, "proven": True}
            fd = os.open(claim_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            try:
                os.write(fd, (json.dumps(rec) + "\n").encode())
            except BaseException:
                claim_file.unlink(missing_ok=True)
                raise
            finally:
                os.close(fd)
            claimed_attempt = True
            token = CLAIM_GATE.set((pid_file, handle))
            try:
                raw = await asyncio.wait_for(output(*claim), remaining)
            finally:
                CLAIM_GATE.reset(token)
            c = json.loads(raw)
            if not isinstance(c, Mapping):
                raise RuntimeError(f"invalid pool claim output for {step}")
            ws_name, machine = c.get("workspace"), c.get("machine")
            if not (isinstance(ws_name, str) and ws_name.strip()):
                raise RuntimeError(f"pool claim returned empty workspace for {step}")
            if not (isinstance(machine, str) and machine.strip()):
                missing_ws = ws_name
                raise RuntimeError(f"pool claim returned workspace {ws_name} with no machine")
            head = {"type": "ccu.start", "host": machine, "workspace": ws_name, "step": step}
            head |= {"driver": BOX} if is_job else {}
            claimed_attempt = False
            if claim_stopped(handle, state, me):
                raise RuntimeError("claim aborted after pool claim")
        if remote_box and claim_stopped(handle, state, me):
            raise RuntimeError("claim aborted before launch")
        if not gate.exists():
            stream.write_text(json.dumps(head) + "\n")
            if sprite and not found:
                clear_claim(id)
        if is_job and sprite:
            if not gate.exists():
                await keyed(head["host"], PROFILES["hosts"].get("box_keys"))
            script = box_script(cmd, ref=ref, repo=task.repo)
            argv = [*remote("step", "--id", head["step"], head["host"]), "--", "python3", "-c", JOB_PY, script]
        elif is_job:
            local, argv = (await inherited_env()) | {"CCU_RUN": data["run"]}, [sys.executable, "-c", JOB_PY, cmd]
        elif sprite:
            said = await output(*remote("keys", "push", head["host"]))
            try:
                pushed(head["host"], said)
            except Exception:
                KEYS.pop(head["host"], None)
            if not gate.exists() and not head.get("kept"):
                spec = tomllib.loads((HOME / "config.toml").read_text())["remote"].get("ccu", CCU)
                await output(*remote("step", head["host"]), "--", "uv", "tool", "install", "-q", "-p", "3.13", spec)
                await output(*remote("step", head["host"]), "--", "sh", "-c", identities()[0])
            extra = {"CCU_RUN": data["run"]} | ({"CCU_URL": effects.URL} if effects.URL else {}) | identities()[1]
            env = ["env", *(f"{k}={v}" for k, v in (PROFILES["session"]["env"] | extra).items())]
            argv = [*remote("step", "--id", head["step"], "--stdin", head["host"]), "--", *env, *argv]
        else:
            roots = {var: repo.split("/")[1] for var, repo in PROFILES["session"]["roots"].items()}
            local = await environment(data["run"], data["role"])
            local |= {v: str(t) for v, n in roots.items() for t in trees if t.name == n}
        if remote_box and claim_stopped(handle, state, me):
            raise RuntimeError("claim aborted before launch")
        pid = detach(argv, stream, stdin, gate, None if sprite else local, trees)
    except Exception as error:
        if not gate.exists() and (made := HOME / "checkouts" / id).exists():
            shutil.rmtree(made)
            for target in (r for r in REPOS.values() if r.clone):
                await output("git", "-C", str(target.clone), "worktree", "prune")
        cur = live_state(state)
        ws, reused = box_claim(head, cur, me, found)
        if ws is not None:
            disk = header(stream)[0] if head else {}
            ok = bool(head) and host_driver(disk) is BOX_HOST and disk.get("workspace") == ws
            obs: list[ClaimNote] = [(str(stream) if ok else "", ws, "")]
            mark_clear(id)
        elif not reused and claimed_attempt:
            obs = await reconcile_claim(stream, step, cur, me, missing_ws=missing_ws)
            mark_clear(id)
        else:
            obs = []
        out = {"outcome": "lost" if reused else "unstarted", "result": f"{type(error).__name__}: {error}"}
        return "run.ended", me.id, out | claim_extra(obs)
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])} if sprite else {}
    started = {"stream": str(stream), "pid": pid, "host": head["host"]} | ({} if is_job else {"read": read}) | extra
    return "run.started", data["run"], started


def summary(event: Mapping[str, Any]) -> str | None:
    if event.get("type") == "item.completed":
        event = codex.Translator().translate(event)
    match event.get("type"):
        case "assistant":
            for block in event["message"]["content"]:
                if block["type"] == "text" and block["text"].strip():
                    return block["text"].strip().splitlines()[0][:200]
                if block["type"] == "tool_use" and (step := tool_step(block.get("name") or "", block["input"])):
                    return step
        case "cursor.assistant" if text := (event.get("text") or "").strip():
            return text.splitlines()[0][:200]
        case "cursor.tool_call":
            return tool_step(*cursor_tool(event))
        case "job.out" if text := (event.get("text") or "").strip():
            return text[:200]
    return None


CURSOR_TOOLS = {
    "run_terminal_cmd": "Shell",
    "read_file": "Read",
    "edit_file": "Edit",
    "write_file": "Write",
    "delete_file": "Delete",
    "grep_search": "Grep",
    "file_search": "Glob",
    "web_fetch": "WebFetch",
    "web_search": "WebSearch",
}
ACTION_TOOLS = frozenset("Read Edit Write MultiEdit NotebookEdit Delete Grep Glob WebFetch WebSearch".split())
SHELL_WRAP = re.compile(r"^(?:/\S+/)?(?:z|ba)?sh\s+-[a-z]*c\s+")
STEP_ARGS = tuple("command pattern globPattern query path file_path url targetDirectory prompt title".split())
STEP_SKIP = frozenset(
    "parsingResult simpleCommands toolCallId conversationId requestId timeoutBehavior "
    "hardTimeout fileOutputThresholdBytes closeStdin timeout description explanation".split()
)


def cursor_tool(event: Mapping[str, Any]) -> tuple[str, Any]:
    name, args = str(event.get("name") or "tool"), event.get("args")
    if name == "mcp" and isinstance(args, Mapping):
        inner = args.get("args")
        return f"{args['serverIdentifier']}: {args['toolName']}", inner if isinstance(inner, Mapping) else args
    return CURSOR_TOOLS.get(name, name), args


def tool_step(name: str, a: Any) -> str | None:
    info = step_input(a) if isinstance(a, Mapping) else {}
    arg = info.get("arg")
    return info.get("description") or (f"{name} {arg}"[:200] if name in ACTION_TOOLS and arg else None)


def unwrap_shell(cmd: str) -> str:
    rest = SHELL_WRAP.sub("", cmd.strip())
    return rest[1:-1] if len(rest) >= 2 and rest[0] == rest[-1] and rest[0] in ("'", '"') else rest


def step_input(a: Mapping[str, Any]) -> dict[str, str]:
    clean = {k: v for k, v in a.items() if k not in STEP_SKIP and v not in (None, "", [], {})}
    pick = next((a[k] for k in STEP_ARGS if isinstance(a.get(k), str) and a[k].strip()), next(iter(clean.values()), ""))
    d, path = a.get("description") or a.get("explanation"), a.get("file_path") or a.get("path") or ""
    desc = str(d).strip().splitlines()[0][:120] if isinstance(d, str) and d.strip() else ""
    if isinstance(cmd := a.get("command"), str):
        text = cmd
    elif isinstance(body := a.get("content") or a.get("streamContent"), str):
        text = f"{path}\n\n{body}" if path else body
    elif isinstance(old := a.get("old_string"), str) and isinstance(new := a.get("new_string"), str):
        diff = [*(f"- {x}" for x in old.splitlines()), *(f"+ {x}" for x in new.splitlines())]
        text = "\n".join(filter(None, [path, *diff]))
    elif len(clean) == 1 and isinstance(only := next(iter(clean.values())), str):
        text = only
    else:
        text = "\n".join(f"{k}: {v if isinstance(v, str) else json.dumps(v)}" for k, v in clean.items())
    arg = str(pick).strip().partition("\n")[0][:120]
    title = desc or (unwrap_shell(cmd).partition("\n")[0][:120] if isinstance(cmd, str) and cmd.strip() else arg)
    return {k: v for k, v in (("arg", arg), ("description", desc), ("title", title), ("input", text[:4000])) if v}


def step_output(raw: Any) -> str:
    if isinstance(raw, list):
        return "\n".join(p for x in raw if (p := step_output(x)))[:4000]
    if not isinstance(raw, Mapping):
        return "" if raw is None else str(raw)[:4000]
    if k := next((k for k in ("success", "failure", "error") if k in raw), None):
        return step_output(raw[k])
    if any(k in raw for k in ("interleavedOutput", "stdout", "stderr")):
        joined = "\n".join(s for k in ("stdout", "stderr") if isinstance(s := raw.get(k), str) and s)
        return (out if isinstance(out := raw.get("interleavedOutput"), str) else joined)[:4000]
    if k := next((k for k in ("content", "diffString", "output", "message", "text") if k in raw), None):
        return step_output(raw[k])
    if isinstance(wr := raw.get("workspaceResults"), Mapping):
        found = [
            *(f for v in wr.values() for f in (v.get("files") or {}).get("files", ())),
            *(m["file"] for v in wr.values() for m in (v.get("content") or {}).get("matches", ())),
        ]
        return "\n".join(found)[:4000]
    if isinstance(fs := raw.get("files"), list) or "pattern" in raw:
        return "\n".join(map(str, fs or ()))[:4000]
    return json.dumps(raw)[:4000]


def steps(stream: Path, after: int = 0, size: int = 50) -> dict[str, Any]:
    calls: dict[str, dict[str, Any]] = {}
    tr, said = codex.Translator(), []

    def note(text: str) -> None:
        if body := text.strip():
            head = body.splitlines()[0][:120]
            extra = {"output": body[:4000]} if "\n" in body or len(body) > 120 else {}
            row = {"id": (id := f"note-{len(calls)}"), "tool": "note", "description": head, "title": head, "ok": True}
            calls[id] = row | extra

    for e in (tr.translate(parse_json(line)) for line in stream.read_bytes().splitlines()):
        if e.get("type") == "cursor.assistant":
            said.append(e.get("text") or "")
        for b in c if isinstance(c := (e.get("message") or {}).get("content"), list) else ():
            if b["type"] == "text" and e.get("type") == "assistant":
                note(b.get("text") or "")
            elif b["type"] == "tool_use" and b["name"] != "ToolSearch":
                calls[b["id"]] = {"id": b["id"], "tool": b["name"], "title": b["name"]} | step_input(b["input"])
            elif b["type"] == "tool_result" and b["tool_use_id"] in calls:
                calls[b["tool_use_id"]] |= {"ok": not b.get("is_error"), "output": step_output(b.get("content", ""))}
        if e.get("type") == "cursor.tool_call" and e["name"] != "ToolSearch":
            note("".join(said))
            said.clear()
            name, a = cursor_tool(e)
            row = calls.setdefault(e["callId"], {"id": e["callId"], "tool": name, "title": name})
            info = step_input(a) if isinstance(a, Mapping) and a else {}
            if e["name"] == "mcp":
                arg = info.pop("arg", "")
                hit = isinstance(a, Mapping) and any(isinstance(a.get(k), str) and a[k].strip() for k in STEP_ARGS)
                label = info.get("description") or (f"{name} {arg}" if hit else name)
                info |= dict.fromkeys(("title", "description"), label)
            row |= {"tool": name} | info if a else {}
            row |= {"ok": "success" in r, "output": step_output(r)} if (r := e.get("result")) else {}
    note("".join(said))
    rows = [next(g) for _, g in groupby(calls.values(), lambda r: (r["tool"], r.get("description") or r["title"]))]
    return {"steps": rows[after : after + size], "next": after + size if len(rows) > after + size else None}


def cost(message: Mapping[str, Any]) -> tuple[float, dict[str, int]]:
    usage, model = message.get("usage") or {}, message.get("model", "")
    rates = next((r for family, r in PRICES.items() if family in model), PRICES["opus"])
    counts, geo = usage | (usage.get("cache_creation") or {}), 1.1 if usage.get("inference_geo") == "us" else 1.0
    tokens = {f"{model}/{kind}": count for kind, field in USAGE.items() if (count := usage.get(field, 0))}
    return geo * sum(counts.get(kind, 0) * rate for kind, rate in rates.items()) / 1_000_000, tokens


def spent(paid: Mapping[str, tuple[float, dict[str, int]]]) -> dict[str, Any]:
    tokens: Counter[str] = Counter()
    for _, counts in paid.values():
        tokens.update(counts)
    last = list(paid.values())[-1][1] if paid else {}
    ctx = sum(v for k, v in last.items() if not k.endswith("/output"))
    return {"dollars": sum(dollars for dollars, _ in paid.values()), "tokens": dict(tokens), "context": ctx}


def silent(stream: Path) -> str | None:
    """Why a fresh step that exited having written nothing past its head never ran: the last line its follower said.
    A step on a kept box holds earlier work, so its silence is a loss, never a start to throw away."""
    first, _, rest = stream.read_bytes().partition(b"\n")
    if parse_json(first).get("kept") or any(parse_json(line).get("type") != "ccu.exit" for line in rest.splitlines()):
        return None
    said = err.read_text(errors="replace") if (err := stream.with_suffix(".log")).is_file() else ""
    return (said.strip().splitlines() or ["it wrote nothing"])[-1][:300]


def ending(
    result: Mapping[str, Any] | None, code: int | None, offset: int, why: str | None = None, stream: Path | None = None
) -> dict[str, Any]:
    if result is None:
        if code is not None and stream and (never := silent(stream)):
            return {"outcome": "unstarted", "offset": offset, "result": f"unstarted: {never}"}
        return {"outcome": "lost", "offset": offset} | ({"result": why} if why else {})
    usage = result.get("modelUsage", {})
    fields = {"input": "inputTokens", "output": "outputTokens", "cache_read": "cacheReadInputTokens"}
    fields |= {"cache_write": "cacheCreationInputTokens"}
    tokens = {f"{m}/{k}": c.get(f, 0) for m, c in usage.items() for k, f in fields.items()}
    ok = result.get("subtype") == "success" and not result.get("is_error") and code == 0
    dollars = sum(c.get("costUSD", 0.0) for c in usage.values())
    out = {"outcome": "lost" if code is None else "ok" if ok else "failed", "tokens": tokens, "dollars": dollars}
    out |= {"model": max(usage, key=lambda m: usage[m].get("costUSD", 0.0), default=None)}
    last = codex.token_usage(HOME / "codex", sid, kind="last") if (sid := result.get("session_id")) else {}
    out |= {"context": last["input_tokens"]} if last else {}
    text = result.get("result") or (why if code is None else None)
    return out | {"session": result.get("session_id"), "result": text, "offset": offset}


def ended_from(run: Run, info: Spool, stream: Path | None = None) -> Outcome | None:
    _, _, result, exited, _, paid, size, _ = info
    if exited is None:
        return None
    out = ending(result, exited["code"], size, exited.get("why"), stream)
    return "run.ended", run.id, out | ({"context": spent(paid)["context"]} if result and paid else {})


async def cursor_paid(client: CursorCloud, head: Mapping[str, Any], rid: str | None) -> dict[str, Any]:
    (u, usd), model = await client.usage(head["agent_id"], rid), head.get("model") or CURSOR
    ci, co, cr, cw = (u.get(k, 0) for k in ("inputTokens", "outputTokens", "cacheReadTokens", "cacheWriteTokens"))
    mu = {"inputTokens": ci, "outputTokens": co, "cacheReadInputTokens": cr, "cacheCreationInputTokens": cw}
    return {"total_cost_usd": usd, "modelUsage": {model: mu | {"costUSD": usd}}}


async def cursor_settle(client: CursorCloud, path: Path, head: Mapping[str, Any], run: Run, **kw: Any) -> Outcome:
    aid, rid, status, res = head["agent_id"], head.get("run_id"), kw.get("status"), kw.get("result")
    if status is None or (res is None and status == "FINISHED"):
        try:
            info = await client.status(aid, rid)
        except httpx.HTTPStatusError as err:
            if err.response.status_code != 404:
                raise
            return closed(path, run.id, kw.get("found"), why=f"lost: cursor agent {aid} is gone (404)")
        status, res = info.get("status", status or ""), info.get("result") if res is None else res
        if status not in TERMINAL:
            out = {"progress": kw.get("progress") or status}
            return "run.alive", run.id, out | ({"offset": path.stat().st_size} if kw.get("offset") else {})
    if done := ended_from(run, inspect_stream(path), path):
        return done
    paid = await cursor_paid(client, head, rid)
    code = 0 if status == "FINISHED" else 1 if status == "ERROR" else None
    why = None if code is not None else (res or f"lost: cursor run {rid or aid} ended with status {status}")
    rec = {"type": "result", "subtype": "success" if code == 0 else "error", "is_error": code != 0}
    rec |= {"result": res or why, "session_id": aid} | paid
    exit_line = json.dumps({"type": "ccu.exit", "code": code, "why": why}) if why else EXIT + f"{json.dumps(code)}}}"
    with path.open("a") as out:
        out.write(json.dumps(rec) + "\n" + exit_line + "\n")
    return "run.ended", run.id, ending(rec, code, path.stat().st_size, why)


STEP_PROBE = (
    "import fcntl, os, pathlib, sys\n"
    "steps = pathlib.Path.home() / '.cc-remote' / 'steps'\n"
    "d = steps / sys.argv[1]\n"
    "if d.parent != steps or not (lock := d / 'lock').is_file():\n"
    "    print('ccu.step:unknown:no lock')\n"
    "    raise SystemExit(0)\n"
    "fd = os.open(lock, os.O_RDONLY)\n"
    "try:\n"
    "    try:\n"
    "        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
    "    except BlockingIOError:\n"
    "        print('ccu.step:running')\n"
    "        raise SystemExit(0)\n"
    "    fcntl.flock(fd, fcntl.LOCK_UN)\n"
    "    if (ex := d / 'exit').is_file():\n"
    "        code = ex.read_text().strip()\n"
    "        print(f'ccu.step:ended:{code}' if code.lstrip('-').isdigit() else 'ccu.step:unknown:bad exit')\n"
    "    elif (pf := d / 'pid').is_file() and (raw := pf.read_text().strip()).isdigit() and int(raw) > 0:\n"
    "        alive = False\n"
    "        for target in (-int(raw), int(raw)):\n"
    "            try:\n"
    "                os.kill(target, 0)\n"
    "                alive = True\n"
    "            except ProcessLookupError:\n"
    "                pass\n"
    "            except PermissionError:\n"
    "                alive = True\n"
    "        print('ccu.step:running' if alive else 'ccu.step:ended:')\n"
    "    else:\n"
    "        print('ccu.step:unknown:no exit or pid')\n"
    "finally:\n"
    "    os.close(fd)\n"
)


async def box_present(ws: str) -> bool:
    return any(w.get("name") == ws for w in await remote_list(remote("status"), "workspaces"))


async def step_state(box_host: str, step: str) -> tuple[str, str]:
    argv = [*remote("step", box_host), "--", "python3", "-c", STEP_PROBE, step]
    try:
        said = (await asyncio.wait_for(output(*argv), STEP_PROBE_TIMEOUT)).decode()
    except Exception as error:
        return "unknown", f"{type(error).__name__}: {error}"
    lines = [line.strip() for line in said.splitlines() if line.strip().startswith("ccu.step:")]
    if not lines:
        return "unknown", f"unexpected probe output: {said.strip()[:120] or 'empty'}"
    _, kind, *rest = lines[-1].split(":", 2)
    detail = rest[0] if rest else ""
    return (kind, detail) if kind in ("running", "ended") else ("unknown", detail or "unknown")


async def kept(state: State, about: str) -> dict[str, Any] | None:
    """Where a lost builder's work lives: its step, which `step --id` follows if it started and starts if it never did,
    or, once that step ended unfinished, its session to resume on the same box."""
    if not ((r := reduce.retained(state, about)) and r.host and (step := header(p := Path(r.stream))[0].get("step"))):
        return None
    with suppress(Exception):
        if not await box_present(r.workspace):
            return None
    at = {"host": r.host, "workspace": r.workspace, "step": step, "session": None}
    if (st := await step_state(r.host, step))[0] != "ended" or st[1] == "0":
        return at
    sids = (s for x in p.read_bytes().splitlines() if isinstance(s := parse_json(x).get("session_id"), str))
    return at | {"step": None, "session": next(sids, None)}


class Host:
    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        pid = run.pid or read_pid(stream.with_suffix(".pid"))
        if await ours(pid, stream):
            out: dict[str, Any] = {"pid": pid} if pid != run.pid else {}
            return "run.alive", run.id, out | ({"progress": info[4]} if info[4] else {})
        return ended_from(run, inspect_stream(stream), stream) or await self.missing(run, stream, info, id, pid, state)

    async def missing(self, run: Run, stream: Path, info: Spool, id: str, pid: int | None, state: State) -> Outcome:
        why = f"lost: local process {pid} is gone" if pid else "lost: local process missing"
        return closed(stream, run.id, info[2], why=why)

    async def follow(self, run: Run, stream: Path, info: Spool, offset: int, state: State) -> Outcome:
        with open(stream, "rb") as spool, watched(spool) as wake:
            return await appended(spool, run, offset, wake)

    async def stop(self, run: Run, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any] | None:
        if await ours(run.pid, stream):
            with suppress(ProcessLookupError):
                os.killpg(run.pid, signal.SIGTERM)

    async def release(self, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any]:
        return {"host": head.get("host"), "workspace": head.get("workspace")}


def pushed(host: str, said: bytes) -> None:
    at = (json.loads(said or b"{}") or {}).get("expires")
    expiry = datetime.fromisoformat(at).timestamp() if at else math.inf
    KEYS[host] = max(expiry, time.time() + RENEW + 60)


async def renewing(host: str) -> None:
    try:
        pushed(host, await asyncio.wait_for(output(*remote("keys", "push", host)), RENEW_TIMEOUT))
    except Exception:
        KEYS[host] = time.time() + RENEW + 60


def renew(host: str | None) -> asyncio.Task[None] | None:
    if not host or host in RENEWING or KEYS.get(host, 0.0) - time.time() > RENEW:
        return None
    KEYS[host] = time.time() + RENEW + 60
    task = RENEWING[host] = asyncio.create_task(renewing(host))
    task.add_done_callback(lambda t: RENEWING.pop(host, None) if RENEWING.get(host) is t else None)
    return task


class BoxHost(Host):
    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        renew(info[0].get("host") or run.host)
        return await super().probe(run, stream, info, id, state)

    async def follow(self, run: Run, stream: Path, info: Spool, offset: int, state: State) -> Outcome:
        renew(info[0].get("host") or run.host)
        return await super().follow(run, stream, info, offset, state)

    async def missing(self, run: Run, stream: Path, info: Spool, id: str, pid: int | None, state: State) -> Outcome:
        if task := ATTACHING.get(run.id):
            return await asyncio.shield(task)
        head, skip, result, _, progress, _, size, _ = info
        step = {"progress": progress} if progress else {}

        async def reattach() -> Outcome:
            gate = stream.parent / f"{stream.stem}.attach.pid"
            if (ap := read_pid(gate)) and await ours(ap, stream):
                return "run.alive", run.id, {"pid": ap} | step
            box_host, workspace = head["host"], head.get("workspace")
            if not (workspace and await box_present(workspace)):
                return ended_from(run, inspect_stream(stream), stream) or closed(
                    stream, run.id, result, why=f"lost: box {box_host} ({workspace or '?'}) is gone"
                )
            gate.unlink(missing_ok=True)
            argv = remote("step", "attach", head["host"], head["step"], "--offset", str(size - skip))
            return "run.alive", run.id, {"pid": detach(argv, stream, b"", gate)} | step

        task = ATTACHING[run.id] = asyncio.create_task(reattach())
        task.add_done_callback(lambda _: ATTACHING.pop(run.id, None))
        return await asyncio.shield(task)

    async def release(self, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any]:
        workspace = head.get("workspace")
        if workspace and not reduce.workspace_held(state, workspace):
            try:
                await asyncio.wait_for(output(*remote("destroy", workspace)), RENEW_TIMEOUT)
            except Exception as error:
                with suppress(Exception):
                    if isinstance(error, RuntimeError) and not await box_present(workspace):
                        return {"host": head.get("host"), "workspace": workspace}
                raise RuntimeError(f"destroy {workspace}: {error}") from error
        return {"host": head.get("host"), "workspace": workspace}


class CursorHost(Host):
    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        return await cursor_settle(cursor_client(), stream, info[0], run, progress=info[4], found=info[2])

    async def follow(self, run: Run, stream: Path, info: Spool, offset: int, state: State) -> Outcome:
        head, progress, last_id = info[0], info[4], info[7]
        aid, client, saw, since = head["agent_id"], cursor_client(), False, (loop := asyncio.get_running_loop()).time()
        try:
            async with aclosing(client.stream(aid, last_event_id=last_id)) as it:
                while True:
                    try:
                        window = min(STEP, ALIVE) if progress and progress != run.progress else ALIVE
                        due = None if not saw else since + window - loop.time()
                        if due is not None and due <= 0:
                            raise TimeoutError
                        eid, kind, data = await asyncio.wait_for(anext(it), due)
                    except TimeoutError:
                        step = {"progress": progress} if progress and progress != run.progress else {}
                        return "run.alive", run.id, {"offset": stream.stat().st_size} | step
                    except StopAsyncIteration:
                        break
                    entry = {"type": f"cursor.{kind}", **({"event_id": eid} if eid else {}), **data}
                    with stream.open("a") as out:
                        out.write(json.dumps(entry) + "\n")
                    saw, progress = True, summary(entry) or progress
                    if kind == "done":
                        break
                    if (kind == "status" and data.get("status") in TERMINAL) or kind in ("result", "error"):
                        st = "ERROR" if kind == "error" else data.get("status", "FINISHED")
                        txt = (data.get("message") or data.get("code")) if kind == "error" else data.get("text")
                        return await cursor_settle(client, stream, head, run, status=st, result=txt)
        except httpx.HTTPError:
            pass
        return await cursor_settle(client, stream, head, run, progress=progress, offset=saw)

    async def stop(self, run: Run, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any] | None:
        aid, client = head["agent_id"], cursor_client()
        rid = head.get("run_id") or ((found := await client.agent(aid)) and found["run"]["id"])
        streams = [o.stream for o in state.live(Run) if o.id != run.id and o.host == f"{CURSOR}:{aid}" and o.stream]
        siblings = {str(r) for s in streams if (r := header(Path(s))[0].get("run_id"))}
        if siblings and rid in {*siblings, None}:
            return None
        await client.cancel(aid, rid)
        return await cursor_paid(client, head, rid)

    async def release(self, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any]:
        aid, host_name = head["agent_id"], head["host"]
        if not any(r.host == host_name for r in state.live(Run)):
            await cursor_client().archive(aid)
        return {"host": host_name, "workspace": aid}


LOCAL_HOST, BOX_HOST, CURSOR_HOST = Host(), BoxHost(), CursorHost()


def host_driver(head: Mapping[str, Any]) -> Host:
    return CURSOR_HOST if head.get("driver") == CURSOR else BOX_HOST if "step" in head else LOCAL_HOST


@executor("run.follow")
async def follow(id: str, effect: Effect, state: State) -> Outcome:
    run, info = state[effect.data["run"]], inspect_stream(path := Path(effect.data["stream"]))
    return ended_from(run, info, path) or await host_driver(info[0]).follow(
        run, path, info, effect.data["offset"], state
    )


@contextmanager
def watched(spool: BinaryIO) -> Iterator[Callable[[], Awaitable[None]]]:
    loop, queue, changed = asyncio.get_running_loop(), select.kqueue(), asyncio.Event()
    notes = select.KQ_NOTE_WRITE | select.KQ_NOTE_EXTEND
    queue.control([select.kevent(spool, select.KQ_FILTER_VNODE, select.KQ_EV_ADD | select.KQ_EV_CLEAR, notes)], 0)
    loop.add_reader(queue.fileno(), lambda: queue.control(None, 1, 0) and changed.set())

    async def wake() -> None:
        await changed.wait()
        changed.clear()

    try:
        yield wake
    finally:
        loop.remove_reader(queue.fileno())
        queue.close()


def paid_map(events: Sequence[Mapping[str, Any]]) -> dict[Any, tuple[float, dict[str, int]]]:
    msgs = (e["message"] for e in events if e.get("type") == "assistant" and e["message"].get("usage"))
    return {m.get("id"): cost(m) for m in msgs}


async def appended(spool: BinaryIO, run: Run, offset: int, wake: Callable[[], Awaitable[None]]) -> Outcome:
    loop, progress, held = asyncio.get_running_loop(), None, b""
    since, start, tr = loop.time(), offset, codex.Translator()
    spool.seek(0)
    prior = [tr.translate(parse_json(line)) for line in spool.read(offset).splitlines()]
    result, paid = next((e for e in reversed(prior) if e.get("type") == "result"), None), paid_map(prior)
    while True:
        *lines, held = (held + spool.read()).split(b"\n")
        for line in lines:
            offset += len(line) + 1
            event = tr.translate(parse_json(line))
            if event.get("type") == "assistant" and event["message"].get("usage"):
                paid[event["message"].get("id")] = cost(event["message"])
            match event.get("type"):
                case "result":
                    result = event
                case "ccu.exit":
                    out = ending(result, event["code"], offset, event.get("why"), Path(spool.name))
                    return "run.ended", run.id, out | ({"context": spent(paid)["context"]} if result and paid else {})
                case _:
                    progress = summary(event) or progress
        window = min(STEP, ALIVE) if progress and progress != run.progress else ALIVE
        due = None if result or offset == start else since + window - loop.time()
        try:
            if due is not None and due <= 0:
                raise TimeoutError
            await asyncio.wait_for(wake(), due)
        except TimeoutError:
            step = {"progress": progress} if progress and progress != run.progress else {}
            return "run.alive", run.id, {"offset": offset, **spent(paid)} | step


@executor("host.release")
async def release(id: str, effect: Effect, state: State) -> Outcome:
    raw, rid = effect.data["stream"], effect.data["release"]
    rel, r = state.subjects.get(rid), state.subjects.get(rid.removeprefix("release-"))
    if isinstance(rel, Release) and rel.wait == OWNER:
        raise Refused(f"refusing ambiguous release {rid}: {rel.title or rel.workspace}")
    run_ws = r.workspace if isinstance(r, Run) else None
    want = (rel.workspace if isinstance(rel, Release) else None) or run_ws
    stream, head = (Path(raw), header(Path(raw))[0]) if raw else (Path(), {"workspace": want, "step": ""})
    wrong = head.get("workspace") != want or (run_ws and run_ws != want) or host_driver(head) is not BOX_HOST
    if (not raw and not want) or (want and wrong):
        raise RuntimeError(f"release target mismatch: {head.get('workspace')!r} != {want!r}")
    return "host.released", rid, await host_driver(head).release(stream, head, state)


def read_pid(path: Path) -> int | None:
    try:
        return int(path.read_text().strip())
    except (OSError, ValueError):
        return None


def living(pid: int | None) -> bool:
    if pid is None:
        return False
    try:
        return not os.waitpid(pid, os.WNOHANG)[0]
    except ChildProcessError:
        try:
            return os.kill(pid, 0) is None
        except (ProcessLookupError, PermissionError):
            return False


def inspect_stream(stream: Path) -> Spool:
    if not stream.is_file():
        return {}, 0, None, None, None, {}, 0, None
    raw = stream.read_bytes()
    first, sep, _ = raw.partition(b"\n")
    head, skip = (parse_json(first), len(first) + 1) if sep else ({}, len(raw))
    tr = codex.Translator(head.get("model") or "")
    events = [tr.translate(parse_json(line)) for line in raw.splitlines()]
    rev = list(reversed(events))
    result = next((e for e in rev if e.get("type") == "result"), None)
    exited = next((e for e in rev if e.get("type") == "ccu.exit"), None)
    paid = paid_map(events)
    progress = next((s for s in map(summary, rev) if s), None)
    last_id = next((e["event_id"] for e in rev if e.get("event_id")), None)
    return head, skip, result, exited, progress, paid, len(raw), last_id


@executor("run.stop")
async def stop(id: str, effect: Effect, state: State) -> Outcome | None:
    state = live_state(state)
    run = state[effect.data["run"]]
    extra = reduce.stopped_outcome(state, run) or {"result": "stopped: no heartbeat through its checks"}
    if not run.stream and hosts.host(run) in ("remote", BOX):
        if handle := CLAIMING.get(run.id):
            abort_claim(run.id)
            await handle.done.wait()
            state = live_state(state)
            run = state[run.id]
        if not run.stream:
            obs: list[ClaimNote] = []
            for cid in claim_ids_for(run):
                async with claim_lock(cid):
                    cur = live_state(state)
                    me, stream = cur[run.id], HOME / "runs" / f"{cid}.jsonl"
                    gate, head = stream.with_suffix(".pid"), header(stream)[0]
                    if not gate.exists() and (stream.with_suffix(".claim").is_file() or (head and me.stream is None)):
                        obs += await pending_claim(head, stream, "ccu-" + cid.replace(".", "-"), cur, me)
                        mark_clear(cid)
            if obs:
                return "run.ended", run.id, {"outcome": "lost", **extra} | claim_extra(obs)
            if not live_state(state)[run.id].open:
                return None
    if not run.stream:
        return "run.ended", run.id, {"outcome": "lost", **extra}
    stream, (head, _, found, *_) = (p := Path(run.stream)), inspect_stream(p)
    paid = await host_driver(head).stop(run, stream, head, live_state(state)) or found
    kind, subject, data = closed(stream, run.id, paid, why=extra["result"])
    return kind, subject, {**data, **extra}


async def ours(pid: int | None, stream: Path) -> bool:
    gates = [g for g in stream.parent.glob(f"{stream.stem}*.pid") if read_pid(g) == pid] if living(pid) else []
    if not gates:
        return False
    code, shown = await spawned("ps", "-ww", "-o", "command=", "-p", str(pid))
    return not code and any(str(g) in shown for g in gates)


def closed(stream: Path, run: str, result: dict[str, Any] | None, *, why: str | None = None) -> Outcome:
    line = json.dumps({"type": "ccu.exit", "code": None, "why": why}) if why else EXIT + "null}"
    with stream.open("a") as out:
        out.write(line + "\n")
    return "run.ended", run, ending(result, None, stream.stat().st_size, why)


@executor("run.check")
async def check(id: str, effect: Effect, state: State) -> Outcome:
    run: Run = state[effect.data["run"]]
    if not run.stream:
        return "run.ended", run.id, {"outcome": "lost", "result": "lost: run has no stream"}
    info = inspect_stream(stream := Path(run.stream))
    return ended_from(run, info, stream) or await host_driver(info[0]).probe(run, stream, info, id, state)
