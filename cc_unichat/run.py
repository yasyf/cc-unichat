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
import tempfile
import time
import tomllib
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import aclosing, contextmanager, suppress
from dataclasses import asdict
from datetime import datetime
from itertools import groupby
from pathlib import Path
from typing import Any, BinaryIO

import httpx

from . import codex, config, context, drive, effects, hosts, reduce, spend
from .changes import CHANGE_ID, REPOS, Approval, Change, identities, repo, spawned
from .effects import HOME, Outcome, executor
from .hosts import BOX, CURSOR, JOB, PROFILES, TERMINAL, CursorCloud, cursor_client, lane_caps, parse_json, seq
from .log import Log
from .model import Ask, Decision, Effect, Event, Lane, Post, Record, Ruling, Run, State, Subject, Task
from .pages import AskSummary, ask_status, ask_summaries, deliverable_items, runs_by, slotless
from .speak import ROLES, flat, prefix, system, told

WARM, ALIVE, STEP, EXIT, PRICES = 240.0, 30.0, 2.0, '{"type":"ccu.exit","code":', PROFILES["prices"]
SENT: dict[str, tuple[str, dict[str, Any]]] = {}
KEYS: dict[str, float] = {}
RENEWING: dict[str, asyncio.Task[None]] = {}
REFRESHING: dict[Path, asyncio.Lock] = {}
RENEW, RENEW_TIMEOUT = PROFILES["hosts"]["renew_before"], 120.0
REMOTE_CONFIG_TTL, REMOTE_CONFIG_TIMEOUT = 300.0, 30.0
ATTACHING: dict[str, asyncio.Task[Outcome]] = {}
CCU, DROP = "git+https://github.com/yasyf/cc-unichat.git", frozenset({"tokens", "dollars", "session", "offset"})
USAGE = {"input": "input_tokens", "output": "output_tokens", "cache_read": "cache_read_input_tokens"}
USAGE |= {"cache_write": "cache_creation_input_tokens"}
LANE_QUIET = frozenset({"pending", "held", "run", "wait", "asks"})
ITEM_QUIET, RUN_QUIET = frozenset({"wait"}), frozenset({"wait", "dollars"})
ROW_FIELDS = tuple("id kind role status outcome title words supersedes head ready queued checks".split())
PLUGIN = Path(__file__).with_name("plugin")
REVIEW_BASE = "refs/worktree/review-base"
VERIFY_RULES = (
    "Verify the artifact and checked-out revision (when provided) strictly against the provided criteria. "
    f"When a checkout is present, inspect the full change with `git diff {REVIEW_BASE}..HEAD` "
    f"and `git log {REVIEW_BASE}..HEAD`, and return only a json:ccu-verdict block."
)
ISOLATED_ENV = frozenset(
    "PATH HOME USER LOGNAME SHELL TERM LANG LC_ALL LC_CTYPE TMPDIR TEMP TMP TZ "
    "XDG_CONFIG_HOME XDG_CACHE_HOME XDG_DATA_HOME XDG_STATE_HOME".split()
)
ISOLATED_BLOCKED = tuple("CCU_ HOOKS_ CAPT_HOOK_ CLAUDECODE CLAUDE_CODE_SESSION SLACK_ AWS_ GH_ GITHUB_".split())
ISOLATED_SUFFIX = ("_KEY", "_TOKEN", "_SECRET", "_PASSWORD")
ISOLATED_DROP_KEYS = frozenset("GIT_ASKPASS SSH_AUTH_SOCK".split())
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
    blk = hosts.blocked_by(state, t) if r is None else {}
    st = ("held" if r.held is not None else "running") if r else ("blocked" if blk else "queued")
    row: dict[str, Any] = {"task": t.id, "role": t.role, "title": t.title or t.brief[:160], "status": st}
    row |= {"blocked_by": blk} if blk else {}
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
    if not seeds:
        return set()
    up: dict[str, set[str]] = {}
    down: dict[str, set[str]] = {}
    for parent, child in edges:
        up.setdefault(child, set()).add(parent)
        down.setdefault(parent, set()).add(child)

    def walk(adj: Mapping[str, set[str]]) -> set[str]:
        found, todo = set(seeds), list(seeds)
        while todo:
            for nxt in adj.get(todo.pop(), ()):
                if nxt not in found:
                    found.add(nxt)
                    todo.append(nxt)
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
    gens = hosts.generations(state)
    told = [
        {"id": t.id, "role": t.role, "title": t.title or t.brief[:160], "outcome": t.outcome}
        | {k: v for k, v in (("advances", t.advances), ("pick", t.pick)) if v}
        | ({"after": list(t.after), "gen": gens[t.id]} if t.after else {})
        | ({"priority": t.priority} if t.priority else {})
        | ({"blocked_by": blk} if t.open and (blk := hosts.blocked_by(state, t)) else {})
        | ({"wakes": spend.clock(state, t.wait.deadline)} if t.open and t.wait.deadline else {})
        for t in tasks
    ]
    told = [t | ({"slots_all_busy": n} if (n := len(slotless(state, s))) else {}) for t, s in zip(told, tasks)]
    slim = [{"id": r.id, "role": r.role, "outcome": r.outcome, "dollars": r.dollars} for r in runs]
    out |= {"open": rows, "tasks": told, "runs": slim} | ({"caps": lane_caps(state, subject)} if is_lane else {})
    tries = [r for r in state.of(Run) if r.about == about and r.finished is not None and isinstance(subject, Task)]
    earlier = [{"run": r.id, "outcome": r.outcome, "result": r.result, "progress": r.progress} for r in tries]
    ev = hosts.dep_evidence(state, subject) if isinstance(subject, Task) else []
    out |= ({"earlier_runs": earlier} if tries else {}) | ({"evidence": ev} if ev else {})
    if isinstance(subject, Task) and subject.needs.get("node") == "work":
        if crit := subject.needs.get("criteria"):
            out["criteria"] = list(crit)
        if chks := [
            {"id": c.needs.get("check_id", c.id), "command": c.needs["command"], "host": c.needs.get("host", BOX)}
            for c in reduce.child_nodes(state, subject)
            if c.needs.get("node") == "check" and "command" in c.needs
        ]:
            out["checks"] = chks
    if isinstance(subject, Task) and (subject.needs.get("failures") or subject.needs.get("history")):
        n = subject.needs
        r = n.get("reworks", 0)
        out["rework"] = {"round": r, "reworks": r, "max_rework": n.get("max_rework", 2)}
        out["rework"] |= {k: list(n.get(k) or ()) for k in ("failures", "history")}
    out |= {"rulings": [asdict(r) for r in applying]}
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
    *,
    isolated: bool = False,
) -> tuple[list[str], bytes]:
    from .cli import usage

    if fork is not None:
        base = command("owner", None, local, model, project_rules, root=root)[0][:-1]
        return [*base, "-c", codex.gate(PROFILES["role"][role]["verbs"]), "--ephemeral", "fork", fork, "-"], b""
    session, profile = PROFILES["session"], PROFILES["role"][role]

    if isolated:
        rules = VERIFY_RULES
    else:
        lead = system(role) if role in ROLES else f"{prefix()}\n\n{told(role)}"
        lead = f"{lead}\n\n{config.text('roles/running.md')}" if role == "owner" else lead
        verbs = profile.get("verbs", ["problem", "tell"])
        lead = f"{lead}\n\n<usage>\n{usage() if role == 'owner' else usage(*verbs)}\n</usage>"
        rules = "\n\n".join([lead, *filter(None, (*(r.rules() for r in REPOS.values()), project_rules))])
    if codex.is_codex(picked := profile["model"]):
        if not isolated and profile.get("plugin"):
            skills = "\n\n".join(p.read_text().strip() for p in sorted((PLUGIN / "skills").glob("*/SKILL.md")))
            rules = f"{rules}\n\n{skills}" if skills else rules
        inst = None if isolated else (codex.instructions_file(p) if (p := profile.get("instructions")) else None)
        mcp = [] if isolated else [f"mcp_servers.{n}={codex.mcp_server(s)}" for n, s in profile.get("mcp", {}).items()]
        cfg = [*profile.get("codex_config", ()), *mcp]
        return codex.argv(
            picked, profile["effort"], rules, resume=resume, instructions=inst, config=cfg, hooks=not isolated
        ), b""
    excluded = [str(Path.home() / ".claude" / "CLAUDE.md"), str(HOME / "checkouts/**")]
    extra = {"claudeMdExcludes": excluded} if local else {}
    tools = [",".join(names) for names in (session["disallowed"], session["denied"]) if names]
    denied = [arg for names in tools for arg in ("--disallowedTools", names)]
    argv = ["claude", "-p", *session["args"], *denied, "--model", profile["model"], "--effort", profile["effort"]]
    argv += ["--strict-mcp-config"] if isolated or profile.get("strict_mcp", True) else []
    if (role != "owner" or root) and (advisor := (model if model and role == "owner" else profile.get("advisor"))):
        argv += ["--advisor", advisor]
    argv += ["--plugin-dir", str(PLUGIN)] if not isolated and profile.get("plugin") else []
    settings = session["settings"] | extra | ({"enabledPlugins": {}} if isolated else {})
    argv += ["--settings", json.dumps(settings), *profile.get("args", ())]
    mcp_cfg = {} if isolated else profile.get("mcp", {})
    argv += ["--mcp-config", json.dumps({"mcpServers": mcp_cfg}), *(("--resume", resume) * bool(resume))]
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


def isolated_env_parts(role: str, *, local: bool) -> tuple[frozenset[str], dict[str, str]]:
    session, profile = PROFILES["session"], PROFILES["role"][role]
    blocked = config.kept() | set(config.settings()["secrets"])
    allow = ISOLATED_ENV - blocked
    extra = (
        {"CODEX_HOME": str(codex.prepare_home(HOME / "codex"))} if local and codex.is_codex(profile["model"]) else {}
    )
    merged = session["env"] | profile.get("env", {}) | extra
    over = {
        k: v
        for k, v in merged.items()
        if k not in (blocked | ISOLATED_DROP_KEYS)
        and not k.startswith(ISOLATED_BLOCKED)
        and not k.endswith(ISOLATED_SUFFIX)
    }
    return allow, over


def isolated_exec(role: str) -> str:
    allow, over = isolated_env_parts(role, local=False)
    extra = " ".join(shlex.quote(f"{k}={v}") for k, v in over.items())
    return (
        "unset IFS; _n=$#; "
        f"for _k in {' '.join(sorted(allow))}; do "
        """eval '[ -n "${'"$_k"'+x}" ] && set -- "$@" "'"$_k"'=$'"$_k"'"'; """
        "done; "
        + (f'set -- "$@" {extra}; ' if extra else "")
        + 'while [ "$_n" -gt 0 ]; do set -- "$@" "$1"; shift; _n=$((_n - 1)); done; '
        'exec env -i "$@"'
    )


async def environment(run: str, role: str, *, isolated: bool = False) -> dict[str, str]:
    if isolated:
        allow, over = isolated_env_parts(role, local=True)
        return {k: v for k, v in os.environ.items() if k in allow} | over
    session, profile = PROFILES["session"], PROFILES["role"][role]
    extra = {"CODEX_HOME": str(codex.prepare_home(HOME / "codex"))} if codex.is_codex(profile["model"]) else {}
    inherited = await inherited_env()
    packs = os.pathsep.join([*session["packs"], *([str(PLUGIN)] if profile.get("plugin") else [])])
    repos = os.pathsep.join(str(r.clone) for r in REPOS.values() if r.clone)
    hooks = {
        "HOOKS_CCU": str(Path(sys.executable).with_name("ccu")),
        "HOOKS_CCU_RUN": run,
        "HOOKS_CCN_REPOS": repos,
        "HOOKS_CCN_LEDGER_NOTE": "off",
        "CAPT_HOOK_PACKS": packs,
    }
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
    if event.kind == "lane.stopped" and isinstance(state.subjects.get(event.subject), Lane):
        return {"stop_lane": reduce.lane_resources(state, event.subject)}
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
        lines = log.read_text().strip().splitlines() if not task.why and log and log.is_file() else ()
        why = {"why": task.why or lines[-1]} if task.why or lines else {}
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

    if isinstance(sub := state.subjects.get(data["about"]), Task) and sub.needs.get("isolated"):
        return json.dumps(drive.verifier_input(state, sub), default=sorted).encode()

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


def box_script(
    command: str, ref: str | None = None, repo: str | None = None, *, sha: str | None = None, review: bool = False
) -> str:
    hosts = PROFILES["hosts"]
    if repo is None and ref is None and sha is None:
        return command
    checkout, baked = hosts.get("box_checkout", ""), hosts.get("box_repo", "")
    if repo is None or (baked and repo.lower() == baked.lower()):
        if not checkout:
            raise RuntimeError("ccu box needs --repo or [hosts] box_checkout")
        at = f"cd {checkout}"
    else:
        tree, url = f"~/box/{shlex.quote(repo.rpartition('/')[2])}", shlex.quote(f"https://github.com/{repo}")
        clean = f"rm -rf {tree} && " if sha is not None else ""
        at = f"{clean}git init -q {tree} && cd {tree} && git remote add origin {url}"
    if sha is not None:
        qsha, flags = shlex.quote(sha), "-q --no-tags --update-shallow"
        clear = 'rm -f "$(git rev-parse --git-path FETCH_HEAD)"'
        probe = (
            f'_p=$(mktemp -d) && {{ git -C "$_p" init -q && '
            f'git -C "$_p" fetch -q --depth 1 --update-shallow "$(git remote get-url origin)" {qsha} && '
            f'[ "$(git -C "$_p" rev-parse --verify -q "FETCH_HEAD^{{commit}}")" = {qsha} ]; '
            '_rc=$?; rm -rf "$_p"; [ "$_rc" -eq 0 ]; }'
        )
        fopts = flags if review else f"{flags} --depth 1"
        direct = (
            f"{{ if git cat-file -e {qsha}^{{commit}} 2>/dev/null; then {probe}; else "
            f"{clear} && git fetch {fopts} origin {qsha} && "
            f'[ "$(git rev-parse --verify -q "FETCH_HEAD^{{commit}}")" = {qsha} ]; fi; }}'
        )
        fb = (
            f"{clear} && git fetch {flags} origin {shlex.quote(ref)} && "
            f'[ "$(git rev-parse --verify -q {qsha}^{{commit}})" = {qsha} ] && '
            f"git merge-base --is-ancestor {qsha}^{{commit}} FETCH_HEAD"
            if ref and not drive.FULL_SHA.fullmatch(ref)
            else ""
        )
        got = f"{{ {{ {direct}; }} || {{ {fb}; }}; }}" if fb else direct
        detach_head = (
            f"git update-ref --no-deref HEAD {qsha} && git reset -q --hard {qsha} && "
            f'[ "$(git rev-parse --verify -q HEAD)" = {qsha} ] && ! git symbolic-ref -q HEAD >/dev/null'
        )
        if review:
            qbase = shlex.quote(REVIEW_BASE)
            head = (
                f'{clear} && if [ "$(git rev-parse --is-shallow-repository)" = true ]; then '
                f"git fetch {flags} --unshallow origin HEAD; else git fetch {flags} origin HEAD; fi && "
                '_tip=$(git rev-parse --verify -q "FETCH_HEAD^{commit}") && [ -n "$_tip" ]'
            )
            base = (
                f'_base=$(git merge-base "$_tip" {qsha}^{{commit}}) && [ -n "$_base" ] && '
                'git rev-parse --verify -q "$_base^{commit}" >/dev/null && '
                f'_rev=$(git rev-list "$_base..{qsha}") && '
                '{ [ "$(git rev-parse --is-shallow-repository)" != true ] || [ -z "$_rev" ] || '
                '{ _sh=$(git rev-parse --git-path shallow) && [ -f "$_sh" ] && '
                '! printf "%s\\n" "$_rev" | grep -Fxf "$_sh" >/dev/null; }; } && '
                f'git update-ref {qbase} "$_base"'
            )
            fetch = f"git update-ref -d {qbase} && {head} && {got} && {base} && {detach_head}"
        else:
            fetch = f"{got} && {detach_head}"
        return f"{{ {at} && {fetch}; }} </dev/null && {{\n{command}\n}}"
    fetch = f"git fetch -q --depth 1 origin {shlex.quote(ref or 'HEAD')} && git checkout -q FETCH_HEAD"
    body = f"{{\n{command}\n}}" if any(c in command for c in ";\n|&") else command
    return f"{at} && {fetch} && {body}"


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


async def refresh_remote_config(argv: Sequence[str] | None = None) -> None:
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
            await asyncio.wait_for(sync_remote_config(root, rel_cfg, clone, ref, now), REMOTE_CONFIG_TIMEOUT)
        except Exception as error:
            if probe.exists():
                os.utime(probe, (t := time.time(), t))
            msg = f"ccu: remote config refresh failed ({spec}@{ref}); keeping existing copy"
            print(f"{msg}: {type(error).__name__}: {error}", file=sys.stderr)


async def output(*argv: str) -> bytes:
    code, said = await spawned(*argv)
    if code:
        raise RuntimeError(f"{' '.join(argv[:2])} exited {code}: {said.strip()}")
    return said.encode()


async def fetched(clone: Path) -> str:
    said = ""
    for _ in range(3):
        try:
            return await context.fetch(clone, "HEAD", track=False)
        except RuntimeError as error:
            said = str(error)
    now, why = time.strftime("%Y-%m-%d %H:%M:%S %Z"), f" ({s})" if (s := " ".join(said.split())) else ""
    print(f"{now} ccu: warning: fetch failed for {clone}{why}; using origin/HEAD", file=sys.stderr, flush=True)
    return "origin/HEAD"


def find_repo(repo_name: str) -> Any:
    return REPOS.get(repo_name) or next((r for k, r in REPOS.items() if k.lower() == repo_name.lower()), None)


async def fetch_sha(clone: Path, name: str, sha: str, ref: str | None = None) -> str:
    async def git(*a: str) -> tuple[int, str]:
        return await spawned("git", "-C", str(clone), *a)

    ok = False
    if ref and not drive.FULL_SHA.fullmatch(ref):
        with suppress(RuntimeError):
            tip = await context.fetch(clone, ref, track=False)
            ok = tip == sha or not (await git("merge-base", "--is-ancestor", f"{sha}^{{commit}}", tip))[0]
    if not ok:
        if (await git("cat-file", "-e", f"{sha}^{{commit}}"))[0]:
            with suppress(RuntimeError):
                ok = await context.fetch(clone, sha, track=False) == sha
        else:
            c_ls, listed = await git("ls-remote", "origin")
            ok = not c_ls and any(line.split()[0] == sha for line in listed.splitlines() if line.strip())
            if not ok and not (u := await git("remote", "get-url", "origin"))[0] and u[1].strip():
                with tempfile.TemporaryDirectory() as probe:
                    await spawned("git", "-C", probe, "init", "-q")
                    ok = not (await spawned("git", "-C", probe, "fetch", "-q", "--depth", "1", u[1].strip(), sha))[0]
    if not ok or await git("rev-parse", "--verify", "-q", f"{sha}^{{commit}}") != (0, f"{sha}\n"):
        raise drive.RevisionError(f"revision {sha} is unavailable in {name}")
    return sha


async def drop_trees(trees: Sequence[Path], clone: Path | None = None) -> None:
    for tree in trees:
        if clone is not None and tree.resolve() == clone.resolve():
            continue
        if clone is not None or tree.exists():
            await spawned("git", "-C", str(clone or tree), "worktree", "remove", "--force", str(tree))
            if tree.exists():
                shutil.rmtree(tree, ignore_errors=True)
        with suppress(OSError):
            tree.parent.rmdir()


async def checkout(id: str, clone: Path, name: str, ref: str | None = None, *, sha: str | None = None) -> Path:
    err_cls = drive.RevisionError if sha is not None else RuntimeError
    target = (
        await fetch_sha(clone, name, sha, ref)
        if sha is not None
        else await context.fetch(clone, ref, track=False)
        if ref
        else await fetched(clone)
    )
    c_exp, exp = await spawned("git", "-C", str(clone), "rev-parse", "--verify", "-q", f"{target}^{{commit}}")
    c_dir, cdir = await spawned("git", "-C", str(clone), "rev-parse", "--absolute-git-dir")
    if c_exp or not (expected := exp.strip()) or c_dir or not cdir.strip():
        raise err_cls(f"revision {target} is unavailable in {name}")
    tree = HOME / "checkouts" / id / name.rpartition("/")[2]
    existed = tree.exists()
    code, said = await spawned("git", "-C", str(clone), "worktree", "remove", "--force", str(tree))
    if existed and code:
        raise err_cls(f"worktree remove failed for {tree}: {said.strip()}")
    head_ok = not (await spawned("git", "-C", str(clone), "rev-parse", "--verify", "-q", "HEAD"))[0]
    try:
        add = ("worktree", "add", "-q", "--detach", "--no-checkout", str(tree), *(() if head_ok else (expected,)))
        await output("git", "-C", str(clone), *add)
        if not (tree / ".git").is_file() or tree.resolve() == clone.resolve():
            raise RuntimeError(f"worktree {tree} is not an isolated checkout of {name}")
        info = (await output("git", "-C", str(tree), "rev-parse", "--show-toplevel", "--absolute-git-dir")).decode()
        parts = info.splitlines()
        if (
            len(parts) != 2
            or Path(parts[0]).resolve() != tree.resolve()
            or Path(parts[1]).resolve() == Path(cdir.strip()).resolve()
        ):
            raise RuntimeError(f"worktree {tree} resolved to unexpected root")
        await output("git", "-C", str(tree), "reset", "-q", "--hard", expected)
        got = await spawned("git", "-C", str(tree), "rev-parse", "--verify", "-q", "HEAD")
        sym = await spawned("git", "-C", str(tree), "symbolic-ref", "-q", "HEAD")
        if got != (0, f"{expected}\n") or sym[0] == 0:
            raise RuntimeError(f"checkout HEAD mismatch for {name}: expected detached {expected}")
    except BaseException as error:
        await drop_trees((tree,), clone)
        if isinstance(error, Exception) and not isinstance(error, err_cls):
            raise err_cls(f"checkout failed for {name}@{expected}: {error}") from error
        raise
    return tree


async def local_checkout(
    id: str, repo_name: str, ref: str | None = None, *, sha: str | None = None, for_what: str
) -> Path:
    if not ((target := find_repo(repo_name)) and target.clone):
        raise (drive.RevisionError if sha else RuntimeError)(
            f"{repo_name} has no local clone configured for {for_what}"
        )
    return await checkout(id, target.clone, target.name, ref, sha=sha)


async def fetch_default(repo_dir: Path) -> str | None:
    g = ("git", "-C", str(repo_dir))
    unsh = ("--unshallow",) if await spawned(*g, "rev-parse", "--is-shallow-repository") == (0, "true\n") else ()
    into = f"refs/ccu/fetch/{uuid.uuid4().hex}"
    try:
        opts = ("-q", "--no-tags", "--no-write-fetch-head", "--refmap=", *unsh, "--update-shallow")
        code, _ = await spawned(*g, "fetch", *opts, "origin", f"+HEAD:{into}")
        c_tip, tip = await spawned(*g, "rev-parse", "--verify", "-q", f"{into}^{{commit}}") if not code else (1, "")
    finally:
        await spawned(*g, "update-ref", "-d", into)
    return tip.strip() if not code and not c_tip and tip.strip() else None


async def review_base(tree: Path, name: str, sha: str, *, tip: str | None = None) -> str:
    async def git(*a: str) -> tuple[int, str]:
        return await spawned("git", "-C", str(tree), *a)

    if not (dtip := tip or await fetch_default(tree)):
        raise drive.RevisionError(f"default branch HEAD is unavailable in {name}")
    c_mb, mb = await git("merge-base", dtip, f"{sha}^{{commit}}")
    base = mb.strip()
    if c_mb or not base or await git("rev-parse", "--verify", "-q", f"{base}^{{commit}}") != (0, f"{base}\n"):
        raise drive.RevisionError(f"verified merge base for {sha} against default branch is unavailable in {name}")
    c_rl, commits = await git("rev-list", f"{base}..{sha}")
    if c_rl:
        raise drive.RevisionError(f"commit history for {base}..{sha} is incomplete in {name}")
    if await git("rev-parse", "--is-shallow-repository") == (0, "true\n"):
        c_sh, sh_path = await git("rev-parse", "--path-format=absolute", "--git-path", "shallow")
        sh_file = Path(sh_path.strip()) if not c_sh and sh_path.strip() else None
        if sh_file is None or not sh_file.is_file():
            raise drive.RevisionError(f"shallow boundary metadata is unavailable in {name}")
        if set(commits.splitlines()) & set(sh_file.read_text().splitlines()):
            raise drive.RevisionError(f"shallow history for {base}..{sha} is incomplete in {name}")
    if (await git("update-ref", REVIEW_BASE, base))[0]:
        raise drive.RevisionError(f"failed to record {REVIEW_BASE} in {name}")
    return base


async def review_checkout(id: str, rev: Mapping[str, str]) -> Path:
    repo_name, sha = rev["repo"], rev["sha"]
    if not ((target := find_repo(repo_name)) and target.clone):
        raise drive.RevisionError(f"{repo_name} has no local clone configured for isolated review")
    if not (dtip := await fetch_default(target.clone)):
        raise drive.RevisionError(f"default branch HEAD is unavailable in {repo_name}")
    tree = await checkout(id, target.clone, target.name, rev.get("branch"), sha=sha)
    try:
        await review_base(tree, repo_name, sha, tip=dtip)
    except BaseException:
        await drop_trees((tree,), target.clone)
        raise
    return tree


async def checkouts(id: str) -> list[Path]:
    made: list[Path] = []
    try:
        for r in REPOS.values():
            if r.clone:
                made.append(await checkout(id, r.clone, r.name))
    except BaseException:
        await drop_trees(made)
        raise
    return made


def pinned_revision(state: State, task: Task) -> tuple[bool, dict[str, str] | None, str | None]:
    if fn := getattr(drive, "work_revision", None):
        return fn(state, task)
    if (node := task.needs.get("node")) not in ("check", "review"):
        return False, None, None
    if err := drive.text(task.needs.get("rev_error")):
        return True, None, err
    raw_sha = drive.text(task.needs.get("ref"))
    rp = drive.text(task.needs.get("repo")) or (task.repo if node == "check" else None)
    br = drive.text(task.needs.get("branch"))
    if raw_sha and drive.FULL_SHA.fullmatch(raw_sha) and rp and hosts.VALID_REPO.fullmatch(rp):
        if br is not None and (not hosts.VALID_REF.fullmatch(br) or ".." in br):
            return True, None, f"invalid pinned branch {br!r} for {task.id}"
        return True, {"repo": rp, "sha": raw_sha.lower()} | ({"branch": br} if br else {}), None
    if node == "review" and any(task.needs.get(k) is not None for k in ("ref", "repo", "branch")):
        return True, None, f"invalid pinned revision for {task.id}"
    return False, None, None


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


async def start_job(
    id: str, data: Mapping[str, Any], state: State, stream: Path, gate: Path, head: dict[str, Any]
) -> Outcome:
    task: Task = state[data["about"]]
    req, rev, err = pinned_revision(state, task)
    if req and (err or rev is None):
        return "run.ended", data["run"], {"outcome": "failed", "result": err or f"missing revision for {task.id}"}
    repo_name, ref, sha = (
        (rev["repo"], rev.get("branch"), rev["sha"]) if rev else (task.repo, task.needs.get("ref"), None)
    )
    kind, cmd = task.needs.get("host", BOX), task.needs["command"]
    step, trees = "ccu-" + id.replace(".", "-"), []
    try:
        if kind == "local":
            if repo_name and not gate.exists():
                trees = [await local_checkout(id, repo_name, ref, sha=sha, for_what="--host local")]
            elif (ref or sha) and not repo_name:
                raise ValueError("--ref with --host local requires --repo")
            head = {"type": "ccu.start", "host": "local"}
            if not gate.exists():
                stream.write_text(json.dumps(head) + "\n")
            env = (await inherited_env()) | {"CCU_RUN": data["run"]}
            pid = detach([sys.executable, "-c", JOB_PY, cmd], stream, b"", gate, env, trees)
            return "run.started", data["run"], {"stream": str(stream), "pid": pid, "host": "local"}
        if not head:
            await refresh_remote_config(claim := remote("pool", "claim", step))
            c = json.loads(await output(*claim))
            head = {"type": "ccu.start", "driver": BOX, "host": c["machine"], "workspace": c["workspace"], "step": step}
        if not gate.exists():
            stream.write_text(json.dumps(head) + "\n")
            await keyed(head["host"], PROFILES["hosts"].get("box_keys"))
        script = box_script(cmd, ref=ref, repo=repo_name, **({"sha": sha} if sha else {}))
        argv = [*remote("step", "--id", head["step"], head["host"]), "--", "python3", "-c", JOB_PY, script]
        pid = detach(argv, stream, b"", gate)
    except Exception as error:
        if "workspace" in head:
            await output(*remote("destroy", head["workspace"]))
        if not gate.exists():
            await drop_trees(trees)
        if isinstance(error, drive.RevisionError):
            return "run.ended", data["run"], {"outcome": "failed", "result": str(error)}
        return "run.ended", data["run"], {"outcome": "unstarted", "result": f"{type(error).__name__}: {error}"}
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])}
    return "run.started", data["run"], {"stream": str(stream), "pid": pid, "host": head["host"]} | extra


@executor("run.start")
async def start(id: str, effect: Effect, state: State) -> Outcome:
    data, stream = effect.data, HOME / "runs" / f"{id}.jsonl"
    gate, head, cur = stream.with_suffix(".pid"), header(stream)[0] if stream.exists() else {}, state[data["run"]]
    if not gate.exists() and not head.get("agent_id") and (not cur.open or reduce.task_stopped(state, cur)):
        extra = reduce.stopped_outcome(state, cur) or {"outcome": "stopped", "result": "stopped before start"}
        return "run.ended", data["run"], extra
    if not gate.exists() and not head.get("agent_id") and spend.stopped(state, cur, time.time()):
        return "run.held", data["run"], dict(data)
    stream.parent.mkdir(parents=True, exist_ok=True)
    if data["role"] == JOB:
        return await start_job(id, data, state, stream, gate, head)
    profile, read = PROFILES["role"][data["role"]], len(state[data["run"]].inbox)
    bound = lane if isinstance(lane := state.subjects.get(data.get("lane") or ""), Lane) else None
    found: tuple[str, dict[str, Any]] | None = None
    trees: list[Path] = []
    try:
        isolated = isinstance(sub := state.subjects.get(data["about"]), Task) and bool(sub.needs.get("isolated"))
        rev_req, rev, rev_err = pinned_revision(state, sub) if isolated else (False, None, None)
        if rev_req and (rev_err or rev is None):
            raise drive.RevisionError(rev_err or f"missing pinned work revision for {sub.id}")
        project_rules = "" if isolated else (await context.rules_for(bound.context) if bound and bound.context else "")
        if profile["host"] == CURSOR:
            if isolated:
                raise drive.RevisionError(f"unsupported Cursor reviewer {data['role']!r}")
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
        sprite, step = profile["host"] == "remote", "ccu-" + id.replace(".", "-")
        owner = data["role"] == "owner" and not isolated
        resuming = not isolated and not sprite and profile.get("resume", True)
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
        had_head = bool(head)
        found = await kept(state, data["about"]) if sprite and not had_head and not isolated else None
        resume = found["session"] if found and not found["step"] else resume
        fork = None if isolated else (live_session(state[data["fork"]]) if data.get("fork") else None)
        argv, lead = command(
            data["role"], resume, not sprite, picked, project_rules, root=root, fork=fork, isolated=isolated
        )
        trees = (
            [await review_checkout(id, rev)]
            if isolated and rev and not sprite and not gate.exists()
            else await checkouts(id)
            if not isolated and not sprite and profile.get("checkout") and not gate.exists()
            else []
        )
        if not sprite:
            head = {"type": "ccu.start", "host": "local"}
            head |= {"model": profile["model"]} if codex.is_codex(profile["model"]) else {}
            head |= {"base": codex.token_usage(HOME / "codex", fork)} if fork else {}
        elif found:
            head = {"type": "ccu.start", "host": found["host"], "workspace": found["workspace"], "kept": True}
            head["step"] = found["step"] or step
        elif not had_head:
            await refresh_remote_config(claim := remote("pool", "claim", step))
            c = json.loads(await output(*claim))
            head = {"type": "ccu.start", "host": c["machine"], "workspace": c["workspace"], "step": step}
        if not gate.exists():
            stream.write_text(json.dumps(head) + "\n")
        if sprite and isolated:
            await keyed(head["host"], PROFILES["hosts"].get("box_keys") if rev else [])
            go = isolated_exec(data["role"])
            if rev:
                go = box_script(go, ref=rev.get("branch"), repo=rev["repo"], sha=rev["sha"], review=True)
            step_cmd = remote("step", "--id", head["step"], "--stdin", head["host"])
            argv = [*step_cmd, "--", "sh", "-c", go, "_", *argv]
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
        roots = {var: repo.split("/")[1] for var, repo in PROFILES["session"]["roots"].items()}
        local = {} if sprite else await environment(data["run"], data["role"], isolated=isolated)
        if not isolated:
            local |= {v: str(t) for v, n in roots.items() for t in trees if t.name == n}
        pid = detach(argv, stream, lead + body, gate, None if sprite else local, trees)
    except Exception as error:
        prior_ws = {
            r.workspace for r in state.of(Run) if r.about == data["about"] and r.id != data["run"] and r.workspace
        }
        if "workspace" in head and head["workspace"] not in prior_ws:
            await output(*remote("destroy", head["workspace"]))
        if not gate.exists():
            await drop_trees(trees)
        if isinstance(error, drive.RevisionError):
            return "run.ended", data["run"], {"outcome": "failed", "result": str(error)}
        outcome = "lost" if found or head.get("workspace") in prior_ws else "unstarted"
        return "run.ended", data["run"], {"outcome": outcome, "result": f"{type(error).__name__}: {error}"}
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])} if sprite else {}
    return "run.started", data["run"], {"stream": str(stream), "pid": pid, "host": head["host"], "read": read} | extra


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


STEP_PROBE_TIMEOUT = 30.0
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


async def box_workspaces() -> list[dict[str, Any]]:
    return json.loads(await output(*remote("status")))["workspaces"] or []


def attach_argv(head: Mapping[str, Any], offset: int) -> list[str]:
    return remote("step", "attach", head["host"], head["step"], "--offset", str(offset))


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
    ended = [r for r in state.of(Run) if r.about == about and r.finished and r.role != "judge" and r.workspace]
    last = max(ended, key=lambda r: r.finished, default=None)
    if not (last and last.outcome == "lost" and last.host and last.stream):
        return None
    with suppress(Exception):
        if not any(w.get("name") == last.workspace for w in await box_workspaces()):
            return None
    if not (step := header(stream := Path(last.stream))[0].get("step")):
        return None
    at = {"host": last.host, "workspace": last.workspace, "step": step, "session": None}
    if (st := await step_state(last.host, step))[0] != "ended" or st[1] == "0":
        return at
    lines = stream.read_bytes().splitlines()
    session = next((s for line in lines if isinstance(s := parse_json(line).get("session_id"), str)), None)
    return at | {"step": None, "session": session}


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
            if not (workspace and any(w.get("name") == workspace for w in await box_workspaces())):
                return ended_from(run, inspect_stream(stream), stream) or closed(
                    stream, run.id, result, why=f"lost: box {box_host} ({workspace or '?'}) is gone"
                )
            gate.unlink(missing_ok=True)
            argv = attach_argv(head, size - skip)
            return "run.alive", run.id, {"pid": detach(argv, stream, b"", gate)} | step

        task = ATTACHING[run.id] = asyncio.create_task(reattach())
        task.add_done_callback(lambda _: ATTACHING.pop(run.id, None))
        return await asyncio.shield(task)

    async def release(self, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any]:
        workspace = head.get("workspace")
        shared = bool(workspace and any(r.workspace == workspace for r in state.live(Run)))
        if workspace and not shared:
            try:
                await output(*remote("destroy", workspace))
            except RuntimeError:
                if any(w["name"] == workspace for w in await box_workspaces()):
                    raise
        return {"host": head.get("host"), "workspace": workspace} | ({"shared": True} if shared else {})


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
        shared = any(r.host == host_name for r in state.live(Run))
        if not shared:
            await cursor_client().archive(aid)
        return {"host": host_name, "workspace": aid} | ({"shared": True} if shared else {})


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
    stream, head = (p := Path(effect.data["stream"])), header(p)[0]
    return "host.released", effect.data["release"], await host_driver(head).release(stream, head, state)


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
async def stop(id: str, effect: Effect, state: State) -> Outcome:
    run = state[effect.data["run"]]
    extra = reduce.stopped_outcome(state, run) or {"result": "stopped: no heartbeat through its checks"}
    if not run.stream:
        return "run.ended", run.id, {"outcome": "lost", **extra}
    stream, (head, _, found, *_) = (p := Path(run.stream)), inspect_stream(p)
    paid = await host_driver(head).stop(run, stream, head, state) or found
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
