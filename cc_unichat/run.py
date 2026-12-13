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
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import aclosing, contextmanager, suppress
from dataclasses import asdict
from datetime import datetime
from itertools import groupby
from pathlib import Path
from typing import Any, BinaryIO

import httpx

from . import codex, config, context, effects, hosts, reduce, spend
from .changes import CHANGE_ID, NO_CLONE, PRE_PUSH, REPOS, Approval, Change, identities, push_guard, repo, spawned
from .effects import HOME, Outcome, executor
from .hosts import BOX, CURSOR, JOB, PROFILES, TERMINAL, CursorCloud, cursor_client, lane_caps, parse_json, seq
from .log import Log
from .model import Ask, Decision, Effect, Event, Lane, Post, Record, Ruling, Run, State, Subject, Task
from .pages import AskSummary, ask_activity, ask_status, ask_summaries, deliverable_items, runs_by, slotless
from .speak import ROLES, flat, prefix, system, told, worker_rules

WARM, ALIVE, STEP, EXIT, PRICES = 240.0, 30.0, 2.0, '{"type":"ccu.exit","code":', PROFILES["prices"]
SENT: dict[str, tuple[str, dict[str, Any]]] = {}
KEYS, MISSED, MISSING = dict[str, float](), dict[str, int](), dict[str, dict[str, str]]()
RENEWING: dict[str, asyncio.Task[None]] = {}
REFRESHING: dict[Path, asyncio.Lock] = {}
RENEW, RENEW_TIMEOUT, MISSING_RETRY, MISSING_TRIES = PROFILES["hosts"]["renew_before"], 120.0, 300.0, 3
REMOTE_CONFIG_TTL, REMOTE_CONFIG_TIMEOUT = 300.0, 30.0
ATTACHING: dict[str, asyncio.Task[Outcome]] = {}
CCU, DROP = "git+https://github.com/yasyf/cc-unichat.git", frozenset({"tokens", "dollars", "session", "offset"})
USAGE = {"input": "input_tokens", "output": "output_tokens", "cache_read": "cache_read_input_tokens"}
USAGE |= {"cache_write": "cache_creation_input_tokens"}
LANE_QUIET = frozenset({"pending", "held", "run", "wait", "asks"})
TASK_QUIET = frozenset({"criteria", "spec", "pending"})
ITEM_QUIET, RUN_QUIET = frozenset({"wait"}), frozenset({"wait", "dollars"})
ROW_FIELDS = tuple("id kind role status outcome title words supersedes head ready queued checks".split())
PLUGIN = Path(__file__).with_name("plugin")
MAC_GIT, GUARD_TIMEOUT = "/usr/bin/git", 10.0
GUARD_HINT = "install or select Git 2.54+ (on macOS, check PATH, /usr/bin/git, and xcode-select)"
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
    skip = ("brief", "ledger", "briefed") if isinstance(s, Lane) else ("kinds",) if isinstance(s, Ask) else ()
    row = {k: v for k, v in asdict(s).items() if k not in skip}
    if isinstance(s, Task) and s.needs.get("node"):
        row["needs"] = {k: v for k, v in row["needs"].items() if k not in TASK_QUIET}
    return row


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
    gens = hosts.generations(state)
    told = [
        {"id": t.id, "role": t.role, "title": t.title or t.brief[:160], "outcome": t.outcome}
        | {k: v for k, v in (("advances", t.advances), ("pick", t.pick)) if v}
        | ({"after": list(t.after), "gen": gens[t.id]} if t.after else {})
        | ({"priority": t.priority} if t.priority else {})
        | ({"blocked_by": blk} if t.open and (blk := hosts.blocked_by(state, t)) else {})
        | ({"wakes": spend.clock(state, t.wait.deadline)} if t.open and t.wait.deadline else {})
        | ({"slots_all_busy": n} if (n := len(slotless(state, t))) else {})
        for t in tasks
    ]
    slim = [{"id": r.id, "role": r.role, "outcome": r.outcome, "dollars": r.dollars} for r in runs]
    out |= {"open": rows, "tasks": told, "runs": slim} | ({"caps": lane_caps(state, subject)} if is_lane else {})
    is_task = isinstance(subject, Task)
    tries = (
        [r for r in state.of(Run) if r.about == about and r.finished is not None]
        if is_task and subject.needs.get("node") != "review"
        else []
    )
    earlier = [{"run": r.id, "outcome": r.outcome, "result": r.result, "progress": r.progress} for r in tries]
    ev = hosts.dep_evidence(state, subject) if is_task else []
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
        inst = codex.instructions_file(p) if (p := profile.get("instructions")) else None
        mcp = [f"mcp_servers.{n}={codex.mcp_server(s)}" for n, s in profile.get("mcp", {}).items()]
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
    argv += ["--plugin-dir", str(PLUGIN)] if profile.get("plugin") and role != "owner" else []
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


async def verify_push_guard(env: Mapping[str, str], home: Path) -> None:
    script = home.resolve() / "pre-push"
    if not (script.is_file() and os.access(script, os.R_OK | os.X_OK) and script.read_bytes() == PRE_PUSH.encode()):
        raise RuntimeError("push guard inactive: pre-push hook script is missing or not executable")
    if not (path_git := shutil.which("git", path=env.get("PATH", os.defpath))):
        raise RuntimeError(f"push guard failed: no git found on launch PATH; {GUARD_HINT}")
    mac = sys.platform == "darwin" and bool(MAC_GIT) and Path(MAC_GIT).exists()
    gits = [path_git, *([MAC_GIT] if mac and os.path.realpath(path_git) != os.path.realpath(MAC_GIT) else ())]
    clean = {k: v for k, v in env.items() if k not in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR")}
    checks = (("hook", "list", "--show-scope", "pre-push"), ("config", "--get", "hook.ccu-history.command"))
    with tempfile.TemporaryDirectory(prefix="ccu-git-guard-") as tmp:
        (probe := Path(tmp)).joinpath("HEAD").write_text("ref: refs/heads/main\n")
        for sub in ("objects", "refs"):
            (probe / sub).mkdir()
        for git_bin in gits:
            try:
                (code, out), (cc, cmd) = [
                    await asyncio.wait_for(spawned(git_bin, "--git-dir", str(probe), *a, env=clean), GUARD_TIMEOUT)
                    for a in checks
                ]
            except (OSError, TimeoutError, UnicodeError) as error:
                raise RuntimeError(f"push guard failed for {git_bin} ({type(error).__name__}); {GUARD_HINT}") from None
            if code != 0 or "command\tccu-history" not in out.splitlines():
                why = f"exit {code}" if code else "disabled" if "disabled\tccu-history" in out else "inactive"
                raise RuntimeError(f"push guard failed for {git_bin} ({why}); {GUARD_HINT}")
            if cc != 0 or cmd.rstrip("\r\n") != shlex.quote(str(script)):
                raise RuntimeError(f"push guard failed for {git_bin} (hook.ccu-history.command mismatch); {GUARD_HINT}")


async def inherited_env(extra: Mapping[str, str] | None = None, *, verify: bool = False) -> dict[str, str]:
    await remember_secrets()
    blocked, prefixes = config.kept(), ("CLAUDE_CODE_SESSION", "CLAUDECODE")
    env = {k: v for k, v in os.environ.items() if k not in blocked and not k.startswith(prefixes)} | dict(extra or ())
    env |= {"GIT_CONFIG_PARAMETERS": push_guard(HOME, env.get("GIT_CONFIG_PARAMETERS", ""))}
    if verify:
        await verify_push_guard(env, HOME)
    return env


async def environment(run: str, role: str, *, verify: bool = False) -> dict[str, str]:
    session, profile = PROFILES["session"], PROFILES["role"][role]
    extra = {"CODEX_HOME": str(codex.prepare_home(HOME / "codex"))} if codex.is_codex(profile["model"]) else {}
    packs = os.pathsep.join([*session["packs"], *([str(PLUGIN)] if profile.get("plugin") else [])])
    repos = os.pathsep.join(str(r.clone) for r in REPOS.values() if r.clone)
    hooks = {
        "CCU_RUN": run,
        "HOOKS_CCU": str(Path(sys.executable).with_name("ccu")),
        "HOOKS_CCU_RUN": run,
        "HOOKS_CCN_REPOS": repos,
        "HOOKS_CCN_LEDGER_NOTE": "off",
        "CAPT_HOOK_PACKS": packs,
    }
    return await inherited_env(session["env"] | profile.get("env", {}) | hooks | extra, verify=verify)


def returned(state: State, event: Event, log: Log | None = None) -> dict[str, Any]:
    pid = f"post-{event.seq}" if event.kind == "say" else reduce.post_id(event)
    if isinstance(p := state.subjects.get(pid or ""), Post):
        if p.returned and not p.ref:
            return {"returned": list(p.returned), "doc": p.doc}
        card = p.ref and isinstance(a := state.subjects.get(p.about), Decision) and a.open and reduce.is_card(p, a)
        if not (p.open or p.folded or p.gone) and card and event.kind in ("deadline.fired", "effect.failed"):
            if not (log and log.page("kind='post.published' and subject=?", event.seq, state.seq + 1, 1, (p.id,))):
                why = f" after {p.tries} tries" if event.kind == "deadline.fired" else f": {event.data['error']}"
                return {"returned": [f"it could not be updated{why}"], "doc": p.doc}
    if event.kind == "effect.failed":
        op = state.subjects.get(f"ctx-op-{event.subject.partition('.')[0]}")
        if isinstance(op, context.Pending):
            return {"context": asdict(op)}
    if event.kind == "run.alive" and isinstance(r := state.subjects.get(event.subject), Run) and r.warned:
        hours = round((event.at - r.started) / 3600, 1) if r.started is not None else 0.0
        return {"long_running": {"task": r.about, "hours": hours, "host": r.host}}
    if event.kind == "deadline.fired" and isinstance(task := state.subjects.get(event.subject), Task):
        return {"task": task.id, "brief": task.brief}
    if event.kind == "deadline.fired" and event.subject.startswith("idle-"):
        if isinstance(ask := state.subjects.get(event.subject.removeprefix("idle-")), Ask) and ask.open:
            why = ask_activity(state, ask)[1] or ["no active, queued, or waited work"]
            return {"stranded": {"ask": ask.id, "deliverable": context.deliverable_of(ask), "reasons": why}}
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
        wid = task.needs.get("work") if task.needs.get("node") in ("check", "review") else None
        work = w if isinstance(w := state.subjects.get(wid or ""), Task) else None
        kids = tuple(work.needs.get("children") or ()) if work else ()
        glast = hosts.latest_run(state, task.id) if kids and kids[-1] == task.id and task.outcome == "ok" else None
        wrun = hosts.latest_run(state, work.id) if work and glast and glast.id == r.id else None
        art = (
            {"work": {"task": work.id, "run": wrun.id, "result": wrun.result}}
            if wrun and wrun.result is not None
            else {}
        )
        if task.needs.get("node") == "check" and task.outcome == "unstarted" and work is not None:
            art["check_unstarted"] = {
                "work": work.id,
                "item": task.needs.get("item"),
                "check": task.needs.get("check_id", task.id),
                "host": task.needs.get("host", BOX),
                "reworks": int(work.needs.get("reworks", 0)),
                "action": "check never started (no rework spent, criterion ungraded); fix host or ccu drive revise",
            }
        return {"task": task.id, "outcome": task.outcome} | ({"changes": changes} if changes else {}) | why | art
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
    clean = [{k: v for k, v in e.data.items() if k not in DROP} if e.kind == "run.ended" else e.data for e in evs]
    events = [asdict(e) | {"data": d} | returned(state, e, log) for e, d in zip(evs, clean)]
    log.db.close()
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
    "import json, os, re, shutil, signal, subprocess, sys, tempfile\n"
    "res_path = tmp_dir = p = None\n"
    "signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))\n"
    "emit = lambda rec: print(json.dumps(rec), flush=True)\n"
    "git = lambda d, *a: subprocess.run(['git', '-C', d, *a], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,"
    " text=True, errors='replace')\n"
    "def cleanup():\n"
    "    global res_path, tmp_dir\n"
    "    if p is not None and p.poll() is None:\n"
    "        p.terminate()\n"
    "        try: p.wait(timeout=2)\n"
    "        except subprocess.TimeoutExpired: p.kill(); p.wait()\n"
    "    if res_path:\n"
    "        try: os.unlink(res_path)\n"
    "        except FileNotFoundError: pass\n"
    "        res_path = None\n"
    "    if tmp_dir: shutil.rmtree(tmp_dir, ignore_errors=True); tmp_dir = None\n"
    "def fail_co(m):\n"
    "    cleanup()\n"
    "    emit({'type': 'result', 'subtype': 'error', 'is_error': True, 'unstarted': True,"
    " 'result': f'checkout failed: {m}', 'exit': 1})\n"
    "    sys.exit(1)\n"
    "try:\n"
    "    env, cwd, stdin = os.environ.copy(), None, None\n"
    "    if len(sys.argv) > 2 and sys.argv[2] == 'check':\n"
    "        cfg = json.loads(sys.stdin.read() or '{}')\n"
    "        with tempfile.NamedTemporaryFile('w', encoding='utf-8', newline='', prefix='ccu-result-',"
    " suffix='.txt', delete=False) as f:\n"
    "            f.write(cfg.get('result') or '')\n"
    "            res_path = f.name\n"
    "        env['CCU_RESULT'], stdin = res_path, subprocess.DEVNULL\n"
    "        repo, ref = cfg.get('repo'), cfg.get('ref')\n"
    "        if repo or ref:\n"
    "            bc, br = cfg.get('box_checkout') or '', cfg.get('box_repo') or ''\n"
    "            if repo is None or (br and repo.lower() == br.lower()):\n"
    "                if not bc: fail_co('ccu box needs --repo or [hosts] box_checkout')\n"
    "                cwd = os.path.expanduser(bc)\n"
    "                if not os.path.isdir(cwd): fail_co(f'missing checkout {cwd}')\n"
    "            else:\n"
    "                tmp_dir = cwd = tempfile.mkdtemp(prefix='ccu-box-')\n"
    "                for a in (('init', '-q'), ('remote', 'add', 'origin', cfg['url'])):\n"
    "                    r = git(cwd, *a)\n"
    "                    if r.returncode: fail_co(r.stdout.strip() or f'git {a[0]} exited {r.returncode}')\n"
    "            want = ref or 'HEAD'\n"
    "            is_sha = bool(cfg.get('exact_sha') or re.fullmatch(r'[0-9a-fA-F]{7,40}', want))\n"
    "            had = is_sha and git(cwd, 'cat-file', '-e', f'{want}^{{commit}}').returncode == 0\n"
    "            r = None if had else git(cwd, 'fetch', '-q', '--no-tags', '--depth', '1', 'origin', want)\n"
    "            if r is not None and r.returncode == 0:\n"
    "                target = 'FETCH_HEAD'\n"
    "            elif is_sha:\n"
    "                r = git(cwd, 'fetch', '-q', '--no-tags', 'origin', '+refs/heads/*:refs/remotes/origin/*')\n"
    "                if r.returncode: fail_co(r.stdout.strip() or f'git fetch exited {r.returncode}')\n"
    "                rv = git(cwd, 'rev-parse', '--verify', f'{want}^{{commit}}')\n"
    "                sha = rv.stdout.strip()\n"
    "                on_orig = git(cwd, 'for-each-ref', '--contains', sha, 'refs/remotes/origin').stdout.strip()\n"
    "                if rv.returncode or not sha.lower().startswith(want.lower()) or not on_orig:\n"
    "                    fail_co(sha or f'commit {want} not found in {repo or cwd}')\n"
    "                target = sha\n"
    "            else:\n"
    "                fail_co(r.stdout.strip() or f'git fetch {want} exited {r.returncode}')\n"
    "            co = git(cwd, 'checkout', '-q', '--force', '--detach', target)\n"
    "            if co.returncode: fail_co(co.stdout.strip() or f'git checkout exited {co.returncode}')\n"
    "            if is_sha:\n"
    "                hd = git(cwd, 'rev-parse', 'HEAD')\n"
    "                if hd.returncode or not hd.stdout.strip().lower().startswith(want.lower()):\n"
    "                    fail_co(f'HEAD {hd.stdout.strip()} != {want}')\n"
    "    p = subprocess.Popen(['bash', '-lc', sys.argv[1]], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,"
    " stdin=stdin, env=env, cwd=cwd, text=True, errors='replace')\n"
    "    out = ''\n"
    "    for line in p.stdout or ():\n"
    "        out = (out + line)[-32000:]\n"
    "        emit({'type': 'job.out', 'text': line.rstrip('\\r\\n')})\n"
    "    code = p.wait()\n"
    "    cleanup()\n"
    "    emit({'type': 'result', 'subtype': 'success' if code == 0 else 'error', 'is_error': code != 0,"
    " 'result': out or f'exit {code}', 'exit': code})\n"
    "    sys.exit(code)\n"
    "finally:\n"
    "    signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
    "    cleanup()\n"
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


def push_keys(machine: str, only: list[str] | None) -> list[str]:
    return remote("keys", "push", *(["--only", ",".join(only)] if only else []), machine)


async def keyed(machine: str, only: list[str] | None = None) -> None:
    if only != []:
        said = await output(*push_keys(machine, only))
        try:
            pushed(machine, said)
        except Exception:
            KEYS.pop(machine, None)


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


async def fetched(tree: Path) -> str:
    said = ""
    for _ in range(3):
        code, said = await spawned("git", "-C", str(tree), "fetch", "-q", "--no-tags", "--refmap=", "origin", "HEAD")
        if not code:
            return "FETCH_HEAD"
    now, why = time.strftime("%Y-%m-%d %H:%M:%S %Z"), f" ({s})" if (s := " ".join(said.split())) else ""
    print(f"{now} ccu: warning: fetch failed for {tree}{why}; using origin/HEAD", file=sys.stderr, flush=True)
    return "origin/HEAD"


async def checkout(id: str, clone: Path, name: str, ref: str | None = None, *, strict: bool = False) -> Path:
    tree = HOME / "checkouts" / id / name.rpartition("/")[2]
    if tree.exists():
        await output("git", "-C", str(clone), "worktree", "remove", "--force", str(tree))
    await output("git", "-C", str(clone), "worktree", "add", "-q", "--detach", "--no-checkout", str(tree))
    if ref:
        is_sha = bool(hosts.HEX_SHA.fullmatch(ref))
        had = is_sha and (await spawned("git", "-C", str(tree), "cat-file", "-e", f"{ref}^{{commit}}"))[0] == 0
        code, said = (
            (1, "")
            if had
            else await spawned("git", "-C", str(tree), "fetch", "-q", "--no-tags", "--refmap=", "origin", ref)
        )
        if not code:
            target = "FETCH_HEAD"
        elif is_sha:
            await output(
                "git", "-C", str(tree), "fetch", "-q", "--no-tags", "origin", "+refs/heads/*:refs/remotes/origin/*"
            )
            sha = (await output("git", "-C", str(tree), "rev-parse", "--verify", f"{ref}^{{commit}}")).decode().strip()
            on_origin = (
                (await output("git", "-C", str(tree), "for-each-ref", "--contains", sha, "refs/remotes/origin"))
                .decode()
                .strip()
            )
            if not sha.lower().startswith(ref.lower()) or not on_origin:
                raise RuntimeError(f"commit {ref} not found on origin for {name}")
            target = sha
        else:
            raise RuntimeError(f"git fetch exited {code}: {said.strip()}")
    elif strict:
        await output("git", "-C", str(tree), "fetch", "-q", "--no-tags", "--refmap=", "origin", "HEAD")
        target = "FETCH_HEAD"
    else:
        target = await fetched(tree)
    await output("git", "-C", str(tree), "reset", "-q", "--hard", target)
    if ref and hosts.HEX_SHA.fullmatch(ref):
        actual = (await output("git", "-C", str(tree), "rev-parse", "HEAD")).decode().strip()
        if not actual.lower().startswith(ref.lower()):
            raise RuntimeError(f"checked out {actual}, expected {ref}")
    return tree


async def cleanup_checkouts(id: str, gate: Path | None = None) -> None:
    if (gate is None or not gate.exists()) and (made := HOME / "checkouts" / id).exists():
        shutil.rmtree(made, ignore_errors=True)
        for target in (r for r in REPOS.values() if r.clone):
            with suppress(Exception):
                await output("git", "-C", str(target.clone), "worktree", "prune")


async def checkouts(id: str, repo_name: str | None = None, ref: str | None = None) -> list[Path]:
    ordered = sorted((r for r in REPOS.values() if r.clone), key=lambda r: r.name != repo_name)
    return [await checkout(id, r.clone, r.name, ref if r.name == repo_name else None) for r in ordered]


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
    tidy = "cd /; " if trees else ""
    for t in trees:
        q = shlex.quote(str(t))
        tidy += (
            f"g=$(git -C {q} rev-parse --git-common-dir 2>/dev/null); "
            f"git -C {q} worktree remove --force {q} || "
            f'{{ chmod -R u+w {q} 2>/dev/null; rm -rf {q}; [ -n "$g" ] && git --git-dir="$g" worktree prune; }}; '
        )
    if trees:
        p = shlex.quote(str(trees[0].parent))
        tidy += f"rmdir {p} 2>/dev/null || rm -rf {p}; "
    script = (
        f"{claim}; tidy() {{ :; {tidy}}}; "
        f"trap 'trap \"\" TERM; tidy; exit 143' TERM; "
        f"\"$@\"; rc=$?; trap '' TERM; tidy; echo '{EXIT}'$rc'}}'"
    )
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
    kind, ref, cmd = task.needs.get("host", BOX), task.needs.get("ref"), task.needs["command"]
    is_check = task.needs.get("node") == "check"
    work = w if is_check and isinstance(w := state.subjects.get(task.needs.get("work") or ""), Task) else None
    res = hosts.work_result(state, work) if work is not None else None
    wrun = hosts.latest_run(state, work.id) if work is not None else None
    target_repo = task.repo or (work.repo if work is not None else None)
    sha = hosts.worker_sha(res, state, wrun, target_repo) if is_check and target_repo else None
    target_ref = (sha or ref) if target_repo else ref
    step = "ccu-" + id.replace(".", "-")
    try:
        if kind == "local":
            trees: list[Path] = []
            env = await inherited_env({"CCU_RUN": data["run"]}, verify=not gate.exists())
            if target_repo and not gate.exists():
                if not (clone := repo(target_repo).clone):
                    raise RuntimeError(NO_CLONE.format(target_repo))
                trees = [await checkout(id, clone, target_repo, target_ref, strict=is_check)]
            if not gate.exists():
                stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
            job_argv = [sys.executable, "-c", JOB_PY, cmd, *(["check"] if is_check else [])]
            stdin = json.dumps({"result": res or ""}).encode() if is_check else b""
            pid = detach(job_argv, stream, stdin, gate, env, trees)
            return "run.started", data["run"], {"stream": str(stream), "pid": pid, "host": "local"}
        if is_check and target_repo is None and target_ref is not None and not PROFILES["hosts"].get("box_checkout"):
            raise RuntimeError("ccu box needs --repo or [hosts] box_checkout")
        if not head:
            await refresh_remote_config(claim := remote("pool", "claim", step))
            c = json.loads(await output(*claim))
            head = {"type": "ccu.start", "driver": BOX, "host": c["machine"], "workspace": c["workspace"], "step": step}
        if not gate.exists():
            stream.write_text(json.dumps(head) + "\n")
            await keyed(head["host"], scope(head))
        if is_check:
            hcfg, cfg = PROFILES["hosts"], {"result": res or ""}
            if target_repo or target_ref:
                cfg |= {
                    "repo": target_repo,
                    "ref": target_ref,
                    "exact_sha": bool(sha),
                    "box_checkout": hcfg.get("box_checkout", ""),
                    "box_repo": hcfg.get("box_repo", ""),
                    "url": f"https://github.com/{target_repo}" if target_repo else "",
                }
            step_cmd = remote("step", "--id", head["step"], "--stdin", head["host"])
            pid = detach(
                [*step_cmd, "--", "python3", "-c", JOB_PY, cmd, "check"], stream, json.dumps(cfg).encode(), gate
            )
        else:
            script = box_script(cmd, ref=ref, repo=task.repo)
            argv = [*remote("step", "--id", head["step"], head["host"]), "--", "python3", "-c", JOB_PY, script]
            pid = detach(argv, stream, b"", gate)
    except Exception as error:
        if "workspace" in head:
            await output(*remote("destroy", head["workspace"]))
        await cleanup_checkouts(id, gate)
        return "run.ended", data["run"], {"outcome": "unstarted", "result": f"{type(error).__name__}: {error}"}
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])}
    extra |= {"keys_missing": gone} if (gone := MISSING.get(head["host"])) else {}
    return "run.started", data["run"], {"stream": str(stream), "pid": pid, "host": head["host"]} | extra


@executor("run.start")
async def start(id: str, effect: Effect, state: State) -> Outcome:
    data, stream = effect.data, HOME / "runs" / f"{id}.jsonl"
    gate, head, cur = stream.with_suffix(".pid"), header(stream)[0], state[data["run"]]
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
    try:
        sub = state.subjects.get(data["about"])
        fresh = isinstance(sub, Task) and sub.needs.get("node") == "review"
        resuming = not fresh and profile.get("resume", True)
        project_rules = await context.rules_for(bound.context) if bound and bound.context else ""
        if profile["host"] == CURSOR:
            if not head.get("agent_id"):
                await remember_secrets()
                task, client = state[data["about"]], cursor_client()
                aid = None if fresh else (data.get("agent_id") or task.needs.get("agent_id"))
                aid = aid or (warm(state, task.id, time.time(), cursor=True) if resuming else None)
                text, env = prompt(state, data).decode(), None
                if aid:
                    note = "\n\n".join(filter(None, (worker_rules(data["role"]), text)))
                    res = await client.followup(aid, note, steer=bool(data.get("steer") or task.needs.get("steer")))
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
        local = {} if sprite else await environment(data["run"], data["role"], verify=not gate.exists())
        owner = data["role"] == "owner"
        since = bound.curated if owner and bound else 0.0
        prior = warm_run(state, data["about"], time.time(), since=since) if resuming and not sprite else None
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
        found = await kept(state, data["about"]) if sprite and not had_head and not fresh else None
        resume = found["session"] if found and not found["step"] else resume
        fork = live_session(state[data["fork"]]) if data.get("fork") else None
        argv, lead = command(data["role"], resume, not sprite, picked, project_rules, root=root, fork=fork)
        want_trees = not sprite and profile.get("checkout") and not gate.exists()
        repo_name, ref = (sub.repo, sub.needs.get("ref")) if isinstance(sub, Task) else (None, None)
        trees = await checkouts(id, repo_name, ref) if want_trees else []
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
        if sprite:
            await keyed(head["host"])
            if not gate.exists() and not head.get("kept"):
                spec = tomllib.loads((HOME / "config.toml").read_text())["remote"].get("ccu", CCU)
                await output(*remote("step", head["host"]), "--", "uv", "tool", "install", "-q", "-p", "3.13", spec)
                await output(*remote("step", head["host"]), "--", "sh", "-c", identities()[0])
            extra = {"CCU_RUN": data["run"]} | ({"CCU_URL": effects.URL} if effects.URL else {}) | identities()[1]
            env = ["env", *(f"{k}={v}" for k, v in (PROFILES["session"]["env"] | extra).items())]
            argv = [*remote("step", "--id", head["step"], "--stdin", head["host"]), "--", *env, *argv]
        roots = {var: repo.split("/")[1] for var, repo in PROFILES["session"]["roots"].items()}
        local |= {v: str(t) for v, n in roots.items() for t in trees if t.name == n}
        pid = detach(argv, stream, lead + body, gate, None if sprite else local, trees)
    except Exception as error:
        prior_ws = {
            r.workspace for r in state.of(Run) if r.about == data["about"] and r.id != data["run"] and r.workspace
        }
        if "workspace" in head and head["workspace"] not in prior_ws:
            await output(*remote("destroy", head["workspace"]))
        await cleanup_checkouts(id, gate)
        outcome = "lost" if found or head.get("workspace") in prior_ws else "unstarted"
        return "run.ended", data["run"], {"outcome": outcome, "result": f"{type(error).__name__}: {error}"}
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])} if sprite else {}
    extra |= {"keys_missing": gone} if (gone := MISSING.get(head["host"])) else {}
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
    if result.get("unstarted"):
        return {"outcome": "unstarted", "offset": offset, "result": result.get("result") or "unstarted"}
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


STOP_WAIT = 5.0


@contextmanager
def proc_exit(pid: int) -> Iterator[asyncio.Event]:
    loop, done, q = asyncio.get_running_loop(), asyncio.Event(), None
    if hasattr(select, "kqueue"):
        q = select.kqueue()
        try:
            ev = select.kevent(pid, select.KQ_FILTER_PROC, select.KQ_EV_ADD | select.KQ_EV_ONESHOT, select.KQ_NOTE_EXIT)
            q.control([ev], 0)
        except ProcessLookupError:
            q.close()
            done.set()
            yield done
            return
        fd = q.fileno()
        loop.add_reader(fd, lambda: q.control(None, 1, 0) and (loop.remove_reader(fd), done.set()))
    else:
        try:
            fd = os.pidfd_open(pid)
        except ProcessLookupError:
            done.set()
            yield done
            return
        loop.add_reader(fd, lambda: (loop.remove_reader(fd), done.set()))
    try:
        yield done
    finally:
        loop.remove_reader(fd)
        q.close() if q is not None else os.close(fd)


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
        pid = run.pid or read_pid(stream.with_suffix(".pid"))
        if pid is not None and await ours(pid, stream):
            with proc_exit(pid) as gone:
                with suppress(ProcessLookupError):
                    os.killpg(pid, signal.SIGTERM)
                try:
                    await asyncio.wait_for(gone.wait(), STOP_WAIT)
                except TimeoutError:
                    with suppress(ProcessLookupError):
                        os.killpg(pid, signal.SIGKILL)
                    with suppress(TimeoutError):
                        await asyncio.wait_for(gone.wait(), 2.0)
            await cleanup_checkouts(stream.stem)

    async def release(self, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any]:
        return {"host": head.get("host"), "workspace": head.get("workspace")}


def pushed(host: str, said: bytes) -> None:
    reply, soon = json.loads(said or b"{}") or {}, time.time() + RENEW
    expiry = datetime.fromisoformat(at).timestamp() if (at := reply.get("expires")) else math.inf
    missing = MISSING[host] = {str(k): str(v)[:300] for k, v in (reply.get("missing") or {}).items()}
    tries = MISSED[host] = MISSED.get(host, 0) + 1 if missing else 0
    retry = soon + MISSING_RETRY if missing and tries <= MISSING_TRIES else math.inf
    if missing:
        again = "again in 5 minutes" if retry < math.inf else f"no more after {tries} pushes, only at its next renewal"
        print(f"ccu: warning: {host} lacks keys, pushing {again}: {'; '.join(missing.values())}", file=sys.stderr)
    KEYS[host] = max(min(expiry, retry), soon + 60)


async def renewing(host: str, only: list[str] | None) -> None:
    try:
        pushed(host, await asyncio.wait_for(output(*push_keys(host, only)), RENEW_TIMEOUT))
    except Exception:
        KEYS[host] = time.time() + RENEW + 60


def scope(head: Mapping[str, Any]) -> list[str] | None:
    return PROFILES["hosts"].get("box_keys") if head.get("driver") == BOX else None


def renew(host: str | None, only: list[str] | None = None) -> asyncio.Task[None] | None:
    if not host or only == [] or host in RENEWING or KEYS.get(host, 0.0) - time.time() > RENEW:
        return None
    KEYS[host] = time.time() + RENEW + 60
    task = RENEWING[host] = asyncio.create_task(renewing(host, only))
    task.add_done_callback(lambda t: RENEWING.pop(host, None) if RENEWING.get(host) is t else None)
    return task


class BoxHost(Host):
    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        renew(info[0].get("host") or run.host, scope(info[0]))
        return await super().probe(run, stream, info, id, state)

    async def follow(self, run: Run, stream: Path, info: Spool, offset: int, state: State) -> Outcome:
        renew(info[0].get("host") or run.host, scope(info[0]))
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


BG_SUBTYPES = frozenset(("task_notification", "task_completed", "background_task_notification"))
BG_TAGS, VERDICT_MARK = ("<task-notification>", "<system_notification>"), "```json:ccu-verdict"


class ResultTracker:
    def __init__(self) -> None:
        self.raw: dict[str, Any] | None = None
        self.auth = self.pending = self.pending_id = self.saved = None
        self.notice = False

    def feed(self, event: Mapping[str, Any]) -> None:
        if event.get("parent_tool_use_id"):
            return
        et = event.get("type")
        if et == "system" and event.get("subtype") in BG_SUBTYPES:
            if not self.notice:
                self.saved, self.notice = self.pending or self.auth, True
        elif et == "user":
            content = (event.get("message") or {}).get("content")
            if isinstance(content, list) and any(
                isinstance(b, Mapping) and b.get("type") == "tool_result" for b in content
            ):
                return
            texts = (
                [content]
                if isinstance(content, str)
                else [
                    b.get("text") or ""
                    for b in (content if isinstance(content, list) else ())
                    if isinstance(b, Mapping) and b.get("type") == "text"
                ]
            )
            if any(tag in t for t in texts for tag in BG_TAGS):
                if not self.notice:
                    self.saved, self.notice = self.pending or self.auth, True
            else:
                self.notice, self.saved, self.pending, self.pending_id = False, None, None, None
        elif et == "assistant":
            msg = event.get("message") or {}
            raw = msg.get("content")
            blocks = [b for b in (raw if isinstance(raw, list) else ()) if isinstance(b, Mapping)]
            tools = [b.get("name") for b in blocks if b.get("type") == "tool_use"]
            body = "\n".join(
                t for b in blocks if b.get("type") == "text" and (t := b.get("text") or "").strip()
            ).strip()
            if any(name != "TaskStop" for name in tools):
                self.pending, self.pending_id, self.notice, self.saved = None, None, False, None
            elif not tools and body and not self.notice:
                mid = msg.get("id")
                join = mid is not None and mid == self.pending_id and self.pending
                self.pending, self.pending_id = (f"{self.pending}\n{body}" if join else body), mid
        elif et == "result":
            self.raw = dict(event)
            if event.get("is_error") or event.get("subtype") != "success":
                return
            rtext = event.get("result") if isinstance(event.get("result"), str) else ""
            if self.notice and self.saved:
                self.auth = rtext if VERDICT_MARK in rtext and VERDICT_MARK not in self.saved else self.saved
            elif self.auth and VERDICT_MARK in self.auth and VERDICT_MARK not in rtext:
                return
            elif rtext.strip() or self.pending:
                self.auth = rtext if rtext.strip() else self.pending

    @property
    def result(self) -> dict[str, Any] | None:
        if self.raw is None or self.raw.get("is_error") or self.raw.get("subtype") != "success" or not self.auth:
            return self.raw
        return self.raw | {"result": self.auth}


def paid_map(events: Sequence[Mapping[str, Any]]) -> dict[Any, tuple[float, dict[str, int]]]:
    msgs = (e["message"] for e in events if e.get("type") == "assistant" and e["message"].get("usage"))
    return {m.get("id"): cost(m) for m in msgs}


async def appended(spool: BinaryIO, run: Run, offset: int, wake: Callable[[], Awaitable[None]]) -> Outcome:
    loop, progress, held = asyncio.get_running_loop(), None, b""
    since, start, tr, tracker = loop.time(), offset, codex.Translator(), ResultTracker()
    spool.seek(0)
    prior = [tr.translate(parse_json(line)) for line in spool.read(offset).splitlines()]
    for e in prior:
        tracker.feed(e)
    paid = paid_map(prior)
    while True:
        *lines, held = (held + spool.read()).split(b"\n")
        for line in lines:
            offset += len(line) + 1
            event = tr.translate(parse_json(line))
            tracker.feed(event)
            if event.get("type") == "assistant" and event["message"].get("usage"):
                paid[event["message"].get("id")] = cost(event["message"])
            match event.get("type"):
                case "result":
                    pass
                case "ccu.exit":
                    res = tracker.result
                    out = ending(res, event["code"], offset, event.get("why"), Path(spool.name))
                    return "run.ended", run.id, out | ({"context": spent(paid)["context"]} if res and paid else {})
                case _:
                    progress = summary(event) or progress
        window = min(STEP, ALIVE) if progress and progress != run.progress else ALIVE
        due = None if tracker.result or offset == start else since + window - loop.time()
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
    tracker = ResultTracker()
    for e in events:
        tracker.feed(e)
    rev = list(reversed(events))
    result = tracker.result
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
