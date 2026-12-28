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
from collections.abc import Awaitable, Callable, Collection, Iterator, Mapping, Sequence
from contextlib import aclosing, closing, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import asdict
from datetime import datetime
from functools import partial
from itertools import groupby
from pathlib import Path
from typing import Any, BinaryIO

import httpx

from . import codex, config, context, drive, effects, hosts, pi, reduce, spend
from .changes import CHANGE_ID, NO_CLONE, PRE_PUSH, REPOS, Approval, Change, identities, push_guard, repo, spawned
from .effects import HOME, Outcome, executor
from .hosts import BOX, CURSOR, JOB, PROFILES, TERMINAL, CursorCloud, cursor_client, lane_caps, parse_json, seq
from .judge import retry_after
from .log import Log
from .model import Ask, Decision, Effect, Event, Hold, Lane, Post, Record, Ruling, Run, State, Subject, Task
from .pages import AskSummary, ask_activity, ask_status, ask_summaries, deliverable_items, runs_by, slotless
from .speak import ROLES, flat, prefix, system, told, worker_rules

WARM, ALIVE, STEP, EXIT, PRICES = 240.0, 30.0, 2.0, '{"type":"ccu.exit","code":', PROFILES["prices"]
SENT: dict[str, tuple[str, dict[str, Any]]] = {}
KEYS: dict[str, float] = {}
RENEWING: dict[str, asyncio.Task[None]] = {}
REFRESHING: dict[Path, asyncio.Lock] = {}
RENEW, RENEW_TIMEOUT = PROFILES["hosts"]["renew_before"], 120.0
REMOTE_CONFIG_TTL, REMOTE_CONFIG_TIMEOUT = 300.0, 30.0
ATTACHING: dict[str, asyncio.Task[Outcome]] = {}
STEERING: dict[str, asyncio.Lock] = {}
PROGRESS: ContextVar[Callable[[str, Mapping[str, Any]], bool] | None] = ContextVar("progress", default=None)
CURRENT: ContextVar[Callable[[], State] | None] = ContextVar("current", default=None)
CCU, DROP = "git+https://github.com/yasyf/cc-unichat.git", frozenset("tokens dollars session offset result".split())
USAGE = {"input": "input_tokens", "output": "output_tokens", "cache_read": "cache_read_input_tokens"}
USAGE |= {"cache_write": "cache_creation_input_tokens"}
LANE_QUIET = frozenset("pending held run wait asks session driver".split())
TASK_QUIET = frozenset("criteria spec pending shared_work".split())
ITEM_QUIET, RUN_QUIET = frozenset({"wait"}), frozenset({"wait", "dollars"})
ROW_FIELDS = tuple("id kind role status outcome title words supersedes head ready queued checks".split())
PLUGIN = Path(__file__).with_name("plugin")
MAC_GIT = "/usr/bin/git"
GUARD_HINT = "install or select Git 2.54+ (on macOS, check PATH, /usr/bin/git, and xcode-select)"
PRIVATE = partial(os.open, mode=0o600)
PUBLIC_GIT = "https://github.com"
PUBLIC_ENV = (
    "PATH TMPDIR SSL_CERT_FILE SSL_CERT_DIR CURL_CA_BUNDLE LANG LC_ALL LC_CTYPE "
    "HTTP_PROXY HTTPS_PROXY NO_PROXY http_proxy https_proxy no_proxy"
).split()
Spool = tuple[Mapping[str, Any], int, Any, Any, str | None, dict[Any, tuple[float, dict[str, int]]], int, str | None]


def warm_run(state: State, about: str, now: float, *, cursor: bool = False, since: float = 0.0) -> Run | None:
    ended = [r for r in state.of(Run) if r.about == about and r.finished]
    ended = [r for r in ended if bool(r.host and r.host.startswith(f"{CURSOR}:")) is cursor]
    r = max(ended, key=lambda run: run.finished, default=None)
    window = codex.WARM if r and codex.is_codex(r.model or "") else WARM
    ok = r and r.outcome == "ok" and r.session and now - r.finished < window and (r.started or 0.0) >= since
    return None if not ok or (cursor and (r.released or f"release-{r.id}" in state.subjects)) else r


def live_runs(state: State) -> dict[str, Run]:
    return {r.about: r for r in state.live(Run) if r.role != "judge"}


def task_row(state: State, t: Task, runs: Mapping[str, Run] | None = None) -> dict[str, Any]:
    r = (live_runs(state) if runs is None else runs).get(t.id)
    blk = hosts.blocked_by(state, t) if r is None else {}
    idle = "blocked" if blk else "held" if hosts.HOLD_BOX in t.wait.until else "queued"
    st = ("held" if r.held is not None else "running") if r else idle
    row: dict[str, Any] = {"task": t.id, "role": t.role, "title": t.title or t.brief[:160], "status": st}
    row |= {"blocked_by": blk} if blk else {}
    if r is not None:
        row |= {"run": r.id} | ({"host": r.host} if r.host else {}) | ({"progress": r.progress} if r.progress else {})
        row |= {k: spend.clock(state, v) for k, v in (("started", r.started), ("stepped", r.stepped)) if v is not None}
    return row | ({"lands": spend.clock(state, eta)} if (eta := reduce.task_eta(t.needs)) is not None else {})


def ask_facts(state: State, ask: object, runs: Mapping[str, Run] | None = None) -> dict[str, Any]:
    if not (isinstance(ask, Ask) and (ask.source == ask.id or ask.source not in state.subjects)):
        return {}
    live = sorted(reduce.live_tasks(state, ask), key=lambda t: seq(t.id))
    runs = live_runs(state) if runs is None and live else runs
    last: dict[str, Any] | None = None
    if pub := [p for p in reduce.updates_for(state, ask) if p.ref]:
        last = {"post": (p := pub[-1]).id, "at": spend.clock(state, p.at), "summary": flat(p.doc)[:200]}
        last |= {"lands": spend.clock(state, p.lands)} if p.lands is not None else {}
    return {"running": [task_row(state, t, runs) for t in live], "last_told": last}


def short_row(item: Mapping[str, Any]) -> dict[str, Any]:
    return {k: item[k] for k in ROW_FIELDS if item.get(k) is not None}


def open_row(
    state: State, s: Subject, live: Mapping[str, Run] | None, summaries: Mapping[str, AskSummary]
) -> dict[str, Any]:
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
    return short_row(raw) | (ask_facts(state, s, live) if live is not None else {})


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
    return hosts.reachable(seeds, up.__getitem__) | hosts.reachable(seeds, down.__getitem__)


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
    open_tasks = {t.id for t in tasks if t.open}
    runs = [r for r in state.of(Run) if r.about in open_tasks and r.role != "judge"]
    scopes, rulings = ruling_scopes(state, subject, seen, lane), list(state.of(Ruling))
    sup = {s for r in rulings if (s := r.supersedes) and s != r.id and re.fullmatch(r"ruling-[0-9]+", s)}
    applying = [r for r in rulings if r.id not in sup and (r.scope in scopes or r.scope not in state.subjects)]
    out = {"subject": subject_row(subject), "lineage": [subject_row(s) for s in line[1:]]}
    live = live_runs(state) if (is_lane := isinstance(subject, Lane)) else None
    summaries = ask_summaries(state, runs_by(state))
    rows = [open_row(state, s, live, summaries) for s in work if s.id not in seen and not isinstance(s, Task | Run)]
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
    holds = [
        {"id": h.id, "why": h.why, "frees": spend.clock(state, h.wait.deadline)}
        for h in state.live(Hold)
        if h.wait.deadline is not None
    ]
    out |= {"open": rows, "tasks": told, "runs": slim} | ({"holds": holds} if holds else {})
    out |= {"caps": lane_caps(state, subject)} if is_lane else {}
    n = subject.needs if (is_task := isinstance(subject, Task)) else {}
    tries = [r for r in state.of(Run) if r.about == about and r.finished is not None] if is_task else []
    earlier = [{"run": r.id, "outcome": r.outcome, "result": r.result, "progress": r.progress} for r in tries]
    ev = hosts.dep_evidence(state, subject) if is_task else []
    out |= ({"earlier_runs": earlier} if tries else {}) | ({"evidence": ev} if ev else {})
    if any(e.get("kind") == "task" and "result" not in e for e in ev):
        out["evidence_read"] = (
            "Dependency results were omitted to stay within the prompt limit; "
            "read any run's full result (`run`, `gate_run`, or check `run`) with "
            "`ccu show <run> --json` (or `ccu show <id> --json` when a run is null)."
        )
    if n.get("node") == "work":
        out["result"] = (
            "Your final message is the item result: include the deliverable itself,"
            " never a pointer to a file on your machine."
        )
        if sw := n.get("shared_work"):
            out["work"] = sw
        if crit := n.get("criteria"):
            out["criteria"] = list(crit)
        if chks := [
            {"id": c.needs.get("check_id", c.id), "command": c.needs["command"], "host": c.needs.get("host", BOX)}
            for c in reduce.child_nodes(state, subject)
            if c.needs.get("node") == "check" and "command" in c.needs
        ]:
            out["checks"] = chks
    if n.get("failures") or n.get("history"):
        out["rework"] = {"round": (r := n.get("reworks", 0)), "reworks": r, "max_rework": n.get("max_rework", 2)}
        out["rework"] |= {k: list(n.get(k) or ()) for k in ("failures", "history")}
    out |= {"rulings": [asdict(r) for r in applying]}
    if is_lane and (done := [r for r in fresh if r.finished > after and r.result is not None]):
        done.sort(key=lambda r: (r.finished or 0.0, seq(r.id)))
        out["returns"] = [{"task": r.about, "run": r.id, "outcome": r.outcome} for r in done]
    bound = state[lane] if lane and isinstance(state.subjects.get(lane), Lane) else None
    out |= {"ledger": list(recent)} if is_lane and bound and (recent := bound.ledger[bound.briefed :]) else {}
    out |= {"brief": bound.brief} if bound and bound.brief else {}
    return out | ({"context": context.index_rows(state, bound.context)} if is_lane and bound and bound.context else {})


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
        rows = [short_row(item) for item in now or [] if prev.get(item["id"]) != item]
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


def role_rules(role: str, project_rules: str = "") -> str:
    from .cli import usage

    profile = PROFILES["role"][role]
    lead = system(role) if role in ROLES else f"{prefix()}\n\n{told(role)}"
    lead = f"{lead}\n\n{config.text('roles/running.md')}" if role == "owner" else lead
    verbs = profile.get("verbs", ["show", "problem", "tell"])
    lead = f"{lead}\n\n<usage>\n{usage() if role == 'owner' else usage(*verbs)}\n</usage>"
    return "\n\n".join([lead, *filter(None, (*(r.rules() for r in REPOS.values()), project_rules))])


def command(
    role: str,
    resume: str | None,
    local: bool,
    model: str | None = None,
    project_rules: str = "",
    root: bool = True,
    fork: str | None = None,
    effort: str | None = None,
    extensions: Sequence[str] | None = None,
) -> tuple[list[str], bytes]:
    if fork is not None:
        base = command("owner", None, local, model, project_rules, root=root, effort=effort)[0][:-1]
        return [*base, "-c", codex.gate(PROFILES["role"][role]["verbs"]), "--ephemeral", "fork", fork, "-"], b""
    session, profile = PROFILES["session"], PROFILES["role"][role]
    rules = role_rules(role, project_rules)
    effort = effort or profile["effort"]
    if pi.is_pi(role, profile, model):
        (prov, mod), extra = pi.resolve_model(role, profile, model), profile.get("args", ())
        exts = tuple(extensions) if extensions is not None else pi.resolve_extensions(profile, local=local)
        mcp = pi.mcp_flags(profile, exts[0], local=local)[0]
        return pi.argv(prov, mod, effort, rules, resume=resume, mcp=mcp, extensions=exts, extra=extra, local=local)
    if codex.is_codex(picked := profile["model"]):
        inst = codex.instructions_file(p) if (p := profile.get("instructions")) else None
        mcp = [f"mcp_servers.{n}={codex.mcp_server(s)}" for n, s in profile.get("mcp", {}).items()]
        cfg = [*profile.get("codex_config", ()), *mcp]
        return codex.argv(picked, effort, rules, resume=resume, instructions=inst, config=cfg), b""
    excluded = [str(Path.home() / ".claude" / "CLAUDE.md"), str(HOME / "checkouts/**")]
    extra = {"claudeMdExcludes": excluded} if local else {}
    denied = [a for n in (session["disallowed"], session["denied"]) if n for a in ("--disallowedTools", ",".join(n))]
    argv = ["claude", "-p", *session["args"], *denied, "--model", picked, "--effort", effort]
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
                    await spawned(git_bin, "--git-dir", str(probe), *a, env=clean) for a in checks
                ]
            except (OSError, UnicodeError) as error:
                raise RuntimeError(f"push guard failed for {git_bin} ({type(error).__name__}); {GUARD_HINT}") from None
            if code != 0 or "command\tccu-history" not in out.splitlines():
                why = f"exit {code}" if code else "disabled" if "disabled\tccu-history" in out else "inactive"
                raise RuntimeError(f"push guard failed for {git_bin} ({why}); {GUARD_HINT}")
            if cc != 0 or cmd.rstrip("\r\n") != shlex.quote(str(script)):
                raise RuntimeError(f"push guard failed for {git_bin} (hook.ccu-history.command mismatch); {GUARD_HINT}")


async def inherited_env(
    extra: Mapping[str, str] | None = None, *, allow: Collection[str] = (), verify: bool = False
) -> dict[str, str]:
    await remember_secrets()
    blocked = config.kept() | ({"OPENAI_API_KEY", "EXA_API_KEY"} - set(allow))
    prefixes = ("CLAUDE_CODE_SESSION", "CLAUDECODE")
    env = {k: v for k, v in os.environ.items() if k not in blocked and not k.startswith(prefixes)} | dict(extra or ())
    env |= {"GIT_CONFIG_PARAMETERS": push_guard(HOME, env.get("GIT_CONFIG_PARAMETERS", ""))}
    if verify:
        await verify_push_guard(env, HOME)
    return env


async def anthropic_key() -> dict[str, str]:
    k = await config.secret("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_API_KEY")
    return {"ANTHROPIC_API_KEY": k} if k else {}


async def pi_secrets(role: str, profile: Mapping[str, Any], lane_model: str | None) -> dict[str, str]:
    await remember_secrets()
    prov = pi.resolve_model(role, profile, lane_model)[0]
    allow = set(re.findall(r"\$\{([A-Za-z_]\w*)(?::?-[^}]*)?\}", json.dumps(profile.get("mcp", {}))))
    allow |= {"OPENAI_API_KEY"} if prov == "openai" else set()
    names = (config.settings()["secrets"].keys() | allow) - config.kept() - ({"OPENAI_API_KEY", "EXA_API_KEY"} - allow)
    out = {k: v for k in sorted(names) if (v := os.environ.get(k))}
    return out | (await anthropic_key() if prov == "anthropic" else {})


async def environment(run: str, role: str, *, verify: bool = False, lane_model: str | None = None) -> dict[str, str]:
    session, profile = PROFILES["session"], PROFILES["role"][role]
    is_pi = pi.is_pi(role, profile, lane_model)
    is_codex = not is_pi and codex.is_codex(profile["model"])
    extra = {"CODEX_HOME": str(codex.prepare_home(HOME / "codex"))} if is_codex else {}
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
    allow = set(re.findall(r"\$\{([A-Za-z_]\w*)(?::?-[^}]*)?\}", json.dumps(profile.get("mcp", {}))))
    if is_pi:
        if not pi.is_resident(role, profile, lane_model):
            verbs = () if role == "owner" else profile.get("verbs", ("show", "problem", "tell"))
            agent_dir, sess_dir = pi.prepare_home(HOME / "pi", role, profile, verbs)
            extra |= {"PI_CODING_AGENT_DIR": str(agent_dir), "PI_CODING_AGENT_SESSION_DIR": str(sess_dir)}
        prov = pi.resolve_model(role, profile, lane_model)[0]
        allow |= {"OPENAI_API_KEY"} if prov == "openai" else set()
        extra |= (await anthropic_key() if prov == "anthropic" else {}) | PROFILES["pi"].get("env", {})
    elif is_codex:
        allow |= {"OPENAI_API_KEY"}
    return await inherited_env(session["env"] | profile.get("env", {}) | hooks | extra, allow=allow, verify=verify)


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
            open_row(state, c, None, {})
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
        wr = hosts.latest_run(state, work.id) if work and glast and glast.id == r.id else None
        art = {"work": {"task": work.id, "run": wr.id}} if wr and wr.result is not None else {}
        return {"task": task.id, "outcome": task.outcome} | ({"changes": changes} if changes else {}) | why | art
    return {}


def load_events(state: State, seqs: Sequence[int]) -> list[dict[str, Any]]:
    if not seqs or not (path := HOME / "log.db").is_file():
        return []
    with closing((log := Log(path, readonly=True)).db):
        evs = log.events(list(seqs))
        clean = [{k: v for k, v in e.data.items() if k not in DROP} if e.kind == "run.ended" else e.data for e in evs]
        return [asdict(e) | {"data": d} | returned(state, e, log) for e, d in zip(evs, clean)]


def prompt_inputs(
    state: State, data: Mapping[str, Any], resumed: bool, *, read_limit: int | None = None
) -> tuple[list[dict[str, Any]], str | None, str]:
    from .cli import usage

    _ = state.running_about
    run, raw = state[data["run"]], data.get("events", [])
    inbox = run.inbox[run.read : read_limit]
    seqs = [*raw, *(s for s in inbox if s not in raw)]
    events = load_events(state, seqs)
    posting = config.text("voice/turn.md").strip() if data["role"] in ROLES else None
    side = (
        f"{told('side')}\n\n<usage>\n{usage(*PROFILES['role']['side']['verbs'])}\n</usage>"
        if data["role"] == "side" and not resumed
        else ""
    )
    return events, posting, side


async def prepare_prompt(
    state: State,
    data: Mapping[str, Any],
    bound: Lane | None,
    *,
    events_only: bool,
    prior_sent: Mapping[str, Any] | None = None,
    read_limit: int | None = None,
) -> tuple[dict[str, Any] | None, bytes]:
    owner = data["role"] == "owner"
    cold = owner and not events_only and bound is not None and bool(bound.context)
    notes = await context.notes_for(bound.context, bound.id) if cold and bound is not None else None
    inputs = prompt_inputs(state, data, events_only, read_limit=read_limit)

    def render() -> tuple[dict[str, Any] | None, bytes]:
        cur_proj = projection(state, data["about"]) if owner else None
        diff = projection_diff(prior_sent, cur_proj) if events_only and prior_sent and cur_proj else None
        return cur_proj, prompt_body(state, data, *inputs, events_only, changed=diff, notes=notes, proj=cur_proj)

    return await asyncio.to_thread(render)


def prompt_body(
    state: State,
    data: Mapping[str, Any],
    events: list[dict[str, Any]],
    posting: str | None,
    side: str,
    resumed: bool = False,
    *,
    changed: Mapping[str, Any] | None = None,
    notes: Mapping[str, str] | None = None,
    proj: Mapping[str, Any] | None = None,
) -> bytes:
    about = data["about"]
    if resumed:
        ended = [r for r in state.of(Run) if r.about == about and r.finished]
        ctx = max(ended, key=lambda r: r.finished).context if ended else 0
        tail: dict[str, Any] = ({"changed": changed} if changed else {}) | {"session": {"context": ctx}}
    else:
        cold = (
            {"role": side, "ask": about}
            if data["role"] == "side"
            else {"projection": projection(state, about) if proj is None else proj}
        )
        tail = cold | ({"notes": notes} if notes else {})
    lane = isinstance(state.subjects.get(about), Lane)
    goals, live = (deliverable_items(state, about), live_runs(state)) if lane else ([], {})
    running = [task_row(state, t, live) for t in state.live(Task) if t.lane == about and t.id in live] if lane else []
    now = {"now": spend.clock(state, time.time(), "%a %b %-d, %-I:%M %p %Z"), "events": events}
    now |= {"posting": posting} if posting is not None else {}
    head = ({"deliverables": goals} if goals else {}) | now | ({"running": running} if running else {})
    return json.dumps(head | tail, default=sorted).encode()


JOB_PY = (
    "import contextlib, json, os, signal, subprocess, sys, tempfile\n"
    "p, launching, stopped = None, False, []\n"
    "kw = dict(stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors='replace')\n"
    "def emit(c, **d): sys.exit(print(json.dumps({'type': 'result', 'exit': c, **d}), flush=True) or c)\n"
    "signal.signal(signal.SIGTERM, lambda *_: stopped.append(143) if launching else sys.exit(143))\n"
    "try:\n"
    "    env, cwd, sin = os.environ.copy(), None, None\n"
    "    if len(sys.argv) > 3:\n"
    "        r = subprocess.run(['bash', '-lc', sys.argv[3] + ' && pwd'], stdin=subprocess.DEVNULL, **kw)\n"
    "        if r.returncode:\n"
    "            emit(r.returncode, subtype='error', is_error=True, unstarted=True,"
    " result=r.stdout.strip() or f'checkout exited {r.returncode}')\n"
    "        cwd = r.stdout.strip().splitlines()[-1]\n"
    "    cm = tempfile.NamedTemporaryFile('wb', prefix='ccu-result-') if len(sys.argv) > 2 else"
    " contextlib.nullcontext()\n"
    "    with cm as f:\n"
    "        if f:\n"
    "            f.write(sys.stdin.buffer.read()); f.flush()\n"
    "            env['CCU_RESULT'], sin = f.name, subprocess.DEVNULL\n"
    "        launching = True\n"
    "        p = subprocess.Popen(['bash', '-c', 'trap \"trap : TERM; kill -TERM 0\" EXIT; bash -lc \"$1\"', 'ccu-job',"
    " sys.argv[1]], stdin=sin, env=env, cwd=cwd, process_group=0, **kw)\n"
    "        launching = False\n"
    "        if stopped: sys.exit(143)\n"
    "        out = ''\n"
    "        for line in p.stdout or ():\n"
    "            out = (out + line)[-32000:]\n"
    "            print(json.dumps({'type': 'job.out', 'text': line.rstrip('\\r\\n')}), flush=True)\n"
    "        code = p.wait()\n"
    "    emit(code, subtype='success' if code == 0 else 'error', is_error=code != 0, result=out or f'exit {code}')\n"
    "finally:\n"
    "    if p and p.poll() is None: p.terminate()\n"
)


def box_tree(repo: str | None) -> tuple[str, bool]:
    checkout, baked = PROFILES["hosts"].get("box_checkout", ""), PROFILES["hosts"].get("box_repo", "")
    if not repo or (baked and repo.lower() == baked.lower()):
        return checkout, True
    return f"~/box/{repo.rpartition('/')[2]}", False


def box_script(command: str | None, ref: str | None = None, repo: str | None = None, *, at: Path | None = None) -> str:
    if repo is None and ref is None:
        return command or ""
    tree, baked = (shlex.quote(str(at)), False) if at else box_tree(repo)
    if baked and not tree:
        raise RuntimeError("ccu box needs --repo or [hosts] box_checkout")
    q = tree if at else f"~/box/{shlex.quote(tree.removeprefix('~/box/'))}"
    url = shlex.quote(f"{PUBLIC_GIT}/{repo}.git" if at else f"https://github.com/{repo}")
    head = f"cd {tree}" if baked else f"git init -q {q} && cd {q} && git remote add origin {url}"
    prep = f"{head} && git fetch -q --depth 1 origin {shlex.quote(ref or 'HEAD')} && git checkout -q FETCH_HEAD"
    return f"{prep} && {command}" if command is not None else prep


def push_keys(machine: str, only: list[str] | None) -> list[str]:
    return remote("keys", "push", *(["--only", ",".join(only)] if only else []), machine)


async def keyed(machine: str, only: list[str] | None = None) -> None:
    if only != []:
        said = await output(*push_keys(machine, only))
        try:
            pushed(machine, said)
        except (AttributeError, TypeError, ValueError):
            KEYS.pop(machine, None)


Read = dict[str, tuple[int, list[str], int | None]]


def box_lines(state: State, task: str, seen: Read) -> tuple[list[str], int | None]:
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


async def output(*argv: str, stdin: str | None = None) -> bytes:
    code, said = await spawned(*argv, stdin=stdin)
    if code:
        raise RuntimeError(f"{' '.join(argv[:2])} exited {code}: {said.strip()}")
    return said.encode()


async def checkout(id: str, clone: Path | None, name: str, ref: str | None = None) -> Path:
    tree = HOME / "checkouts" / id / name.rpartition("/")[2]
    if clone is None:
        if tree.exists():
            await asyncio.to_thread(shutil.rmtree, tree)
        empty = str(tree.parent / ".empty")
        env = {k: v for k in PUBLIC_ENV if (v := os.environ.get(k)) is not None}
        env |= {"HOME": empty, "XDG_CONFIG_HOME": empty, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull}
        env |= {"GIT_TERMINAL_PROMPT": "0", "GIT_ASKPASS": "", "SSH_ASKPASS": ""}
        code, said = await spawned("sh", "-c", box_script(None, ref, name, at=tree), stdin="", env=env)
        if code:
            raise RuntimeError(f"public HTTPS checkout of {name} failed: {said.strip() or f'exit {code}'}")
        return tree
    if tree.exists():
        await output("git", "-C", str(clone), "worktree", "remove", "--force", str(tree))
    sha = await context.fetch(clone, ref or "HEAD")
    await output("git", "-C", str(clone), "worktree", "add", "-q", "--detach", str(tree), sha)
    return tree


async def checkouts(id: str, repo_name: str | None = None, ref: str | None = None) -> list[Path]:
    ordered = sorted((r for r in REPOS.values() if r.clone), key=lambda r: r.name != repo_name)
    public = [await checkout(id, None, repo_name, ref)] if repo_name and not repo(repo_name).clone else []
    return public + [await checkout(id, r.clone, r.name, ref if r.name == repo_name else None) for r in ordered]


async def cleanup_checkouts(id: str, gate: Path) -> None:
    if not gate.exists() and (made := HOME / "checkouts" / id).exists():
        await asyncio.to_thread(shutil.rmtree, made)
        for target in (r for r in REPOS.values() if r.clone):
            await output("git", "-C", str(target.clone), "worktree", "prune")


def quota_hold(text: str) -> dict[str, Any]:
    m = re.search(r"\bfreesAt\s+(\d{4}-\d{2}-\d{2}T[0-9:.]+(?:Z|[+-]\d{2}:\d{2}))", text)
    if "start_window_exhausted" not in text or not m:
        return {}
    try:
        until = datetime.fromisoformat(m[1]).timestamp()
    except ValueError:
        return {}
    w = re.search(r"\b(?:(minute|hour|day)\s+start window|window\s+(minute|hour|day))\b", text)
    win = (w[1] or w[2]) if w else ""
    lim = f"limit {lm[1]}" if (lm := re.search(r"\blimit\s+(\d+)\b", text)) else ""
    detail = ", ".join(filter(None, (win, lim)))
    return {"hold": {"until": until, "why": f"Box start limit ({detail})" if detail else "Box start limit"}}


async def claim_box(step: str, **extra: Any) -> dict[str, Any]:
    await refresh_remote_config(claim := remote("pool", "claim", step))
    c = json.loads(await output(*claim))
    return {"type": "ccu.start", **extra, "host": c["machine"], "workspace": c["workspace"], "step": step}


def write_private(path: Path, data: str | bytes, mode: str = "w") -> None:
    with open(path, mode, opener=PRIVATE) as out:
        out.write(data)


def shell_path(path: str) -> str:
    return f'"$HOME/"{shlex.quote(path[2:])}' if path.startswith("~/") else shlex.quote(path)


def head_hooks(tree: str, ref: str, *, base: bool = True) -> tuple[str, str]:
    t = shell_path(tree)
    pre, nb = (f"ccu_b=$(git -C {t} rev-parse HEAD 2>/dev/null); ", '${ccu_b:+"$ccu_b"} ') if ref and base else ("", "")
    push = (
        f'ccu_n=$(git -C {t} rev-list --count "$ccu_h" --not {nb}--remotes=origin 2>/dev/null); '
        f'[ "${{ccu_n:-0}}" -gt 0 ] && git -C {t} push -q origin "$ccu_h":{shlex.quote(ref)} >&2; '
    )
    post = (
        f'ccu_h=$(git -C {t} rev-parse HEAD 2>/dev/null); if [ -n "$ccu_h" ]; then {push if ref else ""}'
        """printf '{"type":"ccu.head","head":"%s"}\\n' "$ccu_h"; fi; """
    )
    return pre, post


def detach(
    argv: list[str],
    stream: Path,
    stdin: bytes,
    gate: Path,
    env: Mapping[str, str] | None = None,
    trees: Sequence[Path] = (),
    record: str | None = None,
    fifo: Path | None = None,
    cleanup: Sequence[Path] = (),
) -> int:
    if gate.exists():
        return int(gate.read_text())
    claim = '(umask 077; set -C; echo $$ > "$0") 2> /dev/null || exit 0'
    tidy = "cd /; " * bool(trees) + "".join(
        (f"git -C {q} worktree remove --force {q}; " if (t / ".git").is_file() else f"rm -rf {q}; ")
        for t in trees
        for q in (shlex.quote(str(t)),)
    )
    tidy += f"rmdir {shlex.quote(str(trees[0].parent))}; " if trees else ""
    tidy += "".join(f"rm -f {shlex.quote(str(p))}; " for p in cleanup)
    pre, post = head_hooks(str(trees[0]), record) if trees and record is not None else ("", "")
    run_cmd = f'"$@" 0<>{shlex.quote(str(fifo))}' if fifo is not None else '"$@"'
    script = (
        f"{claim}; {pre}tidy() {{ :; {tidy}}}; trap 'trap \"\" TERM; tidy; exit 143' TERM; "
        f"{run_cmd}; rc=$?; trap '' TERM; {post}tidy >&2; printf '{EXIT}%s}}\\n' \"$rc\""
    )
    err, cwd = stream.with_suffix(".log"), trees[0] if trees else stream.parent
    cmd = ["sh", "-c", script, str(gate), *argv]
    if fifo is not None:
        made = False
        if not fifo.exists():
            os.mkfifo(fifo, 0o600)
            os.chmod(fifo, 0o600)
            made = True
        try:
            with open(stream, "ab", opener=PRIVATE) as out, open(err, "ab", opener=PRIVATE) as log:
                return subprocess.Popen(
                    cmd, stdin=subprocess.DEVNULL, stdout=out, stderr=log, env=env, cwd=cwd, start_new_session=True
                ).pid
        except BaseException:
            if made:
                with suppress(OSError):
                    fifo.unlink()
            raise
    fed = stream.with_suffix(".in")
    write_private(fed, stdin, "wb")
    with fed.open("rb") as feed, open(stream, "ab", opener=PRIVATE) as out, open(err, "ab", opener=PRIVATE) as log:
        return subprocess.Popen(cmd, stdin=feed, stdout=out, stderr=log, env=env, cwd=cwd, start_new_session=True).pid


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
    kind, cmd = task.needs.get("host", BOX), task.needs["command"]
    check = task.needs.get("node") == "check"
    work = w if check and isinstance(w := state.subjects.get(task.needs.get("work") or ""), Task) else None
    wrun = hosts.latest_run(state, work.id) if work is not None else None
    stdin = ((wrun.result if wrun else work.why) or "").encode() if work is not None else b""
    ref = hosts.work_ref(task, wrun.head if wrun else None, kind != "local")
    step = "ccu-" + id.replace(".", "-")
    try:
        if kind == "local":
            trees: list[Path] = []
            env = await inherited_env({"CCU_RUN": data["run"]}, verify=not gate.exists())
            if task.repo and not gate.exists():
                if not (clone := repo(task.repo).clone):
                    raise RuntimeError(NO_CLONE.format(task.repo))
                trees = [await checkout(id, clone, task.repo, ref)]
            if not gate.exists():
                write_private(stream, json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
            pid = detach([sys.executable, "-c", JOB_PY, cmd, *(["check"] * check)], stream, stdin, gate, env, trees)
            return "run.started", data["run"], {"stream": str(stream), "pid": pid, "host": "local"}
        prep = box_script(None, ref=ref, repo=task.repo) if check else ""
        head = head or await claim_box(step, driver=BOX)
        if not gate.exists():
            write_private(stream, json.dumps(head) + "\n")
            await keyed(head["host"], scope(head))
            spec = tomllib.loads((HOME / "config.toml").read_text())["remote"].get("ccu", CCU)
            await output(*remote("step", head["host"]), "--", "uv", "tool", "install", "-q", "-p", "3.13", spec)
        step_cmd = remote("step", "--id", head["step"], *(["--stdin"] * check), head["host"])
        args = [cmd, "check", *([prep] if prep else [])] if check else [box_script(cmd, ref=ref, repo=task.repo)]
        pid = detach([*step_cmd, "--", "python3", "-c", JOB_PY, *args], stream, stdin, gate)
    except Exception as error:
        if "workspace" in head:
            await output(*remote("destroy", head["workspace"]))
        await cleanup_checkouts(id, gate)
        held = quota_hold(str(error)) if kind != "local" and "workspace" not in head else {}
        return "run.ended", data["run"], {"outcome": "unstarted", "result": f"{type(error).__name__}: {error}"} | held
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])}
    return "run.started", data["run"], {"stream": str(stream), "pid": pid, "host": head["host"]} | extra


def stopped_reason(state: State, run: Run) -> str | None:
    now = get() if (get := CURRENT.get()) is not None else state
    if reduce.task_stopped(now, run):
        return reduce.stopped_msg(now.subjects, reduce.lane_of_run(now, run)) or "stopped"
    return None


def guard_stopped(state: State, run: Run) -> None:
    if why := stopped_reason(state, run):
        raise RuntimeError(why)


async def wait_resident_idle(sock: str, state: State, cur: Run, *, timeout: float = 30.0) -> None:
    loop = asyncio.get_running_loop()
    deadline, step = loop.time() + timeout, 0.05
    while loop.time() < deadline:
        guard_stopped(state, cur)
        ping = await pi.health_ping(sock, timeout=3.0)
        if not ping.get("ok") or ping.get("idle"):
            return
        await effects.wait(min(step, max(0.01, deadline - loop.time())))
        step = min(step * 1.5, 0.2)
    raise TimeoutError("resident pi stayed busy past timeout")


async def start_pi_resident(
    data: Mapping[str, Any],
    state: State,
    stream: Path,
    head: dict[str, Any],
    profile: Mapping[str, Any],
    bound: Lane,
    rules: str,
    effort: str,
    read: int,
) -> Outcome:
    lane_id, cur, run_id = bound.id, state[data["run"]], data["run"]
    watermark, pi_dir, mpath = int(head["read"]) if "read" in head else read, HOME / "pi", pi.meta_path(HOME, lane_id)
    tag, run_file = mpath.stem, mpath.with_suffix(".run")
    provider, model_id = pi.resolve_model(data["role"], profile, bound.model)
    exts, sys_rules = pi.resolve_extensions(profile), role_rules(data["role"], rules)
    flags, extra_args = pi.mcp_flags(profile, exts[0]), profile.get("args", ())
    pi_env, rev = PROFILES["pi"].get("env", {}), PROFILES["pi"].get("bridge_rev")
    cfg = pi.config_fingerprint(provider, model_id, effort, sys_rules, flags, list(exts), list(extra_args), pi_env, rev)

    def started_out(pid: Any, model: Any, sid: Any) -> Outcome:
        info = {"stream": str(stream), "pid": pid, "host": "local", "model": model, "session": sid}
        return "run.started", run_id, info | {"driver": pi.DRIVER, "read": watermark}

    def write_head(sid: str, pid: Any, pgid: Any, res: Path, fifo: str | None, off: int, model: str) -> None:
        pi.write_atomic(run_file, run_id + "\n", mode=0o600)
        row = {"type": "ccu.start", "driver": pi.DRIVER, "host": "local", "model": model, "session": sid}
        row |= {"lane": lane_id, "run": run_id, "pi_pid": pid, "pgid": pgid, "resident": str(res)}
        pi.write_atomic(stream, json.dumps(row | {"fifo": fifo, "offset": off, "read": watermark}) + "\n", mode=0o600)

    if pi.span_started(stream, run_id):
        return started_out(head.get("pi_pid"), head.get("model"), head.get("session"))
    finished = [r for r in state.of(Run) if r.about == data["about"] and r.finished is not None and r.id != run_id]
    last = max(finished, key=lambda r: r.finished) if finished else None
    curated_fresh = bound.curated > 0.0 and last is not None and (last.started or 0.0) < bound.curated
    meta = pi.read_meta(HOME, lane_id)
    sid = head.get("session") or bound.session or meta.get("session")
    reg = pi.read_registry(sid) if sid else None
    alive = reg if reg and pi.entry_alive(reg) else None
    ping = await pi.health_ping(alive["deliver_socket"]) if alive else {}
    if not ping.get("ok"):
        alive = None
    if alive is not None and not ping.get("idle"):
        res_path = Path(head["resident"]) if head.get("resident") else (Path(meta["out"]) if meta.get("out") else None)
        if res_path is not None and res_path.is_file():
            tail_off, tail_evs = pi.tail_span(res_path)
            prompt_seqs = set(data.get("events", ())) | set(cur.inbox[cur.read : watermark])
            owners = [pi.span_owner(e) for e in tail_evs]
            run_hit = run_file.is_file() and run_file.read_text().strip() == run_id
            same_run = any(r == run_id for r, _ in owners) or run_hit
            adopted = {s for _, s in owners if s in prompt_seqs}
            if same_run or adopted:
                has_off = head.get("resident") == str(res_path) and "offset" in head
                attach_off = int(head["offset"]) if has_off else tail_off
                attach_model = str(head.get("model") or model_id)
                attach_fifo, aid = head.get("fifo") or meta.get("fifo"), str(alive["id"])
                write_head(aid, alive["pid"], meta.get("pgid"), res_path, attach_fifo, attach_off, attach_model)
                if adopted and (extra := [s for s in data.get("events", ()) if s not in adopted]):
                    evs_map = {ev["seq"]: ev for ev in load_events(state, extra)}
                    now = spend.clock(state, time.time(), "%a %b %-d, %-I:%M %p %Z")
                    for s in extra:
                        if (ev := evs_map.get(s)) is not None:
                            body_ev = json.dumps({"now": now, "events": [ev]}, default=sorted)
                            await pi.deliver_message(
                                alive["deliver_socket"],
                                session_id=aid,
                                subject_id=f"{run_id}:adopt",
                                seq=s,
                                content=body_ev,
                                deliver_as="follow_up",
                                event_type="follow_up",
                                meta={"run": run_id, "seq": str(s)},
                            )
                return started_out(alive["pid"], attach_model, aid)
        await wait_resident_idle(alive["deliver_socket"], state, cur)
        if not (await pi.health_ping(alive["deliver_socket"])).get("ok"):
            alive = None
    stale_cfg = curated_fresh or meta.get("config") != cfg or not meta.get("out") or not meta.get("fifo")
    if alive is not None and stale_cfg:
        await pi.terminate_resident(alive, meta)
        alive = None
    resume_sid = None if curated_fresh else (str(sid) if sid else None)
    sent_run, prior_sent = SENT.get(data["about"], (None, {}))
    can_reuse = alive is not None or bool(resume_sid)
    events_only = last is not None and not curated_fresh and sent_run == last.id and can_reuse
    current, body = await prepare_prompt(
        state, data, bound, events_only=events_only, prior_sent=prior_sent, read_limit=watermark
    )
    spawned: tuple[dict[str, Any], Path, Path] | None = None
    created: list[Path] = []
    try:
        if alive is None:
            if reg and sid:
                pi.remove_stale_registry(str(sid))
            new_sid, launch = resume_sid or str(uuid.uuid4()), uuid.uuid4().hex[:8]
            local_env = await environment(run_id, data["role"], verify=True, lane_model=bound.model)
            verbs = () if data["role"] == "owner" else profile.get("verbs", ("show", "problem", "tell"))
            agent_dir, sess_dir = pi.prepare_home(pi_dir, data["role"], profile, verbs)
            local_env |= {"PI_CODING_AGENT_DIR": str(agent_dir), "PI_CODING_AGENT_SESSION_DIR": str(sess_dir)}
            local_env |= {"CCU_RUN_FILE": str(run_file), "AGENT_CORE_SESSIONS_DIR": str(pi.sessions_dir())}
            stem = pi_dir / f"{tag}-{launch}"
            res_out, fifo, sys_file = stem.with_suffix(".jsonl"), stem.with_suffix(".in"), stem.with_suffix(".sys.md")
            if sys_rules:
                pi.write_atomic(sys_file, sys_rules.encode("utf-8"), mode=0o600)
                created.append(sys_file)
            cmd = pi.pi_argv(
                provider,
                model_id,
                effort,
                session_dir=sess_dir,
                session_id=new_sid,
                sys_file=sys_file if sys_rules else None,
                mcp=flags[0],
                extensions=exts,
                extra=extra_args,
            )
            guard_stopped(state, cur)
            gate_out = res_out.with_suffix(".pid")
            pgid = detach(cmd, res_out, b"", gate_out, local_env, fifo=fifo, cleanup=(fifo, sys_file))
            meta = {"session": new_sid, "pgid": pgid, "out": str(res_out), "fifo": str(fifo), "config": cfg}
            pi.write_meta(HOME, lane_id, meta)
            spawned = (meta, fifo, sys_file)
            alive = await pi.wait_registry(new_sid, res_out, pgid=pgid, stopped=lambda: stopped_reason(state, cur))
        else:
            res_out, fifo = Path(meta["out"]), Path(meta["fifo"])
        guard_stopped(state, cur)
        sid, pi_pid = str(alive["id"]), alive["pid"]
        has_off = head.get("resident") == str(res_out) and "offset" in head
        start_off = int(head["offset"]) if has_off else (res_out.stat().st_size if res_out.is_file() else 0)
        write_head(sid, pi_pid, meta.get("pgid"), res_out, str(fifo), start_off, model_id)
        ack = await pi.deliver_message(
            alive["deliver_socket"],
            session_id=sid,
            subject_id=f"{lane_id}:prompt",
            seq=seq(run_id),
            content=body.decode("utf-8"),
            deliver_as="follow_up",
            event_type="run.start",
            meta={"run": run_id, "lane": lane_id, "kind": "prompt"},
        )
        if ack.get("type") != "message.ack" or not ack.get("ok"):
            raise RuntimeError(str(ack.get("error") or "pi resident message.deliver failed"))
    except BaseException:
        if spawned is not None:
            smeta, sfifo, ssys = spawned
            await pi.terminate_resident(pi.read_registry(smeta["session"]), smeta)
            if pi.read_meta(HOME, lane_id).get("pgid") == smeta["pgid"]:
                pi.remove_meta(HOME, lane_id)
            created.extend((sfifo, ssys))
        for p in created:
            with suppress(OSError):
                p.unlink()
        raise
    if current is not None:
        SENT[data["about"]] = (run_id, current)
    return started_out(pi_pid, model_id, sid)


@executor("run.start")
async def start(id: str, effect: Effect, state: State) -> Outcome:
    data, stream = effect.data, HOME / "runs" / f"{id}.jsonl"
    gate, head, cur = stream.with_suffix(".pid"), header(stream)[0], state[data["run"]]
    started_before = (
        gate.exists()
        or bool(head.get("agent_id"))
        or (head.get("driver") == pi.DRIVER and pi.span_started(stream, data["run"]))
    )
    if not started_before and (not cur.open or reduce.task_stopped(state, cur)):
        extra = reduce.stopped_outcome(state, cur) or {"outcome": "stopped", "result": "stopped before start"}
        return "run.ended", data["run"], extra
    if not (started_before or head.get("workspace")) and spend.stopped(state, cur, time.time()):
        return "run.held", data["run"], dict(data)
    stream.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if data["role"] == JOB:
        return await start_job(id, data, state, stream, gate, head)
    role, profile = data["role"], PROFILES["role"][data["role"]]
    read = len(cur.inbox)
    bound = lane if isinstance(lane := state.subjects.get(data.get("lane") or ""), Lane) else None
    found: tuple[str, dict[str, Any]] | None = None
    try:
        sub = state.subjects.get(data["about"])
        effort = (sub.effort if isinstance(sub, Task) else None) or profile["effort"]
        fresh = (node := sub.needs.get("node") if isinstance(sub, Task) else None) == "review"
        resuming = not fresh and profile.get("resume", True)
        rules = await context.rules_for(bound.context) if bound and bound.context else ""
        if profile["host"] != "remote" and bound is not None and pi.is_resident(data["role"], profile, bound.model):
            return await start_pi_resident(data, state, stream, head, profile, bound, rules, effort, read)
        if profile["host"] == CURSOR:
            if not head.get("agent_id"):
                await remember_secrets()
                task, client = state[data["about"]], cursor_client()
                aid = None if fresh else (data.get("agent_id") or task.needs.get("agent_id"))
                if not aid and resuming and (r := warm_run(state, task.id, time.time(), cursor=True)):
                    aid = r.session
                inputs = prompt_inputs(state, data, False)
                text, env = (await asyncio.to_thread(prompt_body, state, data, *inputs)).decode(), None
                if aid:
                    note = "\n\n".join(filter(None, (worker_rules(data["role"]), text)))
                    guard_stopped(state, cur)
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
                    full = "\n\n".join(filter(None, (told(data["role"]), target.rules(), rules, text)))
                    model = {"id": profile["model"], "params": [{"id": "reasoning_effort", "value": effort}]}
                    named, slug = target.config.get("cursor_env"), task.repo.strip().lower()
                    res = await client.agent(want) if unstarted else None
                    if res is None:
                        cached, run_name = not named and slug in hosts.CURSOR_ENVS, f"change-{want[3:11]}"
                        env = {"type": "cloud", "name": named} if named else await client.environment(task.repo)
                        guard_stopped(state, cur)
                        try:
                            res = await client.create(full, model=model, env=env, name=run_name, agent_id=want)
                        except httpx.HTTPStatusError as err:
                            code, _ = hosts.cursor_error(err.response)
                            if not cached or not (err.response.status_code == 404 or code == "environment_not_found"):
                                raise
                            if hosts.CURSOR_ENVS.get(slug) == env:
                                hosts.CURSOR_ENVS.pop(slug, None)
                            env = await client.environment(task.repo)
                            guard_stopped(state, cur)
                            res = await client.create(full, model=model, env=env, name=run_name, agent_id=want)
                    aid, rid, url = res["agent"]["id"], res["run"]["id"], res["agent"].get("url")
                head = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:{aid}", "agent_id": aid}
                head |= {"run_id": rid, "url": url, "model": profile["model"]} | ({"env": env} if env else {})
                write_private(stream, json.dumps(head) + "\n")
            started = {"stream": str(stream), "pid": None, "host": head["host"], "model": head["model"], "read": read}
            return "run.started", data["run"], started
        sprite, step, owner = profile["host"] == "remote", "ccu-" + id.replace(".", "-"), role == "owner"
        picked = bound.model if bound and owner else None
        is_pi = pi.is_pi(role, profile, picked)
        local = {} if sprite else await environment(data["run"], role, verify=not gate.exists(), lane_model=picked)
        since = bound.curated if owner and bound else 0.0
        prior = warm_run(state, data["about"], time.time(), since=since) if resuming and not sprite else None
        resume, events_only, sent = prior.session if prior else None, False, None
        if owner and prior is not None:
            sent_run, prior_sent = SENT.get(data["about"], (None, {}))
            if sent_run == prior.id:
                events_only, sent = True, prior_sent
            else:
                resume = None
        current, body = await prepare_prompt(
            state, data, bound, events_only=events_only, prior_sent=sent, read_limit=read
        )
        root = not (bound and bound.parent)
        found = await kept(state, data["about"]) if sprite and not head and not fresh else None
        resume = found["session"] if found and not found["step"] else resume
        fork = live_session(state[data["fork"]]) if data.get("fork") else None
        argv, lead = command(role, resume, not sprite, picked, rules, root=root, fork=fork, effort=effort)
        if not sprite:
            head = {"type": "ccu.start", "host": "local"}
            head |= {"driver": pi.DRIVER} if is_pi else {}
            head |= {"model": profile["model"]} if codex.is_codex(profile["model"]) else {}
            head |= {"base": codex.token_usage(HOME / "codex", fork)} if fork else {}
        elif found:
            head = {"type": "ccu.start", "host": found["host"], "workspace": found["workspace"], "kept": True}
            head |= {"step": found["step"] or step} | ({"driver": pi.DRIVER} if is_pi else {})
        elif not head:
            head = await claim_box(step, **({"driver": pi.DRIVER} if is_pi else {}))
        if not gate.exists():
            guard_stopped(state, cur)
            write_private(stream, json.dumps(head) + "\n")
        repo_name = sub.repo if isinstance(sub, Task) else None
        wrun = hosts.latest_run(state, w) if isinstance(sub, Task) and fresh and (w := sub.needs.get("work")) else None
        ref = hosts.work_ref(sub, wrun.head if wrun else None, sprite) if isinstance(sub, Task) else None
        want_trees = head.get("host") == "local" and profile.get("checkout") and not gate.exists()
        trees = await checkouts(id, repo_name, ref) if want_trees else []
        if sprite:
            await keyed(head["host"])
            tree, baked = box_tree(repo_name)
            at = shell_path(tree) if tree else ""
            if not gate.exists() and not head.get("kept"):
                spec = tomllib.loads((HOME / "config.toml").read_text())["remote"].get("ccu", CCU)
                await output(*remote("step", head["host"]), "--", "uv", "tool", "install", "-q", "-p", "3.13", spec)
                await output(*remote("step", head["host"]), "--", "sh", "-c", identities()[0])
                if not baked or (ref and at):
                    prep = box_script(None, ref, repo_name)
                    prep = prep if baked else f"[ -d {at}/.git ] || ({prep})"
                    await output(*remote("step", head["host"]), "--", "sh", "-c", prep)
            extra = {"CCU_RUN": data["run"]} | ({"CCU_URL": effects.URL} if effects.URL else {}) | identities()[1]
            pi_env, env_file = {}, ""
            if is_pi and not gate.exists() and not (found and found["step"]):
                secrets = await pi_secrets(role, profile, picked)
                payload = pi.remote_prepare(role, profile, secrets=secrets, env_file=f"/dev/shm/{head['step']}.env")
                prep_cmd = (*remote("step", "--stdin", head["host"]), "--", "python3", "-c", pi.REMOTE_PREP)
                got = json.loads(await output(*prep_cmd, stdin=json.dumps(payload)))
                argv, lead = command(
                    role, resume, False, picked, rules, root=root, fork=fork, effort=effort, extensions=got["extensions"]
                )
                pi_env = PROFILES["pi"].get("env", {})
                extra |= {"PI_CODING_AGENT_DIR": got["agent_dir"], "PI_CODING_AGENT_SESSION_DIR": got["sess_dir"]}
                env_file = payload["env_file"]
            all_env = PROFILES["session"]["env"] | pi_env | profile.get("env", {}) | extra
            env = ["env", *(f"{k}={v}" for k, v in all_env.items())]
            load = f". {shlex.quote(env_file)}; rm -f {shlex.quote(env_file)}; " if env_file else ""
            if at:
                hooks = head_hooks(tree, f"refs/heads/ccu/{id}", base=not head.get("kept")) if node == "work" else None
                cmd = f'{hooks[0]}"$@"; rc=$?; {hooks[1]}exit "$rc"' if hooks else 'exec "$@"'
                argv = ["sh", "-c", f"cd {at}; {load}{cmd}", "_", *argv]
            elif load:
                argv = ["sh", "-c", f'{load}exec "$@"', "_", *argv]
            argv = [*remote("step", "--id", head["step"], "--stdin", head["host"]), "--", *env, *argv]
        roots = {var: repo.split("/")[1] for var, repo in PROFILES["session"]["roots"].items()}
        local |= {v: str(t) for v, n in roots.items() for t in trees if t.name == n}
        ref_out = f"refs/heads/ccu/{id}" if not repo_name or repo(repo_name).clone else ""
        rec = ref_out if node == "work" and trees else None
        if not gate.exists():
            guard_stopped(state, cur)
            if owner and current is not None:
                SENT[data["about"]] = (data["run"], current)
        pid = detach(argv, stream, lead + body, gate, None if sprite else local, trees, rec)
    except Exception as error:
        ws = {r.workspace for r in state.of(Run) if r.about == data["about"] and r.id != data["run"] and r.workspace}
        if "workspace" in head and head["workspace"] not in ws:
            await output(*remote("destroy", head["workspace"]))
        await cleanup_checkouts(id, gate)
        outcome = "lost" if found or head.get("workspace") in ws else "unstarted"
        held = quota_hold(str(error)) if profile["host"] == "remote" and not found and "workspace" not in head else {}
        return "run.ended", data["run"], {"outcome": outcome, "result": f"{type(error).__name__}: {error}"} | held
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])} if sprite else {}
    extra |= {"driver": pi.DRIVER} if is_pi else {}
    return "run.started", data["run"], {"stream": str(stream), "pid": pid, "host": head["host"], "read": read} | extra


def summary(event: Mapping[str, Any]) -> str | None:
    if event.get("type") == "item.completed":
        event = codex.Translator().translate(event)
    elif event.get("type") == "message_end":
        event = pi.Translator().translate(event)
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
    head, raw_events, _ = pi.span_lines(stream)
    tr, said = pi.Translator() if head.get("driver") == pi.DRIVER else codex.Translator(), []

    def note(text: str) -> None:
        if body := text.strip():
            head = body.splitlines()[0][:120]
            extra = {"output": body[:4000]} if "\n" in body or len(body) > 120 else {}
            row = {"id": (id := f"note-{len(calls)}"), "tool": "note", "description": head, "title": head, "ok": True}
            calls[id] = row | extra

    for e in (tr.translate(raw) for raw in raw_events):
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
    tokens = {f"{model}/{kind}": count for kind, field in USAGE.items() if (count := usage.get(field, 0))}
    return hosts.price(model, usage, PRICES), tokens


def spent(paid: Mapping[str, tuple[float, dict[str, int]]]) -> dict[str, Any]:
    tokens: Counter[str] = Counter()
    for _, counts in paid.values():
        tokens.update(counts)
    last = list(paid.values())[-1][1] if paid else {}
    ctx = sum(v for k, v in last.items() if not k.endswith("/output"))
    return {"dollars": sum(dollars for dollars, _ in paid.values()), "tokens": dict(tokens), "context": ctx}


def silent(stream: Path) -> str | None:
    head, events, _ = pi.span_lines(stream)
    meta = ("ccu.exit", "ccu.head")
    if head.get("kept") or any(ev.get("type") not in meta for ev in events[1:]):
        return None
    err = Path(head["resident"]).with_suffix(".log") if head.get("resident") else stream.with_suffix(".log")
    said = err.read_text(errors="replace") if err.is_file() else ""
    return (said.strip().splitlines() or ["it wrote nothing"])[-1][:300]


def ending(
    result: Mapping[str, Any] | None,
    code: int | None,
    offset: int,
    why: str | None = None,
    stream: Path | None = None,
    *,
    paid: Mapping[str, tuple[float, dict[str, int]]] | None = None,
    head: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if result is None:
        if code is not None and stream and (never := silent(stream)):
            return {"outcome": "unstarted", "offset": offset, "result": f"unstarted: {never}"}
        out: dict[str, Any] = {"outcome": "lost", "offset": offset} | ({"result": why} if why else {})
        if head and head.get("driver") == pi.DRIVER:
            out |= (spent(paid) | {"scoped": True}) if paid else {}
            out |= {k: v for k in ("session", "model") if (v := head.get(k))}
        return out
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
    out |= ({"context": last["input_tokens"]} if last else {}) | ({"scoped": True} if result.get("scoped") else {})
    text = result.get("result") or (why if code is None else None)
    return out | {"session": sid, "result": text, "offset": offset}


def review_verdict(stream: Path, end: int) -> str | None:
    head, events, _ = pi.span_lines(stream, limit=end)
    tr = pi.Translator() if head.get("driver") == pi.DRIVER else codex.Translator()
    translated = [tr.translate(raw) for raw in events]
    for ev in reversed(translated):
        if ev.get("type") != "assistant" or ev.get("parent_tool_use_id") or ev.get("isSidechain") or ev.get("isMeta"):
            continue
        if not isinstance(msg := ev.get("message"), Mapping) or msg.get("role", "assistant") != "assistant":
            continue
        blocks = msg.get("content") if isinstance(msg.get("content"), list) else ()
        texts = (b.get("text") for b in blocks if isinstance(b, Mapping) and b.get("type") == "text")
        if drive.verdict_marked(body := "\n".join(t for t in texts if isinstance(t, str)).strip()):
            ok, _, fails = drive.evaluate_verdict(None, body)
            return body if ok or fails[0]["status"] == "failed" else None
    return None


def ended_from(run: Run, info: Spool, stream: Path | None = None) -> Outcome | None:
    head, _, result, exited, _, paid, size, _ = info
    if exited is None:
        return None
    STEERING.pop(run.id, None)
    out = ending(result, exited["code"], size, exited.get("why"), stream, paid=paid, head=head)
    out |= {"context": spent(paid)["context"]} if result and paid else {}
    out |= {"head": h} if out["outcome"] != "unstarted" and (h := exited.get("head")) else {}
    out |= {"consumed": c} if (c := exited.get("consumed")) else {}
    review = out["outcome"] == "ok" and (run.role == "review" or run.about.endswith(".review"))
    if review and stream and not drive.verdict_marked(out["result"]) and (picked := review_verdict(stream, size)):
        out["result"] = picked
    return "run.ended", run.id, out


async def cursor_paid(client: CursorCloud, head: Mapping[str, Any], rid: str | None) -> dict[str, Any]:
    (u, usd, scoped), model = await client.usage_scoped(aid := head["agent_id"], rid), head.get("model") or CURSOR
    ci, co, cr, cw = (u.get(k, 0) for k in ("inputTokens", "outputTokens", "cacheReadTokens", "cacheWriteTokens"))
    mu = {"inputTokens": ci, "outputTokens": co, "cacheReadInputTokens": cr, "cacheCreationInputTokens": cw}
    return {"total_cost_usd": usd, "modelUsage": {model: mu | {"costUSD": usd}}, "session_id": aid, "scoped": scoped}


async def cursor_head(repo_name: str, git: Any) -> str | None:
    branches = git.get("branches") if isinstance(git, Mapping) else None
    if not isinstance(branches, list) or len(branches) != 1 or not isinstance(entry := branches[0], Mapping):
        return None
    if (rurl := entry.get("repoUrl")) and hosts.repo_key(str(rurl)) != hosts.repo_key(f"github.com/{repo_name}"):
        return None
    if not (branch := str(entry.get("branch") or "").strip().removeprefix("refs/heads/")):
        return None
    ref, clone = f"refs/heads/{branch}", repo(repo_name).clone
    at, url = (("-C", str(clone)), "origin") if clone else ((), f"{PUBLIC_GIT}/{repo_name}.git")
    code, said = await spawned("git", *at, "ls-remote", "--heads", "--", url, ref, stdin="")
    return None if code else next((p[0] for ln in said.splitlines() if (p := ln.split("\t", 1))[1:] == [ref]), None)


async def cursor_settle(
    client: CursorCloud, path: Path, head: Mapping[str, Any], run: Run, state: State | None = None, **kw: Any
) -> Outcome:
    aid, rid, status, res = head["agent_id"], head.get("run_id"), kw.get("status"), kw.get("result")
    info: Mapping[str, Any] = {}
    if status is None or (res is None and status == "FINISHED"):
        try:
            info = await client.status(aid, rid)
        except httpx.HTTPStatusError as err:
            if err.response.status_code != 404:
                raise
            return closed(path, run.id, kw.get("found"), why=f"lost: cursor agent {aid} is gone (404)")
        status, res = info.get("status", status or ""), info.get("result") if res is None else res
        if status not in TERMINAL:
            return "run.alive", run.id, {"progress": kw.get("progress") or status}
    if done := ended_from(run, inspect_stream(path), path):
        return done
    code = 0 if status == "FINISHED" else 1 if status == "ERROR" else None
    why = None if code is not None else (res or f"lost: cursor run {rid or aid} ended with status {status}")
    task = state.subjects.get(run.about) if state is not None else None
    repo_name = task.repo if isinstance(task, Task) and task.needs.get("node") == "work" else None
    sha = await cursor_head(repo_name, kw.get("git") or info.get("git")) if repo_name and code == 0 else None
    rec = {"type": "result", "subtype": "success" if code == 0 else "error", "is_error": code != 0}
    rec |= {"result": res or why} | await cursor_paid(client, head, rid)
    hline = f"{json.dumps({'type': 'ccu.head', 'head': sha})}\n" if sha else ""
    exit_line = json.dumps({"type": "ccu.exit", "code": code, "why": why}) if why else EXIT + f"{json.dumps(code)}}}"
    write_private(path, json.dumps(rec) + "\n" + hline + exit_line + "\n", "a")
    return "run.ended", run.id, ending(rec, code, path.stat().st_size, why) | ({"head": sha} if sha else {})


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


async def step_state(box_host: str, step: str) -> tuple[str, str]:
    argv = [*remote("step", box_host), "--", "python3", "-c", STEP_PROBE, step]
    try:
        said = (await asyncio.wait_for(output(*argv), 30.0)).decode()
    except Exception as error:
        return "unknown", f"{type(error).__name__}: {error}"
    lines = [line.strip() for line in said.splitlines() if line.strip().startswith("ccu.step:")]
    if not lines:
        return "unknown", f"unexpected probe output: {said.strip()[:120] or 'empty'}"
    _, kind, *rest = lines[-1].split(":", 2)
    detail = rest[0] if rest else ""
    return (kind, detail) if kind in ("running", "ended") else ("unknown", detail or "unknown")


async def kept(state: State, about: str) -> dict[str, Any] | None:
    ended = [r for r in state.of(Run) if r.about == about and r.finished and r.role != "judge" and r.workspace]
    last = max(ended, key=lambda r: r.finished, default=None)
    if not (last and last.outcome == "lost" and last.host and last.stream and last.released is not True):
        return None
    with suppress(Exception):
        if not any(w.get("name") == last.workspace for w in await box_workspaces()):
            return None
    if not (step := header(stream := Path(last.stream))[0].get("step")):
        return None
    at = {"host": last.host, "workspace": last.workspace, "step": step, "session": None}
    if (st := await step_state(last.host, step))[0] != "ended" or st[1] == "0":
        return at
    evs = (parse_json(line) for line in stream.read_bytes().splitlines())
    sids = (e.get("session_id") or (e.get("id") if e.get("type") == "session" else None) for e in evs)
    session = next((s for s in sids if isinstance(s, str) and s), None)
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
        return closed(stream, run.id, info[2], why=why, paid=info[5], head=info[0])

    async def follow(self, run: Run, stream: Path, head: dict[str, Any], offset: int, state: State) -> Outcome | None:
        with open(stream, "rb") as spool, watched(spool) as wake:
            return await appended(spool, run, offset, wake, head=head)

    async def stop(self, run: Run, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any] | None:
        if await ours(run.pid, stream):
            with suppress(ProcessLookupError):
                os.killpg(run.pid, signal.SIGTERM)

    async def release(self, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any]:
        return {"host": head.get("host"), "workspace": head.get("workspace")}


def pushed(host: str, said: bytes) -> None:
    reply = json.loads(said or b"{}") or {}
    if missing := reply.get("missing"):
        raise RuntimeError(f"{host} missing required keys: {', '.join(sorted(missing))}")
    expiry = datetime.fromisoformat(at).timestamp() if (at := reply.get("expires")) else math.inf
    KEYS[host] = max(expiry, time.time() + RENEW + 60)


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

    async def follow(self, run: Run, stream: Path, head: dict[str, Any], offset: int, state: State) -> Outcome | None:
        renew(host := head.get("host") or run.host, only := scope(head))
        tok = PROGRESS.set(lambda r, d: (renew(host, only), emit(r, d))[1]) if (emit := PROGRESS.get()) else None
        try:
            return await super().follow(run, stream, head, offset, state)
        finally:
            if tok is not None:
                PROGRESS.reset(tok)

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
            argv = remote("step", "attach", head["host"], head["step"], "--offset", str(size - skip))
            return "run.alive", run.id, {"pid": detach(argv, stream, b"", gate)} | step

        task = ATTACHING[run.id] = asyncio.create_task(reattach())
        task.add_done_callback(lambda _: ATTACHING.pop(run.id, None))
        return await asyncio.shield(task)

    async def release(self, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any]:
        workspace = head.get("workspace")
        shared = reduce.workspace_held(state, workspace)
        if workspace and not shared:
            try:
                await output(*remote("destroy", workspace))
            except RuntimeError:
                if any(w["name"] == workspace for w in await box_workspaces()):
                    raise
        return {"host": head.get("host"), "workspace": workspace} | ({"shared": True} if shared else {})


class CursorHost(Host):
    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        return await cursor_settle(cursor_client(), stream, info[0], run, state, progress=info[4], found=info[2])

    async def follow(self, run: Run, stream: Path, head: dict[str, Any], offset: int, state: State) -> Outcome | None:
        seen: set[str] = set()
        if done := ended_from(run, info := inspect_stream(stream, seen=seen), stream):
            return done
        aid, client, loop = head["agent_id"], cursor_client(), asyncio.get_running_loop()
        emit, reported, prog, last_id = PROGRESS.get(), run.progress, info[4], info[7]
        since, waited, delay, cooldown, term = loop.time(), 0.0, 1.0, 0.0, {}
        while True:
            saw, tried, opened = False, False, loop.time()
            try:
                if not term and cooldown <= 0:
                    tried = True
                    async with aclosing(client.stream(aid, last_event_id=last_id)) as it:
                        pending: asyncio.Task[hosts.SSE] | None = None
                        unreported, batch = False, opened
                        try:
                            while True:
                                window = min(STEP, ALIVE) if prog and prog != reported else ALIVE
                                due = None if not unreported else batch + window - loop.time()
                                if due is None or due > 0:
                                    pending = pending or asyncio.create_task(anext(it))
                                    done, _ = await asyncio.wait({pending}, timeout=due)
                                else:
                                    done = set()
                                if not done:
                                    step = {"progress": prog} if prog and prog != reported else {}
                                    if emit is not None and not emit(run.id, step):
                                        return None
                                    reported, unreported = prog or reported, False
                                    continue
                                task, pending = pending, None
                                try:
                                    eid, kind, data = task.result()
                                except StopAsyncIteration:
                                    break
                                if kind == "done":
                                    break
                                if eid and eid in seen:
                                    continue
                                entry = {"type": f"cursor.{kind}", **({"event_id": eid} if eid else {}), **data}
                                write_private(stream, json.dumps(entry) + "\n", "a")
                                if eid:
                                    seen.add(eid)
                                batch = batch if unreported else loop.time()
                                saw, unreported, prog, last_id = True, True, summary(entry) or prog, eid or last_id
                                if (kind == "status" and data.get("status") in TERMINAL) or kind in ("result", "error"):
                                    st = "ERROR" if kind == "error" else data.get("status", "FINISHED")
                                    err_txt = data.get("message") or data.get("code")
                                    term = {"status": st, "result": err_txt if kind == "error" else data.get("text")}
                                    term |= {"git": data["git"]} if kind == "result" and "git" in data else {}
                                    break
                        finally:
                            if pending is not None:
                                pending.cancel()
                                with suppress(BaseException):
                                    await pending
            except httpx.HTTPError as e:
                if isinstance(e, httpx.HTTPStatusError) and e.response.status_code == 429:
                    cooldown = max(cooldown, retry_after(e.response.headers.get("retry-after")) or 0.0)
            if saw or (tried and loop.time() - opened >= ALIVE):
                since, waited, delay = loop.time(), 0.0, 1.0
            reset = False
            try:
                res = await cursor_settle(client, stream, head, run, state, **(term or {"progress": prog}))
            except httpx.HTTPError as e:
                st = e.response if isinstance(e, httpx.HTTPStatusError) else None
                c = st.status_code if st is not None else 500
                if c == 429 and st is not None and (ra := retry_after(st.headers.get("retry-after"))) and ra > 0:
                    cooldown, step, reset = max(cooldown, ra), ra, True
                elif (left := ALIVE - max(loop.time() - since, waited)) <= 0 or (c < 500 and c not in (408, 429)):
                    raise
                else:
                    step = min(delay, left)
            else:
                if res[0] == "run.ended":
                    return res
                left = ALIVE - max(loop.time() - since, waited)
                if saw or left <= 0 or cooldown > 0:
                    p = res[2].get("progress")
                    if emit is not None and not emit(run.id, {"progress": p} if p and p != reported else {}):
                        return None
                    reported = p or reported
                if saw:
                    continue
                if cooldown > 0 or left <= 0:
                    step, reset = (min(ALIVE, cooldown) if cooldown > 0 else delay), True
                else:
                    step = min(delay, left)
            t0 = loop.time()
            await effects.wait(step)
            cooldown = max(0.0, cooldown - max(loop.time() - t0, step))
            if reset:
                since, waited = loop.time(), 0.0
            else:
                waited, delay = waited + step, min(delay * 2, ALIVE)
            if done := ended_from(run, inspect_stream(stream), stream):
                return done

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


class PiHost(Host):
    async def follow(
        self, run: Run, stream: Path, head: Mapping[str, Any], offset: int, state: State
    ) -> Outcome | None:
        if done := ended_from(run, info := inspect_stream(stream), stream):
            return done
        res_out = Path(head["resident"])
        if not res_out.is_file():
            return await self.probe(run, stream, info, run.id, state)
        start_at = int(head.get("offset", 0))
        with res_out.open("rb") as spool, watched(spool) as wake:
            return await appended(spool, run, offset, wake, head=head, stream=stream, start_at=start_at)

    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        if done := ended_from(run, inspect_stream(stream), stream):
            return done
        head = info[0]
        sid = str(head.get("session") or run.session or "")
        reg = pi.read_registry(sid)
        if reg and pi.entry_alive(reg):
            ping = await pi.health_ping(reg["deliver_socket"], timeout=5.0)
            if ping.get("ok") and not ping.get("idle"):
                pid = reg.get("pid") or run.pid
                out: dict[str, Any] = {"pid": pid} if pid != run.pid else {}
                return "run.alive", run.id, out | ({"progress": info[4]} if info[4] else {})
            if done := ended_from(run, inspect_stream(stream), stream):
                return done
            if ping.get("ok") and ping.get("idle"):
                why = f"lost: resident pi for {run.lane or run.id} went idle without settling"
                return closed(stream, run.id, info[2], why=why, paid=info[5], head=head)
        if sid:
            pi.remove_stale_registry(sid)
        why = f"lost: resident pi for {run.lane or run.id} is gone"
        return closed(stream, run.id, info[2], why=why, paid=info[5], head=head)

    async def stop(self, run: Run, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any] | None:
        lane_id = str(head.get("lane") or run.lane or "")
        sid = str(head.get("session") or run.session or "")
        if reduce.lane_stopped(state, lane_id or None):
            meta = pi.read_meta(HOME, lane_id) if lane_id else {}
            await pi.terminate_resident(pi.read_registry(sid), meta)
            if lane_id:
                pi.remove_meta(HOME, lane_id)
            return None
        if fifo := head.get("fifo"):
            pi.fifo_write(fifo, {"id": f"abort-{run.id}", "type": "abort"})
        return None


LOCAL_HOST, BOX_HOST, CURSOR_HOST, PI_HOST = Host(), BoxHost(), CursorHost(), PiHost()


def host_driver(head: Mapping[str, Any]) -> Host:
    if head.get("driver") == pi.DRIVER and "resident" in head:
        return PI_HOST
    return CURSOR_HOST if head.get("driver") == CURSOR else BOX_HOST if "step" in head else LOCAL_HOST


@executor("run.follow")
async def follow(id: str, effect: Effect, state: State) -> Outcome | None:
    run, path = state[(d := effect.data)["run"]], Path(d["stream"])
    return await host_driver(head := header(path)[0]).follow(run, path, head, d["offset"], state)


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


async def appended(
    spool: BinaryIO,
    run: Run,
    offset: int,
    wake: Callable[[], Awaitable[None]],
    *,
    head: Mapping[str, Any] | None = None,
    stream: Path | None = None,
    start_at: int = 0,
) -> Outcome | None:
    is_pi = (h := head or {}).get("driver") == pi.DRIVER
    loop, tr, paid = asyncio.get_running_loop(), pi.Translator() if is_pi else codex.Translator(), {}
    emit, reported, since, start = PROGRESS.get(), run.progress, loop.time(), max(offset, start_at)
    pos, held, resident = start_at, b"", is_pi and isinstance(h.get("resident"), str)
    result = at = exited = progress = None
    consumed, sent_consumed = set(), set(run.inbox[: run.read])
    if head:
        tr.translate(head)
    spool.seek(start_at)
    while True:
        *lines, held = (held + spool.read()).split(b"\n")
        for line in lines:
            pos += len(line) + 1
            raw_ev = parse_json(line.removesuffix(b"\r"))
            if resident and (s := pi.consumed_seq(raw_ev, run.id)) is not None:
                consumed.add(s)
            event = tr.translate(raw_ev)
            if event.get("type") == "assistant" and event["message"].get("usage"):
                paid[event["message"].get("id")] = cost(event["message"])
            match event.get("type"):
                case "result":
                    result = event
                    if resident:
                        exited = {"type": "ccu.exit", "code": 1 if event.get("is_error") else 0}
                        break
                case "ccu.head":
                    at = event.get("head")
                case "ccu.exit":
                    exited = event
                    if resident:
                        break
                case _ if pos > start:
                    progress = summary(event) or progress
        if not exited and resident and stream is not None:
            tail = pi.span_lines(stream)[1]
            if tail and tail[-1].get("type") == "ccu.exit":
                exited = tail[-1]
        if exited:
            ex = dict({"head": at} | exited if at else exited)
            if consumed:
                ex["consumed"] = sorted(consumed)
            if done := ended_from(run, (h, 0, result, ex, None, paid, pos, None), stream or Path(spool.name)):
                return done
        fresh_consumed = consumed - sent_consumed
        dirty = bool(fresh_consumed) or (bool(progress) and progress != reported)
        window = min(STEP, ALIVE) if dirty else ALIVE
        try:
            idle_now = result or (pos <= start and not fresh_consumed)
            if (due := None if idle_now else since + window - loop.time()) is not None and due <= 0:
                raise TimeoutError
            await asyncio.wait_for(wake(), due)
        except TimeoutError:
            step = ({"progress": progress} if progress and progress != reported else {}) | (
                {"consumed": sorted(consumed)} if fresh_consumed else {}
            )
            if emit is None:
                return "run.alive", run.id, {"offset": pos, **spent(paid)} | step
            if not emit(run.id, spent(paid) | step):
                return None
            sent_consumed |= consumed
            since, start, reported, progress = loop.time(), pos, progress or reported, None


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


def inspect_stream(stream: Path, *, seen: set[str] | None = None) -> Spool:
    if not stream.is_file():
        return {}, 0, None, None, None, {}, 0, None
    raw = stream.read_bytes()
    first, sep, rest = raw.partition(b"\n")
    head = parse_json(first) if sep else {}
    skip, is_pi = len(first) + 1 if sep else len(raw), head.get("driver") == pi.DRIVER
    if resident := is_pi and isinstance(head.get("resident"), str):
        _, raw_events, size = pi.span_lines(stream, head=head, rest=rest)
    elif sep:
        raw_events, size = [head, *(parse_json(line) for line in rest.splitlines())], len(raw)
    else:
        raw_events, size = [parse_json(line) for line in raw.splitlines()], len(raw)
    tr, consumed = pi.Translator() if is_pi else codex.Translator(), set()
    run_id = str(head.get("run") or "") if is_pi else ""
    events = []
    for ev in raw_events:
        if run_id and (s := pi.consumed_seq(ev, run_id)) is not None:
            consumed.add(s)
        events.append(tr.translate(ev))
    rev = list(reversed(events))
    result = next((e for e in rev if e.get("type") == "result"), None)
    exited = next((e for e in rev if e.get("type") == "ccu.exit"), None)
    if exited is None and resident and result is not None:
        exited = {"type": "ccu.exit", "code": 1 if result.get("is_error") else 0}
    if exited is not None:
        exited = dict(exited)
        if at := next((e.get("head") for e in rev if e.get("type") == "ccu.head"), None):
            exited = {"head": at} | exited
        if consumed:
            exited["consumed"] = sorted(consumed)
    progress = next((s for s in map(summary, rev) if s), None)
    paid = {m.get("id"): cost(m) for e in events if e.get("type") == "assistant" and (m := e["message"]).get("usage")}
    ids = [eid for e in events if (eid := e.get("event_id"))]
    if seen is not None:
        seen.update(ids)
    return head, skip, result, exited, progress, paid, size, ids[-1] if ids else None


@executor("run.stop")
async def stop(id: str, effect: Effect, state: State) -> Outcome:
    run = state[effect.data["run"]]
    extra = reduce.stopped_outcome(state, run) or {"result": "stopped: no heartbeat through its checks"}
    if not run.stream:
        return "run.ended", run.id, {"outcome": "lost", **extra}
    stream, info = (p := Path(run.stream)), inspect_stream(p)
    head, _, found, _, _, paid, _, _ = info
    res = await host_driver(head).stop(run, stream, head, state) or found
    kind, subject, data = closed(stream, run.id, res, why=extra["result"], paid=paid, head=head)
    return kind, subject, {**data, **extra}


async def ours(pid: int | None, stream: Path) -> bool:
    gates = [g for g in stream.parent.glob(f"{stream.stem}*.pid") if read_pid(g) == pid] if living(pid) else []
    if not gates:
        return False
    code, shown = await spawned("ps", "-ww", "-o", "command=", "-p", str(pid))
    return not code and any(str(g) in shown for g in gates)


def closed(
    stream: Path,
    run: str,
    result: dict[str, Any] | None,
    *,
    why: str | None = None,
    paid: Mapping[str, tuple[float, dict[str, int]]] | None = None,
    head: Mapping[str, Any] | None = None,
) -> Outcome:
    STEERING.pop(run, None)
    line = json.dumps({"type": "ccu.exit", "code": None, "why": why}) if why else EXIT + "null}"
    write_private(stream, line + "\n", "a")
    return "run.ended", run, ending(result, None, stream.stat().st_size, why, paid=paid, head=head)


@executor("run.check")
async def check(id: str, effect: Effect, state: State) -> Outcome:
    run: Run = state[effect.data["run"]]
    if not run.stream:
        return "run.ended", run.id, {"outcome": "lost", "result": "lost: run has no stream"}
    info = inspect_stream(stream := Path(run.stream))
    return ended_from(run, info, stream) or await host_driver(info[0]).probe(run, stream, info, id, state)


@executor("run.steer")
async def steer_run(id: str, effect: Effect, state: State) -> Outcome | None:
    run = state.subjects.get(effect.data["run"])
    if not isinstance(run, Run) or not run.open or not run.stream:
        return None
    async with STEERING.setdefault(run.id, asyncio.Lock()):
        info = inspect_stream(Path(run.stream))
        if info[3] is not None or not (pending := list(run.inbox[run.read :])):
            return None
        sid = str(info[0].get("session") or run.session or "")
        reg = pi.read_registry(sid)
        if not reg or not pi.entry_alive(reg):
            return None
        ping = await pi.health_ping(reg["deliver_socket"], timeout=5.0)
        if not ping.get("ok") or ping.get("idle"):
            return None
        events = {ev["seq"]: ev for ev in load_events(state, pending)}
        now = spend.clock(state, time.time(), "%a %b %-d, %-I:%M %p %Z")
        for s in pending:
            if (ev := events.get(s)) is None:
                break
            mode = "steer" if s in run.wakes else "follow_up"
            payload = json.dumps({"now": now, "events": [ev]}, default=sorted)
            ack = await pi.deliver_message(
                reg["deliver_socket"],
                session_id=sid,
                subject_id=f"{run.id}:inbox",
                seq=s,
                content=payload,
                deliver_as=mode,
                event_type=mode,
                meta={"run": run.id, "seq": str(s)},
            )
            if ack.get("type") != "message.ack" or not ack.get("ok") or ack.get("idle"):
                break
        return None


@executor("lane.stop")
async def stop_lane_resident(id: str, effect: Effect, state: State) -> Outcome | None:
    lane_id = str(effect.data.get("lane") or "")
    meta = pi.read_meta(HOME, lane_id) if lane_id else {}
    sid = effect.data.get("session") or meta.get("session")
    await pi.terminate_resident(pi.read_registry(str(sid)) if sid else None, meta)
    if lane_id:
        pi.remove_meta(HOME, lane_id)
    return None
