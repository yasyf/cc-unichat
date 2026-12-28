from __future__ import annotations

import asyncio
import hashlib
import json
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
from contextlib import closing, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import asdict
from datetime import datetime
from functools import partial
from itertools import groupby
from pathlib import Path
from typing import Any, BinaryIO

from . import codex, config, context, drive, effects, hosts, pi, reduce, spend
from .changes import CHANGE_ID, NO_CLONE, PRE_PUSH, REPOS, Approval, Change, identities, push_guard, repo, spawned
from .effects import HOME, Outcome, executor
from .hosts import BOX, JOB, PROFILES, lane_caps, parse_json, seq
from .log import Log
from .model import Ask, Decision, Effect, Event, Hold, Lane, Post, Record, Ruling, Run, State, Subject, Task
from .pages import AskSummary, ask_activity, ask_status, ask_summaries, deliverable_items, runs_by, slotless
from .speak import ROLES, flat, system, told

WARM, ALIVE, STEP, EXIT, PRICES = 240.0, 30.0, 2.0, '{"type":"ccu.exit","code":', PROFILES["prices"]
SENT: dict[str, tuple[str, dict[str, Any]]] = {}
REFRESHING: dict[Path, asyncio.Lock] = {}
STEP_TTL, WATCH_LIMIT = "24h", 16 * 1024 * 1024
JOB_KEYS = ("github", "github_app")
REMOTE_CONFIG_TTL, REMOTE_CONFIG_TIMEOUT = 300.0, 30.0
STEERING: dict[str, asyncio.Lock] = {}
PROGRESS: ContextVar[Callable[[str, Mapping[str, Any]], bool] | None] = ContextVar("progress", default=None)
CURRENT: ContextVar[Callable[[], State] | None] = ContextVar("current", default=None)
EMIT: ContextVar[Callable[[str, str, Mapping[str, Any]], Any] | None] = ContextVar("emit", default=None)
DRIVE: ContextVar[str | None] = ContextVar("drive", default=None)
CCU, DROP = "git+https://github.com/yasyf/cc-unichat.git", frozenset("tokens dollars session offset".split())
USAGE = {"input": "input_tokens", "output": "output_tokens", "cache_read": "cache_read_input_tokens"}
USAGE |= {"cache_write": "cache_creation_input_tokens"}
LANE_QUIET = frozenset("pending held run wait asks session driver".split())
TASK_QUIET = frozenset("criteria spec pending shared_work".split())
ITEM_QUIET, RUN_QUIET = frozenset({"wait"}), frozenset({"wait", "dollars"})
ROW_FIELDS = tuple("id kind role status outcome title words head ready queued checks".split())
PLUGIN = Path(__file__).with_name("plugin")
MAC_GIT = "/usr/bin/git"
GUARD_HINT = "install or select Git 2.54+ (on macOS, check PATH, /usr/bin/git, and xcode-select)"
PRIVATE = partial(os.open, mode=0o600)
PUBLIC_GIT = "https://github.com"
PUBLIC_ENV = (
    "PATH TMPDIR SSL_CERT_FILE SSL_CERT_DIR CURL_CA_BUNDLE LANG LC_ALL LC_CTYPE "
    "HTTP_PROXY HTTPS_PROXY NO_PROXY http_proxy https_proxy no_proxy"
).split()
Spool = tuple[Mapping[str, Any], int, Any, Any, str | None, dict[Any, tuple[float, dict[str, int]]], int]


def warm_run(state: State, about: str, now: float, *, since: float = 0.0) -> Run | None:
    ended = [r for r in state.of(Run) if r.about == about and r.finished]
    r = max(ended, key=lambda run: run.finished, default=None)
    window = codex.WARM if r and codex.is_codex(r.model or "") else WARM
    ok = r and r.outcome == "ok" and r.session and now - r.finished < window and (r.started or 0.0) >= since
    return r if ok else None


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
    summaries, is_task = ask_summaries(state, runs_by(state)), isinstance(subject, Task)
    shown = [s for s in work if isinstance(s, Change) and s.repo == subject.repo] if isinstance(subject, Task) else work
    rows = [open_row(state, s, live, summaries) for s in shown if s.id not in seen and not isinstance(s, Task | Run)]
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
    out |= {"open": rows} | ({} if is_task else {"tasks": told, "runs": slim}) | ({"holds": holds} if holds else {})
    out |= {"caps": lane_caps(state, subject)} if is_lane else {}
    n = subject.needs if isinstance(subject, Task) else {}
    tries = [r for r in state.of(Run) if r.about == about and r.finished is not None] if is_task else []
    earlier = [{"run": r.id, "outcome": r.outcome, "result": r.result, "progress": r.progress} for r in tries]
    ev = hosts.dep_evidence(state, subject) if is_task else []
    out |= ({"earlier_runs": earlier} if tries else {}) | ({"evidence": ev} if ev else {})
    if any(e.get("kind") == "task" and "result" not in e for e in ev):
        out["evidence_read"] = (
            "Dependency results were omitted to stay within the prompt limit; read any run's full result (`run`, "
            "`gate_run`, or check `run`) with `ccu show <run> --json` (or `ccu show <id> --json` when a run is null)."
        )
    if n.get("node") == "work":
        out["result"] = (
            "Your final message is the item result: include the deliverable itself,"
            " never a pointer to a file on your machine."
        )
        out |= {"work": sw} if (sw := n.get("shared_work")) else {}
        out |= {"criteria": list(crit)} if (crit := n.get("criteria")) else {}
        if chks := [
            {"id": c.needs.get("check_id", c.id), "command": c.needs["command"], "host": c.needs.get("host", BOX)}
            for c in reduce.child_nodes(state, subject)
            if c.needs.get("node") == "check" and "command" in c.needs
        ]:
            out["checks"] = chks
    if n.get("failures") or n.get("history"):
        out["rework"] = {"round": (r := n.get("reworks", 0)), "reworks": r, "max_rework": n.get("max_rework", 2)}
        out["rework"] |= {k: list(n.get(k) or ()) for k in ("failures", "history")}
    out |= {"rulings": [{"id": r.id, "words": r.words, "scope": r.scope} for r in applying]}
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


def role_rules(role: str, project_rules: str = "", *, repo: str | None = None) -> str:
    from .cli import usage

    profile = PROFILES["role"][role]
    lead = system(role) if role in ROLES else "\n\n".join([*map(config.text, profile.get("voice", ())), told(role)])
    lead = f"{lead}\n\n{config.text('roles/running.md')}" if role == "owner" else lead
    verbs = profile.get("verbs", ["show", "problem", "tell"])
    lead = f"{lead}\n\n<usage>\n{usage() if role == 'owner' else usage(*verbs)}\n</usage>"
    return "\n\n".join(filter(None, (lead, *(r.rules() for n, r in REPOS.items() if repo in (None, n)), project_rules)))


def command(
    role: str,
    resume: str | None,
    local: bool,
    model: str | None = None,
    project_rules: str = "",
    root: bool = True,
    fork: str | None = None,
    effort: str | None = None,
    task_model: str | None = None,
    repo: str | None = None,
) -> tuple[list[str], bytes]:
    if fork is not None:
        base = command("owner", None, local, model, project_rules, root=root, effort=effort)[0][:-1]
        return [*base, "-c", codex.gate(PROFILES["role"][role]["verbs"]), "--ephemeral", "fork", fork, "-"], b""
    session, profile = PROFILES["session"], PROFILES["role"][role]
    rules = role_rules(role, project_rules, repo=repo)
    effort = effort or profile["effort"]
    if pi.is_pi(role, profile, model, task_model=task_model):
        pi.resolve_profile(role, profile)
        (prov, mod), extra = pi.resolve_model(role, profile, model, task_model=task_model), profile.get("args", ())
        mcp = pi.mcp_flags(profile, local=local)[0]
        ad = HOME / "pi" / "agents" / role if local else f"{pi.REMOTE_HOME}/agents/{role}"
        sd = HOME / "pi" / "sessions" if local else f"{pi.REMOTE_HOME}/sessions"
        return pi.argv(
            prov, mod, effort, rules, agent_dir=ad, session_dir=sd, resume=resume, mcp=mcp, extra=extra, local=local
        )
    if codex.is_codex(picked := task_model or profile["model"]):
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


async def pi_secrets(
    role: str, profile: Mapping[str, Any], lane_model: str | None, *, task_model: str | None = None
) -> dict[str, str]:
    await remember_secrets()
    prov = pi.resolve_model(role, profile, lane_model, task_model=task_model)[0]
    allow = set(re.findall(r"\$\{([A-Za-z_]\w*)(?::?-[^}]*)?\}", json.dumps(profile.get("mcp", {}))))
    allow |= {"openai": {"OPENAI_API_KEY"}, "google": {"GEMINI_API_KEY"}}.get(prov, set())
    names = (config.settings()["secrets"].keys() | allow) - config.kept() - ({"OPENAI_API_KEY", "EXA_API_KEY"} - allow)
    out = {k: v for k in sorted(names) if (v := os.environ.get(k))}
    return out | (await anthropic_key() if prov == "anthropic" else {})


async def environment(
    run: str,
    role: str,
    *,
    verify: bool = False,
    lane_model: str | None = None,
    task_model: str | None = None,
) -> dict[str, str]:
    session, profile = PROFILES["session"], PROFILES["role"][role]
    is_pi = pi.is_pi(role, profile, lane_model, task_model=task_model)
    is_codex = not is_pi and codex.is_codex(task_model or profile["model"])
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
        verbs = () if role == "owner" else profile.get("verbs", ("show", "problem", "tell"))
        agent_dir, sess_dir = await asyncio.to_thread(pi.prepare_home, HOME / "pi", role, profile, verbs)
        extra |= {"PI_CODING_AGENT_DIR": str(agent_dir), "PI_CODING_AGENT_SESSION_DIR": str(sess_dir)}
        prov = pi.resolve_model(role, profile, lane_model, task_model=task_model)[0]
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
    got = f"{head} && git fetch -q --filter=blob:none origin {shlex.quote(ref or 'HEAD')} && git checkout -q FETCH_HEAD"
    return f"{got} && {command}" if command is not None else got


async def keyed(machine: str, run_id: str, repo_name: str | None = None, *, only: Sequence[str] | None = None) -> None:
    cc = remote_config()
    url, signer = cc.get("credential_url"), cc.get("credential_grant")
    scoped = ["--only", ",".join(only)] if only else []
    if url is None and signer is None:
        # TODO: delete when the live config carries a credential grant
        if missing := parse_json(await output(*remote("keys", "push", *scoped, machine))).get("missing"):
            raise RuntimeError(f"{machine} missing required keys: {', '.join(sorted(missing))}")
        return
    valid_signer = isinstance(signer, list) and bool(signer) and all(isinstance(a, str) and a for a in signer)
    if not (isinstance(url, str) and url.strip() and valid_signer):
        raise RuntimeError("remote credential_url and credential_grant must both be configured")
    repo_args = ["--repo", r] if (r := repo_name or PROFILES["hosts"].get("box_repo")) else []
    argv = [*signer, "--run", run_id, "--box", machine, *repo_args, "--ttl", STEP_TTL]
    if not (grant := (await output(*argv, err_only=True)).decode().strip()):
        raise RuntimeError(f"credential grant command returned empty output for {machine}")
    push = remote("keys", "push", *scoped, "--credential-url", url.strip(), "--credential-grant-file", "-", machine)
    if missing := parse_json(await output(*push, stdin=f"{grant}\n")).get("missing"):
        raise RuntimeError(f"{machine} missing required keys: {', '.join(sorted(missing))}")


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


def remote_config() -> dict[str, Any]:
    return tomllib.loads((HOME / "config.toml").read_text())["remote"]


def remote(*verb: str) -> list[str]:
    cc = remote_config()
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


async def output(*argv: str, stdin: str | bytes | None = None, err_only: bool = False) -> bytes:
    code, said = await spawned(*argv, stdin=stdin, err_only=err_only)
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
        f'[ "${{ccu_n:-0}}" -gt 0 ] && {{ git -C {t} push -q origin "$ccu_h":{shlex.quote(ref)} >&2 || ccu_f=1; }}; '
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
    pre, post = head_hooks(str(trees[0]), record) if trees and record is not None else ("", "")
    script = (
        f"{claim}; {pre}tidy() {{ :; {tidy}}}; trap 'trap \"\" TERM; tidy; exit 143' TERM; "
        f"\"$@\"; rc=$?; trap '' TERM; {post}tidy >&2; printf '{EXIT}%s}}\\n' \"$rc\""
    )
    err, cwd = stream.with_suffix(".log"), trees[0] if trees else stream.parent
    cmd = ["sh", "-c", script, str(gate), *argv]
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
    step, step_gate = "ccu-" + id.replace(".", "-"), stream.with_suffix(".step")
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
        if not (step_gate.exists() or gate.exists()):
            write_private(stream, json.dumps(head) + "\n")
            await keyed(head["host"], data["run"], task.repo, only=JOB_KEYS)
            spec = remote_config().get("ccu", CCU)
            await output(*remote("step", head["host"]), "--", "uv", "tool", "install", "-q", "-p", "3.13", spec)
            args = [cmd, "check", *([prep] if prep else [])] if check else [box_script(cmd, ref=ref, repo=task.repo)]
            await detach_step(stream, head, ["python3", "-c", JOB_PY, *args], stdin if check else None)
    except Exception as error:
        if "workspace" in head:
            await output(*remote("destroy", head["workspace"]))
        await cleanup_checkouts(id, gate)
        held = quota_hold(str(error)) if kind != "local" and "workspace" not in head else {}
        return "run.ended", data["run"], {"outcome": "unstarted", "result": f"{type(error).__name__}: {error}"} | held
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])}
    return "run.started", data["run"], {"stream": str(stream), "pid": read_pid(gate), "host": head["host"]} | extra


def stopped_reason(state: State, run: Run) -> str | None:
    now = get() if (get := CURRENT.get()) is not None else state
    if reduce.task_stopped(now, run):
        return reduce.stopped_msg(now.subjects, reduce.lane_of_run(now, run)) or "stopped"
    return None


def guard_stopped(state: State, run: Run) -> None:
    if why := stopped_reason(state, run):
        raise RuntimeError(why)


async def cleanup_trees(trees: Sequence[Path]) -> None:
    for t in trees:
        if (t / ".git").is_file():
            await spawned("git", "-C", str(t), "worktree", "remove", "--force", str(t))
        elif t.exists():
            await asyncio.to_thread(shutil.rmtree, t, True)
    if trees:
        with suppress(OSError):
            trees[0].parent.rmdir()


async def finalize_trees(proc: pi.Proc, trees: Sequence[Path], rec: str | None, base_head: str) -> None:
    if proc.stream is not None and trees and rec is not None:
        code, head_sha = await spawned("git", "-C", str(trees[0]), "rev-parse", "HEAD")
        if code == 0 and (sha := head_sha.strip()):
            if rec:
                args = ["git", "-C", str(trees[0]), "rev-list", "--count", sha, "--not"]
                args += ([base_head] if base_head else []) + ["--remotes=origin"]
                rc, cnt = await spawned(*args)
                if rc == 0 and int(cnt.strip() or 0) > 0:
                    await spawned("git", "-C", str(trees[0]), "push", "-q", "origin", f"{sha}:{rec}")
            write_private(proc.stream, json.dumps({"type": "ccu.head", "head": sha}) + "\n", "a")
    await cleanup_trees(trees)


def run_drive(state: State, sub: Subject | None, lane_id: str | None = None) -> str | None:
    if d := DRIVE.get():
        return d
    cur = state.subjects.get(sub.about) if isinstance(sub, Run) else sub
    cur = state.subjects.get(cur.ask) or cur if isinstance(cur, Task) else cur
    seen = {cur.id} if isinstance(cur, Ask) else set()
    while isinstance(cur, Ask) and isinstance(up := state.subjects.get(cur.parent or ""), Ask) and up.id not in seen:
        seen.add(up.id)
        cur = up
    return cur.id if isinstance(cur, Ask) else (cur.ask or lane_id) if isinstance(cur, Task) else lane_id


async def start_local_pi(
    id: str,
    data: Mapping[str, Any],
    state: State,
    stream: Path,
    head: dict[str, Any],
    profile: Mapping[str, Any],
    bound: Lane | None,
    rules: str,
    effort: str,
    read: int,
    sub: Subject | None,
) -> Outcome:
    run_id, role, lane_id = data["run"], data["role"], bound.id if bound is not None else None
    drive_id = data.get("drive") or run_drive(state, sub, lane_id)
    picked = bound.model if bound is not None and role == "owner" else None
    resident = bound is not None and pi.is_resident(role, profile, bound.model)
    repo_name, task_model = (sub.repo, sub.model) if isinstance(sub, Task) else (None, None)
    node = sub.needs.get("node") if isinstance(sub, Task) else None
    fresh, resuming = node == "review", node != "review" and profile.get("resume", True)
    provider, model_id = pi.resolve_model(role, profile, picked, task_model=task_model)
    cur = state[run_id]

    def started_out(pid: int, model: Any, sid: Any, mark: int) -> Outcome:
        info = {"stream": str(stream), "pid": pid, "host": "local", "model": model, "session": sid}
        return "run.started", run_id, info | {"driver": pi.DRIVER, "read": mark}

    if (existing := PI_HOST.run_proc(run_id, drive=drive_id)) is not None:
        mark = int(head["read"]) if "read" in head else existing.read
        return started_out(existing.pid, head.get("model") or model_id, existing.session or head.get("session"), mark)

    watermark, prof_spec = int(head["read"]) if "read" in head else read, pi.resolve_profile(role, profile)
    sys_rules, flags, extra_args = (
        role_rules(role, rules, repo=repo_name),
        pi.mcp_flags(profile),
        profile.get("args", ()),
    )
    pi_env = PROFILES["pi"].get("env", {})
    cfg = pi.config_fingerprint(provider, model_id, effort, sys_rules, flags, *prof_spec, list(extra_args), pi_env)
    proc: pi.Proc | None = None
    events_only, prior_sent = False, None
    if resident and bound is not None and lane_id is not None:
        finished = [r for r in state.of(Run) if r.about == data["about"] and r.finished is not None and r.id != run_id]
        last = max(finished, key=lambda r: r.finished) if finished else None
        curated_fresh = bound.curated > 0.0 and last is not None and (last.started or 0.0) < bound.curated
        proc = PI_HOST.resident(lane_id, drive=drive_id)
        if proc is not None and (curated_fresh or proc.config != cfg):
            await proc.close()
            proc = None
        if proc is not None:
            if (st := await proc.state()) is None:
                await proc.close()
                proc = None
            else:
                if st.get("isStreaming") or st.get("isCompacting"):
                    if not proc.idle.is_set():
                        with suppress(TimeoutError):
                            await asyncio.wait_for(proc.idle.wait(), 30.0)
                        guard_stopped(state, cur)
                    else:
                        await proc.rpc("clear_queue", timeout=5.0)
                        await proc.rpc("abort", timeout=5.0)
                    if (st := await proc.state()) is None or st.get("isStreaming") or st.get("isCompacting"):
                        await proc.close()
                        proc = None
                if proc is not None and st is not None and (st.get("pendingMessageCount") or 0) > 0:
                    await proc.rpc("clear_queue", timeout=5.0)
        sid = head.get("session") or bound.session or (proc.session if proc is not None else None)
        resume_sid = None if curated_fresh else (str(sid) if sid else None)
        sent_run, prev = SENT.get(data["about"], (None, {}))
        can_reuse = proc is not None or bool(resume_sid)
        events_only = last is not None and not curated_fresh and sent_run == last.id and can_reuse
        prior_sent = prev if events_only else None
    else:
        prior = warm_run(state, data["about"], time.time()) if resuming else None
        resume_sid = prior.session if prior else None
    current, body = await prepare_prompt(
        state, data, bound, events_only=events_only, prior_sent=prior_sent, read_limit=watermark
    )
    wrun = hosts.latest_run(state, w) if isinstance(sub, Task) and fresh and (w := sub.needs.get("work")) else None
    ref = hosts.work_ref(sub, wrun.head if wrun else None, False) if isinstance(sub, Task) else None
    trees = await checkouts(id, repo_name, ref) if not resident and profile.get("checkout") else []
    ref_out = f"refs/heads/ccu/{id}" if not repo_name or repo(repo_name).clone else ""
    rec = ref_out if node == "work" and trees else None
    code, sha = await spawned("git", "-C", str(trees[0]), "rev-parse", "HEAD") if trees and rec else (1, "")
    base_head = sha.strip() if code == 0 else ""
    spawned_proc, created = None, []
    try:
        if proc is None:
            pi_dir = HOME / "pi"
            local_env = await environment(run_id, role, verify=True, lane_model=picked, task_model=task_model)
            agent_dir, sess_dir = Path(local_env["PI_CODING_AGENT_DIR"]), Path(local_env["PI_CODING_AGENT_SESSION_DIR"])
            if trees:
                roots = {var: r.split("/")[1] for var, r in PROFILES["session"]["roots"].items()}
                local_env |= {v: str(t) for v, n in roots.items() for t in trees if t.name == n}
            launch = uuid.uuid4().hex[:8]
            tag = hashlib.sha256(lane_id.encode()).hexdigest()[:12] if resident and lane_id else id
            run_file = (pi_dir / f"{tag}-{launch}.run") if resident and lane_id else None
            local_env |= {"CCU_RUN_FILE": str(run_file)} if run_file is not None else {}
            sys_file = (pi_dir / f"{tag}-{launch}.sys.md") if sys_rules else None
            if sys_file is not None:
                pi.write_atomic(sys_file, sys_rules.encode("utf-8"), mode=0o600)
                created.append(sys_file)
            new_sid = (resume_sid or str(uuid.uuid4())) if resident else None
            resume_arg = pi.session_arg(sess_dir, resume_sid) if not resident and resume_sid else None
            cmd = pi.pi_argv(
                provider,
                model_id,
                effort,
                agent_dir=agent_dir,
                session_dir=sess_dir,
                session_id=new_sid,
                resume=resume_arg,
                sys_file=sys_file,
                mcp=flags[0],
                extra=extra_args,
            )
            err_path = (pi_dir / f"{tag}-{launch}.log") if resident else stream.with_suffix(".log")
            guard_stopped(state, cur)
            on_done = (lambda p: finalize_trees(p, trees, rec, base_head)) if trees else None
            proc = spawned_proc = await pi.Proc.spawn(
                cmd,
                err_path,
                local_env,
                trees[0] if trees else stream.parent,
                home=HOME,
                resident=resident,
                config=cfg,
                lane=lane_id,
                drive=drive_id,
                session=new_sid,
                run_file=run_file,
                cleanup=[p for p in (sys_file, run_file) if p is not None],
                on_done=on_done,
            )
            resp = await proc.rpc("get_state", timeout=30.0)
            if not resp.get("success"):
                raise RuntimeError(str(resp.get("error") or proc.error_tail("local pi exited before get_state")))
            got_sid = (resp.get("data") or {}).get("sessionId") if isinstance(resp.get("data"), Mapping) else None
            proc.session = str(got_sid or new_sid or "") or None
        guard_stopped(state, cur)
        if proc.run_file is not None:
            pi.write_atomic(proc.run_file, run_id + "\n", mode=0o600)
        row: dict[str, Any] = {"type": "ccu.start", "driver": pi.DRIVER, "host": "local", "model": model_id}
        row |= {"session": proc.session, "run": run_id, "read": watermark} | ({"lane": lane_id} if lane_id else {})
        row |= {"err": str(proc.err_path)} if proc.err_path != stream.with_suffix(".log") else {}
        pi.write_atomic(stream, json.dumps(row) + "\n", mode=0o600)
        proc.attach(run_id, stream, read=watermark)
        resp = await proc.rpc("prompt", message=body.decode("utf-8"), timeout=30.0)
        if not resp.get("success"):
            raise RuntimeError(str(resp.get("error") or "pi prompt failed"))
    except BaseException:
        if spawned_proc is not None:
            spawned_proc.stream = None
            await spawned_proc.close()
        elif proc is not None and proc.run_id == run_id:
            proc.detach()
        for p in created:
            with suppress(OSError):
                p.unlink()
        if trees:
            await cleanup_trees(trees)
        raise
    if current is not None and role == "owner":
        SENT[data["about"]] = (run_id, current)
    return started_out(proc.pid, model_id, proc.session, watermark)


@executor("run.start")
async def start(id: str, effect: Effect, state: State) -> Outcome:
    data, stream = effect.data, HOME / "runs" / f"{id}.jsonl"
    gate, step_gate = stream.with_suffix(".pid"), stream.with_suffix(".step")
    head, cur = header(stream)[0], state[data["run"]]
    pi_live = PI_HOST.run_proc(data["run"]) is not None
    started_before = gate.exists() or step_gate.exists() or pi_live
    if not started_before and (not cur.open or reduce.task_stopped(state, cur)):
        if head.get("workspace") and (head.get("resumed") or not head.get("kept")):
            keep = bool(head.get("resumed")) and not reduce.lane_stopped(state, reduce.lane_of_run(state, cur))
            await park_box(head["workspace"], suspend=keep)
        extra = reduce.stopped_outcome(state, cur) or {"outcome": "stopped", "result": "stopped before start"}
        return "run.ended", data["run"], extra
    if not (started_before or head.get("workspace")) and spend.stopped(state, cur, time.time()):
        return "run.held", data["run"], dict(data)
    stream.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if data["role"] == JOB:
        return await start_job(id, data, state, stream, gate, head)
    role, profile, read = data["role"], PROFILES["role"][data["role"]], len(cur.inbox)
    bound = lane if isinstance(lane := state.subjects.get(data.get("lane") or ""), Lane) else None
    found: dict[str, Any] | None = None
    try:
        sub = state.subjects.get(data["about"])
        effort = (sub.effort if isinstance(sub, Task) else None) or profile["effort"]
        task_model = sub.model if isinstance(sub, Task) else None
        fresh = (node := sub.needs.get("node") if isinstance(sub, Task) else None) == "review"
        resuming = not fresh and profile.get("resume", True)
        rules = await context.rules_for(bound.context) if bound and bound.context else ""
        sprite, step, owner = profile["host"] == "remote", "ccu-" + id.replace(".", "-"), role == "owner"
        picked = bound.model if bound and owner else None
        is_pi = pi.is_pi(role, profile, picked, task_model=task_model)
        if not sprite and is_pi:
            return await start_local_pi(id, data, state, stream, head, profile, bound, rules, effort, read, sub)
        env_kw: dict[str, Any] = {"verify": not gate.exists(), "lane_model": picked, "task_model": task_model}
        local = {} if sprite else await environment(data["run"], role, **env_kw)
        since = bound.curated if owner and bound else 0.0
        prior = warm_run(state, data["about"], time.time(), since=since) if resuming and not sprite else None
        resume, events_only, sent = prior.session if prior else None, False, None
        if owner and prior is not None:
            sent_run, prior_sent = SENT.get(data["about"], (None, {}))
            events_only, sent, resume = (True, prior_sent, resume) if sent_run == prior.id else (False, None, None)
        current, body = await prepare_prompt(
            state, data, bound, events_only=events_only, prior_sent=sent, read_limit=read
        )
        root = not (bound and bound.parent)
        if sprite and not head and not fresh:
            if cur.host and cur.workspace:
                found = {"host": cur.host, "workspace": cur.workspace, "step": None, "session": cur.session}
            else:
                found = await kept(state, data["about"], resume_pi=is_pi and resuming)
        if (found and not found["step"]) or (is_pi and head.get("kept") and head.get("session")):
            resume = found["session"] if found and not found["step"] else head["session"]
        fork = live_session(state[data["fork"]]) if data.get("fork") else None
        repo_name = sub.repo if isinstance(sub, Task) else None
        argv, lead = command(
            role, resume, not sprite, picked, rules, root, fork, effort=effort, task_model=task_model, repo=repo_name
        )
        if not sprite:
            chosen = task_model or profile["model"]
            head = {"type": "ccu.start", "host": "local"}
            head |= {"model": chosen} if codex.is_codex(chosen) else {}
            head |= {"base": codex.token_usage(HOME / "codex", fork)} if fork else {}
        elif found:
            head = {"type": "ccu.start", "host": found["host"], "workspace": found["workspace"], "kept": True}
            head |= {"step": found["step"] or step} | ({"driver": pi.DRIVER} if is_pi else {})
            head |= {"session": resume} if is_pi and resume else {}
            head |= {"resumed": True} if found.get("resumed") else {}
        elif not head:
            head = await claim_box(step, **({"driver": pi.DRIVER} if is_pi else {}))
        if not (already := gate.exists() or step_gate.exists()):
            guard_stopped(state, cur)
            write_private(stream, json.dumps(head) + "\n")
        wrun = hosts.latest_run(state, w) if isinstance(sub, Task) and fresh and (w := sub.needs.get("work")) else None
        if wrun is None and isinstance(sub, Task) and sprite and is_pi and resuming and not head.get("kept"):
            fb = reduce.prior_pi(state, data["about"], kept_only=False)
            wrun = fb if fb and (fb.about == sub.id or not sub.needs.get("ref")) else None
        ref = hosts.work_ref(sub, wrun.head if wrun else None, sprite) if isinstance(sub, Task) else None
        want_trees = head.get("host") == "local" and profile.get("checkout") and not gate.exists()
        trees = await checkouts(id, repo_name, ref) if want_trees else []
        if sprite:
            if not already:
                await keyed(head["host"], data["run"], repo_name)
                tree, baked = box_tree(repo_name)
                at = shell_path(tree) if tree else ""
                if not head.get("kept"):
                    spec = remote_config().get("ccu", CCU)
                    await output(*remote("step", head["host"]), "--", "uv", "tool", "install", "-q", "-p", "3.13", spec)
                    await output(*remote("step", head["host"]), "--", "sh", "-c", identities()[0])
                    if not baked or (ref and at):
                        prep = box_script(None, ref, repo_name)
                        if not baked and ref:
                            got = f"cd {at} && git fetch -q --filter=blob:none origin {shlex.quote(ref)}"
                            prep = f"if [ -d {at}/.git ]; then {got} && git checkout -q FETCH_HEAD; else {prep}; fi"
                        elif not baked:
                            prep = f"[ -d {at}/.git ] || ({prep})"
                        await output(*remote("step", head["host"]), "--", "sh", "-c", prep)
                if found and found["step"]:
                    guard_stopped(state, cur)
                    write_step(stream, str(found.get("pid") or ""), 0)
                    WATCHER.fresh.add((head["host"], head["step"]))
                else:
                    base_env = {"CCU_RUN": data["run"]} | ({"CCU_URL": effects.URL} if effects.URL else {})
                    extra = base_env | identities()[1]
                    pi_env, env_file = {}, ""
                    if is_pi:
                        secrets = await pi_secrets(role, profile, picked, task_model=task_model)
                        env_file = f"/dev/shm/{head['step']}.env" if secrets else ""
                        script, env_body = pi.remote_setup(role, profile, secrets=secrets, env_file=env_file)
                        step_cmd = remote("step", *(["--stdin"] if env_body else []), head["host"])
                        await output(*step_cmd, "--", "sh", "-c", script, stdin=env_body or None)
                        pi_env = PROFILES["pi"].get("env", {})
                    all_env = PROFILES["session"]["env"] | pi_env | profile.get("env", {}) | extra
                    env = ["env", *(f"{k}={v}" for k, v in all_env.items())]
                    load = f". {shlex.quote(env_file)}; rm -f {shlex.quote(env_file)}; " if env_file else ""
                    if at:
                        want_head = node == "work" or (role == "implement" and not fresh)
                        ref_head = f"refs/heads/ccu/{id}"
                        hooks = head_hooks(tree, ref_head, base=not head.get("kept")) if want_head else None
                        no_push = '[ "$rc" = 0 ] && { [ "$ccu_h" = "$ccu_b" ] || [ "$ccu_f" ]; } && rc=1; '
                        none = no_push * profile.get("pushes", False)
                        cmd = f'{hooks[0]}"$@"; rc=$?; {hooks[1]}{none}exit "$rc"' if hooks else 'exec "$@"'
                        argv = ["sh", "-c", f"cd {at}; {load}{cmd}", "_", *argv]
                    elif load:
                        argv = ["sh", "-c", f'{load}exec "$@"', "_", *argv]
                    guard_stopped(state, cur)
                    if owner and current is not None:
                        SENT[data["about"]] = (data["run"], current)
                    await detach_step(stream, head, [*env, *argv], lead + body)
            pid: int | None = read_pid(gate)
        else:
            roots = {var: repo.split("/")[1] for var, repo in PROFILES["session"]["roots"].items()}
            local |= {v: str(t) for v, n in roots.items() for t in trees if t.name == n}
            ref_out = f"refs/heads/ccu/{id}" if not repo_name or repo(repo_name).clone else ""
            rec = ref_out if node == "work" and trees else None
            if not gate.exists():
                guard_stopped(state, cur)
                if owner and current is not None:
                    SENT[data["about"]] = (data["run"], current)
            pid = detach(argv, stream, lead + body, gate, local, trees, rec)
    except Exception as error:
        ws = {r.workspace for r in state.of(Run) if r.about == data["about"] and r.id != data["run"] and r.workspace}
        resumed = found if found and found.get("resumed") else head if head.get("resumed") else None
        if resumed and resumed.get("workspace"):
            now = get() if (get := CURRENT.get()) is not None else state
            await park_box(resumed["workspace"], suspend=not reduce.lane_stopped(now, reduce.lane_of_run(now, cur)))
        elif "workspace" in head and not head.get("kept") and head["workspace"] not in ws:
            await output(*remote("destroy", head["workspace"]))
        await cleanup_checkouts(id, gate)
        outcome = "lost" if found or head.get("kept") or head.get("workspace") in ws else "unstarted"
        held = quota_hold(str(error)) if profile["host"] == "remote" and not found and "workspace" not in head else {}
        return "run.ended", data["run"], {"outcome": outcome, "result": f"{type(error).__name__}: {error}"} | held
    extra = {"workspace": head["workspace"], "attach": remote("attach", head["workspace"])} if sprite else {}
    extra |= ({"driver": pi.DRIVER} if is_pi else {}) | ({"session": resume} if is_pi and resume else {})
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
        case "job.out" if text := (event.get("text") or "").strip():
            return text[:200]
    return None


ACTION_TOOLS = frozenset("Read Edit Write MultiEdit NotebookEdit Delete Grep Glob WebFetch WebSearch".split())
SHELL_WRAP = re.compile(r"^(?:/\S+/)?(?:z|ba)?sh\s+-[a-z]*c\s+")
STEP_ARGS = tuple("command pattern globPattern query path file_path url targetDirectory prompt title".split())
STEP_SKIP = frozenset(
    "parsingResult simpleCommands toolCallId conversationId requestId timeoutBehavior "
    "hardTimeout fileOutputThresholdBytes closeStdin timeout description explanation".split()
)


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
    raw_events = list(pi.iter_ndjson(stream.read_bytes())) if stream.is_file() else []
    head = raw_events[0] if raw_events else {}
    tr = pi.Translator() if head.get("driver") == pi.DRIVER else codex.Translator()

    def note(text: str) -> None:
        if body := text.strip():
            head = body.splitlines()[0][:120]
            extra = {"output": body[:4000]} if "\n" in body or len(body) > 120 else {}
            row = {"id": (id := f"note-{len(calls)}"), "tool": "note", "description": head, "title": head, "ok": True}
            calls[id] = row | extra

    for e in (tr.translate(raw) for raw in raw_events):
        for b in c if isinstance(c := (e.get("message") or {}).get("content"), list) else ():
            if b["type"] == "text" and e.get("type") == "assistant":
                note(b.get("text") or "")
            elif b["type"] == "tool_use" and b["name"] != "ToolSearch":
                calls[b["id"]] = {"id": b["id"], "tool": b["name"], "title": b["name"]} | step_input(b["input"])
            elif b["type"] == "tool_result" and b["tool_use_id"] in calls:
                calls[b["tool_use_id"]] |= {"ok": not b.get("is_error"), "output": step_output(b.get("content", ""))}
    rows = [next(g) for _, g in groupby(calls.values(), lambda r: (r["tool"], r.get("description") or r["title"]))]
    return {"steps": rows[after : after + size], "next": after + size if len(rows) > after + size else None}


def cost(message: Mapping[str, Any]) -> tuple[float, dict[str, int]]:
    usage, model = message.get("usage") or {}, message.get("model", "")
    tokens = {f"{model}/{kind}": count for kind, field in USAGE.items() if (count := usage.get(field, 0))}
    usd = float(usage["cost_usd"]) if "cost_usd" in usage else hosts.price(model, usage, PRICES)
    return usd, tokens


def spent(paid: Mapping[str, tuple[float, dict[str, int]]]) -> dict[str, Any]:
    tokens: Counter[str] = Counter()
    for _, counts in paid.values():
        tokens.update(counts)
    last = list(paid.values())[-1][1] if paid else {}
    ctx = sum(v for k, v in last.items() if not k.endswith("/output"))
    return {"dollars": sum(dollars for dollars, _ in paid.values()), "tokens": dict(tokens), "context": ctx}


def silent(stream: Path) -> str | None:
    events = list(pi.iter_ndjson(stream.read_bytes())) if stream.is_file() else []
    head = events[0] if events else {}
    if head.get("kept") or any(ev.get("type") not in (None, "ccu.exit", "ccu.head") for ev in events[1:]):
        return None
    err = Path(head["err"]) if isinstance(head.get("err"), str) else stream.with_suffix(".log")
    said = err.read_text(errors="replace") if err.is_file() else ""
    if not said.strip() and stream.is_file():
        raw_lines = stream.read_bytes().splitlines()[1:]
        said = "\n".join(s for b in raw_lines if (s := b.decode(errors="replace").strip()) and not parse_json(b))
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
    events = list(pi.iter_ndjson(stream.read_bytes()[:end])) if stream.is_file() else []
    head = events[0] if events else {}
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
    head, _, result, exited, _, paid, size = info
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


def read_step(stream: Path, skip: int, size: int) -> tuple[str, int]:
    meta = parse_json(p.read_bytes()) if (p := stream.with_suffix(".step")).is_file() else {}
    off = meta["offset"] if isinstance(meta.get("offset"), int) and meta["offset"] >= 0 else max(0, size - skip)
    return str(meta.get("pid") or ""), off


def write_step(stream: Path, pid: str, offset: int) -> None:
    pi.write_atomic(stream.with_suffix(".step"), json.dumps({"pid": pid, "offset": offset}) + "\n")


def exit_code(ev: Mapping[str, Any]) -> int:
    if isinstance(code := ev.get("exitCode"), int):
        return code
    return 128 if ev.get("signal") or ev.get("oomKilled") else 0


def append_exit(stream: Path, payload: Mapping[str, Any]) -> None:
    if inspect_stream(stream)[3] is not None:
        return
    need_nl = False
    if stream.is_file() and stream.stat().st_size > 0:
        with stream.open("rb") as f:
            f.seek(-1, os.SEEK_END)
            need_nl = f.read(1) != b"\n"
    write_private(stream, (b"\n" if need_nl else b"") + (json.dumps(payload) + "\n").encode(), "ab")


async def detach_step(stream: Path, head: Mapping[str, Any], argv: Sequence[str], stdin: bytes | None) -> str:
    extra = ["--stdin"] if stdin is not None else []
    cmd = remote("step", "--detach", "--ttl", STEP_TTL, "--id", head["step"], *extra, head["host"])
    pid = str(json.loads((await output(*cmd, "--", *argv, stdin=stdin)).decode())["pid"])
    write_step(stream, pid, 0)
    WATCHER.fresh.add((head["host"], head["step"]))
    return pid


async def box_workspaces() -> list[dict[str, Any]]:
    return json.loads(await output(*remote("status")))["workspaces"] or []


async def step_status(box_host: str, step: str, pid: str = "") -> dict[str, Any]:
    argv = remote("step", "status", box_host, step, *(["--pid", pid] if pid else []))
    return json.loads((await asyncio.wait_for(output(*argv), 30.0)).decode())


class WatchEntry:
    __slots__ = ("stream", "pid", "offset", "changed")

    def __init__(self, stream: Path, pid: str, offset: int) -> None:
        self.stream, self.pid, self.offset, self.changed = stream, pid, offset, asyncio.Event()


class StepWatcher:
    def __init__(self) -> None:
        self.entries: dict[tuple[str, str], WatchEntry] = {}
        self.fresh: set[tuple[str, str]] = set()
        self.syncing: dict[tuple[str, str], asyncio.Task[Outcome]] = {}
        self._proc: asyncio.subprocess.Process | None = None
        self._reader: asyncio.Task[None] | None = None
        self._retired: dict[asyncio.Task[None], asyncio.subprocess.Process] = {}
        self._argv: tuple[str, ...] | None = None
        self._lock = asyncio.Lock()
        self._crashes = 0

    @staticmethod
    def _close_in(proc: asyncio.subprocess.Process) -> None:
        if proc.stdin is not None and not proc.stdin.is_closing():
            with suppress(OSError):
                proc.stdin.close()

    def _retire(self, proc: asyncio.subprocess.Process | None) -> None:
        if proc is None or self._proc is not proc:
            return
        reader, self._proc, self._reader, self._argv = self._reader, None, None, None
        self._close_in(proc)
        if reader is not None and not reader.done():
            self._retired[reader] = proc
            reader.add_done_callback(lambda t: self._retired.pop(t, None))

    async def _spawn(self, want: tuple[str, ...]) -> asyncio.subprocess.Process:
        if self._proc is not None and self._proc.returncode is None:
            return self._proc
        pipe = asyncio.subprocess.PIPE
        proc = await asyncio.create_subprocess_exec(
            *want, stdin=pipe, stdout=pipe, stderr=asyncio.subprocess.DEVNULL, limit=WATCH_LIMIT
        )
        self._proc, self._argv = proc, want
        self._reader = asyncio.create_task(self._read_loop(proc), name="step.watch")
        return proc

    @staticmethod
    def _add_line(machine: str, step: str, entry: WatchEntry) -> bytes:
        msg: dict[str, Any] = {"op": "add", "machine": machine, "step": step, "offset": entry.offset}
        return (json.dumps(msg | ({"pid": entry.pid} if entry.pid else {})) + "\n").encode()

    async def _send_all(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stdin is not None
        for (machine, step), entry in list(self.entries.items()):
            proc.stdin.write(self._add_line(machine, step, entry))
        await proc.stdin.drain()

    async def add(self, machine: str, step: str, pid: str, stream: Path, offset: int) -> WatchEntry:
        want, key = tuple(remote("step", "watch")), (machine, step)
        self.fresh.discard(key)
        if existing := self.entries.get(key):
            existing.offset = max(existing.offset, offset) if existing.stream == stream else offset
            existing.stream, existing.pid = stream, pid or existing.pid
            entry = existing
        else:
            entry = self.entries[key] = WatchEntry(stream, pid, offset)
        async with self._lock:
            if self.entries.get(key) is not entry:
                return entry
            if self._argv is not None and self._argv != want:
                self._retire(self._proc)
            fresh = self._proc is None or self._proc.returncode is not None
            proc = await self._spawn(want)
            try:
                if fresh:
                    await self._send_all(proc)
                else:
                    assert proc.stdin is not None
                    proc.stdin.write(self._add_line(machine, step, entry))
                    await proc.stdin.drain()
            except OSError:
                self._retire(proc)
                await self._send_all(await self._spawn(want))
        return entry

    def remove(self, machine: str, step: str) -> None:
        self.fresh.discard(key := (machine, step))
        if (entry := self.entries.pop(key, None)) is not None:
            entry.changed.set()
        proc = self._proc
        if proc is None or proc.returncode is not None or proc.stdin is None or proc.stdin.is_closing():
            return
        if entry is not None:
            with suppress(OSError):
                proc.stdin.write((json.dumps({"op": "remove", "machine": machine, "step": step}) + "\n").encode())
        if not self.entries:
            self._retire(proc)

    def _handle(self, ev: Mapping[str, Any]) -> None:
        kind, machine, step = ev.get("type"), ev.get("machine"), ev.get("step")
        if not (isinstance(machine, str) and isinstance(step, str)):
            return
        if kind == "output":
            if (entry := self.entries.get((machine, step))) is None:
                return
            self._crashes, entry.pid = 0, str(ev.get("pid") or entry.pid)
            if (ev_off := int(ev["offset"])) > entry.offset:
                raw = (ev.get("data") or "").encode("utf-8")
                if part := raw[max(0, entry.offset - max(0, ev_off - len(raw))) :]:
                    write_private(entry.stream, part, "ab")
                    entry.offset = min(ev_off, entry.offset + len(part))
                    write_step(entry.stream, entry.pid, entry.offset)
                    entry.changed.set()
            return
        if kind not in ("exit", "lost", "error") or (entry := self.entries.pop((machine, step), None)) is None:
            return
        self._crashes = 0
        if kind == "exit":
            entry.pid, entry.offset = str(ev.get("pid") or entry.pid), max(entry.offset, int(ev.get("offset", 0)))
            write_step(entry.stream, entry.pid, entry.offset)
            append_exit(entry.stream, {"type": "ccu.exit", "code": exit_code(ev)})
        else:
            detail = ev.get("error") or f"step {step} on {machine} lost"
            append_exit(entry.stream, {"type": "ccu.exit", "code": None, "why": f"lost: {detail}"})
        entry.changed.set()
        if not self.entries:
            self._retire(self._proc)

    async def _read_loop(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stdout is not None
        try:
            while self._proc is proc and (raw := await proc.stdout.readline()):
                if self._proc is proc and (ev := parse_json(raw)):
                    self._handle(ev)
        finally:
            if proc.returncode is None:
                self._close_in(proc)
                try:
                    await asyncio.wait_for(proc.wait(), 2.0)
                except TimeoutError:
                    with suppress(ProcessLookupError):
                        proc.kill()
                    await proc.wait()
        if self._proc is not proc:
            return
        self._proc = self._reader = self._argv = None
        if not self.entries:
            return
        self._crashes += 1
        await effects.wait(min(0.1 * (2 ** min(self._crashes - 1, 5)), 5.0))
        async with self._lock:
            if self.entries and self._proc is None:
                with suppress(OSError):
                    await self._send_all(await self._spawn(tuple(remote("step", "watch"))))

    async def close(self) -> None:
        for entry in list(self.entries.values()):
            entry.changed.set()
        tasks = [t for t in (*self.syncing.values(), self._reader, *self._retired) if t is not None and not t.done()]
        procs = [p for p in (self._proc, *self._retired.values()) if p is not None and p.returncode is None]
        for store in (self.entries, self.fresh, self.syncing, self._retired):
            store.clear()
        self._proc, self._reader, self._argv, self._crashes = None, None, None, 0
        for p in procs:
            self._close_in(p)
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for p in procs:
            if p.returncode is None:
                with suppress(ProcessLookupError):
                    p.kill()
                await p.wait()


WATCHER = StepWatcher()


async def park_box(workspace: str, *, suspend: bool) -> None:
    for verb in ("suspend", "destroy") if suspend else ("destroy",):
        with suppress(RuntimeError):
            await output(*remote(verb, workspace))
            return


async def kept(state: State, about: str, *, resume_pi: bool = False) -> dict[str, Any] | None:
    ended = [r for r in state.of(Run) if r.about == about and r.finished and r.role != "judge" and r.workspace]
    last = max(ended, key=lambda r: r.finished, default=None)
    if last and last.outcome == "lost" and last.host and last.stream and last.released is not True:
        with suppress(Exception):
            if not any(w.get("name") == last.workspace for w in await box_workspaces()):
                return None
        if not (step := header(stream := Path(last.stream))[0].get("step")):
            return None
        step_pid, _ = read_step(stream, 0, 0)
        at: dict[str, Any] = {"host": last.host, "workspace": last.workspace, "step": step, "session": None}
        at |= {"pid": step_pid} if step_pid else {}
        try:
            st = await step_status(last.host, step, step_pid)
        except Exception:
            return at
        st_state = st.get("state")
        if st_state == "running" or (st_state == "exited" and exit_code(st) == 0):
            return at | ({"pid": pid} if (pid := str(st.get("pid") or step_pid)) else {})
        if st_state == "lost" and "sandbox" in str(st.get("error") or "").lower():
            return None
        evs = (parse_json(line) for line in stream.read_bytes().splitlines())
        sids = (e.get("session_id") or (e.get("id") if e.get("type") == "session" else None) for e in evs)
        session = next((s for s in sids if isinstance(s, str) and s), None) or last.session
        return {"host": last.host, "workspace": last.workspace, "step": None, "session": session}
    if not resume_pi or (prior := reduce.prior_pi(state, about)) is None:
        return None
    try:
        await output(*remote("resume", prior.workspace))
    except RuntimeError:
        try:
            await output(*remote("destroy", prior.workspace))
        except RuntimeError:
            if any(w.get("name") == prior.workspace for w in await box_workspaces()):
                return None
        if emit := EMIT.get():
            emit("host.released", f"release-{prior.id}", {"host": prior.host, "workspace": prior.workspace})
        return None
    return {"host": prior.host, "workspace": prior.workspace, "step": None, "session": prior.session, "resumed": True}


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
        if (pid := run.pid or read_pid(stream.with_suffix(".pid"))) is not None and await ours(pid, stream):
            with suppress(ProcessLookupError):
                os.killpg(pid, signal.SIGTERM)

    async def release(
        self, stream: Path, head: Mapping[str, Any], state: State, *, run: Run | None = None
    ) -> dict[str, Any]:
        return {"host": head.get("host"), "workspace": head.get("workspace")}


class BoxHost(Host):
    async def sync(self, run: Run, stream: Path, info: Spool) -> Outcome:
        key = (info[0]["host"], info[0]["step"])
        if task := WATCHER.syncing.get(key):
            return await asyncio.shield(task)

        async def run_sync() -> Outcome:
            if done := ended_from(run, cur := inspect_stream(stream), stream):
                WATCHER.remove(*key)
                return done
            c_head, skip, _, _, progress, _, size = cur
            step_meta = {"progress": progress} if progress else {}
            step_pid, saved = read_step(stream, skip, size)
            try:
                st = await step_status(key[0], key[1], step_pid)
            except Exception:
                if done := ended_from(run, inspect_stream(stream), stream):
                    WATCHER.remove(*key)
                    return done
                existing = WATCHER.entries.get(key)
                if existing is None or WATCHER._proc is None or WATCHER._proc.returncode is not None:
                    await WATCHER.add(*key, step_pid, stream, max(saved, existing.offset) if existing else saved)
                return "run.alive", run.id, step_meta
            if existing := WATCHER.entries.get(key):
                saved = max(saved, existing.offset)
            if (pid := str(st.get("pid") or step_pid)) and pid != step_pid:
                write_step(stream, pid, saved)
            state_val, off = st.get("state"), st.get("offset")
            if state_val == "running" or (state_val == "exited" and isinstance(off, int) and off > saved):
                await WATCHER.add(*key, pid, stream, saved)
                return "run.alive", run.id, step_meta
            if state_val == "exited":
                append_exit(stream, {"type": "ccu.exit", "code": exit_code(st)})
            WATCHER.remove(*key)
            if done := ended_from(run, fresh := inspect_stream(stream), stream):
                return done
            err = st.get("error")
            why = f"lost: {err}" if err else f"lost: box {key[0]} ({c_head.get('workspace') or '?'}) is gone"
            return closed(stream, run.id, fresh[2], why=why, paid=fresh[5], head=fresh[0])

        task = WATCHER.syncing[key] = asyncio.create_task(run_sync())
        task.add_done_callback(lambda t: WATCHER.syncing.pop(key, None) if WATCHER.syncing.get(key) is t else None)
        return await asyncio.shield(task)

    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        return await self.sync(run, stream, info)

    async def follow(self, run: Run, stream: Path, head: dict[str, Any], offset: int, state: State) -> Outcome | None:
        key = (head["host"], head["step"])
        done_watching = False
        try:
            if done := ended_from(run, info := inspect_stream(stream), stream):
                return done
            entry = WATCHER.entries.get(key)
            if entry is None and key in WATCHER.fresh:
                WATCHER.fresh.discard(key)
                pid, saved = read_step(stream, info[1], info[6])
                entry = await WATCHER.add(*key, pid, stream, saved)
            elif entry is None:
                if (res := await self.sync(run, stream, info))[0] == "run.ended":
                    return res
                if (entry := WATCHER.entries.get(key)) is None:
                    return ended_from(run, inspect_stream(stream), stream)

            async def wake() -> None:
                await entry.changed.wait()
                entry.changed.clear()

            with open(stream, "rb") as spool:
                result = await appended(spool, run, offset, wake, head=head)
            done_watching = result is None or result[0] == "run.ended"
            return result
        except asyncio.CancelledError:
            done_watching = True
            raise
        finally:
            if done_watching:
                WATCHER.remove(*key)

    async def stop(self, run: Run, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any] | None:
        if not run.open and reduce.workspace_held(state, head.get("workspace")):
            return None
        WATCHER.remove(host := head["host"], step := head["step"])
        pid, _ = read_step(stream, 0, 0)
        argv = remote("step", "stop", host, step, *(["--pid", pid] if pid else []))
        try:
            await asyncio.wait_for(output(*argv), 30.0)
        except RuntimeError as error:
            if not any(s in str(error).lower() for s in ("not found", "no step ", "lost", "sandbox_not_ready")):
                raise
        return None

    async def release(
        self, stream: Path, head: Mapping[str, Any], state: State, *, run: Run | None = None
    ) -> dict[str, Any]:
        workspace = head.get("workspace")
        shared, keep = reduce.workspace_held(state, workspace), bool(workspace) and reduce.keep_box(state, run)
        if workspace and not shared:
            try:
                await output(*remote("suspend" if keep else "destroy", workspace))
            except RuntimeError:
                if any(w["name"] == workspace for w in await box_workspaces()):
                    raise
                keep = False
        flag = {"shared": True} if shared else {"kept": True} if keep else {}
        return {"host": head.get("host"), "workspace": workspace} | flag


class PiHost(Host):
    def _procs(self, drive: str | None = None) -> list[pi.Proc]:
        want = DRIVE.get() if drive is None else drive
        return [p for p in list(pi.LIVE) if (p.home is None or p.home == HOME) and (want is None or p.drive == want)]

    def run_proc(self, run_id: str, *, alive: bool = True, drive: str | None = None) -> pi.Proc | None:
        return next((p for p in self._procs(drive) if p.run_id == run_id and (not alive or p.alive)), None)

    def resident(self, lane_id: str, *, drive: str | None = None) -> pi.Proc | None:
        return next((p for p in self._procs(drive) if p.resident and p.lane == lane_id and p.alive), None)

    async def stop_lane(self, lane_id: str, *, drive: str | None = None) -> None:
        if targets := [p for p in self._procs(drive) if p.lane == lane_id]:
            await asyncio.gather(*(p.close() for p in targets), return_exceptions=True)

    async def _steer_locked(
        self, proc: pi.Proc, run_id: str, drive_id: str | None, text: str, mode: str = "steer"
    ) -> str | None:
        if not (proc.alive and proc.run_id == run_id and proc.drive == drive_id and proc.settled_code is None):
            return f"{run_id} is no longer live"
        if proc.stream is not None and inspect_stream(proc.stream)[3] is not None:
            return f"{run_id} already exited"
        if not (st := await proc.state()) or not (st.get("isStreaming") or st.get("isCompacting")):
            return f"{run_id} is not streaming"
        resp = await proc.rpc(mode, message=text, timeout=15.0)
        return None if resp.get("success") else str(resp.get("error") or "pi steer failed")

    async def steer_run(self, request: Mapping[str, Any], *, state: State | None = None) -> dict[str, Any]:
        req = request if isinstance(request, Mapping) else {}
        run_id = req.get("run") if isinstance(req.get("run"), str) else ""
        bad = next((k for k in ("run", "drive", "text") if not isinstance(req.get(k), str) or not req[k].strip()), None)
        why: str | None = f"{bad} is required" if bad else None
        if why is None and state is not None:
            why = reduce.steer_refusal(state, run_id, req["text"])
        if why is None:
            drive_id = req["drive"]
            if (proc := self.run_proc(run_id, drive=drive_id)) is None or proc.resident:
                why = f"{run_id} has no live local pi worker in {drive_id}"
            else:
                async with STEERING.setdefault(run_id, asyncio.Lock()):
                    why = await self._steer_locked(proc, run_id, drive_id, req["text"])
        return {"run": run_id, "status": "refused", "reason": why} if why else {"run": run_id, "status": "queued"}

    async def close(self) -> None:
        if targets := list(pi.LIVE):
            await asyncio.gather(*(p.close() for p in targets), return_exceptions=True)

    async def follow(self, run: Run, stream: Path, head: dict[str, Any], offset: int, state: State) -> Outcome | None:
        if done := ended_from(run, inspect_stream(stream), stream):
            return done
        if (proc := self.run_proc(run.id, alive=False)) is None:
            return await super().follow(run, stream, head, offset, state)

        async def wake() -> None:
            await proc.changed.wait()
            proc.changed.clear()

        with open(stream, "rb") as spool:
            return await appended(spool, run, offset, wake, head=head)

    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        if done := ended_from(run, inspect_stream(stream), stream):
            return done
        if (proc := self.run_proc(run.id, alive=False)) is not None:
            if not proc.alive:
                with suppress(TimeoutError):
                    await asyncio.wait_for(asyncio.shield(proc._reader), 5.0)
            else:
                st = await proc.state()
                if st is not None and (st.get("isStreaming") or st.get("isCompacting")):
                    out: dict[str, Any] = {"pid": proc.pid} if proc.pid != run.pid else {}
                    return "run.alive", run.id, out | ({"progress": info[4]} if info[4] else {})
                if done := ended_from(run, inspect_stream(stream), stream):
                    return done
                if st is not None:
                    if proc.resident:
                        proc.detach()
                    else:
                        proc.stream = None
                        await proc.close()
                    why = f"lost: pi for {run.lane or run.id} went idle without settling"
                    return closed(stream, run.id, info[2], why=why, paid=info[5], head=info[0])
        if done := ended_from(run, inspect_stream(stream), stream):
            return done
        why = f"lost: local pi for {run.lane or run.id} is gone"
        return closed(stream, run.id, info[2], why=why, paid=info[5], head=info[0])

    async def stop(self, run: Run, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any] | None:
        lane_id, proc = str(head.get("lane") or run.lane or ""), self.run_proc(run.id, alive=False)
        if proc is not None and not proc.resident:
            proc.stream = None
            await proc.close()
        elif reduce.lane_stopped(state, lane_id or None):
            if proc is not None:
                proc.stream = None
            await self.stop_lane(lane_id)
        elif proc is not None and proc.alive:
            proc.stream = None
            await proc.rpc("clear_queue", timeout=5.0)
            if not (await proc.rpc("abort", timeout=5.0)).get("success"):
                await proc.close()
            else:
                proc.detach()
        return None


LOCAL_HOST, BOX_HOST, PI_HOST = Host(), BoxHost(), PiHost()


def host_driver(head: Mapping[str, Any], stream: Path | None = None) -> Host:
    if "step" in head:
        # TODO: delete once no pre-swap runs remain after the install
        if stream is not None and not stream.with_suffix(".step").is_file() and stream.with_suffix(".pid").is_file():
            return LOCAL_HOST
        return BOX_HOST
    return PI_HOST if head.get("driver") == pi.DRIVER else LOCAL_HOST


@executor("run.follow")
async def follow(id: str, effect: Effect, state: State) -> Outcome | None:
    run, path = state[(d := effect.data)["run"]], Path(d["stream"])
    return await host_driver(head := header(path)[0], path).follow(run, path, head, d["offset"], state)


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
) -> Outcome | None:
    is_pi = (h := head or {}).get("driver") == pi.DRIVER
    loop, tr, paid = asyncio.get_running_loop(), pi.Translator() if is_pi else codex.Translator(), {}
    emit, reported, since, start = PROGRESS.get(), run.progress, loop.time(), offset
    pos, held = 0, b""
    result = at = exited = progress = None
    consumed, sent_consumed = set(), set(run.inbox[: run.read])
    if head:
        tr.translate(head)
    while True:
        *lines, held = (held + spool.read()).split(b"\n")
        for line in lines:
            pos += len(line) + 1
            raw_ev = parse_json(line.removesuffix(b"\r"))
            if is_pi:
                consumed.update(pi.consumed_seqs(raw_ev))
            event = tr.translate(raw_ev)
            if event.get("type") == "assistant" and event["message"].get("usage"):
                paid[event["message"].get("id")] = cost(event["message"])
            match event.get("type"):
                case "result":
                    result = event
                case "ccu.head":
                    at = event.get("head")
                case "ccu.exit":
                    exited = event
                case _ if pos > start:
                    progress = summary(event) or progress
        if exited:
            ex = dict({"head": at} | exited if at else exited)
            if consumed:
                ex["consumed"] = sorted(consumed)
            if done := ended_from(run, (h, 0, result, ex, None, paid, pos), Path(spool.name)):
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
    rid = effect.data["release"].removeprefix("release-")
    ended = sub if isinstance(sub := state.subjects.get(rid), Run) else None
    return "host.released", effect.data["release"], await host_driver(head).release(stream, head, state, run=ended)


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
        return {}, 0, None, None, None, {}, 0
    raw = stream.read_bytes()
    first, sep, rest = raw.partition(b"\n")
    head = parse_json(first) if sep else {}
    skip, is_pi = len(first) + 1 if sep else len(raw), head.get("driver") == pi.DRIVER
    raw_events = [head, *pi.iter_ndjson(rest)] if sep else list(pi.iter_ndjson(raw))
    tr, consumed = pi.Translator() if is_pi else codex.Translator(), set()
    events = []
    for ev in raw_events:
        if is_pi:
            consumed.update(pi.consumed_seqs(ev))
        events.append(tr.translate(ev))
    rev = list(reversed(events))
    result = next((e for e in rev if e.get("type") == "result"), None)
    exited = next((e for e in rev if e.get("type") == "ccu.exit"), None)
    if exited is not None:
        exited = dict(exited)
        if at := next((e.get("head") for e in rev if e.get("type") == "ccu.head"), None):
            exited = {"head": at} | exited
        if consumed:
            exited["consumed"] = sorted(consumed)
    progress = next((s for s in map(summary, rev) if s), None)
    paid = {m.get("id"): cost(m) for e in events if e.get("type") == "assistant" and (m := e["message"]).get("usage")}
    return head, skip, result, exited, progress, paid, len(raw)


@executor("run.stop")
async def stop(id: str, effect: Effect, state: State) -> Outcome:
    run = state[effect.data["run"]]
    extra = reduce.stopped_outcome(state, run) or {"result": "stopped: no heartbeat through its checks"}
    if not run.stream:
        return "run.ended", run.id, {"outcome": "lost", **extra}
    stream, info = (p := Path(run.stream)), inspect_stream(p)
    head, _, found, _, _, paid, _ = info
    res = await host_driver(head, stream).stop(run, stream, head, state) or found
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
    return ended_from(run, info, stream) or await host_driver(info[0], stream).probe(run, stream, info, id, state)


@executor("run.steer")
async def steer_run(id: str, effect: Effect, state: State) -> Outcome | None:
    run = state.subjects.get(effect.data["run"])
    if not isinstance(run, Run) or not run.open or not run.stream:
        return None
    worker = run.role != "owner"
    drive_id = effect.data.get("drive") or run_drive(state, run, run.lane)
    async with STEERING.setdefault(run.id, asyncio.Lock()):
        if inspect_stream(Path(run.stream))[3] is not None:
            return None
        if worker and not (drive_id and reduce.pi_steerable(run) and not reduce.task_stopped(state, run)):
            return None
        proc = PI_HOST.run_proc(run.id, drive=drive_id if worker else None)
        if proc is None or (worker and proc.resident):
            return None
        pending = list(effect.data.get("seqs") or run.inbox[run.read :]) if worker else list(run.inbox[run.read :])
        if not (unsent := [s for s in pending if s not in proc.sent_seqs]):
            return None
        events = {ev["seq"]: ev for ev in load_events(state, unsent)}
        now = spend.clock(state, time.time(), "%a %b %-d, %-I:%M %p %Z")
        for s in unsent:
            if (ev := events.get(s)) is None:
                break
            mode = "steer" if worker or s in run.wakes else "follow_up"
            payload = json.dumps({"now": now, "events": [ev]}, default=sorted)
            if await PI_HOST._steer_locked(proc, run.id, drive_id if worker else proc.drive, payload, mode):
                break
            proc.sent_seqs.add(s)
        return None


@executor("lane.stop")
async def stop_lane_resident(id: str, effect: Effect, state: State) -> Outcome | None:
    if lane_id := str(effect.data.get("lane") or ""):
        await PI_HOST.stop_lane(lane_id)
    return None
