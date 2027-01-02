from __future__ import annotations

import asyncio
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
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, closing, contextmanager, nullcontext, suppress
from contextvars import ContextVar
from dataclasses import asdict
from datetime import datetime
from functools import partial
from importlib.metadata import distribution
from itertools import groupby
from pathlib import Path
from typing import Any, BinaryIO

from . import codex, config, context, drive, effects, hosts, pi, reduce, spend
from .changes import CHANGE_ID, DRIVE_NOTES, HEX_ID_RE, NO_CLONE, PRE_PUSH, REPOS, Approval, Change, identities, push_guard, repo, spawned
from .effects import HOME, Outcome, executor
from .hosts import BOX, JOB, PROFILES, lane_caps, parse_json, seq
from .log import DriveLog, Log, is_drive_log
from .model import Ask, Decision, Effect, Event, Hold, Lane, Post, Record, Ruling, Run, State, Subject, Task
from .pages import AskSummary, ask_activity, ask_status, ask_summaries, deliverable_items, slotless
from .speak import ROLES, flat, system, told

WARM, ALIVE, STEP, EXIT, PRICES = 240.0, 30.0, 2.0, '{"type":"ccu.exit","code":', PROFILES["prices"]
DETACH_CLAIM = '(umask 077; set -C; echo $$ > "$0") 2> /dev/null || exit 0'
DETACH_END = f'printf \'{EXIT}%s}}\\n\' "$rc"; exit "$rc"'
SENT: dict[str, tuple[str, dict[str, Any]]] = {}
REFRESHING: dict[Path, asyncio.Lock] = {}
PI_PREP: dict[Path, asyncio.Lock] = {}
STEP_TTL, WATCH_LIMIT, SETTLE_BASE, SETTLE_CAP, FRESH_CONTEXT = "24h", 16 * 1024 * 1024, 1.0, 30.0, 60_000
SIGNAL_WRAPPER = (
    'w=$(cat "$1" 2>/dev/null); case "$w" in ""|*[!0-9]*) exit 0;; esac; [ "$w" != "$$" ] '
    '&& case "$(ps -ww -o command= -p "$w" 2>/dev/null)" in *" $1 "*) kill -USR1 "$w" 2>/dev/null;; esac; :'
)
JOB_KEYS = ("github", "github_app")
REMOTE_CONFIG_TTL, REMOTE_CONFIG_TIMEOUT = 300.0, 30.0
STEERING: dict[Any, asyncio.Lock] = {}
PROGRESS: ContextVar[Callable[[str, Mapping[str, Any]], bool] | None] = ContextVar("progress", default=None)
CURRENT: ContextVar[Callable[[], State] | None] = ContextVar("current", default=None)
EMIT: ContextVar[Callable[[str, str, Mapping[str, Any]], Any] | None] = ContextVar("emit", default=None)
SENT_SCOPE: ContextVar[dict[str, tuple[str, dict[str, Any]]] | None] = ContextVar("sent_scope", default=None)
LOG_PATH: ContextVar[Path | None] = ContextVar("ccu_log_path", default=None)
CCU, DROP = "git+https://github.com/yasyf/cc-unichat.git", frozenset("tokens dollars session offset".split())
USAGE = {"input": "input_tokens", "output": "output_tokens", "cache_read": "cache_read_input_tokens"}
USAGE |= {"cache_write": "cache_creation_input_tokens"}
LANE_QUIET = frozenset("pending held run wait asks session driver".split())
TASK_QUIET = frozenset("criteria spec pending shared_work".split())
ITEM_QUIET, RUN_QUIET = frozenset({"wait"}), frozenset({"wait", "dollars"})
ROW_FIELDS = tuple("id kind role status outcome title words head ready queued checks blocked_by".split())
PLUGIN = Path(__file__).with_name("plugin")
MAC_GIT = "/usr/bin/git"
GUARD_HINT = "install or select Git 2.54+ (on macOS, check PATH, /usr/bin/git, and xcode-select)"
PRIVATE = partial(os.open, mode=0o600)
PUBLIC_GIT = "https://github.com"
SECRET = re.compile(
    r"(?i:((?:[?&](?:access_token|token|signature|sig|x-amz-signature|x-amz-credential)=|"
    r"(?:authorization[\"']?\s*[:=]\s*[\"']?(?:bearer|basic)\s+|x-ccu-token[\"']?\s*[:=]\s*[\"']?)))[^&\s\"'\\]+)"
    r"|(?:(?<![\w-])|(?<=\\[nrt]))(?:gh[posur]_|github_pat_|sk-|xox[bp]-|xapp-)[A-Za-z0-9_-]{10,}"
)
PUBLIC_ENV = (
    "PATH TMPDIR SSL_CERT_FILE SSL_CERT_DIR CURL_CA_BUNDLE LANG LC_ALL LC_CTYPE "
    "HTTP_PROXY HTTPS_PROXY NO_PROXY http_proxy https_proxy no_proxy"
).split()
Spool = tuple[Mapping[str, Any], int, Any, Any, str | None, dict[Any, tuple[float, dict[str, int]]], int]


def warm_run(state: State, about: str, now: float, *, since: float = 0.0, driver: str | None = None) -> Run | None:
    r = max((x for x in state.of(Run) if x.about == about and x.finished), key=lambda x: x.finished, default=None)
    if not (r and r.outcome == "ok" and r.session and (r.driver == pi.DRIVER) == (driver == pi.DRIVER)):
        return None
    window = codex.WARM if codex.is_codex(r.model or "") else WARM
    return r if now - r.finished < window and (r.started or 0.0) >= since else None


def session_grown(state: State, prior: Run | None) -> bool:
    if not (prior and prior.context and prior.session):
        return False
    ids = state.linked("run_session", prior.session)
    turns = (r for i in ids if (r := state[i]).about == prior.about and r.finished is not None and r.context)
    base = min(turns, key=lambda r: (r.finished, state.subjects.ordinal(r.id)), default=prior).context
    return prior.context >= base + FRESH_CONTEXT


def live_runs(state: State) -> dict[str, Run]:
    return {r.about: r for r in state.live(Run) if r.role != "judge"}


def live_run(state: State, about: str) -> Run | None:
    ids = state.linked("run_about", about)
    return state[max(ids, key=state.subjects.ordinal)] if ids else None


def task_row(state: State, t: Task, runs: Mapping[str, Run] | None = None) -> dict[str, Any]:
    r = live_run(state, t.id) if runs is None else runs.get(t.id)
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
    live = sorted(reduce.live_tasks(state, ask), key=lambda t: (seq(t.id), t.id))
    last: dict[str, Any] | None = None
    if pub := [p for p in reduce.updates_for(state, ask) if p.ref]:
        last = {"post": (p := pub[-1]).id, "at": spend.clock(state, p.at), "summary": flat(p.doc)[:200]}
        last |= {"lands": spend.clock(state, p.lands)} if p.lands is not None else {}
    return {"running": [task_row(state, t, runs) for t in live], "last_told": last}


def short_row(item: Mapping[str, Any]) -> dict[str, Any]:
    return {k: item[k] for k in ROW_FIELDS if item.get(k) is not None}


def open_row(
    state: State, s: Subject, live: Mapping[str, Run] | bool | None, summaries: Mapping[str, AskSummary]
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
    facts = ask_facts(state, s, live if isinstance(live, Mapping) else None) if live is not None else {}
    return short_row(raw) | facts


def subject_row(s: Subject) -> dict[str, Any]:
    skip = (
        ("brief", "ledger", "briefed", "paused")
        if isinstance(s, Lane)
        else ("kinds", "mail", "operator", "operator_session", "mail_cursor", "mail_anchored")
        if isinstance(s, Ask)
        else ()
    )
    row = {k: v for k, v in asdict(s).items() if k not in skip}
    if isinstance(s, Task) and s.needs.get("node"):
        row["needs"] = {k: v for k, v in row["needs"].items() if k not in TASK_QUIET}
    return row


def ruling_scopes(state: State, subject: Subject, seen: set[str], lane: str | None) -> set[str]:
    get = state.subjects.get

    def lane_up(lid: str) -> Iterator[str]:
        if isinstance(ln := get(lid), Lane) and ln.parent:
            yield ln.parent
        for aid in state.linked("lane_up_ask", lid):
            yield state[state[aid].parent].lane

    def lane_down(lid: str) -> Iterator[str]:
        yield from state.linked("lane_parent", lid)
        for aid in state.linked("lane_down_ask", lid):
            yield state[aid].lane

    family = hosts.reachable((lane,), lane_up) | hosts.reachable((lane,), lane_down) if lane else set()
    if isinstance(subject, Lane):
        seeds = [aid for lid in family for aid in state.linked("lane_ask", lid)]
        up = hosts.reachable(
            seeds, lambda c: (a.parent,) if isinstance(a := get(c), Ask) and a.parent and a.lane in family else ()
        )
        down = hosts.reachable(seeds, lambda c: (k for k in state.linked("ask_parent", c) if state[k].lane in family))
        return seen | family | up | down
    aid = subject.id if isinstance(subject, Ask) else getattr(subject, "ask", None)
    if not aid:
        return seen | family
    up = hosts.reachable((aid,), lambda c: (a.parent,) if isinstance(a := get(c), Ask) and a.parent else ())
    return seen | family | up | hosts.reachable((aid,), lambda c: state.linked("ask_parent", c))


def projection(state: State, about: str) -> dict[str, Any]:
    subject, order = state[about], state.subjects.ordinal
    ids = [about, getattr(subject, "ask", None), getattr(subject, "lane", None)]
    line = [state[id] for id in dict.fromkeys(ids) if id in state.subjects]
    seen, lane = {s.id for s in line}, next((s.id for s in line if isinstance(s, Lane)), None)
    is_lane, is_task = isinstance(subject, Lane), isinstance(subject, Task)
    work = [state[i] for i in sorted(state.linked("lane_open", lane), key=order)] if lane else []
    shown = [s for s in work if s.id not in seen and (not is_task or isinstance(s, Change) and s.repo == subject.repo)]
    open_asks = [s.id for s in shown if isinstance(s, Ask)]
    summaries = ask_summaries(state, asks=open_asks) if open_asks else {}
    rows = [open_row(state, s, True if is_lane else None, summaries) for s in shown]
    fresh, after, told, slim = [], 0.0, [], []
    if not is_task:
        asks = state.linked("lane_ask", lane) if lane else [a.id for a in state.live(Ask) if a.lane is None]
        last = state[next(iter(ol))] if lane and (ol := state.linked("owner_last", lane)) else None
        after = (last.started or 0.0) if last else 0.0
        fids = {rid for aid in asks for rid in state.linked("unseen_run", aid) if state[rid].about not in seen}
        fresh = [state[rid] for rid in sorted(fids, key=order)]
        open_tids = {tid for aid in asks for tid in state.linked("ask", aid) if tid not in seen}
        tasks = [state[tid] for tid in sorted(open_tids | {r.about for r in fresh}, key=order)]
        rids = {rid for tid in open_tids for rid in state.linked("run_of", tid)}
        runs = [r for rid in sorted(rids, key=order) if (r := state[rid]).role != "judge"]
        gens = hosts.generations(state, tasks)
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
    scopes = ruling_scopes(state, subject, seen, lane)
    cand = {i for sc in scopes for i in state.linked("ruling_scope", sc)} | set(state.linked("ruling_global", ""))
    applying = [state[rid] for rid in sorted(cand, key=order) if not state.linked("ruling_sup", rid)]
    out = {"subject": subject_row(subject), "lineage": [subject_row(s) for s in line[1:]]}
    holds = [
        {"id": (h := state[hid]).id, "why": h.why, "frees": spend.clock(state, h.wait.deadline)}
        for hid in sorted(state.linked("hold", ""), key=order)
    ]
    out |= {"open": rows} | ({} if is_task else {"tasks": told, "runs": slim}) | ({"holds": holds} if holds else {})
    out |= {"caps": lane_caps(state, subject)} if is_lane else {}
    n = subject.needs if isinstance(subject, Task) else {}
    r_about = (state[i] for i in sorted(state.linked("run_of", about), key=order)) if is_task else ()
    tries = [r for r in r_about if r.finished is not None]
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


def _sent() -> dict[str, tuple[str, dict[str, Any]]]:
    return SENT if (scoped := SENT_SCOPE.get()) is None else scoped


def replay_remembering_sent(log: Log) -> State:
    state = log.replay()
    _sent().update(log.sent())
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
    base, forked = ("owner" if fork is not None else role), fork is not None
    session, profile, src = PROFILES["session"], PROFILES["role"][base], PROFILES["role"][role]
    rules, effort = role_rules(base, project_rules, repo=None if forked else repo), effort or profile["effort"]
    if not forked and pi.is_pi(role, profile, model, task_model=task_model):
        pi.resolve_packages(profile)
        prov, mod = pi.resolve_model(role, profile, model, task_model=task_model)
        cmd = pi.pi_argv(prov, mod, effort, profile, resume=resume, skills=pi_skills(role), local=local)
        return cmd, rules.encode()
    cands = (task_model, profile["model"], src["model"], model) if forked else ()
    picked = next((m for m in cands if m and codex.is_codex(m)), task_model or profile["model"])
    if forked or codex.is_codex(picked):
        raw = profile.get("instructions")
        inst = (p if (p := Path(raw)).is_absolute() else codex.PACKAGE / p) if raw else None
        mcp = [f"mcp_servers.{n}={codex.mcp_server(s)}" for n, s in profile.get("mcp", {}).items()]
        cfg = [*profile.get("codex_config", ()), *mcp, *([codex.gate(src["verbs"])] if forked else ())]
        tail, res = (("--ephemeral", "fork", fork) if fork is not None else ()), (None if forked else resume)
        return codex.argv(picked, effort, rules, resume=res, instructions=inst, config=cfg, tail=tail), b""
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
    blocked = config.kept() | {"CCU_URL"} | ({"OPENAI_API_KEY", "EXA_API_KEY"} - set(allow))
    prefixes = ("CLAUDE_CODE_SESSION", "CLAUDECODE")
    env = {k: v for k, v in os.environ.items() if k not in blocked and not k.startswith(prefixes)} | dict(extra or ())
    env |= {"GIT_CONFIG_PARAMETERS": push_guard(HOME, env.get("GIT_CONFIG_PARAMETERS", ""))}
    if verify:
        await verify_push_guard(env, HOME)
    return env


def mcp_allow(profile: Mapping[str, Any]) -> set[str]:
    return set(re.findall(r"\$\{([A-Za-z_]\w*)(?::?-[^}]*)?\}", json.dumps(profile.get("mcp", {}))))


async def pi_auth(
    role: str, profile: Mapping[str, Any], lane_model: str | None, task_model: str | None = None
) -> tuple[set[str], dict[str, str]]:
    prov = pi.resolve_model(role, profile, lane_model, task_model=task_model)[0]
    key = await config.secret("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_API_KEY") if prov == "anthropic" else ""
    return ({"OPENAI_API_KEY"} if prov == "openai" else set()), ({"ANTHROPIC_API_KEY": key} if key else {})


async def pi_secrets(
    role: str, profile: Mapping[str, Any], lane_model: str | None, *, task_model: str | None = None
) -> dict[str, str]:
    await remember_secrets()
    extra_allow, extra_env = await pi_auth(role, profile, lane_model, task_model)
    allow = mcp_allow(profile) | extra_allow
    names = (config.settings()["secrets"].keys() | allow) - config.kept() - ({"OPENAI_API_KEY", "EXA_API_KEY"} - allow)
    return {k: v for k in sorted(names) if (v := os.environ.get(k))} | extra_env


def hook_packs(profile: Mapping[str, Any], *, is_pi: bool) -> str:
    more = (str(PLUGIN),) if profile.get("plugin") else ()
    return os.pathsep.join((*PROFILES["session"]["pi_packs" if is_pi else "packs"], *more))


def pi_skills(role: str) -> tuple[Path, ...]:
    return (PLUGIN / "skills" / "authoring-decisions",) if role in ("research", "operator", "design") else ()


async def environment(
    run: str,
    role: str,
    *,
    verify: bool = False,
    lane_model: str | None = None,
    task_model: str | None = None,
    drive: str | None = None,
) -> dict[str, str]:
    session, profile = PROFILES["session"], PROFILES["role"][role]
    is_pi = pi.is_pi(role, profile, lane_model, task_model=task_model)
    is_codex = not is_pi and codex.is_codex(task_model or profile["model"])
    extra = {"CODEX_HOME": str(codex.prepare_home(HOME / "codex"))} if is_codex else {}
    dr = drive if drive is not None else hosts.DRIVE.get()
    hooks = {
        "CCU_RUN": run,
        **({"CCU_DRIVE": dr} if dr else {}),
        "HOOKS_CCU": str(Path(sys.executable).with_name("ccu")),
        "HOOKS_CCU_RUN": run,
        "HOOKS_CCN_REPOS": os.pathsep.join(str(r.clone) for r in REPOS.values() if r.clone),
        "HOOKS_CCN_LEDGER_NOTE": "off",
        "CAPT_HOOK_PACKS": hook_packs(profile, is_pi=is_pi),
    }
    allow = mcp_allow(profile)
    if is_pi:
        verbs = () if role == "owner" else profile.get("verbs", ("show", "problem", "tell"))
        agent_dir, sess_dir = pi.prepare_home(HOME / "pi", role, profile, verbs)
        extra |= {"PI_CODING_AGENT_DIR": str(agent_dir), "PI_CODING_AGENT_SESSION_DIR": str(sess_dir)}
        pi_allow, pi_key = await pi_auth(role, profile, lane_model, task_model)
        allow |= pi_allow
        extra |= pi_key | PROFILES["pi"].get("env", {})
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
        err_log = Path(r.stream).with_suffix(".log") if r.stream and r.outcome != "ok" and not r.result else None
        lines = err_log.read_text().strip().splitlines() if not task.why and err_log and err_log.is_file() else ()
        why = {"why": task.why or lines[-1]} if task.why or lines else {}
        wid = task.needs.get("work") if task.needs.get("node") in ("check", "review") else None
        work = w if isinstance(w := state.subjects.get(wid or ""), Task) else None
        kids = tuple(work.needs.get("children") or ()) if work else ()
        glast = hosts.latest_run(state, task.id) if kids and kids[-1] == task.id and task.outcome == "ok" else None
        wr = hosts.latest_run(state, work.id) if work and glast and glast.id == r.id else None
        art = {"work": {"task": work.id, "run": wr.id}} if wr and wr.result is not None else {}
        consumed = {s for s in (event.data.get("consumed") or ()) if type(s) is int}
        unread = [s for s in r.inbox[r.read :] if s not in consumed] if event.kind == "run.ended" else []
        missed = (
            [e.seq for e in log.events(unread) if e.kind == "task.answered" and e.subject == task.id]
            if log and unread
            else []
        )
        extra = ({"changes": changes} if changes else {}) | ({"unconsumed_replies": missed} if missed else {})
        return {"task": task.id, "outcome": task.outcome} | extra | why | art
    if event.kind == "decision.answered" and isinstance(d := state.subjects.get(event.subject), Decision):
        return ({"question_request_id": d.request_id} if d.request_id else {}) | ({"change": d.change} if isinstance(d, Approval) else {})
    return {}


def load_events(
    state: State, seqs: Sequence[int], *, drive: str | None = None, about: str | None = None
) -> list[dict[str, Any]]:
    path = LOG_PATH.get() or (HOME / "log.db")
    task = state.subjects.get(about or "")
    op_mail = isinstance(task, Task) and task.role == "operator" and "mail" in task.needs
    if not (seqs or op_mail) or not path.is_file():
        return []
    dr = drive if drive is not None else hosts.DRIVE.get()
    if not dr and is_drive_log(path):
        return []
    store = DriveLog(path, readonly=True) if dr else Log(path, readonly=True)
    with closing(store.db):
        log, pick = (store.of(dr) if isinstance(store, DriveLog) else store), list(seqs)
        if op_mail and isinstance(task, Task):
            from .intake import _operator_wakes

            drv, mail, cur_seq = state.subjects.get(task.ask), task.needs["mail"], hosts.seq(task.id)
            op, box = drv.operator if isinstance(drv, Ask) and drv.operator else "operator", f"@{mail}"
            evs = log.page("kind='cci.record' and subject=?", 0, cur_seq + 1, 50, (f"cci:{mail}",))
            addr = [e for e in evs if any(isinstance(t, str) and ("@" not in t or t.endswith(box)) and t.removesuffix(box) == op for t in (e.data.get("to") or ()))]
            prev = next((i for i in range(len(addr) - 1, -1, -1) if addr[i].seq < cur_seq and _operator_wakes(addr[i].data)), -1)
            m = [e.seq for e in addr[prev + 1 :]]
            pick = [*m, *(s for s in pick if s not in m)]
        evs = log.events(pick)
        clean = [{k: v for k, v in e.data.items() if k not in DROP} if e.kind == "run.ended" else e.data for e in evs]
        return [asdict(e) | {"data": d} | returned(state, e, log) for e, d in zip(evs, clean)]


def prompt_inputs(
    state: State, data: Mapping[str, Any], resumed: bool, *, read_limit: int | None = None
) -> tuple[list[dict[str, Any]], str | None, str]:
    from .cli import usage

    run, raw = state[data["run"]], data.get("events", [])
    inbox = run.inbox[run.read : read_limit]
    seqs = [*raw, *(s for s in inbox if s not in raw)]
    events = load_events(state, seqs, about=data["about"])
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


NOTES_MATCH_LIMIT, NOTES_MATCH_TIMEOUT = 8, 10.0
DURABLE_ANSWERS_HEADING = (
    "Durable answers already given on this branch or on what this prompt names; "
    "honor them instead of asking again. `cc-notes answer show <id>` has the full record:"
)


def _notes_error(label: str, why: str) -> None:
    print(f"{time.strftime('%Y-%m-%d %H:%M:%S %Z')} ccu: durable answers lookup failed ({label}): {why}", file=sys.stderr, flush=True)


async def _run_cc_notes(label: str, argv: tuple[str, ...], stdin: str | None = None) -> list[dict[str, Any]]:
    try:
        code, out = await asyncio.wait_for(spawned(*argv, stdin=stdin), NOTES_MATCH_TIMEOUT)
    except TimeoutError:
        return _notes_error(label, "timeout") or []
    except (OSError, UnicodeError) as error:
        return _notes_error(label, type(error).__name__) or []
    if code:
        return _notes_error(label, f"exit {code}") or []
    try:
        return json.loads(out) if out.strip() else []
    except json.JSONDecodeError:
        return _notes_error(label, "invalid json") or []


def _answer_ts(raw: Any) -> float:
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00")).timestamp() if raw else 0.0
    except ValueError:
        return 0.0


def _merge_durable_answers(
    match_batches: Sequence[Sequence[Mapping[str, Any]]],
    list_batches: Sequence[Sequence[Mapping[str, Any]]] = (),
    *,
    cited: Sequence[str] = (),
    standing: Sequence[str] = (),
) -> list[Mapping[str, Any]]:
    active = {r["id"].lower(): r for rows in (*match_batches, *list_batches) for r in rows if not r.get("stale_at")}
    scored: list[tuple[float, float, int, str, Mapping[str, Any]]] = []
    for idx, rows in enumerate(match_batches):
        if live := [(r["id"].lower(), float(r["score"]), r) for r in rows if (r.get("score") or 0) > 0]:
            best = max(sc for _, sc, _ in live)
            scored.extend((-(sc / best), -_answer_ts(r.get("updated_at")), idx, aid, r) for aid, sc, r in live)
    scored.sort(key=lambda item: item[:4])
    by_prefix = [active[hits[0]] for p in (*cited, *standing) if len(hits := [aid for aid in active if aid.startswith(p)]) == 1]
    seen_id, seen_body, picked = set[str](), set[tuple[str, str]](), list[Mapping[str, Any]]()
    for row in [*by_prefix, *(r for *_, r in scored)]:
        aid = row["id"].lower()
        content = (" ".join((row.get("title") or "").split()), " ".join((row.get("body") or "").split()))
        if aid in seen_id or (any(content) and content in seen_body):
            continue
        seen_id.add(aid)
        if any(content):
            seen_body.add(content)
        picked.append(row)
        if len(picked) >= NOTES_MATCH_LIMIT:
            break
    return picked


async def durable_answers_for(brief: str, repo_name: str | None, drive_id: str) -> str:
    drive_repos, standing = DRIVE_NOTES.get(drive_id, ((), ())) if drive_id else ((), ())
    task_clone = [r.clone.expanduser().resolve(strict=False)] if repo_name and (r := REPOS.get(repo_name)) and r.clone else []
    stores = list(dict.fromkeys([*task_clone, *drive_repos]))
    cited = list(dict.fromkeys(m.group(0).lower() for m in HEX_ID_RE.finditer(brief or "")))
    if not stores or not ((brief or "").strip() or standing):
        return ""
    m_tasks = [_run_cc_notes(f"store[{i}]", ("cc-notes", "-R", str(c), "answer", "match", "--json", "--label", "scope:durable", "--limit", str(NOTES_MATCH_LIMIT), "-"), brief) for i, c in enumerate(stores)] if (brief or "").strip() else []
    l_tasks = [_run_cc_notes(f"store[{i}]", ("cc-notes", "-R", str(c), "answer", "list", "--json", "--label", "scope:durable")) for i, c in enumerate(stores)] if cited or standing else []
    res = await asyncio.gather(*m_tasks, *l_tasks)
    if not (picked := _merge_durable_answers(res[: len(m_tasks)], res[len(m_tasks) :], cited=cited, standing=standing)):
        return ""
    parts = [f"{h}\n{b}" if (b := (r.get("body") or "").strip()) else h for r in picked for h in (f"{r['id']} {(r.get('title') or '').strip()}".strip(),)]
    return "\n\n".join([DURABLE_ANSWERS_HEADING, *parts])


JOB_PY = (
    "import contextlib, json, os, re, signal, subprocess, sys, tempfile\n"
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
    "            out = (out + re.sub('[A-Za-z0-9+/=]{200,}', '[encoded data]', line))[-32000:]\n"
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
        raw = await output(*remote("keys", "push", *scoped, machine))
    else:
        valid_signer = isinstance(signer, list) and bool(signer) and all(isinstance(a, str) and a for a in signer)
        if not (isinstance(url, str) and url.strip() and valid_signer):
            raise RuntimeError("remote credential_url and credential_grant must both be configured")
        repo_args = ["--repo", r] if (r := repo_name or PROFILES["hosts"].get("box_repo")) else []
        argv = [*signer, "--run", run_id, "--box", machine, *repo_args, "--ttl", STEP_TTL]
        if not (grant := (await output(*argv, err_only=True)).decode().strip()):
            raise RuntimeError(f"credential grant command returned empty output for {machine}")
        push = remote("keys", "push", *scoped, "--credential-url", url.strip(), "--credential-grant-file", "-", machine)
        raw = await output(*push, stdin=f"{grant}\n")
    if missing := sorted(set(parse_json(raw).get("missing") or ()) - {"github_app"}):
        raise RuntimeError(f"{machine} missing required keys: {', '.join(missing)}")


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


def remote_ccu() -> str:
    if spec := remote_config().get("ccu"):
        return spec
    info = json.loads(distribution("cc-unichat").read_text("direct_url.json") or "{}")
    if sha := info.get("vcs_info", {}).get("commit_id"):
        return f"{CCU}@{sha}"
    raise RuntimeError("no installed cc-unichat commit; set [remote].ccu")


def remote(*verb: str) -> list[str]:
    return [*(cc := remote_config())["command"], *verb, *cc.get("flags", [])]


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


def head_hooks(tree: str, ref: str, *, base: bool = True, pushes: bool = False) -> tuple[str, str]:
    t, hook = shell_path(tree), "'hook.ccu-head.event'='pre-push' 'hook.ccu-head.command'='cat >> $ccu_r; :'"
    pre, nb = (f"ccu_b=$(git -C {t} rev-parse HEAD 2>/dev/null); ", '${ccu_b:+"$ccu_b"} ') if ref and base else ("", "")
    push = (
        f'ccu_n=$(git -C {t} rev-list --count "$ccu_h" --not {nb}--remotes=origin 2>/dev/null); '
        f'[ "${{ccu_n:-0}}" -gt 0 ] && {{ git -C {t} push -q origin "$ccu_h":{shlex.quote(ref)} >&2 || ccu_f=1; }}; '
        f"ccu_p=$({{ git -C {t} log -g --remotes --grep-reflog='update by push' --format=%H; "
        f"""[ -s "$ccu_r" ] && git -C {t} ls-remote origin $(awk '{{print $3}}' "$ccu_r"); }} 2>/dev/null | """
        """awk 'NR == FNR {s[$1]; next} $2 in s {h = $2} END {print h}' - "$ccu_r"); rm -f "$ccu_r"; """
    )
    wf = shlex.quote(json.dumps(f"exit push to {ref.removeprefix('refs/heads/')} failed"))
    no_push = (
        f'[ "$rc" = 0 ] && {{ [ "$ccu_f" ] && ccu_w={wf} || {{ [ "$ccu_b" ] && [ -z "$ccu_p" ] && '
        """ccu_w='"pushed nothing"'; }; } && { printf '{"type":"ccu.head","why":%s}\\n' "$ccu_w"; rc=1; }; """
    ) * pushes
    return (f'ccu_r=$(mktemp); export GIT_CONFIG_PARAMETERS="{hook} $GIT_CONFIG_PARAMETERS"; ' if ref else "") + pre, (
        f"ccu_h=$(git -C {t} rev-parse HEAD 2>/dev/null); {push if ref else 'ccu_p=$ccu_h; '}"
        f"""[ -n "$ccu_p" ] && printf '{{"type":"ccu.head","head":"%s"}}\\n' "$ccu_p"; {no_push}"""
    )


def detach_script(*, setup: str = "", pre: str = "", post: str = "", tidy: str = "", fifo: str = "") -> str:
    run_cmd, kill_p = '"$@"; rc=$?', ""
    if fifo:
        run_cmd = (
            's=0; trap \'trap "" USR1; s=1; kill -TERM "$p" 2>/dev/null\' USR1; '
            f'"$@" 0<>{shlex.quote(fifo)} & p=$!; printf \'{{"type":"ccu.pid","pid":%s}}\\n\' "$p"; '
            'wait "$p"; rc=$?; [ "$s" = 1 ] && { wait "$p" 2>/dev/null; rc=0; }'
        )
        kill_p = 'kill -TERM "$p" 2>/dev/null; '
    return (
        f"{DETACH_CLAIM}; {setup}{pre}tidy() {{ :; {tidy}}}; trap 'trap \"\" TERM; {kill_p}tidy; exit 143' TERM; "
        f"{run_cmd}; trap '' TERM USR1; {post}tidy >&2; {DETACH_END}"
    )


def detach(
    argv: list[str],
    stream: Path,
    stdin: bytes,
    gate: Path,
    env: Mapping[str, str] | None = None,
    trees: Sequence[Path] = (),
    record: str | None = None,
    *,
    fifo: bool = False,
    cleanup: Sequence[Path] = (),
) -> int:
    if gate.exists():
        return int(gate.read_text())
    fed, err, cwd = stream.with_suffix(".in"), stream.with_suffix(".log"), trees[0] if trees else stream.parent
    tidy = "cd /; " * bool(trees) + "".join(
        (f"git -C {q} worktree remove --force {q}; " if (t / ".git").is_file() else f"rm -rf {q}; ")
        for t in trees
        for q in (shlex.quote(str(t)),)
    )
    tidy += f"rmdir {shlex.quote(str(trees[0].parent))}; " if trees else ""
    tidy += "".join(f"rm -f {shlex.quote(str(p))}; " for p in (*(fed,) * fifo, *cleanup))
    pre, post = head_hooks(str(trees[0]), record) if trees and record is not None else ("", "")
    script = detach_script(pre=pre, post=post, tidy=tidy, fifo=str(fed) if fifo else "")
    cmd = ["sh", "-c", script, str(gate), *argv]
    made = fifo and not fed.exists()
    if made:
        os.mkfifo(fed, 0o600)
        os.chmod(fed, 0o600)
    elif not fifo:
        write_private(fed, stdin, "wb")
    try:
        with (
            open(os.devnull if fifo else fed, "rb") as feed,
            open(stream, "ab", opener=PRIVATE) as out,
            open(err, "ab", opener=PRIVATE) as log,
        ):
            return subprocess.Popen(
                cmd, stdin=feed, stdout=out, stderr=log, env=env, cwd=cwd, start_new_session=True
            ).pid
    except BaseException:
        if made:
            fed.unlink(missing_ok=True)
        raise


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
            env = await inherited_env(
                {"CCU_RUN": data["run"]} | ({"CCU_DRIVE": dr} if (dr := hosts.DRIVE.get()) else {}),
                verify=not gate.exists(),
            )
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
            await output(*remote("step", head["host"]), "--", "uv", "tool", "install", "-q", "-p", "3.13", remote_ccu())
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


def _steer_key(run_id: str, drive: str = "") -> Any:
    return (drive, run_id) if drive else run_id


async def pi_rpc(
    out_file: Path,
    command: str,
    *,
    timeout: float = 15.0,
    pgid: int | None = None,
    boot: bool = False,
    stopped: Callable[[], str | None] | None = None,
    box: tuple[str, str] | None = None,
    wake: Callable[[], Awaitable[None]] | None = None,
    **fields: Any,
) -> dict[str, Any]:
    fifo, loop = out_file.with_suffix(".in"), asyncio.get_running_loop()
    rid = str(fields.pop("id", "") or f"ccu-{uuid.uuid4().hex[:12]}")
    payload = json.dumps({"id": rid, "type": command, **fields}, ensure_ascii=False).encode("utf-8") + b"\n"
    deadline, step = loop.time() + timeout, 0.01

    def fail(err: str) -> dict[str, Any]:
        return {"type": "response", "command": command, "success": False, "error": err}

    while True:
        if stopped and (why := stopped()):
            raise RuntimeError(why)
        pos = out_file.stat().st_size if out_file.is_file() else 0
        if box is not None:
            try:
                await remote_fifo_write(box[0], box[1], payload)
            except (RuntimeError, TimeoutError, OSError) as err:
                return fail(str(err))
            deadline = loop.time() + timeout
            break
        if await pi.fifo_write(fifo, payload, timeout=max(0.1, deadline - loop.time())):
            break
        if not boot or (pgid is not None and not pi.alive(pgid)) or loop.time() >= deadline:
            return fail(pi.err_tail(out_file, f"{command} failed"))
        await effects.wait(min(step, max(0.01, deadline - loop.time())))
        step = min(step * 1.5, 0.05)
    if not out_file.is_file():
        return fail(pi.err_tail(out_file, f"{command} failed"))
    with out_file.open("rb") as spool, nullcontext(wake) if wake else watched(spool) as wait:
        spool.seek(pos)
        held = b""
        while True:
            *lines, held = (held + spool.read()).split(b"\n")
            for line in lines:
                ev = parse_json(line.removesuffix(b"\r"))
                if ev.get("type") == "response" and ev.get("id") == rid:
                    return ev
                if ev.get("type") == "ccu.exit":
                    return fail(pi.err_tail(out_file, f"pi exited ({ev.get('code')})"))
            if stopped and (why := stopped()):
                raise RuntimeError(why)
            if (rem := deadline - loop.time()) <= 0:
                return fail(f"{command} timed out")
            if pgid is not None and not pi.alive(pgid):
                if not (tail := spool.read()):
                    return fail(pi.err_tail(out_file))
                held += tail
                continue
            with suppress(TimeoutError):
                await asyncio.wait_for(wait(), min(rem, 0.05) if (pgid is not None or stopped) else rem)


async def pi_state(out_file: Path, *, timeout: float = 5.0, pgid: int | None = None) -> Mapping[str, Any] | None:
    r = await pi_rpc(out_file, "get_state", timeout=timeout, pgid=pgid)
    return d if r.get("success") and isinstance(d := r.get("data"), Mapping) else None


async def start_local_pi(
    id: str,
    data: Mapping[str, Any],
    state: State,
    stream: Path,
    gate: Path,
    head: dict[str, Any],
    cur: Run,
    profile: Mapping[str, Any],
    bound: Lane | None,
    sub: Subject | None,
    rules: str,
    effort: str,
    picked: str | None,
    node: str | None,
    resuming: bool,
) -> Outcome:
    run_id, role, lane_id = cur.id, data["role"], bound.id if bound is not None else None
    drive_id = data.get("drive") if isinstance(data.get("drive"), str) and data.get("drive") else hosts.DRIVE.get()
    is_res = bound is not None and lane_id is not None and pi.is_resident(role, profile, bound.model)
    repo_name, task_model = (sub.repo, sub.model) if isinstance(sub, Task) else (None, None)
    provider, model_id = pi.resolve_model(role, profile, picked, task_model=task_model)
    watermark = int(head["read"]) if "read" in head else len(cur.inbox)
    def started_out(pid: Any, model: Any, sid: Any) -> Outcome:
        info = {"stream": str(stream), "pid": pid, "host": "local", "model": model, "session": sid}
        return "run.started", run_id, info | {"driver": pi.DRIVER, "read": watermark}
    if pi.span_started(stream, run_id):
        pid = head.get("pi_pid") or pi.ccu_pid(stream) or read_pid(gate)
        return started_out(pid, head.get("model") or model_id, head.get("session"))
    sys_rules = role_rules(role, rules, repo=repo_name)
    hooks = (hook_packs(profile, is_pi=True), str(PLUGIN.resolve()) if profile.get("plugin") else "")
    pi_cfg = (pi.mcp_flags(profile), pi.resolve_packages(profile), pi.resolve_args(profile), profile.get("args", ()))
    cfg = pi.config_fingerprint(provider, model_id, effort, sys_rules, *pi_cfg, hooks, PROFILES["pi"].get("env", {}))
    live_meta: dict[str, Any] | None = None
    events_only, prior_sent = False, None
    if is_res and bound is not None and lane_id is not None:
        finished = [r for r in state.of(Run) if r.about == data["about"] and r.finished is not None and r.id != run_id]
        last = max(finished, key=lambda r: r.finished, default=None)
        ran = max((r for r in finished if r.stream), key=lambda r: r.finished, default=None)
        curated_fresh = bool(last and (last.started or 0.0) < bound.curated or ran and ran.driver != pi.DRIVER)
        curated_fresh |= session_grown(state, last)
        meta = pi.read_meta(HOME, lane_id, drive_id)
        m_out, m_pgid = Path(p) if isinstance(p := meta.get("out"), str) and p else None, meta.get("pgid")
        if m_out and await ours(m_pgid, m_out):
            st = None if curated_fresh or meta.get("config") != cfg else await pi_state(m_out, pgid=m_pgid)
            if st is not None and (st.get("isStreaming") or st.get("isCompacting")):
                await pi_rpc(m_out, "clear_queue", timeout=5.0, pgid=m_pgid)
                await pi_rpc(m_out, "abort", timeout=5.0, pgid=m_pgid)
                st = await pi_state(m_out, pgid=m_pgid)
            if st is None or st.get("isStreaming") or st.get("isCompacting"):
                await pi.terminate_group(m_pgid, meta.get("pi_pid"))
                pi.meta_path(HOME, lane_id, drive_id).unlink(missing_ok=True)
            else:
                if (st.get("pendingMessageCount") or 0) > 0:
                    await pi_rpc(m_out, "clear_queue", timeout=5.0, pgid=m_pgid)
                live_meta = meta
        sid_hint = head.get("session") or bound.session or (live_meta.get("session") if live_meta else None)
        resume_sid = None if curated_fresh else (str(sid_hint) if sid_hint else None)
        sent_run, prev = _sent().get(data["about"], (None, {}))
        events_only = last is not None and not curated_fresh and sent_run == last.id and bool(live_meta or resume_sid)
        prior_sent = prev if events_only else None
    else:
        resume_sid = p.session if resuming and (p := warm_run(state, data["about"], time.time(), driver=pi.DRIVER)) else None
    current, body = await prepare_prompt(
        state, data, bound, events_only=events_only, prior_sent=prior_sent, read_limit=watermark
    )
    work_id = sub.needs.get("work") if isinstance(sub, Task) and node == "review" else None
    wrun = hosts.latest_run(state, work_id) if work_id else None
    ref = hosts.work_ref(sub, wrun.head if wrun else None, False) if isinstance(sub, Task) else None
    reattach = not is_res and gate.exists()
    trees = await checkouts(id, repo_name, ref) if not is_res and not reattach and profile.get("checkout") else []
    rec = (
        (f"refs/heads/ccu/{id}" if not repo_name or repo(repo_name).clone else "") if node == "work" and trees else None
    )
    spawned_pgid = spawned_pid = reattach_idle = None
    created: list[Path] = []
    base_head = {"type": "ccu.start", "driver": pi.DRIVER, "host": "local", "model": model_id, "run": run_id}
    base_head |= {"read": watermark} | ({"lane": lane_id} if lane_id else {}) | ({"drive": drive_id} if drive_id else {})
    check_stop = partial(stopped_reason, state, cur)
    agent_dir = HOME / "pi" / "agents" / role
    async def stop_spawned(target: tuple[int | None, int | None] | None = None) -> None:
        nonlocal spawned_pgid
        pg, pid = target or (spawned_pgid, spawned_pid)
        spawned_pgid = None
        if pg is not None:
            await pi.terminate_group(pg, pid)
            if not is_res:
                gate.unlink(missing_ok=True)
            elif lane_id is not None and pi.read_meta(HOME, lane_id, drive_id).get("pgid") == pg:
                pi.meta_path(HOME, lane_id, drive_id).unlink(missing_ok=True)
    try:
        async with PI_PREP.setdefault(agent_dir, asyncio.Lock()):
            try:
                if live_meta is not None:
                    out_file, pgid, sid = Path(live_meta["out"]), live_meta["pgid"], live_meta.get("session")
                    pi_pid = live_meta.get("pi_pid") or pgid
                elif reattach:
                    out_file, pgid = stream, read_pid(gate)
                    if not await ours(pgid, stream) or (st := await pi_state(out_file, timeout=30.0, pgid=pgid)) is None:
                        raise RuntimeError(pi.err_tail(stream, "local pi exited before prompt"))
                    pi_pid, sid = pi.ccu_pid(out_file) or pgid, str(st.get("sessionId") or head.get("session") or "") or None
                    if st.get("isStreaming"):
                        return started_out(pi_pid, head.get("model") or model_id, sid)
                    reattach_idle = None if (st.get("isCompacting") or st.get("pendingMessageCount")) else (pgid, pi_pid)
                else:
                    local_env = await environment(run_id, role, verify=True, lane_model=picked, task_model=task_model, drive=drive_id)
                    sess_dir = Path(local_env["PI_CODING_AGENT_SESSION_DIR"])
                    if trees:
                        roots = {var: r.split("/")[1] for var, r in PROFILES["session"]["roots"].items()}
                        local_env |= {v: str(t) for v, n in roots.items() for t in trees if t.name == n}
                    if is_res and lane_id is not None:
                        out_file = HOME / "pi" / f"{pi.meta_path(HOME, lane_id, drive_id).stem}-{uuid.uuid4().hex[:8]}.jsonl"
                        run_file: Path | None = out_file.with_suffix(".run")
                        local_env["CCU_RUN_FILE"] = str(run_file)
                    else:
                        out_file, run_file = stream, None
                    sys_file = out_file.with_suffix(".sys.md") if sys_rules else None
                    resume_arg = pi.session_arg(sess_dir, resume_sid) if resume_sid and not is_res else None
                    new_sid = None if resume_arg else (resume_sid or str(uuid.uuid4()))
                    if not is_res:
                        pi.write_atomic(stream, json.dumps(base_head | {"session": resume_sid or new_sid}) + "\n", mode=0o600)
                    if sys_file is not None:
                        pi.write_atomic(sys_file, sys_rules.encode("utf-8"), mode=0o600)
                        created.append(sys_file)
                    cleanup = [p for p in (sys_file, run_file) if p is not None]
                    cmd = pi.pi_argv(
                        provider, model_id, effort, profile, session_dir=sess_dir, session_id=new_sid,
                        resume=resume_arg, sys_file=sys_file, skills=pi_skills(role),
                    )
                    guard_stopped(state, cur)
                    pgid = spawned_pgid = detach(
                        cmd, out_file, b"", out_file.with_suffix(".pid"), local_env, trees, rec, fifo=True, cleanup=cleanup
                    )
                    created.extend(p for p in (out_file.with_suffix(".in"), run_file) if p is not None)
                    meta = {"session": new_sid, "pgid": pgid, "out": str(out_file), "config": cfg}
                    if is_res and lane_id is not None:
                        pi.write_meta(HOME, lane_id, meta, drive_id)
                    resp = await pi_rpc(out_file, "get_state", timeout=120.0, pgid=pgid, boot=True, stopped=check_stop)
                    if not resp.get("success"):
                        raise RuntimeError(str(resp.get("error") or pi.err_tail(out_file, "local pi exited before get_state")))
                    got_sid = d.get("sessionId") if isinstance(d := resp.get("data"), Mapping) else None
                    sid = str(got_sid or new_sid or resume_sid or "") or None
                    pi_pid = spawned_pid = pi.ccu_pid(out_file) or pgid
                    if is_res and lane_id is not None:
                        pi.write_meta(HOME, lane_id, meta | {"session": sid, "pi_pid": pi_pid}, drive_id)
                await pi.verify_packages(agent_dir, profile, spawned)
            except BaseException as err:
                await stop_spawned(reattach_idle if isinstance(err, Exception) else None)
                raise
        guard_stopped(state, cur)
        if is_res:
            pi.write_atomic(out_file.with_suffix(".run"), run_id + "\n", mode=0o600)
            has_off = head.get("resident") == str(out_file) and "offset" in head
            start_off = int(head["offset"]) if has_off else (out_file.stat().st_size if out_file.is_file() else 0)
            row = base_head | {"session": sid, "pi_pid": pi_pid, "pgid": pgid, "resident": str(out_file)}
            pi.write_atomic(stream, json.dumps(row | {"offset": start_off}) + "\n", mode=0o600)
        resp = await pi_rpc(out_file, "prompt", message=body.decode(), timeout=30.0, pgid=pgid, stopped=check_stop)
        if not resp.get("success"):
            raise RuntimeError(str(resp.get("error") or "pi prompt failed"))
    except BaseException:
        await stop_spawned()
        for p in created:
            p.unlink(missing_ok=True)
        if trees and not reattach:
            await cleanup_checkouts(id, gate)
        raise
    if current is not None and role == "owner":
        _sent()[data["about"]] = (run_id, current)
    return started_out(pi_pid, model_id, sid)


@executor("run.start")
async def start(id: str, effect: Effect, state: State) -> Outcome:
    data, stream = effect.data, HOME / "runs" / f"{id}.jsonl"
    gate, step_gate = stream.with_suffix(".pid"), stream.with_suffix(".step")
    head, cur = header(stream)[0], state[data["run"]]
    pi_live = head.get("driver") == pi.DRIVER and pi.span_started(stream, data["run"])
    started_before = gate.exists() or step_gate.exists() or pi_live
    if not started_before and (not cur.open or reduce.task_stopped(state, cur)):
        park_err = None
        if (ws := head.get("workspace")) and (head.get("resumed") or not head.get("kept")):
            RESERVED[ws] = data["run"]
            try:
                keep = bool(head.get("resumed")) and not reduce.lane_stopped(state, reduce.lane_of_run(state, cur))
                park_err = await park_box(ws, suspend=keep)
            finally:
                unreserve(data["run"])
        extra = reduce.stopped_outcome(state, cur) or {"outcome": "stopped", "result": "stopped before start"}
        return "run.ended", data["run"], extra | ({"result": f"{extra['result']}; {park_err}"} if park_err else {})
    if not (started_before or head.get("workspace")) and spend.stopped(state, cur, time.time()):
        return "run.held", data["run"], dict(data)
    stream.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if data["role"] == JOB:
        return await start_job(id, data, state, stream, gate, head)
    role, profile, read = data["role"], PROFILES["role"][data["role"]], len(cur.inbox)
    bound = lane if isinstance(lane := state.subjects.get(data.get("lane") or ""), Lane) else None
    found: dict[str, Any] | None = None
    started = False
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
            return await start_local_pi(
                id, data, state, stream, gate, head, cur, profile, bound, sub, rules, effort, picked, node, resuming
            )
        env_kw: dict[str, Any] = {"verify": not gate.exists(), "lane_model": picked, "task_model": task_model}
        local = {} if sprite else await environment(data["run"], role, **env_kw)
        since = bound.curated if owner and bound else 0.0
        prior = warm_run(state, data["about"], time.time(), since=since) if resuming and not sprite else None
        resume, events_only, sent = prior.session if prior else None, False, None
        drive_id = hosts.DRIVE.get()
        if owner and prior is not None:
            sent_run, prior_sent = _sent().get(data["about"], (None, {}))
            keep = sent_run == prior.id and not session_grown(state, prior)
            events_only, sent, resume = (True, prior_sent, resume) if keep else (False, None, None)
        current, body = await prepare_prompt(
            state, data, bound, events_only=events_only, prior_sent=sent, read_limit=read
        )
        root, resume_note = not (bound and bound.parent), list[str]()
        if sprite and not head and not fresh:
            if cur.host and cur.workspace:
                found = {"host": cur.host, "workspace": cur.workspace, "step": None, "session": cur.session}
            else:
                found = await kept(state, data["about"], data["run"], resume_note, resume_pi=is_pi and resuming)
        if resume_note:
            body = json.dumps(json.loads(body) | {"resume_note": resume_note[0]}, default=sorted).encode()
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
            head |= {"step": found["step"] or step} | ({"driver": pi.DRIVER, "run": data["run"]} if is_pi else {})
            head |= {"session": resume} if is_pi and resume else {}
            head |= {"resumed": True} if found.get("resumed") else {}
            head |= {"fifo": found["fifo"]} if is_pi and found.get("fifo") else {}
            head |= {"drive": drive_id} if is_pi and drive_id else {}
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
                    step_cmd = remote("step", head["host"])
                    await output(*step_cmd, "--", "uv", "tool", "install", "-q", "-p", "3.13", remote_ccu())
                    await output(*step_cmd, "--", "sh", "-c", identities()[0])
                    if not baked or (ref and at):
                        prep = box_script(None, ref, repo_name)
                        if not baked and ref:
                            got = f"cd {at} && git fetch -q --filter=blob:none origin {shlex.quote(ref)}"
                            prep = f"if [ -d {at}/.git ]; then {got} && git checkout -q FETCH_HEAD; else {prep}; fi"
                        elif not baked:
                            prep = f"[ -d {at}/.git ] || ({prep})"
                        await output(*step_cmd, "--", "sh", "-c", prep)
                if found and found["step"]:
                    guard_stopped(state, cur)
                    write_step(stream, str(found.get("pid") or ""), 0)
                    WATCHER.fresh.add((head["host"], head["step"]))
                else:
                    if isinstance(sub, Task) and not resume:
                        if durable := await durable_answers_for(sub.brief, repo_name, drive_id):
                            body += f"\n\n{durable}".encode()
                    extra = dict.fromkeys(("CCU_RUN", "HOOKS_CCU_RUN"), data["run"]) | identities()[1]
                    extra |= {"CCU_URL": effects.URL} if effects.URL else {}
                    extra |= {"CCU_DRIVE": drive_id} if drive_id else {}
                    pi_env, fifo = {}, ""
                    want = bool(at) and (node == "work" or (role == "implement" and not fresh))
                    ref_out, pushes = f"refs/heads/ccu/{id}", bool(profile.get("pushes"))
                    hooks = head_hooks(tree, ref_out, base=not head.get("kept"), pushes=pushes) if want else None
                    if is_pi:
                        secrets = await pi_secrets(role, profile, picked, task_model=task_model)
                        ef = f"/dev/shm/{head['step']}.env"
                        payload = pi.remote_prepare(
                            role, profile, step=head["step"], secrets=secrets, env_file=ef, rules=lead.decode()
                        )
                        prep_cmd = (*remote("step", "--stdin", head["host"]), "--", "python3", "-c", pi.REMOTE_PREP)
                        got = json.loads(await output(*prep_cmd, stdin=json.dumps(payload)))
                        pi_env, ef, ad = PROFILES["pi"].get("env", {}), payload["env_file"], got["agent_dir"]
                        extra |= {"PI_CODING_AGENT_DIR": ad, "PI_CODING_AGENT_SESSION_DIR": got["sess_dir"]}
                        sdir = Path(got["sess_dir"]).parent / "steps" / head["step"]
                        fifo, w_pid = str(sdir / "rpc"), str(sdir / "pid")
                        argv += ["--append-system-prompt", str(sdir / "sys.md")] if lead else []
                        head |= {"run": data["run"], "fifo": fifo} | ({"drive": drive_id} if drive_id else {})
                        pi.write_atomic(stream, json.dumps(head) + "\n", mode=0o600)
                        load = f". {shlex.quote(ef)}; rm -f {shlex.quote(ef)}; " if ef else ""
                        setup = f"exec 2>{shlex.quote(str(sdir / 'pi.err'))}; " + (f"cd {at}; " if at else "") + load
                        pre, post = hooks or ("", "")
                        tidy = f"rm -rf {shlex.quote(str(sdir))}; "
                        script = detach_script(setup=setup, pre=pre, post=post, tidy=tidy, fifo=fifo)
                        argv = ["sh", "-c", script, w_pid, *argv]
                    elif at:
                        cmd = f'{hooks[0]}"$@"; rc=$?; {hooks[1]}exit "$rc"' if hooks else 'exec "$@"'
                        argv = ["sh", "-c", f"cd {at}; {cmd}", "_", *argv]
                    all_env = PROFILES["session"]["env"] | pi_env | profile.get("env", {}) | extra
                    env = ["env", *(f"{k}={v}" for k, v in all_env.items())]
                    guard_stopped(state, cur)
                    if owner and current is not None:
                        _sent()[data["about"]] = (data["run"], current)
                    step_pid = await detach_step(stream, head, [*env, *argv], None if is_pi else lead + body)
                    if is_pi:
                        host, check_stop = head["host"], partial(stopped_reason, state, cur)
                        try:
                            entry = await WATCHER.add(host, head["step"], step_pid, stream, 0)
                            rpc = partial(pi_rpc, stream, stopped=check_stop, box=(host, fifo), wake=entry.wake)
                            if not (resp := await rpc("get_state", timeout=120.0)).get("success"):
                                raise RuntimeError(str(resp.get("error") or "remote pi exited before get_state"))
                            await pi.verify_packages(Path(ad), profile, partial(spawned, *remote("step", host), "--"))
                            if not (resp := await rpc("prompt", message=body.decode(), timeout=30.0)).get("success"):
                                raise RuntimeError(str(resp.get("error") or "remote pi prompt failed"))
                        except BaseException:
                            with suppress(RuntimeError, TimeoutError, OSError):
                                await BOX_HOST.stop(cur, stream, head, state)
                            step_gate.unlink(missing_ok=True)
                            raise
            pid: int | None = read_pid(gate)
        else:
            roots = {var: repo.split("/")[1] for var, repo in PROFILES["session"]["roots"].items()}
            local |= {v: str(t) for v, n in roots.items() for t in trees if t.name == n}
            ref_out = f"refs/heads/ccu/{id}" if not repo_name or repo(repo_name).clone else ""
            rec = ref_out if node == "work" and trees else None
            if not gate.exists():
                guard_stopped(state, cur)
                if owner and current is not None:
                    _sent()[data["about"]] = (data["run"], current)
            pid = detach(argv, stream, lead + body, gate, local, trees, rec)
        started = True
    except BaseException as error:
        ws = {r.workspace for r in state.of(Run) if r.about == data["about"] and r.id != data["run"] and r.workspace}
        resumed = found if found and found.get("resumed") else head if head.get("resumed") else None
        park_err = None
        if resumed and resumed.get("workspace"):
            now = get() if (get := CURRENT.get()) is not None else state
            stopped = reduce.lane_stopped(now, reduce.lane_of_run(now, cur))
            park_err = await park_box(resumed["workspace"], suspend=not stopped)
        elif isinstance(error, Exception) and "workspace" in head and not head.get("kept") and head["workspace"] not in ws:
            await output(*remote("destroy", head["workspace"]))
        if not isinstance(error, Exception):
            raise
        await cleanup_checkouts(id, gate)
        outcome = "lost" if found or head.get("kept") or head.get("workspace") in ws else "unstarted"
        held = quota_hold(str(error)) if profile["host"] == "remote" and not found and "workspace" not in head else {}
        msg = f"{type(error).__name__}: {error}" + (f"; {park_err}" if park_err else "")
        return "run.ended", data["run"], {"outcome": outcome, "result": msg} | held
    finally:
        if not (started and CURRENT.get() is not None):
            unreserve(data["run"])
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
        case "job.out" | "pi.step" if text := (event.get("text") or "").strip():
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


def step_input(a: Mapping[str, Any], limit: int | None = 4000) -> dict[str, str]:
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
    return {k: v for k, v in (("arg", arg), ("description", desc), ("title", title), ("input", text[:limit])) if v}


def step_output(raw: Any, limit: int | None = 4000) -> str:
    if isinstance(raw, list):
        return "\n".join(p for x in raw if (p := step_output(x, limit)))[:limit]
    if not isinstance(raw, Mapping):
        return "" if raw is None else str(raw)[:limit]
    if k := next((k for k in ("success", "failure", "error") if k in raw), None):
        return step_output(raw[k], limit)
    if any(k in raw for k in ("interleavedOutput", "stdout", "stderr")):
        joined = "\n".join(s for k in ("stdout", "stderr") if isinstance(s := raw.get(k), str) and s)
        return (out if isinstance(out := raw.get("interleavedOutput"), str) else joined)[:limit]
    if k := next((k for k in ("content", "diffString", "output", "message", "text") if k in raw), None):
        return step_output(raw[k], limit)
    if isinstance(wr := raw.get("workspaceResults"), Mapping):
        found = [
            *(f for v in wr.values() for f in (v.get("files") or {}).get("files", ())),
            *(m["file"] for v in wr.values() for m in (v.get("content") or {}).get("matches", ())),
        ]
        return "\n".join(found)[:limit]
    if isinstance(fs := raw.get("files"), list) or "pattern" in raw:
        return "\n".join(map(str, fs or ()))[:limit]
    return json.dumps(raw)[:limit]


def steps(stream: Path, after: int = 0, size: int = 50) -> dict[str, Any]:
    calls: dict[str, dict[str, Any]] = {}
    head, raw_events, _ = pi.span_lines(stream)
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


def _prompt_text(raw: str) -> str:
    with suppress(json.JSONDecodeError):
        if isinstance(obj := json.JSONDecoder().raw_decode(raw.lstrip())[0], Mapping) and isinstance(obj.get("now"), str) and isinstance(evs := obj.get("events"), list):
            pick = lambda m, ks: next((v.strip() for k in ks if isinstance(v := m.get(k), str) and v.strip()), "")
            lines = [line for e in evs if isinstance(e, Mapping) for d in (e.get("data") if isinstance(e.get("data"), Mapping) else {},)
                     if (line := pick(d, ("text", "answer", "brief", "words", "why")) or f"{e.get('kind') or ''} {e.get('subject') or ''}{f' ({o})' if e.get('kind') == 'run.ended' and isinstance(o := d.get('outcome'), str) and o else ''}".strip())]
            proj = obj.get("projection") if isinstance(obj.get("projection"), Mapping) else {}
            sub = proj.get("subject") if isinstance(proj.get("subject"), Mapping) else {}
            return "\n".join(lines) or pick(sub, ("brief", "words", "title")) or pick(proj, ("brief",)) or pick(obj, ("resume_note",))
    return raw


def _entries(event: Mapping[str, Any]) -> Iterator[tuple[str, str]]:
    kind, msg = event.get("type"), event.get("message")
    if kind == "job.out" and isinstance(t := event.get("text"), str) and t.strip():
        yield "tool", t
    elif kind in ("assistant", "user") and isinstance(msg, Mapping):
        if isinstance(content := msg.get("content"), str):
            if t := (_prompt_text(content) if kind == "user" else content).strip():
                yield kind, t
            return
        for b in content if isinstance(content, list) else ():
            if not isinstance(b, Mapping):
                continue
            bt = b.get("type")
            if bt == "text" and isinstance(raw_t := b.get("text"), str) and (t := (_prompt_text(raw_t) if kind == "user" else raw_t).strip()):
                yield kind, t
            elif kind == "assistant" and bt == "tool_use" and b.get("name") != "ToolSearch":
                name, inp = str(b.get("name") or ""), b.get("input")
                detail = step_input(inp, None).get("input", "") if isinstance(inp, Mapping) else ""
                if text := (f"{name}: {detail}" if name and detail else name or detail):
                    yield "tool", text
            elif kind == "user" and bt == "tool_result" and (out := step_output(b.get("content", ""), None)).strip():
                yield "tool", out


def transcript_source(stream: Path) -> Path:
    head = header(stream)[0]
    return Path(head["resident"]) if head.get("driver") == pi.DRIVER and isinstance(head.get("resident"), str) else stream


def transcript(stream: Path, after: int = 0) -> dict[str, Any]:
    head = header(stream)[0]
    is_pi = head.get("driver") == pi.DRIVER
    resident = is_pi and isinstance(head.get("resident"), str)
    src, base = (Path(head["resident"]), int(head.get("offset", 0))) if resident else (stream, 0)
    if not src.is_file():
        return {"entries": [], "next": after}
    tr, pos, entries = pi.Translator() if is_pi else codex.Translator(), after, []
    if head.get("type") == "ccu.start":
        tr.translate(head)
    with src.open("rb") as f:
        size, abs_pos = f.seek(0, os.SEEK_END), base + after
        if resident and after > 0 and abs_pos <= size:
            f.seek(abs_pos - (back := min(after, 4096)))
            tail = f.read(back)
            if tail.endswith(b"\n") and parse_json(tail[:-1].rsplit(b"\n", 1)[-1].removesuffix(b"\r")).get("type") in ("agent_settled", "ccu.exit"):
                return {"entries": [], "next": after}
        if abs_pos >= size:
            return {"entries": [], "next": after}
        f.seek(abs_pos)
        for raw_line in f:
            if not raw_line.endswith(b"\n"):
                break
            pos += len(raw_line)
            if not (line := raw_line.removesuffix(b"\n").removesuffix(b"\r")):
                continue
            raw_ev = parse_json(line)
            entries.extend({"cursor": pos, "role": r, "text": SECRET.sub(r"\1…", t)} for r, t in _entries(tr.translate(raw_ev)))
            if resident and raw_ev.get("type") in ("agent_settled", "ccu.exit"):
                break
    return {"entries": entries, "next": pos}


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
    if head.get("kept") or any(ev.get("type") not in (None, "ccu.exit", "ccu.head", "ccu.pid") for ev in events[1:]):
        return None
    err = Path(head["resident"]).with_suffix(".log") if head.get("resident") else stream.with_suffix(".log")
    said = err.read_text(errors="replace") if err.is_file() else ""
    if not said.strip() and not head.get("resident") and stream.is_file():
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
    body, note = result.get("result"), why if why and not ok and code is not None else None
    text = f"{note}\n\n{body}" if note and body else note or body or (why if code is None else None)
    return out | {"session": sid, "result": text, "offset": offset} | ({"why": note} if note else {})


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


def exit_code(ev: Mapping[str, Any], saved: int | None = None) -> int | None:
    off = ev.get("offset")
    if saved is not None and (type(off) is not int or off != saved):
        return None
    if type(code := ev.get("exitCode")) is int:
        return code
    return 128 if ev.get("signal") or ev.get("oomKilled") else None


async def remote_fifo_write(host: str, fifo: str, data: bytes) -> None:
    cmd = (*remote("step", "--stdin", host), "--", "timeout", "20", "sh", "-c", 'exec cat > "$1"', "_", fifo)
    await output(*cmd, stdin=data)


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

    async def wake(self) -> None:
        await self.changed.wait()
        self.changed.clear()


class StepWatcher:
    def __init__(self) -> None:
        self.entries: dict[tuple[str, str], WatchEntry] = {}
        self.fresh: set[tuple[str, str]] = set()
        self.syncing: dict[tuple[str, str], asyncio.Task[Outcome]] = {}
        self._retired: dict[asyncio.Task[None], asyncio.subprocess.Process] = {}
        self._proc: asyncio.subprocess.Process | None = None
        self._reader: asyncio.Task[None] | None = None
        self._argv: tuple[str, ...] | None = None
        self._lock, self._crashes = asyncio.Lock(), 0
        self._verify: set[tuple[str, str]] = set()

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

    async def _send(self, proc: asyncio.subprocess.Process, items: Iterable[tuple[tuple[str, str], Any]]) -> None:
        assert proc.stdin is not None
        for (machine, step), entry in items:
            msg: dict[str, Any] = {"op": "add", "machine": machine, "step": step, "offset": entry.offset}
            proc.stdin.write((json.dumps(msg | ({"pid": entry.pid} if entry.pid else {})) + "\n").encode())
        await proc.stdin.drain()

    async def add(self, machine: str, step: str, pid: str, stream: Path, offset: int) -> WatchEntry:
        want, key = tuple(remote("step", "watch")), (machine, step)
        self.fresh.discard(key)
        if entry := self.entries.get(key):
            entry.offset = max(entry.offset, offset) if entry.stream == stream else offset
            entry.stream, entry.pid = stream, pid or entry.pid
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
                await self._send(proc, list(self.entries.items()) if fresh else [(key, entry)])
            except OSError:
                self._retire(proc)
                await self._send(await self._spawn(want), list(self.entries.items()))
        return entry

    def remove(self, machine: str, step: str) -> None:
        self.fresh.discard(key := (machine, step))
        self._verify.discard(key)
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

    def _finish(
        self, key: tuple[str, str], entry: WatchEntry, ev: Mapping[str, Any], exited: bool, code: int | None
    ) -> None:
        self.entries.pop(key, None)
        self._verify.discard(key)
        self._crashes = 0
        if exited:
            entry.pid = str(ev.get("pid") or entry.pid)
            write_step(entry.stream, entry.pid, entry.offset)
            append_exit(entry.stream, {"type": "ccu.exit", "code": code})
        else:
            detail = ev.get("error") or f"step {key[1]} on {key[0]} lost"
            append_exit(entry.stream, {"type": "ccu.exit", "code": None, "why": f"lost: {detail}"})
        entry.changed.set()

    def _handle(self, ev: Mapping[str, Any]) -> bool:
        kind, machine, step = ev.get("type"), ev.get("machine"), ev.get("step")
        if not (isinstance(machine, str) and isinstance(step, str)):
            return True
        key = (machine, step)
        if kind == "output":
            if (entry := self.entries.get(key)) is None:
                return True
            self._crashes, entry.pid = 0, str(ev.get("pid") or entry.pid)
            if type(ev_off := ev.get("offset")) is int and ev_off > entry.offset:
                raw = (ev.get("data") or "").encode("utf-8")
                if part := raw[max(0, entry.offset - max(0, ev_off - len(raw))) :]:
                    write_private(entry.stream, part, "ab")
                    entry.offset = min(ev_off, entry.offset + len(part))
                    write_step(entry.stream, entry.pid, entry.offset)
                    entry.changed.set()
            return True
        if kind not in ("exit", "lost", "error") or (entry := self.entries.get(key)) is None:
            return True
        code = exit_code(ev, entry.offset) if kind == "exit" else None
        if kind == "exit" and code is None:
            if type(ev_off := ev.get("offset")) is int and ev_off <= entry.offset:
                self._verify.add(key)
            return False
        self._finish(key, entry, ev, kind == "exit", code)
        if not self.entries:
            self._retire(self._proc)
        return True

    async def _confirm_unknown(self) -> None:
        for key in list(self._verify):
            self._verify.discard(key)
            if (entry := self.entries.get(key)) is None:
                continue
            try:
                st = await step_status(key[0], key[1], entry.pid)
            except Exception:
                continue
            if self.entries.get(key) is not entry:
                continue
            state_val, st_off = st.get("state"), st.get("offset")
            if state_val == "exited" and (type(st_off) is not int or st_off <= entry.offset):
                self._finish(key, entry, st, True, exit_code(st))
            elif state_val == "lost":
                self._finish(key, entry, st, False, None)

    @staticmethod
    async def _kill(proc: asyncio.subprocess.Process) -> None:
        if proc.returncode is None:
            with suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()

    async def _read_loop(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stdout is not None
        try:
            while self._proc is proc and (raw := await proc.stdout.readline()):
                if self._proc is proc and (ev := parse_json(raw)) and not self._handle(ev):
                    break
        finally:
            if proc.returncode is None:
                self._close_in(proc)
                try:
                    await asyncio.wait_for(proc.wait(), 2.0)
                except TimeoutError:
                    await self._kill(proc)
        if self._proc is not proc:
            return
        self._proc = self._reader = self._argv = None
        if self._verify:
            await self._confirm_unknown()
        if not self.entries:
            return
        self._crashes += 1
        await effects.wait(min(0.1 * (2 ** min(self._crashes - 1, 5)), 5.0))
        async with self._lock:
            if self.entries and self._proc is None:
                with suppress(OSError):
                    await self._send(await self._spawn(tuple(remote("step", "watch"))), list(self.entries.items()))

    async def close(self) -> None:
        for entry in list(self.entries.values()):
            entry.changed.set()
        tasks = [t for t in (*self.syncing.values(), self._reader, *self._retired) if t is not None and not t.done()]
        procs = [p for p in (self._proc, *self._retired.values()) if p is not None and p.returncode is None]
        for store in (self.entries, self.fresh, self.syncing, self._retired, self._verify):
            store.clear()
        self._proc, self._reader, self._argv, self._crashes = None, None, None, 0
        for p in procs:
            self._close_in(p)
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for p in procs:
            await self._kill(p)


WATCHER = StepWatcher()


def _err_tail(error: BaseException) -> str:
    return " ".join(SECRET.sub(r"\1…", str(error)).split())[-200:]


async def park_box(workspace: str, *, suspend: bool, label: str = "") -> str | None:
    verb = "suspend" if suspend else "destroy"
    try:
        await output(*remote(verb, workspace))
    except RuntimeError as error:
        return f"{verb} {label or workspace} failed: {_err_tail(error)}"
    return None


RESERVED: dict[str, str] = {}


def unreserve(run_id: str) -> None:
    for ws in [w for w, o in RESERVED.items() if o == run_id]:
        RESERVED.pop(ws, None)


async def kept(
    state: State, about: str, run_id: str, note: list[str], *, resume_pi: bool = False
) -> dict[str, Any] | None:
    cur = get() if (get := CURRENT.get()) is not None else state
    taken, out = {w for w, o in RESERVED.items() if o != run_id}, None
    try:
        ended = [r for r in cur.of(Run) if r.about == about and r.finished and r.role != "judge" and r.workspace]
        last = max(ended, key=lambda r: r.finished, default=None)
        if last and last.outcome == "lost" and last.host and last.stream and last.released is not True:
            if (ws := last.workspace) in taken:
                return None
            RESERVED[ws] = run_id
            with suppress(Exception):
                if not any(w.get("name") == ws for w in await box_workspaces()):
                    return None
            lost_head = header(stream := Path(last.stream))[0]
            if not (step := lost_head.get("step")):
                return None
            step_pid, _ = read_step(stream, 0, 0)
            at: dict[str, Any] = {"host": last.host, "workspace": ws, "step": step, "session": None}
            at |= ({"pid": step_pid} if step_pid else {}) | ({"fifo": f} if (f := lost_head.get("fifo")) else {})
            try:
                st = await step_status(last.host, step, step_pid)
            except Exception:
                return (out := at)
            if st.get("state") == "running" or (st.get("state") == "exited" and exit_code(st) == 0):
                return (out := at | ({"pid": pid} if (pid := str(st.get("pid") or step_pid)) else {}))
            if st.get("state") == "lost" and "sandbox" in str(st.get("error") or "").lower():
                return None
            session, tr = None, pi.Translator()
            for e in pi.iter_ndjson(stream.read_bytes()):
                tr.translate(e)
                if isinstance(s := e.get("session_id") or tr.session, str) and s:
                    session = s
                    break
            return (out := {"host": last.host, "workspace": ws, "step": None, "session": session or last.session})
        if not resume_pi or (prior := reduce.prior_pi(cur, about, exclude=taken)) is None or not prior.workspace:
            return None
        RESERVED[ws := prior.workspace] = run_id
        try:
            await output(*remote("resume", ws))
        except RuntimeError as error:
            box = f"{ws} ({prior.host})" if prior.host and prior.host != ws else ws
            errs = [f"resume {box} failed: {_err_tail(error)}"]
            if park_err := await park_box(ws, suspend=True, label=box):
                errs.append(park_err)
            if emit := EMIT.get():
                emit("host.released", f"release-{prior.id}", {"host": prior.host, "workspace": ws})
                emit("run.alive", run_id, {"progress": "; ".join(errs)})
            status = "could not be suspended (may still be running)" if len(errs) > 1 else "was left stopped"
            sub = cur.subjects.get(about)
            loc = f"in {t}" if isinstance(sub, Task) and (t := box_tree(sub.repo)[0]) else "there"
            note.append(f"Previous box {box} failed to resume and {status}; any unpushed work may be {loc}.")
            return None
        return (out := {"host": prior.host, "workspace": ws, "step": None, "session": prior.session, "resumed": True})
    finally:
        if out is None:
            unreserve(run_id)


class Host:
    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        pid = run.pid or read_pid(stream.with_suffix(".pid"))
        if await ours(pid, stream):
            out: dict[str, Any] = {"pid": pid} if pid != run.pid else {}
            return "run.alive", run.id, out | ({"progress": info[4]} if info[4] else {})
        return ended_from(run, fresh := inspect_stream(stream), stream) or await self.missing(run, stream, fresh, id, pid, state)

    async def missing(self, run: Run, stream: Path, info: Spool, id: str, pid: int | None, state: State) -> Outcome:
        why = f"lost: local process {pid} is gone" if pid else "lost: local process missing"
        return closed(stream, run.id, info[2], why=why, paid=info[5], head=info[0])

    async def _follow(
        self, run: Run, stream: Path, out: Path, head: dict[str, Any], offset: int, pid: int | None, state: State, start_at: int = 0
    ) -> Outcome | None:
        with out.open("rb") as spool, watched(spool) as wake:
            async with exit_watch(pid, out) as gone:
                res = await appended(spool, run, offset, wake, head=head, stream=stream, start_at=start_at, gone=gone)
                if res is not None or gone is None or not gone.done():
                    return res
        return ended_from(run, fresh := inspect_stream(stream), stream) or await self.missing(run, stream, fresh, run.id, pid, state)

    async def follow(self, run: Run, stream: Path, head: dict[str, Any], offset: int, state: State) -> Outcome | None:
        return await self._follow(run, stream, stream, head, offset, run.pid or read_pid(stream.with_suffix(".pid")), state)

    async def stop(self, run: Run, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any] | None:
        if (pid := run.pid or read_pid(stream.with_suffix(".pid"))) is not None and await ours(pid, stream):
            with suppress(ProcessLookupError):
                os.killpg(pid, signal.SIGTERM)

    async def settle(self, stream: Path, head: Mapping[str, Any]) -> bool:
        try:
            await self._settle(stream, head)
        except (RuntimeError, TimeoutError, OSError) as error:
            who = " ".join(str(v) for k in ("run", "host", "step") if (v := head.get(k))) or "local"
            msg = f"{time.strftime('%Y-%m-%d %H:%M:%S %Z')} ccu: settle failed ({who}): {type(error).__name__}"
            print(f"{msg}: {d}" if (d := _err_tail(error)) else msg, file=sys.stderr, flush=True)
            return False
        return True

    async def _settle(self, stream: Path, head: Mapping[str, Any]) -> None:
        return None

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
            step_meta, (step_pid, saved) = {"progress": progress} if progress else {}, read_step(stream, skip, size)
            try:
                st = await step_status(key[0], key[1], step_pid)
            except Exception:
                st = None
            if done := ended_from(run, fresh := inspect_stream(stream), stream):
                WATCHER.remove(*key)
                return done
            saved = max(saved, read_step(stream, fresh[1], fresh[6])[1])
            existing = WATCHER.entries.get(key)
            saved = max(saved, existing.offset) if existing else saved
            if st is None:
                if existing is None or WATCHER._proc is None or WATCHER._proc.returncode is not None:
                    await WATCHER.add(*key, step_pid, stream, saved)
                return "run.alive", run.id, step_meta
            if (pid := str(st.get("pid") or step_pid)) and pid != step_pid:
                write_step(stream, pid, saved)
            if st.get("state") in ("running", "exited"):
                await WATCHER.add(*key, pid, stream, saved)
                return "run.alive", run.id, step_meta
            WATCHER.remove(*key)
            err = st.get("error")
            why = f"lost: {err}" if err else f"lost: box {key[0]} ({c_head.get('workspace') or '?'}) is gone"
            return closed(stream, run.id, fresh[2], why=why, paid=fresh[5], head=fresh[0])

        task = WATCHER.syncing[key] = asyncio.create_task(run_sync())
        task.add_done_callback(lambda t: WATCHER.syncing.pop(key, None) if WATCHER.syncing.get(key) is t else None)
        return await asyncio.shield(task)

    async def _settle(self, stream: Path, head: Mapping[str, Any]) -> None:
        if not isinstance(fifo := head.get("fifo"), str):
            return
        cmd = (*remote("step", head["host"]), "--", "sh", "-c", SIGNAL_WRAPPER, "_", str(Path(fifo).with_name("pid")))
        await asyncio.wait_for(output(*cmd), 30.0)

    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        return await self.sync(run, stream, info)

    async def follow(self, run: Run, stream: Path, head: dict[str, Any], offset: int, state: State) -> Outcome | None:
        key, done_watching = (head["host"], head["step"]), False
        try:
            if done := ended_from(run, info := inspect_stream(stream), stream):
                return done
            if (entry := WATCHER.entries.get(key)) is None and key in WATCHER.fresh:
                WATCHER.fresh.discard(key)
                pid, saved = read_step(stream, info[1], info[6])
                entry = await WATCHER.add(*key, pid, stream, saved)
            elif entry is None:
                if (res := await self.sync(run, stream, info))[0] == "run.ended":
                    return res
                if (entry := WATCHER.entries.get(key)) is None:
                    return ended_from(run, inspect_stream(stream), stream)

            with open(stream, "rb") as spool:
                result = await appended(spool, run, offset, entry.wake, head=head)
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
        pid = read_step(stream, 0, 0)[0]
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
    @staticmethod
    def _target(stream: Path, head: Mapping[str, Any]) -> tuple[bool, Path, int | None]:
        res = isinstance(r := head.get("resident"), str) and bool(r)
        out = Path(r) if res else stream
        return res, out, head.get("pgid") or read_pid(out.with_suffix(".pid"))

    async def stop_lane(
        self, lane_id: str, *, head: Mapping[str, Any] | None = None, drive: str | None = None
    ) -> None:
        dr = drive if drive is not None else hosts.DRIVE.get()
        meta = pi.read_meta(HOME, lane_id, dr) if lane_id else {}
        src = (head or {}) | meta
        pgid, pi_pid, out = src.get("pgid"), src.get("pi_pid"), src.get("out") or src.get("resident")
        if pgid and (not out or await ours(pgid, Path(out))):
            await pi.terminate_group(pgid, pi_pid)
        if lane_id:
            pi.meta_path(HOME, lane_id, dr).unlink(missing_ok=True)

    async def _settle(self, stream: Path, head: Mapping[str, Any]) -> None:
        is_res, out_file, pgid = self._target(stream, head)
        if not is_res and pgid is not None and await ours(pgid, out_file):
            with suppress(ProcessLookupError):
                os.kill(pgid, signal.SIGUSR1)

    async def missing(self, run: Run, stream: Path, info: Spool, id: str, pid: int | None, state: State) -> Outcome:
        return closed(stream, run.id, info[2], why=f"lost: local pi for {run.lane or run.id} is gone", paid=info[5], head=info[0])

    async def follow(self, run: Run, stream: Path, head: dict[str, Any], offset: int, state: State) -> Outcome | None:
        if done := ended_from(run, info := inspect_stream(stream), stream):
            return done
        is_res, out_file, pgid = self._target(stream, head)
        if is_res and not out_file.is_file():
            return await self.probe(run, stream, info, run.id, state)
        return await self._follow(run, stream, out_file, head, offset, pgid, state, int(head.get("offset", 0)) if is_res else 0)

    async def probe(self, run: Run, stream: Path, info: Spool, id: str, state: State) -> Outcome:
        if done := ended_from(run, fresh := inspect_stream(stream), stream):
            return done
        is_res, out_file, pgid = self._target(stream, head := fresh[0])
        why = f"lost: local pi for {run.lane or run.id} is gone"
        drive_id = hosts.DRIVE.get()
        drive_ok = not (drive_id and head.get("drive") and head["drive"] != drive_id)
        if drive_ok and await ours(pgid, out_file):
            st = None if not is_res and fresh[2] is not None else await pi_state(out_file, pgid=pgid)
            if st is not None and (st.get("isStreaming") or st.get("isCompacting")):
                pid = head.get("pi_pid") or pi.ccu_pid(out_file) or run.pid
                out: dict[str, Any] = {"pid": pid} if pid != run.pid else {}
                return "run.alive", run.id, out | ({"progress": fresh[4]} if fresh[4] else {})
            if done := ended_from(run, fresh := inspect_stream(stream), stream):
                return done
            if not is_res and fresh[2] is not None:
                await self.settle(stream, head)
                return "run.alive", run.id, {"progress": fresh[4]} if fresh[4] else {}
            if st is not None:
                if not is_res:
                    await pi.terminate_group(pgid, pi.ccu_pid(out_file))
                why = f"lost: pi for {run.lane or run.id} went idle without settling"
        if done := ended_from(run, last := inspect_stream(stream), stream):
            return done
        return closed(stream, run.id, last[2], why=why, paid=last[5], head=head)

    async def stop(self, run: Run, stream: Path, head: Mapping[str, Any], state: State) -> dict[str, Any] | None:
        lane_id, drive_id = str(head.get("lane") or run.lane or ""), hosts.DRIVE.get()
        is_res, out_file, pgid = self._target(stream, head)
        pi_pid = head.get("pi_pid") or pi.ccu_pid(out_file) or run.pid
        if not is_res:
            if await ours(pgid, out_file):
                await pi.terminate_group(pgid, pi_pid)
        elif reduce.lane_stopped(state, lane_id or None):
            await self.stop_lane(lane_id, head=head, drive=drive_id)
        elif await ours(pgid, out_file):
            await pi_rpc(out_file, "clear_queue", timeout=5.0, pgid=pgid)
            if not (await pi_rpc(out_file, "abort", timeout=5.0, pgid=pgid)).get("success"):
                await pi.terminate_group(pgid, pi_pid)
                if lane_id and pi.read_meta(HOME, lane_id, drive_id).get("pgid") == pgid:
                    pi.meta_path(HOME, lane_id, drive_id).unlink(missing_ok=True)
        return None


LOCAL_HOST, BOX_HOST, PI_HOST = Host(), BoxHost(), PiHost()


def host_driver(head: Mapping[str, Any], stream: Path | None = None) -> Host:
    if "step" in head:
        # TODO: delete once no pre-swap runs remain after the install
        legacy = (
            stream is not None and not stream.with_suffix(".step").is_file() and stream.with_suffix(".pid").is_file()
        )
        return LOCAL_HOST if legacy else BOX_HOST
    return PI_HOST if head.get("driver") == pi.DRIVER else LOCAL_HOST


@executor("run.follow")
async def follow(id: str, effect: Effect, state: State) -> Outcome | None:
    run, path = state[(d := effect.data)["run"]], Path(d["stream"])
    return await host_driver(head := header(path)[0], path).follow(run, path, head, d["offset"], state)


@contextmanager
def watched(spool: BinaryIO | int) -> Iterator[Callable[[], Awaitable[None]]]:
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


@asynccontextmanager
async def exit_watch(pid: int | None, target: Path) -> AsyncIterator[asyncio.Future[None] | None]:
    if not isinstance(pid, int) or pid <= 0:
        yield None
        return
    loop, handle, fd, armed = asyncio.get_running_loop(), None, -1, False
    gone: asyncio.Future[None] = loop.create_future()

    def close() -> None:
        nonlocal handle, fd
        if fd >= 0:
            loop.remove_reader(fd)
        if handle is not None:
            os.close(handle) if isinstance(handle, int) else handle.close()
        handle, fd = None, -1

    try:
        if all(hasattr(select, a) for a in ("kqueue", "KQ_FILTER_PROC", "KQ_NOTE_EXIT")):
            handle = select.kqueue()
            ev = select.kevent(pid, select.KQ_FILTER_PROC, select.KQ_EV_ADD | select.KQ_EV_ONESHOT, select.KQ_NOTE_EXIT)
            handle.control([ev], 0)
            fd = handle.fileno()
            loop.add_reader(fd, lambda: handle.control(None, 1, 0) and (loop.remove_reader(fd), gone.done() or gone.set_result(None)))
            armed = True
        elif hasattr(os, "pidfd_open"):
            handle = fd = os.pidfd_open(pid, 0)
            loop.add_reader(fd, lambda: (loop.remove_reader(fd), gone.done() or gone.set_result(None)))
            armed = True
    except (OSError, NotImplementedError) as err:
        close()
        if isinstance(err, ProcessLookupError):
            gone.set_result(None)
    try:
        if armed and not await ours(pid, target):
            close()
            gone.done() or gone.set_result(None)
        yield gone if armed or gone.done() else None
    finally:
        close()


async def appended(
    spool: BinaryIO,
    run: Run,
    offset: int,
    wake: Callable[[], Awaitable[None]],
    *,
    head: Mapping[str, Any] | None = None,
    stream: Path | None = None,
    start_at: int = 0,
    gone: asyncio.Future[None] | None = None,
) -> Outcome | None:
    is_pi = (h := head or {}).get("driver") == pi.DRIVER
    loop, tr, paid = asyncio.get_running_loop(), pi.Translator() if is_pi else codex.Translator(), {}
    emit, reported, since, start = PROGRESS.get(), run.progress, loop.time(), max(offset, start_at)
    pos, held, resident = start_at, b"", is_pi and isinstance(h.get("resident"), str)
    meta, result, exited, progress = dict[str, Any](), None, None, None
    settled_sent, tries, settle_at, consumed, sent_consumed = False, 0, 0.0, set(), set(run.inbox[: run.read])
    if head:
        tr.translate(head)
    spool.seek(start_at)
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
                    if resident:
                        exited = {"type": "ccu.exit", "code": 1 if event.get("is_error") else 0}
                        break
                case "ccu.head":
                    meta |= {k: v for k in ("head", "why") if (v := event.get(k))}
                case "ccu.exit":
                    exited = event
                    if resident:
                        break
                case _ if pos > start:
                    progress = summary(event) or progress
        if result and not exited and not settled_sent and is_pi and not resident and loop.time() >= settle_at:
            if await host_driver(h, target := stream or Path(spool.name)).settle(target, h):
                settled_sent = True
            else:
                tries += 1
                settle_at = loop.time() + min(SETTLE_BASE * (2 ** min(tries - 1, 5)), SETTLE_CAP)
        if not exited and resident and stream is not None:
            tail = pi.span_lines(stream)[1]
            if tail and tail[-1].get("type") == "ccu.exit":
                exited = tail[-1]
        if exited:
            ex = meta | exited | ({"consumed": sorted(consumed)} if consumed else {})
            if done := ended_from(run, (h, 0, result, ex, None, paid, pos), stream or Path(spool.name)):
                return done
        if gone is not None and gone.done():
            return None
        fresh_consumed = consumed - sent_consumed
        dirty = bool(fresh_consumed) or (bool(progress) and progress != reported)
        window = min(STEP, ALIVE) if dirty else ALIVE
        retrying = bool(result and not exited and not settled_sent and is_pi and not resident)
        try:
            idle = result or (pos <= start and not fresh_consumed)
            due = max(0.0, settle_at - loop.time()) if retrying else None if idle else since + window - loop.time()
            if not retrying and due is not None and due <= 0:
                raise TimeoutError
            if gone is None:
                await asyncio.wait_for(wake(), due)
            else:
                w = asyncio.ensure_future(wake())
                try:
                    done, _ = await asyncio.wait((w, gone), timeout=due, return_when=asyncio.FIRST_COMPLETED)
                    if not done:
                        raise TimeoutError
                    w.result() if w in done else None
                finally:
                    w.cancel()
                    await asyncio.gather(w, return_exceptions=True)
        except TimeoutError:
            if retrying:
                continue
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


living = pi.alive


def inspect_stream(stream: Path) -> Spool:
    if not stream.is_file():
        return {}, 0, None, None, None, {}, 0
    head, raw_events, size = pi.span_lines(stream)
    skip, is_pi = header(stream)[1], head.get("driver") == pi.DRIVER
    resident = is_pi and isinstance(head.get("resident"), str)
    tr = pi.Translator() if is_pi else codex.Translator()
    consumed = {s for ev in raw_events for s in pi.consumed_seqs(ev)} if is_pi else set()
    events = [tr.translate(ev) for ev in raw_events]
    rev = list(reversed(events))
    result = next((e for e in rev if e.get("type") == "result"), None)
    exited = next((e for e in rev if e.get("type") == "ccu.exit"), None)
    if exited is None and resident and result is not None:
        exited = {"type": "ccu.exit", "code": 1 if result.get("is_error") else 0}
    if exited is not None:
        meta = {k: v for e in events if e.get("type") == "ccu.head" for k in ("head", "why") if (v := e.get(k))}
        exited = meta | exited | ({"consumed": sorted(consumed)} if consumed else {})
    progress = next((s for s in map(summary, rev) if s), None)
    paid = {m.get("id"): cost(m) for e in events if e.get("type") == "assistant" and (m := e["message"]).get("usage")}
    return head, skip, result, exited, progress, paid, size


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
    if not living(pid):
        return False
    gate = stream.with_suffix(".pid")
    gates = [g for g in stream.parent.glob(f"{stream.stem}*.pid") if read_pid(g) == pid]
    claimed = pid if gates else read_pid(gate)
    if claimed not in (None, pid):
        return False
    code, shown = await spawned("ps", "-ww", "-o", "pgid=,command=", "-p", str(pid))
    if code or claimed == pid:
        return not code and any(str(g) in shown for g in gates or [gate])
    parts = shown.strip().split(None, 1)
    cmd = parts[1] if len(parts) == 2 and parts[0] == str(pid) else ""
    return cmd.startswith(f"sh -c {DETACH_CLAIM}; ") and f"{DETACH_END} {gate} " in f"{cmd} "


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
    if dr := ((head or {}).get("drive") or hosts.DRIVE.get()):
        STEERING.pop((dr, run), None)
    line = json.dumps({"type": "ccu.exit", "code": None, "why": why}) if why else EXIT + "null}"
    write_private(stream, line + "\n", "a")
    out = ending(result, None, stream.stat().st_size, why, paid=paid, head=head)
    if head and head.get("driver") == pi.DRIVER:
        if c := sorted({s for ev in pi.span_lines(stream)[1] for s in pi.consumed_seqs(ev)}):
            out |= {"consumed": c}
    return "run.ended", run, out


@executor("run.check")
async def check(id: str, effect: Effect, state: State) -> Outcome:
    run: Run = state[effect.data["run"]]
    if not run.stream:
        return "run.ended", run.id, {"outcome": "lost", "result": "lost: run has no stream"}
    info = inspect_stream(stream := Path(run.stream))
    return ended_from(run, info, stream) or await host_driver(info[0], stream).probe(run, stream, info, id, state)


@executor("run.steer")
async def steer_run(id: str, effect: Effect, state: State) -> Outcome | None:
    run = state.subjects.get(effect.data.get("run", ""))
    if not isinstance(run, Run) or not run.open or not run.stream or not reduce.can_steer(state, run):
        return None
    drive_id = d if isinstance(d := effect.data.get("drive"), str) and d else hosts.DRIVE.get()
    stream, worker = Path(run.stream), run.role != "owner"
    async with STEERING.setdefault(_steer_key(run.id, drive_id), asyncio.Lock()):
        head, _, res, exited, _, _, _ = inspect_stream(stream)
        if res is not None or exited is not None or head.get("driver") != pi.DRIVER or head.get("run") != run.id:
            return None
        if drive_id and head.get("drive") and head["drive"] != drive_id:
            return None
        if "step" in head:
            if not isinstance(fifo := head.get("fifo"), str):
                return None
            out_file, pgid, box = stream, None, (head["host"], fifo)
        else:
            is_res, out_file, pgid = PI_HOST._target(stream, head)
            if (worker and is_res) or not await ours(pgid, out_file):
                return None
            box = None
        sent = pi.acked_seqs(stream)
        if unsent := [s for s in run.inbox[run.read :] if s not in sent]:
            events = {ev["seq"]: ev for ev in load_events(state, unsent, drive=drive_id)}
            now = spend.clock(state, time.time(), "%a %b %-d, %-I:%M %p %Z")
            for s in unsent:
                if (ev := events.get(s)) is None or any(inspect_stream(stream)[2:4]):
                    break
                if box is None:
                    st = await pi_state(out_file, pgid=pgid)
                    if not st or not (st.get("isStreaming") or st.get("isCompacting")):
                        break
                mode = "steer" if worker or s in run.wakes else "follow_up"
                payload = json.dumps({"now": now, "events": [ev]}, default=sorted)
                rid = f"ccu-s{s}-{uuid.uuid4().hex[:8]}"
                if not (await pi_rpc(out_file, mode, id=rid, message=payload, pgid=pgid, box=box)).get("success"):
                    break
    return None


@executor("lane.stop")
async def stop_lane_resident(id: str, effect: Effect, state: State) -> Outcome | None:
    if lane_id := str(effect.data.get("lane") or ""):
        await PI_HOST.stop_lane(lane_id, drive=effect.data.get("drive"))
    return None
