from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any

from . import effects
from .hosts import PROFILES, parse_json, price

DRIVER, PRICES = "pi", PROFILES["prices"]
TOOLS = {"read": "Read", "edit": "Edit", "write": "Write", "bash": "Bash", "grep": "Grep", "find": "Glob", "ls": "LS"}
QUIET = frozenset(
    "agent_start agent_end turn_start turn_end message_start message_update "
    "tool_execution_update tool_execution_end queue_update "
    "thinking_level_changed session_info_changed compaction_start ccu.pid".split()
)
STEER_ID = re.compile(r"^ccu-s(\d+)-")
CI_WATCH = re.compile(r"\bgh\s+(?:run\s+watch\b|pr\s+checks\b[^;&|\n]*(?:--watch\b|\s-w\b))")
CI_POLL = re.compile(r"\bgh\s+(?:run\s+(?:list|view)|pr\s+checks|api\b[^;&|\n]*(?:check-runs|actions/runs))\b")
NPM_PIN = re.compile(r"^npm:(?:@[^/@\s]+/)?[^/@\s]+@\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$")
GIT_PIN = re.compile(
    r"^(?:(?:git:)?(?i:https?|ssh|git)://(?:[^/@\s]+@)?([^/:\s]+)(?::\d+)?/|git:(?:git@([^:\s]+):|([^/:\s]+)/))"
    r"([^/@\s#]+(?:/[^/@\s#]+)+)[@#](\S+)$"
)
PKG_KEYS = frozenset({"source", "autoload", "extensions", "skills", "prompts", "themes"})
REMOTE_PREP = (
    "import json, os, shutil, sys, tempfile\n"
    "from pathlib import Path\n"
    "os.umask(0o077)\n"
    "d = json.load(sys.stdin)\n"
    "def put(p, s):\n"
    "    p.parent.mkdir(mode=0o700, parents=True, exist_ok=True)\n"
    "    fd, t = tempfile.mkstemp(dir=p.parent)\n"
    "    os.fchmod(fd, 0o600)\n"
    "    with os.fdopen(fd, 'w') as f: f.write(s)\n"
    "    os.replace(t, p)\n"
    "h = Path(d['home']).expanduser()\n"
    "ad, sd = h / 'agents' / d['role'], h / 'sessions'\n"
    "sd.mkdir(mode=0o700, parents=True, exist_ok=True)\n"
    "sf, gd = ad / 'settings.json', ad / 'git'\n"
    "try: old = json.loads(sf.read_text()).get('packages') if sf.is_file() and not sf.is_symlink() else None\n"
    "except Exception: old = None\n"
    "if old != json.loads(d['files']['settings.json']).get('packages') and gd.is_dir() and not gd.is_symlink():\n"
    "    shutil.rmtree(gd)\n"
    "for k, v in d['files'].items():\n"
    "    (ad / k).unlink(missing_ok=True) if v is None else put(ad / k, v)\n"
    "if d['env_file']: put(Path(d['env_file']), d['env_body'])\n"
    "rd = h / 'steps' / d['step']; rd.mkdir(mode=0o700, parents=True, exist_ok=True)\n"
    "for n in ('rpc', 'pid', 'sys.md', 'pi.err'): (rd / n).unlink(missing_ok=True)\n"
    "os.mkfifo(rd / 'rpc', 0o600)\n"
    "if d['rules']: put(rd / 'sys.md', d['rules'])\n"
    "print(json.dumps({'agent_dir': str(ad), 'sess_dir': str(sd)}))\n"
)


def is_pi_model(model: str | None) -> bool:
    return isinstance(model, str) and model.startswith("pi:") and len(model) > 3


def is_pi(
    role: str, profile: Mapping[str, Any], lane_model: str | None = None, *, task_model: str | None = None
) -> bool:
    owner = role == "owner" and is_pi_model(lane_model)
    return owner or is_pi_model(task_model) or profile.get("driver") == DRIVER or is_pi_model(profile.get("model"))


def is_resident(role: str, profile: Mapping[str, Any], lane_model: str | None = None) -> bool:
    return role == "owner" and profile.get("host") == "local" and is_pi(role, profile, lane_model)


def resolve_model(
    role: str, profile: Mapping[str, Any], lane_model: str | None = None, *, task_model: str | None = None
) -> tuple[str | None, str]:
    raw = task_model or (lane_model if role == "owner" and is_pi_model(lane_model) else str(profile["model"]))
    aliases = (PROFILES.get("pi") or {}).get("aliases") or {}
    spec = str(aliases.get(s := raw.removeprefix("pi:"), s))
    if "/" in spec:
        p, _, m = spec.partition("/")
        return p, m
    if spec.startswith(("gpt-", "o1", "o3", "o4")):
        return "openai", spec
    return ("anthropic" if spec.startswith("claude-") else None), spec


def resolve_binary(*, local: bool = True) -> str:
    if not local:
        return "pi"
    if configured := (PROFILES.get("pi") or {}).get("binary"):
        return str(configured)
    found = shutil.which("pi")
    if found and Path(found).resolve().name == "mise" and (mise := shutil.which("mise")):
        out = subprocess.run([mise, "which", "pi"], capture_output=True, text=True, timeout=5)
        if out.returncode == 0 and (real := out.stdout.strip()):
            return real
    return found or "pi"


def local_source(spec: str) -> bool:
    return not (spec.lower().startswith(("npm:", "git:", "builtin:", "github:")) or "://" in spec)


def validate_package(entry: object) -> str | dict[str, Any]:
    src = entry if isinstance(entry, str) else entry.get("source") if isinstance(entry, Mapping) else None
    if not isinstance(src, str) or not (spec := src.strip()):
        raise ValueError("pi package source must be a non-empty string")
    if not (
        NPM_PIN.fullmatch(spec)
        or GIT_PIN.fullmatch(spec)
        or (local_source(spec) and ((spec.startswith("~/") and len(spec) > 2) or Path(spec).is_absolute()))
    ):
        raise ValueError(f"invalid or unpinned pi package source: {spec}")
    if isinstance(entry, str):
        return spec
    if set(entry) - PKG_KEYS or not all(
        isinstance(v, bool) if k == "autoload" else isinstance(v, list) and all(isinstance(x, str) for x in v)
        for k, v in entry.items()
        if k != "source"
    ):
        raise ValueError("invalid pi package entry")
    return {k: (list(v) if isinstance(v, list) else v) for k, v in entry.items()} | {"source": spec}


def resolve_packages(profile: Mapping[str, Any]) -> tuple[str | dict[str, Any], ...]:
    cfg, raw, host = PROFILES.get("pi") or {}, profile.get("pi_packages"), profile.get("host")
    extra = ("local_packages", *(f"local_{k}_packages" for k in ("plugin", "web") if profile.get(k)))
    more = extra if host == "local" else ("remote_packages",) if host == "remote" and not cfg.get("packages") else ()
    seqs = [raw] if raw is not None else [cfg.get(k, ()) for k in ("packages", *more)]
    if any(isinstance(seq, str | bytes) or not isinstance(seq, Sequence) for seq in seqs):
        raise ValueError("pi packages must be a list")
    items = [validate_package(entry) for seq in seqs for entry in seq]
    return tuple({json.dumps(item, sort_keys=True): item for item in items}.values())


def resolve_args(profile: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple((PROFILES.get("pi") or {}).get("args", ()) if (r := profile.get("pi_args")) is None else r)


def config_fingerprint(*parts: Any) -> str:
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def write_atomic(path: Path, data: str | bytes, *, mode: int = 0o600) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb" if isinstance(data, bytes) else "w") as out:
            out.write(data)
        os.replace(name, path)
    except BaseException:
        with suppress(OSError):
            os.unlink(name)
        raise


def mcp_flags(profile: Mapping[str, Any], *, local: bool = True) -> tuple[bool, bool]:
    want = bool(profile.get("pi_mcp", (PROFILES.get("pi") or {}).get("mcp", True)))
    ccu = want and local
    return want and (ccu or bool(profile.get("mcp"))), ccu


def home_files(
    profile: Mapping[str, Any], verbs: Sequence[str] = (), *, local: bool = True, python: str = sys.executable
) -> dict[str, str | None]:
    pkgs, exp, servers = resolve_packages(profile), (PROFILES.get("pi") or {}).get("exposure", "direct"), {}
    if mcp_flags(profile, local=local)[1]:
        servers["ccu"] = {
            "command": python,
            "args": ["-P", "-m", "cc_unichat", "mcp", *verbs],
            "exposure": profile.get("pi_exposure", exp),
            "description": "cc-unichat live state, posts, tasks, spend, and logs",
        }
    for name, spec in (profile.get("mcp") or {}).items():
        servers[name] = {k: v for k, v in spec.items() if k != "type"} | {"exposure": spec.get("exposure", exp)}
    doc = {"cacheWarming": "off", "quietStartup": True, "defaultProjectTrust": "never", "packages": list(pkgs)}
    return {
        "settings.json": json.dumps(doc, indent=2) + "\n",
        "mcp.json": json.dumps({"mcpServers": servers}, indent=2) + "\n" if servers else None,
    }


def remote_prepare(
    role: str,
    profile: Mapping[str, Any],
    *,
    step: str,
    secrets: Mapping[str, str] | None = None,
    env_file: str = "",
    home: str = "~/.local/state/cc-unichat/pi",
    rules: str = "",
) -> dict[str, Any]:
    files, sec = home_files(profile, local=False), dict(secrets or ())
    if bad := [k for k in sec if not (k.isidentifier() and k.isascii())]:
        raise ValueError(f"invalid secret {bad[0]!r}")
    env_body = "".join(f"export {k}={shlex.quote(v)}\n" for k, v in sec.items())
    out = {"home": home, "role": role, "files": files, "env_file": env_file if sec else "", "env_body": env_body}
    return out | {"step": step, "rules": rules}


def prepare_home(
    home: Path, role: str, profile: Mapping[str, Any], verbs: Sequence[str], *, python: str = sys.executable
) -> tuple[Path, Path]:
    agent_dir, sess_dir, pkgs = home / "agents" / role, home / "sessions", resolve_packages(profile)
    user = Path.home()
    missing = [
        f"~/{p.relative_to(user)}" if p.is_relative_to(user) else str(p)
        for e in pkgs
        if local_source(s := e if isinstance(e, str) else e["source"]) and not (p := Path(s).expanduser()).exists()
    ]
    if missing:
        raise FileNotFoundError(f"missing pi package {', '.join(missing)}")
    sess_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    sf, gd = agent_dir / "settings.json", agent_dir / "git"
    old = parse_json(sf.read_bytes()).get("packages") if sf.is_file() and not sf.is_symlink() else None
    if old != list(pkgs) and gd.is_dir() and not gd.is_symlink():
        shutil.rmtree(gd)
    for name, want in home_files(profile, verbs, python=python).items():
        (agent_dir / name).unlink(missing_ok=True) if want is None else write_atomic(agent_dir / name, want)
    return agent_dir, sess_dir


async def verify_packages(agent_dir: Path, profile: Mapping[str, Any], run: Callable[..., Any]) -> None:
    for entry in resolve_packages(profile):
        if m := GIT_PIN.fullmatch(src := entry if isinstance(entry, str) else entry["source"]):
            repo = agent_dir / "git" / (m[1].lower() if m[1] else m[2] or m[3] or "") / m[4].removesuffix(".git")
            code, out = await run("git", "--git-dir", str(repo / ".git"), "rev-parse", "HEAD", f"{m[5]}^{{commit}}")
            if code or len(revs := out.splitlines()) != 2 or not revs[0] or revs[0] != revs[1]:
                raise RuntimeError(f"missing or stale pi package checkout: {src}")


def session_arg(sess_dir: Path, session_id: str) -> str:
    matches = sorted(sess_dir.glob(f"*_{session_id}.jsonl"))
    return str(matches[-1]) if matches else session_id


def pi_argv(
    provider: str | None,
    model: str,
    effort: str,
    profile: Mapping[str, Any],
    *,
    session_dir: Path | None = None,
    session_id: str | None = None,
    resume: str | None = None,
    sys_file: Path | None = None,
    local: bool = True,
) -> list[str]:
    base_flags, mcp = resolve_args(profile), mcp_flags(profile, local=local)[0]
    cmd = [resolve_binary(local=local), "--mode", "rpc", *base_flags, *(["--provider", provider] if provider else [])]
    cmd += ["--model", model, "--thinking", effort, *(("--no-mcp",) if not mcp else ())]
    pairs = (("--append-system-prompt", sys_file), ("--session-dir", session_dir), ("--session-id", session_id))
    extra = profile.get("args", ())
    return [*cmd, *(a for flag, val in (*pairs, ("--session", resume)) if val for a in (flag, str(val))), *extra]


def iter_ndjson(raw: bytes) -> Iterator[dict[str, Any]]:
    for part in raw.split(b"\n"):
        if line := part.removesuffix(b"\r"):
            yield parse_json(line)


def consumed_seqs(event: Mapping[str, Any]) -> list[int]:
    if event.get("type") != "message_end" or not isinstance(msg := event.get("message"), Mapping):
        return []
    if msg.get("role") != "user":
        return []
    body = parse_json(content_text(msg.get("content")))
    if any(k in body for k in ("projection", "role", "session")) or not isinstance(evs := body.get("events"), list):
        return []
    return [s for e in evs if isinstance(e, Mapping) and isinstance(s := e.get("seq"), int)]


def meta_path(home: Path, lane: str) -> Path:
    return home / "pi" / f"{hashlib.sha256(lane.encode()).hexdigest()[:12]}.json"


def read_meta(home: Path, lane: str) -> dict[str, Any]:
    return parse_json(p.read_bytes()) if (p := meta_path(home, lane)).is_file() else {}


def write_meta(home: Path, lane: str, data: Mapping[str, Any]) -> Path:
    write_atomic(p := meta_path(home, lane), json.dumps(data, sort_keys=True) + "\n", mode=0o600)
    return p


def span_lines(stream: Path, *, limit: int | None = None) -> tuple[dict[str, Any], list[dict[str, Any]], int]:
    if not stream.is_file():
        return {}, [], 0
    raw = stream.read_bytes()
    first, sep, rest = raw.partition(b"\n")
    head = parse_json(first.removesuffix(b"\r")) if sep and first else {}
    if head.get("driver") == DRIVER and isinstance(res := head.get("resident"), str):
        base, events, ended, size = int(head.get("offset", 0)), [head], False, 0
        if (rp := Path(res)).is_file():
            chunk = rp.read_bytes()[base:limit]
            for part in chunk.split(b"\n"):
                if not part and size >= len(chunk):
                    break
                size = min(len(chunk), size + len(part) + 1)
                if not (line := part.removesuffix(b"\r")):
                    continue
                events.append(ev := parse_json(line))
                k = ev.get("type")
                handled = ev.get("command") == "prompt" and (
                    not ev.get("success") or (ev.get("data") or {}).get("disposition") == "handled"
                )
                if k in ("agent_settled", "ccu.exit") or (k == "response" and handled):
                    ended = True
                    break
        if not ended and rest:
            events.extend(iter_ndjson(rest))
        return head, events, base + size
    view = raw if limit is None else raw[:limit]
    return head, list(iter_ndjson(view)), len(view)


def span_started(stream: Path, run_id: str) -> bool:
    head, evs, _ = span_lines(stream)
    return (
        head.get("driver") == DRIVER
        and head.get("run") == run_id
        and any(
            e.get("type") in ("agent_start", "agent_settled", "ccu.exit")
            or (e.get("type") == "response" and e.get("command") == "prompt" and e.get("success"))
            for e in evs[1:]
        )
    )


def acked_seqs(stream: Path) -> set[int]:
    return {
        int(m[1])
        for e in span_lines(stream)[1][1:]
        if e.get("type") == "response" and e.get("success") and (m := STEER_ID.match(str(e.get("id") or "")))
    }


def ccu_pid(out_file: Path) -> int | None:
    evs = iter_ndjson(out_file.read_bytes()) if out_file.is_file() else ()
    return next((p for e in evs if e.get("type") == "ccu.pid" and isinstance(p := e.get("pid"), int)), None)


def err_tail(out_file: Path, fallback: str = "pi exited") -> str:
    err = out_file.with_suffix(".log")
    tail = err.read_text(errors="replace").strip().splitlines() if err.is_file() else []
    return tail[-1] if tail else fallback


async def fifo_write(fifo: Path, data: bytes, *, timeout: float = 15.0) -> bool:
    try:
        fd = os.open(str(fifo), os.O_WRONLY | os.O_NONBLOCK)
    except OSError:
        return False
    loop = asyncio.get_running_loop()
    view, deadline = memoryview(data), loop.time() + timeout
    try:
        while view:
            try:
                view = view[os.write(fd, view) :]
            except BlockingIOError:
                if (rem := deadline - loop.time()) <= 0:
                    return False
                ready = asyncio.Event()
                loop.add_writer(fd, ready.set)
                try:
                    await asyncio.wait_for(ready.wait(), rem)
                finally:
                    loop.remove_writer(fd)
        return True
    except (OSError, TimeoutError):
        return False
    finally:
        os.close(fd)


def alive(pid: int | None, *, group: bool = False) -> bool:
    if not isinstance(pid, int) or pid <= 0:
        return False
    with suppress(ChildProcessError):
        if not os.waitpid(pid, os.WNOHANG)[0]:
            return True
        if not group:
            return False
    try:
        return (os.killpg if group else os.kill)(pid, 0) is None
    except (ProcessLookupError, PermissionError):
        return False


async def terminate_group(pgid: int | None, pi_pid: int | None = None, *, timeout: float = 5.0) -> None:
    for sig, wait_s in ((signal.SIGTERM, timeout), (signal.SIGKILL, 1.0)):
        if not (alive(pgid, group=True) or alive(pi_pid)):
            return
        for target, fn in ((pgid, os.killpg), (pi_pid, os.kill)):
            if isinstance(target, int) and target > 0:
                try:
                    fn(target, sig)
                    break
                except (ProcessLookupError, PermissionError):
                    pass
        deadline, step = asyncio.get_running_loop().time() + wait_s, 0.02
        while asyncio.get_running_loop().time() < deadline and (alive(pgid, group=True) or alive(pi_pid)):
            await effects.wait(step)
            step = min(step * 1.5, 0.1)


async def terminate_residents(home: Path) -> None:
    for path in (home / "pi").glob("*.json"):
        meta = parse_json(path.read_bytes())
        await terminate_group(meta.get("pgid"), meta.get("pi_pid"))
        path.unlink(missing_ok=True)


def normalize_usage(u: Mapping[str, Any]) -> dict[str, Any]:
    inp, out = int(u.get("input") or 0), int(u.get("output") or 0)
    cr, cw, cw1 = int(u.get("cacheRead") or 0), int(u.get("cacheWrite") or 0), int(u.get("cacheWrite1h") or 0)
    cc = {"ephemeral_5m_input_tokens": max(0, cw - cw1), "ephemeral_1h_input_tokens": cw1}
    base = {"input_tokens": inp, "output_tokens": out, "cache_read_input_tokens": cr}
    return base | {"cache_creation_input_tokens": cw, "cache_write_input_tokens": cw, "cache_creation": cc}


def tool_name(name: str) -> str:
    if name in TOOLS:
        return TOOLS[name]
    return f"{p[1]}: {p[2]}" if name.startswith("mcp__") and len(p := name.split("__", 2)) == 3 else name


def tool_args(name: str, args: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(args)
    if name == "edit":
        if isinstance(edits := out.get("edits"), list) and edits and all(isinstance(e, Mapping) for e in edits):
            out["old_string"] = "\n".join(str(e.get("oldText", "")) for e in edits)
            out["new_string"] = "\n".join(str(e.get("newText", "")) for e in edits)
        elif isinstance(out.get("oldText"), str) and isinstance(out.get("newText"), str):
            out["old_string"], out["new_string"] = out["oldText"], out["newText"]
    return out


def content_text(raw: object) -> str:
    if isinstance(raw, list):
        return "\n".join(str(b.get("text", "")) for b in raw if isinstance(b, Mapping) and b.get("type") == "text")
    return raw if isinstance(raw, str) else ""


class Translator:
    def __init__(self, model: str = "", prices: Mapping[str, Mapping[str, float]] = PRICES) -> None:
        self.model, self.prices, self.session, self.text, self.error, self.seq = model, prices, None, "", None, 0
        self.usage: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0, 0, 0])

    def _add_usage(self, model: str, u: Mapping[str, Any]) -> dict[str, Any]:
        n, cc = (norm := normalize_usage(u)), norm["cache_creation"]
        vals = (n["input_tokens"], n["cache_read_input_tokens"], cc["ephemeral_5m_input_tokens"])
        vals = (*vals, cc["ephemeral_1h_input_tokens"], n["output_tokens"])
        if model and any(vals):
            for i, v in enumerate(vals):
                self.usage[model][i] += v
        return norm

    def _model_usage(self) -> dict[str, dict[str, Any]]:
        mu: dict[str, dict[str, Any]] = {}
        for m, (inp, cr, cw5, cw1, out) in self.usage.items():
            cw = cw5 + cw1
            cc = {"ephemeral_5m_input_tokens": cw5, "ephemeral_1h_input_tokens": cw1}
            u = {"input_tokens": inp, "output_tokens": out, "cache_read_input_tokens": cr}
            u |= {"cache_write_input_tokens": cw, "cache_creation": cc}
            row = {"inputTokens": inp, "outputTokens": out, "cacheReadInputTokens": cr}
            mu[m] = row | {"cacheCreationInputTokens": cw, "costUSD": price(m, u, self.prices)}
        return mu

    def _result(self, failed: bool, text: str) -> dict[str, Any]:
        head = {"type": "result", "subtype": "error" if failed else "success", "is_error": failed}
        return head | {"session_id": self.session, "result": text, "modelUsage": self._model_usage(), "scoped": True}

    def translate(self, event: Mapping[str, Any]) -> Mapping[str, Any]:
        if (kind := event.get("type")) in QUIET:
            return {}
        match kind:
            case "ccu.start":
                self.model = str(event["model"]).rpartition("anthropic.")[2] if event.get("model") else self.model
                self.session = str(event["session"]) if event.get("session") else self.session
                return event
            case "session":
                self.session = event.get("id") or self.session
                return event
            case "response":
                cmd = event.get("command")
                if cmd == "get_state" and event.get("success") and isinstance(d := event.get("data"), Mapping):
                    self.session = str(d.get("sessionId") or self.session or "") or None
                elif cmd == "prompt" and not event.get("success"):
                    self.error = str(event.get("error") or "prompt failed")
                    return self._result(True, self.error)
                elif cmd == "prompt" and (event.get("data") or {}).get("disposition") == "handled":
                    return self._result(False, self.text)
                return {}
            case "message_end":
                msg = event.get("message") or {}
                role = msg.get("role")
                if role == "assistant":
                    self.model = (model := str(msg.get("model") or self.model).split("anthropic.")[-1]) or self.model
                    blocks, texts = [], []
                    for b in msg.get("content") or ():
                        if not isinstance(b, Mapping):
                            continue
                        if b.get("type") == "text":
                            blocks.append({"type": "text", "text": (txt := str(b.get("text") or ""))})
                            if txt.strip():
                                texts.append(txt)
                        elif b.get("type") == "toolCall":
                            name, args = str(b.get("name") or ""), b.get("arguments")
                            inp = tool_args(name, args if isinstance(args, Mapping) else {})
                            blocks.append({"type": "tool_use", "id": b["id"], "name": tool_name(name), "input": inp})
                    if texts:
                        self.text = "\n".join(texts)
                    if (stop := msg.get("stopReason")) in ("error", "aborted"):
                        self.error = str(msg.get("errorMessage") or stop)
                    elif stop in ("stop", "toolUse", "length"):
                        self.error = None
                    self.seq += 1
                    rid = msg.get("responseId") or f"pi-{self.seq}"
                    out_msg: dict[str, Any] = {"id": rid, "role": "assistant", "model": model, "content": blocks}
                    u = msg.get("usage")
                    if isinstance(u, Mapping) and any(u.get(k) for k in ("input", "output", "cacheRead", "cacheWrite")):
                        out_msg["usage"] = self._add_usage(model, u)
                    return {"type": "assistant", "message": out_msg}
                if role == "toolResult":
                    item = {"type": "tool_result", "tool_use_id": msg["toolCallId"]}
                    body = item | {"is_error": bool(msg.get("isError")), "content": content_text(msg.get("content"))}
                    return {"type": "user", "message": {"content": [body]}}
                return {}
            case "compaction_end":
                res = event.get("result")
                if isinstance(res, Mapping) and isinstance(u := res.get("usage"), Mapping) and self.model:
                    self.seq += 1
                    m = {"id": f"pi-compact-{self.seq}", "role": "assistant", "model": self.model, "content": []}
                    return {"type": "assistant", "message": m | {"usage": self._add_usage(self.model, u)}}
                return {}
            case "tool_execution_start":
                args = event.get("args") if isinstance(event.get("args"), Mapping) else {}
                desc = args.get("description") or args.get("explanation")
                if tool_name(str(event.get("toolName") or "")) != "Bash" or (isinstance(desc, str) and desc.strip()):
                    return {}
                cmd = args.get("command") if isinstance(args.get("command"), str) else ""
                watch = bool(CI_WATCH.search(cmd) or (CI_POLL.search(cmd) and re.search(r"\bsleep\b", cmd)))
                return {"type": "pi.step", "text": "Waiting for CI" if watch else "Running command"}
            case "auto_retry_start":
                a, m = event.get("attempt"), event.get("maxAttempts")
                att = a if isinstance(a, int) and not isinstance(a, bool) and a > 0 else None
                cap = m if isinstance(m, int) and not isinstance(m, bool) and m > 0 else None
                suffix = f" {att} of {cap}" if att and cap else f" {att}" if att else ""
                return {"type": "pi.step", "text": f"Model retry{suffix}"}
            case "auto_retry_end":
                if not event.get("success") and (err := event.get("finalError")):
                    self.error = str(err)
                return {}
            case "agent_settled":
                failed = bool(event.get("aborted")) or self.error is not None
                return self._result(failed, (self.error or "aborted") if failed else self.text)
            case _:
                return event
