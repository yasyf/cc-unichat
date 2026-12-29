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
from collections.abc import Iterator, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any

from . import effects
from .hosts import PROFILES, parse_json, price

DRIVER, PRICES = "pi", PROFILES["prices"]
UI_DIALOGS = frozenset(("select", "confirm", "input", "editor"))
CONFIRM_YES = frozenset(("yes", "y", "true", "confirm", "confirmed", "ok", "allow", "approve"))
CANCEL_ANS = frozenset(("cancel", "cancelled", "canceled"))
TOOLS = {"read": "Read", "edit": "Edit", "write": "Write", "bash": "Bash", "grep": "Grep", "find": "Glob", "ls": "LS"}
QUIET = frozenset(
    "agent_start agent_end turn_start turn_end message_start message_update "
    "tool_execution_start tool_execution_update tool_execution_end queue_update "
    "thinking_level_changed session_info_changed compaction_start auto_retry_start ccu.pid".split()
)
STEER_ID = re.compile(r"^ccu-s(\d+)-")
NPM_PIN = re.compile(r"^npm:(?:@[^/@\s]+/)?[^/@\s]+@\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$")
GIT_PIN = re.compile(
    r"^(?:(?:git:)?(?i:https?|ssh|git)://[^/\s]+/|git:(?:git@[^:\s]+:|[^/:\s]+/))[^/@\s#]+(?:/[^/@\s#]+)+[@#]\S+$"
)
PKG_KEYS = frozenset({"source", "autoload", "extensions", "skills", "prompts", "themes"})
REMOTE_PREP = (
    "import json, os, shutil, sys, tempfile\nfrom pathlib import Path\nos.umask(0o077)\nd = json.load(sys.stdin)\n"
    "def put(p, s):\n"
    "    p.parent.mkdir(mode=0o700, parents=True, exist_ok=True)\n"
    "    fd, t = tempfile.mkstemp(dir=p.parent); os.fchmod(fd, 0o600)\n"
    "    with os.fdopen(fd, 'w') as f: f.write(s)\n"
    "    os.replace(t, p)\n"
    "h = Path(d['home']).expanduser()\nad, sd = h / 'agents' / d['role'], h / 'sessions'\n"
    "sd.mkdir(mode=0o700, parents=True, exist_ok=True)\nsf, gd = ad / 'settings.json', ad / 'git'\n"
    "try: old = json.loads(sf.read_text()).get('packages') if sf.is_file() and not sf.is_symlink() else None\n"
    "except Exception: old = None\n"
    "if old != json.loads(d['files']['settings.json']).get('packages') and gd.is_dir() and not gd.is_symlink():\n"
    "    shutil.rmtree(gd)\n"
    "for k, v in d['files'].items(): (ad / k).unlink(missing_ok=True) if v is None else put(ad / k, v)\n"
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


def validate_package(entry: Any) -> str | dict[str, Any]:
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
    raw = (PROFILES.get("pi") or {}).get("packages", ()) if (r := profile.get("pi_packages")) is None else r
    if isinstance(raw, str | bytes) or not isinstance(raw, Sequence):
        raise ValueError("pi packages must be a list")
    items = [validate_package(entry) for entry in raw]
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


def ccu_daemon_registered() -> bool:
    tdir = Path(e) if (e := os.environ.get("AGENT_CORE_TOOLS_DIR")) else Path.home() / ".local/state/agent-core/tools"
    if (tdir / "ccu.sock").exists():
        return True
    if (p := tdir / "ccu.json").is_file() and (row := parse_json(p.read_bytes())).get("v") == 1:
        if row.get("name") == "ccu" and isinstance(sock := row.get("socket"), str) and sock:
            return True
    return any(
        (s.partition("=")[0].strip() if "=" in s and not s.startswith("=") else Path(s).name.removesuffix(".sock"))
        == "ccu"
        for part in os.environ.get("AGENT_CORE_TOOL_SOCKETS", "").split(",")
        if (s := part.strip())
    )


def mcp_flags(profile: Mapping[str, Any], *, local: bool = True) -> tuple[bool, bool]:
    want = bool(profile.get("pi_mcp", (PROFILES.get("pi") or {}).get("mcp", True)))
    ccu = want and local and not ccu_daemon_registered()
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
    mcp_json = json.dumps({"mcpServers": servers}, indent=2) + "\n" if servers else None
    return {"settings.json": json.dumps(doc, indent=2) + "\n", "mcp.json": mcp_json}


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
    agent_dir, sess_dir, pkgs, h = home / "agents" / role, home / "sessions", resolve_packages(profile), Path.home()
    missing = [
        f"~/{p.relative_to(h)}" if p.is_relative_to(h) else str(p)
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


def consumed_seqs(event: Mapping[str, Any]) -> list[int]:
    if event.get("type") != "message_end" or not isinstance(msg := event.get("message"), Mapping):
        return []
    if msg.get("role") != "user":
        return []
    body = parse_json(content_text(msg.get("content")))
    if any(k in body for k in ("projection", "role", "session")) or not isinstance(evs := body.get("events"), list):
        return []
    return [s for e in evs if isinstance(e, Mapping) and isinstance(s := e.get("seq"), int)]


def meta_path(home: Path, lane: str, drive: str = "") -> Path:
    key = f"{drive}\x1f{lane}" if drive else lane
    return home / "pi" / f"{hashlib.sha256(key.encode()).hexdigest()[:12]}.json"


def read_meta(home: Path, lane: str, drive: str = "") -> dict[str, Any]:
    return parse_json(p.read_bytes()) if (p := meta_path(home, lane, drive)).is_file() else {}


def write_meta(home: Path, lane: str, data: Mapping[str, Any], drive: str = "") -> Path:
    write_atomic(p := meta_path(home, lane, drive), json.dumps(data, sort_keys=True) + "\n", mode=0o600)
    return p


def _ndjson_offsets(raw: bytes) -> Iterator[tuple[int, dict[str, Any]]]:
    pos, total = 0, len(raw)
    for part in raw.split(b"\n"):
        if not part and pos >= total:
            break
        pos += len(part) + (1 if pos + len(part) < total else 0)
        if line := part.removesuffix(b"\r"):
            yield pos, parse_json(line)


def iter_ndjson(raw: bytes) -> Iterator[dict[str, Any]]:
    return (ev for _, ev in _ndjson_offsets(raw))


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
            for size, ev in _ndjson_offsets(chunk):
                events.append(ev)
                k = ev.get("type")
                handled = ev.get("command") == "prompt" and (
                    not ev.get("success") or (ev.get("data") or {}).get("disposition") == "handled"
                )
                if k in ("agent_settled", "ccu.exit") or (k == "response" and handled):
                    ended = True
                    break
            else:
                size = len(chunk)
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


def ui_request_tell(event: Mapping[str, Any], *, drive: str, run: str, task: str) -> tuple[str, dict[str, Any]] | None:
    if event.get("type") != "extension_ui_request" or (method := event.get("method")) not in UI_DIALOGS:
        return None
    if not (isinstance(req_id := event.get("id"), str) and req_id.strip()):
        return None
    parts = [f"[pi ui {method}] drive={drive} run={run} task={task} request_id={req_id}"]
    if title := str(event.get("title") or "").strip():
        parts.append(title)
    if method == "select" and isinstance(opts := event.get("options"), list):
        parts.append(f"options={json.dumps([str(o) for o in opts], ensure_ascii=False)}")
    elif detail := str(event.get("message" if method == "confirm" else "placeholder" if method == "input" else "prefill") or "").strip():
        parts.append(detail)
    data = {"run": run, "drive": drive, "task": task, "request_id": req_id, "ui_request": dict(event), "text": " | ".join(parts)}
    return req_id, data


def ui_request_in_stream(stream: Path, request_id: str) -> dict[str, Any] | None:
    return next(
        (
            e
            for e in span_lines(stream)[1][1:]
            if e.get("type") == "extension_ui_request" and e.get("id") == request_id and e.get("method") in UI_DIALOGS
        ),
        None,
    )


def ui_response(
    request: Mapping[str, Any],
    answer: str,
    *,
    options: Sequence[Mapping[str, Any]] = (),
    option_index: int | None = None,
) -> dict[str, Any]:
    base, method, cf = {"type": "extension_ui_response", "id": request["id"]}, request["method"], answer.strip().casefold()
    if method == "confirm":
        if cf in CANCEL_ANS:
            return base | {"cancelled": True}
        return base | {"confirmed": (option_index == 0) if option_index in (0, 1) else (cf in CONFIRM_YES)}
    if method == "select":
        raw_opts = [str(o) for o in opts] if isinstance(opts := request.get("options"), list) else []
        idx = option_index
        if idx is None and answer not in raw_opts and options:
            labels = [o.get("label") for o in options]
            idx = labels.index(answer) if answer in labels else None
        if idx is not None:
            if 0 <= idx < len(raw_opts):
                return base | {"value": raw_opts[idx]}
            if len(raw_opts) == 1 and idx == 1:
                return base | {"cancelled": True}
        if answer in raw_opts:
            return base | {"value": answer}
        if cf in CANCEL_ANS and not any(o.strip().casefold() == "cancel" for o in raw_opts):
            return base | {"cancelled": True}
    return base | {"value": answer}


def ccu_pid(out_file: Path) -> int | None:
    evs = iter_ndjson(out_file.read_bytes()) if out_file.is_file() else ()
    return next((p for e in evs if e.get("type") == "ccu.pid" and isinstance(p := e.get("pid"), int)), None)


def err_tail(out_file: Path, fallback: str = "pi exited") -> str:
    err = out_file.with_suffix(".log")
    return (err.read_text(errors="replace").strip().splitlines() or [fallback])[-1] if err.is_file() else fallback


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


def _usage_dict(inp: int, out: int, cr: int, cw5: int, cw1: int) -> dict[str, Any]:
    cw = cw5 + cw1
    cc = {"ephemeral_5m_input_tokens": cw5, "ephemeral_1h_input_tokens": cw1}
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


def content_text(raw: Any) -> str:
    if isinstance(raw, list):
        return "\n".join(str(b.get("text", "")) for b in raw if isinstance(b, Mapping) and b.get("type") == "text")
    return raw if isinstance(raw, str) else ""


class Translator:
    def __init__(self, model: str = "", prices: Mapping[str, Mapping[str, float]] = PRICES) -> None:
        self.model, self.prices, self.session, self.text, self.error, self.seq = model, prices, None, "", None, 0
        self.usage: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0, 0, 0])

    def _add_usage(self, model: str, u: Mapping[str, Any]) -> dict[str, Any]:
        inp, out = int(u.get("input") or 0), int(u.get("output") or 0)
        cr, cw, cw1 = int(u.get("cacheRead") or 0), int(u.get("cacheWrite") or 0), int(u.get("cacheWrite1h") or 0)
        cw5 = max(0, cw - cw1)
        if model and any(vals := (inp, cr, cw5, cw1, out)):
            self.usage[model] = [a + b for a, b in zip(self.usage[model], vals)]
        return _usage_dict(inp, out, cr, cw5, cw1)

    def _model_usage(self) -> dict[str, dict[str, Any]]:
        mu: dict[str, dict[str, Any]] = {}
        for m, (inp, cr, cw5, cw1, out) in self.usage.items():
            cost = price(m, _usage_dict(inp, out, cr, cw5, cw1), self.prices)
            row = {"inputTokens": inp, "outputTokens": out, "cacheReadInputTokens": cr}
            mu[m] = row | {"cacheCreationInputTokens": cw5 + cw1, "costUSD": cost}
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
                if (role := msg.get("role")) == "assistant":
                    self.model = (model := str(msg.get("model") or self.model).split("anthropic.")[-1]) or self.model
                    blocks, texts = [], []
                    for b in (b for b in msg.get("content") or () if isinstance(b, Mapping)):
                        if b.get("type") == "text":
                            blocks.append({"type": "text", "text": (txt := str(b.get("text") or ""))})
                            texts += [txt] * bool(txt.strip())
                        elif b.get("type") == "toolCall":
                            name, args = str(b.get("name") or ""), b.get("arguments")
                            inp = tool_args(name, args if isinstance(args, Mapping) else {})
                            blocks.append({"type": "tool_use", "id": b["id"], "name": tool_name(name), "input": inp})
                    self.text = "\n".join(texts) if texts else self.text
                    if (stop := msg.get("stopReason")) in ("error", "aborted"):
                        self.error = str(msg.get("errorMessage") or stop)
                    elif stop in ("stop", "toolUse", "length"):
                        self.error = None
                    self.seq += 1
                    rid, u = msg.get("responseId") or f"pi-{self.seq}", msg.get("usage")
                    out_msg: dict[str, Any] = {"id": rid, "role": "assistant", "model": model, "content": blocks}
                    if isinstance(u, Mapping) and any(u.get(k) for k in ("input", "output", "cacheRead", "cacheWrite")):
                        out_msg["usage"] = self._add_usage(model, u)
                    return {"type": "assistant", "message": out_msg}
                if role == "toolResult":
                    item = {"type": "tool_result", "tool_use_id": msg["toolCallId"]}
                    body = item | {"is_error": bool(msg.get("isError")), "content": content_text(msg.get("content"))}
                    return {"type": "user", "message": {"content": [body]}}
                if role == "user" and (txt := content_text(msg.get("content"))):
                    return {"type": "user", "message": {"role": "user", "content": [{"type": "text", "text": txt}]}}
                return {}
            case "compaction_end":
                res = event.get("result")
                if isinstance(res, Mapping) and isinstance(u := res.get("usage"), Mapping) and self.model:
                    self.seq += 1
                    m = {"id": f"pi-compact-{self.seq}", "role": "assistant", "model": self.model, "content": []}
                    return {"type": "assistant", "message": m | {"usage": self._add_usage(self.model, u)}}
                return {}
            case "auto_retry_end":
                if not event.get("success") and (err := event.get("finalError")):
                    self.error = str(err)
                return {}
            case "agent_settled":
                failed = bool(event.get("aborted")) or self.error is not None
                return self._result(failed, (self.error or "aborted") if failed else self.text)
            case _:
                return event
