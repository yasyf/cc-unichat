from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import uuid
from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import effects
from .hosts import PROFILES, parse_json, price

DRIVER, PROTOCOL_VERSION, PRICES = "pi", 1, PROFILES["prices"]
TOOLS = {"read": "Read", "edit": "Edit", "write": "Write", "bash": "Bash", "grep": "Grep", "find": "Glob", "ls": "LS"}
QUIET = frozenset(
    "agent_start agent_end turn_start turn_end message_start message_update "
    "tool_execution_start tool_execution_update tool_execution_end queue_update "
    "thinking_level_changed session_info_changed compaction_start auto_retry_start".split()
)
DEFAULT_FLAGS = ("--offline", "--no-skills", "--no-context-files", "--no-prompt-templates", "--no-themes")
SAFE_ID = re.compile(r"[^A-Za-z0-9._-]+")
PRELUDE = (
    "f=$(mktemp); trap 'rm -f \"$f\"' EXIT; "
    'dd bs=1 count="$1" of="$f" 2>/dev/null; shift; "$@" --append-system-prompt "$f" -p'
)


def is_pi_model(model: str | None) -> bool:
    return isinstance(model, str) and model.startswith("pi:") and len(model) > 3


def is_pi(role: str, profile: Mapping[str, Any], lane_model: str | None = None) -> bool:
    if profile.get("driver") == DRIVER or is_pi_model(profile.get("model")):
        return True
    return role == "owner" and profile.get("host") == "local" and is_pi_model(lane_model)


def is_resident(role: str, profile: Mapping[str, Any], lane_model: str | None = None) -> bool:
    return role == "owner" and profile.get("host") == "local" and is_pi(role, profile, lane_model)


def resolve_model(role: str, profile: Mapping[str, Any], lane_model: str | None = None) -> tuple[str | None, str]:
    raw = lane_model if role == "owner" and is_pi_model(lane_model) else str(profile["model"])
    aliases = (PROFILES.get("pi") or {}).get("aliases") or {}
    spec = str(aliases.get(s := raw.removeprefix("pi:"), s))
    if "/" in spec:
        p, _, m = spec.partition("/")
        return p, m
    if spec.startswith(("gpt-", "o1", "o3", "o4")):
        return "openai", spec
    return ("anthropic" if spec.startswith("claude-") else None), spec


def provider_env(provider: str | None) -> set[str]:
    return {"OPENAI_API_KEY"} if provider == "openai" else set()


def resolve_binary() -> str:
    if configured := (PROFILES.get("pi") or {}).get("binary"):
        return str(configured)
    found = shutil.which("pi")
    if found and Path(found).resolve().name == "mise" and (mise := shutil.which("mise")):
        out = subprocess.run([mise, "which", "pi"], capture_output=True, text=True, timeout=5)
        if out.returncode == 0 and (real := out.stdout.strip()):
            return real
    return found or "pi"


def resolve_extensions(profile: Mapping[str, Any]) -> tuple[str, ...]:
    raw = profile.get("pi_extensions")
    cfg = ((PROFILES.get("pi") or {}).get("extensions") or ()) if raw is None else raw
    exts = [str(Path(str(e)).expanduser()) for e in cfg if str(e).strip()]
    env_ext = os.environ.get("PI_CC_EXTENSION", "").strip()
    if env_ext and (p := str(Path(env_ext).expanduser())) not in exts:
        exts.append(p)
    return tuple(exts)


def config_fingerprint(
    provider: str | None,
    model: str,
    effort: str,
    rules: str,
    *,
    mcp: bool,
    exts: Sequence[str] = (),
    extra: Sequence[str] = (),
) -> str:
    raw = json.dumps([provider, model, effort, rules, mcp, list(exts), list(extra)], ensure_ascii=False).encode()
    return hashlib.sha256(raw).hexdigest()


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


def prepare_home(
    home: Path, role: str, profile: Mapping[str, Any], verbs: Sequence[str], *, python: str = sys.executable
) -> tuple[Path, Path]:
    agent_dir, sess_dir = home / "agents" / role, home / "sessions"
    agent_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    sess_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    want_cfg = json.dumps({"cacheWarming": "off", "quietStartup": True}, indent=2) + "\n"
    if not (sf := agent_dir / "settings.json").is_file() or sf.read_text() != want_cfg:
        sf.write_text(want_cfg)
    pi_cfg, servers = PROFILES.get("pi") or {}, {}
    exp = pi_cfg.get("exposure", "direct")
    if profile.get("pi_mcp", pi_cfg.get("mcp", True)):
        servers["ccu"] = {
            "command": python,
            "args": ["-P", "-m", "cc_unichat", "mcp", *verbs],
            "exposure": profile.get("pi_exposure", exp),
            "description": "cc-unichat live state, posts, tasks, spend, and logs",
        }
    for name, spec in (profile.get("mcp") or {}).items():
        servers[name] = {k: v for k, v in spec.items() if k != "type"} | {"exposure": spec.get("exposure", exp)}
    mcp_file = agent_dir / "mcp.json"
    if servers:
        want_mcp = json.dumps({"mcpServers": servers}, indent=2) + "\n"
        if not mcp_file.is_file() or mcp_file.read_text() != want_mcp:
            mcp_file.write_text(want_mcp)
    elif mcp_file.exists():
        mcp_file.unlink()
    return agent_dir, sess_dir


def pi_argv(
    provider: str | None,
    model: str,
    effort: str,
    *,
    mode: str = "rpc",
    session_dir: Path | None = None,
    session_id: str | None = None,
    resume: str | None = None,
    sys_file: Path | None = None,
    mcp: bool = True,
    extensions: Sequence[str] = (),
    extra: Sequence[str] = (),
) -> list[str]:
    base_flags = tuple((PROFILES.get("pi") or {}).get("args", DEFAULT_FLAGS))
    cmd = [resolve_binary(), "--mode", mode, *base_flags, *(["--provider", provider] if provider else [])]
    mcp_flag = ["-e", "builtin:mcp"] if mcp else ["--no-mcp"]
    cmd += ["--model", model, "--thinking", effort, "--no-extensions", *mcp_flag]
    for ext in extensions:
        cmd += ["-e", ext]
    cmd += ["--append-system-prompt", str(sys_file)] if sys_file is not None else []
    cmd += ["--session-dir", str(session_dir)] if session_dir else []
    cmd += ["--session-id", session_id] if session_id else []
    return [*cmd, *(["--session", resume] if resume else []), *extra]


def argv(
    provider: str | None,
    model: str,
    effort: str,
    rules: str,
    *,
    session_dir: Path | None = None,
    resume: str | None = None,
    mcp: bool = True,
    extra: Sequence[str] = (),
) -> tuple[list[str], bytes]:
    cmd = pi_argv(provider, model, effort, mode="json", session_dir=session_dir, resume=resume, mcp=mcp, extra=extra)
    if not rules:
        return [*cmd, "-p"], b""
    lead = rules.encode("utf-8")
    return ["sh", "-c", PRELUDE, "_", str(len(lead)), *cmd], lead


def sessions_dir() -> Path:
    if raw := os.environ.get("AGENT_CORE_SESSIONS_DIR"):
        return Path(raw)
    return Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state") / "agent-core" / "sessions"


def meta_path(home: Path, lane: str) -> Path:
    return home / "pi" / f"{hashlib.sha256(lane.encode()).hexdigest()[:12]}.json"


def read_meta(home: Path, lane: str) -> dict[str, Any]:
    return parse_json(p.read_bytes()) if (p := meta_path(home, lane)).is_file() else {}


def write_meta(home: Path, lane: str, data: Mapping[str, Any]) -> Path:
    write_atomic(p := meta_path(home, lane), json.dumps(data, sort_keys=True) + "\n", mode=0o600)
    return p


def remove_meta(home: Path, lane: str) -> None:
    with suppress(OSError):
        meta_path(home, lane).unlink()


def registry_path(session_id: str, directory: Path | None = None) -> Path:
    return (directory or sessions_dir()) / f"{SAFE_ID.sub('_', session_id).strip('.') or 'session'}.json"


def read_registry(session_id: str | None, directory: Path | None = None) -> dict[str, Any] | None:
    if session_id and (p := registry_path(session_id, directory)).is_file():
        if (row := parse_json(p.read_bytes())).get("v") == PROTOCOL_VERSION:
            return row
    return None


def remove_stale_registry(session_id: str, directory: Path | None = None) -> None:
    reg = read_registry(session_id, directory)
    if reg is None or not pid_alive(reg.get("pid"), reg.get("pid_started_ms")):
        with suppress(OSError):
            registry_path(session_id, directory).unlink()


def pid_started_ms(pid: int) -> int | None:
    env = os.environ | {"LC_ALL": "C"}
    out = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)], capture_output=True, text=True, env=env, timeout=5)
    if out.returncode != 0 or not (raw := out.stdout.strip()):
        return None
    try:
        dt = datetime.strptime(" ".join(raw.split()), "%a %b %d %H:%M:%S %Y").astimezone(UTC)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def pid_alive(pid: int | None, started_ms: int | None = None) -> bool:
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        if os.waitpid(pid, os.WNOHANG)[0]:
            return False
    except ChildProcessError:
        try:
            os.kill(pid, 0)
        except (ProcessLookupError, PermissionError):
            return False
    return started_ms is None or (actual := pid_started_ms(pid)) is None or abs(actual - started_ms) <= 2000


def entry_alive(entry: Mapping[str, Any] | None) -> bool:
    if not isinstance(entry, Mapping) or not pid_alive(entry.get("pid"), entry.get("pid_started_ms")):
        return False
    sock = entry.get("deliver_socket")
    try:
        return isinstance(sock, str) and bool(sock) and stat.S_ISSOCK(os.stat(sock).st_mode)
    except OSError:
        return False


def iter_ndjson(raw: bytes) -> Iterator[dict[str, Any]]:
    for part in raw.split(b"\n"):
        if line := part.removesuffix(b"\r"):
            yield parse_json(line)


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
                size += len(part) + (1 if size + len(part) < len(chunk) else 0)
                if not (line := part.removesuffix(b"\r")):
                    continue
                events.append(ev := parse_json(line))
                if ev.get("type") in ("agent_settled", "ccu.exit"):
                    ended = True
                    break
        if not ended and rest:
            events.extend(iter_ndjson(rest))
        return head, events, base + size
    view = raw if limit is None else raw[:limit]
    return head, list(iter_ndjson(view)), len(view)


def span_started(stream: Path, run_id: str) -> bool:
    head, evs, _ = span_lines(stream)
    if head.get("driver") != DRIVER or head.get("run") != run_id or not isinstance(head.get("resident"), str):
        return False
    return any(
        e.get("type") in ("agent_start", "agent_settled", "ccu.exit") or span_owner(e)[0] == run_id for e in evs[1:]
    )


def tail_span(res_out: Path) -> tuple[int, list[dict[str, Any]]]:
    if not res_out.is_file():
        return 0, []
    raw, pos, after, tail = res_out.read_bytes(), 0, 0, []
    for part in raw.split(b"\n"):
        end = pos + len(part) + (1 if pos + len(part) < len(raw) else 0)
        if line := part.removesuffix(b"\r"):
            ev = parse_json(line)
            after, tail = (end, []) if ev.get("type") in ("agent_settled", "ccu.exit") else (after, [*tail, ev])
        pos = end
    return after, tail


def _ccu_details(event: Mapping[str, Any]) -> Mapping[str, Any] | None:
    if event.get("type") != "message_end" or not isinstance(msg := event.get("message"), Mapping):
        return None
    if msg.get("role") == "custom" and isinstance(det := msg.get("details"), Mapping) and det.get("source") == "ccu":
        return det
    return None


def consumed_seq(event: Mapping[str, Any], run_id: str) -> int | None:
    det = _ccu_details(event)
    if det and det.get("subject_id") == f"{run_id}:inbox" and isinstance(s := det.get("seq"), int):
        return s
    return None


def span_owner(event: Mapping[str, Any]) -> tuple[str | None, int | None]:
    if not (det := _ccu_details(event)):
        return None, None
    meta = det.get("meta")
    rid = str(meta["run"]) if isinstance(meta, Mapping) and meta.get("run") else None
    return rid, det["seq"] if isinstance(det.get("seq"), int) else None


async def deliver_call(sock: Path | str, frame: Mapping[str, Any], *, timeout: float = 10.0) -> dict[str, Any]:
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(str(sock)), min(timeout, 5.0))
        writer.write(json.dumps(frame, ensure_ascii=False).encode("utf-8") + b"\n")
        await writer.drain()
        buf, deadline, rem = bytearray(), asyncio.get_running_loop().time() + timeout, timeout
        while (rem := deadline - asyncio.get_running_loop().time()) > 0:
            if not (chunk := await asyncio.wait_for(reader.read(65536), rem)):
                break
            buf.extend(chunk)
            if (nl := buf.find(b"\n")) != -1:
                return parse_json(bytes(buf[:nl]).removesuffix(b"\r"))
        if buf:
            return parse_json(bytes(buf).removesuffix(b"\r"))
        return {"ok": False, "error": "eof" if rem > 0 else "timeout"}
    except (OSError, TimeoutError) as err:
        return {"ok": False, "error": repr(err)}
    finally:
        if writer is not None:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()


async def health_ping(sock: Path | str, *, timeout: float = 5.0) -> dict[str, Any]:
    frame = {"v": PROTOCOL_VERSION, "type": "health.ping", "id": f"hp-{uuid.uuid4().hex[:8]}"}
    r = await deliver_call(sock, frame, timeout=timeout)
    return r if r.get("type") == "health.ok" and r.get("ok") is True else {}


async def deliver_message(
    sock: Path | str,
    *,
    session_id: str,
    subject_id: str,
    seq: int,
    content: str,
    deliver_as: str = "auto",
    event_type: str = "run.start",
    meta: Mapping[str, str] | None = None,
    timeout: float = 15.0,
) -> dict[str, Any]:
    frame: dict[str, Any] = {
        "v": PROTOCOL_VERSION,
        "type": "message.deliver",
        "id": f"ccu-{uuid.uuid4().hex[:12]}",
        "source": "ccu",
        "session_id": session_id,
        "subject_id": subject_id,
        "seq": seq,
        "event_type": event_type,
        "deliver_as": deliver_as,
        "content": content,
    }
    if meta:
        frame["meta"] = {str(k): str(v) for k, v in meta.items()}
    return await deliver_call(sock, frame, timeout=timeout)


def fifo_write(fifo: Path | str, payload: Mapping[str, Any]) -> bool:
    try:
        fd = os.open(str(fifo), os.O_WRONLY | os.O_NONBLOCK)
    except OSError:
        return False
    try:
        os.write(fd, json.dumps(payload, ensure_ascii=False).encode("utf-8") + b"\n")
        return True
    except OSError:
        return False
    finally:
        os.close(fd)


def _err_tail(out_file: Path, fallback: str) -> str:
    err = out_file.with_suffix(".log")
    tail = err.read_text(errors="replace").strip().splitlines() if err.is_file() else []
    return tail[-1] if tail else fallback


async def wait_registry(
    session_id: str,
    out_file: Path,
    *,
    pgid: int | None = None,
    stopped: Callable[[], str | None] | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    deadline, step = loop.time() + timeout, 0.02
    while True:
        if stopped and (why := stopped()):
            raise RuntimeError(why)
        if out_file.is_file():
            for ev in iter_ndjson(out_file.read_bytes()):
                if ev.get("type") == "ccu.exit":
                    raise RuntimeError(_err_tail(out_file, f"resident pi exited ({ev.get('code')})"))
        if pgid is not None and not pid_alive(pgid):
            raise RuntimeError(_err_tail(out_file, f"resident pi process {pgid} exited before registering"))
        if (reg := read_registry(session_id)) and entry_alive(reg):
            ping = await health_ping(reg["deliver_socket"], timeout=3.0)
            if ping.get("ok") and ping.get("session_id") == session_id:
                return reg | {"idle": bool(ping.get("idle", True))}
        if loop.time() >= deadline:
            raise TimeoutError(f"resident pi {session_id} did not publish agent-core registry / deliver_socket")
        await effects.wait(min(step, max(0.01, deadline - loop.time())))
        step = min(step * 1.5, 0.1)


async def terminate_resident(
    reg: Mapping[str, Any] | None, meta: Mapping[str, Any] | None = None, *, timeout: float = 5.0
) -> None:
    meta = meta or {}
    started = reg.get("pid_started_ms") if isinstance(reg, Mapping) else None
    pi_pid = reg.get("pid") if isinstance(reg, Mapping) and pid_alive(reg.get("pid"), started) else None
    pgid = meta.get("pgid") if isinstance(meta.get("pgid"), int) and pid_alive(meta.get("pgid")) else None
    if isinstance(pi_pid, int):
        with suppress(ProcessLookupError, PermissionError):
            os.kill(pi_pid, signal.SIGTERM)
    elif isinstance(pgid, int):
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(pgid, signal.SIGTERM)
    deadline, step = asyncio.get_running_loop().time() + timeout, 0.02
    while asyncio.get_running_loop().time() < deadline:
        pi_up = isinstance(pi_pid, int) and pid_alive(pi_pid, started)
        if not pi_up and not (isinstance(pgid, int) and pid_alive(pgid)):
            break
        await effects.wait(step)
        step = min(step * 1.5, 0.1)
    if isinstance(pi_pid, int) and pid_alive(pi_pid, started):
        with suppress(ProcessLookupError, PermissionError):
            os.kill(pi_pid, signal.SIGKILL)
    if isinstance(pgid, int) and pid_alive(pgid):
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(pgid, signal.SIGKILL)
    if isinstance(sid := (reg.get("id") if isinstance(reg, Mapping) else None) or meta.get("session"), str) and sid:
        remove_stale_registry(sid)


def normalize_usage(u: Mapping[str, Any]) -> dict[str, Any]:
    inp, out = int(u.get("input") or 0), int(u.get("output") or 0)
    cr, cw, cw1 = int(u.get("cacheRead") or 0), int(u.get("cacheWrite") or 0), int(u.get("cacheWrite1h") or 0)
    cc = {"ephemeral_5m_input_tokens": max(0, cw - cw1), "ephemeral_1h_input_tokens": cw1}
    return {
        "input_tokens": inp,
        "output_tokens": out,
        "cache_read_input_tokens": cr,
        "cache_creation_input_tokens": cw,
        "cache_write_input_tokens": cw,
        "cache_creation": cc,
    }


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
        norm = normalize_usage(u)
        cc = norm["cache_creation"]
        vals = (
            norm["input_tokens"],
            norm["cache_read_input_tokens"],
            cc["ephemeral_5m_input_tokens"],
            cc["ephemeral_1h_input_tokens"],
            norm["output_tokens"],
        )
        if model and any(vals):
            for i, v in enumerate(vals):
                self.usage[model][i] += v
        return norm

    def _model_usage(self) -> dict[str, dict[str, Any]]:
        mu: dict[str, dict[str, Any]] = {}
        for m, (inp, cr, cw5, cw1, out) in self.usage.items():
            cw = cw5 + cw1
            u = {
                "input_tokens": inp,
                "output_tokens": out,
                "cache_read_input_tokens": cr,
                "cache_write_input_tokens": cw,
                "cache_creation": {"ephemeral_5m_input_tokens": cw5, "ephemeral_1h_input_tokens": cw1},
            }
            mu[m] = {
                "inputTokens": inp,
                "outputTokens": out,
                "cacheReadInputTokens": cr,
                "cacheCreationInputTokens": cw,
                "costUSD": price(m, u, self.prices),
            }
        return mu

    def _result(self, failed: bool, text: str) -> dict[str, Any]:
        return {
            "type": "result",
            "subtype": "error" if failed else "success",
            "is_error": failed,
            "session_id": self.session,
            "result": text,
            "modelUsage": self._model_usage(),
            "scoped": True,
        }

    def translate(self, event: Mapping[str, Any]) -> Mapping[str, Any]:
        if (kind := event.get("type")) in QUIET:
            return {}
        match kind:
            case "ccu.start":
                self.model = str(event["model"]) if event.get("model") else self.model
                self.session = str(event["session"]) if event.get("session") else self.session
                return event
            case "session":
                self.session = event.get("id") or self.session
                return event
            case "response":
                if event.get("command") == "prompt" and not event.get("success"):
                    self.error = str(event.get("error") or "prompt failed")
                    return self._result(True, self.error)
                return {}
            case "message_end":
                msg = event.get("message") or {}
                role = msg.get("role")
                if role == "assistant":
                    self.model = (model := str(msg.get("model") or self.model)) or self.model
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
                    item = {
                        "type": "tool_result",
                        "tool_use_id": msg["toolCallId"],
                        "is_error": bool(msg.get("isError")),
                        "content": content_text(msg.get("content")),
                    }
                    return {"type": "user", "message": {"content": [item]}}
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
