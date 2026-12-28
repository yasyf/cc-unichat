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
SAFE_ID, SHA40 = re.compile(r"[^A-Za-z0-9._-]+"), re.compile(r"[0-9a-f]{40}")
BRIDGE_ENTRY, TOOL_DAEMONS = "packages/pi-cc/extensions/capt-hook.ts", "packages/pi-cc/config/tool-daemons.json"
REMOTE_ENV_DROP = frozenset({"AWS_PROFILE", "AWS_REGION"})
PRELUDE = (
    "f=$(mktemp); trap 'rm -f \"$f\"' EXIT; "
    'dd bs=1 count="$1" of="$f" 2>/dev/null; shift; "$@" --append-system-prompt "$f" -p'
)
REMOTE_PREP = (
    "import json, os, shlex, sys, tempfile\n"
    "from pathlib import Path\n"
    "d = json.load(sys.stdin)\n"
    "def fail(m): sys.exit(print(m, file=sys.stderr) or 1)\n"
    "def lex(s): return not (s.lower().startswith(('builtin:', 'npm:', 'git:', 'github:')) or '://' in s)\n"
    "def hrel(p):\n"
    "    h = Path.home()\n"
    "    return f'~/{p.relative_to(h)}' if p.is_relative_to(h) else str(p)\n"
    "def put(p, data):\n"
    "    p.parent.mkdir(mode=0o700, parents=True, exist_ok=True)\n"
    "    fd, tmp = tempfile.mkstemp(prefix=f'.{p.name}.', dir=p.parent)\n"
    "    try:\n"
    "        os.fchmod(fd, 0o600)\n"
    "        with os.fdopen(fd, 'w') as out: out.write(data)\n"
    "        os.replace(tmp, p)\n"
    "    except BaseException:\n"
    "        try: os.unlink(tmp)\n"
    "        except OSError: pass\n"
    "        raise\n"
    "b = Path(d['bridge']).expanduser()\n"
    "if not (b / d['entry']).is_file(): fail(f\"invalid [pi].bridge {hrel(b)} (missing {d['entry']})\")\n"
    "try: got = h.read_text().strip() if (h := b / '.git' / 'HEAD').is_file() else None\n"
    "except OSError: fail('[pi].bridge HEAD is unreadable')\n"
    "if got is None: fail('[pi].bridge is not a git checkout')\n"
    "if got != d['bridge_rev']: fail('[pi].bridge HEAD does not match [pi].bridge_rev')\n"
    "rest = [str(Path(e).expanduser()) if lex(e) else e for e in d['extensions']]\n"
    "if miss := [hrel(p) for e in rest if lex(e) and not (p := Path(e)).exists()]:\n"
    "    fail('missing pi extension ' + ', '.join(miss))\n"
    "home = Path(d['home']).expanduser()\n"
    "ad, sd = home / 'agents' / d['role'], home / 'sessions'\n"
    "sd.mkdir(mode=0o700, parents=True, exist_ok=True)\n"
    "df = b / d['daemons']\n"
    "files = dict(d['files']) | {'tool-daemons.json': df.read_text() if df.is_file() else None}\n"
    "for name, want in files.items():\n"
    "    (ad / name).unlink(missing_ok=True) if want is None else put(ad / name, want)\n"
    "ef = ''\n"
    "if d['secrets']:\n"
    "    for k in d['secrets']:\n"
    "        if not (k.isidentifier() and k.isascii()): fail(f'invalid secret {k!r}')\n"
    "    ef = d['env_file']\n"
    "    put(Path(ef), ''.join(f'export {k}={shlex.quote(v)}\\n' for k, v in d['secrets'].items()))\n"
    "exts = list(dict.fromkeys([str(b), *rest]))\n"
    "print(json.dumps({'agent_dir': str(ad), 'sess_dir': str(sd), 'extensions': exts, 'env_file': ef}))\n"
)


def is_pi_model(model: str | None) -> bool:
    return isinstance(model, str) and model.startswith("pi:") and len(model) > 3


def is_pi(role: str, profile: Mapping[str, Any], lane_model: str | None = None) -> bool:
    owner = role == "owner" and is_pi_model(lane_model)
    return owner or profile.get("driver") == DRIVER or is_pi_model(profile.get("model"))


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
    return ("amazon-bedrock", f"us.anthropic.{spec}") if spec.startswith("claude-") else (None, spec)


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


def local_ext(spec: str) -> bool:
    return not (spec.lower().startswith(("builtin:", "npm:", "git:", "github:")) or "://" in spec)


def home_rel(path: Path) -> str:
    h = Path.home()
    return f"~/{path.relative_to(h)}" if path.is_relative_to(h) else str(path)


def resolve_extensions(profile: Mapping[str, Any], *, local: bool = True) -> tuple[str, ...]:
    pi_cfg = PROFILES.get("pi") or {}
    if not (raw := str(pi_cfg.get("bridge") or "").strip()):
        raise FileNotFoundError("missing [pi].bridge setting")
    if not (bridge := Path(raw).expanduser()).is_absolute():
        raise FileNotFoundError("[pi].bridge must be an absolute path")
    if local and not (bridge / BRIDGE_ENTRY).is_file():
        raise FileNotFoundError(f"invalid [pi].bridge {home_rel(bridge)} (missing {BRIDGE_ENTRY})")
    if not SHA40.fullmatch(rev := str(pi_cfg.get("bridge_rev") or "").strip()):
        raise FileNotFoundError("[pi].bridge_rev is required and must be a 40-character commit sha")
    cfg = (pi_cfg.get("extensions") or ()) if (r := profile.get("pi_extensions")) is None else r
    if not local:
        return tuple(dict.fromkeys((raw, *(s for e in cfg if (s := str(e).strip())))))
    try:
        got = head.read_text().strip() if (head := bridge / ".git" / "HEAD").is_file() else None
    except OSError:
        raise FileNotFoundError("[pi].bridge HEAD is unreadable") from None
    if got is None:
        raise FileNotFoundError("[pi].bridge is not a git checkout")
    if got != rev:
        raise FileNotFoundError("[pi].bridge HEAD does not match [pi].bridge_rev")
    items = [s for e in (*cfg, os.environ.get("PI_CC_EXTENSION", "")) if (s := str(e).strip())]
    return tuple(dict.fromkeys((str(bridge), *(str(Path(s).expanduser()) if local_ext(s) else s for s in items))))


def config_fingerprint(*parts: Any) -> str:
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False).encode()).hexdigest()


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


def ccu_daemon_registered(bridge: str | Path) -> bool:
    cfg = parse_json(f.read_bytes()) if (f := Path(bridge) / TOOL_DAEMONS).is_file() else {}
    entry = daemons.get("ccu") if isinstance(daemons := cfg.get("daemons"), Mapping) else {}
    if isinstance(entry, Mapping):
        if entry.get("enabled") is False:
            return False
        if isinstance(entry.get("socket"), str) and entry["socket"]:
            return True
    tdir = Path(e) if (e := os.environ.get("AGENT_CORE_TOOLS_DIR")) else Path.home() / ".local/state/agent-core/tools"
    if (tdir / "ccu.sock").exists():
        return True
    if (p := tdir / "ccu.json").is_file() and (row := parse_json(p.read_bytes())).get("v") == PROTOCOL_VERSION:
        if row.get("name") == "ccu" and isinstance(sock := row.get("socket"), str) and sock:
            return True
    return any(
        (s.partition("=")[0].strip() if "=" in s and not s.startswith("=") else Path(s).name.removesuffix(".sock"))
        == "ccu"
        for part in os.environ.get("AGENT_CORE_TOOL_SOCKETS", "").split(",")
        if (s := part.strip())
    )


def mcp_flags(profile: Mapping[str, Any], bridge: str | Path, *, local: bool = True) -> tuple[bool, bool]:
    want = bool(profile.get("pi_mcp", (PROFILES.get("pi") or {}).get("mcp", True)))
    ccu = want and (not local or not ccu_daemon_registered(bridge))
    return want and (ccu or bool(profile.get("mcp"))), ccu


def home_files(
    profile: Mapping[str, Any],
    bridge: str | Path,
    verbs: Sequence[str],
    *,
    local: bool = True,
    python: str = sys.executable,
) -> dict[str, str | None]:
    exp, servers = (PROFILES.get("pi") or {}).get("exposure", "direct"), {}
    if mcp_flags(profile, bridge, local=local)[1]:
        cmd, args = (python, ["-P", "-m", "cc_unichat", "mcp", *verbs]) if local else ("ccu", ["mcp", *verbs])
        servers["ccu"] = {
            "command": cmd,
            "args": args,
            "exposure": profile.get("pi_exposure", exp),
            "description": "cc-unichat live state, posts, tasks, spend, and logs",
        }
    for name, spec in (profile.get("mcp") or {}).items():
        servers[name] = {k: v for k, v in spec.items() if k != "type"} | {"exposure": spec.get("exposure", exp)}
    cfg = json.dumps({"cacheWarming": "off", "quietStartup": True}, indent=2) + "\n"
    mcp = json.dumps({"mcpServers": servers}, indent=2) + "\n" if servers else None
    return {"settings.json": cfg, "mcp.json": mcp}


def remote_env() -> dict[str, str]:
    return {k: str(v) for k, v in ((PROFILES.get("pi") or {}).get("env") or {}).items() if k not in REMOTE_ENV_DROP}


def remote_prepare(
    role: str,
    profile: Mapping[str, Any],
    verbs: Sequence[str],
    *,
    secrets: Mapping[str, str] | None = None,
    env_file: str = "",
    home: str = "~/.local/state/cc-unichat/pi",
) -> dict[str, Any]:
    exts, rev = resolve_extensions(profile, local=False), str((PROFILES.get("pi") or {}).get("bridge_rev") or "")
    files = home_files(profile, exts[0], verbs, local=False)
    base = {"home": home, "role": role, "bridge": exts[0], "bridge_rev": rev.strip(), "extensions": list(exts[1:])}
    meta = {"entry": BRIDGE_ENTRY, "daemons": TOOL_DAEMONS, "files": files}
    return base | meta | {"secrets": dict(secrets or ()), "env_file": env_file}


def prepare_home(
    home: Path, role: str, profile: Mapping[str, Any], verbs: Sequence[str], *, python: str = sys.executable
) -> tuple[Path, Path]:
    agent_dir, sess_dir = home / "agents" / role, home / "sessions"
    bridge, *rest = resolve_extensions(profile)
    if missing := [home_rel(p) for e in rest if local_ext(e) and not (p := Path(e)).exists()]:
        raise FileNotFoundError(f"missing pi extension {', '.join(missing)}")
    sess_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    daemons = f.read_text() if (f := Path(bridge) / TOOL_DAEMONS).is_file() else None
    files = home_files(profile, bridge, verbs, python=python) | {"tool-daemons.json": daemons}
    for name, want in files.items():
        (agent_dir / name).unlink(missing_ok=True) if want is None else write_atomic(agent_dir / name, want)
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
    local: bool = True,
) -> list[str]:
    base_flags = tuple((PROFILES.get("pi") or {}).get("args", DEFAULT_FLAGS))
    mcp_flag = ("-e", "builtin:mcp") if mcp else ("--no-mcp",)
    cmd = [resolve_binary(local=local), "--mode", mode, *base_flags, *(["--provider", provider] if provider else [])]
    cmd += ["--model", model, "--thinking", effort, "--no-extensions", *mcp_flag]
    cmd += [a for ext in extensions for a in ("-e", ext)]
    pairs = (("--append-system-prompt", sys_file), ("--session-dir", session_dir), ("--session-id", session_id))
    return [*cmd, *(a for flag, val in (*pairs, ("--session", resume)) if val for a in (flag, str(val))), *extra]


def argv(
    provider: str | None,
    model: str,
    effort: str,
    rules: str,
    *,
    resume: str | None = None,
    mcp: bool = True,
    extensions: Sequence[str] = (),
    extra: Sequence[str] = (),
    local: bool = True,
) -> tuple[list[str], bytes]:
    cmd = pi_argv(
        provider, model, effort, mode="json", resume=resume, mcp=mcp, extensions=extensions, extra=extra, local=local
    )
    return (["sh", "-c", PRELUDE, "_", str(len(lead := rules.encode())), *cmd], lead) if rules else ([*cmd, "-p"], b"")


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


def span_lines(
    stream: Path, *, limit: int | None = None, head: dict[str, Any] | None = None, rest: bytes | None = None
) -> tuple[dict[str, Any], list[dict[str, Any]], int]:
    if head is None:
        if not stream.is_file():
            return {}, [], 0
        raw = stream.read_bytes()
        first, sep, rest = raw.partition(b"\n")
        head = parse_json(first.removesuffix(b"\r")) if sep and first else {}
    else:
        raw = b""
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
    frame: dict[str, Any] = {"v": PROTOCOL_VERSION, "type": "message.deliver", "id": f"ccu-{uuid.uuid4().hex[:12]}"}
    frame |= {"source": "ccu", "session_id": session_id, "subject_id": subject_id, "seq": seq}
    frame |= {"event_type": event_type, "deliver_as": deliver_as, "content": content}
    if meta:
        frame["meta"] = {str(k): str(v) for k, v in meta.items()}
    return await deliver_call(sock, frame, timeout=timeout)


def fifo_write(fifo: Path | str, payload: Mapping[str, Any]) -> bool:
    try:
        fd = os.open(str(fifo), os.O_WRONLY | os.O_NONBLOCK)
        try:
            os.write(fd, json.dumps(payload, ensure_ascii=False).encode("utf-8") + b"\n")
            return True
        finally:
            os.close(fd)
    except OSError:
        return False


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
            evs = iter_ndjson(out_file.read_bytes())
            if ex := next((e for e in evs if e.get("type") == "ccu.exit"), None):
                raise RuntimeError(_err_tail(out_file, f"resident pi exited ({ex.get('code')})"))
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
    reg, meta = reg or {}, meta or {}
    started, pi_pid, pgid = reg.get("pid_started_ms"), reg.get("pid"), meta.get("pgid")
    pi_pid, pgid = (pi_pid if pid_alive(pi_pid, started) else None), (pgid if pid_alive(pgid) else None)
    with suppress(ProcessLookupError, PermissionError):
        if pi_pid:
            os.kill(pi_pid, signal.SIGTERM)
        elif pgid:
            os.killpg(pgid, signal.SIGTERM)
    deadline, step = asyncio.get_running_loop().time() + timeout, 0.02
    while asyncio.get_running_loop().time() < deadline and (pid_alive(pi_pid, started) or pid_alive(pgid)):
        await effects.wait(step)
        step = min(step * 1.5, 0.1)
    for target, fn, st in ((pi_pid, os.kill, started), (pgid, os.killpg, None)):
        if pid_alive(target, st):
            with suppress(ProcessLookupError, PermissionError):
                fn(target, signal.SIGKILL)
    if sid := reg.get("id") or meta.get("session"):
        remove_stale_registry(sid)


async def terminate_residents(home: Path) -> None:
    for path in (home / "pi").glob("*.json"):
        await terminate_resident(read_registry((meta := parse_json(path.read_bytes())).get("session")), meta)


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


def content_text(raw: Any) -> str:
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
                if event.get("command") == "prompt" and not event.get("success"):
                    self.error = str(event.get("error") or "prompt failed")
                    return self._result(True, self.error)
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
            case "auto_retry_end":
                if not event.get("success") and (err := event.get("finalError")):
                    self.error = str(err)
                return {}
            case "agent_settled":
                failed = bool(event.get("aborted")) or self.error is not None
                return self._result(failed, (self.error or "aborted") if failed else self.text)
            case _:
                return event
