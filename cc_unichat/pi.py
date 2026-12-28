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
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from functools import partial
from pathlib import Path, PurePosixPath
from typing import Any

from .hosts import PROFILES, parse_json

DRIVER, PRIVATE = "pi", partial(os.open, mode=0o600)
TOOLS = {"read": "Read", "edit": "Edit", "write": "Write", "bash": "Bash", "grep": "Grep", "find": "Glob", "ls": "LS"}
QUIET = frozenset(
    "agent_start agent_end turn_start turn_end message_start message_update "
    "tool_execution_start tool_execution_update tool_execution_end queue_update "
    "thinking_level_changed session_info_changed compaction_start auto_retry_start".split()
)
HARNESS_PIN = re.compile(r"^git:([^/:\s]+/[^/@\s#]+(?:/[^/@\s#]+)+)@([0-9a-fA-F]{40})$")
NPM_PIN = re.compile(r"^npm:(?:@[^/@\s]+/)?[^/@\s]+@\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$")
GIT_SRC = re.compile(
    r"^(?:(?:git:)?(?i:https?|ssh|git)://(?:[^/@\s]+@)?([^/:\s@]+)(?::\d+)?/|git:(?:git@([^/:\s@]+):|([^/:\s@]+)/))"
    r"([^/@\s#]+(?:/[^/@\s#]+)+)(?:[@#](\S+))?$"
)
PKG_KEYS = frozenset({"source", "autoload", "extensions", "skills", "prompts", "themes"})
REMOTE_HOME = "~/.local/state/cc-unichat/pi"
PRELUDE = (
    "f=$(mktemp); trap 'rm -f \"$f\"' EXIT; "
    'dd bs=1 count="$1" of="$f" 2>/dev/null; shift; "$@" --append-system-prompt "$f" -p'
)
SETTINGS_PY = (
    "import json, re, sys\n"
    "base, pin, extras, pat, src, dst = sys.argv[1:7]\n"
    "doc = json.load(open(src))\n"
    "if not isinstance(doc, dict) or not isinstance(pkgs := doc.get('packages', []), list):\n"
    "    sys.exit('invalid pi profile settings.json')\n"
    "merged = {}\n"
    "for e in (*pkgs, *json.loads(extras)):\n"
    "    s = (e if isinstance(e, str) else e['source']).strip()\n"
    "    if not s: sys.exit('invalid pi package entry')\n"
    "    if s.startswith('npm:'): k = s[:i] if (i := s.rfind('@')) > 4 else s\n"
    "    elif m := re.fullmatch(pat, s): k = f\"git:{(m[1] or m[2] or m[3]).lower()}/{m[4].removesuffix('.git')}\"\n"
    "    else: k = s\n"
    "    merged[k] = (pin if isinstance(e, str) else e | {'source': pin}) if base and s == base else e\n"
    "open(dst, 'w').write(json.dumps(doc | {'packages': list(merged.values())}, indent=2) + '\\n')\n"
)
LIVE: set[Proc] = set()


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
    spec = raw.removeprefix("pi:")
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
    return ((spec.startswith("~/") and len(spec) > 2) or Path(spec).is_absolute()) and "://" not in spec


def home_rel(path: Path) -> str:
    h = Path.home()
    return f"~/{path.relative_to(h)}" if path.is_relative_to(h) else str(path)


def pkg_spec(entry: object) -> tuple[str, str]:
    src = entry if isinstance(entry, str) else entry.get("source") if isinstance(entry, Mapping) else None
    if not isinstance(src, str) or not (s := src.strip()):
        raise ValueError("pi package source must be a non-empty string")
    if s.startswith("npm:"):
        return s, s[:i] if (i := s.rfind("@")) > 4 else s
    if m := GIT_SRC.fullmatch(s):
        return s, f"git:{(m[1] or m[2] or m[3]).lower()}/{m[4].removesuffix('.git')}"
    return s, s


def resolve_packages(profile: Mapping[str, Any]) -> tuple[str | dict[str, Any], ...]:
    if (raw := profile.get("pi_packages")) is None:
        return ()
    if isinstance(raw, str | bytes) or not isinstance(raw, Sequence):
        raise ValueError("pi packages must be a list")
    out: dict[str, str | dict[str, Any]] = {}
    for entry in raw:
        spec, key = pkg_spec(entry)
        if not (NPM_PIN.fullmatch(spec) or ((m := GIT_SRC.fullmatch(spec)) and m[5]) or local_source(spec)):
            raise ValueError(f"invalid or unpinned pi package source: {spec}")
        if isinstance(entry, Mapping):
            if set(entry) - PKG_KEYS or not all(
                isinstance(v, bool) if k == "autoload" else isinstance(v, list) and all(isinstance(x, str) for x in v)
                for k, v in entry.items()
                if k != "source"
            ):
                raise ValueError("invalid pi package entry")
            entry = {k: (list(v) if isinstance(v, list) else v) for k, v in entry.items()} | {"source": spec}
        out[key] = spec if isinstance(entry, str) else entry
    return tuple(out.values())


def resolve_settings(raw: bytes | str, harness: str, extras: Sequence[str | dict[str, Any]] = ()) -> str:
    doc = json.loads(raw)
    if not isinstance(doc, dict) or not isinstance(pkgs := doc.get("packages", []), list):
        raise ValueError("invalid pi profile settings.json")
    base, pin = (f"git:{m[1]}", f"git:{m[1]}@{m[2].lower()}") if (m := HARNESS_PIN.fullmatch(harness)) else ("", "")
    merged: dict[str, Any] = {}
    for e in (*pkgs, *extras):
        spec, key = pkg_spec(e)
        merged[key] = (pin if isinstance(e, str) else dict(e) | {"source": pin}) if base and spec == base else e
    return json.dumps(doc | {"packages": list(merged.values())}, indent=2) + "\n"


def resolve_profile(role: str, profile: Mapping[str, Any]) -> tuple[str, str]:
    cfg = PROFILES.get("pi") or {}
    raw_h = cfg.get("harness", "") if (h := profile.get("pi_harness")) is None else h
    default_p = "profiles/orchestrator" if role == "owner" else cfg.get("profile", "profiles/remote")
    raw_p = default_p if (p := profile.get("pi_profile")) is None else p
    if not isinstance(raw_h, str) or not (harness := raw_h.strip()):
        raise ValueError("pi harness must be a non-empty string")
    if not (HARNESS_PIN.fullmatch(harness) or local_source(harness)):
        raise ValueError(f"invalid or unpinned pi harness: {harness}")
    if not isinstance(raw_p, str) or not (rel := raw_p.strip()) or "\\" in rel:
        raise ValueError(f"invalid pi profile: {raw_p!r}")
    if (pure := PurePosixPath(rel)).is_absolute() or ".." in pure.parts or not pure.parts:
        raise ValueError(f"invalid pi profile: {raw_p!r}")
    return harness, rel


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


def mcp_doc(
    profile: Mapping[str, Any], verbs: Sequence[str] = (), *, local: bool = True, python: str = sys.executable
) -> str | None:
    exp, servers = (PROFILES.get("pi") or {}).get("exposure", "direct"), {}
    if mcp_flags(profile, local=local)[1]:
        servers["ccu"] = {
            "command": python,
            "args": ["-P", "-m", "cc_unichat", "mcp", *verbs],
            "exposure": profile.get("pi_exposure", exp),
            "description": "cc-unichat live state, posts, tasks, spend, and logs",
        }
    for name, spec in (profile.get("mcp") or {}).items():
        servers[name] = {k: v for k, v in spec.items() if k != "type"} | {"exposure": spec.get("exposure", exp)}
    return json.dumps({"mcpServers": servers}, indent=2) + "\n" if servers else None


def sh_path(path: str) -> str:
    return f'"$HOME/"{shlex.quote(path[2:])}' if path.startswith("~/") else shlex.quote(path)


def remote_setup(
    role: str,
    profile: Mapping[str, Any],
    *,
    secrets: Mapping[str, str] | None = None,
    env_file: str = "",
    home: str = REMOTE_HOME,
) -> tuple[str, str]:
    harness, rel = resolve_profile(role, profile)
    extras = resolve_packages(profile)
    sec = dict(secrets or ())
    if bad := [k for k in sec if not (k.isidentifier() and k.isascii())]:
        raise ValueError(f"invalid secret {bad[0]!r}")
    env_body = "".join(f"export {k}={shlex.quote(v)}\n" for k, v in sec.items())
    ad = f"{sh_path(home)}/agents/{shlex.quote(role)}"
    lines = [
        "set -e; umask 077",
        f'ad={ad}; mkdir -p "$ad" {sh_path(home)}/sessions; rm -f "$ad/settings.json" "$ad/mcp.json"',
    ]
    if match := HARNESS_PIN.fullmatch(harness):
        hp, ref = shlex.quote(match[1]), shlex.quote(match[2].lower())
        lines += [
            f'src="$ad/git/"{hp}/{shlex.quote(rel)}/settings.json',
            f'[ "$(cat "$ad/git/"{hp}/.git/HEAD 2>/dev/null)" = {ref} ] && [ -f "$src" ]'
            f' || pi --agent-dir "$ad" install {shlex.quote(harness)}',
        ]
    else:
        lines.append(f"src={sh_path(harness)}/{shlex.quote(rel)}/settings.json")
    base, pin = (f"git:{match[1]}", f"git:{match[1]}@{match[2].lower()}") if match else ("", "")
    cmd = shlex.join(["python3", "-c", SETTINGS_PY, base, pin, json.dumps(list(extras)), GIT_SRC.pattern])
    lines.append(f'rm -f "$ad/settings.json" && {cmd} "$src" "$ad/settings.json"')
    if mcp := mcp_doc(profile, local=False):
        lines.append(f'printf %s {shlex.quote(mcp)} > "$ad/mcp.json"')
    if env_file and env_body:
        ef = shlex.quote(env_file)
        lines.append(f'mkdir -p "$(dirname {ef})" && rm -f {ef} && cat > {ef}')
    return "\n".join(lines), env_body


def prepare_home(
    home: Path, role: str, profile: Mapping[str, Any], verbs: Sequence[str], *, python: str = sys.executable
) -> tuple[Path, Path]:
    harness, rel = resolve_profile(role, profile)
    extras = resolve_packages(profile)
    for e in extras:
        if local_source(s := e if isinstance(e, str) else e["source"]) and not (p := Path(s).expanduser()).exists():
            raise FileNotFoundError(f"missing pi package {home_rel(p)}")
    agent_dir, sess_dir = home / "agents" / role, home / "sessions"
    agent_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    sess_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    if match := HARNESS_PIN.fullmatch(harness):
        root = agent_dir / "git" / match[1]
        src, head = root / rel / "settings.json", root / ".git" / "HEAD"
        if not (src.is_file() and head.is_file() and head.read_text().strip() == match[2].lower()):
            (agent_dir / "settings.json").unlink(missing_ok=True)
            cmd = [resolve_binary(local=True), "--agent-dir", str(agent_dir), "install", harness]
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
            if res.returncode:
                err = (res.stderr or res.stdout).strip() or f"exit {res.returncode}"
                raise RuntimeError(f"pi install {harness} failed: {err}")
    else:
        src = Path(harness).expanduser() / rel / "settings.json"
    if not src.is_file():
        raise FileNotFoundError(f"missing pi profile {rel if match else home_rel(src)}")
    write_atomic(agent_dir / "settings.json", resolve_settings(src.read_bytes(), harness, extras))
    mcp = mcp_doc(profile, verbs, python=python)
    (agent_dir / "mcp.json").unlink(missing_ok=True) if mcp is None else write_atomic(agent_dir / "mcp.json", mcp)
    return agent_dir, sess_dir


def session_arg(sess_dir: Path, session_id: str) -> str:
    matches = sorted(sess_dir.glob(f"*_{session_id}.jsonl"))
    return str(matches[-1]) if matches else session_id


def pi_argv(
    provider: str | None,
    model: str,
    effort: str,
    *,
    mode: str = "rpc",
    agent_dir: Path | str | None = None,
    session_dir: Path | str | None = None,
    session_id: str | None = None,
    resume: str | None = None,
    sys_file: Path | None = None,
    mcp: bool = True,
    extra: Sequence[str] = (),
    local: bool = True,
) -> list[str]:
    base_flags = PROFILES["pi"]["args"]
    cmd = [resolve_binary(local=local), "--mode", mode, *base_flags, *(["--provider", provider] if provider else [])]
    cmd += ["--model", model, "--thinking", effort, *(("--no-mcp",) if not mcp else ())]
    pairs = (
        ("--agent-dir", agent_dir),
        ("--session-dir", session_dir),
        ("--append-system-prompt", sys_file),
        ("--session-id", session_id),
        ("--session", resume),
    )
    return [*cmd, *(a for flag, val in pairs if val for a in (flag, str(val))), *extra]


def argv(provider: str | None, model: str, effort: str, rules: str, **kw: Any) -> tuple[list[str], bytes]:
    cmd = pi_argv(provider, model, effort, mode="json", **kw)
    return (["sh", "-c", PRELUDE, "_", str(len(lead := rules.encode())), *cmd], lead) if rules else ([*cmd, "-p"], b"")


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


class Proc:
    def __init__(
        self,
        proc: asyncio.subprocess.Process,
        err_path: Path,
        *,
        home: Path | None = None,
        resident: bool = False,
        config: str = "",
        lane: str | None = None,
        session: str | None = None,
        run_file: Path | None = None,
        cleanup: Sequence[Path] = (),
        on_done: Callable[[Proc], Awaitable[None]] | None = None,
    ) -> None:
        self.proc, self.err_path, self.home, self.resident = proc, err_path, home, resident
        self.config, self.lane, self.session, self.run_file = config, lane, session, run_file
        self.cleanup, self._on_done = tuple(cleanup), on_done
        self.run_id: str | None = None
        self.stream: Path | None = None
        self.read, self.settled_code, self.sent_seqs = 0, None, set[int]()
        self.changed, self.idle = asyncio.Event(), asyncio.Event()
        self.idle.set()
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._closing: asyncio.Task[None] | None = None
        LIVE.add(self)
        self._reader = asyncio.create_task(self._read_loop(), name=f"pi.rpc.{proc.pid}")

    @classmethod
    async def spawn(cls, cmd: Sequence[str], err_path: Path, env: Mapping[str, str], cwd: Path, **kw: Any) -> Proc:
        err_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        pipe = asyncio.subprocess.PIPE
        with open(err_path, "ab", opener=PRIVATE) as err:
            sub = await asyncio.create_subprocess_exec(
                *cmd, stdin=pipe, stdout=pipe, stderr=err, env=env, cwd=cwd, start_new_session=True
            )
        return cls(sub, err_path, **kw)

    @property
    def pid(self) -> int:
        return self.proc.pid

    @property
    def alive(self) -> bool:
        return self.proc.returncode is None and not self._reader.done()

    def error_tail(self, fallback: str = "pi exited") -> str:
        tail = self.err_path.read_text(errors="replace").strip().splitlines() if self.err_path.is_file() else []
        return tail[-1] if tail else fallback

    @staticmethod
    def _append(stream: Path, data: bytes) -> None:
        with open(stream, "ab", opener=PRIVATE) as out:
            out.write(data)

    def attach(self, run_id: str, stream: Path, *, read: int = 0) -> None:
        self.run_id, self.stream, self.read, self.settled_code = run_id, stream, read, None
        self.sent_seqs.clear()
        self.idle.clear()
        self.changed.set()

    def detach(self) -> None:
        self.run_id, self.stream = None, None
        self.sent_seqs.clear()
        self.idle.set()
        self.changed.set()

    def _close_stdin(self) -> None:
        if self.proc.stdin is not None and not self.proc.stdin.is_closing():
            with suppress(OSError):
                self.proc.stdin.close()

    async def _kill_group(self, grace: float = 2.0) -> None:
        for sig, wait_s in ((signal.SIGTERM, grace), (signal.SIGKILL, 2.0)):
            if self.proc.returncode is None:
                with suppress(ProcessLookupError, PermissionError):
                    os.killpg(self.pid, sig)
                with suppress(TimeoutError):
                    await asyncio.wait_for(self.proc.wait(), wait_s)

    def _request_exit(self) -> None:
        self._close_stdin()
        if self._closing is None or self._closing.done():
            self._closing = asyncio.create_task(self._drain_exit(5.0), name=f"pi.exit.{self.pid}")

    async def _drain_exit(self, grace: float) -> None:
        if self.proc.returncode is None:
            with suppress(TimeoutError):
                await asyncio.wait_for(self.proc.wait(), grace)
        await self._kill_group()

    async def rpc(self, command: str, *, timeout: float = 15.0, **fields: Any) -> dict[str, Any]:
        if not self.alive or self.proc.stdin is None or self.proc.stdin.is_closing():
            return {"type": "response", "command": command, "success": False, "error": self.error_tail()}
        req_id = f"ccu-{uuid.uuid4().hex[:12]}"
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[req_id] = fut
        payload = json.dumps({"id": req_id, "type": command, **fields}, ensure_ascii=False).encode("utf-8") + b"\n"
        try:
            self.proc.stdin.write(payload)
            await self.proc.stdin.drain()
            return await asyncio.wait_for(fut, timeout)
        except TimeoutError:
            return {"type": "response", "command": command, "success": False, "error": f"{command} timed out"}
        except OSError as err:
            with suppress(TimeoutError):
                await asyncio.wait_for(self.proc.wait(), 1.0)
            return {"type": "response", "command": command, "success": False, "error": self.error_tail(repr(err))}
        finally:
            self._pending.pop(req_id, None)

    async def state(self, *, timeout: float = 5.0) -> Mapping[str, Any] | None:
        r = await self.rpc("get_state", timeout=timeout)
        return d if r.get("success") and isinstance(d := r.get("data"), Mapping) else None

    def _on_line(self, raw: bytes) -> None:
        ev = parse_json(raw)
        kind = ev.get("type")
        if kind == "response" and isinstance(rid := ev.get("id"), str):
            if (fut := self._pending.pop(rid, None)) is not None and not fut.done():
                fut.set_result(ev)
        handled = (
            kind == "response"
            and ev.get("command") == "prompt"
            and bool(ev.get("success"))
            and (ev.get("data") or {}).get("disposition") == "handled"
        )
        if self.stream is not None and kind != "response":
            self._append(self.stream, raw + b"\n")
            self.changed.set()
        if kind == "agent_settled" or handled:
            if handled and self.stream is not None:
                self._append(self.stream, b'{"type":"agent_settled","aborted":false}\n')
            code = 1 if (kind == "agent_settled" and ev.get("aborted")) else 0
            self.settled_code = code
            if self.resident:
                if self.stream is not None:
                    self._append(self.stream, json.dumps({"type": "ccu.exit", "code": code}).encode() + b"\n")
                self.detach()
            else:
                self._request_exit()

    async def _read_loop(self) -> None:
        assert self.proc.stdout is not None
        try:
            buf = bytearray()
            while chunk := await self.proc.stdout.read(65536):
                buf.extend(chunk)
                while (nl := buf.find(b"\n")) != -1:
                    if raw := bytes(buf[:nl]).removesuffix(b"\r"):
                        self._on_line(raw)
                    del buf[: nl + 1]
            if raw := bytes(buf).removesuffix(b"\r"):
                self._on_line(raw)
        finally:
            if self.proc.returncode is None:
                with suppress(TimeoutError):
                    await asyncio.wait_for(self.proc.wait(), 5.0)
                await self._kill_group()
            rc, err = self.proc.returncode, self.error_tail(f"pi exited ({self.proc.returncode})")
            for fut in list(self._pending.values()):
                if not fut.done():
                    fut.set_result({"type": "response", "command": "", "success": False, "error": err})
            self._pending.clear()
            try:
                if self._on_done is not None:
                    await self._on_done(self)
            finally:
                if self.stream is not None:
                    payload = (
                        {"type": "ccu.exit", "code": rc if rc else self.settled_code}
                        if self.settled_code is not None
                        else {"type": "ccu.exit", "code": rc, "why": f"lost: {err}"}
                    )
                    self._append(self.stream, json.dumps(payload).encode() + b"\n")
                for p in self.cleanup:
                    with suppress(OSError):
                        p.unlink()
                self.detach()
                LIVE.discard(self)

    async def close(self, *, grace: float = 2.0) -> None:
        self._close_stdin()
        await self._kill_group(grace)
        if self._closing is not None and not self._closing.done():
            self._closing.cancel()
        if not self._reader.done() and self._reader is not asyncio.current_task():
            try:
                await asyncio.wait_for(asyncio.shield(self._reader), 2.0)
            except TimeoutError:
                with suppress(ProcessLookupError, PermissionError):
                    os.killpg(self.pid, signal.SIGKILL)
                self._reader.cancel()
                with suppress(asyncio.CancelledError):
                    await self._reader
        LIVE.discard(self)


def normalize_usage(u: Mapping[str, Any]) -> dict[str, Any]:
    cost = u.get("cost")
    usd = float(cost.get("total") or 0.0) if isinstance(cost, Mapping) else 0.0
    return {
        "input_tokens": int(u.get("input") or 0),
        "output_tokens": int(u.get("output") or 0),
        "cache_read_input_tokens": int(u.get("cacheRead") or 0),
        "cache_creation_input_tokens": int(u.get("cacheWrite") or 0),
        "cost_usd": usd,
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


def content_text(raw: object) -> str:
    if isinstance(raw, list):
        return "\n".join(str(b.get("text", "")) for b in raw if isinstance(b, Mapping) and b.get("type") == "text")
    return raw if isinstance(raw, str) else ""


class Translator:
    def __init__(self, model: str = "") -> None:
        self.model, self.session, self.text, self.error, self.seq = model, None, "", None, 0
        self.usage: dict[str, list[Any]] = defaultdict(lambda: [0, 0, 0, 0, 0.0])

    def _add_usage(self, model: str, u: Mapping[str, Any]) -> dict[str, Any]:
        n = normalize_usage(u)
        vals = (n["input_tokens"], n["output_tokens"], n["cache_read_input_tokens"], n["cache_creation_input_tokens"])
        if model and (any(vals) or n["cost_usd"]):
            row = self.usage[model]
            for i, v in enumerate((*vals, n["cost_usd"])):
                row[i] += v
        return n

    def _model_usage(self) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for m, (i, o, r, w, c) in self.usage.items():
            row = {"inputTokens": i, "outputTokens": o, "cacheReadInputTokens": r}
            out[m] = row | {"cacheCreationInputTokens": w, "costUSD": c}
        return out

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
                    if isinstance(u, Mapping) and (
                        any(u.get(k) for k in ("input", "output", "cacheRead", "cacheWrite"))
                        or (isinstance(c := u.get("cost"), Mapping) and bool(c.get("total")))
                    ):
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
