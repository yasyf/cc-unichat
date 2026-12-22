from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import hashlib
import json
import os
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import AsyncIterator, Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from importlib.metadata import version
from pathlib import Path
from typing import Any, TypeVar

import click
import httpx

from . import cli, mcp

T = TypeVar("T")

PROTOCOL_VERSION = 1
MAX_CONTROL_BYTES, MAX_PROGRESS_BYTES, MAX_CALL_BYTES = 65_536, 1_048_576, 33_554_432
MAX_SUN_PATH, DEFAULT_TIMEOUT_MS = 103, 120_000
TOOLS_DIR_ENV = "AGENT_CORE_TOOLS_DIR"
HARNESSES = frozenset(("pi", "claude-code", "cursor-ide", "cursor-cloud", "cursor-cli", "codex"))
CONTROL_TYPES = frozenset(("hello", "health.ping", "tools.list", "tools.cancel"))
READ_ONLY = frozenset(("show", "log", "spend", "check", "drive_check"))
UNSUPPORTED = {"supported_min_v": PROTOCOL_VERSION, "supported_max_v": PROTOCOL_VERSION}
NAMESPACE = {
    "name": "ccu",
    "aliases": ["cc-unichat"],
    "description": "cc-unichat live state, posts, tasks, spend, and logs",
    "instructions": mcp.INSTRUCTIONS,
}


@dataclass
class ProtocolError(Exception):
    code: str
    message: str
    req_id: str | None = None
    details: Mapping[str, Any] | None = None
    close: bool = False


def is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def non_empty(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def valid_id(msg: Mapping[str, Any]) -> str | None:
    return req_id if isinstance(req_id := msg.get("id"), str) and req_id else None


def elapsed_ms(started: float) -> float:
    return round((time.monotonic() - started) * 1000, 3)


def default_tools_dir() -> Path:
    return Path(env) if (env := os.environ.get(TOOLS_DIR_ENV)) else Path.home() / ".local/state/agent-core/tools"


def resolve_paths(socket_path: str, tools_dir: str) -> tuple[Path, Path | None]:
    if socket_path:
        return Path(socket_path), (Path(tools_dir) / "ccu.json") if tools_dir else None
    root = Path(tools_dir) if tools_dir else default_tools_dir()
    if len(str(natural := root / "ccu.sock").encode("utf-8")) <= MAX_SUN_PATH:
        return natural, None
    digest = hashlib.sha256(f"{root.resolve()}/ccu".encode()).hexdigest()[:16]
    short = root / f"{digest}.sock"
    if len(str(short).encode("utf-8")) > MAX_SUN_PATH:
        short = Path(f"/tmp/agent-core-{os.getuid()}") / f"{digest}.sock"
    return short, root / "ccu.json"


def prepare_socket(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    if not stat.S_ISSOCK(st.st_mode):
        raise OSError(f"refusing to replace non-socket path: {path}")
    with socket.socket(socket.AF_UNIX) as probe:
        probe.settimeout(0.25)
        try:
            probe.connect(str(path))
        except OSError:
            path.unlink(missing_ok=True)
            return
    raise OSError(f"tool daemon already listening on {path}")


def write_pointer(pointer: Path, bound: Path) -> tuple[int, int]:
    pointer.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(pointer.parent, 0o700)
    payload = {
        "v": PROTOCOL_VERSION,
        "name": "ccu",
        "socket": str(bound),
        "pid": os.getpid(),
        "version": version("cc-unichat"),
    }
    fd, tmp = tempfile.mkstemp(prefix=".ccu.", suffix=".tmp", dir=pointer.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, separators=(",", ":"))
        os.replace(tmp, pointer)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    st = os.lstat(pointer)
    return st.st_dev, st.st_ino


def unlink_if_same(path: Path | None, expected: tuple[int, int] | None) -> None:
    if path is None or expected is None:
        return
    with contextlib.suppress(FileNotFoundError):
        st = os.lstat(path)
        if (st.st_dev, st.st_ino) == expected:
            path.unlink(missing_ok=True)


def descriptor(verb: str) -> dict[str, Any]:
    spec = mcp.tool_spec(verb)
    ro = spec["name"] in READ_ONLY
    return {
        "name": spec["name"],
        "description": spec["description"] or "",
        "input_schema": spec["inputSchema"],
        "annotations": {"read_only": ro},
        "execution_mode": "parallel" if ro else "sequential",
    }


def error_frame(
    req_id: str | None, code: str, message: str, *, details: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message or code} | ({"details": dict(details)} if details else {})
    return {"v": PROTOCOL_VERSION, "type": "error", "error": err} | ({"id": req_id} if req_id is not None else {})


def error_result(
    req_id: str, code: str, message: str, started: float, *, retryable: bool | None = None
) -> dict[str, Any]:
    text = message or code
    err = {"code": code, "message": text} | ({"retryable": retryable} if retryable is not None else {})
    return {
        "v": PROTOCOL_VERSION,
        "type": "tools.result",
        "id": req_id,
        "is_error": True,
        "content": [{"type": "text", "text": text}],
        "error": err,
        "elapsed_ms": elapsed_ms(started),
    }


def check_context(ctx: Any, req_id: str) -> None:
    if not isinstance(ctx, dict):
        raise ProtocolError("invalid_request", "context must be an object", req_id)
    if ctx.get("harness") not in HARNESSES:
        raise ProtocolError("invalid_request", "invalid context.harness", req_id)
    if not non_empty(ctx.get("session_id")):
        raise ProtocolError("invalid_request", "context.session_id is required", req_id)
    if not non_empty(ctx.get("cwd")):
        raise ProtocolError("invalid_request", "context.cwd is required", req_id)
    if (pid := ctx.get("client_pid")) is not None and (not is_int(pid) or pid < 1):
        raise ProtocolError("invalid_request", "context.client_pid must be a positive integer", req_id)
    if (dl := ctx.get("deadline_unix_ms")) is not None and (not is_int(dl) or dl < 0):
        raise ProtocolError("invalid_request", "context.deadline_unix_ms must be non-negative", req_id)
    if (stream := ctx.get("stream_progress")) is not None and not isinstance(stream, bool):
        raise ProtocolError("invalid_request", "context.stream_progress must be a boolean", req_id)
    if (env := ctx.get("env")) is not None:
        if not isinstance(env, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in env.items()):
            raise ProtocolError("invalid_request", "context.env must map strings to strings", req_id)


async def async_rpc(request: dict[str, Any], cwd: Path, env: Mapping[str, str], env_override: Mapping[str, str]) -> str:
    if url := env.get("CCU_URL"):
        async with httpx.AsyncClient(timeout=30.0) as client:
            r = await client.post(f"{url.rstrip('/')}/ccu", json=request)
            return (r if r.status_code == 403 else r.raise_for_status()).text.strip()
    xdg = env_override.get("XDG_STATE_HOME")
    home = (Path(xdg) if Path(xdg).is_absolute() else cwd / xdg) / "cc-unichat" if xdg else cli.HOME
    reader, writer = await asyncio.open_unix_connection(str(home / "ccu.sock"), limit=MAX_CALL_BYTES)
    try:
        writer.write(json.dumps(request).encode() + b"\n")
        await writer.drain()
        return (await reader.readline()).decode().strip()
    finally:
        writer.close()


async def async_subprocess(
    argv: Sequence[str], cwd: Path, env: Mapping[str, str], *, check: bool
) -> subprocess.CompletedProcess[str]:
    proc = await asyncio.create_subprocess_exec(
        *argv, cwd=str(cwd), env=dict(env), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    try:
        out_b, err_b = await proc.communicate()
    except BaseException:
        proc.kill()
        await proc.wait()
        raise
    out, err = out_b.decode(errors="replace"), err_b.decode(errors="replace")
    if check and proc.returncode:
        raise subprocess.CalledProcessError(proc.returncode, list(argv), out, err)
    return subprocess.CompletedProcess(list(argv), proc.returncode or 0, out, err)


class FrameReader:
    def __init__(self, reader: asyncio.StreamReader) -> None:
        self.reader, self.buf = reader, bytearray()

    def finish(self, raw: bytes) -> bytes | None:
        if raw.endswith(b"\r"):
            raw = raw[:-1]
        if len(raw) > MAX_CALL_BYTES:
            raise ProtocolError("frame_too_large", "frame exceeds size limit", close=True)
        return raw if raw.strip() else None

    async def next_line(self) -> bytes | None:
        while True:
            if (pos := self.buf.find(b"\n")) >= 0:
                raw = bytes(self.buf[:pos])
                del self.buf[: pos + 1]
                if (frame := self.finish(raw)) is not None:
                    return frame
                continue
            if len(self.buf) > MAX_CALL_BYTES + 2:
                raise ProtocolError("frame_too_large", "frame exceeds size limit", close=True)
            if not (chunk := await self.reader.read(65_536)):
                if not self.buf:
                    return None
                raw = bytes(self.buf)
                self.buf.clear()
                return self.finish(raw)
            self.buf.extend(chunk)


@dataclass(eq=False)
class Connection:
    writer: asyncio.StreamWriter
    write_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    in_flight: dict[str, Call] = field(default_factory=dict)
    closing: bool = False

    async def send(self, msg: Mapping[str, Any], limit: int = MAX_CALL_BYTES) -> bool:
        if self.closing:
            return False
        data = json.dumps(msg, separators=(",", ":"), ensure_ascii=False).encode("utf-8") + b"\n"
        if len(data) - 1 > limit:
            return False
        async with self.write_lock:
            if self.closing:
                return False
            try:
                self.writer.write(data)
                await self.writer.drain()
                return True
            except (ConnectionError, OSError):
                self.closing = True
                return False


class Call:
    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        conn: Connection,
        req_id: str,
        cwd: Path,
        env_override: dict[str, str],
        stream_progress: bool,
    ) -> None:
        self.loop, self.conn, self.req_id, self.cwd = loop, conn, req_id, cwd
        self.env_override, self.env = env_override, dict(os.environ) | env_override
        self.stream_progress = stream_progress
        self.task: asyncio.Task[None] | None = None
        self.seq, self.done, self.aborted, self.cancelled, self.cancel_reason = 0, False, False, False, ""
        self.active: set[concurrent.futures.Future[Any]] = set()
        self.lock = threading.Lock()

    def run_on_loop(self, coro: Coroutine[Any, Any, T]) -> T:
        with self.lock:
            if self.aborted:
                coro.close()
                raise asyncio.CancelledError
            fut: concurrent.futures.Future[T] = asyncio.run_coroutine_threadsafe(coro, self.loop)
            self.active.add(fut)
        try:
            return fut.result()
        except concurrent.futures.CancelledError:
            raise asyncio.CancelledError from None
        finally:
            with self.lock:
                self.active.discard(fut)

    def rpc(self, request: dict[str, Any]) -> str:
        return self.run_on_loop(async_rpc(request, self.cwd, self.env, self.env_override))

    def run_cmd(
        self, argv: Sequence[str], *, check: bool = False, capture_output: bool = False
    ) -> subprocess.CompletedProcess[str]:
        result = self.run_on_loop(async_subprocess(argv, self.cwd, self.env, check=check))
        if not capture_output and result.stdout:
            click.echo(result.stdout, nl=False)
        return result

    async def send_progress(self, payload: dict[str, Any]) -> None:
        if not self.stream_progress or self.done or self.aborted:
            return
        self.seq += 1
        frame = {"v": PROTOCOL_VERSION, "type": "tools.progress", "id": self.req_id, "seq": self.seq} | payload
        await self.conn.send(frame, MAX_PROGRESS_BYTES)

    def progress(self, message: str = "", **fields: Any) -> None:
        payload = {k: v for k, v in fields.items() if v is not None} | ({"message": message} if message else {})
        self.run_on_loop(self.send_progress(payload))

    def abort_io(self) -> None:
        with self.lock:
            self.aborted, pending = True, list(self.active)
        for fut in pending:
            fut.cancel()

    def cancel(self, reason: str = "") -> None:
        self.cancelled, self.cancel_reason = True, reason
        self.abort_io()
        if self.task is not None:
            self.task.cancel()

    def cancel_message(self) -> str:
        return f"tool call cancelled: {self.cancel_reason}" if self.cancel_reason else "tool call cancelled"


class ToolServer:
    def __init__(self, verbs: Sequence[str], *, socket_path: str = "", tools_dir: str = "") -> None:
        self.verbs = tuple(verbs)
        self.verb_map = {verb.replace(" ", "_"): verb for verb in self.verbs}
        self.socket_path, self.pointer_path = resolve_paths(socket_path, tools_dir)
        self.started = time.monotonic()
        self.connections: set[Connection] = set()
        self.conn_tasks: set[asyncio.Task[None]] = set()
        self.bound_id: tuple[int, int] | None = None
        self.pointer_id: tuple[int, int] | None = None

    @contextlib.asynccontextmanager
    async def listen(self) -> AsyncIterator[ToolServer]:
        prepare_socket(self.socket_path)
        server = await asyncio.start_unix_server(self.accept, path=str(self.socket_path))
        os.chmod(self.socket_path, 0o600)
        st = os.lstat(self.socket_path)
        self.bound_id = (st.st_dev, st.st_ino)
        saved_io: tuple[Any, Any] | None = None
        try:
            if self.pointer_path is not None:
                self.pointer_id = write_pointer(self.pointer_path, self.socket_path)
            if not isinstance(sys.stdout, mcp.StreamProxy):
                saved_io = (sys.stdin, sys.stdout)
                sys.stdin, sys.stdout = mcp.StreamProxy(0, saved_io[0]), mcp.StreamProxy(1, saved_io[1])
            yield self
        finally:
            server.close()
            for conn in list(self.connections):
                conn.closing = True
                conn.writer.close()
            for task in list(self.conn_tasks):
                task.cancel()
            if self.conn_tasks:
                await asyncio.gather(*self.conn_tasks, return_exceptions=True)
            server.close_clients()
            await server.wait_closed()
            if saved_io is not None:
                sys.stdin, sys.stdout = saved_io
            unlink_if_same(self.pointer_path, self.pointer_id)
            unlink_if_same(self.socket_path, self.bound_id)

    def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(self.serve_connection(reader, writer))
        self.conn_tasks.add(task)
        task.add_done_callback(self.conn_tasks.discard)

    async def notify_tools_changed(self, reason: str = "") -> None:
        msg: dict[str, Any] = {"v": PROTOCOL_VERSION, "type": "tools.changed"} | ({"reason": reason} if reason else {})
        if peers := list(self.connections):
            await asyncio.gather(*(self.notify_peer(peer, msg) for peer in peers), return_exceptions=True)

    async def notify_peer(self, conn: Connection, msg: Mapping[str, Any]) -> None:
        try:
            async with asyncio.timeout(1.0):
                await conn.send(msg, MAX_CONTROL_BYTES)
        except TimeoutError:
            conn.closing = True

    async def serve_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        conn, frames = Connection(writer), FrameReader(reader)
        try:
            self.connections.add(conn)
            while not conn.closing:
                try:
                    if (raw := await frames.next_line()) is None:
                        break
                    await self.dispatch(conn, raw)
                except ProtocolError as err:
                    frame = error_frame(err.req_id, err.code, err.message, details=err.details)
                    await conn.send(frame, MAX_CONTROL_BYTES)
                    if err.close:
                        break
        finally:
            conn.closing = True
            self.connections.discard(conn)
            for call in list(conn.in_flight.values()):
                call.cancel()
            if tasks := [c.task for c in conn.in_flight.values() if c.task is not None]:
                await asyncio.gather(*tasks, return_exceptions=True)
            writer.close()

    async def dispatch(self, conn: Connection, raw: bytes) -> None:
        try:
            msg = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as err:
            raise ProtocolError("invalid_request", f"invalid JSON: {err}") from None
        if not isinstance(msg, dict):
            raise ProtocolError("invalid_request", "message must be a JSON object")
        msg_type, req_id = msg.get("type"), valid_id(msg)
        if not non_empty(msg_type):
            raise ProtocolError("invalid_request", "missing or invalid type", req_id)
        if msg_type in CONTROL_TYPES and len(raw) > MAX_CONTROL_BYTES:
            raise ProtocolError("frame_too_large", "control frame exceeds 64 KiB", req_id)
        v = msg.get("v")
        if not is_int(v) or v < 1:
            raise ProtocolError("invalid_request", "missing or invalid v", req_id)
        if msg_type == "hello":
            await self.handle_hello(conn, msg, req_id)
            return
        if v != PROTOCOL_VERSION:
            raise ProtocolError("unsupported_version", f"unsupported version: {v}", req_id, UNSUPPORTED, close=True)
        match msg_type:
            case "health.ping":
                if req_id is None:
                    raise ProtocolError("invalid_request", "id is required")
                uptime = int((time.monotonic() - self.started) * 1000)
                ok = {"v": 1, "type": "health.ok", "id": req_id, "ok": True, "pid": os.getpid(), "uptime_ms": uptime}
                await conn.send(ok, MAX_CONTROL_BYTES)
            case "tools.list":
                if req_id is None:
                    raise ProtocolError("invalid_request", "id is required")
                reply = {
                    "v": PROTOCOL_VERSION,
                    "type": "tools.list.ok",
                    "id": req_id,
                    "namespace": NAMESPACE,
                    "tools": [descriptor(verb) for verb in self.verbs],
                }
                await conn.send(reply, MAX_CALL_BYTES)
            case "tools.call":
                self.handle_call(conn, msg, req_id)
            case "tools.cancel":
                self.handle_cancel(conn, msg)
            case _:
                raise ProtocolError("unknown_method", f"unknown message type: {msg_type}", req_id)

    async def handle_hello(self, conn: Connection, msg: Mapping[str, Any], req_id: str | None) -> None:
        min_v, max_v, client = msg.get("min_v"), msg.get("max_v"), msg.get("client")
        if req_id is None or not is_int(min_v) or min_v < 1 or not is_int(max_v) or max_v < 1:
            raise ProtocolError("invalid_request", "invalid hello envelope", req_id, close=True)
        if not isinstance(client, dict) or not non_empty(client.get("name")) or not non_empty(client.get("version")):
            raise ProtocolError("invalid_request", "invalid hello client", req_id, close=True)
        if not is_int(client.get("pid")) or client["pid"] < 1:
            raise ProtocolError("invalid_request", "invalid client.pid", req_id, close=True)
        if (harness := client.get("harness")) is not None and harness not in HARNESSES:
            raise ProtocolError("invalid_request", "invalid client.harness", req_id, close=True)
        if min_v > max_v:
            raise ProtocolError("invalid_request", "min_v must be <= max_v", req_id, close=True)
        if not (min_v <= PROTOCOL_VERSION <= max_v):
            raise ProtocolError("unsupported_version", "no overlapping version", req_id, UNSUPPORTED, close=True)
        server_info = {
            "name": "ccu",
            "version": version("cc-unichat"),
            "pid": os.getpid(),
            "role": "tool_daemon",
            "instructions": mcp.INSTRUCTIONS,
        }
        await conn.send(
            {
                "v": PROTOCOL_VERSION,
                "type": "hello.ok",
                "id": req_id,
                "selected_v": PROTOCOL_VERSION,
                "server": server_info,
                "capabilities": ["streaming", "cancel", "tools_changed"],
                "limits": {"max_frame_bytes": MAX_CALL_BYTES, "default_timeout_ms": DEFAULT_TIMEOUT_MS},
            },
            MAX_CONTROL_BYTES,
        )

    def handle_call(self, conn: Connection, msg: Mapping[str, Any], req_id: str | None) -> None:
        if req_id is None:
            raise ProtocolError("invalid_request", "id is required")
        if req_id in conn.in_flight:
            raise ProtocolError("invalid_request", f"duplicate in-flight id: {req_id}", req_id)
        name, arguments, ctx_data = msg.get("name"), msg.get("arguments"), msg.get("context")
        if not non_empty(name):
            raise ProtocolError("invalid_request", "name is required", req_id)
        if not isinstance(arguments, dict):
            raise ProtocolError("invalid_request", "arguments must be an object", req_id)
        check_context(ctx_data, req_id)
        if name not in self.verb_map:
            raise ProtocolError("unknown_tool", f"unknown tool: {name}", req_id)
        deadline_ms = ctx_data.get("deadline_unix_ms") or 0
        timeout_s = (deadline_ms / 1000.0 - time.time()) if deadline_ms else (DEFAULT_TIMEOUT_MS / 1000.0)
        call = Call(
            asyncio.get_running_loop(),
            conn,
            req_id,
            Path(ctx_data["cwd"]),
            dict(ctx_data.get("env") or {}),
            ctx_data.get("stream_progress", True),
        )
        conn.in_flight[req_id] = call
        call.task = asyncio.create_task(self.execute_call(call, name, arguments, timeout_s))

    def handle_cancel(self, conn: Connection, msg: Mapping[str, Any]) -> None:
        target_id, reason = msg.get("target_id"), msg.get("reason")
        if not non_empty(target_id):
            raise ProtocolError("invalid_request", "target_id is required")
        if reason is not None and not isinstance(reason, str):
            raise ProtocolError("invalid_request", "reason must be a string")
        if (call := conn.in_flight.get(target_id)) is not None and not call.done:
            call.cancel(reason or "")

    def run_in_context(self, call: Call, name: str, arguments: Mapping[str, Any]) -> str:
        tok = cli.CALL_CTX.set(call)
        try:
            return mcp.invoke(name, arguments, self.verbs, call.cwd)
        finally:
            cli.CALL_CTX.reset(tok)

    async def execute_call(self, call: Call, name: str, arguments: Mapping[str, Any], timeout_s: float) -> None:
        started, req_id, conn = time.monotonic(), call.req_id, call.conn
        try:
            if timeout_s <= 0:
                result = error_result(req_id, "timeout", "tool call deadline already elapsed", started, retryable=True)
            else:
                try:
                    async with asyncio.timeout(timeout_s):
                        text = await asyncio.to_thread(self.run_in_context, call, name, arguments)
                except TimeoutError:
                    call.abort_io()
                    result = error_result(req_id, "timeout", "tool call timed out", started, retryable=True)
                except asyncio.CancelledError:
                    call.abort_io()
                    if not call.cancelled or conn.closing:
                        raise
                    result = error_result(req_id, "cancelled", call.cancel_message(), started, retryable=False)
                except (click.UsageError, TypeError) as err:
                    msg = err.format_message() if isinstance(err, click.UsageError) else str(err)
                    result = error_result(req_id, "invalid_arguments", msg, started)
                except click.ClickException as err:
                    result = error_result(req_id, "tool_error", err.format_message(), started)
                except Exception as err:
                    result = error_result(req_id, "tool_error", f"{type(err).__name__}: {err}", started)
                else:
                    if call.cancelled:
                        result = error_result(req_id, "cancelled", call.cancel_message(), started, retryable=False)
                    else:
                        result = {
                            "v": PROTOCOL_VERSION,
                            "type": "tools.result",
                            "id": req_id,
                            "is_error": False,
                            "content": [{"type": "text", "text": text}],
                            "elapsed_ms": elapsed_ms(started),
                        }
            call.done = True
            if not conn.closing and not await conn.send(result, MAX_CALL_BYTES) and not conn.closing:
                err = error_frame(req_id, "frame_too_large", "result exceeds max frame size")
                await conn.send(err, MAX_CONTROL_BYTES)
        finally:
            call.done = True
            call.abort_io()
            conn.in_flight.pop(req_id, None)


async def serve_uds(verbs: Sequence[str], *, socket_path: str = "", tools_dir: str = "") -> None:
    stop, loop = asyncio.Event(), asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        async with ToolServer(verbs, socket_path=socket_path, tools_dir=tools_dir).listen():
            await stop.wait()
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)
