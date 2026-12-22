from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, mcp, spend, toolserver
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Run, State, Task


async def started(id: str, effect: Effect, state: State) -> Outcome:
    return "run.started", effect.data["run"], {"host": "sim"}


async def titled(id: str, effect: Effect, state: State) -> Outcome:
    return "titled", effect.data["about"], {"title": effect.data["text"][:40]}


async def drain(daemon: Daemon) -> None:
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)


async def close_daemon(daemon: Daemon) -> None:
    pending = list(daemon.running)
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
    if daemon.timer is not None:
        daemon.timer.cancel()
    daemon.log.db.close()


def call_context(cwd: Path, **extra: Any) -> dict[str, Any]:
    return {"harness": "pi", "session_id": "test-session", "cwd": str(cwd), **extra}


def drive_payload(count: int) -> dict[str, Any]:
    return {
        "deliverable": f"Verify {count} work items",
        "items": [
            {
                "id": f"i{n}",
                "worker": "research",
                "brief": f"Item {n}",
                "criteria": [{"text": f"Evidence for item {n}"}],
            }
            for n in range(1, count + 1)
        ],
    }


class ProtocolClient:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader, self.writer = reader, writer

    @classmethod
    async def connect(cls, sock_path: Path) -> ProtocolClient:
        reader, writer = await asyncio.open_unix_connection(str(sock_path), limit=toolserver.MAX_CALL_BYTES)
        return cls(reader, writer)

    async def send(self, msg: Mapping[str, Any]) -> None:
        self.writer.write(json.dumps(msg, separators=(",", ":"), ensure_ascii=False).encode("utf-8") + b"\n")
        await self.writer.drain()

    async def send_raw(self, raw: bytes) -> None:
        self.writer.write(raw)
        await self.writer.drain()

    async def recv(self, timeout: float = 10.0) -> dict[str, Any]:
        line = await asyncio.wait_for(self.reader.readline(), timeout=timeout)
        assert line, "unexpected EOF from tool server"
        return json.loads(line.decode("utf-8"))

    async def close(self) -> None:
        self.writer.close()
        await self.writer.wait_closed()


async def wait_for_tool_socket(tools_dir: Path, proc: asyncio.subprocess.Process, timeout: float = 15.0) -> Path:
    deadline = time.monotonic() + timeout
    natural, pointer = tools_dir / "ccu.sock", tools_dir / "ccu.json"
    while time.monotonic() < deadline:
        if proc.returncode is not None:
            stderr = (await proc.stderr.read()).decode(errors="replace") if proc.stderr else ""
            raise AssertionError(f"ccu serve exited early ({proc.returncode}): {stderr}")
        candidate: Path | None = None
        if pointer.is_file():
            candidate = Path(json.loads(pointer.read_text())["socket"])
        elif natural.exists():
            candidate = natural
        if candidate is not None and candidate.exists():
            try:
                client = await ProtocolClient.connect(candidate)
            except OSError:
                pass
            else:
                await client.close()
                return candidate
        await asyncio.sleep(0.05)
    raise TimeoutError(f"timed out waiting for ccu serve socket under {tools_dir}")


def isolated_env(state_root: Path, config_root: Path, tools_dir: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")}
    env["XDG_STATE_HOME"] = str(state_root)
    env["XDG_CONFIG_HOME"] = str(config_root)
    env[toolserver.TOOLS_DIR_ENV] = str(tools_dir)
    return env


@pytest.mark.anyio
async def test_serve_subprocess_against_sandbox_daemon_list_show_different_cwds(tmp_path: Path) -> None:
    state_root = tmp_path / "state"
    config_root = tmp_path / "config"
    tools_dir = tmp_path / "tools"
    daemon_home = state_root / "cc-unichat"
    daemon_home.mkdir(parents=True)
    config_root.mkdir(parents=True)

    server_cwd = tmp_path / "server-cwd"
    cwd_a = tmp_path / "repo-a"
    cwd_b = tmp_path / "repo-b"
    for folder, count in ((server_cwd, 3), (cwd_a, 1), (cwd_b, 2)):
        folder.mkdir()
        (folder / "drive.json").write_text(json.dumps(drive_payload(count)))

    daemon = Daemon(Log(daemon_home / "log.db"), {"run.start": started, "title": titled}, now=lambda: 1_700_000_000.0)
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT)
    runs: dict[str, str] = {}
    for lane_id in ("lane-a", "lane-b"):
        daemon.submit("lane.configured", lane_id, {"model": "opus"})
        daemon.submit("lane.asked", lane_id, {"text": f"work {lane_id}"})
        await drain(daemon)
        ask_id = next(a.id for a in daemon.state.of(Ask) if a.lane == lane_id)
        daemon.submit("task", ask_id, {"brief": f"task for {lane_id}", "role": "research"})
        await drain(daemon)
        task_id = next(t.id for t in daemon.state.of(Task) if t.lane == lane_id)
        runs[lane_id] = next(r.id for r in daemon.state.live(Run) if r.about == task_id)

    (server_cwd / "run.id").write_text("nonexistent-run")
    (cwd_a / "run.id").write_text(runs["lane-a"])
    (cwd_b / "run.id").write_text(runs["lane-b"])

    proc: asyncio.subprocess.Process | None = None
    client: ProtocolClient | None = None
    try:
        async with await daemon.listen(daemon_home / "ccu.sock"):
            try:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "cc_unichat",
                    "serve",
                    cwd=str(server_cwd),
                    env=isolated_env(state_root, config_root, tools_dir),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                sock_path = await wait_for_tool_socket(tools_dir, proc)
                client = await ProtocolClient.connect(sock_path)

                await client.send(
                    {
                        "v": 1,
                        "type": "hello",
                        "id": "h-1",
                        "min_v": 1,
                        "max_v": 1,
                        "client": {"name": "test-client", "version": "1.0.0", "pid": os.getpid(), "harness": "pi"},
                    }
                )
                hello_ok = await client.recv()
                assert hello_ok["type"] == "hello.ok" and hello_ok["id"] == "h-1"
                assert hello_ok["selected_v"] == 1
                assert hello_ok["server"]["name"] == "ccu"
                assert hello_ok["server"]["role"] == "tool_daemon"
                assert hello_ok["server"]["instructions"] == mcp.INSTRUCTIONS

                await client.send({"v": 1, "type": "health.ping", "id": "p-1"})
                health_ok = await client.recv()
                assert health_ok["type"] == "health.ok" and health_ok["id"] == "p-1"
                assert health_ok["ok"] is True and health_ok["pid"] == proc.pid

                await client.send({"v": 1, "type": "tools.list", "id": "l-1"})
                listed = await client.recv()
                assert listed["type"] == "tools.list.ok" and listed["id"] == "l-1"
                assert listed["namespace"]["name"] == "ccu"
                assert listed["namespace"]["instructions"] == mcp.INSTRUCTIONS
                expected_specs = [mcp.tool_spec(verb) for verb in cli.MCP_VERBS]
                assert [t["name"] for t in listed["tools"]] == [s["name"] for s in expected_specs]
                by_name = {t["name"]: t for t in listed["tools"]}
                assert by_name["show"]["input_schema"] == mcp.tool_spec("show")["inputSchema"]
                assert by_name["show"]["annotations"]["read_only"] is True
                assert by_name["task"]["annotations"]["read_only"] is False

                await client.send(
                    {
                        "v": 1,
                        "type": "tools.call",
                        "id": "c-show",
                        "name": "show",
                        "arguments": {"subject": "lane-a", "budget": 1500},
                        "context": call_context(cwd_a),
                    }
                )
                shown = await client.recv()
                assert shown["type"] == "tools.result" and shown["id"] == "c-show"
                assert shown["is_error"] is False and "error" not in shown
                assert f"Running: {runs['lane-a']}" in shown["content"][0]["text"]
                assert "lane-b" not in shown["content"][0]["text"]

                await client.send(
                    {
                        "v": 1,
                        "type": "tools.call",
                        "id": "c-no-cwd",
                        "name": "show",
                        "arguments": {},
                        "context": {"harness": "pi", "session_id": "test-session", "cwd": ""},
                    }
                )
                no_cwd = await client.recv()
                assert no_cwd["type"] == "error" and no_cwd["id"] == "c-no-cwd"
                assert no_cwd["error"]["code"] == "invalid_request"

                for req_id, cwd, expected in (("c-cwd-a", cwd_a, "ok: 1 item"), ("c-cwd-b", cwd_b, "ok: 2 items")):
                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": req_id,
                            "name": "drive_check",
                            "arguments": {"target": "lane-a", "definition": "drive.json"},
                            "context": call_context(cwd),
                        }
                    )
                    res = await client.recv()
                    assert res["type"] == "tools.result" and res["id"] == req_id
                    assert res["is_error"] is False and "error" not in res
                    assert res["content"][0]["text"].startswith(expected)

                for req_id, cwd, note in (
                    ("c-tell-a", cwd_a, "note from repo a"),
                    ("c-tell-b", cwd_b, "note from repo b"),
                ):
                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": req_id,
                            "name": "tell",
                            "arguments": {"text": note},
                            "context": call_context(cwd, env={"CCU_RUN_FILE": "run.id"}),
                        }
                    )
                    res = await client.recv()
                    assert res["type"] == "tools.result" and res["id"] == req_id
                    assert res["is_error"] is False

                events = daemon.log.events()
                assert any(
                    e.kind == "tell" and e.subject == runs["lane-a"] and e.data["text"] == "note from repo a"
                    for e in events
                )
                assert any(
                    e.kind == "tell" and e.subject == runs["lane-b"] and e.data["text"] == "note from repo b"
                    for e in events
                )

                await client.close()
                client = None
                proc.send_signal(signal.SIGTERM)
                await asyncio.wait_for(proc.wait(), timeout=10.0)
                assert not sock_path.exists()
                assert not (tools_dir / "ccu.json").exists()
            finally:
                if client is not None:
                    await client.close()
                if proc is not None and proc.returncode is None:
                    proc.kill()
                    await proc.wait()
    finally:
        await close_daemon(daemon)


@pytest.mark.anyio
async def test_serve_cancel_in_flight_call_aborts_daemon_request_and_ignores_unknown_cancel(tmp_path: Path) -> None:
    state_root = tmp_path / "state"
    config_root = tmp_path / "config"
    tools_dir = tmp_path / "tools"
    daemon_home = state_root / "cc-unichat"
    daemon_home.mkdir(parents=True)
    config_root.mkdir(parents=True)

    arrived = asyncio.Event()
    closed = asyncio.Event()

    async def slow_daemon(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            assert json.loads(line.decode())["kind"] == "show"
            arrived.set()
            while await reader.read(1024):
                pass
        finally:
            closed.set()
            writer.close()

    daemon_server = await asyncio.start_unix_server(slow_daemon, path=str(daemon_home / "ccu.sock"))
    proc: asyncio.subprocess.Process | None = None
    client: ProtocolClient | None = None
    try:
        async with daemon_server:
            try:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "cc_unichat",
                    "serve",
                    env=isolated_env(state_root, config_root, tools_dir),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                sock_path = await wait_for_tool_socket(tools_dir, proc)
                client = await ProtocolClient.connect(sock_path)

                await client.send(
                    {
                        "v": 1,
                        "type": "tools.call",
                        "id": "c-hang",
                        "name": "show",
                        "arguments": {},
                        "context": call_context(tmp_path),
                    }
                )
                await asyncio.wait_for(arrived.wait(), timeout=10.0)
                await client.send({"v": 1, "type": "tools.cancel", "target_id": "c-hang", "reason": "user aborted"})

                cancelled = await client.recv()
                assert cancelled["type"] == "tools.result" and cancelled["id"] == "c-hang"
                assert cancelled["is_error"] is True
                assert cancelled["error"]["code"] == "cancelled"
                assert cancelled["error"]["retryable"] is False
                assert "user aborted" in cancelled["error"]["message"]
                await asyncio.wait_for(closed.wait(), timeout=5.0)

                await client.send({"v": 1, "type": "tools.cancel", "target_id": "unknown-call"})
                await client.send({"v": 1, "type": "health.ping", "id": "p-after"})
                pong = await client.recv()
                assert pong["type"] == "health.ok" and pong["id"] == "p-after"
            finally:
                if client is not None:
                    await client.close()
                if proc is not None and proc.returncode is None:
                    proc.send_signal(signal.SIGTERM)
                    await asyncio.wait_for(proc.wait(), timeout=10.0)
    finally:
        daemon_server.close_clients()


@pytest.mark.anyio
async def test_serve_protocol_edges_progress_tools_changed_pointer_and_stale_socket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    daemon_home = tmp_path / "daemon"
    daemon_home.mkdir()
    monkeypatch.setattr(cli, "HOME", daemon_home)
    daemon = Daemon(Log(daemon_home / "log.db"), {"run.start": started, "title": titled}, now=lambda: 1_700_000_000.0)
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})

    sock = tmp_path / "ccu.sock"
    with socket.socket(socket.AF_UNIX) as stale:
        stale.bind(str(sock))

    try:
        async with await daemon.listen(daemon_home / "ccu.sock"):
            async with toolserver.ToolServer(("show", "task", "problem"), socket_path=str(sock)).listen() as server:
                with pytest.raises(OSError, match="already listening"):
                    toolserver.prepare_socket(sock)

                client = await ProtocolClient.connect(sock)
                try:
                    await client.send_raw(b"\r\n   \n")
                    await client.send({"v": 1, "type": "tools.list", "id": "direct-1"})
                    listed = await client.recv()
                    assert listed["type"] == "tools.list.ok" and listed["id"] == "direct-1"
                    assert [t["name"] for t in listed["tools"]] == ["show", "task", "problem"]

                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": "u-1",
                            "name": "missing_tool",
                            "arguments": {},
                            "context": call_context(tmp_path),
                        }
                    )
                    unknown = await client.recv()
                    assert unknown["type"] == "error" and unknown["id"] == "u-1"
                    assert unknown["error"]["code"] == "unknown_tool"

                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": "bad-args",
                            "name": "task",
                            "arguments": {},
                            "context": call_context(tmp_path),
                        }
                    )
                    bad_args = await client.recv()
                    assert bad_args["type"] == "tools.result" and bad_args["id"] == "bad-args"
                    assert bad_args["is_error"] is True and bad_args["error"]["code"] == "invalid_arguments"

                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": "refused",
                            "name": "task",
                            "arguments": {"ask": "lane-a", "brief": "wrong target"},
                            "context": call_context(tmp_path),
                        }
                    )
                    refused = await client.recv()
                    assert refused["type"] == "tools.result" and refused["id"] == "refused"
                    assert refused["is_error"] is True and refused["error"]["code"] == "tool_error"
                    assert "lane-a is not an ask" in refused["error"]["message"]

                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": "expired",
                            "name": "show",
                            "arguments": {},
                            "context": call_context(tmp_path, deadline_unix_ms=1),
                        }
                    )
                    expired = await client.recv()
                    assert expired["type"] == "tools.result" and expired["id"] == "expired"
                    assert expired["is_error"] is True and expired["error"]["code"] == "timeout"
                    assert expired["error"]["retryable"] is True

                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": "ls-sep",
                            "name": "problem",
                            "arguments": {"words": "line1\u2028line2\u2029line3"},
                            "context": call_context(tmp_path),
                        }
                    )
                    sep_res = await client.recv()
                    assert sep_res["type"] == "tools.result" and sep_res["id"] == "ls-sep"
                    assert sep_res["is_error"] is False
                    assert any(e.kind == "problem" and "\u2028" in e.data["words"] for e in daemon.log.events())

                    real_invoke = mcp.invoke

                    def invoke_with_progress(
                        name: str, args: Mapping[str, Any], verbs: Any, cwd: Path | None = None
                    ) -> str:
                        ctx = cli.CALL_CTX.get()
                        assert ctx is not None
                        ctx.progress("step 1", current=1, total=2, unit="steps")
                        ctx.progress("step 2", current=2, total=2, unit="steps")
                        return real_invoke(name, args, verbs, cwd)

                    monkeypatch.setattr(mcp, "invoke", invoke_with_progress)
                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": "prog-on",
                            "name": "show",
                            "arguments": {},
                            "context": call_context(tmp_path, stream_progress=True),
                        }
                    )
                    p1, p2, p_done = await client.recv(), await client.recv(), await client.recv()
                    assert p1["type"] == "tools.progress" and p1["id"] == "prog-on" and p1["seq"] == 1
                    assert p2["type"] == "tools.progress" and p2["id"] == "prog-on" and p2["seq"] == 2
                    assert p_done["type"] == "tools.result" and p_done["id"] == "prog-on"
                    assert p_done["is_error"] is False

                    await client.send(
                        {
                            "v": 1,
                            "type": "tools.call",
                            "id": "prog-off",
                            "name": "show",
                            "arguments": {},
                            "context": call_context(tmp_path, stream_progress=False),
                        }
                    )
                    suppressed = await client.recv()
                    assert suppressed["type"] == "tools.result" and suppressed["id"] == "prog-off"
                    monkeypatch.setattr(mcp, "invoke", real_invoke)

                    await server.notify_tools_changed("reload")
                    changed = await client.recv()
                    assert changed == {"v": 1, "type": "tools.changed", "reason": "reload"}
                finally:
                    await client.close()

                bad_ver = await ProtocolClient.connect(sock)
                try:
                    await bad_ver.send(
                        {
                            "v": 2,
                            "type": "hello",
                            "id": "hv-2",
                            "min_v": 2,
                            "max_v": 3,
                            "client": {"name": "c", "version": "1", "pid": os.getpid()},
                        }
                    )
                    err = await bad_ver.recv()
                    assert err["type"] == "error" and err["id"] == "hv-2"
                    assert err["error"]["code"] == "unsupported_version"
                    assert err["error"]["details"] == {"supported_min_v": 1, "supported_max_v": 1}
                    assert await bad_ver.reader.readline() == b""
                finally:
                    await bad_ver.close()
    finally:
        await close_daemon(daemon)

    regular = tmp_path / "regular-file"
    regular.write_text("keep")
    with pytest.raises(OSError, match="non-socket"):
        toolserver.prepare_socket(regular)
    assert regular.read_text() == "keep"

    saved_io = (sys.stdin, sys.stdout)
    deep = tmp_path / ("a" * 45) / ("b" * 45) / ("c" * 30)
    ptr_client: ProtocolClient | None = None
    try:
        async with toolserver.ToolServer(("show",), tools_dir=str(deep)).listen() as long_server:
            assert long_server.pointer_path == deep / "ccu.json"
            pointer_data = json.loads(long_server.pointer_path.read_text())
            assert pointer_data["name"] == "ccu" and pointer_data["socket"] == str(long_server.socket_path)
            assert len(str(long_server.socket_path).encode("utf-8")) <= toolserver.MAX_SUN_PATH
            ptr_client = await ProtocolClient.connect(Path(pointer_data["socket"]))
            await ptr_client.send({"v": 1, "type": "health.ping", "id": "ptr-1"})
            assert (await ptr_client.recv())["type"] == "health.ok"
    finally:
        if ptr_client is not None:
            await ptr_client.close()
    assert (sys.stdin, sys.stdout) == saved_io and cli.CALL_CTX.get() is None and mcp.CALL_IO.get() is None
    assert not (deep / "ccu.json").exists()
    assert not long_server.socket_path.exists()

    helped = CliRunner().invoke(cli.main, ["serve", "--help"])
    assert helped.exit_code == 0 and "Agent Core Protocol v1" in helped.output
