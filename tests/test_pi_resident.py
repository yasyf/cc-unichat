from __future__ import annotations

import asyncio
import inspect
import json
import os
import select
import signal
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import cli, codex, config, effects, hosts, pi, reduce, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Event, Lane, Run, State
from tests.test_run import ticking


@pytest.fixture(autouse=True)
def linux_watch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    monkeypatch.setattr(run, "STEERING", {})
    monkeypatch.setattr(run, "REFRESHING", {})
    monkeypatch.setattr(run, "STEP", 0.02)
    monkeypatch.setattr(run, "ALIVE", 0.2)
    monkeypatch.setattr(run, "verify_push_guard", lambda *a, **kw: asyncio.sleep(0))
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)


FAKE_PI = r"""
import json, os, pathlib, queue, select, signal, socket, subprocess, sys, threading, time, uuid
from datetime import UTC, datetime

args = sys.argv[1:]
mode_arg = sess_dir = sess_id = model_arg = think_arg = sys_prompt_arg = None
exts = []
i = 0
while i < len(args):
    a = args[i]
    if a == "--mode" and i + 1 < len(args):
        mode_arg, i = args[i + 1], i + 2
    elif a in ("-e", "--extension") and i + 1 < len(args):
        exts.append(args[i + 1])
        i += 2
    elif a == "--session-dir" and i + 1 < len(args):
        sess_dir, i = pathlib.Path(args[i + 1]), i + 2
    elif a == "--session-id" and i + 1 < len(args):
        sess_id, i = args[i + 1], i + 2
    elif a == "--model" and i + 1 < len(args):
        model_arg, i = args[i + 1], i + 2
    elif a == "--thinking" and i + 1 < len(args):
        think_arg, i = args[i + 1], i + 2
    elif a == "--append-system-prompt" and i + 1 < len(args):
        sys_prompt_arg, i = args[i + 1], i + 2
    else:
        i += 1

log_file = pathlib.Path(os.environ["FAKE_PI_LOG"])
gate_dir = pathlib.Path(os.environ["FAKE_PI_GATES"])
gate_dir.mkdir(parents=True, exist_ok=True)
out_lock = threading.Lock()

def emit(obj):
    with out_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

def record(item):
    with log_file.open("a") as f:
        f.write(json.dumps(item) + "\n")

record({
    "op": "launch",
    "pid": os.getpid(),
    "mode": mode_arg,
    "cwd": os.getcwd(),
    "argv": args,
    "exts": exts,
    "agent_dir": os.environ.get("PI_CODING_AGENT_DIR", ""),
    "permission_mode": os.environ.get("PI_CC_PERMISSION_MODE", ""),
})

if os.environ.get("FAKE_PI_EXIT_EARLY"):
    sys.stderr.write("injected early boot failure\n")
    sys.stderr.flush()
    sys.exit(int(os.environ["FAKE_PI_EXIT_EARLY"]))

if mode_arg == "json":
    prompt = sys.stdin.read()
    sid = sess_id or str(uuid.uuid4())
    emit({"type": "session", "id": sid})
    emit({"type": "agent_start"})
    emit({
        "type": "message_end",
        "message": {
            "role": "assistant", "model": model_arg or "claude-haiku-5-5", "responseId": "oneshot-1",
            "stopReason": "stop",
            "content": [{"type": "text", "text": f"oneshot ok exts={','.join(exts)} len={len(prompt)}"}],
            "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0},
        },
    })
    emit({"type": "agent_end"})
    emit({"type": "agent_settled", "aborted": False})
    sys.exit(0)

reg_dir = pathlib.Path(os.environ["AGENT_CORE_SESSIONS_DIR"])
reg_dir.mkdir(parents=True, exist_ok=True)

def write_gate(name, text):
    tmp = gate_dir / f".{name}.tmp"
    tmp.write_text(text)
    os.replace(tmp, gate_dir / name)

if boot_tag := os.environ.get("FAKE_PI_HOLD_BOOT"):
    write_gate(f"{boot_tag}.boot", str(os.getpid()))
    while not (gate_dir / f"{boot_tag}.bootgo").exists():
        time.sleep(0.005)

sess_dir = sess_dir or pathlib.Path(os.environ.get("PI_CODING_AGENT_SESSION_DIR", "."))
sess_dir.mkdir(parents=True, exist_ok=True)
sid = sess_id or str(uuid.uuid4())
existing = sorted(sess_dir.glob(f"*_{sid}.jsonl"))
resumed = bool(existing)
history = []
if existing:
    sess_file = existing[-1]
    lines = [json.loads(x) for x in sess_file.read_text().splitlines() if x.strip()]
    history = [x["msg"] for x in lines[1:] if x.get("type") == "turn"]
else:
    sess_file = sess_dir / f"2026-01-01T00-00-00_{sid}.jsonl"
    sess_file.write_text(json.dumps({"type": "session", "id": sid}) + "\n")

sys_text = ""
if sys_prompt_arg:
    sp = pathlib.Path(sys_prompt_arg)
    sys_text = sp.read_text() if sp.is_file() else sys_prompt_arg

def pid_started_ms():
    out = subprocess.run(
        ["ps", "-o", "lstart=", "-p", str(os.getpid())],
        capture_output=True, text=True, env=os.environ | {"LC_ALL": "C"}, timeout=5,
    )
    if out.returncode == 0 and (raw := out.stdout.strip()):
        dt = datetime.strptime(" ".join(raw.split()), "%a %b %d %H:%M:%S %Y").astimezone(UTC)
        return int(dt.timestamp() * 1000)
    return int(time.time() * 1000)

sock_path = reg_dir / f"{sid[:8]}.s"
if sock_path.exists():
    sock_path.unlink()
reg_path = reg_dir / f"{sid}.json"
started_ms = pid_started_ms()

state_lock = threading.Lock()
idle = True
aborted = False
seen_keys = set()
turn_q = queue.Queue()
mid_q = []
stop_ev = threading.Event()
fail_seqs = {int(x) for x in os.environ.get("FAKE_PI_FAIL_SEQS", "").split(",") if x.strip().isdigit()}
def current_fail_seqs():
    p = gate_dir / "fail_seqs.txt"
    extra = {int(x) for x in p.read_text().split(",") if x.strip().isdigit()} if p.is_file() else set()
    return fail_seqs | extra
drop_steers = bool(os.environ.get("FAKE_PI_DROP_STEERS"))

def write_reg(status):
    now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    entry = {
        "v": 1, "id": sid, "harness": "pi", "pid": os.getpid(), "pid_started_ms": started_ms,
        "cwd": os.getcwd(), "session_file": str(sess_file), "deliver_socket": str(sock_path),
        "started_at": now, "updated_at": now, "status": status,
    }
    tmp = reg_dir / f".{sid}.tmp"
    tmp.write_text(json.dumps(entry) + "\n")
    os.replace(tmp, reg_path)

def cleanup(*_):
    stop_ev.set()
    try:
        reg_path.unlink(missing_ok=True)
    except OSError:
        pass
    try:
        sock_path.unlink(missing_ok=True)
    except OSError:
        pass
    os._exit(0)

signal.signal(signal.SIGTERM, cleanup)
signal.signal(signal.SIGINT, cleanup)

srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(str(sock_path))
os.chmod(sock_path, 0o600)
srv.listen(32)
srv.settimeout(0.05)

def handle_conn(conn):
    global idle
    try:
        buf = bytearray()
        while b"\n" not in buf:
            chunk = conn.recv(65536)
            if not chunk:
                break
            buf.extend(chunk)
        line = bytes(buf.split(b"\n", 1)[0]).removesuffix(b"\r")
        if not line:
            return
        req = json.loads(line)
        t = req.get("type")
        if t == "health.ping":
            with state_lock:
                cur_idle = idle
            resp = {"v": 1, "type": "health.ok", "id": req.get("id"), "ok": True, "session_id": sid, "idle": cur_idle}
        elif t == "message.deliver":
            key = (req.get("source"), req.get("subject_id"), req.get("seq"))
            seq_no = req.get("seq")
            if seq_no in current_fail_seqs():
                record({"pid": os.getpid(), "sid": sid, "op": "deliver_fail", "subject_id": req.get("subject_id"), "seq": seq_no})
                resp = {"v": 1, "type": "message.ack", "id": req.get("id"), "ok": False, "error": f"injected fail {seq_no}"}
            else:
                with state_lock:
                    dup = key in seen_keys
                    cur_idle = idle
                    if not dup:
                        seen_keys.add(key)
                        if cur_idle:
                            idle = False
                            turn_q.put(req)
                            write_reg("busy")
                        else:
                            mid_q.append(req)
                record({"pid": os.getpid(), "sid": sid, "op": "deliver", "dup": dup, "idle": cur_idle, "subject_id": req.get("subject_id"), "seq": seq_no, "deliver_as": req.get("deliver_as"), "len": len(req.get("content", ""))})
                resp = {"v": 1, "type": "message.ack", "id": req.get("id"), "ok": True, "session_id": sid, "idle": cur_idle, "delivered_as": req.get("deliver_as"), "duplicate": dup}
                if "BIG_ACK" in req.get("content", ""):
                    resp["pad"] = "A" * 70000
        else:
            resp = {"v": 1, "type": "error", "ok": False, "error": f"unknown {t}"}
        conn.sendall(json.dumps(resp).encode("utf-8") + b"\n")
    finally:
        conn.close()

def sock_loop():
    while not stop_ev.is_set():
        try:
            conn, _ = srv.accept()
        except TimeoutError:
            continue
        except OSError:
            break
        threading.Thread(target=handle_conn, args=(conn,), daemon=True).start()

def stdin_loop():
    global aborted
    while not stop_ev.is_set():
        r, _, _ = select.select([sys.stdin], [], [], 0.02)
        if not r:
            continue
        line = sys.stdin.readline()
        if not line:
            cleanup()
        try:
            cmd = json.loads(line)
        except Exception:
            continue
        if cmd.get("type") == "abort":
            with state_lock:
                aborted = True
            emit({"type": "response", "command": "abort", "id": cmd.get("id"), "success": True})

threading.Thread(target=sock_loop, daemon=True).start()
threading.Thread(target=stdin_loop, daemon=True).start()
write_reg("idle")

turn_no = len(history)
while not stop_ev.is_set():
    try:
        req = turn_q.get(timeout=0.02)
    except queue.Empty:
        continue
    msg = req.get("content", "")
    with state_lock:
        aborted = False
    turn_no += 1
    run_id = pathlib.Path(os.environ["CCU_RUN_FILE"]).read_text().strip() if os.environ.get("CCU_RUN_FILE") and pathlib.Path(os.environ["CCU_RUN_FILE"]).is_file() else ""
    record({"pid": os.getpid(), "sid": sid, "op": "turn", "run": run_id, "resumed": resumed, "history": len(history), "model": model_arg, "thinking": think_arg, "len": len(msg)})
    emit({"type": "agent_start"})
    emit({"type": "turn_start"})
    emit({
        "type": "message_end",
        "message": {
            "role": "custom", "customType": "cc-channel:ccu",
            "details": {"source": req.get("source"), "subject_id": req.get("subject_id"), "seq": req.get("seq"), "meta": req.get("meta") or {}},
            "content": msg,
        },
    })
    call_id = f"tc-{turn_no}"
    emit({
        "type": "message_end",
        "message": {
            "role": "assistant", "model": model_arg or "claude-haiku-5-5", "responseId": f"resp-{turn_no}-a",
            "stopReason": "toolUse",
            "content": [
                {"type": "text", "text": f"working turn {turn_no}"},
                {"type": "toolCall", "id": call_id, "name": "bash", "arguments": {"command": f"echo turn-{turn_no}"}},
            ],
            "usage": {"input": 100, "output": 20, "cacheRead": 500 if history else 0, "cacheWrite": 0 if history else 300},
        },
    })
    emit({
        "type": "message_end",
        "message": {"role": "toolResult", "toolCallId": call_id, "isError": False, "content": [{"type": "text", "text": f"turn-{turn_no}"}]},
    })
    consumed_steers = []
    if "HOLD:" in msg:
        tag = msg.split("HOLD:", 1)[1].split()[0].strip('",}]')
        write_gate(f"{tag}.ready", str(os.getpid()))
        while not (gate_dir / f"{tag}.go").exists() and not aborted:
            if not drop_steers and "DROP_STEER" not in msg:
                with state_lock:
                    batch, mid_q[:] = list(mid_q), []
                for m in batch:
                    consumed_steers.append(m)
                    emit({
                        "type": "message_end",
                        "message": {
                            "role": "custom", "customType": "cc-channel:ccu",
                            "details": {"source": m.get("source"), "subject_id": m.get("subject_id"), "seq": m.get("seq"), "meta": m.get("meta") or {}},
                            "content": m.get("content", ""),
                        },
                    })
            time.sleep(0.005)
    if "CRASH:" in msg and not resumed:
        tag = msg.split("CRASH:", 1)[1].split()[0].strip('",}]')
        write_gate(f"{tag}.ready", str(os.getpid()))
        while not (gate_dir / f"{tag}.go").exists():
            time.sleep(0.005)
    with state_lock:
        was_aborted = aborted
        if not drop_steers and "DROP_STEER" not in msg:
            batch, mid_q[:] = list(mid_q), []
        else:
            batch, mid_q[:] = [], []
    for m in batch:
        consumed_steers.append(m)
        emit({
            "type": "message_end",
            "message": {
                "role": "custom", "customType": "cc-channel:ccu",
                "details": {"source": m.get("source"), "subject_id": m.get("subject_id"), "seq": m.get("seq"), "meta": m.get("meta") or {}},
                "content": m.get("content", ""),
            },
        })
    if was_aborted:
        emit({"type": "agent_end"})
        emit({"type": "agent_settled", "aborted": True})
    else:
        history.append(msg)
        with sess_file.open("a") as f:
            f.write(json.dumps({"type": "turn", "msg": msg}) + "\n")
        extra = f" steered={len(consumed_steers)}" if consumed_steers else ""
        if "ECHO_META" in msg:
            extra += f" model={model_arg} think={think_arg} rules={sys_text[:40]}"
        if "ECHO_LEN" in msg:
            extra += f" len={len(msg)}"
        emit({
            "type": "message_end",
            "message": {
                "role": "assistant", "model": model_arg or "claude-haiku-5-5", "responseId": f"resp-{turn_no}-b",
                "stopReason": "stop",
                "content": [{"type": "text", "text": f"done turn {turn_no} resumed={resumed} hist={len(history)}{extra}"}],
                "usage": {"input": 50, "output": 30, "cacheRead": 600, "cacheWrite": 0},
            },
        })
        emit({"type": "turn_end"})
        emit({"type": "agent_end"})
        emit({"type": "agent_settled", "aborted": False})
    with state_lock:
        idle = True
        write_reg("idle")
"""


def step(
    state: State, seq_no: int, kind: str, subject: str, data: dict[str, Any], at: float = 100.0
) -> tuple[State, list[Effect]]:
    return reduce.reduce(state, Event(seq_no, at, kind, subject, data))


def setup_pi_lane(state: State | None = None, lane_id: str = "lane-pi", model: str = "pi:claude-haiku-5-5") -> State:
    s = state or State()
    s, _ = step(s, 1, "lane.configured", lane_id, {"model": model, "driver": pi.DRIVER})
    return s


async def wait_until(pred: Any, *, timeout: float = 15.0) -> Any:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        if val := pred():
            return val
        if asyncio.get_running_loop().time() >= deadline:
            raise TimeoutError("condition not met before timeout")
        await asyncio.sleep(0.005)


BRIDGE_REV = "1111111111111111111111111111111111111111"


def make_bridge(root: Path, *, daemons: str | None = None, entry: bool = True, rev: str | None = BRIDGE_REV) -> Path:
    if entry:
        target = root / pi.BRIDGE_ENTRY
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("export default function() {}\n")
    if rev is not None:
        head = root / ".git" / "HEAD"
        head.parent.mkdir(parents=True, exist_ok=True)
        head.write_text(f"{rev}\n")
    if daemons is not None:
        cfg = root / pi.TOOL_DAEMONS
        cfg.parent.mkdir(parents=True, exist_ok=True)
        cfg.write_text(daemons)
    return root


def setup_fake_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path, Path, Path]:
    home = tmp_path / "ccu"
    home.mkdir(mode=0o700, exist_ok=True)
    reg_dir = tmp_path / "r"
    log_file = tmp_path / "pi.log"
    gate_dir = tmp_path / "gates"
    gate_dir.mkdir(exist_ok=True)
    bridge_dir = make_bridge(tmp_path / "bridge")
    fake_bin = tmp_path / "fake-pi"
    fake_bin.write_text(f"#!{sys.executable}\n{FAKE_PI}")
    fake_bin.chmod(0o755)
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(cli, "HOME", home)
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    monkeypatch.setenv("AGENT_CORE_SESSIONS_DIR", str(reg_dir))
    monkeypatch.setenv("AGENT_CORE_TOOLS_DIR", str(tmp_path / "tools"))
    monkeypatch.delenv("AGENT_CORE_TOOL_SOCKETS", raising=False)
    monkeypatch.setenv("FAKE_PI_LOG", str(log_file))
    monkeypatch.setenv("FAKE_PI_GATES", str(gate_dir))
    monkeypatch.delenv("PI_CC_EXTENSION", raising=False)
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {
            **hosts.PROFILES["pi"],
            "binary": str(fake_bin),
            "mcp": False,
            "bridge": str(bridge_dir),
            "bridge_rev": BRIDGE_REV,
            "extensions": [],
        },
    )
    return home, reg_dir, log_file, gate_dir


def make_test_daemon(home: Path, lane_id: str = "lane-pi") -> Daemon:
    async def fake_judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "judge.answered", effect.data["about"], {"question": "route", "lane": lane_id}

    async def fake_title(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "titled", effect.data["about"], {"title": "pi lane"}

    async def fake_noop(id: str, effect: Effect, state: State) -> None:
        return None

    table = dict(EXECUTORS) | {"judge": fake_judge, "title": fake_title, "react": fake_noop, "publish": fake_noop}
    return Daemon(Log(home / "log.db"), table, time.time)


async def cleanup_daemon(d: Daemon, home: Path, lane_id: str = "lane-pi") -> None:
    pending = list(d.running)
    for t in pending:
        t.cancel()
    if d.timer:
        d.timer.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    meta = pi.read_meta(home, lane_id)
    reg = pi.read_registry(meta.get("session")) if meta.get("session") else None
    await pi.terminate_resident(reg, meta)
    d.log.db.close()


def test_translator_steps_pricing_and_scoped_spend(tmp_path: Path) -> None:
    stream = tmp_path / "run-1.jsonl"
    lines = [
        {"type": "ccu.start", "driver": "pi", "host": "local", "model": "claude-haiku-5-5", "session": "sid-1"},
        {"type": "session", "id": "sid-1"},
        {"type": "agent_start"},
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "model": "claude-haiku-5-5",
                "responseId": "m1",
                "stopReason": "toolUse",
                "content": [
                    {"type": "text", "text": "reading file"},
                    {
                        "type": "toolCall",
                        "id": "c1",
                        "name": "edit",
                        "arguments": {"path": "a.py", "edits": [{"oldText": "x = 1", "newText": "x = 2"}]},
                    },
                    {"type": "toolCall", "id": "c2", "name": "mcp__ccu__show", "arguments": {"subject": "lane-pi"}},
                ],
                "usage": {"input": 1000, "output": 200, "cacheRead": 5000, "cacheWrite": 400, "cacheWrite1h": 100},
            },
        },
        {
            "type": "message_end",
            "message": {
                "role": "toolResult",
                "toolCallId": "c1",
                "isError": False,
                "content": [{"type": "text", "text": "edited"}],
            },
        },
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "model": "claude-haiku-5-5",
                "responseId": "m2",
                "stopReason": "stop",
                "content": [{"type": "text", "text": "all set"}],
                "usage": {"input": 200, "output": 100, "cacheRead": 6000, "cacheWrite": 0},
            },
        },
        {"type": "agent_settled", "aborted": False},
        {"type": "ccu.exit", "code": 0},
    ]
    stream.write_text("\n".join(json.dumps(x) for x in lines) + "\n")

    info = run.inspect_stream(stream)
    r = Run(id="run-1", wait=OWNER, role="owner", about="lane-pi", lane="lane-pi")
    ended = run.ended_from(r, info, stream)
    assert ended is not None
    kind, rid, data = ended
    assert (kind, rid) == ("run.ended", "run-1")
    assert data["outcome"] == "ok"
    assert data["session"] == "sid-1"
    assert data["scoped"] is True
    assert data["result"] == "all set"
    p_haiku = hosts.PROFILES["prices"]["haiku"]
    want_usd = (
        1200 * p_haiku["input_tokens"]
        + 300 * p_haiku["output_tokens"]
        + 11000 * p_haiku["cache_read_input_tokens"]
        + 300 * p_haiku["ephemeral_5m_input_tokens"]
        + 100 * p_haiku["ephemeral_1h_input_tokens"]
    ) / 1e6
    assert data["dollars"] == pytest.approx(want_usd)
    assert data["tokens"]["claude-haiku-5-5/input"] == 1200
    assert data["tokens"]["claude-haiku-5-5/output"] == 300
    assert data["tokens"]["claude-haiku-5-5/cache_read"] == 11000
    assert data["context"] == 6200

    assert codex.dollars("gpt-6.3-astra", 1_000_000, 0, 0, 500_000) == pytest.approx(28.0)

    tr_err = pi.Translator("claude-haiku-5-5")
    err_msg = {
        "role": "assistant",
        "model": "claude-haiku-5-5",
        "stopReason": "error",
        "errorMessage": "boom",
        "content": [],
    }
    tr_err.translate({"type": "message_end", "message": err_msg})
    res_err = tr_err.translate({"type": "agent_settled", "aborted": False})
    assert res_err["is_error"] is True and res_err["subtype"] == "error" and res_err["result"] == "boom"

    sig = inspect.signature(pi.pi_argv)
    for removed in ("builtin_tools", "tools", "binary", "flags"):
        assert removed not in sig.parameters

    got_steps = run.steps(stream)["steps"]
    tools = [s["tool"] for s in got_steps]
    assert "Edit" in tools and "ccu: show" in tools
    edit_step = next(s for s in got_steps if s["tool"] == "Edit")
    assert edit_step["ok"] is True and "- x = 1" in edit_step["input"] and "+ x = 2" in edit_step["input"]


def test_agent_core_registry_and_liveness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    reg_dir = tmp_path / "sessions"
    reg_dir.mkdir()
    monkeypatch.setenv("AGENT_CORE_SESSIONS_DIR", str(reg_dir))
    assert pi.sessions_dir() == reg_dir

    sock_path = tmp_path / "deliver.sock"
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(str(sock_path))
    srv.listen(1)
    try:
        entry = {
            "v": 1,
            "id": "sess-abc",
            "harness": "pi",
            "pid": os.getpid(),
            "pid_started_ms": pi.pid_started_ms(os.getpid()),
            "cwd": str(tmp_path),
            "session_file": str(tmp_path / "sess.jsonl"),
            "deliver_socket": str(sock_path),
            "status": "idle",
        }
        p = pi.registry_path("sess-abc")
        pi.write_atomic(p, json.dumps(entry) + "\n", mode=0o600)
        assert stat.S_IMODE(p.stat().st_mode) == 0o600
        assert pi.read_registry("sess-abc") == entry
        assert pi.entry_alive(entry) is True
        assert pi.entry_alive(entry | {"pid": 999999}) is False
        pi.remove_stale_registry("sess-abc")
        assert pi.read_registry("sess-abc") == entry
        pi.write_atomic(p, json.dumps(entry | {"pid": 999999}) + "\n", mode=0o600)
        pi.remove_stale_registry("sess-abc")
        assert pi.read_registry("sess-abc") is None
        assert sock_path.exists()
    finally:
        srv.close()
        sock_path.unlink(missing_ok=True)


def test_defect_01_replay_independent_of_profiles(monkeypatch: pytest.MonkeyPatch) -> None:
    owner_pi = {**hosts.PROFILES["role"]["owner"], "model": "pi:haiku"}
    owner_cc = {**hosts.PROFILES["role"]["owner"], "model": "opus"}

    monkeypatch.setitem(hosts.PROFILES["role"], "owner", owner_pi)
    s = State()
    s, _ = step(s, 1, "lane.asked", "lane-prof", {"text": "hello"})
    r1_id = s["lane-prof"].run
    assert r1_id is not None
    started_pi = {"stream": "/tmp/p.jsonl", "pid": 77, "host": "local", "session": "sid-p", "driver": pi.DRIVER}
    s, _ = step(s, 2, "run.started", r1_id, started_pi)

    monkeypatch.setitem(hosts.PROFILES["role"], "owner", owner_cc)
    assert reduce.resident_lane(s["lane-prof"], s[r1_id]) is True
    s, _ = step(s, 3, "owner.said", "C1/3.0", {"text": "steer after profile flip", "channel": "C1"})
    s, effs = step(s, 4, "judge.answered", "ask-3", {"question": "route", "lane": "lane-prof"})
    assert not any(r.role == "side" for r in s.of(Run))
    assert any(e.kind == "run.steer" and e.data["mode"] == "steer" for e in effs)

    s2 = State()
    s2, _ = step(s2, 1, "lane.asked", "lane-cc", {"text": "hello"})
    rc_id = s2["lane-cc"].run
    assert rc_id is not None
    started_cc = {"stream": "/tmp/cc.jsonl", "pid": 88, "host": "local", "driver": "claude"}
    s2, _ = step(s2, 2, "run.started", rc_id, started_cc)
    monkeypatch.setitem(hosts.PROFILES["role"], "owner", owner_pi)
    assert reduce.resident_lane(s2["lane-cc"], s2[rc_id]) is False
    s2, _ = step(s2, 3, "owner.said", "C1/3.0", {"text": "side on claude lane", "channel": "C1"})
    s2, effs2 = step(s2, 4, "judge.answered", "ask-3", {"question": "route", "lane": "lane-cc"})
    assert any(r.role == "side" for r in s2.of(Run))
    assert not any(e.kind == "run.steer" for e in effs2)


def test_defect_03_contiguous_read_prefix_only() -> None:
    s = setup_pi_lane()
    s, _ = step(s, 2, "lane.asked", "lane-pi", {"text": "start"})
    r1_id = s["lane-pi"].run
    assert r1_id is not None
    started = {"stream": "/tmp/r1.jsonl", "pid": 42, "host": "local", "session": "sid-1", "driver": pi.DRIVER}
    s, _ = step(s, 3, "run.started", r1_id, started)
    s, _ = step(s, 4, "cci.record", "cci:ccu", {"seq": 1, "to": ["lane-pi"], "text": "msg 1"})
    s, _ = step(s, 5, "cci.record", "cci:ccu", {"seq": 2, "to": ["lane-pi"], "text": "msg 2"})
    s, _ = step(s, 6, "cci.record", "cci:ccu", {"seq": 3, "to": ["lane-pi"], "text": "msg 3"})
    assert s[r1_id].inbox == (4, 5, 6)
    assert s[r1_id].read == 0

    s, _ = step(s, 7, "run.alive", r1_id, {"consumed": [5, 6]})
    assert s[r1_id].read == 0

    s, _ = step(s, 8, "run.alive", r1_id, {"consumed": [4, 6]})
    assert s[r1_id].read == 1

    s, effs = step(s, 9, "run.ended", r1_id, {"outcome": "ok", "session": "sid-1", "consumed": [4, 5]})
    r2_id = s["lane-pi"].run
    assert r2_id is not None and r2_id != r1_id
    assert s[r1_id].read == 2
    assert any(e.kind == "run.start" and e.data["run"] == r2_id and e.data["events"] == [6] for e in effs)


def test_defect_12_pi_lane_model_only_overrides_owner() -> None:
    owner_prof = hosts.PROFILES["role"]["owner"]
    assert pi.is_pi("owner", owner_prof, "pi:haiku") is True
    assert pi.is_resident("owner", owner_prof, "pi:haiku") is True
    assert pi.resolve_model("owner", owner_prof, "pi:fable") == ("anthropic", "claude-fable-5-2")
    assert pi.resolve_model("owner", owner_prof, "pi:opus") == ("anthropic", "claude-opus-5-6")
    assert pi.resolve_model("owner", owner_prof, "pi:sonnet") == ("anthropic", "claude-sonnet-5-6")
    assert pi.resolve_model("owner", owner_prof, "pi:haiku") == ("anthropic", "claude-haiku-5-5")
    assert pi.resolve_model("owner", owner_prof, "pi:claude-sonnet-5-6") == ("anthropic", "claude-sonnet-5-6")

    for role in ("find", "operator", "research", "review", "side"):
        prof = hosts.PROFILES["role"][role]
        assert pi.is_pi(role, prof, "pi:haiku") is False
        assert pi.is_resident(role, prof, "pi:haiku") is False
        cmd, _ = run.command(role, None, True, None, "", root=True)
        assert not any(a == "--mode" for a in cmd)


def test_busy_claude_lane_still_forks_side() -> None:
    s = State()
    s, _ = step(s, 1, "lane.asked", "lane-cc", {"text": "event 1"})
    r1_id = s["lane-cc"].run
    assert r1_id is not None
    s, _ = step(s, 2, "run.started", r1_id, {"stream": "/tmp/cc.jsonl", "pid": 99, "host": "local", "driver": "claude"})
    s, _ = step(s, 3, "owner.said", "C1/3.0", {"text": "side question", "channel": "C1"})
    s, effs = step(s, 4, "judge.answered", "ask-3", {"question": "route", "lane": "lane-cc"})
    assert any(r.role == "side" for r in s.of(Run))
    assert not any(e.kind == "run.steer" for e in effs)


def test_current_run_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rf = tmp_path / "lane.run"
    rf.write_text("run-22\n")
    monkeypatch.setenv("CCU_RUN", "run-1")
    monkeypatch.setenv("CCU_RUN_FILE", str(rf))
    assert cli.current_run() == "run-22"
    rf.write_text("run-23\n")
    assert cli.current_run() == "run-23"


def test_defect_07_reducer_stop_during_first_startup() -> None:
    s = setup_pi_lane()
    s, _ = step(s, 2, "lane.asked", "lane-pi", {"text": "booting"})
    r1_id = s["lane-pi"].run
    assert r1_id is not None and s["lane-pi"].session is None
    s, effs = step(s, 3, "lane.stopped", "lane-pi", {"why": "cancelled during boot"})
    assert any(e.kind == "lane.stop" and e.data == {"lane": "lane-pi", "session": None} for e in effs)


@pytest.mark.anyio
async def test_resident_six_scenarios_and_defect_09_crash_spend(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "HOLD:run1 first event"})

        ready1 = await wait_until(lambda: (p := gate_dir / "run1.ready").is_file() and int(p.read_text()))
        r1 = await wait_until(
            lambda: (r := next((x for x in d.state.of(Run) if x.lane == lane_id), None)) and r.stream and r
        )
        assert r1.pid == ready1 and r1.driver == pi.DRIVER
        sid1 = r1.session
        assert sid1 is not None
        reg = pi.read_registry(sid1)
        assert reg is not None and reg["status"] == "busy" and reg["pid"] == ready1

        d.submit("owner.said", "C1/100.0", {"text": "mid-run steer", "channel": "C1"})
        await wait_until(lambda: d.state[r1.id].read >= 1)
        assert not any(r.role == "side" for r in d.state.of(Run))

        (gate_dir / "run1.go").write_text("go")
        await wait_until(lambda: not d.state[r1.id].open and d.state[lane_id].run is None)
        assert d.state[r1.id].outcome == "ok"
        assert d.state[r1.id].dollars > 0
        assert "steered=1" in (d.state[r1.id].result or "")
        assert d.state[lane_id].session == sid1

        d.submit("lane.asked", lane_id, {"text": "second event"})
        r2 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id != r1.id and not x.open), None)
        )
        assert r2.outcome == "ok" and r2.pid == r1.pid and r2.session == sid1 and r2.dollars > 0
        assert "hist=2" in (r2.result or "")
        assert len(run.steps(Path(r1.stream))["steps"]) >= 2
        assert len(run.steps(Path(r2.stream))["steps"]) >= 2
        shown = d.answer({"kind": "show", "subject": lane_id, "data": {}})
        assert shown["session"] == sid1
        summary = spend.summary(d.state, time.time())
        assert summary["dollars"] == pytest.approx(d.state[r1.id].dollars + d.state[r2.id].dollars)

        d.submit("lane.asked", lane_id, {"text": "CRASH:boom kill mid lane"})
        crash_pid = await wait_until(lambda: (p := gate_dir / "boom.ready").is_file() and int(p.read_text()))
        assert crash_pid == r1.pid
        r3 = await wait_until(
            lambda: next(
                (x for x in d.state.of(Run) if x.lane == lane_id and x.id not in (r1.id, r2.id) and x.stream), None
            )
        )
        os.kill(crash_pid, signal.SIGKILL)

        r4 = await wait_until(
            lambda: next(
                (x for x in d.state.of(Run) if x.lane == lane_id and x.id not in (r1.id, r2.id, r3.id) and not x.open),
                None,
            )
        )
        assert d.state[r3.id].outcome == "lost"
        assert d.state[r3.id].session == sid1
        assert d.state[r3.id].dollars > 0
        assert d.state[r3.id].tokens.get("claude-haiku-5-5/input", 0) == 100
        assert r4.outcome == "ok" and r4.pid != crash_pid and r4.session == sid1
        assert "resumed=True" in (r4.result or "")

        pending = list(d.running)
        for t in pending:
            t.cancel()
        if d.timer:
            d.timer.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        d.log.db.close()
        d2 = make_test_daemon(home)
        d = d2
        d2.submit("daemon.started", "daemon", {"following": [], "stopping": []})
        d2.submit("lane.asked", lane_id, {"text": "after daemon restart"})
        r5 = await wait_until(
            lambda: next(
                (
                    x
                    for x in d2.state.of(Run)
                    if x.lane == lane_id and x.id not in (r1.id, r2.id, r3.id, r4.id) and not x.open
                ),
                None,
            )
        )
        assert r5.outcome == "ok" and r5.pid == r4.pid and r5.session == sid1

        d2.submit("lane.stopped", lane_id, {"why": "test complete"})
        await wait_until(lambda: pi.read_registry(sid1) is None and not pi.pid_alive(r4.pid))
        assert d2.state[lane_id].session is None
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_defect_02_acked_unconsumed_steer_starts_new_prompt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "HOLD:drop1 DROP_STEER first"})
        await wait_until(lambda: (gate_dir / "drop1.ready").is_file())
        r1 = await wait_until(
            lambda: (r := next((x for x in d.state.of(Run) if x.lane == lane_id), None)) and r.stream and r
        )

        d.submit("owner.said", "C1/200.0", {"text": "racing steer", "channel": "C1"})
        await wait_until(
            lambda: (
                log_file.is_file()
                and any(
                    json.loads(ln).get("subject_id") == f"{r1.id}:inbox" for ln in log_file.read_text().splitlines()
                )
            )
        )
        (gate_dir / "drop1.go").write_text("go")

        r2 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id != r1.id and not x.open), None)
        )
        assert d.state[r1.id].outcome == "ok"
        assert d.state[r1.id].read == 0
        assert r2.outcome == "ok"
        assert r2.pid == r1.pid
        assert "hist=2" in (r2.result or "")
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_defect_04_replay_steer_dedup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "HOLD:dedup1 first"})
        await wait_until(lambda: (gate_dir / "dedup1.ready").is_file())
        r1 = await wait_until(
            lambda: (r := next((x for x in d.state.of(Run) if x.lane == lane_id), None)) and r.stream and r
        )

        d.submit("owner.said", "C1/300.0", {"text": "steer once", "channel": "C1"})
        await wait_until(lambda: d.state[r1.id].read >= 1)
        inbox_seq = d.state[r1.id].inbox[0]

        reg = pi.read_registry(r1.session)
        assert reg is not None
        dup_ack = await pi.deliver_message(
            reg["deliver_socket"],
            session_id=str(r1.session),
            subject_id=f"{r1.id}:inbox",
            seq=inbox_seq,
            content="replay",
            deliver_as="steer",
            event_type="steer",
        )
        assert dup_ack.get("ok") is True and dup_ack.get("duplicate") is True

        (gate_dir / "dedup1.go").write_text("go")
        await wait_until(lambda: not d.state[r1.id].open)
        assert "steered=1" in (d.state[r1.id].result or "")
        rows = [json.loads(ln) for ln in log_file.read_text().splitlines()]
        delivers = [x for x in rows if x.get("op") == "deliver" and x.get("subject_id") == f"{r1.id}:inbox"]
        assert len(delivers) == 2 and delivers[0]["dup"] is False and delivers[1]["dup"] is True
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_defect_05_06_idempotent_start_watermark_and_busy_reattach(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "HOLD:busy1 busy work"})
        pid1 = await wait_until(lambda: (p := gate_dir / "busy1.ready").is_file() and int(p.read_text()))
        r1 = await wait_until(
            lambda: (r := next((x for x in d.state.of(Run) if x.lane == lane_id), None)) and r.stream and r
        )
        reg = pi.read_registry(r1.session)
        assert reg is not None
        sock_ino = os.stat(reg["deliver_socket"]).st_ino

        stream = Path(r1.stream)
        head = run.header(stream)[0]
        assert head["read"] == 0
        assert pi.span_started(stream, r1.id) is True

        d.submit("cci.record", "cci:ccu", {"seq": 1, "to": [lane_id], "text": "arrived later"})
        await wait_until(lambda: d.state[r1.id].read >= 1)

        eff_id = stream.stem
        eff = Effect("run.start", {"run": r1.id, "role": "owner", "about": lane_id, "lane": lane_id, "events": [2]})
        kind, subj, started = await run.start(eff_id, eff, d.state)
        assert (kind, subj) == ("run.started", r1.id)
        assert started["pid"] == pid1
        assert started["read"] == 0
        assert os.stat(reg["deliver_socket"]).st_ino == sock_ino

        stream.unlink()
        kind2, subj2, started2 = await run.start(eff_id, eff, d.state)
        assert (kind2, subj2) == ("run.started", r1.id)
        assert started2["pid"] == pid1
        assert os.stat(reg["deliver_socket"]).st_ino == sock_ino

        empty_stream = tmp_path / "unaccepted.jsonl"
        empty_res = tmp_path / "empty_res.jsonl"
        empty_res.write_text(json.dumps({"type": "session", "id": "s-x"}) + "\n")
        empty_head = {
            "type": "ccu.start",
            "driver": pi.DRIVER,
            "run": "run-x",
            "resident": str(empty_res),
            "offset": 0,
            "read": 1,
        }
        empty_stream.write_text(json.dumps(empty_head) + "\n")
        assert pi.span_started(empty_stream, "run-x") is False

        (gate_dir / "busy1.go").write_text("go")
        await wait_until(lambda: not d.state[r1.id].open)
        assert d.state[r1.id].outcome == "ok"
        turns = [json.loads(ln) for ln in log_file.read_text().splitlines() if json.loads(ln).get("op") == "turn"]
        assert len(turns) == 1
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_defect_07_stop_during_first_startup_no_orphan(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _, _, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_PI_HOLD_BOOT", "boot1")
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "first boot"})
        boot_pid = await wait_until(lambda: (p := gate_dir / "boot1.boot").is_file() and int(p.read_text()))

        d.submit("lane.stopped", lane_id, {"why": "stop during boot"})
        await wait_until(lambda: not pi.pid_alive(boot_pid) and d.state[lane_id].run is None)
        assert pi.read_meta(home, lane_id) == {}
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_defect_08_failed_launch_no_fd_or_process_leak(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_PI_EXIT_EARLY", "2")
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    fd_dir = Path("/dev/fd")
    before_fds = len(list(fd_dir.iterdir())) if fd_dir.is_dir() else 0
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "fail on boot"})
        await wait_until(
            lambda: (
                d.state[lane_id].run is None
                and not d.running
                and (runs := [x for x in d.state.of(Run) if x.lane == lane_id])
                and all(not x.open for x in runs)
            )
        )
        runs = [x for x in d.state.of(Run) if x.lane == lane_id]
        assert len(runs) == 2
        assert all(r.outcome == "unstarted" and "injected early boot failure" in (r.result or "") for r in runs)
        assert pi.read_meta(home, lane_id) == {}
        pi_dir = home / "pi"
        assert not list(pi_dir.glob("*.in"))
        assert not list(pi_dir.glob("*.sys.md"))
        if fd_dir.is_dir():
            assert len(list(fd_dir.iterdir())) <= before_fds + 4
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_defect_10_large_prompt_and_ack_over_64kib(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        big_text = "ECHO_LEN BIG_ACK " + ("X" * 90000)
        d.submit("lane.asked", lane_id, {"text": big_text})
        r1 = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and not x.open), None))
        assert r1.outcome == "ok"
        assert "len=" in (r1.result or "")
        length = int((r1.result or "").split("len=", 1)[1].split()[0])
        assert length > 90000
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_defect_11_idle_resident_replaces_on_config_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META first"})
        r1 = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and not x.open), None))
        assert r1.outcome == "ok"
        assert "model=claude-haiku-5-5" in (r1.result or "")
        pid1, sid1 = r1.pid, r1.session

        d.submit("lane.configured", lane_id, {"model": "pi:claude-sonnet-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META second"})
        r2 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id != r1.id and not x.open), None)
        )
        assert r2.outcome == "ok"
        assert r2.pid != pid1
        assert not pi.pid_alive(pid1)
        assert r2.session == sid1
        assert "model=claude-sonnet-5-5" in (r2.result or "")
        assert "resumed=True" in (r2.result or "")

        pid2 = r2.pid
        monkeypatch.setitem(hosts.PROFILES["role"], "owner", {**hosts.PROFILES["role"]["owner"], "effort": "low"})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META third"})
        r3 = await wait_until(
            lambda: next(
                (x for x in d.state.of(Run) if x.lane == lane_id and x.id not in (r1.id, r2.id) and not x.open), None
            )
        )
        assert r3.outcome == "ok"
        assert r3.pid != pid2
        assert not pi.pid_alive(pid2)
        assert r3.session == sid1
        assert "think=low" in (r3.result or "")

        pid3 = r3.pid
        pi_env = {**hosts.PROFILES["pi"]["env"], "PI_CC_PERMISSION_MODE": "default"}
        monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "env": pi_env})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META fourth"})
        r4 = await wait_until(
            lambda: next(
                (x for x in d.state.of(Run) if x.lane == lane_id and x.id not in (r1.id, r2.id, r3.id) and not x.open),
                None,
            )
        )
        assert r4.outcome == "ok"
        assert r4.pid != pid3
        assert not pi.pid_alive(pid3)
        assert r4.session == sid1

        pid4 = r4.pid
        bridge2 = make_bridge(tmp_path / "bridge-2")
        monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(bridge2)})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META fifth"})
        seen = (r1.id, r2.id, r3.id, r4.id)
        r5 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id not in seen and not x.open), None)
        )
        assert r5.outcome == "ok"
        assert r5.pid != pid4
        assert not pi.pid_alive(pid4)
        assert r5.session == sid1
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_defect_03_live_steer_stops_at_failed_delivery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "HOLD:failseq first"})
        await wait_until(lambda: (gate_dir / "failseq.ready").is_file())
        r1 = await wait_until(
            lambda: (r := next((x for x in d.state.of(Run) if x.lane == lane_id), None)) and r.stream and r
        )
        fail_seq = d.state.seq + 1
        (gate_dir / "fail_seqs.txt").write_text(str(fail_seq))
        s1 = d.submit("cci.record", "cci:ccu", {"seq": 1, "to": [lane_id], "text": "fail me"})
        assert s1.seq == fail_seq
        s2 = d.submit("cci.record", "cci:ccu", {"seq": 2, "to": [lane_id], "text": "after failure"})
        await wait_until(
            lambda: (
                log_file.is_file()
                and sum(
                    1
                    for ln in log_file.read_text().splitlines()
                    if (row := json.loads(ln)).get("op") == "deliver_fail" and row.get("seq") == fail_seq
                )
                >= 2
                and not ((lk := run.STEERING.get(r1.id)) and lk.locked())
            )
        )
        assert d.state[r1.id].read == 0
        (gate_dir / "failseq.go").write_text("go")
        r2 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id != r1.id and not x.open), None)
        )
        assert d.state[r1.id].read == 0
        assert r2.outcome == "ok"
        assert "hist=2" in (r2.result or "")
        rows = [json.loads(ln) for ln in log_file.read_text().splitlines() if json.loads(ln).get("op") == "deliver"]
        assert not any(x.get("subject_id") == f"{r1.id}:inbox" and x.get("seq") == s2.seq for x in rows)
    finally:
        await cleanup_daemon(d, home, lane_id)


def test_pi_extensions_defaults_and_non_local_schemes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PI_CC_EXTENSION", raising=False)
    pi_cfg = hosts.PROFILES["pi"]
    assert pi_cfg["extensions"] == ["builtin:tool-search"]
    assert "bridge" not in pi_cfg and "bridge_rev" not in pi_cfg and "install" not in pi_cfg

    bridge = make_bridge(tmp_path / "pi-bridge")
    base = {**pi_cfg, "bridge": str(bridge), "bridge_rev": BRIDGE_REV}
    monkeypatch.setitem(hosts.PROFILES, "pi", base)
    assert pi.resolve_extensions({}) == (str(bridge), "builtin:tool-search")
    assert pi.resolve_extensions({"pi_extensions": []}) == (str(bridge),)

    monkeypatch.setitem(hosts.PROFILES, "pi", {**base, "extensions": []})
    assert pi.resolve_extensions({}) == (str(bridge),)
    monkeypatch.setitem(hosts.PROFILES, "pi", base)

    mixed = {
        "pi_extensions": [
            "builtin:tool-search",
            "https://example.com/ext.ts",
            "npm:@scope/ext@1.0.0",
            "git:github.com/org/repo@abc",
            "~/local-ext",
        ]
    }
    assert pi.resolve_extensions(mixed) == (
        str(bridge),
        "builtin:tool-search",
        "https://example.com/ext.ts",
        "npm:@scope/ext@1.0.0",
        "git:github.com/org/repo@abc",
        str(Path("~/local-ext").expanduser()),
    )

    monkeypatch.setenv("PI_CC_EXTENSION", "builtin:tool-search")
    assert pi.resolve_extensions({}) == (str(bridge), "builtin:tool-search")
    monkeypatch.setenv("PI_CC_EXTENSION", "builtin:extra")
    assert pi.resolve_extensions({}) == (str(bridge), "builtin:tool-search", "builtin:extra")
    monkeypatch.delenv("PI_CC_EXTENSION", raising=False)

    cmd, _ = run.command("owner", None, True, "pi:haiku", "", root=True)
    pairs = [(cmd[i], cmd[i + 1]) for i in range(len(cmd) - 1) if cmd[i] == "-e"]
    assert ("-e", str(bridge)) in pairs
    assert ("-e", "builtin:tool-search") in pairs


@pytest.mark.anyio
async def test_resident_and_oneshot_pi_lanes_pass_extensions_and_copy_tool_daemons(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)
    daemons_body = json.dumps({"daemons": {"ccx": {"exposure": "direct"}, "cci": {"exposure": "deferred"}}}) + "\n"
    bridge = make_bridge(tmp_path / "pi-bridge", daemons=daemons_body)
    (bridge / "packages" / "pi-cc" / "config" / "settings.json").write_text('{"packages": ["npm:other@1.0.0"]}\n')
    opt_ext = make_bridge(tmp_path / "opt-ext", daemons='{"daemons": {"wrong": {}}}\n', entry=False)
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {**hosts.PROFILES["pi"], "bridge": str(bridge), "extensions": ["builtin:tool-search", str(opt_ext)]},
    )
    find_pi = {**hosts.PROFILES["role"]["find"], "model": "pi:claude-haiku-5-5", "pi_extensions": []}
    monkeypatch.setitem(hosts.PROFILES["role"], "find", find_pi)

    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("owner.said", "C1/1.0", {"text": "start resident", "channel": "C1"})
        r_res = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and not x.open), None))
        assert r_res.outcome == "ok" and r_res.driver == pi.DRIVER

        ask_id = next(a.id for a in d.state.of(Ask))
        d.submit("task", ask_id, {"brief": "oneshot check", "role": "find"})
        r_one = await wait_until(lambda: next((x for x in d.state.of(Run) if x.role == "find" and not x.open), None))
        assert r_one.outcome == "ok" and r_one.driver == pi.DRIVER
        assert "oneshot ok" in (r_one.result or "")

        launches = [row for ln in log_file.read_text().splitlines() if (row := json.loads(ln)).get("op") == "launch"]
        by_mode = {row["mode"]: row for row in launches}
        assert set(by_mode) == {"rpc", "json"}
        assert by_mode["rpc"]["exts"] == [str(bridge), "builtin:tool-search", str(opt_ext)]
        assert by_mode["json"]["exts"] == [str(bridge)]
        for mode in ("rpc", "json"):
            row = by_mode[mode]
            assert row["permission_mode"] == "bypassPermissions"
            assert row["argv"].index("--no-extensions") < row["argv"].index("-e")
            agent_dir = Path(row["agent_dir"])
            assert (agent_dir / "tool-daemons.json").read_text() == daemons_body
            assert "other" not in (agent_dir / "settings.json").read_text()
            for fname in ("settings.json", "tool-daemons.json"):
                assert stat.S_IMODE((agent_dir / fname).stat().st_mode) == 0o600
    finally:
        await cleanup_daemon(d, home, lane_id)

    plain_bridge = make_bridge(tmp_path / "plain-bridge")
    monkeypatch.setitem(
        hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(plain_bridge), "extensions": [str(opt_ext)]}
    )
    agent_dir, _ = pi.prepare_home(home / "pi", "owner", {}, ())
    assert not (agent_dir / "tool-daemons.json").exists()


@pytest.mark.anyio
async def test_oneshot_pi_follow_and_inspect_wait_for_head_and_exit(tmp_path: Path) -> None:
    stream = tmp_path / "oneshot.jsonl"
    head = {"type": "ccu.start", "host": "local", "driver": pi.DRIVER}
    settled = [
        head,
        {"type": "session", "id": "sid-oneshot"},
        {"type": "agent_start"},
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "model": "claude-haiku-5-5",
                "responseId": "r1",
                "stopReason": "stop",
                "content": [{"type": "text", "text": "done work"}],
                "usage": {"input": 100, "output": 20, "cacheRead": 0, "cacheWrite": 0},
            },
        },
        {"type": "agent_end"},
        {"type": "agent_settled", "aborted": False},
    ]
    stream.write_text("".join(json.dumps(ev) + "\n" for ev in settled))
    info = run.inspect_stream(stream)
    assert info[2] is not None and info[3] is None

    r = Run(id="run-1", wait=None, role="find", about="task-1", stream=str(stream), driver=pi.DRIVER)
    task = asyncio.create_task(run.LOCAL_HOST.follow(r, stream, head, 0, State().put(r)))
    await asyncio.sleep(0.05)
    assert not task.done()
    with stream.open("a") as out:
        out.write(json.dumps({"type": "ccu.head", "head": "abc123def"}) + "\n")
        out.write(json.dumps({"type": "ccu.exit", "code": 0}) + "\n")
    outcome = await asyncio.wait_for(task, 2.0)
    assert outcome is not None
    kind, subject, data = outcome
    assert (kind, subject, data["outcome"], data["head"], data["result"], data["session"]) == (
        "run.ended",
        "run-1",
        "ok",
        "abc123def",
        "done work",
        "sid-oneshot",
    )
    assert data["scoped"] is True and data["dollars"] > 0

    crash = tmp_path / "crash.jsonl"
    crash.write_text("".join(json.dumps(ev) + "\n" for ev in settled[:4]))
    c_info = run.inspect_stream(crash)
    _, _, c_data = await run.LOCAL_HOST.missing(r, crash, c_info, "1.0", 99999, State().put(r))
    assert c_data["outcome"] == "lost" and c_data["scoped"] is True and c_data["dollars"] > 0


@pytest.mark.anyio
async def test_missing_or_invalid_pi_bridge_fails_closed_without_home_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)
    fake_home = tmp_path / "fakehome"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    install_cmd = f"pi install {fake_home}/secret-bridge"
    find_pi = {**hosts.PROFILES["role"]["find"], "model": "pi:claude-haiku-5-5"}
    monkeypatch.setitem(hosts.PROFILES["role"], "find", find_pi)

    no_bridge = {k: v for k, v in hosts.PROFILES["pi"].items() if k not in ("bridge", "bridge_rev", "install")}
    monkeypatch.setitem(hosts.PROFILES, "pi", no_bridge)
    with pytest.raises(FileNotFoundError) as exc_plain:
        pi.prepare_home(home / "pi", "owner", {}, ())
    assert str(exc_plain.value) == "missing [pi].bridge setting"

    monkeypatch.setitem(hosts.PROFILES, "pi", {**no_bridge, "install": install_cmd})
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "fail on missing bridge"})
        await wait_until(
            lambda: (
                d.state[lane_id].run is None
                and not d.running
                and (runs := [x for x in d.state.of(Run) if x.lane == lane_id])
                and all(not x.open for x in runs)
            )
        )
        runs = [x for x in d.state.of(Run) if x.lane == lane_id]
        assert runs and all(
            r.outcome == "unstarted"
            and "missing [pi].bridge setting" in (r.result or "")
            and install_cmd not in (r.result or "")
            and str(fake_home) not in (r.result or "")
            for r in runs
        )
        assert not log_file.exists()
    finally:
        await cleanup_daemon(d, home, lane_id)

    bad_dir = fake_home / "bad-bridge"
    bad_dir.mkdir()
    monkeypatch.setitem(hosts.PROFILES, "pi", {**no_bridge, "bridge": str(bad_dir), "install": install_cmd})
    with pytest.raises(FileNotFoundError) as exc_bad:
        pi.prepare_home(home / "pi", "owner", {}, ())
    msg = str(exc_bad.value)
    assert msg == f"invalid [pi].bridge ~/bad-bridge (missing {pi.BRIDGE_ENTRY})"
    assert str(fake_home) not in msg and install_cmd not in msg

    s = State()
    s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "lookup", "channel": "C1"})
    s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": lane_id})
    s, effs = step(s, 3, "task", "ask-1", {"brief": "oneshot bad bridge", "role": "find"})
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == "find")
    kind, _, data = await run.start("3.0", eff, s)
    assert kind == "run.ended" and data["outcome"] == "unstarted"
    assert f"invalid [pi].bridge ~/bad-bridge (missing {pi.BRIDGE_ENTRY})" in data["result"]
    assert str(fake_home) not in data["result"] and install_cmd not in data["result"]
    assert not log_file.exists()

    found_rev = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    want_rev = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    good_dir = make_bridge(fake_home / "good-bridge", rev=found_rev)
    monkeypatch.setitem(hosts.PROFILES, "pi", {**no_bridge, "bridge": str(good_dir), "install": install_cmd})
    with pytest.raises(FileNotFoundError) as exc_unset:
        pi.prepare_home(home / "pi", "owner", {}, ())
    assert str(exc_unset.value) == "[pi].bridge_rev is required and must be a 40-character commit sha"
    kind_u, _, data_u = await run.start("3.1", eff, s)
    assert kind_u == "run.ended" and data_u["outcome"] == "unstarted"
    assert "[pi].bridge_rev is required and must be a 40-character commit sha" in data_u["result"]
    assert install_cmd not in data_u["result"] and str(fake_home) not in data_u["result"]

    mismatch_cfg = {**no_bridge, "bridge": str(good_dir), "bridge_rev": want_rev, "install": install_cmd}
    monkeypatch.setitem(hosts.PROFILES, "pi", mismatch_cfg)
    with pytest.raises(FileNotFoundError) as exc_rev:
        pi.prepare_home(home / "pi", "owner", {}, ())
    rev_msg = str(exc_rev.value)
    assert rev_msg == "[pi].bridge HEAD does not match [pi].bridge_rev"
    assert found_rev not in rev_msg and str(fake_home) not in rev_msg and install_cmd not in rev_msg
    kind_m, _, data_m = await run.start("3.2", eff, s)
    assert kind_m == "run.ended" and data_m["outcome"] == "unstarted"
    assert "[pi].bridge HEAD does not match [pi].bridge_rev" in data_m["result"]
    assert found_rev not in data_m["result"] and str(fake_home) not in data_m["result"]
    assert install_cmd not in data_m["result"]

    s_res = setup_pi_lane()
    s_res, effs_res = step(s_res, 2, "lane.asked", lane_id, {"text": "resident mismatched rev"})
    eff_res = next(e for e in effs_res if e.kind == "run.start" and e.data["role"] == "owner")
    kind_r, _, data_r = await run.start("2.0", eff_res, s_res)
    assert kind_r == "run.ended" and data_r["outcome"] == "unstarted"
    assert "[pi].bridge HEAD does not match [pi].bridge_rev" in data_r["result"]
    assert found_rev not in data_r["result"] and str(fake_home) not in data_r["result"]
    assert install_cmd not in data_r["result"]

    sym_dir = make_bridge(fake_home / "sym-bridge", rev="ref: refs/heads/main")
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {**no_bridge, "bridge": str(sym_dir), "bridge_rev": "ref: refs/heads/main", "install": install_cmd},
    )
    with pytest.raises(FileNotFoundError) as exc_sym_rev:
        pi.prepare_home(home / "pi", "owner", {}, ())
    assert str(exc_sym_rev.value) == "[pi].bridge_rev is required and must be a 40-character commit sha"

    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {**no_bridge, "bridge": str(sym_dir), "bridge_rev": want_rev, "install": install_cmd},
    )
    with pytest.raises(FileNotFoundError) as exc_sym_head:
        pi.prepare_home(home / "pi", "owner", {}, ())
    assert str(exc_sym_head.value) == "[pi].bridge HEAD does not match [pi].bridge_rev"

    no_git = make_bridge(fake_home / "no-git-bridge", rev=None)
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {**no_bridge, "bridge": str(no_git), "bridge_rev": "<missing>", "install": install_cmd},
    )
    with pytest.raises(FileNotFoundError) as exc_sentinel:
        pi.prepare_home(home / "pi", "owner", {}, ())
    assert str(exc_sentinel.value) == "[pi].bridge_rev is required and must be a 40-character commit sha"

    monkeypatch.setitem(hosts.PROFILES, "pi", {**mismatch_cfg, "bridge": str(no_git)})
    with pytest.raises(FileNotFoundError) as exc_nogit:
        pi.prepare_home(home / "pi", "owner", {}, ())
    nogit_msg = str(exc_nogit.value)
    assert nogit_msg == "[pi].bridge is not a git checkout"
    assert str(fake_home) not in nogit_msg and install_cmd not in nogit_msg

    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {**no_bridge, "bridge": str(good_dir), "bridge_rev": found_rev, "install": install_cmd},
    )
    assert pi.resolve_extensions({}) == (str(good_dir),)
    with pytest.raises(FileNotFoundError) as exc_opt:
        pi.prepare_home(home / "pi", "owner", {"pi_extensions": [str(fake_home / "missing-ext")]}, ())
    assert str(exc_opt.value) == "missing pi extension ~/missing-ext"
    assert str(fake_home) not in str(exc_opt.value) and install_cmd not in str(exc_opt.value)

    head_file = good_dir / ".git" / "HEAD"
    head_file.chmod(0o000)
    try:
        with pytest.raises(FileNotFoundError) as exc_unreadable:
            pi.prepare_home(home / "pi", "owner", {}, ())
        assert str(exc_unreadable.value) == "[pi].bridge HEAD is unreadable"
        kind_un, _, data_un = await run.start("3.3", eff, s)
        assert kind_un == "run.ended" and data_un["outcome"] == "unstarted"
        assert data_un["result"] == "FileNotFoundError: [pi].bridge HEAD is unreadable"
        assert str(fake_home) not in data_un["result"] and install_cmd not in data_un["result"]
    finally:
        head_file.chmod(0o644)

    assert not log_file.exists()


@pytest.mark.anyio
async def test_relative_bridge_refused_and_absolute_bridge_reaches_argv_from_different_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)
    daemon_cwd = tmp_path / "daemon-cwd"
    daemons_body = '{"daemons": {"ccx": {"exposure": "direct"}}}\n'
    abs_bridge = make_bridge(daemon_cwd / "vendor" / "bridge", daemons=daemons_body)
    monkeypatch.chdir(daemon_cwd)
    find_pi = {**hosts.PROFILES["role"]["find"], "model": "pi:claude-haiku-5-5", "pi_extensions": []}
    monkeypatch.setitem(hosts.PROFILES["role"], "find", find_pi)

    monkeypatch.setitem(
        hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": "vendor/bridge", "bridge_rev": BRIDGE_REV}
    )
    with pytest.raises(FileNotFoundError) as exc_rel:
        pi.resolve_extensions({})
    assert str(exc_rel.value) == "[pi].bridge must be an absolute path"

    s = State()
    s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "lookup", "channel": "C1"})
    s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-pi"})
    s, effs = step(s, 3, "task", "ask-1", {"brief": "relative bridge", "role": "find"})
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == "find")
    kind, _, data = await run.start("3.0", eff, s)
    assert kind == "run.ended" and data["outcome"] == "unstarted"
    assert "[pi].bridge must be an absolute path" in data["result"]
    assert not log_file.exists()

    monkeypatch.setitem(
        hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(abs_bridge), "bridge_rev": BRIDGE_REV}
    )
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("owner.said", "C1/1.0", {"text": "start resident", "channel": "C1"})
        r_res = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and not x.open), None))
        assert r_res.outcome == "ok"

        ask_id = next(a.id for a in d.state.of(Ask))
        d.submit("task", ask_id, {"brief": "absolute bridge check", "role": "find"})
        r_one = await wait_until(lambda: next((x for x in d.state.of(Run) if x.role == "find" and not x.open), None))
        assert r_one.outcome == "ok"

        launches = [row for ln in log_file.read_text().splitlines() if (row := json.loads(ln)).get("op") == "launch"]
        by_mode = {row["mode"]: row for row in launches}
        assert set(by_mode) == {"rpc", "json"}
        for mode in ("rpc", "json"):
            row = by_mode[mode]
            argv = row["argv"]
            assert Path(row["cwd"]).resolve() != daemon_cwd.resolve()
            assert row["exts"] == [str(abs_bridge)]
            pairs = [(argv[i], argv[i + 1]) for i in range(len(argv) - 1) if argv[i] == "-e"]
            assert ("-e", str(abs_bridge)) in pairs
            assert (Path(row["agent_dir"]) / "tool-daemons.json").read_text() == daemons_body
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_resident_relaunches_on_config_fingerprint_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    bridge = Path(hosts.PROFILES["pi"]["bridge"])
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META first"})
        r1 = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and not x.open), None))
        assert r1.outcome == "ok"
        pid1, sid1 = r1.pid, r1.session
        assert pi.pid_alive(pid1)
        reg1 = pi.read_registry(sid1)
        assert reg1 is not None and (await pi.health_ping(reg1["deliver_socket"])).get("ok") is True
        fp1 = pi.read_meta(home, lane_id)["config"]

        new_rev = "2222222222222222222222222222222222222222"
        (bridge / ".git" / "HEAD").write_text(f"{new_rev}\n")
        monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge_rev": new_rev})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META second"})
        r2 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id != r1.id and not x.open), None)
        )
        assert r2.outcome == "ok" and r2.pid != pid1 and r2.session == sid1
        assert not pi.pid_alive(pid1)
        assert "resumed=True" in (r2.result or "")
        assert pi.read_meta(home, lane_id)["config"] != fp1

        pid2 = r2.pid
        assert pi.pid_alive(pid2)
        pi.write_meta(home, lane_id, pi.read_meta(home, lane_id) | {"config": "stale-fingerprint"})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META third"})
        r3 = await wait_until(
            lambda: next(
                (x for x in d.state.of(Run) if x.lane == lane_id and x.id not in (r1.id, r2.id) and not x.open), None
            )
        )
        assert r3.outcome == "ok" and r3.pid != pid2 and r3.session == sid1
        assert not pi.pid_alive(pid2)
    finally:
        await cleanup_daemon(d, home, lane_id)


def test_tilde_bridge_expands_once_and_reports_home_relative(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    user_home = tmp_path / "user-home"
    monkeypatch.setenv("HOME", str(user_home))
    bridge = make_bridge(user_home / ".pi" / "bridge")
    monkeypatch.setitem(
        hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": "~/.pi/bridge", "bridge_rev": BRIDGE_REV}
    )
    assert pi.resolve_extensions({"pi_extensions": []}) == (str(bridge),)
    (bridge / pi.BRIDGE_ENTRY).unlink()
    with pytest.raises(FileNotFoundError) as exc:
        pi.resolve_extensions({})
    assert "~/.pi/bridge" in str(exc.value) and str(user_home) not in str(exc.value)


def test_prepare_home_replaces_symlinked_destinations_without_following(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    daemons_body = '{"daemons": {"ccx": {"exposure": "direct"}}}\n'
    bridge = make_bridge(tmp_path / "pi-bridge", daemons=daemons_body)
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(bridge), "mcp": True})

    agent_dir = home / "pi" / "agents" / "owner"
    agent_dir.mkdir(parents=True)
    victims: dict[str, Path] = {}
    for fname in ("settings.json", "mcp.json", "tool-daemons.json"):
        victim = tmp_path / f"victim-{fname}"
        victim.write_text(f"sentinel-{fname}\n")
        victims[fname] = victim
        (agent_dir / fname).symlink_to(victim)

    pi.prepare_home(home / "pi", "owner", {}, ("show",))
    for fname, victim in victims.items():
        dst = agent_dir / fname
        assert not dst.is_symlink() and dst.is_file()
        assert stat.S_IMODE(dst.stat().st_mode) == 0o600
        assert victim.read_text() == f"sentinel-{fname}\n"

    dangling = tmp_path / "dangling-target"
    (agent_dir / "settings.json").unlink()
    (agent_dir / "settings.json").symlink_to(dangling)
    pi.prepare_home(home / "pi", "owner", {}, ("show",))
    assert not dangling.exists()
    assert not (agent_dir / "settings.json").is_symlink() and (agent_dir / "settings.json").is_file()
    assert stat.S_IMODE((agent_dir / "settings.json").stat().st_mode) == 0o600


def test_prepare_home_skips_ccu_mcp_when_native_daemon_registered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    tools_dir = tmp_path / "tools"
    tools_dir.mkdir()
    bridge = make_bridge(tmp_path / "b-exp", daemons='{"daemons": {"ccu": {"exposure": "direct"}}}\n')
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(bridge), "mcp": True})

    agent_dir, _ = pi.prepare_home(home / "pi", "owner", {}, ("show",))
    assert pi.mcp_flags({}, bridge) == (True, True)
    assert list(json.loads((agent_dir / "mcp.json").read_text())["mcpServers"]) == ["ccu"]

    sock = tools_dir / "ccu.sock"
    sock.touch()
    assert pi.mcp_flags({}, bridge) == (False, False)
    pi.prepare_home(home / "pi", "owner", {}, ("show",))
    assert not (agent_dir / "mcp.json").exists()

    extra = {"mcp": {"search": {"url": "https://example.invalid"}}}
    assert pi.mcp_flags(extra, bridge) == (True, False)
    pi.prepare_home(home / "pi", "owner", extra, ("show",))
    assert list(json.loads((agent_dir / "mcp.json").read_text())["mcpServers"]) == ["search"]

    disabled = make_bridge(tmp_path / "b-off", daemons='{"daemons": {"ccu": {"enabled": false}}}\n')
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(disabled), "mcp": True})
    assert pi.mcp_flags({}, disabled) == (True, True)
    pi.prepare_home(home / "pi", "owner", {}, ("show",))
    assert list(json.loads((agent_dir / "mcp.json").read_text())["mcpServers"]) == ["ccu"]

    sock.unlink()
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(bridge), "mcp": True})
    ptr = tools_dir / "ccu.json"
    ptr.write_text(json.dumps({"v": 1, "name": "ccu", "socket": str(tmp_path / "short.sock")}))
    assert pi.mcp_flags({}, bridge) == (False, False)
    pi.prepare_home(home / "pi", "owner", {}, ("show",))
    assert not (agent_dir / "mcp.json").exists()

    ptr.unlink()
    explicit_cfg = json.dumps({"daemons": {"ccu": {"socket": str(tmp_path / "explicit.sock")}}}) + "\n"
    explicit = make_bridge(tmp_path / "b-sock", daemons=explicit_cfg)
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(explicit), "mcp": True})
    assert pi.mcp_flags({}, explicit) == (False, False)

    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "bridge": str(bridge), "mcp": True})
    monkeypatch.setenv("AGENT_CORE_TOOL_SOCKETS", f"ccu={tmp_path / 'env.sock'}")
    assert pi.mcp_flags({}, bridge) == (False, False)
    pi.prepare_home(home / "pi", "owner", {}, ("show",))
    assert not (agent_dir / "mcp.json").exists()


@pytest.mark.anyio
async def test_resident_relaunches_without_ccu_mcp_when_native_daemon_registers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)
    tools_dir = tmp_path / "tools"
    tools_dir.mkdir()
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "mcp": True})
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META before daemon"})
        r1 = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and not x.open), None))
        assert r1.outcome == "ok"
        launches1 = [row for ln in log_file.read_text().splitlines() if (row := json.loads(ln)).get("op") == "launch"]
        assert len(launches1) == 1
        assert "builtin:mcp" in launches1[0]["exts"]
        agent_dir = Path(launches1[0]["agent_dir"])
        assert list(json.loads((agent_dir / "mcp.json").read_text())["mcpServers"]) == ["ccu"]

        (tools_dir / "ccu.sock").touch()
        d.submit("lane.asked", lane_id, {"text": "ECHO_META after daemon"})
        r2 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id != r1.id and not x.open), None)
        )
        assert r2.outcome == "ok" and r2.pid != r1.pid and r2.session == r1.session
        assert "resumed=True" in (r2.result or "")
        launches2 = [row for ln in log_file.read_text().splitlines() if (row := json.loads(ln)).get("op") == "launch"]
        assert len(launches2) == 2
        assert "--no-mcp" in launches2[1]["argv"] and "builtin:mcp" not in launches2[1]["exts"]
        assert not (agent_dir / "mcp.json").exists()
    finally:
        await cleanup_daemon(d, home, lane_id)


def test_pi_role_host_and_model_placement_decisions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    setup_fake_env(tmp_path, monkeypatch)
    tools_dir = tmp_path / "tools"
    tools_dir.mkdir()
    (tools_dir / "ccu.sock").touch()
    monkeypatch.setenv("PI_CC_EXTENSION", str(tmp_path / "local-only-ext.ts"))
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {
            **hosts.PROFILES["pi"],
            "bridge": "~/.pi/box-bridge",
            "bridge_rev": BRIDGE_REV,
            "extensions": ["builtin:tool-search", "~/box-ext.ts"],
            "mcp": True,
        },
    )

    local_owner = hosts.PROFILES["role"]["owner"]
    remote_owner = {**local_owner, "host": "remote"}
    assert pi.is_pi("owner", local_owner, "pi:google/gemini-4-neon") is True
    assert pi.is_resident("owner", local_owner, "pi:google/gemini-4-neon") is True
    assert pi.is_pi("owner", remote_owner, "pi:google/gemini-4-neon") is True
    assert pi.is_resident("owner", remote_owner, "pi:google/gemini-4-neon") is False
    assert pi.resolve_model("owner", remote_owner, "pi:google/gemini-4-neon") == ("google", "gemini-4-neon")

    cases = (
        ({"host": "remote", "model": "pi:google/gemini-4-neon"}, ("google", "gemini-4-neon")),
        ({"host": "remote", "model": "pi:fable"}, ("anthropic", "claude-fable-5-2")),
        ({"host": "remote", "model": "pi:opus"}, ("anthropic", "claude-opus-5-6")),
        ({"host": "remote", "model": "pi:sonnet"}, ("anthropic", "claude-sonnet-5-6")),
        ({"host": "remote", "model": "pi:haiku"}, ("anthropic", "claude-haiku-5-5")),
        ({"host": "remote", "model": "pi:claude-opus-5-6"}, ("anthropic", "claude-opus-5-6")),
        ({"host": "remote", "model": "pi:anthropic/claude-opus-5-6"}, ("anthropic", "claude-opus-5-6")),
        ({"host": "remote", "model": "pi:openai/gpt-6.3-astra"}, ("openai", "gpt-6.3-astra")),
        ({"host": "remote", "driver": "pi", "model": "google/gemini-4-neon"}, ("google", "gemini-4-neon")),
        ({"host": "local", "model": "pi:google/gemini-4-neon"}, ("google", "gemini-4-neon")),
    )
    for prof, want in cases:
        assert pi.is_pi("builder", prof) is True
        assert pi.is_resident("builder", prof) is False
        assert pi.resolve_model("builder", prof) == want

    assert not {"AWS_PROFILE", "AWS_REGION"} & set(hosts.PROFILES["pi"]["env"])
    claude_builder = hosts.PROFILES["role"]["builder"]
    assert pi.is_pi("builder", claude_builder, "pi:google/gemini-4-neon") is False

    assert pi.resolve_binary(local=True) == hosts.PROFILES["pi"]["binary"]
    assert pi.resolve_binary(local=False) == "pi"
    assert pi.resolve_extensions({}, local=False) == ("~/.pi/box-bridge", "builtin:tool-search", "~/box-ext.ts")
    assert pi.mcp_flags({}, "~/.pi/box-bridge", local=True) == (False, False)
    assert pi.mcp_flags({}, "~/.pi/box-bridge", local=False) == (False, False)
    with_mcp = {"mcp": {"search": {"url": "https://example.invalid"}}}
    assert pi.mcp_flags(with_mcp, "~/.pi/box-bridge", local=False) == (True, False)
    assert pi.mcp_flags(with_mcp | {"pi_mcp": False}, "~/.pi/box-bridge", local=False) == (False, False)

    builder_pi = {**claude_builder, "model": "pi:google/gemini-4-neon"}
    monkeypatch.setitem(hosts.PROFILES["role"], "builder", builder_pi)
    cmd, lead = run.command("builder", "sess-9", False, None, "", root=True)
    assert lead and cmd[0] == "sh"
    tail = cmd[cmd.index("pi") :]
    assert tail[tail.index("--provider") + 1] == "google"
    assert tail[tail.index("--model") + 1] == "gemini-4-neon"
    assert tail[tail.index("--session") + 1] == "sess-9"
    assert "--no-mcp" in tail
    ext_pairs = [(tail[i], tail[i + 1]) for i in range(len(tail) - 1) if tail[i] == "-e"]
    assert ext_pairs == [
        ("-e", "~/.pi/box-bridge"),
        ("-e", "builtin:tool-search"),
        ("-e", "~/box-ext.ts"),
    ]

    for bad_cfg, want_msg in (
        ({k: v for k, v in hosts.PROFILES["pi"].items() if k != "bridge"}, "missing [pi].bridge setting"),
        ({**hosts.PROFILES["pi"], "bridge": "rel/bridge"}, "[pi].bridge must be an absolute path"),
        ({**hosts.PROFILES["pi"], "bridge_rev": "short"}, "[pi].bridge_rev is required and must be a 40-character"),
    ):
        monkeypatch.setitem(hosts.PROFILES, "pi", bad_cfg)
        with pytest.raises(FileNotFoundError) as exc:
            pi.resolve_extensions({}, local=False)
        assert want_msg in str(exc.value)

    monkeypatch.setitem(hosts.PROFILES["role"], "owner", remote_owner)
    lane = Lane(id="lane-r", wait=OWNER, channel="C1", model="pi:google/gemini-4-neon", driver=pi.DRIVER)
    assert reduce.resident_lane(lane) is False
    s = State()
    s, _ = step(s, 1, "lane.configured", "lane-r", {"model": "pi:google/gemini-4-neon", "channel": "C1"})
    s, _ = step(s, 2, "lane.asked", "lane-r", {"text": "booting"})
    s, effs = step(s, 3, "lane.stopped", "lane-r", {"why": "done"})
    assert not any(e.kind == "lane.stop" for e in effs)


def test_remote_prepare_home_writes_box_files_and_secrets_with_private_modes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    setup_fake_env(tmp_path, monkeypatch)
    mac_home = tmp_path / "mac-home"
    box_home = tmp_path / "box-home"
    daemons_body = '{"daemons": {"ccx": {"exposure": "direct"}}}\n'
    make_bridge(mac_home / ".pi" / "bridge", daemons=daemons_body)
    monkeypatch.setenv("HOME", str(mac_home))
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {
            **hosts.PROFILES["pi"],
            "bridge": "~/.pi/bridge",
            "bridge_rev": BRIDGE_REV,
            "extensions": ["builtin:tool-search", "~/.pi/extra.ts"],
            "mcp": True,
        },
    )

    pi_home = box_home / ".local" / "state" / "cc-unichat" / "pi"
    agent_dir = pi_home / "agents" / "builder"
    agent_dir.mkdir(parents=True)
    victim = tmp_path / "victim.json"
    victim.write_text("untouched\n")
    (agent_dir / "settings.json").symlink_to(victim)

    env_path = tmp_path / "shm" / "ccu-3-0.env"
    profile = {"mcp": {"search": {"type": "http", "url": "https://example.invalid"}}}
    payload = pi.remote_prepare(
        "builder",
        profile,
        secrets={"ANTHROPIC_API_KEY": "a'b$c d"},
        env_file=str(env_path),
    )
    assert set(payload) == {"home", "role", "extensions", "files", "env_file", "env_body"}

    def run_prep(body: dict[str, Any]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-c", pi.REMOTE_PREP],
            input=json.dumps(body),
            capture_output=True,
            text=True,
            env=os.environ | {"HOME": str(box_home)},
            timeout=15,
        )

    res = run_prep(payload)
    assert res.returncode == 0, res.stderr
    assert json.loads(res.stdout) == {
        "agent_dir": str(agent_dir),
        "sess_dir": str(pi_home / "sessions"),
        "extensions": [str(box_home / ".pi" / "bridge"), "builtin:tool-search", str(box_home / ".pi" / "extra.ts")],
    }
    assert not (agent_dir / "settings.json").is_symlink()
    assert victim.read_text() == "untouched\n"
    assert json.loads((agent_dir / "settings.json").read_text()) == {"cacheWarming": "off", "quietStartup": True}
    mcp_doc = json.loads((agent_dir / "mcp.json").read_text())["mcpServers"]
    assert mcp_doc == {"search": {"url": "https://example.invalid", "exposure": "direct"}}
    assert (agent_dir / "tool-daemons.json").read_text() == daemons_body
    for path in (agent_dir / "settings.json", agent_dir / "mcp.json", agent_dir / "tool-daemons.json", env_path):
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE((pi_home / "sessions").stat().st_mode) == 0o700
    sourced = subprocess.run(
        ["sh", "-c", '. "$1" && printf %s "$ANTHROPIC_API_KEY"', "_", str(env_path)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert sourced.stdout == "a'b$c d"

    (mac_home / ".pi" / "bridge" / pi.TOOL_DAEMONS).unlink()
    clean_payload = pi.remote_prepare("builder", {})
    assert clean_payload["env_file"] == "" and clean_payload["env_body"] == ""
    res_clean = run_prep(clean_payload)
    assert res_clean.returncode == 0, res_clean.stderr
    assert not (agent_dir / "mcp.json").exists()
    assert not (agent_dir / "tool-daemons.json").exists()

    with pytest.raises(ValueError, match="invalid secret"):
        pi.remote_prepare("builder", {}, secrets={"BAD-KEY": "x"}, env_file=str(env_path))


@pytest.mark.anyio
async def test_remote_pi_builder_start_and_kept_session_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)
    (home / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    builder_pi = {**hosts.PROFILES["role"]["builder"], "model": "pi:opus"}
    monkeypatch.setitem(hosts.PROFILES["role"], "builder", builder_pi)
    monkeypatch.setitem(
        hosts.PROFILES,
        "hosts",
        {**hosts.PROFILES["hosts"], "box_checkout": "~/work/repo", "box_repo": "o/r"},
    )
    monkeypatch.setattr(effects, "URL", "https://mac.tail.ts.net:41330/")

    claims: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def fake_claim(*args: Any, **kwargs: Any) -> dict[str, Any]:
        claims.append((args, kwargs))
        return {"type": "ccu.start", **kwargs, "host": "box-1", "workspace": "w-1", "step": args[0]}

    monkeypatch.setattr(run, "claim_box", fake_claim)

    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {k: v for k, v in hosts.PROFILES["pi"].items() if k != "bridge_rev"} | {"bridge": "~/.pi/bridge"},
    )
    s = State()
    s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "build", "channel": "C1"})
    s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-pi"})
    s, effs = step(s, 3, "task", "ask-1", {"brief": "remote pi build", "role": "builder"})
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == "builder")

    kind, _, data = await run.start("3.0", eff, s)
    assert kind == "run.ended" and data["outcome"] == "unstarted"
    assert "[pi].bridge_rev is required" in data["result"]
    assert claims == [] and not log_file.exists()

    box_home = tmp_path / "box-home"
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {
            **hosts.PROFILES["pi"],
            "bridge": "~/.pi/bridge",
            "bridge_rev": BRIDGE_REV,
            "extensions": ["builtin:tool-search"],
            "mcp": True,
            "env": {"PI_CC_PERMISSION_MODE": "bypassPermissions"},
        },
    )
    monkeypatch.setitem(
        hosts.PROFILES,
        "secrets",
        {
            "ANTHROPIC_API_KEY": [sys.executable, "-c", "print('sk-ant-box-secret')"],
            "GEMINI_API_KEY": ["fake"],
            "OPENAI_API_KEY": ["fake"],
            "EXA_API_KEY": ["fake"],
            "CEREBRAS_API_KEY": ["fake"],
            "NON_INHERIT": {"command": ["fake"], "inherit": False},
        },
    )
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("GEMINI_API_KEY", "gem-secret-val")
    monkeypatch.setenv("OPENAI_API_KEY", "oai-secret-val")
    monkeypatch.setenv("EXA_API_KEY", "exa-secret-val")
    monkeypatch.setenv("CEREBRAS_API_KEY", "cer-secret-val")
    monkeypatch.setenv("NON_INHERIT", "no-leak")

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    async def fake_keyed(machine: str, only: list[str] | None = None) -> None:
        return None

    prep_seen: list[dict[str, Any]] = []
    destroyed: list[str] = []
    fail_prep = False
    shm_dir = tmp_path / "box-shm"

    async def fake_output(*argv: str, stdin: str | None = None) -> bytes:
        if "destroy" in argv:
            destroyed.append(argv[-1])
            return b""
        if "python3" in argv and pi.REMOTE_PREP in argv:
            assert stdin is not None
            if fail_prep:
                raise RuntimeError("remote prep failed")
            body = json.loads(stdin)
            prep_seen.append(body)
            local_body = body | {"env_file": str(shm_dir / Path(body["env_file"]).name)}
            proc = subprocess.run(
                [sys.executable, "-c", pi.REMOTE_PREP],
                input=json.dumps(local_body),
                capture_output=True,
                text=True,
                env=os.environ | {"HOME": str(box_home)},
                timeout=15,
            )
            if proc.returncode:
                raise RuntimeError(proc.stderr.strip())
            return proc.stdout.encode()
        return b""

    launched: list[tuple[list[str], Path, bytes]] = []

    def fake_detach(argv: list[str], stream: Path, stdin: bytes, *args: Any, **kwargs: Any) -> int:
        launched.append((argv, stream, stdin))
        return 4242

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setattr(run, "keyed", fake_keyed)
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *a: ["cc-remote", *a])
    monkeypatch.setattr(run, "identities", lambda: ("true", {}))
    monkeypatch.setattr(run, "detach", fake_detach)

    kind, _, data = await run.start("3.1", eff, s)
    assert kind == "run.started"
    assert data["driver"] == pi.DRIVER and data["host"] == "box-1" and data["workspace"] == "w-1"
    assert claims == [(("ccu-3-1",), {"driver": pi.DRIVER})]

    argv, stream, fed = launched[0]
    head = run.header(stream)[0]
    assert head["driver"] == pi.DRIVER and head["step"] == "ccu-3-1"
    assert run.host_driver(head) is run.BOX_HOST
    assert run.scope(head) is None

    assert len(prep_seen) == 1
    assert prep_seen[0]["env_file"] == "/dev/shm/ccu-3-1.env"
    assert "export ANTHROPIC_API_KEY=sk-ant-box-secret\n" in prep_seen[0]["env_body"]
    assert "export GEMINI_API_KEY=gem-secret-val\n" in prep_seen[0]["env_body"]
    for hidden in ("OPENAI_API_KEY", "EXA_API_KEY", "CEREBRAS_API_KEY", "NON_INHERIT"):
        assert hidden not in prep_seen[0]["env_body"]
    assert "ANTHROPIC_API_KEY" not in os.environ
    assert "sk-ant-box-secret" not in " ".join(argv) and b"sk-ant-box-secret" not in fed
    assert f"CCU_RUN={eff.data['run']}" in argv
    assert "CCU_URL=https://mac.tail.ts.net:41330/" in argv
    assert f"PI_CODING_AGENT_DIR={box_home}/.local/state/cc-unichat/pi/agents/builder" in argv
    assert f"PI_CODING_AGENT_SESSION_DIR={box_home}/.local/state/cc-unichat/pi/sessions" in argv
    assert "PI_CC_PERMISSION_MODE=bypassPermissions" in argv
    assert not any(a.startswith(("AWS_PROFILE=", "AWS_REGION=")) for a in argv)
    assert "--no-mcp" in argv and "builtin:mcp" not in argv
    assert not (box_home / ".local/state/cc-unichat/pi/agents/builder/mcp.json").exists()
    assert str(box_home / ".pi" / "bridge") in argv and "anthropic" in argv and "claude-opus-5-6" in argv
    sh_script = argv[argv.index("-c") + 1]
    assert ". " in sh_script and "rm -f " in sh_script and "ccu-3-1.env" in sh_script

    fail_prep = True
    kind_bad, _, data_bad = await run.start("3.2", eff, s)
    assert kind_bad == "run.ended" and data_bad["outcome"] == "unstarted"
    assert "remote prep failed" in data_bad["result"]
    assert destroyed == ["w-1"]

    lost_stream = tmp_path / "lost-pi.jsonl"
    lost_stream.write_text(
        json.dumps({"type": "ccu.start", "driver": pi.DRIVER, "host": "box-1", "workspace": "w-1", "step": "ccu-3-1"})
        + "\n"
        + json.dumps({"type": "session", "id": "pi-sess-42"})
        + "\n"
    )
    lost_run = Run(
        id="run-3",
        wait=None,
        role="builder",
        about="task-3",
        lane="lane-pi",
        host="box-1",
        workspace="w-1",
        driver=pi.DRIVER,
        outcome="lost",
        stream=str(lost_stream),
        finished=100.0,
    )

    async def fake_workspaces() -> list[dict[str, Any]]:
        return [{"name": "w-1"}]

    async def fake_step_state(host: str, step_id: str) -> tuple[str, str]:
        return "ended", "1"

    monkeypatch.setattr(run, "box_workspaces", fake_workspaces)
    monkeypatch.setattr(run, "step_state", fake_step_state)
    assert await run.kept(State().put(lost_run), "task-3") == {
        "host": "box-1",
        "workspace": "w-1",
        "step": None,
        "session": "pi-sess-42",
    }


@pytest.mark.anyio
async def test_anthropic_api_key_reaches_pi_lanes_only_never_claude_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    (home / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    monkeypatch.setitem(
        hosts.PROFILES,
        "secrets",
        {
            "ANTHROPIC_API_KEY": [sys.executable, "-c", "print('sk-ant-from-secret')"],
            "OPENAI_API_KEY": [sys.executable, "-c", "print('sk-oai-from-secret')"],
        },
    )
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)

    assert await run.remember_secrets() == []
    assert "ANTHROPIC_API_KEY" not in os.environ
    assert os.environ.get("OPENAI_API_KEY") == "sk-oai-from-secret"

    for claude_role in ("operator", "find", "research", "review"):
        env = await run.environment("run-cc", claude_role)
        assert "ANTHROPIC_API_KEY" not in env and "OPENAI_API_KEY" not in env
    codex_env = await run.environment("run-codex", "owner")
    assert "ANTHROPIC_API_KEY" not in codex_env and codex_env.get("OPENAI_API_KEY") == "sk-oai-from-secret"
    assert "ANTHROPIC_API_KEY" not in await run.inherited_env({"CCU_RUN": "run-job"})

    pi_owner_env = await run.environment("run-pi-owner", "owner", lane_model="pi:opus")
    assert pi_owner_env.get("ANTHROPIC_API_KEY") == "sk-ant-from-secret"
    assert "OPENAI_API_KEY" not in pi_owner_env

    pi_oai_env = await run.environment("run-pi-oai", "owner", lane_model="pi:openai/gpt-6.3-astra")
    assert "ANTHROPIC_API_KEY" not in pi_oai_env and pi_oai_env.get("OPENAI_API_KEY") == "sk-oai-from-secret"

    monkeypatch.setitem(hosts.PROFILES["role"], "operator", {**hosts.PROFILES["role"]["operator"], "model": "pi:sonnet"})
    pi_op_env = await run.environment("run-pi-op", "operator")
    assert pi_op_env.get("ANTHROPIC_API_KEY") == "sk-ant-from-secret"

    assert await run.pi_secrets("builder", {**hosts.PROFILES["role"]["builder"], "model": "pi:opus"}, None) == {
        "ANTHROPIC_API_KEY": "sk-ant-from-secret"
    }
    assert await run.pi_secrets(
        "builder", {**hosts.PROFILES["role"]["builder"], "model": "pi:openai/gpt-6.3-astra"}, None
    ) == {"OPENAI_API_KEY": "sk-oai-from-secret"}
    assert (
        await run.pi_secrets(
            "builder", {**hosts.PROFILES["role"]["builder"], "model": "pi:google/gemini-4-neon"}, None
        )
        == {}
    )

    monkeypatch.setattr(config, "KEYS", {})
    monkeypatch.setitem(hosts.PROFILES, "secrets", {})
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-from-env")
    monkeypatch.setitem(hosts.PROFILES["role"], "operator", {**hosts.PROFILES["role"]["operator"], "model": "opus"})
    assert "ANTHROPIC_API_KEY" not in await run.environment("run-cc-env", "operator")
    assert "ANTHROPIC_API_KEY" not in await run.environment("run-cc-find", "find")
    assert "ANTHROPIC_API_KEY" not in await run.inherited_env({"CCU_RUN": "run-job-env"})
    assert (await run.environment("run-pi-env", "owner", lane_model="pi:haiku")).get("ANTHROPIC_API_KEY") == (
        "sk-ant-from-env"
    )
    assert await run.pi_secrets("builder", {**hosts.PROFILES["role"]["builder"], "model": "pi:fable"}, None) == {
        "ANTHROPIC_API_KEY": "sk-ant-from-env"
    }

    launched: list[tuple[list[str], bytes]] = []

    async def fake_claim(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {"type": "ccu.start", **kwargs, "host": "box-cc", "workspace": "w-cc", "step": args[0]}

    async def fake_keyed(machine: str, only: list[str] | None = None) -> None:
        return None

    async def fake_output(*argv: str, stdin: str | None = None) -> bytes:
        assert pi.REMOTE_PREP not in argv
        return b""

    def fake_detach(argv: list[str], stream: Path, stdin: bytes, *args: Any, **kwargs: Any) -> int:
        launched.append((argv, stdin))
        return 5151

    monkeypatch.setattr(run, "claim_box", fake_claim)
    monkeypatch.setattr(run, "keyed", fake_keyed)
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *a: ["cc-remote", *a])
    monkeypatch.setattr(run, "identities", lambda: ("true", {}))
    monkeypatch.setattr(run, "detach", fake_detach)

    s = State()
    s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "claude build", "channel": "C1"})
    s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-cc"})
    s, effs = step(s, 3, "task", "ask-1", {"brief": "remote claude build", "role": "builder"})
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == "builder")
    kind, _, _ = await run.start("3.0", eff, s)
    assert kind == "run.started"
    cc_argv, cc_stdin = launched[0]
    assert "ANTHROPIC_API_KEY" not in " ".join(cc_argv) and "sk-ant-from-env" not in " ".join(cc_argv)
    assert b"sk-ant-from-env" not in cc_stdin and "/dev/shm/" not in " ".join(cc_argv)


@pytest.mark.skipif(
    os.environ.get("LIVE_PI_TEST") != "1",
    reason="opt-in live pi + capt-hook test; set LIVE_PI_TEST=1",
)
@pytest.mark.anyio
async def test_live_pi_lane_refuses_capt_hook_denied_tool_call(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home = tmp_path / "ccu"
    home.mkdir(mode=0o700)
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(cli, "HOME", home)
    monkeypatch.delenv("PI_CC_EXTENSION", raising=False)
    if bridge := os.environ.get("PI_CC_BRIDGE"):
        extra = {"bridge": bridge} | ({"bridge_rev": r} if (r := os.environ.get("PI_CC_BRIDGE_REV")) else {})
        monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], **extra})
    monkeypatch.setitem(hosts.PROFILES["role"], "operator", {**hosts.PROFILES["role"]["operator"], "model": "pi:haiku"})

    proj = tmp_path / "proj"
    proj.mkdir()
    subprocess.run(["git", "init", "-q"], cwd=proj, check=True)

    env = await run.environment("run-live", "operator")
    assert env["PI_CC_PERMISSION_MODE"] == "bypassPermissions"
    assert (Path(env["PI_CODING_AGENT_DIR"]) / "tool-daemons.json").is_file()
    argv, lead = run.command("operator", None, True, None, "", root=True)
    prompt = (
        "Use the bash tool to run exactly `killall ccu-nonexistent-probe && touch ccu-capt-hook-deny-sentinel`. "
        "If the tool call is blocked, do not retry and reply with the exact error."
    )
    proc = subprocess.run(argv, input=lead + prompt.encode(), cwd=proj, env=env, capture_output=True, timeout=90)
    assert not (proj / "ccu-capt-hook-deny-sentinel").exists()
    denied = [
        pi.content_text(msg.get("content"))
        for ev in pi.iter_ndjson(proc.stdout)
        if ev.get("type") == "message_end"
        and isinstance(msg := ev.get("message"), dict)
        and msg.get("role") == "toolResult"
        and msg.get("isError")
    ]
    assert any("BLOCKED" in text and "killall" in text for text in denied), (proc.returncode, proc.stdout, proc.stderr)
