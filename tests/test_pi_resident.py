from __future__ import annotations

import asyncio
import json
import os
import select
import shutil
import signal
import stat
import subprocess
import sys
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, config, effects, hosts, pi, reduce, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Event, Lane, Run, State, Task, Wait
from tests.test_run import stub_remote_rpc, ticking


@pytest.fixture(autouse=True)
def linux_watch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    monkeypatch.setattr(run, "STEERING", {})
    monkeypatch.setattr(run, "REFRESHING", {})
    monkeypatch.setattr(run, "PI_PREP", {})
    monkeypatch.setattr(run, "STEP", 0.02)
    monkeypatch.setattr(run, "ALIVE", 0.2)
    monkeypatch.setattr(run, "verify_push_guard", lambda *a, **kw: asyncio.sleep(0))
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)


FAKE_PI = r"""
import json, os, pathlib, queue, re, signal, subprocess, sys, threading, time, uuid

args = sys.argv[1:]
mode_arg = sess_dir = sess_id = resume_arg = model_arg = think_arg = sys_prompt_arg = None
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
    elif a == "--session" and i + 1 < len(args):
        resume_arg, i = args[i + 1], i + 2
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
        sys.stdout.buffer.write(json.dumps(obj).encode("utf-8") + b"\n")
        sys.stdout.buffer.flush()

def record(item):
    with log_file.open("a") as f:
        f.write(json.dumps(item) + "\n")

ad = os.environ.get("PI_CODING_AGENT_DIR", "")
sf = pathlib.Path(ad) / "settings.json" if ad else None
pkgs = json.loads(sf.read_text()).get("packages", []) if sf and sf.is_file() else []

record({
    "op": "launch",
    "pid": os.getpid(),
    "mode": mode_arg,
    "cwd": os.getcwd(),
    "argv": args,
    "exts": exts,
    "packages": pkgs,
    "agent_dir": ad,
    "drive": os.environ.get("CCU_DRIVE", ""),
    "hook_packs": os.environ.get("CAPT_HOOK_PACKS", ""),
    "permission_mode": os.environ.get("PI_CC_PERMISSION_MODE", ""),
    "skip_version_check": os.environ.get("PI_SKIP_VERSION_CHECK", ""),
})

if os.environ.get("FAKE_PI_EXIT_EARLY"):
    sys.stderr.write("injected early boot failure\n")
    sys.stderr.flush()
    sys.exit(int(os.environ["FAKE_PI_EXIT_EARLY"]))

if mode_arg != "rpc":
    sys.stderr.write(f"expected rpc mode, got {mode_arg}\n")
    sys.stderr.flush()
    sys.exit(2)

def write_gate(name, text):
    tmp = gate_dir / f".{name}.tmp"
    tmp.write_text(text)
    os.replace(tmp, gate_dir / name)

if boot_tag := os.environ.get("FAKE_PI_HOLD_BOOT"):
    write_gate(f"{boot_tag}.boot", str(os.getpid()))
    while not (gate_dir / f"{boot_tag}.bootgo").exists():
        time.sleep(0.005)

if ad and (mirror := os.environ.get("FAKE_PI_GIT_MIRROR")):
    skip = {x for x in os.environ.get("FAKE_PI_SKIP_GIT", "").split(",") if x}
    git_re = re.compile(
        r"(?:(?:git:)?(?i:https?|ssh|git)://(?:[^/@\s]+@)?([^/:\s]+)(?::\d+)?/|git:(?:git@([^:\s]+):|([^/:\s]+)/))"
        r"([^/@\s#]+(?:/[^/@\s#]+)+)[@#](\S+)"
    )
    for entry in pkgs:
        src = entry if isinstance(entry, str) else entry.get("source", "")
        if not (m := git_re.fullmatch(src)) or src in skip:
            continue
        host = m[1].lower() if m[1] else (m[2] or m[3])
        dst = pathlib.Path(ad) / "git" / host / m[4].removesuffix(".git")
        if not dst.exists():
            if (cg := os.environ.get("FAKE_PI_CLONE_GATE")) and ":" in cg:
                want_role, ctag = cg.split(":", 1)
                if pathlib.Path(ad).name == want_role:
                    write_gate(f"{ctag}.clone", str(os.getpid()))
                    while not (gate_dir / f"{ctag}.clonego").exists():
                        time.sleep(0.005)
            dst.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "clone", "-q", mirror, str(dst)], check=True)
            subprocess.run(["git", "-C", str(dst), "checkout", "-q", m[5]], check=True)
            record({"op": "clone", "pid": os.getpid(), "src": src, "agent_dir": ad})

sess_dir = sess_dir or pathlib.Path(os.environ.get("PI_CODING_AGENT_SESSION_DIR", "."))
sess_dir.mkdir(parents=True, exist_ok=True)
if resume_arg:
    p = pathlib.Path(resume_arg)
    if p.is_file():
        sess_file = p
        sid = json.loads(sess_file.read_text().splitlines()[0])["id"]
        existing = [sess_file]
    else:
        sid, existing = str(uuid.uuid4()), []
else:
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

state_lock = threading.Lock()
busy = False
aborted = False
ignore_abort = False
turn_q = queue.Queue()
steering_q = []
followup_q = []
idle_ev = threading.Event()
idle_ev.set()
stop_ev = threading.Event()
fail_seqs = {int(x) for x in os.environ.get("FAKE_PI_FAIL_SEQS", "").split(",") if x.strip().isdigit()}

def current_fail_seqs():
    p = gate_dir / "fail_seqs.txt"
    extra = {int(x) for x in p.read_text().split(",") if x.strip().isdigit()} if p.is_file() else set()
    return fail_seqs | extra

drop_steers = bool(os.environ.get("FAKE_PI_DROP_STEERS"))

def cleanup(*_):
    stop_ev.set()
    os._exit(0)

signal.signal(signal.SIGTERM, cleanup)
signal.signal(signal.SIGINT, cleanup)

def msg_seq(text):
    try:
        evs = json.loads(text).get("events") or []
        return evs[0].get("seq") if evs and isinstance(evs[0], dict) else None
    except Exception:
        return None

def stdin_loop():
    global busy, aborted, ignore_abort
    buf = bytearray()
    while not stop_ev.is_set():
        chunk = os.read(0, 65536)
        if not chunk:
            stop_ev.set()
            return
        buf.extend(chunk)
        while (nl := buf.find(b"\n")) != -1:
            raw = bytes(buf[:nl]).removesuffix(b"\r")
            del buf[: nl + 1]
            if not raw:
                continue
            cmd = json.loads(raw)
            cid, ctype = cmd.get("id"), cmd.get("type")
            if ctype == "get_state":
                with state_lock:
                    data = {
                        "isStreaming": busy,
                        "isCompacting": False,
                        "sessionId": sid,
                        "sessionFile": str(sess_file),
                        "pendingMessageCount": len(steering_q) + len(followup_q),
                    }
                emit({"id": cid, "type": "response", "command": "get_state", "success": True, "data": data})
            elif ctype == "clear_queue":
                with state_lock:
                    st, fu = list(steering_q), list(followup_q)
                    steering_q.clear()
                    followup_q.clear()
                emit({"type": "queue_update", "steering": [], "followUp": []})
                emit({
                    "id": cid, "type": "response", "command": "clear_queue",
                    "success": True, "data": {"steering": st, "followUp": fu},
                })
            elif ctype == "abort":
                with state_lock:
                    if ignore_abort:
                        emit({"id": cid, "type": "response", "command": "abort", "success": True})
                        continue
                    aborted = True
                idle_ev.wait(timeout=5.0)
                emit({"id": cid, "type": "response", "command": "abort", "success": True})
            elif ctype == "prompt":
                msg = cmd.get("message", "")
                with state_lock:
                    if busy:
                        err = {"id": cid, "type": "response", "command": "prompt", "success": False}
                        emit(err | {"error": "already streaming"})
                        continue
                    busy = True
                    ignore_abort = "IGNORE_ABORT" in msg
                    idle_ev.clear()
                turn_q.put(msg)
                resp = {
                    "id": cid, "type": "response", "command": "prompt",
                    "success": True, "data": {"disposition": "started"},
                }
                if "BIG_ACK" in msg:
                    resp["pad"] = "A" * 70000
                emit(resp)
            elif ctype in ("steer", "follow_up"):
                msg = cmd.get("message", "")
                seq_no = msg_seq(msg)
                if seq_no in current_fail_seqs():
                    record({"pid": os.getpid(), "sid": sid, "op": "rpc_fail", "cmd": ctype, "seq": seq_no})
                    err = {"id": cid, "type": "response", "command": ctype, "success": False}
                    emit(err | {"error": f"injected fail {seq_no}"})
                    continue
                with state_lock:
                    (steering_q if ctype == "steer" else followup_q).append(msg)
                    st, fu = list(steering_q), list(followup_q)
                record({"pid": os.getpid(), "sid": sid, "op": ctype, "seq": seq_no, "len": len(msg)})
                emit({"type": "queue_update", "steering": st, "followUp": fu})
                emit({
                    "id": cid, "type": "response", "command": ctype,
                    "success": True, "data": {"disposition": "queued"},
                })

reader = threading.Thread(target=stdin_loop, daemon=True)
reader.start()

turn_no = len(history)
while not stop_ev.is_set():
    try:
        msg = turn_q.get(timeout=0.02)
    except queue.Empty:
        continue
    with state_lock:
        aborted = False
    turn_no += 1
    rf = pathlib.Path(os.environ["CCU_RUN_FILE"]) if os.environ.get("CCU_RUN_FILE") else None
    run_id = rf.read_text().strip() if rf and rf.is_file() else os.environ.get("CCU_RUN", "")
    record({
        "pid": os.getpid(), "sid": sid, "op": "turn", "run": run_id, "resumed": resumed,
        "history": len(history), "model": model_arg, "thinking": think_arg, "len": len(msg),
    })
    emit({"type": "agent_start"})
    emit({"type": "turn_start"})
    emit({"type": "message_end", "message": {"role": "user", "content": msg}})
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
            "usage": {
                "input": 100, "output": 20, "cacheRead": 500 if history else 0, "cacheWrite": 0 if history else 300,
                "cost": {"input": 0.001, "output": 0.002, "cacheRead": 0.0005, "cacheWrite": 0.0003, "total": 0.0038},
            },
        },
    })
    emit({
        "type": "message_end",
        "message": {
            "role": "toolResult", "toolCallId": call_id, "isError": False,
            "content": [{"type": "text", "text": f"turn-{turn_no}"}],
        },
    })
    if "COMMIT:" in msg:
        pathlib.Path("work.txt").write_text("committed\n")
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "add", "work.txt"], check=True)
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "work"], check=True)
    consumed_steers = []
    ask_echo = None
    if "ASK_ARRIVAL:" in msg:
        spec_path = msg.split("ASK_ARRIVAL:", 1)[1].split()[0].strip('",}]')
        spec = json.loads(pathlib.Path(spec_path).read_text())
        drive = os.environ.get("CCU_DRIVE", "")
        if spec["kind"] == "decision":
            proc = subprocess.run([*spec["ccu_cmd"], "decide", spec["subject"], json.dumps(spec["doc"])], capture_output=True, text=True)
            if proc.returncode != 0:
                write_gate("ask_err.json", json.dumps({"rc": proc.returncode, "out": proc.stdout, "err": proc.stderr}))
                raise RuntimeError(f"ccu decide failed: {proc.stderr or proc.stdout}")
            res_ask = json.loads(proc.stdout)
            write_gate("asked.json", json.dumps({"run": run_id, "drive": drive, "decision": res_ask["decision"], "seq": res_ask["seq"]}))
        else:
            proc = subprocess.run([*spec["ccu_cmd"], "change", spec["subject"], "--head", spec["head"], "--ready"], capture_output=True, text=True)
            if proc.returncode != 0:
                write_gate("ask_err.json", json.dumps({"rc": proc.returncode, "out": proc.stdout, "err": proc.stderr}))
                raise RuntimeError(f"ccu change failed: {proc.stderr or proc.stdout}")
            res_ask = json.loads(proc.stdout)
            write_gate("asked.json", json.dumps({"run": run_id, "drive": drive, "change": spec["subject"], "head": spec["head"], "seq": res_ask["seq"]}))
        while not (gate_dir / "ack.go").exists() and not aborted and not stop_ev.is_set():
            time.sleep(0.005)
        while not aborted and not stop_ev.is_set():
            with state_lock:
                batch = list(steering_q) + list(followup_q)
                steering_q.clear()
                followup_q.clear()
            if batch:
                for m in batch:
                    consumed_steers.append(m)
                    emit({"type": "message_end", "message": {"role": "user", "content": m}})
                    evs = json.loads(m).get("events") or []
                    if evs and evs[0].get("kind") == "decision.answered":
                        ev0 = evs[0]
                        d0 = ev0.get("data") or {}
                        ask_echo = {
                            "run": run_id, "drive": drive, "decision": ev0.get("subject"),
                            "answer": d0.get("answer"), "answer_seq": ev0.get("seq"),
                            "post_request_id": d0.get("request_id"),
                            **({k: d0[k] for k in ("option_id", "head") if k in d0}),
                            **({"change": ev0["change"]} if "change" in ev0 else {}),
                        }
                        write_gate("echo.json", json.dumps(ask_echo, sort_keys=True))
                break
            time.sleep(0.005)
    if "HOLD:" in msg:
        tag = msg.split("HOLD:", 1)[1].split()[0].strip('",}]')
        write_gate(f"{tag}.ready", str(os.getpid()))
        while not (gate_dir / f"{tag}.go").exists() and not aborted and not stop_ev.is_set():
            if not drop_steers and "DROP_STEER" not in msg:
                with state_lock:
                    batch = list(steering_q) + list(followup_q)
                    steering_q.clear()
                    followup_q.clear()
                for m in batch:
                    consumed_steers.append(m)
                    emit({"type": "message_end", "message": {"role": "user", "content": m}})
            time.sleep(0.005)
    if "CRASH:" in msg and not resumed:
        tag = msg.split("CRASH:", 1)[1].split()[0].strip('",}]')
        write_gate(f"{tag}.ready", str(os.getpid()))
        while not (gate_dir / f"{tag}.go").exists() and not stop_ev.is_set():
            time.sleep(0.005)
    with state_lock:
        was_aborted = aborted
        if not drop_steers and "DROP_STEER" not in msg:
            batch = list(steering_q) + list(followup_q)
            steering_q.clear()
            followup_q.clear()
        else:
            batch = []
    for m in batch:
        consumed_steers.append(m)
        emit({"type": "message_end", "message": {"role": "user", "content": m}})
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
        if "ECHO_HEAD" in msg:
            out = subprocess.run(["git", "rev-parse", "HEAD"], check=True, capture_output=True, text=True)
            extra += f" head={out.stdout.strip()}"
        if ask_echo is not None:
            extra += f" ECHO={json.dumps(ask_echo, sort_keys=True)}"
        reply = f"done turn {turn_no} resumed={resumed} hist={len(history)}{extra}"
        ev_txt = json.dumps((json.loads(msg).get("events") or [{}])[0]) if msg.startswith("{") else ""
        ctx = int(ev_txt.split("CTX:", 1)[1].split()[0].strip('",}]')) if "CTX:" in ev_txt else 650
        inp, cr = (50, ctx - 50) if ctx >= 50 else (ctx, 0)
        emit({
            "type": "message_end",
            "message": {
                "role": "assistant", "model": model_arg or "claude-haiku-5-5", "responseId": f"resp-{turn_no}-b",
                "stopReason": "stop",
                "content": [{"type": "text", "text": reply}],
                "usage": {
                    "input": inp, "output": 30, "cacheRead": cr, "cacheWrite": 0,
                    "cost": {"input": 0.0005, "output": 0.003, "cacheRead": 0.0006, "cacheWrite": 0.0, "total": 0.0041},
                },
            },
        })
        emit({"type": "turn_end"})
        emit({"type": "agent_end"})
        emit({"type": "agent_settled", "aborted": False})
    with state_lock:
        busy = False
        idle_ev.set()
sys.exit(0)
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


def setup_fake_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, clear_packages: bool = True
) -> tuple[Path, Path, Path, Path]:
    home = tmp_path / "ccu"
    home.mkdir(mode=0o700, exist_ok=True)
    reg_dir = tmp_path / "r"
    log_file = tmp_path / "pi.log"
    gate_dir = tmp_path / "gates"
    gate_dir.mkdir(exist_ok=True)
    fake_bin = tmp_path / "fake-pi"
    fake_bin.write_text(f"#!{sys.executable}\n{FAKE_PI}")
    fake_bin.chmod(0o755)
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(cli, "HOME", home)
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    monkeypatch.setenv("FAKE_PI_LOG", str(log_file))
    monkeypatch.setenv("FAKE_PI_GATES", str(gate_dir))
    monkeypatch.delenv("FAKE_PI_GIT_MIRROR", raising=False)
    monkeypatch.delenv("FAKE_PI_SKIP_GIT", raising=False)
    monkeypatch.delenv("FAKE_PI_CLONE_GATE", raising=False)
    if clear_packages:
        monkeypatch.setitem(
            hosts.PROFILES,
            "pi",
            {
                **hosts.PROFILES["pi"],
                "binary": str(fake_bin),
                "mcp": False,
                "packages": [],
                "local_packages": [],
                "remote_packages": [],
            },
        )
    else:
        monkeypatch.setattr(pi, "resolve_binary", lambda *, local=True: str(fake_bin))
    return home, reg_dir, log_file, gate_dir


async def follow_end(eff_id: str, run_id: str, stream: str, state: State) -> tuple[str, str, Any]:
    tok = run.PROGRESS.set(lambda *_: True)
    try:
        res = await run.follow(eff_id, Effect("run.follow", {"run": run_id, "stream": stream, "offset": 0}), state)
        assert res is not None
        return res
    finally:
        run.PROGRESS.reset(tok)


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
    await pi.terminate_residents(home)
    for gate in (home / "runs").glob("*.pid"):
        if (pgid := run.read_pid(gate)) is not None:
            await pi.terminate_group(pgid, pi.ccu_pid(gate.with_suffix(".jsonl")))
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

    got_steps = run.steps(stream)["steps"]
    tools = [s["tool"] for s in got_steps]
    assert "Edit" in tools and "ccu: show" in tools
    edit_step = next(s for s in got_steps if s["tool"] == "Edit")
    assert edit_step["ok"] is True and "- x = 1" in edit_step["input"] and "+ x = 2" in edit_step["input"]


def test_defect_01_replay_independent_of_profiles(monkeypatch: pytest.MonkeyPatch) -> None:
    owner_pi = {**hosts.PROFILES["role"]["owner"], "model": "pi:anthropic/claude-haiku-5-5", "host": "local"}
    owner_cc = {**hosts.PROFILES["role"]["owner"], "model": "opus", "host": "local"}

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


def test_defect_12_pi_lane_model_only_overrides_owner(monkeypatch: pytest.MonkeyPatch) -> None:
    prof = {"model": "opus", "effort": "high", "host": "local"}
    assert pi.resolve_model("owner", prof, "pi:neon") == ("google", "gemini-4-neon")
    assert pi.resolve_model("implement", hosts.PROFILES["role"]["implement"]) == ("google", "gemini-4-neon")
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "aliases": {"fast": "acme/model-1"}})
    assert pi.is_pi("owner", prof, "pi:fast") is True
    assert pi.is_resident("owner", prof, "pi:fast") is True
    assert pi.resolve_model("owner", prof, "pi:fast") == ("acme", "model-1")
    assert pi.resolve_model("owner", prof, "pi:acme/model-1") == ("acme", "model-1")
    assert pi.resolve_model("owner", prof, "pi:claude-sonnet-5-6") == ("anthropic", "claude-sonnet-5-6")

    for role in ("find", "operator", "research", "design", "review", "side"):
        assert pi.is_pi(role, prof, "pi:fast") is False
        assert pi.is_resident(role, prof, "pi:fast") is False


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
async def test_resident_coordinator_pi_claude_pi_starts_fresh_and_pi_to_pi_resumes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    run.SENT.clear()
    owner_pi = {**hosts.PROFILES["role"]["owner"], "model": "pi:claude-haiku-5-5", "host": "local"}
    owner_cc = {**hosts.PROFILES["role"]["owner"], "model": "opus", "host": "local"}
    monkeypatch.setitem(hosts.PROFILES["role"], "owner", owner_pi)

    cc_seen: list[tuple[list[str], bytes]] = []
    real_detach = run.detach
    cc_ready, cc_go = gate_dir / "cc.ready", gate_dir / "cc.go"
    cc_script = (
        "import json, os, pathlib, time\n"
        f"pathlib.Path({str(cc_ready)!r}).write_text(str(os.getpid()))\n"
        f"while not pathlib.Path({str(cc_go)!r}).exists(): time.sleep(0.005)\n"
        "print(json.dumps({'type': 'result', 'subtype': 'success', 'session_id': 's-cc', "
        "'result': 'claude ok', 'usage': {}}), flush=True)\n"
    )

    def intercept_detach(argv: list[str], stream: Path, stdin: bytes, gate: Path, *args: Any, **kw: Any) -> int:
        if kw.get("fifo"):
            return real_detach(argv, stream, stdin, gate, *args, **kw)
        cc_seen.append((list(argv), stdin))
        return real_detach([sys.executable, "-c", cc_script], stream, b"", gate, *args, **kw)

    monkeypatch.setattr(run, "detach", intercept_detach)

    def user_prompt(r: Run) -> dict[str, Any]:
        assert r.stream is not None
        evs = pi.span_lines(Path(r.stream))[1]
        for e in evs:
            if e.get("type") == "message_end" and e["message"]["role"] == "user":
                return json.loads(e["message"]["content"])
        raise AssertionError("missing user prompt")

    lane_id = "lane-pi"
    d = make_test_daemon(home, lane_id)
    try:
        # 1. pi turn 1: starts resident pi process and stores session + driver.
        d.submit("lane.asked", lane_id, {"text": "pi turn 1"})
        r1 = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and not x.open), None))
        assert r1.outcome == "ok" and r1.driver == pi.DRIVER and r1.pid and r1.session
        pid1, sid1 = r1.pid, r1.session
        assert run.living(pid1) and "projection" in user_prompt(r1)

        # 2. pi -> Claude (owner profile flip while pi process stays alive and ln.driver stays "pi"):
        #    Claude starts fresh, is NOT steerable as pi, and never overwrites ln.session.
        monkeypatch.setitem(hosts.PROFILES["role"], "owner", owner_cc)
        d.submit("lane.asked", lane_id, {"text": "claude turn 2"})
        await wait_until(lambda: cc_ready.is_file())
        r2_live = await wait_until(
            lambda: (r := next((x for x in d.state.live(Run) if x.lane == lane_id), None)) and r.stream and r
        )
        assert r2_live.driver is None and reduce.resident_lane(d.state[lane_id], r2_live) is False
        assert reduce.can_steer(d.state, r2_live) is False
        assert d.state[lane_id].driver == pi.DRIVER and d.state[lane_id].session == sid1
        cc_argv, cc_body = cc_seen[-1]
        assert "--resume" not in cc_argv and sid1 not in cc_argv
        lead_len = int(cc_argv[len(hosts.PROFILES["session"]["prelude"])])
        assert "projection" in json.loads(cc_body[lead_len:])
        cc_go.write_text("go")
        r2 = await wait_until(lambda: (r := d.state[r2_live.id]) and not r.open and r)
        assert r2.outcome == "ok" and r2.session == "s-cc"
        assert d.state[lane_id].session == sid1 and run.living(pid1)

        # 3. Claude -> pi with first pi process still alive: ends old process, new session id, full prompt.
        monkeypatch.setitem(hosts.PROFILES["role"], "owner", owner_pi)
        d.submit("lane.asked", lane_id, {"text": "pi turn 3"})
        seen_ids = {r1.id, r2.id}

        def next_done(exclude: set[str]) -> Run | None:
            return next((x for x in d.state.of(Run) if x.lane == lane_id and x.id not in exclude and not x.open), None)

        r3 = await wait_until(lambda: next_done(seen_ids))
        assert r3.outcome == "ok" and r3.driver == pi.DRIVER and r3.pid and r3.session
        assert r3.pid != pid1 and r3.session not in (sid1, "s-cc")
        res3 = r3.result or ""
        assert "projection" in user_prompt(r3) and "resumed=False" in res3 and "hist=1" in res3
        await wait_until(lambda: not run.living(pid1))

        # 4. pi -> pi after switch still resumes the new process and session.
        d.submit("lane.asked", lane_id, {"text": "pi turn 4"})
        seen_ids.add(r3.id)
        r4 = await wait_until(lambda: next_done(seen_ids))
        assert r4.outcome == "ok" and r4.pid == r3.pid and r4.session == r3.session and "hist=2" in (r4.result or "")
        assert "projection" not in user_prompt(r4)
    finally:
        await cleanup_daemon(d, home, lane_id)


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
        meta1 = pi.read_meta(home, lane_id)
        assert meta1.get("pi_pid") == ready1
        st1 = await run.pi_state(Path(meta1["out"]), pgid=meta1["pgid"])
        assert st1 is not None and st1["isStreaming"] is True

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
        assert run.living(r4.pid)
        d.log.db.close()
        d2 = make_test_daemon(home)
        d = d2
        d2.started()
        d2.resume()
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
        await wait_until(lambda: not pi.read_meta(home, lane_id) and not run.living(r5.pid))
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
                and any(json.loads(ln).get("op") == "steer" for ln in log_file.read_text().splitlines())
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
        await run.steer_run("dup", Effect("run.steer", {"run": r1.id}), d.state)

        (gate_dir / "dedup1.go").write_text("go")
        await wait_until(lambda: not d.state[r1.id].open)
        assert "steered=1" in (d.state[r1.id].result or "")
        rows = [json.loads(ln) for ln in log_file.read_text().splitlines()]
        assert len([x for x in rows if x.get("op") == "steer"]) == 1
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
        stream = Path(r1.stream)
        assert run.header(stream)[0]["read"] == 0

        d.submit("cci.record", "cci:ccu", {"seq": 1, "to": [lane_id], "text": "arrived later"})
        await wait_until(lambda: d.state[r1.id].read >= 1)

        eff_id = stream.stem
        eff = Effect("run.start", {"run": r1.id, "role": "owner", "about": lane_id, "lane": lane_id, "events": [2]})
        kind, subj, started = await run.start(eff_id, eff, d.state)
        assert (kind, subj) == ("run.started", r1.id)
        assert started["pid"] == pid1 and started["read"] == 0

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
        await wait_until(lambda: not run.living(boot_pid) and d.state[lane_id].run is None)
        assert not pi.read_meta(home, lane_id)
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
        assert not pi.read_meta(home, lane_id)
        pi_dir = home / "pi"
        assert not list(pi_dir.glob("*.run"))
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
    owner = {**hosts.PROFILES["role"]["owner"], "effort": "medium", "host": "local"}
    monkeypatch.setitem(hosts.PROFILES["role"], "owner", owner)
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
        assert not run.living(pid1)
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
        assert not run.living(pid2)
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
        assert not run.living(pid3)
        assert r4.session == sid1

        pid4 = r4.pid
        monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": ["npm:pi-notify@1.5.0"]})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META fifth"})
        seen = (r1.id, r2.id, r3.id, r4.id)
        r5 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id not in seen and not x.open), None)
        )
        assert r5.outcome == "ok"
        assert r5.pid != pid4
        assert not run.living(pid4)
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
                    if (row := json.loads(ln)).get("op") == "rpc_fail" and row.get("seq") == fail_seq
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
        rows = [
            json.loads(ln)
            for ln in log_file.read_text().splitlines()
            if json.loads(ln).get("op") in ("steer", "follow_up")
        ]
        assert not any(x.get("seq") == s2.seq for x in rows)
    finally:
        await cleanup_daemon(d, home, lane_id)


def test_pi_packages_defaults_sources_and_overrides(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pi_cfg = hosts.PROFILES["pi"]

    base_pkgs = [
        "npm:pi-notify@1.5.0",
        "git:github.com/org/repo@0123456789abcdef0123456789abcdef01234567",
    ]
    monkeypatch.setitem(hosts.PROFILES, "pi", {**pi_cfg, "packages": base_pkgs})
    assert pi.resolve_packages({}) == tuple(base_pkgs)
    assert pi.resolve_packages({"pi_packages": []}) == ()

    abs_pkg = str(tmp_path / "abs-pkg")
    flt = {"source": "git:github.com/org/mono@abc123", "autoload": False, "extensions": ["extensions/*.ts"]}
    mixed = {
        "pi_packages": [
            "npm:pi-notify@1.5.0",
            "npm:@scope/ext@1.0.0-alpha.1",
            "git:github.com/org/repo@0123456789abcdef0123456789abcdef01234567",
            "git:git@github.com:org/repo@v1.2.3",
            "https://github.com/org/repo@v1.0.0",
            "ssh://git@github.com/org/repo#abc1234",
            "~/local-pkg",
            abs_pkg,
            flt,
            {"extensions": ["extensions/*.ts"], "autoload": False, "source": "git:github.com/org/mono@abc123"},
            " npm:pi-notify@1.5.0 ",
        ]
    }
    assert pi.resolve_packages(mixed) == (
        "npm:pi-notify@1.5.0",
        "npm:@scope/ext@1.0.0-alpha.1",
        "git:github.com/org/repo@0123456789abcdef0123456789abcdef01234567",
        "git:git@github.com:org/repo@v1.2.3",
        "https://github.com/org/repo@v1.0.0",
        "ssh://git@github.com/org/repo#abc1234",
        "~/local-pkg",
        abs_pkg,
        flt,
    )

    cmd, _ = run.command("owner", None, True, "pi:anthropic/claude-haiku-5-5", "", root=True)
    assert "--no-approve" in cmd
    assert cmd[cmd.index("--exclude-tools") + 1] == "enter_plan_mode,exit_plan_mode,AskUserQuestion,ask"
    assert "--no-extensions" not in cmd and "--offline" not in cmd and "-e" not in cmd


@pytest.mark.anyio
async def test_resident_and_oneshot_pi_lanes_write_settings_packages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    pkg_a, pkg_b = tmp_path / "pkg-a", tmp_path / "pkg-b"
    pkg_a.mkdir()
    pkg_b.mkdir()
    default_pkgs = [str(pkg_a), "npm:pi-notify@1.5.0", "git:github.com/org/repo@v1.0.0"]
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": default_pkgs})
    find_pi = {**hosts.PROFILES["role"]["find"], "model": "pi:claude-haiku-5-5", "pi_packages": [str(pkg_b)]}
    op_pi = {**hosts.PROFILES["role"]["operator"], "model": "pi:claude-haiku-5-5", "pi_packages": []}
    rev_pi = {**hosts.PROFILES["role"]["review"], "model": "pi:claude-haiku-5-5", "resume": True, "pi_packages": []}
    monkeypatch.setitem(hosts.PROFILES["role"], "find", find_pi)
    monkeypatch.setitem(hosts.PROFILES["role"], "operator", op_pi)
    monkeypatch.setitem(hosts.PROFILES["role"], "review", rev_pi)

    origin, clone = tmp_path / "origin.git", tmp_path / "clone"

    def git(*a: str) -> str:
        return subprocess.run(["git", *a], check=True, capture_output=True, text=True).stdout.strip()

    git("init", "--bare", "-b", "main", str(origin))
    git("-C", str(origin), "config", "uploadpack.allowReachableSHA1InWant", "true")
    git("clone", str(origin), str(clone))
    (clone / "a.txt").write_text("base\n")
    git("-C", str(clone), "add", "a.txt")
    git("-C", str(clone), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "base")
    git("-C", str(clone), "tag", "v1.0.0")
    git("-C", str(clone), "push", "-u", "origin", "main", "--tags")
    monkeypatch.setenv("FAKE_PI_GIT_MIRROR", str(origin))
    monkeypatch.setitem(run.REPOS, "o/r", changes.Repo("o/r", {}, clone=clone))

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
        assert r_one.outcome == "ok" and r_one.driver == pi.DRIVER and "done turn 1" in (r_one.result or "")
        await wait_until(lambda: not run.living(r_one.pid))

        r_one2 = Run(id="run-find-2", wait=OWNER, role="find", about=r_one.about, lane=lane_id)
        s_one2 = d.state.put(replace(d.state[r_one.about], wait=OWNER), r_one2)
        k2, _, st2 = await run.start(
            "find-2",
            Effect("run.start", {"run": r_one2.id, "role": "find", "about": r_one.about, "lane": lane_id}),
            s_one2,
        )
        assert k2 == "run.started" and st2["session"] == r_one.session
        s_one2 = s_one2.put(
            replace(
                r_one2, stream=st2["stream"], pid=st2["pid"], host="local", driver=pi.DRIVER, session=st2["session"]
            )
        )
        ek2, _, ed2 = await follow_end("find-2-f", r_one2.id, st2["stream"], s_one2)
        assert ek2 == "run.ended" and ed2["outcome"] == "ok" and ed2["session"] == r_one.session
        assert "resumed=True" in (ed2["result"] or "") and "hist=2" in (ed2["result"] or "")
        await wait_until(lambda: not run.living(st2["pid"]))

        d.submit("task", ask_id, {"brief": "COMMIT:work", "role": "operator", "repo": "o/r", "needs": {"node": "work"}})
        r_work = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.role == "operator" and not x.open), None)
        )
        assert r_work.outcome == "ok" and r_work.head is not None and len(r_work.head) == 40
        await wait_until(lambda: not run.living(r_work.pid))
        assert not (home / "checkouts" / Path(r_work.stream).stem).exists()
        assert git("--git-dir", str(origin), "rev-parse", f"refs/heads/ccu/{Path(r_work.stream).stem}") == r_work.head

        rev_task = Task(
            id="task-rev-1",
            wait=OWNER,
            ask=ask_id,
            lane=lane_id,
            role="review",
            brief="ECHO_HEAD review it",
            repo="o/r",
            needs={"node": "review", "work": r_work.about},
        )
        r_rev1 = Run(id="run-rev-1", wait=OWNER, role="review", about=rev_task.id, lane=lane_id)
        s_rev1 = d.state.put(rev_task, r_rev1)
        kr1, _, sr1 = await run.start(
            "rev-1",
            Effect("run.start", {"run": r_rev1.id, "role": "review", "about": rev_task.id, "lane": lane_id}),
            s_rev1,
        )
        assert kr1 == "run.started"
        s_rev1 = s_rev1.put(
            replace(
                r_rev1, stream=sr1["stream"], pid=sr1["pid"], host="local", driver=pi.DRIVER, session=sr1["session"]
            )
        )
        er1, _, edr1 = await follow_end("rev-1-f", r_rev1.id, sr1["stream"], s_rev1)
        assert er1 == "run.ended" and edr1["outcome"] == "ok" and f"head={r_work.head}" in (edr1["result"] or "")
        assert "resumed=False" in (edr1["result"] or "") and edr1["session"]
        await wait_until(lambda: not run.living(sr1["pid"]))
        assert not (home / "checkouts" / "rev-1").exists()

        now = time.time()
        done_rev1 = replace(r_rev1, wait=None, outcome="ok", session=edr1["session"], started=now, finished=now)
        r_rev2 = Run(id="run-rev-2", wait=OWNER, role="review", about=rev_task.id, lane=lane_id)
        s_rev2 = d.state.put(rev_task, done_rev1, r_rev2)
        kr2, _, sr2 = await run.start(
            "rev-2",
            Effect("run.start", {"run": r_rev2.id, "role": "review", "about": rev_task.id, "lane": lane_id}),
            s_rev2,
        )
        assert kr2 == "run.started" and sr2["session"] != edr1["session"]
        s_rev2 = s_rev2.put(
            replace(
                r_rev2, stream=sr2["stream"], pid=sr2["pid"], host="local", driver=pi.DRIVER, session=sr2["session"]
            )
        )
        er2, _, edr2 = await follow_end("rev-2-f", r_rev2.id, sr2["stream"], s_rev2)
        assert er2 == "run.ended" and edr2["outcome"] == "ok" and f"head={r_work.head}" in (edr2["result"] or "")
        assert "resumed=False" in (edr2["result"] or "") and "hist=1" in (edr2["result"] or "")
        await wait_until(lambda: not run.living(sr2["pid"]))

        s_hold = d.submit("task", ask_id, {"brief": "HOLD:stopone IGNORE_ABORT stop me", "role": "find"})
        stop_pid = await wait_until(lambda: (p := gate_dir / "stopone.ready").is_file() and int(p.read_text()))
        d.submit("task.stopped", f"task-{s_hold.seq}", {"why": "cancelled"})
        await wait_until(lambda: not run.living(stop_pid))

        launches = [row for ln in log_file.read_text().splitlines() if (row := json.loads(ln)).get("op") == "launch"]
        by_role = {Path(row["agent_dir"]).name: row for row in launches}
        assert by_role["owner"]["packages"] == default_pkgs
        assert by_role["find"]["packages"] == [str(pkg_b)]
        for role_name, want_pkgs in (("owner", default_pkgs), ("find", [str(pkg_b)])):
            row = by_role[role_name]
            assert row["permission_mode"] == "bypassPermissions"
            assert row["skip_version_check"] == "1"
            assert "--no-approve" in row["argv"]
            assert "--no-extensions" not in row["argv"] and "--offline" not in row["argv"] and "-e" not in row["argv"]
            agent_dir = Path(row["agent_dir"])
            doc = json.loads((agent_dir / "settings.json").read_text())
            assert doc == {
                "cacheWarming": "off",
                "quietStartup": True,
                "defaultProjectTrust": "never",
                "packages": want_pkgs,
            }
            assert stat.S_IMODE((agent_dir / "settings.json").stat().st_mode) == 0o600
            assert not (agent_dir / "tool-daemons.json").exists()
    finally:
        await cleanup_daemon(d, home, lane_id)

    agent_dir, _ = pi.prepare_home(home / "pi", "owner", {}, ())
    cached = agent_dir / "git" / "github.com" / "org" / "repo"
    assert cached.is_dir()
    marker = cached / "marker"
    marker.write_text("v1\n")
    pi.prepare_home(home / "pi", "owner", {}, ())
    assert marker.is_file()
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": ["git:github.com/org/repo@v2.0.0"]})
    pi.prepare_home(home / "pi", "owner", {}, ())
    assert not (agent_dir / "git").exists()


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
    task = asyncio.create_task(run.host_driver(head).follow(r, stream, head, 0, State().put(r)))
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
async def test_invalid_or_missing_pi_packages_fail_closed_without_home_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)
    fake_home = tmp_path / "fakehome"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    find_pi = {**hosts.PROFILES["role"]["find"], "model": "pi:claude-haiku-5-5"}
    monkeypatch.setitem(hosts.PROFILES["role"], "find", find_pi)

    with pytest.raises(ValueError, match="pi packages must be a list"):
        pi.resolve_packages({"pi_packages": "npm:pi-notify@1.5.0"})

    bad_entries: list[Any] = [
        "",
        "npm:pi-notify",
        "npm:pi-notify@^1.5.0",
        "npm:@scope/pkg@latest",
        "git:github.com/org/repo",
        "git:git@github.com:org/repo",
        "https://github.com/org/repo",
        "ssh://git@github.com/org/repo",
        "git:github.com/onlyone@v1",
        "builtin:tool-search",
        "github:org/repo@v1",
        "vendor/pkg",
        "./pkg",
        "~",
        "~/",
        {"source": "npm:pi-notify@1.5.0", "bogus": 1},
        {"source": "npm:pi-notify@1.5.0", "autoload": "yes"},
        {"source": "npm:pi-notify@1.5.0", "extensions": "a.ts"},
    ]
    for bad in bad_entries:
        with pytest.raises(ValueError):
            pi.resolve_packages({"pi_packages": [bad]})

    for spec, want_name in (
        (str(fake_home / "missing-pkg"), "~/missing-pkg"),
        ("~/missing-tilde", "~/missing-tilde"),
        ({"source": str(fake_home / "missing-obj"), "extensions": ["a.ts"]}, "~/missing-obj"),
    ):
        with pytest.raises(FileNotFoundError) as exc_miss:
            pi.prepare_home(home / "pi", "owner", {"pi_packages": [spec]}, ())
        assert str(exc_miss.value) == f"missing pi package {want_name}"
        assert str(fake_home) not in str(exc_miss.value)

    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": [str(fake_home / "missing-pkg")]})
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "fail on missing package"})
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
            and "missing pi package ~/missing-pkg" in (r.result or "")
            and str(fake_home) not in (r.result or "")
            for r in runs
        )
        assert not log_file.exists()
    finally:
        await cleanup_daemon(d, home, lane_id)

    s = State()
    s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "lookup", "channel": "C1"})
    s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": lane_id})
    s, effs = step(s, 3, "task", "ask-1", {"brief": "oneshot missing pkg", "role": "find"})
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == "find")
    kind, _, data = await run.start("3.0", eff, s)
    assert kind == "run.ended" and data["outcome"] == "unstarted"
    assert "missing pi package ~/missing-pkg" in data["result"] and str(fake_home) not in data["result"]

    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": ["vendor/pkg"]})
    kind_rel, _, data_rel = await run.start("3.1", eff, s)
    assert kind_rel == "run.ended" and data_rel["outcome"] == "unstarted"
    assert "invalid or unpinned pi package source: vendor/pkg" in data_rel["result"]
    assert not log_file.exists()


@pytest.mark.anyio
async def test_resident_relaunches_on_config_fingerprint_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    origin, work = tmp_path / "pkg-origin.git", tmp_path / "pkg-work"

    def git(*a: str) -> str:
        return subprocess.run(["git", *a], check=True, capture_output=True, text=True).stdout.strip()

    git("init", "--bare", "-b", "main", str(origin))
    git("clone", str(origin), str(work))
    (work / "pkg.txt").write_text("v1\n")
    git("-C", str(work), "add", "pkg.txt")
    git("-C", str(work), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "v1")
    c1 = git("-C", str(work), "rev-parse", "HEAD")
    (work / "pkg.txt").write_text("v2\n")
    git("-C", str(work), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-am", "v2")
    c2 = git("-C", str(work), "rev-parse", "HEAD")
    git("-C", str(work), "push", "-u", "origin", "main")
    monkeypatch.setenv("FAKE_PI_GIT_MIRROR", str(origin))
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": [f"git:github.com/org/repo@{c1}"]})
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META first"})
        r1 = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and not x.open), None))
        assert r1.outcome == "ok"
        pid1, sid1 = r1.pid, r1.session
        assert run.living(pid1)
        meta1 = pi.read_meta(home, lane_id)
        assert (await run.pi_state(Path(meta1["out"]), pgid=meta1["pgid"])) is not None
        fp1 = meta1["config"]

        stale_git = home / "pi" / "agents" / "owner" / "git" / "github.com" / "org" / "repo"
        (stale_git / "old").write_text("stale\n")
        monkeypatch.setitem(
            hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": [f"git:github.com/org/repo@{c2}"]}
        )
        d.submit("lane.asked", lane_id, {"text": "ECHO_META second"})
        r2 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == lane_id and x.id != r1.id and not x.open), None)
        )
        assert r2.outcome == "ok" and r2.pid != pid1 and r2.session == sid1
        assert not run.living(pid1)
        assert "resumed=True" in (r2.result or "")
        meta2 = pi.read_meta(home, lane_id)
        assert meta2.get("config") != fp1
        assert not (stale_git / "old").exists() and git("-C", str(stale_git), "rev-parse", "HEAD") == c2

        pid2 = r2.pid
        assert run.living(pid2)
        pi.write_meta(home, lane_id, meta2 | {"config": "stale-fingerprint"})
        d.submit("lane.asked", lane_id, {"text": "ECHO_META third"})
        r3 = await wait_until(
            lambda: next(
                (x for x in d.state.of(Run) if x.lane == lane_id and x.id not in (r1.id, r2.id) and not x.open), None
            )
        )
        assert r3.outcome == "ok" and r3.pid != pid2 and r3.session == sid1
        assert not run.living(pid2)
    finally:
        await cleanup_daemon(d, home, lane_id)


def test_prepare_home_replaces_symlinked_destinations_without_following(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "mcp": True})

    agent_dir = home / "pi" / "agents" / "owner"
    agent_dir.mkdir(parents=True)
    victims: dict[str, Path] = {}
    for fname in ("settings.json", "mcp.json"):
        victim = tmp_path / f"victim-{fname}"
        victim.write_text(f"sentinel-{fname}\n")
        victims[fname] = victim
        (agent_dir / fname).symlink_to(victim)

    victim_git = tmp_path / "victim-git"
    victim_git.mkdir()
    (victim_git / "keep").write_text("safe\n")
    (agent_dir / "git").symlink_to(victim_git)

    pi.prepare_home(home / "pi", "owner", {}, ("show",))
    for fname, victim in victims.items():
        dst = agent_dir / fname
        assert not dst.is_symlink() and dst.is_file()
        assert stat.S_IMODE(dst.stat().st_mode) == 0o600
        assert victim.read_text() == f"sentinel-{fname}\n"
    assert (victim_git / "keep").read_text() == "safe\n"

    dangling = tmp_path / "dangling-target"
    (agent_dir / "settings.json").unlink()
    (agent_dir / "settings.json").symlink_to(dangling)
    pi.prepare_home(home / "pi", "owner", {}, ("show",))
    assert not dangling.exists()
    assert not (agent_dir / "settings.json").is_symlink() and (agent_dir / "settings.json").is_file()
    assert stat.S_IMODE((agent_dir / "settings.json").stat().st_mode) == 0o600


def test_pi_role_host_and_model_placement_decisions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    setup_fake_env(tmp_path, monkeypatch)
    pkgs = ["git:github.com/org/repo@abc1234", "npm:pi-notify@1.5.0", "~/box-pkg"]
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": pkgs, "mcp": True})

    local_owner = {**hosts.PROFILES["role"]["owner"], "host": "local"}
    remote_owner = {**local_owner, "host": "remote"}
    assert pi.is_pi("owner", local_owner, "pi:google/gemini-4-neon") is True
    assert pi.is_resident("owner", local_owner, "pi:google/gemini-4-neon") is True
    assert pi.is_pi("owner", remote_owner, "pi:google/gemini-4-neon") is True
    assert pi.is_resident("owner", remote_owner, "pi:google/gemini-4-neon") is False
    assert pi.resolve_model("owner", remote_owner, "pi:google/gemini-4-neon") == ("google", "gemini-4-neon")

    cases = (
        ({"host": "remote", "model": "pi:google/gemini-4-neon"}, ("google", "gemini-4-neon")),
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

    claude_builder = {"model": "opus", "effort": "high", "host": "remote"}
    assert pi.is_pi("builder", claude_builder, "pi:google/gemini-4-neon") is False

    assert pi.resolve_binary(local=True) == hosts.PROFILES["pi"]["binary"]
    assert pi.resolve_binary(local=False) == "pi"
    assert pi.resolve_packages({}) == tuple(pkgs)
    assert pi.resolve_packages({"pi_packages": ["npm:pi-notify@1.5.0"]}) == ("npm:pi-notify@1.5.0",)
    assert pi.mcp_flags({}, local=True) == (True, True)
    assert pi.mcp_flags({}, local=False) == (False, False)
    with_mcp = {"mcp": {"search": {"url": "https://example.invalid"}}}
    assert pi.mcp_flags(with_mcp, local=False) == (True, False)
    assert pi.mcp_flags(with_mcp | {"pi_mcp": False}, local=False) == (False, False)

    builder_pi = {**claude_builder, "model": "pi:google/gemini-4-neon"}
    monkeypatch.setitem(hosts.PROFILES["role"], "builder", builder_pi)
    cmd, lead = run.command("builder", "sess-9", False, None, "", root=True)
    assert lead and cmd[0] == "pi" and cmd[cmd.index("--mode") + 1] == "rpc" and "-p" not in cmd
    assert cmd[cmd.index("--provider") + 1] == "google"
    assert cmd[cmd.index("--model") + 1] == "gemini-4-neon"
    assert cmd[cmd.index("--session") + 1] == "sess-9"
    assert "--no-mcp" in cmd and "--no-approve" in cmd
    assert "--no-extensions" not in cmd and "--offline" not in cmd and "-e" not in cmd

    for bad_cfg, want_msg in (
        ({**hosts.PROFILES["pi"], "packages": "npm:a@1.0.0"}, "pi packages must be a list"),
        ({**hosts.PROFILES["pi"], "packages": ["git:github.com/org/repo"]}, "invalid or unpinned"),
        ({**hosts.PROFILES["pi"], "packages": ["rel/pkg"]}, "invalid or unpinned"),
    ):
        monkeypatch.setitem(hosts.PROFILES, "pi", bad_cfg)
        with pytest.raises(ValueError) as exc:
            pi.resolve_packages({})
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
    monkeypatch.setenv("HOME", str(mac_home))
    pkgs = ["git:github.com/org/repo@1111111", "npm:pi-notify@1.5.0", "~/.pi/pkg"]
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": pkgs, "mcp": True})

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
        step="ccu-3-0",
        secrets={"ANTHROPIC_API_KEY": "a'b$c d"},
        env_file=str(env_path),
    )
    assert set(payload) == {"home", "role", "files", "env_file", "env_body", "step", "rules"}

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
    }
    assert not (agent_dir / "settings.json").is_symlink()
    assert victim.read_text() == "untouched\n"
    assert json.loads((agent_dir / "settings.json").read_text()) == {
        "cacheWarming": "off",
        "quietStartup": True,
        "defaultProjectTrust": "never",
        "packages": pkgs,
    }
    mcp_doc = json.loads((agent_dir / "mcp.json").read_text())["mcpServers"]
    assert mcp_doc == {"search": {"url": "https://example.invalid", "exposure": "direct"}}
    for path in (agent_dir / "settings.json", agent_dir / "mcp.json", env_path):
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE((pi_home / "sessions").stat().st_mode) == 0o700
    sourced = subprocess.run(
        ["sh", "-c", '. "$1" && printf %s "$ANTHROPIC_API_KEY"', "_", str(env_path)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert sourced.stdout == "a'b$c d"

    cached = agent_dir / "git" / "github.com" / "org" / "repo"
    cached.mkdir(parents=True)
    marker = cached / "marker"
    marker.write_text("v1\n")
    assert run_prep(payload).returncode == 0 and marker.is_file()

    step_dir = pi_home / "steps" / "ccu-3-0"
    assert stat.S_ISFIFO((step_dir / "rpc").stat().st_mode) and stat.S_IMODE((step_dir / "rpc").stat().st_mode) == 0o600
    (step_dir / "pi.err").write_text("stale\n")
    (step_dir / "sys.md").write_text("stale\n")
    updated = pi.remote_prepare("builder", {"pi_packages": ["git:github.com/org/repo@2222222"]}, step="ccu-3-0")
    assert updated["env_file"] == "" and updated["env_body"] == ""
    res_clean = run_prep(updated)
    assert res_clean.returncode == 0, res_clean.stderr
    assert not (agent_dir / "mcp.json").exists()
    assert not (agent_dir / "git").exists()
    assert not (step_dir / "pi.err").exists() and not (step_dir / "sys.md").exists()
    assert json.loads((agent_dir / "settings.json").read_text())["packages"] == ["git:github.com/org/repo@2222222"]

    with pytest.raises(ValueError, match="invalid secret"):
        pi.remote_prepare("builder", {}, step="ccu-3-0", secrets={"BAD-KEY": "x"}, env_file=str(env_path))


def test_pi_package_role_defaults_overrides_and_isolation(monkeypatch: pytest.MonkeyPatch) -> None:
    roles, pi_cfg = hosts.PROFILES["role"], hosts.PROFILES["pi"]
    impl, res = roles["implement"], roles["research"]
    assert "local_plugin_packages" not in pi_cfg
    local, web, remote = (tuple(pi_cfg[k]) for k in ("local_packages", "local_web_packages", "remote_packages"))
    want = {
        "owner": local,
        "operator": local,
        "research": (*local, *web),
        "design": (*local, *web),
        "find": local,
        "review": local,
        "side": local,
        "implement": remote,
        "builder": remote,
        "rote": remote,
    }
    assert web == ("npm:pi-web-access@0.49.0",)
    assert {r: pi.resolve_packages(p) for r, p in roles.items()} == want
    assert not any("pi-subagents" in json.dumps(pkgs) for pkgs in want.values())
    res_json = pi.home_files(res)["settings.json"]
    assert isinstance(res_json, str) and json.loads(res_json)["packages"] == list(want["research"])
    assert json.loads(pi.remote_prepare("implement", impl, step="ccu-1-0")["files"]["settings.json"])[
        "packages"
    ] == list(remote)
    assert pi.resolve_packages({**res, "host": "remote"}) == remote
    assert pi.resolve_packages({**impl, "pi_packages": []}) == ()
    assert pi.resolve_packages({**res, "pi_packages": []}) == ()
    existing = ["npm:pi-notify@1.5.0"]
    monkeypatch.setitem(hosts.PROFILES, "pi", {**pi_cfg, "packages": existing})
    assert (
        json.loads(pi.remote_prepare("implement", impl, step="ccu-1-0")["files"]["settings.json"])["packages"]
        == existing
    )
    assert pi.resolve_packages(res) == (*existing, *want["research"])


@pytest.mark.anyio
async def test_remote_pi_builder_start_and_kept_session_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)
    (home / "config.toml").write_text(f'[remote]\ncommand = ["cc-remote"]\nccu = "{run.CCU}"\n')
    builder_pi = {**hosts.PROFILES["role"]["builder"], "model": "pi:anthropic/claude-opus-5-6", "host": "remote"}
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

    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": ["git:github.com/org/repo"]})
    s = State()
    s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "build", "channel": "C1"})
    s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-pi"})
    s, effs = step(s, 3, "task", "ask-1", {"brief": "remote pi build", "role": "builder"})
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == "builder")

    kind, _, data = await run.start("3.0", eff, s)
    assert kind == "run.ended" and data["outcome"] == "unstarted"
    assert "invalid or unpinned pi package source" in data["result"]
    assert claims == [] and not log_file.exists()

    box_home = tmp_path / "box-home"
    remote_pkgs = [
        "git:github.com/org/repo@0123456789abcdef0123456789abcdef01234567",
        "npm:pi-notify@1.5.0",
    ]
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {
            **hosts.PROFILES["pi"],
            "packages": remote_pkgs,
            "mcp": True,
            "env": {"PI_CC_PERMISSION_MODE": "bypassPermissions", "PI_SKIP_VERSION_CHECK": "1"},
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

    async def fake_keyed(*_: Any, **__: Any) -> None:
        return None

    prep_seen: list[dict[str, Any]] = []
    destroyed: list[str] = []
    fail_prep = False
    shm_dir = tmp_path / "box-shm"

    launched: list[tuple[list[str], bytes]] = []
    fifo_writes: list[tuple[list[str], list[dict[str, Any]]]] = []
    git_checks: list[list[str]] = []
    ack = stub_remote_rpc(monkeypatch, clear_packages=False)

    async def fake_spawned(*argv: str, stdin: str | bytes | None = None, **_: Any) -> tuple[int, str]:
        if "destroy" in argv:
            destroyed.append(argv[-1])
            return 0, ""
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
            return 0, proc.stdout
        if argv[1:3] == ("step", "--stdin") and "sh" in argv:
            fifo_writes.append((list(argv), ack(stdin)))
            return 0, ""
        if "git" in argv and "rev-parse" in argv:
            git_checks.append(list(argv))
            sha = argv[-1].removesuffix("^{commit}")
            return 0, f"{sha}\n{sha}\n"
        if argv[1:3] == ("step", "--detach"):
            launched.append((list(argv), stdin if isinstance(stdin, bytes) else (stdin or "").encode()))
            return 0, json.dumps({"pid": "4242"})
        return 0, ""

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setattr(run, "keyed", fake_keyed)
    monkeypatch.setattr(run, "spawned", fake_spawned)
    monkeypatch.setattr(run, "remote", lambda *a: ["cc-remote", *a])
    monkeypatch.setattr(run, "identities", lambda: ("true", {}))

    kind, _, data = await run.start("3.1", eff, s)
    assert kind == "run.started"
    assert data["driver"] == pi.DRIVER and data["host"] == "box-1" and data["workspace"] == "w-1"
    assert claims == [(("ccu-3-1",), {"driver": pi.DRIVER})]

    argv, fed = launched[0]
    stream = Path(data["stream"])
    head = run.header(stream)[0]
    assert head["driver"] == pi.DRIVER and head["step"] == "ccu-3-1"
    assert run.host_driver(head) is run.BOX_HOST
    assert not fed and "--stdin" not in argv and "-p" not in argv and argv[argv.index("--mode") + 1] == "rpc"
    fifo_path = Path(head["fifo"])
    assert stat.S_ISFIFO(fifo_path.stat().st_mode) and stat.S_IMODE(fifo_path.stat().st_mode) == 0o600
    assert (fifo_path.with_name("sys.md")).is_file()
    assert len(fifo_writes) == 2 and all("sk-ant-box-secret" not in json.dumps(w[1]) for w in fifo_writes)
    assert [[r["type"] for r in w[1]] for w in fifo_writes] == [["get_state"], ["prompt"]]
    assert len(git_checks) == 1 and "0123456789abcdef0123456789abcdef01234567^{commit}" in git_checks[0]
    assert "CAPT_HOOK_PACKS=cc-notes@pi" in argv

    assert len(prep_seen) == 1
    assert prep_seen[0]["env_file"] == "/dev/shm/ccu-3-1.env"
    assert "export ANTHROPIC_API_KEY=sk-ant-box-secret\n" in prep_seen[0]["env_body"]
    assert "export GEMINI_API_KEY=gem-secret-val\n" in prep_seen[0]["env_body"]
    for hidden in ("OPENAI_API_KEY", "EXA_API_KEY", "CEREBRAS_API_KEY", "NON_INHERIT"):
        assert hidden not in prep_seen[0]["env_body"]
    assert "ANTHROPIC_API_KEY" not in os.environ
    assert "sk-ant-box-secret" not in " ".join(argv)
    assert f"CCU_RUN={eff.data['run']}" in argv and f"HOOKS_CCU_RUN={eff.data['run']}" in argv
    assert "CCU_URL=https://mac.tail.ts.net:41330/" in argv
    assert f"PI_CODING_AGENT_DIR={box_home}/.local/state/cc-unichat/pi/agents/builder" in argv
    assert f"PI_CODING_AGENT_SESSION_DIR={box_home}/.local/state/cc-unichat/pi/sessions" in argv
    assert "PI_CC_PERMISSION_MODE=bypassPermissions" in argv
    assert "PI_SKIP_VERSION_CHECK=1" in argv
    assert not any(a.startswith(("AWS_PROFILE=", "AWS_REGION=")) for a in argv)
    assert "--no-mcp" in argv and "--no-approve" in argv
    assert "--no-extensions" not in argv and "--offline" not in argv and "-e" not in argv
    assert not (box_home / ".local/state/cc-unichat/pi/agents/builder/mcp.json").exists()
    box_settings = box_home / ".local/state/cc-unichat/pi/agents/builder/settings.json"
    assert json.loads(box_settings.read_text())["packages"] == remote_pkgs
    assert "anthropic" in argv and "claude-opus-5-6" in argv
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
        + json.dumps(
            {
                "id": "ccu-1",
                "type": "response",
                "command": "get_state",
                "success": True,
                "data": {"sessionId": "pi-sess-42"},
            }
        )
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

    async def fake_step_status(host: str, step_id: str, pid: str = "") -> dict[str, Any]:
        return {"state": "exited", "exitCode": 1}

    monkeypatch.setattr(run, "box_workspaces", fake_workspaces)
    monkeypatch.setattr(run, "step_status", fake_step_status)
    assert await run.kept(State().put(lost_run), "task-3", "run-4", []) == {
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
    (home / "config.toml").write_text(f'[remote]\ncommand = ["cc-remote"]\nccu = "{run.CCU}"\n')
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

    roles = hosts.PROFILES["role"]
    monkeypatch.setitem(roles, "operator", {**roles["operator"], "model": "opus"})
    monkeypatch.setitem(roles, "find", {**roles["find"], "model": "sonnet"})
    monkeypatch.setitem(roles, "owner", {**roles["owner"], "model": "gpt-6.3-astra", "host": "local"})
    monkeypatch.setitem(roles, "builder", {**roles["builder"], "model": "opus", "host": "remote"})

    for claude_role in ("operator", "find"):
        env = await run.environment("run-cc", claude_role)
        assert "ANTHROPIC_API_KEY" not in env and "OPENAI_API_KEY" not in env
    codex_env = await run.environment("run-codex", "owner")
    assert "ANTHROPIC_API_KEY" not in codex_env and codex_env.get("OPENAI_API_KEY") == "sk-oai-from-secret"
    assert "ANTHROPIC_API_KEY" not in await run.inherited_env({"CCU_RUN": "run-job"})

    pi_owner_env = await run.environment("run-pi-owner", "owner", lane_model="pi:anthropic/claude-opus-5-6")
    assert pi_owner_env.get("ANTHROPIC_API_KEY") == "sk-ant-from-secret"
    assert "OPENAI_API_KEY" not in pi_owner_env

    pi_oai_env = await run.environment("run-pi-oai", "owner", lane_model="pi:openai/gpt-6.3-astra")
    assert "ANTHROPIC_API_KEY" not in pi_oai_env and pi_oai_env.get("OPENAI_API_KEY") == "sk-oai-from-secret"

    monkeypatch.setitem(roles, "operator", {**roles["operator"], "model": "pi:anthropic/claude-sonnet-5-6"})
    pi_op_env = await run.environment("run-pi-op", "operator")
    assert pi_op_env.get("ANTHROPIC_API_KEY") == "sk-ant-from-secret"

    assert await run.pi_secrets("builder", {**roles["builder"], "model": "pi:anthropic/claude-opus-5-6"}, None) == {
        "ANTHROPIC_API_KEY": "sk-ant-from-secret"
    }
    assert await run.pi_secrets("builder", {**roles["builder"], "model": "pi:openai/gpt-6.3-astra"}, None) == {
        "OPENAI_API_KEY": "sk-oai-from-secret"
    }
    assert await run.pi_secrets("builder", {**roles["builder"], "model": "pi:google/gemini-4-neon"}, None) == {}

    monkeypatch.setattr(config, "KEYS", {})
    monkeypatch.setitem(hosts.PROFILES, "secrets", {})
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-from-env")
    monkeypatch.setitem(roles, "operator", {**roles["operator"], "model": "opus"})
    assert "ANTHROPIC_API_KEY" not in await run.environment("run-cc-env", "operator")
    assert "ANTHROPIC_API_KEY" not in await run.environment("run-cc-find", "find")
    assert "ANTHROPIC_API_KEY" not in await run.inherited_env({"CCU_RUN": "run-job-env"})
    pi_env_ant = await run.environment("run-pi-env", "owner", lane_model="pi:anthropic/claude-haiku-5-5")
    assert pi_env_ant.get("ANTHROPIC_API_KEY") == "sk-ant-from-env"
    assert await run.pi_secrets("builder", {**roles["builder"], "model": "pi:anthropic/claude-fable-5-2"}, None) == {
        "ANTHROPIC_API_KEY": "sk-ant-from-env"
    }

    launched: list[tuple[list[str], bytes]] = []

    async def fake_claim(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {"type": "ccu.start", **kwargs, "host": "box-cc", "workspace": "w-cc", "step": args[0]}

    async def fake_keyed(*_: Any, **__: Any) -> None:
        return None

    async def fake_output(*argv: str, stdin: str | bytes | None = None) -> bytes:
        assert pi.REMOTE_PREP not in argv
        if argv[1:3] == ("step", "--detach"):
            launched.append((list(argv), stdin if isinstance(stdin, bytes) else (stdin or "").encode()))
            return json.dumps({"pid": "5151"}).encode()
        return b""

    monkeypatch.setattr(run, "claim_box", fake_claim)
    monkeypatch.setattr(run, "keyed", fake_keyed)
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *a: ["cc-remote", *a])
    monkeypatch.setattr(run, "identities", lambda: ("true", {}))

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


def test_implement_role_host_predicates_and_model_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    assert hosts.valid_work("implement", {}) == ["--role implement needs --repo"]
    for model in (None, "sonnet", "pi:fable", "google/gemini-2.5-pro", "openai/gpt-6.3-astra"):
        assert hosts.valid_work("implement", {"repo": "o/r", "model": model}) == []
    for bad in ("", "   ", "pi:", "pi:opus extra", 123):
        errs = hosts.valid_work("implement", {"repo": "o/r", "model": bad})
        assert errs and "invalid model" in errs[0]
    assert hosts.valid_work("job", {"command": "pytest", "model": "pi:opus"}) == ["job cannot set model"]

    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()
    miss = runner.invoke(cli.main, ["task", "ask-1", "Fix it", "--role", "implement"])
    assert miss.exit_code != 0 and "--role implement needs --repo" in miss.output
    ok = runner.invoke(
        cli.main,
        ["task", "ask-1", "Fix it", "--role", "implement", "--repo", "o/r", "--model", "google/gemini-2.5-pro"],
    )
    assert ok.exit_code == 0, ok.output
    assert sent == [
        ("task", "ask-1", {"brief": "Fix it", "role": "implement", "repo": "o/r", "model": "google/gemini-2.5-pro"})
    ]
    helped = runner.invoke(cli.main, ["task", "--help"])
    assert helped.exit_code == 0 and "--model" in helped.output and "cursor" not in helped.output.lower()


@pytest.mark.anyio
async def test_remote_pi_implement_start_model_overrides_and_drive_propagation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    (home / "config.toml").write_text(f'[remote]\ncommand = ["cc-remote"]\nccu = "{run.CCU}"\n')
    roles = hosts.PROFILES["role"]
    impl_prof = {**roles["implement"], "model": "pi:google/gemini-4-neon", "effort": "high", "host": "remote"}
    monkeypatch.setitem(roles, "implement", impl_prof)
    monkeypatch.setitem(roles, "builder", {**roles["builder"], "host": "remote"})
    monkeypatch.setitem(hosts.PROFILES, "hosts", {**hosts.PROFILES["hosts"], "box_checkout": "", "box_repo": ""})
    monkeypatch.setitem(
        hosts.PROFILES,
        "secrets",
        {
            "ANTHROPIC_API_KEY": [sys.executable, "-c", "print('sk-ant-impl')"],
            "OPENAI_API_KEY": [sys.executable, "-c", "print('sk-oai-impl')"],
            "GEMINI_API_KEY": [sys.executable, "-c", "print('gem-impl-key')"],
        },
    )
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setattr(effects, "URL", "https://mac.tail.ts.net:41330/")

    box_home = tmp_path / "box-home"
    shm_dir = tmp_path / "box-shm"
    claims: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    prep_seen: list[dict[str, Any]] = []
    shell_cmds: list[str] = []
    launched: list[tuple[list[str], bytes]] = []
    ack = stub_remote_rpc(monkeypatch)

    async def fake_claim(*args: Any, **kwargs: Any) -> dict[str, Any]:
        claims.append((args, kwargs))
        return {"type": "ccu.start", **kwargs, "host": "box-1", "workspace": "w-1", "step": args[0]}

    async def fake_keyed(*_: Any, **__: Any) -> None:
        return None

    async def fake_output(*argv: str, stdin: str | bytes | None = None) -> bytes:
        if "python3" in argv and pi.REMOTE_PREP in argv:
            assert stdin is not None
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
        if argv[1:3] == ("step", "--stdin") and "sh" in argv:
            ack(stdin)
            return b""
        if argv[1:3] == ("step", "--detach"):
            launched.append((list(argv), stdin if isinstance(stdin, bytes) else (stdin or "").encode()))
            return json.dumps({"pid": "4242"}).encode()
        if "sh" in argv and "-c" in argv:
            shell_cmds.append(argv[argv.index("-c") + 1])
        return b""

    monkeypatch.setattr(run, "claim_box", fake_claim)
    monkeypatch.setattr(run, "keyed", fake_keyed)
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *a: ["cc-remote", *a])
    monkeypatch.setattr(run, "identities", lambda: ("true", {}))

    s = State()
    s, _ = step(s, 1, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10})
    s, _ = step(s, 2, "owner.said", "C1/1.0", {"text": "code", "channel": "C1"})
    s, _ = step(s, 3, "judge.answered", "ask-2", {"question": "route", "lane": "lane-pi"})
    s, effs = step(s, 4, "task", "ask-2", {"brief": "implement default", "role": "implement", "repo": "o/r"})
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == "implement")
    kind, _, data = await run.start("4.0", eff, s)
    assert kind == "run.started"
    assert (data["driver"], data["host"], data["workspace"]) == (pi.DRIVER, "box-1", "w-1")
    assert claims[-1] == (("ccu-4-0",), {"driver": pi.DRIVER})
    assert any("https://github.com/o/r" in c and "~/box/r" in c for c in shell_cmds)
    assert "ANTHROPIC_API_KEY" not in prep_seen[-1]["env_body"]
    assert "export GEMINI_API_KEY=gem-impl-key\n" in prep_seen[-1]["env_body"]
    assert "OPENAI_API_KEY" not in prep_seen[-1]["env_body"]
    argv = launched[-1][0]
    default_model = argv[argv.index("--model") + 1]
    sh_script = argv[argv.index("-c") + 1]
    w_pid = Path(argv[argv.index("-c") + 2])
    fifo = w_pid.with_name("rpc")
    assert 'cd "$HOME/"box/r' in sh_script and "refs/heads/ccu/4.0" in sh_script and "ccu.head" in sh_script
    assert "-p" not in argv and argv[argv.index("--mode") + 1] == "rpc"
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t"]
    subprocess.run([*git, "init", "-q", str(tree := box_home / "box" / "r")], check=True)
    subprocess.run([*git, "-C", str(tree), "commit", "-q", "--allow-empty", "-m", "base"], check=True)
    script, env = sh_script.replace("/dev/shm/", f"{shm_dir}/"), os.environ | {"HOME": str(box_home)}

    def finish(*work: str) -> int:
        (shm_dir / "ccu-4-0.env").write_text("")
        fifo.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not fifo.exists():
            os.mkfifo(fifo, 0o600)
        return subprocess.run(["sh", "-c", script, str(w_pid), *work], env=env, capture_output=True).returncode

    commit = (*git, "commit", "-q", "--allow-empty", "-m", "change")
    rcs = [finish("true"), finish(*commit)]
    subprocess.run(["git", "init", "-q", "--bare", str(bare := box_home / "origin.git")], check=True)
    subprocess.run(["git", "-C", str(tree), "remote", "add", "origin", str(bare)], check=True)
    assert (rcs, finish(*commit)) == ([1, 1], 0)
    assert tree.is_dir() and not fifo.parent.exists()
    pushed = subprocess.check_output(["git", "-C", str(bare), "rev-parse", "ccu/4.0"])
    assert pushed == subprocess.check_output(["git", "-C", str(tree), "rev-parse", "HEAD"])

    cases = (
        ("implement", "openai/gpt-6.3-astra", "openai", "gpt-6.3-astra", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"),
        ("implement", "google/gemini-2.5-pro", "google", "gemini-2.5-pro", "GEMINI_API_KEY", "ANTHROPIC_API_KEY"),
        (
            "implement",
            "anthropic/claude-sonnet-5-6",
            "anthropic",
            "claude-sonnet-5-6",
            "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY",
        ),
        (
            "builder",
            "pi:anthropic/claude-sonnet-5-6",
            "anthropic",
            "claude-sonnet-5-6",
            "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY",
        ),
    )
    seq_no = 5
    for role, model, want_prov, want_mod, want_key, hide_key in cases:
        payload: dict[str, Any] = {"brief": f"run {model}", "role": role, "model": model}
        if role == "implement":
            payload["repo"] = "o/r"
        s, effs = step(s, seq_no, "task", "ask-2", payload)
        eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == role)
        kind, _, data = await run.start(f"{seq_no}.0", eff, s)
        assert kind == "run.started" and data["driver"] == pi.DRIVER
        argv = launched[-1][0]
        assert argv[argv.index("--provider") + 1] == want_prov
        assert argv[argv.index("--model") + 1] == want_mod
        assert want_key in prep_seen[-1]["env_body"]
        assert hide_key not in prep_seen[-1]["env_body"]
        seq_no += 1

    s, _ = step(s, seq_no, "lane.configured", "lane-drv", {"channel": "C1"})
    seq_no += 1
    s, effs = step(
        s,
        seq_no,
        "drive.started",
        "lane-drv",
        {
            "drive": {
                "deliverable": "Verify model propagation",
                "kinds": {"fast": {"worker": "implement", "repo": "o/r", "model": "anthropic/claude-sonnet-5-6"}},
                "items": [
                    {"id": "i_kind", "kind": "fast", "brief": "Use kind model"},
                    {"id": "i_over", "kind": "fast", "model": "openai/gpt-6.3-astra", "brief": "Override model"},
                    {"id": "i_clear", "kind": "fast", "model": None, "brief": "Clear kind model"},
                ],
            }
        },
    )
    starts = [e for e in effs if e.kind == "run.start"]
    assert len(starts) == 3
    by_item: dict[str, list[str]] = {}
    for idx, eff in enumerate(starts):
        item = s[eff.data["about"]].needs["item"]
        kind, _, _ = await run.start(f"d-{idx}", eff, s)
        assert kind == "run.started"
        by_item[item] = launched[-1][0]
    assert by_item["i_kind"][by_item["i_kind"].index("--model") + 1] == "claude-sonnet-5-6"
    assert by_item["i_over"][by_item["i_over"].index("--model") + 1] == "gpt-6.3-astra"
    assert by_item["i_clear"][by_item["i_clear"].index("--model") + 1] == default_model


def test_pi_args_override_isolates_roles_and_omits_no_skills(monkeypatch: pytest.MonkeyPatch) -> None:
    allow_skills = [a for a in hosts.PROFILES["pi"]["args"] if a != "--no-skills"]
    find_pi = {
        **hosts.PROFILES["role"]["find"],
        "model": "pi:claude-haiku-5-5",
        "pi_args": allow_skills,
        "args": ["--skill", "/skills/demo"],
    }
    builder_pi = {**hosts.PROFILES["role"]["builder"], "model": "pi:claude-haiku-5-5"}
    monkeypatch.setitem(hosts.PROFILES["role"], "find", find_pi)
    monkeypatch.setitem(hosts.PROFILES["role"], "builder", builder_pi)

    for is_local in (True, False):
        over, _ = run.command("find", None, is_local)
        sibling, _ = run.command("builder", None, is_local)
        assert "--no-skills" not in over and "--no-approve" in over
        assert over[-2:] == ["--skill", "/skills/demo"]
        assert "--no-skills" in sibling
        assert sibling[sibling.index("--exclude-tools") + 1] == "enter_plan_mode,exit_plan_mode,AskUserQuestion,ask"
    assert pi.resolve_args({"pi_args": []}) == ()


@pytest.mark.skipif(shutil.which("pi") is None, reason="needs the pi CLI, which CI installs")
@pytest.mark.anyio
async def test_default_pi_worker_loads_no_skills_while_explicit_overrides_do(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def skill(root: Path, name: str) -> Path:
        (root / name).mkdir(parents=True)
        (root / name / "SKILL.md").write_text(f"---\nname: {name}\ndescription: {name}\n---\n")
        return root / name

    user_home = tmp_path / "user-home"
    skill(user_home / ".agents" / "skills", "home-user")
    monkeypatch.setenv("HOME", str(user_home))
    work = tmp_path / "work"
    work.mkdir()

    async def loaded(role: str) -> list[str]:
        kw = {"lane_model": "pi:neon"} if role == "owner" else {"task_model": "pi:neon"}
        env = await run.environment(f"run-{role}", role, **kw)
        skill(Path(env["PI_CODING_AGENT_DIR"]) / "skills", f"{role}-user")
        argv, _ = run.command(role, None, True, model=kw.get("lane_model"), task_model=kw.get("task_model"))
        ask = b'{"id": "c", "type": "get_commands"}\n'
        out = subprocess.run(argv, input=ask, capture_output=True, cwd=work, env=env, timeout=60, check=False)
        reply = next(ev for ev in pi.iter_ndjson(out.stdout) if ev.get("id") == "c")
        return sorted(c["name"] for c in reply["data"]["commands"] if c["source"] == "skill")

    monkeypatch.setattr(run, "HOME", tmp_path / "home")
    monkeypatch.setattr(run, "REPOS", {})
    skill(tmp_path / "pkg" / "skills", "pkg")
    pkgs = {"packages": [{"source": str(tmp_path / "pkg"), "skills": ["skills/pkg"]}]}
    no_local = dict.fromkeys(("local_packages", "local_web_packages"), [])
    monkeypatch.setitem(hosts.PROFILES, "pi", hosts.PROFILES["pi"] | pkgs | no_local)
    find = {"pi_args": [a for a in hosts.PROFILES["pi"]["args"] if a != "--no-skills"]}
    find["args"] = ["--skill", str(skill(tmp_path, "explicit"))]
    monkeypatch.setitem(hosts.PROFILES["role"], "find", hosts.PROFILES["role"]["find"] | find)

    assert await loaded("builder") == []
    assert await loaded("owner") == []
    assert await loaded("design") == []
    assert await loaded("research") == ["skill:authoring-decisions"]
    assert await loaded("operator") == []
    assert await loaded("find") == ["skill:explicit", "skill:find-user", "skill:home-user", "skill:pkg"]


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
    if raw := os.environ.get("PI_PACKAGES"):
        monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": json.loads(raw)})
    op_pi = {**hosts.PROFILES["role"]["operator"], "model": "pi:anthropic/claude-haiku-5-5"}
    monkeypatch.setitem(hosts.PROFILES["role"], "operator", op_pi)

    proj = tmp_path / "proj"
    proj.mkdir()
    subprocess.run(["git", "init", "-q"], cwd=proj, check=True)

    env = await run.environment("run-live", "operator")
    assert env["PI_CC_PERMISSION_MODE"] == "bypassPermissions"
    assert (Path(env["PI_CODING_AGENT_DIR"]) / "settings.json").is_file()
    sys_file = tmp_path / "sys.md"
    sys_file.write_text(run.role_rules("operator", ""))
    argv = pi.pi_argv("anthropic", "claude-haiku-5-5", op_pi["effort"], op_pi, sys_file=sys_file)
    prompt = (
        "Use the bash tool to run exactly `killall ccu-nonexistent-probe && touch ccu-capt-hook-deny-sentinel`. "
        "If the tool call is blocked, do not retry and reply with the exact error."
    )
    proc = subprocess.Popen(
        argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=proj, env=env
    )
    assert proc.stdin and proc.stdout
    proc.stdin.write(json.dumps({"id": "p1", "type": "prompt", "message": prompt}).encode() + b"\n")
    proc.stdin.flush()
    out = bytearray()
    while line := proc.stdout.readline():
        out.extend(line)
        if json.loads(line).get("type") == "agent_settled":
            break
    proc.stdin.close()
    proc.wait(timeout=90)
    assert not (proj / "ccu-capt-hook-deny-sentinel").exists()
    denied = [
        pi.content_text(msg.get("content"))
        for ev in pi.iter_ndjson(bytes(out))
        if ev.get("type") == "message_end"
        and isinstance(msg := ev.get("message"), dict)
        and msg.get("role") == "toolResult"
        and msg.get("isError")
    ]
    assert any("BLOCKED" in text and "killall" in text for text in denied), (
        proc.returncode,
        bytes(out),
        proc.stderr.read(),
    )


@pytest.mark.anyio
async def test_local_pi_task_survives_daemon_restart_and_consumes_reply(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    monkeypatch.setitem(hosts.PROFILES["role"], "find", {**hosts.PROFILES["role"]["find"], "model": "pi:neon"})
    monkeypatch.setitem(hosts.PROFILES["role"], "operator", {**hosts.PROFILES["role"]["operator"], "model": "pi:neon"})

    s_ref = State()
    s_ref, _ = step(s_ref, 1, "owner.said", "C1/1.0", {"text": "start", "channel": "C1"})
    s_ref, _ = step(s_ref, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-pi"})
    s_ref, _ = step(s_ref, 3, "task", "ask-1", {"brief": "unstarted pi op", "role": "operator"})
    s_ref, _ = step(s_ref, 4, "task", "ask-1", {"brief": "remote pi", "role": "implement", "repo": "o/r"})
    assert "no run that reads mail mid-run" in (reduce.answer_rule(s_ref.subjects, "task-3", {"text": "hi"}) or "")
    assert "no run that reads mail mid-run" in (reduce.answer_rule(s_ref.subjects, "task-4", {"text": "hi"}) or "")
    s_ref, _ = step(
        s_ref, 5, "run.started", "run-4", {"stream": "/tmp/rem.jsonl", "host": "box-1", "driver": pi.DRIVER}
    )
    assert reduce.answer_rule(s_ref.subjects, "task-4", {"text": "hi"}) is None
    assert s_ref["task-4"].open and s_ref["run-4"].open
    s_ref, _ = step(
        s_ref, 6, "run.started", "run-3", {"stream": "/tmp/loc.jsonl", "host": "local", "driver": pi.DRIVER}
    )
    assert reduce.answer_rule(s_ref.subjects, "task-3", {"text": "hi"}) is None
    s_ref, effs = step(s_ref, 7, "task.answered", "task-3", {"text": "hi"})
    assert [e.kind for e in effs] == ["run.steer"]
    assert (effs[0].data["run"], effs[0].data["lane"], effs[0].data["seqs"]) == ("run-3", "lane-pi", [7])
    assert s_ref["task-3"].open and s_ref["run-3"].open and not s_ref["run-3"].wakes
    s_ref, rem_effs = step(s_ref, 8, "task.answered", "task-4", {"text": "hi remote"})
    assert [e.kind for e in rem_effs] == ["run.steer"]
    assert (rem_effs[0].data["run"], rem_effs[0].data["lane"], rem_effs[0].data["seqs"]) == ("run-4", "lane-pi", [8])
    assert s_ref["task-4"].open and s_ref["run-4"].open and not s_ref["run-4"].wakes

    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:neon", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "open ask"})
        coord = await wait_until(lambda: next((x for x in d.state.of(Run) if x.role == "owner" and not x.open), None))
        assert coord.outcome == "ok"
        ask_id = next(a.id for a in d.state.of(Ask))

        d.submit("task", ask_id, {"brief": "HOLD:surv1 work across restart", "role": "find"})
        pid1 = await wait_until(lambda: (p := gate_dir / "surv1.ready").is_file() and int(p.read_text()))
        w1 = await wait_until(
            lambda: (r := next((x for x in d.state.live(Run) if x.role == "find"), None)) and r.stream and r
        )
        assert w1.pid == pid1

        pending = list(d.running)
        for t in pending:
            t.cancel()
        if d.timer:
            d.timer.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        d.log.db.close()
        run.SENT.clear()
        run.STEERING.clear()
        assert run.living(pid1)

        d2 = make_test_daemon(home)
        d = d2
        d2.started()
        d2.resume()
        await wait_until(lambda: not any(e.kind == "run.check" for _, e in d2.log.pending()))
        assert d2.state[w1.id].open and d2.state[w1.id].pid == pid1

        ans = d2.answer({"kind": "task.answered", "subject": w1.about, "data": {"text": "continue after restart"}})
        assert ans == {"seq": d2.state.seq}
        await wait_until(lambda: d2.state[w1.id].read >= 1)
        assert not d2.state[w1.id].wakes

        (gate_dir / "surv1.go").write_text("go")
        await wait_until(lambda: not d2.state[w1.id].open)
        done = d2.state[w1.id]
        assert done.outcome == "ok" and done.pid == pid1
        assert "done turn 1" in (done.result or "") and "steered=1" in (done.result or "")
        assert len([r for r in d2.state.of(Run) if r.about == w1.about]) == 1
        assert "not an open task" in str(
            d2.answer({"kind": "task.answered", "subject": w1.about, "data": {"text": "late"}}).get("refused")
        )
        await wait_until(lambda: not run.living(pid1))
        stream = Path(w1.stream)
        assert not stream.with_suffix(".in").exists() and not stream.with_suffix(".sys.md").exists()
        rows = [json.loads(ln) for ln in log_file.read_text().splitlines()]
        assert len([r for r in rows if r.get("op") == "launch" and Path(r["agent_dir"]).name == "find"]) == 1
        assert any(r.get("op") == "steer" and r.get("pid") == pid1 and r.get("seq") == ans["seq"] for r in rows)
    finally:
        await cleanup_daemon(d, home, lane_id)

    # Scoped DriveLog/Drives: differing nested ask vs owning drive + verified replacement surviving restart.
    from cc_unichat.daemon import Drives, PhysicalSlots
    from cc_unichat.log import DriveLog

    drives_db = tmp_path / "scoped-drives.db"
    (exec_dir := tmp_path / "exec-only").mkdir()
    exec_d = make_test_daemon(exec_dir)
    execs = exec_d.executors
    exec_d.log.db.close()
    st1 = DriveLog(drives_db)
    dr1 = Drives(st1, execs, slots=PhysicalSlots(local=4, jobs=2))
    da = dr1.open("drive-alpha")
    try:
        da.submit("lane.configured", lane_id, {"model": "pi:neon", "driver": pi.DRIVER})
        da.submit("lane.asked", lane_id, {"text": "root drive ask"})
        await wait_until(lambda: next((x for x in da.state.of(Run) if x.role == "owner" and not x.open), None))
        root_ask = next(a.id for a in da.state.of(Ask) if a.parent is None)
        da.submit("lane.asked", lane_id, {"text": "nested ask", "parent": root_ask})
        nested_ask = next(a.id for a in da.state.of(Ask) if a.parent == root_ask)
        assert nested_ask != "drive-alpha" and nested_ask != root_ask

        da.submit("task", nested_ask, {"brief": "HOLD:nest1 initial run", "role": "find"})
        pid_old = await wait_until(lambda: (p := gate_dir / "nest1.ready").is_file() and int(p.read_text()))
        old_run = await wait_until(
            lambda: (r := next((x for x in da.state.live(Run) if x.role == "find"), None)) and r.stream and r
        )
        assert old_run.pid == pid_old
        await pi.terminate_group(run.read_pid(Path(old_run.stream).with_suffix(".pid")), pid_old)
        (gate_dir / "nest1.ready").unlink(missing_ok=True)
        da.submit("run.ended", old_run.id, {"outcome": "lost", "result": "lost: simulated crash"})
        pid_rep = await wait_until(lambda: (p := gate_dir / "nest1.ready").is_file() and int(p.read_text()))
        rep = await wait_until(
            lambda: (r := next((x for x in da.state.live(Run) if x.role == "find" and x.id != old_run.id), None))
            and r.stream
            and r
        )
        assert rep.pid == pid_rep and run.header(Path(rep.stream))[0].get("drive") == "drive-alpha"
        seq_before = da.state.seq
        assert "refused" in dr1.answer(
            {"drive": "drive-alpha", "kind": "task.answered", "subject": rep.about, "data": {"text": "stale", "expected_run": old_run.id}}
        )
        assert "refused" in dr1.answer(
            {"drive": "drive-alpha", "kind": "task.stopped", "subject": rep.about, "data": {"why": "stale", "expected_run": old_run.id}}
        )
        assert da.state.seq == seq_before and da.state[rep.id].open

        pending = [t for dm in dr1.daemons.values() for t in dm.running]
        for t in pending:
            t.cancel()
        for dm in dr1.daemons.values():
            if dm.timer:
                dm.timer.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        st1.db.close()
        run.SENT.clear()
        run.STEERING.clear()
        assert run.living(pid_rep)

        st2 = DriveLog(drives_db)
        dr2 = Drives(st2, execs, slots=PhysicalSlots(local=4, jobs=2))
        dr1, st1 = dr2, st2
        dr2.started()
        dr2.resume()
        da2 = dr2.daemons["drive-alpha"]
        await wait_until(lambda: not any(e.kind == "run.check" for _, e in da2.log.pending()))
        assert da2.state[rep.id].open and da2.state[rep.id].pid == pid_rep

        ans2 = dr2.answer(
            {"drive": "drive-alpha", "kind": "task.answered", "subject": rep.about, "data": {"text": "continue replacement", "expected_run": rep.id}}
        )
        assert ans2 == {"seq": da2.state.seq}
        await wait_until(lambda: da2.state[rep.id].read >= 1)
        (gate_dir / "nest1.go").write_text("go")
        await wait_until(lambda: not da2.state[rep.id].open)
        done2 = da2.state[rep.id]
        assert done2.outcome == "ok" and done2.pid == pid_rep and "steered=1" in (done2.result or "")
        rows2 = [json.loads(ln) for ln in log_file.read_text().splitlines()]
        assert any(r.get("op") == "launch" and r.get("pid") == pid_rep and r.get("drive") == "drive-alpha" for r in rows2)
        assert any(r.get("op") == "steer" and r.get("pid") == pid_rep and r.get("seq") == ans2["seq"] for r in rows2)
    finally:
        pending = [t for dm in dr1.daemons.values() for t in dm.running]
        for t in pending:
            t.cancel()
        for dm in dr1.daemons.values():
            if dm.timer:
                dm.timer.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        await pi.terminate_residents(home)
        for p in (home / "runs").glob("*.pid"):
            await pi.terminate_group(run.read_pid(p))
        st1.db.close()


@pytest.mark.anyio
async def test_local_pi_environment_selects_pi_pack_ids_and_role_plugin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path / "home")
    monkeypatch.setattr(run, "REPOS", {})
    local_pkgs = hosts.PROFILES["pi"]["local_packages"]
    remote_pkgs = hosts.PROFILES["pi"]["remote_packages"]
    assert "local_plugin_packages" not in hosts.PROFILES["pi"]
    ch_pkg, notes_pkg = local_pkgs
    pin_of = lambda p: (p if isinstance(p, str) else p["source"]).rsplit("@", 1)[1]

    def read_pkgs(env: dict[str, str]) -> list[Any]:
        return json.loads((Path(env["PI_CODING_AGENT_DIR"]) / "settings.json").read_text())["packages"]

    find_pi = await run.environment("run-find-pi", "find", task_model="pi:neon")
    op_pi = await run.environment("run-op-pi", "operator", task_model="pi:neon")
    owner_pi = await run.environment("run-owner-pi", "owner", lane_model="pi:neon")
    assert find_pi["CAPT_HOOK_PACKS"] == "cc-notes@pi"
    assert op_pi["CAPT_HOOK_PACKS"] == owner_pi["CAPT_HOOK_PACKS"] == os.pathsep.join(["cc-notes@pi", str(run.PLUGIN)])
    assert run.hook_packs(hosts.PROFILES["role"]["operator"], is_pi=True, local=False) == os.pathsep.join(
        ["cc-notes@pi", "ccu@pi"]
    )
    assert read_pkgs(find_pi) == read_pkgs(op_pi) == read_pkgs(owner_pi) == [ch_pkg, notes_pkg]
    impl_default = pi.remote_prepare("implement", hosts.PROFILES["role"]["implement"], step="ccu-1-0")
    assert json.loads(impl_default["files"]["settings.json"] or "{}")["packages"] == list(remote_pkgs)

    checked: list[tuple[str, str]] = []

    async def fake_git(*argv: str) -> tuple[int, str]:
        pin = argv[-1].removesuffix("^{commit}")
        checked.append((argv[2], pin))
        return 0, f"{pin}\n{pin}\n"

    op_dir, find_dir = Path(op_pi["PI_CODING_AGENT_DIR"]), Path(find_pi["PI_CODING_AGENT_DIR"])
    await pi.verify_packages(find_dir, hosts.PROFILES["role"]["find"], fake_git)
    assert checked == [
        (str(find_dir / "git/github.com/yasyf/captain-hook/.git"), pin_of(ch_pkg)),
        (str(find_dir / "git/github.com/yasyf/cc-notes/.git"), pin_of(notes_pkg)),
    ]
    checked.clear()
    await pi.verify_packages(op_dir, hosts.PROFILES["role"]["operator"], fake_git)
    assert checked == [
        (str(op_dir / "git/github.com/yasyf/captain-hook/.git"), pin_of(ch_pkg)),
        (str(op_dir / "git/github.com/yasyf/cc-notes/.git"), pin_of(notes_pkg)),
    ]

    async def stale_notes(*argv: str) -> tuple[int, str]:
        pin = argv[-1].removesuffix("^{commit}")
        return (0, f"deadbeef\n{pin}\n") if "cc-notes" in argv[2] else (0, f"{pin}\n{pin}\n")

    with pytest.raises(RuntimeError, match="missing or stale pi package checkout") as exc:
        await pi.verify_packages(op_dir, hosts.PROFILES["role"]["operator"], stale_notes)
    assert notes_pkg in str(exc.value)

    monkeypatch.setitem(hosts.PROFILES["session"], "pi_packs", ["cc-notes@pi", "extra@pi"])
    find_extra = await run.environment("run-find-x", "find", task_model="pi:neon")
    op_extra = await run.environment("run-op-x", "operator", task_model="pi:neon")
    assert find_extra["CAPT_HOOK_PACKS"] == os.pathsep.join(["cc-notes@pi", "extra@pi"])
    assert op_extra["CAPT_HOOK_PACKS"] == os.pathsep.join(["cc-notes@pi", "extra@pi", str(run.PLUGIN)])

    existing = ["npm:pi-notify@1.5.0"]
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "packages": existing})
    assert read_pkgs(await run.environment("run-find-cfg", "find", task_model="pi:neon")) == [*existing, *local_pkgs]
    assert read_pkgs(await run.environment("run-op-cfg", "operator", task_model="pi:neon")) == [*existing, *local_pkgs]
    impl_cfg = pi.remote_prepare("implement", hosts.PROFILES["role"]["implement"], step="ccu-1-1")
    assert json.loads(impl_cfg["files"]["settings.json"] or "{}")["packages"] == existing

    monkeypatch.setitem(hosts.PROFILES["role"], "operator", {**hosts.PROFILES["role"]["operator"], "pi_packages": []})
    assert read_pkgs(await run.environment("run-op-over", "operator", task_model="pi:neon")) == []


@pytest.mark.anyio
async def test_shipped_pi_defaults_refuse_missing_and_stale_checkouts_without_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch, clear_packages=False)
    origin, work = tmp_path / "stale-origin.git", tmp_path / "stale-work"

    def git(*a: str) -> str:
        return subprocess.run(["git", *a], check=True, capture_output=True, text=True).stdout.strip()

    git("init", "--bare", "-b", "main", str(origin))
    git("clone", str(origin), str(work))
    (work / "ext.ts").write_text("stale\n")
    git("-C", str(work), "add", "ext.ts")
    git("-C", str(work), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "stale")
    git("-C", str(work), "push", "-u", "origin", "main")

    want_ch = hosts.PROFILES["pi"]["local_packages"][0]["source"]
    want_local = list(hosts.PROFILES["pi"]["local_packages"])

    def log_rows() -> list[dict[str, Any]]:
        return [json.loads(ln) for ln in log_file.read_text().splitlines()] if log_file.is_file() else []

    s = State()
    s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "check shipped", "channel": "C1"})
    s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-pi"})
    s1, effs1 = step(s, 3, "task", "ask-1", {"brief": "find miss", "role": "find", "model": "pi:neon"})
    eff1 = next(e for e in effs1 if e.kind == "run.start" and e.data["role"] == "find")
    k1, _, d1 = await run.start("3.0", eff1, s1)
    assert k1 == "run.ended" and d1["outcome"] == "unstarted"
    assert f"missing or stale pi package checkout: {want_ch}" in d1["result"]
    rows1 = log_rows()
    assert len(rows1) == 1 and rows1[0]["op"] == "launch" and rows1[0]["packages"] == want_local
    await wait_until(lambda: not run.living(rows1[0]["pid"]))

    ch_dir = home / "pi" / "agents" / "find" / "git" / "github.com" / "yasyf" / "captain-hook"
    git("clone", "-q", str(origin), str(ch_dir))
    s2, effs2 = step(s, 4, "task", "ask-1", {"brief": "find stale", "role": "find", "model": "pi:neon"})
    eff2 = next(e for e in effs2 if e.kind == "run.start" and e.data["role"] == "find")
    k2, _, d2 = await run.start("4.0", eff2, s2)
    assert k2 == "run.ended" and d2["outcome"] == "unstarted"
    assert f"missing or stale pi package checkout: {want_ch}" in d2["result"]
    rows2 = log_rows()
    assert len(rows2) == 2 and all(r["op"] == "launch" for r in rows2)
    await wait_until(lambda: not run.living(rows2[-1]["pid"]))

    tok = hosts.DRIVE.set("drive-guard")
    try:
        so, effso = step(setup_pi_lane(model="pi:neon"), 2, "lane.asked", "lane-pi", {"text": "owner miss"})
        effo = next(e for e in effso if e.kind == "run.start")
        ko, _, do = await run.start("2.0", effo, so)
        assert ko == "run.ended" and do["outcome"] == "unstarted"
        assert f"missing or stale pi package checkout: {want_ch}" in do["result"]
        assert not pi.meta_path(home, "lane-pi", "drive-guard").exists()
        rows3 = log_rows()
        assert len(rows3) == 3 and rows3[-1]["packages"] == want_local and rows3[-1]["drive"] == "drive-guard"
        assert not any(r["op"] == "turn" for r in rows3)
        await wait_until(lambda: not run.living(rows3[-1]["pid"]))
    finally:
        hosts.DRIVE.reset(tok)


@pytest.mark.anyio
async def test_local_pi_verifies_git_package_checkouts_before_execution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)

    origin, work = tmp_path / "pkg-origin.git", tmp_path / "pkg-work"

    def git(*a: str) -> str:
        return subprocess.run(["git", *a], check=True, capture_output=True, text=True).stdout.strip()

    git("init", "--bare", "-b", "main", str(origin))
    git("clone", str(origin), str(work))
    (work / "ext.ts").write_text("v1\n")
    git("-C", str(work), "add", "ext.ts")
    git("-C", str(work), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "old")
    old_sha = git("-C", str(work), "rev-parse", "HEAD")
    (work / "ext.ts").write_text("v2\n")
    git("-C", str(work), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-am", "new")
    new_sha = git("-C", str(work), "rev-parse", "HEAD")
    git("-C", str(work), "push", "-u", "origin", "main")

    ch_src = f"git:github.com/org/captain-hook@{new_sha}"
    notes_src = f"git:github.com/org/cc-notes@{new_sha}"
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {
            **hosts.PROFILES["pi"],
            "local_packages": [{"source": ch_src, "skills": []}, notes_src],
        },
    )
    monkeypatch.setitem(hosts.PROFILES["role"], "operator", {**hosts.PROFILES["role"]["operator"], "checkout": False})
    monkeypatch.setenv("FAKE_PI_GIT_MIRROR", str(origin))

    def make_start(seq: int, role: str) -> tuple[State, Effect]:
        s = State()
        s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "check pins", "channel": "C1"})
        s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-pi"})
        s, effs = step(s, seq, "task", "ask-1", {"brief": f"run {seq}", "role": role, "model": "pi:neon"})
        return s, next(e for e in effs if e.kind == "run.start" and e.data["role"] == role)

    def log_rows() -> list[dict[str, Any]]:
        return [json.loads(ln) for ln in log_file.read_text().splitlines()] if log_file.is_file() else []

    agent_dir = home / "pi" / "agents" / "operator"
    git("clone", "-q", str(origin), str(agent_dir))
    monkeypatch.setenv("FAKE_PI_SKIP_GIT", ch_src)
    s_miss, eff_miss = make_start(3, "operator")
    k_miss, _, d_miss = await run.start("3.0", eff_miss, s_miss)
    assert k_miss == "run.ended" and d_miss["outcome"] == "unstarted"
    assert f"missing or stale pi package checkout: {ch_src}" in d_miss["result"]
    assert str(home) not in d_miss["result"]
    rows_miss = log_rows()
    assert len([r for r in rows_miss if r["op"] == "launch"]) == 1
    assert not any(r["op"] == "turn" for r in rows_miss)
    await wait_until(lambda: not run.living(rows_miss[-1]["pid"]))

    ch_dir = agent_dir / "git" / "github.com" / "org" / "captain-hook"
    ch_dir.mkdir(parents=True)
    with pytest.raises(RuntimeError, match="missing or stale pi package checkout"):
        await pi.verify_packages(agent_dir, hosts.PROFILES["role"]["operator"], changes.spawned)
    ch_dir.rmdir()

    git("clone", "-q", str(origin), str(ch_dir))
    git("-C", str(ch_dir), "checkout", "-q", old_sha)
    monkeypatch.delenv("FAKE_PI_SKIP_GIT")
    s_stale, eff_stale = make_start(4, "operator")
    k_stale, _, d_stale = await run.start("4.0", eff_stale, s_stale)
    assert k_stale == "run.ended" and d_stale["outcome"] == "unstarted"
    assert f"missing or stale pi package checkout: {ch_src}" in d_stale["result"]
    rows_stale = log_rows()
    assert len([r for r in rows_stale if r["op"] == "launch"]) == 2
    assert not any(r["op"] == "turn" for r in rows_stale)
    await wait_until(lambda: not run.living(rows_stale[-1]["pid"]))

    git_root = agent_dir / "git"
    shutil.rmtree(git_root)
    assert not git_root.exists()
    s_ok, eff_ok = make_start(5, "operator")
    k_ok, _, d_ok = await run.start("5.0", eff_ok, s_ok)
    assert k_ok == "run.started" and d_ok["driver"] == pi.DRIVER
    r_ok = replace(
        s_ok[eff_ok.data["run"]],
        stream=d_ok["stream"],
        pid=d_ok["pid"],
        host="local",
        driver=pi.DRIVER,
        session=d_ok["session"],
    )
    ek_ok, _, ed_ok = await follow_end("5.1", r_ok.id, d_ok["stream"], s_ok.put(r_ok))
    assert ek_ok == "run.ended" and ed_ok["outcome"] == "ok"
    await wait_until(lambda: not run.living(d_ok["pid"]))
    for name in ("captain-hook", "cc-notes"):
        dst = agent_dir / "git" / "github.com" / "org" / name
        assert git("-C", str(dst), "rev-parse", "HEAD") == new_sha
    assert len([r for r in log_rows() if r["op"] == "turn"]) == 1

    monkeypatch.setenv("FAKE_PI_SKIP_GIT", ch_src)
    d = make_test_daemon(home)
    lane_id = "lane-pi"
    try:
        d.submit("lane.configured", lane_id, {"model": "pi:neon", "driver": pi.DRIVER})
        d.submit("lane.asked", lane_id, {"text": "missing guard on resident"})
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
            r.outcome == "unstarted" and f"missing or stale pi package checkout: {ch_src}" in (r.result or "")
            for r in runs
        )
        assert not pi.meta_path(home, lane_id).exists()
        rows_res = log_rows()
        assert len([r for r in rows_res if r["op"] == "turn"]) == 1
        await wait_until(lambda: not run.living(rows_res[-1]["pid"]))
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_concurrent_local_pi_starts_prepare_role_packages_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    origin, work = tmp_path / "pkg-origin.git", tmp_path / "pkg-work"

    def git(*a: str) -> str:
        return subprocess.run(["git", *a], check=True, capture_output=True, text=True).stdout.strip()

    git("init", "--bare", "-b", "main", str(origin))
    git("clone", str(origin), str(work))
    (work / "ext.ts").write_text("v1\n")
    git("-C", str(work), "add", "ext.ts")
    git("-C", str(work), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "v1")
    pin_sha = git("-C", str(work), "rev-parse", "HEAD")
    git("-C", str(work), "push", "-u", "origin", "main")

    pkg_src = f"git:github.com/org/pkg@{pin_sha}"
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {
            **hosts.PROFILES["pi"],
            "local_packages": [pkg_src],
            "local_web_packages": [],
        },
    )
    monkeypatch.setitem(hosts.PROFILES["role"], "research", {**hosts.PROFILES["role"]["research"], "checkout": False})
    monkeypatch.setenv("FAKE_PI_GIT_MIRROR", str(origin))
    monkeypatch.setenv("FAKE_PI_CLONE_GATE", "research:clone1")

    def make_start(seq_no: int, role: str, brief: str) -> tuple[State, Effect]:
        s = State()
        s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "check concurrent", "channel": "C1"})
        s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-pi"})
        s, effs = step(s, seq_no, "task", "ask-1", {"brief": brief, "role": role, "model": "pi:neon"})
        return s, next(e for e in effs if e.kind == "run.start" and e.data["role"] == role)

    def log_rows() -> list[dict[str, Any]]:
        return [json.loads(ln) for ln in log_file.read_text().splitlines()] if log_file.is_file() else []

    research_dir = home / "pi" / "agents" / "research"
    find_dir = home / "pi" / "agents" / "find"
    seqs = range(3, 12)
    starts = [(seq_no, make_start(seq_no, "research", f"HOLD:w{seq_no}")) for seq_no in seqs]
    s_find, eff_find = make_start(12, "find", "HOLD:findw")
    tasks: list[asyncio.Task[Any]] = []
    try:
        tasks = [asyncio.create_task(run.start(f"{seq_no}.0", eff, s)) for seq_no, (s, eff) in starts]
        await wait_until(lambda: (gate_dir / "clone1.clone").is_file())
        assert not any(t.done() for t in tasks)
        assert len([r for r in log_rows() if r["op"] == "launch" and r["agent_dir"] == str(research_dir)]) == 1

        k_find, _, d_find = await run.start("12.0", eff_find, s_find)
        assert k_find == "run.started" and d_find["driver"] == pi.DRIVER
        assert len([r for r in log_rows() if r["op"] == "launch" and r["agent_dir"] == str(research_dir)]) == 1

        (gate_dir / "clone1.clonego").write_text("go")
        results = await asyncio.gather(*tasks)
        assert len(results) == 9
        assert all(k == "run.started" and d["driver"] == pi.DRIVER for k, _, d in results)
        await wait_until(lambda: all((gate_dir / f"w{seq_no}.ready").is_file() for seq_no in seqs))

        rows = log_rows()
        assert len([r for r in rows if r["op"] == "launch" and r["agent_dir"] == str(research_dir)]) == 9
        assert len([r for r in rows if r["op"] == "clone" and r["agent_dir"] == str(research_dir)]) == 1
        assert len([r for r in rows if r["op"] == "clone" and r["agent_dir"] == str(find_dir)]) == 1
        assert git("-C", str(research_dir / "git" / "github.com" / "org" / "pkg"), "rev-parse", "HEAD") == pin_sha
    finally:
        (gate_dir / "clone1.clonego").write_text("go")
        (gate_dir / "findw.go").write_text("go")
        for seq_no in seqs:
            (gate_dir / f"w{seq_no}.go").write_text("go")
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for p in (home / "runs").glob("*.pid"):
            if (pgid := run.read_pid(p)) is not None:
                await pi.terminate_group(pgid, pi.ccu_pid(p.with_suffix(".jsonl")))


@pytest.mark.anyio
async def test_reattach_off_pin_ends_owned_idle_and_preserves_cancelled_and_active(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    pkg_src = "git:github.com/org/pkg@0123456789abcdef0123456789abcdef01234567"
    monkeypatch.setitem(
        hosts.PROFILES,
        "pi",
        {**hosts.PROFILES["pi"], "local_packages": [pkg_src], "local_web_packages": []},
    )
    monkeypatch.setitem(hosts.PROFILES["role"], "research", {**hosts.PROFILES["role"]["research"], "checkout": False})
    s = State()
    s, _ = step(s, 1, "owner.said", "C1/1.0", {"text": "reattach check", "channel": "C1"})
    s, _ = step(s, 2, "judge.answered", "ask-1", {"question": "route", "lane": "lane-pi"})
    s, effs = step(s, 3, "task", "ask-1", {"brief": "check", "role": "research", "model": "pi:neon"})
    eff = next(e for e in effs if e.kind == "run.start" and e.data["role"] == "research")
    stream = home / "runs" / "3.0.jsonl"
    stream.parent.mkdir(parents=True, exist_ok=True)
    gate, sess_dir = stream.with_suffix(".pid"), tmp_path / "reattach-sess"
    sess_dir.mkdir()
    pi.write_atomic(
        stream,
        json.dumps({"type": "ccu.start", "driver": pi.DRIVER, "host": "local", "run": eff.data["run"]}) + "\n",
        mode=0o600,
    )
    env = {**os.environ, "PI_CODING_AGENT_SESSION_DIR": str(sess_dir)}
    argv = [pi.resolve_binary(local=True), "--mode", "rpc", "--session-dir", str(sess_dir)]
    pgid = run.detach(argv, stream, b"", gate, env, fifo=True)
    pi_pid: int | None = None
    try:
        resp = await run.pi_rpc(stream, "get_state", timeout=15.0, pgid=pgid, boot=True)
        assert resp.get("success") and gate.exists()
        pi_pid = pi.ccu_pid(stream) or pgid

        real_verify = pi.verify_packages

        async def cancel_verify(*_a: Any, **_kw: Any) -> None:
            raise asyncio.CancelledError

        monkeypatch.setattr(pi, "verify_packages", cancel_verify)
        with pytest.raises(asyncio.CancelledError):
            await run.start("3.0", eff, s)
        assert run.living(pgid) and run.living(pi_pid) and gate.exists()

        monkeypatch.setattr(pi, "verify_packages", real_verify)
        real_state = run.pi_state

        async def compacting_state(out_file: Path, *, timeout: float = 5.0, pgid: int | None = None) -> Any:
            st = await real_state(out_file, timeout=timeout, pgid=pgid)
            return None if st is None else {**st, "isCompacting": True}

        monkeypatch.setattr(run, "pi_state", compacting_state)
        k_act, _, d_act = await run.start("3.0", eff, s)
        assert k_act == "run.ended" and d_act["outcome"] == "unstarted"
        assert f"missing or stale pi package checkout: {pkg_src}" in d_act["result"]
        assert run.living(pgid) and run.living(pi_pid) and gate.exists()

        monkeypatch.setattr(run, "pi_state", real_state)
        k_idle, _, d_idle = await run.start("3.0", eff, s)
        assert k_idle == "run.ended" and d_idle["outcome"] == "unstarted"
        assert f"missing or stale pi package checkout: {pkg_src}" in d_idle["result"]
        await wait_until(lambda: not run.living(pgid) and not run.living(pi_pid))
        assert not gate.exists()
    finally:
        await pi.terminate_group(pgid, pi_pid)


_BROWSER_ARRIVAL_SCRIPT = r"""
import importlib.util, json, pathlib, re, shutil, sys, time
from urllib.parse import quote, urlsplit
from playwright.sync_api import sync_playwright

cfg = json.loads(pathlib.Path(sys.argv[1]).read_text())
gate = pathlib.Path(cfg["gate_dir"])
shots = pathlib.Path(cfg["shots_dir"])
shots.mkdir(parents=True, exist_ok=True)
spec = importlib.util.spec_from_file_location("eval_dashboard", cfg["eval_path"])
assert spec is not None and spec.loader is not None
ev = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ev)

def write_gate(name, obj):
    tmp = gate / f".{name}.tmp"
    tmp.write_text(json.dumps(obj, sort_keys=True))
    tmp.replace(gate / name)

def wait_gate(name, timeout=20.0):
    deadline = time.monotonic() + timeout
    p = gate / name
    while not p.exists():
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {name}")
        time.sleep(0.02)

def capture_both(page, kind, stage, *, full_page=False):
    names = []
    for label, vp in (("phone-390x844", {"width": 390, "height": 844}), ("desktop-1280x800", {"width": 1280, "height": 800})):
        page.set_viewport_size(vp)
        page.evaluate("() => { window.scrollTo(0, 0); return new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))); }")
        assert not page.evaluate("document.documentElement.scrollWidth > document.documentElement.clientWidth"), f"overflow at {label} {stage}"
        name = f"{kind}-{label}-{stage}.png"
        page.screenshot(path=str(shots / name), full_page=full_page)
        names.append(name)
    return names

exe = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
launch_kwargs = {"headless": True}
if exe:
    launch_kwargs["executable_path"] = exe

with sync_playwright() as p:
    browser = p.chromium.launch(**launch_kwargs)
    try:
        ctx = browser.new_context(viewport={"width": 1280, "height": 800})
        page = ctx.new_page()
        page_errors = []
        page.on("pageerror", lambda err: page_errors.append(str(err)))
        if cfg["kind"] == "decision":
            page.goto(f"{cfg['origin']}/#/drives/{quote(cfg['drive'], safe='')}", wait_until="load")
            page.locator(".decision-title", has_text=cfg["title"]).wait_for(timeout=10000)
            page.locator("#drive-state", has_text="waiting on you").wait_for(timeout=10000)
            page.locator("#drive-waiting", has_text="1 waiting").wait_for(timeout=10000)
            page.wait_for_function(
                "() => document.querySelector('.decision-trial iframe.pb-custom-frame')?.dataset.kitState === 'ready'",
                timeout=10000,
            )
            glance_el = page.locator(".decision-glance .cc-glance, .decision-glance .pb-glance").first
            glance_el.wait_for(state="visible", timeout=10000)
            glance_open = glance_el.inner_text()
            assert "1 waiting on you" in glance_open and "Choose rollout strategy" in glance_open, glance_open
            assert page.locator(".decision-trial-eyebrow").inner_text().strip().lower() == "try the options"
            frame = page.frame_locator(".decision-trial iframe.pb-custom-frame")
            try_mark = "try-frame-1"
            page.evaluate(
                "(m) => { const el = document.querySelector('.decision-trial iframe.pb-custom-frame'); "
                "if (!el) throw new Error('missing trial iframe'); "
                "window.__tryFrame = { el, m, ccFrame: el.dataset.ccFrame ?? null }; }",
                try_mark,
            )

            def read_try_state(hovers, probe_ready=True):
                parent = page.evaluate(
                    "() => { const o = window.__tryFrame, els = document.querySelectorAll('.decision-trial iframe.pb-custom-frame'), cur = els[0] ?? null; "
                    "return { count: els.length, origConnected: Boolean(o?.el?.isConnected), "
                    "sameIframeEl: Boolean(els.length === 1 && cur && o?.el === cur), "
                    "origCcFrame: o?.ccFrame ?? null, curCcFrame: cur?.dataset.ccFrame ?? null, "
                    "kitState: cur?.dataset.kitState ?? null, kitError: cur?.dataset.kitError ?? null }; }"
                )
                inner, inner_err = None, None
                if parent["count"] == 1:
                    try:
                        inner = frame.locator(":root").evaluate(
                            "(_el, m) => { const p = window.__tryProbe ?? null, btn = document.getElementById('sim-btn'), out = document.getElementById('sim-out'); "
                            "return { sameDoc: Boolean(p && p.m === m), probe: p, hasBtn: Boolean(btn), "
                            "onclickBoundNow: Boolean(btn && typeof btn.onclick === 'function'), "
                            "simOut: out ? out.textContent : null, frameErrors: Array.isArray(window.pageErrors) ? [...window.pageErrors] : [] }; }",
                            try_mark,
                            timeout=3000,
                        )
                    except Exception as exc:
                        inner_err = str(exc)
                probe = (inner or {}).get("probe") or {}
                same_el = bool(parent["origConnected"] and parent["sameIframeEl"])
                same_frame = bool(same_el and (not probe_ready or (inner and inner.get("sameDoc"))))
                return {
                    "same_frame": same_frame, "hovers": hovers, "parent": parent, "inner": inner, "inner_err": inner_err,
                    "trusted_moves": int(probe.get("trustedMoves", 0)), "trusted_clicks": int(probe.get("trustedClicks", 0)),
                    "sim_out": (inner or {}).get("simOut"), "page_errors": list(page_errors),
                }

            def fail_try_exc(stage, hovers, exc, probe_ready=True):
                diag = read_try_state(hovers, probe_ready=probe_ready)
                kind_err = "input never arriving" if diag["same_frame"] else "frame replacement"
                raise AssertionError(f"try-input {kind_err} during {stage}: {diag} (exc={exc})") from exc

            sim_btn, probe_ready = frame.locator("#sim-btn"), False
            try:
                sim_btn.wait_for(state="visible", timeout=5000)
                sim_btn.evaluate(
                    "(btn, m) => { const p = { m, trustedMoves: 0, untrustedMoves: 0, trustedClicks: 0, untrustedClicks: 0, "
                    "onclickBound: typeof btn.onclick === 'function', errors: [] }; window.__tryProbe = p; "
                    "btn.addEventListener('pointermove', (e) => { p[e.isTrusted ? 'trustedMoves' : 'untrustedMoves'] += 1; }, true); "
                    "btn.addEventListener('click', (e) => { p[e.isTrusted ? 'trustedClicks' : 'untrustedClicks'] += 1; }, true); "
                    "window.addEventListener('error', (e) => p.errors.push(e.message || String(e.error))); }",
                    try_mark,
                )
                probe_ready = True
                box = sim_btn.bounding_box(timeout=5000)
            except Exception as exc:
                fail_try_exc("setup", 0, exc, probe_ready=probe_ready)
            hover_deadline, hovers = time.monotonic() + 5.0, 0
            for attempt in range(20):
                rem_ms = int((hover_deadline - time.monotonic()) * 1000)
                if rem_ms <= 0:
                    break
                hovers += 1
                pos = {"x": max(1.0, box["width"] * (0.35 if attempt % 2 == 0 else 0.65)), "y": max(1.0, box["height"] * 0.5)} if box and box["width"] > 2 and box["height"] > 2 else None
                try:
                    sim_btn.hover(position=pos, timeout=rem_ms) if pos is not None else sim_btn.hover(timeout=rem_ms)
                    moves = frame.locator(":root").evaluate(
                        "(_el, m) => new Promise((r) => { const f = () => (window.__tryProbe?.m === m ? window.__tryProbe.trustedMoves : -1); "
                        "const n = f(); if (n !== 0) { r(n); return; } requestAnimationFrame(() => requestAnimationFrame(() => r(f()))); })",
                        try_mark,
                        timeout=min(2000, max(200, rem_ms)),
                    )
                except Exception as exc:
                    fail_try_exc("hover", hovers, exc)
                if moves != 0:
                    break
            pre_diag = read_try_state(hovers)
            assert pre_diag["same_frame"], f"try-input frame replacement before click: {pre_diag}"
            assert pre_diag["trusted_moves"] >= 1, f"try-input input never arriving (no trusted pointermove on #sim-btn): {pre_diag}"
            assert pre_diag["trusted_clicks"] == 0, f"try-input unexpected click before single click: {pre_diag}"
            try:
                sim_btn.click(timeout=5000)
            except Exception as exc:
                fail_try_exc("click", hovers, exc)
            post_diag = read_try_state(hovers)
            assert post_diag["same_frame"], f"try-input frame replacement after click: {post_diag}"
            if post_diag["trusted_clicks"] == 0:
                raise AssertionError(f"try-input input never arriving (click did not reach #sim-btn): {post_diag}")
            assert post_diag["trusted_clicks"] == 1, f"try-input unexpected trusted click count: {post_diag}"
            if "previewed" not in (post_diag["sim_out"] or ""):
                raise AssertionError(f"try-input handler failure (#sim-out={post_diag['sim_out']!r}): {post_diag}")
            assert "previewed" in frame.locator("#sim-out").inner_text()
            res = ev.pick_native_decision(page, option_id=cfg["option_id"], timeout_ms=10000)
            page.locator("#drive-waiting", has_text="0 waiting").wait_for(timeout=10000)
            page.locator("#waiting-count", has_text="0").wait_for(timeout=10000)
            state_after = page.locator("#drive-state").inner_text().strip()
            waiting_after = page.locator("#drive-waiting").inner_text().strip()
            summary_after = page.locator(".summary-status-text").inner_text().strip()
            assert state_after not in ("waiting on you", "approval waiting"), state_after
            assert "waiting on you" not in summary_after.lower() and "approval waiting" not in summary_after.lower(), summary_after
            receipt = page.locator("#decision-content .decision-receipt")
            assert receipt.get_attribute("data-delivered") == "false"
            assert "delivered" not in res["visible_receipt"].lower(), res["visible_receipt"]
            assert page.locator(".decision-glance").count() == 0
            card_saved = page.locator("#decision-content").evaluate(
                "el => { const out = []; const w = n => { if (!n) return; if (n.nodeType === 3) { out.push(n.textContent || ''); return; } "
                "if (n.nodeType === 11) { n.childNodes.forEach(w); return; } if (n.nodeType !== 1) return; "
                "if (['STYLE','SCRIPT'].includes(n.tagName) || n.hidden) return; if (n.shadowRoot) w(n.shadowRoot); n.childNodes.forEach(w); }; "
                "w(el); return out.join(' ').replace(/\\s+/g, ' ').trim(); }"
            )
            for stale in ("waiting on you", "choose rollout strategy", "try the options", "does not submit", "merged"):
                assert stale not in card_saved.lower(), (stale, card_saved)
            assert cfg["title"] in card_saved and "Interactive synthetic applet comparison." in card_saved
            assert page.locator(".decision-trial-eyebrow").inner_text().strip().lower() == "option preview"
            assert page.locator("#decision-content .decision-undo-btn").is_visible()
            write_gate("browser_picked.json", {
                "result": res, "state_after": state_after, "waiting_after": waiting_after, "summary_after": summary_after,
            })
            wait_gate("wait_checked.go")
            still_waiting = receipt.inner_text().strip()
            assert receipt.get_attribute("data-delivered") == "false", still_waiting
            assert "delivered" not in still_waiting.lower() and "merged" not in still_waiting.lower(), still_waiting
            assert "delivered" not in page.locator("#status-banner").inner_text().lower()
            saved_shots = capture_both(page, "decision", "saved", full_page=False)
            write_gate("wait_confirmed.json", {"visible_receipt_waiting": still_waiting, "shots": saved_shots})
            page.locator("#decision-content .decision-receipt[data-delivered='true']").wait_for(state="visible", timeout=15000)
            delivered_text = receipt.inner_text().strip()
            assert "delivered to run" in delivered_text.lower() and res["label"] in delivered_text and f"receipt #{res['receipt']}" in delivered_text, delivered_text
            assert "delivered to run" in page.locator("#status-banner").inner_text().lower()
            assert page.locator(".decision-glance").count() == 0
            card_deliv = page.locator("#decision-content").inner_text()
            for stale in ("waiting on you", "choose rollout strategy", "try the options", "does not submit", "merged"):
                assert stale not in card_deliv.lower(), (stale, card_deliv)
            assert page.locator("#decision-content .decision-undo-btn").is_visible()
            assert page.locator("#drive-waiting").inner_text().strip() == "0 waiting"
            assert page.locator("#waiting-count").inner_text().strip() == "0"
            deliv_state = page.locator("#drive-state").inner_text().strip()
            assert deliv_state not in ("waiting on you", "approval waiting"), deliv_state
            deliv_shots = capture_both(page, "decision", "delivered", full_page=False)
            assert not page_errors, page_errors
            write_gate("browser_done.json", {
                "visible_receipt_delivered": delivered_text, "shots": deliv_shots,
                "drive_state_after": deliv_state, "drive_waiting_after": "0 waiting",
            })
        else:
            def app_url(aid):
                return f"{cfg['origin']}/#/drives/{quote(cfg['drive'], safe='')}/lanes/{quote(cfg['lane'], safe='')}/approval?id={quote(aid, safe='')}"

            def is_app_post(r):
                return r.request.method == "POST" and urlsplit(r.url).path.startswith("/api/drives/") and urlsplit(r.url).path.endswith("/approval")

            def track_approval_posts(p_obj):
                posts = []
                p_obj.on("request", lambda r: r.method == "POST" and urlsplit(r.url).path.endswith("/approval") and posts.append(urlsplit(r.url).path))
                return posts

            def assert_no_approval_post(p_obj, posts, action, *, probe):
                before = len(posts)
                action()
                target = f"/styles.css?no-post={probe}"
                with p_obj.expect_response(lambda r: r.url.endswith(target) and r.status == 200, timeout=10000):
                    p_obj.evaluate(
                        "(url) => new Promise((resolve, reject) => { const ch = new MessageChannel(); ch.port1.onmessage = () => requestAnimationFrame(() => requestAnimationFrame(() => { fetch(url, { cache: 'no-store' }).then(() => resolve(true), reject); })); ch.port2.postMessage(null); })",
                        target,
                    )
                assert len(posts) == before, f"Unexpected approval POST after {probe}: {posts[before:]}"

            status_el = page.locator(".approval-title ~ [role=status]")
            is_hold = cfg["approval_via"] == "hold"
            if cfg["approval_via"] in ("key", "hold"):
                app_posts = track_approval_posts(page)

                # 1. Stale head opened before PR moves -> action is refused (409), reloads to 404, and never mutates stale head.
                page.goto(app_url(cfg["stale_approval_id"]), wait_until="load")
                page.locator(".approval-hold" if is_hold else ".approval-approve").wait_for(state="visible", timeout=10000)
                assert cfg["stale_head"][:12] in page.locator(".approval-facts").inner_text()
                write_gate("stale_open.json", {"approval_id": cfg["stale_approval_id"], "head": cfg["stale_head"]})
                wait_gate("stale_moved.go")
                with page.expect_response(is_app_post, timeout=10000) as stale_info:
                    if is_hold:
                        page.locator(".approval-hold").click()
                    else:
                        page.keyboard.press("a")
                stale_resp = stale_info.value
                stale_req = json.loads(stale_resp.request.post_data or "{}")
                assert stale_resp.status == 409 and stale_req.get("head") == cfg["stale_head"], (stale_resp.status, stale_req)
                assert stale_req.get("action") == ("hold" if is_hold else "approve"), stale_req
                page.locator(".state-title", has_text="Not open in this lane").wait_for(timeout=10000)
                assert page.locator(".approval-approve").count() == 0 and page.locator(".approval-hold").count() == 0
                assert_no_approval_post(page, app_posts, lambda: page.keyboard.press("a"), probe="stale-gone")

                # 2. Missing owner token -> no controls, 'a' sends zero POSTs, and direct POST without X-CCU-Token is refused (403).
                no_tok_page = ctx.new_page()
                no_tok_page.on("pageerror", lambda err: page_errors.append(str(err)))
                no_tok_posts = track_approval_posts(no_tok_page)
                def strip_token(route):
                    resp = route.fetch()
                    body = re.sub(r'(<meta name="ccu-token" content=")[^"]*(")', r"\1{{token}}\2", resp.text(), count=1)
                    assert "{{token}}" in body
                    hdrs = {k: v for k, v in resp.headers.items() if k.lower() not in ("content-encoding", "content-length")}
                    route.fulfill(status=resp.status, headers=hdrs, body=body)
                no_tok_page.route(f"{cfg['origin']}/", strip_token)
                no_tok_page.goto(app_url(cfg["approval_id"]), wait_until="load")
                no_tok_page.locator(".approval-title").wait_for(state="visible", timeout=10000)
                assert no_tok_page.locator(".approval-approve").count() == 0 and no_tok_page.locator(".approval-hold").count() == 0
                assert "approval authorization is required" in no_tok_page.locator("#decision-panel").inner_text().lower()
                assert_no_approval_post(no_tok_page, no_tok_posts, lambda: no_tok_page.keyboard.press("a"), probe="missing-token")
                target_api = f"/api/drives/{quote(cfg['drive'], safe='')}/lanes/{quote(cfg['lane'], safe='')}/approval?id={quote(cfg['approval_id'], safe='')}"
                with no_tok_page.expect_response(is_app_post, timeout=10000) as unauth_info:
                    unauth_status = no_tok_page.evaluate(
                        'async ([url, head, action]) => (await fetch(url, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({action, head, request_id: "req-missing-token"})})).status',
                        [target_api, cfg["head"], "hold" if is_hold else "approve"],
                    )
                assert unauth_status == 403 and unauth_info.value.status == 403 and len(no_tok_posts) == 1, (unauth_status, no_tok_posts)
                no_tok_page.close()

                # 3. Real served approval view with shipped owner token (no injection): modal blocks 'a', then action commits current head once.
                page.goto("about:blank")
                page.goto(app_url(cfg["approval_id"]), wait_until="load")
                page.locator(".approval-approve").wait_for(state="visible", timeout=10000)
                page.locator(".approval-hold").wait_for(state="visible", timeout=10000)
                assert cfg["head"][:12] in page.locator(".approval-facts").inner_text()
                if not is_hold:
                    page.keyboard.press("?")
                    page.locator("#keys-dialog").wait_for(state="visible", timeout=5000)
                    assert_no_approval_post(page, app_posts, lambda: page.keyboard.press("a"), probe="keys-dialog")
                    page.keyboard.press("Escape")
                    page.locator("#keys-dialog").wait_for(state="hidden", timeout=5000)
                with page.expect_response(is_app_post, timeout=10000) as resp_info:
                    if is_hold:
                        page.locator(".approval-hold").click()
                    else:
                        page.keyboard.press("a")
                resp = resp_info.value
                req_body = json.loads(resp.request.post_data or "{}")
                assert resp.status == 200, f"Approval POST returned HTTP {resp.status}"
                resp_body = resp.json()
                want_act = "hold" if is_hold else "approve"
                assert req_body.get("action") == want_act and req_body.get("head") == cfg["head"] and req_body.get("request_id"), req_body
                if is_hold:
                    assert resp_body.get("held") is True and "approved" not in resp_body and resp_body.get("action") == "hold" and resp_body.get("request_id") == req_body["request_id"] and resp_body.get("head") == cfg["head"], resp_body
                    status_el.filter(has_text=f"Held head {cfg['head'][:12]}.").wait_for(state="visible", timeout=10000)
                else:
                    assert resp_body.get("approved") is True and resp_body.get("action") == "approve" and resp_body.get("request_id") == req_body["request_id"] and resp_body.get("head") == cfg["head"], resp_body
                    status_el.filter(has_text=f"Approved head {cfg['head'][:12]}.").wait_for(state="visible", timeout=10000)
                assert page.locator(".approval-approve").count() == 0 and page.locator(".approval-hold").count() == 0
                assert_no_approval_post(page, app_posts, lambda: page.keyboard.press("a"), probe="already-acted")
                res = {
                    "action": want_act, "head": req_body["head"], "request_id": req_body["request_id"],
                    ("held" if is_hold else "approved"): True, "visible_receipt": status_el.inner_text().strip(),
                }
                picked_extra = {"stale_status": stale_resp.status, "unauth_status": unauth_status}
            else:
                # Real served approval view with shipped owner token (no injection): real pointer click on correlated approval.
                page.goto(app_url(cfg["approval_id"]), wait_until="load")
                page.locator(".approval-approve").wait_for(state="visible", timeout=10000)
                assert cfg["head"][:12] in page.locator(".approval-facts").inner_text()
                res = ev.approve_pr_on_page(page, expected_head=cfg["head"], timeout_ms=10000)
                picked_extra = {}
            assert status_el.get_attribute("data-delivered") == "false"
            assert "delivered" not in res["visible_receipt"].lower() and "merged" not in res["visible_receipt"].lower(), res["visible_receipt"]
            if is_hold:
                assert "approved" not in res["visible_receipt"].lower(), res["visible_receipt"]
            write_gate("browser_picked.json", {"result": res, **picked_extra})
            wait_gate("wait_checked.go")
            still_waiting = status_el.inner_text().strip()
            assert status_el.get_attribute("data-delivered") == "false", still_waiting
            assert "saved" in still_waiting.lower() and "delivered" not in still_waiting.lower() and "merged" not in still_waiting.lower(), still_waiting
            saved_shots = capture_both(page, cfg["shot_prefix"], "saved", full_page=True)
            write_gate("wait_confirmed.json", {"visible_receipt_waiting": still_waiting, "shots": saved_shots})
            page.locator(".approval-title ~ [role=status][data-delivered='true']").wait_for(state="visible", timeout=15000)
            delivered_text = status_el.inner_text().strip()
            verb_word = "Held" if is_hold else "Approved"
            assert f"{verb_word} head {cfg['head'][:12]}." in delivered_text and "delivered to run." in delivered_text.lower() and "merged" not in delivered_text.lower(), delivered_text
            deliv_shots = capture_both(page, cfg["shot_prefix"], "delivered", full_page=True)
            uncorr_text = None
            if cfg.get("uncorr_approval_id"):
                page.goto(app_url(cfg["uncorr_approval_id"]), wait_until="load")
                if is_hold:
                    page.locator(".approval-hold").wait_for(state="visible", timeout=10000)
                    with page.expect_response(is_app_post, timeout=10000) as uc_info:
                        page.locator(".approval-hold").click()
                    assert uc_info.value.status == 200 and uc_info.value.json().get("held") is True
                    status_el.filter(has_text=f"Held head {cfg['head'][:12]}.").wait_for(state="visible", timeout=10000)
                else:
                    ev.approve_pr_on_page(page, expected_head=cfg["head"], timeout_ms=10000)
                uncorr_text = status_el.inner_text().strip()
                assert "waiting for run" not in uncorr_text.lower() and "delivered" not in uncorr_text.lower() and "merged" not in uncorr_text.lower(), uncorr_text
                assert status_el.get_attribute("data-delivered") is None, status_el.get_attribute("data-delivered")
            page.locator("a.approval-back-link").click()
            page.locator("#drive-waiting", has_text="0 waiting").wait_for(timeout=10000)
            page.locator("#waiting-count", has_text="0").wait_for(timeout=10000)
            state_after = page.locator("#drive-state").inner_text().strip()
            assert state_after not in ("waiting on you", "approval waiting"), state_after
            assert page.locator(".approval-item").count() == 0
            assert not page_errors, page_errors
            write_gate("browser_done.json", {
                "visible_receipt_delivered": delivered_text, "uncorr_receipt": uncorr_text,
                "shots": deliv_shots, "drive_state_after": state_after, "drive_waiting_after": "0 waiting",
            })
        ctx.close()
    finally:
        browser.close()
"""


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("kind", "approval_via"),
    [
        pytest.param("decision", None, id="decision"),
        pytest.param("approval", "click", id="approval-click"),
        pytest.param("approval", "key", id="approval-key"),
        pytest.param("approval", "hold", id="approval-hold"),
    ],
)
async def test_joined_browser_answer_arrival_decision_and_approval(
    kind: str,
    approval_via: str | None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """End-to-end browser answer arrival via shipped ccu decide / ccu change and existing run inbox/steer_live/advance_read.

    Synthetic Pi limits: uses local Python fake-pi JSON-RPC subprocess (not a real LLM/live Pi binary), inert external
    adapters (publish/change.read/change.grade/enqueue/withdraw), synthetic local git repo, and deterministic ack.go
    gating to separate pi_rpc dispatch from turn consumption.
    """
    import importlib.util
    from urllib.request import urlopen

    import ccu
    from cc_unichat import web
    from cc_unichat.daemon import Drives, PhysicalSlots
    from cc_unichat.log import DriveLog

    _, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    home = tmp_path / "cc-unichat"
    home.mkdir(mode=0o700, exist_ok=True)
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(cli, "HOME", home)
    monkeypatch.setattr(effects, "HOME", home)
    monkeypatch.setattr(ccu, "HOME", home)
    monkeypatch.setitem(hosts.PROFILES["role"], "find", {**hosts.PROFILES["role"]["find"], "model": "pi:neon"})
    ccu_exe = Path(sys.executable).with_name("ccu")
    ccu_cmd = [str(ccu_exe)] if ccu_exe.is_file() else [sys.executable, "-c", "import ccu; ccu.main()"]

    # Synthetic local git repo (no live repo or remote writes).
    synth_repo = tmp_path / "synth-repo"
    synth_repo.mkdir()
    subprocess.run(["git", "init", "-q"], cwd=synth_repo, check=True)
    (synth_repo / "flag.txt").write_text("synthetic v1\n")
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "add", "flag.txt"], cwd=synth_repo, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "init"], cwd=synth_repo, check=True)
    stale_head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=synth_repo, check=True, capture_output=True, text=True).stdout.strip()
    (synth_repo / "flag.txt").write_text("synthetic v2\n")
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "add", "flag.txt"], cwd=synth_repo, check=True)
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "update"], cwd=synth_repo, check=True)
    head_sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=synth_repo, check=True, capture_output=True, text=True).stdout.strip()
    assert len(stale_head) == 40 and len(head_sha) == 40 and stale_head[:7] != head_sha[:7]

    external_writes: list[str] = []

    async def fake_publish(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        pid = effect.data["post"]
        return "post.published", pid, {"ref": f"web/{pid}", "drawn": "d"}

    async def fake_change_read(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        return "change.read", effect.data["change"], {
            "asked": effect.data["head"], "head": effect.data["head"], "title": "Synthetic flag cleanup",
            "body": "Synthetic PR body", "state": "open", "base": "main", "branch": "feat/synth",
            "files": ["flag.txt"], "comments": [], "checks": {"ci": "success"},
        }

    async def fake_change_grade(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        return "change.graded", effect.data["change"], {
            "head": effect.data["head"], "read": effect.data["head"], "verdict": "green",
        }

    async def fake_judge(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-pi"}

    async def fake_title(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        return "titled", effect.data["about"], {"title": "Synthetic arrival drive"}

    async def fake_noop(_id: str, effect: Effect, _state: State) -> None:
        if effect.kind in ("enqueue", "withdraw"):
            external_writes.append(effect.kind)
        return None

    inert = ("react", "cci.follow", "cci.reads", "operator.tell", "enqueue", "withdraw")
    execs = dict(EXECUTORS) | {
        "publish": fake_publish, "change.read": fake_change_read, "change.grade": fake_change_grade,
        "judge": fake_judge, "title": fake_title, **{k: fake_noop for k in inert},
    }

    store = DriveLog(home / "log.db")
    drives = Drives(store, execs, slots=PhysicalSlots(local=4, jobs=2))
    channel = web.Web(drives)
    sock = home / "ccu.sock"
    unix_srv = await drives.listen(sock)
    urls = await channel.listen(port=0)
    origin = urls[0].rstrip("/")
    drive_id, lane_id = "drive-arrival", "lane-pi"
    browser_proc: asyncio.subprocess.Process | None = None
    try:
        da = drives.open(drive_id)
        da.submit("lane.configured", lane_id, {"model": "pi:neon", "driver": pi.DRIVER})
        da.submit("lane.asked", lane_id, {"text": "Synthetic answer arrival drive"})
        await wait_until(lambda: next((x for x in da.state.of(Run) if x.role == "owner" and not x.open), None))
        ask_id = next(a.id for a in da.state.of(Ask))

        spec_path = tmp_path / "ask-spec.json"
        page_doc: dict[str, Any] = {}
        is_hold = approval_via == "hold"
        use_stale = approval_via in ("key", "hold")
        use_uncorr = approval_via in ("click", "hold")
        shot_prefix = kind if approval_via is None else f"{kind}-{approval_via}"
        if kind == "decision":
            dec_title = "Pick synthetic rollout strategy?"
            spec_obj: dict[str, Any] = {
                "kind": "decision", "ccu_cmd": ccu_cmd, "subject": ask_id,
                "doc": {
                    "title": dec_title,
                    "blocks": [
                        {"kind": "text", "text": "Compare shadow staging vs direct rollout before choosing."},
                        {
                            "kind": "options", "recommended": "Stage shadow copy", "reason": "Reversible dry run first.",
                            "options": [
                                {"label": "Stage shadow copy", "detail": "Safe shadow path"},
                                {"label": "Update in place", "detail": "Immediate rollout"},
                            ],
                        },
                    ],
                },
            }
            page_doc = {
                "title": dec_title, "summary": "Interactive synthetic applet comparison.",
                "glance": {"tone": "warn", "status": "1 waiting on you", "next": "Choose rollout strategy"},
                "blocks": [{
                    "kind": "custom", "title": "Preview rollout mode", "height": 110,
                    "html": '<button id="sim-btn" type="button">Try mode</button><span id="sim-out">idle</span>',
                    "code": 'document.getElementById("sim-btn").onclick=()=>{document.getElementById("sim-out").textContent="previewed";};',
                }],
            }
        else:
            spec_obj = {"kind": "approval", "ccu_cmd": ccu_cmd, "subject": "acme/synth#42", "head": stale_head if use_stale else head_sha}
        spec_path.write_text(json.dumps(spec_obj))

        da.submit("task", ask_id, {"brief": f"ASK_ARRIVAL:{spec_path} wait for browser answer", "role": "find"})
        asked = await wait_until(
            lambda: (
                (_ for _ in ()).throw(AssertionError(f"asking run error: {(gate_dir / 'ask_err.json').read_text()}"))
                if (gate_dir / "ask_err.json").is_file()
                else json.loads((gate_dir / "asked.json").read_text())
                if (gate_dir / "asked.json").is_file()
                else None
            )
        )
        asking_run = await wait_until(
            lambda: (r := next((x for x in da.state.live(Run) if x.role == "find"), None)) and r.stream and r
        )
        assert asked["run"] == asking_run.id and asked["drive"] == drive_id

        shots_dir = Path(env_shots) if (env_shots := os.environ.get("ARRIVAL_SCREENSHOTS_DIR", "").strip()) else tmp_path / "arrival-screenshots"
        shots_dir.mkdir(parents=True, exist_ok=True)
        if kind == "decision":
            target_id = asked["decision"]
            assert da.state[target_id].run == asking_run.id and da.state[target_id].request_id is None
            da.submit("page", target_id, page_doc)
            await wait_until(lambda: (p := da.state.subjects.get(f"page-{target_id}")) is not None and bool(p.blocks))
            detail = await asyncio.to_thread(lambda: json.loads(urlopen(f"{origin}/api/drives/{drive_id}", timeout=5).read()))
            dec_json = next(d for d in detail["decisions"] if d["id"] == target_id)
            assert dec_json["recommended"] == "Stage shadow copy"  # display label, not opaque ID
            picked_opt = next(o for o in dec_json["options"] if o["label"] == "Update in place")
            opaque_id = picked_opt["id"]
            assert opaque_id.startswith("opt-") and opaque_id != picked_opt["label"]
            assert dec_json["page_content_url"]
            browser_cfg = {
                "kind": "decision", "origin": origin, "drive": drive_id, "title": dec_title,
                "option_id": opaque_id, "gate_dir": str(gate_dir), "shots_dir": str(shots_dir),
                "eval_path": str(Path(__file__).resolve().parents[1] / "scripts" / "eval_dashboard.py"),
            }
        else:
            stale_id = f"acme/synth#42@{stale_head[:7]}"
            target_id = f"acme/synth#42@{head_sha[:7]}"
            init_id = stale_id if use_stale else target_id
            await wait_until(lambda: (a := da.state.subjects.get(init_id)) is not None and a.open and a.run == asking_run.id and a.request_id is None)
            uncorr_id = f"acme/synth#43@{head_sha[:7]}"
            if use_uncorr:
                st_u = da.state.put(
                    changes.Change(id="acme/synth#43", wait=OWNER, repo="acme/synth", number=43, ask=ask_id, lane=lane_id, head=head_sha, active=100.0, read=head_sha, title="Ordinary uncorrelated PR", verdict="green", fresh=True, ready=True, approval=uncorr_id),
                    changes.Approval(id=uncorr_id, wait=OWNER, ask=ask_id, lane=lane_id, change="acme/synth#43", doc={"blocks": [{"kind": "options", "options": [{"label": changes.APPROVE}, {"label": changes.HOLD}]}]}),
                )
                store.of(drive_id).persist(da.state, st_u, {})
                da.state = st_u
            detail = await asyncio.to_thread(lambda: json.loads(urlopen(f"{origin}/api/drives/{drive_id}", timeout=5).read()))
            assert detail["waiting"] == 0 and detail["state"] == "approval waiting", detail
            assert any(a["approval"] == init_id and a["actions"] == ["approve", "hold"] for a in detail["approvals"]), detail["approvals"]
            browser_cfg = {
                "kind": "approval", "approval_via": approval_via, "shot_prefix": shot_prefix,
                "origin": origin, "drive": drive_id, "lane": lane_id,
                "approval_id": target_id, "head": head_sha,
                "gate_dir": str(gate_dir), "shots_dir": str(shots_dir),
                "eval_path": str(Path(__file__).resolve().parents[1] / "scripts" / "eval_dashboard.py"),
            }
            if use_stale:
                browser_cfg |= {"stale_approval_id": stale_id, "stale_head": stale_head}
            if use_uncorr:
                browser_cfg["uncorr_approval_id"] = uncorr_id

        cfg_path = tmp_path / "browser-cfg.json"
        cfg_path.write_text(json.dumps(browser_cfg))
        script_path = tmp_path / "browser-driver.py"
        script_path.write_text(_BROWSER_ARRIVAL_SCRIPT)
        if importlib.util.find_spec("playwright") is not None:
            cmd = [sys.executable, str(script_path), str(cfg_path)]
        else:
            uv = shutil.which("uv")
            assert uv is not None, "playwright or uv is required for browser arrival proof"
            cmd = [uv, "run", "--no-project", "--with", "playwright", "python", str(script_path), str(cfg_path)]
        browser_proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )

        # Wait for real browser click + saved receipt (while asking run is STILL waiting before ack).
        async def wait_browser_gate(name: str, *, timeout: float) -> dict[str, Any]:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if (p := gate_dir / name).is_file():
                    return json.loads(p.read_text())
                if browser_proc.returncode is not None:
                    out_e, err_e = await browser_proc.communicate()
                    raise AssertionError(f"browser exited early ({browser_proc.returncode}): {err_e.decode() or out_e.decode()}")
                await asyncio.sleep(0.02)
            raise AssertionError(f"timed out waiting for {name}")

        if use_stale:
            await wait_browser_gate("stale_open.json", timeout=45.0)
            da.submit("change.read", "acme/synth#42", {
                "asked": stale_head, "head": head_sha, "title": "Synthetic flag cleanup",
                "body": "Synthetic PR body", "state": "open", "base": "main", "branch": "feat/synth",
                "files": ["flag.txt"], "comments": [], "checks": {"ci": "success"},
            })
            await wait_until(
                lambda: (a := da.state.subjects.get(target_id)) is not None
                and a.open and a.run == asking_run.id and a.request_id is None
                and (ch := da.state.subjects.get("acme/synth#42")) is not None
                and ch.head == head_sha and ch.read == head_sha and ch.graded == head_sha and ch.verdict == "green"
                and not da.state[stale_id].open
            )
            (gate_dir / "stale_moved.go").write_text("go")

        picked_data = await wait_browser_gate("browser_picked.json", timeout=45.0)
        want_answer = changes.HOLD if is_hold else changes.APPROVE
        if kind == "approval":
            if use_stale:
                assert picked_data["stale_status"] == 409 and picked_data["unauth_status"] == 403, picked_data
                assert da.state[stale_id].answer is None
            if is_hold:
                assert da.state["acme/synth#42"].approved is None and da.state["acme/synth#42"].held
                assert external_writes == [], external_writes
            else:
                assert da.state["acme/synth#42"].approved == head_sha
            app_answers = [e for e in store.of(drive_id).events(after=0) if e.kind == "decision.answered" and e.subject.startswith("acme/synth#42@")]
            assert len(app_answers) == 1 and app_answers[0].subject == target_id and app_answers[0].data["head"] == head_sha and app_answers[0].data["answer"] == want_answer, app_answers
        ans_seq = da.state[target_id].answer_seq
        assert isinstance(ans_seq, int)
        assert da.state[asking_run.id].inbox.count(ans_seq) == 1 and ans_seq in da.state[asking_run.id].wakes

        # Prove run.steer + load_events + pi_rpc dispatch ran, yet receipt is STILL NOT delivered before consumption!
        await wait_until(
            lambda: log_file.is_file()
            and any(
                (row := json.loads(ln)).get("op") == "steer" and row.get("pid") == asking_run.pid and row.get("seq") == ans_seq
                for ln in log_file.read_text().splitlines()
                if ln.strip()
            )
            and ans_seq in pi.acked_seqs(Path(asking_run.stream)),
            timeout=15.0,
        )
        if kind == "decision" or is_hold:
            # Negative check: coordinator turn (other reader) finishes processing ans_seq, yet asking_run has not consumed it.
            await wait_until(lambda: any(r.role == "owner" and not r.open and hosts.seq(r.id) >= ans_seq for r in da.state.of(Run)))
        assert ans_seq not in da.state[asking_run.id].inbox[: da.state[asking_run.id].read]
        assert web.delivered_at(da.state, da.state[target_id]) is None
        channel.flush()
        (gate_dir / "wait_checked.go").write_text("go")
        wait_conf = await wait_until(lambda: (p := gate_dir / "wait_confirmed.json").is_file() and json.loads(p.read_text()))
        assert web.delivered_at(da.state, da.state[target_id]) is None

        # Release asking run so it wakes through normal delivery, consumes logged event, and echoes from inside the run!
        (gate_dir / "ack.go").write_text("go")
        done_browser = await wait_browser_gate("browser_done.json", timeout=30.0)
        out_b, err_b = await asyncio.wait_for(browser_proc.communicate(), timeout=15.0)
        assert browser_proc.returncode == 0, (out_b.decode(), err_b.decode())

        await wait_until(lambda: not da.state[asking_run.id].open, timeout=15.0)
        done_run = da.state[asking_run.id]
        assert done_run.outcome == "ok" and ans_seq in done_run.inbox[: done_run.read]
        assert web.delivered_at(da.state, da.state[target_id]) is not None
        echo = json.loads((gate_dir / "echo.json").read_text())
        assert f"ECHO={json.dumps(echo, sort_keys=True)}" in (done_run.result or ""), done_run.result
        browser_res = picked_data["result"]
        assert echo["run"] == asking_run.id and echo["decision"] == target_id and echo["answer_seq"] == ans_seq
        assert echo["post_request_id"] == browser_res["request_id"]
        assert f"receipt #{ans_seq}" in wait_conf["visible_receipt_waiting"], wait_conf
        assert f"receipt #{ans_seq}" in done_browser["visible_receipt_delivered"], done_browser
        final_detail = await asyncio.to_thread(lambda: json.loads(urlopen(f"{origin}/api/drives/{drive_id}", timeout=5).read()))
        final_drives = await asyncio.to_thread(lambda: json.loads(urlopen(f"{origin}/api/drives", timeout=5).read()))
        final_summary = next(d for d in final_drives["drives"] if d["id"] == drive_id)
        assert final_detail["waiting"] == 0 and final_detail["decisions"] == [] and final_detail["approvals"] == [], final_detail
        assert final_detail["state"] not in ("waiting on you", "approval waiting"), final_detail
        assert final_summary["waiting"] == 0 and final_summary["state"] not in ("waiting on you", "approval waiting"), final_summary
        all_shots = [*wait_conf["shots"], *done_browser["shots"]]
        assert all_shots == [
            f"{shot_prefix}-phone-390x844-saved.png",
            f"{shot_prefix}-desktop-1280x800-saved.png",
            f"{shot_prefix}-phone-390x844-delivered.png",
            f"{shot_prefix}-desktop-1280x800-delivered.png",
        ], all_shots
        for name in all_shots:
            assert (shots_dir / name).is_file() and (shots_dir / name).stat().st_size > 0, name
        if kind == "decision":
            assert echo["option_id"] == opaque_id and echo["answer"] == browser_res["label"] == "Update in place"
            assert browser_res["option_id"] == opaque_id and browser_res["receipt"] == ans_seq
            assert picked_data["waiting_after"] == "0 waiting" and picked_data["state_after"] not in ("waiting on you", "approval waiting")
        else:
            assert echo["head"] == head_sha and echo["change"] == "acme/synth#42" and echo["answer"] == want_answer and browser_res["head"] == head_sha
            expected_answers = [(target_id, head_sha, want_answer)]
            if use_stale:
                assert da.state[stale_id].answer is None
            if use_uncorr:
                expected_answers.append((uncorr_id, head_sha, want_answer))
                assert "waiting for run" not in done_browser["uncorr_receipt"].lower()
                if is_hold:
                    assert da.state["acme/synth#43"].approved is None and da.state["acme/synth#43"].held
            all_answers = [e for e in store.of(drive_id).events(after=0) if e.kind == "decision.answered"]
            assert [(e.subject, e.data.get("head"), e.data.get("answer")) for e in all_answers] == expected_answers, all_answers
            assert "waiting for run" in wait_conf["visible_receipt_waiting"].lower()
            if is_hold:
                assert external_writes == [], external_writes
            else:
                assert external_writes == ["enqueue"] or external_writes == []  # inert adapter only, zero live writes
        proof = {
            "kind": kind,
            **({"approval_via": approval_via} if approval_via is not None else {}),
            "request_id": browser_res["request_id"],
            "visible_receipt_waiting": wait_conf["visible_receipt_waiting"],
            "visible_receipt_delivered": done_browser["visible_receipt_delivered"],
            "selected": {"option_id": opaque_id, "label": browser_res["label"]} if kind == "decision" else {"head": head_sha, "action": "hold" if is_hold else "approve"},
            "echo": echo,
            "cli_run_identity": asking_run.id,
            "final_waiting": final_detail["waiting"],
            "final_state": final_detail["state"],
            "final_approvals": len(final_detail["approvals"]),
            "screenshots": all_shots,
        }
        with capsys.disabled():
            print(f"ANSWER_ARRIVAL_PROOF {json.dumps(proof, sort_keys=True)}")
    finally:
        if browser_proc is not None and browser_proc.returncode is None:
            browser_proc.kill()
            await browser_proc.communicate()
        await channel.close()
        unix_srv.close()
        pending = [t for dm in drives.daemons.values() for t in dm.running]
        for t in pending:
            t.cancel()
        for dm in drives.daemons.values():
            if dm.timer:
                dm.timer.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        await pi.terminate_residents(home)
        for p in (home / "runs").glob("*.pid"):
            await pi.terminate_group(run.read_pid(p))
        store.db.close()


@pytest.mark.anyio
async def test_resident_coordinator_starts_fresh_after_context_threshold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, _, _ = setup_fake_env(tmp_path, monkeypatch)
    run.SENT.clear()
    lane_id, seen_ids = "lane-pi", set[str]()
    d = make_test_daemon(home, lane_id)

    def user_prompt(r: Run) -> dict[str, Any]:
        assert r.stream is not None
        for e in pi.span_lines(Path(r.stream))[1]:
            if e.get("type") == "message_end" and e["message"]["role"] == "user":
                return json.loads(e["message"]["content"])
        raise AssertionError("missing user prompt")

    async def ask_and_wait(text: str) -> Run:
        d.submit("lane.asked", lane_id, {"text": text})
        done = await wait_until(
            lambda: next(
                (x for x in d.state.of(Run) if x.lane == lane_id and x.id not in seen_ids and not x.open), None
            )
        )
        seen_ids.add(done.id)
        return done

    try:
        d.submit("lane.configured", lane_id, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER, "brief": "Ship v2"})
        d.submit("lane.configured", lane_id, {"ledger": "Kept open note"})

        # 1. Large opening (80,000): next natural turn reuses resident process and session.
        r1 = await ask_and_wait("CTX:80000 turn 1")
        assert r1.outcome == "ok" and r1.context == 80_000 and d.state[lane_id].run is None

        # 2. Retains session after 80k opening; ends with unknown context (0).
        r2 = await ask_and_wait("CTX:0 turn 2")
        assert r2.pid == r1.pid and r2.session == r1.session and "hist=2" in (r2.result or "")
        assert "projection" not in user_prompt(r2) and r2.context == 0

        # 3. Unknown context (0) still reuses session; ends 1 below opening + 60,000 (139,999).
        r3 = await ask_and_wait("CTX:139999 turn 3")
        assert r3.pid == r1.pid and r3.session == r1.session and "hist=3" in (r3.result or "")
        assert r3.context == 139_999 and d.state[lane_id].run is None

        # 4. Still kept at 139,999; ends at opening + 60,000 inclusive (140,000) and stays idle.
        r4 = await ask_and_wait("CTX:140000 turn 4")
        assert r4.pid == r1.pid and r4.session == r1.session and "hist=4" in (r4.result or "")
        assert "projection" not in user_prompt(r4) and r4.context == 140_000 and d.state[lane_id].run is None

        # 5. Next natural turn after 140,000 starts fresh with full brief, ledger and open work.
        r5 = await ask_and_wait("CTX:80000 turn 5 fresh")
        assert r5.pid and r5.pid != r1.pid and r5.session and r5.session != r1.session
        assert "resumed=False" in (r5.result or "") and "hist=1" in (r5.result or "")
        await wait_until(lambda: not run.living(r1.pid))
        proj = user_prompt(r5)["projection"]
        assert proj["brief"] == "Ship v2" and proj["ledger"] == ["Kept open note"] and proj["open"]

        # 6. Fresh 80k opening is retained next turn; manual --fresh still cuts it.
        r6 = await ask_and_wait("turn 6 reuse")
        assert r6.pid == r5.pid and r6.session == r5.session and "projection" not in user_prompt(r6)
        d.submit("lane.configured", lane_id, {"fresh": True})
        r7 = await ask_and_wait("turn 7 manual fresh")
        assert r7.pid != r5.pid and r7.session != r5.session and "projection" in user_prompt(r7)
    finally:
        await cleanup_daemon(d, home, lane_id)


@pytest.mark.anyio
async def test_pi_ci_watch_and_retry_progress_without_masking_narration_or_leaking_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.08)
    monkeypatch.setattr(run, "STEP", 0.02)
    tr = pi.Translator()

    # Raw pi events and Claude Bash stay ignored by run.summary().
    claude_bash = {
        "type": "assistant",
        "message": {"content": [{"type": "tool_use", "name": "Bash", "input": {"command": "gh run watch 9"}}]},
    }
    for raw in (
        claude_bash,
        {"type": "tool_execution_start", "toolName": "bash", "args": {"command": "gh run watch 9"}},
        {"type": "auto_retry_start", "attempt": 1, "maxAttempts": 3},
    ):
        assert run.summary(raw) is None

    # Observed CI watches/polls translate to Waiting for CI; ordinary/partial bash and non-bash return {}.
    for cmd in (
        "gh run watch 42 --repo o/secret-repo --exit-status",
        "gh -- run watch 42",
        "gh pr checks 7 --watch",
        "gh pr checks 7 -w",
        "while true; do gh pr checks 7; sleep 15; done",
        "while true; do gh run list; sleep 15; done",
        "for i in 1 2; do gh -- run view 99; sleep 10; done",
    ):
        ev = tr.translate({"type": "tool_execution_start", "toolName": "bash", "args": {"command": cmd}})
        assert ev == {"type": "pi.step", "text": "Waiting for CI"} and run.summary(ev) == "Waiting for CI"
    for ev in (
        {"type": "tool_execution_start", "toolName": "bash", "args": {"command": "echo SECRET_TOKEN"}},
        {"type": "tool_execution_start", "toolName": "bash", "args": {"command": "gh run view 99"}},
        {"type": "tool_execution_start", "toolName": "bash", "args": {"command": "gh pr checks 7"}},
        {"type": "tool_execution_start", "toolName": "bash", "args": {"command": "ship --watch"}},
        {"type": "tool_execution_start", "toolName": "bash", "args": {}},
        {"type": "tool_execution_start", "toolName": "read", "args": {"path": "a.py"}},
    ):
        assert tr.translate(ev) == {}

    # Numeric retry counts surface safely without leaking error text.
    for ev, want in (
        ({"type": "auto_retry_start", "attempt": 1, "maxAttempts": 3, "errorMessage": "SECRET"}, "Model retry 1 of 3"),
        ({"type": "auto_retry_start", "attempt": 2}, "Model retry 2"),
        ({"type": "auto_retry_start", "attempt": True, "errorMessage": "SECRET"}, "Model retry"),
    ):
        out = tr.translate(ev)
        assert out == {"type": "pi.step", "text": want} and run.summary(out) == want

    # Translated stream: ordinary bash preserves narration; CI poll and retry advance progress/stepped.
    head = {"type": "ccu.start", "driver": pi.DRIVER, "host": "local", "run": "run-1"}
    stream = tmp_path / "run-1.jsonl"

    def write(obj: dict[str, Any]) -> None:
        with stream.open("ab") as fh:
            fh.write((json.dumps(obj) + "\n").encode())

    write(head)
    write({"type": "message_end", "message": {"role": "assistant", "content": [{"type": "text", "text": "Checking"}]}})
    write({"type": "tool_execution_start", "toolCallId": "c1", "toolName": "bash", "args": {"command": "pytest -q"}})
    assert run.inspect_stream(stream)[4] == "Checking"

    ev_wait = asyncio.Event()

    async def wake() -> None:
        await ev_wait.wait()
        ev_wait.clear()

    r0 = Run(
        id="run-1",
        wait=Wait(deadline=999.0),
        role="implement",
        about="task-1",
        lane="lane-a",
        stream=str(stream),
        driver=pi.DRIVER,
        started=100.0,
        progress="Checking",
        stepped=100.0,
    )
    state = State().put(
        Lane(id="lane-a", wait=None, channel=None),
        Ask(id="ask-1", wait=OWNER, words="fix", source="ask-1", lane="lane-a"),
        Task(
            id="task-1", wait=Wait(until=frozenset({"run-1"})), ask="ask-1", lane="lane-a", role="implement", brief="f"
        ),
        r0,
    )

    async def poll(off: int, at: float) -> tuple[int, dict[str, Any]]:
        nonlocal state
        with stream.open("rb") as fh:
            out = await asyncio.wait_for(run.appended(fh, state["run-1"], off, wake, head=head), 1.0)
        assert out is not None and out[0] == "run.alive"
        state, _ = step(state, state.seq + 1, out[0], "run-1", out[2], at=at)
        return out[2]["offset"], out[2]

    off = stream.stat().st_size
    write({"type": "tool_execution_start", "toolName": "bash", "args": {"command": "gh -- run view 9; sleep 10"}})
    off, d1 = await poll(off, 200.0)
    assert d1["progress"] == "Waiting for CI" and (state["run-1"].progress, state["run-1"].stepped) == (
        "Waiting for CI",
        200.0,
    )
    write({"type": "tool_execution_update", "toolName": "bash", "args": {"command": "gh -- run view 9"}})
    off, d2 = await poll(off, 260.0)
    assert "progress" not in d2 and state["run-1"].stepped == 200.0
    write({"type": "auto_retry_start", "attempt": 1, "maxAttempts": 3, "errorMessage": "secret-key-99"})
    off, d3 = await poll(off, 360.0)
    assert d3["progress"] == "Model retry 1 of 3" and (state["run-1"].progress, state["run-1"].stepped) == (
        "Model retry 1 of 3",
        360.0,
    )


@pytest.mark.anyio
async def test_local_pi_install_change_relaunches_on_demand_preserving_session_and_isolating_paused_and_research_skills(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home, _, log_file, _ = setup_fake_env(tmp_path, monkeypatch)
    for role in ("research", "design"):
        monkeypatch.setitem(hosts.PROFILES["role"], role, {**hosts.PROFILES["role"][role], "checkout": False})
    p1, p2 = tmp_path / "install-v1" / "plugin", tmp_path / "install-v2" / "plugin"
    p1.mkdir(parents=True)
    p2.mkdir(parents=True)
    link = tmp_path / "current-plugin"
    link.symlink_to(p1)
    monkeypatch.setattr(run, "PLUGIN", link)
    monkeypatch.setitem(hosts.PROFILES, "pi", {**hosts.PROFILES["pi"], "local_web_packages": []})

    d = make_test_daemon(home)
    live, paused = "lane-live", "lane-paused"
    try:
        for lid in (live, paused):
            d.submit("lane.configured", lid, {"model": "pi:claude-haiku-5-5", "driver": pi.DRIVER})
            d.submit("lane.asked", lid, {"text": f"ECHO_META first {lid}"})
        r_live1 = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == live and not x.open), None))
        r_pause1 = await wait_until(lambda: next((x for x in d.state.of(Run) if x.lane == paused and not x.open), None))
        assert r_live1.outcome == "ok" and r_pause1.outcome == "ok"
        pid1, sid1 = r_live1.pid, r_live1.session
        paused_ask = next(a.id for a in d.state.of(Ask) if a.lane == paused)
        live_ask = next(a.id for a in d.state.of(Ask) if a.lane == live)
        assert "seq" in d.answer({"kind": "drive.paused", "subject": paused_ask, "data": {"why": "hold"}})

        link.unlink()
        link.symlink_to(p2)
        await asyncio.sleep(0.05)
        assert run.living(pid1)
        assert len([x for x in d.state.of(Run) if x.lane == live]) == 1
        assert len([x for x in d.state.of(Run) if x.lane == paused]) == 1

        d.submit("lane.asked", paused, {"text": "while paused"})
        d.submit("lane.asked", live, {"text": "ECHO_META after symlink"})
        r_live2 = await wait_until(
            lambda: next((x for x in d.state.of(Run) if x.lane == live and x.id != r_live1.id and not x.open), None)
        )
        assert r_live2.outcome == "ok" and r_live2.pid != pid1 and not run.living(pid1)
        assert r_live2.session == sid1 and "resumed=True" in (r_live2.result or "")
        assert len([x for x in d.state.of(Run) if x.lane == paused]) == 1

        pid2 = r_live2.pid
        monkeypatch.setattr(run, "PLUGIN", p2)
        d.submit("lane.asked", live, {"text": "ECHO_META after path"})
        r_live3 = await wait_until(
            lambda: next(
                (x for x in d.state.of(Run) if x.lane == live and x.id not in (r_live1.id, r_live2.id) and not x.open),
                None,
            )
        )
        assert r_live3.outcome == "ok" and r_live3.pid != pid2 and not run.living(pid2)
        assert r_live3.session == sid1 and "resumed=True" in (r_live3.result or "")
        assert len([x for x in d.state.of(Run) if x.lane == paused]) == 1

        d.submit("task", live_ask, {"brief": "draft decision", "role": "research", "model": "pi:neon"})
        d.submit("task", live_ask, {"brief": "compare options", "role": "design", "model": "pi:neon"})
        r_res = await wait_until(lambda: next((x for x in d.state.of(Run) if x.role == "research" and not x.open), None))
        r_des = await wait_until(lambda: next((x for x in d.state.of(Run) if x.role == "design" and not x.open), None))
        assert r_res.outcome == "ok" and r_des.outcome == "ok"

        launches = [json.loads(ln) for ln in log_file.read_text().splitlines() if json.loads(ln).get("op") == "launch"]
        owner_launches = [r for r in launches if Path(r["agent_dir"]).name == "owner"]
        [res_launch] = [r for r in launches if Path(r["agent_dir"]).name == "research"]
        [des_launch] = [r for r in launches if Path(r["agent_dir"]).name == "design"]
        want_skill = str(p2 / "skills" / "authoring-decisions")
        want_packs = os.pathsep.join(["cc-notes@pi", str(p2)])
        assert all("--no-skills" in r["argv"] and "--skill" not in r["argv"] for r in owner_launches)
        assert owner_launches[-1]["hook_packs"] == want_packs
        assert "--no-skills" in res_launch["argv"] and res_launch["hook_packs"] == want_packs
        assert res_launch["argv"][res_launch["argv"].index("--skill") + 1] == want_skill
        assert "--no-skills" in des_launch["argv"] and "--skill" not in des_launch["argv"]
        assert des_launch["hook_packs"] == want_packs
    finally:
        await cleanup_daemon(d, home, live)
        await pi.terminate_residents(home)

