from __future__ import annotations

import asyncio
import errno
import json
import os
import select
import shlex
import shutil
import subprocess
import sys
import textwrap
import time
from contextlib import contextmanager, suppress
from pathlib import Path
from random import Random
from typing import Any

import pytest

from cc_unichat import picture, run
from cc_unichat.daemon import Daemon, PhysicalSlots
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.log import DriveLog, Log
from cc_unichat.model import Effect, Event, Run, State, Task, Wait
from cc_unichat.reduce import CHECK_LEASE, HEARTBEAT_LIMIT, RUN_LEASE, reduce
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT, Budget
from tests.test_reduce import Story
from tests.test_run import SPRITE, dead, fakes, judge, prompt, publish, react, settle, ticking, title, until_true
from tests.walk import CEILINGS, closed, moves, spending

pytestmark = pytest.mark.anyio
_ = fakes


@pytest.fixture(autouse=True)
def linux_watch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)


def live_budget(**extra: Any) -> Budget:
    return Budget(
        id=BUDGET,
        wait=None,
        ceilings={"0": 100.0, "1": 100.0, "2": 100.0},
        meta=0.15,
        zone="UTC",
        **extra,
    )


def live_story(**extra: Any) -> Story:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | extra))
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    return story


def test_silent_living_run_is_never_reaped_across_many_leases_and_missing_heartbeat_has_a_bound() -> None:
    story = live_story()
    story("run.started", "run-3", stream="/s/3.0.jsonl", pid=7, host="local")

    def fire() -> list[Effect]:
        story.at = story.state["run-3"].wait.deadline
        return story("deadline.fired", "run-3", deadline=story.at)

    for _ in range(5):
        assert fire() == [Effect("run.check", {"run": "run-3"})]
        assert story.state["run-3"].lapses == 1
        assert story("run.alive", "run-3", progress="waiting on monitor") == []
        assert story.state["run-3"].open and story.state["run-3"].lapses == 0
        assert story.state["run-3"].wait == Wait(deadline=story.at + RUN_LEASE)

    # A single failed check does not reap if the second check gets a heartbeat.
    assert fire() == [Effect("run.check", {"run": "run-3"})]
    story("effect.failed", "check-1", kind="run.check", error="TimeoutError()")
    assert "effect.failed:run.check" not in story.state.defects
    assert fire() == [Effect("run.check", {"run": "run-3"})]
    assert story.state["run-3"].lapses == 2
    assert story("run.alive", "run-3", progress="still alive") == []
    assert story.state["run-3"].lapses == 0

    # No heartbeat at all hits the stated bound: 2 checks (2 * CHECK_LEASE), then run.stop, then lost with reason.
    assert fire() == [Effect("run.check", {"run": "run-3"})]
    assert fire() == [Effect("run.check", {"run": "run-3"})]
    assert fire() == [Effect("run.stop", {"run": "run-3"})]
    assert story.state["run-3"].open and story.state["run-3"].lapses == HEARTBEAT_LIMIT
    fire()
    assert not story.state["run-3"].open and story.state["run-3"].outcome == "lost"
    assert story.state["run-3"].result == f"lost: no heartbeat ({HEARTBEAT_LIMIT - 1} checks)"

    # An unstarted run that never starts still reaps with a reason.
    story("task", "ask-2", brief="never starts", role="operator")
    rid = next(r.id for r in story.state.live(Run) if r.role == "operator")
    story.at = story.state[rid].wait.deadline
    story("deadline.fired", rid, deadline=story.at)
    assert not story.state[rid].open and story.state[rid].outcome == "lost"
    assert story.state[rid].result == "lost: run never started"

    # A stopped task retries run.stop (never run.check) and ignores late run.alive.
    story("task", "ask-2", brief="stop me", role="operator")
    tid = max(t.id for t in story.state.live(Task))
    srid = next(r.id for r in story.state.live(Run) if r.about == tid)
    story("run.started", srid, stream="/s/stop.jsonl", pid=9, host="local")
    story("task.stopped", tid, why="no longer needed")
    assert story("run.alive", srid, offset=10, progress="late") == []
    story.at = story.state[srid].wait.deadline
    assert story("deadline.fired", srid, deadline=story.at) == [Effect("run.stop", {"run": srid})]


def test_daemon_restart_downtime_never_spends_a_strike_and_reattaches_or_settles_runs() -> None:
    story = live_story()
    story("run.started", "run-3", stream="/s/3.0.jsonl", pid=7, host="local")
    story("task", "ask-2", brief="pending start", role="operator")
    unstarted = next(r.id for r in story.state.live(Run) if r.role == "operator")

    # Simulate a check in flight (lapses=1) and daemon down for 8x RUN_LEASE.
    old_deadline = story.state["run-3"].wait.deadline
    story.at = old_deadline
    story("deadline.fired", "run-3", deadline=old_deadline)
    assert story.state["run-3"].lapses == 1

    story.at = 5000.0
    effects = story("daemon.started", "daemon", following=[])
    assert story.state["run-3"].lapses == 0 and story.state["run-3"].wait == Wait(deadline=5000.0 + RUN_LEASE)
    assert story.state[unstarted].lapses == 0 and story.state[unstarted].wait == Wait(deadline=5000.0 + RUN_LEASE)
    assert Effect("run.check", {"run": "run-3"}) in effects
    assert Effect("run.follow", {"run": "run-3", "stream": "/s/3.0.jsonl", "offset": 0}) in effects
    assert story("deadline.fired", "run-3", deadline=old_deadline + CHECK_LEASE) == []

    # When run.follow is already pending in the outbox, daemon.started emits only run.check (no duplicate follow).
    story.at = 5100.0
    effects2 = story("daemon.started", "daemon", following=["run-3"])
    assert effects2 == [Effect("run.check", {"run": "run-3"})]


async def test_box_run_reattaches_from_status_and_reaps_with_reason_only_when_box_is_gone(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-box", "machine": "bx_live"}]')
    held = b"".join(SPRITE.read_bytes().splitlines(keepends=True)[:15])
    path = tmp_path / "6.0.jsonl"
    head_bytes = json.dumps({"type": "ccu.start", "host": "bx_live", "workspace": "w-box", "step": "ccu-6-0"}).encode()
    path.write_bytes(head_bytes + b"\n" + held)
    live = Run(
        id="run-6",
        wait=Wait(deadline=1.0),
        role="builder",
        about="t",
        host="bx_live",
        workspace="w-box",
        stream=str(path),
        pid=dead(),
    )
    st = State().put(live_budget(), live)
    kind, _, data = await run.check("9.0", Effect("run.check", {"run": "run-6"}), st)
    assert kind == "run.alive"
    offset, ended = 0, ("", "", {})
    for _ in range(50):
        follow_eff = Effect("run.follow", {"run": "run-6", "stream": str(path), "offset": offset})
        ended = await run.follow("9.1", follow_eff, st)
        if ended[0] == "run.ended":
            break
        assert ended[0] == "run.alive"
        offset = ended[2]["offset"]
    assert ended[0] == "run.ended" and ended[2]["outcome"] == "ok"
    remote_calls = (fakes / "cc-remote").read_text().splitlines()
    assert "step status bx_live ccu-6-0 --config c.yaml" in remote_calls
    assert "step watch --config c.yaml" in remote_calls
    body = path.read_bytes().splitlines()[1:-1]
    assert b"\n".join(body) + b"\n" == SPRITE.read_bytes()

    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-other", "machine": "bx_live"}]')
    monkeypatch.setenv("FAKE_LOST", "1")
    gone_path = tmp_path / "gone.jsonl"
    gone_head = {"type": "ccu.start", "host": "bx_live", "workspace": "w-gone", "step": "ccu-8-0"}
    gone_path.write_text(json.dumps(gone_head) + "\n")
    gone_run = Run(
        id="run-8",
        wait=Wait(deadline=1.0),
        role="builder",
        about="t",
        host="bx_live",
        workspace="w-gone",
        stream=str(gone_path),
        pid=dead(),
    )
    kg, sg, dg = await run.check("9.3", Effect("run.check", {"run": "run-8"}), State().put(live_budget(), gone_run))
    assert (kg, sg, dg["outcome"]) == ("run.ended", "run-8", "lost")
    assert dg["result"] == "lost: box bx_live (w-gone) is gone"


async def test_box_runs_survive_daemon_restart_and_queue_finished_while_down_results(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    boxes = json.dumps([{"name": "w-live", "machine": "bx_live"}, {"name": "w-done", "machine": "bx_done"}])
    monkeypatch.setenv("FAKE_RECORDED", boxes)
    log_path = run.HOME / "box-restart.db"
    held = b"".join(SPRITE.read_bytes().splitlines(keepends=True)[:15])
    s_live = run.HOME / "runs" / "10.0.jsonl"
    s_done = run.HOME / "runs" / "11.0.jsonl"
    s_live.parent.mkdir(parents=True, exist_ok=True)
    h_live = json.dumps({"type": "ccu.start", "host": "bx_live", "workspace": "w-live", "step": "ccu-10-0"}).encode()
    h_done = json.dumps({"type": "ccu.start", "host": "bx_done", "workspace": "w-done", "step": "ccu-11-0"}).encode()
    s_live.write_bytes(h_live + b"\n" + held)
    s_done.write_bytes(h_done + b"\n" + SPRITE.read_bytes() + b'{"type":"ccu.exit","code":0}\n')

    log, state = Log(log_path), State()
    for at, kind, subject, data in (
        (0.0, "budget.configured", BUDGET, DEFAULT),
        (1.0, "owner.said", "C1/1.0", {"text": "run boxes", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "run.ended", "run-3", {"outcome": "ok"}),
        (4.0, "task", "ask-2", {"brief": "box live", "role": "builder"}),
        (5.0, "task", "ask-2", {"brief": "box done", "role": "builder"}),
    ):
        state, _ = log.append(state, at, kind, subject, data)
    r_live_id, r_done_id = sorted(r.id for r in state.live(Run) if r.role == "builder")
    d_live = {"host": "bx_live", "workspace": "w-live", "stream": str(s_live), "pid": dead()}
    d_done = {"host": "bx_done", "workspace": "w-done", "stream": str(s_done), "pid": dead()}
    state, _ = log.append(state, 6.0, "run.started", r_live_id, d_live)
    state, _ = log.append(state, 7.0, "run.started", r_done_id, d_done)
    log.db.execute("delete from outbox")
    log.db.close()

    async def stub_owner(id: str, effect: Effect, st: State) -> Outcome:
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "woke owner"}

    async def noop_release(id: str, effect: Effect, st: State) -> Outcome:
        return "host.released", effect.data["release"], {"host": "h", "workspace": "w"}

    execs = {
        **EXECUTORS,
        "run.start": stub_owner,
        "host.release": noop_release,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
    }
    restarted = Daemon(Log(log_path), execs, now=lambda: 2000.0)
    restarted.resume()
    restarted.started()
    await settle(restarted)
    assert restarted.state[r_done_id].outcome == "ok" and restarted.state[r_done_id].result == "finished"
    assert restarted.state[r_live_id].outcome == "ok" and restarted.state[r_live_id].result == "finished"
    assert not any(r.outcome == "lost" for r in restarted.state.of(Run))
    restarted.log.db.close()


def _write_fake_claude(bin_dir: Path, gate_live: Path, gate_down: Path) -> Path:
    fake_claude = bin_dir / "claude"
    fake_claude.write_text(
        textwrap.dedent(
            f"""\
            #!{sys.executable}
            import json, os, sys, time
            payload = json.load(sys.stdin)
            brief = ((payload.get("projection") or {{}}).get("subject") or {{}}).get("brief") or ""
            gates = {{
                "SPIKE_LIVE": ({str(gate_live)!r}, "live spike completed after restart"),
                "SPIKE_DOWN": ({str(gate_down)!r}, "down spike completed while daemon was dead"),
            }}
            gate, label = gates.get(brief, ("", "owner turn ok"))
            msg = {{
                "type": "assistant",
                "message": {{
                    "id": "m1",
                    "model": "claude-sonnet-5-5",
                    "usage": {{"input_tokens": 10, "output_tokens": 5}},
                    "content": [{{"type": "text", "text": "starting " + brief}}],
                }},
            }}
            print(json.dumps(msg), flush=True)
            while gate and not os.path.exists(gate):
                if not os.path.isdir(os.path.dirname(gate)):
                    sys.exit(0)
                time.sleep(0.05)
            res = {{
                "type": "result",
                "subtype": "success",
                "is_error": False,
                "session_id": "s-1",
                "total_cost_usd": 0.12,
                "result": label,
                "modelUsage": {{"claude-sonnet-5-5": {{"inputTokens": 10, "outputTokens": 5, "costUSD": 0.12}}}},
            }}
            print(json.dumps(res), flush=True)
            """
        )
    )
    fake_claude.chmod(0o755)
    return fake_claude


async def _ps_lines_for(needle: str, timeout: float = 2.0) -> list[str]:
    deadline = time.monotonic() + timeout
    while True:
        res = subprocess.run(["ps", "-ww", "-eo", "pid=,command="], capture_output=True, text=True, check=True)
        lines = [line.strip() for line in res.stdout.splitlines() if needle in line]
        if not lines or time.monotonic() >= deadline:
            return lines
        await asyncio.sleep(0.05)


async def _run_real_daemon_kill_and_restart(
    tmp_path: Path,
    *,
    fail_at: str | None = None,
    tracked_pids: list[int] | None = None,
) -> None:
    state_root = tmp_path / "state"
    home = state_root / "cc-unichat"
    bin_dir = tmp_path / "bin"
    (home / "ui").mkdir(parents=True)
    (home / "ui/node_modules").symlink_to(picture.MODULES)
    bin_dir.mkdir(parents=True)
    (home / "config.toml").write_text('owner = "U1"\n')
    gate_live, gate_down = tmp_path / "gate_live", tmp_path / "gate_down"

    _write_fake_claude(bin_dir, gate_live, gate_down)

    fake_codex = bin_dir / "codex"
    fake_codex.write_text(
        textwrap.dedent(
            f"""\
            #!{sys.executable}
            import json, sys
            sys.stdin.read()
            item = {{"id": "i1", "type": "agent_message", "text": "owner turn ok"}}
            usage = {{"input_tokens": 10, "output_tokens": 5}}
            for rec in (
                {{"type": "thread.started", "thread_id": "t-1"}},
                {{"type": "item.completed", "item": item}},
                {{"type": "turn.completed", "usage": usage}},
            ):
                print(json.dumps(rec), flush=True)
            """
        )
    )
    fake_codex.chmod(0o755)

    real_git = shutil.which("git")
    assert real_git
    mac_git = tmp_path / "mac-git"
    mac_git.write_text(f'#!/bin/sh\nexec {shlex.quote(real_git)} "$@"\n')
    mac_git.chmod(0o755)

    launcher = tmp_path / "run_daemon.py"
    launcher.write_text(
        textwrap.dedent(
            """\
            import asyncio, select
            from contextlib import contextmanager
            from cc_unichat import cci, cli, intake, run, web

            if not hasattr(select, "kqueue"):
                @contextmanager
                def ticking(_spool):
                    yield lambda: asyncio.sleep(0.05)
                run.watched = ticking

            real_start = asyncio.start_server
            async def ephemeral_server(cb, host, port, **kw):
                return await real_start(cb, host, 0, **kw)
            asyncio.start_server = ephemeral_server

            async def fake_tailscale():
                return {"name": "box.ts.net", "addresses": [], "login": "me", "https": False}
            web.tailscale = fake_tailscale

            async def fake_subscribe(id, effect, state):
                return "transport.up", intake.TRANSPORT, {"attempt": effect.data["attempt"]}
            intake.subscriber = lambda *_: fake_subscribe

            async def fake_cci(id, effect, state):
                return "cci.up", f"cci:{effect.data['drive']}", {"attempt": effect.data["attempt"]}
            cci.follower = lambda *_: fake_cci

            async def fake_judge(id, effect, state):
                q = effect.data["question"]
                ans = {"route": {"lane": "lane-a", "channel": "C1"}, "post": {"waits": False, "breaks": []}}[q]
                return "judge.answered", effect.data["about"], {"question": q, **ans}

            async def fake_react(id, effect, state):
                return "reacted", effect.data.get("ref", id), {}

            async def fake_publish(id, effect, state):
                return "post.published", effect.data["post"], {"ref": "C1/2.0"}

            async def fake_title(id, effect, state):
                return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

            async def fake_cci_reads(id, effect, state):
                return "cci.read", "cci:ccu", {}

            run.ALIVE = 0.2
            run.MAC_GIT = __MAC_GIT__
            cli.EXECUTORS = {
                **cli.EXECUTORS,
                "judge": fake_judge,
                "react": fake_react,
                "publish": fake_publish,
                "title": fake_title,
                "cci.reads": fake_cci_reads,
            }
            cli.install_ui = lambda *_: asyncio.sleep(0)
            asyncio.run(cli.serve())
            """
        ).replace("__MAC_GIT__", repr(str(mac_git)))
    )

    env = {
        **os.environ,
        "HOME": str(tmp_path),
        "XDG_STATE_HOME": str(state_root),
        "CCU_LOG_LOCK": str(tmp_path / "log.lock"),
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
    }
    sock = home / "ccu.sock"

    async def rpc(kind: str, subject: str, *, drive: str = "lane-a", **data: Any) -> dict[str, Any]:
        reader, writer = await asyncio.open_unix_connection(str(sock))
        req: dict[str, Any] = {"kind": kind, "subject": subject, "data": data}
        if drive:
            req["drive"] = drive
        writer.write(json.dumps(req).encode() + b"\n")
        await writer.drain()
        line = await reader.readline()
        writer.close()
        await writer.wait_closed()
        return json.loads(line)

    def spawn_daemon() -> subprocess.Popen[bytes]:
        return subprocess.Popen(
            [sys.executable, str(launcher)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

    async def wait_ready(proc: subprocess.Popen[bytes], *, drive: str = "lane-a") -> dict[str, Any]:
        for _ in range(500):
            if proc.poll() is not None:
                raise AssertionError(f"daemon exited before ready ({proc.returncode})")
            try:
                reply = await rpc("show", BUDGET, drive=drive)
            except (FileNotFoundError, ConnectionRefusedError):
                await asyncio.sleep(0.02)
                continue
            if not drive or "refused" not in reply:
                return reply
            await asyncio.sleep(0.02)
        raise AssertionError("daemon never became ready")

    proc1 = spawn_daemon()
    proc2: subprocess.Popen[bytes] | None = None
    pids = tracked_pids if tracked_pids is not None else []
    try:
        assert await wait_ready(proc1, drive="") == {"refused": "drive id is required"}
        assert (await rpc("lane.configured", "lane-a", drive="", model="opus")).get("drive") == "lane-a"
        budget_shown = await rpc("show", BUDGET)
        assert budget_shown.get("long_run_hours") == DEFAULT["long_run_hours"]

        ask_seq = (await rpc("lane.asked", "lane-a", text="run spikes"))["seq"]
        ask_id = f"ask-{ask_seq}"

        t_live_seq = (await rpc("task", ask_id, brief="SPIKE_LIVE", role="operator"))["seq"]
        t_down_seq = (await rpc("task", ask_id, brief="SPIKE_DOWN", role="operator"))["seq"]
        t_live, t_down = f"task-{t_live_seq}", f"task-{t_down_seq}"

        r_live: dict[str, Any] = {}
        r_down: dict[str, Any] = {}
        for _ in range(200):
            r_live = await rpc("show", f"run-{t_live_seq}")
            r_down = await rpc("show", f"run-{t_down_seq}")
            if (
                r_live.get("pid")
                and r_down.get("pid")
                and r_live.get("stream")
                and r_down.get("stream")
                and Path(r_live["stream"]).with_suffix(".pid").exists()
                and Path(r_live["stream"]).with_suffix(".pid").read_text().strip()
                and Path(r_down["stream"]).with_suffix(".pid").exists()
                and Path(r_down["stream"]).with_suffix(".pid").read_text().strip()
            ):
                break
            await asyncio.sleep(0.05)
        assert r_live.get("pid") and r_down.get("pid")
        pid_live, pid_down = int(r_live["pid"]), int(r_down["pid"])
        stream_down = Path(r_down["stream"])
        pids.extend((pid_live, pid_down))

        # Hard-kill daemon 1 (SIGKILL) while both detached runs are running.
        proc1.kill()
        proc1.wait(timeout=5)
        sock.unlink(missing_ok=True)

        # Detached live run survives the daemon's death.
        os.kill(pid_live, 0)
        if fail_at == "before_down_release":
            raise AssertionError("before_down_release")

        # Let SPIKE_DOWN finish cleanly while zero daemon process exists.
        gate_down.touch()
        await until_true(lambda: stream_down.is_file() and '"ccu.exit"' in stream_down.read_text())
        await until_true(lambda: not run.living(pid_down))
        os.kill(pid_live, 0)

        # Start daemon 2 via cli.serve against the same temp HOME / log.db.
        proc2 = spawn_daemon()
        await wait_ready(proc2)

        # SPIKE_DOWN (finished while daemon was down) is settled and queued on restart.
        r_down_after: dict[str, Any] = {}
        t_down_after: dict[str, Any] = {}
        for _ in range(200):
            r_down_after = await rpc("show", f"run-{t_down_seq}")
            t_down_after = await rpc("show", t_down)
            if r_down_after.get("outcome") == "ok" and t_down_after.get("outcome") == "ok":
                break
            await asyncio.sleep(0.05)
        assert r_down_after["outcome"] == "ok"
        assert r_down_after["result"] == "down spike completed while daemon was dead"
        assert t_down_after["outcome"] == "ok"

        # Wait for daemon 2's startup run.check to re-attach SPIKE_LIVE via ours() before releasing it.
        ds_events = (await rpc("log", "daemon", of="daemon.started"))["events"]
        assert len(ds_events) == 1
        ds2_seq = ds_events[-1]["seq"]
        reattached_mid: list[dict[str, Any]] = []
        r_live_mid: dict[str, Any] = {}
        for _ in range(200):
            alive_events = (await rpc("log", f"run-{t_live_seq}", of="run.alive", after=ds2_seq))["events"]
            reattached_mid = [e for e in alive_events if "offset" not in e["data"]]
            r_live_mid = await rpc("show", f"run-{t_live_seq}")
            if reattached_mid or r_live_mid.get("outcome") is not None:
                break
            await asyncio.sleep(0.05)
        assert reattached_mid
        assert r_live_mid["outcome"] is None and r_live_mid["wait"] is not None
        os.kill(pid_live, 0)
        if fail_at == "before_live_release":
            raise AssertionError("before_live_release")

        # Release SPIKE_LIVE and verify daemon 2 re-attached and settles it cleanly.
        gate_live.touch()
        r_live_after: dict[str, Any] = {}
        t_live_after: dict[str, Any] = {}
        for _ in range(200):
            r_live_after = await rpc("show", f"run-{t_live_seq}")
            t_live_after = await rpc("show", t_live)
            if r_live_after.get("outcome") == "ok" and t_live_after.get("outcome") == "ok":
                break
            await asyncio.sleep(0.05)
        assert r_live_after["outcome"] == "ok"
        assert r_live_after["result"] == "live spike completed after restart"
        assert t_live_after["outcome"] == "ok"

        check_log = DriveLog(home / "log.db")
        try:
            events = check_log.events("lane-a")
            ended_outcomes = [e.data.get("outcome") for e in events if e.kind == "run.ended"]
            assert "lost" not in ended_outcomes
            ds_seqs = [e.seq for e in events if e.kind == "daemon.started"]
            assert len(ds_seqs) == 1
            reattached = [e for e in events if e.kind == "run.alive" and e.subject == f"run-{t_live_seq}"]
            assert any(e.seq > ds_seqs[-1] for e in reattached)
        finally:
            check_log.db.close()
    finally:
        for p in (proc1, proc2):
            if p is not None:
                if p.poll() is None:
                    p.kill()
                    with suppress(subprocess.TimeoutExpired):
                        p.wait(timeout=5)
                for pipe in (p.stdout, p.stderr):
                    if pipe is not None:
                        with suppress(OSError):
                            pipe.close()
        gate_down.touch()
        gate_live.touch()
        deadline = time.monotonic() + 2.0
        while any(run.living(pid) for pid in pids) and time.monotonic() < deadline:
            time.sleep(0.02)


async def test_proof_real_daemon_kill_and_restart_preserves_live_run_and_queues_finished_run(
    tmp_path: Path,
) -> None:
    """Proof test: real daemon subprocess started via cli.serve,
    killed with SIGKILL and restarted; live detached run survives and re-attaches via ours(),
    and a detached run that finished while the daemon was down has its result queued immediately on restart."""
    pids: list[int] = []
    await _run_real_daemon_kill_and_restart(tmp_path, tracked_pids=pids)
    assert len(pids) == 2
    assert not any(run.living(pid) for pid in pids)
    assert await _ps_lines_for(str(tmp_path)) == []


@pytest.mark.parametrize("fail_at", ["before_down_release", "before_live_release"])
async def test_proof_real_daemon_kill_and_restart_cleans_detached_runs_on_failure(tmp_path: Path, fail_at: str) -> None:
    pids: list[int] = []
    with pytest.raises(AssertionError, match=fail_at):
        await _run_real_daemon_kill_and_restart(tmp_path, fail_at=fail_at, tracked_pids=pids)
    assert len(pids) == 2
    assert not any(run.living(pid) for pid in pids)
    assert await _ps_lines_for(str(tmp_path)) == []


@pytest.mark.parametrize("brief", ["SPIKE_LIVE", "SPIKE_DOWN"])
def test_fake_claude_stops_polling_when_tmp_dir_disappears(tmp_path: Path, brief: str) -> None:
    work = tmp_path / "fixture"
    bin_dir = work / "bin"
    bin_dir.mkdir(parents=True)
    fake_claude = _write_fake_claude(bin_dir, work / "gate_live", work / "gate_down")
    proc = subprocess.Popen(
        [str(fake_claude)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdin is not None and proc.stdout is not None
        proc.stdin.write(json.dumps({"projection": {"subject": {"brief": brief}}}))
        proc.stdin.close()
        first = json.loads(proc.stdout.readline())
        assert first["type"] == "assistant"
        assert proc.poll() is None
        shutil.rmtree(work)
        proc.wait(timeout=3)
        rest = proc.stdout.read()
        assert '"result"' not in rest
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        for pipe in (proc.stdin, proc.stdout, proc.stderr):
            if pipe is not None:
                with suppress(OSError):
                    pipe.close()


async def test_local_run_finished_while_daemon_down_with_no_outbox_follow_settles_on_restart(
    tmp_path: Path,
) -> None:
    log_path = tmp_path / "local-gap4.db"
    stream = tmp_path / "runs" / "4.0.jsonl"
    stream.parent.mkdir(parents=True)
    res_line = json.dumps(
        {
            "type": "result",
            "subtype": "success",
            "is_error": False,
            "session_id": "s-gap4",
            "total_cost_usd": 0.25,
            "result": "finished offline",
            "modelUsage": {"claude-opus-5-5": {"inputTokens": 100, "outputTokens": 50, "costUSD": 0.25}},
        }
    )
    stream.write_text(
        json.dumps({"type": "ccu.start", "host": "local"}) + "\n" + res_line + '\n{"type":"ccu.exit","code":0}\n'
    )
    log, state = Log(log_path), State()
    for at, kind, subject, data in (
        (0.0, "budget.configured", BUDGET, DEFAULT),
        (1.0, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "task", "ask-2", {"brief": "offline job", "role": "operator"}),
        (4.0, "run.ended", "run-3", {"outcome": "ok"}),
    ):
        state, _ = log.append(state, at, kind, subject, data)
    rid = next(r.id for r in state.live(Run) if r.role == "operator")
    state, _ = log.append(state, 5.0, "run.started", rid, {"host": "local", "stream": str(stream), "pid": dead()})
    log.db.execute("delete from outbox")
    log.db.close()

    woke: list[str] = []

    async def stub_start(id: str, effect: Effect, st: State) -> Outcome:
        woke.append(effect.data["about"])
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    execs = {**EXECUTORS, "run.start": stub_start, "judge": judge, "react": react, "publish": publish, "title": title}
    restarted = Daemon(Log(log_path), execs, now=lambda: 5000.0)
    restarted.resume()
    restarted.started()
    await settle(restarted)
    assert restarted.state[rid].outcome == "ok" and restarted.state[rid].result == "finished offline"
    assert restarted.state["task-4"].outcome == "ok" and "lane-a" in woke
    restarted.log.db.close()


async def test_local_check_uses_ours_and_reaps_reused_pid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stream = tmp_path / "1.0.jsonl"
    stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
    gate = stream.with_suffix(".pid")
    pid = run.detach(["sleep", "30"], stream, b"", gate)
    try:
        await until_true(lambda: gate.exists() and gate.read_text().strip())
        os.utime(gate, (0, 0))
        own_run = Run(id="run-1", wait=Wait(deadline=1.0), role="operator", about="t", stream=str(stream), pid=pid)
        k_live, _, _ = await run.check("2.0", Effect("run.check", {"run": "run-1"}), State().put(own_run))
        assert k_live == "run.alive"
    finally:
        os.killpg(pid, 15)
        os.waitpid(pid, 0)

    # Simulate a reused PID after reboot: gate holds stranger's PID, stranger is alive, but ours() rejects it.
    stranger = subprocess.Popen(["sleep", "30"])
    try:
        reused = tmp_path / "2.0.jsonl"
        reused.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        reused.with_suffix(".pid").write_text(f"{stranger.pid}\n")
        dead_run = Run(
            id="run-2", wait=Wait(deadline=1.0), role="operator", about="t", stream=str(reused), pid=stranger.pid
        )
        k_reused, _, d_reused = await run.check("3.0", Effect("run.check", {"run": "run-2"}), State().put(dead_run))
        assert (k_reused, d_reused["outcome"]) == ("run.ended", "lost")
        assert d_reused["result"] == f"lost: local process {stranger.pid} is gone"
        assert stranger.poll() is None
    finally:
        stranger.terminate()
        stranger.wait()

    # If the process finishes while ours() runs, probe re-reads the stream instead of calling it lost.
    raced = tmp_path / "3.0.jsonl"
    raced.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
    raced_run = Run(id="run-3", wait=Wait(deadline=1.0), role="operator", about="t", stream=str(raced), pid=dead())

    async def finish_during_probe(p: int | None, s: Path) -> bool:
        res = json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": "finished in window"})
        with s.open("a") as out:
            out.write(res + '\n{"type":"ccu.exit","code":0}\n')
        return False

    monkeypatch.setattr(run, "ours", finish_during_probe)
    k_ok, _, d_ok = await run.check("4.0", Effect("run.check", {"run": "run-3"}), State().put(raced_run))
    assert (k_ok, d_ok["outcome"], d_ok["result"]) == ("run.ended", "ok", "finished in window")


def test_long_running_run_tells_lane_once_without_killing_and_uses_configured_hours(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
    state = State()
    for at, kind, subject, data in (
        (0.0, "budget.configured", BUDGET, DEFAULT | {"long_run_hours": 2.0}),
        (1.0, "owner.said", "C1/1.0", {"text": "run spike", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "task", "ask-2", {"brief": "long spike", "role": "operator"}),
        (4.0, "run.ended", "run-3", {"outcome": "ok"}),
        (5.0, "run.started", "run-4", {"host": "local", "stream": "/s/4.jsonl", "pid": 9}),
    ):
        state, _ = log.append(state, at, kind, subject, data)

    # Below the configured 2h threshold: does not wake the lane.
    state, effs = log.append(state, 3.0 + 3600.0, "run.alive", "run-4", {"progress": "working"})
    assert effs == [] and state["run-4"].warned is False and state["lane-a"].run is None

    # Crossing 2h wakes the lane once with long_running details, without killing the run.
    state, effs = log.append(state, 3.0 + 2 * 3600.0, "run.alive", "run-4", {"progress": "still running"})
    assert state["run-4"].open and state["run-4"].warned is True
    [wake] = [e for _, e in effs if e.kind == "run.start" and e.data["role"] == "owner"]
    payload = json.loads(prompt(state, wake.data))
    [alert] = [e for e in payload["events"] if e["kind"] == "run.alive"]
    assert alert["long_running"] == {"task": "task-4", "hours": 2.0, "host": "local"}

    # Later heartbeats never wake the lane a second time.
    state, _ = log.append(state, 3.0 + 2 * 3600.0 + 10.0, "run.ended", wake.data["run"], {"outcome": "ok"})
    state, effs2 = log.append(state, 3.0 + 5 * 3600.0, "run.alive", "run-4", {"progress": "still running"})
    assert effs2 == [] and state["lane-a"].run is None and state["run-4"].open

    state, _ = log.append(state, 10.0, "task", "ask-2", {"brief": "stuck remote", "role": "implement", "repo": "o/r"})
    impl_rid = next(r.id for r in state.live(Run) if r.role == "implement")
    state, _ = log.append(
        state,
        11.0,
        "run.started",
        impl_rid,
        {"host": "bx_stuck", "workspace": "w-stuck", "stream": "/s/c.jsonl", "pid": None},
    )
    state, effs_c = log.append(state, 10.0 + 2 * 3600.0, "run.alive", impl_rid, {"progress": "running"})
    assert state[impl_rid].open and state[impl_rid].warned is True
    [wake_c] = [e for _, e in effs_c if e.kind == "run.start" and e.data["role"] == "owner"]
    payload_c = json.loads(prompt(state, wake_c.data))
    [alert_c] = [e for e in payload_c["events"] if e["kind"] == "run.alive" and e["subject"] == impl_rid]
    assert alert_c["long_running"] == {"task": state[impl_rid].about, "hours": 2.0, "host": "bx_stuck"}
    log.db.close()

    # A coordinator (owner) run on a top-level lane (no parent) reports once as a defect without killing the run.
    top = live_story(long_run_hours=2.0)
    top("run.started", "run-3", host="local", stream="/s/3.jsonl", pid=10)
    assert top.state["lane-a"].parent is None
    top.at = top.state["run-3"].started + 2 * 3600.0
    effs_top = top("run.alive", "run-3", progress="hung")
    assert top.state["run-3"].open and top.state["run-3"].warned is True
    assert top.state.defects.get("run.long") == 1
    assert not any(e.kind == "run.stop" for e in effs_top)
    top.at += 3600.0
    assert top("run.alive", "run-3", progress="still hung") == []
    assert top.state.defects.get("run.long") == 1 and top.state["run-3"].open

    story = live_story(long_run_hours=0.0)
    story("task", "ask-2", brief="unbounded", role="operator")
    story("run.ended", "run-3", outcome="ok")
    rid = next(r.id for r in story.state.live(Run) if r.role == "operator")
    story("run.started", rid, host="local", stream="/s/x.jsonl", pid=11)
    story.at = 100 * 3600.0
    assert story("run.alive", rid, progress="still going") == []
    assert story.state[rid].warned is False and story.state["lane-a"].run is None


async def test_startup_dedupes_concurrent_box_attach_and_drops_stale_outbox_run_stop(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Part 1: Concurrent run.check (e.g. outbox + daemon.started) dedupes step attach per run.
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-dup", "machine": "bx_dup"}]')
    held = b"".join(SPRITE.read_bytes().splitlines(keepends=True)[:15])
    path = tmp_path / "dup.jsonl"
    path.write_bytes(
        json.dumps({"type": "ccu.start", "host": "bx_dup", "workspace": "w-dup", "step": "ccu-dup"}).encode()
        + b"\n"
        + held
    )
    box_run = Run(
        id="run-dup",
        wait=Wait(deadline=1.0),
        role="builder",
        about="t",
        host="bx_dup",
        workspace="w-dup",
        stream=str(path),
        pid=dead(),
    )
    st = State().put(live_budget(), box_run)
    r1, r2 = await asyncio.gather(
        run.check("10.0", Effect("run.check", {"run": "run-dup"}), st),
        run.check("11.0", Effect("run.check", {"run": "run-dup"}), st),
    )
    assert r1 == r2 and r1[0] == "run.alive"
    await until_true(lambda: '"ccu.exit"' in path.read_text())
    calls = (fakes / "cc-remote").read_text().splitlines()
    assert len([c for c in calls if c.startswith("step status bx_dup ccu-dup")]) == 1
    assert len([c for c in calls if c.startswith("step watch")]) == 1

    # Part 2: Stale outbox run.stop whose strikes were reset at daemon.started is dropped;
    # a run.stop for a lane-stopped task is preserved and still executes.
    log_path = tmp_path / "stale-stop.db"
    log, state = Log(log_path), State()
    for at, kind, subject, data in (
        (0.0, "budget.configured", BUDGET, DEFAULT),
        (1.0, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "run.ended", "run-3", {"outcome": "ok"}),
        (4.0, "task", "ask-2", {"brief": "keep alive", "role": "operator"}),
        (5.0, "task", "ask-2", {"brief": "stop me", "role": "operator"}),
    ):
        state, _ = log.append(state, at, kind, subject, data)
    r_keep, r_stop = sorted(r.id for r in state.live(Run) if r.role == "operator")
    t_stop = state[r_stop].about
    state, _ = log.append(state, 6.0, "run.started", r_keep, {"host": "local", "stream": "/s/k.jsonl", "pid": 11})
    state, _ = log.append(state, 7.0, "run.started", r_stop, {"host": "local", "stream": "/s/s.jsonl", "pid": 12})
    # Push r_keep through 2 missed checks so the 3rd deadline emits a reaper run.stop into the outbox.
    for _ in range(HEARTBEAT_LIMIT):
        at = state[r_keep].wait.deadline
        state, _ = log.append(state, at, "deadline.fired", r_keep, {"deadline": at})
    assert state[r_keep].lapses == HEARTBEAT_LIMIT
    # Explicitly stop t_stop so its run.stop is also pending in the outbox.
    state, _ = log.append(state, state[r_keep].wait.deadline + 1.0, "task.stopped", t_stop, {"why": "lane cancelled"})
    # Keep only the two run.stop effects in the outbox before restart.
    log.db.execute("delete from outbox where kind != 'run.stop'")
    assert len(log.pending()) == 2
    log.db.close()

    stopped_runs: list[str] = []

    async def fake_stop(id: str, effect: Effect, st: State) -> Outcome:
        stopped_runs.append(effect.data["run"])
        return "run.ended", effect.data["run"], {"outcome": "stopped"}

    async def fake_check(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "still alive"}

    async def fake_follow(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "attached"}

    async def stub_start(id: str, effect: Effect, st: State) -> Outcome:
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    execs = {
        **EXECUTORS,
        "run.stop": fake_stop,
        "run.check": fake_check,
        "run.follow": fake_follow,
        "run.start": stub_start,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
    }
    restarted = Daemon(Log(log_path), execs, now=lambda: 5000.0)
    restarted.resume()
    restarted.started()
    await settle(restarted)
    assert stopped_runs == [r_stop]
    assert restarted.state[r_keep].open and restarted.state[r_keep].lapses == 0
    assert not restarted.state[r_stop].open and restarted.state[r_stop].outcome == "stopped"
    assert restarted.log.pending() == []
    restarted.log.db.close()


@pytest.mark.parametrize("seed", range(100))
def test_property_live_runs_never_stalls(seed: int) -> None:
    random, state = Random(seed), State()
    cfg = {"ceilings": CEILINGS, "meta": 0.15, "zone": "America/New_York", "long_run_hours": 0.001}
    state, _ = reduce(state, Event(1, 1.0, "budget.configured", BUDGET, cfg))
    for step in range(2, 61):
        pool = [*moves(state, random, slack=False), *closed(state), *spending(state, random)]
        kind, subject, data = random.choice(pool)
        state, _ = reduce(state, Event(step, float(step), kind, subject, data))
        assert dangling(state) == [], (seed, step, kind)
        assert stalled(state) == [], (seed, step, kind)


async def test_local_exit_watch_rearms_guards_pid_reuse_preserves_output_and_handles_unsupported_platforms(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    armed: list[tuple[int, int, int, int, int]] = []  # (pid, filter, fflags, w_fd, idx)
    closed_kqs: list[int] = []
    live_pids: set[int] = {4101, 4102}
    pipes_to_close: list[int] = []
    spool_wake = asyncio.Event()

    @contextmanager
    def manual_watch(_spool: Any) -> Any:
        async def wake() -> None:
            await spool_wake.wait()
            spool_wake.clear()

        yield wake

    class FakeKqueue:
        def __init__(self) -> None:
            self.r_fd, self.w_fd = os.pipe()
            pipes_to_close.append(self.w_fd)
            self.idx = len(armed)
            self._closed = False

        def fileno(self) -> int:
            return self.r_fd

        def control(self, changelist: Any, max_events: int, timeout: float = 0) -> list[Any]:
            if changelist is not None:
                pid, flt, _flags, fflags = changelist[0]
                armed.append((pid, flt, fflags, self.w_fd, self.idx))
                return []
            os.read(self.r_fd, 1)
            return [True]

        def close(self) -> None:
            if not self._closed:
                self._closed = True
                closed_kqs.append(self.idx)
                os.close(self.r_fd)

    async def fake_ours(pid: int | None, _stream: Path) -> bool:
        return isinstance(pid, int) and pid in live_pids

    monkeypatch.setattr(run, "watched", manual_watch)
    monkeypatch.setattr(run, "ours", fake_ours)
    monkeypatch.setattr(select, "kqueue", FakeKqueue, raising=False)
    monkeypatch.setattr(select, "kevent", lambda *a: a, raising=False)
    monkeypatch.setattr(select, "KQ_FILTER_PROC", -5, raising=False)
    monkeypatch.setattr(select, "KQ_EV_ADD", 1, raising=False)
    monkeypatch.setattr(select, "KQ_EV_ONESHOT", 16, raising=False)
    monkeypatch.setattr(select, "KQ_NOTE_EXIT", 0x80000000, raising=False)

    try:
        # 1. Silent death after daemon restart frees local slot before 600s timer, preserves final output & single end.
        s1 = tmp_path / "r1.jsonl"
        res_ev = {"type": "result", "subtype": "success", "is_error": False, "result": "partial final output"}
        s1.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n" + json.dumps(res_ev) + "\n")
        log_path = tmp_path / "watch.db"
        lg = Log(log_path)
        st = State()
        for at, kind, sub, data in (
            (0.0, "budget.configured", BUDGET, DEFAULT),
            (1.0, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"}),
            (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
            (2.5, "run.started", "run-3", {"host": "local", "stream": "/s/0.jsonl", "read": 1}),
            (3.0, "run.ended", "run-3", {"outcome": "ok"}),
            (4.0, "task", "ask-2", {"brief": "silent worker", "role": "operator"}),
        ):
            st, _ = lg.append(st, at, kind, sub, data)
        r1 = next(r.id for r in st.live(Run) if r.role == "operator")
        st, _ = lg.append(st, 5.0, "run.started", r1, {"host": "local", "stream": str(s1), "pid": 4101})
        lg.db.execute("delete from outbox where kind != 'run.follow'")
        lg.db.close()

        started_runs: list[str] = []

        async def stub_start(_id: str, effect: Effect, _st: State) -> Outcome:
            started_runs.append(effect.data["run"])
            return "run.ended", effect.data["run"], {"outcome": "ok"}

        execs = {
            **EXECUTORS,
            "run.start": stub_start,
            "judge": judge,
            "react": react,
            "publish": publish,
            "title": title,
        }
        d1 = Daemon(Log(log_path), execs, now=lambda: 10.0, drive="d", slots=PhysicalSlots(local=1))
        d1.resume()
        await until_true(lambda: len(armed) == 1)
        assert armed[0][:3] == (4101, -5, 0x80000000) and d1.state[r1].open
        await d1.close()
        d1.log.db.close()

        freed_hits: list[int] = []
        slots = PhysicalSlots(local=1)
        d2 = Daemon(
            Log(log_path), execs, now=lambda: 20.0, drive="d", slots=slots, on_slot_free=lambda: freed_hits.append(1)
        )
        slots.sync("d", d2.state, at=20.0)
        assert slots.count("local") == 1
        d2.resume()
        d2.started()
        await until_true(lambda: len(armed) >= 2 and not d2.log.pending("run.check"))
        assert d2.state[r1].open and started_runs == []
        live_pids.discard(4101)
        os.write(armed[-1][3], b"x")
        await until_true(lambda: not d2.state[r1].open)
        await settle(d2)
        assert d2.state[r1].outcome == "lost" and d2.state[r1].result == "partial final output"
        assert started_runs and slots.count("local") == 0 and freed_hits
        ended_rows = d2.log.db.execute(
            "select count(*) from events where kind = 'run.ended' and subject = ?", (r1,)
        ).fetchone()[0]
        assert ended_rows == 1 and s1.read_text().count('"ccu.exit"') == 1
        await d2.close()
        d2.log.db.close()

        # 2. Normal exit racing with exit notification still drains final output and ends as ok.
        s2 = tmp_path / "r2.jsonl"
        s2.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        r2 = Run(id="run-ok", wait=Wait(deadline=600.0), role="operator", about="t", stream=str(s2), pid=4102)
        t2 = asyncio.create_task(run.follow("f2", Effect("run.follow", {"run": "run-ok", "stream": str(s2), "offset": 0}), State().put(r2)))
        before = len(armed)
        await until_true(lambda: len(armed) > before)
        with s2.open("a") as out:
            out.write(json.dumps({**res_ev, "result": "clean final output"}) + '\n{"type":"ccu.exit","code":0}\n')
        os.write(armed[-1][3], b"x")
        k2, _, d_ok = await asyncio.wait_for(t2, 2.0)
        assert (k2, d_ok["outcome"], d_ok["result"]) == ("run.ended", "ok", "clean final output")

        # 3. PID reuse: kernel watch succeeds on live unrelated PID, but ours() rejects it and closes watch immediately.
        s3 = tmp_path / "r3.jsonl"
        s3.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        r3 = Run(id="run-reused", wait=Wait(deadline=600.0), role="operator", about="t", stream=str(s3), pid=4103)
        before_c = len(closed_kqs)
        k3, _, d_reused = await asyncio.wait_for(
            run.follow("f3", Effect("run.follow", {"run": "run-reused", "stream": str(s3), "offset": 0}), State().put(r3)),
            2.0,
        )
        assert (k3, d_reused["outcome"]) == ("run.ended", "lost")
        assert d_reused["result"] == "lost: local process 4103 is gone" and len(closed_kqs) > before_c

        # 4. pidfd_open path when kqueue is absent, then safe unsupported-platform fallback (ENOSYS).
        monkeypatch.delattr(select, "kqueue", raising=False)
        pr, pw = os.pipe()
        pipes_to_close.append(pw)
        live_pids.add(4104)
        pidfd_armed = False

        def fake_pidfd(pid: int, _flags: int = 0) -> int:
            nonlocal pidfd_armed
            pidfd_armed = True
            return pr

        monkeypatch.setattr(os, "pidfd_open", fake_pidfd, raising=False)
        s4 = tmp_path / "r4.jsonl"
        s4.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        r4 = Run(id="run-pidfd", wait=Wait(deadline=600.0), role="operator", about="t", stream=str(s4), pid=4104)
        t4 = asyncio.create_task(run.follow("f4", Effect("run.follow", {"run": "run-pidfd", "stream": str(s4), "offset": 0}), State().put(r4)))
        await until_true(lambda: pidfd_armed)
        os.write(pw, b"x")
        k4, _, d4 = await asyncio.wait_for(t4, 2.0)
        assert (k4, d4["outcome"]) == ("run.ended", "lost")

        monkeypatch.setattr(os, "pidfd_open", lambda *_a: (_ for _ in ()).throw(OSError(errno.ENOSYS, "no pidfd")), raising=False)
        s5 = tmp_path / "r5.jsonl"
        s5.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        r5 = Run(id="run-unsup", wait=Wait(deadline=600.0), role="operator", about="t", stream=str(s5), pid=4105)
        t5 = asyncio.create_task(run.follow("f5", Effect("run.follow", {"run": "run-unsup", "stream": str(s5), "offset": 0}), State().put(r5)))
        await asyncio.sleep(0.05)
        assert not t5.done()
        with s5.open("a") as out:
            out.write(json.dumps({**res_ev, "result": "unsupported ok"}) + '\n{"type":"ccu.exit","code":0}\n')
        spool_wake.set()
        k5, _, d5 = await asyncio.wait_for(t5, 2.0)
        assert (k5, d5["outcome"], d5["result"]) == ("run.ended", "ok", "unsupported ok")
        assert run.host_driver({"type": "ccu.start", "host": "bx", "step": "ccu-1-0"}) is run.BOX_HOST
    finally:
        for w_fd in pipes_to_close:
            with suppress(OSError):
                os.close(w_fd)
