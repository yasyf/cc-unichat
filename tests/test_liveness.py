from __future__ import annotations

import asyncio
import json
import os
import select
import shlex
import shutil
import subprocess
import sys
import textwrap
import time
from contextlib import suppress
from pathlib import Path
from random import Random
from typing import Any

import httpx
import pytest

from cc_unichat import picture, run
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import CURSOR
from cc_unichat.log import Log
from cc_unichat.model import Effect, Event, Run, State, Task, Wait
from cc_unichat.reduce import CHECK_LEASE, HEARTBEAT_LIMIT, RUN_LEASE, reduce
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT, Budget
from tests.test_cursor import SSEStream, configure, sse, task_state
from tests.test_reduce import Story
from tests.test_run import SPRITE, dead, fakes, judge, publish, react, settle, ticking, title, until_true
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
    assert kind == "run.alive" and data["pid"] > 0
    offset, ended = 0, ("", "", {})
    for _ in range(50):
        follow_eff = Effect("run.follow", {"run": "run-6", "stream": str(path), "offset": offset})
        ended = await run.follow("9.1", follow_eff, st)
        if ended[0] == "run.ended":
            break
        assert ended[0] == "run.alive"
        offset = ended[2]["offset"]
    assert ended[0] == "run.ended" and ended[2]["outcome"] == "ok"
    assert f"step attach bx_live ccu-6-0 --offset {len(held)} --config c.yaml" in (fakes / "cc-remote").read_text()

    # Confirmed gone: same machine now holds a different workspace -> lost with explicit reason.
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-other", "machine": "bx_live"}]')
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


async def test_cursor_retry_after_lost_uses_fresh_agent_stop_cancels_latest_and_cancelled_settles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    posted_ids: list[str] = []
    cancelled: list[str] = []
    archived: list[str] = []
    latest_by_agent = {"bc-shared": "r-old", "bc-busy": "r-new", "bc-solo": "r-solo"}

    def handler(req: httpx.Request) -> httpx.Response:
        match (req.method, req.url.path):
            case ("POST", "/v1/agents"):
                aid = json.loads(req.content)["agentId"]
                posted_ids.append(aid)
                return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": f"cr-{len(posted_ids)}"}})
            case ("POST", path) if path.endswith("/cancel"):
                cancelled.append(path)
                return httpx.Response(200, json={})
            case ("POST", path) if path.endswith("/archive"):
                archived.append(path)
                return httpx.Response(200, json={})
            case ("GET", "/v1/agents/bc-solo/usage"):
                assert req.url.params["runId"] == "r-solo"
                return httpx.Response(200, json={"runs": [{"usage": {"inputTokens": 7}, "cost": {"chargedCents": 2}}]})
            case ("GET", "/v1/agents/bc-shared/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 100, "outputTokens": 50}})
            case ("GET", path) if path.startswith("/v1/agents/") and path.count("/") == 3:
                aid = path.rsplit("/", 1)[1]
                if aid in latest_by_agent:
                    return httpx.Response(200, json={"id": aid, "latestRunId": latest_by_agent[aid]})
            case ("GET", "/v1/agents/bc-shared/runs/r-old"):
                return httpx.Response(200, json={"id": "r-old", "status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-404/runs/r-404"):
                return httpx.Response(404, json={"error": {"code": "not_found"}})
            case ("GET", "/v1/agents/bc-cancel/runs/r-cancel"):
                return httpx.Response(200, json={"id": "r-cancel", "status": "CANCELLED"})
            case ("GET", "/v1/agents/bc-cancel/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 10, "outputTokens": 5}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    configure(tmp_path, monkeypatch, handler)
    budget = live_budget()
    # Part A: retry after lost gets a brand new agentId instead of colliding with the prior started run's agent.
    state = task_state().put(budget)
    eff1 = Effect("run.start", {"run": "run-1", "role": "implement", "about": "task-1"})
    k1, _, d1 = await run.start("1.0", eff1, state)
    assert k1 == "run.started"
    lost_first = Run(
        id="run-1", wait=None, role="implement", about="task-1", outcome="lost", host=d1["host"], stream=d1["stream"]
    )
    retry = Run(id="run-2", wait=Wait(deadline=1.0), role="implement", about="task-1")
    eff2 = Effect("run.start", {"run": "run-2", "role": "implement", "about": "task-1"})
    k2, _, d2 = await run.start("2.0", eff2, state.put(lost_first, retry))
    assert k2 == "run.started" and d2["host"] != d1["host"] and len(set(posted_ids)) == 2

    def write_head(name: str, aid: str, rid: str | None = None) -> Path:
        p = tmp_path / name
        doc = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:{aid}", "agent_id": aid}
        p.write_text(json.dumps(doc | ({"run_id": rid} if rid else {})) + "\n")
        return p

    def make_run(rid: str, aid: str, stream: Path, *, outcome: str | None = None) -> Run:
        w = None if outcome else Wait(deadline=1.0)
        return Run(
            id=rid,
            wait=w,
            role="implement",
            about="task-1",
            outcome=outcome,
            host=f"{CURSOR}:{aid}",
            stream=str(stream),
        )

    # Part B: stop with no run_id cancels the agent's latest run (Finding 2), still protecting a live sibling's rid;
    # release never archives a shared live agent.
    s_solo = write_head("solo.jsonl", "bc-solo")
    r_solo = make_run("run-9", "bc-solo", s_solo)
    await run.stop("9.0", Effect("run.stop", {"run": "run-9"}), State().put(budget, r_solo))
    assert cancelled == ["/v1/agents/bc-solo/runs/r-solo/cancel"]

    s_none, s_live = write_head("none.jsonl", "bc-shared"), write_head("live.jsonl", "bc-shared", "r-new")
    r_none, r_live = make_run("run-10", "bc-shared", s_none), make_run("run-11", "bc-shared", s_live)
    await run.stop("10.0", Effect("run.stop", {"run": "run-10"}), State().put(budget, r_none, r_live))
    assert cancelled[-1] == "/v1/agents/bc-shared/runs/r-old/cancel"

    s_busy_none, s_busy_live = write_head("bnone.jsonl", "bc-busy"), write_head("blive.jsonl", "bc-busy", "r-new")
    r_bnone, r_blive = make_run("run-10b", "bc-busy", s_busy_none), make_run("run-11b", "bc-busy", s_busy_live)
    before_cancel = list(cancelled)
    await run.stop("10.2", Effect("run.stop", {"run": "run-10b"}), State().put(budget, r_bnone, r_blive))
    assert cancelled == before_cancel

    rel_eff = Effect("host.release", {"release": "release-run-10", "stream": str(s_none)})
    await run.release("10.1", rel_eff, State().put(budget, r_live))
    assert archived == []

    # Part C: unset run_id reads its status instead of reporting alive forever on a cancelled sibling (Finding 1b).
    s_old, s_noid = write_head("old.jsonl", "bc-shared", "r-old"), write_head("noid.jsonl", "bc-shared")
    r_old = make_run("run-12", "bc-shared", s_old, outcome="lost")
    r_noid = make_run("run-13", "bc-shared", s_noid)
    ka, _, da = await run.check("13.0", Effect("run.check", {"run": "run-13"}), State().put(budget, r_old, r_noid))
    assert (ka, da["outcome"]) == ("run.ended", "lost")
    assert da["result"] == "lost: cursor run bc-shared ended with status CANCELLED"

    # Part D: 404 and CANCELLED both record lost with explicit reasons.
    r_404 = make_run("run-14", "bc-404", write_head("404.jsonl", "bc-404", "r-404"))
    k4, _, d4 = await run.check("14.0", Effect("run.check", {"run": "run-14"}), State().put(budget, r_404))
    assert k4 == "run.ended" and d4["outcome"] == "lost" and d4["result"] == "lost: cursor agent bc-404 is gone (404)"

    r_can = make_run("run-15", "bc-cancel", write_head("can.jsonl", "bc-cancel", "r-cancel"))
    kc, _, dc = await run.check("15.0", Effect("run.check", {"run": "run-15"}), State().put(budget, r_can))
    assert (kc, dc["outcome"]) == ("run.ended", "lost")
    assert dc["result"] == "lost: cursor run r-cancel ended with status CANCELLED"


async def test_cursor_and_box_runs_survive_daemon_restart_and_queue_finished_while_down_results(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Part 1: Box runs across restart (one live with dead attach & no step header, one finished with no outbox follow).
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

    # Part 2: Cursor runs across restart (one resuming Last-Event-ID, one finished while down with no outbox follow).
    seen_last_ids: list[str | None] = []
    live_done = False

    def c_handler(req: httpx.Request) -> httpx.Response:
        nonlocal live_done
        match (req.method, req.url.path):
            case ("GET", "/v1/agents/bc-live/runs/cr-live"):
                if not live_done:
                    return httpx.Response(200, json={"id": "cr-live", "status": "RUNNING"})
                return httpx.Response(200, json={"id": "cr-live", "status": "FINISHED", "result": "live-done"})
            case ("GET", "/v1/agents/bc-live/stream"):
                seen_last_ids.append(req.headers.get("Last-Event-ID"))
                live_done = True
                chunks = [
                    sse("assistant", {"text": "after restart"}, eid="e2"),
                    sse("status", {"agentId": "bc-live", "runId": "cr-live", "status": "FINISHED"}, eid="e3"),
                ]
                return httpx.Response(200, stream=SSEStream(chunks))
            case ("GET", "/v1/agents/bc-live/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 50, "outputTokens": 25}})
            case ("GET", "/v1/agents/bc-down/runs/cr-down"):
                return httpx.Response(200, json={"id": "cr-down", "status": "FINISHED", "result": "done-down"})
            case ("GET", "/v1/agents/bc-down/stream"):
                return httpx.Response(410, json={"error": {"code": "stream_expired"}})
            case ("GET", "/v1/agents/bc-down/usage"):
                return httpx.Response(200, json={"totalUsage": {"inputTokens": 80, "outputTokens": 40}})
            case ("POST", path) if path.endswith("/archive"):
                return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    cur_root = tmp_path / "cur"
    cur_root.mkdir()
    configure(cur_root, monkeypatch, c_handler)
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"cursor_env": "app"}))
    c_home = cur_root / "home"
    cs_live, cs_down = c_home / "runs" / "c1.jsonl", c_home / "runs" / "c2.jsonl"
    cs_live.parent.mkdir(parents=True, exist_ok=True)
    head_l = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-live", "agent_id": "bc-live"}
    head_d = {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-down", "agent_id": "bc-down"}
    cs_live.write_text(
        json.dumps(head_l | {"run_id": "cr-live"})
        + "\n"
        + json.dumps({"type": "cursor.assistant", "event_id": "e1", "text": "before"})
        + "\n"
    )
    cs_down.write_text(json.dumps(head_d | {"run_id": "cr-down"}) + "\n")
    c_log_path = c_home / "cursor-restart.db"
    c_log, c_state = Log(c_log_path), State()
    for at, kind, subject, data in (
        (0.0, "budget.configured", BUDGET, DEFAULT),
        (1.0, "owner.said", "C1/1.0", {"text": "run cursor", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "run.ended", "run-3", {"outcome": "ok"}),
        (4.0, "task", "ask-2", {"brief": "cur live", "role": "implement", "repo": "o/r"}),
        (5.0, "task", "ask-2", {"brief": "cur down", "role": "implement", "repo": "o/r"}),
    ):
        c_state, _ = c_log.append(c_state, at, kind, subject, data)
    cl_id, cd_id = sorted(r.id for r in c_state.live(Run) if r.role == "implement")
    c_state, _ = c_log.append(
        c_state, 6.0, "run.started", cl_id, {"host": f"{CURSOR}:bc-live", "stream": str(cs_live), "pid": None}
    )
    c_state, _ = c_log.append(
        c_state, 7.0, "run.started", cd_id, {"host": f"{CURSOR}:bc-down", "stream": str(cs_down), "pid": None}
    )
    c_log.db.execute("delete from outbox")
    c_log.db.close()

    c_execs = {**EXECUTORS, "run.start": stub_owner, "judge": judge, "react": react, "publish": publish, "title": title}
    c_daemon = Daemon(Log(c_log_path), c_execs, now=lambda: 2000.0)
    c_daemon.resume()
    c_daemon.started()
    await settle(c_daemon)
    assert c_daemon.state[cd_id].outcome == "ok" and c_daemon.state[cd_id].result == "done-down"
    assert c_daemon.state[cl_id].outcome == "ok" and c_daemon.state[cl_id].result == "live-done"
    assert seen_last_ids == ["e1"]
    assert not any(r.outcome == "lost" for r in c_daemon.state.of(Run))
    c_daemon.log.db.close()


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
            asyncio.run(cli.serve())
            """
        ).replace("__MAC_GIT__", repr(str(mac_git)))
    )

    env = {
        **os.environ,
        "HOME": str(tmp_path),
        "XDG_STATE_HOME": str(state_root),
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
    }
    sock = home / "ccu.sock"

    async def rpc(kind: str, subject: str, **data: Any) -> dict[str, Any]:
        reader, writer = await asyncio.open_unix_connection(str(sock))
        writer.write(json.dumps({"kind": kind, "subject": subject, "data": data}).encode() + b"\n")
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

    async def wait_ready(proc: subprocess.Popen[bytes]) -> dict[str, Any]:
        for _ in range(500):
            if proc.poll() is not None:
                raise AssertionError(f"daemon exited before ready ({proc.returncode})")
            try:
                reply = await rpc("show", BUDGET)
            except (FileNotFoundError, ConnectionRefusedError):
                await asyncio.sleep(0.02)
                continue
            if "refused" not in reply:
                return reply
            await asyncio.sleep(0.02)
        raise AssertionError("daemon never became ready")

    proc1 = spawn_daemon()
    proc2: subprocess.Popen[bytes] | None = None
    pids = tracked_pids if tracked_pids is not None else []
    try:
        budget_shown = await wait_ready(proc1)
        assert budget_shown.get("long_run_hours") == DEFAULT["long_run_hours"]

        assert "seq" in await rpc("lane.configured", "lane-a", model="opus")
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
        assert len(ds_events) == 2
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

        check_log = Log(home / "log.db")
        try:
            events = check_log.events()
            ended_outcomes = [e.data.get("outcome") for e in events if e.kind == "run.ended"]
            assert "lost" not in ended_outcomes
            ds_seqs = [e.seq for e in events if e.kind == "daemon.started"]
            assert len(ds_seqs) == 2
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
    payload = json.loads(run.prompt(state, wake.data))
    [alert] = [e for e in payload["events"] if e["kind"] == "run.alive"]
    assert alert["long_running"] == {"task": "task-4", "hours": 2.0, "host": "local"}

    # Later heartbeats never wake the lane a second time.
    state, _ = log.append(state, 3.0 + 2 * 3600.0 + 10.0, "run.ended", wake.data["run"], {"outcome": "ok"})
    state, effs2 = log.append(state, 3.0 + 5 * 3600.0, "run.alive", "run-4", {"progress": "still running"})
    assert effs2 == [] and state["lane-a"].run is None and state["run-4"].open

    # Cursor run stuck RUNNING also tells the lane once past configured hours, without killing it.
    state, _ = log.append(state, 10.0, "task", "ask-2", {"brief": "stuck cursor", "role": "implement", "repo": "o/r"})
    cur_rid = next(r.id for r in state.live(Run) if r.role == "implement")
    state, _ = log.append(
        state, 11.0, "run.started", cur_rid, {"host": f"{CURSOR}:bc-stuck", "stream": "/s/c.jsonl", "pid": None}
    )
    state, effs_c = log.append(state, 10.0 + 2 * 3600.0, "run.alive", cur_rid, {"progress": "RUNNING"})
    assert state[cur_rid].open and state[cur_rid].warned is True
    [wake_c] = [e for _, e in effs_c if e.kind == "run.start" and e.data["role"] == "owner"]
    payload_c = json.loads(run.prompt(state, wake_c.data))
    [alert_c] = [e for e in payload_c["events"] if e["kind"] == "run.alive" and e["subject"] == cur_rid]
    assert alert_c["long_running"] == {"task": state[cur_rid].about, "hours": 2.0, "host": f"{CURSOR}:bc-stuck"}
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
    assert r1 == r2 and r1[0] == "run.alive" and r1[2]["pid"] > 0
    await until_true(lambda: '"ccu.exit"' in path.read_text())
    attaches = [c for c in (fakes / "cc-remote").read_text().splitlines() if c.startswith("step attach ")]
    assert len(attaches) == 1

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


async def test_quiet_lease_renewals_lifecycle_restart_rollback_and_flat_submit_cpu(tmp_path: Path) -> None:
    from collections.abc import Iterator, Mapping
    from dataclasses import replace

    from cc_unichat import log as log_mod
    from cc_unichat import web as web_mod
    from cc_unichat.model import Post, Subject

    class Counted(Mapping[str, Subject]):
        def __init__(self, inner: Mapping[str, Subject]) -> None:
            self.inner, self.iters, self.reads = inner, 0, 0

        def __getitem__(self, key: str) -> Subject:
            self.reads += 1
            return self.inner[key]

        def get(self, key: str, default: Any = None) -> Any:
            self.reads += 1
            return self.inner.get(key, default)

        def __contains__(self, key: object) -> bool:
            self.reads += 1
            return key in self.inner

        def __iter__(self) -> Iterator[str]:
            self.iters += 1
            for k in self.inner:
                self.reads += 1
                yield k

        def __len__(self) -> int:
            return len(self.inner)

    seen_effects: list[tuple[str, dict[str, Any]]] = []

    async def record_exec(id: str, effect: Effect, s: State) -> Outcome | None:
        seen_effects.append((effect.kind, dict(effect.data)))
        return None

    execs = dict.fromkeys(
        (
            "judge",
            "run.start",
            "run.follow",
            "run.check",
            "run.stop",
            "host.release",
            "publish",
            "react",
            "status",
            "title",
        ),
        record_exec,
    )

    def make_daemon(db: Path, clock_fn: Any) -> Daemon:
        d = Daemon(Log(db), execs, now=clock_fn)
        d.arm()
        return d

    def close_daemon(d: Daemon) -> None:
        if d.timer:
            d.timer.cancel()
        d.log.db.close()

    # 1. Quiet renewal persists only latest lease, makes no timer changes, consults before lapse,
    #    reconciles for rollback and restart, and folds progress/usage/follow/warnings/lifecycle normally.
    db1 = tmp_path / "restart.db"
    now = 1.0
    d1 = make_daemon(db1, lambda: now)
    link = "https://acme.slack.com/archives/C1/p1800000000000100"
    cfg = {"ceilings": {0: 100.0, 1: 100.0, 2: 100.0}, "meta": 0.15, "zone": "UTC", "caps": 6, "long_run_hours": 1.0}
    for at, kind, subject, data in (
        (1.0, "budget.configured", BUDGET, cfg),
        (2.0, "owner.said", link, {"text": "keep running", "channel": "C1"}),
        (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (4.0, "run.ended", "run-3", {"outcome": "ok"}),
        (5.0, "task", "ask-2", {"brief": "work 1"}),
        (6.0, "run.started", "run-5", {"host": "local", "stream": "/s/5.jsonl", "pid": 11}),
        (
            7.0,
            "run.alive",
            "run-5",
            {"progress": "working", "dollars": 0.2, "tokens": {"opus/input": 100}, "context": 100},
        ),
    ):
        now = at
        d1.submit(kind, subject, data)
    await asyncio.gather(*list(d1.running))
    seen_effects.clear()

    web1 = web_mod.Web(d1)
    ev1 = asyncio.Event()
    v1 = web_mod.project(d1.state, now, "")
    web1.streams[ev1], web1.digests[ev1], web1.drives[ev1] = {}, [web_mod.fingerprints(v1)] * 2, v1["drive"]

    d0 = d1.state["run-5"].wait.deadline
    seq0, timer0, subs0 = d1.state.seq, d1.timer, d1.state.subjects
    hb = {"progress": "working", "dollars": 0.2, "tokens": {"opus/input": 100}, "context": 100, "pid": 11}
    now = 100.0
    d1.submit("run.alive", "run-5", hb)
    now = 300.0
    d1.submit("run.alive", "run-5", {})
    assert d1.state.seq == seq0 and d1.state.subjects is subs0 and d1.timer is timer0 and web1.timer is None
    assert d1.log.leases() == {"run-5": 300.0 + RUN_LEASE}
    assert log_mod.load_state(d1.log.db)[0]["run-5"].wait.deadline == d0

    # Rollback reconciliation writes renewed lease into saved subjects and removes lease:* keys.
    import sqlite3

    rollback_db = tmp_path / "rollback.db"
    with sqlite3.connect(rollback_db) as dst:
        d1.log.db.backup(dst)
    rlog = Log(rollback_db)
    try:
        rlog.reconcile_leases()
        assert rlog.leases() == {}
        assert log_mod.load_state(rlog.db)[0]["run-5"].wait.deadline == 300.0 + RUN_LEASE
    finally:
        rlog.db.close()

    # Restart past original d0 before renewed deadline: no false lapse; lapses once at renewed deadline.
    close_daemon(d1)
    now = d0 + 10.0
    d1r = make_daemon(db1, lambda: now)
    assert d1r.state["run-5"].wait.deadline == 300.0 + RUN_LEASE and d1r.log.leases() == {}
    d1r.fire()
    await asyncio.gather(*list(d1r.running))
    assert seen_effects == [] and d1r.state["run-5"].lapses == 0

    now = 300.0 + RUN_LEASE
    d1r.fire()
    await asyncio.gather(*list(d1r.running))
    assert seen_effects == [("run.check", {"run": "run-5"})] and d1r.state["run-5"].lapses == 1
    seen_effects.clear()

    # Lifecycle recovery (lapses > 0), follow effect (offset), usage, progress, and long-run warning fold normally.
    now += 10.0
    d1r.submit("run.alive", "run-5", {})
    assert d1r.state["run-5"].lapses == 0 and d1r.state["run-5"].wait.deadline == now + RUN_LEASE
    now += 10.0
    d1r.submit("run.alive", "run-5", {"offset": 42})
    await asyncio.gather(*list(d1r.running))
    assert any(k == "run.follow" and d["offset"] == 42 for k, d in seen_effects)
    seen_effects.clear()
    now += 10.0
    d1r.submit("run.alive", "run-5", {"dollars": 0.35, "tokens": {"opus/input": 175}, "context": 175})
    assert (d1r.state["run-5"].dollars, d1r.state["run-5"].tokens["opus/input"]) == (0.35, 175)
    now = 3100.0
    d1r.submit("run.alive", "run-5", {})
    assert d1r.log.leases() == {"run-5": 3100.0 + RUN_LEASE}
    now = 3610.0
    d1r.submit("run.alive", "run-5", {})
    await asyncio.gather(*list(d1r.running))
    assert d1r.state["run-5"].warned is True and d1r.log.leases() == {}
    assert not any(k == "run.check" for k, _ in seen_effects)
    close_daemon(d1r)

    # 2. Simultaneous expiry (renewed live vs unrenewed dead vs expired renewal) + no duplicate check/stop/end.
    seen_effects.clear()
    now = 1.0
    d2 = make_daemon(tmp_path / "simul.db", lambda: now)
    for at, kind, subject, data in (
        (1.0, "budget.configured", BUDGET, cfg),
        (2.0, "owner.said", link, {"text": "three runs", "channel": "C1"}),
        (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (4.0, "run.ended", "run-3", {"outcome": "ok"}),
        (5.0, "task", "ask-2", {"brief": "live"}),
        (6.0, "task", "ask-2", {"brief": "dead"}),
        (7.0, "task", "ask-2", {"brief": "stale"}),
    ):
        now = at
        d2.submit(kind, subject, data)
    now = 10.0
    r_live, r_dead, r_stale = "run-5", "run-6", "run-7"
    for rid in (r_live, r_dead, r_stale):
        d2.submit("run.started", rid, {"host": "local", "stream": f"/s/{rid}.jsonl", "pid": 11})
    await asyncio.gather(*list(d2.running))
    seen_effects.clear()
    assert {d2.state[r].wait.deadline for r in (r_live, r_dead, r_stale)} == {10.0 + RUN_LEASE}

    now = 20.0
    d2.submit("run.alive", r_stale, {})
    now = 500.0
    d2.submit("run.alive", r_live, {})
    assert d2.log.leases() == {r_stale: 20.0 + RUN_LEASE, r_live: 500.0 + RUN_LEASE}

    now = 25.0 + RUN_LEASE
    d2.fire()
    await asyncio.gather(*list(d2.running))
    assert d2.state[r_live].wait.deadline == 500.0 + RUN_LEASE and d2.state[r_live].lapses == 0
    assert d2.state[r_dead].lapses == 1 and d2.state[r_stale].lapses == 1
    assert d2.log.leases() == {}
    assert [d["run"] for k, d in seen_effects if k == "run.check"] == [r_dead, r_stale]
    seen_effects.clear()

    # Drive r_dead through strike 2 -> check, strike 3 -> stop, strike 4 -> lost; no duplicate check/stop/end.
    dead_checks, dead_stops = 1, 0
    for step in range(4):
        now = d2.state[r_dead].wait.deadline if d2.state[r_dead].open else now + CHECK_LEASE
        d2.fire()
        d2.fire()
        await asyncio.gather(*list(d2.running))
        dead_checks += sum(1 for k, d in seen_effects if k == "run.check" and d["run"] == r_dead)
        dead_stops += sum(1 for k, d in seen_effects if k == "run.stop" and d["run"] == r_dead)
        seen_effects.clear()
    assert (dead_checks, dead_stops) == (HEARTBEAT_LIMIT - 1, 1)
    assert not d2.state[r_dead].open and d2.state[r_dead].outcome == "lost"
    fired_dead = [e for e in d2.log.events() if e.kind == "deadline.fired" and e.subject == r_dead]
    assert len(fired_dead) == HEARTBEAT_LIMIT + 1
    close_daemon(d2)

    # 3. Alternating two runs on the same ask: quiet heartbeats stay flat and never flip progress; new steps switch.
    seen_effects.clear()
    now = 1.0
    d3 = make_daemon(tmp_path / "two.db", lambda: now)
    web3 = web_mod.Web(d3)
    for at, kind, subject, data in (
        (1.0, "budget.configured", BUDGET, cfg),
        (2.0, "owner.said", link, {"text": "two runs", "channel": "C1"}),
        (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (4.0, "run.ended", "run-3", {"outcome": "ok"}),
        (5.0, "task", "ask-2", {"brief": "edit work"}),
        (6.0, "run.started", "run-5", {"host": "local", "stream": "/s/5.jsonl", "pid": 11}),
        (7.0, "task", "ask-2", {"brief": "test work"}),
        (8.0, "run.started", "run-7", {"host": "local", "stream": "/s/7.jsonl", "pid": 12}),
    ):
        now = at
        d3.submit(kind, subject, data)
    await asyncio.gather(*list(d3.running))
    ev3 = asyncio.Event()
    v3 = web_mod.project(d3.state, now, "")
    web3.streams[ev3], web3.digests[ev3], web3.drives[ev3] = {}, [web_mod.fingerprints(v3)] * 2, v3["drive"]

    now = 10.0
    d3.submit("run.alive", "run-5", {"progress": "Editing"})
    web3.flush()
    web3.digests[ev3][0] = web3.digests[ev3][1]
    assert d3.state["ask-2"].doing == "Editing"

    now = 20.0
    d3.submit("run.alive", "run-7", {"progress": "Testing"})
    web3.flush()
    web3.digests[ev3][0] = web3.digests[ev3][1]
    await asyncio.gather(*list(d3.running))
    assert d3.state["ask-2"].doing == "Testing"
    assert web3.streams[ev3]["view"]["asks"]["ask-2"]["progress"] == "Testing"

    seen_effects.clear()
    web3.streams[ev3].clear()
    seq_alt = d3.state.seq
    for at, rid, payload in (
        (30.0, "run-5", {"progress": "Editing"}),
        (40.0, "run-7", {}),
        (50.0, "run-5", {}),
        (60.0, "run-7", {"progress": "Testing"}),
    ):
        now = at
        d3.submit("run.alive", rid, payload)
    assert d3.state.seq == seq_alt and seen_effects == [] and web3.timer is None
    assert d3.state["ask-2"].doing == "Testing"

    now = 10.0 + RUN_LEASE
    d3.fire()
    await asyncio.gather(*list(d3.running))
    assert d3.state["run-5"].wait.deadline == 50.0 + RUN_LEASE and seen_effects == []
    assert d3.state["ask-2"].doing == "Testing"
    assert web_mod.project(d3.state, now, "")["asks"]["ask-2"]["progress"] == "Testing"

    now += 10.0
    d3.submit("run.alive", "run-5", {"progress": "Linking"})
    await asyncio.gather(*list(d3.running))
    assert [d["text"] for k, d in seen_effects if k == "status"] == ["Linking"]
    assert d3.state["ask-2"].doing == "Linking" and web3.timer is not None
    web3.flush()
    assert web3.streams[ev3]["view"]["asks"]["ask-2"]["progress"] == "Linking"
    close_daemon(d3)

    # 4. Spend ceiling and stop: unchanged usage stays quiet, increased usage & midnight rollover fold,
    #    and task.stopped clears persisted renewal and ignores late quiet heartbeats.
    seen_effects.clear()
    now = 86200.0
    d4 = make_daemon(tmp_path / "spend-stop.db", lambda: now)
    cap_cfg = {"ceilings": {0: 100.0, 1: 100.0, 2: 0.4}, "meta": 0.15, "zone": "UTC", "caps": 4}
    for at, kind, subject, data in (
        (86200.0, "budget.configured", BUDGET, cap_cfg),
        (86201.0, "owner.said", link, {"text": "spend and stop", "channel": "C1"}),
        (86202.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (86203.0, "run.ended", "run-3", {"outcome": "ok"}),
        (86204.0, "task", "ask-2", {"brief": "spender"}),
        (86205.0, "run.started", "run-5", {"host": "local", "stream": "/s/5.jsonl", "pid": 11}),
        (86206.0, "task", "ask-2", {"brief": "watcher"}),
        (86207.0, "run.started", "run-7", {"host": "local", "stream": "/s/7.jsonl", "pid": 12}),
        (86208.0, "run.alive", "run-5", {"progress": "working", "dollars": 0.5, "tokens": {"opus/input": 100}}),
        (86209.0, "task", "ask-2", {"brief": "held work"}),
    ):
        now = at
        d4.submit(kind, subject, data)
    for i, p in enumerate(list(d4.state.live(Post))):
        d4.submit("post.published", p.id, {"ref": f"https://acme.slack.com/archives/C1/p18000000000009{i:02d}"})
    await asyncio.gather(*list(d4.running))
    held_id = next(r.id for r in d4.state.live(Run) if r.held is not None)
    seen_effects.clear()

    seq_cap = d4.state.seq
    now = 86220.0
    d4.submit("run.alive", "run-5", {"progress": "working", "dollars": 0.5, "tokens": {"opus/input": 100}})
    assert d4.state.seq == seq_cap and d4.state[held_id].held is not None and seen_effects == []

    now = 86230.0
    d4.submit("run.alive", "run-5", {"dollars": 0.7, "tokens": {"opus/input": 140}})
    await asyncio.gather(*list(d4.running))
    assert d4.state["run-5"].dollars == 0.7 and d4.state[held_id].held is not None
    assert any(k == "publish" for k, _ in seen_effects)
    for p in list(d4.state.live(Post)):
        d4.submit("post.published", p.id, {"ref": p.ref or f"https://acme.slack.com/archives/C1/p1800000000000999"})
    await asyncio.gather(*list(d4.running))
    seen_effects.clear()

    # Stop task-5 while run-5 has a persisted quiet renewal: renewal cleared, late alive ignored, retry uses run.stop.
    now = 86240.0
    d4.submit("run.alive", "run-5", {})
    assert "run-5" in d4.log.leases()
    now = 86250.0
    d4.submit("task.stopped", "task-5", {"why": "done"})
    await asyncio.gather(*list(d4.running))
    assert d4.log.leases() == {} and d4.state["run-5"].lapses == 1
    assert [d["run"] for k, d in seen_effects if k == "run.stop"] == ["run-5"]
    seen_effects.clear()

    now = 86260.0
    d4.submit("run.alive", "run-5", {})
    assert d4.log.leases() == {} and d4.state["run-5"].wait.deadline == 86250.0 + CHECK_LEASE
    now = 86250.0 + CHECK_LEASE
    d4.fire()
    await asyncio.gather(*list(d4.running))
    assert seen_effects == [("run.stop", {"run": "run-5"})]
    seen_effects.clear()
    d4.submit("run.ended", "run-5", {"outcome": "stopped"})
    await asyncio.gather(*list(d4.running))

    # Midnight rollover on budget deadline releases held run even when triggered by an otherwise-quiet alive.
    now = d4.state[BUDGET].wait.deadline
    d4.submit("run.alive", "run-7", {})
    await asyncio.gather(*list(d4.running))
    assert d4.state[held_id].held is None
    close_daemon(d4)

    # 5. Submit CPU vs history and deadlines: O(1) reads, zero scans, zero copies, zero timer changes.
    async def measure(history: int, extra_deadlines: int) -> tuple[int, int, float]:
        db = tmp_path / f"cpu-{history}-{extra_deadlines}.db"
        lg, st = Log(db), State()
        for at, kind, subject, data in (
            (1.0, "budget.configured", BUDGET, cfg),
            (2.0, "owner.said", link, {"text": "bench", "channel": "C1"}),
            (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
            (4.0, "run.ended", "run-3", {"outcome": "ok"}),
            (5.0, "task", "ask-2", {"brief": "live"}),
            (6.0, "run.started", "run-5", {"host": "local", "stream": "/s/5.jsonl", "pid": 11}),
            (7.0, "run.alive", "run-5", {"progress": "working", "dollars": 0.5, "tokens": {"opus/input": 100}}),
        ):
            st, _ = lg.append(st, at, kind, subject, data)
        old = [
            s
            for i in range(history)
            for s in (
                Task(id=f"task-old-{i}", wait=None, ask="ask-2", lane="lane-a", brief="old", outcome="ok"),
                Run(
                    id=f"run-old-{i}",
                    wait=None,
                    role="builder",
                    about=f"task-old-{i}",
                    lane="lane-a",
                    outcome="ok",
                    finished=1.0,
                ),
            )
        ] + [
            Task(id=f"task-due-{i}", wait=Wait(deadline=10000.0 + i), ask="ask-2", lane="lane-a", brief="due")
            for i in range(extra_deadlines)
        ]
        st = st.put(*old)
        lg.db.execute("begin immediate")
        with lg.db:
            lg.persist(State(), st, {}, full=True)
        lg.db.close()

        t = 10.0
        dm = make_daemon(db, lambda: t)
        try:
            counted = Counted(dm.state.subjects)
            dm.state = replace(dm.state, subjects=counted)
            timer_before, seq_before = dm.timer, dm.state.seq
            payload = {"progress": "working", "dollars": 0.5, "tokens": {"opus/input": 100}, "pid": 11}
            t0 = time.process_time()
            for _ in range(100):
                t += 1.0
                dm.submit("run.alive", "run-5", payload)
            cpu = time.process_time() - t0
            assert dm.state.subjects is counted and dm.timer is timer_before and dm.state.seq == seq_before
            assert dm.log.leases() == {"run-5": t + RUN_LEASE}
            return counted.iters, counted.reads, cpu
        finally:
            close_daemon(dm)

    small = await measure(1, 1)
    large = await measure(400, 200)
    assert small[0] == 0 and large[0] == 0 and small[1] == large[1]
    assert large[2] <= max(small[2] * 3.0, small[2] + 0.05)
