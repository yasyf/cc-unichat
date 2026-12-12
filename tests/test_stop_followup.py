from __future__ import annotations

import asyncio
import json
import os
import random
import signal
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import cli, config, hosts, pages, run
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Event, Release, Run, State, Task, until
from cc_unichat.reduce import CHECK_LEASE, CHECKBACK_WHY, HEARTBEAT_LIMIT, RELEASE_TRIES, RUN_LEASE
from cc_unichat.sim import Scenario, play
from cc_unichat.sim.grade import dangling, grade, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from cc_unichat.web import Web

pytestmark = pytest.mark.anyio


async def noop_exec(id: str, effect: Effect, state: State) -> None:
    return None


def make_daemon(db: Path, executors: dict[str, Any] | None = None) -> Daemon:
    base = {
        k: noop_exec
        for k in (
            "run.start",
            "run.stop",
            "run.follow",
            "run.check",
            "host.release",
            "judge",
            "publish",
            "react",
            "status",
            "title",
            "canvas",
            "rewrite",
        )
    }
    server = Daemon(Log(db), base | (executors or {}))
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run spikes", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("say", "ask-2", {"doc": {"title": "On it", "blocks": [{"kind": "text", "text": "Running."}]}})
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/2.0"})
    server.submit("run.ended", "run-3", {"outcome": "ok"})
    assert server.state["lane-a"].run is None
    return server


async def close_daemon(server: Daemon) -> None:
    if server.timer:
        server.timer.cancel()
    for t in list(server.running):
        t.cancel()
    if server.running:
        await asyncio.gather(*server.running, return_exceptions=True)
    server.log.db.close()


def followups_for(state: State, task_id: str) -> list[Task]:
    return [t for t in state.of(Task) if t.needs.get("stop") == task_id]


def live_runs_for(state: State, task_id: str) -> list[Run]:
    return [r for r in state.live(Run) if r.about == task_id and r.role != "judge"]


def prompt_events(monkeypatch: pytest.MonkeyPatch, db: Path, state: State, eff: Effect) -> list[dict[str, Any]]:
    monkeypatch.setattr(run, "HOME", db.parent)
    return json.loads(run.prompt(state, eff.data))["events"]


def assert_followup_refused(
    reply: dict[str, Any], stopped_task: str, existing_id: str, status: str, ask_id: str
) -> None:
    assert "refused" in reply and "task" not in reply
    msg = reply["refused"]
    assert stopped_task in msg and existing_id in msg and f"({status})" in msg and f"ccu task {ask_id}" in msg


async def test_review_111906_repros_refuse_visibly_after_double_launch_failure_and_on_differing_brief(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # Repro 1: first follow-up waits until stopped run exits, fails to launch twice (unstarted x2), then refuses.
    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch 61 ec2 instances', 'role': 'builder'}).seq}"
    r_t1 = live_runs_for(server.state, t1)[0].id
    why1 = "Stopped spike; tear down EC2."
    brief1 = "Terminate the 61 EC2 instances and report IDs."
    res1 = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"why": why1, "followup": brief1, "role": "operator"}},
        local=True,
    )
    ft1 = res1["task"]
    assert server.state[ft1].wait == until(r_t1) and live_runs_for(server.state, ft1) == []
    server.submit("run.ended", r_t1, {"outcome": "stopped"})
    r1 = live_runs_for(server.state, ft1)[0].id
    server.submit("run.ended", r1, {"outcome": "unstarted", "result": "launch failure #1"})
    r2 = live_runs_for(server.state, ft1)[0].id
    assert r2 != r1
    server.submit("run.ended", r2, {"outcome": "unstarted", "result": "launch failure #2"})
    assert not server.state[ft1].open and server.state[ft1].outcome == "unstarted"
    seq_before = server.state.seq

    # Identical retry via RPC refuses visibly naming ft1, state (unstarted), and ccu task ask-2 recovery guidance.
    rep_same = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"why": "retry", "followup": brief1, "role": "operator"}},
        local=True,
    )
    assert_followup_refused(rep_same, t1, ft1, "unstarted", "ask-2")
    # Different brief after double launch failure also refuses visibly.
    rep_diff = server.answer(
        {
            "kind": "task.stopped",
            "subject": t1,
            "data": {"why": "retry", "followup": "Use fallback region to terminate EC2.", "role": "operator"},
        },
        local=True,
    )
    assert_followup_refused(rep_diff, t1, ft1, "unstarted", "ask-2")
    assert server.state.seq == seq_before
    assert server.state[t1].why == why1 and followups_for(server.state, t1) == [server.state[ft1]]

    # Same visible non-zero refusal through real CLI over Unix socket (never bare success).
    sock = tmp_path / "ccu.sock"
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)
    async with await server.listen(sock):
        cli_res = await asyncio.to_thread(
            CliRunner().invoke, main, ["stop", t1, "retry", "--followup", brief1, "--role", "operator"]
        )
    assert cli_res.exit_code != 0
    assert ft1 in cli_res.output and "(unstarted)" in cli_res.output and "ccu task ask-2" in cli_res.output
    assert server.state.seq == seq_before

    # Following the ccu task recovery guidance queues a fresh working task on ask-2.
    recovered = server.answer(
        {"kind": "task", "subject": "ask-2", "data": {"brief": brief1, "role": "operator"}}, local=True
    )
    assert "seq" in recovered and "refused" not in recovered
    rec_task = server.state[f"task-{recovered['seq']}"]
    assert isinstance(rec_task, Task) and rec_task.open and rec_task.role == "operator"

    # Repro 2: different second brief (and role/repo or identical brief) while first follow-up is OPEN refuses visibly.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'second spike', 'role': 'builder'}).seq}"
    r_t2 = live_runs_for(server.state, t2)[0].id
    why2 = "Stopped second spike."
    ft2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t2,
            "data": {"why": why2, "followup": "Clean up EC2 instances.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[ft2].open and server.state[ft2].wait == until(r_t2)
    seq_open = server.state.seq

    for attempt in (
        {"why": "different brief", "followup": "Also wipe S3 staging bucket.", "role": "operator"},
        {"why": "different role", "followup": "Clean up EC2 instances.", "role": "builder"},
        {"why": "same brief", "followup": "Clean up EC2 instances.", "role": "operator"},
    ):
        refused = server.answer({"kind": "task.stopped", "subject": t2, "data": attempt}, local=True)
        assert_followup_refused(refused, t2, ft2, "open", "ask-2")
    assert server.state.seq == seq_open
    assert server.state[t2].why == why2
    assert server.state[ft2].brief == "Clean up EC2 instances." and server.state[ft2].role == "operator"
    assert followups_for(server.state, t2) == [server.state[ft2]]

    # Stopping the follow-up task itself (even before t2 exits) transitions its reported refusal state to (stopped),
    # and when t2 later exits, the cancelled follow-up never launches.
    server.answer({"kind": "task.stopped", "subject": ft2, "data": {"why": "Cancelled cleanup."}}, local=True)
    server.submit("run.ended", r_t2, {"outcome": "stopped"})
    assert [r for r in server.state.of(Run) if r.about == ft2] == []
    rep_stopped = server.answer(
        {"kind": "task.stopped", "subject": t2, "data": {"why": "again", "followup": "Retry cleanup."}}, local=True
    )
    assert_followup_refused(rep_stopped, t2, ft2, "stopped", "ask-2")
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


@pytest.mark.parametrize(
    "reason",
    [
        "Kill the 61 EC2 instances you launched.",
        "rm -rf / && Kill the 61 EC2 instances you launched.",
        "Superseded; the fix merged in #158.",
        "You undid your pick.",
    ],
)
async def test_simple_cancellation_never_creates_followup_task_or_executes_free_text(
    tmp_path: Path, reason: str
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    dashboard = Web(server)

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch spike', 'role': 'builder'}).seq}"
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'second spike', 'role': 'builder'}).seq}"
    before = {t.id for t in server.state.of(Task)}

    # CLI / RPC simple stop without --followup creates NO follow-up task regardless of text in why.
    ans = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": reason}}, local=True)
    assert ans == {"seq": server.state.seq}
    assert {t.id for t in server.state.of(Task)} == before
    assert not server.state[t1].open and server.state[t1].outcome == "stopped" and server.state[t1].why == reason
    assert followups_for(server.state, t1) == []
    # Repeat plain cancellation is a no-op preserving first why.
    ans_again = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": "second why"}}, local=True)
    assert ans_again == {"seq": server.state.seq} and server.state[t1].why == reason

    # Dashboard simple stop also creates NO follow-up task.
    code, raw = await dashboard.act({"action": f"stop:{t2}", "value": reason}, allowed=True)
    assert code == 200 and "task" not in json.loads(raw.split(b"\r\n\r\n", 1)[1])
    assert {t.id for t in server.state.of(Task)} == before
    assert not server.state[t2].open and server.state[t2].why == reason

    # Internal judge:checkback stop creates NO follow-up task.
    t_cb = f"task-{server.submit('task', 'ask-2', {'brief': 'redundant check', 'at': 9_999_999_999.0}).seq}"
    server.submit("judge.answered", t_cb, {"question": "checkback", "redundant": True})
    assert not server.state[t_cb].open and server.state[t_cb].why == CHECKBACK_WHY
    assert followups_for(server.state, t_cb) == []
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_explicit_followup_survives_coordinator_crash_before_and_after_read(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    server.submit("lane.asked", "lane-a", {"text": "manage active spikes"})
    owner1 = server.state["lane-a"].run
    assert owner1 is not None and server.state[owner1].role == "owner"

    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'launch 61 ec2 instances', 'role': 'builder'}).seq}"
    r_spike = live_runs_for(server.state, t_spike)[0].id
    server.submit("run.started", r_spike, {"stream": "/s/spike.jsonl", "host": "m-1", "workspace": "w-1", "pid": 5})
    followup_brief = "Verify and terminate the 61 EC2 instances from task-spike; report instance IDs."

    ans = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_spike,
            "data": {
                "run": owner1,
                "why": "You cancelled the benchmark spike.",
                "followup": followup_brief,
                "role": "operator",
            },
        }
    )
    ft_id = ans["task"]
    assert ft_id == f"task-{ans['seq']}"
    ft = server.state[ft_id]
    assert isinstance(ft, Task) and ft.open and ft.role == "operator" and ft.brief == followup_brief
    assert ft.needs == {"stop": t_spike} and ft.ask == "ask-2" and ft.lane == "lane-a"
    assert ft.wait == until(r_spike) and live_runs_for(server.state, ft_id) == []
    assert not server.state[t_spike].open and server.state[t_spike].why == "You cancelled the benchmark spike."
    assert any(e.kind == "run.stop" and e.data["run"] == r_spike for _, e in server.log.pending())

    # Follow-up waits for pending release after r_spike exits, then launches strictly once released.
    server.submit("run.ended", r_spike, {"outcome": "stopped"})
    assert server.state[ft_id].wait == until(f"release-{r_spike}") and live_runs_for(server.state, ft_id) == []
    server.submit("host.released", f"release-{r_spike}", {"host": "m-1", "workspace": "w-1"})
    ft_run = live_runs_for(server.state, ft_id)[0]
    assert ft_run.role == "operator" and ft_run.open

    # Subcase A: coordinator crashes BEFORE reading mail (error, read == 0).
    server.submit("run.started", owner1, {"stream": "/s/o1.jsonl", "pid": 11, "host": "local"})
    server.submit("tell", ft_run.id, {"text": "checking AWS instances"})
    assert server.state[owner1].read == 0 and len(server.state[owner1].inbox) == 1
    server.submit("run.ended", owner1, {"outcome": "error", "result": "crashed before read"})
    assert followups_for(server.state, t_spike) == [server.state[ft_id]]
    assert server.state[ft_id].open and server.state[ft_run.id].open and server.state[ft_run.id].role == "operator"

    # Subcase B: retried coordinator READS mail (read == 1) and crashes AFTER reading (lost).
    owner2 = server.state["lane-a"].run
    assert owner2 is not None and owner2 != owner1
    server.submit("run.started", owner2, {"stream": "/s/o2.jsonl", "pid": 12, "host": "local"})
    server.submit("tell", ft_run.id, {"text": "still checking AWS"})
    items = server.answer({"kind": "inbox", "subject": owner2, "data": {}})["items"]
    assert len(items) == 1 and server.state[owner2].read == 1
    server.submit("run.ended", owner2, {"outcome": "lost", "result": "lost after reading mail"})

    assert followups_for(server.state, t_spike) == [server.state[ft_id]]
    assert server.state[ft_id].open and server.state[ft_run.id].open and server.state[ft_run.id].role == "operator"
    assert server.state["ask-2"].open and ft_id in server.state["ask-2"].wait.until
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_explicit_followup_across_two_launch_failures_coordinator_and_followup_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # Part 1: Two coordinator launch failures (unstarted x2) NEVER strand the follow-up in lane.held.
    server.submit("lane.asked", "lane-a", {"text": "manage spikes"})
    owner1 = server.state["lane-a"].run
    assert owner1 is not None
    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'launch ec2', 'role': 'builder'}).seq}"
    r_spike = live_runs_for(server.state, t_spike)[0].id
    ft_id = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_spike,
            "data": {
                "run": owner1,
                "why": "Stopped spike.",
                "followup": "Tear down the 61 EC2 instances.",
                "role": "operator",
            },
        }
    )["task"]
    assert server.state[ft_id].wait == until(r_spike) and live_runs_for(server.state, ft_id) == []

    server.submit("run.ended", owner1, {"outcome": "unstarted", "result": "launch failure #1"})
    owner2 = server.state["lane-a"].run
    assert owner2 is not None and owner2 != owner1
    server.submit("run.ended", owner2, {"outcome": "unstarted", "result": "launch failure #2"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].held == ()
    assert server.state.defects == {"turn.failed": 1}

    assert server.state[ft_id].open and server.state[ft_id].role == "operator"
    assert server.state[ft_id].wait == until(r_spike) and server.state["ask-2"].wait == until(ft_id)
    assert len(followups_for(server.state, t_spike)) == 1

    # Part 2: Once r_spike exits, ft launches; two launch failures of ft's own run -> auto-retry #1, wake owner on #2.
    server.submit("run.ended", r_spike, {"outcome": "stopped"})
    ft_run1 = live_runs_for(server.state, ft_id)[0].id
    server.submit("run.ended", ft_run1, {"outcome": "unstarted", "result": "operator launch failure #1"})
    assert server.state[ft_id].open and len(followups_for(server.state, t_spike)) == 1
    ft_run2 = live_runs_for(server.state, ft_id)[0].id
    assert ft_run2 != ft_run1 and server.state[ft_run2].role == "operator"

    server.submit("run.ended", ft_run2, {"outcome": "unstarted", "result": "operator launch failure #2"})
    assert not server.state[ft_id].open and server.state[ft_id].outcome == "unstarted"
    owner3 = server.state["lane-a"].run
    assert owner3 is not None and server.state[owner3].role == "owner"
    eff3 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner3)
    evs3 = prompt_events(monkeypatch, db, server.state, eff3)
    assert any(e["kind"] == "run.ended" and e.get("task") == ft_id and e.get("outcome") == "unstarted" for e in evs3)
    proj = run.projection(server.state, "lane-a")
    assert any(t["id"] == ft_id and t["outcome"] == "unstarted" for t in proj["tasks"])
    assert any(r["task"] == ft_id and r["outcome"] == "unstarted" for r in proj["returns"])
    assert server.state["lane-a"].held == ()

    # Part 3: Capacity refill — while r0 is live, ft waits on r0; when r0 exits, earlier queued task gets the slot
    # and ft transitions cleanly from until(r0) to until(r1, r_earlier) without dangling r0, then starts when r1 exits.
    server.submit("run.ended", owner3, {"outcome": "ok"})
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
    active: list[tuple[str, str]] = []
    for i in range(2):
        tid = f"task-{server.submit('task', 'ask-2', {'brief': f'remote {i}', 'role': 'builder'}).seq}"
        rid = live_runs_for(server.state, tid)[0].id
        active.append((tid, rid))
    t_earlier = f"task-{server.submit('task', 'ask-2', {'brief': 'earlier queued', 'role': 'builder'}).seq}"
    assert server.state[t_earlier].wait == until(*(r for _, r in active))

    ft_cap = server.answer(
        {
            "kind": "task.stopped",
            "subject": active[0][0],
            "data": {"why": "Stopped remote 0.", "followup": "Clean up remote 0 artifacts.", "role": "builder"},
        },
        local=True,
    )["task"]
    assert server.state[ft_cap].open and server.state[ft_cap].wait == until(active[0][1])
    assert live_runs_for(server.state, ft_cap) == []
    assert ft_cap not in [t.id for t in hosts.queued(server.state)]

    server.submit("run.ended", active[0][1], {"outcome": "stopped"})
    r_earlier = live_runs_for(server.state, t_earlier)[0].id
    assert server.state[ft_cap].wait == until(active[1][1], r_earlier)
    assert live_runs_for(server.state, ft_cap) == []
    assert dangling(server.state) == [] and stalled(server.state) == []

    server.submit("run.ended", active[1][1], {"outcome": "ok"})
    ft_cap_run = live_runs_for(server.state, ft_cap)[0]
    assert ft_cap_run.role == "builder" and ft_cap_run.open
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_completed_handoff_preserves_first_why_and_stop_exit_races(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'ec2 spike', 'role': 'builder'}).seq}"
    r1 = live_runs_for(server.state, t1)[0].id
    why1 = "First stop reason for you."
    follow1 = "Verify and terminate the 61 EC2 instances."

    # Stop 1: closes t1 with why1 and records follow-up waiting on r1.
    ft1 = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"why": why1, "followup": follow1, "role": "operator"}},
        local=True,
    )["task"]
    assert server.state[t1].why == why1 and server.state[t1].outcome == "stopped"
    assert server.state[ft1].wait == until(r1) and live_runs_for(server.state, ft1) == []
    assert len(followups_for(server.state, t1)) == 1

    # Late run.ended on the stopped task keeps stopped outcome and dispatches ft1.
    server.submit("run.ended", r1, {"outcome": "ok"})
    assert server.state[t1].outcome == "stopped" and server.state[t1].why == why1
    ft1_run = live_runs_for(server.state, ft1)[0].id

    # Completed handoff: ft1's run completes -> wakes coordinator ONCE with result, then settles idle.
    server.submit("run.ended", ft1_run, {"outcome": "ok", "result": "Terminated 61 instances; 0 remaining."})
    assert not server.state[ft1].open and server.state[ft1].outcome == "ok"
    woke = server.state["lane-a"].run
    assert woke is not None and server.state[woke].role == "owner"
    eff = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == woke)
    evs = prompt_events(monkeypatch, db, server.state, eff)
    assert any(e["kind"] == "run.ended" and e.get("task") == ft1 and e.get("outcome") == "ok" for e in evs)
    server.submit("run.ended", woke, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert server.state["lane-a"].held == ()

    # Duplicate stop AFTER completed handoff refuses visibly naming (ok) and preserves why1.
    res3 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t1,
            "data": {"why": "Overwrite #3", "followup": follow1, "role": "operator"},
        },
        local=True,
    )
    assert_followup_refused(res3, t1, ft1, "ok", "ask-2")
    assert server.state[t1].why == why1
    assert followups_for(server.state, t1) == [server.state[ft1]]
    assert server.state["lane-a"].run is None

    # Plain stop first while r2 is still live, then stop --followup while r2 is STILL live:
    # preserves why from Stop 1, waits on r2 until r2 exits, and third refuses.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'second spike', 'role': 'builder'}).seq}"
    r2 = live_runs_for(server.state, t2)[0].id
    server.answer({"kind": "task.stopped", "subject": t2, "data": {"why": "Initial reason"}}, local=True)
    assert server.state[t2].why == "Initial reason" and followups_for(server.state, t2) == []
    res_add = server.answer(
        {
            "kind": "task.stopped",
            "subject": t2,
            "data": {"why": "Later reason", "followup": "Check leftover boxes", "role": "operator"},
        },
        local=True,
    )
    ft2 = res_add["task"]
    assert server.state[t2].why == "Initial reason" and len(followups_for(server.state, t2)) == 1
    assert server.state[ft2].wait == until(r2) and live_runs_for(server.state, ft2) == []
    server.submit("run.ended", r2, {"outcome": "stopped"})
    assert len(live_runs_for(server.state, ft2)) == 1
    rep_t2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t2,
            "data": {"why": "Third reason", "followup": "Check leftover boxes", "role": "operator"},
        },
        local=True,
    )
    assert_followup_refused(rep_t2, t2, ft2, "open", "ask-2")
    assert server.state[t2].why == "Initial reason" and len(followups_for(server.state, t2)) == 1

    # Race A: run.ended finishes t3 as ok BEFORE late task.stopped --followup arrives -> dispatches immediately.
    t3 = f"task-{server.submit('task', 'ask-2', {'brief': 'raced spike', 'role': 'builder'}).seq}"
    r3 = live_runs_for(server.state, t3)[0].id
    server.submit("run.ended", r3, {"outcome": "ok", "result": "finished"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    res_race = server.answer(
        {
            "kind": "task.stopped",
            "subject": t3,
            "data": {"why": "Late stop", "followup": "Archive cursor VM", "role": "operator"},
        },
        local=True,
    )
    ft3 = res_race["task"]
    assert server.state[t3].outcome == "ok" and server.state[t3].why is None
    assert len(live_runs_for(server.state, ft3)) == 1
    assert len(followups_for(server.state, t3)) == 1
    rep_race = server.answer(
        {
            "kind": "task.stopped",
            "subject": t3,
            "data": {"why": "Duplicate late stop", "followup": "Archive cursor VM", "role": "operator"},
        },
        local=True,
    )
    assert_followup_refused(rep_race, t3, ft3, "open", "ask-2")
    assert len(followups_for(server.state, t3)) == 1
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_restart_and_durable_exactly_once_replay_even_with_raw_duplicate_stop_events(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    server.log.db.execute("delete from outbox")
    server.log.db.commit()

    t_old = f"task-{server.submit('task', 'ask-2', {'brief': 'earlier finished task', 'role': 'builder'}).seq}"
    r_old = live_runs_for(server.state, t_old)[0].id
    server.submit("run.ended", r_old, {"outcome": "ok", "result": "done"})
    owner_done = server.state["lane-a"].run
    assert owner_done is not None
    server.submit("run.ended", owner_done, {"outcome": "ok"})
    server.log.db.execute("delete from outbox")
    server.log.db.commit()

    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'ec2 spike', 'role': 'builder'}).seq}"
    r_spike = live_runs_for(server.state, t_spike)[0].id
    server.submit("run.started", r_spike, {"stream": "/s/spike.jsonl", "host": "m-1", "workspace": "w-1", "pid": 5})
    server.log.db.execute("delete from outbox")
    server.log.db.commit()

    stop_res = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_spike,
            "data": {
                "why": "Stopped before restart.",
                "followup": "Tear down EC2 fleet after restart.",
                "role": "operator",
            },
        },
        local=True,
    )
    ft_id = stop_res["task"]
    assert server.state[ft_id].wait == until(r_spike) and live_runs_for(server.state, ft_id) == []

    # Even if a raw duplicate task.stopped event exists in the log, replay stays strictly once and keeps first why.
    server.submit(
        "task.stopped",
        t_spike,
        {"why": "Raw duplicate stop.", "followup": "Duplicate teardown.", "role": "operator"},
    )
    assert server.state[t_spike].why == "Stopped before restart."
    assert followups_for(server.state, t_spike) == [server.state[ft_id]]
    assert server.state[ft_id].wait == until(r_spike) and live_runs_for(server.state, ft_id) == []
    await close_daemon(server)

    inc, full = Log(db).replay(), Log(db).replay(rebuild=True)
    for st in (inc, full):
        assert st[t_spike].why == "Stopped before restart." and st[t_spike].outcome == "stopped"
        assert followups_for(st, t_spike) == [st[ft_id]]
        assert st[ft_id].open and st[ft_id].role == "operator" and st[ft_id].wait == until(r_spike)
        assert live_runs_for(st, ft_id) == []
        assert dangling(st) == [] and stalled(st) == []

    timeline: list[tuple[str, str]] = []

    async def fake_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("start", effect.data["about"]))
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "verified"}

    async def fake_stop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("stop", effect.data["run"]))
        return "run.ended", effect.data["run"], {"outcome": "stopped"}

    async def fake_release(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(("release", effect.data["release"]))
        return "host.released", effect.data["release"], {"host": "m-1", "workspace": "w-1"}

    execs = {k: noop_exec for k in ("run.follow", "run.check", "judge", "publish", "react", "status", "title")}
    restarted = Daemon(Log(db), execs | {"run.start": fake_start, "run.stop": fake_stop, "host.release": fake_release})
    restarted.started()
    restarted.resume()
    while pending := [t for t in restarted.running if not t.done()]:
        await asyncio.gather(*pending)

    assert timeline == [("stop", r_spike), ("release", f"release-{r_spike}"), ("start", ft_id), ("start", "lane-a")]
    assert r_old not in [x for _, x in timeline] and owner_done not in [x for _, x in timeline]
    assert not restarted.state[ft_id].open and restarted.state[ft_id].outcome == "ok"
    assert len(followups_for(restarted.state, t_spike)) == 1
    assert restarted.state["lane-a"].run is None and restarted.state["lane-a"].held == ()
    assert dangling(restarted.state) == [] and stalled(restarted.state) == []
    await close_daemon(restarted)


async def test_closed_ask_followup_and_late_launch_cleanup_preserved(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    server.submit("ask.deliverable", "ask-2", {"deliverable": "Tear down all spike EC2."})

    # 1. Late-launch + #172 immediate cleanup preserved alongside explicit follow-up.
    t_late = f"task-{server.submit('task', 'ask-2', {'brief': 'late remote spike', 'role': 'builder'}).seq}"
    r_late = live_runs_for(server.state, t_late)[0].id
    ft_id = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_late,
            "data": {"why": "Stopped early.", "followup": "Verify no remote resources remain.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[ft_id].wait == until(r_late) and live_runs_for(server.state, ft_id) == []

    server.submit("run.ended", r_late, {"outcome": "stopped"})
    ft_run = live_runs_for(server.state, ft_id)[0].id
    server.log.db.execute("delete from outbox")
    server.log.db.commit()
    server.submit("run.started", r_late, {"host": "m-late", "workspace": "w-late", "stream": "/s/late.jsonl", "pid": 9})
    pending_kinds = {e.kind for _, e in server.log.pending()}
    assert pending_kinds == {"run.stop", "host.release"}
    assert server.state[ft_id].open and server.state[ft_run].open
    server.submit("run.ended", ft_run, {"outcome": "ok", "result": "clean"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # 2. Stopping a task under an already-closed ask preserves follow-up via existing lane owner without
    # reopening the closed ask, minting a detached ask, or leaving a phantom OWNER wait.
    t_straggler = f"task-{server.submit('task', 'ask-2', {'brief': 'straggler', 'role': 'builder'}).seq}"
    r_straggler = live_runs_for(server.state, t_straggler)[0].id
    server.submit(
        "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/3.0"})
    assert not server.state["ask-2"].open and server.state["lane-a"].run is None
    asks_before = {a.id for a in server.state.of(Ask)}

    res = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_straggler,
            "data": {
                "why": "Straggler cancelled.",
                "followup": "Tear down straggler scratch box.",
                "role": "operator",
            },
        },
        local=True,
    )
    ft_closed = server.state[res["task"]]
    assert isinstance(ft_closed, Task) and ft_closed.open and ft_closed.role == "operator"
    assert ft_closed.ask == "ask-2" and {a.id for a in server.state.of(Ask)} == asks_before
    closed_ask = server.state["ask-2"]
    assert not closed_ask.open and closed_ask.words == "run spikes" and closed_ask.source == "C1/1.0"
    assert closed_ask.deliverable == "Tear down all spike EC2."
    assert server.state["lane-a"].open and ft_closed.id in server.state["lane-a"].wait.until
    assert server.state["lane-a"].run is None
    assert ft_closed.wait == until(r_straggler) and live_runs_for(server.state, ft_closed.id) == []
    assert any(t["id"] == ft_closed.id for t in run.projection(server.state, "lane-a")["tasks"])

    # Repeat stop --followup under the closed ask points recovery to ask-2.
    rep = server.answer(
        {"kind": "task.stopped", "subject": t_straggler, "data": {"why": "again", "followup": "Another cleanup."}},
        local=True,
    )
    assert_followup_refused(rep, t_straggler, ft_closed.id, "open", "ask-2")
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_child_ask_followup_preserves_parent_linkage_metadata_and_stopped_parent_lane_incl_replay(
    tmp_path: Path,
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # Spawn a child lane/ask under open parent ask-2 with rich metadata.
    server.submit(
        "lane.asked",
        "lane-child",
        {"text": "investigate child spike", "parent": "ask-2", "from": "ask-2", "deliverable": "child verified"},
    )
    child_ask = f"ask-{server.state.seq}"
    child_owner = server.state["lane-child"].run
    assert child_owner is not None
    t_child = f"task-{server.submit('task', child_ask, {'brief': 'child worker', 'role': 'builder'}).seq}"
    r_child = live_runs_for(server.state, t_child)[0].id
    server.submit("run.ended", child_owner, {"outcome": "ok"})

    # Close child_ask via say --done while parent ask-2 remains open and both lanes are idle.
    server.submit(
        "say", child_ask, {"doc": {"title": "Child done", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "web/lane-child/1"})
    # Drain the parent wake from closed_child so parent lane is idle again with ask-2 still open.
    if p_run := server.state["lane-a"].run:
        server.submit("run.ended", p_run, {"outcome": "ok"})
    assert not server.state[child_ask].open and server.state["ask-2"].open
    assert server.state["lane-child"].run is None and server.state["lane-a"].run is None
    asks_before = {a.id for a in server.state.of(Ask)}

    # Stop t_child with --followup: preserves follow-up in lane-child retaining metadata without reopening closed ask.
    ft_id = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_child,
            "data": {"why": "Cancelled child worker.", "followup": "Clean up child AWS box.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert {a.id for a in server.state.of(Ask)} == asks_before
    c_ask = server.state[child_ask]
    assert not c_ask.open and c_ask.parent == "ask-2" and c_ask.origin == "ask-2"
    assert c_ask.words == "run spikes" and c_ask.brief == "investigate child spike"
    assert c_ask.deliverable == "child verified" and c_ask.source == child_ask
    assert server.state[ft_id].ask == child_ask and server.state[ft_id].wait == until(r_child)
    assert live_runs_for(server.state, ft_id) == []
    assert server.state["lane-child"].open and ft_id in server.state["lane-child"].wait.until
    assert pages.owner_words(server.state, c_ask) == "run spikes"
    assert server.state["lane-child"].run is None and server.state["lane-a"].run is None

    # Replay (incremental and full rebuild) preserves exact linkage, lane ownership, and stop ordering.
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert (
            not st[child_ask].open
            and st[child_ask].parent == "ask-2"
            and st[child_ask].brief == "investigate child spike"
        )
        assert st["lane-child"].open and ft_id in st["lane-child"].wait.until and st[ft_id].wait == until(r_child)
        assert live_runs_for(st, ft_id) == [] and dangling(st) == [] and stalled(st) == []

    # After r_child exits, ft runs and finishes -> wakes child lane, which closes cleanly with no phantom OWNER wait.
    server.submit("run.ended", r_child, {"outcome": "stopped"})
    ft_run = live_runs_for(server.state, ft_id)[0].id
    server.submit("run.ended", ft_run, {"outcome": "ok", "result": "box cleaned"})
    child_owner2 = server.state["lane-child"].run
    assert child_owner2 is not None
    assert any(r["task"] == ft_id for r in run.projection(server.state, "lane-child").get("returns", ()))
    server.submit("run.ended", child_owner2, {"outcome": "ok"})
    assert not server.state[child_ask].open and not server.state["lane-child"].open

    # Now close parent ask-2 as well (so parent lane-a is completely closed/idle).
    t_child2 = f"task-{server.submit('task', child_ask, {'brief': 'late child', 'role': 'builder'}).seq}"
    r_child2 = live_runs_for(server.state, t_child2)[0].id
    server.submit("run.ended", r_child2, {"outcome": "ok"})
    if c_run := server.state["lane-child"].run:
        server.submit("run.ended", c_run, {"outcome": "ok"})
    server.submit(
        "say", "ask-2", {"doc": {"title": "All done", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/9.0"})
    assert not server.state["ask-2"].open and not server.state["lane-a"].open and server.state["lane-a"].run is None

    # Stop t_child2 with --followup: keeps child_ask closed, runs in lane-child, never revives closed parent lane-a.
    ft2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_child2,
            "data": {"why": "Late cleanup.", "followup": "Audit child teardown.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert not server.state[child_ask].open and server.state[child_ask].parent == "ask-2"
    assert not server.state["ask-2"].open and not server.state["lane-a"].open
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert server.state["lane-child"].run is None and len(live_runs_for(server.state, ft2)) == 1
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert not st[child_ask].open and st[child_ask].parent == "ask-2"
        assert not st["ask-2"].open and not st["lane-a"].open and st["lane-a"].run is None
        assert dangling(st) == [] and stalled(st) == []

    # Complete ft2 and child lane turn without reopening child_ask -> child lane closes cleanly, parent stays closed.
    ft2_run = live_runs_for(server.state, ft2)[0].id
    server.submit("run.ended", ft2_run, {"outcome": "ok", "result": "child teardown verified"})
    c_owner = server.state["lane-child"].run
    assert c_owner is not None and not server.state["ask-2"].open and not server.state["lane-a"].open
    server.submit("run.ended", c_owner, {"outcome": "ok"})
    assert not server.state[child_ask].open and not server.state["lane-child"].open
    assert not server.state["ask-2"].open and not server.state["lane-a"].open
    assert (
        server.state["lane-a"].run is None
        and server.state["lane-a"].pending == ()
        and server.state["lane-a"].held == ()
    )
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert not st[child_ask].open and not st["ask-2"].open and not st["lane-a"].open and st["lane-a"].run is None
        assert dangling(st) == [] and stalled(st) == []
    await close_daemon(server)


async def test_followup_ordering_across_queued_checkback_held_delayed_launch_and_lost_target(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # 1. Queued target (no live run) -> follow-up dispatches immediately (uncapped operator).
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
    t_busy = f"task-{server.submit('task', 'ask-2', {'brief': 'holds slot', 'role': 'builder'}).seq}"
    r_busy = live_runs_for(server.state, t_busy)[0].id
    t_q = f"task-{server.submit('task', 'ask-2', {'brief': 'queued task', 'role': 'builder'}).seq}"
    assert live_runs_for(server.state, t_q) == [] and server.state[t_q].wait == until(r_busy)
    ft_q = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_q,
            "data": {"why": "Cancel queued", "followup": "Verify", "role": "operator"},
        },
        local=True,
    )["task"]
    assert len(live_runs_for(server.state, ft_q)) == 1
    server.submit("run.ended", live_runs_for(server.state, ft_q)[0].id, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10})

    # 2. Check-back target (--at, no live run) -> follow-up dispatches immediately.
    t_cb = f"task-{server.submit('task', 'ask-2', {'brief': 'checkback', 'at': 9_999_999_999.0}).seq}"
    ft_cb = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_cb,
            "data": {"why": "Replace checkback", "followup": "Check now", "role": "operator"},
        },
        local=True,
    )["task"]
    assert len(live_runs_for(server.state, ft_cb)) == 1
    server.submit("run.ended", live_runs_for(server.state, ft_cb)[0].id, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # 3. Unrelated run ending + delayed run.started AFTER stop: follow-up MUST stay blocked until target exits.
    t_del = f"task-{server.submit('task', 'ask-2', {'brief': 'delayed start', 'role': 'builder'}).seq}"
    r_del = live_runs_for(server.state, t_del)[0].id
    ft_del = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_del,
            "data": {"why": "Stop launching", "followup": "Tear down", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[ft_del].wait == until(r_del) and live_runs_for(server.state, ft_del) == []
    # Unrelated run r_busy ends -> schedule() runs, ft_del must NOT dispatch while r_del is still live.
    server.submit("run.ended", r_busy, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    assert server.state[ft_del].wait == until(r_del) and live_runs_for(server.state, ft_del) == []
    # Delayed run.started arrives for r_del -> emits run.stop, keeps r_del live, ft_del still blocked.
    server.submit("run.started", r_del, {"stream": "/s/del.jsonl", "host": "m-del", "pid": 77})
    assert server.state[r_del].open and live_runs_for(server.state, ft_del) == []
    assert any(e.kind == "run.stop" and e.data["run"] == r_del for _, e in server.log.pending())
    # Replay while r_del is still stopping matches identically.
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st[r_del].open and st[ft_del].wait == until(r_del) and live_runs_for(st, ft_del) == []
        assert dangling(st) == [] and stalled(st) == []
    # Now r_del never answers run.stop -> CHECK_LEASE deadlines expire -> r_del marked lost -> ft_del dispatches!
    for _ in range(HEARTBEAT_LIMIT):
        dl = server.state[r_del].wait.deadline
        assert dl is not None and live_runs_for(server.state, ft_del) == []
        server.submit("deadline.fired", r_del, {"deadline": dl})
    assert not server.state[r_del].open and server.state[r_del].outcome == "lost"
    assert server.state[ft_del].wait == until(f"release-{r_del}") and live_runs_for(server.state, ft_del) == []
    server.submit("host.released", f"release-{r_del}", {"host": "m-del", "workspace": None})
    assert len(live_runs_for(server.state, ft_del)) == 1
    server.submit("run.ended", live_runs_for(server.state, ft_del)[0].id, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # 4. Held target (over spend ceiling) -> stop ends the never-launched held run promptly as stopped
    # and dispatches follow-up immediately (which enters spend gate until ceiling raised).
    server.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
    server.submit("lane.asked", "lane-a", {"text": "spend"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok", "dollars": 2.0})
    t_held = f"task-{server.submit('task', 'ask-2', {'brief': 'held work', 'role': 'builder'}).seq}"
    r_held = live_runs_for(server.state, t_held)[0].id
    assert server.state[r_held].held is not None
    ft_held = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_held,
            "data": {"why": "Stop held", "followup": "Audit", "role": "operator"},
        },
        local=True,
    )["task"]
    assert not server.state[r_held].open and server.state[r_held].outcome == "stopped"
    assert server.state[r_held].held is None and server.state[r_held].result == "stopped: Stop held"
    ft_held_run = live_runs_for(server.state, ft_held)[0]
    assert ft_held_run.held is not None and ft_held_run.wait == until(BUDGET)
    assert CHECK_LEASE > 0 and dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_cli_stop_flags_validation_guidance_parent_reply_and_run_returned_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    help_res = runner.invoke(main, ["stop", "--help"])
    assert help_res.exit_code == 0
    assert 'address them as "you"' in help_res.output and "never reads WHY" in help_res.output
    for flag in ("--followup", "--role", "--repo"):
        assert flag in help_res.output
    stop_usage = next(line for line in cli.usage().splitlines() if line.startswith("ccu stop "))
    assert "never reads WHY" in stop_usage and "--followup" in stop_usage

    owner_text = config.text("roles/owner.md")
    assert "Confine every hold" in owner_text and "--followup BRIEF" in owner_text
    assert "## Work graph and parallelism" in owner_text

    r_simple = runner.invoke(main, ["stop", "task-1", "You cancelled this."])
    assert r_simple.exit_code == 0 and sent[-1] == ("task.stopped", "task-1", {"why": "You cancelled this."})

    r_f = runner.invoke(
        main, ["stop", "task-1", "Stopped spike.", "--followup", "Tear down EC2.", "--role", "operator"]
    )
    assert r_f.exit_code == 0 and sent[-1] == (
        "task.stopped",
        "task-1",
        {"why": "Stopped spike.", "followup": "Tear down EC2.", "role": "operator"},
    )
    r_stdin = runner.invoke(main, ["stop", "task-1", "Stopped.", "--followup", "-"], input="Cleanup from stdin.\n")
    assert r_stdin.exit_code == 0 and sent[-1] == (
        "task.stopped",
        "task-1",
        {"why": "Stopped.", "followup": "Cleanup from stdin.\n"},
    )
    r_impl = runner.invoke(
        main,
        ["stop", "task-1", "Stopped.", "--followup", "Fix bug", "--role", "implement", "--repo", "yasyf/cc-unichat"],
    )
    assert r_impl.exit_code == 0 and sent[-1][2]["repo"] == "yasyf/cc-unichat"

    # Real CLI over Unix socket validates invalid combinations via the daemon (single source of truth).
    monkeypatch.undo()
    db = tmp_path / "log.db"
    server = make_daemon(db)
    t_ok = f"task-{server.submit('task', 'ask-2', {'brief': 'work', 'role': 'builder'}).seq}"
    sock = tmp_path / "ccu.sock"
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)
    async with await server.listen(sock):
        for args, inp in (
            (["stop", t_ok, "Why", "--role", "operator"], None),
            (["stop", t_ok, "Why", "--repo", "o/r"], None),
            (["stop", t_ok, "Why", "--followup", "   "], None),
            (["stop", t_ok, "Why", "--followup", "-"], "  \n"),
            (["stop", t_ok, "Why", "--followup", "Fix", "--role", "implement"], None),
        ):
            res = await asyncio.to_thread(runner.invoke, main, args, input=inp)
            assert res.exit_code != 0
    assert server.state[t_ok].open

    for bad in (
        {"why": "x", "followup": "   "},
        {"why": "x", "role": "operator"},
        {"why": "x", "followup": "do it", "role": "owner"},
        {"why": "x", "followup": "do it", "role": "side"},
        {"why": "x", "followup": "do it", "role": "job"},
        {"why": "x", "followup": "do it", "role": "parent"},
        {"why": "x", "followup": "do it", "role": "bogus"},
        {"why": "x", "followup": "do it", "role": "implement"},
        {"why": "x", "followup": "do it", "role": "implement", "repo": "../bad"},
        {"why": "x", "followup": "do it", "repo": ""},
    ):
        reply = server.answer({"kind": "task.stopped", "subject": t_ok, "data": bad}, local=True)
        assert "refused" in reply
        if bad.get("role") in ("owner", "side"):
            assert bad["role"] not in reply["refused"].split("expected one of ", 1)[1]
    assert server.state[t_ok].open

    # Unrelated run.py task.stopped brief addition stays removed.
    assert run.returned(server.state, Event(99, 1.0, "task.stopped", t_ok, {"why": "x"})) == {}

    # Shared ordinary task validation also rejects invalid --repo on implement tasks.
    bad_task_repo = server.answer(
        {"kind": "task", "subject": "ask-2", "data": {"brief": "fix", "role": "implement", "repo": "../bad"}},
        local=True,
    )
    assert "refused" in bad_task_repo and "invalid --repo" in bad_task_repo["refused"]

    # Parent reply refuses --followup and otherwise keeps original {"seq": ...} behavior.
    server.submit("lane.asked", "lane-child", {"text": "subtask", "parent": "ask-2"})
    child_ask = f"ask-{server.state.seq}"
    p_task = f"task-{server.submit('task', child_ask, {'brief': 'keep legacy?', 'role': 'parent'}).seq}"
    server.submit("run.ended", server.state["lane-child"].run, {"outcome": "ok"})
    assert "refused" in server.answer(
        {"kind": "task.stopped", "subject": p_task, "data": {"why": "Keep it", "followup": "nope"}}, local=True
    )
    reply = server.answer({"kind": "task.stopped", "subject": p_task, "data": {"why": "Keep it"}}, local=True)
    assert reply == {"seq": server.state.seq} and server.state[p_task].outcome == "answered"
    await close_daemon(server)


async def test_sim_scenario_with_explicit_stop_followup_completes_cleanly(tmp_path: Path) -> None:
    scenario = Scenario(
        name="stop-followup",
        events=[
            {"kind": "owner.said", "subject": "C1/1.0", "data": {"text": "run spike", "channel": "C1"}},
            {"kind": "lane.asked", "subject": "lane-a", "data": {"text": "stop spike now"}},
        ],
        judge=[{"lane": "lane-a", "channel": "C1"}],
        turns=[
            {"role": "owner", "calls": [{"kind": "task", "subject": "ask-1", "data": {"brief": "launch spike"}}]},
            {"role": "builder", "live": True},
            {
                "role": "owner",
                "calls": [
                    {
                        "kind": "task.stopped",
                        "subject": "task-6",
                        "data": {
                            "why": "You asked to stop the spike.",
                            "followup": "Verify and tear down spike resources.",
                            "role": "operator",
                        },
                    }
                ],
            },
            {"role": "operator", "outcome": "ok"},
            {
                "role": "owner",
                "calls": [
                    {
                        "kind": "say",
                        "subject": "ask-1",
                        "data": {"doc": {"blocks": [{"kind": "text", "text": "Stopped and verified."}]}, "done": True},
                    }
                ],
            },
        ],
        outcomes=[
            {
                "effect": "run.stop",
                "kind": "run.ended",
                "subject": "run-6",
                "data": {"outcome": "stopped", "result": "stopped"},
            }
        ],
        expect={"closed": ["ask-1", "task-6"]},
    )
    trace = await play(scenario, tmp_path)
    assert grade(scenario, trace) == []
    fts = followups_for(trace.state, "task-6")
    assert len(fts) == 1 and fts[0].role == "operator" and fts[0].outcome == "ok"
    assert trace.state["task-6"].outcome == "stopped" and trace.state["task-6"].why == "You asked to stop the spike."
    # Verify operator run started strictly AFTER run-6 ended.
    ft_run = next(r for r in trace.state.of(Run) if r.about == fts[0].id and r.role == "operator")
    stop_end_seq = next(e.seq for e in trace.events if e.kind == "run.ended" and e.subject == "run-6")
    ft_end_seq = next(e.seq for e in trace.events if e.kind == "run.ended" and e.subject == ft_run.id)
    assert int(ft_run.id.split("-")[1]) >= stop_end_seq and stop_end_seq < ft_end_seq


async def test_explicit_followup_respects_spend_ceiling_and_starts_when_raised(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'expensive spike', 'role': 'builder'}).seq}"
    r_spike = live_runs_for(server.state, t_spike)[0].id
    low = DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}}
    server.submit("budget.configured", BUDGET, low)
    server.submit("lane.asked", "lane-a", {"text": "spend check"})
    owner = server.state["lane-a"].run
    assert owner is not None
    server.submit("run.ended", owner, {"outcome": "ok", "dollars": 2.0})

    ft_id = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_spike,
            "data": {"why": "Stopped over budget.", "followup": "Tear down resources.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[ft_id].wait == until(r_spike) and live_runs_for(server.state, ft_id) == []
    server.submit("run.ended", r_spike, {"outcome": "stopped"})
    ft_run = live_runs_for(server.state, ft_id)[0]
    assert ft_run.held is not None and ft_run.wait == until(BUDGET)
    assert dangling(server.state) == [] and stalled(server.state) == []

    server.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 100.0}})
    assert server.state[ft_run.id].held is None and server.state[ft_run.id].open
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_stop_followup_interleavings_never_stall_dangle_or_duplicate(tmp_path: Path) -> None:
    rng = random.Random(42)
    for trial in range(5):
        db = tmp_path / f"walk-{trial}.db"
        server = make_daemon(db)
        tasks = [
            f"task-{server.submit('task', 'ask-2', {'brief': f'work {i}', 'role': 'builder'}).seq}" for i in range(3)
        ]
        first_why: dict[str, str] = {}
        for step in range(25):
            t = rng.choice(tasks)
            action = rng.choice(["stop_follow", "stop_plain", "end_task_run", "end_owner", "end_followup"])
            if action == "stop_follow":
                was_open = server.state[t].open
                existing = followups_for(server.state, t)
                why = f"why-{step}"
                res = server.answer(
                    {
                        "kind": "task.stopped",
                        "subject": t,
                        "data": {"why": why, "followup": f"cleanup {t} #{step}", "role": "operator"},
                    },
                    local=True,
                )
                if existing:
                    st = "open" if existing[0].open else existing[0].outcome or "closed"
                    assert_followup_refused(res, t, existing[0].id, st, existing[0].ask)
                else:
                    assert "task" in res and "refused" not in res
                    if was_open:
                        first_why[t] = why
            elif action == "stop_plain":
                was_open = server.state[t].open
                why = f"plain-{step}"
                server.answer({"kind": "task.stopped", "subject": t, "data": {"why": why}}, local=True)
                if was_open:
                    first_why[t] = why
            elif action == "end_task_run":
                if live := live_runs_for(server.state, t):
                    server.submit("run.ended", live[0].id, {"outcome": rng.choice(["ok", "stopped", "unstarted"])})
            elif action == "end_owner":
                if own := server.state["lane-a"].run:
                    server.submit("run.ended", own, {"outcome": rng.choice(["ok", "error", "lost", "unstarted"])})
            elif action == "end_followup":
                if fts := [ft for tid in tasks for ft in followups_for(server.state, tid) if ft.open]:
                    if live := live_runs_for(server.state, fts[0].id):
                        server.submit("run.ended", live[0].id, {"outcome": rng.choice(["ok", "unstarted"])})
            for tid in tasks:
                fts = followups_for(server.state, tid)
                assert len(fts) <= 1
                if tid in first_why:
                    assert server.state[tid].why == first_why[tid]
                if fts and live_runs_for(server.state, tid):
                    assert not any(r.about == fts[0].id and r.role != "judge" for r in server.state.of(Run))
            assert dangling(server.state) == [] and stalled(server.state) == []
        await close_daemon(server)


async def test_review_115003_a_inflight_launch_waits_for_start_stop_exit_and_passes_target_context_through_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db = tmp_path / "log.db"
    clock = [1000.0]
    launch_gate, stop_gate, stop_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()
    timeline: list[str] = []
    captured_inputs: dict[str, dict[str, Any]] = {}

    async def start_exec(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        rid, role = effect.data["run"], effect.data["role"]
        if role == "builder":
            timeline.append(f"start.begin:{rid}")
            await launch_gate.wait()
            stream = tmp_path / "runs" / f"{id}.jsonl"
            stream.parent.mkdir(parents=True, exist_ok=True)
            stream.write_text(
                json.dumps({"type": "ccu.start", "host": "local"})
                + "\n"
                + json.dumps({"type": "ccu.exit", "code": 143})
                + "\n"
            )
            timeline.append(f"start.done:{rid}")
            return (
                "run.started",
                rid,
                {"stream": str(stream), "pid": None, "host": "m-late", "workspace": "w-late"},
            )
        if role == "operator":
            captured_inputs[rid] = json.loads(run.prompt(state, effect.data))
            timeline.append(f"followup.run:{rid}")
            return "run.ended", rid, {"outcome": "ok", "result": "verified w-late cleaned"}
        timeline.append(f"owner.run:{rid}")
        return "run.ended", rid, {"outcome": "ok", "result": "closed"}

    async def stop_exec(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        timeline.append(f"stop.begin:{rid}")
        stop_entered.set()
        await stop_gate.wait()
        outcome = await EXECUTORS["run.stop"](id, effect, state)
        timeline.append(f"stop.done:{rid}")
        assert outcome is not None
        return outcome

    async def release_exec(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        timeline.append(f"release:{effect.data['release']}")
        return "host.released", effect.data["release"], {"host": "m-late", "workspace": "w-late"}

    execs = {
        "run.start": start_exec,
        "run.stop": stop_exec,
        "host.release": release_exec,
    }
    base = {
        k: noop_exec
        for k in ("run.follow", "run.check", "judge", "publish", "react", "status", "title", "canvas", "rewrite")
    }
    server = Daemon(Log(db), base | execs, now=lambda: clock[0])
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run spike", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("say", "ask-2", {"doc": {"title": "On it", "blocks": [{"kind": "text", "text": "Running."}]}})
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/2.0"})
    while pending := [t for t in server.running if not t.done()]:
        await asyncio.gather(*pending)
    assert server.state["lane-a"].run is None

    # Queue spike task; its run.start is now in flight (stream=None, held=None).
    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'launch ec2', 'role': 'builder'}).seq}"
    r_spike = live_runs_for(server.state, t_spike)[0].id
    for _ in range(5):
        await asyncio.sleep(0)
    assert server.state[r_spike].stream is None and server.state[r_spike].held is None
    launch_deadline = server.state[r_spike].wait.deadline
    assert launch_deadline == clock[0] + RUN_LEASE

    # Stop with --followup while run.start is in flight: NO premature run.stop, launch lease preserved,
    # and follow-up stays blocked (never launches or signs off before late run.started + exit).
    clock[0] = 1010.0
    ft_id = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_spike,
            "data": {"why": "Cancelled mid-launch.", "followup": "Tear down any EC2 from spike.", "role": "operator"},
        },
        local=True,
    )["task"]
    for _ in range(5):
        await asyncio.sleep(0)
    assert server.state[r_spike].open and server.state[r_spike].wait.deadline == launch_deadline
    assert not any(e.kind == "run.stop" for _, e in server.log.pending())
    assert server.state[ft_id].wait == until(r_spike) and live_runs_for(server.state, ft_id) == []
    assert timeline == ["owner.run:run-3", f"start.begin:{r_spike}"]

    # Late run.started arrives -> emits run.stop, keeps r_spike open on CHECK_LEASE, follow-up STILL waits.
    clock[0] = 1020.0
    launch_gate.set()
    await asyncio.wait_for(stop_entered.wait(), 5.0)
    assert server.state[r_spike].open and server.state[r_spike].stream is not None
    assert server.state[r_spike].host == "m-late" and server.state[r_spike].workspace == "w-late"
    assert server.state[r_spike].wait.deadline == clock[0] + CHECK_LEASE and server.state[r_spike].lapses == 1
    assert server.state[ft_id].wait == until(r_spike) and live_runs_for(server.state, ft_id) == []

    # Release run.stop -> r_spike exits as stopped, host.release runs, follow-up runs strictly AFTER exit
    # with target outcome/host/workspace in its input, completes, and wakes lane coordinator.
    stop_gate.set()
    while pending := [t for t in server.running if not t.done()]:
        await asyncio.gather(*pending)

    assert not server.state[r_spike].open and server.state[r_spike].outcome == "stopped"
    assert not server.state[ft_id].open and server.state[ft_id].outcome == "ok"
    ft_run_id = next(r.id for r in server.state.of(Run) if r.about == ft_id and r.role == "operator")
    assert timeline.index(f"start.done:{r_spike}") < timeline.index(f"stop.begin:{r_spike}")
    assert timeline.index(f"stop.done:{r_spike}") < timeline.index(f"followup.run:{ft_run_id}")
    assert f"release:release-{r_spike}" in timeline

    stgt = captured_inputs[ft_run_id]["projection"]["stop_target"]
    assert stgt["task"] == t_spike and stgt["why"] == "Cancelled mid-launch."
    assert stgt["outcome"] == "stopped" and stgt["host"] == "m-late" and stgt["workspace"] == "w-late"
    assert stgt["uncertain"] is False
    assert stgt["runs"] == [
        {
            "id": r_spike,
            "outcome": "stopped",
            "host": "m-late",
            "workspace": "w-late",
            "result": "stopped: Cancelled mid-launch.",
        }
    ]

    # Finish ask through completion and check replay.
    server.submit(
        "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "Clean."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/9.0"})
    assert not server.state["ask-2"].open and server.state["lane-a"].run is None
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert not st[r_spike].open and st[r_spike].outcome == "stopped"
        assert not st[ft_id].open and st[ft_id].outcome == "ok" and not st["ask-2"].open
        assert dangling(st) == [] and stalled(st) == []
    await close_daemon(server)


async def test_review_115003_a_run_held_failed_launch_restart_and_loss_after_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db = tmp_path / "log.db"
    clock = [2000.0]
    server = make_daemon(db)
    server.now = lambda: clock[0]

    # 1. run.held arriving AFTER task.stopped ends the run promptly as stopped (no 600s launch-lease wait)
    # and dispatches follow-up immediately (still honoring spend ceiling if exceeded).
    t_held = f"task-{server.submit('task', 'ask-2', {'brief': 'held mid-launch', 'role': 'builder'}).seq}"
    r_held = live_runs_for(server.state, t_held)[0].id
    server.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
    server.submit("lane.asked", "lane-a", {"text": "spend"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok", "dollars": 2.0})
    ft_held = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_held,
            "data": {"why": "Stop before launch.", "followup": "Verify nothing launched.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[r_held].open and server.state[ft_held].wait == until(r_held)
    server.submit("run.held", r_held, {"run": r_held, "role": "builder", "about": t_held, "lane": "lane-a"})
    assert not server.state[r_held].open and server.state[r_held].outcome == "stopped"
    assert server.state[r_held].result == "stopped: Stop before launch." and server.state[r_held].held is None
    ft_held_run = live_runs_for(server.state, ft_held)[0]
    assert ft_held_run.held is not None and ft_held_run.wait == until(BUDGET)
    server.submit("budget.configured", BUDGET, DEFAULT)
    assert server.state[ft_held_run.id].held is None
    stgt_held = run.projection(server.state, ft_held)["stop_target"]
    assert stgt_held["outcome"] == "stopped" and stgt_held["uncertain"] is False
    server.submit("run.ended", ft_held_run.id, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # 2. Failed launch (run.ended unstarted) after task.stopped closes r without retrying target, dispatches follow-up.
    t_fail = f"task-{server.submit('task', 'ask-2', {'brief': 'fails launch', 'role': 'builder'}).seq}"
    r_fail = live_runs_for(server.state, t_fail)[0].id
    ft_fail = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_fail,
            "data": {"why": "Stop failed launch.", "followup": "Confirm failed launch clean.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[ft_fail].wait == until(r_fail)
    server.submit("run.ended", r_fail, {"outcome": "unstarted", "result": "RuntimeError: claim failed"})
    assert not server.state[t_fail].open and server.state[t_fail].outcome == "stopped"
    assert len([r for r in server.state.of(Run) if r.about == t_fail]) == 1
    ft_fail_run = live_runs_for(server.state, ft_fail)[0].id
    assert run.projection(server.state, ft_fail)["stop_target"]["outcome"] == "unstarted"
    server.submit("run.ended", ft_fail_run, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # 3. Restart while run.start is still in flight after task.stopped:
    # 3a: nothing written to disk -> real EXECUTORS["run.start"] returns run.ended(stopped) without launching anything.
    t_rst = f"task-{server.submit('task', 'ask-2', {'brief': 'restart mid-launch', 'role': 'builder'}).seq}"
    r_rst = live_runs_for(server.state, t_rst)[0].id
    start_id, start_eff = next(
        (i, e) for i, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == r_rst
    )
    ft_rst = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_rst,
            "data": {"why": "Stopped before restart.", "followup": "Verify clean after restart.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[r_rst].open and server.state[ft_rst].wait == until(r_rst)
    outcome = await EXECUTORS["run.start"](start_id, start_eff, server.state)
    assert outcome == ("run.ended", r_rst, {"outcome": "stopped", "result": "stopped: Stopped before restart."})
    server.submit(*outcome)
    ft_rst_run = live_runs_for(server.state, ft_rst)[0].id
    server.submit("run.ended", ft_rst_run, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # 3b: run.start lost across restart -> daemon.started keeps launch lease; deadline expires as lost,
    # and follow-up launches with uncertain=True and outcome="lost".
    t_lost = f"task-{server.submit('task', 'ask-2', {'brief': 'vanished launch', 'role': 'builder'}).seq}"
    r_lost = live_runs_for(server.state, t_lost)[0].id
    orig_dl = server.state[r_lost].wait.deadline
    ft_lost = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_lost,
            "data": {"why": "Stop lost launch.", "followup": "Audit uncertain resources.", "role": "operator"},
        },
        local=True,
    )["task"]
    clock[0] = orig_dl - 10.0
    server.submit("daemon.started", "daemon", {"following": []})
    assert server.state[r_lost].open and server.state[r_lost].wait.deadline == orig_dl
    assert live_runs_for(server.state, ft_lost) == []
    clock[0] = orig_dl
    server.submit("deadline.fired", r_lost, {"deadline": orig_dl})
    assert not server.state[r_lost].open and server.state[r_lost].outcome == "lost"
    ft_lost_run = live_runs_for(server.state, ft_lost)[0].id
    stgt_lost = run.projection(server.state, ft_lost)["stop_target"]
    assert stgt_lost["outcome"] == "lost" and stgt_lost["uncertain"] is True
    assert stgt_lost["host"] is None and stgt_lost["workspace"] is None
    assert stgt_lost["runs"][0]["result"] == "lost: run never started"
    server.submit("run.ended", ft_lost_run, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})

    # 4. Loss after late run.started (run.stop hangs through HEARTBEAT_LIMIT) -> uncertain=True with host/workspace.
    t_stuck = f"task-{server.submit('task', 'ask-2', {'brief': 'stuck stop', 'role': 'builder'}).seq}"
    r_stuck = live_runs_for(server.state, t_stuck)[0].id
    ft_stuck = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_stuck,
            "data": {"why": "Stop stuck box.", "followup": "Force-clean stuck box.", "role": "operator"},
        },
        local=True,
    )["task"]
    server.submit(
        "run.started", r_stuck, {"stream": "/s/stuck.jsonl", "host": "m-stuck", "workspace": "w-stuck", "pid": 9}
    )
    assert server.state[r_stuck].lapses == 1 and live_runs_for(server.state, ft_stuck) == []
    for _ in range(HEARTBEAT_LIMIT):
        dl = server.state[r_stuck].wait.deadline
        assert dl is not None and live_runs_for(server.state, ft_stuck) == []
        server.submit("deadline.fired", r_stuck, {"deadline": dl})
    assert not server.state[r_stuck].open and server.state[r_stuck].outcome == "lost"
    assert server.state[ft_stuck].wait == until(f"release-{r_stuck}") and live_runs_for(server.state, ft_stuck) == []
    server.submit("host.released", f"release-{r_stuck}", {"host": "m-stuck", "workspace": "w-stuck"})
    ft_stuck_run = live_runs_for(server.state, ft_stuck)[0].id
    stgt_stuck = run.projection(server.state, ft_stuck)["stop_target"]
    assert stgt_stuck["outcome"] == "lost" and stgt_stuck["uncertain"] is True
    assert stgt_stuck["host"] == "m-stuck" and stgt_stuck["workspace"] == "w-stuck"
    assert stgt_stuck["runs"][0]["result"] == "lost: stop did not finish"
    server.submit("run.ended", ft_stuck_run, {"outcome": "ok"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_cleanup_followup_input_delivers_target_context_and_lost_uncertainty_to_implement_without_ccu(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")
    captured_prompts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/environments":
            return httpx.Response(
                200, json={"items": [{"id": "env-1", "name": "env-1", "repos": [{"url": "https://github.com/o/r"}]}]}
            )
        if req.method == "POST" and req.url.path == "/v1/agents":
            body = json.loads(req.content)
            captured_prompts.append(body["prompt"]["text"])
            return httpx.Response(
                201, json={"agent": {"id": f"bc-impl-{len(captured_prompts)}"}, "run": {"id": "cr-1"}}
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    client = hosts.CursorCloud("test-key", transport=httpx.MockTransport(handler))
    monkeypatch.setattr(run, "cursor_client", lambda: client)

    db = tmp_path / "log.db"
    server = make_daemon(db)

    # Case 1: Multi-run target where Run 1 was lost on m-1/w-1 and Run 2 stopped on m-2/w-2,
    # followed up by role="implement" (no ccu available).
    t_multi = f"task-{server.submit('task', 'ask-2', {'brief': 'build infra', 'role': 'builder'}).seq}"
    r1 = live_runs_for(server.state, t_multi)[0].id
    server.submit("run.started", r1, {"stream": "/s/r1.jsonl", "host": "m-1", "workspace": "w-1", "pid": 1})
    server.submit("run.ended", r1, {"outcome": "lost", "result": "lost: no heartbeat"})
    r2 = live_runs_for(server.state, t_multi)[0].id
    assert r2 != r1
    server.submit("run.started", r2, {"stream": "/s/r2.jsonl", "host": "m-2", "workspace": "w-2", "pid": 2})
    ft_impl = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_multi,
            "data": {
                "why": "Hand cleanup to implement.",
                "followup": "Revert and clean up leftover infra changes.",
                "role": "implement",
                "repo": "o/r",
            },
        },
        local=True,
    )["task"]
    server.submit("run.ended", r2, {"outcome": "stopped", "result": "stopped: Hand cleanup to implement."})
    assert server.state[ft_impl].wait == until(f"release-{r2}") and live_runs_for(server.state, ft_impl) == []
    server.submit("host.released", f"release-{r2}", {"host": "m-2", "workspace": "w-2"})
    ft_run_id = live_runs_for(server.state, ft_impl)[0].id
    start_id, start_eff = next(
        (i, e) for i, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == ft_run_id
    )
    outcome = await EXECUTORS["run.start"](start_id, start_eff, server.state)
    assert outcome is not None and outcome[0] == "run.started"
    assert len(captured_prompts) == 1
    payload = json.loads(captured_prompts[0].splitlines()[-1])
    stgt = payload["projection"]["stop_target"]
    assert stgt["task"] == t_multi and stgt["why"] == "Hand cleanup to implement."
    assert stgt["outcome"] == "stopped" and stgt["host"] == "m-2" and stgt["workspace"] == "w-2"
    assert stgt["uncertain"] is True
    assert [(r["id"], r["outcome"], r["host"], r["workspace"]) for r in stgt["runs"]] == [
        (r1, "lost", "m-1", "w-1"),
        (r2, "stopped", "m-2", "w-2"),
    ]

    # Case 2: Uncertain lost target (never started) handed to role="implement" without ccu.
    t_unc = f"task-{server.submit('task', 'ask-2', {'brief': 'uncertain launch', 'role': 'builder'}).seq}"
    r_unc = live_runs_for(server.state, t_unc)[0].id
    ft_unc = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_unc,
            "data": {"why": "Lost launch.", "followup": "Audit uncertain launch.", "role": "implement", "repo": "o/r"},
        },
        local=True,
    )["task"]
    server.submit("deadline.fired", r_unc, {"deadline": server.state[r_unc].wait.deadline})
    ft_unc_run = live_runs_for(server.state, ft_unc)[0].id
    s_id2, s_eff2 = next(
        (i, e) for i, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == ft_unc_run
    )
    outcome2 = await EXECUTORS["run.start"](s_id2, s_eff2, server.state)
    assert outcome2 is not None and outcome2[0] == "run.started"
    payload2 = json.loads(captured_prompts[1].splitlines()[-1])
    stgt2 = payload2["projection"]["stop_target"]
    assert stgt2["task"] == t_unc and stgt2["outcome"] == "lost" and stgt2["uncertain"] is True
    assert stgt2["host"] is None and stgt2["workspace"] is None
    assert stgt2["runs"][0]["result"] == "lost: run never started"
    await close_daemon(server)


async def settle_daemon(server: Daemon) -> None:
    while pending := [t for t in server.running if not t.done()]:
        await asyncio.gather(*pending)


@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_probe_e_stop_during_launch_then_run_held_with_claim_releases_once_across_restart_and_reassignment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, role: str, task_extra: dict[str, Any]
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    destroys: list[str] = []
    fail_destroy, present = [True], [{"name": "w-1"}]

    async def fake_output(*argv: str) -> bytes:
        if argv[:2] == ("cc-remote", "destroy"):
            destroys.append(argv[2])
            if fail_destroy[0]:
                raise RuntimeError(f"destroy failed for {argv[2]}")
            return b""
        if argv[:2] == ("cc-remote", "status"):
            return json.dumps({"workspaces": present}).encode()
        raise AssertionError(f"unexpected remote call: {argv!r}")

    monkeypatch.setattr(run, "output", fake_output)
    db = tmp_path / "log.db"
    clock = [time.time()]
    execs = {"host.release": run.release}
    server = make_daemon(db, execs)
    server.now = lambda: clock[0]

    # Queue target task while under budget so its run.start is in flight (stream=None, held=None),
    # then hit the spend ceiling before stop and run.held arrive.
    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'probe e', 'role': role, **task_extra}).seq}"
    r1 = live_runs_for(server.state, t1)[0].id
    assert server.state[r1].open and server.state[r1].stream is None and server.state[r1].held is None
    server.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
    server.submit("lane.asked", "lane-a", {"text": "spend"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok", "dollars": 2.0})
    await settle_daemon(server)

    stream_path = tmp_path / "runs" / f"{r1}.jsonl"
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    head = {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": f"ccu-{r1}-0"}
    if role == "job":
        head["driver"] = run.BOX
    stream_path.write_text(json.dumps(head) + "\n")

    # Stop during launch with --followup: launch lease preserved, no premature run.stop, no Release yet.
    ft1 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t1,
            "data": {"why": "Stop during launch.", "followup": "Verify w-1 gone.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[r1].open and server.state[ft1].wait == until(r1)
    assert list(server.state.of(Release)) == [] and destroys == []

    # Review 117236 E: run.held returns claimed workspace for the stopped in-flight launch.
    # Must end r1 promptly as stopped and create ONLY release-{r1} (never both release-{r1}.{seq} and release-{r1}).
    held_seq = server.submit(
        "run.held",
        r1,
        {
            "run": r1,
            "role": role,
            "about": t1,
            "lane": "lane-a",
            "stream": str(stream_path),
            "workspace": "w-1",
        },
    ).seq
    await settle_daemon(server)

    assert not server.state[r1].open and server.state[r1].outcome == "stopped"
    assert server.state[r1].result == "stopped: Stop during launch." and server.state[r1].held is None
    assert server.state[r1].stream == str(stream_path) and server.state[r1].workspace is None
    rels = list(server.state.of(Release))
    assert [r.id for r in rels] == [f"release-{r1}"]
    assert f"release-{r1}.{held_seq}" not in server.state.subjects
    assert rels[0].open and rels[0].workspace == "w-1" and rels[0].stream == str(stream_path)
    assert destroys == ["w-1"]
    assert server.state[ft1].wait == until(f"release-{r1}") and live_runs_for(server.state, ft1) == []
    await close_daemon(server)

    # Restart + replay (incremental and rebuild=True) preserve the single durable Release and follow-up wait.
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert [r.id for r in st.of(Release)] == [f"release-{r1}"]
        assert st[f"release-{r1}"].workspace == "w-1" and st[r1].stream == str(stream_path) and not st[r1].open
        assert st[ft1].wait == until(f"release-{r1}") and live_runs_for(st, ft1) == []
        assert dangling(st) == [] and stalled(st) == []

    base = {
        k: noop_exec
        for k in (
            "run.start",
            "run.stop",
            "run.follow",
            "run.check",
            "judge",
            "publish",
            "react",
            "status",
            "title",
            "canvas",
            "rewrite",
        )
    }
    restarted = Daemon(Log(db), base | execs, now=lambda: clock[0])
    restarted.started()
    restarted.resume()
    await settle_daemon(restarted)
    assert [r.id for r in restarted.state.of(Release)] == [f"release-{r1}"]

    # Retry succeeds -> host.released drops the single Release and dispatches ft1 (into budget gate).
    fail_destroy[0] = False
    present.clear()
    clock[0] = restarted.state[f"release-{r1}"].wait.deadline
    restarted.drain()
    await settle_daemon(restarted)
    assert list(restarted.state.of(Release)) == []
    assert destroys == ["w-1", "w-1"]
    ft1_run = live_runs_for(restarted.state, ft1)[0]
    assert ft1_run.held is not None and ft1_run.wait == until(BUDGET)

    # Reassignment hazard: w-1 is reassigned to a new in-flight run (not yet run.started so workspace_held is False).
    # Duplicate run.held, late run.ended, and late run.started for r1 must ALL be no-ops (no double destroy).
    restarted.submit("budget.configured", BUDGET, DEFAULT | {"job_caps": 4})
    t_new = f"task-{restarted.submit('task', 'ask-2', {'brief': 'reassigned w-1', 'role': 'builder'}).seq}"
    r_new = live_runs_for(restarted.state, t_new)[0].id
    assert restarted.state[r_new].workspace is None

    restarted.submit(
        "run.held",
        r1,
        {"run": r1, "role": role, "about": t1, "lane": "lane-a", "stream": str(stream_path), "workspace": "w-1"},
    )
    restarted.submit(
        "run.ended",
        r1,
        {"outcome": "unstarted", "result": "late", "stream": str(stream_path), "workspace": "w-1"},
    )
    restarted.submit(
        "run.started",
        r1,
        {"host": "m-1", "workspace": "w-1", "stream": str(stream_path), "pid": 99},
    )
    await settle_daemon(restarted)
    assert list(restarted.state.of(Release)) == []
    assert destroys == ["w-1", "w-1"]

    # Closed-run race (RUN_LEASE timeout -> lost, stream=None) followed by run.held with claim releases once,
    # preserves lost outcome, and blocks subsequent duplicate events.
    t_to = f"task-{restarted.submit('task', 'ask-2', {'brief': 'timeout hold', 'role': role, **task_extra}).seq}"
    r_to = live_runs_for(restarted.state, t_to)[0].id
    clock[0] = restarted.state[r_to].wait.deadline
    restarted.drain()
    assert (
        not restarted.state[r_to].open
        and restarted.state[r_to].outcome == "lost"
        and restarted.state[r_to].stream is None
    )
    to_stream = tmp_path / "runs" / f"{r_to}.jsonl"
    to_head = {"type": "ccu.start", "host": "m-2", "workspace": "w-to", "step": f"ccu-{r_to}-0"}
    if role == "job":
        to_head["driver"] = run.BOX
    to_stream.write_text(json.dumps(to_head) + "\n")
    restarted.submit(
        "run.held",
        r_to,
        {"run": r_to, "role": role, "about": t_to, "lane": "lane-a", "stream": str(to_stream), "workspace": "w-to"},
    )
    await settle_daemon(restarted)
    assert restarted.state[r_to].outcome == "lost" and restarted.state[r_to].stream == str(to_stream)
    assert list(restarted.state.of(Release)) == [] and destroys == ["w-1", "w-1", "w-to"]
    restarted.submit(
        "run.held",
        r_to,
        {"run": r_to, "role": role, "about": t_to, "lane": "lane-a", "stream": str(to_stream), "workspace": "w-to"},
    )
    restarted.submit(
        "run.ended",
        r_to,
        {"outcome": "unstarted", "stream": str(to_stream), "workspace": "w-to"},
    )
    await settle_daemon(restarted)
    assert destroys == ["w-1", "w-1", "w-to"]

    # Duplicate run.held on an already-held open run releases only once.
    t_dup = f"task-{restarted.submit('task', 'ask-2', {'brief': 'dup hold', 'role': role, **task_extra}).seq}"
    r_dup = live_runs_for(restarted.state, t_dup)[0].id
    assert restarted.state[r_dup].held is None
    restarted.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
    dup_stream = tmp_path / "runs" / f"{r_dup}.jsonl"
    dup_head = {"type": "ccu.start", "host": "m-3", "workspace": "w-dup", "step": f"ccu-{r_dup}-0"}
    if role == "job":
        dup_head["driver"] = run.BOX
    dup_stream.write_text(json.dumps(dup_head) + "\n")
    restarted.submit(
        "run.held",
        r_dup,
        {"run": r_dup, "role": role, "about": t_dup, "lane": "lane-a", "stream": str(dup_stream), "workspace": "w-dup"},
    )
    await settle_daemon(restarted)
    assert restarted.state[r_dup].held is not None and destroys == ["w-1", "w-1", "w-to", "w-dup"]
    restarted.submit(
        "run.held",
        r_dup,
        {"run": r_dup, "role": role, "about": t_dup, "lane": "lane-a", "stream": str(dup_stream), "workspace": "w-dup"},
    )
    await settle_daemon(restarted)
    assert destroys == ["w-1", "w-1", "w-to", "w-dup"]
    await close_daemon(restarted)


@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_stopped_early_exit_hands_back_prestart_claim_without_launching_and_preserves_cursor_and_reused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, role: str, task_extra: dict[str, Any]
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    remote_calls: list[tuple[str, ...]] = []

    async def fake_output(*argv: str) -> bytes:
        remote_calls.append(argv)
        if argv[:2] == ("cc-remote", "destroy"):
            return b""
        raise AssertionError(f"must not launch or run non-destroy remote command: {argv!r}")

    monkeypatch.setattr(run, "output", fake_output)
    db = tmp_path / "log.db"
    now = [time.time()]

    # Build log state with a pending run.start whose pre-detach header sits on disk, then stop task with --followup
    # AND hit the spend ceiling before restart (stopped early exit takes precedence over budget hold).
    events = Log(db)
    st, _ = events.append(
        State(),
        now[0],
        "budget.configured",
        BUDGET,
        DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}},
    )
    st, _ = events.append(st, now[0], "owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
    st, _ = events.append(
        st, now[0], "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}
    )
    st, out = events.append(st, now[0], "task", "ask-2", {"brief": "prestart stop", "role": role, **task_extra})
    tid = f"task-{st.seq}"
    start_id, start_eff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid = start_eff.data["run"]
    st, _ = events.append(st, now[0], "run.ended", "run-3", {"outcome": "ok", "dollars": 2.0})
    st, _ = events.append(
        st,
        now[0],
        "task.stopped",
        tid,
        {"why": "Cancelled before detach.", "followup": "Audit cleanup.", "role": "operator"},
    )
    ft_id = f"task-{st.seq}"
    for eid, _ in events.pending():
        if eid != start_id:
            events.drop(eid)
    events.db.close()

    stream_path = tmp_path / "runs" / f"{start_id}.jsonl"
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    head = {"type": "ccu.start", "host": "m-1", "workspace": "w-pre", "step": "ccu-" + start_id.replace(".", "-")}
    if role == "job":
        head["driver"] = run.BOX
    stream_path.write_text(json.dumps(head) + "\n")
    assert not stream_path.with_suffix(".pid").exists()

    base = {
        k: noop_exec
        for k in (
            "run.stop",
            "run.follow",
            "run.check",
            "judge",
            "publish",
            "react",
            "status",
            "title",
            "canvas",
            "rewrite",
        )
    }

    async def start_only_target(id: str, effect: Effect, state: State) -> Any:
        if effect.data["run"] != rid:
            return None
        return await EXECUTORS["run.start"](id, effect, state)

    restarted = Daemon(
        Log(db), base | {"run.start": start_only_target, "host.release": run.release}, now=lambda: now[0]
    )
    restarted.started()
    restarted.resume()
    await settle_daemon(restarted)

    assert not restarted.state[rid].open and restarted.state[rid].outcome == "stopped"
    assert restarted.state[rid].result == "stopped: Cancelled before detach."
    assert restarted.state[rid].stream == str(stream_path) and restarted.state[rid].workspace is None
    assert list(restarted.state.of(Release)) == []
    assert remote_calls == [("cc-remote", "destroy", "w-pre")]
    assert len(live_runs_for(restarted.state, ft_id)) == 1
    assert restarted.state[live_runs_for(restarted.state, ft_id)[0].id].held is not None
    await close_daemon(restarted)

    for replay_st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert not replay_st[rid].open and replay_st[rid].stream == str(stream_path)
        assert list(replay_st.of(Release)) == [] and dangling(replay_st) == [] and stalled(replay_st) == []

    # Reused workspace (kept=True) pre-start header on stopped early exit does NOT hand off w-kept as fresh claim;
    # closing the retry releases the retained prior run's w-kept once via reduce.ended.
    if role == "builder":
        remote_calls.clear()
        db2 = tmp_path / "reused.db"
        s2 = make_daemon(db2, {"host.release": run.release})
        t_keep = f"task-{s2.submit('task', 'ask-2', {'brief': 'keep ws', 'role': 'builder'}).seq}"
        r_prior = live_runs_for(s2.state, t_keep)[0].id
        prior_stream = tmp_path / "runs" / "prior.jsonl"
        prior_stream.write_text(
            json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-kept", "step": "ccu-prior-0"}) + "\n"
        )
        s2.submit("run.started", r_prior, {"host": "m-1", "workspace": "w-kept", "stream": str(prior_stream), "pid": 7})
        s2.submit("run.ended", r_prior, {"outcome": "lost"})
        r_retry = live_runs_for(s2.state, t_keep)[0].id
        retry_id, retry_eff = next(
            (i, e) for i, e in s2.log.pending() if e.kind == "run.start" and e.data["run"] == r_retry
        )
        retry_stream = tmp_path / "runs" / f"{retry_id}.jsonl"
        retry_stream.write_text(
            json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-kept", "kept": True, "step": "ccu-prior-0"})
            + "\n"
        )
        s2.submit("task.stopped", t_keep, {"why": "Cancel kept retry."})
        out_kept = await EXECUTORS["run.start"](retry_id, retry_eff, s2.state)
        assert out_kept == ("run.ended", r_retry, {"outcome": "stopped", "result": "stopped: Cancel kept retry."})
        assert "stream" not in out_kept[2] and "workspace" not in out_kept[2]
        s2.submit(*out_kept)
        await settle_daemon(s2)
        assert remote_calls == [("cc-remote", "destroy", "w-kept")]
        assert list(s2.state.of(Release)) == []

        # Cursor header with agent_id already written on disk must NOT take early exit even when task is stopped,
        # so run.started -> run.stop can cancel and archive the already-created remote agent.
        t_cur = f"task-{s2.submit('task', 'ask-2', {'brief': 'cursor', 'role': 'implement', 'repo': 'o/r'}).seq}"
        r_cur = live_runs_for(s2.state, t_cur)[0].id
        cur_id, cur_eff = next((i, e) for i, e in s2.log.pending() if e.kind == "run.start" and e.data["run"] == r_cur)
        cur_stream = tmp_path / "runs" / f"{cur_id}.jsonl"
        cur_stream.write_text(
            json.dumps(
                {
                    "type": "ccu.start",
                    "driver": hosts.CURSOR,
                    "host": f"{hosts.CURSOR}:bc-1",
                    "agent_id": "bc-1",
                    "run_id": "cr-1",
                    "model": "m",
                }
            )
            + "\n"
        )
        s2.submit("task.stopped", t_cur, {"why": "Stop cursor after create."})
        out_cur = await EXECUTORS["run.start"](cur_id, cur_eff, s2.state)
        assert out_cur is not None and out_cur[0] == "run.started" and out_cur[1] == r_cur
        await close_daemon(s2)


async def test_stop_held_retry_releases_retained_workspace_once_and_repeat_followup_does_not_re_release(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    destroys: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        return b""

    monkeypatch.setattr(run, "output", fake_output)
    db = tmp_path / "log.db"
    server = make_daemon(db, {"host.release": run.release})

    for idx, with_followup_first in enumerate((False, True), start=1):
        ws = f"w-held-{idx}"
        server.submit("budget.configured", BUDGET, DEFAULT)
        tid = f"task-{server.submit('task', 'ask-2', {'brief': f'retained held {idx}', 'role': 'builder'}).seq}"
        r1 = live_runs_for(server.state, tid)[0].id
        s1 = tmp_path / f"r{idx}.jsonl"
        s1.write_text(json.dumps({"type": "ccu.start", "host": f"m-{idx}", "workspace": ws, "step": f"s-{idx}"}) + "\n")
        server.submit("run.started", r1, {"host": f"m-{idx}", "workspace": ws, "stream": str(s1), "pid": 7})

        # Reach spend ceiling so the lost retry r2 is held on BUDGET.
        server.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
        server.submit("lane.asked", "lane-a", {"text": f"spend {idx}"})
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok", "dollars": 2.0})
        server.submit("run.ended", r1, {"outcome": "lost"})
        await settle_daemon(server)

        r2 = live_runs_for(server.state, tid)[0]
        assert r2.held is not None and destroys.count(ws) == 0

        if with_followup_first:
            ans = server.answer(
                {
                    "kind": "task.stopped",
                    "subject": tid,
                    "data": {"why": "Stop held retry.", "followup": f"Verify {ws} gone.", "role": "operator"},
                },
                local=True,
            )
            await settle_daemon(server)
            assert "task" in ans and not server.state[r2.id].open and server.state[r2.id].outcome == "stopped"
            assert destroys.count(ws) == 1 and list(server.state.of(Release)) == []
            ft_run = live_runs_for(server.state, ans["task"])[0]
            assert ft_run.held is not None
        else:
            server.answer({"kind": "task.stopped", "subject": tid, "data": {"why": "Cancel held retry."}}, local=True)
            await settle_daemon(server)
            assert not server.state[r2.id].open and server.state[r2.id].outcome == "stopped"
            assert destroys.count(ws) == 1 and list(server.state.of(Release)) == []

            # Second stop adding --followup on already-closed task MUST NOT release retained workspace again.
            ans2 = server.answer(
                {
                    "kind": "task.stopped",
                    "subject": tid,
                    "data": {"why": "Audit.", "followup": f"Verify {ws} gone.", "role": "operator"},
                },
                local=True,
            )
            await settle_daemon(server)
            assert "task" in ans2 and destroys.count(ws) == 1 and list(server.state.of(Release)) == []

    await close_daemon(server)
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert list(st.of(Release)) == [] and dangling(st) == [] and stalled(st) == []


async def test_review_121299_box_gone_after_stop_preserves_loss_uncertainty_reason_and_single_followup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    destroys: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        if argv[:2] == ("cc-remote", "status"):
            return json.dumps({"workspaces": []}).encode()
        if argv[:2] == ("cc-remote", "destroy"):
            destroys.append(argv[2])
            raise RuntimeError(f"workspace {argv[2]} not found")
        raise AssertionError(f"unexpected remote call: {argv!r}")

    monkeypatch.setattr(run, "output", fake_output)
    check_entered, check_gate, stop_gate = asyncio.Event(), asyncio.Event(), asyncio.Event()
    captured_inputs: list[dict[str, Any]] = []
    clock = [3000.0]

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        rid, role = effect.data["run"], effect.data["role"]
        if role == "operator":
            captured_inputs.append(json.loads(run.prompt(state, effect.data)))
            return "run.ended", rid, {"outcome": "ok", "result": "audited box gone"}
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok", "result": "owner"}
        return None

    async def gated_check(id: str, effect: Effect, state: State) -> Any:
        check_entered.set()
        await check_gate.wait()
        return await EXECUTORS["run.check"](id, effect, state)

    async def gated_stop(id: str, effect: Effect, state: State) -> Any:
        await stop_gate.wait()
        return await EXECUTORS["run.stop"](id, effect, state)

    db = tmp_path / "box-gone.db"
    execs = {
        "run.start": start_exec,
        "run.check": gated_check,
        "run.stop": gated_stop,
        "host.release": run.release,
    }
    server = make_daemon(db, execs)
    server.now = lambda: clock[0]

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'box work', 'role': 'builder'}).seq}"
    r1 = live_runs_for(server.state, t1)[0].id
    stream = tmp_path / "runs" / f"{r1}.jsonl"
    stream.parent.mkdir(parents=True, exist_ok=True)
    stream.write_text(json.dumps({"type": "ccu.start", "host": "m-gone", "workspace": "w-gone", "step": "s-1"}) + "\n")
    server.submit("run.started", r1, {"host": "m-gone", "workspace": "w-gone", "stream": str(stream), "pid": None})

    # Trigger a real run.check via heartbeat deadline, pause it in flight, then Stop with --followup.
    clock[0] = server.state[r1].wait.deadline
    server.drain()
    await asyncio.wait_for(check_entered.wait(), 5.0)
    ft1 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t1,
            "data": {"why": "Cancel box spike.", "followup": "Audit w-gone teardown.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[r1].open and server.state[ft1].wait == until(r1)
    assert captured_inputs == []

    # Real run.check completes first with BoxHost.missing -> lost: box m-gone (w-gone) is gone.
    check_gate.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    stop_gate.set()
    await settle_daemon(server)

    expected_why = "lost: box m-gone (w-gone) is gone"
    assert not server.state[t1].open and server.state[t1].outcome == "stopped"
    assert [r.id for r in server.state.of(Run) if r.about == t1 and r.role != "judge"] == [r1]
    assert not server.state[r1].open and server.state[r1].outcome == "lost" and server.state[r1].result == expected_why
    assert not server.state[ft1].open and server.state[ft1].outcome == "ok"
    assert len(captured_inputs) == 1
    stgt = captured_inputs[0]["projection"]["stop_target"]
    assert stgt["task"] == t1 and stgt["why"] == "Cancel box spike."
    assert stgt["outcome"] == "lost" and stgt["uncertain"] is True
    assert stgt["host"] == "m-gone" and stgt["workspace"] == "w-gone"
    assert stgt["runs"] == [
        {"id": r1, "outcome": "lost", "host": "m-gone", "workspace": "w-gone", "result": expected_why}
    ]
    assert destroys == ["w-gone"] and list(server.state.of(Release)) == []

    # Crash/restart after BoxHost.missing wrote ccu.exit(lost: ...) before run.ended: real run.stop preserves loss too.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'box crash', 'role': 'builder'}).seq}"
    r2 = live_runs_for(server.state, t2)[0].id
    stream2 = tmp_path / "runs" / f"{r2}.jsonl"
    stream2.write_text(
        json.dumps({"type": "ccu.start", "host": "m-c2", "workspace": "w-c2", "step": "s-2"})
        + "\n"
        + json.dumps({"type": "ccu.exit", "code": None, "why": "lost: box m-c2 (w-c2) is gone"})
        + "\n"
    )
    server.submit("run.started", r2, {"host": "m-c2", "workspace": "w-c2", "stream": str(stream2), "pid": None})
    ft2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t2,
            "data": {"why": "Cancel after crash.", "followup": "Audit w-c2.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[r2].outcome == "lost" and server.state[r2].result == "lost: box m-c2 (w-c2) is gone"
    assert len(captured_inputs) == 2 and captured_inputs[1]["projection"]["stop_target"]["uncertain"] is True
    assert captured_inputs[1]["projection"]["stop_target"]["runs"][0]["result"] == "lost: box m-c2 (w-c2) is gone"
    await close_daemon(server)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st[r1].outcome == "lost" and st[r1].result == expected_why
        assert run.projection(st, ft1)["stop_target"]["uncertain"] is True
        assert run.projection(st, ft1)["stop_target"]["runs"][0]["result"] == expected_why
        assert st[r2].outcome == "lost" and st[r2].result == "lost: box m-c2 (w-c2) is gone"
        assert run.projection(st, ft2)["stop_target"]["uncertain"] is True
        assert list(st.of(Release)) == [] and dangling(st) == [] and stalled(st) == []


async def test_review_121299_cursor_404_status_unknown_and_confirmed_stop_executor_to_followup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from collections.abc import AsyncIterator

    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")

    def sse(event: str, data: dict[str, Any], eid: str) -> bytes:
        return f"id: {eid}\nevent: {event}\ndata: {json.dumps(data)}\n\n".encode()

    cases = [
        ("bc-404", "cr-404"),
        ("bc-exp", "cr-exp"),
        ("bc-unk", "cr-unk"),
        ("bc-ok", "cr-ok"),
    ]
    idx = [0]
    opened = {aid: asyncio.Event() for aid, _ in cases}
    release_stream = {aid: asyncio.Event() for aid, _ in cases}

    class ScriptedStream(httpx.AsyncByteStream):
        def __init__(self, aid: str) -> None:
            self.aid = aid

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield sse("assistant", {"text": f"working {self.aid}"}, eid="e1")
            opened[self.aid].set()
            await release_stream[self.aid].wait()
            if self.aid == "bc-ok":
                yield sse("status", {"agentId": "bc-ok", "runId": "cr-ok", "status": "CANCELLED"}, eid="e2")

        async def aclose(self) -> None:
            pass

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if req.method == "GET" and path == "/v1/environments":
            return httpx.Response(
                200, json={"items": [{"id": "env-1", "name": "env-1", "repos": [{"url": "https://github.com/o/r"}]}]}
            )
        if req.method == "POST" and path == "/v1/agents":
            aid, rid = cases[idx[0]]
            idx[0] += 1
            return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": rid}})
        if req.method == "GET" and path.endswith("/stream"):
            aid = path.split("/")[3]
            return httpx.Response(200, stream=ScriptedStream(aid))
        if req.method == "POST" and path == "/v1/agents/bc-404/runs/cr-404/cancel":
            release_stream["bc-404"].set()
            return httpx.Response(404, json={"error": {"code": "not_found"}})
        if req.method == "GET" and path == "/v1/agents/bc-404/runs/cr-404":
            return httpx.Response(404, json={"error": {"code": "not_found"}})
        if req.method == "POST" and path == "/v1/agents/bc-exp/runs/cr-exp/cancel":
            release_stream["bc-exp"].set()
            return httpx.Response(500, json={"error": {"code": "internal"}})
        if req.method == "GET" and path == "/v1/agents/bc-exp/runs/cr-exp":
            return httpx.Response(200, json={"id": "cr-exp", "status": "EXPIRED"})
        if req.method == "POST" and path == "/v1/agents/bc-unk/runs/cr-unk/cancel":
            release_stream["bc-unk"].set()
            return httpx.Response(500, json={"error": {"code": "internal"}})
        if req.method == "GET" and path == "/v1/agents/bc-unk/runs/cr-unk":
            return httpx.Response(200, json={"id": "cr-unk", "status": "UNKNOWN"})
        if req.method == "POST" and path == "/v1/agents/bc-ok/runs/cr-ok/cancel":
            release_stream["bc-ok"].set()
            return httpx.Response(200, json={"status": "CANCELLED"})
        if req.method == "GET" and path == "/v1/agents/bc-ok/runs/cr-ok":
            return httpx.Response(200, json={"id": "cr-ok", "status": "CANCELLED"})
        if req.method == "GET" and path.endswith("/usage"):
            return httpx.Response(200, json={"totalUsage": {"inputTokens": 10, "outputTokens": 5}})
        if req.method == "POST" and path.endswith("/archive"):
            return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    client = hosts.CursorCloud("test-key", transport=httpx.MockTransport(handler))
    monkeypatch.setattr(run, "cursor_client", lambda: client)
    captured_inputs: dict[str, dict[str, Any]] = {}
    clock = [4000.0]

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        role, rid = effect.data["role"], effect.data["run"]
        if role == "implement":
            return await EXECUTORS["run.start"](id, effect, state)
        if role == "operator":
            captured_inputs[effect.data["about"]] = json.loads(run.prompt(state, effect.data))
            return "run.ended", rid, {"outcome": "ok", "result": "audited"}
        return "run.ended", rid, {"outcome": "ok", "result": "owner"}

    execs = {
        "run.start": start_exec,
        "run.follow": EXECUTORS["run.follow"],
        "run.check": EXECUTORS["run.check"],
        "run.stop": EXECUTORS["run.stop"],
        "host.release": EXECUTORS["host.release"],
    }
    db = tmp_path / "cursor-loss.db"
    server = make_daemon(db, execs)
    server.now = lambda: clock[0]

    # 1. Cursor agent 404 after Stop -> uncertain=True, actual 404 reason preserved, follow-up once.
    t404 = f"task-{server.submit('task', 'ask-2', {'brief': 'c404', 'role': 'implement', 'repo': 'o/r'}).seq}"
    r404 = live_runs_for(server.state, t404)[0].id
    await asyncio.wait_for(opened["bc-404"].wait(), 5.0)
    ft404 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t404,
            "data": {"why": "Stop 404.", "followup": "Audit 404.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[r404].outcome == "lost"
    assert server.state[r404].result == "lost: cursor agent bc-404 is gone (404)"
    assert [r.id for r in server.state.of(Run) if r.about == t404 and r.role != "judge"] == [r404]
    st404 = captured_inputs[ft404]["projection"]["stop_target"]
    assert st404["outcome"] == "lost" and st404["uncertain"] is True
    assert st404["runs"][0]["result"] == "lost: cursor agent bc-404 is gone (404)"

    # 2. Cursor terminal non-confirmed status (EXPIRED) after Stop -> uncertain=True, actual status reason preserved.
    texp = f"task-{server.submit('task', 'ask-2', {'brief': 'cexp', 'role': 'implement', 'repo': 'o/r'}).seq}"
    rexp = live_runs_for(server.state, texp)[0].id
    await asyncio.wait_for(opened["bc-exp"].wait(), 5.0)
    ftexp = server.answer(
        {
            "kind": "task.stopped",
            "subject": texp,
            "data": {"why": "Stop exp.", "followup": "Audit exp.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[rexp].outcome == "lost"
    assert server.state[rexp].result == "lost: cursor run cr-exp ended with status EXPIRED"
    assert [r.id for r in server.state.of(Run) if r.about == texp and r.role != "judge"] == [rexp]
    stexp = captured_inputs[ftexp]["projection"]["stop_target"]
    assert stexp["outcome"] == "lost" and stexp["uncertain"] is True
    assert stexp["runs"][0]["result"] == "lost: cursor run cr-exp ended with status EXPIRED"

    # 3. Cursor status UNKNOWN (non-terminal) + cancel 500 across restart -> stays waiting until HEARTBEAT_LIMIT loss.
    tunk = f"task-{server.submit('task', 'ask-2', {'brief': 'cunk', 'role': 'implement', 'repo': 'o/r'}).seq}"
    runk = live_runs_for(server.state, tunk)[0].id
    await asyncio.wait_for(opened["bc-unk"].wait(), 5.0)
    ftunk = server.answer(
        {
            "kind": "task.stopped",
            "subject": tunk,
            "data": {"why": "Stop unk.", "followup": "Audit unk.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[runk].open and server.state[ftunk].wait == until(runk)
    assert ftunk not in captured_inputs
    await close_daemon(server)

    # Restart while status is still UNKNOWN: follow-up remains blocked until CHECK_LEASE exhausts HEARTBEAT_LIMIT.
    base = {k: noop_exec for k in ("judge", "publish", "react", "status", "title", "canvas", "rewrite")}
    restarted = Daemon(Log(db), base | execs, now=lambda: clock[0])
    restarted.started()
    restarted.resume()
    await settle_daemon(restarted)
    assert restarted.state[runk].open and restarted.state[ftunk].wait == until(runk)
    assert ftunk not in captured_inputs
    while restarted.state[runk].open:
        clock[0] = restarted.state[runk].wait.deadline
        restarted.drain()
        await settle_daemon(restarted)
    assert restarted.state[runk].outcome == "lost" and restarted.state[runk].result == "lost: stop did not finish"
    assert [r.id for r in restarted.state.of(Run) if r.about == tunk and r.role != "judge"] == [runk]
    stunk = captured_inputs[ftunk]["projection"]["stop_target"]
    assert stunk["outcome"] == "lost" and stunk["uncertain"] is True
    assert stunk["runs"][0]["result"] == "lost: stop did not finish"

    # 4. Confirmed Cursor stop (cancel 200 + SSE CANCELLED) -> uncertain=False, outcome="stopped", stop why preserved.
    tok = f"task-{restarted.submit('task', 'ask-2', {'brief': 'cok', 'role': 'implement', 'repo': 'o/r'}).seq}"
    rok = live_runs_for(restarted.state, tok)[0].id
    await asyncio.wait_for(opened["bc-ok"].wait(), 5.0)
    ftok = restarted.answer(
        {
            "kind": "task.stopped",
            "subject": tok,
            "data": {"why": "Confirmed cancel.", "followup": "Audit ok.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(restarted)
    assert restarted.state[rok].outcome == "stopped" and restarted.state[rok].result == "stopped: Confirmed cancel."
    assert [r.id for r in restarted.state.of(Run) if r.about == tok and r.role != "judge"] == [rok]
    stok = captured_inputs[ftok]["projection"]["stop_target"]
    assert stok["outcome"] == "stopped" and stok["uncertain"] is False
    assert stok["runs"][0]["result"] == "stopped: Confirmed cancel."
    await close_daemon(restarted)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert run.projection(st, ft404)["stop_target"]["uncertain"] is True
        assert (
            run.projection(st, ft404)["stop_target"]["runs"][0]["result"] == "lost: cursor agent bc-404 is gone (404)"
        )
        assert run.projection(st, ftexp)["stop_target"]["uncertain"] is True
        assert (
            run.projection(st, ftexp)["stop_target"]["runs"][0]["result"]
            == "lost: cursor run cr-exp ended with status EXPIRED"
        )
        assert run.projection(st, ftunk)["stop_target"]["uncertain"] is True
        assert run.projection(st, ftunk)["stop_target"]["runs"][0]["result"] == "lost: stop did not finish"
        assert run.projection(st, ftok)["stop_target"]["uncertain"] is False
        assert run.projection(st, ftok)["stop_target"]["runs"][0]["result"] == "stopped: Confirmed cancel."
        assert list(st.of(Release)) == [] and dangling(st) == [] and stalled(st) == []


@pytest.mark.parametrize("order", ["stop-first", "health-first"])
@pytest.mark.parametrize(
    ("scenario", "want_outcome", "want_unc", "want_prefix"),
    [
        ("local-gone", "lost", True, "lost: local process "),
        ("box-gone", "lost", True, "lost: box m-1 (w-1) is gone"),
        ("box-up-running", "lost", True, "lost: remote step s-1 on m-1 (w-1) still running"),
        ("box-up-unknown", "lost", True, "lost: remote step s-1 on m-1 (w-1) state unknown (no lock)"),
        ("box-up-ended", "stopped", False, "stopped: Cancel target."),
    ],
)
async def test_review_126901_stop_first_vs_health_first_local_gone_box_gone_and_box_up(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    order: str,
    scenario: str,
    want_outcome: str,
    want_unc: bool,
    want_prefix: str,
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    destroys: list[str] = []
    is_box = scenario.startswith("box-")
    present = scenario != "box-gone"

    async def fake_output(*argv: str) -> bytes:
        if argv[:2] == ("cc-remote", "status"):
            return json.dumps({"workspaces": [{"name": "w-1"}] if present else []}).encode()
        if argv[:2] == ("cc-remote", "destroy"):
            destroys.append(argv[2])
            return b""
        if argv[:2] == ("cc-remote", "step"):
            if scenario == "box-up-running":
                return b"ccu.step:running\n"
            if scenario == "box-up-ended":
                return b"ccu.step:ended:0\n"
            return b"ccu.step:unknown:no lock\n"
        raise AssertionError(f"unexpected remote call: {argv!r}")

    monkeypatch.setattr(run, "output", fake_output)
    if is_box:
        # Health-first on a live box detaches a reattach client; stub detach to a short sleeper so no real binary runs.
        orig_detach = run.detach

        def fake_attach_detach(
            argv: list[str], stream: Path, stdin: bytes, gate: Path, env: Any = None, trees: Any = (), **kw: Any
        ) -> int:
            if argv[:3] == ["cc-remote", "step", "attach"]:
                return orig_detach([sys.executable, "-c", "import time; time.sleep(30)"], stream, b"", gate, **kw)
            return orig_detach(argv, stream, stdin, gate, env, trees, **kw)

        monkeypatch.setattr(run, "detach", fake_attach_detach)

    captured: list[dict[str, Any]] = []
    check_entered, check_gate, stop_gate = asyncio.Event(), asyncio.Event(), asyncio.Event()
    clock = [5000.0]

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        rid, role = effect.data["run"], effect.data["role"]
        if role == "operator" and effect.data["about"] != t1:
            captured.append(json.loads(run.prompt(state, effect.data)))
            return "run.ended", rid, {"outcome": "ok", "result": "audited"}
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok", "result": "owner"}
        return None

    async def gated_check(id: str, effect: Effect, state: State) -> Any:
        check_entered.set()
        await check_gate.wait()
        return await EXECUTORS["run.check"](id, effect, state)

    async def gated_stop(id: str, effect: Effect, state: State) -> Any:
        await stop_gate.wait()
        return await EXECUTORS["run.stop"](id, effect, state)

    db = tmp_path / f"{scenario}-{order}.db"
    execs = {
        "run.start": start_exec,
        "run.check": gated_check,
        "run.stop": gated_stop,
        "host.release": run.release,
    }
    server = make_daemon(db, execs)
    server.now = lambda: clock[0]

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'target', 'role': 'builder' if is_box else 'operator'}).seq}"
    r1 = live_runs_for(server.state, t1)[0].id
    stream = tmp_path / "runs" / f"{r1}.jsonl"
    stream.parent.mkdir(parents=True, exist_ok=True)
    head = (
        {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "s-1"}
        if is_box
        else {"type": "ccu.start", "host": "local"}
    )
    stream.write_text(json.dumps(head) + "\n")
    start_data = (
        {"host": "m-1", "workspace": "w-1", "stream": str(stream), "pid": None}
        if is_box
        else {"host": "local", "stream": str(stream), "pid": 999999}
    )
    server.submit("run.started", r1, start_data)

    if order == "health-first":
        clock[0] = server.state[r1].wait.deadline
        server.drain()
        await asyncio.wait_for(check_entered.wait(), 5.0)
    ft = server.answer(
        {
            "kind": "task.stopped",
            "subject": t1,
            "data": {"why": "Cancel target.", "followup": "Audit target.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[r1].open and server.state[ft].wait == until(r1) and captured == []

    if order == "health-first":
        check_gate.set()
        await asyncio.sleep(0.05)
        stop_gate.set()
    else:
        stop_gate.set()
        check_gate.set()
    await settle_daemon(server)

    assert not server.state[r1].open and server.state[r1].outcome == want_outcome
    assert (server.state[r1].result or "").startswith(want_prefix)
    assert len(captured) == 1
    stgt = captured[0]["projection"]["stop_target"]
    assert stgt["outcome"] == want_outcome and stgt["uncertain"] is want_unc
    assert (stgt["runs"][0]["result"] or "").startswith(want_prefix)
    if is_box:
        assert destroys == ["w-1"] and list(server.state.of(Release)) == []
        # Any reattached local client was killed as part of stop.
        for g in stream.parent.glob(f"{stream.stem}*.pid"):
            p = run.read_pid(g)
            if p is not None:
                for _ in range(50):
                    if not await run.ours(p, stream):
                        break
                    await asyncio.sleep(0.01)
                assert not await run.ours(p, stream)
    await close_daemon(server)
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st[r1].outcome == want_outcome and run.projection(st, ft)["stop_target"]["uncertain"] is want_unc
        assert list(st.of(Release)) == [] and dangling(st) == [] and stalled(st) == []


async def test_review_126901_local_signal_alone_never_confirms_without_exit_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db = tmp_path / "sigign.db"
    clock = [6000.0]
    captured: list[dict[str, Any]] = []

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        rid, role = effect.data["run"], effect.data["role"]
        if role == "operator" and effect.data["about"] != t1:
            captured.append(json.loads(run.prompt(state, effect.data)))
            return "run.ended", rid, {"outcome": "ok", "result": "audited"}
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok", "result": "owner"}
        return None

    server = make_daemon(db, {"run.start": start_exec, "run.stop": EXECUTORS["run.stop"]})
    server.now = lambda: clock[0]

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'ignore sigterm', 'role': 'operator'}).seq}"
    r1 = live_runs_for(server.state, t1)[0].id
    stream = tmp_path / "runs" / f"{r1}.jsonl"
    stream.parent.mkdir(parents=True, exist_ok=True)
    stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
    gate = stream.with_suffix(".pid")
    pid = run.detach(
        [sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)"],
        stream,
        b"",
        gate,
        term_exit=True,
    )
    try:
        for _ in range(100):
            if gate.exists() and gate.read_text().strip() and await run.ours(pid, stream):
                break
            await asyncio.sleep(0.01)
        assert await run.ours(pid, stream)
        server.submit("run.started", r1, {"host": "local", "stream": str(stream), "pid": pid})

        ft = server.answer(
            {
                "kind": "task.stopped",
                "subject": t1,
                "data": {"why": "Stop stub.", "followup": "Check stuck process.", "role": "operator"},
            },
            local=True,
        )["task"]
        await settle_daemon(server)
        # Signal alone must NOT confirm stop: run stays open and follow-up stays blocked until HEARTBEAT_LIMIT.
        assert server.state[r1].open and server.state[ft].wait == until(r1) and captured == []

        while server.state[r1].open:
            clock[0] = server.state[r1].wait.deadline
            server.drain()
            await settle_daemon(server)
        assert server.state[r1].outcome == "lost" and server.state[r1].result == "lost: stop did not finish"
        assert len(captured) == 1 and captured[0]["projection"]["stop_target"]["uncertain"] is True
    finally:
        try:
            os.killpg(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            os.waitpid(pid, 0)
        except ChildProcessError:
            pass
        await close_daemon(server)


async def test_review_126901_persisted_exit_why_vs_model_result_and_cursor_explicit_cancelled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from collections.abc import AsyncIterator

    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")

    partial_rec = {
        "type": "result",
        "subtype": "success",
        "is_error": False,
        "result": "Partial summary before exit",
        "session_id": "sess-1",
        "modelUsage": {
            "claude-sonnet-5-5": {
                "inputTokens": 100,
                "outputTokens": 25,
                "cacheReadInputTokens": 0,
                "cacheCreationInputTokens": 0,
                "costUSD": 0.015,
            }
        },
    }

    # 1. Partial model summary + confirmed Stop exit evidence (local code or Cursor CANCELLED) on crash replay
    #    stays confirmed stopped while preserving partial cost and session.
    task_stopped = Task(
        id="task-1", wait=None, ask="ask-1", lane="lane-a", brief="work", outcome="stopped", why="Cancel cleanly."
    )
    s_ok = tmp_path / "confirmed-replay.jsonl"
    s_ok.write_text(
        "\n".join(
            [
                json.dumps({"type": "ccu.start", "host": "local"}),
                json.dumps(partial_rec),
                json.dumps({"type": "ccu.exit", "code": 143}),
            ]
        )
        + "\n"
    )
    r_ok = Run(id="run-1", wait=until("task-1"), role="operator", about="task-1", lane="lane-a", stream=str(s_ok))
    k1, _, d1 = await run.stop("1.0", Effect("run.stop", {"run": "run-1"}), State().put(task_stopped, r_ok))
    assert (k1, d1["outcome"], d1["result"], d1["dollars"], d1["session"]) == (
        "run.ended",
        "stopped",
        "stopped: Cancel cleanly.",
        pytest.approx(0.015),
        "sess-1",
    )

    s_can = tmp_path / "confirmed-cursor-replay.jsonl"
    s_can.write_text(
        "\n".join(
            [
                json.dumps({"type": "ccu.start", "driver": hosts.CURSOR, "agent_id": "bc-c", "run_id": "cr-c"}),
                json.dumps(partial_rec),
                json.dumps({"type": "ccu.exit", "code": None, "status": "CANCELLED"}),
            ]
        )
        + "\n"
    )
    r_can = Run(id="run-1c", wait=until("task-1"), role="implement", about="task-1", lane="lane-a", stream=str(s_can))
    k1c, _, d1c = await run.stop("1.1", Effect("run.stop", {"run": "run-1c"}), State().put(task_stopped, r_can))
    assert (k1c, d1c["outcome"], d1c["result"], d1c["dollars"], d1c["session"]) == (
        "run.ended",
        "stopped",
        "stopped: Cancel cleanly.",
        pytest.approx(0.015),
        "sess-1",
    )

    # 2. Partial model summary + actual loss ccu.exit(why="lost: ...") preserves actual loss reason (never obscured).
    s_lost = tmp_path / "lost-replay.jsonl"
    s_lost.write_text(
        "\n".join(
            [
                json.dumps({"type": "ccu.start", "host": "m-p", "workspace": "w-p", "step": "s-p"}),
                json.dumps(partial_rec),
                json.dumps({"type": "ccu.exit", "code": None, "why": "lost: box m-p (w-p) is gone"}),
            ]
        )
        + "\n"
    )
    r_lost = Run(id="run-2", wait=until("task-1"), role="builder", about="task-1", lane="lane-a", stream=str(s_lost))
    k2, _, d2 = await run.stop("2.0", Effect("run.stop", {"run": "run-2"}), State().put(task_stopped, r_lost))
    assert (k2, d2["outcome"], d2["result"], d2["dollars"], d2["session"]) == (
        "run.ended",
        "lost",
        "lost: box m-p (w-p) is gone",
        pytest.approx(0.015),
        "sess-1",
    )

    # 3. Matching legacy stop text (code=None, why=st["result"]) and spoofed model result without code/CANCELLED
    #    are NOT proof of exit and must stay lost.
    s_legacy = tmp_path / "legacy-stop-text.jsonl"
    s_legacy.write_text(
        "\n".join(
            [
                json.dumps({"type": "ccu.start", "host": "local"}),
                json.dumps(partial_rec),
                json.dumps({"type": "ccu.exit", "code": None, "why": "stopped: Cancel cleanly."}),
            ]
        )
        + "\n"
    )
    r_leg = Run(id="run-3l", wait=until("task-1"), role="operator", about="task-1", lane="lane-a", stream=str(s_legacy))
    k3l, _, d3l = await run.stop("3.0l", Effect("run.stop", {"run": "run-3l"}), State().put(task_stopped, r_leg))
    assert (k3l, d3l["outcome"], d3l["result"]) == ("run.ended", "lost", "stopped: Cancel cleanly.")

    s_spoof = tmp_path / "empty-why-spoof.jsonl"
    spoof_rec = partial_rec | {"result": "stopped: Cancel cleanly."}
    s_spoof.write_text(
        "\n".join(
            [
                json.dumps({"type": "ccu.start", "host": "local"}),
                json.dumps(spoof_rec),
                json.dumps({"type": "ccu.exit", "code": None}),
            ]
        )
        + "\n"
    )
    r_spoof = Run(id="run-3", wait=until("task-1"), role="operator", about="task-1", lane="lane-a", stream=str(s_spoof))
    k3, _, d3 = await run.stop("3.0", Effect("run.stop", {"run": "run-3"}), State().put(task_stopped, r_spoof))
    assert (k3, d3["outcome"]) == ("run.ended", "lost")

    # 4. Cursor explicit CANCELLED terminal status with arbitrary text vs EXPIRED with "status CANCELLED" wording
    #    vs 409 cancel on EXPIRED vs 200 {"status": "UNKNOWN"} on cancel.
    def sse(event: str, data: dict[str, Any], eid: str) -> bytes:
        return f"id: {eid}\nevent: {event}\ndata: {json.dumps(data)}\n\n".encode()

    cases = [
        ("bc-arb", "cr-arb"),
        ("bc-spoof", "cr-spoof"),
        ("bc-409", "cr-409"),
        ("bc-cunk", "cr-cunk"),
    ]
    idx = [0]
    opened = {aid: asyncio.Event() for aid, _ in cases}
    release_stream = {aid: asyncio.Event() for aid, _ in cases}

    class ScriptedStream(httpx.AsyncByteStream):
        def __init__(self, aid: str) -> None:
            self.aid = aid

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield sse("assistant", {"text": f"working {self.aid}"}, eid="e1")
            opened[self.aid].set()
            await release_stream[self.aid].wait()
            if self.aid == "bc-arb":
                yield sse(
                    "status",
                    {"agentId": "bc-arb", "runId": "cr-arb", "status": "CANCELLED", "text": "partial edits pushed"},
                    eid="e2",
                )
            elif self.aid == "bc-spoof":
                yield sse(
                    "status",
                    {
                        "agentId": "bc-spoof",
                        "runId": "cr-spoof",
                        "status": "EXPIRED",
                        "text": "previous step ended with status CANCELLED",
                    },
                    eid="e2",
                )

        async def aclose(self) -> None:
            pass

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if req.method == "GET" and path == "/v1/environments":
            return httpx.Response(
                200, json={"items": [{"id": "env-1", "name": "env-1", "repos": [{"url": "https://github.com/o/r"}]}]}
            )
        if req.method == "POST" and path == "/v1/agents":
            aid, rid = cases[idx[0]]
            idx[0] += 1
            return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": rid}})
        if req.method == "GET" and path.endswith("/stream"):
            return httpx.Response(200, stream=ScriptedStream(path.split("/")[3]))
        if req.method == "POST" and path == "/v1/agents/bc-arb/runs/cr-arb/cancel":
            release_stream["bc-arb"].set()
            return httpx.Response(500, json={"error": {"code": "internal"}})
        if req.method == "POST" and path == "/v1/agents/bc-spoof/runs/cr-spoof/cancel":
            release_stream["bc-spoof"].set()
            return httpx.Response(500, json={"error": {"code": "internal"}})
        if req.method == "POST" and path == "/v1/agents/bc-409/runs/cr-409/cancel":
            release_stream["bc-409"].set()
            return httpx.Response(409, json={"error": {"code": "already_ended"}})
        if req.method == "GET" and path == "/v1/agents/bc-409/runs/cr-409":
            return httpx.Response(200, json={"id": "cr-409", "status": "EXPIRED", "result": "saw status CANCELLED"})
        if req.method == "POST" and path == "/v1/agents/bc-cunk/runs/cr-cunk/cancel":
            release_stream["bc-cunk"].set()
            return httpx.Response(200, json={"status": "UNKNOWN"})
        if req.method == "GET" and path == "/v1/agents/bc-cunk/runs/cr-cunk":
            return httpx.Response(200, json={"id": "cr-cunk", "status": "UNKNOWN"})
        if req.method == "GET" and path.endswith("/usage"):
            return httpx.Response(200, json={"totalUsage": {"inputTokens": 10, "outputTokens": 5}})
        if req.method == "POST" and path.endswith("/archive"):
            return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    client = hosts.CursorCloud("test-key", transport=httpx.MockTransport(handler))
    monkeypatch.setattr(run, "cursor_client", lambda: client)
    captured: dict[str, dict[str, Any]] = {}
    clock = [7000.0]

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        role, rid = effect.data["role"], effect.data["run"]
        if role == "implement":
            return await EXECUTORS["run.start"](id, effect, state)
        if role == "operator":
            captured[effect.data["about"]] = json.loads(run.prompt(state, effect.data))
            return "run.ended", rid, {"outcome": "ok", "result": "audited"}
        return "run.ended", rid, {"outcome": "ok", "result": "owner"}

    db = tmp_path / "cursor-explicit.db"
    execs = {
        "run.start": start_exec,
        "run.follow": EXECUTORS["run.follow"],
        "run.check": EXECUTORS["run.check"],
        "run.stop": EXECUTORS["run.stop"],
        "host.release": EXECUTORS["host.release"],
    }
    server = make_daemon(db, execs)
    server.now = lambda: clock[0]

    # 4a. Explicit CANCELLED with arbitrary text -> confirmed stopped (uncertain=False).
    t_arb = f"task-{server.submit('task', 'ask-2', {'brief': 'arb', 'role': 'implement', 'repo': 'o/r'}).seq}"
    r_arb = live_runs_for(server.state, t_arb)[0].id
    await asyncio.wait_for(opened["bc-arb"].wait(), 5.0)
    ft_arb = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_arb,
            "data": {"why": "Stop arb.", "followup": "Audit arb.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[r_arb].outcome == "stopped" and server.state[r_arb].result == "stopped: Stop arb."
    assert captured[ft_arb]["projection"]["stop_target"]["uncertain"] is False

    # 4b. Explicit EXPIRED with result text ending in "status CANCELLED" -> stays lost (uncertain=True).
    t_sp = f"task-{server.submit('task', 'ask-2', {'brief': 'sp', 'role': 'implement', 'repo': 'o/r'}).seq}"
    r_sp = live_runs_for(server.state, t_sp)[0].id
    await asyncio.wait_for(opened["bc-spoof"].wait(), 5.0)
    ft_sp = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_sp,
            "data": {"why": "Stop sp.", "followup": "Audit sp.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[r_sp].outcome == "lost"
    assert server.state[r_sp].result == "lost: cursor run cr-spoof ended with status EXPIRED"
    assert captured[ft_sp]["projection"]["stop_target"]["uncertain"] is True

    # 4c. Cancel 409 checks status -> EXPIRED with spoofed text stays lost (uncertain=True).
    t_409 = f"task-{server.submit('task', 'ask-2', {'brief': '409', 'role': 'implement', 'repo': 'o/r'}).seq}"
    r_409 = live_runs_for(server.state, t_409)[0].id
    await asyncio.wait_for(opened["bc-409"].wait(), 5.0)
    ft_409 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_409,
            "data": {"why": "Stop 409.", "followup": "Audit 409.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[r_409].outcome == "lost"
    assert server.state[r_409].result == "lost: cursor run cr-409 ended with status EXPIRED"
    assert captured[ft_409]["projection"]["stop_target"]["uncertain"] is True

    # 4d. Cancel returning 200 {"status": "UNKNOWN"} stays uncertain until HEARTBEAT_LIMIT.
    t_cu = f"task-{server.submit('task', 'ask-2', {'brief': 'cunk', 'role': 'implement', 'repo': 'o/r'}).seq}"
    r_cu = live_runs_for(server.state, t_cu)[0].id
    await asyncio.wait_for(opened["bc-cunk"].wait(), 5.0)
    ft_cu = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_cu,
            "data": {"why": "Stop cunk.", "followup": "Audit cunk.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[r_cu].open and ft_cu not in captured
    while server.state[r_cu].open:
        clock[0] = server.state[r_cu].wait.deadline
        server.drain()
        await settle_daemon(server)
    assert server.state[r_cu].outcome == "lost" and server.state[r_cu].result == "lost: stop did not finish"
    assert captured[ft_cu]["projection"]["stop_target"]["uncertain"] is True
    await close_daemon(server)
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert dangling(st) == [] and stalled(st) == []


async def test_review_126901_pending_release_success_failure_handoff_duplicates_lease_expiry_and_late_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    destroys: list[str] = []
    fail_ws: set[str] = {"w-fail"}
    release_entered, release_gate = asyncio.Event(), asyncio.Event()

    async def fake_output(*argv: str) -> bytes:
        if argv[:2] == ("cc-remote", "status"):
            return json.dumps({"workspaces": [{"name": w} for w in ("w-ok", "w-fail", "w-late")]}).encode()
        if argv[:2] == ("cc-remote", "destroy"):
            ws = argv[2]
            if ws == "w-ok":
                release_entered.set()
                await release_gate.wait()
            destroys.append(ws)
            if ws in fail_ws:
                raise RuntimeError(f"destroy denied for {ws}")
            return b""
        raise AssertionError(f"unexpected remote call: {argv!r}")

    monkeypatch.setattr(run, "output", fake_output)
    captured: dict[str, dict[str, Any]] = {}
    clock = [8000.0]

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        role, rid = effect.data["role"], effect.data["run"]
        if role == "operator":
            captured[effect.data["about"]] = json.loads(run.prompt(state, effect.data))
            return "run.ended", rid, {"outcome": "ok", "result": "audited"}
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok", "result": "owner"}
        return None

    db = tmp_path / "release-order.db"
    execs = {"run.start": start_exec, "host.release": run.release}
    server = make_daemon(db, execs)
    server.now = lambda: clock[0]

    # 1. Pending release -> success: follow-up waits on Release (no race with pending destroy), then runs once.
    t_ok = f"task-{server.submit('task', 'ask-2', {'brief': 'ok box', 'role': 'builder'}).seq}"
    r_ok = live_runs_for(server.state, t_ok)[0].id
    s_ok = tmp_path / "runs" / f"{r_ok}.jsonl"
    s_ok.parent.mkdir(parents=True, exist_ok=True)
    s_ok.write_text(json.dumps({"type": "ccu.start", "host": "m-ok", "workspace": "w-ok", "step": "s-ok"}) + "\n")
    server.submit("run.started", r_ok, {"host": "m-ok", "workspace": "w-ok", "stream": str(s_ok), "pid": None})
    ft_ok = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_ok,
            "data": {"why": "Stop ok.", "followup": "Verify w-ok.", "role": "operator"},
        },
        local=True,
    )["task"]
    server.submit("run.ended", r_ok, {"outcome": "stopped", "result": "stopped: Stop ok."})
    await asyncio.wait_for(release_entered.wait(), 5.0)
    assert server.state[ft_ok].wait == until(f"release-{r_ok}") and ft_ok not in captured
    # Duplicate events while release is pending are no-ops.
    server.submit("run.ended", r_ok, {"outcome": "stopped", "result": "stopped: Stop ok."})
    server.submit("task.stopped", t_ok, {"why": "dup", "followup": "dup", "role": "operator"})
    assert server.state[ft_ok].wait == until(f"release-{r_ok}") and ft_ok not in captured

    release_gate.set()
    await settle_daemon(server)
    assert destroys == ["w-ok"] and list(server.state.of(Release)) == []
    assert not server.state[ft_ok].open and ft_ok in captured
    st_ok = captured[ft_ok]["projection"]["stop_target"]
    assert st_ok["uncertain"] is False and "unreleased" not in st_ok

    # 2. Pending release -> persistent failure (RELEASE_TRIES) across restart -> durable named handoff, no dupes.
    t_fail = f"task-{server.submit('task', 'ask-2', {'brief': 'fail box', 'role': 'builder'}).seq}"
    r_fail = live_runs_for(server.state, t_fail)[0].id
    s_fail = tmp_path / "runs" / f"{r_fail}.jsonl"
    s_fail.write_text(
        json.dumps({"type": "ccu.start", "host": "m-fail", "workspace": "w-fail", "step": "s-fail"}) + "\n"
    )
    server.submit("run.started", r_fail, {"host": "m-fail", "workspace": "w-fail", "stream": str(s_fail), "pid": None})
    ft_fail = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_fail,
            "data": {"why": "Stop fail.", "followup": "Take over w-fail.", "role": "operator"},
        },
        local=True,
    )["task"]
    server.submit("run.ended", r_fail, {"outcome": "stopped", "result": "stopped: Stop fail."})
    await settle_daemon(server)
    assert destroys.count("w-fail") == 1
    assert server.state[f"release-{r_fail}"].open and server.state[ft_fail].wait == until(f"release-{r_fail}")
    assert ft_fail not in captured
    await close_daemon(server)

    # Restart mid-retry: pending Release and follow-up wait survive restart + rebuild identically.
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st[f"release-{r_fail}"].open and st[ft_fail].wait == until(f"release-{r_fail}")
        assert dangling(st) == [] and stalled(st) == []
    base = {
        k: noop_exec
        for k in ("run.stop", "run.follow", "run.check", "judge", "publish", "react", "status", "title", "canvas")
    }
    restarted = Daemon(Log(db), base | execs, now=lambda: clock[0])
    restarted.started()
    restarted.resume()
    await settle_daemon(restarted)

    for _ in range(RELEASE_TRIES):
        assert restarted.state[f"release-{r_fail}"].open and ft_fail not in captured
        clock[0] = restarted.state[f"release-{r_fail}"].wait.deadline
        restarted.drain()
        await settle_daemon(restarted)

    # After RELEASE_TRIES failures: Release closed (handed off, no further retries), follow-up dispatched ONCE
    # exposing unresolved ownership and uncertain=True.
    assert restarted.state.defects["host.unreleased"] == 1
    assert not restarted.state[f"release-{r_fail}"].open and restarted.state[f"release-{r_fail}"].tries == RELEASE_TRIES
    assert destroys.count("w-fail") == RELEASE_TRIES
    assert not restarted.state[ft_fail].open and ft_fail in captured
    st_fail = captured[ft_fail]["projection"]["stop_target"]
    assert st_fail["uncertain"] is True and st_fail["workspace"] == "w-fail"
    assert st_fail["unreleased"] == [{"id": f"release-{r_fail}", "workspace": "w-fail", "tries": RELEASE_TRIES}]
    # Advancing clock does not trigger duplicate cleanup on the handed-off Release.
    clock[0] += 1000.0
    restarted.drain()
    await settle_daemon(restarted)
    assert destroys.count("w-fail") == RELEASE_TRIES

    # 3. Launch lease expiration + late start: follow-up runs once with uncertain=True; late start releases once.
    t_late = f"task-{restarted.submit('task', 'ask-2', {'brief': 'late launch', 'role': 'builder'}).seq}"
    r_late = live_runs_for(restarted.state, t_late)[0].id
    ft_late = restarted.answer(
        {
            "kind": "task.stopped",
            "subject": t_late,
            "data": {"why": "Stop launching.", "followup": "Audit late box.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert restarted.state[r_late].open and restarted.state[ft_late].wait == until(r_late)
    clock[0] = restarted.state[r_late].wait.deadline
    restarted.drain()
    await settle_daemon(restarted)
    assert not restarted.state[r_late].open and restarted.state[r_late].outcome == "lost"
    assert not restarted.state[ft_late].open and captured[ft_late]["projection"]["stop_target"]["uncertain"] is True

    s_late = tmp_path / "runs" / f"{r_late}.jsonl"
    s_late.write_text(
        json.dumps({"type": "ccu.start", "host": "m-late", "workspace": "w-late", "step": "s-late"}) + "\n"
    )
    restarted.submit(
        "run.started", r_late, {"host": "m-late", "workspace": "w-late", "stream": str(s_late), "pid": None}
    )
    # Duplicate late run.started is a no-op.
    restarted.submit(
        "run.started", r_late, {"host": "m-late", "workspace": "w-late", "stream": str(s_late), "pid": None}
    )
    await settle_daemon(restarted)
    assert destroys.count("w-late") == 1 and f"release-{r_late}" not in restarted.state.subjects
    assert restarted.state[r_late].outcome == "lost"
    assert len([r for r in restarted.state.of(Run) if r.about == ft_late and r.role != "judge"]) == 1
    await close_daemon(restarted)

    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert not st[f"release-{r_fail}"].open and st[f"release-{r_fail}"].tries == RELEASE_TRIES
        assert run.projection(st, ft_fail)["stop_target"]["unreleased"] == [
            {"id": f"release-{r_fail}", "workspace": "w-fail", "tries": RELEASE_TRIES}
        ]
        assert f"release-{r_late}" not in st.subjects and dangling(st) == [] and stalled(st) == []


async def test_review_126901_deleted_ask_no_phantom_owner_wait_and_ordinary_closed_parent_unchanged(
    tmp_path: Path,
) -> None:
    db = tmp_path / "deleted-ask.db"
    server = make_daemon(db)

    # 1. Deleted ask + task.stopped --followup: NEVER reopens deleted ask, preserves follow-up via existing lane owner,
    #    leaves no phantom OWNER wait after completion, and never restarts stopped target.
    t_del = f"task-{server.submit('task', 'ask-2', {'brief': 'ec2 spike', 'role': 'builder'}).seq}"
    r_del = live_runs_for(server.state, t_del)[0].id
    server.submit("run.started", r_del, {"host": "m-1", "workspace": "w-1", "stream": "/s/d1.jsonl", "pid": 7})

    # Owner deletes their Slack message (owner.said was C1/1.0 -> ask-2; use permalink form for owner.deleted).
    server.submit(
        "owner.said", "https://t.slack.com/archives/C1/p1700000001000000", {"text": "deleted spike", "channel": "C1"}
    )
    del_ask = f"ask-{server.state.seq}"
    server.submit("judge.answered", del_ask, {"question": "route", "lane": "lane-del", "channel": "C1"})
    server.submit("run.ended", server.state["lane-del"].run, {"outcome": "ok"})
    t_d = f"task-{server.submit('task', del_ask, {'brief': 'launch aws', 'role': 'builder'}).seq}"
    r_d = live_runs_for(server.state, t_d)[0].id
    server.submit("run.started", r_d, {"host": "m-d", "workspace": "w-d", "stream": "/s/wd.jsonl", "pid": 9})

    server.submit("owner.deleted", "https://t.slack.com/archives/C1/p1700000001000000", {})
    while o_del := server.state["lane-del"].run:
        server.submit("run.ended", o_del, {"outcome": "ok"})
    assert server.state[del_ask].deleted and not server.state[del_ask].open and server.state[del_ask].wait is None

    ft_d = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_d,
            "data": {"why": "Owner deleted ask.", "followup": "Tear down AWS box.", "role": "operator"},
        },
        local=True,
    )["task"]
    assert server.state[del_ask].deleted and not server.state[del_ask].open and server.state[del_ask].wait is None
    assert server.state["lane-del"].open and ft_d in server.state["lane-del"].wait.until
    assert server.state[ft_d].wait == until(r_d) and live_runs_for(server.state, ft_d) == []

    # Target exits -> release pending -> host.released -> follow-up dispatches once -> completes -> lane closes cleanly.
    server.submit("run.ended", r_d, {"outcome": "stopped", "result": "stopped: Owner deleted ask."})
    assert server.state[ft_d].wait == until(f"release-{r_d}") and live_runs_for(server.state, ft_d) == []
    server.submit("host.released", f"release-{r_d}", {"host": "m-d", "workspace": "w-d"})
    [ft_d_run] = live_runs_for(server.state, ft_d)
    server.submit("run.ended", ft_d_run.id, {"outcome": "ok", "result": "AWS box destroyed"})
    coord = server.state["lane-del"].run
    assert coord is not None
    proj = run.projection(server.state, "lane-del")
    assert any(t["id"] == ft_d for t in proj["tasks"])
    assert any(r["task"] == ft_d and r["result"] == "AWS box destroyed" for r in proj.get("returns", ()))
    server.submit("run.ended", coord, {"outcome": "ok"})
    # No reopened deleted ask, no phantom OWNER wait, no restarted stopped work.
    assert server.state[del_ask].deleted and not server.state[del_ask].open and server.state[del_ask].wait is None
    assert not server.state["lane-del"].open and server.state["lane-del"].wait is None
    assert [r.id for r in server.state.of(Run) if r.about == t_d and r.role != "judge"] == [r_d]

    # 2. Ordinary closed-parent child behavior outside Stop stays unchanged: closing a live child ask after its
    #    parent ask closed still delivers to and wakes the parent lane.
    server.submit("run.ended", r_del, {"outcome": "ok"})
    if o_a := server.state["lane-a"].run:
        server.submit("run.ended", o_a, {"outcome": "ok"})
    server.submit("lane.asked", "lane-sub", {"text": "ordinary child", "parent": "ask-2", "from": "ask-2"})
    sub_ask = f"ask-{server.state.seq}"
    server.submit("run.ended", server.state["lane-sub"].run, {"outcome": "ok"})
    server.submit(
        "say", "ask-2", {"doc": {"title": "Parent closed", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/99.0"})
    assert not server.state["ask-2"].open and not server.state["lane-a"].open and server.state["lane-a"].run is None
    assert server.state[sub_ask].open

    server.submit(
        "say", sub_ask, {"doc": {"title": "Child done", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "web/lane-sub/1"})
    assert not server.state[sub_ask].open
    assert server.state["lane-a"].run is not None  # ordinary closed_child wake preserved!
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    assert not server.state["lane-a"].open and not server.state["lane-sub"].open

    await close_daemon(server)
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st[del_ask].deleted and not st[del_ask].open and st[del_ask].wait is None
        assert not st["lane-del"].open and st["lane-del"].wait is None
        assert dangling(st) == [] and stalled(st) == []


async def test_review_131379_cursor_cancel_empty_or_id_only_and_raced_exit_outcomes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from collections.abc import AsyncIterator

    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")

    def sse(event: str, data: dict[str, Any], eid: str) -> bytes:
        return f"id: {eid}\nevent: {event}\ndata: {json.dumps(data)}\n\n".encode()

    cases = [
        ("bc-empty-run", "cr-empty-run"),
        ("bc-id-only", "cr-id-only"),
        ("bc-empty-can", "cr-empty-can"),
        ("bc-id-can", "cr-id-can"),
        ("bc-409-fin", "cr-409-fin"),
        ("bc-409-err", "cr-409-err"),
        ("bc-200-fin", "cr-200-fin"),
        ("bc-empty-err", "cr-empty-err"),
        ("bc-sse-fin", "cr-sse-fin"),
        ("bc-sse-err", "cr-sse-err"),
    ]
    idx = [0]
    opened = {aid: asyncio.Event() for aid, _ in cases}
    release_stream = {aid: asyncio.Event() for aid, _ in cases}

    class ScriptedStream(httpx.AsyncByteStream):
        def __init__(self, aid: str) -> None:
            self.aid = aid

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield sse("assistant", {"text": f"working {self.aid}"}, eid="e1")
            opened[self.aid].set()
            await release_stream[self.aid].wait()
            if self.aid == "bc-sse-fin":
                yield sse("status", {"agentId": self.aid, "runId": "cr-sse-fin", "status": "FINISHED"}, eid="e2")
            elif self.aid == "bc-sse-err":
                yield sse("error", {"agentId": self.aid, "runId": "cr-sse-err", "message": "sse build error"}, eid="e2")

        async def aclose(self) -> None:
            pass

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if req.method == "GET" and path == "/v1/environments":
            return httpx.Response(
                200, json={"items": [{"id": "env-1", "name": "env-1", "repos": [{"url": "https://github.com/o/r"}]}]}
            )
        if req.method == "POST" and path == "/v1/agents":
            aid, rid = cases[idx[0]]
            idx[0] += 1
            return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": rid}})
        if req.method == "GET" and path.endswith("/stream"):
            return httpx.Response(200, stream=ScriptedStream(path.split("/")[3]))
        if req.method == "POST" and path.endswith("/cancel"):
            aid = path.split("/")[3]
            release_stream[aid].set()
            match aid:
                case "bc-empty-run" | "bc-empty-can" | "bc-empty-err":
                    return httpx.Response(200, json={})
                case "bc-id-only":
                    return httpx.Response(200, json={"id": "cr-id-only"})
                case "bc-id-can":
                    return httpx.Response(200, json={"id": "cr-id-can"})
                case "bc-409-fin" | "bc-409-err":
                    return httpx.Response(409, json={"error": {"code": "already_ended"}})
                case "bc-200-fin":
                    return httpx.Response(200, json={"status": "FINISHED", "result": "already pushed"})
                case "bc-sse-fin" | "bc-sse-err":
                    return httpx.Response(500, json={"error": {"code": "internal"}})
        if req.method == "GET" and "/runs/" in path:
            aid = path.split("/")[3]
            match aid:
                case "bc-empty-run":
                    return httpx.Response(200, json={"id": "cr-empty-run", "status": "RUNNING"})
                case "bc-id-only":
                    return httpx.Response(200, json={"id": "cr-id-only"})
                case "bc-empty-can":
                    return httpx.Response(200, json={"id": "cr-empty-can", "status": "CANCELLED"})
                case "bc-id-can":
                    return httpx.Response(200, json={"id": "cr-id-can", "status": "CANCELLED"})
                case "bc-409-fin":
                    return httpx.Response(
                        200, json={"id": "cr-409-fin", "status": "FINISHED", "result": "PR #42 ready"}
                    )
                case "bc-409-err":
                    return httpx.Response(200, json={"id": "cr-409-err", "status": "ERROR", "result": "tests failed"})
                case "bc-empty-err":
                    return httpx.Response(200, json={"id": "cr-empty-err", "status": "ERROR", "result": "compile boom"})
                case "bc-sse-fin":
                    return httpx.Response(
                        200, json={"id": "cr-sse-fin", "status": "FINISHED", "result": "sse finished"}
                    )
        if req.method == "GET" and path.endswith("/usage"):
            return httpx.Response(200, json={"totalUsage": {"inputTokens": 10, "outputTokens": 5}})
        if req.method == "POST" and path.endswith("/archive"):
            return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    client = hosts.CursorCloud("test-key", transport=httpx.MockTransport(handler))
    monkeypatch.setattr(run, "cursor_client", lambda: client)
    captured: dict[str, dict[str, Any]] = {}
    clock = [9000.0]

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        role, rid = effect.data["role"], effect.data["run"]
        if role == "implement":
            return await EXECUTORS["run.start"](id, effect, state)
        if role == "operator":
            captured[effect.data["about"]] = json.loads(run.prompt(state, effect.data))
            return "run.ended", rid, {"outcome": "ok", "result": "audited"}
        return "run.ended", rid, {"outcome": "ok", "result": "owner"}

    db = tmp_path / "cursor-131379.db"
    execs = {
        "run.start": start_exec,
        "run.follow": EXECUTORS["run.follow"],
        "run.check": EXECUTORS["run.check"],
        "run.stop": EXECUTORS["run.stop"],
        "host.release": EXECUTORS["host.release"],
    }
    server = make_daemon(db, execs)
    server.now = lambda: clock[0]

    async def launch_and_stop(aid: str, why: str, *, exhaust: bool = False) -> tuple[str, str]:
        tid = f"task-{server.submit('task', 'ask-2', {'brief': aid, 'role': 'implement', 'repo': 'o/r'}).seq}"
        rid = live_runs_for(server.state, tid)[0].id
        await asyncio.wait_for(opened[aid].wait(), 5.0)
        ft = server.answer(
            {
                "kind": "task.stopped",
                "subject": tid,
                "data": {"why": why, "followup": f"Audit {aid}.", "role": "operator"},
            },
            local=True,
        )["task"]
        await settle_daemon(server)
        if exhaust:
            assert server.state[rid].open and ft not in captured
            while server.state[rid].open:
                clock[0] = server.state[rid].wait.deadline
                server.drain()
                await settle_daemon(server)
        return rid, ft

    checks: list[tuple[str, str, str, str, bool]] = []
    for aid, why, exhaust, want_out, want_res, want_unc in (
        ("bc-empty-run", "Stop empty.", True, "lost", "lost: stop did not finish", True),
        ("bc-id-only", "Stop id-only.", True, "lost", "lost: stop did not finish", True),
        ("bc-empty-can", "Stop empty-can.", False, "stopped", "stopped: Stop empty-can.", False),
        ("bc-id-can", "Stop id-can.", False, "stopped", "stopped: Stop id-can.", False),
        ("bc-409-fin", "Stop 409-fin.", False, "ok", "PR #42 ready", False),
        ("bc-409-err", "Stop 409-err.", False, "failed", "tests failed", False),
        ("bc-200-fin", "Stop 200-fin.", False, "ok", "already pushed", False),
        ("bc-empty-err", "Stop empty-err.", False, "failed", "compile boom", False),
        ("bc-sse-fin", "Stop sse-fin.", False, "ok", "sse finished", False),
        ("bc-sse-err", "Stop sse-err.", False, "failed", "sse build error", False),
    ):
        rid, ft = await launch_and_stop(aid, why, exhaust=exhaust)
        assert server.state[rid].outcome == want_out
        assert server.state[rid].result == want_res
        stgt = captured[ft]["projection"]["stop_target"]
        assert stgt["outcome"] == want_out and stgt["uncertain"] is want_unc
        assert stgt["runs"][0]["result"] == want_res
        checks.append((rid, ft, want_out, want_res, want_unc))

    # Saved-stream crash replay for Cursor raced FINISHED and ERROR preserves true outcomes.
    task_stopped = Task(
        id="task-saved", wait=None, ask="ask-2", lane="lane-a", brief="saved", outcome="stopped", why="Stop saved."
    )
    for tag, status, code, want_out, text in (
        ("fin", "FINISHED", 0, "ok", "saved PR #99"),
        ("err", "ERROR", 1, "failed", "saved lint failure"),
    ):
        sp = tmp_path / f"saved-{tag}.jsonl"
        rec = {
            "type": "result",
            "subtype": "success" if code == 0 else "error",
            "is_error": code != 0,
            "result": text,
            "session_id": f"bc-{tag}",
            "modelUsage": {},
        }
        sp.write_text(
            "\n".join(
                [
                    json.dumps(
                        {"type": "ccu.start", "driver": hosts.CURSOR, "agent_id": f"bc-{tag}", "run_id": f"cr-{tag}"}
                    ),
                    json.dumps(rec),
                    json.dumps({"type": "ccu.exit", "code": code, "status": status}),
                ]
            )
            + "\n"
        )
        rr = Run(id=f"run-saved-{tag}", wait=until("task-saved"), role="implement", about="task-saved", stream=str(sp))
        ks, _, ds = await run.stop(f"s-{tag}", Effect("run.stop", {"run": rr.id}), State().put(task_stopped, rr))
        assert (ks, ds["outcome"], ds["result"]) == ("run.ended", want_out, text)

    await close_daemon(server)
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        for rid, ft, want_out, want_res, want_unc in checks:
            assert st[rid].outcome == want_out and st[rid].result == want_res
            assert run.projection(st, ft)["stop_target"]["uncertain"] is want_unc
        assert dangling(st) == [] and stalled(st) == []


async def test_review_131379_launcher_unstarted_box_step_probe_failure_and_attach_vs_remote_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.delenv("CURSOR_API_KEY", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)

    captured: dict[str, dict[str, Any]] = {}
    launch_entered, launch_gate = asyncio.Event(), asyncio.Event()
    destroys: list[str] = []
    step_mode = ["raise-direct"]

    async def fake_output(*argv: str) -> bytes:
        if argv[:2] == ("cc-remote", "status"):
            return json.dumps({"workspaces": [{"name": "w-1"}, {"name": "w-2"}, {"name": "w-att"}]}).encode()
        if argv[:2] == ("cc-remote", "destroy"):
            destroys.append(argv[2])
            return b""
        if argv[:2] == ("cc-remote", "step"):
            if step_mode[0] == "output-error":
                raise RuntimeError("ssh timed out")
            if step_mode[0] == "running":
                return b"ccu.step:running\n"
        raise AssertionError(f"unexpected remote call: {argv!r}")

    monkeypatch.setattr(run, "output", fake_output)
    real_step_state = run.step_state

    async def maybe_raising_step_state(box_host: str, step: str) -> tuple[str, str]:
        if step_mode[0] == "raise-direct":
            raise RuntimeError("ssh control socket broken")
        return await real_step_state(box_host, step)

    monkeypatch.setattr(run, "step_state", maybe_raising_step_state)

    async def start_exec(id: str, effect: Effect, state: State) -> Any:
        role, rid = effect.data["role"], effect.data["run"]
        if role == "implement":
            outcome = await EXECUTORS["run.start"](id, effect, state)
            launch_entered.set()
            await launch_gate.wait()
            return outcome
        if role == "operator":
            captured[effect.data["about"]] = json.loads(run.prompt(state, effect.data))
            return "run.ended", rid, {"outcome": "ok", "result": "audited"}
        if role == "owner":
            return "run.ended", rid, {"outcome": "ok", "result": "owner"}
        return None

    db = tmp_path / "box-unstarted-131379.db"
    execs = {"run.start": start_exec, "run.stop": EXECUTORS["run.stop"], "host.release": run.release}
    server = make_daemon(db, execs)

    # 1. Launcher failure marked unstarted while task is stopped stays unstarted with its exact reason.
    t_un = f"task-{server.submit('task', 'ask-2', {'brief': 'launch fail', 'role': 'implement', 'repo': 'o/r'}).seq}"
    await asyncio.wait_for(launch_entered.wait(), 5.0)
    r_un = live_runs_for(server.state, t_un)[0].id
    ft_un = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_un,
            "data": {"why": "Stop unstarted.", "followup": "Audit unstarted.", "role": "operator"},
        },
        local=True,
    )["task"]
    launch_gate.set()
    await settle_daemon(server)
    assert server.state[r_un].outcome == "unstarted"
    assert "CURSOR_API_KEY" in (server.state[r_un].result or "")
    st_un = captured[ft_un]["projection"]["stop_target"]
    assert st_un["outcome"] == "unstarted" and st_un["uncertain"] is False
    assert "CURSOR_API_KEY" in (st_un["runs"][0]["result"] or "")

    # 2. Box step_state probe failure preserves actual failure reason rather than generic "lost: stop did not finish".
    probe_checks: list[tuple[str, str, str]] = []
    for mode, ws, want_reason in (
        ("raise-direct", "w-1", "RuntimeError: ssh control socket broken"),
        ("output-error", "w-2", "RuntimeError: ssh timed out"),
    ):
        step_mode[0] = mode
        tb = f"task-{server.submit('task', 'ask-2', {'brief': mode, 'role': 'builder'}).seq}"
        rb = live_runs_for(server.state, tb)[0].id
        sb = tmp_path / "runs" / f"{rb}.jsonl"
        sb.parent.mkdir(parents=True, exist_ok=True)
        sb.write_text(json.dumps({"type": "ccu.start", "host": "m-1", "workspace": ws, "step": f"s-{mode}"}) + "\n")
        server.submit("run.started", rb, {"host": "m-1", "workspace": ws, "stream": str(sb), "pid": None})
        ftb = server.answer(
            {
                "kind": "task.stopped",
                "subject": tb,
                "data": {"why": f"Stop {mode}.", "followup": f"Audit {mode}.", "role": "operator"},
            },
            local=True,
        )["task"]
        await settle_daemon(server)
        assert server.state[rb].outcome == "lost"
        assert want_reason in (server.state[rb].result or "")
        assert server.state[rb].result != "lost: stop did not finish"
        stb = captured[ftb]["projection"]["stop_target"]
        assert stb["uncertain"] is True and want_reason in (stb["runs"][0]["result"] or "")
        probe_checks.append((rb, ftb, want_reason))
    assert not any(k.startswith("effect.failed") for k in server.state.defects)

    # 3. Local attach killed by SIGTERM (term_exit=False) never fabricates remote exit while remote step still runs.
    step_mode[0] = "running"
    t_att = f"task-{server.submit('task', 'ask-2', {'brief': 'attach', 'role': 'builder'}).seq}"
    r_att = live_runs_for(server.state, t_att)[0].id
    s_att = tmp_path / "runs" / f"{r_att}.jsonl"
    s_att.write_text(json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-att", "step": "s-att"}) + "\n")
    gate = s_att.with_suffix(".pid")
    pid = run.detach([sys.executable, "-c", "import time; time.sleep(30)"], s_att, b"", gate, term_exit=False)
    for _ in range(100):
        if gate.exists() and gate.read_text().strip() and await run.ours(pid, s_att):
            break
        await asyncio.sleep(0.01)
    assert await run.ours(pid, s_att)
    server.submit("run.started", r_att, {"host": "m-1", "workspace": "w-att", "stream": str(s_att), "pid": pid})
    ft_att = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_att,
            "data": {"why": "Stop attach.", "followup": "Audit attach.", "role": "operator"},
        },
        local=True,
    )["task"]
    await settle_daemon(server)
    assert server.state[r_att].outcome == "lost"
    assert server.state[r_att].result == "lost: remote step s-att on m-1 (w-att) still running"
    assert captured[ft_att]["projection"]["stop_target"]["uncertain"] is True

    # 4. Real remote exit (detach term_exit=False exiting naturally with code 0) confirms stop cleanly.
    s_real = tmp_path / "runs" / "real-remote.jsonl"
    s_real.write_text(json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-real", "step": "s-real"}) + "\n")
    r_pid = run.detach(
        [sys.executable, "-c", "import sys; sys.exit(0)"], s_real, b"", s_real.with_suffix(".pid"), term_exit=False
    )
    os.waitpid(r_pid, 0)
    t_real = Task(id="task-real", wait=None, ask="ask-2", lane="lane-a", brief="real", outcome="stopped", why="Done.")
    r_real = Run(id="run-real", wait=until("task-real"), role="builder", about="task-real", stream=str(s_real))
    kr, _, dr = await run.stop("real.0", Effect("run.stop", {"run": "run-real"}), State().put(t_real, r_real))
    assert (kr, dr["outcome"], dr["result"]) == ("run.ended", "stopped", "stopped: Done.")

    await close_daemon(server)
    for st in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert st[r_un].outcome == "unstarted" and "CURSOR_API_KEY" in (st[r_un].result or "")
        for rb, ftb, want_reason in probe_checks:
            assert st[rb].outcome == "lost" and want_reason in (st[rb].result or "")
            assert run.projection(st, ftb)["stop_target"]["uncertain"] is True
        assert st[r_att].outcome == "lost" and run.projection(st, ft_att)["stop_target"]["uncertain"] is True
        assert dangling(st) == [] and stalled(st) == []
