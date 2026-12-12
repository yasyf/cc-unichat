from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, config, run
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Run, State, Task, until
from cc_unichat.reduce import CHECKBACK_WHY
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


def prompt_events(monkeypatch: pytest.MonkeyPatch, db: Path, state: State, eff: Effect) -> list[dict[str, Any]]:
    monkeypatch.setattr(run, "HOME", db.parent)
    return json.loads(run.prompt(state, eff.data))["events"]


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

    # Start a live coordinator turn on lane-a and queue a spike task.
    server.submit("lane.asked", "lane-a", {"text": "manage active spikes"})
    owner1 = server.state["lane-a"].run
    assert owner1 is not None and server.state[owner1].role == "owner"

    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'launch 61 ec2 instances', 'role': 'builder'}).seq}"
    r_spike = next(r.id for r in server.state.live(Run) if r.about == t_spike)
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
    ft_run = next(r for r in server.state.live(Run) if r.about == ft_id)
    assert ft_run.role == "operator" and ft_run.open
    # Stopped task's run got run.stop and is closing, while follow-up is already scheduled independently.
    assert not server.state[t_spike].open and server.state[t_spike].why == "You cancelled the benchmark spike."
    assert any(e.kind == "run.stop" and e.data["run"] == r_spike for _, e in server.log.pending())

    # Subcase A: coordinator starts, has unread mail, and crashes BEFORE reading mail (error).
    server.submit("run.started", owner1, {"stream": "/s/o1.jsonl", "pid": 11, "host": "local"})
    server.submit("tell", ft_run.id, {"text": "checking AWS instances"})
    assert server.state[owner1].read == 0 and len(server.state[owner1].inbox) == 1
    server.submit("run.ended", owner1, {"outcome": "error", "result": "crashed before read"})

    assert followups_for(server.state, t_spike) == [server.state[ft_id]]
    assert server.state[ft_id].open and server.state[ft_run.id].open and server.state[ft_run.id].role == "operator"

    # Subcase B: retried coordinator starts, READS mail, and crashes AFTER reading mail (lost).
    owner2 = server.state["lane-a"].run
    assert owner2 is not None and owner2 != owner1
    server.submit("run.started", owner2, {"stream": "/s/o2.jsonl", "pid": 12, "host": "local"})
    server.submit("tell", ft_run.id, {"text": "still checking AWS"})
    items = server.answer({"kind": "inbox", "subject": owner2, "data": {}})["items"]
    assert len(items) == 1 and server.state[owner2].read == 1
    server.submit("run.ended", owner2, {"outcome": "lost", "result": "lost after reading mail"})

    # Reading mail + coordinator loss never drops or duplicates the follow-up task or its assignee.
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
    ft_run1 = next(r.id for r in server.state.live(Run) if r.about == ft_id)

    server.submit("run.ended", owner1, {"outcome": "unstarted", "result": "launch failure #1"})
    owner2 = server.state["lane-a"].run
    assert owner2 is not None and owner2 != owner1
    server.submit("run.ended", owner2, {"outcome": "unstarted", "result": "launch failure #2"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].held == ()
    assert server.state.defects == {"turn.failed": 1}

    # Follow-up task is STILL open and actively assigned to operator (not stranded in lane.held!).
    assert server.state[ft_id].open and server.state[ft_id].role == "operator"
    assert server.state[ft_run1].open and server.state["ask-2"].wait == until(ft_id)
    assert len(followups_for(server.state, t_spike)) == 1

    # Part 2: Two launch failures of the follow-up task's OWN run -> auto-retry #1, then wake owner on #2.
    server.submit("run.ended", ft_run1, {"outcome": "unstarted", "result": "operator launch failure #1"})
    assert server.state[ft_id].open and len(followups_for(server.state, t_spike)) == 1
    ft_run2 = next(r.id for r in server.state.live(Run) if r.about == ft_id)
    assert ft_run2 != ft_run1 and server.state[ft_run2].role == "operator"

    server.submit("run.ended", ft_run2, {"outcome": "unstarted", "result": "operator launch failure #2"})
    assert not server.state[ft_id].open and server.state[ft_id].outcome == "unstarted"
    # Coordinator is immediately woken with the failed follow-up task visible in events and projection.
    owner3 = server.state["lane-a"].run
    assert owner3 is not None and server.state[owner3].role == "owner"
    eff3 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner3)
    evs3 = prompt_events(monkeypatch, db, server.state, eff3)
    assert any(e["kind"] == "run.ended" and e.get("task") == ft_id and e.get("outcome") == "unstarted" for e in evs3)
    proj = run.projection(server.state, "lane-a")
    assert any(t["id"] == ft_id and t["outcome"] == "unstarted" for t in proj["tasks"])
    assert any(r["task"] == ft_id and r["outcome"] == "unstarted" for r in proj["returns"])
    assert server.state["lane-a"].held == ()

    # Part 3: Capacity-queued builder follow-up waits on active hosts and starts when stopped run frees a slot.
    server.submit("run.ended", next(r.id for r in server.state.live(Run) if r.about == t_spike), {"outcome": "stopped"})
    server.submit("run.ended", owner3, {"outcome": "ok"})
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
    active: list[tuple[str, str]] = []
    for i in range(2):
        tid = f"task-{server.submit('task', 'ask-2', {'brief': f'remote {i}', 'role': 'builder'}).seq}"
        rid = next(r.id for r in server.state.live(Run) if r.about == tid)
        active.append((tid, rid))
    ft_cap = server.answer(
        {
            "kind": "task.stopped",
            "subject": active[0][0],
            "data": {"why": "Stopped remote 0.", "followup": "Clean up remote 0 artifacts.", "role": "builder"},
        },
        local=True,
    )["task"]
    assert server.state[ft_cap].open and server.state[ft_cap].wait == until(*(r for _, r in active))
    assert not [r for r in server.state.live(Run) if r.about == ft_cap]
    server.submit("run.ended", active[0][1], {"outcome": "stopped"})
    ft_cap_run = next(r for r in server.state.live(Run) if r.about == ft_cap)
    assert ft_cap_run.role == "builder" and ft_cap_run.open
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_duplicate_stop_preserves_first_reason_and_handoff_is_strictly_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'ec2 spike', 'role': 'builder'}).seq}"
    r1 = next(r.id for r in server.state.live(Run) if r.about == t1)
    why1 = "First stop reason for you."
    follow1 = "Verify and terminate the 61 EC2 instances."

    # Stop 1: closes t1 with why1 and creates follow-up once.
    res1 = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"why": why1, "followup": follow1, "role": "operator"}},
        local=True,
    )
    ft1 = res1["task"]
    assert server.state[t1].why == why1 and server.state[t1].outcome == "stopped"
    assert len(followups_for(server.state, t1)) == 1

    # Stop 2 (duplicate while follow-up is open): preserves why1, creates NO second follow-up.
    res2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t1,
            "data": {"why": "Overwrite attempt #2", "followup": "Duplicate teardown", "role": "operator"},
        },
        local=True,
    )
    assert "task" not in res2
    assert server.state[t1].why == why1
    assert followups_for(server.state, t1) == [server.state[ft1]]

    # Late run.ended on the stopped task keeps stopped outcome and does not disturb ft1.
    server.submit("run.ended", r1, {"outcome": "ok"})
    assert server.state[t1].outcome == "stopped" and server.state[t1].why == why1
    assert server.state[ft1].open

    # Completed handoff: ft1's run completes -> wakes coordinator ONCE with result, then settles idle.
    ft1_run = next(r.id for r in server.state.live(Run) if r.about == ft1)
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

    # Stop 3 (duplicate AFTER completed handoff): preserves why1 and does NOT re-run or duplicate ft1.
    res3 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t1,
            "data": {"why": "Overwrite attempt #3", "followup": follow1, "role": "operator"},
        },
        local=True,
    )
    assert "task" not in res3
    assert server.state[t1].why == why1
    assert followups_for(server.state, t1) == [server.state[ft1]]
    assert server.state["lane-a"].run is None

    # Stop 1 without followup, then Stop 2 with followup: preserves why from Stop 1 and creates follow-up once.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'second spike', 'role': 'builder'}).seq}"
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
    assert "task" in res_add and server.state[t2].why == "Initial reason"
    assert len(followups_for(server.state, t2)) == 1
    assert "task" not in server.answer(
        {
            "kind": "task.stopped",
            "subject": t2,
            "data": {"why": "Third reason", "followup": "Check leftover boxes", "role": "operator"},
        },
        local=True,
    )
    assert server.state[t2].why == "Initial reason" and len(followups_for(server.state, t2)) == 1

    # Race A: run.ended finishes t3 as ok BEFORE late task.stopped with followup arrives.
    t3 = f"task-{server.submit('task', 'ask-2', {'brief': 'raced spike', 'role': 'builder'}).seq}"
    r3 = next(r.id for r in server.state.live(Run) if r.about == t3)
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
    assert server.state[t3].outcome == "ok" and server.state[t3].why is None
    assert "task" in res_race and len(followups_for(server.state, t3)) == 1
    assert "task" not in server.answer(
        {
            "kind": "task.stopped",
            "subject": t3,
            "data": {"why": "Duplicate late stop", "followup": "Archive cursor VM", "role": "operator"},
        },
        local=True,
    )
    assert len(followups_for(server.state, t3)) == 1
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_restart_and_replay_preserve_followup_without_replaying_acted_events(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    # Clear already-acted-on outbox items from setup before our stop event.
    server.log.db.execute("delete from outbox")
    server.log.db.commit()

    # Run and complete an earlier task so the log holds already-acted-on events.
    t_old = f"task-{server.submit('task', 'ask-2', {'brief': 'earlier finished task', 'role': 'builder'}).seq}"
    r_old = next(r.id for r in server.state.live(Run) if r.about == t_old)
    server.submit("run.ended", r_old, {"outcome": "ok", "result": "done"})
    owner_done = server.state["lane-a"].run
    assert owner_done is not None
    server.submit("run.ended", owner_done, {"outcome": "ok"})
    server.log.db.execute("delete from outbox")
    server.log.db.commit()

    # Queue active spike and stop it with explicit follow-up, then crash/restart BEFORE outbox executes.
    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'ec2 spike', 'role': 'builder'}).seq}"
    r_spike = next(r.id for r in server.state.live(Run) if r.about == t_spike)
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
    ft_run = next(r.id for r in server.state.live(Run) if r.about == ft_id)
    await close_daemon(server)

    # Incremental replay and full rebuild from seq 0 produce identical state with follow-up intact once.
    inc, full = Log(db).replay(), Log(db).replay(rebuild=True)
    for st in (inc, full):
        assert st[t_spike].why == "Stopped before restart." and st[t_spike].outcome == "stopped"
        assert followups_for(st, t_spike) == [st[ft_id]]
        assert st[ft_id].open and st[ft_id].role == "operator" and st[ft_run].open
        assert dangling(st) == [] and stalled(st) == []

    # Restart daemon and resume outbox: runs ONLY the pending follow-up and stop, never replays acted-on events.
    started_runs: list[str] = []
    stopped_runs: list[str] = []

    async def fake_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        started_runs.append(effect.data["run"])
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "verified"}

    async def fake_stop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        stopped_runs.append(effect.data["run"])
        return "run.ended", effect.data["run"], {"outcome": "stopped"}

    execs = {
        k: noop_exec
        for k in ("run.follow", "run.check", "host.release", "judge", "publish", "react", "status", "title")
    }
    restarted = Daemon(Log(db), execs | {"run.start": fake_start, "run.stop": fake_stop})
    restarted.resume()
    while pending := [t for t in restarted.running if not t.done()]:
        await asyncio.gather(*pending)

    assert stopped_runs == [r_spike]
    assert started_runs[0] == ft_run and len(started_runs) == 2  # ft_run + single owner wake for ft_run's completion
    assert r_old not in started_runs and owner_done not in started_runs
    assert not restarted.state[ft_id].open and restarted.state[ft_id].outcome == "ok"
    assert len(followups_for(restarted.state, t_spike)) == 1
    assert restarted.state["lane-a"].run is None and restarted.state["lane-a"].held == ()
    assert dangling(restarted.state) == [] and stalled(restarted.state) == []
    await close_daemon(restarted)


async def test_closed_ask_followup_and_late_launch_cleanup_preserved(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # 1. Late-launch + #172 immediate cleanup preserved alongside explicit follow-up.
    t_late = f"task-{server.submit('task', 'ask-2', {'brief': 'late remote spike', 'role': 'builder'}).seq}"
    r_late = next(r.id for r in server.state.live(Run) if r.about == t_late)
    ft_id = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_late,
            "data": {"why": "Stopped early.", "followup": "Verify no remote resources remain.", "role": "operator"},
        },
        local=True,
    )["task"]
    ft_run = next(r.id for r in server.state.live(Run) if r.about == ft_id)

    # Simulate stopped run closing before late run.started arrives -> #172 emits run.stop + host.release immediately.
    server.submit("run.ended", r_late, {"outcome": "stopped"})
    server.log.db.execute("delete from outbox")
    server.log.db.commit()
    server.submit("run.started", r_late, {"host": "m-late", "workspace": "w-late", "stream": "/s/late.jsonl", "pid": 9})
    pending_kinds = {e.kind for _, e in server.log.pending()}
    assert pending_kinds == {"run.stop", "host.release"}
    assert server.state[ft_id].open and server.state[ft_run].open

    # 2. Stopping a task under an already-closed ask opens a durable system ask for the follow-up.
    t_straggler = f"task-{server.submit('task', 'ask-2', {'brief': 'straggler', 'role': 'builder'}).seq}"
    server.submit(
        "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/3.0"})
    assert not server.state["ask-2"].open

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
    opened_ask = server.state[ft_closed.ask]
    assert isinstance(opened_ask, Ask) and opened_ask.open and opened_ask.source == opened_ask.id
    assert opened_ask.wait == until(ft_closed.id)
    assert any(t["id"] == ft_closed.id for t in run.projection(server.state, "lane-a")["tasks"])
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_cli_stop_flags_validation_guidance_and_parent_reply_preserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    # Preserve user-addressed stop reason guidance and expose --followup/--role/--repo.
    help_res = runner.invoke(main, ["stop", "--help"])
    assert help_res.exit_code == 0
    assert 'address them as "you"' in help_res.output and "never reads WHY" in help_res.output
    for flag in ("--followup", "--role", "--repo"):
        assert flag in help_res.output
    stop_usage = next(line for line in cli.usage().splitlines() if line.startswith("ccu stop "))
    assert "never reads WHY" in stop_usage and "--followup" in stop_usage

    # owner.md preserves scoped-hold rule and documents --followup.
    owner_text = config.text("roles/owner.md")
    assert "Confine every hold" in owner_text and "--followup BRIEF" in owner_text

    # Simple stop sends exact {"why": ...}.
    r_simple = runner.invoke(main, ["stop", "task-1", "You cancelled this."])
    assert r_simple.exit_code == 0 and sent[-1] == ("task.stopped", "task-1", {"why": "You cancelled this."})

    # Explicit follow-up with role and stdin brief.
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

    # Invalid flag combinations fail fast in CLI.
    assert runner.invoke(main, ["stop", "task-1", "Why", "--role", "operator"]).exit_code != 0
    assert runner.invoke(main, ["stop", "task-1", "Why", "--repo", "o/r"]).exit_code != 0
    assert runner.invoke(main, ["stop", "task-1", "Why", "--followup", "   "]).exit_code != 0
    assert runner.invoke(main, ["stop", "task-1", "Why", "--followup", "Fix", "--role", "implement"]).exit_code != 0

    # Daemon refusal() validates direct RPC requests too, and parent reply stays unchanged.
    db = tmp_path / "log.db"
    server = make_daemon(db)
    t_ok = f"task-{server.submit('task', 'ask-2', {'brief': 'work', 'role': 'builder'}).seq}"
    for bad in (
        {"why": "x", "followup": "   "},
        {"why": "x", "role": "operator"},
        {"why": "x", "followup": "do it", "role": "owner"},
        {"why": "x", "followup": "do it", "role": "side"},
        {"why": "x", "followup": "do it", "role": "job"},
        {"why": "x", "followup": "do it", "role": "bogus"},
        {"why": "x", "followup": "do it", "role": "implement"},
        {"why": "x", "followup": "do it", "role": "implement", "repo": "../bad"},
    ):
        assert "refused" in server.answer({"kind": "task.stopped", "subject": t_ok, "data": bad}, local=True)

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


async def test_explicit_followup_respects_spend_ceiling_and_starts_when_raised(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'expensive spike', 'role': 'builder'}).seq}"
    # Configure a low ceiling for rank 2 and record spend over it so spend.gate holds new runs.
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
    ft_run = next(r for r in server.state.live(Run) if r.about == ft_id)
    assert ft_run.held is not None and ft_run.wait == until(BUDGET)
    assert dangling(server.state) == [] and stalled(server.state) == []

    # Raising the ceiling releases the held follow-up run automatically.
    server.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 100.0}})
    assert server.state[ft_run.id].held is None and server.state[ft_run.id].open
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_stop_followup_interleavings_never_stall_dangle_or_duplicate(tmp_path: Path) -> None:
    import random

    rng = random.Random(42)
    for trial in range(5):
        db = tmp_path / f"walk-{trial}.db"
        server = make_daemon(db)
        tasks = [
            f"task-{server.submit('task', 'ask-2', {'brief': f'work {i}', 'role': 'builder'}).seq}" for i in range(3)
        ]
        first_why: dict[str, str] = {}
        for step in range(20):
            t = rng.choice(tasks)
            action = rng.choice(["stop_follow", "stop_plain", "end_task_run", "end_owner", "end_followup"])
            if action == "stop_follow":
                was_open = server.state[t].open
                why = f"why-{step}"
                server.answer(
                    {
                        "kind": "task.stopped",
                        "subject": t,
                        "data": {"why": why, "followup": f"cleanup {t}", "role": "operator"},
                    },
                    local=True,
                )
                if was_open:
                    first_why[t] = why
            elif action == "stop_plain":
                was_open = server.state[t].open
                why = f"plain-{step}"
                server.answer({"kind": "task.stopped", "subject": t, "data": {"why": why}}, local=True)
                if was_open:
                    first_why[t] = why
            elif action == "end_task_run":
                if live := [r for r in server.state.live(Run) if r.about == t]:
                    server.submit("run.ended", live[0].id, {"outcome": rng.choice(["ok", "stopped", "unstarted"])})
            elif action == "end_owner":
                if own := server.state["lane-a"].run:
                    server.submit("run.ended", own, {"outcome": rng.choice(["ok", "error", "lost", "unstarted"])})
            elif action == "end_followup":
                if fts := [ft for tid in tasks for ft in followups_for(server.state, tid) if ft.open]:
                    if live := [r for r in server.state.live(Run) if r.about == fts[0].id]:
                        server.submit("run.ended", live[0].id, {"outcome": rng.choice(["ok", "unstarted"])})
            for tid in tasks:
                assert len(followups_for(server.state, tid)) <= 1
                if tid in first_why:
                    assert server.state[tid].why == first_why[tid]
            assert dangling(server.state) == [] and stalled(server.state) == []
        await close_daemon(server)
