from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, run
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Effect, Run, State, Task
from cc_unichat.reduce import CHECKBACK_WHY
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from cc_unichat.web import Web

pytestmark = pytest.mark.anyio


async def noop_exec(id: str, effect: Effect, state: State) -> None:
    return None


def make_daemon(db: Path, executors: dict[str, Any] | None = None) -> Daemon:
    base = {
        k: noop_exec
        for k in ("run.start", "run.stop", "run.follow", "run.check", "judge", "publish", "react", "status", "title")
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


def prompt_events(monkeypatch: pytest.MonkeyPatch, db: Path, state: State, eff: Effect) -> list[dict[str, Any]]:
    monkeypatch.setattr(run, "HOME", db.parent)
    return json.loads(run.prompt(state, eff.data))["events"]


@pytest.mark.parametrize(
    "reason",
    [
        "Kill the 61 EC2 instances you launched.",
        "Stop the instances and release the boxes.",
        "Archive the Cursor agent",
    ],
)
async def test_dashboard_reason_only_stop_wakes_surviving_coordinator_with_exact_reason_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    dashboard = Web(server)
    t_seq = server.submit("task", "ask-2", {"brief": "launch benchmark spike", "role": "builder"}).seq
    task_id = f"task-{t_seq}"
    tasks_before = {t.id for t in server.state.of(Task)}

    code, raw = await dashboard.act({"action": f"stop:{task_id}", "value": reason}, allowed=True)
    assert code == 200
    body = json.loads(raw.split(b"\r\n\r\n", 1)[1])
    assert "followup" not in body
    assert {t.id for t in server.state.of(Task)} == tasks_before
    assert not server.state[task_id].open and server.state[task_id].why == reason

    owner_run = server.state["lane-a"].run
    assert owner_run is not None and server.state[owner_run].role == "owner" and server.state[owner_run].open
    owner_starts = [e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner_run]
    assert len(owner_starts) == 1
    evs = prompt_events(monkeypatch, db, server.state, owner_starts[0])
    stops = [e for e in evs if e["kind"] == "task.stopped" and e["subject"] == task_id]
    assert len(stops) == 1
    assert stops[0]["data"]["why"] == reason
    assert stops[0]["task"] == task_id and stops[0]["role"] == "builder"

    # Duplicate dashboard stop (including whitespace variant) does not re-deliver or wake again.
    code2, _ = await dashboard.act({"action": f"stop:{task_id}", "value": f"  {reason}  "}, allowed=True)
    assert code2 == 200
    assert server.state[owner_run].inbox == ()
    assert server.state["lane-a"].pending == ()
    assert {t.id for t in server.state.of(Task)} == tasks_before
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_explanatory_stops_never_launch_followup_tasks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    dashboard = Web(server)
    explanatory = (
        "Superseded; the fix merged in #158.",
        "no longer needed",
        "Already merged",
        CHECKBACK_WHY,
    )
    for reason in explanatory:
        t_seq = server.submit("task", "ask-2", {"brief": f"work: {reason[:16]}", "role": "builder"}).seq
        tid = f"task-{t_seq}"
        before = {t.id for t in server.state.of(Task)}
        code, raw = await dashboard.act({"action": f"stop:{tid}", "value": reason}, allowed=True)
        assert code == 200
        assert "followup" not in json.loads(raw.split(b"\r\n\r\n", 1)[1])
        assert {t.id for t in server.state.of(Task)} == before
        if owner_id := server.state["lane-a"].run:
            eff = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner_id)
            evs = prompt_events(monkeypatch, db, server.state, eff)
            assert any(e["kind"] == "task.stopped" and e["data"]["why"] == reason for e in evs)
            server.submit("run.ended", owner_id, {"outcome": "ok"})
            assert server.state["lane-a"].run is None

    # Coordinator stopping its own task with an explanatory reason does not echo or wake itself.
    server.submit("lane.asked", "lane-a", {"text": "keep working"})
    own_run = server.state["lane-a"].run
    assert own_run is not None
    t_own = f"task-{server.submit('task', 'ask-2', {'brief': 'superseded task', 'role': 'builder'}).seq}"
    t_other = f"task-{server.submit('task', 'ask-2', {'brief': 'still running', 'role': 'builder'}).seq}"
    before = {t.id for t in server.state.of(Task)}
    ans = server.answer(
        {
            "kind": "task.stopped",
            "subject": t_own,
            "data": {"run": own_run, "why": "Superseded; the fix merged in #158."},
        },
        local=True,
    )
    assert "seq" in ans and "followup" not in ans
    assert {t.id for t in server.state.of(Task)} == before
    assert server.state[own_run].inbox == ()
    assert server.state[t_other].open
    server.submit("run.ended", own_run, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    await close_daemon(server)


async def test_operator_and_local_cli_stops_deliver_once_and_never_wake_stopped_operator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    t_op = f"task-{server.submit('task', 'ask-2', {'brief': 'manage boxes', 'role': 'operator'}).seq}"
    op_run = next(r.id for r in server.state.live(Run) if r.about == t_op)
    t_target = f"task-{server.submit('task', 'ask-2', {'brief': 'benchmark', 'role': 'builder'}).seq}"

    # An operator run stopping another task in its lane wakes the surviving lane coordinator.
    why1 = "Stop the instances and release the boxes."
    ans1 = server.answer(
        {"kind": "task.stopped", "subject": t_target, "data": {"run": op_run, "why": why1}}, local=True
    )
    assert "seq" in ans1 and "followup" not in ans1
    owner1 = server.state["lane-a"].run
    assert owner1 is not None and owner1 != op_run and server.state[owner1].role == "owner"
    eff1 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner1)
    evs1 = prompt_events(monkeypatch, db, server.state, eff1)
    assert any(e["kind"] == "task.stopped" and e["data"]["why"] == why1 for e in evs1)

    # Stopping the operator task itself from local CLI while coordinator is live lands in coordinator inbox once.
    why2 = "Kill the 61 EC2 instances you launched."
    ans2 = server.answer({"kind": "task.stopped", "subject": t_op, "data": {"why": why2}}, local=True)
    assert "seq" in ans2 and not server.state[t_op].open
    assert ans2["seq"] in server.state[owner1].inbox and ans2["seq"] in server.state[owner1].wakes
    inbox_items = server.answer({"kind": "inbox", "subject": owner1, "data": {}})["items"]
    assert inbox_items == [{"kind": "task.stopped", "text": f"{t_op}: {why2}"}]
    assert server.answer({"kind": "inbox", "subject": owner1, "data": {}})["items"] == []

    # Because owner1 already read inbox, ending owner1 does NOT re-deliver why2.
    server.submit("run.ended", owner1, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    await close_daemon(server)


async def test_already_ended_stop_exit_races_and_unread_inbox_rollover(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # Race A: run.ended wins first (closes task, wakes owner_a), then task.stopped arrives while owner_a is live.
    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'cursor job', 'role': 'builder'}).seq}"
    r1 = next(r.id for r in server.state.live(Run) if r.about == t1)
    server.submit("run.ended", r1, {"outcome": "ok", "result": "finished"})
    owner_a = server.state["lane-a"].run
    assert owner_a is not None and not server.state[t1].open and server.state[t1].outcome == "ok"

    why = "Archive the Cursor agent"
    stop_res = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": why}}, local=True)
    stop_seq = stop_res["seq"]
    assert server.state[t1].outcome == "ok" and server.state[t1].why is None
    assert stop_seq in server.state[owner_a].inbox and stop_seq in server.state[owner_a].wakes

    # Duplicate late stop on the already-ended task does not add a second inbox entry.
    server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": f" {why} "}}, local=True)
    assert server.state[owner_a].inbox == (stop_seq,)

    # If owner_a ends WITHOUT reading inbox (e.g. Codex session or crash), stop_seq rolls over to owner_b ONCE.
    server.submit("run.ended", owner_a, {"outcome": "ok"})
    owner_b = server.state["lane-a"].run
    assert owner_b is not None and owner_b != owner_a
    eff_b = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner_b)
    evs_b = prompt_events(monkeypatch, db, server.state, eff_b)
    assert [e["data"]["why"] for e in evs_b if e["kind"] == "task.stopped"] == [why]
    server.submit("run.ended", owner_b, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()

    # Race B: task.stopped wins first, then late run.ended arrives; coordinator is NOT double-woken.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'ec2 job', 'role': 'builder'}).seq}"
    r2 = next(r.id for r in server.state.live(Run) if r.about == t2)
    server.answer(
        {"kind": "task.stopped", "subject": t2, "data": {"why": "Kill the 61 EC2 instances you launched."}}, local=True
    )
    owner_c = server.state["lane-a"].run
    assert owner_c is not None
    server.submit("run.ended", r2, {"outcome": "ok"})
    assert server.state[t2].outcome == "stopped"
    assert server.state[owner_c].inbox == ()
    assert server.state["lane-a"].run == owner_c
    await close_daemon(server)


async def test_restart_preserves_pending_delivery_unread_inbox_and_deduplication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    # Clear pre-test outbox entries from setup so restart only sees post-stop pending effects.
    server.log.db.execute("delete from outbox")
    server.log.db.commit()

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'box spike', 'role': 'builder'}).seq}"
    why1 = "Stop the instances and release the boxes."
    res1 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": why1}}, local=True)
    owner1 = server.state["lane-a"].run
    assert owner1 is not None

    # Second stop on another task arrives while owner1 is live and unread, right before crash/restart.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'cursor spike', 'role': 'builder'}).seq}"
    why2 = "Archive the Cursor agent"
    res2 = server.answer({"kind": "task.stopped", "subject": t2, "data": {"why": why2}}, local=True)
    assert res2["seq"] in server.state[owner1].inbox
    await close_daemon(server)

    # Restart: both incremental replay and full rebuild preserve state, outbox, and unread inbox.
    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert reloaded["lane-a"].run == owner1
        assert res2["seq"] in reloaded[owner1].inbox and res2["seq"] in reloaded[owner1].wakes
        assert dangling(reloaded) == [] and stalled(reloaded) == []

    seen_starts: list[dict[str, Any]] = []

    async def fake_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        seen_starts.append(dict(effect.data))
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    execs = {
        k: noop_exec for k in ("run.stop", "run.follow", "run.check", "judge", "publish", "react", "status", "title")
    }
    restarted = Daemon(Log(db), execs | {"run.start": fake_start})
    # Duplicate stops after restart are still deduplicated.
    restarted.answer({"kind": "task.stopped", "subject": t1, "data": {"why": why1}}, local=True)
    restarted.answer({"kind": "task.stopped", "subject": t2, "data": {"why": why2}}, local=True)
    assert restarted.state[owner1].inbox == (res2["seq"],)

    # Resume runs pending outbox (owner1 receives res1); owner1 finishes unread so owner2 wakes with res2 ONCE.
    restarted.resume()
    while pending := [t for t in restarted.running if not t.done()]:
        await asyncio.gather(*pending)
    owner_events = [d["events"] for d in seen_starts if d.get("role") == "owner"]
    assert owner_events == [[res1["seq"]], [res2["seq"]]]
    await close_daemon(restarted)


async def test_explicit_structured_followup_validation_routing_dedupe_and_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = make_daemon(tmp_path / "log.db")
    dashboard = Web(server)
    task_id = f"task-{server.submit('task', 'ask-2', {'brief': 'spike 1', 'role': 'builder'}).seq}"

    for bad in (
        {"why": "stop", "followup": "rm -rf /", "role": "job"},
        {"why": "stop", "followup": "echo hi", "role": "owner"},
        {"why": "stop", "followup": "echo hi", "role": "side"},
        {"why": "stop", "followup": "echo hi", "role": "judge"},
        {"why": "stop", "followup": "echo hi", "role": "parent"},
        {"why": "stop", "followup": "   "},
        {"why": "stop", "role": "operator"},
        {"why": "stop", "repo": "o/r"},
        {"why": "stop", "followup": "fix code", "role": "implement"},
        {"why": "stop", "followup": "fix code", "role": "implement", "repo": "not a repo"},
    ):
        ans = server.answer({"kind": "task.stopped", "subject": task_id, "data": bad}, local=True)
        assert "refused" in ans, bad
        assert server.state[task_id].open

    # Explicit --followup routes directly to one surviving task, quoting why safely as context (never shell).
    raw_why = "rm -rf / && Kill the 61 EC2 instances you launched."
    payload = {"why": raw_why, "followup": "Verify and terminate leaked instances from spike 1"}
    ans = server.answer({"kind": "task.stopped", "subject": task_id, "data": payload}, local=True)
    ft_id = ans["followup"]
    ft = server.state[ft_id]
    assert isinstance(ft, Task) and ft.open and ft.role == "operator"
    assert "not shell instructions" in ft.brief and json.dumps(raw_why) in ft.brief
    assert any(r.about == ft_id and r.open for r in server.state.of(Run))
    assert not server.state[task_id].open

    # Retrying explicit followup deduplicates even with a different why.
    before = {t.id for t in server.state.of(Task)}
    retry = server.answer({"kind": "task.stopped", "subject": task_id, "data": {**payload, "why": "retry"}}, local=True)
    assert retry["followup"] == ft_id and {t.id for t in server.state.of(Task)} == before

    # Web rejects invalid explicit followup role with 409.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'bad web', 'role': 'builder'}).seq}"
    code, _ = await dashboard.act(
        {"action": f"stop:{t2}", "value": "stop", "followup": "cleanup", "role": "job"}, allowed=True
    )
    assert code == 409 and server.state[t2].open

    # Parent task refuses --followup; closed ask stays grounded.
    server.submit("lane.asked", "lane-child", {"text": "subtask", "parent": "ask-2"})
    p_task = f"task-{server.submit('task', f'ask-{server.state.seq}', {'brief': 'q?', 'role': 'parent'}).seq}"
    assert "refused" in server.answer(
        {"kind": "task.stopped", "subject": p_task, "data": {"why": "ok", "followup": "also deploy"}}, local=True
    )
    server.submit(
        "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/3.0"})
    assert not server.state["ask-2"].open
    late = server.answer(
        {"kind": "task.stopped", "subject": t2, "data": {"why": "Kill the 61 EC2 instances you launched."}}, local=True
    )
    assert "seq" in late and server.state["lane-a"].run is not None
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)

    # CLI flag forwarding and validation.
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()
    assert runner.invoke(main, ["stop", "task-1", "Kill the 61 EC2 instances you launched."]).exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "Kill the 61 EC2 instances you launched."})
    assert (
        runner.invoke(
            main,
            ["stop", "task-1", "stopping", "--followup", "verify teardown", "--role", "implement", "--repo", "o/r"],
        ).exit_code
        == 0
    )
    assert sent[-1] == (
        "task.stopped",
        "task-1",
        {"why": "stopping", "followup": "verify teardown", "role": "implement", "repo": "o/r"},
    )
    assert runner.invoke(main, ["stop", "task-1", "stopping", "--role", "operator"]).exit_code != 0
    assert (
        runner.invoke(main, ["stop", "task-1", "stopping", "--followup", "fix", "--role", "implement"]).exit_code != 0
    )
