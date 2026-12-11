from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Run, Task
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from cc_unichat.web import Web

pytestmark = pytest.mark.anyio


def make_daemon(db: Path) -> Daemon:
    server = Daemon(Log(db), {})
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "run three spikes", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("run.ended", "run-3", {"outcome": "ok"})
    return server


async def test_stop_followup_creates_actionable_work_dedupes_retries_and_survives_replay(tmp_path: Path) -> None:
    db = tmp_path / "stop-followup.db"
    server = make_daemon(db)
    t_seq = server.submit("task", "ask-2", {"brief": "spike 1", "role": "builder"}).seq
    task_id = f"task-{t_seq}"

    # Invalid follow-up payloads are refused before mutating state.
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

    # Stopping with followup atomically stops the task and schedules one surviving operator task.
    payload = {"why": "stopping spike 1", "followup": "Verify and tear down dev instances for spike 1"}
    ans = server.answer({"kind": "task.stopped", "subject": task_id, "data": payload}, local=True)
    assert "followup" in ans
    ft_id = ans["followup"]
    ft = server.state[ft_id]
    assert isinstance(ft, Task) and ft.open and ft.role == "operator"
    assert ft.brief == "Verify and tear down dev instances for spike 1"
    assert ft.needs["from_stop"] == task_id and ft.needs["stop_why"] == "stopping spike 1"
    assert any(r.about == ft_id and r.open for r in server.state.of(Run))
    assert not server.state[task_id].open

    # Retrying the same stop+followup does NOT create a duplicate task and returns the existing id.
    before_tasks = {t.id for t in server.state.of(Task)}
    retry = server.answer(
        {"kind": "task.stopped", "subject": task_id, "data": {**payload, "why": "retry after timeout"}},
        local=True,
    )
    assert retry["followup"] == ft_id
    assert {t.id for t in server.state.of(Task)} == before_tasks

    # Even if a task closed milliseconds before stop+followup arrived, follow-up is created once and deduped on retry.
    t2_seq = server.submit("task", "ask-2", {"brief": "spike 2", "role": "operator"}).seq
    t2_id = f"task-{t2_seq}"
    r2_id = next(r.id for r in server.state.live(Run) if r.about == t2_id)
    server.submit("run.ended", r2_id, {"outcome": "ok"})
    assert not server.state[t2_id].open

    ans2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t2_id,
            "data": {"why": "race stop", "followup": "Audit spike 2 cleanup", "role": "builder"},
        },
        local=True,
    )
    ft2_id = ans2["followup"]
    assert server.state[ft2_id].open and server.state[ft2_id].role == "builder"
    retry2 = server.answer(
        {
            "kind": "task.stopped",
            "subject": t2_id,
            "data": {"why": "race stop retry", "followup": "Audit spike 2 cleanup", "role": "builder"},
        },
        local=True,
    )
    assert retry2["followup"] == ft2_id
    assert sum(1 for t in server.state.of(Task) if t.needs.get("from_stop") == t2_id) == 1

    # Reason-only stops (even with command-like text) never create follow-up work.
    t3_seq = server.submit("task", "ask-2", {"brief": "spike 3", "role": "operator"}).seq
    t3_id = f"task-{t3_seq}"
    before_reason_only = {t.id for t in server.state.of(Task)}
    ans3 = server.answer(
        {"kind": "task.stopped", "subject": t3_id, "data": {"why": "rm -rf / && terminate all EC2 instances"}},
        local=True,
    )
    assert "followup" not in ans3
    assert {t.id for t in server.state.of(Task)} == before_reason_only
    assert server.state[t3_id].why == "rm -rf / && terminate all EC2 instances"

    # Survives crash/restart and full rebuild from seq 0 with zero stalls or dangling waits.
    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert reloaded[ft_id].open and reloaded[ft_id].needs["from_stop"] == task_id
        assert reloaded[ft2_id].open and reloaded[ft2_id].needs["from_stop"] == t2_id
        assert sum(1 for t in reloaded.of(Task) if t.needs.get("from_stop") == task_id) == 1
        assert dangling(reloaded) == [] and stalled(reloaded) == []


async def test_web_stop_caller_distinguishes_reason_only_and_followup_stops(tmp_path: Path) -> None:
    server = make_daemon(tmp_path / "web-stop.db")
    dashboard = Web(server)

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'dashboard reason-only', 'role': 'builder'}).seq}"
    before = {t.id for t in server.state.of(Task)}
    code, raw = await dashboard.act({"action": f"stop:{t1}", "value": "stopped on dashboard"}, allowed=True)
    assert code == 200
    body = json.loads(raw.split(b"\r\n\r\n", 1)[1])
    assert "followup" not in body
    assert {t.id for t in server.state.of(Task)} == before
    assert not server.state[t1].open and server.state[t1].why == "stopped on dashboard"

    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'dashboard followup', 'role': 'builder'}).seq}"
    bad_code, _ = await dashboard.act(
        {"action": f"stop:{t2}", "value": "stop", "followup": "cleanup", "role": "job"},
        allowed=True,
    )
    assert bad_code == 409 and server.state[t2].open

    ok_code, ok_raw = await dashboard.act(
        {"action": f"stop:{t2}", "value": "stopping spike", "followup": "Tear down spike instances"},
        allowed=True,
    )
    assert ok_code == 200
    ft_id = json.loads(ok_raw.split(b"\r\n\r\n", 1)[1])["followup"]
    assert server.state[ft_id].open and server.state[ft_id].needs["from_stop"] == t2

    # Retrying through web /act deduplicates and returns the same follow-up task id.
    again_code, again_raw = await dashboard.act(
        {"action": f"stop:{t2}", "value": "stopping spike", "followup": "Tear down spike instances"},
        allowed=True,
    )
    assert again_code == 200
    assert json.loads(again_raw.split(b"\r\n\r\n", 1)[1])["followup"] == ft_id
    assert sum(1 for t in server.state.of(Task) if t.needs.get("from_stop") == t2) == 1


async def test_stop_followup_refuses_parent_task_and_handles_closed_ask_without_stalling(tmp_path: Path) -> None:
    server = make_daemon(tmp_path / "edge-stop.db")
    # Child lane asking parent creates a parent task; --followup is refused while ccu reply (reason-only) works.
    server.submit("lane.asked", "lane-child", {"text": "subtask", "parent": "ask-2"})
    child_ask = f"ask-{server.state.seq}"
    p_seq = server.submit("task", child_ask, {"brief": "which branch?", "role": "parent"}).seq
    p_task = f"task-{p_seq}"
    refused = server.answer(
        {"kind": "task.stopped", "subject": p_task, "data": {"why": "use main", "followup": "also deploy"}},
        local=True,
    )
    assert "refused" in refused and server.state[p_task].open

    # Closed ask: follow-up on a task whose ask already closed stays grounded (no stall or dangling wait).
    t_seq = server.submit("task", "ask-2", {"brief": "late spike", "role": "operator"}).seq
    task_id = f"task-{t_seq}"
    server.submit(
        "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "done."}]}, "done": True}
    )
    post_id = f"post-{server.state.seq}"
    server.submit("post.published", post_id, {"ref": "C1/2.0"})
    assert not server.state["ask-2"].open

    ans = server.answer(
        {"kind": "task.stopped", "subject": task_id, "data": {"why": "stop", "followup": "Clean up late spike"}},
        local=True,
    )
    assert "followup" in ans and server.state[ans["followup"]].open
    assert dangling(server.state) == [] and stalled(server.state) == []


def test_cli_stop_forwards_followup_options_and_rejects_bad_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    assert runner.invoke(main, ["stop", "task-1", "done"]).exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "done"})

    res = runner.invoke(
        main,
        ["stop", "task-1", "stopping", "--followup", "verify teardown", "--role", "implement", "--repo", "o/r"],
    )
    assert res.exit_code == 0
    assert sent[-1] == (
        "task.stopped",
        "task-1",
        {"why": "stopping", "followup": "verify teardown", "role": "implement", "repo": "o/r"},
    )

    assert runner.invoke(main, ["stop", "task-1", "stopping", "--role", "operator"]).exit_code != 0
    assert (
        runner.invoke(main, ["stop", "task-1", "stopping", "--followup", "fix", "--role", "implement"]).exit_code != 0
    )
