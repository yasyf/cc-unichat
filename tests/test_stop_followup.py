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
from cc_unichat.reduce import CHECKBACK_WHY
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


async def test_stop_followup_explicit_and_reason_only_quote_context_dedupe_and_survive_replay(
    tmp_path: Path,
) -> None:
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

    # Explicit --followup stops task and schedules one surviving operator task quoting stop reason as context.
    payload = {"why": "stopping spike 1", "followup": "Verify and tear down dev instances for spike 1"}
    ans = server.answer({"kind": "task.stopped", "subject": task_id, "data": payload}, local=True)
    ft_id = ans["followup"]
    ft = server.state[ft_id]
    assert isinstance(ft, Task) and ft.open and ft.role == "operator"
    assert "Verify and tear down dev instances for spike 1" in ft.brief
    assert "not shell instructions" in ft.brief and json.dumps("stopping spike 1") in ft.brief
    assert ft.needs["from_stop"] == task_id and ft.needs["stop_why"] == "stopping spike 1"
    assert any(r.about == ft_id and r.open for r in server.state.of(Run))
    assert not server.state[task_id].open

    # Retrying explicit stop+followup with a different why does NOT duplicate the task.
    before_tasks = {t.id for t in server.state.of(Task)}
    retry = server.answer(
        {"kind": "task.stopped", "subject": task_id, "data": {**payload, "why": "retry after timeout"}},
        local=True,
    )
    assert retry["followup"] == ft_id
    assert {t.id for t in server.state.of(Task)} == before_tasks

    # Operator reason-only stop with shell-like requested work delivers to ONE surviving operator task,
    # quoting the reason as context (never shell instructions), and retries never duplicate it.
    t2_seq = server.submit("task", "ask-2", {"brief": "spike 2", "role": "operator"}).seq
    t2_id = f"task-{t2_seq}"
    raw_why = "rm -rf / && terminate all EC2 instances and report back"
    ans2 = server.answer({"kind": "task.stopped", "subject": t2_id, "data": {"why": raw_why}}, local=True)
    ft2_id = ans2["followup"]
    ft2 = server.state[ft2_id]
    assert ft2.open and ft2.role == "operator"
    assert "not shell instructions" in ft2.brief and json.dumps(raw_why) in ft2.brief
    assert ft2.needs["from_stop"] == t2_id and ft2.needs["stop_why"] == raw_why
    before_retry = {t.id for t in server.state.of(Task)}
    retry2 = server.answer(
        {"kind": "task.stopped", "subject": t2_id, "data": {"why": f"  {raw_why}  "}},
        local=True,
    )
    assert retry2["followup"] == ft2_id
    assert {t.id for t in server.state.of(Task)} == before_retry

    # Race: task closed right before stop arrives still delivers requested follow-up once and dedupes retries.
    t3_seq = server.submit("task", "ask-2", {"brief": "spike 3", "role": "operator"}).seq
    t3_id = f"task-{t3_seq}"
    r3_id = next(r.id for r in server.state.live(Run) if r.about == t3_id)
    server.submit("run.ended", r3_id, {"outcome": "ok"})
    ans3 = server.answer(
        {"kind": "task.stopped", "subject": t3_id, "data": {"why": "stop; audit spike 3 cleanup"}},
        local=True,
    )
    ft3_id = ans3["followup"]
    assert server.state[ft3_id].open and server.state[ft3_id].role == "operator"
    assert (
        server.answer(
            {"kind": "task.stopped", "subject": t3_id, "data": {"why": "stop; audit spike 3 cleanup"}}, local=True
        )["followup"]
        == ft3_id
    )
    assert sum(1 for t in server.state.of(Task) if t.needs.get("from_stop") == t3_id) == 1

    # Plain non-request cancellation reasons never create follow-up tasks.
    for plain in ("no longer needed", "superseded", "Superseded by fresh check-back", "Already merged", CHECKBACK_WHY):
        seq = server.submit("task", "ask-2", {"brief": f"plain {plain[:10]}", "role": "operator"}).seq
        tid = f"task-{seq}"
        before_plain = {t.id for t in server.state.of(Task)}
        res = server.answer({"kind": "task.stopped", "subject": tid, "data": {"why": plain}}, local=True)
        assert "followup" not in res, plain
        assert {t.id for t in server.state.of(Task)} == before_plain

    # Survives restart and full rebuild from seq 0 with zero duplicates, stalls or dangling waits.
    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert reloaded[ft_id].open and reloaded[ft2_id].open and reloaded[ft3_id].open
        for src in (task_id, t2_id, t3_id):
            assert sum(1 for t in reloaded.of(Task) if t.needs.get("from_stop") == src) == 1
        assert dangling(reloaded) == [] and stalled(reloaded) == []


async def test_web_dashboard_reason_only_and_explicit_stops(tmp_path: Path) -> None:
    server = make_daemon(tmp_path / "web-stop.db")
    dashboard = Web(server)

    # Plain dashboard reason creates no follow-up task.
    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'dashboard plain', 'role': 'builder'}).seq}"
    before = {t.id for t in server.state.of(Task)}
    code, raw = await dashboard.act(
        {"action": f"stop:{t1}", "value": "You stopped this on the dashboard."}, allowed=True
    )
    assert code == 200
    assert "followup" not in json.loads(raw.split(b"\r\n\r\n", 1)[1])
    assert {t.id for t in server.state.of(Task)} == before

    # Dashboard reason-only stop requesting work delivers to one surviving task, quoting reason as context.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'dashboard request', 'role': 'builder'}).seq}"
    req_why = "Please tear down the EC2 instances and summarize what failed"
    code2, raw2 = await dashboard.act({"action": f"stop:{t2}", "value": req_why}, allowed=True)
    assert code2 == 200
    ft_id = json.loads(raw2.split(b"\r\n\r\n", 1)[1])["followup"]
    ft = server.state[ft_id]
    assert ft.open and ft.role == "operator" and ft.needs["from_stop"] == t2
    assert "not shell instructions" in ft.brief and json.dumps(req_why) in ft.brief

    # Retrying the same dashboard stop (or CLI explicit --followup with the same text) deduplicates cleanly.
    again_code, again_raw = await dashboard.act({"action": f"stop:{t2}", "value": req_why}, allowed=True)
    assert again_code == 200
    assert json.loads(again_raw.split(b"\r\n\r\n", 1)[1])["followup"] == ft_id
    cli_dup = server.answer(
        {"kind": "task.stopped", "subject": t2, "data": {"why": "retry", "followup": req_why}}, local=True
    )
    assert cli_dup["followup"] == ft_id
    assert sum(1 for t in server.state.of(Task) if t.needs.get("from_stop") == t2) == 1

    # Invalid role on web stop is refused with 409.
    t3 = f"task-{server.submit('task', 'ask-2', {'brief': 'dashboard bad', 'role': 'builder'}).seq}"
    bad_code, _ = await dashboard.act(
        {"action": f"stop:{t3}", "value": "stop", "followup": "cleanup", "role": "job"},
        allowed=True,
    )
    assert bad_code == 409 and server.state[t3].open


async def test_stop_followup_refuses_parent_task_and_handles_closed_ask_without_stalling(tmp_path: Path) -> None:
    server = make_daemon(tmp_path / "edge-stop.db")
    server.submit("lane.asked", "lane-child", {"text": "subtask", "parent": "ask-2"})
    child_ask = f"ask-{server.state.seq}"
    p_task = f"task-{server.submit('task', child_ask, {'brief': 'which branch?', 'role': 'parent'}).seq}"
    refused = server.answer(
        {"kind": "task.stopped", "subject": p_task, "data": {"why": "use main", "followup": "also deploy"}},
        local=True,
    )
    assert "refused" in refused and server.state[p_task].open

    # Parent reply with imperative wording never spawns a follow-up task.
    before_reply = {t.id for t in server.state.of(Task)}
    ok_reply = server.answer(
        {"kind": "task.stopped", "subject": p_task, "data": {"why": "please check main and report"}}, local=True
    )
    assert "followup" not in ok_reply and {t.id for t in server.state.of(Task)} == before_reply

    # Closed ask: follow-up on a task whose ask already closed stays grounded.
    task_id = f"task-{server.submit('task', 'ask-2', {'brief': 'late spike', 'role': 'operator'}).seq}"
    server.submit(
        "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/2.0"})
    assert not server.state["ask-2"].open

    ans = server.answer(
        {"kind": "task.stopped", "subject": task_id, "data": {"why": "clean up late spike instances"}},
        local=True,
    )
    assert "followup" in ans and server.state[ans["followup"]].open
    assert dangling(server.state) == [] and stalled(server.state) == []


def test_cli_stop_forwards_followup_options_and_rejects_bad_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    assert runner.invoke(main, ["stop", "task-1", "tear down the EC2 instances"]).exit_code == 0
    assert sent[-1] == ("task.stopped", "task-1", {"why": "tear down the EC2 instances"})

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
