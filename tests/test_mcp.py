from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import cli, mcp, spend
from cc_unichat.changes import Change
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Lane, Run, State, Task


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


async def call_tool(
    name: str, arguments: dict[str, Any], verbs: tuple[str, ...] = ("show", "log", "task", "drive check")
) -> tuple[str, bool]:
    req = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": arguments}}
    reply = await asyncio.to_thread(mcp.answer, req, verbs)
    assert reply is not None
    result = reply["result"]
    return result["content"][0]["text"], result["isError"]


def test_compact_prints_rows_that_fit_whole_and_stays_within_small_and_large_budgets() -> None:
    uniform = [f"row-{n:02d} " + "x" * 48 for n in range(10)]
    assert mcp.compact(uniform, (), 580) == "\n".join(uniform)
    mixed = [f"task-{n}: Task closed" if n % 3 else f"run-{n}-task-{n}: Run closed" for n in range(7_000)]
    listed = mcp.compact(mixed, (), 3_000).splitlines()
    assert listed[0].endswith("earlier") and listed[1:] == mixed[1 - len(listed) :]

    subject = {"id": "task-1", "brief": "b" * 5_000, "result": "r" * 100_000}
    events = [{"seq": n, "kind": "reacted", "data": {"note": "n" * (n % 90)}} for n in range(500)]
    for budget in (31, 200, 3_000):
        for value in (subject, events, uniform):
            assert len(mcp.compact(value, (), budget)) <= budget
    assert mcp.compact(subject, (), 200).startswith("id: task-1\nbrief: bbb")
    assert mcp.compact(events, ("seq", "kind"), 200).splitlines()[-1] == "499  reacted"


@pytest.mark.anyio
async def test_show_on_lane_returns_its_running_queued_and_blocked_rows_within_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    daemon = Daemon(Log(tmp_path / "log.db"), {"run.start": started, "title": titled}, now=lambda: 1_700_000_000.0)
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 1})
    lanes: dict[str, tuple[str, str, str]] = {}
    for lane_id in ("lane-a", "lane-b"):
        daemon.submit("lane.configured", lane_id, {"model": "opus"})
        daemon.submit("lane.asked", lane_id, {"text": f"work {lane_id}"})
        await drain(daemon)
        ask_id = next(a.id for a in daemon.state.of(Ask) if a.lane == lane_id)
        daemon.submit("task", ask_id, {"brief": f"running on {lane_id}", "role": "builder"})
        await drain(daemon)
        t_run = next(t.id for t in daemon.state.of(Task) if t.lane == lane_id)
        r_run = next(r.id for r in daemon.state.live(Run) if r.about == t_run)
        daemon.submit("task", ask_id, {"brief": f"queued on {lane_id}", "role": "builder"})
        await drain(daemon)
        t_queue = next(t.id for t in daemon.state.of(Task) if t.lane == lane_id and t.id != t_run)
        daemon.submit("task", ask_id, {"brief": f"blocked on {lane_id}", "role": "builder", "after": [t_run]})
        await drain(daemon)
        t_block = next(t.id for t in daemon.state.of(Task) if t.lane == lane_id and t.id not in (t_run, t_queue))
        lanes[lane_id] = (r_run, t_queue, t_block)

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            text, is_error = await call_tool("show", {"subject": "lane-a", "budget": 1500})
    finally:
        await close_daemon(daemon)

    assert not is_error
    assert len(text) <= 1500
    run_a, queue_a, block_a = lanes["lane-a"]
    run_b, queue_b, block_b = lanes["lane-b"]
    assert f"Running: {run_a}" in text
    assert f"Queued: {queue_a}" in text
    assert f"Blocked: {block_a}" in text
    for other in ("lane-b", run_b, queue_b, block_b):
        assert other not in text


@pytest.mark.anyio
async def test_show_on_finished_task_returns_outcome_and_result_within_budget_and_fields_widens_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    daemon = Daemon(Log(tmp_path / "log.db"), {"run.start": started, "title": titled}, now=lambda: 1_700_000_000.0)
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    daemon.submit("lane.asked", "lane-a", {"text": "finish tasks"})
    await drain(daemon)
    ask_id = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-a")

    short_result = "short-finding-" + ("a" * 86)
    long_result = "".join(f"[{i:05d}]" for i in range(15_000))[:100_000]
    assert len(short_result) == 100 and len(long_result) == 100_000

    tasks: list[str] = []
    for label, result_text in (("short task", short_result), ("long task", long_result)):
        daemon.submit("task", ask_id, {"brief": label, "role": "research"})
        await drain(daemon)
        task_id = next(t.id for t in daemon.state.of(Task) if t.id not in tasks)
        run_id = next(r.id for r in daemon.state.live(Run) if r.about == task_id)
        daemon.submit("run.ended", run_id, {"outcome": "ok", "result": result_text, "dollars": 0.25})
        await drain(daemon)
        tasks.append(task_id)

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            short_out, err_short = await call_tool("show", {"subject": tasks[0]})
            long_out, err_long = await call_tool("show", {"subject": tasks[1]})
            field_out, err_field = await call_tool("show", {"subject": tasks[1], "fields": ["result"]})
            tiny_out, err_tiny = await call_tool("show", {"subject": tasks[1], "budget": 1})
    finally:
        await close_daemon(daemon)

    assert not err_short and not err_long and not err_field and not err_tiny
    assert 0 < len(tiny_out) <= 200
    assert len(short_out) <= mcp.DEFAULT_BUDGET
    assert "outcome: ok" in short_out and short_result in short_out

    assert len(long_out) <= mcp.DEFAULT_BUDGET and len(field_out) <= mcp.DEFAULT_BUDGET
    assert "outcome: ok" in long_out and "[00000]" in long_out and "…+" in long_out
    default_line = next(line for line in long_out.splitlines() if line.startswith("result: "))
    field_line = next(line for line in field_out.splitlines() if line.startswith("result: "))
    assert len(field_line) > len(default_line)


@pytest.mark.anyio
async def test_show_on_change_with_workflow_runs_returns_pr_details_within_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_000.0)
    pr_id = "yasyf/cc-unichat#785"
    change = Change(
        id=pr_id,
        wait=OWNER,
        repo="yasyf/cc-unichat",
        number=785,
        ask="ask-1",
        lane="lane-a",
        head="4219bc088aafe9b27132cad74b77c52ecf20dddf",
        active=1_700_000_000.0,
        title="Decision pages: require a card visual or reason",
        body="Summary.\n\n" + ("Detail paragraph. " * 200),
        status="open",
        base="main",
        branch="decision-pages",
        files=("cc_unichat/pages.py",),
        comments=("Review note.\n\n## Details\n\nLong body.",),
        checks={"CI / test": "failure", "CI / lint": "success"},
        runs={"9001": "CI"},
        check_at={"CI / test": 1_700_000_000.0},
        heard=frozenset({"guid-1"}),
    )
    daemon.state = daemon.state.put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=OWNER, words="land #785", source="C1/1", lane="lane-a"),
        change,
    )
    daemon.log.persist(State(), daemon.state, {}, full=True)

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            out, err = await call_tool("show", {"subject": pr_id, "budget": 1500})
            narrow, err_narrow = await call_tool("show", {"subject": pr_id, "fields": ["checks", "runs"]})
    finally:
        await close_daemon(daemon)

    assert not err and not err_narrow
    assert len(out) <= 1500
    assert "https://github.com/yasyf/cc-unichat/pull/785" in out
    assert '"CI / test":"failure"' in out and '"9001":"CI"' in out
    assert narrow == 'checks: {"CI / test":"failure","CI / lint":"success"}\nruns: {"9001":"CI"}'


@pytest.mark.anyio
async def test_log_filters_by_kind_keeps_newest_within_budget_at_5_and_500_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_000.0)
    daemon.submit("ruling", "lane-a", {"words": "unrelated", "source": "ask-0"})
    for n in range(1, 6):
        daemon.submit("reacted", "lane-a", {"note": f"ev-{n}"})

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            five_out, err_five = await call_tool("log", {"kind": "reacted", "limit": 500, "budget": 1200})
            for n in range(6, 501):
                daemon.submit("reacted", "lane-a", {"note": f"ev-{n}"})
            many_out, err_many = await call_tool("log", {"kind": "reacted", "limit": 500, "budget": 1200})
    finally:
        await close_daemon(daemon)

    assert not err_five and not err_many
    assert len(five_out) <= 1200 and len(many_out) <= 1200
    five_lines = five_out.splitlines()
    assert len(five_lines) == 5
    assert all(f"ev-{n}" in line for n, line in enumerate(five_lines, 1))
    assert "ruling" not in five_out and "unrelated" not in five_out

    many_lines = many_out.splitlines()
    assert "earlier" in many_lines[0]
    assert "ev-500" in many_lines[-1]
    assert "ev-1" not in many_out and "ruling" not in many_out


@pytest.mark.anyio
async def test_write_tool_appends_event_and_daemon_refusal_returns_error_with_refusal_words(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    daemon = Daemon(Log(tmp_path / "log.db"), {"run.start": started, "title": titled}, now=lambda: 1_700_000_000.0)
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    daemon.submit("lane.asked", "lane-a", {"text": "queue work"})
    await drain(daemon)
    ask_id = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-a")

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            ok_out, ok_err = await call_tool("task", {"ask": ask_id, "brief": "- dash-led brief", "role": "research"})
            bad_out, bad_err = await call_tool("task", {"ask": "lane-a", "brief": "wrong target"})
            await drain(daemon)
            events = daemon.log.events()
    finally:
        await close_daemon(daemon)

    assert not ok_err
    seq = json.loads(ok_out)["seq"]
    assert any(
        e.seq == seq and e.kind == "task" and e.subject == ask_id and e.data["brief"] == "- dash-led brief"
        for e in events
    )
    assert bad_err
    assert "lane-a is not an ask" in bad_out


@pytest.mark.anyio
async def test_answer_protocol_initialize_list_call_drive_check_and_notification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    daemon = Daemon(Log(tmp_path / "log.db"), {"run.start": started, "title": titled}, now=lambda: 1_700_000_000.0)
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    verbs = ("show", "log", "drive check", "stop-lane")

    init = mcp.answer(
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}}, verbs
    )
    assert init is not None and init["id"] == 1
    assert init["result"]["protocolVersion"] == "2025-03-26"
    assert init["result"]["capabilities"] == {"tools": {}}
    assert init["result"]["serverInfo"]["name"] == "ccu"
    assert "show" in init["result"]["instructions"] and "log" in init["result"]["instructions"]

    assert mcp.answer({"jsonrpc": "2.0", "method": "notifications/initialized"}, verbs) is None
    ping = mcp.answer({"jsonrpc": "2.0", "id": 2, "method": "ping"}, verbs)
    assert ping is not None and ping["result"] == {}
    unknown = mcp.answer({"jsonrpc": "2.0", "id": 3, "method": "nope"}, verbs)
    assert unknown is not None and unknown["error"]["code"] == -32601

    listed = mcp.answer({"jsonrpc": "2.0", "id": 4, "method": "tools/list"}, verbs)
    assert listed is not None
    tools = {t["name"]: t for t in listed["result"]["tools"]}
    assert list(tools) == ["show", "log", "drive_check", "stop-lane"]
    assert {"fields", "budget"} <= set(tools["show"]["inputSchema"]["properties"])
    assert "json" not in tools["show"]["inputSchema"]["properties"]
    assert tools["drive_check"]["inputSchema"]["properties"]["definition"]["type"] == "object"

    definition = {
        "deliverable": "Benchmark query plans and choose storage engine",
        "items": [
            {
                "id": "r1",
                "worker": "research",
                "brief": "Profile engine read path",
                "criteria": [{"text": "Cite measured latency"}],
            }
        ],
    }
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            text, is_error = await call_tool("drive_check", {"target": "lane-a", "definition": definition}, verbs)
    finally:
        await close_daemon(daemon)

    assert not is_error
    assert text.startswith("ok: 1 item, first-generation width 1")
