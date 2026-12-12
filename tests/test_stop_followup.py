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
from cc_unichat.model import Effect, Event, Run, State, Task
from cc_unichat.reduce import CHECKBACK_WHY, deliver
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
        "rm -rf / && Kill the 61 EC2 instances you launched.",
        "owner undid dec-7",
    ],
)
async def test_same_lane_coordinator_stop_is_not_suppressed_live_or_on_unread_rollover(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    # Start a live coordinator turn on lane-a.
    server.submit("lane.asked", "lane-a", {"text": "manage active spikes"})
    own_run = server.state["lane-a"].run
    assert own_run is not None and server.state[own_run].role == "owner"

    t_spike = f"task-{server.submit('task', 'ask-2', {'brief': 'launch benchmark spike', 'role': 'builder'}).seq}"
    tasks_before = {t.id for t in server.state.of(Task)}

    # Coordinator itself sends Stop (260/265 real Stops, incl. all ten Dec 8 explicit teardown reasons).
    ans = server.answer({"kind": "task.stopped", "subject": t_spike, "data": {"run": own_run, "why": reason}})
    stop_seq = ans["seq"]
    # Event delivery alone creates NO follow-up task.
    assert {t.id for t in server.state.of(Task)} == tasks_before
    assert not server.state[t_spike].open and server.state[t_spike].why == reason
    # Automatic guarantee: exact Stop event lands durably in live inbox + wakes if unread.
    assert stop_seq in server.state[own_run].inbox and stop_seq in server.state[own_run].wakes

    # A second distinct Stop with the same reason (or whitespace variant) is preserved, never suppressed.
    ans_dup = server.answer(
        {"kind": "task.stopped", "subject": t_spike, "data": {"run": own_run, "why": f"  {reason}  "}}
    )
    assert server.state[own_run].inbox == (stop_seq, ans_dup["seq"])
    assert {stop_seq, ans_dup["seq"]} <= server.state[own_run].wakes

    # Reading inbox delivers both safely-quoted Stop reasons and marks read.
    items = server.answer({"kind": "inbox", "subject": own_run, "data": {}})["items"]
    assert len(items) == 2 and all(i["kind"] == "task.stopped" for i in items)
    assert t_spike in items[0]["text"] and json.dumps(reason) in items[0]["text"]
    assert json.dumps(f"  {reason}  ") in items[1]["text"]
    assert server.answer({"kind": "inbox", "subject": own_run, "data": {}})["items"] == []
    # Because inbox was read, ending own_run does NOT wake an extra turn or duplicate delivery.
    server.submit("run.ended", own_run, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert server.state["lane-a"].held == ()

    # Clean exit without reading inbox and with NO unrelated future wake immediately wakes an actionable turn from idle.
    server.submit("lane.asked", "lane-a", {"text": "second spike turn"})
    owner1 = server.state["lane-a"].run
    assert owner1 is not None
    t_spike2 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch second spike', 'role': 'builder'}).seq}"
    ans2 = server.answer({"kind": "task.stopped", "subject": t_spike2, "data": {"run": owner1, "why": reason}})
    assert ans2["seq"] in server.state[owner1].inbox and ans2["seq"] in server.state[owner1].wakes

    server.submit("run.ended", owner1, {"outcome": "ok"})
    owner2 = server.state["lane-a"].run
    assert owner2 is not None and owner2 != owner1 and server.state[owner2].role == "owner"
    assert server.state[owner2].events == (ans2["seq"],)
    assert server.state[owner2].inbox == () and server.state[owner2].read == 0
    assert server.state["lane-a"].pending == () and server.state["lane-a"].held == ()
    eff2 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner2)
    evs2 = prompt_events(monkeypatch, db, server.state, eff2)
    stops2 = [e for e in evs2 if e["kind"] == "task.stopped" and e["subject"] == t_spike2]
    assert len(stops2) == 1
    assert stops2[0]["data"]["why"] == reason and stops2[0]["task"] == t_spike2
    assert stops2[0]["brief"] == "launch second spike"
    assert {t.id for t in server.state.of(Task)} == tasks_before | {t_spike2}

    # If the live coordinator fails/crashes before reading its Stop inbox item, retry also wakes ONCE with it.
    t_spike3 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch third spike', 'role': 'builder'}).seq}"
    ans3 = server.answer({"kind": "task.stopped", "subject": t_spike3, "data": {"run": owner2, "why": reason}})
    assert ans3["seq"] in server.state[owner2].inbox and ans3["seq"] in server.state[owner2].wakes
    server.submit("run.ended", owner2, {"outcome": "error"})
    owner3 = server.state["lane-a"].run
    assert owner3 is not None and owner3 != owner2 and server.state[owner3].role == "owner"
    eff3 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner3)
    evs3 = prompt_events(monkeypatch, db, server.state, eff3)
    stops3 = [e for e in evs3 if e["kind"] == "task.stopped" and e["subject"] == t_spike3]
    assert len(stops3) == 1 and stops3[0]["data"]["why"] == reason and stops3[0]["task"] == t_spike3

    server.submit("run.ended", owner3, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert server.state["lane-a"].held == ()
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_e2e_offline_same_lane_stop_to_queued_followup_vs_explanatory_stop_and_duplicate_linking(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End-to-end offline demonstration contrasting automatic guarantees vs coordinator judgment:
    - Automatic guarantee: Stop durably delivers exact reason + explicit `ccu task` instruction + linked open tasks;
      it NEVER guesses keywords, NEVER executes `why`, and NEVER creates a follow-up task by itself.
    - Coordinator judgment: an offline coordinator reading the delivered Stop queues a follow-up via `ccu task` only
      when `why` requests uncovered follow-up work, skips duplicates when `open_tasks` already links one, and queues
      nothing for purely explanatory Stops.
    """
    db = tmp_path / "log.db"
    server = make_daemon(db)

    def offline_coordinator_handle(
        owner_run: str,
        ask_id: str,
        why: str,
        open_tasks: list[dict[str, Any]],
        *,
        requests_followup: bool,
    ) -> str | None:
        if not requests_followup or any("tear down" in t["title"].lower() for t in open_tasks):
            return None
        queued = server.answer(
            {
                "kind": "task",
                "subject": ask_id,
                "data": {
                    "run": owner_run,
                    "role": "operator",
                    "brief": f"Tear down resources requested at stop: {json.dumps(why)}",
                },
            }
        )
        return f"task-{queued['seq']}"

    # 1. Actionable same-lane Stop -> unread rollover -> surviving coordinator queues actual follow-up via ccu task.
    server.submit("lane.asked", "lane-a", {"text": "coordinate ec2 spike"})
    owner1 = server.state["lane-a"].run
    assert owner1 is not None
    t_ec2 = f"task-{server.submit('task', 'ask-2', {'brief': 'run ec2 benchmark', 'role': 'builder'}).seq}"
    t_timer = f"task-{server.submit('task', 'ask-2', {'brief': 'check in later', 'at': 9_999_999_999.0}).seq}"
    assert server.state[t_timer].open

    teardown_why = "Kill the 61 EC2 instances you launched."
    stop_res = server.answer({"kind": "task.stopped", "subject": t_ec2, "data": {"run": owner1, "why": teardown_why}})
    assert "seq" in stop_res
    tasks_after_stop = {t.id for t in server.state.of(Task)}

    # owner1 exits cleanly (ok) without reading inbox and with no unrelated future wake -> surviving owner2 wakes.
    server.submit("run.ended", owner1, {"outcome": "ok"})
    owner2 = server.state["lane-a"].run
    assert owner2 is not None and owner2 != owner1
    assert server.state["lane-a"].held == ()
    eff2 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner2)
    [stop_ev] = [e for e in prompt_events(monkeypatch, db, server.state, eff2) if e["kind"] == "task.stopped"]
    assert stop_ev["data"]["why"] == teardown_why and stop_ev["task"] == t_ec2
    assert {t.id for t in server.state.of(Task)} == tasks_after_stop

    # Coordinator reads projection tasks + Stop event and queues a real follow-up task via existing ccu task path.
    open_now = [
        t for t in run.projection(server.state, "lane-a")["tasks"] if t["outcome"] is None and not t.get("wakes")
    ]
    followup_id = offline_coordinator_handle(
        owner2, server.state[stop_ev["task"]].ask, stop_ev["data"]["why"], open_now, requests_followup=True
    )
    assert followup_id is not None
    ft = server.state[followup_id]
    assert isinstance(ft, Task) and ft.open and ft.role == "operator" and ft.ask == "ask-2"
    assert any(r.about == followup_id and r.open for r in server.state.of(Run))

    # 2. Already-queued follow-up is visible in the lane projection to prevent duplicates.
    t_ec2_b = f"task-{server.submit('task', 'ask-2', {'brief': 'run second ec2 spike', 'role': 'builder'}).seq}"
    server.answer({"kind": "task.stopped", "subject": t_ec2_b, "data": {"run": owner2, "why": teardown_why}})
    open_b = [t for t in run.projection(server.state, "lane-a")["tasks"] if t["outcome"] is None and not t.get("wakes")]
    assert any(t["id"] == followup_id for t in open_b)
    assert all(t["id"] != t_timer for t in open_b)

    mail_b = server.answer({"kind": "inbox", "subject": owner2, "data": {}})["items"]
    assert len(mail_b) == 1 and t_ec2_b in mail_b[0]["text"] and json.dumps(teardown_why) in mail_b[0]["text"]
    # Coordinator sees followup_id already covers teardown -> queues NO duplicate task.
    assert offline_coordinator_handle(owner2, "ask-2", teardown_why, open_b, requests_followup=True) is None
    server.submit("run.ended", owner2, {"outcome": "ok"})
    assert server.state["lane-a"].run is None

    # Also verify unread rollover prompt + projection links already-queued work on clean exit of self-sent Stop.
    server.submit("lane.asked", "lane-a", {"text": "third ec2 turn"})
    owner3 = server.state["lane-a"].run
    assert owner3 is not None
    t_ec2_c = f"task-{server.submit('task', 'ask-2', {'brief': 'third spike', 'role': 'builder'}).seq}"
    server.answer({"kind": "task.stopped", "subject": t_ec2_c, "data": {"run": owner3, "why": teardown_why}})
    server.submit("run.ended", owner3, {"outcome": "ok"})
    owner4 = server.state["lane-a"].run
    assert owner4 is not None
    eff4 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner4)
    [stop_ev4] = [e for e in prompt_events(monkeypatch, db, server.state, eff4) if e["kind"] == "task.stopped"]
    assert stop_ev4["subject"] == t_ec2_c and stop_ev4["data"]["why"] == teardown_why
    open_4 = [t for t in run.projection(server.state, "lane-a")["tasks"] if t["outcome"] is None and not t.get("wakes")]
    assert any(t["id"] == followup_id for t in open_4)
    assert offline_coordinator_handle(owner4, "ask-2", teardown_why, open_4, requests_followup=True) is None
    server.submit("run.ended", owner4, {"outcome": "ok"})

    # 3. Contrast: purely explanatory Stops never create follow-up tasks (live or cold) and settle with zero new work.
    for reason in ("Superseded; the fix merged in #158.", "no longer needed", "Already merged"):
        server.submit("lane.asked", "lane-a", {"text": f"explanatory: {reason}"})
        live_owner = server.state["lane-a"].run
        assert live_owner is not None
        tid = f"task-{server.submit('task', 'ask-2', {'brief': f'work: {reason}', 'role': 'builder'}).seq}"
        before = {t.id for t in server.state.of(Task)}
        res = server.answer({"kind": "task.stopped", "subject": tid, "data": {"run": live_owner, "why": reason}})
        assert "seq" in res
        assert {t.id for t in server.state.of(Task)} == before
        inbox_items = server.answer({"kind": "inbox", "subject": live_owner, "data": {}})["items"]
        assert len(inbox_items) == 1 and json.dumps(reason) in inbox_items[0]["text"]
        # Coordinator judges reason purely explanatory -> queues NO task; inbox already read -> no extra wake.
        assert offline_coordinator_handle(live_owner, "ask-2", reason, [], requests_followup=False) is None
        server.submit("run.ended", live_owner, {"outcome": "ok"})
        assert {t.id for t in server.state.of(Task)} == before
        assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()

    # Internal judge:checkback suppression remains intact (no coordinator inbox/wake when other work is open).
    t_cb = f"task-{server.submit('task', 'ask-2', {'brief': 'redundant pr check', 'at': 9_999_999_999.0}).seq}"
    server.submit("judge.answered", t_cb, {"question": "checkback", "redundant": True})
    assert not server.state[t_cb].open and server.state[t_cb].why == CHECKBACK_WHY
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


@pytest.mark.parametrize(
    "reason",
    [
        "Kill the 61 EC2 instances you launched.",
        "Stop the instances and release the boxes.",
        "Archive the Cursor agent",
    ],
)
async def test_cold_lane_dashboard_operator_local_and_closed_ask_stops_wake_coordinator_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    dashboard = Web(server)
    t_keep = f"task-{server.submit('task', 'ask-2', {'brief': 'other open task', 'role': 'builder'}).seq}"
    t_web = f"task-{server.submit('task', 'ask-2', {'brief': 'launch benchmark spike', 'role': 'builder'}).seq}"
    tasks_before = {t.id for t in server.state.of(Task)}

    # Dashboard stop on cold lane wakes coordinator even though t_keep remains open on ask-2.
    code, raw = await dashboard.act({"action": f"stop:{t_web}", "value": reason}, allowed=True)
    assert code == 200
    assert "followup" not in json.loads(raw.split(b"\r\n\r\n", 1)[1])
    assert {t.id for t in server.state.of(Task)} == tasks_before
    owner1 = server.state["lane-a"].run
    assert owner1 is not None and server.state[owner1].role == "owner"
    eff1 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner1)
    [stop1] = [e for e in prompt_events(monkeypatch, db, server.state, eff1) if e["kind"] == "task.stopped"]
    assert stop1["data"]["why"] == reason and stop1["task"] == t_web
    assert any(t["id"] == t_keep for t in run.projection(server.state, "lane-a")["tasks"])

    # A second distinct dashboard stop (even whitespace-variant same reason) IS preserved to the live coordinator.
    code2, _ = await dashboard.act({"action": f"stop:{t_web}", "value": f" {reason} "}, allowed=True)
    assert code2 == 200
    assert server.state[owner1].inbox == (server.state.seq,) and server.state["lane-a"].pending == ()
    items1 = server.answer({"kind": "inbox", "subject": owner1, "data": {}})["items"]
    assert len(items1) == 1 and json.dumps(f" {reason} ") in items1[0]["text"]
    server.submit("run.ended", owner1, {"outcome": "ok"})
    assert server.state["lane-a"].run is None

    # Operator run stopping another task on cold lane wakes surviving coordinator, never the stopped task.
    t_op = f"task-{server.submit('task', 'ask-2', {'brief': 'manage boxes', 'role': 'operator'}).seq}"
    op_run = next(r.id for r in server.state.live(Run) if r.about == t_op)
    server.answer({"kind": "task.stopped", "subject": t_keep, "data": {"run": op_run, "why": reason}}, local=True)
    owner2 = server.state["lane-a"].run
    assert owner2 is not None and owner2 != op_run and server.state[owner2].role == "owner"

    # Local CLI stopping the operator task while owner2 is live lands in owner2 inbox once.
    ans_op = server.answer({"kind": "task.stopped", "subject": t_op, "data": {"why": reason}}, local=True)
    assert ans_op["seq"] in server.state[owner2].inbox
    items = server.answer({"kind": "inbox", "subject": owner2, "data": {}})["items"]
    assert len(items) == 1 and json.dumps(reason) in items[0]["text"]
    server.submit("run.ended", owner2, {"outcome": "ok"})
    assert server.state["lane-a"].run is None

    # Stopping a task under an already-closed ask wakes the cold lane with the exact Stop event and no stall.
    t_late = f"task-{server.submit('task', 'ask-2', {'brief': 'straggler', 'role': 'builder'}).seq}"
    server.submit(
        "say", "ask-2", {"doc": {"title": "Done", "blocks": [{"kind": "text", "text": "Done."}]}, "done": True}
    )
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/3.0"})
    assert not server.state["ask-2"].open
    closed_res = server.answer({"kind": "task.stopped", "subject": t_late, "data": {"why": reason}}, local=True)
    assert "seq" in closed_res
    owner3 = server.state["lane-a"].run
    assert owner3 is not None and server.state[owner3].role == "owner"
    eff3 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner3)
    [stop3] = [e for e in prompt_events(monkeypatch, db, server.state, eff3) if e["kind"] == "task.stopped"]
    assert stop3["data"]["why"] == reason and stop3["task"] == t_late
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_stop_exit_races_and_duplicate_late_stops(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)

    # Race A: run.ended wins first (closes task as ok, wakes owner_a), then late task.stopped arrives.
    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'cursor job', 'role': 'builder'}).seq}"
    r1 = next(r.id for r in server.state.live(Run) if r.about == t1)
    server.submit("run.ended", r1, {"outcome": "ok", "result": "finished"})
    owner_a = server.state["lane-a"].run
    assert owner_a is not None and not server.state[t1].open and server.state[t1].outcome == "ok"

    # A1: Same-coordinator late stops (even same reason) both land in inbox + wakes; read clears them.
    why = "Archive the Cursor agent"
    stop_res = server.answer({"kind": "task.stopped", "subject": t1, "data": {"run": owner_a, "why": why}}, local=True)
    stop_seq = stop_res["seq"]
    assert server.state[t1].outcome == "ok" and server.state[t1].why == why
    assert stop_seq in server.state[owner_a].inbox and stop_seq in server.state[owner_a].wakes
    dup_res = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"run": owner_a, "why": f"  {why}\n"}}, local=True
    )
    dup_seq = dup_res["seq"]
    assert server.state[owner_a].inbox == (stop_seq, dup_seq)
    inbox_a = server.answer({"kind": "inbox", "subject": owner_a, "data": {}})["items"]
    assert len(inbox_a) == 2 and json.dumps(why) in inbox_a[0]["text"]
    assert json.dumps(f"  {why}\n") in inbox_a[1]["text"]

    # A2: Unread same-coordinator and external late stops (incl. same-reason distinct Stop) roll over ONCE on ok exit.
    why_self = "Verify the Cursor agent is archived."
    self_res = server.answer(
        {"kind": "task.stopped", "subject": t1, "data": {"run": owner_a, "why": why_self}}, local=True
    )
    self_seq = self_res["seq"]
    why_ext = "Terminate leftover Cursor cloud VM."
    ext_res = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": why_ext}}, local=True)
    ext_seq = ext_res["seq"]
    ext_res2 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": f"  {why_ext}\n"}}, local=True)
    ext_seq2 = ext_res2["seq"]
    assert {self_seq, ext_seq, ext_seq2} <= server.state[owner_a].wakes
    assert server.state[owner_a].inbox == (stop_seq, dup_seq, self_seq, ext_seq, ext_seq2)

    server.submit("run.ended", owner_a, {"outcome": "ok"})
    owner_b = server.state["lane-a"].run
    assert owner_b is not None and owner_b != owner_a
    eff_b = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner_b)
    evs_b = prompt_events(monkeypatch, db, server.state, eff_b)
    assert [e["data"]["why"] for e in evs_b if e["kind"] == "task.stopped"] == [why_self, why_ext, f"  {why_ext}\n"]
    server.submit("run.ended", owner_b, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert server.state["lane-a"].held == ()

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
    assert server.state[owner_c].inbox == () and server.state["lane-a"].run == owner_c
    await close_daemon(server)


async def test_restart_and_replay_preserve_stop_delivery_unread_inbox_and_deduplication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    server.log.db.execute("delete from outbox")
    server.log.db.commit()

    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'box spike', 'role': 'builder'}).seq}"
    why1 = "Stop the instances and release the boxes."
    res1 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": why1}}, local=True)
    owner1 = server.state["lane-a"].run
    assert owner1 is not None

    # External Stop (res2) and same-coordinator Stop (res3) arrive while owner1 is live and unread before restart.
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'cursor spike', 'role': 'builder'}).seq}"
    why2 = "Archive the Cursor agent"
    res2 = server.answer({"kind": "task.stopped", "subject": t2, "data": {"why": why2}}, local=True)
    t3 = f"task-{server.submit('task', 'ask-2', {'brief': 'ec2 spike', 'role': 'builder'}).seq}"
    why3 = "Kill the 61 EC2 instances you launched."
    res3 = server.answer({"kind": "task.stopped", "subject": t3, "data": {"run": owner1, "why": why3}}, local=True)
    assert server.state[owner1].inbox == (res2["seq"], res3["seq"])
    assert {res2["seq"], res3["seq"]} <= server.state[owner1].wakes
    await close_daemon(server)

    # Restart: both incremental replay and full rebuild preserve state, outbox, launch events, and unread inbox/wakes.
    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert reloaded["lane-a"].run == owner1
        assert reloaded[t1].why == why1 and reloaded[t2].why == why2 and reloaded[t3].why == why3
        assert reloaded[owner1].events == (res1["seq"],)
        assert reloaded[owner1].inbox == (res2["seq"], res3["seq"])
        assert {res2["seq"], res3["seq"]} <= reloaded[owner1].wakes
        assert dangling(reloaded) == [] and stalled(reloaded) == []

    seen_starts: list[dict[str, Any]] = []

    async def fake_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        seen_starts.append(dict(effect.data))
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    execs = {
        k: noop_exec for k in ("run.stop", "run.follow", "run.check", "judge", "publish", "react", "status", "title")
    }
    restarted = Daemon(Log(db), execs | {"run.start": fake_start})
    # Exact same event seq dedupes on deliver; distinct Stops after restart (even with same reason) are preserved.
    same_ev = Event(res2["seq"], 0.0, "task.stopped", t2, {"why": why2})
    assert deliver(restarted.state, "lane-a", same_ev, live=True)[owner1].inbox == (res2["seq"], res3["seq"])
    launch_ev = Event(res1["seq"], 0.0, "task.stopped", t1, {"why": why1})
    assert deliver(restarted.state, "lane-a", launch_ev, live=True)[owner1].inbox == (res2["seq"], res3["seq"])
    res4 = restarted.answer({"kind": "task.stopped", "subject": t3, "data": {"run": owner1, "why": why3}}, local=True)
    assert restarted.state[owner1].inbox == (res2["seq"], res3["seq"], res4["seq"])

    # Resume runs pending outbox (owner1 gets res1); owner1 ends unread -> owner2 wakes ONCE with res2 + res3 + res4.
    restarted.resume()
    while pending := [t for t in restarted.running if not t.done()]:
        await asyncio.gather(*pending)
    owner_events = [d["events"] for d in seen_starts if d.get("role") == "owner"]
    assert owner_events == [[res1["seq"]], [res2["seq"], res3["seq"], res4["seq"]]]
    await close_daemon(restarted)


async def test_cli_stop_has_explicit_task_guidance_no_extra_flags_and_parent_reply_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    # Point-of-use help and usage() both explicitly name `ccu task` and warn that WHY is never read by the stopped run.
    help_res = runner.invoke(main, ["stop", "--help"])
    assert help_res.exit_code == 0 and "ccu task" in help_res.output and "without reading WHY" in help_res.output
    stop_usage = next(line for line in cli.usage().splitlines() if line.startswith("ccu stop "))
    assert "ccu task" in stop_usage and "without reading WHY" in stop_usage

    # Only `TASK WHY` are accepted; unnecessary flags (--followup, --role, --repo) do not exist.
    ok = runner.invoke(main, ["stop", "task-1", "Kill the 61 EC2 instances you launched."])
    assert ok.exit_code == 0 and sent[-1] == (
        "task.stopped",
        "task-1",
        {"why": "Kill the 61 EC2 instances you launched."},
    )
    for flag in ("--followup", "--role", "--repo"):
        bad = runner.invoke(main, ["stop", "task-1", "stopping", flag, "x"])
        assert bad.exit_code != 0

    # Parent reply (`role == "parent"`) keeps its original `{"seq": ...}` response and omits worker stop_context.
    db = tmp_path / "log.db"
    server = make_daemon(db)
    server.submit("lane.asked", "lane-child", {"text": "subtask", "parent": "ask-2"})
    child_ask = f"ask-{server.state.seq}"
    p_task = f"task-{server.submit('task', child_ask, {'brief': 'keep legacy?', 'role': 'parent'}).seq}"
    server.submit("run.ended", server.state["lane-child"].run, {"outcome": "ok"})
    reply = server.answer({"kind": "task.stopped", "subject": p_task, "data": {"why": "Keep it"}}, local=True)
    assert reply == {"seq": server.state.seq}
    assert server.state[p_task].outcome == "answered"
    child_owner = server.state["lane-child"].run
    assert child_owner is not None
    eff = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == child_owner)
    [ev] = [e for e in prompt_events(monkeypatch, db, server.state, eff) if e["kind"] == "task.stopped"]
    assert "instruction" not in ev and ev["data"]["why"] == "Keep it"
    await close_daemon(server)


async def test_ten_same_coordinator_stops_deliver_exact_reasons_unread_and_acknowledged_undo_stays_quiet(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    reasons = [
        "Kill the 61 EC2 instances you launched.",
        "Stop the instances and release the boxes.",
        "Archive the Cursor agent",
        "Terminate the EC2 benchmark fleet and verify zero running instances.",
        "Tear down the temporary VPC and EBS volumes.",
        "Delete the staging S3 scratch prefix before exiting.",
        "Release the borrowed remote builder host.",
        "Cancel the queued deploy workflow and verify it stopped.",
        "Shut down the GPU spot workers you started.",
        "Clean up the temporary IAM role and test bucket.",
    ]
    assert len(reasons) == 10
    for idx, reason in enumerate(reasons):
        # Acknowledged read in-turn: delivers exact reason and does NOT re-wake on clean ok exit.
        server.submit("lane.asked", "lane-a", {"text": f"ack turn {idx}"})
        owner = server.state["lane-a"].run
        assert owner is not None
        tid = f"task-{server.submit('task', 'ask-2', {'brief': f'worker {idx}', 'role': 'builder'}).seq}"
        before = {t.id for t in server.state.of(Task)}
        ans = server.answer({"kind": "task.stopped", "subject": tid, "data": {"run": owner, "why": reason}})
        assert "seq" in ans
        assert {t.id for t in server.state.of(Task)} == before
        assert ans["seq"] in server.state[owner].inbox and ans["seq"] in server.state[owner].wakes
        items = server.answer({"kind": "inbox", "subject": owner, "data": {}})["items"]
        assert len(items) == 1 and tid in items[0]["text"] and json.dumps(reason) in items[0]["text"]
        server.submit("run.ended", owner, {"outcome": "ok"})
        assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
        assert server.state["lane-a"].held == ()

        # Unread self-sent Stop + clean ok exit with NO unrelated future wake -> wakes actionable turn from idle.
        server.submit("lane.asked", "lane-a", {"text": f"unread turn {idx}"})
        owner1 = server.state["lane-a"].run
        assert owner1 is not None
        tid2 = f"task-{server.submit('task', 'ask-2', {'brief': f'unread worker {idx}', 'role': 'builder'}).seq}"
        before2 = {t.id for t in server.state.of(Task)}
        server.answer({"kind": "task.stopped", "subject": tid2, "data": {"run": owner1, "why": reason}})
        server.submit("run.ended", owner1, {"outcome": "ok"})
        owner2 = server.state["lane-a"].run
        assert owner2 is not None and owner2 != owner1 and server.state[owner2].role == "owner"
        assert server.state["lane-a"].held == ()
        eff2 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner2)
        [ev] = [e for e in prompt_events(monkeypatch, db, server.state, eff2) if e["kind"] == "task.stopped"]
        assert ev["subject"] == tid2 and ev["data"]["why"] == reason and ev["brief"] == f"unread worker {idx}"
        assert {t.id for t in server.state.of(Task)} == before2
        server.submit("run.ended", owner2, {"outcome": "ok"})
        assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()

    # Decision undo flow: when the coordinator acknowledges inbox (matching PostToolUse run_inbox), undo stays quiet.
    doc = {
        "title": "Launch spike?",
        "blocks": [
            {"kind": "text", "text": "Ready."},
            {"kind": "options", "options": [{"label": "Hold"}, {"label": "Launch"}]},
        ],
    }
    dec_id = f"dec-{server.submit('decide', 'ask-2', {'doc': doc}).seq}"
    server.submit("decision.answered", dec_id, {"answer": "Launch"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    t_undo = f"task-{server.submit('task', 'ask-2', {'brief': 'merge pr', 'role': 'builder'}).seq}"
    server.submit("decision.undone", dec_id, {})
    undo_owner = server.state["lane-a"].run
    assert undo_owner is not None
    tasks_before_undo = {t.id for t in server.state.of(Task)}
    server.answer(
        {"kind": "task.stopped", "subject": t_undo, "data": {"run": undo_owner, "why": f"owner undid {dec_id}"}}
    )
    undo_mail = server.answer({"kind": "inbox", "subject": undo_owner, "data": {}})["items"]
    assert len(undo_mail) == 1 and f"owner undid {dec_id}" in undo_mail[0]["text"]
    server.submit("run.ended", undo_owner, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert server.state["lane-a"].held == ()
    assert {t.id for t in server.state.of(Task)} == tasks_before_undo

    # Conversely, an unread teardown Stop during a decision.undone turn still wakes an actionable turn from idle.
    server.submit("decision.answered", dec_id, {"answer": "Launch"})
    server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    t_ec2 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch 61 ec2', 'role': 'builder'}).seq}"
    server.submit("decision.undone", dec_id, {})
    undo_owner2 = server.state["lane-a"].run
    assert undo_owner2 is not None
    teardown = "Kill the 61 EC2 instances you launched."
    server.answer({"kind": "task.stopped", "subject": t_ec2, "data": {"run": undo_owner2, "why": teardown}})
    server.submit("run.ended", undo_owner2, {"outcome": "ok"})
    followup_owner = server.state["lane-a"].run
    assert followup_owner is not None and followup_owner != undo_owner2
    assert server.state["lane-a"].held == ()
    eff_f = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == followup_owner)
    [ev_f] = [e for e in prompt_events(monkeypatch, db, server.state, eff_f) if e["kind"] == "task.stopped"]
    assert ev_f["subject"] == t_ec2 and ev_f["data"]["why"] == teardown
    server.submit("run.ended", followup_owner, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


@pytest.mark.parametrize("mode", ["no_coordinator", "sender_exit"])
async def test_incident_shaped_failed_launches_preserve_stops_and_held_events_across_retries_and_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Synthetic incident-shaped test (Stop seqs 37503..37545):
    - Launch events are preserved on Run.events without polluting Run.inbox/read/wakes.
    - Held events (e.g. non-waking advice notes) survive alongside Stop events through failed launches.
    - 1st failed launch (unstarted) retries once with the exact original launch events (not run.ended).
    - 2nd failed launch (unstarted) stops retrying (bounded retries), tallies turn.failed, and holds unread events.
    - Eventual recovery wake delivers all preserved Stops + held events + the recovery wake cleanly.
    """
    db = tmp_path / "log.db"
    server = make_daemon(db)
    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch 61 ec2 instances', 'role': 'builder'}).seq}"
    t2 = f"task-{server.submit('task', 'ask-2', {'brief': 'launch backup spike', 'role': 'builder'}).seq}"
    # Seed a non-waking held note on lane-a and advance event seq to 37502 (incident Stop range 37503..37545).
    post_id = f"post-{server.submit('say', 'ask-2', {'doc': {'blocks': [{'kind': 'text', 'text': 'Running.'}]}}).seq}"
    server.submit("judge.answered", post_id, {"question": "advice", "note": "Keep cleanup visible."})
    held_seq = server.state.seq
    assert server.state["lane-a"].held == (held_seq,) and server.state["lane-a"].run is None

    server.log.db.execute("insert into events values(37502, 0.0, 'transport.heard', 'slack', '{}')")
    server.log.db.commit()

    same_why = "Kill the 61 EC2 instances you launched."
    if mode == "no_coordinator":
        # Cold lane: first Stop (seq 37503) launches attempt1; second distinct same-reason Stop lands in inbox.
        s1 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": same_why}}, local=True)["seq"]
        assert s1 == 37503
        attempt1 = server.state["lane-a"].run
        assert attempt1 is not None
        assert server.state[attempt1].events == (held_seq, s1)
        assert server.state[attempt1].asks == frozenset({"ask-2"})
        assert server.state[attempt1].inbox == () and server.state[attempt1].read == 0
        assert server.state[attempt1].wakes == frozenset()
        s2 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": same_why}}, local=True)["seq"]
        s3 = server.answer({"kind": "task.stopped", "subject": t2, "data": {"why": same_why}}, local=True)["seq"]
        assert server.state[attempt1].inbox == (s2, s3) and server.state[attempt1].wakes == {s2, s3}
        expected = [held_seq, s1, s2, s3]
    else:
        # Sender exit: live coordinator sends distinct same-reason Stops + exits cleanly unread -> launches attempt1.
        server.submit("lane.asked", "lane-a", {"text": "manage active spikes"})
        sender = server.state["lane-a"].run
        assert sender is not None
        # Add a non-waking held note to sender's unread inbox as well.
        server.submit("judge.answered", post_id, {"question": "advice", "note": "Track instances."})
        held_seq = server.state.seq
        s1 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"run": sender, "why": same_why}})["seq"]
        s2 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"run": sender, "why": same_why}})["seq"]
        s3 = server.answer({"kind": "task.stopped", "subject": t2, "data": {"run": sender, "why": same_why}})["seq"]
        assert 37503 <= s1 < s2 < s3 <= 37545
        server.submit("run.ended", sender, {"outcome": "ok"})
        attempt1 = server.state["lane-a"].run
        assert attempt1 is not None and attempt1 != sender
        assert server.state[attempt1].events == (held_seq, s1, s2, s3)
        assert server.state[attempt1].asks == frozenset()
        assert server.state[attempt1].inbox == () and server.state[attempt1].read == 0
        assert server.state[attempt1].wakes == frozenset()
        expected = [held_seq, s1, s2, s3]

    # 1st failed launch (unstarted): retries ONCE with all original launch + inbox events (no run.ended noise).
    server.submit("run.ended", attempt1, {"outcome": "unstarted", "result": "RuntimeError: launch failed #1"})
    attempt2 = server.state["lane-a"].run
    assert attempt2 is not None and attempt2 != attempt1 and server.state.defects == {}
    assert server.state[attempt2].events == tuple(expected)
    assert server.state[attempt2].inbox == () and server.state[attempt2].read == 0
    assert server.state["lane-a"].held == () and server.state["lane-a"].pending == ()
    eff2 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == attempt2)
    assert eff2.data["events"] == expected
    evs2 = prompt_events(monkeypatch, db, server.state, eff2)
    assert [e["seq"] for e in evs2 if e["kind"] == "task.stopped"] == [s1, s2, s3]
    assert [e["seq"] for e in evs2 if e["kind"] == "judge.answered"] == [held_seq]

    # 2nd failed launch (unstarted): bounded retries stop, turn.failed tallied, ALL unread events preserved in held.
    server.submit("run.ended", attempt2, {"outcome": "unstarted", "result": "RuntimeError: launch failed #2"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].pending == ()
    assert server.state.defects == {"turn.failed": 1}
    assert server.state["lane-a"].held == tuple(expected)

    # Eventual recovery: next wake carries every preserved Stop + held event + the recovery wake cleanly.
    wake_seq = server.submit("lane.asked", "lane-a", {"text": "coordinator back online"}).seq
    recovered = server.state["lane-a"].run
    assert recovered is not None and recovered not in (attempt1, attempt2)
    assert server.state["lane-a"].held == () and server.state["lane-a"].pending == ()
    assert server.state[recovered].events == (*expected, wake_seq)
    assert server.state[recovered].inbox == () and server.state[recovered].read == 0
    eff_rec = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == recovered)
    evs_rec = prompt_events(monkeypatch, db, server.state, eff_rec)
    assert [e["seq"] for e in evs_rec if e["kind"] == "task.stopped"] == [s1, s2, s3]
    assert [e["seq"] for e in evs_rec if e["kind"] == "judge.answered"] == [held_seq]
    assert any(e["seq"] == wake_seq and e["kind"] == "lane.asked" for e in evs_rec)

    server.submit("run.ended", recovered, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].held == ()
    assert server.state["lane-a"].pending == ()
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_failed_launch_preserves_1_of_10_and_10_of_10_stops_and_silent_unstarted_after_started(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    same_why = "Kill the 61 EC2 instances you launched."

    # Case 1 (1/10): Single Stop on cold lane, launch fails twice, then recovers without losing the Stop.
    t_single = f"task-{server.submit('task', 'ask-2', {'brief': 'single spike', 'role': 'builder'}).seq}"
    s_only = server.answer({"kind": "task.stopped", "subject": t_single, "data": {"why": same_why}}, local=True)["seq"]
    r1 = server.state["lane-a"].run
    assert r1 is not None and server.state[r1].events == (s_only,) and server.state[r1].inbox == ()
    server.submit("run.ended", r1, {"outcome": "unstarted"})
    r2 = server.state["lane-a"].run
    assert r2 is not None and r2 != r1 and server.state[r2].events == (s_only,)
    eff2 = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == r2)
    assert eff2.data["events"] == [s_only]
    server.submit("run.ended", r2, {"outcome": "unstarted"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].held == (s_only,)
    assert server.state.defects == {"turn.failed": 1}
    wake1 = server.submit("lane.asked", "lane-a", {"text": "recover single"}).seq
    r3 = server.state["lane-a"].run
    assert r3 is not None and server.state[r3].events == (s_only, wake1)
    server.submit("run.ended", r3, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].held == ()

    # Case 2 (10/10 + silent unstarted after run.started advanced read): all 10 distinct Stops survive.
    t_ten = f"task-{server.submit('task', 'ask-2', {'brief': 'ten stop spike', 'role': 'builder'}).seq}"
    stop_seqs = [
        server.answer({"kind": "task.stopped", "subject": t_ten, "data": {"why": same_why}}, local=True)["seq"]
        for _ in range(10)
    ]
    assert len(set(stop_seqs)) == 10
    first = server.state["lane-a"].run
    assert first is not None and server.state[first].events == (stop_seqs[0],)
    assert server.state[first].inbox == tuple(stop_seqs[1:])
    # Simulate run.start returning run.started with read=len(inbox) before process dies silently (unstarted).
    server.submit("run.started", first, {"stream": "/s/first.jsonl", "pid": 99, "host": "local", "read": 9})
    assert server.state[first].read == 9
    server.submit("run.ended", first, {"outcome": "unstarted", "result": "unstarted: silent exit"})
    retry = server.state["lane-a"].run
    assert retry is not None and retry != first
    assert server.state[retry].events == tuple(stop_seqs)
    assert server.state[retry].inbox == () and server.state[retry].read == 0
    eff_retry = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == retry)
    evs_retry = prompt_events(monkeypatch, db, server.state, eff_retry)
    assert [e["seq"] for e in evs_retry if e["kind"] == "task.stopped"] == stop_seqs
    server.submit("run.ended", retry, {"outcome": "ok"})
    assert server.state["lane-a"].run is None and server.state["lane-a"].held == ()
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_exact_event_seq_dedupe_across_events_inbox_pending_and_held_and_legacy_run_reload(
    tmp_path: Path,
) -> None:
    db = tmp_path / "log.db"
    server = make_daemon(db)
    t1 = f"task-{server.submit('task', 'ask-2', {'brief': 'dedupe check', 'role': 'builder'}).seq}"
    why = "Kill the 61 EC2 instances you launched."
    s1 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": why}}, local=True)["seq"]
    s2 = server.answer({"kind": "task.stopped", "subject": t1, "data": {"why": why}}, local=True)["seq"]
    assert s1 != s2
    live_run = server.state["lane-a"].run
    assert live_run is not None
    assert server.state[live_run].events == (s1,) and server.state[live_run].inbox == (s2,)

    # Exact same event seq dedupes against run.events and run.inbox; waking pending/held also dedupe by seq.
    ev1 = Event(s1, 0.0, "task.stopped", t1, {"why": why})
    ev2 = Event(s2, 0.0, "task.stopped", t1, {"why": why})
    st = deliver(server.state, "lane-a", ev1, live=True)
    assert st[live_run].inbox == (s2,) and s1 not in st[live_run].wakes
    st = deliver(st, "lane-a", ev2, live=True)
    assert st[live_run].inbox == (s2,)
    st = deliver(st, "lane-a", ev1, wake=True, live=False)
    st = deliver(st, "lane-a", ev1, wake=True, live=False)
    assert st["lane-a"].pending == (s1,)
    st = deliver(st, "lane-a", ev1, wake=False, live=False)
    assert st["lane-a"].held == ()

    # Backward compatibility: a persisted Run row saved before `events` existed loads with events=().
    await close_daemon(server)
    log = Log(db)
    raw = json.loads(log.db.execute("select data from subjects where id = ?", (live_run,)).fetchone()[0])
    raw.pop("events", None)
    log.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw), live_run))
    log.db.commit()
    reloaded = log.replay()
    assert reloaded[live_run].events == () and reloaded[live_run].inbox == (s2,)
    log.db.close()
