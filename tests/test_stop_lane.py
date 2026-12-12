from __future__ import annotations

import asyncio
import errno
import json
from pathlib import Path
from random import Random
from typing import Any

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, hosts, marks, pages, reduce, run, web
from cc_unichat.changes import REPOS, Approval, Change, Repo
from cc_unichat.curate import Curation
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.hosts import CURSOR, META
from cc_unichat.log import Log
from cc_unichat.model import (
    OWNER,
    Ask,
    Decision,
    Effect,
    Event,
    Lane,
    Post,
    Record,
    Ruling,
    Run,
    State,
    Task,
    Wait,
    until,
)
from cc_unichat.reduce import MAIN
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_cursor import configure
from tests.test_reduce import ASKED, Story
from tests.test_run import fakes
from tests.walk import CEILINGS, closed, moves, spending

pytestmark = pytest.mark.anyio
_ = fakes


def _noop_executors(**overrides: Any) -> dict[str, Any]:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    return (
        dict.fromkeys(
            "react judge publish title rewrite status run.start run.follow run.stop run.check "
            "host.release operator.tell change.read change.grade enqueue withdraw".split(),
            noop,
        )
        | overrides
    )


async def _close(d: Daemon) -> None:
    if d.timer:
        d.timer.cancel()
    for t in list(d.running):
        t.cancel()
    if d.running:
        await asyncio.gather(*list(d.running), return_exceptions=True)
    d.log.db.close()


async def test_stop_lane_blocks_work_returns_seq_and_cleanup_only_and_preserves_170(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "log.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
        d.submit("owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "run drive", "channel": "C1"})
        d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
        owner_run = d.state["lane-a"].run
        assert owner_run is not None
        d.submit("run.started", owner_run, {"host": "local", "stream": "/s/owner.jsonl", "pid": 101})

        d.submit("task", "ask-2", {"brief": "research aws usage", "role": "research"})
        research_run = next(r.id for r in d.state.live(Run) if r.role == "research")
        d.submit("run.started", research_run, {"host": "local", "stream": "/s/res.jsonl", "pid": 102})

        d.submit("task", "ask-2", {"brief": "remote build", "role": "builder"})
        builder_run = next(r.id for r in d.state.live(Run) if r.role == "builder")
        d.submit("run.started", builder_run, {"host": "bx_1", "workspace": "w-1", "stream": "/s/bld.jsonl", "pid": 103})

        d.submit("task", "ask-2", {"brief": "queued remote build", "role": "builder"})
        queued_task = next(t.id for t in d.state.live(Task) if t.brief == "queued remote build")
        d.submit("task", "ask-2", {"brief": "check back later", "at": 5000.0})
        checkback_task = next(t.id for t in d.state.live(Task) if t.brief == "check back later")
        d.state = d.state.put(Curation(id="curate-lane-a", wait=Wait(deadline=2500.0), lane="lane-a"))

        d.submit("decide", "ask-2", {"doc": ASKED})
        open_dec = next(x.id for x in d.state.live(Decision) if x.lane == "lane-a")
        open_post = next(p.id for p in d.state.of(Post) if p.about == open_dec)
        d.submit("post.published", open_post, {"ref": "https://acme.slack.com/archives/C1/p20"})

        d.submit("decide", "ask-2", {"doc": ASKED})
        answered_dec = next(x.id for x in d.state.live(Decision) if x.lane == "lane-a" and x.id != open_dec)
        ans_post = next(p.id for p in d.state.of(Post) if p.about == answered_dec)
        d.submit("post.published", ans_post, {"ref": "https://acme.slack.com/archives/C1/p21"})
        d.submit("decision.answered", answered_dec, {"answer": "Merge"})
        assert d.state[f"undo-{answered_dec}"].open

        d.submit("ruling", "lane-a", {"words": "Never drop cleanup ownership", "source": "ask-2"})
        ruling_id = next(r.id for r in d.state.of(Ruling))
        rec = Record(
            id="proj/RL001", wait=None, kind="ruling", path="p/RL001.md", title="Keep", status="open", lane="lane-a"
        )
        chg_idle = Change(
            id="o/r#1",
            wait=OWNER,
            repo="o/r",
            number=1,
            ask="ask-2",
            lane="lane-a",
            head="abc1234",
            active=1000.0,
            approval="o/r#1@abc1234",
        )
        chg_queued = Change(
            id="o/r#2",
            wait=OWNER,
            repo="o/r",
            number=2,
            ask="ask-2",
            lane="lane-a",
            head="def5678",
            active=1000.0,
            queued="def5678",
        )
        app = Approval(id="o/r#1@abc1234", wait=OWNER, ask="ask-2", lane="lane-a", doc=ASKED, change="o/r#1")
        d.state = d.state.put(rec, chg_idle, chg_queued, app)

        d.log.db.execute("delete from outbox")
        reply = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "operator halted drive"}})
        assert set(reply) == {"seq", "cleanup"}
        ctask_id = reply["cleanup"]
        assert ctask_id and d.state[ctask_id].open and d.state[ctask_id].lane == MAIN
        assert d.state[ctask_id].role == "operator" and d.state[ctask_id].needs["cleanup_for"] == "lane-a"
        assert d.state[ctask_id].needs["external_cloud"] == "unknown"
        assert "external cloud" in d.state[ctask_id].brief.lower() and "unknown" in d.state[ctask_id].brief.lower()

        assert not d.state[queued_task].open and d.state[queued_task].outcome == "stopped"
        assert not d.state[checkback_task].open and d.state[checkback_task].outcome == "stopped"
        assert not d.state["curate-lane-a"].open
        assert not d.state[open_dec].open and d.state[open_dec].closed == "lane stopped: operator halted drive"
        assert not d.state["o/r#1@abc1234"].open
        assert d.state[answered_dec].answer == "Merge" and d.state[answered_dec].closed is None
        assert not d.state[f"undo-{answered_dec}"].open
        # #170 decision_cards syncs the answered card post on Undo close (no live_cards helper).
        assert not hasattr(reduce, "live_cards")
        assert any(e.kind == "publish" and e.data["post"] == ans_post for _, e in d.log.pending())
        d.submit("decision.undone", answered_dec, {})
        assert not d.state[answered_dec].open and d.state[answered_dec].answer == "Merge"
        assert d.state[ruling_id].words == "Never drop cleanup ownership" and d.state["proj/RL001"] == rec
        assert not d.state["o/r#1"].open and d.state["o/r#2"].open

        # New work on stopped lane is refused immediately.
        assert "refused" in d.answer({"kind": "task", "subject": "ask-2", "data": {"brief": "more"}})
        assert "refused" in d.answer({"kind": "decide", "subject": "lane-a", "data": {"doc": ASKED}})
        assert "refused" in d.answer({"kind": "lane.asked", "subject": "lane-a", "data": {"text": "more"}})
        done_ref = d.answer(
            {
                "kind": "say",
                "subject": "ask-2",
                "data": {"doc": {"blocks": [{"kind": "text", "text": "x"}]}, "done": True},
            }
        )
        assert "refused" in done_ref and "stopped" in done_ref["refused"]

        ask = d.state["ask-2"]
        assert not ask.open and ask.stopped == "operator halted drive"
        assert marks.mark(d.state, ask) is None
        assert pages.ask_status(ask, {}) == ("stopped", "operator halted drive")
        assert web.item_row(d.state, "ask-2", 1000.0)["status"] == "stopped"
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_owner_validation_rejects_non_live_lanes_and_non_lanes(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "own.db"), _noop_executors(), now=lambda: 100.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-b", {"channel": "C2"})
        d.submit("lane.asked", "lane-b", {"text": "work b"})
        ask_b = next(a.id for a in d.state.live(Ask) if a.lane == "lane-b")
        run_b = d.state["lane-b"].run
        d.submit("task", ask_b, {"brief": "task b", "role": "research"})
        task_b = next(t.id for t in d.state.live(Task) if t.lane == "lane-b")
        d.answer({"kind": "lane.stopped", "subject": "lane-b", "data": {"why": "done", "owner": MAIN}})

        for bad in ("operator", "ops@ccu", "lane-ops@drive", task_b, run_b, ask_b, "lane-a", "lane-b", "lane-nope", ""):
            res = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": bad}})
            assert "refused" in res, (bad, res)
        assert d.state["lane-a"].stopped is None

        ok = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": MAIN}})
        assert set(ok) == {"seq", "cleanup"} and d.state[ok["cleanup"]].lane == MAIN
    finally:
        await _close(d)


async def test_114360_a_no_owner_then_restart_still_has_durable_cleanup(tmp_path: Path) -> None:
    db_path = tmp_path / "a.db"
    d1 = Daemon(Log(db_path), _noop_executors(), now=lambda: 1000.0)
    try:
        d1.submit("budget.configured", BUDGET, DEFAULT)
        d1.submit("lane.configured", "lane-parent", {"channel": "C1"})
        d1.submit("lane.asked", "lane-parent", {"text": "top"})
        parent_ask = next(a.id for a in d1.state.live(Ask) if a.lane == "lane-parent")
        d1.submit("lane.asked", "lane-child", {"text": "sub", "parent": parent_ask})
        d1.submit("lane.configured", "lane-top", {"channel": "C2"})

        r_child = d1.answer({"kind": "lane.stopped", "subject": "lane-child", "data": {"why": "halt child"}})
        r_top = d1.answer({"kind": "lane.stopped", "subject": "lane-top", "data": {"why": "halt top"}})
        assert set(r_child) == {"seq", "cleanup"} and set(r_top) == {"seq", "cleanup"}
        child_tid, top_tid = r_child["cleanup"], r_top["cleanup"]
        assert d1.state["lane-child"].cleanup_owner == "lane-parent"
        assert d1.state[child_tid].open and d1.state[child_tid].lane == "lane-parent"
        assert d1.state["lane-top"].cleanup_owner == MAIN
        assert d1.state[top_tid].open and d1.state[top_tid].lane == MAIN
    finally:
        await _close(d1)

    d2 = Daemon(Log(db_path), _noop_executors(), now=lambda: 1100.0)
    try:
        d2.started()
        assert d2.state["lane-child"].stopped == "halt child"
        assert d2.state["lane-child"].cleanup_owner == "lane-parent"
        assert d2.state[child_tid].open and d2.state[child_tid].lane == "lane-parent"
        assert d2.state["lane-top"].stopped == "halt top"
        assert d2.state["lane-top"].cleanup_owner == MAIN
        assert d2.state[top_tid].open and d2.state[top_tid].lane == MAIN
        assert Log(db_path).replay(rebuild=True) == d2.state
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)


async def test_114360_b_owner_lane_stopping_without_replacement_reassigns_and_alerts(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "b.db"), _noop_executors(), now=lambda: 2000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-ops", {"channel": "C2"})
        d.submit("lane.configured", "lane-ops2", {"channel": "C3"})

        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        ctask_id = rep["cleanup"]
        assert d.state[ctask_id].open and d.state[ctask_id].lane == "lane-ops"

        # Idempotent re-stop does not duplicate cleanup tasks.
        rep2 = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        assert rep2["cleanup"] == ctask_id
        assert len([t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1

        # Re-stopping with a different surviving owner stops old cleanup task & reassigns.
        rep_re = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops2"}})
        assert not d.state[ctask_id].open and d.state[rep_re["cleanup"]].lane == "lane-ops2"
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        ctask_id = next(t.id for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a")

        # Owner lane-ops stops WITH replacement --owner lane-ops2 -> reassigned & alerted.
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops", "owner": "lane-ops2"}})
        assert not d.state[ctask_id].open
        assert d.state["lane-a"].cleanup_owner == "lane-ops2"
        t_ops2 = next(t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a")
        assert t_ops2.lane == "lane-ops2"
        assert any(
            e.kind == "operator.tell" and "lane-a" in e.data["text"] and "lane-ops2" in e.data["text"]
            for _, e in d.log.pending()
        )

        # Owner lane-ops2 stops WITHOUT replacement --owner -> MUST reassign to surviving MAIN (never None!) & alert!
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-ops2", "data": {"why": "retire ops2"}})
        assert not d.state[t_ops2.id].open
        assert d.state["lane-a"].cleanup_owner == MAIN
        t_main = next(t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a")
        assert t_main.lane == MAIN and t_main.open
        assert any(
            e.kind == "operator.tell" and "lane-a" in e.data["text"] and MAIN in e.data["text"]
            for _, e in d.log.pending()
        )
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_114360_c_stopped_queued_change_idle_wait_fires_once_in_five_drains(tmp_path: Path) -> None:
    clock = [1000.0]
    d = Daemon(Log(tmp_path / "c.db"), _noop_executors(), now=lambda: clock[0])
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "merge it"})
        ask_id = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        chg = Change(
            id="o/r#2",
            wait=Wait(deadline=1000.0 + changes.IDLE),
            repo="o/r",
            number=2,
            ask=ask_id,
            lane="lane-a",
            head="def5678",
            active=1000.0,
            queued="def5678",
        )
        d.state = d.state.put(chg)
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})
        assert d.state["o/r#2"].open and d.state["o/r#2"].wait.deadline == 1000.0 + changes.IDLE

        d.log.db.execute("delete from outbox")
        clock[0] = 1000.0 + changes.IDLE
        d.drift = clock[0] - (1000.0 - d.drift)
        for _ in range(5):
            d.drain()
        fired_rows = d.log.page("kind = 'deadline.fired' and subject = 'o/r#2'", 0, d.state.seq + 1, 50, ())
        assert len(fired_rows) == 1
        assert d.state["o/r#2"].wait.deadline == clock[0] + changes.IDLE
        assert [e.kind for _, e in d.log.pending() if e.data.get("change") == "o/r#2"] == ["change.read"]
        assert d.state["lane-a"].run is None
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


@pytest.mark.parametrize("mode", ["dequeued", "landing_error", "landing_held", "head_moved", "merged", "closed"])
async def test_114360_d_dropped_or_settled_queued_pr_closes_notifies_owner_no_reenqueue_or_wake(
    tmp_path: Path, mode: str
) -> None:
    d = Daemon(Log(tmp_path / f"d-{mode}.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-ops", {"channel": "C2"})
        d.submit("lane.asked", "lane-a", {"text": "merge"})
        ask_id = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        chg = Change(
            id="o/r#2",
            wait=Wait(deadline=1000.0 + changes.IDLE),
            repo="o/r",
            number=2,
            ask=ask_id,
            lane="lane-a",
            head="def5678",
            active=1000.0,
            queued="def5678",
            read="def5678",
            graded="def5678",
            verdict="green",
            fresh=True,
            tap={"seq": 1},
            approved="def5678",
        )
        d.state = d.state.put(chg)
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        d.log.db.execute("delete from outbox")

        if mode == "dequeued":
            d.submit(
                "github",
                "o/r",
                {
                    "guid": "g1",
                    "event": "pull_request",
                    "action": "dequeued",
                    "numbers": [2],
                    "head": "def5678",
                    "state": "open",
                },
            )
            assert d.state["o/r#2"].status == "open"
        elif mode == "landing_error":
            d.submit("change.landing", "o/r#2", {"head": "def5678", "error": "evicted by trunk"})
            assert d.state["o/r#2"].status == "open"
        elif mode == "landing_held":
            d.submit("change.landing", "o/r#2", {"head": "def5678", "held": "conflicts", "holder": "conflict"})
            assert d.state["o/r#2"].ready is False and d.state["o/r#2"].why == "conflicts"
        elif mode == "head_moved":
            d.submit(
                "github",
                "o/r",
                {
                    "guid": "g2",
                    "event": "pull_request",
                    "action": "synchronize",
                    "numbers": [2],
                    "head": "new9999",
                    "state": "open",
                },
            )
            assert d.state["o/r#2"].head == "new9999" and d.state["o/r#2"].status == "open"
        else:
            d.submit(
                "change.read",
                "o/r#2",
                {
                    "head": "def5678",
                    "asked": "def5678",
                    "state": mode,
                    "title": "PR",
                    "body": "",
                    "base": "main",
                    "branch": "feat",
                    "files": [],
                    "comments": [],
                    "checks": {},
                },
            )
            assert d.state["o/r#2"].status == mode

        assert not d.state["o/r#2"].open and d.state["o/r#2"].queued is None
        pending = d.log.pending()
        assert not any(e.kind == "enqueue" for _, e in pending)
        assert d.state["lane-a"].run is None
        assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for _, e in pending)
        # Surviving cleanup owner lane is notified/woken.
        assert d.state["lane-ops"].run is not None
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_114360_e_pre_gate_box_claim_handed_to_ordinary_release_and_reused_protected(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    destroyed: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        if "destroy" in argv:
            destroyed.append(argv[-1])
            return b""
        if "status" in argv:
            return json.dumps({"workspaces": []}).encode()
        raise AssertionError(argv)

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *verb: ["fake-remote", *verb])

    # Part 1: Fresh box claim recorded in stream header before gate creation, then lane stops + CHECK_LEASE closes run.
    d = Daemon(Log(tmp_path / "e.db"), _noop_executors(), now=lambda: 100.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "build"})
        ask_id = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_id, {"brief": "build on box", "role": "builder"})
        rid = next(r.id for r in d.state.live(Run) if r.role == "builder")
        start_id, start_eff = next(
            (eid, e) for eid, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == rid
        )

        # Simulate box claim written to stream header before .pid gate creation, then stop + CHECK_LEASE close.
        stream = tmp_path / "runs" / f"{start_id}.jsonl"
        stream.parent.mkdir(parents=True, exist_ok=True)
        stream.write_text(
            json.dumps({"type": "ccu.start", "host": "bx_1", "workspace": "w-claimed", "step": "ccu-step-1"}) + "\n"
        )
        assert not stream.with_suffix(".pid").exists()
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})
        d.submit("deadline.fired", rid, {"deadline": d.state[rid].wait.deadline})
        assert not d.state[rid].open and d.state[rid].outcome == "stopped"

        # Daemon restarts and replays pending run.start through Daemon.execute with real run.start executor.
        d.executors = _noop_executors(**{"run.start": run.start})
        await d.execute(start_id, start_eff)
        rel_id = f"release-{rid}"
        assert rel_id in d.state.subjects and d.state[rel_id].open
        assert d.state[rel_id].workspace == "w-claimed"
        assert d.state[rid].workspace is None and d.state[rid].stream == str(stream)
        assert any(
            row["id"] == rid and row.get("workspace") == "w-claimed" and row["released"] == "releasing"
            for row in reduce.cleanup_runs(d.state, "lane-a")
        )

        # Identity mismatch in stream header is rejected by ordinary host.release.
        bad_stream = tmp_path / "runs" / "bad.jsonl"
        bad_stream.write_text(
            json.dumps({"type": "ccu.start", "host": "bx_1", "workspace": "w-other", "step": "ccu-step-1"}) + "\n"
        )
        with pytest.raises(RuntimeError, match="release target mismatch"):
            await run.release("r.bad", Effect("host.release", {"release": rel_id, "stream": str(bad_stream)}), d.state)

        # Ordinary host.release destroys w-claimed and records released=True.
        kr, sr, dr = await run.release(
            "r.ok", Effect("host.release", {"release": rel_id, "stream": str(stream)}), d.state
        )
        assert destroyed == ["w-claimed"]
        d.submit(kr, sr, dr)
        assert rel_id not in d.state.subjects and d.state[rid].released is True
        assert any(
            row["id"] == rid and row.get("workspace") == "w-claimed" and row["released"] is True
            for row in reduce.cleanup_runs(d.state, "lane-a")
        )
    finally:
        await _close(d)

    # Part 2: Reused workspace (kept=True in header OR owned by live run) is NEVER handed off or destroyed!
    destroyed.clear()
    d2 = Daemon(Log(tmp_path / "e2.db"), _noop_executors(**{"run.start": run.start}), now=lambda: 100.0)
    try:
        d2.submit("budget.configured", BUDGET, DEFAULT)
        d2.submit("lane.configured", "lane-a", {"channel": "C1"})
        d2.submit("lane.asked", "lane-a", {"text": "retry build"})
        ask_id = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-a")
        d2.submit("run.ended", d2.state["lane-a"].run, {"outcome": "ok"})
        d2.submit("task", ask_id, {"brief": "build", "role": "builder"})
        r1 = next(r.id for r in d2.state.live(Run) if r.role == "builder")
        d2.submit("run.started", r1, {"host": "bx_1", "workspace": "w-reused", "stream": "/s/r1.jsonl", "pid": 1})
        d2.submit("run.ended", r1, {"outcome": "lost", "result": "lost: box silent"})
        r2 = next(r.id for r in d2.state.live(Run) if r.role == "builder")
        s2_id, s2_eff = next((eid, e) for eid, e in d2.log.pending() if e.kind == "run.start" and e.data["run"] == r2)

        stream2 = tmp_path / "runs" / f"{s2_id}.jsonl"
        stream2.write_text(
            json.dumps(
                {"type": "ccu.start", "host": "bx_1", "workspace": "w-reused", "kept": True, "step": "ccu-step-2"}
            )
            + "\n"
        )
        d2.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})
        await d2.execute(s2_id, s2_eff)
        assert f"release-{r2}" not in d2.state.subjects
        assert destroyed == []
    finally:
        await _close(d2)

    # Part 3: Pre-gate claim while run is STILL open (before CHECK_LEASE) hands off w-claimed and holds cleanup.
    destroyed.clear()
    d3 = Daemon(Log(tmp_path / "e3.db"), _noop_executors(**{"run.start": run.start}), now=lambda: 100.0)
    try:
        d3.submit("budget.configured", BUDGET, DEFAULT)
        d3.submit("lane.configured", "lane-a", {"channel": "C1"})
        d3.submit("lane.asked", "lane-a", {"text": "build open"})
        ask_id = next(a.id for a in d3.state.live(Ask) if a.lane == "lane-a")
        d3.submit("run.ended", d3.state["lane-a"].run, {"outcome": "ok"})
        d3.submit("task", ask_id, {"brief": "build on box", "role": "builder"})
        rid = next(r.id for r in d3.state.live(Run) if r.role == "builder")
        sid, seff = next((eid, e) for eid, e in d3.log.pending() if e.kind == "run.start" and e.data["run"] == rid)
        stream3 = tmp_path / "runs" / f"{sid}.jsonl"
        stream3.write_text(
            json.dumps({"type": "ccu.start", "host": "bx_3", "workspace": "w-open-claim", "step": "ccu-step-3"}) + "\n"
        )
        ctask = d3.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        assert d3.state[rid].open and not any(r.about == ctask for r in d3.state.of(Run))
        await d3.execute(sid, seff)
        rel_id = f"release-{rid}"
        assert not d3.state[rid].open and d3.state[rid].outcome == "stopped"
        assert rel_id in d3.state.subjects and d3.state[rel_id].workspace == "w-open-claim"
        assert d3.state[ctask].wait == until(rel_id) and not any(r.about == ctask for r in d3.state.of(Run))
        kr, sr, dr = await run.release(
            "r3", Effect("host.release", {"release": rel_id, "stream": str(stream3)}), d3.state
        )
        assert destroyed == ["w-open-claim"]
        d3.submit(kr, sr, dr)
        assert any(r.about == ctask and r.open for r in d3.state.of(Run))
        assert dangling(d3.state) == [] and stalled(d3.state) == []
    finally:
        await _close(d3)


async def test_lifecycle_deleted_release_failed_release_late_launch_and_wait_until_dispatch(tmp_path: Path) -> None:
    # 1. Prove Wait.until alone does NOT delay ordinary dispatch, whereas cleanup_blockers gates cleanup dispatch.
    s0 = State().put(
        Lane(id="lane-a", wait=OWNER, channel="web/lane-a", stopped="halt", cleanup_owner=MAIN),
        Lane(id=MAIN, wait=OWNER, channel="web/lane-main"),
        Ask(id="ask-1", wait=OWNER, words="w", source="ask-1", lane=MAIN),
        Run(id="run-1", wait=Wait(deadline=200.0), role="builder", about="task-1", lane="lane-a"),
        Task(id="task-2", wait=until("run-1"), ask="ask-1", lane=MAIN, brief="ordinary"),
        Task(
            id="task-3",
            wait=until("run-1"),
            ask="ask-1",
            lane=MAIN,
            role="operator",
            brief="cleanup",
            needs={"cleanup_for": "lane-a"},
        ),
    )
    assert [t.id for t in hosts.queued(s0)] == ["task-2"]

    # 2. Deleted Release lifecycle: waits through run stop and Release, dispatches once host.released drops Release.
    d = Daemon(Log(tmp_path / "life1.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "build"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_a, {"brief": "box work", "role": "builder"})
        rid = next(r.id for r in d.state.live(Run) if r.role == "builder")
        d.submit("run.started", rid, {"host": "bx_1", "workspace": "w-1", "stream": "/s/b.jsonl", "pid": 42})

        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})
        ctask = rep["cleanup"]
        assert d.state[ctask].wait == until(rid)
        assert not any(r.about == ctask for r in d.state.of(Run))

        # Run ends -> Release created BEFORE schedule -> cleanup now waits on Release (not dispatched yet!).
        d.submit("run.ended", rid, {"outcome": "stopped", "result": "stopped: halt"})
        rel_id = f"release-{rid}"
        assert rel_id in d.state.subjects and d.state[ctask].wait == until(rel_id)
        assert not any(r.about == ctask for r in d.state.of(Run))
        assert dangling(d.state) == [] and stalled(d.state) == []

        # host.released DELETES Release -> no dangling wait, cleanup dispatches with compact run facts!
        d.submit("host.released", rel_id, {"host": "bx_1", "workspace": "w-1"})
        assert rel_id not in d.state.subjects
        assert any(r.about == ctask and r.open for r in d.state.of(Run))
        proj = run.projection(d.state, ctask)
        assert proj["cleanup_runs"] == [
            {
                "id": rid,
                "role": "builder",
                "host": "bx_1",
                "workspace": "w-1",
                "pid": 42,
                "outcome": "stopped",
                "result": "stopped: halt",
                "released": True,
            }
        ]
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)

    # 3. Failed Release lifecycle: hits RELEASE_TRIES -> unblocks cleanup with released="failed" (no infinite wait!).
    d2 = Daemon(Log(tmp_path / "life2.db"), _noop_executors(), now=lambda: 2000.0)
    try:
        d2.submit("budget.configured", BUDGET, DEFAULT)
        d2.submit("lane.configured", "lane-a", {"channel": "C1"})
        d2.submit("lane.asked", "lane-a", {"text": "build"})
        ask_a = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-a")
        d2.submit("run.ended", d2.state["lane-a"].run, {"outcome": "ok"})
        d2.submit("task", ask_a, {"brief": "box work", "role": "builder"})
        rid = next(r.id for r in d2.state.live(Run) if r.role == "builder")
        d2.submit("run.started", rid, {"host": "bx_2", "workspace": "w-fail", "stream": "/s/f.jsonl", "pid": 43})

        ctask = d2.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        d2.submit("run.ended", rid, {"outcome": "stopped", "result": "stopped: halt"})
        rel_id = f"release-{rid}"
        for n in range(hosts.RELEASE_TRIES):
            assert not any(r.about == ctask for r in d2.state.of(Run))
            d2.submit("effect.failed", f"10.{n}", {"kind": "host.release", "error": "RuntimeError('boom')"})
            d2.submit("deadline.fired", rel_id, {"deadline": d2.state[rel_id].wait.deadline})
        assert d2.state.defects["host.unreleased"] == 1
        assert any(r.about == ctask and r.open for r in d2.state.of(Run))
        proj = run.projection(d2.state, ctask)
        assert proj["cleanup_runs"] == [
            {
                "id": rid,
                "role": "builder",
                "host": "bx_2",
                "workspace": "w-fail",
                "pid": 43,
                "outcome": "stopped",
                "result": "stopped: halt",
                "released": "failed",
            }
        ]
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)

    # 4. Late launch while cleanup is waiting delays dispatch until late launch stops and releases.
    d3 = Daemon(Log(tmp_path / "life3.db"), _noop_executors(), now=lambda: 3000.0)
    try:
        d3.submit("budget.configured", BUDGET, DEFAULT)
        d3.submit("lane.configured", "lane-a", {"channel": "C1"})
        d3.submit("lane.asked", "lane-a", {"text": "two runs"})
        ask_a = next(a.id for a in d3.state.live(Ask) if a.lane == "lane-a")
        d3.submit("run.ended", d3.state["lane-a"].run, {"outcome": "ok"})
        d3.submit("task", ask_a, {"brief": "first", "role": "builder"})
        r1 = next(r.id for r in d3.state.live(Run) if r.role == "builder")
        d3.submit("task", ask_a, {"brief": "second", "role": "builder"})
        r2 = next(r.id for r in d3.state.live(Run) if r.role == "builder" and r.id != r1)
        d3.submit("run.started", r2, {"host": "bx_2", "workspace": "w-2", "stream": "/s/r2.jsonl", "pid": 20})

        ctask = d3.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        # r1 closes at CHECK_LEASE while r2 is still stopping -> cleanup waits on r2.
        d3.submit("deadline.fired", r1, {"deadline": d3.state[r1].wait.deadline})
        assert not d3.state[r1].open and d3.state[ctask].wait == until(r2)
        # Late launch arrives for r1 before cleanup dispatches -> cleanup now waits on both r1 and r2!
        d3.submit("run.started", r1, {"host": "bx_1", "workspace": "w-1", "stream": "/s/r1.jsonl", "pid": 10})
        assert d3.state[r1].open and d3.state[ctask].wait == until(r1, r2)
        d3.submit("run.ended", r2, {"outcome": "stopped", "result": "stopped: halt"})
        d3.submit("host.released", f"release-{r2}", {"host": "bx_2", "workspace": "w-2"})
        assert not any(r.about == ctask for r in d3.state.of(Run))
        assert d3.state[ctask].wait == until(r1)
        d3.submit("run.ended", r1, {"outcome": "stopped", "result": "stopped: halt"})
        assert d3.state[ctask].wait == until(f"release-{r1}")
        d3.submit("host.released", f"release-{r1}", {"host": "bx_1", "workspace": "w-1"})
        assert any(r.about == ctask and r.open for r in d3.state.of(Run))
        proj = run.projection(d3.state, ctask)
        assert {r["id"]: (r["workspace"], r["released"]) for r in proj["cleanup_runs"]} == {
            r1: ("w-1", True),
            r2: ("w-2", True),
        }
        assert dangling(d3.state) == [] and stalled(d3.state) == []
    finally:
        await _close(d3)


async def test_controlling_lane_protected_and_owner_messages_never_silently_dropped(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "ctrl.db"), _noop_executors(), now=lambda: 100.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", MAIN, {"channel": "C0"})
        d.submit("lane.configured", "lane-drive", {"channel": "C1"})
        d.submit("owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "start", "channel": "C1"})
        d.submit("judge.answered", "ask-4", {"question": "route", "lane": "lane-drive", "channel": "C1"})

        assert (
            "controlling lane" in d.answer({"kind": "lane.stopped", "subject": MAIN, "data": {"why": "no"}})["refused"]
        )
        assert (
            "controlling lane" in d.answer({"kind": "lane.stopped", "subject": META, "data": {"why": "no"}})["refused"]
        )

        d.answer({"kind": "lane.stopped", "subject": "lane-drive", "data": {"why": "halted", "owner": META}})
        d.log.db.execute("delete from outbox")
        d.submit(
            "owner.said",
            "https://acme.slack.com/archives/C1/p9",
            {"text": "what happened?", "channel": "C1", "thread": "1"},
        )
        new_ask = next(a for a in d.state.of(Ask) if a.words == "what happened?")
        assert new_ask.open and new_ask.lane == META
        assert d.state[META].run is not None
        assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-drive" for _, e in d.log.pending())
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_late_launch_after_check_lease_and_restart_and_cli_stop_lane(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    db_path = tmp_path / "late.db"
    d1 = Daemon(Log(db_path), _noop_executors(), now=lambda: 100.0)
    try:
        d1.submit("budget.configured", BUDGET, DEFAULT)
        d1.submit("lane.configured", "lane-a", {"channel": "C1"})
        d1.submit("lane.asked", "lane-a", {"text": "local research"})
        ask_a = next(a.id for a in d1.state.live(Ask) if a.lane == "lane-a")
        d1.submit("run.ended", d1.state["lane-a"].run, {"outcome": "ok"})
        d1.submit("task", ask_a, {"brief": "local research", "role": "research"})
        rid = next(r.id for r in d1.state.live(Run) if r.role == "research")

        async with await d1.listen(tmp_path / "ccu.sock"):
            res = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop-lane", "lane-a", "halt research", "--owner", META], env={}
            )
            assert res.exit_code == 0, res.output
            out = json.loads(res.output)
            assert set(out) == {"seq", "cleanup"}
        assert d1.state["lane-a"].stopped == "halt research" and d1.state["lane-a"].cleanup_owner == META
        d1.submit("deadline.fired", rid, {"deadline": d1.state[rid].wait.deadline})
        assert not d1.state[rid].open and d1.state[rid].outcome == "stopped"
        assert not any(k.startswith("host.lost") for k in d1.state.defects)

        stream = tmp_path / "late.jsonl"
        stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        d1.submit("run.started", rid, {"host": "local", "stream": str(stream), "pid": 99999})
        assert d1.state[rid].open and d1.state[rid].stream == str(stream)
        d1.log.db.execute("delete from outbox")
    finally:
        await _close(d1)

    d2 = Daemon(Log(db_path), _noop_executors(), now=lambda: 200.0)
    try:
        assert d2.state["lane-a"].stopped == "halt research" and d2.state["lane-a"].cleanup_owner == META
        d2.started()
        pending = d2.log.pending()
        assert any(e.kind == "run.stop" and e.data["run"] == rid for _, e in pending)
        assert not any(e.kind in ("run.check", "run.follow") and e.data["run"] == rid for _, e in pending)
        assert Log(db_path).replay(rebuild=True) == d2.state
    finally:
        await _close(d2)


async def test_cursor_late_launch_release_and_compact_agent_facts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cancelled, archived = [], []

    def c_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/cancel"):
            cancelled.append(req.url.path)
            return httpx.Response(200, json={})
        if req.url.path.endswith("/archive"):
            archived.append(req.url.path)
            return httpx.Response(200, json={})
        if req.url.path.endswith("/usage"):
            return httpx.Response(200, json={"totalUsage": {"inputTokens": 5}})
        raise AssertionError(req.url.path)

    cur_dir = tmp_path / "cur"
    cur_dir.mkdir()
    configure(cur_dir, monkeypatch, c_handler)
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"cursor_env": "app"}))

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="cloud")
    ask_a = next(a.id for a in story.state.live(Ask) if a.lane == "lane-a")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("task", ask_a, brief="cur impl", role="implement", repo="o/r")
    cur_rid = next(r.id for r in story.state.live(Run) if r.role == "implement")
    story("lane.stopped", "lane-a", why="stop cloud", owner=META)

    cs = tmp_path / "late-cur.jsonl"
    cs.write_text(
        json.dumps(
            {
                "type": "ccu.start",
                "driver": CURSOR,
                "host": f"{CURSOR}:bc-late",
                "agent_id": "bc-late",
                "run_id": "cr-late",
            }
        )
        + "\n"
    )
    late_c = story("run.started", cur_rid, host=f"{CURSOR}:bc-late", stream=str(cs), pid=None)
    assert Effect("run.stop", {"run": cur_rid}) in late_c
    kc, sc, dc = await run.stop("10.0", Effect("run.stop", {"run": cur_rid}), story.state)
    assert cancelled == ["/v1/agents/bc-late/runs/cr-late/cancel"]
    ended_effs = story(kc, sc, **dc)
    assert Effect("host.release", {"release": f"release-{cur_rid}", "stream": str(cs)}) in ended_effs
    kr, sr, dr = await run.release(
        "10.1", Effect("host.release", {"release": f"release-{cur_rid}", "stream": str(cs)}), story.state
    )
    assert archived == ["/v1/agents/bc-late/archive"]
    story(kr, sr, **dr)
    rows = reduce.cleanup_runs(story.state, "lane-a")
    assert any(
        r["id"] == cur_rid and r["host"] == f"{CURSOR}:bc-late" and r["agent"] == "bc-late" and r["released"] is True
        for r in rows
    )


async def test_116778_r1_eight_failed_release_fires_surface_once_via_cleanup_task_and_preserve_durable_retry(
    tmp_path: Path,
) -> None:
    d = Daemon(Log(tmp_path / "r1.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-ops", {"channel": "C2"})
        d.submit("lane.asked", "lane-a", {"text": "build"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_a, {"brief": "box work", "role": "builder"})
        rid = next(r.id for r in d.state.live(Run) if r.role == "builder")
        d.submit("run.started", rid, {"host": "bx_1", "workspace": "w-stuck", "stream": "/s/stuck.jsonl", "pid": 44})

        ctask = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        d.submit("run.ended", rid, {"outcome": "stopped", "result": "stopped: halt"})
        rel_id = f"release-{rid}"
        assert d.state[ctask].wait == until(rel_id)
        assert d.state["lane-ops"].run is None

        # Eight consecutive failed release fires: durable retry on every fire, zero direct owner wakes,
        # and failure surfaced exactly once via the cleanup task on the third fire.
        for fire in range(1, 9):
            d.log.db.execute("delete from outbox")
            d.submit("effect.failed", f"100.{fire}", {"kind": "host.release", "error": "RuntimeError('boom')"})
            d.submit("deadline.fired", rel_id, {"deadline": d.state[rel_id].wait.deadline})
            pending = d.log.pending()
            assert d.state[rel_id].open and d.state[rel_id].tries == fire
            assert any(e.kind == "host.release" and e.data["release"] == rel_id for _, e in pending)
            if fire < hosts.RELEASE_TRIES:
                assert not any(r.about == ctask for r in d.state.of(Run))
                assert d.state["lane-ops"].run is None
            elif fire == hosts.RELEASE_TRIES:
                c_runs = [r for r in d.state.of(Run) if r.about == ctask]
                assert len(c_runs) == 1 and c_runs[0].open
                assert d.state["lane-ops"].run is None
                proj = run.projection(d.state, ctask)
                assert any(
                    row["id"] == rid and row.get("workspace") == "w-stuck" and row["released"] == "failed"
                    for row in proj["cleanup_runs"]
                )
                # Finish cleanup task -> wakes lane-ops once; finish lane-ops owner turn.
                d.submit("run.ended", c_runs[0].id, {"outcome": "ok", "result": "reported failed w-stuck"})
                assert d.state["lane-ops"].run is not None
                d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok", "result": "acknowledged"})
                assert d.state["lane-ops"].run is None
            else:
                assert d.state["lane-ops"].run is None
                assert len([t for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1

        owner_runs = [r for r in d.state.of(Run) if r.role == "owner" and r.lane == "lane-ops"]
        assert len(owner_runs) == 1
        assert d.state.defects["host.unreleased"] == 8 - hosts.RELEASE_TRIES + 1

        # Durable retry still completes cleanly once the provider eventually destroys the workspace.
        d.submit("host.released", rel_id, {"host": "bx_1", "workspace": "w-stuck"})
        assert rel_id not in d.state.subjects and d.state[rid].released is True

        # Post-cleanup late ENOSPC claim that fails 8 times surfaces ONCE via a fresh cleanup task, not per-fire wakes.
        d.submit("lane.configured", "lane-late", {"channel": "C3"})
        d.submit("lane.asked", "lane-late", {"text": "late work"})
        ask_l = next(a.id for a in d.state.live(Ask) if a.lane == "lane-late")
        d.submit("run.ended", d.state["lane-late"].run, {"outcome": "ok"})
        d.submit("task", ask_l, {"brief": "box late", "role": "builder"})
        r_late = next(r.id for r in d.state.live(Run) if r.lane == "lane-late" and r.role == "builder")
        ctask_l1 = d.answer(
            {"kind": "lane.stopped", "subject": "lane-late", "data": {"why": "halt", "owner": "lane-ops"}}
        )["cleanup"]
        d.submit("deadline.fired", r_late, {"deadline": d.state[r_late].wait.deadline})
        c_l1 = next(r.id for r in d.state.live(Run) if r.about == ctask_l1)
        d.submit("run.ended", c_l1, {"outcome": "ok", "result": "nothing live yet"})
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        assert d.state["lane-ops"].run is None

        # Late headerless ENOSPC claim arrives after ctask_l1 already finished -> creates durable Release.
        d.submit(
            "run.ended",
            r_late,
            {"outcome": "unstarted", "result": "OSError: ENOSPC", "stream": "", "workspace": "w-late"},
        )
        rel_late = f"release-{r_late}"
        assert rel_late in d.state.subjects and d.state[rel_late].workspace == "w-late"
        for fire in range(1, 9):
            d.submit("deadline.fired", rel_late, {"deadline": d.state[rel_late].wait.deadline})
            if fire < hosts.RELEASE_TRIES:
                assert len([t for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-late"]) == 1
                assert d.state["lane-ops"].run is None
            elif fire == hosts.RELEASE_TRIES:
                ctasks = sorted(
                    (t for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-late"),
                    key=lambda t: hosts.seq(t.id),
                )
                assert len(ctasks) == 2 and ctasks[1].open and ctasks[1].lane == "lane-ops"
                assert d.state["lane-ops"].run is None
                assert any(
                    row["id"] == r_late and row.get("workspace") == "w-late" and row["released"] == "failed"
                    for row in run.projection(d.state, ctasks[1].id)["cleanup_runs"]
                )
                c_l2 = next(r.id for r in d.state.live(Run) if r.about == ctasks[1].id)
                d.submit("run.ended", c_l2, {"outcome": "ok", "result": "reported late w-late"})
                d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
            else:
                assert d.state["lane-ops"].run is None
                assert len([t for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-late"]) == 2
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_116778_r2_lost_closed_attempt_retaining_workspace_released_on_lane_stop(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Queued retry (host cap full -> open task with NO live retry run) releases retained workspace on stop-lane.
    d1 = Daemon(Log(tmp_path / "r2a.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d1.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
        d1.submit("lane.configured", "lane-a", {"channel": "C1"})
        d1.submit("lane.asked", "lane-a", {"text": "two builds"})
        ask_a = next(a.id for a in d1.state.live(Ask) if a.lane == "lane-a")
        d1.submit("run.ended", d1.state["lane-a"].run, {"outcome": "ok"})
        d1.submit("task", ask_a, {"brief": "first", "role": "builder"})
        t1 = next(t.id for t in d1.state.live(Task) if t.brief == "first")
        r1 = next(r.id for r in d1.state.live(Run) if r.about == t1)
        d1.submit("run.started", r1, {"host": "bx_1", "workspace": "w-ret-q", "stream": "/s/ret-q.jsonl", "pid": 11})
        d1.submit("task", ask_a, {"brief": "second", "role": "builder"})
        t2 = next(t.id for t in d1.state.live(Task) if t.brief == "second")
        r2_other = next(r.id for r in d1.state.live(Run) if r.about == t2)
        d1.submit("run.started", r2_other, {"host": "bx_2", "workspace": "w-other", "stream": "/s/o.jsonl", "pid": 12})
        # Cap drops to 1 while r2_other holds the slot -> when r1 ends lost, t1 stays open queued with NO live run!
        d1.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        d1.submit("run.ended", r1, {"outcome": "lost", "result": "lost: box silent"})
        assert d1.state[t1].open and not any(r.about == t1 for r in d1.state.live(Run))
        assert reduce.retained(d1.state, t1) == d1.state[r1]

        d1.log.db.execute("delete from outbox")
        ctask = d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        rel1 = f"release-{r1}"
        assert rel1 in d1.state.subjects and d1.state[rel1].open and d1.state[rel1].workspace == "w-ret-q"
        assert any(e.kind == "host.release" and e.data["release"] == rel1 for _, e in d1.log.pending())
        assert d1.state[ctask].wait == until(rel1, r2_other)
        # Live Release status ("releasing", then "failed") must not be shadowed by r1.released == False from keep_ws!
        assert any(
            row["id"] == r1 and row.get("workspace") == "w-ret-q" and row["released"] == "releasing"
            for row in reduce.cleanup_runs(d1.state, "lane-a")
        )
        d1.submit("host.released", rel1, {"host": "bx_1", "workspace": "w-ret-q"})
        assert rel1 not in d1.state.subjects and d1.state[r1].released is True
        assert reduce.retained(d1.state, t1) is None

        # Idempotent re-stop after w-ret-q is released must NEVER recreate release-r1!
        d1.log.db.execute("delete from outbox")
        d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt again"}})
        assert rel1 not in d1.state.subjects
        assert not any(e.kind == "host.release" and e.data["release"] == rel1 for _, e in d1.log.pending())
        assert dangling(d1.state) == [] and stalled(d1.state) == []
    finally:
        await _close(d1)

    # 2. Held retry run closed directly by stop-lane also releases retained workspace via retained() per task.
    d2 = Daemon(Log(tmp_path / "r2b.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"]},
        )
        d2.submit("lane.configured", "lane-a", {"channel": "C1"})
        d2.submit("lane.asked", "lane-a", {"text": "build held retry"})
        ask_a = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-a")
        d2.submit("run.ended", d2.state["lane-a"].run, {"outcome": "ok", "dollars": 0.0})
        d2.submit("task", ask_a, {"brief": "retry held", "role": "builder"})
        t1 = next(t.id for t in d2.state.live(Task) if t.brief == "retry held")
        r1 = next(r.id for r in d2.state.live(Run) if r.about == t1)
        d2.submit("run.started", r1, {"host": "bx_1", "workspace": "w-ret-h", "stream": "/s/ret-h.jsonl", "pid": 21})
        # r1 spends the rank-2 ceiling and ends lost -> retry r2 is immediately held by spend gate!
        d2.submit("run.ended", r1, {"outcome": "lost", "dollars": 1.0, "result": "lost: box silent"})
        r2 = next(r.id for r in d2.state.live(Run) if r.about == t1)
        assert r2.id if isinstance(r2, Run) else True
        assert d2.state[r2].held is not None and d2.state[r2].stream is None

        ctask = d2.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        rel1 = f"release-{r1}"
        assert not d2.state[r2].open and d2.state[r2].outcome == "stopped"
        assert rel1 in d2.state.subjects and d2.state[rel1].workspace == "w-ret-h"
        assert d2.state[ctask].wait == until(rel1)
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)

    # 3. Shared workspace retained by another open task in another lane is spared by both reduce.release and BoxHost.
    monkeypatch.setattr(run, "HOME", tmp_path)
    destroyed: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        if "destroy" in argv:
            destroyed.append(argv[-1])
            return b""
        raise AssertionError(argv)

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *verb: ["fake-remote", *verb])
    s = Story()
    s("budget.configured", BUDGET, **DEFAULT)
    s("lane.configured", "lane-a", channel="C1")
    s("lane.configured", "lane-b", channel="C2")
    s("lane.asked", "lane-a", text="a")
    s("lane.asked", "lane-b", text="b")
    ask_a = next(a.id for a in s.state.live(Ask) if a.lane == "lane-a")
    ask_b = next(a.id for a in s.state.live(Ask) if a.lane == "lane-b")
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s("run.ended", s.state["lane-b"].run, outcome="ok")
    s("task", ask_b, brief="owner b", role="builder")
    rb = next(r.id for r in s.state.live(Run) if r.lane == "lane-b")
    s_path = tmp_path / "shared.jsonl"
    s_path.write_text(
        json.dumps({"type": "ccu.start", "host": "bx_1", "workspace": "w-shared", "step": "ccu-s-0"}) + "\n"
    )
    s("run.started", rb, host="bx_1", workspace="w-shared", stream=str(s_path), pid=1)
    s("run.ended", rb, outcome="lost")
    s("task", ask_a, brief="contender a", role="builder")
    ra = next(r.id for r in s.state.live(Run) if r.lane == "lane-a")
    s("run.started", ra, host="bx_1", workspace="w-shared", stream=str(s_path), pid=2)
    s("lane.stopped", "lane-a", why="halt")
    s("run.ended", ra, outcome="stopped")
    # workspace_held sees lane-b's open retrying task retains w-shared -> reduce.release creates no Release.
    assert f"release-{ra}" not in s.state.subjects
    kr, sr, dr = await run.release(
        "sh.1", Effect("host.release", {"release": f"release-{ra}", "stream": str(s_path)}), s.state
    )
    assert destroyed == [] and dr == {"host": "bx_1", "workspace": "w-shared", "shared": True}
    s(kr, sr, **dr)
    assert s.state[ra].released is False


async def test_116778_r3_stopping_cleanup_owner_transfers_pending_once_skips_finished_and_route_honors_explicit_owner(
    tmp_path: Path,
) -> None:
    d = Daemon(Log(tmp_path / "r3.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-parent", {"channel": "C0"})
        d.submit("lane.asked", "lane-parent", {"text": "top"})
        parent_ask = next(a.id for a in d.state.live(Ask) if a.lane == "lane-parent")
        d.submit("run.ended", d.state["lane-parent"].run, {"outcome": "ok"})
        d.submit("lane.asked", "lane-child", {"text": "child work", "parent": parent_ask})
        d.submit("run.ended", d.state["lane-child"].run, {"outcome": "ok"})
        d.submit("owner.said", "https://acme.slack.com/archives/C0/p500", {"text": "child thread", "channel": "C0"})
        ask_child_msg = f"ask-{d.state.seq}"
        d.submit("judge.answered", ask_child_msg, {"question": "route", "lane": "lane-child", "channel": "C0"})
        d.submit("say", ask_child_msg, {"doc": {"blocks": [{"kind": "text", "text": "working"}]}})
        d.submit("run.ended", d.state["lane-child"].run, {"outcome": "ok"})
        assert d.state["lane-child"].run is None

        d.submit("lane.configured", "lane-done", {"channel": "C1"})
        d.submit("lane.configured", "lane-pend", {"channel": "C2"})
        d.submit("lane.configured", "lane-ops", {"channel": "C3"})
        d.submit("lane.configured", "lane-ops2", {"channel": "C4"})

        # lane-done stops with owner lane-ops and COMPLETES cleanup (outcome="ok").
        t_done = d.answer(
            {"kind": "lane.stopped", "subject": "lane-done", "data": {"why": "done", "owner": "lane-ops"}}
        )["cleanup"]
        r_done = next(r.id for r in d.state.live(Run) if r.about == t_done)
        d.submit("run.ended", r_done, {"outcome": "ok", "result": "cleanup complete"})
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        assert not d.state[t_done].open and d.state[t_done].outcome == "ok"

        # lane-pend stops with owner lane-ops and STILL HAS a pending cleanup task (running, not finished!).
        t_pend = d.answer(
            {"kind": "lane.stopped", "subject": "lane-pend", "data": {"why": "pend", "owner": "lane-ops"}}
        )["cleanup"]
        assert d.state[t_pend].open and d.state[t_pend].lane == "lane-ops"

        # lane-child (child of live lane-parent) stops with EXPLICIT owner lane-ops; completes cleanup.
        t_child = d.answer(
            {"kind": "lane.stopped", "subject": "lane-child", "data": {"why": "halt child", "owner": "lane-ops"}}
        )["cleanup"]
        r_child = next(r.id for r in d.state.live(Run) if r.about == t_child)
        d.submit("run.ended", r_child, {"outcome": "ok", "result": "child cleaned"})
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

        # route() MUST honor explicit cleanup_owner lane-ops even though live lane-parent exists!
        d.submit(
            "owner.said",
            "https://acme.slack.com/archives/C0/p501",
            {"text": "status on child?", "channel": "C0", "thread": "500"},
        )
        routed_ops = next(a for a in d.state.of(Ask) if a.words == "status on child?")
        assert routed_ops.open and routed_ops.lane == "lane-ops"
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

        # Now stop lane-ops with replacement lane-ops2:
        # - lane-done & lane-child already succeeded -> NO regenerated cleanup tasks and NO reassignment alerts!
        # - lane-pend still pending -> transferred ONCE to lane-ops2 with alert!
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops", "owner": "lane-ops2"}})
        pending_effs = d.log.pending()
        assert d.state["lane-done"].cleanup_owner == "lane-ops2"
        assert d.state["lane-child"].cleanup_owner == "lane-ops2"
        assert d.state["lane-pend"].cleanup_owner == "lane-ops2"
        assert [t.id for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-done"] == [t_done]
        assert [t.id for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-child"] == [t_child]
        assert not d.state[t_pend].open and d.state[t_pend].outcome == "stopped"
        pend_live = [t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-pend"]
        assert len(pend_live) == 1 and pend_live[0].lane == "lane-ops2"
        tells = [e.data["about"] for _, e in pending_effs if e.kind == "operator.tell"]
        assert tells == ["lane-pend"]

        # Re-stopping lane-ops must NOT transfer lane-pend a second time or regenerate finished cleanups!
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops again", "owner": MAIN}})
        assert [t.id for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-pend"] == [pend_live[0].id]
        assert not any(e.kind == "operator.tell" and e.data["about"] == "lane-pend" for _, e in d.log.pending())

        # Finish lane-pend's transferred cleanup on lane-ops2, then stop lane-ops2 WITHOUT --owner:
        # - ZERO cleanup tasks regenerated for lane-done, lane-pend, or lane-child!
        # - lane-child falls back to surviving lane-parent; route() now honors lane-parent!
        r_pend2 = next(r.id for r in d.state.live(Run) if r.about == pend_live[0].id)
        d.submit("run.ended", r_pend2, {"outcome": "ok", "result": "pend cleaned"})
        d.submit("run.ended", d.state["lane-ops2"].run, {"outcome": "ok"})
        d.answer({"kind": "lane.stopped", "subject": "lane-ops2", "data": {"why": "retire ops2"}})
        assert not [
            t for t in d.state.live(Task) if t.needs.get("cleanup_for") in ("lane-done", "lane-pend", "lane-child")
        ]
        assert d.state["lane-done"].cleanup_owner == MAIN
        assert d.state["lane-pend"].cleanup_owner == MAIN
        assert d.state["lane-child"].cleanup_owner == "lane-parent"

        d.submit(
            "owner.said",
            "https://acme.slack.com/archives/C0/p502",
            {"text": "child fallback?", "channel": "C0", "thread": "500"},
        )
        routed_parent = next(a for a in d.state.of(Ask) if a.words == "child fallback?")
        assert routed_parent.open and routed_parent.lane == "lane-parent"
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_116778_r4_held_claim_release_seq_in_blockers_reports_success_and_failure_without_false_release(
    tmp_path: Path,
) -> None:
    # Part 1: Held claim release-{run}.{seq} succeeds while primary workspace w-2 is still open/failing ->
    # MUST NOT falsely mark r1 / w-2 released!
    d1 = Daemon(Log(tmp_path / "r4a.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d1.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"]},
        )
        d1.submit("lane.configured", "lane-a", {"channel": "C1"})
        d1.submit("lane.configured", "lane-ops", {"channel": "C2"})
        d1.submit("lane.asked", "lane-a", {"text": "build"})
        ask_a = next(a.id for a in d1.state.live(Ask) if a.lane == "lane-a")
        d1.submit("task", ask_a, {"brief": "box work", "role": "builder"})
        tid = next(t.id for t in d1.state.live(Task) if t.brief == "box work")
        rid = next(r.id for r in d1.state.live(Run) if r.about == tid)
        d1.submit("run.ended", d1.state["lane-a"].run, {"outcome": "ok", "dollars": 1.0})
        d1.submit(
            "run.held",
            rid,
            {
                "run": rid,
                "role": "builder",
                "about": tid,
                "lane": "lane-a",
                "stream": "/s/h.jsonl",
                "workspace": "w-held",
            },
        )
        rel_held = f"release-{rid}.{d1.state.seq}"
        assert rel_held in d1.state.subjects and d1.state[rel_held].workspace == "w-held"

        # Raise ceiling -> r1 launches on a DIFFERENT workspace w-2 while release-{rid}.{seq} is still open.
        d1.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 10.0}, "meta": 0.15, "zone": DEFAULT["zone"]},
        )
        d1.submit("run.started", rid, {"host": "bx_2", "workspace": "w-2", "stream": "/s/w2.jsonl", "pid": 88})

        ctask = d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        # Blockers MUST include BOTH live run rid AND held claim release-{rid}.{seq}.
        assert hosts.cleanup_blockers(d1.state, "lane-a") == {rid, rel_held}
        assert d1.state[ctask].wait == until(rid, rel_held)

        # Held claim succeeds FIRST -> MUST NOT mark r1 / w-2 released!
        d1.submit("host.released", rel_held, {"host": "bx_1", "workspace": "w-held"})
        assert rel_held not in d1.state.subjects
        assert d1.state[rid].released is None
        assert d1.state[ctask].wait == until(rid)

        # Now r1 ends -> primary release-r1 (w-2) fails 3 times -> cleanup reports w-2="failed", w-held=True!
        d1.submit("run.ended", rid, {"outcome": "stopped", "result": "stopped: halt"})
        rel_main = f"release-{rid}"
        assert d1.state[ctask].wait == until(rel_main)
        for _ in range(hosts.RELEASE_TRIES):
            d1.submit("deadline.fired", rel_main, {"deadline": d1.state[rel_main].wait.deadline})
        assert d1.state[rid].released is None
        rows = run.projection(d1.state, ctask)["cleanup_runs"]
        by_ws = {row["workspace"]: row["released"] for row in rows}
        assert by_ws == {"w-2": "failed", "w-held": True}
        assert dangling(d1.state) == [] and stalled(d1.state) == []
    finally:
        await _close(d1)

    # Part 2: Reverse order — primary w-2 succeeds FIRST, while release-{rid}.{seq} (w-held) blocks and fails 8 times!
    d2 = Daemon(Log(tmp_path / "r4b.db"), _noop_executors(), now=lambda: 2000.0)
    try:
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"]},
        )
        d2.submit("lane.configured", "lane-a", {"channel": "C1"})
        d2.submit("lane.configured", "lane-ops", {"channel": "C2"})
        d2.submit("lane.asked", "lane-a", {"text": "build"})
        ask_a = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-a")
        d2.submit("task", ask_a, {"brief": "box work", "role": "builder"})
        tid = next(t.id for t in d2.state.live(Task) if t.brief == "box work")
        rid = next(r.id for r in d2.state.live(Run) if r.about == tid)
        d2.submit("run.ended", d2.state["lane-a"].run, {"outcome": "ok", "dollars": 1.0})
        d2.submit(
            "run.held",
            rid,
            {
                "run": rid,
                "role": "builder",
                "about": tid,
                "lane": "lane-a",
                "stream": "/s/h.jsonl",
                "workspace": "w-held",
            },
        )
        rel_held = f"release-{rid}.{d2.state.seq}"
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 10.0}, "meta": 0.15, "zone": DEFAULT["zone"]},
        )
        d2.submit("run.started", rid, {"host": "bx_2", "workspace": "w-2", "stream": "/s/w2.jsonl", "pid": 89})
        ctask = d2.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        d2.submit("run.ended", rid, {"outcome": "stopped", "result": "stopped: halt"})
        d2.submit("host.released", f"release-{rid}", {"host": "bx_2", "workspace": "w-2"})
        assert d2.state[rid].released is True
        # Cleanup MUST STILL WAIT on release-{rid}.{seq}!
        assert d2.state[ctask].wait == until(rel_held) and not any(r.about == ctask for r in d2.state.of(Run))

        for fire in range(1, 9):
            d2.submit("deadline.fired", rel_held, {"deadline": d2.state[rel_held].wait.deadline})
            if fire < hosts.RELEASE_TRIES:
                assert not any(r.about == ctask for r in d2.state.of(Run))
            elif fire == hosts.RELEASE_TRIES:
                c_run = next(r for r in d2.state.live(Run) if r.about == ctask)
                by_ws = {row["workspace"]: row["released"] for row in run.projection(d2.state, ctask)["cleanup_runs"]}
                assert by_ws == {"w-2": True, "w-held": "failed"}
                assert d2.state["lane-ops"].run is None
                d2.submit("run.ended", c_run.id, {"outcome": "ok", "result": "reported"})
                d2.submit("run.ended", d2.state["lane-ops"].run, {"outcome": "ok"})
            else:
                assert d2.state["lane-ops"].run is None
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)

    # Part 3: Standalone held claim (never started on another workspace) + retained workspace protection.
    d3 = Daemon(Log(tmp_path / "r4c.db"), _noop_executors(), now=lambda: 3000.0)
    try:
        d3.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"]},
        )
        d3.submit("lane.configured", "lane-a", {"channel": "C1"})
        d3.submit("lane.asked", "lane-a", {"text": "held only"})
        ask_a = next(a.id for a in d3.state.live(Ask) if a.lane == "lane-a")
        d3.submit("task", ask_a, {"brief": "box held only", "role": "builder"})
        tid = next(t.id for t in d3.state.live(Task) if t.brief == "box held only")
        rid = next(r.id for r in d3.state.live(Run) if r.about == tid)
        d3.submit("run.ended", d3.state["lane-a"].run, {"outcome": "ok", "dollars": 1.0})
        d3.submit(
            "run.held",
            rid,
            {
                "run": rid,
                "role": "builder",
                "about": tid,
                "lane": "lane-a",
                "stream": "/s/ho.jsonl",
                "workspace": "w-ho",
            },
        )
        rel_ho = f"release-{rid}.{d3.state.seq}"
        ctask = d3.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        assert not d3.state[rid].open and d3.state[ctask].wait == until(rel_ho)
        assert reduce.cleanup_runs(d3.state, "lane-a") == [
            {
                "id": rid,
                "role": "builder",
                "host": None,
                "pid": None,
                "outcome": "stopped",
                "result": "stopped: halt",
                "released": "releasing",
                "workspace": "w-ho",
            }
        ]
        d3.submit("host.released", rel_ho, {"host": "bx_1", "workspace": "w-ho"})
        assert d3.state[rid].released is True and any(r.about == ctask and r.open for r in d3.state.of(Run))
        assert run.projection(d3.state, ctask)["cleanup_runs"] == [
            {
                "id": rid,
                "role": "builder",
                "host": None,
                "pid": None,
                "outcome": "stopped",
                "result": "stopped: halt",
                "released": True,
                "workspace": "w-ho",
            }
        ]
        assert Log(tmp_path / "r4c.db").replay(rebuild=True) == d3.state
    finally:
        await _close(d3)

    # Part 4: Held claim succeeding while r1 retains w-2 (outcome="lost") must NOT break retained() on stop-lane!
    d4 = Daemon(Log(tmp_path / "r4d.db"), _noop_executors(), now=lambda: 4000.0)
    try:
        d4.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"]},
        )
        d4.submit("lane.configured", "lane-a", {"channel": "C1"})
        d4.submit("lane.asked", "lane-a", {"text": "held then lost"})
        ask_a = next(a.id for a in d4.state.live(Ask) if a.lane == "lane-a")
        d4.submit("task", ask_a, {"brief": "box ret", "role": "builder"})
        tid = next(t.id for t in d4.state.live(Task) if t.brief == "box ret")
        rid = next(r.id for r in d4.state.live(Run) if r.about == tid)
        d4.submit("run.ended", d4.state["lane-a"].run, {"outcome": "ok", "dollars": 1.0})
        d4.submit(
            "run.held",
            rid,
            {
                "run": rid,
                "role": "builder",
                "about": tid,
                "lane": "lane-a",
                "stream": "/s/h4.jsonl",
                "workspace": "w-held4",
            },
        )
        rel_h4 = f"release-{rid}.{d4.state.seq}"
        d4.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 2.0}, "meta": 0.15, "zone": DEFAULT["zone"]},
        )
        d4.submit("run.started", rid, {"host": "bx_4", "workspace": "w-ret4", "stream": "/s/ret4.jsonl", "pid": 404})
        # Spend remaining $1 on r1 and end lost -> retry r2 is held on spend gate while r1 retains w-ret4.
        d4.submit("run.ended", rid, {"outcome": "lost", "dollars": 1.0, "result": "lost: box silent"})
        # Now held claim w-held4 succeeds! It MUST NOT mark r1.released = True or hide w-ret4 from retained()!
        d4.submit("host.released", rel_h4, {"host": "bx_1", "workspace": "w-held4"})
        assert d4.state[rid].released is False and reduce.retained(d4.state, tid) == d4.state[rid]
        ctask = d4.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        assert f"release-{rid}" in d4.state.subjects and d4.state[f"release-{rid}"].workspace == "w-ret4"
        assert d4.state[ctask].wait == until(f"release-{rid}")
        assert dangling(d4.state) == [] and stalled(d4.state) == []
    finally:
        await _close(d4)


async def test_116778_r5_enospc_filter_unlaunched_stopped_handoff_and_notification_coverage_with_late_starts(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    destroyed: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        if "pool" in argv and "claim" in argv:
            return json.dumps({"machine": "bx_1", "workspace": "w-enospc"}).encode()
        if "destroy" in argv:
            destroyed.append(argv[-1])
            return b""
        if "status" in argv:
            return json.dumps({"workspaces": []}).encode()
        raise AssertionError(argv)

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *verb: ["fake-remote", *verb])
    monkeypatch.setattr(run, "refresh_remote_config", lambda argv: asyncio.sleep(0))

    # 1. Headerless ENOSPC (stream="", workspace="w-enospc") passes Daemon.execute workspace-only filter
    #    after stop-lane + CHECK_LEASE closed the run, blocks cleanup, destroys w-enospc, and reports it cleanly.
    real_write_text = Path.write_text

    def enospc_runs(self: Path, data: str, *args: Any, **kwargs: Any) -> int:
        if self.parent == tmp_path / "runs" and self.suffix == ".jsonl":
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write_text(self, data, *args, **kwargs)

    d1 = Daemon(Log(tmp_path / "r5a.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d1.submit("budget.configured", BUDGET, DEFAULT)
        d1.submit("lane.configured", "lane-a", {"channel": "C1"})
        d1.submit("lane.asked", "lane-a", {"text": "enospc stop"})
        ask_a = next(a.id for a in d1.state.live(Ask) if a.lane == "lane-a")
        d1.submit("run.ended", d1.state["lane-a"].run, {"outcome": "ok"})
        d1.submit("task", ask_a, {"brief": "box enospc", "role": "builder"})
        rid = next(r.id for r in d1.state.live(Run) if r.role == "builder")
        sid, seff = next((eid, e) for eid, e in d1.log.pending() if e.kind == "run.start" and e.data["run"] == rid)

        # Produce real ENOSPC run.ended outcome with stream="" and workspace="w-enospc" while run was open,
        # then race against stop-lane + CHECK_LEASE closing rid before Daemon.execute submits the outcome.
        monkeypatch.setattr(Path, "write_text", enospc_runs)
        enospc_outcome = await run.start(sid, seff, d1.state)
        monkeypatch.setattr(Path, "write_text", real_write_text)
        assert enospc_outcome[0] == "run.ended" and enospc_outcome[2]["stream"] == ""
        assert enospc_outcome[2]["workspace"] == "w-enospc"

        d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})
        d1.submit("deadline.fired", rid, {"deadline": d1.state[rid].wait.deadline})
        assert not d1.state[rid].open and d1.state[rid].outcome == "stopped"

        async def return_enospc(id: str, effect: Effect, state: State) -> Outcome:
            return enospc_outcome

        d1.executors = _noop_executors(**{"run.start": return_enospc})
        await d1.execute(sid, seff)
        rel_id = f"release-{rid}"
        assert (
            rel_id in d1.state.subjects and d1.state[rel_id].stream == "" and d1.state[rel_id].workspace == "w-enospc"
        )
        assert d1.state[rid].workspace is None and d1.state[rid].stream == ""
        kr, sr, dr = await run.release("r5.ok", Effect("host.release", {"release": rel_id, "stream": ""}), d1.state)
        assert destroyed == ["w-enospc"]
        d1.submit(kr, sr, dr)
        assert rel_id not in d1.state.subjects and d1.state[rid].released is True
        assert any(
            row["id"] == rid and row.get("workspace") == "w-enospc" and row["released"] is True
            for row in reduce.cleanup_runs(d1.state, "lane-a")
        )
    finally:
        await _close(d1)

    # 2. run.held with claimed_ws arriving AFTER lane.stopped releases w-late BEFORE stopped early return!
    d2 = Daemon(Log(tmp_path / "r5b.db"), _noop_executors(), now=lambda: 2000.0)
    try:
        d2.submit("budget.configured", BUDGET, DEFAULT)
        d2.submit("lane.configured", "lane-a", {"channel": "C1"})
        d2.submit("lane.asked", "lane-a", {"text": "held after stop"})
        ask_a = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-a")
        d2.submit("run.ended", d2.state["lane-a"].run, {"outcome": "ok"})
        d2.submit("task", ask_a, {"brief": "box held race", "role": "builder"})
        tid = next(t.id for t in d2.state.live(Task) if t.brief == "box held race")
        rid = next(r.id for r in d2.state.live(Run) if r.about == tid)
        ctask = d2.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        assert d2.state[rid].open and d2.state[ctask].wait == until(rid)

        d2.submit(
            "run.held",
            rid,
            {
                "run": rid,
                "role": "builder",
                "about": tid,
                "lane": "lane-a",
                "stream": "/s/late.jsonl",
                "workspace": "w-hr",
            },
        )
        rel_hr = f"release-{rid}.{d2.state.seq}"
        assert d2.state[rid].held is None
        assert rel_hr in d2.state.subjects and d2.state[rel_hr].workspace == "w-hr"
        assert d2.state[ctask].wait == until(rid, rel_hr)
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)

    # 3. Redundant notifications suppressed while cleanup task is waiting, yet late starts after cleanup starts/ends
    #    STILL notify the cleanup owner!
    d3 = Daemon(Log(tmp_path / "r5c.db"), _noop_executors(), now=lambda: 3000.0)
    try:
        d3.submit("budget.configured", BUDGET, DEFAULT)
        d3.submit("lane.configured", "lane-a", {"channel": "C1"})
        d3.submit("lane.configured", "lane-ops", {"channel": "C2"})
        d3.submit("lane.asked", "lane-a", {"text": "local notify"})
        ask_a = next(a.id for a in d3.state.live(Ask) if a.lane == "lane-a")
        d3.submit("run.ended", d3.state["lane-a"].run, {"outcome": "ok"})
        d3.submit("task", ask_a, {"brief": "loc 1", "role": "research"})
        r1 = next(r.id for r in d3.state.live(Run) if r.role == "research")
        d3.submit("task", ask_a, {"brief": "loc 2", "role": "research"})
        r2 = next(r.id for r in d3.state.live(Run) if r.role == "research" and r.id != r1)
        d3.submit("run.started", r2, {"host": "local", "stream": "/s/loc2.jsonl", "pid": 202})

        ctask = d3.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        # r1 times out at CHECK_LEASE while r2 is still stopping -> ctask is waiting on r2 (cleanup_waiting=True).
        d3.submit("deadline.fired", r1, {"deadline": d3.state[r1].wait.deadline})
        assert d3.state[ctask].wait == until(r2) and d3.state["lane-ops"].run is None

        # Late start for r1 while ctask is waiting -> extends ctask.wait WITHOUT redundantly waking lane-ops!
        d3.submit("run.started", r1, {"host": "local", "stream": "/s/loc1.jsonl", "pid": 201})
        assert d3.state[ctask].wait == until(r1, r2) and d3.state["lane-ops"].run is None

        # r2 fails local stop ("stop did not finish") while ctask is waiting -> NO redundant owner wake;
        # once r1 ends too, ctask starts and reports r2's lost local pid directly!
        d3.submit("run.ended", r2, {"outcome": "lost", "result": "lost: stop did not finish"})
        assert d3.state["lane-ops"].run is None and d3.state[ctask].wait == until(r1)
        d3.submit("run.ended", r1, {"outcome": "stopped", "result": "stopped: halt"})
        c_run = next(r for r in d3.state.live(Run) if r.about == ctask)
        assert d3.state["lane-ops"].run is None
        assert any(
            row["id"] == r2 and row["host"] == "local" and row["pid"] == 202 and row["outcome"] == "lost"
            for row in run.projection(d3.state, ctask)["cleanup_runs"]
        )
        d3.submit("run.ended", c_run.id, {"outcome": "ok", "result": "reported"})
        d3.submit("run.ended", d3.state["lane-ops"].run, {"outcome": "ok"})
        assert d3.state["lane-ops"].run is None

        # Now ctask has ALREADY FINISHED (cleanup_waiting=False). Add a third run that starts late after cleanup:
        # BOTH the late start AND a subsequent local stop failure MUST wake lane-ops!
        d3.submit("lane.configured", "lane-b", {"channel": "C3"})
        d3.submit("lane.asked", "lane-b", {"text": "late after done"})
        ask_b = next(a.id for a in d3.state.live(Ask) if a.lane == "lane-b")
        d3.submit("run.ended", d3.state["lane-b"].run, {"outcome": "ok"})
        d3.submit("task", ask_b, {"brief": "loc late", "role": "research"})
        rb = next(r.id for r in d3.state.live(Run) if r.lane == "lane-b" and r.role == "research")
        ctask_b = d3.answer(
            {"kind": "lane.stopped", "subject": "lane-b", "data": {"why": "halt", "owner": "lane-ops"}}
        )["cleanup"]
        d3.submit("deadline.fired", rb, {"deadline": d3.state[rb].wait.deadline})
        cb_run = next(r for r in d3.state.live(Run) if r.about == ctask_b)
        d3.submit("run.ended", cb_run.id, {"outcome": "ok", "result": "clean"})
        d3.submit("run.ended", d3.state["lane-ops"].run, {"outcome": "ok"})
        assert d3.state["lane-ops"].run is None

        d3.submit("run.started", rb, {"host": "local", "stream": "/s/lateb.jsonl", "pid": 303})
        assert d3.state[rb].open and d3.state["lane-ops"].run is not None
        d3.submit("run.ended", d3.state["lane-ops"].run, {"outcome": "ok"})
        d3.submit("run.ended", rb, {"outcome": "lost", "result": "lost: stop did not finish"})
        assert d3.state["lane-ops"].run is not None
        assert Log(tmp_path / "r5c.db").replay(rebuild=True) == d3.state
        assert dangling(d3.state) == [] and stalled(d3.state) == []
    finally:
        await _close(d3)


@pytest.mark.parametrize("seed", range(40))
def test_property_lane_stopped_never_stalls_or_dangles(seed: int) -> None:
    rng, state = Random(seed), State()
    cfg = {"ceilings": CEILINGS, "meta": 0.15, "zone": "America/New_York"}
    state, _ = reduce.reduce(state, Event(1, 1.0, "budget.configured", BUDGET, cfg))
    for step in range(2, 65):
        pool = [*moves(state, rng, slack=False), *closed(state), *spending(state, rng)]
        for ln in list(state.of(Lane)):
            if ln.id not in (MAIN, META):
                owner = rng.choice([None, MAIN, META])
                pool.append(("lane.stopped", ln.id, {"why": f"halt {step}", **({"owner": owner} if owner else {})}))
        kind, subject, data = rng.choice(pool)
        state, _ = reduce.reduce(state, Event(step, float(step), kind, subject, data))
        assert dangling(state) == [], (seed, step, kind, subject)
        assert stalled(state) == [], (seed, step, kind, subject)
        for ln in state.of(Lane):
            if ln.wait and ln.wait.owner:
                assert any(d.lane == ln.id for d in state.live(Decision)), (seed, step, ln)


async def test_cli_stop_lane_and_drive_stop_preserve_seq_and_cleanup_id_or_null(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    db_path = tmp_path / "cli-stop.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", MAIN, {"channel": "C9"})
        d.submit("lane.configured", "lane-ops", {"channel": "C0"})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-b", {"channel": "C2"})

        async with await d.listen(tmp_path / "ccu.sock"):
            res_a1 = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop-lane", "lane-a", "halt a", "--owner", "lane-ops"], env={}
            )
            assert res_a1.exit_code == 0, res_a1.output
            out_a1 = json.loads(res_a1.output)
            assert set(out_a1) == {"seq", "cleanup"} and isinstance(out_a1["seq"], int)
            tid_a = out_a1["cleanup"]
            assert isinstance(tid_a, str) and d.state[tid_a].open and d.state[tid_a].lane == "lane-ops"

            r_a = next(r.id for r in d.state.live(Run) if r.about == tid_a)
            d.submit("run.ended", r_a, {"outcome": "ok", "result": "cleaned a"})
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

            res_a2 = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop-lane", "lane-a", "halt a again", "--owner", "lane-ops"], env={}
            )
            assert res_a2.exit_code == 0, res_a2.output
            out_a2 = json.loads(res_a2.output)
            assert set(out_a2) == {"seq", "cleanup"} and out_a2["cleanup"] is None

            res_b1 = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "stop", "lane-b", "halt b", "--owner", "lane-ops"], env={}
            )
            assert res_b1.exit_code == 0, res_b1.output
            out_b1 = json.loads(res_b1.output)
            assert set(out_b1) == {"seq", "cleanup"} and isinstance(out_b1["seq"], int)
            tid_b = out_b1["cleanup"]
            assert isinstance(tid_b, str) and d.state[tid_b].open and d.state[tid_b].lane == "lane-ops"

            r_b = next(r.id for r in d.state.live(Run) if r.about == tid_b)
            d.submit("run.ended", r_b, {"outcome": "ok", "result": "cleaned b"})
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

            res_b2 = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "stop", "lane-b", "halt b again", "--owner", "lane-ops"], env={}
            )
            assert res_b2.exit_code == 0, res_b2.output
            out_b2 = json.loads(res_b2.output)
            assert set(out_b2) == {"seq", "cleanup"} and out_b2["cleanup"] is None

            bad = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "stop", MAIN, "no"], env={})
            assert bad.exit_code != 0 and "controlling lane" in bad.output

        assert Log(db_path).replay(rebuild=True) == d.state
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_cleanup_runs_excludes_200_old_local_and_unrelated_lanes_and_batches_four_uncertain_stops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db_path = tmp_path / "log.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-ops", {"channel": "C0"})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-other", {"channel": "C2"})

        # Unrelated lane-other with open local run, uncertain-stop local run, and box workspace release.
        d.submit("lane.asked", "lane-other", {"text": "other work"})
        ask_other = next(a.id for a in d.state.live(Ask) if a.lane == "lane-other")
        other_owner = d.state["lane-other"].run
        assert other_owner is not None
        d.submit("run.started", other_owner, {"host": "local", "stream": "/s/oo.jsonl", "pid": 8001})
        d.submit("task", ask_other, {"brief": "other local", "role": "research"})
        other_loc = next(r.id for r in d.state.live(Run) if r.lane == "lane-other" and r.role == "research")
        d.submit("run.started", other_loc, {"host": "local", "stream": "/s/ol.jsonl", "pid": 8002})
        d.submit("run.ended", other_loc, {"outcome": "lost", "result": "lost: stop did not finish"})
        d.submit("task", ask_other, {"brief": "other box", "role": "builder"})
        other_box = next(r.id for r in d.state.live(Run) if r.lane == "lane-other" and r.role == "builder")
        d.submit(
            "run.started", other_box, {"host": "bx_9", "workspace": "w-other", "stream": "/s/ob.jsonl", "pid": 8003}
        )
        d.submit("run.ended", other_box, {"outcome": "ok", "result": "done"})

        # Open lane-a with 200 old finished local runs across roles and outcomes.
        d.submit("lane.asked", "lane-a", {"text": "drive a"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        owner_a = d.state["lane-a"].run
        assert owner_a is not None
        d.submit("run.started", owner_a, {"host": "local", "stream": "/s/oa.jsonl", "pid": 2101})

        old_outcomes = (
            ("ok", "finished ok"),
            ("failed", "exited 1"),
            ("stopped", "stopped: earlier"),
            ("unstarted", "unstarted"),
            ("lost", "lost: local process 999 is gone"),
        )
        old_roles = ("owner", "side", "research", "operator", "find", "review", "job")
        old_runs = [
            Run(
                id=f"run-10000{i:03d}",
                wait=None,
                role=old_roles[i % len(old_roles)],
                about="lane-a" if old_roles[i % len(old_roles)] == "owner" else ask_a,
                lane="lane-a",
                host="local",
                pid=1000 + i,
                outcome=old_outcomes[i % len(old_outcomes)][0],
                result=old_outcomes[i % len(old_outcomes)][1],
                stream=f"/s/old-{i}.jsonl",
                finished=500.0 + i,
            )
            for i in range(200)
        ]
        judge_run = Run(
            id="run-1000999",
            wait=Wait(deadline=2000.0),
            role="judge",
            about=ask_a,
            lane="lane-a",
            host="local",
            pid=9999,
        )
        # Seed old runs directly into state and persist via a no-op event? No: put real events for replay parity.
        # Verify reduce.cleanup_runs directly against the 200-run state first, then verify full Daemon + Log replay.
        seeded = d.state.put(*old_runs, judge_run)
        assert [r["id"] for r in reduce.cleanup_runs(seeded, "lane-a")] == [owner_a]
        assert reduce.cleanup_runs(seeded, "lane-a") == [
            {
                "id": owner_a,
                "role": "owner",
                "host": "local",
                "pid": 2101,
                "outcome": None,
                "result": None,
                "released": None,
            }
        ]

        # Now add 200 real logged finished local runs on lane-a so Log.replay(rebuild=True) covers them too.
        for i in range(200):
            role = ("research", "operator", "find", "review")[i % 4]
            out_k, out_r = old_outcomes[i % len(old_outcomes)]
            d.submit("task", ask_a, {"brief": f"old local {i}", "role": role})
            rid = next(r.id for r in d.state.live(Run) if r.about == f"task-{d.state.seq}")
            d.submit("run.started", rid, {"host": "local", "stream": f"/s/h-{i}.jsonl", "pid": 3000 + i})
            if out_k == "stopped":
                d.submit("task.stopped", d.state[rid].about, {"why": "earlier"})
            d.submit("run.ended", rid, {"outcome": out_k, "result": out_r})
            if d.state[d.state[rid].about].open:
                d.submit("task.stopped", d.state[rid].about, {"why": "clear retry"})
                for rr in [r.id for r in d.state.live(Run) if r.about == d.state[rid].about]:
                    d.submit("run.ended", rr, {"outcome": "stopped", "result": "stopped: clear retry"})

        # Add 1 side run, 1 operator run, 1 research run (will all uncertain-stop with owner_a = 4 total),
        # plus 1 cleanly stopped local run that must be excluded once stopped.
        d.submit("owner.said", "https://acme.slack.com/archives/C1/p77", {"text": "quick question", "channel": "C1"})
        side_ask = f"ask-{d.state.seq}"
        d.submit("judge.answered", side_ask, {"question": "route", "lane": "lane-a", "channel": "C1"})
        side_a = d.state[side_ask].front
        assert side_a is not None
        d.submit("run.started", side_a, {"host": "local", "stream": "/s/sa.jsonl", "pid": 2102})

        d.submit("task", ask_a, {"brief": "op work", "role": "operator"})
        op_a = next(r.id for r in d.state.live(Run) if r.about == f"task-{d.state.seq}")
        d.submit("run.started", op_a, {"host": "local", "stream": "/s/opa.jsonl", "pid": 2103})

        d.submit("task", ask_a, {"brief": "res work", "role": "research"})
        res_a = next(r.id for r in d.state.live(Run) if r.about == f"task-{d.state.seq}")
        d.submit("run.started", res_a, {"host": "local", "stream": "/s/resa.jsonl", "pid": 2104})

        d.submit("task", ask_a, {"brief": "clean local", "role": "research"})
        clean_a = next(r.id for r in d.state.live(Run) if r.about == f"task-{d.state.seq}")
        d.submit("run.started", clean_a, {"host": "local", "stream": "/s/cleana.jsonl", "pid": 2001})

        ctask = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        assert d.state["lane-ops"].run is None
        assert reduce.cleanup_waiting(d.state, "lane-a")

        # Cleanly stopped local run ends -> excluded from cleanup_runs immediately.
        d.submit("run.ended", clean_a, {"outcome": "stopped", "result": "stopped: halt"})
        assert clean_a not in {r["id"] for r in reduce.cleanup_runs(d.state, "lane-a")}

        # Four uncertain stops: owner_a and op_a via HEARTBEAT_LIMIT deadline.fired; side_a and res_a via run.ended.
        for rid in (owner_a, op_a):
            for _ in range(reduce.HEARTBEAT_LIMIT):
                d.submit("deadline.fired", rid, {"deadline": d.state[rid].wait.deadline})
            assert not d.state[rid].open and d.state[rid].outcome == "lost"
            assert d.state["lane-ops"].run is None

        d.submit("run.ended", side_a, {"outcome": "lost", "result": "lost: stop did not finish"})
        assert d.state["lane-ops"].run is None
        d.submit("run.ended", res_a, {"outcome": "lost", "result": "lost: stop did not finish"})

        # All four processed singly via ONE cleanup operator run, with ZERO extra owner turns on lane-ops!
        assert d.state["lane-ops"].run is None
        c_runs = [r for r in d.state.of(Run) if r.about == ctask]
        assert len(c_runs) == 1 and c_runs[0].open and c_runs[0].role == "operator"

        expected = [
            {
                "id": owner_a,
                "role": "owner",
                "host": "local",
                "pid": 2101,
                "outcome": "lost",
                "result": "lost: stop did not finish",
                "released": None,
            },
            {
                "id": side_a,
                "role": "side",
                "host": "local",
                "pid": 2102,
                "outcome": "lost",
                "result": "lost: stop did not finish",
                "released": None,
            },
            {
                "id": op_a,
                "role": "operator",
                "host": "local",
                "pid": 2103,
                "outcome": "lost",
                "result": "lost: stop did not finish",
                "released": None,
            },
            {
                "id": res_a,
                "role": "research",
                "host": "local",
                "pid": 2104,
                "outcome": "lost",
                "result": "lost: stop did not finish",
                "released": None,
            },
        ]
        assert run.projection(d.state, ctask)["cleanup_runs"] == expected
        c_eff = next(e for _, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == c_runs[0].id)
        prompt_body = json.loads(run.prompt(d.state, c_eff.data))
        assert prompt_body["projection"]["cleanup_runs"] == expected

        # Duplicate endings (both run.ended and deadline.fired) on uncertain and cleanly stopped runs are ignored!
        for rid in (owner_a, side_a, op_a, res_a, clean_a):
            d.submit("run.ended", rid, {"outcome": "lost", "result": "lost: stop did not finish"})
            d.submit("deadline.fired", rid, {"deadline": 9999.0})
        assert d.state[clean_a].outcome == "stopped"
        assert reduce.cleanup_runs(d.state, "lane-a") == expected
        assert d.state["lane-ops"].run is None

        # Finish the single cleanup operator run -> wakes lane-ops ONCE total (no four extra owner turns).
        d.submit("run.ended", c_runs[0].id, {"outcome": "ok", "result": "reported all four pids"})
        ops_owners = [r for r in d.state.of(Run) if r.role == "owner" and r.lane == "lane-ops"]
        assert len(ops_owners) == 1 and ops_owners[0].open

        assert Log(db_path).replay(rebuild=True) == d.state
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_uncertain_stop_compact_event_operator_pid_live_and_cold_notifications_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db_path = tmp_path / "log.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-ops", {"channel": "C0"})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "work"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        owner_a = d.state["lane-a"].run
        assert owner_a is not None
        d.submit("run.ended", owner_a, {"outcome": "ok"})

        d.submit("task", ask_a, {"brief": "op 1", "role": "operator"})
        r_cold = next(r.id for r in d.state.live(Run) if r.about == f"task-{d.state.seq}")
        d.submit("task", ask_a, {"brief": "op 2", "role": "operator"})
        r_live = next(r.id for r in d.state.live(Run) if r.about == f"task-{d.state.seq}")
        d.submit("task", ask_a, {"brief": "op 3", "role": "operator"})
        r_carry = next(r.id for r in d.state.live(Run) if r.about == f"task-{d.state.seq}")

        # Stop lane-a, close unstarted runs at CHECK_LEASE, and finish the initial cleanup -> cleanup_waiting=False.
        ctask = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        for rid in (r_cold, r_live, r_carry):
            d.submit("deadline.fired", rid, {"deadline": d.state[rid].wait.deadline})
        c_run = next(r.id for r in d.state.live(Run) if r.about == ctask)
        d.submit("run.ended", c_run, {"outcome": "ok", "result": "initially clean"})
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        assert d.state["lane-ops"].run is None and not reduce.cleanup_waiting(d.state, "lane-a")

        # 1. Cold notification via HEARTBEAT_LIMIT deadline.fired on an operator run with pid=3101.
        d.submit("run.started", r_cold, {"host": "local", "stream": "/s/rc.jsonl", "pid": 3101})
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        assert d.state["lane-ops"].run is None
        d.log.db.execute("delete from outbox")
        for _ in range(reduce.HEARTBEAT_LIMIT):
            d.submit("deadline.fired", r_cold, {"deadline": d.state[r_cold].wait.deadline})
        unc_seq = d.state.seq
        cold_ops = d.state["lane-ops"].run
        assert cold_ops is not None and d.state[r_cold].outcome == "lost" and d.state[r_cold].pid == 3101

        ev_cold = d.log.events([unc_seq])[0]
        assert run.returned(d.state, ev_cold) == {
            "run": r_cold,
            "pid": 3101,
            "outcome": "lost",
            "result": "lost: stop did not finish",
        }
        cold_eff = next(e for _, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == cold_ops)
        cold_events = json.loads(run.prompt(d.state, cold_eff.data))["events"]
        assert len(cold_events) == 1
        assert {k: cold_events[0][k] for k in ("run", "pid", "outcome", "result")} == {
            "run": r_cold,
            "pid": 3101,
            "outcome": "lost",
            "result": "lost: stop did not finish",
        }

        # Duplicate ending on r_cold is ignored while lane-ops is live or cold.
        d.submit("run.ended", r_cold, {"outcome": "lost", "result": "lost: stop did not finish"})
        assert d.state[cold_ops].inbox == ()

        # 2. Live notification via HEARTBEAT_LIMIT deadline.fired while lane-ops has live owner run cold_ops.
        d.submit("run.started", r_live, {"host": "local", "stream": "/s/rl.jsonl", "pid": 3201})
        assert d.state["lane-ops"].run == cold_ops
        d.answer({"kind": "inbox", "subject": cold_ops, "data": {}})  # drain run.started notice
        for _ in range(reduce.HEARTBEAT_LIMIT):
            d.submit("deadline.fired", r_live, {"deadline": d.state[r_live].wait.deadline})
        assert d.state["lane-ops"].run == cold_ops
        inbox = d.answer({"kind": "inbox", "subject": cold_ops, "data": {}})
        assert inbox == {
            "items": [{"kind": "deadline.fired", "text": f"{r_live} pid=3201 lost: lost: stop did not finish"}]
        }
        # Reading inbox cleared it, so ending cold_ops does not spawn a redundant cold wake.
        d.submit("run.ended", cold_ops, {"outcome": "ok"})
        assert d.state["lane-ops"].run is None

        # 3. Unread live inbox carry-over via run.ended -> wakes cold owner with compact (run, pid, outcome, result).
        d.submit("run.started", r_carry, {"host": "local", "stream": "/s/rcar.jsonl", "pid": 3301})
        live_ops2 = d.state["lane-ops"].run
        assert live_ops2 is not None
        d.submit("run.ended", r_carry, {"outcome": "lost", "result": "lost: stop did not finish"})
        carry_seq = d.state.seq
        assert carry_seq in d.state[live_ops2].inbox and carry_seq in d.state[live_ops2].wakes
        d.log.db.execute("delete from outbox")
        d.submit("run.ended", live_ops2, {"outcome": "ok"})
        cold_ops2 = d.state["lane-ops"].run
        assert cold_ops2 is not None and cold_ops2 != live_ops2
        eff2 = next(e for _, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == cold_ops2)
        carry_ev = next(e for e in json.loads(run.prompt(d.state, eff2.data))["events"] if e["seq"] == carry_seq)
        assert {k: carry_ev[k] for k in ("run", "pid", "outcome", "result")} == {
            "run": r_carry,
            "pid": 3301,
            "outcome": "lost",
            "result": "lost: stop did not finish",
        }
        assert reduce.cleanup_runs(d.state, "lane-a") == [
            {
                "id": r_cold,
                "role": "operator",
                "host": "local",
                "pid": 3101,
                "outcome": "lost",
                "result": "lost: stop did not finish",
                "released": None,
            },
            {
                "id": r_live,
                "role": "operator",
                "host": "local",
                "pid": 3201,
                "outcome": "lost",
                "result": "lost: stop did not finish",
                "released": None,
            },
            {
                "id": r_carry,
                "role": "operator",
                "host": "local",
                "pid": 3301,
                "outcome": "lost",
                "result": "lost: stop did not finish",
                "released": None,
            },
        ]

        assert Log(db_path).replay(rebuild=True) == d.state
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)
