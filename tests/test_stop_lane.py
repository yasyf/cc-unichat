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
    Release,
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
        assert rel_id not in d.state.subjects and reduce.verified(d.state, d.state[rid], "w-claimed")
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
                "released": "failed",
            }
        ]
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)

    # 4. Late launch on a terminal run while cleanup is waiting stays closed, releases once, and blocks cleanup.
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
        r1_finished = d3.state[r1].finished
        assert not d3.state[r1].open and r1_finished == 3000.0 and d3.state[ctask].wait == until(r2)
        # Late launch arrives for terminal r1 before cleanup dispatches -> stays closed, releases once, blocks ctask!
        d3.log.db.execute("delete from outbox")
        d3.submit("run.started", r1, {"host": "bx_1", "workspace": "w-1", "stream": "/s/r1.jsonl", "pid": 10})
        rel1 = f"release-{r1}"
        assert not d3.state[r1].open and d3.state[r1].wait is None and d3.state[r1].finished == r1_finished
        assert d3.state[r1].outcome == "stopped" and d3.state[r1].workspace is None
        assert d3.state[r1].host == "bx_1" and d3.state[r1].pid == 10 and d3.state[r1].stream == "/s/r1.jsonl"
        assert d3.state[rel1].open and d3.state[rel1].workspace == "w-1"
        assert d3.state[ctask].wait == until(rel1, r2) and d3.state["lane-a"].run is None
        pending = [e for _, e in d3.log.pending()]
        assert Effect("run.stop", {"run": r1}) in pending
        assert Effect("host.release", {"release": rel1, "stream": "/s/r1.jsonl"}) in pending
        # Duplicate late run.started and late run.ended on terminal r1 are no-ops (no second ending or release).
        d3.log.db.execute("delete from outbox")
        d3.submit("run.started", r1, {"host": "bx_1", "workspace": "w-1", "stream": "/s/r1.jsonl", "pid": 10})
        d3.submit("run.ended", r1, {"outcome": "lost", "result": "should be ignored"})
        assert d3.log.pending() == [] and d3.state[r1].outcome == "stopped" and d3.state[r1].finished == r1_finished
        d3.submit("run.ended", r2, {"outcome": "stopped", "result": "stopped: halt"})
        d3.submit("host.released", f"release-{r2}", {"host": "bx_2", "workspace": "w-2"})
        assert not any(r.about == ctask for r in d3.state.of(Run))
        assert d3.state[ctask].wait == until(rel1)
        d3.submit("host.released", rel1, {"host": "bx_1", "workspace": "w-1"})
        assert any(r.about == ctask and r.open for r in d3.state.of(Run))
        proj = run.projection(d3.state, ctask)
        assert len(proj["cleanup_runs"]) == 2
        assert {r["id"]: (r["workspace"], r["released"], r["host"], r["pid"]) for r in proj["cleanup_runs"]} == {
            r1: ("w-1", True, "bx_1", 10),
            r2: ("w-2", True, "bx_2", 20),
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
        d1.submit("task", ask_a, {"brief": "still open local", "role": "research"})
        rid_open = next(r.id for r in d1.state.live(Run) if r.role == "research" and r.id != rid)
        open_stream = tmp_path / "open.jsonl"
        open_stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        d1.submit("run.started", rid_open, {"host": "local", "stream": str(open_stream), "pid": 88888})

        async with await d1.listen(tmp_path / "ccu.sock"):
            res = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop-lane", "lane-a", "halt research", "--owner", META], env={}
            )
            assert res.exit_code == 0, res.output
            out = json.loads(res.output)
            assert set(out) == {"seq", "cleanup"}
        assert d1.state["lane-a"].stopped == "halt research" and d1.state["lane-a"].cleanup_owner == META
        d1.submit("deadline.fired", rid, {"deadline": d1.state[rid].wait.deadline})
        orig_finished = d1.state[rid].finished
        assert not d1.state[rid].open and d1.state[rid].outcome == "stopped" and orig_finished == 100.0
        assert not any(k.startswith("host.lost") for k in d1.state.defects)

        # Clear outbox before late start so rid_open's run.stop must be re-emitted on restart while rid keeps its
        # durably queued run.stop from late run.started without reopening!
        d1.log.db.execute("delete from outbox")
        stream = tmp_path / "late.jsonl"
        stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        d1.submit("run.started", rid, {"host": "local", "stream": str(stream), "pid": 99999})
        assert not d1.state[rid].open and d1.state[rid].wait is None and d1.state[rid].finished == orig_finished
        assert d1.state[rid].stream == str(stream) and d1.state[rid].pid == 99999
        assert d1.state["lane-a"].run is None
    finally:
        await _close(d1)

    d2 = Daemon(Log(db_path), _noop_executors(), now=lambda: 200.0)
    try:
        assert d2.state["lane-a"].stopped == "halt research" and d2.state["lane-a"].cleanup_owner == META
        d2.started()
        assert not d2.state[rid].open and d2.state[rid].finished == orig_finished
        pending = d2.log.pending()
        assert any(e.kind == "run.stop" and e.data["run"] == rid for _, e in pending)
        assert any(e.kind == "run.stop" and e.data["run"] == rid_open for _, e in pending)
        assert not any(e.kind in ("run.check", "run.follow") and e.data["run"] in (rid, rid_open) for _, e in pending)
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
        assert d.state.defects["host.unreleased"] == 1

        # Durable retry still completes cleanly once the provider eventually destroys the workspace.
        d.submit("host.released", rel_id, {"host": "bx_1", "workspace": "w-stuck"})
        assert rel_id not in d.state.subjects and reduce.verified(d.state, d.state[rid], "w-stuck")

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
            ctasks = sorted(
                (t for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-late"),
                key=lambda t: hosts.seq(t.id),
            )
            if fire < hosts.RELEASE_TRIES:
                assert len(ctasks) == 2 and ctasks[1].open and ctasks[1].wait == until(rel_late)
                assert not any(r.about == ctasks[1].id for r in d.state.of(Run))
                assert d.state["lane-ops"].run is None
            elif fire == hosts.RELEASE_TRIES:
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
        assert d.state.defects["host.unreleased"] == 2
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
        assert rel1 not in d1.state.subjects and reduce.verified(d1.state, d1.state[r1], "w-ret-q")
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
    assert s.state[ra].claims == {"w-shared": f"xfer:{rb}"} and not reduce.verified(s.state, s.state[ra], "w-shared")
    assert reduce.cleanup_runs(s.state, "lane-a") == [
        {
            "id": ra,
            "role": "builder",
            "outcome": "stopped",
            "host": "bx_1",
            "pid": 2,
            "released": "transferred",
            "workspace": "w-shared",
            "holder": rb,
        }
    ]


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
        assert reduce.verified(d1.state, d1.state[rid], "w-held") and not reduce.verified(
            d1.state, d1.state[rid], "w-2"
        )
        assert d1.state[ctask].wait == until(rid)

        # Now r1 ends -> primary release-r1 (w-2) fails 3 times -> cleanup reports w-2="failed", w-held=True!
        d1.submit("run.ended", rid, {"outcome": "stopped", "result": "stopped: halt"})
        rel_main = f"release-{rid}"
        assert d1.state[ctask].wait == until(rel_main)
        for _ in range(hosts.RELEASE_TRIES):
            d1.submit("deadline.fired", rel_main, {"deadline": d1.state[rel_main].wait.deadline})
        assert not reduce.verified(d1.state, d1.state[rid], "w-2")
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
        assert reduce.verified(d2.state, d2.state[rid], "w-2") and not reduce.verified(
            d2.state, d2.state[rid], "w-held"
        )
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
                "released": "releasing",
                "workspace": "w-ho",
            }
        ]
        d3.submit("host.released", rel_ho, {"host": "bx_1", "workspace": "w-ho"})
        assert reduce.verified(d3.state, d3.state[rid], "w-ho") and any(
            r.about == ctask and r.open for r in d3.state.of(Run)
        )
        assert run.projection(d3.state, ctask)["cleanup_runs"] == [
            {
                "id": rid,
                "role": "builder",
                "host": None,
                "pid": None,
                "outcome": "stopped",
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
        # Now held claim w-held4 succeeds! It MUST NOT mark w-ret4 released or hide w-ret4 from retained()!
        d4.submit("host.released", rel_h4, {"host": "bx_1", "workspace": "w-held4"})
        assert (
            not reduce.verified(d4.state, d4.state[rid], "w-ret4") and reduce.retained(d4.state, tid) == d4.state[rid]
        )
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
        assert rel_id not in d1.state.subjects and reduce.verified(d1.state, d1.state[rid], "w-enospc")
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
        r1_fin = d3.state[r1].finished
        assert not d3.state[r1].open and d3.state[ctask].wait == until(r2) and d3.state["lane-ops"].run is None

        # Late start for terminal r1 while ctask is waiting -> stays closed, stops pid 201, preserves discovery,
        # WITHOUT reopening r1 or redundantly waking lane-ops or lane-a!
        d3.log.db.execute("delete from outbox")
        d3.submit("run.started", r1, {"host": "local", "stream": "/s/loc1.jsonl", "pid": 201})
        assert not d3.state[r1].open and d3.state[r1].wait is None and d3.state[r1].finished == r1_fin
        assert d3.state[r1].host == "local" and d3.state[r1].pid == 201
        assert any(e.kind == "run.stop" and e.data["run"] == r1 for _, e in d3.log.pending())
        assert d3.state[ctask].wait == until(r2) and d3.state["lane-ops"].run is None and d3.state["lane-a"].run is None

        # r2 fails local stop ("stop did not finish") while ctask is waiting -> NO redundant owner wake;
        # ctask starts immediately and reports BOTH r1 (late pid 201) and r2 (lost pid 202)!
        d3.submit("run.ended", r2, {"outcome": "lost", "result": "lost: stop did not finish"})
        c_run = next(r for r in d3.state.live(Run) if r.about == ctask)
        assert d3.state["lane-ops"].run is None
        rows = run.projection(d3.state, ctask)["cleanup_runs"]
        assert any(row["id"] == r1 and row["host"] == "local" and row["pid"] == 201 for row in rows)
        assert any(
            row["id"] == r2 and row["host"] == "local" and row["pid"] == 202 and row["outcome"] == "lost"
            for row in rows
        )
        d3.submit("run.ended", c_run.id, {"outcome": "ok", "result": "reported"})
        d3.submit("run.ended", d3.state["lane-ops"].run, {"outcome": "ok"})
        assert d3.state["lane-ops"].run is None

        # Now ctask has ALREADY FINISHED (cleanup_waiting=False). Late start on terminal rb MUST keep rb closed
        # (never reopen or reset finished) and wake lane-ops ONCE; late run.ended on closed rb is a no-op!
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
        rb_fin = d3.state[rb].finished
        cb_run = next(r for r in d3.state.live(Run) if r.about == ctask_b)
        d3.submit("run.ended", cb_run.id, {"outcome": "ok", "result": "clean"})
        d3.submit("run.ended", d3.state["lane-ops"].run, {"outcome": "ok"})
        assert d3.state["lane-ops"].run is None

        d3.log.db.execute("delete from outbox")
        d3.submit("run.started", rb, {"host": "local", "stream": "/s/lateb.jsonl", "pid": 303})
        assert not d3.state[rb].open and d3.state[rb].wait is None and d3.state[rb].finished == rb_fin
        assert d3.state[rb].outcome == "stopped" and d3.state[rb].pid == 303 and d3.state[rb].late_local is True
        assert any(e.kind == "run.stop" and e.data["run"] == rb for _, e in d3.log.pending())
        # Durable cleanup task created ONCE on lane-ops (not merely an ephemeral owner wake); lane-b never wakes!
        ctasks_b = [t for t in d3.state.live(Task) if t.needs.get("cleanup_for") == "lane-b"]
        assert len(ctasks_b) == 1 and ctasks_b[0].lane == "lane-ops" and d3.state["lane-b"].run is None
        cb2_run = next(r for r in d3.state.live(Run) if r.about == ctasks_b[0].id)
        assert any(
            row["id"] == rb and row["host"] == "local" and row["pid"] == 303
            for row in run.projection(d3.state, ctasks_b[0].id)["cleanup_runs"]
        )
        d3.submit("run.ended", rb, {"outcome": "lost", "result": "lost: stop did not finish"})
        assert d3.state[rb].outcome == "stopped" and d3.state[rb].finished == rb_fin
        assert len([t for t in d3.state.live(Task) if t.needs.get("cleanup_for") == "lane-b"]) == 1
        d3.submit("run.ended", cb2_run.id, {"outcome": "ok", "result": "reported late local"})
        d3.submit("run.ended", d3.state["lane-ops"].run, {"outcome": "ok"})
        assert d3.state["lane-ops"].run is None and d3.state["lane-b"].run is None
        assert Log(tmp_path / "r5c.db").replay(rebuild=True) == d3.state
        assert dangling(d3.state) == [] and stalled(d3.state) == []
    finally:
        await _close(d3)


async def test_119974_p1_late_run_started_during_and_after_cleanup_never_reopens_or_double_ends(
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

    clock = [1000.0]
    db_path = tmp_path / "p1.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 6})
        for ln, ch in (("lane-a", "C1"), ("lane-c", "C2"), ("lane-o", "C3"), ("lane-live", "C4"), ("lane-sh", "C5")):
            d.submit("lane.configured", ln, {"channel": ch})
        for ln, ch in (("lane-ops", "C8"), ("lane-ops2", "C9")):
            d.submit("lane.configured", ln, {"channel": ch})

        # 1. Box late run.started DURING cleanup while cleanup task is running (cleanup_waiting=False).
        d.submit("lane.asked", "lane-a", {"text": "build during"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_a, {"brief": "box during", "role": "builder"})
        r_box = next(r.id for r in d.state.live(Run) if r.lane == "lane-a" and r.role == "builder")
        ctask_a = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        clock[0] = d.state[r_box].wait.deadline
        d.submit("deadline.fired", r_box, {"deadline": clock[0]})
        box_fin = d.state[r_box].finished
        assert not d.state[r_box].open and box_fin == clock[0] and d.state[r_box].outcome == "stopped"
        assert any(r.about == ctask_a and r.open for r in d.state.of(Run))
        assert d.state["lane-ops"].run is None

        box_stream = tmp_path / "late-box.jsonl"
        box_stream.write_text(
            json.dumps({"type": "ccu.start", "host": "bx_1", "workspace": "w-during", "step": "ccu-step-d"}) + "\n"
        )
        d.log.db.execute("delete from outbox")
        clock[0] += 50.0
        d.submit("run.started", r_box, {"host": "bx_1", "workspace": "w-during", "stream": str(box_stream), "pid": 401})
        rel_box = f"release-{r_box}"
        assert not d.state[r_box].open and d.state[r_box].wait is None and d.state[r_box].finished == box_fin
        assert d.state[r_box].outcome == "stopped" and d.state[r_box].workspace is None
        assert d.state[r_box].host == "bx_1" and d.state[r_box].pid == 401 and d.state[r_box].stream == str(box_stream)
        assert d.state[rel_box].open and d.state[rel_box].workspace == "w-during"
        # Creates durable follow-up cleanup task waiting on rel_box and running ctask_a; stopped lane-a never wakes.
        ctasks_a = [t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]
        assert len(ctasks_a) == 2 and d.state["lane-a"].run is None

        stop_id, stop_eff = next(
            (eid, e) for eid, e in d.log.pending() if e.kind == "run.stop" and e.data["run"] == r_box
        )
        rel_eid, rel_eff = next(
            (eid, e) for eid, e in d.log.pending() if e.kind == "host.release" and e.data["release"] == rel_box
        )
        # Execute real run.stop and host.release through Daemon.execute: zero second run.ended, destroy once!
        d.executors = _noop_executors(**{"run.stop": run.stop, "host.release": run.release})
        await d.execute(stop_id, stop_eff)
        await d.execute(rel_eid, rel_eff)
        d.executors = _noop_executors()
        ended_rows = d.log.page("kind = 'run.ended' and subject = ?", 0, d.state.seq + 1, 50, (r_box,))
        assert ended_rows == []
        assert destroyed == ["w-during"] and rel_box not in d.state.subjects
        assert reduce.verified(d.state, d.state[r_box], "w-during") and reduce.verified(d.state, d.state[r_box])
        assert [r for r in reduce.cleanup_runs(d.state, "lane-a") if r["id"] == r_box] == [
            {
                "id": r_box,
                "role": "builder",
                "outcome": "stopped",
                "host": "bx_1",
                "pid": 401,
                "released": True,
                "workspace": "w-during",
            }
        ]
        # Duplicate late run.started is a complete no-op (no release, no wake, no extra cleanup task).
        d.log.db.execute("delete from outbox")
        d.submit("run.started", r_box, {"host": "bx_1", "workspace": "w-during", "stream": str(box_stream), "pid": 401})
        assert d.log.pending() == [] and d.state["lane-ops"].run is None and d.state["lane-a"].run is None
        assert len([t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 2
        # Finish ctask_a -> follow-up task dispatches; finish it too before moving to section 2.
        d.submit("run.ended", next(r.id for r in d.state.live(Run) if r.about == ctask_a), {"outcome": "ok"})
        follow_a = next(t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a")
        d.submit("run.ended", next(r.id for r in d.state.live(Run) if r.about == follow_a.id), {"outcome": "ok"})
        while d.state["lane-ops"].run:
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

        # 2. Cursor late run.started AFTER cleanup completed and owner transferred (lane-ops -> lane-ops2).
        d.submit("lane.asked", "lane-c", {"text": "cursor after"})
        ask_c = next(a.id for a in d.state.live(Ask) if a.lane == "lane-c")
        d.submit("run.ended", d.state["lane-c"].run, {"outcome": "ok"})
        d.submit("task", ask_c, {"brief": "cur impl", "role": "implement", "repo": "o/r"})
        r_cur = next(r.id for r in d.state.live(Run) if r.lane == "lane-c" and r.role == "implement")
        ctask_c = d.answer({"kind": "lane.stopped", "subject": "lane-c", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        clock[0] = d.state[r_cur].wait.deadline
        d.submit("deadline.fired", r_cur, {"deadline": clock[0]})
        cur_fin = d.state[r_cur].finished
        c_run_c = next(r.id for r in d.state.live(Run) if r.about == ctask_c)
        d.submit("run.ended", c_run_c, {"outcome": "ok", "result": "clean"})
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire", "owner": "lane-ops2"}})
        for t in [t for t in d.state.live(Task) if t.lane == "lane-ops2"]:
            for rr in [r for r in d.state.live(Run) if r.about == t.id]:
                d.submit("run.ended", rr.id, {"outcome": "ok"})
        if d.state["lane-ops2"].run:
            d.submit("run.ended", d.state["lane-ops2"].run, {"outcome": "ok"})
        assert d.state["lane-ops2"].run is None

        cur_stream = tmp_path / "late-cur2.jsonl"
        cur_stream.write_text(
            json.dumps(
                {
                    "type": "ccu.start",
                    "driver": CURSOR,
                    "host": f"{CURSOR}:bc-late2",
                    "agent_id": "bc-late2",
                    "run_id": "cr-late2",
                }
            )
            + "\n"
        )
        d.log.db.execute("delete from outbox")
        clock[0] += 25.0
        d.submit("run.started", r_cur, {"host": f"{CURSOR}:bc-late2", "stream": str(cur_stream), "pid": None})
        rel_cur = f"release-{r_cur}"
        assert not d.state[r_cur].open and d.state[r_cur].wait is None and d.state[r_cur].finished == cur_fin
        assert d.state[r_cur].outcome == "stopped" and d.state[rel_cur].open
        pending_cur = [e for _, e in d.log.pending()]
        assert Effect("run.stop", {"run": r_cur}) in pending_cur
        # Cursor archive stays spaced by RELEASE_LEASE (never immediate alongside cancel).
        assert not any(e.kind == "host.release" and e.data["release"] == rel_cur for e in pending_cur)
        # Durable cleanup task on lane-ops2 waits on rel_cur; stopped lanes never wake.
        ctask_c2 = next(t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-c")
        assert ctask_c2.lane == "lane-ops2" and ctask_c2.wait == until(rel_cur)
        assert d.state["lane-ops"].run is None and d.state["lane-c"].run is None

        cur_stop_id, cur_stop_eff = next(
            (eid, e) for eid, e in d.log.pending() if e.kind == "run.stop" and e.data["run"] == r_cur
        )
        d.executors = _noop_executors(**{"run.stop": run.stop, "host.release": run.release})
        await d.execute(cur_stop_id, cur_stop_eff)
        assert cancelled == ["/v1/agents/bc-late2/runs/cr-late2/cancel"]
        assert d.log.page("kind = 'run.ended' and subject = ?", 0, d.state.seq + 1, 50, (r_cur,)) == []
        clock[0] = d.state[rel_cur].wait.deadline
        d.submit("deadline.fired", rel_cur, {"deadline": clock[0]})
        cur_rel_id, cur_rel_eff = next(
            (eid, e) for eid, e in d.log.pending() if e.kind == "host.release" and e.data["release"] == rel_cur
        )
        await d.execute(cur_rel_id, cur_rel_eff)
        d.executors = _noop_executors()
        assert archived == ["/v1/agents/bc-late2/archive"] and rel_cur not in d.state.subjects
        assert reduce.verified(d.state, d.state[r_cur], "bc-late2") and reduce.verified(d.state, d.state[r_cur])
        assert any(r.about == ctask_c2.id and r.open for r in d.state.of(Run))
        assert [r for r in reduce.cleanup_runs(d.state, "lane-c") if r["id"] == r_cur] == [
            {
                "id": r_cur,
                "role": "implement",
                "outcome": "stopped",
                "host": f"{CURSOR}:bc-late2",
                "pid": None,
                "released": True,
                "agent": "bc-late2",
            }
        ]
        d.submit("run.ended", next(r.id for r in d.state.live(Run) if r.about == ctask_c2.id), {"outcome": "ok"})
        if d.state["lane-ops2"].run:
            d.submit("run.ended", d.state["lane-ops2"].run, {"outcome": "ok"})

        # 3. Owner run late run.started AFTER cleanup completed creates durable cleanup work once, never wakes stopped.
        d.submit("lane.asked", "lane-o", {"text": "owner late"})
        r_own = d.state["lane-o"].run
        assert r_own is not None
        ctask_o = d.answer(
            {"kind": "lane.stopped", "subject": "lane-o", "data": {"why": "halt", "owner": "lane-ops2"}}
        )["cleanup"]
        clock[0] = d.state[r_own].wait.deadline
        d.submit("deadline.fired", r_own, {"deadline": clock[0]})
        own_fin = d.state[r_own].finished
        assert not d.state[r_own].open and d.state["lane-o"].run is None
        co_run = next(r.id for r in d.state.live(Run) if r.about == ctask_o)
        d.submit("run.ended", co_run, {"outcome": "ok"})
        d.submit("run.ended", d.state["lane-ops2"].run, {"outcome": "ok"})
        assert d.state["lane-ops2"].run is None

        d.log.db.execute("delete from outbox")
        clock[0] += 10.0
        d.submit("run.started", r_own, {"host": "local", "stream": "/s/ro.jsonl", "pid": 707})
        assert not d.state[r_own].open and d.state[r_own].wait is None and d.state[r_own].finished == own_fin
        assert d.state[r_own].pid == 707 and d.state[r_own].late_local is True and d.state["lane-o"].run is None
        assert any(e.kind == "run.stop" and e.data["run"] == r_own for _, e in d.log.pending())
        ctask_o2 = next(t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-o")
        assert ctask_o2.lane == "lane-ops2"
        d.submit("run.ended", next(r.id for r in d.state.live(Run) if r.about == ctask_o2.id), {"outcome": "ok"})
        d.submit("run.ended", d.state["lane-ops2"].run, {"outcome": "ok"})

        # 4. Shared workspace late run.started on terminal Box run transfers to actual holder (never False or True).
        d.submit("lane.asked", "lane-live", {"text": "live owner"})
        ask_live = next(a.id for a in d.state.live(Ask) if a.lane == "lane-live")
        d.submit("run.ended", d.state["lane-live"].run, {"outcome": "ok"})
        d.submit("task", ask_live, {"brief": "hold shared", "role": "builder"})
        r_live = next(r.id for r in d.state.live(Run) if r.lane == "lane-live" and r.role == "builder")
        d.submit("run.started", r_live, {"host": "bx_9", "workspace": "w-shared", "stream": "/s/live.jsonl", "pid": 9})

        d.submit("lane.asked", "lane-sh", {"text": "late shared"})
        ask_sh = next(a.id for a in d.state.live(Ask) if a.lane == "lane-sh")
        d.submit("run.ended", d.state["lane-sh"].run, {"outcome": "ok"})
        d.submit("task", ask_sh, {"brief": "late shared", "role": "builder"})
        r_sh = next(r.id for r in d.state.live(Run) if r.lane == "lane-sh" and r.role == "builder")
        ctask_sh = d.answer(
            {"kind": "lane.stopped", "subject": "lane-sh", "data": {"why": "halt", "owner": "lane-ops2"}}
        )["cleanup"]
        clock[0] = d.state[r_sh].wait.deadline
        d.submit("deadline.fired", r_sh, {"deadline": clock[0]})
        sh_fin = d.state[r_sh].finished
        d.submit("run.ended", next(r.id for r in d.state.live(Run) if r.about == ctask_sh), {"outcome": "ok"})
        d.submit("run.ended", d.state["lane-ops2"].run, {"outcome": "ok"})

        d.submit("run.started", r_sh, {"host": "bx_9", "workspace": "w-shared", "stream": "/s/sh.jsonl", "pid": 19})
        assert not d.state[r_sh].open and d.state[r_sh].finished == sh_fin and d.state[r_sh].workspace is None
        assert f"release-{r_sh}" not in d.state.subjects
        assert d.state[r_sh].claims == {"w-shared": f"xfer:{r_live}"} and not reduce.verified(d.state, d.state[r_sh])
        assert [r for r in reduce.cleanup_runs(d.state, "lane-sh") if r["id"] == r_sh] == [
            {
                "id": r_sh,
                "role": "builder",
                "outcome": "stopped",
                "host": "bx_9",
                "pid": 19,
                "released": "transferred",
                "workspace": "w-shared",
                "holder": r_live,
            }
        ]
        assert Log(db_path).replay(rebuild=True) == d.state
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_119974_p2_failed_retry_fires_tally_once_even_after_meta_closes_prior_ask_and_owner_transfer(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "p2.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 8})
        for ln, ch in (("lane-s1", "C1"), ("lane-s2", "C2"), ("lane-c", "C3"), ("lane-d", "C4")):
            d.submit("lane.configured", ln, {"channel": ch})
        for ln, ch in (("lane-ops", "C8"), ("lane-ops2", "C9")):
            d.submit("lane.configured", ln, {"channel": ch})

        # 1. Two prior obligations fail RELEASE_TRIES times -> lane-meta opens a host.unreleased defect ask.
        seed_rels: list[str] = []
        for idx, ln in enumerate(("lane-s1", "lane-s2"), start=1):
            d.submit("lane.asked", ln, {"text": f"seed {idx}"})
            ask_id = next(a.id for a in d.state.live(Ask) if a.lane == ln)
            d.submit("run.ended", d.state[ln].run, {"outcome": "ok"})
            d.submit("task", ask_id, {"brief": f"seed box {idx}", "role": "builder"})
            rid = next(r.id for r in d.state.live(Run) if r.lane == ln and r.role == "builder")
            d.submit(
                "run.started",
                rid,
                {"host": f"bx_{idx}", "workspace": f"w-seed-{idx}", "stream": f"/s/{idx}.jsonl", "pid": idx},
            )
            d.submit("run.ended", rid, {"outcome": "ok"})
            rel_id = f"release-{rid}"
            seed_rels.append(rel_id)
            for _ in range(hosts.RELEASE_TRIES):
                d.submit("deadline.fired", rel_id, {"deadline": d.state[rel_id].wait.deadline})
        assert d.state.defects["host.unreleased"] == 2
        meta_asks = [a for a in d.state.live(Ask) if a.lane == META]
        assert len(meta_asks) == 1
        prior_meta_ask = meta_asks[0].id

        # Close prior lane-meta defect ask so meta.tallied resets defect.ask=None, tasked=2.
        d.submit("say", prior_meta_ask, {"doc": {"blocks": [{"kind": "text", "text": "fixed prior"}]}, "done": True})
        done_post = next(p.id for p in d.state.of(Post) if p.about == prior_meta_ask and p.done)
        d.submit("post.published", done_post, {"ref": "https://acme.slack.com/archives/CM/p1"})
        for rr in [r for r in d.state.live(Run) if r.lane == META]:
            d.submit("run.ended", rr.id, {"outcome": "ok"})
        assert not d.state[prior_meta_ask].open

        # Additional fires (4..8) on the two already-exhausted seed releases tally ZERO new defects or meta asks!
        for rel_id in seed_rels:
            for _ in range(5):
                d.submit("deadline.fired", rel_id, {"deadline": d.state[rel_id].wait.deadline})
        assert d.state.defects["host.unreleased"] == 2
        assert [a.id for a in d.state.of(Ask) if a.lane == META] == [prior_meta_ask]

        # 2. Single obligation on stopped lane-c transfers owner mid-retry (lane-ops -> lane-ops2) and fires 10 times.
        d.submit("lane.asked", "lane-c", {"text": "build c"})
        ask_c = next(a.id for a in d.state.live(Ask) if a.lane == "lane-c")
        d.submit("run.ended", d.state["lane-c"].run, {"outcome": "ok"})
        d.submit("task", ask_c, {"brief": "box c", "role": "builder"})
        r_c = next(r.id for r in d.state.live(Run) if r.lane == "lane-c" and r.role == "builder")
        d.submit("run.started", r_c, {"host": "bx_c", "workspace": "w-c", "stream": "/s/c.jsonl", "pid": 55})
        ctask1 = d.answer(
            {"kind": "lane.stopped", "subject": "lane-c", "data": {"why": "halt c", "owner": "lane-ops"}}
        )["cleanup"]
        d.submit("run.ended", r_c, {"outcome": "stopped", "result": "stopped: halt c"})
        rel_c = f"release-{r_c}"
        assert d.state[ctask1].wait == until(rel_c)

        # Fires 1..2 before transfer -> durable retries, no defect, no cleanup dispatch.
        for fire in (1, 2):
            d.log.db.execute("delete from outbox")
            d.submit("deadline.fired", rel_c, {"deadline": d.state[rel_c].wait.deadline})
            assert d.state[rel_c].tries == fire and d.state.defects["host.unreleased"] == 2
            assert any(e.kind == "host.release" and e.data["release"] == rel_c for _, e in d.log.pending())
            assert not any(r.about == ctask1 for r in d.state.of(Run))

        # Owner lane-ops stops mid-retry -> transfers cleanup ownership of lane-c to lane-ops2!
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops", "owner": "lane-ops2"}})
        assert not d.state[ctask1].open and d.state["lane-c"].cleanup_owner == "lane-ops2"
        ctask2 = next(t.id for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-c")
        assert d.state[ctask2].lane == "lane-ops2" and d.state[ctask2].wait == until(rel_c)
        # Finish lane-ops's own cleanup task on lane-ops2 so lane-ops2 is idle before fire 3.
        for t in [t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-ops"]:
            for rr in [r for r in d.state.live(Run) if r.about == t.id]:
                d.submit("run.ended", rr.id, {"outcome": "ok"})
        if d.state["lane-ops2"].run:
            d.submit("run.ended", d.state["lane-ops2"].run, {"outcome": "ok"})
        assert d.state["lane-ops2"].run is None

        # Fires 3..10 on rel_c: ONLY fire 3 tallies 1 defect (2->3) & signals cleanup ONCE on lane-ops2!
        for fire in range(3, 11):
            d.log.db.execute("delete from outbox")
            d.submit("deadline.fired", rel_c, {"deadline": d.state[rel_c].wait.deadline})
            assert d.state[rel_c].open and d.state[rel_c].tries == fire
            assert any(e.kind == "host.release" and e.data["release"] == rel_c for _, e in d.log.pending())
            assert d.state.defects["host.unreleased"] == 3
            assert [a.id for a in d.state.of(Ask) if a.lane == META] == [prior_meta_ask]
            assert d.state["lane-ops"].run is None and d.state["lane-c"].run is None
            if fire == hosts.RELEASE_TRIES:
                c_run = next(r for r in d.state.live(Run) if r.about == ctask2)
                assert any(
                    row["id"] == r_c and row.get("workspace") == "w-c" and row["released"] == "failed"
                    for row in run.projection(d.state, ctask2)["cleanup_runs"]
                )
                d.submit("run.ended", c_run.id, {"outcome": "ok", "result": "reported w-c"})
                assert d.state["lane-ops2"].run is not None
                d.submit("run.ended", d.state["lane-ops2"].run, {"outcome": "ok"})
                assert d.state["lane-ops2"].run is None
            else:
                assert d.state["lane-ops2"].run is None
                assert len([t for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-c"]) == 2

        # Stopping lane-ops2 without --owner after ctask2 finished transfers lane-c owner to MAIN without
        # regenerating cleanup, and fire 11 still retries durably with zero extra defects or wakes.
        d.answer({"kind": "lane.stopped", "subject": "lane-ops2", "data": {"why": "retire ops2"}})
        assert d.state["lane-c"].cleanup_owner == MAIN
        assert len([t for t in d.state.of(Task) if t.needs.get("cleanup_for") == "lane-c"]) == 2
        d.submit("deadline.fired", rel_c, {"deadline": d.state[rel_c].wait.deadline})
        assert d.state[rel_c].tries == 11 and d.state.defects["host.unreleased"] == 3

        # 3. A second distinct obligation (lane-d) failing 8 times DOES add 1 defect (3->4) and earns 1 new meta ask!
        d.submit("lane.asked", "lane-d", {"text": "build d"})
        ask_d = next(a.id for a in d.state.live(Ask) if a.lane == "lane-d")
        d.submit("run.ended", d.state["lane-d"].run, {"outcome": "ok"})
        d.submit("task", ask_d, {"brief": "box d", "role": "builder"})
        r_d = next(r.id for r in d.state.live(Run) if r.lane == "lane-d" and r.role == "builder")
        d.submit("run.started", r_d, {"host": "bx_d", "workspace": "w-d", "stream": "/s/d.jsonl", "pid": 56})
        d.answer({"kind": "lane.stopped", "subject": "lane-d", "data": {"why": "halt d"}})
        d.submit("run.ended", r_d, {"outcome": "stopped", "result": "stopped: halt d"})
        rel_d = f"release-{r_d}"
        for _ in range(8):
            d.submit("deadline.fired", rel_d, {"deadline": d.state[rel_d].wait.deadline})
        assert d.state.defects["host.unreleased"] == 4
        assert len([a for a in d.state.of(Ask) if a.lane == META]) == 2

        # Durable retry on rel_c still finishes cleanly once provider succeeds after 11 retries.
        d.submit("host.released", rel_c, {"host": "bx_c", "workspace": "w-c"})
        assert rel_c not in d.state.subjects and reduce.verified(d.state, d.state[r_c], "w-c")
        assert Log(db_path).replay(rebuild=True) == d.state
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_119974_p3_overlapping_claims_stale_shared_receipts_pre_stop_success_and_workspace_independence(
    tmp_path: Path,
) -> None:
    def setup_held_run(d: Daemon, lane: str, ch: str, ws: str) -> tuple[str, str, str]:
        d.submit("lane.configured", lane, {"channel": ch})
        d.submit("lane.asked", lane, {"text": f"work {lane}"})
        ask_id = next(a.id for a in d.state.live(Ask) if a.lane == lane)
        d.submit("task", ask_id, {"brief": f"box {lane}", "role": "builder"})
        tid = next(t.id for t in d.state.live(Task) if t.lane == lane)
        rid = next(r.id for r in d.state.live(Run) if r.about == tid)
        d.submit("run.ended", d.state[lane].run, {"outcome": "ok", "dollars": 1.0})
        d.submit(
            "run.held",
            rid,
            {"run": rid, "role": "builder", "about": tid, "lane": lane, "stream": f"/s/{ws}.jsonl", "workspace": ws},
        )
        return tid, rid, f"release-{rid}.{d.state.seq}"

    # 1. Live 444c31e dedupe/ownership transfer + pre-existing overlapping pairs (loaded before dedupe) in all orders.
    db1 = tmp_path / "p3a.db"
    d1 = Daemon(Log(db1), _noop_executors(), now=lambda: 1000.0)
    try:
        d1.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        d1.submit("lane.configured", "lane-ops", {"channel": "C0"})

        # 1a. Live 444c31e transfer: open run.started on same ws drops stale held Release immediately (never two live);
        # ending creates only primary Release; stale shared=True on dropped extra is a strict no-op!
        _, ra, rel_ha = setup_held_run(d1, "lane-a", "C1", "w-same-a")
        assert d1.state[ra].handed == frozenset({"w-same-a"}) and not reduce.verified(d1.state, d1.state[ra])
        d1.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 10.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        assert d1.state[ra].handed == frozenset()
        d1.submit("run.started", ra, {"host": "bx_1", "workspace": "w-same-a", "stream": "/s/a.jsonl", "pid": 11})
        assert rel_ha not in d1.state.subjects
        ctask_a = d1.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}}
        )["cleanup"]
        d1.submit("run.ended", ra, {"outcome": "stopped", "result": "stopped: halt"})
        rel_pa = f"release-{ra}"
        assert rel_pa in d1.state.subjects and rel_ha not in d1.state.subjects
        assert reduce.cleanup_runs(d1.state, "lane-a") == [
            {
                "id": ra,
                "role": "builder",
                "outcome": "stopped",
                "host": "bx_1",
                "pid": 11,
                "released": "releasing",
                "workspace": "w-same-a",
            }
        ]
        d1.submit("host.released", rel_pa, {"host": "bx_1", "workspace": "w-same-a"})
        assert reduce.verified(d1.state, d1.state[ra], "w-same-a") and reduce.verified(d1.state, d1.state[ra])
        assert hosts.cleanup_blockers(d1.state, "lane-a") == set()
        assert any(r.about == ctask_a and r.open for r in d1.state.of(Run))
        assert run.projection(d1.state, ctask_a)["cleanup_runs"] == [
            {
                "id": ra,
                "role": "builder",
                "outcome": "stopped",
                "host": "bx_1",
                "pid": 11,
                "released": True,
                "workspace": "w-same-a",
            }
        ]
        d1.submit("host.released", rel_ha, {"host": "bx_1", "workspace": "w-same-a", "shared": True})
        d1.submit("host.released", rel_pa, {"host": "bx_1", "workspace": "w-same-a", "shared": True})
        assert reduce.verified(d1.state, d1.state[ra], "w-same-a") and reduce.verified(d1.state, d1.state[ra])

        # 1b. Live 444c31e headerless retry dedupe: held claim + Stop + overlapping ENOSPC keeps ONE Release only.
        d1.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 2.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        _, rh, rel_h = setup_held_run(d1, "lane-h1", "C4", "w-hdr-1")
        d1.answer({"kind": "lane.stopped", "subject": "lane-h1", "data": {"why": "halt", "owner": "lane-ops"}})
        d1.submit("run.ended", rh, {"outcome": "unstarted", "result": "ENOSPC", "stream": "", "workspace": "w-hdr-1"})
        assert rel_h in d1.state.subjects and f"release-{rh}" not in d1.state.subjects
        assert not reduce.verified(d1.state, d1.state[rh]) and d1.state[rh].handed == frozenset({"w-hdr-1"})
        d1.submit("host.released", rel_h, {"host": None, "workspace": "w-hdr-1"})
        assert reduce.verified(d1.state, d1.state[rh], "w-hdr-1") and reduce.verified(d1.state, d1.state[rh])
        assert hosts.cleanup_blockers(d1.state, "lane-h1") == set()
        assert reduce.cleanup_runs(d1.state, "lane-h1")[0]["released"] is True
        d1.submit("host.released", rel_h, {"host": None, "workspace": "w-hdr-1", "shared": True})
        assert reduce.verified(d1.state, d1.state[rh], "w-hdr-1") and reduce.verified(d1.state, d1.state[rh])
        assert Log(db1).replay(rebuild=True) == d1.state
        assert dangling(d1.state) == [] and stalled(d1.state) == []
    finally:
        await _close(d1)

    # 1c. Pre-existing overlapping Release pairs (e.g. upgraded from pre-dedupe state) in ALL orders:
    #     - Order A (extra ok first): drops BOTH, claims True, released True, stale shared on primary is a no-op.
    #     - Order B (primary ok first): drops BOTH immediately, stale shared on extra is a no-op.
    #     - Order C (extra shared first): keeps primary open & released=None/"releasing", then ok -> True.
    #     - Order D (primary shared first): keeps extra open & released=None/"releasing", then ok -> True.
    #     - Headerless pair in both orders (ok first / shared first).
    for mode in ("extra-ok", "primary-ok", "extra-shared", "primary-shared", "hdr-ok", "hdr-shared"):
        sp = Story()
        sp("budget.configured", BUDGET, **(DEFAULT | {"caps": 6}))
        sp("lane.configured", "lane-p", channel="C1")
        sp("lane.asked", "lane-p", text=f"pair {mode}")
        ask_p = next(a.id for a in sp.state.live(Ask) if a.lane == "lane-p")
        sp("run.ended", sp.state["lane-p"].run, outcome="ok")
        sp("task", ask_p, brief=f"box {mode}", role="builder")
        rp = next(r.id for r in sp.state.live(Run) if r.role == "builder")
        ws = f"w-{mode}"
        is_hdr = mode.startswith("hdr-")
        if not is_hdr:
            sp("run.started", rp, host="bx_1", workspace=ws, stream=f"/s/{mode}.jsonl", pid=11)
        sp("lane.stopped", "lane-p", why="halt")
        if is_hdr:
            sp("run.ended", rp, outcome="unstarted", result="ENOSPC", stream="", workspace=ws)
        else:
            sp("run.ended", rp, outcome="stopped", result="stopped: halt")
        rel_prim, rel_extra = f"release-{rp}", f"release-{rp}.99"
        sp.state = sp.state.put(
            Release(id=rel_extra, wait=Wait(deadline=200.0), stream=f"/s/{mode}.jsonl", workspace=ws, seq=99)
        )
        assert [r["released"] for r in reduce.cleanup_runs(sp.state, "lane-p")] == ["releasing"]
        if mode in ("extra-ok", "hdr-ok"):
            sp("host.released", rel_extra, host=None if is_hdr else "bx_1", workspace=ws)
            assert rel_extra not in sp.state.subjects and rel_prim not in sp.state.subjects
            assert reduce.verified(sp.state, sp.state[rp], ws) and reduce.verified(sp.state, sp.state[rp])
            assert hosts.cleanup_blockers(sp.state, "lane-p") == set()
            sp("host.released", rel_prim, host=None if is_hdr else "bx_1", workspace=ws, shared=True)
            assert reduce.verified(sp.state, sp.state[rp], ws) and reduce.verified(sp.state, sp.state[rp])
        elif mode == "primary-ok":
            sp("host.released", rel_prim, host="bx_1", workspace=ws)
            assert rel_prim not in sp.state.subjects and rel_extra not in sp.state.subjects
            assert reduce.verified(sp.state, sp.state[rp], ws) and reduce.verified(sp.state, sp.state[rp])
            assert hosts.cleanup_blockers(sp.state, "lane-p") == set()
            sp("host.released", rel_extra, host="bx_1", workspace=ws, shared=True)
            assert reduce.verified(sp.state, sp.state[rp], ws) and reduce.verified(sp.state, sp.state[rp])
        else:
            first, second = (rel_extra, rel_prim) if mode == "extra-shared" else (rel_prim, rel_extra)
            sp("host.released", first, host=None if is_hdr else "bx_1", workspace=ws, shared=True)
            assert first not in sp.state.subjects and second in sp.state.subjects
            assert not reduce.verified(sp.state, sp.state[rp], ws)
            assert hosts.cleanup_blockers(sp.state, "lane-p") == {second}
            assert [r["released"] for r in reduce.cleanup_runs(sp.state, "lane-p")] == ["releasing"]
            sp("host.released", second, host=None if is_hdr else "bx_1", workspace=ws)
            assert reduce.verified(sp.state, sp.state[rp], ws) and reduce.verified(sp.state, sp.state[rp])
            assert [r["released"] for r in reduce.cleanup_runs(sp.state, "lane-p")] == [True]
        assert dangling(sp.state) == [] and stalled(sp.state) == []

    # 2. Stale shared receipts after success (Box primary, workspace-less, Cursor, retained loss).
    s = Story()
    s("budget.configured", BUDGET, **(DEFAULT | {"caps": 6}))
    s("lane.configured", "lane-s", channel="C1")
    s("lane.asked", "lane-s", text="stale receipts")
    ask_s = next(a.id for a in s.state.live(Ask) if a.lane == "lane-s")
    s("run.ended", s.state["lane-s"].run, outcome="ok")
    s("task", ask_s, brief="box stale", role="builder")
    t_box = next(t.id for t in s.state.live(Task) if t.brief == "box stale")
    r_box = next(r.id for r in s.state.live(Run) if r.about == t_box)
    s("run.started", r_box, host="bx_1", workspace="w-box", stream="/s/box.jsonl", pid=1)
    s("run.ended", r_box, outcome="lost")
    s("task", ask_s, brief="cur stale", role="implement", repo="o/r")
    r_cur = next(r.id for r in s.state.live(Run) if r.role == "implement")
    s("run.started", r_cur, host=f"{CURSOR}:bc-stale", stream="/s/cur.jsonl", pid=None)
    r_box_2 = next(r.id for r in s.state.live(Run) if r.about == t_box)
    s("lane.stopped", "lane-s", why="halt")
    s("run.ended", r_box_2, outcome="stopped")
    s("run.ended", r_cur, outcome="stopped")
    assert f"release-{r_box}" in s.state.subjects and f"release-{r_cur}" in s.state.subjects
    s("host.released", f"release-{r_box}", host="bx_1", workspace="w-box")
    s("host.released", f"release-{r_cur}", host=f"{CURSOR}:bc-stale", workspace="bc-stale")
    assert reduce.verified(s.state, s.state[r_box], "w-box") and reduce.retained(s.state, t_box) is None
    assert reduce.verified(s.state, s.state[r_cur], "bc-stale") and reduce.verified(s.state, s.state[r_cur])
    # Stale shared=True receipts (both with workspace and workspace-less) must NOT undo success or resurrect retained!
    s("host.released", f"release-{r_box}", host="bx_1", workspace="w-box", shared=True)
    s("host.released", f"release-{r_box}", host=None, workspace=None, shared=True)
    s("host.released", f"release-{r_cur}", host=f"{CURSOR}:bc-stale", workspace="bc-stale", shared=True)
    assert reduce.verified(s.state, s.state[r_box], "w-box") and reduce.verified(s.state, s.state[r_box])
    assert reduce.retained(s.state, t_box) is None
    assert reduce.verified(s.state, s.state[r_cur], "bc-stale") and reduce.verified(s.state, s.state[r_cur])
    assert {r["id"]: r["released"] for r in reduce.cleanup_runs(s.state, "lane-s") if r["id"] in (r_box, r_cur)} == {
        r_box: True,
        r_cur: True,
    }

    # 3. Claim success before Stop (held-only, held then different ws, held then reallocated same ws, primary).
    db2 = tmp_path / "p3b.db"
    d2 = Daemon(Log(db2), _noop_executors(), now=lambda: 2000.0)
    try:
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        # 3a. Held-only claim succeeds BEFORE Stop -> stop_lane closes held run with released=True!
        _, r_pre, rel_pre = setup_held_run(d2, "lane-pre", "C1", "w-pre")
        d2.submit("host.released", rel_pre, {"host": "bx_1", "workspace": "w-pre"})
        assert d2.state[r_pre].open and reduce.verified(d2.state, d2.state[r_pre], "w-pre")
        ctask_pre = d2.answer({"kind": "lane.stopped", "subject": "lane-pre", "data": {"why": "halt"}})["cleanup"]
        assert not d2.state[r_pre].open and reduce.verified(d2.state, d2.state[r_pre])
        assert hosts.cleanup_blockers(d2.state, "lane-pre") == set()
        assert run.projection(d2.state, ctask_pre)["cleanup_runs"] == [
            {
                "id": r_pre,
                "role": "builder",
                "outcome": "stopped",
                "host": None,
                "pid": None,
                "released": True,
                "workspace": "w-pre",
            }
        ]
        d2.submit("host.released", rel_pre, {"host": "bx_1", "workspace": "w-pre", "shared": True})
        assert reduce.verified(d2.state, d2.state[r_pre], "w-pre") and reduce.verified(d2.state, d2.state[r_pre])

        # 3b. Held claim succeeds BEFORE Stop, then run launches on DIFFERENT workspace w-live -> independent!
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 2.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        _, r_diff, rel_diff = setup_held_run(d2, "lane-diff", "C2", "w-pre-diff")
        d2.submit("host.released", rel_diff, {"host": "bx_1", "workspace": "w-pre-diff"})
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 20.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        d2.submit("run.started", r_diff, {"host": "bx_2", "workspace": "w-live", "stream": "/s/live.jsonl", "pid": 22})
        ctask_diff = d2.answer({"kind": "lane.stopped", "subject": "lane-diff", "data": {"why": "halt"}})["cleanup"]
        d2.submit("run.ended", r_diff, {"outcome": "stopped", "result": "stopped: halt"})
        assert hosts.cleanup_blockers(d2.state, "lane-diff") == {f"release-{r_diff}"}
        assert {row["workspace"]: row["released"] for row in reduce.cleanup_runs(d2.state, "lane-diff")} == {
            "w-live": "releasing",
            "w-pre-diff": True,
        }
        for _ in range(hosts.RELEASE_TRIES):
            d2.submit("deadline.fired", f"release-{r_diff}", {"deadline": d2.state[f"release-{r_diff}"].wait.deadline})
        assert {row["workspace"]: row["released"] for row in run.projection(d2.state, ctask_diff)["cleanup_runs"]} == {
            "w-live": "failed",
            "w-pre-diff": True,
        }

        # 3c. Held claim w-rec succeeds BEFORE Stop, then run launches on REALLOCATED SAME w-rec -> must NOT be
        # falsely marked released by the pre-start claim!
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 3.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        _, r_rec, rel_rec = setup_held_run(d2, "lane-rec", "C3", "w-rec")
        d2.submit("host.released", rel_rec, {"host": "bx_1", "workspace": "w-rec"})
        assert reduce.verified(d2.state, d2.state[r_rec], "w-rec")
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 30.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        d2.submit("run.started", r_rec, {"host": "bx_3", "workspace": "w-rec", "stream": "/s/rec.jsonl", "pid": 23})
        assert d2.state[r_rec].claims == {} and d2.state[r_rec].workspace == "w-rec"
        d2.answer({"kind": "lane.stopped", "subject": "lane-rec", "data": {"why": "halt"}})
        d2.submit("run.ended", r_rec, {"outcome": "stopped", "result": "stopped: halt"})
        assert hosts.cleanup_blockers(d2.state, "lane-rec") == {f"release-{r_rec}"}
        assert [row["released"] for row in reduce.cleanup_runs(d2.state, "lane-rec")] == ["releasing"]
        d2.submit("host.released", f"release-{r_rec}", {"host": "bx_3", "workspace": "w-rec"})
        assert reduce.verified(d2.state, d2.state[r_rec], "w-rec") and reduce.verified(d2.state, d2.state[r_rec])

        # 3d. Primary run completes & releases w-done BEFORE Stop -> Stop preserves verified and creates no Release.
        d2.submit("lane.configured", "lane-done", {"channel": "C4"})
        d2.submit("lane.asked", "lane-done", {"text": "done before stop"})
        ask_dn = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-done")
        d2.submit("run.ended", d2.state["lane-done"].run, {"outcome": "ok"})
        d2.submit("task", ask_dn, {"brief": "done box", "role": "builder"})
        r_dn = next(r.id for r in d2.state.live(Run) if r.lane == "lane-done" and r.role == "builder")
        d2.submit("run.started", r_dn, {"host": "bx_4", "workspace": "w-done", "stream": "/s/dn.jsonl", "pid": 24})
        d2.submit("run.ended", r_dn, {"outcome": "ok"})
        d2.submit("host.released", f"release-{r_dn}", {"host": "bx_4", "workspace": "w-done"})
        d2.answer({"kind": "lane.stopped", "subject": "lane-done", "data": {"why": "halt"}})
        assert f"release-{r_dn}" not in d2.state.subjects and reduce.verified(d2.state, d2.state[r_dn], "w-done")
        d2.submit("host.released", f"release-{r_dn}", {"host": "bx_4", "workspace": "w-done", "shared": True})
        assert reduce.verified(d2.state, d2.state[r_dn], "w-done") and reduce.verified(d2.state, d2.state[r_dn])

        # 4. Unrelated workspace independence (same run headerless + primary, and across runs on same lane).
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 4.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        _, r_ind, rel_ind1 = setup_held_run(d2, "lane-ind", "C5", "w-ind-1")
        ask_ind = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-ind")
        d2.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 40.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        d2.submit("task", ask_ind, {"brief": "second run", "role": "builder"})
        r_ind2 = next(r.id for r in d2.state.live(Run) if r.lane == "lane-ind" and r.id != r_ind)
        d2.submit(
            "run.started", r_ind2, {"host": "bx_5", "workspace": "w-ind-other", "stream": "/s/io.jsonl", "pid": 25}
        )
        d2.answer({"kind": "lane.stopped", "subject": "lane-ind", "data": {"why": "halt"}})
        d2.submit(
            "run.ended", r_ind, {"outcome": "unstarted", "result": "ENOSPC", "stream": "", "workspace": "w-ind-2"}
        )
        d2.submit("run.ended", r_ind2, {"outcome": "stopped", "result": "stopped: halt"})
        rel_ind2, rel_other = f"release-{r_ind}", f"release-{r_ind2}"
        assert hosts.cleanup_blockers(d2.state, "lane-ind") == {rel_ind1, rel_ind2, rel_other}
        # w-ind-1 succeeds: MUST NOT mark w-ind-2 or w-ind-other released or unblock them!
        d2.submit("host.released", rel_ind1, {"host": None, "workspace": "w-ind-1"})
        assert reduce.verified(d2.state, d2.state[r_ind], "w-ind-1") and not reduce.verified(d2.state, d2.state[r_ind])
        assert hosts.cleanup_blockers(d2.state, "lane-ind") == {rel_ind2, rel_other}
        # w-ind-2 gets shared=True with no live holder -> unverified (False); stale shared on w-ind-1 keeps True!
        d2.submit("host.released", rel_ind2, {"host": None, "workspace": "w-ind-2", "shared": True})
        d2.submit("host.released", rel_ind1, {"host": None, "workspace": "w-ind-1", "shared": True})
        assert reduce.verified(d2.state, d2.state[r_ind], "w-ind-1") and not reduce.verified(
            d2.state, d2.state[r_ind], "w-ind-2"
        )
        assert hosts.cleanup_blockers(d2.state, "lane-ind") == {rel_other}
        assert {row["workspace"]: row["released"] for row in reduce.cleanup_runs(d2.state, "lane-ind")} == {
            "w-ind-1": True,
            "w-ind-2": False,
            "w-ind-other": "releasing",
        }
        d2.submit("host.released", rel_other, {"host": "bx_5", "workspace": "w-ind-other"})
        assert reduce.verified(d2.state, d2.state[r_ind2], "w-ind-other")
        assert reduce.verified(d2.state, d2.state[r_ind], "w-ind-1") and not reduce.verified(
            d2.state, d2.state[r_ind], "w-ind-2"
        )
        assert Log(db2).replay(rebuild=True) == d2.state
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)


async def test_combined_handed_vs_released_recycled_and_ownership_transfer(tmp_path: Path) -> None:
    # 1. Recycled workspace after unhold under Stop (headerless ENOSPC and late run.started) clears stale True claim.
    for mode in ("headerless", "late-start"):
        db = tmp_path / f"rec-{mode}.db"
        d = Daemon(Log(db), _noop_executors(), now=lambda: 1000.0)
        try:
            d.submit(
                "budget.configured",
                BUDGET,
                {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 6},
            )
            d.submit("lane.configured", "lane-a", {"channel": "C1"})
            d.submit("lane.asked", "lane-a", {"text": f"rec {mode}"})
            ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
            d.submit("task", ask_a, {"brief": "box", "role": "builder"})
            tid = next(t.id for t in d.state.live(Task) if t.lane == "lane-a")
            rid = next(r.id for r in d.state.live(Run) if r.about == tid)
            d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok", "dollars": 1.0})
            d.submit(
                "run.held",
                rid,
                {
                    "run": rid,
                    "role": "builder",
                    "about": tid,
                    "lane": "lane-a",
                    "stream": "/s/1.jsonl",
                    "workspace": "w-r",
                },
            )
            rel1 = f"release-{rid}.{d.state.seq}"
            assert d.state[rid].handed == frozenset({"w-r"}) and not reduce.verified(d.state, d.state[rid], "w-r")
            d.submit("host.released", rel1, {"host": "bx_1", "workspace": "w-r"})
            assert reduce.verified(d.state, d.state[rid], "w-r")

            # Raise ceiling -> unholds rid (clears handed, preserves verified claim until recycled).
            d.submit(
                "budget.configured",
                BUDGET,
                {"ceilings": {"0": 10.0, "1": 10.0, "2": 10.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 6},
            )
            assert d.state[rid].handed == frozenset() and reduce.verified(d.state, d.state[rid], "w-r")
            ctask = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
            if mode == "headerless":
                d.submit(
                    "run.ended", rid, {"outcome": "unstarted", "result": "ENOSPC", "stream": "", "workspace": "w-r"}
                )
            else:
                d.submit("deadline.fired", rid, {"deadline": d.state[rid].wait.deadline})
                assert not d.state[rid].open and reduce.verified(d.state, d.state[rid], "w-r")
                d.submit("run.started", rid, {"host": "bx_2", "workspace": "w-r", "stream": "/s/2.jsonl", "pid": 77})
            rel2 = f"release-{rid}"
            assert rel2 in d.state.subjects and d.state[rel2].workspace == "w-r"
            assert d.state[rid].handed == frozenset({"w-r"}) and not reduce.verified(d.state, d.state[rid], "w-r")
            assert hosts.cleanup_blockers(d.state, "lane-a") == {rel2}
            assert [row["released"] for row in reduce.cleanup_runs(d.state, "lane-a")] == ["releasing"]
            if mode == "late-start":
                assert reduce.cleanup_runs(d.state, "lane-a")[0]["pid"] == 77
            d.submit("host.released", rel2, {"host": "bx_2", "workspace": "w-r"})
            assert reduce.verified(d.state, d.state[rid], "w-r") and reduce.verified(d.state, d.state[rid])
            assert hosts.cleanup_blockers(d.state, "lane-a") == set()
            assert any(r.about == ctask and r.open for r in d.state.of(Run))
            assert Log(db).replay(rebuild=True) == d.state
            assert dangling(d.state) == [] and stalled(d.state) == []
        finally:
            await _close(d)

    # 2. Ownership transfer while Release is open marks prior owner transferred to actual holder and unblocks cleanup.
    db2 = tmp_path / "xfer.db"
    d2 = Daemon(Log(db2), _noop_executors(), now=lambda: 2000.0)
    try:
        d2.submit("budget.configured", BUDGET, DEFAULT | {"caps": 6})
        d2.submit("lane.configured", "lane-a", {"channel": "C1"})
        d2.submit("lane.configured", "lane-b", {"channel": "C2"})
        d2.submit("lane.asked", "lane-a", {"text": "old owner"})
        d2.submit("lane.asked", "lane-b", {"text": "new owner"})
        ask_a = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-a")
        ask_b = next(a.id for a in d2.state.live(Ask) if a.lane == "lane-b")
        d2.submit("run.ended", d2.state["lane-a"].run, {"outcome": "ok"})
        d2.submit("run.ended", d2.state["lane-b"].run, {"outcome": "ok"})
        d2.submit("task", ask_a, {"brief": "first", "role": "builder"})
        r1 = next(r.id for r in d2.state.live(Run) if r.lane == "lane-a")
        d2.submit("run.started", r1, {"host": "bx_1", "workspace": "w-xfer", "stream": "/s/1.jsonl", "pid": 10})
        ctask = d2.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})["cleanup"]
        d2.submit("run.ended", r1, {"outcome": "stopped", "result": "stopped: halt"})
        assert f"release-{r1}" in d2.state.subjects and d2.state[ctask].wait == until(f"release-{r1}")

        d2.submit("task", ask_b, {"brief": "second", "role": "builder"})
        r2 = next(r.id for r in d2.state.live(Run) if r.lane == "lane-b")
        d2.submit("run.started", r2, {"host": "bx_1", "workspace": "w-xfer", "stream": "/s/2.jsonl", "pid": 20})
        assert f"release-{r1}" not in d2.state.subjects
        assert d2.state[r1].claims == {"w-xfer": f"xfer:{r2}"} and not reduce.verified(d2.state, d2.state[r1], "w-xfer")
        assert hosts.cleanup_blockers(d2.state, "lane-a") == set()
        assert any(r.about == ctask and r.open for r in d2.state.of(Run))
        assert run.projection(d2.state, ctask)["cleanup_runs"] == [
            {
                "id": r1,
                "role": "builder",
                "outcome": "stopped",
                "host": "bx_1",
                "pid": 10,
                "released": "transferred",
                "workspace": "w-xfer",
                "holder": r2,
            }
        ]
        # Stale host.released for dropped release-r1 is a strict no-op.
        d2.submit("host.released", f"release-{r1}", {"host": "bx_1", "workspace": "w-xfer", "shared": True})
        assert d2.state[r1].claims == {"w-xfer": f"xfer:{r2}"} and not reduce.verified(d2.state, d2.state[r1], "w-xfer")
        assert Log(db2).replay(rebuild=True) == d2.state
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)


async def test_review_127157_b1_no_tristate_released_and_derived_verified_for_box_and_cursor(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "b1.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 6})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "b1"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_a, {"brief": "box", "role": "builder"})
        d.submit("task", ask_a, {"brief": "cur", "role": "implement", "repo": "o/r"})
        r_box = next(r.id for r in d.state.live(Run) if r.role == "builder")
        r_cur = next(r.id for r in d.state.live(Run) if r.role == "implement")
        assert not hasattr(d.state[r_box], "released") and not hasattr(d.state[r_cur], "released")

        d.submit("run.started", r_box, {"host": "bx_1", "workspace": "w-b1", "stream": "/s/b1.jsonl", "pid": 11})
        d.submit("run.started", r_cur, {"host": f"{CURSOR}:bc-b1", "stream": "/s/c1.jsonl", "pid": None})
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})
        d.submit("run.ended", r_box, {"outcome": "stopped"})
        d.submit("run.ended", r_cur, {"outcome": "stopped"})
        assert not reduce.verified(d.state, d.state[r_box]) and not reduce.verified(d.state, d.state[r_cur])
        assert hosts.cleanup_blockers(d.state, "lane-a") == {f"release-{r_box}", f"release-{r_cur}"}

        d.submit("host.released", f"release-{r_box}", {"host": "bx_1", "workspace": "w-b1"})
        assert reduce.verified(d.state, d.state[r_box], "w-b1") and not reduce.verified(d.state, d.state[r_cur])
        d.submit("host.released", f"release-{r_cur}", {"host": f"{CURSOR}:bc-b1", "workspace": "bc-b1"})
        assert reduce.verified(d.state, d.state[r_cur], "bc-b1") and reduce.verified(d.state, d.state[r_cur])
        assert hosts.cleanup_blockers(d.state, "lane-a") == set()
        rows = {r["id"]: r for r in reduce.cleanup_runs(d.state, "lane-a")}
        assert rows[r_box]["released"] is True and rows[r_box]["workspace"] == "w-b1"
        assert rows[r_cur]["released"] is True and rows[r_cur]["agent"] == "bc-b1"
        assert Log(tmp_path / "b1.db").replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_review_127157_b2_folded_headerless_claim_blocks_and_settles_every_lane_and_isolates_generations(
    tmp_path: Path,
) -> None:
    # 2a. Headerless claim folded into another lane's pending Release after prior verified release:
    #     blocks & appears for EVERY affected lane, survives retry, settles all matching claims on receipt,
    #     and NEVER settles unrelated/older-generation claims.
    db1 = tmp_path / "b2a.db"
    d = Daemon(Log(db1), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        for ln, ch in (("lane-a", "C1"), ("lane-b", "C2"), ("lane-c", "C3"), ("lane-ops", "C9")):
            d.submit("lane.configured", ln, {"channel": ch})

        # lane-a: rA gets a held claim on w-fold and verifies it FIRST.
        d.submit("lane.asked", "lane-a", {"text": "fold a"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("task", ask_a, {"brief": "box a", "role": "builder"})
        ta = next(t.id for t in d.state.live(Task) if t.lane == "lane-a")
        ra = next(r.id for r in d.state.live(Run) if r.about == ta)
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok", "dollars": 1.0})
        d.submit(
            "run.held",
            ra,
            {
                "run": ra,
                "role": "builder",
                "about": ta,
                "lane": "lane-a",
                "stream": "/s/a0.jsonl",
                "workspace": "w-fold",
            },
        )
        rel_a0 = f"release-{ra}.{d.state.seq}"
        d.submit("host.released", rel_a0, {"host": "bx_1", "workspace": "w-fold"})
        assert reduce.verified(d.state, d.state[ra], "w-fold")

        # Raise ceiling -> rA unholds; lane-b runs rB on recycled w-fold; lane-c has unrelated old unverified w-fold.
        d.submit(
            "budget.configured",
            BUDGET,
            {"ceilings": {"0": 10.0, "1": 10.0, "2": 50.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 8},
        )
        d.submit("lane.asked", "lane-b", {"text": "fold b"})
        ask_b = next(a.id for a in d.state.live(Ask) if a.lane == "lane-b")
        d.submit("run.ended", d.state["lane-b"].run, {"outcome": "ok"})
        d.submit("task", ask_b, {"brief": "box b", "role": "builder"})
        rb = next(r.id for r in d.state.live(Run) if r.lane == "lane-b" and r.role == "builder")
        d.submit("run.started", rb, {"host": "bx_2", "workspace": "w-fold", "stream": "/s/b.jsonl", "pid": 20})

        d.submit("lane.asked", "lane-c", {"text": "unrelated gen"})
        ask_c = next(a.id for a in d.state.live(Ask) if a.lane == "lane-c")
        d.submit("run.ended", d.state["lane-c"].run, {"outcome": "ok"})
        d.submit("task", ask_c, {"brief": "box c", "role": "builder"})
        rc = next(r.id for r in d.state.live(Run) if r.lane == "lane-c" and r.role == "builder")
        d.submit("run.ended", rc, {"outcome": "unstarted", "result": "ENOSPC", "stream": "", "workspace": "w-fold"})
        # Note: rB is live on w-fold right now, so rc's claim transferred to rB (not pending on release-rB!).
        assert d.state[rc].claims == {"w-fold": f"xfer:{rb}"}

        # Stop lane-a and lane-b; rB ends -> opens release-rB (gen G) for w-fold.
        ctask_a = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        ctask_b = d.answer({"kind": "lane.stopped", "subject": "lane-b", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        d.submit("run.ended", rb, {"outcome": "stopped", "result": "stopped: halt"})
        rel_b = f"release-{rb}"
        gen_b = d.state[rel_b].gen
        assert rel_b in d.state.subjects and gen_b > 0

        # Now rA gets a NEW headerless ENOSPC claim on w-fold -> folds into pending release-rB!
        d.submit("run.ended", ra, {"outcome": "unstarted", "result": "ENOSPC", "stream": "", "workspace": "w-fold"})
        assert f"release-{ra}" not in d.state.subjects
        assert not reduce.verified(d.state, d.state[ra], "w-fold")
        assert hosts.cleanup_blockers(d.state, "lane-a") == {rel_b}
        assert hosts.cleanup_blockers(d.state, "lane-b") == {rel_b}
        assert d.state[ctask_a].wait == until(rel_b) and d.state[ctask_b].wait == until(rel_b)
        assert not any(r.about in (ctask_a, ctask_b) for r in d.state.of(Run))
        assert [r["released"] for r in reduce.cleanup_runs(d.state, "lane-a")] == ["releasing"]
        assert [r["released"] for r in reduce.cleanup_runs(d.state, "lane-b")] == ["releasing"]

        # Retry release-rB once (seq advances, gen stays gen_b) -> STILL blocks both lanes!
        d.submit("deadline.fired", rel_b, {"deadline": d.state[rel_b].wait.deadline})
        assert d.state[rel_b].gen == gen_b and d.state[rel_b].seq != gen_b
        assert hosts.cleanup_blockers(d.state, "lane-a") == {rel_b}
        assert hosts.cleanup_blockers(d.state, "lane-b") == {rel_b}

        # Receipt for release-rB settles BOTH rB and folded rA, unblocks BOTH cleanup tasks,
        # and leaves unrelated rc ("xfer:{rb}") untouched!
        d.submit("host.released", rel_b, {"host": "bx_2", "workspace": "w-fold"})
        assert rel_b not in d.state.subjects
        assert reduce.verified(d.state, d.state[ra], "w-fold") and reduce.verified(d.state, d.state[rb], "w-fold")
        assert d.state[rc].claims == {"w-fold": f"xfer:{rb}"} and not reduce.verified(d.state, d.state[rc], "w-fold")
        assert hosts.cleanup_blockers(d.state, "lane-a") == set()
        assert hosts.cleanup_blockers(d.state, "lane-b") == set()
        assert any(r.about == ctask_a and r.open for r in d.state.of(Run))
        assert any(r.about == ctask_b and r.open for r in d.state.of(Run))
        assert run.projection(d.state, ctask_a)["cleanup_runs"][0]["released"] is True
        assert run.projection(d.state, ctask_b)["cleanup_runs"][0]["released"] is True
        assert Log(db1).replay(rebuild=True) == d.state
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)

    # 2b. Folded claim failure exhaustion surfaces "failed" and unblocks EVERY affected lane.
    db2 = tmp_path / "b2b.db"
    d2 = Daemon(Log(db2), _noop_executors(), now=lambda: 2000.0)
    try:
        d2.submit("budget.configured", BUDGET, DEFAULT | {"caps": 8})
        for ln, ch in (("lane-a", "C1"), ("lane-b", "C2"), ("lane-ops", "C9")):
            d2.submit("lane.configured", ln, {"channel": ch})
        for ln in ("lane-a", "lane-b"):
            d2.submit("lane.asked", ln, {"text": f"fail {ln}"})
            ask = next(a.id for a in d2.state.live(Ask) if a.lane == ln)
            d2.submit("run.ended", d2.state[ln].run, {"outcome": "ok"})
            d2.submit("task", ask, {"brief": f"box {ln}", "role": "builder"})
        ra = next(r.id for r in d2.state.live(Run) if r.lane == "lane-a")
        rb = next(r.id for r in d2.state.live(Run) if r.lane == "lane-b")
        d2.submit("run.started", rb, {"host": "bx_2", "workspace": "w-fail-fold", "stream": "/s/b.jsonl", "pid": 2})
        ctask_a = d2.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}}
        )["cleanup"]
        ctask_b = d2.answer(
            {"kind": "lane.stopped", "subject": "lane-b", "data": {"why": "halt", "owner": "lane-ops"}}
        )["cleanup"]
        d2.submit("run.ended", rb, {"outcome": "stopped"})
        d2.submit(
            "run.ended", ra, {"outcome": "unstarted", "result": "ENOSPC", "stream": "", "workspace": "w-fail-fold"}
        )
        rel_b = f"release-{rb}"
        for _ in range(hosts.RELEASE_TRIES):
            d2.submit("deadline.fired", rel_b, {"deadline": d2.state[rel_b].wait.deadline})
        assert d2.state.defects["host.unreleased"] == 1
        assert hosts.cleanup_blockers(d2.state, "lane-a") == set()
        assert hosts.cleanup_blockers(d2.state, "lane-b") == set()
        assert any(r.about == ctask_a and r.open for r in d2.state.of(Run))
        assert any(r.about == ctask_b and r.open for r in d2.state.of(Run))
        assert run.projection(d2.state, ctask_a)["cleanup_runs"][0]["released"] == "failed"
        assert run.projection(d2.state, ctask_b)["cleanup_runs"][0]["released"] == "failed"
        assert Log(db2).replay(rebuild=True) == d2.state
    finally:
        await _close(d2)


async def test_review_127157_b3_live_shared_skip_transfers_to_actual_holder_box_and_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archived: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/archive"):
            archived.append(req.url.path)
            return httpx.Response(200, json={})
        raise AssertionError(req.url.path)

    cur_dir = tmp_path / "cur"
    cur_dir.mkdir()
    configure(cur_dir, monkeypatch, handler)
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"cursor_env": "app"}))

    d = Daemon(Log(tmp_path / "b3.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 8})
        for ln, ch in (("lane-live", "C1"), ("lane-cur", "C2"), ("lane-ops", "C9")):
            d.submit("lane.configured", ln, {"channel": ch})
        d.submit("lane.asked", "lane-live", {"text": "live cur"})
        ask_l = next(a.id for a in d.state.live(Ask) if a.lane == "lane-live")
        d.submit("run.ended", d.state["lane-live"].run, {"outcome": "ok"})
        d.submit("task", ask_l, {"brief": "live cur", "role": "implement", "repo": "o/r"})
        r_cur_live = next(r.id for r in d.state.live(Run) if r.lane == "lane-live")
        d.submit("run.started", r_cur_live, {"host": f"{CURSOR}:bc-sh", "stream": "/s/cl.jsonl", "pid": None})

        d.submit("lane.asked", "lane-cur", {"text": "stopped cur"})
        ask_c = next(a.id for a in d.state.live(Ask) if a.lane == "lane-cur")
        d.submit("run.ended", d.state["lane-cur"].run, {"outcome": "ok"})
        d.submit("task", ask_c, {"brief": "stopped cur", "role": "implement", "repo": "o/r"})
        r_cur_stop = next(r.id for r in d.state.live(Run) if r.lane == "lane-cur")
        cs = tmp_path / "cs.jsonl"
        cs.write_text(
            json.dumps({"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-sh", "agent_id": "bc-sh"}) + "\n"
        )
        d.submit("run.started", r_cur_stop, {"host": f"{CURSOR}:bc-sh", "stream": str(cs), "pid": None})
        ctask = d.answer({"kind": "lane.stopped", "subject": "lane-cur", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        d.submit("run.ended", r_cur_stop, {"outcome": "stopped"})
        rel_cur = f"release-{r_cur_stop}"
        kr, sr, dr = await run.release("1.0", Effect("host.release", {"release": rel_cur, "stream": str(cs)}), d.state)
        assert archived == [] and dr == {"host": f"{CURSOR}:bc-sh", "workspace": "bc-sh", "shared": True}
        d.submit(kr, sr, dr)
        assert rel_cur not in d.state.subjects and not reduce.verified(d.state, d.state[r_cur_stop])
        assert run.projection(d.state, ctask)["cleanup_runs"] == [
            {
                "id": r_cur_stop,
                "role": "implement",
                "outcome": "stopped",
                "host": f"{CURSOR}:bc-sh",
                "pid": None,
                "released": "transferred",
                "agent": "bc-sh",
                "holder": r_cur_live,
            }
        ]
        assert Log(tmp_path / "b3.db").replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_review_127157_b4_cleanup_runs_reports_unresolved_obligations_only_not_historical_unknowns(
    tmp_path: Path,
) -> None:
    d = Daemon(Log(tmp_path / "b4.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 8})
        d.submit("lane.configured", "lane-hist", {"channel": "C1"})
        d.submit("lane.configured", "lane-ops", {"channel": "C9"})
        d.submit("lane.asked", "lane-hist", {"text": "active"})
        ask_h = next(a.id for a in d.state.live(Ask) if a.lane == "lane-hist")
        d.submit("run.ended", d.state["lane-hist"].run, {"outcome": "ok"})

        # Seed 1,600 historical runs: local turns, pre-Stop unknown Box/Cursor runs, closed lost, old verified.
        hist: list[Any] = []
        for i in range(400):
            hist.append(
                Run(
                    id=f"run-{5000 + i}",
                    wait=None,
                    role="owner",
                    about="lane-hist",
                    lane="lane-hist",
                    host="local",
                    stream=f"/s/loc-{i}.jsonl",
                    pid=1000 + i,
                    outcome="ok",
                    finished=500.0,
                )
            )
            hist.append(
                Run(
                    id=f"run-{6000 + i}",
                    wait=None,
                    role="builder",
                    about="task-old",
                    lane="lane-hist",
                    host="bx_old",
                    workspace=f"w-hist-{i}",
                    stream=f"/s/box-{i}.jsonl",
                    pid=2000 + i,
                    outcome="ok",
                    finished=500.0,
                )
            )
            hist.append(
                Run(
                    id=f"run-{7000 + i}",
                    wait=None,
                    role="implement",
                    about="task-old",
                    lane="lane-hist",
                    host=f"{CURSOR}:bc-hist-{i}",
                    stream=f"/s/cur-{i}.jsonl",
                    outcome="ok",
                    finished=500.0,
                )
            )
        for i in range(200):
            hist.append(
                Task(
                    id=f"task-{8000 + i}",
                    wait=None,
                    ask=ask_h,
                    lane="lane-hist",
                    brief="closed lost",
                    outcome="lost",
                )
            )
            hist.append(
                Run(
                    id=f"run-{8000 + i}",
                    wait=None,
                    role="builder",
                    about=f"task-{8000 + i}",
                    lane="lane-hist",
                    host="bx_old",
                    workspace=f"w-lost-old-{i}",
                    stream=f"/s/lost-{i}.jsonl",
                    pid=3000 + i,
                    outcome="lost",
                    finished=500.0,
                )
            )
            hist.append(
                Run(
                    id=f"run-{9000 + i}",
                    wait=None,
                    role="builder",
                    about="task-old",
                    lane="lane-hist",
                    host="bx_old",
                    workspace=f"w-ver-old-{i}",
                    stream=f"/s/ver-{i}.jsonl",
                    pid=4000 + i,
                    outcome="ok",
                    finished=500.0,
                    claims={f"w-ver-old-{i}": "ok:1"},
                )
            )
        # Plus one genuine unresolved historical obligation: an exhausted failed Release (tries=3).
        r_stuck = Run(
            id="run-9999",
            wait=None,
            role="builder",
            about="task-old",
            lane="lane-hist",
            host="bx_stuck",
            workspace="w-stuck-hist",
            stream="/s/stuck.jsonl",
            pid=9999,
            outcome="ok",
            finished=500.0,
        )
        rel_stuck = Release(
            id="release-run-9999",
            wait=Wait(deadline=2000.0),
            stream="/s/stuck.jsonl",
            tries=hosts.RELEASE_TRIES,
            workspace="w-stuck-hist",
            seq=1,
            gen=1,
        )
        d.state = d.state.put(*hist, r_stuck, rel_stuck)

        # Add 3 active runs at Stop: one clean local, one local whose stop fails, one active Box.
        d.submit("task", ask_h, {"brief": "loc ok", "role": "research"})
        d.submit("task", ask_h, {"brief": "loc fail", "role": "research"})
        d.submit("task", ask_h, {"brief": "box live", "role": "builder"})
        r_loc_ok, r_loc_fail = sorted((r.id for r in d.state.live(Run) if r.role == "research"), key=hosts.seq)
        r_box = next(r.id for r in d.state.live(Run) if r.role == "builder")
        d.submit("run.started", r_loc_ok, {"host": "local", "stream": "/s/lo.jsonl", "pid": 11})
        d.submit("run.started", r_loc_fail, {"host": "local", "stream": "/s/lf.jsonl", "pid": 12})
        d.submit("run.started", r_box, {"host": "bx_live", "workspace": "w-live", "stream": "/s/bl.jsonl", "pid": 13})

        ctask = d.answer(
            {"kind": "lane.stopped", "subject": "lane-hist", "data": {"why": "halt", "owner": "lane-ops"}}
        )["cleanup"]
        d.submit("run.ended", r_loc_ok, {"outcome": "stopped", "result": "stopped: halt"})
        d.submit("run.ended", r_loc_fail, {"outcome": "lost", "result": "lost: stop did not finish"})
        d.submit("run.ended", r_box, {"outcome": "stopped", "result": "stopped: halt"})
        d.submit("host.released", f"release-{r_box}", {"host": "bx_live", "workspace": "w-live"})

        rows = run.projection(d.state, ctask)["cleanup_runs"]
        assert {r["id"]: r["released"] for r in rows} == {
            r_loc_fail: None,
            r_box: True,
            "run-9999": "failed",
        }
        assert len(rows) == 3
    finally:
        await _close(d)


async def test_review_127157_b5_late_local_launch_creates_durable_cleanup_once_and_next_owner_inherits(
    tmp_path: Path,
) -> None:
    db = tmp_path / "b5.db"
    d = Daemon(Log(db), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 6})
        for ln, ch in (("lane-a", "C1"), ("lane-ops", "C2"), ("lane-ops2", "C3")):
            d.submit("lane.configured", ln, {"channel": ch})
        d.submit("lane.asked", "lane-a", {"text": "late loc"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_a, {"brief": "loc", "role": "research"})
        r_loc = next(r.id for r in d.state.live(Run) if r.lane == "lane-a" and r.role == "research")

        ctask1 = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})[
            "cleanup"
        ]
        d.submit("deadline.fired", r_loc, {"deadline": d.state[r_loc].wait.deadline})
        d.submit("run.ended", next(r.id for r in d.state.live(Run) if r.about == ctask1), {"outcome": "ok"})
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        assert d.state["lane-ops"].run is None

        # Late local launch AFTER cleanup finished creates durable cleanup Task ONCE (not just an owner wake).
        d.submit("run.started", r_loc, {"host": "local", "stream": "/s/loc-late.jsonl", "pid": 4242})
        ctasks = [t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]
        assert len(ctasks) == 1 and ctasks[0].lane == "lane-ops"
        assert d.state[r_loc].pid == 4242 and d.state[r_loc].late_local is True
        assert d.state["lane-a"].run is None

        # Duplicate run.started (with different or None pid) and late run.ended are strict no-ops; PID stays 4242!
        d.submit("run.started", r_loc, {"host": "local", "stream": "/s/loc-late.jsonl", "pid": None})
        d.submit("run.ended", r_loc, {"outcome": "lost", "result": "lost: stop did not finish"})
        assert d.state[r_loc].pid == 4242
        assert len([t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1

        # Owner lane-ops stops BEFORE finishing ctasks[0] -> next owner lane-ops2 MUST inherit durable cleanup!
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire", "owner": "lane-ops2"}})
        assert not d.state[ctasks[0].id].open
        inherited = [t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]
        assert len(inherited) == 1 and inherited[0].lane == "lane-ops2"
        assert d.state["lane-a"].cleanup_owner == "lane-ops2"
        assert any(
            row["id"] == r_loc and row["host"] == "local" and row["pid"] == 4242
            for row in run.projection(d.state, inherited[0].id)["cleanup_runs"]
        )
        assert d.state["lane-a"].run is None and d.state["lane-ops"].run is None

        # Owner lane-ops2 stops without replacement -> MAIN inherits durable cleanup and preserves pid=4242!
        d.answer({"kind": "lane.stopped", "subject": "lane-ops2", "data": {"why": "retire2"}})
        inherited2 = [t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]
        assert len(inherited2) == 1 and inherited2[0].lane == MAIN
        assert any(
            row["id"] == r_loc and row["host"] == "local" and row["pid"] == 4242
            for row in run.projection(d.state, inherited2[0].id)["cleanup_runs"]
        )
        assert d.state["lane-a"].run is None and d.state["lane-ops"].run is None and d.state["lane-ops2"].run is None

        # Restart without rebuild AND full rebuild both match identically.
        assert Log(db).replay(rebuild=True) == d.state
        restarted = Daemon(Log(db), _noop_executors(), now=lambda: 1000.0)
        try:
            assert restarted.state == d.state
        finally:
            await _close(restarted)
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_review_127157_b6_spend_unhold_rechecks_cleanup_blockers_and_preserves_original_pid(
    tmp_path: Path,
) -> None:
    # 6a. Cleanup run held on spend -> late blocker arrives -> spend ceiling raised while blocker still live ->
    #     MUST NOT unhold/dispatch early -> blocker clears -> NOW dispatches once! (Plus reverse order.)
    for raise_first in (True, False):
        db = tmp_path / f"b6-{raise_first}.db"
        d = Daemon(Log(db), _noop_executors(), now=lambda: 1000.0)
        try:
            d.submit(
                "budget.configured",
                BUDGET,
                {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 6},
            )
            d.submit("lane.configured", "lane-a", {"channel": "C1"})
            d.submit("lane.configured", "lane-ops", {"channel": "C2"})
            d.submit("lane.asked", "lane-a", {"text": "spend hold"})
            ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
            d.submit("task", ask_a, {"brief": "box", "role": "builder"})
            r_box = next(r.id for r in d.state.live(Run) if r.lane == "lane-a" and r.role == "builder")
            # Hit rank-2 spend ceiling ($1.00) when lane-a owner turn ends.
            d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok", "dollars": 1.0})

            ctask = d.answer(
                {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}}
            )["cleanup"]
            d.submit("deadline.fired", r_box, {"deadline": d.state[r_box].wait.deadline})
            # Cleanup task schedules r_clean, which spend.gate holds on BUDGET!
            r_clean = next(r.id for r in d.state.live(Run) if r.about == ctask)
            assert d.state[r_clean].held is not None and d.state[r_clean].wait == until(BUDGET)

            # While r_clean is held on spend, late Box run.started opens release-r_box!
            d.log.db.execute("delete from outbox")
            d.submit(
                "run.started", r_box, {"host": "bx_1", "workspace": "w-late", "stream": "/s/late.jsonl", "pid": 55}
            )
            rel_late = f"release-{r_box}"
            assert rel_late in d.state.subjects
            assert d.state[r_clean].held is not None and d.state[r_clean].wait == until(rel_late)
            assert not any(e.kind == "run.start" and e.data["run"] == r_clean for _, e in d.log.pending())
            assert len([t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1

            if raise_first:
                # Raising spend ceiling while rel_late is STILL live MUST NOT unhold or dispatch r_clean early!
                d.log.db.execute("delete from outbox")
                d.submit(
                    "budget.configured",
                    BUDGET,
                    {"ceilings": {"0": 10.0, "1": 10.0, "2": 50.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 6},
                )
                assert d.state[r_clean].held is not None and d.state[r_clean].wait == until(rel_late)
                assert not any(e.kind == "run.start" and e.data["run"] == r_clean for _, e in d.log.pending())

                # Once rel_late finishes, r_clean unholds and dispatches ONCE!
                d.submit("host.released", rel_late, {"host": "bx_1", "workspace": "w-late"})
                assert d.state[r_clean].held is None
                starts = [e for _, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == r_clean]
                assert len(starts) == 1
            else:
                # Reverse order: rel_late clears while still over budget -> returns to waiting on BUDGET!
                d.log.db.execute("delete from outbox")
                d.submit("host.released", rel_late, {"host": "bx_1", "workspace": "w-late"})
                assert d.state[r_clean].held is not None and d.state[r_clean].wait == until(BUDGET)
                assert not any(e.kind == "run.start" and e.data["run"] == r_clean for _, e in d.log.pending())

                # Raising ceiling now dispatches r_clean ONCE!
                d.submit(
                    "budget.configured",
                    BUDGET,
                    {"ceilings": {"0": 10.0, "1": 10.0, "2": 50.0}, "meta": 0.15, "zone": DEFAULT["zone"], "caps": 6},
                )
                assert d.state[r_clean].held is None
                starts = [e for _, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == r_clean]
                assert len(starts) == 1

            assert Log(db).replay(rebuild=True) == d.state
            assert dangling(d.state) == [] and stalled(d.state) == []
        finally:
            await _close(d)

    # 6b. Original PID is preserved across duplicate run.started (None or different PID) and run.alive (None PID).
    d3 = Daemon(Log(tmp_path / "b6-pid.db"), _noop_executors(), now=lambda: 2000.0)
    try:
        d3.submit("budget.configured", BUDGET, DEFAULT)
        d3.submit("lane.configured", "lane-p", {"channel": "C1"})
        d3.submit("lane.asked", "lane-p", {"text": "pid keep"})
        r_own = d3.state["lane-p"].run
        assert r_own is not None
        d3.submit("run.started", r_own, {"host": "local", "stream": "/s/p.jsonl", "pid": 7777})
        assert d3.state[r_own].pid == 7777
        d3.submit("run.started", r_own, {"host": "local", "stream": "/s/p.jsonl", "pid": None})
        d3.submit("run.started", r_own, {"host": "local", "stream": "/s/p.jsonl", "pid": 8888})
        d3.submit("run.alive", r_own, {"pid": None, "progress": "working"})
        assert d3.state[r_own].pid == 7777
        assert Log(tmp_path / "b6-pid.db").replay(rebuild=True) == d3.state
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
