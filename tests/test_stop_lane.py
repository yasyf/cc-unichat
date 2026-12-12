from __future__ import annotations

import asyncio
import json
import time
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
            assert d.state["o/r#2"].open and d.state["o/r#2"].queued == "def5678"
            assert Effect("change.read", {"change": "o/r#2", "head": "def5678"}) in [e for _, e in d.log.pending()]
            assert d.state["lane-ops"].run is None
            d.log.db.execute("delete from outbox")
            d.submit(
                "change.read",
                "o/r#2",
                {
                    "head": "def5678",
                    "asked": "def5678",
                    "state": "open",
                    "queued": False,
                    "read_seq": d.state.seq,
                    "title": "PR",
                    "body": "",
                    "base": "main",
                    "branch": "feat",
                    "files": [],
                    "comments": [],
                    "checks": {},
                },
            )
            assert d.state["o/r#2"].status == "open"
        elif mode == "landing_error":
            d.submit("change.landing", "o/r#2", {"head": "def5678", "error": "evicted by trunk"})
            assert d.state["o/r#2"].open and d.state["o/r#2"].queued == "def5678"
            assert Effect("change.read", {"change": "o/r#2", "head": "def5678"}) in [e for _, e in d.log.pending()]
            assert d.state["lane-ops"].run is None
            d.log.db.execute("delete from outbox")
            d.submit(
                "change.read",
                "o/r#2",
                {
                    "head": "def5678",
                    "asked": "def5678",
                    "state": "open",
                    "queued": False,
                    "read_seq": d.state.seq,
                    "title": "PR",
                    "body": "",
                    "base": "main",
                    "branch": "feat",
                    "files": [],
                    "comments": [],
                    "checks": {},
                },
            )
            assert d.state["o/r#2"].status == "open"
        elif mode == "landing_held":
            d.submit("change.landing", "o/r#2", {"head": "def5678", "held": "conflicts", "holder": "conflict"})
            assert d.state["o/r#2"].open and d.state["o/r#2"].queued == "def5678"
            assert d.state["o/r#2"].ready is False and d.state["o/r#2"].why == "conflicts"
            assert Effect("change.read", {"change": "o/r#2", "head": "def5678"}) in [e for _, e in d.log.pending()]
            assert d.state["lane-ops"].run is None
            d.log.db.execute("delete from outbox")
            d.submit(
                "change.read",
                "o/r#2",
                {
                    "head": "def5678",
                    "asked": "def5678",
                    "state": "open",
                    "queued": False,
                    "read_seq": d.state.seq,
                    "title": "PR",
                    "body": "",
                    "base": "main",
                    "branch": "feat",
                    "files": [],
                    "comments": [],
                    "checks": {},
                },
            )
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
            # Head mismatch alone never closes; it checks the actual new head first.
            assert d.state["o/r#2"].open and d.state["o/r#2"].head == "new9999" and d.state["o/r#2"].queued == "def5678"
            assert d.state["o/r#2"].approved == "def5678" and d.state["o/r#2"].judging is None
            assert Effect("change.read", {"change": "o/r#2", "head": "new9999"}) in [e for _, e in d.log.pending()]
            assert d.state["lane-ops"].run is None
            d.log.db.execute("delete from outbox")
            d.submit(
                "change.read",
                "o/r#2",
                {
                    "head": "new9999",
                    "asked": "new9999",
                    "state": "open",
                    "queued": False,
                    "read_seq": d.state.seq,
                    "title": "PR",
                    "body": "",
                    "base": "main",
                    "branch": "feat",
                    "files": [],
                    "comments": [],
                    "checks": {},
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
                    "read_seq": d.state.seq,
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
        assert d.state[rid].workspace == "w-claimed" and d.state[rid].stream == str(stream)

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
        assert new_ask.open and new_ask.lane == MAIN
        assert d.state[MAIN].run is not None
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


def _gql_pr(
    query: str,
    *,
    home: str = "o/r",
    head: str = "a" * 40,
    state: str = "OPEN",
    in_mq: bool | None = False,
    auto: dict[str, Any] | None = None,
    include_queue: bool = True,
) -> str:
    pr: dict[str, Any] = {
        "id": "PR_2",
        "repository": {"nameWithOwner": home},
        "title": "feat: approved change",
        "body": "",
        "state": state,
        "headRefOid": head,
        "baseRefName": "main",
        "headRefName": "feat",
        "comments": {"nodes": []},
        "files": {"totalCount": 1, "nodes": [{"path": "app.py"}]},
        "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {"nodes": []}}}}]},
    }
    if include_queue:
        pr["isInMergeQueue"] = in_mq
        pr["autoMergeRequest"] = auto
    return json.dumps({"data": {"pr": pr} if "node(id:" in query else {"r": {"pr": pr}}})


def _setup_stopped_queued(
    d: Daemon,
    *,
    head: str = "a" * 40,
    repo: str = "o/r",
    owner: str = "lane-ops",
    settle_enqueue: bool = True,
    finish_cleanup: bool = True,
) -> str:
    pr_id = f"{repo}#2"
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("lane.configured", "lane-a", {"channel": "C1"})
    d.submit("lane.configured", owner, {"channel": "C2"})
    d.submit("lane.asked", "lane-a", {"text": "land it"})
    ask_id = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
    d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
    d.submit("task", ask_id, {"brief": "open PR", "role": "research"})
    rid = next(r.id for r in d.state.live(Run) if r.role == "research")
    d.submit("change.reported", pr_id, {"run": rid, "head": head})
    d.submit(
        "change.read",
        pr_id,
        {
            "asked": head,
            "head": head,
            "state": "open",
            "title": "feat",
            "body": "",
            "base": "main",
            "branch": "feat",
            "files": ["app.py"],
            "comments": [],
            "checks": {"ci": "success"},
            "node": "PR_2",
            "home": repo,
        },
    )
    d.submit("change.graded", pr_id, {"head": head, "read": head, "kind": None, "verdict": "green"})
    app_post = next(p.id for p in d.state.of(Post) if p.about == f"{pr_id}@{head[:7]}")
    d.submit("post.published", app_post, {"ref": "https://acme.slack.com/archives/C1/p99"})
    d.submit("decision.answered", f"{pr_id}@{head[:7]}", {"answer": "Merge", "head": head, "source": "slack"})
    assert d.state[pr_id].queued == head
    if settle_enqueue:
        d.submit("change.landing", pr_id, {"head": head})
    d.submit("run.ended", rid, {"outcome": "ok"})
    d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

    rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": owner}})
    for p in list(d.state.live(Post)):
        if p.about == f"{pr_id}@{head[:7]}":
            d.submit("post.published", p.id, {"ref": p.ref or "https://acme.slack.com/archives/C1/p99"})
    ctask = rep["cleanup"]
    if finish_cleanup:
        crun = next(r.id for r in d.state.live(Run) if r.about == ctask)
        d.submit("run.ended", crun, {"outcome": "ok"})
        assert not d.state[ctask].open
        if d.state[owner].run:
            d.submit("run.ended", d.state[owner].run, {"outcome": "ok"})
        assert d.state[owner].run is None and d.state["lane-a"].run is None
    assert d.state[pr_id].open and d.state[pr_id].queued == head
    d.log.db.execute("delete from outbox")
    return pr_id


async def test_116778_r3_missing_dequeue_webhook_reconciled_after_cleanup_and_keeps_queued_when_active(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    head, clock = "a" * 40, [1000.0]
    gql_state: dict[str, Any] = {"state": "OPEN", "head": head, "in_mq": True, "auto": None}
    queries: list[str] = []

    async def fake_gh(*argv: str) -> str:
        queries.append(argv[-1])
        return _gql_pr(argv[-1], **gql_state)

    monkeypatch.setattr(changes, "gh", fake_gh)
    db_path = tmp_path / "r3-missing.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = _setup_stopped_queued(d, head=head)
        assert "isInMergeQueue" in changes.PULL and "autoMergeRequest" in changes.PULL

        # Still in GitHub merge queue -> stays open & queued, no wake.
        eff = Effect("change.read", {"change": pr_id, "head": head})
        k, s, data = await changes.reading("r1", eff, d.state)
        assert data["queued"] is True and "isInMergeQueue" in queries[-1]
        d.submit(k, s, data)
        assert d.state[pr_id].open and d.state[pr_id].queued == head and d.state[pr_id].unverified is None
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None

        # Auto-merge enabled (not yet in merge queue) -> still queued, no wake.
        gql_state |= {"in_mq": False, "auto": {"enabledAt": "2026-12-11T00:00:00Z"}}
        k, s, data = await changes.reading("r2", eff, d.state)
        assert data["queued"] is True
        d.submit(k, s, data)
        assert d.state[pr_id].open and d.state[pr_id].queued == head
        assert d.state["lane-ops"].run is None

        # Hourly refresh fires; PR was dequeued and auto-merge disabled, webhook missed!
        clock[0] = d.state[pr_id].wait.deadline
        d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        d.log.db.execute("delete from outbox")
        gql_state |= {"in_mq": False, "auto": None}
        k, s, data = await changes.reading("r3", eff, d.state)
        assert data["queued"] is False
        d.submit(k, s, data)

        assert not d.state[pr_id].open and d.state[pr_id].queued is None and d.state[pr_id].unverified is None
        assert d.state["lane-ops"].run is not None
        assert d.state["lane-a"].run is None and not d.state["lane-a"].open
        pending = d.log.pending()
        assert not any(e.kind in ("withdraw", "enqueue") for _, e in pending)
        assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for _, e in pending)
        last_ev = d.log.events([d.state.seq])[0]
        assert run.returned(d.state, last_ev) == {"stopped_lane": "lane-a", "queue_status": "removed"}
        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_116778_r3_merge_and_stale_head_via_refresh_and_stale_read_ignored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    head1, head2 = "a" * 40, "b" * 40

    # 1. Missed merge webhook reconciled via change.read after cleanup finished.
    gql_reply: dict[str, Any] = {"state": "MERGED", "head": head1, "in_mq": False, "auto": None}

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], **gql_reply)

    monkeypatch.setattr(changes, "gh", fake_gh)
    db_merge = tmp_path / "r3-merge.db"
    d1 = Daemon(Log(db_merge), _noop_executors(), now=lambda: 1000.0)
    try:
        pr_id = _setup_stopped_queued(d1, head=head1)
        k, s, data = await changes.reading("m1", Effect("change.read", {"change": pr_id, "head": head1}), d1.state)
        assert "queued" not in data and data["state"] == "merged"
        d1.submit(k, s, data)
        assert not d1.state[pr_id].open and d1.state[pr_id].status == "merged" and d1.state[pr_id].queued is None
        assert d1.state["lane-ops"].run is not None and d1.state["lane-a"].run is None
        assert not any(e.kind in ("withdraw", "enqueue") for _, e in d1.log.pending())
        assert run.returned(d1.state, d1.log.events([d1.state.seq])[0]) == {
            "stopped_lane": "lane-a",
            "queue_status": "merged",
        }
        assert Log(db_merge).replay(rebuild=True) == d1.state
    finally:
        await _close(d1)

    # 2. Stale head: older-head change.read is ignored (no false dequeue); moved head drops & notifies once.
    db_stale = tmp_path / "r3-stale.db"
    d2 = Daemon(Log(db_stale), _noop_executors(), now=lambda: 1000.0)
    try:
        pr_id = _setup_stopped_queued(d2, head=head1)
        old = "0" * 40
        d2.submit(
            "change.read",
            pr_id,
            {
                "asked": old,
                "head": old,
                "state": "open",
                "queued": False,
                "read_seq": d2.state.seq,
                "title": "t",
                "body": "",
                "base": "main",
                "branch": "feat",
                "files": [],
                "comments": [],
                "checks": {},
            },
        )
        assert d2.state[pr_id].open and d2.state[pr_id].queued == head1 and d2.state["lane-ops"].run is None

        gql_reply |= {"state": "OPEN", "head": head2, "in_mq": False, "auto": None}
        k, s, data = await changes.reading("s1", Effect("change.read", {"change": pr_id, "head": head1}), d2.state)
        assert data["queued"] is False and data["head"] == head2
        d2.submit(k, s, data)
        assert not d2.state[pr_id].open and d2.state[pr_id].head == head2 and d2.state[pr_id].queued is None
        assert d2.state[pr_id].approved == head1 and d2.state[pr_id].judging is None
        assert d2.state["lane-ops"].run is not None and d2.state["lane-a"].run is None
        assert not any(e.kind in ("withdraw", "enqueue", "change.compare", "change.grade") for _, e in d2.log.pending())
        assert run.returned(d2.state, d2.log.events([d2.state.seq])[0]) == {
            "stopped_lane": "lane-a",
            "queue_status": "removed",
            "head": head2,
            "drifted": True,
        }
        assert Log(db_stale).replay(rebuild=True) == d2.state
    finally:
        await _close(d2)


async def test_116778_r3_unknown_and_external_queues_no_false_dequeue_single_wake_over_24_refreshes_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    head, clock = "a" * 40, [1000.0]

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], head=head, state="OPEN", in_mq=False, auto=None)

    monkeypatch.setattr(changes, "gh", fake_gh)

    # 1. External queue via follow=["github", "trunk"] -> GitHub fields NOT authoritative -> omitted (unknown).
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"follow": ["github", "trunk"]}))
    db_path = tmp_path / "r3-unknown.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = _setup_stopped_queued(d, head=head)
        eff = Effect("change.read", {"change": pr_id, "head": head})

        # 24 hourly refreshes after cleanup finished: NO false dequeue, woken ONCE on first unknown, NEVER repeated!
        owner_wakes = 0
        for i in range(24):
            clock[0] = d.state[pr_id].wait.deadline
            d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
            k, s, data = await changes.reading(f"u{i}", eff, d.state)
            assert "queued" in data and data["queued"] is None
            d.submit(k, s, data)
            assert d.state[pr_id].open and d.state[pr_id].queued == head and d.state[pr_id].unverified == "lane-ops"
            assert d.state[pr_id].wait.deadline == clock[0] + changes.IDLE
            assert d.state["lane-a"].run is None
            if d.state["lane-ops"].run is not None:
                owner_wakes += 1
                assert run.returned(d.state, d.log.events([d.state.seq])[0]) == {
                    "stopped_lane": "lane-a",
                    "queue_status": "unknown",
                    "queued": head,
                }
                d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
            assert not any(e.kind in ("withdraw", "enqueue") for _, e in d.log.pending())
            d.log.db.execute("delete from outbox")
        assert owner_wakes == 1

        # Reassigning cleanup owner -> new surviving owner MAIN sees cleanup_changes and wakes once.
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops"}})
        assert d.state["lane-a"].cleanup_owner == MAIN
        ctask_main = next(t.id for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a" and t.lane == MAIN)
        proj = run.projection(d.state, ctask_main)
        assert proj["cleanup_changes"] == [{"id": pr_id, "head": head, "queued": head, "queue_status": "unknown"}]
        for crun in [r.id for r in d.state.live(Run) if r.lane == MAIN and r.role == "operator"]:
            d.submit("run.ended", crun, {"outcome": "ok"})
        while d.state[MAIN].run:
            d.submit("run.ended", d.state[MAIN].run, {"outcome": "ok"})
        assert d.state[MAIN].run is None

        main_wakes = 0
        for j in range(3):
            clock[0] = d.state[pr_id].wait.deadline
            d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
            k, s, data = await changes.reading(f"m{j}", eff, d.state)
            d.submit(k, s, data)
            if d.state[MAIN].run is not None:
                main_wakes += 1
                d.submit("run.ended", d.state[MAIN].run, {"outcome": "ok"})
        assert main_wakes == 1 and d.state[pr_id].unverified == MAIN and d.state[pr_id].open

        # External plugin with authoritative queued(): True -> quiet, error -> unknown, False -> drop.
        class ExternalRepo(Repo):
            mode: Any = True

            async def land(self, change: Change, admin: bool = False) -> str | None:
                return None

            async def queued(self, change: Change, pr: dict[str, Any]) -> bool | None:
                if isinstance(self.mode, Exception):
                    raise self.mode
                return self.mode

        ext = ExternalRepo("o/r", {})
        monkeypatch.setitem(REPOS, "o/r", ext)

        # Subclass overriding land() without queued() must also treat GitHub fields as unknown.
        class LandOnlyRepo(Repo):
            async def land(self, change: Change, admin: bool = False) -> str | None:
                return None

        assert (
            await LandOnlyRepo("o/r", {}).queued(d.state[pr_id], {"isInMergeQueue": False, "autoMergeRequest": None})
            is None
        )

        ext.mode = True
        k, s, data = await changes.reading("e1", eff, d.state)
        assert data["queued"] is True
        d.submit(k, s, data)
        assert d.state[pr_id].open and d.state[pr_id].queued == head and d.state[MAIN].run is None

        ext.mode = RuntimeError("external queue api 503")
        k, s, data = await changes.reading("e2", eff, d.state)
        assert "queued" in data and data["queued"] is None
        d.submit(k, s, data)
        assert d.state[pr_id].open and d.state[pr_id].queued == head and d.state[MAIN].run is None
        assert d.state[pr_id].verified is False and changes.queue_status(d.state[pr_id]) == "unknown"

        ext.mode = False
        k, s, data = await changes.reading("e3", eff, d.state)
        assert data["queued"] is False
        d.submit(k, s, data)
        assert not d.state[pr_id].open and d.state[pr_id].queued is None and d.state[pr_id].unverified is None
        assert d.state[MAIN].run is not None and d.state["lane-a"].run is None and d.state["lane-ops"].run is None
        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_116778_r3_pre_upgrade_saved_change_loads_and_reconciles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    head = "a" * 40
    base_read = {
        "asked": head,
        "head": head,
        "state": "open",
        "title": "feat",
        "body": "",
        "base": "main",
        "branch": "feat",
        "files": ["app.py"],
        "comments": [],
        "checks": {"ci": "success"},
    }
    db_path = tmp_path / "r3-upgrade.db"
    d1 = Daemon(Log(db_path), _noop_executors(), now=lambda: 1000.0)
    try:
        pr_id = _setup_stopped_queued(d1, head=head)
        # Historical pre-upgrade log contains legacy change.read (missing queued) and legacy effect.failed (no change).
        d1.submit("change.read", pr_id, base_read)
        d1.submit("effect.failed", "legacy.0", {"kind": "change.read", "error": "RuntimeError('503')"})
        assert d1.state[pr_id].unverified is None and d1.state["lane-ops"].run is None

        # Strip newly added fields from saved Change, Lane, and schema to emulate pre-patch DB on disk.
        raw_row = d1.log.db.execute("select data from subjects where id = ?", (pr_id,)).fetchone()[0]
        saved_pr = json.loads(raw_row)
        for field_name in ("verified", "unverified", "drifted", "enqueue_seq", "landed_seq", "read_seq"):
            saved_pr.pop(field_name, None)
        raw_lane = d1.log.db.execute("select data from subjects where id = ?", ("lane-a",)).fetchone()[0]
        saved_lane = json.loads(raw_lane)
        saved_lane.pop("stopped_seq", None)
        raw_schema = json.loads(d1.log.db.execute("select value from state where key = 'schema'").fetchone()[0])
        for field_name in ("verified", "unverified", "drifted", "enqueue_seq", "landed_seq", "read_seq"):
            raw_schema["Change"].pop(field_name, None)
        raw_schema["Lane"].pop("stopped_seq", None)
        with d1.log.db:
            d1.log.db.execute("update subjects set data = ? where id = ?", (json.dumps(saved_pr), pr_id))
            d1.log.db.execute("update subjects set data = ? where id = ?", (json.dumps(saved_lane), "lane-a"))
            d1.log.db.execute("update state set value = ? where key = 'schema'", (json.dumps(raw_schema),))
    finally:
        await _close(d1)

    # 1. Ordinary replay loads saved state directly without refolding and without consuming alert.
    rebuilt_copy = tmp_path / "r3-upgrade-rebuild.db"
    rebuilt_copy.write_bytes(db_path.read_bytes())
    with monkeypatch.context() as mp:
        mp.setattr("cc_unichat.log.reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        ordinary = Log(db_path)
        loaded = ordinary.replay()
        ordinary.db.close()
    assert loaded[pr_id].open and loaded[pr_id].queued == head
    assert loaded[pr_id].unverified is None and loaded[pr_id].verified is False and loaded["lane-ops"].run is None

    # 2. Rebuild refolds from seq 0: legacy change.read missing queued must NOT consume the alert!
    rebuilt_log = Log(rebuilt_copy)
    rebuilt = rebuilt_log.replay(rebuild=True)
    rebuilt_log.db.close()
    assert rebuilt[pr_id].open and rebuilt[pr_id].queued == head
    assert rebuilt[pr_id].unverified is None and rebuilt[pr_id].verified is False and rebuilt["lane-ops"].run is None

    # 3. On both ordinary-replayed and rebuilt DBs: legacy read stays quiet, explicit null alerts once, False closes.
    for path in (db_path, rebuilt_copy):
        d2 = Daemon(Log(path), _noop_executors(), now=lambda: 4600.0)
        try:
            d2.submit("change.read", pr_id, base_read)
            assert d2.state[pr_id].unverified is None and d2.state["lane-ops"].run is None

            d2.submit("change.read", pr_id, base_read | {"queued": None, "read_seq": d2.state.seq})
            assert d2.state[pr_id].open and d2.state[pr_id].unverified == "lane-ops"
            assert d2.state["lane-ops"].run is not None
            d2.submit("run.ended", d2.state["lane-ops"].run, {"outcome": "ok"})

            d2.submit("change.read", pr_id, base_read | {"queued": None, "read_seq": d2.state.seq})
            assert d2.state[pr_id].open and d2.state["lane-ops"].run is None

            d2.submit("change.read", pr_id, base_read | {"queued": False, "read_seq": d2.state.seq})
            assert not d2.state[pr_id].open and d2.state[pr_id].queued is None and d2.state["lane-ops"].run is not None
            if path is rebuilt_copy:
                assert Log(path).replay(rebuild=True) == d2.state
        finally:
            await _close(d2)


def _advance_clock(d: Daemon, clock: list[float], at: float) -> None:
    clock[0] = at
    d.drift = at - time.monotonic()


async def _setup_live_approved_pending_enqueue(
    d: Daemon,
    *,
    head: str = "a" * 40,
    repo: str = "o/r",
    owner: str = "lane-ops",
    live_executors: dict[str, Any] | None = None,
) -> str:
    pr_id = f"{repo}#2"
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("lane.configured", "lane-a", {"channel": "C1"})
    d.submit("lane.configured", owner, {"channel": "C2"})
    d.submit("lane.asked", "lane-a", {"text": "land it"})
    ask_id = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
    d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
    d.submit("task", ask_id, {"brief": "open PR", "role": "research"})
    rid = next(r.id for r in d.state.live(Run) if r.role == "research")
    d.submit("change.reported", pr_id, {"run": rid, "head": head})
    d.submit(
        "change.read",
        pr_id,
        {
            "asked": head,
            "head": head,
            "state": "open",
            "title": "feat",
            "body": "",
            "base": "main",
            "branch": "feat",
            "files": ["app.py"],
            "comments": [],
            "checks": {"ci": "success"},
            "node": "PR_2",
            "home": repo,
        },
    )
    d.submit("change.graded", pr_id, {"head": head, "read": head, "kind": None, "verdict": "green"})
    app_post = next(p.id for p in d.state.of(Post) if p.about == f"{pr_id}@{head[:7]}")
    d.submit("post.published", app_post, {"ref": "https://acme.slack.com/archives/C1/p99"})
    d.submit("run.ended", rid, {"outcome": "ok"})
    d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
    await _wait_tasks(d)
    d.log.db.execute("delete from outbox")
    if live_executors is not None:
        d.executors = _noop_executors(**live_executors)
    d.submit("decision.answered", f"{pr_id}@{head[:7]}", {"answer": "Merge", "head": head, "source": "slack"})
    assert d.state[pr_id].queued == head and d.state[pr_id].enqueue_seq > d.state[pr_id].landed_seq
    return pr_id


async def _wait_tasks(d: Daemon) -> None:
    while pending := [t for t in d.running if not t.done()]:
        await asyncio.gather(*pending)


async def test_enqueue_race_pending_stop_stale_absence_delayed_receipt_and_stale_read_after_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    head, clock = "a" * 40, [1000.0]

    # 1. Enqueue issued but not yet executed -> Stop -> matching-head absent read never closes ->
    #    enqueue settles -> post-receipt read confirms monitored -> later genuine missed dequeue closes.
    gql_state: dict[str, Any] = {"state": "OPEN", "head": head, "in_mq": False, "auto": None}
    land_entered, land_release = asyncio.Event(), asyncio.Event()
    land_calls: list[str] = []

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], **gql_state)

    async def gated_land(self: Repo, change: Change, admin: bool = False) -> str | None:
        land_calls.append(change.head)
        land_entered.set()
        await land_release.wait()
        gql_state["auto"] = {"enabledAt": "2026-12-11T00:00:00Z"}
        return None

    monkeypatch.setattr(changes, "gh", fake_gh)
    monkeypatch.setattr(Repo, "land", gated_land)

    db1 = tmp_path / "race-pending.db"
    d1 = Daemon(Log(db1), _noop_executors(), now=lambda: clock[0])
    try:
        # Enqueue is issued (in outbox) and NOT YET EXECUTED before Stop + stale absent read!
        pr_id = await _setup_live_approved_pending_enqueue(d1, head=head)
        enq_id, enq_eff = next((eid, e) for eid, e in d1.log.pending() if e.kind == "enqueue")
        # Cancel the noop task so the durable outbox row remains unexecuted until we run real enqueuing below.
        for t in list(d1.running):
            t.cancel()
        if d1.running:
            await asyncio.gather(*list(d1.running), return_exceptions=True)
        d1.executors = _noop_executors(**{"enqueue": changes.enqueuing, "change.read": changes.reading})

        rep = d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        ctask = rep["cleanup"]
        # Cleanup report starts unknown while enqueue is unsettled.
        assert run.projection(d1.state, ctask)["cleanup_changes"] == [
            {"id": pr_id, "head": head, "queued": head, "queue_status": "unknown"}
        ]
        # Stop does NOT emit a racing change.read while enqueue is unsettled.
        assert not any(e.kind == "change.read" for _, e in d1.log.pending())
        # Finish cleanup before enqueue settles.
        crun = next(r.id for r in d1.state.live(Run) if r.about == ctask)
        d1.submit("run.ended", crun, {"outcome": "ok"})
        if d1.state["lane-ops"].run:
            d1.submit("run.ended", d1.state["lane-ops"].run, {"outcome": "ok"})
        await _wait_tasks(d1)

        # Matching-head read returns absent (queued=False) BEFORE enqueue even executes -> NEVER close!
        eff = Effect("change.read", {"change": pr_id, "head": head})
        k, s, stale_absent = await changes.reading("pre-settle", eff, d1.state)
        assert stale_absent["queued"] is False
        d1.submit(k, s, stale_absent)
        assert d1.state[pr_id].open and d1.state[pr_id].queued == head and d1.state[pr_id].fresh is True
        assert d1.state[pr_id].verified is False and d1.state[pr_id].unverified is None
        assert d1.state["lane-ops"].run is None and d1.state["lane-a"].run is None

        # Now the pending enqueue executes AFTER Stop + stale absent read -> still passes fresh/landable & settles!
        d1.spawn(enq_id, enq_eff)
        await asyncio.wait_for(land_entered.wait(), timeout=2.0)
        land_release.set()
        await asyncio.wait_for(_wait_tasks(d1), timeout=2.0)
        assert land_calls == [head]
        assert d1.state[pr_id].open and d1.state[pr_id].landed_seq >= d1.state[pr_id].enqueue_seq
        assert d1.state[pr_id].verified is True and changes.queue_status(d1.state[pr_id]) == "monitored"
        assert d1.state["lane-ops"].run is None and d1.state["lane-a"].run is None

        # Genuine missed dequeue later still closes and notifies surviving owner once!
        gql_state |= {"in_mq": False, "auto": None}
        _advance_clock(d1, clock, d1.state[pr_id].wait.deadline)
        d1.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        await asyncio.wait_for(_wait_tasks(d1), timeout=2.0)
        assert not d1.state[pr_id].open and d1.state[pr_id].queued is None
        assert d1.state["lane-ops"].run is not None and d1.state["lane-a"].run is None
        assert not any(e.kind in ("withdraw", "enqueue") for _, e in d1.log.pending())
        assert Log(db1).replay(rebuild=True) == d1.state
    finally:
        land_release.set()
        await _close(d1)

    # 2. Delayed receipt after success AND delayed stale read arriving AFTER receipt.
    gql_state = {"state": "OPEN", "head": head, "in_mq": False, "auto": None}
    land_applied, receipt_release = asyncio.Event(), asyncio.Event()
    stale_read_started, stale_read_release = asyncio.Event(), asyncio.Event()
    read_calls = 0

    async def delayed_receipt_land(self: Repo, change: Change, admin: bool = False) -> str | None:
        gql_state["auto"] = {"enabledAt": "2026-12-11T00:00:00Z"}
        land_applied.set()
        await receipt_release.wait()
        return None

    async def racing_gh(*argv: str) -> str:
        nonlocal read_calls
        read_calls += 1
        if read_calls == 1:
            # First read observes pre-land absence and delays until AFTER change.landing commits!
            reply = _gql_pr(argv[-1], head=head, state="OPEN", in_mq=False, auto=None)
            stale_read_started.set()
            await stale_read_release.wait()
            return reply
        return _gql_pr(argv[-1], **gql_state)

    monkeypatch.setattr(Repo, "land", delayed_receipt_land)
    monkeypatch.setattr(changes, "gh", racing_gh)

    db2 = tmp_path / "race-delayed.db"
    d2 = Daemon(Log(db2), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(
            d2, head=head, live_executors={"enqueue": changes.enqueuing, "change.read": changes.reading}
        )
        await asyncio.wait_for(land_applied.wait(), timeout=2.0)

        rep = d2.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        ctask = rep["cleanup"]
        crun = next(r.id for r in d2.state.live(Run) if r.about == ctask)
        d2.submit("run.ended", crun, {"outcome": "ok"})
        if d2.state["lane-ops"].run:
            d2.submit("run.ended", d2.state["lane-ops"].run, {"outcome": "ok"})

        # Spawn a change.read BEFORE receipt settles; it captures pre-receipt read_seq and gets queued=False.
        stale_eff = Effect("change.read", {"change": pr_id, "head": head})
        d2.spawn("stale-read.0", stale_eff)
        await asyncio.wait_for(stale_read_started.wait(), timeout=2.0)

        # While receipt is still delayed, a fresh post-Stop read observes GitHub's enabled auto-merge -> monitored.
        k, s, post_land_read = await changes.reading("post-land", stale_eff, d2.state)
        assert post_land_read["queued"] is True
        d2.submit(k, s, post_land_read)
        assert d2.state[pr_id].open and d2.state[pr_id].verified is True
        assert d2.state["lane-ops"].run is None and d2.state["lane-a"].run is None

        # Release delayed change.landing receipt -> settles at landed_seq and emits fresh post-receipt read.
        landed_ev = asyncio.Event()
        d2.watchers.append(lambda _b, _a, ev: landed_ev.set() if ev.kind == "change.landing" else None)
        receipt_release.set()
        await asyncio.wait_for(landed_ev.wait(), timeout=2.0)
        landed_seq = d2.state[pr_id].landed_seq

        # Now release the delayed stale read (read_seq < landed_seq, queued=False) AFTER receipt settled!
        stale_read_release.set()
        await asyncio.wait_for(_wait_tasks(d2), timeout=2.0)
        stale_ev = next(
            e
            for e in d2.log.events()
            if e.kind == "change.read" and e.data.get("queued") is False and e.data.get("read_seq", 0) < landed_seq
        )
        assert stale_ev.seq > landed_seq
        # Delayed stale read NEVER closed the PR or woke anyone!
        assert d2.state[pr_id].open and d2.state[pr_id].queued == head and d2.state[pr_id].verified is True
        assert d2.state["lane-ops"].run is None and d2.state["lane-a"].run is None
        assert not any(e.kind in ("withdraw", "enqueue") for _, e in d2.log.pending())

        # Genuine missed dequeue AFTER receipt still closes immediately!
        gql_state |= {"in_mq": False, "auto": None}
        _advance_clock(d2, clock, d2.state[pr_id].wait.deadline)
        d2.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        await asyncio.wait_for(_wait_tasks(d2), timeout=2.0)
        assert not d2.state[pr_id].open and d2.state[pr_id].queued is None
        assert d2.state["lane-ops"].run is not None and d2.state["lane-a"].run is None
        assert Log(db2).replay(rebuild=True) == d2.state
    finally:
        receipt_release.set()
        stale_read_release.set()
        await _close(d2)


@pytest.mark.parametrize("fail_mode", ["error", "held", "stale"])
async def test_enqueue_race_failure_and_restart_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fail_mode: str
) -> None:
    head, clock = "a" * 40, [1000.0]
    gql_state: dict[str, Any] = {"state": "OPEN", "head": head, "in_mq": False, "auto": None}

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], **gql_state)

    monkeypatch.setattr(changes, "gh", fake_gh)

    # 1. Enqueue failure after Stop (and after stale absence read) closes and notifies surviving owner once.
    db_fail = tmp_path / f"race-fail-{fail_mode}.db"
    d = Daemon(Log(db_fail), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = _setup_stopped_queued(d, head=head, settle_enqueue=False)
        eff = Effect("change.read", {"change": pr_id, "head": head})
        k, s, data = await changes.reading("pre-fail", eff, d.state)
        assert data["queued"] is False
        d.submit(k, s, data)
        assert d.state[pr_id].open and d.state[pr_id].queued == head and d.state["lane-ops"].run is None

        if fail_mode == "error":
            d.submit("change.landing", pr_id, {"head": head, "error": "RuntimeError('500')"})
        elif fail_mode == "held":
            d.submit("change.landing", pr_id, {"head": head, "held": "conflicts", "holder": changes.CONFLICT})
        else:
            d.submit("change.landing", pr_id, {"head": head, "stale": True})

        # Failure/stale/held settles current attempt and requests fresh confirmation; never assumes absence alone!
        assert d.state[pr_id].open and d.state[pr_id].queued == head
        assert d.state[pr_id].landed_seq >= d.state[pr_id].enqueue_seq
        assert Effect("change.read", {"change": pr_id, "head": head}) in [e for _, e in d.log.pending()]
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None
        d.log.db.execute("delete from outbox")

        k, s, data = await changes.reading("post-fail", eff, d.state)
        assert data["queued"] is False and data["read_seq"] >= d.state[pr_id].landed_seq
        d.submit(k, s, data)
        assert not d.state[pr_id].open and d.state[pr_id].queued is None
        assert d.state["lane-ops"].run is not None and d.state["lane-a"].run is None
        assert not any(e.kind in ("withdraw", "enqueue") for _, e in d.log.pending())
        assert Log(db_fail).replay(rebuild=True) == d.state
    finally:
        await _close(d)

    if fail_mode != "error":
        return

    # 2. Restart & rebuild while enqueue is still unsettled in outbox after Stop + stale absence read.
    db_restart = tmp_path / "race-restart.db"
    d1 = Daemon(Log(db_restart), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d1, head=head)
        # Keep the durable enqueue effect in outbox across Stop & crash!
        rep = d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        crun = next(r.id for r in d1.state.live(Run) if r.about == rep["cleanup"])
        d1.submit("run.ended", crun, {"outcome": "ok"})
        if d1.state["lane-ops"].run:
            d1.submit("run.ended", d1.state["lane-ops"].run, {"outcome": "ok"})

        k, s, data = await changes.reading(
            "pre-crash", Effect("change.read", {"change": pr_id, "head": head}), d1.state
        )
        assert data["queued"] is False
        d1.submit(k, s, data)
        assert d1.state[pr_id].open and d1.state[pr_id].queued == head
        assert any(e.kind == "enqueue" and e.data["change"] == pr_id for _, e in d1.log.pending())
        assert Log(db_restart).replay(rebuild=True) == d1.state
    finally:
        await _close(d1)

    async def ok_land(self: Repo, change: Change, admin: bool = False) -> str | None:
        gql_state["auto"] = {"enabledAt": "2026-12-11T00:00:00Z"}
        return None

    monkeypatch.setattr(Repo, "land", ok_land)
    d2 = Daemon(
        Log(db_restart),
        _noop_executors(**{"enqueue": changes.enqueuing, "change.read": changes.reading}),
        now=lambda: clock[0],
    )
    try:
        assert d2.state[pr_id].open and d2.state[pr_id].enqueue_seq > d2.state[pr_id].landed_seq
        d2.started()
        d2.resume()
        await asyncio.wait_for(_wait_tasks(d2), timeout=2.0)
        assert d2.state[pr_id].open and d2.state[pr_id].landed_seq >= d2.state[pr_id].enqueue_seq
        assert d2.state[pr_id].verified is True and d2.state["lane-ops"].run is None and d2.state["lane-a"].run is None

        # Genuine missed dequeue after restart settles still closes and notifies surviving owner once.
        gql_state |= {"in_mq": False, "auto": None}
        _advance_clock(d2, clock, d2.state[pr_id].wait.deadline)
        d2.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        await asyncio.wait_for(_wait_tasks(d2), timeout=2.0)
        assert not d2.state[pr_id].open and d2.state[pr_id].queued is None
        assert d2.state["lane-ops"].run is not None and d2.state["lane-a"].run is None
        assert Log(db_restart).replay(rebuild=True) == d2.state
    finally:
        await _close(d2)


async def test_cleanup_report_starts_unknown_tracks_unknown_true_unknown_and_partial_null(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    head, clock = "a" * 40, [1000.0]
    gql_payload: dict[str, Any] = {}

    async def fake_gh(*argv: str) -> str:
        pr: dict[str, Any] = {
            "id": "PR_2",
            "repository": {"nameWithOwner": "o/r"},
            "title": "feat",
            "body": "",
            "state": "OPEN",
            "headRefOid": head,
            "baseRefName": "main",
            "headRefName": "feat",
            "comments": {"nodes": []},
            "files": {"totalCount": 1, "nodes": [{"path": "app.py"}]},
            "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {"nodes": []}}}}]},
            **gql_payload,
        }
        return json.dumps({"data": {"pr": pr} if "node(id:" in argv[-1] else {"r": {"pr": pr}}})

    monkeypatch.setattr(changes, "gh", fake_gh)
    db_path = tmp_path / "evidence.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d, head=head)
        d.submit("change.landing", pr_id, {"head": head})
        # Capture a pre-Stop read that saw queued=True BEFORE lane.stopped.
        gql_payload = {"isInMergeQueue": True, "autoMergeRequest": None}
        eff = Effect("change.read", {"change": pr_id, "head": head})
        pre_k, pre_s, pre_data = await changes.reading("pre-stop", eff, d.state)
        assert pre_data["queued"] is True and pre_data["read_seq"] == d.state.seq

        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        ctask = rep["cleanup"]
        # 1. Cleanup report starts unknown right after Stop.
        assert run.projection(d.state, ctask)["cleanup_changes"] == [
            {"id": pr_id, "head": head, "queued": head, "queue_status": "unknown"}
        ]
        # 2. Pre-Stop read arriving after Stop is NOT fresh post-Stop evidence -> still unknown!
        d.submit(pre_k, pre_s, pre_data)
        assert d.state[pr_id].verified is False
        assert run.projection(d.state, ctask)["cleanup_changes"] == [
            {"id": pr_id, "head": head, "queued": head, "queue_status": "unknown"}
        ]

        # Finish cleanup completely so we also verify post-cleanup uncertainty handoffs.
        crun = next(r.id for r in d.state.live(Run) if r.about == ctask)
        d.submit("run.ended", crun, {"outcome": "ok"})
        if d.state["lane-ops"].run:
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

        # 3. Unknown -> True -> Unknown tracks latest evidence independently of alert deduplication.
        # Partial/null responses (null isInMergeQueue, missing fields, malformed autoMergeRequest).
        partials = [
            {"isInMergeQueue": None, "autoMergeRequest": None},
            {"isInMergeQueue": False},
            {"autoMergeRequest": None},
            {},
            {"isInMergeQueue": False, "autoMergeRequest": "bad"},
        ]
        owner_wakes = 0
        for idx, partial in enumerate(partials):
            gql_payload = partial
            k, s, data = await changes.reading(f"p{idx}", eff, d.state)
            assert "queued" in data and data["queued"] is None
            d.submit(k, s, data)
            assert d.state[pr_id].open and d.state[pr_id].verified is False
            assert changes.queue_status(d.state[pr_id]) == "unknown"
            if d.state["lane-ops"].run is not None:
                owner_wakes += 1
                d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        assert owner_wakes == 1 and d.state[pr_id].unverified == "lane-ops"

        # Now fresh post-Stop positive evidence -> monitored (while alert dedup stays at lane-ops!).
        gql_payload = {"isInMergeQueue": False, "autoMergeRequest": {"enabledAt": "2026-12-11T00:00:00Z"}}
        k, s, data = await changes.reading("pos", eff, d.state)
        assert data["queued"] is True
        d.submit(k, s, data)
        assert d.state[pr_id].verified is True and changes.queue_status(d.state[pr_id]) == "monitored"
        assert d.state[pr_id].unverified == "lane-ops" and d.state["lane-ops"].run is None

        # Back to unknown (partial/null) -> latest evidence flips back to unknown WITHOUT repeating alert!
        gql_payload = {"isInMergeQueue": None, "autoMergeRequest": None}
        k, s, data = await changes.reading("unk2", eff, d.state)
        assert data["queued"] is None
        d.submit(k, s, data)
        assert d.state[pr_id].verified is False and changes.queue_status(d.state[pr_id]) == "unknown"
        assert d.state[pr_id].unverified == "lane-ops" and d.state["lane-ops"].run is None

        # Reassignment hands off latest unknown status to MAIN in cleanup report and wakes MAIN once after cleanup.
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire"}})
        ctask_main = next(t.id for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a" and t.lane == MAIN)
        assert run.projection(d.state, ctask_main)["cleanup_changes"] == [
            {"id": pr_id, "head": head, "queued": head, "queue_status": "unknown"}
        ]
        for cr in [r.id for r in d.state.live(Run) if r.lane == MAIN and r.role == "operator"]:
            d.submit("run.ended", cr, {"outcome": "ok"})
        while d.state[MAIN].run:
            d.submit("run.ended", d.state[MAIN].run, {"outcome": "ok"})

        k, s, data = await changes.reading("unk-main", eff, d.state)
        d.submit(k, s, data)
        assert d.state[MAIN].run is not None and d.state[pr_id].unverified == MAIN
        assert d.state["lane-a"].run is None and d.state["lane-ops"].run is None
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_24_outright_read_failures_and_reassignment_handoff_once_per_owner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    head, clock = "a" * 40, [1000.0]
    fail_reads = False

    async def fake_gh(*argv: str) -> str:
        if fail_reads:
            raise RuntimeError("gh api graphql: 503 Service Unavailable")
        return _gql_pr(argv[-1], head=head, state="OPEN", in_mq=True, auto=None)

    monkeypatch.setattr(changes, "gh", fake_gh)
    db_path = tmp_path / "read-failures-24.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = _setup_stopped_queued(d, head=head)
        await _wait_tasks(d)
        d.executors = _noop_executors(**{"change.read": changes.reading})
        # First confirm monitored on positive post-Stop evidence.
        _advance_clock(d, clock, d.state[pr_id].wait.deadline)
        d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert d.state[pr_id].verified is True and changes.queue_status(d.state[pr_id]) == "monitored"
        assert d.state["lane-ops"].run is None

        # Now 24 consecutive outright read failures after cleanup finished:
        # flips monitored -> unknown, wakes lane-ops ONCE, never closes, never wakes stopped lane.
        fail_reads = True
        ops_wakes = 0
        for _ in range(24):
            _advance_clock(d, clock, d.state[pr_id].wait.deadline)
            d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
            await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
            assert d.state[pr_id].open and d.state[pr_id].queued == head
            assert d.state[pr_id].verified is False and d.state[pr_id].unverified == "lane-ops"
            assert d.state["lane-a"].run is None
            if d.state["lane-ops"].run is not None:
                ops_wakes += 1
                last_ev = d.log.events([d.state.seq])[0]
                assert last_ev.kind == "effect.failed"
                assert run.returned(d.state, last_ev) == {
                    "stopped_lane": "lane-a",
                    "queue_status": "unknown",
                    "queued": head,
                }
                d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
            assert not any(e.kind in ("withdraw", "enqueue") for _, e in d.log.pending())
        assert ops_wakes == 1
        assert d.state.defects["effect.failed:change.read"] == 24

        # Reassignment: lane-ops stops -> MAIN sees unknown in cleanup_changes, then wakes ONCE on 24 more failures.
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire"}})
        ctask_main = next(t.id for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a" and t.lane == MAIN)
        assert run.projection(d.state, ctask_main)["cleanup_changes"] == [
            {"id": pr_id, "head": head, "queued": head, "queue_status": "unknown"}
        ]
        for cr in [r.id for r in d.state.live(Run) if r.lane == MAIN and r.role == "operator"]:
            d.submit("run.ended", cr, {"outcome": "ok"})
        while d.state[MAIN].run:
            d.submit("run.ended", d.state[MAIN].run, {"outcome": "ok"})

        main_wakes = 0
        for _ in range(24):
            _advance_clock(d, clock, d.state[pr_id].wait.deadline)
            d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
            await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
            assert d.state[pr_id].open and d.state[pr_id].queued == head and d.state[pr_id].unverified == MAIN
            if d.state[MAIN].run is not None:
                main_wakes += 1
                d.submit("run.ended", d.state[MAIN].run, {"outcome": "ok"})
        assert main_wakes == 1
        assert d.state.defects["effect.failed:change.read"] == 48
        assert d.state["lane-a"].run is None and d.state["lane-ops"].run is None
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


@pytest.mark.parametrize("merge_via", ["webhook", "read"])
async def test_stop_head_drift_preserves_approval_flags_owner_tracks_merge_and_guards_late_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, merge_via: str
) -> None:
    h1, h2, clock = "1" * 40, "2" * 40, [1000.0]
    gql_state: dict[str, Any] = {
        "state": "OPEN",
        "head": h1,
        "in_mq": False,
        "auto": {"enabledAt": "2026-12-11T00:00:00Z"},
    }

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], **gql_state)

    monkeypatch.setattr(changes, "gh", fake_gh)
    db_path = tmp_path / f"drift-{merge_via}.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = _setup_stopped_queued(d, head=h1)
        await _wait_tasks(d)
        d.executors = _noop_executors(**{"change.read": changes.reading})
        # Verify monitored at H1 first.
        _advance_clock(d, clock, d.state[pr_id].wait.deadline)
        d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert d.state[pr_id].verified is True and d.state[pr_id].approved == h1
        assert d.state["lane-ops"].run is None

        # Late change.reported ready (tool, direct reducer, in-flight reopened read) MUST NOT erase monitoring.
        refused = d.answer({"kind": "change.reported", "subject": pr_id, "data": {"head": h1, "ready": True}})
        assert "refused" in refused and "stopped" in refused["refused"]
        d.submit("change.reported", pr_id, {"head": h1, "ready": True})
        d.submit("change.reported", pr_id, {"head": h1, "ready": False, "why": "late hold"})
        d.submit("change.reported", pr_id, {"head": h1, "past_queue": "late bypass"})
        d.submit(
            "change.read",
            pr_id,
            {
                "asked": h1,
                "head": h1,
                "state": "open",
                "title": "feat",
                "body": "",
                "base": "main",
                "branch": "feat",
                "files": ["app.py"],
                "comments": [],
                "checks": {"ci": "success"},
                "node": "PR_2",
                "report": {"head": h1, "ready": True, "seq": 5},
            },
        )
        assert d.state[pr_id].open and d.state[pr_id].queued == h1 and d.state[pr_id].verified is True
        assert d.state[pr_id].ready is True and d.state[pr_id].bypass is None
        assert d.state["lane-a"].run is None and d.state["lane-ops"].run is None

        # Push H2 with auto-merge STILL enabled on GitHub!
        gql_state |= {"head": h2, "state": "OPEN", "in_mq": False, "auto": {"enabledAt": "2026-12-11T00:00:00Z"}}
        if merge_via == "webhook":
            d.submit(
                "github",
                "o/r",
                {
                    "guid": "sync-h2",
                    "event": "pull_request",
                    "action": "synchronize",
                    "numbers": [2],
                    "head": h2,
                    "state": "open",
                },
            )
            await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        else:
            # Missed synchronize webhook: hourly refresh discovers H2 directly!
            _advance_clock(d, clock, d.state[pr_id].wait.deadline)
            d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
            await asyncio.wait_for(_wait_tasks(d), timeout=2.0)

        # Must stay OPEN, preserve approval boundary (approved == H1, NEVER H2!), flag drift ONCE to surviving owner!
        chg = d.state[pr_id]
        assert chg.open and chg.head == h2 and chg.queued == h1 and chg.verified is True
        assert chg.approved == h1 and chg.judging is None and not changes.landable(d.state, chg)
        assert chg.drifted == "lane-ops"
        assert d.state["lane-ops"].run is not None and d.state["lane-a"].run is None
        drift_ev = d.log.events([d.state.seq])[0]
        assert run.returned(d.state, drift_ev) == {
            "stopped_lane": "lane-a",
            "queue_status": "drifted",
            "queued": h1,
            "head": h2,
        }
        assert not any(e.kind in ("withdraw", "enqueue", "change.compare", "change.grade") for _, e in d.log.pending())

        # Late judge.answered(compatible=True) MUST NOT approve H2!
        d.submit(
            "judge.answered",
            pr_id,
            {"question": "compatible", "tap": chg.tap["seq"], "approved": h1, "head": h2, "compatible": True},
        )
        assert d.state[pr_id].approved == h1
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

        # Subsequent hourly refreshes at H2 do NOT repeat drift alerts.
        for _ in range(3):
            _advance_clock(d, clock, d.state[pr_id].wait.deadline)
            d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
            await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
            assert d.state[pr_id].open and d.state["lane-ops"].run is None and d.state["lane-a"].run is None

        # Late change.reported ready at H2 ALSO cannot erase drifted monitoring.
        d.submit("change.reported", pr_id, {"head": h2, "ready": True})
        assert d.state[pr_id].open and d.state[pr_id].queued == h1 and d.state[pr_id].verified is True

        # Reassign cleanup owner -> MAIN sees queue_status="drifted" in cleanup_changes, wakes once on refresh.
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire"}})
        ctask_main = next(t.id for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a" and t.lane == MAIN)
        assert run.projection(d.state, ctask_main)["cleanup_changes"] == [
            {"id": pr_id, "head": h2, "queued": h1, "queue_status": "drifted"}
        ]
        for cr in [r.id for r in d.state.live(Run) if r.lane == MAIN and r.role == "operator"]:
            d.submit("run.ended", cr, {"outcome": "ok"})
        while d.state[MAIN].run:
            d.submit("run.ended", d.state[MAIN].run, {"outcome": "ok"})

        _advance_clock(d, clock, d.state[pr_id].wait.deadline)
        d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert d.state[MAIN].run is not None and d.state[pr_id].drifted == MAIN
        d.submit("run.ended", d.state[MAIN].run, {"outcome": "ok"})

        # Subsequent merge of unapproved H2 is tracked, closes PR, preserves approved==H1, and notifies MAIN once!
        gql_state |= {"state": "MERGED", "head": h2, "in_mq": False, "auto": None}
        if merge_via == "webhook":
            d.submit(
                "github",
                "o/r",
                {
                    "guid": "merged-h2",
                    "event": "pull_request",
                    "action": "closed",
                    "numbers": [2],
                    "head": h2,
                    "state": "merged",
                },
            )
        else:
            _advance_clock(d, clock, d.state[pr_id].wait.deadline)
            d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
            await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
            assert run.returned(d.state, d.log.events([d.state.seq])[0]) == {
                "stopped_lane": "lane-a",
                "queue_status": "merged",
                "head": h2,
                "drifted": True,
            }

        assert not d.state[pr_id].open and d.state[pr_id].status == "merged" and d.state[pr_id].queued is None
        assert d.state[pr_id].head == h2 and d.state[pr_id].approved == h1
        assert d.state[MAIN].run is not None and d.state["lane-a"].run is None and d.state["lane-ops"].run is None
        assert not any(e.kind in ("withdraw", "enqueue") for _, e in d.log.pending())
        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_stop_head_drift_checks_actual_new_head_in_plugin_and_handles_unknown_or_failed_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h1, h2, clock = "1" * 40, "2" * 40, [1000.0]
    seen_heads: list[tuple[str, str]] = []
    mode: list[Any] = [None]
    fail_gh = False

    class InspectRepo(Repo):
        async def queued(self, change: Change, pr: dict[str, Any]) -> bool | None:
            seen_heads.append((change.head, pr["headRefOid"]))
            return mode[0]

    async def fake_gh(*argv: str) -> str:
        if fail_gh:
            raise RuntimeError("gh api graphql: 502 Bad Gateway")
        return _gql_pr(argv[-1], head=h2, state="OPEN", in_mq=False, auto=None)

    monkeypatch.setitem(REPOS, "o/r", InspectRepo("o/r", {}))
    monkeypatch.setattr(changes, "gh", fake_gh)

    db_path = tmp_path / "drift-plugin-unknown.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = _setup_stopped_queued(d, head=h1)
        await _wait_tasks(d)
        d.executors = _noop_executors(**{"change.read": changes.reading})

        # Push H2 while plugin returns unknown (None): checks actual head H2, stays open, flags uncertainty+drift once!
        d.submit(
            "github",
            "o/r",
            {
                "guid": "sync-h2-unk",
                "event": "pull_request",
                "action": "synchronize",
                "numbers": [2],
                "head": h2,
                "state": "open",
            },
        )
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert seen_heads == [(h2, h2)]
        assert d.state[pr_id].open and d.state[pr_id].head == h2 and d.state[pr_id].queued == h1
        assert d.state[pr_id].approved == h1 and d.state[pr_id].verified is False
        assert d.state[pr_id].unverified == "lane-ops" and d.state[pr_id].drifted == "lane-ops"
        assert d.state["lane-ops"].run is not None and d.state["lane-a"].run is None
        assert run.returned(d.state, d.log.events([d.state.seq])[0]) == {
            "stopped_lane": "lane-a",
            "queue_status": "unknown",
            "queued": h1,
            "head": h2,
            "drifted": True,
        }
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

        # Outright read failure at H2 does NOT close or repeat alert.
        fail_gh = True
        _advance_clock(d, clock, d.state[pr_id].wait.deadline)
        d.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert d.state[pr_id].open and d.state["lane-ops"].run is None and d.state["lane-a"].run is None

        # Subsequent merge of H2 still closes and notifies surviving owner once.
        d.submit(
            "github",
            "o/r",
            {
                "guid": "merged-h2-unk",
                "event": "pull_request",
                "action": "closed",
                "numbers": [2],
                "head": h2,
                "state": "merged",
            },
        )
        assert not d.state[pr_id].open and d.state[pr_id].status == "merged" and d.state[pr_id].approved == h1
        assert d.state["lane-ops"].run is not None and d.state["lane-a"].run is None
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_123234_stacked_lower_pr_events_never_affect_stopped_upper_pr(tmp_path: Path) -> None:
    h1, h2, clock = "1" * 40, "2" * 40, [1000.0]
    db_path = tmp_path / "stacked-isolation.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        # Set up upper PR (#2, base="stack-base") in lane-a and lower PR (#1, branch="stack-base") in live lane-b.
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-b", {"channel": "C2"})
        d.submit("lane.configured", "lane-ops", {"channel": "C3"})

        d.submit("lane.asked", "lane-b", {"text": "lower"})
        ask_b = next(a.id for a in d.state.live(Ask) if a.lane == "lane-b")
        d.submit("run.ended", d.state["lane-b"].run, {"outcome": "ok"})
        d.submit("task", ask_b, {"brief": "open lower", "role": "research"})
        rid_b = next(r.id for r in d.state.live(Run) if r.lane == "lane-b" and r.role == "research")
        d.submit("change.reported", "o/r#1", {"run": rid_b, "head": h1})
        lower_read = {
            "asked": h1,
            "head": h1,
            "state": "open",
            "title": "lower",
            "body": "",
            "base": "main",
            "branch": "stack-base",
            "files": ["a.py"],
            "comments": [],
            "checks": {"ci": "success"},
            "node": "PR_1",
            "home": "o/r",
        }
        d.submit("change.read", "o/r#1", lower_read)
        d.submit("change.graded", "o/r#1", {"head": h1, "read": h1, "kind": None, "verdict": "green"})
        d.submit("decision.answered", f"o/r#1@{h1[:7]}", {"answer": "Merge", "head": h1, "source": "slack"})
        d.submit("change.landing", "o/r#1", {"head": h1})
        d.submit("run.ended", rid_b, {"outcome": "ok"})
        while d.state["lane-b"].run:
            d.submit("run.ended", d.state["lane-b"].run, {"outcome": "ok"})

        d.submit("lane.asked", "lane-a", {"text": "upper"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_a, {"brief": "open upper", "role": "research"})
        rid_a = next(r.id for r in d.state.live(Run) if r.lane == "lane-a" and r.role == "research")
        d.submit("change.reported", "o/r#2", {"run": rid_a, "head": h2})
        upper_read = {
            "asked": h2,
            "head": h2,
            "state": "open",
            "title": "upper",
            "body": "",
            "base": "stack-base",
            "branch": "stack-top",
            "files": ["b.py"],
            "comments": [],
            "checks": {"ci": "success"},
            "node": "PR_2",
            "home": "o/r",
        }
        d.submit("change.read", "o/r#2", upper_read)
        d.submit("change.graded", "o/r#2", {"head": h2, "read": h2, "kind": None, "verdict": "green"})
        d.submit("decision.answered", f"o/r#2@{h2[:7]}", {"answer": "Merge", "head": h2, "source": "slack"})
        d.submit("change.landing", "o/r#2", {"head": h2})
        d.submit("run.ended", rid_a, {"outcome": "ok"})
        while d.state["lane-a"].run:
            d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        crun = next(r.id for r in d.state.live(Run) if r.about == rep["cleanup"])
        d.submit("run.ended", crun, {"outcome": "ok"})
        while d.state["lane-ops"].run:
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        d.log.db.execute("delete from outbox")

        upper_before = d.state["o/r#2"]
        assert upper_before.open and upper_before.queued == h2 and upper_before.verified is False
        _advance_clock(d, clock, 1500.0)

        # Every kind of lower PR event MUST leave stopped upper PR completely untouched!
        d.submit("change.read", "o/r#1", lower_read | {"queued": False, "read_seq": d.state.seq})
        d.submit("change.read", "o/r#1", lower_read | {"queued": True, "read_seq": d.state.seq})
        d.submit("change.read", "o/r#1", lower_read | {"queued": None, "read_seq": d.state.seq})
        d.submit(
            "effect.failed",
            "99.0",
            {"kind": "change.read", "change": "o/r#1", "head": h1, "read_seq": d.state.seq, "error": "503"},
        )
        d.submit(
            "github",
            "o/r",
            {
                "guid": "low-deq",
                "event": "pull_request",
                "action": "dequeued",
                "numbers": [1],
                "head": h1,
                "state": "open",
            },
        )
        d.submit("change.landing", "o/r#1", {"head": h1, "error": "evicted"})
        d.submit("change.reported", "o/r#1", {"ready": False, "why": "hold lower"})
        d.submit("change.reported", "o/r#1", {"head": h1, "ready": True})
        d.submit(
            "github",
            "o/r",
            {
                "guid": "low-mrg",
                "event": "pull_request",
                "action": "closed",
                "numbers": [1],
                "head": h1,
                "state": "merged",
            },
        )

        assert d.state["o/r#2"] == upper_before
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None
        assert not any(
            e.kind in ("enqueue", "withdraw") and e.data.get("change") == "o/r#2" for _, e in d.log.pending()
        )
        assert not any(e.kind == "change.read" and e.data.get("change") == "o/r#2" for _, e in d.log.pending())

        # Defense-in-depth: direct advance() with another PR's queue evidence never alters stopped PR.
        rseq = d.state.seq
        for bad_ev in (
            Event(d.state.seq + 1, clock[0], "change.read", "o/r#1", lower_read | {"queued": False, "read_seq": rseq}),
            Event(d.state.seq + 1, clock[0], "change.read", "o/r#1", lower_read | {"queued": True, "read_seq": rseq}),
            Event(d.state.seq + 1, clock[0], "change.read", "o/r#1", lower_read | {"queued": None, "read_seq": rseq}),
            Event(
                d.state.seq + 1,
                clock[0],
                "effect.failed",
                "99.1",
                {"kind": "change.read", "change": "o/r#1", "head": h1, "read_seq": rseq, "error": "503"},
            ),
        ):
            st2, eff2 = changes.advance(d.state, bad_ev, d.state["o/r#2"], [])
            assert st2["o/r#2"].open and st2["o/r#2"].queued == h2 and st2["o/r#2"].verified is False
            assert st2["o/r#2"].unverified is None and eff2 == []

        # Only o/r#2's own fresh read verifies and later removes it.
        d.submit("change.read", "o/r#2", upper_read | {"queued": True, "read_seq": d.state.seq})
        assert d.state["o/r#2"].open and d.state["o/r#2"].verified is True and d.state["lane-ops"].run is None
        d.submit("change.read", "o/r#2", upper_read | {"queued": False, "read_seq": d.state.seq})
        assert not d.state["o/r#2"].open and d.state["o/r#2"].queued is None and d.state["lane-ops"].run is not None
        assert d.state["lane-a"].run is None
        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_123234_same_head_enqueue_sequence_correlation_stopped_and_live(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h1, h2, clock = "1" * 40, "2" * 40, [1000.0]
    land_calls: list[str] = []

    async def fake_land(self: Repo, change: Change, admin: bool = False) -> str | None:
        land_calls.append(change.head)
        return None

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], head=h1, state="OPEN", in_mq=False, auto={"enabledAt": "2026-12-11T00:00:00Z"})

    monkeypatch.setattr(Repo, "land", fake_land)
    monkeypatch.setattr(changes, "gh", fake_gh)

    # 1. Stopped lane: enqueue #1 (seq A, H1) -> undo -> re-enqueue #2 (seq B, SAME H1) -> Stop.
    #    Late receipts/effect from #1 NEVER settle #2, hold, drop, or withdraw!
    db1 = tmp_path / "seq-stopped.db"
    d1 = Daemon(Log(db1), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d1, head=h1)
        seq1 = d1.state[pr_id].enqueue_seq
        enq1_id, enq1_eff = next((eid, e) for eid, e in d1.log.pending() if e.kind == "enqueue")
        assert changes.outbox_seq(enq1_id) == seq1 and "seq" not in enq1_eff.data

        d1.submit("decision.undone", f"{pr_id}@{h1[:7]}", {})
        assert d1.state[pr_id].queued is None
        d1.submit("decision.answered", f"{pr_id}@{h1[:7]}", {"answer": "Merge", "head": h1, "source": "slack"})
        seq2 = d1.state[pr_id].enqueue_seq
        assert seq2 > seq1 and d1.state[pr_id].queued == h1 and d1.state[pr_id].landed_seq < seq2
        enq2_id, enq2_eff = next(
            (eid, e) for eid, e in d1.log.pending() if e.kind == "enqueue" and changes.outbox_seq(eid) == seq2
        )
        assert "seq" not in enq2_eff.data
        for t in list(d1.running):
            t.cancel()
        if d1.running:
            await asyncio.gather(*list(d1.running), return_exceptions=True)

        rep = d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        crun = next(r.id for r in d1.state.live(Run) if r.about == rep["cleanup"])
        d1.submit("run.ended", crun, {"outcome": "ok"})
        while d1.state["lane-ops"].run:
            d1.submit("run.ended", d1.state["lane-ops"].run, {"outcome": "ok"})
        d1.log.db.execute("delete from outbox")

        # Running stale enqueue #1 effect does NOT call Repo.land and returns stale with seq1.
        stale_out = await changes.enqueuing(enq1_id, enq1_eff, d1.state)
        assert land_calls == [] and stale_out == ("change.landing", pr_id, {"head": h1, "stale": True, "seq": seq1})

        # Every possible late receipt from attempt #1 (same head H1!) is ignored while #2 is unsettled.
        for payload in (
            {"head": h1, "seq": seq1},
            {"head": h1, "seq": seq1, "stale": True},
            {"head": h1, "seq": seq1, "error": "TimeoutError()"},
            {"head": h1, "seq": seq1, "held": "conflicts", "holder": changes.CONFLICT},
        ):
            d1.submit("change.landing", pr_id, payload)
        d1.submit(
            "effect.failed",
            enq1_id,
            {"kind": "enqueue", "change": pr_id, "head": h1, "seq": seq1, "error": "TimeoutError()"},
        )
        assert d1.state[pr_id].open and d1.state[pr_id].queued == h1 and d1.state[pr_id].ready is True
        assert d1.state[pr_id].enqueue_seq == seq2 and d1.state[pr_id].landed_seq < seq2
        assert d1.state["lane-ops"].run is None and d1.state["lane-a"].run is None
        assert not any(e.kind in ("enqueue", "withdraw") for _, e in d1.log.pending())

        # Pre-settle absent read STILL cannot close because #2 has not settled!
        d1.submit(
            "change.read",
            pr_id,
            {
                "asked": h1,
                "head": h1,
                "state": "open",
                "queued": False,
                "read_seq": d1.state.seq,
                "title": "feat",
                "body": "",
                "base": "main",
                "branch": "feat",
                "files": ["app.py"],
                "comments": [],
                "checks": {"ci": "success"},
            },
        )
        assert d1.state[pr_id].open and d1.state[pr_id].queued == h1 and d1.state["lane-ops"].run is None

        # Now attempt #2 executes and settles -> emits fresh read -> confirms monitored!
        d1.executors = _noop_executors(**{"enqueue": changes.enqueuing, "change.read": changes.reading})
        d1.spawn(enq2_id, enq2_eff)
        await asyncio.wait_for(_wait_tasks(d1), timeout=2.0)
        assert land_calls == [h1]
        assert d1.state[pr_id].open and d1.state[pr_id].landed_seq >= seq2 and d1.state[pr_id].verified is True
        assert d1.state["lane-ops"].run is None and d1.state["lane-a"].run is None
        assert Log(db1).replay(rebuild=True) == d1.state
    finally:
        await _close(d1)

    # 2. Live lane: late receipts from attempt #1 never disturb same-head attempt #2 or clobber new-head H2!
    db2 = tmp_path / "seq-live.db"
    d2 = Daemon(Log(db2), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d2, head=h1)
        seq1 = d2.state[pr_id].enqueue_seq
        d2.submit("decision.undone", f"{pr_id}@{h1[:7]}", {})
        d2.submit("decision.answered", f"{pr_id}@{h1[:7]}", {"answer": "Merge", "head": h1, "source": "slack"})
        seq2 = d2.state[pr_id].enqueue_seq
        while d2.state["lane-a"].run:
            d2.submit("run.ended", d2.state["lane-a"].run, {"outcome": "ok"})
        d2.log.db.execute("delete from outbox")

        for payload in (
            {"head": h1, "seq": seq1},
            {"head": h1, "seq": seq1, "stale": True},
            {"head": h1, "seq": seq1, "error": "500"},
            {"head": h1, "seq": seq1, "held": "conflicts", "holder": changes.CONFLICT},
        ):
            d2.submit("change.landing", pr_id, payload)
        assert d2.state[pr_id].queued == h1 and d2.state[pr_id].ready is True and d2.state[pr_id].landed_seq < seq2
        assert d2.state["lane-a"].run is None and not any(e.kind == "withdraw" for _, e in d2.log.pending())

        # Move to H2 and re-enqueue H2: late ok receipt for H1 MUST NOT emit withdraw (would kill H2 auto-merge)!
        d2.submit(
            "github",
            "o/r",
            {
                "guid": "mv-h2",
                "event": "pull_request",
                "action": "synchronize",
                "numbers": [2],
                "head": h2,
                "state": "open",
            },
        )
        d2.submit(
            "change.read",
            pr_id,
            {
                "asked": h2,
                "head": h2,
                "state": "open",
                "title": "feat",
                "body": "",
                "base": "main",
                "branch": "feat",
                "files": ["app.py"],
                "comments": [],
                "checks": {"ci": "success"},
            },
        )
        d2.submit("change.graded", pr_id, {"head": h2, "read": h2, "kind": None, "verdict": "green"})
        d2.submit(
            "judge.answered",
            pr_id,
            {
                "question": "compatible",
                "tap": d2.state[pr_id].tap["seq"],
                "approved": h1,
                "head": h2,
                "compatible": True,
            },
        )
        assert d2.state[pr_id].queued == h2
        d2.log.db.execute("delete from outbox")
        d2.submit("change.landing", pr_id, {"head": h1, "seq": seq1})
        assert d2.state[pr_id].queued == h2 and not any(e.kind == "withdraw" for _, e in d2.log.pending())
        assert Log(db2).replay(rebuild=True) == d2.state
    finally:
        await _close(d2)


@pytest.mark.parametrize(
    "mode", ["land_timeout", "executor_timeout", "land_error", "stale_while_queued", "held_while_queued"]
)
async def test_123234_error_stale_held_timeout_never_prove_absence_and_dequeued_confirms_via_fresh_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    head, clock = "a" * 40, [1000.0]
    gql_state: dict[str, Any] = {
        "state": "OPEN",
        "head": head,
        "in_mq": False,
        "auto": {"enabledAt": "2026-12-11T00:00:00Z"},
    }

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], **gql_state)

    async def custom_land(self: Repo, change: Change, admin: bool = False) -> str | None:
        if mode == "land_timeout":
            raise TimeoutError("gh pr merge timed out after GitHub enabled auto-merge")
        if mode == "land_error":
            raise RuntimeError("502 Bad Gateway after GitHub enabled auto-merge")
        if mode == "held_while_queued":
            return "It conflicts with main and needs a rebase."
        return None

    async def timeout_executor(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        raise TimeoutError("enqueue executor timed out")

    monkeypatch.setattr(changes, "gh", fake_gh)
    monkeypatch.setattr(Repo, "land", custom_land)

    db_path = tmp_path / f"never-absent-{mode}.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d, head=head)
        enq_id, enq_eff = next((eid, e) for eid, e in d.log.pending() if e.kind == "enqueue")
        for t in list(d.running):
            t.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)

        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        crun = next(r.id for r in d.state.live(Run) if r.about == rep["cleanup"])
        d.submit("run.ended", crun, {"outcome": "ok"})
        while d.state["lane-ops"].run:
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})

        if mode == "stale_while_queued":
            # Red check before enqueue executes makes enqueue return stale=True even though GitHub still has auto-merge!
            d.submit(
                "github",
                "o/r",
                {"guid": "red-1", "event": "check_run", "numbers": [2], "head": head, "check": {"ci": "failure"}},
            )
            assert d.state[pr_id].fresh is False

        # Unsettled dequeued webhook MUST NOT close or emit a racing read!
        d.log.db.execute("delete from outbox")
        d.submit(
            "github",
            "o/r",
            {
                "guid": "deq-unsettled",
                "event": "pull_request",
                "action": "dequeued",
                "numbers": [2],
                "head": head,
                "state": "open",
            },
        )
        assert d.state[pr_id].open and not any(e.kind == "change.read" for _, e in d.log.pending())

        enq_exec = timeout_executor if mode == "executor_timeout" else changes.enqueuing
        d.executors = _noop_executors(**{"enqueue": enq_exec, "change.read": changes.reading})
        d.spawn(enq_id, enq_eff)
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)

        # Current attempt settled, fresh read saw auto-merge STILL enabled -> PR stays OPEN & MONITORED!
        assert d.state[pr_id].open and d.state[pr_id].queued == head
        assert d.state[pr_id].landed_seq >= d.state[pr_id].enqueue_seq
        assert d.state[pr_id].verified is True and changes.queue_status(d.state[pr_id]) == "monitored"
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None
        assert not any(e.kind in ("enqueue", "withdraw") for _, e in d.log.pending())

        # Delayed/stale dequeued webhook while auto-merge is STILL enabled on GitHub -> fresh read keeps it monitored!
        d.submit(
            "github",
            "o/r",
            {
                "guid": "deq-still-auto",
                "event": "pull_request",
                "action": "dequeued",
                "numbers": [2],
                "head": head,
                "state": "open",
            },
        )
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert d.state[pr_id].open and d.state[pr_id].verified is True
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None

        # Genuine dequeue (both merge queue and auto-merge disabled) -> dequeued webhook triggers fresh read -> closes!
        gql_state |= {"in_mq": False, "auto": None}
        d.submit(
            "github",
            "o/r",
            {
                "guid": "deq-real",
                "event": "pull_request",
                "action": "dequeued",
                "numbers": [2],
                "head": head,
                "state": "open",
            },
        )
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert not d.state[pr_id].open and d.state[pr_id].queued is None
        assert d.state["lane-ops"].run is not None and d.state["lane-a"].run is None
        assert not any(e.kind in ("enqueue", "withdraw") for _, e in d.log.pending())
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_123234_out_of_order_reads_and_pre_stop_absent_read_ignored(tmp_path: Path) -> None:
    h1, h2, clock = "1" * 40, "2" * 40, [1000.0]
    db_path = tmp_path / "ooo-reads.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d, head=h1)
        d.submit("change.landing", pr_id, {"head": h1, "seq": d.state[pr_id].enqueue_seq})
        pre_stop_seq = d.state.seq
        assert pre_stop_seq >= d.state[pr_id].landed_seq

        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        crun = next(r.id for r in d.state.live(Run) if r.about == rep["cleanup"])
        d.submit("run.ended", crun, {"outcome": "ok"})
        while d.state["lane-ops"].run:
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        d.log.db.execute("delete from outbox")

        base = {
            "asked": h1,
            "head": h1,
            "state": "open",
            "title": "feat",
            "body": "",
            "base": "main",
            "branch": "feat",
            "files": ["app.py"],
            "comments": [],
            "checks": {"ci": "success"},
        }

        # 1. Pre-Stop absent read (read_seq >= landed_seq but < stopped_seq) MUST NOT close!
        d.submit("change.read", pr_id, base | {"queued": False, "read_seq": pre_stop_seq})
        assert d.state[pr_id].open and d.state[pr_id].queued == h1 and d.state["lane-ops"].run is None

        # 2. Apply newer post-Stop positive read (read_seq = s2) -> monitored.
        s1 = d.state.seq
        d.submit("reacted", "noop", {})
        s2 = d.state.seq
        assert s2 > s1 >= d.state["lane-a"].stopped_seq
        d.submit("change.read", pr_id, base | {"queued": True, "read_seq": s2})
        assert d.state[pr_id].open and d.state[pr_id].verified is True and d.state[pr_id].read_seq == s2

        # 3. Older out-of-order reads (read_seq = s1 < s2) are COMPLETELY ignored:
        #    absent, unknown, gone, drifted head, or failed read cannot overwrite newer s2!
        d.submit("change.read", pr_id, base | {"queued": False, "checks": {"ci": "failure"}, "read_seq": s1})
        d.submit("change.read", pr_id, base | {"queued": None, "read_seq": s1})
        d.submit("change.read", pr_id, base | {"head": h2, "queued": False, "read_seq": s1})
        d.submit("change.read", pr_id, {"asked": h1, "head": h1, "gone": True, "read_seq": s1})
        d.submit(
            "effect.failed",
            "old-read.0",
            {"kind": "change.read", "change": pr_id, "head": h1, "read_seq": s1, "error": "503"},
        )
        chg = d.state[pr_id]
        assert chg.open and chg.head == h1 and chg.queued == h1 and chg.verified is True
        assert chg.checks == {"ci": "success"} and chg.unverified is None and chg.read_seq == s2
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None

        # 4. Newer read failure (read_seq = s4) flips to unknown and alerts once; older s3 positive read is ignored!
        s3 = d.state.seq
        d.submit("reacted", "noop2", {})
        s4 = d.state.seq
        d.submit(
            "effect.failed",
            "new-read.0",
            {"kind": "change.read", "change": pr_id, "head": h1, "read_seq": s4, "error": "503"},
        )
        assert (
            d.state[pr_id].verified is False and d.state[pr_id].read_seq == s4 and d.state["lane-ops"].run is not None
        )
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        d.submit("change.read", pr_id, base | {"queued": True, "read_seq": s3})
        assert d.state[pr_id].verified is False and d.state[pr_id].read_seq == s4 and d.state["lane-ops"].run is None

        # 5. Fresh read >= s4 confirms removal -> closes and notifies owner once!
        d.submit("change.read", pr_id, base | {"queued": False, "read_seq": d.state.seq})
        assert not d.state[pr_id].open and d.state[pr_id].queued is None and d.state["lane-ops"].run is not None
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


@pytest.mark.parametrize("stopped_before_upgrade", [True, False])
async def test_123234_pending_legacy_outbox_enqueue_on_upgrade_and_stale_withdraw_after_reenqueue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stopped_before_upgrade: bool
) -> None:
    h1, h2, clock = "a" * 40, "b" * 40, [1000.0]
    gql_state: dict[str, Any] = {"state": "OPEN", "head": h1, "in_mq": False, "auto": None}
    land_calls: list[str] = []
    withdraw_calls: list[str] = []

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], **gql_state)

    async def fake_land(self: Repo, change: Change, admin: bool = False) -> str | None:
        land_calls.append(change.head)
        gql_state["auto"] = {"enabledAt": "2026-12-11T00:00:00Z"}
        return None

    async def fake_withdraw(self: Repo, change: Change) -> None:
        withdraw_calls.append(change.head)

    monkeypatch.setattr(changes, "gh", fake_gh)
    monkeypatch.setattr(Repo, "land", fake_land)
    monkeypatch.setattr(Repo, "withdraw", fake_withdraw)

    # 1. Pending legacy outbox enqueue (no "seq" in outbox data, pre-upgrade saved Change/Lane without new fields).
    db_upg = tmp_path / f"legacy-enq-{stopped_before_upgrade}.db"
    d1 = Daemon(Log(db_upg), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d1, head=h1)
        enq_id, enq_eff = next((eid, e) for eid, e in d1.log.pending() if e.kind == "enqueue")
        for t in list(d1.running):
            t.cancel()
        if d1.running:
            await asyncio.gather(*list(d1.running), return_exceptions=True)

        if stopped_before_upgrade:
            rep = d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
            crun = next(r.id for r in d1.state.live(Run) if r.about == rep["cleanup"])
            d1.submit("run.ended", crun, {"outcome": "ok"})
            while d1.state["lane-ops"].run:
                d1.submit("run.ended", d1.state["lane-ops"].run, {"outcome": "ok"})

        # Emulate pre-upgrade DB: strip new fields from saved Change/Lane/schema and strip "seq" from outbox enqueue.
        saved_pr = json.loads(d1.log.db.execute("select data from subjects where id = ?", (pr_id,)).fetchone()[0])
        for f in ("verified", "unverified", "drifted", "enqueue_seq", "landed_seq", "read_seq"):
            saved_pr.pop(f, None)
        saved_lane = json.loads(d1.log.db.execute("select data from subjects where id = ?", ("lane-a",)).fetchone()[0])
        saved_lane.pop("stopped_seq", None)
        saved_schema = json.loads(d1.log.db.execute("select value from state where key = 'schema'").fetchone()[0])
        for f in ("verified", "unverified", "drifted", "enqueue_seq", "landed_seq", "read_seq"):
            saved_schema["Change"].pop(f, None)
        saved_schema["Lane"].pop("stopped_seq", None)
        legacy_outbox_data = json.dumps({"change": pr_id, "head": h1})
        with d1.log.db:
            d1.log.db.execute("delete from outbox")
            d1.log.db.execute("insert into outbox values (?, 'enqueue', ?)", (enq_id, legacy_outbox_data))
            d1.log.db.execute("update subjects set data = ? where id = ?", (json.dumps(saved_pr), pr_id))
            d1.log.db.execute("update subjects set data = ? where id = ?", (json.dumps(saved_lane), "lane-a"))
            d1.log.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema),))
    finally:
        await _close(d1)

    d2 = Daemon(
        Log(db_upg),
        _noop_executors(
            **{"enqueue": changes.enqueuing, "withdraw": changes.enqueuing, "change.read": changes.reading}
        ),
        now=lambda: clock[0],
    )
    try:
        assert d2.state[pr_id].enqueue_seq == 0 and d2.state[pr_id].landed_seq == 0
        d2.started()
        assert d2.state[pr_id].enqueue_seq > 0 and d2.state[pr_id].landed_seq < d2.state[pr_id].enqueue_seq
        if not stopped_before_upgrade:
            rep = d2.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
            crun = next(r.id for r in d2.state.live(Run) if r.about == rep["cleanup"])
            d2.submit("run.ended", crun, {"outcome": "ok"})
            while d2.state["lane-ops"].run:
                d2.submit("run.ended", d2.state["lane-ops"].run, {"outcome": "ok"})
            # Stop must not emit a racing read while legacy enqueue is unsettled.
            assert not any(e.kind == "change.read" for _, e in d2.log.pending())

        # Pre-settle absent read MUST NOT close PR while legacy outbox enqueue is still pending!
        k, s, pre_absent = await changes.reading("pre", Effect("change.read", {"change": pr_id, "head": h1}), d2.state)
        assert pre_absent["queued"] is False
        d2.submit(k, s, pre_absent)
        assert d2.state[pr_id].open and d2.state[pr_id].queued == h1 and d2.state["lane-ops"].run is None

        # Resume executes legacy outbox enqueue -> lands, settles, reads fresh -> monitored!
        d2.resume()
        await asyncio.wait_for(_wait_tasks(d2), timeout=2.0)
        assert land_calls == [h1]
        assert d2.state[pr_id].open and d2.state[pr_id].landed_seq >= d2.state[pr_id].enqueue_seq
        assert d2.state[pr_id].verified is True and d2.state["lane-ops"].run is None

        # Later genuine dequeue closes cleanly!
        gql_state |= {"in_mq": False, "auto": None}
        _advance_clock(d2, clock, d2.state[pr_id].wait.deadline)
        d2.submit("deadline.fired", pr_id, {"deadline": clock[0]})
        await asyncio.wait_for(_wait_tasks(d2), timeout=2.0)
        assert not d2.state[pr_id].open and d2.state["lane-ops"].run is not None and d2.state["lane-a"].run is None
    finally:
        await _close(d2)

    if not stopped_before_upgrade:
        return

    # 2. Stale withdraw after re-enqueue (same head H1 + new head H2, live + stopped + restart + legacy outbox)!
    db_wd = tmp_path / "stale-withdraw.db"
    d3 = Daemon(Log(db_wd), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d3, head=h1)
        d3.submit("change.landing", pr_id, {"head": h1, "seq": d3.state[pr_id].enqueue_seq})
        d3.log.db.execute("delete from outbox")

        # Undo emits withdraw (held pending in outbox), then re-approve re-enqueues SAME head H1!
        d3.submit("decision.undone", f"{pr_id}@{h1[:7]}", {})
        wd1_id, wd1_eff = next((eid, e) for eid, e in d3.log.pending() if e.kind == "withdraw")
        d3.submit("decision.answered", f"{pr_id}@{h1[:7]}", {"answer": "Merge", "head": h1, "source": "slack"})
        enq2_id, enq2_eff = next((eid, e) for eid, e in d3.log.pending() if e.kind == "enqueue")
        for t in list(d3.running):
            t.cancel()
        if d3.running:
            await asyncio.gather(*list(d3.running), return_exceptions=True)

        # Executing stale withdraw (new seq AND legacy outbox form without "seq") MUST NOT call Repo.withdraw!
        d3.executors = _noop_executors(**{"withdraw": changes.enqueuing, "enqueue": changes.enqueuing})
        d3.spawn(wd1_id, wd1_eff)
        d3.spawn(wd1_id, Effect("withdraw", {"change": pr_id, "head": h1}))
        await asyncio.wait_for(_wait_tasks(d3), timeout=2.0)
        assert withdraw_calls == [] and d3.state[pr_id].queued == h1 and d3.state.defects == {}

        # Move to H2 (emits withdraw for H1, held pending), then approve & re-enqueue H2 -> Stop -> restart!
        d3.log.db.execute("delete from outbox")
        assert "seq" not in wd1_eff.data and "seq" not in enq2_eff.data
        d3.submit("change.landing", pr_id, {"head": h1, "seq": changes.outbox_seq(enq2_id)})
        d3.submit(
            "github",
            "o/r",
            {
                "guid": "mv2",
                "event": "pull_request",
                "action": "synchronize",
                "numbers": [2],
                "head": h2,
                "state": "open",
            },
        )
        wd2_id, wd2_eff = next((eid, e) for eid, e in d3.log.pending() if e.kind == "withdraw")
        d3.submit(
            "change.read",
            pr_id,
            {
                "asked": h2,
                "head": h2,
                "state": "open",
                "title": "feat",
                "body": "",
                "base": "main",
                "branch": "feat",
                "files": ["app.py"],
                "comments": [],
                "checks": {"ci": "success"},
            },
        )
        d3.submit("change.graded", pr_id, {"head": h2, "read": h2, "kind": None, "verdict": "green"})
        d3.submit(
            "judge.answered",
            pr_id,
            {
                "question": "compatible",
                "tap": d3.state[pr_id].tap["seq"],
                "approved": h1,
                "head": h2,
                "compatible": True,
            },
        )
        assert d3.state[pr_id].queued == h2
        enq3_id, enq3_eff = next(
            (eid, e) for eid, e in d3.log.pending() if e.kind == "enqueue" and e.data["head"] == h2
        )
        for t in list(d3.running):
            t.cancel()
        if d3.running:
            await asyncio.gather(*list(d3.running), return_exceptions=True)

        rep = d3.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        crun = next(r.id for r in d3.state.live(Run) if r.about == rep["cleanup"])
        d3.submit("run.ended", crun, {"outcome": "ok"})
        while d3.state["lane-ops"].run:
            d3.submit("run.ended", d3.state["lane-ops"].run, {"outcome": "ok"})
        # Keep stale withdraw (wd2) and current enqueue (enq3) in outbox across restart!
        with d3.log.db:
            d3.log.db.execute("delete from outbox")
            d3.log.db.execute("insert into outbox values (?, 'withdraw', ?)", (wd2_id, json.dumps(wd2_eff.data)))
            d3.log.db.execute("insert into outbox values (?, 'enqueue', ?)", (enq3_id, json.dumps(enq3_eff.data)))
    finally:
        await _close(d3)

    gql_state = {"state": "OPEN", "head": h2, "in_mq": False, "auto": None}
    land_calls.clear()
    d4 = Daemon(
        Log(db_wd),
        _noop_executors(
            **{"withdraw": changes.enqueuing, "enqueue": changes.enqueuing, "change.read": changes.reading}
        ),
        now=lambda: clock[0],
    )
    try:
        d4.started()
        d4.resume()
        await asyncio.wait_for(_wait_tasks(d4), timeout=2.0)
        assert withdraw_calls == [] and land_calls == [h2]
        assert d4.state[pr_id].open and d4.state[pr_id].queued == h2 and d4.state[pr_id].verified is True
        assert d4.state["lane-ops"].run is None and d4.state["lane-a"].run is None and d4.state.defects == {}
        assert Log(db_wd).replay(rebuild=True) == d4.state
    finally:
        await _close(d4)


@pytest.mark.parametrize("fresh_outcome", ["absent", "queued", "unknown"])
async def test_127632_p4_pre_enqueue_read_without_read_seq_does_not_stale_fresh_read_or_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fresh_outcome: str
) -> None:
    h1, clock = "1" * 40, [1000.0]
    gql_state: dict[str, Any] = {"state": "OPEN", "head": h1, "in_mq": False, "auto": None}
    land_calls: list[str] = []
    withdraw_calls: list[str] = []

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], **gql_state)

    async def fake_land(self: Repo, change: Change, admin: bool = False) -> str | None:
        land_calls.append(change.head)
        return None

    async def fake_withdraw(self: Repo, change: Change) -> None:
        withdraw_calls.append(change.head)

    monkeypatch.setattr(changes, "gh", fake_gh)
    monkeypatch.setattr(Repo, "land", fake_land)
    monkeypatch.setattr(Repo, "withdraw", fake_withdraw)
    if fresh_outcome == "unknown":
        monkeypatch.setitem(changes.REPOS, "o/r", Repo("o/r", {"follow": ["trunk"]}))

    db_path = tmp_path / f"p4-{fresh_outcome}.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = "o/r#2"
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-ops", {"channel": "C2"})
        d.submit("lane.asked", "lane-a", {"text": "land it"})
        ask_id = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_id, {"brief": "open PR", "role": "research"})
        rid = next(r.id for r in d.state.live(Run) if r.role == "research")
        d.submit("change.reported", pr_id, {"run": rid, "head": h1})
        d.submit(
            "change.read",
            pr_id,
            {
                "asked": h1,
                "head": h1,
                "state": "open",
                "title": "feat",
                "body": "",
                "base": "main",
                "branch": "feat",
                "files": ["app.py"],
                "comments": [],
                "checks": {"ci": "success"},
                "node": "PR_2",
                "home": "o/r",
            },
        )
        d.submit("change.graded", pr_id, {"head": h1, "read": h1, "kind": None, "verdict": "green"})
        d.submit("run.ended", rid, {"outcome": "ok"})
        while d.state["lane-a"].run:
            d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        await _wait_tasks(d)
        d.log.db.execute("delete from outbox")
        assert d.state[pr_id].queued is None

        # 1. Start a real pre-enqueue read BEFORE approval/enqueue -> reading() omits queued and read_seq!
        pre_k, pre_s, pre_data = await changes.reading(
            "pre-enq", Effect("change.read", {"change": pr_id, "head": h1}), d.state
        )
        assert pre_k == "change.read" and pre_s == pr_id
        assert "read_seq" not in pre_data and "queued" not in pre_data

        # 2. Approve/enqueue, Stop lane-a, finish cleanup; enqueue stays unsettled until receipt.
        d.submit("decision.answered", f"{pr_id}@{h1[:7]}", {"answer": "Merge", "head": h1, "source": "slack"})
        enq_id, enq_eff = next((eid, e) for eid, e in d.log.pending() if e.kind == "enqueue")
        assert "seq" not in enq_eff.data and changes.outbox_seq(enq_id) == d.state[pr_id].enqueue_seq
        for t in list(d.running):
            t.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)

        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        crun = next(r.id for r in d.state.live(Run) if r.about == rep["cleanup"])
        d.submit("run.ended", crun, {"outcome": "ok"})
        while d.state["lane-ops"].run:
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        d.log.db.execute("delete from outbox")

        # 3. Execute enqueue receipt -> settles landed_seq and starts receipt's fresh read (held after reading()).
        if fresh_outcome == "queued":
            gql_state["auto"] = {"enabledAt": "2026-12-11T00:00:00Z"}
        fresh_started, release_fresh = asyncio.Event(), asyncio.Event()
        fresh_captured: list[dict[str, Any]] = []

        async def gated_read(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
            kind, subj, data = await changes.reading(id, effect, state)
            fresh_captured.append(dict(data))
            fresh_started.set()
            await release_fresh.wait()
            return kind, subj, dict(data)

        d.executors = _noop_executors(**{"enqueue": changes.enqueuing, "change.read": gated_read})
        d.spawn(enq_id, enq_eff)
        await asyncio.wait_for(fresh_started.wait(), timeout=2.0)
        assert land_calls == [h1]
        assert d.state[pr_id].open and d.state[pr_id].landed_seq >= d.state[pr_id].enqueue_seq
        assert d.state[pr_id].read_seq == 0
        assert len(fresh_captured) == 1
        fresh_data = fresh_captured[0]
        fresh_seq = fresh_data["read_seq"]
        assert fresh_seq == d.state.seq and fresh_seq >= d.state[pr_id].landed_seq
        assert fresh_data["queued"] is (
            False if fresh_outcome == "absent" else True if fresh_outcome == "queued" else None
        )

        # 4. Pre-enqueue unstamped read arrives AFTER fresh read started -> must NOT bump read_seq or close!
        d.submit(pre_k, pre_s, pre_data)
        arrival_seq = d.state.seq
        assert arrival_seq > fresh_seq
        assert d.state[pr_id].open and d.state[pr_id].queued == h1 and d.state[pr_id].read_seq == 0
        assert d.state[pr_id].verified is False and d.state[pr_id].unverified is None
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None

        # Unstamped synthetic absent read and unstamped read failure also never close, alert, or bump read_seq.
        d.submit("change.read", pr_id, dict(pre_data) | {"queued": False})
        d.submit("effect.failed", "unstamped.0", {"kind": "change.read", "change": pr_id, "head": h1, "error": "503"})
        assert d.state[pr_id].open and d.state[pr_id].queued == h1 and d.state[pr_id].read_seq == 0
        assert d.state[pr_id].verified is False and d.state[pr_id].unverified is None
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None

        # 5. Release receipt's fresh read (read_seq = F < arrival_seq) -> lands and confirms immediately!
        release_fresh.set()
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        if fresh_outcome == "absent":
            assert not d.state[pr_id].open and d.state[pr_id].queued is None
            assert d.state[pr_id].read_seq == fresh_seq
            assert d.state["lane-ops"].run is not None and d.state["lane-a"].run is None
        elif fresh_outcome == "queued":
            assert d.state[pr_id].open and d.state[pr_id].verified is True and d.state[pr_id].read_seq == fresh_seq
            assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None
            # Even another late unstamped pre-enqueue read after verification keeps verified=True and read_seq=F.
            d.submit(pre_k, pre_s, pre_data)
            assert d.state[pr_id].open and d.state[pr_id].verified is True and d.state[pr_id].read_seq == fresh_seq
            assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None
        else:
            assert d.state[pr_id].open and d.state[pr_id].verified is False
            assert d.state[pr_id].unverified == "lane-ops" and d.state[pr_id].read_seq == fresh_seq
            assert d.state["lane-ops"].run is not None and d.state["lane-a"].run is None

        assert withdraw_calls == [] and land_calls == [h1]
        assert not any(e.kind in ("enqueue", "withdraw") for _, e in d.log.pending())
        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_127632_outbox_seq_enqueue_failure_correlation_and_seq_payload_compat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h1, clock = "1" * 40, [1000.0]
    gql_state: dict[str, Any] = {"state": "OPEN", "head": h1, "in_mq": False, "auto": None}

    async def fake_gh(*argv: str) -> str:
        return _gql_pr(argv[-1], **gql_state)

    async def fail_enqueue(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        raise TimeoutError("enqueue RPC timed out")

    monkeypatch.setattr(changes, "gh", fake_gh)

    db_path = tmp_path / "outbox-seq-fail.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        pr_id = await _setup_live_approved_pending_enqueue(d, head=h1)
        seq1 = d.state[pr_id].enqueue_seq
        enq1_id, enq1_eff = next((eid, e) for eid, e in d.log.pending() if e.kind == "enqueue")
        assert changes.outbox_seq(enq1_id) == seq1 and "seq" not in enq1_eff.data

        d.submit("decision.undone", f"{pr_id}@{h1[:7]}", {})
        d.submit("decision.answered", f"{pr_id}@{h1[:7]}", {"answer": "Merge", "head": h1, "source": "slack"})
        seq2 = d.state[pr_id].enqueue_seq
        enq2_id, enq2_eff = next(
            (eid, e) for eid, e in d.log.pending() if e.kind == "enqueue" and changes.outbox_seq(eid) == seq2
        )
        assert seq2 > seq1 and "seq" not in enq2_eff.data
        for t in list(d.running):
            t.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)

        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        crun = next(r.id for r in d.state.live(Run) if r.about == rep["cleanup"])
        d.submit("run.ended", crun, {"outcome": "ok"})
        while d.state["lane-ops"].run:
            d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        d.log.db.execute("delete from outbox")

        # Stale attempt #1 fails through real Daemon.execute (no "seq" in effect.data -> correlated by outbox_seq(id)).
        d.executors = _noop_executors(**{"enqueue": fail_enqueue, "change.read": changes.reading})
        d.spawn(enq1_id, enq1_eff)
        # Also verify explicit "seq" in effect.data stays respected even with a non-numeric outbox id.
        stale_with_seq = await changes.enqueuing(
            "legacy.0", Effect("enqueue", {"change": pr_id, "head": h1, "seq": seq1}), d.state
        )
        assert stale_with_seq == ("change.landing", pr_id, {"head": h1, "stale": True, "seq": seq1})
        d.spawn("legacy.0", Effect("enqueue", {"change": pr_id, "head": h1, "seq": seq1}))
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert d.state[pr_id].open and d.state[pr_id].enqueue_seq == seq2 and d.state[pr_id].landed_seq < seq2
        assert d.state["lane-ops"].run is None and d.state["lane-a"].run is None

        # Pre-settle absent read STILL cannot close while attempt #2 is unsettled!
        k, s, pre_absent = await changes.reading("pre", Effect("change.read", {"change": pr_id, "head": h1}), d.state)
        assert pre_absent["queued"] is False
        d.submit(k, s, pre_absent)
        assert d.state[pr_id].open and d.state[pr_id].queued == h1 and d.state["lane-ops"].run is None

        # Current attempt #2 fails through real Daemon.execute -> outbox_seq(enq2_id) == seq2 settles and reads fresh!
        d.spawn(enq2_id, enq2_eff)
        await asyncio.wait_for(_wait_tasks(d), timeout=2.0)
        assert not d.state[pr_id].open and d.state[pr_id].queued is None
        assert d.state[pr_id].landed_seq >= seq2
        assert d.state["lane-ops"].run is not None and d.state["lane-a"].run is None
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)
