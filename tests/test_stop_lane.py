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

from cc_unichat import cli, marks, pages, reduce, run, web
from cc_unichat.changes import REPOS, Approval, Change, Repo
from cc_unichat.curate import Curation
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.hosts import CURSOR, META, PROFILES
from cc_unichat.log import Log
from cc_unichat.model import (
    OWNER,
    Ask,
    Decision,
    Effect,
    Event,
    Lane,
    Launch,
    Post,
    Record,
    Ruling,
    Run,
    State,
    Task,
    Wait,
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


def test_drive_stop_help_is_explicit_about_permanent_whole_lane_scope_and_obsolete_helpers_deleted() -> None:
    runner = CliRunner()
    for args in (["drive", "stop", "--help"], ["stop-lane", "--help"]):
        res = runner.invoke(cli.main, args)
        assert res.exit_code == 0, res.output
        low = res.output.lower()
        assert "permanently" in low and "whole lane" in low and "lane-main" in low
    grp = runner.invoke(cli.main, ["drive", "--help"])
    assert grp.exit_code == 0 and "permanently stop a whole lane" in grp.output.lower()
    shown = cli.usage("drive stop").lower()
    assert "permanently" in shown and "whole lane" in shown
    for dead in ("lane_resources", "valid_cleanup_owner", "assign_cleanup"):
        assert not hasattr(reduce, dead)
    assert not hasattr(Daemon, "stop_report")


async def test_stop_lane_cancels_work_withdraws_only_open_cards_preserves_rulings_and_forbids_undo(
    tmp_path: Path,
) -> None:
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

        cur = Curation(id="curate-lane-a", wait=Wait(deadline=2500.0), lane="lane-a")
        d.state = d.state.put(cur)

        # Open card + dependent task, answered card (with open Undo!), ruling, record, non-queued PR, queued PR.
        d.submit("decide", "ask-2", {"doc": ASKED})
        open_dec = next(x.id for x in d.state.live(Decision) if x.lane == "lane-a")
        open_post = next(p.id for p in d.state.of(Post) if p.about == open_dec)
        d.submit("post.published", open_post, {"ref": "https://acme.slack.com/archives/C1/p20"})
        d.submit("task", "ask-2", {"brief": "after decision", "role": "builder", "after": [open_dec]})
        dec_dep_task = next(t.id for t in d.state.live(Task) if t.brief == "after decision")

        d.submit("decide", "ask-2", {"doc": ASKED})
        answered_dec = next(x.id for x in d.state.live(Decision) if x.lane == "lane-a" and x.id != open_dec)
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
        assert reply == {"seq": d.state.seq, "unfinished_teardown": [], "launches": []}
        assert d.state["lane-a"].cleanup_owner == MAIN
        assert f"ask-cleanup-lane-a.{MAIN}" not in d.state.subjects
        assert f"task-cleanup-lane-a.{MAIN}" not in d.state.subjects
        assert not any(e.kind == "run.start" for _, e in d.log.pending())

        # Queued, check-back, decision-dependent task, ask, and curation are closed; active runs receive run.stop.
        for tid in (queued_task, checkback_task, dec_dep_task):
            assert not d.state[tid].open and d.state[tid].outcome == "stopped"
        assert not d.state["ask-2"].open and not d.state["curate-lane-a"].open
        pending = d.log.pending()
        assert {e.data["run"] for _, e in pending if e.kind == "run.stop"} == {owner_run, research_run, builder_run}
        assert all(d.state[rid].open for rid in (owner_run, research_run, builder_run))

        # Open cards withdrawn; answered decision, rulings, and records preserved; open Undo closed & undo refused.
        assert not d.state[open_dec].open and d.state[open_dec].closed == "lane stopped: operator halted drive"
        assert not d.state["o/r#1@abc1234"].open and d.state["o/r#1@abc1234"].closed is not None
        assert d.state[answered_dec].answer == "Merge" and d.state[answered_dec].closed is None
        assert not d.state[f"undo-{answered_dec}"].open
        assert "refused" in d.answer({"kind": "decision.undone", "subject": answered_dec, "data": {}})
        d.submit("decision.undone", answered_dec, {})
        assert not d.state[answered_dec].open and d.state[answered_dec].answer == "Merge"
        assert d.state[ruling_id].words == "Never drop cleanup ownership" and d.state["proj/RL001"] == rec

        # New work in stopped lane is permanently blocked across task, decide, ask, and drive commands.
        assert "stopped" in d.answer({"kind": "task", "subject": "ask-2", "data": {"brief": "more"}})["refused"]
        assert "stopped" in d.answer({"kind": "decide", "subject": "lane-a", "data": {"doc": ASKED}})["refused"]
        assert "stopped" in d.answer({"kind": "lane.asked", "subject": "lane-a", "data": {"text": "new"}})["refused"]
        drive_def = {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "do a"}]}
        assert (
            "stopped" in d.answer({"kind": "drive.check", "subject": "lane-a", "data": {"drive": drive_def}})["refused"]
        )
        assert (
            "stopped"
            in d.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": drive_def}})["refused"]
        )

        # Already-queued merge reconciles and records actual outcome without opening cards or waking stopped lane.
        assert not d.state["o/r#1"].open and d.state["o/r#2"].open
        d.submit(
            "change.read",
            "o/r#2",
            {
                "head": "def5678",
                "asked": "def5678",
                "state": "merged",
                "title": "Queued PR",
                "body": "",
                "base": "main",
                "branch": "feat",
                "files": [],
                "comments": [],
                "checks": {},
            },
        )
        assert not d.state["o/r#2"].open and d.state["o/r#2"].status == "merged" and d.state["o/r#2"].queued is None

        # Delivery complete is NEVER claimed on stopped ask.
        ask = d.state["ask-2"]
        assert not ask.open and ask.stopped == "operator halted drive"
        assert marks.mark(d.state, ask) is None
        assert pages.ask_status(ask, {}) == ("stopped", "operator halted drive")
        assert web.item_row(d.state, "ask-2", 1000.0)["status"] == "stopped"
        done_ref = d.answer(
            {
                "kind": "say",
                "subject": "ask-2",
                "data": {"doc": {"blocks": [{"kind": "text", "text": "done"}]}, "done": True},
            }
        )
        assert "refused" in done_ref and "stopped" in done_ref["refused"]
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_controlling_lane_protected_and_owner_messages_never_silently_dropped(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "ctrl.db"), _noop_executors(), now=lambda: 100.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", MAIN, {"channel": "C0"})
        d.submit("lane.configured", "lane-drive", {"channel": "C1"})
        d.submit("owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "start", "channel": "C1"})
        d.submit("judge.answered", "ask-4", {"question": "route", "lane": "lane-drive", "channel": "C1"})

        # Permanent disablement of controlling lanes MAIN and META is REFUSED.
        assert (
            "controlling lane" in d.answer({"kind": "lane.stopped", "subject": MAIN, "data": {"why": "no"}})["refused"]
        )
        assert (
            "controlling lane" in d.answer({"kind": "lane.stopped", "subject": META, "data": {"why": "no"}})["refused"]
        )

        # Stop lane-drive, then owner replies in lane-drive's thread -> routes to surviving MAIN, never dropped.
        rep = d.answer({"kind": "lane.stopped", "subject": "lane-drive", "data": {"why": "halted", "owner": META}})
        assert rep == {"seq": d.state.seq, "unfinished_teardown": [], "launches": []}
        assert d.state["lane-drive"].cleanup_owner == META
        assert d.state[META].run is None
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


async def test_durable_ordinary_cleanup_task_alerted_and_reassigned_when_owner_stops(tmp_path: Path) -> None:
    clock = [2000.0]
    d = Daemon(Log(tmp_path / "clean.db"), _noop_executors(), now=lambda: clock[0])
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-ops", {"channel": "C2"})
        d.submit("lane.configured", "lane-ops2", {"channel": "C3"})
        d.submit("lane.asked", "lane-a", {"text": "work a"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_a, {"brief": "build a", "role": "builder"})
        lost_rid = next(r.id for r in d.state.live(Run) if r.role == "builder")
        d.submit(
            "run.started", lost_rid, {"host": "bx_ret", "workspace": "w-retained", "stream": "/s/ret.jsonl", "pid": 55}
        )
        d.submit("run.ended", lost_rid, {"outcome": "lost", "result": "lost: box silent"})
        while retries := [r.id for r in d.state.live(Run) if r.role == "builder"]:
            d.submit("run.ended", retries[0], {"outcome": "unstarted", "result": "no box"})
        while d.state["lane-a"].run:
            d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

        # Stop lane-a naming surviving lane-ops -> records cleanup_owner without creating a verification task or wake.
        d.log.db.execute("delete from outbox")
        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        assert rep == {"seq": d.state.seq, "unfinished_teardown": [], "launches": []}
        assert d.state["lane-a"].cleanup_owner == "lane-ops"
        assert d.state["lane-ops"].run is None
        assert not any(t.needs.get("cleanup_for") == "lane-a" for t in d.state.of(Task))
        assert not any(e.kind == "run.start" for _, e in d.log.pending())
        first_at = d.state["lane-a"].stopped_at

        # Idempotent re-stop (same owner OR omitted owner OR bogus owner) keeps cleanup_owner & stopped_at without waking.
        clock[0] = 2020.0
        for extra in ({"owner": "lane-ops"}, {}, {"owner": "lane-a"}, {"owner": "lane-missing"}):
            rep_again = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", **extra}})
            assert rep_again == {"seq": d.state.seq, "unfinished_teardown": [], "launches": []}
            assert d.state["lane-a"].cleanup_owner == "lane-ops"
            assert d.state["lane-a"].stopped_at == first_at
            assert d.state["lane-ops"].run is None
            assert not any(t.needs.get("cleanup_for") == "lane-a" for t in d.state.of(Task))

        # If surviving owner lane-ops ITSELF stops with replacement --owner lane-ops2: alerted AND reassigned.
        d.log.db.execute("delete from outbox")
        rep_ops = d.answer(
            {"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops", "owner": "lane-ops2"}}
        )
        assert rep_ops == {"seq": d.state.seq, "unfinished_teardown": [], "launches": []}
        assert d.state["lane-a"].cleanup_owner == "lane-ops2"
        assert d.state["lane-ops"].cleanup_owner == "lane-ops2"
        assert d.state["lane-ops2"].run is None
        assert any(
            e.kind == "operator.tell" and "lane-a" in e.data["text"] and "lane-ops2" in e.data["text"]
            for _, e in d.log.pending()
        )

        # If lane-ops2 stops WITHOUT replacement owner -> alerted & reassigned to MAIN (never dropped!).
        d.log.db.execute("delete from outbox")
        rep_ops2 = d.answer({"kind": "lane.stopped", "subject": "lane-ops2", "data": {"why": "retire ops2"}})
        assert rep_ops2 == {"seq": d.state.seq, "unfinished_teardown": [], "launches": []}
        assert d.state["lane-a"].cleanup_owner == MAIN
        assert d.state["lane-ops"].cleanup_owner == MAIN
        assert d.state["lane-ops2"].cleanup_owner == MAIN
        assert not any(t.needs.get("cleanup_for") for t in d.state.of(Task))
        assert not any(e.kind == "run.start" for _, e in d.log.pending())
        assert any(
            e.kind == "operator.tell" and "lane-a" in e.data["text"] and MAIN in e.data["text"]
            for _, e in d.log.pending()
        )
        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(tmp_path / "clean.db").replay() == d.state
        assert Log(tmp_path / "clean.db").replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_cli_stop_owners_fallback_remaining_teardown_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    clock = [500.0]
    db_path = tmp_path / "owners.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: clock[0])
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10, "job_caps": 10})
        for lid, ch in (
            ("lane-live", "C1"),
            ("lane-stopped", "C2"),
            ("lane-missing-own", "C3"),
            ("lane-self-own", "C4"),
            ("lane-dead-own", "C5"),
            ("lane-drive", "C6"),
        ):
            d.submit("lane.configured", lid, {"channel": ch})

        # Start a drive with one finished teardown (td_done) and one unfinished teardown (td_open).
        defn = {
            "deliverable": "Teardown handover",
            "items": [
                {
                    "id": "exp_done",
                    "worker": "builder",
                    "brief": "Done exp",
                    "teardown": "td_done",
                },
                {"id": "td_done", "worker": "builder", "brief": "Done td", "after": ["exp_done"]},
                {
                    "id": "exp_open",
                    "worker": "builder",
                    "brief": "Open exp",
                    "teardown": "td_open",
                },
                {"id": "td_open", "worker": "builder", "brief": "Open td", "after": ["exp_open"]},
            ],
        }
        st = d.answer({"kind": "drive.started", "subject": "lane-drive", "data": {"drive": defn}})
        assert "tasks" in st
        for item in ("exp_done", "td_done"):
            tid = st["tasks"][item]
            rid = next(r.id for r in d.state.live(Run) if r.about == tid)
            d.submit("run.ended", rid, {"outcome": "ok", "result": "ok"})
        open_exp_run = next(r.id for r in d.state.live(Run) if r.about == st["tasks"]["exp_open"])

        async with await d.listen(tmp_path / "ccu.sock"):
            runner = CliRunner()

            async def run_cli(*args: str) -> dict[str, Any]:
                res = await asyncio.to_thread(runner.invoke, cli.main, list(args), env={})
                assert res.exit_code == 0, res.output
                out = json.loads(res.output)
                assert set(out) == {"seq", "unfinished_teardown", "launches"}
                return out

            # 1. Live owner via ccu drive stop.
            assert (await run_cli("drive", "stop", "lane-stopped", "halt 1", "--owner", "lane-live"))[
                "unfinished_teardown"
            ] == []
            assert d.state["lane-stopped"].cleanup_owner == "lane-live"
            assert d.state["lane-live"].run is None

            # 2. Missing owner (omitted and unknown lane) -> falls back to MAIN.
            await run_cli("drive", "stop", "lane-missing-own", "halt 2", "--owner", "lane-ghost")
            assert d.state["lane-missing-own"].cleanup_owner == MAIN

            # 3. Self owner -> NO self-handoff, falls back to MAIN.
            await run_cli("drive", "stop", "lane-self-own", "halt 3", "--owner", "lane-self-own")
            assert d.state["lane-self-own"].cleanup_owner == MAIN

            # 4. Already-stopped owner -> NO handoff to stopped lane, falls back to MAIN.
            await run_cli("drive", "stop", "lane-dead-own", "halt 4", "--owner", "lane-stopped")
            assert d.state["lane-dead-own"].cleanup_owner == MAIN

            # 5. Drive stop reports unfinished teardown item IDs without queuing a verification task or waking the owner.
            r5 = await run_cli("drive", "stop", "lane-drive", "halt drive", "--owner", "lane-live")
            assert r5["unfinished_teardown"] == ["td_open"]
            assert d.state["lane-drive"].cleanup_owner == "lane-live"
            assert d.state["lane-live"].run is None
            assert "task-cleanup-lane-drive.lane-live" not in d.state.subjects
            assert "ask-cleanup-lane-drive.lane-live" not in d.state.subjects
            wake_ev = Event(r5["seq"], 500.0, "lane.stopped", "lane-drive", {"why": "halt drive", "owner": "lane-live"})
            assert run.returned(d.state, wake_ev) == {}
            # Repeated stop does not extend an active stopping run's CHECK_LEASE deadline.
            dl0 = d.state[open_exp_run].wait.deadline
            clock[0] = 525.0
            await run_cli("drive", "stop", "lane-drive", "halt drive")
            assert d.state["lane-drive"].cleanup_owner == "lane-live" and d.state[open_exp_run].wait.deadline == dl0

            # 6. Explicit live-to-live reassignment updates cleanup_owner without waking either owner.
            await run_cli("drive", "stop", "lane-drive", "move to meta", "--owner", META)
            assert d.state["lane-drive"].cleanup_owner == META and d.state[META].run is None
            await run_cli("drive", "stop", "lane-drive", "move back", "--owner", "lane-live")
            assert d.state["lane-drive"].cleanup_owner == "lane-live" and d.state["lane-live"].run is None

            # 7. Stopping lane-live naming its own dependent stopped lane -> no dead self-transfer, all move to MAIN.
            await run_cli("drive", "stop", "lane-live", "retire live", "--owner", "lane-drive")
            for lid in ("lane-live", "lane-stopped", "lane-drive"):
                assert d.state[lid].cleanup_owner == MAIN
            assert not any(t.needs.get("cleanup_for") for t in d.state.of(Task))

        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(db_path).replay() == d.state
        assert Log(db_path).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_late_launch_after_check_lease_and_restart_and_cli_drive_stop(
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

        # Stop lane-a via ccu drive stop CLI with --owner lane-meta; let CHECK_LEASE expire BEFORE run.started.
        async with await d1.listen(tmp_path / "ccu.sock"):
            res = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "stop", "lane-a", "halt research", "--owner", META], env={}
            )
            assert res.exit_code == 0, res.output
            out = json.loads(res.output)
            assert out == {"seq": d1.state.seq, "unfinished_teardown": [], "launches": []}
        assert d1.state["lane-a"].stopped == "halt research" and d1.state["lane-a"].cleanup_owner == META
        assert d1.state[META].run is None
        deadline = d1.state[rid].wait.deadline
        d1.submit("deadline.fired", rid, {"deadline": deadline})
        assert not d1.state[rid].open and d1.state[rid].outcome == "stopped"
        assert not any(k.startswith("host.lost") for k in d1.state.defects)

        # In-flight launch arrives late after CHECK_LEASE -> reopens for stop, wakes cleanup owner, survives restart.
        stream = tmp_path / "late.jsonl"
        stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        d1.log.db.execute("delete from outbox")
        d1.submit("run.started", rid, {"host": "local", "stream": str(stream), "pid": 99999})
        assert d1.state[rid].open and d1.state[rid].stream == str(stream)
        assert d1.state[META].run is not None
        assert any(e.kind == "run.stop" and e.data["run"] == rid for _, e in d1.log.pending())
        d1.log.db.execute("delete from outbox")
    finally:
        await _close(d1)

    # Restart daemon -> still knows lane-a is stopped & re-emits run.stop (NEVER run.check/run.follow).
    d2 = Daemon(Log(db_path), _noop_executors(), now=lambda: 200.0)
    try:
        assert d2.state["lane-a"].stopped == "halt research" and d2.state["lane-a"].cleanup_owner == META
        d2.started()
        pending = d2.log.pending()
        assert any(e.kind == "run.stop" and e.data["run"] == rid for _, e in pending)
        assert not any(e.kind in ("run.check", "run.follow") and e.data["run"] == rid for _, e in pending)
        assert Log(db_path).replay() == d2.state
        assert Log(db_path).replay(rebuild=True) == d2.state
    finally:
        await _close(d2)


def test_late_local_unconfirmed_stop_and_release_exhaustion_wake_cleanup_owner() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.configured", "lane-ops", channel="C2")
    story("lane.asked", "lane-a", text="work")
    ask_a = next(a.id for a in story.state.live(Ask) if a.lane == "lane-a")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("task", ask_a, brief="local run", role="research")
    loc_rid = next(r.id for r in story.state.live(Run) if r.role == "research")
    story("run.started", loc_rid, host="local", stream="/s/loc.jsonl", pid=4242)
    story("task", ask_a, brief="box run", role="builder")
    box_rid = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("run.started", box_rid, host="bx_9", workspace="w-9", stream="/s/box.jsonl", pid=4343)

    story("lane.stopped", "lane-a", why="halt", owner="lane-ops")
    assert story.state["lane-ops"].run is None
    assert "task-cleanup-lane-a.lane-ops" not in story.state.subjects

    # 1. Local run never confirms stop across HEARTBEAT_LIMIT -> wakes lane-ops.
    while story.state[loc_rid].open:
        story("deadline.fired", loc_rid, deadline=story.state[loc_rid].wait.deadline)
    assert story.state[loc_rid].outcome == "lost" and "stop did not finish" in (story.state[loc_rid].result or "")
    assert story.state["lane-ops"].run is not None
    while story.state["lane-ops"].run:
        story("run.ended", story.state["lane-ops"].run, outcome="ok")

    # 2. Remote run ends -> host.release exhausts RELEASE_TRIES -> tallies host.unreleased & wakes lane-ops.
    story("run.ended", box_rid, outcome="stopped", result="stopped: halt")
    rel_id = f"release-{box_rid}"
    assert rel_id in story.state.subjects
    for _ in range(reduce.RELEASE_TRIES):
        story("deadline.fired", rel_id, deadline=story.state[rel_id].wait.deadline)
    assert "host.unreleased" in story.state.defects
    assert story.state["lane-ops"].run is not None
    assert dangling(story.state) == [] and stalled(story.state) == []


async def test_cursor_late_launch_release_never_conflates_harness_with_external_cloud(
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
    # Non-lane owner ("operator") falls back to MAIN without queuing a verification task or wake.
    story("lane.stopped", "lane-a", why="stop cloud", owner="operator")
    assert story.state["lane-a"].cleanup_owner == MAIN
    assert f"task-cleanup-lane-a.{MAIN}" not in story.state.subjects
    assert MAIN not in story.state.subjects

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
    assert story.state[MAIN].run is not None
    kc, sc, dc = await run.stop("10.0", Effect("run.stop", {"run": cur_rid}), story.state)
    assert cancelled == ["/v1/agents/bc-late/runs/cr-late/cancel"]
    ended_effs = story(kc, sc, **dc)
    assert Effect("host.release", {"release": f"release-{cur_rid}", "stream": str(cs)}) in ended_effs
    kr, sr, dr = await run.release(
        "10.1", Effect("host.release", {"release": f"release-{cur_rid}", "stream": str(cs)}), story.state
    )
    assert archived == ["/v1/agents/bc-late/archive"]
    story(kr, sr, **dr)
    assert story.state[cur_rid].released is True and f"release-{cur_rid}" not in story.state.subjects
    assert story.state["lane-a"].cleanup_owner == MAIN


@pytest.mark.parametrize("seed", range(40))
def test_property_lane_stopped_never_stalls_or_dangles(seed: int) -> None:
    rng, state = Random(seed), State()
    cfg = {"ceilings": CEILINGS, "meta": 0.15, "zone": "America/New_York"}
    state, _ = reduce.reduce(state, Event(1, 1.0, "budget.configured", BUDGET, cfg))
    for step in range(2, 65):
        pool = [*moves(state, rng, slack=False), *closed(state), *spending(state, rng)]
        stopped_ids = [ln.id for ln in state.of(Lane) if ln.stopped is not None]
        for ln in list(state.of(Lane)):
            if ln.id not in (MAIN, META):
                owner = rng.choice([None, "operator", META, MAIN, ln.id, "lane-missing", *stopped_ids])
                pool.append(("lane.stopped", ln.id, {"why": f"halt {step}", **({"owner": owner} if owner else {})}))
        kind, subject, data = rng.choice(pool)
        state, _ = reduce.reduce(state, Event(step, float(step), kind, subject, data))
        assert dangling(state) == [], (seed, step, kind, subject)
        assert stalled(state) == [], (seed, step, kind, subject)
        for ln in state.of(Lane):
            if ln.stopped is not None:
                assert ln.cleanup_owner and ln.cleanup_owner != ln.id
                assert not reduce.lane_stopped(state, ln.cleanup_owner), (seed, step, ln)
            if ln.wait and ln.wait.owner:
                assert any(d.lane == ln.id for d in state.live(Decision)), (seed, step, ln)
        assert not any(
            t.role == "parent" and any(reduce.lane_stopped(state, up) for up in t.wait.until) for t in state.live(Task)
        ), (seed, step)


async def test_child_parent_question_never_waits_on_stopped_parent_already_or_later(tmp_path: Path) -> None:
    # 1. Parent is LIVE with a stopping Run, open card (withdrawing Post), and queued Change -> stopped LATER.
    db = tmp_path / "parent_stop.db"
    d = Daemon(Log(db), _noop_executors(), now=lambda: 100.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-up", {"channel": "C1"})
        d.submit("lane.asked", "lane-up", {"text": "Root drive"})
        ask_up = next(a.id for a in d.state.live(Ask) if a.lane == "lane-up")
        run_up = d.state["lane-up"].run
        assert run_up is not None
        d.submit("run.started", run_up, {"host": "local", "stream": "/s/up.jsonl", "pid": 55})
        d.submit("decide", ask_up, {"doc": ASKED})
        dec_up = next(x.id for x in d.state.live(Decision) if x.lane == "lane-up")
        d.submit(
            "post.published",
            next(p.id for p in d.state.of(Post) if p.about == dec_up),
            {"ref": "https://acme.slack.com/archives/C1/p55"},
        )
        d.state = d.state.put(
            Change(
                id="o/r#55",
                wait=Wait(deadline=9999.0),
                repo="o/r",
                number=55,
                ask=ask_up,
                lane="lane-up",
                head="a" * 40,
                active=100.0,
                queued=True,
            )
        )
        d.submit("lane.asked", "lane-child", {"text": "Child lane", "parent": ask_up})
        ask_child = next(a.id for a in d.state.live(Ask) if a.lane == "lane-child")
        run_child = d.state["lane-child"].run
        assert run_child is not None
        d.submit("task", ask_child, {"run": run_child, "brief": "Can we drop legacy?", "role": "parent"})
        q_later = f"task-{d.state.seq}"
        assert d.state[q_later].open and d.state[q_later].wait == Wait(until=frozenset({"lane-up"}))
        d.submit("run.ended", run_child, {"outcome": "ok"})
        assert d.state["lane-child"].run is None and d.state[ask_child].wait == Wait(until=frozenset({q_later}))

        # Stop parent LATER while parent still has a stopping Run, withdrawing Post, and queued Change!
        d.submit("lane.stopped", "lane-up", {"why": "parent cancelled"})
        assert not d.state[q_later].open
        assert d.state[q_later].outcome == "stopped"
        assert d.state[q_later].why == "parent lane stopped: parent cancelled"
        assert d.state["lane-child"].run is not None
        assert d.state[ask_child].wait == Wait(until=frozenset({d.state["lane-child"].run}))
        assert dangling(d.state) == [] and stalled(d.state) == []

        # 2. Child asks ANOTHER role=parent question while parent is ALREADY stopped (and still has open subjects!).
        run_child2 = d.state["lane-child"].run
        assert run_child2 is not None
        d.submit("task", ask_child, {"run": run_child2, "brief": "Follow-up to stopped parent?", "role": "parent"})
        q_already = f"task-{d.state.seq}"
        assert not d.state[q_already].open
        assert d.state[q_already].outcome == "stopped"
        assert d.state[q_already].why == "parent lane stopped: parent cancelled"
        assert d.state.seq in d.state["lane-child"].pending
        assert dangling(d.state) == [] and stalled(d.state) == []

        # Ending child's current turn delivers the stopped-parent outcome via the queued wake.
        d.submit("run.ended", run_child2, {"outcome": "ok"})
        assert d.state["lane-child"].run is not None and d.state["lane-child"].run != run_child2
        run_child3 = d.state["lane-child"].run

        # 3. fyi=True (and done=True) to stopped parent still forwards cleanly without waiting or stalling.
        d.submit(
            "task",
            ask_child,
            {
                "run": run_child3,
                "brief": "Child done",
                "role": "parent",
                "needs": {"fyi": True, "done": True},
            },
        )
        q_fyi = f"task-{d.state.seq}"
        assert not d.state[q_fyi].open and d.state[q_fyi].outcome == "forwarded"
        assert not d.state[ask_child].open
        assert d.state.defects == {}
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)

    # Verify replay & rebuild on real SQLite Log match identically.
    rlog, rs = Log(tmp_path / "replay_parent.db"), State()
    try:
        for at, kind, sub, data in (
            (1.0, "budget.configured", BUDGET, DEFAULT),
            (2.0, "lane.configured", "lane-up", {"channel": "C1"}),
            (3.0, "lane.asked", "lane-up", {"text": "Root"}),
            (4.0, "lane.asked", "lane-child", {"text": "Child", "parent": "ask-3"}),
            (5.0, "run.started", "run-3", {"host": "local", "stream": "/s/up.jsonl", "pid": 77}),
            (6.0, "task", "ask-4", {"run": "run-4", "brief": "Need decision", "role": "parent"}),
            (7.0, "run.ended", "run-4", {"outcome": "ok"}),
            (8.0, "lane.stopped", "lane-up", {"why": "halt"}),
            (9.0, "task", "ask-4", {"brief": "Second question to stopped parent", "role": "parent"}),
        ):
            rs, _ = rlog.append(rs, at, kind, sub, data)
        assert not rs["task-6"].open and rs["task-6"].why == "parent lane stopped: halt"
        assert not rs["task-9"].open and rs["task-9"].why == "parent lane stopped: halt"
        assert dangling(rs) == [] and stalled(rs) == [] and rs.defects == {}
        assert Log(tmp_path / "replay_parent.db").replay() == rs
        assert Log(tmp_path / "replay_parent.db").replay(rebuild=True) == rs
    finally:
        rlog.db.close()


@pytest.mark.parametrize(
    ("item", "launch_at", "claim_at", "setup_at"),
    [
        pytest.param("fix-note.review", -174.0, -1.8, 5.4, id="fix-note.review"),
        pytest.param("index.review", -0.23, 11.3, 18.5, id="index.review"),
    ],
)
async def test_drive_proof_4_review_launch_guard_on_lane_stop(
    item: str,
    launch_at: float,
    claim_at: float,
    setup_at: float,
    fakes: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(PROFILES["role"], "review", {**PROFILES["role"]["review"], "host": "remote"})
    t0 = 1000.0
    clock = [t0 + launch_at]
    claim_entered, release_claim = asyncio.Event(), asyncio.Event()
    setup_entered, release_setup = asyncio.Event(), asyncio.Event()
    real_claim, real_output, real_detach = run.claim_box, run.output, run.detach
    detached: list[list[str]] = []

    async def gated_claim(step: str, **extra: Any) -> dict[str, Any]:
        claim_entered.set()
        await release_claim.wait()
        return await real_claim(step, **extra)

    async def gated_output(*argv: str) -> bytes:
        if "sh" in argv and "-c" in argv:
            setup_entered.set()
            await release_setup.wait()
        return await real_output(*argv)

    def spy_detach(*args: Any, **kwargs: Any) -> int:
        detached.append(list(args[0]))
        return real_detach(*args, **kwargs)

    async def start_only_review(id: str, effect: Effect, state: State) -> Outcome | None:
        return await run.start(id, effect, state) if effect.data["role"] == "review" else None

    monkeypatch.setattr(run, "claim_box", gated_claim)
    monkeypatch.setattr(run, "output", gated_output)
    monkeypatch.setattr(run, "detach", spy_detach)

    executors = _noop_executors(**{"run.start": start_only_review, "run.stop": run.stop, "host.release": run.release})
    d = Daemon(Log(run.HOME / "log.db"), executors, now=lambda: clock[0])

    def advance(dt: float) -> None:
        clock[0] = t0 + dt
        d.drift = clock[0] - time.monotonic()

    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10})
        d.submit("lane.configured", "lane-proof", {"channel": "C1"})
        d.submit("lane.asked", "lane-proof", {"text": "drive-proof-4"})
        ask_id = next(a.id for a in d.state.live(Ask) if a.lane == "lane-proof")
        d.submit("run.ended", d.state["lane-proof"].run, {"outcome": "ok"})
        d.submit(
            "task",
            ask_id,
            {"brief": f"review {item}", "role": "review", "needs": {"node": "review", "item": item}},
        )
        rid = next(r.id for r in d.state.live(Run) if r.role == "review")
        start_id = next(i for i, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == rid)

        await claim_entered.wait()
        if claim_at < 0:
            advance(claim_at)
            release_claim.set()
            await setup_entered.wait()
            advance(0.0)
            d.submit("lane.stopped", "lane-proof", {"why": "operator halted drive-proof-4"})
        else:
            advance(0.0)
            d.submit("lane.stopped", "lane-proof", {"why": "operator halted drive-proof-4"})
            advance(claim_at)
            release_claim.set()

        advance(setup_at)
        release_setup.set()
        while active := [t for t in d.running if not t.done()]:
            await asyncio.gather(*active)

        calls = (fakes / "cc-remote").read_text().splitlines()
        assert any(c.startswith("pool claim ") for c in calls)
        assert any("uv tool install" in c for c in calls) == (claim_at < 0)
        assert detached == [], f"{item} started actual process after lane Stop: {detached}"
        assert not (fakes / "claude").exists()
        assert not any(c.startswith("step --id ") for c in calls)
        assert not (run.HOME / "runs" / f"{start_id}.pid").exists()
        assert not any(e.kind == "run.started" and e.subject == rid for e in d.log.events())
        [ended] = [e for e in d.log.events() if e.kind == "run.ended" and e.subject == rid]
        assert ended.data["outcome"] == "unstarted" and d.state[rid].outcome == "unstarted"
        assert "lane-proof is stopped" in (ended.data.get("result") or "")
        assert calls.count("destroy w-1 --config c.yaml") == 1
        assert f"release-{rid}" not in d.state.subjects
        assert not any(e.kind == "host.release" for _, e in d.log.pending())
    finally:
        await _close(d)


async def test_drive_stop_reply_reports_unfinished_teardown_item_ids_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    d = Daemon(Log(tmp_path / "td.db"), _noop_executors(), now=lambda: 600.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10, "job_caps": 10})
        for lid, ch in (("lane-drive", "C1"), ("lane-ops", "C2"), ("lane-empty", "C3")):
            d.submit("lane.configured", lid, {"channel": ch})
        defn = {
            "deliverable": "Teardown reply regression",
            "items": [
                {"id": "exp_done", "worker": "builder", "brief": "Done", "teardown": "td_done"},
                {"id": "td_done", "worker": "builder", "brief": "Done td"},
                {"id": "exp_check", "worker": "builder", "brief": "Checked", "teardown": "td_check"},
                {
                    "id": "td_check",
                    "worker": "builder",
                    "brief": "Checked td",
                    "checks": [{"id": "gone", "command": "true"}],
                },
                {"id": "exp_open", "worker": "builder", "brief": "Open", "teardown": "td_open"},
                {"id": "td_open", "worker": "builder", "brief": "Open td"},
            ],
        }
        st = d.answer({"kind": "drive.started", "subject": "lane-drive", "data": {"drive": defn}})
        for item in ("exp_done", "td_done", "exp_check", "td_check"):
            rid = next(r.id for r in d.state.live(Run) if r.about == st["tasks"][item])
            d.submit("run.ended", rid, {"outcome": "ok", "result": "ok"})
        assert d.state[f"{st['tasks']['td_check']}.check.gone"].open

        async with await d.listen(tmp_path / "ccu.sock"):
            runner = CliRunner()
            d.log.db.execute("delete from outbox")
            res = await asyncio.to_thread(
                runner.invoke, cli.main, ["drive", "stop", "lane-drive", "halt drive", "--owner", "lane-ops"], env={}
            )
            assert res.exit_code == 0, res.output
            assert json.loads(res.output) == {
                "seq": d.state.seq,
                "unfinished_teardown": ["td_check", "td_open"],
                "launches": [],
            }
            assert d.state["lane-ops"].run is None
            assert not any(t.lane == "lane-ops" for t in d.state.of(Task))
            assert d.state[st["tasks"]["td_open"]].open and d.state[f"{st['tasks']['td_check']}.check.gone"].open
            assert any(r.about == st["tasks"]["td_open"] for r in d.state.live(Run))
            assert not any(e.kind in ("publish", "operator.tell") for _, e in d.log.pending())

            empty = await asyncio.to_thread(runner.invoke, cli.main, ["drive", "stop", "lane-empty", "done"], env={})
            assert empty.exit_code == 0, empty.output
            assert json.loads(empty.output) == {"seq": d.state.seq, "unfinished_teardown": [], "launches": []}
    finally:
        await _close(d)


async def test_stop_lane_runs_only_started_owner_teardown_and_closes_unstarted_owner_teardown(
    tmp_path: Path,
) -> None:
    started: list[str] = []

    async def spy_start(id: str, effect: Effect, state: State) -> Outcome | None:
        run.guard_stopped(state, state[effect.data["run"]])
        started.append(effect.data["about"])
        return None

    db = tmp_path / "td_stop.db"
    d = Daemon(Log(db), _noop_executors(**{"run.start": spy_start}), now=lambda: 700.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10, "job_caps": 10})
        d.submit("lane.configured", "lane-drive", {"channel": "C1"})
        defn = {
            "deliverable": "Drive-proof-10 teardown on stop",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Launch box", "teardown": "exp-teardown"},
                {"id": "exp-teardown", "worker": "builder", "brief": "Delete exp box"},
                {
                    "id": "exp-late",
                    "worker": "builder",
                    "brief": "Later launch",
                    "after": ["exp"],
                    "teardown": "exp-late-teardown",
                },
                {"id": "exp-late-teardown", "worker": "builder", "brief": "Delete late box"},
            ],
        }
        st = d.answer({"kind": "drive.started", "subject": "lane-drive", "data": {"drive": defn}})
        while active := [t for t in d.running if not t.done()]:
            await asyncio.gather(*active)
        exp_id, td_id = st["tasks"]["exp"], st["tasks"]["exp-teardown"]
        late_id, late_td_id = st["tasks"]["exp-late"], st["tasks"]["exp-late-teardown"]
        exp_run = next(r.id for r in d.state.live(Run) if r.about == exp_id)
        d.submit(
            "run.started",
            exp_run,
            {"host": "bx_exp", "workspace": "w-exp", "stream": "/s/exp.jsonl", "pid": 1},
        )
        started.clear()

        reply = d.answer({"kind": "lane.stopped", "subject": "lane-drive", "data": {"why": "operator halted drive"}})
        while active := [t for t in d.running if not t.done()]:
            await asyncio.gather(*active)

        assert reply == {"seq": d.state.seq, "unfinished_teardown": ["exp-teardown"], "launches": []}
        assert started == [td_id]
        assert not d.state[exp_id].open and d.state[exp_id].outcome == "stopped"
        assert not d.state[late_id].open and d.state[late_id].outcome == "stopped"
        assert not d.state[late_td_id].open and d.state[late_td_id].outcome == "stopped"
        assert d.state[td_id].open
        td_run = next(r.id for r in d.state.live(Run) if r.about == td_id)
        assert reduce.stopped_outcome(d.state, d.state[td_run]) == {}

        d.submit("run.started", td_run, {"host": "bx_td", "workspace": "w-td", "stream": "/s/td.jsonl", "pid": 2})
        assert d.state[td_run].open and d.state[td_run].lapses == 0 and d.live_run(td_run)
        assert any(e.kind == "run.follow" and e.data["run"] == td_run for _, e in d.log.pending())
        assert not any(e.kind == "run.stop" and e.data["run"] == td_run for _, e in d.log.pending())
        assert MAIN not in d.state.subjects
        d.submit("run.ended", td_run, {"outcome": "ok", "result": "cleaned up"})
        assert not d.state[td_id].open and d.state[td_id].outcome == "ok"
        assert d.state[td_run].outcome == "ok" and d.state.defects == {}
        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(db).replay(rebuild=True) == d.state
    finally:
        await _close(d)


async def test_launch_record_outlives_task_lane_and_restart_until_proof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    clock, db = [1000.0], tmp_path / "launch.db"
    d = Daemon(Log(db), _noop_executors(), now=lambda: clock[0])

    def ask(kind: str, subject: str, **data: Any) -> dict[str, Any]:
        return d.answer({"kind": kind, "subject": subject, "data": data})

    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10})
        d.submit("lane.configured", "lane-work", {"channel": "C1"})
        d.submit("lane.configured", "lane-owner", {"channel": "C2"})
        d.submit("lane.asked", "lane-work", {"text": "run cloud experiment"})
        ask_id = next(a.id for a in d.state.live(Ask) if a.lane == "lane-work")
        d.submit("run.ended", d.state["lane-work"].run, {"outcome": "ok"})
        d.submit("task", ask_id, {"brief": "launch instance", "role": "builder"})
        work_task = next(t.id for t in d.state.live(Task) if t.lane == "lane-work")

        assert "refused" in ask("launch", "launch-t1", lane="lane-work")
        assert "refused" in ask("launch", "t1", lane="lane-work", owner="alice")
        async with await d.listen(tmp_path / "ccu.sock"):
            res = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["launch", "launch-t1", json.dumps({"lane": "lane-work", "owner": "alice"})],
                env={},
            )
            assert res.exit_code == 0, res.output
        assert "refused" not in ask("launch", "launch-t1", spec={"instance": "i-1"}, retained=["vol-1"])

        ask("task.stopped", work_task, why="stop worker")
        assert d.state["launch-t1"].open and not d.state[work_task].open
        stop_rep = ask("lane.stopped", "lane-work", why="halt work", owner="lane-owner")
        assert stop_rep["launches"] == ["launch-t1"] and d.state["launch-t1"].open
        assert d.state["lane-owner"].run is None
        clock[0] += 3601.0
        d.drain()
        assert d.state["lane-owner"].run is not None

        assert MAIN not in d.state.subjects
        ask("lane.stopped", "lane-owner", why="retire owner")
        assert MAIN not in d.state.subjects
        clock[0] += 3601.0
        d.drain()
        assert MAIN in d.state.subjects and d.state[MAIN].run is not None

        await _close(d)
        d = Daemon(Log(db), _noop_executors(), now=lambda: clock[0])
        assert isinstance(d.state["launch-t1"], Launch)
        assert d.state["launch-t1"].retained == ("vol-1",) and d.state["launch-t1"].spec == {"instance": "i-1"}
        assert dangling(d.state) == [] and stalled(d.state) == []

        assert "refused" in ask("launch", "launch-t1", lane="lane-work")
        assert "still holds vol-1" in ask("launch", "launch-t1", proof="i-1 terminated")["refused"]
        assert "refused" not in ask("launch", "launch-t1", lane=MAIN, owner="storage")
        assert d.state["launch-t1"].lane == MAIN and d.state["launch-t1"].owner == "storage"
        assert "refused" not in ask("launch", "launch-t1", retained=[], proof="i-1 terminated; vol-1 deleted")
        assert not d.state["launch-t1"].open and "refused" in ask("launch", "launch-t1", retained=["x"])
        assert dangling(d.state) == [] and stalled(d.state) == []
        assert Log(db).replay(rebuild=True) == d.state
    finally:
        await _close(d)
