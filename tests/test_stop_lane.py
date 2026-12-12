from __future__ import annotations

import asyncio
import json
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

        # Open card, answered card (with open Undo!), ruling, context record, non-queued PR, AND already-queued PR!
        d.submit("decide", "ask-2", {"doc": ASKED})
        open_dec = next(x.id for x in d.state.live(Decision) if x.lane == "lane-a")
        open_post = next(p.id for p in d.state.of(Post) if p.about == open_dec)
        d.submit("post.published", open_post, {"ref": "https://acme.slack.com/archives/C1/p20"})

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
        assert "refused" not in reply
        assert queued_task in reply["cancelled"]["tasks"]
        assert checkback_task in reply["cancelled"]["checkbacks"]
        assert "ask-2" in reply["cancelled"]["asks"]
        assert reply["cancelled"]["curations"] == ["curate-lane-a"]
        assert set(reply["stopping_runs"]) == {owner_run, research_run, builder_run}
        assert set(reply["withdrawn_cards"]) == {open_dec, "o/r#1@abc1234"}
        assert reply["reconciling_changes"] == ["o/r#2"]

        # Answered decision, rulings, and records preserved; open Undo closed & undo refused (no reopened cards!).
        assert not d.state[open_dec].open and d.state[open_dec].closed == "lane stopped: operator halted drive"
        assert d.state[answered_dec].answer == "Merge" and d.state[answered_dec].closed is None
        assert not d.state[f"undo-{answered_dec}"].open
        d.submit("decision.undone", answered_dec, {})
        assert not d.state[answered_dec].open and d.state[answered_dec].answer == "Merge"
        assert d.state[ruling_id].words == "Never drop cleanup ownership" and d.state["proj/RL001"] == rec

        # Already-queued merge reconciles and records actual outcome without opening cards or waking stopped lane!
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

        # Delivery complete is NEVER claimed; external AWS stays unknown; harness != external teardown!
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
        assert reply["confirmed_absence"]["external_cloud_resources"] is False
        assert reply["unknown_coverage"]["external_cloud_launches"] == "unknown"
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

        # Permanent disablement of controlling lanes MAIN and META is REFUSED!
        assert (
            "controlling lane" in d.answer({"kind": "lane.stopped", "subject": MAIN, "data": {"why": "no"}})["refused"]
        )
        assert (
            "controlling lane" in d.answer({"kind": "lane.stopped", "subject": META, "data": {"why": "no"}})["refused"]
        )

        # Stop lane-drive, then owner replies in lane-drive's thread -> NEVER silently lost; routes to surviving MAIN!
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


async def test_durable_ordinary_cleanup_task_alerted_and_reassigned_when_owner_stops(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "clean.db"), _noop_executors(), now=lambda: 2000.0)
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

        # Stop lane-a naming surviving lane-ops -> ONE durable ordinary cleanup Task in lane-ops!
        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}})
        ctask_id = rep["cleanup"]["task"]
        assert ctask_id == "task-cleanup-lane-a.lane-ops"
        assert d.state[ctask_id].open and d.state[ctask_id].lane == "lane-ops" and d.state[ctask_id].role == "operator"
        assert d.state[ctask_id].needs["cleanup_for"] == "lane-a"
        assert d.state[ctask_id].needs["external_cloud"] == "unknown"
        assert rep["confirmed_absence"]["external_cloud_resources"] is False

        # Idempotent re-stop does NOT duplicate cleanup tasks.
        rep_again = d.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "lane-ops"}}
        )
        assert rep_again["cleanup"]["task"] == ctask_id
        assert len([t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1

        # If surviving owner lane-ops ITSELF stops with replacement --owner lane-ops2: alerted AND reassigned!
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops", "owner": "lane-ops2"}})
        assert not d.state[ctask_id].open
        assert d.state["lane-a"].cleanup_owner == "lane-ops2"
        new_ctask = "task-cleanup-lane-a.lane-ops2"
        assert d.state[new_ctask].open and d.state[new_ctask].lane == "lane-ops2"
        assert any(
            e.kind == "operator.tell" and "lane-a" in e.data["text"] and "lane-ops2" in e.data["text"]
            for _, e in d.log.pending()
        )

        # If lane-ops2 stops WITHOUT replacement owner -> alerted & cleared for reassignment!
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-ops2", "data": {"why": "retire ops2"}})
        assert d.state["lane-a"].cleanup_owner is None
        assert any(
            e.kind == "operator.tell" and "lane-a" in e.data["text"] and "reassignment" in e.data["text"]
            for _, e in d.log.pending()
        )
        assert dangling(d.state) == [] and stalled(d.state) == []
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

        # Stop lane-a via ccu drive stop CLI with --owner lane-meta; let CHECK_LEASE expire BEFORE run.started!
        async with await d1.listen(tmp_path / "ccu.sock"):
            res = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "stop", "lane-a", "halt research", "--owner", META], env={}
            )
            assert res.exit_code == 0, res.output
            assert json.loads(res.output) == {"seq": d1.state.seq, "cleanup": f"task-cleanup-lane-a.{META}"}
        assert d1.state["lane-a"].stopped == "halt research" and d1.state["lane-a"].cleanup_owner == META
        deadline = d1.state[rid].wait.deadline
        d1.submit("deadline.fired", rid, {"deadline": deadline})
        assert not d1.state[rid].open and d1.state[rid].outcome == "stopped"
        assert not any(k.startswith("host.lost") for k in d1.state.defects)

        # In-flight launch arrives late after CHECK_LEASE -> reopens for stop & preserves ownership across restart!
        stream = tmp_path / "late.jsonl"
        stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        d1.submit("run.started", rid, {"host": "local", "stream": str(stream), "pid": 99999})
        assert d1.state[rid].open and d1.state[rid].stream == str(stream)
        d1.log.db.execute("delete from outbox")
    finally:
        await _close(d1)

    # Restart daemon -> still knows lane-a is stopped & re-emits run.stop (NEVER run.check/run.follow)!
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
    story("lane.stopped", "lane-a", why="stop cloud", owner="operator")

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
    info = reduce.lane_resources(story.state, "lane-a")
    assert info["confirmed_absence"]["harness_resources_released"] is True
    assert info["confirmed_absence"]["external_cloud_resources"] is False
    assert info["unknown_coverage"]["external_cloud_launches"] == "unknown"


@pytest.mark.parametrize("seed", range(40))
def test_property_lane_stopped_never_stalls_or_dangles(seed: int) -> None:
    rng, state = Random(seed), State()
    cfg = {"ceilings": CEILINGS, "meta": 0.15, "zone": "America/New_York"}
    state, _ = reduce.reduce(state, Event(1, 1.0, "budget.configured", BUDGET, cfg))
    for step in range(2, 65):
        pool = [*moves(state, rng, slack=False), *closed(state), *spending(state, rng)]
        for ln in list(state.of(Lane)):
            if ln.id not in (MAIN, META):
                owner = rng.choice([None, "operator", META])
                pool.append(("lane.stopped", ln.id, {"why": f"halt {step}", **({"owner": owner} if owner else {})}))
        kind, subject, data = rng.choice(pool)
        state, _ = reduce.reduce(state, Event(step, float(step), kind, subject, data))
        assert dangling(state) == [], (seed, step, kind, subject)
        assert stalled(state) == [], (seed, step, kind, subject)
        for ln in state.of(Lane):
            if ln.wait and ln.wait.owner:
                assert any(d.lane == ln.id for d in state.live(Decision)), (seed, step, ln)


async def test_stop_report_large_history_scoping_and_bounded_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = Daemon(Log(tmp_path / "large.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        for lid, ch in (("lane-a", "C1"), ("lane-b", "C2"), ("lane-other", "C3"), ("lane-ops", "C4")):
            d.submit("lane.configured", lid, {"channel": ch})
        bulk = 34_000
        d.log.db.execute(
            "insert into events values(null,?,?,?,?)",
            (900.0, "host.released", "release-run-10", json.dumps({"host": "bx_a", "workspace": "w-a"})),
        )
        d.log.db.execute(
            "insert into events values(null,?,?,?,?)",
            (
                950.0,
                "host.released",
                f"release-run-b-{bulk - 1}",
                json.dumps({"host": "bx_b", "workspace": f"w-b-{bulk - 1}"}),
            ),
        )
        extra_runs = [
            Run(
                id="run-10",
                wait=None,
                role="builder",
                about="task-10",
                lane="lane-a",
                host="bx_a",
                workspace="w-a",
                outcome="ok",
            ),
            Run(
                id="run-11",
                wait=None,
                role="judge",
                about="ask-11",
                lane="lane-a",
                host="bx_j",
                workspace="w-j",
                outcome="ok",
            ),
            *(
                Run(
                    id=f"run-o-{i}",
                    wait=None,
                    role="builder",
                    about=f"task-o-{i}",
                    lane="lane-other",
                    host="bx_o",
                    workspace=f"w-o-{i}",
                    outcome="ok",
                )
                for i in range(bulk)
            ),
            *(
                Run(
                    id=f"run-b-{i}",
                    wait=None,
                    role="builder",
                    about=f"task-b-{i}",
                    lane="lane-b",
                    host="bx_b",
                    workspace=f"w-b-{i}",
                    outcome="ok",
                )
                for i in range(bulk)
            ),
        ]
        d.state = d.state.put(*extra_runs)

        seen: list[list[str]] = []
        orig_last_at = d.log.last_at

        def spy_last_at(kind: str, subjects: Any) -> dict[str, float]:
            seen.append(list(subjects))
            return orig_last_at(kind, subjects)

        monkeypatch.setattr(d.log, "last_at", spy_last_at)

        rep_a = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "stop a", "owner": "lane-ops"}})
        assert "refused" not in rep_a and "retained" not in rep_a
        assert seen == [["release-run-10"]]
        by_id_a = {row["id"]: row for row in rep_a["resources"]}
        assert by_id_a["w-a"]["recorded_state"] == "released_recorded"
        assert by_id_a["w-a"]["verified_absent"] is True

        rep_b = d.answer(
            {"kind": "lane.stopped", "subject": "lane-b", "data": {"why": "stop huge", "owner": "lane-ops"}}
        )
        assert "refused" not in rep_b and len(seen[-1]) == bulk
        by_id_b = {row["id"]: row for row in rep_b["resources"]}
        assert by_id_b[f"w-b-{bulk - 1}"]["recorded_state"] == "released_recorded"
        assert by_id_b[f"w-b-{bulk - 1}"]["verified_absent"] is True
        assert by_id_b["w-b-0"]["recorded_state"] == "released_unconfirmed"
    finally:
        await _close(d)


async def test_local_uncertain_stop_restores_pid_and_cleanup_owner_prompt_and_cli_minimal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)

    d = Daemon(Log(tmp_path / "log.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        for lid, ch in (("lane-a", "C1"), ("lane-ops", "C2"), ("lane-c", "C3")):
            d.submit("lane.configured", lid, {"channel": ch})
        d.submit("lane.asked", "lane-a", {"text": "local work"})
        ask_a = next(a.id for a in d.state.live(Ask) if a.lane == "lane-a")
        owner_run = d.state["lane-a"].run
        assert owner_run is not None
        d.submit("run.started", owner_run, {"host": "local", "stream": "/s/owner.jsonl", "pid": 4101})
        d.submit("task", ask_a, {"brief": "local research", "role": "research"})
        res_run = next(r.id for r in d.state.live(Run) if r.role == "research")
        d.submit("run.started", res_run, {"host": "local", "stream": "/s/res.jsonl", "pid": 4102})

        async with await d.listen(tmp_path / "ccu.sock"):
            sp = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop-lane", "lane-a", "halt local", "--owner", "lane-ops"]
            )
            assert sp.exit_code == 0, sp.output
            assert json.loads(sp.output) == {"seq": d.state.seq, "cleanup": "task-cleanup-lane-a.lane-ops"}

        info = reduce.lane_resources(d.state, "lane-a")
        assert "retained" not in info
        by_id = {row["id"]: row for row in info["resources"]}
        assert by_id[owner_run]["pid"] == 4101 and by_id[owner_run]["recorded_state"] == "stopping"
        assert by_id[res_run]["pid"] == 4102 and by_id[res_run]["recorded_state"] == "stopping"

        ctask_run = next(r.id for r in d.state.live(Run) if r.about == "task-cleanup-lane-a.lane-ops")
        c_prompt = json.loads(
            run.prompt(
                d.state, {"run": ctask_run, "role": "operator", "about": "task-cleanup-lane-a.lane-ops", "events": []}
            )
        )
        c_by_id = {row["id"]: row for row in c_prompt["projection"]["stop_lane"]["resources"]}
        assert c_by_id[owner_run]["pid"] == 4101 and c_by_id[res_run]["pid"] == 4102

        # Finish lane-ops initial owner run, then exhaust CHECK_LEASE on local task run -> uncertain stop.
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        d.log.db.execute("delete from outbox")
        while d.state[res_run].open:
            d.submit("deadline.fired", res_run, {"deadline": d.state[res_run].wait.deadline})
        assert d.state[res_run].outcome == "lost" and "stop did not finish" in (d.state[res_run].result or "")

        info_after = reduce.lane_resources(d.state, "lane-a")
        assert "retained" not in info_after
        by_id_after = {row["id"]: row for row in info_after["resources"]}
        assert by_id_after[res_run]["pid"] == 4102
        assert by_id_after[res_run]["recorded_state"] == "stop_unconfirmed"
        assert res_run in info_after["unresolved"]

        wake = next(e for _, e in d.log.pending() if e.kind == "run.start" and e.data["about"] == "lane-ops")
        for resumed in (False, True):
            prompted = json.loads(run.prompt(d.state, wake.data, resumed=resumed))
            ev = next(e for e in prompted["events"] if e["subject"] == res_run)
            assert (ev["lane"], ev["run"], ev["pid"], ev["outcome"]) == ("lane-a", res_run, 4102, "lost")
            assert "stop did not finish" in ev["result"]
            p_res = {row["id"]: row for row in ev["stop_lane"]["resources"]}
            assert p_res[res_run]["pid"] == 4102 and p_res[res_run]["recorded_state"] == "stop_unconfirmed"
            assert res_run in ev["stop_lane"]["unresolved"]

        # Exhaust CHECK_LEASE on stopped lane-a's local owner run -> cleanup owner lane-ops is also woken with pid.
        d.submit("run.ended", d.state["lane-ops"].run, {"outcome": "ok"})
        d.log.db.execute("delete from outbox")
        while d.state[owner_run].open:
            d.submit("deadline.fired", owner_run, {"deadline": d.state[owner_run].wait.deadline})
        wake2 = next(e for _, e in d.log.pending() if e.kind == "run.start" and e.data["about"] == "lane-ops")
        prompted2 = json.loads(run.prompt(d.state, wake2.data, resumed=False))
        ev2 = next(e for e in prompted2["events"] if e["subject"] == owner_run)
        assert (ev2["lane"], ev2["run"], ev2["pid"], ev2["outcome"]) == ("lane-a", owner_run, 4101, "lost")
        assert "stop did not finish" in ev2["result"]
        assert {row["id"]: row for row in ev2["stop_lane"]["resources"]}[owner_run]["pid"] == 4101

        # Non-lane operator cleanup owner gets operator.tell carrying pid on owner-run uncertain stop.
        d.submit("lane.asked", "lane-c", {"text": "operator owned"})
        c_owner = d.state["lane-c"].run
        assert c_owner is not None
        d.submit("run.started", c_owner, {"host": "local", "stream": "/s/c-owner.jsonl", "pid": 4201})
        d.answer({"kind": "lane.stopped", "subject": "lane-c", "data": {"why": "halt c", "owner": "operator"}})
        d.log.db.execute("delete from outbox")
        while d.state[c_owner].open:
            d.submit("deadline.fired", c_owner, {"deadline": d.state[c_owner].wait.deadline})
        assert any(
            e.kind == "operator.tell" and "pid=4201" in e.data["text"] and c_owner in e.data["text"]
            for _, e in d.log.pending()
        )

        assert Log(tmp_path / "log.db").replay(rebuild=True) == d.state
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)
