from __future__ import annotations

import asyncio
import json
import os
import subprocess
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
    Release,
    Ruling,
    Run,
    State,
    Task,
    Wait,
)
from cc_unichat.reduce import RELEASE_TRIES
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_cursor import configure
from tests.test_reduce import ASKED, Story
from tests.test_run import fakes, until_true
from tests.walk import CEILINGS, closed, moves, spending

pytestmark = pytest.mark.anyio
_ = fakes


def _noop_executors(**overrides: Any) -> dict[str, Any]:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    return {
        "react": noop,
        "judge": noop,
        "publish": noop,
        "title": noop,
        "rewrite": noop,
        "status": noop,
        "run.start": noop,
        "run.follow": noop,
        "run.stop": noop,
        "run.check": noop,
        "host.release": noop,
        "operator.tell": noop,
        "change.read": noop,
        "change.grade": noop,
        "enqueue": noop,
        "withdraw": noop,
        **overrides,
    }


async def _close(d: Daemon) -> None:
    if d.timer:
        d.timer.cancel()
    for t in list(d.running):
        t.cancel()
    if d.running:
        await asyncio.gather(*list(d.running), return_exceptions=True)
    d.log.db.close()


async def test_stop_lane_cancels_work_withdraws_cards_preserves_rulings_and_never_claims_delivery_complete(
    tmp_path: Path,
) -> None:
    d = Daemon(Log(tmp_path / "log.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        d.submit("owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "run drive", "channel": "C1"})
        d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
        owner_run = d.state["lane-a"].run
        assert owner_run is not None
        d.submit("run.started", owner_run, {"host": "local", "stream": "/s/owner.jsonl", "pid": 101})

        # Active local research run + active remote builder run + queued builder task + checkback task
        d.submit("task", "ask-2", {"brief": "research aws usage", "role": "research"})
        research_run = next(r.id for r in d.state.live(Run) if r.role == "research")
        d.submit("run.started", research_run, {"host": "local", "stream": "/s/res.jsonl", "pid": 102})

        d.submit("task", "ask-2", {"brief": "remote build", "role": "builder"})
        builder_run = next(r.id for r in d.state.live(Run) if r.role == "builder")
        d.submit("run.started", builder_run, {"host": "bx_1", "workspace": "w-1", "stream": "/s/bld.jsonl", "pid": 103})

        d.submit("task", "ask-2", {"brief": "queued remote build", "role": "builder"})
        queued_task = next(t.id for t in d.state.live(Task) if t.brief == "queued remote build")
        assert not any(r.about == queued_task for r in d.state.of(Run))

        d.submit("task", "ask-2", {"brief": "check back later", "at": 5000.0})
        checkback_task = next(t.id for t in d.state.live(Task) if t.brief == "check back later")

        # Held run (e.g. held by spend/slot) + open Curation
        held_task = Task(id="task-999", wait=OWNER, ask="ask-2", lane="lane-a", brief="held", role="builder")
        held_run = Run(
            id="run-999",
            wait=Wait(until=frozenset({BUDGET})),
            role="builder",
            about="task-999",
            lane="lane-a",
            held={"run": "run-999", "role": "builder", "about": "task-999", "lane": "lane-a"},
        )
        cur = Curation(id="curate-lane-a", wait=Wait(deadline=2500.0), lane="lane-a")
        d.state = d.state.put(held_task, held_run, cur)

        # Open decision card, already-answered decision, owner ruling, ruling context record, open Change + Approval
        d.submit("decide", "ask-2", {"doc": ASKED})
        open_dec = next(x.id for x in d.state.live(Decision) if x.lane == "lane-a")
        open_post = next(p.id for p in d.state.of(Post) if p.about == open_dec)
        d.submit("post.published", open_post, {"ref": "https://acme.slack.com/archives/C1/p20"})

        d.submit("decide", "ask-2", {"doc": ASKED})
        answered_dec = next(x.id for x in d.state.live(Decision) if x.lane == "lane-a" and x.id != open_dec)
        d.submit("decision.answered", answered_dec, {"answer": "Merge"})

        d.submit("ruling", "lane-a", {"words": "Never drop cleanup ownership", "source": "ask-2"})
        ruling_id = next(r.id for r in d.state.of(Ruling))
        rec = Record(
            id="proj/RL001",
            wait=None,
            kind="ruling",
            path="p/RL001.md",
            title="Keep rule",
            status="open",
            lane="lane-a",
        )
        chg = Change(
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
        app = Approval(id="o/r#1@abc1234", wait=OWNER, ask="ask-2", lane="lane-a", doc=ASKED, change="o/r#1")
        d.state = d.state.put(rec, chg, app)

        # Stop the lane as local operator
        d.log.db.execute("delete from outbox")
        reply = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "operator halted drive"}})

        assert "refused" not in reply
        assert reply["lane"] == "lane-a"
        assert reply["stopped"] == "operator halted drive"
        assert queued_task in reply["cancelled"]["tasks"]
        assert checkback_task in reply["cancelled"]["checkbacks"]
        assert "ask-2" in reply["cancelled"]["asks"]
        assert reply["cancelled"]["curations"] == ["curate-lane-a"]
        assert "run-999" in reply["cancelled"]["held_runs"]
        assert set(reply["stopping_runs"]) == {owner_run, research_run, builder_run}
        assert set(reply["withdrawn_cards"]) == {open_dec, "o/r#1@abc1234"}

        # Guarded run.stop emitted for every active run with stream
        stop_effects = {e.data["run"] for _, e in d.log.pending() if e.kind == "run.stop"}
        assert stop_effects == {owner_run, research_run, builder_run}

        # Open cards withdrawn; answered decision & rulings untouched
        assert not d.state[open_dec].open and d.state[open_dec].closed == "lane stopped: operator halted drive"
        assert not d.state["o/r#1@abc1234"].open
        assert d.state["o/r#1@abc1234"].closed == "lane stopped: operator halted drive"
        assert d.state[answered_dec].answer == "Merge" and d.state[answered_dec].closed is None
        assert d.state[ruling_id].words == "Never drop cleanup ownership"
        assert d.state["proj/RL001"] == rec

        # Delivery complete is NEVER claimed
        ask = d.state["ask-2"]
        assert not ask.open and ask.stopped == "operator halted drive"
        assert not any(p.about == "ask-2" and p.done for p in d.state.of(Post))
        assert marks.mark(d.state, ask) is None
        assert pages.ask_status(ask, {}) == ("stopped", "operator halted drive")
        assert web.item_row(d.state, "ask-2", 1000.0)["status"] == "stopped"
        done_refused = d.answer(
            {
                "kind": "say",
                "subject": "ask-2",
                "data": {"doc": {"blocks": [{"kind": "text", "text": "done"}]}, "done": True},
            }
        )
        assert "refused" in done_refused and "stopped" in done_refused["refused"]

        # Known resources, recorded states, confirmed absence, and unknown coverage are distinguished
        by_id = {r["id"]: r for r in reply["resources"]}
        assert by_id["w-1"]["kind"] == "workspace"
        assert by_id["w-1"]["recorded_state"] == "stopping"
        assert by_id["w-1"]["verified_absent"] is False
        assert by_id["w-1"]["ownership"]["cleanup_owner"] == "daemon"
        assert by_id[research_run]["kind"] == "local" and by_id[research_run]["recorded_state"] == "stopping"
        assert reply["confirmed_absence"] == {
            "queued_work": True,
            "checkbacks": True,
            "open_cards": True,
            "active_lane_runs": False,
            "harness_resources_released": False,
            "external_cloud_resources": False,
        }
        assert reply["unknown_coverage"]["external_cloud_launches"] == "unknown"
        assert set(reply["unknown_coverage"]["untracked_execution_runs"]) == {research_run, builder_run}
        assert reply["cleanup"]["supervised"] is True
        assert d.state["cleanup-lane-a"].open
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


async def test_stop_lane_is_durable_across_restart_and_prevents_restarts_refills_and_checkbacks(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "restart.db"
    d1 = Daemon(Log(db_path), _noop_executors(), now=lambda: 100.0)
    try:
        d1.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
        d1.submit("owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "lane a work", "channel": "C1"})
        d1.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
        d1.submit("run.ended", "run-3", {"outcome": "ok"})
        d1.submit("task", "ask-2", {"brief": "active a", "role": "builder"})
        run_a = next(r.id for r in d1.state.live(Run) if r.lane == "lane-a")
        d1.submit("run.started", run_a, {"host": "bx_1", "workspace": "w-a", "stream": "/s/a.jsonl", "pid": 11})
        d1.submit("task", "ask-2", {"brief": "queued a", "role": "builder"})
        d1.submit("task", "ask-2", {"brief": "checkback a", "at": 500.0})

        # Surviving lane-b also has a queued task waiting on cap=1
        d1.submit("owner.said", "https://acme.slack.com/archives/C2/p2", {"text": "lane b work", "channel": "C2"})
        ask_b = next(a.id for a in d1.state.live(Ask) if a.lane is None)
        d1.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
        d1.submit("run.ended", d1.state["lane-b"].run, {"outcome": "ok"})
        d1.submit("task", ask_b, {"brief": "active b", "role": "builder"})
        d1.submit("task", ask_b, {"brief": "queued b", "role": "builder"})
        queued_b = next(t.id for t in d1.state.live(Task) if t.brief == "queued b")

        d1.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt durably"}})
        d1.log.db.execute("delete from outbox")
    finally:
        await _close(d1)

    # Restart daemon from persisted log.db AND verify rebuild parity
    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt["lane-a"].stopped == "halt durably"

    d2 = Daemon(Log(db_path), _noop_executors(), now=lambda: 600.0)
    try:
        assert d2.state["lane-a"].stopped == "halt durably"
        d2.started()
        # Restart re-emits run.stop (NEVER run.check or run.follow) for still-open run in stopped lane
        pending = d2.log.pending()
        assert any(e.kind == "run.stop" and e.data["run"] == run_a for _, e in pending)
        assert not any(e.kind in ("run.check", "run.follow") and e.data["run"] == run_a for _, e in pending)
        assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for _, e in pending)
        d2.log.db.execute("delete from outbox")

        # Widening caps, ending runs, incoming owner thread reply, cci steer -> NEVER restart lane-a
        d2.submit("budget.configured", BUDGET, DEFAULT | {"caps": 5})
        d2.submit("run.ended", run_a, {"outcome": "stopped"})
        active_b = next(r.id for r in d2.state.live(Run) if r.lane == "lane-b" and r.role == "builder")
        d2.submit("run.ended", active_b, {"outcome": "ok"})
        d2.submit(
            "owner.said", "https://acme.slack.com/archives/C1/p99", {"text": "ping", "channel": "C1", "thread": "1"}
        )
        d2.submit(
            "cci.record",
            "cci:ccu",
            {"seq": 10, "kind": "note", "lane": "operator", "to": ["lane-a@ccu"], "text": "poke"},
        )

        starts = [e for _, e in d2.log.pending() if e.kind == "run.start"]
        assert not any(e.data.get("lane") == "lane-a" for e in starts)
        # Surviving lane-b DID refill cleanly!
        assert any(e.data.get("about") == queued_b for e in starts)

        # Tool calls that try to reopen work on stopped lane-a are refused
        assert "refused" in d2.answer({"kind": "lane.asked", "subject": "lane-a", "data": {"text": "new ask"}})
        assert "refused" in d2.answer(
            {"kind": "task", "subject": "ask-2", "data": {"brief": "new task", "role": "research"}}
        )
        assert "refused" in d2.answer(
            {
                "kind": "task",
                "subject": "ask-2",
                "data": {"brief": "job", "role": "job", "needs": {"command": "echo hi", "host": "box"}},
            }
        )
        assert "refused" in d2.answer({"kind": "decide", "subject": "lane-a", "data": {"doc": ASKED}})
        assert dangling(d2.state) == [] and stalled(d2.state) == []
    finally:
        await _close(d2)


async def test_late_launch_fixtures_guard_unstarted_and_catch_in_flight_local_box_and_cursor_runs(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fixture A: queued run.start blocked before launching anything (zero cc-remote / process calls)
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", "C1/1.0", text="work", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("run.ended", "run-3", outcome="ok")
    story("task", "ask-2", brief="build", role="builder")
    rid = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("lane.stopped", "lane-a", why="stop before start")
    kind, sub, data = await run.start(
        "5.0", Effect("run.start", {"run": rid, "role": "builder", "about": "task-5", "lane": "lane-a"}), story.state
    )
    assert (kind, sub, data["outcome"]) == ("run.ended", rid, "stopped")
    assert not (fakes / "cc-remote").exists()

    # Fixture B: in-flight local research launch completes LATE (even AFTER CHECK_LEASE closed the unstarted run)
    story2 = Story()
    story2("budget.configured", BUDGET, **DEFAULT)
    story2("owner.said", "C1/1.0", text="research", channel="C1")
    story2("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    while story2.state["lane-a"].run:
        story2("run.ended", story2.state["lane-a"].run, outcome="ok")
    story2("lane.configured", META, model="opus")
    story2("task", "ask-2", brief="local research", role="research")
    res_rid = next(r.id for r in story2.state.live(Run) if r.role == "research")
    story2("lane.stopped", "lane-a", why="halt research", owner=META)
    # End lane-meta's handoff turn so we can observe the fresh wake on late launch
    story2("run.ended", story2.state[META].run, outcome="ok")
    assert story2.state[META].run is None
    # Advance past CHECK_LEASE so unstarted run closes as stopped (no lost defect!)
    story2.at = story2.state[res_rid].wait.deadline
    story2("deadline.fired", res_rid, deadline=story2.at)
    assert not story2.state[res_rid].open and story2.state[res_rid].outcome == "stopped"
    assert not any(k.startswith("host.lost") for k in story2.state.defects)

    # Now the in-flight local research process actually starts and emits run.started!
    stream = tmp_path / "late-local.jsonl"
    stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
    gate = stream.with_suffix(".pid")
    pid = run.detach(["sleep", "30"], stream, b"", gate)
    try:
        await until_true(lambda: gate.exists() and gate.read_text().strip())
        late_effs = story2("run.started", res_rid, host="local", stream=str(stream), pid=pid)
        assert Effect("run.stop", {"run": res_rid}) in late_effs
        # Surviving cleanup owner (lane-meta) is woken about the late launch!
        assert any(e.kind == "run.start" and e.data["about"] == META for e in late_effs)
        assert story2.state[res_rid].open and story2.state[res_rid].pid == pid
        assert story2.state["cleanup-lane-a"].open

        # Execute real guarded run.stop -> kills ONLY our process
        k_stop, s_stop, d_stop = await run.stop("9.0", Effect("run.stop", {"run": res_rid}), story2.state)
        assert (k_stop, s_stop, d_stop["outcome"]) == ("run.ended", res_rid, "stopped")
        await until_true(lambda: not run.living(pid))
        story2(k_stop, s_stop, **d_stop)
        assert not story2.state["cleanup-lane-a"].open
    finally:
        if run.living(pid):
            os.killpg(pid, 15)
            os.waitpid(pid, 0)

    # Guarded stop NEVER kills a stranger process even if gate PID was reused
    stranger = subprocess.Popen(["sleep", "30"])
    try:
        s_bad = tmp_path / "reused.jsonl"
        s_bad.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        s_bad.with_suffix(".pid").write_text(f"{stranger.pid}\n")
        r_bad = Run(
            id="run-bad",
            wait=Wait(deadline=10.0),
            role="research",
            about="t",
            lane="lane-a",
            host="local",
            stream=str(s_bad),
            pid=stranger.pid,
        )
        st_bad = State().put(Lane(id="lane-a", wait=None, channel="C1", stopped="halt"), r_bad)
        await run.stop("9.1", Effect("run.stop", {"run": "run-bad"}), st_bad)
        assert stranger.poll() is None
    finally:
        stranger.terminate()
        stranger.wait()

    # Fixture C: late Cursor launch after stop-lane -> stop -> host.release -> supervised until host.released
    cancelled: list[str] = []
    archived: list[str] = []

    def c_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/cancel"):
            cancelled.append(req.url.path)
            return httpx.Response(200, json={})
        if req.method == "POST" and req.url.path.endswith("/archive"):
            archived.append(req.url.path)
            return httpx.Response(200, json={})
        if req.method == "GET" and req.url.path.endswith("/usage"):
            return httpx.Response(200, json={"totalUsage": {"inputTokens": 5}})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    cur_dir = tmp_path / "cur"
    cur_dir.mkdir()
    configure(cur_dir, monkeypatch, c_handler)
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"cursor_env": "app"}))

    story3 = Story()
    story3("budget.configured", BUDGET, **DEFAULT)
    story3("owner.said", "C1/1.0", text="cloud", channel="C1")
    story3("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    while story3.state["lane-a"].run:
        story3("run.ended", story3.state["lane-a"].run, outcome="ok")
    story3("task", "ask-2", brief="cur impl", role="implement", repo="o/r")
    cur_rid = next(r.id for r in story3.state.live(Run) if r.role == "implement")
    story3("lane.stopped", "lane-a", why="stop cloud", owner="operator")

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
    late_c = story3("run.started", cur_rid, host=f"{CURSOR}:bc-late", stream=str(cs), pid=None)
    assert Effect("run.stop", {"run": cur_rid}) in late_c
    assert any(e.kind == "operator.tell" and "Late launch" in e.data["text"] for e in late_c)

    # Guarded cursor stop cancels cr-late; run.ended schedules host.release (NEVER infers deletion yet!)
    kc, sc, dc = await run.stop("10.0", Effect("run.stop", {"run": cur_rid}), story3.state)
    assert cancelled == ["/v1/agents/bc-late/runs/cr-late/cancel"]
    ended_effs = story3(kc, sc, **dc)
    assert Effect("host.release", {"release": f"release-{cur_rid}", "stream": str(cs)}) in ended_effs
    info_mid = reduce.lane_resources(story3.state, "lane-a")
    assert info_mid["resources"][0]["recorded_state"] == "releasing"
    assert info_mid["resources"][0]["verified_absent"] is False
    assert info_mid["confirmed_absence"]["harness_resources_released"] is False
    assert story3.state["cleanup-lane-a"].open

    # Guarded cursor release archives bc-late -> host.released -> verified_absent for harness, external still False
    kr, sr, dr = await run.release(
        "10.1", Effect("host.release", {"release": f"release-{cur_rid}", "stream": str(cs)}), story3.state
    )
    assert archived == ["/v1/agents/bc-late/archive"]
    story3(kr, sr, **dr)
    info_end = reduce.lane_resources(story3.state, "lane-a")
    assert info_end["resources"][0]["recorded_state"] == "released_recorded"
    assert info_end["resources"][0]["verified_absent"] is True
    assert info_end["confirmed_absence"]["harness_resources_released"] is True
    assert info_end["confirmed_absence"]["external_cloud_resources"] is False
    assert not story3.state["cleanup-lane-a"].open


async def test_unresolved_resource_handoff_keeps_cleanup_supervised_until_verified_or_handed_to_surviving_owner(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = Daemon(Log(tmp_path / "handoff.db"), _noop_executors(), now=lambda: 2000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("owner.said", "C1/1.0", {"text": "work a", "channel": "C1"})
        d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
        d.submit("run.ended", "run-3", {"outcome": "ok"})

        # Remote builder ends lost -> kept=True -> workspace w-retained was NEVER released!
        d.submit("task", "ask-2", {"brief": "build a", "role": "builder"})
        lost_rid = next(r.id for r in d.state.live(Run) if r.role == "builder")
        d.submit(
            "run.started", lost_rid, {"host": "bx_ret", "workspace": "w-retained", "stream": "/s/ret.jsonl", "pid": 55}
        )
        d.submit("run.ended", lost_rid, {"outcome": "lost", "result": "lost: box silent"})
        assert d.state[lost_rid].released is False
        # Close auto-scheduled retry runs unstarted + owner turn so ONLY w-retained remains
        while retries := [r.id for r in d.state.live(Run) if r.role == "builder"]:
            d.submit("run.ended", retries[0], {"outcome": "unstarted", "result": "no warm box"})
        while d.state["lane-a"].run:
            d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

        # Another surviving lane-other + an already-stopped lane-dead
        d.submit("lane.configured", "lane-other", {"model": "opus"})
        d.submit("lane.configured", "lane-dead", {"model": "opus"})
        d.answer({"kind": "lane.stopped", "subject": "lane-dead", "data": {"why": "already stopped"}})

        # Fixture A: stop lane-a WITHOUT surviving owner -> Cleanup stays OPEN (wait=OWNER) and alerts operator!
        d.log.db.execute("delete from outbox")
        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "stop with retained box"}})
        assert rep["cleanup"]["supervised"] is True
        assert rep["cleanup"]["status"] == "supervised"
        assert rep["cleanup"]["owner"] is None
        assert rep["cleanup"]["unresolved"] == ["w-retained"]
        assert d.state["cleanup-lane-a"].open and d.state["cleanup-lane-a"].wait == OWNER
        assert any(e.kind == "operator.tell" and "w-retained" in e.data["text"] for _, e in d.log.pending())
        [ws_row] = [r for r in rep["resources"] if r["id"] == "w-retained"]
        assert ws_row["recorded_state"] == "retained" and ws_row["verified_absent"] is False
        assert rep["confirmed_absence"]["harness_resources_released"] is False
        assert rep["confirmed_absence"]["external_cloud_resources"] is False

        # Fixture B: invalid --owner values are refused
        for bad_owner in ("lane-a", "lane-a@ccu", "lane-dead", lost_rid, "lane-ghost", "", "   "):
            bad = d.answer(
                {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "handoff", "owner": bad_owner}}
            )
            assert "refused" in bad, bad_owner

        # Fixture C: handoff to surviving lane-other succeeds, wakes lane-other with resource report, updates ownership
        d.log.db.execute("delete from outbox")
        rep2 = d.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "handoff", "owner": "lane-other"}}
        )
        assert "refused" not in rep2
        assert rep2["cleanup"]["status"] == "handed_off"
        assert rep2["cleanup"]["supervised"] is False
        assert rep2["cleanup"]["owner"] == "lane-other"
        assert not d.state["cleanup-lane-a"].open and d.state["cleanup-lane-a"].owner == "lane-other"
        [wake] = [e for _, e in d.log.pending() if e.kind == "run.start" and e.data["about"] == "lane-other"]
        ret_info = run.returned(d.state, d.log.events([rep2["seq"]])[0])
        assert ret_info["stop_lane"]["retained"] == ["w-retained"]
        assert ret_info["stop_lane"]["unknown_coverage"]["external_cloud_launches"] == "unknown"

        # Fixture C2: if surviving cleanup owner lane-other is LATER stopped itself, lane-a's cleanup re-opens & alerts!
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-other", "data": {"why": "stop owner too"}})
        assert d.state["cleanup-lane-a"].open and d.state["cleanup-lane-a"].wait == OWNER
        assert d.state["cleanup-lane-a"].owner is None
        assert any(e.kind == "operator.tell" and "w-retained" in e.data["text"] for _, e in d.log.pending())
        # Re-handing off to operator settles cleanup-lane-a again
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "re-handoff", "owner": "operator"}})
        assert not d.state["cleanup-lane-a"].open and d.state["cleanup-lane-a"].owner == "operator"

        # Fixture C3: local run whose stop never finished (HEARTBEAT_LIMIT) stays stop_unconfirmed & supervised
        d.submit("lane.configured", "lane-stuck", {"model": "opus"})
        d.submit("lane.asked", "lane-stuck", {"text": "stuck local"})
        ask_stuck = next(a.id for a in d.state.live(Ask) if a.lane == "lane-stuck")
        d.submit("run.ended", d.state["lane-stuck"].run, {"outcome": "ok"})
        d.submit("task", ask_stuck, {"brief": "stuck research", "role": "research"})
        stuck_rid = next(r.id for r in d.state.live(Run) if r.lane == "lane-stuck")
        d.submit("run.started", stuck_rid, {"host": "local", "stream": "/s/stuck.jsonl", "pid": 444})
        d.answer({"kind": "lane.stopped", "subject": "lane-stuck", "data": {"why": "halt stuck"}})
        for _ in range(reduce.HEARTBEAT_LIMIT):
            sub = d.state[stuck_rid]
            d.submit("deadline.fired", stuck_rid, {"deadline": sub.wait.deadline})
        assert not d.state[stuck_rid].open and "stop did not finish" in (d.state[stuck_rid].result or "")
        info_stuck = reduce.lane_resources(d.state, "lane-stuck")
        stuck_row = next(r for r in info_stuck["resources"] if r["id"] == stuck_rid)
        assert stuck_row["recorded_state"] == "stop_unconfirmed" and stuck_rid in info_stuck["retained"]
        assert d.state["cleanup-lane-stuck"].open and d.state["cleanup-lane-stuck"].wait == OWNER

        # Fixture D: failed host.release escalates to surviving cleanup_owner after RELEASE_TRIES
        d.submit("lane.configured", "lane-rel", {"model": "opus"})
        d.submit("lane.asked", "lane-rel", {"text": "rel test"})
        ask_rel = next(a.id for a in d.state.live(Ask) if a.lane == "lane-rel")
        d.submit("run.ended", d.state["lane-rel"].run, {"outcome": "ok"})
        d.submit("task", ask_rel, {"brief": "build rel", "role": "builder"})
        rel_rid = next(r.id for r in d.state.live(Run) if r.lane == "lane-rel")
        d.submit(
            "run.started", rel_rid, {"host": "bx_fail", "workspace": "w-fail", "stream": "/s/fail.jsonl", "pid": 77}
        )
        d.answer({"kind": "lane.stopped", "subject": "lane-rel", "data": {"why": "stop rel", "owner": "operator"}})
        d.submit("run.ended", rel_rid, {"outcome": "stopped"})
        assert d.state[f"release-{rel_rid}"].open and d.state["cleanup-lane-rel"].open
        d.log.db.execute("delete from outbox")
        for _ in range(RELEASE_TRIES):
            rel_sub = d.state[f"release-{rel_rid}"]
            d.submit("deadline.fired", rel_sub.id, {"deadline": rel_sub.wait.deadline})
        assert d.state.defects.get("host.unreleased") == 1
        assert d.state[f"release-{rel_rid}"].open and d.state["cleanup-lane-rel"].open
        assert any(e.kind == "operator.tell" and f"release-{rel_rid}" in e.data["text"] for _, e in d.log.pending())

        # Fixture E: shared workspace skipped on release (BoxHost.release -> shared=True) is NOT falsely marked absent
        monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-shared", "machine": "bx_sh"}]')
        sh_stream = tmp_path / "sh.jsonl"
        sh_stream.write_text(
            json.dumps({"type": "ccu.start", "host": "bx_sh", "workspace": "w-shared", "step": "ccu-sh"}) + "\n"
        )
        other_live = Run(
            id="run-887",
            wait=Wait(deadline=9999.0),
            role="builder",
            about="t-o",
            lane="lane-other",
            host="bx_sh",
            workspace="w-shared",
        )
        d.state = d.state.put(other_live)
        kr, sr, dr = await run.release(
            "99.0", Effect("host.release", {"release": "release-run-888", "stream": str(sh_stream)}), d.state
        )
        assert dr.get("shared") is True
        assert not (fakes / "cc-remote").exists()
        sh_run = Run(
            id="run-888",
            wait=None,
            role="builder",
            about="t-a",
            lane="lane-a",
            host="bx_sh",
            workspace="w-shared",
            stream=str(sh_stream),
            outcome="stopped",
        )
        sh_rel = Release(id="release-run-888", wait=Wait(deadline=9999.0), stream=str(sh_stream))
        d.state = d.state.put(sh_run, sh_rel)
        d.submit(kr, sr, dr)
        assert d.state["run-888"].released is False
        info_sh = reduce.lane_resources(d.state, "lane-a")
        sh_row = next(r for r in info_sh["resources"] if r["id"] == "w-shared")
        assert sh_row["recorded_state"] == "shared_elsewhere" and sh_row["verified_absent"] is False
        assert sh_row["ownership"]["lane"] == "lane-other"
    finally:
        await _close(d)


async def test_cli_stop_lane_authorization_usage_and_pre_upgrade_log_compat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert "ccu stop-lane LANE WHY" in cli.usage()
    monkeypatch.setattr(cli, "HOME", tmp_path)

    # Pre-upgrade log compatibility: missing new fields load cleanly & historical host.released recognized
    db_path = tmp_path / "log.db"
    d = Daemon(Log(db_path), _noop_executors(), now=lambda: 3000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("owner.said", "C1/1.0", {"text": "a", "channel": "C1"})
        d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
        d.submit("run.ended", "run-3", {"outcome": "ok"})
        d.submit("task", "ask-2", {"brief": "old work", "role": "builder"})
        old_rid = next(r.id for r in d.state.live(Run) if r.role == "builder")
        d.submit("run.started", old_rid, {"host": "bx_old", "workspace": "w-old", "stream": "/s/old.jsonl", "pid": 9})
        d.submit("run.ended", old_rid, {"outcome": "ok"})
        d.submit("host.released", f"release-{old_rid}", {"host": "bx_old", "workspace": "w-old"})
        while d.state["lane-a"].run:
            d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        # Simulate pre-upgrade saved state row lacking the new `released` / `stopped` fields
        raw_run = json.loads(d.log.db.execute("select data from subjects where id = ?", (old_rid,)).fetchone()[0])
        raw_run.pop("released", None)
        d.log.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_run), old_rid))
        raw_lane = json.loads(d.log.db.execute("select data from subjects where id = 'lane-a'").fetchone()[0])
        for k in ("stopped", "stopped_at", "cleanup_owner"):
            raw_lane.pop(k, None)
        d.log.db.execute("update subjects set data = ? where id = 'lane-a'", (json.dumps(raw_lane),))
        d.submit("lane.configured", "lane-b", {"model": "opus"})
        d.submit("lane.asked", "lane-b", {"text": "b"})
        owner_b = d.state["lane-b"].run
        assert owner_b is not None
    finally:
        await _close(d)

    d2 = Daemon(Log(db_path), _noop_executors(), now=lambda: 3100.0)
    try:
        assert d2.state[old_rid].released is None and d2.state["lane-a"].stopped is None
        async with await d2.listen(tmp_path / "ccu.sock"):
            # Unrelated lane's run is refused
            unauth = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop-lane", "lane-a", "nope"], env={"CCU_RUN": owner_b}
            )
            assert unauth.exit_code == 1 and "outside this run's lane" in unauth.output

            # Remote without run is refused; non-lane is refused
            assert "refused" in d2.answer(
                {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "x"}}, local=False
            )
            assert "refused" in d2.answer({"kind": "lane.stopped", "subject": "ask-2", "data": {"why": "x"}})

            # Local operator succeeds and recognizes historical host.released from event log!
            ok = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop-lane", "lane-a", "done halting", "--owner", "operator"], env={}
            )
            assert ok.exit_code == 0, ok.output
            out = json.loads(ok.output)
            assert out["lane"] == "lane-a" and out["cleanup"]["owner"] == "operator"
            old_row = next(r for r in out["resources"] if r["id"] == "w-old")
            assert old_row["recorded_state"] == "released_recorded" and old_row["verified_absent"] is True
            assert out["confirmed_absence"]["harness_resources_released"] is True
            assert out["confirmed_absence"]["external_cloud_resources"] is False
    finally:
        await _close(d2)


@pytest.mark.parametrize("seed", range(50))
def test_property_lane_stopped_never_stalls_or_dangles(seed: int) -> None:
    rng, state = Random(seed), State()
    cfg = {"ceilings": CEILINGS, "meta": 0.15, "zone": "America/New_York"}
    state, _ = reduce.reduce(state, Event(1, 1.0, "budget.configured", BUDGET, cfg))
    for step in range(2, 65):
        pool = [*moves(state, rng, slack=False), *closed(state), *spending(state, rng)]
        for ln in list(state.of(Lane)):
            if ln.id != META:
                owner = rng.choice([None, "operator", META])
                if owner == META and (META not in state.subjects or state[META].stopped is not None):
                    owner = "operator"
                pool.append(("lane.stopped", ln.id, {"why": f"halt {step}", **({"owner": owner} if owner else {})}))
        kind, subject, data = rng.choice(pool)
        state, _ = reduce.reduce(state, Event(step, float(step), kind, subject, data))
        assert dangling(state) == [], (seed, step, kind, subject)
        assert stalled(state) == [], (seed, step, kind, subject)
        for ln in state.of(Lane):
            if ln.wait and ln.wait.owner:
                assert any(d.lane == ln.id for d in state.live(Decision)), (seed, step, ln)
