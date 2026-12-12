from __future__ import annotations

import json
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import context, intake, reduce, run
from cc_unichat.model import OWNER, Ask, Effect, Event, Lane, Run, State, Task, Wait
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import ASKED, SAID, Story, routed

LINK = "https://acme.slack.com/archives/C1/p1000000"
CARD = "https://acme.slack.com/archives/C1/p9000000"


@dataclass(frozen=True, kw_only=True)
class StoppedLane(Lane):
    stopped: str | None = None


def closed_lane_story(lane_id: str = "lane-a", *, ctx: str | None = None) -> Story:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    cfg = {"channel": "C1"} | ({"context": ctx} if ctx else {})
    story("lane.configured", lane_id, **cfg)
    if ctx:
        repo_name, _, base = ctx.partition(":")
        story("context.indexed", repo_name, commit="init0", base=base, project=Path(base).name, records=[])
    story("owner.said", LINK, text="do the work", channel="C1")
    ask_id = f"ask-{story.state.seq}"
    story("judge.answered", ask_id, question="route", lane=lane_id, channel="C1")
    turn = story.state[lane_id].run
    story("say", ask_id, doc=SAID, done=True)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref=CARD)
    story("run.ended", turn, outcome="ok")
    assert not story.state[ask_id].open
    assert not story.state[lane_id].open
    assert story.state[lane_id].run is None and story.state[lane_id].pending == ()
    return story


def test_repo_wide_context_read_failure_skips_closed_lanes_and_wakes_only_open_lanes() -> None:
    story = closed_lane_story("lane-closed", ctx="o/docs:context/p1")
    story("lane.configured", "lane-open", channel="C2", context="o/docs:context/p2")
    story("context.indexed", "o/docs", commit="init0", base="context/p2", project="p2", records=[])
    story("lane.asked", "lane-open", text="active work")
    story("run.ended", story.state["lane-open"].run, outcome="ok")
    assert not story.state["lane-closed"].open and story.state["lane-open"].open

    story("context.merged", "o/docs", commit="deadbeef", number=10)
    op_id = f"ctx-op-{story.state.seq}"
    effects = story(
        "context.failed",
        "o/docs",
        op="context.read",
        repo="o/docs",
        commit="deadbeef",
        number=10,
        op_id=op_id,
        error="fetch timeout",
    )
    assert [e.data["lane"] for e in effects if e.kind == "run.start"] == ["lane-open"]
    assert story.state["lane-closed"].run is None and story.state["lane-closed"].pending == ()
    story("run.ended", story.state["lane-open"].run, outcome="ok")

    # Effect failure on a repo-wide context.read also skips closed lanes.
    story("context.merged", "o/docs", commit="beefdead", number=11)
    eff_seq = story.state.seq
    eff_effects = story("effect.failed", f"{eff_seq}.0", kind="context.read", error="boom")
    assert [e.data["lane"] for e in eff_effects if e.kind == "run.start"] == ["lane-open"]
    assert story.state["lane-closed"].run is None and story.state["lane-closed"].pending == ()

    # Close lane-open too; now neither closed lane wakes on a repo-wide context.read failure.
    open_ask = next(a.id for a in story.state.live(Ask) if a.lane == "lane-open")
    story("say", open_ask, doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C2/p2")
    story("run.ended", story.state["lane-open"].run, outcome="ok")
    assert not story.state["lane-open"].open

    story("context.merged", "o/docs", commit="cafebabe", number=12)
    op_id2 = f"ctx-op-{story.state.seq}"
    quiet = story(
        "context.failed",
        "o/docs",
        op="context.read",
        repo="o/docs",
        commit="cafebabe",
        number=12,
        op_id=op_id2,
        error="fetch timeout",
    )
    assert [e for e in quiet if e.kind == "run.start"] == []
    assert story.state["lane-closed"].run is None and story.state["lane-open"].run is None

    # Targeted context.read failure on an already-indexed closed lane stays quiet, while context.write still wakes.
    targeted_read = story(
        "context.failed",
        "lane-closed",
        op="context.read",
        repo="o/docs",
        lane="lane-closed",
        error="fetch timeout",
    )
    assert [e for e in targeted_read if e.kind == "run.start"] == []
    targeted_write = story(
        "context.failed",
        "p1/CH01",
        op="context.write",
        repo="o/docs",
        lane="lane-closed",
        id="p1/CH01",
        error="push rejected",
    )
    assert [e.data["lane"] for e in targeted_write if e.kind == "run.start"] == ["lane-closed"]


def test_closed_ask_edit_and_closed_decision_explain_never_wake_closed_lane() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", LINK, text="ship it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-2", doc=ASKED)
    dec_id, card_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card_post, ref=CARD)
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decision.answered", dec_id, answer="a")
    story("post.published", card_post, ref=CARD, drawn="d:undo")
    story("say", "ask-2", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2000000")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert not story.state["ask-2"].open and not story.state[dec_id].open and not story.state["lane-a"].open

    edit_effects = story("owner.edited", LINK, text="ship it please")
    assert [e for e in edit_effects if e.kind == "run.start"] == []
    assert story.state["ask-2"].words == "ship it please"
    assert not story.state["ask-2"].open and story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    assert story("decision.explain", dec_id) == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # Still wakes for open ask edit and open decision explain.
    story("owner.said", "https://acme.slack.com/archives/C1/p3000000", text="next", channel="C1")
    ask2 = f"ask-{story.state.seq}"
    story("judge.answered", ask2, question="route", lane="lane-a", channel="C1")
    story("decide", ask2, doc=ASKED)
    dec2 = f"dec-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    woke_edit = story("owner.edited", "https://acme.slack.com/archives/C1/p3000000", text="next updated")
    assert [e.data["lane"] for e in woke_edit if e.kind == "run.start"] == ["lane-a"]
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    woke_explain = story("decision.explain", dec2)
    assert [e.data["lane"] for e in woke_explain if e.kind == "run.start"] == ["lane-a"]


def test_refused_or_timed_out_publish_on_closed_subject_suppresses_empty_wake_while_undelivered_done_reopens() -> None:
    # Refused redraw of a closed decision card (e.g. after Undo expires) must not wake the closed lane.
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", LINK, text="decide", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-2", doc=ASKED)
    dec_id, card_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card_post, ref=CARD, drawn="d:undo")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decision.answered", dec_id, answer="a")
    story("post.published", card_post, ref=CARD, drawn="d2:undo")
    story("say", "ask-2", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2000000")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert not story.state["lane-a"].open

    undo_id = f"undo-{dec_id}"
    story("deadline.fired", undo_id, deadline=story.state[undo_id].wait.deadline)
    assert story.state[card_post].open
    refused = story(
        "effect.failed",
        "99.0",
        kind="publish",
        error="SlackRefused('message_not_found')",
        refused={"post": card_post},
    )
    assert [e for e in refused if e.kind == "run.start"] == []
    assert not story.state[card_post].open and story.state["lane-a"].run is None and not story.state["lane-a"].open

    # Non-done unpublished post on an already-closed ask failing with Refused must not wake the closed lane.
    story2 = routed()
    story2("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "wip"}]})
    wip_post = f"post-{story2.state.seq}"
    story2("say", "ask-1", doc=SAID, done=True)
    story2("post.published", f"post-{story2.state.seq}", ref=CARD)
    story2("run.ended", "run-2", outcome="ok")
    assert not story2.state["ask-1"].open and story2.state[wip_post].open and story2.state[wip_post].ref is None
    quiet_ref = story2(
        "effect.failed",
        "99.1",
        kind="publish",
        error="SlackRefused('channel_not_found')",
        refused={"post": wip_post},
    )
    assert [e for e in quiet_ref if e.kind == "run.start"] == []
    assert not story2.state[wip_post].open and not story2.state["ask-1"].open and story2.state["lane-a"].run is None

    # Undelivered final answer (post.done=True, post.ref is None) MUST still reopen its ask and wake the lane.
    story3 = routed()
    story3("say", "ask-1", doc=SAID, done=True)
    done_post = f"post-{story3.state.seq}"
    story3("run.ended", "run-2", outcome="ok")
    woke = story3(
        "effect.failed",
        "99.2",
        kind="publish",
        error="SlackRefused('cant_post')",
        refused={"post": done_post},
    )
    assert [e.data["lane"] for e in woke if e.kind == "run.start"] == ["lane-a"]
    assert story3.state["ask-1"].open and story3.state["lane-a"].run is not None


def test_owner_turn_stopped_or_failed_after_closing_asks_never_retries_closed_lane() -> None:
    # Owner closes its ask during the turn, then exits failed -> must not retry on closed lane.
    story = routed()
    story("say", "ask-1", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref=CARD)
    assert not story.state["ask-1"].open
    effects = story("run.ended", "run-2", outcome="failed")
    assert [e for e in effects if e.kind == "run.start"] == []
    assert story.state["lane-a"].run is None and not story.state["lane-a"].open

    # Owner turn ended with outcome="stopped" -> must never retry.
    story2 = routed()
    stopped = story2("run.ended", "run-2", outcome="stopped")
    assert [e for e in stopped if e.kind == "run.start"] == []
    assert story2.state["lane-a"].run is None and story2.state.defects == {}


def test_closed_parent_ask_does_not_wake_closed_parent_lane_when_child_closes() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-root", channel="C1")
    story("lane.asked", "lane-root", text="parent drive")
    parent_ask = f"ask-{story.state.seq}"
    story("lane.asked", "lane-child", text="child slice", parent=parent_ask)
    child_ask = f"ask-{story.state.seq}"
    story("say", parent_ask, doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref=CARD)
    story("run.ended", story.state["lane-root"].run, outcome="ok")
    assert not story.state[parent_ask].open and not story.state["lane-root"].open

    story("say", child_ask, doc=SAID, done=True)
    done_effects = story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C1/p2")
    assert not story.state[child_ask].open
    assert [e for e in done_effects if e.kind == "run.start" and e.data["lane"] == "lane-root"] == []
    assert story.state["lane-root"].run is None and not story.state["lane-root"].open


def test_operator_say_on_closed_lane_or_closing_ask_does_not_wake_closed_lane() -> None:
    story = closed_lane_story("lane-a")
    closed_ask = next(a.id for a in story.state.of(Ask) if a.lane == "lane-a")
    effects = story("say", closed_ask, run=None, doc=SAID)
    assert [e for e in effects if e.kind == "run.start"] == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    # Operator closing an open ask with done=True also does not wake the lane.
    open_story = routed()
    open_story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "working"}]})
    open_story("post.published", f"post-{open_story.state.seq}", ref=CARD)
    open_story("run.ended", "run-2", outcome="ok")
    assert open_story.state["lane-a"].open and open_story.state["lane-a"].run is None
    close_effects = open_story("say", "ask-1", run=None, doc=SAID, done=True)
    assert [e for e in close_effects if e.kind == "run.start"] == []
    assert open_story.state["lane-a"].run is None and open_story.state["lane-a"].pending == ()


@pytest.mark.anyio
async def test_run_start_never_rebuilds_projection_for_closed_or_stopped_run_or_stopped_lane(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)

    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("projection/notes must not be built for a closed or stopped run")

    monkeypatch.setattr(run, "projection", boom)
    monkeypatch.setattr(context, "notes_for", boom)

    # 1. Closed run (not cur.open) never rebuilds projection or launches.
    lane = Lane(id="lane-a", wait=None, channel="C1", context="o/docs:context/p")
    closed_run = Run(id="run-1", wait=None, role="owner", about="lane-a", lane="lane-a", outcome="ok", finished=10.0)
    state = State().put(lane, closed_run)
    eff = Effect("run.start", {"run": "run-1", "role": "owner", "about": "lane-a", "lane": "lane-a", "events": []})
    kind, subj, data = await run.start("1.0", eff, state)
    assert (kind, subj, data["outcome"]) == ("run.ended", "run-1", "stopped")

    # 2. Stopped task never rebuilds projection or launches.
    ask = Ask(id="ask-1", wait=OWNER, words="build", source="C1/1", lane="lane-a")
    stopped_task = Task(id="task-2", wait=None, ask="ask-1", lane="lane-a", brief="work", outcome="stopped", why="cut")
    task_run = Run(id="run-2", wait=Wait(deadline=100.0), role="builder", about="task-2", lane="lane-a")
    state2 = State().put(lane, ask, stopped_task, task_run)
    eff2 = Effect("run.start", {"run": "run-2", "role": "builder", "about": "task-2", "lane": "lane-a"})
    assert await run.start("2.0", eff2, state2) == (
        "run.ended",
        "run-2",
        {"outcome": "stopped", "result": "stopped: cut"},
    )

    # 3. Stop-lane semantics compatibility: a lane with stopped="operator stopped" suppresses wakes and run.start,
    # while a surviving closed lane still wakes for cleanup handoff.
    stopped_lane = StoppedLane(
        id="lane-stopped",
        wait=None,
        channel="C1",
        context="o/docs:context/p",
        stopped="operator stopped",
    )
    surviving_lane = Lane(id="lane-cleanup", wait=None, channel="C2")
    owner_run = Run(id="run-3", wait=Wait(deadline=100.0), role="owner", about="lane-stopped", lane="lane-stopped")
    state3 = State().put(stopped_lane, surviving_lane, owner_run)
    eff3 = Effect("run.start", {"run": "run-3", "role": "owner", "about": "lane-stopped", "lane": "lane-stopped"})
    assert await run.start("3.0", eff3, state3) == (
        "run.ended",
        "run-3",
        {"outcome": "stopped", "result": "stopped: operator stopped"},
    )

    ev = Event(
        4,
        4.0,
        "cci.record",
        "cci:ccu",
        {"kind": "note", "lane": "operator", "text": "cleanup", "seq": 1, "to": ["lane-stopped", "lane-cleanup"]},
    )
    after_stopped = reduce.deliver(state3, "lane-stopped", ev)
    assert after_stopped["lane-stopped"].pending == ()
    assert reduce.settle(after_stopped.put(replace(stopped_lane, pending=(4,))), "lane-stopped", ev)[1] == []
    assert context.affected_lanes(state3, "o/docs", "lane-stopped", "context.write") == []
    assert context.affected_lanes(state3, "o/docs", None, "context.read") == []

    # Surviving closed lane DOES wake on cleanup handoff via cci.record.
    after_cci, woke = intake.cci_record(state3, ev)
    assert [e.data["lane"] for e in woke if e.kind == "run.start"] == ["lane-cleanup"]
    assert after_cci["lane-stopped"].pending == () and after_cci["lane-cleanup"].run is not None

    # 4. Warm resumed prompt skips projection() completely.
    warm_run = Run(id="run-4", wait=Wait(deadline=200.0), role="owner", about="lane-cleanup", lane="lane-cleanup")
    warm_state = State().put(surviving_lane, warm_run)
    payload = json.loads(
        run.prompt(
            warm_state,
            {"run": "run-4", "role": "owner", "about": "lane-cleanup", "events": []},
            resumed=True,
            changed={"open": []},
        )
    )
    assert "projection" not in payload and payload["changed"] == {"open": []}


def test_deliberate_reopens_and_required_cleanup_handoffs_still_wake_closed_lane() -> None:
    # 1. Deliberate reopen via owner thread reply in a closed lane.
    story = closed_lane_story("lane-a")
    replied = story(
        "owner.said",
        "https://acme.slack.com/archives/C1/p5000000?thread_ts=9.000000&cid=C1",
        text="reopen this please",
        channel="C1",
        thread="9.000000",
    )
    assert [e.data["lane"] for e in replied if e.kind == "run.start"] == ["lane-a"]
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    # 2. Deliberate reopen via ccu ask (lane.asked).
    story2 = closed_lane_story("lane-a")
    asked = story2("lane.asked", "lane-a", text="new follow-up ask")
    assert [e.data["lane"] for e in asked if e.kind == "run.start"] == ["lane-a"]

    # 3. Deliberate reopen via decision.undone within undo window.
    story3 = Story()
    story3("budget.configured", BUDGET, **DEFAULT)
    story3("owner.said", LINK, text="ship?", channel="C1")
    story3("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story3("decide", "ask-2", doc=ASKED)
    dec_id, card_post = f"dec-{story3.state.seq}", f"post-{story3.state.seq}"
    story3("post.published", card_post, ref=CARD)
    story3("run.ended", story3.state["lane-a"].run, outcome="ok")
    story3("decision.answered", dec_id, answer="a")
    story3("post.published", card_post, ref=CARD, drawn="d:undo")
    story3("say", "ask-2", doc=SAID, done=True)
    story3("post.published", f"post-{story3.state.seq}", ref="https://acme.slack.com/archives/C1/p2000000")
    story3("run.ended", story3.state["lane-a"].run, outcome="ok")
    assert not story3.state["lane-a"].open
    undone = story3("decision.undone", dec_id)
    assert [e.data["lane"] for e in undone if e.kind == "run.start"] == ["lane-a"]
    assert story3.state[dec_id].open

    # 4. Required cleanup handoff: a running builder finishing after its ask closed still wakes the lane.
    story4 = routed()
    story4("task", "ask-1", brief="provision and test", role="builder")
    builder_run = next(r.id for r in story4.state.live(Run) if r.role == "builder")
    story4("say", "ask-1", doc=SAID, done=True)
    story4("post.published", f"post-{story4.state.seq}", ref=CARD)
    story4("run.ended", "run-2", outcome="ok")
    assert not story4.state["ask-1"].open and story4.state["lane-a"].run is None
    finished = story4("run.ended", builder_run, outcome="failed", result="teardown needed")
    assert [e.data["lane"] for e in finished if e.kind == "run.start"] == ["lane-a"]
