from __future__ import annotations

import asyncio
import time
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest

from cc_unichat import pages
from cc_unichat.changes import Approval, Change
from cc_unichat.daemon import Daemon, refusal
from cc_unichat.hosts import CAPS, META
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Post, Release, Run, State, Task, Wait, until
from cc_unichat.pages import Page
from cc_unichat.reduce import (
    CHECK_LEASE,
    JUDGE_LEASE,
    PUBLISH_TRIES,
    RELEASE_TRIES,
    RUN_LEASE,
    deliver,
    place,
    reduce,
    retained,
    workspace_held,
)
from cc_unichat.run import projection
from cc_unichat.spend import BUDGET, DEFAULT

SAID = {"blocks": [{"kind": "text", "text": "done"}]}
ASKED = {"title": "Which?", "blocks": [{"kind": "options", "options": [{"label": "a"}, {"label": "b"}]}]}


class Story:
    def __init__(self) -> None:
        self.state, self.effects, self.at = State(), [], 0.0

    def __call__(self, kind: str, subject: str, /, **data: Any) -> list[Effect]:
        event = Event(self.state.seq + 1, self.at, kind, subject, data)
        self.state, effects = reduce(self.state, event)
        self.effects += effects
        return effects

    def kinds(self, effects: list[Effect]) -> list[str]:
        return [effect.kind for effect in effects]


def routed() -> Story:
    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    return story


async def settle(daemon: Daemon) -> None:
    while daemon.running:
        done, _ = await asyncio.wait(daemon.running)
        await asyncio.gather(*done)


def test_a_message_is_acked_and_routed_with_no_model_call() -> None:
    story = Story()
    effects = story("owner.said", "C1/1.0", text="ship it", channel="C1")
    assert effects == [
        Effect("react", {"ref": "C1/1.0", "emoji": "eyes"}),
        Effect("judge", {"question": "route", "about": "ask-1", "channel": "C1"}),
        Effect("title", {"about": "ask-1", "text": "ship it"}),
    ]
    assert story.state["ask-1"].wait.deadline == JUDGE_LEASE


def test_routing_starts_one_owner_turn_for_the_lane() -> None:
    story = routed()
    assert [e for e in story.effects if e.kind == "run.start"] == [
        Effect("run.start", {"run": "run-2", "role": "owner", "about": "lane-a", "lane": "lane-a", "events": [2]})
    ]
    assert story.state["lane-a"].channel == "C1"
    assert story.state["lane-a"].wait == until("run-2")
    assert story.state["ask-1"].wait == until("run-2")
    assert story.state["run-2"].wait.deadline == RUN_LEASE


def test_a_lost_judge_routes_to_the_main_lane_and_a_late_answer_changes_nothing() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="ship it")
    story("deadline.fired", "ask-1", deadline=JUDGE_LEASE)
    assert story.state["ask-1"].lane == "lane-main"
    before = story.state.subjects
    assert story("judge.answered", "ask-1", question="route", lane="lane-a") == []
    assert story.state.subjects == before


def test_his_message_to_a_busy_lane_is_answered_by_a_side_run_that_hands_it_to_the_next_turn() -> None:
    story = routed()
    story("run.started", "run-2", stream="/s/2.jsonl", pid=7)
    story("say", "ask-1", doc=SAID, done=True)
    story("owner.said", "C1/2.0", text="and this", channel="C1")
    side = story("judge.answered", "ask-5", question="route", lane="lane-a", channel="C1")
    live_ended = story("run.ended", "run-2", outcome="ok")
    handed = story("run.ended", "run-6", outcome="ok", result="told him X; he wants Y")

    start = {"run": "run-6", "role": "side", "about": "ask-5", "lane": "lane-a", "events": [5], "fork": "run-2"}
    assert Effect("run.start", start) in side
    assert all(e.kind != "run.start" for e in live_ended)
    assert [(e.data["role"], e.data["events"]) for e in handed if e.kind == "run.start"] == [("owner", [8])]
    assert story.state["ask-5"].wait == until("run-8")
    assert story.state["run-2"].inbox == (5,)


@pytest.mark.parametrize("ends_first", [True, False])
def test_a_side_run_that_finishes_his_ask_wakes_no_coordinator_for_it(ends_first: bool) -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story("run.started", "run-2", stream="/s/2.jsonl", pid=7)
    story("say", "ask-1", doc=SAID, done=True)
    story("owner.said", "C1/2.0", text="and this", channel="C1")
    story("judge.answered", "ask-6", question="route", lane="lane-a", channel="C1")
    story("say", "ask-6", doc=SAID, done=True)
    sent = [("post.published", "post-8", {"ref": "https://acme.slack.com/archives/C1/p1800000000000900"})]
    ended = [("run.ended", "run-7", {"outcome": "ok", "result": "told him"})]
    for kind, subject, data in ended + sent if ends_first else sent + ended:
        story(kind, subject, **data)

    assert not story.state["ask-6"].open and story.state["lane-a"].pending == ()
    assert [e.data["role"] for e in story("run.ended", "run-2", outcome="ok") if e.kind == "run.start"] == []


def test_another_lanes_ask_to_a_busy_lane_waits_for_its_next_turn() -> None:
    story = routed()
    effects = story("lane.asked", "lane-a", text="check this")
    assert all(e.kind != "run.start" for e in effects)
    assert story.state["lane-a"].pending == (3,)


def test_an_ask_the_lanes_live_coordinator_opens_itself_joins_its_next_turn_without_waking_it() -> None:
    story = routed()
    effects = story("lane.asked", "lane-a", text="note for later", run="run-2")
    assert all(e.kind != "run.start" for e in effects)
    assert (story.state["lane-a"].pending, story.state["lane-a"].held) == ((), (3,))
    assert story.state["ask-3"].open and "ask-3" not in story.state["lane-a"].asks


def test_a_task_runs_a_builder_and_its_end_wakes_the_owner() -> None:
    story = routed()
    effects = story("task", "ask-1", brief="build it")
    assert effects == [
        Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"}),
        Effect("title", {"about": "task-3", "text": "build it"}),
    ]
    assert story.kinds(story("run.ended", "run-2", outcome="ok")) == ["react", "react"]
    assert story.state["ask-1"].wait == until("task-3")
    assert story.state["lane-a"].wait == until("ask-1", "task-3", "run-3")
    effects = story("run.ended", "run-3", outcome="ok")
    assert effects[-1].data == {"run": "run-5", "role": "owner", "about": "lane-a", "lane": "lane-a", "events": [5]}
    assert story.state["task-3"].outcome == "ok"
    assert story.state["ask-1"].wait == until("run-5")


def test_events_that_arrive_mid_turn_are_delivered_in_the_next_turn() -> None:
    story = routed()
    story("task", "ask-1", brief="build it")
    assert story("run.ended", "run-3", outcome="ok") == []
    assert story.state["lane-a"].pending == (4,)
    effects = story("run.ended", "run-2", outcome="ok")
    assert effects[0].data["events"] == [4]


def test_an_owner_message_a_turn_leaves_unanswered_gets_one_more_turn_then_waits_on_him_tallied() -> None:
    story = routed()
    [turn] = [e.data for e in story("run.ended", "run-2", outcome="ok") if e.kind == "run.start"]
    assert turn["role"] == "owner" and story.state[turn["run"]].asks == frozenset({"ask-1"})
    assert story.state.defects == {}
    assert story("run.ended", turn["run"], outcome="ok") == [] and story.state["lane-a"].run is None
    assert story.state["ask-1"].wait == OWNER and story.state.defects == {"owner.unanswered": 1}
    assert not [t for t in story.state.of(Task) if t.lane == META]


def test_an_owner_message_with_a_reply_or_work_under_it_gets_no_second_turn() -> None:
    story = routed()
    story("say", "ask-1", doc=SAID)
    assert story("run.ended", "run-2", outcome="ok") == [] and story.state.defects == {}
    assert story.state["ask-1"].wait == OWNER and story.state["lane-a"].run is None


def test_a_failed_lane_turn_is_tried_once_more_with_its_asks_and_a_second_failure_waits_for_news() -> None:
    story = routed()
    effects = story("run.ended", "run-2", outcome="unstarted")
    [turn] = [e.data for e in effects if e.kind == "run.start"]
    assert turn["role"] == "owner" and story.state[turn["run"]].asks == frozenset({"ask-1"})
    assert story("run.ended", turn["run"], outcome="lost") == []
    assert story.state["lane-a"].run is None and story.state["ask-1"].wait == OWNER
    assert story.state.defects == {"turn.failed": 1}
    story("lane.asked", "lane-a", text="check this")
    later = story.state["lane-a"].run
    assert [e.data["role"] for e in story("run.ended", later, outcome="lost") if e.kind == "run.start"] == ["owner"]


def test_a_final_answer_publishes_at_once_then_closes_the_ask_and_marks_the_message() -> None:
    story = routed()
    effects = story("say", "ask-1", doc=SAID, done=True)
    assert effects == [
        Effect("publish", {"post": "post-3"}),
        Effect("judge", {"question": "advice", "about": "post-3"}),
        Effect("rewrite", {"post": "post-3", "doc": SAID}),
    ]
    assert story.state["post-3"].channel == "C1"
    assert story.state["ask-1"].wait == until("post-3")
    assert story("run.ended", "run-2", outcome="ok") == []
    assert story.state["ask-1"].wait == until("post-3")
    effects = story("post.published", "post-3", ref="C1/2.0")
    assert effects == [
        Effect("react", {"ref": "C1/1.0", "emoji": "white_check_mark"}),
        Effect("react", {"ref": "C1/1.0", "emoji": "eyes", "remove": True}),
    ]
    assert not story.state["ask-1"].open
    assert story.state["post-3"].ref == "C1/2.0"
    assert not story.state["post-3"].open


def test_a_final_answer_that_never_publishes_reopens_its_ask_for_the_lane_owner() -> None:
    story = routed()
    story("say", "ask-1", doc=SAID, done=True)
    story("run.ended", "run-2", outcome="ok")
    story("judge.answered", "post-3", question="post")
    for _ in range(PUBLISH_TRIES):
        effects = story("deadline.fired", "post-3", deadline=story.state["post-3"].wait.deadline)
    assert story.state.defects == {"post.lost": 1}
    [turn] = [e.data for e in effects if e.kind == "run.start"]
    assert turn["role"] == "owner" and story.state["ask-1"].wait == until(turn["run"])


def test_a_decision_waits_on_the_owner_and_his_answer_redraws_the_post_and_wakes_the_lane() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("run.ended", "run-2", outcome="ok")
    assert story.state["dec-3"].wait.owner
    assert story.state["ask-1"].wait == until("dec-3")
    story("post.published", "post-3", ref="C1/2.0")
    effects = story("decision.answered", "dec-3", answer="a")
    assert story.kinds(effects) == ["publish", "run.start"]
    assert story.state["dec-3"].answer == "a"
    assert story.state["post-3"].ref == "C1/2.0"
    assert story("decision.answered", "dec-3", answer="b") == []


def test_a_check_back_time_wakes_the_lane_when_it_comes() -> None:
    story = routed()
    story("task", "ask-1", brief="look again", at=900.0)
    story("say", "ask-1", doc=SAID)
    story("judge.answered", "post-4", question="post", waits=False, breaks=[])
    story("post.published", "post-4", ref="C1/4.0")
    story("run.ended", "run-2", outcome="ok")
    effects = story("deadline.fired", "task-3", deadline=900.0)
    assert story.kinds(effects) == ["run.start"]
    assert story.state["task-3"].outcome == "due"


def test_a_check_back_on_a_closed_ask_settles_without_waking_its_lane() -> None:
    story = routed()
    story("task", "ask-1", brief="look again", at=900.0)
    story("say", "ask-1", doc=SAID, done=True)
    story("post.published", "post-4", ref="C1/4.0")
    story("run.ended", "run-2", outcome="ok")
    assert not story.state["ask-1"].open

    effects = story("deadline.fired", "task-3", deadline=900.0)
    task = story.state["task-3"]
    assert not task.open and task.wait is None and task.outcome == "due"
    assert effects == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert [r.id for r in story.state.of(Run) if r.lane == "lane-a"] == ["run-2"]


def test_a_run_whose_lease_lapses_is_lost_and_output_moves_the_lease() -> None:
    story = routed()
    story.at = 100.0
    story("run.alive", "run-2")
    assert story("deadline.fired", "run-2", deadline=RUN_LEASE) == []
    assert story.state["run-2"].open
    story("deadline.fired", "run-2", deadline=100.0 + RUN_LEASE)
    assert story.state["run-2"].outcome == "lost"


def test_a_legacy_draft_post_publishes_directly_when_its_deadline_fires() -> None:
    story = routed()
    draft = Post(
        id="post-99", wait=Wait(deadline=JUDGE_LEASE), about="ask-1", channel="C1", doc=SAID, at=0.0, draft=True
    )
    story.state = story.state.put(draft)
    effects = story("deadline.fired", "post-99", deadline=JUDGE_LEASE)
    assert effects == [Effect("publish", {"post": "post-99"})]
    assert not story.state["post-99"].draft and story.state["post-99"].tries == 2


def test_an_unpublished_post_is_retried_then_counted_lost() -> None:
    story = routed()
    story("say", "ask-1", doc=SAID)
    story("judge.answered", "post-3", question="post")
    for tries in range(1, PUBLISH_TRIES):
        deadline = story.state["post-3"].wait.deadline
        assert story.kinds(story("deadline.fired", "post-3", deadline=deadline)) == ["publish"]
        assert story.state["post-3"].tries == tries + 1
    story("deadline.fired", "post-3", deadline=story.state["post-3"].wait.deadline)
    assert not story.state["post-3"].open
    assert story.state.defects == {"post.lost": 1}


def test_an_event_the_reducer_cannot_handle_is_a_defect_and_changes_nothing_else() -> None:
    story = routed()
    before = story.state.subjects
    assert story.kinds(story("no.such.kind", "x")) == []
    assert story.kinds(story("say", "ask-404", doc=SAID)) == []
    assert {k: v for k, v in story.state.subjects.items() if not k.startswith("defect-")} == before
    assert story.state.defects == {"no.such.kind:KeyError": 1, "say:KeyError": 1}
    assert story.state.seq == 4


def test_a_ruling_is_recorded_closed_with_its_date() -> None:
    story = Story()
    story.at = 42.0
    story("ruling", "merging", words="tooling merges without me", source="ask-3, Dec 8 05:15 PT")
    ruling = story.state["ruling-1"]
    assert (ruling.words, ruling.scope, ruling.at, ruling.open) == ("tooling merges without me", "merging", 42.0, False)
    assert ruling.source == "ask-3, Dec 8 05:15 PT"


def test_a_message_delivered_twice_makes_one_ask() -> None:
    story = routed()
    before = story.state.subjects
    assert story("owner.said", "C1/1.0", text="ship it", channel="C1") == []
    assert story.state.subjects == before


def test_undo_reopens_the_decision_redraws_every_post_about_it_and_tells_the_lane() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("say", "dec-3", doc=SAID, to="U2")
    story("judge.answered", "post-4", question="post")
    story("run.ended", "run-2", outcome="ok")
    story("decision.answered", "dec-3", answer="a")
    effects = story("decision.undone", "dec-3")
    assert story.kinds(effects) == ["publish", "publish"]
    assert (story.state["dec-3"].wait.owner, story.state["dec-3"].answer) == (True, None)
    assert story.state["post-4"].to == "U2"
    lane = story.state["lane-a"]
    assert (lane.pending, story.state[lane.run].inbox) == ((), (8,))
    assert story("decision.undone", "dec-3") == []


def test_an_ask_carries_its_project_and_priorities_and_its_tasks_take_the_lane_rank() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="ship it")
    story(
        "judge.answered",
        "ask-1",
        question="route",
        lane="lane-prio",
        rank=1,
        project="billing",
        priorities=["lane-prio"],
    )
    story("task", "ask-1", brief="build it")
    ask = story.state["ask-1"]
    assert (ask.lane, ask.project, ask.priorities) == ("lane-prio", "billing", ("lane-prio",))
    assert story.state["task-3"].rank == 1


def test_run_output_records_what_the_run_is_doing() -> None:
    story = routed()
    story.at = 100.0
    story("run.alive", "run-2", progress="reading the diff")
    story.at = 160.0
    story("run.alive", "run-2")
    story("run.alive", "run-2", progress="reading the diff")
    story("run.alive", "run-2", offset=5, progress=None, dollars=0.1, tokens={}, context=10)
    assert (story.state["run-2"].progress, story.state["run-2"].stepped) == ("reading the diff", 100.0)
    story.at = 220.0
    story("run.alive", "run-2", progress="running the tests")
    assert (story.state["run-2"].progress, story.state["run-2"].stepped) == ("running the tests", 220.0)


def test_a_resumed_session_counts_only_its_own_turn() -> None:
    story = routed()
    story("run.ended", "run-2", outcome="ok", session="s1", dollars=0.2, tokens={"opus/output": 100})
    story("owner.said", "C1/2.0", text="and now?", channel="C1")
    story("judge.answered", "ask-4", question="route", lane="lane-a", channel="C1")
    story("run.ended", "run-5", outcome="ok", session="s1", dollars=0.25, tokens={"opus/output": 130})
    run = story.state["run-5"]
    assert (round(run.dollars, 6), run.tokens) == (0.05, {"opus/output": 30})


def test_a_resumed_session_that_fails_before_any_usage_books_nothing() -> None:
    story = routed()
    story("run.ended", "run-2", outcome="ok", session="s1", dollars=0.2, tokens={"opus/output": 100})
    story("owner.said", "C1/2.0", text="and now?", channel="C1")
    story("judge.answered", "ask-4", question="route", lane="lane-a", channel="C1")
    story("run.ended", "run-5", outcome="failed", session="s1", dollars=0, tokens={})
    run = story.state["run-5"]
    assert (run.dollars, run.tokens) == (0, {})


def test_a_decision_card_lands_at_channel_root_and_undo_posts_no_second_card() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    assert story.state["post-3"].to is None and story.state["post-3"].broadcast is False
    story("post.published", "post-3", ref="https://acme.slack.com/archives/C1/p1700000000000200")
    story("decision.answered", "dec-3", answer="a")
    story("decision.undone", "dec-3")
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Still open: {dec-3|which one}."}]})
    assert story.state["post-7"].to == thread
    story("judge.answered", "post-7", question="post")
    story(
        "post.published",
        "post-7",
        ref="https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1",
    )
    assert [p.id for p in story.state.of(Post) if p.about == "dec-3"] == ["post-3"]
    assert not story.state["post-3"].folded


def test_a_post_or_card_the_run_puts_apart_starts_its_own_thread() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="run the research", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED, apart=True)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Spike results are in."}]}, apart=True)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "On it."}]})
    assert [story.state[p].to for p in ("post-3", "post-4", "post-5")] == [None, None, thread]


def test_a_thread_reply_links_to_active_root_card_and_promotes_only_legacy_non_root_cards() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story("post.published", "post-3", ref="https://acme.slack.com/archives/C1/p1700000000000200")
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Still open: {dec-3|which one}."}]})
    story("judge.answered", "post-5", question="post")
    effects = story(
        "post.published",
        "post-5",
        ref="https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1",
    )
    assert effects == []
    assert not story.state["post-3"].folded and "post-5.dec-3" not in story.state.subjects

    for legacy_broadcast in (False, True):
        legacy = Story()
        legacy("owner.said", thread, text="ship it", channel="C1")
        legacy("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
        legacy("decide", "ask-1", doc=ASKED)
        legacy.state = legacy.state.put(replace(legacy.state["post-3"], to=thread, broadcast=legacy_broadcast))
        legacy(
            "post.published",
            "post-3",
            ref="https://acme.slack.com/archives/C1/p1700000000000200?thread_ts=1700000000.000100&cid=C1",
        )
        legacy("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Still open: {dec-3|which one}."}]})
        legacy("judge.answered", "post-5", question="post")
        promoted = legacy(
            "post.published",
            "post-5",
            ref="https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1",
        )
        assert promoted == [Effect("publish", {"post": "post-5.dec-3"})]
        assert not legacy.state["post-3"].folded
        assert (legacy.state["post-5.dec-3"].to, legacy.state["post-5.dec-3"].broadcast) == (None, False)
        confirmed = legacy("post.published", "post-5.dec-3", ref="https://acme.slack.com/archives/C1/p1700000000000400")
        assert confirmed == [Effect("publish", {"post": "post-3"}), Effect("publish", {"post": "post-5"})]
        assert legacy.state["post-3"].folded is True and legacy.state["post-3"].cover == "post-5.dec-3"


def test_replaying_a_pre_fix_log_with_duplicate_thread_cards_records_no_defect() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story("decide", "ask-1", doc=ASKED)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Open: {dec-3|first} and {dec-4|second}."}]})
    story("judge.answered", "post-5", question="post")
    story(
        "post.published",
        "post-5",
        ref="https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1",
    )
    assert "post-5.dec-3" not in story.state.subjects and "post-5.dec-4" not in story.state.subjects
    story(
        "post.published",
        "post-5.dec-3",
        ref="https://acme.slack.com/archives/C1/p1700000000000400?thread_ts=1700000000.000100&cid=C1",
    )
    story("deadline.fired", "post-5.dec-4", deadline=10.0)
    assert story.state.defects == {}
    story(
        "effect.failed",
        "post-5.dec-4",
        kind="publish",
        error="SlackError('invalid_blocks')",
        refused={"post": "post-5.dec-4"},
    )
    assert list(story.state.defects) == ["effect.failed:publish"]


def test_stopping_a_task_closes_it_and_emits_run_stop_only_for_its_live_runs() -> None:
    story = routed()
    story("owner.said", "C2/1.0", text="other", channel="C2")
    story("judge.answered", "ask-3", question="route", lane="lane-b", channel="C2")
    story("task", "ask-1", brief="rename it")
    story("task", "ask-1", brief="keep going")
    story("task", "ask-3", brief="other lane work")
    extra = Run(id="run-5b", wait=Wait(deadline=100.0), role="builder", about="task-5", lane="lane-a")
    done = Run(id="run-5old", wait=None, role="builder", about="task-5", lane="lane-a", outcome="unstarted")
    story.state = story.state.put(extra, done)

    effects = story("task.stopped", "task-5", run="run-2", why="owner undid rename")
    assert [e for e in effects if e.kind == "run.stop"] == [
        Effect("run.stop", {"run": "run-5"}),
        Effect("run.stop", {"run": "run-5b"}),
    ]
    task = story.state["task-5"]
    assert not task.open and task.wait is None and task.outcome == "stopped" and task.why == "owner undid rename"
    assert story.state["run-5"].wait == Wait(deadline=CHECK_LEASE) and story.state["run-5"].lapses == 1
    assert story.state["task-6"].open and story.state["run-6"].open
    assert story.state["task-7"].open and story.state["run-7"].open
    assert story("task.stopped", "task-5", run="run-2", why="again") == []


def test_a_stopped_task_that_had_not_started_never_starts() -> None:
    story = routed()
    active: list[str] = []
    for i in range(CAPS[2]):
        story("task", "ask-1", brief=f"work {i}")
        active.append(f"run-{story.state.seq}")
    assert "run.start" not in story.kinds(story("task", "ask-1", brief="queued work"))
    queued_task = f"task-{story.state.seq}"
    assert story.state[queued_task].open and not [r for r in story.state.of(Run) if r.about == queued_task]

    story("task", "ask-1", brief="still wanted")
    next_task = f"task-{story.state.seq}"

    effects = story("task.stopped", queued_task, run="run-2", why="no longer needed")
    assert [e for e in effects if e.kind == "run.stop"] == []
    assert not story.state[queued_task].open
    assert story.state[queued_task].outcome == "stopped" and story.state[queued_task].why == "no longer needed"

    freed = story("run.ended", active[0], outcome="ok")
    assert [e.data["about"] for e in freed if e.kind == "run.start"] == [next_task]
    assert not [r for r in story.state.of(Run) if r.about == queued_task]

    story("task", "ask-1", brief="check later", at=900.0)
    timed = f"task-{story.state.seq}"
    assert [e for e in story("task.stopped", timed, run="run-2", why="handled early") if e.kind == "run.stop"] == []
    story.at = 900.0
    assert story("deadline.fired", timed, deadline=900.0) == []
    assert story.state[timed].outcome == "stopped"


def test_late_run_events_after_task_stopped_keep_stopped_outcome_and_release_host() -> None:
    story = routed()
    story("task", "ask-1", brief="rename it")
    story("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    story("run.ended", "run-2", outcome="ok")
    story("decide", "ask-1", doc=ASKED)

    effects = story("task.stopped", "task-3", run="run-2", why="owner undid dec-6")
    assert [e for e in effects if e.kind == "run.stop"] == [Effect("run.stop", {"run": "run-3"})]
    assert story.state["lane-a"].run is None

    ended = story("run.ended", "run-3", outcome="unstarted")
    assert story.state["task-3"].outcome == "stopped" and story.state["task-3"].why == "owner undid dec-6"
    assert story.state["lane-a"].run is None
    assert [e for e in ended if e.kind == "run.start"] == []
    assert Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"}) in ended

    story("task", "ask-1", brief="early stop")
    tid, rid = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("task.stopped", tid, run="run-2", why="changed mind")
    assert story("run.held", rid, run=rid, role="builder", about=tid, lane="lane-a") == []
    assert story.state[rid].held is None
    late = story("run.started", rid, host="m-2", workspace="w-2", stream="/s/late.jsonl", pid=8)
    assert late == [Effect("run.stop", {"run": rid})]
    assert story.state[rid].stream == "/s/late.jsonl"


def test_replacing_a_decision_keeps_its_id_updates_its_doc_and_redraws_in_place() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("post.published", "post-3", ref="C1/2.0", drawn="old")
    updated = {
        "title": "Corrected?",
        "blocks": [
            {"kind": "text", "text": "Fixed numbers: 3 and 4."},
            {"kind": "options", "options": [{"label": "a"}, {"label": "b"}]},
        ],
    }

    effects = story("decide", "ask-1", doc=updated, replaces="dec-3")
    assert effects == [Effect("publish", {"post": "post-3"})]
    assert [d.id for d in story.state.of(Decision)] == ["dec-3"]
    assert [p.id for p in story.state.of(Post)] == ["post-3"]
    assert [p.id for p in story.state.of(Page) if p.about.startswith("dec-")] == ["page-dec-3"]
    assert story.state["dec-3"].doc["title"] == "Corrected?"
    assert story.state["post-3"].doc["title"] == "Corrected?" and story.state["post-3"].ref == "C1/2.0"
    assert story.state["page-dec-3"].title == "Corrected?"
    assert story.state["dec-3"].doc["blocks"] == updated["blocks"]
    assert story.state["post-3"].doc["blocks"] == updated["blocks"]

    story("decide", "lane-a", doc=ASKED)
    story("post.published", "post-6", ref="C1/6.0")
    assert story("decide", "lane-a", doc=updated, replaces="dec-6") == [Effect("publish", {"post": "post-6"})]
    assert story.state["dec-6"].doc["title"] == "Corrected?" and story.state["page-dec-6"].title == "Corrected?"
    assert story.state.defects == {}


def test_replacing_a_refused_decision_card_republishes_it_and_lets_his_tap_answer() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("effect.failed", "3.0", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": "post-3"})
    assert story.state["dec-3"].open and not story.state["post-3"].open
    assert pages.rejected(story.state, story.state["dec-3"])

    updated = {
        "title": "Fixed card?",
        "blocks": [
            {"kind": "text", "text": "Shortened to fit Slack."},
            {"kind": "options", "options": [{"label": "a"}, {"label": "b"}]},
        ],
    }
    effects = story("decide", "ask-1", doc=updated, replaces="dec-3")
    assert effects == [Effect("publish", {"post": "post-3"})]
    assert story.state["dec-3"].open and story.state["post-3"].open
    assert not pages.rejected(story.state, story.state["dec-3"])

    story("post.published", "post-3", ref="C1/9.0", drawn="new")
    assert not pages.rejected(story.state, story.state["dec-3"])
    story("decision.answered", "dec-3", answer="a")
    assert not story.state["dec-3"].open and story.state["dec-3"].answer == "a"
    assert story.state["dec-3"].closed is None
    assert story.state.defects == {"effect.failed:publish": 1}


def test_replacing_an_answered_closed_non_decision_or_foreign_decision_is_refused() -> None:
    story = routed()
    story("owner.said", "C2/1.0", text="other", channel="C2")
    story("judge.answered", "ask-3", question="route", lane="lane-b", channel="C2")
    story("decide", "ask-1", doc=ASKED)
    story("decide", "lane-a", doc=ASKED)
    story("decide", "ask-1", doc=ASKED)
    story("decision.answered", "dec-7", answer="a")
    story("decide", "ask-1", doc=ASKED)
    story("say", "ask-1", doc=SAID, withdraws="dec-9")
    story.state = story.state.put(
        Approval(id="o/r#1@abc", wait=OWNER, ask="ask-1", lane="lane-a", doc=ASKED, change="o/r#1")
    )
    updated = {**ASKED, "title": "Corrected?"}

    def check(subject: str, target: str) -> str | None:
        request = {"kind": "decide", "subject": subject, "data": {"doc": updated, "replaces": target}}
        return refusal(story.state, request)

    assert check("ask-1", "dec-5") is None
    assert check("lane-a", "dec-6") is None
    assert check("ask-1", "dec-6") is None
    assert check("ask-1", "dec-7") == "dec-7 is already answered"
    assert check("ask-1", "dec-9") == "dec-9 is already closed"
    assert check("ask-3", "dec-5") == "dec-5 belongs to ask-1, not ask-3"
    assert check("lane-a", "dec-5") == "dec-5 belongs to ask-1, not lane-a"
    assert check("lane-b", "dec-6") == "dec-6 belongs to lane-a, not lane-b"
    assert check("ask-3", "dec-6") == "dec-6 belongs to lane-a, not ask-3"
    assert check("ask-1", "dec-999") == "dec-999 is not a decision"
    assert check("ask-1", "ask-1") == "ask-1 is not a decision"
    assert check("ask-1", "o/r#1@abc") == "o/r#1@abc is not a replaceable decision"

    before_doc = story.state["dec-5"].doc
    assert story("decide", "ask-3", doc=updated, replaces="dec-5") == []
    assert story.state["dec-5"].doc == before_doc
    assert story.state.defects == {"decide:PermissionError": 1}


def test_a_timed_checkback_is_judged_and_a_redundant_one_is_kept_with_a_note_to_the_lane() -> None:
    story = routed()
    effects = story("task", "ask-1", brief="Check whether PR #4 merged", at=900.0)
    assert effects == [
        Effect("judge", {"question": "checkback_note", "about": "task-3"}),
        Effect("title", {"about": "task-3", "text": "Check whether PR #4 merged"}),
    ]
    story("run.ended", "run-2", outcome="ok")
    story("budget.configured", BUDGET, **DEFAULT)
    note = "task-3's check-back: a pull request's merge, CI or review already wakes you, so it may not be needed"
    assert story("judge.answered", "task-3", question="checkback_note", note=note) == []
    assert story.state["task-3"].open and story.state["task-3"].wait == Wait(deadline=900.0)
    assert story.state["lane-a"].run is None and story.state["lane-a"].held == (story.state.seq,)


def test_a_checkback_the_judge_keeps_quietly_leaves_the_lane_untouched() -> None:
    story = routed()
    story("task", "ask-1", brief="Check whether yasyf/cc-slack#541 merged", at=900.0)
    story("run.ended", "run-2", outcome="ok")
    assert story("judge.answered", "task-3", question="checkback_note", note=None) == []
    assert story.state["task-3"].open and story.state["lane-a"].held == ()


def test_a_redundant_checkback_answer_logged_before_judging_stopped_still_folds_as_it_did() -> None:
    story = routed()
    story("task", "ask-1", brief="Check whether PR #4 merged", at=900.0)
    story("say", "ask-1", doc=SAID)
    story("post.published", "post-4", ref="C1/4.0")
    story("run.ended", "run-2", outcome="ok")
    assert story.state["lane-a"].run is None

    answered = story("judge.answered", "task-3", question="checkback", redundant=True)
    rule = (
        "A pull request wakes you when it merges, closes, goes red or gets a review, so this check-back is not needed."
    )
    task = story.state["task-3"]
    assert not task.open and task.wait is None and task.outcome == "stopped" and task.why == rule
    assert "run.start" in story.kinds(answered) and story.state["lane-a"].run is not None


def test_a_reminder_kept_by_the_judge_stays_timed_and_a_late_answer_for_a_stopped_task_does_nothing() -> None:
    story = routed()
    story("task", "ask-1", brief="Remind him at 4pm as he asked", at=900.0)
    story("say", "ask-1", doc=SAID)
    story("judge.answered", "post-4", question="post", waits=False, breaks=[])
    story("post.published", "post-4", ref="C1/4.0")
    story("run.ended", "run-2", outcome="ok")

    assert story("judge.answered", "task-3", question="checkback", redundant=False) == []
    assert story.state["task-3"].open and story.state["task-3"].wait == Wait(deadline=900.0)
    assert story.state["task-3"].outcome is None and story.state["lane-a"].run is None

    story("task.stopped", "task-3", run="run-2", why="handled early")
    before = dict(story.state.subjects)
    assert story("judge.answered", "task-3", question="checkback", redundant=True) == []
    assert dict(story.state.subjects) == before
    assert story.state["task-3"].outcome == "stopped" and story.state["task-3"].why == "handled early"


def test_lane_card_opens_an_ask_when_marked_and_replays_without_one() -> None:
    story = Story()
    story("lane.configured", "lane-a", model="fable")
    effects = story("decide", "lane-a", doc=ASKED, opens=True)
    assert effects == [
        Effect("publish", {"post": "post-2"}),
        Effect("judge", {"question": "advice", "about": "post-2"}),
        Effect("title", {"about": "ask-2", "text": "Which?"}),
    ]
    assert story.state["dec-2"].ask == "ask-2"
    ask = story.state["ask-2"]
    assert isinstance(ask, Ask) and (ask.lane, ask.words, ask.source, ask.wait) == ("lane-a", "Which?", "ask-2", OWNER)

    answered = story("decision.answered", "dec-2", answer="a")
    assert "run.start" in story.kinds(answered)
    owner = story.state["run-3"]
    assert isinstance(owner, Run) and owner.role == "owner" and owner.asks == frozenset({"ask-2"})

    story("decide", "lane-a", doc=ASKED)
    assert story.state["dec-4"].ask is None and "ask-4" not in story.state.subjects

    updated = {**ASKED, "title": "Corrected?"}
    story("decide", "lane-a", doc=updated, replaces="dec-4", opens=True)
    assert "ask-5" not in story.state.subjects and story.state["dec-4"].ask is None


def test_titleless_change_lane_card_derives_its_opened_ask_words_from_the_change() -> None:
    story = Story()
    story("lane.configured", "lane-a", model="fable")
    pr = Change(
        id="o/r#7",
        wait=OWNER,
        repo="o/r",
        number=7,
        ask="ask-0",
        lane="lane-a",
        head="1" * 40,
        active=0.0,
        title="fix: the flake",
    )
    story.state = story.state.put(pr)
    options = {"kind": "options", "options": [{"label": "Merge"}, {"label": "Hold"}]}
    card = {"blocks": [{"kind": "change", "change": "o/r#7"}, options]}
    effects = story("decide", "lane-a", doc=card, opens=True)
    assert story.kinds(effects) == ["publish", "judge", "title"]
    assert story.state["dec-2"].ask == "ask-2"
    ask = story.state["ask-2"]
    assert (ask.lane, ask.words, ask.source, ask.wait) == ("lane-a", "the flake", "ask-2", OWNER)
    story("decide", "lane-a", doc=card)
    assert story.state["dec-3"].ask is None and "ask-3" not in story.state.subjects
    assert story.state.defects == {}


def test_lane_card_with_opened_ask_can_be_replaced_through_its_lane_or_ask() -> None:
    story = routed()
    story("owner.said", "C2/1.0", text="other", channel="C2")
    story("judge.answered", "ask-3", question="route", lane="lane-b", channel="C2")
    story("decide", "lane-a", doc=ASKED, opens=True)
    story("post.published", "post-5", ref="C1/5.0")
    story("decide", "ask-5", doc=ASKED)
    updated = {**ASKED, "title": "Updated?"}
    again = {**ASKED, "title": "Updated again?"}

    def check(subject: str, target: str) -> str | None:
        request = {"kind": "decide", "subject": subject, "data": {"doc": updated, "replaces": target}}
        return refusal(story.state, request)

    assert check("lane-a", "dec-5") is None
    assert check("ask-5", "dec-5") is None
    assert check("lane-b", "dec-5") == "dec-5 belongs to ask-5, not lane-b"
    assert check("ask-1", "dec-5") == "dec-5 belongs to ask-5, not ask-1"
    assert check("lane-a", "dec-7") == "dec-7 belongs to ask-5, not lane-a"

    assert story("decide", "lane-a", doc=updated, replaces="dec-5") == [Effect("publish", {"post": "post-5"})]
    assert story.state["dec-5"].doc["title"] == "Updated?" and story.state["dec-5"].ask == "ask-5"
    assert story("decide", "ask-5", doc=again, replaces="dec-5") == [Effect("publish", {"post": "post-5"})]
    assert story.state["dec-5"].doc["title"] == "Updated again?" and story.state["dec-5"].ask == "ask-5"
    assert story.state.defects == {}


def test_a_tap_during_a_live_turn_reaches_that_turn_and_an_unread_one_wakes_the_next() -> None:
    story = routed()
    story("run.started", "run-2", stream="/s/2.jsonl", pid=7)
    story("decide", "ask-1", doc=ASKED)
    story("post.published", "post-4", ref="C1/4.0")
    tapped = story("decision.answered", "dec-4", answer="a")
    assert "run.start" not in story.kinds(tapped)
    run, lane = story.state["run-2"], story.state["lane-a"]
    assert (run.inbox, 6 in run.wakes, lane.pending) == ((6,), True, ())
    ended = story("run.ended", "run-2", outcome="ok")
    assert "run.start" in story.kinds(ended)


def test_quiet_option_tap_redraws_without_waking_and_normal_tap_still_wakes() -> None:
    quiet_doc = {
        "title": "Start now?",
        "blocks": [{"kind": "options", "options": [{"label": "Go"}, {"label": "Typing below", "quiet": True}]}],
    }
    story = Story()
    story("lane.configured", "lane-a", model="fable")
    story("decide", "lane-a", doc=quiet_doc, opens=True)
    story("post.published", "post-2", ref="C1/2.0")
    effects = story("decision.answered", "dec-2", answer="Typing below")
    assert story.kinds(effects) == ["publish"]
    assert story.state["lane-a"].pending == () and story.state["lane-a"].run is None
    assert not story.state["dec-2"].open and not story.state["ask-2"].open

    story_busy = routed()
    story_busy("task", "ask-1", brief="still running")
    story_busy("decide", "ask-1", doc=quiet_doc)
    story_busy("post.published", "post-4", ref="C1/4.0")
    story_busy("run.ended", "run-2", outcome="ok")
    busy_effects = story_busy("decision.answered", "dec-4", answer="Typing below")
    assert "run.start" not in story_busy.kinds(busy_effects)
    assert story_busy.state["ask-1"].open

    story_loud = Story()
    story_loud("lane.configured", "lane-a", model="fable")
    story_loud("decide", "lane-a", doc=quiet_doc, opens=True)
    loud_effects = story_loud("decision.answered", "dec-2", answer="Go")
    assert "run.start" in story_loud.kinds(loud_effects)


def test_batched_tasks_wake_owner_only_on_last_ok_or_any_failure() -> None:
    story = routed()
    story("task", "ask-1", brief="first", role="research", needs={"batch": True})
    story("task", "ask-1", brief="second", role="research", needs={"batch": True})
    story("run.ended", "run-2", outcome="ok")
    mid = story("run.ended", "run-3", outcome="ok")
    assert "run.start" not in story.kinds(mid)
    assert story.state["lane-a"].run is None and story.state["ask-1"].open
    end = story("run.ended", "run-4", outcome="ok")
    assert "run.start" in story.kinds(end)

    fail_story = routed()
    fail_story("task", "ask-1", brief="first", role="research", needs={"batch": True})
    fail_story("task", "ask-1", brief="second", role="research", needs={"batch": True})
    fail_story("run.ended", "run-2", outcome="ok")
    failed = fail_story("run.ended", "run-3", outcome="error")
    assert "run.start" in fail_story.kinds(failed)


def test_lane_asked_opens_an_ask_and_wakes_the_lane() -> None:
    story = Story()
    story("lane.configured", "lane-a", model="opus")
    effects = story("lane.asked", "lane-a", text="Kick off the drive")
    assert "run.start" in story.kinds(effects)
    ask = story.state["ask-2"]
    assert (ask.words, ask.source, ask.lane, ask.open) == ("Kick off the drive", "ask-2", "lane-a", True)


def test_held_events_ride_next_owner_wake(tmp_path: Path) -> None:
    log, state = Log(tmp_path / "curated.db"), State()
    quiet_doc = {"blocks": [{"kind": "options", "options": [{"label": "Keep waiting", "quiet": True}]}]}
    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a"}),
        ("task", "ask-2", {"brief": "first", "role": "research", "needs": {"batch": True}}),
        ("task", "ask-2", {"brief": "second", "role": "research", "needs": {"batch": True}}),
        ("decide", "ask-2", {"doc": quiet_doc}),
        ("run.ended", "run-3", {"outcome": "ok"}),
        ("run.ended", "run-4", {"outcome": "ok"}),
        ("decision.answered", "dec-6", {"answer": "Keep waiting"}),
    ):
        state, _ = log.append(state, 1.0, kind, subject, data)
    assert state["lane-a"].held == (8, 9) and state["lane-a"].run is None
    replayed = log.replay()
    assert replayed["lane-a"].held == (8, 9) and replayed.defects == {}
    state, outbox = log.append(state, 2.0, "run.ended", "run-5", {"outcome": "ok"})
    [turn] = [effect for _, effect in outbox if effect.kind == "run.start"]
    assert turn.data["events"] == [8, 9, 10] and state["lane-a"].held == ()


def test_lane_configured_brief_and_fresh_sets_curated_only_on_fresh() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story.at = 10.0
    story("lane.configured", "lane-a", brief="First")
    assert (story.state["lane-a"].brief, story.state["lane-a"].curated) == ("First", 0.0)
    story.at = 20.0
    story("lane.configured", "lane-a", brief="Second", fresh=True)
    assert (story.state["lane-a"].brief, story.state["lane-a"].curated) == ("Second", 20.0)
    story.at = 30.0
    story("lane.configured", "lane-a", brief="Third")
    assert (story.state["lane-a"].brief, story.state["lane-a"].curated) == ("Third", 20.0)
    story.at = 40.0
    story("lane.configured", "lane-b", brief="Fresh new", fresh=True)
    assert (story.state["lane-b"].brief, story.state["lane-b"].curated) == ("Fresh new", 40.0)
    story("lane.asked", "lane-a", text="Go")
    story("run.alive", "run-6", offset=5, context=12000)
    assert story.state["run-6"].context == 12000
    story("run.ended", "run-6", outcome="ok", context=24000)
    assert story.state["run-6"].context == 24000


def test_child_spawn_routing_wait_and_close_paths() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-root", channel="C1", context="o/docs:context/p")
    story("owner.said", "https://acme.slack.com/archives/C1/p1", text="run drive", channel="C1")
    story("judge.answered", "ask-3", question="route", lane="lane-root", channel="C1")
    story("lane.asked", "lane-child", text="own storage", parent="ask-3", **{"from": "ask-3"})
    child = story.state["lane-child"]
    assert (child.parent, child.channel, child.context) == ("lane-root", "C1", "o/docs:context/p")
    assert (story.state["ask-5"].parent, story.state["ask-5"].words, story.state["ask-5"].brief) == (
        "ask-3",
        "run drive",
        "own storage",
    )

    story("run.ended", "run-4", outcome="ok")
    assert story.state["ask-3"].wait == until("ask-5")
    story("owner.said", "https://acme.slack.com/archives/C1/p2", text="ping", channel="C1")
    story("judge.answered", "ask-7", question="route", lane="lane-root", channel="C1")
    story("say", "ask-7", doc={"blocks": [{"kind": "text", "text": "ack"}]}, done=True)
    story("judge.answered", "post-9", question="post")
    story("post.published", "post-9", ref="https://acme.slack.com/archives/C1/p9")
    story("run.ended", "run-8", outcome="ok")
    assert story.state["ask-3"].wait == until("ask-5") and story.state.defects == {}

    story("task", "ask-5", brief="check storage", role="research")
    story("run.ended", "run-5", outcome="ok")
    story("run.ended", "run-13", outcome="ok")
    assert story.state["lane-root"].pending == () and story.state["lane-root"].held == ()
    assert story.state["lane-root"].run is None and story.state["lane-child"].run == "run-15"

    story("say", "ask-5", doc={"blocks": [{"kind": "text", "text": "Storage update."}]})
    story("judge.answered", "post-16", question="post")
    story("post.published", "post-16", ref="https://acme.slack.com/archives/C1/p1700000000000500")
    story("decide", "ask-5", doc=ASKED)
    story("run.ended", "run-15", outcome="ok")
    reply_url = "https://acme.slack.com/archives/C1/p1700000000000600?thread_ts=1700000000.000500&cid=C1"
    story("owner.said", reply_url, text="looks good", channel="C1", thread="1700000000.000500")
    assert story.state["ask-21"].lane == "lane-child"
    story("decision.answered", "dec-19", answer="a")
    assert story.state["lane-root"].pending == () and story.state["lane-root"].held == ()
    assert story.state["lane-root"].run is None

    story("say", "ask-21", doc={"blocks": [{"kind": "text", "text": "Glad it reads well."}]}, done=True)
    story("judge.answered", "post-23", question="post")
    story("post.published", "post-23", ref="https://acme.slack.com/archives/C1/p24")
    story("say", "ask-5", doc={"blocks": [{"kind": "text", "text": "Storage done."}]}, done=True)
    story("judge.answered", "post-26", question="post")
    done_effects = story("post.published", "post-26", ref="https://acme.slack.com/archives/C1/p25")
    assert not story.state["ask-5"].open
    assert any(e.kind == "run.start" and e.data["lane"] == "lane-root" for e in done_effects)
    assert story.state["ask-3"].wait == until(story.state["lane-root"].run)

    story("lane.asked", "lane-child-2", text="own cache", parent="ask-3")
    story("run.ended", story.state["lane-root"].run, outcome="ok")
    assert story.state["ask-3"].wait == until("ask-29")
    drop_opts = [{"kind": "options", "options": [{"label": "Drop it", "quiet": True}]}]
    story("decide", "ask-29", doc={"title": "Drop cache?", "blocks": drop_opts})
    drop_card = next(d for d in story.state.live(Decision) if d.ask == "ask-29")
    story("run.ended", story.state["lane-child-2"].run, outcome="ok")
    drop_effects = story("decision.answered", drop_card.id, answer="Drop it")
    assert not story.state["ask-29"].open
    assert any(e.kind == "run.start" and e.data["lane"] == "lane-root" for e in drop_effects)
    assert story.state["ask-3"].wait == until(story.state["lane-root"].run)


def test_ask_parent_and_forward_to_parent() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-root", channel="C1")
    story("lane.asked", "lane-root", text="Run drive")
    story("lane.asked", "lane-child", text="Own storage", parent="ask-3")
    story("run.ended", "run-3", outcome="ok")
    assert story.state["ask-3"].wait == until("ask-4")

    asked_eff = story("task", "ask-4", brief="Can we drop legacy table?", role="parent")
    asked = [e for e in asked_eff if e.kind == "run.start"]
    assert [(e.data["role"], e.data["lane"], e.data["events"]) for e in asked] == [("owner", "lane-root", [6])]
    assert story.state["task-6"].open and story.state["task-6"].wait == until("lane-root")
    story("run.ended", "run-4", outcome="ok")
    assert story.state["ask-4"].wait == until("task-6")

    story("run.ended", "run-6", outcome="ok")
    fyi_eff = story("task", "ask-4", brief="PR is up", role="parent", needs={"fyi": True, "ref": "o/r#1"})
    assert not story.state["task-9"].open and story.state["task-9"].outcome == "forwarded"
    assert [(e.data["lane"], e.data["events"]) for e in fyi_eff if e.kind == "run.start"] == [("lane-root", [9])]
    assert story.state["ask-4"].open

    story("run.ended", "run-9", outcome="ok")
    done_needs = {"fyi": True, "ref": "ask-4", "done": True}
    done_eff = story("task", "ask-4", brief="Storage settled", role="parent", needs=done_needs)
    assert not story.state["task-11"].open and story.state["task-11"].outcome == "forwarded"
    assert not story.state["ask-4"].open
    assert [(e.data["lane"], e.data["events"]) for e in done_eff if e.kind == "run.start"] == [("lane-root", [11])]
    assert story.state["ask-3"].wait == until(story.state["lane-root"].run)


def test_reply_answers_parent_task_and_wakes_child_even_when_other_work_is_open() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-root", channel="C1")
    story("lane.asked", "lane-root", text="Run drive")
    story("lane.asked", "lane-child", text="Own storage", parent="ask-3")
    story("task", "ask-4", brief="still running", role="research")
    story("task", "ask-4", brief="Drop legacy?", role="parent")
    story("run.ended", "run-4", outcome="ok")
    assert story.state["lane-child"].run is None and story.state["task-5"].open

    replied = [e for e in story("task.stopped", "task-6", why="Keep it") if e.kind == "run.start"]
    assert not story.state["task-6"].open and story.state["task-6"].outcome == "answered"
    assert story.state["task-6"].why == "Keep it"
    assert [(e.data["lane"], e.data["events"]) for e in replied] == [("lane-child", [8])]
    assert story.state["task-5"].open


def test_late_merge_on_finished_child_change_wakes_child() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-root", channel="C1")
    story("lane.asked", "lane-root", text="Run drive")
    story("lane.asked", "lane-child", text="Own PR", parent="ask-3")
    story("task", "ask-4", brief="open PR")
    story("run.ended", "run-3", outcome="ok")
    story("run.ended", "run-4", outcome="ok")
    story("change.reported", "o/r#7", run="run-5", head="1" * 40)
    story("run.ended", "run-5", outcome="ok")
    done_needs = {"fyi": True, "ref": "o/r#7", "done": True}
    story("task", "ask-4", brief="PR handed off", role="parent", needs=done_needs)
    story("run.ended", story.state["lane-child"].run, outcome="ok")
    story("task", "ask-3", brief="other root work", role="research")
    story("run.ended", story.state["lane-root"].run, outcome="ok")
    assert story.state["lane-child"].run is None and story.state["lane-root"].run is None

    merged = story(
        "github",
        "o/r",
        guid="g1",
        event="pull_request",
        action="closed",
        state="merged",
        numbers=[7],
        head="1" * 40,
        title="fix",
        body="",
        base="main",
        branch="fix",
    )
    assert not story.state["o/r#7"].open
    assert story.state["lane-root"].run is None and story.state["lane-root"].pending == ()
    assert any(e.kind == "run.start" and e.data["lane"] == "lane-child" for e in merged)

    child_run = story.state["lane-child"].run
    forwarded = story(
        "task",
        "ask-4",
        run=child_run,
        brief="PR #7 merged",
        role="parent",
        needs={"fyi": True, "ref": "o/r#7"},
    )
    assert any(e.kind == "run.start" and e.data["lane"] == "lane-root" for e in forwarded)


def said(text: str) -> dict[str, Any]:
    return {"blocks": [{"kind": "text", "text": text}]}


def test_a_lost_builder_run_is_recorded_against_its_host_and_relaunched_once_knowing_it_then_wakes_the_lane() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", "C1/1.0", text="spike it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("task", "ask-2", brief="Spike the reads")
    story("run.ended", "run-3", outcome="ok")
    story("run.started", "run-4", host="m-1", workspace="w-1", stream="/s/4.jsonl", pid=7)
    relaunched = story("run.ended", "run-4", outcome="lost")
    assert [(e.data["role"], e.data["about"]) for e in relaunched if e.kind == "run.start"] == [("builder", "task-4")]
    assert story.state["task-4"].open and story.state["lane-a"].run is None
    assert story.state.defects["host.lost:remote"] == 1
    assert [r["run"] for r in projection(story.state, "task-4")["earlier_runs"]] == ["run-4"]
    [again] = [r for r in story.state.live(Run) if r.about == "task-4"]
    story("run.started", again.id, host="m-2", workspace="w-2", stream="/s/again.jsonl", pid=8)
    woken = story("run.ended", again.id, outcome="lost")
    assert story.state["task-4"].outcome == "lost"
    assert [e.data["role"] for e in woken if e.kind == "run.start" and e.data["lane"] != META] == ["owner"]


def test_lane_wait_owner_only_on_open_decisions_and_deviations_never_become_owner_waits() -> None:
    from cc_unichat import pages

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1", context="o/docs:context/p")
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-3", question="route", lane="lane-a", channel="C1")
    story("task", "ask-3", brief="build it", role="builder")
    story("judge.answered", f"post-{story.state.seq}", question="post")
    story("say", "ask-3", doc=said("Building it now."))
    story("judge.answered", f"post-{story.state.seq}", question="post")
    story("post.published", f"post-{story.state.seq - 1}", ref="https://acme.slack.com/archives/C1/p5")
    story("run.ended", "run-4", outcome="ok")
    assert story.state["lane-a"].wait is not None and not story.state["lane-a"].wait.owner

    story("run.ended", next(r.id for r in story.state.live(Run) if r.role == "builder"), outcome="ok")
    turn = story.state["lane-a"].run
    story("decide", "ask-3", doc=ASKED)
    dec_id = f"dec-{story.state.seq}"
    story("judge.answered", f"post-{story.state.seq}", question="post")
    story("post.published", f"post-{story.state.seq - 1}", ref="https://acme.slack.com/archives/C1/p9")
    story("run.ended", turn, outcome="ok")
    assert story.state["lane-a"].wait is not None and story.state["lane-a"].wait.owner
    assert dec_id in story.state["lane-a"].wait.until

    story("decision.answered", dec_id, answer="a")
    story("post.published", f"post-{dec_id.split('-')[1]}", ref="https://acme.slack.com/archives/C1/p9")
    turn = story.state["lane-a"].run
    story("say", "ask-3", doc=said("Done."), done=True)
    done_post = f"post-{story.state.seq}"
    story("judge.answered", done_post, question="post")
    story("post.published", done_post, ref="https://acme.slack.com/archives/C1/p12")
    story("run.ended", turn, outcome="ok")
    assert not story.state["ask-3"].open and story.state["lane-a"].wait is None

    dev = {
        "id": "p/DV-lane-a-01",
        "project": "p",
        "kind": "deviation",
        "path": "context/p/lanes/lane-a/DV-lane-a-01.md",
        "title": "Bypass check",
        "status": "open",
        "cites": ["CH01:AC1"],
        "lane": "lane-a",
    }
    story("context.indexed", "o/docs", commit="c1", records=[dev])
    assert story.state["p/DV-lane-a-01"].wait == until("lane-a")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert story.state["lane-a"].wait is None
    assert story.state["p/DV-lane-a-01"].wait is None
    assert pages.shown(story.state, "p/DV-lane-a-01", {}, {})["status"] == "working"


def test_posts_for_a_reply_ask_answer_in_his_thread_then_start_and_follow_their_own_thread() -> None:
    root_url = "https://acme.slack.com/archives/C1/p1700000000000100"
    reply_url = "https://acme.slack.com/archives/C1/p1700000000000200?thread_ts=1700000000.000100&cid=C1"
    ack_url = "https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1"
    drive_root = "https://acme.slack.com/archives/C1/p1700000000000400"
    explicit_url = "https://acme.slack.com/archives/C1/p1700000000000999"

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel="C1", context="o/docs:context/store-v2")
    story("lane.asked", "store-v2", text="Production store databases are mostly tiny and idle")
    first_ask = f"ask-{story.state.seq}"
    story("say", first_ask, doc=said("Production store databases are mostly tiny and idle."))
    root_post = f"post-{story.state.seq}"
    story("judge.answered", root_post, question="post")
    story("post.published", root_post, ref=root_url)
    assert story.state[root_post].to is None

    story(
        "owner.said",
        reply_url,
        text="finish doing all this research from scratch",
        channel="C1",
        thread="1700000000.000100",
    )
    drive_ask = f"ask-{story.state.seq}"
    assert story.state[drive_ask].lane == "store-v2"

    story("task", drive_ask, brief="Run the tooling research", role="research")
    task_draft = f"post-{story.state.seq}"
    story("judge.answered", task_draft, question="post")

    story("say", drive_ask, doc=said("Starting the tooling research from scratch."))
    ack_post = f"post-{story.state.seq}"
    assert story.state[ack_post].to == reply_url
    story("judge.answered", ack_post, question="post")
    story("post.published", ack_post, ref=ack_url)

    story("say", drive_ask, doc=said("Five spikes running."))
    status_root = f"post-{story.state.seq}"
    assert story.state[status_root].to is None
    story("judge.answered", status_root, question="post")
    story("post.published", status_root, ref=drive_root)

    story("say", drive_ask, doc=said("Three spikes done."))
    status_next = f"post-{story.state.seq}"
    assert story.state[status_next].to is None

    story("decide", drive_ask, doc=ASKED)
    dec_post = f"post-{story.state.seq}"
    assert story.state[dec_post].to is None and story.state[dec_post].broadcast is False

    story("page", drive_ask, title="Research summary", blocks=[{"kind": "text", "text": "Summary."}])
    page_id = f"page-{story.state.seq}"
    story("judge.answered", page_id, question="page", waits=False, breaks=[], contradicts=[])
    [page_post] = [p for p in story.state.of(Post) if p.about == page_id]
    assert page_post.to is None

    story("say", drive_ask, doc=said("Linking back."), to=root_post)
    back_post = f"post-{story.state.seq}"
    assert story.state[back_post].to == root_url

    story("say", drive_ask, doc=said("Separate note."), apart=True)
    assert story.state[f"post-{story.state.seq}"].to is None

    reply2 = "https://acme.slack.com/archives/C1/p1700000000000500?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", reply2, text="check benchmarks too", channel="C1", thread="1700000000.000100")
    ask2 = f"ask-{story.state.seq}"
    story("say", ask2, doc=said("Put it here."), to=explicit_url)
    assert story.state[f"post-{story.state.seq}"].to == explicit_url

    reply3 = "https://acme.slack.com/archives/C1/p1700000000000600?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", reply3, text="rethink storage", channel="C1", thread="1700000000.000100")
    ask3 = f"ask-{story.state.seq}"
    story("say", ask3, doc=said("Looking into storage."))
    p3 = f"post-{story.state.seq}"
    story("judge.answered", p3, question="post")
    story("post.published", p3, ref="https://acme.slack.com/archives/C1/p1700000000000650?thread_ts=1700000000.000100")
    story("decide", ask3, doc=ASKED)
    dec3, dec3_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert story.state[dec3_post].to is None
    story("judge.answered", dec3_post, question="post")
    dec3_ref = "https://acme.slack.com/archives/C1/p1700000000000700"
    story("post.published", dec3_post, ref=dec3_ref)
    story("say", dec3, doc=said("Extra detail on the storage choice."))
    assert story.state[f"post-{story.state.seq}"].to == dec3_ref


def test_legacy_card_keeps_parents_thread() -> None:
    root_url = "https://acme.slack.com/archives/C1/p1700000000000100"
    reply_url = "https://acme.slack.com/archives/C1/p1700000000000200?thread_ts=1700000000.000100&cid=C1"
    other_root = "https://acme.slack.com/archives/C1/p1700000000000900"
    top_parent_url = "https://acme.slack.com/archives/C1/p1700000000000970"

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel="C1")
    story("lane.asked", "store-v2", text="store sizes")
    ask_sizes = f"ask-{story.state.seq}"
    story("say", ask_sizes, doc=said("store sizes."))
    p_sizes = f"post-{story.state.seq}"
    story("judge.answered", p_sizes, question="post")
    story("post.published", p_sizes, ref=root_url)

    story("lane.asked", "store-v2", text="Other track")
    ask_other = f"ask-{story.state.seq}"
    story("say", ask_other, doc=said("Other track root."))
    p_other = f"post-{story.state.seq}"
    story("judge.answered", p_other, question="post")
    story("post.published", p_other, ref=other_root)
    story("decide", ask_other, doc=ASKED)
    dec_other = f"dec-{story.state.seq}"

    story("owner.said", reply_url, text="do research from scratch", channel="C1", thread="1700000000.000100")
    ask_drive = f"ask-{story.state.seq}"
    story("say", ask_drive, doc=said(f"See {{{dec_other}|the open question}}."))
    parent = f"post-{story.state.seq}"
    assert story.state[parent].to == reply_url
    story("judge.answered", parent, question="post")

    story(
        "post.published",
        f"{parent}.{dec_other}",
        ref="https://acme.slack.com/archives/C1/p1700000000000950",
    )
    restored = story.state[f"{parent}.{dec_other}"]
    assert restored.to == reply_url
    assert restored.channel == "C1"

    story("say", ask_drive, doc=said(f"Also see {{{dec_other}|the open question}}."), apart=True)
    top_parent = f"post-{story.state.seq}"
    story("judge.answered", top_parent, question="post")
    story("post.published", top_parent, ref=top_parent_url)
    story.state = story.state.drop(f"{top_parent}.{dec_other}")
    story(
        "post.published",
        f"{top_parent}.{dec_other}",
        ref="https://acme.slack.com/archives/C1/p1700000000000980",
    )
    assert story.state[f"{top_parent}.{dec_other}"].to == top_parent_url
    assert story.state.defects == {}


def test_a_returned_unsent_draft_superseded_by_its_rewrite_is_removed_never_published() -> None:
    root = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel="C1")
    story("lane.asked", "store-v2", text="store sizes")
    ask = f"ask-{story.state.seq}"
    story("say", ask, doc=said("Sizes are in."))
    story("judge.answered", first := f"post-{story.state.seq}", question="post")
    story("post.published", first, ref=root)
    story("say", ask, doc=said("Run is going fine."), apart=True)
    draft = f"post-{story.state.seq}"
    story("judge.answered", draft, question="post")
    story("effect.failed", "9.0", kind="publish", error="SlackRefused('x')", refused={"post": draft})
    story("say", ask, doc=said("Two of five runs are done."), withdraws=draft, apart=True)
    rewrite = f"post-{story.state.seq}"
    story("judge.answered", rewrite, question="post")
    effects = story("post.published", rewrite, ref="https://acme.slack.com/archives/C1/p1700000000000300")
    assert story.state[draft].folded and story.state[draft].cover == rewrite
    assert not story.state[draft].gone and story.state[draft].ref is None
    assert [e for e in effects if e.data.get("post") == draft] == []


def test_answered_requires_a_live_non_retracted_post_in_his_source_thread() -> None:
    root_url = "https://acme.slack.com/archives/C1/p1700000000000100"
    reply_url = "https://acme.slack.com/archives/C1/p1700000000000200?thread_ts=1700000000.000100&cid=C1"
    other_url = "https://acme.slack.com/archives/C1/p1700000000000800"
    dec_url = "https://acme.slack.com/archives/C1/p1700000000000810"
    ack_url = "https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1"

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel="C1")
    story("lane.asked", "store-v2", text="store sizes")
    first_ask = f"ask-{story.state.seq}"
    story("say", first_ask, doc=said("store sizes."))
    p_root = f"post-{story.state.seq}"
    story("judge.answered", p_root, question="post")
    story("post.published", p_root, ref=root_url)

    story("owner.said", reply_url, text="redo research", channel="C1", thread="1700000000.000100")
    ask1 = f"ask-{story.state.seq}"
    story("decide", ask1, doc=ASKED, apart=True)
    dec1_post = f"post-{story.state.seq}"
    story("judge.answered", dec1_post, question="post")
    story("post.published", dec1_post, ref=dec_url)
    story("say", ask1, doc=said("Side note elsewhere."), to=other_url)
    side_post = f"post-{story.state.seq}"
    story("judge.answered", side_post, question="post")
    story("post.published", side_post, ref=other_url)

    story("say", ask1, doc=said("Answering you here."))
    ack1 = f"post-{story.state.seq}"
    assert story.state[ack1].to == reply_url
    story("judge.answered", ack1, question="post")
    story("post.published", ack1, ref=ack_url)

    story("say", ask1, doc=said("Follow-up after answer."))
    assert story.state[f"post-{story.state.seq}"].to is None

    story("say", ask1, doc=said("Revised reply here."), withdraws=ack1)
    ack2 = f"post-{story.state.seq}"
    assert story.state[ack2].to == reply_url
    story("post.published", ack2, ref=f"{ack_url[:-3]}305?thread_ts=1700000000.000100&cid=C1")
    assert story.state[ack1].folded is True and story.state[ack1].cover == ack2 and not story.state[ack1].gone
    story("say", ask1, doc=said("Follow-up after fold."))
    assert story.state[f"post-{story.state.seq}"].to is None

    story.state = story.state.put(replace(story.state[ack1], gone=True), replace(story.state[ack2], gone=True))
    story("say", ask1, doc=said("Re-answering after legacy retract."))
    assert story.state[f"post-{story.state.seq}"].to == reply_url

    reply2 = "https://acme.slack.com/archives/C1/p1700000000000500?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", reply2, text="check benchmarks", channel="C1", thread="1700000000.000100")
    ask2 = f"ask-{story.state.seq}"
    story("say", ask2, doc=said("First try."))
    lost = f"post-{story.state.seq}"
    assert story.state[lost].to == reply2
    story("judge.answered", lost, question="post")
    for _ in range(PUBLISH_TRIES):
        story("deadline.fired", lost, deadline=story.state[lost].wait.deadline)
    assert story.state[lost].open is False and story.state[lost].ref is None
    story("say", ask2, doc=said("Second try after lost post."))
    assert story.state[f"post-{story.state.seq}"].to == reply2


def test_step_three_picks_latest_matching_root_by_seq_regardless_of_dict_order() -> None:
    root_url = "https://acme.slack.com/archives/C1/p1700000000000100"
    reply_url = "https://acme.slack.com/archives/C1/p1700000000000200?thread_ts=1700000000.000100&cid=C1"
    ack_url = "https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1"
    root1 = "https://acme.slack.com/archives/C1/p1700000000000400"
    root2 = "https://acme.slack.com/archives/C1/p1700000000000500"
    dec_root1 = "https://acme.slack.com/archives/C1/p1700000000000600"
    dec_root2 = "https://acme.slack.com/archives/C1/p1700000000000700"

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel="C1")
    story("lane.asked", "store-v2", text="store sizes")
    first_ask = f"ask-{story.state.seq}"
    story("say", first_ask, doc=said("store sizes."))
    p_root = f"post-{story.state.seq}"
    story("judge.answered", p_root, question="post")
    story("post.published", p_root, ref=root_url)

    story("owner.said", reply_url, text="redo research", channel="C1", thread="1700000000.000100")
    ask = f"ask-{story.state.seq}"
    story("say", ask, doc=said("On it."))
    p_ack = f"post-{story.state.seq}"
    story("judge.answered", p_ack, question="post")
    story("post.published", p_ack, ref=ack_url)

    story("say", ask, doc=said("First root."))
    p1 = f"post-{story.state.seq}"
    story("judge.answered", p1, question="post")
    story("post.published", p1, ref=root1)

    story("say", ask, doc=said("Second root."), apart=True)
    p2 = f"post-{story.state.seq}"
    story("judge.answered", p2, question="post")
    story("post.published", p2, ref=root2)

    story("say", ask, doc=said("Next drive update stays at root."))
    assert story.state[f"post-{story.state.seq}"].to is None
    story("say", ask, doc=said("Force apart."), apart=True)
    assert story.state[f"post-{story.state.seq}"].to is None
    story("say", ask, doc=said("Force explicit."), to=root1)
    assert story.state[f"post-{story.state.seq}"].to == root1

    story("decide", ask, doc=ASKED, apart=True)
    dec_id, dp1 = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("judge.answered", dp1, question="post")
    story("post.published", dp1, ref=dec_root1)
    story("say", dec_id, doc=said("Second decision root."), apart=True)
    dp2 = f"post-{story.state.seq}"
    story("judge.answered", dp2, question="post")
    story("post.published", dp2, ref=dec_root2)

    forward = story.state
    reversed_state = State(subjects=dict(reversed(list(forward.subjects.items()))), seq=forward.seq)
    for st in (forward, reversed_state):
        assert place(st, ask) is None
        assert place(st, dec_id) == dec_root2


def test_ledger_appends_from_action_verbs_and_survives_brief_and_fresh() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1", ledger="lane created")
    story("lane.asked", "lane-a", text="Ship feature", ledger="opened ask")
    ask_id = f"ask-{story.state.seq}"
    owner_run = story.state["lane-a"].run
    assert owner_run is not None
    story("say", ask_id, doc=SAID, ledger="told owner")
    story("decide", ask_id, doc=ASKED, ledger="asked pick")
    story("task", ask_id, brief="Build PR", ledger="queued builder")
    task_run = f"run-{story.state.seq}"
    story("change.reported", "o/r#1", run=task_run, head="a" * 40, ledger="reported PR")
    story("ruling", "lane-a", words="keep it small", source=ask_id, ledger="lane ruling")
    story("ruling", "global", words="no thresholds", source=ask_id, run=owner_run, ledger="global ruling")

    expected = (
        "lane created",
        "opened ask",
        "told owner",
        "asked pick",
        "queued builder",
        "reported PR",
        "lane ruling",
        "global ruling",
    )
    assert story.state["lane-a"].ledger == expected
    assert story.state["lane-a"].brief == "" and story.state["lane-a"].briefed == 0
    assert story.state.defects == {}

    story.at = 10.0
    story("lane.configured", "lane-a", brief="Phase 1 summary")
    assert story.state["lane-a"].brief == "Phase 1 summary"
    assert story.state["lane-a"].ledger == expected
    assert story.state["lane-a"].briefed == len(expected)

    story.at = 20.0
    story("say", ask_id, doc=SAID, ledger="after brief")
    story("lane.configured", "lane-a", fresh=True)
    assert story.state["lane-a"].brief == "Phase 1 summary"
    assert story.state["lane-a"].curated == 20.0
    assert story.state["lane-a"].ledger == (*expected, "after brief")
    assert story.state["lane-a"].briefed == len(expected)

    story.at = 30.0
    story("lane.configured", "lane-a", brief="Phase 2 summary", fresh=True)
    assert story.state["lane-a"].brief == "Phase 2 summary"
    assert story.state["lane-a"].curated == 30.0
    assert story.state["lane-a"].ledger == (*expected, "after brief")
    assert story.state["lane-a"].briefed == len(expected) + 1

    story("say", "missing-subject", doc=SAID, ledger="must not append")
    assert story.state["lane-a"].ledger == (*expected, "after brief")


def test_superseding_stale_brief_preserves_history_and_avoids_duplicate_ledger() -> None:
    story = Story()
    story("lane.configured", "lane-a", channel="C1", ledger="L1: before brief")
    story.at = 10.0
    story("lane.configured", "lane-a", brief="Stale brief: run serially")
    story.at = 15.0
    story("lane.configured", "lane-a", ledger="L2: unsummarized")
    assert story.state["lane-a"].briefed == 1

    # Clearing stale brief keeps prior ledger history and unsummarized lines visible, and forces fresh.
    story.at = 20.0
    story("lane.configured", "lane-a", brief="", fresh=True, ledger="Operator: withdrew serial brief; use DAG")
    cleared = story.state["lane-a"]
    assert cleared.brief == "" and cleared.curated == 20.0 and cleared.briefed == 1
    assert cleared.ledger == ("L1: before brief", "L2: unsummarized", "Operator: withdrew serial brief; use DAG")
    assert cleared.ledger[cleared.briefed :] == ("L2: unsummarized", "Operator: withdrew serial brief; use DAG")

    # Replacing brief with a provenance ledger line preserves ledger history while showing only the new brief once.
    story.at = 30.0
    story("lane.configured", "lane-a", brief="Phase 2: DAG dispatch", fresh=True, ledger="Operator: set Phase 2 brief")
    replaced = story.state["lane-a"]
    assert replaced.brief == "Phase 2: DAG dispatch" and replaced.curated == 30.0
    assert replaced.ledger == (
        "L1: before brief",
        "L2: unsummarized",
        "Operator: withdrew serial brief; use DAG",
        "Operator: set Phase 2 brief",
    )
    assert replaced.briefed == 4 and replaced.ledger[replaced.briefed :] == ()

    story.at = 40.0
    story("lane.configured", "lane-a", ledger="L3: after Phase 2")
    assert story.state["lane-a"].ledger[story.state["lane-a"].briefed :] == ("L3: after Phase 2",)


def test_a_cci_record_reaches_a_live_coordinator_inbox_not_pending_and_wakes_an_idle_lane() -> None:
    story = routed()
    assert story.state["lane-a"].run == "run-2"
    effects = story("cci.record", "cci:ccu", kind="claim", lane="operator", text="claimed", seq=10, to=["lane-a"])
    rec = story.state.seq
    assert effects == []
    assert story.state["run-2"].inbox == (rec,)
    assert story.state["lane-a"].pending == () and story.state["lane-a"].held == ()

    story("inbox.read", "run-2", read=1)
    story("say", "ask-1", doc=SAID, done=True)
    ended = story("run.ended", "run-2", outcome="ok")
    assert all(e.kind != "run.start" for e in ended)
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()

    woken = story("cci.record", "cci:ccu", kind="note", lane="operator", text="next", seq=11, to=["lane-a@ccu"])
    rec2 = story.state.seq
    assert [(e.data["role"], e.data["events"]) for e in woken if e.kind == "run.start"] == [("owner", [rec2])]
    assert story.state["lane-a"].pending == () and story.state["lane-a"].run == f"run-{rec2}"
    assert story.state[f"run-{rec2}"].inbox == ()


def test_a_tracked_pr_merging_or_closing_mid_turn_reaches_live_coordinators_once() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    for lid in ("lane-a", "lane-b"):
        story("lane.configured", lid, channel="C1")
    story("lane.asked", "lane-a", text="ship PR")
    ask_a, run_a = f"ask-{story.state.seq}", story.state["lane-a"].run
    story("task", ask_a, brief="build PR", role="builder")
    builder = next(r.id for r in story.state.live(Run) if r.about == f"task-{story.state.seq}")
    story("change.reported", "o/r#7", run=builder, head="1" * 40)

    story("lane.asked", "lane-b", text="follow PR")
    ask_b, run_b = f"ask-{story.state.seq}", story.state["lane-b"].run
    story("task", ask_b, brief="Rebase o/r#7", role="research")

    merged = story(
        "change.read",
        "o/r#7",
        asked="1" * 40,
        head="1" * 40,
        state="merged",
        title="fix",
        body="",
        base="main",
        branch="fix",
        files=[],
        comments=[],
        checks={},
    )
    merge_seq = story.state.seq
    assert not story.state["o/r#7"].open
    assert all(e.kind != "run.start" for e in merged)
    assert story.state[run_a].inbox == (merge_seq,) and story.state["lane-a"].pending == ()
    assert story.state[run_b].inbox == () and story.state["lane-b"].pending == ()

    story("change.reported", "o/r#8", run=builder, head="2" * 40)
    closed = story(
        "github",
        "o/r",
        guid="g-close",
        event="pull_request",
        action="closed",
        state="closed",
        numbers=[8],
        head="2" * 40,
        title="old",
        body="",
        base="main",
        branch="old",
    )
    close_seq = story.state.seq
    assert not story.state["o/r#8"].open
    assert all(e.kind != "run.start" for e in closed)
    assert story.state[run_a].inbox == (merge_seq, close_seq)
    assert story.state["lane-a"].pending == ()

    story("inbox.read", run_a, read=2)
    ended = story("run.ended", run_a, outcome="ok")
    assert all(e.kind != "run.start" for e in ended)
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()


def test_live_delivery_keeps_its_ask_on_the_run_so_an_unheard_ask_is_retried() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="first")
    run = story.state["lane-a"].run
    ev = Event(story.state.seq + 1, 0.0, "change.read", "o/r#7", {})
    state = deliver(story.state, "lane-a", ev, "ask-9", live=True)
    assert state[run].inbox[-1] == ev.seq and state[run].wakes == {ev.seq}
    assert "ask-9" in state[run].asks and state["lane-a"].pending == () and state["lane-a"].asks == frozenset()


def test_unread_inbox_mail_at_run_end_carries_over_to_the_next_turn_exactly_once() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="ship it")
    ask, run1 = f"ask-{story.state.seq}", story.state["lane-a"].run
    story("task", ask, brief="build PR", role="builder")
    builder = next(r.id for r in story.state.live(Run) if r.about == f"task-{story.state.seq}")
    story("change.reported", "o/r#7", run=builder, head="1" * 40)

    story("cci.record", "cci:ccu", kind="note", lane="operator", text="first", seq=1, to=["lane-a"])
    rec1 = story.state.seq
    story("inbox.read", run1, read=1)

    story("change.read", "o/r#7", asked="1" * 40, head="1" * 40, gone=True)
    gone_seq = story.state.seq
    story("say", ask, doc=SAID)
    post1 = f"post-{story.state.seq}"
    story("judge.answered", post1, question="advice", note="Link the card.")
    note1 = story.state.seq
    assert story.state[run1].inbox == (rec1, gone_seq, note1)
    assert story.state["lane-a"].pending == () and story.state["lane-a"].held == ()

    ended1 = story("run.ended", run1, outcome="ok")
    assert [(e.data["role"], e.data["events"]) for e in ended1 if e.kind == "run.start"] == [
        ("owner", [note1, gone_seq])
    ]
    run2 = story.state["lane-a"].run
    assert run2 is not None and story.state[run2].inbox == ()

    story("say", ask, doc=SAID)
    post2 = f"post-{story.state.seq}"
    story("judge.answered", post2, question="advice", note="Quiet advice.")
    note2 = story.state.seq
    ended2 = story("run.ended", run2, outcome="ok")
    assert all(e.kind != "run.start" for e in ended2)
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert story.state["lane-a"].held == (note2,)

    woke = story("lane.asked", "lane-a", text="wake up")
    wake_seq = story.state.seq
    assert [(e.data["role"], e.data["events"]) for e in woke if e.kind == "run.start"] == [("owner", [note2, wake_seq])]
    run3 = story.state["lane-a"].run
    assert run3 is not None and story.state["lane-a"].held == ()
    story("cci.record", "cci:ccu", kind="claim", lane="operator", text="unread claim", seq=2, to=["lane-a"])
    rec2 = story.state.seq
    assert story.state[run3].inbox == (rec2,) and story.state["lane-a"].pending == ()

    ended3 = story("run.ended", run3, outcome="ok")
    assert [(e.data["role"], e.data["events"]) for e in ended3 if e.kind == "run.start"] == [("owner", [rec2])]
    run4 = story.state["lane-a"].run
    assert run4 is not None
    ended4 = story("run.ended", run4, outcome="ok")
    assert all(e.kind != "run.start" for e in ended4)
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()


def test_a_published_post_with_undrawn_pictures_tallies_one_picture_failed_defect_per_error() -> None:
    story = routed()
    story("say", "ask-1", doc=SAID)
    story("post.published", "post-3", ref="C1/2.0")
    assert "picture.failed" not in story.state.defects
    assert story.state.defects == {}

    story("decide", "ask-1", doc=ASKED)
    dec_post = f"post-{story.state.seq}"
    story("post.published", dec_post, ref="C1/3.0", undrawn=["boom", "bang"])
    assert story.state.defects["picture.failed"] == 2
    assert story.state.defects == {"picture.failed": 2}


def test_drive_updates_post_at_root_instead_of_under_a_folded_root_and_ack_stays_in_thread() -> None:
    root_url = "https://acme.slack.com/archives/C1/p1700000000000100"
    root2_url = "https://acme.slack.com/archives/C1/p1700000000000150"
    reply_url = "https://acme.slack.com/archives/C1/p1700000000000200?thread_ts=1700000000.000100&cid=C1"
    ack_url = "https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1"
    ack2_url = "https://acme.slack.com/archives/C1/p1700000000000301?thread_ts=1700000000.000100&cid=C1"

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="ship release")
    ask1 = f"ask-{story.state.seq}"
    story("say", ask1, doc=said("Release started."))
    root = f"post-{story.state.seq}"
    story("post.published", root, ref=root_url)

    # Without a replacement, root cannot be bare-folded; a root replacement folds it and later updates still go to root.
    assert story("curated", "lane-a", fold=[root]) == []
    assert not story.state[root].folded
    story("say", ask1, doc=said("Release v2."), withdraws=root)
    root2 = f"post-{story.state.seq}"
    assert story.state[root2].to is None
    story("post.published", root2, ref=root2_url)
    assert story.state[root].folded is True and story.state[root].cover == root2
    assert place(story.state, ask1) is None
    story("say", ask1, doc=said("Next milestone visible at root."))
    assert story.state[f"post-{story.state.seq}"].to is None

    story("owner.said", reply_url, text="check logs", channel="C1", thread="1700000000.000100")
    ask2 = f"ask-{story.state.seq}"
    story("say", ask2, doc=said("Logs look clean."))
    ack = f"post-{story.state.seq}"
    assert story.state[ack].to == reply_url
    story("post.published", ack, ref=ack_url)

    story("say", ask2, doc=said("Logs verified clean."), withdraws=ack)
    ack2 = f"post-{story.state.seq}"
    assert story.state[ack2].to == reply_url
    story("post.published", ack2, ref=ack2_url)
    assert story.state[ack].folded is True and story.state[ack].cover == ack2
    assert place(story.state, ask2) is None
    story("say", ask2, doc=said("Next note after folded ack."))
    assert story.state[f"post-{story.state.seq}"].to is None


def test_say_about_a_decision_never_broadcasts_and_inflight_replace_preserves_old_controls_until_delivery() -> None:
    root_url = "https://acme.slack.com/archives/C1/p1700000000000100"
    card_url = "https://acme.slack.com/archives/C1/p1700000000000200?thread_ts=1700000000.000100&cid=C1"
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="pick strategy")
    ask = f"ask-{story.state.seq}"

    story("say", ask, doc=said("Started."))
    root = f"post-{story.state.seq}"
    story("post.published", root, ref=root_url)

    story("decide", ask, doc=ASKED)
    dec_id, old_card = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert story.state[old_card].to is None and story.state[old_card].broadcast is False
    story.state = story.state.put(replace(story.state[old_card], to=root_url, broadcast=True))
    story("post.published", old_card, ref=card_url)

    story("say", dec_id, doc=said("Side note about the decision."))
    note_id = f"post-{story.state.seq}"
    note = story.state[note_id]
    assert note.about == dec_id and note.to == root_url and note.broadcast is False

    first = story("decide", ask, doc={**ASKED, "title": "First replace?"}, replaces=dec_id)
    relocated = f"post-{story.state.seq}"
    assert [e.data["post"] for e in first if e.kind == "publish"] == [relocated]
    reloc_post = story.state[relocated]
    assert reloc_post.to is None and reloc_post.broadcast is False and reloc_post.ref is None
    assert not story.state[old_card].folded

    second = story("decide", ask, doc={**ASKED, "title": "Second replace?"}, replaces=dec_id)
    assert [e.data["post"] for e in second if e.kind == "publish"] == [relocated]
    assert not story.state[old_card].folded and not story.state[note_id].folded
    assert story.state[relocated].doc["title"] == "Second replace?"
    assert story.state[note_id].doc == said("Side note about the decision.")

    confirmed = story("post.published", relocated, ref="https://acme.slack.com/archives/C1/p1700000000000300")
    assert [e.data["post"] for e in confirmed if e.kind == "publish"] == [old_card]
    assert story.state[old_card].folded is True and story.state[old_card].cover == relocated
    assert not story.state[note_id].folded and story.state[note_id].doc == said("Side note about the decision.")
    assert [
        p.id for p in story.state.of(Post) if p.about == dec_id and p.id != note_id and not (p.gone or p.folded)
    ] == [relocated]


def test_repeated_identical_judge_picks_do_not_crash_record_defect_or_redraw() -> None:
    from cc_unichat.reduce import picks

    story = routed()
    story("decide", "ask-1", doc=ASKED)
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", card_id, ref="https://acme.slack.com/archives/C1/p1700000000000100")

    typed = "go with option a after checking"
    story("decision.answered", dec_id, answer=typed)
    assert story.state[dec_id].picked == () and story.state.defects == {}

    # Empty picks matching the initial empty tuple neither crashes, records a defect, nor redraws.
    empty_ev = Event(story.state.seq + 1, story.at, "judge:picks", dec_id, {"answer": typed, "picked": []})
    direct_empty, direct_empty_effects = picks(story.state, empty_ev)
    assert direct_empty[dec_id].picked == () and direct_empty_effects == []
    assert story("judge.answered", dec_id, question="picks", answer=typed, picked=[]) == []
    assert story.state.defects == {} and story.state[dec_id].picked == ()

    # First non-empty pick records picked and redraws the decision card once.
    first = story("judge.answered", dec_id, question="picks", answer=typed, picked=["a"])
    assert Effect("publish", {"post": card_id}) in first
    assert story.state[dec_id].picked == ("a",) and story.state.defects == {}

    # Identical picks arriving a second time neither raises, records a defect, nor emits a redundant redraw.
    repeat_ev = Event(story.state.seq + 1, story.at, "judge:picks", dec_id, {"answer": typed, "picked": ["a"]})
    direct_repeat, direct_repeat_effects = picks(story.state, repeat_ev)
    assert direct_repeat[dec_id].picked == ("a",) and direct_repeat_effects == []
    assert story("judge.answered", dec_id, question="picks", answer=typed, picked=["a"]) == []
    assert story.state.defects == {} and story.state[dec_id].picked == ("a",)


def test_a_non_refusal_publish_failure_returns_to_the_originating_lane_and_retries_cleanly() -> None:
    story = routed()
    story("owner.said", "C2/1.0", text="unrelated work", channel="C2")
    story("judge.answered", "ask-3", question="route", lane="lane-b", channel="C2")
    story("say", "ask-3", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="C2/2.0")
    story("run.ended", "run-4", outcome="ok")
    assert story.state["lane-b"].run is None
    story("say", "ask-1", doc=SAID)
    post_id = f"post-{story.state.seq}"
    story("run.ended", "run-2", outcome="ok")
    assert story.state["lane-a"].run is None

    for tries in range(1, PUBLISH_TRIES):
        failed = story("effect.failed", f"9.{tries}", kind="publish", error="SlackError('rate_limited')")
        assert not [e for e in failed if e.kind == "publish" or e.data.get("lane") in ("lane-a", "lane-b")]
        assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
        effects = story("deadline.fired", post_id, deadline=story.state[post_id].wait.deadline)
        assert story.kinds(effects) == ["publish"]
        assert story.state["lane-a"].run is None and story.state["lane-b"].run is None

    failed = story("effect.failed", "9.3", kind="publish", error="SlackError('rate_limited')")
    assert not [e for e in failed if e.kind == "publish" or e.data.get("lane") in ("lane-a", "lane-b")]
    deadline = story.state[post_id].wait.deadline
    effects = story("deadline.fired", post_id, deadline=deadline)
    lost = story.state[post_id]
    assert (
        not lost.open
        and lost.ref is None
        and lost.returned == (f"it could not be delivered after {PUBLISH_TRIES} tries",)
    )
    assert story.state.defects == {"effect.failed:publish": PUBLISH_TRIES, "post.lost": 1}
    assert "publish" not in story.kinds(effects)
    [turn] = [e.data for e in effects if e.kind == "run.start"]
    assert turn["lane"] == "lane-a" and turn["events"] == [story.state.seq]
    assert story.state["ask-1"].wait == until(turn["run"])
    assert story.state["lane-b"].run is None and story.state["lane-b"].pending == ()
    assert story("deadline.fired", post_id, deadline=deadline) == []

    retry_effects = story("say", "ask-1", doc=SAID)
    retry_id = f"post-{story.state.seq}"
    assert Effect("publish", {"post": retry_id}) in retry_effects
    story("post.published", retry_id, ref="C1/99.0")
    assert (
        not story.state[retry_id].open
        and story.state[retry_id].ref == "C1/99.0"
        and story.state[retry_id].returned == ()
    )


def test_a_decision_card_lost_without_refusal_wakes_only_its_lane_and_replaces_cleanly() -> None:
    story = routed()
    story("owner.said", "C2/1.0", text="unrelated work", channel="C2")
    story("judge.answered", "ask-3", question="route", lane="lane-b", channel="C2")
    story("say", "ask-3", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="C2/2.0")
    story("run.ended", "run-4", outcome="ok")
    story("say", "ask-1", doc=SAID, done=True)
    story("post.published", f"post-{story.state.seq}", ref="C1/2.0")
    story("decide", "lane-a", doc=ASKED)
    dec_id, post_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("run.ended", "run-2", outcome="ok")
    assert story.state["lane-a"].run is None and story.state["lane-b"].run is None

    for _ in range(PUBLISH_TRIES - 1):
        story("effect.failed", "9.0", kind="publish", error="SlackError('500')")
        effects = story("deadline.fired", post_id, deadline=story.state[post_id].wait.deadline)
        assert story.kinds(effects) == ["publish"] and story.state["lane-a"].run is None

    effects = story("deadline.fired", post_id, deadline=story.state[post_id].wait.deadline)
    assert not story.state[post_id].open and pages.rejected(story.state, story.state[dec_id])
    [turn] = [e.data for e in effects if e.kind == "run.start"]
    assert turn["lane"] == "lane-a" and story.state["lane-b"].run is None and story.state["lane-b"].pending == ()

    updated = {
        "title": "Retried card?",
        "blocks": [
            {"kind": "text", "text": "Try again."},
            {"kind": "options", "options": [{"label": "a"}, {"label": "b"}]},
        ],
    }
    effects = story("decide", "lane-a", doc=updated, replaces=dec_id)
    assert effects == [Effect("publish", {"post": post_id})]
    assert story.state[post_id].open and story.state[post_id].tries == 1 and story.state[post_id].returned == ()
    story("post.published", post_id, ref="C1/88.0", drawn="new")
    assert not pages.rejected(story.state, story.state[dec_id]) and story.state[post_id].ref == "C1/88.0"


def test_a_coverless_fold_schedules_no_redraw_by_design() -> None:
    story = routed()
    story("say", "ask-1", doc=SAID, done=True)
    post_id = f"post-{story.state.seq}"
    ref = "https://acme.slack.com/archives/C1/p1700000000000300"
    story("post.published", post_id, ref=ref)
    story("run.ended", "run-2", outcome="ok")
    assert not story.state["ask-1"].open and story.state["lane-a"].run is None

    assert story("curated", "lane-a", fold=[post_id]) == []
    post = story.state[post_id]
    assert post.wait is None and not post.open and not post.folded and post.ref == ref
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()


def test_a_lost_redraw_on_an_already_published_closed_or_folded_post_never_reopens_or_wakes() -> None:
    orig = {"blocks": [{"kind": "text", "text": "Longer update on progress."}]}
    shorter = {"blocks": [{"kind": "text", "text": "Short update."}]}

    # Case 1: real outstanding redraw started while open, followed by closing the ask, then terminal failure.
    story = routed()
    story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    ref1 = "https://acme.slack.com/archives/C1/p1700000000000300"
    story("post.published", post_id, ref=ref1)
    assert story("post.rewritten", post_id, doc=shorter, was=orig) == [Effect("publish", {"post": post_id})]
    assert story.state[post_id].open and story.state[post_id].wait is not None

    story("say", "ask-1", doc=SAID, done=True)
    closer = f"post-{story.state.seq}"
    story("post.published", closer, ref="https://acme.slack.com/archives/C1/p1700000000000400")
    story("run.ended", "run-2", outcome="ok")
    assert not story.state["ask-1"].open and story.state["lane-a"].run is None
    assert story.state[post_id].open and not story.state[post_id].folded

    retries = 0
    while story.state[post_id].open:
        effects = story("deadline.fired", post_id, deadline=story.state[post_id].wait.deadline)
        if story.state[post_id].open:
            assert effects == [Effect("publish", {"post": post_id})]
            assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
            retries += 1
    assert retries == PUBLISH_TRIES
    post = story.state[post_id]
    assert not post.open and post.ref == ref1 and post.returned == ()
    assert story.state.defects == {"post.lost": 1}
    assert not story.state["ask-1"].open and story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert effects == []

    # Case 2: outstanding redraw followed by a valid same-place fold while the ask stays open, then terminal failure.
    folded = routed()
    folded("say", "ask-1", doc=orig)
    p1 = f"post-{folded.state.seq}"
    folded("post.published", p1, ref=ref1)
    folded("say", "ask-1", doc=SAID)
    p2 = f"post-{folded.state.seq}"
    folded("post.published", p2, ref="https://acme.slack.com/archives/C1/p1700000000000400")
    folded("run.ended", "run-2", outcome="ok")
    assert folded.state["ask-1"].open and folded.state["lane-a"].run is None

    assert folded("post.rewritten", p1, doc=shorter, was=orig) == [Effect("publish", {"post": p1})]
    assert folded("curated", "lane-a", fold=[p1], covers={p1: p2}) == [Effect("publish", {"post": p1})]
    assert folded.state[p1].open and folded.state[p1].folded and folded.state[p1].cover == p2

    retries = 0
    while folded.state[p1].open:
        effects = folded("deadline.fired", p1, deadline=folded.state[p1].wait.deadline)
        if folded.state[p1].open:
            assert effects == [Effect("publish", {"post": p1})]
            assert folded.state["lane-a"].run is None and folded.state["lane-a"].pending == ()
            retries += 1
    assert retries == PUBLISH_TRIES
    lost = folded.state[p1]
    assert not lost.open and lost.folded and lost.ref == ref1 and lost.returned == ()
    assert folded.state.defects == {"post.lost": 1}
    assert folded.state["lane-a"].run is None and folded.state["lane-a"].pending == ()
    assert effects == []

    # Case 3: fold-initiated redraw on an already-closed ask with a valid same-place replacement hits terminal failure.
    closed = routed()
    closed("say", "ask-1", doc=orig)
    c1 = f"post-{closed.state.seq}"
    closed("post.published", c1, ref=ref1)
    closed("say", "ask-1", doc=SAID, done=True)
    c2 = f"post-{closed.state.seq}"
    closed("post.published", c2, ref="https://acme.slack.com/archives/C1/p1700000000000400")
    closed("run.ended", "run-2", outcome="ok")
    assert not closed.state["ask-1"].open and closed.state["lane-a"].run is None

    assert closed("curated", "lane-a", fold=[c1], covers={c1: c2}) == [Effect("publish", {"post": c1})]
    assert closed.state[c1].open and closed.state[c1].folded and closed.state[c1].cover == c2
    for n in range(1, PUBLISH_TRIES + 1):
        effects = closed("deadline.fired", c1, deadline=closed.state[c1].wait.deadline)
        if n < PUBLISH_TRIES:
            assert effects == [Effect("publish", {"post": c1})]
    lost = closed.state[c1]
    assert not lost.open and lost.folded and lost.ref == ref1 and lost.returned == ()
    assert closed.state.defects == {"post.lost": 1}
    assert not closed.state["ask-1"].open
    assert closed.state["lane-a"].run is None and closed.state["lane-a"].pending == ()
    assert effects == []


def test_place_never_picks_folded_roots_for_decision_updates_while_preserving_explicit_to_and_root_promotion() -> None:
    r1_url = "https://acme.slack.com/archives/C1/p1700000000000100"
    lane_root_url = "https://acme.slack.com/archives/C1/p1700000000000200"
    explicit_url = "https://acme.slack.com/archives/C1/p1700000000000999"

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Roll out storage v2")
    ask1 = f"ask-{story.state.seq}"

    # Fold ask1's only root under a lane-level root post (ambiguous cover for ask1's decisions).
    story("say", ask1, doc=said("Initial storage status."))
    r1 = f"post-{story.state.seq}"
    story("post.published", r1, ref=r1_url)
    story("say", "lane-a", doc=said("Lane-wide summary."))
    r_lane = f"post-{story.state.seq}"
    story("post.published", r_lane, ref=lane_root_url)
    assert story("curated", "lane-a", fold=[r1], covers={r1: r_lane}) == [Effect("publish", {"post": r1})]
    assert story.state[r1].folded is True and story.state[r1].cover == r_lane

    # 1. Before card publication: decision update and decision page never fall back under folded r1 or unrelated r_lane.
    story("decide", ask1, doc=ASKED)
    dec1, card1 = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert story.state[card1].ref is None
    assert place(story.state, dec1) is None
    story("say", dec1, doc=said("Context before card publishes."))
    assert story.state[f"post-{story.state.seq}"].to is None
    story("page", dec1, title="Decision brief", blocks=[{"kind": "text", "text": "Full context."}])
    [page1_post] = [p for p in story.state.of(Post) if p.about == f"page-{story.state.seq}"]
    assert page1_post.to is None

    # 2. Thread-only legacy card under folded ask root: update does not route under folded r1.
    story("decide", ask1, doc={**ASKED, "title": "Legacy thread card?"})
    dec2, card2 = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story.state = story.state.put(replace(story.state[card2], to=r1_url))
    story(
        "post.published",
        card2,
        ref="https://acme.slack.com/archives/C1/p1700000000000250?thread_ts=1700000000.000100&cid=C1",
    )
    assert place(story.state, dec2) is None
    story("say", dec2, doc=said("Note on legacy thread-only card."))
    assert story.state[f"post-{story.state.seq}"].to is None

    # 3. Explicit valid thread destinations are preserved.
    assert place(story.state, dec2, to=explicit_url) == explicit_url
    assert place(story.state, dec2, to=r1_url) == r1_url
    story("say", dec2, doc=said("Pinned to explicit thread."), to=explicit_url)
    assert story.state[f"post-{story.state.seq}"].to == explicit_url
    story("say", dec2, doc=said("Pinned to explicit post."), to=r_lane)
    assert story.state[f"post-{story.state.seq}"].to == lane_root_url

    # 4. Working root promotion for thread-only cards remains intact and routes subsequent updates to the promoted root.
    story("say", ask1, doc=said(f"Still open: {{{dec2}|decide now}}."))
    mention = f"post-{story.state.seq}"
    promoted = story("post.published", mention, ref="https://acme.slack.com/archives/C1/p1700000000000300")
    promoted_card = f"{mention}.{dec2}"
    assert promoted == [Effect("publish", {"post": promoted_card})]
    assert story.state[promoted_card].to is None and story.state[promoted_card].broadcast is False
    promoted_ref = "https://acme.slack.com/archives/C1/p1700000000000310"
    story("post.published", promoted_card, ref=promoted_ref)
    assert story.state[card2].folded is True and story.state[card2].cover == promoted_card
    assert place(story.state, dec2) == promoted_ref

    # 5. Ambiguous mixed unfolded + folded ask roots and folded decision root: always skip folded roots.
    story("lane.asked", "lane-a", text="Check cache eviction")
    ask2 = f"ask-{story.state.seq}"
    u1_url = "https://acme.slack.com/archives/C1/p1700000000000400"
    f1_url = "https://acme.slack.com/archives/C1/p1700000000000410"
    other_url = "https://acme.slack.com/archives/C1/p1700000000000420"
    story("say", ask2, doc=said("Older live root."))
    u1 = f"post-{story.state.seq}"
    story("post.published", u1, ref=u1_url)
    story("say", ask2, doc=said("Newer root later folded."), apart=True)
    f1 = f"post-{story.state.seq}"
    story("post.published", f1, ref=f1_url)
    story("say", "lane-a", doc=said("Separate lane summary."), apart=True)
    other = f"post-{story.state.seq}"
    story("post.published", other, ref=other_url)
    assert story("curated", "lane-a", fold=[f1], covers={f1: other}) == [Effect("publish", {"post": f1})]
    assert story.state[f1].folded is True

    story("decide", ask2, doc=ASKED)
    dec3, card3 = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert story.state[card3].ref is None
    assert place(story.state, dec3) == u1_url

    # A folded decision root card is skipped too, falling back to unfolded ask root u1, or None once u1 is also folded.
    folded_card_url = "https://acme.slack.com/archives/C1/p1700000000000430"
    story("post.published", card3, ref=folded_card_url)
    story.state = story.state.put(replace(story.state[card3], folded=True))
    assert place(story.state, dec3) == u1_url
    assert story("curated", "lane-a", fold=[u1], covers={u1: other}) == [Effect("publish", {"post": u1})]
    assert story.state[u1].folded is True
    assert place(story.state, dec3) is None


def test_lost_remote_workspace_is_kept_only_while_retry_can_use_it_and_released_once_on_close_or_stop() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. Pattern 1: retry on the same workspace is lost -> task closes, workspace released once via retry's stream.
    s1 = routed()
    s1("task", "ask-1", brief="build 1")
    s1("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    s1.at = 10.0
    assert releases(s1("run.ended", "run-3", outcome="lost")) == []
    assert s1.state["task-3"].open and not list(s1.state.of(Release))
    [r2] = [r for r in s1.state.live(Run) if r.about == "task-3"]
    s1("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/r2.jsonl", pid=8)
    s1.at = 20.0
    assert releases(s1("run.ended", r2.id, outcome="lost")) == [
        Effect("host.release", {"release": f"release-{r2.id}", "stream": "/s/r2.jsonl"})
    ]
    assert not s1.state["task-3"].open and list(s1.state.of(Release)) == [s1.state[f"release-{r2.id}"]]
    # Double-end and late stop are no-ops.
    assert s1("run.ended", r2.id, outcome="lost") == []
    assert s1("task.stopped", "task-3", run="run-2", why="already done") == []

    # 2a. Pattern 2: retry fails before starting (stream=None, outcome="lost") -> releases last retained run-3 once.
    s2 = routed()
    s2("task", "ask-1", brief="build 2")
    s2("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    s2.at = 10.0
    assert releases(s2("run.ended", "run-3", outcome="lost")) == []
    [r2] = [r for r in s2.state.live(Run) if r.about == "task-3"]
    s2.at = 20.0
    assert releases(s2("run.ended", r2.id, outcome="lost")) == [
        Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})
    ]
    assert s2("run.ended", r2.id, outcome="lost") == []

    # 2b. Pattern 2 via RUN_LEASE timeout on unstarted retry -> releases last retained run-3 once.
    s2b = routed()
    s2b("task", "ask-1", brief="build 2b")
    s2b("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    s2b.at = 10.0
    assert releases(s2b("run.ended", "run-3", outcome="lost")) == []
    [r2] = [r for r in s2b.state.live(Run) if r.about == "task-3"]
    s2b.at = r2.wait.deadline
    assert releases(s2b("deadline.fired", r2.id, deadline=s2b.at)) == [
        Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})
    ]

    # 3. Surviving retry ownership: 1st unstarted keeps w-1 while task stays open; 2nd unstarted closes & releases once.
    s3 = routed()
    s3("task", "ask-1", brief="build 3")
    s3("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    s3.at = 10.0
    assert releases(s3("run.ended", "run-3", outcome="lost")) == []
    [r2] = [r for r in s3.state.live(Run) if r.about == "task-3"]
    s3.at = 20.0
    assert releases(s3("run.ended", r2.id, outcome="unstarted")) == []
    assert s3.state["task-3"].open and not list(s3.state.of(Release))
    [r3] = [r for r in s3.state.live(Run) if r.about == "task-3"]
    s3.at = 30.0
    assert releases(s3("run.ended", r3.id, outcome="unstarted")) == [
        Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})
    ]
    assert not s3.state["task-3"].open

    # 4a. task.stopped while queued behind host cap (no live run) -> releases retained run once; double stop is a no-op.
    s4a = Story()
    s4a("budget.configured", BUDGET, **(DEFAULT | {"caps": 2}))
    s4a("owner.said", "C1/1.0", text="ship", channel="C1")
    s4a("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    s4a("task", "ask-2", brief="t1")
    t1 = f"task-{s4a.state.seq}"
    [r1] = [r for r in s4a.state.live(Run) if r.about == t1]
    s4a("run.started", r1.id, host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
    s4a("task", "ask-2", brief="t2")
    s4a("budget.configured", BUDGET, **(DEFAULT | {"caps": 1}))
    s4a.at = 10.0
    assert releases(s4a("run.ended", r1.id, outcome="lost")) == []
    assert s4a.state[t1].open and not [r for r in s4a.state.live(Run) if r.about == t1]
    assert releases(s4a("task.stopped", t1, run="run-3", why="cancel queued retry")) == [
        Effect("host.release", {"release": f"release-{r1.id}", "stream": "/s/1.jsonl"})
    ]
    assert s4a("task.stopped", t1, run="run-3", why="again") == []

    # 4b. task.stopped while retry is live with stream=None -> waits until retry ends, then releases run-3 once.
    s4b = routed()
    s4b("task", "ask-1", brief="stop live unstarted retry")
    s4b("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    s4b.at = 10.0
    s4b("run.ended", "run-3", outcome="lost")
    [r2] = [r for r in s4b.state.live(Run) if r.about == "task-3"]
    stop_effs = s4b("task.stopped", "task-3", run="run-2", why="stop")
    assert releases(stop_effs) == [] and Effect("run.stop", {"run": r2.id}) in stop_effs
    assert releases(s4b("run.ended", r2.id, outcome="stopped")) == [
        Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})
    ]

    # 4c. task.stopped while retry is live on w-1 -> waits until retry ends, then releases retry once.
    s4c = routed()
    s4c("task", "ask-1", brief="stop live started retry")
    s4c("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    s4c.at = 10.0
    s4c("run.ended", "run-3", outcome="lost")
    [r2] = [r for r in s4c.state.live(Run) if r.about == "task-3"]
    s4c("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/r2.jsonl", pid=8)
    assert releases(s4c("task.stopped", "task-3", run="run-2", why="stop")) == []
    assert releases(s4c("run.ended", r2.id, outcome="stopped")) == [
        Effect("host.release", {"release": f"release-{r2.id}", "stream": "/s/r2.jsonl"})
    ]
    assert list(s4c.state.of(Release)) == [s4c.state[f"release-{r2.id}"]]


def test_retained_release_guards_incorrect_non_remote_shared_late_starts_and_upgrade_history() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. Incorrect stale target: newer streamed non-lost run supersedes earlier lost run.
    s1 = routed()
    s1("task", "ask-1", brief="stale target")
    s1("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    s1.at = 10.0
    s1("run.ended", "run-3", outcome="lost")
    [r2] = [r for r in s1.state.live(Run) if r.about == "task-3"]
    s1("run.started", r2.id, host="m-2", workspace="w-2", stream="/s/r2.jsonl", pid=8)
    s1.at = 20.0
    assert releases(s1("run.ended", r2.id, outcome="unstarted")) == [
        Effect("host.release", {"release": f"release-{r2.id}", "stream": "/s/r2.jsonl"})
    ]
    s1("host.released", f"release-{r2.id}", host="m-2", workspace="w-2")
    [r3] = [r for r in s1.state.live(Run) if r.about == "task-3"]
    s1.at = 30.0
    assert releases(s1("run.ended", r3.id, outcome="unstarted")) == []

    # 2. Non-remote (cursor implementer and box job) release on 1st loss; retry failure must not re-release.
    for role, extra in (("implement", {"repo": "o/r"}), ("job", {"needs": {"command": "echo hi"}})):
        sn = routed()
        sn("task", "ask-1", brief="non-remote", role=role, **extra)
        [r1] = [r for r in sn.state.live(Run) if r.about == "task-3"]
        sn("run.started", r1.id, host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
        sn.at = 10.0
        assert releases(sn("run.ended", r1.id, outcome="lost")) == [
            Effect("host.release", {"release": f"release-{r1.id}", "stream": "/s/1.jsonl"})
        ]
        sn("host.released", f"release-{r1.id}", host="m-1", workspace="w-1")
        [r2] = [r for r in sn.state.live(Run) if r.about == "task-3"]
        sn.at = 20.0
        assert releases(sn("run.ended", r2.id, outcome="lost")) == []

    # 3. Shared target: another open retrying task OR another live run blocks release until last owner closes.
    sh = routed()
    sh("task", "ask-1", brief="task A")
    ta = f"task-{sh.state.seq}"
    [ra1] = [r for r in sh.state.live(Run) if r.about == ta]
    sh("run.started", ra1.id, host="m-1", workspace="w-shared", stream="/s/a1.jsonl", pid=7)
    sh("task", "ask-1", brief="task B")
    tb = f"task-{sh.state.seq}"
    [rb1] = [r for r in sh.state.live(Run) if r.about == tb]
    sh("run.started", rb1.id, host="m-1", workspace="w-shared", stream="/s/b1.jsonl", pid=8)
    sh.at = 10.0
    sh("run.ended", ra1.id, outcome="lost")
    sh("run.ended", rb1.id, outcome="lost")
    [ra2] = [r for r in sh.state.live(Run) if r.about == ta]
    [rb2] = [r for r in sh.state.live(Run) if r.about == tb]
    sh.at = 20.0
    assert releases(sh("run.ended", ra2.id, outcome="lost")) == []
    assert releases(sh("run.ended", rb2.id, outcome="lost")) == [
        Effect("host.release", {"release": f"release-{rb1.id}", "stream": "/s/b1.jsonl"})
    ]

    sh_live = routed()
    sh_live("task", "ask-1", brief="task C")
    tc = f"task-{sh_live.state.seq}"
    [rc1] = [r for r in sh_live.state.live(Run) if r.about == tc]
    sh_live("run.started", rc1.id, host="m-1", workspace="w-live", stream="/s/c1.jsonl", pid=7)
    sh_live("task", "ask-1", brief="task D")
    td = f"task-{sh_live.state.seq}"
    [rd1] = [r for r in sh_live.state.live(Run) if r.about == td]
    sh_live("run.started", rd1.id, host="m-1", workspace="w-live", stream="/s/d1.jsonl", pid=8)
    sh_live.at = 10.0
    sh_live("run.ended", rc1.id, outcome="lost")
    [rc2] = [r for r in sh_live.state.live(Run) if r.about == tc]
    sh_live.at = 20.0
    assert releases(sh_live("run.ended", rc2.id, outcome="lost")) == []
    assert releases(sh_live("run.ended", rd1.id, outcome="ok")) == [
        Effect("host.release", {"release": f"release-{rd1.id}", "stream": "/s/d1.jsonl"})
    ]

    # 3b. Uncertain identity: a prior remote run with missing workspace is never selected as a retained fallback.
    su = routed()
    su("task", "ask-1", brief="uncertain ws")
    su.state = su.state.put(
        Run(
            id="run-1",
            wait=None,
            role="builder",
            about="task-3",
            lane="lane-a",
            host="m-1",
            workspace=None,
            stream="/s/u1.jsonl",
            outcome="lost",
            finished=5.0,
        )
    )
    assert releases(su("run.ended", "run-3", outcome="lost")) == []
    assert not su.state["task-3"].open and not list(su.state.of(Release))

    # 4. Restart with pending Release or live retry preserves ownership and never duplicates release.
    sr = routed()
    sr("task", "ask-1", brief="restart")
    sr("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    sr.at = 10.0
    sr("run.ended", "run-3", outcome="lost")
    assert releases(sr("daemon.started", "daemon")) == []
    assert not list(sr.state.of(Release))
    [r2] = [r for r in sr.state.live(Run) if r.about == "task-3"]
    sr.at = 20.0
    assert releases(sr("run.ended", r2.id, outcome="lost")) == [
        Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})
    ]
    assert releases(sr("daemon.started", "daemon")) == []
    # Exhausted-release stays distinct: an open Release is not proof of cleanup and tallies host.unreleased.
    for n in range(RELEASE_TRIES):
        sr("effect.failed", f"20.{n}", kind="host.release", error="RuntimeError('network down')")
        assert sr.state["release-run-3"].open and "effect.failed:host.release" not in sr.state.defects
        sr.at = sr.state["release-run-3"].wait.deadline
        assert releases(sr("deadline.fired", "release-run-3", deadline=sr.at)) == [
            Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})
        ]
    assert sr.state.defects["host.unreleased"] == 1 and sr.state["release-run-3"].open
    sr("host.released", "release-run-3", host="m-1", workspace="w-1")
    assert "release-run-3" not in sr.state.subjects

    # 5. No startup scan on upgrade: historical closed tasks with lost workspaces trigger no release, wake, or mutation.
    hist = routed()
    hist("say", "ask-1", doc=SAID, done=True)
    hist("post.published", f"post-{hist.state.seq}", ref="https://acme.slack.com/archives/C1/p1")
    hist("run.ended", "run-2", outcome="ok")
    assert hist.state["lane-a"].run is None and hist.state["lane-a"].pending == ()
    closed_subjects: list[Any] = []
    for n, ws in enumerate(("w-hist-1", "w-hist-2", "w-hist-3"), start=1):
        tid, rid = f"task-hist-{n}", f"run-hist-{n}"
        closed_subjects += [
            Task(
                id=tid,
                wait=None,
                title=f"historical {n}",
                ask="ask-1",
                lane="lane-a",
                brief="historical",
                role="builder",
                outcome="lost",
            ),
            Run(
                id=rid,
                wait=None,
                role="builder",
                about=tid,
                lane="lane-a",
                host=f"m-{n}",
                workspace=ws,
                stream=f"/s/hist-{n}.jsonl",
                outcome="lost",
                finished=float(n),
            ),
        ]
    hist.state = hist.state.put(*closed_subjects)
    hist_ids = [s.id for s in closed_subjects]
    before = {id: hist.state[id] for id in hist_ids}
    upgrade_effects = hist("daemon.started", "daemon")
    assert not any(e.kind in ("host.release", "run.start") for e in upgrade_effects)
    assert not list(hist.state.of(Release))
    assert {id: hist.state[id] for id in hist_ids} == before
    assert hist.state["lane-a"].run is None and hist.state["lane-a"].pending == ()

    # 6. Late starts respect live/retrying workspace ownership, emit immediate stop+release when unheld, and ignore
    # missing streams or duplicates without recording workspace on closed runs.
    sl = routed()
    sl("budget.configured", BUDGET, **(DEFAULT | {"caps": 6}))
    sl("task", "ask-1", brief="owner task")
    t_own = f"task-{sl.state.seq}"
    [r_own] = [r for r in sl.state.live(Run) if r.about == t_own]
    sl("run.started", r_own.id, host="m-1", workspace="w-held", stream="/s/own.jsonl", pid=7)
    late_runs: list[str] = []
    for label in ("live-held", "retry-held", "unheld"):
        sl("task", "ask-1", brief=f"late {label}")
        t_late = f"task-{sl.state.seq}"
        [r_late] = [r for r in sl.state.live(Run) if r.about == t_late]
        late_runs.append(r_late.id)
    sl.at = RUN_LEASE
    for rid in late_runs:
        sl("deadline.fired", rid, deadline=RUN_LEASE)
    r_live_held, r_retry_held, r_unheld = late_runs

    # Missing stream on late start is a no-op with no defect.
    assert sl("run.started", r_live_held, host="m-1", workspace="w-free") == []
    assert "run.started:KeyError" not in sl.state.defects
    # Workspace held by live run stops the late attach but blocks release and creates no Release subject.
    live_effs = sl("run.started", r_live_held, host="m-1", workspace="w-held", stream="/s/late-1.jsonl", pid=8)
    assert live_effs == [Effect("run.stop", {"run": r_live_held})]
    assert f"release-{r_live_held}" not in sl.state.subjects and sl.state[r_live_held].workspace is None
    # Workspace held by retrying open task (r_own lost, t_own still open) also stops the late attach and blocks release.
    sl.at += 10.0
    sl("run.ended", r_own.id, outcome="lost")
    retry_effs = sl("run.started", r_retry_held, host="m-1", workspace="w-held", stream="/s/late-2.jsonl", pid=9)
    assert retry_effs == [Effect("run.stop", {"run": r_retry_held})]
    assert f"release-{r_retry_held}" not in sl.state.subjects and sl.state[r_retry_held].workspace is None
    # Unheld workspace stops and releases immediately once; duplicate late start is a no-op.
    free_effs = sl("run.started", r_unheld, host="m-1", workspace="w-free", stream="/s/late-3.jsonl", pid=10)
    assert free_effs == [
        Effect("run.stop", {"run": r_unheld}),
        Effect("host.release", {"release": f"release-{r_unheld}", "stream": "/s/late-3.jsonl"}),
    ]
    assert sl.state[f"release-{r_unheld}"].open and sl.state[r_unheld].workspace is None
    assert sl("run.started", r_unheld, host="m-1", workspace="w-free", stream="/s/late-3.jsonl", pid=10) == []


def test_start_failure_hands_newly_claimed_workspace_to_release_and_handles_closed_races_and_guards() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. Open worker and box job start failure with positively identified (stream, workspace) hands off to Release.
    for role, extra in (("builder", {}), ("job", {"needs": {"command": "pytest"}})):
        s = routed()
        s("task", "ask-1", brief=f"start fail {role}", role=role, **extra)
        [r1] = [r for r in s.state.live(Run) if r.about == "task-3"]
        effs = s(
            "run.ended", r1.id, outcome="unstarted", result="RuntimeError: keys", stream="/s/1.jsonl", workspace="w-1"
        )
        assert releases(effs) == [Effect("host.release", {"release": f"release-{r1.id}", "stream": "/s/1.jsonl"})]
        rel = s.state[f"release-{r1.id}"]
        assert rel.open and rel.stream == "/s/1.jsonl" and rel.workspace == "w-1"
        assert s.state[r1.id].stream == "/s/1.jsonl" and s.state[r1.id].workspace is None
        # Retry via deadline.fired preserves Release.workspace.
        s.at = rel.wait.deadline
        assert releases(s("deadline.fired", rel.id, deadline=s.at)) == [
            Effect("host.release", {"release": rel.id, "stream": "/s/1.jsonl"})
        ]
        assert s.state[rel.id].workspace == "w-1" and s.state[rel.id].tries == 1
        # Duplicate run.ended is a no-op.
        assert s("run.ended", r1.id, outcome="unstarted", stream="/s/1.jsonl", workspace="w-1") == []

    # 2. Missing/invalid target or non-box role never creates an ownerless Release.
    for bad in ({"stream": "/s/bad.jsonl"}, {"stream": "/s/bad.jsonl", "workspace": ""}, {"workspace": "w-1"}):
        sb = routed()
        sb("task", "ask-1", brief="bad target")
        [r1] = [r for r in sb.state.live(Run) if r.about == "task-3"]
        assert releases(sb("run.ended", r1.id, outcome="unstarted", **bad)) == []
        assert not list(sb.state.of(Release)) and sb.state[r1.id].stream is None
    for role, extra in (
        ("operator", {}),
        ("implement", {"repo": "o/r"}),
        ("job", {"needs": {"command": "ls", "host": "local"}}),
    ):
        sn = routed()
        sn("task", "ask-1", brief=f"non-box {role}", role=role, **extra)
        [r1] = [r for r in sn.state.live(Run) if r.about == "task-3"]
        assert releases(sn("run.ended", r1.id, outcome="unstarted", stream="/s/n.jsonl", workspace="w-1")) == []
        assert not list(sn.state.of(Release)) and sn.state[r1.id].stream is None

    # 3. Shared workspace owned by another live run or retrying task is spared.
    sh = routed()
    sh("task", "ask-1", brief="owner")
    t_own = f"task-{sh.state.seq}"
    [r_own] = [r for r in sh.state.live(Run) if r.about == t_own]
    sh("run.started", r_own.id, host="m-1", workspace="w-shared", stream="/s/own.jsonl", pid=7)
    sh("task", "ask-1", brief="contender")
    t_other = f"task-{sh.state.seq}"
    [r_other] = [r for r in sh.state.live(Run) if r.about == t_other]
    assert releases(sh("run.ended", r_other.id, outcome="unstarted", stream="/s/o.jsonl", workspace="w-shared")) == []
    assert not list(sh.state.of(Release))

    # 4. Races against already-closed runs (timeout, stop, closed-with-spend) preserve outcome/spend and release once.
    st = routed()
    st("task", "ask-1", brief="timeout race")
    st.at = RUN_LEASE
    st("deadline.fired", "run-3", deadline=RUN_LEASE)
    assert not st.state["run-3"].open and st.state["run-3"].outcome == "lost" and st.state["run-3"].stream is None
    race_effs = st(
        "run.ended", "run-3", outcome="unstarted", result="RuntimeError: late", stream="/s/3.jsonl", workspace="w-1"
    )
    assert race_effs == [Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})]
    assert st.state["run-3"].outcome == "lost" and st.state["run-3"].result == "lost: run never started"
    assert st.state["run-3"].workspace is None and st.state["release-run-3"].workspace == "w-1"
    assert st("run.ended", "run-3", outcome="unstarted", stream="/s/3.jsonl", workspace="w-1") == []
    assert st("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=9) == []

    ss = routed()
    ss("task", "ask-1", brief="stop race")
    ss("task.stopped", "task-3", run="run-2", why="cancel")
    ss("run.ended", "run-3", outcome="stopped", result="stopped: cancel")
    stop_race = ss(
        "run.ended", "run-3", outcome="unstarted", result="RuntimeError: late", stream="/s/s.jsonl", workspace="w-s"
    )
    assert stop_race == [Effect("host.release", {"release": "release-run-3", "stream": "/s/s.jsonl"})]
    assert ss.state["run-3"].outcome == "stopped" and ss.state["run-3"].result == "stopped: cancel"
    assert ss.state["run-3"].workspace is None and ss.state["release-run-3"].workspace == "w-s"

    sp = routed()
    sp("task", "ask-1", brief="spend race")
    sp.at = 50.0
    sp("run.ended", "run-3", outcome="ok", dollars=1.75, tokens={"claude/input": 100}, result="done")
    spend_race = sp("run.ended", "run-3", outcome="unstarted", dollars=0.0, stream="/s/p.jsonl", workspace="w-p")
    assert spend_race == [Effect("host.release", {"release": "release-run-3", "stream": "/s/p.jsonl"})]
    assert sp.state["run-3"].outcome == "ok" and sp.state["run-3"].dollars == 1.75
    assert sp.state["run-3"].tokens == {"claude/input": 100} and sp.state["run-3"].result == "done"
    assert sp.state["run-3"].finished == 50.0 and sp.state["run-3"].workspace is None
    # Already-streamed closed run ignores late run.ended completely.
    sp2 = routed()
    sp2("task", "ask-1", brief="streamed spend")
    sp2("run.started", "run-3", host="m-1", workspace="w-ok", stream="/s/ok.jsonl", pid=7)
    sp2("run.ended", "run-3", outcome="ok", dollars=2.0, tokens={"claude/input": 200})
    sp2("host.released", "release-run-3", host="m-1", workspace="w-ok")
    assert sp2("run.ended", "run-3", outcome="unstarted", stream="/s/late.jsonl", workspace="w-late") == []
    assert sp2.state["run-3"].dollars == 2.0 and not list(sp2.state.of(Release))


def test_headerless_start_failure_and_held_workspace_release_semantics() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. Headerless ENOSPC handoff (stream="", workspace="w-1") creates durable Release for both builder and box job.
    for role, extra in (("builder", {}), ("job", {"needs": {"command": "pytest"}})):
        s = routed()
        s("task", "ask-1", brief=f"enospc {role}", role=role, **extra)
        [r1] = [r for r in s.state.live(Run) if r.about == "task-3"]
        effs = s("run.ended", r1.id, outcome="unstarted", result="OSError: ENOSPC", stream="", workspace="w-1")
        assert releases(effs) == [Effect("host.release", {"release": f"release-{r1.id}", "stream": ""})]
        rel = s.state[f"release-{r1.id}"]
        assert rel.open and rel.stream == "" and rel.workspace == "w-1"
        assert s.state[r1.id].stream == "" and s.state[r1.id].workspace is None
        s.at = rel.wait.deadline
        assert releases(s("deadline.fired", rel.id, deadline=s.at)) == [
            Effect("host.release", {"release": rel.id, "stream": ""})
        ]
        assert s.state[rel.id].stream == "" and s.state[rel.id].workspace == "w-1" and s.state[rel.id].tries == 1
        s("host.released", rel.id, host=None, workspace="w-1")
        assert rel.id not in s.state.subjects
        # Duplicate run.ended and late run.started after host.released remain no-ops because r1.stream is "" not None.
        assert s("run.ended", r1.id, outcome="unstarted", stream="", workspace="w-1") == []
        assert s("run.started", r1.id, host="m-1", workspace="w-1", stream="/s/late.jsonl", pid=9) == []

    # 2. Closed-run race with headerless handoff preserves outcome/spend and releases once.
    sc = routed()
    sc("task", "ask-1", brief="closed enospc race")
    sc.at = RUN_LEASE
    sc("deadline.fired", "run-3", deadline=RUN_LEASE)
    race = sc("run.ended", "run-3", outcome="unstarted", result="OSError: ENOSPC", stream="", workspace="w-1")
    assert race == [Effect("host.release", {"release": "release-run-3", "stream": ""})]
    assert sc.state["run-3"].outcome == "lost" and sc.state["run-3"].stream == ""
    assert sc.state["release-run-3"].workspace == "w-1"
    sc("host.released", "release-run-3", host=None, workspace="w-1")
    assert sc("run.ended", "run-3", outcome="unstarted", stream="", workspace="w-1") == []

    # 3. Closing task on 2nd unstarted with headerless fresh w-2 while r1 retains w-1 releases both w-2 and w-1.
    sb = routed()
    sb("task", "ask-1", brief="both released")
    sb("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    sb.at = 10.0
    sb("run.ended", "run-3", outcome="lost")
    [r2] = [r for r in sb.state.live(Run) if r.about == "task-3"]
    sb.at = 20.0
    sb("run.ended", r2.id, outcome="unstarted")
    [r3] = [r for r in sb.state.live(Run) if r.about == "task-3"]
    sb.at = 30.0
    both = releases(sb("run.ended", r3.id, outcome="unstarted", result="OSError: ENOSPC", stream="", workspace="w-2"))
    assert both == [
        Effect("host.release", {"release": f"release-{r3.id}", "stream": ""}),
        Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"}),
    ]
    assert sb.state[f"release-{r3.id}"].workspace == "w-2" and sb.state["release-run-3"].workspace == "w-1"

    # 4. run.held with fresh claimed workspace releases durably without colliding with later completion or cap.
    for role, extra in (("builder", {}), ("job", {"needs": {"command": "pytest"}})):
        sh = Story()
        sh("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 1.0}, meta=0.15, zone=DEFAULT["zone"])
        sh("owner.said", "C1/1.0", text="ship", channel="C1")
        sh("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
        sh("task", "ask-2", brief=f"hold {role}", role=role, **extra)
        tid = f"task-{sh.state.seq}"
        [r1] = [r for r in sh.state.live(Run) if r.about == tid]
        sh("run.ended", "run-3", outcome="ok", dollars=1.0)
        base_data = {"run": r1.id, "role": role, "about": tid, "lane": "lane-a"}
        held_effs = sh("run.held", r1.id, **base_data, stream="/s/h.jsonl", workspace="w-held")
        rel_id = f"release-{r1.id}.{sh.state.seq}"
        assert releases(held_effs) == [Effect("host.release", {"release": rel_id, "stream": "/s/h.jsonl"})]
        assert sh.state[rel_id].open and sh.state[rel_id].workspace == "w-held"
        assert sh.state[r1.id].held == base_data and sh.state[r1.id].wait == until(BUDGET)
        assert sh.state[r1.id].stream is None and sh.state[r1.id].workspace is None
        # While w-held release stays open, raising ceiling launches r1 on w-2 and finishes with a separate Release.
        sh("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 10.0}, meta=0.15, zone=DEFAULT["zone"])
        assert sh.state[r1.id].held is None
        sh("run.started", r1.id, host="m-2", workspace="w-2", stream="/s/new.jsonl", pid=8)
        done_effs = sh("run.ended", r1.id, outcome="ok")
        assert releases(done_effs) == [
            Effect("host.release", {"release": f"release-{r1.id}", "stream": "/s/new.jsonl"})
        ]
        assert sh.state[rel_id].workspace == "w-held" and sh.state[f"release-{r1.id}"].workspace == "w-2"

    # 5. Stopped task before run.held releases claimed workspace without re-holding; non-box roles release nothing.
    st = routed()
    st("task", "ask-1", brief="stop before hold")
    st("task.stopped", "task-3", run="run-2", why="cancel")
    held_stop = st(
        "run.held",
        "run-3",
        run="run-3",
        role="builder",
        about="task-3",
        lane="lane-a",
        stream="/s/hs.jsonl",
        workspace="w-stop",
    )
    rel_stop = f"release-run-3.{st.state.seq}"
    assert held_stop == [Effect("host.release", {"release": rel_stop, "stream": "/s/hs.jsonl"})]
    assert st.state["run-3"].held is None and st.state[rel_stop].workspace == "w-stop"

    for role, extra in (
        ("operator", {}),
        ("implement", {"repo": "o/r"}),
        ("job", {"needs": {"command": "ls", "host": "local"}}),
    ):
        sn = routed()
        sn("task", "ask-1", brief=f"non-box hold {role}", role=role, **extra)
        [r1] = [r for r in sn.state.live(Run) if r.about == "task-3"]
        assert (
            releases(
                sn(
                    "run.held",
                    r1.id,
                    run=r1.id,
                    role=role,
                    about="task-3",
                    lane="lane-a",
                    stream="/s/x.jsonl",
                    workspace="w-1",
                )
            )
            == []
        )
        assert not list(sn.state.of(Release))


def test_overlapping_release_claims_deduplicate_in_either_order_and_preserve_new_lifetimes_and_transfers() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. release-{run}.{seq} first, then overlapping run.ended / run.held / closed run.started while open or dropped.
    for after_drop in (False, True):
        s = Story()
        s("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 1.0}, meta=0.15, zone=DEFAULT["zone"])
        s("owner.said", "C1/1.0", text="ship", channel="C1")
        s("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
        s("task", "ask-2", brief="overlap held->ended")
        tid = f"task-{s.state.seq}"
        [r1] = [r for r in s.state.live(Run) if r.about == tid]
        s("run.ended", "run-3", outcome="ok", dollars=1.0)
        base = {"run": r1.id, "role": "builder", "about": tid, "lane": "lane-a"}
        held_effs = s("run.held", r1.id, **base, stream="/s/h.jsonl", workspace="w-1")
        rel_seq = f"release-{r1.id}.{s.state.seq}"
        assert releases(held_effs) == [Effect("host.release", {"release": rel_seq, "stream": "/s/h.jsonl"})]
        assert s.state[rel_seq].seq == s.state.seq
        if after_drop:
            s("host.released", rel_seq, host="m-1", workspace="w-1")
            assert rel_seq not in s.state.subjects
        # Duplicate run.held, overlapping run.ended (stream/headerless), and closed late run.started do not re-release.
        assert releases(s("run.held", r1.id, **base, stream="/s/h.jsonl", workspace="w-1")) == []
        assert releases(s("run.ended", r1.id, outcome="unstarted", stream="", workspace="w-1")) == []
        assert releases(s("run.ended", r1.id, outcome="unstarted", stream="/s/h.jsonl", workspace="w-1")) == []
        assert releases(s("run.started", r1.id, host="m-1", workspace="w-1", stream="/s/h.jsonl", pid=9)) == []
        assert f"release-{r1.id}" not in s.state.subjects

    # 2. Reverse order: release-{run} first (both open and after drop), then run.held never adds release-{run}.{seq}.
    for after_drop in (False, True):
        sr = routed()
        sr("task", "ask-1", brief="overlap ended->held")
        [r1] = [r for r in sr.state.live(Run) if r.about == "task-3"]
        effs = sr("run.ended", r1.id, outcome="unstarted", stream="/s/1.jsonl", workspace="w-1")
        assert releases(effs) == [Effect("host.release", {"release": f"release-{r1.id}", "stream": "/s/1.jsonl"})]
        if after_drop:
            sr("host.released", f"release-{r1.id}", host="m-1", workspace="w-1")
        held = sr(
            "run.held",
            r1.id,
            run=r1.id,
            role="builder",
            about="task-3",
            lane="lane-a",
            stream="/s/1.jsonl",
            workspace="w-1",
        )
        assert releases(held) == []
        assert [rel.id for rel in sr.state.of(Release)] == ([] if after_drop else [f"release-{r1.id}"])

    # 3. Another run claiming the same workspace while a Release is already open does not open a second Release,
    # and releasing either member of an existing overlapping pair drops both for w-1 without touching w-2.
    for winner in ("release-run-3", "release-run-3.10"):
        sp = routed()
        sp("task", "ask-1", brief="pair")
        rel_a = Release(id="release-run-3", wait=Wait(deadline=120.0), stream="/s/3.jsonl", workspace="w-1", seq=3)
        rel_b = Release(id="release-run-3.10", wait=Wait(deadline=120.0), stream="/s/3.jsonl", workspace="w-1", seq=10)
        rel_other = Release(id="release-run-9", wait=Wait(deadline=120.0), stream="/s/9.jsonl", workspace="w-2", seq=9)
        sp.state = sp.state.put(rel_a, rel_b, rel_other)
        sp("host.released", winner, host="m-1", workspace="w-1")
        assert "release-run-3" not in sp.state.subjects and "release-run-3.10" not in sp.state.subjects
        assert sp.state["release-run-9"].open and sp.state["release-run-9"].workspace == "w-2"

    # 4. Stale host.released (including shared=True) is a strict no-op and never touches a newer lifetime's Release.
    ss = routed()
    ss("task", "ask-1", brief="first life")
    ss("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    ss("run.ended", "run-3", outcome="ok")
    rel3_seq = ss.state["release-run-3"].seq
    ss.at = ss.state["release-run-3"].wait.deadline
    ss("deadline.fired", "release-run-3", deadline=ss.at)
    assert ss.state["release-run-3"].seq > rel3_seq and ss.state["release-run-3"].tries == 1
    ss("host.released", "release-run-3", host="m-1", workspace="w-1")
    assert "release-run-3" not in ss.state.subjects
    ss("task", "ask-1", brief="second life")
    t2 = f"task-{ss.state.seq}"
    [r2] = [r for r in ss.state.live(Run) if r.about == t2]
    ss("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/new.jsonl", pid=8)
    ss("run.ended", r2.id, outcome="ok")
    before_stale = ss.state
    assert ss("host.released", "release-run-3", host="m-1", workspace="w-1", shared=True) == []
    assert ss.state.subjects == before_stale.subjects
    assert ss.state[f"release-{r2.id}"].open and ss.state[f"release-{r2.id}"].workspace == "w-1"

    # 5. Legitimate new lifetime after unhold: recycled w-1 name still releases on end, headerless fail, or second hold.
    for mode in ("normal", "headerless-fail", "second-hold"):
        sl = Story()
        sl("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 1.0}, meta=0.15, zone=DEFAULT["zone"])
        sl("owner.said", "C1/1.0", text="ship", channel="C1")
        sl("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
        sl("task", "ask-2", brief=f"new life {mode}")
        tid = f"task-{sl.state.seq}"
        [r1] = [r for r in sl.state.live(Run) if r.about == tid]
        sl("run.ended", "run-3", outcome="ok", dollars=1.0)
        base = {"run": r1.id, "role": "builder", "about": tid, "lane": "lane-a"}
        sl("run.held", r1.id, **base, stream="/s/h1.jsonl", workspace="w-1")
        first_rel = f"release-{r1.id}.{sl.state.seq}"
        sl("host.released", first_rel, host="m-1", workspace="w-1")
        # Raise ceiling -> unholds r1 and starts a new launch lifetime.
        sl("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 10.0}, meta=0.15, zone=DEFAULT["zone"])
        assert sl.state[r1.id].held is None and sl.state[r1.id].handed == frozenset()
        if mode == "normal":
            sl("run.started", r1.id, host="m-1", workspace="w-1", stream="/s/h2.jsonl", pid=8)
            assert releases(sl("run.ended", r1.id, outcome="ok")) == [
                Effect("host.release", {"release": f"release-{r1.id}", "stream": "/s/h2.jsonl"})
            ]
        elif mode == "headerless-fail":
            assert releases(sl("run.ended", r1.id, outcome="unstarted", stream="", workspace="w-1")) == [
                Effect("host.release", {"release": f"release-{r1.id}", "stream": ""})
            ]
        else:
            sl("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 1.0}, meta=0.15, zone=DEFAULT["zone"])
            effs2 = sl("run.held", r1.id, **base, stream="/s/h2.jsonl", workspace="w-1")
            second_rel = f"release-{r1.id}.{sl.state.seq}"
            assert second_rel != first_rel
            assert releases(effs2) == [Effect("host.release", {"release": second_rel, "stream": "/s/h2.jsonl"})]

    # 6. Ownership transfer: live run starting on w-1 retires open Release for w-1 without disturbing w-2,
    # and the new live owner releases w-1 when it ends.
    st = routed()
    st("task", "ask-1", brief="first owner")
    st("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    st("run.ended", "run-3", outcome="ok")
    st("task", "ask-1", brief="other ws")
    t_other = f"task-{st.state.seq}"
    [r_other] = [r for r in st.state.live(Run) if r.about == t_other]
    st("run.started", r_other.id, host="m-2", workspace="w-2", stream="/s/other.jsonl", pid=8)
    st("run.ended", r_other.id, outcome="ok")
    st("task", "ask-1", brief="new owner")
    t_new = f"task-{st.state.seq}"
    [r_new] = [r for r in st.state.live(Run) if r.about == t_new]
    assert st.state["release-run-3"].open and st.state[f"release-{r_other.id}"].open
    st("run.started", r_new.id, host="m-1", workspace="w-1", stream="/s/new.jsonl", pid=9)
    assert "release-run-3" not in st.state.subjects
    assert st.state[f"release-{r_other.id}"].open and st.state[f"release-{r_other.id}"].workspace == "w-2"
    assert releases(st("run.ended", r_new.id, outcome="ok")) == [
        Effect("host.release", {"release": f"release-{r_new.id}", "stream": "/s/new.jsonl"})
    ]


def test_retained_workspace_late_start_and_claim_paths_never_reopen_release_or_hide_fresh_ownership() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. P1: R1 lost keeping w-1; R2 ends before stream via Stop or Mac sleep (RUN_LEASE timeout), releasing R1 w-1.
    # Late R2 run.started, run.ended (streamed or headerless), or run.held with w-1 never reopens a Release,
    # while a different workspace w-2 on late R2 still releases.
    for close_via in ("stop", "sleep"):
        for late_kind in ("started", "ended-stream", "ended-headerless", "held"):
            s = routed()
            s("task", "ask-1", brief=f"{close_via}-{late_kind}")
            s("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
            s.at = 10.0
            assert releases(s("run.ended", "run-3", outcome="lost")) == []
            [r2] = [r for r in s.state.live(Run) if r.about == "task-3"]
            if close_via == "stop":
                s("task.stopped", "task-3", run="run-2", why="stop retry before stream")
                s.at = 20.0
                rel_effs = releases(s("run.ended", r2.id, outcome="stopped"))
            else:
                s.at = r2.wait.deadline
                rel_effs = releases(s("deadline.fired", r2.id, deadline=s.at))
            assert rel_effs == [Effect("host.release", {"release": "release-run-3", "stream": "/s/1.jsonl"})]
            s("host.released", "release-run-3", host="m-1", workspace="w-1")
            assert not list(s.state.of(Release))

            if late_kind == "started":
                late = s("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/2.jsonl", pid=8)
                assert late == [Effect("run.stop", {"run": r2.id})]
                assert s.state[r2.id].stream == "/s/2.jsonl" and s.state[r2.id].workspace is None
            elif late_kind == "ended-stream":
                assert s("run.ended", r2.id, outcome="unstarted", stream="/s/2.jsonl", workspace="w-1") == []
            elif late_kind == "ended-headerless":
                assert s("run.ended", r2.id, outcome="unstarted", stream="", workspace="w-1") == []
            else:
                base = {"run": r2.id, "role": "builder", "about": "task-3", "lane": "lane-a"}
                assert s("run.held", r2.id, **base, stream="/s/2.jsonl", workspace="w-1") == []
            assert not list(s.state.of(Release))

        # Other workspace (w-2) on late R2 after R1 w-1 was released still opens a Release for w-2.
        so = routed()
        so("task", "ask-1", brief=f"{close_via}-other-ws")
        so("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
        so.at = 10.0
        so("run.ended", "run-3", outcome="lost")
        [r2] = [r for r in so.state.live(Run) if r.about == "task-3"]
        if close_via == "stop":
            so("task.stopped", "task-3", run="run-2", why="stop")
            so.at = 20.0
            so("run.ended", r2.id, outcome="stopped")
        else:
            so.at = r2.wait.deadline
            so("deadline.fired", r2.id, deadline=so.at)
        so("host.released", "release-run-3", host="m-1", workspace="w-1")
        late_other = so("run.started", r2.id, host="m-2", workspace="w-2", stream="/s/2.jsonl", pid=8)
        assert releases(late_other) == [Effect("host.release", {"release": f"release-{r2.id}", "stream": "/s/2.jsonl"})]
        assert so.state[f"release-{r2.id}"].workspace == "w-2"

    # 2. Multi-attempt preservation: late R2 run.started while task-3 is still open (R3 live) never shadows R1's
    # retained w-1, and late R2 run.started after R3 took over and released w-1 never reopens a Release.
    for r3_runs_w1 in (False, True):
        sm = routed()
        sm("task", "ask-1", brief=f"three-attempts-{r3_runs_w1}")
        sm("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
        sm.at = 10.0
        sm("run.ended", "run-3", outcome="lost")
        [r2] = [r for r in sm.state.live(Run) if r.about == "task-3"]
        sm.at = 20.0
        assert releases(sm("run.ended", r2.id, outcome="unstarted")) == []
        [r3] = [r for r in sm.state.live(Run) if r.about == "task-3"]
        if not r3_runs_w1:
            assert sm("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/2.jsonl", pid=8) == [
                Effect("run.stop", {"run": r2.id})
            ]
            assert not list(sm.state.of(Release))
            sm.at = 30.0
            assert releases(sm("run.ended", r3.id, outcome="unstarted")) == [
                Effect("host.release", {"release": "release-run-3", "stream": "/s/1.jsonl"})
            ]
            sm("host.released", "release-run-3", host="m-1", workspace="w-1")
            assert sm("run.started", r3.id, host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=9) == [
                Effect("run.stop", {"run": r3.id})
            ]
        else:
            sm("run.started", r3.id, host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=9)
            sm.at = 30.0
            assert releases(sm("run.ended", r3.id, outcome="ok")) == [
                Effect("host.release", {"release": f"release-{r3.id}", "stream": "/s/3.jsonl"})
            ]
            sm("host.released", f"release-{r3.id}", host="m-1", workspace="w-1")
            assert sm("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/2.jsonl", pid=8) == [
                Effect("run.stop", {"run": r2.id})
            ]
        assert not list(sm.state.of(Release))

    # 3. Streamed pre-start failure on fresh w-2 in R2 releases w-2 without shadowing R1's retained w-1 for R3.
    sf = routed()
    sf("task", "ask-1", brief="fresh w-2 then retained w-1")
    sf("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
    sf.at = 10.0
    sf("run.ended", "run-3", outcome="lost")
    [r2] = [r for r in sf.state.live(Run) if r.about == "task-3"]
    sf.at = 20.0
    assert releases(sf("run.ended", r2.id, outcome="unstarted", stream="/s/2.jsonl", workspace="w-2")) == [
        Effect("host.release", {"release": f"release-{r2.id}", "stream": "/s/2.jsonl"})
    ]
    sf("host.released", f"release-{r2.id}", host="m-2", workspace="w-2")
    [r3] = [r for r in sf.state.live(Run) if r.about == "task-3"]
    sf.at = 30.0
    assert releases(sf("run.ended", r3.id, outcome="unstarted")) == [
        Effect("host.release", {"release": "release-run-3", "stream": "/s/1.jsonl"})
    ]

    # 4. Fresh ownership and legitimate retries are never hidden:
    # (a) Recycled w-1 on a different task still releases on late start.
    # (b) Recycled w-1 on the same task after non-retained R1 (unstarted or job lost) still releases on late start.
    # (c) Recycled w-1 on R3 after R2 started on w-1 and ended unstarted (superseding R1) still releases on late start.
    sd = routed()
    sd("task", "ask-1", brief="task-a")
    sd("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/a1.jsonl", pid=7)
    sd.at = 10.0
    sd("run.ended", "run-3", outcome="lost")
    [ra2] = [r for r in sd.state.live(Run) if r.about == "task-3"]
    sd.at = ra2.wait.deadline
    sd("deadline.fired", ra2.id, deadline=sd.at)
    sd("host.released", "release-run-3", host="m-1", workspace="w-1")
    sd("task", "ask-1", brief="task-b")
    tb = f"task-{sd.state.seq}"
    [rb1] = [r for r in sd.state.live(Run) if r.about == tb]
    sd.at = rb1.wait.deadline
    sd("deadline.fired", rb1.id, deadline=sd.at)
    assert releases(sd("run.started", rb1.id, host="m-1", workspace="w-1", stream="/s/b1.jsonl", pid=9)) == [
        Effect("host.release", {"release": f"release-{rb1.id}", "stream": "/s/b1.jsonl"})
    ]

    for role, extra, first_out in (
        ("builder", {}, "unstarted"),
        ("job", {"needs": {"command": "echo hi"}}, "lost"),
    ):
        snr = routed()
        snr("task", "ask-1", brief=f"non-retained-{role}", role=role, **extra)
        [r1] = [r for r in snr.state.live(Run) if r.about == "task-3"]
        snr("run.started", r1.id, host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
        snr.at = 10.0
        snr("run.ended", r1.id, outcome=first_out)
        snr("host.released", f"release-{r1.id}", host="m-1", workspace="w-1")
        [r2] = [r for r in snr.state.live(Run) if r.about == "task-3"]
        snr.at = r2.wait.deadline
        snr("deadline.fired", r2.id, deadline=snr.at)
        assert releases(snr("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/2.jsonl", pid=8)) == [
            Effect("host.release", {"release": f"release-{r2.id}", "stream": "/s/2.jsonl"})
        ]

    ssup = routed()
    ssup("task", "ask-1", brief="superseded-recycled")
    ssup("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
    ssup.at = 10.0
    ssup("run.ended", "run-3", outcome="lost")
    [r2] = [r for r in ssup.state.live(Run) if r.about == "task-3"]
    ssup("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/2.jsonl", pid=8)
    ssup.at = 20.0
    assert releases(ssup("run.ended", r2.id, outcome="unstarted")) == [
        Effect("host.release", {"release": f"release-{r2.id}", "stream": "/s/2.jsonl"})
    ]
    ssup("host.released", f"release-{r2.id}", host="m-1", workspace="w-1")
    [r3] = [r for r in ssup.state.live(Run) if r.about == "task-3"]
    ssup.at = r3.wait.deadline
    ssup("deadline.fired", r3.id, deadline=ssup.at)
    assert releases(ssup("run.started", r3.id, host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=9)) == [
        Effect("host.release", {"release": f"release-{r3.id}", "stream": "/s/3.jsonl"})
    ]

    # (d) Open R2 run.held with R1's retained w-1 keeps w-1 retained while held; unholding and finishing releases once.
    sh = Story()
    sh("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 1.0}, meta=0.15, zone=DEFAULT["zone"])
    sh("owner.said", "C1/1.0", text="ship", channel="C1")
    sh("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    sh("task", "ask-2", brief="held retained")
    th = f"task-{sh.state.seq}"
    [rh1] = [r for r in sh.state.live(Run) if r.about == th]
    sh("run.started", rh1.id, host="m-1", workspace="w-1", stream="/s/h1.jsonl", pid=7)
    sh.at = 10.0
    sh("run.ended", rh1.id, outcome="lost", dollars=1.0)
    [rh2] = [r for r in sh.state.live(Run) if r.about == th]
    base_h = {"run": rh2.id, "role": "builder", "about": th, "lane": "lane-a"}
    assert releases(sh("run.held", rh2.id, **base_h, stream="/s/h2.jsonl", workspace="w-1")) == []
    assert not list(sh.state.of(Release)) and sh.state[rh2.id].held == base_h
    sh("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 10.0}, meta=0.15, zone=DEFAULT["zone"])
    sh("run.started", rh2.id, host="m-1", workspace="w-1", stream="/s/h2.jsonl", pid=8)
    assert releases(sh("run.ended", rh2.id, outcome="ok")) == [
        Effect("host.release", {"release": f"release-{rh2.id}", "stream": "/s/h2.jsonl"})
    ]


def test_host_unreleased_defect_signals_only_at_threshold_across_repeated_failed_retries() -> None:
    s = routed()
    s("task", "ask-1", brief="stuck release")
    s("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/3.jsonl", pid=7)
    s("run.ended", "run-3", outcome="ok")
    emitted = 0
    for n in range(1, 9):
        s("effect.failed", f"10.{n}", kind="host.release", error="RuntimeError('destroy failed')")
        s.at = s.state["release-run-3"].wait.deadline
        effs = [e for e in s("deadline.fired", "release-run-3", deadline=s.at) if e.kind == "host.release"]
        assert effs == [Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})]
        emitted += len(effs)
        assert s.state["release-run-3"].tries == n
        assert s.state.defects.get("host.unreleased", 0) == (0 if n < RELEASE_TRIES else 1)
    assert emitted == 8 and s.state.defects["host.unreleased"] == 1
    assert not [a for a in s.state.of(Ask) if "host.unreleased" in a.words]

    # A second distinct stuck release still contributes its own threshold signal.
    s("task", "ask-1", brief="second stuck release")
    t2 = f"task-{s.state.seq}"
    [r2] = [r for r in s.state.live(Run) if r.about == t2]
    s("run.started", r2.id, host="m-2", workspace="w-2", stream="/s/4.jsonl", pid=8)
    s("run.ended", r2.id, outcome="ok")
    for n in range(1, RELEASE_TRIES + 2):
        s("effect.failed", f"20.{n}", kind="host.release", error="RuntimeError('destroy failed')")
        s.at = s.state[f"release-{r2.id}"].wait.deadline
        s("deadline.fired", f"release-{r2.id}", deadline=s.at)
    assert s.state.defects["host.unreleased"] == 2


def test_workspace_held_one_pass_preserves_semantics_and_scales_at_60_live_tasks_60k_subjects() -> None:
    # 1. Semantic equivalence against live-owner and latest-eligible-retained rules.
    def ref_held(st: State, ws: str | None) -> bool:
        live = (r.workspace for r in st.live(Run))
        return bool(ws) and (ws in live or any((k := retained(st, t.id)) and k.workspace == ws for t in st.live(Task)))

    subjects: dict[str, Any] = {
        # Live task with older lost w-sup superseded by newer ok w-ok -> neither held.
        "task-1": Task(id="task-1", wait=OWNER, ask="ask-1", lane="lane-a", brief="sup"),
        "run-1": Run(
            id="run-1",
            wait=None,
            role="builder",
            about="task-1",
            lane="lane-a",
            host="m-1",
            workspace="w-sup",
            stream="/s/1.jsonl",
            outcome="lost",
            finished=10.0,
        ),
        "run-2": Run(
            id="run-2",
            wait=None,
            role="builder",
            about="task-1",
            lane="lane-a",
            host="m-2",
            workspace="w-ok",
            stream="/s/2.jsonl",
            outcome="ok",
            finished=20.0,
        ),
        # Live task with lost w-keep followed by ineligible streamless unstarted run -> w-keep still retained.
        "task-3": Task(id="task-3", wait=OWNER, ask="ask-1", lane="lane-a", brief="keep"),
        "run-3": Run(
            id="run-3",
            wait=None,
            role="builder",
            about="task-3",
            lane="lane-a",
            host="m-1",
            workspace="w-keep",
            stream="/s/3.jsonl",
            outcome="lost",
            finished=10.0,
        ),
        "run-4": Run(
            id="run-4",
            wait=None,
            role="builder",
            about="task-3",
            lane="lane-a",
            outcome="unstarted",
            finished=20.0,
        ),
        # Live task with older lost w-old superseded by open run on w-live -> w-live held, w-old not held.
        "task-5": Task(id="task-5", wait=OWNER, ask="ask-1", lane="lane-a", brief="live"),
        "run-5": Run(
            id="run-5",
            wait=None,
            role="builder",
            about="task-5",
            lane="lane-a",
            host="m-1",
            workspace="w-old",
            stream="/s/5.jsonl",
            outcome="lost",
            finished=10.0,
        ),
        "run-6": Run(
            id="run-6",
            wait=Wait(deadline=100.0),
            role="builder",
            about="task-5",
            lane="lane-a",
            host="m-2",
            workspace="w-live",
            stream="/s/6.jsonl",
        ),
        # Live task with lost w-handed already marked handed -> not held.
        "task-7": Task(id="task-7", wait=OWNER, ask="ask-1", lane="lane-a", brief="handed"),
        "run-7": Run(
            id="run-7",
            wait=None,
            role="builder",
            about="task-7",
            lane="lane-a",
            host="m-1",
            workspace="w-handed",
            stream="/s/7.jsonl",
            outcome="lost",
            finished=10.0,
            handed=frozenset({"w-handed"}),
        ),
        # Closed task with closed lost w-closed -> not held.
        "task-8": Task(id="task-8", wait=None, ask="ask-1", lane="lane-a", brief="closed", outcome="lost"),
        "run-8": Run(
            id="run-8",
            wait=None,
            role="builder",
            about="task-8",
            lane="lane-a",
            host="m-1",
            workspace="w-closed",
            stream="/s/8.jsonl",
            outcome="lost",
            finished=10.0,
        ),
        # Live job task with lost w-job -> non-remote, not retained.
        "task-9": Task(id="task-9", wait=OWNER, ask="ask-1", lane="lane-a", brief="job", role="job"),
        "run-9": Run(
            id="run-9",
            wait=None,
            role="job",
            about="task-9",
            lane="lane-a",
            host="m-1",
            workspace="w-job",
            stream="/s/9.jsonl",
            outcome="lost",
            finished=10.0,
        ),
        # Closed task whose run is still open on w-orphan -> held by live run.
        "task-10": Task(id="task-10", wait=None, ask="ask-1", lane="lane-a", brief="stopped", outcome="stopped"),
        "run-10": Run(
            id="run-10",
            wait=Wait(deadline=100.0),
            role="job",
            about="task-10",
            lane="lane-a",
            host="m-1",
            workspace="w-orphan",
            stream="/s/10.jsonl",
        ),
    }
    sem = State(MappingProxyType(subjects))
    expected = {
        None: False,
        "": False,
        "w-sup": False,
        "w-ok": False,
        "w-keep": True,
        "w-old": False,
        "w-live": True,
        "w-handed": False,
        "w-closed": False,
        "w-job": False,
        "w-orphan": True,
        "w-none": False,
    }
    for ws, want in expected.items():
        assert workspace_held(sem, ws) is want
        assert ref_held(sem, ws) is want

    # 2. Single-pass scaling verification at 60 live tasks / 60,000 subjects.
    big: dict[str, Any] = {}
    for i in range(1, 20_001):
        big[f"task-{i}"] = Task(id=f"task-{i}", wait=None, ask="ask-1", lane="lane-a", brief="old", outcome="ok")
        big[f"run-{i}"] = Run(
            id=f"run-{i}",
            wait=None,
            role="builder",
            about=f"task-{i}",
            lane="lane-a",
            host="m-1",
            workspace=f"old-{i}",
            stream=f"/s/{i}.jsonl",
            outcome="lost",
            finished=float(i),
        )
    for i in range(1, 19_881):
        big[f"post-{i}"] = Post(id=f"post-{i}", wait=None, about="ask-1", channel="C1", doc={"title": "p"}, at=float(i))
    for i in range(1, 61):
        n = 30_000 + i
        big[f"task-{n}"] = Task(id=f"task-{n}", wait=OWNER, ask="ask-1", lane="lane-a", brief="live")
        big[f"run-{n}"] = Run(
            id=f"run-{n}",
            wait=None,
            role="builder",
            about=f"task-{n}",
            lane="lane-a",
            host="m-1",
            workspace=f"live-{i}",
            stream=f"/s/{n}.jsonl",
            outcome="lost",
            finished=float(n),
        )

    class CountingState(State):
        passes: int = 0

        def of(self, cls: type[Any]) -> Any:
            object.__setattr__(self, "passes", self.passes + 1)
            return super().of(cls)

    big_state = CountingState(MappingProxyType(big))
    assert len(big_state.subjects) == 60_000
    assert sum(1 for _ in State.live(big_state, Task)) == 60

    object.__setattr__(big_state, "passes", 0)
    t0 = time.perf_counter()
    assert workspace_held(big_state, "absent") is False
    elapsed_ms = (time.perf_counter() - t0) * 1000
    assert big_state.passes == 1
    assert workspace_held(big_state, "live-60") is True
    assert workspace_held(big_state, "old-1") is False
    assert elapsed_ms < 100.0


def test_retained_w1_fallback_to_fresh_w2_preserves_w1_obligation_and_spares_other_owners() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. R1 retains w-1; R2 starts on fresh w-2 -> immediately opens Release for R1 w-1 and marks R1 handed.
    # Ending R2 (ok, failed, stopped, or second lost) releases w-2 without losing or re-releasing w-1.
    for end_out in ("ok", "failed", "stopped", "lost"):
        s = routed()
        s("task", "ask-1", brief=f"fallback-{end_out}")
        s("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7, kept=False)
        s.at = 10.0
        assert releases(s("run.ended", "run-3", outcome="lost")) == []
        [r2] = [r for r in s.state.live(Run) if r.about == "task-3"]
        start_effs = s("run.started", r2.id, host="m-2", workspace="w-2", stream="/s/2.jsonl", pid=8, kept=False)
        assert releases(start_effs) == [Effect("host.release", {"release": "release-run-3", "stream": "/s/1.jsonl"})]
        assert any(e.kind == "run.follow" and e.data["run"] == r2.id for e in start_effs)
        assert s.state["release-run-3"].open and s.state["release-run-3"].workspace == "w-1"
        assert s.state["run-3"].handed == frozenset({"w-1"})
        s("host.released", "release-run-3", host="m-1", workspace="w-1")
        s.at = 20.0
        assert releases(s("run.ended", r2.id, outcome=end_out)) == [
            Effect("host.release", {"release": f"release-{r2.id}", "stream": "/s/2.jsonl"})
        ]
        assert "release-run-3" not in s.state.subjects

    # 2. Task stopped while R2 starts on fresh w-2 -> stops R2 and opens Release for R1 w-1; ending R2 releases w-2.
    ss = routed()
    ss("task", "ask-1", brief="fallback-stop-race")
    ss("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7, kept=False)
    ss.at = 10.0
    ss("run.ended", "run-3", outcome="lost")
    [r2s] = [r for r in ss.state.live(Run) if r.about == "task-3"]
    ss("task.stopped", "task-3", run="run-2", why="stop during start")
    start_stopped = ss("run.started", r2s.id, host="m-2", workspace="w-2", stream="/s/2.jsonl", pid=8, kept=False)
    assert Effect("run.stop", {"run": r2s.id}) in start_stopped
    assert releases(start_stopped) == [Effect("host.release", {"release": "release-run-3", "stream": "/s/1.jsonl"})]
    ss("host.released", "release-run-3", host="m-1", workspace="w-1")
    ss.at = 20.0
    assert releases(ss("run.ended", r2s.id, outcome="stopped")) == [
        Effect("host.release", {"release": f"release-{r2s.id}", "stream": "/s/2.jsonl"})
    ]

    # 3. Another task owns w-1 (live or retained) when R2 falls back to w-2 -> never releases other owner's w-1.
    for other_mode in ("live", "retained"):
        so = routed()
        so("task", "ask-1", brief=f"other-{other_mode}-1")
        so("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7, kept=False)
        so.at = 10.0
        so("run.ended", "run-3", outcome="lost")
        [r2o] = [r for r in so.state.live(Run) if r.about == "task-3"]
        so("task", "ask-1", brief=f"other-{other_mode}-2")
        t_other = f"task-{so.state.seq}"
        [r_other] = [r for r in so.state.live(Run) if r.about == t_other]
        so("run.started", r_other.id, host="m-9", workspace="w-1", stream="/s/other.jsonl", pid=9, kept=False)
        if other_mode == "retained":
            so.at = 15.0
            so("run.ended", r_other.id, outcome="lost")
        assert (
            releases(so("run.started", r2o.id, host="m-2", workspace="w-2", stream="/s/2.jsonl", pid=8, kept=False))
            == []
        )
        assert "release-run-3" not in so.state.subjects and so.state["run-3"].handed == frozenset({"w-1"})
        if other_mode == "live":
            so.at = 18.0
            so("run.ended", r_other.id, outcome="ok")
            so("host.released", f"release-{r_other.id}", host="m-9", workspace="w-1")
        so.at = 20.0
        assert releases(so("run.ended", r2o.id, outcome="ok")) == [
            Effect("host.release", {"release": f"release-{r2o.id}", "stream": "/s/2.jsonl"})
        ]
        assert "release-run-3" not in so.state.subjects


def test_recycled_workspace_name_distinguishes_fresh_ownership_from_stale_late_retry() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. Late closed R2 with recycled name w-1:
    # - explicit kept=False (even on SAME host m-1) -> FRESH ownership, opens Release.
    # - omitted kept on DIFFERENT host m-2 -> FRESH ownership, opens Release.
    # - explicit kept=True (or omitted kept on SAME host m-1) -> STALE late retry, no Release.
    cases = [
        ("started", {"host": "m-1", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8, "kept": False}, True),
        ("started", {"host": "m-2", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8}, True),
        ("started", {"host": "m-1", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8, "kept": True}, False),
        ("started", {"host": "m-1", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8}, False),
        ("ended", {"outcome": "unstarted", "stream": "/s/2.jsonl", "workspace": "w-1", "kept": False}, True),
        ("ended", {"outcome": "unstarted", "stream": "", "workspace": "w-1", "kept": False}, True),
        ("ended", {"outcome": "unstarted", "stream": "/s/2.jsonl", "workspace": "w-1", "host": "m-2"}, True),
        ("ended", {"outcome": "unstarted", "stream": "/s/2.jsonl", "workspace": "w-1", "kept": True}, False),
        ("held", {"stream": "/s/2.jsonl", "workspace": "w-1", "kept": False}, True),
        ("held", {"stream": "/s/2.jsonl", "workspace": "w-1", "host": "m-2"}, True),
        ("held", {"stream": "/s/2.jsonl", "workspace": "w-1", "kept": True}, False),
    ]
    for kind, payload, expect_release in cases:
        s = routed()
        s("task", "ask-1", brief=f"recycled-{kind}-{expect_release}")
        s("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7, kept=False)
        s.at = 10.0
        s("run.ended", "run-3", outcome="lost")
        [r2] = [r for r in s.state.live(Run) if r.about == "task-3"]
        s.at = r2.wait.deadline
        s("deadline.fired", r2.id, deadline=s.at)
        s("host.released", "release-run-3", host="m-1", workspace="w-1")
        assert not list(s.state.of(Release))

        if kind == "started":
            effs = s("run.started", r2.id, **payload)
        elif kind == "ended":
            effs = s("run.ended", r2.id, **payload)
        else:
            base = {"run": r2.id, "role": "builder", "about": "task-3", "lane": "lane-a"}
            effs = s("run.held", r2.id, **base, **payload)
        got = releases(effs)
        if expect_release:
            assert len(got) == 1 and got[0].data["stream"] == payload["stream"]
        else:
            assert got == [] and not list(s.state.of(Release))

    # 2. Open R2 fresh recycled w-1 setup failure (1st unstarted keeping task open) and spend hold both supersede
    # dead R1 so R1 never blocks releasing R2's fresh w-1, while still sparing another task's live w-1.
    for other_holds in (False, True):
        sf = routed()
        sf("task", "ask-1", brief=f"open-recycled-{other_holds}")
        sf("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7, kept=False)
        sf.at = 10.0
        sf("run.ended", "run-3", outcome="lost")
        [r2f] = [r for r in sf.state.live(Run) if r.about == "task-3"]
        if other_holds:
            sf("task", "ask-1", brief="other-live-w1")
            t_other = f"task-{sf.state.seq}"
            [r_other] = [r for r in sf.state.live(Run) if r.about == t_other]
            sf("run.started", r_other.id, host="m-9", workspace="w-1", stream="/s/other.jsonl", pid=9, kept=False)
        sf.at = 20.0
        effs = releases(sf("run.ended", r2f.id, outcome="unstarted", stream="/s/2.jsonl", workspace="w-1", kept=False))
        assert sf.state["run-3"].handed == frozenset({"w-1"})
        assert retained(sf.state, "task-3") is None
        if other_holds:
            assert effs == []
        else:
            assert effs == [Effect("host.release", {"release": f"release-{r2f.id}", "stream": "/s/2.jsonl"})]

    sh = Story()
    sh("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 1.0}, meta=0.15, zone=DEFAULT["zone"])
    sh("owner.said", "C1/1.0", text="ship", channel="C1")
    sh("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    sh("task", "ask-2", brief="held-recycled")
    th = f"task-{sh.state.seq}"
    [rh1] = [r for r in sh.state.live(Run) if r.about == th]
    sh("run.started", rh1.id, host="m-1", workspace="w-1", stream="/s/h1.jsonl", pid=7, kept=False)
    sh.at = 10.0
    sh("run.ended", rh1.id, outcome="lost", dollars=1.0)
    [rh2] = [r for r in sh.state.live(Run) if r.about == th]
    base_h = {"run": rh2.id, "role": "builder", "about": th, "lane": "lane-a"}
    held_rels = releases(sh("run.held", rh2.id, **base_h, stream="/s/h2.jsonl", workspace="w-1", kept=False))
    assert len(held_rels) == 1 and held_rels[0].data["stream"] == "/s/h2.jsonl"
    assert sh.state[rh1.id].handed == frozenset({"w-1"}) and sh.state[rh2.id].held == base_h


def test_fresh_recycled_claim_while_old_release_pending_supersedes_old_and_ignores_old_confirmation() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # N1 (closed late run.started), N2 (closed late run.ended, with stream & headerless), and closed run.held
    # arriving with kept=False reusing w-1 while release-R1 is still pending MUST supersede release-R1,
    # open the new obligation, ignore stale host.released(release-R1), and dedupe duplicate receipts.
    fresh_cases = [
        ("started", {"host": "m-1", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8, "kept": False}, True),
        ("started", {"host": "m-2", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8}, True),
        ("started", {"host": "m-1", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8, "kept": True}, False),
        ("started", {"host": "m-1", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8}, False),
        ("ended", {"outcome": "unstarted", "stream": "/s/2.jsonl", "workspace": "w-1", "kept": False}, True),
        ("ended", {"outcome": "unstarted", "stream": "", "workspace": "w-1", "kept": False}, True),
        ("ended", {"outcome": "unstarted", "stream": "/s/2.jsonl", "workspace": "w-1", "host": "m-2"}, True),
        ("ended", {"outcome": "unstarted", "stream": "/s/2.jsonl", "workspace": "w-1", "kept": True}, False),
        ("held", {"stream": "/s/2.jsonl", "workspace": "w-1", "kept": False}, True),
        ("held", {"stream": "/s/2.jsonl", "workspace": "w-1", "kept": True}, False),
    ]
    for kind, payload, expect_new in fresh_cases:
        s = routed()
        s("task", "ask-1", brief=f"pending-{kind}-{expect_new}")
        s("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7, kept=False)
        s.at = 10.0
        s("run.ended", "run-3", outcome="lost")
        [r2] = [r for r in s.state.live(Run) if r.about == "task-3"]
        # Stop task & close R2 -> hand_retained opens release-run-3 and leaves it PENDING.
        s("task.stopped", "task-3", run="run-2", why="stop retry")
        s.at = 15.0
        assert releases(s("run.ended", r2.id, outcome="stopped")) == [
            Effect("host.release", {"release": "release-run-3", "stream": "/s/1.jsonl"})
        ]
        assert s.state["release-run-3"].open and s.state["release-run-3"].workspace == "w-1"

        s.at = 20.0
        if kind == "started":
            effs = s("run.started", r2.id, **payload)
        elif kind == "ended":
            effs = s("run.ended", r2.id, **payload)
        else:
            base = {"run": r2.id, "role": "builder", "about": "task-3", "lane": "lane-a"}
            effs = s("run.held", r2.id, **base, **payload)
        got = releases(effs)
        if expect_new:
            expected_rid = f"release-{r2.id}.{s.state.seq}" if kind == "held" else f"release-{r2.id}"
            assert got == [Effect("host.release", {"release": expected_rid, "stream": payload["stream"]})]
            assert "release-run-3" not in s.state.subjects
            assert s.state[expected_rid].open and s.state[expected_rid].workspace == "w-1"
            # Old confirmation from release-run-3 MUST NOT clear the new obligation.
            assert s("host.released", "release-run-3", host="m-1", workspace="w-1") == []
            assert s.state[expected_rid].open
            # Duplicate late receipts for R2 do not re-emit release.
            if kind == "started":
                assert releases(s("run.started", r2.id, **payload)) == []
            elif kind == "ended":
                assert releases(s("run.ended", r2.id, **payload)) == []
            else:
                assert releases(s("run.held", r2.id, **base, **payload)) == []
            # New confirmation clears the new obligation cleanly.
            s("host.released", expected_rid, host=payload.get("host", "m-1"), workspace="w-1")
            assert expected_rid not in s.state.subjects
        else:
            # Actual retained claim (kept=True or legacy same-host) preserves pending release-run-3 untouched.
            assert got == []
            assert s.state["release-run-3"].open and f"release-{r2.id}" not in s.state.subjects
            s("host.released", "release-run-3", host="m-1", workspace="w-1")
            assert not list(s.state.of(Release))

    # Belt-and-suspenders: if an older Release (seq=3, /s/1) and newer Release (seq=10, /s/2 or "") coexist,
    # confirming the older Release NEVER drops the newer obligation.
    for new_stream in ("/s/2.jsonl", ""):
        sb = routed()
        sb("task", "ask-1", brief="coexist")
        rel_old = Release(id="release-run-3", wait=Wait(deadline=120.0), stream="/s/1.jsonl", workspace="w-1", seq=3)
        rel_new = Release(id="release-run-5", wait=Wait(deadline=120.0), stream=new_stream, workspace="w-1", seq=10)
        sb.state = sb.state.put(rel_old, rel_new)
        sb("host.released", "release-run-3", host="m-1", workspace="w-1")
        assert "release-run-3" not in sb.state.subjects
        assert sb.state["release-run-5"].open and sb.state["release-run-5"].stream == new_stream

    # Another task owning w-1 (live or retained) is spared even on kept=False fresh late claim.
    for owner_kind in ("live", "retained"):
        so = routed()
        so("task", "ask-1", brief=f"spare-{owner_kind}")
        so("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7, kept=False)
        so.at = 10.0
        so("run.ended", "run-3", outcome="lost")
        [r2] = [r for r in so.state.live(Run) if r.about == "task-3"]
        so("task.stopped", "task-3", run="run-2", why="stop")
        so.at = 15.0
        so("run.ended", r2.id, outcome="stopped")
        so("task", "ask-1", brief="new-owner")
        t_new = f"task-{so.state.seq}"
        [r_new] = [r for r in so.state.live(Run) if r.about == t_new]
        so("run.started", r_new.id, host="m-9", workspace="w-1", stream="/s/new.jsonl", pid=9, kept=False)
        if owner_kind == "retained":
            so.at = 18.0
            so("run.ended", r_new.id, outcome="lost")
        so.at = 20.0
        assert (
            releases(so("run.started", r2.id, host="m-1", workspace="w-1", stream="/s/2.jsonl", pid=8, kept=False))
            == []
        )
        assert not list(so.state.of(Release))

    # Normal kept retry (kept=True on open R2) preserves w-1 without releasing until R2 finishes.
    sk = routed()
    sk("task", "ask-1", brief="normal-kept")
    sk("run.started", "run-3", host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7, kept=False)
    sk.at = 10.0
    assert releases(sk("run.ended", "run-3", outcome="lost")) == []
    [r2k] = [r for r in sk.state.live(Run) if r.about == "task-3"]
    assert releases(sk("run.started", r2k.id, host="m-1", workspace="w-1", stream="/s/2.jsonl", pid=8, kept=True)) == []
    assert not list(sk.state.of(Release))
    sk.at = 20.0
    assert releases(sk("run.ended", r2k.id, outcome="ok")) == [
        Effect("host.release", {"release": f"release-{r2k.id}", "stream": "/s/2.jsonl"})
    ]
