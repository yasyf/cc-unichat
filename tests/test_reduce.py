from __future__ import annotations

import asyncio
from collections.abc import Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import hosts, pages, pi
from cc_unichat import reduce as reduce_mod
from cc_unichat.changes import Approval, Change
from cc_unichat.daemon import Daemon, prepare
from cc_unichat.hosts import CAPS, META
from cc_unichat.log import Log
from cc_unichat.model import (
    OWNER,
    Ask,
    Decision,
    Effect,
    Event,
    Lane,
    Ordered,
    Post,
    Release,
    Run,
    State,
    Subjects,
    Task,
    Wait,
    until,
)
from cc_unichat.pages import Page
from cc_unichat.reduce import (
    CHECK_LEASE,
    JUDGE_LEASE,
    PUBLISH_TRIES,
    RELEASE_LEASE,
    RUN_LEASE,
    applied,
    deliver,
    place,
    prior_pi,
    reduce,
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


def refusal(state: State, request: Mapping[str, Any], *, local: bool = False) -> str | None:
    got = prepare(state, request["kind"], request["subject"], request["data"], local=local)
    return got if isinstance(got, str) else None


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


def test_a_worker_on_an_ask_its_lane_opened_reports_with_tell_and_only_the_coordinator_posts() -> None:
    story = routed()
    story("lane.asked", "lane-a", text="Operator 1: fix it", run="run-2")
    story("task", "ask-3", brief="fix it")
    story("task", "ask-1", brief="build it")
    pairs = [("task-4", "run-4"), ("ask-3", "run-2"), ("task-5", "run-5")]
    said = [refusal(story.state, {"kind": "say", "subject": s, "data": {"run": r, "doc": SAID}}) for s, r in pairs]
    tell = "ask-3 is not the owner's ask, so only its coordinator posts on it: report with ccu tell instead"
    assert said == [tell, None, None]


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


def test_reply_to_a_running_worker_reaches_its_inbox_or_is_refused_and_never_stops_it() -> None:
    story = routed()
    story("task", "ask-1", brief="check the Mac", role="operator")
    story("task", "ask-1", brief="watch the TUI", role="implement")
    answer = {"kind": "task.answered", "data": {"run": "run-2", "text": "only the TUI"}}
    assert refusal(story.state, answer | {"subject": "task-4"}) == (
        "task-4 has no run that reads mail mid-run; ccu stop it and queue the answer as a new task"
    )
    assert refusal(story.state, answer | {"subject": "task-3"}) is None
    assert "run.stop" not in story.kinds(story("task.answered", "task-3", run="run-2", text="only the TUI"))
    assert story.state["task-3"].open and story.state["run-3"].inbox[-1] == 5


def test_expected_run_guards_task_answered_and_task_stopped_across_replacement_and_caller_run() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("decision.answered", "dec-3", answer="a")
    story("task", "ask-1", brief="check the Mac", role="operator", after=["dec-3"])
    story("task", "ask-1", brief="watch the TUI", role="implement")

    def req(kind: str, subject: str, **data: Any) -> dict[str, Any]:
        return {"kind": kind, "subject": subject, "data": {"run": "run-2", **data}}

    assert refusal(story.state, req("task.answered", "task-5", text="ok", expected_run="run-5")) is None
    assert refusal(story.state, req("task.answered", "task-5", text="caller", expected_run="run-2")) is not None
    assert refusal(story.state, req("task.answered", "task-6", text="no mail", expected_run="run-6")) == (
        "task-6 has no run that reads mail mid-run; ccu stop it and queue the answer as a new task"
    )
    assert refusal(story.state, req("task.stopped", "task-5", why="wrong", expected_run="run-6")) is not None

    story("decision.undone", "dec-3")
    assert story.state["run-5"].open
    assert refusal(story.state, req("task.stopped", "task-5", why="fenced", expected_run="run-5")) is not None
    story("decision.answered", "dec-3", answer="b")
    rep = next(r.id for r in story.state.live(Run) if r.about == "task-5" and r.id != "run-5")

    for kind, body in (("task.answered", {"text": "stale"}), ("task.stopped", {"why": "stale"})):
        data = {"run": "run-2", "expected_run": "run-5", **body}
        assert refusal(story.state, {"kind": kind, "subject": "task-5", "data": data}) is not None
        with pytest.raises(PermissionError):
            applied(story.state, Event(story.state.seq + 1, story.at, kind, "task-5", data))
    assert story.state["task-5"].open and story.state[rep].open and story.state[rep].inbox == ()
    assert story.state["run-5"].inbox == () and story.state["task-6"].open and story.state["run-6"].open

    assert refusal(story.state, req("task.answered", "task-5", text="hit", expected_run=rep)) is None
    assert "run.stop" not in story.kinds(story("task.answered", "task-5", run="run-2", text="hit", expected_run=rep))
    assert story.state["task-5"].open and story.state[rep].inbox == (story.state.seq,)
    assert story.state["run-5"].inbox == ()

    assert refusal(story.state, req("task.stopped", "task-5", why="done", expected_run=rep)) is None
    stopped = story("task.stopped", "task-5", run="run-2", why="done", expected_run=rep)
    assert [e for e in stopped if e.kind == "run.stop"] == [Effect("run.stop", {"run": rep})]
    assert not story.state["task-5"].open and story.state["task-5"].outcome == "stopped"
    assert story.state["task-6"].open and story.state["run-6"].open
    assert refusal(story.state, req("task.stopped", "task-5", why="again", expected_run=rep)) is not None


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
        data = {"correct": target, "field": "/title", "value": "Corrected?"}
        return refusal(story.state, {"kind": "decide", "subject": subject, "data": data})

    full = {"kind": "decide", "subject": "ask-1", "data": {"doc": updated, "replaces": "dec-5"}}
    assert "full replacement" in (refusal(story.state, full) or "")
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
        data = {"correct": target, "field": "/title", "value": "Updated?"}
        return refusal(story.state, {"kind": "decide", "subject": subject, "data": data})

    full = {"kind": "decide", "subject": "lane-a", "data": {"doc": updated, "replaces": "dec-5"}}
    assert "full replacement" in (refusal(story.state, full) or "")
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
        ("task", "ask-2", {"brief": "first", "role": "research"}),
        ("decide", "ask-2", {"doc": quiet_doc}),
        ("run.ended", "run-3", {"outcome": "ok"}),
        ("tell", "run-4", {"text": "interim note"}),
        ("decision.answered", "dec-5", {"answer": "Keep waiting"}),
    ):
        state, _ = log.append(state, 1.0, kind, subject, data)
    assert state["lane-a"].held == (7, 8) and state["lane-a"].run is None
    replayed = log.replay()
    assert replayed["lane-a"].held == (7, 8) and replayed.defects == {}
    state, outbox = log.append(state, 2.0, "run.ended", "run-4", {"outcome": "ok"})
    [turn] = [effect for _, effect in outbox if effect.kind == "run.start"]
    assert turn.data["events"] == [7, 8, 9] and state["lane-a"].held == ()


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
    story("lane.asked", "lane-child", text="own storage", parent="ask-3")
    child = story.state["lane-child"]
    assert (child.parent, child.channel, child.context) == ("lane-root", "C1", "o/docs:context/p")
    assert (story.state["ask-5"].parent, story.state["ask-5"].words, story.state["ask-5"].brief) == (
        "ask-3",
        "own storage",
        None,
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

    replied = [e for e in story("task.answered", "task-6", text="Keep it") if e.kind == "run.start"]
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
    assert story.state["p/DV-lane-a-01"].status == "open"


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
    assert story.state[run1].inbox == (rec1, gone_seq)
    assert story.state["lane-a"].pending == () and story.state["lane-a"].held == (note1,)

    ended1 = story("run.ended", run1, outcome="ok")
    assert [(e.data["role"], e.data["events"]) for e in ended1 if e.kind == "run.start"] == [
        ("owner", [note1, gone_seq])
    ]
    run2 = story.state["lane-a"].run
    assert run2 is not None and story.state[run2].inbox == ()

    story("tell", run2, text="quiet note from side")
    quiet_inbox = story.state.seq
    story("say", ask, doc=SAID)
    post2 = f"post-{story.state.seq}"
    story("judge.answered", post2, question="advice", note="Quiet advice.")
    note2 = story.state.seq
    assert story.state[run2].inbox == (quiet_inbox,) and story.state["lane-a"].held == (note2,)
    ended2 = story("run.ended", run2, outcome="ok")
    assert all(e.kind != "run.start" for e in ended2)
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert story.state["lane-a"].held == (note2, quiet_inbox)

    woke = story("lane.asked", "lane-a", text="wake up")
    wake_seq = story.state.seq
    assert [(e.data["role"], e.data["events"]) for e in woke if e.kind == "run.start"] == [
        ("owner", [note2, quiet_inbox, wake_seq])
    ]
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
    [page1_post] = [p for p in story.state.of(Post) if p.about == f"page-{dec1}"]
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


def test_last_retry_releases_workspace_once_for_lost_twice_unstarted_and_sibling_dedup() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. Lost twice on same workspace: kept on first loss, released once on terminal second loss, durable retry works.
    story = routed()
    story("task", "ask-1", brief="lost twice", role="builder")
    r1 = f"run-{story.state.seq}"
    story("run.started", r1, host="m-1", workspace="w-1", stream="/s/1.jsonl", pid=7)
    story.at += 10.0
    first_loss = story("run.ended", r1, outcome="lost")
    assert releases(first_loss) == []
    assert story.state[r1].released is False
    [r2] = [r.id for r in story.state.live(Run) if r.about == "task-3"]
    story("run.started", r2, host="m-1", workspace="w-1", stream="/s/2.jsonl", pid=8)
    story.at += 10.0
    second_loss = story("run.ended", r2, outcome="lost")
    want = Effect("host.release", {"release": f"release-{r2}", "stream": "/s/2.jsonl"})
    assert releases(second_loss) == [want]
    assert story.state["task-3"].outcome == "lost"
    assert f"release-{r1}" not in story.state.subjects and story.state[f"release-{r2}"].open
    # Durable release retry still works and clears sibling retained state on success.
    story("effect.failed", "9.1", kind="host.release", error="RuntimeError('transient')")
    story.at = story.state[f"release-{r2}"].wait.deadline
    assert story("deadline.fired", f"release-{r2}", deadline=story.at) == [want]
    story("host.released", f"release-{r2}", host="m-1", workspace="w-1")
    assert f"release-{r2}" not in story.state.subjects
    assert story.state[r2].released is True and story.state[r1].released is True

    # 2. Retry never started (RUN_LEASE fires with stream=None): releases retained same-task receipt once.
    story("task", "ask-1", brief="retry never started", role="builder")
    t_ns, r_ns1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r_ns1, host="m-2", workspace="w-2", stream="/s/ns1.jsonl", pid=9)
    story.at += 10.0
    assert releases(story("run.ended", r_ns1, outcome="lost")) == []
    [r_ns2] = [r.id for r in story.state.live(Run) if r.about == t_ns]
    assert story.state[r_ns2].stream is None
    story.at = story.state[r_ns2].wait.deadline
    ns_end = story("deadline.fired", r_ns2, deadline=story.at)
    want_ns = Effect("host.release", {"release": f"release-{r_ns1}", "stream": "/s/ns1.jsonl"})
    assert releases(ns_end) == [want_ns]
    assert story.state[t_ns].outcome == "lost" and story.state[f"release-{r_ns1}"].open
    story("host.released", f"release-{r_ns1}", host="m-2", workspace="w-2")
    assert story.state[r_ns1].released is True and f"release-{r_ns1}" not in story.state.subjects

    # 3. Terminal unstarted with no stream: first unstarted retries without releasing; second releases retained receipt.
    story("task", "ask-1", brief="unstarted twice", role="builder")
    t_u, r_u1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r_u1, host="m-3", workspace="w-3", stream="/s/u1.jsonl", pid=10)
    story.at += 10.0
    assert releases(story("run.ended", r_u1, outcome="lost")) == []
    [r_u2] = [r.id for r in story.state.live(Run) if r.about == t_u]
    story.at += 5.0
    assert releases(story("run.ended", r_u2, outcome="unstarted", result="unstarted: transient")) == []
    assert story.state[t_u].open
    [r_u3] = [r.id for r in story.state.live(Run) if r.about == t_u]
    story.at += 5.0
    u_end = story("run.ended", r_u3, outcome="unstarted", result="unstarted: down")
    want_u = Effect("host.release", {"release": f"release-{r_u1}", "stream": "/s/u1.jsonl"})
    assert releases(u_end) == [want_u]
    assert story.state[t_u].outcome == "unstarted" and story.state[f"release-{r_u1}"].open
    story("host.released", f"release-{r_u1}", host="m-3", workspace="w-3")
    assert story.state[r_u1].released is True

    # 4. Sibling dedup: two retained receipts on same workspace emit one release (latest), distinct workspaces emit one
    #    each, and an already-open Release for a workspace suppresses a duplicate.
    story("task", "ask-1", brief="dedup siblings", role="builder")
    t_d, r_d_live = f"task-{story.state.seq}", f"run-{story.state.seq}"
    older = Run(
        id="run-100",
        wait=None,
        role="builder",
        about=t_d,
        lane="lane-a",
        host="m-4",
        workspace="w-4",
        outcome="lost",
        stream="/s/d-old.jsonl",
        finished=10.0,
        released=False,
    )
    newer = Run(
        id="run-101",
        wait=None,
        role="builder",
        about=t_d,
        lane="lane-a",
        host="m-4",
        workspace="w-4",
        outcome="lost",
        stream="/s/d-new.jsonl",
        finished=20.0,
        released=False,
    )
    distinct = Run(
        id="run-102",
        wait=None,
        role="builder",
        about=t_d,
        lane="lane-a",
        host="m-5",
        workspace="w-5",
        outcome="lost",
        stream="/s/d-other.jsonl",
        finished=15.0,
        released=False,
    )
    already = Run(
        id="run-103",
        wait=None,
        role="builder",
        about=t_d,
        lane="lane-a",
        host="m-6",
        workspace="w-6",
        outcome="lost",
        stream="/s/d-busy.jsonl",
        finished=18.0,
        released=False,
    )
    open_rel = Release(id="release-run-103", wait=Wait(deadline=story.at + RELEASE_LEASE), stream="/s/d-busy.jsonl")
    prior_u = Run(id="run-104", wait=None, role="builder", about=t_d, lane="lane-a", outcome="unstarted", finished=25.0)
    story.state = story.state.put(older, newer, distinct, already, open_rel, prior_u)
    dedup_effs = releases(story("run.ended", r_d_live, outcome="unstarted", result="unstarted: down"))
    assert dedup_effs == [
        Effect("host.release", {"release": "release-run-101", "stream": "/s/d-new.jsonl"}),
        Effect("host.release", {"release": "release-run-102", "stream": "/s/d-other.jsonl"}),
    ]
    assert "release-run-100" not in story.state.subjects


def test_boat_unanswered_twice_waits_23_hours_then_rejoins_the_line_unless_stopped() -> None:
    story = routed()
    for stop in (False, True):
        story("task", "ask-1", brief="box work", role="builder")
        task, r1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
        story("run.ended", r1, outcome="unstarted", result="record kept", unanswered=True)
        [r2] = [r.id for r in story.state.live(Run) if r.about == task]
        story.at += 5.0
        held = story("run.ended", r2, outcome="unstarted", result="record kept", unanswered=True)
        hold = story.state[f"hold-box-{task}"]
        assert story.state[task].open and story.state[task].wait == until(hold.id)
        assert hold.wait.deadline == story.at + 23 * 3600 and "run.start" not in story.kinds(held)
        assert not [r for r in story.state.live(Run) if r.about == task]
        if stop:
            story("lane.stopped", "lane-a", why="done")
        story.at = hold.wait.deadline
        rejoined = [e for e in story("deadline.fired", hold.id, deadline=story.at) if e.kind == "run.start"]
        assert [e.data["about"] for e in rejoined] == ([] if stop else [task])
        assert story.state[task].open is not stop


def test_last_retry_release_preserves_foreign_live_owner_protection() -> None:
    def releases(effects: list[Effect]) -> list[Effect]:
        return [e for e in effects if e.kind == "host.release"]

    # 1. Foreign live Run owns w-1: terminal retry (both with stream and via retained receipt) must not release w-1.
    story = routed()
    story("task", "ask-1", brief="owner A", role="builder")
    t_a, r_a1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r_a1, host="m-1", workspace="w-1", stream="/s/a1.jsonl", pid=7)
    story.at += 5.0
    story("run.ended", r_a1, outcome="lost")
    [r_a2] = [r.id for r in story.state.live(Run) if r.about == t_a]

    story("task", "ask-1", brief="foreign live owner", role="builder")
    r_foreign = f"run-{story.state.seq}"
    story("run.started", r_foreign, host="m-1", workspace="w-1", stream="/s/f.jsonl", pid=8)
    assert workspace_held(story.state, "w-1")

    story.at = story.state[r_a2].wait.deadline
    assert releases(story("deadline.fired", r_a2, deadline=story.at)) == []
    assert story.state[t_a].outcome == "lost" and story.state[r_a1].released is False
    assert f"release-{r_a1}" not in story.state.subjects

    # Once the foreign live owner finishes, it releases w-1 cleanly.
    foreign_end = story("run.ended", r_foreign, outcome="ok")
    assert releases(foreign_end) == [
        Effect("host.release", {"release": f"release-{r_foreign}", "stream": "/s/f.jsonl"})
    ]
    story("host.released", f"release-{r_foreign}", host="m-1", workspace="w-1")

    # 2. Foreign open retrying Task holding w-2 (its retry has stream=None, workspace=None) also protects w-2.
    story("task", "ask-1", brief="retrying foreign", role="builder")
    t_f, r_f1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r_f1, host="m-2", workspace="w-2", stream="/s/f1.jsonl", pid=9)
    story.at += 5.0
    story("run.ended", r_f1, outcome="lost")
    [r_f2] = [r.id for r in story.state.live(Run) if r.about == t_f]
    assert story.state[r_f2].workspace is None and workspace_held(story.state, "w-2")

    story("task", "ask-1", brief="other task on w-2", role="builder")
    t_b, r_b1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r_b1, host="m-2", workspace="w-2", stream="/s/b1.jsonl", pid=10)
    story.at += 5.0
    story("run.ended", r_b1, outcome="lost")
    [r_b2] = [r.id for r in story.state.live(Run) if r.about == t_b]
    story("run.started", r_b2, host="m-2", workspace="w-2", stream="/s/b2.jsonl", pid=11)
    story.at += 5.0
    assert releases(story("run.ended", r_b2, outcome="lost")) == []
    assert story.state[t_b].outcome == "lost" and story.state[r_b2].released is False
    assert f"release-{r_b2}" not in story.state.subjects and f"release-{r_b1}" not in story.state.subjects

    # When the retrying foreign task terminates (retry never started), it releases w-2 once.
    story.at = story.state[r_f2].wait.deadline
    f_end = story("deadline.fired", r_f2, deadline=story.at)
    assert releases(f_end) == [Effect("host.release", {"release": f"release-{r_f1}", "stream": "/s/f1.jsonl"})]
    assert not workspace_held(story.state, "w-2")


def test_same_batch_pi_followup_takes_over_box_without_emitting_release() -> None:
    story = routed()
    story("task", "ask-1", brief="first", role="implement", repo="o/r")
    t1, r1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r1, host="bx_1", workspace="w-1", stream="/s/1.jsonl", driver=pi.DRIVER)
    story("task", "ask-1", brief="follow up", role="implement", repo="o/r", after=[t1])
    t2 = f"task-{story.state.seq}"
    story("task", "ask-1", brief="sibling", role="implement", repo="o/r", after=[t1])
    t3 = f"task-{story.state.seq}"
    story.at += 10.0
    ended = story("run.ended", r1, outcome="ok", session="pi-sess-1")
    assert [e for e in ended if e.kind == "host.release"] == []
    assert f"release-{r1}" not in story.state.subjects
    assert story.state[r1].released is False
    starts = {e.data["about"]: e.data["run"] for e in ended if e.kind == "run.start" and e.data["role"] == "implement"}
    assert set(starts) == {t2, t3}
    r2, r3 = story.state[starts[t2]], story.state[starts[t3]]
    assert (r2.host, r2.workspace, r2.session, r2.driver) == ("bx_1", "w-1", "pi-sess-1", pi.DRIVER)
    assert (r3.host, r3.workspace, r3.session) == (None, None, None)
    assert workspace_held(story.state, "w-1")

    story(
        "run.started", r2.id, host="bx_1", workspace="w-1", stream="/s/2.jsonl", driver=pi.DRIVER, session="pi-sess-1"
    )
    story.at += 10.0
    done = story("run.ended", r2.id, outcome="ok", session="pi-sess-1")
    assert [e for e in done if e.kind == "host.release"] == []

    story("run.started", r3.id, host="bx_2", workspace="w-2", stream="/s/3.jsonl", driver=pi.DRIVER)
    story("task", "ask-1", brief="dies before start", role="implement", repo="o/r", after=[t3])
    t4 = f"task-{story.state.seq}"
    story.at += 10.0
    handed = story("run.ended", r3.id, outcome="ok", session="pi-sess-2")
    assert [e for e in handed if e.kind == "host.release"] == []
    [r4] = [r for r in story.state.live(Run) if r.about == t4]
    assert (r4.host, r4.workspace, r4.session) == ("bx_2", "w-2", "pi-sess-2")
    story("lane.stopped", "lane-a", why="done")
    story.at = story.state[r4.id].wait.deadline
    stopped = story("deadline.fired", r4.id, deadline=story.at)
    assert [e for e in stopped if e.kind == "host.release"] == [
        Effect("host.release", {"release": f"release-{r3.id}", "stream": "/s/3.jsonl"})
    ]


def test_prior_pi_skips_runs_with_in_flight_release_until_released() -> None:
    story = routed()
    story("task", "ask-1", brief="first", role="implement", repo="o/r")
    t1, r1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r1, host="bx_1", workspace="w-1", stream="/s/1.jsonl", driver=pi.DRIVER)
    story.at += 10.0
    ended1 = story("run.ended", r1, outcome="ok", session="pi-sess-1", head="a" * 40)
    assert [e for e in ended1 if e.kind == "host.release"] == []
    story.at = story.state[f"release-{r1}"].release_after
    assert Effect("host.release", {"release": f"release-{r1}", "stream": "/s/1.jsonl"}) in story(
        "deadline.fired", f"release-{r1}", deadline=story.at
    )
    story("host.released", f"release-{r1}", host="bx_1", workspace="w-1", kept=True)
    assert story.state[r1].released is False

    story("task", "ask-1", brief="second", role="implement", repo="o/r", after=[t1])
    t2, r2 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r2, host="bx_1", workspace="w-1", stream="/s/2.jsonl", driver=pi.DRIVER, session="pi-sess-1")
    story.at += 10.0
    ended2 = story("run.ended", r2, outcome="ok", session="pi-sess-1", head="b" * 40)
    assert [e for e in ended2 if e.kind == "host.release"] == []
    story.at = story.state[f"release-{r2}"].release_after
    assert Effect("host.release", {"release": f"release-{r2}", "stream": "/s/2.jsonl"}) in story(
        "deadline.fired", f"release-{r2}", deadline=story.at
    )
    assert story.state[f"release-{r2}"].open and story.state[f"release-{r2}"].release_after is None

    story("task", "ask-1", brief="next batch follow up", role="implement", repo="o/r", after=[t2])
    t3 = f"task-{story.state.seq}"
    assert prior_pi(story.state, t3) is None
    assert prior_pi(story.state, t3, kept_only=False) == story.state[r2]

    story("host.released", f"release-{r2}", host="bx_1", workspace="w-1", kept=True)
    assert prior_pi(story.state, t3) == story.state[r2]


def test_handed_off_followup_lost_before_start_releases_box_on_retry() -> None:
    story = routed()
    story("task", "ask-1", brief="first", role="implement", repo="o/r")
    t1, r1 = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.started", r1, host="bx_1", workspace="w-1", stream="/s/1.jsonl", driver=pi.DRIVER)
    story("task", "ask-1", brief="follow up", role="implement", repo="o/r", after=[t1])
    t2 = f"task-{story.state.seq}"
    story.at += 10.0
    handed = story("run.ended", r1, outcome="ok", session="pi-sess-1", head="a" * 40)
    assert not any(e.kind == "host.release" for e in handed)
    [r2] = [r for r in story.state.live(Run) if r.about == t2]
    assert (r2.workspace, r2.stream) == ("w-1", None)

    story.at = r2.wait.deadline
    lost = story("deadline.fired", r2.id, deadline=story.at)
    assert Effect("host.release", {"release": f"release-{r1}", "stream": "/s/1.jsonl"}) in lost
    [r3] = [r for r in story.state.live(Run) if r.about == t2]
    assert r3.id != r2.id and r3.workspace is None
    assert prior_pi(story.state, t2) is None
    assert prior_pi(story.state, t2, kept_only=False) == story.state[r1]

    story("host.released", f"release-{r1}", host="bx_1", workspace="w-1", kept=True)
    assert prior_pi(story.state, t2) == story.state[r1]


def test_handoff_box_bounds_visits_across_six_starts_without_double_assignment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(CAPS, 2, 10)

    def ref_handoff(st: State, effs: list[Effect]) -> State:
        def ref_held(s: State, ws: str | None) -> bool:
            for r in s.of(Run) if ws else ():
                if r.workspace == ws and r.open:
                    return True
                lost = r.workspace == ws and r.outcome == "lost" and r.stream and r.released is not True
                if lost and hosts.host(r) == "remote" and isinstance(t := s.subjects.get(r.about), Task):
                    if t.open and not reduce_mod.lane_stopped(s, t.lane) and not hosts.run_fenced(s, r):
                        later = (o for o in s.of(Run) if o.about == t.id and o.workspace and o.outcome != "lost")
                        if not any(hosts.seq(o.id) > hosts.seq(r.id) for o in later):
                            return True
            return False

        def ref_prior(s: State, about: str) -> Run | None:
            if not isinstance(task := s.subjects.get(about), Task):
                return None
            busy = reduce_mod.releasing_workspaces(s, active=True)
            pool = [
                r for r in s.of(Run)
                if r.driver == pi.DRIVER and r.finished is not None and r.outcome in ("ok", "failed")
                and r.host and r.workspace and r.session and r.released is not True
                and r.workspace not in busy and not ref_held(s, r.workspace)
            ]

            def pick(runs: list[Run]) -> Run | None:
                return max(runs, key=lambda r: (r.finished or 0.0, hosts.seq(r.id)), default=None)

            if same := pick([r for r in pool if r.about == task.id]):
                return same
            if not pool or task.needs.get("node") is not None:
                return None
            after = {
                *task.after,
                *(w for d in task.after if isinstance(dt := s.subjects.get(d), Task) and (w := dt.needs.get("work"))),
            }
            matched = [
                (r, pt) for r in pool
                if isinstance(pt := s.subjects.get(r.about), Task) and pt.repo == task.repo and pt.role == task.role
            ]
            return pick([r for r, pt in matched if r.about in after and pt.needs.get("node") != "review"])

        for eff in (e for e in effs if e.kind == "run.start"):
            prof = hosts.PROFILES["role"].get(role := eff.data["role"], {})
            if prof.get("host") != "remote" or (nxt := st[eff.data["run"]]).workspace:
                continue
            prior = ref_prior(st, about := eff.data["about"])
            if prior and reduce_mod.keep_box(st, prior) and pi.is_pi(role, prof, task_model=st[about].model):
                if isinstance(rel := st.subjects.get(f"release-{prior.id}"), Release) and rel.release_after is not None:
                    nxt = replace(
                        nxt, host=prior.host, workspace=prior.workspace, session=prior.session, driver=pi.DRIVER
                    )
                    st = st.drop(rel.id).put(nxt)
        return st

    def run_case(history_runs: int) -> tuple[dict[str, Any], dict[str, int], State, list[Effect], list[str]]:
        story = routed()
        specs = [
            ("warm 1", "implement", "bx_w1", "w-warm-1", "/s/w1.jsonl", {"driver": pi.DRIVER}),
            ("warm 2", "implement", "bx_w2", "w-warm-2", "/s/w2.jsonl", {"driver": pi.DRIVER}),
            ("held src", "implement", "bx_held", "w-held", "/s/hs.jsonl", {"driver": pi.DRIVER}),
            ("retrying lost", "builder", "bx_held", "w-held", "/s/lost.jsonl", {}),
            ("first", "implement", "bx_1", "w-1", "/s/1.jsonl", {"driver": pi.DRIVER}),
        ]
        pairs: list[tuple[str, str]] = []
        for brief, role, h, ws, stream, extra in specs:
            story("task", "ask-1", brief=brief, role=role, repo="o/r")
            pairs.append((f"task-{story.state.seq}", f"run-{story.state.seq}"))
        for (_, rid), (_, _, h, ws, stream, extra) in zip(pairs, specs, strict=True):
            story("run.started", rid, host=h, workspace=ws, stream=stream, **extra)
        (t_w1, r_w1), (t_w2, r_w2), (t_held, r_held), (_, r_lost), (t1, r1) = pairs

        for rid, kw in (
            (r_lost, {"outcome": "lost"}),
            (r_w1, {"outcome": "ok", "session": "sess-w1"}),
            (r_w2, {"outcome": "ok", "session": "sess-w2"}),
            (r_held, {"outcome": "ok", "session": "sess-held"}),
        ):
            story.at += 5.0
            story("run.ended", rid, **kw)
        due = story.at + 900.0
        story.state = story.state.put(
            Release(id=f"release-{r_held}", wait=Wait(deadline=due), stream="/s/hs.jsonl", release_after=due)
        )

        followups: list[str] = []
        for i in range(6):
            story("task", "ask-1", brief=f"follow {i}", role="implement", repo="o/r", after=[t1, t_w1, t_w2, t_held])
            followups.append(f"task-{story.state.seq}")

        tk = dict(wait=None, lane="lane-a", role="implement", repo="o/r")
        rk = dict(wait=None, role="implement", lane="lane-a", driver=pi.DRIVER, outcome="ok")
        filler: list[Any] = [
            Task(id="task-hist", ask="ask-hist", brief="h", **tk),
            Task(id="task-hist-a1", ask="ask-1", brief="h1", **tk),
            *(
                Run(
                    id=f"run-{50_000 + i}",
                    about="task-hist-a1" if i % 2 else "task-hist",
                    host=f"bx_h{i}",
                    workspace=f"w-hist-{i}",
                    session=f"sess-h{i}",
                    finished=1.0,
                    released=True,
                    **rk,
                )
                for i in range(history_runs)
            ),
            *(
                s
                for i in range(20)
                for s in (
                    Task(id=f"task-ok-{i}", ask="ask-other", brief="o", **tk),
                    Run(
                        id=f"run-{80_000 + i}",
                        about=f"task-ok-{i}",
                        host=f"bx_o{i}",
                        workspace=f"w-other-{i}",
                        session=f"sess-o{i}",
                        finished=5.0,
                        released=False,
                        **rk,
                    ),
                )
            ),
        ]
        story.state = story.state.put(*filler)
        assert story.state.subjects.links == Subjects(dict(story.state.subjects)).links

        counts, in_handoff, captured = {"of": 0, "held": 0, "pool": 0, "reads": 0}, [False], []
        real_of, real_gi, real_get = State.of, Ordered.__getitem__, Ordered.get
        real_held, real_pool, real_handoff = reduce_mod.held_workspaces, reduce_mod.pi_pool, reduce_mod.handoff_box

        def spy_of(self: State, cls: type[Any]) -> Iterator[Any]:
            for x in real_of(self, cls):
                counts["of"] += 1
                yield x

        def spy_gi(self: Ordered[Any, Any], key: Any) -> Any:
            counts["reads"] += in_handoff[0] and isinstance(self, Subjects)
            return real_gi(self, key)

        def spy_get(self: Ordered[Any, Any], key: Any, default: Any = None) -> Any:
            counts["reads"] += in_handoff[0] and isinstance(self, Subjects)
            return real_get(self, key, default)

        def spy_held(s: State) -> set[str]:
            counts["held"] += 1
            return real_held(s)

        def spy_pool(s: State, *, warm: bool = False) -> Any:
            counts["pool"] += 1
            return real_pool(s, warm=warm)

        def spy_handoff(s: State, effs: list[Effect]) -> State:
            captured.append((s, effs))
            in_handoff[0] = True
            try:
                return real_handoff(s, effs)
            finally:
                in_handoff[0] = False

        story.at += 10.0
        with monkeypatch.context() as mp:
            mp.setattr(State, "of", spy_of)
            mp.setattr(Ordered, "__getitem__", spy_gi)
            mp.setattr(Ordered, "get", spy_get)
            mp.setattr(reduce_mod, "held_workspaces", spy_held)
            mp.setattr(reduce_mod, "pi_pool", spy_pool)
            mp.setattr(reduce_mod, "handoff_box", spy_handoff)
            ended = story("run.ended", r1, outcome="ok", session="pi-sess-1")

        starts = {
            e.data["about"]: e.data["run"] for e in ended if e.kind == "run.start" and e.data["role"] == "implement"
        }
        assert set(starts) == set(followups)
        picks = {
            t: (r.host, r.workspace, r.session, r.driver) for t, rid in starts.items() for r in (story.state[rid],)
        }
        assert {f"release-{r1}", f"release-{r_w2}", f"release-{r_w1}"}.isdisjoint(story.state.subjects)
        assert f"release-{r_held}" in story.state.subjects and prior_pi(story.state, followups[3]) is None
        return picks, counts, *captured[0], followups

    small_picks, small_counts, pre_state, pre_effs, _ = run_case(20)
    big_picks, big_counts, _, _, f_big = run_case(2_000)
    ref_state = ref_handoff(pre_state, pre_effs)
    ref_starts = {
        e.data["about"]: e.data["run"] for e in pre_effs if e.kind == "run.start" and e.data["role"] == "implement"
    }
    ref_picks = {
        t: (r.host, r.workspace, r.session, r.driver) for t, rid in ref_starts.items() for r in (ref_state[rid],)
    }
    assert small_picks == ref_picks == big_picks
    assigned = [ws for _, ws, _, _ in big_picks.values() if ws is not None]
    assert assigned == ["w-1", "w-warm-2", "w-warm-1"] and len(assigned) == len(set(assigned))
    assert "w-held" not in assigned
    assert [big_picks[t][1] for t in f_big] == ["w-1", "w-warm-2", "w-warm-1", None, None, None]
    assert small_counts == big_counts and big_counts["of"] == 0 and big_counts["pool"] == 1 and big_counts["held"] == 2
    assert big_counts["reads"] < 250


class WorkGrew(AssertionError):
    why = "defects-2: per-event work grows with history (spend.py:237, model.py:249, reduce.py:1552)"


@pytest.mark.xfail(strict=True, raises=WorkGrew, reason=WorkGrew.why)
@pytest.mark.parametrize("kind", ["run.ended", "run.usage", "change.read", "context.merged"])
def test_event_work_is_constant_across_history_and_drive_size(kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    real_of, real_put, n, h1 = State.of, State.put, {"r": 0, "c": 0}, "1" * 40

    class Spy(Mapping[str, Any]):
        def __init__(self, inner: Mapping[str, Any], key: str) -> None:
            self._m, self._k = inner, key

        def __getitem__(self, key: str) -> Any:
            n[self._k] += 1
            return self._m[key]

        def __iter__(self) -> Iterator[str]:
            return iter(self._m)

        def __len__(self) -> int:
            return len(self._m)

    s = Story() if kind == "context.merged" else routed()
    match kind:
        case "context.merged":
            s("lane.configured", "lane-docs", context="o/docs:context/p", channel="C1")
            s("context.indexed", "o/docs", commit="c1", base="context/p", op="ctx-op-1", records=[])
            subj, data = "o/docs", dict(commit="c2", number=7)
        case "change.read":
            s("task", "ask-1", brief="build it")
            s("change.reported", "o/r#7", run="run-3", head=h1)
            pr = dict(title="fix", body="", state="open", base="main", branch="fix", files=["a.py"])
            subj, data = "o/r#7", dict(asked=h1, head=h1, comments=[], checks={}, **pr)
        case _:
            s("task", "ask-1", brief="build it")
            s("run.ended", "run-2", outcome="ok", dollars=2.0, tokens={"opus/input": 200}, session="s-1")
            subj, data = "run-3", dict(dollars=5.0, tokens={"opus/input": 500}, session="s-1", outcome="ok")
            if kind == "run.usage":
                s("run.alive", "run-3", progress="working", dollars=1.0, tokens={"opus/input": 100})
                s("run.ended", "run-3", outcome="lost")
                assert s.state["run-3"].outcome == "lost" and s.state["run-3"].dollars == 1.0
                data = dict(dollars=5.0, tokens={"opus/input": 500}, session="s-1", model="opus")
    dec, bs, got = Decision(id="d9", wait=Wait(owner=True, deadline=9e5), ask="a9", lane="lb", doc=ASKED), s.state, {}
    tk = dict(wait=until("d9"), ask="a9", lane="lb", brief="d", after=("d9",))
    rk = dict(wait=None, role="builder", about="t", lane="lb", outcome="ok", finished=0.0)
    for h, d in ((10, 1), (10, 200), (1_000, 1), (1_000, 200)):
        items = [Task(id=f"t9.{i}", needs={"node": "work", "item": f"d{i}"}, **tk) for i in range(d)]
        ak = Ask(id="a9", wait=until("d9", *(t.id for t in items)), words="b", source="a9", lane="lb", deliverable="b")
        ln, s.at = Lane(id="lb", wait=Wait(ak.wait.until | {"a9"}, owner=True), channel="Cb"), 1.0
        s.state, n["r"], n["c"] = bs.put(ln, ak, dec, *items, *(Run(id=f"r-{90 + i}", **rk) for i in range(h))), 0, 0
        with monkeypatch.context() as mp:
            mp.setattr(State, "of", lambda self, cls: real_of(replace(self, subjects=Spy(self.subjects, "r")), cls))
            mp.setattr(State, "put", lambda self, *xs: real_put(replace(self, subjects=Spy(self.subjects, "c")), *xs))
            effs = s(kind, subj, **data)
        got[h, d] = (n["r"], n["c"])
        match kind:
            case "run.ended":
                assert not (r := s.state[subj]).open and r.outcome == s.state["task-3"].outcome == "ok"
                assert (r.dollars, r.tokens) == (3.0, {"opus/input": 300})
                assert s.kinds(effs) == ["react", "react", "run.start"]
            case "run.usage":
                assert not (effs or (r := s.state[subj]).open) and r.tokens == {"opus/input": 300}
                assert (r.outcome, r.finished, r.model, r.dollars) == ("lost", 0.0, "opus", 3.0)
            case "change.read":
                assert effs == [Effect("change.grade", {"change": subj, "head": h1})]
                assert (c := s.state[subj]).read == h1
                assert (c.title, c.status, c.base, c.branch, c.files) == ("fix", "open", "main", "fix", ("a.py",))
            case "context.merged":
                assert s.state[op := f"ctx-op-{s.state.seq}"].repo == subj
                assert effs == [Effect("context.read", dict(repo=subj, commit="c2", op=op, number=7, since=["c1"]))]
    if len(set(got.values())) > 1:
        raise WorkGrew(f"{kind}: {got}")
