from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from cc_unichat import judge, run
from cc_unichat.hosts import CAPS, LOCAL, META, local, queued
from cc_unichat.model import OWNER, Ask, Effect, Lane, Run, State, Task, until
from cc_unichat.spend import (
    BUDGET,
    DEFAULT,
    KEEP,
    Budget,
    Raise,
    age,
    bounds,
    hosts,
    lane_of,
    live,
    model_of,
    summary,
    today,
)
from tests.test_reduce import SAID, Story
from tests.walk import CEILINGS, walk

NY = "America/New_York"
CAPPED = {"0": 3.0, "1": 2.0, "2": 1.0}


def lane(story: Story, n: int) -> None:
    story("owner.said", f"C1/{n}.0", text=f"work {n}", channel="C1")
    story("judge.answered", f"ask-{story.state.seq}", question="route", lane=f"lane-{n}", channel="C1")


def capped() -> Story:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    story("run.ended", "run-3", outcome="ok", dollars=1.0)
    return story


def test_the_day_turns_at_midnight_in_the_owners_timezone_and_follows_daylight_saving() -> None:
    late = datetime(2026, 11, 17, 23, 30, tzinfo=ZoneInfo(NY)).timestamp()
    assert bounds(late, NY)[1] == datetime(2026, 11, 18, tzinfo=ZoneInfo(NY)).timestamp()
    assert (today(late, NY), today(late, "UTC")) == ("2026-11-17", "2026-11-18")
    start, end = bounds(datetime(2026, 11, 1, 12, tzinfo=ZoneInfo(NY)).timestamp(), NY)
    assert end - start == 25 * 3600


def test_a_ceiling_holds_new_runs_on_the_budget_and_tells_the_owner_once() -> None:
    story = capped()
    held = story.state["run-4"]
    assert held.held == {"run": "run-4", "role": "owner", "about": "lane-1", "lane": "lane-1", "events": [4]}
    assert held.wait == until(BUDGET) and story.state[BUDGET].open
    assert story.state["lane-1"].wait == until("run-4")
    effects = story("task", "ask-2", brief="build it")
    assert "run.start" not in story.kinds(effects)
    raised = list(story.state.of(Raise))
    assert [(r.key, r.lane, r.amount, r.open) for r in raised] == [("2", "lane-1", 1.0, True)]
    assert not [s for s in story.state.defects if s.startswith("stopped.")]


def test_raising_the_ceiling_starts_the_held_runs_and_an_undo_stops_the_next_ones() -> None:
    story = capped()
    story("task", "ask-2", brief="build it")
    raised = next(story.state.of(Raise))
    effects = story("decision.answered", raised.id, answer=raised.label)
    assert sorted(e.data["run"] for e in effects if e.kind == "run.start") == ["run-4", "run-5"]
    assert story.state["run-4"].held is None and story.state["run-4"].wait.deadline is not None
    story("run.ended", "run-5", outcome="ok", dollars=1.0)
    story("decision.undone", raised.id)
    assert story.state[raised.id].open
    story("task", "ask-2", brief="build more")
    assert story.state[f"run-{story.state.seq}"].held is not None


def test_a_typed_amount_replaces_the_raise_the_owner_tapped() -> None:
    story = capped()
    raised = next(story.state.of(Raise))
    story("decision.answered", raised.id, answer=raised.label)
    story("decision.undone", raised.id)
    story("decision.answered", raised.id, answer="Raise $2,500 today")
    assert summary(story.state, story.at)["ceilings"]["other"][1] == 2501.0
    story("decision.undone", raised.id)
    story("decision.answered", raised.id, answer="raise it by 2500")
    assert summary(story.state, story.at)["ceilings"]["other"][1] == 1.0


def test_meta_keeps_its_share_of_a_raised_ceiling() -> None:
    story = capped()
    raised = next(story.state.of(Raise))
    story("decision.answered", raised.id, answer="Raise $2,500 today")
    assert summary(story.state, story.at)["ceilings"]["meta"][1] == pytest.approx(0.15 * 2501)


def test_a_kept_stop_holds_runs_until_the_next_day_in_the_owners_timezone() -> None:
    story = capped()
    raised = next(story.state.of(Raise))
    story("decision.answered", raised.id, answer=KEEP)
    assert story.state["run-4"].held is not None
    deadline = story.state[BUDGET].wait.deadline
    assert deadline == bounds(0.0, NY)[1]
    story.at = deadline
    effects = story("deadline.fired", BUDGET, deadline=deadline)
    assert [e.data["run"] for e in effects if e.kind == "run.start"] == ["run-4"]
    assert story.state[BUDGET].wait.deadline == bounds(deadline, NY)[1]


def test_priority_work_runs_past_the_ceiling_that_stops_other_work() -> None:
    story = capped()
    story("owner.said", "C2/9.0", text="hotfix", channel="C2")
    effects = story("judge.answered", f"ask-{story.state.seq}", question="route", lane="lane-p", channel="C2", rank=1)
    assert [e.data["lane"] for e in effects if e.kind == "run.start"] == ["lane-p"]


def oracle_rank(state: State, lane: str | None) -> str:
    found = state.subjects.get(lane or "")
    return str(found.rank) if isinstance(found, Lane) else "2"


def test_no_run_starts_over_its_ranks_ceiling_and_meta_never_over_its_share_under_any_event_order() -> None:
    started = stopped = 0
    for seed in range(150):
        spent, meta, raised = defaultdict(float), 0.0, defaultdict(float)
        limits = {str(rank): float(dollars) for rank, dollars in DEFAULT["ceilings"].items()}
        prior = State()
        for state, event, effects in walk(seed, 90):
            limits = CEILINGS if event.kind == "budget.configured" else limits
            was = prior.subjects.get(event.subject)
            if event.kind == "run.ended" and isinstance(was, Run) and was.open and not state[was.id].open:
                spent[oracle_rank(state, was.lane)] += event.data.get("dollars", 0.0)
                meta += event.data.get("dollars", 0.0) if was.lane == META else 0.0
            for call in event.data.get("spent", []) if event.kind == "judge.answered" else []:
                spent[oracle_rank(state, META)] += call["dollars"]
                meta += call["dollars"]
            if isinstance(was, Raise) and event.kind == "decision.answered" and was.open:
                raised[was.key] += was.amount if state[was.id].answer == was.label else 0.0
            if isinstance(was, Raise) and event.kind == "decision.undone" and was.answer == was.label:
                raised[was.key] -= was.amount
            for effect in (e for e in effects if e.kind == "judge"):
                lane = lane_of(state, effect.data["about"])
                rank = oracle_rank(state, lane) if lane else "0"
                assert spent[rank] < limits[rank] + raised[rank], (seed, event, effect)
            for effect in (e for e in effects if e.kind == "run.start"):
                run = state[effect.data["run"]]
                rank = oracle_rank(state, run.lane)
                assert spent[rank] < limits[rank] + raised[rank], (seed, event, run.id)
                if run.lane == META:
                    meta_rank = oracle_rank(state, META)
                    assert meta < 0.15 * (limits[meta_rank] + raised[meta_rank]) + raised["meta"], (seed, event)
                started += 1
            stopped += sum(1 for r in state.of(Run) if r.held and not getattr(prior.subjects.get(r.id), "held", None))
            prior = state
    assert started > 0 and stopped > 0


def test_totals_equal_the_sum_of_runs_and_judge_calls_on_every_dimension() -> None:
    story = Story()
    lane(story, 1)
    spent = [
        {"model": "jev-1", "tokens": {"input": 900}, "dollars": 0.001},
        {
            "model": "sonnet",
            "tokens": {"input": 10, "cache_creation_input": 400, "cache_read_input": 2000},
            "dollars": 0.02,
        },
    ]
    story("judge.answered", "ask-1", question="route", lane="lane-1", spent=spent)
    tokens = {"opus/input": 5, "opus/output": 100, "opus/cache_read": 9000, "opus/cache_write": 300}
    story("run.ended", "run-2", outcome="ok", dollars=1.25, tokens=tokens, model="opus")
    shown = summary(story.state, 0.0)
    runs = [r for r in story.state.of(Run) if r.finished is not None]
    assert shown["dollars"] == pytest.approx(1.271) == sum(r.dollars for r in runs)
    for name, sums in shown["by"].items():
        assert sum(sums.values()) == pytest.approx(shown["dollars"]), name
    assert shown["by"]["role"] == pytest.approx({"owner": 1.25, "judge": 0.021})
    assert shown["by"]["lane"] == pytest.approx({"lane-1": 1.271})
    assert shown["tokens"] == {"input": 915, "output": 100, "cache_read": 11000, "cache_write": 700}
    assert shown["meta_share"] == 0.0


def test_a_live_run_counts_in_the_totals_as_it_does_against_its_ceiling() -> None:
    story = Story()
    lane(story, 1)
    story("run.alive", "run-2", offset=1, progress="working", dollars=2.5, tokens={"opus/input": 5})
    shown = summary(story.state, 0.0)
    assert shown["dollars"] == pytest.approx(2.5)
    assert shown["by"]["lane"] == pytest.approx({"lane-1": 2.5})
    assert sum(used for key, (used, _) in shown["ceilings"].items() if key != "meta") == pytest.approx(2.5)


def test_a_live_run_attributes_spend_by_model_once_the_model_is_known() -> None:
    story = Story()
    lane(story, 1)
    story("task", "ask-1", brief="build slugify", role="builder")
    story("run.started", "run-3", host="sprite-7", stream="/s/3.jsonl", pid=1)
    assert model_of(story.state["run-3"]) is None
    story(
        "run.alive",
        "run-3",
        offset=1,
        progress="Writing textkit/__init__.py",
        dollars=0.15,
        tokens={"claude-opus-5-5/cache_write": 61430, "claude-opus-5-5/cache_read": 177193},
    )
    shown = summary(story.state, 0.0)
    assert {k: v for k, v in shown["by"]["model"].items() if v > 0} == pytest.approx({"claude-opus-5-5": 0.15})
    assert "unknown" not in shown["by"]["model"]
    story("task", "ask-1", brief="implement slugify", role="implement", repo="o/r")
    assert model_of(story.state["run-6"]) is None
    story("run.started", "run-6", host="cursor", stream="/s/6.jsonl", model="gemini-4-neon")
    story("run.alive", "run-6", progress="working", dollars=0.05)
    assert {k: v for k, v in summary(story.state, 0.0)["by"]["model"].items() if v > 0} == pytest.approx(
        {"claude-opus-5-5": 0.15, "gemini-4-neon": 0.05}
    )


def test_a_fresh_run_shows_no_short_profile_name_until_its_model_is_reported() -> None:
    story = Story()
    lane(story, 1)
    story("task", "ask-1", brief="tidy tests", role="rote")
    story("run.started", "run-3", host="sprite-1", stream="/s/3.jsonl", pid=1)
    story("run.alive", "run-3", offset=1, progress="starting")
    assert model_of(story.state["run-3"]) is None
    shown = summary(story.state, 0.0)
    assert "sonnet" not in shown["by"]["model"] and "unknown" not in shown["by"]["model"]
    story("run.alive", "run-3", offset=2, progress="editing", dollars=0.02, tokens={"claude-sonnet-5-5/input": 900})
    assert model_of(story.state["run-3"]) == "claude-sonnet-5-5"


def test_a_product_task_queued_behind_a_meta_task_of_the_same_rank_goes_first() -> None:
    meta = Task(id="task-3", wait=OWNER, ask="ask-1", lane=META, brief="fix the class")
    product = Task(id="task-5", wait=OWNER, ask="ask-2", lane="lane-a", brief="ship it")
    urgent = Task(id="task-9", wait=OWNER, ask="ask-4", lane="lane-p", brief="hotfix", rank=1)
    assert [t.id for t in queued(State().put(meta, product, urgent))] == ["task-9", "task-5", "task-3"]


def test_at_most_twelve_local_sessions_run_and_the_next_waits_without_a_defect_until_one_ends() -> None:
    story = Story()
    lane(story, 0)
    for n in range(LOCAL):
        story("task", "ask-1", brief=f"local {n}", role="research")
    last = f"run-{story.state.seq}"
    assert story.state[last].held is not None
    assert len([r for r in story.state.live(Run) if r.held is None]) == LOCAL
    effects = story("run.ended", "run-3", outcome="ok")
    assert last in [e.data["run"] for e in effects if e.kind == "run.start"]
    assert story.state.defects == {} and not list(story.state.of(Raise))


def test_an_owner_message_starts_its_run_past_the_local_cap_while_a_task_wake_still_waits() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CEILINGS, meta=0.15, zone=NY)
    for n in range(LOCAL):
        lane(story, n)
    assert len([r for r in story.state.live(Run) if r.held is None and local(r)]) == LOCAL
    held = {"run": "run-5000", "role": "owner", "about": "lane-w", "lane": "lane-w"}
    story.state = story.state.put(
        Lane(id="lane-w", wait=until("run-5000"), channel="C1", run="run-5000"),
        Run(id="run-5000", wait=until("run-3"), role="owner", about="lane-w", lane="lane-w", held=held),
    )
    effects = story("owner.said", "C1/99.0", text="answer me", channel="C1")
    effects += story("judge.answered", f"ask-{story.state.seq}", question="route", lane="lane-99", channel="C1")
    started = [e.data["about"] for e in effects if e.kind == "run.start"]
    assert "lane-99" in started and "lane-w" not in started
    assert story.state["run-5000"].held is not None


def test_a_lane_that_still_owes_him_an_answer_starts_its_run_past_the_local_cap() -> None:
    story = Story()
    HELD = {"run": "run-5000", "role": "owner", "about": "lane-w", "lane": "lane-w"}
    story("budget.configured", BUDGET, ceilings=CEILINGS, meta=0.15, zone=NY)
    for n in range(LOCAL):
        lane(story, n)
    story.state = story.state.put(
        Lane(id="lane-w", wait=until("run-5000"), channel="C1", run="run-5000"),
        Run(id="run-5000", wait=until("run-3"), role="owner", about="lane-w", lane="lane-w", held=HELD),
    )
    story("run.alive", "run-2", offset=1)
    assert story.state["run-5000"].held is not None
    story.state = story.state.put(
        Ask(id="ask-77", wait=until("task-77"), words="fix it", source="C1/77.0", lane="lane-w")
    )
    effects = story("run.alive", "run-2", offset=2)
    assert "run-5000" in [e.data["run"] for e in effects if e.kind == "run.start"]


def test_a_coordinator_never_waits_behind_local_task_runs_while_tasks_still_wait_on_the_cap() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CEILINGS, meta=0.15, zone=NY)
    lane(story, 1)
    for i in range(LOCAL):
        story("task", "ask-2", brief=f"local {i}", role="research")
    assert len([r for r in story.state.live(Run) if r.held is None and local(r)]) == LOCAL
    lane(story, 2)
    assert story.state[f"run-{story.state.seq}"].held is None
    story("task", "ask-2", brief="one more", role="research")
    assert story.state[f"run-{story.state.seq}"].held is not None


def test_show_counts_the_hosts_released_today_and_lists_local_runs() -> None:
    story = Story()
    lane(story, 1)
    story("task", "ask-1", brief="build it")
    story("run.started", "run-3", host="sprite-7", stream="/s/3.jsonl", pid=1)
    effects = story("run.ended", "run-3", outcome="ok", dollars=2.0)
    assert "host.release" in story.kinds(effects)
    shown = hosts(story.state, 0.0)
    assert shown["released"] == 1 and shown["held"] == []
    assert [r["run"] for r in shown["local"]] == ["run-2"]


def test_live_summary_reports_empty_state_and_formats_ages() -> None:
    assert live(State(), 1000.0) == "Lanes: none\nRunning: none\nQueued: none\nOpen cards: none"
    ages = (age(None, 100.0), age(55.0, 100.0), age(100.0, 820.0), age(0.0, 3900.0))
    assert ages == ("starting", "45s", "12m", "1h5m")
    tasks = [Task(id=f"task-{i}", wait=OWNER, ask="ask-1", lane="lane-a", brief=f"work {i}") for i in range(1, 8)]
    state = State().put(Lane(id="lane-a", wait=OWNER, channel="C1"), *tasks)
    assert "  lane-a  waiting: task-1, task-2, task-3, task-4, task-5 (+2)" in live(state, 1000.0)


def test_the_budget_holds_ceilings_from_config_as_state() -> None:
    story = capped()
    assert story.state[BUDGET] == Budget(id=BUDGET, wait=story.state[BUDGET].wait, ceilings=CAPPED, meta=0.15, zone=NY)


def test_a_judge_question_over_its_ceiling_waits_on_the_budget_and_raising_it_asks_the_question() -> None:
    story = capped()
    said = story("say", "ask-2", doc=SAID)
    assert Effect("publish", {"post": "post-5"}) in said and "judge" not in story.kinds(said)
    held = story.state["run-5.judge0"]
    assert held.held == {"question": "advice", "about": "post-5"} and held.wait == until(BUDGET)
    assert story.state["post-5"].wait.deadline is not None
    raised = next(story.state.of(Raise))
    story.at = 7.0
    effects = story("decision.answered", raised.id, answer=raised.label)
    assert Effect("judge", {"question": "advice", "about": "post-5"}) in effects
    assert held.id not in story.state.subjects


def test_an_owner_message_lands_while_routing_waits_on_the_budget_only_once_incident_work_is_over() -> None:
    story = capped()
    effects = story("owner.said", "C1/5.0", text="staging is down", channel="C1")
    assert Effect("judge", {"question": "route", "about": "ask-5", "channel": "C1"}) in effects
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    story("owner.said", "C1/2.0", text="staging is down", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-hot", channel="C1", rank=0)
    story("run.ended", "run-3", outcome="ok", dollars=3.0)
    effects = story("owner.said", "C1/5.0", text="still down", channel="C1")
    assert Effect("react", {"ref": "C1/5.0", "emoji": "eyes"}) in effects
    assert not [e for e in effects if e.kind == "judge" and e.data["about"] == "ask-5"]
    assert story.state["ask-5"].wait == until("run-5.judge0")
    assert story.state["run-5.judge0"].wait == until(BUDGET)


def test_a_live_runs_spend_so_far_counts_against_its_ceiling_and_survives_a_lost_ending() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    story("run.alive", "run-3", progress="Bash: make", dollars=1.5)
    assert story.state["run-3"].dollars == 1.5 and story.state["run-3"].finished is None
    lane(story, 2)
    assert story.state["run-6"].held is not None and story.state["run-6"].wait == until(BUDGET)
    story("run.ended", "run-3", outcome="lost")
    assert story.state["run-3"].dollars == 1.5


def test_a_run_lost_to_a_lapsed_lease_keeps_its_spend_so_far() -> None:
    story = Story()
    lane(story, 1)
    story("run.started", "run-2", stream="/s/2.jsonl", pid=7, host="local")
    story("run.alive", "run-2", offset=9, progress="Bash: make", dollars=0.4, tokens={"opus/output": 30})
    for answer in ({"progress": "Bash: make"}, None):
        story.at = story.state["run-2"].wait.deadline
        story("deadline.fired", "run-2", deadline=story.at)
        if answer:
            story("run.alive", "run-2", **answer)
    story("run.ended", "run-2", outcome="lost", result="stopped: silent through its check and one more lease")
    assert story.state["run-2"].outcome == "lost"
    assert (story.state["run-2"].dollars, story.state["run-2"].tokens) == (0.4, {"opus/output": 30})


@pytest.mark.anyio
async def test_a_pending_start_is_held_when_a_ceiling_was_reached_since_it_was_admitted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    story = Story()
    story.at = time.time()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    lane(story, 2)
    start = next(e for e in story.effects if e.kind == "run.start" and e.data["run"] == "run-5")
    story("run.ended", "run-3", outcome="ok", dollars=1.0)
    outcome = await run.start("5.0", start, story.state)
    assert outcome == ("run.held", "run-5", dict(start.data))
    assert not (tmp_path / "runs").exists()
    story(outcome[0], outcome[1], **outcome[2])
    assert story.state["run-5"].held == start.data and story.state["run-5"].wait == until(BUDGET)
    raised = next(story.state.of(Raise))
    effects = story("decision.answered", raised.id, answer=raised.label)
    assert start in effects


@pytest.mark.anyio
async def test_a_pending_advice_call_is_held_when_a_ceiling_was_reached_since_it_was_admitted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def jev(*args: object) -> None:
        raise AssertionError("a judge call over the ceiling reached the model")

    monkeypatch.setattr(judge, "jev", jev)
    story = Story()
    story.at = time.time()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    post = next(e for e in story("say", "ask-2", doc=SAID) if e.kind == "judge").data["about"]
    asked = Effect("judge", {"question": "advice", "about": post})
    story("run.ended", "run-3", outcome="ok", dollars=1.0)
    outcome = await judge.judge("6.0", asked, story.state)
    assert outcome == ("judge.held", asked.data["about"], dict(asked.data))
    story(outcome[0], outcome[1], **outcome[2])
    held = next(r for r in story.state.live(Run) if r.held == asked.data)
    assert held.wait == until(BUDGET)
    raised = next(story.state.of(Raise))
    assert asked in story("decision.answered", raised.id, answer=raised.label)


def test_spend_and_web_share_one_ask_attribution_including_page_rewrites_and_checks() -> None:
    from cc_unichat import pages, web
    from cc_unichat.spend import ask_of

    story = Story()
    story.at = time.time()
    story("owner.said", "C1/1.0", text="First ask", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    turn1 = story.state["lane-a"].run
    assert turn1 is not None and story.state[turn1].asks == frozenset({"ask-1"})
    story(
        "decide",
        "ask-1",
        doc={"title": "Pick one?", "blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}]}]},
    )
    dec_id = f"dec-{story.state.seq}"
    dec_page = f"page-{dec_id}"
    story("page", dec_id, page=dec_page, title="Pick one", blocks=[{"kind": "text", "text": "Details."}])
    story(
        "post.rewritten",
        dec_page,
        doc=story.state[dec_page].doc,
        was=story.state[dec_page].doc,
        spent=[{"model": "gemini", "tokens": {}, "dollars": 0.12}],
    )
    story("say", "ask-1", doc=SAID)
    post_id = f"post-{story.state.seq}"
    story("judge.answered", post_id, question="advice", spent=[{"model": "jev", "tokens": {}, "dollars": 0.15}])
    story("run.ended", turn1, outcome="ok", dollars=0.20)

    story("page", "lane-a", page="page-lane-a", title="Lane page", blocks=[{"kind": "text", "text": "Summary."}])
    story(
        "post.rewritten",
        "page-lane-a",
        doc=story.state["page-lane-a"].doc,
        was=story.state["page-lane-a"].doc,
        spent=[{"model": "gemini", "tokens": {}, "dollars": 0.30}],
    )

    story("owner.said", "C1/2.0", text="Second ask", channel="C1")
    ask2 = f"ask-{story.state.seq}"
    story("judge.answered", ask2, question="route", lane="lane-a", channel="C1")
    turn2 = story.state["lane-a"].run
    assert turn2 is not None
    story("run.ended", turn2, outcome="ok", dollars=0.25)

    multi = Run(
        id="run-multi",
        wait=None,
        role="owner",
        about="lane-a",
        lane="lane-a",
        asks=frozenset({"ask-1", ask2}),
        outcome="ok",
        dollars=0.40,
        finished=story.at,
    )
    state = story.state.put(multi)

    assert ask_of(state, turn1) == "ask-1"
    assert ask_of(state, turn2) == ask2
    assert ask_of(state, "run-multi") is None
    assert ask_of(state, dec_page) == "ask-1"
    assert ask_of(state, "page-lane-a") is None

    view = web.project(state, story.at)
    by_ask = view["cost"]["by"]["ask"]
    assert by_ask["ask-1"] == pytest.approx(0.20 + 0.12 + 0.15)
    assert by_ask[ask2] == pytest.approx(0.25)
    assert by_ask["unknown"] == pytest.approx(0.30 + 0.40)
    assert sum(by_ask.values()) == pytest.approx(view["cost"]["dollars"])
    assert view["cost"]["by"]["lane"]["lane-a"] == pytest.approx(view["cost"]["dollars"])

    rows = {r["id"]: r for r in view["runs"]}
    assert rows[turn1]["ask"] == "ask-1"
    assert rows[turn2]["ask"] == ask2
    assert rows["run-multi"]["ask"] is None
    assert rows["run-multi"]["for_title"] == pages.lane_name(state, "lane-a")


def test_hosted_rank_caps_count_only_remote_and_cursor_runs() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    assert "judge" in story.kinds(story("say", "ask-2", doc=SAID))
    for i in range(CAPS[2] + 1):
        effs = story("task", "ask-2", brief=f"local {i}", role="research")
        assert "run.start" in story.kinds(effs)
    started = [
        "run.start" in story.kinds(story("task", "ask-2", brief=f"remote {i}", role="builder"))
        for i in range(CAPS[2] + 1)
    ]
    assert started == [True] * CAPS[2] + [False] and story.state.defects == {}


def test_lane_caps_give_each_lane_its_own_cap_so_lane_meta_runs_independently() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY, caps=2)
    lane(story, 1)
    fixes = [Task(id=f"task-{90 + i}", wait=OWNER, ask="ask-2", lane=META, brief=f"fix {i}") for i in range(3)]
    story.state = story.state.put(
        *fixes, Run(id="run-90", wait=until("run-90"), role="builder", about="task-90", lane=META)
    )
    effects = []
    for i in range(3):
        effects += story("task", "ask-2", brief=f"spike {i}", role="builder")
    assert [e.data["about"] for e in effects if e.kind == "run.start" and e.data["lane"] == META] == ["task-91"]
    assert sorted(t.id for t in queued(story.state) if t.lane == META and t.ask == "ask-2") == ["task-92"]
    assert len([t for t in queued(story.state) if t.lane == "lane-1"]) == 1


def _lose_by_deadline(story: Story, run_id: str) -> None:
    while story.state[run_id].open:
        story.at = story.state[run_id].wait.deadline
        story("deadline.fired", run_id, deadline=story.at)


def _new_impl(story: Story, ask_id: str, brief: str) -> str:
    story("task", ask_id, brief=brief, role="implement", repo="o/r")
    return max((r.id for r in story.state.live(Run) if r.role == "implement"), key=lambda i: int(i.split("-")[1]))


def test_review_119553_exact_bound_offline_regressions(tmp_path: Path) -> None:
    from cc_unichat.log import Log
    from cc_unichat.spend import USAGE_V

    # 1. $5 cumulative then two earlier distinct $3 reports => $6 (zero-delta evidence preserved on first $3).
    s1 = Story()
    lane(s1, 1)
    s1("run.ended", "run-2", outcome="ok")
    a1, b1, c1 = _new_impl(s1, "ask-1", "a"), _new_impl(s1, "ask-1", "b"), _new_impl(s1, "ask-1", "c")
    s1("run.ended", a1, outcome="stopped")
    s1("run.ended", b1, outcome="stopped")
    s1("run.ended", c1, outcome="ok", dollars=5.0, tokens={"gem/input": 500}, session="bc-1", usage_v=USAGE_V)
    assert summary(s1.state, s1.at)["dollars"] == pytest.approx(5.0)
    s1("run.usage", a1, dollars=3.0, tokens={"gem/input": 300}, session="bc-1", usage_key="bc-1:cr-a")
    assert s1.state[a1].dollars == 0.0 and s1.state[a1].usage and s1.state[a1].usage["p"]["bc-1:cr-a"][""] == 3.0
    s1("run.usage", b1, dollars=3.0, tokens={"gem/input": 300}, session="bc-1", usage_key="bc-1:cr-b")
    assert summary(s1.state, s1.at)["dollars"] == pytest.approx(6.0)
    assert summary(s1.state, s1.at)["tokens"] == {"input": 600}

    # 2. $5 cumulative on reporting run A, then A per-run $3 and other earlier B per-run $4 => $7 (and reversed).
    for order in ("cum_a_b", "a_cum_b", "b_cum_a"):
        s2 = Story()
        lane(s2, 1)
        s2("run.ended", "run-2", outcome="ok")
        a2, b2 = _new_impl(s2, "ask-1", "a"), _new_impl(s2, "ask-1", "b")
        if order == "cum_a_b":
            s2("run.ended", a2, outcome="ok", dollars=5.0, tokens={"gem/input": 500}, session="bc-2", usage_v=USAGE_V)
            s2("run.ended", b2, outcome="stopped")
            s2("run.usage", a2, dollars=3.0, tokens={"gem/input": 300}, session="bc-2", usage_key="bc-2:cr-a")
            s2("run.usage", b2, dollars=4.0, tokens={"gem/input": 400}, session="bc-2", usage_key="bc-2:cr-b")
        elif order == "a_cum_b":
            s2(
                "run.ended",
                a2,
                outcome="ok",
                dollars=3.0,
                tokens={"gem/input": 300},
                session="bc-2",
                usage_key="bc-2:cr-a",
            )
            s2("run.ended", b2, outcome="stopped")
            s2("run.usage", a2, dollars=5.0, tokens={"gem/input": 500}, session="bc-2")
            s2("run.usage", b2, dollars=4.0, tokens={"gem/input": 400}, session="bc-2", usage_key="bc-2:cr-b")
        else:
            s2(
                "run.ended",
                b2,
                outcome="ok",
                dollars=4.0,
                tokens={"gem/input": 400},
                session="bc-2",
                usage_key="bc-2:cr-b",
            )
            s2("run.ended", a2, outcome="ok", dollars=5.0, tokens={"gem/input": 500}, session="bc-2", usage_v=USAGE_V)
            s2("run.usage", a2, dollars=3.0, tokens={"gem/input": 300}, session="bc-2", usage_key="bc-2:cr-a")
        assert summary(s2.state, s2.at)["dollars"] == pytest.approx(7.0), order
        assert summary(s2.state, s2.at)["tokens"] == {"input": 700}, order

    # 3. $5 cumulative then admit X (fresh, cap-held, and run.held retry) then cumulative $6 and X $4 => $9 (and rev).
    for mode in ("fresh", "fresh_rev", "cap_held", "run_held_after", "run_held_before"):
        s3 = Story()
        caps = 1 if mode == "cap_held" else 4
        ceilings = {"0": 10.0, "1": 10.0, "2": 5.0 if mode.startswith("run_held") else 100.0}
        s3("budget.configured", BUDGET, ceilings=ceilings, meta=0.15, zone=NY, caps=caps)
        lane(s3, 1)
        s3("run.ended", "run-3", outcome="ok")
        a3 = _new_impl(s3, "ask-2", "a")
        if mode == "cap_held":
            s3("task", "ask-2", brief="x", role="implement", repo="o/r")
            tb = max((t.id for t in s3.state.live(Task) if t.role == "implement"), key=lambda i: int(i.split("-")[1]))
            x3 = f"run-{s3.state.seq}"
            s3.state = s3.state.put(Run(id=x3, wait=OWNER, role="implement", about=tb, lane="lane-1"))
            s3("run.held", x3, run=x3, role="implement", about=tb, lane="lane-1")
            assert s3.state[x3].held is not None and s3.state[x3].admitted is None
            s3("run.ended", a3, outcome="ok", dollars=5.0, tokens={"gem/input": 500}, session="bc-3", usage_v=USAGE_V)
            assert s3.state[x3].held is None and s3.state[x3].admitted == s3.state.seq
        elif mode == "run_held_after":
            x3 = _new_impl(s3, "ask-2", "x")
            early_admit = s3.state[x3].admitted
            assert early_admit is not None
            s3("run.ended", a3, outcome="ok", dollars=5.0, tokens={"gem/input": 500}, session="bc-3", usage_v=USAGE_V)
            s3("run.held", x3, run=x3, role="implement", about=s3.state[x3].about, lane="lane-1")
            assert s3.state[x3].held is not None and s3.state[x3].admitted is None
            s3("budget.configured", BUDGET, ceilings={"0": 10.0, "1": 10.0, "2": 100.0}, meta=0.15, zone=NY, caps=4)
            assert s3.state[x3].held is None and s3.state[x3].admitted > early_admit
        elif mode == "run_held_before":
            x3 = _new_impl(s3, "ask-2", "x")
            early_admit = s3.state[x3].admitted
            assert early_admit is not None
            s3("run.alive", a3, offset=1, dollars=5.0, tokens={"gem/input": 500}, session="bc-3", usage_v=USAGE_V)
            s3("run.held", x3, run=x3, role="implement", about=s3.state[x3].about, lane="lane-1")
            assert s3.state[x3].held is not None and s3.state[x3].admitted is None
            s3("run.ended", a3, outcome="ok", dollars=5.0, tokens={"gem/input": 500}, session="bc-3", usage_v=USAGE_V)
            s3("budget.configured", BUDGET, ceilings={"0": 10.0, "1": 10.0, "2": 100.0}, meta=0.15, zone=NY, caps=4)
            assert s3.state[x3].held is None and s3.state[x3].admitted > early_admit
        else:
            s3("run.ended", a3, outcome="ok", dollars=5.0, tokens={"gem/input": 500}, session="bc-3", usage_v=USAGE_V)
            x3 = _new_impl(s3, "ask-2", "x")
        if mode == "fresh_rev":
            s3(
                "run.ended",
                x3,
                outcome="ok",
                dollars=4.0,
                tokens={"gem/input": 400},
                session="bc-3",
                usage_key="bc-3:cr-x",
            )
            s3("run.usage", a3, dollars=6.0, tokens={"gem/input": 600}, session="bc-3")
        else:
            s3("run.usage", a3, dollars=6.0, tokens={"gem/input": 600}, session="bc-3")
            s3(
                "run.ended",
                x3,
                outcome="ok",
                dollars=4.0,
                tokens={"gem/input": 400},
                session="bc-3",
                usage_key="bc-3:cr-x",
            )
        assert summary(s3.state, s3.at)["dollars"] == pytest.approx(9.0), mode
        assert summary(s3.state, s3.at)["tokens"] == {"input": 900}, mode

    # 3b. Duplicate provider run key reported across two distinct Run subjects deduplicates and only adds growth.
    sd = Story()
    lane(sd, 1)
    sd("run.ended", "run-2", outcome="ok")
    da, db_r = _new_impl(sd, "ask-1", "da"), _new_impl(sd, "ask-1", "db")
    sd("run.ended", da, outcome="ok", dollars=3.0, tokens={"gem/input": 300}, session="bc-d", usage_key="bc-d:cr-1")
    sd("run.ended", db_r, outcome="ok", dollars=3.0, tokens={"gem/input": 300}, session="bc-d", usage_key="bc-d:cr-1")
    assert summary(sd.state, sd.at)["dollars"] == pytest.approx(3.0) and summary(sd.state, sd.at)["tokens"] == {
        "input": 300
    }
    sd("run.usage", db_r, dollars=4.0, tokens={"gem/input": 400}, session="bc-d", usage_key="bc-d:cr-1")
    assert summary(sd.state, sd.at)["dollars"] == pytest.approx(4.0) and summary(sd.state, sd.at)["tokens"] == {
        "input": 400
    }

    # 4. A $0.30 progress lost (day 1), B $0.50 progress open, A late cumulative $1.40 (day 2), B lost => $1.40!
    day1 = datetime(2026, 11, 17, 23, 0, tzinfo=ZoneInfo(NY)).timestamp()
    day2 = datetime(2026, 11, 18, 0, 5, tzinfo=ZoneInfo(NY)).timestamp()
    s4 = Story()
    s4.at = day1
    s4("budget.configured", BUDGET, ceilings=DEFAULT["ceilings"], meta=0.15, zone=NY)
    lane(s4, 1)
    s4("run.ended", "run-3", outcome="ok")
    s4("task", "ask-2", brief="a")
    ra4 = next(r.id for r in s4.state.live(Run) if r.role == "builder")
    s4("run.started", ra4, stream="/s/a.jsonl", pid=11, host="m-1", workspace="w-1")
    s4("run.alive", ra4, offset=5, dollars=0.30, tokens={"opus/input": 30}, session="s-4", usage_v=USAGE_V)
    _lose_by_deadline(s4, ra4)
    a4_finished = s4.state[ra4].finished
    assert s4.state[ra4].outcome == "lost" and s4.state[ra4].session is None
    assert run.warm(s4.state, s4.state[ra4].about, s4.at) is None
    rb4 = next(r.id for r in s4.state.live(Run) if r.about == s4.state[ra4].about)
    s4.at = day2
    s4("run.started", rb4, stream="/s/b.jsonl", pid=12, host="m-1", workspace="w-1")
    s4("run.alive", rb4, offset=5, dollars=0.50, tokens={"opus/input": 50}, session="s-4", usage_v=USAGE_V)
    s4("run.usage", ra4, dollars=1.40, tokens={"opus/input": 140}, session="s-4", model="opus")
    assert s4.state[ra4].finished == a4_finished and s4.state[ra4].session is None and s4.state[ra4].outcome == "lost"
    assert s4.state[ra4].dollars == pytest.approx(0.90) and s4.state[rb4].dollars == pytest.approx(0.50)
    _lose_by_deadline(s4, rb4)
    assert s4.state[ra4].dollars + s4.state[rb4].dollars == pytest.approx(1.40)
    assert s4.state[ra4].tokens["opus/input"] + s4.state[rb4].tokens["opus/input"] == 140
    assert summary(s4.state, day1)["dollars"] == pytest.approx(0.90)
    assert summary(s4.state, day2)["dollars"] == pytest.approx(0.50)

    # 4b. Open provisional progress $2.00 on B never suppresses A's authoritative cumulative $1.40 when B settles lower.
    s4b = Story()
    lane(s4b, 1)
    s4b("run.ended", "run-2", outcome="ok")
    s4b("task", "ask-1", brief="a")
    ra4b = next(r.id for r in s4b.state.live(Run) if r.role == "builder")
    s4b("run.started", ra4b, stream="/s/a.jsonl", pid=11, host="m-1", workspace="w-1")
    s4b("run.alive", ra4b, offset=5, dollars=0.30, tokens={"opus/input": 30}, session="s-4b", usage_v=USAGE_V)
    _lose_by_deadline(s4b, ra4b)
    rb4b = next(r.id for r in s4b.state.live(Run) if r.about == s4b.state[ra4b].about)
    s4b("run.alive", rb4b, offset=5, dollars=2.00, tokens={"opus/input": 200}, session="s-4b", usage_v=USAGE_V)
    s4b("run.usage", ra4b, dollars=1.40, tokens={"opus/input": 140}, session="s-4b")
    assert s4b.state[ra4b].dollars == pytest.approx(0.30) and s4b.state[ra4b].usage["c"]
    s4b("run.ended", rb4b, outcome="ok", dollars=0.50, tokens={"opus/input": 50}, session="s-4b", usage_key="s-4b:b")
    assert s4b.state[ra4b].dollars + s4b.state[rb4b].dollars == pytest.approx(1.40)
    assert s4b.state[ra4b].tokens["opus/input"] + s4b.state[rb4b].tokens["opus/input"] == 140

    # 5. A $3/300 then B progress $2/200 then cumulative $5 without tokens => 500 tokens (all variants + rebuild).
    for a_mode, end_tokens in (
        ("per_run", None),
        ("per_run", {}),
        ("cumulative", None),
        ("cumulative", {}),
    ):
        db = tmp_path / f"reg5-{a_mode}-{end_tokens is not None}.db"
        log, st, now = Log(db), State(), 100.0

        def step(kind: str, sub: str, data: dict[str, object]) -> None:
            nonlocal st
            st, _ = log.append(st, now, kind, sub, data)

        step("owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
        step("judge.answered", "ask-1", {"question": "route", "lane": "lane-1", "channel": "C1"})
        step("run.ended", "run-2", {"outcome": "ok"})
        step("task", "ask-1", {"brief": "a"})
        ra = next(r.id for r in st.live(Run) if r.role == "builder")
        a_end: dict[str, object] = {
            "outcome": "ok",
            "dollars": 3.0,
            "tokens": {"m/input": 300},
            "session": "s-5",
            "usage_v": USAGE_V,
        }
        if a_mode == "per_run":
            a_end["usage_key"] = "s-5:cr-a"
        step("run.ended", ra, a_end)
        step("task", "ask-1", {"brief": "b"})
        rb = next(r.id for r in st.live(Run) if r.role == "builder")
        step(
            "run.alive",
            rb,
            {"offset": 5, "dollars": 2.0, "tokens": {"m/input": 200}, "session": "s-5", "usage_v": USAGE_V},
        )
        b_end: dict[str, object] = {"outcome": "ok", "dollars": 5.0, "session": "s-5", "usage_v": USAGE_V}
        if end_tokens is not None:
            b_end["tokens"] = end_tokens
        step("run.ended", rb, b_end)
        log.db.close()
        for rebuild in (False, True):
            reopened = Log(db)
            try:
                got = reopened.replay(rebuild=rebuild)
                shown = summary(got, now)
                assert shown["dollars"] == pytest.approx(5.0), (a_mode, end_tokens, rebuild)
                assert shown["tokens"] == {"input": 500}, (a_mode, end_tokens, rebuild)
            finally:
                reopened.db.close()


def test_randomized_usage_sequences_match_exact_lower_bound_oracle_and_replay(tmp_path: Path) -> None:
    import random

    from cc_unichat.log import Log
    from cc_unichat.spend import USAGE_V, usage_update

    tok_keys = ("m/input", "m/output")
    for seed in range(100):
        rng = random.Random(seed)
        db = tmp_path / f"fuzz-{seed}.db"
        log, st, now = Log(db), State(), 1000.0

        def step(kind: str, sub: str, data: dict[str, object]) -> int:
            nonlocal st
            st, _ = log.append(st, now, kind, sub, data)
            return st.seq

        step("budget.configured", BUDGET, DEFAULT | {"caps": 8})
        step("owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
        step("judge.answered", "ask-2", {"question": "route", "lane": "lane-1", "channel": "C1"})
        step("run.ended", "run-3", {"outcome": "ok"})

        runs: list[str] = []
        admit_map: dict[str, int] = {}
        # Ground-truth evidence: per_ev[run_id][pk][metric] = val; cum_ev = [(seq, {metric: val})]
        per_ev: dict[str, dict[str, dict[str, float]]] = {}
        cum_ev: list[tuple[int, dict[str, float]]] = []
        closed_snap: dict[str, tuple[str | None, str | None, float | None, str | None]] = {}
        prov_keys: dict[str, str] = {}

        def oracle_bound(metric: str) -> float:
            agg: dict[str, tuple[int, float]] = {}
            for rid, pmap in per_ev.items():
                a = admit_map[rid]
                for pk, vals in pmap.items():
                    if (v := vals.get(metric, 0.0)) > 0:
                        oa, ov = agg.get(pk, (a, 0.0))
                        agg[pk] = (min(oa, a), max(ov, v))
            base = sum(v for _, v in agg.values())
            terms = [
                t + sum(v for a, v in agg.values() if a >= s) for s, row in cum_ev if (t := row.get(metric, 0.0)) > 0
            ]
            return max([base, *terms])

        for _ in range(30):
            open_runs = [r for r in runs if st[r].open]
            closed_runs = [r for r in runs if not st[r].open]
            choices = ["admit"] if len(runs) < 6 else []
            if open_runs:
                choices += ["alive", "end_per", "end_cum", "end_lost"]
            if closed_runs:
                choices += ["late_per", "late_cum", "late_per", "late_cum"]
            act = rng.choice(choices)
            if act == "admit":
                step("task", "ask-2", {"brief": f"t-{len(runs)}", "role": "implement", "repo": "o/r"})
                rid = max((r.id for r in st.live(Run) if r.role == "implement"), key=lambda i: int(i.split("-")[1]))
                if rng.random() < 0.25:
                    step("run.held", rid, {"run": rid, "role": "implement", "about": st[rid].about, "lane": "lane-1"})
                runs.append(rid)
                admit_map[rid] = st[rid].admitted
                per_ev[rid] = {}
                prov_keys[rid] = f"bc-f:cr-{len(runs)}"
                continue
            d_val = rng.choice([0.0, 0.5, 1.0, 2.0, 3.0, 5.0, 7.0])
            t_vals = {k: rng.choice([0, 50, 100, 200, 300, 500]) for k in tok_keys if rng.random() < 0.75}
            pos_m: dict[str, float] = {k: v for k, v in t_vals.items() if v > 0}
            if d_val > 0:
                pos_m[""] = d_val
            if act == "alive":
                rid = rng.choice(open_runs)
                step(
                    "run.alive",
                    rid,
                    {"offset": st.seq, "dollars": d_val, "tokens": t_vals, "session": "bc-f", "usage_v": USAGE_V},
                )
                if pos_m:
                    pk = next(iter(per_ev[rid])) if len(per_ev[rid]) == 1 else rid
                    row = per_ev[rid].setdefault(pk, {})
                    for k, v in pos_m.items():
                        row[k] = max(row.get(k, 0.0), v)
            elif act == "end_lost":
                rid = rng.choice(open_runs)
                step("run.ended", rid, {"outcome": "lost", "result": "lost: gone"})
                r = st[rid]
                closed_snap[rid] = (r.outcome, r.result, r.finished, r.session)
            elif act in ("end_per", "end_cum"):
                rid = rng.choice(open_runs)
                payload: dict[str, object] = {"outcome": "ok", "dollars": d_val, "session": "bc-f", "usage_v": USAGE_V}
                if t_vals or rng.random() < 0.5:
                    payload["tokens"] = t_vals
                if act == "end_per":
                    payload["usage_key"] = prov_keys[rid]
                ev_seq = step("run.ended", rid, payload)
                if pos_m:
                    if rid in per_ev[rid]:
                        left = {k: v for k, v in per_ev[rid].pop(rid).items() if k not in pos_m}
                        if left:
                            per_ev[rid][rid] = left
                    if act == "end_per":
                        pk = prov_keys[rid]
                        if rid in per_ev[rid]:
                            old = per_ev[rid].pop(rid)
                            dst = per_ev[rid].setdefault(pk, {})
                            for k, v in old.items():
                                dst[k] = max(dst.get(k, 0.0), v)
                        dst = per_ev[rid].setdefault(pk, {})
                        for k, v in pos_m.items():
                            dst[k] = max(dst.get(k, 0.0), v)
                    else:
                        cum_ev.append((ev_seq, dict(pos_m)))
                r = st[rid]
                closed_snap[rid] = (r.outcome, r.result, r.finished, r.session)
            else:
                rid = rng.choice(closed_runs)
                before_d, before_t = st[rid].dollars, dict(st[rid].tokens)
                payload = {"dollars": d_val, "session": "bc-f"}
                if t_vals:
                    payload["tokens"] = t_vals
                if act == "late_per":
                    payload["usage_key"] = prov_keys[rid]
                ev_seq = step("run.usage", rid, payload)
                if pos_m:
                    if act == "late_per":
                        pk = prov_keys[rid]
                        if rid in per_ev[rid]:
                            old = per_ev[rid].pop(rid)
                            dst = per_ev[rid].setdefault(pk, {})
                            for k, v in old.items():
                                dst[k] = max(dst.get(k, 0.0), v)
                        dst = per_ev[rid].setdefault(pk, {})
                        for k, v in pos_m.items():
                            dst[k] = max(dst.get(k, 0.0), v)
                    else:
                        cum_ev.append((ev_seq, dict(pos_m)))
                # Closed run never reopens, never alters identity/time/outcome, never decreases recorded charges.
                r = st[rid]
                assert not r.open and (r.outcome, r.result, r.finished, r.session) == closed_snap[rid]
                assert r.dollars >= before_d - 1e-12
                for k, v in before_t.items():
                    assert r.tokens.get(k, 0) >= v
                # Repeating exact same late report immediately is a no-op.
                assert usage_update(st, st[rid], payload, st.seq + 1, late=True) is None

            assert sum(st[r].dollars for r in runs) == pytest.approx(oracle_bound("")), (seed, act)
            for tk in tok_keys:
                assert sum(st[r].tokens.get(tk, 0) for r in runs) == int(oracle_bound(tk)), (seed, act, tk)

        log.db.close()
        for rebuild in (False, True):
            reopened = Log(db)
            try:
                got = reopened.replay(rebuild=rebuild)
                assert sum(got[r].dollars for r in runs) == pytest.approx(oracle_bound("")), (seed, rebuild)
                for tk in tok_keys:
                    assert sum(got[r].tokens.get(tk, 0) for r in runs) == int(oracle_bound(tk)), (seed, rebuild, tk)
            finally:
                reopened.db.close()


def test_review_127689_legacy_cumulative_point_alias_keys_and_mixed_increases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json

    from cc_unichat import log as log_mod
    from cc_unichat.hosts import seq
    from cc_unichat.log import Log
    from cc_unichat.spend import USAGE_V, usage_update

    # 1. Review 127689 + mixed legacy/prospective increases + late per-run & cumulative on legacy row B itself.
    for order in ("cum_then_x", "x_then_cum"):
        db = tmp_path / f"rev127689-{order}.db"
        lg, st = Log(db), State()

        def step(kind: str, sub: str, data: dict[str, object]) -> int:
            nonlocal st
            st, _ = lg.append(st, 1000.0, kind, sub, data)
            return st.seq

        step("budget.configured", BUDGET, DEFAULT | {"caps": 8})
        step("owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
        step("judge.answered", "ask-2", {"question": "route", "lane": "lane-1", "channel": "C1"})
        step("run.ended", "run-3", {"outcome": "ok"})
        step("task", "ask-2", {"brief": "a0", "role": "implement", "repo": "o/r"})
        a0 = max((r.id for r in st.live(Run) if r.role == "implement"), key=seq)
        step("run.ended", a0, {"outcome": "stopped"})
        step("task", "ask-2", {"brief": "a", "role": "implement", "repo": "o/r"})
        ra = max((r.id for r in st.live(Run) if r.role == "implement"), key=seq)
        step("run.ended", ra, {"outcome": "stopped"})
        step("task", "ask-2", {"brief": "b", "role": "implement", "repo": "o/r"})
        rb = max((r.id for r in st.live(Run) if r.role == "implement"), key=seq)
        step(
            "run.ended",
            rb,
            {"outcome": "ok", "dollars": 5.0, "tokens": {"gem/input": 500, "gem/output": 100}, "session": "bc-leg"},
        )
        # Strip admitted & usage from saved schema + rows to simulate pre-upgrade saved state.
        raw_schema = json.loads(lg.db.execute("select value from state where key = 'schema'").fetchone()[0])
        for f in ("admitted", "usage"):
            raw_schema["Run"].pop(f)
        lg.db.execute("update state set value = ? where key = 'schema'", (json.dumps(raw_schema),))
        for rid in (a0, ra, rb):
            raw = json.loads(lg.db.execute("select data from subjects where id = ?", (rid,)).fetchone()[0])
            for f in ("admitted", "usage"):
                raw.pop(f, None)
            lg.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw), rid))
        lg.db.close()

        with monkeypatch.context() as mp:
            mp.setattr(log_mod, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
            lg = Log(db)
            st = lg.replay()
            assert st[a0].admitted is None and st[ra].admitted is None and st[rb].admitted is None

        # Late per-run $3 on A leaves $5 (not $8), retaining zero-delta evidence.
        pa = {
            "dollars": 3.0,
            "tokens": {"gem/input": 300, "gem/output": 60},
            "session": "bc-leg",
            "usage_key": "bc-leg:cr-a",
        }
        assert usage_update(st, st[ra], pa, st.seq + 1, late=True) is not None
        step("run.usage", ra, pa)
        assert st[ra].dollars == 0.0 and st[ra].dollars + st[rb].dollars == pytest.approx(5.0)
        assert usage_update(st, st[ra], pa, st.seq + 1, late=True) is None

        # Late per-run $2 directly on legacy row B itself leaves $5 (not $7) and preserves B's legacy $5 anchor in l.
        pb = {
            "dollars": 2.0,
            "tokens": {"gem/input": 200, "gem/output": 40},
            "session": "bc-leg",
            "usage_key": "bc-leg:cr-b",
        }
        step("run.usage", rb, pb)
        assert st[rb].dollars == pytest.approx(5.0) and st[rb].usage["l"][""] == 5.0

        # Admit X post-upgrade, then B gets late cumulative $6 and X reports per-run $4 => $9 in BOTH arrival orders!
        step("task", "ask-2", {"brief": "x", "role": "implement", "repo": "o/r"})
        rx = max((r.id for r in st.live(Run) if r.role == "implement"), key=seq)
        assert st[rx].admitted is not None and st[rx].admitted > seq(rb)
        if order == "cum_then_x":
            step(
                "run.usage", rb, {"dollars": 6.0, "tokens": {"gem/input": 600, "gem/output": 120}, "session": "bc-leg"}
            )
            assert st[rb].dollars == pytest.approx(6.0)
            step(
                "run.ended",
                rx,
                {
                    "outcome": "ok",
                    "dollars": 4.0,
                    "tokens": {"gem/input": 400, "gem/output": 80},
                    "session": "bc-leg",
                    "usage_key": "bc-leg:cr-x",
                },
            )
        else:
            step(
                "run.ended",
                rx,
                {
                    "outcome": "ok",
                    "dollars": 4.0,
                    "tokens": {"gem/input": 400, "gem/output": 80},
                    "session": "bc-leg",
                    "usage_key": "bc-leg:cr-x",
                },
            )
            assert st[rb].dollars + st[rx].dollars == pytest.approx(9.0)
            step(
                "run.usage", rb, {"dollars": 6.0, "tokens": {"gem/input": 600, "gem/output": 120}, "session": "bc-leg"}
            )
        group = (a0, ra, rb, rx)
        assert sum(st[r].dollars for r in group) == pytest.approx(9.0), order
        assert sum(st[r].tokens.get("gem/input", 0) for r in group) == 900, order
        assert sum(st[r].tokens.get("gem/output", 0) for r in group) == 180, order

        # Subsequent increase on earlier A ($3 -> $4.50) + earlier A0 ($3.00):
        # per-run sum = 4.5 + 3.0 + 2.0 + 4.0 = 13.5 > 9.0.
        step("run.usage", a0, {"dollars": 3.0, "tokens": {"gem/input": 300}, "session": "bc-leg", "usage_key": "cr-a0"})
        step("run.usage", ra, {"dollars": 4.5, "tokens": {"gem/input": 450}, "session": "bc-leg", "usage_key": ":cr-a"})
        assert sum(st[r].dollars for r in group) == pytest.approx(13.5), order
        assert sum(st[r].tokens.get("gem/input", 0) for r in group) == 1350, order
        assert sum(st[r].tokens.get("gem/output", 0) for r in group) == 180, order
        lg.db.close()

        for rebuild in (False, True):
            chk = Log(db)
            try:
                got = chk.replay(rebuild=rebuild)
                assert sum(got[r].dollars for r in group) == pytest.approx(13.5), (order, rebuild)
                assert sum(got[r].tokens.get("gem/input", 0) for r in group) == 1350, (order, rebuild)
                assert sum(got[r].tokens.get("gem/output", 0) for r in group) == 180, (order, rebuild)
            finally:
                chk.db.close()

    # 2. Subtracted-to-zero legacy token vs missing tokens (r_notok) tracked independently per metric.
    sz = Story()
    lane(sz, 1)
    sz("run.ended", "run-2", outcome="ok")
    b1 = _new_impl(sz, "ask-1", "b1")
    sz("run.ended", b1, outcome="ok", dollars=3.0, tokens={"gem/input": 300, "gem/output": 100}, session="bc-zero")
    am = _new_impl(sz, "ask-1", "am")
    sz("run.ended", am, outcome="stopped")
    b2 = _new_impl(sz, "ask-1", "b2")
    # Pre-upgrade unversioned resume: output stayed 100 so b2.tokens["gem/output"] == 0 after subtraction.
    sz("run.ended", b2, outcome="ok", dollars=5.0, tokens={"gem/input": 500, "gem/output": 100}, session="bc-zero")
    assert sz.state[b2].tokens == {"gem/input": 200, "gem/output": 0}
    sz(
        "run.usage",
        am,
        dollars=1.5,
        tokens={"gem/input": 150, "gem/output": 50},
        session="bc-zero",
        usage_key="bc-zero:cr-m",
    )
    assert summary(sz.state, sz.at)["dollars"] == pytest.approx(5.0)
    assert summary(sz.state, sz.at)["tokens"] == {"input": 500, "output": 100}

    # 3. Net-negative legacy sum preserved when untouched; post-upgrade per-run/cum lifts net total to bound.
    for mode in ("per_run", "cumulative"):
        sn = Story()
        lane(sn, 1)
        sn("run.ended", "run-2", outcome="ok")
        r1 = _new_impl(sn, "ask-1", "r1")
        sn("run.ended", r1, outcome="ok", dollars=4.0, tokens={"m/input": 400}, session="s-nn")
        r2 = _new_impl(sn, "ask-1", "r2")
        sn("run.ended", r2, outcome="ok", dollars=1.5, tokens={"m/input": 150}, session="s-nn")
        # Legacy rows: r1 = +4.0, r2 = -2.5 (net +1.5); force net negative with a second negative row -> -1.5.
        r3 = _new_impl(sn, "ask-1", "r3")
        sn.state = sn.state.put(
            replace(
                sn.state[r3],
                wait=None,
                outcome="ok",
                finished=sn.at,
                session="s-nn",
                dollars=-3.0,
                tokens={"m/input": -300},
            )
        )
        assert sn.state[r1].dollars + sn.state[r2].dollars + sn.state[r3].dollars == pytest.approx(-1.5)
        r4 = _new_impl(sn, "ask-1", "r4")
        end_kw: dict[str, object] = {
            "outcome": "ok",
            "dollars": 3.0,
            "tokens": {"m/input": 300},
            "session": "s-nn",
            "usage_v": USAGE_V,
        }
        if mode == "per_run":
            end_kw["usage_key"] = "s-nn:cr-4"
        sn("run.ended", r4, **end_kw)
        assert summary(sn.state, sn.at)["dollars"] == pytest.approx(3.0), mode
        assert summary(sn.state, sn.at)["tokens"] == {"input": 300}, mode
        assert sn.state[r1].dollars == pytest.approx(4.0) and sn.state[r2].dollars == pytest.approx(-2.5)
        assert sn.state[r3].dollars == pytest.approx(-3.0)
        r5 = _new_impl(sn, "ask-1", "r5")
        sn("run.ended", r5, outcome="ok", dollars=1.0, tokens={"m/input": 100}, session="s-nn", usage_key="s-nn:cr-5")
        assert summary(sn.state, sn.at)["dollars"] == pytest.approx(4.0), mode
        assert summary(sn.state, sn.at)["tokens"] == {"input": 400}, mode

    # 4. Non-numeric run ID missing-admission fallback does not crash or double-charge.
    assert seq("run-alpha") == 0 and seq("custom") == 0
    s_nonnum = Story()
    lane(s_nonnum, 1)
    s_nonnum("run.ended", "run-2", outcome="ok")
    r_alpha = Run(
        id="run-alpha",
        wait=None,
        role="implement",
        about="ask-1",
        lane="lane-1",
        outcome="stopped",
        finished=s_nonnum.at,
    )
    r_beta = Run(
        id="run-beta",
        wait=None,
        role="implement",
        about="ask-1",
        lane="lane-1",
        outcome="ok",
        finished=s_nonnum.at,
        session="bc-nn",
        dollars=5.0,
        tokens={"gem/input": 500},
    )
    s_nonnum.state = s_nonnum.state.put(r_alpha, r_beta)
    s_nonnum("run.usage", "run-alpha", dollars=3.0, tokens={"gem/input": 300}, session="bc-nn", usage_key="bc-nn:a")
    assert s_nonnum.state["run-alpha"].dollars == 0.0 and summary(s_nonnum.state, s_nonnum.at)[
        "dollars"
    ] == pytest.approx(5.0)

    # 5. Alias keys: bare vs prefixed vs leading-colon, sessionless->sessioned, run.alive->pk, reversed duplicate pk.
    sa = Story()
    lane(sa, 1)
    sa("run.ended", "run-2", outcome="ok")
    ra1, ra2 = _new_impl(sa, "ask-1", "a1"), _new_impl(sa, "ask-1", "a2")
    sa("run.ended", ra1, outcome="ok", dollars=3.0, tokens={"gem/input": 300}, session="bc-al", usage_key="cr-1")
    assert sa.state[ra1].usage["p"] == {"bc-al:cr-1": {"": 3.0, "gem/input": 300}}
    assert (
        usage_update(
            sa.state,
            sa.state[ra1],
            {"dollars": 3.0, "tokens": {"gem/input": 300}, "usage_key": "bc-al:cr-1"},
            sa.state.seq + 1,
            late=True,
        )
        is None
    )
    assert (
        usage_update(
            sa.state,
            sa.state[ra1],
            {"dollars": 3.0, "tokens": {"gem/input": 300}, "session": "bc-al", "usage_key": ":cr-1"},
            sa.state.seq + 1,
            late=True,
        )
        is None
    )
    # Reversed duplicate provider key: ra2 ends first with bc-al:cr-dup, earlier ra1 later gets the same key.
    sa("run.ended", ra2, outcome="ok", dollars=3.0, tokens={"gem/input": 300}, usage_key="bc-al:cr-dup")
    assert summary(sa.state, sa.at)["dollars"] == pytest.approx(6.0)
    sa("run.usage", ra1, dollars=3.0, tokens={"gem/input": 300}, session="bc-al", usage_key="cr-dup")
    assert summary(sa.state, sa.at)["dollars"] == pytest.approx(6.0)
    assert "bc-al:cr-dup" in sa.state[ra1].usage["p"]
    # Sessionless bare key on open run.alive normalized before final stripping on run.ended.
    ra3 = _new_impl(sa, "ask-1", "a3")
    sa(
        "run.alive",
        ra3,
        offset=1,
        dollars=2.0,
        tokens={"gem/input": 200, "gem/output": 50},
        usage_key="cr-3",
        usage_v=USAGE_V,
    )
    sa("run.ended", ra3, outcome="ok", dollars=0.5, tokens={"gem/input": 50}, session="bc-al", usage_key="bc-al:cr-3")
    assert sa.state[ra3].dollars == pytest.approx(0.5)
    assert sa.state[ra3].tokens == {"gem/input": 50, "gem/output": 50}
    assert sa.state[ra3].usage["p"] == {"bc-al:cr-3": {"": 0.5, "gem/input": 50, "gem/output": 50}}
    # Sessionless closed bare key normalized when late report attaches session.
    ra4 = _new_impl(sa, "ask-1", "a4")
    sa("run.ended", ra4, outcome="ok", dollars=1.5, tokens={"gem/input": 150}, usage_key="cr-4")
    sa("run.usage", ra4, dollars=1.5, tokens={"gem/input": 150}, session="bc-al", usage_key="bc-al:cr-4")
    assert sa.state[ra4].usage["p"] == {"bc-al:cr-4": {"": 1.5, "gem/input": 150}}
    assert sa.state[ra4].dollars == pytest.approx(1.5)


def test_randomized_legacy_upgrade_and_mixed_usage_matches_oracle_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    import random

    from cc_unichat import log as log_mod
    from cc_unichat.hosts import seq
    from cc_unichat.log import Log
    from cc_unichat.spend import USAGE_V, usage_update

    tok_keys = ("m/input", "m/output")
    for seed in range(60):
        rng = random.Random(seed + 5000)
        db = tmp_path / f"leg-fuzz-{seed}.db"
        lg, st, now = Log(db), State(), 1000.0

        def step(kind: str, sub: str, data: dict[str, object]) -> int:
            nonlocal st
            st, _ = lg.append(st, now, kind, sub, data)
            return st.seq

        step("budget.configured", BUDGET, DEFAULT | {"caps": 10})
        step("owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
        step("judge.answered", "ask-2", {"question": "route", "lane": "lane-1", "channel": "C1"})
        step("run.ended", "run-3", {"outcome": "ok"})

        runs: list[str] = []
        admit_map: dict[str, int] = {}
        # Legacy ground truth per run: leg_ev[rid] = {metric: val}
        leg_ev: dict[str, dict[str, float]] = {}
        per_ev: dict[str, dict[str, dict[str, float]]] = {}
        cum_ev: list[tuple[int, dict[str, float]]] = []
        closed_snap: dict[str, tuple[str | None, str | None, float | None, str | None]] = {}
        prov_keys: dict[str, str] = {}

        # Seed 2-4 pre-upgrade legacy runs (missing usage, positive total, resumed/negative delta, no-tokens).
        for i in range(rng.randint(2, 4)):
            step("task", "ask-2", {"brief": f"leg-{i}", "role": "implement", "repo": "o/r"})
            rid = max((r.id for r in st.live(Run) if r.role == "implement"), key=seq)
            runs.append(rid)
            admit_map[rid] = seq(rid)
            per_ev[rid] = {}
            prov_keys[rid] = f"bc-lm:cr-l{i}"
            kind_l = rng.choice(["missing", "full", "full", "notok"])
            if kind_l == "missing":
                step("run.ended", rid, {"outcome": "stopped"})
                leg_ev[rid] = {}
            elif kind_l == "notok":
                step("run.ended", rid, {"outcome": "ok", "dollars": rng.choice([1.0, 2.0, 3.0]), "session": "bc-lm"})
                leg_ev[rid] = {"": st[rid].dollars}
            else:
                d_l = rng.choice([1.0, 2.0, 3.0, 5.0])
                t_l = {k: rng.choice([0, 100, 200, 300, 500]) for k in tok_keys}
                step("run.ended", rid, {"outcome": "ok", "dollars": d_l, "tokens": t_l, "session": "bc-lm"})
                leg_ev[rid] = {"": st[rid].dollars, **st[rid].tokens}
            r = st[rid]
            closed_snap[rid] = (r.outcome, r.result, r.finished, r.session)

        # Strip admitted & usage from saved schema + rows and reload without rebuild.
        raw_schema = json.loads(lg.db.execute("select value from state where key = 'schema'").fetchone()[0])
        for f in ("admitted", "usage"):
            raw_schema["Run"].pop(f)
        lg.db.execute("update state set value = ? where key = 'schema'", (json.dumps(raw_schema),))
        for rid in runs:
            raw = json.loads(lg.db.execute("select data from subjects where id = ?", (rid,)).fetchone()[0])
            for f in ("admitted", "usage"):
                raw.pop(f, None)
            lg.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw), rid))
        lg.db.close()

        with monkeypatch.context() as mp:
            mp.setattr(log_mod, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
            lg = Log(db)
            st = lg.replay()

        touched: set[str] = set()

        def oracle_bound(metric: str) -> float:
            agg: dict[str, tuple[int, float]] = {}
            for rid, pmap in per_ev.items():
                a = admit_map[rid]
                for pk, vals in pmap.items():
                    if (v := vals.get(metric, 0.0)) > 0:
                        oa, ov = agg.get(pk, (a, 0.0))
                        agg[pk] = (min(oa, a), max(ov, v))
            leg_sum, leg_at = 0.0, -1
            for rid, lm in leg_ev.items():
                if metric in lm:
                    leg_sum += lm[metric]
                    leg_at = max(leg_at, admit_map[rid])
            if metric not in touched:
                return leg_sum
            all_cums = [*cum_ev, *(([(leg_at + 1, {metric: leg_sum})]) if leg_at >= 0 else [])]
            base = sum(v for _, v in agg.values())
            terms = [
                t + sum(v for a, v in agg.values() if a >= s)
                for s, row in all_cums
                if metric in row and (t := row[metric]) is not None
            ]
            return max([base, *terms])

        for _ in range(25):
            open_runs = [r for r in runs if st[r].open]
            closed_runs = [r for r in runs if not st[r].open]
            choices = ["admit"] if len(runs) < 8 else []
            if open_runs:
                choices += ["alive", "end_per", "end_cum", "end_lost"]
            if closed_runs:
                choices += ["late_per", "late_cum", "late_per"]
            act = rng.choice(choices)
            if act == "admit":
                step("task", "ask-2", {"brief": f"p-{len(runs)}", "role": "implement", "repo": "o/r"})
                rid = max((r.id for r in st.live(Run) if r.role == "implement"), key=seq)
                if rng.random() < 0.25:
                    step("run.held", rid, {"run": rid, "role": "implement", "about": st[rid].about, "lane": "lane-1"})
                runs.append(rid)
                admit_map[rid] = st[rid].admitted
                per_ev[rid] = {}
                prov_keys[rid] = f"bc-lm:cr-p{len(runs)}"
                continue
            d_val = rng.choice([0.0, 0.5, 1.0, 2.0, 3.0, 5.0, 7.0])
            t_vals = {k: rng.choice([0, 50, 100, 200, 300, 500]) for k in tok_keys if rng.random() < 0.75}
            pos_m: dict[str, float] = {k: v for k, v in t_vals.items() if v > 0}
            if d_val > 0:
                pos_m[""] = d_val
            touched |= pos_m.keys()
            if act == "alive":
                rid = rng.choice(open_runs)
                step(
                    "run.alive",
                    rid,
                    {"offset": st.seq, "dollars": d_val, "tokens": t_vals, "session": "bc-lm", "usage_v": USAGE_V},
                )
                if pos_m:
                    pk = next(iter(per_ev[rid])) if len(per_ev[rid]) == 1 else rid
                    row = per_ev[rid].setdefault(pk, {})
                    for k, v in pos_m.items():
                        row[k] = max(row.get(k, 0.0), v)
            elif act == "end_lost":
                rid = rng.choice(open_runs)
                step("run.ended", rid, {"outcome": "lost", "result": "lost: gone"})
                r = st[rid]
                closed_snap[rid] = (r.outcome, r.result, r.finished, r.session)
            elif act in ("end_per", "end_cum"):
                rid = rng.choice(open_runs)
                payload: dict[str, object] = {"outcome": "ok", "dollars": d_val, "session": "bc-lm", "usage_v": USAGE_V}
                if t_vals or rng.random() < 0.5:
                    payload["tokens"] = t_vals
                if act == "end_per":
                    tail = prov_keys[rid].partition(":")[2]
                    payload["usage_key"] = rng.choice([prov_keys[rid], tail, f":{tail}"])
                ev_seq = step("run.ended", rid, payload)
                if pos_m:
                    if rid in per_ev[rid]:
                        left = {k: v for k, v in per_ev[rid].pop(rid).items() if k not in pos_m}
                        if left:
                            per_ev[rid][rid] = left
                    if act == "end_per":
                        pk = prov_keys[rid]
                        if rid in per_ev[rid]:
                            old = per_ev[rid].pop(rid)
                            dst = per_ev[rid].setdefault(pk, {})
                            for k, v in old.items():
                                dst[k] = max(dst.get(k, 0.0), v)
                        dst = per_ev[rid].setdefault(pk, {})
                        for k, v in pos_m.items():
                            dst[k] = max(dst.get(k, 0.0), v)
                    else:
                        cum_ev.append((ev_seq, dict(pos_m)))
                r = st[rid]
                closed_snap[rid] = (r.outcome, r.result, r.finished, r.session)
            else:
                rid = rng.choice(closed_runs)
                before_d, before_t = st[rid].dollars, dict(st[rid].tokens)
                payload = {"dollars": d_val, "session": "bc-lm"}
                if t_vals:
                    payload["tokens"] = t_vals
                if act == "late_per":
                    tail = prov_keys[rid].partition(":")[2]
                    payload["usage_key"] = rng.choice([prov_keys[rid], tail, f":{tail}"])
                ev_seq = step("run.usage", rid, payload)
                if pos_m:
                    if act == "late_per":
                        pk = prov_keys[rid]
                        if rid in per_ev[rid]:
                            old = per_ev[rid].pop(rid)
                            dst = per_ev[rid].setdefault(pk, {})
                            for k, v in old.items():
                                dst[k] = max(dst.get(k, 0.0), v)
                        dst = per_ev[rid].setdefault(pk, {})
                        for k, v in pos_m.items():
                            dst[k] = max(dst.get(k, 0.0), v)
                    else:
                        cum_ev.append((ev_seq, dict(pos_m)))
                r = st[rid]
                assert not r.open and (r.outcome, r.result, r.finished, r.session) == closed_snap[rid]
                assert r.dollars >= before_d - 1e-12
                for k, v in before_t.items():
                    assert r.tokens.get(k, 0) >= v
                assert usage_update(st, st[rid], payload, st.seq + 1, late=True) is None

            assert sum(st[r].dollars for r in runs) == pytest.approx(oracle_bound("")), (seed, act)
            for tk in tok_keys:
                assert sum(st[r].tokens.get(tk, 0) for r in runs) == int(oracle_bound(tk)), (seed, act, tk)

        lg.db.close()
        for rebuild in (False, True):
            reopened = Log(db)
            try:
                got = reopened.replay(rebuild=rebuild)
                assert sum(got[r].dollars for r in runs) == pytest.approx(oracle_bound("")), (seed, rebuild)
                for tk in tok_keys:
                    assert sum(got[r].tokens.get(tk, 0) for r in runs) == int(oracle_bound(tk)), (seed, rebuild, tk)
            finally:
                reopened.db.close()
