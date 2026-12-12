from __future__ import annotations

import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from cc_unichat import judge, run
from cc_unichat.hosts import CAPS, LOCAL, META, local, queued
from cc_unichat.model import OWNER, Ask, Effect, Lane, Post, Run, State, Task, until
from cc_unichat.spend import (
    BUDGET,
    DEFAULT,
    KEEP,
    Budget,
    Raise,
    age,
    bounds,
    ceiling,
    ceiling_refusal,
    hosts,
    lane_of,
    live,
    model_of,
    stopped,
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


def test_product_rank_raise_does_not_increase_meta_allowance_without_meta_authorization() -> None:
    story = capped()
    raised = next(story.state.of(Raise))
    story("decision.answered", raised.id, answer="Raise $2,500 today")
    assert summary(story.state, story.at)["ceilings"]["meta"][1] == pytest.approx(0.15 * 1.0)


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
                    assert meta < 0.15 * limits[meta_rank] + raised["meta"], (seed, event)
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


def test_day_scoped_meta_ceiling_replaces_525_plus_525_with_1300_today_and_returns_to_525_next_day() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    story = Story()
    story.at = t0
    story("budget.configured", BUDGET, **cfg)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(525.0)
    assert ceiling(story.state, "2", story.at) == pytest.approx(3500.0)

    story("lane.asked", META, text="fix meta defect")
    meta_ask = f"ask-{story.state.seq}"
    owner_run = story.state[META].run
    assert owner_run is not None
    story("run.ended", owner_run, outcome="ok", dollars=525.0)

    story("task", meta_ask, brief="meta task 1")
    held1 = f"run-{story.state.seq}"
    assert story.state[held1].held is not None and story.state[held1].wait == until(BUDGET)
    raised = next(r for r in story.state.of(Raise) if r.key == "meta")
    assert (raised.day, raised.amount) == ("2026-12-11", 525.0)

    # First daily raise: 525 + 525 = 1050.
    story.at = datetime(2026, 12, 11, 11, 0, tzinfo=ZoneInfo(la)).timestamp()
    effects = story("decision.answered", raised.id, answer=raised.label)
    assert held1 in [e.data["run"] for e in effects if e.kind == "run.start"]
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1050.0)
    story("run.ended", held1, outcome="ok", dollars=525.0)
    assert summary(story.state, story.at)["ceilings"]["meta"] == pytest.approx([1050.0, 1050.0])

    # Next meta run is held at 1050 (second overrun opens ONE fresh card); applying day-scoped 1300 supersedes it
    # and releases held2 immediately without double counting.
    story("task", meta_ask, brief="meta task 2")
    held2 = f"run-{story.state.seq}"
    assert story.state[held2].held is not None and story.state[held2].wait == until(BUDGET)
    second_overrun = [r for r in story.state.live(Raise) if r.key == "meta" and r.day == "2026-12-11"]
    assert len(second_overrun) == 1 and second_overrun[0].id != raised.id

    story.at = datetime(2026, 12, 11, 15, 2, tzinfo=ZoneInfo(la)).timestamp()
    effects = story("budget.ceiling", BUDGET, ceiling=1300.0, source="owner-note-4be6ff0", day="2026-12-11")
    assert [e.data["run"] for e in effects if e.kind == "run.start"] == [held2]
    assert not story.state[second_overrun[0].id].open and story.state[second_overrun[0].id].closed == "superseded"
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1300.0)
    assert ceiling(story.state, "2", story.at) == pytest.approx(3500.0)
    assert story.state[BUDGET].meta == pytest.approx(0.15)
    override = story.state[f"dec-{story.state.seq}.meta"]
    assert isinstance(override, Raise) and not override.open and override.label == ""
    assert (override.day, override.amount, override.closed, override.closed_at) == (
        "2026-12-11",
        1300.0,
        "owner-note-4be6ff0",
        story.at,
    )
    from cc_unichat import web

    view = web.project(story.state, story.at)
    assert view["cost"]["ceilings"]["meta"] == pytest.approx([1050.0, 1300.0])
    assert override.id not in view["decisions"] and all(q["id"] != override.id for q in view["queue"])
    story("daemon.started", "daemon")
    assert f"undo-{override.id}" not in story.state.subjects

    # Re-applying the same day-scoped ceiling does not double count.
    story("budget.ceiling", BUDGET, ceiling=1300.0, source="owner-note-4be6ff0", day="2026-12-11")
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1300.0)

    # Same-day daemon restart (budget.configured with original TOML meta=0.15) preserves today's 1300 and cutoff.
    story.at = datetime(2026, 12, 11, 18, 0, tzinfo=ZoneInfo(la)).timestamp()
    story("budget.configured", BUDGET, **cfg)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1300.0)

    # Still active at 23:59:59 PST (already Dec 12 in UTC), proving zone-boundary expiration.
    late_pst = datetime(2026, 12, 11, 23, 59, 59, tzinfo=ZoneInfo(la)).timestamp()
    assert today(late_pst, "UTC") == "2026-12-12" and today(late_pst, la) == "2026-12-11"
    assert ceiling(story.state, "meta", late_pst) == pytest.approx(1300.0)

    # Hit 1300 after a prior answered Raise card: a new Raise card opens for 1300, without duplicate cards.
    story.at = late_pst
    story("run.ended", held2, outcome="ok", dollars=250.0)
    story("task", meta_ask, brief="meta task 3")
    held3 = f"run-{story.state.seq}"
    assert story.state[held3].held is not None and story.state[held3].wait == until(BUDGET)
    live_raises = [r for r in story.state.live(Raise) if r.key == "meta" and r.day == "2026-12-11"]
    assert len(live_raises) == 1 and live_raises[0].id != raised.id
    assert "$1,300.00 ceiling" in live_raises[0].doc["blocks"][0]["happened"]

    # Another held run before and after a same-day restart does not open a duplicate Raise card.
    story("task", meta_ask, brief="meta task 3b")
    story("budget.configured", BUDGET, **cfg)
    story("task", meta_ask, brief="meta task 3c")
    card_raises = [r for r in story.state.of(Raise) if r.key == "meta" and r.day == "2026-12-11" and r.label]
    assert [r.id for r in card_raises] == [raised.id, second_overrun[0].id, live_raises[0].id]

    # Answering the new card with Keep the stop also suppresses duplicates for the rest of today.
    story("decision.answered", live_raises[0].id, answer=KEEP)
    story("task", meta_ask, brief="meta task 3d")
    assert [r.id for r in story.state.of(Raise) if r.key == "meta" and r.day == "2026-12-11" and r.label] == [
        raised.id,
        second_overrun[0].id,
        live_raises[0].id,
    ]

    # At midnight Pacific (Dec 12 00:00 PST), expires back to original 525 baseline and wakes held runs.
    midnight = bounds(t0, la)[1]
    assert midnight == datetime(2026, 12, 12, 0, 0, tzinfo=ZoneInfo(la)).timestamp()
    assert ceiling(story.state, "meta", midnight) == pytest.approx(525.0)
    story.at = midnight
    effects = story("deadline.fired", BUDGET, deadline=midnight)
    assert held3 in [e.data["run"] for e in effects if e.kind == "run.start"]
    assert ceiling(story.state, "meta", midnight) == pytest.approx(525.0)
    assert story.state[BUDGET].wait.deadline == bounds(midnight, la)[1]
    assert story.state.defects == {}

    # Spending 525 on Dec 12 stops meta again at the original 525 ceiling and opens a Dec 12 Raise card.
    story("run.ended", held3, outcome="ok", dollars=525.0)
    story("task", meta_ask, brief="meta task 4")
    assert story.state[f"run-{story.state.seq}"].held is not None
    dec12_raises = [r for r in story.state.live(Raise) if r.key == "meta" and r.day == "2026-12-12"]
    assert len(dec12_raises) == 1


def test_day_scoped_meta_ceiling_withdraws_open_raise_allows_later_raise_and_respects_rank_ceiling() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    story = Story()
    story.at = datetime(2026, 12, 11, 9, 0, tzinfo=ZoneInfo(la)).timestamp()
    story("budget.configured", BUDGET, **cfg)
    story("lane.asked", META, text="work on meta")
    meta_ask = f"ask-{story.state.seq}"
    story("run.ended", story.state[META].run, outcome="ok", dollars=525.0)
    story("task", meta_ask, brief="first held")
    held1 = f"run-{story.state.seq}"
    open_raise = next(r for r in story.state.of(Raise) if r.key == "meta")
    assert open_raise.open

    # Applying 1300 withdraws the open Raise card (avoiding stale tap / double counting) and starts held1.
    effects = story("budget.ceiling", BUDGET, ceiling=1300.0, source="owner-approval-2", day="2026-12-11")
    assert not story.state[open_raise.id].open and story.state[open_raise.id].closed == "superseded"
    assert [e.data["run"] for e in effects if e.kind == "run.start"] == [held1]
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1300.0)

    # Same-day restart preserves the dated limit cutoff.
    story("budget.configured", BUDGET, **cfg)

    # Hitting 1300 later today opens one fresh Raise card (no duplicates), whose answer adds on top of 1300.
    story("run.ended", held1, outcome="ok", dollars=775.0)
    story("task", meta_ask, brief="second held")
    held2 = f"run-{story.state.seq}"
    assert story.state[held2].held is not None
    story("task", meta_ask, brief="third held")
    held3 = f"run-{story.state.seq}"
    assert story.state[held3].held is not None
    live_raises = [r for r in story.state.live(Raise) if r.key == "meta"]
    assert len(live_raises) == 1 and live_raises[0].id != open_raise.id
    later_raise = live_raises[0]
    effects = story("decision.answered", later_raise.id, answer=later_raise.label)
    started = [e.data["run"] for e in effects if e.kind == "run.start"]
    assert held2 in started and held3 in started
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1825.0)

    # Undoing the fresh Raise card returns to 1300; a second same-day override replaces 1300 with 2400 cleanly.
    story("decision.undone", later_raise.id)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1300.0)
    story("budget.ceiling", BUDGET, ceiling=2400.0, source="ruling-110948", day="2026-12-11")
    assert not story.state[later_raise.id].open and story.state[later_raise.id].closed == "superseded"
    assert ceiling(story.state, "meta", story.at) == pytest.approx(2400.0)

    # Next day still returns to original 525.
    next_day = bounds(story.at, la)[1]
    assert ceiling(story.state, "meta", next_day) == pytest.approx(525.0)

    # Rank-2 ceiling is still respected even when meta has remaining headroom.
    story2 = Story()
    story2.at = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    story2("budget.configured", BUDGET, **cfg)
    assert ceiling_refusal(story2.state, BUDGET, {"ceiling": 3501.0, "source": "auth", "day": "2026-12-11"}, story2.at)
    story2("budget.ceiling", BUDGET, ceiling=1300.0, source="auth", day="2026-12-11")
    lane(story2, 1)
    story2("run.ended", story2.state["lane-1"].run, outcome="ok", dollars=2500.0)
    story2("lane.asked", META, text="meta work")
    meta_ask2 = f"ask-{story2.state.seq}"
    story2("run.ended", story2.state[META].run, outcome="ok", dollars=1000.0)
    # Meta used 1000 < 1300, but rank 2 used 3500 >= 3500 -> stopped on rank "2".
    probe = Run(id="run-probe", wait=OWNER, role="builder", about=meta_ask2, lane=META)
    assert stopped(story2.state, probe, story2.at) == ("2", until(BUDGET))

    # If rank 2 is raised and meta is set above base rank 2, undoing rank 2's raise clamps meta to rank 2's ceiling.
    story2("task", "ask-3", brief="prod held")
    r2 = next(r for r in story2.state.live(Raise) if r.key == "2")
    story2("decision.answered", r2.id, answer=r2.label)
    assert ceiling(story2.state, "2", story2.at) == pytest.approx(7000.0)
    story2("budget.ceiling", BUDGET, ceiling=4000.0, source="auth-big", day="2026-12-11")
    assert ceiling(story2.state, "meta", story2.at) == pytest.approx(4000.0)
    story2("decision.undone", r2.id)
    assert ceiling(story2.state, "2", story2.at) == pytest.approx(3500.0)
    assert ceiling(story2.state, "meta", story2.at) == pytest.approx(3500.0)


def test_day_scoped_meta_ceiling_follows_dst_boundaries_and_validates_inputs() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}

    # 25-hour fall-back day (2026-11-01 in America/Los_Angeles).
    fall = Story()
    fall.at = datetime(2026, 11, 1, 12, 0, tzinfo=ZoneInfo(la)).timestamp()
    fall("budget.configured", BUDGET, **cfg)
    fall("budget.ceiling", BUDGET, ceiling=1300.0, source="auth-dst", day="2026-11-01")
    late_fall = datetime(2026, 11, 1, 23, 30, tzinfo=ZoneInfo(la)).timestamp()
    next_fall = datetime(2026, 11, 2, 0, 0, tzinfo=ZoneInfo(la)).timestamp()
    assert bounds(fall.at, la)[1] - bounds(fall.at, la)[0] == 25 * 3600
    assert ceiling(fall.state, "meta", late_fall) == pytest.approx(1300.0)
    assert ceiling(fall.state, "meta", next_fall) == pytest.approx(525.0)

    # 23-hour spring-forward day (2026-03-08 in America/Los_Angeles).
    spring = Story()
    spring.at = datetime(2026, 3, 8, 12, 0, tzinfo=ZoneInfo(la)).timestamp()
    spring("budget.configured", BUDGET, **cfg)
    spring("budget.ceiling", BUDGET, ceiling=1300.0, source="auth-dst", day="2026-03-08")
    next_spring = datetime(2026, 3, 9, 0, 0, tzinfo=ZoneInfo(la)).timestamp()
    assert bounds(spring.at, la)[1] - bounds(spring.at, la)[0] == 23 * 3600
    assert ceiling(spring.state, "meta", next_spring - 1.0) == pytest.approx(1300.0)
    assert ceiling(spring.state, "meta", next_spring) == pytest.approx(525.0)

    # Omitting day or passing stale day at 00:01 next day is rejected and leaves today's baseline untouched.
    at_0001 = datetime(2026, 3, 9, 0, 1, tzinfo=ZoneInfo(la)).timestamp()
    assert ceiling_refusal(spring.state, BUDGET, {"ceiling": 1300, "source": "a"}, at_0001) is not None
    assert (
        ceiling_refusal(spring.state, BUDGET, {"ceiling": 1300, "source": "a", "day": "2026-03-08"}, at_0001)
        is not None
    )
    assert ceiling(spring.state, "meta", at_0001) == pytest.approx(525.0)

    # Input validation refusals (including omitted day, non-local, run set, wrong subject).
    for bad in (
        {"ceiling": 0, "source": "a", "day": "2026-03-08"},
        {"ceiling": -50, "source": "a", "day": "2026-03-08"},
        {"ceiling": float("inf"), "source": "a", "day": "2026-03-08"},
        {"ceiling": float("nan"), "source": "a", "day": "2026-03-08"},
        {"ceiling": True, "source": "a", "day": "2026-03-08"},
        {"ceiling": "1300", "source": "a", "day": "2026-03-08"},
        {"ceiling": 1300, "source": "", "day": "2026-03-08"},
        {"ceiling": 1300, "source": "   ", "day": "2026-03-08"},
        {"ceiling": 1300, "source": "a"},
        {"ceiling": 1300, "source": "a", "day": None},
        {"ceiling": 1300, "source": "a", "day": ""},
        {"ceiling": 1300, "source": "a", "day": "2026-03-07"},
        {"ceiling": 1300, "source": "a", "day": "2026-03-09"},
        {"ceiling": 1300, "source": "a", "day": "bad-day"},
        {"ceiling": 3501, "source": "a", "day": "2026-03-08"},
        {"ceiling": 1300, "source": "a", "day": "2026-03-08", "run": "run-1"},
    ):
        assert ceiling_refusal(spring.state, BUDGET, bad, spring.at) is not None, bad
    # Repeating or reusing an already-applied source on the same Pacific day is refused; a new source is allowed.
    for reused in (
        {"ceiling": 1300, "source": "auth-dst", "day": "2026-03-08"},
        {"ceiling": " 1300", "source": "auth-dst", "day": "2026-03-08"},
        {"ceiling": 1300, "source": "  auth-dst  ", "day": "2026-03-08"},
        {"ceiling": 1400, "source": "auth-dst", "day": "2026-03-08"},
    ):
        assert ceiling_refusal(spring.state, BUDGET, reused, spring.at) is not None, reused
    same_amt_new_src = {"ceiling": 1300, "source": "a", "day": "2026-03-08"}
    assert ceiling_refusal(spring.state, BUDGET, same_amt_new_src, spring.at) is None
    ok = {"ceiling": 1400, "source": "a", "day": "2026-03-08"}
    assert ceiling_refusal(spring.state, BUDGET, ok, spring.at, local=False) is not None
    assert ceiling_refusal(spring.state, META, ok, spring.at) is not None
    assert ceiling_refusal(spring.state, BUDGET, ok, spring.at) is None
    # The same source name is allowed on the next Pacific day because repeat detection is per Pacific day.
    assert (
        ceiling_refusal(spring.state, BUDGET, {"ceiling": 1300, "source": "auth-dst", "day": "2026-03-09"}, at_0001)
        is None
    )


def test_day_scoped_meta_ceiling_review_regressions() -> None:
    from cc_unichat import pages, reduce, web

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la, "channel": "C1"}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    story = Story()
    story.at = t0
    story("budget.configured", BUDGET, **cfg)
    story(
        "page",
        META,
        page=f"page-{META}",
        title="Meta",
        blocks=[
            {"kind": "cards", "scope": f"lane:{META}"},
            {"kind": "waits", "scope": f"lane:{META}"},
        ],
    )
    story("lane.asked", META, text="meta work")
    meta_ask = f"ask-{story.state.seq}"
    owner_run = story.state[META].run
    assert owner_run is not None

    # Set today's dated base to $1050, spend $1050, then let owner raise it to $1575 via Raise card.
    story("budget.ceiling", BUDGET, ceiling=1050.0, source="auth-1050", day="2026-12-11")
    override1 = f"dec-{story.state.seq}.meta"
    story("run.ended", owner_run, outcome="ok", dollars=1050.0)
    story("task", meta_ask, brief="work at 1050")
    held1 = f"run-{story.state.seq}"
    raise1 = next(r for r in story.state.live(Raise) if r.key == "meta")
    card1 = next(p for p in story.state.of(Post) if p.about == raise1.id)
    story("post.published", card1.id, ref="https://t.slack.com/archives/C1/p1000000000000001")
    story("decision.answered", raise1.id, answer=raise1.label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1575.0)
    assert reduce.undo_until(story.state, raise1.id) is not None

    # Finding 2: retrying the original authorization source after owner raised it to $1575 is refused and ignored,
    # preserving both the grant and Undo; conflicting reuse is also refused; a genuinely new source at $1050 applies.
    from cc_unichat import daemon

    repeat_data = {"ceiling": 1050.0, "source": "auth-1050", "day": "2026-12-11"}
    conflict_data = {"ceiling": 1800.0, "source": "auth-1050", "day": "2026-12-11"}
    for bad_reuse in (repeat_data, conflict_data):
        assert ceiling_refusal(story.state, BUDGET, bad_reuse, story.at) is not None
        req = {"kind": "budget.ceiling", "subject": BUDGET, "data": bad_reuse}
        assert daemon.refusal(story.state, req, local=True, at=story.at) is not None
        story("budget.ceiling", BUDGET, **bad_reuse)
        assert ceiling(story.state, "meta", story.at) == pytest.approx(1575.0)
        assert reduce.undo_until(story.state, raise1.id) is not None
    story("task", meta_ask, brief="still under 1575")
    assert [r for r in story.state.live(Raise) if r.key == "meta"] == []

    # Finding 2: synthetic closed Raises stay scoped to lane-meta while omitted from page/decision views.
    assert story.state[override1].lane == META and lane_of(story.state, override1) == META
    assert web.item_row(story.state, override1, story.at) is None
    assert web.href(story.state, override1) == ""
    page_view = pages.view(story.state, f"page-{META}", story.at)
    for bid, row in page_view["rows"].items():
        assert override1 not in [i["id"] for i in row["items"]]
        assert override1 not in [d["id"] for d in row["decisions"]]
        if bid in ("b0", "b1"):
            assert raise1.id in [d["id"] for d in row["decisions"]]
    empty_lane_row = pages.rows(story.state, {"kind": "cards", "scope": "lane:"}, story.at, {}, {}, {})
    assert override1 not in [i["id"] for i in empty_lane_row["items"]]
    named_row = pages.rows(story.state, {"kind": "cards", "items": [override1]}, story.at, {}, {}, {})
    assert named_row["items"] == [] and named_row["decisions"] == []
    dash = web.project(story.state, story.at)
    assert override1 not in dash["decisions"] and all(q["id"] != override1 for q in dash["queue"])
    for row in dash["pages"][f"page-{META}"]["rows"].values():
        assert override1 not in [i["id"] for i in row["items"]]
        assert override1 not in [d["id"] for d in row["decisions"]]

    # Finding 3: a distinct new same-day ceiling invalidates outstanding undo on superseded same-day Raises,
    # redrawing only published non-draft Slack decision cards (matching reduce.fired for Undo) and resuming held work.
    note_doc = {"blocks": [{"kind": "text", "text": "note about raise"}]}
    story.state = story.state.put(
        Post(id="post-note", wait=None, about=raise1.id, channel="C1", doc=note_doc, at=t0, ref="C1/n"),
        Post(
            id="post-draft",
            wait=None,
            about=raise1.id,
            channel="C1",
            doc=card1.doc,
            at=t0,
            ref="C1/d",
            draft=True,
        ),
        Post(id="post-unpub", wait=None, about=raise1.id, channel="C1", doc=card1.doc, at=t0),
        Post(
            id="post-folded",
            wait=None,
            about=raise1.id,
            channel="C1",
            doc=card1.doc,
            at=t0,
            ref="C1/f",
            folded=True,
        ),
    )
    story.at = t0 + 120.0
    effects = story("budget.ceiling", BUDGET, ceiling=1800.0, source="auth-1800", day="2026-12-11")
    override2 = f"dec-{story.state.seq}.meta"
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1800.0)
    assert reduce.undo_until(story.state, raise1.id) is None
    assert [e.data["post"] for e in effects if e.kind == "publish"] == [card1.id]
    assert reduce.RULES["decision.undone"](story.state.subjects, raise1.id, {}) == reduce.UNDO_PASSED
    story("decision.undone", raise1.id)
    assert not story.state[raise1.id].open and story.state[raise1.id].answer == raise1.label
    assert story.state.defects == {}
    story("daemon.started", "daemon")
    assert reduce.undo_until(story.state, raise1.id) is None

    # Also covers a "Keep the stop" Raise card superseded within its undo window, and omits override2 from lane page.
    story("run.ended", held1, outcome="ok", dollars=750.0)
    story("task", meta_ask, brief="hit 1800")
    held_keep = f"run-{story.state.seq}"
    assert story.state[held_keep].held is not None and story.state[held_keep].wait == until(BUDGET)
    raise2 = next(r for r in story.state.live(Raise) if r.key == "meta")
    card2 = next(p for p in story.state.of(Post) if p.about == raise2.id)
    story("post.published", card2.id, ref="https://t.slack.com/archives/C1/p1000000000000002")
    story("decision.answered", raise2.id, answer=KEEP)
    assert reduce.undo_until(story.state, raise2.id) is not None
    assert story.state[held_keep].held is not None
    effects2 = story("budget.ceiling", BUDGET, ceiling=2400.0, source="auth-2400", day="2026-12-11")
    assert ceiling(story.state, "meta", story.at) == pytest.approx(2400.0)
    assert reduce.undo_until(story.state, raise2.id) is None
    assert [e.data["run"] for e in effects2 if e.kind == "run.start"] == [held_keep]
    assert [e.data["post"] for e in effects2 if e.kind == "publish"] == [card2.id]
    story("decision.undone", raise2.id)
    assert not story.state[raise2.id].open and story.state[raise2.id].answer == KEEP
    assert story.state.defects == {}
    page_view2 = pages.view(story.state, f"page-{META}", story.at)
    for row in page_view2["rows"].values():
        assert not ({override1, override2} & {i["id"] for i in row["items"]})
        assert not ({override1, override2} & {d["id"] for d in row["decisions"]})

    # Explicit same-day lowering (including below the $525 default) replaces the active base immediately.
    story("budget.ceiling", BUDGET, ceiling=400.0, source="auth-lower", day="2026-12-11")
    assert ceiling(story.state, "meta", story.at) == pytest.approx(400.0)
    story("task", meta_ask, brief="held at 400")
    held_low = story.state[f"run-{story.state.seq}"]
    assert held_low.held is not None and held_low.wait == until(BUDGET)


def test_meta_ceiling_keeps_one_actionable_raise_card_when_still_blocked_and_none_otherwise() -> None:
    from cc_unichat import pages, web

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()

    # Case 1: $600 spent against $525, held work with Raise card, lower to $400 -> still held with ONE fresh Raise card.
    story = Story()
    story.at = t0
    story("budget.configured", BUDGET, **cfg)
    story(
        "page",
        META,
        page=f"page-{META}",
        title="Meta",
        blocks=[{"kind": "cards", "scope": f"lane:{META}"}, {"kind": "waits", "scope": f"lane:{META}"}],
    )
    story("lane.asked", META, text="meta work")
    meta_ask = f"ask-{story.state.seq}"
    story("run.ended", story.state[META].run, outcome="ok", dollars=600.0)
    story("task", meta_ask, brief="held 1")
    held1 = f"run-{story.state.seq}"
    story("task", meta_ask, brief="held 2")
    held2 = f"run-{story.state.seq}"
    orig_raise = next(r for r in story.state.live(Raise) if r.key == "meta")
    orig_card = next(p for p in story.state.of(Post) if p.about == orig_raise.id)
    story("post.published", orig_card.id, ref=f"web/{META}/{orig_card.id}")

    effects = story("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    base400 = f"dec-{story.state.seq}.meta"
    assert ceiling(story.state, "meta", story.at) == pytest.approx(400.0)
    assert story.state[held1].held is not None and story.state[held1].wait == until(BUDGET)
    assert story.state[held2].held is not None and story.state[held2].wait == until(BUDGET)
    assert not story.state[orig_raise.id].open and story.state[orig_raise.id].closed == "superseded"
    live_raises = [r for r in story.state.live(Raise) if r.key == "meta" and r.day == "2026-12-11"]
    assert len(live_raises) == 1
    card400 = live_raises[0]
    assert card400.id != orig_raise.id and card400.label == "Raise $525 today"
    assert "$600.00 today against its $400.00 ceiling" in card400.doc["blocks"][0]["happened"]
    assert any(e.kind == "publish" and story.state[e.data["post"]].about == card400.id for e in effects)
    view = web.project(story.state, story.at)
    assert card400.id in view["decisions"] and any(q["id"] == card400.id for q in view["queue"])
    assert base400 not in view["decisions"] and all(q["id"] != base400 for q in view["queue"])
    page_view = pages.view(story.state, f"page-{META}", story.at)
    for bid, row in page_view["rows"].items():
        assert base400 not in [i["id"] for i in row["items"]]
        assert base400 not in [d["id"] for d in row["decisions"]]
        if bid in ("b0", "b1"):
            assert card400.id in [d["id"] for d in row["decisions"]]

    # Subsequent fresh run and same-day restart do not open duplicate cards.
    story("task", meta_ask, brief="held 3")
    story("budget.configured", BUDGET, **cfg)
    assert [r.id for r in story.state.live(Raise) if r.key == "meta"] == [card400.id]

    # Lowering again supersedes the $400 card and opens exactly one $300 card; answering it resumes held work.
    story("budget.ceiling", BUDGET, ceiling=300.0, source="auth-300", day="2026-12-11")
    assert not story.state[card400.id].open and story.state[card400.id].closed == "superseded"
    live_after_300 = [r for r in story.state.live(Raise) if r.key == "meta"]
    assert len(live_after_300) == 1 and "$300.00 ceiling" in live_after_300[0].doc["blocks"][0]["happened"]
    resumed = story("decision.answered", live_after_300[0].id, answer=live_after_300[0].label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(825.0)
    started = [e.data["run"] for e in resumed if e.kind == "run.start"]
    assert held1 in started and held2 in started

    # Case 2: $1400 spent against $525 with held work, then set $1300 -> still held with ONE actionable Raise card.
    story2 = Story()
    story2.at = t0
    story2("budget.configured", BUDGET, **cfg)
    story2("lane.asked", META, text="meta big spend")
    ask2 = f"ask-{story2.state.seq}"
    story2("run.ended", story2.state[META].run, outcome="ok", dollars=1400.0)
    story2("task", ask2, brief="waiting at 1400")
    held1400 = f"run-{story2.state.seq}"
    old_r = next(r for r in story2.state.live(Raise) if r.key == "meta")
    story2("budget.ceiling", BUDGET, ceiling=1300.0, source="auth-1300", day="2026-12-11")
    assert not story2.state[old_r.id].open and story2.state[old_r.id].closed == "superseded"
    assert story2.state[held1400].held is not None and story2.state[held1400].wait == until(BUDGET)
    live1300 = [r for r in story2.state.live(Raise) if r.key == "meta"]
    assert len(live1300) == 1
    assert "$1,400.00 today against its $1,300.00 ceiling" in live1300[0].doc["blocks"][0]["happened"]
    ans1300 = story2("decision.answered", live1300[0].id, answer=live1300[0].label)
    assert ceiling(story2.state, "meta", story2.at) == pytest.approx(1825.0)
    assert held1400 in [e.data["run"] for e in ans1300 if e.kind == "run.start"]

    # Case 3: No needless card when released, when no work is held, or when blocked only for slot/rank-2 reasons.
    # 3a: Released when raised above spend.
    story3 = Story()
    story3.at = t0
    story3("budget.configured", BUDGET, **cfg)
    story3("lane.asked", META, text="meta release")
    ask3 = f"ask-{story3.state.seq}"
    story3("run.ended", story3.state[META].run, outcome="ok", dollars=600.0)
    story3("task", ask3, brief="released task")
    held3 = f"run-{story3.state.seq}"
    assert len(list(story3.state.live(Raise))) == 1
    rel_fx = story3("budget.ceiling", BUDGET, ceiling=1000.0, source="auth-1000", day="2026-12-11")
    assert held3 in [e.data["run"] for e in rel_fx if e.kind == "run.start"]
    assert [r for r in story3.state.live(Raise) if r.key == "meta"] == []

    # 3b: No held work -> lowering below spend opens no needless card.
    story3("run.ended", held3, outcome="ok", dollars=0.0)
    story3("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400-idle", day="2026-12-11")
    assert [r for r in story3.state.live(Raise) if r.key == "meta"] == []

    # 3c: Held ONLY for local slot cap (under meta ceiling) -> lowering while still under spend opens no card.
    story4 = Story()
    story4.at = t0
    story4("budget.configured", BUDGET, **cfg)
    story4("lane.asked", META, text="slot check")
    ask4 = f"ask-{story4.state.seq}"
    story4("run.ended", story4.state[META].run, outcome="ok", dollars=300.0)
    for i in range(1, LOCAL + 1):
        lane(story4, i)
    story4("task", ask4, brief="local slot held", role="research")
    slot_held = f"run-{story4.state.seq}"
    assert story4.state[slot_held].held is not None and story4.state[slot_held].wait != until(BUDGET)
    story4("budget.ceiling", BUDGET, ceiling=400.0, source="auth-still-under", day="2026-12-11")
    assert story4.state[slot_held].held is not None and story4.state[slot_held].wait != until(BUDGET)
    assert [r for r in story4.state.live(Raise) if r.key == "meta"] == []
    # Lowering below $300 switches the slot-held run to a meta-spend block -> opens ONE Raise card.
    story4("budget.ceiling", BUDGET, ceiling=200.0, source="auth-now-over", day="2026-12-11")
    assert story4.state[slot_held].held is not None and story4.state[slot_held].wait == until(BUDGET)
    assert len([r for r in story4.state.live(Raise) if r.key == "meta"]) == 1

    # 3d: Held for rank-2 spend ($3500 >= $3500), even when meta is also over -> no needless meta Raise card.
    story5 = Story()
    story5.at = t0
    story5("budget.configured", BUDGET, **cfg)
    lane(story5, 1)
    story5("run.ended", story5.state["lane-1"].run, outcome="ok", dollars=2100.0)
    story5("lane.asked", META, text="rank 2 blocked")
    ask5 = f"ask-{story5.state.seq}"
    story5("run.ended", story5.state[META].run, outcome="ok", dollars=1400.0)
    story5("task", ask5, brief="blocked on rank 2")
    held_r2 = f"run-{story5.state.seq}"
    assert story5.state[held_r2].held is not None and story5.state[held_r2].wait == until(BUDGET)
    assert [r.key for r in story5.state.live(Raise)] == ["2"]
    story5("budget.ceiling", BUDGET, ceiling=1300.0, source="auth-r2-blocked", day="2026-12-11")
    assert [r.key for r in story5.state.live(Raise)] == ["2"]


def test_meta_ceiling_repeat_detection_keys_on_source_across_day_and_handles_conflicts() -> None:
    from cc_unichat import daemon, reduce

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la, "channel": "C1"}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    story = Story()
    story.at = t0
    story("budget.configured", BUDGET, **cfg)
    story("lane.asked", META, text="source dedup")
    meta_ask = f"ask-{story.state.seq}"
    owner_run = story.state[META].run
    assert owner_run is not None

    # A $1300 then B $400 then retry A must be refused and ignored (must NOT undo B).
    story("budget.ceiling", BUDGET, ceiling=1300.0, source="auth-A", day="2026-12-11")
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1300.0)
    story("budget.ceiling", BUDGET, ceiling=400.0, source="auth-B", day="2026-12-11")
    assert ceiling(story.state, "meta", story.at) == pytest.approx(400.0)

    retry_a = {"ceiling": 1300.0, "source": "auth-A", "day": "2026-12-11"}
    conflict_a = {"ceiling": 900.0, "source": "auth-A", "day": "2026-12-11"}
    conflict_b = {"ceiling": 1300.0, "source": "auth-B", "day": "2026-12-11"}
    for bad in (retry_a, conflict_a, conflict_b):
        assert ceiling_refusal(story.state, BUDGET, bad, story.at) is not None
        assert (
            daemon.refusal(
                story.state, {"kind": "budget.ceiling", "subject": BUDGET, "data": bad}, local=True, at=story.at
            )
            is not None
        )
        before_count = len([r for r in story.state.of(Raise) if not r.label])
        story("budget.ceiling", BUDGET, **bad)
        assert ceiling(story.state, "meta", story.at) == pytest.approx(400.0)
        assert len([r for r in story.state.of(Raise) if not r.label]) == before_count

    # Base $2400 (auth-C) then answered Raise to $2925:
    # - retry original source (auth-C) preserves $2925 grant and Undo
    # - genuinely new authorization (auth-D) back to $2400 applies and invalidates prior Undo.
    story("budget.ceiling", BUDGET, ceiling=2400.0, source="auth-C", day="2026-12-11")
    story("run.ended", owner_run, outcome="ok", dollars=2400.0)
    story("task", meta_ask, brief="hit 2400")
    raise_c = next(r for r in story.state.live(Raise) if r.key == "meta")
    card_c = next(p for p in story.state.of(Post) if p.about == raise_c.id)
    story("post.published", card_c.id, ref="https://t.slack.com/archives/C1/p1000000000000003")
    story("decision.answered", raise_c.id, answer=raise_c.label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(2925.0)
    assert reduce.undo_until(story.state, raise_c.id) is not None

    retry_c = {"ceiling": 2400.0, "source": "auth-C", "day": "2026-12-11"}
    assert ceiling_refusal(story.state, BUDGET, retry_c, story.at) is not None
    story("budget.ceiling", BUDGET, **retry_c)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(2925.0)
    assert reduce.undo_until(story.state, raise_c.id) is not None

    new_2400 = {"ceiling": 2400.0, "source": "auth-D", "day": "2026-12-11"}
    assert ceiling_refusal(story.state, BUDGET, new_2400, story.at) is None
    assert (
        daemon.refusal(
            story.state, {"kind": "budget.ceiling", "subject": BUDGET, "data": new_2400}, local=True, at=story.at
        )
        is None
    )
    fx = story("budget.ceiling", BUDGET, **new_2400)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(2400.0)
    assert reduce.undo_until(story.state, raise_c.id) is None
    assert [e.data["post"] for e in fx if e.kind == "publish"] == [card_c.id]
    assert reduce.RULES["decision.undone"](story.state.subjects, raise_c.id, {}) == reduce.UNDO_PASSED
    story("decision.undone", raise_c.id)
    assert not story.state[raise_c.id].open and story.state[raise_c.id].answer == raise_c.label
    assert story.state.defects == {}


def _raise_detail(card: Raise) -> str:
    return card.doc["blocks"][1]["options"][0]["detail"]


@pytest.mark.parametrize("live_owner", [True, False])
def test_lowering_meta_more_than_525_below_spend_keeps_one_actionable_raise_per_increment(live_owner: bool) -> None:
    from cc_unichat import pages, web

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    story = Story()
    story.at = t0
    story("budget.configured", BUDGET, **cfg)
    story(
        "page",
        META,
        page=f"page-{META}",
        title="Meta",
        blocks=[{"kind": "cards", "scope": f"lane:{META}"}, {"kind": "waits", "scope": f"lane:{META}"}],
    )
    story("budget.ceiling", BUDGET, ceiling=1300.0, source="auth-1300", day="2026-12-11")
    story("lane.asked", META, text="meta deficit regression")
    meta_ask = f"ask-{story.state.seq}"
    owner_run = story.state[META].run
    assert owner_run is not None
    if live_owner:
        # Keep owner_run live so decision.answered emits no fresh owner run.
        story("run.alive", owner_run, progress="working", dollars=1400.0)
    else:
        story("run.ended", owner_run, outcome="ok", dollars=1400.0)

    story("task", meta_ask, brief="queued work 1")
    held1 = f"run-{story.state.seq}"
    story("task", meta_ask, brief="queued work 2")
    held2 = f"run-{story.state.seq}"
    assert story.state[held1].held is not None and story.state[held2].held is not None
    card1300 = next(r for r in story.state.live(Raise) if r.key == "meta")
    assert _raise_detail(card1300) == "Waiting runs start now."

    # Lower to $400: supersedes $1,300 card, opens ONE $400 card that does NOT promise runs start.
    fx400 = story("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    assert not story.state[card1300.id].open and story.state[card1300.id].closed == "superseded"
    live_at_400 = [r for r in story.state.live(Raise) if r.key == "meta"]
    assert len(live_at_400) == 1
    card400 = live_at_400[0]
    assert card400.label == "Raise $525 today" and card400.amount == pytest.approx(525.0)
    assert "$1,400.00 today against its $400.00 ceiling" in card400.doc["blocks"][0]["happened"]
    assert "start now" not in _raise_detail(card400).lower()
    assert "$925.00" in _raise_detail(card400) and "still wait" in _raise_detail(card400)
    assert any(e.kind == "publish" and story.state[e.data["post"]].about == card400.id for e in fx400)

    # Stale tap on superseded $1,300 card is ignored with no grant and no extra card.
    story("decision.answered", card1300.id, answer=card1300.label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(400.0)
    assert [r.id for r in story.state.live(Raise) if r.key == "meta"] == [card400.id]

    # First approved $525 increment -> $925, still held, immediately shows ONE fresh card even with no new runs.
    fx925 = story("decision.answered", card400.id, answer=card400.label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(925.0)
    assert story.state[held1].held is not None and story.state[held2].held is not None
    assert not [e for e in fx925 if e.kind == "run.start"]
    live_at_925 = [r for r in story.state.live(Raise) if r.key == "meta"]
    assert len(live_at_925) == 1
    card925 = live_at_925[0]
    assert card925.id != card400.id and card925.label == "Raise $525 today" and card925.amount == pytest.approx(525.0)
    assert "$1,400.00 today against its $925.00 ceiling" in card925.doc["blocks"][0]["happened"]
    assert _raise_detail(card925) == "Waiting runs start now."
    assert any(e.kind == "publish" and story.state[e.data["post"]].about == card925.id for e in fx925)

    view = web.project(story.state, story.at)
    assert card925.id in view["decisions"] and any(q["id"] == card925.id for q in view["queue"])
    page_view = pages.view(story.state, f"page-{META}", story.at)
    assert card925.id in [d["id"] for d in page_view["rows"]["b0"]["decisions"]]

    # Duplicate tap on already-answered card400 grants nothing and opens no duplicate card.
    story("decision.answered", card400.id, answer=card400.label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(925.0)
    assert [r.id for r in story.state.live(Raise) if r.key == "meta"] == [card925.id]

    # Second approved $525 increment -> $1,450 > $1,400 releases eligible held work and leaves no open card.
    fx1450 = story("decision.answered", card925.id, answer=card925.label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1450.0)
    started = [e.data["run"] for e in fx1450 if e.kind == "run.start"]
    assert held1 in started and held2 in started
    assert story.state[held1].held is None and story.state[held2].held is None
    assert [r for r in story.state.live(Raise) if r.key == "meta"] == []

    # Duplicate tap on card925 after release grants nothing.
    story("decision.answered", card925.id, answer=card925.label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1450.0)
    assert story.state.defects == {}


def test_meta_raise_equality_boundaries_typed_answers_and_thread_reply() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()

    # Exact equality on 1st increment ($400 + $525 == $925 spent): still waiting, does NOT promise start.
    eq1 = Story()
    eq1.at = t0
    eq1("budget.configured", BUDGET, **cfg)
    eq1("lane.asked", META, text="eq 925")
    ask = f"ask-{eq1.state.seq}"
    eq1("run.alive", eq1.state[META].run, progress="busy", dollars=925.0)
    eq1("task", ask, brief="held at 925")
    held = f"run-{eq1.state.seq}"
    eq1("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    c1 = next(r for r in eq1.state.live(Raise) if r.key == "meta")
    assert "start now" not in _raise_detail(c1).lower() and "$925.00" in _raise_detail(c1)
    # Answer via Slack thread reply (threads.said -> decision.answered) to verify non-button path too.
    p1 = next(p for p in eq1.state.of(Post) if p.about == c1.id)
    eq1("post.published", p1.id, ref="https://t.slack.com/archives/C1/p1000000000000001")
    eq1("owner.said", "C1/1000.2", text="Raise $525 today", channel="C1", thread="1000000000.000001")
    assert ceiling(eq1.state, "meta", eq1.at) == pytest.approx(925.0)
    assert eq1.state[held].held is not None
    c2 = next(r for r in eq1.state.live(Raise) if r.key == "meta")
    assert c2.id != c1.id and _raise_detail(c2) == "Waiting runs start now."
    fx = eq1("decision.answered", c2.id, answer=c2.label)
    assert ceiling(eq1.state, "meta", eq1.at) == pytest.approx(1450.0)
    assert held in [e.data["run"] for e in fx if e.kind == "run.start"]

    # Exact equality on 2nd increment ($400 -> $925 -> $1,450 == $1,450 spent): needs 3 explicit approvals.
    eq2 = Story()
    eq2.at = t0
    eq2("budget.configured", BUDGET, **cfg)
    eq2("lane.asked", META, text="eq 1450")
    ask2 = f"ask-{eq2.state.seq}"
    eq2("run.alive", eq2.state[META].run, progress="busy", dollars=1450.0)
    eq2("task", ask2, brief="held at 1450")
    held2 = f"run-{eq2.state.seq}"
    eq2("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    r1 = next(r for r in eq2.state.live(Raise) if r.key == "meta")
    assert "start now" not in _raise_detail(r1).lower()
    eq2("decision.answered", r1.id, answer=r1.label)
    r2 = next(r for r in eq2.state.live(Raise) if r.key == "meta")
    assert ceiling(eq2.state, "meta", eq2.at) == pytest.approx(925.0)
    assert "start now" not in _raise_detail(r2).lower() and "$1,450.00" in _raise_detail(r2)
    eq2("decision.answered", r2.id, answer=r2.label)
    r3 = next(r for r in eq2.state.live(Raise) if r.key == "meta")
    assert ceiling(eq2.state, "meta", eq2.at) == pytest.approx(1450.0)
    assert eq2.state[held2].held is not None and _raise_detail(r3) == "Waiting runs start now."
    fx3 = eq2("decision.answered", r3.id, answer=r3.label)
    assert ceiling(eq2.state, "meta", eq2.at) == pytest.approx(1975.0)
    assert held2 in [e.data["run"] for e in fx3 if e.kind == "run.start"]

    # Strictly below 925 ($924.99 spent at $400 ceiling): promises start and releases on 1st tap.
    under = Story()
    under.at = t0
    under("budget.configured", BUDGET, **cfg)
    under("lane.asked", META, text="under 925")
    ask3 = f"ask-{under.state.seq}"
    under("run.alive", under.state[META].run, progress="busy", dollars=924.99)
    under("task", ask3, brief="held at 924.99")
    held3 = f"run-{under.state.seq}"
    under("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    cu = next(r for r in under.state.live(Raise) if r.key == "meta")
    assert _raise_detail(cu) == "Waiting runs start now."
    fxu = under("decision.answered", cu.id, answer=cu.label)
    assert held3 in [e.data["run"] for e in fxu if e.kind == "run.start"]
    assert [r for r in under.state.live(Raise) if r.key == "meta"] == []

    # Typed $0 or Keep the stop never opens a follow-up card; typed positive partial raise opens one.
    typed = Story()
    typed.at = t0
    typed("budget.configured", BUDGET, **cfg)
    typed("lane.asked", META, text="typed")
    ask4 = f"ask-{typed.state.seq}"
    typed("run.alive", typed.state[META].run, progress="busy", dollars=1400.0)
    typed("task", ask4, brief="held typed")
    typed("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    ct1 = next(r for r in typed.state.live(Raise) if r.key == "meta")
    typed("decision.answered", ct1.id, answer="Raise $1,000 today")
    assert ceiling(typed.state, "meta", typed.at) == pytest.approx(1400.0)
    ct2 = next(r for r in typed.state.live(Raise) if r.key == "meta")
    assert "$1,400.00 ceiling" in ct2.doc["blocks"][0]["happened"] and _raise_detail(ct2) == "Waiting runs start now."
    typed("decision.answered", ct2.id, answer="Raise $0 today")
    assert [r for r in typed.state.live(Raise) if r.key == "meta"] == []
    typed("task", ask4, brief="still no card")
    assert [r for r in typed.state.live(Raise) if r.key == "meta"] == []


def test_meta_raise_spend_changing_before_tap_and_unrelated_constraints() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()

    # 1) Spend rises before tap ($600 -> $1,000): tap leaves $925 <= $1,000 -> fresh actionable card.
    up = Story()
    up.at = t0
    up("budget.configured", BUDGET, **cfg)
    up("lane.asked", META, text="spend rises")
    ask = f"ask-{up.state.seq}"
    owner = up.state[META].run
    assert owner is not None
    up("run.alive", owner, progress="working", dollars=600.0)
    up("task", ask, brief="queued")
    held = f"run-{up.state.seq}"
    up("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    c1 = next(r for r in up.state.live(Raise) if r.key == "meta")
    assert _raise_detail(c1) == "Waiting runs start now."
    up("run.alive", owner, progress="spent more", dollars=1000.0)
    up("decision.answered", c1.id, answer=c1.label)
    assert ceiling(up.state, "meta", up.at) == pytest.approx(925.0)
    assert up.state[held].held is not None
    c2 = next(r for r in up.state.live(Raise) if r.key == "meta")
    assert "$1,000.00 today against its $925.00 ceiling" in c2.doc["blocks"][0]["happened"]
    assert _raise_detail(c2) == "Waiting runs start now."
    fx = up("decision.answered", c2.id, answer=c2.label)
    assert held in [e.data["run"] for e in fx if e.kind == "run.start"]
    assert [r for r in up.state.live(Raise) if r.key == "meta"] == []

    # 2) Spend settles lower before tap ($1,400 -> $800): tap releases immediately with no 2nd card.
    down = Story()
    down.at = t0
    down("budget.configured", BUDGET, **cfg)
    down("lane.asked", META, text="spend drops")
    ask_d = f"ask-{down.state.seq}"
    owner_d = down.state[META].run
    assert owner_d is not None
    down("run.alive", owner_d, progress="estimate", dollars=1400.0)
    down("task", ask_d, brief="queued")
    held_d = f"run-{down.state.seq}"
    down("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    cd = next(r for r in down.state.live(Raise) if r.key == "meta")
    assert "start now" not in _raise_detail(cd).lower()
    down("run.ended", owner_d, outcome="ok", dollars=800.0)
    fxd = down("decision.answered", cd.id, answer=cd.label)
    assert held_d in [e.data["run"] for e in fxd if e.kind == "run.start"]
    assert [r for r in down.state.live(Raise) if r.key == "meta"] == []

    # 3) Product spend hits rank-2 ($3,500) before meta tap: tapping meta Raise opens ONE product ("2") card
    #    whose copy does NOT promise runs start (meta $925 <= $1,400 still blocks), then raising "2" opens meta.
    r2_hit = Story()
    r2_hit.at = t0
    r2_hit("budget.configured", BUDGET, **cfg)
    lane(r2_hit, 1)
    r2_hit("lane.asked", META, text="rank 2 intercepts")
    ask_r2 = f"ask-{r2_hit.state.seq}"
    r2_hit("run.alive", r2_hit.state[META].run, progress="busy", dollars=1400.0)
    r2_hit("task", ask_r2, brief="queued")
    held_r2 = f"run-{r2_hit.state.seq}"
    r2_hit("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    cm = next(r for r in r2_hit.state.live(Raise) if r.key == "meta")
    r2_hit("run.alive", r2_hit.state["lane-1"].run, progress="prod busy", dollars=2100.0)
    assert [r for r in r2_hit.state.live(Raise) if r.key == "2"] == []
    r2_hit("decision.answered", cm.id, answer=cm.label)
    assert ceiling(r2_hit.state, "meta", r2_hit.at) == pytest.approx(925.0)
    assert r2_hit.state[held_r2].held is not None
    assert [r for r in r2_hit.state.live(Raise) if r.key == "meta"] == []
    r2_cards = [r for r in r2_hit.state.live(Raise) if r.key == "2"]
    assert len(r2_cards) == 1 and "start now" not in _raise_detail(r2_cards[0]).lower()
    r2_hit("decision.answered", r2_cards[0].id, answer=r2_cards[0].label)
    assert ceiling(r2_hit.state, "2", r2_hit.at) == pytest.approx(7000.0)
    assert r2_hit.state[held_r2].held is not None
    meta_next = [r for r in r2_hit.state.live(Raise) if r.key == "meta"]
    assert len(meta_next) == 1 and _raise_detail(meta_next[0]) == "Waiting runs start now."
    fx_done = r2_hit("decision.answered", meta_next[0].id, answer=meta_next[0].label)
    assert held_r2 in [e.data["run"] for e in fx_done if e.kind == "run.start"]
    assert list(r2_hit.state.live(Raise)) == []

    # 4) Rank-2 blocked first -> approving rank-2 reveals sole meta block -> opens ONE meta card; rank-0 raise does not.
    r2_first = Story()
    r2_first.at = t0
    r2_first("budget.configured", BUDGET, **cfg)
    lane(r2_first, 1)
    r2_first("run.ended", r2_first.state["lane-1"].run, outcome="ok", dollars=2100.0)
    r2_first("lane.asked", META, text="rank 2 first")
    ask_f = f"ask-{r2_first.state.seq}"
    r2_first("run.alive", r2_first.state[META].run, progress="busy", dollars=1400.0)
    r2_first("task", ask_f, brief="blocked on r2")
    held_f = f"run-{r2_first.state.seq}"
    r2_first("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    assert [r.key for r in r2_first.state.live(Raise)] == ["2"]
    # Unrelated rank-0 raise must NOT open a meta card.
    r2_first("owner.said", "C0/1.0", text="incident", channel="C0")
    r2_first("judge.answered", f"ask-{r2_first.state.seq}", question="route", lane="lane-inc", channel="C0", rank=0)
    r2_first("run.ended", r2_first.state["lane-inc"].run, outcome="ok", dollars=5000.0)
    r2_first("task", f"ask-{r2_first.state.seq - 2}", brief="inc task")
    r0_card = next(r for r in r2_first.state.live(Raise) if r.key == "0")
    r2_first("decision.answered", r0_card.id, answer=r0_card.label)
    assert [r.key for r in r2_first.state.live(Raise)] == ["2"]
    # Approving rank-2 clears rank-2 -> held_f is now held solely by meta ($1400 >= $400) -> ONE meta card opens
    # with explicit per-$525 increment (product rank raise does NOT double meta's increment to $1050).
    r2_card = next(r for r in r2_first.state.live(Raise) if r.key == "2")
    r2_first("decision.answered", r2_card.id, answer=r2_card.label)
    assert [r.key for r in r2_first.state.live(Raise)] == ["meta"]
    meta_after_r2 = next(r for r in r2_first.state.live(Raise) if r.key == "meta")
    assert meta_after_r2.amount == pytest.approx(525.0) and "start now" not in _raise_detail(meta_after_r2).lower()
    r2_first("decision.answered", meta_after_r2.id, answer=meta_after_r2.label)
    meta_step2 = next(r for r in r2_first.state.live(Raise) if r.key == "meta")
    assert meta_step2.amount == pytest.approx(525.0) and _raise_detail(meta_step2) == "Waiting runs start now."
    fxf = r2_first("decision.answered", meta_step2.id, answer=meta_step2.label)
    assert held_f in [e.data["run"] for e in fxf if e.kind == "run.start"]

    # 5) Held work stopped before tap while owner is live -> no unsolicited follow-up card.
    stopped_before = Story()
    stopped_before.at = t0
    stopped_before("budget.configured", BUDGET, **cfg)
    stopped_before("lane.asked", META, text="cancelled")
    ask_s = f"ask-{stopped_before.state.seq}"
    stopped_before("run.alive", stopped_before.state[META].run, progress="busy", dollars=1400.0)
    stopped_before("task", ask_s, brief="cancel me")
    task_s = f"task-{stopped_before.state.seq}"
    stopped_before("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    cs = next(r for r in stopped_before.state.live(Raise) if r.key == "meta")
    stopped_before("task.stopped", task_s, why="not needed")
    stopped_before("decision.answered", cs.id, answer=cs.label)
    assert ceiling(stopped_before.state, "meta", stopped_before.at) == pytest.approx(925.0)
    assert [r for r in stopped_before.state.live(Raise) if r.key == "meta"] == []

    # 6) Rank-2 itself with spend > 2x ceiling ($2.50 vs $1.00) also respects fixed increments and truthful copy.
    r2_multi = Story()
    r2_multi.at = t0
    r2_multi("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(r2_multi, 1)
    r2_multi("run.alive", r2_multi.state["lane-1"].run, progress="big", dollars=2.50)
    r2_multi("task", "ask-2", brief="rank 2 held")
    held_m = f"run-{r2_multi.state.seq}"
    rm1 = next(r for r in r2_multi.state.live(Raise) if r.key == "2")
    assert "start now" not in _raise_detail(rm1).lower() and "$2.00" in _raise_detail(rm1)
    r2_multi("decision.answered", rm1.id, answer=rm1.label)
    assert ceiling(r2_multi.state, "2", r2_multi.at) == pytest.approx(2.0) and r2_multi.state[held_m].held is not None
    rm2 = next(r for r in r2_multi.state.live(Raise) if r.key == "2")
    assert rm2.id != rm1.id and _raise_detail(rm2) == "Waiting runs start now."
    fxm = r2_multi("decision.answered", rm2.id, answer=rm2.label)
    assert ceiling(r2_multi.state, "2", r2_multi.at) == pytest.approx(3.0)
    assert held_m in [e.data["run"] for e in fxm if e.kind == "run.start"]


def test_meta_raise_undo_withdraws_followup_refreshes_copy_and_cannot_reverse_lower_setting() -> None:
    from cc_unichat import reduce

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la, "channel": "C1"}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    story = Story()
    story.at = t0
    story("budget.configured", BUDGET, **cfg)
    story("lane.asked", META, text="undo test")
    ask = f"ask-{story.state.seq}"
    owner = story.state[META].run
    assert owner is not None
    story("run.alive", owner, progress="busy", dollars=1400.0)
    story("task", ask, brief="queued")
    held = f"run-{story.state.seq}"
    story("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    r1 = next(r for r in story.state.live(Raise) if r.key == "meta")
    p1 = next(p for p in story.state.of(Post) if p.about == r1.id)
    story("post.published", p1.id, ref="https://t.slack.com/archives/C1/p1000000000000011")

    # Approve R1 -> $925, R2 opens. Publish R2, then Undo R1 -> R2 withdrawn, R1 sole open card at $400.
    story("decision.answered", r1.id, answer=r1.label)
    r2 = next(r for r in story.state.live(Raise) if r.key == "meta")
    p2 = next(p for p in story.state.of(Post) if p.about == r2.id)
    story("post.published", p2.id, ref="https://t.slack.com/archives/C1/p1000000000000012")
    undo_fx = story("decision.undone", r1.id)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(400.0)
    assert not story.state[r2.id].open and story.state[r2.id].closed == "superseded"
    assert [r.id for r in story.state.live(Raise) if r.key == "meta"] == [r1.id]
    assert any(e.kind == "publish" and e.data["post"] == p2.id for e in undo_fx)

    # Stale tap on superseded R2 does nothing; re-approving R1 opens R3 ($925 -> $1,450).
    story("decision.answered", r2.id, answer=r2.label)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(400.0)
    story("decision.answered", r1.id, answer=r1.label)
    r3 = next(r for r in story.state.live(Raise) if r.key == "meta")
    p3 = next(p for p in story.state.of(Post) if p.about == r3.id)
    story("post.published", p3.id, ref="https://t.slack.com/archives/C1/p1000000000000013")
    assert r3.id not in (r1.id, r2.id) and ceiling(story.state, "meta", story.at) == pytest.approx(925.0)

    # Approve R3 -> $1,450 releases held work; out-of-order Undo (R1 then R3) refreshes card copy accurately.
    fx_rel = story("decision.answered", r3.id, answer=r3.label)
    assert held in [e.data["run"] for e in fx_rel if e.kind == "run.start"]
    assert ceiling(story.state, "meta", story.at) == pytest.approx(1450.0)

    story("decision.undone", r1.id)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(925.0)
    assert [r.id for r in story.state.live(Raise) if r.key == "meta"] == [r1.id]
    assert "$925.00 ceiling" in story.state[r1.id].doc["blocks"][0]["happened"]
    assert _raise_detail(story.state[r1.id]) == "Waiting runs start now."

    story("decision.undone", r3.id)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(400.0)
    assert not story.state[r1.id].open and story.state[r1.id].closed == "superseded"
    assert [r.id for r in story.state.live(Raise) if r.key == "meta"] == [r3.id]
    assert "$400.00 ceiling" in story.state[r3.id].doc["blocks"][0]["happened"]
    assert "start now" not in _raise_detail(story.state[r3.id]).lower() and "$925.00" in _raise_detail(
        story.state[r3.id]
    )

    # Re-approve R3 ($925) -> R4 opens -> lower setting ($300) invalidates R3 Undo and supersedes R4.
    story("task", ask, brief="queued again")
    story("decision.answered", r3.id, answer=r3.label)
    r4 = next(r for r in story.state.live(Raise) if r.key == "meta")
    assert ceiling(story.state, "meta", story.at) == pytest.approx(925.0)
    story("budget.ceiling", BUDGET, ceiling=300.0, source="auth-300", day="2026-12-11")
    assert ceiling(story.state, "meta", story.at) == pytest.approx(300.0)
    assert not story.state[r4.id].open and story.state[r4.id].closed == "superseded"
    assert reduce.undo_until(story.state, r3.id) is None
    assert reduce.RULES["decision.undone"](story.state.subjects, r3.id, {}) == reduce.UNDO_PASSED
    story("decision.undone", r3.id)
    assert ceiling(story.state, "meta", story.at) == pytest.approx(300.0)
    # Midnight Pacific resets ceiling to $525, expires stale card, opens current-day card for ongoing spend,
    # and stale prior-day tap does not affect next day.
    midnight = bounds(t0, la)[1]
    stale_card = next(r for r in story.state.live(Raise) if r.key == "meta")
    story.at = midnight
    story("deadline.fired", BUDGET, deadline=midnight)
    assert not story.state[stale_card.id].open and story.state[stale_card.id].closed == "expired"
    assert ceiling(story.state, "meta", midnight) == pytest.approx(525.0)
    dec12 = [r for r in story.state.live(Raise) if r.key == "meta" and r.day == "2026-12-12"]
    assert len(dec12) == 1 and "start now" not in _raise_detail(dec12[0]).lower()
    story("decision.answered", stale_card.id, answer=stale_card.label)
    assert ceiling(story.state, "meta", midnight) == pytest.approx(525.0)
    assert story.state.defects == {}


def test_review_125436_setting_meta_or_tapping_raise_when_product_hits_ceiling_never_strands_work() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()

    # 1) $1400 meta spent, $400 meta ceiling, open meta card; product reaches $3500.
    #    Setting meta to $300 supersedes meta card and opens ONE product ("2") card that does NOT promise start.
    s = Story()
    s.at = t0
    s("budget.configured", BUDGET, **cfg)
    lane(s, 1)
    s("lane.asked", META, text="meta work")
    ask = f"ask-{s.state.seq}"
    s("run.alive", s.state[META].run, progress="busy", dollars=1400.0)
    s("task", ask, brief="held meta work")
    held = f"run-{s.state.seq}"
    s("budget.ceiling", BUDGET, ceiling=400.0, source="auth-400", day="2026-12-11")
    cm = next(r for r in s.state.live(Raise) if r.key == "meta")
    s("run.alive", s.state["lane-1"].run, progress="prod busy", dollars=2100.0)
    assert [r.id for r in s.state.live(Raise)] == [cm.id]

    fx300 = s("budget.ceiling", BUDGET, ceiling=300.0, source="auth-300", day="2026-12-11")
    assert not s.state[cm.id].open and s.state[cm.id].closed == "superseded"
    assert s.state[held].held is not None and s.state[held].wait == until(BUDGET)
    assert [r for r in s.state.live(Raise) if r.key == "meta"] == []
    r2_live = [r for r in s.state.live(Raise) if r.key == "2"]
    assert len(r2_live) == 1
    assert "start now" not in _raise_detail(r2_live[0]).lower() and "$7,000.00" in _raise_detail(r2_live[0])
    assert any(e.kind == "publish" and s.state[e.data["post"]].about == r2_live[0].id for e in fx300)

    # Raising rank-2 -> $7000 reveals meta ($300 vs $1400) -> ONE meta card (+$525 -> $825, still waits!).
    s("decision.answered", r2_live[0].id, answer=r2_live[0].label)
    m1 = [r for r in s.state.live(Raise) if r.key == "meta"]
    assert len(m1) == 1 and m1[0].amount == pytest.approx(525.0)
    assert "start now" not in _raise_detail(m1[0]).lower() and "$825.00" in _raise_detail(m1[0])

    # Undoing rank-2 withdraws the stale meta card and restores rank-2 as sole open card (not promising start).
    s("decision.undone", r2_live[0].id)
    assert not s.state[m1[0].id].open and s.state[m1[0].id].closed == "superseded"
    assert [r.id for r in s.state.live(Raise)] == [r2_live[0].id]
    assert "start now" not in _raise_detail(s.state[r2_live[0].id]).lower()

    # Re-approve rank-2 -> three explicit $525 increments ($300 -> $825 -> $1350 -> $1875 > $1400) release held work.
    s("decision.answered", r2_live[0].id, answer=r2_live[0].label)
    m2 = next(r for r in s.state.live(Raise) if r.key == "meta")
    assert "start now" not in _raise_detail(m2).lower() and "$825.00" in _raise_detail(m2)
    s("decision.answered", m2.id, answer=m2.label)
    m3 = next(r for r in s.state.live(Raise) if r.key == "meta")
    assert "start now" not in _raise_detail(m3).lower() and "$1,350.00" in _raise_detail(m3)
    s("decision.answered", m3.id, answer=m3.label)
    m4 = next(r for r in s.state.live(Raise) if r.key == "meta")
    assert _raise_detail(m4) == "Waiting runs start now."
    fx_go = s("decision.answered", m4.id, answer=m4.label)
    assert held in [e.data["run"] for e in fx_go if e.kind == "run.start"]
    assert list(s.state.live(Raise)) == []

    # 2) Lowering meta while a rank-2 card is open and promising "Waiting runs start now." refreshes it in place.
    s2 = Story()
    s2.at = t0
    s2("budget.configured", BUDGET, **cfg)
    lane(s2, 1)
    s2("lane.asked", META, text="refresh copy")
    ask2 = f"ask-{s2.state.seq}"
    s2("budget.ceiling", BUDGET, ceiling=1000.0, source="auth-1000", day="2026-12-11")
    s2("run.alive", s2.state[META].run, progress="busy", dollars=600.0)
    s2("run.alive", s2.state["lane-1"].run, progress="prod busy", dollars=2900.0)
    s2("task", ask2, brief="held on rank 2")
    r2_card = next(r for r in s2.state.live(Raise) if r.key == "2")
    assert _raise_detail(r2_card) == "Waiting runs start now."
    s2("budget.ceiling", BUDGET, ceiling=300.0, source="auth-300", day="2026-12-11")
    assert [r.id for r in s2.state.live(Raise)] == [r2_card.id]
    assert "start now" not in _raise_detail(s2.state[r2_card.id]).lower()

    # 3) Keep the stop on rank-2 is still respected when meta ceiling is later lowered.
    s2("decision.answered", r2_card.id, answer=KEEP)
    s2("budget.ceiling", BUDGET, ceiling=200.0, source="auth-200", day="2026-12-11")
    assert list(s2.state.live(Raise)) == []

    # 4) Lowering rank-2 ceiling via budget.configured supersedes stale card and opens ONE fresh card.
    s3 = Story()
    s3.at = t0
    s3("budget.configured", BUDGET, **cfg)
    lane(s3, 1)
    s3("run.alive", s3.state["lane-1"].run, progress="busy", dollars=3500.0)
    s3("task", "ask-2", brief="held on prod")
    c_old = next(r for r in s3.state.live(Raise) if r.key == "2")
    s3("budget.configured", BUDGET, ceilings={"0": 5000.0, "1": 3000.0, "2": 1000.0}, meta=0.15, zone=la)
    assert not s3.state[c_old.id].open and s3.state[c_old.id].closed == "superseded"
    c_new = [r for r in s3.state.live(Raise) if r.key == "2"]
    assert len(c_new) == 1 and "$1,000.00 ceiling" in c_new[0].doc["blocks"][0]["happened"]
    assert "start now" not in _raise_detail(c_new[0]).lower()


def test_pacific_day_rollover_expires_stale_cards_preserves_ongoing_action_and_never_reallocates_history() -> None:
    from cc_unichat import reduce

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 23, 55, tzinfo=ZoneInfo(la)).timestamp()
    midnight = bounds(t0, la)[1]

    # Case A: Finished prior-day spend stays on Dec 11 (no reallocation); midnight expires card and starts held work.
    fin = Story()
    fin.at = t0
    fin("budget.configured", BUDGET, **cfg)
    fin("lane.asked", META, text="finished yesterday")
    ask_a = f"ask-{fin.state.seq}"
    fin("run.ended", fin.state[META].run, outcome="ok", dollars=1400.0)
    fin("task", ask_a, brief="wait for midnight")
    held_a = f"run-{fin.state.seq}"
    old_a = next(r for r in fin.state.live(Raise) if r.key == "meta")
    fin.at = midnight
    fx_a = fin("deadline.fired", BUDGET, deadline=midnight)
    assert not fin.state[old_a.id].open and fin.state[old_a.id].closed == "expired"
    assert held_a in [e.data["run"] for e in fx_a if e.kind == "run.start"]
    assert list(fin.state.live(Raise)) == []
    assert summary(fin.state, midnight)["ceilings"]["meta"] == pytest.approx([0.0, 525.0])

    # Case B: Ongoing live spend ($1400) + Keep the stop on Dec 11 -> midnight opens ONE fresh Dec-12 card.
    kept = Story()
    kept.at = t0
    kept("budget.configured", BUDGET, **cfg)
    kept("lane.asked", META, text="ongoing live spend")
    ask_b = f"ask-{kept.state.seq}"
    kept("run.alive", kept.state[META].run, progress="still running", dollars=1400.0)
    kept("task", ask_b, brief="waiting across midnight")
    held_b = f"run-{kept.state.seq}"
    old_b = next(r for r in kept.state.live(Raise) if r.key == "meta")
    kept("decision.answered", old_b.id, answer=KEEP)
    assert reduce.undo_until(kept.state, old_b.id) is not None
    kept.at = midnight
    kept("deadline.fired", BUDGET, deadline=midnight)
    assert reduce.undo_until(kept.state, old_b.id) is None
    assert kept.state[held_b].held is not None
    dec12_b = [r for r in kept.state.live(Raise) if r.key == "meta" and r.day == "2026-12-12"]
    assert len(dec12_b) == 1 and "start now" not in _raise_detail(dec12_b[0]).lower()
    # Prior-day Undo cannot reopen old_b on Dec 12.
    kept("decision.undone", old_b.id)
    assert not kept.state[old_b.id].open

    # Case C: Late tap on prior-day card right after midnight (before deadline.fired) expires it with $0 granted
    #         and opens current-day card if ongoing spend still blocks.
    late = Story()
    late.at = t0
    late("budget.configured", BUDGET, **cfg)
    late("lane.asked", META, text="late tap")
    ask_c = f"ask-{late.state.seq}"
    late("run.alive", late.state[META].run, progress="still running", dollars=600.0)
    late("task", ask_c, brief="waiting")
    old_c = next(r for r in late.state.live(Raise) if r.key == "meta")
    late.at = midnight + 5.0
    late("decision.answered", old_c.id, answer=old_c.label)
    assert not late.state[old_c.id].open and late.state[old_c.id].closed == "expired"
    assert ceiling(late.state, "meta", late.at) == pytest.approx(525.0)
    dec12_c = [r for r in late.state.live(Raise) if r.key == "meta" and r.day == "2026-12-12"]
    assert len(dec12_c) == 1 and _raise_detail(dec12_c[0]) == "Waiting runs start now."

    # Case D: Idle open prior-day card (no held work) still expires at midnight.
    idle = Story()
    idle.at = t0
    idle("budget.configured", BUDGET, **cfg)
    idle("lane.asked", META, text="cancelled before midnight")
    ask_d = f"ask-{idle.state.seq}"
    idle("run.ended", idle.state[META].run, outcome="ok", dollars=600.0)
    idle("task", ask_d, brief="stop me")
    task_d = f"task-{idle.state.seq}"
    old_d = next(r for r in idle.state.live(Raise) if r.key == "meta")
    idle("task.stopped", task_d, why="no longer needed")
    idle.at = midnight
    idle("deadline.fired", BUDGET, deadline=midnight)
    assert not idle.state[old_d.id].open and idle.state[old_d.id].closed == "expired"
    assert list(idle.state.live(Raise)) == []


def test_non_option_replies_on_raise_card_grant_no_money_and_preserve_action() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    s = Story()
    s.at = t0
    s("budget.configured", BUDGET, **cfg)
    s("lane.asked", META, text="meta thread test")
    ask = f"ask-{s.state.seq}"
    s("run.alive", s.state[META].run, progress="busy", dollars=600.0)
    s("task", ask, brief="queued work")
    held = f"run-{s.state.seq}"
    card = next(r for r in s.state.live(Raise) if r.key == "meta")
    post = next(p for p in s.state.of(Post) if p.about == card.id)
    s("post.published", post.id, ref="https://t.slack.com/archives/C1/p1000000000000001")

    # Non-option thread reply ("yes, raise it") classified answers=True by judge must NOT grant money or close card.
    s("owner.said", "C1/1000.2", text="yes, raise it", channel="C1", thread="1000000000.000001")
    reply_ask = f"ask-{s.state.seq}"
    s("judge.answered", reply_ask, question="route", answers=True, status=False, channel="C1")
    assert s.state[card.id].open and s.state[card.id].answer is None
    assert ceiling(s.state, "meta", s.at) == pytest.approx(525.0)
    assert s.state[held].held is not None
    assert s.state[reply_ask].lane == META
    assert [r.id for r in s.state.live(Raise) if r.key == "meta"] == [card.id]

    # Malformed direct decision.answered strings also grant nothing and keep card open.
    for bad in ("yes, raise it", "raise it by 525", "Raise $, today", ""):
        s("decision.answered", card.id, answer=bad)
        assert s.state[card.id].open and s.state[card.id].answer is None
        assert ceiling(s.state, "meta", s.at) == pytest.approx(525.0)

    # Actual option tap still works cleanly afterward and starts held work.
    fx = s("decision.answered", card.id, answer=card.label)
    assert not s.state[card.id].open and ceiling(s.state, "meta", s.at) == pytest.approx(1050.0)
    assert held in [e.data["run"] for e in fx if e.kind == "run.start"]


def test_review_129658_product_rank_raise_never_increases_meta_or_starts_meta_without_override() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    s = Story()
    s.at = t0
    s("budget.configured", BUDGET, **cfg)
    lane(s, 1)
    s("lane.asked", META, text="meta task")
    meta_ask = f"ask-{s.state.seq}"
    s("run.alive", s.state["lane-1"].run, progress="prod", dollars=2900.0)
    s("run.alive", s.state[META].run, progress="meta", dollars=600.0)
    # Rank 2 is at $3,500 ($2,900 + $600) and meta is at $600 (> $525), with NO CLI override.
    s("task", "ask-2", brief="prod held")
    prod_held = f"run-{s.state.seq}"
    s("task", meta_ask, brief="meta held")
    meta_held = f"run-{s.state.seq}"
    r2_card = next(r for r in s.state.live(Raise) if r.key == "2")
    assert "start now" not in _raise_detail(r2_card).lower()

    # Approving rank-2 raise ($3,500 -> $7,000) starts product work, keeps meta at $525, and does NOT start meta.
    fx = s("decision.answered", r2_card.id, answer=r2_card.label)
    started = [e.data["run"] for e in fx if e.kind == "run.start"]
    assert prod_held in started and meta_held not in started
    assert ceiling(s.state, "2", s.at) == pytest.approx(7000.0)
    assert ceiling(s.state, "meta", s.at) == pytest.approx(525.0)
    assert summary(s.state, s.at)["ceilings"]["meta"] == pytest.approx([600.0, 525.0])
    assert s.state[meta_held].held is not None and s.state[meta_held].wait == until(BUDGET)

    # Exactly ONE meta card opens for explicit +$525 authorization (not $1,050).
    meta_cards = [r for r in s.state.live(Raise) if r.key == "meta"]
    assert len(meta_cards) == 1
    mc = meta_cards[0]
    assert mc.amount == pytest.approx(525.0) and mc.label == "Raise $525 today"
    assert _raise_detail(mc) == "Waiting runs start now."

    # Malformed comma/non-string answers still grant nothing and keep the card open.
    for bad in ("Raise $1,,000 today", "Raise $1,2 today", "Raise $-525 today", 525):
        s("decision.answered", mc.id, answer=bad)
        assert s.state[mc.id].open and ceiling(s.state, "meta", s.at) == pytest.approx(525.0)

    # Approving the explicit $525 meta card raises meta to $1,050 and starts meta_held.
    fx_meta = s("decision.answered", mc.id, answer=mc.label)
    assert ceiling(s.state, "meta", s.at) == pytest.approx(1050.0)
    assert meta_held in [e.data["run"] for e in fx_meta if e.kind == "run.start"]
    assert list(s.state.live(Raise)) == []


def test_review_129658_second_overrun_after_approved_raise_opens_one_fresh_card_unless_keep_stop(
    tmp_path: Path,
) -> None:
    from cc_unichat.log import Log

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()

    # 1) Meta: hit $525 -> approve R1 ($1,050) -> spend another $525 -> 2nd overrun opens ONE fresh card R2.
    db_path = tmp_path / "second-overrun.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, t0, "budget.configured", BUDGET, cfg)
    state, _ = events.append(state, t0 + 1.0, "lane.asked", META, {"text": "meta work"})
    meta_ask = f"ask-{state.seq}"
    state, _ = events.append(state, t0 + 2.0, "run.ended", state[META].run, {"outcome": "ok", "dollars": 525.0})
    state, _ = events.append(state, t0 + 3.0, "task", meta_ask, {"brief": "step 1"})
    held1 = f"run-{state.seq}"
    r1 = next(r for r in state.live(Raise) if r.key == "meta")
    state, _ = events.append(state, t0 + 4.0, "decision.answered", r1.id, {"answer": r1.label})
    assert ceiling(state, "meta", t0 + 4.0) == pytest.approx(1050.0) and state[held1].held is None

    state, _ = events.append(state, t0 + 5.0, "run.ended", held1, {"outcome": "ok", "dollars": 525.0})
    state, _ = events.append(state, t0 + 6.0, "task", meta_ask, {"brief": "step 2"})
    held2 = f"run-{state.seq}"
    state, _ = events.append(state, t0 + 7.0, "task", meta_ask, {"brief": "step 2b"})
    live_meta = [r for r in state.live(Raise) if r.key == "meta"]
    assert len(live_meta) == 1 and live_meta[0].id != r1.id
    assert "$1,050.00 today against its $1,050.00 ceiling" in live_meta[0].doc["blocks"][0]["happened"]
    assert _raise_detail(live_meta[0]) == "Waiting runs start now."
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert [r.id for r in check.live(Raise) if r.key == "meta"] == [live_meta[0].id]

    state, _ = events.append(state, t0 + 8.0, "decision.answered", live_meta[0].id, {"answer": live_meta[0].label})
    assert ceiling(state, "meta", t0 + 8.0) == pytest.approx(1575.0) and state[held2].held is None

    # Answering Keep the stop on a 3rd overrun suppresses further cards for the rest of today.
    state, _ = events.append(state, t0 + 9.0, "run.ended", held2, {"outcome": "ok", "dollars": 525.0})
    state, _ = events.append(state, t0 + 10.0, "task", meta_ask, {"brief": "step 3"})
    r3 = next(r for r in state.live(Raise) if r.key == "meta")
    state, _ = events.append(state, t0 + 11.0, "decision.answered", r3.id, {"answer": KEEP})
    state, _ = events.append(state, t0 + 12.0, "task", meta_ask, {"brief": "step 3b"})
    assert [r for r in state.live(Raise) if r.key == "meta"] == []
    events.db.close()

    # 2) Product rank 2 also gets one fresh actionable card on 2nd overrun after an approved raise.
    prod = Story()
    prod.at = t0
    prod("budget.configured", BUDGET, **cfg)
    lane(prod, 1)
    prod("run.ended", prod.state["lane-1"].run, outcome="ok", dollars=3500.0)
    prod("task", "ask-2", brief="prod 1")
    ph1 = f"run-{prod.state.seq}"
    p1 = next(r for r in prod.state.live(Raise) if r.key == "2")
    prod("decision.answered", p1.id, answer=p1.label)
    assert ceiling(prod.state, "2", prod.at) == pytest.approx(7000.0) and prod.state[ph1].held is None
    prod("run.ended", ph1, outcome="ok", dollars=3500.0)
    prod("task", "ask-2", brief="prod 2")
    p2_live = [r for r in prod.state.live(Raise) if r.key == "2"]
    assert len(p2_live) == 1 and p2_live[0].id != p1.id
    assert "$7,000.00 today against its $7,000.00 ceiling" in p2_live[0].doc["blocks"][0]["happened"]

    # 3) A run previously held only on local slot cap opens ONE Raise card when rising spend flips it to BUDGET.
    slot = Story()
    slot.at = t0
    slot("budget.configured", BUDGET, **cfg)
    slot("lane.asked", META, text="slot flip")
    s_ask = f"ask-{slot.state.seq}"
    meta_owner = slot.state[META].run
    assert meta_owner is not None
    for i in range(1, LOCAL + 1):
        lane(slot, i)
    slot("task", s_ask, brief="local slot held", role="research")
    slot_run = f"run-{slot.state.seq}"
    assert slot.state[slot_run].held is not None and slot.state[slot_run].wait != until(BUDGET)
    slot("run.alive", meta_owner, progress="spent", dollars=600.0)
    assert slot.state[slot_run].wait == until(BUDGET)
    assert len([r for r in slot.state.live(Raise) if r.key == "meta"]) == 1


def test_review_129658_effective_limit_under_parent_after_rank_change_and_increments() -> None:
    from dataclasses import replace

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()

    # 1) CLI $3,400 + meta Raise +$525 under rank-2 $3,500 clamps effective meta limit to $3,500 (not $3,925).
    s = Story()
    s.at = t0
    s("budget.configured", BUDGET, **cfg)
    s("lane.asked", META, text="near parent cap")
    ask = f"ask-{s.state.seq}"
    s("budget.ceiling", BUDGET, ceiling=3400.0, source="auth-3400", day="2026-12-11")
    s("run.alive", s.state[META].run, progress="busy", dollars=3400.0)
    s("task", ask, brief="held at 3400")
    mc = next(r for r in s.state.live(Raise) if r.key == "meta")
    assert _raise_detail(mc) == "Waiting runs start now."
    s("decision.answered", mc.id, answer=mc.label)
    assert ceiling(s.state, "meta", s.at) == pytest.approx(3500.0)
    assert summary(s.state, s.at)["ceilings"]["meta"][1] == pytest.approx(3500.0)

    # 2) Rank-2 raised ($7,000), CLI $4,000 + meta Raise +$525 ($4,525), then rank-2 undone -> clamps to $3,500.
    s2 = Story()
    s2.at = t0
    s2("budget.configured", BUDGET, **cfg)
    lane(s2, 1)
    s2("lane.asked", META, text="parent undo clamp")
    ask2 = f"ask-{s2.state.seq}"
    s2("run.ended", s2.state["lane-1"].run, outcome="ok", dollars=3500.0)
    s2("task", "ask-2", brief="raise r2")
    r2 = next(r for r in s2.state.live(Raise) if r.key == "2")
    s2("decision.answered", r2.id, answer="Raise $5,000 today")
    assert ceiling(s2.state, "2", s2.at) == pytest.approx(8500.0)
    s2("budget.ceiling", BUDGET, ceiling=4000.0, source="auth-4000", day="2026-12-11")
    s2("run.alive", s2.state[META].run, progress="busy", dollars=4000.0)
    s2("task", ask2, brief="at 4000")
    m4000 = next(r for r in s2.state.live(Raise) if r.key == "meta")
    s2("decision.answered", m4000.id, answer=m4000.label)
    assert ceiling(s2.state, "meta", s2.at) == pytest.approx(4525.0)
    s2("decision.undone", r2.id)
    assert ceiling(s2.state, "2", s2.at) == pytest.approx(3500.0)
    assert ceiling(s2.state, "meta", s2.at) == pytest.approx(3500.0)
    assert summary(s2.state, s2.at)["ceilings"]["meta"][1] == pytest.approx(3500.0)

    # 3) lane-meta rank change (2 -> 1, $3,500 -> $3,000) clamps CLI + increments under rank-1 $3,000
    #    and supersedes stale $525 meta card with a fresh $450 card.
    s3 = Story()
    s3.at = t0
    s3("budget.configured", BUDGET, **cfg)
    s3("lane.asked", META, text="rank change")
    s3("budget.ceiling", BUDGET, ceiling=3200.0, source="auth-3200", day="2026-12-11")
    assert ceiling(s3.state, "meta", s3.at) == pytest.approx(3200.0)
    s3.state = s3.state.put(replace(s3.state[META], rank=1))
    assert ceiling(s3.state, "meta", s3.at) == pytest.approx(3000.0)
    assert summary(s3.state, s3.at)["ceilings"]["meta"][1] == pytest.approx(3000.0)

    s4 = Story()
    s4.at = t0
    s4("budget.configured", BUDGET, **cfg)
    s4("lane.asked", META, text="rank change card")
    ask4 = f"ask-{s4.state.seq}"
    s4("run.alive", s4.state[META].run, progress="busy", dollars=600.0)
    s4("task", ask4, brief="held at 600")
    old_525 = next(r for r in s4.state.live(Raise) if r.key == "meta")
    assert old_525.amount == pytest.approx(525.0)
    before = s4.state
    after_rank = before.put(replace(before[META], rank=1))
    from cc_unichat.model import Event
    from cc_unichat.spend import gate

    s4.state, _ = gate(before, after_rank, Event(s4.state.seq + 1, s4.at, "lane.configured", META, {}), [])
    assert not s4.state[old_525.id].open and s4.state[old_525.id].closed == "superseded"
    new_450 = [r for r in s4.state.live(Raise) if r.key == "meta"]
    assert len(new_450) == 1 and new_450[0].amount == pytest.approx(450.0) and new_450[0].label == "Raise $450 today"

    # 4) raise_doc shows clamped effective limit ($3,500.00, not $3,625.00) when parent blocks start.
    s5 = Story()
    s5.at = t0
    s5("budget.configured", BUDGET, **cfg)
    lane(s5, 1)
    s5("lane.asked", META, text="clamped copy")
    ask5 = f"ask-{s5.state.seq}"
    s5("budget.ceiling", BUDGET, ceiling=3100.0, source="auth-3100", day="2026-12-11")
    s5("run.alive", s5.state[META].run, progress="meta", dollars=3200.0)
    s5("task", ask5, brief="held meta")
    m3100 = next(r for r in s5.state.live(Raise) if r.key == "meta")
    assert _raise_detail(m3100) == "Waiting runs start now."
    s5("run.alive", s5.state["lane-1"].run, progress="prod", dollars=300.0)
    from cc_unichat.spend import raise_doc

    refreshed = raise_doc(s5.state, "meta", s5.at, 525.0, "Raise $525 today")
    detail = refreshed["blocks"][1]["options"][0]["detail"]
    assert "$3,500.00" in detail and "$3,625.00" not in detail and "still wait" in detail


def test_review_129658_refresh_stale_cards_never_cold_posts_and_web_skips_republish() -> None:
    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()

    def setup_open_r2(channel: str | None) -> tuple[Story, Raise, Post]:
        st = Story()
        st.at = t0
        st("budget.configured", BUDGET, **(cfg | ({"channel": channel} if channel else {})))
        lane(st, 1)
        st("lane.asked", META, text="refresh card")
        ask = f"ask-{st.state.seq}"
        st("budget.ceiling", BUDGET, ceiling=1000.0, source="auth-1000", day="2026-12-11")
        st("run.alive", st.state[META].run, progress="busy", dollars=600.0)
        st("run.alive", st.state["lane-1"].run, progress="prod", dollars=2900.0)
        st("task", ask, brief="held on rank 2")
        r2 = next(r for r in st.state.live(Raise) if r.key == "2")
        post = next(p for p in st.state.of(Post) if p.about == r2.id)
        assert _raise_detail(r2) == "Waiting runs start now."
        return st, r2, post

    # 1) Published Slack card refreshes in place (1 edit publish).
    s_slack, r2_s, p_s = setup_open_r2("C1")
    s_slack("post.published", p_s.id, ref="https://t.slack.com/archives/C1/p1000000000000099")
    fx_s = s_slack("budget.ceiling", BUDGET, ceiling=300.0, source="auth-300", day="2026-12-11")
    assert "start now" not in _raise_detail(s_slack.state[r2_s.id]).lower()
    assert [e.data["post"] for e in fx_s if e.kind == "publish"] == [p_s.id]
    assert s_slack.state[p_s.id].doc == s_slack.state[r2_s.id].doc

    # 2) Published web/ card updates doc in state with ZERO redundant publish effects.
    s_web, r2_w, p_w = setup_open_r2(None)
    s_web("post.published", p_w.id, ref=f"web/{META}/{p_w.id}")
    fx_w = s_web("budget.ceiling", BUDGET, ceiling=300.0, source="auth-300", day="2026-12-11")
    assert "start now" not in _raise_detail(s_web.state[r2_w.id]).lower()
    assert [e for e in fx_w if e.kind == "publish"] == []
    assert s_web.state[p_w.id].doc == s_web.state[r2_w.id].doc

    # 3) In-flight unpublished Slack card (ref=None, open=True) updates doc in state with ZERO extra cold-post publish.
    s_pend, r2_p, p_p = setup_open_r2("C1")
    assert s_pend.state[p_p.id].ref is None and s_pend.state[p_p.id].open
    fx_p = s_pend("budget.ceiling", BUDGET, ceiling=300.0, source="auth-300", day="2026-12-11")
    assert "start now" not in _raise_detail(s_pend.state[r2_p.id]).lower()
    assert [e for e in fx_p if e.kind == "publish"] == []
    assert s_pend.state[p_p.id].doc == s_pend.state[r2_p.id].doc and s_pend.state[p_p.id].open

    # 4) Failed/rejected unpublished card (ref=None, open=False, returned) NEVER cold-posts or resurrects on refresh.
    s_rej, r2_r, p_r = setup_open_r2("C1")
    s_rej("effect.failed", "9.0", kind="publish", error="SlackRefused('bad')", refused={"post": p_r.id})
    assert s_rej.state[p_r.id].ref is None and not s_rej.state[p_r.id].open and s_rej.state[p_r.id].returned
    fx_r = s_rej("budget.ceiling", BUDGET, ceiling=300.0, source="auth-300", day="2026-12-11")
    assert "start now" not in _raise_detail(s_rej.state[r2_r.id]).lower()
    assert [e for e in fx_r if e.kind == "publish"] == []
    assert not s_rej.state[p_r.id].open and s_rej.state[p_r.id].returned


def test_review_129658_cli_source_records_omitted_from_all_named_decision_views() -> None:
    from cc_unichat import pages, web

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    s = Story()
    s.at = t0
    s("budget.configured", BUDGET, **cfg)
    s("budget.ceiling", BUDGET, ceiling=1300.0, source="owner-card-123", day="2026-12-11")
    override = f"dec-{s.state.seq}.meta"

    assert s.state[override].lane == META and lane_of(s.state, override) == META
    assert web.item_row(s.state, override, s.at) is None
    assert web.href(s.state, override) == ""

    for block in (
        {"kind": "cards", "items": [override]},
        {"kind": "waits", "questions": [override]},
        {"kind": "cards", "prs": [override]},
        {"kind": "tasks", "steps": [{"items": [override]}]},
        {"kind": "change", "change": override},
    ):
        row = pages.rows(s.state, block, s.at, {}, {}, {})
        assert row["items"] == [] and row["decisions"] == [], block

    page_id = f"page-{override}"
    fake_page = pages.Page(id=page_id, wait=None, about=override, lane=META, title="Meta", at=t0, blocks=())
    with_page = s.state.put(fake_page)
    assert pages.withdrawn(with_page, fake_page)
    assert web.item_row(with_page, page_id, s.at) is None
    assert all(row["id"] != page_id for row in pages.listed(with_page, s.at))
    assert page_id not in web.project(with_page, s.at)["pages"]


def test_withdraw_clears_ask_wait_without_dangling_or_stalling() -> None:
    from cc_unichat import reduce
    from cc_unichat.sim.grade import dangling, stalled

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 10, 0, tzinfo=ZoneInfo(la)).timestamp()
    s = Story()
    s.at = t0
    s("budget.configured", BUDGET, **cfg)
    s("lane.asked", META, text="undo dangling check")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state[META].run, outcome="ok", dollars=1400.0)
    s("task", ask, brief="queued")
    r1 = next(r for r in s.state.live(Raise) if r.key == "meta")
    s("decision.answered", r1.id, answer=r1.label)
    r2 = next(r for r in s.state.live(Raise) if r.key == "meta")
    # Put r2 explicitly into ask.wait.until (as settle() does) and verify Undo leaves no dangling ask->r2.
    s.state = s.state.put(Ask(**{**s.state[ask].__dict__, "wait": until(r2.id)}))
    s("decision.undone", r1.id)
    assert not s.state[r2.id].open and s.state[r2.id].closed == "superseded"
    assert dangling(s.state) == [] and stalled(s.state) == []
    # Also verify withdrawing the sole waiter falls back to OWNER without stalling.
    sole = s.state.put(Ask(**{**s.state[ask].__dict__, "wait": until(r1.id)}))
    after, _ = reduce.withdraw(sole, reduce.Event(99, s.at, "budget.ceiling", BUDGET, {}), r1.id, "superseded")
    assert after[ask].wait == OWNER and dangling(after) == [] and stalled(after) == []
