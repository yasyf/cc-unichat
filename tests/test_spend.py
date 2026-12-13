from __future__ import annotations

import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from cc_unichat import judge, run
from cc_unichat.hosts import LOCAL, META, local, queued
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
    story("budget.configured", BUDGET, ceilings=CEILINGS, meta=0.15, zone=NY, caps=10)
    lane(story, 0)
    ask_a = f"ask-{story.state.seq - 1}"
    lane(story, 1)
    ask_b = f"ask-{story.state.seq - 1}"
    first_research = ""
    for n in range(LOCAL - 1):
        ask = ask_a if n < 6 else ask_b
        story("task", ask, brief=f"local {n}", role="research")
        if not first_research:
            first_research = f"run-{story.state.seq}"
    last = f"run-{story.state.seq}"
    assert story.state[last].held is not None
    assert len([r for r in story.state.live(Run) if r.held is None and local(r)]) == LOCAL
    effects = story("run.ended", first_research, outcome="ok")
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
    story("budget.configured", BUDGET, ceilings=CEILINGS, meta=0.15, zone=NY, caps=10)
    lane(story, 1)
    ask_1 = f"ask-{story.state.seq - 1}"
    lane(story, 3)
    ask_3 = f"ask-{story.state.seq - 1}"
    for i in range(LOCAL - 2):
        story("task", ask_1 if i < 6 else ask_3, brief=f"local {i}", role="research")
    assert len([r for r in story.state.live(Run) if r.held is None and local(r)]) == LOCAL
    lane(story, 2)
    assert story.state[f"run-{story.state.seq}"].held is None
    story("task", ask_3, brief="one more", role="research")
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


def test_lane_worker_caps_count_local_and_remote_task_roles_and_exclude_judge() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY, caps=4)
    lane(story, 1)
    assert "judge" in story.kinds(story("say", "ask-2", doc=SAID))
    roles = ("research", "review", "find", "operator")
    started = ["run.start" in story.kinds(story("task", "ask-2", brief=f"local {r}", role=r)) for r in roles]
    assert started == [True, True, True, True]
    for extra_role in ("builder", "rote", "research"):
        effs = story("task", "ask-2", brief=f"over {extra_role}", role=extra_role)
        assert "run.start" not in story.kinds(effs)
    assert story.state.defects == {}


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


def test_run_usage_records_missing_actuals_once_and_does_not_backfill_history(tmp_path: Path) -> None:
    from cc_unichat.log import Log

    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    assert story("run.usage", "run-3", dollars=0.5, tokens={"opus/input": 50}) == []
    assert story.state["run-3"].dollars == 0.0 and story.state["run-3"].tokens == {}

    story("run.ended", "run-3", outcome="lost")
    finished = story.state["run-3"].finished
    assert story("run.usage", "run-3", dollars=0.0, tokens={"opus/input": 0}) == []
    assert story.state["run-3"].dollars == 0.0 and story.state["run-3"].tokens == {}
    assert story("run.usage", "run-3", dollars=1.25, tokens={"opus/input": 100}, model="opus") == []
    got = story.state["run-3"]
    assert not got.open and got.outcome == "lost" and got.finished == finished and got.model == "opus"
    assert got.dollars == pytest.approx(1.25) and got.tokens == {"opus/input": 100}
    assert summary(story.state, 0.0)["ceilings"]["other"] == pytest.approx([1.25, 1.0])

    assert story("run.usage", "run-3", dollars=9.99, tokens={"opus/input": 999}) == []
    assert story.state["run-3"].dollars == pytest.approx(1.25) and story.state["run-3"].tokens == {"opus/input": 100}

    s2 = Story()
    lane(s2, 1)
    s2("run.ended", "run-2", outcome="ok", dollars=1.0, tokens={"opus/input": 100}, session="s-1")
    s2("task", "ask-1", brief="a")
    s2("run.ended", "run-4", outcome="lost")
    s2("run.usage", "run-4", dollars=1.4, tokens={"opus/input": 140}, session="s-1")
    assert s2.state["run-4"].dollars == pytest.approx(0.4) and s2.state["run-4"].tokens == {"opus/input": 40}
    assert s2.state["run-4"].session == "s-1"
    s2("task", "ask-1", brief="b")
    s2("run.ended", "run-7", outcome="ok", dollars=2.0, tokens={"opus/input": 200}, session="s-1")
    assert s2.state["run-7"].dollars == pytest.approx(0.6) and s2.state["run-7"].tokens == {"opus/input": 60}

    log = Log(tmp_path / "hist.db")
    st = State()
    for at, kind, sub, data in (
        (0.0, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-1", "channel": "C1"}),
        (2.0, "run.ended", "run-2", {"outcome": "lost"}),
        (3.0, "run.alive", "run-2", {"dollars": 2.5, "tokens": {"opus/input": 250}}),
        (4.0, "run.ended", "run-2", {"outcome": "lost", "dollars": 3.0, "tokens": {"opus/input": 300}}),
    ):
        st, _ = log.append(st, at, kind, sub, data)
    rebuilt = log.replay(rebuild=True)
    log.db.close()
    assert rebuilt["run-2"].dollars == 0.0 and rebuilt["run-2"].tokens == {}


def test_scoped_runs_on_same_session_add_distinct_spend_and_preserve_scoped_flag() -> None:
    from cc_unichat.spend import late_usage

    story = Story()
    lane(story, 1)
    story("run.ended", "run-2", outcome="ok", dollars=5.0, tokens={"gemini/input": 500}, session="bc-1", scoped=True)
    story("task", "ask-1", brief="second")
    r2 = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("run.ended", r2, outcome="ok", dollars=3.0, tokens={"gemini/input": 300}, session="bc-1", scoped=True)
    assert story.state["run-2"].dollars == pytest.approx(5.0)
    assert story.state[r2].dollars == pytest.approx(3.0)
    assert story.state[r2].tokens == {"gemini/input": 300}
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(8.0)

    story("task", "ask-1", brief="third late")
    r3 = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("run.ended", r3, outcome="stopped")
    finished = story.state[r3].finished
    payload = late_usage(
        story.state[r3],
        {"dollars": 3.0, "tokens": {"gemini/input": 300}, "session": "bc-1", "model": "gemini", "scoped": True},
    )
    assert payload["scoped"] is True
    assert story("run.usage", r3, **payload) == []
    assert story.state[r3].dollars == pytest.approx(3.0)
    assert story.state[r3].tokens == {"gemini/input": 300}
    assert not story.state[r3].open and story.state[r3].finished == finished
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(11.0)
    assert story("run.usage", r3, dollars=9.0, tokens={"gemini/input": 900}, session="bc-1", scoped=True) == []
    assert story.state[r3].dollars == pytest.approx(3.0)


def test_late_no_session_report_already_covered_by_same_agent_cumulative_leaves_five_not_eight() -> None:
    story = Story()
    lane(story, 1)
    story("run.ended", "run-2", outcome="ok")
    story("task", "ask-1", brief="first", role="implement", repo="o/r")
    r1 = next(r.id for r in story.state.live(Run) if r.role == "implement")
    story("run.started", r1, host="cursor:bc-1", stream="/s/1.jsonl", model="gemini")
    story("run.ended", r1, outcome="stopped")
    finished = story.state[r1].finished

    story("task", "ask-1", brief="second", role="implement", repo="o/r")
    r2 = next(r.id for r in story.state.live(Run) if r.role == "implement")
    story("run.started", r2, host="cursor:bc-1", stream="/s/2.jsonl", model="gemini")
    story("run.ended", r2, outcome="ok", dollars=5.0, tokens={"gemini/input": 500}, session="bc-1")
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(5.0)

    # Late no-session $3 for earlier r1 is already covered by r2's same-agent cumulative $5.
    assert story("run.usage", r1, dollars=3.0, tokens={"gemini/input": 300}) == []
    assert not story.state[r1].open and story.state[r1].finished == finished
    assert story.state[r1].dollars == pytest.approx(0.0) and story.state[r1].tokens == {}
    assert story.state[r2].dollars == pytest.approx(5.0)
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(5.0)

    # Repeat $9 must not overwrite once settled.
    assert story("run.usage", r1, dollars=9.0, tokens={"gemini/input": 900}) == []
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(5.0)

    # Contrast: if later r2 was scoped $5 (not agent-cumulative), earlier r1's $3 still adds to $8.
    s2 = Story()
    lane(s2, 1)
    s2("run.ended", "run-2", outcome="ok")
    s2("task", "ask-1", brief="first", role="implement", repo="o/r")
    a1 = next(r.id for r in s2.state.live(Run) if r.role == "implement")
    s2("run.started", a1, host="cursor:bc-2", stream="/s/1.jsonl", model="gemini")
    s2("run.ended", a1, outcome="stopped")
    s2("task", "ask-1", brief="second", role="implement", repo="o/r")
    a2 = next(r.id for r in s2.state.live(Run) if r.role == "implement")
    s2("run.started", a2, host="cursor:bc-2", stream="/s/2.jsonl", model="gemini")
    s2("run.ended", a2, outcome="ok", dollars=5.0, tokens={"gemini/input": 500}, session="bc-2", scoped=True)
    s2("run.usage", a1, dollars=3.0, tokens={"gemini/input": 300})
    assert s2.state[a1].dollars == pytest.approx(3.0) and s2.state[a2].dollars == pytest.approx(5.0)
    assert summary(s2.state, 0.0)["dollars"] == pytest.approx(8.0)


def test_never_subtracts_later_runs_from_earlier_reports_goes_negative_or_overwrites_on_repeat() -> None:
    # Earlier run reports cumulative $5 after middle/later scoped $4 and earlier cumulative $2 -> $2 + $3 + $4 = $9.
    story = Story()
    lane(story, 1)
    story("run.ended", "run-2", outcome="ok", dollars=2.0, tokens={"opus/input": 200}, session="s-1")
    story("task", "ask-1", brief="mid")
    mid = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("run.ended", mid, outcome="lost")
    story("task", "ask-1", brief="later")
    later = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("run.ended", later, outcome="ok", dollars=4.0, tokens={"opus/input": 400}, session="s-1", scoped=True)

    story("run.usage", mid, dollars=5.0, tokens={"opus/input": 500}, session="s-1")
    assert story.state[mid].dollars == pytest.approx(3.0) and story.state[mid].tokens == {"opus/input": 300}
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(9.0)
    story("run.usage", mid, dollars=9.0, tokens={"opus/input": 900}, session="s-1")
    assert story.state[mid].dollars == pytest.approx(3.0)

    # Earlier $3 after later cumulative $5 with session: never goes negative (-$2) and repeat $9 never overwrites.
    s2 = Story()
    lane(s2, 1)
    s2("run.ended", "run-2", outcome="lost")
    s2("task", "ask-1", brief="later")
    r_later = next(r.id for r in s2.state.live(Run) if r.role == "builder")
    s2("run.ended", r_later, outcome="ok", dollars=5.0, tokens={"opus/input": 500}, session="s-2")
    s2("run.usage", "run-2", dollars=3.0, tokens={"opus/input": 300}, session="s-2")
    assert s2.state["run-2"].dollars == pytest.approx(0.0) and s2.state["run-2"].tokens == {}
    assert summary(s2.state, 0.0)["dollars"] == pytest.approx(5.0)
    s2("run.usage", "run-2", dollars=9.0, tokens={"opus/input": 900}, session="s-2")
    assert s2.state["run-2"].dollars == pytest.approx(0.0)
    assert summary(s2.state, 0.0)["dollars"] == pytest.approx(5.0)

    # Decreased cumulative on later run ($5 then $3) clamps at $0 and repeat $9 never overwrites.
    s3 = Story()
    lane(s3, 1)
    s3("run.ended", "run-2", outcome="ok", dollars=5.0, tokens={"opus/input": 500}, session="s-3")
    s3("task", "ask-1", brief="second")
    r_dec = next(r.id for r in s3.state.live(Run) if r.role == "builder")
    s3("run.ended", r_dec, outcome="lost")
    s3("run.usage", r_dec, dollars=3.0, tokens={"opus/input": 300}, session="s-3")
    assert s3.state[r_dec].dollars == pytest.approx(0.0) and s3.state[r_dec].tokens == {"opus/input": 0}
    s3("run.usage", r_dec, dollars=9.0, tokens={"opus/input": 900}, session="s-3")
    assert s3.state[r_dec].dollars == pytest.approx(0.0)
    assert summary(s3.state, 0.0)["dollars"] == pytest.approx(5.0)


def test_lost_run_with_heartbeat_replaces_to_late_total_and_blocks_repeat() -> None:
    story = Story()
    lane(story, 1)
    story("run.started", "run-2", host="local", stream="/s/2.jsonl", pid=7)
    story("run.alive", "run-2", offset=10, progress="working", dollars=1.0, tokens={"opus/input": 100})
    story.at = story.state["run-2"].wait.deadline
    story("deadline.fired", "run-2", deadline=story.at)
    story("run.alive", "run-2", progress="still working")
    while story.state["run-2"].open:
        story.at = story.state["run-2"].wait.deadline
        story("deadline.fired", "run-2", deadline=story.at)
    assert not story.state["run-2"].open and story.state["run-2"].outcome == "lost"
    assert story.state["run-2"].dollars == pytest.approx(1.0)
    finished = story.state["run-2"].finished

    assert story("run.usage", "run-2", dollars=3.0, tokens={"opus/input": 300}, model="opus") == []
    got = story.state["run-2"]
    assert not got.open and got.outcome == "lost" and got.finished == finished
    assert got.dollars == pytest.approx(3.0) and got.tokens == {"opus/input": 300}
    assert summary(story.state, story.at)["dollars"] == pytest.approx(3.0)

    # Repeat $9 must not overwrite settled total.
    assert story("run.usage", "run-2", dollars=9.0, tokens={"opus/input": 900}) == []
    assert story.state["run-2"].dollars == pytest.approx(3.0)

    # Heartbeat ($1) on Cursor agent later covered by cumulative $5 ($4 delta) stays at total $5 when late $3 arrives.
    s2 = Story()
    lane(s2, 1)
    s2("run.ended", "run-2", outcome="ok")
    s2("task", "ask-1", brief="first", role="implement", repo="o/r")
    r1 = next(r.id for r in s2.state.live(Run) if r.role == "implement")
    s2("run.started", r1, host="cursor:bc-hb", stream="/s/1.jsonl")
    s2("run.alive", r1, offset=1, dollars=1.0, tokens={"gemini/input": 100})
    s2("run.ended", r1, outcome="lost")
    s2("task", "ask-1", brief="second", role="implement", repo="o/r")
    r2 = next(r.id for r in s2.state.live(Run) if r.role == "implement")
    s2("run.started", r2, host="cursor:bc-hb", stream="/s/2.jsonl")
    s2("run.ended", r2, outcome="ok", dollars=5.0, tokens={"gemini/input": 500}, session="bc-hb")
    assert s2.state[r1].dollars == pytest.approx(1.0) and s2.state[r2].dollars == pytest.approx(4.0)
    s2("run.usage", r1, dollars=3.0, tokens={"gemini/input": 300})
    assert s2.state[r1].dollars == pytest.approx(1.0) and s2.state[r2].dollars == pytest.approx(4.0)
    assert summary(s2.state, 0.0)["dollars"] == pytest.approx(5.0)
    s2("run.usage", r1, dollars=9.0, tokens={"gemini/input": 900})
    assert summary(s2.state, 0.0)["dollars"] == pytest.approx(5.0)


def test_dollars_only_cumulative_subtracts_earlier_runs_without_negative_tokens() -> None:
    story = Story()
    lane(story, 1)
    story("run.ended", "run-2", outcome="ok", dollars=5.0, session="s-usd")
    story("task", "ask-1", brief="second")
    r2 = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("run.ended", r2, outcome="ok", dollars=8.0, session="s-usd")
    assert story.state["run-2"].dollars == pytest.approx(5.0)
    assert story.state[r2].dollars == pytest.approx(3.0) and story.state[r2].tokens == {}
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(8.0)

    # Late dollars-only usage with explicit empty tokens={} also subtracts earlier tokens-bearing run safely.
    s2 = Story()
    lane(s2, 1)
    s2("run.ended", "run-2", outcome="ok", dollars=5.0, tokens={"opus/input": 500}, session="s-mix")
    s2("task", "ask-1", brief="late")
    rl = next(r.id for r in s2.state.live(Run) if r.role == "builder")
    s2("run.ended", rl, outcome="lost")
    s2("run.usage", rl, dollars=8.0, tokens={}, session="s-mix")
    assert s2.state[rl].dollars == pytest.approx(3.0) and s2.state[rl].tokens == {}
    assert summary(s2.state, 0.0)["dollars"] == pytest.approx(8.0)


def test_late_usage_is_upgrade_and_replay_safe_with_pre_upgrade_saved_state(tmp_path: Path) -> None:
    import json

    from cc_unichat.log import Log, schema

    db = tmp_path / "upgrade.db"
    log = Log(db)
    st = State()
    st, _ = log.append(st, 0.0, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
    st, _ = log.append(st, 1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-1", "channel": "C1"})
    st, _ = log.append(st, 2.0, "run.ended", "run-2", {"outcome": "ok"})
    st, _ = log.append(st, 3.0, "task", "ask-1", {"brief": "first", "role": "implement", "repo": "o/r"})
    r1 = next(r.id for r in st.live(Run) if r.role == "implement")
    st, _ = log.append(st, 4.0, "run.started", r1, {"host": "cursor:bc-up", "stream": "/s/1.jsonl"})
    st, _ = log.append(st, 5.0, "run.ended", r1, {"outcome": "stopped"})
    st, _ = log.append(st, 6.0, "task", "ask-1", {"brief": "second", "role": "implement", "repo": "o/r"})
    r2 = next(r.id for r in st.live(Run) if r.role == "implement")
    st, _ = log.append(st, 7.0, "run.started", r2, {"host": "cursor:bc-up", "stream": "/s/2.jsonl"})
    st, _ = log.append(st, 8.0, "run.ended", r2, {"outcome": "ok", "dollars": 5.0, "session": "bc-up"})
    st, _ = log.append(st, 9.0, "task", "ask-1", {"brief": "hb", "role": "operator"})
    r3 = next(r.id for r in st.live(Run) if r.role == "operator")
    st, _ = log.append(st, 10.0, "run.started", r3, {"host": "local", "stream": "/s/3.jsonl", "pid": 9})
    st, _ = log.append(st, 11.0, "run.alive", r3, {"offset": 1, "dollars": 1.0, "tokens": {"opus/input": 100}})

    # Simulate a pre-upgrade saved state: strip Run.usage from saved schema and saved Run rows.
    old_schema = schema()
    old_schema["Run"].pop("usage", None)
    log.db.execute("update state set value = ? where key = 'schema'", (json.dumps(old_schema, sort_keys=True),))
    for rid, raw in log.db.execute("select id, data from subjects where kind = 'Run'").fetchall():
        d = json.loads(raw)
        d.pop("usage", None)
        log.db.execute("update subjects set data = ? where id = ?", (json.dumps(d), rid))
    log.db.close()

    upgraded = Log(db)
    try:
        st = upgraded.replay(rebuild=False)
        assert st[r1].usage is None and st[r2].usage is None and st[r3].usage is None
        # Pre-upgrade closed paid r2 ($5) cannot be overwritten on repeat and still covers r1's late no-session $3.
        st, _ = upgraded.append(st, 12.0, "run.usage", r2, {"dollars": 9.0, "session": "bc-up"})
        assert st[r2].dollars == pytest.approx(5.0)
        st, _ = upgraded.append(st, 13.0, "run.usage", r1, {"dollars": 3.0})
        assert st[r1].dollars == pytest.approx(0.0) and st[r2].dollars == pytest.approx(5.0)
        st, _ = upgraded.append(st, 14.0, "run.usage", r1, {"dollars": 9.0})
        assert st[r1].dollars == pytest.approx(0.0) and st[r2].dollars == pytest.approx(5.0)
        # Pre-upgrade open heartbeat r3 ($1) closes lost, then accepts late total $3 once, then blocks repeat $9.
        st, _ = upgraded.append(st, 15.0, "run.ended", r3, {"outcome": "lost"})
        assert st[r3].dollars == pytest.approx(1.0) and st[r3].usage == "partial"
        st, _ = upgraded.append(st, 16.0, "run.usage", r3, {"dollars": 3.0, "tokens": {"opus/input": 300}})
        assert st[r3].dollars == pytest.approx(3.0)
        st, _ = upgraded.append(st, 17.0, "run.usage", r3, {"dollars": 9.0, "tokens": {"opus/input": 900}})
        assert st[r3].dollars == pytest.approx(3.0)
        rebuilt = upgraded.replay(rebuild=True)
        assert rebuilt[r1].dollars == pytest.approx(0.0)
        assert rebuilt[r2].dollars == pytest.approx(5.0)
        assert rebuilt[r3].dollars == pytest.approx(3.0)
    finally:
        upgraded.db.close()


def test_late_usage_randomized_fuzz_invariants_and_replay_parity(tmp_path: Path) -> None:
    import random

    from cc_unichat.log import Log

    for seed in range(50):
        rng = random.Random(seed)
        log = Log(tmp_path / f"fuzz-{seed}.db")
        st = State()
        at = 0.0
        st, _ = log.append(st, at, "owner.said", "C1/1.0", {"text": "fuzz", "channel": "C1"})
        at += 1.0
        st, _ = log.append(st, at, "judge.answered", "ask-1", {"question": "route", "lane": "lane-1", "channel": "C1"})
        at += 1.0
        st, _ = log.append(st, at, "run.ended", "run-2", {"outcome": "ok"})

        runs: list[tuple[str, str, bool, float, float]] = []
        session_totals: dict[str, float] = defaultdict(float)
        all_scoped_only: dict[str, bool] = {}
        all_cum_only: dict[str, bool] = {}
        scoped_expected: dict[str, float] = defaultdict(float)
        cum_max: dict[str, float] = defaultdict(float)

        for i in range(6):
            sid = rng.choice(["bc-a", "bc-b"])
            at += 1.0
            st, _ = log.append(st, at, "task", "ask-1", {"brief": f"w{i}", "role": "implement", "repo": "o/r"})
            rid = max((r.id for r in st.live(Run) if r.role == "implement"), key=lambda x: int(x.split("-")[1]))
            at += 1.0
            st, _ = log.append(st, at, "run.started", rid, {"host": f"cursor:{sid}", "stream": f"/s/{i}.jsonl"})
            is_scoped = rng.choice([True, False])
            all_scoped_only[sid] = all_scoped_only.get(sid, True) and is_scoped
            all_cum_only[sid] = all_cum_only.get(sid, True) and not is_scoped
            own = round(rng.uniform(1.0, 5.0), 2)
            session_totals[sid] = round(session_totals[sid] + own, 2)
            cum_total = session_totals[sid]
            if rng.random() < 0.4:
                hb = round(rng.uniform(0.2, own), 2)
                at += 1.0
                st, _ = log.append(
                    st, at, "run.alive", rid, {"offset": 1, "dollars": hb, "tokens": {"m/in": int(round(hb * 100))}}
                )
            runs.append((rid, sid, is_scoped, own, cum_total))
            if rng.random() < 0.5:
                at += 1.0
                st, _ = log.append(st, at, "run.ended", rid, {"outcome": "lost"})
            else:
                usd = own if is_scoped else cum_total
                data: dict[str, object] = {"outcome": "ok", "dollars": usd, "session": sid}
                if rng.random() < 0.7:
                    data["tokens"] = {"m/in": int(round(usd * 100))}
                if is_scoped:
                    data["scoped"] = True
                    scoped_expected[sid] += own
                else:
                    cum_max[sid] = max(cum_max[sid], usd)
                at += 1.0
                st, _ = log.append(st, at, "run.ended", rid, data)

        # Deliver late usage in shuffled order, then repeats at $99.
        order = list(runs)
        rng.shuffle(order)
        for rid, sid, is_scoped, own, cum_total in order:
            if not st[rid].open and st[rid].usage not in ("scoped", "cumulative"):
                usd = own if is_scoped else cum_total
                data = {"dollars": usd}
                if rng.random() < 0.6:
                    data["session"] = sid
                if rng.random() < 0.7:
                    data["tokens"] = {"m/in": int(round(usd * 100))}
                if is_scoped:
                    data["scoped"] = True
                    scoped_expected[sid] += own
                else:
                    cum_max[sid] = max(cum_max[sid], usd)
                finished_before, outcome_before = st[rid].finished, st[rid].outcome
                at += 1.0
                st, _ = log.append(st, at, "run.usage", rid, data)
                assert not st[rid].open
                assert st[rid].finished == finished_before and st[rid].outcome == outcome_before

        snap_after_first = {rid: (st[rid].dollars, dict(st[rid].tokens)) for rid, *_ in runs}
        for rid, sid, is_scoped, _, _ in runs:
            at += 1.0
            st, _ = log.append(
                st,
                at,
                "run.usage",
                rid,
                {"dollars": 99.0, "tokens": {"m/in": 9900}, "session": sid, "scoped": is_scoped},
            )
            assert st[rid].dollars == pytest.approx(snap_after_first[rid][0])
            assert dict(st[rid].tokens) == snap_after_first[rid][1]

        for rid, *_ in runs:
            assert st[rid].dollars >= 0.0
            assert all(v >= 0 for v in st[rid].tokens.values())

        for sid in ("bc-a", "bc-b"):
            total = sum(st[rid].dollars for rid, s, *_ in runs if s == sid)
            if all_scoped_only.get(sid):
                assert total == pytest.approx(scoped_expected[sid])
            elif all_cum_only.get(sid) and cum_max.get(sid, 0.0) > 0:
                assert total == pytest.approx(cum_max[sid])

        rebuilt = log.replay(rebuild=True)
        for rid, *_ in runs:
            assert rebuilt[rid].dollars == pytest.approx(st[rid].dollars)
            assert dict(rebuilt[rid].tokens) == dict(st[rid].tokens)
            assert rebuilt[rid].usage == st[rid].usage
        log.db.close()


def test_lost_run_late_cumulative_does_not_double_charge_open_resumer_heartbeat(tmp_path: Path) -> None:
    import json
    from dataclasses import replace

    from cc_unichat.log import Log, schema

    # codex119553 C1: lost A ($0.30 hb) + open resumer B ($0.50 hb) + A late cumulative $1.40 -> $1.40 (not $1.90).
    story = Story()
    lane(story, 1)
    story("run.ended", "run-2", outcome="ok")
    story("task", "ask-1", brief="a", role="implement", repo="o/r")
    a = next(r.id for r in story.state.live(Run) if r.role == "implement")
    story("run.started", a, host="cursor:bc-c1", stream="/s/1.jsonl")
    story("run.alive", a, offset=1, dollars=0.3, tokens={"gemini/input": 30})
    story("run.ended", a, outcome="lost")
    finished_a = story.state[a].finished

    story("task", "ask-1", brief="b", role="implement", repo="o/r")
    b = next(r.id for r in story.state.live(Run) if r.role == "implement")
    story("run.started", b, host="cursor:bc-c1", stream="/s/2.jsonl")
    story("run.alive", b, offset=1, dollars=0.5, tokens={"gemini/input": 50})
    assert story.state[b].open

    assert story("run.usage", a, dollars=1.4, tokens={"gemini/input": 140}, session="bc-c1") == []
    assert not story.state[a].open and story.state[a].outcome == "lost" and story.state[a].finished == finished_a
    assert story.state[a].dollars == pytest.approx(0.9) and story.state[a].tokens == {"gemini/input": 90}
    assert story.state[b].open and story.state[b].dollars == pytest.approx(0.5)
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(1.4)

    # Repeat $9.00 report on settled A changes nothing; B later ending at cumulative $2.00 reconciles cleanly.
    assert story("run.usage", a, dollars=9.0, tokens={"gemini/input": 900}, session="bc-c1") == []
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(1.4)
    story("run.ended", b, outcome="ok", dollars=2.0, tokens={"gemini/input": 200}, session="bc-c1")
    assert story.state[b].dollars == pytest.approx(1.1) and story.state[b].tokens == {"gemini/input": 110}
    assert summary(story.state, 0.0)["dollars"] == pytest.approx(2.0)

    # Same C1 accounting when open B carries session on state or via run.alive, and clamping when report < B's hb.
    for via_alive, report, want_a, want_tot in ((False, 1.4, 0.9, 1.4), (True, 1.4, 0.9, 1.4), (True, 0.4, 0.0, 0.5)):
        s2 = Story()
        lane(s2, 1)
        s2("run.alive", "run-2", offset=1, dollars=0.3, tokens={"opus/input": 30})
        s2("run.ended", "run-2", outcome="lost")
        s2("task", "ask-1", brief="resumer")
        rb = next(r.id for r in s2.state.live(Run) if r.role == "builder")
        if via_alive:
            s2("run.alive", rb, offset=1, dollars=0.5, tokens={"opus/input": 50}, session="s-c1")
        else:
            s2.state = s2.state.put(replace(s2.state[rb], session="s-c1"))
            s2("run.alive", rb, offset=1, dollars=0.5, tokens={"opus/input": 50})
        s2("run.usage", "run-2", dollars=report, tokens={"opus/input": int(round(report * 100))}, session="s-c1")
        assert s2.state["run-2"].dollars == pytest.approx(want_a)
        assert s2.state[rb].dollars == pytest.approx(0.5)
        assert summary(s2.state, 0.0)["dollars"] == pytest.approx(want_tot)

    # Contrast: late SCOPED $1.40 on A while B is open with $0.50 adds A's own $1.40 -> $1.90.
    s3 = Story()
    lane(s3, 1)
    s3("run.ended", "run-2", outcome="ok")
    s3("task", "ask-1", brief="a", role="implement", repo="o/r")
    sa = next(r.id for r in s3.state.live(Run) if r.role == "implement")
    s3("run.started", sa, host="cursor:bc-sc", stream="/s/1.jsonl")
    s3("run.alive", sa, offset=1, dollars=0.3, tokens={"gemini/input": 30})
    s3("run.ended", sa, outcome="lost")
    s3("task", "ask-1", brief="b", role="implement", repo="o/r")
    sb = next(r.id for r in s3.state.live(Run) if r.role == "implement")
    s3("run.started", sb, host="cursor:bc-sc", stream="/s/2.jsonl")
    s3("run.alive", sb, offset=1, dollars=0.5, tokens={"gemini/input": 50})
    s3("run.usage", sa, dollars=1.4, tokens={"gemini/input": 140}, session="bc-sc", scoped=True)
    assert s3.state[sa].dollars == pytest.approx(1.4) and s3.state[sb].dollars == pytest.approx(0.5)
    assert summary(s3.state, 0.0)["dollars"] == pytest.approx(1.9)

    # Three-run chain with later cumulative R2 ($1.00) plus open resumer R3 ($0.50): late R1 cumulative $2.00 -> $2.00.
    s4 = Story()
    lane(s4, 1)
    s4("run.ended", "run-2", outcome="ok")
    s4("task", "ask-1", brief="r1", role="implement", repo="o/r")
    r1 = next(r.id for r in s4.state.live(Run) if r.role == "implement")
    s4("run.started", r1, host="cursor:bc-3", stream="/s/1.jsonl")
    s4("run.alive", r1, offset=1, dollars=0.3, tokens={"gemini/input": 30})
    s4("run.ended", r1, outcome="lost")
    s4("task", "ask-1", brief="r2", role="implement", repo="o/r")
    r2 = next(r.id for r in s4.state.live(Run) if r.role == "implement")
    s4("run.started", r2, host="cursor:bc-3", stream="/s/2.jsonl")
    s4("run.ended", r2, outcome="ok", dollars=1.0, tokens={"gemini/input": 100}, session="bc-3")
    s4("task", "ask-1", brief="r3", role="implement", repo="o/r")
    r3 = next(r.id for r in s4.state.live(Run) if r.role == "implement")
    s4("run.started", r3, host="cursor:bc-3", stream="/s/3.jsonl")
    s4("run.alive", r3, offset=1, dollars=0.5, tokens={"gemini/input": 50})
    s4("run.usage", r1, dollars=2.0, tokens={"gemini/input": 200}, session="bc-3")
    assert s4.state[r1].dollars == pytest.approx(0.8) and s4.state[r2].dollars == pytest.approx(0.7)
    assert s4.state[r3].dollars == pytest.approx(0.5)
    assert summary(s4.state, 0.0)["dollars"] == pytest.approx(2.0)

    # Pre-upgrade saved state with open resumer heartbeat (usage=None) + SQLite replay parity.
    db = tmp_path / "c1-upgrade.db"
    log = Log(db)
    st = State()
    st, _ = log.append(st, 0.0, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
    st, _ = log.append(st, 1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-1", "channel": "C1"})
    st, _ = log.append(st, 2.0, "run.ended", "run-2", {"outcome": "ok"})
    st, _ = log.append(st, 3.0, "task", "ask-1", {"brief": "a", "role": "implement", "repo": "o/r"})
    ua = next(r.id for r in st.live(Run) if r.role == "implement")
    st, _ = log.append(st, 4.0, "run.started", ua, {"host": "cursor:bc-up-c1", "stream": "/s/1.jsonl"})
    st, _ = log.append(st, 5.0, "run.alive", ua, {"offset": 1, "dollars": 0.3, "tokens": {"gemini/input": 30}})
    st, _ = log.append(st, 6.0, "run.ended", ua, {"outcome": "lost"})
    st, _ = log.append(st, 7.0, "task", "ask-1", {"brief": "b", "role": "implement", "repo": "o/r"})
    ub = next(r.id for r in st.live(Run) if r.role == "implement")
    st, _ = log.append(st, 8.0, "run.started", ub, {"host": "cursor:bc-up-c1", "stream": "/s/2.jsonl"})
    st, _ = log.append(st, 9.0, "run.alive", ub, {"offset": 1, "dollars": 0.5, "tokens": {"gemini/input": 50}})
    old_schema = schema()
    old_schema["Run"].pop("usage", None)
    log.db.execute("update state set value = ? where key = 'schema'", (json.dumps(old_schema, sort_keys=True),))
    for rid, raw in log.db.execute("select id, data from subjects where kind = 'Run'").fetchall():
        d = json.loads(raw)
        if rid == ub:
            d.pop("usage", None)
            log.db.execute("update subjects set data = ? where id = ?", (json.dumps(d), rid))
    log.db.close()

    upgraded = Log(db)
    try:
        st = upgraded.replay(rebuild=False)
        assert st[ub].open and st[ub].usage is None and st[ub].dollars == pytest.approx(0.5)
        st, _ = upgraded.append(st, 10.0, "run.usage", ua, {"dollars": 1.4, "tokens": {"gemini/input": 140}})
        assert st[ua].dollars == pytest.approx(0.9) and st[ub].dollars == pytest.approx(0.5)
        assert summary(st, 10.0)["dollars"] == pytest.approx(1.4)
        rebuilt = upgraded.replay(rebuild=True)
        assert rebuilt[ua].dollars == pytest.approx(0.9) and rebuilt[ub].dollars == pytest.approx(0.5)
        assert summary(rebuilt, 10.0)["dollars"] == pytest.approx(1.4)
    finally:
        upgraded.db.close()


@pytest.mark.anyio
async def test_resumed_run_records_delta_in_new_event_and_stored_row_without_double_subtraction(
    tmp_path: Path,
) -> None:
    from cc_unichat import spend
    from cc_unichat.daemon import Daemon
    from cc_unichat.log import Log

    # Reproduce seq 144804: resumed run reports $0.882 cumulative after $0.680 on same session.
    db = tmp_path / "seq-144804.db"
    watched: list[tuple[str, str, dict[str, object]]] = []
    now = [1000.0]

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    execs = dict.fromkeys(("judge", "react", "loader", "title", "run.start", "run.follow", "run.check"), noop)
    daemon = Daemon(Log(db), execs, now=lambda: now[0])
    daemon.watchers.append(lambda _b, _a, ev: watched.append((ev.kind, ev.subject, dict(ev.data))))
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "turn 1", "channel": "C1"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
        r1 = daemon.state["lane-a"].run
        assert r1 is not None
        t1 = {"opus/input": 6800, "opus/output": 680}
        daemon.submit("run.ended", r1, {"outcome": "ok", "dollars": 0.680, "tokens": t1, "session": "s-144804"})

        now[0] = 1010.0
        daemon.submit("owner.said", "C1/2.0", {"text": "turn 2", "channel": "C1"})
        daemon.submit(
            "judge.answered", f"ask-{daemon.state.seq}", {"question": "route", "lane": "lane-a", "channel": "C1"}
        )
        r2 = daemon.state["lane-a"].run
        assert r2 is not None and r2 != r1
        t2 = {"opus/input": 8820, "opus/output": 882}
        daemon.submit("run.ended", r2, {"outcome": "ok", "dollars": 0.882, "tokens": t2, "session": "s-144804"})

        ev2 = next(e for e in daemon.log.events() if e.kind == "run.ended" and e.subject == r2)
        assert ev2.data["dollars"] == pytest.approx(0.202)
        assert ev2.data["tokens"] == {"opus/input": 2020, "opus/output": 202}
        assert ev2.data["cumulative"] == {"dollars": 0.882, "tokens": t2}
        assert daemon.state[r2].dollars == pytest.approx(0.202)
        assert daemon.state[r2].tokens == {"opus/input": 2020, "opus/output": 202}
        assert daemon.state[r2].usage == "cumulative"
        assert summary(daemon.state, now[0])["dollars"] == pytest.approx(0.882)
        # Watcher received the normalized delta event too, and usage_event is idempotent.
        w_ev2 = next(d for k, s, d in watched if k == "run.ended" and s == r2)
        assert w_ev2["dollars"] == pytest.approx(0.202) and w_ev2["cumulative"] == {"dollars": 0.882, "tokens": t2}
        assert spend.usage_event(daemon.state, "run.ended", r2, ev2.data) == ev2.data
        assert {"cumulative", "reported"} <= run.DROP

        # A third resumed turn at $1.000 cumulative records $0.118 in both event and stored row.
        now[0] = 1020.0
        daemon.submit("owner.said", "C1/3.0", {"text": "turn 3", "channel": "C1"})
        daemon.submit(
            "judge.answered", f"ask-{daemon.state.seq}", {"question": "route", "lane": "lane-a", "channel": "C1"}
        )
        r3 = daemon.state["lane-a"].run
        assert r3 is not None
        t3 = {"opus/input": 10000, "opus/output": 1000}
        daemon.submit("run.ended", r3, {"outcome": "ok", "dollars": 1.000, "tokens": t3, "session": "s-144804"})
        ev3 = next(e for e in daemon.log.events() if e.kind == "run.ended" and e.subject == r3)
        assert ev3.data["dollars"] == pytest.approx(0.118)
        assert ev3.data["tokens"] == {"opus/input": 1180, "opus/output": 118}
        assert ev3.data["cumulative"] == {"dollars": 1.000, "tokens": t3}
        assert daemon.state[r3].dollars == pytest.approx(0.118) and daemon.state[r3].usage == "cumulative"

        ended_evs = [e for e in daemon.log.events() if e.kind == "run.ended" and e.subject in (r1, r2, r3)]
        assert sum(e.data["dollars"] for e in ended_evs) == pytest.approx(1.000)
        assert summary(daemon.state, now[0])["dollars"] == pytest.approx(1.000)
    finally:
        from tests.test_daemon import settle

        await settle(daemon)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    for rebuild in (False, True):
        replayed = Log(db)
        try:
            st = replayed.replay(rebuild=rebuild)
            assert st[r1].dollars == pytest.approx(0.680) and st[r1].usage == "cumulative"
            assert st[r2].dollars == pytest.approx(0.202) and st[r2].usage == "cumulative"
            assert st[r2].tokens == {"opus/input": 2020, "opus/output": 202}
            assert st[r3].dollars == pytest.approx(0.118) and st[r3].usage == "cumulative"
            assert summary(st, now[0])["dollars"] == pytest.approx(1.000)
        finally:
            replayed.db.close()


def test_old_cumulative_log_replays_cleanly_and_mixes_with_new_normalized_events(tmp_path: Path) -> None:
    import json
    import sqlite3

    from cc_unichat.log import Log

    db = tmp_path / "old-and-new.db"
    Log(db).db.close()
    # Raw pre-patch log: run-2 ended $0.680, run-5 resumed ended with raw cumulative $0.882 (no cumulative key).
    rows = [
        (1, 1.0, "owner.said", "C1/1.0", json.dumps({"text": "t1", "channel": "C1"})),
        (2, 2.0, "judge.answered", "ask-1", json.dumps({"question": "route", "lane": "lane-a", "channel": "C1"})),
        (
            3,
            3.0,
            "run.ended",
            "run-2",
            json.dumps({"outcome": "ok", "dollars": 0.680, "tokens": {"opus/input": 6800}, "session": "s-old"}),
        ),
        (4, 4.0, "owner.said", "C1/2.0", json.dumps({"text": "t2", "channel": "C1"})),
        (5, 5.0, "judge.answered", "ask-4", json.dumps({"question": "route", "lane": "lane-a", "channel": "C1"})),
        (
            6,
            6.0,
            "run.ended",
            "run-5",
            json.dumps({"outcome": "ok", "dollars": 0.882, "tokens": {"opus/input": 8820}, "session": "s-old"}),
        ),
        (7, 7.0, "task", "ask-4", json.dumps({"brief": "closed-no-usage"})),
        (8, 8.0, "run.ended", "run-7", json.dumps({"outcome": "lost"})),
        (9, 9.0, "run.ended", "run-7", json.dumps({"outcome": "lost", "dollars": 4.0, "tokens": {"opus/input": 400}})),
    ]
    with sqlite3.connect(db) as conn:
        conn.executemany("insert into events values (?,?,?,?,?)", rows)

    log = Log(db)
    try:
        st = log.replay(rebuild=True)
        assert st["run-2"].dollars == pytest.approx(0.680) and st["run-2"].usage == "cumulative"
        assert st["run-5"].dollars == pytest.approx(0.202) and st["run-5"].tokens == {"opus/input": 2020}
        assert st["run-5"].usage == "cumulative"
        # No inferred history for closed run-7 and historical seq 6 stays untouched on disk.
        assert st["run-7"].dollars == 0.0 and st["run-7"].tokens == {}
        old_ev = next(e for e in log.events() if e.seq == 6)
        assert old_ev.data["dollars"] == 0.882 and "cumulative" not in old_ev.data

        # Append a new resumed turn ($1.000 raw cumulative) after the historical log.
        st, _ = log.append(st, 10.0, "owner.said", "C1/3.0", {"text": "t3", "channel": "C1"})
        st, _ = log.append(st, 11.0, "judge.answered", f"ask-{st.seq}", {"question": "route", "lane": "lane-a"})
        r3 = st["lane-a"].run
        assert r3 is not None
        st, _ = log.append(
            st,
            12.0,
            "run.ended",
            r3,
            {"outcome": "ok", "dollars": 1.000, "tokens": {"opus/input": 10000}, "session": "s-old"},
        )
        new_ev = next(e for e in log.events() if e.kind == "run.ended" and e.subject == r3)
        assert new_ev.data["dollars"] == pytest.approx(0.118)
        assert new_ev.data["tokens"] == {"opus/input": 1180}
        assert new_ev.data["cumulative"] == {"dollars": 1.000, "tokens": {"opus/input": 10000}}
        assert st[r3].dollars == pytest.approx(0.118) and st[r3].usage == "cumulative"

        rebuilt = log.replay(rebuild=True)
        assert rebuilt["run-2"].dollars == pytest.approx(0.680)
        assert rebuilt["run-5"].dollars == pytest.approx(0.202)
        assert rebuilt[r3].dollars == pytest.approx(0.118)
        assert rebuilt["run-7"].dollars == 0.0
        assert summary(rebuilt, 12.0)["dollars"] == pytest.approx(1.000)
    finally:
        log.db.close()


@pytest.mark.anyio
async def test_resumed_late_scoped_covered_c1_and_partial_fields_match_events_and_rows(tmp_path: Path) -> None:
    from cc_unichat.daemon import Daemon
    from cc_unichat.log import Log

    # 1. Retained cumulative evidence on run-c ($0.202 delta from $0.882) still covers middle run-b's late receipts
    #    (both cumulative $0.750 and scoped $0.150) and blocks repeat $9.00 on replay.
    for is_scoped, late_usd, late_tok, ev_key, want_usage in (
        (False, 0.750, {"opus/input": 7500}, "cumulative", "cumulative"),
        (True, 0.150, {"opus/input": 1500}, "reported", "scoped"),
    ):
        db = tmp_path / f"covered-{want_usage}.db"
        log = Log(db)
        try:
            st = State()
            st, _ = log.append(st, 0.0, "owner.said", "C1/1.0", {"text": "w", "channel": "C1"})
            st, _ = log.append(st, 1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-1"})
            st, _ = log.append(
                st,
                2.0,
                "run.ended",
                "run-2",
                {"outcome": "ok", "dollars": 0.680, "tokens": {"opus/input": 6800}, "session": "s-cov"},
            )
            st, _ = log.append(st, 3.0, "task", "ask-1", {"brief": "mid"})
            mid = next(r.id for r in st.live(Run) if r.role == "builder")
            st, _ = log.append(st, 4.0, "run.ended", mid, {"outcome": "lost"})
            st, _ = log.append(st, 5.0, "task", "ask-1", {"brief": "later"})
            later = next(r.id for r in st.live(Run) if r.role == "builder")
            st, _ = log.append(
                st,
                6.0,
                "run.ended",
                later,
                {"outcome": "ok", "dollars": 0.882, "tokens": {"opus/input": 8820}, "session": "s-cov"},
            )
            assert st[later].dollars == pytest.approx(0.202) and st[later].usage == "cumulative"

            payload: dict[str, object] = {"dollars": late_usd, "tokens": late_tok, "session": "s-cov"}
            if is_scoped:
                payload["scoped"] = True
            st, _ = log.append(st, 7.0, "run.usage", mid, payload)
            u_ev = next(e for e in log.events() if e.kind == "run.usage" and e.subject == mid)
            assert u_ev.data["dollars"] == 0.0 and u_ev.data["tokens"] == {}
            assert u_ev.data[ev_key] == {"dollars": late_usd, "tokens": late_tok}
            assert st[mid].dollars == 0.0 and st[mid].tokens == {} and st[mid].usage == want_usage
            assert summary(st, 7.0)["dollars"] == pytest.approx(0.882)

            # Repeat $9.00 must be ignored because mid is settled despite netting to $0.00.
            st, _ = log.append(
                st, 8.0, "run.usage", mid, {"dollars": 9.0, "tokens": {"opus/input": 90000}, "session": "s-cov"}
            )
            assert st[mid].dollars == 0.0 and summary(st, 8.0)["dollars"] == pytest.approx(0.882)

            rebuilt = log.replay(rebuild=True)
            assert rebuilt[mid].dollars == 0.0 and rebuilt[mid].usage == want_usage
            assert rebuilt[later].dollars == pytest.approx(0.202) and rebuilt[later].usage == "cumulative"
            assert summary(rebuilt, 8.0)["dollars"] == pytest.approx(0.882)
        finally:
            log.db.close()

    # 2. Daemon.execute late stop on a closed resumed run records $0.202 in run.usage event and stored row, once.
    replies = iter(
        [
            {
                "outcome": "stopped",
                "result": "stopped: late",
                "dollars": 0.882,
                "tokens": {"opus/input": 8820},
                "session": "s-late",
            },
            {
                "outcome": "stopped",
                "result": "stopped: repeat",
                "dollars": 9.0,
                "tokens": {"opus/input": 90000},
                "session": "s-late",
            },
        ]
    )

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stop_run(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, object]]:
        return "run.ended", effect.data["run"], next(replies)

    db_late = tmp_path / "late-daemon.db"
    execs = {
        **dict.fromkeys(("judge", "react", "loader", "title", "run.start", "run.follow", "run.check"), noop),
        "run.stop": stop_run,
    }
    daemon = Daemon(Log(db_late), execs, now=lambda: 100.0)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "w", "channel": "C1"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-1"})
        daemon.submit(
            "run.ended",
            "run-2",
            {"outcome": "ok", "dollars": 0.680, "tokens": {"opus/input": 6800}, "session": "s-late"},
        )
        daemon.submit("task", "ask-1", {"brief": "resumed"})
        r_late = next(r.id for r in daemon.state.live(Run) if r.role == "builder")
        daemon.submit("run.ended", r_late, {"outcome": "lost"})

        await daemon.execute("late.1", Effect("run.stop", {"run": r_late}))
        await daemon.execute("late.2", Effect("run.stop", {"run": r_late}))
        u_evs = [e for e in daemon.log.events() if e.kind == "run.usage" and e.subject == r_late]
        assert len(u_evs) == 1
        assert u_evs[0].data["dollars"] == pytest.approx(0.202)
        assert u_evs[0].data["tokens"] == {"opus/input": 2020}
        assert u_evs[0].data["cumulative"] == {"dollars": 0.882, "tokens": {"opus/input": 8820}}
        assert daemon.state[r_late].dollars == pytest.approx(0.202) and daemon.state[r_late].usage == "cumulative"
        assert summary(daemon.state, 100.0)["dollars"] == pytest.approx(0.882)
    finally:
        from tests.test_daemon import settle

        await settle(daemon)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    rebuilt_late = Log(db_late)
    try:
        st_l = rebuilt_late.replay(rebuild=True)
        assert st_l[r_late].dollars == pytest.approx(0.202) and st_l[r_late].usage == "cumulative"
    finally:
        rebuilt_late.db.close()

    # 3. Dollars-only and tokens-only resumed receipts never invent the missing field; C1 and scoped events agree.
    db_mix = tmp_path / "mix.db"
    log = Log(db_mix)
    try:
        st = State()
        st, _ = log.append(st, 0.0, "owner.said", "C1/1.0", {"text": "w", "channel": "C1"})
        st, _ = log.append(st, 1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-1"})
        st, _ = log.append(st, 2.0, "run.ended", "run-2", {"outcome": "ok", "dollars": 0.680, "session": "s-usd"})
        st, _ = log.append(st, 3.0, "task", "ask-1", {"brief": "usd-only"})
        ru = next(r.id for r in st.live(Run) if r.role == "builder")
        st, _ = log.append(st, 4.0, "run.ended", ru, {"outcome": "ok", "dollars": 0.882, "session": "s-usd"})
        ev_ru = next(e for e in log.events() if e.kind == "run.ended" and e.subject == ru)
        assert ev_ru.data["dollars"] == pytest.approx(0.202) and "tokens" not in ev_ru.data
        assert ev_ru.data["cumulative"] == {"dollars": 0.882}
        assert st[ru].dollars == pytest.approx(0.202) and st[ru].tokens == {}

        st, _ = log.append(st, 5.0, "task", "ask-1", {"brief": "tok-1"})
        rt1 = next(r.id for r in st.live(Run) if r.role == "builder")
        st, _ = log.append(
            st, 6.0, "run.ended", rt1, {"outcome": "ok", "tokens": {"opus/input": 6800}, "session": "s-tok"}
        )
        st, _ = log.append(st, 7.0, "task", "ask-1", {"brief": "tok-2"})
        rt2 = next(r.id for r in st.live(Run) if r.role == "builder")
        st, _ = log.append(
            st, 8.0, "run.ended", rt2, {"outcome": "ok", "tokens": {"opus/input": 8820}, "session": "s-tok"}
        )
        ev_rt2 = next(e for e in log.events() if e.kind == "run.ended" and e.subject == rt2)
        assert ev_rt2.data["tokens"] == {"opus/input": 2020} and "dollars" not in ev_rt2.data
        assert ev_rt2.data["cumulative"] == {"tokens": {"opus/input": 8820}}
        assert st[rt2].tokens == {"opus/input": 2020} and st[rt2].dollars == 0.0

        # C1 + B closing: A's run.usage records $0.90 (from $1.40) and B's run.ended records $1.10 (from $2.00).
        st, _ = log.append(st, 9.0, "task", "ask-1", {"brief": "c1-a", "role": "implement", "repo": "o/r"})
        ca = next(r.id for r in st.live(Run) if r.role == "implement")
        st, _ = log.append(st, 10.0, "run.started", ca, {"host": "cursor:bc-c1-ev", "stream": "/s/ca.jsonl"})
        st, _ = log.append(st, 11.0, "run.alive", ca, {"offset": 1, "dollars": 0.3, "tokens": {"gemini/input": 30}})
        st, _ = log.append(st, 12.0, "run.ended", ca, {"outcome": "lost"})
        st, _ = log.append(st, 13.0, "task", "ask-1", {"brief": "c1-b", "role": "implement", "repo": "o/r"})
        cb = next(r.id for r in st.live(Run) if r.role == "implement")
        st, _ = log.append(st, 14.0, "run.started", cb, {"host": "cursor:bc-c1-ev", "stream": "/s/cb.jsonl"})
        st, _ = log.append(st, 15.0, "run.alive", cb, {"offset": 1, "dollars": 0.5, "tokens": {"gemini/input": 50}})
        st, _ = log.append(
            st, 16.0, "run.usage", ca, {"dollars": 1.4, "tokens": {"gemini/input": 140}, "session": "bc-c1-ev"}
        )
        st, _ = log.append(
            st,
            17.0,
            "run.ended",
            cb,
            {"outcome": "ok", "dollars": 2.0, "tokens": {"gemini/input": 200}, "session": "bc-c1-ev"},
        )
        ev_ca = next(e for e in log.events() if e.kind == "run.usage" and e.subject == ca)
        ev_cb = next(e for e in log.events() if e.kind == "run.ended" and e.subject == cb)
        assert ev_ca.data["dollars"] == pytest.approx(0.9) and ev_ca.data["cumulative"]["dollars"] == 1.4
        assert ev_cb.data["dollars"] == pytest.approx(1.1) and ev_cb.data["cumulative"]["dollars"] == 2.0
        assert st[ca].dollars == pytest.approx(0.9) and st[cb].dollars == pytest.approx(1.1)

        # Scoped peer stays untouched with no cumulative wrapper.
        st, _ = log.append(st, 18.0, "task", "ask-1", {"brief": "sc-1"})
        sc1 = next(r.id for r in st.live(Run) if r.role == "builder")
        st, _ = log.append(
            st,
            19.0,
            "run.ended",
            sc1,
            {"outcome": "ok", "dollars": 5.0, "tokens": {"gemini/input": 500}, "session": "bc-sc-ev", "scoped": True},
        )
        st, _ = log.append(st, 20.0, "task", "ask-1", {"brief": "sc-2"})
        sc2 = next(r.id for r in st.live(Run) if r.role == "builder")
        st, _ = log.append(
            st,
            21.0,
            "run.ended",
            sc2,
            {"outcome": "ok", "dollars": 3.0, "tokens": {"gemini/input": 300}, "session": "bc-sc-ev", "scoped": True},
        )
        ev_sc2 = next(e for e in log.events() if e.kind == "run.ended" and e.subject == sc2)
        assert ev_sc2.data["dollars"] == pytest.approx(3.0) and ev_sc2.data["scoped"] is True
        assert "cumulative" not in ev_sc2.data and "reported" not in ev_sc2.data

        rebuilt = log.replay(rebuild=True)
        assert rebuilt[ru].dollars == pytest.approx(0.202) and rebuilt[rt2].tokens == {"opus/input": 2020}
        assert rebuilt[ca].dollars == pytest.approx(0.9) and rebuilt[cb].dollars == pytest.approx(1.1)
        assert rebuilt[sc1].dollars == pytest.approx(5.0) and rebuilt[sc2].dollars == pytest.approx(3.0)
    finally:
        log.db.close()
