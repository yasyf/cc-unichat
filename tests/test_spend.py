from __future__ import annotations

import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from cc_unichat import judge, run
from cc_unichat.hosts import CAPS, LOCAL, META, local, queued, seq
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


def test_run_usage_reconciles_partial_heartbeat_and_independent_deltas_without_backfill(tmp_path: Path) -> None:
    from cc_unichat.log import Log

    story = Story()
    day1 = datetime(2026, 11, 17, 23, 0, tzinfo=ZoneInfo(NY)).timestamp()
    day2 = datetime(2026, 11, 18, 0, 5, tzinfo=ZoneInfo(NY)).timestamp()
    story.at = day1
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    story("run.started", "run-3", stream="/s/3.jsonl", pid=7, host="local")
    # Open run ignores run.usage.
    assert story("run.usage", "run-3", dollars=0.5, tokens={"opus/input": 50}) == []
    assert story.state["run-3"].dollars == 0.0 and story.state["run-3"].tokens == {}

    # Partial heartbeat $0.30, real deadline loss clears session, final $1.40 on day 2 reaches $1.40 on day 1.
    story("run.alive", "run-3", offset=1, dollars=0.30, tokens={"opus/input": 30, "opus/output": 10}, session="s-p")
    _lose_by_deadline(story, "run-3")
    finished = story.state["run-3"].finished
    assert finished is not None and story.state["run-3"].outcome == "lost"
    assert story.state["run-3"].session is None and story.state["run-3"].usage_key == "s-p"
    assert story.state["run-3"].dollars == pytest.approx(0.30)
    assert run.warm(story.state, "lane-1", story.at) is None

    story.at = day2
    assert story("run.usage", "run-3", dollars=0.20, tokens={"opus/input": 20}, session="s-p") == []
    assert story.state["run-3"].dollars == pytest.approx(0.30)
    assert (
        story(
            "run.usage",
            "run-3",
            dollars=1.40,
            tokens={"opus/input": 140, "opus/output": 5},
            session="s-p",
            model="opus",
        )
        == []
    )
    got = story.state["run-3"]
    assert not got.open and got.outcome == "lost" and got.finished == finished and got.model == "opus"
    assert got.session is None and got.usage_key == "s-p" and run.warm(story.state, "lane-1", story.at) is None
    assert got.dollars == pytest.approx(1.40) and got.tokens == {"opus/input": 140, "opus/output": 10}
    assert summary(story.state, day1)["ceilings"]["other"] == pytest.approx([1.40, 1.0])
    assert summary(story.state, day2)["dollars"] == 0.0

    # Independent per-key positive deltas: higher output/cache_read without changing dollars, then repeated idempotent.
    story("run.usage", "run-3", dollars=1.40, tokens={"opus/input": 120, "opus/output": 25, "opus/cache_read": 500})
    assert story.state["run-3"].dollars == pytest.approx(1.40)
    assert story.state["run-3"].tokens == {"opus/input": 140, "opus/output": 25, "opus/cache_read": 500}
    story("run.usage", "run-3", dollars=1.40, tokens={"opus/input": 140, "opus/output": 25, "opus/cache_read": 500})
    assert story.state["run-3"].dollars == pytest.approx(1.40)
    assert story.state["run-3"].tokens == {"opus/input": 140, "opus/output": 25, "opus/cache_read": 500}

    # Historical logs without run.usage (even with stale run.alive/run.ended after close) never backfill on rebuild.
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
    for rebuild in (False, True):
        replayed = log.replay(rebuild=rebuild)
        assert replayed["run-2"].dollars == 0.0 and replayed["run-2"].tokens == {}
    log.db.close()


@pytest.mark.parametrize("late_first", [False, True])
def test_real_loss_path_clearing_session_reconciles_resumer_before_and_after_late_report(
    tmp_path: Path, late_first: bool
) -> None:
    from cc_unichat.log import Log

    db = tmp_path / f"loss-{'late' if late_first else 'resumer'}.db"
    log, st, now = Log(db), State(), 100.0

    def step(kind: str, sub: str, data: dict[str, object]) -> None:
        nonlocal st
        st, _ = log.append(st, now, kind, sub, data)

    step("owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
    step("judge.answered", "ask-1", {"question": "route", "lane": "lane-1", "channel": "C1"})
    step("run.ended", "run-2", {"outcome": "ok"})
    step("task", "ask-1", {"brief": "work"})
    run_a = next(r.id for r in st.live(Run) if r.role == "builder")
    step("run.started", run_a, {"stream": "/s/a.jsonl", "pid": 11, "host": "m-1", "workspace": "w-1"})
    step("run.alive", run_a, {"offset": 5, "dollars": 0.30, "tokens": {"opus/input": 30}, "session": "s-1"})
    while st[run_a].open:
        now = st[run_a].wait.deadline
        step("deadline.fired", run_a, {"deadline": now})

    # Real loss path clears session without reviving it, while preserving accounting identity.
    assert st[run_a].outcome == "lost" and st[run_a].session is None and st[run_a].usage_key == "s-1"
    assert st[run_a].dollars == pytest.approx(0.30) and st[run_a].tokens == {"opus/input": 30}
    assert run.warm(st, st[run_a].about, now) is None

    run_b = next(r.id for r in st.live(Run) if r.about == st[run_a].about)
    assert run_b != run_a
    late = {"dollars": 1.40, "tokens": {"opus/input": 140}, "session": "s-1"}
    resumed = {"outcome": "ok", "dollars": 2.00, "tokens": {"opus/input": 200}, "session": "s-1"}
    if late_first:
        step("run.usage", run_a, late)
        assert st[run_a].dollars == pytest.approx(1.40) and st[run_a].tokens == {"opus/input": 140}
        assert st[run_a].session is None and run.warm(st, st[run_a].about, now) is None
        step("run.ended", run_b, resumed)
        assert st[run_b].dollars == pytest.approx(0.60) and st[run_b].tokens == {"opus/input": 60}
    else:
        step("run.ended", run_b, resumed)
        assert st[run_b].dollars == pytest.approx(1.70) and st[run_b].tokens == {"opus/input": 170}
        step("run.usage", run_a, late)
        assert st[run_a].dollars == pytest.approx(0.30) and st[run_a].tokens == {"opus/input": 30}

    log.db.close()
    for rebuild in (False, True):
        reopened = Log(db)
        try:
            got = reopened.replay(rebuild=rebuild)
            assert got[run_a].session is None and got[run_a].outcome == "lost"
            shown = summary(got, now)
            assert shown["dollars"] == pytest.approx(2.00) and shown["tokens"] == {"input": 200}
        finally:
            reopened.db.close()


def test_late_usage_with_concurrent_open_resumer_and_independent_token_only_delta() -> None:
    # Open resumer with live $0.50 does not suppress late A reaching $1.40; once resumer ends at $2.00, total is $2.00.
    story = Story()
    lane(story, 1)
    story("run.ended", "run-2", outcome="ok")
    story("task", "ask-1", brief="a")
    run_a = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("run.started", run_a, stream="/s/a.jsonl", pid=11, host="m-1", workspace="w-1")
    story("run.alive", run_a, offset=5, dollars=0.30, tokens={"opus/input": 30}, session="s-open")
    _lose_by_deadline(story, run_a)
    run_b = next(r.id for r in story.state.live(Run) if r.about == story.state[run_a].about)
    story("run.alive", run_b, offset=5, dollars=0.50, tokens={"opus/input": 50}, session="s-open")
    story("run.usage", run_a, dollars=1.40, tokens={"opus/input": 140}, session="s-open")
    assert story.state[run_a].dollars == pytest.approx(1.40) and story.state[run_a].tokens == {"opus/input": 140}
    story("run.ended", run_b, outcome="ok", dollars=2.00, tokens={"opus/input": 200}, session="s-open")
    assert story.state[run_b].dollars == pytest.approx(0.60) and story.state[run_b].tokens == {"opus/input": 60}
    assert summary(story.state, story.at)["dollars"] == pytest.approx(2.00)

    # Resumer booked dollars only: late A adds 0 dollars (total $2.00) and records uncounted tokens once.
    no_tok = Story()
    lane(no_tok, 1)
    no_tok("run.ended", "run-2", outcome="ok")
    no_tok("task", "ask-1", brief="a")
    a2 = next(r.id for r in no_tok.state.live(Run) if r.role == "builder")
    no_tok("run.ended", a2, outcome="lost")
    b2 = next(r.id for r in no_tok.state.live(Run) if r.about == no_tok.state[a2].about)
    no_tok("run.ended", b2, outcome="ok", dollars=2.0, session="s-2")
    no_tok("run.usage", a2, dollars=1.4, tokens={"opus/input": 140}, session="s-2")
    assert no_tok.state[a2].dollars == 0.0 and no_tok.state[a2].tokens == {"opus/input": 140}
    assert summary(no_tok.state, 0.0)["dollars"] == pytest.approx(2.0)
    no_tok("run.usage", a2, dollars=1.4, tokens={"opus/input": 140}, session="s-2")
    assert no_tok.state[a2].dollars == 0.0 and no_tok.state[a2].tokens == {"opus/input": 140}


def test_mixed_cumulative_and_per_run_usage_with_held_run_and_token_only_cumulative_delta(tmp_path: Path) -> None:
    from cc_unichat.log import Log

    # Held run admitted in the same event as an earlier run's cumulative settlement is not covered by it.
    story = Story()
    story("budget.configured", BUDGET, ceilings={"0": 10.0, "1": 10.0, "2": 10.0}, meta=0.15, zone=NY, caps=1)
    lane(story, 1)
    story("run.ended", "run-3", outcome="ok")
    story("task", "ask-2", brief="first", role="implement", repo="o/r")
    run_a = next(r.id for r in story.state.live(Run) if r.role == "implement")
    story("task", "ask-2", brief="held", role="implement", repo="o/r")
    task_b = max((t.id for t in story.state.live(Task) if t.role == "implement"), key=seq)
    run_b = f"run-{story.state.seq}"
    story.state = story.state.put(Run(id=run_b, wait=OWNER, role="implement", about=task_b, lane="lane-1"))
    story("run.held", run_b, run=run_b, role="implement", about=task_b, lane="lane-1")
    assert story.state[run_b].held is not None and story.state[run_b].admitted is None
    story("run.ended", run_a, outcome="ok", dollars=1.00, tokens={"gem/input": 100}, session="bc-held")
    assert story.state[run_b].held is None and story.state[run_b].admitted == story.state.seq
    assert story.state[run_a].usage_cum["seq"] == story.state[run_b].admitted
    story(
        "run.ended",
        run_b,
        outcome="ok",
        dollars=0.60,
        tokens={"gem/input": 60},
        session="bc-held",
        usage_key="bc-held:cr-2",
    )
    assert story.state[run_b].dollars == pytest.approx(0.60) and story.state[run_b].tokens == {"gem/input": 60}
    assert summary(story.state, story.at)["dollars"] == pytest.approx(1.60)

    # Token-only cumulative delta on A does not eat B's later per-run dollars/input, while deduplicating output tokens.
    db = tmp_path / "mixed-tok.db"
    log, st, now = Log(db), State(), 100.0

    def step(kind: str, sub: str, data: dict[str, object]) -> None:
        nonlocal st
        st, _ = log.append(st, now, kind, sub, data)

    step("owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
    step("judge.answered", "ask-1", {"question": "route", "lane": "lane-1", "channel": "C1"})
    step("run.ended", "run-2", {"outcome": "ok"})
    step("task", "ask-1", {"brief": "a", "role": "implement", "repo": "o/r"})
    ra = next(r.id for r in st.live(Run) if r.role == "implement")
    step(
        "run.ended",
        ra,
        {
            "outcome": "ok",
            "dollars": 1.00,
            "tokens": {"gem/input": 100, "gem/output": 20},
            "session": "bc-t",
            "usage_key": "bc-t:cr-1",
        },
    )
    step("task", "ask-1", {"brief": "b", "role": "implement", "repo": "o/r"})
    rb = next(r.id for r in st.live(Run) if r.role == "implement")
    step(
        "run.ended",
        rb,
        {
            "outcome": "ok",
            "dollars": 0.60,
            "tokens": {"gem/input": 60, "gem/output": 10},
            "session": "bc-t",
            "usage_key": "bc-t:cr-2",
        },
    )
    # Cumulative report on A adds +0 dollars and +15 output tokens (no usage_key -> cumulative scope bc-t).
    step("run.usage", ra, {"dollars": 1.60, "tokens": {"gem/input": 160, "gem/output": 45}, "session": "bc-t"})
    assert st[ra].dollars == pytest.approx(1.00) and st[ra].tokens == {"gem/input": 100, "gem/output": 35}
    # Later B per-run adds +$0.30 and +30 input, without double-counting the +15 output already absorbed by A.
    step(
        "run.usage",
        rb,
        {
            "dollars": 0.90,
            "tokens": {"gem/input": 90, "gem/output": 25},
            "session": "bc-t",
            "usage_key": "bc-t:cr-2",
        },
    )
    assert st[rb].dollars == pytest.approx(0.90) and st[rb].tokens == {"gem/input": 90, "gem/output": 10}
    assert summary(st, now)["dollars"] == pytest.approx(1.90)
    assert summary(st, now)["tokens"] == {"input": 190, "output": 45}
    log.db.close()
    for rebuild in (False, True):
        reopened = Log(db)
        try:
            got = reopened.replay(rebuild=rebuild)
            assert summary(got, now)["dollars"] == pytest.approx(1.90)
            assert summary(got, now)["tokens"] == {"input": 190, "output": 45}
        finally:
            reopened.db.close()
