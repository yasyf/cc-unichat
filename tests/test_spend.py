from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from cc_unichat import hosts as host_mod
from cc_unichat import judge, run
from cc_unichat.changes import Change
from cc_unichat.hosts import JOB, LOCAL, META, local, queued
from cc_unichat.model import (
    OWNER, Ask, Decision, Effect, Event, Hold, Lane, Run, State, Subject, Subjects, Task, Wait, until,
)
from cc_unichat.spend import (
    BUDGET,
    DEFAULT,
    KEEP,
    Budget,
    Raise,
    age,
    attention,
    bounds,
    clock,
    gate,
    hosts,
    lane_of,
    live,
    model_of,
    record,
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
    story("run.started", "run-6", host="bx_1", stream="/s/6.jsonl", model="google/gemini-2.5-pro")
    story("run.alive", "run-6", progress="working", dollars=0.05)
    assert {k: v for k, v in summary(story.state, 0.0)["by"]["model"].items() if v > 0} == pytest.approx(
        {"claude-opus-5-5": 0.15, "google/gemini-2.5-pro": 0.05}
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


def test_attention_lists_what_waits_and_counts_quiet_work_from_the_kept_open_index() -> None:
    cards = [
        Decision(id=f"dec-{i}", wait=OWNER, ask="ask-1", lane="lane-a", doc={"title": f"Pick {i}"}) for i in range(12)
    ]
    state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        *cards,
        Decision(id="dec-old", wait=None, ask="ask-1", lane="lane-a", doc={"title": "Answered"}, answer="Yes"),
        Task(id="task-1", wait=None, ask="ask-1", lane="lane-a", brief="Base", outcome="failed"),
        Task(id="task-2", wait=OWNER, ask="ask-1", lane="lane-a", brief="On base", after=("task-1",)),
        Task(id="task-3", wait=OWNER, ask="ask-1", lane="lane-a", brief="Ready"),
        Task(id="task-4", wait=OWNER, ask="ask-1", lane="lane-a", brief="After ready", after=("task-3",)),
        Run(id="run-7", wait=Wait(deadline=900.0), role="builder", about="task-7", lane="lane-a"),
        Run(id="run-8", wait=until(BUDGET), role="builder", about="task-8", lane="lane-a", held={"run": "run-8"}),
        Run(id="run-9", wait=until("slot"), role="builder", about="task-9", lane="lane-a", held={"run": "run-9"}),
        Hold(id="hold-box", wait=Wait(deadline=1800.0), why="box quota"),
        Change(
            id="o/r#5",
            wait=OWNER,
            repo="o/r",
            number=5,
            ask="ask-1",
            lane="lane-a",
            head="abc",
            active=1.0,
            checks={"ci": "failure", "lint": "success"},
        ),
    )
    assert attention(state) == "\n".join(
        [
            "Waiting on you (12):",
            *(f"  dec-{i}  decision  lane-a  Pick {i}" for i in sorted(range(12), key=str)[:10]),
            "  +2 more",
            "Holds (2):",
            f"  hold-box  box quota, frees {clock(state, 1800.0)}",
            "  1 run held for spend",
            "Blocked (1):",
            "  task-2  builder  lane-a  blocked by task-1 (failed)",
            "Faults (1):",
            "  o/r#5  lane-a  red: ci",
            "Quiet: 1 running, 2 ready to start, 1 waiting on other work, 1 open lanes;"
            " `ccu show --all` lists every row.",
        ]
    )
    later = state.put(replace(cards[0], wait=None), cards[1]).drop("task-4")
    open_s = {s.id: s for s in later.live(Subject)}
    assert open_s == {k: s for k, s in later.subjects.items() if s.open} and "dec-0" not in open_s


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


def test_steered_drive_start_attributes_first_coordinator_wake_only_when_creating_sole_ask() -> None:
    from cc_unichat.daemon import prepare
    from cc_unichat.spend import ask_of

    defn = {"deliverable": "Ship drive", "items": [{"id": "a", "worker": "research", "brief": "do it"}]}
    story = Story()
    story.at = time.time()

    story("lane.configured", "lane-d", channel="C1")
    story("cci.record", "cci:ccu", seq=1, to=["lane-d@ccu"], text="start drive")
    first = story.state["lane-d"].run
    assert first is not None and story.state[first].asks == frozenset()
    prepared = prepare(story.state, "drive.started", "lane-d", {"run": first, "drive": defn}, local=True)
    assert isinstance(prepared, dict)
    story("drive.started", "lane-d", **prepared)
    ask_d = prepared["plan"]["ask_id"]
    story("run.ended", first, outcome="ok", dollars=0.25)
    assert story.state[first].asks == frozenset({ask_d}) and ask_of(story.state, first) == ask_d

    story("lane.configured", "lane-ext", channel="C2")
    story("cci.record", "cci:ccu", seq=2, to=["lane-ext@ccu"], text="check")
    ext = story.state["lane-ext"].run
    assert ext is not None
    story("drive.started", "lane-ext", drive=defn)
    story("run.ended", ext, outcome="ok", dollars=0.10)
    assert story.state[ext].asks == frozenset() and ask_of(story.state, ext) is None

    story("lane.configured", "lane-busy", channel="C3")
    story("lane.asked", "lane-busy", text="Existing ask")
    ask_old = f"ask-{story.state.seq}"
    owned = story.state["lane-busy"].run
    assert owned is not None and story.state[owned].asks == frozenset({ask_old})
    story("drive.started", "lane-busy", run=owned, drive=defn)
    story("run.ended", owned, outcome="ok", dollars=0.30)
    assert story.state[owned].asks == frozenset({ask_old}) and ask_of(story.state, owned) == ask_old

    story("lane.configured", "lane-open", channel="C4")
    story("lane.asked", "lane-open", text="Open ask")
    story("run.ended", story.state["lane-open"].run, outcome="ok", dollars=0.0)
    story("cci.record", "cci:ccu", seq=3, to=["lane-open@ccu"], text="also start drive")
    steered_open = story.state["lane-open"].run
    assert steered_open is not None and story.state[steered_open].asks == frozenset()
    story("drive.started", "lane-open", run=steered_open, drive=defn)
    story("run.ended", steered_open, outcome="ok", dollars=0.15)
    assert story.state[steered_open].asks == frozenset() and ask_of(story.state, steered_open) is None

    out = summary(story.state, story.at)
    assert out["dollars"] == pytest.approx(0.80)
    assert out["by"]["ask"][ask_d] == pytest.approx(0.25)
    assert out["by"]["ask"][ask_old] == pytest.approx(0.30)
    assert out["by"]["ask"]["unknown"] == pytest.approx(0.25)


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
    story("run.started", r1, host="bx_1", session="bc-1", stream="/s/1.jsonl", model="gemini")
    story("run.ended", r1, outcome="stopped")
    finished = story.state[r1].finished

    story("task", "ask-1", brief="second", role="implement", repo="o/r")
    r2 = next(r.id for r in story.state.live(Run) if r.role == "implement")
    story("run.started", r2, host="bx_1", session="bc-1", stream="/s/2.jsonl", model="gemini")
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
    s2("run.started", a1, host="bx_1", session="bc-2", stream="/s/1.jsonl", model="gemini")
    s2("run.ended", a1, outcome="stopped")
    s2("task", "ask-1", brief="second", role="implement", repo="o/r")
    a2 = next(r.id for r in s2.state.live(Run) if r.role == "implement")
    s2("run.started", a2, host="bx_1", session="bc-2", stream="/s/2.jsonl", model="gemini")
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

    s2 = Story()
    lane(s2, 1)
    s2("run.ended", "run-2", outcome="ok")
    s2("task", "ask-1", brief="first", role="implement", repo="o/r")
    r1 = next(r.id for r in s2.state.live(Run) if r.role == "implement")
    s2("run.started", r1, host="bx_1", session="bc-hb", stream="/s/1.jsonl")
    s2("run.alive", r1, offset=1, dollars=1.0, tokens={"gemini/input": 100})
    s2("run.ended", r1, outcome="lost")
    s2("task", "ask-1", brief="second", role="implement", repo="o/r")
    r2 = next(r.id for r in s2.state.live(Run) if r.role == "implement")
    s2("run.started", r2, host="bx_1", session="bc-hb", stream="/s/2.jsonl")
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
    st, _ = log.append(st, 4.0, "run.started", r1, {"host": "bx_1", "session": "bc-up", "stream": "/s/1.jsonl"})
    st, _ = log.append(st, 5.0, "run.ended", r1, {"outcome": "stopped"})
    st, _ = log.append(st, 6.0, "task", "ask-1", {"brief": "second", "role": "implement", "repo": "o/r"})
    r2 = next(r.id for r in st.live(Run) if r.role == "implement")
    st, _ = log.append(st, 7.0, "run.started", r2, {"host": "bx_1", "session": "bc-up", "stream": "/s/2.jsonl"})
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
            st, _ = log.append(st, at, "run.started", rid, {"host": "bx_1", "session": sid, "stream": f"/s/{i}.jsonl"})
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
    story("run.started", a, host="bx_1", session="bc-c1", stream="/s/1.jsonl")
    story("run.alive", a, offset=1, dollars=0.3, tokens={"gemini/input": 30})
    story("run.ended", a, outcome="lost")
    finished_a = story.state[a].finished

    story("task", "ask-1", brief="b", role="implement", repo="o/r")
    b = next(r.id for r in story.state.live(Run) if r.role == "implement")
    story("run.started", b, host="bx_1", session="bc-c1", stream="/s/2.jsonl")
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
    s3("run.started", sa, host="bx_1", session="bc-sc", stream="/s/1.jsonl")
    s3("run.alive", sa, offset=1, dollars=0.3, tokens={"gemini/input": 30})
    s3("run.ended", sa, outcome="lost")
    s3("task", "ask-1", brief="b", role="implement", repo="o/r")
    sb = next(r.id for r in s3.state.live(Run) if r.role == "implement")
    s3("run.started", sb, host="bx_1", session="bc-sc", stream="/s/2.jsonl")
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
    s4("run.started", r1, host="bx_1", session="bc-3", stream="/s/1.jsonl")
    s4("run.alive", r1, offset=1, dollars=0.3, tokens={"gemini/input": 30})
    s4("run.ended", r1, outcome="lost")
    s4("task", "ask-1", brief="r2", role="implement", repo="o/r")
    r2 = next(r.id for r in s4.state.live(Run) if r.role == "implement")
    s4("run.started", r2, host="bx_1", session="bc-3", stream="/s/2.jsonl")
    s4("run.ended", r2, outcome="ok", dollars=1.0, tokens={"gemini/input": 100}, session="bc-3")
    s4("task", "ask-1", brief="r3", role="implement", repo="o/r")
    r3 = next(r.id for r in s4.state.live(Run) if r.role == "implement")
    s4("run.started", r3, host="bx_1", session="bc-3", stream="/s/3.jsonl")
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
    st, _ = log.append(st, 4.0, "run.started", ua, {"host": "bx_1", "session": "bc-up-c1", "stream": "/s/1.jsonl"})
    st, _ = log.append(st, 5.0, "run.alive", ua, {"offset": 1, "dollars": 0.3, "tokens": {"gemini/input": 30}})
    st, _ = log.append(st, 6.0, "run.ended", ua, {"outcome": "lost"})
    st, _ = log.append(st, 7.0, "task", "ask-1", {"brief": "b", "role": "implement", "repo": "o/r"})
    ub = next(r.id for r in st.live(Run) if r.role == "implement")
    st, _ = log.append(st, 8.0, "run.started", ub, {"host": "bx_1", "session": "bc-up-c1", "stream": "/s/2.jsonl"})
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
async def test_delayed_raise_receipt_updates_state_and_slack_in_place_without_duplicate_redraws(
    tmp_path: Path,
) -> None:
    import json

    from cc_unichat.model import Post
    from cc_unichat.slack import Slack
    from tests.test_slack import Fake, flag

    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    lane(story, 2)
    run1, run2 = story.state["lane-1"].run, story.state["lane-2"].run
    assert run1 is not None and run2 is not None

    # Lane 1 spends $1, holding a fresh run and opening Raise while Slack send is in flight.
    story("run.ended", run1, outcome="ok", dollars=1.0)
    raised = next(story.state.live(Raise))
    post = next(p for p in story.state.of(Post) if p.about == raised.id)
    assert post.ref is None and post.open
    assert "$1.00" in raised.doc["blocks"][0]["happened"]
    assert raised.doc["blocks"][1]["options"][0]["detail"] == "Waiting runs start now."

    # Initial Slack send runs against the $1 snapshot (receipt not yet delivered).
    fake = Fake()
    channel = Slack(fake, tmp_path / "pics")
    first_receipt = await channel.publish(post, story.state)
    assert len(fake.sent("send")) == 1 and fake.sent("edit") == []
    assert "$1.00" in flag(fake.sent("send")[0], "--blocks")

    # While first Slack send is in flight, lane 2 spends $2 (total $3 against $1 ceiling).
    spend_effects = story("run.ended", run2, outcome="ok", dollars=2.0)
    assert [e for e in spend_effects if e.kind == "publish" and e.data["post"] == post.id] == []
    cur_raise, cur_post = story.state[raised.id], story.state[post.id]
    assert "$3.00" in cur_raise.doc["blocks"][0]["happened"]
    assert "$3.00" in cur_post.doc["blocks"][0]["happened"]
    opt = cur_raise.doc["blocks"][1]["options"][0]
    assert opt["label"] == "Raise $1 today"
    assert opt["detail"] == "Raises to $2.00; runs still wait."
    assert "Waiting runs start now." not in json.dumps(cur_raise.doc)

    # First receipt arrives: triggers exactly one in-place edit (no duplicate send or redraw).
    after_first = story(first_receipt[0], first_receipt[1], **first_receipt[2])
    assert [e for e in after_first if e.kind == "publish"] == [Effect("publish", {"post": post.id})]
    edit_receipt = await channel.publish(story.state[post.id], story.state)
    assert len(fake.sent("send")) == 1 and len(fake.sent("edit")) == 1
    edit_call = fake.sent("edit")[0]
    assert flag(edit_call, "--url") == first_receipt[2]["ref"]
    edit_blocks = flag(edit_call, "--blocks")
    assert "$3.00" in edit_blocks
    assert "Raises to $2.00; runs still wait." in edit_blocks
    assert "Waiting runs start now." not in edit_blocks

    # Second receipt settles cleanly with zero further redraws.
    assert story(edit_receipt[0], edit_receipt[1], **edit_receipt[2]) == []
    assert [e for e in story("task", "ask-2", brief="still held") if e.kind == "publish"] == []

    # A late out-of-order receipt from the $1 snapshot after $3 already landed triggers one repair edit and settles.
    late_repair = story(first_receipt[0], first_receipt[1], **first_receipt[2])
    assert [e for e in late_repair if e.kind == "publish"] == [Effect("publish", {"post": post.id})]
    repaired_receipt = await channel.publish(story.state[post.id], story.state)
    assert len(fake.sent("edit")) == 2 and "$3.00" in flag(fake.sent("edit")[-1], "--blocks")
    assert story(repaired_receipt[0], repaired_receipt[1], **repaired_receipt[2]) == []

    # When the first send already ran after lane 2 spent $2, its receipt needs zero edits.
    fresh_story = Story()
    fresh_story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(fresh_story, 1)
    lane(fresh_story, 2)
    r1, r2 = fresh_story.state["lane-1"].run, fresh_story.state["lane-2"].run
    assert r1 is not None and r2 is not None
    fresh_story("run.ended", r1, outcome="ok", dollars=1.0)
    fp = next(p for p in fresh_story.state.of(Post) if p.about == next(fresh_story.state.live(Raise)).id)
    fresh_story("run.ended", r2, outcome="ok", dollars=2.0)
    fake2 = Fake()
    receipt_fresh = await Slack(fake2, tmp_path / "pics2").publish(fresh_story.state[fp.id], fresh_story.state)
    assert len(fake2.sent("send")) == 1 and "$3.00" in flag(fake2.sent("send")[0], "--blocks")
    assert fresh_story(receipt_fresh[0], receipt_fresh[1], **receipt_fresh[2]) == []
    assert fake2.sent("edit") == []

    # Synthetic receipt without a doc-digest prefix still triggers one in-place edit and settles.
    syn = Story()
    syn("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(syn, 1)
    lane(syn, 2)
    sr1, sr2 = syn.state["lane-1"].run, syn.state["lane-2"].run
    assert sr1 is not None and sr2 is not None
    syn("run.ended", sr1, outcome="ok", dollars=1.0)
    sp = next(p for p in syn.state.of(Post) if p.about == next(syn.state.live(Raise)).id)
    syn("run.ended", sr2, outcome="ok", dollars=2.0)
    assert syn("post.published", sp.id, ref="https://acme.slack.com/archives/C1/p1", drawn="d1") == [
        Effect("publish", {"post": sp.id})
    ]
    assert syn("post.published", sp.id, ref="https://acme.slack.com/archives/C1/p1", drawn="d2") == []


def test_stop_first_lane_preserves_one_actionable_raise_for_held_lanes_and_cleanup() -> None:
    from cc_unichat.sim.grade import dangling, stalled

    # 1. Lane 1 opens Raise, lane 2 spends $2 and has a held run, lane 1 stops with cleanup on a live lane.
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    lane(story, 2)
    run1, run2 = story.state["lane-1"].run, story.state["lane-2"].run
    assert run1 is not None and run2 is not None
    story("run.ended", run1, outcome="ok", dollars=1.0)
    old_raise = next(story.state.live(Raise))
    assert old_raise.lane == "lane-1"
    story("run.ended", run2, outcome="ok", dollars=2.0)
    assert story.state["lane-2"].run is not None and story.state[story.state["lane-2"].run].held is not None

    story("lane.stopped", "lane-1", why="cancelled")
    assert not story.state[old_raise.id].open and story.state[old_raise.id].closed == "lane stopped: cancelled"
    live_raises = list(story.state.live(Raise))
    assert len(live_raises) == 1
    new_raise = live_raises[0]
    assert new_raise.id != old_raise.id and new_raise.lane == "lane-2"
    assert not story.state[new_raise.lane].stopped
    assert "$3.00" in new_raise.doc["blocks"][0]["happened"]
    assert new_raise.doc["blocks"][1]["options"][0]["detail"] == "Raises to $2.00; runs still wait."
    assert not any(t.needs.get("cleanup_for") == "lane-1" for t in story.state.live(Task))
    held_runs = [r for r in story.state.live(Run) if r.held is not None]
    assert [r.lane for r in held_runs] == ["lane-2"]
    assert dangling(story.state) == [] and stalled(story.state) == []

    # Raising by $1 (to $2) leaves held runs waiting; raising by $5 starts lane 2's held run.
    assert [e for e in story("decision.answered", new_raise.id, answer="Raise $1 today") if e.kind == "run.start"] == []
    assert all(story.state[r.id].held is not None for r in held_runs)
    story("decision.undone", new_raise.id)
    started = story("decision.answered", new_raise.id, answer="Raise $5 today")
    started_ids = {e.data["run"] for e in started if e.kind == "run.start"}
    assert {r.id for r in held_runs} <= started_ids

    # 2. Only lane 1 existed, stopped -> no cleanup run held, so no replacement Raise.
    solo = Story()
    solo("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(solo, 1)
    solo("run.ended", solo.state["lane-1"].run, outcome="ok", dollars=1.0)
    solo_old = next(solo.state.live(Raise))
    solo("lane.stopped", "lane-1", why="cancelled")
    assert not solo.state[solo_old.id].open
    assert list(solo.state.live(Raise)) == []
    assert dangling(solo.state) == [] and stalled(solo.state) == []

    # 3. Stopping lane 1 with rank-1 cleanup_owner does not wake lane-ops while lane 2's held run still gets one Raise.
    split = Story()
    split("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(split, 1)
    lane(split, 2)
    split("owner.said", "C1/9.0", text="ops", channel="C1")
    split("judge.answered", f"ask-{split.state.seq}", question="route", lane="lane-ops", channel="C1", rank=1)
    split("run.ended", split.state["lane-1"].run, outcome="ok", dollars=1.0)
    split("run.ended", split.state["lane-2"].run, outcome="ok", dollars=0.0)
    assert split.state[split.state["lane-2"].run].held is not None
    stop_effs = split("lane.stopped", "lane-1", why="cancelled", owner="lane-ops")
    assert not any(e.kind == "run.start" and e.data["lane"] == "lane-ops" for e in stop_effs)
    split_raises = list(split.state.live(Raise))
    assert len(split_raises) == 1 and split_raises[0].lane == "lane-2"
    assert dangling(split.state) == [] and stalled(split.state) == []


@pytest.mark.anyio
async def test_withdrawn_raise_never_suppresses_later_gate_and_stale_receipts_cannot_revive_it(
    tmp_path: Path,
) -> None:
    from cc_unichat.model import Post
    from cc_unichat.slack import Slack
    from tests.test_slack import Fake, flag

    # 1. Lane 1 opens Raise (post still in flight), stops with rank-1 cleanup (no rank-2 runs left held).
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(story, 1)
    story("owner.said", "C1/9.0", text="ops", channel="C1")
    story("judge.answered", f"ask-{story.state.seq}", question="route", lane="lane-ops", channel="C1", rank=1)
    story("run.ended", story.state["lane-1"].run, outcome="ok", dollars=1.0)
    old = next(story.state.live(Raise))
    old_post = next(p for p in story.state.of(Post) if p.about == old.id)
    fake = Fake()
    channel = Slack(fake, tmp_path / "pics")
    stale_receipt = await channel.publish(old_post, story.state)

    story("lane.stopped", "lane-1", why="cancelled", owner="lane-ops")
    assert not story.state[old.id].open and story.state[old.id].closed == "lane stopped: cancelled"
    assert list(story.state.live(Raise)) == []

    # Delayed receipt for the withdrawn old card cannot revive it; Slack message is edited withdrawn without buttons.
    edit_effs = story(stale_receipt[0], stale_receipt[1], **stale_receipt[2])
    assert not story.state[old.id].open and story.state[old.id].closed == "lane stopped: cancelled"
    assert [e for e in edit_effs if e.kind == "publish"] == [Effect("publish", {"post": old_post.id})]
    done_receipt = await channel.publish(story.state[old_post.id], story.state)
    assert "Withdrawn:" in flag(fake.sent("edit")[-1], "--blocks")
    assert '"type": "actions"' not in flag(fake.sent("edit")[-1], "--blocks")
    assert story(done_receipt[0], done_receipt[1], **done_receipt[2]) == []
    # Another stale duplicate receipt and late answer/undo still cannot revive it.
    assert story("post.published", old_post.id, ref=stale_receipt[2]["ref"], drawn=stale_receipt[2]["drawn"]) == []
    assert story("decision.answered", old.id, answer=old.label) == []
    assert story("decision.undone", old.id) == []
    assert not story.state[old.id].open and story.state[old.id].answer is None

    # A later eligible rank-2 lane hitting the same ceiling on the same day gets a fresh actionable Raise.
    lane(story, 3)
    later = list(story.state.live(Raise))
    assert len(later) == 1 and later[0].id != old.id and later[0].lane == "lane-3"

    # 2. Explicitly withdrawn via say --withdraws also does not suppress a later gate.
    s2 = capped()
    r2 = next(s2.state.live(Raise))
    s2("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "Drop old card."}]}, withdraws=r2.id)
    assert not s2.state[r2.id].open and s2.state[r2.id].closed is not None
    # Held run-4 immediately gets a replacement Raise because it is still held on BUDGET.
    rep = list(s2.state.live(Raise))
    assert len(rep) == 1 and rep[0].id != r2.id


def test_explicit_owner_answers_undo_and_replay_are_preserved(tmp_path: Path) -> None:
    from cc_unichat.log import Log
    from cc_unichat.model import Post
    from cc_unichat.sim.grade import dangling, stalled

    # 1. Explicit owner answer (KEEP) survives stopping the card's lane and still suppresses new Raise cards today.
    kept = capped()
    r_keep = next(kept.state.live(Raise))
    kept("decision.answered", r_keep.id, answer=KEEP)
    kept("lane.stopped", "lane-1", why="cancelled")
    assert kept.state[r_keep.id].answer == KEEP and kept.state[r_keep.id].closed is None
    assert list(kept.state.live(Raise)) == []
    lane(kept, 2)
    assert list(kept.state.live(Raise)) == []

    # 2. Explicit owner Raise answer (even when insufficient for $3 spent) is preserved without spawning a second card.
    insuff = Story()
    insuff("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(insuff, 1)
    lane(insuff, 2)
    insuff("run.ended", insuff.state["lane-1"].run, outcome="ok", dollars=1.0)
    insuff("run.ended", insuff.state["lane-2"].run, outcome="ok", dollars=2.0)
    r_insuff = next(insuff.state.live(Raise))
    p_insuff = next(p for p in insuff.state.of(Post) if p.about == r_insuff.id)
    insuff("post.published", p_insuff.id, ref="https://acme.slack.com/archives/C1/p1", drawn="d1")
    insuff("post.published", p_insuff.id, ref="https://acme.slack.com/archives/C1/p1", drawn="d2")
    insuff("decision.answered", r_insuff.id, answer="Raise $1 today")
    assert insuff.state[r_insuff.id].answer == "Raise $1 today" and list(insuff.state.live(Raise)) == []
    assert summary(insuff.state, insuff.at)["ceilings"]["other"] == pytest.approx([3.0, 2.0])

    # 3. Undo after spend increased refreshes doc/post to $3 and emits exactly one publish effect.
    undone = capped()
    r_u = next(undone.state.live(Raise))
    p_u = next(p for p in undone.state.of(Post) if p.about == r_u.id)
    undone("post.published", p_u.id, ref="https://acme.slack.com/archives/C1/p1", drawn="d1")
    undone("decision.answered", r_u.id, answer=r_u.label)
    undone("run.ended", "run-4", outcome="ok", dollars=2.0)
    undo_effs = undone("decision.undone", r_u.id)
    assert [e for e in undo_effs if e.kind == "publish"] == [Effect("publish", {"post": p_u.id})]
    assert "$3.00" in undone.state[r_u.id].doc["blocks"][0]["happened"]
    assert undone.state[r_u.id].doc["blocks"][1]["options"][0]["detail"] == "Raises to $2.00; runs still wait."
    assert "$3.00" in undone.state[p_u.id].doc["blocks"][0]["happened"]

    # 4. Next day gets its own fresh Raise on ceiling hit after yesterday's KEEP.
    ans_day = Story()
    ans_day.at = datetime(2026, 11, 17, 23, 55, tzinfo=ZoneInfo(NY)).timestamp()
    ans_day("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY)
    lane(ans_day, 1)
    ans_day("run.ended", ans_day.state["lane-1"].run, outcome="ok", dollars=1.0)
    r_d1 = next(ans_day.state.live(Raise))
    ans_day("decision.answered", r_d1.id, answer=KEEP)
    mid = ans_day.state[BUDGET].wait.deadline
    ans_day.at = mid
    ans_day("deadline.fired", BUDGET, deadline=mid)
    assert ans_day.state[r_d1.id].answer == KEEP and ans_day.state[r_d1.id].closed is None
    ans_day("run.ended", ans_day.state["lane-1"].run, outcome="ok", dollars=1.0)
    ans_day("task", "ask-2", brief="day 2 work")
    assert len([r for r in ans_day.state.live(Raise) if r.day == "2026-11-18"]) == 1

    # 5. Replay: saved-state incremental replay matches full rebuild from seq 0 with zero defects.
    log = Log(tmp_path / "spend_cards.db")
    st = State()
    steps = [
        (1.0, "budget.configured", BUDGET, {"ceilings": CAPPED, "meta": 0.15, "zone": NY}),
        (2.0, "owner.said", "C1/1.0", {"text": "work 1", "channel": "C1"}),
        (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-1", "channel": "C1"}),
        (4.0, "owner.said", "C1/2.0", {"text": "work 2", "channel": "C1"}),
        (5.0, "judge.answered", "ask-4", {"question": "route", "lane": "lane-2", "channel": "C1"}),
        (6.0, "run.ended", "run-3", {"outcome": "ok", "dollars": 1.0}),
        (7.0, "run.ended", "run-5", {"outcome": "ok", "dollars": 2.0}),
        (8.0, "lane.stopped", "lane-1", {"why": "cancelled"}),
    ]
    for at, kind, sub, data in steps:
        st, _ = log.append(st, at, kind, sub, data)
    old_p, ref6 = next(p.id for p in st.of(Post) if p.about == "dec-6.2"), "https://acme.slack.com/archives/C1/p6"
    st, _ = log.append(st, 9.0, "post.published", old_p, {"ref": ref6, "drawn": "d1"})
    st, _ = log.append(st, 10.0, "post.published", old_p, {"ref": ref6, "drawn": "d2"})
    saved = log.replay()
    rebuilt = log.replay(rebuild=True)
    log.db.close()
    assert saved == rebuilt == st
    assert not st.defects and dangling(st) == [] and stalled(st) == []
    assert len(list(st.live(Raise))) == 1 and not st["dec-6.2"].open


def test_drives_isolate_other_spend_holds_raises_and_names_each_drive() -> None:
    from cc_unichat.sim.grade import dangling, stalled
    from ccu import brief

    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY, caps=10)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.configured", "lane-b", channel="C2")

    d_a = {
        "deliverable": "Alpha storage",
        "items": [
            {"id": "a1", "worker": "builder", "brief": "part 1"},
            {"id": "a2", "worker": "builder", "brief": "part 2", "after": ["a1"]},
        ],
    }
    d_b = {
        "deliverable": "Beta ranking",
        "items": [
            {"id": "b1", "worker": "builder", "brief": "part 1"},
            {"id": "b2", "worker": "builder", "brief": "part 2", "after": ["b1"]},
            {"id": "b3", "worker": "builder", "brief": "part 3", "after": ["b2"]},
        ],
    }

    story("drive.started", "lane-a", drive=d_a)
    seq_a = story.state.seq
    ask_a, t_a1, t_a2 = f"ask-{seq_a}", f"task-{seq_a}.a1", f"task-{seq_a}.a2"
    r_a1 = next(r.id for r in story.state.live(Run) if r.about == t_a1)

    story("run.ended", r_a1, outcome="ok", dollars=1.0)
    r_a2 = next(r for r in story.state.live(Run) if r.about == t_a2)
    assert r_a2.held is not None and r_a2.wait == until(BUDGET)
    raises = list(story.state.live(Raise))
    assert len(raises) == 1
    raise_a = raises[0]
    assert raise_a.key == ask_a and raise_a.ask == ask_a and raise_a.lane == "lane-a"
    assert raise_a.doc["title"] == "Drive Alpha storage reached its spend ceiling"
    assert "Drive Alpha storage spent $1.00" in raise_a.doc["blocks"][0]["happened"]
    assert ask_a not in raise_a.doc["title"] and ask_a not in raise_a.doc["blocks"][0]["happened"]

    eff_b = story("drive.started", "lane-b", drive=d_b)
    seq_b = story.state.seq
    ask_b, t_b1, t_b2, t_b3 = f"ask-{seq_b}", f"task-{seq_b}.b1", f"task-{seq_b}.b2", f"task-{seq_b}.b3"
    assert any(e.kind == "run.start" and e.data["about"] == t_b1 for e in eff_b)
    r_b1 = next(r.id for r in story.state.live(Run) if r.about == t_b1)
    eff_b1 = story("run.ended", r_b1, outcome="ok", dollars=0.5)
    assert any(e.kind == "run.start" and e.data["about"] == t_b2 for e in eff_b1)
    assert "$1.00" in story.state[raise_a.id].doc["blocks"][0]["happened"]

    shown = summary(story.state, story.at)
    key_a, key_b = f"drive Alpha storage ({ask_a})", f"drive Beta ranking ({ask_b})"
    assert shown["ceilings"]["other"] == pytest.approx([0.0, 1.0])
    assert shown["ceilings"][key_a] == pytest.approx([1.0, 1.0])
    assert shown["ceilings"][key_b] == pytest.approx([0.5, 1.0])
    assert sum(u for k, (u, _) in shown["ceilings"].items() if k != "meta") == pytest.approx(1.5)
    text = brief(shown)
    assert f"  {key_a}  $1.00 / $1.00  AT CEILING" in text
    assert f"  {key_b}  $0.50 / $1.00" in text and f"{key_b}  $0.50 / $1.00  AT CEILING" not in text

    r_b2 = next(r.id for r in story.state.live(Run) if r.about == t_b2)
    story("run.ended", r_b2, outcome="ok", dollars=0.5)
    r_b3 = next(r for r in story.state.live(Run) if r.about == t_b3)
    assert r_b3.held is not None and r_b3.wait == until(BUDGET)
    raise_b = next(r for r in story.state.live(Raise) if r.key == ask_b)
    assert raise_b.doc["title"] == "Drive Beta ranking reached its spend ceiling"
    assert "Drive Beta ranking spent $1.00" in raise_b.doc["blocks"][0]["happened"]
    assert ask_b not in raise_b.doc["title"] and ask_b not in raise_b.doc["blocks"][0]["happened"]

    released = story("decision.answered", raise_a.id, answer=raise_a.label)
    started_about = {e.data["about"] for e in released if e.kind == "run.start"}
    assert t_a2 in started_about and t_b3 not in started_about
    assert story.state[r_a2.id].held is None and story.state[r_b3.id].held is not None
    after = summary(story.state, story.at)["ceilings"]
    assert after[key_a] == pytest.approx([1.0, 2.0])
    assert after[key_b] == pytest.approx([1.0, 1.0])
    assert after["other"] == pytest.approx([0.0, 1.0])
    assert after["meta"] == pytest.approx([0.0, 0.15])

    story("decision.answered", raise_b.id, answer=KEEP)
    assert story.state[r_b3.id].held is not None
    assert not story.state.defects and dangling(story.state) == [] and stalled(story.state) == []


def test_gate_run_scans_stay_flat_as_held_runs_grow(monkeypatch: pytest.MonkeyPatch) -> None:
    def run_gate(meta_held: int, extra_slot_held: bool = False) -> tuple[int, int]:
        story = Story()
        story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY, caps=1)
        lane(story, 1)
        ask_p = f"ask-{story.state.seq - 1}"
        ask_m = Ask(id="ask-meta", wait=OWNER, lane=META, words="meta work", source="C1/m.0")
        spent_m = Run(
            id="run-90", wait=None, role="builder", about="ask-meta", lane=META, dollars=0.2, finished=story.at
        )
        raise_m = Raise(
            id="dec-90",
            wait=OWNER,
            ask="ask-meta",
            lane=META,
            doc={},
            key="meta",
            day=today(story.at, NY),
            amount=0.15,
            label="Raise $0 today",
        )
        state = story.state.put(ask_m, spent_m, raise_m)
        for n in range(meta_held):
            tid, rid = f"task-{100 + n}", f"run-{100 + n}"
            held_data = {"run": rid, "role": "builder", "about": tid, "lane": META}
            state = state.put(
                Task(id=tid, wait=until(rid), ask="ask-meta", lane=META, brief=f"meta {n}"),
                Run(id=rid, wait=until(BUDGET), role="builder", about=tid, lane=META, held=held_data),
            )
        if extra_slot_held:
            t_run = Task(id="task-200", wait=until("run-200"), ask=ask_p, lane="lane-1", brief="running")
            r_run = Run(id="run-200", wait=until("run-200"), role="builder", about="task-200", lane="lane-1")
            t_wait = Task(id="task-201", wait=until("run-201"), ask=ask_p, lane="lane-1", brief="waiting")
            held_p = {"run": "run-201", "role": "builder", "about": "task-201", "lane": "lane-1"}
            r_wait = Run(
                id="run-201", wait=until("run-200"), role="builder", about="task-201", lane="lane-1", held=held_p
            )
            state = state.put(t_run, r_run, t_wait, r_wait)
        counts: dict[type, int] = defaultdict(int)
        real_of = State.of

        def counted(self: State, cls: type) -> object:
            counts[cls] += 1
            return real_of(self, cls)

        monkeypatch.setattr(State, "of", counted)
        ev = Event(state.seq + 1, story.at, "run.alive", "run-3", {})
        after, _ = gate(state, state, ev, [])
        monkeypatch.undo()
        assert len([r for r in after.live(Run) if r.held is not None]) == meta_held + int(extra_slot_held)
        assert "$0.20" in after["dec-90"].doc["blocks"][0]["happened"]
        assert after["run-100"] is state["run-100"]
        if extra_slot_held:
            assert after["run-201"] is state["run-201"]
        return counts[Run], counts[Raise]

    one = run_gate(1)
    sixteen = run_gate(15, extra_slot_held=True)
    assert sixteen == one == (0, 0)


def test_gate_mixed_pass_preserves_holds_midpass_releases_and_raises() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY, caps=1)
    lanes = (
        Lane(id="lane-0", wait=OWNER, channel="C0", rank=0),
        Lane(id="lane-1", wait=OWNER, channel="C1", rank=1),
        Lane(id="lane-2", wait=OWNER, channel="C2", rank=2),
        Lane(id="lane-3", wait=OWNER, channel="C3", rank=2),
    )
    asks = (
        Ask(id="ask-0", wait=OWNER, lane="lane-0", words="inc", source="C0/1.0"),
        Ask(id="ask-1", wait=OWNER, lane="lane-1", words="pri", source="C1/1.0"),
        Ask(id="ask-2", wait=OWNER, lane="lane-2", words="alpha", source="C2/1.0"),
        Ask(id="ask-m", wait=OWNER, lane=META, words="meta", source="CM/1.0"),
    )
    prior = (
        Run(id="run-1", wait=None, role="builder", about="ask-1", lane="lane-1", dollars=2.0, finished=story.at),
        Run(id="run-2", wait=None, role="builder", about="ask-m", lane=META, dollars=0.2, finished=story.at),
    )
    specs = (
        ("task-10", "run-10", "ask-0", "lane-0", 0, 0.0, {}),
        ("task-11", "run-11", "ask-0", "lane-0", 0, 0.0, {}),
        ("task-20", "run-20", "ask-1", "lane-1", 1, 0.0, {}),
        ("task-30", "run-30", "ask-2", "lane-2", 2, 1.0, {"node": "work"}),
        ("task-31", "run-31", "ask-2", "lane-3", 2, 0.0, {}),
        ("task-40", "run-40", "ask-m", META, 2, 0.0, {}),
    )
    state = story.state.put(*lanes, *asks, *prior)
    for tid, rid, aid, lid, rnk, usd, needs in specs:
        held_data = {"run": rid, "role": "builder", "about": tid, "lane": lid}
        state = state.put(
            Task(id=tid, wait=until(rid), ask=aid, lane=lid, brief=tid, rank=rnk, needs=needs),
            Run(id=rid, wait=until(BUDGET), role="builder", about=tid, lane=lid, dollars=usd, held=held_data),
        )
    ev = Event(state.seq + 1, story.at, "run.alive", "run-1", {})
    after, effects = gate(state, state, ev, [])

    assert {e.data["run"] for e in effects if e.kind == "run.start"} == {"run-10", "run-30"}
    assert after["run-10"].held is None and after["run-30"].held is None
    assert after["run-11"].held is not None and after["run-11"].wait == until("run-10")
    assert after["run-20"].held is not None and after["run-20"].wait == until(BUDGET)
    assert after["run-31"].held is not None and after["run-31"].wait == until(BUDGET)
    assert after["run-40"].held is not None and after["run-40"].wait == until(BUDGET)
    raises = {r.key: r for r in after.live(Raise)}
    assert set(raises) == {"1", "ask-2", "meta"}
    assert "$2.00" in raises["1"].doc["blocks"][0]["happened"]
    assert "$1.00" in raises["ask-2"].doc["blocks"][0]["happened"]
    assert "$0.20" in raises["meta"].doc["blocks"][0]["happened"]
    assert not after.defects


def test_model_free_drive_check_jobs_bypass_spend_gating_without_exempting_other_jobs() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings=CAPPED, meta=0.15, zone=NY, caps=10, job_caps=2)
    story("lane.configured", "lane-a", channel="C1")
    drive = {
        "deliverable": "Alpha check",
        "items": [
            {
                "id": "w1",
                "worker": "builder",
                "brief": "produce result",
                "checks": [{"id": "c1", "command": "true"}],
            },
            {"id": "j1", "worker": "job", "brief": "work job", "command": "true", "after": ["w1"]},
            {"id": "v1", "worker": "review", "brief": "review result", "after": ["w1"]},
        ],
    }
    story("drive.started", "lane-a", drive=drive)
    seq_a = story.state.seq
    ask_a, t_w1, t_chk = f"ask-{seq_a}", f"task-{seq_a}.w1", f"task-{seq_a}.w1.check.c1"
    r_w1 = next(r.id for r in story.state.live(Run) if r.about == t_w1)

    eff_chk = story("run.ended", r_w1, outcome="ok", dollars=1.0)
    assert any(e.kind == "run.start" and e.data["about"] == t_chk for e in eff_chk)
    r_chk = next(r for r in story.state.live(Run) if r.about == t_chk)
    assert r_chk.held is None and stopped(story.state, r_chk, story.at) is None
    assert list(story.state.live(Raise)) == []

    eff_next = story("run.ended", r_chk.id, outcome="ok")
    assert not [e for e in eff_next if e.kind == "run.start"]
    story("task", ask_a, brief="standalone job", role=JOB, needs={"command": "true", "host": "box"})
    t_job = f"task-{story.state.seq}"
    for tid in (f"task-{seq_a}.j1", f"task-{seq_a}.v1", t_job):
        held = next(r for r in story.state.live(Run) if r.about == tid)
        assert held.held is not None and held.wait == until(BUDGET)
    raises = list(story.state.live(Raise))
    assert len(raises) == 1 and raises[0].key == ask_a and raises[0].amount == 1.0


def test_separate_drive_other_and_meta_base_ceilings_preserve_raises_and_saved_state(tmp_path: Path) -> None:
    import json

    from cc_unichat.log import Log
    from cc_unichat.spend import ceiling

    db = tmp_path / "budget.db"
    log, state, at = Log(db), State(), 100.0

    def step(kind: str, subject: str, data: dict[str, object], ts: float | None = None) -> list[Effect]:
        nonlocal state
        state, box = log.append(state, at if ts is None else ts, kind, subject, data)
        return [e for _, e in box]

    # Pre-upgrade old budget.configured event and saved state without drive / meta_base load cleanly.
    old_cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": NY, "caps": 10}
    step("budget.configured", BUDGET, old_cfg)
    raw_row = json.loads(log.db.execute("select data from subjects where id = ?", (BUDGET,)).fetchone()[0])
    raw_row.pop("drive", None)
    raw_row.pop("meta_base", None)
    saved_schema = json.loads(log.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved_schema["Budget"].pop("drive", None)
    saved_schema["Budget"].pop("meta_base", None)
    with log.db:
        log.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_row), BUDGET))
        log.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema),))
    log.db.close()

    log = Log(db)
    loaded = log.replay()
    assert loaded == log.replay(rebuild=True)
    assert loaded[BUDGET].drive is None and loaded[BUDGET].meta_base is None
    state = loaded

    # Separate drive ($7000), non-drive rank 2 ($3500), and meta base ($525) via shallow merge + budget.configured.
    cfg = DEFAULT | {"drive": 7000, "meta_base": 525, "zone": NY, "caps": 10}
    step("budget.configured", BUDGET, cfg)
    assert state[BUDGET].ceilings == {"0": 5000.0, "1": 3000.0, "2": 3500.0}
    assert state[BUDGET].drive == 7000.0 and state[BUDGET].meta_base == 525.0

    # Meta stops at $525 base; approving its $525 Raise lifts meta to $1050 today only.
    step("owner.said", "CM/1.0", {"text": "meta work", "channel": "CM"})
    ask_m = f"ask-{state.seq}"
    step("judge.answered", ask_m, {"question": "route", "lane": META, "channel": "CM"})
    step("run.ended", state[META].run, {"outcome": "ok", "dollars": 525.0})
    step("task", ask_m, {"brief": "meta task"})
    r_m = next(r for r in state.live(Run) if r.about == f"task-{state.seq}")
    assert r_m.held is not None and r_m.wait == until(BUDGET)
    raise_m = next(r for r in state.live(Raise) if r.key == "meta")
    assert raise_m.amount == 525.0 and raise_m.label == "Raise $525 today"
    released = step("decision.answered", raise_m.id, {"answer": raise_m.label})
    assert any(e.kind == "run.start" and e.data["run"] == r_m.id for e in released)
    step("run.ended", r_m.id, {"outcome": "ok", "dollars": 100.0})

    # Non-drive rank 2 stops at $3500 (including $625 rank-2 meta spend), not $7000.
    step("owner.said", "C3/1.0", {"text": "other work", "channel": "C3"})
    ask_o = f"ask-{state.seq}"
    step("judge.answered", ask_o, {"question": "route", "lane": "lane-other", "channel": "C3"})
    step("run.ended", state["lane-other"].run, {"outcome": "ok", "dollars": 2875.0})
    step("task", ask_o, {"brief": "other task"})
    r_o = next(r for r in state.live(Run) if r.about == f"task-{state.seq}")
    assert r_o.held is not None and r_o.wait == until(BUDGET)
    raise_o = next(r for r in state.live(Raise) if r.key == "2")
    assert raise_o.amount == 3500.0 and raise_o.label == "Raise $3,500 today"

    # Two drives each get an independent $7000 ceiling unaffected by other ($3500).
    asks: dict[str, str] = {}
    for lid, ch, name in (("lane-a", "C1", "Alpha"), ("lane-b", "C2", "Beta")):
        step("lane.configured", lid, {"channel": ch})
        drive = {
            "deliverable": name,
            "items": [
                {"id": "w1", "worker": "builder", "brief": "part 1"},
                {"id": "w2", "worker": "builder", "brief": "part 2", "after": ["w1"]},
            ],
        }
        step("drive.started", lid, {"drive": drive})
        asks[name] = f"ask-{state.seq}"
    ask_a, ask_b = asks["Alpha"], asks["Beta"]
    r_a1 = next(r.id for r in state.live(Run) if r.about == f"task-{ask_a.split('-')[1]}.w1")
    eff_a2 = step("run.ended", r_a1, {"outcome": "ok", "dollars": 3500.0})
    assert any(e.kind == "run.start" and e.data["about"] == f"task-{ask_a.split('-')[1]}.w2" for e in eff_a2)
    r_a2 = next(r.id for r in state.live(Run) if r.about == f"task-{ask_a.split('-')[1]}.w2")
    step("run.ended", r_a2, {"outcome": "ok", "dollars": 3500.0})
    step("task", ask_a, {"brief": "part 3"})
    r_a3 = next(r for r in state.live(Run) if r.about == f"task-{state.seq}")
    assert r_a3.held is not None and r_a3.wait == until(BUDGET)
    raise_a = next(r for r in state.live(Raise) if r.key == ask_a)
    assert raise_a.amount == 7000.0 and raise_a.label == "Raise $7,000 today"

    r_b1 = next(r.id for r in state.live(Run) if r.about == f"task-{ask_b.split('-')[1]}.w1")
    eff_b2 = step("run.ended", r_b1, {"outcome": "ok", "dollars": 3500.0})
    assert any(e.kind == "run.start" and e.data["about"] == f"task-{ask_b.split('-')[1]}.w2" for e in eff_b2)

    caps = summary(state, at)["ceilings"]
    assert caps["incident"] == pytest.approx([0.0, 5000.0])
    assert caps["priority"] == pytest.approx([0.0, 3000.0])
    assert caps["other"] == pytest.approx([3500.0, 3500.0])
    assert caps[f"drive Alpha ({ask_a})"] == pytest.approx([7000.0, 7000.0])
    assert caps[f"drive Beta ({ask_b})"] == pytest.approx([3500.0, 7000.0])
    assert caps["meta"] == pytest.approx([625.0, 1050.0])

    # Raising rank 2 ("other") today does not alter meta_base ($525 + $525 today); midnight resets raises.
    step("decision.answered", raise_o.id, {"answer": raise_o.label})
    assert ceiling(state, "2", at) == 7000.0 and ceiling(state, "meta", at) == 1050.0
    assert log.replay() == log.replay(rebuild=True) == state
    next_day = state[BUDGET].wait.deadline
    step("deadline.fired", BUDGET, {"deadline": next_day}, ts=next_day)
    assert log.replay() == state
    rebuilt = log.replay(rebuild=True)
    assert rebuilt[BUDGET] == state[BUDGET]
    for cur in (state, rebuilt):
        assert ceiling(cur, ask_a, next_day) == 7000.0
        assert ceiling(cur, ask_b, next_day) == 7000.0
        assert ceiling(cur, "2", next_day) == 3500.0
        assert ceiling(cur, "meta", next_day) == 525.0
    assert not state.defects
    log.db.close()


def test_gate_bounds_to_open_work_current_day_and_held_ancestry(monkeypatch: pytest.MonkeyPatch) -> None:
    day1 = datetime(2026, 3, 7, 12, 0, tzinfo=ZoneInfo(NY)).timestamp()
    old_at = day1 - 3 * 86400
    old_day, cur_day, next_day = today(old_at, NY), today(day1, NY), bounds(day1, NY)[1]
    history = [
        Lane(id="lane-old", wait=OWNER, channel="C9"),
        Ask(id="ask-old", wait=None, lane="lane-old", words="old drive", source="C9/1.0"),
        *(
            Task(
                id=f"task-old-{i}",
                wait=None,
                ask="ask-old",
                lane="lane-old",
                brief="old",
                outcome="ok",
                needs={"node": "work"} if i == 0 else {},
                after=(f"task-old-{i - 1}",) if i else (),
            )
            for i in range(80)
        ),
        *(
            Run(
                id=f"run-old-{i}",
                wait=None,
                role="builder",
                about=f"task-old-{i}",
                lane="lane-old",
                dollars=99.0,
                outcome="ok",
                finished=old_at,
            )
            for i in range(80)
        ),
        *(
            Raise(
                id=f"dec-old-{i}",
                wait=OWNER if i == 0 else None,
                ask="ask-old",
                lane="lane-old",
                doc={},
                key="2",
                day=old_day,
                amount=1.0,
                label="Raise $1 today",
                answer=None if i == 0 else "Raise $1 today",
            )
            for i in range(40)
        ),
    ]
    current = [
        Budget(id=BUDGET, wait=Wait(deadline=next_day), ceilings=CAPPED, meta=0.15, zone=NY, caps=1),
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-cur", wait=OWNER, lane="lane-a", words="cur drive", source="C1/1.0"),
        Task(id="task-10", wait=None, ask="ask-cur", lane="lane-a", brief="root", outcome="ok", needs={"node": "work"}),
        Task(id="task-11", wait=None, ask="ask-cur", lane="lane-a", brief="mid", outcome="ok", after=("task-10",)),
        Run(
            id="run-10",
            wait=None,
            role="builder",
            about="task-10",
            lane="lane-a",
            dollars=0.5,
            outcome="ok",
            finished=day1,
        ),
    ]
    base = replace(State().put(*history, *current), seq=100)

    gen_calls: list[set[str]] = []
    real_gens = host_mod.generations

    def bounded_gens(state: State, tasks: object = None) -> dict[str, int]:
        assert tasks is not None, "unbounded generations() scan"
        items = list(tasks)  # type: ignore[arg-type]
        gen_calls.append({t.id for t in items})
        return real_gens(state, items)

    def fail_scan(*_: object, **__: object) -> object:
        raise AssertionError("unrelated history scanned via State.of")

    monkeypatch.setattr(State, "of", fail_scan)
    monkeypatch.setattr(host_mod, "generations", bounded_gens)

    # 1. Early return ignores old raises (even an open raise from a prior day) with zero scans.
    s0, eff0 = gate(base, base, Event(101, day1, "run.alive", "run-10", {}), [])
    assert s0 is base and eff0 == [] and gen_calls == []

    # 2. Held starts compute generations only for held task ancestry, starting deeper task-13 before task-12.
    t_shallow = Task(id="task-12", wait=until("run-12"), ask="ask-cur", lane="lane-a", brief="shallow")
    t_deep = Task(id="task-13", wait=until("run-13"), ask="ask-cur", lane="lane-a", brief="deep", after=("task-11",))
    h12 = {"run": "run-12", "role": "builder", "about": "task-12", "lane": "lane-a"}
    h13 = {"run": "run-13", "role": "builder", "about": "task-13", "lane": "lane-a"}
    r_shallow = Run(id="run-12", wait=until(BUDGET), role="builder", about="task-12", lane="lane-a", held=h12)
    r_deep = Run(id="run-13", wait=until(BUDGET), role="builder", about="task-13", lane="lane-a", held=h13)
    s1, eff1 = gate(base, base.put(t_shallow, t_deep, r_shallow, r_deep), Event(102, day1, "task", "task-13", {}), [])
    assert [e.data["run"] for e in eff1 if e.kind == "run.start"] == ["run-13"]
    assert s1["run-13"].held is None and s1["run-12"].held is not None and s1["run-12"].wait == until("run-13")
    assert gen_calls == [{"task-12", "task-13"}]

    # 3. Current-day ceiling holds run-12, posts and redraws today's Raise, then releases once raised.
    s2 = s1.put(
        replace(s1["run-13"], wait=None, outcome="ok", dollars=0.5, finished=day1),
        replace(s1["task-13"], wait=None, outcome="ok"),
    )
    s3, eff3 = gate(s1, s2, Event(103, day1, "run.ended", "run-13", {}), [])
    assert s3["run-12"].held is not None and s3["run-12"].wait == until(BUDGET)
    raise_cur = next(r for r in s3.live(Raise) if r.key == "ask-cur")
    assert raise_cur.day == cur_day and any(e.kind == "publish" for e in eff3)

    s4 = s3.put(
        Run(
            id="run-14",
            wait=None,
            role="builder",
            about="task-10",
            lane="lane-a",
            dollars=0.25,
            outcome="ok",
            finished=day1,
        )
    )
    s5, _ = gate(s3, s4, Event(104, day1, "run.ended", "run-14", {}), [])
    assert "$1.25" in s5[raise_cur.id].doc["blocks"][0]["happened"]

    s6 = s5.put(replace(s5[raise_cur.id], wait=None, answer=raise_cur.label))
    s7, eff7 = gate(s5, s6, Event(105, day1, "decision.answered", raise_cur.id, {}), [])
    assert [e.data["run"] for e in eff7 if e.kind == "run.start"] == ["run-12"] and s7["run-12"].held is None

    # 4. Day rollover across DST midnight clears prior-day spend/raises and releases run-12 without scanning history.
    s_roll, eff_roll = gate(s3, s3, Event(106, next_day, "deadline.fired", BUDGET, {}), [])
    assert [e.data["run"] for e in eff_roll if e.kind == "run.start"] == ["run-12"] and s_roll["run-12"].held is None


def test_record_bounds_session_peers_to_matching_session(monkeypatch: pytest.MonkeyPatch) -> None:
    unrelated = [
        Run(
            id=f"run-other-{i}",
            wait=None,
            role="builder",
            about=f"task-{i}",
            lane="lane-old",
            session=f"sess-other-{i}",
            dollars=9.0,
            tokens={"opus/input": 900},
            outcome="ok",
            started=float(i),
            finished=float(i + 1),
        )
        for i in range(1, 101)
    ]
    r1 = Run(
        id="run-1",
        wait=None,
        role="builder",
        about="task-a",
        lane="lane-a",
        session="sess-1",
        dollars=1.0,
        tokens={"opus/input": 100},
        outcome="ok",
        started=1.0,
        finished=2.0,
    )
    r2 = Run(id="run-2", wait=Wait(deadline=60.0), role="builder", about="task-a", lane="lane-a", started=3.0)
    r3 = Run(
        id="run-3", wait=None, role="builder", about="task-a", lane="lane-a", outcome="ok", started=5.0, finished=6.0
    )
    before = State().put(*unrelated, r1, r2, r3)
    assert before.subjects.links == Subjects(dict(before.subjects)).links

    def fail_scan(*_: object, **__: object) -> object:
        raise AssertionError("unrelated history traversed")

    monkeypatch.setattr(State, "of", fail_scan)
    monkeypatch.setattr(Subjects, "values", fail_scan)

    ended = before.put(replace(r2, wait=None, outcome="ok", finished=4.0))
    ev = Event(200, 4.0, "run.ended", "run-2", {"dollars": 2.5, "tokens": {"opus/input": 250}, "session": "sess-1"})
    after, _ = record(before, ended, ev, [])
    assert after["run-2"].dollars == 1.5 and after["run-2"].tokens == {"opus/input": 150}
    assert after.subjects.links == Subjects(dict(after.subjects)).links

    late = {"dollars": 4.0, "tokens": {"opus/input": 400}, "session": "sess-1"}
    after2, _ = record(after, after, Event(201, 7.0, "run.usage", "run-3", late), [])
    assert after2["run-3"].dollars == 1.5 and after2["run-3"].tokens == {"opus/input": 150}
