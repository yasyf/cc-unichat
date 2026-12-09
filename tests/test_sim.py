from __future__ import annotations

from pathlib import Path

import pytest

from cc_unichat.model import OWNER, Run
from cc_unichat.sim import Scenario, play
from cc_unichat.sim.grade import grade

pytestmark = pytest.mark.anyio
SCENARIOS = sorted((Path(__file__).parent.parent / "scenarios").glob("*.toml"))


@pytest.mark.parametrize("path", SCENARIOS, ids=lambda path: path.stem)
async def test_a_scenario_meets_what_it_expects(path: Path, tmp_path: Path) -> None:
    scenario = Scenario.load(path)
    assert grade(scenario, await play(scenario, tmp_path)) == []


async def test_a_twice_silent_owner_tallies_a_stall_that_earns_meta_work(tmp_path: Path) -> None:
    trace = await play(Scenario.load(Path(__file__).parent.parent / "scenarios/silent-owner.toml"), tmp_path)
    assert trace.state["ask-1"].wait == OWNER
    assert [event.kind for event in trace.events] == [
        "owner.said",
        "reacted",
        "judge.answered",
        "titled",
        "run.ended",
        "run.ended",
        "judge.answered",
        "titled",
        "titled",
        "run.ended",
        "say",
        "run.ended",
        "post.published",
        "judge.answered",
    ]


async def test_a_missed_expectation_is_named(tmp_path: Path) -> None:
    scenario = Scenario(
        name="strict",
        events=[{"kind": "owner.said", "subject": "C1/1.0", "data": {"text": "hi"}}],
        judge=[{"lane": "lane-a"}],
        turns=[{"role": "owner", "dollars": 3.0}, {"role": "owner"}],
        expect={"dollars": 1, "model_calls": 1, "closed": ["ask-1"], "answer_s": -1},
    )
    assert grade(scenario, await play(scenario, tmp_path)) == [
        "no defects",
        "answer_s",
        "dollars",
        "model_calls",
        "closed",
    ]


async def test_an_undone_decision_stops_the_task_and_run_it_started(tmp_path: Path) -> None:
    scenario = Scenario.load(Path(__file__).parent.parent / "scenarios/slack-transport.toml")
    trace = await play(scenario, tmp_path)
    assert grade(scenario, trace) == []
    task, stopped = trace.state["task-21"], trace.state["run-21"]
    assert (task.open, task.outcome, task.why) == (False, "stopped", "owner undid dec-7")
    assert (stopped.open, stopped.outcome, stopped.result) == (
        False,
        "stopped",
        "stopped by its lane: owner undid dec-7",
    )


async def test_curate_scenario_records_fresh_brief_and_runs_a_second_owner_turn(tmp_path: Path) -> None:
    scenario = Scenario.load(Path(__file__).parent.parent / "scenarios/curate.toml")
    trace = await play(scenario, tmp_path)
    assert grade(scenario, trace) == []
    lane = trace.state["lane-curate"]
    assert lane.brief == "Phase one complete; ready for phase two." and lane.curated > 0.0
    assert len([r for r in trace.state.of(Run) if r.role == "owner" and r.about == "lane-curate"]) == 2
