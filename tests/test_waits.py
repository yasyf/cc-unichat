from __future__ import annotations

import asyncio
import json
import select
import time
from dataclasses import dataclass
from pathlib import Path
from random import Random
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, pages, run, waits
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import BOX, JOB, lane_caps
from cc_unichat.log import Log
from cc_unichat.model import Ask, Decision, Effect, Event, Run, State, Task, until
from cc_unichat.reduce import reduce
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story
from tests.test_run import dead, fakes, judge, publish, react, settle, ticking, title
from tests.walk import CEILINGS, closed, moves, spending

pytestmark = pytest.mark.anyio
_ = fakes


@pytest.fixture(autouse=True)
def linux_watch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)


def card_doc(title_text: str = "Pick a direction") -> dict[str, Any]:
    return {
        "title": title_text,
        "blocks": [
            {"kind": "story", "happened": "Two options exist.", "matters": "Downstream work depends on it."},
            {
                "kind": "options",
                "options": [
                    {"label": "Option A", "detail": "Fast path", "cost": "low"},
                    {"label": "Option B", "detail": "Safe path", "cost": "med"},
                ],
                "recommended": "Option A",
                "reason": "Meets the constraint directly.",
            },
        ],
    }


def setup_story(**budget_overrides: Any) -> tuple[Story, str]:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | budget_overrides))
    story("owner.said", "C1/1.0", text="drive research", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("say", "ask-2", doc={"title": "Started", "blocks": [{"kind": "text", "text": "Starting drive."}]})
    story("run.ended", "run-3", outcome="ok")
    assert story.state["lane-a"].run is None
    return story, "ask-2"


def assert_sound(state: State) -> None:
    assert dangling(state) == []
    assert stalled(state) == []


def test_offline_acceptance_sibling_advances_while_card_waits_and_worker_yields() -> None:
    story, ask = setup_story(caps=10, job_caps=30)

    # Open a decision card on ask-2.
    story("decide", ask, doc=card_doc())
    dec = f"dec-{story.state.seq}"
    assert story.state[dec].open
    assert_sound(story.state)

    # Task explicitly waiting on dec stays parked; independent sibling and research worker both start.
    eff_dep = story("task", ask, brief="gated on decision", role="research", needs={"after": [dec]})
    t_dep = f"task-{story.state.seq}"
    assert not [e for e in eff_dep if e.kind == "run.start"]
    assert story.state[t_dep].wait == until(dec)
    assert not waits.ready(story.state, story.state[t_dep])

    eff_res = story("task", ask, brief="research item", role="research")
    t_res = f"task-{story.state.seq}"
    r_res1 = next(e.data["run"] for e in eff_res if e.kind == "run.start" and e.data["about"] == t_res)

    eff_sib = story("task", ask, brief="independent sibling", role="builder")
    t_sib = f"task-{story.state.seq}"
    r_sib = next(e.data["run"] for e in eff_sib if e.kind == "run.start" and e.data["about"] == t_sib)
    assert_sound(story.state)

    # Research worker files an experiment as a computational job item and yields.
    eff_job = story(
        "task",
        ask,
        brief="measure p99",
        role=JOB,
        run=r_res1,
        needs={"command": "bench --runs 100", "host": BOX, "yield": True},
    )
    t_job = f"task-{story.state.seq}"
    r_job = next(e.data["run"] for e in eff_job if e.kind == "run.start" and e.data["about"] == t_job)
    assert story.state[t_job].role == JOB and story.state[t_job].needs["for"] == t_res
    assert t_job in waits.deps(story.state[t_res])
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 1
    assert_sound(story.state)

    # Yielding worker run exits: occupies 0 agent/local slots while waiting, does NOT wake coordinator.
    story.at = 10.0
    eff_yield_end = story("run.ended", r_res1, outcome="ok", result="Filed experiment; waiting on p99")
    assert not [e for e in eff_yield_end if e.kind == "run.start" and e.data["role"] == "owner"]
    assert story.state["lane-a"].run is None
    assert story.state[t_res].open and story.state[t_res].wait == until(t_job)
    assert not any(r.about == t_res for r in story.state.live(Run))
    assert lane_caps(story.state, story.state["lane-a"])["local"]["in_use"] == 0
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 1
    assert_sound(story.state)

    # Independent sibling finishes while dec waits and t_res is still yielded.
    story.at = 20.0
    story("run.ended", r_sib, outcome="ok", result="sibling done")
    assert not story.state[t_sib].open and story.state[t_sib].outcome == "ok"
    assert story.state[t_dep].wait == until(dec) and story.state[t_res].wait == until(t_job)
    # Close the coordinator wake triggered by the sibling so we can observe the job completion cleanly.
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert story.state["lane-a"].run is None
    assert_sound(story.state)

    # Experiment job finishes ok -> deterministically resumes ONLY t_res with durable evidence, no coordinator wake.
    story.at = 30.0
    eff_done = story("run.ended", r_job, outcome="ok", result="p99=8.1ms, throughput=52k/s")
    started = [(e.data["role"], e.data["about"]) for e in eff_done if e.kind == "run.start"]
    assert started == [("research", t_res)]
    assert story.state["lane-a"].run is None
    assert story.state[t_dep].wait == until(dec)
    r_res2 = next(e.data["run"] for e in eff_done if e.kind == "run.start")
    proj = run.projection(story.state, t_res)
    assert proj["earlier_runs"] == [
        {"run": r_res1, "outcome": "ok", "result": "Filed experiment; waiting on p99", "progress": None}
    ]
    assert proj["evidence"] == [
        {
            "id": t_job,
            "kind": "task",
            "role": JOB,
            "title": "measure p99",
            "outcome": "ok",
            "run": r_job,
            "result": "p99=8.1ms, throughput=52k/s",
        }
    ]
    assert_sound(story.state)

    # Resumed research item finishes -> closes t_res and wakes coordinator.
    story.at = 40.0
    eff_res2_end = story("run.ended", r_res2, outcome="ok", result="Confirmed hypothesis with p99=8.1ms")
    assert not story.state[t_res].open and story.state[t_res].outcome == "ok"
    assert any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_res2_end)
    assert story.state[t_dep].wait == until(dec)
    assert_sound(story.state)

    # Answering dec wakes ONLY the explicitly dependent task with dec's durable answer in evidence.
    story.at = 50.0
    eff_ans = story("decision.answered", dec, answer="Option A")
    dep_starts = [e for e in eff_ans if e.kind == "run.start" and e.data["about"] == t_dep]
    assert len(dep_starts) == 1
    dep_proj = run.projection(story.state, t_dep)
    assert dep_proj["evidence"] == [
        {"id": dec, "kind": "decision", "title": "Pick a direction", "answer": "Option A", "picked": []}
    ]
    assert_sound(story.state)


def test_yielding_capped_worker_frees_agent_slot_for_sibling_and_requeues_deterministically() -> None:
    story, ask = setup_story(caps=1, job_caps=30)

    eff1 = story("task", ask, brief="worker 1", role="builder")
    t1 = f"task-{story.state.seq}"
    r1 = next(e.data["run"] for e in eff1 if e.kind == "run.start")

    eff2 = story("task", ask, brief="sibling 2", role="builder")
    t2 = f"task-{story.state.seq}"
    assert not [e for e in eff2 if e.kind == "run.start"]
    assert story.state[t2].wait == until(r1)

    # Worker 1 yields to a box job: job runs in shared job pool even with agent cap=1 full.
    eff_j = story(
        "task", ask, brief="exp 1", role=JOB, run=r1, needs={"command": "echo 42", "host": BOX, "yield": True}
    )
    t_job = f"task-{story.state.seq}"
    r_job = next(e.data["run"] for e in eff_j if e.kind == "run.start")
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 1, "cap": 1, "scope": "lane"}
    assert lane_caps(story.state, story.state["lane-a"])["jobs"] == {"in_use": 1, "cap": 30, "scope": "shared"}

    # Worker 1's run exits -> frees the 1 agent slot -> sibling 2 immediately starts!
    eff_y = story("run.ended", r1, outcome="ok", result="yielding")
    r2 = next(e.data["run"] for e in eff_y if e.kind == "run.start" and e.data["about"] == t2)
    assert story.state[t1].open and story.state[t1].wait == until(t_job)
    assert story.state["lane-a"].run is None
    assert_sound(story.state)

    # Experiment succeeds while sibling 2 still occupies the 1 agent slot -> t1 requeues on agent slot.
    eff_jd = story("run.ended", r_job, outcome="ok", result="val=42")
    assert not [e for e in eff_jd if e.kind == "run.start"]
    assert story.state[t1].wait == until(r2)
    assert story.state["lane-a"].run is None
    assert_sound(story.state)

    # Sibling 2 finishes -> t1 deterministically takes the freed agent slot with evidence!
    eff_s2 = story("run.ended", r2, outcome="ok", result="sibling done")
    assert any(e.kind == "run.start" and e.data["about"] == t1 for e in eff_s2)
    assert run.projection(story.state, t1)["evidence"][0]["result"] == "val=42"
    assert_sound(story.state)


def test_multi_round_yield_and_parallel_fanout_experiments() -> None:
    story, ask = setup_story(caps=4, job_caps=10)
    eff = story("task", ask, brief="multi-round research", role="research")
    t_res = f"task-{story.state.seq}"
    r1 = next(e.data["run"] for e in eff if e.kind == "run.start")

    # Worker files TWO parallel experiments before exiting.
    eff_j1 = story("task", ask, brief="exp A", role=JOB, run=r1, needs={"command": "echo A", "yield": True})
    j1, rj1 = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j1 if e.kind == "run.start")
    eff_j2 = story("task", ask, brief="exp B", role=JOB, run=r1, needs={"command": "echo B", "yield": True})
    j2, rj2 = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j2 if e.kind == "run.start")

    story("run.ended", r1, outcome="ok", result="filed A and B")
    assert story.state[t_res].wait == until(j1, j2)
    assert_sound(story.state)

    # Completing only exp A keeps t_res waiting on exp B without dangling on j1.
    eff_a = story("run.ended", rj1, outcome="ok", result="res-A")
    assert not [e for e in eff_a if e.kind == "run.start"]
    assert story.state[t_res].wait == until(j2)
    assert_sound(story.state)

    # Completing exp B resumes t_res ONCE with both results as evidence.
    eff_b = story("run.ended", rj2, outcome="ok", result="res-B")
    r2 = next(e.data["run"] for e in eff_b if e.kind == "run.start" and e.data["about"] == t_res)
    ev2 = run.projection(story.state, t_res)["evidence"]
    assert [(x["id"], x["result"]) for x in ev2] == [(j1, "res-A"), (j2, "res-B")]

    # Second round yield from resumed run r2.
    eff_j3 = story("task", ask, brief="exp C", role=JOB, run=r2, needs={"command": "echo C", "yield": True})
    j3, rj3 = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j3 if e.kind == "run.start")
    story("run.ended", r2, outcome="ok", result="need follow-up C")
    assert story.state[t_res].wait == until(j3)
    eff_c = story("run.ended", rj3, outcome="ok", result="res-C")
    r3 = next(e.data["run"] for e in eff_c if e.kind == "run.start" and e.data["about"] == t_res)
    proj3 = run.projection(story.state, t_res)
    assert [x["run"] for x in proj3["earlier_runs"]] == [r1, r2]
    assert [(x["id"], x["result"]) for x in proj3["evidence"]] == [(j1, "res-A"), (j2, "res-B"), (j3, "res-C")]

    # Final completion closes t_res and wakes coordinator.
    eff_fin = story("run.ended", r3, outcome="ok", result="done")
    assert not story.state[t_res].open and story.state[t_res].outcome == "ok"
    assert any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_fin)
    assert_sound(story.state)


def test_fast_job_finishes_before_yielding_run_exits() -> None:
    story, ask = setup_story(caps=4, job_caps=10)

    # Case A: fast job succeeds while yielding run is still open.
    eff = story("task", ask, brief="fast ok", role="research")
    t1, r1 = f"task-{story.state.seq}", next(e.data["run"] for e in eff if e.kind == "run.start")
    eff_j = story("task", ask, brief="instant", role=JOB, run=r1, needs={"command": "true", "yield": True})
    rj1 = next(e.data["run"] for e in eff_j if e.kind == "run.start")

    eff_jd = story("run.ended", rj1, outcome="ok", result="instant=1")
    # No double-start while r1 is still open.
    assert not [e for e in eff_jd if e.kind == "run.start" and e.data["about"] == t1]
    assert_sound(story.state)

    eff_r1 = story("run.ended", r1, outcome="ok", result="yielding")
    assert any(e.kind == "run.start" and e.data["about"] == t1 for e in eff_r1)
    assert run.projection(story.state, t1)["evidence"][0]["result"] == "instant=1"
    assert_sound(story.state)

    # Case B: fast job fails while yielding run is still open.
    eff2 = story("task", ask, brief="fast fail", role="research")
    t2, r2 = f"task-{story.state.seq}", next(e.data["run"] for e in eff2 if e.kind == "run.start")
    eff_j2 = story("task", ask, brief="boom", role=JOB, run=r2, needs={"command": "false", "yield": True})
    j2, rj2 = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j2 if e.kind == "run.start")

    story("run.ended", rj2, outcome="failed", result="exit 1")
    assert not story.state[t2].open and story.state[t2].outcome == "blocked"
    assert story.state[t2].why == f"dependency {j2} failed"
    assert_sound(story.state)
    story("run.ended", r2, outcome="ok", result="yielding")
    assert not story.state[t2].open and story.state[t2].outcome == "blocked"
    assert_sound(story.state)


def test_decision_withdrawal_and_undo_never_blindly_wake_dependents() -> None:
    story, ask = setup_story(caps=1, job_caps=10)

    # 1. Withdrawal blocks direct and transitive dependents without starting any run.
    story("decide", ask, doc=card_doc("Card 1"))
    dec1 = f"dec-{story.state.seq}"
    story("task", ask, brief="dep on card 1", role="builder", needs={"after": [dec1]})
    t_dep = f"task-{story.state.seq}"
    story("task", ask, brief="downstream of dep", role="builder", needs={"after": [t_dep]})
    t_down = f"task-{story.state.seq}"
    eff_sib = story("task", ask, brief="sibling", role="builder")
    t_sib, r_sib = f"task-{story.state.seq}", next(e.data["run"] for e in eff_sib if e.kind == "run.start")

    eff_w = story(
        "say",
        ask,
        doc={"title": "Withdrawing card 1", "blocks": [{"kind": "text", "text": "No longer needed."}]},
        withdraws=dec1,
    )
    assert not [e for e in eff_w if e.kind == "run.start" and e.data["about"] in (t_dep, t_down)]
    assert not story.state[t_dep].open and story.state[t_dep].outcome == "blocked"
    assert story.state[t_dep].why == f"dependency {dec1} withdrawn"
    assert not story.state[t_down].open and story.state[t_down].outcome == "blocked"
    assert story.state[t_down].why == f"dependency {t_dep} blocked"
    assert story.state[t_sib].open  # independent sibling untouched
    assert_sound(story.state)

    # 2. Undo while queued on agent cap re-blocks dependent and freeing the cap does NOT start it.
    story("decide", ask, doc=card_doc("Card 2"))
    dec2 = f"dec-{story.state.seq}"
    story("task", ask, brief="dep on card 2", role="builder", needs={"after": [dec2]})
    t_dep2 = f"task-{story.state.seq}"
    assert story.state[t_dep2].wait == until(dec2)

    # Answer dec2 while r_sib occupies the 1 agent slot -> t_dep2 queues on r_sib.
    story.at = 10.0
    story("decision.answered", dec2, answer="Option A")
    assert story.state[t_dep2].wait == until(r_sib)

    # Undo dec2 within the undo window -> t_dep2 returns to waiting on dec2.
    story.at = 20.0
    eff_undo = story("decision.undone", dec2)
    assert not [e for e in eff_undo if e.kind == "run.start" and e.data["about"] == t_dep2]
    assert story.state[dec2].open and story.state[t_dep2].wait == until(dec2)
    assert_sound(story.state)

    # Freeing the agent slot (r_sib finishes) must NOT launch t_dep2 while dec2 is undone/open!
    story.at = 30.0
    eff_free = story("run.ended", r_sib, outcome="ok", result="sib done")
    assert not [e for e in eff_free if e.kind == "run.start" and e.data["about"] == t_dep2]
    assert story.state[t_dep2].wait == until(dec2)
    assert_sound(story.state)

    # Re-answering dec2 now wakes t_dep2 cleanly.
    story.at = 40.0
    eff_reans = story("decision.answered", dec2, answer="Option B")
    assert any(e.kind == "run.start" and e.data["about"] == t_dep2 for e in eff_reans)
    assert_sound(story.state)


def test_undo_drops_spend_held_unstarted_run_so_lifting_ceiling_never_blind_wakes() -> None:
    story, ask = setup_story(ceilings={"0": 100, "1": 100, "2": 1.0}, caps=4, job_caps=10)
    # Spend the entire $1.0 ceiling on rank 2 so new runs get held by spend.gate.
    eff_s = story("task", ask, brief="burn ceiling", role="research")
    r_burn = next(e.data["run"] for e in eff_s if e.kind == "run.start")
    story("run.ended", r_burn, outcome="ok", dollars=1.5)
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    story("decide", ask, doc=card_doc("Gated card"))
    dec = f"dec-{story.state.seq}"
    story("task", ask, brief="gated research", role="research", needs={"after": [dec]})
    t_dep = f"task-{story.state.seq}"

    # Answer dec -> schedule creates a run for t_dep, spend.gate holds it on BUDGET.
    story.at = 10.0
    eff_ans = story("decision.answered", dec, answer="Option A")
    assert not [e for e in eff_ans if e.kind == "run.start" and e.data["about"] == t_dep]
    held_runs = [r for r in story.state.live(Run) if r.about == t_dep and r.held is not None]
    assert len(held_runs) == 1

    # Undo dec -> unstarted held run is dropped and t_dep goes back to waiting on dec!
    story.at = 20.0
    story("decision.undone", dec)
    assert not [r for r in story.state.live(Run) if r.about == t_dep]
    assert story.state[t_dep].wait == until(dec)
    assert_sound(story.state)

    # Raising the spend ceiling must NOT launch t_dep because dec is open again!
    story.at = 30.0
    eff_raise = story("budget.configured", BUDGET, **(DEFAULT | {"ceilings": {"0": 100, "1": 100, "2": 500.0}}))
    assert not [e for e in eff_raise if e.kind == "run.start" and e.data["about"] == t_dep]
    assert story.state[t_dep].wait == until(dec)
    assert_sound(story.state)


def test_failed_and_stopped_jobs_distinguished_from_success() -> None:
    story, ask = setup_story(caps=4, job_caps=10)

    # 1. Failed experiment job blocks yielding worker + transitive downstream and wakes coordinator.
    eff = story("task", ask, brief="research fail case", role="research")
    t_res, r_res = f"task-{story.state.seq}", next(e.data["run"] for e in eff if e.kind == "run.start")
    story("task", ask, brief="downstream of research", role="research", needs={"after": [t_res]})
    t_down = f"task-{story.state.seq}"

    eff_j = story("task", ask, brief="oom bench", role=JOB, run=r_res, needs={"command": "exit 137", "yield": True})
    t_job, r_job = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j if e.kind == "run.start")
    story("run.ended", r_res, outcome="ok", result="yielding")
    assert story.state[t_res].wait == until(t_job) and story.state[t_down].wait == until(t_res)

    eff_fail = story("run.ended", r_job, outcome="failed", result="OOM killed (137)")
    assert not [e for e in eff_fail if e.kind == "run.start" and e.data["about"] in (t_res, t_down)]
    assert any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_fail)
    assert not story.state[t_res].open and story.state[t_res].outcome == "blocked"
    assert story.state[t_res].why == f"dependency {t_job} failed"
    assert not story.state[t_down].open and story.state[t_down].outcome == "blocked"
    assert story.state[t_down].why == f"dependency {t_res} blocked"
    assert story.state[r_job].result == "OOM killed (137)"
    assert_sound(story.state)

    # 2. First transient lost retries job without prematurely blocking worker; second lost blocks worker.
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    eff2 = story("task", ask, brief="retryable research", role="research")
    t_res2, r_res2 = f"task-{story.state.seq}", next(e.data["run"] for e in eff2 if e.kind == "run.start")
    eff_j2 = story("task", ask, brief="flaky box", role=JOB, run=r_res2, needs={"command": "run", "yield": True})
    t_job2, r_job2 = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j2 if e.kind == "run.start")
    story("run.ended", r_res2, outcome="ok", result="yielding")

    eff_lost1 = story("run.ended", r_job2, outcome="lost", result="box vanished")
    r_job2_retry = next(e.data["run"] for e in eff_lost1 if e.kind == "run.start" and e.data["about"] == t_job2)
    assert story.state[t_res2].open and story.state[t_res2].wait == until(t_job2)
    assert_sound(story.state)

    story("run.ended", r_job2_retry, outcome="lost", result="box vanished again")
    assert not story.state[t_res2].open and story.state[t_res2].outcome == "blocked"
    assert story.state[t_res2].why == f"dependency {t_job2} lost"
    assert_sound(story.state)

    # 3. task.stopped on job blocks yielding worker; task.stopped on yielding worker prevents resurrection.
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    eff3 = story("task", ask, brief="stop job case", role="research")
    t_res3, r_res3 = f"task-{story.state.seq}", next(e.data["run"] for e in eff3 if e.kind == "run.start")
    story("task", ask, brief="cancel me", role=JOB, run=r_res3, needs={"command": "sleep 99", "yield": True})
    t_job3 = f"task-{story.state.seq}"
    story("run.ended", r_res3, outcome="ok", result="yielding")
    story("task.stopped", t_job3, why="cancelled by operator")
    assert not story.state[t_res3].open and story.state[t_res3].outcome == "blocked"
    assert story.state[t_res3].why == f"dependency {t_job3} stopped"
    assert_sound(story.state)

    eff4 = story("task", ask, brief="stop worker case", role="research")
    t_res4, r_res4 = f"task-{story.state.seq}", next(e.data["run"] for e in eff4 if e.kind == "run.start")
    eff_j4 = story("task", ask, brief="orphan job", role=JOB, run=r_res4, needs={"command": "echo ok", "yield": True})
    r_job4 = next(e.data["run"] for e in eff_j4 if e.kind == "run.start")
    story("run.ended", r_res4, outcome="ok", result="yielding")
    story("task.stopped", t_res4, why="superseded")
    eff_orphan = story("run.ended", r_job4, outcome="ok", result="late result")
    assert not [e for e in eff_orphan if e.kind == "run.start" and e.data["about"] == t_res4]
    assert not story.state[t_res4].open and story.state[t_res4].outcome == "stopped"
    assert_sound(story.state)


async def test_replay_and_daemon_restart_preserve_waits_and_evidence(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # 1. SQLite Log replay (saved state + full rebuild from seq 0) parity.
    db_path = tmp_path / "replay.db"
    log = Log(db_path)
    st = State()
    for at, k, s, data in (
        (1.0, "budget.configured", BUDGET, DEFAULT | {"caps": 4, "job_caps": 10}),
        (2.0, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"}),
        (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (4.0, "run.ended", "run-3", {"outcome": "ok"}),
        (5.0, "decide", "ask-2", {"doc": card_doc("Pick X")}),
    ):
        st, _ = log.append(st, at, k, s, data)
    dec = "dec-5"
    st, _ = log.append(st, 6.0, "task", "ask-2", {"brief": "after card", "role": "research", "needs": {"after": [dec]}})
    t_dep = f"task-{st.seq}"
    st, _ = log.append(st, 7.0, "task", "ask-2", {"brief": "yielder", "role": "research"})
    t_res = f"task-{st.seq}"
    r_res = next(r.id for r in st.live(Run) if r.about == t_res)
    st, _ = log.append(
        st,
        8.0,
        "task",
        "ask-2",
        {"brief": "box exp", "role": JOB, "run": r_res, "needs": {"command": "bench", "host": BOX, "yield": True}},
    )
    t_job = f"task-{st.seq}"
    st, _ = log.append(st, 9.0, "run.ended", r_res, {"outcome": "ok", "result": "waiting for box exp"})
    log.db.close()

    reopened = Log(db_path)
    from_saved = reopened.replay()
    rebuilt = reopened.replay(rebuild=True)
    for loaded in (from_saved, rebuilt):
        assert loaded[t_dep].wait == until(dec)
        assert loaded[t_res].wait == until(t_job)
        assert waits.deps(loaded[t_res]) == (t_job,)
        assert_sound(loaded)
    reopened.db.close()

    # 2. Daemon restart mid-flight while box job runs -> re-attaches -> completes -> resumes SAME research task!
    stream_src = tmp_path / "exp-stream.jsonl"
    res_rec = {"type": "result", "subtype": "success", "is_error": False, "result": "measured=99.4%", "exit": 0}
    stream_src.write_text(json.dumps({"type": "job.out", "text": "measured=99.4%"}) + "\n" + json.dumps(res_rec) + "\n")
    monkeypatch.setenv("FAKE_STREAM", str(stream_src))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-exp", "machine": "bx_exp"}]')

    r_log = Log(run.HOME / "restart-yield.db")
    st2 = State()
    for at, k, s, data in (
        (0.0, "budget.configured", BUDGET, DEFAULT | {"caps": 4, "job_caps": 10}),
        (1.0, "owner.said", "C1/1.0", {"text": "spike", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.5, "task", "ask-2", {"brief": "research item", "role": "research"}),
        (3.0, "run.ended", "run-3", {"outcome": "ok"}),
    ):
        st2, _ = r_log.append(st2, at, k, s, data)
    tr = "task-4"
    rr = next(r.id for r in st2.live(Run) if r.about == tr)
    st2, _ = r_log.append(
        st2,
        5.0,
        "task",
        "ask-2",
        {"brief": "long exp", "role": JOB, "run": rr, "needs": {"command": "bench", "host": BOX, "yield": True}},
    )
    tj = f"task-{st2.seq}"
    st2, _ = r_log.append(st2, 6.0, "run.ended", rr, {"outcome": "ok", "result": "paused for long exp"})
    jrun = next(r for r in st2.live(Run) if r.about == tj)
    jstream = run.HOME / "runs" / "6.0.jsonl"
    jstream.parent.mkdir(parents=True, exist_ok=True)
    hdr = {"type": "ccu.start", "driver": BOX, "host": "bx_exp", "workspace": "w-exp", "step": "ccu-6-0"}
    jstream.write_text(json.dumps(hdr) + "\n")
    st2, _ = r_log.append(
        st2,
        7.0,
        "run.started",
        jrun.id,
        {"host": "bx_exp", "workspace": "w-exp", "stream": str(jstream), "pid": dead()},
    )
    r_log.db.execute("delete from outbox")
    r_log.db.close()

    resumed_prompts: list[tuple[str, dict[str, Any]]] = []
    woke_owner: list[str] = []

    async def start_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            woke_owner.append(effect.data["about"])
            return "run.ended", effect.data["run"], {"outcome": "ok"}
        if effect.data["role"] == "research":
            resumed_prompts.append((effect.data["about"], run.projection(state, effect.data["about"])))
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "final research answer"}
        return await run.start(id, effect, state)

    execs = {**EXECUTORS, "judge": judge, "react": react, "publish": publish, "title": title, "run.start": start_stub}
    restarted = Daemon(Log(run.HOME / "restart-yield.db"), execs, now=lambda: 5000.0)
    restarted.resume()
    restarted.started()
    await settle(restarted)

    assert len(resumed_prompts) == 1 and resumed_prompts[0][0] == tr
    assert resumed_prompts[0][1]["evidence"][0]["id"] == tj
    assert resumed_prompts[0][1]["evidence"][0]["result"] == "measured=99.4%"
    assert resumed_prompts[0][1]["earlier_runs"][0]["result"] == "paused for long exp"
    assert not restarted.state[tr].open and restarted.state[tr].outcome == "ok"
    assert "lane-a" in woke_owner
    assert_sound(restarted.state)
    restarted.log.db.close()


async def test_cycle_and_invalid_edge_refusals(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "refuse.db"), {})
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "C1/1.0", {"text": "lane a", "channel": "C1"})
    d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    d.submit("owner.said", "C2/1.0", {"text": "lane b", "channel": "C2"})
    ask_b = f"ask-{d.state.seq}"
    d.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
    d.submit("decide", ask_b, {"doc": card_doc("Other lane card")})
    dec_b = f"dec-{d.state.seq}"

    d.submit("decide", "ask-2", {"doc": card_doc("Withdrawn card")})
    dec_w = f"dec-{d.state.seq}"
    d.submit(
        "say",
        "ask-2",
        {"doc": {"title": "Drop", "blocks": [{"kind": "text", "text": "Dropped."}]}, "withdraws": dec_w},
    )

    future = time.time() + 3600.0
    d.submit("task", "ask-2", {"brief": "checkback", "at": future})
    t_cb = f"task-{d.state.seq}"

    d.submit("task", "ask-2", {"brief": "worker a", "role": "research"})
    t_a = f"task-{d.state.seq}"
    r_a = next(r.id for r in d.state.live(Run) if r.about == t_a)
    d.submit("task", "ask-2", {"brief": "dependent x", "role": "research", "needs": {"after": [t_a]}})
    t_x = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "failed worker", "role": "research"})
    t_fail = f"task-{d.state.seq}"
    r_fail = next(r.id for r in d.state.live(Run) if r.about == t_fail)
    d.submit("run.ended", r_fail, {"outcome": "failed", "result": "nope"})

    def ask_task(data: dict[str, Any]) -> dict[str, Any]:
        return d.answer({"kind": "task", "subject": "ask-2", "data": data})

    assert "unknown dependency" in ask_task({"brief": "x", "needs": {"after": ["task-9999"]}})["refused"]
    assert "not a task or decision" in ask_task({"brief": "x", "needs": {"after": ["ask-2"]}})["refused"]
    assert "not a task or decision" in ask_task({"brief": "x", "needs": {"after": [r_a]}})["refused"]
    assert "outside lane-a" in ask_task({"brief": "x", "needs": {"after": [dec_b]}})["refused"]
    assert "check-back" in ask_task({"brief": "x", "needs": {"after": [t_cb]}})["refused"]
    assert "already closed" in ask_task({"brief": "x", "needs": {"after": [dec_w]}})["refused"]
    assert "already closed" in ask_task({"brief": "x", "needs": {"after": [t_fail]}})["refused"]
    assert "list of ids" in ask_task({"brief": "x", "needs": {"after": t_a}})["refused"]
    assert "invalid dependency" in ask_task({"brief": "x", "needs": {"after": [""]}})["refused"]
    assert "--at and --after" in ask_task({"brief": "x", "at": future, "needs": {"after": [t_a]}})["refused"]

    # Yield refusals: non-worker / coordinator / non-job / direct & transitive yield cycles.
    assert (
        "open worker task"
        in ask_task({"brief": "j", "role": JOB, "needs": {"command": "echo 1", "yield": True}})["refused"]
    )
    assert (
        "open worker task"
        in ask_task({"brief": "j", "role": JOB, "run": "run-3", "needs": {"command": "echo 1", "yield": True}})[
            "refused"
        ]
    )
    assert (
        "computational job"
        in ask_task({"brief": "j", "role": "research", "run": r_a, "needs": {"yield": True}})["refused"]
    )
    assert (
        "cycle"
        in ask_task(
            {"brief": "j", "role": JOB, "run": r_a, "needs": {"command": "echo 1", "yield": True, "after": [t_a]}}
        )["refused"]
    )
    assert (
        "cycle"
        in ask_task(
            {"brief": "j", "role": JOB, "run": r_a, "needs": {"command": "echo 1", "yield": True, "after": [t_x]}}
        )["refused"]
    )

    # Pure reducer rejects invalid edges with a defect and leaves state unchanged.
    before = d.state
    after, effs = reduce(
        before, Event(before.seq + 1, 100.0, "task", "ask-2", {"brief": "bad", "needs": {"after": ["nope"]}})
    )
    assert effs == [] and f"task-{after.seq}" not in after.subjects and after.defects.get("task:PermissionError") == 1

    # Graph integration seam validate_edges detects self-edges and multi-hop cycles on existing tasks.
    assert "cycle" in (waits.validate_edges(d.state.subjects, t_a, [t_a], lane="lane-a") or "")
    assert "cycle" in (waits.validate_edges(d.state.subjects, t_a, [t_x], lane="lane-a") or "")
    assert waits.validate_edges(d.state.subjects, t_x, [t_a], lane="lane-a") is None
    for t in list(d.running):
        t.cancel()
    await asyncio.gather(*list(d.running), return_exceptions=True)
    if d.timer:
        d.timer.cancel()
    d.log.db.close()


def test_cli_after_and_yield_flags_and_pages_status(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))

    r_task = CliRunner().invoke(
        cli.main, ["task", "ask-2", "follow-up", "--role", "research", "--after", "dec-5", "--after", "task-6"]
    )
    assert r_task.exit_code == 0, r_task.output
    assert sent[-1] == ("task", "ask-2", {"brief": "follow-up", "role": "research", "after": ["dec-5", "task-6"]})

    r_job = CliRunner().invoke(cli.main, ["job", "ask-2", "--yield", "--after", "dec-5", "--", "python", "bench.py"])
    assert r_job.exit_code == 0, r_job.output
    assert sent[-1][2]["after"] == ["dec-5"]
    assert sent[-1][2]["needs"] == {"command": "python bench.py", "host": BOX, "yield": True}

    r_bad = CliRunner().invoke(cli.main, ["task", "ask-2", "bad", "--at", "20m", "--after", "dec-5"])
    assert r_bad.exit_code != 0 and "--at and --after" in r_bad.output

    # pages.task_info surfaces waiting dependencies and blocked reasons cleanly.
    story, ask = setup_story(caps=4, job_caps=10)
    story("decide", ask, doc=card_doc("Gate"))
    dec = f"dec-{story.state.seq}"
    story("task", ask, brief="gated", role="research", needs={"after": [dec]})
    t_dep = f"task-{story.state.seq}"
    status, held, _, _ = pages.task_info(story.state, story.state[t_dep], [])
    assert status == "held" and held == f"Waiting on {dec}"
    story(
        "say",
        ask,
        doc={"title": "Drop", "blocks": [{"kind": "text", "text": "Withdrawn."}]},
        withdraws=dec,
    )
    status2, reason2, _, _ = pages.task_info(story.state, story.state[t_dep], [])
    assert status2 == "failed" and f"dependency {dec} withdrawn" in (reason2 or "")


def test_graph_integration_seam_supports_future_task_after_and_deps_attributes() -> None:
    @dataclass(frozen=True, kw_only=True)
    class GraphTask(Task):
        after: tuple[str, ...] = ()
        deps: tuple[str, ...] = ()

    t = GraphTask(
        id="task-9",
        wait=until("dec-1"),
        ask="ask-2",
        lane="lane-a",
        brief="from 105025",
        needs={"after": ["dec-1"]},
        after=("task-3", "dec-1"),
        deps=("task-4",),
    )
    assert waits.deps(t) == ("task-3", "dec-1", "task-4")
    t2 = waits.with_deps(t, ("task-5",), yielded_run="run-9")
    assert t2.after == ("task-3", "dec-1", "task-4", "task-5") and t2.needs["yielded_run"] == "run-9"

    # Top-level data["after"] (105025 wire format) works end-to-end with partition() and token_status().
    story, ask = setup_story(caps=4, job_caps=10)
    story("decide", ask, doc=card_doc("Gate 105025"))
    dec = f"dec-{story.state.seq}"
    story("task", ask, brief="top-level after", role="research", after=[dec])
    t_top = f"task-{story.state.seq}"
    assert waits.partition(story.state, story.state[t_top]) == ([dec], [])
    assert waits.token_status(story.state, dec) == "waiting"
    assert waits.token_status(story.state, t_top) == "blocked"
    assert waits.token_status(story.state, "task-9999") == "missing"
    story("decision.answered", dec, answer="Option A")
    assert waits.token_status(story.state, dec) == "answered"
    assert waits.partition(story.state, story.state[t_top]) == ([], [])
    assert waits.token_status(story.state, t_top) == "running"


@pytest.mark.parametrize("seed", range(100))
def test_property_dynamic_waits_never_stall_or_dangle(seed: int) -> None:
    random, state = Random(seed), State()
    cfg = {"ceilings": CEILINGS, "meta": 0.15, "zone": "America/New_York", "caps": 2, "job_caps": 3}
    state, _ = reduce(state, Event(1, 1.0, "budget.configured", BUDGET, cfg))
    for step in range(2, 65):
        pool = [*moves(state, random, slack=False), *closed(state), *spending(state, random)]
        asks = [a for a in state.live(Ask) if a.lane]
        for a in asks[:2]:
            decs = [d.id for d in state.live(Decision) if d.lane == a.lane]
            tasks = [
                t.id for t in state.live(Task) if t.lane == a.lane and t.role != "parent" and t.wait.deadline is None
            ]
            tokens = [*decs, *tasks]
            if tokens:
                pick = [random.choice(tokens)]
                pool.append(("task", a.id, {"brief": "dep", "role": "research", "needs": {"after": pick}}))
                pool.append(("task", a.id, {"brief": "depb", "role": "builder", "needs": {"after": pick}}))
            for r in state.live(Run):
                if (
                    r.lane == a.lane
                    and r.role in ("research", "builder")
                    and isinstance(state.subjects.get(r.about), Task)
                ):
                    pool.append(
                        (
                            "task",
                            a.id,
                            {
                                "brief": "exp",
                                "role": JOB,
                                "run": r.id,
                                "needs": {"command": "echo 1", "host": BOX, "yield": True},
                            },
                        )
                    )
        kind, subject, data = random.choice(pool)
        state, _ = reduce(state, Event(step, float(step), kind, subject, data))
        assert dangling(state) == [], (seed, step, kind, dangling(state))
        assert stalled(state) == [], (seed, step, kind, stalled(state))
