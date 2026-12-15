from __future__ import annotations

from typing import Any

from click.testing import CliRunner

from cc_unichat import cli, hosts, pages, run
from cc_unichat.hosts import BOX, JOB, blocked_by, dep_evidence, lane_caps
from cc_unichat.model import OWNER, Run, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story


def setup_story(**budget_over: Any) -> tuple[Story, str]:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | budget_over))
    story("owner.said", "C1/1.0", text="Run drive", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a")
    story("run.ended", "run-3", outcome="ok")
    return story, "ask-2"


def card_doc(title: str) -> dict[str, Any]:
    return {
        "title": title,
        "blocks": [
            {"kind": "story", "happened": "Need a pick.", "matters": "Downstream depends on it."},
            {
                "kind": "options",
                "options": [
                    {"label": "Option A", "detail": "Fast path.", "recommended": True, "reason": "Best."},
                    {"label": "Option B", "detail": "Safe path."},
                ],
            },
        ],
    }


def assert_sound(story: Story) -> None:
    assert dangling(story.state) == []
    assert stalled(story.state) == []


def test_decision_edges_and_worker_yield_free_agent_slot_and_pass_evidence() -> None:
    story, ask = setup_story(caps=1, job_caps=10)
    story("decide", ask, doc=card_doc("Pick engine"))
    dec = f"dec-{story.state.seq}"

    story("task", ask, brief="gated by decision", role="builder", after=[dec])
    t_dec = f"task-{story.state.seq}"
    assert story.state[t_dec].wait == until(dec)
    assert blocked_by(story.state, story.state[t_dec]) == {dec: "open"}

    eff_a = story("task", ask, brief="research item", role="research")
    t_res, r_res = f"task-{story.state.seq}", next(e.data["run"] for e in eff_a if e.kind == "run.start")
    story("task", ask, brief="sibling research", role="research")
    t_sib = f"task-{story.state.seq}"
    assert not any(r.about == t_sib for r in story.state.live(Run))

    # Worker yields to a shared-pool experiment job: job runs immediately while worker holds agent slot.
    eff_j = story(
        "task", ask, brief="benchmark", role=JOB, run=r_res, needs={"command": "bench", "host": BOX, "yield": True}
    )
    t_job, r_job = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j if e.kind == "run.start")
    assert t_job in story.state[t_res].after

    # Yielding run ends -> agent slot immediately refills with sibling while t_res waits on t_job.
    eff_y = story("run.ended", r_res, outcome="ok", result="yielding to benchmark")
    assert story.state[t_res].open and story.state[t_res].wait == until(t_job)
    r_sib = next(e.data["run"] for e in eff_y if e.kind == "run.start" and e.data["about"] == t_sib)

    # Experiment finishes ok quietly (no coordinator wake) and queues t_res behind sibling.
    eff_jd = story("run.ended", r_job, outcome="ok", result="p99=12ms")
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_jd)
    assert story.state[t_res].open and story.state[t_res].wait == until(r_sib)

    # Sibling finishes -> t_res resumes with durable job evidence in its projection.
    eff_sd = story("run.ended", r_sib, outcome="ok", result="sib done")
    r_res2 = next(e.data["run"] for e in eff_sd if e.kind == "run.start" and e.data["about"] == t_res)
    proj = run.projection(story.state, t_res)
    assert proj["evidence"][0]["id"] == t_job and proj["evidence"][0]["result"] == "p99=12ms"
    assert r_res2 != r_res

    # Answering decision wakes t_dec once t_res completes; projection carries decision evidence.
    story("decision.answered", dec, answer="Option A")
    story("run.ended", r_res2, outcome="ok", result="research complete")
    assert any(r.about == t_dec and r.held is None for r in story.state.live(Run))
    dec_ev = dep_evidence(story.state, story.state[t_dec])
    assert dec_ev == [{"id": dec, "kind": "decision", "title": "Pick engine", "answer": "Option A", "picked": []}]
    assert_sound(story)


def test_stale_held_runs_cannot_start_after_decision_undo_withdrawal_or_rewire() -> None:
    story, ask = setup_story(ceilings={"0": 100, "1": 100, "2": 1.0}, caps=4, job_caps=10)
    eff_s = story("task", ask, brief="burn ceiling", role="research")
    r_burn = next(e.data["run"] for e in eff_s if e.kind == "run.start")
    story("run.ended", r_burn, outcome="ok", dollars=1.5)
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    # 1. Decision answer creates a spend-held run; decision.undone drops it so lifting ceiling cannot start it.
    story("decide", ask, doc=card_doc("Gated card"))
    dec = f"dec-{story.state.seq}"
    story("task", ask, brief="gated research", role="research", after=[dec])
    t_dep = f"task-{story.state.seq}"

    story.at = 10.0
    eff_ans = story("decision.answered", dec, answer="Option A")
    assert not [e for e in eff_ans if e.kind == "run.start" and e.data["about"] == t_dep]
    assert len([r for r in story.state.live(Run) if r.about == t_dep and r.held is not None]) == 1

    story.at = 20.0
    story("decision.undone", dec)
    assert not [r for r in story.state.live(Run) if r.about == t_dep]
    assert story.state[t_dep].wait == until(dec)

    # 2. Task with spend-held run rewired via task.updated to depend on open dec drops stale held run.
    story("task", ask, brief="rewired research", role="research")
    t_rew = f"task-{story.state.seq}"
    assert len([r for r in story.state.live(Run) if r.about == t_rew and r.held is not None]) == 1
    story("task.updated", t_rew, after=[dec])
    assert not [r for r in story.state.live(Run) if r.about == t_rew]
    assert story.state[t_rew].wait == until(dec)

    # Raising spend ceiling MUST NOT start either task while dec is open!
    story.at = 30.0
    eff_raise = story("budget.configured", BUDGET, **(DEFAULT | {"ceilings": {"0": 100, "1": 100, "2": 500.0}}))
    assert not [e for e in eff_raise if e.kind == "run.start" and e.data["about"] in (t_dep, t_rew)]

    # 3. Withdrawing dec blocks dependents without starting them and keeps them rewireable.
    story("say", ask, doc={"title": "Withdrawing", "blocks": [{"kind": "text", "text": "Drop."}]}, withdraws=dec)
    assert story.state[t_dep].open and story.state[t_dep].wait == OWNER
    assert blocked_by(story.state, story.state[t_dep]) == {dec: "withdrawn"}
    assert not [r for r in story.state.live(Run) if r.about in (t_dep, t_rew)]
    assert pages.task_info(story.state, story.state[t_dep], ())[:2] == ("held", f"Blocked by {dec} (withdrawn)")

    # Rewiring clears block and starts immediately.
    eff_clear = story("task.updated", t_dep, after=[])
    assert any(e.kind == "run.start" and e.data["about"] == t_dep for e in eff_clear)
    assert_sound(story)


def test_failed_yield_job_resumes_worker_and_retries_while_explicit_after_still_blocks() -> None:
    story, ask = setup_story(caps=2, job_caps=2)
    eff1 = story("task", ask, brief="res 1", role="research")
    t1, r1 = f"task-{story.state.seq}", next(e.data["run"] for e in eff1 if e.kind == "run.start")
    eff2 = story("task", ask, brief="res 2", role="builder")
    r2 = next(e.data["run"] for e in eff2 if e.kind == "run.start")
    story("task", ask, brief="res 3", role="builder")
    t3 = f"task-{story.state.seq}"
    if story.state["lane-a"].run:
        story("run.ended", story.state["lane-a"].run, outcome="ok")

    eff_j1 = story(
        "task", ask, brief="job 1", role=JOB, run=r1, needs={"command": "exit 1", "host": BOX, "yield": True}
    )
    tj1, rj1 = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j1 if e.kind == "run.start")
    eff_j2 = story("task", ask, brief="job 2", role=JOB, needs={"command": "echo 2", "host": BOX})
    tj2, rj2 = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j2 if e.kind == "run.start")
    story("task", ask, brief="job 3", role=JOB, needs={"command": "echo 3", "host": BOX})
    tj3 = f"task-{story.state.seq}"
    story("task", ask, brief="explicit dep", role="builder", after=[tj2])
    t_exp = f"task-{story.state.seq}"

    assert lane_caps(story.state, story.state["lane-a"])["agents"]["in_use"] == 2
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 2

    # r1 yields -> agent pool refills with t3 while job pool stays at 2/2.
    eff_y = story("run.ended", r1, outcome="ok", result="yielding")
    r3 = next(e.data["run"] for e in eff_y if e.kind == "run.start" and e.data["about"] == t3)
    assert not any(e.kind == "run.start" and e.data["about"] == tj3 for e in eff_y)

    # tj1 fails -> job pool refills with tj3, t1 is unblocked and queued behind r2/r3 without waking coordinator.
    eff_jf = story("run.ended", rj1, outcome="failed", result="OOM 137")
    rj3 = next(e.data["run"] for e in eff_jf if e.kind == "run.start" and e.data["about"] == tj3)
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_jf)
    assert story.state[t1].open and story.state[t1].wait == until(r2, r3)
    assert blocked_by(story.state, story.state[t1]) == {}
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 2
    assert lane_caps(story.state, story.state["lane-a"])["agents"]["in_use"] == 2

    # Agent slot frees -> t1 resumes with tj1's failed output, retries with tj_retry, and completes unblocked by tj1.
    eff_r2 = story("run.ended", r2, outcome="ok", result="res 2 done")
    r1_2 = next(e.data["run"] for e in eff_r2 if e.kind == "run.start" and e.data["about"] == t1)
    ev1 = run.projection(story.state, t1)["evidence"]
    assert [(row["id"], row["outcome"], row["result"]) for row in ev1] == [(tj1, "failed", "OOM 137")]

    story("run.ended", rj3, outcome="ok", result="job 3 done")
    eff_retry = story(
        "task", ask, brief="job retry", role=JOB, run=r1_2, needs={"command": "bench", "host": BOX, "yield": True}
    )
    tj_retry, rj_retry = f"task-{story.state.seq}", next(e.data["run"] for e in eff_retry if e.kind == "run.start")
    story("run.ended", r1_2, outcome="ok", result="yielding to retry")
    assert story.state[t1].wait == until(tj_retry)

    eff_ok = story("run.ended", rj_retry, outcome="ok", result="p99=9ms")
    r1_3 = next(e.data["run"] for e in eff_ok if e.kind == "run.start" and e.data["about"] == t1)
    assert tj1 in story.state[t1].after and tj_retry in story.state[t1].after
    assert blocked_by(story.state, story.state[t1]) == {}
    ev2 = run.projection(story.state, t1)["evidence"]
    assert [(row["id"], row["outcome"], row["result"]) for row in ev2] == [
        (tj1, "failed", "OOM 137"),
        (tj_retry, "ok", "p99=9ms"),
    ]
    story("run.ended", r1_3, outcome="ok", result="done after retry")
    assert story.state[t1].outcome == "ok"

    # Explicit after still requires success: failing tj2 blocks t_exp and wakes the coordinator.
    while story.state["lane-a"].run:
        story("run.ended", story.state["lane-a"].run, outcome="ok")
    eff_exp = story("run.ended", rj2, outcome="failed", result="boom")
    assert any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_exp)
    assert story.state[t_exp].open and story.state[t_exp].wait == OWNER
    assert blocked_by(story.state, story.state[t_exp]) == {tj2: "failed"}
    assert not any(r.about == t_exp for r in story.state.live(Run))
    assert_sound(story)


def test_cli_yield_and_decision_after_flags(monkeypatch: Any) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda k, s, **d: sent.append((k, s, d)))
    r = CliRunner().invoke(cli.main, ["job", "ask-1", "--yield", "--after", "dec-2", "--", "pytest", "-q"])
    assert r.exit_code == 0, r.output
    assert sent == [
        (
            "task",
            "ask-1",
            {
                "brief": "pytest -q",
                "role": hosts.JOB,
                "needs": {"command": "pytest -q", "host": BOX, "yield": True},
                "after": ["dec-2"],
            },
        )
    ]
