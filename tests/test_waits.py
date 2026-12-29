from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, daemon, doc, hosts, pages, reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import BOX, JOB, blocked_by, dep_evidence, lane_caps
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Effect, Event, Items, Ordered, Run, State, Task, Values, Wait, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story
from tests.test_run import judge, publish, react, settle, title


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

    # Rewiring clears block and starts immediately.
    eff_clear = story("task.updated", t_dep, after=[])
    assert any(e.kind == "run.start" and e.data["about"] == t_dep for e in eff_clear)
    assert_sound(story)


def test_failed_yield_job_unblocks_live_and_yielded_workers_and_distinct_pools_refill() -> None:
    story, ask = setup_story(caps=2, job_caps=2)
    eff1 = story("task", ask, brief="res 1", role="research")
    t1, r1 = f"task-{story.state.seq}", next(e.data["run"] for e in eff1 if e.kind == "run.start")
    eff2 = story("task", ask, brief="res 2", role="builder")
    t2, r2 = f"task-{story.state.seq}", next(e.data["run"] for e in eff2 if e.kind == "run.start")
    story("task", ask, brief="res 3", role="builder")
    t3 = f"task-{story.state.seq}"
    if story.state["lane-a"].run:
        story("run.ended", story.state["lane-a"].run, outcome="ok")

    eff_j1 = story(
        "task", ask, brief="job 1", role=JOB, run=r1, needs={"command": "exit 1", "host": BOX, "yield": True}
    )
    rj1 = next(e.data["run"] for e in eff_j1 if e.kind == "run.start")
    eff_j2 = story(
        "task", ask, brief="job 2", role=JOB, run=r2, needs={"command": "exit 2", "host": BOX, "yield": True}
    )
    rj2 = next(e.data["run"] for e in eff_j2 if e.kind == "run.start")
    story("task", ask, brief="job 3", role=JOB, needs={"command": "echo 3", "host": BOX})
    tj3 = f"task-{story.state.seq}"

    assert lane_caps(story.state, story.state["lane-a"])["agents"]["in_use"] == 2
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 2

    # r2 yields while tj2 is open -> agent pool refills with t3 while job pool stays at 2/2.
    eff_y = story("run.ended", r2, outcome="ok", result="yielding")
    assert any(e.kind == "run.start" and e.data["about"] == t3 for e in eff_y)
    assert not any(e.kind == "run.start" and e.data["about"] == tj3 for e in eff_y)

    # Observed live-run path (run-203812): tj1 fails while r1 stays live -> job pool refills, no owner wake.
    eff_jf = story("run.ended", rj1, outcome="failed", result="OOM 137")
    rj3 = next(e.data["run"] for e in eff_jf if e.kind == "run.start" and e.data["about"] == tj3)
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_jf)
    assert blocked_by(story.state, story.state[t1]) == {}
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 2
    assert lane_caps(story.state, story.state["lane-a"])["agents"]["in_use"] == 2

    # r1 stays live across ok retry tj_ok and ends ok once -> report accepted as final without restarting t1.
    story("run.ended", rj3, outcome="ok", result="job 3 done")
    if story.state["lane-a"].run:
        story("run.ended", story.state["lane-a"].run, outcome="ok")
    eff_retry = story(
        "task", ask, brief="job retry", role=JOB, run=r1, needs={"command": "bench", "host": BOX, "yield": True}
    )
    rj_ok = next(e.data["run"] for e in eff_retry if e.kind == "run.start")
    story("run.ended", rj_ok, outcome="ok", result="p99=9ms")
    story("inbox.read", r1, read=len(story.state[r1].inbox))
    eff_done = story("run.ended", r1, outcome="ok", result="final report")
    assert not any(e.kind == "run.start" and e.data["about"] == t1 for e in eff_done)
    assert not story.state[t1].open and story.state[t1].outcome == "ok"
    assert (last := hosts.latest_run(story.state, t1)) and last.id == r1 and last.result == "final report"

    # tj2 fails for exited worker t2 -> no coordinator wake, t2 resumes.
    if story.state["lane-a"].run:
        story("run.ended", story.state["lane-a"].run, outcome="ok")
    eff_jf2 = story("run.ended", rj2, outcome="failed", result="exit 2")
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_jf2)
    assert any(e.kind == "run.start" and e.data["about"] == t2 for e in eff_jf2)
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


@pytest.mark.parametrize(
    ("argv", "command"),
    [
        (["bash", "-c", "make | tail -3"], "bash -c 'make | tail -3'"),
        (["git rev-parse HEAD && git ls-files | xargs wc -l"], "git rev-parse HEAD && git ls-files | xargs wc -l"),
    ],
    ids=["argv", "one-argument-script"],
)
def test_cli_job_runs_one_argument_as_a_shell_script_and_quotes_several_as_argv(
    monkeypatch: Any, argv: list[str], command: str
) -> None:
    sent: list[dict[str, Any]] = []
    monkeypatch.setattr(cli, "send", lambda k, s, **d: sent.append(d["needs"]))
    assert CliRunner().invoke(cli.main, ["job", "ask-1", "--", *argv]).exit_code == 0
    assert sent == [{"command": command, "host": BOX}]


def test_unread_yield_completion_resumes_work_without_grading_wait_and_formats_mail() -> None:
    story, ask = setup_story(caps=4, job_caps=4)
    defn = {
        "deliverable": "Yield unread delivery",
        "items": [
            {"id": "cost-B2", "worker": "research", "brief": "Measure cost", "criteria": [{"text": "Cite bench"}]}
        ],
    }
    story("drive.started", ask, drive=defn)
    work = f"task-{story.state.seq}.cost-B2"
    review = f"{work}.review"
    r1 = next(r.id for r in story.state.live(Run) if r.about == work)

    eff_j = story("task", ask, brief="bench", role=JOB, run=r1, needs={"command": "bench", "host": BOX, "yield": True})
    rj = next(e.data["run"] for e in eff_j if e.kind == "run.start")
    err = "fatal: couldn't find remote ref dacc8531"
    story("run.ended", rj, outcome="failed", result=err)
    end_seq = story.state.seq
    assert story.state[r1].inbox == (end_seq,) and story.state[r1].read == 0
    assert daemon.mail(Event(end_seq, 0.0, "run.ended", rj, {"outcome": "failed", "result": err})) == {
        "kind": "run.ended",
        "text": err,
    }

    eff_exit = story("run.ended", r1, outcome="ok", result="Yielded to bench, waiting for results.")
    assert story.state[work].open and story.state[work].needs.get("reworks", 0) == 0
    assert not any(r.about == review for r in story.state.of(Run))
    assert any(e.kind == "run.start" and e.data["about"] == work for e in eff_exit)
    assert_sound(story)


def test_blocked_by_scans_once_queues_on_put_and_keeps_title_rules_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    t1 = Task(id="task-1", wait=until("run-1"), ask="ask-1", lane="lane-a", brief="root")
    t2 = Task(id="task-2", wait=until("task-1"), ask="ask-1", lane="lane-a", brief="child a", after=("task-1",))
    t3 = Task(id="task-3", wait=until("task-1"), ask="ask-1", lane="lane-a", brief="child b", after=("task-1",))
    t4 = Task(id="task-4", wait=until("task-1"), ask="ask-1", lane="lane-a", brief="child c", after=("task-1",))
    r1 = Run(id="run-1", wait=Wait(deadline=60.0), role="builder", about="task-1", lane="lane-a")
    filler = [
        Run(id=f"run-old-{i}", wait=None, role="builder", about=f"task-old-{i}", lane="lane-old", outcome="ok")
        for i in range(40)
    ]
    state = State().put(*filler, t1, t2, t3, t4, r1)

    history_scans = active_scans = 0
    tracked_history, tracked_active = {id(state.subjects)}, {id(state.active)}
    for cls in (Ordered, Values, Items):
        orig = cls.__iter__

        def counted(self: Any, _orig: Any = orig) -> Iterator[Any]:
            nonlocal history_scans, active_scans
            target = getattr(self, "_mapping", self)
            if id(target) in tracked_history:
                history_scans += 1
            elif id(target) in tracked_active:
                active_scans += 1
            return _orig(self)

        monkeypatch.setattr(cls, "__iter__", counted)

    for task in (t2, t3, t4):
        assert blocked_by(state, task) == {"task-1": "running"}
    assert history_scans == 0
    assert active_scans <= 1

    next_state = state.put(replace(r1, wait=None, outcome="ok"))
    tracked_history.add(id(next_state.subjects))
    tracked_active.add(id(next_state.active))
    assert blocked_by(next_state, t2) == {"task-1": "queued"}
    assert history_scans == 0
    assert "@lru_cache" not in doc.title_rules()


def test_impossible_prerequisite_wakes_coordinator_immediately_once_or_queues_when_busy() -> None:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | {"caps": 10, "job_caps": 10}))
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Run drive", deliverable="Finish drive")
    ask = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("task", ask, brief="unrelated active", role="builder")
    story("decide", ask, doc=card_doc("Unrelated pending"))
    dec_open = f"dec-{story.state.seq}"
    assert story.state["lane-a"].run is None and pages.ask_activity(story.state, story.state[ask])[0] == "active"

    def owner_starts(effs: list[Effect]) -> list[Effect]:
        return [e for e in effs if e.kind == "run.start" and e.data["role"] == "owner" and e.data["lane"] == "lane-a"]

    def end_owner() -> None:
        if rid := story.state["lane-a"].run:
            assert owner_starts(story("run.ended", rid, outcome="ok")) == []

    # 1. Ordinary wait & legit 1st lost retry stay quiet; final failure immediately wakes once even with active work + decision.
    eff_up = story("task", ask, brief="upstream", role="builder")
    t_up, r_up1 = f"task-{story.state.seq}", next(e.data["run"] for e in eff_up if e.kind == "run.start")
    eff_ord = story("task", ask, brief="downstream", role="builder", after=[t_up])
    t_down = f"task-{story.state.seq}"
    assert owner_starts(eff_ord) == []
    eff_lost = story("run.ended", r_up1, outcome="lost", result="transient")
    assert owner_starts(eff_lost) == []
    r_up2 = next(e.data["run"] for e in eff_lost if e.kind == "run.start" and e.data["about"] == t_up)
    eff_fail = story("run.ended", r_up2, outcome="failed", result="boom")
    assert len(owner_starts(eff_fail)) == 1 and blocked_by(story.state, story.state[t_down]) == {t_up: "failed"}
    end_owner()

    # 2. Drive rework stays quiet; final rejection starts teardown AND immediately wakes coordinator once.
    defn = {
        "deliverable": "Reject wake",
        "items": [
            {
                "id": "exp",
                "worker": "builder",
                "brief": "Run",
                "criteria": [{"text": "Green", "check": "c1"}],
                "checks": [{"id": "c1", "command": "pytest"}],
                "max_rework": 1,
                "teardown": "td",
            },
            {"id": "succ", "worker": "builder", "brief": "After exp", "after": ["exp"]},
            {"id": "td", "worker": "operator", "brief": "Clean", "after": ["exp"]},
        ],
    }
    story("drive.started", ask, drive=defn)
    s = story.state.seq
    w, c1, succ, td = f"task-{s}.exp", f"task-{s}.exp.check.c1", f"task-{s}.succ", f"task-{s}.td"
    story("run.ended", next(r.id for r in story.state.live(Run) if r.about == w), outcome="ok", result="v0")
    eff_rw = story("run.ended", next(r.id for r in story.state.live(Run) if r.about == c1), outcome="failed", result="r0")
    assert owner_starts(eff_rw) == [] and story.state[w].open and story.state[w].needs["reworks"] == 1
    story("run.ended", next(r.id for r in story.state.live(Run) if r.about == w), outcome="ok", result="v1")
    eff_rej = story("run.ended", next(r.id for r in story.state.live(Run) if r.about == c1), outcome="failed", result="r1")
    assert len(owner_starts(eff_rej)) == 1 and any(e.kind == "run.start" and e.data["about"] == td for e in eff_rej)
    assert blocked_by(story.state, story.state[succ]) == {c1: "rejected"}
    end_owner()

    # 3. Stopped prerequisite immediately wakes once (and shows blocked_by in warm projection_diff); late run.ended does not repeat.
    eff_s1 = story("task", ask, brief="stoppable", role="builder")
    t_stop, r_stop = f"task-{story.state.seq}", next(e.data["run"] for e in eff_s1 if e.kind == "run.start")
    story("task", ask, brief="after stoppable", role="builder", after=[t_stop])
    t_after_stop = f"task-{story.state.seq}"
    proj_before = run.projection(story.state, "lane-a")
    eff_stopped = story("task.stopped", t_stop, why="cancelled")
    assert len(owner_starts(eff_stopped)) == 1 and blocked_by(story.state, story.state[t_after_stop]) == {t_stop: "stopped"}
    diff = run.projection_diff(proj_before, run.projection(story.state, "lane-a"))
    assert next(r for r in diff["tasks"] if r["id"] == t_after_stop)["blocked_by"] == {t_stop: "stopped"}
    end_owner()
    assert owner_starts(story("run.ended", r_stop, outcome="stopped", result="stopped: cancelled")) == []

    # 4. Withdrawn decision prerequisite immediately wakes once while open decision wait stays quiet.
    story("decide", ask, doc=card_doc("Gate pick"))
    dec_gate = f"dec-{story.state.seq}"
    eff_dw = story("task", ask, brief="after dec", role="builder", after=[dec_gate])
    t_after_dec = f"task-{story.state.seq}"
    assert owner_starts(eff_dw) == []
    eff_wd = story(
        "say", ask, doc={"title": "Drop", "blocks": [{"kind": "text", "text": "Dropped."}]}, withdraws=dec_gate
    )
    assert len(owner_starts(eff_wd)) == 1 and blocked_by(story.state, story.state[t_after_dec]) == {dec_gate: "withdrawn"}
    end_owner()

    # 5. Attaching a wait to already failed work (direct & transitive) immediately wakes once; priority edit stays quiet.
    eff_att1 = story("task", ask, brief="late direct", role="builder", after=[t_up])
    t_att1 = f"task-{story.state.seq}"
    assert len(owner_starts(eff_att1)) == 1 and blocked_by(story.state, story.state[t_att1]) == {t_up: "failed"}
    end_owner()
    assert owner_starts(story("task.updated", t_att1, priority=5)) == []
    story("task", ask, brief="rewire target", role="builder", after=[dec_open])
    t_att2 = f"task-{story.state.seq}"
    eff_att2 = story("task.updated", t_att2, after=[t_down])
    assert len(owner_starts(eff_att2)) == 1 and blocked_by(story.state, story.state[t_att2]) == {t_down: "blocked"}
    end_owner()

    # 6. Busy coordinator queues once and runs one follow-up turn when finished.
    story("lane.asked", "lane-a", text="busy turn")
    busy_run = story.state["lane-a"].run
    assert busy_run is not None
    story("task", ask, brief="b1", role="builder")
    t_b1 = f"task-{story.state.seq}"
    story("task", ask, brief="b2", role="builder", after=[t_b1])
    eff_q1 = story("task.stopped", t_b1, why="external stop")
    seq_q1 = story.state.seq
    eff_q2 = story("task", ask, brief="b3", role="builder", after=[t_up])
    seq_q2 = story.state.seq
    assert owner_starts(eff_q1) == [] and owner_starts(eff_q2) == []
    assert story.state["lane-a"].pending == (seq_q1, seq_q2)
    eff_follow = story("run.ended", busy_run, outcome="ok")
    starts = owner_starts(eff_follow)
    assert len(starts) == 1 and set(starts[0].data["events"]) >= {seq_q1, seq_q2}
    end_owner()

    # 7. Paused lane stays completely quiet.
    story("task", ask, brief="p1", role="builder")
    t_p1 = f"task-{story.state.seq}"
    story("task", ask, brief="p2", role="builder", after=[t_p1])
    story("drive.paused", ask, why="holding")
    eff_p = story("task.stopped", t_p1, why="stopped while paused")
    assert owner_starts(eff_p) == [] and story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert_sound(story)


@pytest.mark.anyio
async def test_impossible_prerequisite_wake_dedupes_across_daemon_restart_without_graph_scans(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now, owner_runs = [1000.0], []

    async def stub_start(id: str, effect: Effect, st: State) -> Outcome:
        if effect.data["role"] == "owner":
            owner_runs.append(dict(effect.data))
        return "run.started", effect.data["run"], {"host": "local", "stream": "/s/stub.jsonl", "pid": 1}

    async def stub_alive(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "ok"}

    async def stub_stop(id: str, effect: Effect, st: State) -> Outcome | None:
        return None

    execs = {
        **EXECUTORS,
        "run.start": stub_start,
        "run.check": stub_alive,
        "run.follow": stub_alive,
        "run.stop": stub_stop,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
    }
    db_path = tmp_path / "dep-wake.db"
    d1 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d1.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10, "job_caps": 10})
    d1.submit("lane.configured", "lane-a", {"channel": "C1"})
    d1.submit("lane.asked", "lane-a", {"text": "Coordinate DAG", "deliverable": "Finish DAG"})
    ask_id, init_run = f"ask-{d1.state.seq}", d1.state["lane-a"].run
    assert init_run is not None
    await settle(d1)
    d1.submit("run.ended", init_run, {"outcome": "ok"})
    await settle(d1)
    assert len(owner_runs) == 1

    d1.submit("task", ask_id, {"brief": "unrelated active", "role": "builder"})
    d1.submit("decide", ask_id, {"doc": card_doc("Pending owner call")})
    d1.submit("task", ask_id, {"brief": "upstream", "role": "builder"})
    t_up = f"task-{d1.state.seq}"
    d1.submit("task", ask_id, {"brief": "downstream", "role": "builder", "after": [t_up]})
    t_down = f"task-{d1.state.seq}"
    await settle(d1)
    assert len(owner_runs) == 1 and pages.ask_activity(d1.state, d1.state[ask_id])[0] == "active"

    # Direct blocked_deps check never calls State.of (no full graph scans).
    before = d1.state
    stopped_state = before.put(replace(before[t_up], wait=None, outcome="stopped", why="bad"))
    with monkeypatch.context() as mp:
        mp.setattr(State, "of", lambda *a, **kw: pytest.fail("full graph scan"))
        _, direct_effs = reduce.blocked_deps(
            before, stopped_state, Event(before.seq + 1, now[0], "task.stopped", t_up, {"why": "bad"}), []
        )
    assert any(e.kind == "run.start" and e.data["role"] == "owner" and e.data["lane"] == "lane-a" for e in direct_effs)

    # Real daemon submit immediately wakes coordinator once without waiting on idle grace.
    d1.submit("task.stopped", t_up, {"why": "bad prereq"})
    await settle(d1)
    assert len(owner_runs) == 2 and owner_runs[-1]["lane"] == "lane-a"
    wake_run = d1.state["lane-a"].run
    assert wake_run is not None and blocked_by(d1.state, d1.state[t_down]) == {t_up: "stopped"}

    # Coordinator exits without fixing t_down; daemon restart must not re-wake.
    now[0] += 5.0
    d1.submit("run.ended", wake_run, {"outcome": "ok"})
    await settle(d1)
    assert d1.state["lane-a"].run is None and len(owner_runs) == 2
    d1.log.db.close()

    now[0] += 10.0
    d2 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d2.started()
    d2.resume()
    d2.drain()
    await settle(d2)
    assert len(owner_runs) == 2 and d2.state["lane-a"].run is None
    assert d2.state.defects == {} and dangling(d2.state) == [] and stalled(d2.state) == []
    check_log = Log(db_path)
    try:
        assert check_log.replay() == d2.state
        assert check_log.replay(rebuild=True) == d2.state
    finally:
        check_log.db.close()
        d2.log.db.close()


def test_named_dependency_vs_unrelated_sibling_and_own_lane_coordinator_handoff_wait() -> None:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | {"caps": 10, "job_caps": 10}))
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Primary drive", deliverable="Ship primary")
    ask_a = f"ask-{story.state.seq}"
    story.state = story.state.put(replace(story.state[ask_a], mail=f"ccu-{ask_a}", operator="operator"))
    r0 = story.state["lane-a"].run
    assert r0 is not None
    story("run.ended", r0, outcome="ok")
    assert story.state[f"idle-{ask_a}"].open

    # Unrelated sibling ask + active builder worker on the same lane does NOT count as movement for ask_a.
    story("lane.asked", "lane-a", text="Unrelated sibling")
    ask_sib = f"ask-{story.state.seq}"
    r_sib_c = story.state["lane-a"].run
    assert r_sib_c is not None
    story("task", ask_sib, brief="sibling worker", role="builder")
    t_sib = f"task-{story.state.seq}"
    r_sib = next(r.id for r in story.state.live(Run) if r.about == t_sib)
    story("run.ended", r_sib_c, outcome="ok")
    assert story.state[r_sib].open and pages.ask_activity(story.state, story.state[ask_a]) == ("stranded", [], False)

    # Fire stranded timer -> wakes coordinator wake1 with reported=True, notified=False.
    due = story.state[f"idle-{ask_a}"].wait.deadline
    assert due is not None
    story.at = due
    story("deadline.fired", f"idle-{ask_a}", deadline=due)
    wake1 = story.state["lane-a"].run
    assert wake1 is not None
    assert story.state[f"idle-{ask_a}"] == pages.Idle(
        id=f"idle-{ask_a}", wait=None, target=ask_a, lane="lane-a", reported=True
    )

    # Queue an impossible-prerequisite wake on the sibling while wake1 is busy -> ending wake1 settles into wake2;
    # own-lane coordinator guard suppresses premature stranded notice and preserves reported Idle without rearming!
    story("task", ask_sib, brief="sibling downstream", role="builder", after=[t_sib])
    t_sib_down = f"task-{story.state.seq}"
    story("task.stopped", t_sib, why="cancelled")
    assert story.state["lane-a"].pending and blocked_by(story.state, story.state[t_sib_down]) == {t_sib: "stopped"}
    eff_handoff = story("run.ended", wake1, outcome="ok")
    wake2 = story.state["lane-a"].run
    assert wake2 is not None and wake2 != wake1
    assert not any(e.kind == "operator.tell" for e in eff_handoff)
    assert story.state[f"idle-{ask_a}"] == pages.Idle(
        id=f"idle-{ask_a}", wait=None, target=ask_a, lane="lane-a", reported=True
    )

    # Actual named dependency from ask_a onto a live task counts as real movement and clears the reported timer.
    story("task", ask_sib, brief="shared prereq", role="builder")
    t_prereq = f"task-{story.state.seq}"
    story("task", ask_a, brief="depends on shared prereq", role="builder", after=[t_prereq])
    t_dep = f"task-{story.state.seq}"
    assert pages.ask_activity(story.state, story.state[ask_a]) == ("active", [], True)
    assert f"idle-{ask_a}" not in story.state.subjects
    story("run.ended", wake2, outcome="ok")
    assert f"idle-{ask_a}" not in story.state.subjects

    # Stopping that named prerequisite immediately wakes coordinator and marks ask_a stranded with failed dep reason.
    eff_stop = story("task.stopped", t_prereq, why="upstream failed")
    assert any(e.kind == "run.start" and e.data["role"] == "owner" and e.data["lane"] == "lane-a" for e in eff_stop)
    assert blocked_by(story.state, story.state[t_dep]) == {t_prereq: "stopped"}
    assert pages.ask_activity(story.state, story.state[ask_a])[0] == "active"
    wake3 = story.state["lane-a"].run
    assert wake3 is not None
    story("run.ended", wake3, outcome="ok")
    st, reasons, work_live = pages.ask_activity(story.state, story.state[ask_a])
    assert st == "stranded" and not work_live and any(t_dep in r and t_prereq in r for r in reasons)
    assert story.state[f"idle-{ask_a}"].open
    assert_sound(story)
