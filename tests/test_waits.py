from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, hosts, log, pages, reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.hosts import BOX, JOB, blocked_by, dep_evidence, lane_caps
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Event, Run, State, until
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

    # Experiment finishes ok quietly (no coordinator wake, no held leak) and queues t_res behind sibling.
    eff_jd = story("run.ended", r_job, outcome="ok", result="p99=12ms")
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_jd)
    assert story.state["lane-a"].held == () and story.state["lane-a"].pending == ()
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


def test_failed_yield_job_blocks_worker_and_wakes_coordinator_and_distinct_pools_refill() -> None:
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
    rj2 = next(e.data["run"] for e in eff_j2 if e.kind == "run.start")
    story("task", ask, brief="job 3", role=JOB, needs={"command": "echo 3", "host": BOX})
    tj3 = f"task-{story.state.seq}"

    assert lane_caps(story.state, story.state["lane-a"])["agents"]["in_use"] == 2
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 2

    # r1 yields -> agent pool refills with t3 while job pool stays at 2/2.
    eff_y = story("run.ended", r1, outcome="ok", result="yielding")
    assert any(e.kind == "run.start" and e.data["about"] == t3 for e in eff_y)
    assert not any(e.kind == "run.start" and e.data["about"] == tj3 for e in eff_y)

    # tj1 fails -> job pool refills with tj3, t1 stays blocked (wait=OWNER), coordinator wakes!
    eff_jf = story("run.ended", rj1, outcome="failed", result="OOM 137")
    assert any(e.kind == "run.start" and e.data["about"] == tj3 for e in eff_jf)
    assert any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_jf)
    assert story.state[t1].open and story.state[t1].wait == OWNER
    assert blocked_by(story.state, story.state[t1]) == {tj1: "failed"}
    assert not any(r.about == t1 for r in story.state.live(Run))
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 2
    assert lane_caps(story.state, story.state["lane-a"])["agents"]["in_use"] == 2
    assert r2 and rj2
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


@pytest.mark.anyio
async def test_yield_refusals_preserve_exact_messages(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "yield-rules.db"), {}, now=lambda: 100.0)
    d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2, "job_caps": 2})
    d.submit("owner.said", "C1/1.0", {"text": "work a", "channel": "C1"})
    d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    owner_a = d.state["lane-a"].run
    d.submit("owner.said", "C2/1.0", {"text": "work b", "channel": "C2"})
    ask_b = f"ask-{d.state.seq}"
    d.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})

    d.submit("task", "ask-2", {"brief": "worker", "role": "research"})
    t_work = f"task-{d.state.seq}"
    r_work = next(r.id for r in d.state.live(Run) if r.about == t_work)
    d.submit("task", "ask-2", {"brief": "downstream", "role": "research", "after": [t_work]})
    t_down = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "plain job", "role": JOB, "needs": {"command": "echo 1", "host": BOX}})
    r_job = next(r.id for r in d.state.live(Run) if r.about == f"task-{d.state.seq}")

    # Direct task_rule checks cover exact messages for every invalid --yield shape.
    assert (
        reduce.task_rule(d.state.subjects, "ask-2", {"role": "builder", "run": r_work, "needs": {"yield": True}})
        == "only a job can satisfy a worker yield"
    )
    assert (
        reduce.task_rule(d.state.subjects, "ask-2", {"role": JOB, "at": 999.0, "run": r_work, "needs": {"yield": True}})
        == "--at and --yield cannot be combined"
    )
    assert (
        reduce.task_rule(d.state.subjects, "lane-a", {"role": JOB, "run": r_work, "needs": {"yield": True}})
        == "lane-a is not an ask"
    )
    for bad_run in (None, "run-999", owner_a, r_job):
        assert (
            reduce.task_rule(d.state.subjects, "ask-2", {"role": JOB, "run": bad_run, "needs": {"yield": True}})
            == "--yield requires an open worker task run"
        )
    assert (
        reduce.task_rule(d.state.subjects, ask_b, {"role": JOB, "run": r_work, "needs": {"yield": True}})
        == f"{t_work} is outside lane-b"
    )
    for dep in (t_work, t_down):
        assert (
            reduce.task_rule(
                d.state.subjects, "ask-2", {"role": JOB, "run": r_work, "after": [dep], "needs": {"yield": True}}
            )
            == f"cyclic dependency: {t_work} cannot yield to a job that depends on it"
        )

    # Daemon boundary refuses invalid yield requests without mutating seq or recording defects.
    before_seq, before_defects = d.state.seq, dict(d.state.defects)
    for req, want in (
        (
            {
                "kind": "task",
                "subject": "ask-2",
                "data": {"run": owner_a, "brief": "bad", "role": JOB, "needs": {"command": "true", "yield": True}},
            },
            "--yield requires an open worker task run",
        ),
        (
            {
                "kind": "task",
                "subject": "ask-2",
                "data": {
                    "run": r_work,
                    "brief": "cyc",
                    "role": JOB,
                    "after": [t_down],
                    "needs": {"command": "true", "yield": True},
                },
            },
            f"cyclic dependency: {t_work} cannot yield to a job that depends on it",
        ),
    ):
        ans = d.answer(req)
        assert ans == {"refused": want}
    assert d.state.seq == before_seq and dict(d.state.defects) == before_defects
    for t in list(d.running):
        t.cancel()
    await asyncio.gather(*list(d.running), return_exceptions=True)
    if d.timer:
        d.timer.cancel()
    d.log.db.close()


def test_yield_fast_job_retries_loss_stop_and_saved_state_replay(tmp_path: Path, monkeypatch: Any) -> None:
    def idle_lane(story: Story) -> None:
        if story.state["lane-a"].run:
            story("run.ended", story.state["lane-a"].run, outcome="ok")

    # 1. Fast yield job finishing ok before worker exits: zero intermediate wakes, no held leak, single wake at end.
    story, ask = setup_story(caps=1, job_caps=4)
    eff_w = story("task", ask, brief="fast worker", role="research")
    t_w, r_w = f"task-{story.state.seq}", next(e.data["run"] for e in eff_w if e.kind == "run.start")
    idle_lane(story)
    eff_j = story(
        "task", ask, brief="fast bench", role=JOB, run=r_w, needs={"command": "bench", "host": BOX, "yield": True}
    )
    t_j, r_j = f"task-{story.state.seq}", next(e.data["run"] for e in eff_j if e.kind == "run.start")
    assert story.state[t_j].needs.get("for") == t_w

    eff_jd = story("run.ended", r_j, outcome="ok", result="p50=3ms")
    j_end_seq = story.state.seq
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_jd)
    assert story.state["lane-a"].run is None and story.state["lane-a"].held == ()

    eff_wy = story("run.ended", r_w, outcome="ok", result="handing off")
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_wy)
    assert story.state["lane-a"].held == ()
    r_w2 = next(e.data["run"] for e in eff_wy if e.kind == "run.start" and e.data["about"] == t_w)
    assert dep_evidence(story.state, story.state[t_w])[0]["result"] == "p50=3ms"

    eff_done = story("run.ended", r_w2, outcome="ok", result="done")
    [owner_wake] = [e for e in eff_done if e.kind == "run.start" and e.data["role"] == "owner"]
    assert owner_wake.data["events"] == [story.state.seq] and j_end_seq not in owner_wake.data["events"]
    assert_sound(story)

    # 2. Retry on 1st lost keeps worker waiting with no wake/held; 2nd lost blocks worker and wakes coordinator.
    story2, ask2 = setup_story(caps=2, job_caps=2)
    eff1 = story2("task", ask2, brief="flaky worker", role="research")
    tw2, rw2 = f"task-{story2.state.seq}", next(e.data["run"] for e in eff1 if e.kind == "run.start")
    idle_lane(story2)
    effj = story2(
        "task", ask2, brief="flaky job", role=JOB, run=rw2, needs={"command": "bench", "host": BOX, "yield": True}
    )
    tj2, rj2 = f"task-{story2.state.seq}", next(e.data["run"] for e in effj if e.kind == "run.start")
    story2("run.ended", rw2, outcome="ok", result="yielding")

    eff_lost1 = story2("run.ended", rj2, outcome="lost", result="lost: box gone")
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_lost1)
    assert story2.state["lane-a"].held == ()
    rj2_retry = next(e.data["run"] for e in eff_lost1 if e.kind == "run.start" and e.data["about"] == tj2)
    assert story2.state[tw2].open and story2.state[tw2].wait == until(tj2)

    eff_lost2 = story2("run.ended", rj2_retry, outcome="lost", result="lost: box gone again")
    assert len([e for e in eff_lost2 if e.kind == "run.start" and e.data["role"] == "owner"]) == 1
    assert story2.state[tw2].open and story2.state[tw2].wait == OWNER
    assert blocked_by(story2.state, story2.state[tw2]) == {tj2: "lost"}
    assert_sound(story2)

    # 3. Stopping caller before yield job finishes ok wakes coordinator with the job result; stopping job blocks caller.
    story3, ask3 = setup_story(caps=2, job_caps=2)
    e3 = story3("task", ask3, brief="stopped caller", role="research")
    tw3, rw3 = f"task-{story3.state.seq}", next(e.data["run"] for e in e3 if e.kind == "run.start")
    idle_lane(story3)
    ej3 = story3(
        "task", ask3, brief="orphan job", role=JOB, run=rw3, needs={"command": "bench", "host": BOX, "yield": True}
    )
    tj3, rj3 = f"task-{story3.state.seq}", next(e.data["run"] for e in ej3 if e.kind == "run.start")
    story3("run.ended", rw3, outcome="ok", result="yielding")
    story3("task.stopped", tw3, why="cancelled")
    idle_lane(story3)
    eff_orphan = story3("run.ended", rj3, outcome="ok", result="orphan result")
    assert len([e for e in eff_orphan if e.kind == "run.start" and e.data["role"] == "owner"]) == 1
    assert not story3.state[tj3].open and story3.state[tj3].outcome == "ok"
    assert_sound(story3)

    story4, ask4 = setup_story(caps=2, job_caps=2)
    e4 = story4("task", ask4, brief="waiting caller", role="research")
    tw4, rw4 = f"task-{story4.state.seq}", next(e.data["run"] for e in e4 if e.kind == "run.start")
    idle_lane(story4)
    story4("task", ask4, brief="stopped job", role=JOB, run=rw4, needs={"command": "bench", "host": BOX, "yield": True})
    tj4 = f"task-{story4.state.seq}"
    story4("run.ended", rw4, outcome="ok", result="yielding")
    story4("task.stopped", tj4, why="not needed")
    assert story4.state[tw4].open and story4.state[tw4].wait == OWNER
    assert blocked_by(story4.state, story4.state[tw4]) == {tj4: "stopped"}
    assert_sound(story4)

    # 3b. Rewiring caller away from yield job wakes coordinator on ok; lane.stopped closes yielded pair quietly.
    story5, ask5 = setup_story(caps=2, job_caps=2)
    e5 = story5("task", ask5, brief="rewired caller", role="research")
    tw5, rw5 = f"task-{story5.state.seq}", next(e.data["run"] for e in e5 if e.kind == "run.start")
    idle_lane(story5)
    ej5 = story5(
        "task", ask5, brief="detached job", role=JOB, run=rw5, needs={"command": "bench", "host": BOX, "yield": True}
    )
    tj5, rj5 = f"task-{story5.state.seq}", next(e.data["run"] for e in ej5 if e.kind == "run.start")
    story5("run.ended", rw5, outcome="ok", result="yielding")
    story5("task.updated", tw5, after=[])
    eff_det = story5("run.ended", rj5, outcome="ok", result="detached ok")
    assert len([e for e in eff_det if e.kind == "run.start" and e.data["role"] == "owner"]) == 1
    assert not story5.state[tj5].open and story5.state[tw5].open
    assert_sound(story5)

    # Rewiring caller away while another live task still depends on the job holds it without waking.
    story5b, ask5b = setup_story(caps=2, job_caps=2)
    e5b = story5b("task", ask5b, brief="rewired caller 2", role="research")
    tw5b, rw5b = f"task-{story5b.state.seq}", next(e.data["run"] for e in e5b if e.kind == "run.start")
    idle_lane(story5b)
    ej5b = story5b(
        "task", ask5b, brief="shared job", role=JOB, run=rw5b, needs={"command": "bench", "host": BOX, "yield": True}
    )
    tj5b, rj5b = f"task-{story5b.state.seq}", next(e.data["run"] for e in ej5b if e.kind == "run.start")
    story5b("task", ask5b, brief="other consumer", role="research", after=[tj5b])
    t_other = f"task-{story5b.state.seq}"
    story5b("run.ended", rw5b, outcome="ok", result="yielding")
    story5b("task.updated", tw5b, after=[])
    eff_shared = story5b("run.ended", rj5b, outcome="ok", result="shared ok")
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_shared)
    assert any(e.kind == "run.start" and e.data["about"] == t_other for e in eff_shared)
    assert story5b.state["lane-a"].held == (story5b.state.seq,)
    assert_sound(story5b)

    story6, ask6 = setup_story(caps=2, job_caps=2)
    e6 = story6("task", ask6, brief="stopped lane worker", role="research")
    tw6, rw6 = f"task-{story6.state.seq}", next(e.data["run"] for e in e6 if e.kind == "run.start")
    idle_lane(story6)
    ej6 = story6(
        "task",
        ask6,
        brief="stopped lane job",
        role=JOB,
        run=rw6,
        needs={"command": "bench", "host": BOX, "yield": True},
    )
    tj6, rj6 = f"task-{story6.state.seq}", next(e.data["run"] for e in ej6 if e.kind == "run.start")
    story6("run.ended", rw6, outcome="ok", result="yielding")
    story6("lane.stopped", "lane-a", why="done")
    eff_late = story6("run.ended", rj6, outcome="ok", result="late job")
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_late)
    assert not story6.state[tw6].open and not story6.state[tj6].open
    assert_sound(story6)

    # 4. Full SQLite replay, rendered coordinator prompt (no leaked yield-job event), and legacy saved needs["for"].
    home = tmp_path / "home"
    home.mkdir()
    db_path = home / "log.db"
    monkeypatch.setattr(run, "HOME", home)
    ev_log, state = Log(db_path), State()
    wakes: list[tuple[int, str, str, list[int]]] = []

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> list[tuple[str, Any]]:
        nonlocal state
        state, box = ev_log.append(state, at, kind, subject, data)
        for _, eff in box:
            if eff.kind == "run.start":
                wakes.append((state.seq, eff.data["role"], eff.data["about"], list(eff.data.get("events", ()))))
        return box

    step(1.0, "budget.configured", BUDGET, DEFAULT | {"caps": 1, "job_caps": 4})
    step(2.0, "owner.said", "C1/1.0", {"text": "replay yield", "channel": "C1"})
    step(3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    step(4.0, "run.ended", "run-3", {"outcome": "ok"})
    if state["lane-a"].run:
        step(4.5, "run.ended", state["lane-a"].run, {"outcome": "ok"})
    assert state["lane-a"].run is None
    box_w = step(5.0, "task", "ask-2", {"brief": "worker", "role": "research"})
    tw_r = f"task-{state.seq}"
    rw_r = next(eff.data["run"] for _, eff in box_w if eff.kind == "run.start")
    box_j = step(
        6.0,
        "task",
        "ask-2",
        {"brief": "bench", "role": JOB, "run": rw_r, "needs": {"command": "bench", "host": BOX, "yield": True}},
    )
    tj_r = f"task-{state.seq}"
    rj_r = next(eff.data["run"] for _, eff in box_j if eff.kind == "run.start")
    step(7.0, "run.ended", rw_r, {"outcome": "ok", "result": "yielding"})

    # Verify legacy saved Task.needs["for"] loads without refold and hands off quietly with no held event.
    raw = json.loads(ev_log.db.execute("select data from subjects where id = ?", (tj_r,)).fetchone()[0])
    assert raw["needs"]["for"] == tw_r
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        leg_log = Log(db_path)
        loaded = leg_log.replay()
        leg_log.db.close()
        assert loaded[tj_r].needs.get("for") == tw_r
    after_ok, eff_ok = reduce.reduce(
        loaded, Event(loaded.seq + 1, 8.0, "run.ended", rj_r, {"outcome": "ok", "result": "ok"})
    )
    assert not any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff_ok)
    assert after_ok["lane-a"].held == () and after_ok["lane-a"].pending == ()
    assert any(e.kind == "run.start" and e.data["about"] == tw_r for e in eff_ok)

    # Complete the yielded job and resumed worker through the log and verify the coordinator prompt has no leaked event.
    box_j_ok = step(8.0, "run.ended", rj_r, {"outcome": "ok", "result": "p99=7ms"})
    j_ok_seq = state.seq
    assert state["lane-a"].held == () and state["lane-a"].pending == ()
    rw_r2 = next(eff.data["run"] for _, eff in box_j_ok if eff.kind == "run.start" and eff.data["about"] == tw_r)
    box_w_ok = step(9.0, "run.ended", rw_r2, {"outcome": "ok", "result": "worker done"})
    w_ok_seq = state.seq
    [turn_eff] = [eff for _, eff in box_w_ok if eff.kind == "run.start" and eff.data["role"] == "owner"]
    assert turn_eff.data["events"] == [w_ok_seq] and j_ok_seq not in turn_eff.data["events"]
    ev_log.db.close()

    prompt_events = json.loads(run.prompt(state, turn_eff.data))["events"]
    assert [e["seq"] for e in prompt_events] == [w_ok_seq]
    assert all(e["subject"] != rj_r for e in prompt_events)

    # Full replay from seq 0 matches live state, held events, and wake sequence identically.
    replay_log = Log(db_path)
    folded, replay_wakes = State(), []
    for ev in replay_log.events():
        folded, effs = reduce.reduce(folded, ev)
        for eff in effs:
            if eff.kind == "run.start":
                replay_wakes.append((ev.seq, eff.data["role"], eff.data["about"], list(eff.data.get("events", ()))))
    assert replay_wakes == wakes
    assert folded == state
    assert replay_log.replay(rebuild=True) == state
    replay_log.db.close()
