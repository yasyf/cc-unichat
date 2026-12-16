from __future__ import annotations

import gc
import weakref
from collections.abc import Iterator, Mapping
from dataclasses import replace
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, daemon, doc, hosts, pages, run
from cc_unichat.hosts import BOX, JOB, blocked_by, dep_evidence, lane_caps
from cc_unichat.model import OWNER, Event, Run, State, Subject, Task, Wait, until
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


def test_blocked_by_caches_live_runs_per_state_and_usable_title_uses_bounded_lru_cache() -> None:
    class Counted(Mapping[str, Subject]):
        def __init__(self, inner: Mapping[str, Subject]) -> None:
            self.inner, self.scans = inner, 0

        def __getitem__(self, key: str) -> Subject:
            return self.inner[key]

        def __iter__(self) -> Iterator[str]:
            self.scans += 1
            return iter(self.inner)

        def __len__(self) -> int:
            return len(self.inner)

    t1 = Task(id="task-1", wait=until("run-1"), ask="ask-1", lane="lane-a", brief="root")
    t2 = Task(id="task-2", wait=until("task-1"), ask="ask-1", lane="lane-a", brief="child a", after=("task-1",))
    t3 = Task(id="task-3", wait=until("task-1"), ask="ask-1", lane="lane-a", brief="child b", after=("task-1",))
    t4 = Task(id="task-4", wait=until("task-1"), ask="ask-1", lane="lane-a", brief="child c", after=("task-1",))
    r1 = Run(id="run-1", wait=Wait(deadline=60.0), role="builder", about="task-1", lane="lane-a")
    rj = Run(id="run-2", wait=Wait(deadline=60.0), role="judge", about="task-2", lane="lane-a")
    rh = Run(id="run-3", wait=Wait(deadline=60.0), role="builder", about="task-3", lane="lane-a", held={"why": "cap"})
    base = State().put(t1, t2, t3, t4, r1, rj, rh)
    counted = Counted(base.subjects)
    state = State(subjects=counted, seq=base.seq, defects=base.defects)

    for task in (t2, t3, t4):
        assert blocked_by(state, task) == {"task-1": "running"}
    assert counted.scans == 1

    next_state = state.put(replace(r1, wait=None, outcome="ok"))
    assert blocked_by(next_state, t2) == {"task-1": "queued"}

    ref = weakref.ref(state)
    del state
    gc.collect()
    assert ref() is None

    doc.usable_title.cache_clear()
    info = doc.usable_title.cache_info()
    assert isinstance(info.maxsize, int) and info.maxsize > 0
    assert doc.usable_title("Fix parser crash", "fix parser crash on empty input") is True
    assert doc.usable_title("Fix parser crash", "fix parser crash on empty input") is True
    assert doc.usable_title("Need to answer?", "need to answer") is False
    after = doc.usable_title.cache_info()
    assert after.hits == 1 and after.misses == 2
    assert "@lru_cache" not in doc.title_rules()
