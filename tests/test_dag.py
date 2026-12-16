from __future__ import annotations

import asyncio
import json
from pathlib import Path
from random import Random
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, hosts, log, pages, reduce, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.hosts import BOX, JOB, lane_caps, queued
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Effect, Event, Run, State, Task, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story

pytestmark = pytest.mark.anyio


def dag_story(**overrides: Any) -> Story:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | overrides))
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="run dag")
    story("run.ended", f"run-{story.state.seq}", outcome="ok")
    return story


def started_about(effects: list[Effect], *, role: str | None = None) -> list[str]:
    return [e.data["about"] for e in effects if e.kind == "run.start" and (role is None or e.data["role"] == role)]


def live_run(state: State, task_id: str) -> str:
    return next(r.id for r in state.live(Run) if r.about == task_id and r.role != "judge")


def test_more_than_ten_roots_fan_out_fan_in_deeper_generation_and_no_barrier_refill() -> None:
    story = dag_story(caps=10, job_caps=30)
    roots: list[str] = []
    started: list[str] = []
    for i in range(14):
        effs = story("task", "ask-3", brief=f"root {i}", role="builder")
        roots.append(f"task-{story.state.seq}")
        started += started_about(effs, role="builder")

    # Exactly 10 roots start immediately; the remaining 4 queue in submission order.
    assert started == roots[:10]
    assert [t.id for t in queued(story.state)] == roots[10:]
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}

    # Fan-out children (gen 1) from root 0, a grandchild (gen 2), and a mixed-depth fan-in join (gen 2).
    story("task", "ask-3", brief="child 1", role="builder", after=[roots[0]])
    c1 = f"task-{story.state.seq}"
    story("task", "ask-3", brief="child 2", role="builder", after=[roots[0]])
    c2 = f"task-{story.state.seq}"
    story("task", "ask-3", brief="grandchild", role="builder", after=[c1])
    g1 = f"task-{story.state.seq}"
    story("task", "ask-3", brief="fan-in join", role="builder", after=[roots[1], c1])
    join = f"task-{story.state.seq}"

    gens = hosts.generations(story.state)
    assert (gens[roots[0]], gens[c1], gens[c2], gens[g1], gens[join]) == (0, 1, 1, 2, 2)
    assert story.state[c1].wait == until(roots[0])
    assert story.state[join].wait == until(roots[1], c1)
    assert dangling(story.state) == [] and stalled(story.state) == []

    # Root 0 finishes (with batch=True, so coordinator does NOT wake): child 1 (gen 1) beats ready roots 10..13!
    effs = story("run.ended", live_run(story.state, roots[0]), outcome="ok")
    assert story.state["lane-a"].run is None
    assert started_about(effs, role="owner") == []
    assert started_about(effs, role="builder") == [c1]
    assert [t.id for t in queued(story.state)] == [c2, *roots[10:]]

    # Root 1 finishes: child 2 (gen 1) takes the slot; fan-in join drops closed root 1 from its wait (no dangling ref).
    effs = story("run.ended", live_run(story.state, roots[1]), outcome="ok")
    assert started_about(effs, role="builder") == [c2]
    assert story.state[join].wait == until(c1)
    assert dangling(story.state) == [] and stalled(story.state) == []

    # Root 2 finishes while no deeper tasks are ready: fills capacity immediately with root 10 (no barrier/batch stall).
    effs = story("run.ended", live_run(story.state, roots[2]), outcome="ok")
    assert started_about(effs, role="builder") == [roots[10]]

    # Child 1 finishes: unlocks both grandchild (gen 2) and fan-in join (gen 2), competing ahead of roots 11..13!
    effs = story("run.ended", live_run(story.state, c1), outcome="ok")
    assert started_about(effs, role="builder") == [g1]
    assert [t.id for t in queued(story.state)] == [join, *roots[11:]]

    # Next root ends -> fan-in join (gen 2) takes the slot before gen-0 roots.
    effs = story("run.ended", live_run(story.state, roots[3]), outcome="ok")
    assert started_about(effs, role="builder") == [join]
    assert [t.id for t in queued(story.state)] == roots[11:]
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_reprioritization_changes_next_admission_without_interrupting_running_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = dag_story(caps=2, job_caps=4)
    tasks: list[str] = []
    for i in range(5):
        story("task", "ask-3", brief=f"work {i}", role="builder")
        tasks.append(f"task-{story.state.seq}")

    r0, r1 = live_run(story.state, tasks[0]), live_run(story.state, tasks[1])
    assert [t.id for t in queued(story.state)] == tasks[2:]

    # Reprioritize pending work (and even update a running task's priority): running work is untouched.
    eff_a = story("task.updated", tasks[4], priority=10)
    eff_b = story("task.updated", tasks[3], priority=5)
    eff_c = story("task.updated", tasks[0], priority=-1)
    assert not any(e.kind in ("run.start", "run.stop") for e in eff_a + eff_b + eff_c)
    assert story.state[r0].open and story.state[r1].open
    assert [t.id for t in queued(story.state)] == [tasks[4], tasks[3], tasks[2]]

    # Next admissions follow explicit priority, then stable seq tiebreak.
    assert started_about(story("run.ended", r0, outcome="ok"), role="builder") == [tasks[4]]
    assert started_about(story("run.ended", r1, outcome="ok"), role="builder") == [tasks[3]]
    assert started_about(story("run.ended", live_run(story.state, tasks[4]), outcome="ok"), role="builder") == [
        tasks[2]
    ]

    # Local pool (held runs in spend.gate) also respects priority + generation + lowered configured LOCAL cap.
    monkeypatch.setitem(hosts.PROFILES["hosts"], "local", 2)
    local_story = dag_story(caps=6, job_caps=2)
    loc: list[str] = []
    for i in range(4):
        local_story("task", "ask-3", brief=f"local {i}", role="research")
        loc.append(f"task-{local_story.state.seq}")
    local_story("task", "ask-3", brief="local child", role="research", after=[loc[0]])
    loc_child = f"task-{local_story.state.seq}"

    running_loc = [r for r in local_story.state.live(Run) if r.role == "research" and r.held is None]
    held_loc = [r for r in local_story.state.live(Run) if r.role == "research" and r.held is not None]
    assert [r.about for r in running_loc] == loc[:2]
    assert [r.about for r in held_loc] == loc[2:]

    # Boost loc[3] over loc[2] while both are held; running local tasks are not interrupted.
    local_story("task.updated", loc[3], priority=7)
    assert all(local_story.state[r.id].open and local_story.state[r.id].held is None for r in running_loc)

    # Ending loc[0] unblocks loc_child (gen 1, prio 0); held root loc[3] (prio 7) starts ahead of it.
    effs_1 = local_story("run.ended", live_run(local_story.state, loc[0]), outcome="ok")
    assert started_about(effs_1, role="research") == [loc[3]]

    # Ending loc[1] next starts deeper loc_child (gen 1, prio 0) ahead of held root loc[2] (gen 0, prio 0).
    effs_2 = local_story("run.ended", live_run(local_story.state, loc[1]), outcome="ok")
    assert started_about(effs_2, role="research") == [loc_child]
    assert dangling(local_story.state) == [] and stalled(local_story.state) == []


def test_ready_same_rank_tasks_order_by_explicit_priority_then_depth() -> None:
    story = dag_story(caps=1, job_caps=1)
    story("task", "ask-3", brief="running root", role="builder")
    root = f"task-{story.state.seq}"
    story("task", "ask-3", brief="shallow 470", role="builder", priority=470)
    shallow_470 = f"task-{story.state.seq}"
    story("task", "ask-3", brief="sessions-T2", role="builder", priority=60000)
    sessions_t2 = f"task-{story.state.seq}"
    story("task", "ask-3", brief="task-256933", role="builder", priority=51000)
    t_51000 = f"task-{story.state.seq}"
    story("task", "ask-3", brief="deep 470", role="builder", after=[root], priority=470)
    deep_470 = f"task-{story.state.seq}"

    effs = story("run.ended", live_run(story.state, root), outcome="ok")
    assert started_about(effs, role="builder") == [sessions_t2]
    assert [t.id for t in queued(story.state)] == [t_51000, deep_470, shallow_470]
    effs = story("run.ended", live_run(story.state, sessions_t2), outcome="ok")
    assert started_about(effs, role="builder") == [t_51000]
    effs = story("run.ended", live_run(story.state, t_51000), outcome="ok")
    assert started_about(effs, role="builder") == [deep_470]


def test_saturated_agent_pool_runs_spikes_whose_results_queue_agent_successors_and_respects_lower_caps() -> None:
    story = dag_story(caps=3, job_caps=4, repo_caps={"o/low": {"agents": 2, "jobs": 3}})
    story("lane.configured", "lane-a", context="o/low:docs")
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 0, "cap": 2, "scope": "lane"}
    assert lane_caps(story.state, story.state["lane-a"])["jobs"] == {"in_use": 0, "cap": 3, "scope": "shared"}

    # Saturate lane agent pool (cap 2 from repo_caps) and queue two gen-0 agent roots behind them.
    agents: list[str] = []
    for i in range(4):
        story("task", "ask-3", brief=f"agent {i}", role="builder", repo="o/low")
        agents.append(f"task-{story.state.seq}")
    assert [t.id for t in queued(story.state)] == agents[2:]

    # Launch 4 computational spikes (cap 3 from repo_caps): 3 start immediately even while agents are saturated.
    spikes: list[str] = []
    started_jobs: list[str] = []
    for i in range(4):
        effs = story(
            "task",
            "ask-3",
            brief=f"spike {i}",
            role=JOB,
            repo="o/low",
            needs={"command": f"bench {i}", "host": BOX},
        )
        spikes.append(f"task-{story.state.seq}")
        started_jobs += started_about(effs, role=JOB)
    assert started_jobs == spikes[:3]
    assert lane_caps(story.state, story.state["lane-a"])["agents"]["in_use"] == 2
    assert lane_caps(story.state, story.state["lane-a"])["jobs"]["in_use"] == 3

    # Agent successors depending on spikes stay blocked without occupying agent or job slots.
    story("task", "ask-3", brief="analyze spike 0", role="builder", repo="o/low", after=[spikes[0]])
    succ_0 = f"task-{story.state.seq}"
    story("task", "ask-3", brief="combine 0+1", role="builder", repo="o/low", after=[spikes[0], spikes[1]])
    succ_01 = f"task-{story.state.seq}"
    assert hosts.blocked_by(story.state, story.state[succ_0]) == {spikes[0]: "running"}
    assert hosts.blocked_by(story.state, story.state[succ_01]) == {spikes[0]: "running", spikes[1]: "running"}

    # Spike 0 finishes: starts queued spike 3 in job pool AND moves succ_0 (gen 1) into the saturated agent queue.
    effs = story("run.ended", live_run(story.state, spikes[0]), outcome="ok", result="p99=11ms")
    assert started_about(effs, role=JOB) == [spikes[3]]
    assert started_about(effs, role="builder") == []
    assert [t.id for t in queued(story.state)] == [succ_0, agents[2], agents[3]]
    assert story.state[succ_01].wait == until(spikes[1])

    # An agent finishes: succ_0 (gen 1, unblocked by spike 0) beats gen-0 roots agents[2], agents[3]!
    story(
        "task",
        "ask-3",
        brief="post-agent spike",
        role=JOB,
        repo="o/low",
        after=[agents[0]],
        needs={"command": "bench after", "host": BOX},
    )
    post_job = f"task-{story.state.seq}"
    story("run.ended", live_run(story.state, spikes[2]), outcome="ok")
    effs = story("run.ended", live_run(story.state, agents[0]), outcome="ok")
    assert started_about(effs, role="builder") == [succ_0]
    assert started_about(effs, role=JOB) == [post_job]

    # Spike 1 finishes: succ_01 (gen 1) queues ahead of gen-0 roots; next freed agent picks succ_01.
    story("run.ended", live_run(story.state, spikes[1]), outcome="ok", result="p99=9ms")
    assert [t.id for t in queued(story.state)] == [succ_01, agents[2], agents[3]]
    effs = story("run.ended", live_run(story.state, agents[1]), outcome="ok")
    assert started_about(effs, role="builder") == [succ_01]
    assert dangling(story.state) == [] and stalled(story.state) == []


async def test_missing_cyclic_and_invalid_deps_rejected_and_failed_or_stopped_prereqs_block(
    tmp_path: Path,
) -> None:
    d = Daemon(Log(tmp_path / "dag.db"), {}, now=lambda: 100.0)
    d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2, "job_caps": 2})
    d.submit("owner.said", "C1/1.0", {"text": "work a", "channel": "C1"})
    d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    d.submit("owner.said", "C2/1.0", {"text": "work b", "channel": "C2"})
    ask_b = f"ask-{d.state.seq}"
    d.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
    owner_a = d.state["lane-a"].run
    d.submit("task", ask_b, {"brief": "other lane task", "role": "builder"})
    other_task = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "checkback", "at": 9999.0})
    cb_task = f"task-{d.state.seq}"

    before_seq, before_defects = d.state.seq, dict(d.state.defects)

    # Reject missing dep, non-task dep, cross-lane dep, check-back dep, bool priority, and --at + --after.
    bad_requests = [
        (
            {"kind": "task", "subject": "ask-2", "data": {"run": owner_a, "brief": "x", "after": ["task-999"]}},
            "unknown",
        ),
        (
            {"kind": "task", "subject": "ask-2", "data": {"run": owner_a, "brief": "x", "after": ["ask-2"]}},
            "not a task",
        ),
        (
            {"kind": "task", "subject": "ask-2", "data": {"run": owner_a, "brief": "x", "after": [other_task]}},
            "outside",
        ),
        (
            {"kind": "task", "subject": "ask-2", "data": {"run": owner_a, "brief": "x", "after": [cb_task]}},
            "schedulable",
        ),
        (
            {
                "kind": "task",
                "subject": "ask-2",
                "data": {
                    "run": owner_a,
                    "brief": "x",
                    "role": JOB,
                    "needs": {"command": "echo 1"},
                    "after": ["task-999"],
                },
            },
            "unknown",
        ),
        ({"kind": "task", "subject": "ask-2", "data": {"run": owner_a, "brief": "x", "priority": True}}, "integer"),
        (
            {
                "kind": "task",
                "subject": "ask-2",
                "data": {"run": owner_a, "brief": "x", "at": 9999.0, "after": [other_task]},
            },
            "check-back",
        ),
    ]
    for req, expected in bad_requests:
        reply = d.answer(req)
        assert "refused" in reply and expected in reply["refused"], (req, reply)
    assert d.state.seq == before_seq and dict(d.state.defects) == before_defects

    def add_task(brief: str, **extra: Any) -> str:
        reply = d.answer({"kind": "task", "subject": "ask-2", "data": {"run": owner_a, "brief": brief, **extra}})
        return f"task-{reply['seq']}"

    # Build a 3-node pending chain: A -> B -> C (fill cap first with 2 blockers so A has no run yet).
    d.submit("task", "ask-2", {"brief": "slot 1", "role": "builder"})
    slot1 = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "slot 2", "role": "builder"})
    slot2 = f"task-{d.state.seq}"
    a, b = add_task("A"), ""
    b = add_task("B", after=[a])
    c = add_task("C", after=[b])

    # Self-cycle, 2-node cycle, 3-node cycle, cross-lane update, and dep change on running task are all rejected.
    assert (
        "cyclic" in d.answer({"kind": "task.updated", "subject": a, "data": {"run": owner_a, "after": [a]}})["refused"]
    )
    assert (
        "cyclic" in d.answer({"kind": "task.updated", "subject": a, "data": {"run": owner_a, "after": [b]}})["refused"]
    )
    assert (
        "cyclic" in d.answer({"kind": "task.updated", "subject": a, "data": {"run": owner_a, "after": [c]}})["refused"]
    )
    assert (
        "once a run exists"
        in d.answer({"kind": "task.updated", "subject": slot1, "data": {"run": owner_a, "after": [a]}})["refused"]
    )
    assert (
        "outside"
        in d.answer({"kind": "task.updated", "subject": other_task, "data": {"run": owner_a, "priority": 5}})["refused"]
    )

    # First-try lost retry keeps downstream waiting (NOT failed-blocked); failure on 2nd try blocks downstream!
    child_of_slot1 = add_task("after slot1", after=[slot1])
    d.submit("run.ended", live_run(d.state, slot1), {"outcome": "lost", "result": "lost: dropped"})
    assert d.state[slot1].open and d.state[child_of_slot1].wait == until(slot1)
    assert hosts.blocked_by(d.state, d.state[child_of_slot1]) == {slot1: "running"}

    d.submit("run.ended", live_run(d.state, slot1), {"outcome": "lost", "result": "lost: dropped again"})
    assert not d.state[slot1].open and d.state[slot1].outcome == "lost"
    assert d.state[child_of_slot1].open and d.state[child_of_slot1].wait == OWNER
    assert not any(r.about == child_of_slot1 for r in d.state.of(Run))
    assert hosts.blocked_by(d.state, d.state[child_of_slot1]) == {slot1: "lost"}

    # Failed prerequisite blocks child; stopped prerequisite blocks direct & transitive chain.
    d.submit("run.ended", live_run(d.state, slot2), {"outcome": "failed", "result": "exit 1"})
    d.submit("task.stopped", a, {"why": "no longer valid"})
    assert d.state[b].open and d.state[b].wait == OWNER
    assert d.state[c].open and d.state[c].wait == until(b)
    assert not any(r.about in (b, c) for r in d.state.of(Run))
    assert dangling(d.state) == [] and stalled(d.state) == []

    # Blockers are exposed in show, projection, task_row, pages.task_info, and spend.live.
    shown_b = d.answer({"kind": "show", "subject": b})
    assert shown_b["after"] == (a,) and shown_b["generation"] == 1 and shown_b["blocked_by"] == {a: "stopped"}
    proj_tasks = {t["id"]: t for t in run.projection(d.state, "lane-a")["tasks"]}
    assert proj_tasks[b]["blocked_by"] == {a: "stopped"} and proj_tasks[b]["gen"] == 1
    assert proj_tasks[c]["blocked_by"] == {b: "blocked"} and proj_tasks[c]["gen"] == 2
    assert run.task_row(d.state, d.state[b])["status"] == "blocked"
    assert run.task_row(d.state, d.state[b])["blocked_by"] == {a: "stopped"}
    assert pages.task_info(d.state, d.state[b], ())[:2] == ("held", f"Blocked by {a} (stopped)")
    assert f"blocked by {a} (stopped)" in spend.live(d.state, 0.0)

    # Re-wiring blocked B with --clear-after unblocks B and starts it immediately (slots are now free!).
    assert "seq" in d.answer({"kind": "task.updated", "subject": b, "data": {"run": owner_a, "after": []}})
    assert any(r.about == b for r in d.state.live(Run))
    assert dangling(d.state) == [] and stalled(d.state) == []

    for t in list(d.running):
        t.cancel()
    await asyncio.gather(*list(d.running), return_exceptions=True)
    if d.timer:
        d.timer.cancel()
    d.log.db.close()


async def test_restart_and_full_replay_preserve_exact_deterministic_admission_order_without_duplicates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "replay.db"
    events_log, state = Log(db_path), State()
    live_admissions: list[tuple[int, str, str]] = []

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> None:
        nonlocal state
        state, box = events_log.append(state, at, kind, subject, data)
        for _, eff in box:
            if eff.kind == "run.start" and eff.data["role"] != "owner":
                live_admissions.append((state.seq, eff.data["role"], eff.data["about"]))

    step(1.0, "budget.configured", BUDGET, DEFAULT | {"caps": 2, "job_caps": 2})
    step(2.0, "owner.said", "C1/1.0", {"text": "dag replay", "channel": "C1"})
    step(3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    step(4.0, "run.ended", "run-3", {"outcome": "ok"})

    # 4 roots + 1 spike + 1 child of root 0 + 1 agent successor of spike.
    roots = []
    for i in range(4):
        step(5.0 + i, "task", "ask-2", {"brief": f"r{i}", "role": "builder"})
        roots.append(f"task-{state.seq}")
    step(
        10.0,
        "task",
        "ask-2",
        {"brief": "spike", "role": JOB, "needs": {"command": "echo 1", "host": BOX}},
    )
    spike = f"task-{state.seq}"
    step(11.0, "task", "ask-2", {"brief": "child-r0", "role": "builder", "after": [roots[0]]})
    child_r0 = f"task-{state.seq}"
    step(12.0, "task", "ask-2", {"brief": "after-spike", "role": "builder", "after": [spike]})
    after_spike = f"task-{state.seq}"
    step(13.0, "task.updated", roots[3], {"priority": 9})

    # Simulate restart mid-flight: already-running tasks must not get duplicate starts.
    events_log.db.execute("delete from outbox")
    events_log.db.close()

    started_on_restart: list[tuple[str, str]] = []

    async def capture_start(id: str, effect: Effect, st: State) -> Outcome:
        started_on_restart.append((effect.data["role"], effect.data["about"]))
        return "run.started", effect.data["run"], {"host": "sim", "stream": f"/s/{id}.jsonl"}

    async def noop(id: str, effect: Effect, st: State) -> Outcome:
        return "reacted", effect.data.get("ref", id), {}

    restarted = Daemon(
        Log(db_path),
        {"run.start": capture_start, "run.check": noop, "run.follow": noop, "host.release": noop, "title": noop},
        now=lambda: 20.0,
    )
    restarted.started()
    restarted.resume()
    await asyncio.sleep(0.05)
    assert started_on_restart == []
    assert restarted.state[roots[3]].priority == 9
    assert restarted.state[child_r0].after == (roots[0],)
    assert restarted.state[after_spike].after == (spike,)

    # Finish spike and root 0 after restart -> refill picks priority roots[3], then gen-1 children, then roots[2].
    def submit(kind: str, subject: str, data: dict[str, Any]) -> None:
        before_out = {id for id, _ in restarted.log.pending()}
        restarted.submit(kind, subject, data)
        for id, eff in restarted.log.pending():
            if id not in before_out and eff.kind == "run.start" and eff.data["role"] != "owner":
                live_admissions.append((restarted.state.seq, eff.data["role"], eff.data["about"]))

    submit("run.ended", live_run(restarted.state, spike), {"outcome": "ok"})
    submit("run.ended", live_run(restarted.state, roots[0]), {"outcome": "ok"})
    submit("run.ended", live_run(restarted.state, roots[1]), {"outcome": "ok"})
    submit("run.ended", live_run(restarted.state, child_r0), {"outcome": "ok"})
    submit("run.ended", live_run(restarted.state, after_spike), {"outcome": "ok"})

    live_state = restarted.state
    for t in list(restarted.running):
        t.cancel()
    await asyncio.gather(*list(restarted.running), return_exceptions=True)
    if restarted.timer:
        restarted.timer.cancel()
    restarted.log.db.close()

    # Pure replay from seq 0 produces identical state AND identical run.start admission sequence!
    replay_log = Log(db_path)
    folded, replay_admissions = State(), []
    for ev in replay_log.events():
        folded, effs = reduce.reduce(folded, ev)
        for eff in effs:
            if eff.kind == "run.start" and eff.data["role"] != "owner":
                replay_admissions.append((ev.seq, eff.data["role"], eff.data["about"]))

    assert replay_admissions == live_admissions
    assert [about for _, role, about in replay_admissions if role == "builder"] == [
        roots[0],
        roots[1],
        roots[3],
        child_r0,
        after_spike,
        roots[2],
    ]
    assert folded == live_state
    assert replay_log.replay(rebuild=True) == live_state
    replay_log.db.close()

    # Legacy Task rows lacking after/priority load with defaults () and 0 without refolding.
    legacy_db = tmp_path / "legacy-task.db"
    llog, lstate = Log(legacy_db), State()
    lstate, _ = llog.append(lstate, 1.0, "owner.said", "C1/1.0", {"text": "old", "channel": "C1"})
    lstate, _ = llog.append(lstate, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    lstate, _ = llog.append(lstate, 3.0, "task", "ask-1", {"brief": "old task"})
    raw = json.loads(llog.db.execute("select data from subjects where id = 'task-3'").fetchone()[0])
    raw.pop("after", None)
    raw.pop("priority", None)
    llog.db.execute("update subjects set data = ? where id = 'task-3'", (json.dumps(raw),))
    saved_schema = json.loads(llog.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved_schema["Task"].pop("after", None)
    saved_schema["Task"].pop("priority", None)
    llog.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema),))
    llog.db.close()

    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        loaded = Log(legacy_db).replay()
        assert loaded["task-3"].after == () and loaded["task-3"].priority == 0


def test_cli_dag_options_and_schedule_command(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    runner = CliRunner()

    r1 = runner.invoke(
        cli.main, ["task", "ask-1", "Child", "--after", "task-2", "--after", "task-3", "--priority", "5"]
    )
    r2 = runner.invoke(cli.main, ["job", "ask-1", "--after", "task-2", "--priority", "3", "--", "pytest", "-q"])
    r3 = runner.invoke(cli.main, ["schedule", "task-4", "--priority", "10", "--ledger", "boosted"])
    r4 = runner.invoke(cli.main, ["schedule", "task-4", "--after", "task-2", "--after", "task-5"])
    r5 = runner.invoke(cli.main, ["schedule", "task-4", "--clear-after"])
    assert all(r.exit_code == 0 for r in (r1, r2, r3, r4, r5))
    assert sent == [
        ("task", "ask-1", {"brief": "Child", "role": "builder", "after": ["task-2", "task-3"], "priority": 5}),
        (
            "task",
            "ask-1",
            {
                "brief": "pytest -q",
                "role": JOB,
                "needs": {"command": "pytest -q", "host": BOX},
                "after": ["task-2"],
                "priority": 3,
            },
        ),
        ("task.updated", "task-4", {"priority": 10, "ledger": "boosted"}),
        ("task.updated", "task-4", {"after": ["task-2", "task-5"]}),
        ("task.updated", "task-4", {"after": []}),
    ]

    assert runner.invoke(cli.main, ["schedule", "task-4"]).exit_code == 2
    assert runner.invoke(cli.main, ["schedule", "task-4", "--after", "task-2", "--clear-after"]).exit_code == 2
    assert runner.invoke(cli.main, ["task", "ask-1", "cb", "--at", "20m", "--after", "task-2"]).exit_code == 2
    assert runner.invoke(cli.main, ["task", "ask-1", "cb", "--at", "20m", "--priority", "0"]).exit_code == 2

    shown = cli.usage()
    assert "ccu schedule TASK" in shown and "--after TASK" in shown and "--priority INT" in shown


@pytest.mark.parametrize("seed", range(100))
def test_property_dag_scheduler_invariants_across_pools_failures_stops_and_reprioritizations(seed: int) -> None:
    rng, state = Random(seed), State()
    cap_agents, cap_jobs = rng.choice([2, 3]), rng.choice([2, 3])
    cfg = DEFAULT | {"caps": cap_agents, "job_caps": cap_jobs}
    state, _ = reduce.reduce(state, Event(1, 1.0, "budget.configured", BUDGET, cfg))
    state, _ = reduce.reduce(state, Event(2, 2.0, "lane.configured", "lane-a", {"channel": "C1"}))
    state, _ = reduce.reduce(state, Event(3, 3.0, "lane.asked", "lane-a", {"text": "dag"}))
    state, _ = reduce.reduce(state, Event(4, 4.0, "run.ended", "run-3", {"outcome": "ok"}))

    for step in range(5, 85):
        tasks = [t for t in state.of(Task) if t.lane == "lane-a" and t.role != "parent"]
        open_tasks = [t for t in tasks if t.open]
        live_runs = [r for r in state.live(Run) if r.role not in ("judge", "owner", "side")]
        unstarted_open = [t for t in open_tasks if not any(r.about == t.id for r in live_runs)]

        choices: list[tuple[str, str, dict[str, Any]]] = []
        # Add root or dependent agent/job task.
        dep_sample = rng.sample([t.id for t in tasks], k=min(len(tasks), rng.choice([0, 0, 1, 2])))
        role = rng.choice(["builder", "builder", JOB, "research"])
        base: dict[str, Any] = {"brief": f"t{step}", "role": role, "priority": rng.randint(-2, 5)}
        if role == JOB:
            base["needs"] = {"command": f"echo {step}", "host": rng.choice([BOX, BOX, "local"])}
        if dep_sample:
            base["after"] = dep_sample
        choices.append(("task", "ask-3", base))

        # Reprioritize or re-wire a pending task.
        if open_tasks:
            t = rng.choice(open_tasks)
            choices.append(("task.updated", t.id, {"priority": rng.randint(-3, 8)}))
        if unstarted_open:
            t = rng.choice(unstarted_open)
            choices.append(("task.updated", t.id, {"after": []}))
        # End a running run.
        if live_runs:
            r = rng.choice(live_runs)
            out = rng.choice(["ok", "ok", "ok", "failed", "lost"])
            choices.append(("run.ended", r.id, {"outcome": out}))
        # Stop an open task.
        if open_tasks and rng.random() < 0.25:
            t = rng.choice(open_tasks)
            choices.append(("task.stopped", t.id, {"why": "cancelled"}))

        kind, subject, data = rng.choice(choices)
        state, effs = reduce.reduce(state, Event(step, float(step), kind, subject, data))

        # Invariants: no dangling waits, no stalls, no duplicate live runs, deps satisfied on every start, caps honored.
        assert dangling(state) == [], (seed, step, kind, dangling(state))
        assert stalled(state) == [], (seed, step, kind, stalled(state))
        assert all(k.startswith("host.lost:") for k in state.defects), (seed, step, state.defects)

        for eff in effs:
            if eff.kind == "run.start" and eff.data["role"] != "owner":
                started_task = state[eff.data["about"]]
                assert all(not state[d].open and state[d].outcome == "ok" for d in started_task.after), (
                    seed,
                    step,
                    started_task,
                )
        active = [r for r in state.live(Run) if r.held is None and r.role != "judge" and r.about != "lane-a"]
        assert len({r.about for r in active}) == len(active), (seed, step, active)
        caps = lane_caps(state, state["lane-a"])
        assert caps["agents"]["in_use"] <= cap_agents, (seed, step, caps)
        assert caps["jobs"]["in_use"] <= cap_jobs, (seed, step, caps)
