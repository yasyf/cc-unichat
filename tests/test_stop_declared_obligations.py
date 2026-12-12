from __future__ import annotations

import asyncio
from pathlib import Path
from random import Random
from typing import Any

import pytest

from cc_unichat import log, reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Run, State, Task, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import ASKED, Story

pytestmark = pytest.mark.anyio


def _noop_executors(**overrides: Any) -> dict[str, Any]:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    return (
        dict.fromkeys(
            "react judge publish title rewrite status run.start run.follow run.stop run.check "
            "host.release operator.tell change.read change.grade enqueue withdraw".split(),
            noop,
        )
        | overrides
    )


async def _close(d: Daemon) -> None:
    if d.timer:
        d.timer.cancel()
    for t in list(d.running):
        t.cancel()
    if d.running:
        await asyncio.gather(*list(d.running), return_exceptions=True)
    d.log.db.close()


def _live_run(state: State, task_id: str) -> str:
    return next(r.id for r in state.live(Run) if r.about == task_id and r.role != "judge" and r.held is None)


def _runs_for(state: State, task_id: str) -> list[Run]:
    return [r for r in state.of(Run) if r.about == task_id and r.role != "judge"]


def _setup_lanes(caps: int = 3) -> Story:
    s = Story()
    s("budget.configured", BUDGET, **(DEFAULT | {"caps": caps, "job_caps": caps}))
    for lid, ch in (("lane-a", "C1"), ("lane-ops", "C2"), ("lane-ops2", "C3"), ("lane-ops3", "C4")):
        s("lane.configured", lid, channel=ch)
    return s


async def test_stop_with_pending_teardown_and_no_remaining_runs_preserves_full_obligation(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "pending-td.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 3, "job_caps": 3})
        for lid, ch in (("lane-a", "C1"), ("lane-ops", "C2"), ("lane-ops2", "C3"), ("lane-ops3", "C4")):
            d.submit("lane.configured", lid, {"channel": ch})
        d.submit("lane.asked", "lane-a", {"text": "Launch box-alpha"})
        ask_a = f"ask-{d.state.seq}"
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("decide", ask_a, {"doc": ASKED})
        dec_td = f"dec-{d.state.seq}"
        d.submit("decide", ask_a, {"doc": ASKED})
        dec_unstarted = f"dec-{d.state.seq}"
        d.submit(
            "drive.started",
            ask_a,
            {
                "drive": {
                    "deliverable": "Pending teardown with no remaining runs",
                    "items": [
                        {
                            "id": "exp",
                            "worker": "builder",
                            "brief": "Launch cloud box",
                            "resources": [{"kind": "cloud-vm", "name": "box-alpha"}],
                            "teardown": {"item": "cleanup"},
                        },
                        {
                            "id": "never_ran",
                            "worker": "builder",
                            "brief": "Gated creator that never starts",
                            "after": [dec_unstarted],
                            "resources": [{"kind": "cloud-vm", "name": "phantom-vm"}],
                            "teardown": {"item": "cleanup_never"},
                        },
                        {
                            "id": "cleanup",
                            "worker": "operator",
                            "brief": "Destroy box-alpha",
                            "after": ["exp", dec_td],
                        },
                        {
                            "id": "cleanup_never",
                            "worker": "operator",
                            "brief": "Destroy phantom-vm",
                            "after": ["never_ran"],
                        },
                    ],
                }
            },
        )
        n = d.state.seq
        exp, td = f"task-{n}.exp", f"task-{n}.cleanup"
        exp_run = _live_run(d.state, exp)
        d.submit(
            "run.started", exp_run, {"host": "bx_1", "workspace": "w-exp", "stream": "/s/exp-alpha.jsonl", "pid": 401}
        )
        d.submit("run.ended", exp_run, {"outcome": "ok", "result": "provisioned box-alpha id=vm-77"})
        d.submit("host.released", f"release-{exp_run}", {})
        # Confirm ZERO live runs or releases remain in lane-a while cleanup waits on dec_td.
        assert not [r for r in d.state.live(Run) if reduce.lane_of_run(d.state, r) == "lane-a"]
        assert d.state[td].open and d.state[td].wait == until(dec_td) and not _runs_for(d.state, td)

        d.log.db.execute("delete from outbox")
        rep = d.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt drive", "owner": "lane-ops"}}
        )
        assert "refused" not in rep
        # Gated teardown never ran; withdrawal not bypassed; stopped lane never woken.
        assert not _runs_for(d.state, td)
        assert not d.state[dec_td].open and d.state[dec_td].closed == "lane stopped: halt drive"
        assert d.state["lane-a"].run is None
        assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for _, e in d.log.pending())

        # Surviving cleanup assignment preserves declared obligation ONCE with all required metadata.
        ctask_id = rep["cleanup"]["task"]
        assert ctask_id == "task-cleanup-lane-a.lane-ops"
        assert "box-alpha" in rep["cleanup"]["unresolved"]
        assert "phantom-vm" not in rep["cleanup"]["unresolved"]
        obs = d.state[ctask_id].needs["declared_obligations"]
        assert len(obs) == 1
        ob = obs[0]
        assert ob["handoff_of"] == td
        assert ob["resources"] == ["box-alpha"]
        assert ob["creators"] == [exp]
        assert ob["creator_runs"] == [
            {
                "task": exp,
                "run": exp_run,
                "outcome": "ok",
                "host": "bx_1",
                "stream": "/s/exp-alpha.jsonl",
                "workspace": "w-exp",
                "pid": 401,
            }
        ]
        assert any(
            e.get("run") == exp_run
            and e.get("stream") == "/s/exp-alpha.jsonl"
            and e.get("result") == "provisioned box-alpha id=vm-77"
            for e in ob["evidence"]
        )
        assert ob["blocked_by"] == {dec_td: "withdrawn"}
        assert ob["gates"][dec_td]["status"] == "withdrawn"
        assert "box-alpha" in d.state[ctask_id].brief and td in d.state[ctask_id].brief
        assert exp_run in d.state[ctask_id].brief and "/s/exp-alpha.jsonl" in d.state[ctask_id].brief
        assert dec_td in d.state[ctask_id].brief
        assert rep["declared_obligations"] == obs
        proj = run.projection(d.state, ctask_id)
        assert proj["subject"]["needs"]["declared_obligations"] == obs

        # Repeat Stop is idempotent: no duplicate cleanup tasks, runs, or obligations.
        rep2 = d.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt drive", "owner": "lane-ops"}}
        )
        assert rep2["cleanup"]["task"] == ctask_id
        assert len([t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1
        assert len(d.state[ctask_id].needs["declared_obligations"]) == 1
        assert len(_runs_for(d.state, ctask_id)) == 1

        # Owner transfer: lane-ops stops with replacement lane-ops2 -> preserved ONCE on lane-ops2, NOT on lane-ops!
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops", "owner": "lane-ops2"}})
        assert not d.state[ctask_id].open
        ctask2 = "task-cleanup-lane-a.lane-ops2"
        assert d.state[ctask2].open and d.state[ctask2].needs["declared_obligations"] == obs
        assert "declared_obligations" not in d.state["task-cleanup-lane-ops.lane-ops2"].needs

        # Owner stops WITHOUT replacement -> alert preserves obligation; later re-stop with lane-ops3 transfers it ONCE!
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-ops2", "data": {"why": "retire ops2"}})
        assert d.state["lane-a"].cleanup_owner is None
        assert any(
            e.kind == "operator.tell" and "box-alpha" in e.data["text"] and td in e.data["text"]
            for _, e in d.log.pending()
        )
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "reassign", "owner": "lane-ops3"}})
        ctask3 = "task-cleanup-lane-a.lane-ops3"
        assert d.state[ctask3].open and d.state[ctask3].needs["declared_obligations"] == obs
        assert not _runs_for(d.state, td)

        # Completing cleanup resolves the obligation; repeat Stop or owner stop does NOT resurrect it.
        d.submit("run.ended", _live_run(d.state, ctask3), {"outcome": "ok", "result": "verified and torn down"})
        assert not d.state[ctask3].open and d.state[ctask3].outcome == "ok"
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "repeat", "owner": "lane-ops3"}})
        assert not d.state[ctask3].open and len(_runs_for(d.state, ctask3)) == 1
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


def test_stop_with_pending_and_running_handoff_in_source_lane() -> None:
    # A. Pending handoff in source lane (pool saturated, zero runs on handoff task).
    s1 = _setup_lanes(caps=1)
    s1("lane.asked", "lane-a", text="Pending handoff in source")
    ask1 = f"ask-{s1.state.seq}"
    s1("run.ended", s1.state["lane-a"].run, outcome="ok")
    s1("decide", ask1, doc=ASKED)
    dec1 = f"dec-{s1.state.seq}"
    s1(
        "drive.started",
        ask1,
        drive={
            "deliverable": "Pending source handoff",
            "items": [
                {
                    "id": "exp",
                    "worker": "builder",
                    "brief": "Create box",
                    "resources": [{"kind": "cloud-vm", "name": "box-src-pend"}],
                    "teardown": {"item": "td"},
                },
                {"id": "busy", "worker": "builder", "brief": "Occupy cap", "after": ["exp"]},
                {"id": "td", "worker": "operator", "brief": "Gated td", "after": ["exp", dec1]},
            ],
        },
    )
    n1 = s1.state.seq
    exp1, td1 = f"task-{n1}.exp", f"task-{n1}.td"
    exp1_run = _live_run(s1.state, exp1)
    s1("run.started", exp1_run, host="local", stream="/s/src-pend.jsonl", pid=501)
    s1("run.ended", exp1_run, outcome="ok", result="created box-src-pend")
    s1("say", ask1, doc={"blocks": [{"kind": "text", "text": "Withdraw."}]}, withdraws=dec1)
    ht1 = s1.state[td1].needs["handoff"]
    assert s1.state[ht1].open and s1.state[ht1].lane == "lane-a" and not _runs_for(s1.state, ht1)

    eff1 = s1("lane.stopped", "lane-a", why="stop source", owner="lane-ops")
    assert not s1.state[ht1].open and s1.state[ht1].outcome == "stopped"
    assert not _runs_for(s1.state, td1)
    assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in eff1)
    ct1 = s1.state["task-cleanup-lane-a.lane-ops"]
    obs1 = ct1.needs["declared_obligations"]
    assert len(obs1) == 1
    assert obs1[0]["handoff_of"] == td1 and obs1[0]["handoff_task"] == ht1
    assert obs1[0]["handoff_state"] == "pending"
    assert obs1[0]["resources"] == ["box-src-pend"]
    assert obs1[0]["creator_runs"][0]["run"] == exp1_run
    assert obs1[0]["blocked_by"] == {dec1: "withdrawn"}
    assert dangling(s1.state) == [] and stalled(s1.state) == []

    # B. Running handoff in source lane (live operator run on handoff task).
    s2 = _setup_lanes(caps=2)
    s2("lane.asked", "lane-a", text="Running handoff in source")
    ask2 = f"ask-{s2.state.seq}"
    s2("run.ended", s2.state["lane-a"].run, outcome="ok")
    s2("decide", ask2, doc=ASKED)
    dec2 = f"dec-{s2.state.seq}"
    s2(
        "drive.started",
        ask2,
        drive={
            "deliverable": "Running source handoff",
            "items": [
                {
                    "id": "exp",
                    "worker": "builder",
                    "brief": "Create box",
                    "resources": [{"kind": "cloud-vm", "name": "box-src-run"}],
                    "teardown": {"item": "td"},
                },
                {"id": "td", "worker": "operator", "brief": "Gated td", "after": ["exp", dec2]},
            ],
        },
    )
    n2 = s2.state.seq
    exp2, td2 = f"task-{n2}.exp", f"task-{n2}.td"
    exp2_run = _live_run(s2.state, exp2)
    s2("run.started", exp2_run, host="local", stream="/s/src-run-exp.jsonl", pid=502)
    s2("run.ended", exp2_run, outcome="ok", result="created box-src-run")
    s2("say", ask2, doc={"blocks": [{"kind": "text", "text": "Withdraw."}]}, withdraws=dec2)
    ht2 = s2.state[td2].needs["handoff"]
    ht2_run = _live_run(s2.state, ht2)
    s2("run.started", ht2_run, host="local", stream="/s/src-run-ht.jsonl", pid=503)

    eff2 = s2("lane.stopped", "lane-a", why="stop running handoff", owner="lane-ops")
    assert Effect("run.stop", {"run": ht2_run}) in eff2
    assert not s2.state[ht2].open and s2.state[ht2].outcome == "stopped"
    assert not _runs_for(s2.state, td2)
    ct2 = s2.state["task-cleanup-lane-a.lane-ops"]
    obs2 = ct2.needs["declared_obligations"]
    assert len(obs2) == 1
    assert obs2[0]["handoff_of"] == td2 and obs2[0]["handoff_task"] == ht2
    assert obs2[0]["handoff_state"] == "running"
    assert obs2[0]["handoff_runs"][0]["run"] == ht2_run
    assert obs2[0]["resources"] == ["box-src-run"]
    assert "box-src-run" in ct2.needs["unresolved"]
    assert obs2[0]["creator_runs"][0]["run"] == exp2_run
    assert any(e.get("run") == ht2_run and e.get("kind") == "handoff_run" for e in obs2[0]["evidence"])
    assert obs2[0]["blocked_by"] == {dec2: "withdrawn"}

    # Stopped handoff run exits later -> no stopped lane wake, no duplicate handoff.
    eff_end = s2("run.ended", ht2_run, outcome="stopped", result="stopped")
    assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in eff_end)
    assert len([t for t in s2.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1
    assert dangling(s2.state) == [] and stalled(s2.state) == []


def test_stop_with_pending_and_running_handoff_in_owner_lane_and_chained_transfer() -> None:
    # A. Pending handoff in owner lane (lane-ops saturated at cap=1; lane-a remains live, then also stops).
    s1 = _setup_lanes(caps=1)
    s1("lane.asked", "lane-ops", text="Keep lane-ops busy")
    ask_ops = f"ask-{s1.state.seq}"
    s1("run.ended", s1.state["lane-ops"].run, outcome="ok")
    s1("task", ask_ops, brief="Busy worker in lane-ops", role="builder")
    busy_ops = _live_run(s1.state, f"task-{s1.state.seq}")
    s1("run.started", busy_ops, host="local", stream="/s/ops-busy.jsonl", pid=601)

    s1("lane.asked", "lane-a", text="Owner handoff pending")
    ask1 = f"ask-{s1.state.seq}"
    s1("run.ended", s1.state["lane-a"].run, outcome="ok")
    s1("decide", ask1, doc=ASKED)
    dec1 = f"dec-{s1.state.seq}"
    s1(
        "drive.started",
        ask1,
        drive={
            "deliverable": "Pending owner-lane handoff",
            "items": [
                {
                    "id": "exp",
                    "worker": "builder",
                    "brief": "Create box",
                    "resources": [{"kind": "cloud-vm", "name": "box-owner-pend"}],
                    "teardown": {"item": "td", "owner": "lane-ops"},
                },
                {"id": "td", "worker": "operator", "brief": "Gated td", "after": ["exp", dec1]},
            ],
        },
    )
    n1 = s1.state.seq
    exp1, td1 = f"task-{n1}.exp", f"task-{n1}.td"
    exp1_run = _live_run(s1.state, exp1)
    s1("run.started", exp1_run, host="local", stream="/s/owner-pend-exp.jsonl", pid=602)
    s1("run.ended", exp1_run, outcome="ok", result="created box-owner-pend")
    s1("say", ask1, doc={"blocks": [{"kind": "text", "text": "Withdraw."}]}, withdraws=dec1)
    ht1 = s1.state[td1].needs["handoff"]
    assert s1.state[ht1].open and s1.state[ht1].lane == "lane-ops" and not _runs_for(s1.state, ht1)

    # Stop lane-a FIRST while ht1 is actively open in live lane-ops -> lane-a must NOT duplicate ht1!
    s1("lane.stopped", "lane-a", why="stop source while owner live", owner="lane-ops2")
    assert "declared_obligations" not in s1.state["task-cleanup-lane-a.lane-ops2"].needs

    # Now stop lane-ops (holding pending ht1) with owner lane-ops2 -> preserved ONCE in lane-ops2!
    eff_ops = s1("lane.stopped", "lane-ops", why="stop owner lane", owner="lane-ops2")
    assert not s1.state[ht1].open and s1.state[ht1].outcome == "stopped"
    assert not any(e.kind == "run.start" and e.data.get("lane") in ("lane-a", "lane-ops") for e in eff_ops)
    ct_ops = s1.state["task-cleanup-lane-ops.lane-ops2"]
    obs1 = ct_ops.needs["declared_obligations"]
    assert len(obs1) == 1
    assert obs1[0]["handoff_of"] == td1 and obs1[0]["handoff_task"] == ht1
    assert obs1[0]["handoff_state"] == "pending" and obs1[0]["source_lane"] == "lane-a"
    assert obs1[0]["resources"] == ["box-owner-pend"]
    assert "box-owner-pend" in ct_ops.needs["unresolved"]
    assert obs1[0]["creator_runs"][0]["run"] == exp1_run
    assert obs1[0]["blocked_by"] == {dec1: "withdrawn"}

    # Re-stop lane-a after lane-ops stopped -> STILL no duplicate in task-cleanup-lane-a.lane-ops2!
    s1("lane.stopped", "lane-a", why="repeat stop source", owner="lane-ops2")
    assert "declared_obligations" not in s1.state["task-cleanup-lane-a.lane-ops2"].needs
    assert dangling(s1.state) == [] and stalled(s1.state) == []

    # B. Running handoff in owner lane + chained owner transfer lane-ops -> lane-ops2 -> lane-ops3!
    s2 = _setup_lanes(caps=2)
    s2("lane.asked", "lane-a", text="Owner handoff running")
    ask2 = f"ask-{s2.state.seq}"
    s2("run.ended", s2.state["lane-a"].run, outcome="ok")
    s2("decide", ask2, doc=ASKED)
    dec2 = f"dec-{s2.state.seq}"
    s2(
        "drive.started",
        ask2,
        drive={
            "deliverable": "Running owner-lane handoff",
            "items": [
                {
                    "id": "exp",
                    "worker": "builder",
                    "brief": "Create box",
                    "resources": [{"kind": "cloud-vm", "name": "box-owner-run"}],
                    "teardown": {"item": "td", "owner": "lane-ops"},
                },
                {"id": "td", "worker": "operator", "brief": "Gated td", "after": ["exp", dec2]},
            ],
        },
    )
    n2 = s2.state.seq
    exp2, td2 = f"task-{n2}.exp", f"task-{n2}.td"
    exp2_run = _live_run(s2.state, exp2)
    s2("run.started", exp2_run, host="local", stream="/s/owner-run-exp.jsonl", pid=603)
    s2("run.ended", exp2_run, outcome="ok", result="created box-owner-run")
    s2("say", ask2, doc={"blocks": [{"kind": "text", "text": "Withdraw."}]}, withdraws=dec2)
    ht2 = s2.state[td2].needs["handoff"]
    ht2_run = _live_run(s2.state, ht2)
    s2("run.started", ht2_run, host="local", stream="/s/owner-run-ht.jsonl", pid=604)

    eff_stop_ops = s2("lane.stopped", "lane-ops", why="stop running owner", owner="lane-ops2")
    assert Effect("run.stop", {"run": ht2_run}) in eff_stop_ops
    ct2 = s2.state["task-cleanup-lane-ops.lane-ops2"]
    obs2 = ct2.needs["declared_obligations"]
    assert len(obs2) == 1
    assert obs2[0]["handoff_of"] == td2 and obs2[0]["handoff_task"] == ht2
    assert obs2[0]["handoff_state"] == "running" and obs2[0]["handoff_runs"][0]["run"] == ht2_run
    assert obs2[0]["resources"] == ["box-owner-run"] and "box-owner-run" in ct2.needs["unresolved"]
    assert obs2[0]["creator_runs"][0]["run"] == exp2_run
    assert obs2[0]["source_lane"] == "lane-a" and obs2[0]["blocked_by"] == {dec2: "withdrawn"}

    # Chain transfer: lane-ops2 ALSO stops with owner lane-ops3 -> preserved ONCE on lane-ops3!
    s2("lane.stopped", "lane-ops2", why="retire ops2", owner="lane-ops3")
    ct3 = s2.state["task-cleanup-lane-ops.lane-ops3"]
    assert ct3.open and ct3.needs["declared_obligations"] == obs2
    assert "declared_obligations" not in s2.state["task-cleanup-lane-ops2.lane-ops3"].needs
    assert not _runs_for(s2.state, td2)
    assert dangling(s2.state) == [] and stalled(s2.state) == []


async def test_legacy_saved_metadata_and_string_teardown_item_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A. Legacy saved metadata in SQLite: teardown has always_after=[check_gate, mid] and NO creators key,
    #    plus legacy cleanup_handoff task in lane-ops with gate ID in creators and no handoff_of/evidence.
    db = tmp_path / "legacy.db"
    ev_log = Log(db)
    st, _ = ev_log.append(State(), 1.0, "budget.configured", BUDGET, DEFAULT | {"caps": 2, "job_caps": 2})
    for lid, ch in (("lane-a", "C1"), ("lane-ops", "C2"), ("lane-ops2", "C3")):
        st, _ = ev_log.append(st, 2.0, "lane.configured", lid, {"channel": ch})
    st = st.put(
        Ask(id="ask-5", wait=OWNER, words="Legacy drive", source="ask-5", lane="lane-a"),
        Decision(id="dec-4", wait=OWNER, ask="ask-5", lane="lane-a", doc=ASKED),
        Decision(id="dec-9", wait=None, ask="ask-5", lane="lane-a", doc=ASKED, closed="withdrawn"),
        Task(
            id="task-5.exp",
            wait=None,
            ask="ask-5",
            lane="lane-a",
            rank=2,
            role="builder",
            brief="Launch legacy VM",
            outcome="ok",
            needs={
                "drive": 5,
                "item": "exp",
                "node": "work",
                "resources": [{"kind": "cloud-vm", "name": "legacy-box"}],
                "teardown": {"item": "cleanup"},
                "checks": ["task-5.exp.check.c1"],
                "gate": "task-5.exp.check.c1",
            },
        ),
        Run(
            id="run-6-task-5.exp",
            wait=None,
            role="builder",
            about="task-5.exp",
            lane="lane-a",
            host="local",
            stream="/s/legacy-exp.jsonl",
            pid=701,
            outcome="ok",
            result="launched legacy-box",
            finished=5.0,
        ),
        Task(
            id="task-5.exp.check.c1",
            wait=None,
            ask="ask-5",
            lane="lane-a",
            rank=2,
            role="job",
            brief="Check exp",
            outcome="ok",
            after=("task-5.exp",),
            needs={"drive": 5, "item": "exp", "node": "check", "work": "task-5.exp", "check_id": "c1"},
        ),
        Task(
            id="task-5.mid",
            wait=None,
            ask="ask-5",
            lane="lane-a",
            rank=2,
            role="builder",
            brief="Mid user",
            outcome="ok",
            after=("task-5.exp.check.c1",),
            needs={"drive": 5, "item": "mid", "node": "work"},
        ),
        Task(
            id="task-5.cleanup",
            wait=until("dec-4"),
            ask="ask-5",
            lane="lane-a",
            rank=2,
            role="operator",
            brief="Legacy teardown",
            after=("task-5.mid", "dec-4"),
            needs={
                "drive": 5,
                "item": "cleanup",
                "node": "work",
                "always_after": ["task-5.exp.check.c1", "task-5.mid"],
            },
        ),
        # Second legacy obligation: pre-patch cleanup_handoff sitting in lane-ops with gate ID in creators!
        Task(
            id="task-8.exp",
            wait=None,
            ask="ask-5",
            lane="lane-a",
            rank=2,
            role="builder",
            brief="Launch legacy VM 2",
            outcome="ok",
            needs={
                "drive": 8,
                "item": "exp",
                "node": "work",
                "resources": [{"kind": "cloud-vm", "name": "legacy-box-2"}],
                "teardown": "cleanup2",
            },
        ),
        Run(
            id="run-9-task-8.exp",
            wait=None,
            role="builder",
            about="task-8.exp",
            lane="lane-a",
            host="local",
            stream="/s/legacy-exp2.jsonl",
            pid=702,
            outcome="ok",
            result="launched legacy-box-2",
            finished=6.0,
        ),
        Task(
            id="task-8.exp.check.c1",
            wait=None,
            ask="ask-5",
            lane="lane-a",
            rank=2,
            role="job",
            brief="Check exp2",
            outcome="ok",
            after=("task-8.exp",),
            needs={"drive": 8, "item": "exp", "node": "check", "work": "task-8.exp", "check_id": "c1"},
        ),
        # Saved string teardown item ID task WITHOUT always_after/creators!
        Task(
            id="task-8.cleanup2",
            wait=until("dec-4"),
            ask="ask-5",
            lane="lane-a",
            rank=2,
            role="operator",
            brief="String teardown item",
            after=("task-8.exp.check.c1", "dec-4"),
            needs={"drive": 8, "item": "cleanup2", "node": "work"},
        ),
        Ask(id="ask-handoff-task-5.cleanup.lane-ops", wait=OWNER, words="Handoff", source="ask-h", lane="lane-ops"),
        Task(
            id="task-9.oldtd.handoff",
            wait=OWNER,
            ask="ask-handoff-task-5.cleanup.lane-ops",
            lane="lane-ops",
            rank=2,
            role="operator",
            brief="Legacy handoff task",
            needs={
                "cleanup_handoff": "task-9.oldtd",
                "creators": ["task-8.exp.check.c1"],
                "blocked_by": {"dec-9": "withdrawn"},
                "resources": ["legacy-handoff-res"],
            },
        ),
    )
    with ev_log.db:
        ev_log.persist(State(), st, {})
    ev_log.db.close()

    # Load saved state WITHOUT refolding!
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        loaded = Log(db).replay()
        assert "task-5.cleanup" in loaded.subjects

    d = Daemon(Log(db), _noop_executors(), now=lambda: 2000.0)
    try:
        rep_a = d.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "stop legacy", "owner": "lane-ops2"}}
        )
        obs_a = {o["handoff_of"]: o for o in d.state[rep_a["cleanup"]["task"]].needs["declared_obligations"]}
        assert set(obs_a) == {"task-5.cleanup", "task-8.cleanup2"}

        # Legacy always_after=[check_gate, mid] unwraps to work task task-5.exp and recovers legacy-box!
        ob5 = obs_a["task-5.cleanup"]
        assert ob5["resources"] == ["legacy-box"]
        assert ob5["creators"] == ["task-5.exp"]
        assert ob5["creator_runs"][0]["run"] == "run-6-task-5.exp"
        assert any(e.get("stream") == "/s/legacy-exp.jsonl" for e in ob5["evidence"])
        assert ob5["blocked_by"] == {"dec-4": "withdrawn"}

        # Saved string teardown item ID without always_after/creators recovers legacy-box-2 without creator gates.
        ob8 = obs_a["task-8.cleanup2"]
        assert ob8["resources"] == ["legacy-box-2"]
        assert ob8["creators"] == ["task-8.exp"]
        assert ob8["creator_runs"][0]["run"] == "run-9-task-8.exp"
        assert ob8["blocked_by"] == {"dec-4": "withdrawn"}

        # Legacy cleanup_handoff task in lane-ops unwraps gate ID creator & preserves metadata when lane-ops stops!
        rep_ops = d.answer(
            {"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "stop legacy ops", "owner": "lane-ops2"}}
        )
        obs_ops = d.state[rep_ops["cleanup"]["task"]].needs["declared_obligations"]
        assert len(obs_ops) == 1
        assert obs_ops[0]["handoff_of"] == "task-9.oldtd"
        assert obs_ops[0]["handoff_task"] == "task-9.oldtd.handoff"
        assert obs_ops[0]["resources"] == ["legacy-handoff-res"]
        assert obs_ops[0]["creators"] == ["task-8.exp"]
        assert obs_ops[0]["creator_runs"][0]["run"] == "run-9-task-8.exp"
        assert obs_ops[0]["blocked_by"] == {"dec-9": "withdrawn"}
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)

    # B. Fresh drive.started with string teardown item ID ("teardown": "cleanup") + external owner alert.
    s = _setup_lanes(caps=2)
    s("lane.asked", "lane-a", text="String teardown drive")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s("decide", ask, doc=ASKED)
    dec_g = f"dec-{s.state.seq}"
    s(
        "drive.started",
        ask,
        drive={
            "deliverable": "String teardown item ID drive",
            "items": [
                {
                    "id": "exp",
                    "worker": "builder",
                    "brief": "Create VM",
                    "resources": [{"kind": "cloud-vm", "name": "box-str-id"}],
                    "teardown": "cleanup",
                },
                {
                    "id": "exp_direct",
                    "worker": "builder",
                    "brief": "Direct owner resource",
                    "resources": [{"kind": "bucket", "name": "bkt-direct"}],
                    "teardown": {"owner": "operator"},
                },
                {"id": "cleanup", "worker": "operator", "brief": "Teardown VM", "after": ["exp", dec_g]},
            ],
        },
    )
    n = s.state.seq
    exp_s, exp_d, td_s = f"task-{n}.exp", f"task-{n}.exp_direct", f"task-{n}.cleanup"
    assert s.state[td_s].needs["creators"] == [exp_s]
    r_s = _live_run(s.state, exp_s)
    r_d = _live_run(s.state, exp_d)
    s("run.started", r_s, host="local", stream="/s/str-exp.jsonl", pid=801)
    s("run.ended", r_s, outcome="ok", result="launched box-str-id")
    s("run.started", r_d, host="local", stream="/s/direct-exp.jsonl", pid=802)
    s("run.ended", r_d, outcome="ok", result="created bkt-direct")

    eff_ext = s("lane.stopped", "lane-a", why="stop string td", owner="operator")
    assert not _runs_for(s.state, td_s)
    tells = [e.data["text"] for e in eff_ext if e.kind == "operator.tell"]
    assert len(tells) == 1
    assert "box-str-id" in tells[0] and td_s in tells[0] and r_s in tells[0] and dec_g in tells[0]
    assert "bkt-direct" in tells[0] and exp_d in tells[0] and r_d in tells[0]
    assert dangling(s.state) == [] and stalled(s.state) == []


async def test_stop_declared_obligation_survives_restart_and_replay_without_duplicates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db = tmp_path / "restart-stop.db"
    ev_log, st = Log(db), State()
    st, _ = ev_log.append(st, 1.0, "budget.configured", BUDGET, DEFAULT | {"caps": 1, "job_caps": 1})
    st, _ = ev_log.append(st, 2.0, "lane.configured", "lane-a", {"channel": "C1"})
    st, _ = ev_log.append(st, 3.0, "lane.configured", "lane-ops", {"channel": "C2"})
    st, _ = ev_log.append(st, 4.0, "lane.asked", "lane-ops", {"text": "Occupy lane-ops"})
    ask_ops = f"ask-{st.seq}"
    st, _ = ev_log.append(st, 5.0, "run.ended", st["lane-ops"].run, {"outcome": "ok"})
    st, _ = ev_log.append(st, 6.0, "task", ask_ops, {"brief": "Busy ops", "role": "builder"})
    busy_ops = _live_run(st, f"task-{st.seq}")

    st, _ = ev_log.append(st, 7.0, "lane.asked", "lane-a", {"text": "Restart obligation test"})
    ask_a = f"ask-{st.seq}"
    st, _ = ev_log.append(st, 8.0, "run.ended", st["lane-a"].run, {"outcome": "ok"})
    st, _ = ev_log.append(st, 9.0, "decide", ask_a, {"doc": ASKED})
    dec_g = f"dec-{st.seq}"
    st, _ = ev_log.append(
        st,
        10.0,
        "drive.started",
        ask_a,
        {
            "drive": {
                "deliverable": "Restart parity",
                "items": [
                    {
                        "id": "exp",
                        "worker": "builder",
                        "brief": "Launch VM",
                        "resources": [{"kind": "cloud-vm", "name": "box-restart"}],
                        "teardown": "cleanup",
                    },
                    {"id": "cleanup", "worker": "operator", "brief": "Teardown", "after": ["exp", dec_g]},
                ],
            }
        },
    )
    n = st.seq
    exp, td = f"task-{n}.exp", f"task-{n}.cleanup"
    exp_run = _live_run(st, exp)
    st, _ = ev_log.append(
        st, 11.0, "run.started", exp_run, {"host": "local", "stream": "/s/restart-exp.jsonl", "pid": 901}
    )
    st, _ = ev_log.append(st, 12.0, "run.ended", exp_run, {"outcome": "ok", "result": "launched box-restart"})
    st, _ = ev_log.append(st, 13.0, "lane.stopped", "lane-a", {"why": "halt before restart", "owner": "lane-ops"})
    ctask = "task-cleanup-lane-a.lane-ops"
    assert st[ctask].open and st[ctask].wait == until(busy_ops) and not _runs_for(st, ctask)
    assert st[ctask].needs["declared_obligations"][0]["resources"] == ["box-restart"]
    ev_log.db.execute("delete from outbox")
    ev_log.db.close()

    starts: list[tuple[str, str]] = []

    async def cap_start(id: str, effect: Effect, s: State) -> Outcome:
        starts.append((effect.data["lane"], effect.data["about"]))
        return "run.started", effect.data["run"], {"host": "sim", "stream": f"/s/{id}.jsonl"}

    d = Daemon(Log(db), _noop_executors(**{"run.start": cap_start}), now=lambda: 30.0)
    try:
        d.started()
        d.resume()
        await asyncio.sleep(0.05)
        # Restart neither wakes lane-a nor duplicates cleanup while busy_ops holds the slot.
        assert starts == []
        d.submit("run.ended", busy_ops, {"outcome": "ok"})
        await asyncio.sleep(0.05)
        assert starts == [("lane-ops", ctask)]
        d.submit("run.ended", _live_run(d.state, ctask), {"outcome": "ok"})
        assert not d.state[ctask].open and d.state[ctask].outcome == "ok"
        assert not _runs_for(d.state, td)
        assert dangling(d.state) == [] and stalled(d.state) == []
        live_state = d.state
    finally:
        await _close(d)

    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        assert Log(db).replay() == live_state
    assert Log(db).replay(rebuild=True) == live_state


def test_stop_mid_run_creator_running_teardown_verification_gate_and_split_obligations() -> None:
    # A. Mid-run creator (stopping) + running teardown + unverified teardown check vs verified teardown check.
    s = _setup_lanes(caps=4)
    s("lane.asked", "lane-a", text="Mid-run & verification checks")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s(
        "drive.started",
        ask,
        drive={
            "deliverable": "Mid-run creator, running td, unverified td check, verified td",
            "items": [
                {
                    "id": "live_exp",
                    "worker": "builder",
                    "brief": "Still running",
                    "resources": [{"kind": "cloud-vm", "name": "box-live"}],
                    "teardown": "td_live",
                },
                {"id": "td_live", "worker": "operator", "brief": "TD live", "after": ["live_exp"]},
                {
                    "id": "run_exp",
                    "worker": "builder",
                    "brief": "Done creator, td running",
                    "resources": [{"kind": "cloud-vm", "name": "box-td-running"}],
                    "teardown": {"item": "td_run"},
                },
                {"id": "td_run", "worker": "operator", "brief": "TD running", "after": ["run_exp"]},
                {
                    "id": "chk_exp",
                    "worker": "builder",
                    "brief": "Done creator, td check pending",
                    "resources": [{"kind": "cloud-vm", "name": "box-unverified"}],
                    "teardown": {"item": "td_chk"},
                },
                {
                    "id": "td_chk",
                    "worker": "operator",
                    "brief": "TD with check",
                    "after": ["chk_exp"],
                    "criteria": ["Verify gone"],
                    "checks": [{"id": "v1", "command": "echo verify"}],
                },
                {
                    "id": "done_exp",
                    "worker": "builder",
                    "brief": "Fully torn down + direct residual",
                    "resources": [
                        {"kind": "cloud-vm", "name": "box-already-gone", "teardown": "td_done"},
                        {"kind": "bucket", "name": "bkt-residual", "teardown": {"owner": "operator"}},
                    ],
                },
                {
                    "id": "td_done",
                    "worker": "operator",
                    "brief": "TD verified ok",
                    "after": ["done_exp"],
                    "criteria": ["Verify gone"],
                    "checks": [{"id": "v2", "command": "echo ok"}],
                },
            ],
        },
    )
    n = s.state.seq
    live_exp, td_live = f"task-{n}.live_exp", f"task-{n}.td_live"
    run_exp, td_run = f"task-{n}.run_exp", f"task-{n}.td_run"
    chk_exp, td_chk, td_chk_v1 = f"task-{n}.chk_exp", f"task-{n}.td_chk", f"task-{n}.td_chk.check.v1"
    done_exp, td_done, td_done_v2 = f"task-{n}.done_exp", f"task-{n}.td_done", f"task-{n}.td_done.check.v2"

    r_live = _live_run(s.state, live_exp)
    s("run.started", r_live, host="local", stream="/s/live-exp.jsonl", pid=1001)
    r_run = _live_run(s.state, run_exp)
    s("run.ended", r_run, outcome="ok", result="created box-td-running")
    r_td_run = _live_run(s.state, td_run)
    s("run.started", r_td_run, host="local", stream="/s/td-running.jsonl", pid=1002)
    s("run.ended", _live_run(s.state, chk_exp), outcome="ok", result="created box-unverified")
    s("run.ended", _live_run(s.state, td_chk), outcome="ok", result="teardown script ran")
    assert s.state[td_chk_v1].open
    s("run.ended", _live_run(s.state, done_exp), outcome="ok", result="created both")
    s("run.ended", _live_run(s.state, td_done), outcome="ok")
    s("run.ended", _live_run(s.state, td_done_v2), outcome="ok")

    s("lane.stopped", "lane-a", why="stop mixed", owner="lane-ops")
    obs = {o["handoff_of"]: o for o in s.state["task-cleanup-lane-a.lane-ops"].needs["declared_obligations"]}
    assert set(obs) == {td_live, td_run, td_chk, done_exp}
    assert td_done not in obs
    assert obs[td_live]["resources"] == ["box-live"]
    assert obs[td_live]["creator_runs"][0]["run"] == r_live and obs[td_live]["creator_runs"][0]["outcome"] == "stopping"
    assert obs[td_run]["teardown_state"] == "running" and obs[td_run]["teardown_runs"][0]["run"] == r_td_run
    assert obs[td_chk]["resources"] == ["box-unverified"] and obs[td_chk]["blocked_by"] == {td_chk_v1: "stopped"}
    assert obs[done_exp]["resources"] == ["bkt-residual"]
    assert dangling(s.state) == [] and stalled(s.state) == []

    # B. Split obligations: ht in lane-ops (for td1) + pending td2 in lane-a; plus task.stopped handoff recovery.
    s2 = _setup_lanes(caps=3)
    s2("lane.asked", "lane-a", text="Split obligations")
    ask2 = f"ask-{s2.state.seq}"
    s2("run.ended", s2.state["lane-a"].run, outcome="ok")
    s2("decide", ask2, doc=ASKED)
    dec_a = f"dec-{s2.state.seq}"
    s2("decide", ask2, doc=ASKED)
    dec_b = f"dec-{s2.state.seq}"
    s2(
        "drive.started",
        ask2,
        drive={
            "deliverable": "Split obligations across lanes",
            "items": [
                {
                    "id": "e1",
                    "worker": "builder",
                    "brief": "E1",
                    "resources": ["box-1"],
                    "teardown": {"item": "t1", "owner": "lane-ops"},
                },
                {"id": "t1", "worker": "operator", "brief": "T1", "after": ["e1", dec_a]},
                {
                    "id": "e2",
                    "worker": "builder",
                    "brief": "E2",
                    "resources": ["box-2"],
                    "teardown": {"item": "t2"},
                },
                {"id": "t2", "worker": "operator", "brief": "T2", "after": ["e2", dec_b]},
            ],
        },
    )
    m = s2.state.seq
    e1, t1, e2, t2 = f"task-{m}.e1", f"task-{m}.t1", f"task-{m}.e2", f"task-{m}.t2"
    s2("run.ended", _live_run(s2.state, e1), outcome="ok")
    s2("run.ended", _live_run(s2.state, e2), outcome="ok")
    s2("say", ask2, doc={"blocks": [{"kind": "text", "text": "Drop dec_a."}]}, withdraws=dec_a)
    ht1 = s2.state[t1].needs["handoff"]
    assert s2.state[ht1].open and s2.state[ht1].lane == "lane-ops"
    # Stop ht1 via task.stopped in live lane-ops, then stop lane-a -> lane-a claims BOTH t1 and t2!
    s2("task.stopped", ht1, why="operator aborted handoff")
    s2("lane.stopped", "lane-a", why="stop a", owner="lane-ops2")
    a_obs = {o["handoff_of"] for o in s2.state["task-cleanup-lane-a.lane-ops2"].needs["declared_obligations"]}
    assert a_obs == {t1, t2}
    # lane-ops stops -> must not duplicate t1 while lane-ops2 holds it; then lane-ops2 stops -> lane-ops3 keeps BOTH.
    s2("lane.stopped", "lane-ops", why="stop ops", owner="lane-ops3")
    assert "declared_obligations" not in s2.state["task-cleanup-lane-ops.lane-ops3"].needs
    s2("lane.stopped", "lane-ops2", why="stop ops2", owner="lane-ops3")
    a3_obs = {o["handoff_of"] for o in s2.state["task-cleanup-lane-a.lane-ops3"].needs["declared_obligations"]}
    assert a3_obs == {t1, t2}
    assert dangling(s2.state) == [] and stalled(s2.state) == []


@pytest.mark.parametrize("seed", range(40))
def test_property_stop_declared_obligations_never_lost_duplicated_or_waking_stopped_lane(seed: int) -> None:
    rng = Random(seed)
    s = _setup_lanes(caps=rng.choice([1, 2]))
    s("lane.asked", "lane-a", text="Property stop obligations")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s("decide", ask, doc=ASKED)
    dec_g = f"dec-{s.state.seq}"
    td_spec: Any = "td" if seed % 2 == 0 else {"item": "td", **({"owner": "lane-ops"} if seed % 4 == 1 else {})}
    s(
        "drive.started",
        ask,
        drive={
            "deliverable": "Property stop obligations",
            "items": [
                {
                    "id": "exp",
                    "worker": "builder",
                    "brief": "Exp",
                    "resources": [{"kind": "cloud-vm", "name": f"box-{seed}"}],
                    "teardown": td_spec,
                },
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp", dec_g]},
            ],
        },
    )
    n = s.state.seq
    exp, td = f"task-{n}.exp", f"task-{n}.td"
    # Let exp finish first so resource is definitely launched.
    s("run.ended", _live_run(s.state, exp), outcome="ok", result=f"created box-{seed}")

    for _ in range(30):
        moves: list[tuple[str, str, dict[str, Any]]] = []
        for r in s.state.live(Run):
            if r.held is None:
                t = s.state.subjects.get(r.about)
                is_clean = isinstance(t, Task) and bool(
                    t.needs.get("cleanup_for") or t.needs.get("cleanup_handoff") or t.needs.get("handoff_of")
                )
                out = "ok" if is_clean and s.state[t.lane].stopped is None else rng.choice(["ok", "stopped"])
                moves.append(("run.ended", r.id, {"outcome": out}))
        if s.state[dec_g].open:
            moves.append(("say", ask, {"doc": {"blocks": [{"kind": "text", "text": "Drop."}]}, "withdraws": dec_g}))
        live_lanes = [lid for lid in ("lane-ops", "lane-ops2", "lane-ops3") if s.state[lid].stopped is None]
        for lid in ("lane-a", "lane-ops", "lane-ops2"):
            cands = [o for o in live_lanes if o != lid]
            if cands:
                moves.append(("lane.stopped", lid, {"why": "halt", "owner": rng.choice(cands)}))
        if not moves:
            break
        k, sub, data = rng.choice(moves)
        effs = s(k, sub, **data)
        assert dangling(s.state) == [] and stalled(s.state) == []
        # Stopped lanes are NEVER woken!
        for e in effs:
            if e.kind == "run.start":
                assert s.state[e.data["lane"]].stopped is None
        # Withdrawn gate NEVER bypassed by running gated td!
        if s.state[dec_g].closed is not None:
            assert not _runs_for(s.state, td)
        # Obligation for td appears AT MOST ONCE across all open handoff/cleanup tasks in live lanes!
        holders: list[str] = []
        for t in s.state.live(Task):
            if s.state[t.lane].stopped is not None:
                continue
            if (t.needs.get("cleanup_handoff") or t.needs.get("handoff_of")) == td:
                holders.append(t.id)
            for ob in t.needs.get("declared_obligations") or ():
                if isinstance(ob, dict) and ob.get("handoff_of") == td:
                    holders.append(t.id)
                    assert ob["resources"] == [f"box-{seed}"]
        assert len(holders) <= 1, (seed, holders)
        resolved = (not s.state[td].open and s.state[td].outcome == "ok") or any(
            td in (t.needs.get("resolved_obligations") or ())
            or (
                not t.open
                and t.outcome == "ok"
                and (
                    (t.needs.get("cleanup_handoff") or t.needs.get("handoff_of")) == td
                    or any(
                        isinstance(o, dict) and o.get("handoff_of") == td
                        for o in (t.needs.get("declared_obligations") or ())
                    )
                )
            )
            for t in s.state.of(Task)
        )
        if s.state["lane-a"].stopped is not None and not resolved:
            assert len(holders) == 1, (seed, holders)
