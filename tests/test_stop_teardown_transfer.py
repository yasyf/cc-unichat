from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from random import Random
from typing import Any

import pytest

from cc_unichat import hosts, log, reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Run, State, Task, until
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


def _attach_handoff(s: Story, td_id: str, target_lane: str, *, mode: str = "cleanup_handoff") -> str:
    hid = f"{td_id}.handoff"
    aid = f"ask-handoff-{td_id}.{target_lane}"
    td: Task = s.state[td_id]
    ask = Ask(id=aid, wait=OWNER, words=f"Handoff {td_id}", source=aid, lane=target_lane)
    h_needs = (
        {"handoff_of": td_id}
        if mode == "handoff_of"
        else {"cleanup_handoff": td_id}
        if mode == "cleanup_handoff"
        else {}
    )
    td_needs = {**td.needs, "handoff": hid} if mode in ("cleanup_handoff", "td_only") else dict(td.needs)
    ht = Task(
        id=hid,
        wait=OWNER,
        ask=aid,
        lane=target_lane,
        rank=s.state[target_lane].rank,
        role="operator",
        brief=f"Verify cleanup for {td_id}",
        needs=h_needs,
    )
    st = s.state.put(replace(td, wait=None, outcome="handed_off", needs=td_needs), ask, ht)
    n = s.state.seq + 1
    ev = log.Event(n, float(n), "task", aid, {})
    st, _ = reduce.schedule(st, ev)
    st, _ = reduce.settle(st, td.lane, ev)
    st, _ = reduce.settle(st, target_lane, ev)
    s.state = replace(reduce.sync_lanes(s.state, st), seq=n)
    return hid


async def test_stop_pending_teardown_without_active_runs_transfer_and_resolve(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "pending-td.db"), _noop_executors(), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 3, "job_caps": 3})
        for lid, ch in (
            ("lane-a", "C1"),
            ("lane-ops", "C2"),
            ("lane-ops2", "C3"),
            ("lane-ops3", "C4"),
            ("lane-ops4", "C5"),
        ):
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
                    "deliverable": "Pending teardown with zero active runs",
                    "items": [
                        {"id": "exp", "worker": "builder", "brief": "Launch cloud box", "teardown": "cleanup"},
                        {
                            "id": "never_ran",
                            "worker": "builder",
                            "brief": "Gated creator that never starts",
                            "after": [dec_unstarted],
                            "teardown": "cleanup_never",
                        },
                        {"id": "cleanup", "worker": "operator", "brief": "Destroy cloud box", "after": ["exp", dec_td]},
                        {
                            "id": "cleanup_never",
                            "worker": "operator",
                            "brief": "Destroy phantom",
                            "after": ["never_ran"],
                        },
                    ],
                }
            },
        )
        n = d.state.seq
        exp, td, td_never = f"task-{n}.exp", f"task-{n}.cleanup", f"task-{n}.cleanup_never"
        exp_run = _live_run(d.state, exp)
        d.submit(
            "run.started", exp_run, {"host": "bx_1", "workspace": "w-exp", "stream": "/s/exp-alpha.jsonl", "pid": 401}
        )
        d.submit("run.ended", exp_run, {"outcome": "ok", "result": "provisioned vm-77"})
        d.submit("host.released", f"release-{exp_run}", {})
        assert not [r for r in d.state.live(Run) if reduce.lane_of_run(d.state, r) == "lane-a"]
        assert d.state[td].open and d.state[td].wait == until(dec_td) and not _runs_for(d.state, td)

        d.log.db.execute("delete from outbox")
        rep = d.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt drive", "owner": "lane-ops"}}
        )
        assert "refused" not in rep
        # Gated teardown never ran, withdrawal not bypassed, closed task not reopened, stopped lane never woken.
        assert not _runs_for(d.state, td)
        assert not d.state[td].open and d.state[td].outcome == "stopped"
        assert not d.state[dec_td].open and d.state[dec_td].closed == "lane stopped: halt drive"
        assert d.state["lane-a"].run is None
        assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for _, e in d.log.pending())

        # Unresolved task reference carried ONCE to surviving cleanup owner even with zero active runs.
        ctask_id = rep["cleanup"]["task"]
        assert ctask_id == "task-cleanup-lane-a.lane-ops"
        ctask = d.state[ctask_id]
        assert ctask.needs["unresolved"] == [td]
        assert td_never not in ctask.needs["unresolved"]
        assert td in ctask.brief
        assert run.projection(d.state, ctask_id)["subject"]["needs"]["unresolved"] == [td]

        # Original creator evidence & outstanding permission remain recoverable through existing links.
        td_task = d.state[td]
        assert exp in td_task.after and dec_td in td_task.after
        assert hosts.blocked_by(d.state, td_task) == {dec_td: "withdrawn"}
        ev = hosts.dep_evidence(d.state, td_task)
        assert ev and ev[0]["id"] == exp and ev[0]["run"] == exp_run and ev[0]["result"] == "provisioned vm-77"
        assert d.state[exp_run].stream == "/s/exp-alpha.jsonl" and d.state[exp_run].pid == 401

        # Repeat Stop is idempotent: no duplicate cleanup task, run, or reference.
        rep2 = d.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt drive", "owner": "lane-ops"}}
        )
        assert rep2["cleanup"]["task"] == ctask_id
        assert len([t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1
        assert d.state[ctask_id].needs["unresolved"] == [td]
        assert len(_runs_for(d.state, ctask_id)) == 1

        # Cleanup-owner Stop transfers td ONCE to lane-ops2 (not duplicated onto lane-ops cleanup).
        d.answer({"kind": "lane.stopped", "subject": "lane-ops", "data": {"why": "retire ops", "owner": "lane-ops2"}})
        assert not d.state[ctask_id].open
        ctask2 = "task-cleanup-lane-a.lane-ops2"
        assert d.state[ctask2].open and d.state[ctask2].needs["unresolved"] == [td]
        assert td not in d.state["task-cleanup-lane-ops.lane-ops2"].needs["unresolved"]

        # Owner Stop without replacement alerts with td; later re-Stop transfers td ONCE to lane-ops3.
        d.log.db.execute("delete from outbox")
        d.answer({"kind": "lane.stopped", "subject": "lane-ops2", "data": {"why": "retire ops2"}})
        assert d.state["lane-a"].cleanup_owner is None
        assert any(e.kind == "operator.tell" and td in e.data["text"] for _, e in d.log.pending())
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "reassign", "owner": "lane-ops3"}})
        ctask3 = "task-cleanup-lane-a.lane-ops3"
        assert d.state[ctask3].open and d.state[ctask3].needs["unresolved"] == [td]
        assert not _runs_for(d.state, td)

        # Completing cleanup resolves td; repeat Stop & owner Stop do NOT resurrect verified cleanup.
        d.submit("run.ended", _live_run(d.state, ctask3), {"outcome": "ok", "result": "verified and torn down"})
        assert not d.state[ctask3].open and d.state[ctask3].outcome == "ok"
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "repeat", "owner": "lane-ops3"}})
        assert not d.state[ctask3].open and len(_runs_for(d.state, ctask3)) == 1
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "repeat2", "owner": "lane-ops4"}})
        assert not [t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]
        d.answer({"kind": "lane.stopped", "subject": "lane-ops3", "data": {"why": "retire ops3", "owner": "lane-ops4"}})
        assert not [t for t in d.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]
        assert dangling(d.state) == [] and stalled(d.state) == []
    finally:
        await _close(d)


def test_stop_mid_run_creator_running_teardown_gates_shared_and_failed_cleanup() -> None:
    s = _setup_lanes(caps=8)
    s("lane.asked", "lane-a", text="Mixed teardown states")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s(
        "drive.started",
        ask,
        drive={
            "deliverable": "Mid-run creator, running td, unverified vs verified gate, check-gated creator, shared td",
            "items": [
                {"id": "live_exp", "worker": "builder", "brief": "Still running", "teardown": "td_live"},
                {"id": "td_live", "worker": "operator", "brief": "TD live", "after": ["live_exp"]},
                {"id": "run_exp", "worker": "builder", "brief": "Done creator, td running", "teardown": "td_run"},
                {"id": "td_run", "worker": "operator", "brief": "TD running", "after": ["run_exp"]},
                {"id": "chk_exp", "worker": "builder", "brief": "Done creator, td check open", "teardown": "td_chk"},
                {
                    "id": "td_chk",
                    "worker": "operator",
                    "brief": "TD with check",
                    "after": ["chk_exp"],
                    "checks": [{"id": "v1", "command": "echo verify"}],
                },
                {"id": "done_exp", "worker": "builder", "brief": "Verified td", "teardown": "td_done"},
                {
                    "id": "td_done",
                    "worker": "operator",
                    "brief": "TD verified ok",
                    "after": ["done_exp"],
                    "checks": [{"id": "v2", "command": "echo ok"}],
                },
                {
                    "id": "gated_exp",
                    "worker": "builder",
                    "brief": "Creator with own check gate",
                    "checks": [{"id": "c1", "command": "echo check"}],
                    "teardown": "td_gated",
                },
                {"id": "td_gated", "worker": "operator", "brief": "TD after check gate", "after": ["gated_exp"]},
                {"id": "sh1", "worker": "builder", "brief": "Shared 1", "teardown": "td_shared"},
                {"id": "sh2", "worker": "builder", "brief": "Shared 2", "teardown": "td_shared"},
                {"id": "td_shared", "worker": "operator", "brief": "Shared TD", "after": ["sh1", "sh2"]},
            ],
        },
    )
    n = s.state.seq
    live_exp, td_live = f"task-{n}.live_exp", f"task-{n}.td_live"
    run_exp, td_run = f"task-{n}.run_exp", f"task-{n}.td_run"
    chk_exp, td_chk, td_chk_v1 = f"task-{n}.chk_exp", f"task-{n}.td_chk", f"task-{n}.td_chk.check.v1"
    done_exp, td_done, td_done_v2 = f"task-{n}.done_exp", f"task-{n}.td_done", f"task-{n}.td_done.check.v2"
    gated_exp, gated_c1, td_gated = f"task-{n}.gated_exp", f"task-{n}.gated_exp.check.c1", f"task-{n}.td_gated"
    sh1, sh2, td_shared = f"task-{n}.sh1", f"task-{n}.sh2", f"task-{n}.td_shared"

    r_live = _live_run(s.state, live_exp)
    s("run.started", r_live, host="local", stream="/s/live-exp.jsonl", pid=1001)
    s("run.ended", _live_run(s.state, run_exp), outcome="ok", result="created box-run")
    r_td_run = _live_run(s.state, td_run)
    s("run.started", r_td_run, host="local", stream="/s/td-run.jsonl", pid=1002)
    s("run.ended", _live_run(s.state, chk_exp), outcome="ok", result="created box-chk")
    s("run.ended", _live_run(s.state, td_chk), outcome="ok", result="teardown script ran")
    assert s.state[td_chk_v1].open
    s("run.ended", _live_run(s.state, done_exp), outcome="ok", result="created box-done")
    s("run.ended", _live_run(s.state, td_done), outcome="ok")
    s("run.ended", _live_run(s.state, td_done_v2), outcome="ok")
    r_gated = _live_run(s.state, gated_exp)
    s("run.started", r_gated, host="local", stream="/s/gated.jsonl", pid=1003)
    s("run.ended", r_gated, outcome="ok", result="created box-gated")
    s("run.ended", _live_run(s.state, sh1), outcome="ok")
    s("run.ended", _live_run(s.state, sh2), outcome="ok")

    eff = s("lane.stopped", "lane-a", why="stop mixed", owner="lane-ops")
    assert Effect("run.stop", {"run": r_td_run}) in eff
    unres = s.state["task-cleanup-lane-a.lane-ops"].needs["unresolved"]
    td_refs = [u for u in unres if u.startswith(f"task-{n}.")]
    assert set(td_refs) == {td_live, td_run, td_chk, td_gated, td_shared}
    assert len(td_refs) == len(set(td_refs))
    assert td_done not in unres
    # Unverified check gate and check-gated creator remain recoverable.
    assert s.state[td_chk].needs["children"] == [td_chk_v1] and s.state[td_chk_v1].outcome == "stopped"
    assert gated_c1 in s.state[td_gated].after and s.state[gated_c1].needs["work"] == gated_exp
    assert s.state[r_gated].stream == "/s/gated.jsonl" and s.state[r_gated].result == "created box-gated"

    # Late exit of stopped teardown run does NOT wake lane-a or duplicate cleanup.
    eff_end = s("run.ended", r_td_run, outcome="stopped", result="stopped")
    assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in eff_end)
    assert len([t for t in s.state.live(Task) if t.needs.get("cleanup_for") == "lane-a"]) == 1

    # Failed cleanup task does NOT resolve obligations; reassignment still carries them.
    s("run.ended", _live_run(s.state, "task-cleanup-lane-a.lane-ops"), outcome="failed", result="boom")
    s("lane.stopped", "lane-a", why="reassign after fail", owner="lane-ops2")
    unres2 = s.state["task-cleanup-lane-a.lane-ops2"].needs["unresolved"]
    assert {td_live, td_run, td_chk, td_gated, td_shared} <= set(unres2)
    assert td_done not in unres2
    assert dangling(s.state) == [] and stalled(s.state) == []

    # Spend-held (never launched) creator creates NO obligation; failed creator DOES;
    # retained + td stays resolved on repeat Stop.
    s2 = _setup_lanes(caps=2)
    s2("lane.asked", "lane-a", text="Held vs failed creator")
    ask2 = f"ask-{s2.state.seq}"
    s2("run.ended", s2.state["lane-a"].run, outcome="ok")
    s2(
        "drive.started",
        ask2,
        drive={
            "deliverable": "Held vs failed creator",
            "items": [
                {"id": "held_c", "worker": "builder", "brief": "Held creator", "teardown": "td_held"},
                {"id": "td_held", "worker": "operator", "brief": "TD held", "after": ["held_c"]},
                {"id": "fail_c", "worker": "builder", "brief": "Failed creator", "teardown": "td_fail"},
                {"id": "td_fail", "worker": "operator", "brief": "TD fail", "after": ["fail_c"]},
            ],
        },
    )
    m = s2.state.seq
    held_c, td_held = f"task-{m}.held_c", f"task-{m}.td_held"
    fail_c, td_fail = f"task-{m}.fail_c", f"task-{m}.td_fail"
    r_held = _live_run(s2.state, held_c)
    r_fail = _live_run(s2.state, fail_c)
    s2("run.started", r_fail, host="bx_ret", workspace="w-ret", stream="/s/fail.jsonl", pid=1101)
    s2("run.ended", r_fail, outcome="lost", result="lost: box silent")
    while retries := [r.id for r in s2.state.live(Run) if r.about == fail_c]:
        s2("run.ended", retries[0], outcome="unstarted", result="no box")
    s2.state = s2.state.put(replace(s2.state[r_held], held={"kind": "spend"}, started=None))
    s2("lane.stopped", "lane-a", why="halt held/fail", owner="lane-ops")
    ct = s2.state["task-cleanup-lane-a.lane-ops"]
    assert td_fail in ct.needs["unresolved"] and "w-ret" in ct.needs["unresolved"]
    assert td_held not in ct.needs["unresolved"]
    s2("run.ended", _live_run(s2.state, ct.id), outcome="ok", result="verified w-ret and td_fail")
    s2("lane.stopped", "lane-a", why="repeat after verified", owner="lane-ops")
    assert not s2.state[ct.id].open and len(_runs_for(s2.state, ct.id)) == 1
    assert dangling(s2.state) == [] and stalled(s2.state) == []


def test_stop_handoff_in_source_and_owner_lanes_and_external_owner() -> None:
    # A. Pending & running handoff in source lane.
    for running_ht, mode in ((False, "cleanup_handoff"), (True, "td_only")):
        s = _setup_lanes(caps=1 if not running_ht else 2)
        s("lane.asked", "lane-a", text="Source handoff")
        ask = f"ask-{s.state.seq}"
        s("run.ended", s.state["lane-a"].run, outcome="ok")
        s("decide", ask, doc=ASKED)
        dec = f"dec-{s.state.seq}"
        items: list[dict[str, Any]] = [
            {"id": "exp", "worker": "builder", "brief": "Create box", "teardown": "td"},
            {"id": "td", "worker": "operator", "brief": "Gated td", "after": ["exp", dec]},
        ]
        if not running_ht:
            items.append({"id": "busy", "worker": "builder", "brief": "Occupy cap", "after": ["exp"]})
        s("drive.started", ask, drive={"deliverable": "Source handoff", "items": items})
        n = s.state.seq
        exp, td = f"task-{n}.exp", f"task-{n}.td"
        exp_run = _live_run(s.state, exp)
        s("run.started", exp_run, host="local", stream="/s/src-exp.jsonl", pid=501)
        s("run.ended", exp_run, outcome="ok", result="created box")
        s("say", ask, doc={"blocks": [{"kind": "text", "text": "Withdraw."}]}, withdraws=dec)
        ht = _attach_handoff(s, td, "lane-a", mode=mode)
        ht_run = None
        if running_ht:
            ht_run = _live_run(s.state, ht)
            s("run.started", ht_run, host="local", stream="/s/src-ht.jsonl", pid=502)
        else:
            assert not _runs_for(s.state, ht)

        eff = s("lane.stopped", "lane-a", why="stop source", owner="lane-ops")
        assert not s.state[ht].open and s.state[ht].outcome == "stopped"
        assert not _runs_for(s.state, td)
        assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in eff)
        assert td in s.state["task-cleanup-lane-a.lane-ops"].needs["unresolved"]
        if ht_run:
            assert Effect("run.stop", {"run": ht_run}) in eff
            eff_end = s("run.ended", ht_run, outcome="stopped", result="stopped")
            assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in eff_end)
        assert dangling(s.state) == [] and stalled(s.state) == []

    # B. Pending & running handoff in cleanup-owner lane + chained transfer + no duplicate on source Stop.
    for running_ht, mode in ((False, "cleanup_handoff"), (True, "handoff_of")):
        s = _setup_lanes(caps=1 if not running_ht else 2)
        if not running_ht:
            s("lane.asked", "lane-ops", text="Keep lane-ops busy")
            ask_ops = f"ask-{s.state.seq}"
            s("run.ended", s.state["lane-ops"].run, outcome="ok")
            s("task", ask_ops, brief="Busy worker in lane-ops", role="builder")
            s("run.started", _live_run(s.state, f"task-{s.state.seq}"), host="local", stream="/s/ops-busy.jsonl")
        s("lane.asked", "lane-a", text="Owner handoff")
        ask = f"ask-{s.state.seq}"
        s("run.ended", s.state["lane-a"].run, outcome="ok")
        s("decide", ask, doc=ASKED)
        dec = f"dec-{s.state.seq}"
        s(
            "drive.started",
            ask,
            drive={
                "deliverable": "Owner handoff",
                "items": [
                    {"id": "exp", "worker": "builder", "brief": "Create box", "teardown": "td"},
                    {"id": "td", "worker": "operator", "brief": "Gated td", "after": ["exp", dec]},
                ],
            },
        )
        n = s.state.seq
        exp, td = f"task-{n}.exp", f"task-{n}.td"
        s("run.ended", _live_run(s.state, exp), outcome="ok", result="created box")
        s("say", ask, doc={"blocks": [{"kind": "text", "text": "Withdraw."}]}, withdraws=dec)
        ht = _attach_handoff(s, td, "lane-ops", mode=mode)
        if running_ht:
            ht_run = _live_run(s.state, ht)
            s("run.started", ht_run, host="local", stream="/s/owner-ht.jsonl", pid=604)
        else:
            assert not _runs_for(s.state, ht)

        # Source Stop while ht is open in live lane-ops must NOT duplicate td.
        s("lane.stopped", "lane-a", why="stop source while owner live", owner="lane-ops2")
        assert td not in s.state["task-cleanup-lane-a.lane-ops2"].needs["unresolved"]

        # Owner Stop transfers td ONCE into task-cleanup-lane-ops.lane-ops2.
        eff_ops = s("lane.stopped", "lane-ops", why="stop owner", owner="lane-ops2")
        assert not s.state[ht].open and s.state[ht].outcome == "stopped"
        assert not any(e.kind == "run.start" and e.data.get("lane") in ("lane-a", "lane-ops") for e in eff_ops)
        assert td in s.state["task-cleanup-lane-ops.lane-ops2"].needs["unresolved"]

        # Re-Stop source lane still does NOT duplicate td.
        s("lane.stopped", "lane-a", why="repeat source stop", owner="lane-ops2")
        assert td not in s.state["task-cleanup-lane-a.lane-ops2"].needs["unresolved"]

        # Chained Stop lane-ops2 -> lane-ops3 keeps td ONCE on task-cleanup-lane-ops.lane-ops3.
        s("lane.stopped", "lane-ops2", why="retire ops2", owner="lane-ops3")
        assert td in s.state["task-cleanup-lane-ops.lane-ops3"].needs["unresolved"]
        assert td not in s.state["task-cleanup-lane-ops2.lane-ops3"].needs["unresolved"]
        assert td not in s.state["task-cleanup-lane-a.lane-ops3"].needs["unresolved"]
        assert not _runs_for(s.state, td)
        assert dangling(s.state) == [] and stalled(s.state) == []

    # C. Aborted handoff recovered by source Stop; completed handoff never resurrected; external owner alerted.
    s3 = _setup_lanes(caps=3)
    s3("lane.asked", "lane-a", text="Aborted & resolved handoffs")
    ask3 = f"ask-{s3.state.seq}"
    s3("run.ended", s3.state["lane-a"].run, outcome="ok")
    s3("decide", ask3, doc=ASKED)
    dec1 = f"dec-{s3.state.seq}"
    s3("decide", ask3, doc=ASKED)
    dec2 = f"dec-{s3.state.seq}"
    s3(
        "drive.started",
        ask3,
        drive={
            "deliverable": "Handoff abort vs resolve",
            "items": [
                {"id": "e1", "worker": "builder", "brief": "E1", "teardown": "t1"},
                {"id": "t1", "worker": "operator", "brief": "T1", "after": ["e1", dec1]},
                {"id": "e2", "worker": "builder", "brief": "E2", "teardown": "t2"},
                {"id": "t2", "worker": "operator", "brief": "T2", "after": ["e2", dec2]},
            ],
        },
    )
    m = s3.state.seq
    e1, t1, e2, t2 = f"task-{m}.e1", f"task-{m}.t1", f"task-{m}.e2", f"task-{m}.t2"
    s3("run.ended", _live_run(s3.state, e1), outcome="ok")
    s3("run.ended", _live_run(s3.state, e2), outcome="ok")
    s3("say", ask3, doc={"blocks": [{"kind": "text", "text": "Drop 1."}]}, withdraws=dec1)
    s3("say", ask3, doc={"blocks": [{"kind": "text", "text": "Drop 2."}]}, withdraws=dec2)
    ht1 = _attach_handoff(s3, t1, "lane-ops")
    ht2 = _attach_handoff(s3, t2, "lane-ops")
    s3("task.stopped", ht1, why="operator aborted handoff")
    s3("run.ended", _live_run(s3.state, ht2), outcome="ok", result="verified gone")

    eff_ext = s3("lane.stopped", "lane-a", why="stop external", owner="operator")
    tells = [e.data["text"] for e in eff_ext if e.kind == "operator.tell"]
    assert len(tells) == 1 and t1 in tells[0] and t2 not in tells[0]
    s3("lane.stopped", "lane-a", why="assign ops2", owner="lane-ops2")
    assert s3.state["task-cleanup-lane-a.lane-ops2"].needs["unresolved"] == [t1]
    s3("lane.stopped", "lane-ops", why="stop ops", owner="lane-ops3")
    assert t1 not in s3.state["task-cleanup-lane-ops.lane-ops3"].needs["unresolved"]
    assert t2 not in s3.state["task-cleanup-lane-ops.lane-ops3"].needs["unresolved"]
    assert dangling(s3.state) == [] and stalled(s3.state) == []


async def test_stop_teardown_survives_restart_and_replay_parity(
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

    st, _ = ev_log.append(st, 7.0, "lane.asked", "lane-a", {"text": "Restart teardown test"})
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
                    {"id": "exp", "worker": "builder", "brief": "Launch VM", "teardown": "cleanup"},
                    {"id": "cleanup", "worker": "operator", "brief": "Teardown", "after": ["exp", dec_g]},
                ],
            }
        },
    )
    n = st.seq
    exp, td = f"task-{n}.exp", f"task-{n}.cleanup"
    exp_run = _live_run(st, exp)
    st, _ = ev_log.append(st, 11.0, "run.started", exp_run, {"host": "bx_1", "stream": "/s/restart.jsonl", "pid": 901})
    st, _ = ev_log.append(st, 12.0, "run.ended", exp_run, {"outcome": "ok", "result": "launched vm"})
    st, _ = ev_log.append(st, 12.5, "host.released", f"release-{exp_run}", {})
    st, _ = ev_log.append(st, 13.0, "lane.stopped", "lane-a", {"why": "halt before restart", "owner": "lane-ops"})
    ctask = "task-cleanup-lane-a.lane-ops"
    assert st[ctask].open and st[ctask].wait == until(busy_ops) and not _runs_for(st, ctask)
    assert st[ctask].needs["unresolved"] == [td]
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


@pytest.mark.parametrize("seed", range(40))
def test_property_stop_teardown_transfer_invariants(seed: int) -> None:
    rng = Random(seed)
    s = _setup_lanes(caps=rng.choice([1, 2]))
    s("lane.asked", "lane-a", text="Property teardown transfer")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s("decide", ask, doc=ASKED)
    dec_g = f"dec-{s.state.seq}"
    s(
        "drive.started",
        ask,
        drive={
            "deliverable": "Property teardown transfer",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp", dec_g]},
            ],
        },
    )
    n = s.state.seq
    exp, td = f"task-{n}.exp", f"task-{n}.td"
    s("run.ended", _live_run(s.state, exp), outcome="ok", result=f"created-{seed}")
    handed = False

    for _ in range(30):
        moves: list[tuple[str, str, dict[str, Any]]] = []
        for r in s.state.live(Run):
            if r.held is None:
                t = s.state.subjects.get(r.about)
                is_clean = isinstance(t, Task) and bool(
                    t.needs.get("cleanup_for") or t.needs.get("cleanup_handoff") or t.needs.get("handoff_of")
                )
                out = "ok" if is_clean and s.state[t.lane].stopped is None else rng.choice(["ok", "stopped", "failed"])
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
        if (
            not handed
            and s.state["lane-a"].stopped is None
            and s.state[dec_g].closed is not None
            and s.state["lane-ops"].stopped is None
            and rng.random() < 0.5
        ):
            _attach_handoff(s, td, "lane-ops" if seed % 2 == 0 else "lane-a")
            handed = True
            effs: list[Effect] = []
        else:
            k, sub, data = rng.choice(moves)
            effs = s(k, sub, **data)

        assert dangling(s.state) == [] and stalled(s.state) == []
        for e in effs:
            if e.kind == "run.start":
                assert s.state[e.data["lane"]].stopped is None
        if s.state[dec_g].closed is not None:
            assert not _runs_for(s.state, td)

        holders: list[str] = []
        for t in s.state.live(Task):
            if s.state[t.lane].stopped is not None:
                continue
            if (t.needs.get("cleanup_handoff") or t.needs.get("handoff_of")) == td or s.state[td].needs.get(
                "handoff"
            ) == t.id:
                holders.append(t.id)
            elif t.needs.get("cleanup_for") and td in (t.needs.get("unresolved") or ()):
                holders.append(t.id)
        assert len(holders) <= 1, (seed, holders)

        resolved = (not s.state[td].open and s.state[td].outcome == "ok") or any(
            not t.open
            and t.outcome == "ok"
            and (
                (t.needs.get("cleanup_handoff") or t.needs.get("handoff_of")) == td
                or s.state[td].needs.get("handoff") == t.id
                or (t.needs.get("cleanup_for") and td in (t.needs.get("unresolved") or ()))
            )
            for t in s.state.of(Task)
        )
        if s.state["lane-a"].stopped is not None and not resolved:
            assert len(holders) == 1, (seed, holders)
