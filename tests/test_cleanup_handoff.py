from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from random import Random
from typing import Any

import pytest

from cc_unichat import drive, hosts, log, pages, reduce, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Effect, Run, State, until
from cc_unichat.sim.grade import dangling, stalled
from tests.test_drive import live_run, setup_lane_story
from tests.test_reduce import ASKED


def runs_for(state: State, task_id: str) -> list[Run]:
    return [r for r in state.of(Run) if r.about == task_id and r.role != "judge"]


def test_withdrawn_direct_and_transitive_approval_blocks_cleanup_preserves_owner_and_reapproves() -> None:
    # (a) Failed prep while live user drains, then open decision, then withdrawal -> NO operator run,
    # durable named obligation surfaced once, rewire to second withdrawn decision surfaces once, reapproval via revise.
    s = setup_lane_story()
    s("lane.asked", "lane-a", text="Approval gate + prep failure")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s("decide", ask, doc=ASKED)
    dec_td = f"dec-{s.state.seq}"
    s(
        "drive.started",
        ask,
        drive={
            "deliverable": "Approval gate + failed prep",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Create VM", "teardown": "td"},
                {"id": "mid", "worker": "builder", "brief": "Use VM", "after": ["exp"]},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {"id": "side", "worker": "builder", "brief": "Unrelated"},
                {
                    "id": "td",
                    "worker": "operator",
                    "brief": "Destroy VM",
                    "after": ["mid", "prep", dec_td],
                    "criteria": [{"text": "Verified gone", "check": "v1"}],
                    "checks": [{"id": "v1", "command": "echo verify"}],
                },
            ],
        },
    )
    n = s.state.seq
    exp, mid, prep, side, td, td_chk = (
        f"task-{n}.exp",
        f"task-{n}.mid",
        f"task-{n}.prep",
        f"task-{n}.side",
        f"task-{n}.td",
        f"task-{n}.td.check.v1",
    )
    s("run.ended", live_run(s.state, exp), outcome="ok", result="launched box-a")
    assert live_run(s.state, mid)
    # Prep fails while mid is draining -> td waits on mid, NO handoff and NO alert.
    eff_p = s("run.ended", live_run(s.state, prep), outcome="failed")
    assert s.state[td].open and s.state[td].wait == until(mid) and "handoff" not in s.state[td].needs
    assert not any(e.kind == "operator.tell" for e in eff_p)
    # Mid finishes while dec_td is open -> td waits visibly on dec_td (NO premature handoff).
    eff_m = s("run.ended", live_run(s.state, mid), outcome="ok")
    assert s.state[td].open and s.state[td].wait == until(dec_td) and "handoff" not in s.state[td].needs
    assert not any(e.kind == "run.start" and e.data["role"] == "operator" for e in eff_m)
    assert dangling(s.state) == [] and stalled(s.state) == []
    # Withdraw dec_td -> NEVER launches operator run; durable named obligation surfaced ONCE.
    eff_w = s("say", ask, doc={"blocks": [{"kind": "text", "text": "Deny teardown."}]}, withdraws=dec_td)
    assert s.state[td].open and s.state[td].wait == OWNER and "handoff" not in s.state[td].needs
    assert s.state[td_chk].open and s.state[td_chk].wait == until(td)
    assert not any(e.kind == "run.start" and e.data["role"] == "operator" for e in eff_w)
    assert sum(1 for e in eff_w if e.kind == "operator.tell") == 1
    ob = s.state[td].needs["cleanup_obligation"]
    assert ob["status"] == "approval_required" and ob["owner"] == "operator" and ob["lane"] == "lane-a"
    assert ob["withdrawn"] == [dec_td] and ob["blocked_by"] == {prep: "failed", dec_td: "withdrawn"}
    assert "resources" not in ob and "creators" not in ob
    # Unrelated completion and priority-only update do NOT re-surface or launch an operator run.
    eff_side = s("run.ended", live_run(s.state, side), outcome="ok")
    eff_prio = s("task.updated", td, priority=2)
    assert not any(e.kind == "operator.tell" for e in [*eff_side, *eff_prio])
    assert not any(e.kind == "run.start" and e.data["role"] == "operator" for e in [*eff_side, *eff_prio])
    # Rewire via drive.revised to second decision which is ALSO withdrawn -> surfaces once for dec_td2.
    s("decide", ask, doc=ASKED)
    dec_td2 = f"dec-{s.state.seq}"
    s("drive.revised", ask, revise={"items": [{"id": "td", "after": ["mid", "prep", dec_td2]}]})
    assert s.state[td].wait == until(dec_td2) and "cleanup_obligation" not in s.state[td].needs
    eff_w2 = s("say", ask, doc={"blocks": [{"kind": "text", "text": "Deny again."}]}, withdraws=dec_td2)
    assert sum(1 for e in eff_w2 if e.kind == "operator.tell") == 1
    assert not any(e.kind == "run.start" and e.data["role"] == "operator" for e in eff_w2)
    assert s.state[td].needs["cleanup_obligation"]["withdrawn"] == [dec_td2]
    # Fresh approval via drive.revised -> waits on dec_td3; once answered, authorized handoff runs with its check!
    s("decide", ask, doc=ASKED)
    dec_td3 = f"dec-{s.state.seq}"
    eff_rw = s("drive.revised", ask, revise={"items": [{"id": "td", "after": ["mid", "prep", dec_td3]}]})
    assert s.state[td].wait == until(dec_td3) and "cleanup_obligation" not in s.state[td].needs
    assert not any(e.kind == "run.start" and e.data["role"] == "operator" for e in eff_rw)
    eff_ans = s("decision.answered", dec_td3, answer="Merge")
    assert not s.state[td].open and s.state[td].outcome == "handed_off"
    assert not s.state[td_chk].open and s.state[td_chk].outcome == "handed_off"
    ht = s.state[td].needs["handoff"]
    ht_chk = f"{ht}.check.v1"
    assert s.state[ht].after == (dec_td3,) and s.state[ht].needs["handoff_of"] == td
    assert "creators" not in s.state[ht].needs and "resources" not in s.state[ht].needs
    assert any(e.kind == "run.start" and e.data["about"] == ht for e in eff_ans)
    s("run.ended", live_run(s.state, ht), outcome="ok")
    s("run.ended", live_run(s.state, ht_chk), outcome="ok")
    assert not s.state[ht].open and not s.state[ht_chk].open
    assert dangling(s.state) == [] and stalled(s.state) == []

    # (b) Withdrawal while live user is running (fenced shutdown): NO alert/run until fenced run exits;
    # and already-cancelled teardown is NEVER reopened by withdrawal.
    s_f = setup_lane_story()
    s_f("lane.asked", "lane-a", text="Fenced shutdown")
    ask_f = f"ask-{s_f.state.seq}"
    s_f("run.ended", s_f.state["lane-a"].run, outcome="ok")
    s_f("decide", ask_f, doc=ASKED)
    dec_f = f"dec-{s_f.state.seq}"
    s_f(
        "drive.started",
        ask_f,
        drive={
            "deliverable": "Fenced drain before permission alert",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "mid", "worker": "builder", "brief": "Mid", "after": ["exp", dec_f]},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["mid", dec_f]},
            ],
        },
    )
    nf = s_f.state.seq
    exp_f, mid_f, td_f = f"task-{nf}.exp", f"task-{nf}.mid", f"task-{nf}.td"
    s_f("decision.answered", dec_f, answer="Merge")
    s_f("run.ended", live_run(s_f.state, exp_f), outcome="ok")
    mid_run = live_run(s_f.state, mid_f)
    eff_f = s_f("say", ask_f, doc={"blocks": [{"kind": "text", "text": "Abort."}]}, withdraws=dec_f)
    assert Effect("run.stop", {"run": mid_run}) in eff_f
    assert s_f.state[td_f].open and s_f.state[td_f].wait == until(mid_f)
    assert "cleanup_obligation" not in s_f.state[td_f].needs and not runs_for(s_f.state, td_f)
    assert not any(e.kind == "operator.tell" for e in eff_f)
    assert dangling(s_f.state) == [] and stalled(s_f.state) == []
    eff_done = s_f("run.ended", mid_run, outcome="stopped", result="stopped")
    assert s_f.state[td_f].open and s_f.state[td_f].wait == OWNER and not runs_for(s_f.state, td_f)
    assert s_f.state[td_f].needs["cleanup_obligation"]["status"] == "approval_required"
    assert sum(1 for e in eff_done if e.kind == "operator.tell") == 1
    assert not any(e.kind == "run.start" and e.data["role"] == "operator" for e in eff_done)
    assert dangling(s_f.state) == [] and stalled(s_f.state) == []

    # Cancelled teardown stays closed on withdrawal.
    s_c = setup_lane_story()
    s_c("lane.asked", "lane-a", text="Cancelled teardown")
    ask_c = f"ask-{s_c.state.seq}"
    s_c("run.ended", s_c.state["lane-a"].run, outcome="ok")
    s_c("decide", ask_c, doc=ASKED)
    dec_c = f"dec-{s_c.state.seq}"
    s_c(
        "drive.started",
        ask_c,
        drive={
            "deliverable": "Cancelled stays closed",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp", dec_c]},
            ],
        },
    )
    nc = s_c.state.seq
    exp_c, td_c = f"task-{nc}.exp", f"task-{nc}.td"
    s_c("run.ended", live_run(s_c.state, exp_c), outcome="ok")
    s_c("task.stopped", td_c, why="cancelled manually")
    eff_c = s_c("say", ask_c, doc={"blocks": [{"kind": "text", "text": "Drop."}]}, withdraws=dec_c)
    assert not s_c.state[td_c].open and s_c.state[td_c].outcome == "stopped"
    assert "cleanup_obligation" not in s_c.state[td_c].needs
    assert not any(e.kind == "run.start" and e.data["role"] != "owner" for e in eff_c)
    assert dangling(s_c.state) == [] and stalled(s_c.state) == []

    # (c) Transitive withdrawn decision (dec_prep -> prep -> td) with named owners:
    # external owner (ops@ccu), surviving lane owner (lane-ops), and stopped lane owner fallback (lane-dead).
    for named_owner, exp_lane, exp_owner, exp_to in (
        ("ops@ccu", "lane-a", "ops@ccu", "ops@ccu"),
        ("lane-ops", "lane-ops", "lane-ops", None),
        ("lane-dead", "lane-a", "operator", None),
    ):
        s2 = setup_lane_story()
        s2("lane.configured", "lane-ops", channel="C2")
        s2("lane.configured", "lane-dead", channel="C9")
        s2("lane.stopped", "lane-dead", why="retired")
        s2("lane.asked", "lane-a", text=f"Transitive gate {named_owner}")
        ask2 = f"ask-{s2.state.seq}"
        s2("run.ended", s2.state["lane-a"].run, outcome="ok")
        s2("decide", ask2, doc=ASKED)
        dec_prep = f"dec-{s2.state.seq}"
        s2(
            "drive.started",
            ask2,
            drive={
                "deliverable": f"Indirect withdrawn decision ({named_owner})",
                "items": [
                    {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                    {"id": "prep", "worker": "builder", "brief": "Prep", "after": [dec_prep]},
                    {
                        "id": "td",
                        "worker": "operator",
                        "brief": "TD",
                        "after": ["exp", "prep"],
                        "needs": {"owner": named_owner},
                    },
                ],
            },
        )
        n2 = s2.state.seq
        exp2, prep2, td2 = f"task-{n2}.exp", f"task-{n2}.prep", f"task-{n2}.td"
        s2("run.ended", live_run(s2.state, exp2), outcome="ok")
        eff_ind = s2("say", ask2, doc={"blocks": [{"kind": "text", "text": "Withdraw prep gate."}]}, withdraws=dec_prep)
        assert s2.state[td2].open and s2.state[td2].wait == until(prep2) and "handoff" not in s2.state[td2].needs
        assert s2.state[prep2].open and s2.state[prep2].wait == OWNER
        assert not any(e.kind == "run.start" and e.data["role"] == "operator" for e in eff_ind)
        ob2 = s2.state[td2].needs["cleanup_obligation"]
        assert ob2["owner"] == exp_owner and ob2["lane"] == exp_lane and ob2["withdrawn"] == [dec_prep]
        tells = [e for e in eff_ind if e.kind == "operator.tell"]
        assert len(tells) == 1 and tells[0].data["lane"] == exp_lane and tells[0].data.get("to") == exp_to
        # Rewire prep to fresh dec_p2 -> clears obligation; answer -> prep fails -> authorized handoff runs!
        s2("decide", ask2, doc=ASKED)
        dec_p2 = f"dec-{s2.state.seq}"
        s2("drive.revised", ask2, revise={"items": [{"id": "prep", "after": [dec_p2]}]})
        assert "cleanup_obligation" not in s2.state[td2].needs and s2.state[td2].wait == until(prep2)
        s2("decision.answered", dec_p2, answer="Merge")
        eff_pf = s2("run.ended", live_run(s2.state, prep2), outcome="failed")
        assert not s2.state[td2].open and s2.state[td2].outcome == "handed_off"
        ht2 = s2.state[td2].needs["handoff"]
        assert s2.state[ht2].lane == exp_lane and s2.state[ht2].after == (dec_p2,)
        assert any(e.kind == "run.start" and e.data["about"] == ht2 for e in eff_pf)
        s2("run.ended", live_run(s2.state, ht2), outcome="ok")
        assert dangling(s2.state) == [] and stalled(s2.state) == []

    # (d) Approval undone + withdrawn AFTER handoff (direct running handoff with verification check,
    # plus transitive decision revoked while handoff is queued behind a saturated pool).
    s3 = setup_lane_story()
    s3("lane.configured", "lane-ops", channel="C2")
    s3("lane.asked", "lane-a", text="Revoke during handoff")
    ask3 = f"ask-{s3.state.seq}"
    s3("run.ended", s3.state["lane-a"].run, outcome="ok")
    s3("decide", ask3, doc=ASKED)
    dec3 = f"dec-{s3.state.seq}"
    s3(
        "drive.started",
        ask3,
        drive={
            "deliverable": "Revoke approval while handoff running",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {
                    "id": "td",
                    "worker": "operator",
                    "brief": "TD",
                    "after": ["exp", "prep", dec3],
                    "needs": {"owner": "lane-ops"},
                    "criteria": [{"text": "Verified", "check": "v1"}],
                    "checks": [{"id": "v1", "command": "echo verify"}],
                },
                {"id": "post", "worker": "builder", "brief": "Post", "after": ["td"]},
            ],
        },
    )
    n3 = s3.state.seq
    exp3, prep3, td3, post3 = (f"task-{n3}.{k}" for k in ("exp", "prep", "td", "post"))
    s3("decision.answered", dec3, answer="Merge")
    s3("run.ended", live_run(s3.state, exp3), outcome="ok")
    s3("run.ended", live_run(s3.state, prep3), outcome="failed")
    ht3 = s3.state[td3].needs["handoff"]
    ht3_chk = f"{ht3}.check.v1"
    ht3_run = live_run(s3.state, ht3)
    assert s3.state[ht3].lane == "lane-ops" and s3.state[post3].wait == until(ht3_chk)
    eff_u3 = s3("decision.undone", dec3)
    assert Effect("run.stop", {"run": ht3_run}) in eff_u3
    assert not s3.state[td3].open and s3.state[td3].outcome == "handed_off"
    assert s3.state[ht3].open and s3.state[ht3].wait == until(dec3)
    s3("say", ask3, doc={"blocks": [{"kind": "text", "text": "Withdraw after undo."}]}, withdraws=dec3)
    eff_stop = s3("run.ended", ht3_run, outcome="stopped", result="stopped")
    assert s3.state[ht3].open and s3.state[ht3].wait == OWNER
    ob3 = s3.state[ht3].needs["cleanup_obligation"]
    assert ob3["status"] == "approval_required" and ob3["owner"] == "lane-ops" and ob3["lane"] == "lane-ops"
    assert sum(1 for e in eff_stop if e.kind == "operator.tell") == 1
    assert not any(e.kind == "run.start" and e.data["about"] in (ht3, ht3_chk, post3) for e in eff_stop)
    assert s3.state[post3].open and s3.state[post3].wait == until(ht3_chk)
    # Reapprove ht3 via task.updated (allowed even with node="work" + cross-lane decision from td3.lane!).
    s3("decide", ask3, doc=ASKED)
    dec3_re = f"dec-{s3.state.seq}"
    assert reduce.RULES["task.updated"](s3.state.subjects, ht3, {"after": [dec3_re]}) is None
    s3("task.updated", ht3, after=[dec3_re])
    assert "cleanup_obligation" not in s3.state[ht3].needs and s3.state[ht3].wait == until(dec3_re)
    s3("decision.answered", dec3_re, answer="Merge")
    # Undo dec3_re AFTER ht3 finishes ok while ht3_chk is running -> stops ht3_chk and reopens ht3 on dec3_re!
    s3("run.ended", live_run(s3.state, ht3), outcome="ok", result="destroyed first try")
    chk_run = live_run(s3.state, ht3_chk)
    eff_u_chk = s3("decision.undone", dec3_re)
    assert Effect("run.stop", {"run": chk_run}) in eff_u_chk
    assert s3.state[ht3].open and s3.state[ht3].wait == until(dec3_re) and s3.state[post3].wait == until(ht3_chk)
    s3("run.ended", chk_run, outcome="stopped", result="stopped")
    # Re-answer dec3_re -> ht3 + ht3_chk complete -> post3 dispatches!
    s3("decision.answered", dec3_re, answer="Merge")
    s3("run.ended", live_run(s3.state, ht3), outcome="ok", result="destroyed")
    eff_ht_ok = s3("run.ended", live_run(s3.state, ht3_chk), outcome="ok")
    assert any(e.kind == "run.start" and e.data["about"] == post3 for e in eff_ht_ok)
    s3("run.ended", live_run(s3.state, post3), outcome="ok")
    assert dangling(s3.state) == [] and stalled(s3.state) == []

    # Transitive decision revoked while authorized handoff is queued behind a saturated pool!
    s4 = setup_lane_story(caps=3, job_caps=3)
    s4("lane.asked", "lane-a", text="Transitive revoke on queued handoff")
    ask4 = f"ask-{s4.state.seq}"
    s4("run.ended", s4.state["lane-a"].run, outcome="ok")
    s4("decide", ask4, doc=ASKED)
    dec_tr = f"dec-{s4.state.seq}"
    s4(
        "drive.started",
        ask4,
        drive={
            "deliverable": "Transitive revoke on queued handoff",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "prep", "worker": "builder", "brief": "Prep", "after": [dec_tr]},
                {"id": "busy", "worker": "builder", "brief": "Busy"},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp", "prep"]},
            ],
        },
    )
    n4 = s4.state.seq
    exp4, prep4, busy4, td4 = (f"task-{n4}.{k}" for k in ("exp", "prep", "busy", "td"))
    s4("decision.answered", dec_tr, answer="Merge")
    s4("run.ended", live_run(s4.state, exp4), outcome="ok")
    s4("budget.configured", spend.BUDGET, **(spend.DEFAULT | {"caps": 1, "job_caps": 3}))
    s4("run.ended", live_run(s4.state, prep4), outcome="failed")
    ht4 = s4.state[td4].needs["handoff"]
    busy_run = live_run(s4.state, busy4)
    assert s4.state[ht4].after == (dec_tr,) and s4.state[ht4].wait == until(busy_run)
    s4("decision.undone", dec_tr)
    eff_wd4 = s4("say", ask4, doc={"blocks": [{"kind": "text", "text": "Withdraw."}]}, withdraws=dec_tr)
    assert s4.state[ht4].wait == OWNER and s4.state[ht4].needs["cleanup_obligation"]["withdrawn"] == [dec_tr]
    assert sum(1 for e in eff_wd4 if e.kind == "operator.tell") == 1
    # Draining busy_run MUST NOT launch blocked ht4 or re-alert!
    eff_drain = s4("run.ended", busy_run, outcome="ok")
    assert not any(e.kind in ("run.start", "operator.tell") for e in eff_drain)
    assert s4.state[ht4].open and not runs_for(s4.state, ht4)
    assert dangling(s4.state) == [] and stalled(s4.state) == []

    # Missing decision ID blocks cleanup without launching an unauthorized handoff.
    s5 = setup_lane_story()
    s5(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Missing decision blocks cleanup",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp"]},
            ],
        },
    )
    n5 = s5.state.seq
    exp5, td5 = f"task-{n5}.exp", f"task-{n5}.td"
    s5.state = s5.state.put(replace(s5.state[td5], after=(*s5.state[td5].after, "dec-999999")))
    eff_miss = s5("run.ended", live_run(s5.state, exp5), outcome="ok")
    assert s5.state[td5].open and "handoff" not in s5.state[td5].needs and not runs_for(s5.state, td5)
    assert s5.state[td5].needs["cleanup_obligation"]["withdrawn"] == ["dec-999999"]
    assert sum(1 for e in eff_miss if e.kind == "operator.tell") == 1


def test_handoff_of_and_scoped_dependency_evidence_without_resources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()

    # Cross-lane handoff: prompt evidence includes ONLY scoped creator run metadata, NO unrelated items or resources.
    s = setup_lane_story()
    s("lane.configured", "lane-ops", channel="C2")
    s(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Scoped creator run evidence across lanes",
            "items": [
                {
                    "id": "exp_a",
                    "worker": "builder",
                    "repo": "acme/infra",
                    "brief": "Provision sandbox VM",
                    "criteria": [{"text": "Provisioned", "check": "c1"}],
                    "checks": [{"id": "c1", "command": "echo up"}],
                    "teardown": "td_a",
                },
                {"id": "exp_b", "worker": "builder", "brief": "Provision unrelated bucket", "teardown": "td_b"},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {
                    "id": "td_a",
                    "worker": "operator",
                    "brief": "Destroy VM",
                    "after": ["exp_a", "prep"],
                    "needs": {"owner": "lane-ops"},
                },
                {"id": "td_b", "worker": "operator", "brief": "Delete bucket", "after": ["exp_b"]},
            ],
        },
    )
    n = s.state.seq
    exp_a, exp_ac, exp_b, prep, td_a, td_b = (
        f"task-{n}.exp_a",
        f"task-{n}.exp_a.check.c1",
        f"task-{n}.exp_b",
        f"task-{n}.prep",
        f"task-{n}.td_a",
        f"task-{n}.td_b",
    )
    exp_a_run = live_run(s.state, exp_a)
    s("run.started", exp_a_run, host="sprite-1", workspace="ws-aaa", pid=4321, stream="/tmp/exp_a.jsonl")
    s("run.ended", exp_a_run, outcome="ok", result="provisioned i-0aaa111 in vpc-99")
    s("run.ended", live_run(s.state, exp_ac), outcome="ok")
    s("run.ended", live_run(s.state, exp_b), outcome="ok", result="created unrelated-bucket-xyz")
    eff_ho = s("run.ended", live_run(s.state, prep), outcome="failed")

    ht_a = s.state[td_a].needs["handoff"]
    assert s.state[ht_a].lane == "lane-ops" and s.state[ht_a].needs["handoff_of"] == td_a
    assert "creators" not in s.state[ht_a].needs and "always_after" not in s.state[ht_a].needs
    assert "resources" not in s.state[ht_a].needs and hosts.teardown_creators(s.state, s.state[ht_a]) == ()
    start_eff = next(e for e in eff_ho if e.kind == "run.start" and e.data["about"] == ht_a)
    payload = json.loads(run.prompt(s.state, start_eff.data))
    ev = payload["projection"]["evidence"]
    assert len(ev) == 1
    row = ev[0]
    assert row["id"] == exp_a and row["run"] == exp_a_run and row["outcome"] == "ok"
    assert row["result"] == "provisioned i-0aaa111 in vpc-99"
    assert row["lane"] == "lane-a" and row["repo"] == "acme/infra"
    assert row["host"] == "sprite-1" and row["workspace"] == "ws-aaa" and row["pid"] == 4321
    assert "resources" not in row and "unrelated-bucket-xyz" not in json.dumps(payload)
    # Direct td_b evidence sees ONLY exp_b!
    td_b_ev = {r["id"]: r for r in run.projection(s.state, td_b)["evidence"]}
    assert set(td_b_ev) == {exp_b} and "resources" not in td_b_ev[exp_b]

    # Retained remote creator run (lost twice -> released=False) surfaces only latest attempt.
    s_ret = setup_lane_story()
    s_ret(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Retained remote creator evidence",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp", "prep"]},
            ],
        },
    )
    nr0 = s_ret.state.seq
    exp_r, prep_r, td_r = f"task-{nr0}.exp", f"task-{nr0}.prep", f"task-{nr0}.td"
    er0 = live_run(s_ret.state, exp_r)
    s_ret("run.started", er0, host="sprite-ret", workspace="ws-ret", stream="/tmp/ret.jsonl")
    s_ret("run.ended", er0, outcome="lost", result="heartbeat lost 1")
    er1 = live_run(s_ret.state, exp_r)
    s_ret("run.started", er1, host="sprite-ret", workspace="ws-ret", stream="/tmp/ret2.jsonl")
    s_ret("run.ended", er1, outcome="lost", result="heartbeat lost 2")
    s_ret("run.ended", live_run(s_ret.state, prep_r), outcome="failed")
    ht_r = s_ret.state[td_r].needs["handoff"]
    ev_r = hosts.dep_evidence(s_ret.state, s_ret.state[ht_r])
    assert (
        len(ev_r) == 1 and ev_r[0]["run"] == er1 and ev_r[0]["workspace"] == "ws-ret" and ev_r[0]["released"] is False
    )

    # Shared creators wait for ALL live creators to drain before handing off, and Gen 1 vs Gen 2 evidence stays scoped!
    s2 = setup_lane_story(caps=4, job_caps=4)
    s2("lane.asked", "lane-a", text="Gen scoped handoff")
    ask2 = f"ask-{s2.state.seq}"
    s2("run.ended", s2.state["lane-a"].run, outcome="ok")
    s2("decide", ask2, doc=ASKED)
    dec_e1 = f"dec-{s2.state.seq}"
    s2(
        "drive.started",
        ask2,
        drive={
            "deliverable": "Shared creators & gen-scoped evidence",
            "kinds": {
                "exp_k": {
                    "worker": "builder",
                    "criteria": [{"text": "Pass", "check": "c1"}],
                    "checks": [{"id": "c1", "command": "echo ok"}],
                    "max_rework": 1,
                }
            },
            "items": [
                {"id": "exp1", "kind": "exp_k", "brief": "Exp1", "after": [dec_e1], "teardown": "td"},
                {"id": "exp2", "worker": "builder", "brief": "Exp2", "teardown": "td"},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {"id": "busy", "worker": "builder", "brief": "Busy"},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp1", "exp2", "prep"]},
            ],
        },
    )
    n2 = s2.state.seq
    exp1, exp1_c, exp2, prep2, busy2, td2 = (
        f"task-{n2}.exp1",
        f"task-{n2}.exp1.check.c1",
        f"task-{n2}.exp2",
        f"task-{n2}.prep",
        f"task-{n2}.busy",
        f"task-{n2}.td",
    )
    s2("decision.answered", dec_e1, answer="Merge")
    r_e1_g1 = live_run(s2.state, exp1)
    s2("run.started", r_e1_g1, host="box-g1", workspace="ws-e1-g1", stream="/tmp/e1g1.jsonl")
    s2("run.ended", r_e1_g1, outcome="ok", result="vm-1-gen1")
    s2("run.ended", live_run(s2.state, exp1_c), outcome="ok")
    # Prep fails while exp2 is STILL RUNNING -> td2 waits on exp2, NO early handoff!
    s2("budget.configured", spend.BUDGET, **(spend.DEFAULT | {"caps": 1, "job_caps": 3}))
    s2("run.ended", live_run(s2.state, prep2), outcome="failed")
    assert s2.state[td2].open and s2.state[td2].wait == until(exp2) and "handoff" not in s2.state[td2].needs
    r_e2_g1 = live_run(s2.state, exp2)
    s2("run.started", r_e2_g1, host="box-g1", workspace="ws-e2-g1", stream="/tmp/e2g1.jsonl")
    s2("run.ended", r_e2_g1, outcome="ok", result="vm-2-gen1")
    ht1 = s2.state[td2].needs["handoff"]
    assert s2.state[ht1].open and not runs_for(s2.state, ht1)
    # Undo dec_e1 while ht1 is queued -> Gen 2 exp1 runs and fails with different workspace/result!
    s2("decision.undone", dec_e1)
    s2("budget.configured", spend.BUDGET, **(spend.DEFAULT | {"caps": 4, "job_caps": 4}))
    s2("decision.answered", dec_e1, answer="Hold")
    r_e1_g2 = live_run(s2.state, exp1)
    s2("run.started", r_e1_g2, host="box-g2", workspace="ws-e1-g2", stream="/tmp/e1g2.jsonl")
    s2("run.ended", r_e1_g2, outcome="failed", result="vm-1-gen2-crash")
    ht2 = s2.state[td2].needs["handoff"]
    assert ht2 != ht1
    # Gen 1 ht1 STILL sees Gen 1's ok run + ws-e1-g1 + exp2 (NEVER contaminated by Gen 2's failed run)!
    ev_g1 = {r["id"]: r for r in run.projection(s2.state, ht1)["evidence"]}
    assert set(ev_g1) == {exp1, exp2}
    assert ev_g1[exp1]["run"] == r_e1_g1 and ev_g1[exp1]["outcome"] == "ok" and ev_g1[exp1]["workspace"] == "ws-e1-g1"
    assert ev_g1[exp1]["result"] == "vm-1-gen1"
    # Gen 2 ht2 sees ONLY exp1's Gen 2 run — NEVER Gen 1's already-torn-down exp2!
    ev_g2 = {r["id"]: r for r in run.projection(s2.state, ht2)["evidence"]}
    assert set(ev_g2) == {exp1}
    assert (
        ev_g2[exp1]["run"] == r_e1_g2 and ev_g2[exp1]["outcome"] == "failed" and ev_g2[exp1]["workspace"] == "ws-e1-g2"
    )
    s2("run.ended", live_run(s2.state, ht1), outcome="ok")
    s2("run.ended", live_run(s2.state, ht2), outcome="ok")
    s2("run.ended", live_run(s2.state, busy2), outcome="ok")
    # Later creator rework via drive.revised MUST NOT reopen closed ht1 or ht2!
    s2("decision.undone", dec_e1)
    s2("decision.answered", dec_e1, answer="Merge")
    s2("run.ended", live_run(s2.state, exp1), outcome="ok", result="vm-1-gen3")
    s2("run.ended", live_run(s2.state, exp1_c), outcome="ok")
    ht3 = s2.state[td2].needs["handoff"]
    s2("run.ended", live_run(s2.state, ht3), outcome="ok")
    s2(
        "drive.revised",
        ask2,
        revise={
            "kinds": {
                "exp_k": {
                    "criteria": [{"text": "Pass", "check": "c1"}, {"text": "Second", "check": "c2"}],
                    "checks": [{"id": "c1", "command": "echo ok"}, {"id": "c2", "command": "echo fail"}],
                }
            }
        },
    )
    s2("run.ended", live_run(s2.state, f"{exp1}.check.c2"), outcome="failed", result="rework!")
    assert s2.state[exp1].open
    assert not s2.state[ht1].open and not s2.state[ht2].open and not s2.state[ht3].open
    assert dangling(s2.state) == [] and stalled(s2.state) == []


def test_successors_wait_on_verified_cleanup_and_reject_bare_handoff() -> None:
    # (a) Teardown with verification check + isolated review + rework + successor:
    # notification / bare handed_off NEVER unblocks successor; visible wait tracks ht.review through rework!
    s = setup_lane_story()
    s(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Verified cleanup handoff unblocks successor",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {
                    "id": "td",
                    "worker": "operator",
                    "brief": "Destroy box-9",
                    "after": ["exp", "prep"],
                    "criteria": [{"text": "Confirm box-9 terminated"}],
                    "checks": [{"id": "v1", "command": "echo verify"}],
                    "verify": True,
                    "max_rework": 1,
                },
                {"id": "post", "worker": "builder", "brief": "Post-cleanup report", "after": ["td"]},
            ],
        },
    )
    n = s.state.seq
    exp, prep, td, td_rev, post = (f"task-{n}.{k}" for k in ("exp", "prep", "td", "td.review", "post"))
    s("run.ended", live_run(s.state, exp), outcome="ok")
    eff_ho = s("run.ended", live_run(s.state, prep), outcome="failed")
    assert any(e.kind == "operator.tell" for e in eff_ho)
    ht = s.state[td].needs["handoff"]
    ht_chk, ht_rev = f"{ht}.check.v1", f"{ht}.review"
    assert not s.state[td].open and s.state[td].outcome == "handed_off"
    assert not s.state[td_rev].open and s.state[td_rev].outcome == "handed_off"
    assert s.state[post].open and s.state[post].wait == until(ht_rev) and not runs_for(s.state, post)
    assert hosts.blocked_by(s.state, s.state[post]) == {ht_rev: "blocked"}
    assert dangling(s.state) == [] and stalled(s.state) == []
    # ht ends ok -> check runs -> post STILL waits!
    s("run.ended", live_run(s.state, ht), outcome="ok", result="terminated box-9")
    assert live_run(s.state, ht_chk) and s.state[post].wait == until(ht_rev) and not runs_for(s.state, post)
    # Check fails round 0 -> ht reworks -> post STILL waits on ht_rev!
    s("run.ended", live_run(s.state, ht_chk), outcome="failed", result="still draining")
    assert s.state[ht].open and s.state[post].wait == until(ht_rev) and not runs_for(s.state, post)
    s("run.ended", live_run(s.state, ht), outcome="ok", result="box-9 confirmed gone")
    s("run.ended", live_run(s.state, ht_chk), outcome="ok", result="0 instances running")
    vi = drive.verifier_input(s.state, s.state[ht_rev])
    assert vi["artifact"] == "box-9 confirmed gone" and vi["checks"][0]["result"] == "0 instances running"
    assert s.state[post].wait == until(ht_rev) and not runs_for(s.state, post)
    verdict = {
        "passed": True,
        "summary": "box-9 verified terminated",
        "criteria": {"c1": {"passed": True, "evidence": "check returned 0 instances"}},
    }
    eff_ok = s("run.ended", live_run(s.state, ht_rev), outcome="ok", result=json.dumps(verdict))
    assert any(e.kind == "run.start" and e.data["about"] == post for e in eff_ok)
    post_ev = hosts.dep_evidence(s.state, s.state[post])
    assert post_ev[0]["id"] == ht_rev and post_ev[0]["outcome"] == "ok" and post_ev[0]["handoff_of"] == td_rev
    s("run.ended", live_run(s.state, post), outcome="ok")
    assert dangling(s.state) == [] and stalled(s.state) == []

    # (b) Cross-lane failed handoff + ask_activity visibility + bare handed_off / outcome="handoff" NEVER unblock!
    s_fail = setup_lane_story()
    s_fail("lane.configured", "lane-ops", channel="C2")
    s_fail(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Cross-lane failed handoff blocks successor",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {
                    "id": "td",
                    "worker": "operator",
                    "brief": "TD",
                    "after": ["exp", "prep"],
                    "needs": {"owner": "lane-ops"},
                    "criteria": [{"text": "Gone", "check": "v1"}],
                    "checks": [{"id": "v1", "command": "echo v"}],
                },
                {"id": "post", "worker": "builder", "brief": "Post", "after": ["td"]},
            ],
        },
    )
    nf = s_fail.state.seq
    expf, prepf, tdf, tdf_c, postf = (
        f"task-{nf}.exp",
        f"task-{nf}.prep",
        f"task-{nf}.td",
        f"task-{nf}.td.check.v1",
        f"task-{nf}.post",
    )
    s_fail("run.ended", live_run(s_fail.state, expf), outcome="ok")
    s_fail("run.ended", live_run(s_fail.state, prepf), outcome="failed")
    htf = s_fail.state[tdf].needs["handoff"]
    htf_c = f"{htf}.check.v1"
    assert s_fail.state[htf].lane == "lane-ops" and s_fail.state[postf].wait == until(htf_c)
    _, _, waits_a = pages.ask_activity(s_fail.state, s_fail.state[s_fail.state[postf].ask])
    assert any(htf_c in w for w in waits_a)
    if s_fail.state["lane-a"].run:
        s_fail("run.ended", s_fail.state["lane-a"].run, outcome="ok")
    eff_hf = s_fail("run.ended", live_run(s_fail.state, htf), outcome="failed", result="aws permission denied")
    assert not s_fail.state[htf_c].open and s_fail.state[htf_c].outcome == "failed"
    assert s_fail.state[postf].open and s_fail.state[postf].wait == OWNER and not runs_for(s_fail.state, postf)
    assert hosts.blocked_by(s_fail.state, s_fail.state[postf]) == {htf_c: "failed"}
    assert any(e.kind == "run.start" and e.data["role"] == "owner" and e.data["lane"] == "lane-a" for e in eff_hf)
    assert dangling(s_fail.state) == [] and stalled(s_fail.state) == []

    # Bare handed_off without handoff task OR outcome="handoff" acceptance NEVER satisfies dep_state!
    bare_td = replace(s_fail.state[tdf], needs={k: v for k, v in s_fail.state[tdf].needs.items() if k != "handoff"})
    bare_st = s_fail.state.put(bare_td)
    assert hosts.dep_state(bare_st, tdf_c) == "handed_off" and not hosts.runnable(bare_st, bare_st[postf])
    acc_st = s_fail.state.put(replace(s_fail.state[htf_c], outcome="handoff"))
    assert hosts.dep_state(acc_st, tdf_c) == "handoff" and not hosts.runnable(acc_st, acc_st[postf])

    # (c) Plain-text review verdict rejects ht.review and blocks post!
    s_rej = setup_lane_story()
    s_rej(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Rejected handoff review blocks successor",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {
                    "id": "td",
                    "worker": "operator",
                    "brief": "TD",
                    "after": ["exp", "prep"],
                    "criteria": [{"text": "VM gone"}],
                    "verify": True,
                    "max_rework": 0,
                },
                {"id": "post", "worker": "builder", "brief": "Post", "after": ["td"]},
            ],
        },
    )
    nj = s_rej.state.seq
    expj, prepj, tdj, postj = (f"task-{nj}.{k}" for k in ("exp", "prep", "td", "post"))
    s_rej("run.ended", live_run(s_rej.state, expj), outcome="ok")
    s_rej("run.ended", live_run(s_rej.state, prepj), outcome="failed")
    htj = s_rej.state[tdj].needs["handoff"]
    htj_rev = f"{htj}.review"
    s_rej("run.ended", live_run(s_rej.state, htj), outcome="ok", result="looks good")
    s_rej("run.ended", live_run(s_rej.state, htj_rev), outcome="ok", result="plain text without verdict block")
    assert not s_rej.state[htj_rev].open and s_rej.state[htj_rev].outcome == "rejected"
    assert s_rej.state[postj].open and s_rej.state[postj].wait == OWNER and not runs_for(s_rej.state, postj)
    assert hosts.blocked_by(s_rej.state, s_rej.state[postj]) == {htj_rev: "rejected"}
    assert dangling(s_rej.state) == [] and stalled(s_rej.state) == []

    # (d) Cross-lane verified handoff success + nested teardown (td-outer always_after td-inner)!
    s_xl = setup_lane_story()
    s_xl("lane.configured", "lane-ops", channel="C2")
    s_xl(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Cross-lane success + nested teardown",
            "items": [
                {"id": "outer", "worker": "builder", "brief": "Outer cluster", "teardown": "td-outer"},
                {"id": "inner", "worker": "builder", "brief": "Inner node", "after": ["outer"], "teardown": "td-inner"},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {
                    "id": "td-inner",
                    "worker": "operator",
                    "brief": "TD inner",
                    "after": ["inner", "prep"],
                    "needs": {"owner": "lane-ops"},
                },
                {"id": "post", "worker": "builder", "brief": "Post inner", "after": ["td-inner"]},
                {"id": "td-outer", "worker": "operator", "brief": "TD outer", "after": ["td-inner"]},
            ],
        },
    )
    nx = s_xl.state.seq
    outer, inner, prepx, td_in, postx, td_out = (
        f"task-{nx}.{k}" for k in ("outer", "inner", "prep", "td-inner", "post", "td-outer")
    )
    s_xl("run.ended", live_run(s_xl.state, outer), outcome="ok")
    s_xl("run.ended", live_run(s_xl.state, inner), outcome="ok")
    s_xl("run.ended", live_run(s_xl.state, prepx), outcome="failed")
    ht_in = s_xl.state[td_in].needs["handoff"]
    assert s_xl.state[ht_in].lane == "lane-ops"
    assert s_xl.state[postx].wait == until(ht_in) and not runs_for(s_xl.state, postx)
    assert s_xl.state[td_out].wait == until(ht_in) and not runs_for(s_xl.state, td_out)
    assert dangling(s_xl.state) == [] and stalled(s_xl.state) == []
    eff_okx = s_xl("run.ended", live_run(s_xl.state, ht_in), outcome="ok", result="node-1 gone")
    assert any(e.kind == "run.start" and e.data["about"] == postx for e in eff_okx)
    assert any(e.kind == "run.start" and e.data["about"] == td_out for e in eff_okx)
    s_xl("run.ended", live_run(s_xl.state, postx), outcome="ok")
    s_xl("run.ended", live_run(s_xl.state, td_out), outcome="ok")
    assert dangling(s_xl.state) == [] and stalled(s_xl.state) == []


@pytest.mark.anyio
async def test_restart_replay_rebuild_withdrawn_approval_and_saturated_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # (a) Withdrawn approval BEFORE handoff survives Daemon restart, replay, and rebuild with NO implicit grant.
    monkeypatch.setattr(run, "SENT", {})
    db = tmp_path / "withdrawn-restart.db"
    ev_log, st = Log(db), State()
    st, _ = ev_log.append(st, 1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 3, "job_caps": 3})
    st, _ = ev_log.append(st, 2.0, "lane.configured", "lane-a", {"channel": "C1"})
    st, _ = ev_log.append(st, 3.0, "lane.asked", "lane-a", {"text": "Restart withdrawn gate"})
    ask = f"ask-{st.seq}"
    st, _ = ev_log.append(st, 4.0, "run.ended", st["lane-a"].run, {"outcome": "ok"})
    st, _ = ev_log.append(st, 5.0, "decide", ask, {"doc": ASKED})
    dec_td = f"dec-{st.seq}"
    st, _ = ev_log.append(
        st,
        6.0,
        "drive.started",
        ask,
        {
            "drive": {
                "deliverable": "No implicit grant at restart",
                "items": [
                    {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                    {"id": "busy", "worker": "builder", "brief": "Busy"},
                    {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp", dec_td]},
                    {"id": "post", "worker": "builder", "brief": "Post", "after": ["td"]},
                ],
            }
        },
    )
    n = st.seq
    exp, busy, td, post = (f"task-{n}.{k}" for k in ("exp", "busy", "td", "post"))
    busy_run = live_run(st, busy)
    st, _ = ev_log.append(st, 7.0, "run.ended", live_run(st, exp), {"outcome": "ok", "result": "launched box-r"})
    st, out = ev_log.append(
        st,
        8.0,
        "say",
        ask,
        {"doc": {"blocks": [{"kind": "text", "text": "Withdraw."}]}, "withdraws": dec_td},
    )
    assert st[td].open and st[td].wait == OWNER and st[post].wait == until(td)
    assert st[td].needs["cleanup_obligation"]["status"] == "approval_required"
    assert sum(1 for _, e in out if e.kind == "operator.tell") == 1
    assert not any(e.kind == "run.start" and e.data["role"] == "operator" for _, e in out)
    ev_log.db.execute("delete from outbox")
    ev_log.db.close()

    starts: list[str] = []
    tells: list[dict[str, Any]] = []

    async def cap_start(id: str, effect: Effect, s: State) -> Outcome:
        starts.append(effect.data["about"])
        return "run.started", effect.data["run"], {"host": "sim", "stream": f"/s/{id}.jsonl"}

    async def cap_tell(id: str, effect: Effect, s: State) -> Outcome | None:
        tells.append(dict(effect.data))
        return None

    async def noop(id: str, effect: Effect, s: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.check run.follow host.release title publish judge rewrite".split(), noop) | {
        "run.start": cap_start,
        "operator.tell": cap_tell,
    }
    d = Daemon(Log(db), execs, now=lambda: 20.0)
    try:
        d.started()
        d.resume()
        await asyncio.sleep(0.05)
        d.submit("run.ended", busy_run, {"outcome": "ok"})
        await asyncio.sleep(0.05)
        assert td not in starts and not any(a.startswith(f"{td}.handoff") for a in starts) and post not in starts
        assert tells == []
        assert d.state[td].open and d.state[td].needs["cleanup_obligation"]["status"] == "approval_required"
        assert dangling(d.state) == [] and stalled(d.state) == []
        # Explicit reapproval after restart via drive.revised executes td once, then post!
        d.submit("decide", ask, {"doc": ASKED})
        dec_new = f"dec-{d.state.seq}"
        d.submit("drive.revised", ask, {"revise": {"items": [{"id": "td", "after": ["exp", dec_new]}]}})
        d.submit("decision.answered", dec_new, {"answer": "Merge"})
        await asyncio.sleep(0.05)
        assert td in starts and post not in starts
        d.submit("run.ended", live_run(d.state, td), {"outcome": "ok", "result": "cleaned box-r"})
        await asyncio.sleep(0.05)
        assert post in starts
        d.submit("run.ended", live_run(d.state, post), {"outcome": "ok"})
        assert not d.state[td].open and not d.state[post].open and len(runs_for(d.state, td)) == 1
        assert dangling(d.state) == [] and stalled(d.state) == []
        live_state = d.state
    finally:
        for t in list(d.running):
            t.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()

    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        assert Log(db).replay() == live_state
    assert Log(db).replay(rebuild=True) == live_state

    # (b) Withdrawn approval AFTER handoff survives Daemon restart, replay, and rebuild with NO implicit grant!
    monkeypatch.setattr(run, "SENT", {})
    db_ho = tmp_path / "withdrawn-after-handoff.db"
    ev_log, st = Log(db_ho), State()
    st, _ = ev_log.append(st, 1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 3, "job_caps": 3})
    st, _ = ev_log.append(st, 2.0, "lane.configured", "lane-a", {"channel": "C1"})
    st, _ = ev_log.append(st, 3.0, "lane.asked", "lane-a", {"text": "Restart withdrawn handoff"})
    ask_h = f"ask-{st.seq}"
    st, _ = ev_log.append(st, 4.0, "run.ended", st["lane-a"].run, {"outcome": "ok"})
    st, _ = ev_log.append(st, 5.0, "decide", ask_h, {"doc": ASKED})
    dec_h = f"dec-{st.seq}"
    st, _ = ev_log.append(
        st,
        6.0,
        "drive.started",
        ask_h,
        {
            "drive": {
                "deliverable": "Withdrawn handoff survives restart",
                "items": [
                    {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                    {"id": "prep", "worker": "builder", "brief": "Prep"},
                    {"id": "busy", "worker": "builder", "brief": "Busy"},
                    {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp", "prep", dec_h]},
                    {"id": "post", "worker": "builder", "brief": "Post", "after": ["td"]},
                ],
            }
        },
    )
    nh = st.seq
    exph, preph, busyh, tdh, posth = (f"task-{nh}.{k}" for k in ("exp", "prep", "busy", "td", "post"))
    st, _ = ev_log.append(st, 7.0, "decision.answered", dec_h, {"answer": "Merge"})
    st, _ = ev_log.append(st, 8.0, "run.ended", live_run(st, exph), {"outcome": "ok"})
    st, _ = ev_log.append(st, 9.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 1, "job_caps": 1})
    st, _ = ev_log.append(st, 10.0, "run.ended", live_run(st, preph), {"outcome": "failed"})
    hth = st[tdh].needs["handoff"]
    busyh_run = live_run(st, busyh)
    st, _ = ev_log.append(st, 11.0, "decision.undone", dec_h, {})
    st, out_h = ev_log.append(
        st,
        12.0,
        "say",
        ask_h,
        {"doc": {"blocks": [{"kind": "text", "text": "Withdraw handoff gate."}]}, "withdraws": dec_h},
    )
    assert st[hth].open and st[hth].wait == OWNER and st[posth].wait == until(hth)
    assert st[hth].needs["cleanup_obligation"]["withdrawn"] == [dec_h]
    assert sum(1 for _, e in out_h if e.kind == "operator.tell") == 1
    ev_log.db.execute("delete from outbox")
    ev_log.db.close()

    starts.clear()
    tells.clear()
    d_ho = Daemon(Log(db_ho), execs, now=lambda: 20.0)
    try:
        d_ho.started()
        d_ho.resume()
        await asyncio.sleep(0.05)
        d_ho.submit("run.ended", busyh_run, {"outcome": "ok"})
        await asyncio.sleep(0.05)
        assert starts == [] and tells == []
        assert d_ho.state[hth].open and d_ho.state[hth].needs["cleanup_obligation"]["status"] == "approval_required"
        d_ho.submit("decide", ask_h, {"doc": ASKED})
        dec_h2 = f"dec-{d_ho.state.seq}"
        d_ho.submit("task.updated", hth, {"after": [dec_h2]})
        d_ho.submit("decision.answered", dec_h2, {"answer": "Merge"})
        await asyncio.sleep(0.05)
        assert starts == [hth]
        d_ho.submit("run.ended", live_run(d_ho.state, hth), {"outcome": "ok"})
        await asyncio.sleep(0.05)
        assert starts == [hth, posth]
        d_ho.submit("run.ended", live_run(d_ho.state, posth), {"outcome": "ok"})
        assert dangling(d_ho.state) == [] and stalled(d_ho.state) == []
        live_ho = d_ho.state
    finally:
        for t in list(d_ho.running):
            t.cancel()
        if d_ho.running:
            await asyncio.gather(*list(d_ho.running), return_exceptions=True)
        if d_ho.timer:
            d_ho.timer.cancel()
        d_ho.log.db.close()

    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        assert Log(db_ho).replay() == live_ho
    assert Log(db_ho).replay(rebuild=True) == live_ho

    # (c) Saturated pool + restart + replay/rebuild with td -> ht (+ check) -> post!
    monkeypatch.setattr(run, "SENT", {})
    db_sat = tmp_path / "successor-handoff.db"
    ev_log, st = Log(db_sat), State()
    st, _ = ev_log.append(st, 1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 3, "job_caps": 3})
    st, _ = ev_log.append(st, 2.0, "lane.configured", "lane-a", {"channel": "C1"})
    st, _ = ev_log.append(
        st,
        3.0,
        "drive.started",
        "lane-a",
        {
            "drive": {
                "deliverable": "Saturated successor handoff replay",
                "items": [
                    {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                    {"id": "prep", "worker": "builder", "brief": "Prep"},
                    {"id": "busy", "worker": "builder", "brief": "Busy"},
                    {
                        "id": "td",
                        "worker": "operator",
                        "brief": "TD",
                        "after": ["exp", "prep"],
                        "criteria": [{"text": "Gone", "check": "v1"}],
                        "checks": [{"id": "v1", "command": "echo ok"}],
                    },
                    {"id": "post", "worker": "builder", "brief": "Post", "after": ["td"]},
                ],
            }
        },
    )
    nr = st.seq
    expr, prepr, busyr, tdr, postr = (f"task-{nr}.{k}" for k in ("exp", "prep", "busy", "td", "post"))
    st, _ = ev_log.append(st, 4.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 1, "job_caps": 1})
    st, _ = ev_log.append(st, 5.0, "run.ended", live_run(st, expr), {"outcome": "ok"})
    st, _ = ev_log.append(st, 6.0, "run.ended", live_run(st, prepr), {"outcome": "failed"})
    busy_r = live_run(st, busyr)
    htr = st[tdr].needs["handoff"]
    htr_chk = f"{htr}.check.v1"
    assert st[htr].wait == until(busy_r) and st[htr_chk].wait == until(htr) and st[postr].wait == until(htr_chk)
    assert dangling(st) == [] and stalled(st) == []
    ev_log.db.execute("delete from outbox")
    ev_log.db.close()

    starts.clear()
    d_sat = Daemon(Log(db_sat), execs, now=lambda: 20.0)
    try:
        d_sat.started()
        d_sat.resume()
        await asyncio.sleep(0.05)
        assert starts == []
        d_sat.submit("run.ended", busy_r, {"outcome": "ok"})
        await asyncio.sleep(0.05)
        assert starts == [htr]
        d_sat.submit("run.ended", live_run(d_sat.state, htr), {"outcome": "ok"})
        await asyncio.sleep(0.05)
        assert starts == [htr, htr_chk] and postr not in starts
        d_sat.submit("run.ended", live_run(d_sat.state, htr_chk), {"outcome": "ok"})
        await asyncio.sleep(0.05)
        assert starts == [htr, htr_chk, postr]
        d_sat.submit("run.ended", live_run(d_sat.state, postr), {"outcome": "ok"})
        assert not d_sat.state[postr].open and d_sat.state[postr].outcome == "ok"
        assert dangling(d_sat.state) == [] and stalled(d_sat.state) == []
        live_sat = d_sat.state
    finally:
        for t in list(d_sat.running):
            t.cancel()
        if d_sat.running:
            await asyncio.gather(*list(d_sat.running), return_exceptions=True)
        if d_sat.timer:
            d_sat.timer.cancel()
        d_sat.log.db.close()

    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        assert Log(db_sat).replay() == live_sat
    assert Log(db_sat).replay(rebuild=True) == live_sat


def test_schedule_shares_ancestor_scan_across_cleanups(monkeypatch: pytest.MonkeyPatch) -> None:
    s = setup_lane_story(caps=10, job_caps=10)
    s("lane.asked", "lane-a", text="Shared scan")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s("decide", ask, doc=ASKED)
    dec_root = f"dec-{s.state.seq}"
    items: list[dict[str, Any]] = [
        {"id": "r0", "worker": "builder", "brief": "R0", "after": [dec_root]},
        {"id": "r1", "worker": "builder", "brief": "R1", "after": ["r0"]},
        {"id": "r2", "worker": "builder", "brief": "R2", "after": ["r1"]},
        {"id": "r3", "worker": "builder", "brief": "R3", "after": ["r2"]},
    ]
    for i in range(6):
        items.append({"id": f"exp{i}", "worker": "builder", "brief": f"Exp {i}", "teardown": f"td{i}"})
        items.append({"id": f"td{i}", "worker": "operator", "brief": f"TD {i}", "after": [f"exp{i}", "r3"]})
    s("drive.started", ask, drive={"deliverable": "Shared ancestor scan", "items": items})
    n = s.state.seq
    for i in range(6):
        s("run.ended", live_run(s.state, f"task-{n}.exp{i}"), outcome="ok")

    failed_evals: list[str] = []
    dec_evals: list[str] = []
    orig_failed = hosts.Scan._failed
    orig_decs = hosts.Scan._decs

    def counted_failed(self: hosts.Scan, task: Any, stack: frozenset[str]) -> tuple[bool, bool]:
        if task.id not in self._fail:
            failed_evals.append(task.id)
        return orig_failed(self, task, stack)

    def counted_decs(self: hosts.Scan, node_id: str, stack: frozenset[str]) -> tuple[frozenset[str], bool]:
        if node_id not in self._dec:
            dec_evals.append(node_id)
        return orig_decs(self, node_id, stack)

    monkeypatch.setattr(hosts.Scan, "_failed", counted_failed)
    monkeypatch.setattr(hosts.Scan, "_decs", counted_decs)
    ev = reduce.Event(s.state.seq + 1, s.at + 1.0, "noop", "lane-a", {})
    st_after, _ = reduce.schedule(s.state, ev)

    for rid in (f"task-{n}.r0", f"task-{n}.r1", f"task-{n}.r2", f"task-{n}.r3"):
        assert failed_evals.count(rid) <= 1
        assert dec_evals.count(rid) <= 1

    sc = hosts.Scan(st_after)
    for t in st_after.of(reduce.Task):
        assert sc.blockers(t) == hosts.blockers(st_after, t)
        assert sc.failed_ancestor(t) == hosts.failed_ancestor(st_after, t)
        assert sc.dep_state(t.id) == hosts.dep_state(st_after, t.id)
        assert sc.terminal_dep(t.id) == hosts.terminal_dep(st_after, t.id)


def test_fenced_started_teardown_reapprovable_without_dropping_always_after() -> None:
    s = setup_lane_story()
    s("lane.asked", "lane-a", text="Fenced running td reapprove")
    ask = f"ask-{s.state.seq}"
    s("run.ended", s.state["lane-a"].run, outcome="ok")
    s("decide", ask, doc=ASKED)
    dec = f"dec-{s.state.seq}"
    s(
        "drive.started",
        ask,
        drive={
            "deliverable": "Fenced started td reapproval",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["exp", dec]},
            ],
        },
    )
    n = s.state.seq
    exp, td = f"task-{n}.exp", f"task-{n}.td"
    s("decision.answered", dec, answer="Merge")
    s("run.ended", live_run(s.state, exp), outcome="ok")
    td_run = live_run(s.state, td)
    eff_u = s("decision.undone", dec)
    assert Effect("run.stop", {"run": td_run}) in eff_u
    s("say", ask, doc={"blocks": [{"kind": "text", "text": "Withdraw."}]}, withdraws=dec)
    eff_end = s("run.ended", td_run, outcome="stopped", result="stopped")
    assert s.state[td].open and s.state[td].needs["cleanup_obligation"]["withdrawn"] == [dec]
    assert sum(1 for e in eff_end if e.kind == "operator.tell") == 1
    s("decide", ask, doc=ASKED)
    dec_re = f"dec-{s.state.seq}"
    # Dropping always_after is refused, while keeping exp + fresh dec_re is allowed!
    assert "teardown dependency" in (reduce.RULES["task.updated"](s.state.subjects, td, {"after": [dec_re]}) or "")
    assert reduce.RULES["task.updated"](s.state.subjects, td, {"after": [exp, dec_re]}) is None
    s("task.updated", td, after=[exp, dec_re])
    assert "cleanup_obligation" not in s.state[td].needs and s.state[td].wait == until(dec_re)
    eff_go = s("decision.answered", dec_re, answer="Merge")
    assert any(e.kind == "run.start" and e.data["about"] == td for e in eff_go)
    s("run.ended", live_run(s.state, td), outcome="ok")
    assert not s.state[td].open and dangling(s.state) == [] and stalled(s.state) == []


@pytest.mark.parametrize("seed", range(30))
def test_property_gated_teardown_permission_and_handoff(seed: int) -> None:
    rng = Random(seed)
    story = setup_lane_story(caps=rng.choice([1, 2, 4]), job_caps=3)
    story("lane.asked", "lane-a", text=f"Prop {seed}")
    ask_id = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decide", ask_id, doc=ASKED)
    dec_mid = f"dec-{story.state.seq}"
    story("decide", ask_id, doc=ASKED)
    dec_td = f"dec-{story.state.seq}"
    story(
        "drive.started",
        ask_id,
        drive={
            "deliverable": f"Property teardown {seed}",
            "items": [
                {"id": "exp", "worker": "builder", "brief": "Exp", "teardown": "td"},
                {"id": "mid", "worker": "builder", "brief": "Mid", "after": ["exp", dec_mid]},
                {"id": "prep", "worker": "builder", "brief": "Prep"},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["mid", "prep", dec_td]},
                {"id": "post", "worker": "builder", "brief": "Post", "after": ["td"]},
            ],
        },
    )
    n = story.state.seq
    prep, td, post = f"task-{n}.prep", f"task-{n}.td", f"task-{n}.post"

    for step_i in range(25):
        choices: list[tuple[str, str, dict[str, Any]]] = []
        for did in (dec_mid, dec_td):
            d = story.state[did]
            if d.open:
                choices.append(("decision.answered", did, {"answer": "Merge"}))
                if did == dec_td:
                    choices.append(
                        ("say", ask_id, {"doc": {"blocks": [{"kind": "text", "text": "W"}]}, "withdraws": did})
                    )
            elif d.answer is not None and d.closed is None:
                # Only undo dec_td while cleanup is still open (lifetime/Undo of closed td is separate work).
                if (
                    did == dec_mid
                    or story.state[td].open
                    or ((hid := story.state[td].needs.get("handoff")) and story.state[hid].open)
                ):
                    choices.append(("decision.undone", did, {}))
        for r in story.state.live(Run):
            if r.held is None and r.role != "judge":
                if r.about == prep:
                    choices.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "failed"])}))
                else:
                    choices.append(("run.ended", r.id, {"outcome": "ok"}))
        if not choices:
            break
        k, subj, data = rng.choice(choices)
        story(k, subj, **data)
        assert dangling(story.state) == [], (seed, step_i, k, subj)
        assert stalled(story.state) == [], (seed, step_i, k, subj)
        if story.state[dec_td].closed is not None:
            assert not any(
                (r.about == td or r.about.startswith(f"{td}.handoff"))
                and r.open
                and not hosts.run_fenced(story.state, r)
                for r in story.state.live(Run)
            )
        if not story.state[prep].open and story.state[prep].outcome != "ok":
            assert not any(
                r.about == td and r.open and not hosts.run_fenced(story.state, r) for r in story.state.live(Run)
            )

    # Drain remaining open decisions and live runs.
    for did in (dec_mid, dec_td):
        if story.state[did].open:
            story("decision.answered", did, answer="Merge")
    for _ in range(30):
        live = [r for r in story.state.live(Run) if r.held is None]
        if not live:
            break
        story("run.ended", live[0].id, outcome="ok")
        assert dangling(story.state) == [] and stalled(story.state) == []

    # If dec_td was withdrawn while cleanup was still open, cleanup holds a durable obligation and reapproves cleanly!
    if story.state[dec_td].closed is not None:
        holder_id = story.state[td].needs.get("handoff") if not story.state[td].open else td
        if holder_id and (holder := story.state[holder_id]).open:
            assert holder.wait == OWNER and holder.needs["cleanup_obligation"]["status"] == "approval_required"
            assert story.state[post].open and story.state[post].wait == until(holder_id)
            story("decide", ask_id, doc=ASKED)
            dec_re = f"dec-{story.state.seq}"
            new_after = [dec_re if d == dec_td else d for d in holder.after]
            story("task.updated", holder_id, after=new_after)
            story("decision.answered", dec_re, answer="Merge")
            for _ in range(30):
                live = [r for r in story.state.live(Run) if r.held is None]
                if not live:
                    break
                story("run.ended", live[0].id, outcome="ok")
                assert dangling(story.state) == [] and stalled(story.state) == []
    assert not story.state[td].open and not story.state[post].open and story.state[post].outcome == "ok"
