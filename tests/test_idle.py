from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import pages, reduce, run, spend
from cc_unichat.changes import Approval, Change
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import BOX, JOB
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Lane, Run, State, Task, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT, Raise
from tests.cases import QUESTION
from tests.test_reduce import SAID, Story
from tests.test_run import judge, publish, react, settle, title


def open_ask_story(**budget_over: Any) -> tuple[Story, str]:
    story = Story()
    story("budget.configured", BUDGET, **(DEFAULT | budget_over))
    story("lane.configured", "lane-proj", channel="C1")
    story("lane.asked", "lane-proj", text="Finish project work", deliverable="Complete DAG")
    ask_id = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-proj"].run, outcome="ok")
    assert story.state["lane-proj"].run is None
    return story, ask_id


def owner_starts(effects: list[Effect]) -> list[Effect]:
    return [e for e in effects if e.kind == "run.start" and e.data["role"] == "owner"]


def test_failed_transitive_ancestor_wakes_coordinator_once_with_items_and_blockers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert not hasattr(pages, "Idle")
    assert not hasattr(pages, "ask_activity")
    assert not hasattr(pages, "idle_entries")

    story, ask_id = open_ask_story(caps=4, job_caps=10)
    story("task", ask_id, brief="step A", role="research")
    ta = f"task-{story.state.seq}"
    story("task", ask_id, brief="step B", role="research", after=[ta])
    tb = f"task-{story.state.seq}"
    story("task", ask_id, brief="step C", role="research", after=[tb])
    tc = f"task-{story.state.seq}"

    # Stopping A strands B (direct) and C (transitive ancestor A); stop_task itself would not wake because B/C are open.
    eff_stop = story("task.stopped", ta, why="bad premise")
    assert not any(e.kind in ("operator.tell", "publish") for e in eff_stop)
    assert not list(story.state.of(Raise))
    [wake] = owner_starts(eff_stop)
    expected_items = [
        {"task": tb, "blocked_by": {ta: "stopped"}},
        {"task": tc, "blocked_by": {tb: "blocked"}, "failed_ancestors": {ta: "stopped"}},
    ]
    assert wake.data["about"] == "lane-proj"
    assert wake.data["stranded"] == [{"ask": ask_id, "items": expected_items}]
    assert "Idle asks" not in spend.live(story.state, 100.0)
    assert f"blocked by {ta} (stopped)" in spend.live(story.state, 100.0)

    # Both cold and warm-resumed coordinator prompts carry the stranded items and blockers.
    monkeypatch.setattr(run, "HOME", tmp_path)
    db = Log(tmp_path / "log.db")
    db.db.close()
    cold_body = json.loads(run.prompt(story.state, wake.data, resumed=False))
    resumed_body = json.loads(run.prompt(story.state, wake.data, resumed=True, changed={}))
    assert cold_body["stranded"] == [{"ask": ask_id, "items": expected_items}]
    assert resumed_body["stranded"] == [{"ask": ask_id, "items": expected_items}]

    # Ending coordinator turn without fixing B/C does NOT spin again (dedup).
    eff_done = story("run.ended", wake.data["run"], outcome="ok")
    assert owner_starts(eff_done) == []
    assert story.state["lane-proj"].run is None
    assert dangling(story.state) == [] and stalled(story.state) == []

    # Failed run: A fails -> complete_task wakes run-1 -> run-1 ends unfixed -> stranded wakes run-2 once -> no run-3.
    s2, ask2 = open_ask_story(caps=4)
    s2("task", ask2, brief="up", role="research")
    u_id, u_run = f"task-{s2.state.seq}", f"run-{s2.state.seq}"
    s2("task", ask2, brief="mid", role="research", after=[u_id])
    m_id = f"task-{s2.state.seq}"
    s2("task", ask2, brief="leaf", role="research", after=[m_id])
    l_id = f"task-{s2.state.seq}"
    eff_fail = s2("run.ended", u_run, outcome="failed", result="check failed")
    [w1] = owner_starts(eff_fail)
    assert "stranded" not in w1.data
    eff_end1 = s2("run.ended", w1.data["run"], outcome="ok")
    [w2] = owner_starts(eff_end1)
    assert w2.data["stranded"] == [
        {
            "ask": ask2,
            "items": [
                {"task": m_id, "blocked_by": {u_id: "failed"}},
                {"task": l_id, "blocked_by": {m_id: "blocked"}, "failed_ancestors": {u_id: "failed"}},
            ],
        }
    ]
    eff_end2 = s2("run.ended", w2.data["run"], outcome="ok")
    assert owner_starts(eff_end2) == []
    assert s2.state["lane-proj"].run is None
    assert dangling(s2.state) == [] and stalled(s2.state) == []


def test_ordinary_queue_behind_capacity_does_not_wake_coordinator() -> None:
    # 1. Lane agent cap: task-0 running, task-1 queued behind cap, task-2/3 waiting on task-1, plus cross-ask dep.
    story, ask1 = open_ask_story(caps=1, job_caps=1)
    story("lane.asked", "lane-proj", text="Second ask")
    ask2 = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-proj"].run, outcome="ok")

    story("task", ask1, brief="slot holder", role="research")
    t0 = f"task-{story.state.seq}"
    story("task", ask1, brief="queued root", role="research")
    t1 = f"task-{story.state.seq}"
    story("task", ask1, brief="queued child", role="research", after=[t1])
    t2 = f"task-{story.state.seq}"
    story("task", ask2, brief="cross-ask waiting on queued root", role="research", after=[t1])
    t_cross = f"task-{story.state.seq}"

    assert not any(r.about == t1 for r in story.state.live(Run))
    assert story.state["lane-proj"].run is None
    assert reduce.stranded(story.state, story.state[ask1]) == []
    assert reduce.stranded(story.state, story.state[ask2]) == []
    assert t0 and t2 and t_cross

    # 2. Shared job cap: job-0 running, job-1 queued behind job_caps=1, downstream waiting on job-1.
    eff_j0 = story("task", ask2, brief="job 0", role=JOB, needs={"command": "echo 0", "host": BOX})
    assert any(e.kind == "run.start" for e in eff_j0)
    story("task", ask2, brief="job 1", role=JOB, needs={"command": "echo 1", "host": BOX})
    j1 = f"task-{story.state.seq}"
    story("task", ask2, brief="after job 1", role="research", after=[j1])
    assert story.state["lane-proj"].run is None
    assert reduce.stranded(story.state, story.state[ask2]) == []

    # 3. Drive pool_limit: item queued behind drive limit=1 with downstream item is NOT stranded.
    s_drv, ask_d = open_ask_story(caps=4, job_caps=4)
    eff_d = s_drv(
        "drive.started",
        ask_d,
        drive={
            "deliverable": "Two items with pool limit 1",
            "limits": {"workers": 1},
            "items": [
                {"id": "a", "worker": "research", "brief": "first"},
                {"id": "b", "worker": "research", "brief": "second"},
                {"id": "c", "worker": "research", "brief": "after second", "after": ["b"]},
            ],
        },
    )
    assert owner_starts(eff_d) == []
    assert s_drv.state["lane-proj"].run is None
    assert reduce.stranded(s_drv.state, s_drv.state[ask_d]) == []
    assert dangling(s_drv.state) == [] and stalled(s_drv.state) == []

    # 4. Task held on spend ceiling or local cap is still runnable (ordinary wait), not stranded.
    s_held = State().put(
        Lane(id="lane-h", wait=OWNER, channel="C1"),
        Ask(id="ask-h", wait=until("task-h1", "task-h2"), words="Run", source="ask-h", lane="lane-h"),
        Task(id="task-h1", wait=until("run-h1"), ask="ask-h", lane="lane-h", brief="held task"),
        Task(id="task-h2", wait=until("task-h1"), ask="ask-h", lane="lane-h", brief="after held", after=("task-h1",)),
        Run(id="run-h1", wait=until(BUDGET), role="builder", about="task-h1", lane="lane-h", held={"run": "run-h1"}),
    )
    assert reduce.stranded(s_held, s_held["ask-h"]) == []


def test_preserves_spending_decisions_timers_running_work_pending_turns_and_stopped_lanes() -> None:
    # 1. Spending enforcement: stranded wake is held on BUDGET, emits ONE Raise card, and releases on raise.
    s_sp, ask_sp = open_ask_story(ceilings={"0": 100.0, "1": 100.0, "2": 1.0}, caps=4)
    s_sp("task", ask_sp, brief="burn budget", role="research")
    t_burn, r_burn = f"task-{s_sp.state.seq}", f"run-{s_sp.state.seq}"
    s_sp("task", ask_sp, brief="victim", role="research")
    t_vic = f"task-{s_sp.state.seq}"
    s_sp("task", ask_sp, brief="after victim", role="research", after=[t_vic])
    t_after = f"task-{s_sp.state.seq}"
    s_sp("run.ended", r_burn, outcome="ok", dollars=1.5)
    # Coordinator wake from t_burn is held on spend; raise card already opened.
    held_turn = s_sp.state["lane-proj"].run
    assert held_turn is not None and s_sp.state[held_turn].held is not None
    assert len(list(s_sp.state.of(Raise))) == 1
    # Stopping t_vic while coordinator turn is already pending/held does NOT start a second run or duplicate Raise card.
    eff_v = s_sp("task.stopped", t_vic, why="halt")
    assert owner_starts(eff_v) == []
    assert len(list(s_sp.state.of(Raise))) == 1

    # Fresh spend-ceiling scenario where coordinator is NOT running when ask becomes stranded.
    s_sp2, ask_sp2 = open_ask_story(ceilings={"0": 100.0, "1": 100.0, "2": 1.0}, caps=4)
    s_sp2("task", ask_sp2, brief="up", role="research")
    t_u = f"task-{s_sp2.state.seq}"
    s_sp2("task", ask_sp2, brief="down", role="research", after=[t_u])
    t_d = f"task-{s_sp2.state.seq}"
    # Burn ceiling cleanly via an already-finished run in state.
    s_sp2.state = s_sp2.state.put(
        Run(id="run-999", wait=None, role="research", about="task-0", lane="lane-proj", dollars=1.5, finished=s_sp2.at)
    )
    eff_held = s_sp2("task.stopped", t_u, why="stop over ceiling")
    assert owner_starts(eff_held) == []
    held_id = s_sp2.state["lane-proj"].run
    assert held_id is not None and s_sp2.state[held_id].held is not None
    assert s_sp2.state[held_id].wait == until(BUDGET)
    assert s_sp2.state[held_id].held["stranded"] == [
        {"ask": ask_sp2, "items": [{"task": t_d, "blocked_by": {t_u: "stopped"}}]}
    ]
    raises = list(s_sp2.state.of(Raise))
    assert len(raises) == 1
    # Unrelated event does not duplicate Raise card or wake again.
    s_sp2("lane.configured", "lane-proj", channel="C1")
    assert len(list(s_sp2.state.of(Raise))) == 1
    # Raising ceiling releases the held coordinator run with stranded payload intact.
    eff_rel = s_sp2("decision.answered", raises[0].id, answer=raises[0].label)
    [rel_wake] = owner_starts(eff_rel)
    assert rel_wake.data["run"] == held_id
    assert rel_wake.data["stranded"] == [{"ask": ask_sp2, "items": [{"task": t_d, "blocked_by": {t_u: "stopped"}}]}]
    # Ending that released coordinator turn (after reading inbox) does NOT spin a second wake!
    s_sp2("inbox.read", held_id, read=len(s_sp2.state[held_id].inbox))
    assert owner_starts(s_sp2("run.ended", held_id, outcome="ok")) == []

    # 2. Owner decision waits: open Decision on ask or via --after prevents stranded wake; withdrawing wakes once.
    s_dec, ask_dec = open_ask_story(caps=4)
    s_dec("decide", ask_dec, doc=QUESTION)
    dec_id = f"dec-{s_dec.state.seq}"
    s_dec("task", ask_dec, brief="gated", role="research", after=[dec_id])
    t_gated = f"task-{s_dec.state.seq}"
    assert s_dec.state["lane-proj"].run is None
    assert reduce.stranded(s_dec.state, s_dec.state[ask_dec]) == []
    # Also an unrelated failed dep while an owner Decision on the ask is open does NOT wake until decision is resolved.
    s_dec("task", ask_dec, brief="up", role="research")
    t_du = f"task-{s_dec.state.seq}"
    s_dec("task", ask_dec, brief="down", role="research", after=[t_du])
    assert owner_starts(s_dec("task.stopped", t_du, why="drop")) == []
    # Withdrawing a lane-level decision referenced via --after strands the task and wakes coordinator once!
    s_wd, ask_wd = open_ask_story(caps=4)
    s_wd("decide", "lane-proj", doc=QUESTION)
    dec_ln = f"dec-{s_wd.state.seq}"
    s_wd("task", ask_wd, brief="needs lane dec", role="research", after=[dec_ln])
    t_wd = f"task-{s_wd.state.seq}"
    assert s_wd.state["lane-proj"].run is None
    eff_wd = s_wd("say", ask_wd, doc=SAID, withdraws=dec_ln)
    # Publish post so Post open wait clears; check stranded wake fires once post is published.
    post_wd = f"post-{s_wd.state.seq}"
    eff_pub = s_wd("post.published", post_wd, ref="https://acme.slack.com/archives/C1/p1")
    wakes_wd = owner_starts([*eff_wd, *eff_pub])
    assert len(wakes_wd) == 1
    assert wakes_wd[0].data["stranded"] == [
        {"ask": ask_wd, "items": [{"task": t_wd, "blocked_by": {dec_ln: "withdrawn"}}]}
    ]
    assert owner_starts(s_wd("run.ended", wakes_wd[0].data["run"], outcome="ok")) == []

    # Open Approval on PR prevents stranded wake.
    pr = Change(
        id="o/r#7",
        wait=until("o/r#7@abc"),
        repo="o/r",
        number=7,
        ask=ask_dec,
        lane="lane-proj",
        head="abc",
        active=1.0,
        approval="o/r#7@abc",
    )
    app = Approval(id="o/r#7@abc", wait=OWNER, ask=ask_dec, lane="lane-proj", change="o/r#7", doc=QUESTION)
    assert reduce.wake_pending(s_dec.state.put(pr, app), s_dec.state[ask_dec])

    # 3. Timers: open check-back --at task prevents stranded wake.
    s_tm, ask_tm = open_ask_story(caps=4)
    s_tm.at = 100.0
    s_tm("task", ask_tm, brief="check later", at=500.0)
    s_tm("task", ask_tm, brief="up", role="research")
    tu_tm = f"task-{s_tm.state.seq}"
    s_tm("task", ask_tm, brief="down", role="research", after=[tu_tm])
    assert owner_starts(s_tm("task.stopped", tu_tm, why="drop")) == []
    assert s_tm.state["lane-proj"].run is None

    # 4. Running work: sibling running task prevents stranded wake until sibling finishes.
    s_rw, ask_rw = open_ask_story(caps=4)
    s_rw("task", ask_rw, brief="sib", role="research")
    t_sib, r_sib = f"task-{s_rw.state.seq}", f"run-{s_rw.state.seq}"
    s_rw("task", ask_rw, brief="up", role="research")
    t_ru = f"task-{s_rw.state.seq}"
    s_rw("task", ask_rw, brief="down", role="research", after=[t_ru])
    t_rd = f"task-{s_rw.state.seq}"
    assert owner_starts(s_rw("task.stopped", t_ru, why="stop up")) == []
    assert s_rw.state["lane-proj"].run is None
    eff_sib_done = s_rw("run.ended", r_sib, outcome="ok")
    [sib_wake] = owner_starts(eff_sib_done)
    eff_sib_end = s_rw("run.ended", sib_wake.data["run"], outcome="ok")
    [str_wake] = owner_starts(eff_sib_end)
    assert str_wake.data["stranded"] == [{"ask": ask_rw, "items": [{"task": t_rd, "blocked_by": {t_ru: "stopped"}}]}]
    assert t_sib and t_gated and t_after and t_burn

    # 5. Pending turns: lane with non-empty pending does not double-wake.
    st_pend = s_rw.state.put(Lane(id="lane-p", wait=OWNER, channel="C1", pending=(7,)))
    st_pend = st_pend.put(
        Ask(id="ask-p", wait=OWNER, words="w", source="ask-p", lane="lane-p"),
        Task(id="task-p0", wait=None, ask="ask-p", lane="lane-p", brief="x", outcome="failed"),
        Task(id="task-p1", wait=OWNER, ask="ask-p", lane="lane-p", brief="y", after=("task-p0",)),
    )
    assert reduce.stranded(st_pend, st_pend["ask-p"]) == []

    # 6. Stopped lanes: stopped lane never wakes and clears stranded.
    s_st, ask_st = open_ask_story(caps=4)
    s_st("task", ask_st, brief="up", role="research")
    t_su = f"task-{s_st.state.seq}"
    s_st("task", ask_st, brief="down", role="research", after=[t_su])
    [w_st] = owner_starts(s_st("task.stopped", t_su, why="stop"))
    assert s_st.state[ask_st].stranded != ""
    eff_sl = s_st("lane.stopped", "lane-proj", why="halted", owner="operator")
    assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-proj" for e in eff_sl)
    assert s_st.state[ask_st].stranded == ""
    assert w_st

    # 7. Unfinished ask with NO open tasks does NOT wake on turn end; closing ask clears stranded.
    s_empty, ask_e = open_ask_story(caps=4)
    assert s_empty.state["lane-proj"].run is None
    assert reduce.stranded(s_empty.state, s_empty.state[ask_e]) == []
    assert dangling(s_empty.state) == [] and stalled(s_empty.state) == []


@pytest.mark.anyio
async def test_dedup_across_restarts_and_wake_after_blocker_changes(tmp_path: Path) -> None:
    now = [1000.0]
    wakes: list[dict[str, Any]] = []

    async def stub_start(id: str, effect: Effect, st: State) -> Outcome:
        if effect.data["role"] == "owner" and "stranded" in effect.data:
            wakes.append(dict(effect.data))
        return "run.started", effect.data["run"], {"host": "local", "stream": "/s/stub.jsonl", "pid": 1}

    async def stub_check(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "ok"}

    async def stub_stop(id: str, effect: Effect, st: State) -> Outcome:
        return "run.ended", effect.data["run"], {"outcome": "stopped"}

    execs = {
        **EXECUTORS,
        "run.start": stub_start,
        "run.check": stub_check,
        "run.follow": stub_check,
        "run.stop": stub_stop,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
    }

    db_path = tmp_path / "log.db"
    d1 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d1.submit("budget.configured", BUDGET, DEFAULT | {"caps": 4})
    d1.submit("lane.configured", "lane-proj", {"channel": "C1"})
    d1.submit("lane.asked", "lane-proj", {"text": "Run DAG", "deliverable": "Finish"})
    ask_id = f"ask-{d1.state.seq}"
    d1.submit("run.ended", d1.state["lane-proj"].run, {"outcome": "ok"})

    d1.submit("task", ask_id, {"brief": "A", "role": "research"})
    ta = f"task-{d1.state.seq}"
    d1.submit("task", ask_id, {"brief": "B", "role": "research", "after": [ta]})
    tb = f"task-{d1.state.seq}"
    d1.submit("task", ask_id, {"brief": "C", "role": "research", "after": [tb]})
    tc = f"task-{d1.state.seq}"
    d1.submit("task", ask_id, {"brief": "X", "role": "research"})
    tx = f"task-{d1.state.seq}"
    d1.submit(
        "run.ended", next(r.id for r in d1.state.live(Run) if r.about == tx), {"outcome": "failed", "result": "err"}
    )
    d1.submit("run.ended", d1.state["lane-proj"].run, {"outcome": "ok"})
    await settle(d1)
    assert wakes == []

    # 1. Stop A -> B and C stranded -> wakes coordinator ONCE.
    d1.submit("task.stopped", ta, {"why": "bad A"})
    await settle(d1)
    assert len(wakes) == 1
    assert wakes[0]["stranded"] == [
        {
            "ask": ask_id,
            "items": [
                {"task": tb, "blocked_by": {ta: "stopped"}},
                {"task": tc, "blocked_by": {tb: "blocked"}, "failed_ancestors": {ta: "stopped"}},
            ],
        }
    ]
    # Coordinator ends without fixing -> NO second wake.
    d1.submit("run.ended", d1.state["lane-proj"].run, {"outcome": "ok"})
    await settle(d1)
    assert len(wakes) == 1 and d1.state["lane-proj"].run is None
    assert d1.state[ask_id].stranded != ""
    d1.log.db.close()

    # 2. Restart daemon -> dedup survives restart (NO duplicate wake).
    now[0] += 100.0
    d2 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d2.started()
    d2.resume()
    await settle(d2)
    assert len(wakes) == 1 and d2.state["lane-proj"].run is None

    # 3. Blocker change: stop intermediate B -> C now directly blocked by B: stopped -> WAKES again once!
    d2.submit("task.stopped", tb, {"why": "drop B"})
    await settle(d2)
    assert len(wakes) == 2
    assert wakes[1]["stranded"] == [{"ask": ask_id, "items": [{"task": tc, "blocked_by": {tb: "stopped"}}]}]
    d2.submit("run.ended", d2.state["lane-proj"].run, {"outcome": "ok"})
    await settle(d2)
    assert len(wakes) == 2 and d2.state["lane-proj"].run is None

    # 4. Blocker change: rewire C to depend on failed X -> blocker changes to {X: failed} -> WAKES again once!
    d2.submit("task.updated", tc, {"after": [tx]})
    await settle(d2)
    assert len(wakes) == 3
    assert wakes[2]["stranded"] == [{"ask": ask_id, "items": [{"task": tc, "blocked_by": {tx: "failed"}}]}]
    d2.submit("run.ended", d2.state["lane-proj"].run, {"outcome": "ok"})
    await settle(d2)
    assert len(wakes) == 3 and d2.state["lane-proj"].run is None

    # 5. Unblock C onto a new runnable task Y -> clears stranded; when Y later fails -> WAKES again once!
    d2.submit("task", ask_id, {"brief": "Y", "role": "research"})
    ty = f"task-{d2.state.seq}"
    ry = next(r.id for r in d2.state.live(Run) if r.about == ty)
    d2.submit("task.updated", tc, {"after": [ty]})
    await settle(d2)
    assert d2.state[ask_id].stranded == ""
    d2.submit("run.ended", ry, {"outcome": "failed", "result": "Y failed"})
    await settle(d2)
    d2.submit("run.ended", d2.state["lane-proj"].run, {"outcome": "ok"})
    await settle(d2)
    assert len(wakes) == 4
    assert wakes[3]["stranded"] == [{"ask": ask_id, "items": [{"task": tc, "blocked_by": {ty: "failed"}}]}]
    d2.submit("run.ended", d2.state["lane-proj"].run, {"outcome": "ok"})
    await settle(d2)
    assert len(wakes) == 4
    assert Log(db_path).replay(rebuild=True) == d2.state
    assert dangling(d2.state) == [] and stalled(d2.state) == []
    d2.log.db.close()

    # 6. Legacy saved state (stranded="") wakes ONCE on daemon.started, never again on second restart.
    leg_path = tmp_path / "legacy.db"
    leg_log = Log(leg_path)
    base = State().put(
        Lane(id="lane-leg", wait=OWNER, channel="C1"),
        Ask(id="ask-99", wait=until("task-2"), words="Old ask", source="ask-99", lane="lane-leg"),
        Task(id="task-1", wait=None, ask="ask-99", lane="lane-leg", brief="old up", outcome="failed"),
        Task(id="task-2", wait=OWNER, ask="ask-99", lane="lane-leg", brief="old down", after=("task-1",)),
    )
    leg_log.db.execute("begin immediate")
    with leg_log.db:
        leg_log.persist(State(), base, {}, full=True)
    leg_log.db.close()

    before_wakes = len(wakes)
    dl1 = Daemon(Log(leg_path), execs, now=lambda: 5000.0)
    dl1.started()
    dl1.resume()
    await settle(dl1)
    assert len(wakes) == before_wakes + 1
    assert wakes[-1]["stranded"] == [
        {"ask": "ask-99", "items": [{"task": "task-2", "blocked_by": {"task-1": "failed"}}]}
    ]
    dl1.submit("run.ended", dl1.state["lane-leg"].run, {"outcome": "ok"})
    await settle(dl1)
    dl1.log.db.close()

    dl2 = Daemon(Log(leg_path), execs, now=lambda: 6000.0)
    dl2.started()
    dl2.resume()
    await settle(dl2)
    assert len(wakes) == before_wakes + 1 and dl2.state["lane-leg"].run is None
    dl2.log.db.close()
