from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, context, hosts, marks, meta, pages, reduce, run, spend
from cc_unichat.changes import Approval, Change, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.log import Log
from cc_unichat.model import (
    OWNER,
    Ask,
    Decision,
    Effect,
    Event,
    Lane,
    Post,
    Record,
    Run,
    State,
    Subject,
    Task,
    Wait,
    until,
)
from cc_unichat.pages import IDLE_GRACE, Idle, ask_activity, stranded_targets
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.cases import QUESTION
from tests.test_reduce import SAID, Story
from tests.test_run import judge, publish, react, settle, title


def open_deliverable_story(
    *, deliverable: str = "Resolve all 78 decision rows", with_context: bool = True
) -> tuple[Story, str, str]:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    cfg = {"channel": "C1", "context": "o/docs:context/proj"} if with_context else {"channel": "C1"}
    story("lane.configured", "lane-proj", **cfg)
    story("lane.asked", "lane-proj", text="Work through project decisions", deliverable=deliverable)
    ask_id = f"ask-{story.state.seq}"
    run_id = story.state["lane-proj"].run
    assert run_id is not None
    return story, ask_id, run_id


def test_stranded_unfinished_ask_wakes_coordinator_once_without_looping_or_operator_tell(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
    try:
        state = State()
        for at, kind, sub, data in (
            (10.0, "budget.configured", BUDGET, DEFAULT),
            (20.0, "lane.configured", "lane-proj", {"channel": "C1"}),
            (30.0, "lane.asked", "lane-proj", {"text": "Ship report", "deliverable": "Ship report"}),
        ):
            state, _ = log.append(state, at, kind, sub, data)
        ask_id, run1 = "ask-3", state["lane-proj"].run
        assert run1 is not None
        assert ask_activity(state, state[ask_id])[0] == "active"
        assert f"idle-{ask_id}" not in state.subjects

        # Coordinator turn ends leaving unmet deliverable with no active, queued, or waited work.
        state, ended_box = log.append(state, 100.0, "run.ended", run1, {"outcome": "ok"})
        assert not any(e.kind == "operator.tell" for _, e in ended_box)
        assert state[f"idle-{ask_id}"] == Idle(
            id=f"idle-{ask_id}", wait=Wait(deadline=100.0 + IDLE_GRACE), target=ask_id, lane="lane-proj"
        )
        assert ask_activity(state, state[ask_id]) == ("stranded", [], False)
        assert "Idle asks" not in spend.live(state, 100.0)

        # Grace expires -> wakes coordinator ONCE (no operator.tell!) with actionable stranded payload in prompt!
        due = 100.0 + IDLE_GRACE
        state, woke_box = log.append(state, due, "deadline.fired", f"idle-{ask_id}", {"deadline": due})
        starts = [e for _, e in woke_box if e.kind == "run.start"]
        assert not any(e.kind == "operator.tell" for _, e in woke_box)
        assert len(starts) == 1 and starts[0].data["role"] == "owner" and starts[0].data["lane"] == "lane-proj"
        assert state[f"idle-{ask_id}"] == Idle(
            id=f"idle-{ask_id}", wait=None, target=ask_id, lane="lane-proj", reported=True
        )
        payload = json.loads(run.prompt(state, starts[0].data))
        ev = next(e for e in payload["events"] if e["kind"] == "deadline.fired" and e["subject"] == f"idle-{ask_id}")
        assert ev["stranded"] == {
            "ask": ask_id,
            "deliverable": "Ship report",
            "reasons": ["no active, queued, or waited work"],
        }

        # Coordinator wake turn posts non-done status and ends without scheduling work -> NO loop!
        run2 = starts[0].data["run"]
        state, _ = log.append(state, due + 5.0, "say", ask_id, {"doc": SAID})
        post_id = f"post-{state.seq}"
        state, _ = log.append(
            state, due + 6.0, "post.published", post_id, {"ref": "https://acme.slack.com/archives/C1/p5"}
        )
        state, _ = log.append(state, due + 10.0, "run.ended", run2, {"outcome": "ok"})
        assert state[f"idle-{ask_id}"] == Idle(
            id=f"idle-{ask_id}", wait=None, target=ask_id, lane="lane-proj", reported=True
        )
        assert state["lane-proj"].run is None and state["lane-proj"].pending == ()
        assert dangling(state) == [] and stalled(state) == [] and state.defects == {}
        assert Log(tmp_path / "log.db").replay() == state
        assert Log(tmp_path / "log.db").replay(rebuild=True) == state
    finally:
        log.db.close()

    # Empty deliverable with open context records and no waits also strands and wakes coordinator once.
    no_text, ask2, run2 = open_deliverable_story(deliverable="", with_context=True)
    no_text.state = no_text.state.put(
        Record(
            id="proj/QN02",
            wait=None,
            kind="question",
            path="context/proj/questions/QN02.md",
            title="Open question",
            status="open",
            lane="lane-proj",
            commit="c1",
        )
    )
    no_text.at = 200.0
    no_text("run.ended", run2, outcome="ok")
    assert no_text.state[f"idle-{ask2}"].wait == Wait(deadline=200.0 + IDLE_GRACE)
    no_text.at = 200.0 + IDLE_GRACE
    eff2 = no_text("deadline.fired", f"idle-{ask2}", deadline=no_text.at)
    assert any(e.kind == "run.start" and e.data["role"] == "owner" for e in eff2)
    assert not any(e.kind == "operator.tell" for e in eff2)

    # Repo-configured deliverables[lane] triggers stranded wake without ask.deliverable.
    monkeypatch.setitem(changes.REPOS, "o/r", Repo("o/r", {"deliverables": {"lane-proj": "Repo-level goal"}}))
    s3, ask3, run3 = open_deliverable_story(deliverable="", with_context=False)
    s3.at = 20.0
    s3("run.ended", run3, outcome="ok")
    assert isinstance(s3.state[f"idle-{ask3}"], Idle) and s3.state[f"idle-{ask3}"].open


def test_distinguishes_owner_external_and_timer_waits_from_stranded() -> None:
    # 1. Open owner decision card (even with 77 open question records!) is a legitimate owner wait -> NOT stranded!
    story, ask_id, run_id = open_deliverable_story()
    story("decide", ask_id, doc=QUESTION)
    records = [
        Record(
            id=f"proj/QN{i:02d}",
            wait=None,
            kind="question",
            path=f"context/proj/questions/QN{i:02d}.md",
            title=f"Decision row {i}",
            status="open",
            lane="lane-proj",
            commit="c1",
        )
        for i in range(2, 79)
    ]
    story.state = story.state.put(*records)
    story.at = 100.0
    story("run.ended", run_id, outcome="ok")
    assert ask_activity(story.state, story.state[ask_id])[0] == "waiting"
    assert f"idle-{ask_id}" not in story.state.subjects

    # 2. Scheduled check-back (--at beyond grace) is a legitimate timer wait -> NOT stranded!
    s_chk, ask_c, run_c = open_deliverable_story(deliverable="Verify canary", with_context=False)
    s_chk.at = 100.0
    s_chk("task", ask_c, brief="Check canary metrics", at=100.0 + 3600.0)
    s_chk("run.ended", run_c, outcome="ok")
    assert ask_activity(s_chk.state, s_chk.state[ask_c])[0] == "waiting"
    assert f"idle-{ask_c}" not in s_chk.state.subjects

    # 3a. Open PR waiting on external CI/review (no approval card) -> external wait, NOT stranded!
    s_pr, ask_p, run_p = open_deliverable_story(deliverable="Land PR", with_context=False)
    pr = Change(
        id="o/r#7",
        wait=Wait(deadline=5000.0),
        repo="o/r",
        number=7,
        ask=ask_p,
        lane="lane-proj",
        head="abc1234",
        active=10.0,
        title="Add endpoint",
        verdict="pending",
    )
    s_pr.state = s_pr.state.put(pr)
    s_pr.at = 20.0
    s_pr("run.ended", run_p, outcome="ok")
    assert ask_activity(s_pr.state, s_pr.state[ask_p])[0] == "waiting"
    assert f"idle-{ask_p}" not in s_pr.state.subjects

    # 3b. Open PR with open Approval card -> owner wait, NOT stranded!
    app = Approval(id="o/r#7@abc1234", wait=OWNER, ask=ask_p, lane="lane-proj", change="o/r#7", doc=QUESTION)
    pr_app = Change(
        id="o/r#7",
        wait=until("o/r#7@abc1234"),
        repo="o/r",
        number=7,
        ask=ask_p,
        lane="lane-proj",
        head="abc1234",
        active=10.0,
        title="Add endpoint",
        approval="o/r#7@abc1234",
    )
    s_pr.state = s_pr.state.put(pr_app, app)
    assert ask_activity(s_pr.state, s_pr.state[ask_p])[0] == "waiting"

    # 3c. Child role=parent waiting on LIVE parent lane -> external wait, NOT stranded!
    parent_state = State().put(
        Lane(id="lane-up", wait=OWNER, channel="C1"),
        Lane(id="lane-child", wait=OWNER, channel="C1", parent="lane-up"),
        Ask(
            id="ask-child",
            wait=until("task-p"),
            words="Subwork",
            source="ask-child",
            lane="lane-child",
            deliverable="Done",
        ),
        Task(
            id="task-p", wait=until("lane-up"), ask="ask-child", lane="lane-child", brief="Need ruling", role="parent"
        ),
    )
    assert ask_activity(parent_state, parent_state["ask-child"])[0] == "waiting"

    # 4. Task gated directly OR transitively (across asks) by an open owner Decision -> waiting, NOT stranded!
    dec_gate = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("task-a"), words="Downstream", source="ask-1", lane="lane-a", deliverable="Ship"),
        Ask(id="ask-2", wait=until("dec-1"), words="Upstream", source="ask-2", lane="lane-a"),
        Decision(id="dec-1", wait=OWNER, ask="ask-2", lane="lane-a", doc=QUESTION),
        Task(id="task-b", wait=until("dec-1"), ask="ask-2", lane="lane-a", brief="Mid", after=("dec-1",)),
        Task(id="task-a", wait=until("task-b"), ask="ask-1", lane="lane-a", brief="Leaf", after=("task-b",)),
    )
    assert ask_activity(dec_gate, dec_gate["ask-1"])[0] == "waiting"

    # 5. Rejected Decision (post returned, never published) is NOT a valid owner wait -> stranded!
    rej_dec = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("dec-1"), words="Bad card", source="ask-1", lane="lane-a", deliverable="Ship"),
        Decision(id="dec-1", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION),
        Post(id="post-1", wait=None, about="dec-1", channel="C1", doc=QUESTION, at=1.0, returned=("bad doc",)),
    )
    assert ask_activity(rej_dec, rej_dec["ask-1"])[0] == "stranded"


def test_distinguishes_genuine_active_queued_and_cross_ask_upstream_from_stranded() -> None:
    # Active: unheld task run.
    story, ask_id, run_id = open_deliverable_story(deliverable="Ship feature", with_context=False)
    story("task", ask_id, brief="Build feature", role="builder")
    story("run.ended", run_id, outcome="ok")
    assert ask_activity(story.state, story.state[ask_id])[0] == "active"
    assert f"idle-{ask_id}" not in story.state.subjects

    # Queued: runnable task waiting behind host cap.
    capped = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("task-q"), words="Build", source="ask-1", lane="lane-a", deliverable="Ship"),
        Task(id="task-q", wait=OWNER, ask="ask-1", lane="lane-a", brief="Queued work", role="builder"),
    )
    assert ask_activity(capped, capped["ask-1"])[0] == "queued"

    # Queued: run held on spend ceiling.
    held_spend = State().put(
        Lane(id="lane-a", wait=until("run-h"), channel="C1", run="run-h"),
        Ask(id="ask-1", wait=until("run-h"), words="Build", source="ask-1", lane="lane-a", deliverable="Ship"),
        Run(
            id="run-h",
            wait=until(BUDGET),
            role="owner",
            about="lane-a",
            lane="lane-a",
            asks=frozenset({"ask-1"}),
            held={"run": "run-h"},
        ),
    )
    assert ask_activity(held_spend, held_spend["ask-1"])[0] == "queued"

    # Queued: pending lane wake for this ask.
    pending_wake = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1", pending=(9,), asks=frozenset({"ask-1"})),
        Ask(id="ask-1", wait=OWNER, words="Build", source="ask-1", lane="lane-a", deliverable="Ship"),
    )
    assert ask_activity(pending_wake, pending_wake["ask-1"])[0] == "queued"

    # Active: lane-wide coordinator turn (asks empty).
    steered = State().put(
        Lane(id="lane-a", wait=until("run-s"), channel="C1", run="run-s"),
        Ask(id="ask-1", wait=OWNER, words="Build", source="ask-1", lane="lane-a", deliverable="Ship"),
        Run(id="run-s", wait=Wait(deadline=600.0), role="owner", about="lane-a", lane="lane-a"),
    )
    assert ask_activity(steered, steered["ask-1"])[0] == "active"

    # Active: child ask has an active run -> parent ask is active.
    with_child = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-p", wait=until("ask-c"), words="Parent", source="ask-p", lane="lane-a", deliverable="Ship"),
        Ask(id="ask-c", wait=until("task-c"), words="Child", source="ask-c", lane="lane-a", parent="ask-p"),
        Task(id="task-c", wait=until("run-c"), ask="ask-c", lane="lane-a", brief="Run", role="builder"),
        Run(id="run-c", wait=Wait(deadline=600.0), role="builder", about="task-c", lane="lane-a"),
    )
    assert ask_activity(with_child, with_child["ask-p"])[0] == "active"

    # Cross-ask upstream: task in ask-1 waiting on task in ask-2 that is RUNNING -> active, or QUEUED -> queued!
    cross_live = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("task-a"), words="Down", source="ask-1", lane="lane-a", deliverable="Ship"),
        Ask(id="ask-2", wait=until("task-b"), words="Up", source="ask-2", lane="lane-a"),
        Task(id="task-b", wait=until("run-b"), ask="ask-2", lane="lane-a", brief="Up", role="builder"),
        Run(id="run-b", wait=Wait(deadline=600.0), role="builder", about="task-b", lane="lane-a"),
        Task(id="task-a", wait=until("task-b"), ask="ask-1", lane="lane-a", brief="Down", after=("task-b",)),
    )
    assert ask_activity(cross_live, cross_live["ask-1"])[0] == "active"
    cross_queued = cross_live.drop("run-b").put(
        Task(id="task-b", wait=OWNER, ask="ask-2", lane="lane-a", brief="Up", role="builder")
    )
    assert ask_activity(cross_queued, cross_queued["ask-1"])[0] == "queued"

    # Transient work starting before IDLE_GRACE drops the armed Idle timer.
    s_tr, ask_tr, run_tr = open_deliverable_story(deliverable="Ship", with_context=False)
    s_tr.at = 100.0
    s_tr("run.ended", run_tr, outcome="ok")
    assert s_tr.state[f"idle-{ask_tr}"].wait == Wait(deadline=100.0 + IDLE_GRACE)
    s_tr.at = 130.0
    s_tr("task", ask_tr, brief="Start next step", role="builder")
    assert f"idle-{ask_tr}" not in s_tr.state.subjects

    # Sibling coordinator turn (explicitly for ask-2) does NOT hide stranded ask-1; firing queues pending wake once!
    s_sib, ask1, run1 = open_deliverable_story(deliverable="Ship 1", with_context=False)
    s_sib.at = 50.0
    s_sib("run.ended", run1, outcome="ok")
    assert s_sib.state[f"idle-{ask1}"].wait == Wait(deadline=50.0 + IDLE_GRACE)
    s_sib("lane.asked", "lane-proj", text="Other ask")
    run_other = s_sib.state["lane-proj"].run
    assert run_other is not None and ask1 not in s_sib.state[run_other].asks
    assert ask_activity(s_sib.state, s_sib.state[ask1])[0] == "stranded"
    s_sib.at = 50.0 + IDLE_GRACE
    eff_sib = s_sib("deadline.fired", f"idle-{ask1}", deadline=s_sib.at)
    assert not any(e.kind == "operator.tell" for e in eff_sib)
    assert s_sib.state[f"idle-{ask1}"].reported is True
    assert ask1 in s_sib.state["lane-proj"].asks and s_sib.state.seq in s_sib.state["lane-proj"].pending
    # Finishing sibling turn starts the queued wake for ask1; ending that wake without work does NOT loop!
    eff_end = s_sib("run.ended", run_other, outcome="ok")
    wake_run = next(e.data["run"] for e in eff_end if e.kind == "run.start" and e.data["role"] == "owner")
    assert ask1 in s_sib.state[wake_run].asks
    s_sib("run.ended", wake_run, outcome="ok")
    assert s_sib.state[f"idle-{ask1}"].reported is True and not s_sib.state[f"idle-{ask1}"].open
    assert s_sib.state["lane-proj"].run is None


def test_failed_ancestor_direct_transitive_and_withdrawn_decision_wakes_coordinator_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
    try:
        state = State()
        for at, kind, sub, data in (
            (1.0, "budget.configured", BUDGET, DEFAULT),
            (2.0, "lane.configured", "lane-proj", {"channel": "C1"}),
            # No explicit deliverable: failed-ancestor blocked task MUST still be caught as stranded!
            (3.0, "lane.asked", "lane-proj", {"text": "Run DAG", "deliverable": ""}),
        ):
            state, _ = log.append(state, at, kind, sub, data)
        ask_id, run0 = "ask-3", state["lane-proj"].run
        assert run0 is not None
        state, _ = log.append(state, 4.0, "task", ask_id, {"brief": "upstream", "role": "research"})
        up_id, up_run = f"task-{state.seq}", f"run-{state.seq}"
        state, _ = log.append(state, 5.0, "task", ask_id, {"brief": "mid", "role": "research", "after": [up_id]})
        mid_id = f"task-{state.seq}"
        state, _ = log.append(state, 6.0, "task", ask_id, {"brief": "leaf", "role": "research", "after": [mid_id]})
        leaf_id = f"task-{state.seq}"
        state, _ = log.append(state, 7.0, "run.ended", run0, {"outcome": "ok"})
        state, _ = log.append(state, 8.0, "run.ended", up_run, {"outcome": "failed", "result": "boom"})
        # End the coordinator turn woken by upstream failure without fixing mid/leaf.
        state, _ = log.append(state, 10.0, "run.ended", state["lane-proj"].run, {"outcome": "ok"})

        st, failed, _ = ask_activity(state, state[ask_id])
        assert st == "stranded"
        assert any(f"{mid_id} ({up_id}: failed)" == f for f in failed)
        assert any(f"{leaf_id} ({mid_id}: blocked)" == f for f in failed)
        assert state[f"idle-{ask_id}"].wait == Wait(deadline=10.0 + IDLE_GRACE)

        # Even if an unrelated open Decision is present, failed ancestor is STILL stranded!
        state, _ = log.append(state, 11.0, "decide", ask_id, {"doc": QUESTION})
        assert ask_activity(state, state[ask_id])[0] == "stranded"
        assert state[f"idle-{ask_id}"].open

        # Fire grace deadline -> wakes coordinator ONCE with failed-ancestor reasons in prompt!
        due = 10.0 + IDLE_GRACE
        state, woke = log.append(state, due, "deadline.fired", f"idle-{ask_id}", {"deadline": due})
        starts = [e for _, e in woke if e.kind == "run.start" and e.data["role"] == "owner"]
        assert len(starts) == 1 and not any(e.kind == "operator.tell" for _, e in woke)
        payload = json.loads(run.prompt(state, starts[0].data))
        ev = next(e for e in payload["events"] if e["kind"] == "deadline.fired" and e["subject"] == f"idle-{ask_id}")
        assert any(f"{mid_id} ({up_id}: failed)" == r for r in ev["stranded"]["reasons"])

        # Coordinator ignores failed ancestor and ends turn -> NO loop!
        state, _ = log.append(state, due + 5.0, "run.ended", starts[0].data["run"], {"outcome": "ok"})
        assert state[f"idle-{ask_id}"].reported is True and not state[f"idle-{ask_id}"].open

        # Rewiring mid clears the failed ancestor -> mid starts running and Idle drops!
        state, _ = log.append(state, due + 10.0, "task.updated", mid_id, {"after": []})
        assert f"idle-{ask_id}" not in state.subjects
        assert ask_activity(state, state[ask_id])[0] == "active"
        assert dangling(state) == [] and stalled(state) == []
    finally:
        log.db.close()

    # Withdrawn decision blocking task is also stranded.
    s_wd, ask_w, run_w = open_deliverable_story(deliverable="", with_context=False)
    s_wd("decide", ask_w, doc=QUESTION)
    dec_w = f"dec-{s_wd.state.seq}"
    s_wd("task", ask_w, brief="gated", role="research", after=[dec_w])
    t_w = f"task-{s_wd.state.seq}"
    s_wd("say", ask_w, doc=SAID, withdraws=dec_w)
    s_wd("run.ended", run_w, outcome="ok")
    st_w, failed_w, _ = ask_activity(s_wd.state, s_wd.state[ask_w])
    assert st_w == "stranded" and failed_w == [f"{t_w} ({dec_w}: withdrawn)"]
    assert isinstance(s_wd.state.subjects.get(f"idle-{ask_w}"), Idle)


@pytest.mark.anyio
async def test_daemon_wakes_once_across_restarts_spend_hold_and_new_episodes(tmp_path: Path) -> None:
    now = [1000.0]
    started_owners: list[dict[str, Any]] = []
    tells: list[dict[str, Any]] = []

    async def stub_start(id: str, effect: Effect, st: State) -> Outcome:
        if effect.data["role"] == "owner":
            started_owners.append(dict(effect.data))
        return "run.started", effect.data["run"], {"host": "local", "stream": "/s/stub.jsonl", "pid": 1}

    async def stub_tell(id: str, effect: Effect, st: State) -> Outcome | None:
        tells.append(dict(effect.data))
        return None

    async def stub_check(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "ok"}

    async def stub_follow(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "ok"}

    execs = {
        **EXECUTORS,
        "operator.tell": stub_tell,
        "run.start": stub_start,
        "run.check": stub_check,
        "run.follow": stub_follow,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
    }

    db_path = tmp_path / "log.db"
    d1 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d1.submit("budget.configured", BUDGET, DEFAULT)
    d1.submit("lane.configured", "lane-proj", {"channel": "C1"})
    d1.submit("lane.asked", "lane-proj", {"text": "Finish migration", "deliverable": "Finish migration"})
    ask_id = f"ask-{d1.state.seq}"
    run1 = d1.state["lane-proj"].run
    assert run1 is not None
    await settle(d1)
    assert len(started_owners) == 1

    # End coordinator run -> Idle armed at 1000 + IDLE_GRACE.
    d1.submit("run.ended", run1, {"outcome": "ok"})
    await settle(d1)
    assert isinstance(d1.state[f"idle-{ask_id}"], Idle) and d1.state[f"idle-{ask_id}"].open

    # Restart BEFORE grace deadline: preserves deadline, emits nothing early.
    d1.log.db.close()
    now[0] = 1200.0
    d2 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d2.started()
    d2.resume()
    await settle(d2)
    assert d2.state[f"idle-{ask_id}"].wait == Wait(deadline=1000.0 + IDLE_GRACE)
    assert len(started_owners) == 1 and tells == []

    # Cross grace deadline -> wakes coordinator ONCE (no operator.tell!).
    now[0] = 1000.0 + IDLE_GRACE + 1.0
    d2.drain()
    await settle(d2)
    assert len(started_owners) == 2 and tells == []
    wake_run = d2.state["lane-proj"].run
    assert wake_run is not None
    assert d2.state[f"idle-{ask_id}"].reported is True and not d2.state[f"idle-{ask_id}"].open

    # Wake turn does nothing and ends -> NO re-arm, NO loop even across daemon restart!
    now[0] += 10.0
    d2.submit("run.ended", wake_run, {"outcome": "ok"})
    await settle(d2)
    assert d2.state[f"idle-{ask_id}"].reported is True and not d2.state[f"idle-{ask_id}"].open
    d2.log.db.close()

    now[0] += IDLE_GRACE + 500.0
    d3 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d3.started()
    d3.resume()
    d3.drain()
    await settle(d3)
    assert len(started_owners) == 2 and tells == []

    # New episode via Decision: opening drops Idle; answering wakes coordinator -> ending stranded wakes ONCE again!
    d3.submit("decide", ask_id, {"doc": QUESTION})
    dec_id = f"dec-{d3.state.seq}"
    await settle(d3)
    assert f"idle-{ask_id}" not in d3.state.subjects
    d3.submit("decision.answered", dec_id, {"answer": "Wait for Friday"})
    await settle(d3)
    assert len(started_owners) == 3
    run3 = d3.state["lane-proj"].run
    assert run3 is not None
    now[0] += 30.0
    d3.submit("run.ended", run3, {"outcome": "ok", "dollars": 1.5})
    await settle(d3)
    assert isinstance(d3.state[f"idle-{ask_id}"], Idle) and d3.state[f"idle-{ask_id}"].open

    # Hold the second wake behind spend ceiling -> stays reported=True (no loop after Raise answered and turn ends!).
    d3.submit("budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 1.0}})
    now[0] += IDLE_GRACE + 1.0
    d3.drain()
    await settle(d3)
    assert d3.state[f"idle-{ask_id}"].reported is True and not d3.state[f"idle-{ask_id}"].open
    held_run = d3.state["lane-proj"].run
    assert held_run is not None and d3.state[held_run].held is not None
    assert len(started_owners) == 3
    raise_card = next(d for d in d3.state.live(Decision) if d.lane == "lane-proj")
    d3.submit("decision.answered", raise_card.id, {"answer": raise_card.label})
    await settle(d3)
    assert len(started_owners) == 4 and d3.state[held_run].held is None
    now[0] += 10.0
    d3.submit("run.ended", held_run, {"outcome": "ok"})
    await settle(d3)
    # Unread decision.answered in held_run.inbox runs one follow-up turn; ending it still does NOT loop!
    if (follow := d3.state["lane-proj"].run) is not None:
        now[0] += 10.0
        d3.submit("run.ended", follow, {"outcome": "ok"})
        await settle(d3)
    assert d3.state[f"idle-{ask_id}"].reported is True and not d3.state[f"idle-{ask_id}"].open
    assert d3.state["lane-proj"].run is None and tells == []

    # Changing deliverable while reported=True starts a fresh episode; clearing deliverable drops Idle.
    now[0] += 20.0
    d3.submit("ask.deliverable", ask_id, {"deliverable": "Finish phase 2"})
    assert isinstance(d3.state[f"idle-{ask_id}"], Idle) and d3.state[f"idle-{ask_id}"].open
    d3.submit("ask.deliverable", ask_id, {"deliverable": ""})
    assert f"idle-{ask_id}" not in d3.state.subjects

    assert d3.state.defects == {}
    assert dangling(d3.state) == [] and stalled(d3.state) == []
    assert Log(db_path).replay() == d3.state
    assert Log(db_path).replay(rebuild=True) == d3.state
    d3.log.db.close()


def test_stopped_lanes_closing_ask_legacy_upgrade_and_nonnumeric_ask_id(tmp_path: Path) -> None:
    # 1. Closing ask drops Idle.
    story, ask_id, run_id = open_deliverable_story(deliverable="Ship it", with_context=False)
    story.at = 10.0
    story("run.ended", run_id, outcome="ok")
    assert f"idle-{ask_id}" in story.state.subjects
    story("say", ask_id, doc=SAID, done=True)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p9")
    assert not story.state[ask_id].open and f"idle-{ask_id}" not in story.state.subjects

    # 2. Stopping a lane drops Idle and NEVER wakes the stopped lane.
    s_stop, ask_s, run_s = open_deliverable_story(deliverable="Stop me", with_context=False)
    s_stop.at = 10.0
    s_stop("run.ended", run_s, outcome="ok")
    assert s_stop.state[f"idle-{ask_s}"].open
    s_stop("lane.stopped", "lane-proj", why="cancelled")
    assert f"idle-{ask_s}" not in s_stop.state.subjects
    assert s_stop.state["lane-proj"].run is None and s_stop.state["lane-proj"].pending == ()
    # Even if a stale Idle subject existed on a stopped lane, wake_idle drops it and emits nothing!
    stale = Idle(id=f"idle-{ask_s}", wait=Wait(deadline=99.0), target=ask_s, lane="lane-proj")
    after_wake, effs = pages.wake_idle(
        s_stop.state.put(stale), Event(99, 99.0, "deadline.fired", stale.id, {"deadline": 99.0}), stale
    )
    assert stale.id not in after_wake.subjects and effs == []

    # 3. Legacy saved state (no Idle rows) + pre-upgrade stale Idle rows on legitimately waiting asks.
    log = Log(tmp_path / "legacy.db")
    try:
        base = State().put(
            Lane(id="lane-leg", wait=OWNER, channel="C1"),
            Ask(id="ask-99", wait=OWNER, words="Stranded", source="ask-99", lane="lane-leg", deliverable="Finish old"),
            Ask(
                id="ask-wait",
                wait=until("dec-1"),
                words="Waiting",
                source="ask-wait",
                lane="lane-leg",
                deliverable="Wait on owner",
            ),
            Decision(id="dec-1", wait=OWNER, ask="ask-wait", lane="lane-leg", doc=QUESTION),
            Idle(id="idle-ask-wait", wait=Wait(deadline=6000.0), target="ask-wait", lane="lane-leg"),
            Ask(id="ask-custom", wait=OWNER, words="Custom", source="ask-custom", lane="lane-leg", deliverable="Ship"),
        )
        log.db.execute("begin immediate")
        with log.db:
            log.persist(State(), base, {}, full=True)
        loaded = log.replay()
        assert "idle-ask-99" not in loaded.subjects and "idle-ask-wait" in loaded.subjects
        state, effs = log.append(loaded, 5000.0, "daemon.started", "daemon", {"following": []})
        assert not any(e.kind in ("operator.tell", "run.start") for _, e in effs)
        assert state["idle-ask-99"] == Idle(
            id="idle-ask-99", wait=Wait(deadline=5000.0 + IDLE_GRACE), target="ask-99", lane="lane-leg"
        )
        assert "idle-ask-wait" not in state.subjects
        assert isinstance(state.subjects.get("idle-ask-custom"), Idle)
        assert "idle-ask-custom" in stranded_targets(state)
    finally:
        log.db.close()


def test_task_waits_linear_on_150_task_chain_and_handles_diamonds_and_cycles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = [0]
    orig = hosts.blockers

    def counted_blockers(s: State, t: Task) -> tuple[list[str], list[str]]:
        calls[0] += 1
        return orig(s, t)

    monkeypatch.setattr(hosts, "blockers", counted_blockers)
    monkeypatch.setattr(pages, "blockers", counted_blockers)

    def make_chain(n: int, *, failed_root: bool, deliverable: str) -> State:
        subs: list[Subject] = [
            Lane(id="lane-proj", wait=OWNER, channel="C1"),
            Ask(id="ask-1", wait=OWNER, words="Chain", source="ask-1", lane="lane-proj", deliverable=deliverable),
        ]
        prev: str | None = None
        if failed_root:
            subs.append(
                Task(id="task-0", wait=None, ask="ask-1", lane="lane-proj", brief="t0", outcome="failed", why="boom")
            )
            prev = "task-0"
        for i in range(1, n + 1):
            tid = f"task-{i}"
            subs.append(
                Task(
                    id=tid,
                    wait=until(prev) if prev else OWNER,
                    ask="ask-1",
                    lane="lane-proj",
                    brief=f"t{i}",
                    after=(prev,) if prev else (),
                )
            )
            prev = tid
        return State().put(*subs)

    for deliverable in ("Ship chain", ""):
        queued_chain = make_chain(150, failed_root=False, deliverable=deliverable)
        calls[0] = 0
        targets = stranded_targets(queued_chain)
        assert calls[0] == 150
        if deliverable:
            assert targets["idle-ask-1"][1] == "queued" and targets["idle-ask-1"][2] == []
        else:
            assert targets == {}

        calls[0] = 0
        st, reasons, work_live = ask_activity(queued_chain, queued_chain["ask-1"])
        assert calls[0] == 150 and (st, reasons, work_live) == ("queued", [], True)

        failed_chain = make_chain(150, failed_root=True, deliverable=deliverable)
        calls[0] = 0
        targets = stranded_targets(failed_chain)
        assert calls[0] == 150
        _, st, reasons, work_live = targets["idle-ask-1"]
        assert st == "stranded" and work_live is False and len(reasons) == 150
        assert reasons[0] == "task-1 (task-0: failed)"
        assert reasons[1] == "task-2 (task-1: blocked)"
        assert reasons[-1] == "task-150 (task-149: blocked)"

        calls[0] = 0
        st2, reasons2, work_live2 = ask_activity(failed_chain, failed_chain["ask-1"])
        assert calls[0] == 150 and (st2, reasons2, work_live2) == (st, reasons, work_live)

    diamond = State().put(
        Lane(id="lane-d", wait=OWNER, channel="C1"),
        Ask(id="ask-d", wait=OWNER, words="Diamond", source="ask-d", lane="lane-d", deliverable="Ship"),
        Decision(id="dec-d", wait=OWNER, ask="ask-d", lane="lane-d", doc=QUESTION),
        Task(id="task-fail", wait=None, ask="ask-d", lane="lane-d", brief="fail", outcome="failed", why="nope"),
        Task(id="task-root", wait=until("dec-d"), ask="ask-d", lane="lane-d", brief="root", after=("dec-d",)),
        Task(id="task-left", wait=until("task-root"), ask="ask-d", lane="lane-d", brief="left", after=("task-root",)),
        Task(
            id="task-right",
            wait=until("task-root", "task-fail"),
            ask="ask-d",
            lane="lane-d",
            brief="right",
            after=("task-root", "task-fail"),
        ),
        Task(
            id="task-leaf",
            wait=until("task-left", "task-right"),
            ask="ask-d",
            lane="lane-d",
            brief="leaf",
            after=("task-left", "task-right"),
        ),
    )
    calls[0] = 0
    st_d, reasons_d, _ = ask_activity(diamond, diamond["ask-d"])
    assert calls[0] == 4 and st_d == "stranded"
    assert sorted(reasons_d) == [
        "task-leaf (task-left: blocked, task-right: blocked)",
        "task-right (task-root: blocked, task-fail: failed)",
    ]

    cyclic = State().put(
        Lane(id="lane-c", wait=OWNER, channel="C1"),
        Ask(id="ask-c", wait=OWNER, words="Cycle", source="ask-c", lane="lane-c", deliverable="Ship"),
        Decision(id="dec-c", wait=OWNER, ask="ask-c", lane="lane-c", doc=QUESTION),
        Task(
            id="task-a", wait=until("task-b", "dec-c"), ask="ask-c", lane="lane-c", brief="a", after=("task-b", "dec-c")
        ),
        Task(id="task-b", wait=until("task-c"), ask="ask-c", lane="lane-c", brief="b", after=("task-c",)),
        Task(id="task-c", wait=until("task-a"), ask="ask-c", lane="lane-c", brief="c", after=("task-a",)),
        Task(id="task-ok", wait=until("dec-c"), ask="ask-c", lane="lane-c", brief="ok", after=("dec-c",)),
    )
    blk: dict[str, tuple[list[str], list[str]]] = {}
    memo: dict[str, tuple[bool, bool, bool, bool]] = {}
    assert pages.task_waits(cyclic, cyclic["task-a"], {}, blk, memo) == (False, False, False, True)
    assert pages.task_waits(cyclic, cyclic["task-b"], {}, blk, memo) == (False, False, False, True)
    assert ask_activity(cyclic, cyclic["ask-c"]) == ("waiting", [], True)


def test_hot_paths_do_not_scan_historical_subjects() -> None:
    class CountedSubjects(Mapping[str, Subject]):
        def __init__(self, data: Mapping[str, Subject]) -> None:
            self._data = data
            self.scans = 0

        def __getitem__(self, key: str) -> Subject:
            return self._data[key]

        def __contains__(self, key: object) -> bool:
            return key in self._data

        def __len__(self) -> int:
            return len(self._data)

        def __iter__(self) -> Iterator[str]:
            self.scans += 1
            return iter(self._data)

    subs: list[Subject] = [
        spend.Budget(id=BUDGET, wait=None, ceilings={"0": 500.0, "1": 500.0, "2": 500.0}, meta=0.15, zone="UTC"),
        Lane(id="lane-proj", wait=OWNER, channel="C1", run="run-live", context="o/docs:context/proj"),
        Ask(
            id="ask-1",
            wait=until("run-live"),
            words="Ship",
            source="https://s/archives/C1/p1",
            lane="lane-proj",
            deliverable="Ship it",
        ),
        Run(
            id="run-live",
            wait=Wait(deadline=1000.0),
            role="owner",
            about="lane-proj",
            lane="lane-proj",
            asks=frozenset({"ask-1"}),
            started=100.0,
        ),
        Ask(id="ask-2", wait=until("dec-1"), words="Wait", source="ask-2", lane="lane-proj", deliverable="Wait"),
        Ask(id="ask-nogoal", wait=OWNER, words="No goal", source="ask-nogoal", lane="lane-proj"),
        Decision(id="dec-1", wait=OWNER, ask="ask-2", lane="lane-proj", doc=QUESTION),
        Post(id="post-1", wait=None, about="dec-1", channel="C1", doc=QUESTION, at=1.0, ref="https://s/p1"),
        Task(id="task-live", wait=OWNER, ask="ask-1", lane="lane-proj", brief="work", after=("task-h-0",)),
        Ask(id="ask-closed", wait=None, words="Done", source="ask-closed", lane="lane-proj", deliverable="Old"),
        meta.Defect(id="defect-1.0", wait=None, signatures=("boom",), tasked=1),
        spend.Raise(
            id="dec-raise",
            wait=None,
            ask="ask-closed",
            lane="lane-proj",
            doc=QUESTION,
            key="2",
            day="1970-01-01",
            amount=100.0,
            label="Raise $100 today",
            answer="Raise $100 today",
        ),
        Record(
            id="proj/QN01",
            wait=None,
            kind="question",
            path="context/proj/QN01.md",
            title="Q",
            status="open",
            lane="lane-proj",
            commit="c1",
        ),
    ]
    for i in range(1000):
        subs.append(Task(id=f"task-h-{i}", wait=None, ask="ask-closed", lane="lane-proj", brief=f"t{i}", outcome="ok"))
        subs.append(
            Run(
                id=f"run-h-{i}",
                wait=None,
                role="builder",
                about=f"task-h-{i}",
                lane="lane-proj",
                outcome="ok",
                finished=10.0,
            )
        )
        subs.append(
            Post(
                id=f"post-h-{i}", wait=None, about=f"ask-h-{i}", channel="C1", doc=SAID, at=10.0, ref=f"https://s/h{i}"
            )
        )
        subs.append(
            Record(
                id=f"proj/DONE{i}",
                wait=None,
                kind="question",
                path=f"context/proj/D{i}.md",
                title="D",
                status="done",
                lane="lane-proj",
                commit="c1",
            )
        )
    base = State(seq=100, defects={"boom": 1}).put(*subs)
    cache = base._index()
    counted = CountedSubjects(base.subjects)
    st = State(subjects=counted, seq=base.seq, defects=base.defects, _cache=cache)

    assert "idle-ask-1" in stranded_targets(st)
    assert ask_activity(st, st["ask-1"])[0] == "active"
    assert ask_activity(st, st["ask-2"])[0] == "waiting"
    assert run.returned(st, Event(50, 900.0, "deadline.fired", "idle-ask-1", {"deadline": 900.0})) == {
        "stranded": {"ask": "ask-1", "deliverable": "Ship it", "reasons": ["no active, queued, or waited work"]}
    }
    assert run.returned(st, Event(51, 900.0, "deadline.fired", "idle-ask-closed", {"deadline": 900.0})) == {}
    assert hosts.queued(st) == [st["task-live"]]
    assert hosts.running(st, st["task-live"]) == ([], 3)
    assert reduce.waiting(st, st["ask-1"]) == {"task-live"}
    assert reduce.lane_work(st)[0] == [st["lane-proj"]]
    assert reduce.sync_waits(st)[1] == []
    assert marks.note(st, st["ask-1"]) == "Reading your message"
    assert meta.clusters(st) == [st["defect-1.0"]]
    assert meta.tallied(st, st, Event(101, 200.0, "run.alive", "run-live", {}), [])[1] == []
    assert context.deviations(st, st, Event(101, 200.0, "run.alive", "run-live", {}), [])[1] == []
    assert spend.ceiling(st, "2", 100.0) == 600.0
    assert counted.scans == 0


def test_hot_index_decision_posts_records_deviations_and_saved_state_restart_parity(tmp_path: Path) -> None:
    mixed_dec = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("dec-1"), words="Decide", source="ask-1", lane="lane-a", deliverable="Ship"),
        Decision(id="dec-1", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION),
        Post(id="post-1", wait=None, about="dec-1", channel="C1", doc=QUESTION, at=1.0, ref="https://s/p1"),
        Post(id="post-2", wait=None, about="dec-1", channel="C1", doc=QUESTION, at=2.0, returned=("redraw err",)),
    )
    assert ask_activity(mixed_dec, mixed_dec["ask-1"])[0] == "waiting"
    only_ret = mixed_dec.drop("post-1")
    assert ask_activity(only_ret, only_ret["ask-1"])[0] == "stranded"

    closed_dec = mixed_dec.put(replace(mixed_dec["dec-1"], wait=None, answer="Wait for Friday", answered_at=3.0))
    reopened_dec = closed_dec.put(replace(closed_dec["dec-1"], wait=OWNER, answer=None, answered_at=None))
    assert ask_activity(reopened_dec, reopened_dec["ask-1"])[0] == "waiting"

    story, ask_id, run_id = open_deliverable_story(deliverable="", with_context=True)
    rec = Record(
        id="proj/QN02",
        wait=None,
        kind="question",
        path="context/proj/questions/QN02.md",
        title="Open Q",
        status="open",
        lane="lane-proj",
        commit="c1",
    )
    dev = Record(
        id="proj/DV01",
        wait=until("lane-proj"),
        kind="deviation",
        path="context/proj/DV01.md",
        title="Dev",
        status="open",
        lane="lane-proj",
        commit="c1",
    )
    story.state = story.state.put(rec)
    story.at = 100.0
    story("run.ended", run_id, outcome="ok")
    assert f"idle-{ask_id}" in story.state.subjects and "proj/QN02" in story.state._index()

    done_rec_state = story.state.put(replace(rec, status="done"))
    assert "proj/QN02" not in done_rec_state._index()
    ev_sync = Event(999, 150.0, "daemon.started", "daemon", {"following": []})
    synced, _ = pages.watch_idle(story.state, done_rec_state, ev_sync, [])
    assert f"idle-{ask_id}" not in synced.subjects

    closed_lane_state = State().put(
        Lane(id="lane-closed", wait=None, channel="C9"),
        replace(dev, id="p/DV9", wait=until("lane-closed"), path="p/DV9.md", lane="lane-closed"),
    )
    synced_dev = reduce.sync_lanes(State(), closed_lane_state)
    assert not synced_dev["p/DV9"].open

    log = Log(tmp_path / "restart.db")
    try:
        s = State()
        for at, kind, sub, data in (
            (10.0, "budget.configured", BUDGET, DEFAULT),
            (20.0, "lane.configured", "lane-proj", {"channel": "C1"}),
            (30.0, "lane.asked", "lane-proj", {"text": "Ship", "deliverable": "Ship"}),
        ):
            s, _ = log.append(s, at, kind, sub, data)
        aid, r1 = "ask-3", s["lane-proj"].run
        assert r1 is not None
        s, _ = log.append(s, 40.0, "decide", aid, {"doc": QUESTION})
        did, pid = f"dec-{s.seq}", f"post-{s.seq}"
        s, _ = log.append(s, 41.0, "post.published", pid, {"ref": "https://acme.slack.com/archives/C1/p1"})
        s, _ = log.append(s, 42.0, "run.alive", r1, {"progress": "working"})
        s, _ = log.append(s, 43.0, "task", aid, {"brief": "build it", "role": "builder"})
        tid = f"task-{s.seq}"
        s, _ = log.append(s, 50.0, "run.ended", r1, {"outcome": "ok", "dollars": 0.5})
        s, _ = log.append(s, 60.0, "decision.answered", did, {"answer": "Wait for Friday"})
        s, _ = log.append(s, 65.0, "decision.undone", did, {})
    finally:
        log.db.close()

    reopened = Log(tmp_path / "restart.db")
    try:
        loaded = reopened.replay()
        assert loaded._cache is None
        assert loaded == s
        assert list(loaded._index().items()) == list(s._index().items())
        loaded, _ = reopened.append(loaded, 70.0, "daemon.started", "daemon", {"following": []})
        trun = next(r.id for r in loaded.live(Run) if r.about == tid)
        loaded, _ = reopened.append(loaded, 75.0, "run.alive", trun, {"progress": "building"})
        loaded, _ = reopened.append(loaded, 80.0, "run.ended", trun, {"outcome": "ok", "dollars": 0.25})
        rebuilt = Log(tmp_path / "restart.db").replay(rebuild=True)
        assert loaded == rebuilt
        assert list(loaded._index().items()) == list(rebuilt._index().items())
    finally:
        reopened.db.close()


def test_reopen_preserves_wake_and_effect_order_against_saved_state_replay(tmp_path: Path) -> None:
    log = Log(tmp_path / "reopen_order.db")
    try:
        s = State()
        for at, kind, sub, data in (
            (10.0, "budget.configured", BUDGET, DEFAULT),
            (20.0, "lane.configured", "lane-a", {"channel": "C1"}),
            (21.0, "lane.configured", "lane-b", {"channel": "C2"}),
        ):
            s, _ = log.append(s, at, kind, sub, data)
        # Create ask-1 on lane-a and close it, then create ask-2 on lane-b while ask-1 is closed.
        s, _ = log.append(
            s, 30.0, "owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "First", "channel": "C1"}
        )
        ask1 = f"ask-{s.seq}"
        s, _ = log.append(s, 31.0, "judge.answered", ask1, {"question": "route", "lane": "lane-a"})
        r_a = s["lane-a"].run
        assert r_a is not None
        s, _ = log.append(s, 32.0, "decide", ask1, {"doc": QUESTION})
        dec1, post1 = f"dec-{s.seq}", f"post-{s.seq}"
        s, _ = log.append(s, 33.0, "post.published", post1, {"ref": "https://acme.slack.com/archives/C1/p10"})
        s, _ = log.append(s, 34.0, "run.ended", r_a, {"outcome": "ok", "dollars": 0.1})
        s, _ = log.append(s, 35.0, "decision.answered", dec1, {"answer": "Wait for Friday"})
        # Open a second decision & ask while dec1 is closed, then reopen dec1 via decision.undone.
        s, _ = log.append(
            s, 36.0, "owner.said", "https://acme.slack.com/archives/C2/p2", {"text": "Second", "channel": "C2"}
        )
        ask2 = f"ask-{s.seq}"
        s, _ = log.append(s, 37.0, "judge.answered", ask2, {"question": "route", "lane": "lane-b"})
        r_b = s["lane-b"].run
        assert r_b is not None
        s, _ = log.append(s, 38.0, "decide", ask2, {"doc": QUESTION})
        dec2, post2 = f"dec-{s.seq}", f"post-{s.seq}"
        s, _ = log.append(s, 39.0, "post.published", post2, {"ref": "https://acme.slack.com/archives/C2/p20"})
        s, _ = log.append(s, 40.0, "run.ended", r_b, {"outcome": "ok", "dollars": 0.1})
        # Reopen dec1 (older than dec2) and verify live index key order matches saved-state reload and rebuild.
        s, _ = log.append(s, 45.0, "decision.undone", dec1, {})
        assert [d.id for d in s.live(Decision)] == [dec1, dec2]
        assert list(s._index().items()) == list(State(subjects=s.subjects)._index().items())
        # Verify marks.marked preserves exact subjects order when an older ask reopens alongside a newer live ask.
        before_m = State().put(
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Ask(id="ask-old", wait=None, words="Old", source="https://acme.slack.com/archives/C1/p1", lane="lane-a"),
            Ask(id="ask-new", wait=OWNER, words="New", source="https://acme.slack.com/archives/C1/p2", lane="lane-a"),
        )
        _ = before_m._index()
        after_m = before_m.put(
            replace(before_m["ask-old"], wait=OWNER),
            replace(before_m["ask-new"], wait=None),
        )
        _, idx_eff = marks.marked(before_m, after_m, Event(99, 50.0, "run.ended", "run-1", {}), [])
        ref_before = State(subjects=before_m.subjects)
        ref_after = State(subjects=after_m.subjects)
        _, ref_eff = marks.marked(ref_before, ref_after, Event(99, 50.0, "run.ended", "run-1", {}), [])
        assert idx_eff == ref_eff
        assert [e.data["ref"] for e in idx_eff] == [
            "https://acme.slack.com/archives/C1/p1",
            "https://acme.slack.com/archives/C1/p2",
        ]
    finally:
        log.db.close()

    reopened = Log(tmp_path / "reopen_order.db")
    try:
        loaded = reopened.replay()
        rebuilt = reopened.replay(rebuild=True)
        assert loaded == s == rebuilt
        assert [d.id for d in loaded.live(Decision)] == [dec1, dec2]
        assert list(loaded._index().items()) == list(s._index().items()) == list(rebuilt._index().items())
        # Apply a follow-up event to both live-reopened state and reloaded state and confirm identical effects.
        ev = Event(s.seq + 1, 55.0, "daemon.started", "daemon", {"following": []})
        s_live, eff_live = reduce.reduce(s, ev)
        s_load, eff_load = reduce.reduce(loaded, ev)
        assert s_live == s_load and eff_live == eff_load
        assert list(s_live._index().items()) == list(s_load._index().items())
    finally:
        reopened.db.close()


def test_no_eviction_unknown_run_defects_and_stepwise_unindexed_parity() -> None:
    indexed = State()
    unindexed = State()
    at = 100.0
    seq_no = 0

    def step(kind: str, subject: str, data: dict[str, Any]) -> tuple[State, list[Effect]]:
        nonlocal indexed, unindexed, at, seq_no
        seq_no += 1
        at += 5.0
        ev = Event(seq_no, at, kind, subject, data)
        ref_in = State(subjects=unindexed.subjects, seq=unindexed.seq, defects=unindexed.defects)
        idx_out, idx_eff = reduce.reduce(indexed, ev)
        ref_out, ref_eff = reduce.reduce(ref_in, ev)
        assert idx_out == ref_out
        assert idx_eff == ref_eff
        assert idx_out.defects == ref_out.defects
        assert list(idx_out._index().items()) == list(State(subjects=ref_out.subjects)._index().items())
        indexed, unindexed = idx_out, ref_out
        return idx_out, idx_eff

    step("budget.configured", BUDGET, DEFAULT)
    step("lane.configured", "lane-a", {"channel": "C1"})
    step("lane.asked", "lane-a", {"text": "Ship feature", "deliverable": "Ship feature"})
    aid, r_owner = "ask-3", indexed["lane-a"].run
    assert r_owner is not None
    step("task", aid, {"brief": "first step", "role": "builder"})
    t1 = f"task-{seq_no}"
    r1 = f"run-{seq_no}"
    step("run.started", r1, {"stream": "/tmp/r1", "host": "local", "pid": 10})
    step("run.alive", r1, {"progress": "compiling"})
    step("run.ended", r1, {"outcome": "lost", "result": "lost: boom"})
    assert indexed[t1].open and r1 in indexed.subjects
    r1_retry = next(r.id for r in indexed.live(Run) if r.about == t1)
    step("task", aid, {"brief": "second step", "role": "builder", "after": [t1]})
    t2 = f"task-{seq_no}"
    assert hosts.generations(indexed, [indexed[t2]])[t2] == hosts.generations(indexed)[t2] == 1
    step("run.ended", r1_retry, {"outcome": "ok", "dollars": 0.4, "tokens": {"m/input": 10}})
    assert not indexed[t1].open and r1_retry in indexed.subjects
    assert hosts.generations(indexed, [indexed[t2]])[t2] == hosts.generations(indexed)[t2] == 1

    defects_before = dict(indexed.defects)
    _, eff_closed_end = step("run.ended", r1_retry, {"outcome": "ok"})
    _, eff_closed_alive = step("run.alive", r1_retry, {"progress": "late"})
    assert eff_closed_end == [] and eff_closed_alive == [] and dict(indexed.defects) == defects_before

    step("run.ended", "run-does-not-exist", {"outcome": "ok"})
    step("run.alive", "run-does-not-exist", {"progress": "x"})
    step("run.started", "run-does-not-exist", {"stream": "/tmp/none"})
    assert indexed.defects["run.ended:KeyError"] == 1
    assert indexed.defects["run.alive:KeyError"] == 1
    assert indexed.defects["run.started:KeyError"] == 1

    step("run.ended", r_owner, {"outcome": "ok", "dollars": 0.2})
    step("lane.stopped", "lane-a", {"why": "done"})
    step("lane.asked", "lane-a", {"text": "after stop"})
    step("daemon.started", "daemon", {"following": []})
