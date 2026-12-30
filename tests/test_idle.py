from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, pages, reduce, run, spend
from cc_unichat.changes import Approval, Change, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Hold, Lane, Post, Record, Run, State, Task, Wait, until
from cc_unichat.pages import IDLE_GRACE, Idle, ask_activity, stranded_targets
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.cases import QUESTION
from tests.test_reduce import SAID, Story, refusal
from tests.test_run import judge, prompt, publish, react, settle, title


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


def test_a_tell_that_finishes_an_ask_closes_it_with_no_post_so_it_never_strands() -> None:
    story, ask_id, run_id = open_deliverable_story()
    bad = {"kind": "tell", "subject": run_id, "data": {"run": run_id, "text": "x", "done": "ask-9"}}
    assert refusal(story.state, bad) == "--done names an open ask of your lane, not 'ask-9'"
    told = story("tell", run_id, run=run_id, text="priced at +6 lines", done=ask_id)
    assert told == [] and not story.state[ask_id].open
    story("run.ended", run_id, outcome="ok")
    assert f"idle-{ask_id}" not in story.state.subjects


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
        payload = json.loads(prompt(state, starts[0].data))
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
        payload = json.loads(prompt(state, starts[0].data))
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


def test_ordinary_run_alive_heartbeat_skips_idle_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    story, _, run_id = open_deliverable_story(with_context=False)
    monkeypatch.setattr(pages, "stranded_targets", lambda _: pytest.fail("idle scan ran"))
    story.at += 30.0
    story("run.alive", run_id, progress="working", dollars=0.25, tokens={"input": 100})
    assert story.state[run_id].progress == "working" and story.state[run_id].dollars == 0.25


def test_idle_and_settle_bound_to_affected_asks_across_drives_and_old_snapshots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story, ask_a, run_a = open_deliverable_story(deliverable="Ship A", with_context=False)
    story("lane.configured", "lane-other", channel="C2")
    story("lane.asked", "lane-other", text="Other work", deliverable="Ship B")
    ask_b, run_b = f"ask-{story.state.seq}", story.state["lane-other"].run
    assert run_b is not None
    story("lane.asked", "lane-proj", text="Child work", parent=ask_a)
    ask_child = f"ask-{story.state.seq}"
    story("run.ended", run_a, outcome="ok")
    if (run_child := story.state["lane-proj"].run) is not None:
        story("run.ended", run_child, outcome="ok")
    assert story.state[f"idle-{ask_a}"].open

    def filler(tag: str) -> list[Any]:
        return [
            *(Ask(id=f"ask-{tag}-{i}", wait=None, words=f"old {i}", source=f"s-{tag}-{i}", lane="lane-other") for i in range(60)),
            *(Task(id=f"task-{tag}-{i}", wait=None, ask=f"ask-{tag}-{i}", lane="lane-other", brief="old", outcome="ok") for i in range(60)),
            *(Run(id=f"run-{tag}-{i}", wait=None, role="builder", about=f"task-{tag}-{i}", lane="lane-other", outcome="ok") for i in range(60)),
            *(Post(id=f"post-{tag}-{i}", wait=None, about=f"ask-{tag}-{i}", channel="C2", doc=SAID, at=1.0, ref=f"r/{tag}/{i}") for i in range(60)),
            *(Record(id=f"{tag}/QN{i}", wait=None, kind="question", path=f"p/{i}", title="old", status="done", lane="lane-other") for i in range(20)),
        ]

    story.state = story.state.put(*filler("d1"))

    # Second independent drive with its own unrelated history.
    drive2, ask2, run2 = open_deliverable_story(deliverable="Ship Drive 2", with_context=False)
    drive2("run.ended", run2, outcome="ok")
    drive2.state = drive2.state.put(*filler("d2"))
    assert drive2.state[f"idle-{ask2}"].open

    checked: list[str] = []
    real_activity = pages.ask_activity

    def record_activity(state: State, ask: Ask) -> tuple[str, list[str], bool]:
        checked.append(ask.id)
        return real_activity(state, ask)

    def fail_scan(*_: Any, **__: Any) -> Any:
        raise AssertionError("unrelated history traversed")

    monkeypatch.setattr(pages, "ask_activity", record_activity)
    monkeypatch.setattr(pages, "posts_by", fail_scan)

    # 1. Heartbeat on lane-other triggers zero ask_activity evaluations.
    story.at += 10.0
    story("run.alive", run_b, progress="step 1", dollars=0.1, tokens={"input": 50})
    assert checked == []

    # 2. Deliverable change on ask_a evaluates only lane-proj, never lane-other.
    story("ask.deliverable", ask_a, deliverable="Ship A v2")
    assert ask_a in checked and ask_b not in checked
    checked.clear()

    # 3. Direct paths across alternating independent drives and old snapshots never call State.of.
    monkeypatch.setattr(State, "of", fail_scan)
    d1_old, d2_old = story.state, drive2.state
    dec = Decision(id="dec-anc", wait=OWNER, ask=ask_child, lane="lane-proj", doc=QUESTION)
    post_ret = Post(id="post-ret", wait=None, about="dec-anc", channel="C1", doc=QUESTION, at=20.0, returned=("bad",))
    d1_s1 = replace(d1_old.put(dec, post_ret), seq=d1_old.seq + 1)
    assert pages.rejected(d1_s1, dec) is True and ask_a not in reduce.live_by(d1_s1)[1]

    # Switch to drive 2, update then clear deliverable, then switch back to drive 1 and old snapshots.
    d2_v2 = d2_old.put(replace(d2_old[ask2], deliverable="Ship Drive 2 v2"))
    ev2 = Event(d2_v2.seq + 1, drive2.at + 5.0, "ask.deliverable", ask2, {})
    pages.watch_idle(d2_old, d2_v2, ev2, [])
    assert ask2 in checked and ask_b not in checked
    checked.clear()

    d2_s1 = d2_old.put(replace(d2_old[ask2], deliverable=""))
    d2_s2, _ = pages.watch_idle(d2_old, d2_s1, ev2, [])
    assert f"idle-{ask2}" not in d2_s2.subjects and checked == []

    post_ok = replace(post_ret, returned=(), ref="https://acme.slack.com/archives/C1/p99")
    d1_s2 = d1_s1.put(post_ok)
    assert d1_s2.changed(d1_s1) == [post_ok.id]
    assert pages.rejected(d1_s2, dec) is False and {ask_child, ask_a} <= reduce.live_by(d1_s2)[1]

    ev1 = Event(d1_s2.seq + 1, story.at + 5.0, "post.published", post_ok.id, {"ref": post_ok.ref})
    d1_s3, _ = pages.watch_idle(d1_s1, d1_s2, ev1, [])
    assert ask_b not in checked and f"idle-{ask_a}" not in d1_s3.subjects
    checked.clear()

    # Revisit old drive-2 snapshot and old drive-1 snapshot directly with no rebuild.
    assert reduce.waiting(d2_old, d2_old[ask2]) == set() and d2_old[f"idle-{ask2}"].open
    assert f"idle-{ask2}" not in pages.watch_idle(d2_old, d2_s1, ev2, [])[0].subjects
    assert "dec-anc" in reduce.waiting(d1_s3, d1_s3[ask_child])
    d1_s4, _ = reduce.settle(d1_s3, "lane-proj", ev1)
    assert "dec-anc" in d1_s4[ask_child].wait.until
    assert reduce.lane_work(d1_s4)[2]["lane-proj"]

    # Core structural changed(): identical subjects -> [], independent snapshot -> exact diff without fallback.
    same = replace(d1_s4, seq=d1_s4.seq + 1)
    assert same.changed(d1_s4) == []
    out, _ = pages.watch_idle(d1_s4, same, ev1, [])
    assert out is same and checked == []

    cleared = State(dict(d1_old.put(replace(d1_old[ask_a], deliverable="")).subjects))
    assert cleared.changed(d1_old) == [ask_a]
    after_diff, _ = pages.watch_idle(d1_old, cleared, Event(999, story.at + 20.0, "ask.deliverable", ask_a, {}), [])
    assert f"idle-{ask_a}" not in after_diff.subjects


@pytest.mark.anyio
async def test_stranded_drive_notifies_own_operator_once_across_restart_and_suppresses_on_progress(
    tmp_path: Path,
) -> None:
    now, tells, op_starts, cur, streams = [1000.0], [], [], [], {}
    spec = {"deliverable": "Ship release", "items": [{"id": "w", "worker": "builder", "brief": "build"}]}

    async def stub_start(id: str, effect: Effect, st: State) -> Outcome:
        if effect.data["role"] == "operator":
            op_starts.append(dict(effect.data))
        return "run.started", effect.data["run"], {"host": "local", "stream": "/s/stub.jsonl", "pid": 1}

    async def stub_tell(id: str, effect: Effect, st: State) -> Outcome:
        d = dict(effect.data)
        tells.append(d)
        box = d["mail"]
        rec = {
            "kind": d.get("kind", "report"),
            "lane": d["lane"],
            "text": d["text"],
            "seq": len(streams.setdefault(box, [])) + 1,
            "to": [d.get("to") or d["operator"]],
        }
        streams[box].append(rec)
        if f"cci:{box}" in cur[0].state.subjects:
            cur[0].submit("cci.record", f"cci:{box}", rec)
        return "operator.told", d["about"], {}

    async def stub_follow(id: str, effect: Effect, st: State) -> Outcome:
        return "cci.up", f"cci:{effect.data['drive']}", {"attempt": effect.data["attempt"]}

    async def stub_reads(id: str, effect: Effect, st: State) -> Outcome:
        return "cci.read", "cci:ccu", {}

    async def stub_alive(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "ok"}

    execs = {
        **EXECUTORS,
        "cci.follow": stub_follow,
        "cci.reads": stub_reads,
        "operator.tell": stub_tell,
        "run.start": stub_start,
        "run.check": stub_alive,
        "run.follow": stub_alive,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
    }
    db_path = tmp_path / "log.db"

    async def reopen(*, drain: bool = False) -> Daemon:
        d = Daemon(Log(db_path), execs, now=lambda: now[0])
        cur[:] = [d]
        d.started()
        d.resume()
        if drain:
            d.drain()
        await settle(d)
        return d

    d1 = Daemon(Log(db_path), execs, now=lambda: now[0])
    cur[:] = [d1]
    d1.submit("budget.configured", BUDGET, DEFAULT)
    d1.submit("cci.start", "cci:ccu", {})
    asks: dict[str, str] = {}
    for lane, ch in (("lane-a", "C1"), ("lane-b", "C2")):
        d1.submit("lane.configured", lane, {"channel": ch})
        rep = d1.answer({"kind": "drive.started", "subject": lane, "data": {"drive": spec}})
        asks[lane] = rep["ask"]
        w_run = next(r.id for r in d1.state.live(Run) if r.about == rep["tasks"]["w"])
        await settle(d1)
        d1.submit("run.ended", w_run, {"outcome": "ok"})
        await settle(d1)
        c_run = d1.state[lane].run
        assert c_run is not None
        d1.submit("run.ended", c_run, {"outcome": "ok"})
        await settle(d1)
        assert d1.state[f"idle-{asks[lane]}"].open

    ask_a, ask_b = asks["lane-a"], asks["lane-b"]
    now[0] += IDLE_GRACE + 1.0
    d1.drain()
    await settle(d1)
    wake_a, wake_b = d1.state["lane-a"].run, d1.state["lane-b"].run
    assert wake_a and wake_b and tells == [] and op_starts == []
    d1.log.db.close()

    # Restart mid-wake-turn: preserves reported=True without premature notice.
    now[0] += 5.0
    d2 = await reopen()
    assert d2.state[f"idle-{ask_a}"].reported and not d2.state[f"idle-{ask_a}"].notified
    assert tells == [] and op_starts == []

    # Abnormal completion retries without notice; normal unchanged completion notifies only Drive A's operator once.
    now[0] += 5.0
    d2.submit("run.ended", wake_a, {"outcome": "failed", "result": "crash"})
    await settle(d2)
    retry_a = d2.state["lane-a"].run
    assert retry_a and retry_a != wake_a and tells == []

    now[0] += 5.0
    d2.submit("run.ended", retry_a, {"outcome": "ok"})
    await settle(d2)
    assert len(tells) == 1 and tells[0]["mail"] == f"ccu-{ask_a}" and tells[0]["operator"] == f"operator@ccu-{ask_a}"
    assert tells[0]["about"] == ask_a and tells[0]["lane"] == "lane-a"
    assert d2.state[f"idle-{ask_a}"] == Idle(
        id=f"idle-{ask_a}", wait=None, target=ask_a, lane="lane-a", reported=True, notified=True
    )
    assert len(op_starts) == 1 and op_starts[0]["lane"] == "lane-a"

    # Unbound operator turn exiting without progress does not re-arm or loop.
    now[0] += 5.0
    d2.submit("run.ended", op_starts[0]["run"], {"outcome": "ok"})
    await settle(d2)
    if (after_op := d2.state["lane-a"].run) is not None:
        now[0] += 5.0
        d2.submit("run.ended", after_op, {"outcome": "ok"})
        await settle(d2)
    assert len(tells) == 1 and len(op_starts) == 1 and d2.state[f"idle-{ask_a}"].notified

    # Drive B makes meaningful progress during wake turn -> suppresses operator notice.
    d2.submit("decide", ask_b, {"doc": QUESTION})
    await settle(d2)
    assert f"idle-{ask_b}" not in d2.state.subjects
    now[0] += 5.0
    d2.submit("run.ended", wake_b, {"outcome": "ok"})
    await settle(d2)
    assert len(tells) == 1 and len(op_starts) == 1

    # Re-stranding Drive B then pausing drops Idle and suppresses wake/notice across restart.
    dec_b = next(d.id for d in d2.state.live(Decision) if d.ask == ask_b)
    d2.submit("decision.answered", dec_b, {"answer": "Wait for Friday"})
    await settle(d2)
    c_b2 = d2.state["lane-b"].run
    assert c_b2 is not None
    now[0] += 5.0
    d2.submit("run.ended", c_b2, {"outcome": "ok"})
    await settle(d2)
    assert d2.state[f"idle-{ask_b}"].open
    assert "seq" in d2.answer({"kind": "drive.paused", "subject": ask_b, "data": {"why": "holding"}})
    await settle(d2)
    assert f"idle-{ask_b}" not in d2.state.subjects
    d2.log.db.close()

    # Restart after notification and advance past IDLE_GRACE: no repeating timer, no repeat notice, no paused wake.
    now[0] += IDLE_GRACE + 500.0
    d3 = await reopen(drain=True)
    assert len(tells) == 1 and len(op_starts) == 1
    assert d3.state["lane-a"].run is None and d3.state["lane-b"].run is None
    assert d3.state[f"idle-{ask_a}"].notified and not d3.state[f"idle-{ask_a}"].open
    assert f"idle-{ask_b}" not in d3.state.subjects
    assert d3.state.defects == {} and dangling(d3.state) == [] and stalled(d3.state) == []
    assert Log(db_path).replay() == d3.state
    assert Log(db_path).replay(rebuild=True) == d3.state
    d3.log.db.close()


@pytest.mark.anyio
async def test_own_lane_coordinator_guard_preserves_sibling_alerts_handoffs_and_reported_timers_across_restart(
    tmp_path: Path,
) -> None:
    now, tells, owner_starts = [1000.0], [], []
    spec = {"deliverable": "Ship release", "items": [{"id": "w", "worker": "builder", "brief": "build"}]}

    async def stub_start(id: str, effect: Effect, st: State) -> Outcome:
        if effect.data["role"] == "owner":
            owner_starts.append(dict(effect.data))
        return "run.started", effect.data["run"], {"host": "local", "stream": "/s/stub.jsonl", "pid": 1}

    async def stub_tell(id: str, effect: Effect, st: State) -> Outcome:
        tells.append(dict(effect.data))
        return "operator.told", effect.data["about"], {}

    async def stub_alive(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "ok"}

    async def stub_follow(id: str, effect: Effect, st: State) -> Outcome:
        return "cci.up", f"cci:{effect.data['drive']}", {"attempt": effect.data["attempt"]}

    async def stub_reads(id: str, effect: Effect, st: State) -> Outcome:
        return "cci.read", "cci:ccu", {}

    async def stub_judge(id: str, effect: Effect, st: State) -> Outcome:
        q = effect.data["question"]
        ans = {
            "route": {"lane": "lane-a", "channel": "C1"},
            "post": {"waits": False, "breaks": []},
            "advice": {"note": None},
            "picks": {"answer": effect.data.get("answer"), "picked": []},
            "compatible": {"carried": []},
        }
        return "judge.answered", effect.data["about"], {"question": q, **ans.get(q, {})}

    execs = {
        **EXECUTORS,
        "cci.follow": stub_follow,
        "cci.reads": stub_reads,
        "operator.tell": stub_tell,
        "run.start": stub_start,
        "run.check": stub_alive,
        "run.follow": stub_alive,
        "judge": stub_judge,
        "react": react,
        "publish": publish,
        "title": title,
    }
    db_path = tmp_path / "log.db"

    async def reopen(*, drain: bool = False) -> Daemon:
        d = Daemon(Log(db_path), execs, now=lambda: now[0])
        d.started()
        d.resume()
        if drain:
            d.drain()
        await settle(d)
        return d

    d1 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d1.submit("budget.configured", BUDGET, DEFAULT)
    d1.submit("cci.start", "cci:ccu", {})
    asks: dict[str, str] = {}
    for lane, ch in (("lane-a", "C1"), ("lane-b", "C2"), ("lane-c", "C3")):
        d1.submit("lane.configured", lane, {"channel": ch})
        rep = d1.answer({"kind": "drive.started", "subject": lane, "data": {"drive": spec}})
        asks[lane] = rep["ask"]
        w_run = next(r.id for r in d1.state.live(Run) if r.about == rep["tasks"]["w"])
        await settle(d1)
        d1.submit("run.ended", w_run, {"outcome": "ok"})
        await settle(d1)
        c_run = d1.state[lane].run
        assert c_run is not None
        d1.submit("run.ended", c_run, {"outcome": "ok"})
        await settle(d1)
        assert d1.state[f"idle-{asks[lane]}"].open

    ask_a, ask_b, ask_c = asks["lane-a"], asks["lane-b"], asks["lane-c"]

    # 1. True owner-only wait on lane-a with an unrelated sibling worker active on the same lane:
    #    unrelated sibling worker does NOT prevent stranding, wake, or genuine operator notice.
    d1.submit("lane.asked", "lane-a", {"text": "Sibling work"})
    ask_a_sib = f"ask-{d1.state.seq}"
    c_sib = d1.state["lane-a"].run
    assert c_sib is not None
    await settle(d1)
    d1.submit("task", ask_a_sib, {"brief": "unrelated sibling builder", "role": "builder"})
    sib_run = next(r.id for r in d1.state.live(Run) if r.about == f"task-{d1.state.seq}")
    await settle(d1)
    d1.submit("run.ended", c_sib, {"outcome": "ok"})
    await settle(d1)
    assert d1.state[sib_run].open and ask_activity(d1.state, d1.state[ask_a]) == ("stranded", [], False)
    assert d1.state[f"idle-{ask_a}"].open

    now[0] += IDLE_GRACE + 1.0
    d1.drain()
    await settle(d1)
    wake_a, wake_b, wake_c = d1.state["lane-a"].run, d1.state["lane-b"].run, d1.state["lane-c"].run
    assert wake_a and wake_b and wake_c and tells == []
    assert all(d1.state[f"idle-{aid}"] == Idle(id=f"idle-{aid}", wait=None, target=aid, lane=ln, reported=True) for ln, aid in asks.items())

    # lane-a wake ends while sibling worker is STILL running in the same lane ->
    # lane-wide running work defers stranded alert; once sibling work finishes and the sibling-scoped
    # coordinator turn ends leaving lane-a quiet, the deferred stranded alert fires once without being lost.
    now[0] += 5.0
    d1.submit("run.ended", wake_a, {"outcome": "ok"})
    await settle(d1)
    assert tells == [] and not d1.state[f"idle-{ask_a}"].notified and d1.state[sib_run].open
    now[0] += 5.0
    d1.submit("run.ended", sib_run, {"outcome": "ok"})
    await settle(d1)
    c_after_sib = d1.state["lane-a"].run
    assert c_after_sib is not None
    now[0] += 5.0
    d1.submit("run.ended", c_after_sib, {"outcome": "ok"})
    await settle(d1)
    assert len(tells) == 1 and tells[0]["about"] == ask_a and tells[0]["lane"] == "lane-a"
    assert d1.state[f"idle-{ask_a}"].notified

    # Real ask-specific progress clears reported timer so a genuinely new wait later arms normally.
    d1.submit("decide", ask_a, {"doc": QUESTION})
    await settle(d1)
    assert f"idle-{ask_a}" not in d1.state.subjects
    dec_a = next(d.id for d in d1.state.live(Decision) if d.ask == ask_a)
    d1.submit("decision.answered", dec_a, {"answer": "Continue"})
    await settle(d1)
    c_a2 = d1.state["lane-a"].run
    assert c_a2 is not None
    d1.submit("run.ended", c_a2, {"outcome": "ok"})
    await settle(d1)
    assert d1.state[f"idle-{ask_a}"].open

    # 2. Coordinator settles into another (lane-b: unread steer settles into unscoped successor wake_b2;
    #    lane-c: unread sibling ask settles into sibling-scoped successor wake_c2).
    d1.submit("cci.record", "cci:ccu", {"seq": 1, "to": ["lane-b@ccu"], "text": "keep investigating"})
    d1.submit("lane.asked", "lane-c", {"text": "Sibling on lane-c"})
    ask_c_sib = f"ask-{d1.state.seq}"
    await settle(d1)
    now[0] += 5.0
    d1.submit("run.ended", wake_b, {"outcome": "ok"})
    d1.submit("run.ended", wake_c, {"outcome": "ok"})
    await settle(d1)
    wake_b2, wake_c2 = d1.state["lane-b"].run, d1.state["lane-c"].run
    assert wake_b2 and wake_b2 != wake_b and wake_c2 and wake_c2 != wake_c
    assert len(tells) == 1  # NO premature notice on lane-b or lane-c while successor coordinator is running!
    assert d1.state[f"idle-{ask_b}"] == Idle(id=f"idle-{ask_b}", wait=None, target=ask_b, lane="lane-b", reported=True)
    assert d1.state[f"idle-{ask_c}"] == Idle(id=f"idle-{ask_c}", wait=None, target=ask_c, lane="lane-c", reported=True)

    # 3. Direct check: coordinator already running or queued (ln.pending or held owner Run, even when scoped to
    #    another ask so ask_activity still reports "stranded") suppresses notice without mutating or rearming Idle.
    for tag, patch_lane in (
        (
            "queued-pending",
            lambda st: st.put(
                replace(st["lane-b"], run=None, pending=(999,), asks=frozenset({"ask-other"})),
                replace(st[wake_b2], wait=None, outcome="ok", finished=now[0]),
            ),
        ),
        (
            "queued-held",
            lambda st: st.put(
                replace(
                    st[wake_b2],
                    asks=frozenset({"ask-other"}),
                    held={"run": wake_b2, "role": "owner", "lane": "lane-b"},
                )
            ),
        ),
        ("already-running", lambda st: st.put(replace(st[wake_b2], asks=frozenset({"ask-other"})))),
    ):
        before_s = d1.state.put(replace(d1.state[wake_b], wait=Wait(deadline=now[0] + 60.0), outcome=None, finished=None))
        after_s = patch_lane(d1.state)
        by_id = pages.stranded_for(after_s, (ask_b,))
        assert by_id[f"idle-{ask_b}"][1] == "stranded", tag
        ev = Event(after_s.seq + 1, now[0], "run.ended", wake_b, {"outcome": "ok"})
        assert pages.stranded_notices(before_s, after_s, ev, by_id, set()) == ([], []), tag

    # 4. End lane-c's sibling-scoped successor (ask_c_sib only) and restart mid-handoff for lane-b:
    #    reported Idle timers survive coordinator handoffs and restart without rearming or spawning new wakes,
    #    while lane-a's genuinely new wait still fires normally.
    d1.submit("run.ended", wake_c2, {"outcome": "ok"})
    await settle(d1)
    assert d1.state["lane-c"].run is None and d1.state["lane-c"].pending == ()
    assert d1.state[f"idle-{ask_c}"] == Idle(id=f"idle-{ask_c}", wait=None, target=ask_c, lane="lane-c", reported=True)
    starts_before_restart = len(owner_starts)
    d1.log.db.close()

    now[0] += IDLE_GRACE + 100.0
    d2 = await reopen(drain=True)
    assert d2.state[f"idle-{ask_b}"] == Idle(id=f"idle-{ask_b}", wait=None, target=ask_b, lane="lane-b", reported=True)
    assert d2.state[f"idle-{ask_c}"] == Idle(id=f"idle-{ask_c}", wait=None, target=ask_c, lane="lane-c", reported=True)
    assert d2.state["lane-c"].run is None and len(tells) == 1
    assert any(s["lane"] == "lane-a" for s in owner_starts[starts_before_restart:])
    assert not any(s["lane"] in ("lane-b", "lane-c") for s in owner_starts[starts_before_restart:])

    # When lane-b's unscoped successor finally ends leaving ask-b stranded and lane-b quiet -> notifies once!
    now[0] += 5.0
    d2.submit("run.ended", wake_b2, {"outcome": "ok"})
    await settle(d2)
    assert len(tells) == 2 and tells[1]["about"] == ask_b and tells[1]["lane"] == "lane-b"
    assert d2.state[f"idle-{ask_b}"] == Idle(
        id=f"idle-{ask_b}", wait=None, target=ask_b, lane="lane-b", reported=True, notified=True
    )
    assert d2.state.defects == {} and dangling(d2.state) == [] and stalled(d2.state) == []
    assert Log(db_path).replay() == d2.state
    assert Log(db_path).replay(rebuild=True) == d2.state
    d2.log.db.close()


def test_stranded_alert_waits_for_lane_queued_work_and_emits_once_per_drive_for_multiple_asks() -> None:
    st = State(seq=10).put(
        Lane(id="lane-a", wait=None, channel="C1"),
        Ask(id="ask-1", wait=OWNER, words="drive", source="ask-1", lane="lane-a", deliverable="Ship A", mail="ccu-ask-1", operator="operator"),
        Ask(id="ask-2", wait=OWNER, words="old ask", source="C1/2", lane="lane-a", deliverable="Ship B"),
        Ask(id="ask-q", wait=OWNER, words="queued ask", source="C1/3", lane="lane-a"),
        Idle(id="idle-ask-1", wait=None, target="ask-1", lane="lane-a", reported=True),
        Idle(id="idle-ask-2", wait=None, target="ask-2", lane="lane-a", reported=True),
        Hold(id="hold-cap", wait=OWNER, why="cap"),
        Task(id="task-q", wait=Wait(until=frozenset({"hold-cap"})), ask="ask-q", lane="lane-a", brief="queued work", role="builder"),
        Run(id="run-coord", wait=Wait(deadline=200.0), role="owner", about="lane-a", lane="lane-a", asks=frozenset({"ask-1", "ask-2"})),
    )
    ended = st.put(replace(st["run-coord"], wait=None, outcome="ok", finished=150.0))
    ev = Event(11, 150.0, "run.ended", "run-coord", {"outcome": "ok"})
    by_id = pages.stranded_for(ended, ("ask-1", "ask-2"))
    assert by_id["idle-ask-1"][1] == "stranded" and by_id["idle-ask-2"][1] == "stranded"

    # Queued task in the same lane suppresses stranded operator alert even when no worker is running.
    assert pages.stranded_notices(st, ended, ev, by_id, set()) == ([], [])

    # Once queued work is gone, two stranded asks in the same drive emit ONE alert covering both and mark both notified.
    quiet = ended.put(replace(ended["task-q"], wait=None, outcome="ok"))
    idles, notices = pages.stranded_notices(st, quiet, ev, pages.stranded_for(quiet, ("ask-1", "ask-2")), set())
    assert {i.id for i in idles} == {"idle-ask-1", "idle-ask-2"} and all(i.notified for i in idles)
    assert len(notices) == 1 and notices[0].kind == "operator.tell"
    assert "ask-1, ask-2" in notices[0].data["text"] and notices[0].data["mail"] == "ccu-ask-1"

    # A brand-new stranding incident later is NOT permanently suppressed by stale notified idles.
    after_one = quiet.put(
        *idles,
        Ask(id="ask-3", wait=OWNER, words="third", source="C1/4", lane="lane-a", deliverable="Ship C"),
        Idle(id="idle-ask-3", wait=None, target="ask-3", lane="lane-a", reported=True),
        Run(id="run-coord-2", wait=None, role="owner", about="lane-a", lane="lane-a", outcome="ok", finished=160.0),
    )
    before_two = after_one.put(replace(after_one["run-coord-2"], wait=Wait(deadline=220.0), outcome=None, finished=None))
    ev2 = Event(12, 160.0, "run.ended", "run-coord-2", {"outcome": "ok"})
    idles2, notices2 = pages.stranded_notices(before_two, after_one, ev2, pages.stranded_for(after_one, ("ask-3",)), set())
    assert len(idles2) == 1 and idles2[0].id == "idle-ask-3" and idles2[0].notified
    assert len(notices2) == 1 and notices2[0].data["about"] == "ask-3"
