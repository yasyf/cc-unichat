from __future__ import annotations

import asyncio
import json
import re
import sqlite3
import time
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, clock, log, reduce, run, web
from cc_unichat.changes import Approval, Change, PastQueue
from cc_unichat.context import Pending
from cc_unichat.curate import Curation
from cc_unichat.daemon import Daemon
from cc_unichat.intake import Follower, Heard, Transport
from cc_unichat.log import Log, StateError
from cc_unichat.meta import Defect
from cc_unichat.model import (
    OWNER,
    Ask,
    Decision,
    Lane,
    Post,
    Record,
    Release,
    Ruling,
    Run,
    State,
    Subject,
    Task,
    Undo,
    Wait,
    until,
)
from cc_unichat.pages import Page
from cc_unichat.spend import BUDGET, DEFAULT, Budget, Raise
from tests import schema
from tests.walk import walk


def fold(log: Log) -> State:
    state = State()
    for event in log.events():
        state, _ = reduce.reduce(state, event)
    return state


def test_replay_rebuilds_the_live_state_and_emits_no_effects(tmp_path: Path) -> None:
    events = Log(tmp_path / "log.db")
    state, outbox = events.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    assert [id for id, _ in outbox] == ["1.0", "1.1", "1.2"]
    state, _ = events.append(state, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}, done="1.1")
    state, _ = events.append(state, 3.0, "task", "ask-1", {"brief": "build", "needs": {"cpu": 8}})
    reopened = Log(tmp_path / "log.db")
    assert reopened.replay() == state
    assert [(id, effect.kind) for id, effect in reopened.pending()] == [
        ("1.0", "react"),
        ("1.2", "title"),
        ("2.0", "run.start"),
        ("3.0", "run.start"),
        ("3.1", "title"),
    ]


def test_a_rebuild_drops_deadlines_history_never_fired_so_it_runs_no_past_effect(tmp_path: Path) -> None:
    events = Log(tmp_path / "log.db")
    state, _ = events.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}, done="1.1")
    state, _ = events.append(state, 3.0, "task", "ask-1", {"brief": "build"})
    state, _ = events.append(state, 5000.0, "owner.said", "C1/2.0", {"text": "later", "channel": "C1"})
    assert [id for _, id in clock.deadlines(state)] == ["run-2", "run-3", "ask-4"]

    rebuilt = Log(tmp_path / "log.db").replay(rebuild=True)

    assert clock.deadlines(rebuilt) == clock.deadlines(state)[2:]
    assert rebuilt["run-2"].wait is None and rebuilt["run-3"].wait is None
    assert Log(tmp_path / "log.db").replay() == rebuilt


def test_a_rebuild_starts_no_side_run_for_a_message_history_already_answered(tmp_path: Path) -> None:
    events = Log(tmp_path / "log.db")
    state, _ = events.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}, done="1.1")
    state, _ = events.append(state, 3.0, "run.started", "run-2", {"stream": "/s/2.jsonl", "pid": 7})
    state, _ = events.append(state, 4.0, "owner.said", "C1/2.0", {"text": "and this", "channel": "C1"})
    state, _ = events.append(state, 5.0, "judge.answered", "ask-4", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 6.0, "owner.said", "C1/4.0", {"text": "and that", "channel": "C1"})
    state, _ = events.append(state, 7.0, "judge.answered", "ask-6", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 8.0, "run.started", "run-7", {"stream": "/s/7.jsonl", "pid": 8})
    state, _ = events.append(state, 9.0, "tell", "run-7", {"text": "he overruled the card"})
    state, _ = events.append(state, 10.0, "run.ended", "run-7", {"outcome": "ok", "result": "told him"})
    state, _ = events.append(state, 5000.0, "owner.said", "C1/5.0", {"text": "later", "channel": "C1"})
    assert state["ask-4"].front == "run-5" and state["run-5"].role == "side"

    rebuilt = Log(tmp_path / "log.db").replay(rebuild=True)

    assert "run-5" not in rebuilt.subjects and rebuilt["ask-4"].front is None and rebuilt["ask-4"].wait is None
    assert rebuilt["run-7"] == replace(state["run-7"], wait=None) and rebuilt["run-2"].inbox == (4, 6, 9)
    assert not rebuilt.defects


def test_a_failed_append_rolls_back_so_the_next_append_takes_its_place(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events = Log(tmp_path / "log.db")

    def broken(state: State, event: object) -> None:
        raise RuntimeError("an after hook failed")

    monkeypatch.setattr(log, "reduce", broken)
    with pytest.raises(RuntimeError):
        events.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "lost", "channel": "C1"})
    monkeypatch.undo()
    assert log.read_state(events.db) is None
    state, _ = events.append(State(), 2.0, "owner.said", "C1/2.0", {"text": "ship it", "channel": "C1"})
    assert state.seq == 1
    assert [(e.seq, e.subject) for e in Log(tmp_path / "log.db").events()] == [(1, "C1/2.0")]
    assert Log(tmp_path / "log.db").replay() == state


@pytest.mark.anyio
async def test_cascade_under_reducer_change_keeps_every_live_subject_identical_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "log.db"
    events, state = Log(db_path), State()

    def step(kind: str, subject: str, data: dict[str, Any], at: float = 100.0) -> None:
        nonlocal state
        state, _ = events.append(state, at, kind, subject, data)

    v1_budget = DEFAULT | {"caps": 1}
    step("budget.configured", BUDGET, v1_budget)
    step("owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "ship feature", "channel": "C1"})
    step("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    step("task", "ask-2", {"brief": "build feature", "role": "builder"})
    slot_run = next(r.id for r in state.live(Run) if r.about == "task-4")
    step("run.started", slot_run, {"host": "box-1", "stream": "/s/slot.jsonl", "pid": 11})

    # Version 1 tallies a false deadline.fired:KeyError defect twice, spawning an ask and a task on lane-meta.
    step("deadline.fired", "post-missing", {"deadline": 50.0})
    defect = next(iter(state.of(Defect)))
    step("judge.answered", defect.id, {"question": "defect", "cluster": "new"})
    step("deadline.fired", "post-missing", {"deadline": 60.0})
    defect_ask = next(a for a in state.of(Ask) if a.source == defect.id)
    defect_task = next(t for t in state.of(Task) if t.ask == defect_ask.id)
    defect_run = next(r for r in state.live(Run) if r.about == defect_task.id)
    assert defect_task.wait == until(defect_run.id)

    step("lane.asked", "lane-meta", {"text": "competing upkeep"})
    competing_ask = next(a for a in state.of(Ask) if a.words == "competing upkeep")
    step("task", competing_ask.id, {"brief": "competing work", "role": "builder"})
    competing_task = next(t for t in state.of(Task) if t.ask == competing_ask.id)
    assert competing_task.wait == until(defect_run.id)

    # Titles land on the defect ask, defect task, and product ask.
    step("titled", defect_ask.id, {"title": "Fix missing post KeyError", "text": defect_ask.words})
    step("titled", defect_task.id, {"title": "Investigate deadline KeyError", "text": defect_task.brief})
    step("titled", "ask-2", {"title": "Ship feature", "text": "ship feature"})

    step("run.ended", slot_run, {"outcome": "ok"})
    assert competing_task.id in state.subjects and state[competing_task.id].wait == until(defect_run.id)
    step("run.started", defect_run.id, {"host": "box-2", "stream": "/s/defect.jsonl", "pid": 22})
    head = "a" * 40
    step("change.reported", "o/r#163", {"run": defect_run.id, "head": head})
    step(
        "change.read",
        "o/r#163",
        {
            "asked": head,
            "head": head,
            "title": "fix: stop KeyError",
            "body": "fixes it",
            "state": "open",
            "base": "main",
            "branch": "fix-keyerror",
            "files": ["a.py"],
            "comments": [],
            "checks": {"ci": "success"},
        },
    )
    step("change.graded", "o/r#163", {"head": head, "read": head, "kind": None, "verdict": "green"})

    before_restart = state
    assert before_restart[defect_ask.id].title == "Fix missing post KeyError"
    assert before_restart[defect_task.id].title == "Investigate deadline KeyError"
    assert before_restart["o/r#163"].run == defect_run.id

    # Version 2 changes the reducer so deadline.fired on a missing subject is a no-op (no defect tallied).
    v1_fired = reduce.HANDLERS["deadline.fired"]

    def v2_fired(s: State, event: Any) -> Any:
        return (s, []) if event.subject not in s.subjects else v1_fired(s, event)

    monkeypatch.setitem(reduce.HANDLERS, "deadline.fired", v2_fired)

    # Control: a full replay from scratch under version 2 rewrites history and triggers the cascade.
    full_v2 = State()
    for ev in Log(db_path).events():
        full_v2, _ = reduce.reduce(full_v2, ev)
    assert defect_ask.id not in full_v2.subjects
    assert defect_task.id not in full_v2.subjects
    assert any(r.about == competing_task.id for r in full_v2.of(Run))
    assert "o/r#163" not in full_v2.subjects
    assert "change.reported:PermissionError" in full_v2.defects

    # Restart under version 2 loads persisted state: every subject is identical to before the restart.
    run.SENT.clear()
    restarted = Daemon(Log(db_path), {}, now=lambda: 200.0, replay=run.replay_remembering_sent)
    assert restarted.state == before_restart
    assert restarted.state[defect_ask.id].words == before_restart[defect_ask.id].words
    assert restarted.state[defect_ask.id].title == "Fix missing post KeyError"
    assert restarted.state[defect_task.id].title == "Investigate deadline KeyError"
    assert restarted.state[competing_task.id].wait == until(defect_run.id)
    assert restarted.state["o/r#163"] == before_restart["o/r#163"]
    assert restarted.state["lane-meta"] == before_restart["lane-meta"]
    assert restarted.state["lane-a"] == before_restart["lane-a"]
    assert {"lane-a", "lane-meta"} <= set(run.SENT)

    # New events after restart run under version 2's reducer without touching past subjects.
    restarted.submit("deadline.fired", "post-missing-again", {"deadline": 150.0})
    if restarted.timer:
        restarted.timer.cancel()
    assert restarted.state.defects == before_restart.defects
    assert restarted.state[defect_ask.id] == before_restart[defect_ask.id]
    assert restarted.state["o/r#163"] == before_restart["o/r#163"]


def test_first_start_without_subjects_table_folds_once_and_persists_state_and_sent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "log.db"
    events = Log(db_path)
    state, _ = events.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 3.0, "deadline.fired", "missing-subject", {"deadline": 1.0})
    expected_sent = events.sent()
    events.db.close()

    # Simulate a pre-upgrade log.db with only events and outbox tables.
    with sqlite3.connect(db_path) as raw:
        raw.execute("drop table subjects")
        raw.execute("drop table state")

    migrated = Log(db_path)
    assert log.read_state(migrated.db) is None
    loaded = run.replay_remembering_sent(migrated)
    assert loaded == state
    assert run.SENT == expected_sent
    assert log.read_state(migrated.db) == state

    # A subsequent start reads the persisted table and never invokes reduce.
    monkeypatch.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("replayed past seq")))
    run.SENT.clear()
    restarted = run.replay_remembering_sent(Log(db_path))
    assert restarted == state
    assert run.SENT == expected_sent


def test_startup_replays_only_events_after_persisted_seq(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "log.db"
    events = Log(db_path)
    state, _ = events.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})

    # Append tail events directly to the events table after persisted seq=2.
    tail = [
        (3.0, "task", "ask-1", json.dumps({"brief": "tail task", "role": "research"})),
        (4.0, "ruling", "lane-a", json.dumps({"words": "keep it fast"})),
    ]
    events.db.executemany("insert into events (at, kind, subject, data) values (?, ?, ?, ?)", tail)

    seen: list[int] = []
    real_reduce = log.reduce

    def spy(s: State, ev: Any) -> Any:
        seen.append(ev.seq)
        return real_reduce(s, ev)

    monkeypatch.setattr(log, "reduce", spy)
    reopened = Log(db_path)
    caught_up = reopened.replay()
    assert seen == [3, 4]
    assert caught_up.seq == 4
    assert "task-3" in caught_up.subjects and "ruling-4" in caught_up.subjects

    full = State()
    for ev in reopened.events():
        full, _ = real_reduce(full, ev)
    assert caught_up == full
    assert log.read_state(reopened.db) == full


def test_unknown_fields_are_dropped_and_missing_fields_take_dataclass_defaults(tmp_path: Path) -> None:
    db_path = tmp_path / "log.db"
    events = Log(db_path)
    state, _ = events.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    row_data = json.loads(events.db.execute("select data from subjects where id = 'ask-1'").fetchone()[0])
    row_data["removed_legacy_field"] = {"nested": [1, 2, 3]}
    for omitted in ("doing", "deleted", "priorities", "title"):
        row_data.pop(omitted, None)
    events.db.execute("update subjects set data = ? where id = 'ask-1'", (json.dumps(row_data),))

    loaded = Log(db_path).replay()
    assert loaded == state
    ask = loaded["ask-1"]
    assert (ask.doing, ask.deleted, ask.priorities, ask.title) == ("", False, (), None)


def test_dropped_subjects_are_deleted_from_subjects_table(tmp_path: Path) -> None:
    db_path = tmp_path / "log.db"
    events = Log(db_path)
    state, _ = events.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "first", "channel": "C1", "frame": "f1"})
    assert "heard:f1" in state.subjects
    state, _ = events.append(state, 20000.0, "owner.said", "C1/2.0", {"text": "later", "channel": "C1", "frame": "f2"})
    assert "heard:f1" not in state.subjects and "heard:f2" in state.subjects
    ids = {r[0] for r in events.db.execute("select id from subjects")}
    assert "heard:f1" not in ids and "heard:f2" in ids
    assert Log(db_path).replay() == state


@pytest.mark.anyio
async def test_persisted_sent_baseline_keeps_warm_owner_resume_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "SENT", {})
    seen: list[tuple[list[str], bytes]] = []
    monkeypatch.setattr(run, "detach", lambda argv, stream, body, *a, **kw: (seen.append((argv, body)), 7)[1])
    db_path = tmp_path / "log.db"
    events, state = Log(db_path), State()
    now = time.time()
    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a"}),
    ):
        state, outbox = events.append(state, now, kind, subject, data)
    [first] = [e for _, e in outbox if e.kind == "run.start"]
    state, _ = events.append(state, now, "task", "ask-2", {"brief": "work", "role": "research"})
    kind, subj, started = await run.start("3.0", first, state)
    state, _ = events.append(state, now, kind, subj, started)
    state, _ = events.append(state, now, "run.ended", first.data["run"], {"outcome": "ok", "session": "s-warm"})

    # Simulate a daemon restart without replaying history.
    run.SENT.clear()
    restarted_log = Log(db_path)
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("replayed past seq")))
        restarted_state = run.replay_remembering_sent(restarted_log)
    assert restarted_state == state
    assert "lane-a" in run.SENT and run.SENT["lane-a"][0] == first.data["run"]

    ping = {"kind": "report", "text": "ping", "seq": 1, "to": ["lane-a"]}
    restarted_state, outbox = restarted_log.append(restarted_state, now + 5.0, "cci.record", "cci:ccu", ping)
    [second] = [e for _, e in outbox if e.kind == "run.start"]
    seen.clear()
    assert (await run.start("6.0", second, restarted_state))[0] == "run.started"
    argv, raw = seen[0]
    payload = json.loads(raw)
    assert argv[-3:] == ["resume", "s-warm", "-"]
    assert "projection" not in payload


def test_every_subject_subclass_and_walk_states_round_trip_through_sqlite(tmp_path: Path) -> None:
    samples: list[Subject] = [
        Lane(
            id="lane-1",
            wait=Wait(until=frozenset({"run-1"}), deadline=12.5, owner=False),
            channel="C1",
            rank=1,
            run="run-1",
            pending=(1, 2),
            held=(3,),
            asks=frozenset({"ask-1"}),
            model="opus",
            context="o/r:ctx/p",
            indexed="abc",
            brief="b",
            ledger=("l1", "l2"),
            briefed=1,
            curated=5.0,
            parent="lane-0",
        ),
        Ask(
            id="ask-1",
            wait=OWNER,
            title="T",
            words="hi",
            source="C1/1",
            lane="lane-1",
            project="p",
            priorities=("p1",),
            front="run-f",
            about="dec-1",
            deleted=False,
            parent="ask-0",
            brief="br",
        ),
        Task(
            id="task-1",
            wait=until("run-1"),
            ask="ask-1",
            lane="lane-1",
            brief="do it",
            needs={"cpu": 4, "batch": True},
            group="g1",
            rank=1,
            role="implement",
            repo="o/r",
            effort="xhigh",
            outcome=None,
            why=None,
        ),
        Decision(
            id="dec-1",
            wait=Wait(owner=True, deadline=99.0),
            ask="ask-1",
            lane="lane-1",
            doc={"title": "Pick?", "blocks": [{"kind": "options", "options": [{"label": "A"}]}]},
            answer="A",
            picked=("A",),
        ),
        Post(
            id="post-1",
            wait=None,
            about="ask-1",
            channel="C1",
            doc={"blocks": [{"kind": "text", "text": "ok"}]},
            at=1.5,
            to="https://x/p1",
            ref="https://x/p2",
            drawn="h",
            tries=2,
            gone=False,
            done=True,
            draft=False,
            broadcast=True,
            returned=("fix",),
            needs=True,
            folded=False,
            kept=True,
            supersedes="post-0",
        ),
        Run(
            id="run-1",
            wait=Wait(deadline=10.0),
            role="owner",
            about="lane-1",
            lane="lane-1",
            host="local",
            workspace="ws",
            attach=["a", "b"],
            model="opus",
            tokens={"opus/input": 100},
            dollars=0.25,
            progress="working",
            outcome=None,
            stream="/s/1.jsonl",
            pid=42,
            session="s1",
            started=1.0,
            finished=None,
            held={"events": [1, 2]},
            lapses=1,
            result="ok",
            asks=frozenset({"ask-1"}),
            context=1200,
        ),
        Release(id="rel-1", wait=Wait(deadline=20.0), stream="/s/1.jsonl"),
        Ruling(id="rul-1", wait=None, words="always", scope="lane-1", at=2.0, supersedes="rul-0", source="ask-1"),
        Record(
            id="p/RL001",
            wait=None,
            kind="ruling",
            path="ctx/p/RL001.md",
            title="Rule",
            status="open",
            cites=("p/CH01",),
            lane="lane-1",
            commit="deadbeef",
            repo="o/r",
            pr=7,
            run="run-1",
        ),
        Budget(
            id="budget",
            wait=Wait(deadline=86400.0),
            ceilings={"0": 100.0, "2": 50.0},
            meta=0.15,
            zone="UTC",
            caps={"2": 5},
        ),
        Raise(
            id="dec-2",
            wait=OWNER,
            ask="ask-1",
            lane="lane-1",
            doc={"title": "Raise?"},
            key="2",
            day="2026-12-08",
            amount=50.0,
            label="Raise $50 today",
        ),
        Change(
            id="o/r#1",
            wait=OWNER,
            repo="o/r",
            number=1,
            ask="ask-1",
            lane="lane-1",
            head="a" * 40,
            active=5.0,
            run="run-1",
            title="PR",
            body="body",
            base="main",
            branch="feat",
            files=("a.py",),
            comments=("lgtm",),
            checks={"ci": "success"},
            reviewed=({"state": "APPROVED"},),
            lead={"headline": "hi"},
            stored=("db.py",),
            tap={"seq": 9, "at": 4.0},
            heard=frozenset({"g1"}),
        ),
        Approval(id="o/r#1@aaaaaaa", wait=OWNER, ask="ask-1", lane="lane-1", doc={}, change="o/r#1"),
        PastQueue(
            id="o/r#1@aaaaaaa.past", wait=OWNER, ask="ask-1", lane="lane-1", doc={}, change="o/r#1", head="a" * 40
        ),
        Defect(id="defect-1.0", wait=None, signatures=("a:KeyError", "b:ValueError"), tasked=2, ask="ask-1"),
        Page(
            id="page-1",
            wait=None,
            about="lane-1",
            lane="lane-1",
            title="P",
            at=3.0,
            blocks=({"kind": "text", "text": "x"},),
            post="post-1",
            head={"summary": "s"},
        ),
        Pending(
            id="ctx-op-1",
            wait=None,
            op="context.write",
            repo="o/r",
            lane="lane-1",
            record="p/RL001",
            path="ctx/p/RL001.md",
            records=(("p/RL001", "ctx/p/RL001.md"), ("p/RL002", "ctx/p/RL002.md")),
            error="",
        ),
        Curation(id="curate-lane-1", wait=Wait(deadline=50.0), lane="lane-1"),
        Follower(id="cci:ccu", wait=None, attempt=2, tries=1, up=4.0, cursor=99),
        Transport(id="transport", wait=None, attempt=1, tries=0, up=5.0, cursor=0, error="eof", lost=3.0),
        Heard(id="heard:f1", wait=None, kind="owner.said", at=6.0),
        Undo(id="undo-dec-1", wait=Wait(deadline=600.0), decision="dec-1"),
    ]
    kinds = log.kinds().items()
    concrete = {name for name, cls in kinds if cls is not Subject and cls.__module__.startswith("cc_unichat.")}
    assert {type(s).__name__ for s in samples} == concrete

    target = State(MappingProxyType({s.id: s for s in samples}), 42, MappingProxyType({"x:Err": 3}))
    db_path = tmp_path / "all.db"
    events = Log(db_path)
    events.db.execute("begin immediate")
    with events.db:
        events.persist(State(), target, {}, full=True)
    loaded = log.read_state(Log(db_path).db)
    assert loaded == target
    assert all(type(loaded[s.id]) is type(s) for s in samples)

    # Full SQLite persistence matches full replay (including subject insertion order) across random property walks.
    for seed in range(5):
        walk_db = tmp_path / f"walk-{seed}.db"
        wlog, wstate = Log(walk_db), State()
        for expected, ev, _ in walk(seed, 50):
            wstate, _ = wlog.append(wstate, ev.at, ev.kind, ev.subject, ev.data)
            assert wstate == replace(expected, seq=wstate.seq)
        replayed, folded = Log(walk_db).replay(), fold(Log(walk_db))
        assert replayed == wstate and list(replayed.subjects) == list(wstate.subjects)
        assert folded == wstate and list(folded.subjects) == list(wstate.subjects)


def drop_field(db: sqlite3.Connection, subject_id: str, field: str) -> None:
    row_data = json.loads(db.execute("select data from subjects where id = ?", (subject_id,)).fetchone()[0])
    row_data.pop(field, None)
    assert db.execute("update subjects set data = ? where id = ?", (json.dumps(row_data), subject_id)).rowcount == 1


def mutate_schema(db: sqlite3.Connection, kind: str, field: str, typ: str) -> int:
    saved = json.loads(db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved[kind][field] = typ
    return db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved),)).rowcount


def run_cli_daemon(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    (tmp_path / "config.toml").write_text('[owner]\nuser = "U1"\n')
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "remember_secrets", lambda: asyncio.sleep(0, result=[]))
    monkeypatch.setattr(web.Web, "listen", lambda *_, **__: asyncio.sleep(0, result=[]))
    return CliRunner().invoke(cli.main, ["daemon"])


@pytest.mark.parametrize(
    ("corrupt", "expected_pattern"),
    [
        pytest.param(
            lambda db: db.execute("update subjects set kind = 'RenamedAsk' where id = 'ask-2'").rowcount,
            r"RenamedAsk",
            id="renamed-kind",
        ),
        pytest.param(
            lambda db: drop_field(db, "ask-2", "words") or 1,
            r"Ask.*words",
            id="new-required-field",
        ),
        pytest.param(
            lambda db: db.execute("update subjects set data = '{corrupt' where id = 'ask-2'").rowcount,
            r"Ask ask-2",
            id="corrupt-json",
        ),
        pytest.param(
            lambda db: (
                db.execute(
                    "update subjects set data = ? where id = 'task-4'",
                    (
                        json.dumps(
                            {
                                "id": "task-4",
                                "wait": None,
                                "ask": "ask-2",
                                "lane": "lane-a",
                                "brief": "x",
                                "needs": {"~s": [{}]},
                            }
                        ),
                    ),
                ).rowcount
            ),
            r"Task\.needs",
            id="unescaped-set-tag",
        ),
        pytest.param(
            lambda db: db.execute("update state set value = '123' where key like 'sent:%'").rowcount,
            r"sent:lane-a",
            id="corrupt-sent",
        ),
        pytest.param(
            lambda db: mutate_schema(db, "Task", "rank", "str"),
            r"Task\.rank",
            id="schema-type-change",
        ),
        pytest.param(
            lambda db: db.execute("update state set value = 'null' where key = 'schema'").rowcount,
            r"metadata invalid",
            id="invalid-schema",
        ),
    ],
)
def test_unloadable_saved_state_refuses_to_start_without_refolding(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    corrupt: Any,
    expected_pattern: str,
) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "log.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 4.0, "task", "ask-2", {"brief": "work", "role": "research"})
    assert events.sent()
    assert corrupt(events.db) >= 1
    before_events = len(events.events())
    events.db.close()

    monkeypatch.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
    with pytest.raises(StateError, match=expected_pattern):
        Daemon(Log(db_path), {}, now=lambda: 100.0, replay=run.replay_remembering_sent)

    result = run_cli_daemon(tmp_path, monkeypatch)
    assert result.exit_code == 1
    err_lines = [line for line in result.stderr.splitlines() if line.startswith("Error:")]
    assert len(err_lines) == 1 and "Traceback" not in result.stderr
    assert re.search(expected_pattern, err_lines[0])
    assert len(Log(db_path).events()) == before_events


def test_saved_state_without_schema_row_loads_cleanly_and_seeds_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "live.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    expected_sent = events.sent()
    assert events.db.execute("delete from state where key = 'schema'").rowcount == 1
    events.db.close()

    monkeypatch.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
    reopened = Log(db_path)
    loaded = run.replay_remembering_sent(reopened)
    assert loaded == state
    assert run.SENT == expected_sent
    raw_schema = reopened.db.execute("select value from state where key = 'schema'").fetchone()
    assert raw_schema is not None and json.loads(raw_schema[0]) == log.schema()
    reopened.db.close()


def assert_schema(recorded: Mapping[str, Mapping[str, Mapping[str, Any]]], live: schema.Schema) -> None:
    errors, added = schema.check(recorded, live)
    assert not errors, "incompatible saved-state schema change:\n" + "\n".join(errors)
    if added:
        warnings.warn(
            f"saved-state schema has new defaulted additions ({', '.join(added)}); "
            "refresh tests/schema.json with: uv run python -m tests.schema",
            UserWarning,
            stacklevel=2,
        )


def test_saved_state_schema_matches_recorded_schema(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    recorded = json.loads(schema.PATH.read_text())
    live = schema.current()
    assert_schema(recorded, live)

    # Type change and shape change both fail.
    changed_type = {**live, "Task": {**live["Task"], "rank": {"type": "str", "default": True}}}
    with pytest.raises(AssertionError, match=r"Task\.rank: type changed"):
        assert_schema(recorded, changed_type)

    # A type change covered by log.MIGRATE passes check() and records the new type on refresh().
    with monkeypatch.context() as mp:
        mp.setitem(log.MIGRATE, ("Task", "rank"), str)
        assert_schema(recorded, changed_type)

        @dataclass(frozen=True, kw_only=True)
        class MigratedRankTask:
            id: str
            wait: Wait | None
            title: str | None = None
            ask: str
            lane: str
            brief: str
            needs: Mapping[str, Any] = field(default_factory=dict)
            group: str | None = None
            rank: str = "2"
            role: str = "builder"
            repo: str | None = None
            effort: str | None = None
            outcome: str | None = None
            why: str | None = None
            advances: str = ""
            pick: str = ""

        migrated_copy = tmp_path / "migrated-schema.json"
        migrated_copy.write_text(schema.PATH.read_text())
        migrated = schema.refresh(migrated_copy, log.kinds() | {"Task": MigratedRankTask})
        assert migrated["Task"]["rank"] == {"type": "str", "default": True}

    changed_shape = {**live, "Run": {**live["Run"], "attach": {"type": "tuple[str, ...] | None", "default": True}}}
    with pytest.raises(AssertionError, match=r"Run\.attach: type changed"):
        assert_schema(recorded, changed_shape)

    # Dropping a default on an existing defaulted field fails.
    dropped_default = {**live, "Task": {**live["Task"], "rank": {"type": "int", "default": False}}}
    with pytest.raises(AssertionError, match=r"Task\.rank: default removed"):
        assert_schema(recorded, dropped_default)

    # Renaming or removing a saved subject class fails.
    removed_class = {k: v for k, v in live.items() if k != "Task"} | {"Job": live["Task"]}
    with pytest.raises(AssertionError, match=r"Task: subject class removed or renamed"):
        assert_schema(recorded, removed_class)

    # Adding a new field without a default fails.
    required_new = {**live, "Task": {**live["Task"], "priority": {"type": "int", "default": False}}}
    with pytest.raises(AssertionError, match=r"Task\.priority: new field has no default"):
        assert_schema(recorded, required_new)

    # Adding only defaulted fields passes and tells you to refresh tests/schema.json.
    defaulted_new = {**live, "Task": {**live["Task"], "extra": {"type": "int", "default": True}}}
    with pytest.warns(UserWarning, match=r"refresh tests/schema\.json"):
        assert_schema(recorded, defaulted_new)

    # Refreshing keeps fields already recorded so reusing a removed field with a new type still fails.
    @dataclass(frozen=True, kw_only=True)
    class SlimTask:
        id: str
        wait: Wait | None
        title: str | None = None
        ask: str
        lane: str
        brief: str
        needs: Mapping[str, Any] = field(default_factory=dict)
        groups: tuple[str, ...] = ()
        rank: int = 2
        role: str = "builder"
        repo: str | None = None
        effort: str | None = None
        outcome: str | None = None
        why: str | None = None

    copy = tmp_path / "schema.json"
    copy.write_text(schema.PATH.read_text())
    refreshed = schema.refresh(copy, log.kinds() | {"Task": SlimTask})
    assert refreshed["Task"]["group"] == {"type": "str | None", "default": True}
    assert refreshed["Task"]["groups"] == {"type": "tuple[str, ...]", "default": True}
    reused = {**schema.current(log.kinds() | {"Task": SlimTask})}
    reused["Task"] = {**reused["Task"], "group": {"type": "int | None", "default": True}}
    with pytest.raises(AssertionError, match=r"Task\.group: type changed"):
        assert_schema(refreshed, reused)
    with pytest.raises(ValueError, match="breaking changes"):
        schema.refresh(copy, {k: v for k, v in log.kinds().items() if k != "Task"})


@pytest.mark.anyio
async def test_saved_state_schema_detects_field_type_changes_and_keeps_saved_fields_on_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "schema.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 4.0, "task", "ask-2", {"brief": "work", "role": "research", "group": "g1"})
    events.db.close()

    base_kinds = log.kinds()

    # Changing a field's type in place refuses to start and names the class and field.
    @dataclass(frozen=True, kw_only=True)
    class TypedTask:
        id: str
        wait: Wait | None
        title: str | None = None
        ask: str
        lane: str
        brief: str
        needs: Mapping[str, Any] = field(default_factory=dict)
        group: str | None = None
        rank: str = "2"
        role: str = "builder"
        repo: str | None = None
        effort: str | None = None
        outcome: str | None = None
        why: str | None = None
        advances: str = ""
        pick: str = ""

    with monkeypatch.context() as mp:
        mp.setattr(log, "kinds", lambda cls=Subject: base_kinds | {"Task": TypedTask})
        with pytest.raises(StateError, match=r"Task\.rank.*'int'.*'str'"):
            log.read_state(Log(db_path).db)

    # Adding a defaulted field or changing a field's type by renaming it keeps saved state without refolding,
    # and refreshing the persisted schema keeps previously saved fields too.
    @dataclass(frozen=True, kw_only=True)
    class RenamedTask:
        id: str
        wait: Wait | None
        title: str | None = None
        ask: str
        lane: str
        brief: str
        needs: Mapping[str, Any] = field(default_factory=dict)
        groups: tuple[str, ...] = ()
        extra: int = 7
        rank: int = 2
        role: str = "builder"
        repo: str | None = None
        effort: str | None = None
        outcome: str | None = None
        why: str | None = None
        advances: str = ""
        pick: str = ""

    with monkeypatch.context() as mp:
        mp.setattr(log, "kinds", lambda cls=Subject: base_kinds | {"Task": RenamedTask})
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("should not refold")))
        reopened = Log(db_path)
        loaded = reopened.replay()
        task = loaded["task-4"]
        assert isinstance(task, RenamedTask) and task.groups == () and task.extra == 7
        saved_schema = json.loads(reopened.db.execute("select value from state where key = 'schema'").fetchone()[0])
        assert saved_schema["Task"]["extra"] == "int" and saved_schema["Task"]["group"] == "str | None"
        reopened.db.close()

    # Re-adding the removed field later with a different type still fails against the refreshed schema.
    @dataclass(frozen=True, kw_only=True)
    class ReusedTask:
        id: str
        wait: Wait | None
        title: str | None = None
        ask: str
        lane: str
        brief: str
        needs: Mapping[str, Any] = field(default_factory=dict)
        group: int | None = None
        groups: tuple[str, ...] = ()
        extra: int = 7
        rank: int = 2
        role: str = "builder"
        repo: str | None = None
        effort: str | None = None
        outcome: str | None = None
        why: str | None = None
        advances: str = ""
        pick: str = ""

    with monkeypatch.context() as mp:
        mp.setattr(log, "kinds", lambda cls=Subject: base_kinds | {"Task": ReusedTask})
        with pytest.raises(StateError, match=r"Task\.group.*'str \| None'.*'int \| None'"):
            log.read_state(Log(db_path).db)


def test_migrate_hook_converts_changed_field_on_load_without_refolding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert log.MIGRATE == {}
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "migrate.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 4.0, "task", "ask-2", {"brief": "work", "role": "research", "group": "g1"})
    expected_sent = events.sent()
    events.db.close()

    def make_migrated_task() -> type[Any]:
        @dataclass(frozen=True, kw_only=True)
        class Task:
            id: str
            wait: Wait | None
            title: str | None = None
            ask: str
            lane: str
            brief: str
            needs: Mapping[str, Any] = field(default_factory=dict)
            group: tuple[str, ...] = ()
            rank: str = "2"
            role: str = "builder"
            repo: str | None = None
            effort: str | None = None
            outcome: str | None = None
            why: str | None = None
            advances: str = ""
            pick: str = ""

        return Task

    MigratedTask = make_migrated_task()

    def convert_rank(v: Any) -> str:
        if type(v) is not int:
            raise TypeError(f"expected int, got {type(v).__name__}")
        return f"r{v}"

    def convert_group(v: Any) -> tuple[str, ...]:
        if v is None:
            return ()
        if not isinstance(v, str):
            raise TypeError(f"expected str, got {type(v).__name__}")
        return (v,)

    base_kinds = log.kinds()
    with monkeypatch.context() as mp:
        mp.setattr(log, "kinds", lambda cls=Subject: base_kinds | {"Task": MigratedTask})
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))

        # A failing migration raises StateError naming the class and field without rewriting saved state.
        mp.setitem(log.MIGRATE, ("Task", "rank"), lambda v: (_ for _ in ()).throw(ValueError("bad rank")))
        mp.setitem(log.MIGRATE, ("Task", "group"), convert_group)
        with pytest.raises(StateError, match=r"Task\.rank.*bad rank"):
            Log(db_path).replay()

        mp.setitem(log.MIGRATE, ("Task", "rank"), convert_rank)
        reopened = Log(db_path)
        loaded = run.replay_remembering_sent(reopened)
        task = loaded["task-4"]
        assert isinstance(task, MigratedTask) and task.rank == "r2" and task.group == ("g1",)
        assert run.SENT == expected_sent
        saved_schema = json.loads(reopened.db.execute("select value from state where key = 'schema'").fetchone()[0])
        assert saved_schema["Task"]["rank"] == "str" and saved_schema["Task"]["group"] == "tuple[str, ...]"
        reopened.db.close()

        # Keeping converters in place for a later restart does not re-run them or rewrite rows.
        second = Log(db_path)
        reloaded = second.replay()
        assert reloaded == loaded
        assert second.db.total_changes == 0
        second.db.close()

        # Converted rows and schema are persisted, so a later restart loads cleanly without the hook too.
        mp.delitem(log.MIGRATE, ("Task", "rank"))
        mp.delitem(log.MIGRATE, ("Task", "group"))
        third = Log(db_path)
        assert third.replay() == loaded
        third.db.close()


def test_old_post_rows_without_cover_load_with_cover_none_and_persist_cover_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "folded.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    state, _ = events.append(state, 2.0, "owner.said", thread, {"text": "ship it", "channel": "C1"})
    state, _ = events.append(
        state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}
    )
    state, out = events.append(state, 4.0, "say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "v1"}]}})
    first = next(e.data["post"] for _, e in out if e.kind == "publish")
    state, _ = events.append(
        state, 5.0, "post.published", first, {"ref": f"{thread[:-3]}101?thread_ts=1700000000.000100&cid=C1"}
    )
    state, out = events.append(
        state, 6.0, "say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "v2"}]}, "to": thread}
    )
    second = next(e.data["post"] for _, e in out if e.kind == "publish")
    state, _ = events.append(
        state, 7.0, "post.published", second, {"ref": f"{thread[:-3]}102?thread_ts=1700000000.000100&cid=C1"}
    )
    # Simulate a legacy saved Post row that was bare-folded before Post.cover existed.
    saved = json.loads(events.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved["Post"].pop("cover")
    events.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved, sort_keys=True),))
    for post_id in (first, second):
        raw_post = json.loads(events.db.execute("select data from subjects where id = ?", (post_id,)).fetchone()[0])
        raw_post.pop("cover")
        if post_id == first:
            raw_post["folded"] = True
        events.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_post), post_id))
    events.db.close()

    old_recorded = json.loads(schema.PATH.read_text())
    old_recorded["Post"].pop("cover")
    assert schema.check(old_recorded, schema.current()) == ([], ["Post.cover"])

    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        reopened = Log(db_path)
        loaded = reopened.replay()
        assert loaded[first].folded is True and loaded[first].cover is None
        assert loaded[second].folded is False and loaded[second].cover is None
        refreshed = json.loads(reopened.db.execute("select value from state where key = 'schema'").fetchone()[0])
        assert refreshed["Post"]["folded"] == "bool" and refreshed["Post"]["cover"] == "str | None"
        reopened.db.close()

        again = Log(db_path)
        assert again.replay() == loaded and again.db.total_changes == 0
        again.db.close()

    live = Log(db_path)
    state, _ = live.append(
        loaded,
        9.0,
        "judge.answered",
        "curate-lane-a",
        {"question": "curate", "fold": [first], "covers": {first: second}, "remove": []},
    )
    assert state[first].folded is True and state[first].cover == second
    live.db.close()
    reloaded = Log(db_path).replay()[first]
    assert reloaded.folded is True and reloaded.cover == second


def test_old_post_rows_without_kept_load_cleanly_and_manual_keep_survives_replay_and_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "kept.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    state, _ = events.append(state, 2.0, "owner.said", thread, {"text": "ship it", "channel": "C1"})
    state, _ = events.append(
        state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}
    )
    state, out = events.append(state, 4.0, "say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "v1"}]}})
    first = next(e.data["post"] for _, e in out if e.kind == "publish")
    state, _ = events.append(
        state, 5.0, "post.published", first, {"ref": f"{thread[:-3]}101?thread_ts=1700000000.000100&cid=C1"}
    )
    state, out = events.append(
        state, 6.0, "say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "v2"}]}, "to": thread}
    )
    second = next(e.data["post"] for _, e in out if e.kind == "publish")
    state, _ = events.append(
        state, 7.0, "post.published", second, {"ref": f"{thread[:-3]}102?thread_ts=1700000000.000100&cid=C1"}
    )
    state, out = events.append(state, 8.0, "say", "lane-a", {"doc": {"blocks": [{"kind": "text", "text": "root"}]}})
    root = next(e.data["post"] for _, e in out if e.kind == "publish")
    state, _ = events.append(state, 9.0, "post.published", root, {"ref": f"{thread[:-3]}200"})

    # Simulate a pre-upgrade log.db where Post rows and schema do not have `kept`.
    saved = json.loads(events.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved["Post"].pop("kept")
    events.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved, sort_keys=True),))
    for post_id in (first, second, root):
        raw_post = json.loads(events.db.execute("select data from subjects where id = ?", (post_id,)).fetchone()[0])
        raw_post.pop("kept")
        events.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_post), post_id))
    events.db.close()

    old_recorded = json.loads(schema.PATH.read_text())
    old_recorded["Post"].pop("kept")
    assert schema.check(old_recorded, schema.current()) == ([], ["Post.kept"])

    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        reopened = Log(db_path)
        loaded = reopened.replay()
        assert loaded[first].kept is False and loaded[second].kept is False and loaded[root].kept is False
        refreshed = json.loads(reopened.db.execute("select value from state where key = 'schema'").fetchone()[0])
        assert refreshed["Post"]["kept"] == "bool"
        reopened.db.close()

    # Fold first via automatic curation, restore first and pin unfolded root with --keep, then verify reload/rebuild.
    live = Log(db_path)
    state, _ = live.append(
        loaded,
        10.0,
        "judge.answered",
        "curate-lane-a",
        {"question": "curate", "fold": [first], "covers": {first: second}},
    )
    assert state[first].folded is True and state[first].kept is False
    state, _ = live.append(state, 11.0, "curated", "lane-a", {"fold": [], "keep": [first, root]})
    assert state[first].folded is False and state[first].kept is True and state[root].kept is True
    state, _ = live.append(state, 12.0, "post.published", first, {"ref": state[first].ref, "drawn": "unfolded"})
    state, out = live.append(state, 13.0, "say", "lane-a", {"doc": {"blocks": [{"kind": "text", "text": "root 2"}]}})
    root2 = next(e.data["post"] for _, e in out if e.kind == "publish")
    state, _ = live.append(state, 14.0, "post.published", root2, {"ref": f"{thread[:-3]}210"})
    # A subsequent automatic pass trying to re-fold first or root has no effect.
    state, _ = live.append(
        state,
        15.0,
        "judge.answered",
        "curate-lane-a",
        {"question": "curate", "fold": [first, root], "covers": {first: second, root: root2}},
    )
    assert state[first].folded is False and state[first].kept is True
    assert state[root].folded is False and state[root].kept is True
    live.db.close()

    replayed = Log(db_path).replay()
    assert replayed[first].folded is False and replayed[first].kept is True
    assert replayed[root].folded is False and replayed[root].kept is True

    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt[first].folded is False and rebuilt[first].kept is True
    assert rebuilt[root].folded is False and rebuilt[root].kept is True
    assert rebuilt == replayed


def test_tail_fold_error_refuses_to_start_naming_event_seq(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "log.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    assert events.sent()

    # Append a tail event directly to the events table so saved state sits at seq 3 while the log has seq 4.
    tail_data = json.dumps({"brief": "tail work", "role": "research"})
    events.db.execute("insert into events values(null,?,?,?,?)", (4.0, "task", "ask-2", tail_data))
    events.db.close()

    real_reduce = log.reduce
    seen: list[int] = []

    def broken_tail(s: State, ev: Any) -> Any:
        seen.append(ev.seq)
        if ev.seq == 4:
            raise RuntimeError("tail fold boom")
        return real_reduce(s, ev)

    monkeypatch.setattr(log, "reduce", broken_tail)
    with pytest.raises(StateError, match=r"seq 4.*task.*tail fold boom"):
        Daemon(Log(db_path), {}, now=lambda: 100.0, replay=run.replay_remembering_sent)
    assert seen == [4]

    # CLI exits non-zero with one clear error line naming the failing event seq.
    result = run_cli_daemon(tmp_path, monkeypatch)
    assert result.exit_code == 1
    err_lines = [line for line in result.stderr.splitlines() if line.startswith("Error:")]
    assert len(err_lines) == 1 and "seq 4" in err_lines[0] and "Traceback" not in result.stderr

    # Saved state on disk was not discarded or rewritten.
    assert log.read_state(Log(db_path).db) == state

    # Deliberate operator rebuild still fails if reduce raises, and succeeds once reduce works.
    with pytest.raises(RuntimeError, match="tail fold boom"):
        Log(db_path).replay(rebuild=True)
    monkeypatch.setattr(log, "reduce", real_reduce)
    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt == fold(Log(db_path)) and "task-4" in rebuilt.subjects


def test_loaded_subject_order_matches_live_order_after_many_rewrites(tmp_path: Path) -> None:
    db_path = tmp_path / "order.db"
    events, state = Log(db_path), State()
    ref1, ref2 = "https://acme.slack.com/archives/C1/p1", "https://acme.slack.com/archives/C1/p2"
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "lane.configured", "lane-a", {"channel": "C1"})
    state, _ = events.append(state, 3.0, "lane.asked", "lane-a", {"text": "track order"})
    ask_id = next(a.id for a in state.of(Ask))

    # Create two posts on the ask, then rewrite the first post many times after the second exists.
    state, _ = events.append(state, 4.0, "say", ask_id, {"doc": {"blocks": [{"kind": "text", "text": "first"}]}})
    first_post = next(p.id for p in state.of(Post))
    state, _ = events.append(state, 5.0, "post.published", first_post, {"ref": ref1, "drawn": "h1"})
    state, _ = events.append(state, 6.0, "say", ask_id, {"doc": {"blocks": [{"kind": "text", "text": "second"}]}})
    second_post = next(p.id for p in state.of(Post) if p.id != first_post)
    state, _ = events.append(state, 7.0, "post.published", second_post, {"ref": ref2, "drawn": "h2"})

    for i in range(10):
        state, _ = events.append(state, 10.0 + i, "post.published", first_post, {"ref": ref1, "drawn": f"edit-{i}"})
        state, _ = events.append(state, 20.0 + i, "lane.configured", "lane-a", {"brief": f"b-{i}"})
        msg = {"text": f"msg {i}", "channel": "C1", "frame": f"f-{i}"}
        state, _ = events.append(state, 30.0 + i, "owner.said", f"C1/{i}", msg)

    # Expire early Heard markers to exercise drops interleaved with rewrites and new inserts.
    late = {"text": "late", "channel": "C1", "frame": "f-late"}
    state, _ = events.append(state, 50000.0, "owner.said", "C1/late", late)
    state, _ = events.append(state, 50001.0, "post.published", first_post, {"ref": ref1, "drawn": "final"})

    live_order = list(state.subjects)
    loaded = log.read_state(Log(db_path).db)
    replayed = Log(db_path).replay()
    folded = fold(Log(db_path))
    assert loaded is not None
    assert loaded == state and list(loaded.subjects) == live_order
    assert replayed == state and list(replayed.subjects) == live_order
    assert folded == state and list(folded.subjects) == live_order

    # Reloaded subject order and placement match live state.
    live_to = reduce.addressed(state, events.events()[-1], "post-next", ask_id, {"blocks": []}).to
    reloaded_to = reduce.addressed(replayed, events.events()[-1], "post-next", ask_id, {"blocks": []}).to
    assert live_to == reloaded_to is None


def test_fold_is_pure_and_rebuild_rewrites_saved_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    db_path = tmp_path / "pure.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 4.0, "deadline.fired", "missing-subject", {"deadline": 1.0})

    # Corrupt saved state and swap the reducer, proving fold() ignores and never writes saved state.
    events.db.execute("update subjects set kind = 'CorruptKind' where id = 'ask-2'")
    before_subjects = events.db.execute("select id, kind, data from subjects order by rowid").fetchall()
    before_state = events.db.execute("select key, value from state order by rowid").fetchall()
    events.db.close()

    v1_fired = reduce.HANDLERS["deadline.fired"]

    def v2_fired(s: State, ev: Any) -> Any:
        return (s, []) if ev.subject not in s.subjects else v1_fired(s, ev)

    monkeypatch.setitem(reduce.HANDLERS, "deadline.fired", v2_fired)

    writable = Log(db_path)
    folded = fold(writable)
    assert writable.db.total_changes == 0
    assert "deadline.fired:KeyError" not in folded.defects
    assert writable.db.execute("select id, kind, data from subjects order by rowid").fetchall() == before_subjects
    assert writable.db.execute("select key, value from state order by rowid").fetchall() == before_state
    writable.db.close()

    # Read-only open works on a chmod 0444 file without writing WAL or mutating disk.
    ro_path = tmp_path / "ro.db"
    with sqlite3.connect(db_path) as src, sqlite3.connect(ro_path) as dst:
        src.backup(dst)
    ro_path.chmod(0o444)
    try:
        assert fold(Log(ro_path, readonly=True)) == folded
    finally:
        ro_path.chmod(0o644)

    # replay(rebuild=True) folds from seq 0 and rewrites subjects + state cleanly with no state.load defect.
    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt == folded
    assert not any(k.startswith("state.load:") for k in rebuilt.defects)
    assert log.read_state(Log(db_path).db) == rebuilt
    assert "lane-a" in Log(db_path).sent()


def test_plain_dicts_colliding_with_tags_round_trip_through_sqlite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "SENT", {})
    tricky = {
        "tuple_tag": {"~t": [1, 2]},
        "set_tag": {"~s": ["a", "b"]},
        "unhashable_set_tag": {"~s": [{}]},
        "wait_tag": {"~w": [["a"], 1.0, False]},
        "nested_escape": {"~d": {"~s": [{}]}},
        "plain_escape": {"~d": "value"},
        "custom_tilde": {"~other": [1, {"~t": [3]}]},
        "dict_with_real_tuple": {"~t": (1, 2)},
    }
    for name, val in tricky.items():
        rt = log.dec(json.loads(json.dumps(log.enc(val))))
        assert rt == val and type(rt) is dict, name

    # Persist real Tasks whose Task.needs are the exact single-key colliding dicts through SQLite append + reload.
    db_path = tmp_path / "tags.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "test tags", "channel": "C1"})
    state, _ = events.append(state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 4.0, "task", "ask-2", {"brief": "t1", "needs": {"~t": [1, 2]}})
    state, _ = events.append(state, 5.0, "task", "ask-2", {"brief": "t2", "needs": {"~s": [{}]}})
    state, _ = events.append(state, 6.0, "task", "ask-2", {"brief": "t3", "needs": {"~s": ["a", "b"]}})
    state, _ = events.append(state, 7.0, "task", "ask-2", {"brief": "t4", "needs": {"~d": {"~s": [{}]}}})
    # Trigger an owner run so SENT projection also serializes these Task.needs dicts.
    ping = {"kind": "report", "text": "ping", "seq": 1, "to": ["lane-a"]}
    state, _ = events.append(state, 8.0, "cci.record", "cci:ccu", ping)

    loaded = log.read_state(Log(db_path).db)
    assert loaded == state
    assert loaded["task-4"].needs == {"~t": [1, 2]} and type(loaded["task-4"].needs) is dict
    assert loaded["task-5"].needs == {"~s": [{}]} and type(loaded["task-5"].needs) is dict
    assert loaded["task-6"].needs == {"~s": ["a", "b"]} and type(loaded["task-6"].needs) is dict
    assert loaded["task-7"].needs == {"~d": {"~s": [{}]}} and type(loaded["task-7"].needs) is dict

    restarted = run.replay_remembering_sent(Log(db_path))
    assert restarted == state and not restarted.defects
    assert restarted["task-5"].needs == {"~s": [{}]} and type(restarted["task-5"].needs) is dict


def test_dropped_budget_flags_in_saved_state_and_old_events_load_and_fold_cleanly(tmp_path: Path) -> None:
    dropped = (
        "hosted",
        "recount",
        "front_pages",
        "judged_decisions",
        "judged_tasks",
        "judged_pages",
        "curated",
        "owed_replies",
        "own_threads",
        "upkeep_slot",
        "curates",
        "canvases",
        "agent_stalls",
        "lane_caps",
        "meta_raises",
        "live_runs",
        "owner_first",
        "owner_owed",
        "says_running",
        "place_by_reply",
    )
    old_flags = dict.fromkeys(dropped, True)
    db_path = tmp_path / "old-budget.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT | old_flags)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "keep working", "channel": "C1"})

    raw = json.loads(events.db.execute("select data from subjects where id = ?", (BUDGET,)).fetchone()[0])
    events.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw | old_flags), BUDGET))

    loaded = log.read_state(Log(db_path).db)
    assert loaded == state
    assert all(not hasattr(loaded[BUDGET], flag) for flag in dropped)

    replayed = Log(db_path).replay()
    assert replayed == state and replayed.defects == {}

    folded = fold(Log(db_path))
    assert folded == state and folded.defects == {}

    after, _ = events.append(replayed, 3.0, "budget.configured", BUDGET, DEFAULT)
    saved = json.loads(events.db.execute("select data from subjects where id = ?", (BUDGET,)).fetchone()[0])
    assert not (set(dropped) & saved.keys()) and after.defects == {}


def test_rebuild_replays_old_decision_answered_events_without_window_state(tmp_path: Path) -> None:
    db_path = tmp_path / "old-answered.db"
    Log(db_path).db.close()
    conn = sqlite3.connect(db_path)
    doc = {"title": "Ship?", "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}
    rows = [
        (1, 10.0, "owner.said", "C1/1.0", json.dumps({"text": "ship?", "channel": "C1"})),
        (2, 11.0, "judge.answered", "ask-1", json.dumps({"question": "route", "lane": "lane-a", "channel": "C1"})),
        (3, 12.0, "decide", "ask-1", json.dumps({"doc": doc})),
        (4, 13.0, "post.published", "post-3", json.dumps({"ref": "C1/3.0", "drawn": "with-undo"})),
        (5, 100.0, "decision.answered", "dec-3", json.dumps({"answer": "Yes"})),
        (6, 2000.0, "decision.undone", "dec-3", json.dumps({})),
        (7, 2010.0, "decision.answered", "dec-3", json.dumps({"answer": "No"})),
        (8, 9000.0, "owner.said", "C1/9.0", json.dumps({"text": "later", "channel": "C1"})),
    ]
    with conn:
        conn.executemany("insert into events values (?,?,?,?,?)", rows)
    conn.close()

    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt.defects == {}
    assert rebuilt["dec-3"].answer == "No" and not rebuilt["dec-3"].open
    assert "undo-dec-3" not in rebuilt.subjects
    assert reduce.undo_until(rebuilt, "dec-3") is None
    assert reduce.RULES["decision.undone"](rebuilt.subjects, "dec-3", {}) == reduce.UNDO_PASSED


def test_dropped_lane_canvas_fields_and_historical_canvas_events_load_replay_and_rebuild_cleanly(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "old-canvas.db"
    events, state = Log(db_path), State()
    doc = {"title": "Ship?", "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}
    page = {"page": "page-lane-a", "title": "Ship it", "blocks": [{"kind": "text", "text": "Go"}]}
    for at, kind, subject, data in (
        (1.0, "budget.configured", BUDGET, DEFAULT),
        (2.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (4.0, "page", "lane-a", page),
        (5.0, "decide", "ask-2", {"doc": doc}),
        (6.0, "post.published", "post-5", {"ref": "https://acme.slack.com/archives/C1/p5", "drawn": "d5"}),
        (7.0, "canvas.drawn", "lane-a", {"digest": "c0"}),
        (8.0, "canvas.drawn", "lane-a", {"digest": None, "refused": "no_permission"}),
        (9.0, "effect.failed", "7.0", {"kind": "canvas", "lane": "lane-a", "error": "OSError('broken pipe')"}),
        (10.0, "effect.failed", "8.0", {"kind": "canvas", "error": "RuntimeError('boom')"}),
    ):
        state, _ = events.append(state, at, kind, subject, data)

    # Inject legacy Lane.canvas / Lane.canvassing in saved subjects and saved schema, plus a tail canvas.drawn event.
    raw_lane = json.loads(events.db.execute("select data from subjects where id = 'lane-a'").fetchone()[0])
    events.db.execute(
        "update subjects set data = ? where id = 'lane-a'",
        (json.dumps(raw_lane | {"canvas": "c0", "canvassing": True}),),
    )
    saved_schema = json.loads(events.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved_schema["Lane"] |= {"canvas": "str | None", "canvassing": "bool"}
    events.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema, sort_keys=True),))
    events.db.execute(
        "insert into events values(null,?,?,?,?)", (11.0, "canvas.drawn", "lane-a", json.dumps({"digest": "tail"}))
    )
    events.db.close()

    loaded = log.read_state(Log(db_path).db)
    assert loaded == state
    assert not hasattr(loaded["lane-a"], "canvas") and not hasattr(loaded["lane-a"], "canvassing")
    assert loaded["page-lane-a"].title == "Ship it" and loaded["dec-5"].open and loaded["post-5"].ref

    replayed = Log(db_path).replay()
    assert replayed.seq == state.seq + 1
    assert replayed.defects == {"effect.failed:canvas": 2}
    assert replayed["page-lane-a"].title == "Ship it" and replayed["dec-5"].open

    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt.seq == state.seq + 1
    assert rebuilt.defects == {"effect.failed:canvas": 2}
    assert rebuilt["page-lane-a"].title == "Ship it" and rebuilt["dec-5"].open and rebuilt["post-5"].ref
    assert len(Log(db_path).events()) == 11


@pytest.mark.parametrize("prior_history", ["answered", "withdrawn"])
def test_budget_meta_day_survives_replay_restart_and_midnight_reset_for_both_raise_histories(
    tmp_path: Path, prior_history: str
) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from cc_unichat.hosts import META
    from cc_unichat.model import Post
    from cc_unichat.spend import Raise, ceiling, ceiling_refusal

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 23, 55, tzinfo=ZoneInfo(la)).timestamp()
    midnight = datetime(2026, 12, 12, 0, 0, tzinfo=ZoneInfo(la)).timestamp()

    db_path = tmp_path / f"meta-day-{prior_history}.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, t0, "budget.configured", BUDGET, cfg)

    def publish_open(cur: State, at: float) -> State:
        for i, p in enumerate(p for p in cur.live(Post) if p.wait and p.wait.deadline):
            cur, _ = events.append(cur, at + 0.1 * (i + 1), "post.published", p.id, {"ref": f"web/lane-meta/{p.id}"})
        return cur

    # Create prior Raise card at 525, then either answer it or leave it open to be withdrawn by budget.ceiling.
    state, _ = events.append(state, t0 + 10.0, "lane.asked", META, {"text": "meta work"})
    meta_ask = f"ask-{state.seq}"
    owner_run = state[META].run
    assert owner_run is not None
    state, _ = events.append(state, t0 + 20.0, "run.ended", owner_run, {"outcome": "ok", "dollars": 525.0})
    state, _ = events.append(state, t0 + 30.0, "task", meta_ask, {"brief": "first"})
    held1 = f"run-{state.seq}"
    prior_raise = next(r for r in state.of(Raise) if r.key == "meta")
    state = publish_open(state, t0 + 31.0)
    if prior_history == "answered":
        state, _ = events.append(state, t0 + 40.0, "decision.answered", prior_raise.id, {"answer": prior_raise.label})
        state = publish_open(state, t0 + 41.0)
        if state[META].run:
            state, _ = events.append(state, t0 + 42.0, "run.ended", state[META].run, {"outcome": "ok", "dollars": 0.0})
        state, _ = events.append(state, t0 + 50.0, "run.ended", held1, {"outcome": "ok", "dollars": 525.0})
        state, _ = events.append(state, t0 + 55.0, "task", meta_ask, {"brief": "second"})
        active_run = f"run-{state.seq}"
        remaining_to_1300 = 250.0
    else:
        active_run = held1
        remaining_to_1300 = 775.0

    # Apply dated ceiling 1300 and verify replay() + rebuild=True parity without Budget schema changes.
    state, _ = events.append(
        state, t0 + 60.0, "budget.ceiling", BUDGET, {"ceiling": 1300.0, "source": "auth-1", "day": "2026-12-11"}
    )
    if prior_history == "withdrawn":
        assert state[prior_raise.id].closed == "superseded"
    else:
        assert reduce.undo_until(state, prior_raise.id) is None
        state, _ = events.append(state, t0 + 60.5, "decision.undone", prior_raise.id, {})
        assert not state[prior_raise.id].open and state[prior_raise.id].answer == prior_raise.label
    state = publish_open(state, t0 + 61.0)
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 60.0) == pytest.approx(1300.0)
        if prior_history == "answered":
            assert reduce.undo_until(check, prior_raise.id) is None and not check[prior_raise.id].open

    # Same-day restart preserves dated Raise limit and cutoff across replay and rebuild.
    state, _ = events.append(state, t0 + 120.0, "budget.configured", BUDGET, cfg)
    assert ceiling(state, "meta", t0 + 120.0) == pytest.approx(1300.0)

    # Hitting 1300 opens one new Raise card (prior answered/withdrawn card does not suppress it), without duplicates.
    state, _ = events.append(
        state, t0 + 180.0, "run.ended", active_run, {"outcome": "ok", "dollars": remaining_to_1300}
    )
    state, _ = events.append(state, t0 + 190.0, "task", meta_ask, {"brief": "at 1300"})
    state = publish_open(state, t0 + 191.0)
    state, _ = events.append(state, t0 + 195.0, "task", meta_ask, {"brief": "second at 1300"})
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        live_raises = [r for r in check.live(Raise) if r.key == "meta" and r.day == "2026-12-11"]
        assert len(live_raises) == 1 and live_raises[0].id != prior_raise.id

    # Answering the new Raise card (+525 -> 1825):
    # - retrying the original source ("auth-1") or conflicting reuse must be refused/ignored and preserve 1825 + Undo
    # - a genuinely new authorization ("auth-2") back to 1300 must apply and invalidate Undo.
    new_raise = next(r for r in state.live(Raise) if r.key == "meta" and r.day == "2026-12-11")
    state, _ = events.append(state, t0 + 200.0, "decision.answered", new_raise.id, {"answer": new_raise.label})
    state = publish_open(state, t0 + 201.0)
    for bad in (
        {"ceiling": 1300.0, "source": "auth-1", "day": "2026-12-11"},
        {"ceiling": 900.0, "source": "auth-1", "day": "2026-12-11"},
    ):
        assert ceiling_refusal(state, BUDGET, bad, t0 + 210.0) is not None
        state, _ = events.append(state, t0 + 210.0, "budget.ceiling", BUDGET, bad)
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 210.0) == pytest.approx(1825.0)
        assert reduce.undo_until(check, new_raise.id) is not None

    back_to_1300 = {"ceiling": 1300.0, "source": "auth-2", "day": "2026-12-11"}
    assert ceiling_refusal(state, BUDGET, back_to_1300, t0 + 215.0) is None
    state, _ = events.append(state, t0 + 215.0, "budget.ceiling", BUDGET, back_to_1300)
    state = publish_open(state, t0 + 216.0)
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 215.0) == pytest.approx(1300.0)
        assert reduce.undo_until(check, new_raise.id) is None

    # Midnight rollover restores 525 baseline in both saved-state replay and full rebuild.
    state, _ = events.append(state, midnight, "deadline.fired", BUDGET, {"deadline": midnight})
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", midnight) == pytest.approx(525.0)
    events.db.close()


@pytest.mark.parametrize(("spent_amt", "new_cap"), [(600.0, 400.0), (1400.0, 1300.0)])
def test_budget_meta_still_blocked_raise_card_and_source_dedup_survive_restart_and_rebuild(
    tmp_path: Path, spent_amt: float, new_cap: float
) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from cc_unichat.hosts import META
    from cc_unichat.model import Post, until
    from cc_unichat.spend import Raise, ceiling

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 14, 0, tzinfo=ZoneInfo(la)).timestamp()
    db_path = tmp_path / f"still-blocked-{int(spent_amt)}-{int(new_cap)}.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, t0, "budget.configured", BUDGET, cfg)
    state, _ = events.append(state, t0 + 1.0, "lane.asked", META, {"text": "meta work"})
    meta_ask = f"ask-{state.seq}"
    owner_run = state[META].run
    assert owner_run is not None
    state, _ = events.append(state, t0 + 2.0, "run.ended", owner_run, {"outcome": "ok", "dollars": spent_amt})
    state, _ = events.append(state, t0 + 3.0, "task", meta_ask, {"brief": "blocked task"})
    held_run = f"run-{state.seq}"
    first_raise = next(r for r in state.live(Raise) if r.key == "meta")
    for p in list(state.live(Post)):
        if p.wait and p.wait.deadline:
            state, _ = events.append(state, t0 + 4.0, "post.published", p.id, {"ref": f"web/lane-meta/{p.id}"})

    # Apply new_cap while spent_amt >= new_cap: old card withdrawn, one fresh actionable card opened without fresh runs.
    state, _ = events.append(
        state, t0 + 10.0, "budget.ceiling", BUDGET, {"ceiling": new_cap, "source": "auth-A", "day": "2026-12-11"}
    )
    # Direct duplicate event in the log must be a no-op (no duplicate card, no state change).
    state, _ = events.append(
        state, t0 + 11.0, "budget.ceiling", BUDGET, {"ceiling": new_cap, "source": "auth-A", "day": "2026-12-11"}
    )
    # Same-day restart (budget.configured) must preserve ceiling, held run, and the single Raise card.
    state, _ = events.append(state, t0 + 12.0, "budget.configured", BUDGET, cfg)

    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 12.0) == pytest.approx(new_cap)
        assert check[held_run].held is not None and check[held_run].wait == until(BUDGET)
        assert not check[first_raise.id].open and check[first_raise.id].closed == "superseded"
        live_raises = [r for r in check.live(Raise) if r.key == "meta" and r.day == "2026-12-11"]
        assert len(live_raises) == 1 and live_raises[0].id != first_raise.id
        assert f"${new_cap:,.2f} ceiling" in live_raises[0].doc["blocks"][0]["happened"]

    # Answering the current Raise card raises above spent_amt and releases the held run across replay and rebuild.
    active_raise = next(r for r in state.live(Raise) if r.key == "meta")
    state, _ = events.append(state, t0 + 20.0, "decision.answered", active_raise.id, {"answer": active_raise.label})
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 20.0) == pytest.approx(new_cap + 525.0)
        assert check[held_run].held is None

    # A second base B followed by direct replay retry of earlier base A must not undo B across restart or rebuild.
    state, _ = events.append(
        state, t0 + 25.0, "budget.ceiling", BUDGET, {"ceiling": 350.0, "source": "auth-B", "day": "2026-12-11"}
    )
    state, _ = events.append(
        state, t0 + 26.0, "budget.ceiling", BUDGET, {"ceiling": new_cap, "source": "auth-A", "day": "2026-12-11"}
    )
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 26.0) == pytest.approx(350.0)
    events.db.close()


def test_budget_meta_multistep_raise_survives_replay_restart_undo_and_midnight(tmp_path: Path) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from cc_unichat.hosts import META
    from cc_unichat.model import Post, until
    from cc_unichat.spend import Raise, bounds, ceiling, ceiling_refusal

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 23, 50, tzinfo=ZoneInfo(la)).timestamp()
    midnight = bounds(t0, la)[1]
    db_path = tmp_path / "meta-multistep.db"
    events, state = Log(db_path), State()

    def publish_open(cur: State, at: float) -> State:
        for i, p in enumerate(p for p in cur.live(Post) if p.wait and p.wait.deadline):
            cur, _ = events.append(cur, at + 0.1 * (i + 1), "post.published", p.id, {"ref": f"web/lane-meta/{p.id}"})
        return cur

    state, _ = events.append(state, t0, "budget.configured", BUDGET, cfg)
    state, _ = events.append(
        state, t0 + 1.0, "budget.ceiling", BUDGET, {"ceiling": 1300.0, "source": "auth-1300", "day": "2026-12-11"}
    )
    state, _ = events.append(state, t0 + 2.0, "lane.asked", META, {"text": "meta work"})
    meta_ask = f"ask-{state.seq}"
    owner_run = state[META].run
    assert owner_run is not None
    state, _ = events.append(state, t0 + 3.0, "run.alive", owner_run, {"progress": "busy", "dollars": 1400.0})
    state, _ = events.append(state, t0 + 4.0, "task", meta_ask, {"brief": "queued work"})
    held_run = f"run-{state.seq}"
    state = publish_open(state, t0 + 5.0)

    # Lower to $400: opens ONE card ($925 still waiting). Approve -> $925 + ONE fresh card ($1,450 starts).
    state, _ = events.append(
        state, t0 + 10.0, "budget.ceiling", BUDGET, {"ceiling": 400.0, "source": "auth-400", "day": "2026-12-11"}
    )
    state = publish_open(state, t0 + 11.0)
    card400 = next(r for r in state.live(Raise) if r.key == "meta")
    assert "start now" not in card400.doc["blocks"][1]["options"][0]["detail"].lower()
    state, _ = events.append(state, t0 + 20.0, "decision.answered", card400.id, {"answer": card400.label})
    state = publish_open(state, t0 + 21.0)
    # Same-day restart (budget.configured) while at $925 with fresh actionable card open.
    state, _ = events.append(state, t0 + 25.0, "budget.configured", BUDGET, cfg)
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 25.0) == pytest.approx(925.0)
        assert check[held_run].held is not None and check[held_run].wait == until(BUDGET)
        live_cards = [r for r in check.live(Raise) if r.key == "meta" and r.day == "2026-12-11"]
        assert len(live_cards) == 1 and live_cards[0].id != card400.id
        assert live_cards[0].doc["blocks"][1]["options"][0]["detail"] == "Waiting runs start now."

    # Approve second $525 increment -> $1,450 releases held work across replay and rebuild.
    card925 = next(r for r in state.live(Raise) if r.key == "meta")
    state, _ = events.append(state, t0 + 30.0, "decision.answered", card925.id, {"answer": card925.label})
    state = publish_open(state, t0 + 31.0)
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 30.0) == pytest.approx(1450.0)
        assert check[held_run].held is None
        assert [r for r in check.live(Raise) if r.key == "meta"] == []

    # Subsequent lower ceiling ($350) invalidates prior approvals & source dedup still refuses auth-1300/auth-400.
    state, _ = events.append(
        state, t0 + 35.0, "budget.ceiling", BUDGET, {"ceiling": 350.0, "source": "auth-350", "day": "2026-12-11"}
    )
    state = publish_open(state, t0 + 35.5)
    for old_src, old_amt in (("auth-1300", 1300.0), ("auth-400", 400.0)):
        bad = {"ceiling": old_amt, "source": old_src, "day": "2026-12-11"}
        assert ceiling_refusal(state, BUDGET, bad, t0 + 36.0) is not None
        state, _ = events.append(state, t0 + 36.0, "budget.ceiling", BUDGET, bad)
    state, _ = events.append(state, t0 + 37.0, "decision.undone", card925.id, {})
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", t0 + 37.0) == pytest.approx(350.0)

    # Midnight Pacific restores $525 baseline across replay and rebuild.
    state, _ = events.append(state, midnight, "deadline.fired", BUDGET, {"deadline": midnight})
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert ceiling(check, "meta", midnight) == pytest.approx(525.0)
    events.db.close()


def test_review_125436_interception_non_option_reply_and_midnight_rollover_replay_parity(tmp_path: Path) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from cc_unichat.hosts import META
    from cc_unichat.model import Post
    from cc_unichat.spend import Raise, bounds, ceiling

    la = "America/Los_Angeles"
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0}, "meta": 0.15, "zone": la}
    t0 = datetime(2026, 12, 11, 23, 50, tzinfo=ZoneInfo(la)).timestamp()
    midnight = bounds(t0, la)[1]

    db_path = tmp_path / "review-125436.db"
    events, state = Log(db_path), State()

    def publish_open(cur: State, at: float) -> State:
        for i, p in enumerate(p for p in cur.live(Post) if p.wait and p.wait.deadline):
            ref = p.ref or f"https://t.slack.com/archives/C1/p{int(at)}{i:06d}"
            cur, _ = events.append(cur, at + 0.1 * (i + 1), "post.published", p.id, {"ref": ref})
        return cur

    state, _ = events.append(state, t0, "budget.configured", BUDGET, cfg)
    state, _ = events.append(state, t0 + 1.0, "owner.said", "C1/1.0", {"text": "prod work", "channel": "C1"})
    state, _ = events.append(
        state, t0 + 2.0, "judge.answered", f"ask-{state.seq}", {"question": "route", "lane": "lane-1", "channel": "C1"}
    )
    state, _ = events.append(state, t0 + 3.0, "lane.asked", META, {"text": "meta work"})
    meta_ask = f"ask-{state.seq}"
    state, _ = events.append(state, t0 + 4.0, "run.alive", state[META].run, {"progress": "busy", "dollars": 1400.0})
    state, _ = events.append(state, t0 + 5.0, "task", meta_ask, {"brief": "held work"})
    state = publish_open(state, t0 + 5.2)
    state, _ = events.append(
        state, t0 + 6.0, "budget.ceiling", BUDGET, {"ceiling": 400.0, "source": "auth-400", "day": "2026-12-11"}
    )
    cm = next(r for r in state.live(Raise) if r.key == "meta")
    cm_post = next(p for p in state.of(Post) if p.about == cm.id)
    state, _ = events.append(
        state, t0 + 7.0, "post.published", cm_post.id, {"ref": "https://t.slack.com/archives/C1/p1000000000000010"}
    )
    state = publish_open(state, t0 + 7.2)
    # Non-option reply does not grant money or close the card.
    state, _ = events.append(
        state,
        t0 + 8.0,
        "owner.said",
        "C1/1000.2",
        {"text": "yes, raise it", "channel": "C1", "thread": "1000000000.000010"},
    )
    state, _ = events.append(
        state,
        t0 + 9.0,
        "judge.answered",
        f"ask-{state.seq}",
        {"question": "route", "answers": True, "status": False, "channel": "C1"},
    )
    assert state[cm.id].open and ceiling(state, "meta", t0 + 9.0) == pytest.approx(400.0)

    # Product hits $3500, then setting meta to $300 supersedes cm and opens ONE product card (does not promise start).
    state, _ = events.append(
        state, t0 + 10.0, "run.alive", state["lane-1"].run, {"progress": "prod", "dollars": 2100.0}
    )
    state, _ = events.append(
        state, t0 + 11.0, "budget.ceiling", BUDGET, {"ceiling": 300.0, "source": "auth-300", "day": "2026-12-11"}
    )
    state = publish_open(state, t0 + 11.2)
    r2_card = next(r for r in state.live(Raise) if r.key == "2")
    assert not state[cm.id].open and "start now" not in r2_card.doc["blocks"][1]["options"][0]["detail"].lower()

    # Midnight Pacific expires Dec-11 rank-2 card and opens ONE Dec-12 rank-2 card because ongoing spend still blocks.
    state, _ = events.append(state, midnight, "deadline.fired", BUDGET, {"deadline": midnight})
    state = publish_open(state, midnight + 1.0)
    for check in (Log(db_path).replay(), Log(db_path).replay(rebuild=True)):
        assert check == state and not check.defects
        assert not check[r2_card.id].open and check[r2_card.id].closed == "expired"
        dec12 = [r for r in check.live(Raise) if r.day == "2026-12-12"]
        assert len(dec12) == 1 and dec12[0].key == "2"
        assert "start now" not in dec12[0].doc["blocks"][1]["options"][0]["detail"].lower()
    events.db.close()
