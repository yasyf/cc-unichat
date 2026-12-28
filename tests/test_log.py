from __future__ import annotations

import asyncio
import functools
import json
import re
import shutil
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

from cc_unichat import cli, clock, effects, log, reduce, run, spend, web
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
    Hold,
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
from cc_unichat.pages import Idle, Page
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
    assert log.load_state(events.db)[0] is None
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
    assert log.load_state(migrated.db)[0] is None
    loaded = run.replay_remembering_sent(migrated)
    assert loaded == state
    assert run.SENT == expected_sent
    assert log.load_state(migrated.db)[0] == state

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
    assert log.load_state(reopened.db)[0] == full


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
            after=("task-0",),
            priority=3,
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
            drive=200.0,
            meta_base=25.0,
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
            edit=7,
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
        Hold(id="hold-box", wait=Wait(deadline=600.0), why="Box start limit (day, limit 924)"),
        Idle(id="idle-ask-1", wait=Wait(deadline=600.0), target="ask-1", lane="lane-1"),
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
    loaded = log.load_state(Log(db_path).db)[0]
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
    required_new = {**live, "Task": {**live["Task"], "weight": {"type": "int", "default": False}}}
    with pytest.raises(AssertionError, match=r"Task\.weight: new field has no default"):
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
            log.load_state(Log(db_path).db)[0]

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
            log.load_state(Log(db_path).db)[0]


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
    assert log.load_state(Log(db_path).db)[0] == state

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
    loaded = log.load_state(Log(db_path).db)[0]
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
    assert log.load_state(Log(db_path).db)[0] == rebuilt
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

    loaded = log.load_state(Log(db_path).db)[0]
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

    loaded = log.load_state(Log(db_path).db)[0]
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

    loaded = log.load_state(Log(db_path).db)[0]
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


def test_old_page_rows_without_edit_and_unstamped_rewrites_load_and_rebuild_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "old-page.db"
    events, state = Log(db_path), State()
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "write page", "channel": "C1"})
    state, _ = events.append(
        state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}
    )
    orig = {"title": "Long rollout status", "blocks": [{"kind": "text", "text": "Long body."}, {"kind": "cost"}]}
    shorter = {"title": "Rollout status", "blocks": [{"kind": "text", "text": "Short body."}, {"kind": "cost"}]}
    state, _ = events.append(state, 4.0, "page", "ask-2", orig)
    page_id = f"page-{state.seq}"
    # Historical pre-upgrade post.rewritten event has no `edit` key.
    state, _ = events.append(state, 5.0, "post.rewritten", page_id, {"doc": shorter, "was": orig})
    assert state[page_id].doc == shorter

    # Simulate a pre-upgrade saved Page row and schema without `edit`.
    saved = json.loads(events.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved["Page"].pop("edit")
    events.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved, sort_keys=True),))
    raw_page = json.loads(events.db.execute("select data from subjects where id = ?", (page_id,)).fetchone()[0])
    raw_page.pop("edit")
    events.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_page), page_id))
    events.db.close()

    old_recorded = json.loads(schema.PATH.read_text())
    old_recorded["Page"].pop("edit")
    assert schema.check(old_recorded, schema.current()) == ([], ["Page.edit"])

    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        reopened = Log(db_path)
        loaded = reopened.replay()
        assert loaded[page_id].doc == shorter and loaded[page_id].edit == 0
        refreshed = json.loads(reopened.db.execute("select value from state where key = 'schema'").fetchone()[0])
        assert refreshed["Page"]["edit"] == "int"
        reopened.db.close()

    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt.defects == {}
    assert rebuilt[page_id].doc == shorter
    assert rebuilt[page_id].edit == 5


def test_events_secondary_indexes_are_idempotent_and_used_by_log_and_web_query_plans(tmp_path: Path) -> None:
    db_path = tmp_path / "existing.db"
    doc = {"title": "Ship?", "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}
    rows = [
        (1, 10.0, "owner.said", "C1/1.0", json.dumps({"text": "ship?", "channel": "C1"})),
        (2, 11.0, "judge.answered", "ask-1", json.dumps({"question": "route", "lane": "lane-a", "channel": "C1"})),
        (3, 12.0, "decide", "ask-1", json.dumps({"doc": doc})),
        (4, 13.0, "post.published", "post-3", json.dumps({"ref": "C1/3.0", "drawn": "d"})),
        (5, 14.0, "decision.answered", "dec-3", json.dumps({"answer": "Yes"})),
        (6, 15.0, "ruling", "lane-a", json.dumps({"words": "keep"})),
    ]
    with sqlite3.connect(db_path) as raw:
        raw.execute(
            "create table events (seq integer primary key, at real not null, kind text not null,"
            " subject text not null, data text not null)"
        )
        raw.executemany("insert into events values (?,?,?,?,?)", rows)

    reopened = Log(db_path)
    assert len(reopened.events()) == 6
    reopened.db.close()

    daemon = Daemon(Log(db_path), {})
    channel = web.Web(daemon)
    indexes = {
        r[0] for r in daemon.log.db.execute("select name from sqlite_master where type='index' and tbl_name='events'")
    }
    assert {"events_kind", "events_subject", "moments"} <= indexes

    def plan_of(call: Any) -> list[str]:
        seen: list[str] = []
        daemon.log.db.set_trace_callback(seen.append)
        try:
            call()
        finally:
            daemon.log.db.set_trace_callback(None)
        selects = [s for s in seen if s.lstrip().lower().startswith("select ")]
        assert selects
        return [r[3] for r in daemon.log.db.execute(f"explain query plan {selects[0]}").fetchall()]

    kind_plan = plan_of(lambda: daemon.answer({"kind": "log", "subject": "", "data": {"of": "ruling"}}))
    assert kind_plan == ["SEARCH events USING INDEX events_kind (kind=? AND rowid>? AND rowid<?)"]

    subj_plan = plan_of(lambda: daemon.answer({"kind": "log", "subject": "lane-a", "data": {}}))
    assert subj_plan == ["SEARCH events USING INDEX events_subject (subject=? AND rowid>? AND rowid<?)"]

    both_plan = plan_of(lambda: daemon.answer({"kind": "log", "subject": "post-3", "data": {"of": "post.published"}}))
    assert both_plan == ["SEARCH events USING INDEX events_subject (subject=? AND rowid>? AND rowid<?)"]

    text_plan = plan_of(lambda: daemon.answer({"kind": "log", "subject": "", "data": {"of": "ruling", "text": "keep"}}))
    assert text_plan == ["SEARCH events USING INDEX events_kind (kind=? AND rowid>? AND rowid<?)"]

    run_plan = plan_of(lambda: daemon.log.page("kind='post.published' and subject=?", 0, 10, 1, ("post-3",)))
    assert run_plan == ["SEARCH events USING INDEX events_subject (subject=? AND rowid>? AND rowid<?)"]

    last_plan = plan_of(lambda: daemon.log.last_at("decision.answered", ["dec-3"]))
    assert any("USING INDEX events_" in step for step in last_plan)

    web_plan = plan_of(channel.page)
    assert web_plan == ["SEARCH events USING INDEX moments (seq>? AND seq<?)"]
    daemon.log.db.close()


@pytest.mark.anyio
async def test_cli_saved_subjects_survive_restart_under_changed_handler(
    cli_daemon: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    served, ccu = cli_daemon
    async with served():
        await ccu("lane", "lane-a", "--fresh")
        s1 = json.loads(await ccu("ruling", "lane-a", "first rule", "--source", "ask-1"))["seq"]
        s2 = json.loads(await ccu("ruling", "lane-a", "second rule", "--source", "ask-2"))["seq"]
        ids = ("lane-a", f"ruling-{s1}", f"ruling-{s2}")
        before = {id: await ccu("show", id, "--json") for id in ids}

    base_ruling = reduce.HANDLERS["ruling"]

    def v2_ruling(state: State, event: Any) -> Any:
        return base_ruling(state, replace(event, data={**event.data, "words": f"v2:{event.data['words']}"}))

    monkeypatch.setitem(reduce.HANDLERS, "ruling", v2_ruling)

    async with served():
        assert {id: await ccu("show", id, "--json") for id in ids} == before
        s3 = json.loads(await ccu("ruling", "lane-a", "after restart", "--source", "ask-3"))["seq"]
        assert json.loads(await ccu("show", f"ruling-{s3}", "--json"))["words"] == "v2:after restart"
        assert {id: await ccu("show", id, "--json") for id in ids} == before


def differences(a: Any, b: Any, labels: Mapping[str, str]) -> dict[str, Any]:
    def walk(x: Any, y: Any, path: str) -> list[str]:
        if isinstance(x, Mapping) and isinstance(y, Mapping):
            pairs = ((f"{path}.{k}" if path else str(k), k) for k in sorted(x.keys() | y.keys()))
            return [p for c, k in pairs for p in ([c] if k not in x or k not in y else walk(x[k], y[k], c))]
        if isinstance(x, list) and isinstance(y, list):
            pairs = ((f"{path}.{i}" if path else str(i), i) for i in range(max(len(x), len(y))))
            return [p for c, i in pairs for p in ([c] if i >= len(x) or i >= len(y) else walk(x[i], y[i], c))]
        return [path] if type(x) is not type(y) or x != y else []

    paths = walk(a, b, "")
    buckets: dict[str, list[str]] = {"differs": []} | {label: [] for label in labels.values()}
    for path in paths:
        bucket = next((lbl for pre, lbl in labels.items() if path == pre or path.startswith(f"{pre}.")), "differs")
        buckets[bucket].append(path)
    return {"same": not paths} | buckets


@pytest.mark.anyio
async def test_cli_compare_two_builds_from_same_saved_state(
    tmp_path: Path, cli_daemon: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    served, ccu = cli_daemon
    monkeypatch.setattr(cli, "Daemon", functools.partial(Daemon, now=lambda: 1_700_000_000.0))
    (shared := tmp_path / "shared").mkdir()
    (shared / "config.toml").write_text('owner = "U1"\n')
    monkeypatch.setattr(cli, "HOME", shared)

    async def drain(daemon: Daemon) -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.wait(pending)

    async with served() as daemon:
        await ccu("lane", "lane-a", "--fresh")
        seqs = [json.loads(await ccu("ruling", "lane-a", f"r{n}", "--source", f"ask-{n}"))["seq"] for n in (1, 2, 3)]
        saved_seq, saved_ids = seqs[-1], ("lane-a", *(f"ruling-{s}" for s in seqs))
        await drain(daemon)
        saved_show = {id: await ccu("show", id, "--json") for id in saved_ids}

    async def run_build(name: str, *, handler: Any = None) -> dict[str, Any]:
        shutil.copytree(shared, copy := tmp_path / name, ignore=shutil.ignore_patterns("*.sock"))
        recorded: list[tuple[str, str, Mapping[str, Any]]] = []

        async def record(effect_id: str, effect: Any, _: State) -> None:
            recorded.append((effect_id, effect.kind, effect.data))

        with monkeypatch.context() as mp:
            mp.setattr(cli, "HOME", copy)
            mp.setattr(cli, "EXECUTORS", dict.fromkeys(effects.EXECUTORS, record))
            mp.setattr(cli.intake, "subscriber", lambda *_: record)
            if handler is not None:
                mp.setitem(reduce.HANDLERS, "ruling", handler)
            async with served() as daemon:
                assert {id: await ccu("show", id, "--json") for id in saved_ids} == saved_show
                r_reply = json.loads(await ccu("ruling", "lane-a", "after copy", "--source", "ask-4"))
                a_reply = json.loads(await ccu("ask", "lane-a", "check saved state"))
                await drain(daemon)
                ids = (*saved_ids, f"ruling-{r_reply['seq']}", a_reply["id"])
                show = {id: json.loads(await ccu("show", id, "--json")) for id in ids}
                log_rows = [json.loads(ln) for ln in (await ccu("log", "--after", str(saved_seq))).splitlines()]
        return {
            "replies": [r_reply, a_reply],
            "show": show,
            "log": log_rows,
            "effects": sorted(json.dumps(item, sort_keys=True) for item in recorded),
        }

    base_ruling = reduce.HANDLERS["ruling"]

    def v2_ruling(state: State, event: Any) -> Any:
        return base_ruling(state, replace(event, data=dict(event.data) | {"words": f"v2:{event.data['words']}"}))

    a, a2, b = await run_build("a"), await run_build("a2"), await run_build("b", handler=v2_ruling)

    assert differences(a, a2, {}) == {"same": True, "differs": []}
    assert [r["kind"] for r in a["log"]] == "daemon.started budget.configured transport.start ruling lane.asked".split()
    assert a["effects"] and all(int(json.loads(e)[0].split(".", 1)[0]) > saved_seq for e in a["effects"])
    new_ruling, expected = (nr := f"ruling-{a['replies'][0]['seq']}"), f"show.{nr}.words"
    assert a["show"][new_ruling]["words"] == "after copy" and b["show"][new_ruling]["words"] == "v2:after copy"
    assert a["log"][3]["data"]["words"] == "after copy"
    want = {"same": False, "differs": [], "intended:ruling-handler": [expected]}
    assert differences(a, b, {expected: "intended:ruling-handler"}) == want


def test_a_drive_log_reads_and_writes_only_the_named_drive(tmp_path: Path) -> None:
    store = log.DriveLog(tmp_path / "drives.db")
    a, outbox = store.append("ask-a", State(), 1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    b, _ = store.append("ask-b", State(), 2.0, "ruling", "deploys", {"words": "staging first"})
    store.enqueue("ask-b", "tap", "dec-9", {"frame": "f1"})
    store.db.execute("begin immediate")
    with pytest.raises(sqlite3.IntegrityError, match="another drive"), store.db:
        store.persist("ask-b", b, b.put(a["ask-1"]), {})
    reopened = log.DriveLog(tmp_path / "drives.db")
    assert reopened.drives() == ["ask-a", "ask-b"]
    assert (reopened.load("ask-a"), reopened.load("ask-b")) == (a, b)
    assert (reopened.owner("ask-1"), reopened.owner("ruling-2")) == ("ask-a", "ask-b")
    assert [e.kind for e in reopened.events("ask-a")] == ["owner.said"]
    assert [id for id, _ in reopened.pending("ask-a")] == [id for id, _ in outbox]
    assert reopened.pending("ask-b") == [] and reopened.queued("ask-a") == []
    assert [kind for _, kind, _, _ in reopened.queued("ask-b")] == ["tap"]


def test_carrying_two_asks_on_a_shared_lane_splits_its_queue_and_parks_an_unowned_ruling(tmp_path: Path) -> None:
    lane = Lane(
        id="lane-a", wait=None, channel="C1", pending=(2, 3), held=(1,), session="s1", asks=frozenset({"ask-20"})
    )
    roots = [Ask(id=f"ask-{n}", wait=None, words="w", source=f"C1/{n}.0", lane="lane-a") for n in (10, 20)]
    plan = Task(id="task-10.w", wait=None, ask="ask-10", lane="lane-a", brief="b", needs={"node": "work"})
    child = Ask(id="ask-30", wait=None, words="w", source="C1/30.0", parent="ask-10")
    card = Decision(id="dec-40", wait=None, ask="ask-20", lane="lane-a", doc={})
    legacy = Log(tmp_path / "log.db")
    legacy.persist(State(), base := State().put(lane, *roots, plan, child, card), {}, full=True)
    state, _ = legacy.append(base, 1.0, "ruling", "deploys", {"words": "staging first"})
    state, _ = legacy.append(state, 2.0, "ask.deliverable", "ask-10", {"deliverable": "d"})
    legacy.append(state, 3.0, "ask.deliverable", "ask-20", {"deliverable": "d"})
    legacy.enqueue("tap", "dec-40", {"frame": "f1"})
    legacy.db.execute("insert into outbox values ('3.0', 'post', '{\"about\": \"dec-40\"}')")
    store = log.DriveLog(tmp_path / "drives.db")
    with pytest.raises(StateError, match=r"^2 rows .*event 1 \(unowned\), ruling-1 \(unowned\)$"):
        log.carry(legacy, store)
    assert store.drives() == [] and store.events("ask-10") == []
    assert log.carry(legacy, store, maintenance="upkeep") == ["ask-10", "ask-20", "upkeep"]
    a, b, kept = store.load("ask-10"), store.load("ask-20"), store.load("upkeep")
    assert set(a.subjects) == {"lane-a", "ask-10", "task-10.w", "ask-30"}
    assert set(b.subjects) == {"lane-a", "ask-20", "dec-40"} and set(kept.subjects) == {"lane-a", "ruling-1"}
    split = [(s["lane-a"].pending, s["lane-a"].held, s["lane-a"].asks, s["lane-a"].session) for s in (a, b, kept)]
    assert split == [((2,), (), frozenset(), None), ((3,), (), {"ask-20"}, None), ((), (1,), frozenset(), None)]
    assert [[e.seq for e in store.events(d)] for d in ("ask-10", "ask-20", "upkeep")] == [[2], [3], [1]]
    assert [id for id, *_ in store.queued("ask-20")] == [id for id, *_ in legacy.queued()]
    assert store.pending("ask-20") == legacy.pending() and store.pending("ask-10") == store.pending("upkeep") == []
    original = dict(legacy.db.execute("select id, data from subjects"))
    assert store.db.execute("select drive, row, why, data from carried order by drive, row").fetchall() == [
        ("upkeep", "event 1", "unowned", json.dumps({"words": "staging first"})),
        ("upkeep", "lane-a", "split across ask-10 ask-20 upkeep", original["lane-a"]),
        ("upkeep", "ruling-1", "unowned", original["ruling-1"]),
    ]


def test_carry_refuses_shared_lane_open_turns_until_drained_and_routes_created_ask_news(tmp_path: Path) -> None:
    legacy = Log(tmp_path / "log.db")
    state, _ = legacy.append(State(), 1.0, "lane.configured", "lane-a", {"channel": "C1"})
    state, _ = legacy.append(state, 2.0, "lane.asked", "lane-a", {"text": "first"})
    state, _ = legacy.append(state, 3.0, "lane.asked", "lane-a", {"text": "second"})
    assert state["lane-a"].run == "run-2" and state["run-2"].stream is None and state["run-2"].held is None
    store = log.DriveLog(tmp_path / "drives.db")
    with pytest.raises(StateError, match="lane-a"):
        log.carry(legacy, store, maintenance="upkeep")
    assert store.drives() == [] and store.db.execute("select count(*) from events").fetchone()[0] == 0
    assert store.db.execute("select count(*) from carried").fetchone()[0] == 0

    state, _ = legacy.append(state, 4.0, "run.started", "run-2", {"stream": "/s/2.jsonl", "pid": 7})
    with pytest.raises(StateError, match="lane-a"):
        log.carry(legacy, store, maintenance="upkeep")
    assert store.drives() == [] and store.db.execute("select count(*) from events").fetchone()[0] == 0

    state, _ = legacy.append(state, 5.0, "run.ended", "run-2", {"outcome": "ok"})
    assert state["lane-a"].run == "run-5" and state["run-5"].stream is None
    with pytest.raises(StateError, match="lane-a"):
        log.carry(legacy, store, maintenance="upkeep")
    assert store.drives() == []

    legacy.append(state, 6.0, "run.ended", "run-5", {"outcome": "ok"})
    assert log.carry(legacy, store, maintenance="upkeep") == ["ask-2", "ask-3", "upkeep"]
    a, b = store.load("ask-2"), store.load("ask-3")
    assert a["lane-a"].run is None and b["lane-a"].run is None
    assert not list(a.live(Run)) and not list(b.live(Run))
    assert "run-2" in a.subjects and "run-5" in b.subjects
    assert [e.seq for e in store.events("ask-2")] == [2, 4, 5]
    assert [e.seq for e in store.events("ask-3")] == [3, 6]
    a2, _ = store.append("ask-2", a, 7.0, "lane.asked", "lane-a", {"text": "after carry"})
    assert [r.id for r in a2.live(Run)] == [a2["lane-a"].run]

    held_log = Log(tmp_path / "held.db")
    held_run = Run(
        id="run-9",
        wait=until(BUDGET),
        role="owner",
        about="lane-a",
        lane="lane-a",
        held={"run": "run-9"},
        asks=frozenset({"ask-10"}),
    )
    held_state = State().put(
        Lane(id="lane-a", wait=until("run-9"), channel="C1", run="run-9"),
        Ask(id="ask-10", wait=OWNER, words="a", source="ask-10", lane="lane-a"),
        Ask(id="ask-20", wait=OWNER, words="b", source="ask-20", lane="lane-a"),
        held_run,
    )
    held_log.persist(State(), held_state, {}, full=True)
    held_store = log.DriveLog(tmp_path / "held-drives.db")
    with pytest.raises(StateError, match="lane-a"):
        log.carry(held_log, held_store, maintenance="upkeep")
    assert held_store.drives() == []

    news_log = Log(tmp_path / "news.db")
    news_log.db.execute("insert into events values (1, 1.0, 'lane.asked', 'lane-b', ?)", (json.dumps({"text": "new"}),))
    news_state = State(
        MappingProxyType(
            {
                "lane-b": Lane(id="lane-b", wait=OWNER, channel="C1", pending=(1,), asks=frozenset({"ask-1"})),
                "ask-10": Ask(id="ask-10", wait=None, words="old", source="ask-10", lane="lane-b"),
                "ask-1": Ask(id="ask-1", wait=OWNER, words="new", source="ask-1", lane="lane-b"),
            }
        ),
        seq=1,
    )
    news_log.persist(State(), news_state, {}, full=True)
    news_store = log.DriveLog(tmp_path / "news-drives.db")
    assert log.carry(news_log, news_store, maintenance="upkeep") == ["ask-1", "ask-10"]
    assert news_store.load("ask-1")["lane-b"].pending == (1,)
    assert news_store.load("ask-1")["lane-b"].asks == frozenset({"ask-1"})
    assert news_store.load("ask-10")["lane-b"].pending == ()
    assert [e.seq for e in news_store.events("ask-1")] == [1] and news_store.events("ask-10") == []


def test_carry_strips_shared_notes_and_baselines_while_retaining_solo_context(tmp_path: Path) -> None:
    shared_lane = Lane(
        id="lane-shared",
        wait=None,
        channel="C1",
        brief="shared brief",
        ledger=("shared 1", "shared 2"),
        briefed=1,
        session="s-shared",
        asks=frozenset({"ask-20"}),
    )
    solo_lane = Lane(
        id="lane-solo",
        wait=None,
        channel="C2",
        brief="solo brief",
        ledger=("solo 1",),
        briefed=1,
        session="s-solo",
        context="org/repo:ctx/solo",
    )
    other_lane = Lane(id="lane-other", wait=None, channel="C3")
    ask10 = Ask(id="ask-10", wait=None, words="a", source="C1/10.0", lane="lane-shared")
    ask11 = Ask(id="ask-11", wait=None, words="a2", source="C2/11.0", parent="ask-10", lane="lane-solo")
    ask20 = Ask(id="ask-20", wait=None, words="b", source="C1/20.0", lane="lane-shared")
    ask30 = Ask(id="ask-30", wait=None, words="c", source="C3/30.0", lane="lane-other")
    shared_sent = ("run-1", {"brief": "shared brief", "open": [{"id": "ask-10"}, {"id": "ask-20"}]})
    solo_sent = ("run-2", {"brief": "solo brief", "open": [{"id": "ask-11"}]})
    legacy = Log(tmp_path / "log.db")
    base = State().put(shared_lane, solo_lane, other_lane, ask10, ask11, ask20, ask30)
    legacy.persist(State(), base, {"lane-shared": shared_sent, "lane-solo": solo_sent}, full=True)

    store = log.DriveLog(tmp_path / "drives.db")
    with pytest.raises(StateError, match=r"lane-shared.*sent:lane-shared"):
        log.carry(legacy, store)
    assert store.drives() == [] and store.db.execute("select count(*) from carried").fetchone()[0] == 0

    assert log.carry(legacy, store, maintenance="upkeep") == ["ask-10", "ask-20", "ask-30"]
    a, b, c = store.load("ask-10"), store.load("ask-20"), store.load("ask-30")
    assert (a["lane-shared"].brief, a["lane-shared"].ledger, a["lane-shared"].briefed, a["lane-shared"].session) == (
        "",
        (),
        0,
        None,
    )
    assert (b["lane-shared"].brief, b["lane-shared"].ledger, b["lane-shared"].briefed, b["lane-shared"].session) == (
        "",
        (),
        0,
        None,
    )
    assert "brief" not in run.projection(a, "lane-shared") and "ledger" not in run.projection(a, "lane-shared")
    assert "brief" not in run.projection(b, "lane-shared") and "ledger" not in run.projection(b, "lane-shared")
    assert "lane-shared" not in c.subjects
    assert (
        a["lane-solo"].brief,
        a["lane-solo"].ledger,
        a["lane-solo"].briefed,
        a["lane-solo"].session,
        a["lane-solo"].context,
    ) == ("solo brief", ("solo 1",), 1, "s-solo", "org/repo:ctx/solo")
    assert store.sent("ask-10") == {"lane-solo": solo_sent}
    assert store.sent("ask-20") == {} and store.sent("ask-30") == {} and store.sent("upkeep") == {}
    original = dict(legacy.db.execute("select id, data from subjects"))
    orig_sent = legacy.db.execute("select value from state where key = 'sent:lane-shared'").fetchone()[0]
    assert store.db.execute("select drive, row, why, data from carried order by drive, row").fetchall() == [
        ("upkeep", "lane-shared", "split across ask-10 ask-20", original["lane-shared"]),
        ("upkeep", "sent:lane-shared", "split across ask-10 ask-20", orig_sent),
    ]


def test_carry_initializes_independent_budgets_without_copying_charges(tmp_path: Path) -> None:
    cfg = {
        "ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0, "ask-10": 1200.0, "ask-20": 800.0},
        "meta": 0.15,
        "zone": "America/Los_Angeles",
        "drive": 2500.0,
        "meta_base": 40.0,
        "long_run_hours": 6.0,
        "caps": {"0": 8, "1": 4, "2": 2},
        "job_caps": 24,
        "repo_caps": {"org/r": {"agents": 2}},
    }
    lane = Lane(id="lane-a", wait=None, channel="C1")
    roots = [Ask(id=f"ask-{n}", wait=None, words=f"w{n}", source=f"C1/{n}.0", lane="lane-a") for n in (10, 20)]
    works = [
        Task(id=f"task-{n}.w", wait=None, ask=f"ask-{n}", lane="lane-a", brief="b", needs={"node": "work"})
        for n in (10, 20)
    ]
    runs = [
        Run(id="run-10", wait=None, role="builder", about="task-10.w", lane="lane-a", dollars=50.0, finished=100.0),
        Run(id="run-20", wait=None, role="builder", about="task-20.w", lane="lane-a", dollars=12.0, finished=100.0),
        Run(id="run-30", wait=None, role="owner", about="lane-a", lane="lane-a", dollars=99.0, finished=100.0),
    ]
    legacy = Log(tmp_path / "log.db")
    base = State().put(lane, *roots, *works, *runs)
    legacy.persist(State(), base, {}, full=True)
    legacy.append(base, 100.0, "budget.configured", BUDGET, cfg)

    store = log.DriveLog(tmp_path / "drives.db")
    assert log.carry(legacy, store, maintenance="upkeep") == ["ask-10", "ask-20", "upkeep"]
    a, b, kept = store.load("ask-10"), store.load("ask-20"), store.load("upkeep")
    for s in (a, b, kept):
        assert s[BUDGET].zone == "America/Los_Angeles" and s[BUDGET].drive == 2500.0
        assert s[BUDGET].long_run_hours == 6.0 and s[BUDGET].meta_base == 40.0
        assert s[BUDGET].caps == {"0": 8, "1": 4, "2": 2} and s[BUDGET].job_caps == 24
        assert s[BUDGET].repo_caps == {"org/r": {"agents": 2}}
    assert a[BUDGET].ceilings == {"0": 5000.0, "1": 3000.0, "2": 3500.0, "ask-10": 1200.0}
    assert b[BUDGET].ceilings == {"0": 5000.0, "1": 3000.0, "2": 3500.0, "ask-20": 800.0}
    assert kept[BUDGET].ceilings == {"0": 5000.0, "1": 3000.0, "2": 3500.0}
    sa, sb = spend.summary(a, 100.0), spend.summary(b, 100.0)
    assert sa["day"] == sb["day"] == "1969-12-31"
    assert sa["dollars"] == 50.0 and sb["dollars"] == 12.0
    assert sa["ceilings"]["drive w10 (ask-10)"] == [50.0, 1200.0]
    assert sb["ceilings"]["drive w20 (ask-20)"] == [12.0, 800.0]
    store.append("ask-10", a, 200.0, "budget.configured", BUDGET, cfg | {"drive": 900.0})
    assert store.load("ask-10")[BUDGET].drive == 900.0 and store.load("ask-20")[BUDGET].drive == 2500.0


def test_carry_applies_unambiguous_ask_ownership_to_scoped_rulings_and_runs_without_inventing_owners(
    tmp_path: Path,
) -> None:
    shared = Lane(id="lane-shared", wait=None, channel="C1", asks=frozenset({"ask-20"}))
    solo = Lane(id="lane-solo", wait=None, channel="C2")
    ask10 = Ask(id="ask-10", wait=None, words="a", source="C1/10.0", lane="lane-shared")
    ask11 = Ask(id="ask-11", wait=None, words="s", source="C2/11.0", parent="ask-10", lane="lane-solo")
    ask20 = Ask(id="ask-20", wait=None, words="b", source="C1/20.0", lane="lane-shared")
    runs = [
        Run(id="run-solo", wait=None, role="owner", about="lane-solo", lane="lane-solo", outcome="ok"),
        Run(
            id="run-one",
            wait=None,
            role="owner",
            about="lane-shared",
            lane="lane-shared",
            asks=frozenset({"ask-10"}),
            outcome="ok",
        ),
        Run(id="run-none", wait=None, role="owner", about="lane-shared", lane="lane-shared", outcome="ok"),
        Run(
            id="run-both",
            wait=None,
            role="owner",
            about="lane-shared",
            lane="lane-shared",
            asks=frozenset({"ask-10", "ask-20"}),
            outcome="ok",
        ),
    ]
    legacy = Log(tmp_path / "log.db")
    base = State().put(shared, solo, ask10, ask11, ask20, *runs)
    legacy.persist(State(), base, {}, full=True)
    state, _ = legacy.append(base, 1.0, "ruling", "ask-10", {"words": "ask rule"})
    state, _ = legacy.append(state, 2.0, "ruling", "lane-solo", {"words": "solo rule"})
    state, _ = legacy.append(state, 3.0, "ruling", "lane-shared", {"words": "sourced rule", "source": "ask-20"})
    state, _ = legacy.append(state, 4.0, "ruling", "lane-shared", {"words": "shared rule"})
    legacy.append(state, 5.0, "ruling", "deploys", {"words": "global rule", "source": "chat"})

    store = log.DriveLog(tmp_path / "drives.db")
    assert log.carry(legacy, store, maintenance="upkeep") == ["ask-10", "ask-20", "upkeep"]
    a, b, kept = store.load("ask-10"), store.load("ask-20"), store.load("upkeep")
    assert {"ruling-1", "ruling-2", "run-solo", "run-one"} <= set(a.subjects)
    assert "ruling-3" in b.subjects and not ({"ruling-4", "ruling-5", "run-none", "run-both"} & set(b.subjects))
    assert {"ruling-4", "ruling-5", "run-none", "run-both"} <= set(kept.subjects)
    assert [[e.seq for e in store.events(d)] for d in ("ask-10", "ask-20", "upkeep")] == [[1, 2], [3], [4, 5]]
    reasons = dict(store.db.execute("select row, why from carried where drive = 'upkeep'").fetchall())
    assert reasons["ruling-4"] == "ambiguous: ask-10 ask-20" and reasons["ruling-5"] == "unowned"
    assert reasons["run-none"] == "ambiguous: ask-10 ask-20" and reasons["run-both"] == "ambiguous: ask-10 ask-20"


def _seed_two_drive_legacy(path: Path) -> tuple[Log, dict[str, Any]]:
    cfg = {
        "ceilings": {"0": 5000.0, "1": 3000.0, "2": 3500.0, "ask-10": 1200.0, "ask-20": 800.0},
        "meta": 0.15,
        "zone": "America/Los_Angeles",
        "drive": 2500.0,
        "meta_base": 40.0,
        "long_run_hours": 6.0,
        "caps": {"0": 8, "1": 4, "2": 2},
    }
    shared = Lane(
        id="lane-shared",
        wait=None,
        channel="C1",
        pending=(2, 3),
        held=(1,),
        asks=frozenset({"ask-20"}),
        brief="shared brief",
        ledger=("shared 1", "shared 2"),
        briefed=1,
        session="s-shared",
    )
    solo = Lane(
        id="lane-solo",
        wait=None,
        channel="C2",
        brief="solo brief",
        ledger=("solo 1",),
        briefed=1,
        session="s-solo",
        context="org/r:ctx/solo",
    )
    ask10 = Ask(id="ask-10", wait=None, words="w10", source="C1/10.0", lane="lane-shared")
    ask11 = Ask(id="ask-11", wait=None, words="w11", source="C2/11.0", parent="ask-10", lane="lane-solo")
    ask20 = Ask(id="ask-20", wait=None, words="w20", source="C1/20.0", lane="lane-shared")
    works = [
        Task(id=f"task-{n}.w", wait=None, ask=f"ask-{n}", lane="lane-shared", brief="b", needs={"node": "work"})
        for n in (10, 20)
    ]
    runs = [
        Run(
            id="run-10", wait=None, role="builder", about="task-10.w", lane="lane-shared", dollars=50.0, finished=100.0
        ),
        Run(
            id="run-20", wait=None, role="builder", about="task-20.w", lane="lane-shared", dollars=12.0, finished=100.0
        ),
        Run(
            id="run-30", wait=None, role="owner", about="lane-shared", lane="lane-shared", dollars=99.0, finished=100.0
        ),
    ]
    heard0 = Heard(id="heard:f0", wait=None, kind="owner.said", at=99.0)
    legacy = Log(path)
    base = State().put(shared, solo, ask10, ask11, ask20, *works, *runs, heard0)
    sent = {"lane-shared": ("run-30", {"brief": "shared brief"}), "lane-solo": ("run-10", {"brief": "solo brief"})}
    legacy.persist(State(), base, sent, full=True)
    state, _ = legacy.append(base, 100.0, "ruling", "deploys", {"words": "global rule"})
    state, _ = legacy.append(state, 101.0, "ask.deliverable", "ask-10", {"deliverable": "d10"})
    state, _ = legacy.append(state, 102.0, "ask.deliverable", "ask-20", {"deliverable": "d20"})
    state, _ = legacy.append(state, 103.0, "budget.configured", BUDGET, cfg)
    legacy.persist(state, replace(state, defects=MappingProxyType({"x:Err": 1})), {}, full=False)
    legacy.db.execute("insert into outbox values ('2.0', 'post', '{\"about\": \"ask-10\"}')")
    legacy.db.execute("insert into outbox values ('3.0', 'post', '{\"about\": \"ask-20\"}')")
    legacy.enqueue("tap", "ask-10", {"frame": "f1"})
    legacy.enqueue("tap", "ask-20", {"frame": "f2"})
    return legacy, cfg


def test_carry_back_round_trips_post_carry_work_into_fresh_legacy_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy, cfg = _seed_two_drive_legacy(tmp_path / "legacy.db")
    scoped_path, fresh_path = tmp_path / "scoped.db", tmp_path / "returned.db"
    store = log.DriveLog(scoped_path)
    assert log.carry(legacy, store, maintenance="upkeep") == ["ask-10", "ask-20", "upkeep"]

    a, b = store.load("ask-10"), store.load("ask-20")
    [q1] = [qid for qid, *_ in store.queued("ask-10")]
    a, task_box = store.append(
        "ask-10",
        a,
        104.0,
        "task",
        "ask-11",
        {"brief": "post work", "role": "research", "frame": "f-after", "ledger": "solo 2"},
        done="2.0",
        queued=q1,
    )
    [run_start_id] = [id for id, e in task_box if e.kind == "run.start"]
    a, _ = store.append("ask-10", a, 105.0, "run.ended", "run-5", {"outcome": "ok", "dollars": 25.0}, done=run_start_id)
    a, _ = store.append(
        "ask-10", a, 106.0, "ruling", "lane-shared", {"words": "shared rule", "source": "ask-10", "ledger": "shared 3"}
    )
    a_cfg = cfg | {"ceilings": {k: v for k, v in cfg["ceilings"].items() if k != "ask-20"} | {"ask-10": 1500.0}}
    a, _ = store.append("ask-10", a, 107.0, "budget.configured", BUDGET, a_cfg)
    store.enqueue("ask-10", "tap", "ask-11", {"frame": "f-new"})
    b, _ = store.append("ask-20", b, 108.0, "ruling", "ask-20", {"words": "keep 20"})
    b = b.defect("y:Err")
    store.persist("ask-20", store.load("ask-20"), b, {})

    expected_events = [
        (seq, at, kind, subj, json.loads(data))
        for seq, at, kind, subj, data in store.db.execute(
            "select seq, at, kind, subject, data from events order by seq"
        )
    ]
    expected_outbox = [
        (id, kind, json.loads(data))
        for id, kind, data in store.db.execute("select id, kind, data from outbox order by rowid")
    ]
    expected_inbox = [
        (id, kind, subj, json.loads(data))
        for id, kind, subj, data in store.db.execute("select id, kind, subject, data from inbox order by id")
    ]
    store.db.close()

    assert log.carry_back(scoped_path, fresh_path) == 9
    assert fresh_path.exists()
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        ro = Log(fresh_path, readonly=True)
        reverted = ro.replay()
        assert [(e.seq, e.at, e.kind, e.subject, e.data) for e in ro.events()] == expected_events
        assert [(id, e.kind, e.data) for id, e in ro.pending()] == expected_outbox
        assert "2.0" not in {id for id, _ in ro.pending()} and run_start_id not in {id for id, _ in ro.pending()}
        assert "3.0" in {id for id, _ in ro.pending()}
        assert ro.queued() == expected_inbox
        assert [row[3]["frame"] for row in ro.queued()] == ["f2", "f-new"]
        assert {"heard:f0", "heard:f-after"} <= set(reverted.subjects)
        assert reverted["lane-solo"].brief == "solo brief"
        assert reverted["lane-solo"].ledger == ("solo 1", "solo 2")
        assert reverted["lane-solo"].briefed == 1 and reverted["lane-solo"].context == "org/r:ctx/solo"
        assert reverted["lane-shared"].brief == "shared brief"
        assert reverted["lane-shared"].ledger == ("shared 1", "shared 2", "shared 3")
        assert reverted["lane-shared"].briefed == 1 and reverted["lane-shared"].session == "s-shared"
        assert reverted["lane-shared"].pending == (2, 3) and reverted["lane-shared"].held == (1,)
        assert reverted["lane-shared"].asks == frozenset({"ask-20"})
        assert ro.sent()["lane-shared"] == ("run-30", {"brief": "shared brief"})
        assert ro.sent()["lane-solo"][0] == reverted["lane-solo"].run
        assert reverted.defects == {"x:Err": 1, "y:Err": 1}
        assert reverted[BUDGET].ceilings == {"0": 5000.0, "1": 3000.0, "2": 3500.0, "ask-10": 1500.0, "ask-20": 800.0}
        summary = spend.summary(reverted, 110.0)
        assert summary["dollars"] == 186.0
        assert summary["ceilings"]["drive w10 (ask-10)"] == [75.0, 1500.0]
        assert summary["ceilings"]["drive w20 (ask-20)"] == [12.0, 800.0]
        ro.db.close()

    rw = Log(fresh_path)
    rw.enqueue("tap", "ask-11", {"frame": "f-new"})
    assert [row[3]["frame"] for row in rw.queued()] == ["f2", "f-new"]
    dup_state, dup_box = rw.append(reverted, 111.0, "ruling", "ask-20", {"words": "dup", "frame": "f-after"})
    assert dup_box == [] and "ruling-10" not in dup_state.subjects
    next_state, _ = rw.append(dup_state, 112.0, "ruling", "ask-20", {"words": "after return"})
    assert next_state["ruling-11"].words == "after return"
    rw.db.close()


def test_carry_back_refuses_conflicts_and_unrepresentable_state_without_touching_originals(tmp_path: Path) -> None:
    legacy_path, base_scoped = tmp_path / "legacy.db", tmp_path / "base-scoped.db"
    legacy, cfg = _seed_two_drive_legacy(legacy_path)
    base_store = log.DriveLog(base_scoped)
    assert log.carry(legacy, base_store, maintenance="upkeep") == ["ask-10", "ask-20", "upkeep"]
    base_store.db.close()
    legacy.db.close()

    existing = tmp_path / "existing.db"
    existing.write_bytes(b"keep-me")
    with pytest.raises(StateError, match="already exists"):
        log.carry_back(base_scoped, existing)
    assert existing.read_bytes() == b"keep-me"

    with pytest.raises(StateError, match="not a DriveLog"):
        log.carry_back(legacy_path, out_non := tmp_path / "non-drive.db")
    assert not out_non.exists()

    def clone(name: str) -> tuple[Path, log.DriveLog, Path]:
        src = tmp_path / f"{name}-scoped.db"
        shutil.copy2(base_scoped, src)
        return src, log.DriveLog(src), tmp_path / f"{name}-out.db"

    def refuse(src: Path, st: log.DriveLog, out: Path, pattern: str) -> None:
        st.db.close()
        before = src.read_bytes()
        with pytest.raises(StateError, match=pattern):
            log.carry_back(src, out)
        assert not out.exists() and src.read_bytes() == before

    # 1. Ownership conflict: same non-Lane/non-Budget subject owned by two drives.
    src, st, out = clone("dup-sub")
    st.db.execute("drop trigger one_drive")
    raw_ask = st.db.execute("select kind, data from subjects where drive='ask-10' and id='ask-10'").fetchone()
    st.db.execute("insert into subjects values ('ask-20', 'ask-10', ?, ?)", raw_ask)
    refuse(src, st, out, "ask-10.*multiple drives")

    # 2. Split-lane scalar config conflict (stopped on one drive only).
    src, st, out = clone("lane-cfg")
    a = st.load("ask-10")
    st.persist("ask-10", a, a.put(replace(a["lane-shared"], stopped="paused")), {})
    refuse(src, st, out, "lane-shared.*stopped")

    # 3. Split-lane concurrent turns / baselines on both drives.
    src, st, out = clone("lane-turns")
    st.append("ask-10", st.load("ask-10"), 110.0, "lane.asked", "lane-shared", {"text": "a"})
    st.append("ask-20", st.load("ask-20"), 111.0, "lane.asked", "lane-shared", {"text": "b"})
    refuse(src, st, out, "sent baseline|turns or sessions")

    # 4. Split-lane brief overwrite conflicting with carried brief.
    src, st, out = clone("lane-brief")
    a = st.load("ask-10")
    st.persist("ask-10", a, a.put(replace(a["lane-shared"], brief="diverged brief")), {})
    refuse(src, st, out, "lane-shared.*notes")

    # 5. Split-lane ledger notes diverged across two drives.
    src, st, out = clone("lane-ledger")
    st.append(
        "ask-10", st.load("ask-10"), 110.0, "ruling", "lane-shared", {"words": "a", "source": "ask-10", "ledger": "a1"}
    )
    st.append(
        "ask-20", st.load("ask-20"), 111.0, "ruling", "lane-shared", {"words": "b", "source": "ask-20", "ledger": "b1"}
    )
    refuse(src, st, out, "lane-shared.*notes")

    # 6. Budget global field divergence across drives.
    src, st, out = clone("budget-drive")
    st.append("ask-10", st.load("ask-10"), 110.0, "budget.configured", BUDGET, cfg | {"drive": 900.0})
    refuse(src, st, out, "budget.*drive")

    # 7. Budget rank ceiling divergence across drives.
    src, st, out = clone("budget-rank")
    bad_rank = cfg | {"ceilings": cfg["ceilings"] | {"2": 1000.0}}
    st.append("ask-10", st.load("ask-10"), 110.0, "budget.configured", BUDGET, bad_rank)
    refuse(src, st, out, "budget.*rank ceilings")

    # 8. Unsupported extra state key, unknown carried provenance, and lagging drive state.
    src, st, out = clone("extra-state")
    st.db.execute("insert into state values ('ask-10', 'custom.cursor', '1')")
    refuse(src, st, out, "unsupported state keys.*custom\\.cursor")

    src, st, out = clone("bad-carried")
    st.db.execute("insert into carried values ('upkeep', 'note-1', 'redacted', '{}')")
    refuse(src, st, out, "unsupported carried provenance.*note-1")

    src, st, out = clone("behind")
    st.db.execute("insert into events values (99, 'ask-10', 200.0, 'ruling', 'ask-10', '{\"words\": \"late\"}')")
    refuse(src, st, out, "behind.*ask-10")
