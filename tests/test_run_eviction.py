from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from cc_unichat import hosts, log, mcp, reduce, run, web
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Effect, Run, State, Task
from cc_unichat.spend import BUDGET, DEFAULT

LA = "America/Los_Angeles"
NY = "America/New_York"


def ts(year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0, zone: str = LA) -> float:
    return datetime(year, month, day, hour, minute, second, tzinfo=ZoneInfo(zone)).timestamp()


def fold(events: Log) -> State:
    state = State()
    for ev in events.events():
        state, _ = reduce.reduce(state, ev)
    return state


def step(events: Log, state: State, at: float, kind: str, subject: str, data: dict[str, Any]) -> tuple[State, Any]:
    return events.append(state, at, kind, subject, data)


def open_lane_ask(
    events: Log, state: State, at: float, lane: str = "lane-a", text: str = "do work"
) -> tuple[State, str]:
    state, _ = step(
        events,
        state,
        at,
        "owner.said",
        f"https://acme.slack.com/archives/C1/p{int(at * 1000)}",
        {"text": text, "channel": "C1"},
    )
    ask_id = f"ask-{state.seq}"
    state, _ = step(
        events, state, at + 1, "judge.answered", ask_id, {"question": "route", "lane": lane, "channel": "C1"}
    )
    owner_run = state[lane].run
    if owner_run and state[owner_run].open:
        state, _ = step(events, state, at + 2, "run.ended", owner_run, {"outcome": "ok"})
    return state, ask_id


def close_ask(events: Log, state: State, at: float, ask_id: str) -> State:
    state, out = step(
        events, state, at, "say", ask_id, {"doc": {"blocks": [{"kind": "text", "text": "All done."}]}, "done": True}
    )
    pid = next(e.data["post"] for _, e in out if e.kind == "publish")
    state, _ = step(
        events, state, at + 1, "post.published", pid, {"ref": f"https://acme.slack.com/archives/C1/p{state.seq}"}
    )
    return state


def test_eligibility_and_day_boundary_timezone_including_dst(tmp_path: Path) -> None:
    events, state = Log(tmp_path / "tz.db"), State()
    # 2026-03-08 is US spring-forward (23-hour day in America/Los_Angeles); 2026-11-01 is fall-back (25-hour day).
    day1 = ts(2026, 3, 8, 12, 0, 0, LA)
    midnight_d2 = ts(2026, 3, 9, 0, 0, 0, LA)
    state, _ = step(events, state, day1, "budget.configured", BUDGET, DEFAULT | {"zone": LA})
    state, ask1 = open_lane_ask(events, state, day1 + 10, "lane-a", "spring work")
    state, _ = step(events, state, day1 + 20, "task", ask1, {"brief": "build feature", "role": "research"})
    t1 = f"task-{state.seq}"
    r1 = next(r.id for r in state.live(Run) if r.about == t1)
    state, _ = step(
        events, state, midnight_d2 - 10, "run.ended", r1, {"outcome": "ok", "dollars": 1.2, "result": "done"}
    )
    # Task-bound jev run ended before midnight_d2 is also eligible once task + ask close.
    state, _ = step(
        events,
        state,
        midnight_d2 - 9,
        "judge.answered",
        t1,
        {"question": "advice", "note": None, "spent": [{"model": "sonnet", "tokens": {"input": 10}, "dollars": 0.01}]},
    )
    jev_task_run = f"run-{state.seq}.jev0"
    # Ask-bound jev run (no task) must NOT be evicted.
    state, _ = step(
        events,
        state,
        midnight_d2 - 8,
        "judge.answered",
        ask1,
        {"question": "advice", "note": None, "spent": [{"model": "sonnet", "tokens": {"input": 10}, "dollars": 0.01}]},
    )
    jev_ask_run = f"run-{state.seq}.jev0"
    # Exact sub-millisecond boundary test: run ending 1ms before midnight_d2.
    state, _ = step(events, state, midnight_d2 - 7, "task", ask1, {"brief": "edge before", "role": "research"})
    t1b = f"task-{state.seq}"
    r1b = next(r.id for r in state.live(Run) if r.about == t1b)
    state, _ = step(events, state, midnight_d2 - 0.001, "run.ended", r1b, {"outcome": "ok", "dollars": 0.2})
    state, out = step(
        events,
        state,
        midnight_d2 - 0.0005,
        "say",
        ask1,
        {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True},
    )
    pid = next(e.data["post"] for _, e in out if e.kind == "publish")
    state, _ = step(
        events,
        state,
        midnight_d2 - 0.0001,
        "post.published",
        pid,
        {"ref": f"https://acme.slack.com/archives/C1/p{state.seq}"},
    )
    assert not state[t1].open and not state[ask1].open
    # Still on Day 1: nothing evicted yet.
    assert (
        r1 in state.subjects
        and r1b in state.subjects
        and jev_task_run in state.subjects
        and jev_ask_run in state.subjects
    )

    # Task ending at exact midnight_d2 belongs to Day 2 -> NOT evicted on Day 2!
    state, ask2 = open_lane_ask(events, state, midnight_d2 + 1, "lane-b", "boundary work")
    state, _ = step(events, state, midnight_d2 + 4, "task", ask2, {"brief": "boundary task", "role": "research"})
    t2 = f"task-{state.seq}"
    r2 = next(r.id for r in state.live(Run) if r.about == t2)
    state, _ = step(events, state, midnight_d2, "run.ended", r2, {"outcome": "ok", "dollars": 0.5})
    state = close_ask(events, state, midnight_d2 + 5, ask2)

    # On Day 2: Day 1 closed task runs (-1ms boundary included) evicted; Day 2 boundary, owner, and ask-jev runs kept.
    assert r1 not in state.subjects and r1b not in state.subjects and jev_task_run not in state.subjects
    assert r2 in state.subjects and jev_ask_run in state.subjects
    assert any(r.role == "owner" for r in state.of(Run))

    # Fall-back 25-hour day in America/New_York: 23.5h after start is STILL same day, 25h crosses midnight.
    fb_start = ts(2026, 11, 1, 0, 0, 0, NY)
    fb_late_same_day = fb_start + 24 * 3600 + 1800  # 11:30 PM EST on Nov 1 (24.5h into 25h day)
    fb_next_day = ts(2026, 11, 2, 0, 0, 0, NY)
    state, _ = step(events, state, fb_start + 10, "budget.configured", BUDGET, DEFAULT | {"zone": NY})
    assert r2 not in state.subjects  # Day 2 run from March now evicted too
    state, ask3 = open_lane_ask(events, state, fb_start + 20, "lane-c", "fallback work")
    state, _ = step(events, state, fb_start + 30, "task", ask3, {"brief": "fallback task", "role": "research"})
    t3 = f"task-{state.seq}"
    r3 = next(r.id for r in state.live(Run) if r.about == t3)
    state, _ = step(events, state, fb_start + 40, "run.ended", r3, {"outcome": "ok", "dollars": 0.4})
    state = close_ask(events, state, fb_start + 50, ask3)
    # 24.5h later is STILL Nov 1 in NY (25h DST day) -> r3 stays!
    state, _ = step(events, state, fb_late_same_day, "ruling", "lane-c", {"words": "still nov 1"})
    assert r3 in state.subjects
    # At Nov 2 00:00 EST -> r3 is evicted!
    state, _ = step(events, state, fb_next_day, "ruling", "lane-c", {"words": "now nov 2"})
    assert r3 not in state.subjects

    # Immutable log still holds every event; replay parity matches full fold.
    assert len(events.events()) == state.seq
    assert Log(tmp_path / "tz.db").replay() == state
    assert fold(events) == state
    assert set(Log(tmp_path / "tz.db").replay(rebuild=True).subjects) == set(state.subjects)


def test_noneligibility_guards_open_task_ask_cleanup_deps_follow_session_partial(tmp_path: Path) -> None:
    events, state = Log(tmp_path / "guards.db"), State()
    d1, d2 = ts(2026, 5, 1, 10, 0, 0, LA), ts(2026, 5, 2, 10, 0, 0, LA)
    state, _ = step(events, state, d1, "budget.configured", BUDGET, DEFAULT | {"zone": LA})

    # 1. Closed task on OPEN ask -> kept until ask closes.
    state, ask_open = open_lane_ask(events, state, d1 + 1, "lane-1", "open ask")
    state, _ = step(events, state, d1 + 10, "task", ask_open, {"brief": "t-open-ask", "role": "research"})
    r_open_ask = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")
    state, _ = step(events, state, d1 + 11, "run.ended", r_open_ask, {"outcome": "ok", "dollars": 1.0})

    # 2. Open task with finished first run (retried after unstarted) -> kept.
    state, ask_retry = open_lane_ask(events, state, d1 + 20, "lane-2", "retry ask")
    state, _ = step(events, state, d1 + 25, "task", ask_retry, {"brief": "t-retry", "role": "research"})
    t_retry = f"task-{state.seq}"
    r_retry1 = next(r.id for r in state.live(Run) if r.about == t_retry)
    state, _ = step(events, state, d1 + 26, "run.ended", r_retry1, {"outcome": "unstarted"})

    # 3. Pending Release -> kept until host.released; shared=True (released=False) -> kept.
    state, ask_rel = open_lane_ask(events, state, d1 + 30, "lane-3", "release ask")
    state, _ = step(events, state, d1 + 35, "task", ask_rel, {"brief": "t-rel", "role": "builder"})
    r_rel = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")
    state, _ = step(
        events, state, d1 + 36, "run.started", r_rel, {"host": "box-1", "workspace": "w-1", "stream": "/s/rel.jsonl"}
    )
    state, _ = step(events, state, d1 + 37, "run.ended", r_rel, {"outcome": "ok", "dollars": 1.0})
    state, _ = step(events, state, d1 + 38, "task", ask_rel, {"brief": "t-shared", "role": "builder"})
    r_shared = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")
    state, _ = step(
        events, state, d1 + 39, "run.started", r_shared, {"host": "box-2", "workspace": "w-2", "stream": "/s/sh.jsonl"}
    )
    state, _ = step(events, state, d1 + 40, "run.ended", r_shared, {"outcome": "ok", "dollars": 1.0})
    state, _ = step(
        events,
        state,
        d1 + 41,
        "host.released",
        f"release-{r_shared}",
        {"host": "box-2", "workspace": "w-2", "shared": True},
    )
    state = close_ask(events, state, d1 + 42, ask_rel)

    # 4. Stopped lane with open cleanup task -> kept until cleanup closes.
    state, ask_stop = open_lane_ask(events, state, d1 + 50, "lane-stop", "stop ask")
    state, _ = step(events, state, d1 + 55, "task", ask_stop, {"brief": "t-stop", "role": "research"})
    r_stop = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")
    state, _ = step(events, state, d1 + 56, "run.ended", r_stop, {"outcome": "ok", "dollars": 1.0})
    state, _ = step(events, state, d1 + 57, "lane.stopped", "lane-stop", {"why": "halt"})
    cleanup_task = next(t.id for t in state.live(Task) if t.needs.get("cleanup_for") == "lane-stop")

    # 5. Closed task/ask referenced by an open downstream task via `after` -> kept for dep_evidence!
    state, ask_dep1 = open_lane_ask(events, state, d1 + 60, "lane-dep", "dep upstream")
    state, _ = step(events, state, d1 + 65, "task", ask_dep1, {"brief": "upstream work", "role": "research"})
    t_up = f"task-{state.seq}"
    r_up = next(r.id for r in state.live(Run) if r.about == t_up)
    state, _ = step(events, state, d1 + 66, "run.ended", r_up, {"outcome": "ok", "result": "upstream artifact"})
    state = close_ask(events, state, d1 + 67, ask_dep1)
    state, ask_dep2 = open_lane_ask(events, state, d1 + 68, "lane-dep", "dep downstream")
    state, _ = step(
        events, state, d1 + 70, "task", ask_dep2, {"brief": "downstream work", "role": "research", "after": [t_up]}
    )
    t_down = f"task-{state.seq}"
    r_down = next(r.id for r in state.live(Run) if r.about == t_down)

    # 6. Closed box job with open `follow` caller -> kept; session shared with open task `agent_id` -> kept.
    state, ask_fol = open_lane_ask(events, state, d1 + 80, "lane-fol", "follow ask")
    state, _ = step(events, state, d1 + 85, "task", ask_fol, {"brief": "caller", "role": "research"})
    r_caller = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")
    state, ask_job = open_lane_ask(events, state, d1 + 86, "lane-fol", "job ask")
    state, _ = step(
        events,
        state,
        d1 + 88,
        "task",
        ask_job,
        {"brief": "echo hi", "role": "job", "needs": {"command": "echo hi", "host": "local", "follow": r_caller}},
    )
    r_job = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")
    state, _ = step(events, state, d1 + 89, "run.ended", r_job, {"outcome": "ok"})
    state = close_ask(events, state, d1 + 90, ask_job)

    state, ask_s1 = open_lane_ask(events, state, d1 + 100, "lane-sess", "session 1")
    state, _ = step(events, state, d1 + 105, "task", ask_s1, {"brief": "sess 1", "role": "research"})
    r_s1 = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")
    state, _ = step(
        events, state, d1 + 106, "run.ended", r_s1, {"outcome": "ok", "dollars": 5.0, "session": "bc-follow"}
    )
    state = close_ask(events, state, d1 + 107, ask_s1)
    state, ask_s2 = open_lane_ask(events, state, d1 + 108, "lane-sess", "session 2")
    state, _ = step(
        events,
        state,
        d1 + 110,
        "task",
        ask_s2,
        {"brief": "sess 2", "role": "research", "needs": {"agent_id": "bc-follow"}},
    )
    r_s2 = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")

    # 7. Unsettled partial heartbeat run -> kept until run.usage settles it.
    state, ask_part = open_lane_ask(events, state, d1 + 120, "lane-part", "partial ask")
    state, _ = step(events, state, d1 + 125, "task", ask_part, {"brief": "partial", "role": "research"})
    r_part = next(r.id for r in state.live(Run) if r.about == f"task-{state.seq}")
    state, _ = step(events, state, d1 + 126, "run.alive", r_part, {"dollars": 1.0, "tokens": {"opus/input": 100}})
    state, _ = step(events, state, d1 + 127, "run.ended", r_part, {"outcome": "lost"})
    state, _ = step(events, state, d1 + 128, "task.stopped", f"task-{int(r_part[4:])}", {"why": "give up"})
    state = close_ask(events, state, d1 + 129, ask_part)

    # Roll over to Day 2: ALL 8 non-eligible runs must remain in folded state!
    state, _ = step(events, state, d2, "ruling", "lane-1", {"words": "day 2"})
    for rid in (r_open_ask, r_retry1, r_rel, r_shared, r_stop, r_up, r_job, r_s1, r_part):
        assert rid in state.subjects, f"{rid} was evicted despite non-eligibility"
    assert hosts.dep_evidence(state, state[t_down])[0]["result"] == "upstream artifact"

    # Follow-up session accounting still subtracts r_s1 ($5) from r_s2 ($8 -> $3)!
    state, _ = step(events, state, d2 + 1, "run.ended", r_s2, {"outcome": "ok", "dollars": 8.0, "session": "bc-follow"})
    assert state[r_s2].dollars == pytest.approx(3.0)
    assert r_s1 not in state.subjects  # unpinned now that r_s2 closed!

    # Unlocking each remaining guard evicts its run immediately on Day 2:
    state = close_ask(events, state, d2 + 2, ask_open)
    assert r_open_ask not in state.subjects

    state, _ = step(events, state, d2 + 5, "host.released", f"release-{r_rel}", {"host": "box-1", "workspace": "w-1"})
    assert r_rel not in state.subjects
    assert r_shared in state.subjects  # shared=True left released=False -> still kept

    state, _ = step(events, state, d2 + 6, "task.stopped", cleanup_task, {"why": "verified"})
    assert r_stop not in state.subjects

    state, _ = step(events, state, d2 + 7, "run.ended", r_down, {"outcome": "ok"})
    assert r_up not in state.subjects

    state, _ = step(events, state, d2 + 8, "run.ended", r_caller, {"outcome": "ok"})
    assert r_job not in state.subjects

    state, _ = step(events, state, d2 + 9, "run.usage", r_part, {"dollars": 2.5, "tokens": {"opus/input": 250}})
    assert r_part not in state.subjects
    assert events.run(r_part, state).dollars == pytest.approx(2.5)

    assert Log(tmp_path / "guards.db").replay() == state
    assert fold(events) == state
    rebuilt = Log(tmp_path / "guards.db").replay(rebuild=True)
    assert {r.id for r in rebuilt.of(Run) if r.role != "side"} == {r.id for r in state.of(Run) if r.role != "side"}


@pytest.mark.anyio
async def test_pre_upgrade_saved_state_prunes_on_load_without_refold_and_restart_is_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "upgrade.db"
    events, state = Log(db), State()
    d1, d2 = ts(2026, 6, 1, 10, 0, 0, LA), ts(2026, 6, 2, 10, 0, 0, LA)
    state, _ = step(events, state, d1, "budget.configured", BUDGET, DEFAULT | {"zone": LA})
    state, ask1 = open_lane_ask(events, state, d1 + 1, "lane-a", "old work")
    state, _ = step(events, state, d1 + 5, "task", ask1, {"brief": "build old", "role": "research"})
    t1 = f"task-{state.seq}"
    r1 = next(r.id for r in state.live(Run) if r.about == t1)
    state, _ = step(
        events,
        state,
        d1 + 6,
        "run.ended",
        r1,
        {"outcome": "ok", "dollars": 2.0, "result": "Completed old task with six full words."},
    )
    old_run = state[r1]
    state = close_ask(events, state, d1 + 7, ask1)
    state, _ = step(events, state, d2, "ruling", "lane-a", {"words": "day 2 marker"})
    assert r1 not in state.subjects

    # Simulate pre-upgrade saved state: re-insert r1 into `subjects` table while seq is on Day 2.
    events.db.execute(log.UPSERT_SUB, log.row(old_run))
    assert events.db.execute("select 1 from subjects where id = ?", (r1,)).fetchone() is not None
    event_count = len(events.events())
    events.db.close()

    # Upgrade load prunes r1 WITHOUT invoking reduce() and deletes it from `subjects` while retaining `events`.
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        reopened = Log(db)
        loaded = reopened.replay()
        assert loaded == state and r1 not in loaded.subjects
        assert reopened.db.execute("select 1 from subjects where id = ?", (r1,)).fetchone() is None
        assert len(reopened.events()) == event_count
        reopened.db.close()

        # Second restart does zero DB writes.
        second = Log(db)
        assert second.replay() == state
        assert second.db.total_changes == 0
        second.db.close()

    # Restart across midnight via daemon.started evicts Day 2 runs and emits no title effects for evicted runs.
    d3 = ts(2026, 6, 3, 9, 0, 0, LA)
    d2_log = Log(db)
    state, ask2 = open_lane_ask(d2_log, state, d2 + 10, "lane-b", "day 2 work")
    state, _ = step(d2_log, state, d2 + 15, "task", ask2, {"brief": "build d2", "role": "research"})
    t2 = f"task-{state.seq}"
    r2 = next(r.id for r in state.live(Run) if r.about == t2)
    state, _ = step(
        d2_log,
        state,
        d2 + 16,
        "run.ended",
        r2,
        {"outcome": "ok", "result": "Finished day two build with enough words."},
    )
    state = close_ask(d2_log, state, d2 + 17, ask2)
    assert r2 in state.subjects
    d2_log.db.execute("delete from outbox")
    d2_log.db.close()

    daemon = Daemon(Log(db), {}, now=lambda: d3)
    after = daemon.started()
    if daemon.timer:
        daemon.timer.cancel()
    assert r2 not in after.subjects
    assert not any(e.kind == "title" and e.data.get("about") == r2 for _, e in daemon.log.pending())
    assert daemon.log.run(r2, after) is not None
    # Read-only DB open still reads evicted runs cleanly without writing disk.
    ro = tmp_path / "ro.db"
    with sqlite3.connect(db) as src, sqlite3.connect(ro) as dst:
        src.backup(dst)
    ro.chmod(0o444)
    try:
        ro_log = Log(ro, readonly=True)
        assert ro_log.run(r1, after).dollars == pytest.approx(2.0)
        ro_log.db.close()
    finally:
        ro.chmod(0o644)


@pytest.mark.anyio
async def test_late_events_accounting_exactly_once_and_stale_receipts(tmp_path: Path) -> None:
    db = tmp_path / "late.db"
    events, state = Log(db), State()
    d1, d2 = ts(2026, 7, 1, 10, 0, 0, LA), ts(2026, 7, 2, 10, 0, 0, LA)
    state, _ = step(events, state, d1, "budget.configured", BUDGET, DEFAULT | {"zone": LA})

    # Unsettled lost run r1 on Day 1 -> evicted on Day 2, then late run.ended arrives via Daemon.execute!
    state, ask1 = open_lane_ask(events, state, d1 + 1, "lane-a", "late accounting")
    state, _ = step(events, state, d1 + 5, "task", ask1, {"brief": "work 1", "role": "research"})
    t1 = f"task-{state.seq}"
    r1 = next(r.id for r in state.live(Run) if r.about == t1)
    state, _ = step(events, state, d1 + 6, "run.started", r1, {"host": "local", "stream": "/s/1.jsonl", "pid": 10})
    state, _ = step(events, state, d1 + 7, "run.ended", r1, {"outcome": "lost"})
    state, _ = step(events, state, d1 + 8, "task.stopped", t1, {"why": "stopped"})
    state = close_ask(events, state, d1 + 9, ask1)

    # Same-session pair on Day 1: r_early unsettled ($0), r_later settled cumulative ($5) -> both evicted on Day 2.
    state, ask2 = open_lane_ask(events, state, d1 + 20, "lane-b", "session pair")
    state, _ = step(events, state, d1 + 25, "task", ask2, {"brief": "early", "role": "research"})
    t_early = f"task-{state.seq}"
    r_early = next(r.id for r in state.live(Run) if r.about == t_early)
    state, _ = step(events, state, d1 + 26, "run.started", r_early, {"host": "cursor:bc-pair", "stream": "/s/e.jsonl"})
    state, _ = step(events, state, d1 + 27, "run.ended", r_early, {"outcome": "stopped"})
    state, _ = step(
        events,
        state,
        d1 + 28,
        "host.released",
        f"release-{r_early}",
        {"host": "cursor:bc-pair", "workspace": "bc-pair"},
    )
    state, _ = step(events, state, d1 + 29, "task", ask2, {"brief": "later", "role": "research"})
    t_later = f"task-{state.seq}"
    r_later = next(r.id for r in state.live(Run) if r.about == t_later)
    state, _ = step(events, state, d1 + 30, "run.started", r_later, {"host": "cursor:bc-pair", "stream": "/s/l.jsonl"})
    state, _ = step(
        events, state, d1 + 31, "run.ended", r_later, {"outcome": "ok", "dollars": 5.0, "session": "bc-pair"}
    )
    state, _ = step(
        events,
        state,
        d1 + 32,
        "host.released",
        f"release-{r_later}",
        {"host": "cursor:bc-pair", "workspace": "bc-pair"},
    )
    state = close_ask(events, state, d1 + 33, ask2)

    state, _ = step(events, state, d2, "ruling", "lane-a", {"words": "day 2"})
    assert r1 not in state.subjects and r_early not in state.subjects and r_later not in state.subjects
    events.db.close()

    seen_runs: list[Run] = []

    async def fake_stop(eid: str, eff: Effect, st: State) -> tuple[str, str, dict[str, Any]]:
        seen_runs.append(st[eff.data["run"]])
        return (
            "run.ended",
            eff.data["run"],
            {"outcome": "stopped", "dollars": 3.25, "tokens": {"opus/input": 325}, "model": "opus"},
        )

    daemon = Daemon(Log(db), {"run.stop": fake_stop}, now=lambda: d2 + 10)
    # First late outbox run.stop resolves evicted r1 from log and submits run.usage ONCE.
    await daemon.execute("99.0", Effect("run.stop", {"run": r1}))
    assert len(seen_runs) == 1 and seen_runs[0].stream == "/s/1.jsonl"
    rec1 = daemon.log.run(r1, daemon.state)
    assert rec1 is not None and rec1.dollars == pytest.approx(3.25) and rec1.tokens == {"opus/input": 325}
    usage_events = [e for e in daemon.log.events() if e.kind == "run.usage" and e.subject == r1]
    assert len(usage_events) == 1

    # Second late run.stop is dropped cleanly — NO second run.usage and NO double charge!
    await daemon.execute("99.1", Effect("run.stop", {"run": r1}))
    usage_events = [e for e in daemon.log.events() if e.kind == "run.usage" and e.subject == r1]
    assert len(usage_events) == 1
    assert daemon.log.run(r1, daemon.state).dollars == pytest.approx(3.25)

    # Direct duplicate run.usage still preserves exactly-once accounting on log read.
    daemon.submit("run.usage", r1, {"dollars": 9.99, "tokens": {"opus/input": 999}})
    assert daemon.log.run(r1, daemon.state).dollars == pytest.approx(3.25)

    # Late no-session $3 for evicted r_early is covered by evicted peer r_later ($5 cumulative) -> $0, not $3!
    daemon.submit("run.usage", r_early, {"dollars": 3.0, "tokens": {"opus/input": 300}})
    assert daemon.log.run(r_early, daemon.state).dollars == pytest.approx(0.0)
    assert daemon.log.run(r_later, daemon.state).dollars == pytest.approx(5.0)

    # Stale receipts on evicted runs produce zero new defects and zero crashes.
    before_defects = dict(daemon.state.defects)
    for kind, data in (
        ("run.started", {"host": "local", "stream": "/s/1.jsonl"}),
        ("run.alive", {"progress": "stale"}),
        ("run.ended", {"outcome": "lost", "dollars": 8.0}),
        ("run.held", {"run": r1}),
        ("titled", {"title": "Stale title", "text": "x"}),
    ):
        daemon.submit(kind, r1, data)
    daemon.submit("host.released", f"release-{r1}", {"host": "local", "workspace": "w"})
    if daemon.timer:
        daemon.timer.cancel()
    assert dict(daemon.state.defects) == before_defects
    assert fold(daemon.log) == daemon.state
    assert set(daemon.log.replay(rebuild=True).subjects) == set(daemon.state.subjects)


@pytest.mark.anyio
async def test_historical_reads_show_mcp_web_history_steps_box_and_change_ownership(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "hist.db"
    stream = tmp_path / "run.jsonl"
    stream.write_text(
        json.dumps({"type": "ccu.start", "host": "local"})
        + "\n"
        + json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "Checked the parser."}]}})
        + "\n"
        + json.dumps({"type": "job.out", "text": "line one"})
        + "\n"
        + json.dumps({"type": "result", "exit": 0, "subtype": "success", "is_error": False, "result": "line one"})
        + "\n"
        + json.dumps({"type": "ccu.exit", "code": 0})
        + "\n"
    )
    events, state = Log(db), State()
    d1, d2 = ts(2026, 8, 1, 10, 0, 0, LA), ts(2026, 8, 2, 10, 0, 0, LA)
    state, _ = step(events, state, d1, "budget.configured", BUDGET, DEFAULT | {"zone": LA})
    state, ask1 = open_lane_ask(events, state, d1 + 1, "lane-a", "Ship parser fix")
    state, _ = step(events, state, d1 + 5, "task", ask1, {"brief": "Fix parser edge case", "role": "research"})
    t1 = f"task-{state.seq}"
    r1 = next(r.id for r in state.live(Run) if r.about == t1)
    state, _ = step(events, state, d1 + 6, "run.started", r1, {"host": "local", "stream": str(stream), "pid": 55})
    result_text = "Fixed the parser edge case across all modules cleanly."
    state, _ = step(
        events,
        state,
        d1 + 7,
        "run.ended",
        r1,
        {"outcome": "ok", "dollars": 1.75, "tokens": {"opus/input": 175}, "model": "opus", "result": result_text},
    )
    state, _ = step(events, state, d1 + 8, "titled", r1, {"title": "Parser edge case fixed", "text": result_text})
    # Open PR held by r1 tests Change.holder ownership after r1 is evicted.
    head = "a" * 40
    state, _ = step(
        events, state, d1 + 9, "change.reported", "o/r#42", {"run": r1, "head": head, "ready": False, "why": "wip"}
    )
    # Box job whose output can still be read via box_lines after eviction.
    state, _ = step(
        events,
        state,
        d1 + 10,
        "task",
        ask1,
        {"brief": "echo test", "role": "job", "needs": {"command": "echo test", "host": "local"}},
    )
    t_job = f"task-{state.seq}"
    r_job = next(r.id for r in state.live(Run) if r.about == t_job)
    state, _ = step(events, state, d1 + 11, "run.started", r_job, {"host": "local", "stream": str(stream), "pid": 56})
    state, _ = step(events, state, d1 + 12, "run.ended", r_job, {"outcome": "ok", "result": "line one"})
    state = close_ask(events, state, d1 + 13, ask1)
    # Capture pre-eviction history moments for exact comparison!
    pre_hist = web.history(events.events(), state)
    pre_r1_moment = next(m for m in pre_hist if m["kind"] == "run.ended" and m["subject"] == r1)

    # Evict on Day 2.
    state, _ = step(events, state, d2, "ruling", "lane-a", {"words": "day 2"})
    assert r1 not in state.subjects and r_job not in state.subjects
    events.db.close()

    daemon = Daemon(Log(db), {}, now=lambda: d2 + 5)
    w = web.Web(daemon)

    # 1. ccu show run / task / task --list / unknown
    shown_run = daemon.answer({"kind": "show", "subject": r1})
    assert (
        shown_run["id"] == r1
        and shown_run["dollars"] == pytest.approx(1.75)
        and shown_run["title"] == "Parser edge case fixed"
    )
    shown_task = daemon.answer({"kind": "show", "subject": t1})
    assert shown_task["runs"] == [r1]
    assert daemon.answer({"kind": "show", "subject": t1, "data": {"list": True}})[r1] == "Run closed"
    assert daemon.answer({"kind": "show", "subject": "run-999999"}) == {"unknown": "run-999999"}

    # 2. mcp.run_show on closed task fetches task + evicted run result
    monkeypatch.setattr(
        mcp.cli, "rpc", lambda kind, subj, **d: daemon.answer({"kind": kind, "subject": subj, "data": d})
    )
    mcp_text = mcp.run_show(t1)
    assert t1 in mcp_text and r1 in mcp_text and "Parser edge case fixed" in mcp_text

    # 3. web.item_row for evicted run and closed task
    run_item = web.item_row(daemon.state, r1, d2 + 5, daemon.log)
    assert run_item is not None and run_item["kind"] == "run" and run_item["ask"] == ask1
    assert run_item["lane"] == "lane-a" and run_item["summary"] == "Parser edge case fixed" and run_item["has_steps"]
    task_item = web.item_row(daemon.state, t1, d2 + 5, daemon.log)
    assert task_item is not None and task_item["runs"] == [r1]
    assert web.item_row(daemon.state, "run-999999", d2 + 5, daemon.log) is None

    # 4. web History page matches pre-eviction moment exactly!
    page_hist = w.page()["history"]
    post_r1_moment = next(m for m in page_hist if m["kind"] == "run.ended" and m["subject"] == r1)
    assert post_r1_moment == pre_r1_moment
    assert web.history(daemon.log.events(), daemon.state, daemon.log) == pre_hist

    # 5. HTTP GET /api/run/<id>/steps and /api/item/<id> serve evicted run from log
    import httpx

    [url] = await w.listen(0)
    async with httpx.AsyncClient(base_url=url, headers={"X-CCU-Token": w.token}) as client:
        step_resp = await client.get(f"/api/run/{r1}/steps")
        assert step_resp.status_code == 200
        assert any("Checked the parser." in s["description"] for s in step_resp.json()["steps"])
        item_resp = await client.get(f"/api/item/{r1}")
        assert item_resp.status_code == 200 and item_resp.json()["id"] == r1

    # 6. box_lines reads evicted box job's stream and exit code
    lines, code = run.box_lines(daemon.state, t_job, {}, daemon.log)
    assert lines == ["line one"] and code == 0

    # 7. Change.holder ownership: evicted closed holder is treated as gone, so operator can release hold.
    rel_ans = daemon.answer({"kind": "change.reported", "subject": "o/r#42", "data": {"head": head, "ready": True}})
    if daemon.timer:
        daemon.timer.cancel()
    assert "refused" not in rel_ans and daemon.state["o/r#42"].ready is True


def test_drive_gate_dependency_pinning_and_evicted_drive_task_reads(tmp_path: Path) -> None:
    db = tmp_path / "drive.db"
    events, state = Log(db), State()
    d1, d2 = ts(2026, 9, 1, 10, 0, 0, LA), ts(2026, 9, 2, 10, 0, 0, LA)
    state, _ = step(events, state, d1, "budget.configured", BUDGET, DEFAULT | {"zone": LA})
    state, _ = step(events, state, d1 + 1, "lane.configured", "lane-d", {"channel": "C1"})
    drive_def = {
        "deliverable": "Ship drive item",
        "items": [
            {
                "id": "a",
                "worker": "research",
                "brief": "research a",
                "criteria": [{"text": "c1 passes", "check": "c1"}],
                "checks": [{"id": "c1", "command": "echo ok", "host": "box"}],
            }
        ],
    }
    state, _ = step(events, state, d1 + 2, "drive.started", "lane-d", {"drive": drive_def})
    ask_id = f"ask-{state.seq}"
    work_id, chk_id = f"task-{state.seq}.a", f"task-{state.seq}.a.check.c1"
    r_work = next(r.id for r in state.live(Run) if r.about == work_id)
    state, _ = step(
        events, state, d1 + 3, "run.ended", r_work, {"outcome": "ok", "dollars": 0.8, "result": "work a done"}
    )
    r_chk = next(r.id for r in state.live(Run) if r.about == chk_id)
    state, _ = step(events, state, d1 + 4, "run.ended", r_chk, {"outcome": "ok", "result": "check ok"})
    state = close_ask(events, state, d1 + 5, ask_id)

    # Open downstream task on a new ask depending on the drive check gate pins BOTH work and check runs!
    state, ask2 = open_lane_ask(events, state, d1 + 10, "lane-d", "downstream ask")
    state, _ = step(
        events, state, d1 + 12, "task", ask2, {"brief": "after gate", "role": "research", "after": [chk_id]}
    )
    t_down = f"task-{state.seq}"
    r_down = next(r.id for r in state.live(Run) if r.about == t_down)

    state, _ = step(events, state, d2, "ruling", "lane-d", {"words": "day 2"})
    assert r_work in state.subjects and r_chk in state.subjects
    ev = hosts.dep_evidence(state, state[t_down])
    assert ev[0]["result"] == "work a done" and ev[0]["checks"][0]["result"] == "check ok"

    # Once downstream task finishes on Day 2, both prior-day drive runs are evicted and readable from log.
    state, _ = step(events, state, d2 + 1, "run.ended", r_down, {"outcome": "ok"})
    assert r_work not in state.subjects and r_chk not in state.subjects
    assert [r.id for r in events.task_runs(work_id, state)] == [r_work]
    assert [r.id for r in events.task_runs(chk_id, state)] == [r_chk]
    assert events.run(r_work, state).result == "work a done"
    assert events.run(r_chk, state).result == "check ok"
    events.db.close()
