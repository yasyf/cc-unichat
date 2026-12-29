from __future__ import annotations

import asyncio
import functools
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import warnings
from collections.abc import Mapping, Sequence
from contextlib import closing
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
from cc_unichat.daemon import Daemon, Drives, logged
from cc_unichat.hosts import META
from cc_unichat.intake import Follower, Heard, Transport, mailboxes
from cc_unichat.log import DriveLog, Log, StateError
from cc_unichat.meta import Alert, Defect
from cc_unichat.model import (
    OWNER,
    Ask,
    Decision,
    Effect,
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


def test_writer_lock_across_processes_and_release_on_stop() -> None:
    assert "handover" not in cli.main.commands
    assert not hasattr(log, "hand_over") and not hasattr(log, "give_back")
    with tempfile.TemporaryDirectory(prefix="ccu-lk-", dir="/tmp") as raw_root:
        root = Path(raw_root)
        fake_home, cfg = root / "home", root / "cfg"
        state_old, state_new = root / "a", root / "b"
        home_old, home_new = state_old / "cc-unichat", state_new / "cc-unichat"
        for d in (fake_home, cfg, home_old, home_new):
            d.mkdir(parents=True)
        for h in (home_old, home_new):
            (h / "config.toml").write_text('owner = "U1"\n')
        live, copy = home_old / "log.db", home_new / "log.db"
        with closing((store := log.DriveLog(live)).db):
            store.append("ask-1", State(), 1.0, "lane.configured", "lane-a", {"channel": "C1"})

        launcher = root / "entry.py"
        launcher.write_text(
            textwrap.dedent(
                """
                import asyncio, contextlib, sys, time
                from pathlib import Path
                from cc_unichat import cli, log, web

                mode = sys.argv[1]
                if mode == "old":
                    mark_log, mark_intake = Path(sys.argv[2]), Path(sys.argv[3])
                    real_dl, real_sub = cli.DriveLog, cli.intake.subscriber

                    def tracked_dl(*args, **kw):
                        mark_log.write_text("opened")
                        return real_dl(*args, **kw)

                    def tracked_sub(*args, **kw):
                        mark_intake.write_text("started")
                        return lambda *_: asyncio.sleep(0)

                    cli.DriveLog = tracked_dl
                    cli.intake.subscriber = tracked_sub
                    cli.EXECUTORS = dict.fromkeys(cli.EXECUTORS, lambda *_: asyncio.sleep(0))
                    cli.changes.REPOS = {}
                    cli.cci.drives = set
                    cli.intake.SOCKET = cli.HOME / "missing.sock"
                    cli.install_ui = lambda *_: asyncio.sleep(0)
                    web.Web.listen = lambda *_, **__: asyncio.sleep(0, result=[])

                    async def run_old():
                        task = asyncio.create_task(cli.serve())
                        stopper = None

                        async def on_webhook(*_):
                            nonlocal stopper
                            print("READY", flush=True)
                            stopper = asyncio.create_task(asyncio.to_thread(sys.stdin.readline))
                            stopper.add_done_callback(lambda _: task.cancel())
                            return contextlib.nullcontext()

                        cli.webhook.listen = on_webhook
                        try:
                            await task
                        except asyncio.CancelledError:
                            if stopper is None or not stopper.done():
                                raise
                        finally:
                            if stopper is not None:
                                stopper.cancel()

                    try:
                        asyncio.run(run_old())
                    except log.StateError as error:
                        print(f"Error: {error}", file=sys.stderr, flush=True)
                        raise SystemExit(1)
                elif mode == "rebuilt":
                    copy_path = Path(sys.argv[2])
                    try:
                        with log.WriterLock("rebuilt"):
                            store = log.DriveLog(copy_path)
                            try:
                                state = store.load("ask-1")
                                store.append("ask-1", state, time.time(), "owner.said", "C1/rebuilt", {"text": "rebuilt", "channel": "C1"})
                                store.db.execute("delete from outbox where kind not in ('subscribe', 'cci.follow', 'hear', 'cci.reads')")
                                print("READY", flush=True)
                                sys.stdin.readline()
                            finally:
                                store.db.close()
                    except log.StateError as error:
                        print(f"Error: {error}", file=sys.stderr, flush=True)
                        raise SystemExit(1)
                elif mode == "carry_back":
                    src_path, dst_path = Path(sys.argv[2]), Path(sys.argv[3])
                    try:
                        seq = log.carry_back(src_path, dst_path)
                        print(f"{dst_path} holds seq {seq}", flush=True)
                    except log.StateError as error:
                        print(f"Error: {error}", file=sys.stderr, flush=True)
                        raise SystemExit(1)
                """
            )
        )

        def sub_env(xdg: Path) -> dict[str, str]:
            base = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")}
            return base | {"HOME": str(fake_home), "XDG_STATE_HOME": str(xdg), "XDG_CONFIG_HOME": str(cfg)}

        def wait_ready(proc: subprocess.Popen[str]) -> None:
            assert proc.stdout is not None and proc.stderr is not None
            for line in proc.stdout:
                if line == "READY\n":
                    return
            raise AssertionError(f"process exited before READY ({proc.poll()}): {proc.stderr.read()}")

        procs: list[subprocess.Popen[str]] = []
        try:
            # 1. Running daemon acquires machine-level lock before opening writer/intake and blocks peers across XDG homes.
            m1_log, m1_in = root / "m1.log", root / "m1.in"
            old_proc = subprocess.Popen(
                [sys.executable, str(launcher), "old", str(m1_log), str(m1_in)],
                env=sub_env(state_old),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            procs.append(old_proc)
            assert old_proc.stdin is not None
            wait_ready(old_proc)
            assert m1_log.exists()

            # Competing daemon on a separate XDG_STATE_HOME / copy path is refused before opening DriveLog or intake.
            m2_log, m2_in = root / "m2.log", root / "m2.in"
            comp = subprocess.run(
                [sys.executable, str(launcher), "old", str(m2_log), str(m2_in)],
                env=sub_env(state_new),
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert comp.returncode == 1 and "log writer lock" in comp.stderr
            assert not m2_log.exists() and not m2_in.exists()

            # carry_back is refused while daemon holds writer lock without creating output.
            cb_blocked_out = root / "ret-blocked.db"
            cb_blocked = subprocess.run(
                [sys.executable, str(launcher), "carry_back", str(live), str(cb_blocked_out)],
                env=sub_env(state_old),
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert cb_blocked.returncode == 1 and "log writer lock" in cb_blocked.stderr
            assert not cb_blocked_out.exists()

            # 2. Clean stop releases lock; carry_back reads final committed position under lock.
            old_proc.stdin.write("stop\n")
            old_proc.stdin.flush()
            old_proc.stdin.close()
            assert old_proc.wait(timeout=15) == 0
            with closing(log.open_live_read(live)) as ro:
                final_seq = ro.execute("select coalesce(max(seq), 0) from events").fetchone()[0]
            assert final_seq >= 2
            # Copy unfenced live before carry_back fences it so step 3 can exercise a replacement writer on copy.
            with closing(log.open_live_read(live)) as src, closing(sqlite3.connect(copy, isolation_level=None)) as dst:
                src.backup(dst)
            cb_after_stop = root / "ret-after-stop.db"
            cb_ok = subprocess.run(
                [sys.executable, str(launcher), "carry_back", str(live), str(cb_after_stop)],
                env=sub_env(state_old),
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert cb_ok.returncode == 0, cb_ok.stderr
            assert cb_ok.stdout == f"{cb_after_stop} holds seq {final_seq}\n"

            # 3. Replacement writer on separate copy holds the same machine-level lock, even after live DB replacement.
            reb_proc = subprocess.Popen(
                [sys.executable, str(launcher), "rebuilt", str(copy)],
                env=sub_env(state_new),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            procs.append(reb_proc)
            wait_ready(reb_proc)

            old_ino = live.stat().st_ino
            replaced = root / "live-replaced.db"
            shutil.copy2(live, replaced)
            os.replace(replaced, live)
            assert live.stat().st_ino != old_ino

            m3_log, m3_in = root / "m3.log", root / "m3.in"
            old_blocked = subprocess.run(
                [sys.executable, str(launcher), "old", str(m3_log), str(m3_in)],
                env=sub_env(state_old),
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert old_blocked.returncode == 1 and "log writer lock" in old_blocked.stderr
            assert not m3_log.exists() and not m3_in.exists()

            cb_final_out = root / "ret-final.db"
            cb_held = subprocess.run(
                [sys.executable, str(launcher), "carry_back", str(copy), str(cb_final_out)],
                env=sub_env(state_old),
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert cb_held.returncode == 1 and "log writer lock" in cb_held.stderr
            assert not cb_final_out.exists()

            # 4. Hard stop (SIGKILL) releases lock immediately; carry_back completes and transfers rebuilt work.
            reb_proc.kill()
            reb_proc.wait(timeout=15)
            cb_done = subprocess.run(
                [sys.executable, str(launcher), "carry_back", str(copy), str(cb_final_out)],
                env=sub_env(state_old),
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert cb_done.returncode == 0, cb_done.stderr
            assert cb_done.stdout == f"{cb_final_out} holds seq {final_seq + 1}\n"
            with closing((ro := Log(cb_final_out, readonly=True)).db):
                assert [e.subject for e in ro.events(after=final_seq)] == ["C1/rebuilt"]
        finally:
            for proc in procs:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)


def test_carry_back_interrupted_at_backup_boundary_is_atomic(tmp_path: Path) -> None:
    store_path, out, lock = tmp_path / "drives.db", tmp_path / "returned.db", tmp_path / "log.lock"
    with closing((store := log.DriveLog(store_path)).db):
        st, _ = store.append("ask-1", State(), 1.0, "owner.said", "C1/1.0", {"text": "seed", "channel": "C1"})
        st, _ = store.append("ask-1", st, 2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}, done="1.1")
        for r in list(st.live(Run)):
            st, _ = store.append("ask-1", st, 2.5, "run.ended", r.id, {"outcome": "ok", "dollars": 0.0, "result": "", "consumed": list(r.inbox)})
        base_seq = st.seq
        for idx in (3, 4):
            st, _ = store.append("ask-1", st, float(idx), "owner.said", f"C1/ret-{idx}", {"text": "x" * 40000, "channel": "C1"})
            aid = f"ask-{st.seq}"
            st, _ = store.append("ask-1", st, float(idx) + 0.1, "judge.answered", aid, {"question": "route", "lane": "lane-a"})
            while live_r := list(st.live(Run)):
                for r in live_r:
                    st, _ = store.append("ask-1", st, float(idx) + 0.5, "run.ended", r.id, {"outcome": "ok", "dollars": 0.0, "result": "", "consumed": list(r.inbox)})
        store.db.execute("delete from outbox")
        final_seq = st.seq

    runner = tmp_path / "kill_return.py"
    runner.write_text(
        textwrap.dedent(
            """
            import os, signal, sqlite3, sys
            from pathlib import Path
            from cc_unichat import log

            store_path, out_path, lock_path = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
            real_connect = sqlite3.connect

            class BoundaryConn(sqlite3.Connection):
                def backup(self, target, *args, **kw):
                    if getattr(target, "_is_tmp", False):
                        def kill_mid(_status, remaining, _total):
                            if remaining > 0:
                                os.kill(os.getpid(), signal.SIGKILL)

                        return super().backup(target, pages=1, progress=kill_mid)
                    return super().backup(target, *args, **kw)

            def connect(database, *args, **kw):
                conn = real_connect(database, *args, factory=BoundaryConn, **kw)
                if not kw.get("uri") and isinstance(database, str | Path) and str(database).endswith(".tmp"):
                    conn._is_tmp = True
                return conn

            log.sqlite3.connect = connect
            log.carry_back(store_path, out_path, lock_path=lock_path)
            """
        )
    )
    sub_env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {"CCU_LOG_LOCK": str(lock)}
    proc = subprocess.run(
        [sys.executable, str(runner), str(store_path), str(out), str(lock)],
        env=sub_env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode == -signal.SIGKILL, (proc.returncode, proc.stderr)
    # 1. SIGKILL mid-backup leaves destination absent and lock released so retry succeeds atomically.
    assert not out.exists()
    with log.WriterLock("after-during", path=lock):
        pass
    assert log.carry_back(store_path, out, lock_path=lock) == final_seq
    assert (out.stat().st_mode & 0o777) == 0o600
    with closing((reopened := Log(out)).db):
        assert [e.subject for e in reopened.events(after=base_seq) if e.kind == "owner.said"] == ["C1/ret-3", "C1/ret-4"]
        assert reopened.replay().seq == final_seq
    # 2. Existing destination is never overwritten on repeat return.
    with pytest.raises(StateError, match="already exists"):
        log.carry_back(store_path, out, lock_path=lock)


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
    for omitted in ("deliverable", "deleted", "priorities", "title"):
        row_data.pop(omitted, None)
    events.db.execute("update subjects set data = ? where id = 'ask-1'", (json.dumps(row_data),))

    loaded = Log(db_path).replay()
    assert loaded == state
    ask = loaded["ask-1"]
    assert (ask.deliverable, ask.deleted, ask.priorities, ask.title) == ("", False, (), None)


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


def test_append_saves_only_the_subjects_its_event_touched(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path, written, real_row = tmp_path / "log.db", [], log.row
    events = Log(db_path)
    holds = State().put(*(Hold(id=f"hold-{i}", wait=None, why="old") for i in range(500)))
    events.persist(State(), holds, {}, full=True)
    history = log.load_state(events.db)[0]
    monkeypatch.setattr(log, "row", lambda s: written.append(s.id) or real_row(s))
    first, _ = events.append(history, 1.0, "owner.said", "C1/1.0", {"text": "first", "channel": "C1", "frame": "f1"})
    later, _ = events.append(first, 20000.0, "owner.said", "C1/2.0", {"text": "later", "channel": "C1", "frame": "f2"})
    one, two = first.changed(history), later.changed(first)
    assert "heard:f1" in two
    assert not any(i.startswith("hold-") for i in (*one, *two))
    assert written and set(written) <= {*one, *two}
    assert log.load_state(Log(db_path).db)[0] == later
    assert [r[0] for r in events.db.execute("select id from subjects order by rowid")] == list(later.subjects)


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
        Alert(
            id="ccu-drive-a-4.0",
            wait=None,
            category="problem",
            at=10.0,
            fields={"drive": "drive-a", "run": "run-1", "lane": "lane-1", "seq": 4},
        ),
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
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))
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
    store, state = DriveLog(db_path), State()
    events = store.of("ask-2")
    state, _ = events.append(state, 1.0, "budget.configured", BUDGET, DEFAULT | {"scoped": True})
    state, _ = events.append(state, 2.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = events.append(state, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a"})
    state, _ = events.append(state, 4.0, "task", "ask-2", {"brief": "work", "role": "research"})
    assert events.sent()
    assert corrupt(store.db) >= 1
    before_events = len(events.events())
    store.db.close()

    monkeypatch.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
    with pytest.raises(StateError, match=expected_pattern):
        with closing((probe := DriveLog(db_path)).db):
            Drives(probe, {}, now=lambda: 100.0, replay=run.replay_remembering_sent)

    result = run_cli_daemon(tmp_path, monkeypatch)
    assert result.exit_code == 1
    err_lines = [line for line in result.stderr.splitlines() if line.startswith("Error:")]
    assert len(err_lines) == 1 and "Traceback" not in result.stderr
    assert re.search(expected_pattern, err_lines[0])
    with closing((after := DriveLog(db_path)).db):
        assert len(after.events("ask-2")) == before_events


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
        working = True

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
            working = True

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

    # Scoped CLI refuses legacy single-log DB directly without discarding or rewriting saved state.
    result = run_cli_daemon(tmp_path, monkeypatch)
    assert result.exit_code == 1
    err_lines = [line for line in result.stderr.splitlines() if line.startswith("Error:")]
    assert len(err_lines) == 1 and "legacy single-log DB" in err_lines[0] and "Traceback" not in result.stderr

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
    indexes = {
        r[0] for r in daemon.log.db.execute("select name from sqlite_master where type='index' and tbl_name='events'")
    }
    assert {"events_kind", "events_subject"} <= indexes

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

    kind_plan = plan_of(lambda: logged(daemon.log, daemon.state, "", {"of": "ruling"}))
    assert kind_plan == ["SEARCH events USING INDEX events_kind (kind=? AND rowid>? AND rowid<?)"]

    subj_plan = plan_of(lambda: logged(daemon.log, daemon.state, "lane-a", {}))
    assert subj_plan == ["SEARCH events USING INDEX events_subject (subject=? AND rowid>? AND rowid<?)"]

    both_plan = plan_of(lambda: logged(daemon.log, daemon.state, "post-3", {"of": "post.published"}))
    assert both_plan == ["SEARCH events USING INDEX events_subject (subject=? AND rowid>? AND rowid<?)"]

    searched = {"of": "ruling", "text": "keep", "drive": "a"}
    logged(daemon.log, daemon.state, "", searched)  # FTS5 reads its config on first use; plan the query itself
    text_plan = plan_of(lambda: logged(daemon.log, daemon.state, "", searched))
    assert text_plan[0].startswith("SCAN search VIRTUAL TABLE")
    assert text_plan[1:] == ["SEARCH events USING INTEGER PRIMARY KEY (rowid=?)"]

    run_plan = plan_of(lambda: daemon.log.page("kind='post.published' and subject=?", 0, 10, 1, ("post-3",)))
    assert run_plan == ["SEARCH events USING INDEX events_subject (subject=? AND rowid>? AND rowid<?)"]

    last_plan = plan_of(lambda: daemon.log.last_at("decision.answered", ["dec-3"]))
    assert any("USING INDEX events_" in step for step in last_plan)

    daemon.log.db.close()

    drives_path = tmp_path / "drives.db"
    dstore = log.DriveLog(drives_path)
    st_d = State()
    for _, ev_at, kind, subj, raw_d in rows:
        st_d, _ = dstore.append("drive-a", st_d, ev_at, kind, subj, json.loads(raw_d))
    drives = Drives(dstore, {})
    channel = web.Web(drives)
    seen_writer: list[str] = []
    dstore.db.set_trace_callback(seen_writer.append)
    try:
        channel.page(drive="drive-a")
    finally:
        dstore.db.set_trace_callback(None)
    assert seen_writer == []

    ro_store = log.DriveLog(drives_path, readonly=True)
    try:
        ro_seen: list[str] = []
        ro_store.db.set_trace_callback(ro_seen.append)
        try:
            ro_d = ro_store.of("drive-a")
            with ro_d.snapshot() as seq_n:
                web._load_page(ro_d, seq_n)
        finally:
            ro_store.db.set_trace_callback(None)
        ev_select = next(s for s in ro_seen if " from events " in s.lower())
        web_plan = [r[3] for r in ro_store.db.execute(f"explain query plan {ev_select}").fetchall()]
        assert any("events_drive" in step for step in web_plan), web_plan
    finally:
        ro_store.db.close()
    dstore.db.close()


def test_read_runs_uses_primary_key_for_200_ids_under_10x_finished_history(tmp_path: Path) -> None:
    db_path = tmp_path / "read-runs-pk.db"
    store = log.DriveLog(db_path)
    try:
        # 200 target IDs: 150 drive-a Runs with read>0, 40 with read=0, 5 non-Run Tasks, 4 missing, 1 in drive-b.
        target_read = [f"run-t-{i:03d}" for i in range(150)]
        target_zero = [f"run-z-{i:03d}" for i in range(40)]
        target_tasks = [f"task-t-{i:03d}" for i in range(5)]
        target_missing = [f"run-miss-{i:03d}" for i in range(4)]
        other_id = "run-other-drive"
        ids_200 = [*target_read, *target_zero, *target_tasks, *target_missing, other_id]
        assert len(ids_200) == 200

        base_rows = [
            ("drive-a", *log.row(Run(id=sid, wait=None, role="owner", about="lane-a", lane="lane-a", read=i + 1)))
            for i, sid in enumerate(target_read)
        ] + [
            ("drive-a", *log.row(Run(id=sid, wait=None, role="owner", about="lane-a", lane="lane-a", read=0)))
            for sid in target_zero
        ] + [
            ("drive-a", *log.row(Task(id=sid, wait=None, ask="drive-a", lane="lane-a", brief="x")))
            for sid in target_tasks
        ] + [
            ("drive-b", *log.row(Run(id=other_id, wait=None, role="owner", about="lane-b", lane="lane-b", read=7))),
        ]
        with store._tx():
            store.db.executemany(log.DRIVE_SUB, base_rows)
            store.db.executemany(log.DRIVE_META, [("drive-a", "seq", "10"), ("drive-b", "seq", "10")])

        def add_finished_runs(start: int, count: int) -> None:
            rows_bg = [
                (
                    "drive-a",
                    *log.row(
                        Run(
                            id=f"run-bg-{i:05d}",
                            wait=None,
                            role="builder",
                            about="task-bg",
                            lane="lane-a",
                            finished=float(i),
                            read=1,
                        )
                    ),
                )
                for i in range(start, start + count)
            ]
            with store._tx():
                store.db.executemany(log.DRIVE_SUB, rows_bg)

        def measure() -> tuple[dict[str, Subject], list[str], int]:
            ro = log.DriveLog(db_path, readonly=True)
            try:
                seen_sql: list[str] = []
                vm_steps = 0

                def bump() -> int:
                    nonlocal vm_steps
                    vm_steps += 1
                    return 0

                ro.db.execute("select 1 from sqlite_schema limit 1").fetchall()
                ro.db.set_trace_callback(seen_sql.append)
                ro.db.set_progress_handler(bump, 1)
                try:
                    got = ro.of("drive-a").read_runs(ids_200)
                finally:
                    ro.db.set_progress_handler(None, 0)
                    ro.db.set_trace_callback(None)
                sel = next(s for s in seen_sql if " from subjects " in s.lower())
                plan = [r[3] for r in ro.db.execute(f"explain query plan {sel}").fetchall()]
                return got, plan, vm_steps
            finally:
                ro.db.close()

        add_finished_runs(0, 1_000)
        got_1x, plan_1x, steps_1x = measure()
        assert list(got_1x) == target_read
        assert other_id not in got_1x
        assert all(got_1x[sid].read == i + 1 for i, sid in enumerate(target_read))
        assert plan_1x == ["SEARCH subjects USING INDEX sqlite_autoindex_subjects_1 (drive=? AND id=?)"]

        # 10x finished run history (+9,000 finished runs) + ANALYZE: exact keyed PK plan, same output, bounded VM work.
        add_finished_runs(1_000, 9_000)
        store.db.execute("analyze")
        got_10x, plan_10x, steps_10x = measure()
        assert list(got_10x) == list(got_1x) and got_10x == got_1x
        assert plan_10x == plan_1x
        assert steps_10x <= steps_1x + 50
    finally:
        store.db.close()


def test_a_text_search_reads_one_drive_from_its_index_and_history_is_filled_offline(tmp_path: Path) -> None:
    db_path = tmp_path / "log.db"
    with sqlite3.connect(db_path) as raw:
        raw.execute(
            "create table events (seq integer primary key, at real not null, kind text not null,"
            " subject text not null, data text not null)"
        )
        old = [("lane-a", "ship it before Friday"), ("C1/1.0", "ship it, unrouted"), ("lane-b", "ship it to staging")]
        rows = [(subject, json.dumps({"words": words})) for subject, words in old]
        raw.executemany("insert into events values (null, 1.0, 'ruling', ?, ?)", rows)
    events, state = Log(db_path), State()
    for lane in ("lane-a", "lane-b"):
        state, _ = events.append(state, 2.0, "lane.configured", lane, {"channel": "C1"})
    state, _ = events.append(state, 3.0, "ruling", "lane-a", {"words": "ship it after the freeze"})
    state, _ = events.append(state, 4.0, "ruling", "lane-b", {"words": "ship it after review"})

    def found(text: str, drive: str = "lane-a") -> list[int] | str:
        got = logged(events, state, "", {"text": text, "drive": drive})
        return got.get("refused") or [e["seq"] for e in got["events"]]

    assert (found("ship it"), found("ship it", "lane-b"), found('"words": "ship'), found("Ship")) == ([6], [7], [6], [])
    assert (found("review"), found("before Friday")) == ([], [])
    assert events.fill(state) == 2 and events.fill(state) == 0
    assert (found("ship it"), found("ship it", "lane-b"), found("before Friday")) == ([1, 6], [3, 7], [1])
    assert found("it") == "a text search needs at least 3 characters"
    assert logged(events, state, "", {"text": "ship it"}) == {
        "refused": "a text search reads one drive's events: name it with --drive, or search from its run"
    }
    events.db.close()


@pytest.mark.anyio
async def test_cli_saved_subjects_survive_restart_under_changed_handler(
    cli_daemon: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    served, ccu = cli_daemon
    monkeypatch.setenv("CCU_DRIVE", "lane-a")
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
    monkeypatch.setattr(cli, "Drives", functools.partial(Drives, now=lambda: 1_700_000_000.0))
    monkeypatch.setenv("CCU_DRIVE", "lane-a")
    (shared := tmp_path / "shared").mkdir()
    (shared / "config.toml").write_text('owner = "U1"\n')
    monkeypatch.setattr(cli, "HOME", shared)

    async def drain(drives: Drives) -> None:
        while pending := [*(t for dm in drives.daemons.values() for t in dm.running if not t.done()), *(t for t in drives.tasks if not t.done())]:
            await asyncio.wait(pending)

    async with served() as drives:
        await ccu("lane", "lane-a", "--fresh")
        seqs = [json.loads(await ccu("ruling", "lane-a", f"r{n}", "--source", f"ask-{n}"))["seq"] for n in (1, 2, 3)]
        saved_seq, saved_ids = seqs[-1], ("lane-a", *(f"ruling-{s}" for s in seqs))
        await drain(drives)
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
            async with served() as drives:
                assert {id: await ccu("show", id, "--json") for id in saved_ids} == saved_show
                r_reply = json.loads(await ccu("ruling", "lane-a", "after copy", "--source", "ask-4"))
                a_reply = json.loads(await ccu("ask", "lane-a", "check saved state"))
                await drain(drives)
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
    assert [r["kind"] for r in a["log"]] == ["daemon.started", "ruling", "lane.asked"]
    assert a["effects"] and all(int(json.loads(e)[0].split(".", 1)[0]) > saved_seq for e in a["effects"])
    new_ruling, expected = (nr := f"ruling-{a['replies'][0]['seq']}"), f"show.{nr}.words"
    assert a["show"][new_ruling]["words"] == "after copy" and b["show"][new_ruling]["words"] == "v2:after copy"
    assert a["log"][1]["data"]["words"] == "after copy"
    want = {"same": False, "differs": [], "intended:ruling-handler": [expected]}
    assert differences(a, b, {expected: "intended:ruling-handler"}) == want


@pytest.mark.anyio
async def test_offline_mail_import_routes_to_owning_root_without_spurious_repair(tmp_path: Path) -> None:
    live = tmp_path / "live.db"
    src, st = Log(live), State()

    def step(kind: str, subject: str, data: dict[str, Any]) -> None:
        nonlocal st
        st, _ = src.append(st, 100.0, kind, subject, data)

    step("budget.configured", BUDGET, DEFAULT | {"caps": 1})
    step("owner.said", "C1/1.0", {"text": "plan one", "channel": "C1"})
    ask_root = f"ask-{st.seq}"
    step("judge.answered", ask_root, {"question": "route", "lane": "lane-a", "channel": "C1"})
    coord = st["lane-a"].run
    assert coord is not None
    d1 = {"deliverable": "plan one", "items": [{"id": "w1", "worker": "builder", "brief": "one"}]}
    step("drive.started", ask_root, {"drive": d1})
    step("run.ended", next(r.id for r in st.live(Run) if r.role == "builder"), {"outcome": "ok"})
    step("lane.asked", "lane-a", {"text": "plan two"})
    ask_newer = f"ask-{st.seq}"
    d2 = {"deliverable": "plan two", "items": [{"id": "w2", "worker": "builder", "brief": "two"}]}
    step("drive.started", ask_newer, {"drive": d2})
    step("run.ended", next(r.id for r in st.live(Run) if r.role == "builder"), {"outcome": "ok"})
    step("owner.said", "C2/1.0", {"text": "custom drive", "channel": "C2"})
    ask_custom = f"ask-{st.seq}"
    step("judge.answered", ask_custom, {"question": "route", "lane": "lane-b", "channel": "C2"})
    step("owner.said", "C3/1.0", {"text": "unmapped", "channel": "C3"})
    ask_unmapped = f"ask-{st.seq}"
    step("judge.answered", ask_unmapped, {"question": "route", "lane": "lane-c", "channel": "C3"})
    step("lane.asked", META, {"text": "legit upkeep"})
    ask_meta = f"ask-{st.seq}"
    assert st[ask_root].open and st[ask_newer].open

    # Simulate a legacy saved snapshot with null mail/operator on legacy asks and one established identity.
    for aid, extra in (
        (ask_root, {}),
        (ask_newer, {}),
        (ask_unmapped, {}),
        (ask_custom, {"mail": "ccu-custom", "operator": "ops"}),
    ):
        raw = json.loads(src.db.execute("select data from subjects where id = ?", (aid,)).fetchone()[0])
        raw.pop("mail", None)
        raw.pop("operator", None)
        src.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw | extra), aid))
    saved_schema = json.loads(src.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved_schema["Ask"].pop("mail", None)
    saved_schema["Ask"].pop("operator", None)
    src.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema, sort_keys=True),))
    src.db.close()

    tells: list[Effect] = []

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def spy_tell(id: str, effect: Effect, state: State) -> None:
        tells.append(effect)
        return None

    execs = dict.fromkeys(effects.EXECUTORS, noop) | {"operator.tell": spy_tell}

    async def close_daemon(d: Daemon) -> None:
        if d.timer:
            d.timer.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        d.log.db.close()

    def copy_db(src_path: Path, dst_path: Path) -> Path:
        with closing(log.open_live_read(src_path)) as s, closing(sqlite3.connect(dst_path, isolation_level=None)) as d:
            s.backup(d)
        return dst_path

    def add_trailing_tells(path: Path) -> None:
        with closing(sqlite3.connect(path, isolation_level=None)) as db:
            seq0 = db.execute("select coalesce(max(seq), 0) from events").fetchone()[0]
            for n in (1, 2):
                payload = json.dumps({"run": coord, "text": f"ping {n}", "operator": True})
                db.execute("insert into events values(?,?,?,?,?)", (seq0 + n, 150.0 + n, "tell", coord, payload))

    # 1. Reopening without import performs no live startup mutation and keeps tell permissions intact.
    unimp = copy_db(live, tmp_path / "unimp.db")
    d_raw = Daemon(Log(unimp), execs, now=lambda: 200.0)
    try:
        assert (d_raw.state[ask_root].mail, d_raw.state[ask_root].operator) == (None, None)
        assert (d_raw.state[ask_newer].mail, d_raw.state[ask_newer].operator) == (None, None)
        assert (d_raw.state[ask_custom].mail, d_raw.state[ask_custom].operator) == ("ccu-custom", "ops")
        d_raw.started()
        assert d_raw.state[ask_root].mail is None
        refused = d_raw.answer(
            {"kind": "tell", "subject": coord, "data": {"run": coord, "text": "x", "operator": True}}
        )
        assert "works in no drive" in refused["refused"]
    finally:
        await close_daemon(d_raw)

    # 2. Without import, folding two legacy tells produces a false repair that displaces legitimate work.
    unimp_replay = copy_db(live, tmp_path / "unimp-replay.db")
    add_trailing_tells(unimp_replay)
    upkeep_req = {"kind": "task", "subject": ask_meta, "data": {"brief": "legit upkeep", "role": "builder"}}
    d_bad = Daemon(Log(unimp_replay), execs, now=lambda: 200.0)
    try:
        assert d_bad.state.defects.get("tell:PermissionError") == 2
        [repair_task] = [t for t in d_bad.state.live(Task) if t.lane == META]
        repair_run = next(r for r in d_bad.state.live(Run) if r.about == repair_task.id)
        upkeep_bad = d_bad.answer(upkeep_req)
        upkeep_bad_id = f"task-{upkeep_bad['seq']}"
        assert not [r for r in d_bad.state.live(Run) if r.about == upkeep_bad_id]
        assert d_bad.state[upkeep_bad_id].wait == until(repair_run.id)
    finally:
        await close_daemon(d_bad)

    # 3. Explicit offline import on a destination copy populates only owning roots and preserves non-null identities.
    imp = copy_db(live, tmp_path / "imp.db")
    add_trailing_tells(imp)
    roots = {"lane-a": ask_root, "lane-b": ask_custom}
    want_map = {ask_root: (f"ccu-{ask_root}", "operator"), ask_custom: ("ccu-custom", "ops")}
    assert log.import_mail(imp, roots) == want_map
    assert log.import_mail(imp, roots) == want_map

    with closing((rl1 := Log(imp)).db):
        reopened_once = rl1.replay()
    with closing((rl2 := Log(imp)).db):
        reopened_twice = rl2.replay()
    assert reopened_once == reopened_twice
    assert (reopened_once[ask_root].mail, reopened_once[ask_root].operator) == (f"ccu-{ask_root}", "operator")
    assert (reopened_once[ask_newer].mail, reopened_once[ask_newer].operator) == (None, None)
    assert (reopened_once[ask_custom].mail, reopened_once[ask_custom].operator) == ("ccu-custom", "ops")
    assert (reopened_once[ask_unmapped].mail, reopened_once[ask_unmapped].operator) == (None, None)
    assert not reopened_once.defects and not list(reopened_once.of(Defect))
    assert not [t for t in reopened_once.of(Task) if t.lane == META]

    # 4. Imported copy routes tells from writing lane and newer-plan workers to actual root with no spurious repair.
    d_imp = Daemon(Log(imp), execs, now=lambda: 200.0)
    try:
        upkeep_ok = d_imp.answer(upkeep_req)
        assert [r for r in d_imp.state.live(Run) if r.about == f"task-{upkeep_ok['seq']}"]
        legit_ok = d_imp.answer(
            {"kind": "task", "subject": ask_newer, "data": {"brief": "real work", "role": "builder"}}
        )
        legit_ok_id = f"task-{legit_ok['seq']}"
        worker_run = next(r.id for r in d_imp.state.live(Run) if r.about == legit_ok_id)
        t1 = d_imp.answer(
            {"kind": "tell", "subject": coord, "data": {"run": coord, "text": "status", "operator": True}}
        )
        t2 = d_imp.answer(
            {"kind": "tell", "subject": worker_run, "data": {"run": worker_run, "text": "note", "to": "peer"}},
            local=False,
        )
        assert "seq" in t1 and "seq" in t2
        boxes = mailboxes(d_imp.state)
        assert f"lane-a@ccu-{ask_root}" in boxes and "lane-b@ccu-custom" in boxes
        assert f"lane-a@ccu-{ask_newer}" not in boxes
    finally:
        await close_daemon(d_imp)

    root_box = {"mail": f"ccu-{ask_root}", "operator": f"operator@ccu-{ask_root}"}
    assert tells == [
        Effect("operator.tell", {"about": coord, "lane": "lane-a", "text": "status"} | root_box),
        Effect("operator.tell", {"about": worker_run, "lane": "lane-a", "text": "note", "to": "peer"} | root_box),
    ]

    # 5. Ambiguous or invalid mappings are rejected without mutating the copy; live DB stays untouched.
    bad = copy_db(live, tmp_path / "bad.db")
    for invalid in (
        [("lane-a", ask_root), ("lane-a", ask_newer)],
        {"lane-a": [ask_root, ask_newer]},
        {"lane-b": ask_root},
        {"lane-missing": ask_root},
        {"lane-a": "ask-999"},
    ):
        with pytest.raises(StateError):
            log.import_mail(bad, invalid)  # type: ignore[arg-type]
    with pytest.raises(StateError):
        log.import_mail(tmp_path / "missing.db", roots)
    with closing((rl_bad := Log(bad)).db):
        assert rl_bad.replay()[ask_root].mail is None
    with pytest.raises(StateError):
        log.import_mail(imp, {"lane-a": ask_newer})

    col = copy_db(live, tmp_path / "col.db")
    with closing(sqlite3.connect(col, isolation_level=None)) as db:
        raw = json.loads(db.execute("select data from subjects where id = ?", (ask_custom,)).fetchone()[0])
        patched = json.dumps(raw | {"mail": f"ccu-{ask_unmapped}"})
        db.execute("update subjects set data = ? where id = ?", (patched, ask_custom))
    with pytest.raises(StateError):
        log.import_mail(col, {"lane-c": ask_unmapped})
    with closing((rl_col := Log(col)).db):
        assert rl_col.replay()[ask_unmapped].mail is None

    with closing(Log(live, readonly=True).db) as db:
        live_state = log.load_state(db)[0]
        assert live_state is not None and live_state[ask_root].mail is None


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


def test_carry_one_lane_one_drive_paused_closed_and_closed_ask_open_work(tmp_path: Path) -> None:
    shared_lane = Lane(
        id="lane-shared",
        wait=OWNER,
        channel="C1",
        brief="shared notes",
        ledger=("note 1", "note 2"),
        briefed=1,
        session="s-shared",
        context="org/repo:ctx/shared",
        pending=(1, 2),
        held=(3,),
        asks=frozenset({"ask-10", "ask-20", "ask-21"}),
    )
    other_lane = Lane(id="lane-other", wait=OWNER, channel="C2", brief="other notes", session="s-other")
    closed_lane = Lane(id="lane-closed", wait=None, channel="C3", brief="old history")
    ask10 = Ask(id="ask-10", wait=OWNER, words="main shared", source="C1/10.0", lane="lane-shared")
    ask20 = Ask(id="ask-20", wait=OWNER, words="idle unresolved", source="C1/20.0", lane="lane-shared")
    ask21 = Ask(id="ask-21", wait=OWNER, words="explicitly finished", source="C1/21.0", lane="lane-shared")
    ask22 = Ask(id="ask-22", wait=None, words="closed with work", source="C1/22.0", lane="lane-shared", parent="ask-10")
    ask30 = Ask(id="ask-30", wait=OWNER, words="isolated other", source="C2/30.0", lane="lane-other")
    ask31 = Ask(
        id="ask-31", wait=None, words="closed other with work", source="C2/31.0", lane="lane-other", parent="ask-10"
    )
    ask40 = Ask(id="ask-40", wait=None, words="old done", source="C3/40.0", lane="lane-closed")
    ask_orphan = Ask(id="ask-50", wait=OWNER, words="no lane finished", source="C9/50.0", lane=None)

    task10 = Task(id="task-10", wait=OWNER, ask="ask-10", lane="lane-shared", brief="open main work")
    dec22 = Decision(id="dec-22", wait=OWNER, ask="ask-22", lane="lane-shared", doc={"title": "d22", "blocks": []})
    task22 = Task(id="task-22", wait=Wait(deadline=500.0), ask="ask-22", lane="lane-shared", brief="open under closed")
    chg22 = Change(
        id="org/r#22", wait=OWNER, repo="org/r", number=22, ask="ask-22", lane="lane-shared", head="a" * 7, active=10.0
    )
    dec31 = Decision(id="dec-31", wait=OWNER, ask="ask-31", lane="lane-other", doc={"title": "d31", "blocks": []})
    task31 = Task(id="task-31", wait=Wait(deadline=600.0), ask="ask-31", lane="lane-other", brief="open other")
    chg31 = Change(
        id="org/r#31", wait=OWNER, repo="org/r", number=31, ask="ask-31", lane="lane-other", head="b" * 7, active=10.0
    )
    run_coord = Run(
        id="run-10",
        wait=None,
        role="owner",
        about="lane-shared",
        lane="lane-shared",
        asks=frozenset({"ask-10", "ask-20"}),
        inbox=(4,),
        outcome="ok",
    )
    run_old = Run(id="run-40", wait=None, role="builder", about="ask-40", lane="lane-closed", outcome="ok")
    post_live = Post(id="post-22", wait=OWNER, about="dec-22", channel="C1", doc={"title": "d22", "blocks": []}, at=5.0)
    shared_sent = ("run-10", {"brief": "shared notes", "open": [{"id": "ask-10"}, {"id": "ask-20"}]})

    legacy_path = tmp_path / "legacy.db"
    legacy = Log(legacy_path)
    base = State().put(
        shared_lane,
        other_lane,
        closed_lane,
        ask10,
        ask20,
        ask21,
        ask22,
        ask30,
        ask31,
        ask40,
        ask_orphan,
        task10,
        dec22,
        task22,
        chg22,
        dec31,
        task31,
        chg31,
        run_coord,
        run_old,
        post_live,
    )
    legacy.persist(State(), base, {"lane-shared": shared_sent}, full=True)
    legacy.db.executemany(
        "insert into events values(?,?,?,?,?)",
        [
            (1, 1.0, "ask.deliverable", "ask-10", json.dumps({"deliverable": "d10"})),
            (2, 2.0, "ask.deliverable", "ask-20", json.dumps({"deliverable": "d20"})),
            (3, 3.0, "lane.configured", "lane-shared", json.dumps({"channel": "C1"})),
            (4, 4.0, "tell", "run-10", json.dumps({"text": "mail inside shared lane"})),
            (5, 5.0, "ask.deliverable", "ask-30", json.dumps({"deliverable": "d30"})),
            (6, 6.0, "ask.deliverable", "ask-40", json.dumps({"deliverable": "old"})),
        ],
    )
    legacy.db.execute("insert into state values('seq', '6') on conflict(key) do update set value='6'")
    legacy.enqueue("tap", "dec-22", {"frame": "f-22"})
    legacy.db.execute("insert into outbox values ('1.0', 'run.start', '{\"about\": \"task-22\", \"run\": \"run-99\"}')")
    legacy.db.execute("insert into outbox values ('2.0', 'publish', '{\"post\": \"post-22\", \"about\": \"dec-22\"}')")
    legacy.db.close()
    legacy_snapshot = legacy_path.read_bytes()

    ro_legacy = Log(legacy_path, readonly=True)
    store = log.DriveLog(tmp_path / "drives.db")

    # Refuses unmapped open lane / ask (no newest-ask heuristic, no split lanes, never auto-closes unresolved asks)
    with pytest.raises(StateError, match="open subjects"):
        log.carry(ro_legacy, store, {"lane-shared": "ask-10"})
    assert store.drives() == [] and store.archives() == []

    # Refuses explicitly closing an open ask that still has open work, or leaving an unmapped orphan open
    with pytest.raises(StateError, match="still has open work"):
        log.carry(ro_legacy, store, {"lane-shared": "ask-10", "lane-other": "ask-30"}, close={"ask-10"})
    with pytest.raises(StateError, match="ask-50"):
        log.carry(ro_legacy, store, {"lane-shared": "ask-10", "lane-other": "ask-30"})

    export_path = tmp_path / "private-export.json"
    report = log.carry(
        ro_legacy,
        store,
        {"lane-shared": "ask-10", "lane-other": "ask-30"},
        paused=True,
        close={"ask-21": "confirmed done", "ask-50": "orphan done"},
        export=export_path,
    )
    assert legacy_path.read_bytes() == legacy_snapshot  # original log untouched and retained as archive
    assert report.drives == ("ask-10", "ask-30") and report.paused == ("ask-10", "ask-30")
    assert report.closed_asks["count"] == 2 and report.closed_asks["ids"] == ["ask-21", "ask-50"]
    assert all(
        item["evidence"]["explicit"] and item["evidence"]["open_tasks"] == 0 for item in report.closed_asks["items"]
    )
    exported = json.loads(export_path.read_text())
    assert exported["closed_asks"] == report.closed_asks

    reopened = log.DriveLog(tmp_path / "drives.db")
    assert reopened.drives() == ["ask-10", "ask-30"] and reopened.archives() == ["archive"]
    assert reopened.paused("ask-10") and reopened.paused("ask-30") and reopened.inert("archive")

    # Shared lane kept whole in ONE drive: open asks, idle ask, notes, mail, baseline, closed ask + open work
    a, b, arch = reopened.load("ask-10"), reopened.load("ask-30"), reopened.load("archive")
    assert a["lane-shared"].brief == "shared notes" and a["lane-shared"].ledger == ("note 1", "note 2")
    assert a["lane-shared"].briefed == 1 and a["lane-shared"].session == "s-shared"
    assert a["lane-shared"].pending == (1, 2) and a["lane-shared"].held == (3,)
    assert a["lane-shared"].asks == frozenset({"ask-10", "ask-20"})
    assert reopened.sent("ask-10") == {"lane-shared": shared_sent}
    assert a["ask-10"].open and a["ask-20"].open  # idle/unresolved ask stays OPEN
    assert not a["ask-21"].open and a["ask-21"].stopped == "confirmed done"
    assert not a["ask-22"].open and a["ask-22"].parent == "ask-10"
    assert a["dec-22"].open and a["dec-22"].ask == "ask-22"
    assert a["task-22"].open and a["task-22"].ask == "ask-22"
    assert a["org/r#22"].open and a["org/r#22"].ask == "ask-22"
    assert [e.seq for e in reopened.events("ask-10")] == [1, 2, 3, 4]
    assert "lane-other" not in a.subjects and "lane-shared" not in b.subjects

    # Isolated unrelated lane keeps its own closed ask + pending decision/task/change with cross-lane parent linkage
    assert b["ask-30"].open and not b["ask-31"].open and b["ask-31"].parent == "ask-10"
    assert b["dec-31"].open and b["dec-31"].ask == "ask-31"
    assert b["task-31"].open and b["task-31"].ask == "ask-31"
    assert b["org/r#31"].open and b["org/r#31"].ask == "ask-31"
    assert [e.seq for e in reopened.events("ask-30")] == [5]

    # Closed history & orphan closed ask readable in inert archive, never runnable or resumable
    assert {"lane-closed", "ask-40", "run-40", "ask-50"} <= set(arch.subjects) and not arch["ask-50"].open
    assert [e.seq for e in reopened.events("archive")] == [6]
    assert (
        reopened.pending("archive") == [] and reopened.queued("archive") == [] and reopened.deadlines("archive") == []
    )
    for bad_op in (
        lambda: reopened.resume("archive"),
        lambda: reopened.enqueue("archive", "tap", "x", {}),
        lambda: reopened.append("archive", arch, 9.0, "ruling", "x", {"words": "no"}),
    ):
        with pytest.raises(StateError, match="inert"):
            bad_op()

    # Paused drives emit no start, wake, or post before explicit resume (even with closed ask open work)
    for drv, ln_id in (("ask-10", "lane-shared"), ("ask-30", "lane-other")):
        assert reopened.pending(drv) == [] and reopened.queued(drv) == [] and reopened.deadlines(drv) == []
        with pytest.raises(StateError, match="paused"):
            reopened.append(drv, reopened.load(drv), 10.0, "lane.asked", ln_id, {"text": "blocked"})

    reopened.resume("ask-10")
    again = log.DriveLog(tmp_path / "drives.db")
    assert not again.paused("ask-10") and again.paused("ask-30")
    assert sorted(e.kind for _, e in again.pending("ask-10")) == ["publish", "run.start"]
    assert [kind for _, kind, _, _ in again.queued("ask-10")] == ["tap"]
    assert (500.0, "task-22") in again.deadlines("ask-10") and again.deadlines("ask-30") == []
    after, _ = again.append("ask-10", again.load("ask-10"), 11.0, "ask.deliverable", "ask-10", {"deliverable": "ok"})
    assert after["ask-10"].deliverable == "ok"


def test_carry_routes_rulings_multi_lane_guidance_and_exact_cent_charges(tmp_path: Path) -> None:
    lane_a = Lane(id="lane-shared", wait=None, channel="C1")
    lane_b = Lane(id="lane-other", wait=None, channel="C2")
    lane_old = Lane(id="lane-closed", wait=None, channel="C3")
    ask10 = Ask(id="ask-10", wait=OWNER, words="a", source="C1/10.0", lane="lane-shared")
    ask20 = Ask(id="ask-20", wait=OWNER, words="a2", source="C1/20.0", lane="lane-shared")
    ask30 = Ask(id="ask-30", wait=OWNER, words="b", source="C2/30.0", lane="lane-other")
    ask40 = Ask(id="ask-40", wait=None, words="old", source="C3/40.0", lane="lane-closed")
    task10 = Task(id="task-10", wait=None, ask="ask-10", lane="lane-shared", brief="t10")
    task20 = Task(id="task-20", wait=None, ask="ask-20", lane="lane-shared", brief="t20")
    task30 = Task(id="task-30", wait=None, ask="ask-30", lane="lane-other", brief="t30")
    runs = [
        Run(id="run-1", wait=None, role="builder", about="task-10", lane="lane-shared", dollars=12.34, finished=10.0),
        Run(id="run-2", wait=None, role="builder", about="task-20", lane="lane-shared", dollars=5.67, finished=10.0),
        Run(id="run-3", wait=None, role="builder", about="task-30", lane="lane-shared", dollars=8.91, finished=10.0),
        Run(
            id="run-4",
            wait=None,
            role="owner",
            about="lane-shared",
            lane="lane-shared",
            asks=frozenset({"ask-10", "ask-20"}),
            dollars=3.05,
            finished=10.0,
        ),
        Run(
            id="run-5",
            wait=None,
            role="owner",
            about="lane-shared",
            lane="lane-shared",
            asks=frozenset({"ask-10", "ask-30"}),
            dollars=4.02,
            finished=10.0,
        ),
        Run(id="run-6", wait=None, role="builder", about="ask-40", lane="lane-closed", dollars=1.01, finished=10.0),
    ]
    legacy = Log(tmp_path / "log.db")
    base = State().put(lane_a, lane_b, lane_old, ask10, ask20, ask30, ask40, task10, task20, task30, *runs)
    legacy.persist(State(), base, {}, full=True)
    state, _ = legacy.append(base, 1.0, "ruling", "lane-shared", {"words": "shared lane rule"})
    state, _ = legacy.append(state, 2.0, "ruling", "ask-20", {"words": "sub-ask rule"})
    state, _ = legacy.append(state, 3.0, "ruling", "deploys", {"words": "where given rule", "source": "ask-30"})
    state, _ = legacy.append(
        state, 4.0, "ruling", "lane-shared, lane-other", {"words": "multi lane guidance", "source": "ask-10"}
    )
    state, _ = legacy.append(
        state, 5.0, "ruling", "shared-policy", {"words": "explicit multi guidance", "source": "s5"}
    )
    state, _ = legacy.append(state, 6.0, "ruling", "deploys", {"words": "first line\nsecond line", "source": "chat"})
    legacy.append(state, 7.0, "ruling", "lane-closed", {"words": "closed lane rule"})

    store = log.DriveLog(tmp_path / "drives.db")
    report = log.carry(
        legacy,
        store,
        {"lane-shared": "ask-10", "lane-other": "ask-30"},
        rulings={"ruling-5": ["lane-shared", "lane-other"]},
    )
    a, b, arch = store.load("ask-10"), store.load("ask-30"), store.load("archive")

    # Single-drive and explicit multi-lane rulings keep original IDs and source; unplaceable never broadcast
    assert {"ruling-1", "ruling-2", "ruling-4", "ruling-5"} <= set(a.subjects)
    assert {"ruling-3", "ruling-4", "ruling-5"} <= set(b.subjects)
    assert (a["ruling-4"].id, b["ruling-4"].id, a["ruling-4"].source, b["ruling-4"].source) == (
        "ruling-4",
        "ruling-4",
        "ask-10",
        "ask-10",
    )
    assert a["ruling-5"].id == b["ruling-5"].id == "ruling-5" and a["ruling-5"].source == b["ruling-5"].source == "s5"
    assert not ({"ruling-6", "ruling-7"} & (set(a.subjects) | set(b.subjects)))
    assert {"ruling-6", "ruling-7"} <= set(arch.subjects)
    assert [e.seq for e in store.events("archive") if e.kind == "ruling"] == [4, 5, 6, 7]
    assert list(report.unplaceable_rulings) == [
        {"id": "ruling-6", "time": 6.0, "first_line": "first line", "reason": "unowned"},
        {"id": "ruling-7", "time": 7.0, "first_line": "closed lane rule", "reason": "closed scope: lane-closed"},
    ]

    # Charges follow owning ask; cross-lane archived once; exact cent conservation across drives + archive
    assert {"run-1", "run-2", "run-4"} <= set(a.subjects) and "run-3" in b.subjects
    assert {"run-5", "run-6"} <= set(arch.subjects) and "run-5" not in a.subjects and "run-5" not in b.subjects
    assert report.charges == {
        "legacy_cents": 3500,
        "drives_cents": 2997,
        "archive_cents": 503,
        "total_cents": 3500,
        "by_drive_cents": {"ask-10": 2106, "ask-30": 891},
    }
    moved = {m["run"]: m for m in report.moved_charges}
    assert set(moved) == {"run-2", "run-3", "run-4", "run-5", "run-6"}
    assert moved["run-3"]["drive"] == "ask-30" and "follows owning ask ask-30" in moved["run-3"]["why"]
    assert moved["run-5"]["drive"] == "archive" and "cross-lane" in moved["run-5"]["why"]
    reopened = log.DriveLog(tmp_path / "drives.db")
    reopened_cents = sum(
        round(r.dollars * 100) for d in (*reopened.drives(), *reopened.archives()) for r in reopened.load(d).of(Run)
    )
    assert reopened_cents == 3500


def test_carry_gives_each_drive_own_ceilings_and_meta_only_to_lane_meta(tmp_path: Path) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from ccu import ro

    la = ZoneInfo("America/Los_Angeles")
    at_transfer = datetime(2026, 12, 28, 23, 0, tzinfo=la).timestamp()
    before_midnight = datetime(2026, 12, 28, 23, 59, tzinfo=la).timestamp()  # after UTC midnight, still Dec 28 LA
    after_midnight = datetime(2026, 12, 29, 0, 0, tzinfo=la).timestamp()

    cfg = {
        "ceilings": {"0": 410.0, "1": 290.0, "2": 170.0, "ask-10": 310.0},
        "meta": 0.25,
        "meta_base": 65.0,
        "zone": "America/Los_Angeles",
        "drive": 230.0,
    }
    lanes = [
        Lane(id="lane-a", wait=None, channel="Ca", asks=frozenset({"ask-10", "ask-11"})),
        Lane(id="lane-b", wait=None, channel="Cb", asks=frozenset({"ask-20"})),
        Lane(id="lane-c", wait=None, channel="Cc", asks=frozenset({"ask-30"})),
        Lane(id=META, wait=None, channel="Cm", asks=frozenset({"ask-40"})),
        Lane(id="lane-closed", wait=None, channel="Cx"),
    ]
    asks = [
        Ask(id="ask-10", wait=OWNER, words="plan a", source="Ca/1", lane="lane-a"),
        Ask(id="ask-11", wait=OWNER, words="regular a", source="Ca/2", lane="lane-a"),
        Ask(id="ask-20", wait=OWNER, words="ordinary b", source="Cb/1", lane="lane-b"),
        Ask(id="ask-30", wait=OWNER, words="paused c", source="Cc/1", lane="lane-c"),
        Ask(id="ask-40", wait=OWNER, words="meta drive", source="Cm/1", lane=META),
        Ask(id="ask-90", wait=None, words="closed", source="Cx/1", lane="lane-closed"),
    ]
    work10 = Task(id="task-10.w", wait=None, ask="ask-10", lane="lane-a", brief="w", needs={"node": "work"})
    def grant(id: str, ask: str, lane: str, key: str, amount: float) -> Raise:
        lbl = f"Raise ${amount:.0f} today"
        return Raise(
            id=id,
            wait=None,
            ask=ask,
            lane=lane,
            doc={},
            answer=lbl,
            key=key,
            day="2026-12-28",
            amount=amount,
            label=lbl,
        )

    grants = [
        grant("dec-5.ask-10", "ask-10", "lane-a", "ask-10", 40.0),
        grant("dec-6.2", "ask-20", "lane-b", "2", 30.0),
        grant("dec-7.meta", "ask-40", META, "meta", 15.0),
    ]

    def done(id: str, about: str, lane: str, dollars: float, ts: float, **kw: Any) -> Run:
        return Run(id=id, wait=None, role="builder", about=about, lane=lane, dollars=dollars, finished=ts, **kw)

    cross = Run(
        id="run-x",
        wait=None,
        role="owner",
        about="lane-a",
        lane="lane-a",
        asks=frozenset({"ask-10", "ask-20"}),
        dollars=15.0,
        finished=at_transfer,
    )
    runs = [
        done("run-a1", "task-10.w", "lane-a", 180.0, at_transfer),
        done("run-a2", "ask-11", "lane-a", 25.0, at_transfer),
        done("run-b1", "ask-20", "lane-b", 155.0, at_transfer),
        done("run-m1", "ask-40", META, 45.0, at_transfer),
        cross,
        done("run-old", "ask-90", "lane-closed", 120.0, at_transfer),
    ]
    legacy = Log(tmp_path / "log.db")
    base = State().put(*lanes, *asks, work10, *grants, *runs)
    legacy.persist(State(), base, {}, full=True)
    legacy.append(base, at_transfer, "budget.configured", BUDGET, cfg)

    mapping = {"lane-a": "ask-10", "lane-b": "ask-20", "lane-c": "ask-30", META: "ask-40"}
    db_path, rev_path = tmp_path / "drives.db", tmp_path / "rev.db"
    rep = log.carry(legacy, log.DriveLog(db_path), mapping, paused={"ask-30"}, at=at_transfer)
    rep_rev = log.carry(
        legacy, log.DriveLog(rev_path), dict(reversed(mapping.items())), paused={"ask-30"}, at=at_transfer
    )
    assert rep.charges == rep_rev.charges == {
        "legacy_cents": 54000,
        "drives_cents": 40500,
        "archive_cents": 13500,
        "total_cents": 54000,
        "by_drive_cents": {"ask-10": 20500, "ask-20": 15500, "ask-30": 0, "ask-40": 4500},
    }
    daily = {"0": 410.0, "1": 290.0, "2": 170.0}
    assert rep.budgets == rep_rev.budgets == {
        "day": "2026-12-28",
        "drives": {
            "ask-10": {"daily": daily, "ranks": {"0": 410.0, "1": 290.0, "2": 145.0}, "work": {"ask-10": 170.0}},
            "ask-20": {"daily": daily, "ranks": {"0": 410.0, "1": 290.0, "2": 45.0}, "work": {}},
            "ask-30": {"daily": daily, "ranks": {"0": 410.0, "1": 290.0, "2": 170.0}, "work": {}},
            "ask-40": {"daily": daily, "ranks": {"0": 410.0, "1": 290.0, "2": 125.0}, "work": {}, "meta": 35.0},
        },
    }

    reopened, rev = log.DriveLog(db_path), log.DriveLog(rev_path)
    assert reopened.paused("ask-30") and reopened.load("archive")[BUDGET].ceilings == {"0": 0.0, "1": 0.0, "2": 0.0}
    assert reopened.load("archive")[BUDGET].meta == 0.0 and reopened.load("archive")[BUDGET].meta_base is None
    for d in ("ask-10", "ask-20", "ask-30", "ask-40"):
        b_d = reopened.load(d)[BUDGET]
        assert b_d == rev.load(d)[BUDGET]
        assert (b_d.ceilings["0"], b_d.ceilings["1"], b_d.ceilings["2"]) == (410.0, 290.0, 170.0)
        assert b_d.drive == 230.0 and b_d.scoped
        assert (b_d.meta, b_d.meta_base) == ((0.25, 65.0) if d == "ask-40" else (0.0, None))
    assert reopened.load("ask-10")[BUDGET].ceilings["ask-10"] == 310.0

    # CLI, dashboard, and writer agree on every drive before and after Pacific midnight across reopen.
    base_caps = {"incident": [0.0, 410.0], "priority": [0.0, 290.0]}
    want_before = {
        "ask-10": base_caps | {"other": [25.0, 170.0], "drive plan a (ask-10)": [180.0, 350.0]},
        "ask-20": base_caps | {"other": [155.0, 200.0]},
        "ask-30": base_caps | {"other": [0.0, 170.0]},
        "ask-40": base_caps | {"other": [45.0, 170.0], "meta": [45.0, 80.0]},
    }
    want_after = {
        "ask-10": base_caps | {"other": [0.0, 170.0], "drive plan a (ask-10)": [0.0, 310.0]},
        "ask-20": base_caps | {"other": [0.0, 170.0]},
        "ask-30": base_caps | {"other": [0.0, 170.0]},
        "ask-40": base_caps | {"other": [0.0, 170.0], "meta": [0.0, 65.0]},
    }
    ro_store = log.DriveLog(db_path, readonly=True)
    for d in ("ask-10", "ask-20", "ask-30", "ask-40"):
        s_d, sl = reopened.load(d), ro_store.of(d)
        for ts, expected in ((before_midnight, want_before[d]), (after_midnight, want_after[d])):
            assert spend.summary(s_d, ts)["ceilings"] == expected
            assert ro.read_request(db_path, "spend", "", {}, now=ts, drive=d)["ceilings"] == expected
            got_spend = web._load_drive_detail(sl, d, ts)["spend"]
            exp_usd = spend.summary(s_d, ts)["dollars"]
            assert (got_spend["usd"] if got_spend else 0.0) == pytest.approx(exp_usd)
        if d != "ask-40":
            assert spend.ceiling(s_d, "meta", before_midnight) == 0.0
            assert spend.ceiling(s_d, "meta", after_midnight) == 0.0
    s_a, s_b, s_m = reopened.load("ask-10"), reopened.load("ask-20"), reopened.load("ask-40")
    for ts in (before_midnight, after_midnight):
        got = ro.read_request(db_path, "spend", "ask-10", {}, now=ts, drive="ask-10")
        assert got == spend.scoped(s_a, "ask-10", ts)
    ro_store.db.close()

    # Admission before Pacific midnight: plans use own limits, grants stay single, meta only on lane-meta.
    def check_limit(st: State, about: str, lid: str, rem: float, key: str, ts: float) -> None:
        probe = Run(id=f"run-p-{key}", wait=OWNER, role="builder", about=about, lane=lid, held={})
        st = st.put(probe)
        assert spend.stopped(st.put(done(f"run-u-{key}", about, lid, round(rem - 0.01, 2), ts)), probe, ts) is None
        assert spend.stopped(st.put(done(f"run-u-{key}", about, lid, rem, ts)), probe, ts) == (key, until(BUDGET))

    check_limit(s_a, "task-10.w", "lane-a", 170.0, "ask-10", before_midnight)
    check_limit(s_a, "ask-11", "lane-a", 145.0, "2", before_midnight)
    check_limit(s_b, "ask-20", "lane-b", 45.0, "2", before_midnight)
    check_limit(s_m, "ask-40", META, 35.0, "meta", before_midnight)
    for rk, lid, aid, cap in ((0, "lane-inc", "ask-inc", 410.0), (1, "lane-pri", "ask-pri", 290.0)):
        ln_r = Lane(id=lid, wait=None, channel=f"C{rk}", rank=rk)
        ask_r = Ask(id=aid, wait=OWNER, words=f"r{rk}", source=f"C{rk}/1", lane=lid)
        check_limit(s_a.put(ln_r, ask_r), aid, lid, cap, str(rk), before_midnight)

    # After Pacific midnight: new plan on ask-20 uses drive=230 (> ordinary 170); local edit adds no meta elsewhere.
    again = log.DriveLog(db_path)
    new_ask = Ask(id="ask-99", wait=OWNER, words="new plan", source="Cb/99", lane="lane-b")
    new_work = Task(id="task-99.w", wait=None, ask="ask-99", lane="lane-b", brief="w", needs={"node": "work"})
    check_limit(again.load("ask-20").put(new_ask, new_work), "task-99.w", "lane-b", 230.0, "ask-99", after_midnight)

    edit_b = {
        "ceilings": {"0": 410.0, "1": 290.0, "2": 260.0},
        "meta": 0.25,
        "meta_base": 65.0,
        "zone": "America/Los_Angeles",
        "drive": 230.0,
    }
    edited, _ = again.append("ask-20", again.load("ask-20"), after_midnight, "budget.configured", BUDGET, edit_b)
    assert edited[BUDGET].scoped and edited[BUDGET].ceilings["2"] == 260.0 and META not in edited.subjects
    assert edited[BUDGET].meta == 0.0 and edited[BUDGET].meta_base is None
    assert spend.ceiling(edited, "meta", after_midnight) == 0.0
    assert "meta" not in spend.summary(edited, after_midnight)["ceilings"]
    assert again.load("ask-10")[BUDGET].ceilings["2"] == 170.0 and again.load("ask-30")[BUDGET].ceilings["2"] == 170.0

    edit_m = {"ceilings": daily, "meta": 0.25, "zone": "America/Los_Angeles", "drive": 230.0}
    edited_m, _ = again.append("ask-40", again.load("ask-40"), after_midnight, "budget.configured", BUDGET, edit_m)
    assert spend.ceiling(edited_m, "meta", after_midnight) == 42.5
    ro_m = ro.read_request(db_path, "spend", "", {}, now=after_midnight, drive="ask-40")
    assert ro_m["ceilings"]["meta"] == [0.0, 42.5]

    woke, _ = again.append(
        "ask-10", again.load("ask-10"), after_midnight, "deadline.fired", BUDGET, {"deadline": after_midnight}
    )
    assert woke[BUDGET].wait.deadline == spend.bounds(after_midnight, "America/Los_Angeles")[1]
    assert log.DriveLog(db_path).load("ask-10")[BUDGET].wait.deadline == woke[BUDGET].wait.deadline


def test_carry_routes_earned_defect_pending_start_through_reopen_on_mapped_meta_lane(tmp_path: Path) -> None:
    spent = [{"model": "claude-sonnet-4-6", "tokens": {"input": 10, "output": 5}, "dollars": 0.01}]
    legacy = Log(tmp_path / "log.db")
    state, out = legacy.append(State(), 1.0, "lane.asked", "lane-meta", {"text": "prior upkeep"})
    start1 = next(i for i, e in out if e.kind == "run.start")
    state, _ = legacy.append(state, 2.0, "run.started", "run-1", {"stream": "/s/1.jsonl", "pid": 1}, done=start1)
    state, _ = legacy.append(state, 3.0, "run.ended", "run-1", {"outcome": "ok"})
    state, out = legacy.append(state, 4.0, "problem", "daemon", {"words": "one-off noise"})
    state, _ = legacy.append(
        state,
        5.0,
        "judge.answered",
        "defect-4.0",
        {"question": "defect", "cluster": "new", "spent": spent},
        done=next(i for i, e in out if e.kind == "judge"),
    )
    state, out = legacy.append(state, 6.0, "problem", "daemon", {"words": "first fault"})
    state, _ = legacy.append(
        state,
        7.0,
        "judge.answered",
        "defect-6.0",
        {"question": "defect", "cluster": "new", "spent": spent},
        done=next(i for i, e in out if e.kind == "judge"),
    )
    state, out = legacy.append(state, 8.0, "problem", "daemon", {"words": "repeat fault"})
    state, _ = legacy.append(
        state,
        9.0,
        "judge.answered",
        "defect-8.0",
        {"question": "defect", "cluster": "defect-6.0", "spent": spent},
        done=next(i for i, e in out if e.kind == "judge"),
    )

    task_id, run_id = "task-9.defect-6.0", "run-9-task-9.defect-6.0"
    store = log.DriveLog(tmp_path / "drives.db")
    report = log.carry(legacy, store, {"lane-meta": "ask-1"})
    assert report.drives == ("ask-1",) and report.charges["legacy_cents"] == report.charges["total_cents"] == 3

    reopened = log.DriveLog(tmp_path / "drives.db")
    assert reopened.owner(task_id) == "ask-1" and reopened.owner(run_id) == "ask-1"
    assert reopened.owner("run-9.jev0") == "ask-1"
    starts = reopened.pending("ask-1", "run.start")
    assert len(starts) == 1 and starts[0][1].data["run"] == run_id

    loaded = reopened.load("ask-1")
    after, box = reopened.append(
        "ask-1",
        loaded,
        10.0,
        "run.started",
        run_id,
        {"stream": "/s/9.jsonl", "pid": 42},
        done=starts[0][0],
    )
    assert after[run_id].stream == "/s/9.jsonl" and after[run_id].pid == 42 and after.defects == loaded.defects
    assert [e.kind for _, e in box] == ["run.follow"]

    again = log.DriveLog(tmp_path / "drives.db")
    assert again.load("ask-1")[run_id].stream == "/s/9.jsonl" and again.pending("ask-1", "run.start") == []
    assert [e.subject for e in again.events("ask-1") if e.kind == "run.started"] == ["run-1", run_id]


def test_carry_routes_rulings_via_recording_run_home_fallback(tmp_path: Path) -> None:
    lanes = [Lane(id=f"lane-{c}", wait=None, channel=f"C{c}") for c in ("a", "b", "closed")]
    asks = [
        Ask(id="ask-10", wait=OWNER, words="a", source="Ca/1", lane="lane-a"),
        Ask(id="ask-20", wait=OWNER, words="b", source="Cb/1", lane="lane-b"),
        Ask(id="ask-40", wait=None, words="old", source="Cc/1", lane="lane-closed"),
    ]
    task20 = Task(id="task-20", wait=None, ask="ask-20", lane="lane-b", brief="t20")
    runs = [
        Run(id="run-a", wait=None, role="owner", about="ask-10", lane="lane-a"),
        Run(id="run-moved", wait=None, role="builder", about="task-20", lane="lane-a"),
        Run(
            id="run-cross",
            wait=None,
            role="owner",
            about="lane-a",
            lane="lane-a",
            asks=frozenset({"ask-10", "ask-20"}),
        ),
        Run(id="run-closed", wait=None, role="builder", about="ask-40", lane="lane-closed"),
    ]
    legacy = Log(tmp_path / "log.db")
    state = State().put(*lanes, *asks, task20, *runs)
    legacy.persist(State(), state, {}, full=True)
    for i, (scope, data) in enumerate(
        [
            ("ops", {"words": "unowned fallback", "source": "chat", "run": "run-a"}),
            ("lane-closed", {"words": "closed scope fallback", "source": "chat", "run": "run-a"}),
            ("ops", {"words": "mapped run home", "source": "ask-40", "run": "run-moved"}),
            ("lane-b", {"words": "active target wins", "source": "chat", "run": "run-a"}),
            ("ops", {"words": "active source wins", "source": "ask-20", "run": "run-a"}),
            ("ops", {"words": "explicit archive wins", "source": "chat", "run": "run-a"}),
            ("ops", {"words": "explicit place wins", "source": "chat", "run": "run-a"}),
            ("ops", {"words": "cross run stays archived", "source": "chat", "run": "run-cross"}),
            ("lane-closed", {"words": "closed run stays archived", "run": "run-closed"}),
        ],
        start=1,
    ):
        state, _ = legacy.append(state, float(i), "ruling", scope, data)

    export_path = tmp_path / "report.json"
    store = log.DriveLog(tmp_path / "drives.db")
    report = log.carry(
        legacy,
        store,
        {"lane-a": "ask-10", "lane-b": "ask-20"},
        rulings={"ruling-6": "archive", "ruling-7": "ask-20"},
        export=export_path,
    )
    a, b, arch = store.load("ask-10"), store.load("ask-20"), store.load("archive")
    assert {r.id for r in a.of(log.Ruling)} == {"ruling-1", "ruling-2"}
    assert {r.id for r in b.of(log.Ruling)} == {"ruling-3", "ruling-4", "ruling-5", "ruling-7"}
    assert {r.id for r in arch.of(log.Ruling)} == {"ruling-6", "ruling-8", "ruling-9"}
    assert [e.seq for e in store.events("ask-10") if e.kind == "ruling"] == [1, 2]
    assert [e.seq for e in store.events("ask-20") if e.kind == "ruling"] == [3, 4, 5, 7]
    assert [e.seq for e in store.events("archive") if e.kind == "ruling"] == [6, 8, 9]
    expected_unplaceable = [
        {"id": "ruling-6", "time": 6.0, "first_line": "explicit archive wins", "reason": "explicitly archived"},
        {"id": "ruling-8", "time": 8.0, "first_line": "cross run stays archived", "reason": "unowned"},
        {
            "id": "ruling-9",
            "time": 9.0,
            "first_line": "closed run stays archived",
            "reason": "closed scope: lane-closed",
        },
    ]
    assert list(report.unplaceable_rulings) == expected_unplaceable
    assert json.loads(export_path.read_text())["unplaceable_rulings"] == expected_unplaceable


def test_carry_reconciles_charge_report_subtotals_without_altering_charges_or_limits(tmp_path: Path) -> None:
    lanes = [Lane(id=f"lane-{c}", wait=None, channel=f"C{c}") for c in ("a", "b", "c", "d", "closed")]
    asks = [
        Ask(id="ask-10", wait=OWNER, words="a", source="Ca/1", lane="lane-a"),
        Ask(id="ask-20", wait=OWNER, words="b", source="Cb/1", lane="lane-b"),
        Ask(id="ask-30", wait=OWNER, words="c", source="Cc/1", lane="lane-c"),
        Ask(id="ask-40", wait=OWNER, words="d", source="Cd/1", lane="lane-d"),
        Ask(id="ask-50", wait=None, words="old", source="Ce/1", lane="lane-closed"),
    ]
    dollars = {
        "run-a": ("ask-10", "lane-a", 0.0051),
        "run-b": ("ask-20", "lane-b", 0.0059),
        "run-c": ("ask-30", "lane-c", 0.0055),
        "run-d": ("ask-40", "lane-d", 0.0052),
        "run-arch": ("ask-50", "lane-closed", 0.0053),
    }
    runs = [
        Run(id=rid, wait=None, role="builder", about=aid, lane=ln, dollars=usd, finished=100.0)
        for rid, (aid, ln, usd) in dollars.items()
    ]
    legacy = Log(tmp_path / "log.db")
    base = State().put(*lanes, *asks, *runs)
    legacy.persist(State(), base, {}, full=True)
    cfg = {"ceilings": {"0": 5000.0, "1": 3000.0, "2": 100.0}, "meta": 0.15, "zone": "UTC", "drive": 50.0}
    legacy.append(base, 100.0, "budget.configured", BUDGET, cfg)

    mapping = {"lane-a": "ask-10", "lane-b": "ask-20", "lane-c": "ask-30", "lane-d": "ask-40"}
    store1, store2 = log.DriveLog(tmp_path / "d1.db"), log.DriveLog(tmp_path / "d2.db")
    rep1 = log.carry(legacy, store1, mapping, at=100.0)
    rep2 = log.carry(legacy, store2, dict(reversed(mapping.items())), at=100.0)

    assert rep1.charges == rep2.charges == {
        "legacy_cents": 3,
        "drives_cents": 2,
        "archive_cents": 1,
        "total_cents": 3,
        "by_drive_cents": {"ask-10": 0, "ask-20": 1, "ask-30": 1, "ask-40": 0},
    }
    assert sum(rep1.charges["by_drive_cents"].values()) == rep1.charges["drives_cents"]
    assert rep1.charges["drives_cents"] + rep1.charges["archive_cents"] == rep1.charges["total_cents"]
    # Stored run charges and budget ceilings stay exact / unaltered
    for rid, (aid, _, usd) in dollars.items():
        drv = "archive" if aid == "ask-50" else aid
        assert store1.load(drv)[rid].dollars == usd
    assert rep1.budgets["drives"]["ask-10"]["ranks"]["2"] == 99.9949
    assert spend.ceiling(store1.load("ask-10"), "2", 100.0) == 100.0

    # Also verify drives + archive half-cent tie reconciles to exact total
    leg_tie = Log(tmp_path / "tie.db")
    base_tie = State().put(
        Lane(id="lane-a", wait=None, channel="Ca"),
        Lane(id="lane-closed", wait=None, channel="Cc"),
        Ask(id="ask-10", wait=OWNER, words="a", source="Ca/1", lane="lane-a"),
        Ask(id="ask-50", wait=None, words="old", source="Cc/1", lane="lane-closed"),
        Run(id="run-1", wait=None, role="builder", about="ask-10", lane="lane-a", dollars=1.005, finished=100.0),
        Run(id="run-2", wait=None, role="builder", about="ask-50", lane="lane-closed", dollars=1.005, finished=100.0),
    )
    leg_tie.persist(State(), base_tie, {}, full=True)
    rep_tie = log.carry(leg_tie, log.DriveLog(tmp_path / "tie-drives.db"), {"lane-a": "ask-10"}, at=100.0)
    assert rep_tie.charges == {
        "legacy_cents": 201,
        "drives_cents": 100,
        "archive_cents": 101,
        "total_cents": 201,
        "by_drive_cents": {"ask-10": 100},
    }


async def test_carry_back_quiet_round_trip_manual_handoff_fence_and_old_reader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from cc_unichat import changes
    from cc_unichat.daemon import Drives

    monkeypatch.setitem(changes.REPOS, "org/repo", changes.Repo("org/repo", {}))

    async def stall(*_: Any) -> None:
        await asyncio.Event().wait()

    execs = dict.fromkeys(
        "cci.follow cci.reads change.read config.fetch context.read hear host.release judge publish run.check run.follow run.start run.steer run.stop subscribe".split(),
        stall,
    )

    async def stop_daemons(*dms: Daemon) -> None:
        tasks = []
        for dm in dms:
            if dm.timer:
                dm.timer.cancel()
            for t in list(dm.running):
                t.cancel()
                tasks.append(t)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    la = ZoneInfo("America/Los_Angeles")
    at = datetime(2026, 12, 28, 18, 0, tzinfo=la).timestamp()
    cfg = {
        "ceilings": {"0": 410.0, "1": 290.0, "2": 170.0, "ask-10": 310.0},
        "meta": 0.25,
        "meta_base": 65.0,
        "zone": "America/Los_Angeles",
        "drive": 230.0,
    }
    lanes = [
        Lane(id="lane-a", wait=None, channel="Ca", asks=frozenset({"ask-10"}), context="org/docs:context/a"),
        Lane(id="lane-b", wait=None, channel="Cb", asks=frozenset({"ask-20"})),
        Lane(id=META, wait=None, channel="Cm", asks=frozenset({"ask-40"})),
        Lane(id="lane-closed", wait=None, channel="Cx", stopped="done"),
    ]
    asks = [
        Ask(id="ask-10", wait=OWNER, words="drive a", source="Ca/1", lane="lane-a", mail="ccu-ask-10", operator="op"),
        Ask(id="ask-20", wait=OWNER, words="drive b", source="Cb/1", lane="lane-b", mail="ccu-ask-20", operator="op"),
        Ask(id="ask-40", wait=OWNER, words="meta drive", source="Cm/1", lane=META),
        Ask(id="ask-90", wait=None, words="archived", source="Cx/1", lane="lane-closed"),
    ]
    tasks = [
        Task(id="task-10.w", wait=None, ask="ask-10", lane="lane-a", brief="work a", needs={"node": "work"}),
        Task(id="task-20.w", wait=None, ask="ask-20", lane="lane-b", brief="paused work b", needs={"node": "work"}),
    ]
    runs = [
        Run(id="run-a1", wait=None, role="builder", about="task-10.w", lane="lane-a", dollars=80.0, finished=at),
        Run(id="run-m1", wait=None, role="builder", about="ask-40", lane=META, dollars=20.0, finished=at),
        Run(id="run-old", wait=None, role="builder", about="ask-90", lane="lane-closed", dollars=50.0, finished=at),
    ]
    base = State().put(
        *lanes,
        *asks,
        *tasks,
        *runs,
        Ruling(id="ruling-1", wait=None, scope="lane-a lane-b", words="shared rule", source="Ca/1", at=at),
        Ruling(id="ruling-2", wait=None, scope="lane-closed", words="old rule", source="Cx/1", at=at),
        Change(id="org/repo#1", wait=OWNER, ask="ask-10", lane="lane-a", repo="org/repo", number=1, head="abc123", active=at, heard=frozenset({"guid-0"})),
        Decision(id="dec-10", wait=OWNER, ask="ask-10", lane="lane-a", doc={"title": "Pick", "blocks": [{"kind": "text", "text": "choose"}]}),
        Defect(id="defect-5.0", wait=None, signatures=("effect.failed:publish",), tasked=2, ask=None),
        Transport(id="transport", wait=None, attempt=2, up=at),
        Follower(id="cci:ccu", wait=None, attempt=3, up=at, cursor=4),
        Follower(id="cci:context", wait=None, attempt=2, up=at, cursor=0),
        Heard(id="heard:fr-legacy", wait=None, kind="owner.said", at=at),
        Hold(id="hold:box", wait=Wait(deadline=at + 600.0), why="Box start limit"),
    )
    legacy = Log(tmp_path / "legacy.db")
    legacy.persist(State(), base, {"lane-a": ("run-a1", {"lane": "lane-a"})}, full=True)
    base, _ = legacy.append(base, at, "budget.configured", BUDGET, cfg)
    legacy.db.execute(log.UPSERT_META, ("defects", json.dumps({"minor": 1, "effect.failed:publish": 2})))

    store_path = tmp_path / "drives.db"
    store = log.DriveLog(store_path)
    log.carry(legacy, store, {"lane-a": "ask-10", "lane-b": "ask-20", META: "ask-40"}, paused={"ask-20"}, at=at)
    legacy.db.close()

    # Post-transfer work on ask-10: explicit per-ask ceiling (consistent Budget.drive, no auto budget fixes),
    # new ended charge, steer receipt, answer receipt, drained webhook delivery, cci:ccu cursor=10,
    # and independent per-drive cci:ccu-ask-10 cursor=55 (never mixed with cci:ccu).
    st_a = store.load("ask-10")
    st_a = st_a.put(
        replace(st_a[BUDGET], ceilings=dict(st_a[BUDGET].ceilings) | {"ask-10": 420.0}),
        Run(id="run-a2", wait=None, role="builder", about="task-10.w", lane="lane-a", dollars=35.0, finished=at + 10),
        Follower(id="cci:ccu-ask-10", wait=None, attempt=1, up=at + 10, cursor=55),
        replace(st_a["ask-10"], mail_cursor=55),
    )
    store.persist("ask-10", store.load("ask-10"), st_a, {})
    st_b = store.load("ask-20")
    store.persist("ask-20", st_b, st_b.put(replace(st_b[BUDGET], ceilings=dict(st_b[BUDGET].ceilings) | {"ask-20": 275.0})), {})
    dm_a = Daemon(store.of("ask-10"), execs, now=lambda: at + 20, replay=lambda s: s.replay(), drive="ask-10")
    steer_res = dm_a.answer({"kind": "steer", "subject": "lane-a", "data": {"text": "focus on rollback", "request_id": "steer-req-1"}})
    assert steer_res["status"] == "queued"
    steer_seq = steer_res["seq"]
    st_a, _ = store.append("ask-10", dm_a.state, at + 21, "decision.answered", "dec-10", {"answer": "Yes", "request_id": "ans-req-1"})
    store.receive_delivery("org/repo", "guid-1", {"guid": "guid-1", "event": "issue_comment", "numbers": [1], "comment": "ok"})
    assert store.fan_out_delivery(("ask-10",))
    dm_a.state = st_a
    dm_a.flush()
    assert not store.has_deliveries() and "guid-1" in dm_a.state["org/repo#1"].heard
    st_a = dm_a.state
    for ev_d in (
        {"seq": 6, "id": "rec-6", "lane": "operator", "kind": "note", "to": ["lane-a@ccu"], "text": "ping a"},
        {"seq": 7},
        {"seq": 8, "id": "rec-8", "lane": "operator", "kind": "note", "to": ["lane-a@ccu", "lane-b@ccu"], "text": "both"},
        {"seq": 9},
        {"seq": 10, "id": "rec-10", "lane": "operator", "kind": "note", "to": ["lane-a@ccu"], "text": "done a"},
    ):
        st_a, _ = store.append("ask-10", st_a, at + 25, "cci.record", "cci:ccu", ev_d)

    # Post-transfer work on a BRAND-NEW drive created after transfer (join-new-drive path).
    drives = Drives(store, execs, now=lambda: at + 30, budget_config=cfg | {"ceilings": {"0": 410.0, "1": 290.0, "2": 170.0}})
    assert "refused" not in drives.answer({"kind": "lane.configured", "subject": "lane-new", "data": {"channel": "Cn"}})
    started = drives.answer({"kind": "drive.started", "subject": "lane-new", "data": {"drive": {"deliverable": "Ship new", "items": [{"id": "step1", "worker": "builder", "brief": "do step1"}]}}})
    assert started.get("drive") == "lane-new"
    new_ask_id = started["ask"]
    dm_new = drives.daemons["lane-new"]
    st_new = dm_new.state.put(
        Run(id="run-new-1", wait=None, role="builder", about=new_ask_id, lane="lane-new", dollars=25.0, finished=at + 35),
        Follower(id="cci:ccu", wait=None, attempt=1, up=at + 35, cursor=7),
        Follower(id=f"cci:ccu-{new_ask_id}", wait=None, attempt=1, up=at + 35, cursor=88),
        replace(dm_new.state[new_ask_id], mail_cursor=88),
    )
    store.persist("lane-new", dm_new.state, st_new, {})
    st_m, _ = store.append("ask-40", store.load("ask-40"), at + 40, "cci.record", "cci:ccu", {"seq": 10})
    await stop_daemons(dm_a, *drives.daemons.values())
    store.db.execute("pragma wal_checkpoint(truncate)")

    # External stop alone leaves open runs, open Undo, non-listener outbox, paused ask-20, and skewed cci:ccu ->
    # carry_back blocks on hard stops (active runs) and preflight itemizes paused/manual handoff items.
    dest, lock = tmp_path / "returned.db", tmp_path / "log.lock"
    before_bytes = store_path.read_bytes()
    pre_nonquiet = log.carry_back_preflight(store_path)
    with pytest.raises(StateError) as nonquiet:
        log.carry_back(store_path, dest, lock_path=lock)
    msg, man = str(nonquiet.value), "\n".join(pre_nonquiet.manual)
    assert "active run(s)" in msg
    assert "ask-20" in man and "Lane.paused" in man
    assert "pending post/undo" in man and "pending outbox" in man and "carry unread shared mail by hand" in man
    assert any(h["id"] == "hold:box" for h in pre_nonquiet.holds)
    assert not dest.exists() and store_path.read_bytes() == before_bytes

    # Manual clearing after external stops: end open runs, clear Undo, drain non-listener outbox, unpause ask-20,
    # and write a verified durable manual handoff JSON (including a file-backed refs.path record with no inline text).
    for dr in ("ask-10", "lane-new"):
        cur_s = store.load(dr)
        while live_runs := list(cur_s.live(Run)):
            for r in live_runs:
                out_k = "ok" if r.role == "owner" else "stopped"
                cur_s, _ = store.append(dr, cur_s, at + 42, "run.ended", r.id, {"outcome": out_k, "result": out_k, "consumed": list(r.inbox)})
        for u in list(cur_s.live(Undo)):
            cur_s = cur_s.put(replace(u, wait=None))
        store.persist(dr, store.load(dr), cur_s, {})
    store.db.execute("delete from outbox where kind not in ('subscribe', 'cci.follow', 'hear', 'cci.reads')")
    store.resume("ask-20")
    store.db.execute("pragma wal_checkpoint(truncate)")

    ev7_file = tmp_path / "rec7.txt"
    ev7_file.write_text("paused drive urgent note\n")
    indep_file = tmp_path / "indep-drain.txt"
    indep_file.write_text("cci head verified drained\n")
    round_trip_cfg = tmp_path / "old-config.toml"
    round_trip_cfg.write_text(
        textwrap.dedent("""\
            owner = "U1"
            [budget]
            meta = 0.25
            meta_base = 65.0
            zone = "America/Los_Angeles"
            drive = 230.0
            [budget.ceilings]
            0 = 410.0
            1 = 290.0
            2 = 170.0
            ask-10 = 420.0
            ask-20 = 275.0
        """)
    )
    round_trip_snaps = {
        "ccu": {
            "drive": "ccu", "since": 4, "high_water": 10,
            "records": [
                {"seq": 5, "to": ["lane-a@ccu"], "text": "seen a"},
                {"seq": 6, "id": "rec-6", "to": ["lane-a@ccu"], "text": "ping a"},
                {"seq": 7, "to": ["lane-b@ccu"], "refs": {"path": str(ev7_file)}},
                {"seq": 8, "id": "rec-8", "to": ["lane-a@ccu", "lane-b@ccu"], "text": "both"},
                {"seq": 9, "to": ["lane-new@ccu"], "text": "for new"},
                {"seq": 10, "id": "rec-10", "to": ["lane-a@ccu"], "text": "done a"},
            ],
        },
        "ccu-ask-10": {"drive": "ccu-ask-10", "since": 55, "high_water": 55, "records": []},
        "ccu-ask-20": {
            "drive": "ccu-ask-20", "since": 0, "high_water": 2,
            "records": [
                {"seq": 1, "to": ["other@ccu-ask-20"], "text": "ignored"},
                {"seq": 2, "to": ["lane-b@ccu-ask-20"], "text": "unread indep beta"},
            ],
        },
        f"ccu-{new_ask_id}": {"drive": f"ccu-{new_ask_id}", "since": 88, "high_water": 88, "records": []},
    }
    mail_src = lambda drive, _since: round_trip_snaps[drive]
    handoff_path = tmp_path / "manual-handoff.json"
    shared_only_doc = {
        "mailbox": "cci:ccu",
        "cursor": 10,
        "cursors": {"ask-10": 10, "ask-20": 4, "ask-40": 10, "lane-new": 7},
        "since": 4,
        "through": 10,
        "covered_seqs": [5, 6, 7, 8, 9, 10],
        "entries": [
            {"seq": 7, "drive": "ask-20", "lane": "lane-b", "mailbox": "cci:ccu", "to": ["lane-b@ccu"], "refs": {"path": str(ev7_file)}},
            {"seq": 8, "drive": "ask-20", "lane": "lane-b", "mailbox": "cci:ccu", "to": ["lane-a@ccu", "lane-b@ccu"], "text": "both"},
            {"seq": 9, "drive": "lane-new", "lane": "lane-new", "mailbox": "cci:ccu", "to": ["lane-new@ccu"], "text": "for new"},
        ],
    }
    handoff_path.write_text(json.dumps(shared_only_doc, indent=2) + "\n")
    os.chmod(handoff_path, 0o600)

    # Without handoff or with shared-only handoff, preflight reports manual handoff items and unrepresentable mailboxes without hard-blocking.
    pre_no_ho = log.carry_back_preflight(store_path, config_path=round_trip_cfg, mail_source=mail_src)
    assert pre_no_ho.ok and any("carry unread shared mail by hand" in m for m in pre_no_ho.manual)
    pre_shared_only = log.carry_back_preflight(store_path, handoff=handoff_path, config_path=round_trip_cfg, mail_source=mail_src)
    assert pre_shared_only.ok and any("missing independent mailbox evidence" in m for m in pre_shared_only.manual)
    assert any("independent mailbox followers dropped on OLD" in u for u in pre_shared_only.unrepresentable)

    handoff_doc = shared_only_doc | {
        "independent": {
            "cci:ccu-ask-10": {
                "mailbox": "cci:ccu-ask-10", "drive": "ask-10", "cursor": 55, "since": 55, "through": 55,
                "drained": True, "covered_seqs": [], "entries": [],
            },
            "cci:ccu-ask-20": {
                "mailbox": "cci:ccu-ask-20", "drive": "ask-20", "cursor": 0, "since": 0, "through": 2,
                "drained": False, "covered_seqs": [1, 2],
                "entries": [{"seq": 2, "drive": "ask-20", "target": "lane-b", "mailbox": "cci:ccu-ask-20", "to": ["lane-b@ccu-ask-20"], "text": "unread indep beta"}],
            },
            f"cci:ccu-{new_ask_id}": {
                "mailbox": f"cci:ccu-{new_ask_id}", "drive": "lane-new", "cursor": 88, "since": 88, "through": 88,
                "drained": True, "covered_seqs": [], "entries": [], "refs": {"path": str(indep_file)},
            },
        },
    }
    handoff_path.write_text(json.dumps(handoff_doc, indent=2) + "\n")
    os.chmod(handoff_path, 0o600)

    # Rerun with verified manual handoff, authoritative mail source, and explicit OLD config succeeds and writes durable private handoff.
    expected_sent = store.sent("ask-10") | store.sent("lane-new")
    assert set(expected_sent) == {"lane-a", "lane-new"}
    returned_seq = log.carry_back(store_path, dest, lock_path=lock, handoff=handoff_path, config_path=round_trip_cfg, mail_source=mail_src)
    assert dest.is_file() and (dest.stat().st_mode & 0o777) == 0o600
    durable_ho = dest.with_name(f"{dest.name}.handoff.json")
    assert durable_ho.is_file() and (durable_ho.stat().st_mode & 0o777) == 0o600
    durable_data = json.loads(durable_ho.read_text())
    assert durable_data["source_stamp"] and any(h["id"] == "hold:box" for h in durable_data["holds"])

    # Durable source fence blocks: new DriveLog(rw), already-open DriveLog writes & fill(), raw sqlite3 writes,
    # and repeat carry_back — while DriveLog(readonly=True) still reads cleanly!
    with pytest.raises(StateError, match="fenced after carry_back"):
        log.DriveLog(store_path)
    with pytest.raises(sqlite3.IntegrityError, match="fenced after carry_back"):
        store.enqueue("ask-10", "owner.said", "Ca/999", {"text": "late"})
    with pytest.raises(StateError, match="fenced after carry_back"):
        store.fill()
    with closing(sqlite3.connect(store_path, isolation_level=None)) as raw_w:
        with pytest.raises(sqlite3.IntegrityError, match="fenced after carry_back"):
            raw_w.execute("insert into events values(9999, 'ask-10', 1.0, 'problem', 'p', '{}')")
    with closing((ro_src := log.DriveLog(store_path, readonly=True)).db):
        assert ro_src.fenced() and ro_src.load("ask-10")["cci:ccu"].cursor == 10
    with pytest.raises(StateError, match="already fenced"):
        log.carry_back(store_path, tmp_path / "second.db", lock_path=lock, handoff=handoff_path, config_path=round_trip_cfg, mail_source=mail_src)
    assert not (tmp_path / "second.db").exists()
    store.db.close()

    # Reopen dest read-only: zero refold, exact charges, identities, authority, dedup, max cursor, clean listeners.
    with closing((ro_log := Log(dest, readonly=True)).db):
        reopened = ro_log.replay()
        assert reopened.seq == returned_seq and reopened.defects == {"minor": 1, "effect.failed:publish": 2}
        assert set(reopened.subjects) >= {
            "lane-a", "lane-b", META, "lane-closed", "lane-new",
            "ask-10", "ask-20", "ask-40", "ask-90", new_ask_id,
            "task-10.w", "task-20.w", "run-a1", "run-a2", "run-m1", "run-old", "run-new-1",
            "ruling-1", "ruling-2", "org/repo#1", "dec-10", "defect-5.0", "budget", "transport", "cci:ccu", "cci:context",
            "heard:fr-legacy", "hold:box",
        }
        assert not any(sid.startswith("cci:ccu-") for sid in reopened.subjects)
        assert reopened["cci:ccu"].cursor == 10
        assert reopened["budget"].scoped is False
        assert (reopened["budget"].ceilings["0"], reopened["budget"].ceilings["1"], reopened["budget"].ceilings["2"]) == (410.0, 290.0, 170.0)
        assert (reopened["budget"].meta, reopened["budget"].meta_base) == (0.25, 65.0)
        assert reopened["budget"].ceilings["ask-10"] == 420.0 and reopened["budget"].ceilings["ask-20"] == 275.0 and reopened["budget"].drive == 230.0
        assert sum(r.dollars for r in reopened.of(Run)) == 210.0
        summary = spend.summary(reopened, at + 45)["ceilings"]
        assert summary["drive drive a (ask-10)"] == [115.0, 420.0] and summary["drive drive b (ask-20)"] == [0.0, 275.0]
        assert summary["meta"] == [20.0, 65.0] and summary["incident"] == [0.0, 410.0] and summary["priority"] == [0.0, 290.0]
        pend = {oid: eff for oid, eff in ro_log.pending()}
        assert set(pend) == {"return:transport", "return:cci:ccu", "return:cci:context"}
        assert ro_log.queued() == []
        assert ro_log.sent() == expected_sent
        assert ro_log.steer_receipt("steer-req-1") == {"seq": steer_seq, "lane": "lane-a", "text": "focus on rollback"}
        assert ro_log.answer_request("ans-req-1")[0] > 0
        assert ro_log.db.execute("select frame from heard").fetchall() == [("github:org/repo:guid-1",)]

    # Prove NO duplicate coordinator message on steer retry + heard webhook dedup on reopen.
    work_copy = tmp_path / "reopened.db"
    shutil.copy2(dest, work_copy)
    with closing((rw_log := Log(work_copy)).db):
        dm_back = Daemon(rw_log, execs, now=lambda: at + 50, drive="ask-10")
        assert dm_back.answer({"kind": "steer", "subject": "lane-a", "data": {"text": "focus on rollback", "request_id": "steer-req-1"}}) == {"status": "queued", "seq": steer_seq}
        assert len([e for e in rw_log.events() if e.data.get("request_id") == "steer-req-1"]) == 1
        assert "refused" in dm_back.answer({"kind": "steer", "subject": "lane-a", "data": {"text": "different", "request_id": "steer-req-1"}})
        rw_log.receive("github:org/repo:guid-1", [("github.delivery", "org/repo", {"guid": "guid-1"})])
        assert rw_log.queued() == []
        await stop_daemons(dm_back)

    # Execute ACTUAL OLD_RETURN_SHA (cf85f5d6440577e7816742e95c5f0cf4c7142f8f) reader/daemon:
    # zero refold, exact charges/ceilings, no repair recreation, cursor dedup, and pause-guard proof.
    # Fails loudly if exact OLD_RETURN_SHA is missing from the local git object store (even shallow).
    old_copy, old_paused = tmp_path / "old-run.db", tmp_path / "old-paused.db"
    shutil.copy2(dest, old_copy)
    shutil.copy2(dest, old_paused)
    with closing(sqlite3.connect(old_paused, isolation_level=None)) as pdb:
        raw_lb = json.loads(pdb.execute("select data from subjects where id = 'lane-b'").fetchone()[0])
        raw_lb["paused"] = "paused"
        pdb.execute("update subjects set data = ? where id = 'lane-b'", (json.dumps(raw_lb),))
    with tempfile.TemporaryDirectory() as td:
        _archive_old_package(Path(td))
        probe = textwrap.dedent(f"""
            import asyncio, sys
            sys.path.insert(0, {td!r})
            from pathlib import Path
            import cc_unichat
            assert Path(cc_unichat.__file__).resolve().is_relative_to(Path({td!r}).resolve())
            from cc_unichat import spend
            from cc_unichat.daemon import Daemon
            from cc_unichat.log import Log
            from cc_unichat.model import Ask, Run

            async def main() -> None:
                async def stall(*_):
                    await asyncio.Event().wait()
                ro = Log(Path({str(dest)!r}), readonly=True)
                st = ro.replay()
                assert st.seq == {returned_seq} and st["cci:ccu"].cursor == 10
                assert sum(r.dollars for r in st.of(Run)) == 210.0
                assert spend.ceiling(st, "ask-10", {at + 45!r}) == 420.0
                assert spend.ceiling(st, "meta", {at + 45!r}) == 65.0
                assert spend.ceiling(st, "2", {at + 45!r}) == 170.0
                rw = Log(Path({str(old_copy)!r}))
                execs = dict.fromkeys(["cci.follow", "cci.reads", "hear", "publish", "run.start", "run.steer", "subscribe"], stall)
                dm = Daemon(rw, execs, now=lambda: {at + 60!r})
                assert dm.state["lane-a"].run is None
                dm.submit("cci.record", "cci:ccu", {{"seq": 10, "to": ["lane-a@ccu"], "text": "old"}})
                assert dm.state["cci:ccu"].cursor == 10 and dm.state["lane-a"].run is None
                dm.submit("cci.record", "cci:ccu", {{"seq": 11, "to": ["lane-a@ccu"], "text": "fresh"}})
                assert dm.state["cci:ccu"].cursor == 11 and (rid := dm.state["lane-a"].run) is not None
                assert dm.state.seq in next(e.data["events"] for _, e in rw.pending("run.start") if e.data["run"] == rid)
                # No repair recreation for isolated fault-mail defect-5.0 on OLD_RETURN_SHA.
                assert not any(a.source == "defect-5.0" for a in dm.state.of(Ask))
                # Prove OLD_RETURN_SHA lacks pause guards: Lane.paused is stripped and mail wakes lane-b.
                ps = Log(Path({str(old_paused)!r}))
                assert not hasattr(ps.replay()["lane-b"], "paused")
                pdm = Daemon(ps, execs, now=lambda: {at + 60!r})
                pdm.submit("cci.record", "cci:ccu", {{"seq": 11, "to": ["lane-b@ccu"], "text": "wake"}})
                assert pdm.state["lane-b"].run is not None
                for d in (dm, pdm):
                    if d.timer:
                        d.timer.cancel()
                    for t in list(d.running):
                        t.cancel()
                await asyncio.gather(*dm.running, *pdm.running, return_exceptions=True)

            asyncio.run(main())
        """)
        res = subprocess.run(
            [sys.executable, "-c", probe], capture_output=True, text=True, env=_old_subprocess_env(Path(td))
        )
        assert res.returncode == 0, res.stderr


def test_carry_back_refuses_nonquiet_blockers_conflicts_handoff_and_fence_failure_without_mutation(
    tmp_path: Path,
) -> None:
    def make_store(name: str, *, cursors: tuple[int, int] = (4, 4), paused_b: bool = False) -> Path:
        p = tmp_path / f"{name}.db"
        st = log.DriveLog(p)
        b_a = Budget(id=BUDGET, wait=None, ceilings={"0": 400.0, "1": 200.0, "2": 100.0}, meta=0.25, zone="UTC", drive=150.0, scoped=True)
        b_b = Budget(id=BUDGET, wait=None, ceilings={"0": 400.0, "1": 200.0, "2": 100.0}, meta=0.0, zone="UTC", drive=150.0, scoped=True)
        s_a = State(seq=10).put(
            Lane(id=META, wait=None, channel="Cm"),
            Ask(id="ask-1", wait=OWNER, words="a", source="Cm/1", lane=META),
            Task(id="task-1.w", wait=None, ask="ask-1", lane=META, brief="w", needs={"node": "work"}),
            Follower(id="cci:ccu", wait=None, attempt=1, cursor=cursors[0]),
            b_a,
        )
        s_b = State(seq=10).put(
            Lane(id="lane-b", wait=None, channel="Cb", paused="paused" if paused_b else None),
            Ask(id="ask-2", wait=OWNER, words="b", source="Cb/1", lane="lane-b"),
            Task(id="task-2.w", wait=None, ask="ask-2", lane="lane-b", brief="w", needs={"node": "work"}),
            Follower(id="cci:ccu", wait=None, attempt=1, cursor=cursors[1]),
            b_b,
        )
        st.persist("ask-1", State(), s_a, {}, full=True)
        st.persist("ask-2", State(), s_b, {}, full=True)
        st.persist("archive", State(), State(seq=10), {}, full=True)
        st.db.execute(log.DRIVE_META, ("archive", "inert", "true"))
        st.db.close()
        return p

    base_cfg = tmp_path / "base-config.toml"
    base_cfg.write_text('owner = "U1"\n[budget]\nmeta = 0.25\nzone = "UTC"\ndrive = 150.0\n[budget.ceilings]\n0 = 400.0\n1 = 200.0\n2 = 100.0\n')

    def refuse(src: Path, pattern: str, **kw: Any) -> str:
        dest = tmp_path / f"out-{len(list(tmp_path.glob('out-*')))}.db"
        before = src.read_bytes() if src.is_file() else b""
        kw.setdefault("config_path", base_cfg)
        with pytest.raises(StateError, match=pattern) as exc:
            log.carry_back(src, dest, lock_path=kw.pop("lock_path", tmp_path / "lock"), **kw)
        assert not dest.exists()
        if src.is_file():
            assert src.read_bytes() == before
        return str(exc.value)

    # Single call collects ALL hard blockers together before any mutation, while preflight itemizes all manual handoff items.
    p_all = make_store("all-blockers", cursors=(10, 4), paused_b=True)
    st_all = log.DriveLog(p_all)
    s1 = st_all.load("ask-1").put(
        Run(id="run-live", wait=Wait(deadline=99.0), role="builder", about="task-1.w", lane=META),
        Release(id="release-run-0", wait=Wait(deadline=99.0), stream="/tmp/s"),
        Pending(id="ctx-op-1", wait=None, op="context.write", repo="org/docs", lane=META),
        Defect(id="defect-1.0", wait=Wait(deadline=99.0), signatures=("reported: x",)),
        Ask(id="ask-rep", wait=OWNER, words="fix", source="defect-2.0", lane=META),
        Post(id="post-1", wait=Wait(deadline=99.0), about="ask-1", channel="Cm", doc={}, at=1.0),
        Undo(id="undo-1", wait=Wait(deadline=99.0), decision="dec-1"),
        replace(st_all.load("ask-1")[META], run="run-dangling"),
    )
    s2 = st_all.load("ask-2").put(replace(st_all.load("ask-2")[BUDGET], drive=999.0))
    st_all.persist("ask-1", st_all.load("ask-1"), s1, {})
    st_all.persist("ask-2", st_all.load("ask-2"), s2, {})
    st_all.db.execute("insert into deliveries (repo, guid, data) values ('org/r', 'g1', '{}')")
    st_all.db.execute("insert into unclaimed values('f1', 'owner.said', 'C/1', '{}', 1.0, 0)")
    st_all.db.execute("insert into outbox values('ask-1', '5.0', 'deliver_answer', '{}')")
    st_all.db.execute("insert into inbox (drive, kind, subject, data) values ('ask-1', 'owner.said', 'C/1', '{}')")
    st_all.db.close()
    pre_all = log.carry_back_preflight(p_all, config_path=base_cfg)
    all_msg = refuse(p_all, "clear .* blocker")
    for expected in (
        r"active run\(s\).*ask-1:run-live",
        r"box release\(s\) in flight.*release-run-0",
    ):
        assert re.search(expected, all_msg), f"missing hard blocker {expected!r} in:\n{all_msg}"
    man_all = "\n".join(pre_all.manual)
    for expected in (
        r"closed run pointer\(s\).*run-dangling",
        r"paused drive\(s\).*ask-2",
        r"pending webhook deliveries",
        r"unsent unclaimed frames",
        r"ctx-op-1",
        r"defect-1\.0",
        r"ask-rep",
        r"pending post/undo.*parked without deadline.*post-1",
        r"undo-1",
        r"pending outbox action\(s\).*deliver_answer",
        r"queued inbox row\(s\).*owner\.said",
        r"carry unread shared mail by hand",
        r"budget differs on drive across drives.*ask-1=150\.0.*ask-2=999\.0.*kept ask-1",
    ):
        assert re.search(expected, man_all), f"missing manual handoff item {expected!r} in:\n{man_all}"

    # Writer lock exclusion, path guards, non-DriveLog, and crash-safe fence failure (no dest or .tmp left behind).
    base = make_store("base")
    held = tmp_path / "held.lock"
    with log.WriterLock("other", path=held):
        refuse(base, "writer lock", lock_path=held)
    existing = tmp_path / "exists.db"
    existing.write_bytes(b"keep")
    with pytest.raises(StateError, match="already exists"):
        log.carry_back(base, existing, lock_path=tmp_path / "lock")
    assert existing.read_bytes() == b"keep"
    refuse(tmp_path / "missing.db", "does not exist")
    with pytest.raises(StateError, match="same file"):
        log.carry_back(base, base, lock_path=tmp_path / "lock")
    leg = tmp_path / "not-drive.db"
    Log(leg).db.close()
    refuse(leg, "not a DriveLog")

    # If fencing source fails (e.g. read-only in-memory store), dest is NOT published and no temp file remains.
    ro_mem = log.DriveLog(":memory:")
    ro_mem.persist("ask-1", State(), State(seq=1).put(Lane(id="lane-a", wait=None, channel="Ca")), {}, full=True)
    ro_mem.readonly = True
    ro_mem.path = Path(":memory:")
    fence_dest = tmp_path / "no-publish.db"
    with pytest.raises(StateError, match="cannot fence"):
        log.carry_back(ro_mem, fence_dest, lock_path=tmp_path / "lock")
    assert not fence_dest.exists() and not list(tmp_path.glob(".no-publish.db.*.tmp"))
    ro_mem.db.close()

    # Hard structural & receipt conflicts still block; archive/state/budget differences report in manual and stay READY.
    def report_manual(src: Path, pattern: str, **kw: Any) -> log.ReturnPreflight:
        kw.setdefault("config_path", base_cfg)
        rep = log.carry_back_preflight(src, **kw)
        assert rep.ok and re.search(pattern, "\n".join(rep.manual)), f"expected manual {pattern!r}, got blockers={rep.blockers} manual={rep.manual}"
        return rep

    p_arch_out = make_store("arch-out")
    with closing(log.DriveLog(p_arch_out).db) as db:
        db.execute("insert into outbox values('archive', '5.0', 'subscribe', '{}')")
    report_manual(p_arch_out, "pending outbox action.*archive:5.0")

    p_split = make_store("split-lane")
    with closing(log.DriveLog(p_split).db) as db:
        db.execute("drop trigger one_drive")
        db.execute("insert into subjects values('ask-2', ?, 'Lane', ?)", (META, json.dumps({"id": META, "wait": None, "channel": "Cm"})))
    refuse(p_split, "owned by multiple drives")

    p_carried = make_store("split-carried")
    with closing(log.DriveLog(p_carried).db) as db:
        db.execute("insert into carried values('archive', 'lane-b', 'split across ask-1 ask-2', '{}')")
    report_manual(p_carried, "unsupported carried provenance")

    p_state = make_store("bad-state")
    with closing(log.DriveLog(p_state).db) as db:
        db.execute("insert into state values('ask-1', 'mystery', '1')")
    rep_state = report_manual(p_state, "unsupported state keys")
    assert any("unsupported state keys" in u for u in rep_state.unrepresentable)

    p_steer = make_store("dup-steer")
    with closing(log.DriveLog(p_steer).db) as db:
        rec = json.dumps({"seq": 5, "lane": "lane-b", "text": "go"})
        db.execute("insert into state values('ask-1', 'steer:r1', ?)", (rec,))
        db.execute("insert into state values('ask-2', 'steer:r1', ?)", (rec,))
    refuse(p_steer, "steer receipt steer:r1 exists in multiple drives")

    p_rank = make_store("rank-diff")
    st_r = log.DriveLog(p_rank)
    st_r.persist("ask-2", st_r.load("ask-2"), st_r.load("ask-2").put(replace(st_r.load("ask-2")[BUDGET], ceilings={"0": 999.0, "1": 200.0, "2": 100.0})), {})
    st_r.db.close()
    report_manual(p_rank, r"conflicting rank ceilings.*ask-1=.*ask-2=.*kept ask-1")

    p_meta = make_store("meta-leak")
    st_m = log.DriveLog(p_meta)
    st_m.persist("ask-2", st_m.load("ask-2"), st_m.load("ask-2").put(replace(st_m.load("ask-2")[BUDGET], meta=0.1)), {})
    st_m.db.close()
    report_manual(p_meta, "non-zero meta authority outside")

    # Manual handoff diagnostics: missing file, incomplete coverage, missing targeted known_full, payload mismatch,
    # missing/empty file-backed evidence, independent mailbox mixing, duplicate (seq, drive) are all itemized in manual;
    # paused furthest cursor still hard-blocks because OLD lacks pause guards.
    p_skew = make_store("skew", cursors=(10, 4))
    with closing(log.DriveLog(p_skew).db) as db:
        db.execute("insert into events values(5, 'ask-1', 1.0, 'cci.record', 'cci:ccu', ?)", (json.dumps({"seq": 7, "to": ["lane-b@ccu"], "text": "real body"}),))
        db.execute("insert into events values(6, 'ask-1', 2.0, 'cci.record', 'cci:ccu', ?)", (json.dumps({"seq": 10}),))

    def write_ho(name: str, doc: Mapping[str, Any]) -> Path:
        hp = tmp_path / f"{name}.json"
        hp.write_text(json.dumps(doc))
        return hp

    skew_src = lambda drive, _since: {
        "drive": "ccu", "since": 4, "high_water": 10,
        "records": [
            {"seq": 5, "to": [f"{META}@ccu"], "text": "m5"},
            {"seq": 6, "to": [f"{META}@ccu"], "text": "m6"},
            {"seq": 7, "to": ["lane-b@ccu"], "text": "real body"},
            {"seq": 8, "to": [f"{META}@ccu"], "text": "m8"},
            {"seq": 9, "to": [f"{META}@ccu"], "text": "m9"},
            {"seq": 10, "to": [f"{META}@ccu"], "text": "m10"},
        ],
    }
    base_ho = {
        "mailbox": "cci:ccu",
        "cursor": 10,
        "cursors": {"ask-1": 10, "ask-2": 4},
        "since": 4,
        "through": 10,
        "covered_seqs": [5, 6, 7, 8, 9, 10],
        "entries": [{"seq": 7, "drive": "ask-2", "lane": "lane-b", "mailbox": "cci:ccu", "to": ["lane-b@ccu"], "text": "real body"}],
    }
    report_manual(p_skew, "missing cci:ccu handoff list", handoff=tmp_path / "nope.json", mail_source=skew_src)
    report_manual(p_skew, "missing seqs \\[7\\]", handoff=write_ho("ho-miss", base_ho | {"covered_seqs": [5, 6, 8, 9, 10], "entries": []}), mail_source=skew_src)
    report_manual(p_skew, "missing unread targeted record \\(7, ask-2\\)", handoff=write_ho("ho-notarget", base_ho | {"entries": []}), mail_source=skew_src)
    report_manual(p_skew, "payload mismatch", handoff=write_ho("ho-mismatch", base_ho | {"entries": [base_ho["entries"][0] | {"text": "wrong"}]}), mail_source=skew_src)
    report_manual(p_skew, "missing retrievable record evidence", handoff=write_ho("ho-noev", base_ho | {"entries": [{"seq": 7, "drive": "ask-2", "lane": "lane-b", "text": "  "}]}), mail_source=skew_src)
    report_manual(p_skew, "missing retrievable record evidence file", handoff=write_ho("ho-nofile", base_ho | {"entries": [{"seq": 7, "drive": "ask-2", "lane": "lane-b", "refs": {"path": str(tmp_path / "gone.txt")}}]}), mail_source=skew_src)
    empty_f = tmp_path / "empty.txt"
    empty_f.write_text("  \n")
    report_manual(p_skew, "empty record evidence file", handoff=write_ho("ho-emptyfile", base_ho | {"entries": [{"seq": 7, "drive": "ask-2", "lane": "lane-b", "refs": {"path": str(empty_f)}}]}), mail_source=skew_src)
    report_manual(p_skew, "independent mailbox", handoff=write_ho("ho-indep", base_ho | {"entries": [base_ho["entries"][0] | {"mailbox": "cci:ccu-ask-2"}]}), mail_source=skew_src)
    report_manual(p_skew, "does not target lane-b on cci:ccu", handoff=write_ho("ho-indep-to", base_ho | {"entries": [base_ho["entries"][0] | {"to": ["lane-b@ccu-ask-2"]}]}), mail_source=skew_src)
    report_manual(p_skew, "duplicate handoff entry", handoff=write_ho("ho-dup", base_ho | {"entries": [base_ho["entries"][0], dict(base_ho["entries"][0])]}), mail_source=skew_src)

    # Paused drive holding the FURTHEST cci:ccu cursor (12 > 8): handoff requires max cursor 12,
    # and carry_back still refuses while ask-2 is paused.
    p_pf = make_store("paused-furthest", cursors=(8, 12), paused_b=True)
    pf_src = lambda drive, _since: {
        "drive": "ccu", "since": 8, "high_water": 12,
        "records": [
            {"seq": 9, "to": ["lane-b@ccu"], "text": "b9"},
            {"seq": 10, "to": ["lane-b@ccu"], "text": "b10"},
            {"seq": 11, "to": [f"{META}@ccu"], "text": "for meta"},
            {"seq": 12, "to": ["lane-b@ccu"], "text": "b12"},
        ],
    }
    ho_pf = write_ho(
        "ho-pf",
        {
            "mailbox": "cci:ccu",
            "cursor": 12,
            "cursors": {"ask-1": 8, "ask-2": 12},
            "since": 8,
            "through": 12,
            "covered_seqs": [9, 10, 11, 12],
            "entries": [{"seq": 11, "drive": "ask-1", "lane": META, "mailbox": "cci:ccu", "text": "for meta"}],
        },
    )
    report_manual(p_pf, f"paused drive\\(s\\) ask-2.*{log.OLD_RETURN_SHA[:12]}", handoff=ho_pf, mail_source=pf_src)


EXPECTED_OLD_SHA = "04ee5bd6342dedb1e74465ddd931fd7926bc3655"


def _archive_old_package(dest_dir: Path) -> None:
    assert log.OLD_RETURN_SHA == EXPECTED_OLD_SHA, f"expected sole OLD {EXPECTED_OLD_SHA}, got {log.OLD_RETURN_SHA}"
    chk = subprocess.run(
        ["git", "rev-parse", "--verify", "-q", f"{log.OLD_RETURN_SHA}^{{commit}}"], capture_output=True, text=True
    )
    assert chk.returncode == 0 and chk.stdout.strip() == EXPECTED_OLD_SHA, (
        f"OLD_RETURN_SHA {log.OLD_RETURN_SHA} missing from local git object store; "
        f"fetch exact commit before running OLD startup proof: {chk.stderr.strip()}"
    )
    arc = subprocess.run(["git", "archive", log.OLD_RETURN_SHA, "cc_unichat"], capture_output=True, check=True)
    subprocess.run(["tar", "-x", "-C", str(dest_dir)], input=arc.stdout, check=True)


def _old_subprocess_env(base: Path) -> dict[str, str]:
    home_root, state_root, cfg_root = base / "home", base / "xdg-state", base / "xdg-cfg"
    home_root.mkdir(parents=True, exist_ok=True)
    (state_root / "cc-unichat").mkdir(parents=True, exist_ok=True)
    (cfg_root / "unichat").mkdir(parents=True, exist_ok=True)
    env = {k: v for k, v in os.environ.items() if k not in ("CCU_URL", "CCU_RUN", "CCU_RUN_FILE", "CCU_DRIVE")}
    return env | {
        "HOME": str(home_root),
        "XDG_STATE_HOME": str(state_root),
        "XDG_CONFIG_HOME": str(cfg_root),
        "CCU_LOG_LOCK": str(state_root / "cc-unichat" / "log.lock"),
    }


async def test_carry_back_quiet_return_old_startup_proof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import tomllib
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from cc_unichat import changes, judge
    from cc_unichat.daemon import Drives

    monkeypatch.setitem(changes.REPOS, "org/repo", changes.Repo("org/repo", {}))

    async def stall(*_: Any) -> None:
        await asyncio.Event().wait()

    execs = dict.fromkeys(
        "cci.follow cci.reads change.read config.fetch context.read hear host.release judge publish run.check run.follow run.start run.steer run.stop subscribe".split(),
        stall,
    )

    async def stop_daemons(*dms: Daemon) -> None:
        tasks = [t for dm in dms for t in list(dm.running)]
        for dm in dms:
            if dm.timer:
                dm.timer.cancel()
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    la = ZoneInfo("America/Los_Angeles")
    at = datetime(2026, 12, 28, 18, 0, tzinfo=la).timestamp()
    startup_at, tdig = at + 60.0, judge.TITLE_DIGEST
    base_cfg = {"ceilings": {"0": 410.0, "1": 290.0, "2": 170.0}, "meta": 0.25, "meta_base": 65.0, "zone": "America/Los_Angeles", "drive": 230.0}
    base = State(seq=99).put(
        Lane(id="lane-a", wait=None, channel="Ca", asks=frozenset({"ask-10"}), context="org/docs:context/a"),
        Lane(id="lane-b", wait=None, channel="Cb", asks=frozenset({"ask-20"})),
        Lane(id=META, wait=None, channel="Cm", asks=frozenset({"ask-40"})),
        Lane(id="lane-closed", wait=None, channel="Cx", stopped="done"),
        Ask(id="ask-10", wait=OWNER, words="quiet drive alpha work", title="Quiet drive alpha", title_digest=tdig, source="Ca/1", lane="lane-a", mail="ccu-ask-10", operator="op"),
        Ask(id="ask-20", wait=OWNER, words="quiet drive beta work", title="Quiet drive beta", title_digest=tdig, source="Cb/1", lane="lane-b", mail="ccu-ask-20", operator="op"),
        Ask(id="ask-40", wait=OWNER, words="quiet meta drive work", title="Quiet meta drive", title_digest=tdig, source="Cm/1", lane=META),
        Ask(id="ask-90", wait=None, words="archived drive work", title="Archived drive", title_digest=tdig, source="Cx/1", lane="lane-closed"),
        Decision(id="dec-10", wait=Wait(owner=True, deadline=at + 7200.0), ask="ask-10", lane="lane-a", doc={"title": "Confirm alpha", "blocks": [{"kind": "options", "options": [{"label": "Yes", "quiet": True}, {"label": "No"}]}]}),
        Decision(id="dec-20", wait=Wait(owner=True, deadline=at + 7200.0), ask="ask-20", lane="lane-b", doc={"title": "Confirm beta", "blocks": [{"kind": "text", "text": "confirm"}]}),
        Task(id="task-10.w", wait=None, ask="ask-10", lane="lane-a", brief="finish alpha work", title="Finish alpha work", title_digest=tdig, needs={"node": "work", "limits": {"workers": 4}, "pool_limit": 4}),
        Task(id="task-20.w", wait=OWNER, ask="ask-20", lane="lane-b", after=("dec-20",), brief="hold beta work", title="Hold beta work", title_digest=tdig, needs={"node": "work", "limits": {"workers": 2, "jobs": 3}, "pool_limit": 2}),
        Run(id="run-a1", wait=None, role="builder", about="task-10.w", lane="lane-a", dollars=80.0, finished=at),
        Run(id="run-m1", wait=None, role="builder", about="ask-40", lane=META, dollars=20.0, finished=at),
        Run(id="run-old", wait=None, role="builder", about="ask-90", lane="lane-closed", dollars=50.0, finished=at),
        Change(id="org/repo#1", wait=OWNER, ask="ask-10", lane="lane-a", repo="org/repo", number=1, head="abc123", active=at, heard=frozenset({"guid-0"})),
        Transport(id="transport", wait=None, attempt=2, up=at),
        Follower(id="cci:ccu", wait=None, attempt=3, up=at, cursor=4),
        Follower(id="cci:context", wait=None, attempt=2, up=at, cursor=0),
        Heard(id="heard:fr-legacy", wait=None, kind="owner.said", at=at),
        Hold(id="hold:box", wait=Wait(deadline=at + 600.0), why="Box start limit"),
    )
    legacy = Log(tmp_path / "legacy.db")
    legacy.persist(State(), base, {"lane-a": ("run-a1", {"lane": "lane-a"})}, full=True)
    base, _ = legacy.append(base, at, "budget.configured", BUDGET, base_cfg)
    legacy.db.execute(log.UPSERT_META, ("defects", json.dumps({"minor": 1})))

    store_path = tmp_path / "drives.db"
    store = log.DriveLog(store_path)
    log.carry(legacy, store, {"lane-a": "ask-10", "lane-b": "ask-20", META: "ask-40"}, paused={"ask-20"}, at=at)
    legacy.db.close()

    # Quiet post-transfer changes: explicit per-drive ceilings (consistent Budget.drive=230), charges, steer/answer,
    # drained delivery, brand-new drive lane-new, and skewed cci:ccu cursors.
    st_a = store.load("ask-10")
    st_a = st_a.put(
        replace(st_a[BUDGET], ceilings=dict(st_a[BUDGET].ceilings) | {"ask-10": 420.0}),
        Run(id="run-a2", wait=None, role="builder", about="task-10.w", lane="lane-a", dollars=35.0, finished=at + 10),
        Follower(id="cci:ccu-ask-10", wait=None, attempt=1, up=at + 10, cursor=55),
        replace(st_a["ask-10"], mail_cursor=55),
    )
    store.persist("ask-10", store.load("ask-10"), st_a, {})
    dm_a = Daemon(store.of("ask-10"), execs, now=lambda: at + 20, replay=lambda lg: lg.replay(), drive="ask-10")
    steer_res = dm_a.answer({"kind": "steer", "subject": "lane-a", "data": {"text": "quiet return check", "request_id": "steer-req-1"}})
    assert steer_res["status"] == "queued" and dm_a.state["lane-a"].run is not None
    dm_a.submit("decision.answered", "dec-10", {"answer": "Yes", "request_id": "ans-req-1"})
    store.receive_delivery("org/repo", "guid-1", {"guid": "guid-1", "event": "issue_comment", "numbers": [1], "comment": "ok"})
    assert store.fan_out_delivery(("ask-10",))
    dm_a.flush()
    assert not store.has_deliveries()
    dm_a.submit("cci.record", "cci:ccu", {"seq": 10})
    st_b = store.load("ask-20")
    store.persist("ask-20", st_b, st_b.put(replace(st_b[BUDGET], ceilings=dict(st_b[BUDGET].ceilings) | {"ask-20": 150.0})), {})
    drives = Drives(store, execs, now=lambda: at + 30, budget_config=base_cfg)
    assert "refused" not in drives.answer({"kind": "lane.configured", "subject": "lane-new", "data": {"channel": "Cn"}})
    defn = {"deliverable": "Ship quiet new drive", "limits": {"workers": 3}, "items": [{"id": "step1", "worker": "builder", "brief": "complete new drive step"}]}
    started = drives.answer({"kind": "drive.started", "subject": "lane-new", "data": {"drive": defn}})
    assert started.get("drive") == "lane-new"
    new_ask_id, st_new = started["ask"], drives.daemons["lane-new"].state
    updates_new: list[Subject] = [
        replace(st_new[new_ask_id], title="Quiet new drive", title_digest=tdig, mail_cursor=88),
        Follower(id="cci:ccu", wait=None, attempt=1, up=at + 35, cursor=7),
        Follower(id=f"cci:ccu-{new_ask_id}", wait=None, attempt=1, up=at + 35, cursor=88),
        *(replace(t, wait=None, title="Complete new drive step", title_digest=tdig) for t in st_new.of(Task)),
    ]
    store.persist("lane-new", st_new, st_new.put(*updates_new), {})
    store.append("ask-40", store.load("ask-40"), at + 40, "cci.record", "cci:ccu", {"seq": 10})
    await stop_daemons(dm_a, *drives.daemons.values())

    # Manually settle open runs/undos and non-listener outbox rows so return is strictly quiet.
    for dr in ("ask-10", "lane-new"):
        cur_s, charged = store.load(dr), False
        while live_runs := list(cur_s.live(Run)):
            for r in live_runs:
                out_k = "ok" if r.role == "owner" else "stopped"
                usd = 25.0 if dr == "lane-new" and not charged else 0.0
                charged = charged or usd > 0.0
                cur_s, _ = store.append(dr, cur_s, at + 42, "run.ended", r.id, {"outcome": out_k, "dollars": usd, "result": "", "consumed": list(r.inbox)})
        if closed := [replace(s, wait=None) for s in (*cur_s.live(Undo), *cur_s.live(Post))]:
            store.persist(dr, cur_s, cur_s.put(*closed), {})
    store.db.execute("delete from outbox where kind not in ('subscribe', 'cci.follow', 'hear', 'cci.reads')")
    store.resume("ask-20")
    store.db.execute("pragma wal_checkpoint(truncate)")

    handoff_path = tmp_path / "quiet-handoff.json"
    handoff_path.write_text(json.dumps({
        "mailbox": "cci:ccu", "cursor": 10, "cursors": {"ask-10": 10, "ask-20": 4, "ask-40": 10, "lane-new": 7},
        "since": 4, "through": 10, "covered_seqs": [5, 6, 7, 8, 9, 10],
        "entries": [
            {"seq": 7, "drive": "ask-20", "lane": "lane-b", "mailbox": "cci:ccu", "to": ["lane-b@ccu"], "text": "beta"},
            {"seq": 9, "drive": "lane-new", "lane": "lane-new", "mailbox": "cci:ccu", "to": ["lane-new@ccu"], "text": "new"},
        ],
        "independent": {
            "cci:ccu-ask-10": {
                "mailbox": "cci:ccu-ask-10", "drive": "ask-10", "cursor": 55, "since": 55, "through": 55,
                "drained": True, "covered_seqs": [], "entries": [],
            },
            "cci:ccu-ask-20": {
                "mailbox": "cci:ccu-ask-20", "drive": "ask-20", "cursor": 0, "since": 0, "through": 0,
                "drained": True, "covered_seqs": [], "entries": [],
            },
            f"cci:ccu-{new_ask_id}": {
                "mailbox": f"cci:ccu-{new_ask_id}", "drive": "lane-new", "cursor": 88, "since": 88, "through": 88,
                "drained": True, "covered_seqs": [], "entries": [],
            },
        },
    }) + "\n")
    os.chmod(handoff_path, 0o600)
    store.db.close()

    quiet_snaps = {
        "ccu": {
            "drive": "ccu", "since": 4, "high_water": 10,
            "records": [
                {"seq": 5, "to": ["lane-a@ccu"], "text": "a5"},
                {"seq": 6, "to": ["lane-a@ccu"], "text": "a6"},
                {"seq": 7, "to": ["lane-b@ccu"], "text": "beta"},
                {"seq": 8, "to": ["lane-a@ccu"], "text": "a8"},
                {"seq": 9, "to": ["lane-new@ccu"], "text": "new"},
                {"seq": 10, "to": ["lane-a@ccu"], "text": "a10"},
            ],
        },
        "ccu-ask-10": {"drive": "ccu-ask-10", "since": 55, "high_water": 55, "records": []},
        "ccu-ask-20": {"drive": "ccu-ask-20", "since": 0, "high_water": 0, "records": []},
        f"ccu-{new_ask_id}": {"drive": f"ccu-{new_ask_id}", "since": 88, "high_water": 88, "records": []},
    }
    quiet_mail_src = lambda drive, _since: quiet_snaps[drive]

    initial_cfg_head = textwrap.dedent("""\
        owner = "U1"

        [budget]
        meta = 0.25
        meta_base = 65.0
        zone = "America/Los_Angeles"
        drive = 230.0
    """)
    initial_cfg = initial_cfg_head + textwrap.dedent("""\

        [budget.ceilings]
        0 = 410.0
        1 = 290.0
        2 = 170.0
    """)
    init_cfg_path = tmp_path / "initial-old.toml"
    init_cfg_path.write_text(initial_cfg)

    # Preflight prints missing explicit drive ceilings (incl. below-default ask-20=150.0) and a COMPLETE [budget.ceilings] table
    # (ranks 0/1/2 + drives) that never crashes OLD with KeyError '2', while letting return proceed without editing config.toml.
    dest, lock = tmp_path / "quiet-returned.db", tmp_path / "log.lock"
    pre_init = log.carry_back_preflight(store_path, handoff=handoff_path, config_path=init_cfg_path, mail_source=quiet_mail_src)
    assert pre_init.ok and any("ceilings.ask-10" in m for m in pre_init.manual) and any("ceilings.ask-20" in m for m in pre_init.manual)
    assert tomllib.loads(pre_init.spend_ceilings["review_toml"]) == {
        "budget": {"ceilings": {"0": 410.0, "1": 290.0, "2": 170.0, "ask-10": 420.0, "ask-20": 150.0}}
    }
    assert init_cfg_path.read_text() == initial_cfg

    # Pasting the exact review_toml table into an explicit OLD config passes locked return AND preserves every rank+drive limit on OLD!
    complete_cfg = initial_cfg_head + "\n" + pre_init.spend_ceilings["review_toml"] + "\n"
    complete_cfg_path = tmp_path / "complete-old.toml"
    complete_cfg_path.write_text(complete_cfg)
    returned_seq = log.carry_back(store_path, dest, lock_path=lock, handoff=handoff_path, config_path=complete_cfg_path, mail_source=quiet_mail_src, expected_stamp=pre_init.source_stamp)
    with pytest.raises(StateError, match="fenced after carry_back"):
        log.DriveLog(store_path)

    with closing((ro := Log(dest, readonly=True)).db):
        before_st = ro.replay()
        expected_runs = len(list(before_st.of(Run)))
        expected_sent = json.loads(json.dumps(log.enc(ro.sent())))
        assert sum(r.dollars for r in before_st.of(Run)) == 210.0 and ro.queued() == []
        assert [(oid, eff.kind) for oid, eff in ro.pending()] == [("return:transport", "subscribe"), ("return:cci:ccu", "cci.follow"), ("return:cci:context", "cci.follow")]

    # Exercise real OLD cli.serve() startup (started/budget.configured/resume/transport.start/cci.start)
    # on cf85f5d6440577e7816742e95c5f0cf4c7142f8f with inert effects, no pi-trial or pi packages override,
    # and no automatic config edits. Short /tmp dir keeps AF_UNIX ccu.sock under macOS's 104-byte limit.

    def run_old_startup(cfg_text: str) -> tuple[dict[str, Any], str]:
        with tempfile.TemporaryDirectory(dir="/tmp", prefix="ccu-old-") as td_str:
            td = Path(td_str)
            _archive_old_package(td)
            env = _old_subprocess_env(td)
            old_home = Path(env["XDG_STATE_HOME"]) / "cc-unichat"
            shutil.copy2(dest, old_home / "log.db")
            (old_home / "config.toml").write_text(cfg_text)
            report_path = td / "report.json"
            probe = textwrap.dedent(f"""
                import asyncio, json, os, sys
                from contextlib import asynccontextmanager
                from pathlib import Path
                sys.path.insert(0, {str(td)!r})

                import cc_unichat
                assert Path(cc_unichat.__file__).resolve().is_relative_to(Path({str(td)!r}).resolve()), cc_unichat.__file__
                from cc_unichat import cci, cli, config, daemon, hosts, intake, pi, run, spend, web, webhook
                from cc_unichat.log import Log, enc
                from cc_unichat.model import Ask, Run, Task
                assert cli.HOME == Path(os.environ["XDG_STATE_HOME"]) / "cc-unichat" and config.problems() == []
                pi_cfg = hosts.PROFILES["pi"]
                assert pi_cfg["packages"] == [] and "pi-trial" not in json.dumps(hosts.PROFILES)
                assert pi_cfg.get("local_packages") and pi_cfg.get("remote_packages")
                assert pi.resolve_packages(hosts.PROFILES["role"]["implement"]) == tuple(pi_cfg["remote_packages"])

                PAID_REPAIRS = frozenset({{"title", "judge", "change.grade", "change.compare", "change.port"}})
                WORK_EFFECTS = frozenset({{"run.start", "run.follow", "run.check", "run.stop", "run.steer", "host.release", "lane.stop"}})
                STARTUP_AT, RETURNED_SEQ = {startup_at!r}, {returned_seq!r}

                def drive_limits(state):
                    out = {{}}
                    for aid in sorted(spend.drives(state), key=hosts.seq):
                        tlim = {{}}
                        for t in sorted((t for t in state.of(Task) if t.ask == aid and t.needs.get("node") == "work"), key=lambda x: x.id):
                            tlim.update(t.needs.get("limits") or {{}})
                        out[aid] = {{"lane": state[aid].lane, "spend_key": aid, "spend_ceiling": spend.ceiling(state, aid, STARTUP_AT), "task_limits": tlim}}
                    for a in sorted((a for a in state.of(Ask) if a.lane == hosts.META and a.open), key=lambda x: hosts.seq(x.id)):
                        out[a.id] = {{"lane": a.lane, "spend_key": "meta", "spend_ceiling": spend.ceiling(state, "meta", STARTUP_AT), "task_limits": {{}}}}
                    return out

                async def main() -> None:
                    before_cfg_text = (cli.HOME / "config.toml").read_text()
                    before_ro = Log(cli.HOME / "log.db", readonly=True)
                    before_state = before_ro.replay()
                    before_ro.db.close()
                    before_limits, spawned = drive_limits(before_state), []

                    async def inert_effect(eid, effect, state):
                        spawned.append((eid, effect.kind, dict(effect.data)))
                        await asyncio.Event().wait()

                    async def inert_wait(*_a, **_kw):
                        await asyncio.Event().wait()

                    @asynccontextmanager
                    async def inert_cm():
                        yield

                    for k in list(cli.EXECUTORS):
                        cli.EXECUTORS[k] = inert_effect
                    intake.subscriber = lambda _s, _o: inert_effect
                    cci.follower = lambda _dm: inert_effect
                    intake.connect = inert_wait
                    web.Web.listen = lambda self, **_kw: asyncio.sleep(0, result=["http://127.0.0.1:0"])
                    webhook.secret = lambda *_a, **_kw: b"synthetic-token"
                    webhook.listen = lambda _dm, _sec: asyncio.sleep(0, result=inert_cm())
                    cli.install_ui = lambda _dm: asyncio.sleep(0)

                    holder, orig_daemon = {{}}, cli.Daemon
                    orig_listen = orig_daemon.listen

                    class _ProofServer:
                        def __init__(self, inner, dm):
                            self._inner, self._dm = inner, dm
                        async def __aenter__(self):
                            await self._inner.__aenter__()
                            return self
                        async def __aexit__(self, *exc):
                            return await self._inner.__aexit__(*exc)
                        async def serve_forever(self):
                            await asyncio.sleep(0)
                            await asyncio.sleep(0)
                            dm = self._dm
                            after_state = dm.state
                            after_limits = drive_limits(after_state)
                            new_events = [e.kind for e in dm.log.events() if e.seq > RETURNED_SEQ]
                            pending, queued = [(oid, eff.kind) for oid, eff in dm.log.pending()], dm.log.queued()
                            cli_cmds = sorted(cli.main.commands)
                            has_budget_cmd = any(c in ("budget", "limit", "ceiling") for c in cli_cmds) or "budget.configured" in daemon.TOOLS
                            has_revise_cmd = "revise" in cli.drive_group.commands and "drive.revised" in daemon.TOOLS
                            mbox = lambda s, lid: len(s[lid].pending) + (len(s[s[lid].run].inbox) if s[lid].run else 0)
                            mbox_before, runs_before, asks_before = mbox(dm.state, "lane-a"), len(list(dm.state.of(Run))), len(list(dm.state.of(Ask)))
                            dm.submit("cci.record", "cci:ccu", {{"seq": 10, "to": ["lane-a@ccu"], "text": "dup"}})
                            dm.submit("owner.said", "Ca/999", {{"frame": "fr-legacy", "user": "U1", "text": "dup", "channel": "Ca"}})
                            await asyncio.sleep(0)
                            dup_after = {{
                                "mbox_delta": mbox(dm.state, "lane-a") - mbox_before,
                                "runs_delta": len(list(dm.state.of(Run))) - runs_before,
                                "asks_delta": len(list(dm.state.of(Ask))) - asks_before,
                                "cursor": dm.state["cci:ccu"].cursor,
                            }}
                            holder["report"] = {{
                                "socket_bound": (cli.HOME / "ccu.sock").exists(),
                                "config_unchanged": (cli.HOME / "config.toml").read_text() == before_cfg_text,
                                "pi_packages_override": list(pi_cfg["packages"]),
                                "before_seq": before_state.seq, "after_seq": after_state.seq,
                                "startup_events": new_events, "spawned": [(eid, k) for eid, k, _ in spawned],
                                "pending": pending, "queued": queued, "defects": dict(after_state.defects),
                                "sent": enc(dict(run.SENT)), "run_count": runs_before,
                                "total_dollars": sum(r.dollars for r in after_state.of(Run)),
                                "steer_preserved": dm.log.db.execute("select 1 from state where key = 'steer:steer-req-1'").fetchone() is not None,
                                "heard_rows": [r[0] for r in dm.log.db.execute("select frame from heard order by frame").fetchall()],
                                "dup_after": dup_after, "before_limits": before_limits, "after_limits": after_limits,
                                "has_budget_cmd": has_budget_cmd, "has_revise_cmd": has_revise_cmd,
                            }}
                            if dm.timer:
                                dm.timer.cancel()
                            for t in list(dm.running):
                                t.cancel()
                            await asyncio.gather(*dm.running, return_exceptions=True)

                    class _ProofDaemon(orig_daemon):
                        def __init__(self, *a, **kw):
                            super().__init__(*a, **(kw | {{"now": lambda: STARTUP_AT}}))
                        async def listen(self, socket_path):
                            return _ProofServer(await orig_listen(self, socket_path), self)

                    cli.Daemon = _ProofDaemon
                    await cli.serve()

                    rep = holder["report"]
                    paid, work = [x for x in rep["spawned"] if x[1] in PAID_REPAIRS], [x for x in rep["spawned"] if x[1] in WORK_EFFECTS]
                    ceilings_needed = {{}}
                    print("=== OLD startup proof ({log.OLD_RETURN_SHA}, quiet return) ===")
                    print(f"Startup events appended: {{rep['startup_events']}}")
                    print(f"Spawned inert effects: {{rep['spawned']}}")
                    print(f"Paid repairs emitted: {{paid}}")
                    print(f"Duplicate work emitted: {{work}}")
                    print("Drive saved limits (before -> after OLD startup):")
                    for did, b in rep["before_limits"].items():
                        a = rep["after_limits"][did]
                        sp_ch, tl_ch = b["spend_ceiling"] != a["spend_ceiling"], b["task_limits"] != a["task_limits"]
                        print(
                            f"- {{did}} (lane={{b['lane']}}): spend_ceiling=${{b['spend_ceiling']:.2f}} -> ${{a['spend_ceiling']:.2f}} "
                            f"[{{'CHANGED' if sp_ch else 'UNCHANGED'}}], task_limits={{b['task_limits']}} -> {{a['task_limits']}} "
                            f"[{{'CHANGED' if tl_ch else 'UNCHANGED'}}]"
                        )
                        if sp_ch:
                            if b["spend_key"] != "meta":
                                ceilings_needed[b["spend_key"]] = b["spend_ceiling"]
                            print(f"  flag ({{did}}): CHANGED / UNSUPPORTED runtime restore — OLD {log.OLD_RETURN_SHA[:12]} overwrites Budget via budget.configured from config.toml [budget]")
                        elif tl_ch:
                            cmd = f"ccu drive revise {{b['lane']}} - <<< '{{json.dumps({{'limits': b['task_limits']}})}}'" if rep["has_revise_cmd"] else "UNSUPPORTED"
                            print(f"  flag ({{did}}): CHANGED task_limits — restore: {{cmd}}")
                    snippet = "\\n".join(["[budget.ceilings]", *(f"{{k}} = {{v}}" for k, v in ceilings_needed.items())])
                    rep["ceilings_toml"] = snippet
                    print("Manual operator review before OLD startup (no automatic config.toml edits):")
                    print(snippet)
                    Path({str(report_path)!r}).write_text(json.dumps(rep))

                asyncio.run(main())
            """)
            res = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, env=env)
            if res.stdout:
                print(res.stdout, end="")
            assert res.returncode == 0, f"OLD startup proof failed:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
            assert (old_home / "config.toml").read_text() == cfg_text
            return json.loads(report_path.read_text()), res.stdout

    rep, out_neg = run_old_startup(initial_cfg)
    expected_listeners = [["return:transport", "subscribe"], ["return:cci:ccu", "cci.follow"], ["return:cci:context", "cci.follow"]]
    assert rep["socket_bound"] and rep["config_unchanged"] and rep["pi_packages_override"] == []
    assert rep["before_seq"] == returned_seq and rep["startup_events"] == ["daemon.started", "budget.configured", "transport.start", "cci.start"]
    assert rep["spawned"] == expected_listeners and rep["pending"] == expected_listeners and rep["queued"] == []
    assert rep["defects"] == {"minor": 1} and rep["sent"] == expected_sent
    assert rep["run_count"] == expected_runs and rep["total_dollars"] == 210.0 and rep["steer_preserved"]
    assert rep["heard_rows"] == ["github:org/repo:guid-1"] and rep["dup_after"] == {"mbox_delta": 0, "runs_delta": 0, "asks_delta": 0, "cursor": 10}
    assert rep["has_budget_cmd"] is False
    expected_before = {"ask-10": (420.0, {"workers": 4}), "ask-20": (150.0, {"workers": 2, "jobs": 3}), "ask-40": (65.0, {}), new_ask_id: (230.0, {"workers": 3})}
    expected_after = {"ask-10": (230.0, {"workers": 4}), "ask-20": (230.0, {"workers": 2, "jobs": 3}), "ask-40": (65.0, {}), new_ask_id: (230.0, {"workers": 3})}
    assert {k: (v["spend_ceiling"], v["task_limits"]) for k, v in rep["before_limits"].items()} == expected_before
    assert {k: (v["spend_ceiling"], v["task_limits"]) for k, v in rep["after_limits"].items()} == expected_after
    assert "flag (ask-10): CHANGED / UNSUPPORTED" in out_neg and "flag (ask-20): CHANGED / UNSUPPORTED" in out_neg
    parsed_snippet = tomllib.loads(rep["ceilings_toml"])
    assert "[budget.ceilings]" in out_neg and parsed_snippet == {"budget": {"ceilings": {"ask-10": 420.0, "ask-20": 150.0}}}

    # Positive proof: pasting the exact review_toml [budget.ceilings] (with rank 0/1/2 + drive ceilings)
    # preserves exact original limits through OLD startup (including ask-20 = 150.0 below default drive = 230.0)
    # without KeyError '2'.
    rep_pos, out_pos = run_old_startup(complete_cfg)
    assert rep_pos["socket_bound"] and rep_pos["config_unchanged"]
    assert {k: (v["spend_ceiling"], v["task_limits"]) for k, v in rep_pos["after_limits"].items()} == expected_before
    assert "[CHANGED]" not in out_pos and tomllib.loads(rep_pos["ceilings_toml"]) == {"budget": {"ceilings": {}}}


def test_carry_back_preflight_independent_mailboxes_and_spend_ceilings(tmp_path: Path) -> None:
    import tomllib

    from click.testing import CliRunner

    from cc_unichat import cli

    def make_indep_store(name: str, *, shared: tuple[int, int] = (10, 10), cur_a: int = 55, ask_cur_a: int | None = None) -> Path:
        p = tmp_path / f"{name}.db"
        st = log.DriveLog(p)
        b_a = Budget(id=BUDGET, wait=None, ceilings={"0": 410.0, "1": 290.0, "2": 170.0, "ask-1": 420.0}, meta=0.25, meta_base=65.0, zone="UTC", drive=230.0, scoped=True)
        b_b = Budget(id=BUDGET, wait=None, ceilings={"0": 410.0, "1": 290.0, "2": 170.0, "ask-2": 275.0}, meta=0.0, zone="UTC", drive=230.0, scoped=True)
        s_a = State(seq=10).put(
            Lane(id=META, wait=None, channel="Cm"),
            Ask(id="ask-1", wait=OWNER, words="a", source="Cm/1", lane=META, mail="ccu-ask-1", operator="op-a", mail_cursor=cur_a if ask_cur_a is None else ask_cur_a),
            Task(id="task-1.w", wait=None, ask="ask-1", lane=META, brief="w", needs={"node": "work"}),
            Follower(id="cci:ccu", wait=None, attempt=1, cursor=shared[0]),
            Follower(id="cci:ccu-ask-1", wait=None, attempt=1, cursor=cur_a),
            b_a,
        )
        s_b = State(seq=10).put(
            Lane(id="lane-b", wait=None, channel="Cb"),
            Ask(id="ask-2", wait=OWNER, words="b", source="Cb/1", lane="lane-b", mail="ccu-ask-2", operator="op-b", mail_cursor=3),
            Task(id="task-2.w", wait=None, ask="ask-2", lane="lane-b", brief="w", needs={"node": "work"}),
            Follower(id="cci:ccu", wait=None, attempt=1, cursor=shared[1]),
            b_b,
        )
        st.persist("ask-1", State(), s_a, {}, full=True)
        st.persist("ask-2", State(), s_b, {}, full=True)
        st.db.close()
        return p

    src = make_indep_store("indep-main")
    cfg_partial = tmp_path / "config-partial.toml"
    cfg_partial_text = 'owner = "U1"\n[budget]\nmeta = 0.25\nmeta_base = 65.0\nzone = "UTC"\ndrive = 230.0\n[budget.ceilings]\n0 = 410.0\n1 = 290.0\n2 = 170.0\n'
    cfg_partial.write_text(cfg_partial_text)
    cfg_path = tmp_path / "config-complete.toml"
    cfg_path.write_text(cfg_partial_text + "ask-1 = 420.0\nask-2 = 275.0\n")

    # Read-only standalone preflight runs BEFORE daemon stop (even while WriterLock is held!), reports manual items, and mutates nothing.
    lock = tmp_path / "held.lock"
    before_db, before_cfg = src.read_bytes(), cfg_partial.read_text()
    with log.WriterLock("live-daemon", path=lock):
        pre = log.carry_back_preflight(src, config_path=cfg_partial)
    assert pre.ok and src.read_bytes() == before_db and cfg_partial.read_text() == before_cfg
    assert any("independent mailbox(es)" in m and "cci:ccu-ask-1" in m and "cci:ccu-ask-2" in m for m in pre.manual)
    assert any("ceilings.ask-1" in m for m in pre.manual) and any("ceilings.ask-2" in m for m in pre.manual)
    assert pre.spend_ceilings["drives"] == {"ask-1": 420.0, "ask-2": 275.0}
    assert {d["key"] for d in pre.spend_ceilings["config_diffs"]} == {"ceilings.ask-1", "ceilings.ask-2"}
    assert tomllib.loads(pre.spend_ceilings["review_toml"]) == {
        "budget": {"ceilings": {"0": 410.0, "1": 290.0, "2": 170.0, "ask-1": 420.0, "ask-2": 275.0}}
    }
    rendered = pre.format()
    assert "READY" in rendered and "Manual handoff items" in rendered and "cci:ccu-ask-1" in rendered and "cci:ccu-ask-2" in rendered and "ask-1 = 420.0" in rendered

    # CLI standalone preflight writes durable private handoff report (--report) and exits 0 when only manual items remain, without editing config.toml.
    runner = CliRunner()
    cli_rep = tmp_path / "cli-handoff.json"
    cli_manual = runner.invoke(cli.main, ["return-preflight", str(src), "--config", str(cfg_partial), "--report", str(cli_rep)])
    assert cli_manual.exit_code == 0 and "Manual handoff items" in cli_manual.output and "ask-1 = 420.0" in cli_manual.output
    assert cli_rep.is_file() and (cli_rep.stat().st_mode & 0o777) == 0o600
    cli_json = runner.invoke(cli.main, ["return-preflight", str(src), "--config", str(cfg_partial), "--json"])
    assert cli_json.exit_code == 0 and json.loads(cli_json.output)["ok"] is True and json.loads(cli_json.output)["manual"]
    assert cfg_partial.read_text() == before_cfg

    # Authoritative fresh mail source + valid independent-only handoff (cci:ccu not skewed at 10).
    op_ev = tmp_path / "unread-op.txt"
    op_ev.write_text("operator alert on independent mailbox\n")
    indep_snaps = {
        "ccu-ask-1": {"drive": "ccu-ask-1", "since": 55, "high_water": 55, "records": []},
        "ccu-ask-2": {
            "drive": "ccu-ask-2", "since": 3, "high_water": 5,
            "records": [
                {"seq": 4, "to": ["lane-b@ccu-ask-2"], "text": "for lane-b"},
                {"seq": 5, "to": ["op-b@ccu-ask-2"], "refs": {"path": str(op_ev)}},
            ],
        },
    }
    indep_src = lambda drive, _since: indep_snaps[drive]
    mail_src_file = tmp_path / "mail-source.json"
    mail_src_file.write_text(json.dumps(indep_snaps))
    valid_indep = {
        "independent": {
            "cci:ccu-ask-1": {
                "mailbox": "cci:ccu-ask-1", "drive": "ask-1", "cursor": 55, "since": 55, "through": 55,
                "drained": True, "covered_seqs": [], "entries": [],
            },
            "cci:ccu-ask-2": {
                "mailbox": "cci:ccu-ask-2", "drive": "ask-2", "cursor": 3, "since": 3, "through": 5,
                "drained": False, "covered_seqs": [4, 5],
                "entries": [
                    {"seq": 4, "drive": "ask-2", "target": "lane-b", "mailbox": "cci:ccu-ask-2", "to": ["lane-b@ccu-ask-2"], "text": "for lane-b"},
                    {"seq": 5, "drive": "ask-2", "target": "op-b", "mailbox": "cci:ccu-ask-2", "to": ["op-b@ccu-ask-2"], "refs": {"path": str(op_ev)}},
                ],
            },
        },
    }
    ho_ok = tmp_path / "ho-indep-ok.json"
    ho_ok.write_text(json.dumps(valid_indep))
    pre_ok = log.carry_back_preflight(src, handoff=ho_ok, config_path=cfg_path, mail_source=indep_src)
    assert pre_ok.ok and not pre_ok.manual and pre_ok.independent_mailboxes["cci:ccu-ask-1"]["status"] == "snapshot_only"
    assert pre_ok.independent_mailboxes["cci:ccu-ask-2"]["status"] == "unread_listed"
    cli_ok = runner.invoke(
        cli.main, ["return-preflight", str(src), "--handoff", str(ho_ok), "--config", str(cfg_path), "--mail-source", str(mail_src_file)]
    )
    assert cli_ok.exit_code == 0 and "READY" in cli_ok.output

    # Sparse global cci sequence numbers per mailbox (e.g. only seq 5 after cursor 3, no seq 4) never invent false gap errors!
    sparse_src = lambda drive, _since: indep_snaps[drive] if drive != "ccu-ask-2" else {
        "drive": "ccu-ask-2", "since": 3, "high_water": 5, "records": [indep_snaps["ccu-ask-2"]["records"][1]],
    }
    ho_sparse = tmp_path / "ho-sparse.json"
    ho_sparse.write_text(json.dumps({
        "independent": valid_indep["independent"] | {
            "cci:ccu-ask-2": {
                "mailbox": "cci:ccu-ask-2", "drive": "ask-2", "cursor": 3, "since": 3, "through": 5,
                "drained": False, "covered_seqs": [5],
                "entries": [valid_indep["independent"]["cci:ccu-ask-2"]["entries"][1]],
            },
        },
    }))
    pre_sparse = log.carry_back_preflight(src, handoff=ho_sparse, config_path=cfg_path, mail_source=sparse_src)
    assert pre_sparse.ok and not pre_sparse.manual

    # Independent mailbox diagnostics: all anomalies are itemized in preflight.manual (including malformed handoff!) without mutating source.
    def check_ho_manual(name: str, payload: Any, pattern: str, *, db_path: Path = src, ms: Any = indep_src) -> None:
        hp = tmp_path / f"{name}.json"
        hp.write_text(json.dumps(payload))
        before = db_path.read_bytes()
        rep = log.carry_back_preflight(db_path, handoff=hp, config_path=cfg_path, mail_source=ms)
        assert rep.ok and re.search(pattern, "\n".join(rep.manual)), f"{name}: blockers={rep.blockers} manual={rep.manual}"
        assert db_path.read_bytes() == before

    check_ho_manual("free-text-no-source", {"independent": valid_indep["independent"] | {"cci:ccu-ask-1": valid_indep["independent"]["cci:ccu-ask-1"] | {"text": "drained by hand"}}}, "missing authoritative independent mail source", ms=None)
    check_ho_manual("malformed-indep-still-reports-tail", {"independent": {"cci:ccu-ask-2": "not-an-object"}}, r"(?s)independent follower cci:ccu-ask-2.*cursor=3.*missing unread independent mail cci:ccu-ask-2 seq=4")
    check_ho_manual("missing-one", {"independent": {"cci:ccu-ask-1": valid_indep["independent"]["cci:ccu-ask-1"]}}, "missing independent mailbox evidence for cci:ccu-ask-2")
    check_ho_manual("shared-in-indep", {"independent": valid_indep["independent"] | {"cci:ccu": {}}}, "must not contain shared cci:ccu")
    check_ho_manual("wrong-cursor-shared", {"independent": valid_indep["independent"] | {"cci:ccu-ask-1": valid_indep["independent"]["cci:ccu-ask-1"] | {"cursor": 10, "since": 10, "through": 10}}}, "cursor 10 does not match saved cursor 55")
    check_ho_manual("drained-contradict", {"independent": valid_indep["independent"] | {"cci:ccu-ask-1": valid_indep["independent"]["cci:ccu-ask-1"] | {"through": 56, "covered_seqs": [56]}}}, "drained=true conflicts")
    check_ho_manual("unread-no-through-cov", {"independent": valid_indep["independent"] | {"cci:ccu-ask-2": valid_indep["independent"]["cci:ccu-ask-2"] | {"covered_seqs": [4]}}}, "must exceed cursor=3 and be in covered_seqs")
    check_ho_manual("unread-wrong-box-to", {"independent": valid_indep["independent"] | {"cci:ccu-ask-2": valid_indep["independent"]["cci:ccu-ask-2"] | {"entries": [valid_indep["independent"]["cci:ccu-ask-2"]["entries"][0] | {"to": ["lane-b@ccu"]}]}}}, "does not target lane-b on cci:ccu-ask-2")
    check_ho_manual("unread-wrong-mb", {"independent": valid_indep["independent"] | {"cci:ccu-ask-2": valid_indep["independent"]["cci:ccu-ask-2"] | {"entries": [valid_indep["independent"]["cci:ccu-ask-2"]["entries"][0] | {"mailbox": "cci:ccu"}]}}}, "has wrong mailbox")
    check_ho_manual("unread-dup", {"independent": valid_indep["independent"] | {"cci:ccu-ask-2": valid_indep["independent"]["cci:ccu-ask-2"] | {"entries": [valid_indep["independent"]["cci:ccu-ask-2"]["entries"][0], dict(valid_indep["independent"]["cci:ccu-ask-2"]["entries"][0])]}}}, "duplicate independent handoff entry")
    check_ho_manual("unread-no-ev", {"independent": valid_indep["independent"] | {"cci:ccu-ask-2": valid_indep["independent"]["cci:ccu-ask-2"] | {"entries": [valid_indep["independent"]["cci:ccu-ask-2"]["entries"][0] | {"text": "  "}]}}}, "missing retrievable record evidence")
    check_ho_manual("unread-empty-entries", {"independent": valid_indep["independent"] | {"cci:ccu-ask-2": valid_indep["independent"]["cci:ccu-ask-2"] | {"entries": []}}}, "missing unread independent mail cci:ccu-ask-2 seq=4")
    p_cur_conflict = make_indep_store("cur-conflict", cur_a=55, ask_cur_a=50)
    check_ho_manual("cur-conflict", valid_indep, "conflicting cursors \\[50, 55\\]", db_path=p_cur_conflict)

    p_known = make_indep_store("indep-known")
    with closing(log.DriveLog(p_known).db) as db:
        db.execute("insert into events values(10, 'ask-2', 1.0, 'cci.record', 'cci:ccu-ask-2', ?)", (json.dumps({"seq": 4, "to": ["lane-b@ccu-ask-2"], "text": "for lane-b"}),))
    check_ho_manual("known-miss", {"independent": valid_indep["independent"] | {"cci:ccu-ask-2": valid_indep["independent"]["cci:ccu-ask-2"] | {"entries": [valid_indep["independent"]["cci:ccu-ask-2"]["entries"][1]]}}}, "missing unread targeted record \\(4, lane-b\\)", db_path=p_known)
    check_ho_manual("known-mismatch", {"independent": valid_indep["independent"] | {"cci:ccu-ask-2": valid_indep["independent"]["cci:ccu-ask-2"] | {"entries": [valid_indep["independent"]["cci:ccu-ask-2"]["entries"][0] | {"text": "tampered"}]}}}, "payload mismatch", db_path=p_known)

    # Fresh mail arrival is itemized in manual; source DB write AFTER preflight/copy HARD-BLOCKS under WriterLock!
    p_race = make_indep_store("race")
    live_snaps = json.loads(json.dumps(indep_snaps))
    live_src = lambda drive, _since: live_snaps[drive]
    pre_race = log.carry_back_preflight(p_race, handoff=ho_ok, config_path=cfg_path, mail_source=live_src)
    assert pre_race.ok
    live_snaps["ccu-ask-1"] = {
        "drive": "ccu-ask-1", "since": 55, "high_water": 56,
        "records": [{"seq": 56, "to": [f"{META}@ccu-ask-1"], "text": "late arrival"}],
    }
    pre_arr = log.carry_back_preflight(p_race, handoff=ho_ok, config_path=cfg_path, mail_source=live_src)
    assert pre_arr.ok and any("new arrival(s) through seq 56" in m for m in pre_arr.manual) and any("missing unread independent mail cci:ccu-ask-1 seq=56" in m for m in pre_arr.manual)
    live_snaps["ccu-ask-1"] = {"drive": "ccu-ask-1", "since": 55, "high_water": 55, "records": []}
    with closing(log.DriveLog(p_race).db) as db:
        db.execute("insert into inbox (drive, kind, subject, data) values ('ask-1', 'owner.said', 'Cm/9', '{}')")
    before_race = p_race.read_bytes()
    with pytest.raises(StateError, match="changed after copy/preflight"):
        log.carry_back(p_race, tmp_path / "race-out.db", lock_path=tmp_path / "lk-race", handoff=ho_ok, config_path=cfg_path, mail_source=live_src, expected_stamp=pre_race.source_stamp)
    assert not (tmp_path / "race-out.db").exists() and p_race.read_bytes() == before_race

    # Clean carry_back succeeds: shared cci:ccu cursor stays 10 (NEVER advanced by independent 55 or 5), cci:ccu-* dropped.
    dest_ok = tmp_path / "indep-returned.db"
    log.carry_back(src, dest_ok, lock_path=tmp_path / "lk-ok", handoff=ho_ok, config_path=cfg_path, mail_source=indep_src)
    with closing((ro := Log(dest_ok, readonly=True)).db):
        st_ret = ro.replay()
        assert st_ret["cci:ccu"].cursor == 10
        assert not any(sid.startswith("cci:ccu-") for sid in st_ret.subjects)


async def test_carry_back_liveness_dead_local_passthrough_and_old_startup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    live_cfg = tmp_path / "live-old-config.toml"
    live_cfg.write_text('owner = "U1"\n[budget]\nmeta = 0.25\nzone = "UTC"\ndrive = 150.0\n[budget.ceilings]\n0 = 400.0\n1 = 200.0\n2 = 100.0\n')

    def spawn_dead_pid() -> int:
        p = subprocess.Popen([sys.executable, "-c", "pass"])
        p.wait(timeout=10)
        return p.pid

    def write_stream(name: str, head: Mapping[str, Any], pid: int | None = None, *, step: bool = False) -> Path:
        sp = tmp_path / f"{name}.jsonl"
        sp.write_text(json.dumps(head) + "\n")
        if pid is not None:
            sp.with_suffix(".pid").write_text(f"{pid}\n")
        if step:
            sp.with_suffix(".step").write_text(json.dumps({"pid": "1", "offset": 0}) + "\n")
        return sp

    def make_liveness_db(name: str, subs: Sequence[Subject], *, outbox: Sequence[tuple[str, str, str, Mapping[str, Any]]] = ()) -> Path:
        p = tmp_path / f"{name}.db"
        st = log.DriveLog(p)
        b = Budget(id=BUDGET, wait=None, ceilings={"0": 400.0, "1": 200.0, "2": 100.0}, meta=0.25, zone="UTC", drive=150.0, scoped=True)
        base = State(seq=10).put(
            Lane(id="lane-a", wait=OWNER, channel="Ca"),
            Ask(id="ask-1", wait=OWNER, words="drive a", source="Ca/1", lane="lane-a"),
            Task(id="task-1.loc", wait=OWNER, ask="ask-1", lane="lane-a", role="find", brief="local lookup", needs={"node": "work"}),
            Follower(id="cci:ccu", wait=None, attempt=1, cursor=4),
            b,
            *subs,
        )
        st.persist("ask-1", State(), base, {}, full=True)
        for dr, oid, kind, data in outbox:
            st.db.execute("insert into outbox values(?,?,?,?)", (dr, oid, kind, json.dumps(data)))
        st.db.close()
        return p

    # Proven-dead local runs on ACTIVE work pass liveness preflight (no false blocker) but carry_back feeds
    # run.ended(outcome='lost') through disposable OLD 04ee5bd6, lists every resulting retry WOULD START, and refuses
    # BEFORE fencing source, creating dest, or touching any stream file!
    dead_c, dead_w = spawn_dead_pid(), spawn_dead_pid()
    c_stream = write_stream("coord-dead", {"type": "ccu.start", "host": "local"}, dead_c)
    w_stream = write_stream("work-dead", {"type": "ccu.start", "host": "local"}, dead_w)
    j_stream = write_stream("job-dead", {"type": "ccu.start", "host": "local"}, dead_w)
    c_before, w_before, j_before = c_stream.read_bytes(), w_stream.read_bytes(), j_stream.read_bytes()
    orig_coord = Run(id="run-11", wait=Wait(deadline=999.0), role="owner", about="lane-a", lane="lane-a", host="local", stream=str(c_stream), pid=dead_c)
    orig_work = Run(id="run-12", wait=Wait(deadline=999.0), role="find", about="task-1.loc", lane="lane-a", host="local", stream=str(w_stream), pid=dead_w)
    orig_job = Run(id="run-30", wait=Wait(deadline=999.0), role="job", about="task-1.job", lane="lane-a", host="local", stream=str(j_stream), pid=dead_w)
    p_dead = make_liveness_db(
        "dead-local",
        [
            Lane(id="lane-a", wait=until("run-11"), channel="Ca", run="run-11"),
            Task(id="task-1.loc", wait=until("run-12"), ask="ask-1", lane="lane-a", role="find", brief="local lookup", needs={"node": "work"}),
            Task(id="task-1.job", wait=until("run-30"), ask="ask-1", lane="lane-a", role="job", brief="local job", needs={"node": "work", "command": "echo hi", "host": "local"}),
            orig_coord,
            orig_work,
            orig_job,
        ],
        outbox=[
            ("ask-1", "11.0", "run.follow", {"run": "run-11", "stream": str(c_stream), "offset": 0}),
            ("ask-1", "12.0", "run.follow", {"run": "run-12", "stream": str(w_stream), "offset": 0}),
        ],
    )
    pre_dead = log.carry_back_preflight(p_dead, config_path=live_cfg)
    assert pre_dead.ok and {r["run"] for r in pre_dead.dead_local_runs} == {"run-11", "run-12", "run-30"}
    assert "Dead local runs passing unchanged" in pre_dead.format()
    dest_dead = tmp_path / "dead-returned.db"
    with pytest.raises(StateError) as dead_err:
        log.carry_back(p_dead, dest_dead, lock_path=tmp_path / "lk-dead", config_path=live_cfg)
    dead_msg = str(dead_err.value)
    assert re.search(r"WOULD START:.*role=owner lane=lane-a about=lane-a \[dead_retry\]", dead_msg)
    assert re.search(r"WOULD START:.*role=find lane=lane-a about=task-1\.loc \[dead_retry\]", dead_msg)
    assert re.search(r"WOULD START:.*role=job lane=lane-a about=task-1\.job \[dead_retry,job\]", dead_msg)
    assert "host.lost:local" in dead_msg
    assert not dest_dead.exists() and not log.DriveLog(p_dead, readonly=True).fenced()
    assert c_stream.read_bytes() == c_before and w_stream.read_bytes() == w_before and j_stream.read_bytes() == j_before

    # Proven-dead local runs on STOPPED/CLOSED lane/task produce zero unsafe starts in OLD and pass UNCHANGED!
    p_dead_quiet = make_liveness_db(
        "dead-local-quiet",
        [
            Lane(id="lane-a", wait=None, channel="Ca", run="run-11", stopped="done"),
            Ask(id="ask-1", wait=None, words="w", source="Ca/1", lane="lane-a", stopped="done"),
            Task(id="task-1.loc", wait=None, ask="ask-1", lane="lane-a", role="find", brief="stopped lookup", outcome="stopped", needs={"node": "work"}),
            orig_coord,
            orig_work,
        ],
    )
    pre_dq = log.carry_back_preflight(p_dead_quiet, config_path=live_cfg)
    assert pre_dq.ok and {r["run"] for r in pre_dq.dead_local_runs} == {"run-11", "run-12"}
    dest_dq = tmp_path / "dead-quiet-returned.db"
    log.carry_back(p_dead_quiet, dest_dq, lock_path=tmp_path / "lk-dq", config_path=live_cfg)
    with closing((ro := Log(dest_dq, readonly=True)).db):
        st_d = ro.replay()
        assert st_d["run-11"] == orig_coord and st_d["run-12"] == orig_work
        assert not any(e.kind == "run.ended" for e in ro.events())
    assert c_stream.read_bytes() == c_before and w_stream.read_bytes() == w_before

    # Negative liveness regressions: live, reused PID, unknown, resident Pi (open run AND idle pi/*.json),
    # non-resident local Pi worker (not proven by 878586), mismatched run.follow, working/unreleased remote boxes,
    # unsupported roles/states — ALL blocked in BOTH preflight and carry_back!
    def assert_blocked(name: str, db_path: Path, pattern: str, *, home: Path | None = None) -> None:
        before = db_path.read_bytes()
        rep = log.carry_back_preflight(db_path, config_path=live_cfg, home=home)
        assert not rep.ok and re.search(pattern, "\n".join(rep.blockers)), f"{name}: {rep.blockers}"
        out = tmp_path / f"blk-{name}.db"
        with pytest.raises(StateError, match=pattern):
            log.carry_back(db_path, out, lock_path=tmp_path / f"lk-{name}", config_path=live_cfg, home=home)
        assert not out.exists() and db_path.read_bytes() == before

    # 0. Proven-dead local Pi worker on active task passes preflight listed, refused by OLD startup proof as dead_retry
    pi_w_stream = write_stream("pi-work-dead", {"type": "ccu.start", "driver": "pi", "host": "local", "pgid": dead_w}, dead_w)
    pi_w_before = pi_w_stream.read_bytes()
    p_pi_work = make_liveness_db(
        "pi-worker-dead",
        [
            Task(id="task-1.loc", wait=until("run-19"), ask="ask-1", lane="lane-a", role="find", brief="local pi", needs={"node": "work"}),
            Run(id="run-19", wait=Wait(deadline=999.0), role="find", about="task-1.loc", lane="lane-a", host="local", driver="pi", stream=str(pi_w_stream), pid=dead_w),
        ],
        outbox=[("ask-1", "19.0", "run.follow", {"run": "run-19", "stream": str(pi_w_stream), "offset": 0})],
    )
    rep_pi_work = log.carry_back_preflight(p_pi_work, config_path=live_cfg)
    assert rep_pi_work.ok and any("Pi worker" in m for m in rep_pi_work.manual)
    with pytest.raises(StateError, match=r"WOULD START:.*role=find lane=lane-a about=task-1\.loc \[dead_retry\]"):
        log.carry_back(p_pi_work, tmp_path / "pi-worker-out.db", lock_path=tmp_path / "lk-piw", config_path=live_cfg)
    assert not (tmp_path / "pi-worker-out.db").exists() and not log.DriveLog(p_pi_work, readonly=True).fenced()
    assert pi_w_stream.read_bytes() == pi_w_before
    p_bad_follow = make_liveness_db(
        "bad-follow",
        [
            Lane(id="lane-a", wait=until("run-11"), channel="Ca", run="run-11"),
            orig_coord,
        ],
        outbox=[("ask-1", "11.0", "run.follow", {"run": "run-999", "stream": str(c_stream), "offset": 0})],
    )
    rep_bad_follow = log.carry_back_preflight(p_bad_follow, config_path=live_cfg)
    assert rep_bad_follow.ok and any(re.search("pending outbox action.*ask-1:11.0\\(run.follow\\)", m) for m in rep_bad_follow.manual)

    # 1. Live local process
    live_stream = tmp_path / "live.jsonl"
    live_gate = live_stream.with_suffix(".pid")
    live_proc = subprocess.Popen(["sh", "-c", "sleep 60", str(live_gate)], start_new_session=True)
    try:
        live_stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        live_gate.write_text(f"{live_proc.pid}\n")
        p_live = make_liveness_db("live", [
            Lane(id="lane-a", wait=until("run-20"), channel="Ca", run="run-20"),
            Run(id="run-20", wait=Wait(deadline=999.0), role="owner", about="lane-a", lane="lane-a", host="local", stream=str(live_stream), pid=live_proc.pid),
        ])
        assert_blocked("live", p_live, "live: pid .* is running")
    finally:
        live_proc.terminate()
        live_proc.wait(timeout=10)

    # 2. Reused PID (unrelated live process holding recorded PID)
    reuse_proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        reuse_stream = write_stream("reused", {"type": "ccu.start", "host": "local"}, reuse_proc.pid)
        p_reused = make_liveness_db("reused", [
            Lane(id="lane-a", wait=until("run-21"), channel="Ca", run="run-21"),
            Run(id="run-21", wait=Wait(deadline=999.0), role="owner", about="lane-a", lane="lane-a", host="local", stream=str(reuse_stream), pid=reuse_proc.pid),
        ])
        assert_blocked("reused", p_reused, "reused: reused PID")
    finally:
        reuse_proc.terminate()
        reuse_proc.wait(timeout=10)

    # 3. Unknown liveness: missing stream, missing pid, PermissionError on os.kill
    p_nostream = make_liveness_db("nostream", [
        Lane(id="lane-a", wait=until("run-22"), channel="Ca", run="run-22"),
        Run(id="run-22", wait=Wait(deadline=999.0), role="owner", about="lane-a", lane="lane-a", host="local", stream=str(tmp_path / "gone.jsonl"), pid=dead_c),
    ])
    assert_blocked("nostream", p_nostream, "unknown liveness: missing stream")
    nopid_stream = write_stream("nopid", {"type": "ccu.start", "host": "local"})
    p_nopid = make_liveness_db("nopid", [
        Lane(id="lane-a", wait=until("run-23"), channel="Ca", run="run-23"),
        Run(id="run-23", wait=Wait(deadline=999.0), role="owner", about="lane-a", lane="lane-a", host="local", stream=str(nopid_stream), pid=None),
    ])
    assert_blocked("nopid", p_nopid, "unknown liveness: no pid")
    perm_stream = write_stream("perm", {"type": "ccu.start", "host": "local"}, dead_c)
    p_perm = make_liveness_db("perm", [
        Lane(id="lane-a", wait=until("run-24"), channel="Ca", run="run-24"),
        Run(id="run-24", wait=Wait(deadline=999.0), role="owner", about="lane-a", lane="lane-a", host="local", stream=str(perm_stream), pid=dead_c),
    ])
    monkeypatch.setattr(os, "kill", lambda _pid, _sig: (_ for _ in ()).throw(PermissionError("denied")))
    assert_blocked("perm", p_perm, "unknown: pid .* permission denied")
    monkeypatch.undo()

    # 4. Resident Pi: proven-dead Pi Run passes listed (probe first!), while LIVE resident Pi in pi/*.json hard-blocks!
    res_stream = write_stream("res-pi", {"type": "ccu.start", "driver": "pi", "host": "local", "resident": str(tmp_path / "res.jsonl")}, dead_c)
    p_res_run = make_liveness_db("res-run", [
        Lane(id="lane-a", wait=until("run-25"), channel="Ca", run="run-25", driver="pi"),
        Run(id="run-25", wait=Wait(deadline=999.0), role="owner", about="lane-a", lane="lane-a", host="local", driver="pi", stream=str(res_stream), pid=dead_c),
    ])
    rep_res_dead = log.carry_back_preflight(p_res_run, config_path=live_cfg)
    assert rep_res_dead.ok and any("resident Pi" in m for m in rep_res_dead.manual)
    pi_home = tmp_path / "pi-home"
    (pi_home / "pi").mkdir(parents=True)
    res_out = pi_home / "pi" / "res-live.jsonl"
    res_gate = res_out.with_suffix(".pid")
    res_proc = subprocess.Popen(["sh", "-c", "sleep 60", str(res_gate)], start_new_session=True)
    try:
        (pi_home / "pi" / "lane.json").write_text(json.dumps({"pgid": res_proc.pid, "pi_pid": res_proc.pid, "out": str(res_out)}))
        p_idle = make_liveness_db("idle-res", [])
        assert_blocked("res-dir", p_idle, "resident Pi .* is live", home=pi_home)
    finally:
        res_proc.terminate()
        res_proc.wait(timeout=10)
    # Stale dead resident Pi metadata does not false-block an idle store.
    (pi_home / "pi" / "lane.json").write_text(json.dumps({"pgid": dead_c, "pi_pid": dead_c, "out": str(res_out)}))
    assert log.carry_back_preflight(p_idle, config_path=live_cfg, home=pi_home).ok

    # 5. Working & unreleased remote boxes + unsupported local roles (side/judge) + held run
    rem_stream = write_stream("rem", {"type": "ccu.start", "host": "box-1", "step": "ccu-1", "workspace": "ws-1"}, dead_c, step=True)
    p_rem = make_liveness_db("rem-open", [
        Task(id="task-1.rem", wait=until("run-26"), ask="ask-1", lane="lane-a", role="builder", brief="remote", needs={"node": "work"}),
        Run(id="run-26", wait=Wait(deadline=999.0), role="builder", about="task-1.rem", lane="lane-a", host="box-1", workspace="ws-1", stream=str(rem_stream), pid=dead_c),
    ])
    assert_blocked("rem-open", p_rem, "working remote box")
    p_unrel = make_liveness_db("rem-unrel", [
        Run(id="run-27", wait=None, role="builder", about="task-1.loc", lane="lane-a", host="box-1", workspace="ws-2", finished=100.0, outcome="ok", released=False),
    ])
    assert_blocked("rem-unrel", p_unrel, "unreleased remote box ws-2")
    side_stream = write_stream("side-dead", {"type": "ccu.start", "host": "local"}, dead_c)
    side_before = side_stream.read_bytes()
    p_side = make_liveness_db("side-dead", [
        Run(id="run-28", wait=Wait(deadline=999.0), role="side", about="ask-1", lane="lane-a", host="local", stream=str(side_stream), pid=dead_c),
    ])
    rep_side = log.carry_back_preflight(p_side, config_path=live_cfg)
    assert rep_side.ok and any("unsupported role side" in m for m in rep_side.manual)
    with pytest.raises(StateError, match=r"WOULD START:.*role=owner lane=lane-a about=lane-a \[dead_retry\]"):
        log.carry_back(p_side, tmp_path / "side-out.db", lock_path=tmp_path / "lk-side", config_path=live_cfg)
    assert not (tmp_path / "side-out.db").exists() and not log.DriveLog(p_side, readonly=True).fenced()
    assert side_stream.read_bytes() == side_before
    p_held = make_liveness_db("held-dead", [
        Lane(id="lane-a", wait=until("run-29"), channel="Ca", run="run-29"),
        Run(id="run-29", wait=Wait(deadline=999.0), role="owner", about="lane-a", lane="lane-a", host="local", stream=str(c_stream), pid=dead_c, held={"reason": "cap"}),
    ])
    rep_held = log.carry_back_preflight(p_held, config_path=live_cfg)
    assert rep_held.ok and any("ask-1:run-29 (held)" in m for m in rep_held.manual)


def test_carry_back_preserves_question_stop_and_steer_receipts_and_refuses_unsafe(tmp_path: Path) -> None:
    src_path = tmp_path / "receipts.db"
    rec_cfg = tmp_path / "receipts-old.toml"
    rec_cfg.write_text('owner = "U1"\n[budget]\nmeta = 0.0\nzone = "UTC"\ndrive = 50.0\n[budget.ceilings]\n0 = 100.0\n1 = 100.0\n2 = 100.0\n')
    st = log.DriveLog(src_path)
    sa = State().put(
        Lane(id="lane-a", wait=None, channel="Ca", asks=frozenset({"ask-1"})),
        Ask(id="ask-1", wait=OWNER, words="drive a", source="Ca/1", lane="lane-a"),
        Task(id="task-1.q", wait=None, ask="ask-1", lane="lane-a", brief="queued work", needs={"node": "work"}),
        Follower(id="cci:ccu", wait=None, attempt=1, cursor=5),
        Budget(id=BUDGET, wait=None, ceilings={"0": 100.0, "1": 100.0, "2": 100.0}, meta=0.0, zone="UTC", drive=50.0, scoped=True),
    )
    sb = State().put(
        Lane(id="lane-b", wait=None, channel="Cb", asks=frozenset({"ask-2"})),
        Ask(id="ask-2", wait=OWNER, words="drive b", source="Cb/1", lane="lane-b"),
        Follower(id="cci:ccu", wait=None, attempt=1, cursor=5),
        Budget(id=BUDGET, wait=None, ceilings={"0": 100.0, "1": 100.0, "2": 100.0}, meta=0.0, zone="UTC", drive=50.0, scoped=True),
    )
    st.persist("ask-1", State(), sa, {}, full=True)
    st.persist("ask-2", State(), sb, {}, full=True)
    sa, _ = st.append("ask-1", st.load("ask-1"), 10.0, "owner.said", "web:q-1", {"text": "Why A?", "lane": "lane-a", "request_id": "q-1"})
    sa, _ = st.append("ask-1", sa, 11.0, "task.stopped", "task-1.q", {"why": "skip", "expected_run": None, "request_id": "s-1"})
    sa, _ = st.append("ask-1", sa, 12.0, "cci.record", "cci:ccu", {"seq": 5, "to": ["lane-a@ccu"], "text": "ping", "request_id": "r-1"})
    # Settle any runs/outbox opened by owner.said/cci.record so return is quiet.
    cur = st.load("ask-1")
    while live_runs := list(cur.live(Run)):
        for r in live_runs:
            cur, _ = st.append("ask-1", cur, 13.0, "run.ended", r.id, {"outcome": "ok", "dollars": 0.0, "result": "", "consumed": list(r.inbox)})
    st.db.execute("delete from outbox")
    st.db.close()

    # Duplicate question receipt across drives is refused without mutation.
    dup_path = tmp_path / "dup-receipts.db"
    shutil.copy2(src_path, dup_path)
    with closing((dup := log.DriveLog(dup_path)).db):
        raw_q = dup.db.execute("select value from state where drive = 'ask-1' and key = 'question:q-1'").fetchone()[0]
        dup.db.execute(log.DRIVE_META, ("ask-2", "question:q-1", raw_q))
    with pytest.raises(StateError, match="question receipt question:q-1 exists in multiple drives"):
        log.carry_back(dup_path, tmp_path / "dup-out.db", lock_path=tmp_path / "lk-dup", config_path=rec_cfg)
    assert not (tmp_path / "dup-out.db").exists()

    # Invalid stop receipt is refused without mutation.
    bad_path = tmp_path / "bad-receipts.db"
    shutil.copy2(src_path, bad_path)
    with closing((bad := log.DriveLog(bad_path)).db):
        bad.db.execute(log.DRIVE_META, ("ask-2", "stop:bad", json.dumps({"seq": "nope"})))
    with pytest.raises(StateError, match="invalid stop receipt stop:bad"):
        log.carry_back(bad_path, tmp_path / "bad-out.db", lock_path=tmp_path / "lk-bad", config_path=rec_cfg)
    assert not (tmp_path / "bad-out.db").exists()

    # Clean carry_back preserves question:, stop:, and steer: receipts across reopen.
    dest = tmp_path / "returned-receipts.db"
    log.carry_back(src_path, dest, lock_path=tmp_path / "lk-ok", config_path=rec_cfg)
    with closing((ro := Log(dest, readonly=True)).db):
        assert ro.receipt("question", "q-1")["text"] == "Why A?"
        assert ro.receipt("stop", "s-1")["task"] == "task-1.q" and ro.receipt("stop", "s-1")["expected_run"] is None
        assert ro.steer_receipt("r-1")["text"] == "ping"


def test_carry_back_permits_simultaneous_manual_differences_with_handoff_and_enforces_each_hard_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    now_ts = time.time()
    today_day = spend.today(now_ts, "UTC")
    src = tmp_path / "simultaneous.db"
    st = log.DriveLog(src)
    b_a = Budget(id=BUDGET, wait=None, ceilings={"0": 410.0, "1": 290.0, "2": 170.0, "ask-1": 420.0}, meta=0.25, meta_base=65.0, zone="UTC", drive=230.0, scoped=True)
    b_b = Budget(id=BUDGET, wait=None, ceilings={"0": 410.0, "1": 290.0, "2": 170.0, "ask-2": 150.0}, meta=0.0, zone="UTC", drive=230.0, scoped=True)
    s_a = State(seq=10, defects=MappingProxyType({"run.lost": 2})).put(
        Lane(id=META, wait=None, channel="Cm", rank=1, run="run-closed-ptr"),
        Ask(id="ask-1", wait=OWNER, words="drive a", source="Cm/1", lane=META, mail="ccu-ask-1", operator="op-a", mail_cursor=14),
        Run(id="run-r1a", wait=None, role="builder", about="ask-1", lane=META, dollars=20.0, finished=now_ts - 60.0),
        Run(id="run-old-day", wait=None, role="builder", about="ask-1", lane=META, dollars=777.0, finished=now_ts - 100_000.0),
        Post(id="post-inflight", wait=Wait(deadline=now_ts + 30.0), about="ask-1", channel="Cm", doc={"blocks": [{"kind": "text", "text": "manual"}]}, at=now_ts - 5.0),
        Undo(id="undo-inflight", wait=Wait(deadline=now_ts + 30.0), decision="dec-missing"),
        Ruling(id="ruling-diff", wait=None, scope="ops", words="alpha rule", source="Cm/1", at=now_ts),
        Follower(id="cci:ccu", wait=None, attempt=1, cursor=8),
        Follower(id="cci:context", wait=None, attempt=1, cursor=4),
        Follower(id="cci:trunk", wait=None, attempt=2, cursor=530),
        Follower(id="cci:github", wait=None, attempt=2, cursor=210),
        Follower(id="cci:ccu-ask-1", wait=None, attempt=1, cursor=14),
        Alert(id="ccu-ask-1-al1", wait=None, category="problem", at=now_ts - 10.0, fields={"drive": "ask-1", "lane": META, "run": "run-r1a", "seq": 9, "words": "SECRET_ALERT_TEXT"}),
        Defect(id="defect-9.0", wait=None, signatures=("run.lost",), tasked=2, ask="mail-9.defect-9.0"),
        Hold(id="hold:box", wait=Wait(deadline=now_ts + 9999.0), why="Box start limit"),
        spend.Raise(id="raise-today", wait=None, ask="ask-1", lane=META, key="1", day=today_day, amount=500.0, label="Raise", doc={"title": "Raise", "blocks": []}, answer="Raise"),
        spend.Raise(id="raise-old-day", wait=None, ask="ask-1", lane=META, key="1", day="2020-01-01", amount=900.0, label="Raise", doc={"title": "Old Raise", "blocks": []}, answer="Raise"),
        b_a,
    )
    s_b = State(seq=10).put(
        Lane(id="lane-b", wait=None, channel="Cb", rank=1, paused="paused"),
        Ask(id="ask-2", wait=OWNER, words="drive b", source="Cb/1", lane="lane-b", operator="op-b"),
        Run(id="run-r1b", wait=None, role="builder", about="ask-2", lane="lane-b", dollars=30.0, finished=now_ts - 60.0),
        Ruling(id="ruling-diff", wait=None, scope="ops", words="beta rule", source="Cb/1", at=now_ts),
        Follower(id="cci:ccu", wait=None, attempt=1, cursor=5),
        Follower(id="cci:context", wait=None, attempt=1, cursor=7),
        Follower(id="cci:trunk", wait=None, attempt=1, cursor=480),
        Follower(id="cci:github", wait=None, attempt=1, cursor=190),
        Alert(id="ccu-ask-2-al2", wait=None, category="fault", at=now_ts - 8.0, fields={"drive": "ask-2", "lane": "lane-b", "defect": "defect-2.0", "seen": 2, "seq": 10}),
        b_b,
    )
    st.persist("ask-1", State(), s_a, {}, full=True)
    st.persist("ask-2", State(), s_b, {}, full=True)
    st.persist("archive", State(), State(seq=10), {}, full=True)
    st.db.execute(log.DRIVE_META, ("archive", "inert", "true"))
    st.db.execute("insert into carried values('archive', 'lane-b', 'split across ask-1 ask-2', '{}')")
    for idx, seq_n in enumerate((6, 7, 8), start=11):
        st.db.execute("insert into events values(?, 'ask-1', 1.0, 'cci.record', 'cci:ccu', ?)", (idx, json.dumps({"seq": seq_n})))
    st.db.execute("insert into unclaimed values('fr-tu', 'transport.unread', 'transport', '{\"error\":\"bad\"}', 1.0, 0)")
    st.db.execute("insert into unclaimed values('fr-other', 'owner.said', 'Cx/1', '{}', 2.0, 0)")
    st.db.execute("insert into inbox (drive, kind, subject, data) values ('archive', 'ref.changed', 'task-1', '{\"moved\":true}')")
    st.db.execute("insert into deliveries (repo, guid, data) values ('org/r', 'g-9', '{}')")
    st.db.execute("insert into outbox values('ask-1', '9.0', 'host.release', '{}')")
    st.db.execute(log.DRIVE_META, ("ask-1", "seq", "13"))
    st.db.close()

    ok_cfg = tmp_path / "ok-old.toml"
    ok_cfg_text = 'owner = "U1"\n[budget]\nmeta = 0.25\nmeta_base = 65.0\nzone = "UTC"\ndrive = 230.0\n[budget.ceilings]\n0 = 410.0\n1 = 999.0\n2 = 170.0\n'
    ok_cfg.write_text(ok_cfg_text)

    bad_cfg = tmp_path / "bad-old.toml"
    bad_cfg.write_text('owner = "U1"\n[budget]\nmeta = 0.25\nmeta_base = 65.0\nzone = "UTC"\ndrive = 230.0\n[budget.ceilings]\n0 = 410.0\n1 = 999.0\n')

    auth_src = lambda drive, _since: {
        "ccu": {
            "drive": "ccu", "since": 5, "high_water": 8,
            "records": [
                {"seq": 6, "to": ["lane-b@ccu"], "text": "note 6"},
                {"seq": 7, "to": ["lane-b@ccu", "operator@ccu"], "text": "note 7"},
                {"seq": 8, "to": ["op-b@ccu"], "text": "note 8"},
            ],
        },
        "ccu-ask-1": {
            "drive": "ccu-ask-1", "since": 14, "high_water": 15,
            "records": [{"seq": 15, "to": ["op-a@ccu-ask-1"], "text": "indep note 15"}],
        },
    }[drive]
    empty_ho = tmp_path / "empty-ho.json"
    empty_ho.write_text(json.dumps({
        "mailbox": "cci:ccu", "cursor": 8, "cursors": {"ask-1": 8, "ask-2": 5},
        "since": 5, "through": 8, "covered_seqs": [6, 7, 8], "entries": [],
    }))

    # 1. All simultaneous manual differences (unread shared/indep mail, holds, paused drive without unsafe starts,
    # closed lane.run pointer, parked Post/Undo, same-day rank pooling only, per-drive conflict values & kept copy,
    # carried archive rows individually, mail-linked defect, ceiling diffs, pending queues) are itemized and PERMITTED!
    src_copy = tmp_path / "sim-ok.db"
    shutil.copy2(src, src_copy)
    pre = log.carry_back_preflight(src_copy, handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert pre.ok and ok_cfg.read_text() == ok_cfg_text and not log.DriveLog(src_copy, readonly=True).fenced()
    dest, ho_report = tmp_path / "sim-out.db", tmp_path / "sim-handoff.json"
    seq_ret = log.carry_back(
        src_copy, dest, lock_path=tmp_path / "lk-sim", handoff=empty_ho, config_path=ok_cfg,
        mail_source=auth_src, expected_stamp=pre.source_stamp, report_path=ho_report,
    )
    assert seq_ret == 13 and dest.is_file() and ok_cfg.read_text() == ok_cfg_text
    assert ho_report.is_file() and (ho_report.stat().st_mode & 0o777) == 0o600
    saved_ho = json.loads(ho_report.read_text())
    for text in ("\n".join(pre.manual), pre.format(), "\n".join(saved_ho["manual"]), saved_ho["formatted"]):
        for pat in (
            r"missing unread shared mail cci:ccu seq=6 drive=ask-2 target=lane-b",
            r"missing unread shared mail cci:ccu seq=7 drive=ask-2 target=lane-b",
            r"missing unread shared mail cci:ccu seq=7 drive=operator target=operator",
            r"missing unread shared mail cci:ccu seq=8 drive=ask-2 target=op-b",
            r"missing unread independent mail cci:ccu-ask-1 seq=15 drive=ask-1 target=op-a",
            r"open hold hold:box",
            r"paused drive\(s\) ask-2",
            r"closed run pointer\(s\).*run-closed-ptr",
            r"pending post/undo delivery in flight \(parked without deadline for manual action\): ask-1:post-inflight, ask-1:undo-inflight",
            r"OLD pools rank 1 spend and same-day rank Raises globally across drives \(ask-1=\$20\.00, ask-2=\$30\.00; raises=\['raise-today'\]\)",
            r"ruling ruling-diff differs on words across drives \(ask-1='alpha rule', ask-2='beta rule'\); kept ask-1",
            r"follower cci:context has skewed cursors across drives \(ask-1=4, ask-2=7\); kept 7",
            r"follower cci:trunk cursor reset to 0 for OLD [0-9a-f]{12} \(source cursors: ask-1=530, ask-2=480; source retained; check unread tail > 480 by hand\)",
            r"follower cci:github cursor reset to 0 for OLD [0-9a-f]{12} \(source cursors: ask-1=210, ask-2=190; source retained; check unread tail > 190 by hand\)",
            r"undelivered alert ask-1:ccu-ask-1-al1 \(problem; at=[^;]+; drive=ask-1, lane=lane-meta, run=run-r1a, seq=9\) excluded from OLD [0-9a-f]{12}: source retained, review by hand \(no resend\)",
            r"undelivered alert ask-2:ccu-ask-2-al2 \(fault; at=[^;]+; defect=defect-2\.0, drive=ask-2, lane=lane-b, seen=2, seq=10\) excluded from OLD [0-9a-f]{12}: source retained, review by hand \(no resend\)",
            r"unresolved mail-linked defect ask-1:defect-9\.0 \(ask=mail-9\.defect-9\.0",
            r"OLD config bad rank ceiling ceilings\.1: config=999\.0 != saved=290\.0",
            r"OLD config missing explicit drive ceiling ceilings\.ask-1 \(saved=420\.0",
            r"OLD config missing explicit drive ceiling ceilings\.ask-2 \(saved=150\.0",
            r"carried archive row: drive=archive row=lane-b why=split across ask-1 ask-2",
            r"unsupported carried provenance: lane-b",
            r"unsent unclaimed frames: fr-tu \(transport\.unread on transport\) \[undrainable without faults\.mailbox\]",
            r"unsent unclaimed frames: fr-other \(owner\.said on Cx/1\)",
            r"queued inbox row\(s\): archive:\d+\(ref\.changed task-1\) \[inert/undrainable\]",
            r"pending webhook deliveries: \d+ \(org/r:g-9\)",
            r"pending outbox action\(s\): ask-1:9\.0\(host\.release\)",
        ):
            assert re.search(pat, text), f"missing expected simultaneous manual item {pat!r} in:\n{text}"
        assert "raise-old-day" not in text and "777.00" not in text and "SECRET_ALERT_TEXT" not in text
    assert any("deliveries table" in u for u in saved_ho["unrepresentable"])
    assert any("unclaimed table" in u for u in saved_ho["unrepresentable"])
    assert any("independent mailbox followers dropped on OLD" in u for u in saved_ho["unrepresentable"])
    assert sum("Alert subjects (" in u for u in saved_ho["unrepresentable"]) == 1
    assert any(
        re.search(r"Alert subjects \(2 across 2 drive\(s\): ask-1=1, ask-2=1\) excluded from OLD [0-9a-f]{12}; source retained for manual review \(no resend\)", u)
        for u in saved_ho["unrepresentable"]
    )
    with closing((ro := Log(dest, readonly=True)).db):
        st_ret = ro.replay()
        assert st_ret["cci:ccu"].cursor == 8 and st_ret["cci:context"].cursor == 7 and "cci:ccu-ask-1" not in st_ret.subjects and "hold:box" in st_ret.subjects
        assert st_ret["cci:trunk"].cursor == 0 and st_ret["cci:github"].cursor == 0
        assert ro.db.execute("select count(*) from subjects where kind = 'Alert'").fetchone()[0] == 0
        assert "ccu-ask-1-al1" not in st_ret.subjects and "ccu-ask-2-al2" not in st_ret.subjects
        assert "operator.tell" not in {k for (k,) in ro.db.execute("select kind from outbox").fetchall()}
        # In-flight Post/Undo are parked on OWNER with NO deadline so OLD never auto-publishes them!
        assert st_ret["post-inflight"].wait == OWNER and st_ret["undo-inflight"].wait == OWNER
    with closing((ro_src := log.DriveLog(src_copy, readonly=True)).db):
        assert ro_src.fenced()
        assert ro_src.load("ask-1")["ccu-ask-1-al1"] == s_a["ccu-ask-1-al1"] and ro_src.load("ask-2")["ccu-ask-2-al2"] == s_b["ccu-ask-2-al2"]
        assert ro_src.load("ask-1")["cci:trunk"].cursor == 530 and ro_src.load("ask-2")["cci:trunk"].cursor == 480
        assert ro_src.load("ask-1")["cci:github"].cursor == 210 and ro_src.load("ask-2")["cci:github"].cursor == 190
        assert ro_src.load("ask-1")["cci:context"].cursor == 4 and ro_src.load("ask-2")["cci:context"].cursor == 7
        assert ro_src.load("ask-1")["cci:ccu"].cursor == 8 and ro_src.load("ask-2")["cci:ccu"].cursor == 5

    # Seq-only record inside mail_source is explicitly reported as unavailable evidence in manual.
    seq_only_src = lambda drive, _since: {"drive": "ccu", "since": 5, "high_water": 8, "records": [{"seq": 6}, {"seq": 7, "to": ["lane-b@ccu"], "text": "x"}, {"seq": 8, "to": ["op-b@ccu"], "text": "y"}]} if drive == "ccu" else auth_src(drive, _since)
    pre_seq_only = log.carry_back_preflight(src, handoff=empty_ho, config_path=ok_cfg, mail_source=seq_only_src)
    assert pre_seq_only.ok and any("incomplete authoritative source record for cci:ccu seq=6: missing recipients (to)" in m for m in pre_seq_only.manual)

    # 2. Prove EACH hard stop blocks independently without fencing source or creating destination:
    # (a) Write to source after copy (concurrent write between read and fence).
    src_mut = tmp_path / "hard-write-after-copy.db"
    shutil.copy2(src, src_mut)
    real_prove = log._prove_old_startup

    def mutate_mid_return(staged_tmp: Path, **kw: Any) -> None:
        real_prove(staged_tmp, **kw)
        with closing(sqlite3.connect(src_mut, isolation_level=None)) as wdb:
            wdb.execute("insert into events values(99, 'ask-1', 99.0, 'problem', 'p', '{}')")

    monkeypatch.setattr(log, "_prove_old_startup", mutate_mid_return)
    out_mut = tmp_path / "hard-write-out.db"
    with pytest.raises(StateError, match="changed after copy"):
        log.carry_back(src_mut, out_mut, lock_path=tmp_path / "lk-mut", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert not out_mut.exists()
    with closing((ro_mut := log.DriveLog(src_mut, readonly=True)).db):
        assert not ro_mut.fenced()
    monkeypatch.undo()

    # (b) Broken OLD [budget] config (missing ceilings.2) fails REAL OLD startup proof -> source writable, dest absent!
    src_bad_cfg = tmp_path / "hard-bad-budget.db"
    shutil.copy2(src, src_bad_cfg)
    out_bad_cfg = tmp_path / "hard-bad-budget-out.db"
    with pytest.raises(StateError, match="startup proof failed before activation"):
        log.carry_back(src_bad_cfg, out_bad_cfg, lock_path=tmp_path / "lk-bad-cfg", handoff=empty_ho, config_path=bad_cfg, mail_source=auth_src)
    assert not out_bad_cfg.exists()
    with closing((rw_bc := log.DriveLog(src_bad_cfg)).db):
        assert not rw_bc.fenced()

    # (c) Unexpected OLD would-starts (held run, duplicate repairs, paused-drive start) list EVERY WOULD START and refuse before fence!
    src_held = tmp_path / "hard-held-start.db"
    shutil.copy2(src, src_held)
    with closing((sh := log.DriveLog(src_held)).db):
        sa_h = sh.load("ask-1").put(Run(id="run-held-1", wait=Wait(deadline=now_ts + 9999.0), role="builder", about="ask-1", lane=META, held={"run": "run-held-1", "role": "builder", "about": "ask-1", "lane": META}))
        sh.persist("ask-1", sh.load("ask-1"), sa_h, {})
    out_held = tmp_path / "hard-held-out.db"
    with pytest.raises(StateError, match=r"WOULD START: run=run-held-1.*\[held\]"):
        log.carry_back(src_held, out_held, lock_path=tmp_path / "lk-held", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert not out_held.exists() and not log.DriveLog(src_held, readonly=True).fenced()

    # Fault reported once in each of two drives (1+1=2): retain BOTH reports, mark only newly combined count handled
    # on return before OLD proof and fencing, and list adjustment explicitly in printed return output (no joint repair).
    src_joint_def = tmp_path / "joint-defect-return.db"
    shutil.copy2(src, src_joint_def)
    with closing((sj := log.DriveLog(src_joint_def)).db):
        sa_j = replace(sj.load("ask-1"), defects=MappingProxyType({"effect.failed:publish": 1})).put(Defect(id="defect-1.0", wait=None, signatures=("effect.failed:publish",), tasked=0, ask=None))
        sb_j = replace(sj.load("ask-2"), defects=MappingProxyType({"effect.failed:publish": 1})).put(Defect(id="defect-2.0", wait=None, signatures=("effect.failed:publish",), tasked=0, ask=None))
        sj.persist("ask-1", sj.load("ask-1"), sa_j, {})
        sj.persist("ask-2", sj.load("ask-2"), sb_j, {})
    out_joint, ho_joint = tmp_path / "joint-defect-out.db", tmp_path / "joint-defect-ho.json"
    capsys.readouterr()
    log.carry_back(src_joint_def, out_joint, lock_path=tmp_path / "lk-joint", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src, report_path=ho_joint)
    printed_joint = capsys.readouterr().out
    saved_joint = json.loads(ho_joint.read_text())["formatted"]
    for out_txt in (printed_joint, saved_joint):
        assert "combined defect count marked handled on return: ask-1:defect-1.0 (signatures=effect.failed:publish, own=1, combined=2, tasked=0->2)" in out_txt
        assert "combined defect count marked handled on return: ask-2:defect-2.0 (signatures=effect.failed:publish, own=1, combined=2, tasked=0->2)" in out_txt
    with closing((ro_j := Log(out_joint, readonly=True)).db):
        st_j = ro_j.replay()
        assert st_j.defects["effect.failed:publish"] == 2
        assert st_j["defect-1.0"].tasked == 2 and st_j["defect-2.0"].tasked == 2
    with closing((ro_jsrc := log.DriveLog(src_joint_def, readonly=True)).db):
        assert ro_jsrc.load("ask-1")["defect-1.0"].tasked == 0 and ro_jsrc.load("ask-2")["defect-2.0"].tasked == 0

    # Genuine pending repair from ONE drive (count=2 on ask-1 alone) is NOT suppressed and still refuses before fence!
    src_rep = tmp_path / "hard-dup-repair.db"
    shutil.copy2(src, src_rep)
    with closing((sr := log.DriveLog(src_rep)).db):
        sa_r = replace(sr.load("ask-1"), defects=MappingProxyType({"effect.failed:publish": 2})).put(Defect(id="defect-1.0", wait=None, signatures=("effect.failed:publish",), tasked=0, ask=None))
        sb_r = replace(sr.load("ask-2"), defects=MappingProxyType({"effect.failed:publish": 1})).put(Defect(id="defect-2.0", wait=None, signatures=("effect.failed:publish",), tasked=0, ask=None))
        sr.persist("ask-1", sr.load("ask-1"), sa_r, {})
        sr.persist("ask-2", sr.load("ask-2"), sb_r, {})
    out_rep = tmp_path / "hard-dup-repair-out.db"
    with pytest.raises(StateError, match=r"WOULD START:.*defect-1\.0.*\[repair\]"):
        log.carry_back(src_rep, out_rep, lock_path=tmp_path / "lk-rep", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert not out_rep.exists() and not log.DriveLog(src_rep, readonly=True).fenced()

    src_paused_start = tmp_path / "hard-paused-start.db"
    shutil.copy2(src, src_paused_start)
    with closing((sp := log.DriveLog(src_paused_start)).db):
        s_paused = State(seq=10).put(
            Lane(id="lane-paused-work", wait=None, channel="Cs", paused="paused"),
            Ask(id="ask-paused", wait=OWNER, words="Paused synthetic drive", source="Cs/1", lane="lane-paused-work"),
            Task(id="task-paused-1", wait=OWNER, ask="ask-paused", lane="lane-paused-work", role="builder", brief="queued without open run", needs={"node": "work"}),
            Follower(id="cci:ccu", wait=None, attempt=1, cursor=8),
            Budget(id=BUDGET, wait=None, ceilings={"0": 410.0, "1": 290.0, "2": 170.0}, meta=0.0, zone="UTC", drive=230.0, scoped=True),
        )
        sp.persist("ask-paused", State(), s_paused, {}, full=True)
    out_paused = tmp_path / "hard-paused-out.db"
    with pytest.raises(StateError, match=r"WOULD START:.*role=builder lane=lane-paused-work about=task-paused-1 \[paused_drive,queued_schedule\]"):
        log.carry_back(src_paused_start, out_paused, lock_path=tmp_path / "lk-paused", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert not out_paused.exists() and not log.DriveLog(src_paused_start, readonly=True).fenced()

    # Queued news on a stopped-work drive (NOT paused) and OLD automatic card edit each refuse before fencing!
    src_stopped_news = tmp_path / "hard-stopped-news.db"
    shutil.copy2(src, src_stopped_news)
    with closing((sn := log.DriveLog(src_stopped_news)).db):
        s_news = State(seq=10).put(
            Lane(id="lane-stopped-news", wait=None, channel="Cn", pending=(42,)),
            Ask(id="ask-stopped-news", wait=None, words="Stopped synthetic drive", source="Cn/1", lane="lane-stopped-news", stopped="done"),
            Follower(id="cci:ccu", wait=None, attempt=1, cursor=8),
            Budget(id=BUDGET, wait=None, ceilings={"0": 410.0, "1": 290.0, "2": 170.0}, meta=0.0, zone="UTC", drive=230.0, scoped=True),
        )
        sn.persist("ask-stopped-news", State(), s_news, {}, full=True)
    out_news = tmp_path / "hard-stopped-news-out.db"
    with pytest.raises(StateError, match=r"WOULD START:.*role=owner lane=lane-stopped-news about=lane-stopped-news \[queued_news\]"):
        log.carry_back(src_stopped_news, out_news, lock_path=tmp_path / "lk-news", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert not out_news.exists() and not log.DriveLog(src_stopped_news, readonly=True).fenced()

    src_auto_card = tmp_path / "hard-auto-card.db"
    shutil.copy2(src, src_auto_card)
    with closing((sc := log.DriveLog(src_auto_card)).db):
        sa_c = sc.load("ask-1").put(
            Decision(id="dec-stale", wait=None, ask="ask-1", lane=META, doc={"title": "Stale", "blocks": []}, answer="Yes", answered_at=1.0),
            Post(id="post-stale", wait=None, about="dec-stale", channel="Cm", doc={"title": "Stale", "blocks": []}, at=1.0, ref="Cm/99"),
        )
        sc.persist("ask-1", sc.load("ask-1"), sa_c, {})
    out_card = tmp_path / "hard-auto-card-out.db"
    with pytest.raises(StateError, match=r"WOULD PUBLISH: post=post-stale about=dec-stale \[auto_card_edit\]"):
        log.carry_back(src_auto_card, out_card, lock_path=tmp_path / "lk-card", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert not out_card.exists() and not log.DriveLog(src_auto_card, readonly=True).fenced()

    # (d) Working remote box blocks independently without fencing source or creating destination.
    src_box = tmp_path / "hard-box.db"
    shutil.copy2(src, src_box)
    with closing((sb := log.DriveLog(src_box)).db):
        sa_b = sb.load("ask-1").put(Run(id="run-box-live", wait=Wait(deadline=999.0), role="builder", about="ask-1", lane=META, host="box-1", workspace="ws-live"))
        sb.persist("ask-1", sb.load("ask-1"), sa_b, {})
    out_box = tmp_path / "hard-box-out.db"
    with pytest.raises(StateError, match="working remote box"):
        log.carry_back(src_box, out_box, lock_path=tmp_path / "lk-box", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert not out_box.exists()
    with closing((ro_bx := log.DriveLog(src_box, readonly=True)).db):
        assert not ro_bx.fenced()

    # (e) Fence/publish interruption leaves source unfenced and recoverable (no stranded fence if os.replace fails).
    src_pub = tmp_path / "hard-pub.db"
    shutil.copy2(src, src_pub)
    real_replace = os.replace

    def fail_dest_replace(a: Any, b: Any) -> None:
        if Path(b).name == "hard-pub-out.db":
            raise OSError("simulated publish failure")
        real_replace(a, b)

    monkeypatch.setattr(os, "replace", fail_dest_replace)
    out_pub = tmp_path / "hard-pub-out.db"
    with pytest.raises(OSError, match="simulated publish failure"):
        log.carry_back(src_pub, out_pub, lock_path=tmp_path / "lk-pub", handoff=empty_ho, config_path=ok_cfg, mail_source=auth_src)
    assert not out_pub.exists()
    with closing((ro_pub := log.DriveLog(src_pub, readonly=True)).db):
        assert not ro_pub.fenced()
    monkeypatch.undo()

    # Clean store with exact shared skew handoff INCLUDING operator target has 0 manual items (and duplicate operator is reported).
    clean = tmp_path / "clean-shared-op.db"
    st_c = log.DriveLog(clean)
    st_c.persist("ask-1", State(), State(seq=10).put(Lane(id=META, wait=None, channel="Cm"), Ask(id="ask-1", wait=OWNER, words="a", source="Cm/1", lane=META, operator="op-a"), Follower(id="cci:ccu", wait=None, attempt=1, cursor=8), b_a), {}, full=True)
    st_c.persist("ask-2", State(), State(seq=10).put(Lane(id="lane-b", wait=None, channel="Cb"), Ask(id="ask-2", wait=OWNER, words="b", source="Cb/1", lane="lane-b", operator="op-b"), Follower(id="cci:ccu", wait=None, attempt=1, cursor=5), b_b), {}, full=True)
    st_c.db.close()
    good_cfg = tmp_path / "good-old.toml"
    good_cfg.write_text('owner = "U1"\n[budget]\nmeta = 0.25\nmeta_base = 65.0\nzone = "UTC"\ndrive = 230.0\n[budget.ceilings]\n0 = 410.0\n1 = 290.0\n2 = 170.0\nask-1 = 420.0\nask-2 = 150.0\n')
    good_entries = [
        {"seq": 6, "drive": "ask-2", "target": "lane-b", "mailbox": "cci:ccu", "to": ["lane-b@ccu"], "text": "note 6"},
        {"seq": 7, "drive": "ask-2", "target": "lane-b", "mailbox": "cci:ccu", "to": ["lane-b@ccu", "operator@ccu"], "text": "note 7"},
        {"seq": 7, "drive": "operator", "target": "operator", "mailbox": "cci:ccu", "to": ["lane-b@ccu", "operator@ccu"], "text": "note 7"},
        {"seq": 8, "drive": "ask-2", "target": "op-b", "mailbox": "cci:ccu", "to": ["op-b@ccu"], "text": "note 8"},
    ]
    good_ho = tmp_path / "good-ho.json"
    good_ho.write_text(json.dumps({
        "mailbox": "cci:ccu", "cursor": 8, "cursors": {"ask-1": 8, "ask-2": 5},
        "since": 5, "through": 8, "covered_seqs": [6, 7, 8], "entries": good_entries,
    }))
    pre_clean = log.carry_back_preflight(clean, handoff=good_ho, config_path=good_cfg, mail_source=auth_src)
    assert pre_clean.ok and not pre_clean.manual
    dup_ho = tmp_path / "dup-op-ho.json"
    dup_ho.write_text(json.dumps({
        "mailbox": "cci:ccu", "cursor": 8, "cursors": {"ask-1": 8, "ask-2": 5},
        "since": 5, "through": 8, "covered_seqs": [6, 7, 8], "entries": [*good_entries, good_entries[2]],
    }))
    assert any("duplicate handoff entry (7, operator, operator)" in m for m in log.carry_back_preflight(clean, handoff=dup_ho, config_path=good_cfg, mail_source=auth_src).manual)
    out_clean = tmp_path / "clean-out.db"
    log.carry_back(clean, out_clean, lock_path=tmp_path / "lk-clean", handoff=good_ho, config_path=good_cfg, mail_source=auth_src)
    assert out_clean.is_file()


def test_carry_back_allows_finished_kept_boxes_and_exact_proven_live_follow_only(tmp_path: Path) -> None:
    cfg = tmp_path / "old-ret.toml"
    cfg.write_text(
        'owner = "U1"\n[budget]\nmeta = 0.0\nzone = "UTC"\ndrive = 200.0\n[budget.ceilings]\n0 = 400.0\n1 = 200.0\n2 = 100.0\n'
    )
    bud = Budget(
        id=BUDGET,
        wait=None,
        ceilings={"0": 400.0, "1": 200.0, "2": 100.0},
        meta=0.0,
        zone="UTC",
        drive=200.0,
        scoped=True,
    )

    def make_db(
        name: str,
        drive_id: str,
        extra: Sequence[Subject],
        *,
        outbox: Sequence[tuple[str, str, str, dict[str, Any]]] = (),
    ) -> Path:
        p = tmp_path / f"{name}.db"
        st = log.DriveLog(p)
        base = State(seq=10).put(
            Lane(id="lane-a", wait=None, channel="Ca", asks=frozenset({drive_id})),
            Ask(id=drive_id, wait=OWNER, words="drive", source="Ca/1", lane="lane-a"),
            bud,
            *extra,
        )
        st.persist(drive_id, State(), base, {}, full=True)
        for dr, oid, kind, data in outbox:
            st.db.execute("insert into outbox values (?, ?, ?, ?)", (dr, oid, kind, json.dumps(data)))
        st.db.commit()
        st.db.close()
        return p

    # 1. Positive: finished pi_kept (ok + failed) and finished pi/stopped with session & no stream pass & retain released=False.
    kept_ok = Run(
        id="run-kept-1", wait=None, role="builder", about="task-1", lane="lane-a",
        host="box-1", workspace="ws-kept-1", session="sess-1", driver="pi",
        stream=str(tmp_path / "k1.jsonl"), finished=100.0, outcome="ok", released=False,
    )
    kept_fail = Run(
        id="run-kept-2", wait=None, role="builder", about="task-2", lane="lane-a",
        host="box-1", workspace="ws-kept-2", session="sess-2", driver="pi",
        stream=str(tmp_path / "k2.jsonl"), finished=101.0, outcome="failed", released=False,
    )
    kept_stopped_nostream = Run(
        id="run-kept-3", wait=None, role="builder", about="task-3", lane="lane-a",
        host="box-1", workspace="ws-kept-3", session="sess-3", driver="pi",
        stream=None, finished=102.0, outcome="stopped", released=False,
    )
    p_kept = make_db("kept-ok", "ask-1", [kept_ok, kept_fail, kept_stopped_nostream])
    pre_kept = log.carry_back_preflight(p_kept, config_path=cfg)
    assert pre_kept.ok and pre_kept.blockers == ()
    out_kept = tmp_path / "kept-ok-out.db"
    log.carry_back(p_kept, out_kept, lock_path=tmp_path / "lk-kept", config_path=cfg)
    with closing((leg := Log(out_kept, readonly=True)).db):
        loaded, _, _, _ = log.load_state(leg.db)
        assert loaded is not None
        for rid in ("run-kept-1", "run-kept-2", "run-kept-3"):
            assert loaded[rid].released is False

    # 2. Near-misses on finished released=False: lost retry, missing session, stopped with stream, stopped no session,
    #    pending Release, and active workspace holder MUST ALL STILL BLOCK.
    for tag, extra, pat in (
        (
            "lost-retry",
            [Run(id="run-nm-1", wait=None, role="builder", about="t1", lane="lane-a", host="box-1", workspace="ws-nm-1", session="s1", driver="pi", finished=100.0, outcome="lost", released=False)],
            "unreleased remote box ws-nm-1",
        ),
        (
            "ok-no-session",
            [Run(id="run-nm-2", wait=None, role="builder", about="t2", lane="lane-a", host="box-1", workspace="ws-nm-2", session=None, driver="pi", finished=100.0, outcome="ok", released=False)],
            "unreleased remote box ws-nm-2",
        ),
        (
            "stopped-with-stream",
            [Run(id="run-nm-3", wait=None, role="builder", about="t3", lane="lane-a", host="box-1", workspace="ws-nm-3", session="s3", driver="pi", stream=str(tmp_path / "s3.jsonl"), finished=100.0, outcome="stopped", released=False)],
            "unreleased remote box ws-nm-3",
        ),
        (
            "stopped-no-session",
            [Run(id="run-nm-4", wait=None, role="builder", about="t4", lane="lane-a", host="box-1", workspace="ws-nm-4", session=None, driver="pi", stream=None, finished=100.0, outcome="stopped", released=False)],
            "unreleased remote box ws-nm-4",
        ),
        (
            "pending-release",
            [
                kept_ok,
                Release(id="release-run-kept-1", wait=Wait(deadline=999.0), stream=str(tmp_path / "k1.jsonl")),
            ],
            "box release\\(s\\) in flight",
        ),
        (
            "active-holder",
            [
                kept_ok,
                Run(id="run-holder", wait=Wait(deadline=999.0), role="builder", about="task-1", lane="lane-a", host="box-1", workspace="ws-kept-1"),
            ],
            "unreleased remote box ws-kept-1",
        ),
    ):
        p_nm = make_db(f"nm-{tag}", "ask-1", extra)
        rep_nm = log.carry_back_preflight(p_nm, config_path=cfg)
        assert not rep_nm.ok and any(re.search(pat, b) for b in rep_nm.blockers), (tag, rep_nm.blockers)

    # 3. Exact ask-835074:run-866403 proven live local follow with warned=True: allowed + OLD startup proof passes.
    dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_proc.wait(timeout=10)
    dead_pid = dead_proc.pid

    live_stream = tmp_path / "job-live.jsonl"
    live_gate = live_stream.with_suffix(".pid")
    live_proc = subprocess.Popen(["sh", "-c", "sleep 60", str(live_gate)], start_new_session=True)
    reuse_proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        live_stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        live_gate.write_text(f"{live_proc.pid}\n")
        job_task = Task(
            id="task-job-1", wait=until("run-866403"), ask="ask-835074", lane="lane-a",
            role="job", brief="follow job", needs={"host": "local"},
        )
        live_job = Run(
            id="run-866403", wait=Wait(deadline=time.time() + 600.0), role="job", about="task-job-1",
            lane="lane-a", host="local", stream=str(live_stream), pid=live_proc.pid, warned=True,
        )
        p_ok_job = make_db(
            "job-live-ok",
            "ask-835074",
            [job_task, live_job],
            outbox=[("ask-835074", "10.0", "run.follow", {"run": "run-866403", "stream": str(live_stream), "offset": 0})],
        )
        pre_job = log.carry_back_preflight(p_ok_job, config_path=cfg)
        assert pre_job.ok and pre_job.blockers == ()
        assert any("live local follow-only job ask-835074:run-866403 (warned=True)" in m for m in pre_job.manual)
        assert not any("pending outbox action" in m for m in pre_job.manual)
        out_job = tmp_path / "job-live-out.db"
        log.carry_back(p_ok_job, out_job, lock_path=tmp_path / "lk-job", config_path=cfg)
        with closing((leg_j := Log(out_job, readonly=True)).db):
            st_j, _, _, _ = log.load_state(leg_j.db)
            assert st_j is not None and st_j["run-866403"].open and st_j["run-866403"].warned is True

        # 4. Near-misses on live follow: warned=False, wrong drive, wrong run, wrong role, unknown/reused liveness -> BLOCK.
        p_unwarned = make_db("job-unwarned", "ask-835074", [job_task, replace(live_job, warned=False)])
        rep_unw = log.carry_back_preflight(p_unwarned, config_path=cfg)
        assert not rep_unw.ok and any("live: pid" in b for b in rep_unw.blockers)

        p_wrong_dr = make_db("job-wrong-dr", "ask-other", [replace(job_task, ask="ask-other"), live_job])
        assert not log.carry_back_preflight(p_wrong_dr, config_path=cfg).ok

        p_wrong_run = make_db(
            "job-wrong-run",
            "ask-835074",
            [replace(job_task, wait=until("run-866404")), replace(live_job, id="run-866404")],
        )
        assert not log.carry_back_preflight(p_wrong_run, config_path=cfg).ok

        p_wrong_role = make_db("job-wrong-role", "ask-835074", [job_task, replace(live_job, role="owner")])
        assert not log.carry_back_preflight(p_wrong_role, config_path=cfg).ok

        p_unk = make_db("job-unk", "ask-835074", [job_task, replace(live_job, stream=str(tmp_path / "missing.jsonl"))])
        rep_unk = log.carry_back_preflight(p_unk, config_path=cfg)
        assert not rep_unk.ok and any("unknown liveness" in b for b in rep_unk.blockers)

        reuse_stream = tmp_path / "job-reused.jsonl"
        reuse_stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        reuse_stream.with_suffix(".pid").write_text(f"{reuse_proc.pid}\n")
        p_reused = make_db(
            "job-reused", "ask-835074", [job_task, replace(live_job, stream=str(reuse_stream), pid=reuse_proc.pid)]
        )
        rep_reused = log.carry_back_preflight(p_reused, config_path=cfg)
        assert not rep_reused.ok and any("reused: reused PID" in b for b in rep_reused.blockers)

        # Dead ask-835074:run-866403 follows ordinary dead_local path (NOT live follow-only).
        dead_stream = tmp_path / "job-dead.jsonl"
        dead_stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        dead_stream.with_suffix(".pid").write_text(f"{dead_pid}\n")
        p_dead = make_db(
            "job-dead", "ask-835074", [job_task, replace(live_job, stream=str(dead_stream), pid=dead_pid)]
        )
        rep_dead = log.carry_back_preflight(p_dead, config_path=cfg)
        assert rep_dead.ok and any(r["run"] == "run-866403" for r in rep_dead.dead_local_runs)
        assert not any("live local follow-only job" in m for m in rep_dead.manual)
    finally:
        live_proc.terminate()
        live_proc.wait(timeout=10)
        reuse_proc.terminate()
        reuse_proc.wait(timeout=10)

