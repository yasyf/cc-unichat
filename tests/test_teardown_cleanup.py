from __future__ import annotations

import asyncio
import errno
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from cc_unichat import changes, hosts, log, reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import CURSOR, META, CursorCloud
from cc_unichat.log import Log
from cc_unichat.model import Effect, Release, Run, State, Task, Wait
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_cursor import configure
from tests.test_run import fakes, wrap_cc_remote

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("quiet_meta")]
_ = fakes


async def settle(daemon: Daemon) -> None:
    while pending := [task for task in daemon.running if not task.done()]:
        await asyncio.gather(*pending)


async def close_daemon(daemon: Daemon) -> None:
    if daemon.timer:
        daemon.timer.cancel()
    for t in list(daemon.running):
        t.cancel()
    if daemon.running:
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
    daemon.log.db.close()


def strip_candidate_schema(events: Log) -> None:
    saved_schema = json.loads(events.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved_schema["Release"].pop("seq", None)
    saved_schema["Release"].pop("workspace", None)
    saved_schema["Run"].pop("handed", None)
    saved_schema["Run"].pop("released_seq", None)
    events.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema, sort_keys=True),))
    for sid, kind, raw_json in events.db.execute("select id, kind, data from subjects").fetchall():
        data = json.loads(raw_json)
        if kind == "Release":
            data.pop("seq", None)
            data.pop("workspace", None)
            events.db.execute("update subjects set data = ? where id = ?", (json.dumps(data), sid))
        elif kind == "Run":
            data.pop("handed", None)
            data.pop("released_seq", None)
            events.db.execute("update subjects set data = ? where id = ?", (json.dumps(data), sid))


def write_box_head(path: Path, host: str, ws: str, step: str = "ccu-step-0") -> Path:
    path.write_text(json.dumps({"type": "ccu.start", "host": host, "workspace": ws, "step": step}) + "\n")
    return path


def noop_execs(**overrides: Any) -> dict[str, Any]:
    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return None

    names = (
        "judge react publish title rewrite run.start run.follow run.stop run.check host.release operator.tell".split()
    )
    return dict.fromkeys(names, noop) | overrides


async def test_legacy_seq0_shared_releases_and_saved_late_start_pairs_destroy_once_and_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "legacy-pairs.db"
    events = Log(db_path)
    st, _ = events.append(State(), 1.0, "budget.configured", BUDGET, DEFAULT)
    st, _ = events.append(st, 2.0, "owner.said", "C1/1.0", {"text": "upgrade pairs", "channel": "C1"})
    st, _ = events.append(st, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})

    # 1. Legacy seq=0 shared Releases (different streams, both Run.workspace="w-shared").
    s_sh1 = write_box_head(tmp_path / "sh1.jsonl", "m-1", "w-shared", "s-1")
    s_sh2 = write_box_head(tmp_path / "sh2.jsonl", "m-1", "w-shared", "s-2")
    r_sh1 = Run(
        id="run-10",
        wait=None,
        role="builder",
        about="task-10",
        lane="lane-a",
        host="m-1",
        workspace="w-shared",
        stream=str(s_sh1),
        outcome="ok",
        finished=10.0,
    )
    r_sh2 = Run(
        id="run-11",
        wait=None,
        role="builder",
        about="task-11",
        lane="lane-a",
        host="m-1",
        workspace="w-shared",
        stream=str(s_sh2),
        outcome="ok",
        finished=11.0,
    )
    rel_sh1 = Release(id="release-run-10", wait=Wait(deadline=200.0), stream=str(s_sh1), tries=0)
    rel_sh2 = Release(id="release-run-11", wait=Wait(deadline=200.0), stream=str(s_sh2), tries=0)

    # 2. Saved late-start pair WITHOUT attach or Run.workspace (same valid workspace "w-late").
    s_lt1 = write_box_head(tmp_path / "lt1.jsonl", "m-2", "w-late", "s-3")
    s_lt2 = write_box_head(tmp_path / "lt2.jsonl", "m-2", "w-late", "s-4")
    r_lt1 = Run(
        id="run-12",
        wait=None,
        role="builder",
        about="task-12",
        lane="lane-a",
        host="m-2",
        workspace=None,
        stream=str(s_lt1),
        outcome="stopped",
        finished=12.0,
    )
    r_lt2 = Run(
        id="run-13",
        wait=None,
        role="builder",
        about="task-13",
        lane="lane-a",
        host="m-2",
        workspace=None,
        stream=str(s_lt2),
        outcome="stopped",
        finished=13.0,
    )
    rel_lt1 = Release(id="release-run-12", wait=Wait(deadline=200.0), stream=str(s_lt1), tries=0)
    rel_lt2 = Release(id="release-run-13", wait=Wait(deadline=200.0), stream=str(s_lt2), tries=0)

    # 3. Uncertain/bad legacy claims (missing, empty, bad type, wrong host, wrong ws vs attach) MUST fail closed.
    s_missing = tmp_path / "missing.jsonl"
    s_empty = tmp_path / "empty.jsonl"
    s_empty.write_text("")
    s_bad_type = tmp_path / "badtype.jsonl"
    s_bad_type.write_text(json.dumps({"type": "other", "host": "m-3", "workspace": "w-bad", "step": "s-5"}) + "\n")
    s_wrong_host = write_box_head(tmp_path / "whost.jsonl", "m-9", "w-whost", "s-6")
    s_wrong_ws = write_box_head(tmp_path / "wws.jsonl", "m-3", "w-other", "s-7")

    bad_specs = [
        ("run-14", s_missing, "m-3", None),
        ("run-15", s_empty, "m-3", None),
        ("run-16", s_bad_type, "m-3", None),
        ("run-17", s_wrong_host, "m-3", None),
        ("run-18", s_wrong_ws, "m-3", ["cc-remote", "attach", "w-expected", "--config", "c.yaml"]),
    ]
    bad_subs: list[Any] = []
    outbox_rows: list[tuple[str, str, str]] = [
        ("10.0", "host.release", json.dumps({"release": rel_sh1.id, "stream": str(s_sh1)})),
        ("11.0", "host.release", json.dumps({"release": rel_sh2.id, "stream": str(s_sh2)})),
        ("12.0", "host.release", json.dumps({"release": rel_lt1.id, "stream": str(s_lt1)})),
        ("13.0", "host.release", json.dumps({"release": rel_lt2.id, "stream": str(s_lt2)})),
    ]
    for idx, (rid, sp, h, att) in enumerate(bad_specs, start=14):
        bad_subs.append(
            Run(
                id=rid,
                wait=None,
                role="builder",
                about=f"task-{idx}",
                lane="lane-a",
                host=h,
                attach=att,
                stream=str(sp),
                outcome="stopped",
                finished=float(idx),
            )
        )
        bad_subs.append(Release(id=f"release-{rid}", wait=Wait(deadline=200.0), stream=str(sp), tries=0))
        outbox_rows.append((f"{idx}.0", "host.release", json.dumps({"release": f"release-{rid}", "stream": str(sp)})))

    # 4. Legacy Cursor shared seq=0 releases sharing bc-shared-c.
    s_c1 = tmp_path / "c1.jsonl"
    s_c2 = tmp_path / "c2.jsonl"
    for sp in (s_c1, s_c2):
        sp.write_text(
            json.dumps(
                {"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-shared-c", "agent_id": "bc-shared-c"}
            )
            + "\n"
        )
    r_c1 = Run(
        id="run-19",
        wait=None,
        role="implement",
        about="task-19",
        lane="lane-a",
        host=f"{CURSOR}:bc-shared-c",
        stream=str(s_c1),
        outcome="ok",
        finished=19.0,
    )
    r_c2 = Run(
        id="run-20",
        wait=None,
        role="implement",
        about="task-20",
        lane="lane-a",
        host=f"{CURSOR}:bc-shared-c",
        stream=str(s_c2),
        outcome="ok",
        finished=20.0,
    )
    rel_c1 = Release(id="release-run-19", wait=Wait(deadline=200.0), stream=str(s_c1), tries=0)
    rel_c2 = Release(id="release-run-20", wait=Wait(deadline=200.0), stream=str(s_c2), tries=0)
    outbox_rows.extend(
        [
            ("19.0", "host.release", json.dumps({"release": rel_c1.id, "stream": str(s_c1)})),
            ("20.0", "host.release", json.dumps({"release": rel_c2.id, "stream": str(s_c2)})),
        ]
    )

    seeded = st.put(
        r_sh1, r_sh2, rel_sh1, rel_sh2, r_lt1, r_lt2, rel_lt1, rel_lt2, r_c1, r_c2, rel_c1, rel_c2, *bad_subs
    )
    events.db.execute("begin immediate")
    with events.db:
        events.persist(st, seeded, {})
        events.db.execute("delete from outbox")
        events.db.executemany("insert into outbox values(?,?,?)", outbox_rows)
    strip_candidate_schema(events)
    events.db.close()

    # Load upgraded state WITHOUT rebuild (log.reduce must never be invoked).
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        upgraded = Log(db_path)
        loaded = upgraded.replay()
        for rid in (
            "release-run-10",
            "release-run-11",
            "release-run-12",
            "release-run-13",
            "release-run-19",
            "release-run-20",
        ):
            assert loaded[rid].open and loaded[rid].workspace is None and loaded[rid].seq == 0
        upgraded.db.close()

    destroyed: list[str] = []
    archived: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        await asyncio.sleep(0.01)
        destroyed.append(argv[2])
        return b""

    class FakeCursor:
        async def archive(self, aid: str) -> None:
            await asyncio.sleep(0.01)
            archived.append(aid)

    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "cursor_client", lambda: FakeCursor())

    clock = [100.0]
    d = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: clock[0])
    try:
        d.resume()
        await settle(d)

        # Each owned workspace / Cursor agent destroyed/archived EXACTLY ONCE!
        assert sorted(destroyed) == ["w-late", "w-shared"]
        assert archived == ["bc-shared-c"]
        for rid in (
            "release-run-10",
            "release-run-11",
            "release-run-12",
            "release-run-13",
            "release-run-19",
            "release-run-20",
        ):
            assert rid not in d.state.subjects
        for run_id in ("run-10", "run-11", "run-12", "run-13", "run-19", "run-20"):
            assert d.state[run_id].released is True

        # Every bad/uncertain legacy release stayed OPEN, never destroyed anything, and alerts ONCE at RELEASE_TRIES.
        bad_rel_ids = [f"release-run-{i}" for i in range(14, 19)]
        for brid in bad_rel_ids:
            assert d.state[brid].open
        for attempt in range(reduce.RELEASE_TRIES + 2):
            clock[0] = max(d.state[brid].wait.deadline for brid in bad_rel_ids)
            d.drain()
            await settle(d)
            if attempt + 1 < reduce.RELEASE_TRIES:
                assert d.state.defects.get("host.unreleased", 0) == 0
            else:
                assert d.state.defects["host.unreleased"] == len(bad_rel_ids)
        assert sorted(destroyed) == ["w-late", "w-shared"]
        for brid in bad_rel_ids:
            assert d.state[brid].open
    finally:
        await close_daemon(d)


async def test_saved_old_sibling_pairs_across_restart_never_release_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "late-pair-restart.db"
    events = Log(db_path)
    st, _ = events.append(State(), 1.0, "budget.configured", BUDGET, DEFAULT)
    s1 = write_box_head(tmp_path / "p1.jsonl", "m-1", "w-pair", "s-1")
    s2 = write_box_head(tmp_path / "p2.jsonl", "m-1", "w-pair", "s-2")
    r1 = Run(
        id="run-10",
        wait=None,
        role="builder",
        about="task-10",
        lane="lane-a",
        host="m-1",
        stream=str(s1),
        outcome="stopped",
        finished=10.0,
    )
    r2 = Run(
        id="run-11",
        wait=None,
        role="builder",
        about="task-11",
        lane="lane-a",
        host="m-1",
        stream=str(s2),
        outcome="stopped",
        finished=11.0,
    )
    rel1 = Release(id="release-run-10", wait=Wait(deadline=200.0), stream=str(s1), tries=0)
    rel2 = Release(id="release-run-11", wait=Wait(deadline=200.0), stream=str(s2), tries=0)

    # Also test a legacy Cursor old-sibling pair (without host on Run) across restart.
    sc1 = tmp_path / "cp1.jsonl"
    sc2 = tmp_path / "cp2.jsonl"
    for sp in (sc1, sc2):
        sp.write_text(
            json.dumps({"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-pair", "agent_id": "bc-pair"})
            + "\n"
        )
    rc1 = Run(
        id="run-12", wait=None, role="implement", about="task-12", lane="lane-a", stream=str(sc1), outcome="stopped"
    )
    rc2 = Run(
        id="run-13", wait=None, role="implement", about="task-13", lane="lane-a", stream=str(sc2), outcome="stopped"
    )
    relc1 = Release(id="release-run-12", wait=Wait(deadline=200.0), stream=str(sc1), tries=0)
    relc2 = Release(id="release-run-13", wait=Wait(deadline=200.0), stream=str(sc2), tries=0)

    events.db.execute("begin immediate")
    with events.db:
        events.persist(st, st.put(r1, r2, rel1, rel2, rc1, rc2, relc1, relc2), {})
        events.db.execute("delete from outbox")
        events.db.executemany(
            "insert into outbox values(?,?,?)",
            [
                ("10.0", "host.release", json.dumps({"release": rel1.id, "stream": str(s1)})),
                ("12.0", "host.release", json.dumps({"release": relc1.id, "stream": str(sc1)})),
            ],
        )
    strip_candidate_schema(events)
    events.db.close()

    destroyed: list[str] = []
    archived: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroyed.append(argv[2])
        return b""

    class FakeCursor:
        async def archive(self, aid: str) -> None:
            archived.append(aid)

    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "cursor_client", lambda: FakeCursor())

    # First boot: only rel1 and relc1 execute and destroy/archive once.
    d1 = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: 100.0)
    try:
        d1.resume()
        await settle(d1)
        assert destroyed == ["w-pair"]
        assert archived == ["bc-pair"]
        assert "release-run-10" not in d1.state.subjects and d1.state["release-run-11"].open
        assert "release-run-12" not in d1.state.subjects and d1.state["release-run-13"].open
    finally:
        await close_daemon(d1)

    # Second boot (without rebuild!): rel2 and relc2 deadlines fire -> MUST NOT destroy/archive a second time.
    d2 = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: 200.0)
    try:
        d2.started()
        d2.drain()
        await settle(d2)
        assert destroyed == ["w-pair"]
        assert archived == ["bc-pair"]
        assert "release-run-11" not in d2.state.subjects and d2.state["run-11"].released is True
        assert "release-run-13" not in d2.state.subjects and d2.state["run-13"].released is True

        # A brand-new post-upgrade follow-up run on bc-pair (with workspace set on Release) still archives once.
        sc3 = tmp_path / "cp3.jsonl"
        sc3.write_text(
            json.dumps({"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:bc-pair", "agent_id": "bc-pair"})
            + "\n"
        )
        t_new = Task(id="task-30", wait=None, ask="ask-2", lane="lane-a", brief="followup", role="implement")
        r_new = Run(
            id="run-30",
            wait=Wait(deadline=999.0),
            role="implement",
            about="task-30",
            lane="lane-a",
            host=f"{CURSOR}:bc-pair",
            stream=str(sc3),
        )
        d2.state = d2.state.put(t_new, r_new)
        d2.submit("run.ended", "run-30", {"outcome": "ok"})
        await settle(d2)
        assert archived == ["bc-pair", "bc-pair"]
        assert d2.state["run-30"].released is True
    finally:
        await close_daemon(d2)


async def test_main_saved_released_false_on_closed_task_after_second_remote_loss_retains_both_workspaces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "main-second-loss.db"
    events = Log(db_path)
    st, _ = events.append(State(), 1.0, "budget.configured", BUDGET, DEFAULT)
    st, _ = events.append(st, 2.0, "owner.said", "C1/1.0", {"text": "two remote losses", "channel": "C1"})
    st, _ = events.append(st, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})

    # 1. Closed task T1 after second remote loss on main: BOTH R1 (w-1) and R2 (w-2) have released=False, NO Release!
    s1 = write_box_head(tmp_path / "r1.jsonl", "m-1", "w-1", "s-1")
    s2 = write_box_head(tmp_path / "r2.jsonl", "m-2", "w-2", "s-2")
    t1 = Task(id="task-10", wait=None, ask="ask-2", lane="lane-a", brief="second loss", role="builder", outcome="lost")
    r1 = Run(
        id="run-10",
        wait=None,
        role="builder",
        about="task-10",
        lane="lane-a",
        host="m-1",
        workspace="w-1",
        stream=str(s1),
        outcome="lost",
        finished=10.0,
        released=False,
    )
    r2 = Run(
        id="run-11",
        wait=None,
        role="builder",
        about="task-10",
        lane="lane-a",
        host="m-2",
        workspace="w-2",
        stream=str(s2),
        outcome="lost",
        finished=11.0,
        released=False,
    )

    # 2. Closed task T2 where R3 (w-same) and R4 (w-same) BOTH have released=False -> must coalesce to ONE destroy!
    s3 = write_box_head(tmp_path / "r3.jsonl", "m-3", "w-same", "s-3")
    s4 = write_box_head(tmp_path / "r4.jsonl", "m-3", "w-same", "s-4")
    t2 = Task(id="task-20", wait=None, ask="ask-2", lane="lane-a", brief="same ws loss", role="builder", outcome="lost")
    r3 = Run(
        id="run-20",
        wait=None,
        role="builder",
        about="task-20",
        lane="lane-a",
        host="m-3",
        workspace="w-same",
        stream=str(s3),
        outcome="lost",
        finished=20.0,
        released=False,
    )
    r4 = Run(
        id="run-21",
        wait=None,
        role="builder",
        about="task-20",
        lane="lane-a",
        host="m-3",
        workspace="w-same",
        stream=str(s4),
        outcome="lost",
        finished=21.0,
        released=False,
    )

    # 3. Closed task T3 where R5 lost w-done (released=False), R6 reused w-done and ALREADY released it (released=True).
    s5 = write_box_head(tmp_path / "r5.jsonl", "m-4", "w-done", "s-5")
    s6 = write_box_head(tmp_path / "r6.jsonl", "m-4", "w-done", "s-6")
    t3 = Task(id="task-30", wait=None, ask="ask-2", lane="lane-a", brief="already done", role="builder", outcome="ok")
    r5 = Run(
        id="run-30",
        wait=None,
        role="builder",
        about="task-30",
        lane="lane-a",
        host="m-4",
        workspace="w-done",
        stream=str(s5),
        outcome="lost",
        finished=30.0,
        released=False,
    )
    r6 = Run(
        id="run-31",
        wait=None,
        role="builder",
        about="task-30",
        lane="lane-a",
        host="m-4",
        workspace="w-done",
        stream=str(s6),
        outcome="ok",
        finished=31.0,
        released=True,
    )

    # 4. Closed task T4 with w-busy (released=False) currently OWNED by live run R8 on open task T5 -> MUST NOT destroy!
    s7 = write_box_head(tmp_path / "r7.jsonl", "m-5", "w-busy", "s-7")
    s8 = write_box_head(tmp_path / "r8.jsonl", "m-5", "w-busy", "s-8")
    t4 = Task(
        id="task-40", wait=None, ask="ask-2", lane="lane-a", brief="closed shared", role="builder", outcome="lost"
    )
    r7 = Run(
        id="run-40",
        wait=None,
        role="builder",
        about="task-40",
        lane="lane-a",
        host="m-5",
        workspace="w-busy",
        stream=str(s7),
        outcome="lost",
        finished=40.0,
        released=False,
    )
    t5 = Task(
        id="task-41",
        wait=Wait(until=frozenset({"run-41"})),
        ask="ask-2",
        lane="lane-a",
        brief="live owner",
        role="builder",
    )
    r8 = Run(
        id="run-41",
        wait=Wait(deadline=9999.0),
        role="builder",
        about="task-41",
        lane="lane-a",
        host="m-5",
        workspace="w-busy",
        stream=str(s8),
    )

    seeded = st.put(t1, r1, r2, t2, r3, r4, t3, r5, r6, t4, r7, t5, r8)
    events.db.execute("begin immediate")
    with events.db:
        events.persist(st, seeded, {})
        events.db.execute("delete from outbox")
    strip_candidate_schema(events)
    events.db.close()

    # Load WITHOUT rebuild.
    with monkeypatch.context() as mp:
        mp.setattr(log, "reduce", lambda *a: (_ for _ in ()).throw(AssertionError("must not refold")))
        upgraded = Log(db_path)
        loaded = upgraded.replay()
        assert loaded["run-10"].released is False and loaded["run-11"].released is False
        assert not list(loaded.of(Release))
        upgraded.db.close()

    destroyed: list[str] = []
    fail_w1 = [True]

    async def fake_output(*argv: str) -> bytes:
        if argv[:2] == ("cc-remote", "status"):
            return json.dumps({"workspaces": [{"name": "w-1"}]}).encode()
        assert argv[:2] == ("cc-remote", "destroy")
        if argv[2] == "w-1" and fail_w1[0]:
            raise RuntimeError("transient network error")
        destroyed.append(argv[2])
        return b""

    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.setattr(run, "output", fake_output)

    # First boot: w-2 and w-same destroy immediately; w-1 fails and stays OPEN durably; w-done & w-busy NOT destroyed!
    clock = [100.0]
    d1 = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: clock[0])
    try:
        d1.started()
        d1.resume()
        await settle(d1)
        assert sorted(destroyed) == ["w-2", "w-same"]
        assert d1.state["release-run-10"].open and d1.state["release-run-10"].workspace == "w-1"
        assert "release-run-11" not in d1.state.subjects and d1.state["run-11"].released is True
        assert "release-run-20" not in d1.state.subjects and "release-run-21" not in d1.state.subjects
        assert "release-run-30" not in d1.state.subjects and "release-run-40" not in d1.state.subjects
    finally:
        await close_daemon(d1)

    # Second boot (restart without rebuild!): daemon.started() MUST NOT duplicate release-run-10; retries alert ONCE!
    d2 = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: clock[0])
    try:
        d2.started()
        d2.resume()
        await settle(d2)
        assert [rel.id for rel in d2.state.live(Release)] == ["release-run-10"]
        for n in range(reduce.RELEASE_TRIES + 1):
            clock[0] = d2.state["release-run-10"].wait.deadline
            d2.drain()
            await settle(d2)
            assert d2.state.defects.get("host.unreleased", 0) == (1 if n + 1 >= reduce.RELEASE_TRIES else 0)
        # Durable Release stays open even after RELEASE_TRIES and succeeds once provider recovers!
        assert d2.state["release-run-10"].open
        fail_w1[0] = False
        clock[0] = d2.state["release-run-10"].wait.deadline
        d2.drain()
        await settle(d2)
        assert sorted(destroyed) == ["w-1", "w-2", "w-same"]
        assert "release-run-10" not in d2.state.subjects and d2.state["run-10"].released is True
        # Now when live owner R8 on w-busy ends, w-busy releases cleanly once!
        d2.submit("run.ended", "run-41", {"outcome": "ok"})
        await settle(d2)
        assert sorted(destroyed) == ["w-1", "w-2", "w-busy", "w-same"]
    finally:
        await close_daemon(d2)


@pytest.mark.parametrize(
    "usage,expect_usage_event",
    [
        pytest.param({}, False, id="omitted-usage"),
        pytest.param({"dollars": 0.0, "tokens": {"opus/input": 0}}, False, id="zero-usage"),
        pytest.param({"dollars": 0.25, "tokens": {"opus/input": 100}}, True, id="paid-usage"),
    ],
)
async def test_closed_stopped_run_failed_fresh_start_releases_once_and_preserves_late_usage_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, usage: dict[str, Any], expect_usage_event: bool
) -> None:
    destroys: list[str] = []
    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroys.append(argv[2])
        return b""

    monkeypatch.setattr(run, "output", fake_output)
    stream_path = write_box_head(tmp_path / "r1.jsonl", "m-1", "w-1", "ccu-start-0")
    in_flight, release_start = asyncio.Event(), asyncio.Event()
    builder_runs: list[str] = []

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def gated_start(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        rid = effect.data["run"]
        builder_runs.append(rid)
        in_flight.set()
        await release_start.wait()
        return (
            "run.ended",
            rid,
            {
                "outcome": "unstarted",
                "result": "RuntimeError: ssh unreachable",
                "stream": str(stream_path),
                "workspace": "w-1",
                **usage,
            },
        )

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        return "run.ended", effect.data["run"], {"outcome": "stopped", "result": "stopped: superseded"}

    db_path = tmp_path / "late-usage.db"
    d = Daemon(
        Log(db_path),
        noop_execs(**{"judge": judge, "run.start": gated_start, "run.stop": stop_run, "host.release": run.release}),
        now=lambda: 1000.0,
    )
    try:
        d.submit("owner.said", "C1/1.0", {"text": "build it", "channel": "C1"})
        await settle(d)
        tid = f"task-{d.submit('task', 'ask-1', {'brief': 'build it', 'role': 'builder'}).seq}"
        await asyncio.wait_for(in_flight.wait(), 5.0)
        [rid] = builder_runs

        d.submit("task.stopped", tid, {"why": "superseded"})
        for _ in range(100):
            if not d.state[rid].open:
                break
            await asyncio.sleep(0.01)
        assert not d.state[rid].open and d.state[rid].outcome == "stopped" and destroys == []

        release_start.set()
        await settle(d)

        assert destroys == ["w-1"]
        assert f"release-{rid}" not in d.state.subjects
        got = d.state[rid]
        assert not got.open and got.outcome == "stopped" and got.result == "stopped: superseded"
        assert got.stream == str(stream_path) and got.workspace is None
        usage_evs = [e for e in d.log.events() if e.kind == "run.usage"]
        if expect_usage_event:
            assert len(usage_evs) == 1 and got.dollars == pytest.approx(0.25) and got.tokens == {"opus/input": 100}
        else:
            assert usage_evs == [] and got.dollars == 0.0 and got.tokens == {}
    finally:
        await close_daemon(d)

    rebuilt = Log(db_path).replay(rebuild=True)
    assert not rebuilt[rid].open and rebuilt[rid].outcome == "stopped" and not list(rebuilt.of(Release))


async def test_enospc_headerless_claim_for_builder_and_separate_job_and_stopped_lane_alert_once(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wrap_cc_remote(fakes, "")
    real_write = Path.write_text

    def enospc_on_runs(self: Path, data: str, *args: Any, **kwargs: Any) -> int:
        if self.parent == run.HOME / "runs" and self.suffix == ".jsonl":
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write(self, data, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", enospc_on_runs)

    # 1. ENOSPC headerless claim produces stream="", workspace="w-1" for BOTH builder and separate start_job!
    d = Daemon(Log(tmp_path / "enospc.db"), noop_execs(**{"host.release": run.release}), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "build"})
        ask = next(a.id for a in d.state.live(Run) if a.role == "owner")
        d.submit("run.ended", ask, {"outcome": "ok"})
        d.submit("task", "ask-3", {"brief": "enospc builder", "role": "builder"})
        rid = next(r.id for r in d.state.live(Run) if r.role == "builder")
        eff = next(e for _, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == rid)
        out = await EXECUTORS["run.start"]("10.0", eff, d.state)
        assert out[0] == "run.ended" and out[2]["outcome"] == "unstarted"
        assert out[2]["stream"] == "" and out[2]["workspace"] == "w-1"
        d.submit(*out)
        await settle(d)
        assert (fakes / "cc-remote").read_text().splitlines().count("destroy w-1 --config c.yaml") == 1
        assert f"release-{rid}" not in d.state.subjects

        # Separate start_job path also hands off headerless box claim via durable Release (never inline destroy).
        (fakes / "cc-remote").write_text("")
        d.submit("task", "ask-3", {"brief": "enospc job", "role": "job", "needs": {"command": "echo hi"}})
        jrid = next(r.id for r in d.state.live(Run) if r.role == "job")
        jeff = next(e for _, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == jrid)
        jout = await EXECUTORS["run.start"]("11.0", jeff, d.state)
        assert jout[0] == "run.ended" and jout[2]["outcome"] == "unstarted"
        assert jout[2]["stream"] == "" and jout[2]["workspace"] == "w-1"
        assert "destroy w-1" not in (fakes / "cc-remote").read_text()
        d.submit(*jout)
        await settle(d)
        assert (fakes / "cc-remote").read_text().splitlines().count("destroy w-1 --config c.yaml") == 1
        assert f"release-{jrid}" not in d.state.subjects
    finally:
        await close_daemon(d)

    # 2. Stopped-lane Release exhaustion tallies host.unreleased ONCE and notifies cleanup owner ONCE,
    #    keeping durable Release open forever (never closed after RELEASE_TRIES or by arbitrary follow-up).
    clock = [2000.0]
    db2 = tmp_path / "alert-once.db"
    d2 = Daemon(Log(db2), noop_execs(), now=lambda: clock[0])
    try:
        d2.submit("budget.configured", BUDGET, DEFAULT)
        d2.submit("lane.configured", "lane-a", {"channel": "C1"})
        d2.submit("lane.asked", "lane-a", {"text": "work"})
        d2.submit("run.ended", d2.state["lane-a"].run, {"outcome": "ok"})
        d2.submit("task", "ask-3", {"brief": "box work", "role": "builder"})
        r_box = next(r.id for r in d2.state.live(Run) if r.role == "builder")
        d2.submit("run.started", r_box, {"host": "m-1", "workspace": "w-stuck", "stream": "/s/stuck.jsonl", "pid": 99})
        d2.submit("lane.stopped", "lane-a", {"why": "halt", "owner": META})
        for r in list(d2.state.live(Run)):
            if r.lane == META or r.about == META:
                d2.submit("run.ended", r.id, {"outcome": "ok"})
        while d2.state[META].run:
            d2.submit("run.ended", d2.state[META].run, {"outcome": "ok"})
        assert d2.state[META].run is None

        d2.submit("run.ended", r_box, {"outcome": "stopped", "result": "stopped: halt"})
        rel_id = f"release-{r_box}"
        assert d2.state[rel_id].open

        for _ in range(reduce.RELEASE_TRIES):
            clock[0] = d2.state[rel_id].wait.deadline
            d2.drain()
        assert d2.state.defects["host.unreleased"] == 1
        assert d2.state[META].run is not None
        d2.submit("run.ended", d2.state[META].run, {"outcome": "ok"})
        assert d2.state[META].run is None

        d2.submit("lane.asked", META, {"text": "unrelated follow-up"})
        d2.submit("run.ended", d2.state[META].run, {"outcome": "ok"})
        for _ in range(3):
            clock[0] = d2.state[rel_id].wait.deadline
            d2.drain()
        assert d2.state[rel_id].open
        assert d2.state.defects["host.unreleased"] == 1
        assert d2.state[META].run is None
    finally:
        await close_daemon(d2)


async def test_cursor_header_write_failure_retains_ownership_across_double_failure_retry_restart_and_active_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Review 146866: retain ownership if Cursor agent created but header write fails twice;
    also cover once-then-adopt retry, server-assigned ID, second-attempt pre-create failure,
    transient archive error across restart without rebuild, and active-owner guard."""
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(hosts, "CURSOR_ENVS", {})
    monkeypatch.setenv("CURSOR_API_KEY", "test-key")
    monkeypatch.setattr(changes, "REPOS", {"o/r": changes.Repo("o/r", config={"cursor_env": "env-1"})})

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)

    real_write = Path.write_text
    fail_writes = [0]

    def maybe_enospc(self: Path, data: str, *args: Any, **kwargs: Any) -> int:
        if self.parent == tmp_path / "runs" and self.suffix == ".jsonl" and fail_writes[0] > 0:
            fail_writes[0] -= 1
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write(self, data, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", maybe_enospc)

    created: list[str] = []
    archived: list[str] = []
    agents: dict[str, str] = {}
    next_id = [0]
    fail_archive: set[str] = set()
    fail_get: set[str] = set()
    server_assigned = [False]

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if req.method == "POST" and path == "/v1/agents":
            next_id[0] += 1
            aid = f"bc-srv-{next_id[0]}" if server_assigned[0] else json.loads(req.content)["agentId"]
            rid = f"cr-{next_id[0]}"
            agents[aid] = rid
            created.append(aid)
            return httpx.Response(201, json={"agent": {"id": aid}, "run": {"id": rid}})
        if req.method == "GET" and path.startswith("/v1/agents/") and path.count("/") == 3:
            aid = path.rsplit("/", 1)[1]
            if aid in fail_get:
                raise httpx.ConnectError("transient lookup outage", request=req)
            if aid in agents:
                return httpx.Response(200, json={"id": aid, "latestRunId": agents[aid]})
            return httpx.Response(404, json={"error": {"code": "not_found"}})
        if req.method == "POST" and path.endswith("/archive"):
            aid = path.split("/")[3]
            if aid in fail_archive:
                return httpx.Response(500, json={"error": {"code": "internal", "message": "archive down"}})
            archived.append(aid)
            return httpx.Response(200, json={"status": "ARCHIVED"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    (cur_dir := tmp_path / "cur").mkdir()
    configure(cur_dir, monkeypatch, handler)
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(changes, "REPOS", {"o/r": changes.Repo("o/r", config={"cursor_env": "env-1"})})
    monkeypatch.setattr(run, "cursor_client", lambda: CursorCloud("test-key", transport=httpx.MockTransport(handler)))

    async def start_exec(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "implement":
            return await EXECUTORS["run.start"](id, effect, state)
        return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}

    db_path = tmp_path / "cursor-enospc.db"
    clock = [1000.0]
    d = Daemon(
        Log(db_path),
        noop_execs(**{"run.start": start_exec, "host.release": run.release}),
        now=lambda: clock[0],
    )
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "cursor ownership"})
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

        # 1. Header write fails TWICE (server-assigned ID different from want!):
        #    - First attempt creates bc-srv-1 and retains ownership while task retries;
        #    - Second attempt adopts bc-srv-1 (no second POST!), fails header write again -> task closes unstarted;
        #    - Durable Release archives bc-srv-1 ONCE (retried across restart when archive fails transiently!).
        server_assigned[0] = True
        fail_writes[0] = 2
        fail_archive.add("bc-srv-1")
        t1 = f"task-{d.submit('task', 'ask-3', {'brief': 'fail twice', 'role': 'implement', 'repo': 'o/r'}).seq}"
        await settle(d)
        assert not d.state[t1].open and d.state[t1].outcome == "unstarted"
        assert created == ["bc-srv-1"]
        assert archived == []
        r1_runs = sorted((r for r in d.state.of(Run) if r.about == t1), key=lambda r: hosts.seq(r.id))
        assert len(r1_runs) == 2
        assert r1_runs[0].workspace == "bc-srv-1" and r1_runs[0].host == f"{CURSOR}:bc-srv-1"
        assert d.state[f"release-{r1_runs[0].id}"].open
        assert d.state[f"release-{r1_runs[0].id}"].workspace == "bc-srv-1"
    finally:
        await close_daemon(d)

    # Restart without rebuild: transient archive outage recovers and archives bc-srv-1 EXACTLY ONCE.
    fail_archive.discard("bc-srv-1")
    d2 = Daemon(
        Log(db_path),
        noop_execs(**{"run.start": start_exec, "host.release": run.release}),
        now=lambda: clock[0],
    )
    try:
        d2.started()
        d2.resume()
        clock[0] = d2.state[f"release-{r1_runs[0].id}"].wait.deadline
        d2.drain()
        await settle(d2)
        assert archived == ["bc-srv-1"]
        assert not list(d2.state.of(Release))
        assert d2.state[r1_runs[0].id].released is True

        # 2. Header write fails ONCE -> retry adopts SAME agent, succeeds, and archives ONCE when finished.
        fail_writes[0] = 1
        t2 = (
            f"task-{d2.submit('task', 'ask-3', {'brief': 'fail once then ok', 'role': 'implement', 'repo': 'o/r'}).seq}"
        )
        await settle(d2)
        assert created == ["bc-srv-1", "bc-srv-2"]
        assert archived == ["bc-srv-1"]  # NOT archived while retry is running!
        r2_live = next(r for r in d2.state.live(Run) if r.about == t2)
        assert r2_live.host == f"{CURSOR}:bc-srv-2"
        d2.submit("run.ended", r2_live.id, {"outcome": "ok", "result": "shipped"})
        await settle(d2)
        assert archived == ["bc-srv-1", "bc-srv-2"]
        assert not list(d2.state.of(Release))

        # 3. Attempt 1 creates bc-srv-3 and fails header write; attempt 2 fails lookup BEFORE create -> bc-srv-3
        #    is STILL owned and archived ONCE when task closes unstarted!
        fail_writes[0] = 1
        fail_get.add("bc-srv-3")
        t3 = f"task-{d2.submit('task', 'ask-3', {'brief': 'lookup err', 'role': 'implement', 'repo': 'o/r'}).seq}"
        await settle(d2)
        assert not d2.state[t3].open and d2.state[t3].outcome == "unstarted"
        assert created == ["bc-srv-1", "bc-srv-2", "bc-srv-3"]
        assert archived == ["bc-srv-1", "bc-srv-2", "bc-srv-3"]
        assert not list(d2.state.of(Release))

        # 3b. Durable want ID (server echoes agentId) fails header write twice -> adopts same want, archives ONCE.
        server_assigned[0] = False
        fail_writes[0] = 2
        created_before = len(created)
        t3b = f"task-{d2.submit('task', 'ask-3', {'brief': 'want fail twice', 'role': 'implement', 'repo': 'o/r'}).seq}"
        await settle(d2)
        assert not d2.state[t3b].open and d2.state[t3b].outcome == "unstarted"
        assert len(created) == created_before + 1
        want_aid = created[-1]
        assert archived.count(want_aid) == 1
        assert not list(d2.state.of(Release))

        # 3c. Attempt 1 creates bc-srv-3b (header write fails), attempt 2 gets 404 on lookup and creates a different
        #     bc-srv-3c (header write fails again) -> BOTH bc-srv-3b and bc-srv-3c are archived ONCE!
        server_assigned[0] = True
        fail_writes[0] = 2
        created_before = len(created)
        # Drop first agent from agents dict right after creation so attempt 2 falls back to POST /v1/agents.
        orig_agents = agents

        def drop_first_on_get(req: httpx.Request) -> httpx.Response:
            if req.method == "GET" and req.url.path.startswith("/v1/agents/") and req.url.path.count("/") == 3:
                orig_agents.pop(req.url.path.rsplit("/", 1)[1], None)
            return handler(req)

        monkeypatch.setattr(
            run, "cursor_client", lambda: CursorCloud("test-key", transport=httpx.MockTransport(drop_first_on_get))
        )
        t3c = f"task-{d2.submit('task', 'ask-3', {'brief': 'two agents', 'role': 'implement', 'repo': 'o/r'}).seq}"
        await settle(d2)
        monkeypatch.setattr(
            run, "cursor_client", lambda: CursorCloud("test-key", transport=httpx.MockTransport(handler))
        )
        assert not d2.state[t3c].open and d2.state[t3c].outcome == "unstarted"
        assert len(created) == created_before + 2
        a1, a2 = created[-2], created[-1]
        assert a1 != a2 and archived.count(a1) == 1 and archived.count(a2) == 1
        assert not list(d2.state.of(Release))

        # 4. Active-owner guard: if another live run owns the newly created agent, closing a headerless unstarted task
        #    MUST NOT archive it until the live owner itself ends!
        next_aid = f"bc-srv-{next_id[0] + 1}"
        t_live = Task(
            id="task-live-cur",
            wait=Wait(until=frozenset({"run-live-cur"})),
            ask="ask-3",
            lane="lane-a",
            brief="active owner",
            role="implement",
            repo="o/r",
        )
        s_live = tmp_path / "live-cur.jsonl"
        s_live.write_text(
            json.dumps({"type": "ccu.start", "driver": CURSOR, "host": f"{CURSOR}:{next_aid}", "agent_id": next_aid})
            + "\n"
        )
        r_live = Run(
            id="run-live-cur",
            wait=Wait(deadline=9999.0),
            role="implement",
            about="task-live-cur",
            lane="lane-a",
            host=f"{CURSOR}:{next_aid}",
            stream=str(s_live),
        )
        d2.state = d2.state.put(t_live, r_live)
        fail_writes[0] = 2
        t4 = f"task-{d2.submit('task', 'ask-3', {'brief': 'active guard', 'role': 'implement', 'repo': 'o/r'}).seq}"
        await settle(d2)
        assert not d2.state[t4].open and d2.state[t4].outcome == "unstarted"
        assert created[-1] == next_aid
        assert next_aid not in archived  # Active owner protected!
        # Once active owner ends, next_aid archives ONCE.
        d2.submit("run.ended", "run-live-cur", {"outcome": "ok"})
        await settle(d2)
        assert archived.count(next_aid) == 1
        assert not list(d2.state.of(Release))

        # 5. Late headerless Cursor failure arriving after run already stopped still creates Release & archives ONCE.
        t5 = f"task-{d2.submit('task', 'ask-3', {'brief': 'late stop enospc', 'role': 'implement', 'repo': 'o/r'}).seq}"
        # Use a separate closed run directly to simulate run.start returning after task.stopped closed run.
        r_late = next(r for r in d2.state.of(Run) if r.about == t5)
        await settle(d2)
        d2.submit("task.stopped", t5, {"why": "cancelled"})
        d2.submit("run.ended", r_late.id, {"outcome": "stopped"})
        await settle(d2)
        archived_before = list(archived)
        r_closed = Run(
            id="run-closed-cur",
            wait=None,
            role="implement",
            about=t5,
            lane="lane-a",
            outcome="stopped",
            finished=1050.0,
        )
        d2.state = d2.state.put(r_closed)
        d2.submit(
            "run.ended",
            "run-closed-cur",
            {
                "outcome": "unstarted",
                "result": "OSError: ENOSPC",
                "stream": "",
                "workspace": "bc-late-enospc",
                "host": f"{CURSOR}:bc-late-enospc",
            },
        )
        await settle(d2)
        assert archived == [*archived_before, "bc-late-enospc"]
        assert d2.state["run-closed-cur"].released is True
    finally:
        await close_daemon(d2)


async def test_pre_upgrade_open_task_and_held_handed_dedupe_and_stop_lane_retained_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "open-upgrade.db"
    events = Log(db_path)
    st, _ = events.append(State(), 1.0, "budget.configured", BUDGET, DEFAULT | {"caps": 2})
    st, _ = events.append(st, 2.0, "owner.said", "C1/1.0", {"text": "open task upgrade", "channel": "C1"})
    st, _ = events.append(st, 3.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    s1 = write_box_head(tmp_path / "fb1.jsonl", "m-1", "w-ret", "s-1")
    s2 = write_box_head(tmp_path / "fb2.jsonl", "m-2", "w-fresh", "s-2")
    st, _ = events.append(st, 4.0, "task", "ask-2", {"brief": "pre-upgrade fallback"})
    t_fb = f"task-{st.seq}"
    r_fb1 = next(r.id for r in st.live(Run) if r.about == t_fb)
    st, _ = events.append(
        st, 5.0, "run.started", r_fb1, {"host": "m-1", "workspace": "w-ret", "stream": str(s1), "pid": 8}
    )
    st, _ = events.append(st, 6.0, "run.ended", r_fb1, {"outcome": "lost"})
    r_fb2 = next(r.id for r in st.live(Run) if r.about == t_fb)
    st, _ = events.append(
        st, 7.0, "run.started", r_fb2, {"host": "m-2", "workspace": "w-fresh", "stream": str(s2), "pid": 9}
    )

    # Strip post-upgrade state to look like a saved main snapshot where r_fb1 stayed unhanded.
    events.db.execute("delete from subjects where id = ?", (f"release-{r_fb1}",))
    events.db.execute("delete from outbox where kind = 'host.release'")
    strip_candidate_schema(events)
    events.db.close()

    destroyed: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroyed.append(argv[2])
        return b""

    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.setattr(run, "output", fake_output)

    d = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: 100.0)
    try:
        d.started()
        d.submit("run.ended", r_fb2, {"outcome": "ok"})
        await settle(d)
        assert sorted(destroyed) == ["w-fresh", "w-ret"]
        assert d.state[r_fb1].handed == frozenset({"w-ret"})
        assert not list(d.state.of(Release))

        # Pre-detach held claim dedupes across restart (without rebuild) and rebuild=True.
        s_held = write_box_head(tmp_path / "held.jsonl", "m-3", "w-held", "s-h")
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2, "ceilings": {"0": 3.0, "1": 2.0, "2": 1.0}})
        d.submit("run.ended", "run-3", {"outcome": "ok", "dollars": 1.0})
        t_h = f"task-{d.submit('task', 'ask-2', {'brief': 'held-handed'}).seq}"
        r_h = next(r.id for r in d.state.live(Run) if r.about == t_h)
        base = {"run": r_h, "role": "builder", "about": t_h, "lane": "lane-a"}
        d.submit("run.held", r_h, {**base, "stream": str(s_held), "workspace": "w-held"})
        await settle(d)
        assert destroyed.count("w-held") == 1
        assert d.state[r_h].handed == frozenset({"w-held"})
    finally:
        await close_daemon(d)

    # Restart without rebuild AND rebuild=True preserve Run.handed and ignore duplicate handoff.
    saved = Log(db_path).replay()
    assert saved[r_h].handed == frozenset({"w-held"})
    d2 = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: 120.0)
    try:
        d2.submit("run.held", r_h, {**base, "stream": str(s_held), "workspace": "w-held"})
        await settle(d2)
        assert destroyed.count("w-held") == 1
        assert not list(d2.state.of(Release))

        # Stopping a lane with an open task holding a retained lost workspace releases it durably.
        s_sl = write_box_head(tmp_path / "sl.jsonl", "m-4", "w-sl", "s-sl")
        d2.submit("task.stopped", t_h, {"why": "done with held"})
        d2.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2})
        t_sl = f"task-{d2.submit('task', 'ask-2', {'brief': 'lane stop retained'}).seq}"
        r_sl = next(r.id for r in d2.state.live(Run) if r.about == t_sl)
        d2.submit("run.started", r_sl, {"host": "m-4", "workspace": "w-sl", "stream": str(s_sl), "pid": 11})
        d2.submit("run.ended", r_sl, {"outcome": "lost"})
        # Hold the retry run at spend ceiling so stop_lane closes it immediately leaving no live run on t_sl.
        d2.submit("budget.configured", BUDGET, DEFAULT | {"caps": 2, "ceilings": {"0": 3.0, "1": 2.0, "2": 1.0}})
        r_sl2 = next(r.id for r in d2.state.live(Run) if r.about == t_sl)
        d2.submit("run.held", r_sl2, {"run": r_sl2, "role": "builder", "about": t_sl, "lane": "lane-a"})
        assert d2.state[r_sl2].held is not None and "w-sl" not in destroyed
        d2.submit("lane.stopped", "lane-a", {"why": "retire lane", "owner": META})
        await settle(d2)
        assert not d2.state[r_sl2].open and destroyed.count("w-sl") == 1
        assert not list(d2.state.of(Release))
    finally:
        await close_daemon(d2)


async def test_concurrent_host_release_serialized_per_workspace_never_overlaps_destroy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    s1 = write_box_head(tmp_path / "c1.jsonl", "m-1", "w-conc", "s-1")
    s2 = write_box_head(tmp_path / "c2.jsonl", "m-1", "w-conc", "s-2")
    in_destroy = [0]
    max_concurrent = [0]
    destroyed: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        in_destroy[0] += 1
        max_concurrent[0] = max(max_concurrent[0], in_destroy[0])
        await asyncio.sleep(0.03)
        destroyed.append(argv[2])
        in_destroy[0] -= 1
        return b""

    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.setattr(run, "output", fake_output)

    db = tmp_path / "conc.db"
    d = Daemon(Log(db), noop_execs(**{"host.release": run.release}), now=lambda: 100.0)
    try:
        r1 = Run(
            id="run-1",
            wait=None,
            role="builder",
            about="t1",
            host="m-1",
            workspace="w-conc",
            stream=str(s1),
            outcome="ok",
            finished=10.0,
        )
        r2 = Run(
            id="run-2",
            wait=None,
            role="builder",
            about="t2",
            host="m-1",
            workspace="w-conc",
            stream=str(s2),
            outcome="ok",
            finished=11.0,
        )
        rel1 = Release(id="release-run-1", wait=Wait(deadline=200.0), stream=str(s1), tries=0)
        rel2 = Release(id="release-run-2", wait=Wait(deadline=200.0), stream=str(s2), tries=0)
        d.state = d.state.put(r1, r2, rel1, rel2)
        e1 = Effect("host.release", {"release": "release-run-1", "stream": str(s1)})
        e2 = Effect("host.release", {"release": "release-run-2", "stream": str(s2)})
        await asyncio.gather(d.execute("1.0", e1), d.execute("2.0", e2))
        assert max_concurrent[0] == 1
        assert destroyed == ["w-conc"]
        assert not list(d.state.of(Release))
    finally:
        await close_daemon(d)


async def test_same_task_retries_release_lost_and_unstarted_workspaces_once_each(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover same-task retries across lost -> retry unstarted (with fresh claim), lost -> retry lost (distinct ws),
    and unstarted -> retry ok without leaking or double-destroying."""
    destroyed: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroyed.append(argv[2])
        return b""

    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.setattr(run, "output", fake_output)

    d = Daemon(Log(tmp_path / "retries.db"), noop_execs(**{"host.release": run.release}), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "retries"})
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})

        # 1. Box lost (retains w-a1) -> retry unstarted with fresh headerless claim w-a2 -> retry 3 ok on w-a3:
        #    w-a2 releases immediately when unstarted; w-a1 releases when w-a3 starts; w-a3 releases when ok.
        sa1 = write_box_head(tmp_path / "a1.jsonl", "m-1", "w-a1", "sa-1")
        sa3 = write_box_head(tmp_path / "a3.jsonl", "m-3", "w-a3", "sa-3")
        t1 = f"task-{d.submit('task', 'ask-3', {'brief': 'lost then unstarted then ok', 'role': 'builder'}).seq}"
        r1 = next(r.id for r in d.state.live(Run) if r.about == t1)
        d.submit("run.started", r1, {"host": "m-1", "workspace": "w-a1", "stream": str(sa1), "pid": 1})
        d.submit("run.ended", r1, {"outcome": "lost"})
        await settle(d)
        assert destroyed == []  # w-a1 retained for retry

        r2 = next(r.id for r in d.state.live(Run) if r.about == t1)
        d.submit("run.ended", r2, {"outcome": "unstarted", "result": "ENOSPC", "stream": "", "workspace": "w-a2"})
        await settle(d)
        assert destroyed == ["w-a2"]  # fresh failed claim released; w-a1 still retained while task open!

        r3 = next(r.id for r in d.state.live(Run) if r.about == t1)
        d.submit("run.started", r3, {"host": "m-3", "workspace": "w-a3", "stream": str(sa3), "pid": 3})
        await settle(d)
        assert sorted(destroyed) == ["w-a1", "w-a2"]  # retained w-a1 released once r3 took fresh w-a3!
        d.submit("run.ended", r3, {"outcome": "ok", "result": "done"})
        await settle(d)
        assert sorted(destroyed) == ["w-a1", "w-a2", "w-a3"]

        # 2. Box lost (w-b1) -> retry lost on distinct box (w-b2) -> task closes lost, BOTH released once!
        sb1 = write_box_head(tmp_path / "b1.jsonl", "m-1", "w-b1", "sb-1")
        sb2 = write_box_head(tmp_path / "b2.jsonl", "m-2", "w-b2", "sb-2")
        t2 = f"task-{d.submit('task', 'ask-3', {'brief': 'two distinct losses', 'role': 'builder'}).seq}"
        rb1 = next(r.id for r in d.state.live(Run) if r.about == t2)
        d.submit("run.started", rb1, {"host": "m-1", "workspace": "w-b1", "stream": str(sb1), "pid": 4})
        d.submit("run.ended", rb1, {"outcome": "lost"})
        rb2 = next(r.id for r in d.state.live(Run) if r.about == t2)
        d.submit("run.started", rb2, {"host": "m-2", "workspace": "w-b2", "stream": str(sb2), "pid": 5})
        d.submit("run.ended", rb2, {"outcome": "lost"})
        await settle(d)
        assert not d.state[t2].open and d.state[t2].outcome == "lost"
        assert destroyed.count("w-b1") == 1 and destroyed.count("w-b2") == 1
        assert not list(d.state.of(Release))
    finally:
        await close_daemon(d)
