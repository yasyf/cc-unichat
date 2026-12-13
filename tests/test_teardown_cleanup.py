from __future__ import annotations

import asyncio
import errno
import json
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import log, reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import CURSOR, META
from cc_unichat.log import Log
from cc_unichat.model import Effect, Release, Run, State, Task, Wait
from cc_unichat.spend import BUDGET, DEFAULT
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


async def test_saved_late_start_pair_across_restart_never_destroys_twice(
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
    events.db.execute("begin immediate")
    with events.db:
        events.persist(st, st.put(r1, r2, rel1, rel2), {})
        events.db.execute("delete from outbox")
        events.db.execute(
            "insert into outbox values(?,?,?)",
            ("10.0", "host.release", json.dumps({"release": rel1.id, "stream": str(s1)})),
        )
    strip_candidate_schema(events)
    events.db.close()

    destroyed: list[str] = []

    async def fake_output(*argv: str) -> bytes:
        assert argv[:2] == ("cc-remote", "destroy")
        destroyed.append(argv[2])
        return b""

    monkeypatch.setattr(run, "remote", lambda *verb: ["cc-remote", *verb])
    monkeypatch.setattr(run, "output", fake_output)

    # First boot: only rel1 executes and destroys w-pair once.
    d1 = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: 100.0)
    try:
        d1.resume()
        await settle(d1)
        assert destroyed == ["w-pair"]
        assert "release-run-10" not in d1.state.subjects and d1.state["release-run-11"].open
    finally:
        await close_daemon(d1)

    # Second boot (without rebuild!): rel2 deadline fires -> MUST NOT destroy w-pair a second time.
    d2 = Daemon(Log(db_path), noop_execs(**{"host.release": run.release}), now=lambda: 200.0)
    try:
        d2.started()
        d2.drain()
        await settle(d2)
        assert destroyed == ["w-pair"]
        assert "release-run-11" not in d2.state.subjects
        assert d2.state["run-11"].released is True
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


async def test_enospc_headerless_claim_and_pre_detach_held_claim_and_stopped_lane_alert_once(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wrap_cc_remote(fakes, "")
    real_write = Path.write_text

    def enospc_on_runs(self: Path, data: str, *args: Any, **kwargs: Any) -> int:
        if self.parent == run.HOME / "runs" and self.suffix == ".jsonl":
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write(self, data, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", enospc_on_runs)

    # 1. ENOSPC headerless claim produces stream="", workspace="w-1" and hands off durably to Release.
    d = Daemon(Log(tmp_path / "enospc.db"), noop_execs(**{"host.release": run.release}), now=lambda: 1000.0)
    try:
        d.submit("budget.configured", BUDGET, DEFAULT)
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.asked", "lane-a", {"text": "build"})
        ask = next(a.id for a in d.state.live(Run) if a.role == "owner")
        d.submit("run.ended", ask, {"outcome": "ok"})
        ask_id = next(a.id for a in d.state.live(Task) if a.lane == "lane-a") if list(d.state.live(Task)) else "ask-3"
        d.submit("task", ask_id, {"brief": "enospc builder", "role": "builder"})
        rid = next(r.id for r in d.state.live(Run) if r.role == "builder")
        eff = next(e for _, e in d.log.pending() if e.kind == "run.start" and e.data["run"] == rid)
        out = await EXECUTORS["run.start"]("10.0", eff, d.state)
        assert out[0] == "run.ended" and out[2]["outcome"] == "unstarted"
        assert out[2]["stream"] == "" and out[2]["workspace"] == "w-1"
        d.submit(*out)
        await settle(d)
        assert (fakes / "cc-remote").read_text().splitlines().count("destroy w-1 --config c.yaml") == 1
        assert f"release-{rid}" not in d.state.subjects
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
        # Finish initial cleanup owner wake and task so META is idle.
        for r in list(d2.state.live(Run)):
            if r.lane == META or r.about == META:
                d2.submit("run.ended", r.id, {"outcome": "ok"})
        while d2.state[META].run:
            d2.submit("run.ended", d2.state[META].run, {"outcome": "ok"})
        assert d2.state[META].run is None

        d2.submit("run.ended", r_box, {"outcome": "stopped", "result": "stopped: halt"})
        rel_id = f"release-{r_box}"
        assert d2.state[rel_id].open

        # Fire RELEASE_TRIES times -> alerts ONCE and wakes META ONCE.
        for _ in range(reduce.RELEASE_TRIES):
            clock[0] = d2.state[rel_id].wait.deadline
            d2.drain()
        assert d2.state.defects["host.unreleased"] == 1
        assert d2.state[META].run is not None
        d2.submit("run.ended", d2.state[META].run, {"outcome": "ok"})
        assert d2.state[META].run is None

        # Arbitrary follow-up task and further Release retries NEVER close Release or re-alert!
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
