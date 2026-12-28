from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import threading
import zlib
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from ccu import ro
from cc_unichat import context, log, meta, spend, web, webhook
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon, Drives, PhysicalSlots
from cc_unichat.log import Log, StateError
from cc_unichat.model import OWNER, Ask, Effect, Hold, Lane, Record, Ruling, Run, State, Task, Wait, until
from cc_unichat.spend import BUDGET, DEFAULT, Raise, scoped
from tests.cases import QUESTION
from tests.test_context import git, init_docs_repo
from tests.test_reduce import Story
from tests.test_web import frames


async def http_get(port: int, path: str, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        hdr = "".join(f"{k}: {v}\r\n" for k, v in (headers or {}).items())
        writer.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{hdr}\r\n".encode())
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), 5.0)
        head, _, body = raw.partition(b"\r\n\r\n")
        return int(head.split(b" ", 2)[1]), body
    finally:
        writer.close()


async def sse_first(port: int, path: str) -> tuple[int, dict[str, Any]]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
        await writer.drain()
        await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5.0)
        dec, buf = zlib.decompressobj(31), b""
        while b"\n\n" not in buf:
            buf += dec.decompress(await asyncio.wait_for(reader.read(65536), 5.0))
    finally:
        writer.close()
    frame = buf.split(b"\n\n", 1)[0].decode().splitlines()
    return int(frame[0].split(": ", 1)[1]), json.loads(frame[1].split(": ", 1)[1])


@pytest.mark.anyio
async def test_simultaneous_drives_isolate_state_spend_holds_mail_faults_and_reads_with_shared_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "COALESCE", 0.01)
    clock = [100.0]
    a_started, b_started = asyncio.Event(), asyncio.Event()
    started: list[tuple[str, str]] = []

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid, lid = effect.data["run"], effect.data.get("lane", "")
        started.append((lid, rid))
        if lid == "lane-a" and effect.data["role"] == "builder":
            a_started.set()
        if lid == "lane-b" and effect.data["role"] == "builder":
            b_started.set()
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def publish(_id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        post = state[effect.data["post"]]
        if post.channel == "C1":
            raise RuntimeError("boom on drive a")
        return "post.published", post.id, {"ref": f"web/{post.id}", "drawn": "d"}

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    executors = {
        "run.start": start_run,
        "run.follow": noop,
        "publish": publish,
        "react": noop,
        "judge": noop,
        "title": noop,
        "cci.follow": noop,
        "cci.reads": noop,
        "operator.tell": noop,
    }
    store = log.DriveLog(tmp_path / "drives.db")
    drives = Drives(store, executors, now=lambda: clock[0], slots=PhysicalSlots(local=4, boxes=1))
    channel = web.Web(drives)
    [url] = await channel.listen(0)
    port = int(url.rsplit(":", 1)[1].rstrip("/"))
    stream_writer: asyncio.StreamWriter | None = None
    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        cfg = DEFAULT | {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "drive": 1.0, "zone": "America/New_York", "scoped": True}
        da.submit("budget.configured", BUDGET, cfg)
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit(
            "drive.started",
            "lane-a",
            {"drive": {"deliverable": "Alpha storage", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}},
        )
        da_ask = next(a.id for a in da.state.live(Ask) if a.mail)
        da_task = next(t.id for t in da.state.live(Task) if t.ask == da_ask)
        run_a = next(r.id for r in da.state.live(Run) if r.about == da_task)
        await asyncio.wait_for(a_started.wait(), 1.0)

        # Drive B shares the single physical box slot: its builder waits until Drive A releases, with zero visibility.
        db.submit("budget.configured", BUDGET, cfg)
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit(
            "drive.started",
            "lane-b",
            {"drive": {"deliverable": "Beta ranking", "items": [{"id": "w1", "worker": "builder", "brief": "b1"}]}},
        )
        db_ask = next(a.id for a in db.state.live(Ask) if a.mail)
        db_task = next(t.id for t in db.state.live(Task) if t.ask == db_ask)
        run_b = next(r.id for r in db.state.live(Run) if r.about == db_task)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not b_started.is_set() and run_a not in db.state.subjects and da_ask not in db.state.subjects

        # Finish Drive A's run at $1.00 (its full ceiling): frees physical box slot for Drive B immediately.
        da.submit("run.ended", run_a, {"outcome": "ok", "dollars": 1.0})
        await asyncio.wait_for(b_started.wait(), 1.0)
        assert ("lane-b", run_b) in started

        # No cross charge or fault propagation: Drive A hits ceiling and its publish executor faults; Drive B stays clean.
        da.submit("task", da_ask, {"brief": "second alpha", "role": "builder"})
        await asyncio.gather(*list(da.running))
        assert da.state.defects.get("effect.failed:publish") == 1
        assert list(da.state.live(Raise)) and not list(db.state.live(Raise))
        assert db.state.defects == {}
        assert drives.answer({"drive": "drive-a", "kind": "spend", "subject": da_ask})["dollars"] == 1.0
        assert drives.answer({"drive": "drive-b", "kind": "spend", "subject": db_ask})["dollars"] == 0.0
        assert drives.answer({"drive": "drive-a", "kind": "spend", "subject": db_ask}) == {"unknown": db_ask}

        # No cross hold, ruling, checkback, receipt frame or mail delivery.
        da.state = da.state.put(Hold(id="hold-box", wait=Wait(deadline=9999.0), why="quota"))
        da.submit("ruling", "deploy", {"words": "alpha only", "source": da_ask})
        da.submit("task", da_ask, {"brief": "check alpha", "at": 500.0})
        da.submit("owner.said", "C1/1.0", {"text": "ping a", "channel": "C1", "frame": "f-shared"})
        db.submit("owner.said", "C2/1.0", {"text": "ping b", "channel": "C2", "frame": "f-shared"})
        assert "hold-box" not in db.state.subjects
        assert not any(s.id.startswith("ruling-") for s in db.state.subjects.values())
        assert any(a.words == "ping b" for a in db.state.of(Ask))
        db.submit("task", db_ask, {"brief": "beta local research", "role": "research"})
        beta_res = next(r for r in db.state.live(Run) if r.role == "research")
        assert beta_res.held is None

        b_inbox_before = db.state["lane-b"].pending
        db.submit(
            "cci.record",
            f"cci:ccu-{da_ask}",
            {"kind": "note", "lane": "operator", "text": "wrong drive", "seq": 1, "to": [f"lane-b@ccu-{da_ask}", "lane-b"]},
        )
        assert db.state["lane-b"].pending == b_inbox_before

        # Every domain read requires a drive id and never exposes another drive.
        assert drives.answer({"kind": "show", "subject": ""}) == {"refused": "drive id is required"}
        assert drives.answer({"drive": "missing", "kind": "show", "subject": ""}) == {"refused": "unknown drive missing"}
        assert drives.answer({"drive": "drive-a", "kind": "show", "subject": db_task}) == {"unknown": db_task}
        a_events = drives.answer({"drive": "drive-a", "kind": "log", "subject": ""})["events"]
        assert a_events and all(e["subject"] not in ("lane-b", db_ask, db_task) for e in a_events)

        assert (await http_get(port, "/stream"))[0] == 400
        assert (await http_get(port, "/history"))[0] == 400
        assert (await http_get(port, f"/api/item/{da_task}", {"X-CCU-Token": channel.token}))[0] == 400
        assert (await http_get(port, "/stream?drive=missing"))[0] == 404
        assert (await http_get(port, f"/api/item/{db_task}?drive=drive-a", {"X-CCU-Token": channel.token}))[0] == 404
        code_ok, item_body = await http_get(port, f"/api/item/{da_task}?drive=drive-a", {"X-CCU-Token": channel.token})
        assert code_ok == 200 and json.loads(item_body)["id"] == da_task
        code_h, hist_body = await http_get(port, "/history?drive=drive-a")
        assert code_h == 200 and all(m["subject"] not in (db_ask, db_task, run_b) for m in json.loads(hist_body)["history"])

        reader, stream_writer = await asyncio.open_connection("127.0.0.1", port)
        stream_writer.write(b"GET /stream?drive=drive-a HTTP/1.1\r\nHost: x\r\n\r\n")
        await stream_writer.drain()
        first = await frames(reader)
        assert [r["id"] for r in first["view"]["drives"]] == [da_ask]
        assert db_ask not in first["view"]["asks"] and db_task not in first["view"]["tasks"]
        db.submit("decide", db_ask, {"doc": QUESTION | {"title": "Beta only?"}})
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(frames(reader), 0.15)
        da.submit("decide", da_ask, {"doc": QUESTION | {"title": "Alpha only?"}})
        second = await asyncio.wait_for(frames(reader), 1.0)
        assert any(d and d.get("title") == "Alpha only?" for d in second["view"].get("decisions", {}).values())
    finally:
        if stream_writer is not None:
            stream_writer.close()
        await channel.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_legacy_pending_operator_mail_and_cleanup_reassignment_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen, fake = tmp_path / "seen", tmp_path / "cci"
    fake.write_text(
        f"#!{sys.executable}\nimport sys, pathlib\n"
        f"pathlib.Path({str(seen)!r}).write_text(' '.join(sys.argv[1:]) + chr(10) + sys.stdin.read())\n"
    )
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")

    legacy = Log(tmp_path / "legacy.db")
    try:
        base = State().put(
            Lane(id="lane-a", wait=OWNER, channel="C1", asks=frozenset({"ask-1"})),
            Ask(id="ask-1", wait=OWNER, words="Alpha", source="C1/1.0", lane="lane-a", title="Alpha"),
            Task(id="task-1.w", wait=None, ask="ask-1", lane="lane-a", brief="w", outcome="ok", needs={"node": "work"}),
            Run(id="run-1", wait=None, role="builder", about="task-1.w", lane="lane-a", dollars=2.5, finished=10.0),
        )
        legacy.db.execute("begin immediate")
        with legacy.db:
            legacy.persist(State(), base, {}, full=True)
            legacy.db.execute(
                "insert into outbox values(?,?,?)",
                ("99.0", "operator.tell", json.dumps({"about": "run-1", "lane": "lane-a", "text": "status update"})),
            )
        out = await meta.tell("99.0", legacy.pending()[0][1], base)
        assert out == ("operator.told", "run-1", {})
        assert seen.read_text().splitlines()[0] == (
            "post --drive ccu-ask-1 --lane lane-a --kind report --id ccu-99.0 --to operator@ccu-ask-1 --path -"
        )
    finally:
        legacy.db.close()

    story = Story()
    story("lane.configured", "lane-a", channel="C1")
    story("lane.configured", "lane-ops", channel="C2")
    story("lane.configured", "lane-ops2", channel="C3")
    story("lane.stopped", "lane-a", why="done", owner="lane-ops")
    story("lane.stopped", "lane-ops", why="retire", owner="lane-ops2")
    assert story.state.seq in story.state["lane-ops2"].held


def test_budget_zone_change_preserves_booked_spend_per_drive_and_rank() -> None:
    story = Story()
    story.at = 10.0
    story("lane.configured", "lane-a", channel="C1")
    story("drive.started", "lane-a", drive={"deliverable": "Alpha", "items": [{"id": "w", "worker": "builder", "brief": "a"}]})
    ask_a = f"ask-{story.state.seq}"
    run_a = next(r.id for r in story.state.live(Run) if r.role == "builder")
    story("run.ended", run_a, outcome="ok", dollars=0.15)
    story("owner.said", "C2/1.0", text="other", channel="C2")
    ask_o = f"ask-{story.state.seq}"
    story("judge.answered", ask_o, question="route", lane="lane-o", channel="C2")
    story("run.ended", story.state["lane-o"].run, outcome="ok", dollars=0.15)

    story.at = 59.0
    story("budget.configured", BUDGET, ceilings={"0": 0.4, "1": 0.3, "2": 0.2}, drive=0.2, meta=0.15, zone="America/New_York")
    assert scoped(story.state, ask_a, story.at)["dollars"] == pytest.approx(0.15)

    story.at = 65.0
    story("task", ask_a, brief="a2", role="builder")
    run_a2 = next(r.id for r in story.state.live(Run) if r.about == f"task-{story.state.seq}")
    story("run.ended", run_a2, outcome="ok", dollars=0.05)
    story("task", ask_a, brief="a3", role="builder")
    run_a3 = next(r for r in story.state.live(Run) if r.about == f"task-{story.state.seq}")
    assert run_a3.held is not None and run_a3.wait == until(BUDGET)

    story("task", ask_o, brief="o2", role="builder")
    run_o2 = next(r.id for r in story.state.live(Run) if r.about == f"task-{story.state.seq}")
    story("run.ended", run_o2, outcome="ok", dollars=0.05)
    story("task", ask_o, brief="o3", role="builder")
    run_o3 = next(r for r in story.state.live(Run) if r.about == f"task-{story.state.seq}")
    assert run_o3.held is not None and run_o3.wait == until(BUDGET)


@pytest.mark.anyio
async def test_scoped_reads_search_pause_authority_midnight_parity_and_indexed_plans(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    la = ZoneInfo("America/Los_Angeles")
    at_transfer = datetime(2026, 12, 28, 23, 0, tzinfo=la).timestamp()
    before_mid = datetime(2026, 12, 28, 23, 59, tzinfo=la).timestamp()
    after_mid = datetime(2026, 12, 29, 0, 0, tzinfo=la).timestamp()

    cfg = {
        "ceilings": {"0": 100.0, "1": 200.0, "2": 100.0},
        "meta": 0.15,
        "meta_base": 50.0,
        "zone": "America/Los_Angeles",
        "drive": 80.0,
    }
    lane_shared = Lane(id="lane-shared", wait=OWNER, channel="C1", asks=frozenset({"ask-10", "ask-11"}))
    lane_other = Lane(id="lane-other", wait=OWNER, channel="C2", asks=frozenset({"ask-20"}))
    lane_closed = Lane(id="lane-closed", wait=None, channel="C3")
    ask10 = Ask(id="ask-10", wait=OWNER, words="Main shared drive", source="C1/10.0", lane="lane-shared", mail="ccu-ask-10", operator="operator")
    ask11 = Ask(id="ask-11", wait=OWNER, words="Second ask inside shared", source="C1/11.0", lane="lane-shared")
    ask20 = Ask(id="ask-20", wait=OWNER, words="Independent paused drive", source="C2/20.0", lane="lane-other", mail="ccu-ask-20", operator="operator")
    ask99 = Ask(id="ask-99", wait=None, words="Archived old ask", source="C3/99.0", lane="lane-closed")
    work10 = Task(id="task-10.w", wait=None, ask="ask-10", lane="lane-shared", brief="work 10", needs={"node": "work"})
    work20 = Task(id="task-20.w", wait=Wait(deadline=at_transfer + 600), ask="ask-20", lane="lane-other", brief="work 20")
    run_local = Run(id="run-10", wait=OWNER, role="owner", about="lane-shared", lane="lane-shared", inbox=(102,), read=0, dollars=10.0, started=at_transfer)
    run_remote = Run(id="run-11", wait=OWNER, role="builder", about="task-10.w", lane="lane-shared", host="bx-9", workspace="bx-9", dollars=0.0, started=at_transfer)
    run_b = Run(id="run-20", wait=None, role="builder", about="ask-20", lane="lane-other", dollars=60.0, finished=at_transfer)
    run_arch = Run(id="run-99", wait=None, role="builder", about="ask-99", lane="lane-closed", dollars=10.0, finished=at_transfer)

    legacy = Log(tmp_path / "legacy.db")
    base = State().put(lane_shared, lane_other, lane_closed, ask10, ask11, ask20, ask99, work10, work20, run_local, run_remote, run_b, run_arch)
    legacy.persist(State(), base, {}, full=True)
    legacy.db.executemany(
        "insert into events values(?,?,?,?,?)",
        [
            (101, at_transfer, "owner.said", "C1/10.0", json.dumps({"text": "no-lane imported needle alpha"})),
            (102, at_transfer, "tell", "run-10", json.dumps({"text": "shared inbox ping"})),
            (103, at_transfer, "ask.deliverable", "ask-20", json.dumps({"deliverable": "beta paused secret"})),
            (104, at_transfer, "ask.deliverable", "ask-99", json.dumps({"deliverable": "archive fossil token"})),
        ],
    )
    legacy.db.execute("insert into state values('seq', '104') on conflict(key) do update set value='104'")
    state = legacy.replay()
    legacy.append(state, at_transfer, "budget.configured", BUDGET, cfg)
    legacy.db.execute("insert into outbox values('109.0', 'run.start', '{\"about\": \"task-20.w\", \"run\": \"run-20x\"}')")
    legacy.db.close()

    state_root = tmp_path / "xdg"
    home = state_root / "cc-unichat"
    home.mkdir(parents=True)
    drives_db = home / "log.db"
    store = log.DriveLog(drives_db)
    report = log.carry(
        Log(tmp_path / "legacy.db", readonly=True),
        store,
        {"lane-shared": "ask-10", "lane-other": "ask-20"},
        paused={"ask-20"},
        assign={"event 101": "ask-10"},
        at=at_transfer,
    )
    assert report.drives == ("ask-10", "ask-20") and report.paused == ("ask-20",)

    # Reconciled single pause authority: Lane.paused is set and NO separate state key='paused' row exists.
    assert store.db.execute("select * from state where key = 'paused'").fetchall() == []
    assert store.paused("ask-20") and not store.paused("ask-10") and store.inert("archive")
    assert store.load("ask-20")["lane-other"].paused is not None
    assert store.load("ask-10")["lane-shared"].paused is None

    # one_drive forbids inserting another drive's Lane or Ask.
    store.db.execute("begin immediate")
    with pytest.raises(sqlite3.IntegrityError, match="another drive"), store.db:
        store.persist("ask-20", store.load("ask-20"), store.load("ask-20").put(store.load("ask-10")["lane-shared"]), {})

    # No full history scan on startup when reopening DriveLog and Drives.
    reopened = log.DriveLog(drives_db)
    startup_sql: list[str] = []
    reopened.db.set_trace_callback(startup_sql.append)
    started_effects: list[str] = []

    async def rec_exec(_id: str, effect: Effect, _state: State) -> None:
        started_effects.append(effect.kind)
        return None

    drives = Drives(reopened, dict.fromkeys(("run.start", "publish", "title", "judge", "react", "cci.follow", "cci.reads"), rec_exec), now=lambda: before_mid)
    reopened.db.set_trace_callback(None)
    assert not any(" from events" in s.lower() for s in startup_sql)

    # Paused drive ask-20 emits zero starts, wakes, or posts across started()/resume().
    drives.started()
    drives.resume()
    assert started_effects == [] and reopened.pending("ask-20") == [] and reopened.deadlines("ask-20") == []
    assert "paused" in drives.answer({"drive": "ask-20", "kind": "lane.asked", "subject": "lane-other", "data": {"text": "blocked"}})["refused"]

    # Explicit drive.resumed clears the single Lane.paused authority and unpauses immediately.
    assert "seq" in drives.answer({"drive": "ask-20", "kind": "drive.resumed", "subject": "ask-20", "data": {}})
    assert not reopened.paused("ask-20") and reopened.load("ask-20")["lane-other"].paused is None
    assert len(reopened.pending("ask-20", "run.start")) == 1

    # Scoped reads: show, inbox, spend, log hits/misses (including short text and imported events with no lane).
    assert drives.answer({"drive": "ask-10", "kind": "show", "subject": "ask-11"})["id"] == "ask-11"
    assert drives.answer({"drive": "ask-10", "kind": "show", "subject": "ask-20"}) == {"unknown": "ask-20"}
    assert drives.answer({"drive": "ask-10", "kind": "inbox", "subject": "run-10"}) == {"items": [{"kind": "tell", "text": "shared inbox ping"}]}
    assert "inert" in drives.answer({"drive": "archive", "kind": "inbox", "subject": "run-99"})["refused"]

    # Log search hits & misses: imported event with no lane indexed under owning drive, never lane; short text refused.
    hit_imp = await drives.respond({"drive": "ask-10", "kind": "log", "subject": "", "data": {"text": "imported needle alpha"}})
    assert [e["seq"] for e in hit_imp["events"]] == [101]
    assert (await drives.respond({"drive": "ask-20", "kind": "log", "subject": "", "data": {"text": "imported needle alpha"}}))["events"] == []
    assert (await drives.respond({"drive": "ask-10", "kind": "log", "subject": "", "data": {"text": "beta paused secret"}}))["events"] == []
    assert (await drives.respond({"drive": "ask-10", "kind": "log", "subject": "", "data": {"text": "IMPORTED"}}))["events"] == []
    assert (await drives.respond({"drive": "ask-10", "kind": "log", "subject": "", "data": {"text": "ab"}})) == {
        "refused": "a text search needs at least 3 characters"
    }
    # Closed archive is readable and searchable, yet inert.
    arch_hit = await drives.respond({"drive": "archive", "kind": "log", "subject": "", "data": {"text": "archive fossil token"}})
    assert [e["seq"] for e in arch_hit["events"]] == [104]
    assert drives.answer({"drive": "archive", "kind": "show", "subject": "ask-99"})["id"] == "ask-99"
    assert "inert" in drives.answer({"drive": "archive", "kind": "ruling", "subject": "x", "data": {"words": "no"}})["refused"]

    # Atomic search index maintenance: rolled-back append leaves zero orphan search rows.
    orig_persist = reopened.of("ask-10").persist
    bad_slice = reopened.of("ask-10")
    monkeypatch.setattr(bad_slice, "persist", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError, match="boom"):
        bad_slice.append(reopened.load("ask-10"), before_mid, "ruling", "ops", {"words": "rolled back ghost"})
    assert (await drives.respond({"drive": "ask-10", "kind": "log", "subject": "", "data": {"text": "rolled back ghost"}}))["events"] == []
    del orig_persist

    # Unrelated reads run cleanly concurrently with search.
    res_search, res_show, res_spend = await asyncio.gather(
        drives.respond({"drive": "ask-10", "kind": "log", "subject": "", "data": {"text": "imported needle alpha"}}),
        drives.respond({"drive": "ask-20", "kind": "show", "subject": "ask-20"}),
        drives.respond({"drive": "ask-20", "kind": "spend", "subject": ""}),
    )
    assert [e["seq"] for e in res_search["events"]] == [101]
    assert res_show["id"] == "ask-20" and res_spend["dollars"] == 60.0

    # Caller restriction: local read refuses remote run; remote (local=False) allows it.
    assert "remote run" in ro.read_request(drives_db, "show", "ask-10", {"run": "run-11"}, drive="ask-10")["refused"]
    assert ro.read_request(drives_db, "show", "ask-10", {"run": "run-11"}, local=False, drive="ask-10")["id"] == "ask-10"

    # Direct CLI & dashboard spend reads match writer transfer-day adjustments and local Pacific midnight expiry.
    s_a = reopened.load("ask-10")
    ro_before = ro.read_request(drives_db, "spend", "", {}, now=before_mid, drive="ask-10")
    ro_after = ro.read_request(drives_db, "spend", "", {}, now=after_mid, drive="ask-10")
    assert ro_before["ceilings"] == spend.summary(s_a, before_mid)["ceilings"]
    assert ro_after["ceilings"] == spend.summary(s_a, after_mid)["ceilings"]
    assert ro_before["ceilings"]["other"][1] < ro_after["ceilings"]["other"][1]
    assert ro.read_request(drives_db, "spend", "ask-10", {}, now=before_mid, drive="ask-10") == spend.scoped(s_a, "ask-10", before_mid)
    assert ro.read_request(drives_db, "spend", "ask-10", {}, now=after_mid, drive="ask-10") == spend.scoped(s_a, "ask-10", after_mid)
    ro_store = log.DriveLog(drives_db, readonly=True)
    try:
        sl = ro_store.of("ask-10")
        with sl.snapshot() as seq_n:
            assert web._load_project(sl, seq_n, before_mid, "ask-10", isolated=True)["cost"]["ceilings"] == ro_before["ceilings"]
            assert web._load_project(sl, seq_n, after_mid, "ask-10", isolated=True)["cost"]["ceilings"] == ro_after["ceilings"]
        # Verify drive_work_rows uses indexed selection (subjects_work) and show LANE --list uses indexed selection.
        traced: list[str] = []
        ro_store.db.set_trace_callback(traced.append)
        try:
            sl.drive_work_rows()
            ro.read_db(ro_store.db, "show", "lane-shared", {"list": True}, now=before_mid, drive="ask-10")
        finally:
            ro_store.db.set_trace_callback(None)
        work_sql = next(s for s in traced if "needs.node" in s)
        list_sql = next(s for s in traced if "$.lane" in s and "union" in s.lower())
        assert any("subjects_work" in r[3] for r in ro_store.db.execute(f"explain query plan {work_sql}"))
        list_eqp = " ".join(r[3] for r in ro_store.db.execute(f"explain query plan {list_sql}"))
        assert "subjects_lane" in list_eqp and "subjects_ask" in list_eqp and "subjects_about" in list_eqp
    finally:
        ro_store.db.close()

    # Real CLI subprocess reads directly via mode=ro with CCU_DRIVE and no ccu.sock.
    env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {
        "XDG_STATE_HOME": str(state_root),
        "CCU_DRIVE": "ask-10",
    }
    proc = subprocess.run(
        [sys.executable, "-c", "import ccu; ccu.main()", "show", "lane-shared", "--list"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0 and "ask-10" in json.loads(proc.stdout) and "ask-11" in json.loads(proc.stdout)
    assert "ask-20" not in json.loads(proc.stdout)

    for d in drives.daemons.values():
        if d.timer is not None:
            d.timer.cancel()
        for t in list(d.running):
            t.cancel()
    reopened.db.close()
    store.db.close()


@pytest.mark.anyio
@pytest.mark.parametrize("stall_at", ["apply", "save"])
async def test_paused_writer_never_blocks_cli_or_dashboard_reads_on_selected_or_other_drive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stall_at: str
) -> None:
    state_root = tmp_path / "state"
    home = state_root / "cc-unichat"
    home.mkdir(parents=True)
    db_path = home / "log.db"

    async def noop(*_: Any) -> None:
        return None

    store = log.DriveLog(db_path)
    drives = Drives(store, dict.fromkeys(("react", "judge", "run.start", "publish", "title"), noop), now=lambda: 100.0)
    channel = web.Web(drives)
    entered, release = threading.Event(), threading.Event()
    da, db = drives.open("drive-a"), drives.open("drive-b")
    try:
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.asked", "lane-a", {"text": "drive a"})
        ask_a = f"ask-{da.state.seq}"
        da.submit("ask.title", ask_a, {"title": "Before title"})
        da.submit("task", ask_a, {"brief": "work a", "needs": {"node": "work"}})

        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("lane.asked", "lane-b", {"text": "drive b"})
        ask_b = f"ask-{db.state.seq}"
        db.submit("ask.title", ask_b, {"title": "Other drive"})
        db.submit("task", ask_b, {"brief": "work b", "needs": {"node": "work"}})
        pre_seq_a = da.state.seq

        [url] = await channel.listen(0)
        port = int(url.rsplit(":", 1)[1].rstrip("/"))

        if stall_at == "apply":
            orig_reduce = log.reduce

            def stalled_reduce(state: State, event: Any) -> Any:
                if event.kind == "ask.title" and event.data.get("title") == "After title":
                    entered.set()
                    assert release.wait(5.0)
                return orig_reduce(state, event)

            monkeypatch.setattr(log, "reduce", stalled_reduce)
        else:
            orig_persist = da.log.persist

            def stalled_persist(before: State, after: State, sent: Any, **kw: Any) -> None:
                if after.subjects.get(ask_a) and after[ask_a].title == "After title":
                    entered.set()
                    assert release.wait(5.0)
                orig_persist(before, after, sent, **kw)

            monkeypatch.setattr(da.log, "persist", stalled_persist)

        def cli_run(drive_id: str, *argv: str) -> str:
            env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {
                "XDG_STATE_HOME": str(state_root),
                "CCU_DRIVE": drive_id,
            }
            p = subprocess.run(
                [sys.executable, "-c", "import ccu; ccu.main()", *argv],
                env=env,
                capture_output=True,
                text=True,
                timeout=10.0,
            )
            assert p.returncode == 0, p.stderr
            return p.stdout

        def sync_get(path: str, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
            import socket

            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                hdr = "".join(f"{k}: {v}\r\n" for k, v in (headers or {}).items())
                sock.sendall(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n{hdr}\r\n".encode())
                chunks: list[bytes] = []
                while chunk := sock.recv(65536):
                    chunks.append(chunk)
            head, _, body = b"".join(chunks).partition(b"\r\n\r\n")
            return int(head.split(b" ", 2)[1]), body

        def sync_sse_first(path: str) -> tuple[int, dict[str, Any]]:
            import socket

            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                sock.sendall(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
                raw = b""
                while b"\r\n\r\n" not in raw:
                    raw += sock.recv(4096)
                _, _, tail = raw.partition(b"\r\n\r\n")
                dec, buf = zlib.decompressobj(31), b""
                if tail:
                    buf += dec.decompress(tail)
                while b"\n\n" not in buf:
                    buf += dec.decompress(sock.recv(65536))
            frame = buf.split(b"\n\n", 1)[0].decode().splitlines()
            return int(frame[0].split(": ", 1)[1]), json.loads(frame[1].split(": ", 1)[1])

        probe_err: list[BaseException] = []
        probe_done = threading.Event()

        def probe_while_stalled() -> None:
            try:
                assert entered.wait(5.0)
                # Real CLI reads succeed with no ccu.sock while writer loop is stalled on BOTH selected and other drive.
                assert json.loads(cli_run("drive-a", "show", ask_a))["title"] == "Before title"
                assert json.loads(cli_run("drive-b", "show", ask_b))["title"] == "Other drive"
                assert "Before title" in cli_run("drive-a", "log", "--text", "Before title")
                assert json.loads(cli_run("drive-a", "spend", "--json"))["dollars"] == 0.0
                assert json.loads(cli_run("drive-b", "spend", "--json"))["dollars"] == 0.0

                # Dashboard reads on independent ccu-web-reader succeed while writer loop is stalled on BOTH drives.
                assert sync_get(f"/api/item/{ask_a}?drive=drive-a")[0] == 403
                code_a, body_a = sync_get(f"/api/item/{ask_a}?drive=drive-a", {"X-CCU-Token": channel.token})
                code_b, body_b = sync_get(f"/api/item/{ask_b}?drive=drive-b", {"X-CCU-Token": channel.token})
                assert code_a == 200 and json.loads(body_a)["title"] == "Before title"
                assert code_b == 200 and json.loads(body_b)["title"] == "Other drive"
                assert sync_get("/history?drive=drive-a")[0] == 200
                assert sync_get("/history?drive=drive-b")[0] == 200
                sse_seq_a, sse_a = sync_sse_first("/stream?drive=drive-a")
                _, sse_b = sync_sse_first("/stream?drive=drive-b")
                assert sse_seq_a == pre_seq_a and sse_a["view"]["asks"][ask_a]["title"] == "Before title"
                assert ask_b not in sse_a["view"]["asks"] and sse_b["view"]["asks"][ask_b]["title"] == "Other drive"
            except BaseException as exc:
                probe_err.append(exc)
            finally:
                release.set()
                probe_done.set()

        pt = threading.Thread(target=probe_while_stalled, daemon=True)
        pt.start()
        # Block the actual writer event loop inside apply or save until probe finishes and sets release.
        da.submit("ask.title", ask_a, {"title": "After title"})
        assert await asyncio.to_thread(probe_done.wait, 5.0)
        assert not probe_err, probe_err

        # Post-commit state is immediately visible to both CLI and dashboard.
        assert json.loads(await asyncio.to_thread(cli_run, "drive-a", "show", ask_a))["title"] == "After title"
        code_post, body_post = await http_get(port, f"/api/item/{ask_a}?drive=drive-a", {"X-CCU-Token": channel.token})
        assert code_post == 200 and json.loads(body_post)["title"] == "After title"
        sse_seq_post, sse_post = await sse_first(port, "/stream?drive=drive-a")
        assert sse_seq_post == da.state.seq and sse_seq_post > pre_seq_a
        assert sse_post["view"]["asks"][ask_a]["title"] == "After title"
    finally:
        release.set()
        await channel.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_context_ingestion_scopes_additions_removals_and_wakeups_to_owning_drive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, clone = init_docs_repo(tmp_path)
    for proj, name in (("proj-a", "CH01-a.md"), ("proj-b", "CH01-b.md")):
        (clone / f"context/{proj}/plans").mkdir(parents=True)
        body = f"---\nid: CH01\nkind: chunk\nstatus: open\n---\n# {proj}\n"
        (clone / f"context/{proj}/plans/{name}").write_text(body)
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed two projects")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)

    woke: list[tuple[str, str]] = []

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        woke.append((effect.data.get("lane", ""), effect.data["run"]))
        return "run.started", effect.data["run"], {"host": "local", "pid": 1}

    async def noop(*_: Any) -> None:
        return None

    executors = {
        "context.read": context.read,
        "run.start": start_run,
        "run.follow": noop,
        "channel.create": noop,
        "publish": noop,
        "title": noop,
        "judge": noop,
        "react": noop,
    }
    store = log.DriveLog(tmp_path / "drives.db")
    drives = Drives(store, executors, now=lambda: 100.0)
    du, da, db = drives.open("drive-u"), drives.open("drive-a"), drives.open("drive-b")

    async def drain() -> None:
        while tasks := [t for d in drives.daemons.values() for t in d.running if not t.done()]:
            await asyncio.gather(*tasks)

    try:
        du.submit("lane.configured", "lane-u", {"channel": "C0"})
        da.submit("lane.configured", "lane-a", {"channel": "C1", "context": "o/docs:context/proj-a"})
        db.submit("lane.configured", "lane-b", {"channel": "C2", "context": "o/docs:context/proj-b"})
        await drain()
        assert [r.id for r in da.state.of(Record)] == ["proj-a/CH01"]
        assert [r.id for r in db.state.of(Record)] == ["proj-b/CH01"]
        assert list(du.state.of(Record)) == []

        (clone / "context/proj-a/rulings").mkdir(parents=True)
        (clone / "context/proj-a/lanes/lane-a").mkdir(parents=True)
        (clone / "context/proj-b/rulings").mkdir(parents=True)
        (clone / "context/proj-a/rulings/RL001-a.md").write_text(
            "---\nid: RL001\nkind: ruling\nstatus: ruled\nlane: lane-a\n---\n# Alpha rule\n> Alpha rule only\n"
        )
        (clone / "context/proj-a/lanes/lane-a/DV-lane-a-01.md").write_text(
            "---\nid: DV-lane-a-01\nkind: deviation\nstatus: open\ncites: [CH01:AC1]\nlane: lane-a\n---\n# Alpha dev\n"
        )
        (clone / "context/proj-a/plans/CH01-a.md").unlink()
        (clone / "context/proj-b/rulings/RL001-b.md").write_text(
            "---\nid: RL001\nkind: ruling\nstatus: ruled\nlane: lane-b\n---\n# Beta rule\n> Beta rule only\n"
        )
        git(clone, "add", "-A")
        git(clone, "commit", "-qm", "mixed commit one")
        git(clone, "push", "-qu", "origin", "HEAD")
        sha1 = git(clone, "rev-parse", "HEAD")

        # Unrelated drive first with a single record must not claim it or block the rightful owner.
        rl_a = {
            "id": "proj-a/RL001",
            "project": "proj-a",
            "kind": "ruling",
            "path": "context/proj-a/rulings/RL001-a.md",
            "title": "Alpha rule",
            "status": "ruled",
            "words": "Alpha rule only",
            "lane": "lane-a",
        }
        du.submit("context.indexed", "o/docs", {"commit": sha1, "records": [rl_a], "removed": []})
        assert list(du.state.of(Record)) == [] and list(du.state.of(Ruling)) == [] and woke == []

        # Repo-wide mixed context.indexed delivered to unrelated drive first, then both owners sharing o/docs.
        mixed = {
            "commit": sha1,
            "records": [
                rl_a,
                {
                    "id": "proj-a/DV-lane-a-01",
                    "project": "proj-a",
                    "kind": "deviation",
                    "path": "context/proj-a/lanes/lane-a/DV-lane-a-01.md",
                    "title": "Alpha dev",
                    "status": "open",
                    "cites": ["CH01:AC1"],
                    "lane": "lane-a",
                },
                {
                    "id": "proj-b/RL001",
                    "project": "proj-b",
                    "kind": "ruling",
                    "path": "context/proj-b/rulings/RL001-b.md",
                    "title": "Beta rule",
                    "status": "ruled",
                    "words": "Beta rule only",
                    "lane": "lane-b",
                },
            ],
            "removed": ["context/proj-a/plans/CH01-a.md"],
        }
        for target in (du, da, db):
            target.submit("context.indexed", "o/docs", mixed)
        await drain()
        assert list(du.state.of(Record)) == [] and list(du.state.of(Ruling)) == []
        assert {r.id for r in da.state.of(Record)} == {"proj-a/RL001", "proj-a/DV-lane-a-01"}
        assert {r.id for r in da.state.of(Ruling)} == {"ruling-proj-a/RL001"}
        assert da.state["proj-a/DV-lane-a-01"].wait == until("lane-a")
        assert {r.id for r in db.state.of(Record)} == {"proj-b/CH01", "proj-b/RL001"}
        assert {r.id for r in db.state.of(Ruling)} == {"ruling-proj-b/RL001"}
        assert [ln for ln, _ in woke] == ["lane-a"]
        assert store.owner("proj-a/RL001") == "drive-a" and store.owner("proj-b/RL001") == "drive-b"

        # Actual live merge ingestion: webhook.deliver -> context.merged -> context.read -> context.indexed.
        for d in (da, db):
            for r in list(d.state.live(Run)):
                d.submit("run.ended", r.id, {"outcome": "ok"})
        woke.clear()
        (clone / "context/proj-a/plans/CH02-a.md").write_text("---\nid: CH02\nkind: chunk\nstatus: open\n---\n# A2\n")
        (clone / "context/proj-b/plans/CH01-b.md").unlink()
        (clone / "context/proj-b/lanes/lane-b").mkdir(parents=True)
        (clone / "context/proj-b/lanes/lane-b/DV-lane-b-01.md").write_text(
            "---\nid: DV-lane-b-01\nkind: deviation\nstatus: open\ncites: [CH01:AC1]\nlane: lane-b\n---\n# Beta dev\n"
        )
        git(clone, "add", "-A")
        git(clone, "commit", "-qm", "mixed pr for both drives")
        git(clone, "push", "-qu", "origin", "HEAD")
        sha2 = git(clone, "rev-parse", "HEAD")
        merged_hook = {"event": "pull_request", "state": "merged", "head": sha2, "numbers": [11], "base": "main"}
        for target in (du, da, db):
            webhook.deliver(target, "o/docs", merged_hook, sha2)
        await drain()
        assert list(du.state.of(Record)) == [] and list(du.state.of(Ruling)) == []
        assert {r.id for r in da.state.of(Record)} == {"proj-a/RL001", "proj-a/DV-lane-a-01", "proj-a/CH02"}
        assert {r.id for r in db.state.of(Record)} == {"proj-b/RL001", "proj-b/DV-lane-b-01"}
        assert db.state["proj-b/DV-lane-b-01"].wait == until("lane-b")
        assert [ln for ln, _ in woke] == ["lane-b"]
        idx_a = [e for e in store.events("drive-a") if e.kind == "context.indexed"][-1].data
        idx_b = [e for e in store.events("drive-b") if e.kind == "context.indexed"][-1].data
        assert [r["id"] for r in idx_a["records"]] == ["proj-a/CH02"] and idx_a["removed"] == []
        assert [r["id"] for r in idx_b["records"]] == ["proj-b/DV-lane-b-01"]
        assert idx_b["removed"] == ["context/proj-b/plans/CH01-b.md"]

        # one_drive remains enforced: saving drive-a's Record into drive-b still aborts.
        store.db.execute("begin immediate")
        with pytest.raises(sqlite3.IntegrityError, match="another drive"), store.db:
            store.persist("drive-b", db.state, db.state.put(da.state["proj-a/RL001"]), {})
    finally:
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()
