from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import threading
import uuid
import zlib
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

import pytest

import ccu
from ccu import ro
from cc_unichat import cli, config, log, meta, pages, pi, reduce, spend, web
from cc_unichat.changes import APPROVE, Approval, Change, PastQueue
from cc_unichat.daemon import Daemon, Drives, PhysicalSlots
from cc_unichat.log import Log, StateError
from cc_unichat.model import OWNER, Ask, Decision, Effect, Hold, Lane, Post, Run, State, Task, Wait, until
from cc_unichat.spend import BUDGET, DEFAULT, Raise, scoped
from tests.cases import QUESTION, YES_NO
from tests.test_reduce import Story
from tests.test_web import frames


async def http_get_full(port: int, path: str, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        hdr = "".join(f"{k}: {v}\r\n" for k, v in (headers or {}).items())
        writer.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{hdr}\r\n".encode())
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), 5.0)
        head_raw, _, body = raw.partition(b"\r\n\r\n")
        lines = head_raw.decode("latin-1").split("\r\n")
        hdrs = {k.strip().lower(): v.strip() for k, _, v in (ln.partition(":") for ln in lines[1:] if ln)}
        return int(lines[0].split(" ", 2)[1]), hdrs, body
    finally:
        writer.close()


async def http_get(port: int, path: str, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
    code, _, body = await http_get_full(port, path, headers)
    return code, body


async def http_post_full(
    port: int, path: str, payload: Any, token: str | None = None, *, origin: str | None = None
) -> tuple[int, dict[str, str], bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        raw_body = json.dumps(payload).encode()
        hdrs = [f"Host: 127.0.0.1:{port}", "Content-Type: application/json", f"Content-Length: {len(raw_body)}"]
        if token is not None:
            hdrs.append(f"X-CCU-Token: {token}")
        if origin is None:
            hdrs.append(f"Origin: http://127.0.0.1:{port}")
        elif origin:
            hdrs.append(f"Origin: {origin}")
        writer.write((f"POST {path} HTTP/1.1\r\n" + "\r\n".join(hdrs) + "\r\n\r\n").encode() + raw_body)
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), 5.0)
        head_raw, _, body = raw.partition(b"\r\n\r\n")
        lines = head_raw.decode("latin-1").split("\r\n")
        rh = {k.strip().lower(): v.strip() for k, _, v in (ln.partition(":") for ln in lines[1:] if ln)}
        return int(lines[0].split(" ", 2)[1]), rh, body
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
        if lid == "lane-a" and effect.data["role"] == "job":
            a_started.set()
        if lid == "lane-b" and effect.data["role"] == "job":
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
    drives = Drives(store, executors, now=lambda: clock[0], slots=PhysicalSlots(local=4, jobs=1))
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
        da.submit("task", da_ask, {"brief": "job a1", "role": "job", "needs": {"command": "echo a1", "host": "box"}})
        job_a_task = f"task-{da.state.seq}"
        run_a = next(r.id for r in da.state.live(Run) if r.about == job_a_task)
        await asyncio.wait_for(a_started.wait(), 1.0)

        # Drive B shares the single physical job slot: its job waits until Drive A releases, with zero visibility.
        db.submit("budget.configured", BUDGET, cfg)
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit(
            "drive.started",
            "lane-b",
            {"drive": {"deliverable": "Beta ranking", "items": [{"id": "w1", "worker": "builder", "brief": "b1"}]}},
        )
        db_ask = next(a.id for a in db.state.live(Ask) if a.mail)
        db_task = next(t.id for t in db.state.live(Task) if t.ask == db_ask)
        db.submit("task", db_ask, {"brief": "job b1", "role": "job", "needs": {"command": "echo b1", "host": "box"}})
        job_b_task = f"task-{db.state.seq}"
        run_b = next(r.id for r in db.state.live(Run) if r.about == job_b_task)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not b_started.is_set() and run_a not in db.state.subjects and da_ask not in db.state.subjects
        assert db.state[run_b].held is not None and not (db.state[run_b].wait.until & {run_a, "drive-a"})

        # Finish Drive A's run at $1.00 (its full ceiling): frees physical job slot for Drive B immediately.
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

    # Direct CLI & dashboard spend reads match writer own ceilings, no meta fallback, and local Pacific midnight reset.
    s_a, s_b = reopened.load("ask-10"), reopened.load("ask-20")
    ro_before = ro.read_request(drives_db, "spend", "", {}, now=before_mid, drive="ask-10")
    ro_after = ro.read_request(drives_db, "spend", "", {}, now=after_mid, drive="ask-10")
    ro_b_before = ro.read_request(drives_db, "spend", "", {}, now=before_mid, drive="ask-20")
    ro_b_after = ro.read_request(drives_db, "spend", "", {}, now=after_mid, drive="ask-20")
    assert ro_before["ceilings"] == spend.summary(s_a, before_mid)["ceilings"] == {
        "incident": [0.0, 100.0], "priority": [0.0, 200.0], "other": [10.0, 100.0],
    }
    assert ro_after["ceilings"] == spend.summary(s_a, after_mid)["ceilings"]
    assert spend.ceiling(s_a, "meta", before_mid) == 0.0 and "meta" not in ro_before["ceilings"]
    assert ro_b_before["ceilings"] == spend.summary(s_b, before_mid)["ceilings"] == {
        "incident": [0.0, 100.0], "priority": [0.0, 200.0], "other": [60.0, 100.0],
    }
    assert ro_b_after["ceilings"] == spend.summary(s_b, after_mid)["ceilings"] == {
        "incident": [0.0, 100.0], "priority": [0.0, 200.0], "other": [0.0, 100.0],
    }
    assert ro.read_request(drives_db, "spend", "ask-10", {}, now=before_mid, drive="ask-10") == spend.scoped(s_a, "ask-10", before_mid)
    assert ro.read_request(drives_db, "spend", "ask-10", {}, now=after_mid, drive="ask-10") == spend.scoped(s_a, "ask-10", after_mid)
    ro_store = log.DriveLog(drives_db, readonly=True)
    try:
        sl, sl_b = ro_store.of("ask-10"), ro_store.of("ask-20")
        with sl.snapshot() as seq_n:
            assert web._load_project(sl, seq_n, before_mid, "ask-10", isolated=True)["cost"]["ceilings"] == ro_before["ceilings"]
            assert web._load_project(sl, seq_n, after_mid, "ask-10", isolated=True)["cost"]["ceilings"] == ro_after["ceilings"]
        with sl_b.snapshot() as seq_n:
            got_b_before = web._load_project(sl_b, seq_n, before_mid, "ask-20", isolated=True)["cost"]["ceilings"]
            got_b_after = web._load_project(sl_b, seq_n, after_mid, "ask-20", isolated=True)["cost"]["ceilings"]
            assert got_b_before == ro_b_before["ceilings"] and got_b_after == ro_b_after["ceilings"]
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
                code_l, body_l = sync_get("/api/drives")
                code_d, body_d = sync_get("/api/drives/drive-a")
                assert code_l == 200 and {d["id"] for d in json.loads(body_l)["drives"]} == {"drive-a", "drive-b"}
                assert code_d == 200 and json.loads(body_d)["name"] == "Before title"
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


def _persist_subjects(store: log.DriveLog, drive_id: str, *subjects: Any, seq_at: int | None = None) -> None:
    dm_state = store.load(drive_id)
    after = dm_state.put(*subjects)
    if seq_at is not None:
        after = State(after.subjects, seq_at)
    store.of(drive_id).persist(dm_state, after, {})


def _choice_doc(title: str, options: list[dict[str, Any]], **extra: Any) -> dict[str, Any]:
    blocks: list[dict[str, Any]] = []
    if intro := extra.pop("intro", None):
        blocks.append({"kind": "text", "text": intro})
    if tbl := extra.pop("table", None):
        blocks.append(tbl)
    opt_blk: dict[str, Any] = {"kind": "options", "options": options}
    if rec := extra.pop("recommended", None):
        opt_blk["recommended"] = rec
    if reason := extra.pop("reason", None):
        opt_blk["reason"] = reason
    blocks.append(opt_blk)
    return {"title": title, "blocks": blocks}


@pytest.mark.anyio
async def test_board_scoped_wal_reads_split_pages_links_progress_approvals_and_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(*_: Any) -> None:
        return None

    store = log.DriveLog(tmp_path / "drives.db")
    clock = [1_700_010_000.0]
    drives = Drives(store, dict.fromkeys(("react", "judge", "run.start", "publish", "title"), noop), now=lambda: clock[0], slots=PhysicalSlots())
    da = drives.open("drive:a")
    db = drives.open("drive-b")
    dp = drives.open("drive-p")
    for dm in drives.daemons.values():
        dm.ready = True
    channel = web.Web(drives)
    try:
        # Drive A: root+sub asks, card table+intro, equal-label IDs, split page, progress, running/work, PR approval + non-drive PR.
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.asked", "lane-a", {"text": "Root ask A"})
        ask_a = f"ask-{da.state.seq}"
        da.submit("ask.title", ask_a, {"title": "Alpha storage"})
        da.submit("lane.asked", "lane-a", {"text": "Subordinate follow-up", "parent": ask_a})
        ask_sub = f"ask-{da.state.seq}"

        doc_a1 = _choice_doc(
            "Retry policy?",
            [
                {"id": "opt-east", "label": "Retry", "detail": "Fast east edge"},
                {"id": "opt-west", "label": "Retry", "detail": "Safe west edge", "cost": "$12/mo"},
                {"id": "opt-hold", "label": "Pause"},
            ],
            intro="Compare {https://card-note.example/1|Card brief} before picking.",
            table={
                "kind": "table",
                "title": "Latency table",
                "text": "Measured across two regions.",
                "columns": ["Choice", "P95"],
                "rows": [["Retry", "18 ms"], ["Pause", "0 ms"]],
            },
            recommended="Retry",
            reason="Lower tail latency",
        )
        da.submit("decide", ask_a, {"doc": doc_a1})
        d1 = f"dec-{da.state.seq}"
        da.submit("decide", ask_sub, {"doc": _choice_doc("Sub choice?", [{"label": "Opt X"}, {"label": "Opt Y"}])})
        d2 = f"dec-{da.state.seq}"

        trial_sentinel = "TRIAL_SECRET_APPLET_BYTES_991"
        logs_url = "https://logs.example.test/run-42"
        same_ref_dec = web.Decision(id="dec-900", wait=None, ask=ask_a, lane="lane-a", doc=_choice_doc("Baseline?", [{"label": "Keep"}]), answer="Keep", answered_at=99.0, answer_seq=1)
        same_ref_page = pages.Page(id="page-dec-900", wait=None, about="dec-900", lane="lane-a", title="Baseline spec", at=100.0, blocks=({"kind": "text", "text": "Baseline"},))
        page_d1 = pages.Page(
            id=f"page-{d1}",
            wait=None,
            about=d1,
            lane="lane-a",
            title="Retry details",
            at=101.0,
            head={"summary": "Detailed walkthrough with {https://logs.example.test/run-42|View logs}", "glance": {"status": "Ready", "next": "Pick region"}},
            blocks=(
                {"kind": "custom", "html": f"<div>{trial_sentinel}</div>"},
                {"kind": "text", "text": "See {page-dec-900|Baseline spec} and {page-dec-other|Foreign}."},
                {"kind": "links", "title": "Refs", "items": [{"label": "Logs", "target": logs_url}, {"label": "Baseline", "target": "page-dec-900"}]},
            ),
        )
        t_work = Task(
            id="task-work-a",
            wait=until(d1),
            ask=ask_a,
            lane="lane-a",
            brief="Build index",
            title="Build index",
            advances="Fast lookup",
            role="implement",
            needs={"node": "work", "order": 1, "criteria": [{"check": "c1", "text": "INTERNAL_REVIEW_TEXT_DO_NOT_SHIP_1"}, {"text": "INTERNAL_REVIEW_TEXT_DO_NOT_SHIP_2"}]},
        )
        t_check = Task(
            id="task-chk-a",
            wait=None,
            ask=ask_a,
            lane="lane-a",
            brief="check",
            outcome="ok",
            needs={"node": "check", "work": "task-work-a", "check_id": "c1"},
        )
        run_a = Run(id="run-a1", wait=OWNER, role="builder", about="task-work-a", lane="lane-a", model="sonnet", started=1_700_009_500.0, title="Building index")
        head_a = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2"
        app_a = f"acme/alpha#7@{head_a[:7]}"
        ch_a = Change(id="acme/alpha#7", wait=OWNER, repo="acme/alpha", number=7, ask=ask_a, lane="lane-a", head=head_a, active=100.0, read=head_a, title="Ship alpha PR", verdict="green", approval=app_a)
        ap_a = Approval(id=app_a, wait=OWNER, ask=ask_a, lane="lane-a", doc=_choice_doc("Approve", [{"label": "Merge"}]), change="acme/alpha#7")
        # Unrelated non-drive PR (ask=None) must be excluded from approvals and lane approval GET.
        head_unrel = "bbbbbbb000000000000000000000000000000000"
        app_unrel = f"acme/other#9@{head_unrel[:7]}"
        ch_unrel = Change(id="acme/other#9", wait=OWNER, repo="acme/other", number=9, ask=None, lane="lane-a", head=head_unrel, active=100.0, read=head_unrel, title="Unrelated PR", approval=app_unrel)
        ap_unrel = Approval(id=app_unrel, wait=OWNER, ask=None, lane="lane-a", doc=_choice_doc("Approve", [{"label": "Merge"}]), change="acme/other#9")
        _persist_subjects(store, "drive:a", replace(da.state["lane-a"], title="Alpha lane"), same_ref_dec, same_ref_page, page_d1, t_work, t_check, run_a, ch_a, ap_a, ch_unrel, ap_unrel)
        da.state = store.load("drive:a")

        # Drive B: separate drive, no progress criteria (unknown -> None), cross-drive page.
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("lane.asked", "lane-b", {"text": "Root ask B"})
        ask_b = f"ask-{db.state.seq}"
        db.submit("ask.title", ask_b, {"title": "Beta ranking"})
        db.submit("decide", ask_b, {"doc": _choice_doc("Beta choice?", [{"label": "B1"}, {"label": "B2"}])})
        db_dec = f"dec-{db.state.seq}"
        _persist_subjects(store, "drive-b", pages.Page(id="page-dec-other", wait=None, about=db_dec, lane="lane-b", title="Foreign page", at=100.0, blocks=({"kind": "text", "text": "Foreign"},)))
        db.state = store.load("drive-b")

        # Drive P: paused drive (inert to writes, shown as paused/inactive).
        dp.submit("lane.configured", "lane-p", {"channel": "C3"})
        dp.submit("lane.asked", "lane-p", {"text": "Paused drive"})
        ask_p = f"ask-{dp.state.seq}"
        dp.submit("ask.title", ask_p, {"title": "Paused work"})
        for dm in drives.daemons.values():
            while dm.running:
                await asyncio.gather(*list(dm.running), return_exceptions=True)
        store.pause("drive-p")

        # Archive C: closed inert archive (excluded from /api/drives list, readable separately at /api/drives/archive-c).
        arc_ask = Ask(id="archive-c", wait=None, words="Closed drive", source="C4/1.0", lane="lane-c", title="Archived drive", title_digest="manual")
        arc_lane = Lane(id="lane-c", wait=None, channel="C4", title="Archive lane")
        arc_dec = web.Decision(id="dec-901", wait=None, ask="archive-c", lane="lane-c", doc=_choice_doc("Old choice?", [{"label": "Done"}]), answer="Done", answered_at=1_700_000_000.0, answer_seq=5)
        store.of("archive-c").persist(State(), State({s.id: s for s in (arc_ask, arc_lane, arc_dec)}, 10), {})
        store.db.execute("insert or replace into state values('archive-c', 'inert', '1')")

        [url] = await channel.listen(0)
        port = int(url.rsplit(":", 1)[1].rstrip("/"))

        # Trace independent ccu-web-reader SQL and DriveSlice.of calls to prove zero scans & drive isolation.
        sql_log: list[str] = []
        opened_drives: list[str] = []
        assert channel._ro_store is not None and channel._loop is not None
        orig_of = channel._ro_store.of
        monkeypatch.setattr(channel._ro_store, "of", lambda did: (opened_drives.append(did), orig_of(did))[1])
        done_trace = threading.Event()
        channel._loop.call_soon_threadsafe(lambda: (channel._ro_store.db.set_trace_callback(sql_log.append), done_trace.set()))
        assert await asyncio.to_thread(done_trace.wait, 5.0)

        # 1. Board HTML shell token substitution & 3 shared assets (no-store; no token in assets).
        code_h, hdrs_h, body_h = await http_get_full(port, "/")
        assert code_h == 200 and "text/html" in hdrs_h["content-type"]
        assert hdrs_h["cache-control"] == "no-store" and "content-security-policy" in hdrs_h
        assert f'<meta name="ccu-token" content="{channel.token}">'.encode() in body_h
        assert b"{{token}}" not in body_h
        for asset in ("/index.html", "/app.js", "/styles.css"):
            c_a, h_a, b_a = await http_get_full(port, asset)
            assert c_a == 200 and h_a["cache-control"] == "no-store"
            if asset != "/index.html":
                assert channel.token.encode() not in b_a
        for blocked in ("/page-blocks.js", "/trial-runtime.js", "/applet-preview.js", "/../pyproject.toml", "/no-such-file"):
            c_b, h_b, _ = await http_get_full(port, blocked)
            assert c_b == 404 and h_b["cache-control"] == "no-store"

        # 2. GET /api/drives: summaries only, ZERO events table reads, archive excluded, paused drive inactive.
        sql_log.clear()
        code_l, hdrs_l, raw_l = await http_get_full(port, "/api/drives")
        assert code_l == 200 and hdrs_l["cache-control"] == "no-store"
        assert not any("from events" in q.lower() for q in sql_log), sql_log
        listed = {d["id"]: d for d in json.loads(raw_l)["drives"]}
        assert set(listed) == {"drive:a", "drive-b", "drive-p"}
        assert listed["drive:a"]["name"] == "Alpha storage" and listed["drive:a"]["state"] == "waiting on you" and listed["drive:a"]["waiting"] == 2 and listed["drive:a"]["active"] is True
        assert listed["drive-p"]["state"] == "paused" and listed["drive-p"]["active"] is False

        # 3. GET /api/drives/drive%3Aa: touches ONLY drive:a, split page, card table+intro, equal-label IDs, compact progress, no trial bytes.
        sql_log.clear()
        opened_drives.clear()
        code_a, hdrs_a, raw_a = await http_get_full(port, "/api/drives/drive%3Aa")
        assert code_a == 200 and hdrs_a["cache-control"] == "no-store"
        assert trial_sentinel.encode() not in raw_a
        assert b"INTERNAL_REVIEW_TEXT_DO_NOT_SHIP" not in raw_a
        assert set(opened_drives) == {"drive:a"}, opened_drives
        det_a = json.loads(raw_a)
        assert [d["id"] for d in det_a["decisions"]] == [d1, d2]
        dec1, dec2 = det_a["decisions"]
        assert dec1["options"] == [{"id": "opt-east", "label": "Retry"}, {"id": "opt-west", "label": "Retry"}, {"id": "opt-hold", "label": "Pause"}]
        assert dec1["recommended"] == "Retry" and dec1["revision"] == web.decision_revision(da.state[d1])
        assert not ({"page_blocks", "story", "glance"} & set(dec1))
        assert dec1["card_blocks"][0] == {"kind": "text", "text": "Compare {https://card-note.example/1|Card brief} before picking."}
        assert dec1["card_blocks"][1]["title"] == "Latency table" and dec1["card_blocks"][1]["text"] == "Measured across two regions."
        assert dec1["links"] == {"https://card-note.example/1": "https://card-note.example/1"}
        assert dec2["links"] == {} and dec2["page_content_url"] is None and dec2["page_url"] is None
        assert dec1["page_url"] == f"/api/pages/page-{d1}"
        assert dec1["page_content_url"].startswith(f"/api/drives/drive%3Aa/pages/page-{d1}/")
        assert det_a["progress"] == {"proven": 1, "remaining": 1}
        assert len(det_a["running"]) == listed["drive:a"]["running_count"]
        assert all(set(r) == {"id", "title", "about", "role", "model", "started"} for r in det_a["running"])
        assert {"id": "run-a1", "title": "Building index", "about": "task-work-a", "role": "builder", "model": "sonnet", "started": 1_700_009_500.0} in det_a["running"]
        assert det_a["work"] == [{"id": "task-work-a", "title": "Build index", "status": "working"}]
        # Head-bound approval stays in approvals only (rail list omits change_detail); unrelated non-drive PR excluded.
        assert [a["id"] for a in det_a["approvals"]] == ["acme/alpha#7"]
        assert "change_detail" not in det_a["approvals"][0]
        assert all(d["id"] != app_a for d in det_a["decisions"])

        # 4. Split immutable page GET: exact SHA-256 of UTF-8 bytes, immutable cache header only on 200, logs link survives split, cross-drive denied, stale hash 404 no-store.
        old_page_url = dec1["page_content_url"]
        old_sha = old_page_url.rsplit("/", 1)[1]
        c_p, h_p, b_p = await http_get_full(port, old_page_url)
        assert c_p == 200 and h_p["content-type"].startswith("application/json")
        assert h_p["cache-control"] == "private, max-age=31536000, immutable"
        assert hashlib.sha256(b_p).hexdigest() == old_sha
        p_json = json.loads(b_p)
        assert set(p_json) == {"page_blocks", "story", "glance", "links"}
        assert trial_sentinel in json.dumps(p_json["page_blocks"])
        assert p_json["links"] == {
            logs_url: logs_url,
            "page-dec-900": "/api/pages/page-dec-900",
            "page-dec-other": None,
        }
        assert "https://card-note.example/1" not in p_json["links"]
        # Cross-drive page request and malformed/wrong hash return 404 no-store.
        c_x, h_x, _ = await http_get_full(port, f"/api/drives/drive-b/pages/page-{d1}/{old_sha}")
        assert c_x == 404 and h_x["cache-control"] == "no-store"
        c_bad, h_bad, _ = await http_get_full(port, f"/api/drives/drive%3Aa/pages/page-{d1}/{'0' * 64}")
        assert c_bad == 404 and h_bad["cache-control"] == "no-store"
        # Existing page_url stays HTML with no-store.
        c_ph, h_ph, b_ph = await http_get_full(port, dec1["page_url"])
        assert c_ph == 200 and "text/html" in h_ph["content-type"] and h_ph["cache-control"] == "no-store" and b"Retry details" in b_ph

        # Mutate page bytes -> old hash MUST return 404 no-store, new hash returns 200 immutable.
        _persist_subjects(store, "drive:a", replace(page_d1, head={"summary": "Updated summary", "glance": {"status": "Updated", "next": "Ship"}}))
        c_stale, h_stale, _ = await http_get_full(port, old_page_url)
        assert c_stale == 404 and h_stale["cache-control"] == "no-store"
        det_a_new = json.loads((await http_get(port, "/api/drives/drive%3Aa"))[1])
        new_page_url = det_a_new["decisions"][0]["page_content_url"]
        assert new_page_url != old_page_url
        c_np, h_np, b_np = await http_get_full(port, new_page_url)
        assert c_np == 200 and h_np["cache-control"] == "private, max-age=31536000, immutable"
        assert hashlib.sha256(b_np).hexdigest() == new_page_url.rsplit("/", 1)[1] and json.loads(b_np)["story"] == "Updated summary"

        # 5. Selected lane approval GET routed before generic detail + drive/lane/head/non-drive checks.
        c_ap, h_ap, b_ap = await http_get_full(port, f"/api/drives/drive%3Aa/lanes/lane-a/approval?id={quote(app_a, safe='')}")
        assert c_ap == 200 and h_ap["cache-control"] == "no-store"
        assert json.loads(b_ap) == {
            "drive_id": "drive:a",
            "lane_id": "lane-a",
            "lane_title": "Alpha lane",
            "id": "acme/alpha#7",
            "title": "Ship alpha PR",
            "head": head_a,
            "checks": "green",
            "approval": app_a,
            "actions": ["approve"],
            "change_detail": {
                "title": "Ship alpha PR",
                "body": "",
                "sections": {"title": "Ship alpha PR"},
                "files": [],
                "checks": {},
                "base": "",
                "branch": "",
                "url": "https://github.com/acme/alpha/pull/7",
                "recommended": None,
                "reason": None,
            },
            "links": {},
        }
        for bad_ap in (
            f"/api/drives/drive%3Aa/lanes/wrong-lane/approval?id={quote(app_a, safe='')}",
            f"/api/drives/drive-b/lanes/lane-a/approval?id={quote(app_a, safe='')}",
            f"/api/drives/drive%3Aa/lanes/lane-a/approval?id={quote(app_unrel, safe='')}",
            "/api/drives/drive%3Aa/lanes/lane-a/approval",
        ):
            c_ba, h_ba, _ = await http_get_full(port, bad_ap)
            assert c_ba == 404 and h_ba["cache-control"] == "no-store", bad_ap

        # 6. Drive B missing progress is None (unknown, not zero); closed archive C readable separately.
        det_b = json.loads((await http_get(port, "/api/drives/drive-b"))[1])
        assert det_b["progress"] is None and [d["id"] for d in det_b["decisions"]] == [db_dec]
        c_arc, h_arc, b_arc = await http_get_full(port, "/api/drives/archive-c")
        assert c_arc == 200 and h_arc["cache-control"] == "no-store"
        det_arc = json.loads(b_arc)
        assert det_arc["active"] is False and det_arc["state"] == "done" and det_arc["past_decisions"][0]["id"] == "dec-901"

        # 7. Fresh results immediately after daemon updates (answer + option reorder) and bounded history.
        d2_ids_before = {o["label"]: o["id"] for o in dec2["options"]}
        da.submit("decision.answered", d1, {"answer": "Retry", "source": "web"})
        da.submit("decide", ask_sub, {"replaces": d2, "doc": _choice_doc("Sub choice?", [{"label": "Opt Y"}, {"label": "Opt X"}])})
        det_after = json.loads((await http_get(port, "/api/drives/drive%3Aa"))[1])
        assert [d["id"] for d in det_after["decisions"]] == [d2]
        assert {o["label"]: o["id"] for o in det_after["decisions"][0]["options"]} == d2_ids_before
        assert det_after["decisions"][0]["revision"] != dec2["revision"]
        assert det_after["past_decisions"][0]["id"] == d1 and det_after["past_decisions"][0]["answer"] == "Retry"
        monkeypatch.setattr(web, "PAGE", 2)
        det_bounded = json.loads((await http_get(port, "/api/drives/drive%3Aa"))[1])
        assert len(det_bounded["history"]) == 2 and det_bounded["history_more"] is not None
    finally:
        await channel.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_tailnet_owner_only_reads_gate_all_board_endpoints_before_routing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(*_: Any) -> None:
        return None

    store = log.DriveLog(tmp_path / "drives.db")
    drives = Drives(store, dict.fromkeys(("react", "judge", "run.start", "publish", "title"), noop), now=lambda: 1_700_010_000.0, slots=PhysicalSlots())
    da = drives.open("drive-a")
    da.ready = True
    ch = web.Web(drives, owner="owner@example.invalid")
    da.submit("lane.configured", "lane-a", {"channel": "C1"})
    da.submit("lane.asked", "lane-a", {"text": "Secret drive"})
    ask_a = f"ask-{da.state.seq}"
    da.submit("decide", ask_a, {"doc": _choice_doc("Secret Choice?", [{"label": "Alpha"}, {"label": "Beta"}])})
    d1 = f"dec-{da.state.seq}"
    while da.running:
        await asyncio.gather(*list(da.running), return_exceptions=True)
    run_path = tmp_path / "run-a.jsonl"
    run_path.write_text(json.dumps({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "t1", "content": "step-secret"}]}}) + "\n")
    head = "c1c2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2"
    app_id = f"acme/repo#3@{head[:7]}"
    _persist_subjects(
        store,
        "drive-a",
        pages.Page(id=f"page-{d1}", wait=None, about=d1, lane="lane-a", title="Secret Page", at=100.0, blocks=({"kind": "custom", "html": "<p>secret-applet</p>"},)),
        Run(id="run-a", wait=OWNER, role="builder", about=ask_a, lane="lane-a", host="remote", workspace="pool-a", stream=str(run_path)),
        Change(id="acme/repo#3", wait=OWNER, repo="acme/repo", number=3, ask=ask_a, lane="lane-a", head=head, active=100.0, read=head, title="Secret PR", approval=app_id),
        Approval(id=app_id, wait=OWNER, ask=ask_a, lane="lane-a", doc=_choice_doc("Approve", [{"label": "Merge"}]), change="acme/repo#3"),
    )

    [local_url] = await ch.listen(0)
    local_port = int(local_url.rsplit(":", 1)[1].rstrip("/"))
    tailnet = await asyncio.start_server(lambda r, w: ch.handle(r, w, False), "127.0.0.1", 0)
    tport = tailnet.sockets[0].getsockname()[1]
    try:
        # Resolve valid split page URL on loopback first.
        det_local = json.loads((await http_get(local_port, "/api/drives/drive-a"))[1])
        page_url = det_local["decisions"][0]["page_content_url"]
        assert page_url is not None

        whois_calls: list[tuple[str, ...]] = []
        reply_ref: list[str | None] = [json.dumps({"Node": {"Name": "peer.example.invalid."}, "UserProfile": {"LoginName": "peer@example.invalid"}})]

        async def fake_run(*args: str) -> str | None:
            whois_calls.append(args)
            return reply_ref[0]

        monkeypatch.setattr(web, "run", fake_run)
        tok = {"X-CCU-Token": ch.token}

        # Non-owner tailnet peer gets 403 no-store before routing across every board, page, approval, asset & legacy read.
        for path, hdrs in (
            ("/", None),
            ("/index.html", None),
            ("/app.js", None),
            ("/styles.css", None),
            ("/page-blocks.js", None),
            ("/drive-summary.js", None),
            ("/drive-summary.css", None),
            ("/trial-runtime.js", None),
            ("/no-such-file", None),
            ("/api/drives", None),
            ("/api/drives/drive-a", None),
            ("/api/drives/drive-a/runs", None),
            ("/api/drives/drive-a/spend", None),
            ("/api/drives/missing", None),
            (page_url, None),
            (f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_id, safe='')}", None),
            (f"/api/pages/page-{d1}", None),
            ("/stream?drive=drive-a", None),
            ("/history?drive=drive-a", None),
            (f"/api/item/{d1}?drive=drive-a", tok),
            ("/api/run/run-a/steps?drive=drive-a", tok),
        ):
            code, hdrs_r, body = await http_get_full(tport, path, hdrs)
            assert code == 403 and hdrs_r["cache-control"] == "no-store", f"{path} -> {code} {hdrs_r}"
            for secret in (ch.token.encode(), b"<html", b"Secret Choice", b"secret-applet", b"Secret PR", b"step-secret"):
                assert secret not in body

        # Fail closed on missing/malformed whois or unset server owner.
        for bad in (None, "not-json", "{}", json.dumps({"UserProfile": {"LoginName": None}})):
            reply_ref[0] = bad
            assert (await http_get_full(tport, "/api/drives"))[0] == 403
            assert (await http_get_full(tport, page_url))[0] == 403
        ch.owner = None
        assert (await http_get_full(tport, "/"))[0] == 403
        ch.owner = "owner@example.invalid"

        # Tagged remote worker stays allowed on POST /ccu while denied 403 on dashboard reads.
        reply_ref[0] = json.dumps({"Node": {"Name": "pool-a.example.invalid."}, "UserProfile": {"LoginName": "tagged-devices"}})
        c_w, _, b_w = await http_post_full(tport, "/ccu", {"drive": "drive-a", "kind": "show", "subject": "run-a"}, None, origin="")
        assert c_w == 200 and json.loads(b_w)["workspace"] == "pool-a"
        assert (await http_get(tport, "/api/drives"))[0] == 403

        # Loopback does not call whois.
        before = len(whois_calls)
        assert (await http_get(local_port, "/api/drives"))[0] == 200
        assert len(whois_calls) == before

        # Authorized owner succeeds across shell token, allowlisted assets, drive list/detail, immutable page, HTML page, approval, and item/steps.
        reply_ref[0] = json.dumps({"Node": {"Name": "owner.example.invalid."}, "UserProfile": {"LoginName": "owner@example.invalid"}})
        c_h, h_h, b_h = await http_get_full(tport, "/")
        assert c_h == 200 and h_h["cache-control"] == "no-store" and ch.token.encode() in b_h
        assert (await http_get(tport, "/index.html"))[0] == 200
        assert (await http_get(tport, "/app.js"))[0] == 200
        assert (await http_get(tport, "/styles.css"))[0] == 200
        assert (await http_get(tport, "/api/drives"))[0] == 200
        assert (await http_get(tport, "/api/drives/drive-a"))[0] == 200
        assert (await http_get(tport, "/api/drives/drive-a/runs"))[0] == 200
        assert (await http_get(tport, "/api/drives/drive-a/spend"))[0] == 200
        c_pg, h_pg, b_pg = await http_get_full(tport, page_url)
        assert c_pg == 200 and h_pg["cache-control"] == "private, max-age=31536000, immutable" and b"secret-applet" in b_pg
        assert (await http_get(tport, f"/api/pages/page-{d1}"))[0] == 200
        assert (await http_get(tport, f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_id, safe='')}"))[0] == 200
        assert (await http_get(tport, f"/api/item/{d1}?drive=drive-a", tok))[0] == 200
        assert (await http_get(tport, "/api/run/run-a/steps?drive=drive-a", tok))[0] == 200
    finally:
        tailnet.close()
        await tailnet.wait_closed()
        await ch.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


def test_packaged_wheel_serves_only_its_own_shared_dashboard_assets_isolated_from_checkout(
    tmp_path: Path,
) -> None:
    import zipfile

    repo_root = Path(__file__).resolve().parent.parent
    dist = tmp_path / "dist"
    subprocess.run(
        ["uv", "build", "--offline", "--out-dir", str(dist)],
        cwd=repo_root,
        check=True,
        capture_output=True,
        text=True,
    )
    wheels = list(dist.glob("cc_unichat-*.whl"))
    assert len(wheels) == 1
    assets = ("index.html", "app.js", "styles.css")
    rels = [f"cc_unichat/dashboard/{name}" for name in assets]
    expected = {name: (repo_root / f"cc_unichat/dashboard/{name}").read_bytes() for name in assets}

    live_a, live_b = tmp_path / "build-a", tmp_path / "build-b"
    site_a, site_b = live_a / "lib/python3.13/site-packages", live_b / "lib/python3.13/site-packages"
    site_a.mkdir(parents=True)
    site_b.mkdir(parents=True)
    with zipfile.ZipFile(wheels[0]) as zf:
        names = set(zf.namelist())
        record_name = next(n for n in names if n.endswith(".dist-info/RECORD"))
        record_paths = {line.rsplit(",", 2)[0] for line in zf.read(record_name).decode().splitlines()}
        assert {n for n in names if n.startswith("cc_unichat/dashboard/") and not n.endswith("/")} == set(rels)
        for forbidden in ("trial-runtime", "page-blocks", "drive-summary", "node_modules", "dashboard/src/", "dashboard/dist/"):
            assert not any(forbidden in n for n in names), f"forbidden wheel entry matching {forbidden}"
        for name, rel in zip(assets, rels, strict=True):
            assert rel in names and rel in record_paths
            assert zf.read(rel) == expected[name]
        zf.extractall(site_a)
        zf.extractall(site_b)

    # Mutate build B so any leak from another build is caught; freeze build A and delete build A's live asset.
    (site_b / "cc_unichat/dashboard/app.js").write_text("// OTHER_BUILD_B_SENTINEL\n")
    (live_a / "bin").mkdir()
    (live_a / "uv-receipt.toml").write_text("[tool]\n")
    frozen = cli.freeze(live_a, tmp_path / "installs")
    assert frozen is not None
    frozen_site = frozen / "lib/python3.13/site-packages"
    (site_a / "cc_unichat/dashboard/app.js").unlink()

    probe = """
import sys
from pathlib import Path

frozen_site, other_site, repo_root = (Path(sys.argv[i]).resolve() for i in (1, 2, 3))
sys.path = [str(frozen_site)] + [p for p in sys.path if Path(p).resolve() not in (repo_root, other_site)]

import cc_unichat.web as w

assert Path(w.__file__).resolve().is_relative_to(frozen_site)
assert w.BOARD.resolve().is_relative_to(frozen_site)
assert not w.BOARD.resolve().is_relative_to(repo_root)
assert not w.BOARD.resolve().is_relative_to(other_site)

tok = "isolated-probe-token-99"
for path, name in (
    ("/", "index.html"),
    ("/index.html", "index.html"),
    ("/app.js", "app.js"),
    ("/styles.css", "styles.css"),
):
    code, raw = w.served_board(path, tok)
    head, _, body = raw.partition(b"\\r\\n\\r\\n")
    assert code == 200 and b"Cache-Control: no-store" in head, (path, code)
    assert b"OTHER_BUILD_B_SENTINEL" not in body
    if name == "index.html":
        assert tok.encode() in body and b"{{token}}" not in body
    else:
        assert tok.encode() not in body
        assert body == (frozen_site / "cc_unichat/dashboard" / name).read_bytes()

for bad in ("/page-blocks.js", "/trial-runtime.js", "/applet-preview.js", "/../web.py", "/drive.schema.json"):
    code, raw = w.served_board(bad, tok)
    assert code == 404 and b"Cache-Control: no-store" in raw, bad

# Missing asset at runtime is rejected 404 no-store (never falls back to checkout or another install).
(frozen_site / "cc_unichat/dashboard/app.js").unlink()
code, raw = w.served_board("/app.js", tok)
assert code == 404 and b"Cache-Control: no-store" in raw
print("BOARD_WHEEL_OK")
"""
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    ran = subprocess.run(
        [sys.executable, "-P", "-c", probe, str(frozen_site), str(site_b), str(repo_root)],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert ran.stdout.strip() == "BOARD_WHEEL_OK"


def test_clean_git_tool_install_serves_packaged_dashboard_assets(tmp_path: Path) -> None:
    import io
    import tarfile

    repo_root = Path(__file__).resolve().parent.parent
    clean = tmp_path / "repo"
    clean.mkdir()
    tar = subprocess.run(["git", "archive", "HEAD"], cwd=repo_root, check=True, capture_output=True).stdout
    with tarfile.open(fileobj=io.BytesIO(tar)) as tf:
        tf.extractall(clean, filter="data")
    assert not (clean / "dashboard/dist").exists()
    git_env = os.environ | {
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.invalid",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.invalid",
    }
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=clean, check=True)
    subprocess.run(["git", "add", "-A"], cwd=clean, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "snapshot"], cwd=clean, env=git_env, check=True)

    tools_dir, bin_dir = tmp_path / "tools", tmp_path / "bin"
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"} | {
        "UV_TOOL_DIR": str(tools_dir),
        "UV_TOOL_BIN_DIR": str(bin_dir),
    }
    py = f"{sys.version_info.major}.{sys.version_info.minor}"
    inst = subprocess.run(
        ["uv", "tool", "install", "-q", "-p", py, f"git+file://{clean.as_posix()}"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
    )
    assert inst.returncode == 0, inst.stderr + inst.stdout
    subprocess.run([str(bin_dir / "ccu"), "--help"], cwd=tmp_path, env=env, check=True, capture_output=True, text=True)
    probe = """
import sys
from pathlib import Path
import cc_unichat.web as w

tools_dir, repo_root = Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()
assert w.BOARD.resolve().is_relative_to(tools_dir) and not w.BOARD.resolve().is_relative_to(repo_root)
assert sorted(p.name for p in w.BOARD.iterdir()) == ["app.js", "index.html", "styles.css"]
tok = "git-install-probe-token"
for path, name in (
    ("/", "index.html"),
    ("/index.html", "index.html"),
    ("/app.js", "app.js"),
    ("/styles.css", "styles.css"),
):
    code, raw = w.served_board(path, tok)
    head, _, body = raw.partition(b"\\r\\n\\r\\n")
    assert code == 200 and b"Cache-Control: no-store" in head, (path, code)
    if name == "index.html":
        assert tok.encode() in body and b"{{token}}" not in body
    else:
        assert tok.encode() not in body and body == (repo_root / "cc_unichat/dashboard" / name).read_bytes()
assert w.served_board("/trial-runtime.js", tok)[0] == 404
print("GIT_TOOL_OK")
"""
    ran = subprocess.run(
        [str(tools_dir / "cc-unichat/bin/python"), "-P", "-c", probe, str(tools_dir), str(repo_root)],
        cwd=tmp_path,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    assert ran.stdout.strip() == "GIT_TOOL_OK"


@pytest.mark.anyio
async def test_warm_box_release_carries_restarts_and_hands_off_within_drive_isolation(tmp_path: Path) -> None:
    link_a, link_b = "https://acme.slack.com/archives/C1/p1", "https://acme.slack.com/archives/C2/p2"
    legacy, st = Log(tmp_path / "legacy.db"), State()
    st, _ = legacy.append(st, 10.0, "owner.said", link_a, {"text": "drive a", "channel": "C1"})
    ask_a = f"ask-{st.seq}"
    st, _ = legacy.append(st, 11.0, "judge.answered", ask_a, {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, _ = legacy.append(st, 12.0, "task", ask_a, {"brief": "first", "role": "implement", "repo": "o/r"})
    r1 = f"run-{st.seq}"
    st, _ = legacy.append(
        st, 13.0, "run.started", r1, {"host": "bx_1", "workspace": "w-1", "stream": "/s/1.jsonl", "driver": pi.DRIVER}
    )
    st, _ = legacy.append(st, 20.0, "run.ended", r1, {"outcome": "ok", "session": "pi-sess-1", "head": "a" * 40})
    assert st[f"release-{r1}"].release_after == 20.0 + reduce.WARM_BOX

    st, _ = legacy.append(st, 21.0, "owner.said", link_b, {"text": "drive b", "channel": "C2"})
    ask_b = f"ask-{st.seq}"
    st, _ = legacy.append(st, 22.0, "judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
    legacy.db.close()

    store = log.DriveLog(tmp_path / "drives.db")
    log.carry(Log(tmp_path / "legacy.db", readonly=True), store, {"lane-a": ask_a, "lane-b": ask_b})
    store.db.close()

    reopened = log.DriveLog(tmp_path / "drives.db")
    seen: list[Effect] = []

    async def noop(_id: str, effect: Effect, _state: State) -> None:
        seen.append(effect)
        return None

    execs = dict.fromkeys(("react", "status", "judge", "run.start", "publish", "title", "host.release"), noop)
    drives = Drives(reopened, execs, now=lambda: 100.0)
    try:
        da, db = drives.daemons[ask_a], drives.daemons[ask_b]
        assert da.state[f"release-{r1}"].release_after == 20.0 + reduce.WARM_BOX
        assert f"release-{r1}" not in db.state.subjects

        tb_seq = db.submit("task", ask_b, {"brief": "other drive", "role": "implement", "repo": "o/r"}).seq
        assert db.state[f"run-{tb_seq}"].workspace is None
        assert da.state[f"release-{r1}"].release_after == 20.0 + reduce.WARM_BOX

        ta_seq = da.submit("task", ask_a, {"brief": "follow up", "role": "implement", "repo": "o/r"}).seq
        assert (da.state[f"run-{ta_seq}"].workspace, da.state[f"run-{ta_seq}"].session) == ("w-1", "pi-sess-1")
        assert f"release-{r1}" not in da.state.subjects

        da.submit("titled", f"task-{ta_seq}", {"title": "Follow up fix"})
        for dm in drives.daemons.values():
            if dm.running:
                await asyncio.gather(*list(dm.running), return_exceptions=True)
        want = Effect("status", {"ref": link_a, "text": "Working on: Follow up fix"})
        assert want in seen and not hasattr(da.state[ask_a], "doing")
    finally:
        for dm in drives.daemons.values():
            if dm.timer:
                dm.timer.cancel()
        reopened.db.close()


@pytest.mark.anyio
async def test_repeated_fault_and_explicit_problem_mail_mailbox_once_across_restart(tmp_path: Path) -> None:
    db_path, fault = tmp_path / "drives.db", "no.such.kind:KeyError"
    started, judged, sent = list[str](), list[dict[str, Any]](), list[tuple[str, dict[str, Any]]]()
    send_gate = asyncio.Event()

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        started.append(rid := effect.data["run"])
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def fake_judge(_id: str, effect: Effect, _state: State) -> None:
        judged.append(dict(effect.data))
        return None

    async def fake_tell(eid: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        await send_gate.wait()
        sent.append((eid, dict(effect.data)))
        return "operator.told", effect.data["about"], {}

    async def noop(*_: Any) -> None:
        return None

    noops = ("run.follow", "run.steer", "publish", "host.release", "title", "react", "hear", "cci.follow", "cci.reads")
    execs = dict.fromkeys(noops, noop) | {"run.start": start_run, "judge": fake_judge, "operator.tell": fake_tell}

    async def close_drives(dr: Drives, st: log.DriveLog) -> None:
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        if tasks := [t for d in dr.daemons.values() for t in list(d.running)]:
            [t.cancel() for t in tasks]
            await asyncio.gather(*tasks, return_exceptions=True)
        st.db.close()

    async def drain(dr: Drives) -> None:
        while tasks := [t for d in dr.daemons.values() for t in list(d.running)]:
            await asyncio.gather(*tasks)

    def reload_cfg(xdg: str | None) -> None:
        if xdg is None:
            os.environ.pop("XDG_CONFIG_HOME", None)
        else:
            os.environ["XDG_CONFIG_HOME"] = xdg
        config.layers.cache_clear()
        config.SETTINGS.clear()
        config.settings()

    before_xdg = os.environ.get("XDG_CONFIG_HOME")
    try:
        # 1. Default mailbox (unset): repeated fault saves event without blocking on send, creates no lane, mails drive operator once.
        store1 = log.DriveLog(db_path)
        drives1 = Drives(store1, execs, now=lambda: 100.0)
        try:
            da1 = drives1.open("drive-a")
            da1.submit("lane.configured", "lane-a", {"channel": "C1"})
            da1.submit(
                "drive.started",
                "lane-a",
                {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}},
            )
            await drain(drives1)
            started.clear()
            mail_a = next(a.mail for a in da1.state.live(Ask) if a.mail)
            assert mail_a is not None

            da1.submit("no.such.kind", "x", {})
            assert da1.state.defects == {fault: 1} and store1.pending("drive-a", "operator.tell") == []

            da1.submit("no.such.kind", "x", {})
            assert da1.state.defects == {fault: 2} and meta.META not in da1.state.subjects
            assert len([e for e in store1.events("drive-a") if e.kind == "no.such.kind"]) == 2
            assert started == [] and judged == [] and sent == []
            [queued] = store1.pending("drive-a", "operator.tell")
            assert (queued[1].data["kind"], queued[1].data["mail"], queued[1].data["operator"]) == (
                "fault",
                mail_a,
                f"operator@{mail_a}",
            )
        finally:
            await close_drives(drives1, store1)

        # Restart before send finishes: outbox delivers once; further repeats record locally without re-sending.
        send_gate.set()
        store2 = log.DriveLog(db_path)
        drives2 = Drives(store2, execs, now=lambda: 110.0)
        try:
            drives2.resume()
            await drain(drives2)
            da2 = drives2.daemons["drive-a"]
            assert len(sent) == 1 and sent[0][1]["operator"] == f"operator@{mail_a}"
            assert store2.pending("drive-a", "operator.tell") == []

            da2.submit("no.such.kind", "x", {})
            da2.submit("no.such.kind", "x", {})
            await drain(drives2)
            assert da2.state.defects == {fault: 4} and len(sent) == 1
            assert meta.META not in da2.state.subjects and started == [] and judged == []
        finally:
            await close_drives(drives2, store2)

        # 2. Private [faults] mailbox + explicit problem from a different drive reaches mailbox once with correlation, distinct from fault counting.
        cfg_root = tmp_path / "cfg"
        (cfg_root / "unichat").mkdir(parents=True)
        (cfg_root / "unichat" / "config.toml").write_text('[faults]\nmailbox = "triage@ops"\n')
        reload_cfg(str(cfg_root))
        assert config.problems() == []

        store3 = log.DriveLog(db_path)
        drives3 = Drives(store3, execs, now=lambda: 120.0)
        try:
            drives3.resume()
            await drain(drives3)
            assert len(sent) == 1 and store3.pending("drive-a", "operator.tell") == []

            db3 = drives3.open("drive-b")
            db3.submit("lane.configured", "lane-b", {"channel": "C2"})
            db3.submit("problem", "problem", {"words": "tool auth rejected", "run": "run-7"})
            await drain(drives3)
            assert db3.state.defects == {} and meta.META not in db3.state.subjects
            assert started == [] and judged == [] and len(sent) == 2
            prob = sent[1][1]
            assert (prob["kind"], prob["operator"], prob["drive"], prob["lane"], prob["run"], prob["words"]) == (
                "problem",
                "triage@ops",
                "drive-b",
                "lane-b",
                "run-7",
                "tool auth rejected",
            )
            assert "drive=drive-b" in prob["text"] and "run=run-7" in prob["text"]

            db3.submit("no.such.kind", "y", {})
            await drain(drives3)
            assert db3.state.defects == {fault: 1} and len(sent) == 2

            db3.submit("no.such.kind", "y", {})
            await drain(drives3)
            assert db3.state.defects == {fault: 2} and len(sent) == 3
            assert (sent[2][1]["kind"], sent[2][1]["operator"], sent[2][1]["drive"]) == (
                "fault",
                "triage@ops",
                "drive-b",
            )
            assert meta.META not in db3.state.subjects and started == [] and judged == []
        finally:
            await close_drives(drives3, store3)

        # Restart after all sends: nothing repeats.
        store4 = log.DriveLog(db_path)
        drives4 = Drives(store4, execs, now=lambda: 130.0)
        try:
            drives4.resume()
            await drain(drives4)
            assert len(sent) == 3 and store4.pending("drive-b", "operator.tell") == []
        finally:
            await close_drives(drives4, store4)
    finally:
        reload_cfg(before_xdg)


async def _unix_rpc(sock: Path, req: Mapping[str, Any]) -> dict[str, Any]:
    r, w = await asyncio.open_unix_connection(str(sock))
    try:
        w.write(json.dumps(req).encode() + b"\n")
        await w.drain()
        return json.loads(await r.readline())
    finally:
        w.close()


async def _unix_box(sock: Path, payload: Mapping[str, Any]) -> tuple[int, str]:
    r, w = await asyncio.open_unix_connection(str(sock))
    try:
        raw = json.dumps(payload).encode()
        w.write(
            f"POST /box HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {len(raw)}\r\n\r\n".encode()
            + raw
        )
        await w.drain()
        head = (await r.readuntil(b"\r\n\r\n")).decode("latin-1")
        code = int(head.splitlines()[0].split()[1])
        body = (await r.read()).decode()
        return code, body
    finally:
        w.close()


@pytest.mark.anyio
async def test_scoped_serve_entry_lock_reads_local_box_budgets_fault_mail_paused_and_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import contextlib
    import time as _time

    now_ts = _time.time()
    legacy_path, db_path = tmp_path / "legacy.db", tmp_path / "log.db"
    # Build synthetic legacy DB with two active drives (distinct limits, daily spend, grant) + one paused drive.
    legacy = Log(legacy_path)
    st = State()
    st, _ = legacy.append(st, now_ts - 60, "budget.configured", BUDGET, DEFAULT | {"ceilings": {"0": 80.0, "1": 40.0, "2": 20.0}, "drive": 25.0, "zone": "UTC"})
    st, _ = legacy.append(st, now_ts - 50, "lane.configured", "lane-a", {"channel": "C1"})
    st, _ = legacy.append(st, now_ts - 49, "lane.asked", "lane-a", {"text": "Alpha drive"})
    ask_a = f"ask-{st.seq}"
    st, out = legacy.append(st, now_ts - 48, "task", ask_a, {"brief": "alpha local", "role": "find"})
    task_a, run_a = f"task-{st.seq}", f"run-{st.seq}"
    st, _ = legacy.append(
        st,
        now_ts - 47,
        "run.started",
        run_a,
        {"host": "local", "stream": str(tmp_path / "ra.jsonl"), "pid": 11},
        done=next(i for i, e in out if e.kind == "run.start"),
    )
    st, out = legacy.append(st, now_ts - 46, "task", ask_a, {"brief": "alpha paid", "role": "builder", "needs": {"node": "work"}})
    paid_a = f"run-{st.seq}"
    st, _ = legacy.append(
        st, now_ts - 45, "run.ended", paid_a, {"outcome": "ok", "dollars": 3.5}, done=next(i for i, e in out if e.kind == "run.start")
    )

    st, _ = legacy.append(st, now_ts - 40, "lane.configured", "lane-b", {"channel": "C2"})
    st, _ = legacy.append(st, now_ts - 39, "lane.asked", "lane-b", {"text": "Beta drive"})
    ask_b = f"ask-{st.seq}"
    st, out = legacy.append(st, now_ts - 38, "task", ask_b, {"brief": "beta paid", "role": "builder", "needs": {"node": "work"}})
    paid_b = f"run-{st.seq}"
    st, _ = legacy.append(
        st, now_ts - 37, "run.ended", paid_b, {"outcome": "ok", "dollars": 7.25}, done=next(i for i, e in out if e.kind == "run.start")
    )

    st, _ = legacy.append(st, now_ts - 30, "lane.configured", "lane-p", {"channel": "C3"})
    st, _ = legacy.append(st, now_ts - 29, "lane.asked", "lane-p", {"text": "Paused drive"})
    ask_p = f"ask-{st.seq}"
    st, _ = legacy.append(st, now_ts - 28, "task", ask_p, {"brief": "paused pending start", "role": "builder"})
    run_p = f"run-{st.seq}"
    st, _ = legacy.append(st, now_ts - 27, "task", ask_p, {"brief": "paused deadline", "role": "builder", "at": 1.0})
    st, _ = legacy.append(st, now_ts - 26, "say", ask_p, {"doc": {"title": "Hold post", "blocks": [{"kind": "text", "text": "hold"}]}})
    legacy.enqueue("lane.asked", "lane-p", {"text": "queued while paused", "frame": "fp-1"})
    legacy.db.close()

    # Guard: DriveLog never silently opens or imports a legacy single-log DB.
    with pytest.raises(StateError, match="legacy"):
        log.DriveLog(legacy_path)

    # Carry explicitly into HOME / log.db; customize per-drive persisted limits + grant on drive-a.
    store = log.DriveLog(db_path)
    log.carry(
        Log(legacy_path, readonly=True),
        store,
        {"lane-a": ask_a, "lane-b": ask_b, "lane-p": ask_p},
        paused=[ask_p],
        at=now_ts,
    )
    sa, sb = store.load(ask_a), store.load(ask_b)
    day = spend.today(now_ts, "UTC")
    grant_a = spend.Raise(
        id="raise-1", wait=None, ask="", lane="", doc={}, key=ask_a, amount=15.0, day=day,
        label="Raise $15 today", answer="Raise $15 today",
    )
    sa_custom = sa.put(
        replace(sa[BUDGET], ceilings={"0": 55.0, "1": 33.0, "2": 18.0, ask_a: 12.0}, drive=21.0, scoped=True),
        grant_a,
    )
    sb_custom = sb.put(
        replace(sb[BUDGET], ceilings={"0": 95.0, "1": 65.0, "2": 42.0, ask_b: 30.0}, drive=44.0, scoped=True)
    )
    store.persist(ask_a, sa, sa_custom, {})
    store.persist(ask_b, sb, sb_custom, {})
    store.db.close()

    # Guard: legacy handover/give_back fail cleanly on multi-drive DriveLog.
    with pytest.raises(StateError, match="DriveLog"):
        log.hand_over(db_path, tmp_path / "ho.db")
    with pytest.raises(StateError, match="DriveLog"):
        log.give_back(db_path, legacy_path)

    # Conflicting global [budget] in HOME / config.toml must NEVER overwrite per-drive budgets in scoped entry!
    (tmp_path / "config.toml").write_text(
        'owner = "U1"\n\n[budget]\ndrive = 999.0\nceilings = { 0 = 999.0, 1 = 999.0, 2 = 999.0 }\n'
    )
    cfg_root = tmp_path / "xdg-cfg"
    (cfg_root / "unichat").mkdir(parents=True)
    (cfg_root / "unichat/config.toml").write_text('[faults]\nmailbox = "triage@ops"\n')

    events_seen: dict[str, list[tuple[str, dict[str, Any]]]] = {"run.start": [], "publish": [], "operator.tell": []}
    box_stream = tmp_path / "box-job.jsonl"

    async def inert_start(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        events_seen["run.start"].append((effect.data["run"], dict(effect.data)))
        rid = effect.data["run"]
        if effect.data.get("role") == "job":
            box_stream.write_text(
                json.dumps({"type": "job.out", "text": "hello from scoped box"}) + "\n"
                + json.dumps({"type": "ccu.exit", "code": 0}) + "\n"
            )
            return "run.started", rid, {"host": "bx-1", "stream": str(box_stream), "pid": 22}
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 23}

    async def inert_follow(_id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        r = state[effect.data["run"]]
        if r.role == "job":
            return "run.ended", r.id, {"outcome": "ok", "exit": 0}
        await asyncio.sleep(60)
        return None

    async def inert_publish(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        events_seen["publish"].append((effect.data["post"], dict(effect.data)))
        return "post.published", effect.data["post"], {"ref": f"web/{effect.data['post']}", "drawn": "d"}

    async def inert_tell(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        events_seen["operator.tell"].append((effect.data["about"], dict(effect.data)))
        return "operator.told", effect.data["about"], {}

    async def noop(*_: Any) -> None:
        return None

    inert_execs = dict.fromkeys(cli.EXECUTORS, noop) | {
        "run.start": inert_start,
        "run.follow": inert_follow,
        "publish": inert_publish,
        "operator.tell": inert_tell,
    }
    import select
    from cc_unichat import run as _runner

    @contextlib.contextmanager
    def _ticking(_spool: Any):
        yield lambda: asyncio.sleep(0.01)

    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(_runner, "watched", _ticking)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", inert_execs)
    monkeypatch.setattr(cli.changes, "REPOS", {})
    monkeypatch.setattr(cli.cci, "drives", set)
    monkeypatch.setattr(cli.intake, "subscriber", lambda *_: noop)
    monkeypatch.setattr(cli.cci, "follower", lambda *_: noop)
    monkeypatch.setattr(web.Web, "listen", lambda *_, **__: asyncio.sleep(0, result=[]))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(cfg_root))
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    async def run_entry() -> tuple[asyncio.Task[None], Drives]:
        ready: asyncio.Future[Drives] = asyncio.get_running_loop().create_future()

        async def on_webhook(d: Any, *_: Any) -> contextlib.AbstractAsyncContextManager[None]:
            ready.set_result(d)
            return contextlib.nullcontext()

        monkeypatch.setattr(cli.webhook, "listen", on_webhook)
        task = asyncio.create_task(cli.serve())
        return task, await asyncio.wait_for(ready, 5.0)

    # First actual startup via cli.serve().
    t1, dr1 = await run_entry()
    try:
        assert isinstance(dr1, Drives)
        # Competing second writer is refused on the common writer lock before opening DriveLog or starting intake.
        opened_second: list[bool] = []
        real_dl = cli.DriveLog
        monkeypatch.setattr(cli, "DriveLog", lambda *a, **k: (opened_second.append(True), real_dl(*a, **k))[1])
        with pytest.raises(StateError, match="log writer lock"):
            await cli.serve()
        monkeypatch.setattr(cli, "DriveLog", real_dl)
        assert not opened_second

        sock = tmp_path / "ccu.sock"
        # Scoped socket reads.
        assert (await _unix_rpc(sock, {"kind": "show", "subject": task_a})) == {"refused": "drive id is required"}
        assert (await _unix_rpc(sock, {"drive": ask_a, "kind": "show", "subject": task_a}))["id"] == task_a
        assert (await _unix_rpc(sock, {"drive": ask_b, "kind": "show", "subject": task_a})) == {"unknown": task_a}
        sp_a = await _unix_rpc(sock, {"drive": ask_a, "kind": "spend", "subject": ""})
        sp_b = await _unix_rpc(sock, {"drive": ask_b, "kind": "spend", "subject": ""})
        sc_a = await _unix_rpc(sock, {"drive": ask_a, "kind": "spend", "subject": ask_a})
        sc_b = await _unix_rpc(sock, {"drive": ask_b, "kind": "spend", "subject": ask_b})
        assert sp_a["dollars"] == 3.5 and sp_a["ceilings"]["other"] == [0.0, 18.0]
        assert sc_a["dollars"] == 3.5 and sc_a["ceiling"] == 27.0  # 12.0 plan limit + 15.0 single grant
        assert sp_b["dollars"] == 7.25 and sp_b["ceilings"]["other"] == [0.0, 42.0]
        assert sc_b["dollars"] == 7.25 and sc_b["ceiling"] == 30.0

        # Local /box over ccu.sock: succeeds for drive-a's open local run, refused cross-drive and on paused drive.
        code_ok, box_out = await _unix_box(sock, {"drive": ask_a, "run": run_a, "command": "echo hi"})
        assert code_ok == 200 and "hello from scoped box" in box_out and "exit 0" in box_out
        code_x, _ = await _unix_box(sock, {"drive": ask_b, "run": run_a, "command": "echo nope"})
        assert code_x == 403
        code_p, _ = await _unix_box(sock, {"drive": ask_p, "run": run_a, "command": "echo nope"})
        assert code_p == 403

        # Private [faults] mailbox wired on actual startup.
        dr1.daemons[ask_a].submit("no.such.kind", "x", {})
        dr1.daemons[ask_a].submit("no.such.kind", "x", {})
        await asyncio.sleep(0.05)
        assert len(events_seen["operator.tell"]) == 1 and events_seen["operator.tell"][0][1]["operator"] == "triage@ops"

        # Paused drive had ZERO worker starts, posts, deliveries, wakes, or daemon.started.
        assert all(ev[0] != run_p for ev in events_seen["run.start"])
        assert events_seen["publish"] == []
        assert len(dr1.store.db.execute("select 1 from inbox where drive = ?", (ask_p,)).fetchall()) == 1
        assert [e.kind for e in dr1.store.events(ask_p) if e.kind in ("daemon.started", "deadline.fired")] == []
    finally:
        t1.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t1

    # Reopen with [faults] mailbox cleared -> falls back to owning drive operator; budgets/grants/paused still intact.
    (cfg_root / "unichat/config.toml").write_text('[faults]\nmailbox = ""\n')
    t2, dr2 = await run_entry()
    try:
        sock = tmp_path / "ccu.sock"
        # No budget.configured appended on either start or reopen; grants not duplicated.
        for dr in (ask_a, ask_b):
            assert [e for e in dr2.store.events(dr) if e.kind == "budget.configured"] == []
        assert len(list(dr2.daemons[ask_a].state.of(spend.Raise))) == 1
        sc_a2 = await _unix_rpc(sock, {"drive": ask_a, "kind": "spend", "subject": ask_a})
        sc_b2 = await _unix_rpc(sock, {"drive": ask_b, "kind": "spend", "subject": ask_b})
        assert (sc_a2["dollars"], sc_a2["ceiling"]) == (3.5, 27.0) and (sc_b2["dollars"], sc_b2["ceiling"]) == (7.25, 30.0)

        # Explicit problem on drive-b falls back to drive-b's owning drive operator.
        res_prob = await _unix_rpc(sock, {"drive": ask_b, "kind": "problem", "subject": "problem", "data": {"words": "fallback check"}})
        assert "seq" in res_prob
        await asyncio.sleep(0.05)
        assert len(events_seen["operator.tell"]) == 2
        assert events_seen["operator.tell"][1][1]["operator"].startswith("operator@ccu-")

        # Paused drive STILL has zero activity across restart until explicit drive.resumed.
        assert all(ev[0] != run_p for ev in events_seen["run.start"])
        assert events_seen["publish"] == []
        assert [e.kind for e in dr2.store.events(ask_p) if e.kind in ("daemon.started", "deadline.fired")] == []

        res_unpause = await _unix_rpc(sock, {"drive": ask_p, "kind": "drive.resumed", "subject": ask_p, "data": {}})
        assert "seq" in res_unpause
        await asyncio.sleep(0.05)
        assert any(ev[0] == run_p for ev in events_seen["run.start"])
        assert len(events_seen["publish"]) == 1
        assert dr2.store.db.execute("select 1 from inbox where drive = ?", (ask_p,)).fetchall() == []
    finally:
        t2.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t2


@pytest.mark.anyio
async def test_scoped_serve_27fa940_pending_start_one_start_and_one_follow_across_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import contextlib

    spent = [{"model": "claude-sonnet-4-6", "tokens": {"input": 10, "output": 5}, "dollars": 0.01}]
    legacy_path, db_path = tmp_path / "legacy.db", tmp_path / "log.db"
    legacy = Log(legacy_path)
    st, out = legacy.append(State(), 1.0, "lane.asked", "lane-meta", {"text": "prior upkeep"})
    st, _ = legacy.append(st, 2.0, "run.started", "run-1", {"stream": "/s/1.jsonl", "pid": 1}, done=next(i for i, e in out if e.kind == "run.start"))
    st, _ = legacy.append(st, 3.0, "run.ended", "run-1", {"outcome": "ok"})
    st, out = legacy.append(st, 4.0, "problem", "daemon", {"words": "one-off noise"})
    st, _ = legacy.append(st, 5.0, "judge.answered", "defect-4.0", {"question": "defect", "cluster": "new", "spent": spent}, done=next(i for i, e in out if e.kind == "judge"))
    st, out = legacy.append(st, 6.0, "problem", "daemon", {"words": "first fault"})
    st, _ = legacy.append(st, 7.0, "judge.answered", "defect-6.0", {"question": "defect", "cluster": "new", "spent": spent}, done=next(i for i, e in out if e.kind == "judge"))
    st, out = legacy.append(st, 8.0, "problem", "daemon", {"words": "repeat fault"})
    st, _ = legacy.append(st, 9.0, "judge.answered", "defect-8.0", {"question": "defect", "cluster": "defect-6.0", "spent": spent}, done=next(i for i, e in out if e.kind == "judge"))
    legacy.db.close()

    drive_id, run_id = "ask-9.defect-6.0", "run-9-task-9.defect-6.0"
    store = log.DriveLog(db_path)
    log.carry(Log(legacy_path, readonly=True), store, {"lane-meta": drive_id})
    store.db.close()

    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    starts, follows, checks = list[str](), list[str](), list[str]()
    follow_hit = asyncio.Event()

    async def inert_start(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        starts.append(rid := effect.data["run"])
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 42}

    async def inert_follow(_id: str, effect: Effect, _state: State) -> None:
        follows.append(effect.data["run"])
        follow_hit.set()
        await asyncio.sleep(60)

    async def inert_check(_id: str, effect: Effect, _state: State) -> None:
        checks.append(effect.data["run"])
        return None

    async def noop(*_: Any) -> None:
        return None

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", dict.fromkeys(cli.EXECUTORS, noop) | {"run.start": inert_start, "run.follow": inert_follow, "run.check": inert_check})
    monkeypatch.setattr(cli.changes, "REPOS", {})
    monkeypatch.setattr(cli.cci, "drives", set)
    monkeypatch.setattr(cli.intake, "subscriber", lambda *_: noop)
    monkeypatch.setattr(cli.cci, "follower", lambda *_: noop)
    monkeypatch.setattr(web.Web, "listen", lambda *_, **__: asyncio.sleep(0, result=[]))
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    async def start_serve() -> tuple[asyncio.Task[None], Drives]:
        ready: asyncio.Future[Drives] = asyncio.get_running_loop().create_future()

        async def on_webhook(d: Any, *_: Any) -> contextlib.AbstractAsyncContextManager[None]:
            ready.set_result(d)
            return contextlib.nullcontext()

        monkeypatch.setattr(cli.webhook, "listen", on_webhook)
        task = asyncio.create_task(cli.serve())
        return task, await asyncio.wait_for(ready, 5.0)

    # First actual start: runs pending run.start ONCE and run.follow ONCE.
    t1, dr1 = await start_serve()
    try:
        await asyncio.wait_for(follow_hit.wait(), 5.0)
        assert starts == [run_id] and follows == [run_id]
        assert dr1.store.pending(drive_id, "run.start") == []
        assert len(dr1.store.pending(drive_id, "run.follow")) == 1
    finally:
        t1.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t1

    # Reopen through actual entry: ZERO second start (adopted!), ONE follow, ONE run.started event total.
    follow_hit.clear()
    t2, dr2 = await start_serve()
    try:
        await asyncio.wait_for(follow_hit.wait(), 5.0)
        assert starts == [run_id] and follows == [run_id, run_id]
        assert dr2.store.pending(drive_id, "run.start") == []
        assert len(dr2.store.pending(drive_id, "run.follow")) == 1
        assert [e.subject for e in dr2.store.events(drive_id) if e.kind == "run.started" and e.subject == run_id] == [run_id]
    finally:
        t2.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t2


@pytest.mark.anyio
async def test_cross_drive_local_and_job_slots_reopen_adoption_counts_only_and_fairness(tmp_path: Path) -> None:
    db_path = tmp_path / "drives.db"
    started: list[tuple[str, str, str]] = []

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid, role = effect.data["run"], effect.data["role"]
        started.append((effect.data.get("lane", ""), rid, role))
        h = "local" if role == "find" or (role == "job" and effect.data.get("host") == "local") else "bx-1"
        return "run.started", rid, {"host": h, "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def noop(*_: Any) -> None:
        return None

    execs = dict.fromkeys(("run.follow", "publish", "react", "judge", "title", "run.check"), noop) | {"run.start": start_run}
    store = log.DriveLog(db_path)
    drives = Drives(store, execs, now=lambda: 100.0, slots=PhysicalSlots(local=2, jobs=2))
    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.asked", "lane-a", {"text": "A"})
        ask_a = f"ask-{da.state.seq}"
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("lane.asked", "lane-b", {"text": "B"})
        ask_b = f"ask-{db.state.seq}"
        for dm in (da, db):
            for r in list(dm.state.live(Run)):
                dm.submit("run.ended", r.id, {"outcome": "ok"})

        async def drain_all() -> None:
            while tasks := [t for d in drives.daemons.values() for t in list(d.running)]:
                await asyncio.gather(*tasks)

        # 1. Agent caps remain lane-specific: remote builders on both drives run without hitting local/job limits.
        da.submit("task", ask_a, {"brief": "rem a", "role": "builder", "needs": {"follow": ask_a}})
        rem_a = f"run-{da.state.seq}"
        db.submit("task", ask_b, {"brief": "rem b", "role": "builder", "needs": {"follow": ask_b}})
        rem_b = f"run-{db.state.seq}"
        await drain_all()
        assert sum(1 for _, _, role in started if role == "builder") == 2
        da.submit("run.ended", rem_a, {"outcome": "ok"})
        db.submit("run.ended", rem_b, {"outcome": "ok"})
        await drain_all()

        # 2. Local pool fairness: Drive A takes 2 local slots + queues 1; Drive B queues 1 -> Drive A frees 1 -> Drive B wins!
        da.submit("task", ask_a, {"brief": "loc a1", "role": "find", "needs": {"follow": ask_a}})
        ra1 = f"run-{da.state.seq}"
        da.submit("task", ask_a, {"brief": "loc a2", "role": "find", "needs": {"follow": ask_a}})
        ra2 = f"run-{da.state.seq}"
        da.submit("task", ask_a, {"brief": "loc a3", "role": "find", "needs": {"follow": ask_a}})
        ra3 = f"run-{da.state.seq}"
        db.submit("task", ask_b, {"brief": "loc b1", "role": "find", "needs": {"follow": ask_b}})
        rb1 = f"run-{db.state.seq}"
        await drain_all()
        assert da.state[ra1].held is None and da.state[ra2].held is None
        assert da.state[ra3].held is not None and db.state[rb1].held is not None
        # Counts-only isolation: no foreign IDs in Drive B's wait or projection caps.
        assert not (db.state[rb1].wait.until & {ra1, ra2, "drive-a"})
        from cc_unichat import hosts as _hosts, run as _runner

        tok = _hosts.SLOT_COUNTS.set(drives.slots.view("drive-b"))
        try:
            lane_b_proj = _runner.projection(db.state, "lane-b")
        finally:
            _hosts.SLOT_COUNTS.reset(tok)
        proj_json = json.dumps(lane_b_proj, default=sorted)
        assert lane_b_proj["caps"]["local"] == {"in_use": 2, "cap": 2, "scope": "machine"}
        assert "drive-a" not in proj_json and ra1 not in proj_json

        da.submit("run.ended", ra1, {"outcome": "ok"})
        await drain_all()
        assert db.state[rb1].held is None and da.state[ra3].held is not None

        # 3. Job pool fairness (separate from local!): Drive A takes 2 box jobs + queues 1; Drive B queues 1 -> Drive B wins!
        da.submit("task", ask_a, {"brief": "job a1", "role": "job", "needs": {"command": "echo 1", "host": "box", "follow": ask_a}})
        ja1 = f"run-{da.state.seq}"
        da.submit("task", ask_a, {"brief": "job a2", "role": "job", "needs": {"command": "echo 2", "host": "box", "follow": ask_a}})
        ja2 = f"run-{da.state.seq}"
        da.submit("task", ask_a, {"brief": "job a3", "role": "job", "needs": {"command": "echo 3", "host": "box", "follow": ask_a}})
        ja3_task = f"task-{da.state.seq}"
        db.submit("task", ask_b, {"brief": "job b1", "role": "job", "needs": {"command": "echo b", "host": "box", "follow": ask_b}})
        jb1 = f"run-{db.state.seq}"
        await drain_all()
        assert da.state[ja1].held is None and da.state[ja2].held is None
        assert db.state[jb1].held is not None and not (db.state[jb1].wait.until & {ja1, ja2, "drive-a"})
        da.submit("run.ended", ja1, {"outcome": "ok"})
        await drain_all()
        assert db.state[jb1].held is None
        assert not any(r.about == ja3_task and r.held is None for r in da.state.live(Run))
    finally:
        for dm in drives.daemons.values():
            if dm.timer:
                dm.timer.cancel()
            for t in list(dm.running):
                t.cancel()
        store.db.close()

    # 4. Reopen with adopted runs (ra2 + rb1 = 2 local; ja2 + jb1 = 2 job): new local or job on Drive B is held at admission!
    store2 = log.DriveLog(db_path)
    drives2 = Drives(store2, execs, now=lambda: 120.0, slots=PhysicalSlots(local=2, jobs=2))
    try:
        assert drives2.slots.count("local") == 2 and drives2.slots.count("job") == 2
        db2 = drives2.daemons["drive-b"]
        db2.submit("task", ask_b, {"brief": "after reopen local", "role": "find"})
        rb_after = f"run-{db2.state.seq}"
        db2.submit("task", ask_b, {"brief": "after reopen job", "role": "job", "needs": {"command": "echo r", "host": "box"}})
        jb_after = f"run-{db2.state.seq}"
        assert db2.state[rb_after].held is not None and db2.state[jb_after].held is not None
        drives2.daemons["drive-a"].submit("run.ended", ra2, {"outcome": "ok"})
        while tasks := [t for d in drives2.daemons.values() for t in list(d.running)]:
            await asyncio.gather(*tasks)
        # After ra2 ends, drive-a has 0 running local vs drive-b's 1 running local -> drive-a wins the freed slot!
        assert drives2.daemons["drive-a"].state[ra3].held is None and db2.state[rb_after].held is not None
    finally:
        for dm in drives2.daemons.values():
            if dm.timer:
                dm.timer.cancel()
            for t in list(dm.running):
                t.cancel()
        store2.db.close()


def test_scoped_serve_subprocess_startup_read_and_durable_write_timings_and_no_history_walk(
    capsys: pytest.CaptureFixture[str],
) -> None:
    import socket
    import tempfile
    import textwrap
    import time as _time
    import ccu

    with tempfile.TemporaryDirectory(prefix="ccu-start-", dir="/tmp") as raw_root:
        root = Path(raw_root)
        home, cfg, lock = root / "state/cc-unichat", root / "cfg", root / "log.lock"
        home.mkdir(parents=True)
        cfg.mkdir(parents=True)
        (home / "config.toml").write_text('owner = "U1"\n')

        legacy = Log(root / "legacy.db")
        st = State()
        st, _ = legacy.append(st, 10.0, "lane.configured", "lane-a", {"channel": "C1"})
        st, _ = legacy.append(st, 11.0, "lane.asked", "lane-a", {"text": "Alpha"})
        ask_a = f"ask-{st.seq}"
        st, _ = legacy.append(st, 12.0, "task", ask_a, {"brief": "alpha work", "role": "builder"})
        task_a = f"task-{st.seq}"
        st, _ = legacy.append(st, 13.0, "lane.configured", "lane-b", {"channel": "C2"})
        st, _ = legacy.append(st, 14.0, "lane.asked", "lane-b", {"text": "Beta"})
        ask_b = f"ask-{st.seq}"
        legacy.db.close()

        store = log.DriveLog(home / "log.db")
        log.carry(Log(root / "legacy.db", readonly=True), store, {"lane-a": ask_a, "lane-b": ask_b})
        store.db.close()

        launcher = root / "scoped_entry.py"
        launcher.write_text(
            textwrap.dedent(
                """
                import asyncio, contextlib, json, sys, time
                from pathlib import Path
                from cc_unichat import cli, log, web

                report_path = Path(sys.argv[1])
                phases, ev_queries = {}, []
                t_start = time.perf_counter()
                real_dl = cli.DriveLog

                def traced_dl(path, *a, **kw):
                    t0 = time.perf_counter()
                    dl = real_dl(path, *a, **kw)
                    phases["open_store_ms"] = round((time.perf_counter() - t0) * 1000, 1)
                    dl.db.set_trace_callback(lambda sql: ev_queries.append(sql) if "from events" in sql.lower() else None)
                    return dl

                cli.DriveLog = traced_dl
                cli.EXECUTORS = dict.fromkeys(cli.EXECUTORS, lambda *_: asyncio.sleep(0))
                cli.changes.REPOS = {}
                cli.cci.drives = set
                cli.intake.subscriber = lambda *_: lambda *_: asyncio.sleep(0)
                cli.cci.follower = lambda *_: lambda *_: asyncio.sleep(0)
                web.Web.listen = lambda *_, **__: asyncio.sleep(0, result=[])

                async def run_entry():
                    task = asyncio.create_task(cli.serve())
                    stopper = None

                    async def on_webhook(*_):
                        nonlocal stopper
                        phases["total_ready_ms"] = round((time.perf_counter() - t_start) * 1000, 1)
                        phases["startup_event_queries"] = len(ev_queries)
                        report_path.write_text(json.dumps(phases))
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

                asyncio.run(run_entry())
                """
            )
        )

        env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {
            "XDG_STATE_HOME": str(root / "state"),
            "XDG_CONFIG_HOME": str(cfg),
            "CCU_LOG_LOCK": str(lock),
        }

        def measure(label: str, prio: int) -> dict[str, Any]:
            rep = root / f"{label}.json"
            t0 = _time.perf_counter()
            proc = subprocess.Popen(
                [sys.executable, str(launcher), str(rep)],
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                # 1. Measure first CLI local read independently from spawn.
                got_read, why = ccu.local_read({"kind": "show", "subject": task_a, "data": {"drive": ask_a}}, home)
                read_ms = round((_time.perf_counter() - t0) * 1000, 1)
                assert why is None and got_read is not None and got_read["id"] == task_a

                # 2. Measure first durable write directly via task.updated over ccu.sock (no socket-path or read proxy!).
                write_req = json.dumps(
                    {"drive": ask_a, "kind": "task.updated", "subject": task_a, "data": {"priority": prio}}
                ).encode() + b"\n"
                receipt: dict[str, Any] | None = None
                deadline = t0 + 10.0
                while _time.perf_counter() < deadline:
                    if proc.poll() is not None:
                        raise AssertionError(f"daemon exited ({proc.returncode}): {proc.stderr.read()}")
                    try:
                        with socket.socket(socket.AF_UNIX) as client:
                            client.settimeout(1.0)
                            client.connect(str(home / "ccu.sock"))
                            client.sendall(write_req)
                            line = client.makefile().readline().strip()
                        if line:
                            ans = json.loads(line)
                            if "seq" in ans:
                                receipt = ans
                                break
                            if "refused" in ans and "starting up" not in ans["refused"]:
                                raise AssertionError(f"{label}: unexpected refusal: {ans}")
                    except OSError:
                        _time.sleep(0.01)
                write_ms = round((_time.perf_counter() - t0) * 1000, 1)
                assert receipt is not None, f"{label}: no task.updated receipt within 10s"

                # 3. Verify receipt against owning drive's committed event in SQLite.
                ro_store = log.DriveLog(home / "log.db", readonly=True)
                try:
                    row = ro_store.db.execute(
                        "select drive, kind, subject, data from events where seq = ?", (receipt["seq"],)
                    ).fetchone()
                    assert row is not None and (row[0], row[1], row[2]) == (ask_a, "task.updated", task_a)
                    assert json.loads(row[3])["priority"] == prio
                finally:
                    ro_store.db.close()

                # Wait briefly for phase report then cleanly stop daemon.
                for _ in range(200):
                    if rep.is_file():
                        break
                    _time.sleep(0.01)
                phases = json.loads(rep.read_text()) if rep.is_file() else {}
                assert proc.stdin is not None
                proc.stdin.write("stop\n")
                proc.stdin.flush()
                proc.stdin.close()
                assert proc.wait(timeout=15) == 0, proc.stderr.read()
                return {"label": label, "cli_read_ms": read_ms, "durable_write_ms": write_ms, **phases}
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

        first = measure("first", 1)
        reopen = measure("reopen", 2)
        with capsys.disabled():
            print(f"\nSCOPED_STARTUP_TIMINGS={json.dumps({'first': first, 'reopen': reopen})}", flush=True)
        assert first["startup_event_queries"] == 0 and reopen["startup_event_queries"] == 0
        assert first["durable_write_ms"] < 2000.0 and reopen["durable_write_ms"] < 2000.0


@pytest.mark.anyio
async def test_expected_run_refuses_stale_reply_and_stop_after_replacement_without_write_or_effects(
    tmp_path: Path,
) -> None:
    stopped: list[str] = []

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        return "run.started", rid, {"host": "local", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def stop_run(_id: str, effect: Effect, _state: State) -> None:
        stopped.append(effect.data["run"])
        return None

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    executors = {
        "run.start": start_run,
        "run.stop": stop_run,
        "run.follow": noop,
        "judge": noop,
        "title": noop,
        "host.release": noop,
    }
    store = log.DriveLog(tmp_path / "drives.db")
    drives = Drives(store, executors, now=lambda: 100.0)
    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.asked", "lane-a", {"text": "alpha"})
        ask_a, coord_a = f"ask-{da.state.seq}", da.state["lane-a"].run
        da.submit("task", ask_a, {"brief": "primary", "role": "operator"})
        task_a, run_a = f"task-{da.state.seq}", f"run-{da.state.seq}"
        da.submit("task", ask_a, {"brief": "sibling", "role": "operator"})
        task_sib, run_sib = f"task-{da.state.seq}", f"run-{da.state.seq}"

        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("lane.asked", "lane-b", {"text": "beta"})
        ask_b = f"ask-{db.state.seq}"
        db.submit("task", ask_b, {"brief": "other drive", "role": "operator"})
        task_b, run_b = f"task-{db.state.seq}", f"run-{db.state.seq}"

        while da.running or db.running:
            await asyncio.gather(*list(da.running), *list(db.running))
        assert da.state[run_a].open and da.state[run_sib].open and db.state[run_b].open

        da.submit("run.ended", run_a, {"outcome": "lost"})
        while da.running:
            await asyncio.gather(*list(da.running))
        rep = next(r.id for r in da.state.live(Run) if r.about == task_a)
        assert rep != run_a and not da.state[run_a].open and da.state[rep].open and db.state[run_b].open

        seq_a, seq_b = da.state.seq, db.state.seq
        rows_a = store.db.execute("select count(*) from events where drive = ?", ("drive-a",)).fetchone()[0]
        rows_b = store.db.execute("select count(*) from events where drive = ?", ("drive-b",)).fetchone()[0]
        pend_a = da.log.pending()
        assert stopped == []

        def send(kind: str, **data: Any) -> dict[str, Any]:
            return drives.answer({"drive": "drive-a", "kind": kind, "subject": task_a, "data": data})

        for kind, body in (
            ("task.answered", {"text": "stale", "expected_run": run_a}),
            ("task.answered", {"run": coord_a, "text": "stale", "expected_run": run_a}),
            ("task.stopped", {"why": "stale", "expected_run": run_a}),
            ("task.stopped", {"why": "other drive", "expected_run": run_b}),
        ):
            assert "refused" in send(kind, **body)

        assert da.state.seq == seq_a and db.state.seq == seq_b
        assert store.db.execute("select count(*) from events where drive = ?", ("drive-a",)).fetchone()[0] == rows_a
        assert store.db.execute("select count(*) from events where drive = ?", ("drive-b",)).fetchone()[0] == rows_b
        assert da.log.pending() == pend_a and not da.running and stopped == []
        assert da.state[task_a].open and da.state[rep].open and da.state[rep].inbox == ()
        assert da.state[task_sib].open and da.state[run_sib].open
        assert db.state[task_b].open and db.state[run_b].open and db.state[run_b].inbox == ()

        ok_ans = send("task.answered", run=coord_a, text="hit", expected_run=rep)
        assert "seq" in ok_ans and da.state[task_a].open and da.state[rep].inbox == (ok_ans["seq"],)
        assert db.state[run_b].inbox == () and stopped == []

        ok_stop = send("task.stopped", why="done", expected_run=rep)
        assert "seq" in ok_stop
        while da.running:
            await asyncio.gather(*list(da.running))
        assert not da.state[task_a].open and da.state[task_a].outcome == "stopped"
        assert stopped == [rep]
        assert da.state[task_sib].open and da.state[run_sib].open
        assert db.state[task_b].open and db.state[run_b].open

        seq_done = da.state.seq
        assert "refused" in send("task.stopped", why="again", expected_run=rep)
        assert da.state.seq == seq_done
    finally:
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_joined_answers_option_identity_nested_ask_shell_token_undo_and_scoped_stream(tmp_path: Path) -> None:
    import re as _re

    clock, db_path, delivered = [100.0], tmp_path / "drives.db", list[dict[str, Any]]()

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def publish(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        pid = effect.data["post"]
        return "post.published", pid, {"ref": f"web/{pid}", "drawn": "d"}

    async def deliver(_id: str, effect: Effect, _state: State) -> None:
        delivered.append(dict(effect.data))

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    inert = ("run.follow", "run.check", "run.stop", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell", "change.read")
    executors = {"run.start": start_run, "publish": publish, "deliver_answer": deliver, **{k: noop for k in inert}}

    async def boot() -> tuple[log.DriveLog, Drives, web.Web, int]:
        st = log.DriveLog(db_path)
        dr = Drives(st, executors, now=lambda: clock[0], slots=PhysicalSlots(local=4, jobs=4))
        ch = web.Web(dr)
        urls = await ch.listen(port=0)
        return st, dr, ch, int(urls[0].rsplit(":", 1)[1].rstrip("/"))

    async def shutdown(st: log.DriveLog, dr: Drives, ch: web.Web) -> None:
        await ch.close()
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        st.db.close()

    async def open_sse(port: int, path: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, Any, dict[str, Any]]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
        await w.drain()
        await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 5.0)
        dec, buf = zlib.decompressobj(31), bytearray()
        while b"\n\n" not in buf:
            buf += dec.decompress(await asyncio.wait_for(r.read(65536), 5.0))
        first, _, rest = bytes(buf).partition(b"\n\n")
        return r, w, (dec, bytearray(rest)), json.loads(first.decode().splitlines()[1].split(": ", 1)[1])

    async def next_sse(r: asyncio.StreamReader, state_buf: tuple[Any, bytearray]) -> dict[str, Any]:
        dec, buf = state_buf
        while b"\n\n" not in buf:
            buf += dec.decompress(await asyncio.wait_for(r.read(65536), 5.0))
        idx = buf.index(b"\n\n")
        frame = bytes(buf[:idx]).decode().splitlines()
        del buf[: idx + 2]
        return json.loads(frame[1].split(": ", 1)[1])

    st, dr, ch, port = await boot()
    try:
        da, db = dr.open("drive-a"), dr.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("drive.started", "lane-b", {"drive": {"deliverable": "Beta", "items": [{"id": "w1", "worker": "builder", "brief": "b1"}]}})
        da_ask = next(a.id for a in da.state.live(Ask) if a.mail)
        da_task = next(t.id for t in da.state.live(Task) if t.ask == da_ask)
        run_a = next(r.id for r in da.state.live(Run) if r.about == da_task)
        db_ask = next(a.id for a in db.state.live(Ask) if a.mail)
        db_task = next(t.id for t in db.state.live(Task) if t.ask == db_ask)
        run_b = next(r.id for r in db.state.live(Run) if r.about == db_task)
        while da.running or db.running:
            await asyncio.gather(*list(da.running), *list(db.running))

        # Nested ask under da_ask inside drive-a; originating worker must belong to drive-a.
        da.submit("lane.asked", "lane-a", {"text": "nested child ask", "parent": da_ask})
        nested_ask = next(a.id for a in da.state.live(Ask) if a.parent == da_ask)
        assert nested_ask != "drive-a" and nested_ask != da_ask
        assert "refused" in dr.answer({"drive": "drive-a", "kind": "decide", "subject": nested_ask, "data": {"run": run_b, "request_id": "req-cross", "doc": YES_NO}}, local=False)
        assert "refused" in dr.answer({"drive": "drive-a", "kind": "decide", "subject": "lane-a", "data": {"run": run_a, "request_id": "req-bad", "doc": YES_NO}}, local=False)

        # Validated decide with request_id + originating run on nested ask succeeds via dr.answer;
        # stored equal-label doc tests distinct option IDs through commit, retry, and deliver_answer.
        asked_yn = dr.answer({"drive": "drive-a", "kind": "decide", "subject": nested_ask, "data": {"run": run_a, "request_id": "req-orig-yn", "doc": YES_NO}}, local=False)
        assert "seq" in asked_yn
        dup_doc = {
            "title": "Pick lane path",
            "blocks": [{"kind": "options", "options": [
                {"label": "Proceed", "detail": "Fast path"},
                {"label": "Proceed", "detail": "Safe path"},
            ]}],
        }
        da.submit("decide", nested_ask, {"run": run_a, "request_id": "req-orig-nested", "doc": dup_doc})
        dec_id = f"dec-{da.state.seq}"
        # Also put Approval & PastQueue in drive-a to confirm exclusion from option_id projection and /api/answers.
        head_p = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
        app_id, pq_id = f"acme/repo#1@{head_p[:7]}", "pq-1"
        _persist_subjects(
            st,
            "drive-a",
            Change(id="acme/repo#1", wait=OWNER, repo="acme/repo", number=1, ask=da_ask, lane="lane-a", head=head_p, active=100.0, read=head_p, approval=app_id),
            Approval(id=app_id, wait=OWNER, ask=da_ask, lane="lane-a", change="acme/repo#1", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}]}]}),
            PastQueue(id=pq_id, wait=OWNER, ask=da_ask, lane="lane-a", change="acme/repo#1", head=head_p, doc={"blocks": [{"kind": "options", "options": [{"label": "Keep"}]}]}),
        )
        da.state = st.load("drive-a")
        while da.running:
            await asyncio.gather(*list(da.running))

        # Extract real joined shell token from GET / HTML.
        c_shell, _, body_shell = await http_get_full(port, "/")
        assert c_shell == 200
        m_tok = _re.search(r'<meta name="ccu-token" content="([^"]+)">', body_shell.decode())
        assert m_tok is not None
        shell_token = m_tok.group(1)

        # Open scoped SSE streams on both drive-a and drive-b.
        ra, wa, bufa, snapa = await open_sse(port, "/stream?drive=drive-a")
        rb, wb, bufb, _ = await open_sse(port, "/stream?drive=drive-b")
        try:
            dec_view = snapa["view"]["decisions"][dec_id]
            opts = dec_view["options"]
            assert len(opts) == 2 and opts[0]["label"] == opts[1]["label"] == "Proceed" and opts[0]["id"] != opts[1]["id"]
            assert snapa["view"]["decisions"][app_id]["options"] == [APPROVE] and "revision" not in snapa["view"]["decisions"][app_id]
            assert snapa["view"]["decisions"][pq_id]["options"] == ["Keep"] and "revision" not in snapa["view"]["decisions"][pq_id]
            rev = dec_view["revision"]
            second_opt = opts[1]["id"]

            # Reject bad auth, extra label/position fields, wrong drive, unknown option, and Approval/PastQueue.
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "r-bad-auth"}, None))[0] == 403
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "r-extra", "label": "Proceed"}, shell_token))[0] == 400
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-b", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "r-wrong-d"}, shell_token))[0] == 409
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": dec_id, "option_id": "Proceed", "revision": rev, "request_id": "r-raw-lbl"}, shell_token))[0] == 409
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": app_id, "option_id": second_opt, "revision": rev, "request_id": "r-app"}, shell_token))[0] == 400
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": pq_id, "option_id": second_opt, "revision": rev, "request_id": "r-pq"}, shell_token))[0] == 400

            # Authenticated POST /api/answers using joined shell token -> delivers actual selected drive "drive-a" + option_id + original question request_id!
            code_a, _, body_a = await http_post_full(
                port, "/api/answers",
                {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "ans-req-1"},
                shell_token,
            )
            assert code_a == 200
            rcpt = json.loads(body_a)
            assert rcpt == {"saved": True, "private": True, "receipt": da.state[dec_id].answer_seq, "option_id": second_opt, "label": "Proceed"}
            while da.running:
                await asyncio.gather(*list(da.running))
            assert delivered == [{
                "drive": "drive-a",
                "run": run_a,
                "request_id": "req-orig-nested",
                "decision": dec_id,
                "answer": "Proceed",
                "answer_seq": rcpt["receipt"],
                "option_id": second_opt,
            }]

            # Scoped stream change reaches drive-a board after answer, NOT drive-b.
            ch.flush()
            delta_ans = await next_sse(ra, bufa)
            assert delta_ans["view"]["decisions"][dec_id]["answer"] == "Proceed"
            assert delta_ans["view"]["decisions"][dec_id]["answer_seq"] == rcpt["receipt"]
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(rb.read(1), 0.05)

            # Receipt-bound Undo via existing /act with answer_seq (wrong seq -> 409, matching seq -> 200 & scoped stream update).
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"undo:{dec_id}", "answer_seq": rcpt["receipt"] + 99}, shell_token))[0] == 409
            c_u, _, _ = await http_post_full(port, "/act", {"drive": "drive-a", "action": f"undo:{dec_id}", "answer_seq": rcpt["receipt"]}, shell_token)
            assert c_u == 200 and da.state[dec_id].open and da.state[dec_id].answer is None
            ch.flush()
            delta_undo = await next_sse(ra, bufa)
            assert delta_undo["view"]["decisions"][dec_id]["open"] is True and delta_undo["view"]["decisions"][dec_id]["answer"] is None
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(rb.read(1), 0.05)

            # Answer again with new request_id, then restart and prove idempotent retry + conflict refusal.
            c_a2, _, b_a2 = await http_post_full(
                port, "/api/answers",
                {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "ans-req-2"},
                shell_token,
            )
            assert c_a2 == 200
            rcpt2 = json.loads(b_a2)
            while da.running:
                await asyncio.gather(*list(da.running))
            assert len(delivered) == 2
        finally:
            wa.close()
            wb.close()
    finally:
        await shutdown(st, dr, ch)

    # Restart and verify idempotent retry returns original receipt with zero extra delivery, conflicting reuse returns 409.
    st2, dr2, ch2, port2 = await boot()
    try:
        dr2.started()
        dr2.resume()
        c_rep, _, b_rep = await http_post_full(
            port2, "/api/answers",
            {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "ans-req-2"},
            ch2.token,
        )
        assert c_rep == 200 and json.loads(b_rep) == rcpt2 and len(delivered) == 2
        c_conf, _, _ = await http_post_full(
            port2, "/api/answers",
            {"drive": "drive-a", "id": dec_id, "option_id": opts[0]["id"], "revision": rev, "request_id": "ans-req-2"},
            ch2.token,
        )
        assert c_conf == 409 and len(delivered) == 2
    finally:
        await shutdown(st2, dr2, ch2)


@pytest.mark.anyio
async def test_web_act_steer_dispatches_single_steer_run_for_active_worker_only_no_resume(tmp_path: Path) -> None:
    steered: list[dict[str, Any]] = []
    started: list[str] = []

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        started.append(rid)
        return "run.started", rid, {"host": "local", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1, "driver": pi.DRIVER}

    async def fake_steer(_id: str, effect: Effect, _state: State) -> None:
        steered.append(dict(effect.data))

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    execs = {"run.start": start_run, "run.steer": fake_steer, **{k: noop for k in ("run.follow", "run.stop", "judge", "title", "publish", "react", "cci.follow", "cci.reads")}}
    store = log.DriveLog(tmp_path / "steer-web.db")
    drives = Drives(store, execs, now=lambda: 100.0, slots=PhysicalSlots(local=4, jobs=2))
    channel = web.Web(drives)
    urls = await channel.listen(port=0)
    port = int(urls[0].rsplit(":", 1)[1].rstrip("/"))
    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.asked", "lane-a", {"text": "alpha"})
        ask_a, coord_a = f"ask-{da.state.seq}", da.state["lane-a"].run
        da.submit("task", ask_a, {"brief": "active worker", "role": "operator"})
        task_a, run_a = f"task-{da.state.seq}", f"run-{da.state.seq}"
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("lane.asked", "lane-b", {"text": "beta"})
        ask_b = f"ask-{db.state.seq}"
        db.submit("task", ask_b, {"brief": "other worker", "role": "operator"})
        run_b = f"run-{db.state.seq}"
        while da.running or db.running:
            await asyncio.gather(*list(da.running), *list(db.running))

        # Auth, origin, fromCustom, blank text, cross-drive, coordinator refusals.
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"steer:{run_a}", "value": "hi"}, None))[0] == 403
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"steer:{run_a}", "value": "hi"}, channel.token, origin="http://evil.invalid"))[0] == 403
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"steer:{run_a}", "value": "hi", "fromCustom": True}, channel.token))[0] == 403
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"steer:{run_a}", "value": "   "}, channel.token))[0] == 400
        assert (await http_post_full(port, "/act", {"drive": "drive-b", "action": f"steer:{run_a}", "value": "hi"}, channel.token))[0] == 409
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"steer:{coord_a}", "value": "hi"}, channel.token))[0] == 409
        assert steered == []

        # Valid steer on active worker dispatches once to steer_run({drive, run, text}).
        c_ok, _, b_ok = await http_post_full(port, "/act", {"drive": "drive-a", "action": f"steer:{run_a}", "value": "focus on tests"}, channel.token)
        assert c_ok == 200 and json.loads(b_ok)["status"] == "queued"
        assert steered == [{"drive": "drive-a", "run": run_a, "text": "focus on tests"}]

        # Ended run is refused with 409 and NEVER resumed or restarted.
        starts_before = len(started)
        da.submit("run.ended", run_a, {"outcome": "ok"})
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"steer:{run_a}", "value": "too late"}, channel.token))[0] == 409
        assert len(steered) == 1 and len(started) == starts_before
        assert db.state[run_b].open
    finally:
        await channel.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_scoped_approval_get_eligibility_and_post_receipt_head_bound_and_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbound: list[str] = []

    async def noop(_id: str, effect: Effect, _state: State) -> None:
        if effect.kind in ("enqueue", "withdraw", "change.read"):
            outbound.append(effect.kind)
        return None

    execs = {k: noop for k in ("run.start", "run.follow", "publish", "react", "judge", "title", "enqueue", "withdraw", "change.read", "change.grade")}
    db_path = tmp_path / "approval-drives.db"

    async def boot() -> tuple[log.DriveLog, Drives, web.Web, int]:
        st = log.DriveLog(db_path)
        dr = Drives(st, execs, now=lambda: 100.0)
        ch = web.Web(dr, owner="owner@example.test")
        urls = await ch.listen(port=0)
        return st, dr, ch, int(urls[0].rsplit(":", 1)[1].rstrip("/"))

    async def shutdown(st: log.DriveLog, dr: Drives, ch: web.Web) -> None:
        await ch.close()
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        st.db.close()

    h1 = "1111111122222222333333334444444455555555"
    h2 = "aaaaaaaabbbbbbbbccccccccddddddddeeeeeeee"
    app_ok, app_unread = f"acme/app#7@{h1[:7]}", f"acme/app#8@{h2[:7]}"
    st, dr, ch, port = await boot()
    try:
        da, db, dp = dr.open("drive-a"), dr.open("drive-b"), dr.open("drive-p")
        for d, ln in ((da, "lane-a"), (db, "lane-b"), (dp, "lane-p")):
            d.submit("lane.configured", ln, {"channel": f"C-{ln}"})
            d.submit("lane.asked", ln, {"text": f"ask {ln}"})
        ask_a = next(a.id for a in da.state.live(Ask))
        ask_p = next(a.id for a in dp.state.live(Ask))
        _persist_subjects(
            st,
            "drive-a",
            Change(id="acme/app#7", wait=OWNER, repo="acme/app", number=7, ask=ask_a, lane="lane-a", head=h1, active=100.0, read=h1, title="Eligible PR", verdict="green", fresh=True, approval=app_ok),
            Approval(id=app_ok, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/app#7", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}]}]}),
            Change(id="acme/app#8", wait=OWNER, repo="acme/app", number=8, ask=ask_a, lane="lane-a", head=h2, active=100.0, read="", title="Unread PR", verdict="pending", approval=app_unread),
            Approval(id=app_unread, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/app#8", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}]}]}),
        )
        _persist_subjects(
            st,
            "drive-p",
            Change(id="acme/app#9", wait=OWNER, repo="acme/app", number=9, ask=ask_p, lane="lane-p", head=h1, active=100.0, read=h1, title="Paused PR", verdict="green", approval=f"acme/app#9@{h1[:7]}"),
            Approval(id=f"acme/app#9@{h1[:7]}", wait=OWNER, ask=ask_p, lane="lane-p", change="acme/app#9", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}]}]}),
        )
        st.pause("drive-p")
        da.state, dp.state = st.load("drive-a"), st.load("drive-p")

        # GET eligibility: eligible -> ["approve"]; unread head -> []; paused drive -> [].
        url_ok = f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_ok, safe='')}"
        url_un = f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_unread, safe='')}"
        url_p = f"/api/drives/drive-p/lanes/lane-p/approval?id={quote(f'acme/app#9@{h1[:7]}', safe='')}"
        assert json.loads((await http_get(port, url_ok))[1])["actions"] == ["approve"]
        assert json.loads((await http_get(port, url_un))[1])["actions"] == []
        assert json.loads((await http_get(port, url_p))[1])["actions"] == []

        # POST auth, validation, scoping, stale/unread head, paused drive.
        assert (await http_post_full(port, url_ok, {"action": "approve", "head": h1, "request_id": "ap-1"}, None))[0] == 403
        assert (await http_post_full(port, url_ok, {"action": "approve", "head": h1, "request_id": "ap-1"}, ch.token, origin="http://other.invalid"))[0] == 403
        assert (await http_post_full(port, url_ok, {"action": "hold", "head": h1, "request_id": "ap-1"}, ch.token))[0] == 400
        assert (await http_post_full(port, f"/api/drives/drive-b/lanes/lane-a/approval?id={quote(app_ok, safe='')}", {"action": "approve", "head": h1, "request_id": "ap-1"}, ch.token))[0] == 404
        assert (await http_post_full(port, f"/api/drives/drive-a/lanes/wrong/approval?id={quote(app_ok, safe='')}", {"action": "approve", "head": h1, "request_id": "ap-1"}, ch.token))[0] == 404
        assert (await http_post_full(port, url_ok, {"action": "approve", "head": h2, "request_id": "ap-stale"}, ch.token))[0] == 409
        assert (await http_post_full(port, url_un, {"action": "approve", "head": h2, "request_id": "ap-un"}, ch.token))[0] == 409
        assert (await http_post_full(port, url_p, {"action": "approve", "head": h1, "request_id": "ap-p"}, ch.token))[0] == 409

        # Valid POST commits normal head-bound approval and returns real receipt.
        c_ap, _, b_ap = await http_post_full(port, url_ok, {"action": "approve", "head": h1, "request_id": "ap-1"}, ch.token)
        assert c_ap == 200
        rcpt = json.loads(b_ap)
        assert rcpt == {"approved": True, "action": "approve", "head": h1, "request_id": "ap-1", "receipt": da.state[app_ok].answer_seq}
        assert not da.state[app_ok].open and da.state[app_ok].answer == APPROVE and da.state["acme/app#7"].approved == h1
        assert (await http_get(port, url_ok))[0] == 404
    finally:
        await shutdown(st, dr, ch)

    # Restart: identical retry returns same 200 receipt; conflicting request_id or second request_id gets 409.
    st2, dr2, ch2, port2 = await boot()
    try:
        c_retry, _, b_retry = await http_post_full(port2, url_ok, {"action": "approve", "head": h1, "request_id": "ap-1"}, ch2.token)
        assert c_retry == 200 and json.loads(b_retry) == rcpt
        assert (await http_post_full(port2, url_ok, {"action": "approve", "head": h2, "request_id": "ap-1"}, ch2.token))[0] == 409
        assert (await http_post_full(port2, url_ok, {"action": "approve", "head": h1, "request_id": "ap-2"}, ch2.token))[0] == 409
    finally:
        await shutdown(st2, dr2, ch2)


@pytest.mark.anyio
async def test_pre_transfer_legacy_worker_calls_without_drive_through_adoption(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import select as _select

    from cc_unichat import effects as _effects
    from cc_unichat import run as _run
    from tests.test_pi_resident import make_test_daemon, setup_fake_env, ticking, wait_until

    if not hasattr(_select, "kqueue"):
        monkeypatch.setattr(_run, "watched", ticking)
    home, _, log_file, gate_dir = setup_fake_env(tmp_path, monkeypatch)
    monkeypatch.setattr(_effects, "HOME", home)
    monkeypatch.setattr(_run, "HOME", home)
    monkeypatch.setitem(_run.PROFILES["role"], "find", {**_run.PROFILES["role"]["find"], "model": "pi:neon"})

    # 1. Start a REAL worker on the legacy single-log build (env has CCU_RUN and NO CCU_DRIVE).
    legacy_daemon = make_test_daemon(home)
    try:
        legacy_daemon.submit("lane.configured", "lane-a", {"channel": "C1", "model": "pi:neon", "driver": pi.DRIVER})
        legacy_daemon.submit("lane.asked", "lane-a", {"text": "legacy drive alpha"})
        await wait_until(lambda: next((r for r in legacy_daemon.state.of(Run) if r.role == "owner" and not r.open), None))
        ask_a = next(a.id for a in legacy_daemon.state.of(Ask))
        legacy_daemon.submit("task", ask_a, {"brief": "HOLD:pre1 legacy worker", "role": "find"})
        pid1 = await wait_until(lambda: (p := gate_dir / "pre1.ready").is_file() and int(p.read_text()))
        w1 = await wait_until(
            lambda: (r := next((x for x in legacy_daemon.state.live(Run) if x.role == "find"), None)) and r.stream and r
        )
        assert w1.pid == pid1
        # Verify the legacy build launched this worker with NO CCU_DRIVE.
        launch_rows = [json.loads(ln) for ln in log_file.read_text().splitlines() if json.loads(ln).get("op") == "launch"]
        w1_launch = next(r for r in launch_rows if r.get("pid") == pid1)
        assert w1_launch.get("drive", "") == ""

        # Also add a second lane + drive and a pre-transfer open remote run on drive-b.
        legacy_daemon.submit("lane.configured", "lane-b", {"channel": "C2"})
        legacy_daemon.submit("lane.asked", "lane-b", {"text": "legacy drive beta"})
        ask_b = next(a.id for a in legacy_daemon.state.of(Ask) if a.id != ask_a)
        legacy_daemon.submit("task", ask_b, {"brief": "remote work", "role": "builder"})
        rem_run = next(r.id for r in legacy_daemon.state.live(Run) if r.role == "builder")
        rem_start_id = next(eid for eid, e in legacy_daemon.log.pending("run.start") if e.data["run"] == rem_run)
        legacy_daemon.submit(
            "run.started",
            rem_run,
            {"host": "bx-rem", "workspace": "ws-beta", "stream": str(tmp_path / "rem.jsonl"), "pid": 2},
            done=rem_start_id,
        )

        for t in list(legacy_daemon.running):
            t.cancel()
        if legacy_daemon.timer:
            legacy_daemon.timer.cancel()
        if legacy_daemon.running:
            await asyncio.gather(*list(legacy_daemon.running), return_exceptions=True)
        legacy_daemon.log.db.close()
        _run.SENT.clear()
        _run.STEERING.clear()
        assert _run.living(pid1)

        # 2. Transfer legacy DB into multi-drive DriveLog via carry() and boot scoped Drives + Web.
        carried_home = tmp_path / "carried"
        carried_home.mkdir()
        legacy_ro = Log(home / "log.db", readonly=True)
        carried_store = log.DriveLog(carried_home / "log.db")
        try:
            log.carry(legacy_ro, carried_store, {"lane-a": ask_a, "lane-b": ask_b})
        finally:
            legacy_ro.db.close()

        async def check_run(eid: str, effect: Effect, state: State) -> Any:
            if effect.data["run"] == rem_run:
                return "run.alive", rem_run, {}
            return await _effects.EXECUTORS["run.check"](eid, effect, state)

        async def follow_run(eid: str, effect: Effect, state: State) -> Any:
            if effect.data["run"] == rem_run:
                return None
            return await _effects.EXECUTORS["run.follow"](eid, effect, state)

        async def noop(_id: str, _effect: Effect, _state: State) -> None:
            return None

        execs = dict(_effects.EXECUTORS) | {
            "run.check": check_run,
            "run.follow": follow_run,
            **{k: noop for k in ("publish", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell")},
        }
        drives = Drives(carried_store, execs, slots=PhysicalSlots(local=4, jobs=2))
        channel = web.Web(drives, owner="owner@example.test")
        peer_node = ["ws-beta"]

        async def fake_whois(*_args: str) -> str:
            return json.dumps({"Node": {"Name": f"{peer_node[0]}.example.invalid."}, "UserProfile": {"LoginName": "tagged-devices"}})

        monkeypatch.setattr(web, "run", fake_whois)
        sock = carried_home / "ccu.sock"
        drives.started()
        unix_srv = await drives.listen(sock)
        tailnet_srv = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
        tport = tailnet_srv.sockets[0].getsockname()[1]
        try:
            da = drives.daemons[ask_a]
            await wait_until(lambda: not any(e.kind == "run.check" for _, e in da.log.pending()))
            assert da.state[w1.id].open and da.state[w1.id].pid == pid1

            # 3. Actual old client calls WITHOUT CCU_DRIVE from the adopted legacy worker!
            # 3a. Local mode=ro reads (ccu show / show --list / spend / log)
            got_show, err_show = ccu.local_read({"kind": "show", "subject": w1.about, "data": {"run": w1.id}}, carried_home)
            assert err_show is None and got_show["id"] == w1.about
            got_list, err_list = ccu.local_read({"kind": "show", "subject": "", "data": {"run": w1.id, "list": True}}, carried_home)
            assert err_list is None and "lane-a" in got_list and "lane-b" not in got_list
            got_spend, err_spend = ccu.local_read({"kind": "spend", "subject": "", "data": {"run": w1.id}}, carried_home)
            assert err_spend is None and "dollars" in got_spend
            got_log, err_log = ccu.local_read({"kind": "log", "subject": "", "data": {"run": w1.id, "limit": 5}}, carried_home)
            assert err_log is None and got_log["events"]

            # 3b. Local ccu.sock JSONL calls (inbox, problem, tell) without drive
            raw_inbox = await asyncio.to_thread(ccu.wire, {"kind": "inbox", "subject": w1.id, "data": {"run": w1.id}}, carried_home)
            assert "items" in json.loads(raw_inbox)
            raw_prob = await asyncio.to_thread(ccu.wire, {"kind": "problem", "subject": "pre-transfer-check", "data": {"run": w1.id, "words": "legacy env ok"}}, carried_home)
            assert "seq" in json.loads(raw_prob)

            # 3c. Remote pre-transfer worker POST /ccu WITHOUT drive (authenticated by Tailscale node).
            c_rem, _, b_rem = await http_post_full(tport, "/ccu", {"kind": "show", "subject": rem_run}, None, origin="")
            assert c_rem == 200 and json.loads(b_rem)["workspace"] == "ws-beta", (c_rem, b_rem)
            # Conflicting explicit drive on remote /ccu is refused 403.
            assert (await http_post_full(tport, "/ccu", {"drive": ask_a, "kind": "show", "subject": rem_run}, None, origin=""))[0] == 403

            # 4. Strict refusals: missing drive without run, conflicting explicit drive, ambiguity, closed run.
            assert ccu.local_read({"kind": "show", "subject": "lane-a", "data": {}}, carried_home)[1] == "drive id is required"
            assert "refused" in json.loads(await asyncio.to_thread(ccu.wire, {"kind": "show", "subject": "lane-a", "data": {}}, carried_home))
            assert "belongs to" in (ccu.local_read({"kind": "show", "subject": w1.about, "data": {"run": w1.id, "drive": ask_b}}, carried_home)[1] or "")
            assert "belongs to" in json.loads(await asyncio.to_thread(ccu.wire, {"drive": ask_b, "kind": "inbox", "subject": w1.id, "data": {"run": w1.id}}, carried_home)).get("refused", "")

            # Conflicting explicit drive on local /box is refused 403.
            br, bw = await asyncio.open_unix_connection(str(sock))
            try:
                box_body = json.dumps({"drive": ask_b, "run": w1.id, "command": "echo hi"}).encode()
                bw.write(f"POST /box HTTP/1.1\r\nHost: localhost\r\nContent-Length: {len(box_body)}\r\n\r\n".encode() + box_body)
                await bw.drain()
                box_resp = await asyncio.wait_for(br.read(), 5.0)
                assert b"403" in box_resp.split(b"\r\n", 1)[0] and b"belongs to" in box_resp
            finally:
                bw.close()

            # Ambiguity across drives (simulated duplicate persisted run row bypassing one_drive trigger) is refused everywhere.
            carried_store.db.execute("drop trigger if exists one_drive")
            raw_w1 = carried_store.db.execute("select data from subjects where drive = ? and id = ?", (ask_a, w1.id)).fetchone()[0]
            carried_store.db.execute("insert into subjects values(?, ?, 'Run', ?)", (ask_b, w1.id, raw_w1))
            assert "ambiguous" in (ccu.local_read({"kind": "show", "subject": w1.about, "data": {"run": w1.id}}, carried_home)[1] or "")
            assert "ambiguous" in json.loads(await asyncio.to_thread(ccu.wire, {"kind": "inbox", "subject": w1.id, "data": {"run": w1.id}}, carried_home)).get("refused", "")
            carried_store.db.execute("delete from subjects where drive = ? and id = ?", (ask_b, w1.id))

            # Finish worker -> closed run without drive is refused!
            (gate_dir / "pre1.go").write_text("go")
            await wait_until(lambda: not da.state[w1.id].open)
            assert "closed" in (ccu.local_read({"kind": "show", "subject": w1.about, "data": {"run": w1.id}}, carried_home)[1] or "")
            assert "closed" in json.loads(await asyncio.to_thread(ccu.wire, {"kind": "inbox", "subject": w1.id, "data": {"run": w1.id}}, carried_home)).get("refused", "")
        finally:
            unix_srv.close()
            tailnet_srv.close()
            for dm in drives.daemons.values():
                if dm.timer:
                    dm.timer.cancel()
                for t in list(dm.running):
                    t.cancel()
            carried_store.db.close()
    finally:
        await pi.terminate_residents(home)
        for p in (home / "runs").glob("*.pid"):
            await pi.terminate_group(_run.read_pid(p))


@pytest.mark.anyio
async def test_scoped_drive_runs_pagination_and_worker_steps_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(*_: Any) -> None:
        return None

    def make_stream(name: str, lines: tuple[str, ...]) -> Path:
        p = tmp_path / f"{name}.jsonl"
        rows = [
            json.dumps({"type": "assistant", "message": {"role": "assistant", "content": [{"type": "tool_use", "id": f"t-{i}", "name": "Bash", "input": {"command": f"echo {txt}"}}]}})
            + "\n"
            + json.dumps({"type": "user", "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": f"t-{i}", "content": txt}]}})
            for i, txt in enumerate(lines, 1)
        ]
        p.write_text("\n".join(rows) + "\n")
        return p

    store = log.DriveLog(tmp_path / "drives.db")
    drives = Drives(store, dict.fromkeys(("react", "judge", "run.start", "publish", "title"), noop), now=lambda: 1_700_020_000.0, slots=PhysicalSlots())
    da, db = drives.open("drive:a"), drives.open("drive-b")
    da.ready = db.ready = True
    ch = web.Web(drives)
    try:
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.asked", "lane-a", {"text": "Drive A work"})
        ask_a = f"ask-{da.state.seq}"
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("lane.asked", "lane-b", {"text": "Drive B work"})
        ask_b = f"ask-{db.state.seq}"
        for dm in (da, db):
            while dm.running:
                await asyncio.gather(*list(dm.running), return_exceptions=True)

        s_live = make_stream("live", ("live-step-1", "live-step-2"))
        s_fin = make_stream("fin", ("fin-step-1",))
        s_b = make_stream("other", ("other-drive-secret",))
        t_a = Task(id="task-a", wait=None, ask=ask_a, lane="lane-a", brief="Verify synthetic cache", title="Verify synthetic cache")
        _persist_subjects(
            store,
            "drive:a",
            t_a,
            Run(id="run-live", wait=OWNER, role="implement", about="task-a", lane="lane-a", model="sonnet", started=1_700_019_900.0, title="Live worker", stream=str(s_live)),
            Run(id="run-judge", wait=None, role="judge", about=ask_a, lane="lane-a", outcome="ok", finished=1_700_019_800.0, title="Internal judge"),
            Run(id="run-f3", wait=None, role="builder", about="task-a", lane="lane-a", model="sonnet", outcome="ok", started=1_700_018_000.0, finished=1_700_019_000.0, title="Newest finished", stream=str(s_fin)),
            Run(id="run-f2", wait=None, role="review", about="task-a", lane="lane-a", model="sonnet", outcome="failed", started=1_700_017_000.0, finished=1_700_018_000.0, title="Tied finished B"),
            Run(id="run-f1", wait=None, role="builder", about="task-a", lane="lane-a", model="sonnet", outcome="ok", started=1_700_016_000.0, finished=1_700_018_000.0),
            Run(id="run-f0", wait=None, role="builder", about="task-a", lane="lane-a", model="sonnet", outcome="ok", started=1_700_000_000.0, finished=1_700_000_500.0, title="Older day run"),
        )
        _persist_subjects(
            store,
            "drive-b",
            Run(id="run-b-fin", wait=None, role="builder", about=ask_b, lane="lane-b", outcome="ok", finished=1_700_019_500.0, title="Foreign finished", stream=str(s_b)),
        )
        arc_ask = Ask(id="archive-c", wait=None, words="Archived", source="C3/1.0", lane="lane-c", title="Archived drive", title_digest="manual")
        arc_run = Run(id="run-arc", wait=None, role="builder", about="archive-c", lane="lane-c", outcome="ok", finished=1_699_000_000.0, title="Archived worker", stream=str(s_fin))
        store.of("archive-c").persist(State(), State({s.id: s for s in (arc_ask, arc_run)}, 5), {})
        store.db.execute("insert or replace into state values('archive-c', 'inert', '1')")

        [url] = await ch.listen(0)
        port = int(url.rsplit(":", 1)[1].rstrip("/"))
        sql_log: list[str] = []
        opened: list[str] = []
        assert ch._ro_store is not None and ch._loop is not None
        orig_of = ch._ro_store.of
        monkeypatch.setattr(ch._ro_store, "of", lambda did: (opened.append(did), orig_of(did))[1])
        done = threading.Event()
        ch._loop.call_soon_threadsafe(lambda: (ch._ro_store.db.set_trace_callback(sql_log.append), done.set()))
        assert await asyncio.to_thread(done.wait, 5.0)

        det_a = json.loads((await http_get(port, "/api/drives/drive%3Aa"))[1])
        assert det_a["has_finished_runs"] is True
        assert all(set(r) == {"id", "title", "about", "role", "model", "started"} for r in det_a["running"])
        det_arc = json.loads((await http_get(port, "/api/drives/archive-c"))[1])
        assert det_arc["has_finished_runs"] is True

        sql_log.clear()
        opened.clear()
        c1, h1, b1 = await http_get_full(port, "/api/drives/drive%3Aa/runs?limit=2")
        assert c1 == 200 and h1["cache-control"] == "no-store" and h1["x-content-type-options"] == "nosniff"
        assert set(opened) == {"drive:a"} and not any("from events" in q.lower() for q in sql_log)
        p1 = json.loads(b1)
        assert [r["id"] for r in p1["runs"]] == ["run-f3", "run-f2"]
        assert p1["runs"][0]["has_steps"] is True and p1["runs"][1]["has_steps"] is False
        assert p1["next_before"] == "1700018000.0:run-f2"

        _persist_subjects(
            store,
            "drive:a",
            Run(id="run-f4", wait=None, role="builder", about="task-a", lane="lane-a", outcome="ok", finished=1_700_019_950.0, title="Arrived later"),
        )
        c2, _, b2 = await http_get_full(port, f"/api/drives/drive%3Aa/runs?limit=2&before={quote(p1['next_before'], safe='')}")
        assert c2 == 200
        p2 = json.loads(b2)
        assert [r["id"] for r in p2["runs"]] == ["run-f1", "run-f0"]
        assert p2["runs"][0]["title"] == "Verify synthetic cache"
        assert p2["next_before"] is None

        c_arc, h_arc, b_arc = await http_get_full(port, "/api/drives/archive-c/runs")
        assert c_arc == 200 and h_arc["cache-control"] == "no-store"
        assert [r["id"] for r in json.loads(b_arc)["runs"]] == ["run-arc"]
        for bad in (
            "/api/drives/drive%3Aa/runs?before=not-a-cursor",
            "/api/drives/drive%3Aa/runs?before=nan:run-1",
            "/api/drives/drive%3Aa/runs?limit=0",
            "/api/drives/drive%3Aa/runs?limit=abc",
        ):
            cb, hb, _ = await http_get_full(port, bad)
            assert cb == 400 and hb["cache-control"] == "no-store", bad
        assert (await http_get_full(port, "/api/drives/missing/runs"))[0] == 404

        tok = {"X-CCU-Token": ch.token}
        assert (await http_get(port, "/api/run/run-live/steps?drive=drive%3Aa"))[0] == 403
        assert (await http_get(port, "/api/run/run-live/steps", tok))[0] == 400
        assert (await http_get(port, "/api/run/run-live/steps?drive=drive%3Aa&after=bad", tok))[0] == 400
        assert (await http_get(port, "/api/run/run-b-fin/steps?drive=drive%3Aa", tok))[0] == 404

        c_sl, _, b_sl = await http_get_full(port, "/api/run/run-live/steps?drive=drive%3Aa&after=0", tok)
        assert c_sl == 200 and [s["output"] for s in json.loads(b_sl)["steps"]] == ["live-step-1", "live-step-2"]
        c_sf, _, b_sf = await http_get_full(port, "/api/run/run-f3/steps?drive=drive%3Aa&after=0", tok)
        assert c_sf == 200 and [s["output"] for s in json.loads(b_sf)["steps"]] == ["fin-step-1"]
        c_sa, _, b_sa = await http_get_full(port, "/api/run/run-arc/steps?drive=archive-c&after=0", tok)
        assert c_sa == 200 and [s["output"] for s in json.loads(b_sa)["steps"]] == ["fin-step-1"]
    finally:
        await ch.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_drive_detail_and_on_demand_spend_without_persistence_or_history_scan(
    tmp_path: Path,
) -> None:
    async def noop(*_: Any) -> None:
        return None

    ny = ZoneInfo("America/New_York")
    day1_early = datetime(2026, 12, 26, 15, 0, tzinfo=ny).timestamp()
    day2_late_est = datetime(2026, 12, 27, 21, 0, tzinfo=ny).timestamp()
    day3_noon = datetime(2026, 12, 28, 12, 0, tzinfo=ny).timestamp()
    day4_noon = datetime(2026, 12, 29, 12, 0, tzinfo=ny).timestamp()
    now_box = [day3_noon]

    store = log.DriveLog(tmp_path / "drives.db")
    drives = Drives(store, dict.fromkeys(("react", "judge", "run.start", "publish", "title"), noop), now=lambda: now_box[0], slots=PhysicalSlots())
    channel = web.Web(drives)
    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        da.submit("budget.configured", BUDGET, DEFAULT | {"zone": "America/New_York", "scoped": True})
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.asked", "lane-a", {"text": "Alpha drive"})
        ask_a = f"ask-{da.state.seq}"

        older_1 = Run(id="run-old-1", wait=None, role="builder", about=ask_a, lane="lane-a", outcome="ok", dollars=4.25, started=day1_early - 60, finished=day1_early)
        older_2 = Run(id="run-old-2", wait=None, role="builder", about=ask_a, lane="lane-a", outcome="ok", dollars=5.5, started=day2_late_est - 60, finished=day2_late_est)
        today_done = Run(id="run-tod-1", wait=None, role="builder", about=ask_a, lane="lane-a", outcome="ok", dollars=1.25, started=day3_noon - 120, finished=day3_noon - 30)
        today_live = Run(id="run-tod-2", wait=Wait(deadline=day3_noon + 600), role="builder", about=ask_a, lane="lane-a", dollars=0.75, started=day3_noon - 10)
        held_run = Run(id="run-held-1", wait=until("hold-box"), role="builder", about=ask_a, lane="lane-a", dollars=9.99, held={"run": "run-held-1", "role": "builder", "about": ask_a})
        box_hold = Hold(id="hold-box", wait=Wait(deadline=day4_noon + 3600), why="quota")
        _persist_subjects(store, "drive-a", older_1, older_2, today_done, today_live, held_run, box_hold)
        da.state = store.load("drive-a")
        late_old = Run(id="run-old-late", wait=None, role="builder", about=ask_a, lane="lane-a", outcome="lost", dollars=0.0, started=day1_early - 30, finished=day1_early)
        _persist_subjects(store, "drive-a", late_old)
        da.state = store.load("drive-a")
        da.submit("run.usage", "run-old-late", {"dollars": 0.5, "tokens": {"m/input": 10}, "scoped": True})

        db.submit("budget.configured", BUDGET, DEFAULT | {"zone": "UTC", "scoped": True})
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("lane.asked", "lane-b", {"text": "Beta drive"})

        assert store.db.execute("select count(*) from state where key = 'spend_total'").fetchone()[0] == 0

        [url] = await channel.listen(0)
        port = int(url.rsplit(":", 1)[1].rstrip("/"))

        sql_log: list[str] = []
        done = threading.Event()
        assert channel._ro_store is not None and channel._loop is not None
        channel._loop.call_soon_threadsafe(lambda: (channel._ro_store.db.set_trace_callback(sql_log.append), done.set()))
        assert await asyncio.to_thread(done.wait, 5.0)

        code_a, _, body_a = await http_get_full(port, "/api/drives/drive-a")
        assert code_a == 200
        det_a = json.loads(body_a)
        assert det_a["spend"] == {"usd": 2.0, "window": "today America/New_York", "zone": "America/New_York"}
        assert det_a["spend"]["usd"] == spend.summary(da.state, day3_noon)["dollars"]
        assert not any("$.dollars" in q for q in sql_log), sql_log
        assert not any("kind in ('run')" in q.lower() or "kind = 'run' order by" in q.lower() for q in sql_log), sql_log

        sql_log.clear()
        code_sa, _, body_sa = await http_get_full(port, "/api/drives/drive-a/spend")
        assert code_sa == 200
        assert json.loads(body_sa) == {
            "usd": 2.0,
            "window": "today America/New_York",
            "zone": "America/New_York",
            "all_time_usd": 12.25,
        }
        assert not any("from events" in q.lower() for q in sql_log), sql_log

        code_b, _, body_b = await http_get_full(port, "/api/drives/drive-b")
        assert code_b == 200
        assert json.loads(body_b)["spend"] == {"usd": 0.0, "window": "today UTC", "zone": "UTC"}
        code_sb, _, body_sb = await http_get_full(port, "/api/drives/drive-b/spend")
        assert code_sb == 200
        assert json.loads(body_sb) == {"usd": 0.0, "window": "today UTC", "zone": "UTC", "all_time_usd": 0.0}
        code_miss, _, _ = await http_get_full(port, "/api/drives/unknown-drive/spend")
        assert code_miss == 404

        _persist_subjects(store, "drive-a", replace(today_live, wait=None, outcome="ok", finished=day3_noon + 10))
        da.state = store.load("drive-a")
        now_box[0] = day4_noon
        sql_log.clear()
        code_next, _, body_next = await http_get_full(port, "/api/drives/drive-a")
        assert code_next == 200
        assert json.loads(body_next)["spend"] == {"usd": 0.0, "window": "today America/New_York", "zone": "America/New_York"}
        assert not any("$.dollars" in q for q in sql_log), sql_log
        code_next_s, _, body_next_s = await http_get_full(port, "/api/drives/drive-a/spend")
        assert code_next_s == 200
        assert json.loads(body_next_s) == {
            "usd": 0.0,
            "window": "today America/New_York",
            "zone": "America/New_York",
            "all_time_usd": 12.25,
        }

        da.submit("budget.configured", BUDGET, DEFAULT | {"zone": "America/Los_Angeles", "scoped": True})
        code_la, _, body_la = await http_get_full(port, "/api/drives/drive-a")
        assert code_la == 200
        assert json.loads(body_la)["spend"] == {"usd": 0.0, "window": "today Pacific", "zone": "America/Los_Angeles"}
        code_la_s, _, body_la_s = await http_get_full(port, "/api/drives/drive-a/spend")
        assert code_la_s == 200
        assert json.loads(body_la_s) == {
            "usd": 0.0,
            "window": "today Pacific",
            "zone": "America/Los_Angeles",
            "all_time_usd": 12.25,
        }
        assert store.db.execute("select count(*) from state where key = 'spend_total'").fetchone()[0] == 0
    finally:
        await channel.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_scoped_controls_ask_coordinator_and_stop_worker_delivery_and_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stopped, worker_steered = list[str](), list[dict[str, Any]]()

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        return "run.started", rid, {"host": "local", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def stop_run(_id: str, effect: Effect, _state: State) -> None:
        stopped.append(effect.data["run"])

    async def steer_run(_id: str, effect: Effect, _state: State) -> None:
        worker_steered.append(dict(effect.data))

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    execs = {
        "run.start": start_run,
        "run.stop": stop_run,
        "run.steer": steer_run,
        **{k: noop for k in ("run.follow", "judge", "title", "publish", "react", "cci.follow", "cci.reads", "host.release")},
    }
    store = log.DriveLog(tmp_path / "scoped-controls.db")
    drives = Drives(store, execs, now=lambda: 100.0, slots=PhysicalSlots(local=6, jobs=2))
    channel = web.Web(drives, owner="owner@example.test")
    whois_login = ["other@example.test"]

    async def fake_whois(*_args: str) -> str:
        return json.dumps({"UserProfile": {"LoginName": whois_login[0]}})

    monkeypatch.setattr(web, "run", fake_whois)
    urls = await channel.listen(port=0)
    port = int(urls[0].rsplit(":", 1)[1].rstrip("/"))
    tsrv = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
    tport = tsrv.sockets[0].getsockname()[1]
    try:
        da, db, dp = drives.open("drive-a"), drives.open("drive-b"), drives.open("drive-p")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "operator", "brief": "alpha work"}]}})
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("drive.started", "lane-b", {"drive": {"deliverable": "Beta", "items": [{"id": "w1", "worker": "operator", "brief": "beta work"}]}})
        dp.submit("lane.configured", "lane-p", {"channel": "C3"})
        dp.submit("drive.started", "lane-p", {"drive": {"deliverable": "Paused", "items": [{"id": "w1", "worker": "operator", "brief": "paused work"}]}})
        while da.running or db.running or dp.running:
            await asyncio.gather(*list(da.running), *list(db.running), *list(dp.running))
        store.pause("drive-p")

        task_a = next(t.id for t in da.state.live(Task))
        run_a = next(r.id for r in da.state.live(Run) if r.about == task_a)
        task_b = next(t.id for t in db.state.live(Task))
        run_b = next(r.id for r in db.state.live(Run) if r.about == task_b)
        asks_a = {a.id for a in da.state.of(Ask)}

        det_a = json.loads((await http_get(port, "/api/drives/drive-a"))[1])
        assert det_a["coordinator"] == "lane-a" and det_a["stoppable"] == {run_a: task_a}
        det_p = json.loads((await http_get(port, "/api/drives/drive-p"))[1])
        assert det_p["coordinator"] is None and det_p["stoppable"] == {}

        ask_body = {"drive": "drive-a", "action": "ask", "value": "Check shard plan", "request_id": "ask-1", "lane": "lane-a"}
        stop_body = {"drive": "drive-a", "action": f"stop:{task_a}", "value": "no longer needed", "expected_run": run_a, "request_id": "stop-1"}
        for payload in (ask_body, stop_body):
            assert (await http_post_full(port, "/act", payload, None))[0] == 403
            assert (await http_post_full(port, "/act", payload, channel.token, origin="http://evil.invalid"))[0] == 403
            assert (await http_post_full(port, "/act", payload | {"fromCustom": True}, channel.token))[0] == 403
            assert (await http_post_full(tport, "/act", payload, channel.token))[0] == 403

        seq_a0, seq_b0 = da.state.seq, db.state.seq
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "ask", "value": "   ", "request_id": "ask-blank"}, channel.token))[0] == 400
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "ask", "value": "hi"}, channel.token))[0] == 400
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "ask", "value": "wrong lane", "request_id": "ask-w", "lane": "lane-b"}, channel.token))[0] == 409
        assert (await http_post_full(port, "/act", {"drive": "drive-p", "action": "ask", "value": "paused", "request_id": "ask-p", "lane": "lane-p"}, channel.token))[0] == 409
        assert da.state.seq == seq_a0 and db.state.seq == seq_b0

        c_ask, _, b_ask = await http_post_full(port, "/act", ask_body, channel.token)
        assert c_ask == 200
        ask_res = json.loads(b_ask)
        assert ask_res["status"] == "queued" and ask_res["lane"] == "lane-a" and ask_res["request_id"] == "ask-1"
        while da.running or db.running:
            await asyncio.gather(*list(da.running), *list(db.running))
        [ev_ask] = da.log.events([ask_res["seq"]])
        assert ev_ask.kind == "cci.record" and ev_ask.data["text"] == "Check shard plan" and ev_ask.data["request_id"] == "ask-1"
        assert da.state["lane-a"].run is not None and db.state["lane-b"].run is None
        assert {a.id for a in da.state.of(Ask)} == asks_a and worker_steered == []
        c_dup, _, b_dup = await http_post_full(port, "/act", ask_body, channel.token)
        assert c_dup == 200 and json.loads(b_dup)["seq"] == ask_res["seq"]
        assert (await http_post_full(port, "/act", ask_body | {"value": "different"}, channel.token))[0] == 409
        det_a_coord = json.loads((await http_get(port, "/api/drives/drive-a"))[1])
        assert det_a_coord["stoppable"] == {run_a: task_a} and da.state["lane-a"].run not in det_a_coord["stoppable"]

        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_a}", "value": "x"}, channel.token))[0] == 400
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_a}", "value": "x", "expected_run": "   "}, channel.token))[0] == 400
        assert (await http_post_full(port, "/act", {"drive": "drive-b", "action": f"stop:{task_a}", "value": "x", "expected_run": run_a, "request_id": "stop-wd"}, channel.token))[0] == 409
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "stop:lane-a", "value": "x", "expected_run": da.state["lane-a"].run, "request_id": "stop-ln"}, channel.token))[0] == 409
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_a}", "value": "x", "expected_run": run_b, "request_id": "stop-rb"}, channel.token))[0] == 409

        da.submit("run.ended", run_a, {"outcome": "lost"})
        while da.running:
            await asyncio.gather(*list(da.running))
        rep_a = next(r.id for r in da.state.live(Run) if r.about == task_a)
        assert rep_a != run_a
        seq_before_stale = da.state.seq
        assert (await http_post_full(port, "/act", stop_body, channel.token))[0] == 409
        assert da.state.seq == seq_before_stale and da.state[task_a].open and da.state[rep_a].open and stopped == []

        c_st, _, b_st = await http_post_full(
            port,
            "/act",
            {"drive": "drive-a", "action": f"stop:{task_a}", "value": "replaced enough", "expected_run": rep_a, "request_id": "stop-ok"},
            channel.token,
        )
        assert c_st == 200
        st_res = json.loads(b_st)
        [ev_stop] = da.log.events([st_res["seq"]])
        assert (ev_stop.kind, ev_stop.subject, ev_stop.data) == (
            "task.stopped",
            task_a,
            {"why": "replaced enough", "source": "web", "expected_run": rep_a, "request_id": "stop-ok"},
        )
        while da.running:
            await asyncio.gather(*list(da.running))
        assert not da.state[task_a].open and da.state[task_a].outcome == "stopped" and stopped == [rep_a]
        assert db.state[task_b].open and db.state[run_b].open
        assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_a}", "value": "again", "expected_run": rep_a, "request_id": "stop-2"}, channel.token))[0] == 409
    finally:
        tsrv.close()
        await tsrv.wait_closed()
        await channel.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


async def _open_sse(port: int, path: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, tuple[Any, bytearray], dict[str, Any]]:
    r, w = await asyncio.open_connection("127.0.0.1", port)
    w.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
    await w.drain()
    await asyncio.wait_for(r.readuntil(b"\r\n\r\n"), 5.0)
    dec, buf = zlib.decompressobj(31), bytearray()
    while b"\n\n" not in buf:
        buf += dec.decompress(await asyncio.wait_for(r.read(65536), 5.0))
    first, _, rest = bytes(buf).partition(b"\n\n")
    return r, w, (dec, bytearray(rest)), json.loads(first.decode().splitlines()[1].split(": ", 1)[1])


async def _next_sse(r: asyncio.StreamReader, state_buf: tuple[Any, bytearray]) -> dict[str, Any]:
    dec, buf = state_buf
    while b"\n\n" not in buf:
        buf += dec.decompress(await asyncio.wait_for(r.read(65536), 5.0))
    idx = buf.index(b"\n\n")
    frame = bytes(buf[:idx]).decode().splitlines()
    del buf[: idx + 2]
    return json.loads(frame[1].split(": ", 1)[1])


@pytest.mark.anyio
async def test_scoped_board_questions_and_web_replies_isolation_sse_and_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    judged: list[dict[str, Any]] = []
    db_path = tmp_path / "board-questions.db"

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        return "run.started", rid, {"host": "local", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def record_judge(_id: str, effect: Effect, _state: State) -> None:
        judged.append(dict(effect.data))

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    async def fail_slack(*_args: Any) -> Any:
        raise AssertionError("slack executor must not be called for web questions or web replies")

    async def fake_whois(*_a: str) -> str:
        return json.dumps({"UserProfile": {"LoginName": "other@example.test"}})

    monkeypatch.setattr(web, "core_publish", fail_slack)
    monkeypatch.setattr(web, "core_react", fail_slack)
    monkeypatch.setattr(web, "run", fake_whois)

    execs = {
        "run.start": start_run,
        "publish": web.published,
        "react": web.reacted,
        "judge": record_judge,
        **{k: noop for k in ("run.stop", "run.steer", "run.follow", "title", "cci.follow", "cci.reads", "host.release")},
    }

    async def boot() -> tuple[log.DriveLog, Drives, web.Web, int, asyncio.Server, int]:
        st = log.DriveLog(db_path)
        dr = Drives(st, execs, now=lambda: 100.0, slots=PhysicalSlots(local=6, jobs=2))
        ch = web.Web(dr, owner="owner@example.test")
        [url] = await ch.listen(port=0)
        tsrv = await asyncio.start_server(lambda r, w: ch.handle(r, w, False), "127.0.0.1", 0)
        return st, dr, ch, int(url.rsplit(":", 1)[1].rstrip("/")), tsrv, tsrv.sockets[0].getsockname()[1]

    async def shutdown(st: log.DriveLog, dr: Drives, ch: web.Web, tsrv: asyncio.Server) -> None:
        tsrv.close()
        await tsrv.wait_closed()
        await ch.close()
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        st.db.close()

    st, dr, ch, port, tsrv, tport = await boot()
    try:
        da, db, dp = dr.open("drive-a"), dr.open("drive-b"), dr.open("drive-p")
        da.submit("lane.configured", "lane-a", {"channel": "web/lane-a"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "operator", "brief": "alpha work"}]}})
        ask_a = next(a.id for a in da.state.live(Ask) if a.mail)
        da.submit("decide", ask_a, {"doc": YES_NO})
        dec_a = f"dec-{da.state.seq}"

        db.submit("lane.configured", "lane-b", {"channel": "web/lane-b"})
        db.submit("drive.started", "lane-b", {"drive": {"deliverable": "Beta", "items": [{"id": "w1", "worker": "operator", "brief": "beta work"}]}})
        ask_b = next(a.id for a in db.state.live(Ask) if a.mail)
        db.submit("decide", ask_b, {"doc": YES_NO})
        dec_b = f"dec-{db.state.seq}"

        dp.submit("lane.configured", "lane-p", {"channel": "web/lane-p"})
        dp.submit("drive.started", "lane-p", {"drive": {"deliverable": "Paused", "items": [{"id": "w1", "worker": "operator", "brief": "paused work"}]}})
        while da.running or db.running or dp.running:
            await asyncio.gather(*list(da.running), *list(db.running), *list(dp.running))
        st.pause("drive-p")
        st.of("archive-c").persist(State(), State({"archive-c": Ask(id="archive-c", wait=None, words="Arc", source="web/arc", lane="lane-c")}, 1), {})
        st.db.execute("insert or replace into state values('archive-c', 'inert', '1')")

        ra, wa, bufa, snapa = await _open_sse(port, "/stream?drive=drive-a")
        rb, wb, bufb, snapb = await _open_sse(port, "/stream?drive=drive-b")
        try:
            assert snapa["view"]["questions"] == [] and snapb["view"]["questions"] == []

            q_item_body = {"drive": "drive-a", "action": "question", "value": "Why option A?", "request_id": "q-1", "about": dec_a}
            assert (await http_post_full(port, "/act", q_item_body, None))[0] == 403
            assert (await http_post_full(port, "/act", q_item_body, ch.token, origin="http://evil.invalid"))[0] == 403
            assert (await http_post_full(port, "/act", q_item_body | {"fromCustom": True}, ch.token))[0] == 403
            assert (await http_post_full(tport, "/act", q_item_body, ch.token))[0] == 403

            seq_a0, seq_b0 = da.state.seq, db.state.seq
            assert (await http_post_full(port, "/act", {"action": "question", "value": "hi", "request_id": "q-nd"}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "missing", "action": "question", "value": "hi", "request_id": "q-uk"}, ch.token))[0] == 404
            assert (await http_post_full(port, "/act", {"drive": "archive-c", "action": "question", "value": "hi", "request_id": "q-in"}, ch.token))[0] == 409
            assert (await http_post_full(port, "/act", {"drive": "drive-p", "action": "question", "value": "hi", "request_id": "q-ps"}, ch.token))[0] == 409
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "question", "value": "  ", "request_id": "q-bl"}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "question", "value": "hi"}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "question", "value": "hi", "request_id": "q-ba", "about": "  "}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "question", "value": "cross", "request_id": "q-xb", "about": dec_b}, ch.token))[0] == 409
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "question", "value": "nope", "request_id": "q-ms", "about": "dec-999"}, ch.token))[0] == 409
            assert da.state.seq == seq_a0 and db.state.seq == seq_b0

            # Item-linked question in drive-a.
            c1, h1, b1 = await http_post_full(port, "/act", q_item_body, ch.token)
            assert c1 == 200 and h1["cache-control"] == "no-store" and h1["x-content-type-options"] == "nosniff"
            r1 = json.loads(b1)
            assert r1 == {"seq": r1["seq"], "request_id": "q-1"}
            while da.running or db.running:
                await asyncio.gather(*list(da.running), *list(db.running))
            [ev1] = da.log.events([r1["seq"]])
            assert ev1.kind == "owner.said" and ev1.subject.startswith("web/")
            uuid.UUID(ev1.subject.removeprefix("web/"))
            ask_q1 = f"ask-{r1['seq']}"
            assert da.state[ask_q1].about == dec_a and da.state[ask_q1].lane == "lane-a" and db.state.seq == seq_b0
            assert not any(j.get("question") == "route" for j in judged)

            ch.flush()
            d1_sse = await _next_sse(ra, bufa)
            assert d1_sse["view"]["questions"] == [{"request_id": "q-1", "about": dec_a, "text": "Why option A?"}]
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(rb.read(1), 0.05)

            # General question in drive-a (routed in drive-a's lane without about or lane-main).
            q_gen_body = {"drive": "drive-a", "action": "question", "value": "What is left?", "request_id": "q-2"}
            c2, _, b2 = await http_post_full(port, "/act", q_gen_body, ch.token)
            assert c2 == 200
            r2 = json.loads(b2)
            assert r2 == {"seq": r2["seq"], "request_id": "q-2"}
            while da.running or db.running:
                await asyncio.gather(*list(da.running), *list(db.running))
            [ev2] = da.log.events([r2["seq"]])
            assert ev2.kind == "owner.said" and ev2.subject.startswith("web/")
            uuid.UUID(ev2.subject.removeprefix("web/"))
            ask_q2 = f"ask-{r2['seq']}"
            assert da.state[ask_q2].about is None and da.state[ask_q2].lane == "lane-a" and "lane-main" not in da.state.subjects
            assert not any(j.get("question") == "route" for j in judged)

            ch.flush()
            d2_sse = await _next_sse(ra, bufa)
            assert d2_sse["view"]["questions"] == [
                {"request_id": "q-1", "about": dec_a, "text": "Why option A?"},
                {"request_id": "q-2", "text": "What is left?"},
            ]
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(rb.read(1), 0.05)

            # Web replies via real web.published update detail + scoped SSE on drive-a only.
            da.submit("say", ask_q1, {"doc": {"blocks": [{"kind": "text", "text": "Option A keeps latency flat."}]}, "done": True})
            da.submit("say", ask_q2, {"doc": {"blocks": [{"kind": "text", "text": "Only one check left."}]}, "done": True})
            while da.running or db.running:
                await asyncio.gather(*list(da.running), *list(db.running))
            assert not da.state[ask_q1].open and not da.state[ask_q2].open

            want_qs = [
                {"request_id": "q-1", "about": dec_a, "text": "Why option A?", "reply": "Option A keeps latency flat."},
                {"request_id": "q-2", "text": "What is left?", "reply": "Only one check left."},
            ]
            ch.flush()
            d3_sse = await _next_sse(ra, bufa)
            assert d3_sse["view"]["questions"] == want_qs
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(rb.read(1), 0.05)

            # Scoped read check: single-drive detail and no events scan for question receipts/posts.
            sql_q: list[str] = []
            ro_chk = log.DriveLog(db_path, readonly=True)
            try:
                ro_chk.db.set_trace_callback(sql_q.append)
                assert web._load_questions(ro_chk.of("drive-a"), {}) and not any("from events" in q.lower() for q in sql_q)
            finally:
                ro_chk.db.close()

            det_a = json.loads((await http_get(port, "/api/drives/drive-a"))[1])
            det_b = json.loads((await http_get(port, "/api/drives/drive-b"))[1])
            assert det_a["questions"] == want_qs and det_b["questions"] == []

            # Same request_id on drive-b is isolated; existing coordinator ask still steers via cci.record.
            cb, _, bb = await http_post_full(
                port, "/act", {"drive": "drive-b", "action": "question", "value": "Beta question", "request_id": "q-1", "about": dec_b}, ch.token
            )
            assert cb == 200 and json.loads(bb)["request_id"] == "q-1"
            c_steer, _, b_steer = await http_post_full(
                port, "/act", {"drive": "drive-a", "action": "ask", "value": "Focus on tests", "request_id": "steer-1"}, ch.token
            )
            assert c_steer == 200 and json.loads(b_steer)["status"] == "queued"
            while da.running or db.running:
                await asyncio.gather(*list(da.running), *list(db.running))
        finally:
            wa.close()
            wb.close()
    finally:
        await shutdown(st, dr, ch, tsrv)

    # Reopen store/daemons/web and prove idempotent retries + conflict refusal + persisted replies.
    st2, dr2, ch2, port2, tsrv2, _ = await boot()
    try:
        da2, db2 = dr2.open("drive-a"), dr2.open("drive-b")
        seq_after = da2.state.seq
        c_dup, _, b_dup = await http_post_full(port2, "/act", q_item_body, ch2.token)
        assert c_dup == 200 and json.loads(b_dup) == r1 and da2.state.seq == seq_after
        assert (await http_post_full(port2, "/act", q_item_body | {"value": "Changed text"}, ch2.token))[0] == 409
        assert (await http_post_full(port2, "/act", q_item_body | {"about": None}, ch2.token))[0] == 409
        assert da2.state.seq == seq_after
        det_a2 = json.loads((await http_get(port2, "/api/drives/drive-a"))[1])
        det_b2 = json.loads((await http_get(port2, "/api/drives/drive-b"))[1])
        assert det_a2["questions"] == want_qs
        assert det_b2["questions"] == [{"request_id": "q-1", "about": dec_b, "text": "Beta question"}]
        assert db2.state.seq > 0
    finally:
        await shutdown(st2, dr2, ch2, tsrv2)


@pytest.mark.anyio
async def test_scoped_board_queued_task_stop_atomic_race_isolation_and_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stopped: list[str] = []
    db_path = tmp_path / "board-queued-stop.db"

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        return "run.started", rid, {"host": "local", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def stop_run(_id: str, effect: Effect, _state: State) -> None:
        stopped.append(effect.data["run"])

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    async def fake_whois(*_a: str) -> str:
        return json.dumps({"UserProfile": {"LoginName": "other@example.test"}})

    monkeypatch.setattr(web, "run", fake_whois)
    execs = {
        "run.start": start_run,
        "run.stop": stop_run,
        **{k: noop for k in ("run.steer", "run.follow", "judge", "title", "publish", "react", "cci.follow", "cci.reads", "host.release")},
    }

    async def boot() -> tuple[log.DriveLog, Drives, web.Web, int, asyncio.Server, int]:
        st = log.DriveLog(db_path)
        dr = Drives(st, execs, now=lambda: 100.0, slots=PhysicalSlots(local=6, jobs=2))
        ch = web.Web(dr, owner="owner@example.test")
        [url] = await ch.listen(port=0)
        tsrv = await asyncio.start_server(lambda r, w: ch.handle(r, w, False), "127.0.0.1", 0)
        return st, dr, ch, int(url.rsplit(":", 1)[1].rstrip("/")), tsrv, tsrv.sockets[0].getsockname()[1]

    async def shutdown(st: log.DriveLog, dr: Drives, ch: web.Web, tsrv: asyncio.Server) -> None:
        tsrv.close()
        await tsrv.wait_closed()
        await ch.close()
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        st.db.close()

    st, dr, ch, port, tsrv, tport = await boot()
    try:
        da, db, dp = dr.open("drive-a"), dr.open("drive-b"), dr.open("drive-p")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit(
            "drive.started",
            "lane-a",
            {
                "drive": {
                    "deliverable": "Alpha",
                    "items": [
                        {"id": "w1", "worker": "operator", "brief": "Active step"},
                        {"id": "w2", "worker": "operator", "brief": "Queued step one", "after": ["w1"]},
                        {"id": "w3", "worker": "operator", "brief": "Queued step two", "after": ["w1"]},
                    ],
                }
            },
        )
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit(
            "drive.started",
            "lane-b",
            {
                "drive": {
                    "deliverable": "Beta",
                    "items": [
                        {"id": "b1", "worker": "operator", "brief": "Beta active"},
                        {"id": "b2", "worker": "operator", "brief": "Beta queued", "after": ["b1"]},
                    ],
                }
            },
        )
        dp.submit("lane.configured", "lane-p", {"channel": "C3"})
        dp.submit(
            "drive.started",
            "lane-p",
            {
                "drive": {
                    "deliverable": "Paused",
                    "items": [
                        {"id": "p1", "worker": "operator", "brief": "Paused active"},
                        {"id": "p2", "worker": "operator", "brief": "Paused queued", "after": ["p1"]},
                    ],
                }
            },
        )
        while da.running or db.running or dp.running:
            await asyncio.gather(*list(da.running), *list(db.running), *list(dp.running))
        dpq = dr.open("drive-pq")
        dpq.submit("lane.configured", "lane-pq", {"channel": "C4"})
        _persist_subjects(
            st,
            "drive-pq",
            Ask(id="ask-pq", wait=OWNER, words="Paused queued drive", source="C4/1.0", lane="lane-pq", title="Paused queued"),
            Task(id="task-pq-1", wait=OWNER, ask="ask-pq", lane="lane-pq", brief="Wait while paused", title="Wait while paused"),
        )
        dpq.state = st.load("drive-pq")
        st.pause("drive-p")
        st.pause("drive-pq")

        ask_a = next(a.id for a in da.state.live(Ask) if a.mail)
        task_run = next(t.id for t in da.state.live(Task) if t.needs.get("item") == "w1")
        task_q1 = next(t.id for t in da.state.live(Task) if t.needs.get("item") == "w2")
        task_q2 = next(t.id for t in da.state.live(Task) if t.needs.get("item") == "w3")
        run_live = next(r.id for r in da.state.live(Run) if r.about == task_run)
        task_b_run = next(t.id for t in db.state.live(Task) if t.needs.get("item") == "b1")
        task_b_q = next(t.id for t in db.state.live(Task) if t.needs.get("item") == "b2")
        task_p_run = next(t.id for t in dp.state.live(Task) if t.needs.get("item") == "p1")
        task_p_q = next(t.id for t in dp.state.live(Task) if t.needs.get("item") == "p2")
        run_p = next(r.id for r in dp.state.live(Run) if r.about == task_p_run)

        _persist_subjects(
            st, "drive-a", Task(id="task-parent-a", wait=OWNER, ask=ask_a, lane="lane-a", brief="Parent ask", role="parent")
        )
        da.state = st.load("drive-a")

        def assert_queued_work(row: dict[str, Any], tid: str) -> None:
            assert set(row) == {"id", "title", "status"} and row["id"] == tid
            assert isinstance(row["title"], str) and bool(row["title"].strip())
            assert row["status"] == "queued" and row.get("live") is not True and row.get("running") is not True

        det_a = json.loads((await http_get(port, "/api/drives/drive-a"))[1])
        det_b = json.loads((await http_get(port, "/api/drives/drive-b"))[1])
        det_p = json.loads((await http_get(port, "/api/drives/drive-p"))[1])
        det_pq = json.loads((await http_get(port, "/api/drives/drive-pq"))[1])
        assert det_a["stoppable"] == {run_live: task_run}
        assert [q["task"] for q in det_a["queued_stoppable"]] == [task_q1, task_q2]
        assert all(q["title"] for q in det_a["queued_stoppable"])
        assert [q["task"] for q in det_b["queued_stoppable"]] == [task_b_q]
        assert det_p["state"] == "paused" and det_p["queued_stoppable"] == [] and det_p["stoppable"] == {}
        assert det_pq["state"] == "paused" and det_pq["running"] == [] and det_pq["running_count"] == 0
        assert det_pq["queued_stoppable"] == [] and det_pq["stoppable"] == {}
        assert any(r["id"] == run_live and r["about"] == task_run for r in det_a["running"])
        assert any(r["id"] == run_p and r["about"] == task_p_run for r in det_p["running"])
        work_a = {w["id"]: w for w in det_a["work"]}
        work_b = {w["id"]: w for w in det_b["work"]}
        work_p = {w["id"]: w for w in det_p["work"]}
        work_pq = {w["id"]: w for w in det_pq["work"]}
        assert work_a[task_run]["status"] == "working"
        for tid in (task_q1, task_q2, "task-parent-a"):
            assert_queued_work(work_a[tid], tid)
        assert work_b[task_b_run]["status"] == "working"
        assert_queued_work(work_b[task_b_q], task_b_q)
        assert work_p[task_p_run]["status"] == "working"
        assert_queued_work(work_p[task_p_q], task_p_q)
        assert set(work_pq) == {"task-pq-1"}
        assert_queued_work(work_pq["task-pq-1"], "task-pq-1")

        ra, wa, bufa, _ = await _open_sse(port, "/stream?drive=drive-a")
        rb, wb, bufb, _ = await _open_sse(port, "/stream?drive=drive-b")
        try:
            qstop_body = {"drive": "drive-a", "action": f"stop:{task_q1}", "expected_run": None, "value": "dropped from plan", "request_id": "qstop-1"}
            assert (await http_post_full(port, "/act", qstop_body, None))[0] == 403
            assert (await http_post_full(port, "/act", qstop_body, ch.token, origin="http://evil.invalid"))[0] == 403
            assert (await http_post_full(port, "/act", qstop_body | {"fromCustom": True}, ch.token))[0] == 403
            assert (await http_post_full(tport, "/act", qstop_body, ch.token))[0] == 403

            seq_a0, seq_b0 = da.state.seq, db.state.seq
            assert (await http_post_full(port, "/act", {"action": f"stop:{task_q1}", "expected_run": None, "value": "x", "request_id": "q-nd"}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "missing", "action": f"stop:{task_q1}", "expected_run": None, "value": "x", "request_id": "q-uk"}, ch.token))[0] == 404
            assert (await http_post_full(port, "/act", {"drive": "drive-p", "action": f"stop:{task_p_q}", "expected_run": None, "value": "x", "request_id": "q-ps"}, ch.token))[0] == 409
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_q1}", "value": "x", "request_id": "q-noexp"}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_q1}", "expected_run": "", "value": "x", "request_id": "q-emp"}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_q1}", "expected_run": None, "value": "  ", "request_id": "q-why"}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_q1}", "expected_run": None, "value": "x"}, ch.token))[0] == 400
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": "stop:task-parent-a", "expected_run": None, "value": "x", "request_id": "q-par"}, ch.token))[0] == 409
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_run}", "expected_run": None, "value": "x", "request_id": "q-live"}, ch.token))[0] == 409
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"stop:{task_b_q}", "expected_run": None, "value": "x", "request_id": "q-xb"}, ch.token))[0] == 409
            assert da.state.seq == seq_a0 and db.state.seq == seq_b0 and stopped == []

            # Stop queued non-parent task_q1 with explicit expected_run=None.
            c_ok, h_ok, b_ok = await http_post_full(port, "/act", qstop_body, ch.token)
            assert c_ok == 200 and h_ok["cache-control"] == "no-store" and h_ok["x-content-type-options"] == "nosniff"
            ok_res = json.loads(b_ok)
            assert ok_res["request_id"] == "qstop-1" and ok_res["expected_run"] is None
            while da.running or db.running:
                await asyncio.gather(*list(da.running), *list(db.running))
            [ev_q] = da.log.events([ok_res["seq"]])
            assert (ev_q.kind, ev_q.subject, ev_q.data) == (
                "task.stopped",
                task_q1,
                {"why": "dropped from plan", "source": "web", "expected_run": None, "request_id": "qstop-1"},
            )
            assert not da.state[task_q1].open and da.state[task_q1].outcome == "stopped" and da.state[task_q1].why == "dropped from plan"
            assert da.state[task_run].open and da.state[run_live].open and db.state[task_b_q].open and stopped == []

            ch.flush()
            delta_q = await _next_sse(ra, bufa)
            assert [q["task"] for q in delta_q["view"]["queued_stoppable"]] == [task_q2]
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(rb.read(1), 0.05)

            # Atomic race: task_q2 transitions from queued to running inside dm.answer() right before write!
            # Expected: refused 409 before writing task.stopped; newly started worker run_q2 is NEVER targeted!
            orig_wake = da.wake
            raced = [False]

            def start_q2_on_wake() -> None:
                if not raced[0]:
                    raced[0] = True
                    da.submit("run.ended", run_live, {"outcome": "ok"})
                orig_wake()

            monkeypatch.setattr(da, "wake", start_q2_on_wake)
            c_race, _, _ = await http_post_full(
                port,
                "/act",
                {"drive": "drive-a", "action": f"stop:{task_q2}", "expected_run": None, "value": "too late", "request_id": "qstop-race"},
                ch.token,
            )
            monkeypatch.setattr(da, "wake", orig_wake)
            assert c_race == 409 and raced[0]
            while da.running:
                await asyncio.gather(*list(da.running))
            run_q2 = next(r.id for r in da.state.live(Run) if r.about == task_q2)
            assert da.state[task_q2].open and da.state[run_q2].open and stopped == []
            assert not any(e.kind == "task.stopped" and e.subject == task_q2 for e in da.log.events())
            det_a_run = json.loads((await http_get(port, "/api/drives/drive-a"))[1])
            assert any(r["id"] == run_q2 and r["about"] == task_q2 for r in det_a_run["running"])
            work_a_run = {w["id"]: w for w in det_a_run["work"]}
            assert work_a_run[task_q2]["status"] == "working"
            assert_queued_work(work_a_run["task-parent-a"], "task-parent-a")

            # Preserved exact worker stop still stops run_q2 when expected_run matches run_q2.
            wstop_body = {"drive": "drive-a", "action": f"stop:{task_q2}", "expected_run": run_q2, "value": "stop worker", "request_id": "wstop-1"}
            c_ws, _, b_ws = await http_post_full(port, "/act", wstop_body, ch.token)
            assert c_ws == 200
            ws_res = json.loads(b_ws)
            while da.running:
                await asyncio.gather(*list(da.running))
            assert not da.state[task_q2].open and stopped == [run_q2] and db.state[task_b_q].open
        finally:
            wa.close()
            wb.close()
    finally:
        await shutdown(st, dr, ch, tsrv)

    # Reopen and prove idempotent retries + conflict refusal without history scans.
    st2, dr2, ch2, port2, tsrv2, _ = await boot()
    try:
        da2 = dr2.open("drive-a")
        seq_after = da2.state.seq
        c_r1, _, b_r1 = await http_post_full(port2, "/act", qstop_body, ch2.token)
        assert c_r1 == 200 and json.loads(b_r1)["seq"] == ok_res["seq"] and json.loads(b_r1)["request_id"] == "qstop-1"
        c_r2, _, b_r2 = await http_post_full(port2, "/act", wstop_body, ch2.token)
        assert c_r2 == 200 and json.loads(b_r2)["seq"] == ws_res["seq"] and json.loads(b_r2)["request_id"] == "wstop-1"
        assert (await http_post_full(port2, "/act", qstop_body | {"value": "other reason"}, ch2.token))[0] == 409
        assert (await http_post_full(port2, "/act", qstop_body | {"expected_run": run_q2}, ch2.token))[0] == 409
        assert da2.state.seq == seq_after
        sql_s: list[str] = []
        st2.db.set_trace_callback(sql_s.append)
        assert st2.of("drive-a").receipt("stop", "qstop-1") is not None and not any("from events" in q.lower() for q in sql_s)
    finally:
        await shutdown(st2, dr2, ch2, tsrv2)


@pytest.mark.anyio
async def test_scoped_change_detail_cards_approvals_isolation_redaction_stale_and_auth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    execs = {k: noop for k in ("run.start", "run.follow", "publish", "react", "judge", "title", "enqueue", "withdraw", "change.read", "change.grade")}
    store = log.DriveLog(tmp_path / "change-detail.db")
    drives = Drives(store, execs, now=lambda: 100.0)
    ch = web.Web(drives, owner="owner@example.test")
    urls = await ch.listen(port=0)
    port = int(urls[0].rsplit(":", 1)[1].rstrip("/"))
    opened_drives: list[str] = []
    orig_of = log.DriveLog.of
    monkeypatch.setattr(log.DriveLog, "of", lambda self, dr: (opened_drives.append(dr), orig_of(self, dr))[1])
    h1 = "1111111122222222333333334444444455555555"
    h2 = "2222222233333333444444445555555566666666"
    h3_old = "3333333344444444555555556666666677777777"
    h3_new = "4444444455555555666666667777777788888888"
    hb = "5555555566666666777777778888888899999999"
    app_full = f"acme/alpha#11@{h1[:7]}"
    app_norec = f"acme/alpha#12@{h2[:7]}"
    app_stale = f"acme/alpha#13@{h3_old[:7]}"
    app_b = f"acme/beta#21@{hb[:7]}"
    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C-a"})
        da.submit("lane.asked", "lane-a", {"text": "Alpha drive"})
        ask_a = next(a.id for a in da.state.live(Ask))
        db.submit("lane.configured", "lane-b", {"channel": "C-b"})
        db.submit("lane.asked", "lane-b", {"text": "Beta drive"})
        ask_b = next(a.id for a in db.state.live(Ask))
        ch_full = Change(
            id="acme/alpha#11", wait=OWNER, repo="acme/alpha", number=11, ask=ask_a, lane="lane-a", head=h1, read=h1, active=100.0,
            title="feat(api): ✨ Add change detail with ghp_1234567890abcdef",
            body="<!-- internal -->\n## Summary\nUses Authorization: Bearer supersecret999\nSee {page-dec-valid|Valid spec}, {https://docs.example/spec|External}, {page-missing-404|Missing}, {page-dec-wd|Withdrawn}, {page-dec-foreign|Foreign}.\n\nCo-authored-by: Bot <bot@example.test>",
            files=("cc_unichat/web.py", "fixtures/sk-1234567890abcdef.txt"),
            checks={"ci/test": "success", "ci/lint": "failure", "ci/url?token=secretchk99": "success"},
            base="main", branch="feat/change-detail", staging="https://staging.example/do-not-expose", verdict="red", approval=app_full,
        )
        ap_full = Approval(
            id=app_full, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/alpha#11",
            doc={"blocks": [{"kind": "change", "change": "acme/alpha#11"}, {"kind": "options", "options": [{"label": APPROVE}, {"label": "Hold"}], "recommended": "Hold", "reason": "ci/lint failed with X-CCU-Token: tokensecret99 — see {dec-valid|Baseline}"}]},
        )
        ch_norec = Change(id="acme/alpha#12", wait=OWNER, repo="acme/alpha", number=12, ask=ask_a, lane="lane-a", head=h2, read=h2, active=100.0, staging="https://staging.example/omit", verdict="green", approval=app_norec)
        ap_norec = Approval(id=app_norec, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/alpha#12", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}]}]})
        ch_stale = Change(id="acme/alpha#13", wait=OWNER, repo="acme/alpha", number=13, ask=ask_a, lane="lane-a", head=h3_new, read=h3_new, active=100.0, title="Stale approval PR", body="Body at new head", base="main", branch="feat/new-head", verdict="green", approval=app_stale)
        ap_stale = Approval(id=app_stale, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/alpha#13", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}, {"label": "Hold"}], "recommended": APPROVE, "reason": "old head was green"}]})
        ch_unrel = Change(id="acme/other#99", wait=OWNER, repo="acme/other", number=99, ask=None, lane="lane-a", head=h1, read=h1, active=100.0, title="Non-drive PR", body="Must not expose")
        dec_valid = Decision(id="dec-valid", wait=None, ask=ask_a, lane="lane-a", doc=_choice_doc("Valid?", [{"label": "Yes"}]), answer="Yes", answered_at=99.0, answer_seq=1)
        pg_valid = pages.Page(id="page-dec-valid", wait=None, about="dec-valid", lane="lane-a", title="Valid page", at=100.0, blocks=({"kind": "text", "text": "Valid spec"},))
        dec_wd = Decision(id="dec-wd", wait=None, ask=ask_a, lane="lane-a", doc=_choice_doc("Withdrawn?", [{"label": "No"}]))
        pg_wd = pages.Page(id="page-dec-wd", wait=None, about="dec-wd", lane="lane-a", title="Withdrawn page", at=100.0, blocks=({"kind": "text", "text": "Withdrawn secret body"},))
        post_wd = Post(id="post-wd", wait=None, about="dec-wd", channel="C-a", doc=QUESTION, at=100.0, returned=("withdrawn",))
        ch_b = Change(id="acme/beta#21", wait=OWNER, repo="acme/beta", number=21, ask=ask_b, lane="lane-b", head=hb, read=hb, active=100.0, title="Foreign drive PR", body="Foreign secret body", approval=app_b)
        ap_b = Approval(id=app_b, wait=OWNER, ask=ask_b, lane="lane-b", change="acme/beta#21", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}], "recommended": APPROVE, "reason": "foreign"}]})
        dec_b = Decision(id="dec-foreign", wait=None, ask=ask_b, lane="lane-b", doc=_choice_doc("Foreign?", [{"label": "Yes"}]), answer="Yes", answered_at=99.0, answer_seq=1)
        pg_b = pages.Page(id="page-dec-foreign", wait=None, about="dec-foreign", lane="lane-b", title="Foreign page", at=100.0, blocks=({"kind": "text", "text": "Foreign page secret"},))
        visual_blk = {"kind": "visual", "visual": "mermaid", "source": "graph LR\nA-->B", "caption": "Rollout flow"}
        dec_doc = {
            "title": "Pick rollout order",
            "blocks": [
                {"kind": "text", "text": "Review changes before shipping."},
                visual_blk,
                {"kind": "change", "change": "acme/alpha#11"},
                {"kind": "change", "change": "acme/alpha#13"},
                {"kind": "change", "change": "acme/beta#21"},
                {"kind": "change", "change": "acme/other#99"},
                {"kind": "change", "change": "acme/missing#404"},
                {"kind": "options", "options": [{"label": "Ship first"}, {"label": "Wait"}], "recommended": "Ship first", "reason": "Decision-level rationale"},
            ],
        }
        da.submit("decide", ask_a, {"doc": dec_doc})
        _persist_subjects(store, "drive-a", ch_full, ap_full, ch_norec, ap_norec, ch_stale, ap_stale, ch_unrel, dec_valid, pg_valid, dec_wd, pg_wd, post_wd)
        _persist_subjects(store, "drive-b", ch_b, ap_b, dec_b, pg_b)
        da.state, db.state = store.load("drive-a"), store.load("drive-b")

        expected_full = {
            "title": "feat(api): ✨ Add change detail with …",
            "body": "<!-- internal -->\n## Summary\nUses Authorization: Bearer …\nSee {page-dec-valid|Valid spec}, {https://docs.example/spec|External}, {page-missing-404|Missing}, {page-dec-wd|Withdrawn}, {page-dec-foreign|Foreign}.\n\nCo-authored-by: Bot <bot@example.test>",
            "sections": {
                "title": "Add change detail with …",
                "description": "## Summary\nUses Authorization: Bearer …\nSee {page-dec-valid|Valid spec}, {https://docs.example/spec|External}, {page-missing-404|Missing}, {page-dec-wd|Withdrawn}, {page-dec-foreign|Foreign}.",
            },
            "files": ["cc_unichat/web.py", "fixtures/….txt"],
            "checks": {"ci/test": "success", "ci/lint": "failure", "ci/url?token=…": "success"},
            "base": "main",
            "branch": "feat/change-detail",
            "url": "https://github.com/acme/alpha/pull/11",
            "recommended": "Hold",
            "reason": "ci/lint failed with X-CCU-Token: … — see {dec-valid|Baseline}",
        }
        forbidden_bytes = (
            b"ghp_1234567890abcdef",
            b"supersecret999",
            b"sk-1234567890abcdef",
            b"secretchk99",
            b"tokensecret99",
            b"staging.example",
            b"Foreign secret body",
            b"Foreign page secret",
            b"Withdrawn secret body",
            b"Must not expose",
        )

        # 1. GET /api/drives/drive-a: same-drive indexed reads only, redaction, exact shape, unchanged visual/decision rec, rail list unchanged.
        opened_drives.clear()
        code_a, hdrs_a, raw_a = await http_get_full(port, "/api/drives/drive-a")
        assert code_a == 200 and hdrs_a["cache-control"] == "no-store"
        assert set(opened_drives) == {"drive-a"}
        for secret_b in forbidden_bytes:
            assert secret_b not in raw_a
        det_a = json.loads(raw_a)
        assert {a["id"] for a in det_a["approvals"]} == {"acme/alpha#11", "acme/alpha#12", "acme/alpha#13"}
        assert all(set(a) == {"id", "title", "head", "checks", "approval", "lane", "actions"} for a in det_a["approvals"])

        dec = det_a["decisions"][0]
        assert dec["recommended"] == "Ship first" and dec["reason"] == "Decision-level rationale" and dec["links"] == {}
        blks = dec["card_blocks"]
        assert blks[1] == visual_blk
        assert blks[2] == {"kind": "change", "change": "acme/alpha#11", "change_detail": expected_full}
        assert blks[3] == {
            "kind": "change",
            "change": "acme/alpha#13",
            "change_detail": {
                "title": "Stale approval PR",
                "body": "Body at new head",
                "sections": {"title": "Stale approval PR", "description": "Body at new head"},
                "files": [],
                "checks": {},
                "base": "main",
                "branch": "feat/new-head",
                "url": "https://github.com/acme/alpha/pull/13",
                "recommended": None,
                "reason": None,
            },
        }
        assert blks[4] == {"kind": "change", "change": "acme/beta#21", "change_detail": None}
        assert blks[5] == {"kind": "change", "change": "acme/other#99", "change_detail": None}
        assert blks[6] == {"kind": "change", "change": "acme/missing#404", "change_detail": None}

        # 2. Scoped lane approval GET detail: preserves outer verdict, exact change_detail, never invents rec/reason, rejects stale/cross-drive/wrong-lane.
        url_full = f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_full, safe='')}"
        url_norec = f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_norec, safe='')}"
        opened_drives.clear()
        c_f, h_f, raw_f = await http_get_full(port, url_full)
        assert c_f == 200 and h_f["cache-control"] == "no-store" and set(opened_drives) == {"drive-a"}
        for secret_b in forbidden_bytes:
            assert secret_b not in raw_f
        ap_f = json.loads(raw_f)
        assert ap_f["checks"] == "red" and ap_f["actions"] == ["approve"] and ap_f["change_detail"] == expected_full
        assert ap_f["links"] == {
            "page-dec-valid": "/api/pages/page-dec-valid",
            "https://docs.example/spec": "https://docs.example/spec",
            "page-missing-404": None,
            "page-dec-wd": None,
            "page-dec-foreign": None,
            "dec-valid": "/api/pages/page-dec-valid",
        }

        c_n, _, raw_n = await http_get_full(port, url_norec)
        assert c_n == 200 and b"staging.example" not in raw_n
        ap_n = json.loads(raw_n)
        assert ap_n["checks"] == "green" and ap_n["links"] == {} and ap_n["change_detail"] == {
            "title": "",
            "body": "",
            "sections": {},
            "files": [],
            "checks": {},
            "base": "",
            "branch": "",
            "url": "https://github.com/acme/alpha/pull/12",
            "recommended": None,
            "reason": None,
        }
        for bad_url in (
            f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_stale, safe='')}",
            f"/api/drives/drive-a/lanes/lane-b/approval?id={quote(app_b, safe='')}",
            f"/api/drives/drive-b/lanes/lane-a/approval?id={quote(app_full, safe='')}",
            f"/api/drives/drive-a/lanes/wrong-lane/approval?id={quote(app_full, safe='')}",
        ):
            assert (await http_get_full(port, bad_url))[0] == 404

        # 3. Approval POST authorization & stale head unchanged; once approved, closed approval is no longer substituted.
        assert (await http_post_full(port, url_full, {"action": "approve", "head": h1, "request_id": "cd-ap-1"}, None))[0] == 403
        assert (await http_post_full(port, url_full, {"action": "approve", "head": h1, "request_id": "cd-ap-1"}, ch.token, origin="http://other.invalid"))[0] == 403
        assert (await http_post_full(port, url_full, {"action": "approve", "head": h2, "request_id": "cd-ap-stale"}, ch.token))[0] == 409
        c_ok, _, b_ok = await http_post_full(port, url_full, {"action": "approve", "head": h1, "request_id": "cd-ap-1"}, ch.token)
        assert c_ok == 200 and json.loads(b_ok)["approved"] is True
        assert (await http_get_full(port, url_full))[0] == 404
        det_after = json.loads((await http_get(port, "/api/drives/drive-a"))[1])
        cd_after = det_after["decisions"][0]["card_blocks"][2]["change_detail"]
        assert cd_after["recommended"] is None and cd_after["reason"] is None
    finally:
        await ch.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()

