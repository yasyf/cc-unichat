from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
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
from cc_unichat import cci, cli, config, context, intake, log, meta, pages, pi, reduce, run, spend, web, webhook
from cc_unichat.changes import APPROVE, HOLD, REPOS, Approval, Change, PastQueue, Repo
from cc_unichat.daemon import Daemon, Drives, PhysicalSlots
from cc_unichat.log import Log, StateError
from cc_unichat.model import OWNER, Ask, Decision, Effect, Hold, Lane, Post, Record, Release, Ruling, Run, State, Task, Wait, until
from cc_unichat.spend import BUDGET, DEFAULT, Raise, scoped
from tests.cases import QUESTION, YES_NO
from tests.test_context import git, init_docs_repo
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
        assert (await http_get(port, f"/api/run/{run_a}/steps", {"X-CCU-Token": channel.token}))[0] == 400
        assert (await http_get(port, "/stream?drive=missing"))[0] == 404
        assert (await http_get(port, f"/api/run/{run_b}/steps?drive=drive-a", {"X-CCU-Token": channel.token}))[0] == 404
        code_ok, detail_body = await http_get(port, "/api/drives/drive-a")
        assert code_ok == 200 and any(w["id"] == da_task for w in json.loads(detail_body)["work"])
        assert all(w["id"] != db_task for w in json.loads(detail_body)["work"])
        code_h, hist_body = await http_get(port, "/history?drive=drive-a")
        assert code_h == 200 and all(m["subject"] not in (db_ask, db_task, run_b) for m in json.loads(hist_body)["history"])

        reader, stream_writer = await asyncio.open_connection("127.0.0.1", port)
        stream_writer.write(b"GET /stream?drive=drive-a HTTP/1.1\r\nHost: x\r\n\r\n")
        await stream_writer.drain()
        first = await frames(reader)
        assert first["view"]["id"] == "drive-a"
        assert all(w["id"] != db_task for w in first["view"]["work"])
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
        assert web._load_drive_detail(sl, "ask-10", before_mid)["spend"]["usd"] == pytest.approx(ro_before["dollars"])
        assert web._load_drive_detail(sl, "ask-10", after_mid)["spend"]["usd"] == pytest.approx(ro_after["dollars"])
        assert web._load_drive_detail(sl_b, "ask-20", before_mid)["spend"]["usd"] == pytest.approx(ro_b_before["dollars"])
        got_b_after = web._load_drive_detail(sl_b, "ask-20", after_mid)["spend"]
        assert (got_b_after["usd"] if got_b_after else 0.0) == pytest.approx(ro_b_after["dollars"])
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
                assert sync_get("/history?drive=drive-a")[0] == 200
                assert sync_get("/history?drive=drive-b")[0] == 200
                code_l, body_l = sync_get("/api/drives")
                code_a, body_a = sync_get("/api/drives/drive-a")
                code_b, body_b = sync_get("/api/drives/drive-b")
                assert code_l == 200 and {d["id"] for d in json.loads(body_l)["drives"]} == {"drive-a", "drive-b"}
                assert code_a == 200 and json.loads(body_a)["name"] == "Before title"
                assert code_b == 200 and json.loads(body_b)["name"] == "Other drive"
                sse_seq_a, sse_a = sync_sse_first("/stream?drive=drive-a")
                _, sse_b = sync_sse_first("/stream?drive=drive-b")
                assert sse_seq_a == pre_seq_a and sse_a["view"]["name"] == "Before title"
                assert sse_a["view"]["id"] == "drive-a" and sse_b["view"]["name"] == "Other drive"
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
        code_post, body_post = await http_get(port, "/api/drives/drive-a")
        assert code_post == 200 and json.loads(body_post)["name"] == "After title"
        sse_seq_post, sse_post = await sse_first(port, "/stream?drive=drive-a")
        assert sse_seq_post == da.state.seq and sse_seq_post > pre_seq_a
        assert sse_post["view"]["name"] == "After title"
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
        card_visual = {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B", "caption": "Card flow"}
        doc_a1["blocks"].insert(2, card_visual)
        da.submit("decide", ask_a, {"doc": doc_a1})
        d1 = f"dec-{da.state.seq}"
        da.submit("decide", ask_sub, {"doc": _choice_doc("Sub choice?", [{"label": "Opt X"}, {"label": "Opt Y"}])})
        d2 = f"dec-{da.state.seq}"

        trial_sentinel = "TRIAL_SECRET_APPLET_BYTES_991"
        logs_url = "https://logs.example.test/run-42"
        page_visual = {"kind": "visual", "visual": "mermaid", "source": "flowchart TD\n  C --> D", "caption": "Retry flow"}
        report_visual = {"kind": "visual", "visual": "chart", "source": '{"type":"bar","data":[1,2]}', "caption": "Throughput chart"}
        same_ref_dec = web.Decision(id="dec-900", wait=None, ask=ask_a, lane="lane-a", doc=_choice_doc("Baseline?", [{"label": "Keep"}]), answer="Keep", answered_at=99.0, answer_seq=1)
        same_ref_page = pages.Page(id="page-dec-900", wait=None, about="dec-900", lane="lane-a", title="Baseline spec", at=100.0, blocks=({"kind": "text", "text": "Baseline"},))
        withdrawn_dec = web.Decision(id="dec-withdrawn", wait=None, ask=ask_a, lane="lane-a", doc=_choice_doc("Old?", [{"label": "A"}, {"label": "B"}]))
        withdrawn_post = Post(id="post-withdrawn", wait=None, about="dec-withdrawn", channel="C1", doc={"title": "Old?"}, at=98.0, returned=("withdrawn",))
        withdrawn_page = pages.Page(id="page-dec-withdrawn", wait=None, about="dec-withdrawn", lane="lane-a", title="Withdrawn spec", at=98.0, blocks=({"kind": "text", "text": "Withdrawn body"},))
        rich_page = pages.Page(
            id="page-report-1",
            wait=None,
            about=ask_a,
            lane="lane-a",
            post="post-report-1",
            title="Rich benchmark report",
            at=102.0,
            edit=2,
            head={
                "summary": "Walkthrough with Authorization: Bearer topsecretvalue999 and {page-dec-900|Baseline}.",
                "glance": {"tone": "info", "status": "Complete", "next": "Compare {page-report-2|Appendix}", "changed": "Added visual", "secret_key": "DROP_GLANCE"},
                "internal": "DROP_HEAD",
            },
            blocks=(
                {"kind": "text", "text": "See {page-report-2|Appendix}, {page-dec-withdrawn|Withdrawn}, and {page-dec-other|Foreign}."},
                report_visual,
                {"kind": "table", "title": "Metrics", "columns": ["Metric", "Value"], "rows": [["P95", "12 ms"]]},
                {"kind": "links", "title": "Related", "items": [{"label": "Docs", "target": logs_url}, {"label": "Appendix", "target": "page-report-2"}, {"label": "Withdrawn", "target": "page-dec-withdrawn"}]},
            ),
        )
        empty_page = pages.Page(id="page-report-2", wait=None, about=ask_a, lane="lane-a", title="Appendix", at=103.0)
        page_d1 = pages.Page(
            id=f"page-{d1}",
            wait=None,
            about=d1,
            lane="lane-a",
            title="Retry details",
            at=101.0,
            head={
                "summary": "Detailed walkthrough with {https://logs.example.test/run-42|View logs}",
                "glance": {"tone": "warn", "status": "Ready", "next": "Pick region", "changed": "Added latency chart", "extra": "DROP_GLANCE"},
                "internal": "DROP_HEAD",
            },
            blocks=(
                {"kind": "custom", "html": f"<div>{trial_sentinel}</div>"},
                page_visual,
                {"kind": "text", "text": "See {page-dec-900|Baseline spec}, {page-report-1|Rich report}, {page-dec-withdrawn|Withdrawn}, and {page-dec-other|Foreign}."},
                {"kind": "links", "title": "Refs", "items": [{"label": "Logs", "target": logs_url}, {"label": "Baseline", "target": "page-dec-900"}, {"label": "Report", "target": "page-report-1"}]},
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
        _persist_subjects(store, "drive:a", replace(da.state["lane-a"], title="Alpha lane"), same_ref_dec, same_ref_page, withdrawn_dec, withdrawn_post, withdrawn_page, rich_page, empty_page, page_d1, t_work, t_check, run_a, ch_a, ap_a, ch_unrel, ap_unrel)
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
        assert not ({"page_blocks", "story", "glance", "explanation", "tables"} & set(dec1))
        assert "P95: 18 ms" in (dec1["consequences"]["Retry"] or "") and "P95: 0 ms" in (dec1["consequences"]["Pause"] or "")
        assert dec1["card_blocks"][0] == {"kind": "text", "text": "Compare {https://card-note.example/1|Card brief} before picking."}
        assert dec1["card_blocks"][1]["title"] == "Latency table" and dec1["card_blocks"][1]["text"] == "Measured across two regions."
        assert dec1["card_blocks"][2] == card_visual
        assert dec1["links"] == {"https://card-note.example/1": "https://card-note.example/1"}
        assert dec2["links"] == {} and dec2["page_content_url"] is None and dec2["page_url"] is None
        assert dec1["page_url"] == f"/api/pages/page-{d1}?drive=drive%3Aa"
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
        assert p_json["glance"] == {"tone": "warn", "status": "Ready", "next": "Pick region", "changed": "Added latency chart"}
        assert page_visual in p_json["page_blocks"]
        assert trial_sentinel in json.dumps(p_json["page_blocks"])
        assert p_json["links"] == {
            logs_url: logs_url,
            "page-dec-900": "/api/pages/page-dec-900?drive=drive%3Aa",
            "page-report-1": "/api/pages/page-report-1?drive=drive%3Aa",
            "page-dec-withdrawn": None,
            "page-dec-other": None,
        }
        assert "https://card-note.example/1" not in p_json["links"]
        # Cross-drive page request and malformed/wrong hash return 404 no-store.
        c_x, h_x, _ = await http_get_full(port, f"/api/drives/drive-b/pages/page-{d1}/{old_sha}")
        assert c_x == 404 and h_x["cache-control"] == "no-store"
        c_bad, h_bad, _ = await http_get_full(port, f"/api/drives/drive%3Aa/pages/page-{d1}/{'0' * 64}")
        assert c_bad == 404 and h_bad["cache-control"] == "no-store"
        # Existing page_url stays HTML with no-store even when Accept asks for JSON without explicit format=json.
        c_ph, h_ph, b_ph = await http_get_full(port, dec1["page_url"], {"Accept": "application/json"})
        assert c_ph == 200 and "text/html" in h_ph["content-type"] and h_ph["cache-control"] == "no-store" and b"Retry details" in b_ph
        c_rh, h_rh, b_rh = await http_get_full(port, "/api/pages/page-report-1?drive=drive%3Aa", {"Accept": "application/json"})
        assert c_rh == 200 and "text/html" in h_rh["content-type"] and h_rh["cache-control"] == "no-store" and "content-security-policy" in h_rh and b"topsecretvalue999" not in b_rh

        # 4b. Linked standalone rich page JSON: full blocks, glance fields, scoped links, redaction, no private fields, indexed & off-writer.
        writer_calls: list[Any] = []
        orig_on_writer = channel._on_writer
        monkeypatch.setattr(channel, "_on_writer", lambda coro: (writer_calls.append(coro), orig_on_writer(coro))[1])
        sql_log.clear()
        opened_drives.clear()
        c_sp, h_sp, b_sp = await http_get_full(port, "/api/pages/page-report-1?drive=drive%3Aa&format=json")
        assert c_sp == 200 and h_sp["content-type"].startswith("application/json") and h_sp["cache-control"] == "no-store" and h_sp["x-content-type-options"] == "nosniff"
        assert writer_calls == [] and set(opened_drives) == {"drive:a"} and not any("from events" in q.lower() for q in sql_log)
        for q in (q for q in sql_log if q.lstrip().lower().startswith("select") and "from subjects" in q.lower()):
            assert not any("SCAN " in r[3] for r in store.db.execute(f"explain query plan {q}")), q
        for leak in (b"topsecretvalue999", b"DROP_GLANCE", b"DROP_HEAD", b"post-report-1"):
            assert leak not in b_sp
        rp = json.loads(b_sp)
        assert set(rp) == {"id", "title", "story", "glance", "page_blocks", "links"}
        assert rp["id"] == "page-report-1" and rp["title"] == "Rich benchmark report"
        assert rp["story"] == "Walkthrough with Authorization: Bearer … and {page-dec-900|Baseline}."
        assert rp["glance"] == {"tone": "info", "status": "Complete", "next": "Compare {page-report-2|Appendix}", "changed": "Added visual"}
        assert rp["page_blocks"] == list(rich_page.blocks) and report_visual in rp["page_blocks"]
        assert rp["links"] == {"page-dec-900": "/api/pages/page-dec-900?drive=drive%3Aa", "page-report-2": "/api/pages/page-report-2?drive=drive%3Aa", "page-dec-withdrawn": None, "page-dec-other": None, logs_url: logs_url}
        c_ep, h_ep, b_ep = await http_get_full(port, "/api/pages/page%2Dreport%2D2?drive=drive%3Aa&format=json")
        assert c_ep == 200 and h_ep["cache-control"] == "no-store" and json.loads(b_ep) == {"id": "page-report-2", "title": "Appendix", "story": None, "glance": None, "page_blocks": [], "links": {}}
        for bad_pg, want in (
            ("/api/pages/page-dec-withdrawn?drive=drive%3Aa&format=json", 404),
            ("/api/pages/page-dec-withdrawn?drive=drive%3Aa", 404),
            ("/api/pages/page-missing-404?drive=drive%3Aa&format=json", 404),
            ("/api/pages/page-report-1?drive=drive-b&format=json", 404),
            ("/api/pages/page-dec-other?drive=drive%3Aa&format=json", 404),
            ("/api/pages/page-report-1?drive=unknown-drive&format=json", 404),
            ("/api/pages/page-report-1?drive=&format=json", 400),
            ("/api/pages/bad-id?drive=drive%3Aa&format=json", 404),
        ):
            c_bp, h_bp, _ = await http_get_full(port, bad_pg)
            assert c_bp == want and h_bp["cache-control"] == "no-store", bad_pg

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
            "actions": ["approve", "hold"],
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
    da.state = store.load("drive-a")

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
            (f"/api/pages/page-{d1}?drive=drive-a&format=json", None),
            ("/stream?drive=drive-a", None),
            ("/history?drive=drive-a", None),
            ("/api/run/run-a/steps?drive=drive-a", tok),
        ):
            code, hdrs_r, body = await http_get_full(tport, path, hdrs)
            assert code == 403 and hdrs_r["cache-control"] == "no-store", f"{path} -> {code} {hdrs_r}"
            for secret in (ch.token.encode(), b"<html", b"Secret Choice", b"secret-applet", b"Secret PR", b"step-secret"):
                assert secret not in body
        app_post_path = f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_id, safe='')}"
        assert (await http_post_full(tport, app_post_path, {"action": "hold", "head": head, "request_id": "peer-hold"}, ch.token))[0] == 403
        assert da.state[app_id].open and da.state["acme/repo#3"].approved is None and da.state["acme/repo#3"].tap is None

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
        assert (await http_get(tport, f"/api/pages/page-{d1}?drive=drive-a&format=json"))[0] == 200
        assert (await http_get(tport, f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_id, safe='')}"))[0] == 200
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
        for cli_rel in ("ccu/__init__.py", "ccu/cli.py", "cc_unichat/cli.py"):
            assert cli_rel in names and cli_rel in record_paths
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

    # Packaged wheel's ccu CLI serves help/errors isolated from checkout without importing cc_unichat.
    cli_probe = """
import io, sys
from contextlib import redirect_stdout
from pathlib import Path

frozen_site, other_site, repo_root = (Path(sys.argv[i]).resolve() for i in (1, 2, 3))
sys.path = [str(frozen_site)] + [p for p in sys.path if Path(p).resolve() not in (repo_root, other_site)]
import ccu
assert Path(ccu.__file__).resolve().is_relative_to(frozen_site)
for argv, needle in (
    (["--help"], "Waiting work, or one subject as JSON."),
    (["show", "--help"], "Waiting work, or one subject as JSON."),
    (["task", "--help"], "--role"),
    (["drive", "check", "--help"], "Fields of a"),
    (["return-preflight", "--help"], "OLD_RETURN_SHA"),
):
    buf, sys.argv = io.StringIO(), ["ccu", *argv]
    with redirect_stdout(buf):
        try:
            ccu.main()
        except SystemExit as exc:
            assert exc.code in (0, None), (argv, exc.code)
    assert needle in buf.getvalue(), (argv, buf.getvalue()[:200])
assert not any(m == "cc_unichat" or m.startswith("cc_unichat.") for m in sys.modules)
print("CLI_WHEEL_OK")
"""
    cli_ran = subprocess.run(
        [sys.executable, "-P", "-c", cli_probe, str(frozen_site), str(site_b), str(repo_root)],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert cli_ran.stdout.strip() == "CLI_WHEEL_OK"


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
                import sys, time
                t_child_mono, t_child0 = time.monotonic(), time.perf_counter()
                parent_mono = float(sys.argv[2])
                import asyncio, contextlib, json
                from pathlib import Path
                from cc_unichat import cli, log, web

                report_path = Path(sys.argv[1])
                t_start = time.perf_counter()
                phases, ev_queries, db_ref = {
                    "spawn_to_child_ms": round((t_child_mono - parent_mono) * 1000, 1),
                    "child_import_ms": round((t_start - t_child0) * 1000, 1),
                }, [], []
                real_dl, real_drives = cli.DriveLog, cli.Drives

                def traced_dl(path, *a, **kw):
                    t0 = time.perf_counter()
                    dl = real_dl(path, *a, **kw)
                    db_ref.append(dl.db)
                    phases["open_store_ms"] = round((time.perf_counter() - t0) * 1000, 1)
                    dl.db.set_trace_callback(lambda sql: ev_queries.append(sql) if "from events" in sql.lower() else None)
                    real_of = dl.of

                    def traced_of(drive):
                        sl = real_of(drive)
                        real_append = sl.append

                        def traced_append(state, at, kind, subject, data, *args, **kwargs):
                            if kind == "task.updated":
                                tc0 = time.perf_counter()
                                out = real_append(state, at, kind, subject, data, *args, **kwargs)
                                phases["daemon_commit_ms"] = round((time.perf_counter() - tc0) * 1000, 2)
                                return out
                            return real_append(state, at, kind, subject, data, *args, **kwargs)

                        sl.append = traced_append
                        return sl

                    dl.of = traced_of
                    return dl

                class _TracedDrives(real_drives):
                    async def respond(self, request, *, local=True):
                        if isinstance(request, dict) and request.get("kind") == "task.updated":
                            tr0 = time.perf_counter()
                            out = await super().respond(request, local=local)
                            phases["daemon_respond_ms"] = round((time.perf_counter() - tr0) * 1000, 2)
                            phases["daemon_write_count"] = phases.get("daemon_write_count", 0) + 1
                            return out
                        return await super().respond(request, local=local)

                    async def handle(self, reader, writer):
                        th0 = time.perf_counter()
                        before = phases.get("daemon_write_count", 0)
                        try:
                            await super().handle(reader, writer)
                        finally:
                            if phases.get("daemon_write_count", 0) > before:
                                phases["daemon_ack_ms"] = round((time.perf_counter() - th0) * 1000, 2)

                def is_indexed_max_seq(db, sql):
                    if " ".join(sql.lower().split()) not in {
                        "select max(seq) from events",
                        "select coalesce(max(seq), 0) from events",
                    }:
                        return False
                    ops = [r[1] for r in db.execute("explain " + sql).fetchall()]
                    plan = " ".join(r[3] for r in db.execute("explain query plan " + sql).fetchall())
                    return "Last" in ops and "Rewind" not in ops and "Next" not in ops and "SCAN" not in plan.upper()

                cli.DriveLog = traced_dl
                cli.Drives = _TracedDrives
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
                        db = db_ref[-1] if db_ref else None
                        if db is not None:
                            db.set_trace_callback(None)
                        bad = [q for q in ev_queries if db is None or not is_indexed_max_seq(db, q)]
                        phases["startup_event_queries"] = len(bad)
                        if bad:
                            phases["startup_bad_queries"] = bad
                        stopper = asyncio.create_task(asyncio.to_thread(sys.stdin.readline))
                        stopper.add_done_callback(lambda _: task.cancel())
                        print("READY", flush=True)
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
                        report_path.write_text(json.dumps(phases))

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
            t0, t0_mono = _time.perf_counter(), _time.monotonic()
            proc = subprocess.Popen(
                [sys.executable, str(launcher), str(rep), repr(t0_mono)],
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

                # 2. Explicit daemon-launch probe via task.updated over ccu.sock (retains original spawn-to-receipt
                # timing AND adds first_attempt_to_receipt_ms never reset across failed connects/sleeps).
                write_req = json.dumps(
                    {"drive": ask_a, "kind": "task.updated", "subject": task_a, "data": {"priority": prio}}
                ).encode() + b"\n"
                receipt: dict[str, Any] | None = None
                poll_connect_errors, write_attempts, starting_up_refusals = 0, 0, 0
                t_first_attempt = _time.perf_counter()
                t_req0 = t_connected = t_req1 = t_first_attempt
                deadline = t0 + 10.0
                while _time.perf_counter() < deadline:
                    if proc.poll() is not None:
                        raise AssertionError(f"daemon exited ({proc.returncode}): {proc.stderr.read()}")
                    try:
                        t_req0 = _time.perf_counter()
                        with socket.socket(socket.AF_UNIX) as client:
                            client.settimeout(1.0)
                            client.connect(str(home / "ccu.sock"))
                            t_connected = _time.perf_counter()
                            write_attempts += 1
                            client.sendall(write_req)
                            line = client.makefile().readline().strip()
                        t_req1 = _time.perf_counter()
                        if line:
                            ans = json.loads(line)
                            if "seq" in ans:
                                receipt = ans
                                break
                            if "refused" in ans and "starting up" in ans["refused"]:
                                starting_up_refusals += 1
                            elif "refused" in ans:
                                raise AssertionError(f"{label}: unexpected refusal: {ans}")
                    except OSError:
                        poll_connect_errors += 1
                        _time.sleep(0.01)
                write_ms = round((t_req1 - t0) * 1000, 1)
                first_attempt_to_receipt_ms = round((t_req1 - t_first_attempt) * 1000, 1)
                startup_gap_ms = round((t_req0 - t_first_attempt) * 1000, 1)
                setup_before_write_ms = round((t_req0 - t0) * 1000, 1)
                client_connect_ms = round((t_connected - t_req0) * 1000, 2)
                successful_connect_write_ms = round((t_req1 - t_req0) * 1000, 2)
                assert receipt is not None, f"{label}: no task.updated receipt within 10s"

                # 3. Verify receipt against owning drive's committed event in SQLite.
                t_obs0 = _time.perf_counter()
                ro_store = log.DriveLog(home / "log.db", readonly=True)
                try:
                    row = ro_store.db.execute(
                        "select drive, kind, subject, data from events where seq = ?", (receipt["seq"],)
                    ).fetchone()
                    assert row is not None and (row[0], row[1], row[2]) == (ask_a, "task.updated", task_a)
                    assert json.loads(row[3])["priority"] == prio
                finally:
                    ro_store.db.close()
                t_verify1 = _time.perf_counter()

                # Cleanly stop daemon and read final phase report (written on exit after durable ack).
                assert proc.stdin is not None
                proc.stdin.write("stop\n")
                proc.stdin.flush()
                proc.stdin.close()
                assert proc.wait(timeout=15) == 0, proc.stderr.read()
                phases = json.loads(rep.read_text()) if rep.is_file() else {}
                t_stop1 = _time.perf_counter()
                return {
                    "label": label,
                    "cli_read_ms": read_ms,
                    "durable_write_ms": write_ms,
                    "first_attempt_to_receipt_ms": first_attempt_to_receipt_ms,
                    "startup_gap_ms": startup_gap_ms,
                    "setup_before_write_ms": setup_before_write_ms,
                    "poll_connect_errors": poll_connect_errors,
                    "write_attempts": write_attempts,
                    "starting_up_refusals": starting_up_refusals,
                    "client_connect_ms": client_connect_ms,
                    "successful_connect_write_ms": successful_connect_write_ms,
                    "observe_verify_ms": round((t_verify1 - t_obs0) * 1000, 2),
                    "observe_stop_ms": round((t_stop1 - t_verify1) * 1000, 2),
                    "observe_total_ms": round((t_stop1 - t_obs0) * 1000, 2),
                    **phases,
                }
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

        cli_home = root / "state-cli/cc-unichat"
        cli_home.mkdir(parents=True)
        (cli_home / "config.toml").write_text('owner = "U1"\n')
        cli_store = log.DriveLog(cli_home / "log.db")
        log.carry(Log(root / "legacy.db", readonly=True), cli_store, {"lane-a": ask_a, "lane-b": ask_b})
        cli_store.db.close()
        ccu_bin = Path(sys.executable).with_name("ccu")
        assert ccu_bin.is_file(), f"missing shipped ccu executable next to {sys.executable}"
        cli_env = env | {"XDG_STATE_HOME": str(root / "state-cli"), "CCU_LOG_LOCK": str(root / "log-cli.lock")}

        def measure_user_cli(label: str, prio: int) -> dict[str, Any]:
            rep = root / f"{label}.json"
            t0, t0_mono = _time.perf_counter(), _time.monotonic()
            proc = subprocess.Popen(
                [sys.executable, str(launcher), str(rep), repr(t0_mono)],
                env=cli_env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                assert proc.stdout is not None
                for line in proc.stdout:
                    if line.strip() == "READY":
                        break
                else:
                    raise AssertionError(f"{label}: daemon exited before READY ({proc.wait()}): {proc.stderr.read()}")
                t_ready = _time.perf_counter()

                # Actual shipped client command invocation through durable receipt, zero priming or retries.
                t_u0 = _time.perf_counter()
                ran = subprocess.run(
                    [str(ccu_bin), "schedule", task_a, "--priority", str(prio)],
                    env=cli_env | {"CCU_DRIVE": ask_a},
                    capture_output=True,
                    text=True,
                    timeout=10.0,
                )
                t_u1 = _time.perf_counter()
                assert ran.returncode == 0, f"{label}: ccu schedule failed ({ran.returncode}): {ran.stderr}"
                receipt = json.loads(ran.stdout.strip())
                assert "seq" in receipt, f"{label}: unexpected receipt {receipt}"

                t_obs0 = _time.perf_counter()
                ro_store = log.DriveLog(cli_home / "log.db", readonly=True)
                try:
                    row = ro_store.db.execute(
                        "select drive, kind, subject, data from events where seq = ?", (receipt["seq"],)
                    ).fetchone()
                    assert row is not None and (row[0], row[1], row[2]) == (ask_a, "task.updated", task_a)
                    assert json.loads(row[3])["priority"] == prio
                finally:
                    ro_store.db.close()
                t_verify1 = _time.perf_counter()

                assert proc.stdin is not None
                proc.stdin.write("stop\n")
                proc.stdin.flush()
                proc.stdin.close()
                assert proc.wait(timeout=15) == 0, proc.stderr.read()
                phases = json.loads(rep.read_text()) if rep.is_file() else {}
                t_stop1 = _time.perf_counter()
                return {
                    "label": label,
                    "daemon_launch_ready_ms": round((t_ready - t0) * 1000, 1),
                    "user_cli_write_ms": round((t_u1 - t_u0) * 1000, 2),
                    "observe_verify_ms": round((t_verify1 - t_obs0) * 1000, 2),
                    "observe_stop_ms": round((t_stop1 - t_verify1) * 1000, 2),
                    **phases,
                }
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

        first = measure("first", 1)
        reopen = measure("reopen", 2)
        first_user_cli = measure_user_cli("first_user_cli", 3)
        reopen_user_cli = measure_user_cli("reopen_user_cli", 4)
        summary = {
            "first": first,
            "reopen": reopen,
            "first_user_cli": first_user_cli,
            "reopen_user_cli": reopen_user_cli,
        }
        with capsys.disabled():
            print(f"\nSCOPED_STARTUP_TIMINGS={json.dumps(summary)}", flush=True)
        for sample in (first, reopen):
            assert sample["startup_event_queries"] == 0
            assert sample["write_attempts"] == 1 and sample["starting_up_refusals"] == 0
            assert sample["daemon_write_count"] == 1
            assert sample["cli_read_ms"] <= 100.0
            assert sample["successful_connect_write_ms"] <= 100.0
            assert sample["daemon_ack_ms"] <= 100.0
            assert sample["daemon_commit_ms"] <= 100.0
            assert sample["durable_write_ms"] < 2000.0
        for sample in (first_user_cli, reopen_user_cli):
            assert sample["startup_event_queries"] == 0
            assert sample["daemon_write_count"] == 1
            assert sample["user_cli_write_ms"] <= 100.0
            assert sample["daemon_ack_ms"] <= 100.0
            assert sample["daemon_commit_ms"] <= 100.0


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
    from cc_unichat import run as runner

    clock, db_path = [100.0], tmp_path / "drives.db"

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def publish(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        pid = effect.data["post"]
        return "post.published", pid, {"ref": f"web/{pid}", "drawn": "d"}

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    inert = ("run.follow", "run.check", "run.stop", "run.steer", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell", "change.read")
    executors = {"run.start": start_run, "publish": publish, **{k: noop for k in inert}}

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
        assert "refused" in dr.answer({"drive": "drive-a", "kind": "decide", "subject": nested_ask, "data": {"run": run_b, "doc": YES_NO}}, local=False)
        assert "refused" in dr.answer({"drive": "drive-a", "kind": "decide", "subject": nested_ask, "data": {"run": run_b, "request_id": "req-cross", "doc": YES_NO}}, local=False)
        assert "refused" in dr.answer({"drive": "drive-a", "kind": "decide", "subject": "lane-a", "data": {"run": run_a, "request_id": "req-bad", "doc": YES_NO}}, local=False)

        # Shipped CLI shape (run without request_id) and optional request_id both record originating run;
        # stored equal-label doc tests distinct option IDs through commit, durable inbox mail, and retry.
        asked_cli = dr.answer({"drive": "drive-a", "kind": "decide", "subject": nested_ask, "data": {"run": run_a, "doc": YES_NO}}, local=False)
        assert "seq" in asked_cli and da.state[f"dec-{asked_cli['seq']}"].run == run_a and da.state[f"dec-{asked_cli['seq']}"].request_id is None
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
            dec_view = next(d for d in snapa["view"]["decisions"] if d["id"] == dec_id)
            opts = dec_view["options"]
            assert len(opts) == 2 and opts[0]["label"] == opts[1]["label"] == "Proceed" and opts[0]["id"] != opts[1]["id"]
            dec_ids = [d["id"] for d in snapa["view"]["decisions"]]
            assert dec_id in dec_ids and app_id not in dec_ids and pq_id not in dec_ids
            assert [a["approval"] for a in snapa["view"]["approvals"]] == [app_id]
            rev = dec_view["revision"]
            second_opt = opts[1]["id"]

            # Reject bad auth, extra label/position fields, wrong drive, unknown option, and Approval/PastQueue.
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "r-bad-auth"}, None))[0] == 403
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "r-extra", "label": "Proceed"}, shell_token))[0] == 400
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-b", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "r-wrong-d"}, shell_token))[0] == 409
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": dec_id, "option_id": "Proceed", "revision": rev, "request_id": "r-raw-lbl"}, shell_token))[0] == 409
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": app_id, "option_id": second_opt, "revision": rev, "request_id": "r-app"}, shell_token))[0] == 400
            assert (await http_post_full(port, "/api/answers", {"drive": "drive-a", "id": pq_id, "option_id": second_opt, "revision": rev, "request_id": "r-pq"}, shell_token))[0] == 400

            # Authenticated POST /api/answers using joined shell token -> queues durable logged mail in exact originating run's inbox & wakes!
            code_a, _, body_a = await http_post_full(
                port, "/api/answers",
                {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "ans-req-1"},
                shell_token,
            )
            assert code_a == 200
            rcpt = json.loads(body_a)
            seq1 = rcpt["receipt"]
            assert rcpt == {"saved": True, "private": True, "receipt": da.state[dec_id].answer_seq, "option_id": second_opt, "label": "Proceed"}
            while da.running:
                await asyncio.gather(*list(da.running))
            assert da.state[run_a].inbox.count(seq1) == 1 and seq1 in da.state[run_a].wakes
            assert seq1 not in db.state[run_b].inbox
            lp_tok = runner.LOG_PATH.set(db_path)
            try:
                [loaded] = runner.load_events(da.state, [seq1], drive="drive-a")
            finally:
                runner.LOG_PATH.reset(lp_tok)
            assert loaded["seq"] == seq1 and loaded["kind"] == "decision.answered" and loaded["subject"] == dec_id
            assert loaded["data"]["answer"] == "Proceed" and loaded["data"]["option_id"] == second_opt
            assert loaded["question_request_id"] == "req-orig-nested"

            # Scoped stream change reaches drive-a board after answer, NOT drive-b; receipt is NOT delivered yet.
            ch.flush()
            delta_ans = await next_sse(ra, bufa)
            assert delta_ans["view"]["decisions"][dec_id] is None
            assert delta_ans["view"]["past_decisions"][dec_id]["answer"] == "Proceed"
            assert delta_ans["view"]["past_decisions"][dec_id]["answer_seq"] == seq1
            assert delta_ans["view"]["past_decisions"][dec_id]["delivered_at"] is None
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(rb.read(1), 0.05)

            # Other reader (lane coordinator) consuming seq1 does NOT claim delivery for run_a; delayed run_a consumption records actual consumption time.
            coord_a = da.state["lane-a"].run
            assert coord_a and coord_a != run_a and seq1 in da.state[coord_a].inbox
            ans1_at = da.state[dec_id].answered_at
            clock[0] += 37.0
            da.submit("run.alive", coord_a, {"consumed": [seq1]})
            assert seq1 in da.state[coord_a].inbox[: da.state[coord_a].read] and web.delivered_at(da.state, da.state[dec_id]) is None
            clock[0] += 5.0
            del1_at = clock[0]
            da.submit("run.alive", run_a, {"consumed": [seq1]})
            assert seq1 in da.state[run_a].inbox[: da.state[run_a].read]
            assert web.delivered_at(da.state, da.state[dec_id]) == del1_at and del1_at > ans1_at
            clock[0] += 10.0
            da.submit("run.alive", run_a, {"consumed": [seq1]})
            assert web.delivered_at(da.state, da.state[dec_id]) == del1_at
            ch.flush()
            delta_del = await next_sse(ra, bufa)
            assert delta_del["view"]["past_decisions"][dec_id]["delivered_at"] == del1_at
            code_dd, body_dd = await http_get(port, "/api/drives/drive-a")
            assert code_dd == 200
            past_row = next(p for p in json.loads(body_dd)["past_decisions"] if p["id"] == dec_id)
            assert past_row["delivered_at"] == del1_at
            # Legacy pre-read_at snapshot fallback still preserves positive delivered_at gated on confirmed consumption.
            legacy_st = da.state.put(replace(da.state[run_a], read_at={}))
            assert web.delivered_at(legacy_st, legacy_st[dec_id]) == ans1_at

            # Receipt-bound Undo via existing /act with answer_seq (wrong seq -> 409, matching seq -> 200 & scoped stream update).
            assert (await http_post_full(port, "/act", {"drive": "drive-a", "action": f"undo:{dec_id}", "answer_seq": seq1 + 99}, shell_token))[0] == 409
            c_u, _, _ = await http_post_full(port, "/act", {"drive": "drive-a", "action": f"undo:{dec_id}", "answer_seq": seq1}, shell_token)
            assert c_u == 200 and da.state[dec_id].open and da.state[dec_id].answer is None
            ch.flush()
            delta_undo = await next_sse(ra, bufa)
            assert delta_undo["view"]["decisions"][dec_id]["id"] == dec_id and delta_undo["view"]["past_decisions"][dec_id] is None
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(rb.read(1), 0.05)

            # Answer again with new request_id -> stale consumed seq1 NEVER claims delivery for new seq2; exact once in inbox.
            c_a2, _, b_a2 = await http_post_full(
                port, "/api/answers",
                {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "ans-req-2"},
                shell_token,
            )
            assert c_a2 == 200
            rcpt2 = json.loads(b_a2)
            seq2 = rcpt2["receipt"]
            while da.running:
                await asyncio.gather(*list(da.running))
            assert da.state[run_a].inbox.count(seq2) == 1 and web.delivered_at(da.state, da.state[dec_id]) is None

            # Coordinator overlap dedup: coordinator asking a decision or holding its own approval gets mail exactly once and no duplicate lane.pending.
            da.submit("decide", nested_ask, {"run": coord_a, "doc": YES_NO})
            c_dec = f"dec-{da.state.seq}"
            da.submit("decision.answered", c_dec, {"answer": "Yes", "source": "web"})
            c_ans = da.state[c_dec].answer_seq
            assert da.state[coord_a].inbox.count(c_ans) == 1
            h_ov = "b2c3d4e5f60718293a4b5c6d7e8f901234567890"
            ov_app = f"acme/repo#2@{h_ov[:7]}"
            _persist_subjects(
                st,
                "drive-a",
                Change(id="acme/repo#2", wait=OWNER, repo="acme/repo", number=2, ask=da_ask, lane="lane-a", head=h_ov, active=100.0, read=h_ov, approval=ov_app, run=coord_a),
                Approval(id=ov_app, wait=OWNER, ask=da_ask, lane="lane-a", change="acme/repo#2", run=coord_a, doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}, {"label": "Hold"}]}]}),
            )
            da.state = st.load("drive-a")
            da.submit("decision.answered", ov_app, {"answer": "Hold", "head": h_ov, "source": "web"})
            ov_seq = da.state[ov_app].answer_seq
            ov_ans_at = da.state[ov_app].answered_at
            assert da.state[coord_a].inbox.count(ov_seq) == 1 and ov_seq not in da.state["lane-a"].pending
            assert web.delivered_at(da.state, da.state[ov_app]) is None
            ch.flush()
            delta_ov = await next_sse(ra, bufa)
            assert delta_ov["view"]["approval_delivery"][ov_app]["delivered_at"] is None
            clock[0] += 23.0
            ov_del_at = clock[0]
            da.submit("inbox.read", coord_a, {"read": len(da.state[coord_a].inbox)})
            assert web.delivered_at(da.state, da.state[ov_app]) == ov_del_at and ov_del_at > ov_ans_at
            ch.flush()
            delta_ov_del = await next_sse(ra, bufa)
            assert delta_ov_del["view"]["approval_delivery"][ov_app]["delivered_at"] == ov_del_at
        finally:
            wa.close()
            wb.close()
    finally:
        await shutdown(st, dr, ch)

    # Restart and verify idempotent retry returns original receipt with zero duplicate mail, conflicting reuse returns 409.
    st2, dr2, ch2, port2 = await boot()
    try:
        dr2.started()
        dr2.resume()
        assert dr2.daemons["drive-a"].state[run_a].inbox.count(rcpt2["receipt"]) == 1
        c_rep, _, b_rep = await http_post_full(
            port2, "/api/answers",
            {"drive": "drive-a", "id": dec_id, "option_id": second_opt, "revision": rev, "request_id": "ans-req-2"},
            ch2.token,
        )
        assert c_rep == 200 and json.loads(b_rep) == rcpt2
        assert dr2.daemons["drive-a"].state[run_a].inbox.count(rcpt2["receipt"]) == 1
        c_conf, _, _ = await http_post_full(
            port2, "/api/answers",
            {"drive": "drive-a", "id": dec_id, "option_id": opts[0]["id"], "revision": rev, "request_id": "ans-req-2"},
            ch2.token,
        )
        assert c_conf == 409 and dr2.daemons["drive-a"].state[run_a].inbox.count(rcpt2["receipt"]) == 1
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
    app_ok, app_unread, app_hold = f"acme/app#7@{h1[:7]}", f"acme/app#8@{h2[:7]}", f"acme/app#10@{h1[:7]}"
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
            Run(id="run-hold-1", wait=OWNER, role="find", about="task-hold", lane="lane-a"),
            Change(id="acme/app#7", wait=OWNER, repo="acme/app", number=7, ask=ask_a, lane="lane-a", head=h1, active=100.0, read=h1, title="Eligible PR", verdict="green", fresh=True, approval=app_ok),
            Approval(id=app_ok, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/app#7", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}, {"label": HOLD}]}]}),
            Change(id="acme/app#8", wait=OWNER, repo="acme/app", number=8, ask=ask_a, lane="lane-a", head=h2, active=100.0, read="", title="Unread PR", verdict="pending", approval=app_unread),
            Approval(id=app_unread, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/app#8", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}, {"label": HOLD}]}]}),
            Change(id="acme/app#10", wait=OWNER, repo="acme/app", number=10, ask=ask_a, lane="lane-a", head=h1, active=100.0, read=h1, title="Holdable PR", verdict="green", fresh=True, ready=True, approval=app_hold, run="run-hold-1"),
            Approval(id=app_hold, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/app#10", run="run-hold-1", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}, {"label": HOLD}]}]}),
        )
        _persist_subjects(
            st,
            "drive-p",
            Change(id="acme/app#9", wait=OWNER, repo="acme/app", number=9, ask=ask_p, lane="lane-p", head=h1, active=100.0, read=h1, title="Paused PR", verdict="green", approval=f"acme/app#9@{h1[:7]}"),
            Approval(id=f"acme/app#9@{h1[:7]}", wait=OWNER, ask=ask_p, lane="lane-p", change="acme/app#9", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}, {"label": HOLD}]}]}),
        )
        st.pause("drive-p")
        da.state, dp.state = st.load("drive-a"), st.load("drive-p")

        # GET eligibility: eligible -> ["approve", "hold"]; unread head -> []; paused drive -> [].
        url_ok = f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_ok, safe='')}"
        url_un = f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_unread, safe='')}"
        url_p = f"/api/drives/drive-p/lanes/lane-p/approval?id={quote(f'acme/app#9@{h1[:7]}', safe='')}"
        url_hold = f"/api/drives/drive-a/lanes/lane-a/approval?id={quote(app_hold, safe='')}"
        assert json.loads((await http_get(port, url_ok))[1])["actions"] == ["approve", "hold"]
        assert json.loads((await http_get(port, url_hold))[1])["actions"] == ["approve", "hold"]
        assert json.loads((await http_get(port, url_un))[1])["actions"] == []
        assert json.loads((await http_get(port, url_p))[1])["actions"] == []

        # POST auth, validation, scoping, stale/unread head, paused drive (both approve and hold refused before mutation).
        assert (await http_post_full(port, url_ok, {"action": "approve", "head": h1, "request_id": "ap-1"}, None))[0] == 403
        assert (await http_post_full(port, url_ok, {"action": "approve", "head": h1, "request_id": "ap-1"}, ch.token, origin="http://other.invalid"))[0] == 403
        assert (await http_post_full(port, url_ok, {"action": "bogus", "head": h1, "request_id": "ap-1"}, ch.token))[0] == 400
        assert (await http_post_full(port, f"/api/drives/drive-b/lanes/lane-a/approval?id={quote(app_ok, safe='')}", {"action": "approve", "head": h1, "request_id": "ap-1"}, ch.token))[0] == 404
        assert (await http_post_full(port, f"/api/drives/drive-a/lanes/wrong/approval?id={quote(app_ok, safe='')}", {"action": "approve", "head": h1, "request_id": "ap-1"}, ch.token))[0] == 404
        assert (await http_post_full(port, url_ok, {"action": "approve", "head": h2, "request_id": "ap-stale"}, ch.token))[0] == 409
        assert (await http_post_full(port, url_un, {"action": "approve", "head": h2, "request_id": "ap-un"}, ch.token))[0] == 409
        assert (await http_post_full(port, url_p, {"action": "approve", "head": h1, "request_id": "ap-p"}, ch.token))[0] == 409
        assert (await http_post_full(port, url_hold, {"action": "hold", "head": h1, "request_id": "h-unauth"}, None))[0] == 403
        assert (await http_post_full(port, url_hold, {"action": "hold", "head": h1, "request_id": "h-origin"}, ch.token, origin="http://other.invalid"))[0] == 403
        assert (await http_post_full(port, f"/api/drives/drive-b/lanes/lane-a/approval?id={quote(app_hold, safe='')}", {"action": "hold", "head": h1, "request_id": "h-xdrv"}, ch.token))[0] == 404
        assert (await http_post_full(port, f"/api/drives/drive-a/lanes/wrong/approval?id={quote(app_hold, safe='')}", {"action": "hold", "head": h1, "request_id": "h-xln"}, ch.token))[0] == 404
        assert (await http_post_full(port, url_hold, {"action": "hold", "head": h2, "request_id": "h-stale"}, ch.token))[0] == 409
        assert (await http_post_full(port, url_un, {"action": "hold", "head": h2, "request_id": "h-un"}, ch.token))[0] == 409
        assert (await http_post_full(port, url_p, {"action": "hold", "head": h1, "request_id": "h-p"}, ch.token))[0] == 409
        assert da.state[app_hold].open and da.state[app_hold].answer is None and da.state["acme/app#10"].approved is None and da.state["acme/app#10"].tap is None

        # Valid POST commits normal head-bound approval and returns real receipt.
        c_ap, _, b_ap = await http_post_full(port, url_ok, {"action": "approve", "head": h1, "request_id": "ap-1"}, ch.token)
        assert c_ap == 200
        rcpt = json.loads(b_ap)
        assert rcpt == {"approved": True, "action": "approve", "head": h1, "request_id": "ap-1", "receipt": da.state[app_ok].answer_seq}
        assert not da.state[app_ok].open and da.state[app_ok].answer == APPROVE and da.state["acme/app#7"].approved == h1
        assert (await http_get(port, url_ok))[0] == 404

        # Valid Hold POST commits via existing authoritative decision.answered handler, never approves/enqueues, wakes lane & mails origin run.
        outbound.clear()
        c_hd, _, b_hd = await http_post_full(port, url_hold, {"action": "hold", "head": h1, "request_id": "hold-1"}, ch.token)
        assert c_hd == 200
        h_rcpt = json.loads(b_hd)
        hold_seq = da.state[app_hold].answer_seq
        assert h_rcpt == {"held": True, "action": "hold", "head": h1, "request_id": "hold-1", "receipt": hold_seq, "waiting_for_run": True}
        assert "approved" not in h_rcpt and "delivered" not in h_rcpt
        assert not da.state[app_hold].open and da.state[app_hold].answer == HOLD
        assert da.state["acme/app#10"].approved is None and da.state["acme/app#10"].held and da.state["acme/app#10"].tap["answer"] == HOLD
        assert "enqueue" not in outbound
        assert hold_seq in da.state["run-hold-1"].inbox and hold_seq in da.state["lane-a"].pending
        assert web.delivered_at(da.state, da.state[app_hold]) is None
        assert (await http_get(port, url_hold))[0] == 404
        det_after_hold = json.loads((await http_get(port, "/api/drives/drive-a"))[1])
        assert app_hold not in [a["approval"] for a in det_after_hold["approvals"]]
        assert det_after_hold["approval_delivery"][app_hold]["delivered_at"] is None
    finally:
        await shutdown(st, dr, ch)

    # Restart: identical retry returns same 200 receipt; conflicting action/head/request_id gets 409; delivered only after consumption.
    st2, dr2, ch2, port2 = await boot()
    try:
        c_retry, _, b_retry = await http_post_full(port2, url_ok, {"action": "approve", "head": h1, "request_id": "ap-1"}, ch2.token)
        assert c_retry == 200 and json.loads(b_retry) == rcpt
        assert (await http_post_full(port2, url_ok, {"action": "approve", "head": h2, "request_id": "ap-1"}, ch2.token))[0] == 409
        assert (await http_post_full(port2, url_ok, {"action": "approve", "head": h1, "request_id": "ap-2"}, ch2.token))[0] == 409

        c_hretry, _, b_hretry = await http_post_full(port2, url_hold, {"action": "hold", "head": h1, "request_id": "hold-1"}, ch2.token)
        assert c_hretry == 200 and json.loads(b_hretry) == h_rcpt
        assert (await http_post_full(port2, url_hold, {"action": "approve", "head": h1, "request_id": "hold-1"}, ch2.token))[0] == 409
        assert (await http_post_full(port2, url_hold, {"action": "hold", "head": h2, "request_id": "hold-1"}, ch2.token))[0] == 409
        assert (await http_post_full(port2, url_hold, {"action": "approve", "head": h1, "request_id": "hold-2"}, ch2.token))[0] == 409
        assert (await http_post_full(port2, url_hold, {"action": "hold", "head": h1, "request_id": "hold-2"}, ch2.token))[0] == 409
        da2 = dr2.open("drive-a")
        hold_evs = [e for e in st2.of("drive-a").events(after=0) if e.kind == "decision.answered" and e.subject == app_hold]
        assert len(hold_evs) == 1 and da2.state["acme/app#10"].approved is None and da2.state["acme/app#10"].held

        # Only after origin run consumes the receipt does delivered flip True.
        run_h = da2.state["run-hold-1"]
        _persist_subjects(st2, "drive-a", replace(run_h, read=len(run_h.inbox), read_at={str(hold_seq): 150.0}))
        da2.state = st2.load("drive-a")
        assert web.delivered_at(da2.state, da2.state[app_hold]) == 150.0
        c_hdel, _, b_hdel = await http_post_full(port2, url_hold, {"action": "hold", "head": h1, "request_id": "hold-1"}, ch2.token)
        assert c_hdel == 200 and json.loads(b_hdel) == {"held": True, "action": "hold", "head": h1, "request_id": "hold-1", "receipt": hold_seq, "delivered": True}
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

        async def start_run(eid: str, effect: Effect, state: State) -> Any:
            if effect.data.get("role") == "job":
                rid = effect.data["run"]
                p = carried_home / f"{rid}.jsonl"
                p.write_text(
                    '{"type":"ccu.start","host":"local"}\n{"type":"job.out","text":"remote-box-ok"}\n{"type":"ccu.exit","code":0}\n'
                )
                return "run.started", rid, {"host": "local", "stream": str(p)}
            return await _effects.EXECUTORS["run.start"](eid, effect, state)

        async def check_run(eid: str, effect: Effect, state: State) -> Any:
            if effect.data["run"] == rem_run:
                return "run.alive", rem_run, {}
            return await _effects.EXECUTORS["run.check"](eid, effect, state)

        async def follow_run(eid: str, effect: Effect, state: State) -> Any:
            rid = effect.data["run"]
            if rid == rem_run:
                return None
            if state[rid].role == "job":
                return "run.ended", rid, {"outcome": "ok", "result": "0"}
            return await _effects.EXECUTORS["run.follow"](eid, effect, state)

        async def noop(_id: str, _effect: Effect, _state: State) -> None:
            return None

        execs = dict(_effects.EXECUTORS) | {
            "run.start": start_run,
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

            # 3d. Remote HTTP POST /box for adopted remote worker on Web(Drives) without drive, plus refusals.
            c_box, _, b_box = await http_post_full(tport, "/box", {"command": "echo remote-box-ok"}, None, origin="")
            assert c_box == 200 and b"ccu box: following task-" in b_box and b"remote-box-ok\nexit 0\n" in b_box, (c_box, b_box)
            # Conflicting explicit drive on remote HTTP /box is refused 403.
            assert (await http_post_full(tport, "/box", {"drive": ask_a, "command": "echo no"}, None, origin=""))[0] == 403
            # Paused owning drive refuses remote HTTP /box 403.
            carried_store.pause(ask_b)
            c_pbox, _, b_pbox = await http_post_full(tport, "/box", {"command": "echo paused"}, None, origin="")
            assert c_pbox == 403 and b"paused" in b_pbox
            carried_store.resume(ask_b)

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
async def test_scoped_serve_reloads_coordinator_sent_state_per_drive_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import contextlib
    import time as _time
    from cc_unichat import run as _runner

    now_ts, db_path = _time.time(), tmp_path / "log.db"
    store = log.DriveLog(db_path)
    sa, _ = store.append("drive-a", State(), now_ts - 20, "budget.configured", BUDGET, DEFAULT | {"scoped": True})
    sa, _ = store.append("drive-a", sa, now_ts - 19, "lane.configured", "lane-a", {"channel": "C1"})
    sb, _ = store.append("drive-b", State(), now_ts - 20, "budget.configured", BUDGET, DEFAULT | {"scoped": True})
    sb, _ = store.append("drive-b", sb, now_ts - 19, "lane.configured", "lane-b", {"channel": "C2"})
    store.db.close()
    (tmp_path / "config.toml").write_text('owner = "U1"\n')

    launches: list[tuple[list[str], dict[str, Any]]] = []

    async def noop(*_: Any) -> None:
        return None

    monkeypatch.setattr(_runner, "HOME", tmp_path)
    monkeypatch.setattr(_runner, "SENT", {})
    monkeypatch.setattr(_runner, "verify_push_guard", lambda *a, **kw: asyncio.sleep(0))
    monkeypatch.setattr(
        _runner,
        "detach",
        lambda argv, stream, body, *a, **kw: (launches.append((list(argv), json.loads(body))), 7)[1],
    )
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", dict.fromkeys(cli.EXECUTORS, noop) | {"run.start": _runner.start})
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

    async def drain(dr: Drives) -> None:
        while tasks := [t for d in dr.daemons.values() for t in list(d.running)]:
            await asyncio.gather(*tasks)

    t1, dr1 = await start_serve()
    try:
        da1, db1 = dr1.daemons["drive-a"], dr1.daemons["drive-b"]
        da1.submit("lane.asked", "lane-a", {"text": "Alpha drive"})
        run_a1 = f"run-{da1.state.seq}"
        db1.submit("lane.asked", "lane-b", {"text": "Beta drive"})
        run_b1 = f"run-{db1.state.seq}"
        await drain(dr1)
        assert len(launches) == 2 and all("resume" not in argv and "projection" in body for argv, body in launches)
        da1.submit("run.ended", run_a1, {"outcome": "ok", "session": "sess-a1"})
        da1.submit("ruling", "lane-a", {"words": "alpha post-restart rule"})
        rule_a = f"ruling-{da1.state.seq}"
        db1.submit("run.ended", run_b1, {"outcome": "ok", "session": "sess-b1"})
        db1.submit("ruling", "lane-b", {"words": "beta post-restart rule"})
        await drain(dr1)
        assert _runner.SENT == {}
    finally:
        t1.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t1

    # Colliding foreign sent rows + global SENT poison must not cross drives across restart.
    raw_store = log.DriveLog(db_path)
    try:
        sent_b = raw_store.sent("drive-b")["lane-b"]
        raw_store.db.execute(
            "insert or replace into state values (?, ?, ?)",
            ("drive-b", "sent:lane-a", json.dumps(log.enc(("run-wrong", {"brief": "foreign-b"})))),
        )
        raw_store.db.execute("delete from state where drive = ? and key = ?", ("drive-b", "sent:lane-b"))
        raw_store.db.execute(
            "insert or replace into state values (?, ?, ?)",
            ("drive-a", "sent:lane-b", json.dumps(log.enc(sent_b))),
        )
    finally:
        raw_store.db.close()
    _runner.SENT["lane-a"] = ("run-global-wrong", {})
    _runner.SENT["lane-b"] = sent_b
    launches.clear()

    t2, dr2 = await start_serve()
    try:
        da2, db2 = dr2.daemons["drive-a"], dr2.daemons["drive-b"]
        da2.submit("lane.asked", "lane-a", {"text": "Alpha follow-up"})
        await drain(dr2)
        assert len(launches) == 1
        argv_a, body_a = launches[0]
        assert argv_a[-3:] == ["resume", "sess-a1", "-"]
        assert "projection" not in body_a and "session" in body_a
        assert body_a["changed"]["rulings"] == [{"id": rule_a, "words": "alpha post-restart rule"}]
        assert "brief" not in body_a["changed"] and "beta post-restart rule" not in json.dumps(body_a)

        db2.submit("lane.asked", "lane-b", {"text": "Beta follow-up"})
        await drain(dr2)
        assert len(launches) == 2
        argv_b, body_b = launches[1]
        assert "resume" not in argv_b and argv_b[-1] == "-"
        assert body_b["projection"]["subject"]["id"] == "lane-b" and "changed" not in body_b
        assert _runner.SENT["lane-a"] == ("run-global-wrong", {}) and _runner.SENT["lane-b"] == sent_b
    finally:
        t2.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t2


@pytest.mark.anyio
async def test_carry_transfers_committed_listener_checkpoints_and_single_transport_sock_across_drives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prove carry transfers Follower/Transport/Heard checkpoints AND wires ONE shared cc-slack transport.sock
    subscription across drives: only owner gets each frame, ACK follows durable acceptance, paused mail survives
    restart with zero wake until resume and delivers once, unclaimed frames are saved and sent once to [faults]
    mailbox (never silently ACKed when unconfigured or broadcast), and reconnect/redelivery repeats nothing."""
    from cc_unichat.intake import Follower, Heard, Transport

    at = 20_000.0
    lane_a = Lane(
        id="lane-a", wait=OWNER, channel="C1", asks=frozenset({"ask-10"}), context="o/docs:context/a", indexed="init0"
    )
    lane_b = Lane(id="lane-b", wait=OWNER, channel="C2", asks=frozenset({"ask-20"}))
    lane_c = Lane(id="lane-c", wait=OWNER, channel="C3", asks=frozenset({"ask-30"}))
    lane_old = Lane(id="lane-closed", wait=None, channel="C9")
    ask10 = Ask(
        id="ask-10", wait=OWNER, words="Alpha", source="C1/10.0", lane="lane-a",
        mail="ccu-ask-10", operator="operator", mail_cursor=4,
    )
    ask20 = Ask(
        id="ask-20", wait=OWNER, words="Beta", source="C2/20.0", lane="lane-b",
        mail="ccu-ask-20", operator="operator", mail_cursor=2,
    )
    ask30 = Ask(
        id="ask-30", wait=OWNER, words="Gamma", source="C3/30.0", lane="lane-c",
        mail="ccu-ask-30", operator="operator", mail_cursor=0,
    )
    ask99 = Ask(
        id="ask-99", wait=None, words="Closed", source="C9/99.0", lane="lane-closed",
        mail="ccu-ask-99", operator="operator", mail_cursor=9,
    )
    legacy_path = tmp_path / "legacy.db"
    legacy = Log(legacy_path)
    base = State().put(
        lane_a, lane_b, lane_c, lane_old, ask10, ask20, ask30, ask99,
        Follower(id="cci:ccu", wait=None, attempt=2, up=at - 20.0, cursor=10),
        Follower(id="cci:ccu-ask-10", wait=None, attempt=1, up=at - 20.0, cursor=5),
        Follower(id="cci:ccu-ask-20", wait=None, attempt=1, up=at - 20.0, cursor=2),
        Follower(id="cci:ccu-ask-99", wait=None, attempt=1, up=at - 20.0, cursor=9),
        Follower(id="cci:context", wait=None, attempt=1, up=at - 20.0, cursor=3),
        Transport(id="transport", wait=None, attempt=3, up=at - 20.0),
        Heard(id="heard:f-a-old", wait=None, kind="owner.said", at=at - 10.0),
        Heard(id="heard:f-arch", wait=None, kind="owner.said", at=at - 10.0),
        Heard(id="heard:f-stale", wait=None, kind="owner.said", at=1.0),
    )
    legacy.persist(State(), base, {}, full=True)
    link_a = "https://acme.slack.com/archives/C1/p1"
    link_arch = "https://acme.slack.com/archives/C9/p9"
    legacy.db.executemany(
        "insert into events values(?,?,?,?,?)",
        [
            (101, at - 10.0, "owner.said", link_a, json.dumps({"frame": "f-a-old", "channel": "C1", "text": "old a"})),
            (102, at - 10.0, "owner.said", link_arch, json.dumps({"frame": "f-arch", "channel": "C9", "text": "arch"})),
            (103, at - 10.0, "cci.record", "cci:ccu-ask-10", json.dumps({"seq": 5, "lane": "lane-a", "to": ["op"]})),
        ],
    )
    legacy.db.execute("insert into state values('seq', '103') on conflict(key) do update set value='103'")
    legacy.db.executemany(
        "insert into outbox values(?,?,?)",
        [
            ("101.0", "hear", json.dumps({"channels": ["C1", "C2", "C3"]})),
            ("101.1", "cci.reads", json.dumps({"lanes": ["lane-a@ccu", "lane-b@ccu", "lane-c@ccu"]})),
            ("101.2", "cci.follow", json.dumps({"drive": "ccu-ask-10", "attempt": 1})),
            ("101.3", "subscribe", json.dumps({"attempt": 3})),
        ],
    )
    legacy.db.close()

    drives_db = tmp_path / "drives.db"
    store = log.DriveLog(drives_db)
    log.carry(
        Log(legacy_path, readonly=True),
        store,
        {"lane-a": "ask-10", "lane-b": "ask-20", "lane-c": "ask-30"},
        paused={"ask-20"},
        at=at,
    )
    sa, sb, sc, sarch = (store.load(d) for d in ("ask-10", "ask-20", "ask-30", "archive"))
    assert sa["cci:ccu"].cursor == 10 and sa["cci:ccu-ask-10"].cursor == 5 and sa["ask-10"].mail_cursor == 5
    assert sa["cci:context"].cursor == 3 and "transport" in sa.subjects and "heard:f-a-old" in sa.subjects
    assert not ({"cci:ccu-ask-20", "cci:ccu-ask-30", "cci:ccu-ask-99", "heard:f-arch", "heard:f-stale"} & set(sa.subjects))
    assert sb["cci:ccu"].cursor == 10 and sb["cci:ccu-ask-20"].cursor == 2 and sb["ask-20"].mail_cursor == 2
    assert sc["cci:ccu"].cursor == 10 and sc["ask-30"].mail_cursor == 0 and "cci:ccu-ask-30" not in sc.subjects
    assert {"cci:ccu-ask-99", "heard:f-arch", "heard:f-stale"} <= set(sarch.subjects)
    store.db.close()

    # Synthetic cci SSE server verifying restored since= cursors across both active drives.
    ctx_body = "---\nkind: observation\nstatus: open\n---\n# Handoff note\n"

    def mail_rec(drv: str, seq: int, ln: str, text: str) -> dict[str, Any]:
        return {"drive": drv, "seq": seq, "kind": "report", "lane": ln, "text": text, "to": ["operator"]}

    cci_streams: dict[str, list[dict[str, Any]]] = {
        "ccu": [
            {"drive": "ccu", "seq": 10, "kind": "note", "lane": "operator", "text": "old ccu", "to": ["lane-a@ccu"]},
            {"drive": "ccu", "seq": 11, "kind": "note", "lane": "operator", "text": "handoff a", "to": ["lane-a@ccu"]},
            {"drive": "ccu", "seq": 12, "kind": "note", "lane": "operator", "text": "handoff b", "to": ["lane-b@ccu"]},
        ],
        "ccu-ask-10": [mail_rec("ccu-ask-10", 5, "lane-a", "old a"), mail_rec("ccu-ask-10", 6, "lane-a", "handoff a")],
        "ccu-ask-20": [mail_rec("ccu-ask-20", 2, "lane-b", "old b"), mail_rec("ccu-ask-20", 3, "lane-b", "handoff b")],
        "ccu-ask-30": [mail_rec("ccu-ask-30", 1, "lane-c", "unseen c mail")],
        "context": [
            {"drive": "context", "kind": "ccu.context", "seq": 3, "lane": "lane-a", "body": {"text": ctx_body}},
            {"drive": "context", "kind": "ccu.context", "seq": 4, "lane": "lane-a", "body": {"text": ctx_body}},
        ],
    }
    stop_cci = asyncio.Event()
    cci_reqs: list[tuple[str, str | None]] = []

    async def cci_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = (await reader.readuntil(b"\r\n\r\n")).split(b"\r\n", 1)[0].decode()
            query = line.split(" ", 2)[1].partition("?")[2]
            params = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
            drv, since = params["drive"], params.get("since")
            cci_reqs.append((drv, since))
            writer.write(b"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\n\r\n")
            for rec in cci_streams.get(drv, ()):
                writer.write(f"data: {json.dumps(rec)}\n".encode())
            await writer.drain()
            await stop_cci.wait()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    # Real single Unix transport.sock server tracking connection count, frames, ACKs, and forced disconnect/redelivery.
    slack_frames: list[dict[str, Any]] = [
        {"id": "f-a-old", "kind": "message", "user": "U1", "channel": "C1", "link": link_a, "text": "old a"},
        {"id": "f-a-new", "kind": "message", "user": "U1", "channel": "C1", "link": "https://acme.slack.com/archives/C1/p2", "text": "fresh alpha"},
        {"id": "f-c-new", "kind": "message", "user": "U1", "channel": "C3", "link": "https://acme.slack.com/archives/C3/p2", "text": "fresh gamma"},
        {"id": "f-b-paused", "kind": "message", "user": "U1", "channel": "C2", "link": "https://acme.slack.com/archives/C2/p2", "text": "paused beta mail"},
        {"id": "f-unclaimed", "kind": "message", "user": "U1", "channel": "C99", "link": "https://acme.slack.com/archives/C99/p1", "text": "orphan msg"},
    ]
    conn_count = 0
    acked_by_conn: list[list[str]] = []
    drop_conn = asyncio.Event()

    async def slack_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal conn_count
        conn_count += 1
        my_acks: list[str] = []
        acked_by_conn.append(my_acks)
        try:
            if not await reader.readline():
                return
            writer.write(b'{"ok":true}\n')
            await writer.drain()
            for fr in slack_frames:
                writer.write((json.dumps(fr) + "\n").encode())
                await writer.drain()
            while True:
                read_t = asyncio.create_task(reader.readline())
                drop_t = asyncio.create_task(drop_conn.wait())
                done, pending = await asyncio.wait({read_t, drop_t}, return_when=asyncio.FIRST_COMPLETED)
                for p in pending:
                    p.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                if drop_t in done:
                    drop_conn.clear()
                    break
                raw_ack = read_t.result()
                if not raw_ack:
                    break
                my_acks.append(json.loads(raw_ack)["ack"])
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    cci_srv = await asyncio.start_server(cci_handler, "127.0.0.1", 0)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", cci_srv.sockets[0].getsockname()[1]))
    sock_path = tmp_path / "transport.sock"
    slack_srv = await asyncio.start_unix_server(slack_handler, sock_path)

    async def wait_for(pred: Any, limit: float = 10.0) -> None:
        deadline = asyncio.get_running_loop().time() + limit
        while not pred():
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.02)

    fault_tells: list[dict[str, Any]] = []

    async def record_tell(oid: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        fault_tells.append({"id": oid, **dict(effect.data)})
        return "operator.told", effect.data["about"], {}

    async def noop(*_: Any) -> None:
        return None

    async def close_drives(dr: Drives, st_db: log.DriveLog) -> None:
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        tasks = [*(t for d in dr.daemons.values() for t in list(d.running)), *list(dr.tasks)]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        st_db.db.close()

    try:
        # Phase 1: Unconfigured fault mailbox -> unclaimed frame is NOT silently ACKed and NOT broadcast, yet saved!
        st1 = log.DriveLog(drives_db)
        execs1: dict[str, Any] = dict.fromkeys(
            ("hear", "cci.reads", "publish", "judge", "title", "react", "status", "run.start", "context.write", "context.read"),
            noop,
        ) | {"operator.tell": record_tell}
        dr1 = Drives(st1, execs1, now=lambda: at + 10.0, fault_mailbox="")
        execs1["subscribe"] = intake.subscriber(dr1, "U1", sock_path)
        execs1["cci.follow"] = cci.follower(dr1)
        try:
            dr1.started()
            dr1.resume()
            await wait_for(lambda: len(acked_by_conn) == 1 and len(acked_by_conn[0]) >= 4)
            await wait_for(
                lambda: dr1.daemons["ask-10"].state["cci:ccu-ask-10"].cursor == 6
                and dr1.daemons["ask-10"].state["cci:context"].cursor == 4
                and dr1.daemons["ask-30"].state["ask-30"].mail_cursor == 1
            )
            # Exactly ONE shared transport.sock connection served both active drives!
            assert conn_count == 1
            # ACKs for owned active + paused frames ONLY; f-unclaimed NOT silently ACKed without [faults] mailbox!
            assert set(acked_by_conn[0]) == {"f-a-old", "f-a-new", "f-c-new", "f-b-paused"}
            assert "f-unclaimed" not in acked_by_conn[0]
            # Only owner got each frame; f-a-old deduplicated by carried Heard!
            asks_a = [a.words for a in dr1.daemons["ask-10"].state.of(Ask)]
            asks_c = [a.words for a in dr1.daemons["ask-30"].state.of(Ask)]
            asks_b = [a.words for a in dr1.daemons["ask-20"].state.of(Ask)]
            assert asks_a.count("fresh alpha") == 1 and "old a" not in asks_a and "fresh gamma" not in asks_a and "orphan msg" not in asks_a
            assert asks_c.count("fresh gamma") == 1 and "fresh alpha" not in asks_c and "orphan msg" not in asks_c
            # Paused drive ask-20 stayed completely inert (zero events appended, zero asks created), yet f-b-paused is durable in inbox!
            assert asks_b == ["Beta"] and st1.db.execute("select count(*) from inbox where drive = 'ask-20'").fetchone()[0] == 1
            # Unclaimed frame saved durably with sent=0 and zero broadcast.
            assert st1.db.execute("select frame, sent from unclaimed").fetchall() == [("f-unclaimed", 0)]
            assert fault_tells == []
            # Verify restored cci since= cursors: ask-10 used since=5/since=3/since=10; new ask-30 started without since= on ccu-ask-30.
            assert ("ccu-ask-10", "5") in cci_reqs and ("context", "3") in cci_reqs and ("ccu-ask-30", None) in cci_reqs
            assert not any(d == "ccu-ask-20" for d, _ in cci_reqs)
        finally:
            await close_drives(dr1, st1)

        # Phase 2: Restart with configured [faults] mailbox -> unclaimed frame sent ONCE + ACKed on redelivery;
        # paused drive stays inert on reopen until drive.resumed, then delivers f-b-paused ONCE; reconnect repeats nothing!
        st2 = log.DriveLog(drives_db)
        execs2: dict[str, Any] = dict.fromkeys(
            ("hear", "cci.reads", "publish", "judge", "title", "react", "status", "run.start", "context.write", "context.read"),
            noop,
        ) | {"operator.tell": record_tell}
        phase2_t0 = time.monotonic()
        dr2 = Drives(st2, execs2, now=lambda: at + 20.0 + (time.monotonic() - phase2_t0), fault_mailbox="ops@ccu-faults")
        execs2["subscribe"] = intake.subscriber(dr2, "U1", sock_path)
        execs2["cci.follow"] = cci.follower(dr2)
        try:
            dr2.started()
            dr2.resume()
            await wait_for(lambda: len(acked_by_conn) == 2 and len(acked_by_conn[1]) == 5 and len(fault_tells) == 1)
            assert conn_count == 2
            assert set(acked_by_conn[1]) == {"f-a-old", "f-a-new", "f-c-new", "f-b-paused", "f-unclaimed"}
            # Unclaimed frame delivered ONCE to configured repeated-fault mailbox!
            assert len(fault_tells) == 1 and fault_tells[0]["operator"] == "ops@ccu-faults" and fault_tells[0]["frame"] == "f-unclaimed"
            assert st2.db.execute("select frame, sent from unclaimed").fetchall() == [("f-unclaimed", 1)]
            # Paused drive STILL inert after reopen before resume!
            assert [a.words for a in dr2.daemons["ask-20"].state.of(Ask)] == ["Beta"]
            # Resume ask-20 -> delivers f-b-paused ONCE and cci:ccu-ask-20 handoff item ONCE!
            assert "seq" in dr2.answer({"drive": "ask-20", "kind": "drive.resumed", "subject": "ask-20", "data": {}})
            await wait_for(
                lambda: any(a.words == "paused beta mail" for a in dr2.daemons["ask-20"].state.of(Ask))
                and dr2.daemons["ask-20"].state["cci:ccu-ask-20"].cursor == 3
            )
            # Still ONE shared transport.sock connection during Phase 2 even after ask-20 resumed!
            assert conn_count == 2
            # Force transport.sock disconnect + reconnect + full redelivery of all 5 frames -> NOTHING repeats!
            drop_conn.set()
            await wait_for(lambda: len(acked_by_conn) >= 3)
            await wait_for(lambda: len(acked_by_conn[2]) == 5)
            assert [a.words for a in dr2.daemons["ask-10"].state.of(Ask)].count("fresh alpha") == 1
            assert [a.words for a in dr2.daemons["ask-30"].state.of(Ask)].count("fresh gamma") == 1
            assert [a.words for a in dr2.daemons["ask-20"].state.of(Ask)].count("paused beta mail") == 1
            assert len(fault_tells) == 1
            assert all("orphan msg" not in [a.words for a in d.state.of(Ask)] for d in dr2.daemons.values())
        finally:
            await close_drives(dr2, st2)
    finally:
        stop_cci.set()
        drop_conn.set()
        cci_srv.close()
        slack_srv.close()
        await cci_srv.wait_closed()
        await slack_srv.wait_closed()


@pytest.mark.anyio
async def test_carry_transfers_pending_actions_by_provenance_dedups_and_fails_closed(tmp_path: Path) -> None:
    lanes = [
        Lane(id="lane-a", wait=None, channel="C1", context="acme/docs:context/alpha", indexed="c0"),
        Lane(id="lane-b", wait=None, channel="C2", context="acme/docs:context/beta", indexed="c0"),
        Lane(id="lane-c", wait=None, channel="C3", context="acme/sole:context/gamma", indexed="c0"),
        Lane(id=meta.META, wait=None, channel="Cm"),
        Lane(id="lane-stopped", wait=None, channel="Cs", stopped="done", cleanup_owner=meta.META),
        Lane(id="lane-closed", wait=None, channel="Cx"),
    ]
    asks = [
        Ask(id="ask-a", wait=OWNER, words="alpha", source="C1/1", lane="lane-a"),
        Ask(id="ask-b", wait=OWNER, words="beta", source="C2/1", lane="lane-b"),
        Ask(id="ask-c", wait=OWNER, words="gamma", source="C3/1", lane="lane-c"),
        Ask(id="ask-meta", wait=OWNER, words="meta", source="Cm/1", lane=meta.META),
    ]
    rec_b = Record(
        id="beta/RS-1",
        wait=None,
        kind="research",
        path="context/beta/research/RS-1.md",
        title="Beta",
        status="pending",
        lane="lane-b",
        repo="acme/docs",
        pr=42,
    )
    run_stopped = Run(
        id="run-50",
        wait=None,
        role="implement",
        about="lane-stopped",
        lane="lane-stopped",
        host="bx-1",
        workspace="ws-1",
        stream="/s/50.jsonl",
        finished=10.0,
    )
    rel_stopped = Release(id="release-run-50", wait=Wait(deadline=100.0), stream="/s/50.jsonl")

    legacy_path = tmp_path / "legacy.db"
    legacy = Log(legacy_path)
    st = State().put(*lanes, *asks, rec_b, run_stopped, rel_stopped)
    legacy.persist(State(), st, {}, full=True)
    cfg_ids: list[str] = []
    for i in range(4):
        st, out = legacy.append(st, 20.0 + i, "config.merged", "acme/config", {"base": "main"})
        cfg_ids.append(out[0][0])
    st, out = legacy.append(st, 30.0, "lane.configured", "lane-a", {"context": "acme/docs:context/alpha-2"})
    ctx_lane_id, ctx_lane_op = out[0][0], out[0][1].data["op"]
    st, out = legacy.append(st, 31.0, "context.merged", "acme/docs", {"commit": "c42", "number": 42})
    ctx_pr_id, ctx_pr_op = out[0][0], out[0][1].data["op"]
    st, out = legacy.append(st, 32.0, "context.merged", "acme/sole", {"commit": "c77"})
    ctx_sole_id, ctx_sole_op = out[0][0], out[0][1].data["op"]
    rel_id = "90.0"
    legacy.db.executemany(
        "insert into outbox values(?,?,?)",
        [
            (rel_id, "host.release", json.dumps({"release": "release-run-50", "stream": "/s/50.jsonl"})),
            ("91.0", "subscribe", json.dumps({"attempt": 1})),
        ],
    )
    legacy.db.close()

    mapping = {"lane-a": "ask-a", "lane-b": "ask-b", "lane-c": "ask-c", meta.META: "ask-meta"}
    drives_path = tmp_path / "drives.db"
    store = log.DriveLog(drives_path)
    log.carry(Log(legacy_path, readonly=True), store, mapping, paused={"ask-meta"}, at=40.0)
    carried_rows = {r for (r,) in store.db.execute("select row from carried")}
    all_eight = {*cfg_ids, ctx_lane_id, ctx_pr_id, ctx_sole_id, rel_id}
    assert all(f"outbox {oid}" not in carried_rows for oid in all_eight)
    assert "outbox 91.0" in carried_rows
    out_rows = store.db.execute("select drive, id, kind from outbox order by id").fetchall()
    expected_out = sorted(
        [
            *(("ask-meta", oid, "config.fetch") for oid in cfg_ids),
            ("ask-a", ctx_lane_id, "context.read"),
            ("ask-b", ctx_pr_id, "context.read"),
            ("ask-c", ctx_sole_id, "context.read"),
            ("ask-meta", rel_id, "host.release"),
        ],
        key=lambda x: x[1],
    )
    assert out_rows == expected_out
    assert ctx_lane_op in store.load("ask-a").subjects and ctx_pr_op in store.load("ask-b").subjects
    assert ctx_sole_op in store.load("ask-c").subjects and "release-run-50" in store.load("ask-meta").subjects
    assert not ({ctx_lane_op, ctx_pr_op, ctx_sole_op, "release-run-50"} & set(store.load("archive").subjects))
    store.db.close()

    ran: list[tuple[str, str, dict[str, Any]]] = []
    fetch_gate = asyncio.Event()

    async def fake_fetch(oid: str, effect: Effect, _state: State) -> None:
        await fetch_gate.wait()
        ran.append((oid, effect.kind, dict(effect.data)))
        return None

    async def fake_read(oid: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        ran.append((oid, effect.kind, dict(effect.data)))
        out_d = {"commit": effect.data.get("commit") or "c1", "records": [], "removed": []}
        out_d |= {k: effect.data[k] for k in ("base", "project", "lane", "op") if effect.data.get(k) is not None}
        return "context.indexed", effect.data["repo"], out_d

    async def fake_release(oid: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        ran.append((oid, effect.kind, dict(effect.data)))
        return "host.released", effect.data["release"], {"host": "bx-1", "workspace": "ws-1"}

    async def noop(*_: Any) -> None:
        return None

    execs = dict.fromkeys(("publish", "judge", "title", "react", "status", "run.start", "operator.tell"), noop) | {
        "config.fetch": fake_fetch,
        "context.read": fake_read,
        "host.release": fake_release,
    }

    async def close_drives(dr: Drives, st_db: log.DriveLog) -> None:
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        if tasks := [t for d in dr.daemons.values() for t in list(d.running)]:
            [t.cancel() for t in tasks]
            await asyncio.gather(*tasks, return_exceptions=True)
        st_db.db.close()

    async def drain(dr: Drives) -> None:
        while tasks := [t for d in dr.daemons.values() for t in list(d.running)]:
            await asyncio.gather(*tasks)

    st1 = log.DriveLog(drives_path)
    dr1 = Drives(st1, execs, now=lambda: 50.0)
    try:
        assert st1.pending("ask-meta") == []
        dr1.started()
        dr1.resume()
        await drain(dr1)
        assert sorted((oid, k) for oid, k, _ in ran) == sorted(
            [(ctx_lane_id, "context.read"), (ctx_pr_id, "context.read"), (ctx_sole_id, "context.read")]
        )
        assert "release-run-50" in dr1.daemons["ask-meta"].state.subjects
    finally:
        await close_drives(dr1, st1)

    st2 = log.DriveLog(drives_path)
    dr2 = Drives(st2, execs, now=lambda: 60.0)
    try:
        dr2.resume()
        await drain(dr2)
        assert len(ran) == 3
        assert "seq" in dr2.answer({"drive": "ask-meta", "kind": "drive.resumed", "subject": "ask-meta", "data": {}})
        dr2.resume()
        fetch_gate.set()
        await drain(dr2)
        assert len(ran) == 8 and "release-run-50" not in dr2.daemons["ask-meta"].state.subjects
    finally:
        await close_drives(dr2, st2)

    st3 = log.DriveLog(drives_path)
    dr3 = Drives(st3, execs, now=lambda: 70.0)
    try:
        dr3.resume()
        await drain(dr3)
        assert len(ran) == 8 and all(st3.pending(d) == [] for d in st3.drives())
    finally:
        await close_drives(dr3, st3)

    # Audit policy: ONLY unplaced config.fetch and context.read may be left to refetch on demand;
    # unresolved host.release and any other unresolved non-listener action (e.g. context.pr) block transfer!
    def make_case(
        name: str, extra_outbox: list[tuple[str, str, dict[str, Any]]], extra_subs: tuple[Any, ...] = ()
    ) -> Path:
        p = tmp_path / f"{name}.db"
        lg = Log(p)
        s0 = State().put(
            Lane(id="lane-a", wait=None, channel="C1", context="acme/docs:context/alpha"),
            Lane(id="lane-b", wait=None, channel="C2", context="acme/docs:context/beta"),
            Lane(id="lane-closed", wait=None, channel="Cx", context="acme/docs:context/old"),
            Ask(id="ask-a", wait=OWNER, words="a", source="C1/1", lane="lane-a"),
            Ask(id="ask-b", wait=OWNER, words="b", source="C2/1", lane="lane-b"),
            *extra_subs,
        )
        lg.persist(State(), s0, {}, full=True)
        lg.db.executemany(
            "insert into outbox values(?,?,?)",
            [(oid, k, json.dumps(d)) for oid, k, d in extra_outbox],
        )
        lg.db.close()
        return p

    base_map = {"lane-a": "ask-a", "lane-b": "ask-b"}
    closed_rec = Record(
        id="old/RS-9",
        wait=None,
        kind="research",
        path="context/old/research/RS-9.md",
        title="Old",
        status="pending",
        lane="lane-closed",
        repo="acme/docs",
        pr=99,
    )
    refetch_db = make_case(
        "refetch-ok",
        [
            ("10.0", "config.fetch", {"base": "main"}),
            ("20.0", "context.read", {"repo": "acme/docs", "commit": "c1", "op": "ctx-op-20"}),
            ("21.0", "context.read", {"repo": "acme/docs", "commit": "c2", "number": 99, "op": "ctx-op-21"}),
        ],
        (closed_rec,),
    )
    dst_refetch = log.DriveLog(tmp_path / "ok-refetch.db")
    log.carry(Log(refetch_db, readonly=True), dst_refetch, base_map)
    assert dst_refetch.db.execute("select count(*) from outbox").fetchone()[0] == 0
    refetch_why = dict(dst_refetch.db.execute("select row, why from carried where row like 'outbox %'"))
    assert all(refetch_why[f"outbox {oid}"].startswith("refetch on demand:") for oid in ("10.0", "20.0", "21.0"))
    dst_refetch.db.close()

    bad_pr = make_case("bad-pr", [("25.0", "context.pr", {"repo": "acme/docs", "number": 99})], (closed_rec,))
    dst_pr = log.DriveLog(tmp_path / "fail-pr.db")
    with pytest.raises(StateError, match=r"outbox 25\.0.*context\.pr.*closed history"):
        log.carry(Log(bad_pr, readonly=True), dst_pr, base_map)
    assert dst_pr.drives() == [] and dst_pr.archives() == []
    dst_pr.db.close()

    closed_run = Run(
        id="run-99", wait=None, role="implement", about="lane-closed", lane="lane-closed", stream="/s/99.jsonl"
    )
    bad_rel = make_case("bad-rel", [("30.0", "host.release", {"release": "release-run-99", "stream": "/s/99.jsonl"})], (closed_run,))
    dst_rel = log.DriveLog(tmp_path / "fail-rel.db")
    with pytest.raises(StateError, match=r"outbox 30\.0.*host\.release.*closed lane lane-closed.*assign"):
        log.carry(Log(bad_rel, readonly=True), dst_rel, base_map)
    assert dst_rel.drives() == [] and dst_rel.archives() == []
    log.carry(Log(bad_rel, readonly=True), dst_rel, base_map, assign={"outbox 30.0": "ask-a"})
    assert [oid for oid, _ in dst_rel.pending("ask-a", "host.release")] == ["30.0"]
    assert dst_rel.pending("ask-b", "host.release") == []
    dst_rel.db.close()


def test_carry_keeps_search_fill_off_outage_path_and_search_is_exact_while_filling(tmp_path: Path) -> None:
    """carry() skips FTS5 indexing on the outage path; search via DriveLog.search and ccu.ro.read_log stays
    exact before fill(), midway during partial fill() with concurrent new appends, and after fill() completes."""
    legacy_path = tmp_path / "legacy.db"
    legacy = Log(legacy_path)
    st = State()
    st, _ = legacy.append(st, 10.0, "lane.configured", "lane-a", {"channel": "C1"})
    st, _ = legacy.append(st, 11.0, "lane.configured", "lane-b", {"channel": "C2"})
    st, _ = legacy.append(st, 12.0, "owner.said", "C1/1", {"text": "alpha", "channel": "C1"})
    ask_a = f"ask-{st.seq}"
    st, _ = legacy.append(st, 13.0, "owner.said", "C2/1", {"text": "beta", "channel": "C2"})
    ask_b = f"ask-{st.seq}"
    want_a: list[int] = []
    for i in range(6):
        st, _ = legacy.append(st, 20.0 + i, "ruling", "lane-a", {"words": f"needle-token alpha-{i}"})
        want_a.append(st.seq)
    st, _ = legacy.append(st, 30.0, "ruling", "lane-b", {"words": "needle-token beta-only"})
    legacy.db.close()

    drives_path = tmp_path / "drives.db"
    store = log.DriveLog(drives_path)
    log.carry(Log(legacy_path, readonly=True), store, {"lane-a": ask_a, "lane-b": ask_b})
    try:
        # 1. Zero FTS5 search rows populated during carry() (fill is off the outage path).
        assert store.db.execute("select count(*) from search").fetchone()[0] == 0
        assert store.db.execute("select value from state where drive = ? and key = 'search.below'", (ask_a,)).fetchone() is not None

        def check_search(expected: list[int]) -> None:
            sl_hits = [e.seq for e in store.search(ask_a, ask_a, "needle-token", "1", 0, 10**9, 50)]
            ro_hits = [e["seq"] for e in ro.read_request(drives_path, "log", "", {"text": "needle-token"}, drive=ask_a)["events"]]
            lim_hits = [e["seq"] for e in ro.read_request(drives_path, "log", "", {"text": "needle-token", "limit": 3}, drive=ask_a)["events"]]
            case_miss = ro.read_request(drives_path, "log", "", {"text": "NEEDLE-TOKEN"}, drive=ask_a)["events"]
            beta_leak = ro.read_request(drives_path, "log", "", {"text": "beta-only"}, drive=ask_a)["events"]
            assert sl_hits == expected and ro_hits == expected and lim_hits == expected[-3:]
            assert case_miss == [] and beta_leak == []

        # 2. Before fill(): exact results.
        check_search(want_a)
        # 3. Midway during partial fill() + newly appended post-carry event: exact merged results (no gaps, no dups).
        assert store.fill(batch=2, steps=1) == 2
        sa = store.load(ask_a)
        sa, _ = store.append(ask_a, sa, 40.0, "ruling", "lane-a", {"words": "needle-token live-post"})
        want_a.append(sa.seq)
        assert store.db.execute("select value from state where drive = ? and key = 'search.below'", (ask_a,)).fetchone() is not None
        check_search(want_a)
        # 4. Finish fill(): search.below cleared, pure FTS5 returns identical results and rerun fills 0.
        assert store.fill(batch=2) > 0 and store.fill(batch=2) == 0
        assert store.db.execute("select count(*) from state where key = 'search.below'").fetchone()[0] == 0
        check_search(want_a)
    finally:
        store.db.close()


@pytest.mark.anyio
async def test_scoped_serve_new_drive_create_start_once_and_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import contextlib

    from click.testing import CliRunner

    legacy_path, db_path = tmp_path / "legacy.db", tmp_path / "log.db"
    legacy = Log(legacy_path)
    st, _ = legacy.append(State(), 1.0, "lane.configured", "lane-a", {"channel": "C1"})
    st, out = legacy.append(st, 2.0, "lane.asked", "lane-a", {"text": "Existing work"})
    ask_a = f"ask-{st.seq}"
    out_id, run_a = next((i, e.data["run"]) for i, e in out if e.kind == "run.start")
    st, _ = legacy.append(st, 3.0, "run.started", run_a, {"stream": "/s/a.jsonl", "pid": 1}, done=out_id)
    st, _ = legacy.append(st, 4.0, "run.ended", run_a, {"outcome": "ok"})
    st, _ = legacy.append(st, 5.0, "lane.configured", "lane-archived", {"channel": "C9"})
    legacy.db.close()

    store = log.DriveLog(db_path)
    log.carry(Log(legacy_path, readonly=True), store, {"lane-a": ask_a}, archive="archive")
    store.db.close()

    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    defn = {"deliverable": "Ship new drive", "items": [{"id": "w1", "worker": "builder", "brief": "first unit"}]}
    defn_path = tmp_path / "defn.json"
    defn_path.write_text(json.dumps(defn))

    starts, follows = list[str](), list[str]()
    follow_hit = asyncio.Event()

    async def inert_start(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        starts.append(rid := effect.data["run"])
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 42}

    async def inert_follow(_id: str, effect: Effect, _state: State) -> None:
        follows.append(effect.data["run"])
        follow_hit.set()
        await asyncio.sleep(60)

    async def noop(*_: Any) -> None:
        return None

    for name in ("CCU_URL", "CCU_RUN", "CCU_RUN_FILE", "CCU_DRIVE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", dict.fromkeys(cli.EXECUTORS, noop) | {"run.start": inert_start, "run.follow": inert_follow})
    monkeypatch.setattr(cli.changes, "REPOS", {})
    monkeypatch.setattr(cli.cci, "drives", set)
    monkeypatch.setattr(cli.intake, "subscriber", lambda *_: noop)
    monkeypatch.setattr(cli.cci, "follower", lambda *_: noop)
    monkeypatch.setattr(web.Web, "listen", lambda *_, **__: asyncio.sleep(0, result=[]))
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    async def run_entry() -> tuple[asyncio.Task[None], Drives]:
        ready: asyncio.Future[Drives] = asyncio.get_running_loop().create_future()

        async def on_webhook(d: Any, *_: Any) -> contextlib.AbstractAsyncContextManager[None]:
            ready.set_result(d)
            return contextlib.nullcontext()

        monkeypatch.setattr(cli.webhook, "listen", on_webhook)
        task = asyncio.create_task(cli.serve())
        return task, await asyncio.wait_for(ready, 5.0)

    async def run_cli(args: list[str], *, env: dict[str, str] | None = None) -> Any:
        return await asyncio.to_thread(CliRunner().invoke, cli.main, args, env=env)

    t1, dr1 = await run_entry()
    try:
        sock = tmp_path / "ccu.sock"
        assert dr1.store.drives() == [ask_a] and list(dr1.daemons) == [ask_a]

        r_cfg1 = await run_cli(["lane", "lane-new", "--model", "opus", "--brief", "Initial goal"])
        assert r_cfg1.exit_code == 0 and json.loads(r_cfg1.output)["drive"] == "lane-new", r_cfg1.output
        assert "lane-new" in dr1.daemons

        r_cfg2 = await run_cli(["lane", "lane-new", "--ledger", "configured before start"])
        assert r_cfg2.exit_code == 0 and json.loads(r_cfg2.output)["drive"] == "lane-new", r_cfg2.output

        r_chk = await run_cli(["drive", "check", "lane-new", str(defn_path)])
        assert r_chk.exit_code == 0 and r_chk.output.startswith("ok: 1 item") and starts == [], r_chk.output

        r_start = await run_cli(["drive", "start", "lane-new", str(defn_path)])
        assert r_start.exit_code == 0, r_start.output
        started = json.loads(r_start.output)
        assert started["drive"] == "lane-new" and started["ask"] != ask_a
        new_ask, new_task = started["ask"], started["tasks"]["w1"]
        await asyncio.wait_for(follow_hit.wait(), 5.0)
        new_run = next(r.id for r in dr1.daemons["lane-new"].state.live(Run) if r.about == new_task)
        assert starts == [new_run] and follows == [new_run]
        assert dr1.store.pending("lane-new", "run.start") == [] and len(dr1.store.pending("lane-new", "run.follow")) == 1

        assert (await _unix_rpc(sock, {"kind": "show", "subject": new_ask})) == {"refused": "drive id is required"}
        assert (await _unix_rpc(sock, {"drive": "ghost", "kind": "show", "subject": ""})) == {"refused": "unknown drive ghost"}
        assert (await _unix_rpc(sock, {"drive": "ghost", "kind": "drive.started", "subject": "lane-ghost", "data": {"drive": defn}})) == {
            "refused": "unknown drive ghost"
        }
        assert (await _unix_rpc(sock, {"kind": "drive.started", "subject": "lane-unconfigured", "data": {"drive": defn}})) == {
            "refused": "drive id is required"
        }
        assert (await _unix_rpc(sock, {"kind": "lane.configured", "subject": "lane-a", "data": {"brief": "no"}})) == {
            "refused": "drive id is required"
        }
        assert (await _unix_rpc(sock, {"kind": "lane.configured", "subject": "lane-new", "data": {"brief": "no"}})) == {
            "refused": "drive id is required"
        }
        assert "one lane per drive" in (
            await _unix_rpc(sock, {"drive": ask_a, "kind": "lane.configured", "subject": "lane-second", "data": {"brief": "no"}})
        ).get("refused", "")
        assert "is inert" in (
            await _unix_rpc(sock, {"kind": "lane.configured", "subject": "lane-archived", "data": {"brief": "no"}})
        ).get("refused", "")
        assert "is inert" in (
            await _unix_rpc(sock, {"drive": "archive", "kind": "lane.configured", "subject": "lane-z", "data": {"brief": "no"}})
        ).get("refused", "")
        assert "unknown model" in (
            await _unix_rpc(sock, {"kind": "lane.configured", "subject": "lane-bad", "data": {"model": "bogus"}})
        ).get("refused", "")
        assert dr1.answer({"kind": "lane.configured", "subject": "lane-rem", "data": {"brief": "no"}}, local=False) == {
            "refused": "drive id is required"
        }
        assert (await _unix_rpc(sock, {"drive": ask_a, "kind": "show", "subject": new_ask})) == {"unknown": new_ask}
        assert (await _unix_rpc(sock, {"drive": "lane-new", "kind": "show", "subject": ask_a})) == {"unknown": ask_a}
        assert sorted(dr1.daemons) == sorted([ask_a, "lane-new"])
    finally:
        t1.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t1

    follow_hit.clear()
    t2, dr2 = await run_entry()
    try:
        await asyncio.wait_for(follow_hit.wait(), 5.0)
        assert sorted(dr2.store.drives()) == sorted([ask_a, "lane-new"])
        assert sorted(dr2.daemons) == sorted([ask_a, "lane-new"])
        assert starts == [new_run] and follows == [new_run, new_run]
        assert [e.subject for e in dr2.store.events("lane-new") if e.kind == "run.started" and e.subject == new_run] == [new_run]
        assert dr2.store.pending("lane-new", "run.start") == [] and len(dr2.store.pending("lane-new", "run.follow")) == 1
        r_re = await run_cli(["lane", "lane-new", "--brief", "phase 2"], env={"CCU_DRIVE": "lane-new"})
        assert r_re.exit_code == 0 and json.loads(r_re.output)["drive"] == "lane-new", r_re.output
        r_dup = await run_cli(["drive", "check", "lane-new", str(defn_path)], env={"CCU_DRIVE": "lane-new"})
        assert r_dup.exit_code != 0 and "already has an active drive" in r_dup.output
    finally:
        t2.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t2


@pytest.mark.anyio
async def test_joined_new_drive_intake_atomic_allocation_and_shared_cci_mailbox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prove through real cli.serve()/_serve_drives:
    1. Interleaved two-drive drive.started allocates seq/ask/task atomically under shared writer lock (even if another
       drive claims drive-local last+1 or advances events between prepare and Log.append).
    2. Newly created drive joins the single transport.sock, updates hear/cci.reads unions, and receives its own
       targeted Slack, shared cci:ccu, and per-drive cci:ccu-<ask> messages once without restart.
    3. Two drives sharing cci:ccu deliver interleaved targeted records and one targeting both once to each intended
       recipient with no broadcast or cross-drive log/search leak, preserve independent cursor positions across
       pause and restart, and keep paused work completely quiet until drive.resumed."""
    import contextlib

    from cc_unichat import hosts
    from cc_unichat.intake import Follower, Transport

    legacy_path, db_path = tmp_path / "legacy.db", tmp_path / "log.db"
    legacy = Log(legacy_path)
    st = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1", asks=frozenset({"ask-2"})),
        Ask(id="ask-2", wait=OWNER, words="Alpha", source="ask-2", lane="lane-a", mail="ccu-ask-2", operator="operator"),
        Transport(id="transport", wait=None, attempt=1, up=10.0),
        Follower(id="cci:ccu", wait=None, attempt=1, up=10.0, cursor=10),
        Follower(id="cci:ccu-ask-2", wait=None, attempt=1, up=10.0, cursor=0),
    )
    legacy.persist(State(), st, {}, full=True)
    legacy.db.execute("insert into events values(2, 10.0, 'lane.asked', 'lane-a', '{}')")
    legacy.db.execute("insert into state values('seq', '2') on conflict(key) do update set value='2'")
    legacy.db.close()

    store = log.DriveLog(db_path)
    log.carry(Log(legacy_path, readonly=True), store, {"lane-a": "ask-2"}, at=20.0)
    store.db.close()

    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    defn = {"deliverable": "Joined new drive", "items": [{"id": "w1", "worker": "builder", "brief": "first unit"}]}

    # Live pushable cci SSE server honoring since= per subscriber.
    cci_records: dict[str, list[dict[str, Any]]] = {"ccu": []}
    cci_waiters: list[asyncio.Event] = []
    cci_reqs: list[tuple[str, str | None]] = []
    stop_srv = asyncio.Event()

    def push_cci(drv: str, rec: dict[str, Any]) -> None:
        cci_records.setdefault(drv, []).append(rec)
        for ev in list(cci_waiters):
            ev.set()

    async def cci_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        wake = asyncio.Event()
        cci_waiters.append(wake)
        try:
            line = (await reader.readuntil(b"\r\n\r\n")).split(b"\r\n", 1)[0].decode()
            query = line.split(" ", 2)[1].partition("?")[2]
            params = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
            drv, since_raw = params["drive"], params.get("since")
            since = int(since_raw) if since_raw and since_raw.isdigit() else 0
            cci_reqs.append((drv, since_raw))
            writer.write(b"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\n\r\n")
            await writer.drain()
            sent = 0
            while not stop_srv.is_set():
                wake.clear()
                recs = cci_records.get(drv, ())
                while sent < len(recs):
                    rec = recs[sent]
                    sent += 1
                    if int(rec["seq"]) > since:
                        writer.write(f"data: {json.dumps(rec)}\n".encode())
                        await writer.drain()
                wait_t = asyncio.create_task(wake.wait())
                stop_t = asyncio.create_task(stop_srv.wait())
                _, pending = await asyncio.wait({wait_t, stop_t}, return_when=asyncio.FIRST_COMPLETED)
                for p in pending:
                    p.cancel()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            cci_waiters.remove(wake)
            writer.close()

    # Live pushable single shared transport.sock server.
    slack_frames: list[dict[str, Any]] = []
    slack_wake = asyncio.Event()
    slack_conns, slack_acks = 0, list[str]()

    def push_slack(frame: dict[str, Any]) -> None:
        slack_frames.append(frame)
        slack_wake.set()

    async def slack_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal slack_conns
        slack_conns += 1
        try:
            if not await reader.readline():
                return
            writer.write(b'{"ok":true}\n')
            await writer.drain()
            sent = 0

            async def pump_acks() -> None:
                while raw_ack := await reader.readline():
                    slack_acks.append(json.loads(raw_ack)["ack"])

            ack_t = asyncio.create_task(pump_acks())
            try:
                while not stop_srv.is_set() and not ack_t.done():
                    slack_wake.clear()
                    while sent < len(slack_frames):
                        writer.write((json.dumps(slack_frames[sent]) + "\n").encode())
                        await writer.drain()
                        sent += 1
                    wt = asyncio.create_task(slack_wake.wait())
                    st_t = asyncio.create_task(stop_srv.wait())
                    _, pend = await asyncio.wait({wt, st_t, ack_t}, return_when=asyncio.FIRST_COMPLETED)
                    for p in pend:
                        if p is not ack_t:
                            p.cancel()
            finally:
                ack_t.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await ack_t
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    cci_srv = await asyncio.start_server(cci_handler, "127.0.0.1", 0)
    sock_path = tmp_path / "transport.sock"
    slack_srv = await asyncio.start_unix_server(slack_handler, sock_path)

    heard_channels: list[list[str]] = []
    announced_reads: list[list[str]] = []
    woken_events: dict[tuple[str, str], list[int]] = {}

    async def rec_hear(_id: str, eff: Effect, _st: State) -> None:
        heard_channels.append(list(eff.data["channels"]))

    async def rec_reads(_id: str, eff: Effect, _st: State) -> tuple[str, str, dict[str, Any]]:
        announced_reads.append(list(eff.data["lanes"]))
        return "cci.read", "cci:ccu", {}

    async def rec_start(_id: str, eff: Effect, _st: State) -> None:
        if eff.data.get("role") == "owner" and (ln := eff.data.get("lane")):
            woken_events.setdefault((hosts.DRIVE.get(), ln), []).extend(eff.data.get("events") or ())

    async def noop(*_: Any) -> None:
        return None

    for name in ("CCU_URL", "CCU_RUN", "CCU_RUN_FILE", "CCU_DRIVE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli.cci, "ADDRESS", ("127.0.0.1", cci_srv.sockets[0].getsockname()[1]))
    monkeypatch.setattr(cli.intake, "SOCKET", sock_path)
    monkeypatch.setattr(cli.changes, "REPOS", {})
    monkeypatch.setattr(cli.cci, "drives", lambda: {"ccu"})
    monkeypatch.setattr(
        cli,
        "EXECUTORS",
        dict.fromkeys(cli.EXECUTORS, noop) | {"hear": rec_hear, "cci.reads": rec_reads, "run.start": rec_start},
    )
    monkeypatch.setattr(web.Web, "listen", lambda *_, **__: asyncio.sleep(0, result=[]))
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    async def wait_for(pred: Any, limit: float = 10.0) -> None:
        deadline = asyncio.get_running_loop().time() + limit
        while not pred():
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.02)

    async def run_entry() -> tuple[asyncio.Task[None], Drives]:
        ready: asyncio.Future[Drives] = asyncio.get_running_loop().create_future()

        async def on_webhook(d: Any, *_: Any) -> contextlib.AbstractAsyncContextManager[None]:
            ready.set_result(d)
            return contextlib.nullcontext()

        monkeypatch.setattr(cli.webhook, "listen", on_webhook)
        task = asyncio.create_task(cli.serve())
        return task, await asyncio.wait_for(ready, 5.0)

    def delivered_cci_texts(dr: Drives, drive_id: str, lane_id: str) -> list[str]:
        dm = dr.daemons[drive_id]
        seqs = [
            *woken_events.get((drive_id, lane_id), ()),
            *dm.state[lane_id].pending,
            *dm.state[lane_id].held,
            *(s for r in dm.state.of(Run) if r.about == lane_id for s in r.inbox),
        ]
        ev_by_seq = {e.seq: e for e in dm.log.events(seqs)}
        return [ev_by_seq[s].data["text"] for s in seqs if s in ev_by_seq and ev_by_seq[s].kind == "cci.record"]

    try:
        t1, dr1 = await run_entry()
        try:
            sock = tmp_path / "ccu.sock"
            await wait_for(lambda: slack_conns == 1 and dr1.daemons["ask-2"].state["cci:ccu"].up is not None)

            # 1. Configure new drive lane-new, then have ask-2 claim lane-new's drive-local last+1 seq (Replay 861595!).
            cfg_new = await _unix_rpc(sock, {"kind": "lane.configured", "subject": "lane-new", "data": {"channel": "C2"}})
            assert cfg_new.get("drive") == "lane-new"
            await wait_for(
                lambda: dr1.daemons["lane-new"].state.subjects.get("transport") is not None
                and dr1.daemons["lane-new"].state["transport"].up is not None
                and dr1.daemons["lane-new"].state.subjects.get("cci:ccu") is not None
                and dr1.daemons["lane-new"].state["cci:ccu"].up is not None
                and any("lane-new@ccu" in rs for rs in announced_reads)
            )
            assert (await _unix_rpc(sock, {"kind": "lane.configured", "subject": "lane-new", "data": {"brief": "ready"}})).get("drive") == "lane-new"
            local_next = dr1.daemons["lane-new"].state.seq + 1
            taken = await _unix_rpc(sock, {"drive": "ask-2", "kind": "lane.asked", "subject": "lane-a", "data": {"text": "claim seq"}})
            assert taken["seq"] == local_next and taken["id"] == f"ask-{local_next}"

            # Starting lane-new atomically allocates shared seq > taken["seq"] with zero IntegrityError; retry refuses cleanly.
            started = await _unix_rpc(sock, {"kind": "drive.started", "subject": "lane-new", "data": {"drive": defn}})
            assert started.get("drive") == "lane-new" and started["seq"] > taken["seq"]
            new_ask = started["ask"]
            assert new_ask == f"ask-{started['seq']}" and started["tasks"]["w1"] == f"task-{started['seq']}.w1"
            retry = await _unix_rpc(sock, {"drive": "lane-new", "kind": "drive.started", "subject": "lane-new", "data": {"drive": defn}})
            assert "already has an active drive" in retry.get("refused", "")

            # Also prove atomic re-plan inside Log.append's BEGIN IMMEDIATE if an interleaved event sneaks in after prepare().
            assert (await _unix_rpc(sock, {"kind": "lane.configured", "subject": "lane-c", "data": {"channel": "C3"}})).get("drive") == "lane-c"
            dm_c = dr1.daemons["lane-c"]
            orig_append = dm_c.log.append

            def racing_append(*a: Any, **kw: Any) -> Any:
                dr1.daemons["ask-2"].submit("ruling", "lane-a", {"words": "interleaved before begin immediate"})
                return orig_append(*a, **kw)

            monkeypatch.setattr(dm_c.log, "append", racing_append)
            started_c = await _unix_rpc(sock, {"kind": "drive.started", "subject": "lane-c", "data": {"drive": defn}})
            assert started_c["ask"] == f"ask-{started_c['seq']}" and started_c["tasks"]["w1"] == f"task-{started_c['seq']}.w1"
            monkeypatch.setattr(dm_c.log, "append", orig_append)

            # 2. Joined listeners without restart: STILL 1 transport.sock, hear/cci.reads unions include lane-new,
            # and lane-new receives its own targeted Slack & per-drive cci:ccu-<ask> messages once without restart.
            new_mail = f"ccu-{new_ask}"
            await wait_for(
                lambda: any({"C1", "C2"} <= set(chs) for chs in heard_channels)
                and any({f"lane-new@{new_mail}", f"operator@{new_mail}", "lane-new@ccu", "lane-a@ccu"} <= set(rs) for rs in announced_reads)
                and any(d == new_mail for d, _ in cci_reqs)
            )
            assert slack_conns == 1

            push_slack({"id": "f-new-1", "kind": "message", "user": "U1", "channel": "C2", "link": "https://acme.slack.com/archives/C2/p1", "text": "hello new slack"})
            push_cci(new_mail, {"drive": new_mail, "seq": 1, "kind": "note", "lane": "operator", "text": "direct new mail", "to": [f"lane-new@{new_mail}"]})
            await wait_for(
                lambda: "f-new-1" in slack_acks
                and any(a.words == "hello new slack" for a in dr1.daemons["lane-new"].state.of(Ask))
                and "direct new mail" in delivered_cci_texts(dr1, "lane-new", "lane-new")
            )
            assert [a.words for a in dr1.daemons["lane-new"].state.of(Ask)].count("hello new slack") == 1
            assert not any(a.words == "hello new slack" for a in dr1.daemons["ask-2"].state.of(Ask))
            assert "direct new mail" not in delivered_cci_texts(dr1, "ask-2", "lane-a")

            # 3. Two drives sharing cci:ccu: interleaved targeted, one targeting both, untargeted (no broadcast),
            # zero cross-drive text leak, independent positions across pause & restart, paused work quiet.
            push_cci("ccu", {"drive": "ccu", "seq": 11, "kind": "note", "lane": "operator", "text": "alpha-only-11", "to": ["lane-a@ccu"]})
            push_cci("ccu", {"drive": "ccu", "seq": 12, "kind": "note", "lane": "operator", "text": "new-only-12", "to": ["lane-new@ccu"]})
            push_cci("ccu", {"drive": "ccu", "seq": 13, "kind": "note", "lane": "operator", "text": "both-13", "to": ["lane-a@ccu", "lane-new@ccu"]})
            push_cci("ccu", {"drive": "ccu", "seq": 14, "kind": "note", "lane": "operator", "text": "other-14", "to": ["nobody@ccu"]})
            push_cci("ccu", {"drive": "ccu", "seq": 15, "kind": "note", "lane": "operator", "text": "empty-15", "to": []})
            await wait_for(
                lambda: dr1.daemons["ask-2"].state["cci:ccu"].cursor == 15
                and dr1.daemons["lane-new"].state["cci:ccu"].cursor == 15
            )
            assert delivered_cci_texts(dr1, "ask-2", "lane-a") == ["alpha-only-11", "both-13"]
            assert delivered_cci_texts(dr1, "lane-new", "lane-new") == ["direct new mail", "new-only-12", "both-13"]
            assert ro.read_request(db_path, "log", "", {"text": "new-only-12"}, drive="ask-2")["events"] == []
            assert ro.read_request(db_path, "log", "", {"text": "alpha-only-11"}, drive="lane-new")["events"] == []

            # Pause lane-new while running: lane-new stays quiet at cursor 15 while ask-2 advances to 17.
            assert "seq" in dr1.answer({"drive": "lane-new", "kind": "drive.paused", "subject": "lane-new", "data": {"why": "hold"}})
            paused_ev_count = dr1.store.db.execute("select count(*) from events where drive = 'lane-new'").fetchone()[0]
            push_cci("ccu", {"drive": "ccu", "seq": 16, "kind": "note", "lane": "operator", "text": "alpha-paused-16", "to": ["lane-a@ccu"]})
            push_cci("ccu", {"drive": "ccu", "seq": 17, "kind": "note", "lane": "operator", "text": "new-paused-17", "to": ["lane-new@ccu"]})
            await wait_for(lambda: dr1.daemons["ask-2"].state["cci:ccu"].cursor == 17)
            assert delivered_cci_texts(dr1, "ask-2", "lane-a") == ["alpha-only-11", "both-13", "alpha-paused-16"]
            assert dr1.daemons["lane-new"].state["cci:ccu"].cursor == 15
            assert dr1.store.db.execute("select count(*) from events where drive = 'lane-new'").fetchone()[0] == paused_ev_count

            # Direct cci.follower guard: paused cur_dr never falls back to another drive; unset cur_dr never picks first of many.
            tok = hosts.DRIVE.set("lane-new")
            try:
                assert await cci.follower(dr1)("x", Effect("cci.follow", {"drive": "ccu", "attempt": 1}), dr1.daemons["lane-new"].state) is None
            finally:
                hosts.DRIVE.reset(tok)
            assert await cci.follower(dr1)("x", Effect("cci.follow", {"drive": "ccu", "attempt": 1}), dr1.daemons["ask-2"].state) is None
        finally:
            t1.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t1

        # 4. Restart: ask-2 resumes at since=17; paused lane-new stays quiet at cursor 15; resuming lane-new
        # reconnects at its own independent since=15 and delivers seq 17 once without repeating earlier records.
        cci_reqs.clear()
        t2, dr2 = await run_entry()
        try:
            push_cci("ccu", {"drive": "ccu", "seq": 18, "kind": "note", "lane": "operator", "text": "alpha-reopen-18", "to": ["lane-a@ccu"]})
            await wait_for(lambda: dr2.daemons["ask-2"].state["cci:ccu"].cursor == 18)
            assert ("ccu", "17") in cci_reqs and ("ccu", "15") not in cci_reqs
            assert delivered_cci_texts(dr2, "ask-2", "lane-a") == ["alpha-only-11", "both-13", "alpha-paused-16", "alpha-reopen-18"]
            assert dr2.daemons["lane-new"].state["cci:ccu"].cursor == 15
            assert dr2.store.db.execute("select count(*) from events where drive = 'lane-new'").fetchone()[0] == paused_ev_count

            assert "seq" in dr2.answer({"drive": "lane-new", "kind": "drive.resumed", "subject": "lane-new", "data": {}})
            await wait_for(lambda: dr2.daemons["lane-new"].state["cci:ccu"].cursor == 18)
            assert ("ccu", "15") in cci_reqs
            assert delivered_cci_texts(dr2, "lane-new", "lane-new") == ["direct new mail", "new-only-12", "both-13", "new-paused-17"]
            assert delivered_cci_texts(dr2, "ask-2", "lane-a") == ["alpha-only-11", "both-13", "alpha-paused-16", "alpha-reopen-18"]
        finally:
            t2.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t2
    finally:
        stop_srv.set()
        for ev in list(cci_waiters):
            ev.set()
        slack_wake.set()
        cci_srv.close()
        slack_srv.close()
        await cci_srv.wait_closed()
        await slack_srv.wait_closed()


@pytest.mark.anyio
async def test_carry_cross_drive_ruling_citations_link_to_inert_archive_across_reopen(tmp_path: Path) -> None:
    lane_a = Lane(id="lane-a", wait=OWNER, channel="C1", asks=frozenset({"ask-10"}))
    lane_b = Lane(id="lane-b", wait=OWNER, channel="C2", asks=frozenset({"ask-20"}))
    lane_c = Lane(id="lane-c", wait=OWNER, channel="C3", asks=frozenset({"ask-30"}))
    ask10 = Ask(id="ask-10", wait=OWNER, words="Alpha", source="C1/10.0", lane="lane-a")
    ask20 = Ask(id="ask-20", wait=OWNER, words="Beta", source="C2/20.0", lane="lane-b")
    ask30 = Ask(id="ask-30", wait=OWNER, words="Gamma", source="C3/30.0", lane="lane-c")
    cite_doc = {
        "title": "Follow frozen rule?",
        "blocks": [
            {"kind": "text", "text": "Per {ruling-1|frozen rule}, confirm."},
            {"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]},
        ],
    }
    dec10 = Decision(id="dec-10", wait=OWNER, ask="ask-10", lane="lane-a", doc=cite_doc)
    page10 = pages.Page(
        id="page-dec-10",
        wait=None,
        about="dec-10",
        lane="lane-a",
        title="Follow frozen rule?",
        at=10.0,
        blocks=({"kind": "text", "text": "See {ruling-2|explicit rule} and {ruling-99|missing}."},),
        head={"summary": "Grounded on {ruling-1|frozen rule}."},
    )
    task10 = Task(
        id="task-10", wait=OWNER, ask="ask-10", lane="lane-a", brief="Verify ruling-2 alignment", needs={"node": "work"}
    )
    legacy = Log(tmp_path / "legacy.db")
    base = State().put(lane_a, lane_b, lane_c, ask10, ask20, ask30, dec10, page10, task10)
    legacy.persist(State(), base, {}, full=True)
    state, _ = legacy.append(base, 1.0, "ruling", "lane-b", {"words": "Keep alpha frozen", "source": "ask-20"})
    state, _ = legacy.append(state, 2.0, "ruling", "shared-policy", {"words": "Explicitly placed in B", "source": "s2"})
    legacy.append(state, 3.0, "ruling", "lane-b", {"words": "Uncited beta rule", "source": "ask-20"})

    drives_db = tmp_path / "drives.db"
    store = log.DriveLog(drives_db)
    report = log.carry(
        legacy,
        store,
        {"lane-a": "ask-10", "lane-b": "ask-20", "lane-c": "ask-30"},
        rulings={"ruling-2": "lane-b"},
    )
    legacy.db.close()
    store.db.close()
    assert report.unplaceable_rulings == ()

    reopened = log.DriveLog(drives_db)
    drives = Drives(reopened, {}, now=lambda: 100.0)
    channel = web.Web(drives)
    [url] = await channel.listen(0)
    port = int(url.rsplit(":", 1)[1].rstrip("/"))
    try:
        # Original event ownership and explicit placements are preserved; uncited ruling is not archived.
        assert [e.seq for e in reopened.events("ask-20") if e.kind == "ruling"] == [1, 2, 3]
        assert [e.seq for e in reopened.events("archive") if e.kind == "ruling"] == []
        assert {"ruling-1", "ruling-2", "ruling-3"} <= set(reopened.load("ask-20").subjects)
        assert {"ruling-1", "ruling-2"} <= set(reopened.load("archive").subjects)
        assert "ruling-3" not in reopened.load("archive").subjects
        assert reopened.inert("archive")
        refs_q = "select drive, subject, kind, target from refs where kind = 'archive'"
        assert sorted(reopened.db.execute(refs_q).fetchall()) == [
            ("ask-10", "dec-10", "archive", "ruling-1"),
            ("ask-10", "page-dec-10", "archive", "ruling-1"),
            ("ask-10", "page-dec-10", "archive", "ruling-2"),
            ("ask-10", "task-10", "archive", "ruling-2"),
        ]

        # Cited rulings never become live rulings in the citing drive or broadcast to unrelated drives.
        s_a = reopened.load("ask-10")
        assert not ({"ruling-1", "ruling-2", "ruling-3"} & set(s_a.subjects))
        assert run.projection(s_a, "lane-a")["rulings"] == []
        assert run.projection(s_a, "task-10")["rulings"] == []
        assert reopened.archived_citations("ask-30") == {}

        # Live changes in the owning drive never leak into the frozen archived citation.
        drives.daemons["ask-20"].submit("ruling", "lane-b", {"words": "Updated live beta", "supersedes": "ruling-1"})
        arch_write = drives.answer({"drive": "archive", "kind": "ruling", "subject": "x", "data": {"words": "no"}})
        assert "inert" in arch_write["refused"]

        # Store, CLI/RO, Daemon and shared dashboard all resolve frozen archived evidence without live cross-drive reads.
        cli_r1 = ro.read_request(drives_db, "show", "ruling-1", {}, drive="ask-10")
        cli_r2 = ro.read_request(drives_db, "show", "ruling-2", {}, drive="ask-10")
        assert (cli_r1["words"], cli_r1["archived"], cli_r1["archive"], cli_r1["inert"]) == (
            "Keep alpha frozen",
            True,
            "archive",
            True,
        )
        assert (cli_r2["words"], cli_r2["archived"], cli_r2["inert"]) == ("Explicitly placed in B", True, True)
        assert drives.answer({"drive": "ask-10", "kind": "show", "subject": "ruling-1"}) == cli_r1
        assert ro.read_request(drives_db, "show", "ruling-1", {}, drive="ask-30") == {"unknown": "ruling-1"}
        assert ro.read_request(drives_db, "show", "ruling-3", {}, drive="ask-10") == {"unknown": "ruling-3"}

        # Shared dashboard: GET /api/drives/{drive} card links + immutable page links + inert citation endpoint.
        code_drv, body_drv = await http_get(port, "/api/drives/ask-10")
        assert code_drv == 200
        detail = json.loads(body_drv)
        card = next(d for d in detail["decisions"] if d["id"] == "dec-10")
        assert card["links"] == {"ruling-1": "/api/drives/ask-10/citations/ruling-1"}
        page_url = card["page_content_url"]
        assert isinstance(page_url, str) and page_url.startswith("/api/drives/ask-10/pages/page-dec-10/")
        code_pg, body_pg = await http_get(port, page_url)
        assert code_pg == 200
        pg_data = json.loads(body_pg)
        assert pg_data["links"] == {
            "ruling-1": "/api/drives/ask-10/citations/ruling-1",
            "ruling-2": "/api/drives/ask-10/citations/ruling-2",
            "ruling-99": None,
        }
        code_c1, html_c1 = await http_get(port, card["links"]["ruling-1"])
        code_c2, html_c2 = await http_get(port, pg_data["links"]["ruling-2"])
        assert code_c1 == 200 and b"Keep alpha frozen" in html_c1 and b"Updated live beta" not in html_c1
        assert b"archived (archive, inert)" in html_c1
        assert code_c2 == 200 and b"Explicitly placed in B" in html_c2 and b"archived (archive, inert)" in html_c2
        assert (await http_get(port, "/api/drives/ask-30/citations/ruling-1"))[0] == 404
        assert (await http_get(port, "/api/drives/ask-10/citations/ruling-3"))[0] == 404

        # Scoped /stream emits drive_detail with archived citation links; legacy /api/item is retired.
        _, sse_a = await sse_first(port, "/stream?drive=ask-10")
        sse_dec = next(d for d in sse_a["view"]["decisions"] if d["id"] == "dec-10")
        assert sse_dec["links"] == {"ruling-1": "/api/drives/ask-10/citations/ruling-1"}
        assert sse_dec["page_content_url"] == page_url
        assert (await http_get(port, "/api/item/ruling-2?drive=ask-10", {"X-CCU-Token": channel.token}))[0] == 404
    finally:
        await channel.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        reopened.db.close()


def test_thin_ccu_and_cli_two_drive_reads_stay_scoped_and_enforce_refusals(tmp_path: Path) -> None:
    """Both thin ccu and cc_unichat CLI read two-drive show/log/spend with no mixed rows and enforce refusals."""
    state_root = tmp_path / "state"
    home = state_root / "cc-unichat"
    home.mkdir(parents=True)
    db_path = home / "log.db"
    now_ts = time.time()
    start, end = spend.bounds(now_ts, "UTC")
    plan = spend.Budget(id=BUDGET, wait=Wait(deadline=end), ceilings={"0": 5000.0, "1": 3000.0, "2": 3500.0}, meta=0.0, zone="UTC", drive=1000.0, scoped=True)
    store = log.DriveLog(db_path)
    try:
        for dr, lane, ask, task, run_open, run_done, usd, tok in (
            ("drive-a", "lane-a", "ask-10", "task-10", "run-10", "run-11", 12.0, "alpha-only-tok"),
            ("drive-b", "lane-b", "ask-20", "task-20", "run-20", "run-21", 34.0, "beta-only-tok"),
        ):
            sl = store.of(dr)
            st = State().put(
                plan,
                Lane(id=lane, wait=OWNER, channel=f"C-{dr}"),
                Ask(id=ask, wait=OWNER, words=f"Drive {dr}", source=ask, lane=lane),
                Task(id=task, wait=until(run_open), ask=ask, lane=lane, brief=f"Work {dr}", role="operator", needs={"node": "work"}),
                Run(id=run_open, wait=Wait(deadline=end), role="operator", about=task, lane=lane, started=start + 1.0, dollars=usd),
                Run(id=run_done, wait=None, role="implement", about=task, lane=lane, started=start + 1.0, finished=start + 2.0, stream=f"/tmp/{run_done}.log", outcome="ok"),
            )
            with store.db:
                sl.persist(State(), st, {}, full=True)
            sl.append(st, start + 3.0, "ruling", lane, {"words": tok, "source": ask})
    finally:
        store.db.close()

    base_env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {"XDG_STATE_HOME": str(state_root)}
    thin_guard = "import sys, ccu; ccu.main(); sys.exit(any(m.startswith('cc_unichat') for m in sys.modules))"
    runners = (("thin", [sys.executable, "-c", thin_guard]), ("cli", [sys.executable, "-m", "cc_unichat"]))

    def run_cli(prefix: list[str], extra_env: dict[str, str], *argv: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run([*prefix, *argv], env=base_env | extra_env, capture_output=True, text=True, timeout=15.0)

    for label, prefix in runners:
        for dr, lane, other_lane, ask, other_ask, usd, tok, other_tok in (
            ("drive-a", "lane-a", "lane-b", "ask-10", "ask-20", 12.0, "alpha-only-tok", "beta-only-tok"),
            ("drive-b", "lane-b", "lane-a", "ask-20", "ask-10", 34.0, "beta-only-tok", "alpha-only-tok"),
        ):
            env = {"CCU_DRIVE": dr}
            for argv in (("show",), ("show", "--all")):
                res = run_cli(prefix, env, *argv)
                assert res.returncode == 0, (label, dr, argv, res.stderr)
                assert other_lane not in res.stdout and other_ask not in res.stdout
            listed = run_cli(prefix, env, "show", "--list")
            assert listed.returncode == 0 and lane in json.loads(listed.stdout) and other_lane not in json.loads(listed.stdout)
            shown = run_cli(prefix, env, "show", ask)
            assert shown.returncode == 0 and json.loads(shown.stdout)["id"] == ask
            foreign = run_cli(prefix, env, "show", other_ask)
            assert foreign.returncode == 0 and json.loads(foreign.stdout) == {"unknown": other_ask}
            hosts_j = run_cli(prefix, env, "show", "--json")
            assert hosts_j.returncode == 0 and json.loads(hosts_j.stdout)["released"] == 1
            assert all(r["run"].startswith("run-1" if dr == "drive-a" else "run-2") for r in json.loads(hosts_j.stdout)["local"])
            logged = run_cli(prefix, env, "log")
            assert logged.returncode == 0 and tok in logged.stdout and other_tok not in logged.stdout
            found_tok = run_cli(prefix, env, "log", "--text", tok)
            miss_tok = run_cli(prefix, env, "log", "--text", other_tok)
            assert found_tok.returncode == 0 and tok in found_tok.stdout and miss_tok.returncode == 0 and miss_tok.stdout.strip() == ""
            spent_j = run_cli(prefix, env, "spend", "--json")
            assert spent_j.returncode == 0 and json.loads(spent_j.stdout)["dollars"] == usd
            spent_txt = run_cli(prefix, env, "spend")
            assert spent_txt.returncode == 0 and f"${usd:,.2f}" in spent_txt.stdout
            spent_own = run_cli(prefix, env, "spend", ask)
            spent_other = run_cli(prefix, env, "spend", other_ask)
            assert spent_own.returncode == 0 and f"${usd:,.2f}" in spent_own.stdout
            assert spent_other.returncode == 0 and f"No drive {other_ask}" in spent_other.stdout

        conflict = run_cli(prefix, {"CCU_DRIVE": "drive-a"}, "log", "--drive", "drive-b")
        assert conflict.returncode != 0 and "conflicting drive" in (conflict.stderr + conflict.stdout)
        explicit_b = run_cli(prefix, {}, "log", "--drive", "drive-b")
        assert explicit_b.returncode == 0 and "beta-only-tok" in explicit_b.stdout and "alpha-only-tok" not in explicit_b.stdout

        implicit = run_cli(prefix, {"CCU_RUN": "run-10"}, "show", "ask-10")
        assert implicit.returncode == 0 and json.loads(implicit.stdout)["id"] == "ask-10"
        closed = run_cli(prefix, {"CCU_RUN": "run-11"}, "show", "ask-10")
        assert closed.returncode != 0 and "closed" in (closed.stderr + closed.stdout)
        resolved = run_cli(prefix, {}, "show", "ask-10")
        assert resolved.returncode == 0 and json.loads(resolved.stdout)["id"] == "ask-10"
        no_subj = run_cli(prefix, {}, "show")
        assert no_subj.returncode == 0 and "drive-a" in no_subj.stdout and "drive-b" in no_subj.stdout
        unknown = run_cli(prefix, {}, "show", "no-such-id")
        assert unknown.returncode != 0 and "unknown subject no-such-id" in (unknown.stderr + unknown.stdout)

    assert ccu.local_read({"kind": "show", "subject": "ask-10", "data": {}}, home)[1] == "drive id is required"

    got_data_only, err = ccu.local_read({"kind": "show", "subject": "ask-10", "data": {"drive": "drive-a"}}, home)
    assert err is None and got_data_only is not None and got_data_only["id"] == "ask-10"
    assert "conflicting drive" in (ccu.local_read({"drive": "drive-a", "kind": "show", "subject": "ask-10", "data": {"drive": "drive-b"}}, home)[1] or "")
    store2 = log.DriveLog(db_path)
    try:
        store2.db.execute("drop trigger if exists one_drive")
        raw_r = store2.db.execute("select data from subjects where drive = 'drive-a' and id = 'run-10'").fetchone()[0]
        store2.db.execute("insert into subjects values('drive-b', 'run-10', 'Run', ?)", (raw_r,))
        store2.db.commit()
    finally:
        store2.db.close()
    assert "ambiguous" in (ccu.local_read({"kind": "show", "subject": "ask-10", "data": {"run": "run-10"}}, home)[1] or "")


@pytest.mark.anyio
async def test_scoped_serve_new_drive_configured_limits_budget_shared_slots_and_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """New drives created via real cli.serve() + ccu lane get configured agent/budget settings once before scheduling
    (past fallback 3), persist them across reopen without reset or partial creation fallback, give meta authority only
    to lane-meta, and keep carried overrides, per-drive spend, plan limits, repo caps, paused and shared host limits."""
    import contextlib
    from click.testing import CliRunner

    from cc_unichat import hosts

    now_ts, legacy_path, db_path = time.time(), tmp_path / "legacy.db", tmp_path / "log.db"
    legacy = Log(legacy_path)
    st, _ = legacy.append(
        State(), now_ts - 60, "budget.configured", BUDGET,
        DEFAULT | {"ceilings": {"0": 80.0, "1": 40.0, "2": 20.0}, "drive": 25.0, "caps": 2, "zone": "UTC"},
    )
    st, _ = legacy.append(st, now_ts - 50, "lane.configured", "lane-a", {"channel": "C1"})
    st, out = legacy.append(st, now_ts - 49, "lane.asked", "lane-a", {"text": "Carried alpha"})
    ask_a = f"ask-{st.seq}"
    own_id, own_run = next((i, e.data["run"]) for i, e in out if e.kind == "run.start")
    st, _ = legacy.append(st, now_ts - 48.5, "run.ended", own_run, {"outcome": "ok"}, done=own_id)
    st, out = legacy.append(st, now_ts - 48, "task", ask_a, {"brief": "alpha local", "role": "find"})
    run_a = f"run-{st.seq}"
    st, _ = legacy.append(
        st, now_ts - 47, "run.started", run_a,
        {"host": "local", "stream": str(tmp_path / "ra.jsonl"), "pid": 11},
        done=next(i for i, e in out if e.kind == "run.start"),
    )
    st, out = legacy.append(st, now_ts - 46, "task", ask_a, {"brief": "alpha paid", "role": "builder", "needs": {"node": "work"}})
    st, out = legacy.append(
        st, now_ts - 45, "run.ended", f"run-{st.seq}", {"outcome": "ok", "dollars": 4.0},
        done=next(i for i, e in out if e.kind == "run.start"),
    )
    for oid, eff in out:
        if eff.kind == "run.start":
            st, _ = legacy.append(st, now_ts - 44, "run.ended", eff.data["run"], {"outcome": "ok"}, done=oid)
    st, _ = legacy.append(st, now_ts - 30, "lane.configured", "lane-p", {"channel": "C3"})
    st, _ = legacy.append(st, now_ts - 29, "lane.asked", "lane-p", {"text": "Carried paused"})
    ask_p = f"ask-{st.seq}"
    st, _ = legacy.append(st, now_ts - 28, "task", ask_p, {"brief": "paused work", "role": "builder"})
    run_p = f"run-{st.seq}"
    legacy.db.close()

    store = log.DriveLog(db_path)
    log.carry(Log(legacy_path, readonly=True), store, {"lane-a": ask_a, "lane-p": ask_p}, paused=[ask_p], at=now_ts)
    sa = store.load(ask_a)
    store.persist(
        ask_a, sa,
        sa.put(replace(sa[BUDGET], ceilings={"0": 60.0, "1": 35.0, "2": 18.0, ask_a: 15.0}, drive=22.0, caps=2, scoped=True)),
        {},
    )
    store.db.close()

    cfg_root = tmp_path / "xdg-cfg"
    (cfg_root / "unichat").mkdir(parents=True)
    (cfg_root / "unichat/config.toml").write_text('[budget]\nzone = "America/Los_Angeles"\nlong_run_hours = 6.5\n')
    (tmp_path / "config.toml").write_text(
        'owner = "U1"\n\n[budget]\ncaps = 5\njob_caps = 4\ndrive = 18.0\nmeta = 0.2\nmeta_base = 50.0\nceilings = { 0 = 90.0, 1 = 45.0, 2 = 24.0 }\n'
    )

    defs = {
        "six": {"deliverable": "New", "limits": {"workers": 6}, "items": [{"id": f"w{i}", "worker": "builder", "brief": f"u{i}"} for i in range(1, 8)]},
        "plan4": {"deliverable": "Plan", "limits": {"workers": 4}, "items": [{"id": f"p{i}", "worker": "builder", "brief": f"p{i}"} for i in range(1, 6)]},
        "repo": {"deliverable": "Repo", "items": [{"id": "r1", "worker": "builder", "repo": "acme/cap-repo", "brief": "r1"}]},
        "local": {"deliverable": "Loc", "items": [{"id": f"l{i}", "worker": "find", "brief": f"l{i}"} for i in range(1, 3)]},
    }
    paths = {n: tmp_path / f"{n}.json" for n in defs}
    for n, body in defs.items():
        paths[n].write_text(json.dumps(body))

    starts, follows = list[tuple[str, str, str]](), list[tuple[str, str]]()

    async def inert_start(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        starts.append((hosts.DRIVE.get(), effect.data["role"], rid := effect.data["run"]))
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 42}

    async def inert_follow(_id: str, effect: Effect, _state: State) -> None:
        follows.append((hosts.DRIVE.get(), effect.data["run"]))
        await asyncio.sleep(60)

    async def noop(*_: Any) -> None:
        return None

    async def wait_for(pred: Any, timeout: float = 5.0) -> None:
        end = asyncio.get_running_loop().time() + timeout
        while not pred():
            assert asyncio.get_running_loop().time() < end
            await asyncio.sleep(0.01)

    for name in ("CCU_URL", "CCU_RUN", "CCU_RUN_FILE", "CCU_DRIVE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", dict.fromkeys(cli.EXECUTORS, noop) | {"run.start": inert_start, "run.follow": inert_follow})
    monkeypatch.setattr(cli.changes, "REPOS", {"acme/cap-repo": Repo("acme/cap-repo", {"caps": {"agents": 4}}, tmp_path)})
    monkeypatch.setattr(cli.cci, "drives", set)
    monkeypatch.setattr(cli.intake, "subscriber", lambda *_: noop)
    monkeypatch.setattr(cli.cci, "follower", lambda *_: noop)
    monkeypatch.setattr(cli, "install_ui", noop)
    monkeypatch.setattr(web.Web, "listen", lambda *_, **__: asyncio.sleep(0, result=[]))
    monkeypatch.setitem(hosts.PROFILES["hosts"], "local", 2)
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

    async def run_cli(args: list[str]) -> Any:
        return await asyncio.to_thread(CliRunner().invoke, cli.main, args)

    t1, dr1 = await run_entry()
    try:
        sock = tmp_path / "ccu.sock"
        assert dr1.daemons[ask_a].state[BUDGET].caps == 2 and dr1.daemons[ask_a].state[BUDGET].drive == 22.0
        assert [e for e in dr1.store.events(ask_a) if e.kind == "budget.configured"] == []
        assert all(rid != run_p for _, _, rid in starts)

        r_cfg = await run_cli(["lane", "lane-new", "--brief", "Synthetic limits"])
        assert r_cfg.exit_code == 0 and json.loads(r_cfg.output)["drive"] == "lane-new", r_cfg.output
        b_new = dr1.daemons["lane-new"].state.subjects.get(BUDGET)
        assert isinstance(b_new, spend.Budget) and b_new.scoped is True and spend.META not in dr1.daemons["lane-new"].state.subjects
        assert (b_new.meta, b_new.meta_base) == (0.0, None)
        assert (b_new.caps, b_new.job_caps, b_new.drive, b_new.long_run_hours, b_new.zone) == (5, 4, 18.0, 6.5, "America/Los_Angeles")
        assert b_new.ceilings == {"0": 90.0, "1": 45.0, "2": 24.0} and b_new.repo_caps == {"acme/cap-repo": {"agents": 4}}
        assert len([e for e in dr1.store.events("lane-new") if e.kind == "budget.configured"]) == 1

        # Meta authority is initialized only on lane-meta; invalid budget_config refuses with no partial drive creation.
        with contextlib.closing((meta_store := log.DriveLog(tmp_path / "meta.db")).db):
            m_dr = Drives(meta_store, {}, budget_config=dr1._budget_config)
            assert m_dr.answer({"kind": "lane.configured", "subject": spend.META, "data": {"channel": "Cm"}}).get("drive") == spend.META
            b_meta = m_dr.daemons[spend.META].state[BUDGET]
            assert (b_meta.meta, b_meta.meta_base, b_meta.scoped) == (0.2, 50.0, True)
            if (mt := m_dr.daemons[spend.META].timer) is not None:
                mt.cancel()
            bad_dr = Drives(meta_store, {}, budget_config={"ceilings": {}, "zone": "No/Such_Zone", "meta": 0.1})
            assert "refused" in bad_dr.answer({"kind": "lane.configured", "subject": "lane-broken", "data": {"channel": "Cb"}})
            assert "lane-broken" not in bad_dr.daemons and "lane-broken" not in meta_store.drives()

        assert "worker limit 5" in (await run_cli(["drive", "check", "lane-new", str(paths["six"])])).output
        assert "worker limit 4" in (await run_cli(["drive", "check", "lane-new", str(paths["plan4"])])).output
        assert "worker limit 4" in (await run_cli(["drive", "check", "lane-new", str(paths["repo"])])).output

        r_start = await run_cli(["drive", "start", "lane-new", str(paths["six"])])
        assert r_start.exit_code == 0, r_start.output
        new_ask = json.loads(r_start.output)["ask"]
        await wait_for(lambda: sum(1 for d, _ in follows if d == "lane-new") == 5)
        assert len([rid for d, role, rid in starts if (d, role) == ("lane-new", "builder")]) == 5
        assert len(hosts.queued(dr1.daemons["lane-new"].state)) == 2

        sp_new = await _unix_rpc(sock, {"drive": "lane-new", "kind": "spend", "subject": ""})
        sc_new = await _unix_rpc(sock, {"drive": "lane-new", "kind": "spend", "subject": new_ask})
        sc_a = await _unix_rpc(sock, {"drive": ask_a, "kind": "spend", "subject": ask_a})
        assert "meta" not in sp_new["ceilings"] and (sc_new["ceiling"], sc_new["dollars"]) == (18.0, 0.0)
        assert (sc_a["ceiling"], sc_a["dollars"]) == (15.0, 4.0)

        assert (await run_cli(["lane", "lane-local", "--brief", "Shared local"])).exit_code == 0
        assert (await run_cli(["drive", "start", "lane-local", str(paths["local"])])).exit_code == 0
        await wait_for(lambda: sum(1 for d, _ in follows if d == "lane-local") == 1)
        assert len([rid for d, role, rid in starts if (d, role) == ("lane-local", "find")]) == 1
        assert len([r for r in dr1.daemons["lane-local"].state.live(Run) if r.held is not None]) == 1
        assert all(rid != run_p for _, _, rid in starts)
    finally:
        t1.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t1

    (tmp_path / "config.toml").write_text('owner = "U1"\n\n[budget]\ncaps = 9\ndrive = 999.0\n')
    follows.clear()
    t2, dr2 = await run_entry()
    try:
        await wait_for(lambda: sum(1 for d, _ in follows if d == "lane-new") == 5)
        b_re = dr2.daemons["lane-new"].state[BUDGET]
        assert (b_re.caps, b_re.job_caps, b_re.drive, b_re.long_run_hours, b_re.zone, b_re.scoped) == (
            5, 4, 18.0, 6.5, "America/Los_Angeles", True
        )
        assert b_re.repo_caps == {"acme/cap-repo": {"agents": 4}}
        assert len([e for e in dr2.store.events("lane-new") if e.kind == "budget.configured"]) == 1
        assert [e for e in dr2.store.events(ask_a) if e.kind == "budget.configured"] == []
        assert dr2.daemons[ask_a].state[BUDGET].caps == 2 and dr2.daemons[ask_a].state[BUDGET].drive == 22.0
        assert len([rid for d, role, rid in starts if (d, role) == ("lane-new", "builder")]) == 5
        assert len(hosts.queued(dr2.daemons["lane-new"].state)) == 2

        active_new = sorted(r.id for r in dr2.daemons["lane-new"].state.live(Run) if r.held is None and r.role == "builder")
        dr2.daemons["lane-new"].submit("run.ended", active_new[0], {"outcome": "ok", "dollars": 5.0})
        await wait_for(lambda: sum(1 for d, role, _ in starts if (d, role) == ("lane-new", "builder")) == 6)
        assert len(hosts.queued(dr2.daemons["lane-new"].state)) == 1

        dr2.daemons["lane-new"].submit("run.ended", active_new[1], {"outcome": "ok", "dollars": 13.0})
        await asyncio.sleep(0.05)
        assert sum(1 for d, role, _ in starts if (d, role) == ("lane-new", "builder")) == 6
        last_held = [r for r in dr2.daemons["lane-new"].state.live(Run) if r.held is not None and r.role == "builder"]
        assert len(last_held) == 1 and last_held[0].wait == until(BUDGET)
        assert all(rid != run_p for _, _, rid in starts)
        assert [e.kind for e in dr2.store.events(ask_p) if e.kind in ("daemon.started", "budget.configured")] == []
    finally:
        t2.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t2

    # Actual served CLI path: archived lane-meta stays inert (refused without reactivation), while fresh lane-meta
    # on a clean store gets configured meta exactly once through cli.serve() + CLI and retains it across reopen.
    arch_home = tmp_path / "arch-meta"
    arch_home.mkdir()
    (arch_home / "config.toml").write_text(
        'owner = "U1"\n\n[budget]\ncaps = 5\ndrive = 18.0\nmeta = 0.2\nmeta_base = 50.0\nceilings = { 0 = 90.0, 1 = 45.0, 2 = 24.0 }\n'
    )
    with contextlib.closing((arch_st := log.DriveLog(arch_home / "log.db")).db):
        arch_st.persist("archive", State(), State().put(Lane(id=spend.META, wait=None, channel="Cm")), {}, full=True)
        arch_st.db.execute(log.DRIVE_META, ("archive", "inert", "true"))
    monkeypatch.setattr(cli, "HOME", arch_home)
    ta, dra = await run_entry()
    try:
        r_arch = await run_cli(["lane", spend.META, "--brief", "Meta drive"])
        assert r_arch.exit_code != 0 and dra.store.inert("archive") and spend.META not in dra.daemons
    finally:
        ta.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await ta

    clean_home = tmp_path / "clean-meta"
    clean_home.mkdir()
    (clean_home / "config.toml").write_text(
        'owner = "U1"\n\n[budget]\ncaps = 5\ndrive = 18.0\nmeta = 0.2\nmeta_base = 50.0\nceilings = { 0 = 90.0, 1 = 45.0, 2 = 24.0 }\n'
    )
    monkeypatch.setattr(cli, "HOME", clean_home)
    tm1, drm1 = await run_entry()
    try:
        r_m = await run_cli(["lane", spend.META, "--brief", "Meta drive"])
        assert r_m.exit_code == 0 and json.loads(r_m.output)["drive"] == spend.META, r_m.output
        bm1 = drm1.daemons[spend.META].state[BUDGET]
        assert (bm1.meta, bm1.meta_base, bm1.scoped) == (0.2, 50.0, True)
        assert len([e for e in drm1.store.events(spend.META) if e.kind == "budget.configured"]) == 1
    finally:
        tm1.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await tm1
    (clean_home / "config.toml").write_text('owner = "U1"\n\n[budget]\nmeta = 0.99\nmeta_base = 999.0\n')
    tm2, drm2 = await run_entry()
    try:
        bm2 = drm2.daemons[spend.META].state[BUDGET]
        assert (bm2.meta, bm2.meta_base, bm2.scoped) == (0.2, 50.0, True)
        assert len([e for e in drm2.store.events(spend.META) if e.kind == "budget.configured"]) == 1
    finally:
        tm2.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await tm2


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
        assert any("from spend_agg" in q for q in sql_log) and any("from spend_bucket" in q for q in sql_log), sql_log
        assert not any("$.dollars" in q for q in sql_log), sql_log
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
        assert not any("$.dollars" in q and "$.finished" not in q for q in sql_log), sql_log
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
            assert {"id", "title", "status"} <= set(row) <= {"id", "title", "status", "wait_reason"} and row["id"] == tid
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
            base="main", branch="feat/change-detail", staging="Verified on staging copy\nwith Authorization: Bearer stagsecret77", stored=("private/unrelated_path.db",), verdict="red", approval=app_full,
        )
        ap_full = Approval(
            id=app_full, wait=OWNER, ask=ask_a, lane="lane-a", change="acme/alpha#11",
            doc={"blocks": [{"kind": "change", "change": "acme/alpha#11"}, {"kind": "options", "options": [{"label": APPROVE}, {"label": "Hold"}], "recommended": "Hold", "reason": "ci/lint failed with X-CCU-Token: tokensecret99 — see {dec-valid|Baseline}"}]},
        )
        ch_norec = Change(id="acme/alpha#12", wait=OWNER, repo="acme/alpha", number=12, ask=ask_a, lane="lane-a", head=h2, read=h2, active=100.0, staging="", stored=("private/omit_path.db",), verdict="green", approval=app_norec)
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
                "staging": "Verified on staging copy with Authorization: Bearer …",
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
            b"stagsecret77",
            b"unrelated_path.db",
            b"omit_path.db",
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
        assert ap_f["checks"] == "red" and ap_f["actions"] == ["approve", "hold"] and ap_f["change_detail"] == expected_full
        assert ap_f["links"] == {
            "page-dec-valid": "/api/pages/page-dec-valid?drive=drive-a",
            "https://docs.example/spec": "https://docs.example/spec",
            "page-missing-404": None,
            "page-dec-wd": None,
            "page-dec-foreign": None,
            "dec-valid": "/api/pages/page-dec-valid?drive=drive-a",
        }

        c_n, _, raw_n = await http_get_full(port, url_norec)
        assert c_n == 200 and b"omit_path.db" not in raw_n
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
        # Slack PR card (slack-card.pr): inert adapter receives stored one-line staging when present, omits when absent, never leaks --stored paths.
        from cc_unichat import slack as _slack

        slack_cards: list[dict[str, Any]] = []

        async def _fake_slack(*args: str) -> Mapping[str, Any]:
            if args[:2] == ("card", "render"):
                slack_cards.append(json.loads(Path(args[args.index("--card") + 1]).read_text()))
                return {"blocks": [{"type": "header", "text": {"type": "plain_text", "text": "PR"}}]}
            return {"permalink": "https://slack.example/archives/C-a/p1"}

        sl_adapter = _slack.Slack(_fake_slack, tmp_path / "pics")
        p_full = Post(id="post-pr-full", wait=None, about=app_full, channel="C-a", doc=ap_full.doc, at=100.0)
        p_norec = Post(id="post-pr-norec", wait=None, about=app_norec, channel="C-a", doc={"blocks": [{"kind": "change", "change": "acme/alpha#12"}, {"kind": "options", "options": [{"label": APPROVE}, {"label": "Hold"}]}]}, at=100.0)
        st_sl = da.state.put(p_full, p_norec)
        await sl_adapter.draw(p_full, st_sl)
        await sl_adapter.draw(p_norec, st_sl)
        assert slack_cards[0]["prs"][0]["staging"] == "Verified on staging copy with Authorization: Bearer stagsecret77"
        assert "unrelated_path.db" not in json.dumps(slack_cards[0])
        assert "staging" not in slack_cards[1]["prs"][0] and "omit_path.db" not in json.dumps(slack_cards[1])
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


@pytest.mark.anyio
async def test_linked_page_shell_isolation_closing_tags_redaction_links_and_csp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from html.parser import HTMLParser

    async def noop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "effect.done", id, {}

    store = log.DriveLog(tmp_path / "log.db")
    drives = Drives(store, {"publish": noop, "react": noop}, now=lambda: 1_700_030_000.0)
    da, db = drives.open("drive:a"), drives.open("drive-b")
    ch = web.Web(drives, owner="owner@example.invalid")
    reply_ref: list[str | None] = [None]

    async def fake_run(*args: str) -> str | None:
        return reply_ref[0] if args[:2] == ("tailscale", "whois") else None

    monkeypatch.setattr(web, "run", fake_run)
    tailnet: asyncio.Server | None = None
    try:
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.asked", "lane-a", {"text": "Root ask A"})
        ask_a = f"ask-{da.state.seq}"
        da.submit("decide", ask_a, {"doc": {
            "title": "Adopt shell?",
            "blocks": [
                {"kind": "text", "text": "See {#/page/page-linked|Hash linked}, {#/page/page-foreign|Hash foreign}, {#/page/page-dec-withdrawn|Hash withdrawn}, {#/page/../bad|Bad hash}."},
                {"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]},
            ],
        }})
        dec_id = f"dec-{da.state.seq}"
        page_id = f"page-{dec_id}"

        shell_page = pages.Page(
            id=page_id,
            wait=None,
            about=dec_id,
            lane="lane-a",
            post="post-shell-secret",
            title="Shell </title><script>alert(1)</script> proof",
            at=101.0,
            head={
                "summary": "See {page-linked|Linked}, {#/page/page-linked|Hash linked}, {ruling-arch-1|Rule}, {page-dec-withdrawn|Withdrawn}, {#/page/page-dec-withdrawn|Hash withdrawn}, {page-foreign|Foreign}, {#/page/page-foreign|Hash foreign}, and Authorization: Bearer secretbearer999.",
                "glance": {"tone": "info", "status": "Ready", "changed": "Embedded shell", "next": "Verify CSP", "secret_key": "DROP_GLANCE_SECRET"},
                "internal": "DROP_HEAD_SECRET",
            },
            blocks=(
                {"kind": "text", "title": "Secrets", "text": "Signed https://s3.example.test/obj?a=1&X-Amz-Signature=deadbeef0123456789 and ghp_1234567890abcdef and ?token=topsecret123"},
                {"kind": "text", "title": "Closing tags", "text": "</script><script>window.__xss=1</script></ScRiPt><!-- comment -->\u2028\u2029"},
            ),
        )
        linked_a = pages.Page(id="page-linked", wait=None, about=ask_a, lane="lane-a", title="Linked appendix", at=102.0, blocks=({"kind": "text", "text": "Alpha scoped body."},))
        shared_a = pages.Page(id="page-shared", wait=None, about=ask_a, lane="lane-a", title="Shared A", at=103.0, blocks=({"kind": "text", "text": "Alpha shared body."},))
        wd_dec = Decision(id="dec-withdrawn", wait=None, ask=ask_a, lane="lane-a", doc=_choice_doc("Withdrawn?", [{"label": "Yes"}, {"label": "No"}]))
        wd_post = Post(id="post-wd", wait=None, about="dec-withdrawn", channel="C1", doc=wd_dec.doc, at=99.0, returned=("withdrawn",))
        wd_page = pages.Page(id="page-dec-withdrawn", wait=None, about="dec-withdrawn", lane="lane-a", post="post-wd", title="Withdrawn page", at=99.0, blocks=({"kind": "text", "text": "Must not serve."},))
        _persist_subjects(store, "drive:a", shell_page, linked_a, shared_a, wd_dec, wd_post, wd_page)
        da.state = store.load("drive:a")

        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("lane.asked", "lane-b", {"text": "Root ask B"})
        ask_b = f"ask-{db.state.seq}"
        foreign_p = pages.Page(id="page-foreign", wait=None, about=ask_b, lane="lane-b", title="Foreign page", at=100.0, blocks=({"kind": "text", "text": "Foreign secret body."},))
        shared_b = pages.Page(id="page-shared", wait=None, about=ask_b, lane="lane-b", title="Shared B", at=103.0, blocks=({"kind": "text", "text": "Beta shared body."},))
        store.db.execute("drop trigger if exists one_drive")
        try:
            _persist_subjects(store, "drive-b", foreign_p, shared_b)
        finally:
            store.db.executescript(log.DRIVE_SCHEMA)
        db.state = store.load("drive-b")

        arc_ruling = Ruling(id="ruling-arch-1", wait=None, words="Archived rule text.", scope="shell", source="ask-0", at=50.0)
        store.of("archive-r").persist(State(), State({arc_ruling.id: arc_ruling}, 2), {})
        store.db.execute("insert or replace into state values('archive-r', 'inert', '1')")
        store.db.execute("insert or replace into refs values('drive:a', ?, ?, ?)", (page_id, log.ARCHIVE_REF, "ruling-arch-1"))
        store.db.commit()

        [url] = await ch.listen(0)
        port = int(url.rsplit(":", 1)[1].rstrip("/"))
        tailnet = await asyncio.start_server(lambda r, w: ch.handle(r, w, False), "127.0.0.1", 0)
        tport = tailnet.sockets[0].getsockname()[1]

        sql_log: list[str] = []
        opened_drives: list[str] = []
        writer_calls: list[Any] = []
        assert ch._ro_store is not None and ch._loop is not None
        orig_of = ch._ro_store.of
        monkeypatch.setattr(ch._ro_store, "of", lambda did: (opened_drives.append(did), orig_of(did))[1])
        orig_on_writer = ch._on_writer
        monkeypatch.setattr(ch, "_on_writer", lambda coro: (writer_calls.append(coro), orig_on_writer(coro))[1])
        done_trace = threading.Event()
        ch._loop.call_soon_threadsafe(lambda: (ch._ro_store.db.set_trace_callback(sql_log.append), done_trace.set()))
        assert await asyncio.to_thread(done_trace.wait, 5.0)

        scoped_url = f"/api/pages/{page_id}?drive=drive%3Aa"
        c_json, _, raw_json = await http_get_full(port, f"{scoped_url}&format=json")
        assert c_json == 200
        json_doc = json.loads(raw_json)

        sql_log.clear()
        opened_drives.clear()
        writer_calls.clear()
        c_html, h_html, raw_html = await http_get_full(port, scoped_url)
        assert c_html == 200 and h_html["content-type"] == "text/html; charset=utf-8"
        assert h_html["cache-control"] == "no-store" and h_html["referrer-policy"] == "no-referrer" and h_html["x-content-type-options"] == "nosniff"
        assert writer_calls == [] and set(opened_drives) == {"drive:a"} and not any("from events" in q.lower() for q in sql_log)
        for q in (q for q in sql_log if q.lstrip().lower().startswith("select") and "from subjects" in q.lower()):
            assert not any("SCAN " in r[3] for r in store.db.execute(f"explain query plan {q}")), q

        html_text = raw_html.decode("utf-8")

        class _ShellInspect(HTMLParser):
            def __init__(self) -> None:
                super().__init__()
                self.scripts: list[tuple[dict[str, str | None], list[str]]] = []
                self.links: list[dict[str, str | None]] = []
                self.metas: list[dict[str, str | None]] = []
                self._in_script = False

            def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
                low, d = tag.lower(), {k.lower(): v for k, v in attrs}
                if low == "script":
                    self.scripts.append((d, []))
                    self._in_script = True
                elif low == "link":
                    self.links.append(d)
                elif low == "meta":
                    self.metas.append(d)

            def handle_endtag(self, tag: str) -> None:
                if tag.lower() == "script":
                    self._in_script = False

            def handle_data(self, data: str) -> None:
                if self._in_script and self.scripts:
                    self.scripts[-1][1].append(data)

        insp = _ShellInspect()
        insp.feed(html_text)
        insp.close()

        assert not any(m.get("name") == "ccu-token" for m in insp.metas)
        assert ch.token not in html_text and "{{token}}" not in html_text
        mod_scripts = [(a, "".join(b)) for a, b in insp.scripts if a.get("src")]
        data_scripts = [(a, "".join(b)) for a, b in insp.scripts if not a.get("src")]
        assert len(mod_scripts) == 1 and len(data_scripts) == 1
        mod_attrs, mod_body = mod_scripts[0]
        data_attrs, data_body = data_scripts[0]
        assert mod_attrs.get("src") == "/app.js" and not mod_body.strip() and mod_attrs.get("nonce")
        assert data_attrs.get("type") == "application/json" and data_attrs.get("id") == "ccu-page" and "nonce" not in data_attrs
        assert any(lnk.get("rel") == "stylesheet" and lnk.get("href") == "/styles.css" for lnk in insp.links)
        assert 'src="app.js"' not in html_text and 'href="styles.css"' not in html_text
        assert (await http_get_full(port, "/app.js"))[0] == 200 and (await http_get_full(port, "/styles.css"))[0] == 200

        csp = h_html["content-security-policy"]
        assert csp == (
            f"default-src 'none'; script-src 'nonce-{mod_attrs['nonce']}'; style-src 'self' 'unsafe-inline'; "
            "base-uri 'none'; form-action 'none'; frame-ancestors 'self'"
        )
        c_html2, h_html2, _ = await http_get_full(port, scoped_url)
        assert c_html2 == 200 and h_html2["content-security-policy"] != csp

        embedded = json.loads(data_body)
        assert embedded == json_doc
        assert embedded["live_decision_href"] == f"/#/drives/drive%3Aa/decisions/{dec_id}"
        assert embedded["links"] == {
            "page-linked": "/api/pages/page-linked?drive=drive%3Aa",
            "#/page/page-linked": "/api/pages/page-linked?drive=drive%3Aa",
            "ruling-arch-1": "/api/drives/drive%3Aa/citations/ruling-arch-1",
            "page-dec-withdrawn": None,
            "#/page/page-dec-withdrawn": None,
            "page-foreign": None,
            "#/page/page-foreign": None,
        }
        c_drv, _, b_drv = await http_get_full(port, "/api/drives/drive%3Aa")
        assert c_drv == 200
        dec_drv = json.loads(b_drv)["decisions"][0]
        assert dec_drv["page_url"] == f"/api/pages/{page_id}?drive=drive%3Aa"
        assert dec_drv["links"] == {
            "#/page/page-linked": "/api/pages/page-linked?drive=drive%3Aa",
            "#/page/page-foreign": None,
            "#/page/page-dec-withdrawn": None,
            "#/page/../bad": None,
        }
        # Duplicate page ID across drives: scoped requests serve owning drive; unscoped returns 404.
        c_sa, _, b_sa = await http_get_full(port, "/api/pages/page-shared?drive=drive%3Aa")
        c_sb, _, b_sb = await http_get_full(port, "/api/pages/page-shared?drive=drive-b")
        c_su, _, b_su = await http_get_full(port, "/api/pages/page-shared")
        assert c_sa == 200 and b"Alpha shared body." in b_sa and b"Beta shared body." not in b_sa
        assert c_sb == 200 and b"Beta shared body." in b_sb and b"Alpha shared body." not in b_sb
        assert c_su == 404 and b"ccu-page" not in b_su

        # Slack page links carry actual stored drive; unscoped JSON resolves unique stored drive only (never defaults/guesses/withdrawn).
        from cc_unichat import hosts as _hosts, slack as _slack

        tok_drv = _hosts.DRIVE.set("drive:a")
        try:
            assert _slack.resolved("page-linked", da.state).endswith("#/drives/drive%3Aa/pages/page-linked")
            assert pages.url("page-linked", "drive:a").endswith("#/drives/drive%3Aa/pages/page-linked")
        finally:
            _hosts.DRIVE.reset(tok_drv)
        c_ul, h_ul, b_ul = await http_get_full(port, "/api/pages/page-linked?format=json")
        assert c_ul == 200 and h_ul.get("x-ccu-drive") == "drive%3Aa" and json.loads(b_ul)["id"] == "page-linked"
        assert "live_decision_href" not in json.loads(b_ul)
        for bad_unscoped in (
            "/api/pages/page-shared?format=json",
            "/api/pages/page-dec-withdrawn?format=json",
            "/api/pages/page-missing-999?format=json",
        ):
            c_bu, _, b_bu = await http_get_full(port, bad_unscoped)
            assert c_bu == 404 and b"Must not serve" not in b_bu and b"shared body" not in b_bu
        for bad in ("topsecret123", "deadbeef0123456789", "secretbearer999", "ghp_1234567890abcdef", "DROP_GLANCE_SECRET", "DROP_HEAD_SECRET", "post-shell-secret", "Foreign secret body", "</script><script>", "</ScRiPt>", "<!-- comment -->"):
            assert bad not in html_text, bad
        assert "&lt;/title&gt;&lt;script&gt;alert(1)&lt;/script&gt;" in html_text

        c_cit, h_cit, _ = await http_get_full(port, "/api/drives/drive%3Aa/citations/ruling-arch-1")
        assert c_cit == 200 and h_cit["content-security-policy"] == web.PAGE_CSP

        for bad_url in (
            f"/api/pages/{page_id}?drive=drive-b",
            "/api/pages/page-foreign?drive=drive%3Aa",
            "/api/pages/page-dec-withdrawn?drive=drive%3Aa",
            "/api/pages/page-missing-999?drive=drive%3Aa",
        ):
            c_b, h_b, b_b = await http_get_full(port, bad_url)
            assert c_b == 404 and h_b["cache-control"] == "no-store" and b"ccu-page" not in b_b
        reply_ref[0] = json.dumps({"UserProfile": {"LoginName": "other@example.invalid"}})
        c_deny, h_deny, b_deny = await http_get_full(tport, scoped_url)
        assert c_deny == 403 and h_deny["cache-control"] == "no-store" and b"ccu-page" not in b_deny
        reply_ref[0] = json.dumps({"UserProfile": {"LoginName": "owner@example.invalid"}})
        assert (await http_get_full(tport, scoped_url))[0] == 200

        # Lane page stays read-only with no live_decision_href and no lane "Waiting on you" section.
        lane_pg = pages.Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Lane status", at=104.0, blocks=({"kind": "text", "text": "Lane overview."},))
        _persist_subjects(store, "drive:a", lane_pg)
        da.state = store.load("drive:a")
        c_lp, _, b_lp = await http_get_full(port, "/api/pages/page-lane-a?drive=drive%3Aa&format=json")
        assert c_lp == 200 and "live_decision_href" not in json.loads(b_lp) and b"Waiting on you" not in b_lp
        # Real command.page replacement (page event) and card replacement (decide --replaces) update standalone content while keeping live_decision_href; answering clears it.
        da.submit("page", dec_id, {"title": "Replaced page title", "blocks": [{"kind": "text", "text": "Replaced page body."}]})
        da.submit("decide", ask_a, {"replaces": dec_id, "doc": {"title": "Replaced choice?", "blocks": [{"kind": "options", "options": [{"label": "Go"}, {"label": "Stop"}]}]}})
        c_rp, _, b_rp = await http_get_full(port, f"/api/pages/{page_id}?format=json")
        rp_doc = json.loads(b_rp)
        assert c_rp == 200 and rp_doc["title"] == "Replaced choice?" and rp_doc["page_blocks"] == [{"kind": "text", "text": "Replaced page body."}]
        assert rp_doc["live_decision_href"] == f"/#/drives/drive%3Aa/decisions/{dec_id}"
        da.submit("decision.answered", dec_id, {"answer": "Go", "source": "web"})
        c_ans, _, b_ans = await http_get_full(port, f"{scoped_url}&format=json")
        assert c_ans == 200 and "live_decision_href" not in json.loads(b_ans)
    finally:
        if tailnet is not None:
            tailnet.close()
            await tailnet.wait_closed()
        await ch.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_terminal_cli_drive_resolution_steer_reads_writes_collisions_and_scripts(tmp_path: Path) -> None:
    """Parity for command.steer-lane-name and command.no-drive (895118 / 895226):
    From a terminal or script (no CCU_DRIVE/CCU_RUN/CCU_URL), resolve lane name or any id to its unique stored drive
    for reads and writes, refuse ambiguity printing matching drives, never guess unknown, list drives with no subject,
    and preserve explicit drive, scoped worker, shared operator, and raw RPC isolation rules."""
    import stat

    state_root = tmp_path / "xdg"
    home = state_root / "cc-unichat"
    home.mkdir(parents=True)
    db_path, sock = home / "log.db", home / "ccu.sock"
    fake_bin, cci_log = tmp_path / "bin", tmp_path / "cci_calls.jsonl"
    fake_bin.mkdir()
    fake_cci = fake_bin / "cci"
    fake_cci.write_text(
        f"#!{sys.executable}\nimport json, pathlib, sys\n"
        f"with pathlib.Path({str(cci_log)!r}).open('a') as f:\n"
        f"    f.write(json.dumps(sys.argv[1:]) + '\\n')\n"
    )
    fake_cci.chmod(fake_cci.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

    now = time.time()
    start, end = spend.bounds(now, "UTC")
    plan = spend.Budget(
        id=BUDGET, wait=Wait(deadline=end), ceilings={"0": 5000.0, "1": 3000.0, "2": 3500.0},
        meta=0.0, zone="UTC", drive=1000.0, scoped=True,
    )
    shared_ruling = Ruling(id="ruling-shared", wait=None, scope="ops", words="shared rule", source="ask-10", at=start + 1.0)
    store = log.DriveLog(db_path)
    for dr, lane, ask, task, run_open, run_done, mail, op, usd, tok in (
        ("drive-a", "lane-a", "ask-10", "task-10", "run-10", "run-11", "ccu-ask-10", "op-a", 12.0, "alpha-tok"),
        ("drive-b", "lane-b", "ask-20", "task-20", "run-20", "run-21", "ccu", "operator", 34.0, "beta-tok"),
    ):
        sl = store.of(dr)
        st = State().put(
            plan,
            shared_ruling,
            Lane(id=lane, wait=OWNER, channel=f"C-{dr}"),
            Ask(id=ask, wait=OWNER, words=f"Drive {dr}", source=ask, lane=lane, mail=mail, operator=op),
            Task(id=task, wait=until(run_open), ask=ask, lane=lane, brief=f"Work {dr}", role="find", needs={"node": "work"}),
            Run(id=run_open, wait=Wait(deadline=end), role="find", host="local", about=task, lane=lane, started=start + 1.0, dollars=usd),
            Run(id=run_done, wait=None, role="implement", about=task, lane=lane, started=start + 1.0, finished=start + 2.0, outcome="ok"),
        )
        with store.db:
            sl.persist(State(), st, {}, full=True)
        sl.append(st, start + 3.0, "ruling", lane, {"words": tok, "source": ask})
    st_arch = State().put(
        Lane(id="lane-arch", wait=None, channel="C-arch", stopped="done"),
        Ask(id="ask-arch", wait=None, words="Archived", source="ask-arch", lane="lane-arch", stopped="done"),
        Task(id="old-task-9", wait=None, ask="ask-arch", lane="lane-arch", brief="old", outcome="stopped"),
    )
    with store.db:
        store.persist("archive", State(), st_arch, {}, full=True)
        store.db.execute(log.DRIVE_META, ("archive", "inert", "true"))

    noop = lambda *_a, **_k: asyncio.sleep(0)
    execs = dict.fromkeys(("run.start", "run.stop", "run.follow", "run.steer", "publish", "title", "judge", "react", "cci.follow", "cci.reads", "subscribe", "operator.tell"), noop)
    drives = Drives(store, execs)
    drives.started()
    sock_srv = await drives.listen(sock)

    base_env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {
        "XDG_STATE_HOME": str(state_root),
        "PATH": f"{fake_bin}:{os.environ.get('PATH', '')}",
    }
    thin_guard = "import sys, ccu; ccu.main(); sys.exit(any(m.startswith('cc_unichat') for m in sys.modules))"
    runners = (("thin", [sys.executable, "-c", thin_guard]), ("cli", [sys.executable, "-m", "cc_unichat"]))

    async def run_sub(cmd: list[str], extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        return await asyncio.to_thread(
            subprocess.run, cmd, env=base_env | (extra_env or {}), capture_output=True, text=True, timeout=15.0
        )

    def cci_posts() -> list[list[str]]:
        return [json.loads(line) for line in cci_log.read_text().splitlines() if line] if cci_log.exists() else []

    try:
        # 1. Reads from terminal without CCU_DRIVE/CCU_RUN (both thin ccu:main and full cli).
        for label, prefix in runners:
            for subj, want_id in (("lane-a", "lane-a"), ("ask-10", "ask-10"), ("task-10", "task-10"), ("run-10", "run-10"), ("old-task-9", "old-task-9")):
                res = await run_sub([*prefix, "show", subj])
                assert res.returncode == 0 and json.loads(res.stdout)["id"] == want_id, (label, subj, res.stderr)
            r_list = await run_sub([*prefix, "show", "lane-a", "--list"])
            assert r_list.returncode == 0 and "ask-10" in json.loads(r_list.stdout) and "ask-20" not in json.loads(r_list.stdout)
            r_drv = await run_sub([*prefix, "show", "drive-a"])
            assert r_drv.returncode == 0 and "1 running" in r_drv.stdout
            r_drv_all = await run_sub([*prefix, "show", "drive-a", "--all"])
            assert r_drv_all.returncode == 0 and "lane-a" in r_drv_all.stdout and "lane-b" not in r_drv_all.stdout
            r_log = await run_sub([*prefix, "log", "lane-a"])
            assert r_log.returncode == 0 and "alpha-tok" in r_log.stdout and "beta-tok" not in r_log.stdout
            r_log_dr = await run_sub([*prefix, "log", "--drive", "lane-b", "--text", "beta-tok"])
            assert r_log_dr.returncode == 0 and "beta-tok" in r_log_dr.stdout and "alpha-tok" not in r_log_dr.stdout
            r_sp_ask = await run_sub([*prefix, "spend", "ask-10"])
            assert r_sp_ask.returncode == 0 and "$12.00" in r_sp_ask.stdout
            r_sp_ln = await run_sub([*prefix, "spend", "lane-a"])
            assert r_sp_ln.returncode == 0 and "$12.00" in r_sp_ln.stdout
            r_sp_dr = await run_sub([*prefix, "spend", "drive-b"])
            assert r_sp_dr.returncode == 0 and "$34.00" in r_sp_dr.stdout

            # 2. No subject at all lists drives (show exits 0; log/spend refuse with drives list).
            for argv in (("show",), ("show", "--all")):
                r_no = await run_sub([*prefix, *argv])
                assert r_no.returncode == 0, (label, argv, r_no.stderr)
                assert all(x in r_no.stdout for x in ("drive-a", "lane-a", "drive-b", "lane-b", "archive"))
            r_nolist = await run_sub([*prefix, "show", "--list"])
            assert r_nolist.returncode == 0 and {"drive-a", "drive-b", "archive"} <= set(json.loads(r_nolist.stdout))
            r_nojson = await run_sub([*prefix, "show", "--json"])
            assert r_nojson.returncode == 0 and {r["drive"] for r in json.loads(r_nojson.stdout)["drives"]} == {"archive", "drive-a", "drive-b"}
            for argv in (("log",), ("spend",)):
                r_req = await run_sub([*prefix, *argv])
                out_req = r_req.stderr + r_req.stdout
                assert r_req.returncode != 0 and "drive id is required" in out_req and "drive-a" in out_req and "drive-b" in out_req

            # 3. Collisions refuse with matching drives; unknown never guesses.
            for argv in (("show", "ruling-shared"), ("show", "budget"), ("log", "ruling-shared"), ("spend", "ruling-shared")):
                r_amb = await run_sub([*prefix, *argv])
                out_amb = r_amb.stderr + r_amb.stdout
                assert r_amb.returncode != 0 and "ambiguous" in out_amb and "drive-a" in out_amb and "drive-b" in out_amb
            for argv in (("show", "ghost-id"), ("log", "ghost-id"), ("spend", "ghost-id")):
                r_unk = await run_sub([*prefix, *argv])
                assert r_unk.returncode != 0 and "unknown subject ghost-id" in (r_unk.stderr + r_unk.stdout)

        # 4. Explicit drive, scoped worker, closed run, and raw RPC rules preserved.
        r_exp = await run_sub([sys.executable, "-c", thin_guard, "show", "ask-10"], {"CCU_DRIVE": "drive-b"})
        assert r_exp.returncode == 0 and json.loads(r_exp.stdout) == {"unknown": "ask-10"}
        r_exp_steer = await run_sub([sys.executable, "-m", "cc_unichat", "steer", "lane-a", "no cross"], {"CCU_DRIVE": "drive-b"})
        assert r_exp_steer.returncode != 0 and "works in no drive" in (r_exp_steer.stderr + r_exp_steer.stdout)
        r_wk_read = await run_sub([sys.executable, "-c", thin_guard, "show", "ask-20"], {"CCU_RUN": "run-10"})
        assert r_wk_read.returncode == 0 and json.loads(r_wk_read.stdout) == {"unknown": "ask-20"}
        r_wk_write = await run_sub([sys.executable, "-m", "cc_unichat", "stop", "task-20", "no"], {"CCU_RUN": "run-10"})
        assert r_wk_write.returncode != 0
        r_closed = await run_sub([sys.executable, "-c", thin_guard, "show", "ask-10"], {"CCU_RUN": "run-11"})
        assert r_closed.returncode != 0 and "closed" in (r_closed.stderr + r_closed.stdout)
        assert drives.answer({"kind": "show", "subject": "ask-10"}) == {"refused": "drive id is required"}
        assert ccu.local_read({"kind": "show", "subject": "ask-10", "data": {}}, home)[1] == "drive id is required"
        assert cci_posts() == []

        # 5. Terminal writes without CCU_DRIVE: steer (private + shared operator), title, pause/resume, operator, stop, fresh lane, inert refusal.
        r_st_a = await run_sub([sys.executable, "-m", "cc_unichat", "steer", "lane-a", "Check PR #12", "--brief", "v2 brief", "--ledger", "Op note"])
        assert r_st_a.returncode == 0, r_st_a.stderr + r_st_a.stdout
        assert drives.daemons["drive-a"].state["lane-a"].brief == "v2 brief"
        r_st_b = await run_sub([sys.executable, "-m", "cc_unichat", "steer", "lane-b", "Shared op ping"])
        assert r_st_b.returncode == 0, r_st_b.stderr + r_st_b.stdout
        assert cci_posts() == [
            ["post", "--drive", "ccu-ask-10", "--lane", "op-a", "--kind", "note", "--to", "lane-a@ccu-ask-10", "Check PR #12"],
            ["post", "--drive", "ccu", "--lane", "operator", "--kind", "note", "--to", "lane-b@ccu", "Shared op ping"],
        ]
        r_title = await run_sub([sys.executable, "-m", "cc_unichat", "title", "ask-10", "Alpha renamed"])
        assert r_title.returncode == 0 and drives.daemons["drive-a"].state["ask-10"].title == "Alpha renamed"
        r_op = await run_sub([sys.executable, "-m", "cc_unichat", "drive", "operator", "lane-a", "--session", "sess-a"])
        assert r_op.returncode == 0 and drives.daemons["drive-a"].state["ask-10"].operator_session == "sess-a"
        r_pause = await run_sub([sys.executable, "-m", "cc_unichat", "drive", "pause", "lane-a", "break"])
        assert r_pause.returncode == 0 and store.paused("drive-a")
        r_res = await run_sub([sys.executable, "-m", "cc_unichat", "drive", "resume", "ask-10"])
        assert r_res.returncode == 0 and not store.paused("drive-a")
        r_stop = await run_sub([sys.executable, "-m", "cc_unichat", "stop", "task-10", "done from terminal"])
        assert r_stop.returncode == 0 and not drives.daemons["drive-a"].state["task-10"].open
        r_new = await run_sub([sys.executable, "-m", "cc_unichat", "lane", "lane-fresh", "--brief", "brand new"])
        assert r_new.returncode == 0 and json.loads(r_new.stdout)["drive"] == "lane-fresh"
        r_inert = await run_sub([sys.executable, "-m", "cc_unichat", "stop", "old-task-9", "nope"])
        assert r_inert.returncode != 0 and "inert" in (r_inert.stderr + r_inert.stdout)
        r_prob = await run_sub([sys.executable, "-m", "cc_unichat", "problem", "missing drive"])
        out_prob = r_prob.stderr + r_prob.stdout
        assert r_prob.returncode != 0 and "drive id is required" in out_prob and "drive-a" in out_prob and "drive-b" in out_prob
        r_unk_w = await run_sub([sys.executable, "-m", "cc_unichat", "steer", "ghost-lane", "nope"])
        assert r_unk_w.returncode != 0 and "unknown subject ghost-lane" in (r_unk_w.stderr + r_unk_w.stdout)

        # 6. Write/steer collision on duplicate lane name refuses and prints both matching drives (zero side effects).
        store.db.execute("drop trigger if exists one_drive")
        raw_ln = store.db.execute("select data from subjects where drive = 'drive-a' and id = 'lane-a'").fetchone()[0]
        dup_ln = json.dumps(json.loads(raw_ln) | {"id": "lane-dup"})
        store.db.execute("insert into subjects values('drive-a', 'lane-dup', 'Lane', ?)", (dup_ln,))
        store.db.execute("insert into subjects values('drive-b', 'lane-dup', 'Lane', ?)", (dup_ln,))
        store.db.executescript(log.DRIVE_SCHEMA)
        before_posts = len(cci_posts())
        for argv in (("steer", "lane-dup", "collide"), ("lane", "lane-dup", "--brief", "no")):
            r_col = await run_sub([sys.executable, "-m", "cc_unichat", *argv])
            out_col = r_col.stderr + r_col.stdout
            assert r_col.returncode != 0 and "ambiguous" in out_col and "drive-a" in out_col and "drive-b" in out_col
        assert len(cci_posts()) == before_posts

        # 7. Non-interactive shell script (piped, no TTY, no CCU_DRIVE/CCU_RUN) works via ccu:main entry point.
        script = (
            f'CCU="{sys.executable} -c \\"import ccu; ccu.main()\\""\n'
            f'eval "$CCU show" | grep -q "drive-a"\n'
            f'eval "$CCU show ask-20" | grep -q "ask-20"\n'
            f'eval "$CCU steer lane-a \\"from script\\""\n'
            f'eval "$CCU title ask-20 \\"Script title\\""\n'
        )
        r_sh = await run_sub(["sh", "-c", script])
        assert r_sh.returncode == 0, r_sh.stderr + r_sh.stdout
        assert drives.daemons["drive-b"].state["ask-20"].title == "Script title"
        assert cci_posts()[-1][-1] == "from script"
    finally:
        sock_srv.close()
        await sock_srv.wait_closed()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for t in list(d.running):
                t.cancel()
        store.db.close()

@pytest.mark.anyio
async def test_early_thread_replies_before_judge_placement_survive_delay_restart_and_redelivery(tmp_path: Path) -> None:
    """Real intake over transport.sock proves early thread replies arriving before judge placement
    survive placement delay, restart, and redelivery in exact order once, while foreign/unowned stay silent."""
    at = 1_700_050_000.0
    drives_db = tmp_path / "drives.db"
    st0 = log.DriveLog(drives_db)
    for dr, ln, ch, words in (
        ("ask-10", "lane-a", "C1", "Alpha"),
        ("ask-20", "lane-b", "C2", "Beta"),
        ("ask-30", "lane-c", "C3", "Gamma"),
    ):
        s = State().put(
            Lane(id=ln, wait=OWNER, channel=ch),
            Ask(id=dr, wait=OWNER, words=words, source=dr, lane=ln),
        )
        st0.persist(dr, State(), s, {}, full=True)
    st0.pause("ask-30")
    st0.db.close()

    root_ts = "1700000000.000100"
    p_root_ts = "1700000000.000600"
    slack_frames: list[dict[str, Any]] = [
        {
            "id": "f-root",
            "kind": "message",
            "user": "U1",
            "channel": "C1",
            "link": "https://acme.slack.com/archives/C1/p1700000000000100",
            "text": "root ask",
        },
        {
            "id": "f-reply1",
            "kind": "message",
            "user": "U1",
            "channel": "C1",
            "thread_ts": root_ts,
            "link": f"https://acme.slack.com/archives/C1/p1700000000000200?thread_ts={root_ts}",
            "text": "first early reply",
        },
        {
            "id": "f-reply2",
            "kind": "message",
            "user": "U1",
            "channel": "C1",
            "thread_ts": root_ts,
            "link": f"https://acme.slack.com/archives/C1/p1700000000000300?thread_ts={root_ts}",
            "text": "second early reply",
        },
        {
            "id": "f-foreign",
            "kind": "message",
            "user": "U1",
            "channel": "C1",
            "thread_ts": "1700000000.009999",
            "link": "https://acme.slack.com/archives/C1/p1700000000000400?thread_ts=1700000000.009999",
            "text": "foreign thread reply",
        },
        {
            "id": "f-unowned",
            "kind": "message",
            "user": "U1",
            "channel": "C999",
            "thread_ts": "1700000000.008888",
            "link": "https://acme.slack.com/archives/C999/p1700000000000500?thread_ts=1700000000.008888",
            "text": "unowned channel reply",
        },
        {
            "id": "f-paused-root",
            "kind": "message",
            "user": "U1",
            "channel": "C3",
            "link": "https://acme.slack.com/archives/C3/p1700000000000600",
            "text": "paused root",
        },
        {
            "id": "f-paused-reply",
            "kind": "message",
            "user": "U1",
            "channel": "C3",
            "thread_ts": p_root_ts,
            "link": f"https://acme.slack.com/archives/C3/p1700000000000700?thread_ts={p_root_ts}",
            "text": "paused early reply",
        },
    ]
    acked_by_conn: list[list[str]] = []
    drop_conn = asyncio.Event()

    async def slack_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        my_acks: list[str] = []
        acked_by_conn.append(my_acks)
        try:
            if not await reader.readline():
                return
            writer.write(b'{"ok":true}\n')
            await writer.drain()
            for fr in slack_frames:
                writer.write((json.dumps(fr) + "\n").encode())
                await writer.drain()
            while True:
                read_t = asyncio.create_task(reader.readline())
                drop_t = asyncio.create_task(drop_conn.wait())
                done, pending = await asyncio.wait({read_t, drop_t}, return_when=asyncio.FIRST_COMPLETED)
                for p in pending:
                    p.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                if drop_t in done:
                    drop_conn.clear()
                    break
                raw_ack = read_t.result()
                if not raw_ack:
                    break
                my_acks.append(json.loads(raw_ack)["ack"])
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    sock_path = tmp_path / "transport.sock"
    slack_srv = await asyncio.start_unix_server(slack_handler, sock_path)

    async def wait_for(pred: Any, limit: float = 10.0) -> None:
        deadline = asyncio.get_running_loop().time() + limit
        while not pred():
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.02)

    async def close_drives(dr: Drives, st_db: log.DriveLog) -> None:
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        tasks = [*(t for d in dr.daemons.values() for t in list(d.running)), *list(dr.tasks)]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        st_db.db.close()

    async def noop(*_: Any) -> None:
        return None

    try:
        # Phase 1: Judge placement is delayed; root + 2 early replies arrive before placement finishes.
        judge_calls_1: list[dict[str, Any]] = []
        starts_1: list[dict[str, Any]] = []
        reacts_1: list[dict[str, Any]] = []
        fault_tells: list[dict[str, Any]] = []
        hold_judge = asyncio.Event()

        async def delayed_judge(_oid: str, effect: Effect, _state: State) -> Any:
            judge_calls_1.append(dict(effect.data))
            await hold_judge.wait()
            return None

        async def rec_start(_oid: str, effect: Effect, _state: State) -> None:
            starts_1.append(dict(effect.data))

        async def rec_react(_oid: str, effect: Effect, _state: State) -> None:
            reacts_1.append(dict(effect.data))

        async def rec_tell(_oid: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
            fault_tells.append(dict(effect.data))
            return "operator.told", effect.data["about"], {}

        st1 = log.DriveLog(drives_db)
        execs1: dict[str, Any] = {
            "judge": delayed_judge,
            "run.start": rec_start,
            "react": rec_react,
            "operator.tell": rec_tell,
            "hear": noop,
            "title": noop,
            "status": noop,
            "publish": noop,
        }
        dr1 = Drives(st1, execs1, now=lambda: at + 10.0, fault_mailbox="")
        execs1["subscribe"] = intake.subscriber(dr1, "U1", sock_path)
        try:
            dr1.started()
            dr1.daemons["ask-10"].submit("transport.start", intake.TRANSPORT, {})
            dr1.resume()
            await wait_for(lambda: len(acked_by_conn) == 1 and len(acked_by_conn[0]) >= 6 and len(judge_calls_1) == 1)
            assert set(acked_by_conn[0]) == {"f-root", "f-reply1", "f-reply2", "f-foreign", "f-paused-root", "f-paused-reply"}
            assert "f-unowned" not in acked_by_conn[0]
            st_a1 = dr1.daemons["ask-10"].state
            by_words_1 = {a.words: a for a in st_a1.of(Ask)}
            assert {"root ask", "first early reply", "second early reply"} <= set(by_words_1)
            assert "foreign thread reply" not in by_words_1 and "unowned channel reply" not in by_words_1
            root_ask = by_words_1["root ask"]
            r1_ask, r2_ask = by_words_1["first early reply"], by_words_1["second early reply"]
            assert root_ask.lane is None and r1_ask.lane is None and r2_ask.lane is None
            assert (r1_ask.about, r2_ask.about) == (root_ask.id, root_ask.id)
            assert [c["about"] for c in judge_calls_1] == [root_ask.id]
            assert starts_1 == [] and fault_tells == []
            assert "heard:f-foreign" in st_a1.subjects
            assert all("p1700000000000400" not in r["ref"] for r in reacts_1)
            assert st1.db.execute("select frame, sent from unclaimed").fetchall() == [("f-unowned", 0)]
            assert [a.words for a in dr1.daemons["ask-20"].state.of(Ask)] == ["Beta"]
            assert [a.words for a in dr1.daemons["ask-30"].state.of(Ask)] == ["Gamma"]
            assert st1.db.execute("select count(*) from inbox where drive = 'ask-30'").fetchone()[0] == 2
        finally:
            await close_drives(dr1, st1)

        # Phase 2: Restart mid-placement, redeliver all frames, then complete judge placement + redeliver again + resume paused.
        release_a = asyncio.Event()
        release_c = asyncio.Event()
        judge_calls_2: list[dict[str, Any]] = []
        starts_2: list[dict[str, Any]] = []

        async def gated_judge(_oid: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
            judge_calls_2.append(dict(effect.data))
            ch = effect.data.get("channel")
            if ch == "C1":
                await release_a.wait()
                return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "channel": "C1"}
            await release_c.wait()
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-c", "channel": "C3"}

        async def rec_start_2(_oid: str, effect: Effect, _state: State) -> None:
            starts_2.append(dict(effect.data))

        st2 = log.DriveLog(drives_db)
        execs2: dict[str, Any] = {
            "judge": gated_judge,
            "run.start": rec_start_2,
            "operator.tell": rec_tell,
            "hear": noop,
            "title": noop,
            "react": noop,
            "status": noop,
            "publish": noop,
        }
        phase2_t0 = time.monotonic()
        dr2 = Drives(st2, execs2, now=lambda: at + 20.0 + (time.monotonic() - phase2_t0), fault_mailbox="")
        execs2["subscribe"] = intake.subscriber(dr2, "U1", sock_path)
        try:
            dr2.started()
            dr2.resume()
            await wait_for(lambda: len(acked_by_conn) == 2 and len(acked_by_conn[1]) >= 6 and len(judge_calls_2) >= 1)
            # Redelivery before placement added zero duplicate asks or runs.
            assert [a.words for a in dr2.daemons["ask-10"].state.of(Ask)].count("root ask") == 1
            assert [a.words for a in dr2.daemons["ask-10"].state.of(Ask)].count("first early reply") == 1
            assert [a.words for a in dr2.daemons["ask-10"].state.of(Ask)].count("second early reply") == 1
            assert starts_2 == []

            # Complete judge placement for ask-10 -> original + 2 replies placed & delivered ONCE in exact order in ONE run.
            release_a.set()
            await wait_for(lambda: len(starts_2) == 1)
            st_a2 = dr2.daemons["ask-10"].state
            by_words_2 = {a.words: a for a in st_a2.of(Ask)}
            r_id, e1_id, e2_id = by_words_2["root ask"].id, by_words_2["first early reply"].id, by_words_2["second early reply"].id
            want_seqs = [reduce.seq(r_id), reduce.seq(e1_id), reduce.seq(e2_id)]
            assert want_seqs == sorted(want_seqs)
            assert (by_words_2["root ask"].lane, by_words_2["first early reply"].lane, by_words_2["second early reply"].lane) == (
                "lane-a",
                "lane-a",
                "lane-a",
            )
            assert by_words_2["first early reply"].about is None and by_words_2["second early reply"].about is None
            assert starts_2[0]["lane"] == "lane-a" and starts_2[0]["role"] == "owner" and starts_2[0]["events"] == want_seqs
            owner_run = st_a2[starts_2[0]["run"]]
            assert owner_run.asks == frozenset({r_id, e1_id, e2_id})
            tok_lp = run.LOG_PATH.set(drives_db)
            try:
                loaded = run.load_events(st_a2, starts_2[0]["events"], drive="ask-10")
            finally:
                run.LOG_PATH.reset(tok_lp)
            assert [ev["data"]["text"] for ev in loaded] == ["root ask", "first early reply", "second early reply"]

            # Force disconnect + full redelivery AFTER placement -> still once, zero extra starts, zero cross-drive leak.
            drop_conn.set()
            await wait_for(lambda: len(acked_by_conn) >= 3 and len(acked_by_conn[2]) >= 6)
            assert len(starts_2) == 1
            assert [a.words for a in dr2.daemons["ask-10"].state.of(Ask)].count("first early reply") == 1
            assert [a.words for a in dr2.daemons["ask-10"].state.of(Ask)].count("second early reply") == 1
            assert "foreign thread reply" not in [a.words for a in dr2.daemons["ask-10"].state.of(Ask)]
            assert [a.words for a in dr2.daemons["ask-20"].state.of(Ask)] == ["Beta"]
            assert st2.db.execute("select frame, sent from unclaimed").fetchall() == [("f-unowned", 0)]
            assert fault_tells == []

            # Resume paused drive ask-30 -> queued root + early reply drain in order once into one run on lane-c.
            assert "seq" in dr2.answer({"drive": "ask-30", "kind": "drive.resumed", "subject": "ask-30", "data": {}})
            await wait_for(lambda: any(c.get("channel") == "C3" for c in judge_calls_2) and len(list(dr2.daemons["ask-30"].state.of(Ask))) == 3)
            release_c.set()
            await wait_for(lambda: len(starts_2) == 2)
            st_c2 = dr2.daemons["ask-30"].state
            by_c = {a.words: a for a in st_c2.of(Ask)}
            want_c = [reduce.seq(by_c["paused root"].id), reduce.seq(by_c["paused early reply"].id)]
            assert starts_2[1]["lane"] == "lane-c" and starts_2[1]["events"] == want_c
            assert st_c2[starts_2[1]["run"]].asks == frozenset({by_c["paused root"].id, by_c["paused early reply"].id})
        finally:
            await close_drives(dr2, st2)
    finally:
        drop_conn.set()
        slack_srv.close()
        await slack_srv.wait_closed()

