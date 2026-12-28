from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import log, meta, pages, web
from cc_unichat.changes import Approval, Change
from cc_unichat.daemon import Daemon, Drives, PhysicalSlots
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Hold, Lane, Run, State, Task, Wait, until
from cc_unichat.spend import BUDGET, DEFAULT, Raise, Spent, scoped
from tests.cases import QUESTION, YES_NO
from tests.test_reduce import Story
from tests.test_web import frames


async def http_get(port: int, path: str, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        hdr = "".join(f"{k}: {v}\r\n" for k, v in (headers or {}).items())
        writer.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{hdr}\r\n".encode())
        await writer.drain()
        raw = await reader.read()
        head, _, body = raw.partition(b"\r\n\r\n")
        return int(head.split(b" ", 2)[1]), body
    finally:
        writer.close()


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
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    stream_writer: asyncio.StreamWriter | None = None
    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        cfg = DEFAULT | {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}, "drive": 1.0, "zone": "America/New_York"}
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
        if channel.timer is not None:
            channel.timer.cancel()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        server.close()
        store.db.close()


@pytest.mark.anyio
async def test_saved_state_import_backfills_drive_mail_and_delivers_legacy_pending_operator_mail(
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
    store = log.DriveLog(tmp_path / "drives.db")
    d: Daemon | None = None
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
        # Legacy pending mail lacking mail/operator routes to the drive's namespace without crashing.
        out = await meta.tell("99.0", legacy.pending()[0][1], base)
        assert out == ("operator.told", "run-1", {})
        assert seen.read_text().splitlines()[0] == (
            "post --drive ccu-ask-1 --lane lane-a --kind report --id ccu-99.0 --to operator@ccu-ask-1 --path -"
        )

        async def noop(_id: str, _effect: Effect, _state: State) -> None:
            return None

        d = Daemon(legacy, {"title": noop, "operator.tell": noop}, now=lambda: 10.0)
        d.started()
        assert (d.state["ask-1"].mail, d.state["ask-1"].operator) == ("ccu-ask-1", "operator")
        assert isinstance(d.state.subjects.get("spent-ask-1"), Spent) and d.state["spent-ask-1"].dollars == 2.5

        legacy2 = Log(tmp_path / "legacy2.db")
        try:
            legacy2.db.execute("begin immediate")
            with legacy2.db:
                legacy2.persist(State(), base, {}, full=True)
                legacy2.db.execute(
                    "insert into outbox values(?,?,?)",
                    ("1.0", "operator.tell", json.dumps({"about": "run-1", "lane": "lane-a", "text": "queued"})),
                )
            assert log.carry(legacy2, store) == ["ask-1"]
            loaded = store.load("ask-1")
            assert (loaded["ask-1"].mail, loaded["ask-1"].operator) == ("ccu-ask-1", "operator")
            [(_, pending)] = store.pending("ask-1")
            assert pending.data["mail"] == "ccu-ask-1" and pending.data["operator"] == "operator@ccu-ask-1"
        finally:
            legacy2.db.close()
    finally:
        if d is not None:
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        legacy.db.close()
        store.db.close()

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


async def http_post(
    port: int, path: str, body: Any, token: str | None, *, origin: str | None = None
) -> tuple[int, bytes]:
    raw = body if isinstance(body, bytes) else json.dumps(body).encode()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        orig = f"http://127.0.0.1:{port}" if origin is None else origin
        hdr = f"Host: 127.0.0.1:{port}\r\n" + (f"Origin: {orig}\r\n" if orig else "") + (f"X-CCU-Token: {token}\r\n" if token else "")
        writer.write(f"POST {path} HTTP/1.1\r\n{hdr}Content-Length: {len(raw)}\r\n\r\n".encode() + raw)
        await writer.drain()
        head, _, resp = (await reader.read()).partition(b"\r\n\r\n")
        return int(head.split(b" ", 2)[1]), resp
    finally:
        writer.close()


@pytest.mark.anyio
async def test_question_receipt_correlates_across_restart_dedups_retries_and_blocks_wrong_drive(tmp_path: Path) -> None:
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

    inert = ("run.follow", "run.check", "run.stop", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell")
    executors = {"run.start": start_run, "publish": publish, "deliver_answer": deliver, **{k: noop for k in inert}}

    async def boot() -> tuple[log.DriveLog, Drives, web.Web, asyncio.Server, int]:
        st = log.DriveLog(db_path)
        dr = Drives(st, executors, now=lambda: clock[0], slots=PhysicalSlots(local=4, boxes=4))
        ch = web.Web(dr)
        srv = await asyncio.start_server(lambda r, w: ch.handle(r, w, True), "127.0.0.1", 0)
        return st, dr, ch, srv, srv.sockets[0].getsockname()[1]

    async def shutdown(st: log.DriveLog, dr: Drives, ch: web.Web, srv: asyncio.Server) -> None:
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        if ch.timer is not None:
            ch.timer.cancel()
        srv.close()
        st.db.close()

    st, dr, ch, srv, _ = await boot()
    try:
        da, db = dr.open("drive-a"), dr.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("drive.started", "lane-b", {"drive": {"deliverable": "Beta", "items": [{"id": "w1", "worker": "builder", "brief": "b1"}]}})
        da_ask = next(a.id for a in da.state.live(Ask) if a.mail)
        da_task = next(t.id for t in da.state.live(Task) if t.ask == da_ask)
        run_a = next(r.id for r in da.state.live(Run) if r.about == da_task)

        assert dr.answer({"drive": "drive-a", "kind": "decide", "subject": "lane-a", "data": {"run": run_a, "request_id": "req-orig-1", "doc": YES_NO}}, local=False) == {"refused": "lane-a is not an ask"}
        assert dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"request_id": "req-orig-1", "doc": YES_NO}}, local=False) == {"refused": "request_id and run must be non-empty strings"}
        assert dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"run": run_a, "request_id": "", "doc": YES_NO}}, local=False) == {"refused": "request_id and run must be non-empty strings"}
        asked = dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"run": run_a, "request_id": "req-orig-1", "doc": YES_NO}}, local=False)
        dec_id = f"dec-{asked['seq']}"
        assert (da.state[dec_id].ask, da.state[dec_id].run, da.state[dec_id].request_id) == (da_ask, run_a, "req-orig-1")
        while da.running or db.running:
            await asyncio.gather(*list(da.running), *list(db.running))
    finally:
        await shutdown(st, dr, ch, srv)

    st, dr, ch, srv, port = await boot()
    try:
        da, db = dr.daemons["drive-a"], dr.daemons["drive-b"]
        assert (da.state[dec_id].open, da.state[dec_id].ask, da.state[dec_id].run, da.state[dec_id].request_id) == (
            True, da_ask, run_a, "req-orig-1"
        )
        assert (await http_post(port, "/act", {"drive": "drive-b", "action": f"answer:{dec_id}", "value": "Yes"}, ch.token))[0] == 400
        assert (await http_post(port, "/act", {"action": f"answer:{dec_id}", "value": "Yes"}, ch.token))[0] == 400
        db.submit("decision.answered", dec_id, {"answer": "Yes", "frame": "wrong-drive-key"})
        assert da.state[dec_id].open and da.state[dec_id].answer is None and delivered == []

        da.submit("decision.answered", dec_id, {"answer": "Yes", "frame": "ans-retry-1", "request_id": "ans-req-1"})
        while da.running:
            await asyncio.gather(*list(da.running))
        ans_seq = da.state[dec_id].answer_seq
        expected = {"drive": da_ask, "run": run_a, "request_id": "req-orig-1", "decision": dec_id, "answer": "Yes", "answer_seq": ans_seq}
        assert isinstance(ans_seq, int) and delivered == [expected] and da.log.pending("deliver_answer") == []
    finally:
        await shutdown(st, dr, ch, srv)

    st, dr, ch, srv, port = await boot()
    try:
        dr.started()
        [d.resume() for d in dr.daemons.values()]
        da = dr.daemons["drive-a"]
        da.submit("decision.answered", dec_id, {"answer": "No", "frame": "ans-retry-2", "request_id": "ans-req-2"})
        assert (await http_post(port, "/act", {"drive": "drive-a", "action": f"answer:{dec_id}", "value": "No"}, ch.token))[0] == 200
        while da.running:
            await asyncio.gather(*list(da.running))
        assert delivered == [expected]
        assert da.state[dec_id].answer == "Yes" and da.state[dec_id].answer_seq == ans_seq
        assert da.log.pending("deliver_answer") == []
    finally:
        await shutdown(st, dr, ch, srv)


def _choice_doc(title: str, labels: list[str]) -> dict[str, Any]:
    return {"title": title, "blocks": [{"kind": "options", "options": [{"label": lbl} for lbl in labels]}]}


async def _option_env(
    tmp_path: Path, deliver_gate: asyncio.Event | None = None
) -> tuple[Any, Any, list[dict[str, Any]]]:
    clock, db_path, delivered = [100.0], tmp_path / "drives.db", list[dict[str, Any]]()

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        return "run.started", rid, {"host": "bx-1", "stream": str(tmp_path / f"{rid}.jsonl"), "pid": 1}

    async def publish(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        pid = effect.data["post"]
        return "post.published", pid, {"ref": f"web/{pid}", "drawn": "d"}

    async def deliver(_id: str, effect: Effect, _state: State) -> None:
        if deliver_gate is not None:
            await deliver_gate.wait()
        delivered.append(dict(effect.data))

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    inert = ("run.follow", "run.check", "run.stop", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell", "change.read")
    executors = {"run.start": start_run, "publish": publish, "deliver_answer": deliver, **{k: noop for k in inert}}

    async def boot() -> tuple[log.DriveLog, Drives, web.Web, asyncio.Server, int]:
        st = log.DriveLog(db_path)
        dr = Drives(st, executors, now=lambda: clock[0], slots=PhysicalSlots(local=4, boxes=4))
        ch = web.Web(dr)
        srv = await asyncio.start_server(lambda r, w: ch.handle(r, w, True), "127.0.0.1", 0)
        return st, dr, ch, srv, srv.sockets[0].getsockname()[1]

    async def shutdown(st: log.DriveLog, dr: Drives, ch: web.Web, srv: asyncio.Server) -> None:
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        if ch.timer is not None:
            ch.timer.cancel()
        srv.close()
        st.db.close()

    return boot, shutdown, delivered


async def _read_stream(port: int, drive: str) -> dict[str, Any]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(f"GET /stream?drive={drive} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
        await writer.drain()
        return (await frames(reader))["view"]
    finally:
        writer.close()


def _seed_two_drives(dr: Drives) -> tuple[Daemon, Daemon, str, str]:
    da, db = dr.open("drive-a"), dr.open("drive-b")
    da.submit("lane.configured", "lane-a", {"channel": "C1"})
    da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
    db.submit("lane.configured", "lane-b", {"channel": "C2"})
    db.submit("drive.started", "lane-b", {"drive": {"deliverable": "Beta", "items": [{"id": "w1", "worker": "builder", "brief": "b1"}]}})
    da_ask = next(a.id for a in da.state.live(Ask) if a.mail)
    da_task = next(t.id for t in da.state.live(Task) if t.ask == da_ask)
    run_a = next(r.id for r in da.state.live(Run) if r.about == da_task)
    return da, db, da_ask, run_a


@pytest.mark.anyio
async def test_new_board_decision_options_have_stable_opaque_decision_bound_ids_and_revision(tmp_path: Path) -> None:
    # Seed an existing stored doc directly in DriveLog with no stored option IDs.
    pre = log.DriveLog(tmp_path / "drives.db")
    try:
        stored_doc = _choice_doc("Pick path?", ["Alpha", "Beta"])
        base = State(seq=0).put(
            Lane(id="lane-a", wait=OWNER, channel="C1", asks=frozenset({"ask-1"})),
            Ask(id="ask-1", wait=OWNER, words="Alpha", source="C1/1.0", lane="lane-a", title="Alpha", mail="ccu-ask-1", operator="operator"),
            Task(id="task-2", wait=OWNER, ask="ask-1", lane="lane-a", brief="w", needs={"node": "work"}),
            Decision(id="dec-5", wait=OWNER, ask="ask-1", lane="lane-a", doc=stored_doc),
            Decision(id="dec-6", wait=OWNER, ask="ask-1", lane="lane-a", doc=stored_doc),
        )
        pre.persist("drive-a", State(), base, {}, full=True)
    finally:
        pre.db.close()

    boot, shutdown, _ = await _option_env(tmp_path)
    st, dr, ch, srv, port = await boot()
    try:
        view = await _read_stream(port, "drive-a")
        d5, d6 = view["decisions"]["dec-5"], view["decisions"]["dec-6"]
        q5 = next(q for q in view["queue"] if q["id"] == "dec-5")
        code, item_raw = await http_get(port, "/api/item/dec-5?drive=drive-a", {"X-CCU-Token": ch.token})
        assert code == 200
        item5 = json.loads(item_raw)
        assert d5["options"] == q5["options"] == item5["options"]
        assert d5["revision"] == q5["revision"] == item5["revision"]
        by_lbl_5 = {o["label"]: o["id"] for o in d5["options"]}
        by_lbl_6 = {o["label"]: o["id"] for o in d6["options"]}
        assert [o["label"] for o in d5["options"]] == ["Alpha", "Beta"]
        assert all(oid and oid not in ("Alpha", "Beta", "0", "1") for oid in by_lbl_5.values())
        assert by_lbl_5["Alpha"] != by_lbl_6["Alpha"] and d5["revision"] != d6["revision"]

        # Reorder options on dec-5: IDs stay identical independent of display order, revision changes.
        da = dr.daemons["drive-a"]
        da.submit("decide", "ask-1", {"replaces": "dec-5", "doc": _choice_doc("Pick path?", ["Beta", "Alpha"])})
        reordered = await _read_stream(port, "drive-a")
        d5_after = reordered["decisions"]["dec-5"]
        assert [o["label"] for o in d5_after["options"]] == ["Beta", "Alpha"]
        assert {o["label"]: o["id"] for o in d5_after["options"]} == by_lbl_5
        assert d5_after["revision"] != d5["revision"]
    finally:
        await shutdown(st, dr, ch, srv)


@pytest.mark.anyio
async def test_api_answers_reorder_saves_stored_label_and_returns_committed_receipt(tmp_path: Path) -> None:
    gate = asyncio.Event()
    boot, shutdown, delivered = await _option_env(tmp_path, deliver_gate=gate)
    st, dr, ch, srv, port = await boot()
    try:
        da, _, da_ask, run_a = _seed_two_drives(dr)
        asked = dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"run": run_a, "request_id": "q-orig-reorder", "doc": _choice_doc("Strategy?", ["Keep fast", "Rewrite"])}}, local=False)
        dec_id = f"dec-{asked['seq']}"
        view = await _read_stream(port, "drive-a")
        dec = view["decisions"][dec_id]
        # Simulate browser reordering displayed options while submitting the opaque option_id for "Keep fast".
        reordered_ui = list(reversed(dec["options"]))
        chosen = next(o for o in reordered_ui if o["label"] == "Keep fast")
        code, raw = await http_post(port, "/api/answers", {"drive": "drive-a", "id": dec_id, "option_id": chosen["id"], "revision": dec["revision"], "request_id": "ans-reorder-1"}, ch.token)
        assert code == 200
        receipt = json.loads(raw)
        # Committed receipt returned immediately while deliver_answer is still blocked; no delivered status.
        assert delivered == [] and "delivered" not in receipt
        ans_seq = da.state[dec_id].answer_seq
        assert receipt == {"saved": True, "private": True, "receipt": ans_seq, "option_id": chosen["id"], "label": "Keep fast"}
        assert da.state[dec_id].answer == "Keep fast" and not da.state[dec_id].open
        gate.set()
        while da.running:
            await asyncio.gather(*list(da.running))
        assert delivered == [{"drive": da_ask, "run": run_a, "request_id": "q-orig-reorder", "decision": dec_id, "answer": "Keep fast", "answer_seq": ans_seq}]
    finally:
        gate.set()
        await shutdown(st, dr, ch, srv)


@pytest.mark.anyio
async def test_api_answers_rejects_bad_auth_fields_unknown_removed_stale_and_wrong_drive_without_recording(tmp_path: Path) -> None:
    boot, shutdown, delivered = await _option_env(tmp_path)
    st, dr, ch, srv, port = await boot()
    try:
        da, db, da_ask, run_a = _seed_two_drives(dr)
        q1 = dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"run": run_a, "request_id": "q-1", "doc": _choice_doc("One?", ["Alpha", "Beta"])}}, local=False)
        q2 = dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"run": run_a, "request_id": "q-2", "doc": _choice_doc("Two?", ["Alpha", "Beta"])}}, local=False)
        d1, d2 = f"dec-{q1['seq']}", f"dec-{q2['seq']}"
        view = await _read_stream(port, "drive-a")
        o1 = {o["label"]: o["id"] for o in view["decisions"][d1]["options"]}
        o2 = {o["label"]: o["id"] for o in view["decisions"][d2]["options"]}
        r1 = view["decisions"][d1]["revision"]
        good = {"drive": "drive-a", "id": d1, "option_id": o1["Alpha"], "revision": r1, "request_id": "r-bad"}

        assert (await http_post(port, "/api/answers", good, None))[0] == 403
        assert (await http_post(port, "/api/answers", good, "wrong-token"))[0] == 403
        assert (await http_post(port, "/api/answers", good, ch.token, origin=""))[0] == 403
        assert (await http_post(port, "/api/answers", good, ch.token, origin="http://evil.example"))[0] == 403
        assert (await http_post(port, "/api/answers", b"{bad", ch.token))[0] == 400
        assert (await http_post(port, "/api/answers", {k: v for k, v in good.items() if k != "option_id"}, ch.token))[0] == 400
        assert (await http_post(port, "/api/answers", good | {"option_id": ""}, ch.token))[0] == 400
        assert (await http_post(port, "/api/answers", good | {"label": "Alpha"}, ch.token))[0] == 400
        assert (await http_post(port, "/api/answers", good | {"position": 0}, ch.token))[0] == 400
        assert (await http_post(port, "/api/answers", good | {"drive": "missing"}, ch.token))[0] == 404
        assert (await http_post(port, "/api/answers", good | {"drive": "drive-b"}, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", good | {"id": "dec-9999"}, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", good | {"option_id": "opt-unknown"}, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", good | {"option_id": "Alpha"}, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", good | {"option_id": "0"}, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", good | {"option_id": o2["Alpha"]}, ch.token))[0] == 409

        # Replace d1 removing "Beta": stale revision and removed option_id both 409 without recording.
        da.submit("decide", da_ask, {"replaces": d1, "doc": _choice_doc("One?", ["Alpha", "Gamma"])})
        r1_new = (await _read_stream(port, "drive-a"))["decisions"][d1]["revision"]
        assert r1_new != r1
        assert (await http_post(port, "/api/answers", good, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", good | {"option_id": o1["Beta"], "revision": r1_new}, ch.token))[0] == 409

        assert da.state[d1].open and da.state[d1].answer is None and db.state.subjects.get(d1) is None
        assert [e for e in da.log.events() if e.kind == "decision.answered"] == []
        assert delivered == []
    finally:
        await shutdown(st, dr, ch, srv)


@pytest.mark.anyio
async def test_api_answers_exact_retry_after_restart_and_conflicting_reuse_refused(tmp_path: Path) -> None:
    boot, shutdown, delivered = await _option_env(tmp_path)
    st, dr, ch, srv, port = await boot()
    try:
        da, _, da_ask, run_a = _seed_two_drives(dr)
        q1 = dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"run": run_a, "request_id": "q-retry-1", "doc": _choice_doc("First?", ["Alpha", "Beta"])}}, local=False)
        q2 = dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"run": run_a, "request_id": "q-retry-2", "doc": _choice_doc("Second?", ["Alpha", "Beta"])}}, local=False)
        d1, d2 = f"dec-{q1['seq']}", f"dec-{q2['seq']}"
        view = await _read_stream(port, "drive-a")
        o1 = {o["label"]: o["id"] for o in view["decisions"][d1]["options"]}
        o2 = {o["label"]: o["id"] for o in view["decisions"][d2]["options"]}
        r1, r2 = view["decisions"][d1]["revision"], view["decisions"][d2]["revision"]
        req = {"drive": "drive-a", "id": d1, "option_id": o1["Alpha"], "revision": r1, "request_id": "ans-req-stable"}

        code1, raw1 = await http_post(port, "/api/answers", req, ch.token)
        assert code1 == 200
        first = json.loads(raw1)
        assert first == {"saved": True, "private": True, "receipt": da.state[d1].answer_seq, "option_id": o1["Alpha"], "label": "Alpha"}
        while da.running:
            await asyncio.gather(*list(da.running))
        code_dup, raw_dup = await http_post(port, "/api/answers", req, ch.token)
        assert code_dup == 200 and json.loads(raw_dup) == first
    finally:
        await shutdown(st, dr, ch, srv)

    # Full restart: exact retry returns original receipt; conflicting reuse and new request_id on closed decision refused.
    st, dr, ch, srv, port = await boot()
    try:
        dr.started()
        [d.resume() for d in dr.daemons.values()]
        da = dr.daemons["drive-a"]
        code_after, raw_after = await http_post(port, "/api/answers", req, ch.token)
        assert code_after == 200 and json.loads(raw_after) == first
        assert (await http_post(port, "/api/answers", req | {"option_id": o1["Beta"]}, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", req | {"revision": r2}, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", {"drive": "drive-a", "id": d2, "option_id": o2["Alpha"], "revision": r2, "request_id": "ans-req-stable"}, ch.token))[0] == 409
        assert (await http_post(port, "/api/answers", req | {"request_id": "ans-req-other"}, ch.token))[0] == 409
        while da.running:
            await asyncio.gather(*list(da.running))
        assert da.state[d2].open and da.state[d2].answer is None
        assert [e.seq for e in da.log.events() if e.kind == "decision.answered"] == [first["receipt"]]
        assert delivered == [{"drive": da_ask, "run": run_a, "request_id": "q-retry-1", "decision": d1, "answer": "Alpha", "answer_seq": first["receipt"]}]
    finally:
        await shutdown(st, dr, ch, srv)


@pytest.mark.anyio
async def test_approval_stays_head_bound_and_refused_on_api_answers(tmp_path: Path) -> None:
    boot, shutdown, _ = await _option_env(tmp_path)
    st, dr, ch, srv, port = await boot()
    try:
        da, _, da_ask, _ = _seed_two_drives(dr)
        head = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2"
        app_id = f"o/r#1@{head[:7]}"
        change = Change(id="o/r#1", wait=OWNER, repo="o/r", number=1, ask=da_ask, lane="lane-a", head=head, active=100.0, read=head, title="Fix bug", approval=app_id)
        app_doc = {"title": "", "blocks": [{"kind": "change", "change": "o/r#1"}, {"kind": "options", "options": [{"label": "Merge"}, {"label": "Hold"}]}]}
        approval = Approval(id=app_id, wait=OWNER, ask=da_ask, lane="lane-a", doc=app_doc, change="o/r#1")
        da.state = da.state.put(change, approval)
        view = await _read_stream(port, "drive-a")
        row = view["decisions"][app_id]
        merge_id = next(o["id"] for o in row["options"] if o["label"] == "Merge")

        assert (await http_post(port, "/api/answers", {"drive": "drive-a", "id": app_id, "option_id": merge_id, "revision": row["revision"], "request_id": "app-1"}, ch.token))[0] == 400
        assert da.state[app_id].open and [e for e in da.log.events() if e.kind == "decision.answered"] == []
        assert (await http_post(port, "/act", {"drive": "drive-a", "action": f"answer:{app_id}", "value": "Merge", "head": "0" * 40}, ch.token))[0] == 409
        assert da.state[app_id].open
        assert (await http_post(port, "/act", {"drive": "drive-a", "action": f"answer:{app_id}", "value": "Merge", "head": head}, ch.token))[0] == 200
        assert not da.state[app_id].open and da.state[app_id].answer == "Merge"
    finally:
        await shutdown(st, dr, ch, srv)


@pytest.mark.anyio
async def test_tailnet_dashboard_reads_gate_non_owner_before_routing_while_keeping_local_and_worker_transport(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    boot, shutdown, _ = await _option_env(tmp_path)
    st, dr, ch, srv, local_port = await boot()
    tailnet = await asyncio.start_server(lambda r, w: ch.handle(r, w, False), "127.0.0.1", 0)
    tport = tailnet.sockets[0].getsockname()[1]
    try:
        da, db, da_ask, run_a = _seed_two_drives(dr)
        while da.running or db.running:
            await asyncio.gather(*list(da.running), *list(db.running))
        da.state = da.state.put(replace(da.state[run_a], workspace="pool-a"))
        (tmp_path / f"{run_a}.jsonl").write_text(
            "\n".join(
                json.dumps(row)
                for row in (
                    {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "echo hi"}}]}},
                    {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "t1", "content": "step-alpha"}]}},
                )
            )
            + "\n"
        )
        q1 = dr.answer({"drive": "drive-a", "kind": "decide", "subject": da_ask, "data": {"run": run_a, "request_id": "q-owner-read", "doc": _choice_doc("Secret Choice?", ["Alpha", "Beta"])}}, local=False)
        d1 = f"dec-{q1['seq']}"
        da.state = da.state.put(pages.Page(id=f"page-{d1}", wait=None, about=d1, lane="lane-a", title="Secret Applet", at=100.0, blocks=({"kind": "custom", "html": "<p>secret-applet</p>"},)))
        ch.owner = "owner@example.invalid"

        whois_calls: list[tuple[str, ...]] = []
        reply_ref: list[str | None] = [json.dumps({"Node": {"Name": "peer.example.invalid."}, "UserProfile": {"LoginName": "peer@example.invalid"}})]

        async def fake_run(*args: str) -> str | None:
            whois_calls.append(args)
            return reply_ref[0]

        monkeypatch.setattr(web, "run", fake_run)
        tok = {"X-CCU-Token": ch.token}

        # Non-owner tailnet peer is denied before routing and before any content or token leaks.
        for path, hdrs in (
            ("/", None),
            ("/index.html", None),
            ("/app.js", None),
            ("/applet-preview.js", None),
            ("/node_modules/cc-ui/package.json", None),
            ("/local/grammars/", None),
            ("/no-such-file", None),
            ("/stream", None),
            ("/stream?drive=drive-a", None),
            ("/stream?drive=missing", None),
            ("/history", None),
            ("/history?drive=drive-a", None),
            (f"/api/item/{d1}?drive=drive-a", tok),
            (f"/api/item/page-{d1}?drive=drive-a", tok),
            (f"/api/run/{run_a}/steps?drive=drive-a", tok),
            ("/api/item/missing?drive=missing", tok),
        ):
            code, body = await http_get(tport, path, hdrs)
            assert code == 403, f"expected 403 for {path}, got {code}"
            for secret in (ch.token.encode(), b"<html", b"Secret Choice", b"secret-applet", b"step-alpha"):
                assert secret not in body
        assert ch.streams == {}

        # Fail closed when peer or server owner identity is unavailable or malformed.
        for bad_whois in (None, "not-json", "{}", json.dumps({"UserProfile": {"LoginName": None}})):
            reply_ref[0] = bad_whois
            assert (await http_get(tport, "/"))[0] == 403
            assert (await http_get(tport, "/stream?drive=drive-a"))[0] == 403
        ch.owner = None
        assert (await http_get(tport, "/"))[0] == 403
        ch.owner = "owner@example.invalid"

        # Worker transport on tailnet stays separate and working for tagged boxes, while dashboard reads stay denied.
        reply_ref[0] = json.dumps({"Node": {"Name": "pool-a.example.invalid."}, "UserProfile": {"LoginName": "tagged-devices"}})
        code_w, body_w = await http_post(tport, "/ccu", {"drive": "drive-a", "kind": "show", "subject": run_a}, None, origin="")
        assert code_w == 200 and json.loads(body_w)["workspace"] == "pool-a"
        assert (await http_get(tport, "/"))[0] == 403
        assert (await http_get(tport, "/stream?drive=drive-a"))[0] == 403

        # Local loopback preserves its contract without invoking whois.
        before_local = len(whois_calls)
        assert (await http_get(local_port, "/"))[0] == 200
        assert (await http_get(local_port, f"/api/item/{d1}?drive=drive-a", tok))[0] == 200
        assert (await _read_stream(local_port, "drive-a"))["decisions"][d1]["title"] == "Secret Choice?"
        assert len(whois_calls) == before_local

        # Authorized owner can load HTML, assets, stream, history, items, pages/applets, run steps, and answer.
        reply_ref[0] = json.dumps({"Node": {"Name": "owner.example.invalid."}, "UserProfile": {"LoginName": "owner@example.invalid"}})
        code_html, body_html = await http_get(tport, "/")
        assert code_html == 200 and ch.token.encode() in body_html
        assert (await http_get(tport, "/app.js"))[0] == 200
        assert (await http_get(tport, "/applet-preview.js"))[0] == 200
        assert (await http_get(tport, "/history?drive=drive-a"))[0] == 200
        view = await _read_stream(tport, "drive-a")
        assert d1 in view["decisions"]
        code_item, body_item = await http_get(tport, f"/api/item/{d1}?drive=drive-a", tok)
        assert code_item == 200 and json.loads(body_item)["id"] == d1
        code_page, body_page = await http_get(tport, f"/api/item/page-{d1}?drive=drive-a", tok)
        assert code_page == 200 and json.loads(body_page)["kind"] == "page" and b"secret-applet" in body_page
        code_steps, body_steps = await http_get(tport, f"/api/run/{run_a}/steps?drive=drive-a", tok)
        assert code_steps == 200 and json.loads(body_steps)["steps"][0]["output"] == "step-alpha"
        dec = view["decisions"][d1]
        opt_id = next(o["id"] for o in dec["options"] if o["label"] == "Alpha")
        code_ans, body_ans = await http_post(tport, "/api/answers", {"drive": "drive-a", "id": d1, "option_id": opt_id, "revision": dec["revision"], "request_id": "owner-ans-1"}, ch.token)
        assert code_ans == 200 and json.loads(body_ans)["label"] == "Alpha"
    finally:
        tailnet.close()
        await shutdown(st, dr, ch, srv)
