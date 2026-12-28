from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import log, meta, web
from cc_unichat.daemon import Daemon, Drives, PhysicalSlots
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Hold, Lane, Run, State, Task, Wait, until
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


async def http_post(port: int, path: str, body: dict[str, Any], token: str) -> tuple[int, bytes]:
    raw = json.dumps(body).encode()
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        req = (
            f"POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\n"
            f"X-CCU-Token: {token}\r\nContent-Length: {len(raw)}\r\n\r\n"
        ).encode()
        writer.write(req + raw)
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
