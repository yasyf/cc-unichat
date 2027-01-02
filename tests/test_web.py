from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import time
import weakref
import zlib
from collections import defaultdict
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, pages, picture, reduce, run, spend, web
from cc_unichat.changes import Approval, Change
from cc_unichat.clock import deadlines
from cc_unichat.daemon import Daemon, Drives
from cc_unichat.effects import Outcome
from cc_unichat.hosts import META
from cc_unichat.log import DriveLog
from cc_unichat.meta import Defect
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Hold, Lane, Post, Run, State, Subject, Task, Wait, until
from cc_unichat.reduce import MAIN, PUBLISH_TRIES
from cc_unichat.spend import BUDGET, Raise
from tests.test_changes import APPROVAL, H1, H2, PR, READ, built
from tests.test_reduce import Story

QUESTION = {"title": "Roll back?", "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}


def make_drives(
    tmp_path: Path,
    executors: dict[str, Any] | None = None,
    *,
    name: str = "drives.db",
    drive: str = "drive-a",
    now: Any = time.time,
) -> tuple[DriveLog, Drives, Daemon]:
    store = DriveLog(tmp_path / name)
    drives = Drives(store, {} if executors is None else executors, now=now)
    return store, drives, drives.open(drive)


def cleanup_drives(store: DriveLog, drives: Drives) -> None:
    for d in drives.daemons.values():
        if d.timer is not None:
            d.timer.cancel()
        for task in list(d.running):
            task.cancel()
    for task in list(drives.tasks):
        task.cancel()
    store.db.close()


def board() -> Story:
    story = built(verdict="green")
    story("owner.said", "C2/2.0", text="staging is down", channel="C2")
    story("judge.answered", "ask-7", question="route", lane="lane-hot", channel="C2", rank=0, project="Reliability")
    story("decide", "ask-7", doc=QUESTION)
    story("owner.said", "C3/3.0", text="blue-green this week", channel="C3")
    story(
        "judge.answered",
        "ask-10",
        question="route",
        lane="lane-bg",
        channel="C3",
        rank=1,
        project="Database",
        priorities=["lane-bg"],
    )
    story("decide", "ask-10", doc=QUESTION | {"title": "Writes first?"})
    story("run.ended", "run-8", outcome="ok")
    story("run.ended", "run-11", outcome="ok")
    return story


def spoken(story: Story, about: str, text: str, done: bool = False) -> str:
    story("say", about, doc={"blocks": [{"kind": "text", "text": text}]}, done=done)
    post = f"post-{story.state.seq}"
    story("judge.answered", post, question="post")
    story("post.published", post, ref=story.state[post].to or "https://acme.slack.com/archives/C1/p1", drawn="d")
    return post


_STREAMS: weakref.WeakKeyDictionary[asyncio.StreamReader, tuple[Any, bytearray]] = weakref.WeakKeyDictionary()


async def frames(reader: asyncio.StreamReader) -> dict[str, Any]:
    if reader not in _STREAMS:
        head = await reader.readuntil(b"\r\n\r\n")
        assert b"Content-Encoding: gzip\r\n" in head
        _STREAMS[reader] = (zlib.decompressobj(31), bytearray())
    gunzip, buf = _STREAMS[reader]
    while b"\n\n" not in buf:
        chunk = await reader.read(65536)
        assert chunk
        buf.extend(gunzip.decompress(chunk))
    block, _, rest = bytes(buf).partition(b"\n\n")
    buf[:] = rest
    line = next(ln for ln in block.split(b"\n") if ln.startswith(b"data: "))
    return json.loads(line.removeprefix(b"data: "))


async def opened(
    channel: web.Web, drive: str = "drive-a", last: int | None = None
) -> tuple[asyncio.Server, asyncio.StreamReader, asyncio.StreamWriter]:
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
    resume = f"Last-Event-ID: {last}\r\n" if last is not None else ""
    writer.write(f"GET /stream?drive={drive} HTTP/1.1\r\nHost: x\r\n{resume}\r\n".encode())
    return server, reader, writer


async def posted(
    port: int, origin: str, token: str | None, payload: dict[str, object] | None = None, *, drive: str = "drive-a"
) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    body = json.dumps({"drive": drive, **(payload or {"action": "question", "value": "hi", "request_id": "req-1"})}).encode()
    signed = "" if token is None else f"X-Ccu-Token: {token}\r\n"
    head = f"POST /act HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: {origin}\r\n{signed}"
    head += f"Content-Length: {len(body)}\r\n\r\n"
    writer.write(head.encode() + body)
    reply = await reader.read()
    writer.close()
    return reply.split(b"\r\n")[0]


async def ccu_post(port: int, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    body = json.dumps(payload).encode()
    head = f"POST /ccu HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: {len(body)}\r\n\r\n".encode()
    writer.write(head + body)
    raw = await reader.read()
    writer.close()
    status, _, data = raw.partition(b"\r\n\r\n")
    return int(status.split(b" ")[1]), json.loads(data)


def test_decision_blockers_prefer_bounded_advances_over_raw_title_and_brief() -> None:
    story = Story()
    story("owner.said", "web/1", text="Ship checkout redesign")
    story("judge.answered", "ask-1", question="route", lane="lane-main", channel=None)
    story("decide", "ask-1", doc=QUESTION | {"title": "Start staged rollout?"})
    dec_adv = f"dec-{story.state.seq}"
    story("decide", "ask-1", doc=QUESTION | {"title": "Keep legacy receipts?"})
    dec_fb = f"dec-{story.state.seq}"
    long_adv = (
        "Confirm checkout receipts keep accurate totals across every regional billing cluster "
        "after switching payment providers over"
    )
    story(
        "task",
        "ask-1",
        brief="Verify task-9001 raw checkout deploy step",
        advances="Keep confirmed totals visible during rollout",
        after=[dec_adv],
    )
    t_adv = f"task-{story.state.seq}"
    story.state = story.state.put(replace(story.state[t_adv], title="Run raw checkout check"))
    story("task", "ask-1", brief="Verify task-9002 long advances", advances=long_adv, after=[dec_adv])
    t_long = f"task-{story.state.seq}"
    story("task", "ask-1", brief="Verify receipt emails arrive", after=[dec_fb])
    t_fb = f"task-{story.state.seq}"

    detail = web.drive_detail("ask-1", story.state, 0.0, {"history": [], "more": None})
    by_id = {row["id"]: row for row in detail["decisions"]}
    assert by_id[dec_adv]["blockers"] == [
        {"id": t_adv, "title": "Keep confirmed totals visible during rollout"},
        {"id": t_long, "title": "Confirm checkout receipts keep accurate totals across every…"},
    ]
    assert by_id[dec_fb]["blockers"] == [{"id": t_fb, "title": "Verify receipt emails arrive"}]


def test_an_answered_item_leaves_decisions_and_undo_brings_it_back() -> None:
    story = board()
    story("decision.answered", "dec-9", answer="Yes", source="web")
    after = web.drive_detail("ask-7", story.state, 0.0, {"history": [], "more": None})
    assert "dec-9" not in [d["id"] for d in after["decisions"]]
    assert any(d["id"] == "dec-9" and d["answer"] == "Yes" for d in after["past_decisions"])
    story("decision.undone", "dec-9", source="web")
    undone = web.drive_detail("ask-7", story.state, 0.0, {"history": [], "more": None})
    assert "dec-9" in [d["id"] for d in undone["decisions"]]


def test_answering_records_answered_at_withdraw_records_closed_at_and_undo_clears_it() -> None:
    story = board()
    story.at = 1_700_000_123.0
    story("decision.answered", "dec-9", answer="Yes", source="web")
    story.at = 1_700_000_456.0
    story("decision.answered", APPROVAL, answer="Merge", head=H1, source="web")
    story.at = 1_700_000_789.0
    story("say", "ask-10", doc={"blocks": [{"kind": "text", "text": "No longer needed."}]}, withdraws="dec-12")

    assert (story.state["dec-9"].answered_at, story.state["dec-9"].closed_at) == (1_700_000_123.0, None)
    assert (story.state[APPROVAL].answered_at, story.state[APPROVAL].closed_at) == (1_700_000_456.0, None)
    assert (story.state["dec-12"].answered_at, story.state["dec-12"].closed_at) == (None, 1_700_000_789.0)

    story("decision.undone", "dec-9", source="web")
    story("decision.undone", APPROVAL, source="web")
    assert story.state["dec-9"].answered_at is None
    assert story.state[APPROVAL].answered_at is None
    detail = web.drive_detail("ask-1", story.state, story.at, {"history": [], "more": None})
    assert "dec-9" in [d["id"] for d in detail["decisions"]]
    assert APPROVAL in [a["approval"] for a in detail["approvals"]]


def test_refused_decision_excluded_from_drive_detail_and_waiting_count() -> None:
    story = Story()
    story.at = 1_700_000_000.0
    story("owner.said", "https://acme.slack.com/archives/C1/p1", text="Cut CI cost", channel="C1")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel="C1")
    story("decide", "ask-1", doc=QUESTION)
    first_dec, first_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("effect.failed", "9.0", kind="publish", error="SlackRefused('bad')", refused={"post": first_post})
    assert story.state[first_dec].open and pages.rejected(story.state, story.state[first_dec])
    story("decide", "ask-1", doc=QUESTION)
    second_dec = f"dec-{story.state.seq}"

    detail = web.drive_detail("ask-1", story.state, story.at, {"history": [], "more": None})
    assert [d["id"] for d in detail["decisions"]] == [second_dec]
    assert detail["waiting"] == 1 and web.drive_summary("ask-1", story.state)["waiting"] == 1


def test_cost_rolls_up_every_runs_dollars() -> None:
    story = board()
    story("run.ended", "run-3", outcome="ok", dollars=1.25, model="opus")
    detail = web.drive_detail("ask-1", story.state, 0.0, {"history": [], "more": None})
    assert detail["spend"] == {"usd": 1.25, "window": "today UTC", "zone": "UTC"}


def test_a_tapped_pr_leaves_approvals() -> None:
    story = board()
    story("decision.answered", APPROVAL, answer="Merge", source="web", head=H1)
    detail = web.drive_detail("ask-1", story.state, 0.0, {"history": [], "more": None})
    assert detail["approvals"] == []


def test_a_question_on_an_item_reaches_that_items_lane_naming_it() -> None:
    story = board()
    effects = story("owner.said", "web/q1", text="why not friday?", about="dec-9")
    ask = story.state[f"ask-{story.state.seq}"]
    assert ask.about == "dec-9"
    assert (ask.lane, ask.project) == ("lane-hot", "Reliability")
    assert [e.kind for e in effects if e.kind != "react"] == ["run.start", "title"]
    assert story.state.seq in next(e for e in effects if e.kind == "run.start").data["events"]


def test_a_general_message_from_the_web_is_routed_and_its_eyes_stay_off_slack() -> None:
    story = Story()
    effects = story("owner.said", "web/m1", text="what's left on the database?")
    assert [e.kind for e in effects] == ["react", "judge", "title"]
    assert story("owner.said", "web/m1", text="what's left on the database?") == []


@pytest.mark.anyio
async def test_slack_never_sees_a_web_reaction_or_post() -> None:
    story = Story()
    story("owner.said", "web/m1", text="status?")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel=None)
    post = spoken(story, "ask-1", "Two wait on you.")
    state = story.state
    react = Effect("react", {"ref": "web/m1", "emoji": "eyes"})
    assert await web.reacted("1.0", react, state) == ("reacted", "web/m1", {"emoji": "eyes"})
    assert (await web.published("2.0", Effect("publish", {"post": post}), state))[:2] == ("post.published", post)


@pytest.mark.anyio
async def test_a_reply_to_a_web_ask_lands_on_the_web() -> None:
    story = Story()
    story("owner.said", "web/m1", text="status?")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel=None)
    published = spoken(story, "ask-1", "Two wait on you.", done=True)
    post = story.state[published]
    assert (post.to, post.ref) == ("web/m1", "web/m1")
    assert (await web.published("x", Effect("publish", {"post": post.id}), story.state))[:2] == (
        "post.published",
        post.id,
    )
    assert not story.state["ask-1"].open
    story("run.ended", "run-2", outcome="ok")
    assert web.drive_summary("ask-1", story.state)["state"] == "done"


def test_a_web_ask_on_a_slack_lane_posts_top_level_to_the_channel() -> None:
    story = Story()
    story("owner.said", "web/m1", text="status?")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    published = spoken(story, "ask-1", "Two wait on you.", done=True)
    post = story.state[published]
    assert (post.channel, post.to) == ("C1", None)


def test_the_dashboard_heard_accepts_only_undo_and_refuses_retired_actions() -> None:
    daemon = type("D", (), {"state": board().state})()
    channel = type("W", (), {})()
    assert not hasattr(web, "pressed")
    assert web.Web.heard(channel, "undo:dec-9", daemon) == ("decision.undone", "dec-9", {"source": "web"})
    for retired in ("answer:dec-9", "key:dec-9", f"review:{PR}", "stop:task-1", "ask:q2:dec-9", "say:ask-1"):
        with pytest.raises(web.WebError):
            web.Web.heard(channel, retired, daemon)


def test_history_reads_the_moments_from_the_log() -> None:
    events = [
        Event(1, 10.0, "owner.said", "C1/1.0", {"text": "ship the damn thing"}),
        Event(2, 11.0, "reacted", "C1/1.0", {"emoji": "eyes"}),
        Event(3, 12.0, "github", "o/r", {"state": "merged", "title": "fix: flake"}),
    ]
    assert [m for e in events if (m := web.moment(e, None, {}))] == [
        {
            "seq": 1,
            "at": 10.0,
            "kind": "owner.said",
            "subject": "C1/1.0",
            "label": "You asked",
            "text": "ship the damn thing",
        },
        {"seq": 3, "at": 12.0, "kind": "merged", "subject": "o/r", "label": "PR merged", "text": "fix: flake"},
    ]


def test_static_board_files_never_leave_dashboard_and_inject_token() -> None:
    for bad in ("/../web.py", "/%2e%2e/web.py", "/visuals.js", "/node_modules/cc-ui/package.json", "/drive-shell.js"):
        assert web.served_board(bad, "t")[0] == 404
    for ok in ("/index.html", "/app.js", "/styles.css"):
        assert web.served_board(ok, "t")[0] == 200
    status, page = web.served_board("/", "s3cret")
    assert status == 200 and b'name="ccu-token" content="s3cret"' in page


@pytest.mark.anyio
async def test_dashboard_static_responses_gzip_when_accepted(tmp_path: Path) -> None:
    store, drives, _ = make_drives(tmp_path)
    channel = web.Web(drives)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def get(path: str, accept: str = "") -> tuple[bytes, bytes]:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        extra = f"Accept-Encoding: {accept}\r\n" if accept else ""
        writer.write(f"GET {path} HTTP/1.1\r\nHost: x\r\n{extra}\r\n".encode())
        await writer.drain()
        raw = await reader.read()
        writer.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        return head, body

    try:
        js = (web.BOARD / "app.js").read_bytes()
        head, body = await get("/app.js", "gzip, deflate, br")
        assert b"Content-Encoding: gzip\r\n" in head and b"Vary: Accept-Encoding\r\n" in head
        assert f"Content-Length: {len(body)}\r\n".encode() in head
        assert len(body) < len(js) // 2 and zlib.decompress(body, 31) == js
        for accept in ("", "gzip;q=0", "deflate, br"):
            head, body = await get("/app.js", accept)
            assert b"Content-Encoding:" not in head and b"Vary: Accept-Encoding\r\n" in head and body == js
    finally:
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_a_change_pushes_exactly_once_and_an_idle_stream_sends_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def hang(*_: Any) -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(web, "COALESCE", 0.01)
    store, drives, daemon = make_drives(tmp_path, defaultdict(lambda: hang))
    channel = web.Web(drives)
    server, reader, writer = await opened(channel, "drive-a")
    try:
        first = await frames(reader)
        assert first == {"seq": 0, "changed": False}
        daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        pushed = await frames(reader)
        assert pushed["seq"] == daemon.state.seq and pushed["changed"] is True
        assert pushed["moments"][0]["kind"] == "owner.said"
        daemon.submit("reacted", "C1/1.0", {"emoji": "eyes"})
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(frames(reader), 0.3)
        assert list(channel.drives.values()) == ["drive-a"]
        writer.close()
        await writer.wait_closed()
        for _ in range(50):
            if not channel.streams:
                break
            await asyncio.sleep(0.01)
        assert not channel.streams and not channel.drives
    finally:
        writer.close()
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_a_write_from_off_the_tailnet_owner_is_refused(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        status, reply = await channel.act({"drive": "drive-a", "action": "ask:q1", "value": "hi"}, False, daemon)
        message = json.loads(reply.partition(b"\r\n\r\n")[2])["error"]
        assert status == 403 and daemon.state.seq == 0
        assert "{" not in message and "}" not in message and "reload" in message.lower()
        status, reply = await channel.act({"drive": "drive-a", "action": "say:ask-1", "value": "{}"}, True, daemon)
        bad = json.loads(reply.partition(b"\r\n\r\n")[2])["error"]
        assert status == 400 and daemon.state.seq == 0 and "{" not in bad and "}" not in bad
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_a_tap_the_daemon_refuses_is_an_error_on_the_dashboard(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix the flake", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("task", "ask-1", {"brief": "fix it"})
    daemon.submit("change.reported", PR, {"run": "run-3", "head": H1})
    daemon.submit("change.read", PR, {"asked": H1, "head": H1, **READ})
    daemon.submit("change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
    channel = web.Web(drives)
    try:
        status, reply = await channel.approve_api(
            "drive-a", "lane-a", APPROVAL, json.dumps({"action": "approve", "head": H2, "request_id": "app-bad"}).encode(), True
        )
        stale = json.loads(reply.partition(b"\r\n\r\n")[2])["error"]
        assert status == 409 and daemon.state[APPROVAL].open and "{" not in stale and "}" not in stale
        status, _ = await channel.approve_api(
            "drive-a", "lane-a", APPROVAL, json.dumps({"action": "approve", "head": H1, "request_id": "app-ok"}).encode(), True
        )
        assert status == 200 and daemon.state[PR].approved == H1
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_stop_on_the_dashboard_stops_the_task_and_its_run_with_his_reason(tmp_path: Path) -> None:
    stopped: list[str] = []

    async def react(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data["ref"], {}

    async def route(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}

    async def started(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        stopped.append(effect.data["run"])
        return "run.ended", effect.data["run"], {"outcome": "stopped"}

    async def titled(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    executors = {"react": react, "judge": route, "run.start": started, "run.stop": stop_run, "title": titled}
    store, drives, daemon = make_drives(tmp_path, executors)

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "fix the flake", "channel": "C1"})
        await drain()
        daemon.submit("task", "ask-1", {"brief": "fix it"})
        await drain()
        task = next(t.id for t in daemon.state.of(Task))
        worker = next(r.id for r in daemon.state.live(Run) if r.about == task)
        channel = web.Web(drives)
        before = web.drive_detail("drive-a", daemon.state, daemon.now(), {"history": [], "more": None})
        assert any(w["id"] == task for w in before["work"])

        status, reply = await channel.act(
            {"drive": "drive-a", "action": f"stop:{task}", "value": "not needed anymore", "expected_run": worker},
            True,
            daemon,
        )
        assert status == 200
        seq_n = json.loads(reply.partition(b"\r\n\r\n")[2])["seq"]
        [event] = daemon.log.events([seq_n])
        assert (event.kind, event.subject, event.data) == (
            "task.stopped",
            task,
            {"why": "not needed anymore", "source": "web", "expected_run": worker},
        )
        assert not daemon.state[task].open and daemon.state[task].outcome == "stopped"
        assert daemon.state[task].why == "not needed anymore"
        await drain()
        assert stopped == [worker]
        assert not daemon.state[worker].open and daemon.state[worker].outcome == "stopped"
        after = web.drive_detail("drive-a", daemon.state, daemon.now(), {"history": [], "more": None})
        assert after["work"] == [] and after["counts"]["stopped"] == 1
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_only_a_page_the_dashboard_served_can_write(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
    before = daemon.state.seq
    channel = web.Web(drives)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    here = f"http://127.0.0.1:{port}"
    try:
        assert await posted(port, "https://example.com", channel.token) == b"HTTP/1.1 403 Forbidden"
        assert await posted(port, here, None) == b"HTTP/1.1 403 Forbidden"
        assert await posted(port, here, "a-guess") == b"HTTP/1.1 403 Forbidden"
        assert daemon.state.seq == before
        assert await posted(port, here, channel.token) == b"HTTP/1.1 200 OK"
        assert daemon.state.seq > before
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(b"GET /stream?drive=drive-a HTTP/1.1\r\nHost: x\r\n\r\n")
        snap = await frames(r)
        w.close()
        assert channel.token not in json.dumps(snap)
        assert channel.token not in json.dumps([e.data for e in daemon.log.events()])
    finally:
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_a_restarted_daemon_keeps_its_token_and_accepts_answers_from_an_open_tab(tmp_path: Path) -> None:
    store1, drives1, d1 = make_drives(tmp_path)
    d1.submit("owner.said", "web/1", {"text": "keep it as built?"})
    d1.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    d1.submit("decide", "ask-1", {"doc": QUESTION})
    decision_id = f"dec-{d1.state.seq}"
    first = web.Web(drives1)
    assert (tmp_path / "web-token").stat().st_mode & 0o777 == 0o600
    cleanup_drives(store1, drives1)

    store2, drives2, d2 = make_drives(tmp_path)
    second = web.Web(drives2)
    assert second.token == first.token
    server = await asyncio.start_server(lambda r, w: second.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        dec = d2.state[decision_id]
        yes_opt = next(o["id"] for o in web.decision_options(dec) if o["label"] == "Yes")
        body = json.dumps({
            "drive": "drive-a",
            "id": decision_id,
            "option_id": yes_opt,
            "revision": web.decision_revision(dec),
            "request_id": "restart-ans-1",
        }).encode()
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(
            f"POST /api/answers HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\n"
            f"X-Ccu-Token: {first.token}\r\nContent-Length: {len(body)}\r\n\r\n".encode()
            + body
        )
        resp = await r.read()
        w.close()
        assert resp.split(b"\r\n")[0] == b"HTTP/1.1 200 OK"
        assert d2.state[decision_id].answer == "Yes" and not d2.state[decision_id].open
        other_dir = tmp_path / "other"
        other_dir.mkdir()
        os_store, os_drives, _ = make_drives(other_dir)
        assert web.Web(os_drives).token != first.token
        cleanup_drives(os_store, os_drives)
    finally:
        server.close()
        cleanup_drives(store2, drives2)


@pytest.mark.anyio
async def test_a_slow_client_holds_one_pending_projection_that_carries_every_moment(tmp_path: Path) -> None:
    async def hang(id: str, effect: Effect, state: State) -> Outcome:
        await asyncio.Event().wait()
        raise AssertionError

    store, drives, daemon = make_drives(tmp_path, dict.fromkeys(("react", "judge", "title"), hang))
    channel = web.Web(drives)
    server, reader, writer = await opened(channel, "drive-a")
    try:
        await frames(reader)
        for n in range(3):
            daemon.submit("owner.said", f"C1/{n}.0", {"text": f"ask {n}", "channel": "C1"})
        channel.flush()
        [pending] = channel.streams.values()
        assert pending["seq"] == 3 and [m["text"] for m in pending["moments"]] == ["ask 0", "ask 1", "ask 2"]
        pushed = await frames(reader)
        assert [m["text"] for m in pushed["moments"]] == ["ask 0", "ask 1", "ask 2"]
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(frames(reader), 0.3)
    finally:
        writer.close()
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_history_is_a_bounded_page_older_pages_come_by_cursor_and_a_reconnect_resumes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "PAGE", 2)
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    for n in range(4):
        daemon.submit("owner.said", f"C1/{n}.0", {"text": f"ask {n}", "channel": "C1"})
        daemon.submit("reacted", f"C1/{n}.0", {"emoji": "eyes"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    connected = daemon.state.seq
    server, reader, writer = await opened(channel, "drive-a")
    try:
        first = await frames(reader)
        assert first == {"seq": connected, "changed": False}
        page0 = channel.page(drive="drive-a")
        assert [m["seq"] for m in page0["history"]] == [5, 7] and page0["more"] == 5 and page0["since"] == 0
        assert [m["seq"] for m in channel.page(before=page0["more"], drive="drive-a")["history"]] == [1, 3]
        for query in ("?drive=drive-a", "?drive=drive-a&before=", "?drive=drive-a&before=5"):
            r, w = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
            w.write(f"GET /history{query} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
            head, _, body = (await r.read()).partition(b"\r\n\r\n")
            w.close()
            assert head.startswith(b"HTTP/1.1 200")
            assert [m["seq"] for m in json.loads(body)["history"]] == ([1, 3] if query.endswith("5") else [5, 7])
    finally:
        writer.close()
        server.close()
    server, reader, writer = await opened(channel, "drive-a", last=6)
    try:
        assert await frames(reader) == {"seq": daemon.state.seq, "changed": True}
    finally:
        writer.close()
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_a_web_message_routed_to_a_lane_with_no_channel_reaches_the_dashboard_and_nothing_retries() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 1.0}, meta=0.15, zone="America/New_York")
    story("owner.said", "C1/1.0", text="build it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("run.alive", "run-3", progress="Bash: make", dollars=1.0)
    story("owner.said", "web/e2e-cursor-1", text="what's left?")
    effects = story("judge.answered", "ask-5", question="route", lane="lane-main", channel=None)
    assert story.state["lane-main"].channel == "web/lane-main"
    raised = next(story.state.of(Raise))
    assert raised.lane == "lane-main"
    post = next(p for p in story.state.of(Post) if p.about == raised.id)
    assert post.where == "web/e2e-cursor-1"
    publish = next(e for e in effects if e.kind == "publish" and e.data["post"] == post.id)
    kind, subject, data = await web.published("6.0", publish, story.state)
    assert (kind, subject, data["ref"]) == ("post.published", post.id, "web/e2e-cursor-1")
    story(kind, subject, **data)
    pending = [Effect("publish", {"post": p.id}) for p in story.state.of(Post) if p.open]
    for _ in range(PUBLISH_TRIES + 1):
        for effect in pending:
            if (sent := story.state[effect.data["post"]]).where.startswith("web/"):
                kind, subject, data = await web.published("x", effect, story.state)
                story(kind, subject, **data)
            else:
                story("post.published", sent.id, ref=f"https://acme.slack.com/archives/C1/p{sent.at}", drawn="d")
        pending = []
        for deadline, id in deadlines(story.state):
            story.at = deadline
            fired = story("deadline.fired", id, deadline=deadline)
            assert Effect("publish", {"post": post.id}) not in fired
            pending += [e for e in fired if e.kind == "publish"]
    assert not story.state[post.id].open and story.state[post.id].ref == "web/e2e-cursor-1"
    assert all(p.where for p in story.state.of(Post))
    assert not [s for s in story.state.defects if s.startswith(("effect.failed", "post.lost"))]


def test_a_reply_to_a_web_ask_in_a_lane_with_no_channel_goes_back_to_where_he_asked() -> None:
    story = Story()
    story("owner.said", "web/e2e-cursor-1", text="what's left?")
    story("judge.answered", "ask-1", question="route", lane="lane-main", channel=None)
    published = spoken(story, "ask-1", "Nothing is left.", done=True)
    post = story.state[published]
    assert (post.to, post.channel, post.ref) == ("web/e2e-cursor-1", "web/lane-main", "web/e2e-cursor-1")
    assert not story.state["ask-1"].open


@pytest.mark.anyio
async def test_a_meta_lane_with_no_channel_posts_its_answer_on_the_dashboard() -> None:
    story = Story()
    story("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 1.0}, meta=0.15, zone="America/New_York")
    assert story.state[META].channel == "web/lane-meta"
    story("owner.said", "defect-27.0", text="make the whole class impossible")
    story("judge.answered", "ask-2", question="route", lane=META, channel=None)
    effects = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "Fixed."}]}, done=True)
    assert story.state["post-4"].where == "web/lane-meta"
    kind, subject, data = await web.published("5.0", next(e for e in effects if e.kind == "publish"), story.state)
    story(kind, subject, **data)
    assert not story.state["ask-2"].open


def test_a_slack_message_adopts_its_channel_for_a_lane_the_dashboard_opened() -> None:
    story = Story()
    story("owner.said", "web/m1", text="status?")
    story("judge.answered", "ask-1", question="route", lane="lane-main", channel=None)
    story("owner.said", "C9/2.0", text="and now?", channel="C9")
    story("judge.answered", "ask-3", question="route", lane="lane-main", channel="C9")
    assert story.state["lane-main"].channel == "C9"
    story("owner.said", "web/m2", text="again?")
    story("judge.answered", "ask-5", question="route", lane="lane-main", channel=None)
    assert story.state["lane-main"].channel == "C9"


@pytest.mark.anyio
async def test_a_remote_peer_acts_only_as_its_own_open_run_and_an_unmapped_peer_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", id, {}

    executors = {k: noop for k in ("react", "judge", "run.start", "run.follow", "host.release", "change.read", "title")}
    store, drives, da = make_drives(tmp_path, executors, drive="drive-a")
    db = drives.open("drive-b")
    da.submit("owner.said", "C1/1.0", {"text": "fix a", "channel": "C1"})
    da.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    da.submit("task", "ask-1", {"brief": "work a", "role": "builder"})
    run_a = next(r.id for r in da.state.of(Run) if r.role == "builder")
    da.submit("run.started", run_a, {"stream": "/s/a.jsonl", "pid": 1, "host": "m-a", "workspace": "pool-a"})

    db.submit("owner.said", "C2/2.0", {"text": "fix b", "channel": "C2"})
    ask_b = f"ask-{db.state.seq}"
    db.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
    db.submit("task", ask_b, {"brief": "work b", "role": "builder"})
    run_b = next(r.id for r in db.state.of(Run) if r.role == "builder")
    db.submit("run.started", run_b, {"stream": "/s/b.jsonl", "pid": 2, "host": "m-b", "workspace": "pool-b"})
    db.submit("task", ask_b, {"brief": "done", "role": "rote"})
    run_done = next(r.id for r in db.state.of(Run) if r.role == "rote")
    db.submit("run.started", run_done, {"stream": "/s/d.jsonl", "pid": 3, "host": "m-d", "workspace": "pool-done"})
    db.submit("run.ended", run_done, {"outcome": "ok"})
    for d in (da, db):
        while pending := [t for t in d.running if not t.done()]:
            await asyncio.gather(*pending)

    peer: list[str | None] = ["pool-a"]

    async def fake_run(*args: str) -> str | None:
        if peer[0] is None:
            return None
        node = {"Name": f"{peer[0]}.example.invalid."}
        return json.dumps({"Node": node, "UserProfile": {"LoginName": "tagged-devices"}})

    monkeypatch.setattr(web, "run", fake_run)
    channel = web.Web(drives)
    tailnet = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
    loopback = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port, local_port = tailnet.sockets[0].getsockname()[1], loopback.sockets[0].getsockname()[1]
    try:
        status, reply = await ccu_post(
            port, {"kind": "change.reported", "subject": PR, "data": {"run": run_b, "head": H1}}
        )
        assert status == 200 and "seq" in reply
        while pending := [t for t in da.running if not t.done()]:
            await asyncio.gather(*pending)
        assert (da.state[PR].ask, da.state[PR].lane) == ("ask-1", "lane-a")
        reported = next(e for e in da.log.events() if e.kind == "change.reported" and e.subject == PR)
        assert reported.data["run"] == run_a

        status, reply = await ccu_post(
            port, {"kind": "ruling", "subject": "ci", "data": {"run": run_b, "words": "keep it fast"}}
        )
        assert status == 200 and "seq" in reply
        ruled = next(e for e in da.log.events() if e.kind == "ruling" and e.subject == "ci")
        assert ruled.data["run"] == run_a

        status, shown = await ccu_post(port, {"kind": "show", "subject": run_a})
        assert status == 200 and shown["workspace"] == "pool-a"

        before = da.state.seq
        status, spent = await ccu_post(port, {"kind": "spend", "subject": ""})
        assert status == 200 and "by" in spent
        status, logged = await ccu_post(port, {"kind": "log", "subject": PR, "data": {"of": "change.reported"}})
        assert status == 200 and [(e["kind"], e["data"]["run"]) for e in logged["events"]] == [
            ("change.reported", run_a)
        ]
        status, logged = await ccu_post(port, {"kind": "log", "subject": "", "data": {"text": "keep it", "limit": 5}})
        assert status == 200 and [e["seq"] for e in logged["events"]] == [ruled.seq]
        assert da.state.seq == before
        assert await ccu_post(port, {"kind": "decision.answered", "subject": "dec-1", "data": {"answer": "Merge"}}) == (
            403,
            {"refused": "decision.answered"},
        )

        peer[0] = "pool-stranger"
        assert await ccu_post(port, {"kind": "ruling", "subject": "x", "data": {"words": "no"}}) == (
            403,
            {"refused": "no open remote run for pool-stranger"},
        )
        peer[0] = "pool-done"
        assert await ccu_post(port, {"kind": "ruling", "subject": "x", "data": {"words": "no"}}) == (
            403,
            {"refused": "no open remote run for pool-done"},
        )
        peer[0] = None
        assert await ccu_post(port, {"kind": "ruling", "subject": "x", "data": {"words": "no"}}) == (
            403,
            {"refused": "no open remote run for peer"},
        )
        peer[0] = "pool-a"
        assert await ccu_post(local_port, {"kind": "ruling", "subject": "x", "data": {"words": "no"}}) == (
            403,
            {"refused": "no open remote run for peer"},
        )
        assert da.state.seq == before
    finally:
        tailnet.close()
        loopback.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_a_builders_ccu_change_over_the_tailnet_route_creates_the_change_and_its_approve_card(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", id, {}

    async def read_pr(id: str, effect: Effect, state: State) -> Outcome:
        head = effect.data["head"]
        return "change.read", effect.data["change"], {"asked": head, "head": head, **READ}

    async def grade_pr(id: str, effect: Effect, state: State) -> Outcome:
        head = effect.data["head"]
        return "change.graded", effect.data["change"], {"head": head, "read": head, "kind": None, "verdict": "green"}

    async def publish(id: str, effect: Effect, state: State) -> Outcome:
        return "post.published", effect.data["post"], {"ref": f"C1/{id}"}

    executors = {
        "react": noop,
        "judge": noop,
        "run.start": noop,
        "run.follow": noop,
        "change.read": read_pr,
        "change.grade": grade_pr,
        "publish": publish,
        "title": noop,
    }
    store, drives, daemon = make_drives(tmp_path, executors)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix the flake", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("task", "ask-1", {"brief": "fix it", "role": "builder"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    builder_run = next(r.id for r in daemon.state.of(Run) if r.role == "builder")
    daemon.submit(
        "run.started",
        builder_run,
        {"stream": "/s/b.jsonl", "pid": 1, "host": "m-1", "workspace": "pool-builder"},
    )
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)

    peer = ["pool-builder"]

    async def fake_run(*args: str) -> str | None:
        node = {"Name": f"{peer[0]}.example.invalid."}
        return json.dumps({"Node": node, "UserProfile": {"LoginName": "tagged-devices"}})

    monkeypatch.setattr(web, "run", fake_run)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    channel = web.Web(drives)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setenv("CCU_URL", f"http://127.0.0.1:{port}/")
    lead = {"headline": "Fix flake", "why": "Flaky CI", "what": "Fixes retry", "downstream": "None"}
    args = ["change", PR, "--head", H1, "--ready", "--lead", json.dumps(lead)]
    try:
        result = await asyncio.to_thread(CliRunner().invoke, cli.main, args)
        assert result.exit_code == 0, result.output
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        change = daemon.state[PR]
        assert (change.ask, change.lane, change.head, change.ready) == ("ask-1", "lane-a", H1, True)
        assert dict(change.lead) == lead
        approval = daemon.state[APPROVAL]
        assert approval.open and approval.wait.owner and approval.change == PR
        assert any(p.about == APPROVAL and p.ref for p in daemon.state.of(Post))

        peer[0] = "pool-other"
        refused = await asyncio.to_thread(CliRunner().invoke, cli.main, args)
        assert refused.exit_code == 1
        assert "no open remote run for pool-other" in refused.output
    finally:
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_cross_drive_pr_report_refuses_cleanly_over_remote_web_thread_and_preserves_local(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", id, {}

    executors = {k: noop for k in ("react", "judge", "run.start", "run.follow", "host.release", "change.read", "title")}
    store, drives, da = make_drives(tmp_path, executors, name="log.db", drive="drive-a")
    db = drives.open("drive-b")
    da.submit("owner.said", "C1/1.0", {"text": "fix a", "channel": "C1"})
    da.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    da.submit("task", "ask-1", {"brief": "work a", "role": "builder"})
    run_a = next(r.id for r in da.state.of(Run) if r.role == "builder")
    da.submit("run.started", run_a, {"stream": "/s/a.jsonl", "pid": 1, "host": "m-a", "workspace": "pool-a"})

    db.submit("owner.said", "C2/2.0", {"text": "fix b", "channel": "C2"})
    ask_b = f"ask-{db.state.seq}"
    db.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
    db.submit("task", ask_b, {"brief": "work b", "role": "builder"})
    run_b = next(r.id for r in db.state.of(Run) if r.role == "builder")
    db.submit("run.started", run_b, {"stream": "/s/b.jsonl", "pid": 2, "host": "m-b", "workspace": "pool-b"})
    db.submit("task", ask_b, {"brief": "local b", "role": "find"})
    local_b = next(r.id for r in db.state.of(Run) if r.role == "find")
    db.submit("run.started", local_b, {"stream": "/s/lb.jsonl", "pid": 3, "host": "local"})
    for d in (da, db):
        while pending := [t for t in d.running if not t.done()]:
            await asyncio.gather(*pending)

    peer = ["pool-a"]

    async def fake_run(*args: str) -> str | None:
        node = {"Name": f"{peer[0]}.example.invalid."}
        return json.dumps({"Node": node, "UserProfile": {"LoginName": "tagged-devices"}})

    for k in ("CCU_RUN", "CCU_RUN_FILE", "CCU_DRIVE", "CCU_URL"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(web, "run", fake_run)
    monkeypatch.setattr(cli, "HOME", tmp_path)

    channel = web.Web(drives)
    await channel.listen(0)
    assert channel._thread is not None and channel._thread.is_alive()
    assert channel._loop is not None and channel._loop is not asyncio.get_running_loop()

    async def bind_remote() -> int:
        srv = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
        channel._servers.append(srv)
        return srv.sockets[0].getsockname()[1]

    rport = await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(bind_remote(), channel._loop))
    sock_srv = await drives.listen(tmp_path / "ccu.sock")
    monkeypatch.setenv("CCU_URL", f"http://127.0.0.1:{rport}/")
    try:
        res_a = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", PR, "--head", H1, "--hold", "owner-a hold"]
        )
        assert res_a.exit_code == 0, res_a.output
        while pending := [t for t in da.running if not t.done()]:
            await asyncio.gather(*pending)
        assert (da.state[PR].ask, da.state[PR].lane, da.state[PR].head, da.state[PR].why) == (
            "ask-1", "lane-a", H1, "owner-a hold"
        )

        peer[0] = "pool-b"
        da_seq, db_seq, db_evs = da.state.seq, db.state.seq, len(db.log.events())
        res_b = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", PR, "--head", H2, "--hold", "drive-b hold"]
        )
        assert res_b.exit_code == 1 and f"{PR} belongs to another drive" in res_b.output
        assert all(leak not in res_b.output for leak in ("drive-a", "lane-a", "ask-1", "owner-a hold", run_a, H1))
        assert (da.state.seq, da.state[PR].head, da.state[PR].why, store.subject_drives(PR)) == (
            da_seq, H1, "owner-a hold", [("drive-a", "Change")]
        )
        assert PR not in db.state.subjects and (db.state.seq, len(db.log.events())) == (db_seq, db_evs)
        assert not store.db.in_transaction

        with pytest.raises(sqlite3.IntegrityError, match="another drive"), store.db:
            store.of("drive-b").persist(db.state, db.state.put(da.state[PR]), {})
        assert not store.db.in_transaction

        def fail_unrelated(*args: Any, **kwargs: Any) -> Any:
            raise sqlite3.IntegrityError("UNIQUE constraint failed: events.seq")

        with monkeypatch.context() as mp, pytest.raises(sqlite3.IntegrityError, match="UNIQUE constraint failed"):
            mp.setattr(db.log, "append", fail_unrelated)
            db.answer({"kind": "change.reported", "subject": PR, "data": {"run": run_b, "head": H2}}, local=False)

        pr_b = f"{PR.partition('#')[0]}#99"
        res_ok = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", pr_b, "--head", H2, "--hold", "drive-b own"]
        )
        assert res_ok.exit_code == 0, res_ok.output
        while pending := [t for t in db.running if not t.done()]:
            await asyncio.gather(*pending)
        assert (db.state[pr_b].lane, db.state[pr_b].head, db.state[pr_b].why, store.subject_drives(pr_b)) == (
            "lane-b", H2, "drive-b own", [("drive-b", "Change")]
        )

        monkeypatch.delenv("CCU_URL")
        loc_ok = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", PR, "--hold", "local terminal hold"]
        )
        assert loc_ok.exit_code == 0, loc_ok.output
        assert da.state[PR].why == "local terminal hold"

        monkeypatch.setenv("CCU_RUN", local_b)
        monkeypatch.setenv("CCU_DRIVE", "drive-b")
        loc_ref = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", PR, "--head", H2, "--hold", "local cross"]
        )
        assert loc_ref.exit_code == 1 and f"{PR} belongs to another drive" in loc_ref.output
        assert "dropped" not in loc_ref.output and "drive-a" not in loc_ref.output
    finally:
        sock_srv.close()
        await sock_srv.wait_closed()
        await channel.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_history_from_real_log_names_what_finished_for_which_ask_and_why(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "web/1", {"text": "Add a slugify function to textkit"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-main", "channel": None})
        daemon.submit("run.ended", "run-2", {"outcome": "ok", "dollars": 0.27, "result": "Dispatched implementation task."})
        daemon.submit("task", "ask-1", {"brief": "Add a slugify function to textkit", "role": "implement", "repo": "o/r"})
        daemon.submit("run.ended", "run-4", {"outcome": "unstarted", "result": "KeyError: 'cursor_env'"})
        daemon.submit("decide", "ask-1", {"doc": QUESTION})
        daemon.submit("decision.answered", "dec-6", {"answer": "Yes"})

        hist = channel.page(drive="drive-a")["history"]
        assert all("swears" not in m for m in hist)
        asked = next(m for m in hist if m["kind"] == "owner.said")
        assert (asked["label"], asked["ask"]) == ("You asked", "ask-1")
        assert not any(m["subject"] == "run-2" for m in hist)

        turns = {}
        for dollars, used in ((0.31, 100), (0.50, 160)):
            turn = next(r.id for r in daemon.state.live(Run) if r.role == "owner")
            ended = {"outcome": "ok", "dollars": dollars, "session": "s1", "tokens": {"input": used}}
            daemon.submit("run.ended", turn, ended)
            turns[turn] = daemon.state[turn].dollars
            assert not any(m["subject"] == turn for m in channel.page(drive="drive-a")["history"])
            daemon.submit("lane.asked", "lane-main", {"text": "and a test for it"})
        assert list(turns.values()) == pytest.approx([0.31, 0.19])
        failed = next(m for m in hist if m["subject"] == "run-4")
        assert (failed["label"], failed["status"], failed["ask"]) == ("Implementer failed", "failed", "ask-1")
        assert failed["text"] == "Add a slugify function to textkit"
        assert failed["reason"] == "unstarted: KeyError: 'cursor_env'"
        decided = next(m for m in hist if m["kind"] == "decision.answered")
        assert (decided["label"], decided["text"], decided["ask"]) == ("You decided", "Roll back?: Yes", "ask-1")
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_a_stopped_run_shows_once_in_history_with_its_reason_said_once(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "web/1", {"text": "Add a slugify function to textkit"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-main", "channel": None})
        daemon.submit("task", "ask-1", {"brief": "Add a slugify function to textkit", "role": "implement", "repo": "o/r"})
        why = "stopped: Reviewed head is merged"
        daemon.submit("run.ended", "run-3", {"outcome": "stopped", "result": why})
        daemon.submit("run.ended", "run-3", {"outcome": "lost", "result": why})

        daemon.submit("task", "ask-1", {"brief": "Add its tests", "role": "implement", "repo": "o/r"})
        late = next(r for r in daemon.state.live(Run) if r.role == "implement")
        daemon.submit("deadline.fired", late.id, {"deadline": late.wait.deadline})
        assert not daemon.state[late.id].open
        daemon.submit("run.ended", late.id, {"outcome": "stopped", "result": "stopped: superseded"})

        ended = [m for m in channel.page(drive="drive-a")["history"] if m["subject"] in ("run-3", late.id)]
        assert [(m["subject"], m["text"], m["reason"]) for m in ended] == [
            ("run-3", "Add a slugify function to textkit", "Reviewed head is merged"),
            (late.id, "Add its tests", "superseded"),
        ]
        first = (ended[0]["label"], ended[0]["status"], ended[0]["at"])
        assert first == ("Implementer stopped", "stopped", daemon.state["run-3"].finished)
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_merged_prs_from_change_read_count_once(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "fix the flake", "channel": "C1"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
        daemon.submit("task", "ask-1", {"brief": "fix it"})
        daemon.submit("change.reported", PR, {"run": "run-3", "head": H1})
        daemon.submit("change.read", PR, {"asked": H1, "head": H1, **READ})
        daemon.submit("change.read", PR, {"asked": H1, "head": H1, **(READ | {"state": "merged"})})
        daemon.submit("change.read", PR, {"asked": H1, "head": H1, **(READ | {"state": "merged"})})
        hook = {"guid": "g1", "event": "pull_request", "numbers": [7], "state": "merged", "head": H1}
        daemon.submit("github", "o/r", hook)
        merged = [m for m in channel.page(drive="drive-a")["history"] if m["kind"] == "merged"]
        assert len(merged) == 1 and merged[0]["subject"] == PR and merged[0]["text"] == READ["title"]
    finally:
        cleanup_drives(store, drives)


def test_ask_status_for_decision_child_empty_turn_failed_task_and_unanswered() -> None:
    def ask_st(story: Story, aid: str) -> tuple[str, str | None]:
        return pages.ask_status(story.state[aid], pages.ask_summaries(story.state))

    story = Story()
    story("owner.said", "web/1", text="Roll back the deploy?")
    ask = f"ask-{story.state.seq}"
    story("judge.answered", ask, question="route", lane=MAIN, channel=None)
    turn = story.state[MAIN].run
    story("decide", ask, doc=QUESTION)
    decision = f"dec-{story.state.seq}"
    story("run.ended", turn, outcome="ok")
    assert story.state[ask].wait == until(decision) and ask_st(story, ask) == ("waiting on you", None)

    story = Story()
    story("lane.asked", "lane-a", text="Check the release")
    ask = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert story.state[ask].wait == OWNER and ask_st(story, ask) == ("idle", None)
    assert [r["status"] for r in run.projection(story.state, "lane-a")["open"] if r["id"] == ask] == ["idle"]
    story("task", ask, brief="Verify release artifacts")
    assert ask_st(story, ask) == ("working", None)
    story("run.ended", f"run-{story.state.seq}", outcome="failed", result="Boom")
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert ask_st(story, ask) == ("idle", None)

    owner_story = Story()
    owner_story("owner.said", "web/1", text="Fix the broken job")
    owner_ask_id = f"ask-{owner_story.state.seq}"
    owner_story("judge.answered", owner_ask_id, question="route", lane=MAIN, channel=None)
    turn = owner_story.state[MAIN].run
    owner_story("task", owner_ask_id, brief="Patch job")
    worker = f"run-{owner_story.state.seq}"
    owner_story("run.ended", turn, outcome="ok")
    owner_story("run.ended", worker, outcome="failed", result="Boom")
    owner_story("run.ended", owner_story.state[MAIN].run, outcome="ok")
    owner_story("run.ended", owner_story.state[MAIN].run, outcome="ok")
    assert ask_st(owner_story, owner_ask_id) == ("unanswered", None)


def test_run_asks_distinguishes_working_and_idle_on_shared_lane() -> None:
    base = State().put(
        Lane(id="lane-a", wait=until("run-9"), channel="C1", run="run-9"),
        Ask(id="ask-1", wait=until("run-9"), words="Idle backlog item", source="ask-1", lane="lane-a"),
        Ask(id="ask-2", wait=until("run-9"), words="Fix webhook retry", source="ask-2", lane="lane-a"),
    )
    unassigned = base.put(Run(id="run-9", wait=Wait(deadline=60.0), role="owner", about="lane-a", lane="lane-a", started=5.0))
    u_sums = pages.ask_summaries(unassigned)
    assert [(u_sums[aid].status, u_sums[aid].has_work, u_sums[aid].on) for aid in ("ask-1", "ask-2")] == [
        ("idle", False, ()),
        ("idle", False, ()),
    ]
    assert [(r["id"], r["status"]) for r in run.projection(unassigned, "lane-a")["open"]] == [
        ("ask-1", "idle"),
        ("ask-2", "idle"),
    ]

    assigned = base.put(
        Run(
            id="run-9",
            wait=Wait(deadline=60.0),
            role="owner",
            about="lane-a",
            lane="lane-a",
            asks=frozenset({"ask-2"}),
            started=5.0,
            progress="Inspecting retry logs",
        )
    )
    a_sums = pages.ask_summaries(assigned)
    assert (a_sums["ask-1"].status, a_sums["ask-1"].has_work, a_sums["ask-1"].on) == ("idle", False, ())
    assert (a_sums["ask-2"].status, a_sums["ask-2"].has_work, a_sums["ask-2"].on, a_sums["ask-2"].progress) == (
        "working",
        True,
        ("run-9",),
        "Inspecting retry logs",
    )
    assert [(r["id"], r["status"]) for r in run.projection(assigned, "lane-a")["open"]] == [
        ("ask-1", "idle"),
        ("ask-2", "working"),
    ]


def test_run_projection_and_drive_detail_scale_linearly(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"waiting": 0, "told": 0, "steps": 0}
    real_waiting, real_told = reduce.waiting, reduce.told
    real_get, real_of, real_live, real_linked = State.__getitem__, State.of, State.live, State.linked

    def counted_waiting(state: State, ask: Ask) -> set[str]:
        calls["waiting"] += 1
        return real_waiting(state, ask)

    def counted_told(state: State, ask: Ask) -> list[Post]:
        calls["told"] += 1
        return real_told(state, ask)

    def counted_get(self: State, key: str) -> Any:
        calls["steps"] += 1
        return real_get(self, key)

    def counted_of(self: State, cls: type) -> Any:
        calls["steps"] += len(self.subjects)
        return real_of(self, cls)

    def counted_live(self: State, cls: type) -> Any:
        calls["steps"] += len(self.subjects.active)
        return real_live(self, cls)

    def counted_linked(self: State, link: str, id: str) -> Any:
        res = real_linked(self, link, id)
        calls["steps"] += len(res)
        return res

    monkeypatch.setattr(reduce, "waiting", counted_waiting)
    monkeypatch.setattr(reduce, "told", counted_told)
    monkeypatch.setattr(State, "__getitem__", counted_get)
    monkeypatch.setattr(State, "of", counted_of)
    monkeypatch.setattr(State, "live", counted_live)
    monkeypatch.setattr(State, "linked", counted_linked)

    def measure_many(n: int) -> tuple[int, int, int]:
        subjects: list[Subject] = [
            Lane(id=MAIN, wait=OWNER, channel="web/lane-main"),
            Lane(id=META, wait=OWNER, channel="web/lane-meta"),
        ]
        for i in range(1, n + 1):
            did = f"defect-{i}.0"
            d_ask, u_ask, h_ask = f"ask-{3 * i - 2}", f"ask-{3 * i - 1}", f"ask-{3 * i}"
            subjects.extend(
                (
                    Defect(id=did, wait=None, signatures=(f"sig.{i}",), tasked=2, ask=d_ask),
                    Ask(id=d_ask, wait=OWNER, words=f"Fix sig.{i}", source=did, lane=META),
                    Ask(id=u_ask, wait=OWNER, words=f"Owner question {i}", source=f"web/u{i}", lane=MAIN),
                    Ask(id=h_ask, wait=OWNER, words=f"Heard question {i}", source=f"web/h{i}", lane=MAIN),
                    Post(
                        id=f"post-{i}",
                        wait=None,
                        about=h_ask,
                        channel="web/lane-main",
                        doc={"blocks": [{"kind": "text", "text": "Noted."}]},
                        at=1.0,
                        ref=f"web/p{i}",
                    ),
                )
            )
        state = State().put(*subjects)
        calls.update(waiting=0, told=0, steps=0)
        proj = run.projection(state, META)
        assert len(proj["open"]) == n and all(r["status"] == "idle" for r in proj["open"])
        assert calls["waiting"] == 0 and calls["told"] == 0
        proj_steps = calls["steps"]
        calls["steps"] = 0
        web.drive_detail("ask-1", state, 0.0, {"history": [], "more": None})
        assert calls["waiting"] == 0 and calls["told"] == 0
        return len(state.subjects), proj_steps, calls["steps"]

    n2, proj_2, det_2 = measure_many(2)
    n200, proj_200, det_200 = measure_many(200)
    assert proj_200 / n200 <= proj_2 / n2 + 2
    assert det_200 / n200 <= det_2 / n2 + 2

    def measure_chain(n: int) -> tuple[int, int, int]:
        subjects: list[Subject] = [
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Lane(id="lane-b", wait=OWNER, channel="C2"),
        ]
        for i in range(1, n + 1):
            aid = f"ask-{i}"
            parent = None if i == 1 else f"ask-{i - 1}"
            source = "web/1" if i == 1 else aid
            lane = "lane-a" if i == 1 else "lane-b"
            child = f"ask-{i + 1}" if i < n else "dec-900"
            wait = until(child, "task-900") if i == n else until(child)
            subjects.append(Ask(id=aid, wait=wait, words=f"Chain step {i}", source=source, lane=lane, parent=parent))
        subjects.extend(
            (
                Decision(id="dec-900", wait=OWNER, ask=f"ask-{n}", lane="lane-b", doc=QUESTION, title="Roll back?"),
                Task(id="task-900", wait=until("run-900"), ask=f"ask-{n}", lane="lane-b", role="builder", brief="Run"),
                Run(id="run-900", wait=Wait(deadline=60.0), role="builder", about="task-900", lane="lane-b", started=10.0),
            )
        )
        state = State().put(*subjects)
        calls["steps"] = 0
        proj = run.projection(state, "lane-a")
        assert [(r["id"], r["status"]) for r in proj["open"]] == [("ask-1", "waiting on you")]
        proj_steps = calls["steps"]
        calls["steps"] = 0
        detail = web.drive_detail("ask-1", state, 0.0, {"history": [], "more": None})
        assert detail["state"] == "waiting on you" and [d["id"] for d in detail["decisions"]] == ["dec-900"]
        return n, proj_steps, calls["steps"]

    n3, cproj_3, cdet_3 = measure_chain(3)
    n200c, cproj_200, cdet_200 = measure_chain(200)
    assert cproj_200 / n200c <= cproj_3 / n3 + 2
    assert cdet_200 / n200c <= cdet_3 / n3 + 2


@pytest.mark.anyio
async def test_run_steps_route_requires_dashboard_token_and_paginates_stream(tmp_path: Path) -> None:
    stream = tmp_path / "run-2.jsonl"
    stream.write_text(
        "\n".join(
            [
                json.dumps({"type": "ccu.start", "host": "local"}),
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {
                            "content": [{"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "ls"}}]
                        },
                    }
                ),
                json.dumps(
                    {
                        "type": "user",
                        "message": {"content": [{"type": "tool_result", "tool_use_id": "t1", "content": "a.py"}]},
                    }
                ),
            ]
        )
        + "\n"
    )
    store, drives, daemon = make_drives(tmp_path)
    daemon.submit("owner.said", "web/1", {"text": "check files"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("run.started", "run-2", {"host": "local", "stream": str(stream), "pid": 1})
    channel = web.Web(drives)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def get(path: str, token: str | None) -> tuple[bytes, bytes]:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        hdr = "" if token is None else f"X-Ccu-Token: {token}\r\n"
        writer.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{hdr}\r\n".encode())
        raw = await reader.read()
        writer.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        return head.split(b"\r\n")[0], body

    try:
        assert (await get("/api/run/run-2/steps", channel.token))[0] == b"HTTP/1.1 400 Bad Request"
        assert (await get("/api/run/run-2/steps?drive=drive-a", None))[0] == b"HTTP/1.1 403 Forbidden"
        assert (await get("/api/run/run-2/steps?drive=drive-a", "wrong"))[0] == b"HTTP/1.1 403 Forbidden"
        assert (await get("/api/run/run-999/steps?drive=drive-a", channel.token))[0] == b"HTTP/1.1 404 Not Found"
        status, body = await get("/api/run/run-2/steps?drive=drive-a&after=0", channel.token)
        assert status == b"HTTP/1.1 200 OK"
        payload = json.loads(body)
        assert payload["next"] is None and len(payload["steps"]) == 1
        assert (payload["steps"][0]["tool"], payload["steps"][0]["ok"], payload["steps"][0]["output"]) == (
            "Bash",
            True,
            "a.py",
        )
    finally:
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_act_refuses_every_write_action_from_a_custom_frame(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
    before = daemon.state.seq
    channel = web.Web(drives)
    actions = ("answer:dec-1", "key:dec-1", "undo:dec-1", "question", "ask:q1", "review:o/r#1", "stop:task-1")
    for action in actions:
        status, reply = await channel.act(
            {"drive": "drive-a", "action": action, "value": "Merge", "fromCustom": True}, True, daemon
        )
        assert status == 403
        assert json.loads(reply.partition(b"\r\n\r\n")[2])["error"] == web.CUSTOM
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    here = f"http://127.0.0.1:{port}"
    try:
        for action in actions:
            payload = {"action": action, "value": "Merge", "fromCustom": True}
            assert await posted(port, here, channel.token, payload) == b"HTTP/1.1 403 Forbidden"
        assert daemon.state.seq == before
        assert await posted(port, here, channel.token, {"action": "question", "value": "hi", "request_id": "req-1"}) == b"HTTP/1.1 200 OK"
        assert daemon.state.seq > before
    finally:
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_picture_served_refuses_parent_traversal_while_allowing_root_symlinks(tmp_path: Path) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_text("top secret")
    linked_dir = tmp_path / "linked"
    linked_dir.mkdir()
    (linked_dir / "asset.js").write_text("export const ok = 1;")
    root = tmp_path / "root"
    root.mkdir()
    (root / "visual.html").write_text("<html></html>")
    (root / "node_modules").symlink_to(linked_dir)

    async def get(port: int, path: str) -> tuple[bytes, bytes]:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode())
        await writer.drain()
        raw = await reader.read()
        writer.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        return head.splitlines()[0], body

    async with await asyncio.start_server(picture.served(root), "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        assert await get(port, "/visual.html") == (b"HTTP/1.1 200 OK", b"<html></html>")
        assert await get(port, "/node_modules/asset.js") == (b"HTTP/1.1 200 OK", b"export const ok = 1;")
        for bad in ("/../secret.txt", "/%2e%2e/secret.txt", "/a/../../secret.txt", "/%2e%2e%2fsecret.txt"):
            status, body = await get(port, bad)
            assert status == b"HTTP/1.1 404 Not Found" and body == b""


@pytest.mark.anyio
async def test_history_routes_reused_pr_number_titles_and_asks_separately(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "old ask", "channel": "C1"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
        daemon.submit("task", "ask-1", {"brief": "old work"})
        daemon.submit("change.reported", PR, {"run": "run-3", "head": H1})
        daemon.submit("change.read", PR, {"asked": H1, "head": H1, **(READ | {"title": "old PR", "node": "PR_old"})})
        old_merge = {
            "guid": "g1",
            "event": "pull_request",
            "action": "closed",
            "numbers": [7],
            "state": "merged",
            "head": H1,
            "title": "old PR",
        }
        daemon.submit("github", "o/r", old_merge)

        daemon.submit("owner.said", "C1/2.0", {"text": "new ask", "channel": "C1"})
        new_ask = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", new_ask, {"question": "route", "lane": "lane-a", "channel": "C1"})
        daemon.submit("task", new_ask, {"brief": "new work"})
        new_run = next(r.id for r in daemon.state.of(Run) if r.role == "builder" and r.id != "run-3")
        daemon.submit("change.reported", PR, {"run": new_run, "head": H2})

        pending_opened = [m for m in channel.page(drive="drive-a")["history"] if m["kind"] == "change.reported"]
        assert (pending_opened[-1]["ask"], pending_opened[-1]["text"]) == (new_ask, PR)

        report = {"run": new_run, "head": H2, "seq": daemon.state.seq}
        daemon.submit(
            "change.read",
            PR,
            {"asked": H2, "head": H2, **(READ | {"title": "new PR", "node": "PR_new", "home": "o/r", "report": report})},
        )
        new = next(c for c in daemon.state.of(Change) if c.id != PR)
        new_merge = {
            "guid": "g2",
            "event": "pull_request",
            "action": "closed",
            "numbers": [7],
            "state": "merged",
            "head": H2,
            "title": "new PR",
        }
        daemon.submit("github", "o/r", new_merge)

        hist = channel.page(drive="drive-a")["history"]
        opened_m = [m for m in hist if m["kind"] == "change.reported"]
        merged_m = [m for m in hist if m["kind"] == "merged"]
        assert [(m["subject"], m["ask"], m["text"]) for m in opened_m] == [
            (PR, "ask-1", "old PR"),
            (new.id, new_ask, "new PR"),
        ]
        assert [(m["subject"], m["ask"], m["text"]) for m in merged_m] == [
            (PR, "ask-1", "old PR"),
            (new.id, new_ask, "new PR"),
        ]
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_history_rereport_of_known_pr_with_unmatched_head_keeps_title(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        pr_title = "run: 🐛 a builder cut off mid-work"
        h3, h4 = "3" * 40, "4" * 40
        daemon.submit("owner.said", "C1/1.0", {"text": "fix cutoff", "channel": "C1"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
        daemon.submit("task", "ask-1", {"brief": "first attempt"})
        daemon.submit("change.reported", PR, {"run": "run-3", "head": H1})
        daemon.submit("change.read", PR, {"asked": H1, "head": H1, **(READ | {"title": pr_title, "node": "PR_1"})})
        daemon.submit("task", "ask-1", {"brief": "second attempt"})
        second_run = next(r.id for r in daemon.state.of(Run) if r.role == "builder" and r.id != "run-3")
        daemon.submit("change.reported", PR, {"run": second_run, "head": H2})
        daemon.submit("change.reported", PR, {"run": "run-3", "head": h3})
        daemon.submit("change.read", PR, {"asked": h3, "head": h3, **(READ | {"title": pr_title, "node": "PR_1"})})
        merged = {
            "guid": "g1",
            "event": "pull_request",
            "action": "closed",
            "numbers": [7],
            "state": "merged",
            "head": h3,
            "title": pr_title,
        }
        daemon.submit("github", "o/r", merged)
        daemon.submit("change.reported", PR, {"run": second_run, "head": h4})

        assert web.resolve_change(daemon.state, "o/r", 7, run=second_run, head=H2) is None
        assert web.resolve_change(daemon.state, "o/r", 7, run=second_run, head=h4) is None
        opened_m = [m for m in channel.page(drive="drive-a")["history"] if m["kind"] == "change.reported"]
        assert [(m["ask"], m["text"]) for m in opened_m] == [("ask-1", pr_title)] * 4
    finally:
        cleanup_drives(store, drives)


def test_history_url_reported_change_resolves_to_id_and_title() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="old ask", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="old work")
    story("change.reported", PR, run="run-3", head=H1)
    story("change.read", PR, asked=H1, head=H1, **(READ | {"title": "old PR", "node": "PR_old"}))
    ev = Event(
        story.state.seq + 1,
        1.0,
        "change.reported",
        "https://github.com/o/r/pull/7",
        {"run": "run-3", "head": H1},
    )
    got = web.moment(ev, story.state, web.lane_names(story.state))
    assert got is not None
    assert (got["label"], got["subject"], got["text"], got["ask"]) == ("PR opened", PR, "old PR", "ask-1")


def test_history_rereport_from_other_ask_keeps_change_title() -> None:
    story = Story()
    story.at = 100.0
    story("owner.said", "C1/1.0", text="first ask", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="first work")
    story("change.reported", PR, run="run-3", head=H1)
    story("change.read", PR, asked=H1, head=H1, **(READ | {"title": "old PR", "node": "PR_1"}))
    story.at = 110.0
    story("owner.said", "C1/2.0", text="rebase ask", channel="C1")
    other_ask = f"ask-{story.state.seq}"
    story("judge.answered", other_ask, question="route", lane="lane-a", channel="C1")
    story("task", other_ask, brief="rebase work")
    other_run = next(r.id for r in story.state.of(Run) if r.role == "builder" and r.id != "run-3")

    names = web.lane_names(story.state)
    open_ev = Event(story.state.seq + 1, 120.0, "change.reported", PR, {"run": other_run, "head": H2})
    got_open = web.moment(open_ev, story.state, names)
    assert got_open is not None and got_open["subject"] == PR and got_open["text"] == "old PR"

    h3 = "3" * 40
    story.at = 130.0
    merged = {
        "guid": "g1",
        "event": "pull_request",
        "action": "closed",
        "numbers": [7],
        "state": "merged",
        "head": h3,
        "title": "old PR",
    }
    story("github", "o/r", **merged)
    legacy = story.state.put(replace(story.state[PR], head_seq=0))
    assert web.resolve_change(legacy, "o/r", 7, run=other_run, head=H2) is None
    got_before_merge = web.moment(open_ev, legacy, web.lane_names(legacy))
    assert got_before_merge is not None and got_before_merge["text"] == "old PR"

    late_ev = Event(story.state.seq + 1, 140.0, "change.reported", PR, {"run": other_run, "head": H2})
    got_after_merge = web.moment(late_ev, legacy, web.lane_names(legacy))
    assert got_after_merge is not None and got_after_merge["text"] == "old PR"


def test_history_unread_pr_report_falls_back_to_run_title() -> None:
    story = Story()
    story.at = 100.0
    story("owner.said", "C1/1.0", text="land the fix", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="land PR 243")
    run_id = next(r.id for r in story.state.of(Run) if r.role == "builder")
    result = "PR 243 held for fix-landing, not merged after checks failed."
    heading = "PR 243 held for fix-landing, not merged"
    story("run.ended", run_id, outcome="ok", result=result)
    story("titled", run_id, title=heading, text=result)
    assert "o/r#243" not in story.state.subjects

    names = web.lane_names(story.state)
    for raw in ("https://github.com/o/r/pull/243", "o/r#243"):
        ev = Event(story.state.seq + 1, 110.0, "change.reported", raw, {"run": run_id, "head": H1})
        got = web.moment(ev, story.state, names)
        assert got is not None
        assert (got["label"], got["subject"], got["text"], got["ask"]) == ("PR opened", "o/r#243", heading, "ask-1")


@pytest.mark.anyio
async def test_history_page_fills_rendered_moments_past_skipped_owner_turns_and_reports_range(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "PAGE", 3)
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "web/1", {"text": "Ship the fix"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
        daemon.submit("decide", "ask-1", {"doc": QUESTION})
        dec_id = f"dec-{daemon.state.seq}"
        daemon.submit("decision.answered", dec_id, {"answer": "Yes", "source": "web"})
        for i in range(6):
            turn = next(r.id for r in daemon.state.live(Run) if r.role == "owner")
            daemon.submit("run.ended", turn, {"outcome": "ok", "result": f"turn {i}"})
            daemon.submit("lane.asked", MAIN, {"text": f"follow up {i}"})

        page1 = channel.page(drive="drive-a")
        kinds = [m["kind"] for m in page1["history"]]
        assert len(page1["history"]) == 3
        assert "decision.answered" in kinds
        assert page1["range"] == {
            "from": page1["history"][0]["at"],
            "to": page1["history"][-1]["at"],
            "complete": page1["more"] is None,
        }
    finally:
        cleanup_drives(store, drives)


def test_free_text_answers_never_surface_as_titles_lane_names_cost_labels_or_for_titles() -> None:
    story = Story()
    secret = "Use option B with signing token sk_live_secret_9876543210_never_expose_in_headings"
    story(
        "owner.said",
        "https://acme.slack.com/archives/C1/p1800000000000100",
        text="Configure billing webhook",
        channel="C1",
    )
    story("judge.answered", "ask-1", question="route", lane="lane-billing", channel="C1")
    card_doc = {
        "title": "Provide webhook secret",
        "blocks": [{"kind": "options", "options": [{"label": "Rotate"}, {"label": "Skip"}]}],
    }
    story("decide", "ask-1", doc=card_doc)
    dec_id, post_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1800000000000500")

    reply_link = "https://acme.slack.com/archives/C1/p1800000000000900"
    reply_effects = story("owner.said", reply_link, text=secret, channel="C1", thread="1800000000.000500")
    ans_ask = f"ask-{story.state.seq}"
    assert "title" not in story.kinds(reply_effects)
    assert pages.ask_heading(story.state, story.state[ans_ask]) == "Provide webhook secret"

    route_effects = story("judge.answered", ans_ask, question="route", answers=True, status=False, channel="C1")
    assert "title" not in story.kinds(route_effects)
    assert story.state[dec_id].answer == secret
    story("titled", ans_ask, title="Brief Title Summarizing the Request")
    story("titled", ans_ask, title=secret[:40])
    assert story.state[ans_ask].title is None

    run_id = "run-999"
    state = story.state.put(
        Run(
            id=run_id,
            wait=None,
            role="owner",
            about="lane-billing",
            lane="lane-billing",
            asks=frozenset({ans_ask}),
            outcome="ok",
            dollars=1.25,
            finished=story.at,
        )
    )
    untitled_doc = {"blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}]}]}
    state = state.put(
        Decision(id="dec-bare", wait=None, ask="ask-1", lane="lane-bare", doc=untitled_doc, answer=secret),
        Lane(id="lane-bare", wait=OWNER, channel="web/lane-bare"),
        Ask(id="ask-bare", wait=None, words=secret, source="C1/999", about="dec-bare", lane="lane-bare"),
        Run(
            id="run-bare",
            wait=None,
            role="builder",
            about="ask-bare",
            lane="lane-bare",
            outcome="ok",
            dollars=0.75,
            finished=story.at,
        ),
    )

    names = web.lane_names(state)
    events = [
        Event(10, story.at, "owner.said", reply_link, {"text": secret, "channel": "C1", "thread": "1800000000.000500"}),
        Event(11, story.at, "decision.answered", dec_id, {"answer": secret}),
        Event(12, story.at, "run.ended", "run-bare", {"outcome": "ok", "dollars": 0.75}),
    ]
    hist = [m for e in events if (m := web.moment(e, state, names))]
    detail = web.drive_detail("ask-1", state, story.at, {"history": hist, "more": None})

    assert pages.ask_heading(state, state[ans_ask]) == "Provide webhook secret"
    assert pages.ask_heading(state, state["ask-bare"]) == "Configure billing webhook"
    assert pages.lane_name(state, "lane-bare") == "Configure billing webhook"
    assert web.about_title(state, "run-bare", names) == ("ask-bare", "Configure billing webhook")
    assert web.about_title(state, run_id, names)[1] == "Provide webhook secret"
    assert secret[:20] not in json.dumps({"names": names, "hist": hist, "detail": detail})


def test_a_run_on_an_answer_only_ask_never_shows_its_own_title_over_the_safe_heading() -> None:
    story = Story()
    secret = "Use token zebra-private-473 for Rotate"
    story("owner.said", "web/1", text="Configure billing webhook")
    story("judge.answered", "ask-1", question="route", lane="lane-billing", channel=None)
    card_doc = {
        "title": "Choose credentials",
        "blocks": [{"kind": "options", "options": [{"label": "Rotate"}, {"label": "Skip"}]}],
    }
    story("decide", "ask-1", doc=card_doc)
    dec_id = f"dec-{story.state.seq}"
    story("decision.answered", dec_id, answer=secret)
    story("task", "ask-1", brief="Rotate webhook secret", role="builder")
    task_run = f"run-{story.state.seq}"
    story("run.ended", task_run, outcome="ok", result="Done.", dollars=1.0)
    task_end = Event(story.state.seq, story.at, "run.ended", task_run, {"outcome": "ok", "dollars": 1.0})

    state = story.state.put(
        Ask(id="ask-ans", wait=None, words=secret, source="C1/9", about=dec_id, lane="lane-billing"),
        Run(
            id="run-ans",
            wait=None,
            role="builder",
            about="ask-ans",
            lane="lane-billing",
            outcome="ok",
            result="Updated the billing webhook configuration and verified delivery.",
            dollars=0.5,
            finished=story.at,
            title="Shortened secret title",
        ),
    )
    ans_end = Event(story.state.seq + 1, story.at, "run.ended", "run-ans", {"outcome": "ok", "dollars": 0.5})

    assert web.run_title(state, state["run-ans"]) is None
    names = web.lane_names(state)
    hist = {m["subject"]: m for e in (task_end, ans_end) if (m := web.moment(e, state, names))}
    assert hist[task_run]["text"] == "Rotate webhook secret"
    assert hist["run-ans"]["text"] == "Choose credentials"
    assert "zebra-private-473" not in json.dumps(hist)


def test_history_does_not_borrow_later_picks_for_earlier_answers() -> None:
    story = Story()
    story("owner.said", "https://acme.slack.com/archives/C1/p1800000000000100", text="Rotate creds", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-creds", channel="C1")
    card_doc = {
        "title": "Choose credentials",
        "blocks": [{"kind": "options", "options": [{"label": "Rotate"}, {"label": "Skip"}]}],
    }
    story("decide", "ask-1", doc=card_doc)
    dec_id, post_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1800000000000500")

    reply_link = "https://acme.slack.com/archives/C1/p1800000000000900"
    story("owner.said", reply_link, text="Rotate with retention=30", channel="C1", thread="1800000000.000500")
    ans_ask = f"ask-{story.state.seq}"
    story("judge.answered", ans_ask, question="route", answers=True, status=False, channel="C1")
    story("decision.undone", dec_id, source="web")
    story("decision.answered", dec_id, answer="Skip for now", source="web")
    story("judge.answered", dec_id, question="picks", answer="Skip for now", picked=["Skip"])

    events = [
        Event(
            10,
            1.0,
            "owner.said",
            reply_link,
            {"text": "Rotate with retention=30", "channel": "C1", "thread": "1800000000.000500"},
        ),
        Event(11, 2.0, "decision.answered", dec_id, {"answer": "Rotate with retention=30"}),
        Event(12, 3.0, "decision.answered", dec_id, {"answer": "Skip for now"}),
    ]
    names = web.lane_names(story.state)
    hist = [m for e in events if (m := web.moment(e, story.state, names))]
    assert [m["text"] for m in hist] == [
        "Choose credentials: answered",
        "Choose credentials: answered",
        "Choose credentials: Skip",
    ]


@pytest.mark.anyio
async def test_history_page_renders_each_candidate_once_and_dedupes_across_chunks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "PAGE", 3)
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "web/1", {"text": "Ship the fix"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
        daemon.submit("task", "ask-1", {"brief": "Run migration", "role": "builder"})
        worker = f"run-{daemon.state.seq}"
        daemon.submit("run.ended", worker, {"outcome": "ok", "result": "Migrated."})
        first_end = daemon.state.seq
        for i in range(6):
            turn = next(r.id for r in daemon.state.live(Run) if r.role == "owner")
            daemon.submit("run.ended", turn, {"outcome": "ok", "result": f"turn {i}"})
            daemon.submit("lane.asked", MAIN, {"text": f"follow up {i}"})
        daemon.submit("run.ended", worker, {"outcome": "lost", "result": "process exited"})

        calls = 0
        real_moment = web.moment

        def counted(*args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1
            return real_moment(*args, **kwargs)

        monkeypatch.setattr(web, "moment", counted)
        page = channel.page(drive="drive-a")
        total_candidates = len(daemon.log.page(web.MOMENTS, 0, daemon.state.seq + 1, 100))
        assert calls == total_candidates
        worker_ends = [m for m in page["history"] if m["subject"] == worker]
        assert len(worker_ends) == 1 and worker_ends[0]["seq"] == first_end
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_undo_window_projects_undo_until_hides_after_deadline_and_refuses_late_act(tmp_path: Path) -> None:
    now = [1_700_000_000.0]
    store, drives, daemon = make_drives(tmp_path, now=lambda: now[0])
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
        daemon.submit("decide", "ask-1", {"doc": QUESTION})
        daemon.submit("decide", "lane-a", {"doc": QUESTION})
        lane_dec = f"dec-{daemon.state.seq}"
        lane_post = f"post-{lane_dec.removeprefix('dec-')}"
        daemon.submit("post.published", "post-3", {"ref": "C1/3.0", "drawn": "d3"})
        daemon.submit("post.published", lane_post, {"ref": "C1/4.0", "drawn": "d4"})
        daemon.submit("inbox.read", "run-2", {"read": len(daemon.state["run-2"].inbox)})
        daemon.submit("run.ended", "run-2", {"outcome": "ok"})

        daemon.submit("decision.answered", "dec-3", {"answer": "Yes", "source": "web"})
        daemon.submit("decision.answered", lane_dec, {"answer": "No", "source": "web"})

        past = {
            d["id"]: d
            for d in web.drive_detail("drive-a", daemon.state, now[0], {"history": [], "more": None})["past_decisions"]
        }
        assert past["dec-3"]["undo_until"] == 1_700_000_600.0
        assert past[lane_dec]["undo_until"] == 1_700_000_600.0

        status, _ = await channel.act(
            {"drive": "drive-a", "action": "undo:dec-3", "answer_seq": daemon.state["dec-3"].answer_seq}, True, daemon
        )
        assert status == 200 and daemon.state["dec-3"].open

        now[0] = 1_700_000_100.0
        daemon.drift = now[0] - time.monotonic()
        daemon.submit("decision.answered", "dec-3", {"answer": "No", "source": "web"})
        past2 = {
            d["id"]: d
            for d in web.drive_detail("drive-a", daemon.state, now[0], {"history": [], "more": None})["past_decisions"]
        }
        assert past2["dec-3"]["undo_until"] == 1_700_000_700.0

        daemon.submit("post.published", "post-3", {"ref": "C1/3.0", "drawn": "d3-ans"})
        daemon.submit("post.published", lane_post, {"ref": "C1/4.0", "drawn": "d4-ans"})
        daemon.submit("say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "done"}]}, "done": True})
        done_post = f"post-{daemon.state.seq}"
        daemon.submit("judge.answered", done_post, {"question": "post"})
        daemon.submit("post.published", done_post, {"ref": "https://acme.slack.com/archives/C1/p9", "drawn": "d9"})
        while rid := daemon.state["lane-a"].run:
            daemon.submit("inbox.read", rid, {"read": len(daemon.state[rid].inbox)})
            daemon.submit("run.ended", rid, {"outcome": "ok"})

        assert daemon.state["lane-a"].wait is None
        assert [d for d in deadlines(daemon.state) if d[1].startswith("undo-")] == [
            (1_700_000_600.0, f"undo-{lane_dec}"),
            (1_700_000_700.0, "undo-dec-3"),
        ]

        now[0] = 1_700_000_700.0
        daemon.drift = now[0] - time.monotonic()
        daemon.fire()

        after_past = {
            d["id"]: d
            for d in web.drive_detail("drive-a", daemon.state, now[0], {"history": [], "more": None})["past_decisions"]
        }
        assert after_past["dec-3"]["undo_until"] is None and after_past[lane_dec]["undo_until"] is None

        seq_before = daemon.state.seq
        status, reply = await channel.act({"drive": "drive-a", "action": "undo:dec-3"}, True, daemon)
        assert status == 409
        assert json.loads(reply.partition(b"\r\n\r\n")[2]) == {"error": reduce.UNDO_PASSED}
        assert daemon.state.seq == seq_before and daemon.state.defects == {} and not daemon.state["dec-3"].open
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_late_undo_before_timer_callback_fires_deadline_first_and_keeps_answer(tmp_path: Path) -> None:
    now = [1_700_000_000.0]
    store, drives, daemon = make_drives(tmp_path, now=lambda: now[0])
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
        daemon.submit("decide", "ask-1", {"doc": QUESTION})
        daemon.submit("post.published", "post-3", {"ref": "C1/3.0", "drawn": "d3"})
        daemon.submit("decision.answered", "dec-3", {"answer": "Yes", "source": "slack"})
        daemon.submit("post.published", "post-3", {"ref": "C1/3.0", "drawn": "d3-ans"})
        while rid := daemon.state["lane-a"].run:
            daemon.submit("inbox.read", rid, {"read": len(daemon.state[rid].inbox)})
            daemon.submit("run.ended", rid, {"outcome": "ok"})
        seq_before = daemon.state.seq

        now[0] = 1_700_000_601.0
        daemon.drift = now[0] - time.monotonic()
        daemon.submit("decision.undone", "dec-3", {"source": "slack"})

        tail = [(e.kind, e.subject) for e in daemon.log.events(after=seq_before)]
        assert tail == [("deadline.fired", "undo-dec-3"), ("decision.undone", "dec-3")]
        assert not daemon.state["dec-3"].open and daemon.state["dec-3"].answer == "Yes"
        assert daemon.state.defects == {}
        daemon.submit("post.published", "post-3", {"ref": "C1/3.0", "drawn": "d3-plain"})

        now[0] = 1_700_001_000.0
        daemon.drift = now[0] - time.monotonic()
        daemon.submit("decide", "ask-1", {"doc": QUESTION})
        second_dec = f"dec-{daemon.state.seq}"
        second_post = f"post-{second_dec.removeprefix('dec-')}"
        daemon.submit("post.published", second_post, {"ref": "C1/4.0", "drawn": "d4"})
        daemon.submit("decision.answered", second_dec, {"answer": "No", "source": "web"})
        daemon.submit("post.published", second_post, {"ref": "C1/4.0", "drawn": "d4-ans"})
        while rid := daemon.state["lane-a"].run:
            daemon.submit("inbox.read", rid, {"read": len(daemon.state[rid].inbox)})
            daemon.submit("run.ended", rid, {"outcome": "ok"})

        now[0] = 1_700_001_601.0
        daemon.drift = now[0] - time.monotonic()
        status, reply = await web.Web(drives).act({"drive": "drive-a", "action": f"undo:{second_dec}"}, True, daemon)
        assert status == 409
        assert json.loads(reply.partition(b"\r\n\r\n")[2]) == {"error": reduce.UNDO_PASSED}
        assert not daemon.state[second_dec].open and daemon.state[second_dec].answer == "No"
        assert daemon.state.defects == {}
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_a_delayed_undo_from_a_second_tab_never_erases_a_newer_answer(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
        daemon.submit("decide", "ask-1", {"doc": QUESTION})
        daemon.submit("post.published", "post-3", {"ref": "C1/3.0", "drawn": "d3"})

        daemon.submit("decision.answered", "dec-3", {"answer": "Yes", "source": "web"})
        seen = web.drive_detail("drive-a", daemon.state, daemon.now(), {"history": [], "more": None})["past_decisions"][0][
            "answer_seq"
        ]
        assert seen == max(e.seq for e in daemon.log.events(after=0) if e.kind == "decision.answered")
        assert (
            await channel.act({"drive": "drive-a", "action": "undo:dec-3", "answer_seq": seen}, True, daemon)
        )[0] == 200
        daemon.submit("decision.answered", "dec-3", {"answer": "Yes", "source": "web"})
        newer, before = daemon.state["dec-3"].answer_seq, daemon.state.seq
        assert newer > seen

        stale = [
            {"drive": "drive-a", "action": "undo:dec-3", "answer_seq": seen},
            {"drive": "drive-a", "action": "undo:dec-3"},
            {"drive": "drive-a", "action": "undo:dec-3", "answer_seq": newer},
            {"drive": "drive-a", "action": "undo:dec-3", "answer_seq": newer},
        ]
        got = [
            (status, json.loads(raw.partition(b"\r\n\r\n")[2]))
            for status, raw in [await channel.act(body, True, daemon) for body in stale]
        ]
        won = {"error": web.UNDONE, "answer": "Yes", "answer_seq": newer}
        none = {"error": web.UNDONE, "answer": None, "answer_seq": None}
        assert got == [(409, won), (409, won), (200, {"seq": daemon.state.seq}), (409, none)]
        assert [e.kind for e in daemon.log.events(after=before) if e.kind.startswith("decision.")] == ["decision.undone"]
        assert daemon.state["dec-3"].open
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_stream_gzip_decodes_frame_by_frame(tmp_path: Path) -> None:
    async def hang(*_: Any) -> None:
        await asyncio.Event().wait()

    store, drives, daemon = make_drives(tmp_path, defaultdict(lambda: hang))
    channel = web.Web(drives)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(b"GET /stream?drive=drive-a HTTP/1.1\r\nHost: x\r\n\r\n")
        head = await reader.readuntil(b"\r\n\r\n")
        assert head.startswith(b"HTTP/1.1 200 OK\r\n")
        assert b"Content-Type: text/event-stream\r\n" in head
        assert b"Content-Encoding: gzip\r\n" in head

        gunzip, buf = zlib.decompressobj(31), bytearray()

        async def next_frame() -> tuple[bytes, dict[str, Any]]:
            raw_wire = bytearray()
            while b"\n\n" not in buf:
                chunk = await asyncio.wait_for(reader.read(65536), 2.0)
                assert chunk
                raw_wire.extend(chunk)
                buf.extend(gunzip.decompress(chunk))
            block, _, rest = bytes(buf).partition(b"\n\n")
            buf[:] = rest
            line = next(ln for ln in block.split(b"\n") if ln.startswith(b"data: "))
            return bytes(raw_wire), json.loads(line.removeprefix(b"data: "))

        wire1, frame1 = await next_frame()
        assert wire1.startswith(b"\x1f\x8b")
        assert frame1 == {"seq": 0, "changed": False}

        daemon.submit("owner.said", "C1/1.0", {"text": "first", "channel": "C1"})
        channel.flush()
        wire2, frame2 = await next_frame()
        assert wire2 and frame2["seq"] == daemon.state.seq and frame2["changed"] is True
        assert frame2["moments"][0]["kind"] == "owner.said"

        daemon.submit("ask.title", "ask-1", {"title": "second"})
        channel.flush()
        wire3, frame3 = await next_frame()
        assert wire3 and frame3 == {"seq": daemon.state.seq, "changed": True}
    finally:
        writer.close()
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_multiline_failed_and_stopped_moments_keep_tail_and_redact_secrets(tmp_path: Path) -> None:
    store, drives, daemon = make_drives(tmp_path)
    channel = web.Web(drives)
    try:
        daemon.submit("owner.said", "web/1", {"text": "Release check"})
        daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})

        daemon.submit("task", "ask-1", {"brief": "Run mac release", "role": "job"})
        job_run = f"run-{daemon.state.seq}"
        long_out = (
            "Testing archive of cd81809\n"
            + "x" * 2050
            + "\nhttps://raw.githubusercontent.com/o/r/main/f.md?token=GHSAT0AAAAABCDEF\n"
            + "api error ValidationException: Session is not in a valid state\n"
            + "Mac release failed\n"
        )
        daemon.submit("run.ended", job_run, {"outcome": "failed", "result": long_out})

        daemon.submit("task", "ask-1", {"brief": "Stop midway", "role": "builder"})
        stopped_run = f"run-{daemon.state.seq}"
        daemon.submit(
            "run.ended", stopped_run, {"outcome": "stopped", "result": "step 1\nghp_1234567890abcdef\nexited 143"}
        )

        daemon.submit("task", "ask-1", {"brief": "Single line failure", "role": "builder"})
        single_run = f"run-{daemon.state.seq}"
        daemon.submit("run.ended", single_run, {"outcome": "failed", "result": "KeyError: 'cursor_env'"})

        daemon.submit("task", "ask-1", {"brief": "Finish cleanly", "role": "builder"})
        ok_run = f"run-{daemon.state.seq}"
        daemon.submit("run.ended", ok_run, {"outcome": "ok", "result": "line 1\nline 2"})

        by_sub = {m["subject"]: m for m in channel.page(drive="drive-a")["history"]}
        job_reason = by_sub[job_run]["reason"]
        assert job_reason.startswith("failed: ")
        assert "Testing archive of cd81809" not in job_reason
        assert "GHSAT0AAAAABCDEF" not in job_reason
        assert "?token=…" in job_reason
        assert job_reason.endswith("Mac release failed")
        assert len(job_reason.removeprefix("failed: ")) <= 2000

        assert by_sub[stopped_run]["reason"] == "stopped: step 1\n…\nexited 143"
        assert by_sub[single_run]["reason"] == "failed: KeyError: 'cursor_env'"
        assert "reason" not in by_sub[ok_run]
    finally:
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_api_steps_and_board_redact_tokens_and_query_secrets(tmp_path: Path) -> None:
    stream = tmp_path / "run-2.jsonl"
    raw_output = json.dumps(
        {
            "download_url": "https://raw.githubusercontent.com/o/r/main/f.md?token=GHSAT0AAAAABCDEF&ref=main",
            "signed": (
                "https://s3.example.com/b/k?X-Amz-Credential=EXAMPLECRED%2F2026"
                "&X-Amz-Signature=deadbeef0123456789&access_token=abc123&sig=xyz&signature=qrs"
            ),
            "tokens": " ".join(
                [
                    "ghp_1234567890abcdef",
                    "gho_1234567890",
                    "ghs_1234567890",
                    "ghu_1234567890",
                    "ghr_1234567890",
                    "github_pat_11ABCDEFGH_0123",
                    "sk-proj-0123456789",
                    "xoxb-1234567890",
                    "xoxp-1234567890",
                    "xapp-1-A0123456789",
                ]
            ),
            "safe": "task-123456789012345 ask-123456789012345 sk-123456789",
        }
    )
    stream.write_text(
        "\n".join(
            [
                json.dumps({"type": "ccu.start", "host": "local"}),
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {
                            "content": [{"type": "tool_use", "id": "m1", "name": "Read", "input": {"path": "f.md"}}]
                        },
                    }
                ),
                json.dumps(
                    {
                        "type": "user",
                        "message": {
                            "content": [{"type": "tool_result", "tool_use_id": "m1", "is_error": False, "content": raw_output}]
                        },
                    }
                ),
            ]
        )
        + "\n"
    )
    store, drives, daemon = make_drives(tmp_path)
    daemon.submit("owner.said", "web/1", {"text": "read file"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("run.started", "run-2", {"host": "local", "stream": str(stream), "pid": 1})
    daemon.submit("decide", "ask-1", {"doc": {"title": "Check?", "blocks": [{"kind": "text", "text": raw_output}, {"kind": "options", "options": [{"label": "Ok"}]}]}})
    dec_id = f"dec-{daemon.state.seq}"
    daemon.submit("page", "ask-1", {"page": f"page-{dec_id}", "title": "Secret page", "blocks": [{"kind": "text", "text": raw_output}]})

    channel = web.Web(drives)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def get(path: str, token: str | None = None) -> bytes:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        hdr = f"X-Ccu-Token: {token}\r\n" if token else ""
        w.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{hdr}\r\n".encode())
        raw = await r.read()
        w.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        assert head.startswith(b"HTTP/1.1 200 OK"), head
        return body

    try:
        steps_body = (await get("/api/run/run-2/steps?drive=drive-a&after=0", channel.token)).decode()
        detail_body = (await get("/api/drives/drive-a")).decode()
        page_body = (await get(f"/api/pages/page-{dec_id}?drive=drive-a")).decode()
        secrets_list = (
            "GHSAT0AAAAABCDEF",
            "EXAMPLECRED",
            "deadbeef0123456789",
            "abc123",
            "ghp_1234567890abcdef",
            "gho_1234567890",
            "github_pat_11ABCDEFGH_0123",
            "sk-proj-0123456789",
            "xoxb-1234567890",
            "xapp-1-A0123456789",
        )
        for text in (steps_body, detail_body, page_body):
            for secret in secrets_list:
                assert secret not in text, (secret, text[:200])
            assert "task-123456789012345 ask-123456789012345 sk-123456789" in text
            assert "?token=…" in text
    finally:
        server.close()
        cleanup_drives(store, drives)


def test_render_page_shell_redacts_escapes_closing_tags_and_sets_nonce_csp() -> None:
    import re

    pg = pages.Page(
        id="page-dec-1",
        wait=None,
        about="dec-1",
        lane=MAIN,
        title="Signed URLs </title><script>alert(1)</script>",
        at=0.0,
        head={"summary": "Download https://example.com/item?token=topsecret123"},
        blocks=(
            {"kind": "text", "title": "First", "text": "Fetch https://s3.example.com/b/k?a=1&X-Amz-Signature=deadbeef0123456789"},
            {"kind": "text", "title": "Breakout", "text": "</script><script>alert(2)</script></SCRIPT><!-- comment -->\u2028\u2029"},
            {"kind": "text", "title": "Following section", "text": "Still intact."},
        ),
    )
    pg_bytes = web._page_content_bytes(State(), pg, {}, standalone=True)
    assert pg_bytes is not None
    shell = web._render_page_shell(pg_bytes[0])
    assert shell is not None
    rendered, hdrs = shell[0].decode("utf-8"), shell[1]
    for bad in ("topsecret123", "deadbeef0123456789", "ccu-token", "{{token}}", "</script><script>", "</SCRIPT>", "<!--"):
        assert bad not in rendered
    assert 'src="/app.js"' in rendered and 'href="/styles.css"' in rendered
    m = re.search(r'<script type="application/json" id="ccu-page">(.*?)</script>', rendered, re.S)
    assert m is not None and json.loads(m[1]) == json.loads(pg_bytes[0])
    nm = re.search(r'<script type="module" src="/app\.js" nonce="([^"]+)" fetchpriority="high"></script>', rendered)
    assert nm is not None
    assert hdrs["Content-Security-Policy"] == (
        f"default-src 'none'; script-src 'nonce-{nm[1]}'; style-src 'self' 'unsafe-inline'; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'self'"
    )


@pytest.mark.anyio
async def test_web_changed_coalesces_bursts_per_drive_without_postponing_steady_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def hang(id: str, effect: Effect, state: State) -> Outcome:
        await asyncio.Event().wait()
        raise AssertionError

    now = [1_700_000_200.0]
    store, drives, da = make_drives(tmp_path, defaultdict(lambda: hang), drive="drive-1", now=lambda: now[0])
    db = drives.open("drive-2")

    def seed(dm: Daemon, src: str, text: str, lane: str) -> str:
        dm.submit("owner.said", src, {"text": text})
        aid = f"ask-{dm.state.seq}"
        dm.submit("judge.answered", aid, {"question": "route", "lane": lane, "channel": None})
        return aid

    a1 = seed(da, "web/d1", "Drive one", "lane-one")
    a2 = seed(db, "web/d2", "Drive two", "lane-two")

    channel = web.Web(drives)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def connect(drive: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(f"GET /stream?drive={drive} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        first = await frames(r)
        assert first["changed"] is False and isinstance(first["seq"], int)
        return r, w

    r1, w1 = await connect("drive-1")
    r1b, w1b = await connect("drive-1")
    r2, w2 = await connect("drive-2")

    projected: list[str] = []
    real_detail = web._load_drive_detail

    def count_detail(
        ro: Any, drive_id: str, at: float, *, inert: bool = False, include_history: bool = True
    ) -> dict[str, Any]:
        projected.append(drive_id)
        return real_detail(ro, drive_id, at, inert=inert, include_history=include_history)

    monkeypatch.setattr(web, "_load_drive_detail", count_detail)
    monkeypatch.setattr(web, "COALESCE", 0.08)

    try:
        da.submit("ask.title", a1, {"title": "Burst 1"})
        da.submit("ask.title", a1, {"title": "Burst 2"})
        db.submit("ask.title", a2, {"title": "Other 1"})
        da.submit("decide", a1, {"doc": QUESTION | {"title": "Ship coalescing?"}})
        dec_burst = f"dec-{da.state.seq}"
        da.submit("owner.said", "web/burst", {"text": "Follow-up during burst", "about": dec_burst})
        da.submit("ask.title", a1, {"title": "Final 1"})
        db.submit("ask.title", a2, {"title": "Final 2"})

        assert projected == []

        f1, f1b, f2 = await asyncio.wait_for(asyncio.gather(frames(r1), frames(r1b), frames(r2)), 1.0)
        assert projected == []
        assert channel.timer is None
        assert f1["seq"] == f1b["seq"] == da.state.seq and f2["seq"] == db.state.seq
        assert f1 == f1b and f1["changed"] is True and f2 == {"seq": db.state.seq, "changed": True}
        assert [m["kind"] for m in f1["moments"]] == ["decide", "owner.said"]

        stop = asyncio.Event()
        sent = 0

        async def steady() -> None:
            nonlocal sent
            while not stop.is_set() and sent < 50:
                sent += 1
                da.submit("ask.title", a1, {"title": f"Step {sent}"})
                await asyncio.sleep(0.02)

        producer = asyncio.create_task(steady())
        try:
            f_mid = await asyncio.wait_for(frames(r1), 1.0)
            assert not producer.done() and 1 <= sent < 50
            assert f_mid["changed"] is True and f_mid["seq"] > f1["seq"]
        finally:
            stop.set()
            await producer
    finally:
        for w in (w1, w1b, w2):
            w.close()
        server.close()
        if channel.timer is not None:
            channel.timer.cancel()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_cold_drives_list_reports_waiting_counts_for_every_drive_row(tmp_path: Path) -> None:
    store, drives, da = make_drives(tmp_path, drive="drive-1")
    db = drives.open("drive-2")
    da.submit("owner.said", "web/1", {"text": "First drive"})
    a1 = f"ask-{da.state.seq}"
    da.submit("judge.answered", a1, {"question": "route", "lane": "lane-1", "channel": None})
    da.submit("decide", a1, {"doc": QUESTION | {"title": "First?"}})
    db.submit("owner.said", "web/2", {"text": "Second drive"})
    a2 = f"ask-{db.state.seq}"
    db.submit("judge.answered", a2, {"question": "route", "lane": "lane-2", "channel": None})
    db.submit("decide", a2, {"doc": QUESTION | {"title": "Second A?"}})
    db.submit("decide", a2, {"doc": QUESTION | {"title": "Second B?"}})
    channel = web.Web(drives)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(b"GET /api/drives HTTP/1.1\r\nHost: x\r\n\r\n")
        head, _, body = (await r.read()).partition(b"\r\n\r\n")
        w.close()
        assert head.startswith(b"HTTP/1.1 200 OK")
        rows = json.loads(body)["drives"]
        assert [(d["id"], d["waiting"]) for d in rows] == [("drive-2", 2), ("drive-1", 1)]
    finally:
        server.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_first_open_defer_notify_stream_and_run_alive_delivery_for_decisions_and_approvals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def hang(*_: Any) -> None:
        await asyncio.Event().wait()

    now_t = [1_700_010_000.0]
    store, drives, da = make_drives(tmp_path, defaultdict(lambda: hang), drive="drive-1", now=lambda: now_t[0])
    db = drives.open("drive-2")
    da.ready = db.ready = True

    da.submit("owner.said", "web/d1", {"text": "Alpha drive"})
    a1 = f"ask-{da.state.seq}"
    da.submit("judge.answered", a1, {"question": "route", "lane": "lane-1", "channel": None})

    dec_ids: list[str] = []
    for i in range(3):
        now_t[0] += 10.0
        da.submit("decide", a1, {"doc": QUESTION | {"title": f"Choice {i}?"}})
        did = f"dec-{da.state.seq}"
        dec_ids.append(did)
        da.submit("post.published", f"post-{did.removeprefix('dec-')}", {"ref": f"C1/{i}.0", "drawn": f"d{i}"})
        pg = pages.Page(
            id=f"page-{did}",
            wait=None,
            about=did,
            lane="lane-1",
            title=f"Page {i}",
            at=now_t[0],
            blocks=({"kind": "text", "text": f"Body {i} with {{https://docs.example/p-{i}|Link {i}}}."},),
            head={"summary": f"Summary {i}", "glance": {"status": "Ready", "next": f"Pick {i}"}},
        )
        st_next = da.state.put(pg)
        store.of("drive-1").persist(da.state, st_next, {})
        da.state = st_next

    stats: dict[str, Any] = {"detail": 0, "history": 0, "pages": []}
    real_detail_at, real_page, real_page_bytes = web._load_drive_detail_at, web._load_page, web._page_content_bytes

    def counted_detail_at(*args: Any, **kwargs: Any) -> Any:
        stats["detail"] += 1
        return real_detail_at(*args, **kwargs)

    def counted_history(*args: Any, **kwargs: Any) -> Any:
        stats["history"] += 1
        return real_page(*args, **kwargs)

    def counted_page_bytes(*args: Any, **kwargs: Any) -> Any:
        stats["pages"].append(args[1].id)
        return real_page_bytes(*args, **kwargs)

    monkeypatch.setattr(web, "_load_drive_detail_at", counted_detail_at)
    monkeypatch.setattr(web, "_load_page", counted_history)
    monkeypatch.setattr(web, "_page_content_bytes", counted_page_bytes)
    monkeypatch.setattr(web, "COALESCE", 0.05)

    channel = web.Web(drives)
    [origin] = await channel.listen(0)
    port = int(origin.rstrip("/").rsplit(":", 1)[1])

    async def raw_get(path: str, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        hdr = "".join(f"{k}: {v}\r\n" for k, v in (headers or {}).items())
        w.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{hdr}\r\n".encode())
        raw = await r.read()
        w.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        hdrs = {k.strip().lower(): v.strip() for k, _, v in (ln.partition(":") for ln in lines[1:] if ln)}
        return int(lines[0].split(" ", 2)[1]), hdrs, body

    async def open_sse(path: str, last_id: str | None = None) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, dict[str, Any]]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        hdr = f"Last-Event-ID: {last_id}\r\n" if last_id else ""
        w.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{hdr}\r\n".encode())
        await w.drain()
        first = await asyncio.wait_for(frames(r), 5.0)
        return r, w, first

    writers: list[asyncio.StreamWriter] = []
    try:
        # 1. Deferred history + unopened pages on first open; unreachable query/pages defer modes ignored.
        c_det, _, b_det = await raw_get("/api/drives/drive-1", {"X-CCU-Defer": "history"})
        assert c_det == 200 and stats["detail"] == 1 and stats["history"] == 0
        det = json.loads(b_det)
        assert det["history"] == [] and isinstance(det["history_more"], int)
        assert det["decisions"][0]["page_content_url"] and "page_deferred" not in det["decisions"][0]
        assert all(d.get("page_deferred") is True and d["page_content_url"] is None for d in det["decisions"][1:])
        assert stats["pages"] == [f"page-{dec_ids[0]}"]

        c_q, _, b_q = await raw_get("/api/drives/drive-1?defer=history,pages", {"X-CCU-Defer": "pages"})
        det_q = json.loads(b_q)
        assert c_q == 200 and len(det_q["history"]) > 0 and det_q["decisions"][0]["page_content_url"]
        assert (await raw_get("/stream?drive=drive-1&mode=invalid"))[0] == 400
        assert (await raw_get("/stream?drive=drive-1&mode=notify&since=bad"))[0] == 400

        # On-demand deferred page + immutable SHA + mutation invalidates old SHA + cross-drive 404.
        c_def, h_def, b_def = await raw_get(f"/api/drives/drive-1/pages/page-{dec_ids[1]}")
        assert c_def == 200 and h_def["cache-control"] == "no-store"
        def_j = json.loads(b_def)
        imm_url = def_j["page_content_url"]
        c_imm, h_imm, b_imm = await raw_get(imm_url)
        assert c_imm == 200 and h_imm["cache-control"] == "private, max-age=31536000, immutable"
        assert hashlib.sha256(b_imm).hexdigest() == imm_url.rsplit("/", 1)[1]
        assert (await raw_get(f"/api/drives/drive-2/pages/page-{dec_ids[1]}"))[0] == 404
        mut_st = da.state.put(replace(da.state[f"page-{dec_ids[1]}"], blocks=({"kind": "text", "text": "Mutated body 1."},)))
        store.of("drive-1").persist(da.state, mut_st, {})
        da.state = mut_st
        assert (await raw_get(imm_url))[0] == 404

        # 2. Seed asking runs for both a decision and an approval; verify run.alive delivery on notify + full streams.
        run_dec = Run(id="run-dec-1", wait=Wait(deadline=now_t[0] + 60.0), role="find", about=a1, lane="lane-1", inbox=(999,), read=0, progress="thinking", stepped=now_t[0])
        run_app = Run(id="run-app-1", wait=Wait(deadline=now_t[0] + 60.0), role="find", about=a1, lane="lane-1", inbox=(), read=0, progress="waiting", stepped=now_t[0])
        dec_target = replace(da.state[dec_ids[2]], run="run-dec-1")
        app_id = f"acme/synth#7@{H1[:7]}"
        ch_sub = Change(id="acme/synth#7", wait=OWNER, repo="acme/synth", number=7, ask=a1, lane="lane-1", head=H1, active=now_t[0], read=H1, title="Synthetic PR", verdict="green", approval=app_id)
        ap_sub = Approval(id=app_id, wait=OWNER, ask=a1, lane="lane-1", change="acme/synth#7", run="run-app-1", doc={"blocks": [{"kind": "options", "options": [{"label": "Approve"}]}]})
        st_seeded = da.state.put(run_dec, run_app, dec_target, ch_sub, ap_sub)
        store.of("drive-1").persist(da.state, st_seeded, {})
        da.state = st_seeded

        pos0 = da.state.seq
        nr, nw, n0 = await open_sse(f"/stream?drive=drive-1&mode=notify&since={pos0}")
        fr, fw, f0 = await open_sse("/stream?drive=drive-1")
        writers.extend((nw, fw))
        assert n0 == {"seq": pos0, "changed": False} and f0 == {"seq": pos0, "changed": False}

        # Answer decision -> queued in run-dec-1.inbox after unrelated seq 999; receipt is Saved, not Delivered.
        now_t[0] += 5.0
        da.submit("decision.answered", dec_ids[2], {"answer": "Yes", "source": "web"})
        dec_ans_seq = da.state.seq
        assert web.delivered_at(da.state, da.state[dec_ids[2]]) is None
        assert (await asyncio.wait_for(frames(nr), 2.0))["changed"] is True
        assert (await asyncio.wait_for(frames(fr), 2.0))["changed"] is True

        # Plain heartbeat and out-of-order consumed (read stays 0) MUST NOT wake notify stream or mark Delivered.
        now_t[0] += 1.0
        da.submit("run.alive", "run-dec-1", {"progress": "thinking"})
        da.submit("run.alive", "run-dec-1", {"consumed": [dec_ans_seq]})
        channel.flush()
        assert web.delivered_at(da.state, da.state[dec_ids[2]]) is None

        # One consuming run.alive ALONE wakes notify stream (FIFO frame proves earlier heartbeats emitted nothing) and flips Saved -> Delivered.
        now_t[0] += 1.0
        da.submit("run.alive", "run-dec-1", {"consumed": [999, dec_ans_seq]})
        dec_consume_seq = da.state.seq
        assert web.delivered_at(da.state, da.state[dec_ids[2]]) is not None
        n_dec_deliv = await asyncio.wait_for(frames(nr), 2.0)
        assert n_dec_deliv == {"seq": dec_consume_seq, "changed": True}
        assert await asyncio.wait_for(frames(fr), 2.0) == {"seq": dec_consume_seq, "changed": True}
        det_after_dec = json.loads((await raw_get("/api/drives/drive-1", {"X-CCU-Defer": "history"}))[2])
        assert next(p for p in det_after_dec["past_decisions"] if p["id"] == dec_ids[2])["delivered_at"] > 0

        # Approval answered -> plain run.alive stays silent -> one consuming run.alive wakes notify streams.
        now_t[0] += 5.0
        da.submit("decision.answered", app_id, {"answer": "Approve", "source": "web", "head": H1, "lane": "lane-1"})
        app_ans_seq = da.state.seq
        assert web.delivered_at(da.state, da.state[app_id]) is None
        assert (await asyncio.wait_for(frames(nr), 2.0))["changed"] is True
        assert (await asyncio.wait_for(frames(fr), 2.0))["changed"] is True

        now_t[0] += 1.0
        da.submit("run.alive", "run-app-1", {"progress": "waiting"})
        channel.flush()
        assert web.delivered_at(da.state, da.state[app_id]) is None

        seq_before_app_consume = da.state.seq
        now_t[0] += 1.0
        da.submit("run.alive", "run-app-1", {"consumed": [app_ans_seq]})
        app_consume_seq = da.state.seq
        assert web.delivered_at(da.state, da.state[app_id]) is not None
        n_app_deliv = await asyncio.wait_for(frames(nr), 2.0)
        assert n_app_deliv == {"seq": app_consume_seq, "changed": True}
        assert await asyncio.wait_for(frames(fr), 2.0) == {"seq": app_consume_seq, "changed": True}
        det_after_app = json.loads((await raw_get("/api/drives/drive-1", {"X-CCU-Defer": "history"}))[2])
        assert det_after_app["approval_delivery"][app_id]["delivered_at"] > 0

        # Reconnect Last-Event-ID proof (0 detail builds): stale seq -> changed True; current seq -> changed False.
        stats["detail"] = 0
        _, rw1, r_stale = await open_sse(f"/stream?drive=drive-1&mode=notify&since={pos0}", last_id=str(seq_before_app_consume))
        _, rw2, r_same = await open_sse(f"/stream?drive=drive-1&mode=notify&since={pos0}", last_id=str(da.state.seq))
        writers.extend((rw1, rw2))
        assert r_stale == {"seq": da.state.seq, "changed": True}
        assert r_same == {"seq": da.state.seq, "changed": False}
        assert stats["detail"] == 0
    finally:
        for w in writers:
            w.close()
        await channel.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_scoped_drive_loaders_parity_ordering_closed_ancestors_and_plans(tmp_path: Path) -> None:
    async def _hold(*_: Any) -> None:
        await asyncio.Future()

    store = DriveLog(tmp_path / "parity.db")
    drives: Drives | None = None
    try:
        clock_at = [1_700_000_000.0]
        drives = Drives(store, defaultdict(lambda: _hold), now=lambda: clock_at[0])
        da = drives.open("ask-1")
        da.submit("owner.said", "C1/1.0", {"text": "Root drive", "channel": "C1"})
        da.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-1", "channel": "C1"})
        owner_run = da.state["lane-1"].run
        assert owner_run is not None

        # Non-alphabetical task bucket order: working -> stopped -> done -> failed (tests order by min(t.rowid)).
        da.submit("task", "ask-1", {"brief": "open working task", "role": "job"})
        da.submit("task", "ask-1", {"brief": "stopped task"})
        t_stop, r_stop = f"task-{da.state.seq}", f"run-{da.state.seq}"
        da.submit("task.stopped", t_stop, {"why": "stop", "source": "web"})
        da.submit("run.ended", r_stop, {"outcome": "stopped"})
        da.submit("task", "ask-1", {"brief": "work done " + ("detail " * 200), "needs": {"node": "work", "criteria": [{"check": "c1"}]}})
        t_work, r_work = f"task-{da.state.seq}", f"run-{da.state.seq}"
        da.submit("run.ended", r_work, {"outcome": "ok", "dollars": 2.5, "result": "completed successfully " + ("word " * 250)})
        da.submit("titled", r_work, {"title": "Shipped fast loader"})
        da.submit("task", "ask-1", {"brief": "check ok", "needs": {"node": "check", "work": t_work, "check_id": "c1"}})
        da.submit("run.ended", f"run-{da.state.seq}", {"outcome": "ok", "dollars": 1.25})
        da.submit("task", "ask-1", {"brief": "failing task"})
        da.submit("run.ended", f"run-{da.state.seq}", {"outcome": "failed", "dollars": 0.5, "result": "line 1\n" + ("x" * 1500) + "\nfinal boom"})

        # Lane without context having an earlier closed ask and a later open ask + decide referencing data.run.
        da.submit("lane.configured", "lane-2", {"channel": "C2"})
        da.submit("lane.asked", "lane-2", {"text": "Earlier closed lane two", "parent": "ask-1"})
        ask_l2_closed = f"ask-{da.state.seq}"
        da.submit("say", ask_l2_closed, {"doc": {"blocks": [{"kind": "text", "text": "done"}]}, "done": True})
        da.submit("post.published", f"post-{da.state.seq}", {"ref": "https://slack.example/C2/p0"})
        da.submit("lane.asked", "lane-2", {"text": "Later open lane two", "parent": "ask-1"})
        ask_l2_open = f"ask-{da.state.seq}"
        l2_run = da.state["lane-2"].run
        da.submit("decide", "lane-2", {"doc": QUESTION | {"title": "Answered?"}, "run": l2_run})
        d_ans = f"dec-{da.state.seq}"
        da.submit("decision.answered", d_ans, {"answer": "Yes", "source": "web"})
        clock_at[0] += 5.0
        if da.state[l2_run].inbox:
            da.submit("inbox.read", l2_run, {"read": len(da.state[l2_run].inbox)})
        da.submit("decide", ask_l2_open, {"doc": QUESTION | {"title": "Open?"}, "run": l2_run})
        d_open = f"dec-{da.state.seq}"
        da.submit("post.published", f"post-{d_open.removeprefix('dec-')}", {"ref": "https://slack.example/C2/p1"})
        da.submit("run.ended", l2_run, {"outcome": "ok"})

        # Open child ask under closed non-root parent ask owns an open Change + Approval.
        da.submit("lane.asked", "lane-1", {"text": "Closed mid parent", "parent": "ask-1"})
        ask_mid = f"ask-{da.state.seq}"
        da.submit("lane.asked", "lane-1", {"text": "Open child ask", "parent": ask_mid})
        ask_child = f"ask-{da.state.seq}"
        da.submit("say", ask_mid, {"doc": {"blocks": [{"kind": "text", "text": "mid done"}]}, "done": True})
        da.submit("post.published", f"post-{da.state.seq}", {"ref": "https://slack.example/C1/p0"})
        assert not da.state[ask_mid].open and da.state[ask_child].open
        da.submit("task", ask_child, {"brief": "child PR task"})
        r_child = f"run-{da.state.seq}"
        da.submit("change.reported", PR, {"run": r_child, "head": H1})
        da.submit("change.read", PR, {"asked": H1, "head": H1, **READ})
        da.submit("change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})

        # Second drive with ONLY an open child under closed non-root parent holding a Change + Approval (summary/detail state parity).
        pr_b, app_b = "o/r#8", f"o/r#8@{H1[:7]}"
        db = drives.open("ask-b")
        db.submit("lane.configured", "lane-b", {"channel": "C3"})
        db.submit("lane.asked", "lane-b", {"text": "Drive B root"})
        b_root = f"ask-{db.state.seq}"
        db.submit("run.ended", db.state["lane-b"].run, {"outcome": "ok"})
        db.submit("lane.asked", "lane-b", {"text": "Drive B closed mid", "parent": b_root})
        b_mid = f"ask-{db.state.seq}"
        db.submit("lane.asked", "lane-b", {"text": "Drive B open child", "parent": b_mid})
        b_child = f"ask-{db.state.seq}"
        db.submit("say", b_mid, {"doc": {"blocks": [{"kind": "text", "text": "mid done"}]}, "done": True})
        db.submit("post.published", f"post-{db.state.seq}", {"ref": "https://slack.example/C3/p0"})
        while db.state["lane-b"].run:
            db.submit("run.ended", db.state["lane-b"].run, {"outcome": "ok"})
        db.submit("task", b_child, {"brief": "child PR task"})
        rb_child = f"run-{db.state.seq}"
        db.submit("change.reported", pr_b, {"run": rb_child, "head": H1})
        db.submit("change.read", pr_b, {"asked": H1, "head": H1, **READ})
        db.submit("change.graded", pr_b, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
        db.submit("run.ended", rb_child, {"outcome": "ok"})
        while db.state["lane-b"].run:
            db.submit("run.ended", db.state["lane-b"].run, {"outcome": "ok"})

        ro_store = DriveLog(tmp_path / "parity.db", readonly=True)
        try:
            sl = ro_store.of("ask-1")
            full_state = ro_store.load("ask-1")
            with sl.snapshot() as seq_n:
                cursor, full_flag, base_rows, base_names = seq_n + 1, False, {}, web.lane_names(full_state)
                for _ in range(web.SCAN):
                    if len(base_rows) >= web.PAGE or not (chunk := sl.page(web.MOMENTS, 0, cursor, web.PAGE)):
                        break
                    cursor, full_flag = chunk[0].seq, len(chunk) == web.PAGE
                    for e in reversed(chunk):
                        if m := web.moment(e, full_state, base_names):
                            base_rows[m["subject"] if m["kind"] in ("merged", "run.ended") else m["seq"]] = m
                    if not full_flag:
                        break
                bh = sorted(base_rows.values(), key=lambda m: m["seq"])
                extra = len(bh) > web.PAGE
                bh = bh[-web.PAGE :]
                has_older = extra or (full_flag and bool(sl.page(web.MOMENTS, 0, cursor, 1)))
                more = (bh[0]["seq"] if extra else cursor) if has_older else None
                lo, hi = (bh[0]["at"], bh[-1]["at"]) if bh else (None, None)
                baseline_hist = {"history": bh, "more": more, "since": 0, "range": {"from": lo, "to": hi, "complete": more is None}}
                loaded_hist = web._load_page(sl, seq_n)
            assert loaded_hist == baseline_hist
            assert base_names["lane-2"] == "Earlier closed lane two"
            assert any(m["kind"] == "decide" and m.get("for_title") == "Earlier closed lane two" for m in loaded_hist["history"])
            listed = {d["id"]: d for d in web._load_drive_list(ro_store)}
            got_summary = listed["ask-1"]
            base_summary = web.drive_summary("ask-1", full_state)
            assert got_summary == base_summary
            got_detail = web._load_drive_detail(sl, "ask-1", clock_at[0])
            base_detail = web.drive_detail("ask-1", full_state, clock_at[0], baseline_hist)
            assert got_detail == base_detail
            assert list(got_detail["counts"]) == list(base_detail["counts"]) == ["working", "stopped", "done", "failed"]
            assert any(p["id"] == d_ans and p["delivered_at"] is not None for p in got_detail["past_decisions"])
            assert [a["id"] for a in got_detail["approvals"]] == [PR]
            assert web._load_drive_spend(sl, clock_at[0]) == web._spend_today(full_state, clock_at[0]) | {"all_time_usd": sl.spend_total()}

            sl_b = ro_store.of("ask-b")
            full_b = ro_store.load("ask-b")
            sum_b = listed["ask-b"]
            det_b = web._load_drive_detail(sl_b, "ask-b", clock_at[0])
            assert sum_b == web.drive_summary("ask-b", full_b)
            assert sum_b["state"] == det_b["state"] == "approval waiting"
            assert [a["id"] for a in det_b["approvals"]] == [pr_b] and det_b["approvals"][0]["approval"] == app_b

            with pytest.raises(ValueError, match="unsupported lite link kind"):
                web._LiteState({}, 0).linked("unsupported_kind", "x")

            traced: list[str] = []
            ro_store.db.set_trace_callback(traced.append)
            try:
                sl.by_field("about", (d_open,), ("Post",))
                sl.by_field("to", ("https://slack.example/C2/p1",), ("Post",))
                sl.by_field("source", ("C1/1.0",), ("Ask",))
                sl.open_subjects()
                sl.task_counts()
                sl.past_decisions(web.PAGE)
                sl.lane_name_asks(("lane-1",))
                assert sl._drive_progress_scan() == got_detail["progress"]
                prog_start = len(traced)
                sl.drive_progress()
                prog_sql = traced[prog_start:]
                spend_start = len(traced)
                sl.spend_finished(*spend.bounds(clock_at[0], spend.DEFAULT["zone"]))
                sl.spend_total()
                spend_sql = traced[spend_start:]
                sl.has_finished_runs()
            finally:
                ro_store.db.set_trace_callback(None)
            assert prog_sql and all("from subjects" not in q for q in prog_sql), prog_sql
            assert spend_sql and all("from subjects" not in q for q in spend_sql), spend_sql
            plans = " | ".join(
                r[3]
                for q in traced
                if "from subjects" in q
                for r in ro_store.db.execute(f"explain query plan {q}")
            )
            for idx in (
                "subjects_about",
                "subjects_post_to",
                "subjects_ask_source",
                "subjects_ask_project",
                "subjects_open",
                "subjects_task_bucket",
                "subjects_dec_answered",
                "subjects_work",
                "subjects_run_finished",
            ):
                assert idx in plans, (idx, plans)

            for sample in (
                "clean payload task-123456789012345",
                "https://x.test/?token=abc123&sig=xyz",
                "Authorization: Bearer topsecretvalue",
                "ghp_1234567890abcdef sk-1234567890abcdef xoxb-1234567890abcdef",
            ):
                assert web._redact(sample) == run.SECRET.sub(r"\1…", sample)
        finally:
            ro_store.db.close()
    finally:
        if drives is not None:
            cleanup_drives(store, drives)
        else:
            store.db.close()


def test_fast_detail_aggregates_parity_reopen_and_bounded_work(tmp_path: Path) -> None:
    import shutil
    import sqlite3

    db_path, drive, now = tmp_path / "detail-agg.db", "ask-1", 1_700_000_000.0
    store = DriveLog(db_path)

    def check_parity(path: Path = db_path, *, label: str = "") -> None:
        ro = DriveLog(path, readonly=True)
        try:
            sl, full_state = ro.of(drive), ro.load(drive)
            with sl.snapshot() as seq_n:
                hist_full = web._load_page(sl, seq_n)
                has_hist = seq_n > 0 and bool(sl.page(web.MOMENTS, 0, seq_n + 1, 1))
                hist_empty = {"history": [], "more": seq_n + 1 if has_hist else None}
            for inc, hist in ((False, hist_empty), (True, hist_full)):
                got = web._load_drive_detail(sl, drive, now, include_history=inc)
                base = web.drive_detail(drive, full_state, now, hist)
                assert got == base, (label, inc)
                assert list(got["counts"]) == list(base["counts"]), (label, inc, got["counts"], base["counts"])
                assert got["progress"] == base["progress"], (label, inc)
        finally:
            ro.db.close()

    def step(before: State, after: State) -> State:
        after = replace(after, seq=before.seq + 1)
        store.db.execute("begin immediate")
        with store.db:
            store.of(drive).persist(before, after, {})
        return after

    try:
        lane = Lane(id="lane-1", wait=OWNER, channel="C1")
        ask_open = Ask(id="ask-1", wait=OWNER, words="root", source="C1/1.0", lane="lane-1", deliverable="ship")
        ask_closed = Ask(id="ask-2", wait=None, words="done ask", source="C1/2.0", lane="lane-1")
        ask_move = Ask(id="ask-3", wait=OWNER, words="target ask", source="C1/3.0", lane="lane-1")
        t_work = Task(
            id="task-1",
            wait=OWNER,
            ask="ask-1",
            lane="lane-1",
            brief="work",
            needs={"node": "work", "criteria": [{"id": "c1", "text": "chk", "check": "lint"}, {"id": "c2", "text": "rev"}, {"id": "c3", "text": "rev2"}]},
        )
        t_fail_open = Task(id="task-2", wait=None, ask="ask-1", lane="lane-1", brief="fail open", outcome="failed")
        t_done = Task(id="task-3", wait=None, ask="ask-1", lane="lane-1", brief="done", outcome="ok")
        t_stop = Task(id="task-4", wait=None, ask="ask-1", lane="lane-1", brief="stop", outcome="stopped")
        t_held = Task(id="task-5", wait=None, ask="ask-1", lane="lane-1", brief="held", outcome="held")
        t_due = Task(id="task-6", wait=None, ask="ask-1", lane="lane-1", brief="due", outcome="due")
        t_ck1 = Task(id="task-7", wait=None, ask="ask-1", lane="lane-1", brief="ck1", outcome="ok", needs={"node": "check", "work": "task-1", "check_id": "lint"})
        t_ck2 = Task(id="task-8", wait=None, ask="ask-1", lane="lane-1", brief="ck2", outcome="ok", needs={"node": "check", "work": "task-1", "check_id": "lint"})
        t_rev = Task(id="task-9", wait=None, ask="ask-1", lane="lane-1", brief="rev", outcome="failed", needs={"node": "review", "work": "task-1"})

        st = State().put(lane, ask_open, ask_closed, ask_move, t_work, t_fail_open, t_done, t_stop, t_held, t_due, t_ck1, t_ck2, t_rev)
        st = replace(st, seq=1)
        store.db.execute("begin immediate")
        with store.db:
            store.db.execute("insert into events values(?,?,?,?,?,?)", (1, drive, now, "owner.said", "C1/1.0", json.dumps({"text": "root", "channel": "C1"})))
            store.of(drive).persist(State(), st, {}, full=True)
        check_parity(label="initial")

        # 1) Correction: duplicate check fails -> still proven via t_ck2; review passes -> all 3 proven
        st = step(st, st.put(replace(st["task-7"], outcome="failed"), replace(st["task-9"], outcome="ok")))
        check_parity(label="dup-check-and-review-pass")

        # 2) Delete duplicate passing check -> drops back to 2 proven, 1 remaining
        st = step(st, st.drop("task-8"))
        check_parity(label="drop-passing-check")

        # 3) Work task correction: edit criteria + move earliest working task to done (reorders buckets!)
        st = step(st, st.put(replace(st["task-1"], wait=None, outcome="ok", needs={**st["task-1"].needs, "criteria": [{"id": "c1", "text": "chk", "check": "lint"}, {"id": "c2", "text": "rev"}]})))
        check_parity(label="edit-criteria-and-reorder")

        # 4) Drop work item -> progress becomes None; then undrop -> restored
        st = step(st, st.put(replace(st["task-1"], needs={**st["task-1"].needs, "dropped": True})))
        check_parity(label="dropped-work")
        st = step(st, st.put(replace(st["task-1"], needs={**st["task-1"].needs, "dropped": False})))
        check_parity(label="undropped-work")

        # 5) Move case-5 failed task from open ask-1 to closed ask-2 (becomes stopped, changes min_rowid order!)
        st = step(st, st.put(replace(st["task-2"], ask="ask-2")))
        check_parity(label="move-task-to-closed-ask")

        # 6) Reopen ask-2 -> task-2 flips stopped -> failed; then delete ask-2 -> stays failed
        st = step(st, st.put(replace(st["ask-2"], wait=OWNER)))
        check_parity(label="reopen-ask")
        st = step(st, st.put(replace(st["ask-2"], wait=None)))
        check_parity(label="close-ask-again")
        st = step(st, st.drop("ask-2"))
        check_parity(label="delete-closed-ask")

        # 7) Simultaneous Ask close + Task move/delete + progress work/review ask move
        st = step(
            st,
            st.put(
                replace(st["ask-3"], wait=None),
                replace(st["task-2"], ask="ask-3"),
                replace(st["task-1"], ask="ask-3"),
                replace(st["task-9"], ask="ask-3"),
            ).drop("task-5"),
        )
        check_parity(label="simultaneous-ask-and-task-and-progress-move")

        # 8) Scale + bounded read/write work: 500 synthetic tasks, 200 failed tasks on ask-bulk
        ask_bulk = Ask(id="ask-bulk", wait=OWNER, words="bulk", source="C1/99.0", lane="lane-1")
        bulk_tasks: list[Subject] = [ask_bulk]
        for i in range(500):
            tid = f"task-bulk-{i}"
            if i < 200:
                bulk_tasks.append(Task(id=tid, wait=None, ask="ask-bulk", lane="lane-1", brief=tid, outcome="failed"))
            elif i < 350:
                bulk_tasks.append(Task(id=tid, wait=None, ask="ask-1", lane="lane-1", brief=tid, outcome="ok"))
            elif i < 450:
                bulk_tasks.append(Task(id=tid, wait=None, ask="ask-1", lane="lane-1", brief=tid, outcome="stopped"))
            else:
                bulk_tasks.append(Task(id=tid, wait=OWNER, ask="ask-1", lane="lane-1", brief=tid))
        st = step(st, st.put(*bulk_tasks))
        check_parity(label="bulk-500")

        # Closing ask-bulk flips 200 failed tasks -> stopped in O(1) SQL writes
        write_sql: list[str] = []
        store.db.set_trace_callback(write_sql.append)
        try:
            st = step(st, st.put(replace(st["ask-bulk"], wait=None)))
        finally:
            store.db.set_trace_callback(None)
        agg_writes = [q for q in write_sql if "task_ask" in q or "task_agg" in q]
        assert len(agg_writes) <= 6, agg_writes
        check_parity(label="bulk-ask-close")

        # Bounded read proof on reopened RO store
        store.db.close()
        reopened = DriveLog(db_path)
        reopened.db.execute("pragma wal_checkpoint(truncate)")
        reopened.db.close()
        ro = DriveLog(db_path, readonly=True)
        try:
            sl = ro.of(drive)
            c_sql, p_sql = list[str](), list[str]()
            ro.db.set_trace_callback(c_sql.append)
            try:
                sl.task_counts()
            finally:
                ro.db.set_trace_callback(None)
            ro.db.set_trace_callback(p_sql.append)
            try:
                sl.drive_progress()
            finally:
                ro.db.set_trace_callback(None)
            assert len(p_sql) == 1 and "task_agg" in p_sql[0] and "subjects" not in p_sql[0], p_sql
            assert len(c_sql) <= 7 and all("group by" not in q.lower() and "subjects_task_state" not in q for q in c_sql), c_sql
            plans = " | ".join(r[3] for q in (*c_sql, *p_sql) for r in ro.db.execute(f"explain query plan {q}"))
            assert "SCAN " not in plans, plans
            assert "subjects_task_bucket" in plans and "task_ask_min" in plans, plans
        finally:
            ro.db.close()
        check_parity(label="reopened")

        # Old saved store validity + reversible migration on private copy
        old_copy = tmp_path / "old-copy.db"
        shutil.copy(db_path, old_copy)
        with sqlite3.connect(old_copy, isolation_level=None) as raw_db:
            raw_db.executescript("drop index subjects_task_bucket; drop table task_agg; drop table task_ask; drop table task_progress;")
        check_parity(old_copy, label="old-store-ro-fallback")
        migrated = DriveLog(old_copy)
        assert migrated.of(drive)._task_agg() is not None
        migrated.db.close()
        check_parity(old_copy, label="old-store-migrated")
    finally:
        store.db.close()


def test_spend_aggregates_precision_windows_corrections_rollback_isolation_upgrade_and_return(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import shutil
    import sqlite3
    from datetime import datetime
    from decimal import Decimal
    from zoneinfo import ZoneInfo

    from ccu import ro

    db_path, drive, other_drive = tmp_path / "spend-min.db", "ask-1", "ask-2"
    la = ZoneInfo("America/Los_Angeles")
    d1 = datetime(2026, 3, 7, 15, 0, tzinfo=la).timestamp()
    d2_dst = datetime(2026, 3, 8, 12, 0, tzinfo=la).timestamp()  # 23h DST spring-forward day
    d3 = datetime(2026, 3, 9, 12, 0, tzinfo=la).timestamp()
    store = DriveLog(db_path)

    def assert_parity(path: Path, at: float, *, target: str = drive, label: str) -> None:
        ro_s = DriveLog(path, readonly=True)
        try:
            sl, full_st = ro_s.of(target), ro_s.load(target)
            exp_today = web._spend_today(full_st, at)
            assert web._load_drive_detail(sl, target, at, include_history=False)["spend"] == exp_today, label
            assert web._load_drive_spend(sl, at) == exp_today | {"all_time_usd": sl._spend_total_scan()}, label
            assert ro.read_db(ro_s.db, "spend", "", {}, now=at, drive=target, prof=spend.PROFILES) == spend.summary(full_st, at), label
        finally:
            ro_s.db.close()

    try:
        slw = store.of(drive)
        st = State()
        st, _ = slw.append(st, d1, "budget.configured", BUDGET, spend.DEFAULT | {"zone": "America/Los_Angeles", "scoped": True})
        st, _, _ = slw.append_batch(st, d1 + 10, (("lane.configured", "lane-1", {"channel": "C1"}), ("lane.asked", "lane-1", {"text": "Spend drive"})))
        st0 = replace(
            State().put(
                replace(st[BUDGET], wait=None),
                Lane(id="lane-1", wait=OWNER, channel="C1"),
                Ask(id=drive, wait=OWNER, words="Spend drive", source="C1/1", lane="lane-1"),
                Task(id="task-w", wait=OWNER, ask=drive, lane="lane-1", brief="work", needs={"node": "work"}),
                Run(id="run-d1-a", wait=None, role="builder", about="task-w", lane="lane-1", outcome="ok", dollars=0.1, model="opus", started=d1, finished=d1 + 5),
                Run(id="run-d1-b", wait=None, role="implement", about="task-w", lane="lane-1", outcome="ok", dollars=0.2, usage="partial", started=d1 + 10, finished=d1 + 15),
                Run(id="run-d2-own", wait=None, role="owner", about="lane-1", lane="lane-1", asks=frozenset({drive}), outcome="ok", dollars=0.000123, host="local", started=d2_dst - 30, finished=d2_dst + 30),
                Run(id="run-d2-jdg", wait=None, role="judge", about=drive, lane=None, outcome="ok", dollars=0.07, started=d2_dst + 60, finished=d2_dst + 65),
                Run(id="run-d2-open", wait=Wait(deadline=d2_dst + 600), role="builder", about="task-w", lane="lane-1", dollars=0.15, started=d2_dst + 120),
                Run(id="run-held", wait=until("hold-box"), role="builder", about="task-w", lane="lane-1", dollars=9.99, held={"run": "run-held", "role": "builder", "about": "task-w"}),
                Hold(id="hold-box", wait=Wait(deadline=d3 + 3600), why="quota"),
            ),
            seq=10,
        )
        st_other = replace(
            State().put(
                replace(st[BUDGET], zone="UTC", wait=None),
                Lane(id="lane-2", wait=OWNER, channel="C2"),
                Ask(id=other_drive, wait=OWNER, words="Other drive", source="C2/1", lane="lane-2"),
                Run(id="run-other", wait=None, role="builder", about=other_drive, lane="lane-2", outcome="ok", dollars=42.5, started=d2_dst, finished=d2_dst + 10),
            ),
            seq=10,
        )
        with store._tx():
            store.of(drive).persist(State(), st0, {}, full=True)
            store.of(other_drive).persist(State(), st_other, {}, full=True)
        for at_t, tag in ((d1 + 60, "d1"), (d2_dst + 180, "d2-dst"), (d3, "d3")):
            assert_parity(db_path, at_t, label=f"init-{tag}")
        assert_parity(db_path, d2_dst + 180, target=other_drive, label="other-drive-isolated")
        assert slw.spend_total() == float(Decimal("0.1") + Decimal("0.2") + Decimal("0.000123") + Decimal("0.07") + Decimal("0.15"))
        assert store.of(other_drive).spend_total() == 42.5

        # Half-hour timezone window (Asia/Kolkata +5:30) and non-aligned fallback window
        st_kol = replace(st0.put(replace(st0[BUDGET], zone="Asia/Kolkata")), seq=11)
        with store._tx():
            store.of(drive).persist(st0, st_kol, {})
        assert_parity(db_path, d2_dst + 180, label="kolkata")
        assert slw.spend_finished(d1 + 1.5, d1 + 10.5) == Decimal("0.1")
        st0 = replace(st_kol.put(replace(st_kol[BUDGET], zone="America/Los_Angeles")), seq=12)
        with store._tx():
            store.of(drive).persist(st_kol, st0, {})

        # Corrections: late run.usage, dollar edit, held toggle, finished day move, reopen, delete, repeated & same-seq saves
        st_u, _ = slw.append(st0, d2_dst + 200, "run.usage", "run-d1-b", {"dollars": 0.35, "tokens": {"m/output": 90}, "scoped": True})
        assert st_u["run-d1-b"].dollars == 0.35
        assert_parity(db_path, d1 + 60, label="late-usage")
        st_c1 = replace(
            st_u.put(
                replace(st_u["run-d1-a"], dollars=0.05, finished=d2_dst + 400),
                replace(st_u["run-held"], held=None, dollars=0.45),
                replace(st_u["run-d2-jdg"], wait=OWNER, finished=None),
            ).drop("run-d1-b"),
            seq=st_u.seq + 1,
        )
        with store._tx():
            store.of(drive).persist(st_u, st_c1, {})
            store.of(drive).persist(st_u, st_c1, {})  # repeated identical save
        st_same = st_c1.put(replace(st_c1["run-d1-a"], dollars=0.25))
        with store._tx():
            store.of(drive).persist(st_c1, st_same, {})
            store.of(drive).persist(st_c1, st_same, {})  # repeated same-seq save
        st_cur = st_same
        assert_parity(db_path, d1 + 60, label="corrected-d1")
        assert_parity(db_path, d2_dst + 500, label="corrected-d2")
        assert store.of(other_drive).spend_total() == 42.5

        # Non-vacuous rollback proof: inject failure AFTER spend_agg/spend_bucket writes before commit, observe across reopen
        d2_bounds = spend.bounds(d2_dst + 500, "America/Los_Angeles")
        before_seq = slw.saved_seq()
        before_all = slw._spend_agg()
        before_fin = slw.spend_finished(*d2_bounds)
        assert before_all is not None
        saw_uncommitted = [False]

        def fail_after_agg(*_a: Any, **_kw: Any) -> tuple[str, ...]:
            assert slw.db.in_transaction
            assert slw._spend_agg() == before_all + Decimal("7.35")
            assert slw.spend_finished(*d2_bounds) == before_fin + Decimal("7.5")
            saw_uncommitted[0] = True
            raise RuntimeError("injected after spend_agg/spend_bucket writes")

        monkeypatch.setattr(slw, "_route_refs", fail_after_agg)
        with pytest.raises(RuntimeError, match="injected after spend_agg"):
            slw.append_batch(st_cur, d2_dst + 600, (("run.ended", "run-d2-open", {"outcome": "ok", "dollars": 7.5}),))
        assert saw_uncommitted[0]

        store.db.close()
        ro_after = DriveLog(db_path, readonly=True)
        try:
            sl_r = ro_after.of(drive)
            assert sl_r.saved_seq() == before_seq
            assert sl_r._spend_agg() == before_all
            assert sl_r.spend_finished(*d2_bounds) == before_fin
            assert sl_r.spend_total() == float(before_all)
            assert ro_after.load(drive)["run-d2-open"].open
        finally:
            ro_after.db.close()
        store = DriveLog(db_path)
        assert_parity(db_path, d2_dst + 500, label="post-rollback-reopen")

        # Bounded row work: 20 vs 200 finished runs (past days + today) -> zero subjects scans, O(1) VM steps
        def seed_scale(n: int) -> Path:
            p = tmp_path / f"scale-{n}.db"
            s = DriveLog(p)
            try:
                subs_l: list[Subject] = [
                    replace(st_cur[BUDGET], zone="America/Los_Angeles"),
                    Lane(id="lane-1", wait=OWNER, channel="C1"),
                    Ask(id=drive, wait=OWNER, words="Scale drive", source="C1/1", lane="lane-1"),
                    Task(id="task-w", wait=OWNER, ask=drive, lane="lane-1", brief="work", needs={"node": "work"}),
                    Run(id="run-live", wait=Wait(deadline=d2_dst + 900), role="builder", about="task-w", lane="lane-1", dollars=0.5, started=d2_dst + 10),
                ]
                for i in range(n):
                    fin = d1 - 86400 * ((i % 10) + 1) if i < n // 2 else d2_dst + 60 + (i % 4) * 900
                    subs_l.append(Run(id=f"run-s-{i}", wait=None, role="implement", about="task-w", lane="lane-1", outcome="ok", dollars=0.1, started=fin - 10, finished=fin))
                with s._tx():
                    s.of(drive).persist(State(), replace(State().put(*subs_l), seq=1), {}, full=True)
                s.db.execute("pragma wal_checkpoint(truncate)")
            finally:
                s.db.close()
            return p

        def measure_scale(p: Path) -> dict[str, int]:
            ro_s = DriveLog(p, readonly=True)
            ticks: dict[str, int] = {}
            try:
                sl, at_m = ro_s.of(drive), d2_dst + 600
                for name, fn in (
                    ("web_spend", lambda: web._load_drive_spend(sl, at_m)),
                    ("web_detail_spend", lambda: sl.spend_finished(*spend.bounds(at_m, "America/Los_Angeles"))),
                ):
                    qs, cnt = list[str](), [0]
                    ro_s.db.set_trace_callback(qs.append)
                    ro_s.db.set_progress_handler(lambda: cnt.__setitem__(0, cnt[0] + 1) or 0, 1)
                    try:
                        fn()
                    finally:
                        ro_s.db.set_progress_handler(None, 0)
                        ro_s.db.set_trace_callback(None)
                    ticks[name] = cnt[0]
                    assert qs and all("$.dollars" not in q and "subjects_run_finished" not in q for q in qs), (name, qs)
                    for q in qs:
                        if q.lstrip().lower().startswith("select"):
                            eqp = " ".join(r[3] for r in ro_s.db.execute(f"explain query plan {q}"))
                            assert "SCAN " not in eqp and "subjects_kind" not in eqp, (name, q, eqp)
            finally:
                ro_s.db.close()
            return ticks

        t_small, t_large = measure_scale(seed_scale(20)), measure_scale(seed_scale(200))
        for k in t_small:
            assert t_large[k] <= t_small[k] * 2, (k, t_small[k], t_large[k])

        # Pre-upgrade store RO fallback + automatic RW upgrade + stale seq upgrade
        store.db.execute("pragma wal_checkpoint(truncate)")
        old_copy = tmp_path / "pre-upgrade.db"
        shutil.copy(db_path, old_copy)
        with sqlite3.connect(old_copy, isolation_level=None) as raw_db:
            raw_db.executescript("drop table spend_agg; drop table spend_bucket;")
        assert_parity(old_copy, d2_dst + 500, label="pre-upgrade-ro-fallback")
        upgraded = DriveLog(old_copy)
        try:
            assert upgraded.of(drive)._spend_agg() == before_all
            upgraded.db.execute("update spend_agg set seq = 0, all_time = '9999' where drive = ?", (drive,))
        finally:
            upgraded.db.close()
        assert_parity(old_copy, d2_dst + 500, label="stale-seq-ro-fallback")
        repaired = DriveLog(old_copy)
        try:
            assert repaired.of(drive)._spend_agg() == before_all
        finally:
            repaired.db.close()
        assert_parity(old_copy, d2_dst + 500, label="post-upgrade")

        # Direct full-persist spend_agg parity
        car_path = tmp_path / "carried.db"
        car_st = replace(
            State().put(
                Lane(id="lane-1", wait=OWNER, channel="C1"),
                Ask(id=drive, wait=OWNER, words="Carry drive", source="C1/1", lane="lane-1"),
                Task(id="task-w", wait=None, ask=drive, lane="lane-1", brief="work", outcome="ok", needs={"node": "work"}),
                Run(id="run-c1", wait=None, role="builder", about="task-w", lane="lane-1", outcome="ok", dollars=1.3, started=d2_dst, finished=d2_dst + 30),
            ),
            seq=5,
        )
        car = DriveLog(car_path)
        try:
            with car._tx():
                car.of(drive).persist(State(), car_st, {}, full=True)
            assert car.of(drive)._spend_agg() == Decimal("1.3")
            assert car.of(drive).spend_total() == 1.3
            assert_parity(car_path, d2_dst + 60, label="post-persist")
        finally:
            car.db.close()
    finally:
        store.db.close()


@pytest.mark.anyio
async def test_running_step_progress_and_stepped_projection_redaction_and_same_step_silence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now_t = [1_700_010_000.0]
    store, drives, da = make_drives(tmp_path, drive="drive-1", now=lambda: now_t[0])
    da.ready = True
    da.submit("owner.said", "web/1", {"text": "Alpha drive"})
    a1 = f"ask-{da.state.seq}"
    da.submit("judge.answered", a1, {"question": "route", "lane": "lane-1", "channel": None})
    while pending := [t for t in da.running if not t.done()]:
        await asyncio.gather(*pending)

    r_ci = Run(
        id="run-ci",
        wait=Wait(deadline=now_t[0] + 600.0),
        role="implement",
        about=a1,
        lane="lane-1",
        title="Verify CI suite",
        started=now_t[0] - 7200.0,
        progress="Waiting for CI",
        stepped=now_t[0] - 180.0,
    )
    r_sec = Run(
        id="run-sec",
        wait=Wait(deadline=now_t[0] + 600.0),
        role="builder",
        about=a1,
        lane="lane-1",
        title="Fetch artifact",
        started=now_t[0] - 600.0,
        progress="Fetch https://s3.example/x?token=topsecret123\nsecond line",
        stepped=now_t[0] - 30.0,
    )
    r_plain = Run(
        id="run-plain",
        wait=Wait(deadline=now_t[0] + 600.0),
        role="builder",
        about=a1,
        lane="lane-1",
        title="Plain worker",
        started=now_t[0] - 300.0,
    )
    r_fin = Run(
        id="run-fin",
        wait=None,
        role="builder",
        about=a1,
        lane="lane-1",
        title="Finished check",
        outcome="ok",
        started=now_t[0] - 900.0,
        finished=now_t[0] - 60.0,
        progress="Done with ghp_1234567890abcdef",
        stepped=now_t[0] - 120.0,
    )
    st = da.state.put(r_ci, r_sec, r_plain, r_fin)
    store.of("drive-1").persist(da.state, st, {})
    da.state = st

    monkeypatch.setattr(web, "COALESCE", 0.05)
    channel = web.Web(drives)
    [origin] = await channel.listen(0)
    port = int(origin.rstrip("/").rsplit(":", 1)[1])

    async def raw_get(path: str) -> dict[str, Any]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
        raw = await r.read()
        w.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        assert head.startswith(b"HTTP/1.1 200 OK"), head
        return json.loads(body)

    async def open_sse(path: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, dict[str, Any]]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
        await w.drain()
        return r, w, await asyncio.wait_for(frames(r), 5.0)

    writers: list[asyncio.StreamWriter] = []
    try:
        det = await raw_get("/api/drives/drive-1")
        by_id = {r["id"]: r for r in det["running"]}
        assert by_id["run-ci"]["title"] == "Verify CI suite"
        assert by_id["run-ci"]["progress"] == "Waiting for CI"
        assert by_id["run-ci"]["stepped"] == now_t[0] - 180.0
        assert by_id["run-ci"]["started"] == now_t[0] - 7200.0
        assert "topsecret123" not in by_id["run-sec"]["progress"]
        assert by_id["run-sec"]["progress"] == "Fetch https://s3.example/x?token=… second line"
        assert "progress" not in by_id["run-plain"] and "stepped" not in by_id["run-plain"]

        fin_runs = (await raw_get("/api/drives/drive-1/runs"))["runs"]
        fin_row = next(r for r in fin_runs if r["id"] == "run-fin")
        assert "progress" not in fin_row and "stepped" not in fin_row

        from cc_unichat import pi, run as run_mod

        tr = pi.Translator()
        ci_label = run_mod.summary(tr.translate({"type": "tool_execution_start", "toolName": "bash", "args": {"command": "gh run watch 42"}}))
        retry_label = run_mod.summary(tr.translate({"type": "auto_retry_start", "attempt": 1, "maxAttempts": 3}))
        assert ci_label == "Waiting for CI" and retry_label == "Model retry 1 of 3"

        pos0 = da.state.seq
        nr, nw, n0 = await open_sse(f"/stream?drive=drive-1&mode=notify&since={pos0}")
        fr, fw, _ = await open_sse("/stream?drive=drive-1")
        writers.extend((nw, fw))
        assert n0 == {"seq": pos0, "changed": False}

        # Same-step heartbeats (empty or identical progress) MUST NOT reset stepped or wake notify SSE.
        step0 = da.state["run-ci"].stepped
        now_t[0] += 30.0
        da.submit("run.alive", "run-ci", {})
        da.submit("run.alive", "run-ci", {"progress": ci_label})
        channel.flush()
        assert da.state["run-ci"].stepped == step0

        # New step produced by #751 Translator -> summary updates stepped and emits a single notify SSE update.
        now_t[0] += 30.0
        da.submit("run.alive", "run-ci", {"progress": retry_label})
        step_seq = da.state.seq
        assert da.state["run-ci"].stepped == now_t[0]
        assert await asyncio.wait_for(frames(nr), 2.0) == {"seq": step_seq, "changed": True}
        assert await asyncio.wait_for(frames(fr), 2.0) == {"seq": step_seq, "changed": True}
        by_id_after = {r["id"]: r for r in (await raw_get("/api/drives/drive-1"))["running"]}
        assert by_id_after["run-ci"]["progress"] == "Model retry 1 of 3"
        assert by_id_after["run-ci"]["stepped"] == now_t[0]
    finally:
        for w in writers:
            w.close()
        await channel.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_legacy_resolve_wait_reason_and_withdrawn_card_page(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def hang(id: str, effect: Effect, state: State) -> Outcome:
        await asyncio.Event().wait()
        raise AssertionError

    now_t = 1_700_000_000.0
    store, drives, da = make_drives(tmp_path, defaultdict(lambda: hang), drive="drive-a", now=lambda: now_t)
    db = drives.open("drive-b")

    # Seed drive-a with: lane-alpha, open decision, queued tasks (slotless, failed dep, next check time),
    # published-then-withdrawn decision + page, rejected decision + page, and shared ambiguous ruling id.
    da.submit("owner.said", "C1/1", {"text": "Alpha drive"})
    ask_a = f"ask-{da.state.seq}"
    da.submit("judge.answered", ask_a, {"question": "route", "lane": "lane-alpha", "channel": None})
    run_busy = Run(id="run-busy-1", wait=Wait(deadline=now_t + 600.0), role="builder", about="task-busy", lane="lane-alpha", host="local")
    t_busy = Task(id="task-busy", wait=until("run-busy-1"), ask=ask_a, lane="lane-alpha", role="builder", brief="Busy builder")
    t_slot = Task(id="task-slot", wait=until("run-busy-1"), ask=ask_a, lane="lane-alpha", role="builder", brief="Waiting for slot", needs={"limits": {"workers": 1}})
    t_fail = Task(id="task-fail", wait=None, ask=ask_a, lane="lane-alpha", role="builder", brief="Failed dep", outcome="failed", why="boom")
    t_dep = Task(id="task-dep", wait=OWNER, ask=ask_a, lane="lane-alpha", role="builder", brief="Blocked on dep", after=("task-fail",))
    t_due = Task(id="task-due", wait=Wait(deadline=now_t + 3600.0), ask=ask_a, lane="lane-alpha", role="builder", brief="Timer task")
    dec_open = Decision(id="dec-open-a", wait=OWNER, ask=ask_a, lane="lane-alpha", doc={"title": "Open choice", "blocks": [{"kind": "options", "options": [{"label": "Go"}, {"label": "Stop"}]}]})
    why_pg_a = pages.Page(id="page-why-a", wait=None, about=ask_a, lane="lane-alpha", title="Why appendix", at=now_t - 1250.0, blocks=({"kind": "text", "text": "Appendix body"},))
    page_open_a = pages.Page(
        id="page-dec-open-a", wait=None, about="dec-open-a", lane="lane-alpha", title="Open choice brief", at=now_t - 1250.0,
        head={
            "summary": "Short summary.",
            "glance": {
                "tone": "warn", "status": "Ready for review", "changed": "Benchmarks updated", "next": "Pick cache mode",
                "why": "  See {page-why-a|Why appendix} and {page-foreign-b|Foreign note}; Authorization: Bearer secretwhy999  ",
            },
        },
        blocks=({"kind": "text", "text": "Plain body without links."},),
    )
    linked_pg_a = pages.Page(id="page-linked-a", wait=None, about=ask_a, lane="lane-alpha", title="Linked spec", at=now_t - 1300.0, blocks=({"kind": "text", "text": "Linked body"},))
    ch_closed = web.Change(id="acme/synth#91", wait=None, repo="acme/synth", number=91, ask=ask_a, lane="lane-alpha", head="a" * 40, active=now_t - 1500.0, read="a" * 40, title="Closed PR", body="Closed PR body.", staging="Staging ok", stored=("private/closed_secret_path.db",), base="main", branch="feat/closed", status="closed")
    rich_card_doc = {
        "title": "Withdrawn choice",
        "blocks": [
            {"kind": "text", "text": "Original card prose with {page-linked-a|Linked spec} and {page-foreign-b|Foreign spec}."},
            {"kind": "visual", "visual": "mermaid", "source": "flowchart TD\n  A --> B", "caption": "Rollout flow"},
            {"kind": "options", "recommended": "Keep cache", "reason": "Cuts p99 by 40%.", "options": [{"label": "Keep cache", "detail": "Steady memory", "cost": "+16 MB"}, {"label": "Drop cache", "detail": "Simpler", "cost": "$0"}]},
        ],
    }
    dec_wd = Decision(id="dec-wd-a", wait=None, ask=ask_a, lane="lane-alpha", doc=rich_card_doc | {"title": "Should we keep the cache?"}, closed="Superseded by plan B", closed_at=now_t - 600.0)
    post_wd = Post(id="post-wd-a", wait=None, about="dec-wd-a", channel="C1", ref="C1/99", doc={"title": "Should we keep the cache?"}, at=now_t - 1200.0)
    page_wd = pages.Page(id="page-dec-wd-a", wait=None, about="dec-wd-a", lane="lane-alpha", title="Withdrawn choice brief", at=now_t - 1200.0, head={"summary": "Original summary with {page-linked-a|Linked spec}.", "glance": {"status": "Ready for review"}}, blocks=({"kind": "text", "text": "Original linked page body with {page-linked-a|Linked spec} and {page-foreign-b|Foreign spec}."},))
    dec_ans = Decision(id="dec-ans-a", wait=None, ask=ask_a, lane="lane-alpha", doc=rich_card_doc | {"title": "Answered choice"}, answer="Keep cache", answered_at=now_t - 300.0, answer_seq=41)
    post_ans = Post(id="post-ans-a", wait=None, about="dec-ans-a", channel="C1", ref="C1/100", doc={"title": "Answered choice"}, at=now_t - 1200.0)
    page_ans = pages.Page(id="page-dec-ans-a", wait=None, about="dec-ans-a", lane="lane-alpha", title="Answered choice", at=now_t - 1200.0, head={"summary": "Answered summary with {page-linked-a|Linked spec}.", "glance": {"status": "Benchmarked"}}, blocks=({"kind": "text", "text": "Answered linked page body with {page-linked-a|Linked spec}."},))
    ap_closed = web.Approval(id=f"acme/synth#91@{'a' * 7}", wait=None, ask=ask_a, lane="lane-alpha", change="acme/synth#91", doc={"blocks": [{"kind": "change", "change": "acme/synth#91"}, {"kind": "options", "options": [{"label": "Merge"}, {"label": "Hold"}]}]}, closed="the PR closed", closed_at=now_t - 500.0)
    post_ap_closed = Post(id="post-ap-closed", wait=None, about=ap_closed.id, channel="C1", ref="C1/101", doc={"title": "Closed PR"}, at=now_t - 1200.0)
    page_ap_closed = pages.Page(id="page-closed-pr-a", wait=None, about=ap_closed.id, lane="lane-alpha", title="Closed PR", at=now_t - 1200.0, blocks=({"kind": "text", "text": "Closed PR page body."},))
    page_live_stored = pages.Page(
        id="page-live-stored",
        wait=None,
        about=ask_a,
        lane="lane-alpha",
        title="Stored live board",
        at=now_t - 1100.0,
        blocks=(
            {"kind": "cards", "scope": "all", "title": "Open decisions"},
            {"kind": "tasks", "scope": "lane:lane-beta", "title": "Scoped work"},
            {"kind": "tasks", "title": "Static steps", "tasks": [{"title": "Keep static row", "state": "todo"}]},
        ),
    )
    dec_rej = Decision(id="dec-rej-a", wait=None, ask=ask_a, lane="lane-alpha", doc={"title": "Rejected choice", "blocks": []})
    post_rej = Post(id="post-rej-a", wait=None, about="dec-rej-a", channel="C1", doc={"title": "Rejected choice"}, at=now_t - 1200.0, returned=("withdrawn",))
    page_rej = pages.Page(id="page-dec-rej-a", wait=None, about="dec-rej-a", lane="lane-alpha", title="Rejected choice", at=now_t - 1200.0, blocks=({"kind": "text", "text": "SECRET_REJECTED"},))
    shared_r = web.Ruling(id="ruling-dup", wait=None, scope="ops", words="shared", source="C1/1", at=now_t)
    st_a = da.state.put(run_busy, t_busy, t_slot, t_fail, t_dep, t_due, dec_open, why_pg_a, page_open_a, linked_pg_a, ch_closed, dec_wd, post_wd, page_wd, dec_ans, post_ans, page_ans, ap_closed, post_ap_closed, page_ap_closed, page_live_stored, dec_rej, post_rej, page_rej, shared_r)
    store.of("drive-a").persist(da.state, st_a, {})
    da.state = st_a

    # Seed drive-b with its own lane-beta, foreign page, and duplicate ruling-dup (ambiguous across drives).
    db.submit("owner.said", "C2/1", {"text": "Beta drive"})
    ask_b = f"ask-{db.state.seq}"
    db.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-beta", "channel": None})
    foreign_pg_b = pages.Page(id="page-foreign-b", wait=None, about=ask_b, lane="lane-beta", title="Foreign spec", at=now_t, blocks=({"kind": "text", "text": "FOREIGN_DRIVE_BODY"},))
    st_b = db.state.put(shared_r, foreign_pg_b)
    store.of("drive-b").persist(db.state, st_b, {})
    db.state = st_b

    channel = web.Web(drives)
    [origin] = await channel.listen(0)
    port = int(origin.rstrip("/").rsplit(":", 1)[1])

    async def get_raw(path: str) -> tuple[int, dict[str, str], bytes]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
        raw = await r.read()
        w.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        lines = head.decode().split("\r\n")
        code = int(lines[0].split(" ", 2)[1])
        hdrs = {k.lower(): v.strip() for k, _, v in (ln.partition(":") for ln in lines[1:] if ":" in ln)}
        return code, hdrs, body

    try:
        # 1. page.wait-reason: stored no slot, specific task dependency, and next check time.
        code, _, body = await get_raw("/api/drives/drive-a")
        assert code == 200
        det_a = json.loads(body)
        work = {w["id"]: w for w in det_a["work"]}
        assert work["task-slot"]["wait_reason"] == "Waiting for an agent slot, all 1 in use"
        assert work["task-dep"]["wait_reason"] == "Blocked by task-fail (failed)"
        assert work["task-due"]["wait_reason"].startswith("looks again ")
        assert "wait_reason" not in work["task-busy"]

        # 1b. Supported glance.why + link appearing only in why on both page APIs, keeping redaction and drive isolation.
        open_url = next(d["page_content_url"] for d in det_a["decisions"] if d["id"] == "dec-open-a")
        expected_glance = {
            "tone": "warn", "status": "Ready for review", "changed": "Benchmarks updated", "next": "Pick cache mode",
            "why": "See {page-why-a|Why appendix} and {page-foreign-b|Foreign note}; Authorization: Bearer …",
        }
        expected_why_links = {"page-why-a": "/api/pages/page-why-a?drive=drive-a", "page-foreign-b": None}
        for p in (open_url, "/api/pages/page-dec-open-a?drive=drive-a&format=json"):
            code, _, body = await get_raw(p)
            assert code == 200, p
            txt = body.decode()
            assert json.loads(txt)["glance"] == expected_glance and json.loads(txt)["links"] == expected_why_links
            assert "secretwhy999" not in txt

        # 2. Closed (withdrawn & answered) card pages: one-line reason / actual answer + full original card & linked page read-only, no hiding, no live action links or private stored paths.
        for p in ("/api/pages/page-dec-wd-a?format=json", "/api/pages/page-dec-wd-a?drive=drive-a&format=json", "/api/drives/drive-a/pages/page-dec-wd-a"):
            code, _, body = await get_raw(p)
            assert code == 200, p
            payload = json.loads(body)
            assert payload["withdrawn_reason"].startswith("Closed ") and "Superseded by plan B" in payload["withdrawn_reason"]
            assert "answered_line" not in payload and payload["card_title"] == "Should we keep the cache?"
            assert payload["story"] == "Original summary with {page-linked-a|Linked spec}."
            assert payload["glance"] == {"status": "Ready for review"}
            assert payload["page_blocks"] == list(page_wd.blocks)
            assert any(b["kind"] == "options" and b["recommended"] == "Keep cache" and b["options"][0]["cost"] == "+16 MB" for b in payload["card_blocks"])
            assert any(b["kind"] == "visual" and b["caption"] == "Rollout flow" for b in payload["card_blocks"])
            assert payload["links"] == {"page-linked-a": "/api/pages/page-linked-a?drive=drive-a", "page-foreign-b": None}
            assert "closed_secret_path.db" not in body.decode() and "FOREIGN_DRIVE_BODY" not in body.decode()
        code, hdrs, body = await get_raw("/api/pages/page-dec-wd-a?drive=drive-a")
        assert code == 200 and "default-src 'none'" in hdrs.get("content-security-policy", "")
        html_txt = body.decode()
        assert "Superseded by plan B" in html_txt and "Original linked page body" in html_txt and "Keep cache" in html_txt and "Cuts p99 by 40%." in html_txt
        assert "closed_secret_path.db" not in html_txt and "ccu-token" not in html_txt and "live_decision_href" not in html_txt

        for p in ("/api/pages/page-dec-ans-a?format=json", "/api/pages/page-dec-ans-a?drive=drive-a&format=json", "/api/drives/drive-a/pages/page-dec-ans-a"):
            code, _, body = await get_raw(p)
            assert code == 200, p
            payload = json.loads(body)
            assert payload["answered_line"].startswith("Answered ") and "Keep cache" in payload["answered_line"]
            assert "withdrawn_reason" not in payload and "card_title" not in payload
            assert payload["story"] == "Answered summary with {page-linked-a|Linked spec}."
            assert payload["page_blocks"] == list(page_ans.blocks)
            assert any(b["kind"] == "options" and b["recommended"] == "Keep cache" and b["reason"] == "Cuts p99 by 40%." for b in payload["card_blocks"])
            assert payload["links"] == {"page-linked-a": "/api/pages/page-linked-a?drive=drive-a", "page-foreign-b": None}
            assert "closed_secret_path.db" not in body.decode() and "FOREIGN_DRIVE_BODY" not in body.decode()
        code, hdrs, body = await get_raw("/api/pages/page-dec-ans-a?drive=drive-a")
        assert code == 200 and "default-src 'none'" in hdrs.get("content-security-policy", "")
        ans_html = body.decode()
        assert "Keep cache" in ans_html and "Answered linked page body" in ans_html and "+16 MB" in ans_html
        assert "closed_secret_path.db" not in ans_html and "ccu-token" not in ans_html and "live_decision_href" not in ans_html
        code, _, body = await get_raw("/api/pages/page-closed-pr-a?drive=drive-a&format=json")
        assert code == 200 and "Staging ok" in body.decode() and "closed_secret_path.db" not in body.decode()
        assert "live_decision_href" not in json.loads(body) and "the PR closed" in json.loads(body)["withdrawn_reason"]
        # Stored self-filling live list blocks stay readable with a working link to owning drive's own list (never cross-drive); static tasks stay intact.
        for p in ("/api/pages/page-live-stored?drive=drive-a&format=json", "/api/pages/page-live-stored?format=json"):
            code, _, body = await get_raw(p)
            assert code == 200, p
            lp = json.loads(body)
            assert lp["links"] == {"drive-list:drive-a": "/#/drives/drive-a"}
            assert lp["page_blocks"][0]["kind"] == "callout" and "{drive-list:drive-a|this drive's list}" in lp["page_blocks"][0]["text"]
            assert lp["page_blocks"][1]["kind"] == "callout" and "{drive-list:drive-a|this drive's list}" in lp["page_blocks"][1]["text"]
            assert lp["page_blocks"][2] == {"kind": "tasks", "title": "Static steps", "tasks": [{"title": "Keep static row", "state": "todo"}]}
            assert "drive-b" not in body.decode()
        assert (await get_raw("/api/pages/page-live-stored?drive=drive-b&format=json"))[0] == 404
        # New self-filling list blocks are refused at the tool boundary (ccu page / daemon.prepare), while static tasks pass.
        from cc_unichat.daemon import prepare as tool_prepare

        ref_live = tool_prepare(da.state, "page", ask_a, {"title": "Live", "blocks": [{"kind": "cards", "scope": "all"}]})
        assert isinstance(ref_live, str) and "write static items or a link to the drive list instead" in ref_live
        assert isinstance(tool_prepare(da.state, "page", ask_a, {"title": "Static", "blocks": [{"kind": "tasks", "tasks": [{"title": "One", "state": "todo"}]}]}), dict)
        # Rejected (unpublished) card page still fails closed with 404.
        assert (await get_raw("/api/pages/page-dec-rej-a?drive=drive-a&format=json"))[0] == 404

        # 3. page.old-links: /api/resolve safely resolves unique stored drive; refuses ambiguity (409) & unknown (404).
        code, _, body = await get_raw("/api/resolve?kind=lane&id=lane-beta")
        assert code == 200 and json.loads(body)["drive"] == "drive-b" and json.loads(body)["kind"] == "lane"
        code, _, body = await get_raw("/api/resolve?kind=item&id=dec-open-a")
        assert code == 200 and json.loads(body) == {"drive": "drive-a", "kind": "decision", "id": "dec-open-a"}
        code, _, body = await get_raw("/api/resolve?kind=item&id=task-dep")
        assert code == 200 and json.loads(body)["drive"] == "drive-a" and json.loads(body)["reason"] == "Blocked by task-fail (failed)"
        code, _, body = await get_raw("/api/resolve?kind=item&id=dec-wd-a")
        assert code == 200 and json.loads(body)["status"] == "withdrawn" and "Superseded by plan B" in json.loads(body)["reason"]
        code, _, body = await get_raw("/api/resolve?kind=item&id=ruling-dup")
        assert code == 409 and json.loads(body) == {"error": "ambiguous"} and "drive-a" not in body.decode() and "drive-b" not in body.decode()
        assert (await get_raw("/api/resolve?kind=item&id=nonexistent-id"))[0] == 404
        assert (await get_raw("/api/resolve?kind=item&id=dec-rej-a"))[0] == 404
    finally:
        await channel.close()
        cleanup_drives(store, drives)


@pytest.mark.anyio
async def test_approval_merge_and_hold_undo_window_and_completed_merge_refusal(tmp_path: Path) -> None:
    from cc_unichat.changes import APPROVE, HOLD, Approval, Change

    now_t = [1_700_010_000.0]
    store, drives, da = make_drives(tmp_path, drive="drive-1", now=lambda: now_t[0])
    db = drives.open("drive-2")
    da.ready = db.ready = True
    da.submit("owner.said", "web/1", {"text": "Alpha drive"})
    a1 = f"ask-{da.state.seq}"
    da.submit("judge.answered", a1, {"question": "route", "lane": "lane-1", "channel": None})
    app_id = f"acme/synth#7@{H1[:7]}"
    ch = Change(id="acme/synth#7", wait=OWNER, repo="acme/synth", number=7, ask=a1, lane="lane-1", head=H1, active=now_t[0], read=H1, ready=True, graded=H1, fresh=True, title="Synthetic PR", verdict="green", approval=app_id)
    app = Approval(id=app_id, wait=OWNER, ask=a1, lane="lane-1", change="acme/synth#7", doc={"blocks": [{"kind": "options", "options": [{"label": APPROVE}]}]})
    st = da.state.put(ch, app)
    store.of("drive-1").persist(da.state, st, {})
    da.state = st
    channel = web.Web(drives)
    raw_json = lambda resp: json.loads(resp.partition(b"\r\n\r\n")[2])
    try:
        # Hold -> undo_until open -> Undo reopens approval & clears Change.tap; cross-drive undo refused.
        code, body = await channel.approve_api("drive-1", "lane-1", app_id, json.dumps({"action": "hold", "head": H1, "request_id": "h-1"}).encode(), True)
        assert code == 200 and da.state[app_id].answer == HOLD
        hold_seq = raw_json(body)["receipt"]
        det = web.drive_detail("drive-1", da.state, now_t[0], {"history": [], "more": None})
        assert det["server_now"] == now_t[0] and det["approval_delivery"][app_id]["undo_until"] == now_t[0] + 600.0
        assert (await channel.act({"drive": "drive-2", "action": f"undo:{app_id}", "answer_seq": hold_seq}, True, db))[0] == 400
        assert (await channel.act({"drive": "drive-1", "action": f"undo:{app_id}", "answer_seq": hold_seq}, True, da))[0] == 200
        assert da.state[app_id].open and da.state["acme/synth#7"].tap is None

        # Merge -> undo_until open -> Undo reopens approval & clears Change.approved/queued; retry after commit returns 409 without second undo.
        code, body = await channel.approve_api("drive-1", "lane-1", app_id, json.dumps({"action": "approve", "head": H1, "request_id": "m-1"}).encode(), True)
        assert code == 200 and da.state[app_id].answer == APPROVE and da.state["acme/synth#7"].approved == H1 and da.state["acme/synth#7"].queued == H1
        m_seq = raw_json(body)["receipt"]
        assert (await channel.act({"drive": "drive-1", "action": f"undo:{app_id}", "answer_seq": m_seq}, True, da))[0] == 200
        assert da.state[app_id].open and da.state["acme/synth#7"].approved is None and da.state["acme/synth#7"].queued is None
        c_dup, b_dup = await channel.act({"drive": "drive-1", "action": f"undo:{app_id}", "answer_seq": m_seq}, True, da)
        assert c_dup == 409 and raw_json(b_dup)["answer"] is None

        # External merge closes PR -> undo_until clears to None and server refuses Undo (never pretends to reverse).
        code, body = await channel.approve_api("drive-1", "lane-1", app_id, json.dumps({"action": "approve", "head": H1, "request_id": "m-2"}).encode(), True)
        assert code == 200
        m2_seq = raw_json(body)["receipt"]
        da.submit("github", "acme/synth", {"guid": "g-merged-1", "event": "pull_request", "action": "closed", "state": "merged", "numbers": [7], "head": H1, "base": "main", "branch": "feat/x"})
        det_m = web.drive_detail("drive-1", da.state, now_t[0], {"history": [], "more": None})
        assert det_m["approval_delivery"][app_id]["undo_until"] is None
        assert (await channel.act({"drive": "drive-1", "action": f"undo:{app_id}", "answer_seq": m2_seq}, True, da))[0] == 409
        assert not da.state[app_id].open and da.state["acme/synth#7"].status == "merged"
    finally:
        cleanup_drives(store, drives)


def test_web_drive_list_targeted_reads_parity_and_open_work_updates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from contextlib import nullcontext

    from cc_unichat.changes import PastQueue
    from cc_unichat.log import Log

    now_t = 1_700_010_000.0
    store, drives, _ = make_drives(tmp_path, drive="drive-wait", now=lambda: now_t)
    for did in ("drive-app", "drive-work", "drive-empty"):
        drives.open(did)
    for dm in drives.daemons.values():
        dm.ready = True

    def save(did: str, *subs: Subject, seq_n: int = 1) -> None:
        st = replace(State().put(*subs), seq=seq_n)
        with store._tx():
            store.of(did).persist(State(), st, {}, full=True)
        if did in drives.daemons:
            drives.daemons[did].state = st

    save(
        "drive-wait",
        Lane(id="lane-w", wait=OWNER, channel="C1"),
        Ask(id="drive-wait", wait=OWNER, words="long words", source="C1/1", lane="lane-w", title="Manual wait title", title_digest="manual"),
        Task(id="task-w", wait=OWNER, ask="drive-wait", lane="lane-w", brief="work"),
        Run(id="run-w", wait=OWNER, role="builder", about="task-w", lane="lane-w", started=now_t),
        Run(id="run-j", wait=OWNER, role="judge", about="drive-wait", lane="lane-w", started=now_t),
        Decision(id="dec-live", wait=OWNER, ask="drive-wait", lane="lane-w", doc=QUESTION),
        Post(id="post-live", wait=None, about="dec-live", channel="C1", doc=QUESTION, at=now_t, ref="1.0"),
        Raise(id="dec-raise", wait=OWNER, ask="drive-wait", lane="lane-w", doc=QUESTION, key="drive-wait", day="2026-11-18", amount=10.0, label="Raise $10"),
        Decision(id="dec-rej", wait=OWNER, ask="drive-wait", lane="lane-w", doc=QUESTION),
        Post(id="post-rej", wait=None, about="dec-rej", channel="C1", doc=QUESTION, at=now_t, returned=("bad_blocks",)),
    )
    app_id = f"acme/app#7@{H1[:7]}"
    save(
        "drive-app",
        Lane(id="lane-a", wait=OWNER, channel="C2"),
        Ask(id="drive-app", wait=OWNER, words="fallback words", source="C2/1", lane="lane-a"),
        Ask(id="ask-child", wait=OWNER, words="child", source="C2/2", lane="lane-a", parent="drive-app"),
        Ask(id="ask-del", wait=None, words="gone", source="C2/3", lane="lane-a", parent="drive-app", deleted=True),
        pages.Page(id="page-drive-app", wait=None, about="drive-app", lane="lane-a", title="Page Fallback Name", at=now_t, blocks=({"kind": "text", "text": "x" * 2000},)),
        Change(id="acme/app#7", wait=OWNER, repo="acme/app", number=7, ask="ask-child", lane="lane-a", head=H1, active=now_t, approval=app_id),
        Approval(id=app_id, wait=OWNER, ask="ask-child", lane="lane-a", change="acme/app#7", doc=QUESTION),
        Change(id="acme/app#8", wait=OWNER, repo="acme/app", number=8, ask="ask-del", lane="lane-a", head=H1, active=now_t),
    )
    lane_work = Lane(id="lane-k", wait=OWNER, channel="C3", context="acme/docs:context/queue-ops")
    ask_work = Ask(id="ask-fallback", wait=OWNER, words="fallback", source="C3/1", lane="lane-k", mail="m@example")
    task_work = Task(id="task-k", wait=OWNER, ask="ask-fallback", lane="lane-k", brief="build")
    run_work = Run(id="run-k", wait=OWNER, role="builder", about="task-k", lane="lane-k", started=now_t)
    save("drive-work", lane_work, ask_work, task_work, run_work)
    save("archive-inert", Lane(id="lane-z", wait=None, channel="C9"), Ask(id="archive-inert", wait=OWNER, words="archived", source="C9/1", lane="lane-z"))
    with store._tx():
        store.db.execute("insert or replace into state values ('archive-inert', 'inert', 'true')")

    decode_calls: list[int] = []
    orig_decode = Log.decode_rows
    monkeypatch.setattr(Log, "decode_rows", lambda self, rows: (decode_calls.append(1), orig_decode(self, rows))[1])
    channel = web.Web(drives)
    sort_key = lambda d: (0 if d["waiting"] else 1 if d["running_count"] else 2, -d["waiting"], -d["running_count"], d["id"])

    def assert_list_parity(label: str) -> dict[str, dict[str, Any]]:
        decode_calls.clear()
        ro, traced = DriveLog(store.path, readonly=True), list[str]()
        monkeypatch.setattr(channel, "_ro_drives", lambda: nullcontext(ro))
        try:
            ro.db.set_trace_callback(traced.append)
            raw = channel.drives_api("/api/drives", {})
            ro.db.set_trace_callback(None)
            head, _, body = raw.partition(b"\r\n\r\n")
            assert head.startswith(b"HTTP/1.1 200") and decode_calls == [], (label, head, decode_calls)
            got = json.loads(body)["drives"]
            expected = sorted((web.drive_summary(did, ro.load(did)) for did in ("drive-wait", "drive-app", "drive-work", "drive-empty")), key=sort_key)
            assert got == expected, (label, got, expected)
            assert len(traced) == 1 and "from events" not in traced[0].lower(), (label, traced)
            steps = [r[3] for r in ro.db.execute(f"explain query plan {traced[0]}")]
            bad = [st for st in steps if st.startswith("SCAN ") and st.split()[1] not in ("state", "json_each", "v", "chg", "q", "ac", "ask_chain")]
            joined = " | ".join(steps)
            assert not bad and "subjects_open" in joined and "subjects_about" in joined and "sqlite_autoindex_subjects_1" in joined, (label, bad, steps)
            return {d["id"]: d for d in got}
        finally:
            ro.db.close()

    try:
        by_id = assert_list_parity("initial")
        assert list(by_id) == ["drive-wait", "drive-work", "drive-app", "drive-empty"]
        assert by_id["drive-wait"]["waiting"] == 2 and by_id["drive-wait"]["running_count"] == 1
        assert by_id["drive-app"]["name"] == "Page Fallback Name" and by_id["drive-app"]["state"] == "approval waiting"
        assert by_id["drive-work"]["name"] == "Queue ops" and by_id["drive-work"]["state"] == "working"

        save("drive-work", lane_work, ask_work, task_work, replace(run_work, held={"reason": "budget"}), seq_n=2)
        assert assert_list_parity("held")["drive-work"]["state"] == "held"
        save("drive-work", lane_work, ask_work, replace(task_work, wait=None, outcome="ok"), replace(run_work, wait=None, outcome="ok"), seq_n=3)
        assert assert_list_parity("idle")["drive-work"]["state"] == "idle"
        save("drive-work", lane_work, ask_work, PastQueue(id="pq-1", wait=OWNER, ask="ask-fallback", lane="lane-k", change="acme/x#1", head=H1, doc=QUESTION), seq_n=4)
        assert assert_list_parity("past-queue")["drive-work"]["state"] == "approval waiting"
        save("drive-work", lane_work, replace(ask_work, wait=None), seq_n=5)
        assert assert_list_parity("done")["drive-work"]["state"] == "done"
        save("drive-work", replace(lane_work, paused="paused"), ask_work, task_work, run_work, seq_n=6)
        assert assert_list_parity("paused")["drive-work"]["state"] == "paused"
    finally:
        cleanup_drives(store, drives)
