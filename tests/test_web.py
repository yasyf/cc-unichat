from __future__ import annotations

import asyncio
import html
import json
import re
import shutil
import subprocess
import sys
import time
import weakref
import zlib
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pytest
from click.testing import CliRunner

from cc_unichat import cli, pages, picture, reduce, run, spend, web
from cc_unichat.changes import Approval, Change
from cc_unichat.clock import deadlines
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.hosts import CAPS, META
from cc_unichat.log import Log
from cc_unichat.meta import Defect
from cc_unichat.model import (
    OWNER,
    Ask,
    Decision,
    Effect,
    Event,
    Lane,
    Post,
    Record,
    Ruling,
    Run,
    State,
    Subject,
    Task,
    Wait,
    until,
)
from cc_unichat.reduce import MAIN, PUBLISH_TRIES
from cc_unichat.spend import BUDGET, Raise
from tests.test_changes import APPROVAL, H1, H2, PR, READ, built
from tests.test_reduce import Story

QUESTION = {"title": "Roll back?", "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}
SEE = {"blocks": [{"kind": "text", "text": "see {dec-9|the question} and {lane-hot|the incident}"}]}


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


def ids(queue: list[dict]) -> list[str]:
    return [i["id"] for i in queue]


def test_the_queue_puts_decisions_and_pr_approvals_together_most_urgent_first() -> None:
    queue = web.project(board().state, 0.0)["queue"]
    assert ids(queue) == ["dec-9", "dec-12", APPROVAL]
    assert [(i["kind"], i["rank"]) for i in queue] == [("decision", 0), ("decision", 1), ("change", 2)]
    assert queue[0]["why"] == "Incident · holds up “Staging is down”"
    assert queue[1]["why"] == "Priority: Blue-green this week · holds up “Blue-green this week”"
    assert queue[2]["why"] == "holds up “Fix the flake”"
    assert queue[2]["unlocks"] == [{"id": "ask-1", "kind": "ask", "title": "Fix the flake"}]
    assert all(i["runs"] == [] for i in queue)
    assert queue[2]["options"] == ["Merge", "Hold"]


def test_queue_task_labels_prefer_bounded_advances_over_raw_title_and_brief() -> None:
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

    by_id = {row["id"]: row for row in web.project(story.state, 0.0)["queue"]}
    assert by_id[dec_adv]["unlocks"] == [
        {"id": t_adv, "kind": "task", "title": "Keep confirmed totals visible during rollout"},
        {"id": t_long, "kind": "task", "title": "Confirm checkout receipts keep accurate totals across every…"},
    ]
    assert by_id[dec_adv]["why"] == (
        "holds up “Keep confirmed totals visible during rollout” "
        "and “Confirm checkout receipts keep accurate totals across every…”"
    )
    assert by_id[dec_fb]["unlocks"] == [{"id": t_fb, "kind": "task", "title": "Verify receipt emails arrive"}]
    assert by_id[dec_fb]["why"] == "holds up “Verify receipt emails arrive”"


def test_within_a_rank_what_blocks_more_comes_first() -> None:
    story = board()
    story("decide", "ask-1", doc=QUESTION | {"title": "Which flake?"})
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "on it"}]})
    queue = web.project(story.state, 0.0)["queue"]
    rest = [i for i in queue if i["rank"] == 2]
    assert [i["blocks"] for i in rest] == sorted((i["blocks"] for i in rest), reverse=True)


def test_an_item_he_is_asking_about_drops_until_the_answer_comes_back() -> None:
    story = board()
    story("owner.said", "web/q1", text="why not friday?", about="dec-9")
    queue = web.project(story.state, 0.0)["queue"]
    assert ids(queue)[-1] == "dec-9"
    assert queue[-1]["why"].startswith("Being answered")
    spoken(story, f"ask-{story.state.seq}", "Friday misses the freeze.", done=True)
    assert ids(web.project(story.state, 0.0)["queue"])[0] == "dec-9"


def test_a_filter_keeps_the_ranked_order_and_only_that_projects_items() -> None:
    queue = web.project(board().state, 0.0)["queue"]
    assert [i["id"] for i in queue if i["project"] == "Database"] == ["dec-12"]
    assert [i["id"] for i in queue if "lane-bg" in (i["lane"], *i["priorities"])] == ["dec-12"]
    assert [i["id"] for i in queue if i["kind"] == "change"] == [APPROVAL]
    assert [i["id"] for i in queue if i["kind"] == "decision"] == ["dec-9", "dec-12"]


def test_every_open_ask_sits_in_exactly_one_project_and_each_priority_lists_its_asks() -> None:
    view = web.project(board().state, 0.0)
    placed = [a for p in view["projects"] for lane in p["lanes"] for a in lane["asks"]]
    assert sorted(placed) == sorted(view["asks"]) and len(placed) == len(set(placed))
    assert {p["id"]: p["asks"] for p in view["priorities"]} == {"lane-hot": ["ask-7"], "lane-bg": ["ask-10"]}
    assert {lane["id"]: lane["kind"] for lane in view["lanes"]}["lane-a"] == "project"


def test_the_top_band_holds_only_what_he_can_act_on_and_incidents() -> None:
    assert web.project(board().state, 0.0)["band"] == {
        "decisions": 2,
        "changes": 1,
        "incidents": [{"id": "ask-7", "title": "Staging is down", "drive": ""}],
    }


def test_an_answered_item_leaves_the_queue_and_undo_brings_it_back() -> None:
    story = board()
    story("decision.answered", "dec-9", answer="Yes", source="web")
    view = web.project(story.state, 0.0)
    assert "dec-9" not in ids(view["queue"])
    story("decision.undone", "dec-9", source="web")
    assert "dec-9" in ids(web.project(story.state, 0.0)["queue"])


def test_references_open_the_exact_dashboard_view_never_slack() -> None:
    story = board()
    story("say", "ask-7", doc=SEE)
    story("post.published", f"post-{story.state.seq}", ref="https://acme.slack.com/archives/C2/p1", drawn="d")
    story("page", "lane-hot", page="page-dec-9", title="Story", blocks=[{"kind": "text", "text": "Why."}])
    story("say", "ask-7", doc={"blocks": [{"kind": "text", "text": "the {page-dec-9|whole story}"}]})
    state = story.state
    links = web.project(state, 0.0)["links"]
    pages = {k: v for k, v in links.items() if k.startswith("page-")}
    assert {k: v for k, v in links.items() if k not in pages} == {
        "dec-9": "#/queue/dec-9",
        "lane-hot": "#/priority/lane-hot",
    }
    assert pages and all(v == f"#/page/{k}" for k, v in pages.items())
    assert web.href(state, "dec-9") == "#/queue/dec-9"
    assert web.href(state, PR) == f"#/queue/{APPROVAL}"
    assert web.href(state, "lane-a") == "#/lane/lane-a"
    assert web.href(state, "ask-1") == "#/item/ask-1"
    post = next(p for p in state.of(Post) if p.about == "ask-7")
    assert web.href(state, post.id) == "#/item/ask-7"


def test_a_run_shows_its_live_progress() -> None:
    story = board()
    story("task", "ask-7", brief="rotate the secret")
    run = f"run-{story.state.seq}"
    story("run.alive", run, progress="rotated 2 of 3 secrets")
    view = web.project(story.state, 0.0)
    assert next(r for r in view["runs"] if r["id"] == run)["progress"] == "rotated 2 of 3 secrets"
    assert view["tasks"][story.state[run].about]["progress"] == "rotated 2 of 3 secrets"


def test_cost_rolls_up_every_runs_dollars() -> None:
    story = board()
    story("run.ended", "run-3", outcome="ok", dollars=1.25, model="opus")
    cost = web.project(story.state, 0.0)["cost"]
    assert cost["dollars"] == 1.25 and cost["by"]["role"]["builder"] == 1.25 and cost["by"]["model"]["opus"] == 1.25


def test_the_nav_is_exactly_the_screens_he_kept() -> None:
    nav = web.project(board().state, 0.0)["nav"]
    assert [(n["id"], n["href"]) for n in nav] == [
        ("queue", "#/queue"),
        ("now", "#/now"),
        ("agents", "#/agents"),
        ("history", "#/history"),
    ]
    site = (web.SITE / "app.js").read_text()
    for gone in ("#/plan", "#/status", "#/chat", "#/asks", "#/review"):
        assert gone not in site


def test_a_push_that_adds_an_item_or_a_reply_tells_him() -> None:
    story = board()
    before = story.state
    story("decide", "ask-1", doc=QUESTION | {"title": "Which flake?"})
    assert web.news(before, story.state) == [
        {"title": "Needs you", "body": "Which flake?", "href": f"#/queue/dec-{story.state.seq}"}
    ]
    before = story.state
    spoken(story, "ask-10", "Writes go first.")
    assert web.news(before, story.state) == [{"title": "Reply", "body": "Writes go first.", "href": "#/item/ask-10"}]
    before = story.state
    story("reacted", "C1/1.0", emoji="eyes")
    assert web.news(before, story.state) == []


def test_hotkeys_do_their_action() -> None:
    state = board().state
    merge = {"answer": "Merge", "source": "web", "head": H1}
    assert web.pressed(state[APPROVAL], "a", H1) == ("decision.answered", APPROVAL, merge)
    assert web.pressed(state["dec-9"], "2", None) == (
        "decision.answered",
        "dec-9",
        {"answer": "No", "source": "web", "head": None},
    )
    with pytest.raises(web.WebError):
        web.pressed(state["dec-9"], "a", None)
    assert web.pressed(state["dec-9"], "u", None) == ("decision.undone", "dec-9", {"source": "web"})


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
    assert web.project(story.state, 0.0)["asks"] == {}


def test_a_web_ask_on_a_slack_lane_posts_top_level_to_the_channel() -> None:
    story = Story()
    story("owner.said", "web/m1", text="status?")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    published = spoken(story, "ask-1", "Two wait on you.", done=True)
    post = story.state[published]
    assert (post.channel, post.to) == ("C1", None)


def test_opening_a_pr_starts_one_review_run_per_head() -> None:
    story = board()
    state = story.state
    daemon = type("D", (), {"state": state})()
    heard = web.Web.heard(type("W", (), {"daemon": daemon})(), f"review:{PR}", "")
    effects = story(*heard[:2], **heard[2])
    assert [(e.kind, e.data["role"]) for e in effects if e.kind == "run.start"] == [("run.start", "side")]
    assert story(*heard[:2], **heard[2]) == []


def test_the_dashboard_answers_the_same_event_slack_does() -> None:
    daemon = type("D", (), {"state": board().state})()
    channel = type("W", (), {"daemon": daemon})()
    assert web.Web.heard(channel, "answer:dec-9", "Yes") == (
        "decision.answered",
        "dec-9",
        {"answer": "Yes", "source": "web", "head": None},
    )
    assert web.Web.heard(channel, "undo:dec-9", "") == ("decision.undone", "dec-9", {"source": "web"})
    assert web.Web.heard(channel, "ask:q2:dec-9", "why?") == (
        "owner.said",
        "web/q2",
        {"text": "why?", "about": "dec-9"},
    )
    with pytest.raises(web.WebError):
        web.Web.heard(channel, "say:ask-1", "{}")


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


def test_static_files_never_leave_the_site() -> None:
    assert web.served("/../web.py", "t")[0] == 404
    assert web.served("/%2e%2e/web.py", "t")[0] == 404
    assert web.served("/visuals.js", "t")[0] == 200
    assert web.served("/node_modules/cc-ui/package.json", "t")[0] == 200
    assert web.served("/node_modules/../web.py", "t")[0] == 404
    status, page = web.served("/", "s3cret")
    assert status == 200 and b'name="ccu-token" content="s3cret"' in page


@pytest.mark.anyio
async def test_dashboard_static_responses_gzip_when_accepted(tmp_path: Path) -> None:
    channel = web.Web(Daemon(Log(tmp_path / "log.db"), {}))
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
        js = (picture.SITE / "app.js").read_bytes()
        head, body = await get("/app.js", "gzip, deflate, br")
        assert b"Content-Encoding: gzip\r\n" in head and b"Vary: Accept-Encoding\r\n" in head
        assert f"Content-Length: {len(body)}\r\n".encode() in head
        assert len(body) < len(js) // 2 and zlib.decompress(body, 31) == js
        for accept in ("", "gzip;q=0", "deflate, br"):
            head, body = await get("/app.js", accept)
            assert b"Content-Encoding:" not in head and b"Vary: Accept-Encoding\r\n" in head and body == js
        head, body = await get("/bun.lock", "gzip")
        assert b"Content-Type: application/octet-stream\r\n" in head and b"Content-Encoding:" not in head
        assert body == (picture.SITE / "bun.lock").read_bytes()
    finally:
        server.close()


_STREAMS: weakref.WeakKeyDictionary[asyncio.StreamReader, tuple[Any, bytearray]] = weakref.WeakKeyDictionary()


async def frames(reader: asyncio.StreamReader) -> dict:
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


@pytest.mark.anyio
async def test_a_change_pushes_exactly_once_and_an_idle_stream_sends_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "COALESCE", 0.01)
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(b"GET /stream HTTP/1.1\r\nHost: x\r\n\r\n")
    first = await frames(reader)
    assert first["view"]["queue"] == [] and first["history"] == []
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    pushed = await frames(reader)
    assert list(pushed["view"]["asks"]) == ["ask-1"] and pushed["moments"][0]["kind"] == "owner.said"
    daemon.submit("reacted", "C1/1.0", {"emoji": "eyes"})
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(frames(reader), 0.3)
    writer.close()
    for task in daemon.running:
        task.cancel()
    server.close()


@pytest.mark.anyio
async def test_a_write_from_off_the_tailnet_owner_is_refused(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    status, reply = await channel.act({"action": "ask:q1", "value": "hi"}, allowed=False)
    message = json.loads(reply.partition(b"\r\n\r\n")[2])["error"]
    assert status == 403 and daemon.state.seq == 0
    assert "{" not in message and "}" not in message and "reload" in message.lower()
    status, reply = await channel.act({"action": "say:ask-1", "value": "{}"}, allowed=True)
    bad = json.loads(reply.partition(b"\r\n\r\n")[2])["error"]
    assert status == 400 and daemon.state.seq == 0 and "{" not in bad and "}" not in bad
    site = (web.SITE / "app.js").read_text()
    assert "await response.text() ||" not in site and "(await response.json()).error" in site
    for task in daemon.running:
        task.cancel()


@pytest.mark.anyio
async def test_a_tap_the_daemon_refuses_is_an_error_on_the_dashboard(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "C1/1.0", {"text": "fix the flake", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("task", "ask-1", {"brief": "fix it"})
    daemon.submit("change.reported", PR, {"run": "run-3", "head": H1})
    daemon.submit("change.read", PR, {"asked": H1, "head": H1, **READ})
    daemon.submit("change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
    channel = web.Web(daemon)
    status, reply = await channel.act({"action": f"answer:{APPROVAL}", "value": "Merge", "head": H2}, allowed=True)
    stale = json.loads(reply.partition(b"\r\n\r\n")[2])["error"]
    assert status == 409 and daemon.state[APPROVAL].open and "{" not in stale and "}" not in stale
    status, _ = await channel.act({"action": f"answer:{APPROVAL}", "value": "Merge", "head": H1}, allowed=True)
    assert status == 200 and daemon.state[PR].approved == H1
    for task in daemon.running:
        task.cancel()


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

    log = Log(tmp_path / "log.db")
    executors = {"react": react, "judge": route, "run.start": started, "run.stop": stop_run, "title": titled}
    daemon = Daemon(log, executors)

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    daemon.submit("owner.said", "C1/1.0", {"text": "fix the flake", "channel": "C1"})
    await drain()
    daemon.submit("task", "ask-1", {"brief": "fix it"})
    await drain()
    task = next(t.id for t in daemon.state.of(Task))
    run = next(r.id for r in daemon.state.live(Run) if r.about == task)
    channel = web.Web(daemon)
    assert web.project(daemon.state, daemon.now())["tasks"][task]["role"] == "builder"

    status, reply = await channel.act({"action": f"stop:{task}", "value": "not needed anymore"}, allowed=True)
    assert status == 200
    seq = json.loads(reply.partition(b"\r\n\r\n")[2])["seq"]
    [event] = log.events([seq])
    assert (event.kind, event.subject, event.data) == (
        "task.stopped",
        task,
        {"why": "not needed anymore", "source": "web"},
    )
    assert not daemon.state[task].open and daemon.state[task].outcome == "stopped"
    assert daemon.state[task].why == "not needed anymore"
    await drain()
    assert stopped == [run]
    assert not daemon.state[run].open and daemon.state[run].outcome == "stopped"
    row = web.project(daemon.state, daemon.now())["tasks"][task]
    assert (row["status"], row["reason"]) == ("stopped", "not needed anymore")


async def posted(port: int, origin: str, token: str | None, payload: dict[str, object] | None = None) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    body = json.dumps(payload or {"action": "ask:q1", "value": "hi"}).encode()
    signed = "" if token is None else f"X-Ccu-Token: {token}\r\n"
    head = f"POST /act HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: {origin}\r\n{signed}"
    head += f"Content-Length: {len(body)}\r\n\r\n"
    writer.write(head.encode() + body)
    reply = await reader.read()
    writer.close()
    return reply.split(b"\r\n")[0]


@pytest.mark.anyio
async def test_only_a_page_the_dashboard_served_can_write(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    here = f"http://127.0.0.1:{port}"
    assert await posted(port, "https://example.com", channel.token) == b"HTTP/1.1 403 Forbidden"
    assert await posted(port, here, None) == b"HTTP/1.1 403 Forbidden"
    assert await posted(port, here, "a-guess") == b"HTTP/1.1 403 Forbidden"
    assert daemon.state.seq == 0
    assert await posted(port, here, channel.token) == b"HTTP/1.1 200 OK"
    assert daemon.state.seq >= 1
    assert channel.token not in channel.snapshot(web.project(daemon.state, daemon.now())).decode()
    assert channel.token not in json.dumps([e.data for e in daemon.log.events()])
    for task in daemon.running:
        task.cancel()
    server.close()


@pytest.mark.anyio
async def test_a_restarted_daemon_keeps_its_token_and_accepts_answers_from_an_open_tab(tmp_path: Path) -> None:
    first_daemon = Daemon(Log(tmp_path / "log.db"), {})
    first_daemon.submit("owner.said", "web/1", {"text": "keep it as built?"})
    first_daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    first_daemon.submit("decide", "ask-1", {"doc": QUESTION})
    decision_id = f"dec-{first_daemon.state.seq}"
    first = web.Web(first_daemon)
    assert (tmp_path / "web-token").stat().st_mode & 0o777 == 0o600
    for task in first_daemon.running:
        task.cancel()
    if first_daemon.timer:
        first_daemon.timer.cancel()
    await asyncio.gather(*first_daemon.running, return_exceptions=True)
    first_daemon.log.db.close()

    second_daemon = Daemon(Log(tmp_path / "log.db"), {})
    second = web.Web(second_daemon)
    assert second.token == first.token
    server = await asyncio.start_server(lambda r, w: second.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        answer = {"action": f"answer:{decision_id}", "value": "Yes"}
        assert await posted(port, f"http://127.0.0.1:{port}", first.token, answer) == b"HTTP/1.1 200 OK"
        assert second_daemon.state[decision_id].answer == "Yes"
        assert not second_daemon.state[decision_id].open
        other_dir = tmp_path / "other"
        other_dir.mkdir()
        other_daemon = Daemon(Log(other_dir / "log.db"), {})
        assert web.Web(other_daemon).token != first.token
        other_daemon.log.db.close()
    finally:
        server.close()
        for task in second_daemon.running:
            task.cancel()
        if second_daemon.timer:
            second_daemon.timer.cancel()


def test_a_tapped_pr_shows_his_answer_and_leaves_the_queue() -> None:
    story = board()
    story("decision.answered", APPROVAL, answer="Merge", source="web", head=H1)
    view = web.project(story.state, 0.0)
    assert view["changes"][PR]["tap"] == "Merge"
    assert APPROVAL not in ids(view["queue"])


async def opened(
    channel: web.Web, last: int | None = None
) -> tuple[asyncio.Server, asyncio.StreamReader, asyncio.StreamWriter]:
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
    resume = f"Last-Event-ID: {last}\r\n" if last is not None else ""
    writer.write(f"GET /stream HTTP/1.1\r\nHost: x\r\n{resume}\r\n".encode())
    return server, reader, writer


@pytest.mark.anyio
async def test_a_slow_client_holds_one_pending_projection_that_carries_every_moment(tmp_path: Path) -> None:
    async def hang(id: str, effect: Effect, state: State) -> Outcome:
        await asyncio.Event().wait()
        raise AssertionError

    daemon = Daemon(Log(tmp_path / "log.db"), dict.fromkeys(("react", "judge", "title"), hang))
    channel = web.Web(daemon)
    server, reader, writer = await opened(channel)
    await frames(reader)
    for n in range(3):
        daemon.submit("owner.said", f"C1/{n}.0", {"text": f"ask {n}", "channel": "C1"})
    channel.flush()
    [pending] = channel.streams.values()
    assert pending["seq"] == 3 and list(pending["view"]["asks"]) == ["ask-1", "ask-2", "ask-3"]
    pushed = await frames(reader)
    assert [m["text"] for m in pushed["moments"]] == ["ask 0", "ask 1", "ask 2"]
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(frames(reader), 0.3)
    writer.close()
    for task in daemon.running:
        task.cancel()
    server.close()


@pytest.mark.anyio
async def test_history_is_a_bounded_page_older_pages_come_by_cursor_and_a_reconnect_resumes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "PAGE", 2)
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    for n in range(4):
        daemon.submit("owner.said", f"C1/{n}.0", {"text": f"ask {n}", "channel": "C1"})
        daemon.submit("reacted", f"C1/{n}.0", {"emoji": "eyes"})
    server, reader, writer = await opened(channel)
    first = await frames(reader)
    assert [m["seq"] for m in first["history"]] == [5, 7] and first["more"] == 5 and first["since"] == 0
    assert [m["seq"] for m in channel.page(before=first["more"])["history"]] == [1, 3]
    for query in ("", "?before=", "?before=5"):
        r, w = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
        w.write(f"GET /history{query} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        head, _, body = (await r.read()).partition(b"\r\n\r\n")
        w.close()
        assert head.startswith(b"HTTP/1.1 200")
        assert [m["seq"] for m in json.loads(body)["history"]] == ([1, 3] if query.endswith("5") else [5, 7])
    writer.close()
    server.close()
    server, reader, writer = await opened(channel, last=6)
    resumed = await frames(reader)
    assert [m["seq"] for m in resumed["history"]] == [7] and resumed["since"] == 6 and resumed["more"] is None
    writer.close()
    for task in daemon.running:
        task.cancel()
    server.close()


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


async def ccu_post(port: int, payload: dict) -> tuple[int, dict]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    body = json.dumps(payload).encode()
    head = f"POST /ccu HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: {len(body)}\r\n\r\n".encode()
    writer.write(head + body)
    raw = await reader.read()
    writer.close()
    status, _, data = raw.partition(b"\r\n\r\n")
    return int(status.split(b" ")[1]), json.loads(data)


@pytest.mark.anyio
async def test_a_remote_peer_acts_only_as_its_own_open_run_and_an_unmapped_peer_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", id, {}

    executors = {k: noop for k in ("react", "judge", "run.start", "run.follow", "host.release", "change.read", "title")}
    daemon = Daemon(Log(tmp_path / "log.db"), executors)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix a", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("task", "ask-1", {"brief": "work a", "role": "builder"})
    run_a = next(r.id for r in daemon.state.of(Run) if r.role == "builder")
    daemon.submit("run.started", run_a, {"stream": "/s/a.jsonl", "pid": 1, "host": "m-a", "workspace": "pool-a"})
    daemon.submit("owner.said", "C2/2.0", {"text": "fix b", "channel": "C2"})
    ask_b = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask_b, {"question": "route", "lane": "lane-b", "channel": "C2"})
    daemon.submit("task", ask_b, {"brief": "work b", "role": "builder"})
    run_b = next(r.id for r in daemon.state.of(Run) if r.role == "builder" and r.id != run_a)
    daemon.submit("run.started", run_b, {"stream": "/s/b.jsonl", "pid": 2, "host": "m-b", "workspace": "pool-b"})
    daemon.submit("task", ask_b, {"brief": "done", "role": "rote"})
    run_done = next(r.id for r in daemon.state.of(Run) if r.role == "rote")
    daemon.submit("run.started", run_done, {"stream": "/s/d.jsonl", "pid": 3, "host": "m-d", "workspace": "pool-done"})
    daemon.submit("run.ended", run_done, {"outcome": "ok"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)

    peer: list[str | None] = ["pool-a"]

    async def fake_run(*args: str) -> str | None:
        if peer[0] is None:
            return None
        node = {"Name": f"{peer[0]}.example.invalid."}
        return json.dumps({"Node": node, "UserProfile": {"LoginName": "tagged-devices"}})

    monkeypatch.setattr(web, "run", fake_run)
    channel = web.Web(daemon)
    tailnet = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
    loopback = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port, local_port = tailnet.sockets[0].getsockname()[1], loopback.sockets[0].getsockname()[1]
    try:
        status, reply = await ccu_post(
            port, {"kind": "change.reported", "subject": PR, "data": {"run": run_b, "head": H1}}
        )
        assert status == 200 and "seq" in reply
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert (daemon.state[PR].ask, daemon.state[PR].lane) == ("ask-1", "lane-a")
        reported = next(e for e in daemon.log.events() if e.kind == "change.reported" and e.subject == PR)
        assert reported.data["run"] == run_a

        status, reply = await ccu_post(
            port, {"kind": "ruling", "subject": "ci", "data": {"run": run_b, "words": "keep it fast"}}
        )
        assert status == 200 and "seq" in reply
        ruled = next(e for e in daemon.log.events() if e.kind == "ruling" and e.subject == "ci")
        assert ruled.data["run"] == run_a

        status, shown = await ccu_post(port, {"kind": "show", "subject": run_a})
        assert status == 200 and shown["workspace"] == "pool-a"

        before = daemon.state.seq
        status, spent = await ccu_post(port, {"kind": "spend", "subject": ""})
        assert status == 200 and "by" in spent
        status, logged = await ccu_post(port, {"kind": "log", "subject": PR, "data": {"of": "change.reported"}})
        assert status == 200 and [(e["kind"], e["data"]["run"]) for e in logged["events"]] == [
            ("change.reported", run_a)
        ]
        status, logged = await ccu_post(port, {"kind": "log", "subject": "", "data": {"text": "keep it", "limit": 5}})
        assert status == 200 and [e["seq"] for e in logged["events"]] == [ruled.seq]
        assert daemon.state.seq == before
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
        assert daemon.state.seq == before
    finally:
        tailnet.close()
        loopback.close()
        for task in daemon.running:
            task.cancel()
        if daemon.timer:
            daemon.timer.cancel()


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
    daemon = Daemon(Log(tmp_path / "log.db"), executors)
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
    channel = web.Web(daemon)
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
        for task in daemon.running:
            task.cancel()
        if daemon.timer:
            daemon.timer.cancel()


@pytest.mark.anyio
async def test_dashboard_projection_hides_ids_separates_held_runs_and_translates_tools(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    ceilings = {"0": 100.0, "1": 100.0, "2": 100.0}
    daemon.submit("budget.configured", BUDGET, {"ceilings": ceilings, "meta": 0.0, "zone": "America/Los_Angeles"})
    daemon.submit("owner.said", "web/1", {"text": "Add a slugify function to textkit"})
    daemon.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-main", "channel": None})
    ended = {"outcome": "ok", "dollars": 0.27, "model": "claude-opus-5-5", "result": "Started implementation."}
    daemon.submit("run.ended", "run-3", ended)
    brief1 = "Add a slugify function to textkit with tests. Branch off main."
    daemon.submit("task", "ask-2", {"brief": brief1, "role": "implement", "repo": "o/r"})
    daemon.submit("run.ended", "run-5", {"outcome": "unstarted", "result": "KeyError: 'cursor_env'"})
    daemon.submit("run.ended", "run-6-task-5", {"outcome": "unstarted", "result": "KeyError: 'cursor_env'"})
    brief2 = "Write code in o/r: add a slugify function to textkit with tests."
    daemon.submit("task", "ask-2", {"brief": brief2, "role": "builder"})
    daemon.submit("run.started", "run-8", {"host": "sprite-1", "stream": "/s/8.jsonl", "pid": 1})
    daemon.submit(
        "run.alive",
        "run-8",
        {
            "offset": 1,
            "progress": "Bash: git checkout -b add-slugify && cat > textkit/__init__.py <<'EOF'",
            "dollars": 0.15,
            "tokens": {"claude-opus-5-5/cache_write": 61430},
        },
    )
    daemon.submit("effect.failed", "eff-1", {"kind": "run.start"})
    view = web.project(daemon.state, daemon.now())

    assert [p["name"] for p in view["projects"]] == ["Your asks"]
    assert {lane["id"]: lane["name"] for lane in view["lanes"]} == {
        "lane-main": "Your asks",
        META: "System improvements",
    }
    assert view["asks"]["ask-2"]["tasks"] == ["task-8"]
    assert view["tasks"]["task-8"]["attempts"][0]["reason"] == "unstarted: KeyError: 'cursor_env'"
    builder = next(r for r in view["runs"] if r["id"] == "run-8")
    assert (builder["live"], builder["status"], builder["label"], builder["model"]) == (
        True,
        "working",
        "Builder",
        "claude-opus-5-5",
    )
    assert builder["progress"] == "Bash: git checkout -b add-slugify && cat > textkit/__init__.py <<'EOF'"
    assert (builder["ask"], builder["for_title"]) == ("ask-2", "Add a slugify function to textkit")
    assert not any(r["role"] == "judge" for r in view["runs"])
    assert any(r["id"] == "run-3" and r["label"] == "Coordinator" for r in view["runs"])
    low = {"ceilings": {"0": 100.0, "1": 100.0, "2": 0.40}, "meta": 0.0, "zone": "America/Los_Angeles"}
    daemon.submit("budget.configured", BUDGET, low)
    daemon.submit("task", "ask-2", {"brief": "Add README examples", "role": "builder"})
    view2 = web.project(daemon.state, daemon.now())
    held = [r for r in view2["runs"] if r["status"] == "held"]
    assert len(held) == 1
    assert (held[0]["live"], held[0]["held"], held[0]["label"]) == (False, "Spend ceiling reached", "Builder")
    assert "unknown" not in view["cost"]["by"]["model"]
    assert {k: v for k, v in view["cost"]["by"]["model"].items() if v > 0} == pytest.approx({"claude-opus-5-5": 0.42})
    for task in daemon.running:
        task.cancel()


@pytest.mark.anyio
async def test_history_from_real_log_names_what_finished_for_which_ask_and_why(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    daemon.submit("owner.said", "web/1", {"text": "Add a slugify function to textkit"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-main", "channel": None})
    daemon.submit("run.ended", "run-2", {"outcome": "ok", "dollars": 0.27, "result": "Dispatched implementation task."})
    daemon.submit("task", "ask-1", {"brief": "Add a slugify function to textkit", "role": "implement", "repo": "o/r"})
    daemon.submit("run.ended", "run-4", {"outcome": "unstarted", "result": "KeyError: 'cursor_env'"})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    daemon.submit("decision.answered", "dec-6", {"answer": "Yes"})

    hist = channel.page()["history"]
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
        assert not any(m["subject"] == turn for m in channel.page()["history"])
        daemon.submit("lane.asked", "lane-main", {"text": "and a test for it"})
    assert list(turns.values()) == pytest.approx([0.31, 0.19])
    failed = next(m for m in hist if m["subject"] == "run-4")
    assert (failed["label"], failed["status"], failed["ask"]) == ("Implementer failed", "failed", "ask-1")
    assert failed["text"] == "Add a slugify function to textkit"
    assert failed["reason"] == "unstarted: KeyError: 'cursor_env'"
    decided = next(m for m in hist if m["kind"] == "decision.answered")
    assert (decided["label"], decided["text"], decided["ask"]) == ("You decided", "Roll back?: Yes", "ask-1")
    for task in daemon.running:
        task.cancel()


@pytest.mark.anyio
async def test_a_stopped_run_shows_once_in_history_with_its_reason_said_once(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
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

    ended = [m for m in channel.page()["history"] if m["subject"] in ("run-3", late.id)]
    assert [(m["subject"], m["text"], m["reason"]) for m in ended] == [
        ("run-3", "Add a slugify function to textkit", "Reviewed head is merged"),
        (late.id, "Add its tests", "superseded"),
    ]
    first = (ended[0]["label"], ended[0]["status"], ended[0]["at"])
    assert first == ("Implementer stopped", "stopped", daemon.state["run-3"].finished)
    for task in daemon.running:
        task.cancel()


@pytest.mark.anyio
async def test_merged_prs_from_change_read_count_once_and_upgrade_the_moments_index(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    log.db.execute(
        "create index moments on events (seq) where kind in ('owner.said', 'decision.answered', 'decide', 'run.ended')"
        " or kind = 'github' and json_extract(data, '$.state') = 'merged'"
    )
    daemon = Daemon(log, {})
    channel = web.Web(daemon)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix the flake", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("task", "ask-1", {"brief": "fix it"})
    daemon.submit("change.reported", PR, {"run": "run-3", "head": H1})
    daemon.submit("change.read", PR, {"asked": H1, "head": H1, **READ})
    daemon.submit("change.read", PR, {"asked": H1, "head": H1, **(READ | {"state": "merged"})})
    daemon.submit("change.read", PR, {"asked": H1, "head": H1, **(READ | {"state": "merged"})})
    hook = {"guid": "g1", "event": "pull_request", "numbers": [7], "state": "merged", "head": H1}
    daemon.submit("github", "o/r", hook)
    merged = [m for m in channel.page()["history"] if m["kind"] == "merged"]
    assert len(merged) == 1 and merged[0]["subject"] == PR and merged[0]["text"] == READ["title"]
    for task in daemon.running:
        task.cancel()


def test_ask_projection_lists_pages_answering_it() -> None:
    story = board()
    story("page", "ask-7", title="Outage report", blocks=[{"kind": "text", "text": "Details."}])
    page_id = f"page-{story.state.seq}"
    view = web.project(story.state, 0.0)
    assert view["asks"]["ask-7"]["pages"] == [{"id": page_id, "title": "Outage report"}]
    assert view["pages"][page_id]["ask"]["id"] == "ask-7"


def test_task_title_is_brief_first_line_and_multi_ask_runs_keep_lane_title() -> None:
    story = Story()
    story("owner.said", "web/1", text="Rename textkit to something less generic")
    story("judge.answered", "ask-1", question="route", lane="lane-main", channel=None)
    brief = "Rename the package to textwright\nRepo yasyf/ccu-rehearsal, branch off main (head f91a2a2)."
    story("task", "ask-1", brief=brief, role="builder")
    story("decide", "ask-1", doc=QUESTION | {"title": "Pick a package name"})
    story("run.ended", "run-2", outcome="ok", dollars=0.20, result="Dispatched the rename task.")
    story("owner.said", "web/2", text="Make me a page explaining textkit's public API")
    story("judge.answered", "ask-6", question="route", lane="lane-main", channel=None)

    view = web.project(story.state, 0.0)
    by = pages.runs_by(story.state)
    assert view["tasks"]["task-3"]["title"] == "Rename the package to textwright"
    assert pages.shown(story.state, "task-3", by, pages.ask_summaries(story.state, by))["title"] == (
        "Rename the package to textwright"
    )
    assert view["decisions"]["dec-4"]["title"] == "Pick a package name"
    assert view["queue"][0]["why"] == "holds up “Rename textkit to something less generic”"
    coord = next(r for r in view["runs"] if r["id"] == "run-2")
    assert (coord["ask"], coord["for_title"]) == ("ask-1", "Rename textkit to something less generic")
    assert coord["summary"] == "Rename textkit to something less generic"
    multi = story.state.put(
        Run(
            id="run-99",
            wait=None,
            role="owner",
            about="lane-main",
            lane="lane-main",
            asks=frozenset({"ask-1", "ask-6"}),
            outcome="ok",
            finished=2.0,
        )
    )
    multi_coord = next(r for r in web.project(multi, 0.0)["runs"] if r["id"] == "run-99")
    assert (multi_coord["ask"], multi_coord["for_title"]) == (None, "Your asks")
    assert multi_coord["summary"] == "Your asks"
    site = (web.SITE / "app.js").read_text()
    assert "seenBelongs" in site and "groupRuns" in site


def test_project_computes_lane_state_in_one_pass_and_scales_linearly(monkeypatch: pytest.MonkeyPatch) -> None:
    real_web_seq, real_pages_seq, real_of = web.seq, pages.seq, State.of
    counts: dict[str, int] = {"seq": 0, "reads": 0}

    def counted_web_seq(id: str) -> int:
        counts["seq"] += 1
        return real_web_seq(id)

    def counted_pages_seq(id: str) -> int:
        counts["seq"] += 1
        return real_pages_seq(id)

    def counted_of(self: State, cls: type):
        counts["reads"] += len(self.subjects)
        return real_of(self, cls)

    monkeypatch.setattr(web, "seq", counted_web_seq)
    monkeypatch.setattr(pages, "seq", counted_pages_seq)
    monkeypatch.setattr(State, "of", counted_of)

    def measure(n: int) -> tuple[int, int]:
        lane = Lane(id=MAIN, wait=None, channel="web://lane-main")
        page = pages.Page(id=f"page-{MAIN}", wait=None, about=MAIN, lane=MAIN, title="Your asks", at=0.0)
        coord = Run(id="run-0", wait=None, role="owner", about=MAIN, lane=MAIN, outcome="ok")
        subjects: list[Subject] = [lane, page, coord]
        for i in range(1, n + 1):
            aid, tid, rid = f"ask-{i}", f"task-{i}", f"run-{i}"
            subjects.extend(
                (
                    Ask(id=aid, wait=until(tid), words=f"ship item {i}", source=f"web/{i}", lane=MAIN),
                    Task(id=tid, wait=until(rid), brief=f"implement item {i}", ask=aid, lane=MAIN),
                    Run(id=rid, wait=Wait(deadline=60.0), role="builder", about=tid, lane=MAIN),
                )
            )
        state = State().put(*subjects)
        counts.update(seq=0, reads=0)
        view = web.project(state, 0.0)
        assert len(view["asks"]) == n and len(view["lanes"][0]["asks"]) == n
        return counts["seq"], counts["reads"]

    seq_1, reads_1 = measure(1)
    seq_200, reads_200 = measure(200)
    assert seq_200 <= 250 * seq_1
    assert reads_200 <= 250 * reads_1


def test_worker_run_shows_task_title_and_outcome_never_raw_result_text() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add titlecase to textkit")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    brief = "Rebase the titlecase PR onto main\nRepo yasyf/ccu-rehearsal, branch add-titlecase."
    story("task", "ask-1", brief=brief, role="rote")
    story("run.alive", "run-3", progress="Bash: git push --force-with-lease")
    raw_worker = (
        "PR #5 is now rebased onto main (`eb620fd`) and force-pushed to `add-titlecase`. "
        "`gh pr view 5` reports `MERGEABLE`."
    )
    raw_coord = "Waiting for your merge tap on PR #5."
    story("run.ended", "run-3", outcome="ok", dollars=0.06, model="claude-sonnet-5-5", result=raw_worker)
    story("run.ended", "run-2", outcome="ok", dollars=0.20, model="claude-opus-5-5", result=raw_coord)

    view = web.project(story.state, 0.0)
    worker = next(r for r in view["runs"] if r["id"] == "run-3")
    assert (worker["status"], worker["outcome"], worker["progress"]) == ("done", "ok", None)
    assert (worker["summary"], worker["for_title"]) == ("Rebase the titlecase PR onto main", "Add titlecase to textkit")
    assert worker["task_title"] == "Rebase the titlecase PR onto main" and "task_brief" not in worker
    assert "brief" not in view["tasks"]["task-3"]
    assert web.item_row(story.state, "task-3", 0.0)["brief"] == brief
    coord = next(r for r in view["runs"] if r["id"] == "run-2")
    assert (coord["status"], coord["outcome"], coord["summary"]) == ("done", "ok", "Add titlecase to textkit")
    assert "result" not in worker and "result" not in coord
    assert (web.item_row(story.state, "run-3", 0.0)["result"], web.item_row(story.state, "run-2", 0.0)["result"]) == (
        raw_worker,
        raw_coord,
    )
    assert {"started", "finished", "produced"} <= set(worker)
    events = [
        Event(5, 0.0, "run.ended", "run-3", {"outcome": "ok", "dollars": 0.06, "result": raw_worker}),
        Event(6, 0.0, "run.ended", "run-2", {"outcome": "ok", "dollars": 0.20, "result": raw_coord}),
    ]
    names = web.lane_names(story.state)
    dumped = json.dumps([{k: v for k, v in r.items() if k != "result"} for r in view["runs"]]) + json.dumps(
        [m for e in events if (m := web.moment(e, story.state, names))]
    )
    for secret in ("eb620fd", "add-titlecase", "gh pr view", "Waiting for your merge tap"):
        assert secret not in dumped


def test_cost_projection_has_no_cache_tile_and_one_row_per_model() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add titlecase to textkit")
    triage = [{"model": "claude-sonnet-5-5", "tokens": {"input": 100}, "dollars": 0.03}]
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None, spent=triage, dollars=0.03)
    story("task", "ask-1", brief="Add titlecase", role="rote")
    tokens = {"claude-sonnet-5-5/cache_write": 1000, "claude-sonnet-5-5/cache_read": 5000}
    story("run.ended", "run-3", outcome="ok", model="claude-sonnet-5-5", dollars=0.66, tokens=tokens)

    view = web.project(story.state, 0.0)
    by_model = {k: v for k, v in view["cost"]["by"]["model"].items() if v > 0}
    assert by_model == pytest.approx({"claude-sonnet-5-5": 0.69})
    assert "sonnet" not in view["cost"]["by"]["model"]
    site = (web.SITE / "app.js").read_text()
    assert "Cache writes / reads" not in site
    assert r".replace(/\*([^*\n]+)\*/g, '<strong>$1</strong>')" in site
    assert r".replace(/\*([^*\n]+)\*/g, '<em>$1</em>')" not in site
    assert r".replace(/(^|[^\w])_([^_\n]+)_(?!\w)/g, '$1<em>$2</em>')" in site


def active_queue_asks(views: dict[str, dict]) -> dict[str, list[str]]:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        body = site.split(f"function {name}", 1)[1].split("\n}\n", 1)[0]
        return f"function {name}{body}\n}}"

    script = "\n".join(
        [
            "const entries = (value) => Object.entries(value ?? {});",
            "const route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "let view;",
            fn("activeQueueAsks"),
            "const cases = JSON.parse(await Bun.stdin.text());",
            "const out = Object.fromEntries(Object.entries(cases).map(([k, v]) => {",
            "  view = v;",
            "  return [k, activeQueueAsks().map(([id]) => id)];",
            "}));",
            "console.log(JSON.stringify(out));",
        ]
    )
    proc = subprocess.run(["bun", "-e", script], input=json.dumps(views), text=True, capture_output=True, check=True)
    return json.loads(proc.stdout)


def test_the_queue_in_progress_panel_excludes_done_asks() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add slugify to textkit")
    first = f"ask-{story.state.seq}"
    story("judge.answered", first, question="route", lane=MAIN, channel=None)
    turn = story.state[MAIN].run
    spoken(story, first, "Slugify is in.", done=True)
    story("run.ended", turn, outcome="ok")
    story("owner.said", "web/2", text="Add titlecase to textkit")
    second = f"ask-{story.state.seq}"
    story("judge.answered", second, question="route", lane=MAIN, channel=None)

    view = web.project(story.state, 0.0)
    assert first not in view["asks"]
    assert pages.ask_status(story.state[first], {}) == ("done", None)
    assert view["asks"][second]["status"] == "working"
    site = (web.SITE / "app.js").read_text()
    assert "!a.about && a.has_work" in site
    assert not any(name in site for name in ("runServesAsk", "askHasWork", "askLiveStep", "queuedAsks"))

    dec_only = Story()
    dec_only("owner.said", "web/1", text="Ship the rollout?")
    dec_ask = f"ask-{dec_only.state.seq}"
    dec_only("judge.answered", dec_ask, question="route", lane=MAIN, channel=None)
    dec_turn = dec_only.state[MAIN].run
    dec_only("decide", dec_ask, doc=QUESTION)
    dec_plus_turn_view = web.project(dec_only.state, 0.0)
    dec_only("run.ended", dec_turn, outcome="ok")
    dec_only_view = web.project(dec_only.state, 0.0)

    dec_task = Story()
    dec_task("owner.said", "web/1", text="Migrate schema and confirm cutover")
    mixed_ask = f"ask-{dec_task.state.seq}"
    dec_task("judge.answered", mixed_ask, question="route", lane=MAIN, channel=None)
    mixed_turn = dec_task.state[MAIN].run
    dec_task("decide", mixed_ask, doc=QUESTION)
    dec_task("task", mixed_ask, brief="Backfill table")
    worker = f"run-{dec_task.state.seq}"
    dec_task("run.ended", mixed_turn, outcome="ok")
    dec_plus_task_view = web.project(dec_task.state, 0.0)
    dec_task("run.ended", worker, outcome="ok")
    dec_task("run.ended", dec_task.state[MAIN].run, outcome="ok")
    mixed_ended_view = web.project(dec_task.state, 0.0)

    timer_story = Story()
    timer_story("owner.said", "web/1", text="Watch the release")
    timer_ask = f"ask-{timer_story.state.seq}"
    timer_story("judge.answered", timer_ask, question="route", lane=MAIN, channel=None)
    timer_turn = timer_story.state[MAIN].run
    timer_story("task", timer_ask, brief="Check back", at=60.0)
    timer_task = f"task-{timer_story.state.seq}"
    timer_story("run.ended", timer_turn, outcome="ok")
    timer_only_view = web.project(timer_story.state, 0.0)
    timer_story("decide", timer_ask, doc=QUESTION)
    dec_plus_timer_view = web.project(timer_story.state, 0.0)
    timer_story("deadline.fired", timer_task, deadline=60.0)
    timer_story("run.ended", timer_story.state[MAIN].run, outcome="ok")
    dec_timer_ended_view = web.project(timer_story.state, 0.0)

    multi = Story()
    multi("owner.said", "web/1", text="Approve deploy?")
    quiet_dec_ask = f"ask-{multi.state.seq}"
    multi("judge.answered", quiet_dec_ask, question="route", lane="lane-a", channel=None)
    t1 = multi.state["lane-a"].run
    multi("decide", quiet_dec_ask, doc=QUESTION)
    multi("run.ended", t1, outcome="ok")
    multi("lane.asked", "lane-a", text="Investigate unrelated alert")
    active_ask = f"ask-{multi.state.seq}"
    multi_view = web.project(multi.state, 0.0)

    assert active_queue_asks(
        {
            "turn_no_progress": view,
            "decision_only": dec_only_view,
            "decision_plus_turn": dec_plus_turn_view,
            "decision_plus_task": dec_plus_task_view,
            "mixed_ended": mixed_ended_view,
            "timer_only": timer_only_view,
            "decision_plus_timer": dec_plus_timer_view,
            "decision_timer_ended": dec_timer_ended_view,
            "multi_lane": multi_view,
        }
    ) == {
        "turn_no_progress": [second],
        "decision_only": [],
        "decision_plus_turn": [dec_ask],
        "decision_plus_task": [mixed_ask],
        "mixed_ended": [],
        "timer_only": [timer_ask],
        "decision_plus_timer": [timer_ask],
        "decision_timer_ended": [],
        "multi_lane": [active_ask],
    }


def statuses(story: Story, ask: str) -> tuple[tuple[str, str | None], str]:
    shown = pages.ask_status(story.state[ask], pages.ask_summaries(story.state, pages.runs_by(story.state)))
    return shown, web.project(story.state, 0.0)["asks"][ask]["status"]


def test_his_ask_with_an_open_decision_under_it_waits_on_him() -> None:
    story = Story()
    story("owner.said", "web/1", text="Roll back the deploy?")
    ask = f"ask-{story.state.seq}"
    story("judge.answered", ask, question="route", lane=MAIN, channel=None)
    turn = story.state[MAIN].run
    story("decide", ask, doc=QUESTION)
    decision = f"dec-{story.state.seq}"
    story("run.ended", turn, outcome="ok")

    assert story.state[ask].wait == until(decision)
    assert statuses(story, ask) == (("waiting on you", None), "waiting on you")


def test_child_created_after_lane_turn_ends_drives_ask_status_even_when_wait_is_owner() -> None:
    def ended_lane_ask() -> tuple[Story, str]:
        story = Story()
        story("lane.asked", "lane-a", text="Check the release")
        ask = f"ask-{story.state.seq}"
        story("run.ended", story.state["lane-a"].run, outcome="ok")
        assert story.state[ask].wait == OWNER
        return story, ask

    story, ask = ended_lane_ask()
    story("task", ask, brief="Verify release artifacts")
    assert story.state[ask].wait == OWNER
    assert statuses(story, ask) == (("working", None), "working")
    assert [r["status"] for r in run.projection(story.state, "lane-a")["open"] if r["id"] == ask] == ["working"]

    story, ask = ended_lane_ask()
    story("task", ask, brief="Check back later", at=60.0)
    timer = f"task-{story.state.seq}"
    expected = pages.due_at(story.state, story.state[timer])
    assert expected is not None and story.state[ask].wait == OWNER
    assert statuses(story, ask) == ((expected, None), expected)
    assert [r["status"] for r in run.projection(story.state, "lane-a")["open"] if r["id"] == ask] == [expected]

    story, ask = ended_lane_ask()
    story("decide", ask, doc=QUESTION)
    assert story.state[ask].wait == OWNER
    assert statuses(story, ask) == (("waiting on you", None), "waiting on you")
    assert len(web.project(story.state, 0.0)["queue"]) == 1

    story, ask = ended_lane_ask()
    change = Change(
        id="o/r#9",
        wait=Wait(deadline=100.0),
        repo="o/r",
        number=9,
        ask=ask,
        lane="lane-a",
        head=H1,
        active=1.0,
        title="Ship fix",
        status="open",
        approval="o/r#9@app",
    )
    approval = Approval(id="o/r#9@app", wait=OWNER, ask=ask, lane="lane-a", doc=QUESTION, change="o/r#9")
    story.state = story.state.put(change, approval)
    assert story.state[ask].wait == OWNER
    assert statuses(story, ask) == (("waiting on you", None), "waiting on you")


def test_empty_turn_is_idle_not_done_or_waiting_on_him() -> None:
    story = Story()
    story("lane.asked", "lane-a", text="Find the working directory of the 11:55 push")
    ask = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    assert story.state[ask].wait == OWNER
    assert statuses(story, ask) == (("idle", None), "idle")
    sums = pages.ask_summaries(story.state, pages.runs_by(story.state))
    assert pages.derived(story.state, story.state["lane-a"], sums) == [
        {"kind": "status", "state": "waiting", "text": "Idle"}
    ]
    assert [r["status"] for r in run.projection(story.state, "lane-a")["open"] if r["id"] == ask] == ["idle"]
    story("lane.asked", "lane-a", text="Follow-up work")
    follow_up = f"ask-{story.state.seq}"
    assert story.state["lane-a"].run is not None
    assert statuses(story, ask) == (("idle", None), "idle")
    assert statuses(story, follow_up) == (("working", None), "working")
    assert {r["id"]: r["status"] for r in run.projection(story.state, "lane-a")["open"]} == {
        ask: "idle",
        follow_up: "working",
    }
    by = pages.runs_by(story.state)
    sums = pages.ask_summaries(story.state, by)
    block = pages.derived(story.state, story.state["lane-a"], sums)[0]
    derived_rows = pages.rows(story.state, block, 0.0, by, sums, {})["items"]
    assert {i["id"]: i["status"] for i in derived_rows} == {ask: "idle", follow_up: "working"}
    assert active_queue_asks({"follow_up": web.project(story.state, 0.0)}) == {"follow_up": [follow_up]}


def test_failed_task_leaves_ask_idle_or_unanswered_never_done_or_waiting_on_him() -> None:
    story = Story()
    story("lane.asked", "lane-a", text="Run diagnostics")
    ask = f"ask-{story.state.seq}"
    turn = story.state["lane-a"].run
    story("task", ask, brief="Inspect logs")
    worker = f"run-{story.state.seq}"
    story("run.ended", turn, outcome="ok")
    story("run.ended", worker, outcome="failed", result="Boom")
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    assert story.state[ask].wait == OWNER
    assert statuses(story, ask) == (("idle", None), "idle")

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

    assert owner_story.state[owner_ask_id].wait == OWNER
    assert statuses(owner_story, owner_ask_id) == (("unanswered", None), "unanswered")


def test_his_own_unanswered_message_reads_unanswered_not_waiting_on_him() -> None:
    story = Story()
    story("owner.said", "web/1", text="Why did the deploy fail?")
    ask = f"ask-{story.state.seq}"
    story("judge.answered", ask, question="route", lane=MAIN, channel=None)
    story("run.ended", story.state[MAIN].run, outcome="ok")
    story("run.ended", story.state[MAIN].run, outcome="ok")

    assert story.state[ask].wait == OWNER
    assert statuses(story, ask) == (("unanswered", None), "unanswered")
    assert web.project(story.state, 0.0)["queue"] == []
    assert [r["status"] for r in run.projection(story.state, MAIN)["open"] if r["id"] == ask] == ["unanswered"]

    spoken(story, ask, "Looking into the deploy logs now.", done=False)
    assert statuses(story, ask) == (("idle", None), "idle")


def test_six_idle_lane_asks_read_idle_across_every_surface_while_live_timer_stays_in_progress() -> None:
    defects = [
        Defect(id=f"defect-{i}.0", wait=None, signatures=(f"sig.{i}",), tasked=2, ask=f"ask-{i}.defect-{i}.0")
        for i in range(1, 6)
    ]
    six_asks = [
        *(Ask(id=d.ask, wait=OWNER, words=f"Fix {d.signatures[0]}", source=d.id, lane=META) for d in defects),
        Ask(id="ask-6", wait=OWNER, words="Check open gaps", source="ask-6", lane=META),
    ]
    timer_ask = Ask(id="ask-7", wait=until("task-7"), words="Check weekly runs", source="ask-7", lane="lane-cost")
    timer = Task(id="task-7", wait=Wait(deadline=1000.0), ask="ask-7", lane="lane-cost", brief="Check Monday runs")
    state = State().put(
        Lane(id=META, wait=OWNER, channel="web/lane-meta"),
        Lane(id="lane-cost", wait=OWNER, channel="web/lane-cost"),
        pages.Page(id=f"page-{META}", wait=None, about=META, lane=META, title="System improvements", at=0.0),
        *defects,
        *six_asks,
        timer_ask,
        timer,
    )
    view, by = web.project(state, 0.0), pages.runs_by(state)
    sums = pages.ask_summaries(state, by)
    six_ids = [a.id for a in six_asks]
    assert [pages.ask_status(state[id], sums) for id in six_ids] == [("idle", None)] * 6
    assert [view["asks"][id]["status"] for id in six_ids] == ["idle"] * 6
    assert view["queue"] == []
    assert view["asks"]["ask-7"]["status"] == pages.due_at(state, timer)
    derived_rows = pages.rows(state, pages.derived(state, state[META], sums)[0], 0.0, by, sums, {})["items"]
    assert [(i["id"], i["status"]) for i in derived_rows] == [(id, "idle") for id in six_ids]
    assert "owner" not in spend.live(state, 0.0)
    assert [(r["id"], r["status"]) for r in run.projection(state, META)["open"]] == [(id, "idle") for id in six_ids]

    woken_run = Run(id="run-99", wait=Wait(deadline=60.0), role="owner", about=META, lane=META)
    woken = state.put(
        Lane(id=META, wait=until("run-99"), channel="web/lane-meta", run="run-99"),
        woken_run,
        *(Ask(id=a.id, wait=until("run-99"), words=a.words, source=a.source, lane=META) for a in six_asks),
    )
    woken_view = web.project(woken, 0.0)
    assert [woken_view["asks"][id]["status"] for id in six_ids] == ["idle"] * 6
    assert [woken_view["asks"][id]["on"] for id in six_ids] == [[]] * 6
    assert [(r["id"], r["status"]) for r in run.projection(woken, META)["open"]] == [(id, "idle") for id in six_ids]
    w_by = pages.runs_by(woken)
    w_sums = pages.ask_summaries(woken, w_by)
    woken_rows = pages.rows(woken, pages.derived(woken, woken[META], w_sums)[0], 0.0, w_by, w_sums, {})["items"]
    assert [(i["id"], i["status"]) for i in woken_rows] == [(id, "idle") for id in six_ids]

    assigned_run = Run(
        id="run-99", wait=Wait(deadline=60.0), role="owner", about=META, lane=META, asks=frozenset({six_ids[0]})
    )
    assigned = woken.put(assigned_run)
    assigned_view = web.project(assigned, 0.0)
    expected = [(six_ids[0], "working"), *((id, "idle") for id in six_ids[1:])]
    assert [(id, assigned_view["asks"][id]["status"]) for id in six_ids] == expected
    assert [assigned_view["asks"][id]["on"] for id in six_ids] == [["run-99"], [], [], [], [], []]
    assert [(r["id"], r["status"]) for r in run.projection(assigned, META)["open"]] == expected
    a_by = pages.runs_by(assigned)
    a_sums = pages.ask_summaries(assigned, a_by)
    block = pages.derived(assigned, assigned[META], a_sums)[0]
    assigned_rows = pages.rows(assigned, block, 0.0, a_by, a_sums, {})["items"]
    assert [(i["id"], i["status"]) for i in assigned_rows] == expected
    assert active_queue_asks({"idle": view, "woken": woken_view, "assigned": assigned_view}) == {
        "idle": ["ask-7"],
        "woken": ["ask-7"],
        "assigned": [six_ids[0], "ask-7"],
    }


def test_rendering_many_idle_or_unanswered_asks_scales_linearly(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"waiting": 0, "told": 0}
    real_waiting, real_told = reduce.waiting, reduce.told

    def counted_waiting(state: State, ask: Ask) -> set[str]:
        calls["waiting"] += 1
        return real_waiting(state, ask)

    def counted_told(state: State, ask: Ask) -> list[Post]:
        calls["told"] += 1
        return real_told(state, ask)

    monkeypatch.setattr(reduce, "waiting", counted_waiting)
    monkeypatch.setattr(reduce, "told", counted_told)

    class CountedSubjects(Mapping[str, Subject]):
        def __init__(self, data: Mapping[str, Subject]) -> None:
            self._data = data
            self.steps = 0

        def __getitem__(self, key: str) -> Subject:
            return self._data[key]

        def __contains__(self, key: object) -> bool:
            return key in self._data

        def __len__(self) -> int:
            return len(self._data)

        def __iter__(self) -> Iterator[str]:
            for key in self._data:
                self.steps += 1
                yield key

    def measure(n: int) -> tuple[int, int, int, int]:
        subjects: list[Subject] = [
            Lane(id=MAIN, wait=OWNER, channel="web/lane-main"),
            Lane(id=META, wait=OWNER, channel="web/lane-meta"),
            pages.Page(id=f"page-{MAIN}", wait=None, about=MAIN, lane=MAIN, title="Your asks", at=0.0),
            pages.Page(id=f"page-{META}", wait=None, about=META, lane=META, title="System improvements", at=0.0),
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
        base = State().put(*subjects)
        counted = CountedSubjects(base.subjects)
        state = State(subjects=counted, seq=base.seq, defects=base.defects)
        calls.update(waiting=0, told=0)
        view = web.project(state, 0.0)
        assert calls == {"waiting": 0, "told": 0}
        assert view["asks"]["ask-1"]["status"] == "idle"
        assert view["asks"]["ask-2"]["status"] == "unanswered"
        assert view["asks"]["ask-3"]["status"] == "idle"
        web_steps = counted.steps
        counted.steps = 0
        proj = run.projection(state, META)
        assert len(proj["open"]) == n and all(r["status"] == "idle" for r in proj["open"])
        assert calls == {"waiting": 0, "told": 0}
        proj_steps = counted.steps
        counted.steps = 0
        by = pages.runs_by(state)
        sums = pages.ask_summaries(state, by)
        block = pages.derived(state, state[META], sums)[0]
        rows = pages.rows(state, block, 0.0, by, sums, pages.produced(state))["items"]
        assert len(rows) == n and all(r["status"] == "idle" for r in rows)
        assert calls == {"waiting": 0, "told": 0}
        return len(state.subjects), web_steps, proj_steps, counted.steps

    n2, web_2, proj_2, rows_2 = measure(2)
    n200, web_200, proj_200, rows_200 = measure(200)
    assert web_200 / n200 <= web_2 / n2 + 1
    assert proj_200 / n200 <= proj_2 / n2 + 1
    assert rows_200 / n200 <= rows_2 / n2 + 1


def test_open_record_with_owner_wait_does_not_wait_on_him_and_idle_child_ask_is_not_working() -> None:
    rec_open = Record(id="proj/D1", wait=OWNER, kind="deviation", path="d1.md", title="Drift", status="open")
    rec_done = Record(id="proj/D2", wait=OWNER, kind="deviation", path="d2.md", title="Ruled", status="ruled")
    parent = Ask(id="ask-1", wait=until("ask-2"), words="Parent ask", source="ask-1", lane="lane-a")
    child = Ask(id="ask-2", wait=OWNER, words="Child ask", source="ask-2", lane="lane-b", parent="ask-1")
    state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        rec_open,
        rec_done,
        parent,
        child,
    )
    by = pages.runs_by(state)
    sums = pages.ask_summaries(state, by)
    assert pages.shown(state, "proj/D1", by, sums)["status"] == "working"
    assert pages.shown(state, "proj/D2", by, sums)["status"] == "done"
    assert pages.ask_status(child, sums) == ("idle", None)
    assert pages.ask_status(parent, sums) == ("idle", None)


def test_an_ask_summary_shows_only_open_tasks_while_keeping_done_tasks_for_full_view() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add README examples")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    story("task", "ask-1", brief="Add README examples", role="builder")
    done_task, done_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.ended", done_run, outcome="ok", result="Done.")
    story("task", "ask-1", brief="Check whether the README examples pull request (#4) has merged", at=120.0)
    open_task = f"task-{story.state.seq}"

    view = web.project(story.state, 0.0)
    assert view["asks"]["ask-1"]["tasks"] == [done_task, open_task]
    assert (view["tasks"][done_task]["open"], view["tasks"][done_task]["status"]) == (False, "done")
    assert view["tasks"][open_task]["open"] is True
    site = (web.SITE / "app.js").read_text()
    summary = site.split("function askSummaryHTML", 1)[1].split("\nfunction ", 1)[0]
    assert ".filter((t) => t && t.open)" in summary
    full_view = site.split("if (item.kind === 'Ask')", 1)[1].split("if (item.kind === 'Task')", 1)[0]
    assert "data.tasks.map((id) => taskOf(id)).filter(Boolean)" in full_view


def test_a_fresh_rote_run_shows_no_short_profile_name_on_the_agents_page() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add titlecase to textkit")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    story("task", "ask-1", brief="Add titlecase", role="rote")
    story("run.started", "run-3", host="sprite-1", stream="/s/3.jsonl", pid=1)
    story("run.alive", "run-3", offset=1, progress="starting")
    view = web.project(story.state, 0.0)
    rote = next(r for r in view["runs"] if r["id"] == "run-3")
    assert rote["model"] is None
    assert "sonnet" not in view["cost"]["by"]["model"] and "unknown" not in view["cost"]["by"]["model"]
    story("run.alive", "run-3", offset=2, progress="Editing", dollars=0.04, tokens={"claude-sonnet-5-5/input": 800})
    view = web.project(story.state, 0.0)
    rote = next(r for r in view["runs"] if r["id"] == "run-3")
    assert rote["model"] == "claude-sonnet-5-5"
    assert "sonnet" not in view["cost"]["by"]["model"]


def test_run_rows_carry_result_timestamps_and_produced_records() -> None:
    story = Story()
    story("lane.configured", "lane-store", model="opus", context="o/docs:context/store-v2", channel="C1")
    story("context.indexed", "o/docs", commit="sha0", base="context/store-v2", project="store-v2", records=[])
    story("lane.asked", "lane-store", text="Research lexer")
    story("task", "ask-3", brief="Research lexer", role="research")
    story("context.put", "lane-store", run="run-4", name="chunk.md", text="---\nkind: chunk\n---\n# Lexer\n")
    story(
        "context.indexed",
        "o/docs",
        commit="sha1",
        records=[
            {
                "id": "store-v2/CH01",
                "project": "store-v2",
                "kind": "chunk",
                "path": "context/store-v2/plans/CH01-lexer.md",
                "title": "Lexer",
                "status": "open",
                "cites": [],
                "lane": "lane-store",
            }
        ],
    )
    story("run.ended", "run-4", outcome="ok", result="Filed CH01.")
    view = web.project(story.state, 10.0)
    row = next(r for r in view["runs"] if r["id"] == "run-4")
    assert "result" not in row and web.item_row(story.state, "run-4", 10.0)["result"] == "Filed CH01."
    assert row["started"] is not None and row["finished"] is not None
    assert row["has_steps"] is False
    assert row["produced"] == [
        {
            "kind": "chunk",
            "path": "context/store-v2/plans/CH01-lexer.md",
            "title": "Lexer",
            "href": "#/item/store-v2/CH01",
            "url": "https://github.com/o/docs/blob/sha1/context/store-v2/plans/CH01-lexer.md",
        }
    ]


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
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "check files"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("run.started", "run-2", {"host": "local", "stream": str(stream), "pid": 1})
    channel = web.Web(daemon)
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
        assert (await get("/api/run/run-2/steps", None))[0] == b"HTTP/1.1 403 Forbidden"
        assert (await get("/api/run/run-2/steps", "wrong"))[0] == b"HTTP/1.1 403 Forbidden"
        assert (await get("/api/run/run-999/steps", channel.token))[0] == b"HTTP/1.1 404 Not Found"
        status, body = await get("/api/run/run-2/steps?after=0", channel.token)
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
        for task in daemon.running:
            task.cancel()


@pytest.mark.anyio
async def test_act_refuses_every_write_action_from_a_custom_frame(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    for action in ("answer:dec-1", "key:dec-1", "undo:dec-1", "ask:q1", "review:o/r#1", "stop:task-1"):
        status, reply = await channel.act({"action": action, "value": "Merge", "fromCustom": True}, allowed=True)
        assert status == 403
        assert json.loads(reply.partition(b"\r\n\r\n")[2])["error"] == web.CUSTOM
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    here = f"http://127.0.0.1:{port}"
    try:
        for action in ("answer:dec-1", "key:dec-1", "undo:dec-1", "ask:q1", "review:o/r#1", "stop:task-1"):
            payload = {"action": action, "value": "Merge", "fromCustom": True}
            assert await posted(port, here, channel.token, payload) == b"HTTP/1.1 403 Forbidden"
        assert daemon.state.seq == 0
        assert await posted(port, here, channel.token, {"action": "ask:q1", "value": "hi"}) == b"HTTP/1.1 200 OK"
        assert daemon.state.seq >= 1
    finally:
        server.close()
        for task in daemon.running:
            task.cancel()

    app_js = (web.SITE / "app.js").read_text()
    assert "fromCustom: true" in app_js
    assert "pendingCustomHash" in app_js and "if (routeFromCustom ||" in app_js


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
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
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

    # While probe is still in flight, the new report must not borrow the old closed PR's title or ask.
    pending_opened = [m for m in channel.page()["history"] if m["kind"] == "change.reported"]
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

    hist = channel.page()["history"]
    opened = [m for m in hist if m["kind"] == "change.reported"]
    merged = [m for m in hist if m["kind"] == "merged"]
    assert [(m["subject"], m["ask"], m["text"]) for m in opened] == [
        (PR, "ask-1", "old PR"),
        (new.id, new_ask, "new PR"),
    ]
    assert [(m["subject"], m["ask"], m["text"]) for m in merged] == [
        (PR, "ask-1", "old PR"),
        (new.id, new_ask, "new PR"),
    ]
    for task in daemon.running:
        task.cancel()


@pytest.mark.anyio
async def test_history_rereport_of_known_pr_with_unmatched_head_keeps_title(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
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
    opened = [m for m in channel.page()["history"] if m["kind"] == "change.reported"]
    assert [(m["ask"], m["text"]) for m in opened] == [("ask-1", pr_title)] * 4
    for task in daemon.running:
        task.cancel()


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


def test_ask_his_distinguishes_owner_messages_from_lane_child_and_defect_briefs() -> None:
    from cc_unichat.meta import Defect
    from cc_unichat.model import OWNER

    story = Story()
    story("owner.said", "C1/1.0", text="ship the fix", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("owner.said", "web/2", text="check status", about="ask-1")
    web_ask = f"ask-{story.state.seq}"
    story("lane.asked", "lane-a", text="Owner's words: forwarded brief")
    lane_ask = f"ask-{story.state.seq}"
    story("lane.asked", "lane-a", text="child follow-up", parent="ask-1")
    child_ask = f"ask-{story.state.seq}"
    state = story.state.put(
        Defect(id="defect-1", wait=None, signatures=("ask.stalled",)),
        Ask(id="ask-99.defect-1", wait=OWNER, words="The defect happened", source="defect-1", lane=META),
    )
    asks = web.project(state, 0.0)["asks"]
    assert asks["ask-1"]["his"] is True
    assert asks[web_ask]["his"] is True
    assert asks[lane_ask]["his"] is False
    assert asks[child_ask]["his"] is False
    assert asks["ask-99.defect-1"]["his"] is False


@pytest.mark.anyio
async def test_stopped_runs_are_neutral_history_dedupes_double_end_and_skips_coordinator(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    daemon.submit("owner.said", "web/1", {"text": "Check GHA runner cost"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("run.ended", "run-2", {"outcome": "ok", "result": "Handled."})
    daemon.submit("task", "ask-1", {"brief": "Measure GHA runner cost on main", "role": "builder"})
    run_id = f"run-{daemon.state.seq}"
    task_id = f"task-{daemon.state.seq}"
    daemon.submit("task.stopped", task_id, {"why": "Already merged"})
    daemon.submit("run.ended", run_id, {"outcome": "stopped", "result": "stopped: Already merged"})
    daemon.submit("run.ended", run_id, {"outcome": "lost", "result": "stopped: process exited"})

    view = web.project(daemon.state, 0.0)
    stopped_run = next(r for r in view["runs"] if r["id"] == run_id)
    assert (stopped_run["status"], stopped_run["reason"]) == ("stopped", "Already merged")
    assert (view["tasks"][task_id]["status"], view["tasks"][task_id]["reason"]) == ("stopped", "Already merged")

    hist = channel.page()["history"]
    assert not any(m["subject"] == "run-2" for m in hist)
    ends = [m for m in hist if m["subject"] == run_id]
    assert len(ends) == 1
    assert (ends[0]["label"], ends[0]["status"], ends[0]["text"], ends[0]["reason"]) == (
        "Builder stopped",
        "stopped",
        "Measure GHA runner cost on main",
        "Already merged",
    )
    for task in daemon.running:
        task.cancel()


async def serve_get(daemon: Daemon) -> tuple[web.Web, asyncio.Server, Callable[..., Awaitable[tuple[bytes, bytes]]]]:
    channel = web.Web(daemon)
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

    return channel, server, get


@pytest.mark.anyio
async def test_closed_run_api_serves_run_row_with_task_title_and_brief_on_demand(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Ship old fix"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    owner_run = daemon.state[MAIN].run
    brief = "Fix parser timeout\nInspect the slow query path and add a regression test."
    daemon.submit("task", "ask-1", {"brief": brief, "role": "builder"})
    old_run = f"run-{daemon.state.seq}"
    daemon.submit("run.started", old_run, {"host": "local", "stream": str(tmp_path / "old.jsonl"), "pid": 1})
    daemon.submit("run.ended", old_run, {"outcome": "ok", "result": "Fixed the timeout.", "dollars": 0.42})
    daemon.submit("say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "All fixed."}]}, "done": True})
    post_id = f"post-{daemon.state.seq}"
    daemon.submit("post.published", post_id, {"ref": "web/post-old"})
    daemon.submit("run.ended", owner_run, {"outcome": "ok", "result": "Done."})
    for i in range(22):
        daemon.submit("owner.said", f"web/later-{i}", {"text": f"Later ask {i}"})
        ask_id = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", ask_id, {"question": "route", "lane": MAIN, "channel": None})
        daemon.submit("run.ended", daemon.state[MAIN].run, {"outcome": "ok", "result": "Done."})

    assert not any(r["id"] == old_run for r in web.project(daemon.state, 0.0)["runs"])

    channel, server, get = await serve_get(daemon)

    try:
        assert (await get(f"/api/item/{old_run}", None))[0] == b"HTTP/1.1 403 Forbidden"
        assert (await get(f"/api/item/{old_run}", "wrong"))[0] == b"HTTP/1.1 403 Forbidden"
        assert (await get(f"/api/item/{MAIN}", channel.token))[0] == b"HTTP/1.1 404 Not Found"
        assert (await get("/api/item/run-99999", channel.token))[0] == b"HTTP/1.1 404 Not Found"

        status, body = await get(f"/api/item/{old_run}", channel.token)
        assert status == b"HTTP/1.1 200 OK"
        row = json.loads(body)
        assert (row["kind"], row["id"], row["status"], row["outcome"]) == ("run", old_run, "done", "ok")
        assert (row["result"], row["for_title"]) == ("Fixed the timeout.", "Ship old fix")
        assert (row["task_title"], row["task_brief"]) == ("Fix parser timeout", brief)
        assert (row["ask"], row["lane"], row["has_steps"]) == ("ask-1", MAIN, True)

        owner_status, owner_body = await get(f"/api/item/{owner_run}", channel.token)
        assert owner_status == b"HTTP/1.1 200 OK"
        owner_row = json.loads(owner_body)
        assert owner_row["kind"] == "run" and "task_title" not in owner_row and "task_brief" not in owner_row

        ask_status, ask_body = await get("/api/item/ask-1", channel.token)
        assert ask_status == b"HTTP/1.1 200 OK"
        ask_row = json.loads(ask_body)
        assert (ask_row["kind"], ask_row["id"], ask_row["open"], ask_row["words"]) == (
            "ask",
            "ask-1",
            False,
            "Ship old fix",
        )

        page_status, page_body = await get(f"/api/item/{pages.COST}", channel.token)
        assert page_status == b"HTTP/1.1 200 OK"
        assert json.loads(page_body)["kind"] == "page"

        daemon.ready = False
        assert (await get(f"/api/item/{old_run}", channel.token))[0] == b"HTTP/1.1 503 Service Unavailable"
    finally:
        server.close()
        for task in daemon.running:
            task.cancel()


def test_parent_with_only_child_decision_waits_on_owner_and_stays_out_of_in_progress() -> None:
    state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        pages.Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Rollout", at=0.0),
        Ask(id="ask-1", wait=until("ask-2"), words="Ship the rollout", source="web/1", lane="lane-a"),
        Ask(id="ask-2", wait=until("dec-9"), words="Confirm cutover", source="ask-2", lane="lane-b", parent="ask-1"),
        Decision(id="dec-9", wait=OWNER, ask="ask-2", lane="lane-b", doc=QUESTION, title="Roll back?"),
    )
    sums = pages.ask_summaries(state, pages.runs_by(state))
    view = web.project(state, 0.0)
    assert pages.ask_status(state["ask-1"], sums) == ("waiting on you", None)
    assert view["asks"]["ask-1"]["status"] == "waiting on you"
    assert view["asks"]["ask-1"]["has_work"] is False
    assert view["asks"]["ask-1"]["decisions"] == ["dec-9"]
    assert view["asks"]["ask-1"]["on"] == ["ask-2", "dec-9"]
    assert active_queue_asks({"parent_dec": view}) == {"parent_dec": []}
    assert [(r["id"], r["status"]) for r in run.projection(state, "lane-a")["open"]] == [("ask-1", "waiting on you")]
    lane_page = pages.view(state, "page-lane-a", 0.0)
    waits = next(b for b in lane_page["blocks"] if b["kind"] == "waits")
    assert [d["id"] for d in lane_page["rows"][waits["id"]]["decisions"]] == ["dec-9"]

    pr_state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        Ask(id="ask-1", wait=until("ask-2"), words="Ship the PR", source="web/1", lane="lane-a"),
        Ask(id="ask-2", wait=until("chg-9"), words="Open the PR", source="ask-2", lane="lane-b", parent="ask-1"),
        Change(
            id="chg-9",
            wait=until("dec-10"),
            ask="ask-2",
            lane="lane-b",
            repo="o/r",
            number=9,
            title="Cut over traffic",
            head="abc",
            active=1.0,
            ready=True,
            approval="dec-10",
        ),
        Approval(id="dec-10", wait=OWNER, ask="ask-2", lane="lane-b", change="chg-9", doc=QUESTION),
    )
    pr_view = web.project(pr_state, 0.0)
    assert pr_view["asks"]["ask-1"]["status"] == "waiting on you"
    assert pr_view["asks"]["ask-1"]["has_work"] is False
    assert pr_view["asks"]["ask-1"]["changes"] == ["chg-9"]
    assert pr_view["asks"]["ask-1"]["on"] == ["ask-2", "chg-9"]
    assert active_queue_asks({"parent_pr": pr_view}) == {"parent_pr": []}


def test_parent_with_decision_and_child_running_work_stays_in_in_progress() -> None:
    state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        Ask(id="ask-1", wait=until("dec-3", "ask-2"), words="Ship v2", source="web/1", lane="lane-a"),
        Decision(id="dec-3", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION, title="Roll back?"),
        Ask(id="ask-2", wait=until("task-4"), words="Verify migration", source="ask-2", lane="lane-b", parent="ask-1"),
        Task(id="task-4", wait=until("run-4"), ask="ask-2", lane="lane-b", role="builder", brief="Run suite"),
        Run(
            id="run-4",
            wait=Wait(deadline=60.0),
            role="builder",
            about="task-4",
            lane="lane-b",
            started=10.0,
            progress="Running migration suite",
        ),
    )
    view = web.project(state, 0.0)
    assert view["asks"]["ask-1"]["status"] == "waiting on you"
    assert view["asks"]["ask-1"]["has_work"] is True
    assert view["asks"]["ask-1"]["progress"] == "Running migration suite"
    assert active_queue_asks({"mixed": view}) == {"mixed": ["ask-2", "ask-1"]}

    ended = state.put(
        Task(id="task-4", wait=None, ask="ask-2", lane="lane-b", role="builder", brief="Run suite", outcome="ok"),
        Run(id="run-4", wait=None, role="builder", about="task-4", lane="lane-b", outcome="ok", finished=20.0),
        Ask(id="ask-2", wait=OWNER, words="Verify migration", source="ask-2", lane="lane-b", parent="ask-1"),
    )
    ended_view = web.project(ended, 0.0)
    assert ended_view["asks"]["ask-1"]["status"] == "waiting on you"
    assert ended_view["asks"]["ask-1"]["has_work"] is False
    assert active_queue_asks({"ended": ended_view}) == {"ended": []}


def test_unanswered_owner_ask_with_idle_child_reads_unanswered() -> None:
    state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        Ask(id="ask-1", wait=until("ask-2"), words="Did the deploy land?", source="web/1", lane="lane-a"),
        Ask(id="ask-2", wait=OWNER, words="Check deploy", source="ask-2", lane="lane-b", parent="ask-1"),
    )
    sums = pages.ask_summaries(state, pages.runs_by(state))
    view = web.project(state, 0.0)
    assert pages.ask_status(state["ask-1"], sums) == ("unanswered", None)
    assert pages.ask_status(state["ask-2"], sums) == ("idle", None)
    assert view["asks"]["ask-1"]["status"] == "unanswered"
    assert view["asks"]["ask-1"]["has_work"] is False
    assert view["asks"]["ask-1"]["on"] == []
    assert active_queue_asks({"unanswered": view}) == {"unanswered": []}
    assert [(r["id"], r["status"]) for r in run.projection(state, "lane-a")["open"]] == [("ask-1", "unanswered")]

    heard = state.put(
        Post(
            id="post-5",
            wait=None,
            about="ask-2",
            channel="C2",
            doc={"blocks": [{"kind": "text", "text": "Checking now."}]},
            at=1.0,
            ref="C2/1.0",
        )
    )
    assert web.project(heard, 0.0)["asks"]["ask-1"]["status"] == "idle"


def test_idle_ask_on_shared_lane_hides_other_asks_turn_and_labels_follow_served_asks() -> None:
    state = State().put(
        Lane(id="lane-a", wait=until("run-9"), channel="C1", run="run-9"),
        Ask(id="ask-1", wait=until("run-9"), words="Idle backlog item", source="ask-1", lane="lane-a"),
        Ask(id="ask-2", wait=until("run-9"), words="Fix webhook retry", source="web/2", lane="lane-a"),
        Run(
            id="run-9",
            wait=Wait(deadline=60.0),
            role="owner",
            about="lane-a",
            lane="lane-a",
            asks=frozenset({"ask-2"}),
            started=5.0,
            progress="Inspecting retry logs",
        ),
    )
    view = web.project(state, 0.0)
    assert view["asks"]["ask-1"]["status"] == "idle"
    assert view["asks"]["ask-1"]["has_work"] is False
    assert view["asks"]["ask-1"]["on"] == []
    assert view["asks"]["ask-2"]["status"] == "working"
    assert view["asks"]["ask-2"]["has_work"] is True
    assert view["asks"]["ask-2"]["on"] == ["run-9"]
    assert view["asks"]["ask-2"]["progress"] == "Inspecting retry logs"
    turn = next(r for r in view["runs"] if r["id"] == "run-9")
    assert (turn["ask"], turn["for_title"]) == ("ask-2", "Fix webhook retry")

    lane_only = State().put(
        Lane(id="lane-a", wait=until("run-9"), channel="C1", run="run-9"),
        Ask(id="ask-1", wait=until("run-9"), words="Idle backlog item", source="ask-1", lane="lane-a"),
        Run(id="run-9", wait=Wait(deadline=60.0), role="owner", about="lane-a", lane="lane-a", started=5.0),
    )
    lane_view = web.project(lane_only, 0.0)
    assert lane_view["asks"]["ask-1"]["status"] == "idle"
    assert lane_view["asks"]["ask-1"]["on"] == []
    lane_turn = next(r for r in lane_view["runs"] if r["id"] == "run-9")
    assert (lane_turn["ask"], lane_turn["for_title"]) == (None, "Idle backlog item")


def test_rendering_a_deep_chain_of_asks_scales_linearly() -> None:
    class CountedSubjects(Mapping[str, Subject]):
        def __init__(self, data: Mapping[str, Subject]) -> None:
            self._data = data
            self.steps = 0

        def __getitem__(self, key: str) -> Subject:
            self.steps += 1
            return self._data[key]

        def __contains__(self, key: object) -> bool:
            return key in self._data

        def __len__(self) -> int:
            return len(self._data)

        def __iter__(self) -> Iterator[str]:
            for key in self._data:
                self.steps += 1
                yield key

    def measure(n: int) -> tuple[int, int, int, int, int]:
        subjects: list[Subject] = [
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Lane(id="lane-b", wait=OWNER, channel="C2"),
            pages.Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Chain", at=0.0),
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
                Run(
                    id="run-900",
                    wait=Wait(deadline=60.0),
                    role="builder",
                    about="task-900",
                    lane="lane-b",
                    started=10.0,
                    progress="Leaf step",
                ),
            )
        )
        base = State().put(*subjects)
        counted = CountedSubjects(base.subjects)
        state = State(subjects=counted, seq=base.seq, defects=base.defects)
        by = pages.runs_by(state)
        counted.steps = 0
        sums = pages.ask_summaries(state, by)
        assert sums["ask-1"].status == "waiting on you" and sums["ask-1"].has_work is True
        assert sums["ask-1"].progress == "Leaf step"
        sum_steps = counted.steps
        counted.steps = 0
        view = web.project(state, 0.0)
        assert view["asks"]["ask-1"]["status"] == "waiting on you" and view["asks"]["ask-1"]["has_work"] is True
        assert view["asks"]["ask-1"]["decisions"] == ["dec-900"]
        web_steps = counted.steps
        counted.steps = 0
        proj = run.projection(state, "lane-a")
        assert [(r["id"], r["status"]) for r in proj["open"]] == [("ask-1", "waiting on you")]
        proj_steps = counted.steps
        counted.steps = 0
        live = next(b for b in pages.derived(state, state["lane-b"], sums) if b["kind"] == "live")
        rows = pages.rows(state, live, 0.0, by, sums, pages.produced(state))["items"]
        assert len(rows) == n - 1
        return n, sum_steps, web_steps, proj_steps, counted.steps

    n3, sum_3, web_3, proj_3, rows_3 = measure(3)
    n200, sum_200, web_200, proj_200, rows_200 = measure(200)
    assert sum_200 / n200 <= sum_3 / n3 + 2
    assert web_200 / n200 <= web_3 / n3 + 2
    assert proj_200 / n200 <= proj_3 / n3 + 2
    assert rows_200 / n200 <= rows_3 / n3 + 2


def test_full_render_computes_ask_summaries_and_live_by_once(monkeypatch: pytest.MonkeyPatch) -> None:
    dec_doc = {"title": "Ship it?", "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}
    subjects: list[Subject] = [
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-b", wait=OWNER, channel="C2"),
        pages.Page(id="page-lane-a", wait=None, about="lane-a", lane="lane-a", title="Lane A", at=1.0),
        pages.Page(id="page-lane-b", wait=None, about="lane-b", lane="lane-b", title="Lane B", at=1.0),
    ]
    for i in range(1, 21):
        lid = "lane-a" if i <= 10 else "lane-b"
        aid, tid, did = f"ask-{i}", f"task-{i}", f"dec-{i}"
        subjects.extend(
            (
                Ask(id=aid, wait=until(tid, did), words=f"Ask {i}", source=f"web/{i}", lane=lid),
                Task(id=tid, wait=OWNER, ask=aid, lane=lid, role="builder", brief=f"Task {i}"),
                Decision(id=did, wait=OWNER, ask=aid, lane=lid, doc=dec_doc, title=f"Dec {i}"),
                pages.Page(id=f"page-{did}", wait=None, about=did, lane=lid, title=f"Dec {i}", at=float(i)),
                pages.Page(
                    id=f"page-tasks-{i}",
                    wait=None,
                    about=aid,
                    lane=lid,
                    title=f"Tasks {i}",
                    at=float(i),
                    blocks=({"kind": "tasks", "items": [tid]},),
                ),
            )
        )
    state = State().put(*subjects)
    counts = {"ask_summaries": 0, "live_by": 0}
    orig_summaries, orig_live = pages.ask_summaries, pages.live_by

    def counted_summaries(*a: object, **k: object) -> object:
        counts["ask_summaries"] += 1
        return orig_summaries(*a, **k)

    def counted_live(*a: object, **k: object) -> object:
        counts["live_by"] += 1
        return orig_live(*a, **k)

    monkeypatch.setattr(pages, "ask_summaries", counted_summaries)
    monkeypatch.setattr(run, "ask_summaries", counted_summaries)
    monkeypatch.setattr(pages, "live_by", counted_live)

    view = web.project(state, 0.0)
    assert len(view["asks"]) == 20 and len(view["pages"]) == 43
    assert counts == {"ask_summaries": 1, "live_by": 1}

    counts.update(ask_summaries=0, live_by=0)
    lane_page = pages.view(state, "page-lane-a", 0.0)
    assert any(i["status"] == "waiting on you" for r in lane_page["rows"].values() for i in r.get("items", ()))
    assert counts == {"ask_summaries": 1, "live_by": 1}

    counts.update(ask_summaries=0, live_by=0)
    assert len(run.projection(state, "lane-a")["open"]) == 20
    assert counts == {"ask_summaries": 1, "live_by": 1}


@pytest.mark.anyio
async def test_closed_change_route_serves_merged_pr_and_pages_project_cited_rulings(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Fix the flake"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", "ask-1", {"brief": "fix flake", "role": "builder"})
    lead = {"why": "Tests flaked", "what": "Wait for flush"}
    daemon.submit("change.reported", PR, {"run": "run-3", "head": H1, "lead": lead})
    daemon.submit(
        "change.read",
        PR,
        {**READ, "asked": H1, "head": H1, "body": "Flushes before asserting.", "state": "merged"},
    )
    assert PR not in web.project(daemon.state, 10.0)["changes"]

    ruling = Ruling(id="ruling-64383", wait=None, words="Keep it under 10k.", scope="line-limit", at=5.0, source="a1bc")
    rec_ruling = Ruling(
        id="ruling-lane-docs/RL006",
        wait=None,
        words="Apply same limit to parser.",
        scope="lane-docs",
        at=6.0,
    )
    rec = Record(
        id="lane-docs/RL006",
        wait=None,
        kind="ruling",
        path="context/lane-docs/RL006.md",
        title="Line limit",
        status="ruled",
        repo="o/docs",
        commit="abc123",
    )
    page = pages.Page(
        id="page-dec-9",
        wait=None,
        about="ask-1",
        lane=MAIN,
        title="Budget choice",
        at=7.0,
        blocks=({"kind": "text", "text": "{ruling-64383|The ceiling} and {lane-docs/RL006|RL006}"},),
    )
    cited_view = web.project(daemon.state.put(ruling, rec_ruling, rec, page), 10.0)
    assert cited_view["citations"]["ruling-64383"] == {
        "id": "ruling-64383",
        "kind": "ruling",
        "words": "Keep it under 10k.",
        "scope": "line-limit",
        "at": 5.0,
        "source": "a1bc",
    }
    assert cited_view["citations"]["lane-docs/RL006"] == {
        "id": "lane-docs/RL006",
        "kind": "ruling",
        "title": "Line limit",
        "words": "Apply same limit to parser.",
        "status": "ruled",
        "path": "context/lane-docs/RL006.md",
        "url": "https://github.com/o/docs/blob/abc123/context/lane-docs/RL006.md",
    }

    channel = web.Web(daemon)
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
        url = f"/api/item/{quote(PR, safe='')}"
        assert (await get(url, None))[0] == b"HTTP/1.1 403 Forbidden"
        assert (await get(url, "wrong"))[0] == b"HTTP/1.1 403 Forbidden"
        assert (await get(f"/api/item/{MAIN}", channel.token))[0] == b"HTTP/1.1 404 Not Found"
        assert (await get("/api/item/o%2Fr%23999", channel.token))[0] == b"HTTP/1.1 404 Not Found"

        status, body = await get(url, channel.token)
        assert status == b"HTTP/1.1 200 OK"
        row = json.loads(body)
        assert (row["kind"], row["id"], row["status"], row["url"], row["ask"]) == (
            "change",
            PR,
            "merged",
            "https://github.com/o/r/pull/7",
            "ask-1",
        )
        assert (row["lead"], row["body"]) == (lead, "Flushes before asserting.")

        daemon.submit("decide", "ask-1", {"doc": QUESTION})
        dec_id = f"dec-{daemon.state.seq}"
        daemon.submit(
            "say",
            "ask-1",
            {"doc": {"title": "Already settled", "blocks": [{"kind": "text", "text": "x"}]}, "withdraws": dec_id},
        )
        dec_status, dec_body = await get(f"/api/item/{dec_id}", channel.token)
        assert dec_status == b"HTTP/1.1 200 OK"
        dec_row = json.loads(dec_body)
        assert (dec_row["kind"], dec_row["id"], dec_row["open"]) == ("decision", dec_id, False)
        assert "Already settled" in dec_row["closed"]

        daemon.submit("run.ended", "run-3", {"outcome": "ok", "result": "Flake fixed."})
        task_status, task_body = await get("/api/item/task-3", channel.token)
        assert task_status == b"HTTP/1.1 200 OK"
        task_row = json.loads(task_body)
        assert (task_row["kind"], task_row["id"], task_row["open"], task_row["status"], task_row["ask"]) == (
            "task",
            "task-3",
            False,
            "done",
            "ask-1",
        )

        daemon.ready = False
        assert (await get(url, channel.token))[0] == b"HTTP/1.1 503 Service Unavailable"
    finally:
        server.close()
        for task in daemon.running:
            task.cancel()


def test_your_words_closed_decisions_rejected_duplicates_and_run_title() -> None:
    story = Story()
    story.at = 1_700_000_000.0
    story("owner.said", "https://acme.slack.com/archives/C1/p1", text="Cut CI cost by 90%", channel="C1")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel="C1")
    story("lane.configured", "lane-ci", channel="C1")
    story("lane.asked", "lane-ci", text='Owner\'s words: "Cut CI cost by 90%"', parent="ask-1")
    child = f"ask-{story.state.seq}"
    story("decide", child, doc=QUESTION)
    first_dec, first_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("effect.failed", "9.0", kind="publish", error="SlackRefused('bad')", refused={"post": first_post})
    assert story.state[first_dec].open and pages.rejected(story.state, story.state[first_dec])
    story("decide", child, doc=QUESTION)
    second_dec = f"dec-{story.state.seq}"
    story("task", child, brief="Audit workflows\nCheck every repo.", role="builder")
    run_id = f"run-{story.state.seq}"
    audit_result = "Audited every workflow file across all repositories cleanly."
    story("run.ended", run_id, outcome="ok", result=audit_result)
    end_ev = Event(story.state.seq, story.at, "run.ended", run_id, {"outcome": "ok", "result": audit_result})
    story("titled", run_id, title="Workflow Audit", text=audit_result)

    view = web.project(story.state, story.at)
    assert "your_words" not in view["asks"]["ask-1"]
    assert view["asks"][child]["your_words"] == "Cut CI cost by 90%"
    assert first_dec not in view["decisions"] and second_dec in view["decisions"]
    assert first_dec not in {i["id"] for i in view["queue"]}
    assert first_dec not in view["asks"][child]["decisions"]
    assert f"page-{first_dec}" not in {p["id"] for p in view["listed"]}
    assert f"page-{second_dec}" in {p["id"] for p in view["listed"]}
    run_row = next(r for r in view["runs"] if r["id"] == run_id)
    end = web.moment(end_ev, story.state, web.lane_names(story.state))
    assert end and end["subject"] == run_id and end["text"] == run_row["summary"] == "Workflow Audit"


def test_answering_records_answered_at_and_undo_clears_it() -> None:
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

    view = web.project(story.state, story.at)
    d9, d12, app = view["decisions"]["dec-9"], view["decisions"]["dec-12"], view["decisions"][APPROVAL]
    assert (d9["answered_at"], d9["closed_at"]) == (1_700_000_123.0, None)
    assert (app["answered_at"], app["closed_at"]) == (1_700_000_456.0, None)
    assert (d12["answered_at"], d12["closed_at"]) == (None, 1_700_000_789.0)
    dec9_row = pages.view(story.state, "page-dec-9", story.at)["rows"]["b0"]["decisions"][0]
    dec12_row = pages.view(story.state, "page-dec-12", story.at)["rows"]["b0"]["decisions"][0]
    assert (dec9_row["answered_at"], dec9_row["closed_at"]) == (1_700_000_123.0, None)
    assert (dec12_row["answered_at"], dec12_row["closed_at"]) == (None, 1_700_000_789.0)
    listed = {p["id"]: p for p in view["listed"]}
    assert (listed["page-dec-9"]["answered_at"], listed["page-dec-9"]["closed_at"]) == (1_700_000_123.0, None)
    assert (listed["page-dec-12"]["answered_at"], listed["page-dec-12"]["closed_at"]) == (None, 1_700_000_789.0)

    story("decision.undone", "dec-9", source="web")
    story("decision.undone", APPROVAL, source="web")
    assert story.state["dec-9"].answered_at is None
    assert story.state[APPROVAL].answered_at is None
    after = web.project(story.state, story.at)
    assert after["decisions"]["dec-9"]["answered_at"] is None
    assert after["decisions"][APPROVAL]["answered_at"] is None
    assert {p["id"]: p for p in after["listed"]}["page-dec-9"]["answered_at"] is None


@pytest.mark.anyio
async def test_replaced_decision_alias_and_orphan_page_resolve_to_the_answered_decision(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    daemon = Daemon(log, {})
    daemon.submit("owner.said", "web/1", {"text": "Choose a consensus library"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    first_dec = f"dec-{daemon.state.seq}"
    daemon.submit("decide", "ask-1", {"doc": QUESTION | {"title": "Revised pick?"}, "replaces": first_dec})
    alias_seq = daemon.state.seq
    daemon.submit("decision.answered", first_dec, {"answer": "Yes", "source": "web"})
    orphan = pages.Page(
        id=f"page-dec-{alias_seq}",
        wait=None,
        about=MAIN,
        lane=MAIN,
        title="Stale pick?",
        at=0.0,
        blocks=({"kind": "text", "text": "Old copy."},),
        head={"glance": {"status": "Your pick.", "next": "Pick on the card."}},
    )
    unmapped = pages.Page(
        id="page-dec-99999",
        wait=None,
        about=MAIN,
        lane=MAIN,
        title="Unmapped orphan",
        at=0.0,
        blocks=({"kind": "text", "text": "Stale."},),
    )
    state = daemon.state.put(orphan, unmapped)

    view = web.project(state, 10.0)
    assert orphan.id not in view["pages"] and unmapped.id not in view["pages"]
    assert f"page-{first_dec}" in view["pages"]

    page_hit = web.item_row(state, orphan.id, 10.0, log)
    assert page_hit is not None and page_hit["kind"] == "page" and page_hit["id"] == f"page-{first_dec}"
    assert page_hit["rows"]["b0"]["decisions"][0]["answer"] == "Yes"
    assert page_hit["rows"]["b0"]["decisions"][0]["open"] is False

    dec_hit = web.item_row(state, f"dec-{alias_seq}", 10.0, log)
    assert dec_hit is not None and dec_hit["kind"] == "decision" and dec_hit["id"] == first_dec
    assert dec_hit["answer"] == "Yes" and dec_hit["open"] is False
    assert web.item_row(state, unmapped.id, 10.0, log) is None
    for task in daemon.running:
        task.cancel()


def test_now_lane_task_counts_match_the_lane_pages_unit_counts() -> None:
    story = Story()
    story("owner.said", "web/1", text="Add a slugify helper")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    story("task", "ask-1", brief="Add slugify helper to textkit with unit tests", role="implement")
    failed_task, failed_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.ended", failed_run, outcome="unstarted", result="KeyError: 'cursor_env'")
    story("run.ended", f"run-{story.state.seq}-{failed_task}", outcome="unstarted", result="KeyError: 'cursor_env'")
    story("task", "ask-1", brief="Add slugify helper to textkit with unit tests", role="builder")
    story("run.ended", f"run-{story.state.seq}", outcome="ok", result="Done.")
    story("task", "ask-1", brief="Document slugify helper", role="builder")
    story("run.ended", f"run-{story.state.seq}", outcome="ok", result="Done.")
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
    story("post.published", f"post-{story.state.seq}", ref="web/post-done", drawn="h1")

    view = web.project(story.state, 10.0)
    lane = next(ln for ln in view["lanes"] if ln["id"] == MAIN)
    page = pages.view(story.state, f"page-{MAIN}", 10.0)
    tasks_block = next(b for b in page["blocks"] if b["kind"] == "tasks")
    rows = page["rows"][tasks_block["id"]]["tasks"]
    stopped = sum(1 for r in rows if r["state"] == "stopped")
    non_stopped = [r for r in rows if r["state"] != "stopped"]
    done = sum(1 for r in non_stopped if r["state"] == "done")
    assert lane["tasks"] == {"done": 2, "failed": 0, "working": 0, "stopped": 0, "total": 2}
    assert (lane["tasks"]["done"], lane["tasks"]["stopped"], lane["tasks"]["total"]) == (
        done,
        stopped,
        len(non_stopped),
    )

    story("owner.said", "web/2", text="Audit cache layers")
    ask2 = f"ask-{story.state.seq}"
    story("judge.answered", ask2, question="route", lane="lane-stopped", channel=None)
    story("task", ask2, brief="Inspect redis cache", role="builder")
    stopped_task, stopped_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("task.stopped", stopped_task, why="No longer needed")
    story("run.ended", stopped_run, outcome="stopped", result="stopped: No longer needed")
    story("task", ask2, brief="Inspect sqlite cache", role="builder")
    story("run.ended", f"run-{story.state.seq}", outcome="ok", result="Done.")

    view2 = web.project(story.state, 10.0)
    lane2 = next(ln for ln in view2["lanes"] if ln["id"] == "lane-stopped")
    page2 = pages.view(story.state, "page-lane-stopped", 10.0)
    tasks_block2 = next(b for b in page2["blocks"] if b["kind"] == "tasks")
    rows2 = page2["rows"][tasks_block2["id"]]["tasks"]
    stopped2 = sum(1 for r in rows2 if r["state"] == "stopped")
    non_stopped2 = [r for r in rows2 if r["state"] != "stopped"]
    done2 = sum(1 for r in non_stopped2 if r["state"] == "done")
    assert lane2["tasks"] == {"done": 1, "failed": 0, "working": 0, "stopped": 1, "total": 1}
    assert (lane2["tasks"]["done"], lane2["tasks"]["stopped"], lane2["tasks"]["total"]) == (
        done2,
        stopped2,
        len(non_stopped2),
    )


@pytest.mark.anyio
async def test_history_page_fills_rendered_moments_past_skipped_owner_turns_and_reports_range(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "PAGE", 3)
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    daemon.submit("owner.said", "web/1", {"text": "Ship the fix"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    dec_id = f"dec-{daemon.state.seq}"
    daemon.submit("decision.answered", dec_id, {"answer": "Yes", "source": "web"})
    for i in range(6):
        turn = next(r.id for r in daemon.state.live(Run) if r.role == "owner")
        daemon.submit("run.ended", turn, {"outcome": "ok", "result": f"turn {i}"})
        daemon.submit("lane.asked", MAIN, {"text": f"follow up {i}"})

    page1 = channel.page()
    kinds = [m["kind"] for m in page1["history"]]
    assert len(page1["history"]) == 3
    assert "decision.answered" in kinds
    assert page1["range"] == {
        "from": page1["history"][0]["at"],
        "to": page1["history"][-1]["at"],
        "complete": page1["more"] is None,
    }
    for task in daemon.running:
        task.cancel()


def test_agents_runs_and_lane_names_match_rail_across_finished_and_active_lanes() -> None:
    story = Story()
    story("lane.configured", "lane-research", context="o/docs:context/research", channel="C1")
    story("lane.asked", "lane-research", text="Evaluate parser backends")
    story("task", "ask-2", brief="Benchmark parser", role="research")
    story("run.ended", "run-3", outcome="ok", result="Done.", dollars=12.5)
    story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "Finished."}]}, done=True)
    story("post.published", "post-5", ref="web/p5")
    story(
        "page",
        "ask-2",
        page="page-lane-research",
        title="Parser research is complete",
        blocks=[{"kind": "text", "text": "Done."}],
    )
    for i in range(25):
        story("owner.said", f"web/m-{i}", text=f"Improve latency {i}")
        ask = f"ask-{story.state.seq}"
        story("judge.answered", ask, question="route", lane=META, channel=None)
        story("task", ask, brief=f"Fix {i}", role="builder")
        story("run.ended", f"run-{story.state.seq}", outcome="ok", result="Fixed.", dollars=2.0)

    view = web.project(story.state, story.at)
    run_lanes = {r["lane"] for r in view["runs"]}
    assert "lane-research" in run_lanes
    assert META in run_lanes
    meta_lane = next(ln for ln in view["lanes"] if ln["id"] == META)
    res_lane = next(ln for ln in view["lanes"] if ln["id"] == "lane-research")
    assert meta_lane["dollars"] == view["cost"]["by"]["lane"][META] == 50.0
    assert res_lane["dollars"] == view["cost"]["by"]["lane"]["lane-research"] == 12.5
    assert (
        res_lane["name"],
        res_lane["title"],
        view["pages"][pages.COST]["rows"]["b0"]["lanes"]["lane-research"],
    ) == ("research", "research", "research")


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

    view = web.project(state, story.at)
    names = web.lane_names(state)
    events = [
        Event(
            10,
            story.at,
            "owner.said",
            reply_link,
            {"text": secret, "channel": "C1", "thread": "1800000000.000500"},
        ),
        Event(11, story.at, "decision.answered", dec_id, {"answer": secret}),
        Event(12, story.at, "run.ended", "run-bare", {"outcome": "ok", "dollars": 0.75}),
    ]
    hist = [m for e in events if (m := web.moment(e, state, names))]

    assert pages.ask_heading(state, state[ans_ask]) == "Provide webhook secret"
    assert pages.ask_heading(state, state["ask-bare"]) == "Configure billing webhook"
    assert pages.lane_name(state, "lane-bare") == "Configure billing webhook"
    assert view["pages"][pages.COST]["rows"]["b0"]["asks"]["ask-bare"] == "Configure billing webhook"
    bare_run = next(r for r in view["runs"] if r["id"] == "run-bare")
    assert (bare_run["for_title"], bare_run["summary"]) == ("Configure billing webhook", "Configure billing webhook")
    billing_run = next(r for r in view["runs"] if r["id"] == run_id)
    assert billing_run["for_title"] == "Provide webhook secret"

    projected_labels = json.dumps(
        {
            "lanes": view["lanes"],
            "cost_asks": view["pages"][pages.COST]["rows"]["b0"]["asks"],
            "cost_lanes": view["pages"][pages.COST]["rows"]["b0"]["lanes"],
            "runs": [{k: v for k, v in r.items() if k in ("for_title", "summary", "task_title")} for r in view["runs"]],
            "asks": [{k: v for k, v in a.items() if k in ("title", "project")} for a in view["asks"].values()],
            "listed": [{"id": p["id"], "title": p["title"], "closed": p.get("closed")} for p in view["listed"]],
            "history": hist,
        }
    )
    assert "sk_live_secret" not in projected_labels
    assert secret[:20] not in projected_labels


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

    view = web.project(state, story.at)
    by_id = {r["id"]: r for r in view["runs"]}
    assert by_id[task_run]["summary"] == "Rotate webhook secret"
    assert by_id["run-ans"]["summary"] == "Choose credentials"

    names = web.lane_names(state)
    hist = {m["subject"]: m for e in (task_end, ans_end) if (m := web.moment(e, state, names))}
    assert hist[task_run]["text"] == "Rotate webhook secret"
    assert hist["run-ans"]["text"] == "Choose credentials"
    assert "zebra-private-473" not in json.dumps({"runs": view["runs"], "hist": hist})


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
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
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

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return real_moment(*args, **kwargs)

    monkeypatch.setattr(web, "moment", counted)
    page = channel.page()
    total_candidates = len(daemon.log.page(web.MOMENTS, 0, daemon.state.seq + 1, 100))
    assert calls == total_candidates
    worker_ends = [m for m in page["history"] if m["subject"] == worker]
    assert len(worker_ends) == 1 and worker_ends[0]["seq"] == first_end
    for task in daemon.running:
        task.cancel()


def test_task_referenced_prior_day_runs_stay_in_view_runs_while_agents_filters_to_today() -> None:
    day1, day2 = 1_700_000_000.0, 1_700_086_400.0
    story = Story()
    story.at = day1
    story("owner.said", "web/old", text="Old closed ask")
    story("judge.answered", "ask-1", question="route", lane=MAIN, channel=None)
    story("task", "ask-1", brief="Old work", role="builder")
    old_run = f"run-{story.state.seq}"
    story("run.ended", story.state[MAIN].run, outcome="ok", result="Queued.")
    story("run.ended", old_run, outcome="ok", result="Old done.", dollars=5.0)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
    story("post.published", f"post-{story.state.seq}", ref="web/p-old")
    story("run.ended", story.state[MAIN].run, outcome="ok", result="Closed.")

    story("owner.said", "web/live", text="Build storage index")
    live_ask = f"ask-{story.state.seq}"
    story("judge.answered", live_ask, question="route", lane="lane-storage", channel=None)
    story("task", live_ask, brief="Write storage index", role="builder")
    task_id, first_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("run.ended", story.state["lane-storage"].run, outcome="ok", result="Queued.")
    story("run.started", first_run, host="local", stream="/s/first.jsonl", pid=1)
    story("run.ended", first_run, outcome="lost", result="host dropped", dollars=8.0)
    retry_run = next(r.id for r in story.state.live(Run) if r.about == task_id)

    story.at = day2
    story("run.started", retry_run, host="local", stream="/s/retry.jsonl", pid=2)
    story("run.ended", retry_run, outcome="ok", result="Built index.", dollars=2.0)

    view = web.project(story.state, day2)
    assert view["tasks"][task_id]["runs"] == [first_run, retry_run]
    by_id = {r["id"]: r for r in view["runs"]}
    assert first_run in by_id and retry_run in by_id
    assert old_run not in by_id
    assert (by_id[first_run]["dollars"], by_id[first_run]["finished"]) == (8.0, day1)
    assert (by_id[retry_run]["dollars"], by_id[retry_run]["finished"]) == (2.0, day2)
    assert view["cost"]["by"]["lane"]["lane-storage"] == 2.0
    assert "agentRuns" in (web.SITE / "app.js").read_text()

    story("say", live_ask, doc={"blocks": [{"kind": "text", "text": "Index built; verifying."}]})
    story("post.published", f"post-{story.state.seq}", ref="web/p-live")
    story("run.ended", story.state["lane-storage"].run, outcome="ok", result="Noted.")
    quiet = web.project(story.state, day2 + 86_400.0)
    assert {r["id"] for r in quiet["runs"]} == {first_run, retry_run}


@pytest.mark.anyio
async def test_daemon_started_backfills_missing_decision_answered_at_once_from_the_log(tmp_path: Path) -> None:
    path = tmp_path / "log.db"
    now = [1_700_000_100.0]
    daemon = Daemon(Log(path), {}, now=lambda: now[0])
    daemon.submit("owner.said", "web/1", {"text": "Choose deployment strategy"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    d1 = f"dec-{daemon.state.seq}"
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    d2 = f"dec-{daemon.state.seq}"
    now[0] = 1_700_000_110.0
    daemon.submit("decision.answered", d1, {"answer": "Yes", "source": "web"})
    now[0] = 1_700_000_120.0
    daemon.submit("decision.undone", d1, {"source": "web"})
    now[0] = 1_700_000_130.0
    daemon.submit("decision.answered", d1, {"answer": "No", "source": "web"})
    now[0] = 1_700_000_140.0
    daemon.submit("decision.answered", d2, {"answer": "Yes", "source": "web"})

    for did in (d1, d2):
        row = json.loads(daemon.log.db.execute("select data from subjects where id = ?", (did,)).fetchone()[0])
        row["answered_at"] = None
        daemon.log.db.execute("update subjects set data = ? where id = ?", (json.dumps(row), did))
    for task in daemon.running:
        task.cancel()
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()

    restarted = Daemon(Log(path), {}, now=lambda: 1_700_000_150.0)
    assert (restarted.state[d1].answered_at, restarted.state[d2].answered_at) == (None, None)
    restarted.started()
    assert (restarted.state[d1].answered_at, restarted.state[d2].answered_at) == (1_700_000_130.0, 1_700_000_140.0)
    started_events = [e for e in restarted.log.events() if e.kind == "daemon.started"]
    assert started_events[-1].data["answered_at"] == {d1: 1_700_000_130.0, d2: 1_700_000_140.0}
    view = web.project(restarted.state, 1_700_000_150.0)
    assert view["decisions"][d1]["answered_at"] == 1_700_000_130.0
    assert {p["id"]: p for p in view["listed"]}[f"page-{d2}"]["answered_at"] == 1_700_000_140.0
    for task in restarted.running:
        task.cancel()
    if restarted.timer:
        restarted.timer.cancel()
    restarted.log.db.close()

    again = Daemon(Log(path), {}, now=lambda: 1_700_000_160.0)
    again.started()
    started_events = [e for e in again.log.events() if e.kind == "daemon.started"]
    assert "answered_at" not in started_events[-1].data
    assert (again.state[d1].answered_at, again.state[d2].answered_at) == (1_700_000_130.0, 1_700_000_140.0)
    for task in again.running:
        task.cancel()
    if again.timer:
        again.timer.cancel()
    again.log.db.close()


@pytest.mark.anyio
async def test_undo_window_projects_undo_until_hides_after_deadline_and_refuses_late_act(tmp_path: Path) -> None:
    now = [1_700_000_000.0]
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])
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
    channel = web.Web(daemon)

    status, _ = await channel.act({"action": "answer:dec-3", "value": "Yes"}, allowed=True)
    assert status == 200
    status, _ = await channel.act({"action": f"answer:{lane_dec}", "value": "No"}, allowed=True)
    assert status == 200

    view = web.project(daemon.state, now[0])
    assert view["decisions"]["dec-3"]["undo_until"] == 1_700_000_600.0
    assert view["decisions"][lane_dec]["undo_until"] == 1_700_000_600.0
    assert (
        web.item_row(daemon.state, "page-dec-3", now[0])["rows"]["b0"]["decisions"][0]["undo_until"] == 1_700_000_600.0
    )
    assert {p["id"]: p for p in view["listed"]}["page-dec-3"]["undo_until"] == 1_700_000_600.0

    status, _ = await channel.act(
        {"action": "undo:dec-3", "answer_seq": daemon.state["dec-3"].answer_seq}, allowed=True
    )
    assert status == 200 and daemon.state["dec-3"].open
    assert web.project(daemon.state, now[0])["decisions"]["dec-3"]["undo_until"] is None

    now[0] = 1_700_000_100.0
    daemon.drift = now[0] - time.monotonic()
    status, _ = await channel.act({"action": "answer:dec-3", "value": "No"}, allowed=True)
    assert status == 200
    assert web.project(daemon.state, now[0])["decisions"]["dec-3"]["undo_until"] == 1_700_000_700.0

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

    after = web.project(daemon.state, now[0])
    assert "dec-3" not in after["decisions"] and lane_dec not in after["decisions"]
    assert web.item_row(daemon.state, "dec-3", now[0])["undo_until"] is None
    assert "page-dec-3" not in after["pages"]
    assert {p["id"]: p for p in after["listed"]}["page-dec-3"]["undo_until"] is None
    assert web.item_row(daemon.state, "page-dec-3", now[0])["rows"]["b0"]["decisions"][0]["undo_until"] is None

    seq_before = daemon.state.seq
    for body in ({"action": "undo:dec-3"}, {"action": "key:dec-3", "value": "u"}):
        status, reply = await channel.act(body, allowed=True)
        assert status == 409
        assert json.loads(reply.partition(b"\r\n\r\n")[2]) == {"error": reduce.UNDO_PASSED}
    assert daemon.state.seq == seq_before and daemon.state.defects == {} and not daemon.state["dec-3"].open

    site = (web.SITE / "app.js").read_text()
    assert "const canUndo = (decision) => decision?.undo_until != null" in site
    assert "const undoButton = canUndo(decision)" in site
    assert "canUndo(decisionOf(id))" in site

    if daemon.timer:
        daemon.timer.cancel()
    for task in daemon.running:
        task.cancel()


@pytest.mark.anyio
async def test_late_undo_before_timer_callback_fires_deadline_first_and_keeps_answer(tmp_path: Path) -> None:
    now = [1_700_000_000.0]
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])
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
    assert Log(tmp_path / "log.db").replay(rebuild=True) == daemon.state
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
    status, reply = await web.Web(daemon).act({"action": f"undo:{second_dec}"}, allowed=True)
    assert status == 409
    assert json.loads(reply.partition(b"\r\n\r\n")[2]) == {"error": reduce.UNDO_PASSED}
    assert not daemon.state[second_dec].open and daemon.state[second_dec].answer == "No"
    assert daemon.state.defects == {}

    if daemon.timer:
        daemon.timer.cancel()
    for task in daemon.running:
        task.cancel()


@pytest.mark.anyio
async def test_a_delayed_undo_from_a_second_tab_never_erases_a_newer_answer(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    daemon.submit("post.published", "post-3", {"ref": "C1/3.0", "drawn": "d3"})
    channel = web.Web(daemon)

    assert (await channel.act({"action": "answer:dec-3", "value": "Yes"}, allowed=True))[0] == 200
    seen = web.project(daemon.state, daemon.now())["decisions"]["dec-3"]["answer_seq"]
    assert seen == max(e.seq for e in daemon.log.events(after=0) if e.kind == "decision.answered")
    assert (await channel.act({"action": "undo:dec-3", "answer_seq": seen}, allowed=True))[0] == 200
    assert (await channel.act({"action": "answer:dec-3", "value": "Yes"}, allowed=True))[0] == 200
    newer, before = daemon.state["dec-3"].answer_seq, daemon.state.seq
    assert newer > seen

    stale = [
        {"action": "undo:dec-3", "answer_seq": seen},
        {"action": "key:dec-3", "value": "u", "answer_seq": seen},
        {"action": "undo:dec-3"},
        {"action": "undo:dec-3", "answer_seq": newer},
        {"action": "undo:dec-3", "answer_seq": newer},
    ]
    got = [
        (status, json.loads(raw.partition(b"\r\n\r\n")[2]))
        for status, raw in [await channel.act(body, allowed=True) for body in stale]
    ]
    won = {"error": web.UNDONE, "answer": "Yes", "answer_seq": newer}
    none = {"error": web.UNDONE, "answer": None, "answer_seq": None}
    assert got == [(409, won), (409, won), (409, won), (200, {"seq": daemon.state.seq}), (409, none)]
    assert [e.kind for e in daemon.log.events(after=before) if e.kind.startswith("decision.")] == ["decision.undone"]
    assert daemon.state["dec-3"].open

    if daemon.timer:
        daemon.timer.cancel()
    for task in daemon.running:
        task.cancel()


@pytest.mark.anyio
async def test_an_undoable_answer_saved_without_answer_seq_binds_to_its_answering_event_on_restart(
    tmp_path: Path,
) -> None:
    path, now = tmp_path / "log.db", [1_700_000_000.0]
    daemon = Daemon(Log(path), {}, now=lambda: now[0])
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    answering = daemon.submit("decision.answered", "dec-3", {"answer": "Yes", "source": "web"}).seq
    now[0] += 1.0
    daemon.submit("decision.answered", "dec-3", {"answer": "No", "source": "web"})
    row = json.loads(daemon.log.db.execute("select data from subjects where id = 'dec-3'").fetchone()[0])
    del row["answer_seq"]
    daemon.log.db.execute("update subjects set data = ? where id = 'dec-3'", (json.dumps(row),))
    for task in daemon.running:
        task.cancel()
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()

    restarted = Daemon(Log(path), {}, now=lambda: now[0])
    assert restarted.state["dec-3"].answer_seq is None
    restarted.started()
    seen = web.project(restarted.state, now[0])["decisions"]["dec-3"]["answer_seq"]
    status, _ = await web.Web(restarted).act({"action": "key:dec-3", "value": "u", "answer_seq": seen}, allowed=True)
    assert (seen, status, restarted.state["dec-3"].answer) == (answering, 200, None)
    for task in restarted.running:
        task.cancel()
    if restarted.timer:
        restarted.timer.cancel()
    restarted.log.db.close()


@pytest.mark.anyio
async def test_stream_sends_only_changed_keys_and_merges_pending_deltas(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "COALESCE", 0.01)
    now = 1_700_000_000.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "C1/1.0", {"text": "first ask", "channel": "C1"})
    ask1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask1, {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("task", ask1, {"brief": "first task"})
    daemon.submit("task", ask1, {"brief": "second task"})
    t1, t2 = (t.id for t in daemon.state.of(Task))
    r1 = next(r.id for r in daemon.state.live(Run) if r.about == t1)
    r2 = next(r.id for r in daemon.state.live(Run) if r.about == t2)
    daemon.submit("owner.said", "C1/2.0", {"text": "second ask", "channel": "C1"})
    ask2 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask2, {"question": "route", "lane": "lane-b", "channel": "C1"})

    channel = web.Web(daemon)
    server, reader, writer = await opened(channel)
    try:
        first = await frames(reader)
        assert set(first["view"]) == set(web.project(daemon.state, now))

        daemon.submit("run.alive", r1, {"progress": "Read: cc_unichat/web.py"})
        second = await frames(reader)
        unchanged = {
            "nav",
            "keys",
            "band",
            "queue",
            "projects",
            "priorities",
            "lanes",
            "decisions",
            "changes",
            "repos",
            "cost",
            "listed",
            "zone",
            "citations",
            "links",
        }
        assert set(second["view"]).isdisjoint(unchanged)
        assert list(second["view"]["runs"]) == [r1] and r2 not in second["view"]["runs"]
        assert list(second["view"]["tasks"]) == [t1] and t2 not in second["view"]["tasks"]
        assert "cost" not in second["view"].get("pages", {})

        daemon.submit("run.alive", r1, {"progress": "Edit: cc_unichat/web.py"})
        daemon.submit("run.alive", r2, {"progress": "Bash: git status"})
        merged = await frames(reader)
        assert set(merged["view"]["runs"]) == {r1, r2}
        assert set(merged["view"]["tasks"]) == {t1, t2}
        assert set(merged["view"]).isdisjoint(unchanged)

        daemon.submit("say", ask2, {"doc": {"blocks": [{"kind": "text", "text": "done"}]}, "done": True})
        post = f"post-{daemon.state.seq}"
        daemon.submit("judge.answered", post, {"question": "post"})
        daemon.submit("post.published", post, {"ref": "C1/2.0", "drawn": "d"})
        closed = await frames(reader)
        assert closed["view"]["asks"][ask2] is None and ask1 not in closed["view"]["asks"]

        site = (web.SITE / "app.js").read_text()
        plain = "function plainLabel" + site.split("function plainLabel", 1)[1].split("\nconst money", 1)[0]
        body = "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0]
        script = "\n".join(
            [
                "const esc = (v) => String(v ?? '');",
                "const lastRunProgress = new Map();",
                "const lastTaskProgress = new Map();",
                plain,
                body,
                "const norm = (x) => Array.isArray(x) ? x.map(norm) : x && typeof x === 'object'"
                " ? Object.fromEntries(Object.keys(x).sort().map((k) => [k, norm(x[k])])) : x;",
                "const { messages, full, r1, r2 } = JSON.parse(await Bun.stdin.text());",
                "let cur = null;",
                "for (const m of messages) cur = applyView('history' in m ? null : cur, m.view);",
                "lastRunProgress.clear(); lastTaskProgress.clear();",
                "const fresh = applyView(null, full);",
                "console.log(JSON.stringify({ equal: JSON.stringify(norm(cur)) === JSON.stringify(norm(fresh)),"
                " asks: Object.keys(cur.asks),"
                " r1: cur.runs.find((r) => r.id === r1).progress,"
                " r2: cur.runs.find((r) => r.id === r2).progress }));",
            ]
        )
        payload = {
            "messages": [first, second, merged, closed],
            "full": web.project(daemon.state, now),
            "r1": r1,
            "r2": r2,
        }
        proc = subprocess.run(
            ["bun", "-e", script], input=json.dumps(payload, default=sorted), text=True, capture_output=True, check=True
        )
        got = json.loads(proc.stdout)
        asks = got.pop("asks")
        assert ask1 in asks and ask2 not in asks
        assert got == {
            "equal": True,
            "r1": "Editing web.py",
            "r2": "Inspecting changes",
        }
    finally:
        writer.close()
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()


@pytest.mark.anyio
async def test_stream_gzip_decodes_frame_by_frame(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(b"GET /stream HTTP/1.1\r\nHost: x\r\n\r\n")
        head = await reader.readuntil(b"\r\n\r\n")
        assert head.startswith(b"HTTP/1.1 200 OK\r\n")
        assert b"Content-Type: text/event-stream\r\n" in head
        assert b"Content-Encoding: gzip\r\n" in head

        gunzip, buf = zlib.decompressobj(31), bytearray()

        async def next_frame() -> tuple[bytes, dict]:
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
        assert "history" in frame1 and "nav" in frame1["view"]

        daemon.submit("owner.said", "C1/1.0", {"text": "first", "channel": "C1"})
        channel.flush()
        ask1 = f"ask-{daemon.state.seq}"
        wire2, frame2 = await next_frame()
        assert wire2 and "nav" not in frame2["view"] and list(frame2["view"]["asks"]) == [ask1]

        daemon.submit("owner.said", "C1/2.0", {"text": "second", "channel": "C1"})
        channel.flush()
        ask2 = f"ask-{daemon.state.seq}"
        wire3, frame3 = await next_frame()
        assert wire3 and "nav" not in frame3["view"] and list(frame3["view"]["asks"]) == [ask2]
    finally:
        writer.close()
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()


@pytest.mark.anyio
async def test_multiline_failed_and_stopped_moments_keep_tail_and_redact_secrets(tmp_path: Path) -> None:
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    channel = web.Web(daemon)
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

    try:
        by_sub = {m["subject"]: m for m in channel.page()["history"]}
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
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()


@pytest.mark.anyio
async def test_api_steps_and_item_redact_tokens_and_query_secrets(tmp_path: Path) -> None:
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
                        "type": "cursor.tool_call",
                        "callId": "m1",
                        "name": "mcp",
                        "args": {
                            "serverIdentifier": "cursor-github",
                            "toolName": "get_file_contents",
                            "args": {"owner": "o", "repo": "r", "path": "f.md"},
                        },
                        "result": {"success": {"text": raw_output}},
                    }
                ),
            ]
        )
        + "\n"
    )
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "read file"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("run.started", "run-2", {"host": "local", "stream": str(stream), "pid": 1})
    daemon.submit(
        "run.ended",
        "run-2",
        {
            "outcome": "ok",
            "result": "https://raw.githubusercontent.com/o/r/main/f.md?token=GHSAT0AAAAABCDEF\nghp_1234567890abcdef",
        },
    )
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def get(path: str) -> tuple[bytes, bytes]:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Ccu-Token: {channel.token}\r\n\r\n".encode())
        raw = await reader.read()
        writer.close()
        head, _, body = raw.partition(b"\r\n\r\n")
        return head.split(b"\r\n")[0], body

    try:
        status, body = await get("/api/run/run-2/steps?after=0")
        assert status == b"HTTP/1.1 200 OK"
        payload = json.loads(body)
        inner = json.loads(payload["steps"][0]["output"])
        assert inner["download_url"] == "https://raw.githubusercontent.com/o/r/main/f.md?token=…&ref=main"
        assert (
            inner["signed"]
            == "https://s3.example.com/b/k?X-Amz-Credential=…&X-Amz-Signature=…&access_token=…&sig=…&signature=…"
        )
        assert inner["tokens"] == " ".join(["…"] * 10)
        assert inner["safe"] == "task-123456789012345 ask-123456789012345 sk-123456789"

        item_status, item_body = await get("/api/item/run-2")
        assert item_status == b"HTTP/1.1 200 OK"
        assert json.loads(item_body)["result"] == "https://raw.githubusercontent.com/o/r/main/f.md?token=…\n…"
    finally:
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()


def test_site_failure_reasons_name_the_failing_line_and_drop_bare_status() -> None:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        body = site.split(f"function {name}", 1)[1].split("\n}\n", 1)[0]
        return f"function {name}{body}\n}}"

    script = "\n".join(
        [
            "const plainLabel = (v) => v;",
            *(fn(name) for name in ("describeFailure", "humanizeMoments")),
            "const run65397 = 'failed: Testing archive\\n...api error ValidationException\\nMac release failed';",
            "const lower = 'failed: step 1\\nbuild error: exit status 1\\ndone';",
            "const plain = 'failed: Downloading archive\\nExtracting files';",
            "const remote = 'failed: ssh connect\\nbanner timeout';",
            "const single = 'failed: ref not found';",
            "const badRef = 'failed: bad ref';",
            "const pyErr = 'failed: ValueError: bad ref';",
            "const dl = 'failed: Downloading cpython-3.14.7-linux-x86_64-gnu (download) (34.6MiB)';",
            "const archive = 'failed: Testing archive of cd81809d…';",
            "const pool = 'failed: cc-remote pool exited 1';",
            "const superseded = 'stopped: Superseded by later work';",
            "const moments = humanizeMoments([",
            "  { status: 'failed', reason: 'failed' },",
            "  { status: 'failed', reason: 'failed: ' },",
            "  { status: 'stopped', reason: 'stopped' },",
            "  { status: 'stopped', reason: 'stopped: ' },",
            "  { status: 'failed', reason: 'lost' },",
            "  { status: 'failed', reason: 'unstarted' },",
            "  { status: 'failed', reason: 'lost connection to box' },",
            "  { status: 'failed', reason: '   ' },",
            "  { status: 'failed', reason: run65397 },",
            "  { status: 'failed', reason: lower },",
            "]);",
            "console.log(JSON.stringify({",
            "  run65397: describeFailure(run65397),",
            "  lower: describeFailure(lower),",
            "  plain: describeFailure(plain),",
            "  remote: describeFailure(remote),",
            "  single: describeFailure(single),",
            "  badRef: describeFailure(badRef),",
            "  pyErr: describeFailure(pyErr),",
            "  dl: describeFailure(dl),",
            "  archive: describeFailure(archive),",
            "  pool: describeFailure(pool),",
            "  superseded: describeFailure(superseded),",
            "  bareLost: describeFailure('lost'),",
            "  bareUnstarted: describeFailure('unstarted'),",
            "  bareFailed: describeFailure('failed'),",
            "  bareStopped: describeFailure('stopped'),",
            "  lostPrefix: describeFailure('lost connection to box'),",
            "  moments,",
            "}));",
        ]
    )
    proc = subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)
    assert got["run65397"] == {
        "text": "Mac release failed",
        "raw": "Testing archive\n...api error ValidationException\nMac release failed",
    }
    assert got["lower"] == {
        "text": "build error: exit status 1",
        "raw": "step 1\nbuild error: exit status 1\ndone",
    }
    assert got["plain"] == {"text": "Failed with an error", "raw": "Downloading archive\nExtracting files"}
    assert got["remote"] == {"text": "Failed on a remote machine", "raw": "ssh connect\nbanner timeout"}
    assert got["single"] == {"text": "Ref not found", "raw": ""}
    assert got["badRef"] == {"text": "", "raw": "bad ref"}
    assert got["pyErr"] == {"text": "Bad ref", "raw": ""}
    assert got["dl"] == {"text": "", "raw": "Downloading cpython-3.14.7-linux-x86_64-gnu (download) (34.6MiB)"}
    assert got["archive"] == {"text": "", "raw": "Testing archive of cd81809d…"}
    assert got["pool"] == {"text": "Failed on a remote machine", "raw": "cc-remote pool exited 1"}
    assert got["superseded"] == {"text": "Superseded by later work", "raw": ""}
    assert got["bareLost"] == {"text": "Stopped responding", "raw": ""}
    assert got["bareUnstarted"] == {"text": "Couldn't start", "raw": ""}
    assert got["bareFailed"] == {"text": "", "raw": ""}
    assert got["bareStopped"] == {"text": "", "raw": ""}
    assert got["lostPrefix"] == {"text": "lost connection to box", "raw": ""}
    assert [m["reason"] for m in got["moments"]] == [
        "",
        "",
        "",
        "",
        "Stopped responding",
        "Couldn't start",
        "lost connection to box",
        "",
        "Mac release failed",
        "build error: exit status 1",
    ]
    assert "raw_error" not in got["moments"][0]
    assert got["moments"][8]["raw_error"] == "Testing archive\n...api error ValidationException\nMac release failed"
    assert got["moments"][9]["raw_error"] == "step 1\nbuild error: exit status 1\ndone"


def test_site_attempts_history_folding_pr_titles_ranges_and_original_ask() -> None:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_fn: bool = False) -> str:
        prefix = f"{'async ' if async_fn else ''}function {name}("
        body = site.split(prefix, 1)[1].split("\n}\n", 1)[0]
        return f"{prefix}{body}\n}}"

    helpers = "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0]
    lookups = "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0]
    humanizers = "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0]
    history_labels = (
        "const HISTORY_LABELS" + site.split("const HISTORY_LABELS", 1)[1].split("\n\nfunction momentDisplay", 1)[0]
    )
    pr_cards = (
        "const PR_VIDEO_LINE" + site.split("const PR_VIDEO_LINE", 1)[1].split("\nfunction renderHostedCard", 1)[0]
    )
    script = "\n".join(
        [
            "let view = {",
            "  zone: 'America/Los_Angeles',",
            "  cost: { day: '2026-12-10' },",
            "  links: {}, asks: {}, tasks: {}, changes: {}, decisions: {},",
            "  runs: [], pages: {}, citations: {}, queue: [], lanes: [], priorities: [], projects: [],",
            "};",
            "let moments = [];",
            "let historyRange = null;",
            "let route = { page: 'history', id: '', params: new URLSearchParams() };",
            "const location = { hash: '#/history' };",
            "const lastRunProgress = new Map();",
            "const lastTaskProgress = new Map();",
            "const receipts = new Map();",
            "let mapSelected = null;",
            "let mapData = new Map();",
            "const CSS = { escape: (s) => s };",
            "const contextEl = { hidden: false };",
            "const $ = (sel) => sel === 'meta[name=ccu-token]' ? { content: 'tok' }",
            "  : sel === '.workspace' ? { classList: { toggle() {} } }",
            "  : sel === '#context' ? contextEl : null;",
            "const docs = new Map();",
            "const document = { title: '', documentElement: { classList: { contains: () => false } } };",
            "const patched = {};",
            "const patch = (sel, val) => { patched[sel] = val; };",
            "const renderDocs = () => {};",
            "const renderCcPages = () => {};",
            "const renderMap = () => {};",
            "const renderMapFold = () => {};",
            "const checks = () => '';",
            "const choices = () => '';",
            "const filters = () => '';",
            "const focusCard = () => '';",
            "const wordsDisclosure = () => '';",
            "const askLeadPage = () => null;",
            "const expandedUpdates = new Set();",
            "const docPage = () => '';",
            "const pageLabel = (p) => p.title;",
            "const markdown = () => '';",
            "const actionReceipt = () => '';",
            "const runChip = () => '';",
            "const thread = () => '';",
            "let renders = 0;",
            "const render = () => { renders += 1; };",
            helpers,
            lookups,
            humanizers,
            history_labels,
            pr_cards,
            *(
                fn(name)
                for name in (
                    "safeHref",
                    "link",
                    "token",
                    "decodeSlack",
                    "shortUrl",
                    "slackLink",
                    "plainSlack",
                    "inline",
                    "formatWhen",
                    "formatTimeRange",
                    "answeredText",
                    "subjectRow",
                    "toCcRunRow",
                    "collectionName",
                    "projectFor",
                    "isQueuePage",
                    "scopeAsks",
                    "taskCounts",
                    "countScopeText",
                    "laneDisplayTitle",
                    "mapDocument",
                    "historyRangeLabel",
                    "momentDisplay",
                    "foldHistoryMoments",
                    "prRef",
                    "momentTitleHTML",
                    "momentGroupHTML",
                    "subject",
                    "guessKind",
                    "relatedItems",
                    "itemHTML",
                    "renderPage",
                    "renderContext",
                )
            ),
            fn("fetchItem", async_fn=True),
            "const bareTask = {",
            "  id: 'task-63748', title: 'Run release check', brief: '', open: false, status: 'done', ask: null, runs: [],",
            "  attempts: [",
            "    { id: 'run-1', role: 'Builder', status: 'failed', reason: 'failed' },",
            "    { id: 'run-2', role: 'Builder', status: 'failed', reason: 'failed: ref not found' },",
            "    { id: 'run-3', role: 'Worker', status: 'failed', reason: 'lost' },",
            "    { id: 'run-4', role: 'Builder', status: 'failed', reason: 'unstarted' },",
            "    { id: 'run-5', role: 'Builder', status: 'failed', reason: 'unstarted: no box' },",
            "    { id: 'run-6', role: 'Builder', status: 'failed',",
            "      reason: 'failed: Downloading cpython-3.14.7-linux-x86_64-gnu (download) (34.6MiB)' },",
            "  ],",
            "};",
            "humanizeRow(bareTask);",
            "view.tasks['task-63748'] = bareTask;",
            "route = { page: 'item', id: 'task-63748', params: new URLSearchParams() };",
            "location.hash = '#/item/task-63748';",
            "const taskPageHtml = itemHTML();",
            "const rowHtml = subjectRow(bareTask);",
            "const failedTask = {",
            "  id: 'task-65400', title: 'Check archive', brief: '', open: false, status: 'failed', ask: null, runs: [],",
            "  reason: 'failed: Testing archive of cd81809d…', attempts: [],",
            "};",
            "humanizeRow(failedTask);",
            "view.tasks['task-65400'] = failedTask;",
            "route = { page: 'item', id: 'task-65400', params: new URLSearchParams() };",
            "location.hash = '#/item/task-65400';",
            "const failedTaskPageHtml = itemHTML();",
            "const failedTaskRowHtml = subjectRow(failedTask);",
            "const askListAttempts = bareTask.attempts.map((a) => attemptOutcome(a));",
            "const pageRows = { rows: { b0: { tasks: [{ id: 'task-63748',",
            "  attempts: [{ id: 'run-1', role: 'Builder', status: 'failed', reason: 'failed' }] }] } } };",
            "humanizePageRows(pageRows);",
            "route = { page: 'history', id: '', params: new URLSearchParams() };",
            "location.hash = '#/history';",
            'const q = "Pay for cc-unichat\'s CI past the free minutes, or run it elsewhere?";',
            "const startAt = Date.parse('2026-12-10T00:34:00-08:00') / 1000;",
            "const endAt = Date.parse('2026-12-10T02:44:00-08:00') / 1000;",
            "const seven = [",
            "  { seq: 7, at: endAt, kind: 'decide', subject: 'dec-7', text: q },",
            "  { seq: 6, at: startAt + 6000, kind: 'decide', subject: 'dec-6', text: q },",
            "  { seq: 5, at: startAt + 5000, kind: 'decide', subject: 'dec-5', text: q },",
            "  { seq: 4, at: startAt + 4000, kind: 'decide', subject: 'dec-4', text: q },",
            "  { seq: 3, at: startAt + 3000, kind: 'decide', subject: 'dec-3', text: q },",
            "  { seq: 2, at: startAt + 1500, kind: 'decide', subject: 'dec-2', text: q },",
            "  { seq: 1, at: startAt, kind: 'decide', subject: 'dec-1', text: q },",
            "];",
            "const folded = foldHistoryMoments(seven);",
            "const foldedHtml = folded.map((g) => momentGroupHTML(g, null)).join('');",
            "const twoDiff = foldHistoryMoments([",
            "  { seq: 12, at: endAt, kind: 'decide', subject: 'dec-12', text: 'Ship v2 now?' },",
            "  { seq: 11, at: startAt, kind: 'decide', subject: 'dec-11', text: 'Rotate deploy key?' },",
            "]);",
            "const twoDiffHtml = twoDiff.map((g) => momentGroupHTML(g, null)).join('');",
            "const threeAsks = foldHistoryMoments([",
            "  { seq: 23, at: endAt, kind: 'owner.said', subject: 'web/3', ask: 'ask-3', text: 'status?' },",
            "  { seq: 22, at: startAt + 3600, kind: 'owner.said', subject: 'web/2', ask: 'ask-2', text: 'status?' },",
            "  { seq: 21, at: startAt, kind: 'owner.said', subject: 'web/1', ask: 'ask-1', text: 'status?' },",
            "]);",
            "const threeAsksHtml = threeAsks.map((g) => momentGroupHTML(g, null)).join('');",
            "const pr1 = 'reduce: 🐛 a box release counts as a defect only after three tries in a row fail';",
            "const pr2 = 'boat: 🐛 destroy ends once Boat accepts the delete, not when its data is erased';",
            "const prPlain = 'Show failed job reasons';",
            "const prCcUi = 'cc-ui: 🐛 v0.4.4 …';",
            "const prSiteCcUi = 'site: 🔖 cc-ui v0.4.4, whose run block says First 50 calls';",
            "const prMulti = 'web, site: 🐛 stream gzipped per-key view deltas';",
            "const prScoped = 'fix(orca): isolate cursor-local launches per repo and branch';",
            "const prCapFix = 'Fix: a ccx vcs gh read takes a pushed app token until 5 minutes before it expires';",
            "const prRemote = 'cc-remote: ⬆️ hosts pin captain-hook 12.122.6, …';",
            "const prVersion = 'chore: v0.4.4 release';",
            "const prCcu = 'feat: ccu shows live runs';",
            "const prFlag = 'fix: --at accepts unix seconds';",
            "const prBox = 'fix: mac-box reconnects on wake';",
            "const prCi = 'CI: run weekly macOS job';",
            "const prUrl = 'https://github.com/yasyf/cc-unichat/pull/243';",
            "const prNoSpace = 'docs:rule';",
            "const mergedHtml = momentGroupHTML(",
            "  foldHistoryMoments([{ seq: 30, at: endAt, kind: 'merged', subject: 'o/r#9', text: pr1 }])[0],",
            "  null,",
            ");",
            "const urlPrHtml = momentGroupHTML(",
            "  foldHistoryMoments([",
            "    { seq: 31, at: endAt, kind: 'merged', subject: 'yasyf/cc-unichat#243', text: prUrl },",
            "  ])[0],",
            "  null,",
            ");",
            "const spacedRaw = 'Fix\\u202Fccu\\u00A0box repo fetch and error output';",
            "const plainSpaces = plainLabel(spacedRaw);",
            "const spacedRunHtml = momentGroupHTML(",
            "  foldHistoryMoments([",
            "    { seq: 32, at: endAt, kind: 'run.ended', subject: 'run-99', text: spacedRaw },",
            "  ])[0],",
            "  null,",
            ");",
            "view.links['chg-5'] = 'https://github.com/o/e/pull/5';",
            "const weekly = 'Weekly macOS legs on demand + monthly';",
            "const fivePrs = foldHistoryMoments([",
            "  { seq: 55, at: endAt, kind: 'merged', subject: 'o/a#1', text: weekly },",
            "  { seq: 54, at: startAt + 6000, kind: 'merged', subject: 'o/b#2', text: weekly },",
            "  { seq: 53, at: startAt + 4500, kind: 'merged', subject: 'o/c#3', text: weekly },",
            "  { seq: 52, at: startAt + 2000, kind: 'merged', subject: 'o/d#4', text: weekly },",
            "  { seq: 51, at: startAt, kind: 'merged', subject: 'chg-5', text: weekly },",
            "]);",
            "const fivePrsHtml = fivePrs.map((g) => momentGroupHTML(g, null)).join('');",
            "const samePrThree = foldHistoryMoments([",
            "  { seq: 63, at: endAt, kind: 'change.reported', subject: 'o/r#110', text: 'fix: retry flaky test' },",
            "  { seq: 62, at: startAt + 3600, kind: 'change.reported', subject: 'o/r#110', text: 'fix: retry flaky test' },",
            "  { seq: 61, at: startAt, kind: 'change.reported', subject: 'o/r#110', text: 'fix: retry flaky test' },",
            "]);",
            "const samePrThreeHtml = samePrThree.map((g) => momentGroupHTML(g, null)).join('');",
            "const slackAsk = 'Check <https://example.com/docs|the docs> and ' +",
            "  '<https://acme.slack.com/archives/C01234567/p1765277700123456?thread_ts=1&amp;cid=C01234567> ' +",
            "  'with <@U12345> in <#C9876|ops> &amp;amp; <script>alert(1)</script>';",
            "const slackAskHtml = momentGroupHTML(",
            "  foldHistoryMoments([",
            "    { seq: 70, at: endAt, kind: 'owner.said', subject: 'C01234567/1.0', ask: 'ask-70', text: slackAsk },",
            "  ])[0],",
            "  null,",
            ");",
            "const slackAskInline = inline(slackAsk);",
            "const slackAskPlain = plainSlack(slackAsk);",
            "const slackEntitiesOnce = inline('a &amp; b &amp;amp; &lt;b&gt;hi&lt;/b&gt;');",
            "historyRange = {",
            "  from: Date.parse('2026-12-09T07:06:00-08:00') / 1000,",
            "  to: Date.parse('2026-12-10T04:11:00-08:00') / 1000,",
            "  complete: false,",
            "};",
            "const crossDay = historyRangeLabel();",
            "historyRange = { from: startAt, to: endAt, complete: false };",
            "const sameDayToday = historyRangeLabel();",
            "historyRange = {",
            "  from: Date.parse('2026-12-09T07:06:00-08:00') / 1000,",
            "  to: Date.parse('2026-12-09T11:30:00-08:00') / 1000,",
            "  complete: false,",
            "};",
            "const sameDayPrior = historyRangeLabel();",
            "const fetchedUrls = [];",
            "globalThis.fetch = async (url) => {",
            "  fetchedUrls.push(url);",
            "  return {",
            "    ok: true,",
            "    json: async () => ({ kind: 'ask', id: 'ask-15557', title: 'Fix history headings', tasks: [] }),",
            "  };",
            "};",
            "view.tasks['task-23907'] = {",
            "  id: 'task-23907', title: 'Check headings', brief: '', open: false, status: 'done',",
            "  ask: 'ask-15557', runs: [], attempts: [],",
            "};",
            "route = { page: 'item', id: 'task-23907', params: new URLSearchParams() };",
            "location.hash = '#/item/task-23907';",
            "renders = 0;",
            "const beforeAskFetch = itemHTML();",
            "await new Promise((r) => setTimeout(r, 0));",
            "const afterAskFetch = itemHTML();",
            "view.changes['yasyf/daemonkit#76'] = {",
            "  id: 'yasyf/daemonkit#76',",
            "  title: 'ci: weekly macOS legs on demand + monthly',",
            "  status: 'merged',",
            "  url: 'https://github.com/yasyf/daemonkit/pull/76',",
            "  body: '',",
            "};",
            "route = { page: 'item', id: 'yasyf/daemonkit#76', params: new URLSearchParams() };",
            "location.hash = '#/item/yasyf%2Fdaemonkit%2376';",
            "renderPage();",
            "const prItemHeading = patched['#page-heading'];",
            "const prItemScreen = patched['#screen'];",
            "const prItemDoc = docs.get('pr-item-yasyf/daemonkit#76');",
            "const prItemDocTitle = document.title;",
            "view.changes['yasyf/cc-unichat#243'] = {",
            "  id: 'yasyf/cc-unichat#243',",
            "  title: prUrl,",
            "  status: 'merged',",
            "  url: prUrl,",
            "  body: '',",
            "};",
            "route = { page: 'item', id: 'yasyf/cc-unichat#243', params: new URLSearchParams() };",
            "location.hash = '#/item/yasyf%2Fcc-unichat%23243';",
            "renderPage();",
            "const urlPrItemHeading = patched['#page-heading'];",
            "view.changes['yasyf/fusekit#14'] = {",
            "  id: 'yasyf/fusekit#14', repo: 'yasyf/fusekit', title: 'fix: mount', status: 'merged', body: '',",
            "};",
            "view.changes['yasyf/captain-hook#744'] = {",
            "  id: 'yasyf/captain-hook#744', repo: 'yasyf/captain-hook', title: 'fix: hook', status: 'open', body: '',",
            "};",
            "view.lanes = [{ id: 'lane-meta', name: 'System improvements' }];",
            "view.projects = [",
            "  { key: 'cc-ui', name: 'cc-ui', lanes: [] },",
            "  { key: 'Database', name: 'Database', lanes: [] },",
            "  { key: 'ops', name: 'Ops', repo: 'yasyf/cc-ops', lanes: [] },",
            "];",
            "headingNameSet = null;",
            "const headingCases = {",
            "  noNew: headingCase('no new updates, fusekit#14 merged and captain-hook#744 awaiting review'),",
            "  posted: headingCase('posted 5:15 pm status update, all 13 spikes still running'),",
            "  rebased: headingCase('rebased saved-state-guards branch, fixing schema checks…'),",
            "  research: headingCase('research pass confirms k8s PROVEN stands…'),",
            "  ccu: headingCase('Ccu command not found on host'),",
            "  ccUi: headingCase('Cc-ui v0.4.0 task started'),",
            "  captainHook: headingCase('Captain-hook fixes…'),",
            "  fusekitPr: headingCase('fusekit#14 merged'),",
            "  fusekitCap: headingCase('Fusekit checks pass'),",
            "  fusekitLow: headingCase('fusekit checks pass'),",
            "  laneMeta: headingCase('lane-meta to handle…'),",
            "  laneMetaCap: headingCase('Lane-meta to handle…'),",
            "  nbHyphenCap: headingCase('Captain\\u2011hook fixes…'),",
            "  nbHyphenLow: headingCase('cc\\u2011ui v0.4.0 task started'),",
            "  hyphenWord: headingCase('saved-state safeguard…'),",
            "  hyphenWordCap: headingCase('Saved-state safeguard…'),",
            "  version: headingCase('v0.4.4 release'),",
            "  k8s: headingCase('k8s PROVEN stands'),",
            "  underscore: headingCase('foo_bar check'),",
            "  slash: headingCase('src/app.js cleanup'),",
            "  acronym: headingCase('CI failed on main'),",
            "  capProject: headingCase('Database migration failed'),",
            "  lowProject: headingCase('database migration failed'),",
            "  ccx: headingCase('ccx 0.96.51 released'),",
            "  ccxCap: headingCase('Ccx 0.96.51 released'),",
            "  gh: headingCase('gh shim refused…'),",
            "  ghCap: headingCase('Gh shim refused…'),",
            "  jj: headingCase('jj rebase failed'),",
            "  jjCap: headingCase('Jj rebase failed'),",
            "  prTested: headingCase('pr-tested job succeeded'),",
            "  prOpened: headingCase('Pr opened…'),",
            "  ciLow: headingCase('ci failed on main'),",
            "  ghaLow: headingCase('gha runner timed out'),",
            "  apiLow: headingCase('api returned 500'),",
            "  cliLow: headingCase('cli flag added'),",
            "  uiLow: headingCase('ui polish pass'),",
            "  urlLow: headingCase('url parsing fixed'),",
            "  sqlLow: headingCase('sql query slow'),",
            "  jsonLow: headingCase('json schema updated'),",
            "  pdfLow: headingCase('pdf export broken'),",
            "  projectRepo: headingCase('Cc-ops deploy ready'),",
            "};",
            "const headingTaskRow = subjectRow({",
            "  id: 'task-91', title: 'no new updates, fusekit#14 merged and captain-hook#744 awaiting review',",
            "  open: false, status: 'done', attempts: [],",
            "});",
            "const headingDecRow = subjectRow({ id: 'dec-91', title: 'keep lowercase?', status: 'waiting on you' });",
            "const headingRunMoment = momentDisplay({",
            "  seq: 80, at: endAt, kind: 'run.ended', subject: 'run-80',",
            "  text: 'rebased saved-state-guards branch, fixing schema checks…',",
            "});",
            "const headingCcuMoment = momentDisplay({",
            "  seq: 81, at: endAt, kind: 'run.ended', subject: 'run-81',",
            "  text: 'Ccu command not found on host',",
            "});",
            "const headingDecMoment = momentDisplay({",
            "  seq: 82, at: endAt, kind: 'decide', subject: 'dec-82', text: 'keep lowercase?',",
            "});",
            "const headingOwnerMoment = momentDisplay({",
            "  seq: 83, at: endAt, kind: 'owner.said', subject: 'web/83', ask: 'ask-83', text: 'no new updates',",
            "});",
            "view.tasks['task-90'] = {",
            "  id: 'task-90', title: 'posted 5:15 pm status update, all 13 spikes still running',",
            "  brief: '', open: false, status: 'done', ask: null, runs: [], attempts: [],",
            "};",
            "route = { page: 'item', id: 'task-90', params: new URLSearchParams() };",
            "location.hash = '#/item/task-90';",
            "renderPage();",
            "const headingTaskH1 = patched['#page-heading'];",
            "view.runs.push({",
            "  id: 'run-90', role: 'builder', label: 'Builder', summary: 'Captain-hook fixes…',",
            "  about: null, for_title: 'saved-state safeguard…', live: false, status: 'done', result: null,",
            "});",
            "route = { page: 'item', id: 'run-90', params: new URLSearchParams() };",
            "location.hash = '#/item/run-90';",
            "renderPage();",
            "const headingRunH1 = patched['#page-heading'];",
            "const headingCcRunRow = toCcRunRow(view.runs.at(-1));",
            "view.asks['ask-90'] = {",
            "  id: 'ask-90', title: 'research pass confirms k8s PROVEN stands…',",
            "  status: 'working', open: true, tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "};",
            "route = { page: 'item', id: 'ask-90', params: new URLSearchParams() };",
            "location.hash = '#/item/ask-90';",
            "renderPage();",
            "const headingAskH1 = patched['#page-heading'];",
            "view.decisions['dec-90'] = {",
            "  id: 'dec-90', title: 'keep lowercase?', open: true, options: ['Yes', 'No'],",
            "  doc: { title: 'keep lowercase?', blocks: [] },",
            "};",
            "route = { page: 'item', id: 'dec-90', params: new URLSearchParams() };",
            "location.hash = '#/item/dec-90';",
            "renderPage();",
            "const headingDecH1 = patched['#page-heading'];",
            "view.changes = {};",
            "view.lanes = [];",
            "view.priorities = [];",
            "view.projects = [];",
            "moments = [];",
            "headingNameSet = null;",
            "const headingBare = {",
            "  ccUnichat: headingCase('cc-unichat has five open PRs…'),",
            "  ccRemote: headingCase('cc-remote ship 194 marked ready'),",
            "  ccx: headingCase('ccx 0.96.51 released'),",
            "  gh: headingCase('gh shim refused…'),",
            "  prTested: headingCase('pr-tested job succeeded'),",
            "  savedState: headingCase('saved-state safeguard…'),",
            "  savedStateCap: headingCase('Saved-state safeguard…'),",
            "  prOpened: headingCase('Pr opened…'),",
            "  ciFailed: headingCase('ci failed on main'),",
            "};",
            "moments = [",
            "  { seq: 293, at: endAt, kind: 'merged', subject: 'yasyf/cc-unichat#293', text: 'fix: headings' },",
            "];",
            "headingNameSet = null;",
            "const headingFromMoments = {",
            "  ccUnichatCap: headingCase('Cc-unichat renamed to cc-unichat-archive…'),",
            "  ccUnichatNbHyphen: headingCase('Cc\\u2011unichat renamed to cc-unichat-archive…'),",
            "  ccUnichatLow: headingCase('cc-unichat has five open PRs…'),",
            "  ccRemote: headingCase('cc-remote ship 194 marked ready'),",
            "};",
            "view.repos = ['acme/watchman', 'yasyf/dailies', 'yasyf/cc-ui', 'yasyf/captain-hook', 'yasyf/yasyf.com'];",
            "moments = [];",
            "headingNameSet = null;",
            "const headingFromRepos = {",
            "  watchman: headingCase('watchman PR merged'),",
            "  dailies: headingCase('dailies PR merged'),",
            "  ccUiStart: headingCase('Cc-ui v0.4.0 task started'),",
            "  ccUi: headingCase('Cc-ui v0.4.0 task started, cc-slack S7 pending on #541'),",
            "  captainHook: headingCase('Captain-hook 12.122.6 deployed to remote boxes'),",
            "  yasyfCom: headingCase('Yasyf.com deploy ready'),",
            "  followUp: headingCase('Follow-up fix merged'),",
            "};",
            "view.repos = [];",
            "headingNameSet = null;",
            "view.lanes = [{",
            "  id: 'lane-gha', name: 'reduce GHA usage by 90%…', title: 'reduce GHA usage by 90%…', asks: ['ask-gha'],",
            "}];",
            "view.projects = [{ key: 'General', name: 'General', lanes: [{ id: 'lane-gha', asks: ['ask-gha'] }] }];",
            "view.asks['ask-gha'] = {",
            "  id: 'ask-gha', title: 'reduce GHA usage by 90%…', project: 'General', lane: 'lane-gha',",
            "  priorities: [], status: 'working', open: true, tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "};",
            "headingNameSet = null;",
            "route = { page: 'now', id: '', params: new URLSearchParams() };",
            "const laneMapTitle = mapDocument('now').doc.nodes.find((n) => n.name === 'General').nodes[0].name;",
            "route = { page: 'lane', id: 'lane-gha', params: new URLSearchParams() };",
            "const laneScopeTitle = mapDocument('now').doc.name;",
            "route = { page: 'item', id: 'ask-gha', params: new URLSearchParams() };",
            "location.hash = '#/item/ask-gha';",
            "renderPage();",
            "const laneBelongsHtml = patched['#context'];",
            "const prKeepLowerApi = formatPrTitle('fix: api returns 500');",
            "console.log(JSON.stringify({",
            "  taskPageHtml, rowHtml, failedTaskPageHtml, failedTaskRowHtml, askListAttempts,",
            "  pageAttempt: pageRows.rows.b0.tasks[0].attempts[0].reason,",
            "  foldedCount: folded.length, foldedItems: folded[0].items.length, foldedHtml,",
            "  twoDiffCount: twoDiff.length, twoDiffHtml,",
            "  threeAsksHtml,",
            "  prs: {",
            "    pr1: formatPrTitle(pr1),",
            "    pr2: formatPrTitle(pr2),",
            "    plain: formatPrTitle(prPlain),",
            "    ccUi: formatPrTitle(prCcUi),",
            "    siteCcUi: formatPrTitle(prSiteCcUi),",
            "    multi: formatPrTitle(prMulti),",
            "    scoped: formatPrTitle(prScoped),",
            "    capFix: formatPrTitle(prCapFix),",
            "    remote: formatPrTitle(prRemote),",
            "    version: formatPrTitle(prVersion),",
            "    ccu: formatPrTitle(prCcu),",
            "    flag: formatPrTitle(prFlag),",
            "    box: formatPrTitle(prBox),",
            "    ci: formatPrTitle(prCi),",
            "    url: formatPrTitle(prUrl),",
            "    noSpace: formatPrTitle(prNoSpace),",
            "    apiLower: prKeepLowerApi,",
            "  },",
            "  mergedHtml, urlPrHtml, plainSpaces, spacedRunHtml, fivePrsHtml, samePrThreeHtml,",
            "  slackAskHtml, slackAskInline, slackAskPlain, slackEntitiesOnce,",
            "  ranges: { crossDay, sameDayToday, sameDayPrior },",
            "  fetchedUrls, renders, beforeAskFetch, afterAskFetch,",
            "  prItemHeading, prItemScreen, prItemDoc, prItemDocTitle, urlPrItemHeading,",
            "  headingCases, headingTaskRow, headingDecRow,",
            "  headingRunMoment, headingCcuMoment, headingDecMoment, headingOwnerMoment,",
            "  headingTaskH1, headingRunH1, headingCcRunRow, headingAskH1, headingDecH1,",
            "  headingBare, headingFromMoments, headingFromRepos, laneMapTitle, laneScopeTitle, laneBelongsHtml,",
            "}));",
        ]
    )
    proc = subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)

    bare = (
        '<p class="attempt-note"><span class="status-dot failed"></span>'
        '<span><a href="#/item/run-1">Earlier attempt failed</a> · Builder</span></p>'
    )
    with_reason = (
        '<p class="attempt-note"><span class="status-dot failed"></span>'
        '<span><a href="#/item/run-2">Earlier attempt failed</a> · Builder: Ref not found</span></p>'
    )
    dl_raw = "Downloading cpython-3.14.7-linux-x86_64-gnu (download) (34.6MiB)"
    progress_attempt = (
        '<p class="attempt-note"><span class="status-dot failed"></span>'
        '<span><a href="#/item/run-6">Earlier attempt failed</a> · Builder</span></p>'
        f'<details class="error-fold" data-key="err-task-63748-att-5">'
        f'<summary>Details</summary><pre class="error-raw">{dl_raw}</pre></details>'
    )
    assert bare in got["taskPageHtml"] and "Builder:</span>" not in got["taskPageHtml"]
    assert with_reason in got["taskPageHtml"]
    assert progress_attempt in got["taskPageHtml"]
    assert bare in got["rowHtml"] and "Builder:</span>" not in got["rowHtml"]
    assert with_reason in got["rowHtml"]
    assert progress_attempt in got["rowHtml"]
    failed_fold = (
        '<details class="error-fold" data-key="err-task-65400">'
        '<summary>Details</summary><pre class="error-raw">Testing archive of cd81809d…</pre></details>'
    )
    assert "work-note failed" not in got["failedTaskPageHtml"] and failed_fold in got["failedTaskPageHtml"]
    assert "work-note failed" not in got["failedTaskRowHtml"] and failed_fold in got["failedTaskRowHtml"]
    assert got["askListAttempts"] == [
        "Failed",
        "Failed: Ref not found",
        "Stopped responding",
        "Couldn't start",
        "Couldn't start: no box",
        "Failed",
    ]
    assert got["pageAttempt"] == "Failed"

    escaped_q = "Pay for cc-unichat&#39;s CI past the free minutes, or run it elsewhere?"
    assert got["foldedCount"] == 1 and got["foldedItems"] == 7
    assert got["foldedHtml"].count(escaped_q) == 1
    assert f'<div class="moment-text"><a href="#/item/dec-7">{escaped_q}</a></div>' in got["foldedHtml"]
    assert "<summary>asked 7 times · 12:34 AM – 2:44 AM</summary>" in got["foldedHtml"]
    for i in range(1, 8):
        assert f'href="#/item/dec-{i}"' in got["foldedHtml"]
    assert got["twoDiffCount"] == 2 and "moment-fold" not in got["twoDiffHtml"]
    assert "Ship v2 now?" in got["twoDiffHtml"] and "Rotate deploy key?" in got["twoDiffHtml"]
    assert '<div class="moment-text"><a href="#/item/ask-3">status?</a></div>' in got["threeAsksHtml"]
    assert "<summary>3 times · 12:34 AM – 2:44 AM</summary>" in got["threeAsksHtml"]

    assert got["prs"] == {
        "pr1": "A box release counts as a defect only after three tries in a row fail",
        "pr2": "Destroy ends once Boat accepts the delete, not when its data is erased",
        "plain": "Show failed job reasons",
        "ccUi": "cc-ui: v0.4.4 …",
        "siteCcUi": "cc-ui v0.4.4, whose run block says First 50 calls",
        "multi": "Stream gzipped per-key view deltas",
        "scoped": "Isolate cursor-local launches per repo and branch",
        "capFix": "A ccx vcs gh read takes a pushed app token until 5 minutes before it expires",
        "remote": "cc-remote: hosts pin captain-hook 12.122.6, …",
        "version": "v0.4.4 release",
        "ccu": "ccu shows live runs",
        "flag": "--at accepts unix seconds",
        "box": "mac-box reconnects on wake",
        "ci": "Run weekly macOS job",
        "url": "yasyf/cc-unichat#243",
        "noSpace": "docs:rule",
        "apiLower": "api returns 500",
    }
    assert (
        '<a href="#/item/o%2Fr%239" '
        'title="reduce: 🐛 a box release counts as a defect only after three tries in a row fail">'
        "A box release counts as a defect only after three tries in a row fail</a>"
    ) in got["mergedHtml"]
    assert (
        '<a href="#/item/yasyf%2Fcc-unichat%23243" '
        'title="https://github.com/yasyf/cc-unichat/pull/243">'
        "yasyf/cc-unichat#243</a>"
    ) in got["urlPrHtml"]
    assert got["plainSpaces"] == "Fix ccu box repo fetch and error output"
    assert "Fix ccu box repo fetch and error output" in got["spacedRunHtml"]
    assert "\u202f" not in got["spacedRunHtml"] and "\u00a0" not in got["spacedRunHtml"]

    assert (
        '<div class="moment-text">'
        '<a href="#/item/o%2Fa%231" title="Weekly macOS legs on demand + monthly">'
        "Weekly macOS legs on demand + monthly</a></div>"
    ) in got["fivePrsHtml"]
    assert "<summary>5 PRs · 12:34 AM – 2:44 AM</summary>" in got["fivePrsHtml"]
    for href, label in (
        ("#/item/o%2Fa%231", "o/a#1"),
        ("#/item/o%2Fb%232", "o/b#2"),
        ("#/item/o%2Fc%233", "o/c#3"),
        ("#/item/o%2Fd%234", "o/d#4"),
        ("#/item/chg-5", "o/e#5"),
    ):
        assert (
            f'<a href="{href}" class="moment-fold-link" title="Weekly macOS legs on demand + monthly">{label}</a>'
        ) in got["fivePrsHtml"]
    assert '<span class="moment-fold-meta">2:44 AM</span>' in got["fivePrsHtml"]

    assert (
        '<div class="moment-text"><a href="#/item/o%2Fr%23110" title="fix: retry flaky test">Retry flaky test</a></div>'
    ) in got["samePrThreeHtml"]
    assert "<summary>3 times · 12:34 AM – 2:44 AM</summary>" in got["samePrThreeHtml"]
    assert ">o/r#110</a>" not in got["samePrThreeHtml"]
    assert ('<a href="#/item/o%2Fr%23110" class="moment-fold-link" title="fix: retry flaky test">2:44 AM</a>') in got[
        "samePrThreeHtml"
    ]

    expected_slack = (
        'Check <a href="https://example.com/docs" target="_blank" rel="noopener noreferrer">the docs</a> and '
        '<a href="https://acme.slack.com/archives/C01234567/p1765277700123456?thread_ts=1&amp;cid=C01234567" '
        'target="_blank" rel="noopener noreferrer">acme.slack.com/archives/C01234567/p176527…</a> '
        "with @U12345 in #ops &amp;amp; &lt;script&gt;alert(1)&lt;/script&gt;"
    )
    assert got["slackAskInline"] == expected_slack
    assert (
        '<span class="moment-kind"><a href="#/item/ask-70">You asked</a></span>'
        f'<div class="moment-text">{expected_slack}</div>'
    ) in got["slackAskHtml"]
    assert got["slackAskPlain"] == (
        "Check the docs and acme.slack.com/archives/C01234567/p176527… "
        "with @U12345 in #ops &amp; <script>alert(1)</script>"
    )
    assert got["slackEntitiesOnce"] == "a &amp; b &amp;amp; &lt;b&gt;hi&lt;/b&gt;"

    assert got["ranges"] == {
        "crossDay": "Dec 9, 7:06 AM – Dec 10, 4:11 AM",
        "sameDayToday": "12:34 AM – 2:44 AM",
        "sameDayPrior": "Dec 9, 7:06 AM – 11:30 AM",
    }

    assert got["fetchedUrls"] == ["/api/item/ask-15557"]
    assert got["renders"] == 1
    assert "ask-15557" not in got["beforeAskFetch"]
    assert (
        '<section class="related-items"><h3 class="eyebrow">The original ask</h3>'
        '<a href="#/item/ask-15557" class="related-row">'
        '<span>Fix history headings</span><span class="muted">Ask ↗</span></a></section>'
    ) in got["afterAskFetch"]
    assert ">ask-15557<" not in got["afterAskFetch"]
    assert (
        '<h1 tabindex="-1" title="ci: weekly macOS legs on demand + monthly">Weekly macOS legs on demand + monthly</h1>'
    ) in got["prItemHeading"]
    assert got["prItemDocTitle"] == "Weekly macOS legs on demand + monthly"
    assert (
        '<cc-page headless class="doc-page pr-card-page" data-doc="pr-item-yasyf/daemonkit#76"' in got["prItemScreen"]
    )
    assert got["prItemDoc"]["blocks"][0]["kind"] == "change"
    assert got["prItemDoc"]["blocks"][0]["url"] == "https://github.com/yasyf/daemonkit/pull/76"
    assert got["prItemDoc"]["blocks"][0]["status"] == "merged"
    assert ('<h1 tabindex="-1" title="https://github.com/yasyf/cc-unichat/pull/243">yasyf/cc-unichat#243</h1>') in got[
        "urlPrItemHeading"
    ]

    assert got["headingCases"] == {
        "noNew": "No new updates, fusekit#14 merged and captain-hook#744 awaiting review",
        "posted": "Posted 5:15 pm status update, all 13 spikes still running",
        "rebased": "Rebased saved-state-guards branch, fixing schema checks…",
        "research": "Research pass confirms k8s PROVEN stands…",
        "ccu": "ccu command not found on host",
        "ccUi": "cc-ui v0.4.0 task started",
        "captainHook": "captain-hook fixes…",
        "fusekitPr": "fusekit#14 merged",
        "fusekitCap": "Fusekit checks pass",
        "fusekitLow": "Fusekit checks pass",
        "laneMeta": "lane-meta to handle…",
        "laneMetaCap": "lane-meta to handle…",
        "nbHyphenCap": "captain-hook fixes…",
        "nbHyphenLow": "cc-ui v0.4.0 task started",
        "hyphenWord": "saved-state safeguard…",
        "hyphenWordCap": "Saved-state safeguard…",
        "version": "v0.4.4 release",
        "k8s": "k8s PROVEN stands",
        "underscore": "foo_bar check",
        "slash": "src/app.js cleanup",
        "acronym": "CI failed on main",
        "capProject": "Database migration failed",
        "lowProject": "Database migration failed",
        "ccx": "ccx 0.96.51 released",
        "ccxCap": "ccx 0.96.51 released",
        "gh": "gh shim refused…",
        "ghCap": "gh shim refused…",
        "jj": "jj rebase failed",
        "jjCap": "jj rebase failed",
        "prTested": "pr-tested job succeeded",
        "prOpened": "PR opened…",
        "ciLow": "CI failed on main",
        "ghaLow": "GHA runner timed out",
        "apiLow": "API returned 500",
        "cliLow": "CLI flag added",
        "uiLow": "UI polish pass",
        "urlLow": "URL parsing fixed",
        "sqlLow": "SQL query slow",
        "jsonLow": "JSON schema updated",
        "pdfLow": "PDF export broken",
        "projectRepo": "cc-ops deploy ready",
    }
    assert "No new updates, fusekit#14 merged and captain-hook#744 awaiting review" in got["headingTaskRow"]
    assert "keep lowercase?" in got["headingDecRow"]
    assert got["headingRunMoment"]["text"] == "Rebased saved-state-guards branch, fixing schema checks…"
    assert got["headingCcuMoment"]["text"] == "ccu command not found on host"
    assert got["headingDecMoment"]["text"] == "keep lowercase?"
    assert got["headingOwnerMoment"]["text"] == "no new updates"
    assert '<h1 tabindex="-1">Posted 5:15 pm status update, all 13 spikes still running</h1>' in got["headingTaskH1"]
    assert '<h1 tabindex="-1">captain-hook fixes…</h1>' in got["headingRunH1"]
    assert got["headingCcRunRow"]["title"] == "captain-hook fixes…"
    assert got["headingCcRunRow"]["about"] == "saved-state safeguard…"
    assert '<h1 tabindex="-1">Research pass confirms k8s PROVEN stands…</h1>' in got["headingAskH1"]
    assert '<h1 tabindex="-1">keep lowercase?</h1>' in got["headingDecH1"]
    assert got["headingBare"] == {
        "ccUnichat": "cc-unichat has five open PRs…",
        "ccRemote": "cc-remote ship 194 marked ready",
        "ccx": "ccx 0.96.51 released",
        "gh": "gh shim refused…",
        "prTested": "pr-tested job succeeded",
        "savedState": "saved-state safeguard…",
        "savedStateCap": "Saved-state safeguard…",
        "prOpened": "PR opened…",
        "ciFailed": "CI failed on main",
    }
    assert got["headingFromMoments"] == {
        "ccUnichatCap": "cc-unichat renamed to cc-unichat-archive…",
        "ccUnichatNbHyphen": "cc-unichat renamed to cc-unichat-archive…",
        "ccUnichatLow": "cc-unichat has five open PRs…",
        "ccRemote": "cc-remote ship 194 marked ready",
    }
    assert got["headingFromRepos"] == {
        "watchman": "Watchman PR merged",
        "dailies": "Dailies PR merged",
        "ccUiStart": "cc-ui v0.4.0 task started",
        "ccUi": "cc-ui v0.4.0 task started, cc-slack S7 pending on #541",
        "captainHook": "captain-hook 12.122.6 deployed to remote boxes",
        "yasyfCom": "yasyf.com deploy ready",
        "followUp": "Follow-up fix merged",
    }
    assert got["laneMapTitle"] == "Reduce GHA usage by 90%…"
    assert got["laneScopeTitle"] == "Reduce GHA usage by 90%…"
    assert "<span>Reduce GHA usage by 90%…</span>" in got["laneBelongsHtml"]
    assert ">reduce GHA usage by 90%…<" not in got["laneBelongsHtml"]


def test_project_repos_includes_closed_and_merged_changes() -> None:
    story = built(verdict="green")
    story("change.reported", "yasyf/cc-ui#1", run="run-3", head=H1)
    story("change.read", "yasyf/cc-ui#1", asked=H1, head=H1, **(READ | {"state": "merged"}))
    story("change.reported", "yasyf/captain-hook#2", run="run-3", head=H1)
    story("change.read", "yasyf/captain-hook#2", asked=H1, head=H1, **(READ | {"state": "closed"}))
    story("change.reported", "yasyf/captain-hook#3", run="run-3", head=H1)
    story("change.read", "yasyf/captain-hook#3", asked=H1, head=H1, **(READ | {"state": "merged"}))
    view = web.project(story.state, 0.0)
    assert list(view["changes"]) == [PR]
    assert view["repos"] == ["o/r", "yasyf/captain-hook", "yasyf/cc-ui"]


def test_site_finished_test_work_leaves_now_and_history() -> None:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        body = site.split(prefix, 1)[1].split("\n}\n", 1)[0]
        return f"{prefix}{body}\n}}"

    helpers = "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0]
    lookups = "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0]
    humanizers = "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0]
    script = "\n".join(
        [
            "let view = {",
            "  zone: 'America/Los_Angeles',",
            "  cost: { day: '2026-12-10' },",
            "  links: {}, tasks: {}, changes: {}, decisions: {}, runs: [], pages: {},",
            "  citations: {}, queue: [], priorities: [],",
            "  lanes: [",
            "    { id: 'lane-live', name: 'Live checks', title: 'Live checks',",
            "      asks: ['ask-closed', 'ask-words-closed', 'ask-open', 'ask-sched'] },",
            "    { id: 'lane-closed-test', name: 'Test: how a run claims a host',",
            "      title: 'Test: how a run claims a host', asks: [] },",
            "    { id: 'lane-ops-real', name: 'Build cache', title: 'Build cache', asks: [] },",
            "    { id: 'lane-ops-test', name: 'Test – host claim', title: 'Test – host claim', asks: [] },",
            "  ],",
            "  projects: [",
            "    { key: 'General', name: 'General', lanes: [",
            "      { id: 'lane-live', asks: ['ask-closed', 'ask-words-closed', 'ask-open', 'ask-sched'] },",
            "      { id: 'lane-closed-test', asks: [] },",
            "    ] },",
            "    { key: 'Ops', name: 'Ops', lanes: [",
            "      { id: 'lane-ops-real', asks: [] },",
            "      { id: 'lane-ops-test', asks: [] },",
            "    ] },",
            "  ],",
            "  asks: {",
            "    'ask-closed': {",
            "      id: 'ask-closed', title: 'Test: how a run claims a host', project: 'General',",
            "      lane: 'lane-live', priorities: [], status: 'done', open: false,",
            "      tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "    },",
            "    'ask-words-closed': {",
            "      id: 'ask-words-closed', title: 'Host claim check', words: 'Test - claim a host',",
            "      project: 'General', lane: 'lane-live', priorities: [], status: 'done', open: false,",
            "      tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "    },",
            "    'ask-open': {",
            "      id: 'ask-open', title: 'Test: live step check', project: 'General',",
            "      lane: 'lane-live', priorities: [], status: 'working', open: true,",
            "      tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "    },",
            "    'ask-sched': {",
            "      id: 'ask-sched', title: 'Test schedules would have cut runner usage', project: 'General',",
            "      lane: 'lane-live', priorities: [], status: 'done', open: false,",
            "      tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "    },",
            "  },",
            "};",
            "let moments = [];",
            "const route = { page: 'now', id: '', params: new URLSearchParams() };",
            "const location = { hash: '#/now' };",
            "const lastRunProgress = new Map();",
            "const lastTaskProgress = new Map();",
            "const expandedHeadings = new Set();",
            "const wordsDisclosure = () => '';",
            "const pageLabel = (p) => p.title;",
            "const markdown = () => '';",
            helpers,
            lookups,
            humanizers,
            *(
                fn(name)
                for name in (
                    "safeHref",
                    "link",
                    "token",
                    "decodeSlack",
                    "shortUrl",
                    "slackLink",
                    "plainSlack",
                    "inline",
                    "formatWhen",
                    "formatTimeRange",
                    "answeredText",
                    "subjectRow",
                    "collectionName",
                    "projectFor",
                    "scopeAsks",
                    "taskCounts",
                    "countScopeText",
                    "progressRing",
                    "askSummaryHTML",
                    "laneDisplayTitle",
                    "laneCardHTML",
                    "projectLanesHTML",
                    "nowHTML",
                    "shouldShowMap",
                    "mapHTML",
                    "mapDocument",
                    "humanizeMoments",
                    "isFinishedTestMoment",
                    "mergeMoments",
                )
            ),
            "headingNameSet = null;",
            "const nowHtml = nowHTML();",
            "const mapDoc = mapDocument('now').doc;",
            "const walkNames = (list) => list.flatMap((n) => [n.name, ...walkNames(n.nodes ?? [])]);",
            "const mapNames = walkNames(mapDoc.nodes);",
            "const opsNode = mapDoc.nodes.find((n) => n.name === 'Ops');",
            "const rawMoments = [",
            "  { seq: 1, at: 100, kind: 'run.ended', subject: 'run-1', ask: 'ask-closed',",
            "    for_title: 'Test: how a run claims a host', text: 'Finished run' },",
            "  { seq: 2, at: 200, kind: 'run.ended', subject: 'run-2', ask: 'ask-open',",
            "    for_title: 'Test: live step check', text: 'Live run' },",
            "  { seq: 3, at: 300, kind: 'run.ended', subject: 'run-3', ask: 'ask-ord',",
            "    for_title: 'Ship v2', text: 'Ordinary work' },",
            "  { seq: 4, at: 400, kind: 'decide', label: 'Decision opened', subject: 'dec-4',",
            "    ask: 'ask-gone', text: 'Test: confirm probe' },",
            "  { seq: 5, at: 500, kind: 'decision.answered', label: 'You decided', subject: 'dec-5',",
            "    ask: 'ask-gone', text: 'Test – confirm probe: Yes' },",
            "  { seq: 6, at: 600, kind: 'decide', label: 'Decision opened', subject: 'dec-6',",
            "    ask: 'ask-open', text: 'Test: live decision' },",
            "  { seq: 7, at: 700, kind: 'run.ended', subject: 'run-7', ask: 'ask-sched',",
            "    for_title: 'Test schedules would have cut runner usage', text: 'Cut usage' },",
            "];",
            "const loaded = mergeMoments([], humanizeMoments(rawMoments));",
            "view.asks['ask-open'].open = false;",
            "headingNameSet = null;",
            "const afterClose = mergeMoments(loaded, []);",
            "console.log(JSON.stringify({",
            "  nowHtml,",
            "  mapNames,",
            "  opsRole: opsNode?.role ?? null,",
            "  loadedSeqs: loaded.map((m) => m.seq),",
            "  afterCloseSeqs: afterClose.map((m) => m.seq),",
            "}));",
        ]
    )
    proc = subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)
    assert "Test: how a run claims a host" not in got["nowHtml"]
    assert "Host claim check" not in got["nowHtml"]
    assert "Test: live step check" in got["nowHtml"]
    assert "Test schedules would have cut runner usage" in got["nowHtml"]
    assert "Test – host claim" not in got["nowHtml"]
    assert "1 workstream" in got["nowHtml"] and "2 workstreams" not in got["nowHtml"]
    assert "Test: how a run claims a host" not in got["mapNames"]
    assert "Host claim check" not in got["mapNames"]
    assert "Test: live step check" in got["mapNames"]
    assert "Test schedules would have cut runner usage" in got["mapNames"]
    assert "Test – host claim" not in got["mapNames"]
    assert got["opsRole"] == "1 workstream"
    assert got["loadedSeqs"] == [2, 3, 6, 7]
    assert got["afterCloseSeqs"] == [3, 7]


def test_site_finished_proof_lane_leaves_now() -> None:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        body = site.split(prefix, 1)[1].split("\n}\n", 1)[0]
        return f"{prefix}{body}\n}}"

    helpers = "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0]
    lookups = "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0]
    humanizers = "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0]
    script = "\n".join(
        [
            "let view = {",
            "  zone: 'America/Los_Angeles',",
            "  cost: { day: '2026-12-10' },",
            "  links: {}, tasks: {}, changes: {}, decisions: {}, runs: [], pages: {},",
            "  citations: {}, queue: [], priorities: [],",
            "  lanes: [",
            "    { id: 'ccu-proof', name: 'Operator check of ccu task completed',",
            "      title: 'Operator check of ccu task completed', asks: ['ask-73400'] },",
            "    { id: 'lane-gha', name: 'Cut GHA minutes', title: 'Cut GHA minutes', asks: ['ask-gha'] },",
            "  ],",
            "  projects: [",
            "    { key: 'Your asks', name: 'Your asks', lanes: [",
            "      { id: 'ccu-proof', asks: ['ask-73400'] },",
            "      { id: 'lane-gha', asks: ['ask-gha'] },",
            "    ] },",
            "  ],",
            "  asks: {",
            "    'ask-73400': {",
            "      id: 'ask-73400', title: 'Operator check of ccu task completed', project: 'Your asks',",
            "      lane: 'ccu-proof', priorities: [], status: 'done', open: false,",
            "      tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "    },",
            "    'ask-gha': {",
            "      id: 'ask-gha', title: 'Cut GHA minutes', project: 'Your asks',",
            "      lane: 'lane-gha', priorities: [], status: 'working', open: true,",
            "      tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "    },",
            "  },",
            "};",
            "let moments = [];",
            "const route = { page: 'now', id: '', params: new URLSearchParams() };",
            "const location = { hash: '#/now' };",
            "const lastRunProgress = new Map();",
            "const lastTaskProgress = new Map();",
            "const expandedHeadings = new Set();",
            "const wordsDisclosure = () => '';",
            "const pageLabel = (p) => p.title;",
            "const markdown = () => '';",
            helpers,
            lookups,
            humanizers,
            *(
                fn(name)
                for name in (
                    "safeHref",
                    "link",
                    "token",
                    "decodeSlack",
                    "shortUrl",
                    "slackLink",
                    "plainSlack",
                    "inline",
                    "formatWhen",
                    "formatTimeRange",
                    "answeredText",
                    "subjectRow",
                    "collectionName",
                    "projectFor",
                    "scopeAsks",
                    "taskCounts",
                    "countScopeText",
                    "progressRing",
                    "askSummaryHTML",
                    "laneDisplayTitle",
                    "laneCardHTML",
                    "projectLanesHTML",
                    "nowHTML",
                    "shouldShowMap",
                    "mapHTML",
                    "mapDocument",
                    "humanizeMoments",
                    "isFinishedTestMoment",
                    "mergeMoments",
                )
            ),
            "const walkNames = (list) => list.flatMap((n) => [n.name, ...walkNames(n.nodes ?? [])]);",
            "headingNameSet = null;",
            "const nowClosed = nowHTML();",
            "const mapClosed = mapDocument('now').doc;",
            "const closedRole = mapClosed.nodes.find((n) => n.name === 'Your asks')?.role ?? null;",
            "const closedHistory = mergeMoments([], humanizeMoments([",
            "  { seq: 10, at: 100, kind: 'run.ended', subject: 'run-10', ask: 'ask-73400',",
            "    for_title: 'Operator check of ccu task completed', text: 'Proof done' },",
            "]));",
            "view.projects[0].lanes[0].asks = [];",
            "view.lanes[0].asks = [];",
            "delete view.asks['ask-73400'];",
            "headingNameSet = null;",
            "const nowPruned = nowHTML();",
            "const mapPruned = mapDocument('now').doc;",
            "const prunedRole = mapPruned.nodes.find((n) => n.name === 'Your asks')?.role ?? null;",
            "view.asks['ask-73400'] = {",
            "  id: 'ask-73400', title: 'Operator check of ccu task completed', project: 'Your asks',",
            "  lane: 'ccu-proof', priorities: [], status: 'working', open: true,",
            "  tasks: [], posts: [], changes: [], decisions: [], on: [],",
            "};",
            "view.projects[0].lanes[0].asks = ['ask-73400'];",
            "view.lanes[0].asks = ['ask-73400'];",
            "headingNameSet = null;",
            "const nowOpen = nowHTML();",
            "const mapOpen = mapDocument('now').doc;",
            "const openRole = mapOpen.nodes.find((n) => n.name === 'Your asks')?.role ?? null;",
            "console.log(JSON.stringify({",
            "  nowClosed,",
            "  closedMapNames: walkNames(mapClosed.nodes),",
            "  closedRole,",
            "  closedHistorySeqs: closedHistory.map((m) => m.seq),",
            "  nowPruned,",
            "  prunedMapNames: walkNames(mapPruned.nodes),",
            "  prunedRole,",
            "  nowOpen,",
            "  openMapNames: walkNames(mapOpen.nodes),",
            "  openRole,",
            "}));",
        ]
    )
    proc = subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)
    assert "Operator check of ccu task completed" not in got["nowClosed"]
    assert "Cut GHA minutes" in got["nowClosed"]
    assert "Operator check of ccu task completed" not in got["closedMapNames"]
    assert "Cut GHA minutes" in got["closedMapNames"]
    assert got["closedRole"] == "1 workstream"
    assert got["closedHistorySeqs"] == [10]
    assert "Operator check of ccu task completed" not in got["nowPruned"]
    assert "Operator check of ccu task completed" not in got["prunedMapNames"]
    assert got["prunedRole"] == "1 workstream"
    assert "Operator check of ccu task completed" in got["nowOpen"]
    assert "Operator check of ccu task completed" in got["openMapNames"]
    assert got["openRole"] == "2 workstreams"


def test_site_post_titles_and_progress_word_clip() -> None:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        body = site.split(prefix, 1)[1].split("\n}\n", 1)[0]
        return f"{prefix}{body}\n}}"

    helpers = "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0]
    lookups = "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0]
    humanizers = "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0]
    long_step = (
        "Checked claim, renew, liveness, and release across run.py and hosts.py; "
        "heartbeat only tracks whether the process is alive and never renews a host lease "
        'because for recovery the only "lease" is a 120 s retry de'
    )
    assert len(long_step) == 210
    short_step = "Read the claim, renew, liveness and release code paths in run.py"
    boundary_step = "a" * 90 + " " + "b" * 9 + " tail"
    script = "\n".join(
        [
            "let view = {",
            "  zone: 'America/Los_Angeles',",
            "  cost: { day: '2026-12-10' },",
            "  links: {}, tasks: {}, changes: {}, decisions: {}, runs: [], pages: {},",
            "  citations: {}, queue: [], lanes: [], priorities: [], projects: [],",
            "  asks: {",
            "    'ask-78496': {",
            "      id: 'ask-78496', title: 'How does heartbeat interact with host leases?',",
            "      status: 'done', open: true, tasks: [], changes: [], decisions: [], on: [],",
            "      posts: [",
            "        { id: 'post-old', at: 1000, doc: {",
            "          title: 'Started tracing heartbeat and host lease code',",
            "          blocks: [{ kind: 'text', text: 'Checking run.py and hosts.py.' }],",
            "        } },",
            "        { id: 'post-lead', at: 1010, doc: {",
            '          title: "A heartbeat tracks the run; it doesn\'t renew a host lease",',
            "          blocks: [{ kind: 'visual', visual: 'mermaid', source: 'graph LR\\nA-->B',",
            "            caption: 'Run lifecycle' }],",
            "        } },",
            "      ],",
            "    },",
            "    'ask-reply': {",
            "      id: 'ask-reply', about: 'ask-78496', words: 'Does restart renew it?',",
            "      status: 'done', open: true, tasks: [], changes: [], decisions: [], on: [],",
            "      posts: [",
            "        { id: 'post-thread', at: 1020, doc: {",
            "          title: 'Restart claims a fresh host instead',",
            "          blocks: [{ kind: 'text', text: 'A new run picks an idle host.' }],",
            "        } },",
            "      ],",
            "    },",
            "    'ask-same': {",
            "      id: 'ask-same', title: \"A heartbeat tracks the run; it doesn't renew a host lease\",",
            "      status: 'done', open: true, tasks: [], changes: [], decisions: [], on: [],",
            "      posts: [",
            "        { id: 'post-same', at: 1030, doc: {",
            '          title: "A heartbeat tracks the run; it doesn\'t renew a host lease",',
            "          blocks: [{ kind: 'visual', visual: 'mermaid', source: 'graph LR\\nA-->B',",
            "            caption: 'Run lifecycle' }],",
            "        } },",
            "      ],",
            "    },",
            "  },",
            "};",
            "let moments = [];",
            "let route = { page: 'item', id: 'ask-78496', params: new URLSearchParams() };",
            "const location = { hash: '#/item/ask-78496' };",
            "const lastRunProgress = new Map();",
            "const lastTaskProgress = new Map();",
            "const drafts = new Map();",
            "const composers = new Set();",
            "const expandedUpdates = new Set();",
            "const receipts = new Map();",
            "const docs = new Map();",
            f"const {{ diagram, hosted }} = await import({json.dumps((web.SITE / 'kinds.js').resolve().as_uri())});",
            "const fetchItem = () => {};",
            "const wordsDisclosure = () => '';",
            "const askLeadPage = () => null;",
            "const pageLabel = (p) => p.title;",
            helpers,
            lookups,
            humanizers,
            *(
                fn(name)
                for name in (
                    "safeHref",
                    "link",
                    "token",
                    "decodeSlack",
                    "shortUrl",
                    "slackLink",
                    "plainSlack",
                    "inline",
                    "docPage",
                    "postPage",
                    "prose",
                    "drawn",
                    "formatWhen",
                    "composer",
                    "thread",
                    "subject",
                    "guessKind",
                    "relatedItems",
                    "itemHTML",
                )
            ),
            "headingNameSet = null;",
            "const askHtml = itemHTML();",
            "const leadDoc = docs.get('post-post-lead');",
            "const drawnLeadBlocks = leadDoc.blocks.flatMap(drawn);",
            "const emptyDocHtml = docPage({ blocks: [{ kind: 'text', text: '   \\n' }] }, 'empty-doc');",
            "const fenceDocHtml = docPage({ blocks: [",
            "  { kind: 'story', happened: 'H', matters: 'M' },",
            "  { kind: 'text', text: 'Intro\\n```mermaid\\nflowchart LR\\nA-->B\\n```\\nOutro' },",
            "  { kind: 'options', options: [{ label: 'A' }, { label: 'B' }] },",
            "] }, 'fence-doc', { choices: false });",
            "const drawnFenceBlocks = docs.get('fence-doc').blocks.flatMap(drawn);",
            "route = { page: 'item', id: 'ask-same', params: new URLSearchParams() };",
            "const sameHtml = itemHTML();",
            "const nonPostHtml = docPage(",
            "  { title: 'Decision headline', blocks: [{ kind: 'text', text: 'Details.' }] },",
            "  'story-dec-1',",
            "  { choices: false },",
            ");",
            f"const longIn = {json.dumps(long_step)};",
            f"const shortIn = {json.dumps(short_step)};",
            f"const boundaryIn = {json.dumps(boundary_step)};",
            "console.log(JSON.stringify({",
            "  askHtml,",
            "  drawnLeadBlocks,",
            "  emptyDocHtml,",
            "  fenceDocHtml,",
            "  drawnFenceBlocks,",
            "  sameHtml,",
            "  nonPostHtml,",
            "  clipped: humanizeProgress(longIn),",
            "  shortOut: humanizeProgress(shortIn),",
            "  boundaryOut: humanizeProgress(boundaryIn),",
            "}));",
        ]
    )
    proc = subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)

    headline = "A heartbeat tracks the run; it doesn&#39;t renew a host lease"
    lead_heading = f'<p class="post-title">{headline}</p>'
    assert got["askHtml"].count(headline) == 1
    assert lead_heading in got["askHtml"]
    assert got["askHtml"].index(lead_heading) < got["askHtml"].index('data-doc="post-post-lead"')
    assert got["drawnLeadBlocks"] == [
        {"kind": "diagram", "format": "mermaid", "source": "graph LR\nA-->B", "caption": "Run lifecycle"}
    ]
    assert got["emptyDocHtml"] == ""
    assert 'data-doc="fence-doc"' in got["fenceDocHtml"]
    assert got["drawnFenceBlocks"] == [
        {"kind": "story", "happened": "H", "matters": "M"},
        {"kind": "text", "text": "Intro\n"},
        {"kind": "diagram", "format": "mermaid", "source": "flowchart LR\nA-->B"},
        {"kind": "text", "text": "\nOutro"},
    ]
    assert '<p class="post-title">Started tracing heartbeat and host lease code</p>' in got["askHtml"]
    assert got["askHtml"].index('<p class="post-title">Started tracing heartbeat and host lease code</p>') < got[
        "askHtml"
    ].index('data-doc="post-post-old"')
    assert '<p class="post-title">Restart claims a fresh host instead</p>' in got["askHtml"]
    assert got["askHtml"].index('<p class="post-title">Restart claims a fresh host instead</p>') < got["askHtml"].index(
        'data-doc="thread-post-thread"'
    )
    assert "post-title" not in got["sameHtml"] and headline not in got["sameHtml"]
    assert 'data-doc="post-post-same"' in got["sameHtml"]
    assert "post-title" not in got["nonPostHtml"] and "Decision headline" not in got["nonPostHtml"]
    assert "headless" in got["nonPostHtml"]

    clipped = got["clipped"]
    assert len(clipped) <= 101 and clipped.endswith("…")
    prefix = clipped[:-1]
    assert long_step.startswith(prefix) and long_step[len(prefix)] == " "
    assert got["shortOut"] == short_step
    assert len(got["boundaryOut"]) == 101 and got["boundaryOut"] == ("a" * 90 + " " + "b" * 9 + "…")


def test_site_decision_labels_reuse_server_fields_and_preserve_older_inputs() -> None:
    site = (web.SITE / "app.js").read_text()
    css = (web.SITE / "app.css").read_text()

    for dead in (
        "CEILING_LABELS",
        "humanizeFailure",
        "embeddedCard",
        "renderVisuals",
        "closedSummary",
        "decisionRecord",
    ):
        assert dead not in site
    for dead_css in (".visual-host", ".visual-expand", ".page-gallery", ".cost-grid", ".run-facts"):
        assert dead_css not in css

    def fn(name: str) -> str:
        prefix = f"function {name}("
        body = site.split(prefix, 1)[1].split("\n}\n", 1)[0]
        return f"{prefix}{body}\n}}"

    helpers = "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0]
    lookups = "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0]
    humanizers = "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0]
    script = "\n".join(
        [
            "const sameDay = Date.parse('2026-12-10T15:45:00-08:00') / 1000;",
            "const otherDay = Date.parse('2026-12-09T11:20:00-08:00') / 1000;",
            "let view = {",
            "  zone: 'America/Los_Angeles',",
            "  cost: { day: '2026-12-10' },",
            "  links: {}, asks: {}, tasks: {}, changes: {}, runs: [], citations: {},",
            "  queue: [], lanes: [], priorities: [], projects: [],",
            "  pages: { cost: { id: 'cost', title: 'Where the money goes' } },",
            "  decisions: {",
            "    'dec-opt': {",
            "      id: 'dec-opt', open: false, answer: 'Wait for Friday',",
            "      answered_at: sameDay, closed_at: null, options: ['Ship today', 'Wait for Friday'],",
            "      doc: { blocks: [{ kind: 'options',",
            "        options: [{ label: 'Ship today' }, { label: 'Wait for Friday' }] }] },",
            "    },",
            "    'dec-free': {",
            "      id: 'dec-free', open: false, answer: 'answered',",
            "      answered_at: otherDay, closed_at: null, options: ['Yes', 'No'],",
            "      doc: { blocks: [{ kind: 'options', options: [{ label: 'Yes' }, { label: 'No' }] }] },",
            "    },",
            "    'dec-closed': {",
            "      id: 'dec-closed', open: false, answer: null, answered_at: null,",
            "      closed_at: sameDay, closed: 'Closed 3:45 PM: No longer needed',",
            "      options: ['Yes', 'No'], doc: { blocks: [] },",
            "    },",
            "  },",
            "  listed: [",
            "    { id: 'page-dec-old', title: 'Archived choice', about: 'dec-old', lane: null,",
            "      open: false, answer: 'Option A, Option B', answered_at: sameDay, closed_at: null },",
            "    { id: 'page-dec-bare', title: 'Free reply', about: 'dec-bare', lane: null,",
            "      open: false, answer: 'answered', answered_at: null, closed_at: null },",
            "    { id: 'page-dec-wd', title: 'Dropped item', about: 'dec-wd', lane: null,",
            "      open: false, answer: null, answered_at: null, closed_at: sameDay,",
            "      closed: 'Closed 3:45 PM: Superseded' },",
            "    { id: 'page-dec-wd-bare', title: 'Bare drop', about: 'dec-wd-bare', lane: null,",
            "      open: false, answer: null, answered_at: null, closed_at: null,",
            "      closed: 'Closed Dec 9 11:20 AM: withdrawn' },",
            "  ],",
            "};",
            "let moments = [];",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: '#/queue' };",
            "const lastRunProgress = new Map();",
            "const lastTaskProgress = new Map();",
            "const receipts = new Map();",
            "const markdown = () => '';",
            "const focusCard = () => '';",
            "const embeddedChange = () => '';",
            "const fetchItem = () => {};",
            helpers,
            lookups,
            humanizers,
            *(
                fn(name)
                for name in (
                    "safeHref",
                    "link",
                    "decodeSlack",
                    "shortUrl",
                    "slackLink",
                    "inline",
                    "formatWhen",
                    "withdrawnDetail",
                    "answeredText",
                    "subjectRow",
                    "optionComparison",
                    "isPrimaryDecision",
                    "pageDecisionId",
                    "pageCardTitle",
                    "pageLabel",
                    "renderHostedCard",
                    "sidebarPagesHTML",
                    "actionReceipt",
                    "choices",
                )
            ),
            "console.log(JSON.stringify({",
            "  sameChoice: answeredText('Wait for Friday', sameDay),",
            "  sameChoiceFull: answeredText('Wait for Friday', sameDay, true),",
            "  otherChoiceFull: answeredText('Wait for Friday', otherDay, true),",
            "  noTimeChoice: answeredText('Wait for Friday', null),",
            "  noTimeChoiceFull: answeredText('Wait for Friday', null, true),",
            "  freeWithTime: answeredText('answered', sameDay, true),",
            "  freeNoTime: answeredText('answered', null, true),",
            "  wdReasonTime: withdrawnDetail('Closed 3:45 PM: No longer needed'),",
            "  wdBareWithdrawn: withdrawnDetail('Closed Dec 9 11:20 AM: withdrawn'),",
            "  wdLegacyClosedAt: withdrawnDetail('Closed: Legacy reason', sameDay),",
            "  wdLegacyPlain: withdrawnDetail('Legacy plain', sameDay),",
            "  wdLegacyNoTime: withdrawnDetail('Closed: Legacy reason', null),",
            "  sidebar: sidebarPagesHTML(),",
            "  choicesOpt: choices({ id: 'dec-opt', kind: 'decision', options: ['Ship today', 'Wait for Friday'] }),",
            "  choicesFree: choices({ id: 'dec-free', kind: 'decision', options: ['Yes', 'No'] }),",
            "  choicesClosed: choices({ id: 'dec-closed', kind: 'decision', options: ['Yes', 'No'] }),",
            "  hostedLegacyAt: renderHostedCard({",
            "    id: 'dec-legacy-card', kind: 'decision', title: 'Legacy card',",
            "    options: [{ label: 'Keep' }, { label: 'Drop' }], answered: { label: 'Keep', at: sameDay },",
            "  }),",
            "  hostedClosed: renderHostedCard({",
            "    id: 'dec-closed-card', kind: 'decision', title: 'Closed card',",
            "    options: [{ label: 'Keep' }, { label: 'Drop' }], closed: 'Closed 3:45 PM: Done elsewhere',",
            "  }),",
            "  rowClosed: subjectRow({ id: 'dec-r', title: 'Row', status: 'done', closed: 'Closed: Withdrawn.' }),",
            "}));",
        ]
    )
    proc = subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)

    assert got["sameChoice"] == "Wait for Friday · 3:45 PM"
    assert got["sameChoiceFull"] == "Answered 3:45 PM: Wait for Friday"
    assert got["otherChoiceFull"] == "Answered Dec 9, 11:20 AM: Wait for Friday"
    assert got["noTimeChoice"] == "Wait for Friday"
    assert got["noTimeChoiceFull"] == "Answered: Wait for Friday"
    assert got["freeWithTime"] == "answered 3:45 PM"
    assert got["freeNoTime"] == "answered"
    assert got["wdReasonTime"] == "No longer needed · 3:45 PM"
    assert got["wdBareWithdrawn"] == "Dec 9 11:20 AM"
    assert got["wdLegacyClosedAt"] == "Legacy reason · 3:45 PM"
    assert got["wdLegacyPlain"] == "Legacy plain · 3:45 PM"
    assert got["wdLegacyNoTime"] == "Legacy reason"
    assert "Option A, Option B · 3:45 PM" in got["sidebar"]
    assert '<small class="nav-answered-pick">answered</small>' in got["sidebar"]
    assert "Superseded · 3:45 PM" in got["sidebar"]
    assert '<small class="nav-answered-pick">Dec 9 11:20 AM</small>' in got["sidebar"]
    assert "Answered 3:45 PM: Wait for Friday" in got["choicesOpt"]
    assert "answered Dec 9, 11:20 AM" in got["choicesFree"]
    assert "Closed 3:45 PM: No longer needed" in got["choicesClosed"]
    assert "Answered 3:45 PM: Keep" in got["hostedLegacyAt"]
    assert "Closed 3:45 PM: Done elsewhere" in got["hostedClosed"]
    assert "Closed: Withdrawn." in got["rowClosed"]


@pytest.mark.anyio
async def test_dashboard_scopes_streams_to_one_drive_with_switcher_and_fallbacks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web, "COALESCE", 0.01)
    now = [1_700_000_100.0]
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])

    def ask(src: str, text: str, lane: str, **extra: object) -> str:
        daemon.submit("owner.said", src, {"text": text})
        aid = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", aid, {"question": "route", "lane": lane, "channel": None, **extra})
        return aid

    d_old = ask("web/old", "Migrate billing", "lane-old")
    daemon.submit("task", d_old, {"brief": "Audit invoices", "needs": {"node": "work"}})
    t_old, r_old = f"task-{daemon.state.seq}", f"run-{daemon.state.seq}"
    daemon.submit("run.ended", r_old, {"outcome": "ok", "dollars": 1.0, "result": "Done."})
    daemon.submit("decide", d_old, {"doc": QUESTION | {"title": "Cut over billing?"}})
    dec_old = f"dec-{daemon.state.seq}"
    daemon.submit("lane.asked", "lane-old", {"text": "Check billing alerts", "parent": d_old})
    child_old = f"ask-{daemon.state.seq}"
    daemon.submit("task", child_old, {"brief": "Check alert thresholds"})
    t_child = f"task-{daemon.state.seq}"

    now[0] = 1_700_000_200.0
    d_new = ask("web/new", "Speed up dashboard", "lane-shared")
    daemon.submit("decide", "lane-shared", {"doc": QUESTION | {"title": "Freeze schema?"}})
    dec_lane = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        "lane-shared",
        {"page": f"page-{dec_lane}", "title": "Schema notes", "blocks": [{"kind": "text", "text": "Out."}]},
    )
    daemon.submit("task", d_new, {"brief": "Scope SSE stream", "needs": {"node": "work"}})
    t_new, r_new = f"task-{daemon.state.seq}", f"run-{daemon.state.seq}"
    daemon.submit("task", d_new, {"brief": "Verify schema", "after": [dec_lane]})
    t_blocked = f"task-{daemon.state.seq}"
    daemon.submit("change.reported", PR, {"run": r_new, "head": H1})
    daemon.submit("change.read", PR, {"asked": H1, "head": H1, **READ})
    daemon.submit("change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
    out_ask = ask("web/out", "Triage misc backlog", "lane-shared")
    daemon.submit("task", out_ask, {"brief": "Old finished check"})
    out_closed = f"task-{daemon.state.seq}"
    daemon.submit("run.ended", f"run-{daemon.state.seq}", {"outcome": "ok", "dollars": 0.5, "result": "Done."})
    daemon.submit("task", out_ask, {"brief": "Open misc check"})
    out_open = f"task-{daemon.state.seq}"
    inc_ask = ask("web/inc", "Payments outage", "lane-inc", rank=0)
    d_closed = ask("web/closed", "Finished drive", "lane-closed")
    daemon.submit("task", d_closed, {"brief": "Wrap up", "needs": {"node": "work"}})
    t_closed = f"task-{daemon.state.seq}"
    daemon.submit("decide", d_closed, {"doc": QUESTION | {"title": "Follow up after close?"}})
    dec_closed = f"dec-{daemon.state.seq}"
    daemon.submit("page", d_closed, {"title": "Closed summary", "blocks": [{"kind": "text", "text": "Done."}]})
    p_closed = f"page-{daemon.state.seq}"
    daemon.submit("say", d_closed, {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True})
    daemon.submit("post.published", f"post-{daemon.state.seq}", {"ref": "web/p-closed", "drawn": "h"})

    view = web.project(daemon.state, now[0])
    inc_row = [{"id": inc_ask, "title": "Payments outage", "drive": ""}]
    assert view["drive"] == d_new
    assert [r["id"] for r in view["drives"]] == [d_new, d_old, ""]
    assert view["band"] == {"decisions": 0, "changes": 1, "incidents": inc_row}
    assert set(view["asks"]) == {d_new} and set(view["tasks"]) == {t_new, t_blocked}
    other_pages = {"page-lane-old", "page-lane-closed", f"page-{dec_lane}"}
    assert not (other_pages & {p["id"] for p in view["listed"]}) and not (other_pages & view["pages"].keys())
    assert pages.COST not in view["pages"]
    old_view = web.project(daemon.state, now[0], drive=d_old)
    assert set(old_view["asks"]) == {d_old, child_old} and set(old_view["tasks"]) == {t_old, t_child}
    assert old_view["band"] == {"decisions": 1, "changes": 0, "incidents": inc_row}
    outside = web.project(daemon.state, now[0], drive="")
    assert outside["drive"] == "" and set(outside["asks"]) == {out_ask, inc_ask}
    assert outside["band"] == {"decisions": 2, "changes": 0, "incidents": inc_row}
    assert pages.COST in outside["pages"] and f"page-{dec_lane}" in {p["id"] for p in outside["listed"]}
    assert set(outside["tasks"]) == {out_closed, out_open, t_closed}
    assert p_closed not in outside["pages"]
    q_by_id = {q["id"]: q for q in outside["queue"]}
    assert set(q_by_id) == {dec_lane, dec_closed} and any(u["id"] == t_blocked for u in q_by_id[dec_lane]["unlocks"])
    assert web.project(daemon.state, now[0], drive=d_closed)["drive"] == d_closed
    assert web.project(daemon.state, now[0], about="page-lane-old")["drive"] == d_old
    assert web.project(daemon.state, now[0], about=pages.COST)["drive"] == ""

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def connect(query: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, dict]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(f"GET /stream{query} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        return r, w, await frames(r)

    r1, w1, f1 = await connect("")
    r2, w2, f2 = await connect(f"?about={dec_old}")
    r3, w3, f3 = await connect(f"?about={dec_lane}")
    try:
        assert (f1["view"]["drive"], f2["view"]["drive"], f3["view"]["drive"]) == (d_new, d_old, "")
        daemon.submit("run.alive", r_new, {"progress": "Edit: web.py"})
        assert (await frames(r1))["view"]["tasks"][t_new]["progress"] == "Edit: web.py"
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(frames(r2), 0.2)
        daemon.submit("run.ended", r_new, {"outcome": "ok", "dollars": 0.0, "result": "Done."})
        assert (await frames(r1))["moments"][-1]["subject"] == r_new
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(frames(r2), 0.2)
        daemon.submit("say", d_new, {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True})
        daemon.submit("post.published", f"post-{daemon.state.seq}", {"ref": "web/p-done", "drawn": "h"})
        f1_done = await frames(r1)
        assert "drive" not in f1_done["view"] and f1_done["view"]["drives"][0]["id"] == d_old
    finally:
        for w in (w1, w2, w3):
            w.close()
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    hash_fn = site.split("window.addEventListener('hashchange'", 1)[1].split("\ndocument.addEventListener", 1)[0]
    hops = json.dumps([f"#/item/{t_old}", f"#/queue/{dec_old}"])
    script = "\n".join(
        [
            f"let view = {json.dumps(view, default=sorted)}, moments = [], onHash = null;",
            f"const outside = {json.dumps(outside, default=sorted)};",
            f"let lastHash = '#/now?drive={d_new}';",
            f"let route = {{ page: 'now', id: '', params: new URLSearchParams('drive={d_new}') }};",
            "let routeFromCustom = false, pendingCustomHash = null, focusId = null, focusIndex = 0;",
            "let mapSelected = null, historyLimit = 60;",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const window = { addEventListener(_k, f) { onHash = f; }, scrollY: 0, scrollTo() {} };",
            "const scrolls = new Map(), urls = [], patched = {}, patch = (s, h) => { patched[s] = h; };",
            "const switcher = { open: true };",
            "const docs = new Map(), document = { title: '',",
            "  querySelectorAll: (s) => (s === '.drive-switcher[open]' ? [switcher] : []) };",
            "const $ = () => ({ querySelectorAll: () => [], classList: { toggle() {} },",
            "  hidden: false, open: false, close() {} });",
            "const icon = () => '', sidebarPagesHTML = () => '', isQueuePage = () => false, hideCitation = () => {};",
            "const filteredQueue = () => [], currentActionItem = () => null, renderReceipt = () => {};",
            "const queueHTML = () => '', renderDocs = () => {}, renderCcPages = () => {};",
            "const renderMap = () => {}, renderContext = () => {};",
            "const render = () => {}, reviewOpenItem = () => {};",
            "class EventSource { constructor(u) { urls.push(u); } addEventListener() {} close() {} }",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(fn(n) for n in ("readRoute", "safeHref", "link", "queueHref", "filters", "driveSwitcherHTML")),
            *(fn(n) for n in ("renderChrome", "renderPage")),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            f"window.addEventListener('hashchange'{hash_fn}",
            f"streamDrive = {json.dumps(d_new)}; renderChrome();",
            f"route = {{ page: 'queue', id: '', params: new URLSearchParams('drive={d_new}') }}; renderPage();",
            "const qHead = patched['#page-heading'], band = patched['#attention-band'], col = patched['#collections'];",
            "const qTools = patched['#page-tools'], qTitle = document.title;",
            f"location.hash = '#/item/{t_new}'; onHash(); const kept = location.hash;",
            "switcher.open = true;",
            f"for (const h of {hops}) {{ location.hash = h; onHash(); }}",
            "const switcherOpen = switcher.open;",
            "view = outside; streamDrive = ''; renderChrome(); renderPage();",
            "const outHead = patched['#page-heading'], outBand = patched['#attention-band'];",
            "const out = { band, outBand, col, qHead, outHead, qTools, outTools: patched['#page-tools'],",
            "  qTitle, outTitle: document.title, kept, urls, switcherOpen };",
            "console.log(JSON.stringify(out));",
        ]
    )
    got = json.loads(subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True).stdout)
    assert got["switcherOpen"] is False
    assert '<details class="drive-switcher"' in got["col"] and " open" not in got["col"]
    summary = got["col"].split("<summary", 1)[1].split("</summary>", 1)[0]
    assert "Speed up dashboard" in summary and "Migrate billing" not in summary and "Outside drives" not in summary
    assert f'href="#/now?drive={d_old}"' in got["col"] and 'href="#/now?drive="' in got["col"]
    assert 'aria-current="true"' in got["col"]
    assert "Across drives" not in got["band"] and "decision" not in got["band"]
    assert 'href="#/queue?show=changes"' in got["band"] and "<strong>1</strong> PR to approve" in got["band"]
    assert f'href="#/item/{inc_ask}?drive="' in got["band"] and "Payments outage" in got["band"]
    assert ">Speed up dashboard</h1>" in got["qHead"] and ">Outside drives</h1>" in got["outHead"]
    assert got["qTitle"] == "Speed up dashboard" and got["outTitle"] == "Outside drives"
    assert ">Projects<" not in got["col"] and "All projects" not in got["qTools"] + got["outTools"]
    assert "All priorities" in got["outTools"] and "scope-filters" not in got["qTools"]
    index = (web.SITE / "index.html").read_text()
    assert 'class="brand"' not in index and "· Unichat" not in index
    assert "Across drives" not in got["outBand"] and "<strong>2</strong> decisions" in got["outBand"]
    assert f'href="#/item/{inc_ask}?drive="' in got["outBand"] and "Payments outage" in got["outBand"]
    assert got["kept"] == f"#/item/{t_new}?drive={d_new}"
    assert got["urls"] == [f"/stream?about={t_old}", f"/stream?about={dec_old}"]


def test_unscoped_landing_prefers_drive_with_pending_owner_decisions() -> None:
    story = Story()

    def ask(src: str, text: str, lane: str) -> str:
        story("owner.said", src, text=text)
        aid = f"ask-{story.state.seq}"
        story("judge.answered", aid, question="route", lane=lane, channel=None)
        return aid

    d_waiting = ask("web/waiting", "Older drive with decisions", "lane-waiting")
    story("task", d_waiting, brief="Work item", needs={"node": "work"})
    story("decide", d_waiting, doc=QUESTION | {"title": "Pick rollout?"})
    dec_open = f"dec-{story.state.seq}"

    d_empty = ask("web/empty", "Newer active drive", "lane-empty")
    story("task", d_empty, brief="Active work item", needs={"node": "work"})

    view = web.project(story.state, story.at)
    assert view["drive"] == d_waiting
    assert ids(view["queue"]) == [dec_open]
    assert [r["id"] for r in view["drives"]] == [d_empty, d_waiting, ""]
    explicit = web.project(story.state, story.at, drive=d_empty)
    assert explicit["drive"] == d_empty and explicit["queue"] == []


def test_browser_remembers_initial_drive_and_switcher_choice_across_reorders() -> None:
    story = Story()

    def ask(src: str, text: str, lane: str) -> str:
        story("owner.said", src, text=text)
        aid = f"ask-{story.state.seq}"
        story("judge.answered", aid, question="route", lane=lane, channel=None)
        return aid

    d_b = ask("web/b", "Second drive", "lane-b")
    story("task", d_b, brief="Work B", needs={"node": "work"})
    story("decide", d_b, doc=QUESTION | {"title": "Pick B?"})
    dec_b = f"dec-{story.state.seq}"

    d_a = ask("web/a", "First drive", "lane-a")
    story("task", d_a, brief="Work A", needs={"node": "work"})
    story("decide", d_a, doc=QUESTION | {"title": "Pick A?"})

    d_idle = ask("web/idle", "Active idle drive", "lane-idle")
    story("task", d_idle, brief="Idle work", needs={"node": "work"})

    d_closed = ask("web/closed", "Finished drive", "lane-closed")
    story("task", d_closed, brief="Done work", needs={"node": "work"})
    story("say", d_closed, doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
    story("post.published", f"post-{story.state.seq}", ref="web/p-closed", drawn="h")

    first_view = web.project(story.state, story.at)
    assert first_view["drive"] == d_a

    story("task", d_b, brief="Newer work on B", needs={"node": "work"})
    after = {
        "/stream": web.project(story.state, story.at),
        f"/stream?drive={d_a}": web.project(story.state, story.at, drive=d_a),
        f"/stream?drive={d_b}": web.project(story.state, story.at, drive=d_b),
        f"/stream?drive={d_closed}": web.project(story.state, story.at, drive=d_closed),
        "/stream?drive=": web.project(story.state, story.at, drive=""),
        f"/stream?about={dec_b}": web.project(story.state, story.at, about=dec_b),
    }
    assert after["/stream"]["drive"] == d_b and after[f"/stream?drive={d_a}"]["drive"] == d_a

    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    click_fn = site.split("document.addEventListener('click'", 1)[1].split("\ndocument.addEventListener('change'", 1)[0]
    script = "\n".join(
        [
            f"const first = {json.dumps(first_view, default=sorted)};",
            f"const after = {json.dumps(after, default=sorted)};",
            f"const dA = {json.dumps(d_a)}, dB = {json.dumps(d_b)}, dClosed = {json.dumps(d_closed)};",
            f"const decB = {json.dumps(dec_b)};",
            "const store = new Map();",
            "const localStorage = { getItem: (k) => (store.has(k) ? store.get(k) : null),",
            "  setItem: (k, v) => { store.set(k, String(v)); }, removeItem: (k) => { store.delete(k); } };",
            "let view = null, moments = [], older = null, historyRange = null, onClick = null;",
            "let lastHash = '#/queue', route = null, warmed = true, esMsg = null, focusId = null, focusIndex = 0;",
            "const location = { hash: '#/queue' }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const citeState = { id: null }, receipts = new Map(), urls = [];",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const document = { addEventListener(k, f) { if (k === 'click') onClick = f; },",
            "  querySelectorAll: () => [] };",
            "const $ = () => null;",
            "const setConnection = () => {}, notify = () => {}, render = () => {}, reviewOpenItem = () => {};",
            "const mergeMoments = () => [], humanizeMoments = (m) => m;",
            "class EventSource { constructor(u) { urls.push(u); }",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } close() {} }",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(fn(n) for n in ("readRoute", "driveSwitcherHTML", "isQueuePage")),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            f"document.addEventListener('click'{click_fn}",
            "const open = (hash, replies) => {",
            "  view = null; stream = null; streamDrive = null;",
            "  location.hash = hash; lastHash = hash; route = readRoute();",
            "  connectStream();",
            "  let url;",
            "  while (!view) {",
            "    url = urls.at(-1);",
            "    esMsg({ data: JSON.stringify({ view: replies[url], history: [], more: null }) });",
            "  }",
            "  return { url, hash: location.hash, saved: localStorage.getItem('ccu:drive'), drive: view.drive };",
            "};",
            "const visit1 = open('#/queue', { '/stream': first });",
            "const switcher = driveSwitcherHTML();",
            "const visit2 = open('#/queue', after);",
            "const explicitDrive = open(`#/now?drive=${dB}`, after);",
            "const explicitItem = open(`#/item/${decB}`, after);",
            "const afterExplicit = open('#/queue', after);",
            "onClick({ target: { closest: (s) => (s === '.drive-link' ? { dataset: { drive: dB } } : null) } });",
            "const afterSwitchB = open('#/queue', after);",
            "onClick({ target: { closest: (s) => (s === '.drive-link' ? { dataset: { drive: '' } } : null) } });",
            "const explicitOut = open('#/queue?drive=', after);",
            "const afterSwitchOut = open('#/queue', after);",
            "localStorage.setItem('ccu:drive', '');",
            "const rememberedEmpty = open('#/queue', after);",
            "localStorage.setItem('ccu:drive', dClosed);",
            "const rememberedClosed = open('#/queue', after);",
            "console.log(JSON.stringify({ switcher, visit1, visit2, explicitDrive, explicitItem,",
            "  afterExplicit, afterSwitchB, explicitOut, afterSwitchOut, rememberedEmpty, rememberedClosed }));",
        ]
    )
    got = json.loads(subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True).stdout)
    assert f'data-drive="{d_b}"' in got["switcher"] and 'data-drive=""' in got["switcher"]
    assert got["visit1"] == {"url": "/stream", "hash": f"#/queue?drive={d_a}", "saved": d_a, "drive": d_a}
    assert got["visit2"] == {"url": f"/stream?drive={d_a}", "hash": f"#/queue?drive={d_a}", "saved": d_a, "drive": d_a}
    assert got["explicitDrive"] == {
        "url": f"/stream?drive={d_b}",
        "hash": f"#/now?drive={d_b}",
        "saved": d_a,
        "drive": d_b,
    }
    assert got["explicitItem"] == {
        "url": f"/stream?about={dec_b}",
        "hash": f"#/item/{dec_b}?drive={d_b}",
        "saved": d_a,
        "drive": d_b,
    }
    assert got["afterExplicit"]["url"] == f"/stream?drive={d_a}"
    assert got["afterSwitchB"] == {
        "url": f"/stream?drive={d_b}",
        "hash": f"#/queue?drive={d_b}",
        "saved": d_b,
        "drive": d_b,
    }
    assert got["explicitOut"] == {"url": "/stream?drive=", "hash": "#/queue?drive=", "saved": None, "drive": ""}
    want_live = {"url": "/stream", "hash": f"#/queue?drive={d_b}", "saved": d_b, "drive": d_b}
    assert got["afterSwitchOut"] == want_live
    assert got["rememberedEmpty"] == want_live
    assert got["rememberedClosed"] == want_live


@pytest.mark.anyio
async def test_sidebar_page_clicks_fetch_detail_in_selected_drive_without_reconnecting(tmp_path: Path) -> None:
    now = [1_700_000_100.0]
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])

    def ask(src: str, text: str, lane: str) -> str:
        daemon.submit("owner.said", src, {"text": text})
        aid = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", aid, {"question": "route", "lane": lane, "channel": None})
        return aid

    d_old = ask("web/old", "Migrate billing", "lane-old")
    daemon.submit("task", d_old, {"brief": "Audit invoices", "needs": {"node": "work"}})
    daemon.submit("decide", d_old, {"doc": QUESTION | {"title": "Cut over billing?"}})
    dec_old = f"dec-{daemon.state.seq}"

    now[0] = 1_700_000_200.0
    d_new = ask("web/new", "Speed up dashboard", "lane-new")
    daemon.submit("task", d_new, {"brief": "Scope SSE stream", "needs": {"node": "work"}})
    t_new = f"task-{daemon.state.seq}"
    daemon.submit("decide", d_new, {"doc": QUESTION | {"title": "Ship `switcher`?"}})
    dec_new = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        "lane-new",
        {"page": f"page-{dec_new}", "title": "Switcher notes", "blocks": [{"kind": "text", "text": "Details."}]},
    )
    daemon.submit("page", d_new, {"title": "Drive summary", "blocks": [{"kind": "text", "text": "Scoped."}]})
    p_new = f"page-{daemon.state.seq}"

    out_ask = ask("web/out", "Triage misc backlog", "lane-out")
    daemon.submit("task", out_ask, {"brief": "Watch outside job"})
    daemon.submit("lane.configured", "lane-probe", {})
    daemon.submit("page", "lane-probe", {"title": "t", "blocks": [{"kind": "text", "text": "Probe."}]})
    p_probe = f"page-{daemon.state.seq}"
    d_closed = ask("web/closed", "Finished drive", "lane-closed")
    daemon.submit("task", d_closed, {"brief": "Wrap up", "needs": {"node": "work"}})
    daemon.submit("page", d_closed, {"title": "Closed summary", "blocks": [{"kind": "text", "text": "Done."}]})
    p_closed = f"page-{daemon.state.seq}"
    daemon.submit("say", d_closed, {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True})
    daemon.submit("post.published", f"post-{daemon.state.seq}", {"ref": "web/p-closed", "drawn": "h"})

    view = web.project(daemon.state, now[0])
    outside = web.project(daemon.state, now[0], drive="")
    assert view["drive"] == d_new
    other_pages = ["page-lane-out", p_probe, p_closed, "page-lane-old", f"page-{dec_old}", pages.COST]
    assert all(pid not in view["pages"] for pid in other_pages)
    assert all(pid not in {p["id"] for p in view["listed"]} for pid in other_pages)
    assert "lane-probe" not in {ln["id"] for ln in outside["lanes"]}
    assert p_probe in {p["id"] for p in outside["listed"]} and p_probe not in outside["pages"]
    targets = ["page-lane-new", p_new, f"page-{dec_new}"]
    assert all(pid in view["pages"] and "rows" not in view["pages"][pid] for pid in targets)

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    hash_fn = site.split("window.addEventListener('hashchange'", 1)[1].split("\ndocument.addEventListener", 1)[0]
    script = "\n".join(
        [
            f"const port = {port}, token = {json.dumps(channel.token)};",
            f"Date.now = () => {int(now[0] * 1000)};",
            f"let view = {json.dumps(view, default=sorted)}, outside = {json.dumps(outside, default=sorted)};",
            "let moments = [], onHash = null;",
            f"let lastHash = '#/now?drive={d_new}', lastAnswer = null;",
            f"let route = {{ page: 'now', id: '', params: new URLSearchParams('drive={d_new}') }};",
            "let routeFromCustom = false, pendingCustomHash = null, focusId = null, focusIndex = 0;",
            "let mapSelected = null, historyLimit = 60, inflight = 0, watchBlank = false, blanked = false;",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const window = { addEventListener(_k, f) { onHash = f; }, scrollY: 0, scrollTo() {} };",
            "const CSS = { escape: (s) => String(s) };",
            "const scrolls = new Map(), lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const receipts = new Map(), docs = new Map(), streamUrls = [], apiUrls = [], patched = {};",
            "let lastDrawn = null;",
            "const patch = (s, h) => { patched[s] = h;",
            "  if (watchBlank && s === '#screen' && String(h).includes('Loading…')) blanked = true; };",
            "const document = { title: '', querySelectorAll: () => [],",
            "  documentElement: { classList: { contains: () => false } } };",
            "const stubEl = { querySelectorAll: () => [], classList: { toggle() {} },",
            "  hidden: false, open: false, close() {} };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: token }",
            "  : s === '#cc-page-view' ? { id: 'cc-page-view' }",
            "  : s.startsWith('[data-key=') ? null : stubEl);",
            "const syncCcPage = (el, doc, rows) => { lastDrawn = { el: el?.id, doc, rows }; };",
            "const renderDocs = () => {}, renderMap = () => {}, renderContext = () => {};",
            "const icon = () => '', isQueuePage = () => false;",
            "const shouldShowMap = () => false, hideCitation = () => {}, reviewOpenItem = () => {};",
            'const thread = (id) => `<thread data-id="${id}"></thread>`, subject = () => null;',
            "const filteredQueue = () => [], currentActionItem = () => null, queueHTML = () => '', filters = () => '';",
            "const nowHTML = () => '', scopeAsks = () => [], scopeHTML = () => '', agentsHTML = () => '';",
            "const historyHTML = () => '', historyRangeLabel = () => '', historyHref = () => '';",
            "const collectionName = () => '', projectFor = () => null;",
            "class EventSource { constructor(u) { streamUrls.push(u); } addEventListener() {} close() {} }",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  if (!p.startsWith('/api/')) return rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "  apiUrls.push(p); inflight += 1;",
            "  let r; try { r = await rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs }); }",
            "  catch (e) { setTimeout(() => { inflight -= 1; }, 0); throw e; }",
            "  if (!r.ok) { setTimeout(() => { inflight -= 1; }, 0); return r; }",
            "  const j = r.json.bind(r); let done = false;",
            "  r.json = async () => { try { return await j(); }",
            "    finally { if (!done) { done = true; setTimeout(() => { inflight -= 1; }, 0); } } };",
            "  return r;",
            "};",
            "const settle = async () => {",
            "  for (let i = 0; i < 4; i++) {",
            "    while (inflight > 0) await new Promise((r) => setTimeout(r, 10));",
            "    await new Promise((r) => setTimeout(r, 10));",
            "  }",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "safeHref",
                    "link",
                    "formatWhen",
                    "withdrawnDetail",
                    "answeredText",
                    "toCcRunRow",
                    "pageDecisionId",
                    "pageCardTitle",
                    "pageLabel",
                    "sidebarPagesHTML",
                    "driveSwitcherHTML",
                    "renderChrome",
                    "taskCounts",
                    "countScopeText",
                    "tasksCountText",
                    "tasksBlockScope",
                    "headingPageRows",
                    "renderPage",
                    "renderCcPages",
                    "renderReceipt",
                    "render",
                )
            ),
            fn("fetchItem", async_=True),
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            f"window.addEventListener('hashchange'{hash_fn}",
            "(async () => {",
            f"  streamDrive = {json.dumps(d_new)};",
            "  view = applyView(null, view);",
            f"  const decListed = view.listed.find((p) => p.id === {json.dumps(f'page-{dec_new}')})?.title;",
            "  const sidebar = sidebarPagesHTML(), switcher = driveSwitcherHTML();",
            "  const hrefFor = (id, html = sidebar) => {",
            '    const m = html.match(new RegExp(`href="(#/page/${id}[^"]*)"`));',
            "    if (!m) throw new Error(`missing sidebar link for ${id}`);",
            "    return m[1].replaceAll('&amp;', '&');",
            "  };",
            "  const open = async (href) => { lastDrawn = null; location.hash = href; onHash(); await settle();",
            "    return { hash: location.hash, drive: streamDrive, heading: patched['#page-heading'],",
            "      drawn: lastDrawn }; };",
            "  const clicks = {};",
            f"  for (const id of {json.dumps(targets)}) clicks[id] = await open(hrefFor(id));",
            "  watchBlank = true;",
            f"  await act('stop:{t_new}', 'done'); await settle();",
            "  const laneRefetched = await open(hrefFor('page-lane-new'));",
            "  watchBlank = false;",
            "  const streamsBeforeSwitch = [...streamUrls];",
            '  const outSwitch = switcher.match(/href="(#\\/now\\?drive=)"/)[1];',
            "  location.hash = outSwitch; onHash();",
            "  view = applyView(null, outside);",
            "  const outSidebar = sidebarPagesHTML();",
            f"  const probe = await open(hrefFor({json.dumps(p_probe)}, outSidebar));",
            "  console.log(JSON.stringify({ sidebar, outSidebar, decListed, clicks, probe, blanked, laneRefetched,",
            "    streamsBeforeSwitch, streamUrls, apiUrls }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    assert got["streamsBeforeSwitch"] == []
    assert got["streamUrls"] == ["/stream?drive="]
    assert "Where the money goes" not in got["sidebar"] and "nav-page-group" not in got["sidebar"]
    assert all(pid not in got["sidebar"] for pid in other_pages)
    assert (
        got["decListed"] == "Ship `switcher`?"
        and ">Ship `switcher`?<" in got["sidebar"]
        and "Switcher notes" not in got["sidebar"]
        and got["clicks"][f"page-{dec_new}"]["drawn"]["doc"]["title"] == "Ship `switcher`?"
        and ">Ship `switcher`?</h1>" in got["clicks"][f"page-{dec_new}"]["heading"]
        and ">T<" in got["outSidebar"]
        and got["probe"]["drawn"]["doc"]["title"] == "T"
        and ">T</h1>" in got["probe"]["heading"]
    )
    for pid in targets:
        assert got["clicks"][pid]["hash"] == f"#/page/{pid}?drive={d_new}"
        assert got["clicks"][pid]["drive"] == d_new
        assert got["clicks"][pid]["drawn"]["doc"]["blocks"]
    new_tasks = [t for s in got["clicks"]["page-lane-new"]["drawn"]["rows"].values() for t in s.get("tasks", ())]
    assert any(t["id"] == t_new and t["state"] == "working" for t in new_tasks)
    assert any(b.get("text") == "Scoped." for b in got["clicks"][p_new]["drawn"]["doc"]["blocks"])
    assert got["blanked"] is False
    refetched_tasks = [t for s in got["laneRefetched"]["drawn"]["rows"].values() for t in s.get("tasks", ())]
    assert any(t["id"] == t_new and t["state"] == "stopped" for t in refetched_tasks)
    assert "/api/item/page-lane-new" in got["apiUrls"] and f"/api/item/{p_new}" in got["apiUrls"]


def test_tasks_slice_omits_duplicate_keys_and_closed_run_defers_brief_to_item_row() -> None:
    story = Story()
    story.at = 1_700_000_100.0
    story("owner.said", "web/1", text="Old fix today")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel=None)
    brief = "Earlier fix today\nFull brief only reachable through the run once the ask closes."
    story("task", "ask-1", brief=brief, role="builder")
    story("run.ended", "run-3", outcome="ok", dollars=0.05, result="Fixed.")
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
    story("post.published", "post-5", ref="web/done", drawn="h")

    view = web.project(story.state, story.at)
    lane_page = pages.view(story.state, "page-lane-a", story.at)
    tasks_block = next(b for b in lane_page["blocks"] if b["kind"] == "tasks")
    tasks_slice = lane_page["rows"][tasks_block["id"]]
    assert set(tasks_slice) == {"tasks", "asks"}
    assert [t["id"] for t in tasks_slice["tasks"]] == ["task-3"]
    assert "task-3" not in view["tasks"]
    run_proj = next(r for r in view["runs"] if r["id"] == "run-3")
    assert "task_brief" not in run_proj and "result" not in run_proj
    run_full = web.item_row(story.state, "run-3", story.at)
    assert run_full is not None and (run_full["task_brief"], run_full["result"]) == (brief, "Fixed.")


@pytest.mark.anyio
async def test_outside_lazy_details_preserve_embedded_run_answers_live_lane_pages_and_item_views(
    tmp_path: Path,
) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("lane.configured", "lane-out", {"context": "o/docs:context/out-proj", "channel": "C1"})
    idx_base = {"base": "context/out-proj", "project": "out-proj"}
    daemon.submit("context.indexed", "o/docs", idx_base | {"commit": "sha0", "records": []})
    daemon.submit("owner.said", "web/out", {"text": "Triage outside backlog"})
    out_ask = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", out_ask, {"question": "route", "lane": "lane-out", "channel": None})

    daemon.submit("owner.said", "web/other", {"text": "Separate drive on shared lane"})
    other_ask = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", other_ask, {"question": "route", "lane": "lane-out", "channel": None})
    daemon.submit("task", other_ask, {"brief": "Drive shard work", "role": "builder", "needs": {"node": "work"}})
    t_other, r_other = f"task-{daemon.state.seq}", f"run-{daemon.state.seq}"

    open_brief = "Watch live outside worker\nKeep open brief eager."
    daemon.submit("task", out_ask, {"brief": open_brief, "role": "builder"})
    t_open = f"task-{daemon.state.seq}"

    closed_brief = "Measure outside load\nFull closed brief loaded lazily on click."
    daemon.submit("task", out_ask, {"brief": closed_brief, "role": "builder"})
    t_closed, r_done = f"task-{daemon.state.seq}", f"run-{daemon.state.seq}"
    done_result = "Measured 420ms p99 after lazy details."
    daemon.submit("run.ended", r_done, {"outcome": "ok", "dollars": 0.12, "result": done_result})

    fail_brief = "Probe flaky host\nClosed failed task brief still loads on run view."
    daemon.submit("task", out_ask, {"brief": fail_brief, "role": "builder"})
    t_fail, r_fail = f"task-{daemon.state.seq}", f"run-{daemon.state.seq}"
    fail_result = "failed: connection reset by peer\ntraceback line 2"
    daemon.submit("run.ended", r_fail, {"outcome": "failed", "dollars": 0.04, "result": fail_result})

    daemon.submit("decide", out_ask, {"doc": QUESTION | {"title": "Pick mode?"}})
    dec_story = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        out_ask,
        {"title": "Run answer report", "blocks": [{"kind": "run", "run": r_done}]},
    )
    p_run = f"page-{daemon.state.seq}"

    channel = web.Web(daemon)
    daemon.submit("run.alive", r_other, {"progress": "Indexing shard 3"})
    rec = {
        "id": "out-proj/CH01",
        "project": "out-proj",
        "kind": "chunk",
        "path": "context/out-proj/plans/CH01.md",
        "title": "Chunk one",
        "status": "done",
        "cites": [],
        "lane": "lane-out",
    }
    daemon.submit("context.indexed", "o/docs", idx_base | {"commit": "sha1", "records": [rec]})

    view1 = web.project(daemon.state, now, "")
    assert t_other not in view1["tasks"] and r_other not in {r["id"] for r in view1["runs"]}
    assert "rows" in view1["pages"][pages.COST]
    for pid in ("page-lane-out", p_run):
        assert pid in view1["pages"] and "rows" not in view1["pages"][pid] and "blocks" not in view1["pages"][pid]
    assert view1["pages"][p_run].get("has_blocks") is True
    assert view1["tasks"][t_open]["brief"] == open_brief
    assert "brief" not in view1["tasks"][t_closed] and "brief" not in view1["tasks"][t_fail]
    runs_by_id = {r["id"]: r for r in view1["runs"]}
    assert "result" not in runs_by_id[r_done] and "task_brief" not in runs_by_id[r_done]
    assert runs_by_id[r_fail]["result"] == fail_result and "task_brief" not in runs_by_id[r_fail]

    fp1 = web.fingerprints(view1)
    stopped_state, _ = reduce.reduce(
        daemon.state, Event(daemon.state.seq + 1, now + 1, "task.stopped", t_open, {"why": "done", "source": "web"})
    )
    view2 = web.project(stopped_state, now + 1, "")
    fp2 = web.fingerprints(view2)
    delta = web.diff_view(fp1, fp2, view2)
    edited_state, _ = reduce.reduce(
        stopped_state,
        Event(
            stopped_state.seq + 1,
            now + 2,
            "page",
            "lane-out",
            {"page": "page-lane-out", "title": "out-proj", "summary": "Live lane summary", "blocks": []},
        ),
    )
    edited_state, _ = reduce.reduce(
        edited_state,
        Event(
            edited_state.seq + 1,
            now + 2,
            "page",
            dec_story,
            {
                "page": f"page-{dec_story}",
                "title": "Pick mode?",
                "summary": "Live decision story",
                "blocks": [{"kind": "text", "text": "Story detail"}],
            },
        ),
    )
    view3 = web.project(edited_state, now + 2, "")
    edit_delta = web.diff_view(fp2, web.fingerprints(view3), view3)

    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    hash_fn = site.split("window.addEventListener('hashchange'", 1)[1].split("\ndocument.addEventListener", 1)[0]
    script = "\n".join(
        [
            f"const port = {port}, token = {json.dumps(channel.token)};",
            "let view = null, moments = [], older = null, historyRange = null, onHash = null;",
            "let lastHash = '#/now?drive=', lastAnswer = null, warmed = true;",
            "let route = { page: 'now', id: '', params: new URLSearchParams('drive=') };",
            "let routeFromCustom = false, pendingCustomHash = null, focusId = null, focusIndex = 0;",
            "let mapSelected = null, historyLimit = 60, inflight = 0, watchBlank = false, blanked = false;",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const window = { addEventListener(_k, f) { onHash = f; }, scrollY: 0, scrollTo() {} };",
            "const CSS = { escape: (s) => String(s) };",
            "const scrolls = new Map(), lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const receipts = new Map(), docs = new Map(), apiUrls = [], patched = {};",
            "let lastDrawn = null, esMsg = null;",
            "const patch = (s, h) => { patched[s] = h;",
            "  if (watchBlank && s === '#screen' && String(h).includes('Loading…')) blanked = true; };",
            "const document = { title: '', querySelectorAll: () => [],",
            "  documentElement: { classList: { contains: () => false } } };",
            "const stubEl = { querySelectorAll: () => [], classList: { toggle() {} },",
            "  hidden: false, open: false, close() {} };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: token }",
            "  : ['#cc-page-view', '#cc-page-lane', '#cc-page-run', '#cc-page-dec'].includes(s) ? { id: s.slice(1) }",
            "  : s === '#cc-page-ask-tasks' || s.startsWith('[data-key=') ? null : stubEl);",
            "const syncCcPage = (el, doc, rows) => { lastDrawn = { el: el?.id, doc, rows }; };",
            "const renderChrome = () => {}, renderDocs = () => {}, renderMap = () => {}, renderContext = () => {};",
            "const setConnection = () => {}, notify = () => {}, hideCitation = () => {}, reviewOpenItem = () => {};",
            "const shouldShowMap = () => false, filteredQueue = () => [], queueSlots = () => [], queueHTML = () => '', filters = () => '';",
            "const scopeAsks = () => [], collectionName = (id) => id, projectFor = () => null;",
            "const projectLanesHTML = () => '', askSummaryHTML = () => '';",
            "const nowHTML = () => '', agentsHTML = () => '', historyHTML = () => '';",
            "const historyRangeLabel = () => '', historyHref = () => '', mergeMoments = () => [];",
            "const humanizeMoments = (m) => m, markdown = (t) => esc(t), inline = (t) => esc(t);",
            "const actionReceipt = () => '', runChip = () => '';",
            "const relatedItems = () => '', thread = () => '', focusCard = () => '', checks = () => '';",
            "const choices = () => '', wordsDisclosure = () => '';",
            "const expandedUpdates = new Set(), postPage = () => '';",
            "class EventSource { constructor() {} addEventListener(k, f) { if (k === 'message') esMsg = f; } close() {} }",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u); apiUrls.push(p); inflight += 1;",
            "  let r; try { r = await rawFetch(`http://127.0.0.1:${port}${p}`, o); }",
            "  catch (e) { setTimeout(() => { inflight -= 1; }, 0); throw e; }",
            "  if (!r.ok) { setTimeout(() => { inflight -= 1; }, 0); return r; }",
            "  const j = r.json.bind(r); let done = false;",
            "  r.json = async () => { try { return await j(); }",
            "    finally { if (!done) { done = true; setTimeout(() => { inflight -= 1; }, 0); } } };",
            "  return r;",
            "};",
            "const settle = async () => {",
            "  for (let i = 0; i < 4; i++) {",
            "    while (inflight > 0) await new Promise((r) => setTimeout(r, 10));",
            "    await new Promise((r) => setTimeout(r, 10));",
            "  }",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "safeHref",
                    "link",
                    "formatWhen",
                    "withdrawnDetail",
                    "answeredText",
                    "toCcRunRow",
                    "pageDecisionId",
                    "pageCardTitle",
                    "pageLabel",
                    "askLeadPage",
                    "scopeHTML",
                    "isQueuePage",
                    "subject",
                    "guessKind",
                    "itemHTML",
                    "taskCounts",
                    "countScopeText",
                    "tasksCountText",
                    "tasksBlockScope",
                    "headingPageRows",
                    "renderPage",
                    "renderCcPages",
                    "render",
                )
            ),
            fn("fetchItem", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            f"window.addEventListener('hashchange'{hash_fn}",
            "(async () => {",
            "  connectStream('');",
            f"  esMsg({{ data: JSON.stringify({{ view: {json.dumps(view1, default=sorted)}, history: [], more: null }}) }});",
            "  await settle();",
            "  const open = async (href) => { lastDrawn = null; location.hash = href; onHash(); await settle();",
            "    return { screen: patched['#screen'], drawn: lastDrawn }; };",
            f"  const runPage = await open('#/page/{p_run}?drive=');",
            f"  await open('#/page/page-{dec_story}?drive=');",
            "  const laneBefore = await open('#/lane/lane-out?drive=');",
            "  watchBlank = true;",
            "  await rawFetch(`http://127.0.0.1:${port}/act`, {",
            "    method: 'POST', headers: { 'X-Ccu-Token': token, Origin: `http://127.0.0.1:${port}` },",
            f"    body: JSON.stringify({{ action: 'stop:{t_open}', value: 'done' }}),",
            "  });",
            f"  esMsg({{ data: JSON.stringify({{ view: {json.dumps(delta, default=sorted)} }}) }});",
            "  await settle();",
            "  const laneAfter = { screen: patched['#screen'], drawn: lastDrawn };",
            "  watchBlank = false;",
            f"  esMsg({{ data: JSON.stringify({{ view: {json.dumps(edit_delta, default=sorted)} }}) }});",
            "  await settle();",
            f"  const askAfterEdit = await open('#/item/{out_ask}?drive=');",
            f"  const decAfterEdit = await open('#/item/{dec_story}?drive=');",
            f"  const closedTask = await open('#/item/{t_closed}?drive=');",
            f"  const doneRun = await open('#/item/{r_done}?drive=');",
            f"  const failRun = await open('#/item/{r_fail}?drive=');",
            "  console.log(JSON.stringify({ runPage, laneBefore, laneAfter, blanked,",
            "    askAfterEdit, decAfterEdit, closedTask, doneRun, failRun, apiUrls }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    embedded = next(r for r in got["runPage"]["drawn"]["rows"]["all"]["runs"] if r["id"] == r_done)
    assert embedded["result"] == done_result
    assert got["laneBefore"]["drawn"]["el"] == "cc-page-lane"
    before_tasks = [t for s in got["laneBefore"]["drawn"]["rows"].values() for t in s.get("tasks", ())]
    assert any(t["id"] == t_open and t["state"] == "working" for t in before_tasks)
    assert any(t["id"] == t_other and t.get("progress") == "Indexing shard 3" for t in before_tasks)
    before_items = [i for s in got["laneBefore"]["drawn"]["rows"].values() for i in s.get("items", ())]
    assert any(i["id"] == "out-proj/CH01" and i["status"] == "done" for i in before_items)
    after_tasks = [t for s in got["laneAfter"]["drawn"]["rows"].values() for t in s.get("tasks", ())]
    assert any(t["id"] == t_open and t["state"] == "stopped" for t in after_tasks) and got["blanked"] is False
    assert "Live lane summary" in got["askAfterEdit"]["screen"]
    assert got["decAfterEdit"]["drawn"]["el"] == "cc-page-dec"
    assert got["decAfterEdit"]["drawn"]["doc"]["summary"] == "Live decision story"
    assert closed_brief in got["closedTask"]["screen"]
    assert closed_brief in got["doneRun"]["screen"]
    assert got["doneRun"]["drawn"]["rows"]["b0"]["runs"][0]["result"] == done_result
    assert fail_brief in got["failRun"]["screen"]
    expected_api = {
        f"/api/item/{p_run}",
        f"/api/item/{r_done}",
        "/api/item/page-lane-out",
        f"/api/item/{t_closed}",
        f"/api/item/{r_fail}",
    }
    assert expected_api <= set(got["apiUrls"])


@pytest.mark.anyio
async def test_web_changed_coalesces_bursts_per_drive_without_postponing_steady_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def hang(id: str, effect: Effect, state: State) -> Outcome:
        await asyncio.Event().wait()
        raise AssertionError

    now = [1_700_000_200.0]
    daemon = Daemon(Log(tmp_path / "log.db"), defaultdict(lambda: hang), now=lambda: now[0])

    def make_drive(src: str, text: str, lane: str) -> tuple[str, str, str]:
        daemon.submit("owner.said", src, {"text": text})
        aid = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", aid, {"question": "route", "lane": lane, "channel": None})
        daemon.submit("task", aid, {"brief": f"Work for {lane}", "role": "builder", "needs": {"node": "work"}})
        tid = f"task-{daemon.state.seq}"
        return aid, tid, f"run-{daemon.state.seq}"

    d1, t1, r1_id = make_drive("web/d1", "Drive one", "lane-one")
    d2, t2, r2_id = make_drive("web/d2", "Drive two", "lane-two")

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async def connect(drive: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(f"GET /stream?drive={drive} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        first = await frames(r)
        assert first["view"]["drive"] == drive
        return r, w

    r1, w1 = await connect(d1)
    r1b, w1b = await connect(d1)
    r2, w2 = await connect(d2)

    projected: list[str | None] = []
    diffed = 0
    real_project, real_diff = web.project, web.diff_view

    def count_project(state: State, at: float, drive: str | None = None, about: str | None = None) -> dict[str, Any]:
        projected.append(drive)
        return real_project(state, at, drive, about)

    def count_diff(prev: Any, curr: Any, view: Any) -> dict[str, Any]:
        nonlocal diffed
        diffed += 1
        return real_diff(prev, curr, view)

    monkeypatch.setattr(web, "project", count_project)
    monkeypatch.setattr(web, "diff_view", count_diff)
    monkeypatch.setattr(web, "COALESCE", 0.08)

    try:
        daemon.submit("run.alive", r1_id, {"progress": "Read: a.py"})
        daemon.submit("run.alive", r1_id, {"progress": "Edit: b.py"})
        daemon.submit("run.alive", r2_id, {"progress": "Read: c.py"})
        daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Ship coalescing?"}})
        dec_burst = f"dec-{daemon.state.seq}"
        daemon.submit("owner.said", "web/burst", {"text": "Follow-up during burst", "about": dec_burst})
        daemon.submit("run.alive", r1_id, {"progress": "Bash: final"})
        daemon.submit("run.alive", r2_id, {"progress": "Bash: d2 final"})

        assert projected == [] and diffed == 0

        f1, f1b, f2 = await asyncio.wait_for(asyncio.gather(frames(r1), frames(r1b), frames(r2)), 1.0)
        assert len(projected) == 2 and set(projected) == {d1, d2} and diffed == 3
        assert channel.timer is None
        assert f1["seq"] == f1b["seq"] == f2["seq"] == daemon.state.seq
        assert f1["view"]["tasks"][t1]["progress"] == "Bash: final"
        assert f1b["view"] == f1["view"]
        assert f2["view"]["tasks"][t2]["progress"] == "Bash: d2 final"
        assert [n["body"] for n in f1["news"]] == ["Ship coalescing?"]
        assert [m["kind"] for m in f1["moments"]] == ["decide", "owner.said"]

        stop = asyncio.Event()
        sent = 0

        async def steady() -> None:
            nonlocal sent
            while not stop.is_set() and sent < 50:
                sent += 1
                daemon.submit("run.alive", r1_id, {"progress": f"Step {sent}"})
                await asyncio.sleep(0.02)

        producer = asyncio.create_task(steady())
        try:
            f_mid = await asyncio.wait_for(frames(r1), 1.0)
            assert not producer.done() and 1 <= sent < 50
            assert f_mid["view"]["tasks"][t1]["progress"].startswith("Step ")
        finally:
            stop.set()
            await producer
    finally:
        for w in (w1, w1b, w2):
            w.close()
        server.close()
        if channel.timer is not None:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()


@pytest.mark.anyio
async def test_uncertain_answer_receipt_reconciles_from_stream_without_resubmitting(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "Ship fix?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    d_commit = f"dec-{daemon.state.seq}"

    view0 = web.project(daemon.state, now)
    fp0 = web.fingerprints(view0)
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    delta_state, _ = reduce.reduce(
        daemon.state,
        Event(daemon.state.seq + 1, now + 1, "decision.answered", d_commit, {"answer": "Yes", "source": "web"}),
    )
    view_after_commit = web.project(delta_state, now + 1)
    commit_delta = web.diff_view(fp0, web.fingerprints(view_after_commit), view_after_commit)

    script = "\n".join(
        [
            f"const port = {port}, ccuToken = {json.dumps(channel.token)};",
            f"Date.now = () => {int((now + 1) * 1000)};",
            f"const dCommit = {json.dumps(d_commit)};",
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue', lastAnswer = null, warmed = true, focusId = null, focusIndex = 0;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const CSS = { escape: (s) => String(s) };",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const drafts = new Map(), receipts = new Map();",
            "const patched = {}, posts = [], frames = [];",
            "let esMsg = null, dropAsk = true;",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {}, inline = (t) => esc(t);",
            "const mergeMoments = () => [], humanizeMoments = (m) => m, queueSlots = () => view.queue;",
            "const currentActionItem = () => null;",
            "class EventSource { constructor() {} close() {}",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } }",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  if (p === '/act') {",
            "    const body = JSON.parse(o.body);",
            "    posts.push(body.action);",
            "    if (body.action === `answer:${dCommit}`) {",
            "      await rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "      throw new TypeError('Failed to fetch');",
            "    }",
            "    if (body.action.startsWith('ask:') && dropAsk) {",
            "      dropAsk = false; throw new TypeError('Failed to fetch');",
            "    }",
            "  }",
            "  return rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "token",
                    "readRoute",
                    "isQueuePage",
                    "formatWhen",
                    "answeredText",
                    "actionReceipt",
                    "choices",
                    "composer",
                    "renderReceipt",
                )
            ),
            "let activeId = null;",
            "function render() {",
            "  renderReceipt();",
            "  if (activeId) {",
            "    frames.push({ id: activeId, receipt: actionReceipt(activeId), footer: patched['#receipt'] ?? '' });",
            "  }",
            "}",
            fn("fetchItem", async_=True),
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            "(async () => {",
            "  connectStream();",
            "  esMsg({ data: JSON.stringify({",
            f"    view: {json.dumps(view0, default=sorted)}, history: [], more: null,",
            "  }) });",
            "  activeId = dCommit;",
            "  const commitOk = await act(`answer:${dCommit}`, 'Yes',",
            "    { receiptId: dCommit, label: 'Yes', answer: true });",
            "  const dupOk = await act(`answer:${dCommit}`, 'Yes',",
            "    { receiptId: dCommit, label: 'Yes', answer: true });",
            "  const commitUncertain = {",
            "    ok: commitOk,",
            "    dupOk,",
            "    receipt: actionReceipt(dCommit),",
            "    choices: choices({ id: dCommit, kind: 'decision', options: ['Yes', 'No'] }),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            f"  esMsg({{ data: JSON.stringify({{ view: {json.dumps(commit_delta, default=sorted)} }}) }});",
            "  const commitReconciled = {",
            "    decision: decisionOf(dCommit),",
            "    receiptLeft: receipts.has(dCommit),",
            "    choices: choices({ id: dCommit, kind: 'decision', options: ['Yes', 'No'] }),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  activeId = null;",
            "  const askDropOk = await act('ask:q1', 'Why?', { receiptId: 'ask:general', label: 'Question sent' });",
            "  const askForm = composer('', true);",
            "  const askRetryOk = await act('ask:q2', 'Why?', { receiptId: 'ask:general', label: 'Question sent' });",
            "  console.log(JSON.stringify({",
            "    posts, frames, commitUncertain, commitReconciled, askDropOk, askForm, askRetryOk,",
            "  }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    assert daemon.state[d_commit].answer == "Yes"
    assert got["posts"] == [f"answer:{d_commit}", "ask:q1", "ask:q2"]
    assert "Sending…" in got["frames"][0]["receipt"] and "Sending…" in got["frames"][0]["footer"]
    assert got["commitUncertain"]["ok"] is False and got["commitUncertain"]["dupOk"] is False
    for text in (got["commitUncertain"]["receipt"], got["commitUncertain"]["footer"]):
        assert (
            "Not recorded" not in text and "action-error" not in text and "✓ Sent" not in text and "Saved" not in text
        )
    assert "Undo" not in got["commitUncertain"]["footer"] and ">Yes<" not in got["commitUncertain"]["footer"]
    assert got["commitUncertain"]["choices"].count(" disabled") == 2
    assert "chosen" not in got["commitUncertain"]["choices"]
    assert not got["commitReconciled"]["receiptLeft"]
    assert got["commitReconciled"]["decision"]["open"] is False
    assert got["commitReconciled"]["decision"]["answer"] == "Yes"
    assert "Answered" in got["commitReconciled"]["choices"] and "Yes" in got["commitReconciled"]["choices"]
    assert f'data-undo="{d_commit}"' in got["commitReconciled"]["footer"]
    assert got["askDropOk"] is False and got["askRetryOk"] is True
    assert "muted" in got["askForm"] and "action-error" not in got["askForm"] and " disabled" not in got["askForm"]


@pytest.mark.anyio
async def test_confirmed_answer_shows_saved_and_chosen_before_coalesced_frame(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Ship fix?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    dec_id = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const decId = {json.dumps(dec_id)};
      const snap = () => ({{
        btns: [...document.querySelectorAll(`[data-answer="${{decId}}"]`)].map((b) => ({{
          value: b.dataset.value,
          chosen: b.classList.contains("chosen"),
          disabled: b.disabled,
          opacity: getComputedStyle(b).opacity,
        }})),
        receipt: document.querySelector(`[data-key="receipt-${{decId}}"]`)?.textContent?.trim() ?? "",
        cardUndo: Boolean(document.querySelector(`[data-key="card-${{decId}}"] [data-undo="${{decId}}"]`)),
        answered: document.querySelector(".answered")?.textContent?.trim() ?? "",
        footer: document.getElementById("receipt")?.textContent?.trim() ?? "",
        footerUndo: Boolean(document.querySelector(`#receipt [data-undo="${{decId}}"]`)),
      }});
      await window.__ccuReady();
      const statuses = [];
      const origFetch = window.fetch;
      window.fetch = async (...args) => {{
        const res = await origFetch(...args);
        if (String(args[0]) === "/act") statuses.push(res.status);
        return res;
      }};
      document.querySelector(`[data-answer="${{decId}}"][data-value="Yes"]`).click();
      await window.__ccuReady();
      const immediate = snap();
      if (!document.querySelector(".answered")) {{
        await new Promise((r) => {{
          const mo = new MutationObserver(() => {{
            if (document.querySelector(".answered")) {{ mo.disconnect(); r(); }}
          }});
          mo.observe(document.getElementById("screen"), {{ childList: true, subtree: true }});
        }});
      }}
      const settled = snap();
      document.querySelector(`[data-key="card-${{decId}}"] [data-undo="${{decId}}"]`).click();
      await window.__ccuReady();
      const undone = snap();
      document.documentElement.dataset.probe = JSON.stringify({{ statuses, immediate, settled, undone }});
    }})()"""
    try:
        dom, _ = await picture.capture(f"{base}#/item/{dec_id}", tmp_path / "saved-tap", size=(1280, 720), wait=wait_js)
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    match = re.search(r'data-probe="([^"]*)"', dom)
    assert match is not None
    probed = json.loads(html.unescape(match[1]))
    assert probed["statuses"] == [200, 200]
    assert daemon.state[dec_id].open is True and daemon.state[dec_id].answer is None
    imm, settled, undone = probed["immediate"], probed["settled"], probed["undone"]
    assert imm["answered"] == "" and imm["cardUndo"] is True and imm["footerUndo"] is True
    assert imm["receipt"].startswith("✓ Saved · Yes") and imm["footer"].startswith("✓ Saved · Roll back? · Yes")
    assert imm["btns"] == [
        {"value": "Yes", "chosen": True, "disabled": True, "opacity": "1"},
        {"value": "No", "chosen": False, "disabled": True, "opacity": "0.45"},
    ]
    assert settled["receipt"] == "" and "Answered" in settled["answered"] and "Yes" in settled["answered"]
    assert settled["cardUndo"] is True and settled["footerUndo"] is True and settled["btns"] == imm["btns"]
    assert undone["answered"] == "" and undone["receipt"] == "✓ Undone" and undone["footer"] == ""
    assert undone["cardUndo"] is False and undone["footerUndo"] is False
    assert undone["btns"] == [
        {"value": "Yes", "chosen": False, "disabled": False, "opacity": "1"},
        {"value": "No", "chosen": False, "disabled": False, "opacity": "1"},
    ]


@pytest.mark.anyio
async def test_dashboard_reloads_on_asset_mismatch_after_inflight_answer_and_editing_settle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Ship fix?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    dec_id = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    next_assets = "next-dashboard-build"
    orig_served, orig_act, orig_stream = web.served, channel.act, channel.stream
    served_paths: list[str] = []
    act_posts: list[str] = []
    streams: list[asyncio.StreamWriter] = []
    release_act = asyncio.Event()
    probe_html = (
        f'<!doctype html><html><body style="margin:0">'
        f'<iframe id="app" src="/#/item/{dec_id}" style="width:1280px;height:720px;border:0"></iframe>'
        f"</body></html>"
    ).encode()

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/upgrade":
            monkeypatch.setattr(web, "ASSETS", next_assets)
            for writer in streams:
                writer.close()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/release":
            release_act.set()
            return 200, picture.response(200, b"ok", "text/plain")
        served_paths.append(path)
        return orig_served(path, token, accept)

    async def wrapped_act(body: dict[str, str], allowed: bool) -> tuple[int, bytes]:
        act_posts.append(body["action"])
        await release_act.wait()
        reply = await orig_act(body, allowed)
        channel.flush()
        return reply

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(channel, "act", wrapped_act)
    monkeypatch.setattr(channel, "stream", wrapped_stream)

    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const decId = {json.dumps(dec_id)};
      const frame = document.getElementById("app");
      let loads = 1;
      let onLoad = null;
      frame.addEventListener("load", () => {{ loads += 1; onLoad?.(); }});
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const doc = () => frame.contentDocument;
      await frame.contentWindow.__ccuReady();
      const stages = [loads];

      let sawDrop = false;
      const reconnected = new Promise((r) => {{
        const conn = doc().getElementById("connection");
        const mo = new MutationObserver(() => {{
          const t = conn.textContent.trim();
          if (t === "Reconnecting") sawDrop = true;
          else if (sawDrop && t === "Connected") {{ mo.disconnect(); r(); }}
        }});
        mo.observe(conn, {{ childList: true, subtree: true, characterData: true }});
      }});
      doc().querySelector(`[data-answer="${{decId}}"][data-value="Yes"]`).click();
      await fetch("/test/upgrade");
      await reconnected;
      await raf2();
      stages.push(loads);

      const details = doc().querySelector(`[data-composer="${{decId}}"]`);
      details.open = true;
      const box = details.querySelector("textarea");
      box.focus();
      box.value = "Wait, check latency";
      box.dispatchEvent(new Event("input", {{ bubbles: true }}));
      await fetch("/test/release");
      if (!doc().querySelector(".answered")) {{
        await new Promise((r) => {{
          const mo = new MutationObserver(() => {{
            if (doc().querySelector(".answered")) {{ mo.disconnect(); r(); }}
          }});
          mo.observe(doc().getElementById("screen"), {{ childList: true, subtree: true }});
        }});
      }}
      await raf2();
      stages.push(loads);

      const reloaded = new Promise((r) => {{ onLoad = r; }});
      const liveBox = doc().querySelector(`[data-composer="${{decId}}"] textarea`);
      liveBox.focus();
      liveBox.value = "";
      liveBox.dispatchEvent(new Event("input", {{ bubbles: true }}));
      liveBox.blur();
      await reloaded;
      await frame.contentWindow.__ccuReady();
      await raf2();
      stages.push(loads);
      const assets = doc().querySelector("meta[name=ccu-assets]")?.content ?? "";
      document.documentElement.dataset.probe = JSON.stringify({{ loads: stages, assets }});
    }})()"""
    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "asset-reload", size=(1280, 720), wait=wait_js)
    finally:
        for writer in streams:
            writer.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    match = re.search(r'data-probe="([^"]*)"', dom)
    assert match is not None
    probed = json.loads(html.unescape(match[1]))
    assert probed == {"loads": [1, 1, 1, 2], "assets": next_assets}
    assert act_posts == [f"answer:{dec_id}"] and daemon.state[dec_id].answer == "Yes"
    assert served_paths.count("/") == 2 and served_paths.count("/app.js") == 2


def test_pr_card_renders_video_diagrams_sections_stack_and_actions_via_cc_ui() -> None:
    site = (web.SITE / "app.js").read_text()
    assert "function checks(" not in site
    assert "function riskPreview(" not in site
    assert "function embeddedChange(" not in site
    assert "event.composedPath" in site

    arch_json = json.dumps(
        {
            "arch": 1,
            "name": "pr-card",
            "title": "PR card pipeline",
            "nodes": [{"id": "ui", "name": "cc-ui", "role": "renders change blocks", "kind": "service"}],
        }
    )
    pr_body = "\n".join(
        [
            "## Summary",
            "Routes PR cards through cc-ui instead of hand-written HTML.",
            "",
            "## Show me",
            "https://cdn.example.com/demos/pr-42-7b2206c.webm",
            "",
            "Watch the demo video, then inspect the diagrams below.",
            "",
            "![Desktop view](https://cdn.example.com/shots/desktop.png)",
            "",
            '<picture><img alt="Open in Web" src="https://example.com/badge.png"></picture>',
            "",
            "## Architecture",
            "```arch",
            arch_json,
            "```",
            "",
            "```mermaid",
            "flowchart LR",
            "  Body[PR body] --> Card[cc-ui change]",
            "```",
            "",
            "## Stored data",
            "No schema migration.",
            "",
            "## What you'll hate most",
            "Shadow DOM focus needs composedPath.",
            "",
            "## Risk",
            "Video URLs must remain publicly readable.",
            "",
            "## Against the plan",
            "None.",
        ]
    )

    story = Story()
    story("owner.said", "C1/1.0", text="ship stacked pr cards", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="build base")
    run_id = f"run-{story.state.seq}"
    story("change.reported", "acme/queue#41", run=run_id, head=H1)
    story(
        "change.read",
        "acme/queue#41",
        asked=H1,
        head=H1,
        title="feat: base prep",
        body="## Summary\nBase prep.",
        state="open",
        base="main",
        branch="base-prep",
        files=["a.py"],
        comments=[],
        checks={"lint": "success"},
    )
    story("change.reported", "acme/queue#42", run=run_id, head=H2)
    story(
        "change.read",
        "acme/queue#42",
        asked=H2,
        head=H2,
        title="feat: cc-ui PR card",
        body=pr_body,
        state="open",
        base="base-prep",
        branch="pr-card",
        files=["cc_unichat/site/app.js", "cc_unichat/web.py"],
        comments=["## Refresher\nReuses cc-ui change cards across surfaces."],
        checks={"lint": "success", "test (3.13)": "failure"},
    )
    story(
        "github",
        "acme/queue",
        guid="rev-1",
        event="pull_request_review",
        numbers=[42],
        review={"login": "alice", "state": "APPROVED", "head": H2},
    )
    story(
        "github",
        "acme/queue",
        guid="rev-2",
        event="pull_request_review",
        numbers=[42],
        review={"login": "bob", "state": "APPROVED", "head": H1},
    )
    story("change.graded", "acme/queue#42", head=H2, read=H2, kind=None, verdict="red")

    proj = web.project(story.state, 100.0)
    pr_row = proj["changes"]["acme/queue#42"]
    assert pr_row["sections"]["summary"] == "Routes PR cards through cc-ui instead of hand-written HTML."
    assert pr_row["sections"]["refresher"] == "Reuses cc-ui change cards across surfaces."
    assert pr_row["sections"]["show_me"] == (
        "Watch the demo video, then inspect the diagrams below.\n\n"
        "![Desktop view](https://cdn.example.com/shots/desktop.png)"
    )
    assert "7b2206c.webm" in pr_row["sections"]["description"]

    page_view = pages.view(story.state, "page-lane-a", 100.0)
    waits = next(b for b in page_view["blocks"] if b["kind"] == "waits")
    page_pr = next(p for p in page_view["rows"][waits["id"]]["prs"] if p["id"] == "acme/queue#42")
    assert page_pr["sections"]["summary"] == "Routes PR cards through cc-ui instead of hand-written HTML."

    def fn(name: str) -> str:
        prefix = f"function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    helpers = "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0]
    lookups = "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0]
    humanizers = "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0]
    pr_cards = (
        "const PR_VIDEO_LINE" + site.split("const PR_VIDEO_LINE", 1)[1].split("\nfunction renderHostedCard", 1)[0]
    )

    script = "\n".join(
        [
            f"let view = {json.dumps(proj, default=sorted)};",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "let focusIndex = 0;",
            "const location = { hash: '#/queue' };",
            "const docs = new Map();",
            "const receipts = new Map();",
            "const drafts = new Map();",
            "const composers = new Set();",
            "const lastRunProgress = new Map();",
            "const lastTaskProgress = new Map();",
            "const fetchItem = () => {};",
            "const filteredQueue = () => view.queue, queueSlots = () => view.queue;",
            "const docPage = () => '';",
            "const postPage = () => '';",
            "const markdown = () => '';",
            "const relatedItems = () => '';",
            "const askLeadPage = () => null;",
            "const expandedUpdates = new Set();",
            "const wordsDisclosure = () => '';",
            "const hostedCardData = new WeakMap();",
            "const ccVisualRenderer = () => {};",
            "const ccLoadSteps = () => {};",
            "const optionReason = (_el, card) => card;",
            "const document = { createElement: () => ({ content: '', set innerHTML(v) { this.content = v; } }) };",
            (
                "const reconcile = (parent, content) => {"
                " parent.childrenHtml = content; parent.childNodes = content ? [content] : []; };"
            ),
            "const renderDocs = (host) => { host.synced = Boolean(host.childrenHtml); };",
            helpers,
            lookups,
            humanizers,
            pr_cards,
            *(
                fn(n)
                for n in (
                    "safeHref",
                    "link",
                    "token",
                    "relative",
                    "decodeSlack",
                    "shortUrl",
                    "slackLink",
                    "inline",
                    "formatWhen",
                    "withdrawnDetail",
                    "answeredText",
                    "subjectRow",
                    "optionComparison",
                    "isPrimaryDecision",
                    "pageDecisionId",
                    "pageCardTitle",
                    "pageLabel",
                    "renderHostedCard",
                    "wireCcPage",
                    "patch",
                    "runChip",
                    "actionReceipt",
                    "choices",
                    "composer",
                    "thread",
                    "focusCard",
                    "subject",
                    "guessKind",
                    "itemHTML",
                )
            ),
            "const qItem = view.queue.find((q) => q.change === 'acme/queue#42');",
            "const queueHtml = focusCard(qItem);",
            "const queueDoc = docs.get(`pr-focus-${qItem.id}`);",
            "route = { page: 'item', id: 'acme/queue#42', params: new URLSearchParams() };",
            "const pageHtml = itemHTML();",
            "const pageDoc = docs.get('pr-item-acme/queue#42');",
            f"const hostedCard = {json.dumps(page_pr | {'kind': 'pr'})};",
            "const hostedHtml = renderHostedCard(hostedCard);",
            "const hostedDoc = docs.get(`pr-embed-${qItem.id}`);",
            (
                "const rawBadge = parsePrBody('', { show_me: 'Watch the clip.\\n\\n"
                '<picture><img alt="Open in Web" src="https://example.com/badge.png"></picture>\' });'
            ),
            "const singleDiag = parsePrBody('## Flow\\n```mermaid\\nflowchart LR\\n  A --> B\\n```');",
            "const pendingReview = prReview({ head: 'h1', reviewed: [{ login: 'carol', state: 'PENDING' }] });",
            (
                "renderHostedCard({ kind: 'pr', id: 'b-inline', key: 'queue#44', title: 'Inline PR',"
                " status: 'review pending', tone: 'info', review: 'pending', blockKind: 'change' });"
            ),
            "const inlineChangeDoc = docs.get('pr-inline-b-inline');",
            "const pageEl = { _wired: false, shadowRoot: null, hasAttribute: () => false, addEventListener: () => {} };",
            "wireCcPage(pageEl);",
            (
                "const cardHost = { childrenHtml: '', childNodes: [], synced: false,"
                " replaceChildren() { this.childrenHtml = ''; this.childNodes = []; } };"
            ),
            "pageEl.cardRenderer(hostedCard, cardHost);",
            "cardHost.replaceChildren();",
            "cardHost.synced = false;",
            "pageEl.cardRenderer(hostedCard, cardHost);",
            "const rerendered = { html: cardHost.childrenHtml, synced: cardHost.synced };",
            (
                "console.log(JSON.stringify({ queueHtml, queueDoc, pageHtml, pageDoc, hostedHtml, hostedDoc, "
                "rawBadge, singleDiag, pendingReview, inlineChangeDoc, rerendered }));"
            ),
        ]
    )
    proc = subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)

    for html in (got["queueHtml"], got["pageHtml"], got["hostedHtml"]):
        assert '<cc-page headless class="doc-page pr-card-page"' in html
        assert "data-pr-card=" in html
    assert "Ask about this" not in got["queueHtml"] and "Ask about this" not in got["pageHtml"]
    assert got["rawBadge"]["sections"]["show_me"] == "Watch the clip."
    assert got["singleDiag"]["diagrams"] == [
        {"title": "Flow", "format": "mermaid", "source": "flowchart LR\n  A --> B"}
    ]
    assert got["rerendered"]["synced"] is True
    assert '<cc-page headless class="doc-page pr-card-page"' in got["rerendered"]["html"]

    for key in ("queueDoc", "pageDoc", "hostedDoc", "inlineChangeDoc"):
        pages.check(got[key])
    inline_block = got["inlineChangeDoc"]["blocks"][0]
    assert (inline_block["status"], inline_block["tone"], inline_block["review"]) == (
        "review pending",
        "info",
        "pending",
    )

    block = got["pageDoc"]["blocks"][0]
    assert block["kind"] == "change"
    assert block["media"] == [
        {"kind": "video", "src": "https://cdn.example.com/demos/pr-42-7b2206c.webm"},
        {"kind": "image", "src": "https://cdn.example.com/shots/desktop.png", "alt": "Desktop view"},
    ]
    assert [d.get("format") or "arch" for d in block["diagrams"]] == ["arch", "mermaid"]
    assert "title" not in block["diagrams"][0]
    assert block["diagrams"][0]["arch"]["name"] == "pr-card"
    assert block["diagrams"][1] == {
        "format": "mermaid",
        "source": "flowchart LR\n  Body[PR body] --> Card[cc-ui change]",
    }
    assert block["sections"]["summary"] == "Routes PR cards through cc-ui instead of hand-written HTML."
    assert block["sections"]["refresher"] == "Reuses cc-ui change cards across surfaces."
    assert block["sections"]["show_me"] == "Watch the demo video, then inspect the diagrams below."
    assert block["sections"]["stored_data"] == "No schema migration."
    assert block["sections"]["hate_most"] == "Shadow DOM focus needs composedPath."
    assert "plan" not in block["sections"]
    assert "body" not in block["sections"]
    assert block["risk"] == "Video URLs must remain publicly readable."
    assert block["blocker"] == "test (3.13) failed"
    assert block["checks"]["state"] == "fail"
    assert block["checks"]["failing"] == ["test (3.13)"]
    assert block["review"] == {
        "decision": "approved",
        "reviewers": [{"author": "alice", "state": "approved"}, {"author": "bob", "state": "stale"}],
    }
    assert got["pendingReview"] == {
        "decision": "pending",
        "reviewers": [{"author": "carol", "state": "pending"}],
    }
    assert block["stack"]["position"] == 2 and block["stack"]["total"] == 2
    assert [i["key"] for i in block["stack"]["items"]] == ["queue#41", "queue#42"]
    assert block["options"] == ["Merge", "Hold"]
    assert block["head"] == H2


@pytest.mark.anyio
async def test_mermaid_hides_raw_source_while_rendering(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Show flow"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit(
        "page",
        "ask-1",
        {
            "title": "Flow",
            "blocks": [{"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A[Start] --> B[Done]"}],
        },
    )
    page_id = f"page-{daemon.state.seq}"

    channel, release = web.Web(daemon), asyncio.Event()

    async def serve(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        try:
            raw = await r.readuntil(b"\r\n\r\n")
        except (ConnectionError, asyncio.IncompleteReadError):
            w.close()
            return
        if raw.startswith(b"GET /visuals.js "):
            await release.wait()
        elif raw.startswith(b"GET /release-visuals "):
            release.set()
            w.write(web.response(200, b"ok"))
            await w.drain()
            w.close()
            return
        buf = asyncio.StreamReader()
        buf.feed_data(raw)
        buf.feed_eof()
        await channel.handle(buf, w, True)

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = """(async () => {
      const figOf = () =>
        document.querySelector("#cc-page-view")?.shadowRoot?.querySelector('[data-cc-visual="mermaid"]');
      await new Promise((r) => {
        const tick = () => (figOf()?.dataset.ccVisualState === "loading" ? r() : requestAnimationFrame(tick));
        tick();
      });
      await new Promise((r) => requestAnimationFrame(r));
      const snap = (f) => ({
        state: f.dataset.ccVisualState ?? null,
        hasCode: Boolean(f.querySelector(".cc-code-wrap")),
        hasLoading: Boolean(f.querySelector(".cc-visual-loading")),
        hasSvg: Boolean(f.querySelector("svg")),
        raw: f.textContent.includes("flowchart LR"),
        height: Math.round(f.getBoundingClientRect().height),
      });
      const loading = snap(figOf());
      await fetch("/release-visuals");
      await window.__ccuReady();
      const ready = snap(figOf());
      document.documentElement.dataset.probe = JSON.stringify({ loading, ready });
    })()"""
    try:
        dom, _ = await picture.capture(
            f"{base}#/page/{page_id}", tmp_path / "mermaid-loading", size=(1280, 720), wait=wait_js
        )
    finally:
        release.set()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    match = re.search(r'data-probe="([^"]*)"', dom)
    assert match is not None
    probed = json.loads(html.unescape(match[1]))
    assert probed["loading"] == {
        "state": "loading",
        "hasCode": False,
        "hasLoading": True,
        "hasSvg": False,
        "raw": False,
        "height": probed["loading"]["height"],
    }
    assert probed["loading"]["height"] > 0
    assert probed["ready"] == {
        "state": "ready",
        "hasCode": False,
        "hasLoading": False,
        "hasSvg": True,
        "raw": False,
        "height": probed["ready"]["height"],
    }


@pytest.mark.anyio
async def test_wide_mermaid_shows_scroll_cue_and_fade_at_390(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    wide = (
        "flowchart LR\n"
        "  A[Receive order] --> B[Validate items] --> C[Reserve stock]"
        " --> D[Authorize card] --> E[Write ledger] --> F[Publish event] --> G[Send receipt]"
    )
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Show pipeline"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit(
        "page",
        "ask-1",
        {"title": "Pipeline", "blocks": [{"kind": "visual", "visual": "mermaid", "source": wide}]},
    )
    page_id = f"page-{daemon.state.seq}"

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = """(async () => {
      await window.__ccuReady();
      const fig = document.querySelector("#cc-page-view")?.shadowRoot?.querySelector('[data-cc-visual="mermaid"]');
      const box = fig?.querySelector("[data-cc-scroll-box]"), track = box?.querySelector("[data-cc-scroll-track]");
      const hint = box?.querySelector(":scope > .cc-scroll-hint"), bar = fig?.querySelector(".cc-visual-bar");
      const settle = async () => {
        await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
        if (box) await Promise.all(box.getAnimations({ subtree: true }).map((a) => a.finished.catch(() => {})));
        await new Promise((r) => requestAnimationFrame(r));
      };
      const snap = () => {
        const before = box ? getComputedStyle(box, "::before") : null;
        const after = box ? getComputedStyle(box, "::after") : null;
        const hR = hint?.getBoundingClientRect(), tR = track?.getBoundingClientRect(), bR = bar?.getBoundingClientRect();
        return {
          boxClass: Boolean(box?.classList.contains("cc-scroll-box")),
          barOutside: Boolean(box && bar && !box.contains(bar)),
          clientW: track?.clientWidth ?? 0, scrollW: track?.scrollWidth ?? 0,
          left: box?.dataset.scrollLeft ?? null, right: box?.dataset.scrollRight ?? null,
          hintText: hint?.textContent ?? null, hintDisplay: hint ? getComputedStyle(hint).display : null,
          hintW: hR ? Math.round(hR.width) : 0,
          stacked: Boolean(hR && tR && bR && hR.top >= tR.bottom && bR.top >= hR.bottom),
          before: [before?.content ?? null, before?.opacity ?? null],
          after: [after?.content ?? null, after?.opacity ?? null, after?.backgroundImage?.includes("linear-gradient")],
        };
      };
      await settle();
      const start = snap();
      if (track) track.scrollLeft = track.scrollWidth;
      await settle();
      document.documentElement.dataset.probe = JSON.stringify({ start, end: snap() });
    })()"""
    try:
        dom, _ = await picture.capture(
            f"{base}#/page/{page_id}", tmp_path / "mermaid-scroll-390", size=(390, 720), wait=wait_js
        )
    finally:
        server.close()
        for timer in (channel.timer, daemon.timer):
            if timer:
                timer.cancel()
        for task in daemon.running:
            task.cancel()

    match = re.search(r'data-probe="([^"]*)"', dom)
    assert match is not None
    probed = json.loads(html.unescape(match[1]))
    start, end = probed["start"], probed["end"]
    assert start["boxClass"] is True and start["barOutside"] is True and start["stacked"] is True
    assert 0 < start["clientW"] < 390 and start["scrollW"] > start["clientW"] + 100
    assert (start["left"], start["right"]) == (None, "1")
    assert start["hintText"] == "Scroll →" and start["hintDisplay"] == "flex" and start["hintW"] > 0
    assert start["before"] == ['""', "0"] and start["after"] == ['""', "1", True]
    assert (end["left"], end["right"], end["hintDisplay"]) == ("1", None, "none")
    assert end["before"] == ['""', "1"] and end["after"] == ['""', "0", True]


@pytest.mark.anyio
async def test_drive_switch_shows_destination_loading_and_retires_old_stream(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)

    def make_drive(src: str, text: str, lane: str) -> str:
        daemon.submit("owner.said", src, {"text": text})
        aid = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", aid, {"question": "route", "lane": lane, "channel": None})
        daemon.submit("task", aid, {"brief": f"Work for {lane}", "needs": {"node": "work"}})
        return aid

    d1 = make_drive("web/d1", "First drive", "lane-one")
    d2 = make_drive("web/d2", "Second drive", "lane-two")
    v1, v2 = web.project(daemon.state, now, drive=d1), web.project(daemon.state, now, drive=d2)

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    r1, w1 = await asyncio.open_connection("127.0.0.1", port)
    try:
        w1.write(f"GET /stream?drive={d1} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        first = await frames(r1)
        assert first["view"]["drive"] == d1 and list(channel.drives.values()) == [d1]
        w1.close()
        await w1.wait_closed()
        for _ in range(50):
            if not channel.streams:
                break
            await asyncio.sleep(0.01)
        assert not channel.streams and not channel.digests and not channel.drives
    finally:
        w1.close()
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    hash_fn = site.split("window.addEventListener('hashchange'", 1)[1].split("\ndocument.addEventListener", 1)[0]
    script = "\n".join(
        [
            f"const d1 = {json.dumps(d1)}, d2 = {json.dumps(d2)};",
            f"const v1 = {json.dumps(v1, default=sorted)}, v2 = {json.dumps(v2, default=sorted)};",
            "let view = null, moments = [], older = null, historyRange = null, onHash = null;",
            "let lastHash = `#/queue?drive=${d1}`, warmed = true;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams(`drive=${d1}`) };",
            "let routeFromCustom = false, pendingCustomHash = null, focusId = null, focusIndex = 0;",
            "let mapSelected = null, historyLimit = 60;",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const window = { addEventListener(_k, f) { onHash = f; }, scrollY: 0, scrollTo() {} };",
            "const scrolls = new Map(), receipts = new Map(), docs = new Map(), patched = {}, sources = [];",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const patch = (s, h) => { patched[s] = h; };",
            "const document = { title: '', querySelectorAll: () => [] };",
            "const bandEl = { hidden: false }, ctxEl = { hidden: false };",
            "const stubEl = { querySelectorAll: () => [], classList: { toggle() {} },"
            " hidden: false, open: false, close() {} };",
            "const $ = (s) => (s === '#attention-band' ? bandEl : s === '#context' ? ctxEl : stubEl);",
            "const icon = () => '', sidebarPagesHTML = () => '', isQueuePage = () => false, hideCitation = () => {};",
            "const filteredQueue = () => [], currentActionItem = () => null, renderReceipt = () => {};",
            "const queueHTML = () => `<div class='q'>${view.drive}</div>`, renderDocs = () => {};",
            "const renderCcPages = () => {}, renderMap = () => {};",
            "const renderContext = () => { patched['#context'] = view.drive; ctxEl.hidden = false; };",
            "const notify = () => {}, reviewOpenItem = () => {}, mergeMoments = () => [], humanizeMoments = (m) => m;",
            "function setConnection(h) { patch('#connection', h); patch('#mobile-connection', h); }",
            "class EventSource {",
            "  constructor(u) { this.url = u; this.closed = false; this.h = {}; sources.push(this); }",
            "  addEventListener(k, f) { (this.h[k] ??= []).push(f); }",
            "  emit(k, e) { for (const f of this.h[k] ?? []) f(e); }",
            "  close() { this.closed = true; }",
            "}",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(fn(n) for n in ("readRoute", "safeHref", "link", "queueHref", "filters", "driveSwitcherHTML")),
            *(fn(n) for n in ("renderChrome", "renderPage", "render")),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            f"window.addEventListener('hashchange'{hash_fn}",
            "connectStream(d1, '');",
            "sources[0].emit('open');",
            "sources[0].emit('message', { data: JSON.stringify({ view: v1, history: [], more: null }) });",
            "location.hash = `#/queue?drive=${d2}`; onHash();",
            "const loading = { closed0: sources[0].closed, urls: sources.map((s) => s.url), viewNull: view === null,",
            "  title: document.title, head: patched['#page-heading'], screen: patched['#screen'],",
            "  col: patched['#collections'], band: patched['#attention-band'], bandHidden: bandEl.hidden,",
            "  ctx: patched['#context'], ctxHidden: ctxEl.hidden, conn: patched['#connection'] };",
            "sources[0].emit('message', { data: JSON.stringify({ view: v1, history: [], more: null }) });",
            "sources[0].emit('open'); sources[0].emit('error');",
            "const afterStale = { viewNull: view === null, hash: location.hash, screen: patched['#screen'],",
            "  conn: patched['#connection'] };",
            "sources[1].emit('open');",
            "sources[1].emit('message', { data: JSON.stringify({ view: v2, history: [], more: null }) });",
            "const loaded = { drive: view?.drive, head: patched['#page-heading'], screen: patched['#screen'],",
            "  conn: patched['#connection'] };",
            "console.log(JSON.stringify({ loading, afterStale, loaded }));",
        ]
    )
    got = json.loads(subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True).stdout)
    assert got["loading"]["closed0"] is True and got["loading"]["viewNull"] is True
    assert got["loading"]["urls"] == [f"/stream?drive={d1}", f"/stream?drive={d2}"]
    assert "First drive" not in got["loading"]["head"] + got["loading"]["screen"] + got["loading"]["title"]
    assert "Second drive" in got["loading"]["head"] and "Second drive" in got["loading"]["screen"]
    assert "Loading…" in got["loading"]["screen"] and "Connecting" in got["loading"]["conn"]
    summary = got["loading"]["col"].split("<summary", 1)[1].split("</summary>", 1)[0]
    assert "Second drive" in summary and "First drive" not in summary
    assert got["loading"]["band"] == "" and got["loading"]["bandHidden"] is True
    assert got["loading"]["ctx"] == "" and got["loading"]["ctxHidden"] is True
    assert got["afterStale"] == {
        "viewNull": True,
        "hash": f"#/queue?drive={d2}",
        "screen": got["loading"]["screen"],
        "conn": got["loading"]["conn"],
    }
    assert got["loaded"]["drive"] == d2 and "Second drive" in got["loaded"]["head"]
    assert d2 in got["loaded"]["screen"] and "Loading…" not in got["loaded"]["screen"]
    assert "Connected" in got["loaded"]["conn"]


@pytest.mark.anyio
@pytest.mark.parametrize("size", [(390, 844), (1280, 720)], ids=["phone", "desktop"])
@pytest.mark.parametrize(
    "case",
    ["own", "conflict", "decision", "pr", "loading-item", "loading-page", "alias-loading", "alias", "alias-card"]
    + ["queue", "lane", "first-item", "first-alias", "now-409", "fold-409", "drive", "page-held", "alias-held"],
)
async def test_u_and_footer_undo_only_the_decision_the_view_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, size: tuple[int, int]
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Ship fixes?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", "ask-1", {"brief": "fix it", "needs": {"node": "work"}})
    daemon.submit("change.reported", PR, {"run": f"run-{daemon.state.seq}", "head": H1})
    daemon.submit("change.read", PR, {"asked": H1, "head": H1, **READ})
    daemon.submit("change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})
    ids = {}
    for name in ("B", "open", "row-missing"):
        daemon.submit("decide", "ask-1", {"doc": {**QUESTION, "title": f"Ship {name}?"}})
        ids[name] = f"dec-{daemon.state.seq}"
    refused = {"kind": "publish", "error": "refused", "refused": {"post": f"post-{daemon.state.seq}"}}
    daemon.submit("effect.failed", f"{daemon.state.seq}.0", refused)
    b, gone, open_id = ids["B"], ids["row-missing"], ids["open"]
    daemon.submit("page", gone, {"title": "Ship row-missing?", "blocks": [{"kind": "text", "text": "Archived."}]})
    if case in ("alias", "alias-card"):
        daemon.submit("page", open_id, {"title": "Ship open?", "blocks": [{"kind": "text", "text": "Why now."}]})
    if case == "drive":
        daemon.submit("owner.said", "web/2", {"text": "Second drive"})
        other_drive = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", other_drive, {"question": "route", "lane": "lane-two", "channel": None})
        daemon.submit("task", other_drive, {"brief": "other work", "needs": {"node": "work"}})
    if case == "now-409" and size[0] < 600:
        for n in range(24):
            daemon.submit("task", "ask-1", {"brief": f"step {n}", "needs": {"node": "work"}})
    if case == "fold-409":
        folded = {"kind": "cards", "items": [b], "fold": True, "title": "Answered"}
        daemon.submit("page", "ask-1", {"title": "Rollout notes", "blocks": [folded]})
        general = f"page-{daemon.state.seq}"
    a, target, hold = {
        "own": (ids["open"], f"#/item/{b}", []),
        "conflict": (ids["open"], f"#/item/{b}", []),
        "decision": (ids["open"], f"#/item/{ids['open']}", []),
        "pr": (APPROVAL, f"#/item/{quote(PR, safe='')}", []),
        "loading-item": (gone, f"#/item/{gone}", [gone]),
        "loading-page": (gone, f"#/page/page-{gone}", [gone, f"page-{gone}"]),
        "alias-loading": (gone, f"#/item/page-{gone}", [gone, f"page-{gone}"]),
        "first-item": (gone, f"#/item/{gone}", []),
        "first-alias": (gone, f"#/item/page-{gone}", []),
        "alias": (open_id, f"#/item/page-{open_id}", []),
        "alias-card": (open_id, f"#/item/page-{open_id}", []),
        "queue": (open_id, f"#/queue/{open_id}", []),
        "lane": (open_id, f"#/lane/{quote(MAIN, safe='')}?focus={open_id}", []),
        "now-409": (open_id, "#/now", []),
        "fold-409": (open_id, f"#/page/{general}" if case == "fold-409" else "", []),
        "page-held": (open_id, f"#/page/page-{open_id}", [open_id, f"page-{open_id}"]),
        "alias-held": (open_id, f"#/item/page-{open_id}", [open_id, f"page-{open_id}"]),
        "drive": (open_id, f"#/now?drive={other_drive}" if case == "drive" else "", []),
    }[case]

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    frames = """window.frames = 0;
      window.holdStream = false;
      window.queued = [];
      window.EventSource = class extends EventSource {
        constructor(...args) {
          super(...args);
          this.held = window.holdStream;
          this.addEventListener("message", () => { window.frames += 1; });
        }
        addEventListener(type, fn, ...rest) {
          const wrapped = (e) => (type === "message" && this.held ? queued.push(() => fn(e)) : fn(e));
          super.addEventListener(type, wrapped, ...rest);
        }
      };
      window.release = () => { holdStream = false; queued.splice(0).forEach((f) => f()); };"""
    setup = """(async () => {
      window.raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      window.find = (sel) => document.querySelector(sel)
        ?? [...document.querySelectorAll("cc-page")].map((p) => p.shadowRoot?.querySelector(sel)).find(Boolean);
      window.until = async (sel) => { let el; while (!(el = find(sel))) await raf2(); return el; };
      window.settled = async () => { await raf2(); while (statuses.length < acts.length) await raf2(); await raf2(); };
      await window.__ccuReady();
      window.acts = [];
      window.statuses = [];
      window.held = [];
      const origFetch = window.fetch, hold = HOLD;
      let rival = RIVAL;
      const headers = () => ({ "X-Ccu-Token": document.querySelector("meta[name=ccu-token]").content });
      window.fetch = async (...args) => {
        const url = String(args[0]);
        if (hold.includes(decodeURIComponent(url.split("?")[0]))) return held.push(url), new Promise(() => {});
        if (url !== "/act") return origFetch(...args);
        const body = JSON.parse(args[1].body);
        acts.push(body.action);
        if (rival && [`undo:${rival}`, `key:${rival}`].includes(body.action)) {
          const undo = { action: `undo:${rival}`, value: "", answer_seq: body.answer_seq };
          for (const other of [undo, { action: `answer:${rival}`, value: "No" }])
            await origFetch("/act", { method: "POST", headers: headers(), body: JSON.stringify(other) });
          rival = null;
        }
        const res = await origFetch(...args);
        statuses.push(res.status);
        return res;
      };
    })()"""
    setup = setup.replace("HOLD", json.dumps([f"/api/item/{id}" for id in hold]))
    setup = setup.replace("RIVAL", json.dumps(b if case in ("conflict", "now-409", "fold-409") else None))
    seen = """(async () => {
      await settled();
      return {
        footer: document.querySelector("#receipt span")?.textContent ?? "",
        undo: [...document.querySelectorAll("#receipt [data-undo]")].map((el) => el.dataset.undo),
        inline: [...document.querySelectorAll(".pr-card-undo [data-undo]")].map((el) => el.dataset.undo),
      };
    })()"""
    card, footer = f"[data-key=card-{b}]", "#receipt [data-undo]"
    point = """(async () => {
      const el = await until(SEL);
      el.scrollIntoView({ block: "center" });
      await raf2();
      const r = el.getBoundingClientRect();
      return [r.x + r.width / 2, r.y + r.height / 2];
    })()"""

    async def drive(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]

        async def click(sel: str) -> None:
            x, y = await devtools.evaluate(point.replace("SEL", json.dumps(sel)), session)
            for kind in ("mouseMoved", "mousePressed", "mouseReleased"):
                at = {"type": kind, "x": x, "y": y, "button": "left", "clickCount": 1}
                await devtools.call("Input.dispatchMouseEvent", at, session)

        async def look() -> dict[str, object]:
            got = await devtools.evaluate(seen, session)
            return got | {k: [daemon.state[v].open, daemon.state[v].answer] for k, v in (("A", a), ("B", b))}

        async def press_u(scroll: str = "") -> dict[str, object]:
            if scroll:
                await devtools.evaluate(f"find({json.dumps(scroll)})?.scrollIntoView({{ block: 'center' }})", session)
                await devtools.evaluate("raf2()", session)
            for kind in ("keyDown", "keyUp"):
                key = {"type": kind, "key": "u", "code": "KeyU", "text": "u", "windowsVirtualKeyCode": 85}
                await devtools.call("Input.dispatchKeyEvent", key, session)
            return await look()

        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        metrics = {"width": size[0], "height": size[1], "deviceScaleFactor": 1, "mobile": size[0] < 600}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        await devtools.call("Page.addScriptToEvaluateOnNewDocument", {"source": frames}, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])
        await devtools.evaluate(setup, session)
        if case == "pr":
            await devtools.evaluate(f'location.hash = "{target}"', session)
            await click(f'[data-cc-answer="{APPROVAL}"][data-cc-label="Merge"]')
            await devtools.evaluate("(async () => { await settled(); window.answeredAt = frames; })()", session)
        for answered in [a, b] if case in ("alias", "alias-card") else [b]:
            await devtools.evaluate(f'location.hash = "#/item/{answered}"', session)
            await click(f'[data-answer="{answered}"][data-value="Yes"]')
            await devtools.evaluate(
                f'(async () => {{ await settled(); await until("[data-key=card-{answered}] .answered"); }})()', session
            )
        steps = {}
        if case.startswith("first-"):
            x, y = await devtools.evaluate(point.replace("SEL", json.dumps("#receipt [data-undo]")), session)
            hit = f"document.elementFromPoint({x}, {y})?.closest('[data-undo]')?.dataset.undo ?? null"
            before = await look() | {"hit": await devtools.evaluate(hit, session)}
            await devtools.evaluate('find("#receipt [data-undo]").focus()', session)
            await devtools.evaluate(f'holdStream = true; location.hash = "{target}"', session)
            await devtools.evaluate("(async () => { while (!queued.length) await raf2(); })()", session)
            for key in (("Enter", "Enter", "\r", 13), (" ", "Space", " ", 32), ("u", "KeyU", "u", 85)):
                for kind in ("keyDown", "keyUp"):
                    at = dict(zip(("key", "code", "text", "windowsVirtualKeyCode"), key, strict=True))
                    await devtools.call("Input.dispatchKeyEvent", at | {"type": kind}, session)
            held = await look() | {"hit": await devtools.evaluate(hit, session)}
            if size[0] < 600:
                await devtools.call("Emulation.setTouchEmulationEnabled", {"enabled": True}, session)
                for kind, points in (("touchStart", [{"x": x, "y": y}]), ("touchEnd", [])):
                    await devtools.call("Input.dispatchTouchEvent", {"type": kind, "touchPoints": points}, session)
            else:
                for kind in ("mouseMoved", "mousePressed", "mouseReleased"):
                    at = {"type": kind, "x": x, "y": y, "button": "left", "clickCount": 1}
                    await devtools.call("Input.dispatchMouseEvent", at, session)
            tapped = await look() | {"queued": await devtools.evaluate("queued.length > 0", session)}
            await devtools.evaluate("window.mark = frames; release()", session)
            await devtools.evaluate("(async () => { while (frames <= mark) await raf2(); })()", session)
            steps = {"before": before, "held": held, "tap": tapped, "view": await look()}
        else:
            if case.endswith("-held"):
                await devtools.evaluate("window.mark = frames", session)
                daemon.submit("decision.answered", a, {"answer": "No"})
                await devtools.evaluate("(async () => { while (frames <= mark) await raf2(); })()", session)
            await devtools.evaluate(f'location.hash = "{target}"', session)
        ready = {
            "pr": "(async () => { while (frames <= answeredAt) await raf2(); })()",
            "loading-item": "(async () => { while (!held.length) await raf2(); })()",
            "loading-page": "(async () => { while (!held.length) await raf2(); })()",
            "alias-loading": "(async () => { while (!held.length) await raf2(); })()",
            "first-item": "null",
            "first-alias": "null",
            "now-409": 'until("#receipt [data-undo]")',
            "fold-409": f'(async () => {{ await until("{card} .answered [data-undo]"); await until("{footer}"); }})()',
            "page-held": "(async () => { while (!held.length) await raf2(); })()",
            "alias-held": "(async () => { while (!held.length) await raf2(); })()",
            "drive": '(async () => { while (!find(".drive-current")?.textContent.includes("Second")) await raf2() })()',
        }.get(case, f'until("[data-key=card-{b if case in ("own", "conflict") else a}]")')
        await devtools.evaluate(ready, session)
        steps = steps or {"view": await look()}
        if case == "alias-card":
            await devtools.evaluate("window.mark = frames", session)
            await click(f'.answered [data-undo="{a}"]')
            await devtools.evaluate(
                "(async () => { await settled(); while (frames <= mark) await raf2(); })()", session
            )
            steps["card"] = await look()
        if case == "now-409":
            top = f'find("{footer}").getBoundingClientRect().top'
            below = f"(async () => {{ scrollTo(0, 0); await raf2(); return scrollY === 0 && {top} >= innerHeight; }})()"
            steps["view"]["below"] = await devtools.evaluate(below, session)
        if case == "fold-409":
            hidden = f'(el => [el.dataset.answerSeq, el.disabled, el.checkVisibility()])(find("{card} [data-undo]"))'
            seq, *_ = await devtools.evaluate(hidden, session)
            steps["u"] = await press_u(footer)
            winner = f'[undefined, "{seq}"].includes(find("{card} [data-undo]")?.dataset.answerSeq)'
            await devtools.evaluate(f"(async () => {{ while ({winner}) await raf2(); }})()", session)
            steps["hidden"] = (await devtools.evaluate(hidden, session))[1:]
            steps["u2"] = await press_u()
            x, y = await devtools.evaluate(point.replace("SEL", json.dumps("details.cc-fold > summary")), session)
            if size[0] < 600:
                await devtools.call("Emulation.setTouchEmulationEnabled", {"enabled": True}, session)
                for kind, points in (("touchStart", [{"x": x, "y": y}]), ("touchEnd", [])):
                    await devtools.call("Input.dispatchTouchEvent", {"type": kind, "touchPoints": points}, session)
            else:
                for kind in ("mouseMoved", "mousePressed", "mouseReleased"):
                    at = {"type": kind, "x": x, "y": y, "button": "left", "clickCount": 1}
                    await devtools.call("Input.dispatchMouseEvent", at, session)
            opened = '(async () => { while (!find("details.cc-fold")?.open) await raf2(); })()'
            await devtools.evaluate(opened, session)
            steps["opened"] = await press_u(f"{card} [data-undo]")
        elif case not in ("own", "conflict"):
            steps["u"] = await press_u()
        if case == "now-409":
            steps["shown"] = await press_u(footer)
            await devtools.evaluate("window.mark = frames", session)
            daemon.submit("decide", "ask-1", {"doc": {**QUESTION, "title": "Ship later?"}})
            await devtools.evaluate("(async () => { while (frames <= mark) await raf2(); await raf2(); })()", session)
            steps["u2"] = await press_u()
        await click(
            await devtools.evaluate('find("#receipt [data-undo]") ? "#receipt [data-undo]" : "#receipt"', session)
        )
        steps["footer"] = await look()
        return json.dumps(steps | {"acts": await devtools.evaluate("[acts, statuses]", session)}), b""

    monkeypatch.setattr(picture, "drive", drive)
    try:
        probe, _ = await picture.capture(f"{base}#/item/{b}", tmp_path / "named-undo", size=size)
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(probe)
    saved, open_, yes = "Ship B? · Yes", [True, None], [False, "Yes"]
    other = {"footer": "", "undo": [], "inline": [], "A": open_, "B": yes}
    first = [f"answer:{b}"]
    shown, lost = {**other, "footer": saved, "undo": [b]}, {**other, "footer": web.UNDONE, "B": [False, "No"]}
    below = got["view"].pop("below", True)
    assert below or size[0] > 600
    expected = {
        "own": {
            "view": shown,
            "footer": {**other, "footer": "", "B": open_},
            "acts": [[*first, f"undo:{b}"], [200, 200]],
        },
        "conflict": {
            "view": shown,
            "footer": {**other, "footer": web.UNDONE, "B": [False, "No"]},
            "acts": [[*first, f"undo:{b}"], [200, 409]],
        },
        "decision": {"view": other, "u": other, "footer": other, "acts": [first, [200]]},
        "pr": {
            "view": {**other, "inline": [APPROVAL], "A": [False, "Merge"]},
            "u": other,
            "footer": other,
            "acts": [[f"review:{PR}", f"answer:{APPROVAL}", *first, f"key:{APPROVAL}"], [200, 200, 200, 200]],
        },
        "loading-item": {"view": other, "u": other, "footer": other, "acts": [first, [200]]},
        "loading-page": {"view": other, "u": other, "footer": other, "acts": [first, [200]]},
        "alias-loading": {"view": other, "u": other, "footer": other, "acts": [first, [200]]},
        "alias": {
            "view": {**other, "A": yes},
            "u": other,
            "footer": other,
            "acts": [[f"answer:{a}", *first, f"key:{a}"], [200, 200, 200]],
        },
        "alias-card": {
            "view": {**other, "A": yes},
            "card": other,
            "u": other,
            "footer": other,
            "acts": [[f"answer:{a}", *first, f"undo:{a}"], [200, 200, 200]],
        },
        "queue": {"view": other, "u": other, "footer": other, "acts": [first, [200]]},
        **{
            name: {
                "before": {**other, "footer": saved, "undo": [b], "hit": b},
                "held": {**other, "hit": None},
                "tap": {**other, "queued": True},
                "view": other,
                "u": other,
                "footer": other,
                "acts": [first, [200]],
            }
            for name in ("first-item", "first-alias")
        },
        "lane": {"view": other, "u": other, "footer": other, "acts": [first, [200]]},
        "now-409": {
            "view": shown,
            "u": shown if below else lost,
            "shown": lost,
            "u2": lost,
            "footer": lost,
            "acts": [[*first, f"key:{b}"], [200, 409]],
        },
        "fold-409": {
            "view": shown,
            "u": lost,
            "hidden": [False, False],
            "u2": lost,
            "opened": {**other, "B": open_},
            "footer": {**other, "B": open_},
            "acts": [[*first, f"key:{b}", f"key:{b}"], [200, 409, 200]],
        },
        "drive": {"view": other, "u": other, "footer": other, "acts": [first, [200]]},
        **{
            name: {
                "view": (slack := {**other, "A": [False, "No"]}),
                "u": slack,
                "footer": slack,
                "acts": [first, [200]],
            }
            for name in ("page-held", "alias-held")
        },
    }
    assert got == expected[case]


@pytest.mark.anyio
async def test_queue_keeps_answered_slot_against_second_click_and_undoes_immediately(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Ship fixes?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": {**QUESTION, "title": "First call?"}})
    dec_1 = f"dec-{daemon.state.seq}"
    daemon.submit("decide", "ask-1", {"doc": {**QUESTION, "title": "Second call?"}})
    dec_2 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const dec1 = {json.dumps(dec_1)}, dec2 = {json.dumps(dec_2)};
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitDom = (pred) => pred() ? Promise.resolve() : new Promise((r) => {{
        const mo = new MutationObserver(() => {{ if (pred()) {{ mo.disconnect(); r(); }} }});
        mo.observe(document.body, {{ childList: true, subtree: true, characterData: true }});
      }});
      const snap = () => ({{
        card: document.querySelector(".focus-card")?.dataset.key ?? "",
        nav: document.querySelector(".nav-count")?.textContent?.trim() ?? "",
        btns: [...document.querySelectorAll(`[data-answer="${{dec1}}"]`)].map((b) => ({{
          value: b.dataset.value, chosen: b.classList.contains("chosen"), disabled: b.disabled,
        }})),
        receipt: document.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? "",
        answered: document.querySelector(`[data-key="card-${{dec1}}"] .answered`)?.textContent?.trim() ?? "",
        cardUndo: Boolean(document.querySelector(`[data-key="card-${{dec1}}"] [data-undo="${{dec1}}"]`)),
      }});
      await window.__ccuReady();
      const acts = [], statuses = [];
      const origFetch = window.fetch;
      window.fetch = async (...args) => {{
        if (String(args[0]) === "/act") acts.push(JSON.parse(args[1].body).action);
        const res = await origFetch(...args);
        if (String(args[0]) === "/act") statuses.push(res.status);
        return res;
      }};
      const btn = document.querySelector(`[data-answer="${{dec1}}"][data-value="Yes"]`);
      const rect = btn.getBoundingClientRect();
      const x = rect.left + rect.width / 2, y = rect.top + rect.height / 2;
      btn.click();
      await window.__ccuReady();
      const immediate = snap();
      await waitDom(() => (
        document.querySelector(`[data-key="card-${{dec1}}"] .answered`)
        && document.querySelector(".nav-count")?.textContent?.trim() === "1"
      ));
      const settled = snap();
      const hit = document.elementFromPoint(x, y);
      const hitCard = hit?.closest(".focus-card")?.dataset.key ?? "";
      const hitAnswer = hit?.closest("[data-answer]")?.dataset.answer ?? "";
      const dec2InDom = Boolean(document.querySelector(`[data-answer="${{dec2}}"]`));
      hit?.click();
      await raf2();
      const actsAfterSecondClick = [...acts];
      document.querySelector('[data-step="1"]').click();
      await waitDom(() => document.querySelector(`[data-key="card-${{dec2}}"]`));
      document.querySelector(`[data-answer="${{dec2}}"][data-value="Yes"]`).click();
      await waitDom(() => document.querySelector(`[data-key="card-${{dec2}}"] .answered`));
      const railOrder = [...document.querySelectorAll(".queue-rail li")].map((el) => el.dataset.key);
      document.querySelector(`[data-key="rail-${{dec1}}"] a`).click();
      await waitDom(() => document.querySelector(`[data-key="card-${{dec1}}"]`));
      document.querySelector(`[data-key="card-${{dec1}}"] [data-undo="${{dec1}}"]`).click();
      await window.__ccuReady();
      const undoImmediate = snap();
      await waitDom(() => document.querySelector(".nav-count")?.textContent?.trim() === "1");
      const undoSettled = snap();
      document.documentElement.dataset.probe = JSON.stringify({{
        statuses, immediate, settled, hitCard, hitAnswer, dec2InDom,
        actsAfterSecondClick, railOrder, acts, undoImmediate, undoSettled,
      }});
    }})()"""
    try:
        dom, _ = await picture.capture(f"{base}#/queue", tmp_path / "queue-slot", size=(1280, 720), wait=wait_js)
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    match = re.search(r'data-probe="([^"]*)"', dom)
    assert match is not None
    got = json.loads(html.unescape(match[1]))
    assert got["statuses"] == [200, 200, 200]
    assert got["immediate"]["card"] == f"card-{dec_1}" and got["immediate"]["cardUndo"] is True
    assert got["immediate"]["receipt"].startswith("✓ Saved · Yes")
    assert got["settled"]["card"] == f"card-{dec_1}" and got["settled"]["nav"] == "1"
    assert got["settled"]["cardUndo"] is True and "Yes" in got["settled"]["answered"]
    assert got["settled"]["btns"] == [
        {"value": "Yes", "chosen": True, "disabled": True},
        {"value": "No", "chosen": False, "disabled": True},
    ]
    assert got["hitCard"] == f"card-{dec_1}" and got["hitAnswer"] == dec_1 and got["dec2InDom"] is False
    assert got["actsAfterSecondClick"] == [f"answer:{dec_1}"]
    assert got["railOrder"] == [f"rail-{dec_1}", f"rail-{dec_2}"]
    assert got["acts"] == [f"answer:{dec_1}", f"answer:{dec_2}", f"undo:{dec_1}"]
    assert got["undoImmediate"]["card"] == f"card-{dec_1}" and got["undoImmediate"]["answered"] == ""
    assert got["undoImmediate"]["receipt"] == "✓ Undone" and got["undoImmediate"]["cardUndo"] is False
    assert got["undoImmediate"]["btns"] == [
        {"value": "Yes", "chosen": False, "disabled": False},
        {"value": "No", "chosen": False, "disabled": False},
    ]
    assert got["undoSettled"]["card"] == f"card-{dec_1}" and got["undoSettled"]["nav"] == "1"
    assert got["undoSettled"]["receipt"] == "" and got["undoSettled"]["answered"] == ""
    assert got["undoSettled"]["btns"] == got["undoImmediate"]["btns"]
    assert daemon.state[dec_1].open is True and daemon.state[dec_1].answer is None
    assert daemon.state[dec_2].open is False and daemon.state[dec_2].answer == "Yes"


async def link_probe(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    story: Story,
    link: str,
    mode: str,
    size: tuple[int, int],
    *,
    closes: bool = False,
) -> tuple[dict[str, Any], Daemon]:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))
    if closes:
        monkeypatch.setattr(web, "COALESCE", 0.01)

    (daemon := Daemon(Log(tmp_path / "log.db"), {})).finish(story.state)

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    setup = """(async () => {
      window.raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const screen = document.getElementById("screen");
      const all = (sel) => [screen, ...screen.querySelectorAll("cc-page")].flatMap((n) => [...((n.shadowRoot ?? n).querySelectorAll(sel))]);
      window.controls = () => all("[data-answer], [data-cc-answer]");
      window.live = () => controls().filter((el) => !el.disabled);
      window.text = () => [screen, ...screen.querySelectorAll("cc-page")].map((n) => (n.shadowRoot ?? n).textContent).join(" ");
      window.closedShown = () => location.hash.startsWith("#/item/") && !live().length && text().includes("Merge");
      window.settle = async () => { await raf2(); await Promise.allSettled(sent); await raf2(); return acts; };
      await window.__ccuReady();
      while (screen.textContent.includes("Loading") || !(live().length || closedShown())) await raf2();
      window.acts = [];
      window.sent = [];
      const origFetch = window.fetch;
      window.fetch = (...args) => {
        if (String(args[0]) === "/act") acts.push(JSON.parse(args[1].body).action);
        const p = origFetch(...args);
        sent.push(p);
        return p;
      };
    })()"""
    closed = "(async () => { while (!closedShown()) await raf2(); })()"
    seen = """(() => ({
      hash: location.hash,
      text: text(),
      live: live().length,
      targets: [...(live().length ? live().slice(0, 1) : controls()), document.querySelector("#page-heading h1")]
        .filter(Boolean).map((el) => { const r = el.getBoundingClientRect(); return [r.x + r.width / 2, r.y + r.height / 2]; }),
    }))()"""
    key = {"key": "1", "code": "Digit1", "text": "1", "windowsVirtualKeyCode": 49}

    async def drive(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        metrics = {"width": size[0], "height": size[1], "deviceScaleFactor": 1, "mobile": False}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])
        await devtools.evaluate(setup, session)
        if closes:
            daemon.submit("decision.answered", APPROVAL, {"answer": "Merge", "head": H1, "source": "slack"})
            await devtools.evaluate(closed, session)
        shown = await devtools.evaluate(seen, session)
        if mode == "key":
            for kind in ("keyDown", "keyUp"):
                await devtools.call("Input.dispatchKeyEvent", key | {"type": kind}, session)
        for x, y in shown["targets"] if mode == "click" else []:
            for kind in ("mousePressed", "mouseReleased"):
                click = {"type": kind, "x": x, "y": y, "button": "left", "clickCount": 1}
                await devtools.call("Input.dispatchMouseEvent", click, session)
        return json.dumps(shown | {"acts": await devtools.evaluate("settle()", session)}), b""

    monkeypatch.setattr(picture, "drive", drive)
    try:
        probe, _ = await picture.capture(base + link, tmp_path / "link", size=size)
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
    return json.loads(probe), daemon


@pytest.mark.anyio
@pytest.mark.parametrize("size", [(390, 844), (1280, 800)], ids=["phone", "desktop"])
@pytest.mark.parametrize("mode", ["key", "click"])
@pytest.mark.parametrize("stage", ["pending", "merged", "closes"])
@pytest.mark.parametrize("link", [f"#/queue/{APPROVAL}", f"#/lane/lane-hot?focus={APPROVAL}"], ids=["queue", "focus"])
async def test_a_link_naming_one_item_answers_only_that_item_and_shows_it_once_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, link: str, stage: str, mode: str, size: tuple[int, int]
) -> None:
    story = board()
    if stage == "merged":
        story("decision.answered", APPROVAL, answer="Merge", head=H1, source="slack")
        story("github", "o/r", guid="g1", event="pull_request", numbers=[7], state="merged", head=H1)
    got, daemon = await link_probe(tmp_path, monkeypatch, story, link, mode, size, closes=stage == "closes")
    assert daemon.state["dec-9"].open and daemon.state["dec-9"].answer is None
    assert daemon.state[APPROVAL].answer == "Merge"
    if stage == "pending":
        assert got["live"] > 0 and got["acts"] and all(a.endswith(f":{APPROVAL}") for a in got["acts"])
    else:
        assert got["hash"].startswith(f"#/item/{quote(APPROVAL, safe='')}")
        assert (got["live"], got["acts"]) == (0, []) and "Roll back?" not in got["text"]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["key", "click"])
@pytest.mark.parametrize(
    "link",
    [
        f"#/queue/{APPROVAL}?drive=ask-7",
        f"#/lane/lane-a?focus={APPROVAL}&drive=ask-7",
        f"#/queue/{APPROVAL}?show=decisions&drive=ask-7",
    ],
    ids=["queue", "focus", "decisions"],
)
async def test_an_approval_opened_in_another_drive_merges_at_its_change_head(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, link: str, mode: str
) -> None:
    story = board()
    for ask in ("ask-1", "ask-7"):
        story("task", ask, brief="Work", needs={"node": "work"})
    got, daemon = await link_probe(tmp_path, monkeypatch, story, link, mode, (1280, 800))
    assert got["acts"] and all(a.endswith(f":{APPROVAL}") for a in got["acts"])
    assert (daemon.state[APPROVAL].answer, daemon.state[PR].approved) == ("Merge", H1)
    assert daemon.state["dec-9"].open and daemon.state["dec-9"].answer is None


@pytest.mark.anyio
async def test_digit_pressed_on_a_decision_map_leaves_it_unanswered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    arch = {
        "arch": 1,
        "name": "logs",
        "title": "Run logs",
        "nodes": [
            {"id": "worker", "kind": "worker", "name": "Worker", "role": "Writes logs"},
            {"id": "bucket", "kind": "store", "name": "Bucket", "role": "Keeps logs", "medium": "bucket"},
        ],
        "edges": [{"from": "worker", "to": "bucket", "label": "copies"}],
        "stories": [{"id": "copy", "label": "Copy", "steps": [{"from": "worker", "to": "bucket", "say": "Copies"}]}],
    }
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Where do logs go?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    visual = {"kind": "visual", "visual": "arch", "source": json.dumps(arch)}
    daemon.submit("decide", "ask-1", {"doc": {**QUESTION, "blocks": [visual, *QUESTION["blocks"]]}})
    dec = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    setup = """(async () => {
      window.raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const find = (sel) =>
        [...document.querySelectorAll("cc-page")].map((p) => p.shadowRoot?.querySelector(sel)).find(Boolean);
      window.until = async (sel) => { let el; while (!(el = find(sel))) await raf2(); return el; };
      await window.__ccuReady();
      window.acts = [];
      const origFetch = window.fetch;
      window.fetch = (...args) => {
        if (String(args[0]) === "/act") acts.push(JSON.parse(args[1].body).action);
        return origFetch(...args);
      };
      document.addEventListener("keydown", (e) => { window.pressed = [e.isTrusted, e.composedPath()[0]]; }, true);
    })()"""
    targets = {
        "chip": 'until(".smap .smap-chip")',
        "opener": 'until(".smap [data-z=open]")',
        "dialog": '(await until(".smap [data-z=open]")).click(), await until("dialog.smap-dialog[open]")',
        "dialogChip": 'until("dialog.smap-dialog[open] .smap-chip")',
        "button": '(await until("dialog.smap-dialog[open]")).close(), document.querySelector("[data-command=keys]")',
    }
    focus = """(async () => {
      window.pressed = null;
      const el = window.target = await (%s);
      el.focus();
      let at = document.activeElement;
      while (at?.shadowRoot?.activeElement) at = at.shadowRoot.activeElement;
      return at === el;
    })()"""
    after = """(async () => {
      await raf2();
      return [pressed[0], pressed[1] === target, acts.length];
    })()"""
    key = {"key": "1", "code": "Digit1", "text": "1", "windowsVirtualKeyCode": 49}

    async def drive(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])
        await devtools.evaluate(setup, session)
        seen = {}
        for name, find in targets.items():
            focused = await devtools.evaluate(focus % find, session)
            for kind in ("keyDown", "keyUp"):
                await devtools.call("Input.dispatchKeyEvent", key | {"type": kind}, session)
            seen[name] = [focused, *await devtools.evaluate(after, session)]
        return json.dumps({"seen": seen, "acts": await devtools.evaluate("acts", session)}), b""

    monkeypatch.setattr(picture, "drive", drive)
    try:
        probe, _ = await picture.capture(f"{base}#/item/{dec}", tmp_path / "map-digit", size=(1280, 720))
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(probe)
    hit = [True, True, True]
    assert got["seen"] == {name: [*hit, int(name == "button")] for name in targets}
    assert got["acts"] == [f"key:{dec}"]


@pytest.mark.anyio
async def test_digit_undo_and_merge_pressed_in_an_image_lightbox_record_nothing_until_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    pixel = "data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7"
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Roll back?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": QUESTION})
    dec = f"dec-{daemon.state.seq}"
    daemon.submit("page", dec, {"title": "Roll back?", "blocks": [{"kind": "image", "src": pixel, "alt": "Errors"}]})
    daemon.submit("task", "ask-1", {"brief": "fix it"})
    daemon.submit("change.reported", PR, {"run": f"run-{daemon.state.seq}", "head": H1})
    body = "## Show me\n![Errors](https://127.0.0.1:9/errors.png)"
    daemon.submit("change.read", PR, {"asked": H1, "head": H1, **(READ | {"body": body})})
    daemon.submit("change.graded", PR, {"head": H1, "read": H1, "kind": None, "verdict": "green"})

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    setup = """(async () => {
      window.raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      window.inPage = (sel) =>
        [...document.querySelectorAll("cc-page")].map((p) => p.shadowRoot?.querySelector(sel)).find(Boolean);
      window.until = async (sel) => { let el; while (!(el = inPage(sel))) await raf2(); return el; };
      await window.__ccuReady();
      window.acts = [];
      const origFetch = window.fetch;
      window.fetch = (...args) => {
        if (String(args[0]) === "/act") acts.push(JSON.parse(args[1].body).action);
        return origFetch(...args);
      };
    })()"""
    close = 'until("dialog.cc-lightbox[open] .cc-lightbox-close")'
    lightbox = f'(await until(".cc-image-trigger")).click(), {close}'
    keys = 'document.querySelector("[data-command=keys]")'
    pr_item = f"#/item/{quote(PR, safe='')}"
    change = f'(location.hash = "{pr_item}", await until(".cc-pr-images .cc-image-trigger")).click(), {close}'
    press = {
        k: {"key": k, "code": c, "text": k, "windowsVirtualKeyCode": v}
        for k, c, v in (("1", "Digit1", 49), ("u", "KeyU", 85), ("a", "KeyA", 65))
    }
    escape = {"key": "Escape", "code": "Escape", "windowsVirtualKeyCode": 27}
    steps = [
        (lightbox, press["1"]),
        (close, escape),
        (keys, press["1"]),
        (lightbox, press["u"]),
        (close, escape),
        (keys, press["u"]),
        (change, press["a"]),
        (close, escape),
        (keys, press["a"]),
    ]
    shell_steps = [
        (close, press["u"]),
        (close, escape),
        ('document.querySelector("[data-undo]:not([disabled])")', press["u"]),
    ]
    focus = """(async () => {
      const el = await (FIND);
      el.focus();
      let at = document.activeElement;
      while (at?.shadowRoot?.activeElement) at = at.shadowRoot.activeElement;
      return at === el;
    })()"""
    point = """(async () => {
      let el;
      while (!((el = (FIND)) && el.getBoundingClientRect().width > 0 && el.getBoundingClientRect().height > 0))
        await raf2();
      el.scrollIntoView({ block: "center" });
      await raf2();
      const r = el.getBoundingClientRect();
      return [r.x + r.width / 2, r.y + r.height / 2];
    })()"""
    after = """(async () => {
      await window.__ccuReady();
      return [acts.length, Boolean(inPage("dialog.cc-lightbox[open]"))];
    })()"""
    shell_after = """(async () => {
      await window.__ccuReady();
      return [
        acts.length,
        Boolean(inPage("dialog.cc-lightbox[open]")),
        document.querySelector(".ds-state")?.textContent?.trim() ?? "",
        document.querySelector(".ds-nav-count")?.textContent?.trim() ?? "",
      ];
    })()"""

    async def drive(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]

        async def press_el(find: str, touch: bool) -> None:
            x, y = await devtools.evaluate(point.replace("FIND", find), session)
            if touch:
                for kind, points in (("touchStart", [{"x": x, "y": y}]), ("touchEnd", [])):
                    await devtools.call("Input.dispatchTouchEvent", {"type": kind, "touchPoints": points}, session)
            else:
                for kind in ("mouseMoved", "mousePressed", "mouseReleased"):
                    at = {"type": kind, "x": x, "y": y, "button": "left", "clickCount": 1}
                    await devtools.call("Input.dispatchMouseEvent", at, session)

        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])
        await devtools.evaluate(setup, session)
        seen = []
        for find, key in steps:
            focused = await devtools.evaluate(focus.replace("FIND", find), session)
            for kind in ("keyDown", "keyUp"):
                await devtools.call("Input.dispatchKeyEvent", key | {"type": kind}, session)
            seen.append(
                [
                    key["key"],
                    focused,
                    *await devtools.evaluate(after, session),
                    daemon.state[dec].open,
                    daemon.state[PR].approved,
                ]
            )
        classic_acts = await devtools.evaluate("acts", session)
        shell_url = f"{base}?shell=drive&clearCache=1#/item/{dec}"
        shells = {}
        for name, width, height, touch in (("touch390", 390, 844, True), ("pointer1280", 1280, 720, False)):
            channel.flush()
            metrics = {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": touch}
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
            await devtools.call("Emulation.setTouchEmulationEnabled", {"enabled": touch}, session)
            await devtools.loaded((await devtools.call("Page.navigate", {"url": "about:blank"}, session))["loaderId"])
            await devtools.loaded((await devtools.call("Page.navigate", {"url": shell_url}, session))["loaderId"])
            await devtools.evaluate(setup, session)
            await press_el('document.querySelector("[data-answer]:not([disabled])")', touch)
            await devtools.evaluate(
                '(async () => { while (!document.querySelector("[data-undo]:not([disabled])")) await raf2(); })()',
                session,
            )
            channel.flush()
            await devtools.evaluate(
                '(async () => { while (!Object.entries(localStorage).some(([k, v]) =>'
                ' k.startsWith("ccu:drive-shell:v1:live:") && JSON.parse(v).view.queue.length === 0))'
                ' await raf2(); })()',
                session,
            )
            if not await devtools.evaluate('Boolean(document.querySelector(".ds-detail-fold")?.open)', session):
                await press_el('document.querySelector(".ds-detail-fold > summary")', touch)
            await press_el('inPage(".cc-image-trigger")', touch)
            shell_seen = []
            for find, key in shell_steps:
                focused = await devtools.evaluate(focus.replace("FIND", find), session)
                for kind in ("keyDown", "keyUp"):
                    await devtools.call("Input.dispatchKeyEvent", key | {"type": kind}, session)
                shell_seen.append(
                    [key["key"], focused, *await devtools.evaluate(shell_after, session), daemon.state[dec].open]
                )
            shells[name] = {
                "seen": shell_seen,
                "acts": await devtools.evaluate("acts", session),
                "undo_pending": channel.timer is not None,
            }
        return json.dumps({"seen": seen, "acts": classic_acts, "shells": shells}), b""

    monkeypatch.setattr(picture, "drive", drive)
    try:
        probe, _ = await picture.capture(f"{base}#/item/{dec}", tmp_path / "lightbox-digit", size=(1280, 720))
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(probe)
    assert got["seen"] == [
        ["1", True, 0, True, True, None],
        ["Escape", True, 0, False, True, None],
        ["1", True, 1, False, False, None],
        ["u", True, 1, True, False, None],
        ["Escape", True, 1, False, False, None],
        ["u", True, 2, False, True, None],
        ["a", True, 3, True, True, None],
        ["Escape", True, 3, False, True, None],
        ["a", True, 4, False, True, H1],
    ]
    assert got["acts"] == [f"key:{dec}", f"key:{dec}", f"review:{PR}", f"key:{APPROVAL}"]
    for name in ("touch390", "pointer1280"):
        sh = got["shells"][name]
        assert [[r[0], r[1], r[2], r[3], r[6]] for r in sh["seen"]] == [
            ["u", True, 1, True, False],
            ["Escape", True, 1, False, False],
            ["u", True, 2, False, True],
        ]
        assert sh["acts"] == [f"answer:{dec}", f"undo:{dec}"]
        assert sh["undo_pending"] is True
        assert "1 waiting on you" in sh["seen"][-1][4] and sh["seen"][-1][5] == "1"


@pytest.mark.anyio
async def test_u_pressed_with_a_citation_open_undoes_nothing_until_it_closes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.finish(daemon.state.put(Ruling(id="ruling-8", wait=None, words="Keep it small.", scope="size", at=5.0)))
    daemon.submit("owner.said", "web/1", {"text": "Roll back?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    cited = {"kind": "text", "text": "Per {ruling-8|your size rule}."}
    decs = {}
    for name in ("touch390", "pointer1280"):
        daemon.submit("decide", "ask-1", {"doc": QUESTION | {"blocks": [cited, *QUESTION["blocks"]]}})
        decs[name] = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    setup = """(async () => {
      window.raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      window.find = (sel) => document.querySelector(sel)
        ?? [...document.querySelectorAll("cc-page")].map((p) => p.shadowRoot?.querySelector(sel)).find(Boolean);
      window.until = async (sel) => { let el; while (!(el = find(sel))) await raf2(); return el; };
      await window.__ccuReady();
      window.acts = [];
      window.statuses = [];
      const origFetch = window.fetch;
      window.fetch = async (...args) => {
        if (String(args[0]) !== "/act") return origFetch(...args);
        acts.push(JSON.parse(args[1].body).action);
        const res = await origFetch(...args);
        statuses.push(res.status);
        return res;
      };
    })()"""
    point = """(async () => {
      const el = await until(SEL);
      el.scrollIntoView({ block: "center" });
      await raf2();
      const r = el.getBoundingClientRect();
      return [r.x + r.width / 2, r.y + r.height / 2];
    })()"""
    look = """(async () => {
      await raf2();
      while (statuses.length < acts.length) await raf2();
      await raf2();
      let at = document.activeElement;
      while (at?.shadowRoot?.activeElement) at = at.shadowRoot.activeElement;
      const shown = (el) => (r => el.checkVisibility() && r.bottom > 0 && r.top < innerHeight && r.right > 0
        && r.left < innerWidth)(el.getBoundingClientRect());
      return {
        acts,
        statuses,
        popover: document.querySelector("#cite-popover")?.hidden === false,
        focused: at?.matches(".cc-cite-link") ?? false,
        undo: [...document.querySelectorAll("[data-undo]:not([disabled])")].some(shown),
      };
    })()"""

    async def drive(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]

        async def tap(sel: str, touch: bool) -> None:
            x, y = await devtools.evaluate(point.replace("SEL", json.dumps(sel)), session)
            if touch:
                for kind, points in (("touchStart", [{"x": x, "y": y}]), ("touchEnd", [])):
                    await devtools.call("Input.dispatchTouchEvent", {"type": kind, "touchPoints": points}, session)
            else:
                for kind in ("mouseMoved", "mousePressed", "mouseReleased"):
                    at = {"type": kind, "x": x, "y": y, "button": "left", "clickCount": 1}
                    await devtools.call("Input.dispatchMouseEvent", at, session)

        async def press(key: dict[str, object]) -> dict[str, object]:
            for kind in ("keyDown", "keyUp"):
                await devtools.call("Input.dispatchKeyEvent", key | {"type": kind}, session)
            return await devtools.evaluate(look, session)

        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        u = {"key": "u", "code": "KeyU", "text": "u", "windowsVirtualKeyCode": 85}
        escape = {"key": "Escape", "code": "Escape", "windowsVirtualKeyCode": 27}
        seen = {}
        for (name, dec), (width, height, touch) in zip(
            decs.items(), ((390, 844, True), (1280, 720, False)), strict=True
        ):
            metrics = {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": touch}
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
            await devtools.call("Emulation.setTouchEmulationEnabled", {"enabled": touch}, session)
            for at in ("about:blank", f"{base}#/item/{dec}"):
                await devtools.loaded((await devtools.call("Page.navigate", {"url": at}, session))["loaderId"])
            await devtools.evaluate(setup, session)
            await tap(f'[data-answer="{dec}"][data-value="Yes"]', touch)
            await devtools.evaluate(f'until("[data-key=card-{dec}] .answered")', session)
            await tap(".cc-cite-link", touch)
            await devtools.evaluate('(async () => (await until(".cc-cite-link")).focus())()', session)
            opened = await devtools.evaluate(look, session) | {"open": daemon.state[dec].open}
            pressed = await press(u) | {"open": daemon.state[dec].open}
            closed = await press(escape)
            seen[name] = [opened, pressed, closed, await press(u) | {"open": daemon.state[dec].open}]
        return json.dumps(seen), b""

    monkeypatch.setattr(picture, "drive", drive)
    try:
        probe, _ = await picture.capture(base, tmp_path / "cite-undo", size=(1280, 720))
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    for name, (opened, pressed, closed, after) in json.loads(probe).items():
        dec = decs[name]
        shown = {"acts": [f"answer:{dec}"], "statuses": [200], "popover": True, "focused": True, "undo": True}
        assert opened == pressed == shown | {"open": False}, name
        assert closed["popover"] is False and closed["acts"] == [f"answer:{dec}"], name
        assert after["acts"] == [f"answer:{dec}", f"key:{dec}"] and after["statuses"] == [200, 200], name
        assert after["open"] is True, name


@pytest.mark.anyio
async def test_drive_shell_drops_removed_decision_from_waiting_count_after_undo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = (web.SITE / "drive-shell.js").read_text()
    orig_served = web.served

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    now = 1_700_000_150.0
    source = "https://acme.slack.com/archives/C1/p1"
    for delivery in ("deletion", "snapshot"):
        daemon = Daemon(Log(tmp_path / f"{delivery}.db"), {}, now=lambda: now)
        daemon.submit("owner.said", source, {"text": "Archive rollout"})
        d1 = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-rollout", "channel": None})
        daemon.submit("task", d1, {"brief": "Replay benchmark", "needs": {"node": "work"}})
        daemon.submit("decide", d1, {"doc": QUESTION})
        dec = f"dec-{daemon.state.seq}"
        view0 = web.project(daemon.state, now, d1)
        fp0, seq0 = web.fingerprints(view0), daemon.state.seq
        fp1: dict[str, Any] = {}

        def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
            if path == "/test/answer-delta":
                v1 = web.project(daemon.state, now, d1)
                fp1.clear()
                fp1.update(web.fingerprints(v1))
                body = json.dumps(
                    {"view": web.diff_view(fp0, fp1, v1), "seq": daemon.state.seq}, default=sorted
                ).encode()
                return 200, web.response(200, body)
            if path == "/test/drop":
                daemon.submit("owner.deleted", source, {})
                v_drop = web.project(daemon.state, now, d1)
                d_drop = web.diff_view(fp1, web.fingerprints(v_drop), v_drop)
                assert v_drop["queue"] == [] and dec not in v_drop["decisions"]
                assert d_drop["decisions"] == {dec: None}
                body = json.dumps(
                    {"delta": d_drop, "snapshot": v_drop, "seq": daemon.state.seq}, default=sorted
                ).encode()
                return 200, web.response(200, body)
            return orig_served(path, token, accept)

        monkeypatch.setattr(web, "served", wrapped_served)
        channel = web.Web(daemon)
        server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        script = "\n".join(
            [
                f"const port = {port}, ccuToken = {json.dumps(channel.token)}, nowSec = {now};",
                f"const d1 = {json.dumps(d1)}, dec = {json.dumps(dec)}, delivery = {json.dumps(delivery)};",
                f"const view0 = {json.dumps(view0, default=sorted)}, seq0 = {seq0};",
                "const VIEW_MAPS = new Set(['pages', 'tasks', 'asks', 'decisions', 'changes', 'citations', 'links']);",
                "const UNRESOLVED_PHASES = new Set(['saving', 'confirming', 'uncertain', 'undoing']);",
                "const fetchedItems = new Map(), itemFetchSeq = new Map(), decisionSeenGen = new Map();",
                "const receipts = new Map(), inFlight = new Set(), answeredSlots = new Map();",
                "let view = null, route = { page: 'queue', id: '', params: new URLSearchParams() };",
                "let streamDrive = null, knownDrives = [], switchSeq = 0, switching = null;",
                "let refreshing = false, staleAsOf = null, focusId = null, reloadPending = false;",
                "let decisionGen = 0, itemFetchGen = 0, streamMsgGen = 0, lastStreamSeq = 0;",
                "const pageAssets = '';",
                "const isPending = (k) => inFlight.has(k) || UNRESOLVED_PHASES.has(receipts.get(k)?.phase);",
                "const canUndo = (d) => d?.undo_until != null && nowSec < d.undo_until;",
                "const answerSeqOf = (v) => (Number.isInteger(v) ? v : (typeof v === 'string' && /^\\d+$/.test(v) ? Number(v) : null));",
                "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
                "const readCachedDrive = () => null, writeCachedDrive = () => {}, stopSwitchTimer = () => {};",
                "const syncDriveHash = () => {}, markStalePages = () => {}, maybeReload = () => false;",
                "const markPaint = () => {}, prefetchWaitingPages = () => {}, connectStream = () => {};",
                "const resolveUnknownItem = async () => null, applyUndoConflict = () => false;",
                "const changeOf = () => null, citationOf = () => null, laneAliasHref = () => null;",
                "let onRender = null; const render = () => { onRender?.(); };",
                "const waitFor = (cond) => cond() ? Promise.resolve() : new Promise((r) => {",
                "  const prev = onRender;",
                "  onRender = () => { prev?.(); if (cond()) { onRender = prev; r(); } };",
                "});",
                "const rawFetch = globalThis.fetch;",
                "globalThis.fetch = (u, o = {}) => rawFetch(`http://127.0.0.1:${port}${u}`, {",
                "  ...o, headers: { ...(o.headers ?? {}), Origin: `http://127.0.0.1:${port}` },",
                "});",
                *(
                    fn(n)
                    for n in (
                        "cachedQueueCount",
                        "applyView",
                        "decisionOf",
                        "queueTargetId",
                        "pinClosedSlot",
                        "openQueueItems",
                        "visibleQueueItems",
                        "isStaleReceipt",
                        "reconcileDecisionReceipt",
                        "handleStreamMessage",
                    )
                ),
                *(fn(n, async_=True) for n in ("fetchItem", "recheckDecision", "postAct", "submitAnswer", "submitUndo")),
                "(async () => {",
                "  handleStreamMessage(0, { view: view0, history: [], seq: seq0 });",
                "  await submitAnswer(dec, 'Yes');",
                "  const ansDelta = await (await fetch('/test/answer-delta')).json();",
                "  handleStreamMessage(0, ansDelta);",
                "  await submitUndo(dec, view.decisions[dec].answer_seq);",
                "  await waitFor(() => !receipts.get(dec)?.checking);",
                "  const afterUndo = {",
                "    open: openQueueItems().map((q) => q.id),",
                "    cached: cachedQueueCount(d1),",
                "    fetchedOpen: fetchedItems.get(dec)?.open ?? null,",
                "    hasSlot: answeredSlots.has(dec),",
                "  };",
                "  const dropped = await (await fetch('/test/drop')).json();",
                "  handleStreamMessage(0, delivery === 'deletion'",
                "    ? { view: dropped.delta, seq: dropped.seq }",
                "    : { view: dropped.snapshot, history: [], seq: dropped.seq });",
                "  const afterDrop = {",
                "    open: openQueueItems().map((q) => q.id),",
                "    visible: visibleQueueItems().map((q) => q.id),",
                "    cached: cachedQueueCount(d1),",
                "    hasFetched: fetchedItems.has(dec),",
                "    hasSlot: answeredSlots.has(dec),",
                "  };",
                "  await fetchItem(dec, true);",
                "  const afterRefetch = {",
                "    open: openQueueItems().map((q) => q.id),",
                "    cached: cachedQueueCount(d1),",
                "    fetchedOpen: fetchedItems.get(dec)?.open ?? null,",
                "  };",
                "  console.log(JSON.stringify({ afterUndo, afterDrop, afterRefetch }));",
                "})().catch((e) => { console.error(e); process.exit(1); });",
            ]
        )
        try:
            proc = await asyncio.create_subprocess_exec(
                "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await proc.communicate()
            assert proc.returncode == 0, stderr.decode()
        finally:
            server.close()
            if channel.timer:
                channel.timer.cancel()
            if daemon.timer:
                daemon.timer.cancel()
            for task in daemon.running:
                task.cancel()

        got = json.loads(stdout.decode())
        assert got["afterUndo"] == {"open": [dec], "cached": 1, "fetchedOpen": True, "hasSlot": True}
        assert got["afterDrop"] == {"open": [], "visible": [], "cached": 0, "hasFetched": False, "hasSlot": False}
        assert got["afterRefetch"] == {"open": [], "cached": 0, "fetchedOpen": True}


def test_unloaded_decision_clears_footer_and_approve_key_labels_merge() -> None:
    site = (web.SITE / "app.js").read_text()
    helpers = "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0]
    lookups = "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0]
    receipt_fn = "function renderReceipt(" + site.split("function renderReceipt(", 1)[1].split("\n}\n", 1)[0] + "\n}"
    key_fn = site.rsplit("document.addEventListener('keydown', ", 1)[1].split("\n});\n", 1)[0] + "\n}"
    script = "\n".join(
        [
            "let view = { drive: 'd1', decisions: {}, changes: { 'o/r#1': { head: 'h1' } }, pages: {} };",
            "let lastAnswer = { id: 'dec-gone', label: 'Yes', drive: 'd1' }, goKey = 0;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const receipts = new Map([['dec-gone', { label: 'Yes', saved: true }]]);",
            "const citeState = { id: null };",
            "const patched = {}, acts = [];",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = () => null;",
            "const Element = Object;",
            "const currentActionItem = () => ({",
            "  id: 'dec-pr', kind: 'change', change: 'o/r#1', options: ['Hold', 'Merge'],",
            "});",
            "const pageDecisionId = () => null, openComposer = () => {}, isQueuePage = () => true;",
            "const step = () => {}, undone = () => {};",
            "const act = (action, value, opts) => {",
            "  acts.push({ action, value, label: opts.label, head: opts.head });",
            "  return Promise.resolve(true);",
            "};",
            helpers,
            lookups,
            receipt_fn,
            "renderReceipt();",
            "const afterSaved = { footer: patched['#receipt'], lastAnswer };",
            f"({key_fn})({{ key: 'a', target: {{ closest: () => null }}, preventDefault() {{}} }});",
            "console.log(JSON.stringify({ afterSaved, acts }));",
        ]
    )
    out = subprocess.run(["bun", "-e", script], capture_output=True, text=True, check=True)
    got = json.loads(out.stdout)
    assert got["afterSaved"] == {"footer": "", "lastAnswer": None}
    assert got["acts"] == [{"action": "key:dec-pr", "value": "a", "label": "Merge", "head": "h1"}]


def digit_key_probe(options: list[str], keys: list[str]) -> dict[str, Any]:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    helpers = "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0]
    lookups = "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0]
    key_fn = site.rsplit("document.addEventListener('keydown', ", 1)[1].split("\n});\n", 1)[0] + "\n}"
    doc = {"blocks": [{"kind": "options", "options": [{"label": o} for o in options]}]}
    script = "\n".join(
        [
            f"const options = {json.dumps(options)};",
            "const item = { id: 'dec-many', kind: 'decision', options };",
            "let view = {",
            "  drive: 'd1', nav: [], priorities: [], keys: {},",
            "  band: { decisions: 0, changes: 0, incidents: [] },",
            "  queue: [item], changes: {}, pages: {},",
            f"  decisions: {{ 'dec-many': {{ id: 'dec-many', open: true, options, doc: {json.dumps(doc)} }} }},",
            "};",
            "let lastAnswer = null, goKey = 0;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const citeState = { id: null };",
            "const receipts = new Map();",
            "const patched = {}, acts = [], prevented = [];",
            "const patch = (s, h) => { patched[s] = h; };",
            "const stub = { querySelectorAll: () => [], hidden: false, open: false };",
            "const $ = (s) => (s === 'dialog[open]' ? null : stub);",
            "const Element = Object;",
            "const inline = (s) => esc(s), answeredText = () => '', isPrimaryDecision = () => false;",
            "const fetchItem = () => {}, link = () => '', icon = () => '';",
            "const driveSwitcherHTML = () => '', sidebarPagesHTML = () => '', renderReceipt = () => {};",
            "const queueSlots = () => view.queue, currentActionItem = () => item;",
            "const pageDecisionId = () => null, openComposer = () => {}, step = () => {}, undone = () => {};",
            "const act = (action, value, opts) => {",
            "  acts.push({ action, value, label: opts.label, head: opts.head ?? null });",
            "  return Promise.resolve(true);",
            "};",
            helpers,
            lookups,
            *(fn(n) for n in ("isQueuePage", "actionReceipt", "choices", "renderHostedCard", "renderChrome")),
            "renderChrome();",
            "const queueHints = patched['#key-hints'];",
            "route = { page: 'item', id: 'dec-many', params: new URLSearchParams() };",
            "renderChrome();",
            "const itemHints = patched['#key-hints'];",
            "route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const choicesHtml = choices(item);",
            "const hostedHtml = renderHostedCard({",
            "  id: 'dec-hosted', kind: 'decision', title: 'Hosted',",
            "  options: options.map((label) => ({ label })),",
            "});",
            f"for (const key of {json.dumps(keys)}) {{",
            f"  ({key_fn})({{",
            "    key, target: { closest: () => null },",
            "    preventDefault() { prevented.push(key); },",
            "  });",
            "}",
            "console.log(JSON.stringify({ choicesHtml, hostedHtml, queueHints, itemHints, acts, prevented }));",
        ]
    )
    out = subprocess.run(["bun", "-e", script], capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def test_over_nine_options_disables_digit_keys_and_hints() -> None:
    options = [f"Option {i}" for i in range(1, 12)]
    got = digit_key_probe(options, ["1", "0", "9"])
    assert got["acts"] == []
    assert got["prevented"] == []
    assert "<kbd>" not in got["choicesHtml"]
    assert "<kbd>" not in got["hostedHtml"]
    assert all(f'data-value="{label}"' in got["choicesHtml"] for label in options)
    assert "1–9" not in got["queueHints"]
    assert "1–9" not in got["itemHints"]

    story = board()
    doc = {"title": "Pick one?", "blocks": [{"kind": "options", "options": [{"label": o} for o in options]}]}
    story("decide", "ask-1", doc=doc)
    dec = story.state[f"dec-{story.state.seq}"]
    for key in ("1", "0", "9", "10"):
        with pytest.raises(web.WebError):
            web.pressed(dec, key, None)
    story("decision.answered", dec.id, answer="Option 10", source="web")
    assert web.pressed(story.state[dec.id], "u", None) == ("decision.undone", dec.id, {"source": "web"})


def test_nine_options_keeps_digit_keys_and_hints() -> None:
    options = [f"Option {i}" for i in range(1, 10)]
    got = digit_key_probe(options, ["1", "9"])
    assert got["prevented"] == ["1", "9"]
    assert got["acts"] == [
        {"action": "key:dec-many", "value": "1", "label": "Option 1", "head": None},
        {"action": "key:dec-many", "value": "9", "label": "Option 9", "head": None},
    ]
    for i in range(1, 10):
        assert f"<kbd>{i}</kbd>" in got["choicesHtml"]
        assert f"<kbd>{i}</kbd>" in got["hostedHtml"]
    assert "<span><kbd>1–9</kbd> choose</span>" in got["queueHints"]
    assert "<span><kbd>1–9</kbd> choose</span>" in got["itemHints"]

    story = board()
    doc = {"title": "Pick one?", "blocks": [{"kind": "options", "options": [{"label": o} for o in options]}]}
    story("decide", "ask-1", doc=doc)
    dec = story.state[f"dec-{story.state.seq}"]
    assert web.pressed(dec, "1", None) == (
        "decision.answered",
        dec.id,
        {"answer": "Option 1", "source": "web", "head": None},
    )
    assert web.pressed(dec, "9", None) == (
        "decision.answered",
        dec.id,
        {"answer": "Option 9", "source": "web", "head": None},
    )


@pytest.mark.anyio
async def test_pending_and_uncertain_answer_slots_survive_reconnect_snapshot(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "Ship fixes?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("decide", "ask-1", {"doc": QUESTION | {"title": "First call?"}})
    dec_1 = f"dec-{daemon.state.seq}"
    daemon.submit("decide", "ask-1", {"doc": QUESTION | {"title": "Second call?"}})
    dec_2 = f"dec-{daemon.state.seq}"
    daemon.submit("decide", "ask-1", {"doc": QUESTION | {"title": "Third call?"}})
    dec_3 = f"dec-{daemon.state.seq}"

    view0 = web.project(daemon.state, now)
    assert ids(view0["queue"]) == [dec_1, dec_2, dec_3]
    fp0 = web.fingerprints(view0)
    state1, _ = reduce.reduce(
        daemon.state,
        Event(daemon.state.seq + 1, now + 1, "decision.answered", dec_1, {"answer": "Yes", "source": "web"}),
    )
    view1 = web.project(state1, now + 1)
    fp1 = web.fingerprints(view1)
    delta1 = web.diff_view(fp0, fp1, view1)
    state2, _ = reduce.reduce(
        state1,
        Event(state1.seq + 1, now + 2, "decision.answered", dec_2, {"answer": "Yes", "source": "web"}),
    )
    view2 = web.project(state2, now + 2)
    delta2 = web.diff_view(fp1, web.fingerprints(view2), view2)

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"const port = {port}, ccuToken = {json.dumps(channel.token)};",
            f"Date.now = () => {int((now + 2) * 1000)};",
            f"const dec1 = {json.dumps(dec_1)}, dec2 = {json.dumps(dec_2)};",
            f"const view0 = {json.dumps(view0, default=sorted)}, view1 = {json.dumps(view1, default=sorted)};",
            f"const delta1 = {json.dumps(delta1, default=sorted)}, delta2 = {json.dumps(delta2, default=sorted)};",
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue', lastAnswer = null, warmed = true;",
            "let focusId = null, focusIndex = 0, esMsg = null, releasePending = null;",
            "const gatePending = new Promise((r) => { releasePending = r; });",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const CSS = { escape: (s) => String(s) };",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const drafts = new Map(), receipts = new Map();",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {};",
            "const mergeMoments = () => [], humanizeMoments = (m) => m;",
            "class EventSource { constructor() {} close() {}",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } }",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  if (p === '/act') {",
            "    const body = JSON.parse(o.body);",
            "    if (body.action === `answer:${dec1}`) await gatePending;",
            "    if (body.action === `answer:${dec2}`) {",
            "      await rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "      throw new TypeError('Failed to fetch');",
            "    }",
            "  }",
            "  return rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "isQueuePage",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                )
            ),
            "const render = () => { focused(); };",
            fn("fetchItem", async_=True),
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            "(async () => {",
            "  connectStream();",
            "  esMsg({ data: JSON.stringify({ view: view0, history: [], more: null }) });",
            "  const pendingAct = act(`answer:${dec1}`, 'Yes', { receiptId: dec1, label: 'Yes', answer: true });",
            "  esMsg({ data: JSON.stringify({ view: view0, history: [], more: null }) });",
            "  const slotAfterPendingReconnect = answeredSlots.has(dec1);",
            "  releasePending();",
            "  const pendingOk = await pendingAct;",
            "  esMsg({ data: JSON.stringify({ view: delta1 }) });",
            "  const afterPending = { ok: pendingOk, slotAfterPendingReconnect, receiptLeft: receipts.has(dec1),",
            "    slots: queueSlots().map((q) => q.id), focusId, focusIndex };",
            "  focusId = dec2; focused();",
            "  const uncertainOk = await act(`answer:${dec2}`, 'Yes',",
            "    { receiptId: dec2, label: 'Yes', answer: true });",
            "  esMsg({ data: JSON.stringify({ view: view1, history: [], more: null }) });",
            "  const slotAfterUncertainReconnect = answeredSlots.has(dec2);",
            "  esMsg({ data: JSON.stringify({ view: delta2 }) });",
            "  const afterUncertain = { ok: uncertainOk, slotAfterUncertainReconnect, receiptLeft: receipts.has(dec2),",
            "    slots: queueSlots().map((q) => q.id), focusId, focusIndex };",
            "  esMsg({ data: JSON.stringify({ view: view0, history: [], more: null }) });",
            "  const afterReopen = { has1: answeredSlots.has(dec1), has2: answeredSlots.has(dec2) };",
            "  console.log(JSON.stringify({ afterPending, afterUncertain, afterReopen }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    assert daemon.state[dec_1].answer == "Yes" and daemon.state[dec_2].answer == "Yes"
    assert daemon.state[dec_3].open is True
    assert got["afterPending"] == {
        "ok": True,
        "slotAfterPendingReconnect": True,
        "receiptLeft": False,
        "slots": [dec_1, dec_2, dec_3],
        "focusId": dec_1,
        "focusIndex": 0,
    }
    assert got["afterUncertain"] == {
        "ok": False,
        "slotAfterUncertainReconnect": True,
        "receiptLeft": False,
        "slots": [dec_1, dec_2, dec_3],
        "focusId": dec_2,
        "focusIndex": 1,
    }
    assert got["afterReopen"] == {"has1": False, "has2": False}


@pytest.mark.anyio
async def test_retained_answered_slot_keeps_confirmed_state_when_omitted_from_projection(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "Ship fixes"})
    drive = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive, {"brief": "Work item", "needs": {"node": "work"}})
    daemon.submit("lane.asked", MAIN, {"text": "Check rollout", "parent": drive})
    child = f"ask-{daemon.state.seq}"
    daemon.submit("decide", child, {"doc": QUESTION | {"title": "Ship now?"}})
    dec_1 = f"dec-{daemon.state.seq}"

    view0 = web.project(daemon.state, now, drive)
    assert view0["drive"] == drive and ids(view0["queue"]) == [dec_1] and dec_1 in view0["decisions"]
    fp0 = web.fingerprints(view0)
    state1, _ = reduce.reduce(
        daemon.state,
        Event(daemon.state.seq + 1, now + 1, "decision.answered", dec_1, {"answer": "Yes", "source": "web"}),
    )
    view1 = web.project(state1, now + 1, drive)
    assert dec_1 in view1["decisions"] and view1["decisions"][dec_1]["open"] is False
    assert view1["decisions"][dec_1]["answer"] == "Yes" and view1["decisions"][dec_1]["undo_until"] is not None
    delta1 = web.diff_view(fp0, web.fingerprints(view1), view1)
    state2, _ = reduce.reduce(
        state1,
        Event(
            state1.seq + 1,
            now + 2,
            "say",
            child,
            {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True},
        ),
    )
    post_id = f"post-{state2.seq}"
    state2, _ = reduce.reduce(
        state2,
        Event(state2.seq + 1, now + 2, "post.published", post_id, {"ref": "web/done", "drawn": "h"}),
    )
    view2 = web.project(state2, now + 2, drive)
    assert state2[child].open is False and reduce.undo_until(state2, dec_1) is not None
    assert view2["drive"] == drive and dec_1 not in view2["decisions"] and view2["queue"] == []

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"const port = {port}, ccuToken = {json.dumps(channel.token)};",
            f"let nowMs = {int((now + 2) * 1000)};",
            "Date.now = () => nowMs;",
            f"const drive = {json.dumps(drive)}, dec1 = {json.dumps(dec_1)};",
            f"const view0 = {json.dumps(view0, default=sorted)}, view2 = {json.dumps(view2, default=sorted)};",
            f"const delta1 = {json.dumps(delta1, default=sorted)};",
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue', lastAnswer = null, warmed = true;",
            "let focusId = null, focusIndex = 0, esMsg = null;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const CSS = { escape: (s) => String(s) };",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const drafts = new Map(), receipts = new Map();",
            "const patched = {}, posts = [];",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {}, inline = (t) => esc(t);",
            "const mergeMoments = () => [], humanizeMoments = (m) => m;",
            "class EventSource { constructor() {} close() {}",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } }",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  if (p === '/act') posts.push(JSON.parse(o.body));",
            "  return rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                    "formatWhen",
                    "answeredText",
                    "actionReceipt",
                    "choices",
                    "renderReceipt",
                    "isQueuePage",
                    "currentActionItem",
                )
            ),
            "const render = () => { focused(); renderReceipt(); };",
            fn("fetchItem", async_=True),
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            "(async () => {",
            "  connectStream(drive);",
            "  esMsg({ data: JSON.stringify({ view: view0, history: [], more: null }) });",
            "  const answered = await act(`answer:${dec1}`, 'Yes',",
            "    { receiptId: dec1, label: 'Yes', answer: true });",
            "  const live1 = await (await rawFetch(`http://127.0.0.1:${port}/api/item/${encodeURIComponent(dec1)}`,",
            "    { headers: { 'X-Ccu-Token': ccuToken } })).json();",
            "  delta1.decisions[dec1].answer_seq = live1.answer_seq;",
            "  esMsg({ data: JSON.stringify({ view: delta1 }) });",
            "  const confirmed = { receiptLeft: receipts.has(dec1) };",
            "  esMsg({ data: JSON.stringify({ view: view2, history: [], more: null }) });",
            "  const afterOmit = {",
            "    inDecisions: dec1 in view.decisions,",
            "    slots: queueSlots().map((q) => q.id),",
            "    focusId,",
            "    choices: choices(focused()),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  const secondTap = await act(`answer:${dec1}`, 'No',",
            "    { receiptId: dec1, label: 'No', answer: true });",
            f"  nowMs = {int((now + 602) * 1000)};",
            "  renderReceipt();",
            "  const afterWindow = {",
            "    choices: choices(focused()),",
            "    footer: patched['#receipt'] ?? '',",
            "    tapAfterWindow: await act(`answer:${dec1}`, 'No',",
            "      { receiptId: dec1, label: 'No', answer: true }),",
            "  };",
            "  console.log(JSON.stringify({ answered, confirmed, afterOmit, secondTap, afterWindow, posts }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    assert got["answered"] is True and got["confirmed"] == {"receiptLeft": False}
    assert got["afterOmit"]["inDecisions"] is False
    assert got["afterOmit"]["slots"] == [dec_1] and got["afterOmit"]["focusId"] == dec_1
    pattern = r'<button class="([^"]*)" data-answer="[^"]*" data-value="([^"]*)"([^>]*)>'
    btns = re.findall(pattern, got["afterOmit"]["choices"])
    assert [(val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in btns] == [
        ("Yes", True, True),
        ("No", False, True),
    ]
    assert '<p class="answered">' in got["afterOmit"]["choices"] and "Yes" in got["afterOmit"]["choices"]
    assert f'data-undo="{dec_1}"' in got["afterOmit"]["choices"]
    assert f'data-undo="{dec_1}"' in got["afterOmit"]["footer"]
    assert got["secondTap"] is False
    after_btns = re.findall(pattern, got["afterWindow"]["choices"])
    assert [(val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in after_btns] == [
        ("Yes", True, True),
        ("No", False, True),
    ]
    assert f'data-undo="{dec_1}"' not in got["afterWindow"]["choices"] and got["afterWindow"]["footer"] == ""
    assert got["afterWindow"]["tapAfterWindow"] is False
    assert got["posts"] == [{"action": f"answer:{dec_1}", "value": "Yes"}]
    assert daemon.state[dec_1].open is False and daemon.state[dec_1].answer == "Yes"


@pytest.mark.anyio
async def test_omitted_confirmation_fetches_authoritative_decision_and_settles_receipt(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "Ship fixes"})
    drive = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive, {"brief": "Work item", "needs": {"node": "work"}})
    daemon.submit("lane.asked", MAIN, {"text": "Check first rollout", "parent": drive})
    child_1 = f"ask-{daemon.state.seq}"
    daemon.submit("decide", child_1, {"doc": QUESTION | {"title": "Ship first?"}})
    dec_1 = f"dec-{daemon.state.seq}"
    daemon.submit("lane.asked", MAIN, {"text": "Check second rollout", "parent": drive})
    child_2 = f"ask-{daemon.state.seq}"
    daemon.submit("decide", child_2, {"doc": QUESTION | {"title": "Ship second?"}})
    dec_2 = f"dec-{daemon.state.seq}"

    view0 = web.project(daemon.state, now, drive)
    assert view0["drive"] == drive and ids(view0["queue"]) == [dec_1, dec_2]
    fp0 = web.fingerprints(view0)

    state1, _ = reduce.reduce(
        daemon.state,
        Event(daemon.state.seq + 1, now, "decision.answered", dec_1, {"answer": "Yes", "source": "web"}),
    )
    state1, _ = reduce.reduce(
        state1,
        Event(
            state1.seq + 1,
            now + 1,
            "say",
            child_1,
            {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True},
        ),
    )
    state1, _ = reduce.reduce(
        state1,
        Event(state1.seq + 1, now + 1, "post.published", f"post-{state1.seq}", {"ref": "web/done-1", "drawn": "h"}),
    )
    view1 = web.project(state1, now + 1, drive)
    assert dec_1 not in view1["decisions"] and ids(view1["queue"]) == [dec_2]
    fp1 = web.fingerprints(view1)
    delta1 = web.diff_view(fp0, fp1, view1)
    assert delta1["decisions"][dec_1] is None

    state2, _ = reduce.reduce(
        state1,
        Event(state1.seq + 1, now, "decision.answered", dec_2, {"answer": "Yes", "source": "web"}),
    )
    state2, _ = reduce.reduce(
        state2,
        Event(
            state2.seq + 1,
            now + 2,
            "say",
            child_2,
            {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True},
        ),
    )
    state2, _ = reduce.reduce(
        state2,
        Event(state2.seq + 1, now + 2, "post.published", f"post-{state2.seq}", {"ref": "web/done-2", "drawn": "h"}),
    )
    view2 = web.project(state2, now + 2, drive)
    assert dec_2 not in view2["decisions"] and view2["queue"] == []
    delta2 = web.diff_view(fp1, web.fingerprints(view2), view2)
    assert delta2["decisions"][dec_2] is None

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"const port = {port}, ccuToken = {json.dumps(channel.token)};",
            f"let nowMs = {int((now + 2) * 1000)};",
            "Date.now = () => nowMs;",
            "const timers = new Map(); let nextTimerId = 1;",
            "const setTimeout = (cb, ms) => {",
            "  const id = nextTimerId++; timers.set(id, { cb, at: nowMs + ms, delay: ms }); return id;",
            "};",
            "const clearTimeout = (id) => { timers.delete(id); };",
            f"const drive = {json.dumps(drive)}, dec1 = {json.dumps(dec_1)}, dec2 = {json.dumps(dec_2)};",
            f"const view0 = {json.dumps(view0, default=sorted)};",
            f"const delta1 = {json.dumps(delta1, default=sorted)}, delta2 = {json.dumps(delta2, default=sorted)};",
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue', lastAnswer = null, warmed = true, rendered = '';",
            "let focusId = null, focusIndex = 0, esMsg = null;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const CSS = { escape: (s) => String(s) };",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const drafts = new Map(), receipts = new Map();",
            "const patched = {}, fetches = [];",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {}, inline = (t) => esc(t);",
            "const mergeMoments = () => [], humanizeMoments = (m) => m;",
            "class EventSource { constructor() {} close() {}",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } }",
            "let releasePending, markPending;",
            "const gatePending = new Promise((r) => { releasePending = r; });",
            "const pendingReached = new Promise((r) => { markPending = r; });",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  fetches.push(p);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  const res = await rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "  if (p === '/act' && JSON.parse(o.body).action === `answer:${dec2}`) {",
            "    markPending(); await gatePending;",
            "  }",
            "  return res;",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                    "formatWhen",
                    "answeredText",
                    "actionReceipt",
                    "choices",
                    "renderReceipt",
                    "isQueuePage",
                    "currentActionItem",
                    "render",
                )
            ),
            "const renderChrome = () => { renderReceipt(); };",
            "const renderPage = () => { const cur = focused(); rendered = cur ? choices(cur) : ''; };",
            fn("fetchItem", async_=True),
            "const pendingFetches = [], rawFetchItem = fetchItem;",
            "fetchItem = (...args) => { const p = rawFetchItem(...args); pendingFetches.push(p); return p; };",
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            "(async () => {",
            "  connectStream(drive);",
            "  esMsg({ data: JSON.stringify({ view: view0, history: [], more: null }) });",
            "  const answered1 = await act(`answer:${dec1}`, 'Yes',",
            "    { receiptId: dec1, label: 'Yes', answer: true });",
            "  esMsg({ data: JSON.stringify({ view: delta1 }) });",
            "  await Promise.all(pendingFetches.splice(0));",
            "  const afterOmit1 = {",
            "    answered: answered1,",
            "    inDecisions: dec1 in view.decisions,",
            "    receiptLeft: receipts.has(dec1),",
            "    unresolved: hasUnresolved(),",
            "    fetched: fetches.includes(`/api/item/${encodeURIComponent(dec1)}`),",
            "    choices: rendered,",
            "    footer: patched['#receipt'] ?? '',",
            "    timers: [...timers.values()].map(({ at }) => at),",
            "  };",
            "  focusId = dec2; render();",
            "  const pending2 = act(`answer:${dec2}`, 'Yes',",
            "    { receiptId: dec2, label: 'Yes', answer: true });",
            "  await pendingReached;",
            "  esMsg({ data: JSON.stringify({ view: delta2 }) });",
            "  releasePending();",
            "  const answered2 = await pending2;",
            "  await Promise.all(pendingFetches.splice(0));",
            "  const afterOmit2 = {",
            "    answered: answered2,",
            "    inDecisions: dec2 in view.decisions,",
            "    receiptLeft: receipts.has(dec2),",
            "    unresolved: hasUnresolved(),",
            "    fetched: fetches.includes(`/api/item/${encodeURIComponent(dec2)}`),",
            "    slots: queueSlots().map((q) => q.id),",
            "    choices: rendered,",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  const [tid, t] = [...timers][0] ?? [];",
            "  if (t) { timers.delete(tid); nowMs = t.at; t.cb(); }",
            "  const afterExpiry = {",
            "    fired: Boolean(t),",
            "    choices: rendered,",
            "    footer: patched['#receipt'] ?? '',",
            "    timersLeft: timers.size,",
            "  };",
            "  console.log(JSON.stringify({ afterOmit1, afterOmit2, afterExpiry }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    pattern = r'<button class="([^"]*)" data-answer="[^"]*" data-value="([^"]*)"([^>]*)>'
    o1 = got["afterOmit1"]
    assert o1["answered"] is True and o1["inDecisions"] is False
    assert o1["receiptLeft"] is False and o1["unresolved"] is False and o1["fetched"] is True
    assert '<p class="answered">' in o1["choices"] and "✓ Saved" not in o1["choices"]
    assert f'data-undo="{dec_1}"' in o1["choices"]
    assert f'data-undo="{dec_1}"' in o1["footer"] and "✓ Saved" not in o1["footer"]
    assert o1["timers"] == [int((now + 600) * 1000)]

    o2 = got["afterOmit2"]
    assert o2["answered"] is True and o2["inDecisions"] is False
    assert o2["receiptLeft"] is False and o2["unresolved"] is False and o2["fetched"] is True
    assert o2["slots"] == [dec_1, dec_2]
    assert '<p class="answered">' in o2["choices"] and "✓ Saved" not in o2["choices"]
    assert f'data-undo="{dec_2}"' in o2["choices"] and f'data-undo="{dec_2}"' in o2["footer"]

    exp = got["afterExpiry"]
    assert exp["fired"] is True and exp["timersLeft"] == 0 and exp["footer"] == ""
    assert f'data-undo="{dec_2}"' not in exp["choices"]
    btns = re.findall(pattern, exp["choices"])
    assert [(val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in btns] == [
        ("Yes", True, True),
        ("No", False, True),
    ]


@pytest.mark.anyio
async def test_cached_undo_expires_on_schedule_without_user_interaction(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "Ship fixes"})
    drive = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive, {"brief": "Work item", "needs": {"node": "work"}})
    daemon.submit("lane.asked", MAIN, {"text": "Check rollout", "parent": drive})
    child = f"ask-{daemon.state.seq}"
    daemon.submit("decide", child, {"doc": QUESTION | {"title": "Ship now?"}})
    dec_1 = f"dec-{daemon.state.seq}"

    view0 = web.project(daemon.state, now, drive)
    fp0 = web.fingerprints(view0)
    state1, _ = reduce.reduce(
        daemon.state,
        Event(daemon.state.seq + 1, now + 1, "decision.answered", dec_1, {"answer": "Yes", "source": "web"}),
    )
    view1 = web.project(state1, now + 1, drive)
    delta1 = web.diff_view(fp0, web.fingerprints(view1), view1)
    state2, _ = reduce.reduce(
        state1,
        Event(
            state1.seq + 1,
            now + 2,
            "say",
            child,
            {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True},
        ),
    )
    state2, _ = reduce.reduce(
        state2,
        Event(state2.seq + 1, now + 2, "post.published", f"post-{state2.seq}", {"ref": "web/done", "drawn": "h"}),
    )
    view2 = web.project(state2, now + 2, drive)
    assert dec_1 not in view2["decisions"] and view2["queue"] == []
    assert web.project(state2, now + 602, drive) == view2

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"const port = {port}, ccuToken = {json.dumps(channel.token)};",
            f"let nowMs = {int((now + 2) * 1000)};",
            "Date.now = () => nowMs;",
            "const timers = new Map(); let nextTimerId = 1;",
            "const setTimeout = (cb, ms) => {",
            "  const id = nextTimerId++; timers.set(id, { cb, at: nowMs + ms, delay: ms }); return id;",
            "};",
            "const clearTimeout = (id) => { timers.delete(id); };",
            f"const drive = {json.dumps(drive)}, dec1 = {json.dumps(dec_1)};",
            f"const view0 = {json.dumps(view0, default=sorted)}, view2 = {json.dumps(view2, default=sorted)};",
            f"const delta1 = {json.dumps(delta1, default=sorted)};",
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue', lastAnswer = null, warmed = true, renders = 0, rendered = '';",
            "let focusId = null, focusIndex = 0, esMsg = null;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const CSS = { escape: (s) => String(s) };",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const drafts = new Map(), receipts = new Map();",
            "const patched = {};",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {}, inline = (t) => esc(t);",
            "const mergeMoments = () => [], humanizeMoments = (m) => m;",
            "class EventSource { constructor() {} close() {}",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } }",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  return rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                    "formatWhen",
                    "answeredText",
                    "actionReceipt",
                    "choices",
                    "renderReceipt",
                    "isQueuePage",
                    "currentActionItem",
                    "render",
                )
            ),
            "const renderChrome = () => { renders += 1; renderReceipt(); };",
            "const renderPage = () => { const cur = focused(); rendered = cur ? choices(cur) : ''; };",
            fn("fetchItem", async_=True),
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            "(async () => {",
            "  connectStream(drive);",
            "  esMsg({ data: JSON.stringify({ view: view0, history: [], more: null }) });",
            "  await act(`answer:${dec1}`, 'Yes', { receiptId: dec1, label: 'Yes', answer: true });",
            "  const live1 = await (await rawFetch(`http://127.0.0.1:${port}/api/item/${encodeURIComponent(dec1)}`,",
            "    { headers: { 'X-Ccu-Token': ccuToken } })).json();",
            "  delta1.decisions[dec1].answer_seq = live1.answer_seq;",
            "  esMsg({ data: JSON.stringify({ view: delta1 }) });",
            "  esMsg({ data: JSON.stringify({ view: view2, history: [], more: null }) });",
            "  const before = {",
            "    inDecisions: dec1 in view.decisions,",
            "    renders,",
            "    choices: rendered,",
            "    footer: patched['#receipt'] ?? '',",
            "    timers: [...timers.values()].map(({ at, delay }) => ({ at, delay })),",
            "  };",
            "  let fired = false;",
            "  if (timers.size === 1) {",
            "    const [tid, t] = [...timers][0];",
            "    timers.delete(tid);",
            "    nowMs = t.at;",
            "    t.cb();",
            "    fired = true;",
            "  }",
            "  const after = {",
            "    fired,",
            "    renders,",
            "    choices: rendered,",
            "    footer: patched['#receipt'] ?? '',",
            "    timersLeft: timers.size,",
            "    slotKept: answeredSlots.has(dec1),",
            "    focusId,",
            "  };",
            "  console.log(JSON.stringify({ before, after }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    before, after = got["before"], got["after"]
    assert before["inDecisions"] is False
    assert f'data-undo="{dec_1}"' in before["choices"] and f'data-undo="{dec_1}"' in before["footer"]
    assert before["timers"] == [{"at": int((now + 601) * 1000), "delay": 599_000}]
    assert after["fired"] is True and after["renders"] == before["renders"] + 1
    assert after["timersLeft"] == 0 and after["slotKept"] is True and after["focusId"] == dec_1
    assert f'data-undo="{dec_1}"' not in after["choices"] and after["footer"] == ""
    pattern = r'<button class="([^"]*)" data-answer="[^"]*" data-value="([^"]*)"([^>]*)>'
    btns = re.findall(pattern, after["choices"])
    assert [(val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in btns] == [
        ("Yes", True, True),
        ("No", False, True),
    ]


@pytest.mark.anyio
async def test_expired_unfocused_answered_slot_releases_slot_and_cache(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "Ship fixes"})
    drive = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive, {"brief": "Work item", "needs": {"node": "work"}})
    daemon.submit("lane.asked", MAIN, {"text": "Check first rollout", "parent": drive})
    child_1 = f"ask-{daemon.state.seq}"
    daemon.submit("decide", child_1, {"doc": QUESTION | {"title": "First call?"}})
    dec_1 = f"dec-{daemon.state.seq}"
    daemon.submit("lane.asked", MAIN, {"text": "Check second rollout", "parent": drive})
    child_2 = f"ask-{daemon.state.seq}"
    daemon.submit("decide", child_2, {"doc": QUESTION | {"title": "Second call?"}})
    dec_2 = f"dec-{daemon.state.seq}"
    daemon.submit("decide", drive, {"doc": QUESTION | {"title": "Third call?"}})
    dec_3 = f"dec-{daemon.state.seq}"

    view0 = web.project(daemon.state, now, drive)
    assert view0["drive"] == drive and ids(view0["queue"]) == [dec_1, dec_2, dec_3]
    fp0 = web.fingerprints(view0)

    state1, _ = reduce.reduce(
        daemon.state,
        Event(daemon.state.seq + 1, now + 1, "decision.answered", dec_1, {"answer": "Yes", "source": "web"}),
    )
    view1 = web.project(state1, now + 1, drive)
    fp1 = web.fingerprints(view1)
    delta1 = web.diff_view(fp0, fp1, view1)

    state2, _ = reduce.reduce(
        state1,
        Event(state1.seq + 1, now + 11, "decision.answered", dec_2, {"answer": "Yes", "source": "web"}),
    )
    view2 = web.project(state2, now + 11, drive)
    delta2 = web.diff_view(fp1, web.fingerprints(view2), view2)

    state3 = state2
    for idx, child in enumerate((child_1, child_2), start=1):
        state3, _ = reduce.reduce(
            state3,
            Event(
                state3.seq + 1,
                now + 12,
                "say",
                child,
                {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True},
            ),
        )
        state3, _ = reduce.reduce(
            state3,
            Event(
                state3.seq + 1,
                now + 12,
                "post.published",
                f"post-{state3.seq}",
                {"ref": f"web/done-{idx}", "drawn": "h"},
            ),
        )
    view3 = web.project(state3, now + 12, drive)
    assert dec_1 not in view3["decisions"] and dec_2 not in view3["decisions"]
    assert ids(view3["queue"]) == [dec_3]

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"const port = {port}, ccuToken = {json.dumps(channel.token)};",
            f"let nowMs = {int((now + 12) * 1000)};",
            "Date.now = () => nowMs;",
            "const timers = new Map(); let nextTimerId = 1;",
            "const setTimeout = (cb, ms) => {",
            "  const id = nextTimerId++; timers.set(id, { cb, at: nowMs + ms, delay: ms }); return id;",
            "};",
            "const clearTimeout = (id) => { timers.delete(id); };",
            f"const drive = {json.dumps(drive)};",
            f"const dec1 = {json.dumps(dec_1)}, dec2 = {json.dumps(dec_2)}, dec3 = {json.dumps(dec_3)};",
            f"const view0 = {json.dumps(view0, default=sorted)}, view3 = {json.dumps(view3, default=sorted)};",
            f"const delta1 = {json.dumps(delta1, default=sorted)}, delta2 = {json.dumps(delta2, default=sorted)};",
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue', lastAnswer = null, warmed = true, rendered = '';",
            "let focusId = null, focusIndex = 0, esMsg = null;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const CSS = { escape: (s) => String(s) };",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const drafts = new Map(), receipts = new Map();",
            "const patched = {};",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {}, inline = (t) => esc(t);",
            "const mergeMoments = () => [], humanizeMoments = (m) => m;",
            "class EventSource { constructor() {} close() {}",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } }",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  return rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                    "formatWhen",
                    "answeredText",
                    "actionReceipt",
                    "choices",
                    "renderReceipt",
                    "isQueuePage",
                    "currentActionItem",
                    "render",
                )
            ),
            "const renderChrome = () => { renderReceipt(); };",
            "const renderPage = () => { const cur = focused(); rendered = cur ? choices(cur) : ''; };",
            fn("fetchItem", async_=True),
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            "const fireNext = () => {",
            "  if (timers.size !== 1) return false;",
            "  const [tid, t] = [...timers][0];",
            "  timers.delete(tid);",
            "  nowMs = t.at;",
            "  t.cb();",
            "  return true;",
            "};",
            "(async () => {",
            "  connectStream(drive);",
            "  esMsg({ data: JSON.stringify({ view: view0, history: [], more: null }) });",
            "  await act(`answer:${dec1}`, 'Yes', { receiptId: dec1, label: 'Yes', answer: true });",
            "  esMsg({ data: JSON.stringify({ view: delta1 }) });",
            "  focusId = dec2; render();",
            "  await act(`answer:${dec2}`, 'Yes', { receiptId: dec2, label: 'Yes', answer: true });",
            "  esMsg({ data: JSON.stringify({ view: delta2 }) });",
            "  esMsg({ data: JSON.stringify({ view: view3, history: [], more: null }) });",
            "  const bothActive = {",
            "    slots: queueSlots().map((q) => q.id),",
            "    focusId,",
            "    has1: answeredSlots.has(dec1), cached1: fetchedItems.has(dec1),",
            "    has2: answeredSlots.has(dec2), cached2: fetchedItems.has(dec2),",
            "    nextAt: timers.size === 1 ? [...timers.values()][0].at : null,",
            "  };",
            "  const fired1 = fireNext();",
            "  const afterFirstExpiry = {",
            "    fired: fired1,",
            "    slots: queueSlots().map((q) => q.id),",
            "    focusId,",
            "    has1: answeredSlots.has(dec1), cached1: fetchedItems.has(dec1),",
            "    has2: answeredSlots.has(dec2), cached2: fetchedItems.has(dec2),",
            '    dec2HasUndo: rendered.includes(`data-undo="${dec2}"`),',
            "    nextAt: timers.size === 1 ? [...timers.values()][0].at : null,",
            "  };",
            "  const fired2 = fireNext();",
            "  const afterSecondExpiry = {",
            "    fired: fired2,",
            "    slots: queueSlots().map((q) => q.id),",
            "    focusId,",
            "    has2: answeredSlots.has(dec2), cached2: fetchedItems.has(dec2),",
            '    dec2HasUndo: rendered.includes(`data-undo="${dec2}"`),',
            "    footer: patched['#receipt'] ?? '',",
            "    timersLeft: timers.size,",
            "  };",
            "  focusId = dec3; render();",
            "  const afterMoveFocus = {",
            "    slots: queueSlots().map((q) => q.id),",
            "    focusId,",
            "    has2: answeredSlots.has(dec2), cached2: fetchedItems.has(dec2),",
            "  };",
            "  console.log(JSON.stringify({ bothActive, afterFirstExpiry, afterSecondExpiry, afterMoveFocus }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    assert got["bothActive"] == {
        "slots": [dec_1, dec_2, dec_3],
        "focusId": dec_2,
        "has1": True,
        "cached1": True,
        "has2": True,
        "cached2": True,
        "nextAt": int((now + 601) * 1000),
    }
    assert got["afterFirstExpiry"] == {
        "fired": True,
        "slots": [dec_3, dec_2],
        "focusId": dec_2,
        "has1": False,
        "cached1": False,
        "has2": True,
        "cached2": True,
        "dec2HasUndo": True,
        "nextAt": int((now + 611) * 1000),
    }
    assert got["afterSecondExpiry"] == {
        "fired": True,
        "slots": [dec_3, dec_2],
        "focusId": dec_2,
        "has2": True,
        "cached2": True,
        "dec2HasUndo": False,
        "footer": "",
        "timersLeft": 0,
    }
    assert got["afterMoveFocus"] == {
        "slots": [dec_3],
        "focusId": dec_3,
        "has2": False,
        "cached2": False,
    }


@pytest.mark.anyio
async def test_uncertain_answer_stays_uncertain_when_recovery_fetch_returns_open_decision(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "First drive"})
    drive_1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive_1, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive_1, {"brief": "Work one", "needs": {"node": "work"}})
    daemon.submit("decide", drive_1, {"doc": QUESTION | {"title": "Ship now?"}})
    dec_1 = f"dec-{daemon.state.seq}"
    daemon.submit("owner.said", "web/2", {"text": "Second drive"})
    drive_2 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive_2, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive_2, {"brief": "Work two", "needs": {"node": "work"}})

    view1 = web.project(daemon.state, now, drive_1)
    view2 = web.project(daemon.state, now, drive_2)
    assert view1["drive"] == drive_1 and dec_1 in view1["decisions"] and ids(view1["queue"]) == [dec_1]
    assert view2["drive"] == drive_2 and dec_1 not in view2["decisions"] and view2["queue"] == []
    assert web.item_row(daemon.state, dec_1, now)["kind"] == "decision"
    assert "kind" not in view1["decisions"][dec_1]

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"const port = {port}, ccuToken = {json.dumps(channel.token)};",
            f"Date.now = () => {int((now + 2) * 1000)};",
            f"const drive1 = {json.dumps(drive_1)}, drive2 = {json.dumps(drive_2)}, dec1 = {json.dumps(dec_1)};",
            f"const view1 = {json.dumps(view1, default=sorted)}, view2 = {json.dumps(view2, default=sorted)};",
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue', lastAnswer = null, warmed = true;",
            "let focusId = null, focusIndex = 0, esMsg = null;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const CSS = { escape: (s) => String(s) };",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const drafts = new Map(), receipts = new Map();",
            "const patched = {};",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {}, inline = (t) => esc(t);",
            "const mergeMoments = () => [], humanizeMoments = (m) => m;",
            "class EventSource { constructor() {} close() {}",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } }",
            "let releaseDrop, markDrop, gateItem = null, releaseItem = null;",
            "const gateDrop = new Promise((r) => { releaseDrop = r; });",
            "const dropReached = new Promise((r) => { markDrop = r; });",
            "let itemFetches = 0;",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  if (p === '/act') {",
            "    markDrop();",
            "    await gateDrop;",
            "    throw new TypeError('Failed to fetch');",
            "  }",
            "  if (p === `/api/item/${encodeURIComponent(dec1)}`) {",
            "    itemFetches += 1;",
            "    if (gateItem) await gateItem;",
            "  }",
            "  return rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                    "formatWhen",
                    "answeredText",
                    "actionReceipt",
                    "choices",
                    "renderReceipt",
                    "isQueuePage",
                    "currentActionItem",
                    "render",
                )
            ),
            "const renderChrome = () => { renderReceipt(); };",
            "const renderPage = () => { focused(); };",
            fn("fetchItem", async_=True),
            "const pendingFetches = [], rawFetchItem = fetchItem;",
            "fetchItem = (...args) => { const p = rawFetchItem(...args); pendingFetches.push(p); return p; };",
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            "renderLoading = () => {};",
            "(async () => {",
            "  const decItem = { id: dec1, kind: 'decision', options: ['Yes', 'No'] };",
            "  connectStream(drive1);",
            "  esMsg({ data: JSON.stringify({ view: view1, history: [], more: null }) });",
            "  const pending = act(`answer:${dec1}`, 'Yes', { receiptId: dec1, label: 'Yes', answer: true });",
            "  await dropReached;",
            "  connectStream(drive2);",
            "  esMsg({ data: JSON.stringify({ view: view2, history: [], more: null }) });",
            "  releaseDrop();",
            "  const ok = await pending;",
            "  await Promise.all(pendingFetches.splice(0));",
            "  const afterOpenFetch = {",
            "    ok,",
            "    itemFetches,",
            "    fetchedKind: fetchedItems.get(dec1)?.kind ?? null,",
            "    fetchedOpen: fetchedItems.get(dec1)?.open ?? null,",
            "    receiptLeft: receipts.has(dec1),",
            "    uncertain: receipts.get(dec1)?.uncertain ?? '',",
            "    unresolved: hasUnresolved(),",
            "    receipt: actionReceipt(dec1),",
            "    choices: choices(decItem),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  gateItem = new Promise((r) => { releaseItem = r; });",
            "  esMsg({ data: JSON.stringify({ view: view2, history: [], more: null }) });",
            "  connectStream(drive1);",
            "  releaseItem(); gateItem = null;",
            "  await Promise.all(pendingFetches.splice(0));",
            "  const afterStaleSwitch = {",
            "    receiptLeft: receipts.has(dec1),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  esMsg({ data: JSON.stringify({ view: view1, history: [], more: null }) });",
            "  const backOnDrive1 = {",
            "    receiptLeft: receipts.has(dec1),",
            "    receipt: actionReceipt(dec1),",
            "    choices: choices(decItem),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  const res = await rawFetch(`http://127.0.0.1:${port}/act`, {",
            "    method: 'POST',",
            "    headers: { 'X-Ccu-Token': ccuToken, Origin: `http://127.0.0.1:${port}` },",
            "    body: JSON.stringify({ action: `answer:${dec1}`, value: 'Yes' }),",
            "  });",
            "  if (res.status !== 200) throw new Error(`expected 200, got ${res.status}`);",
            "  connectStream(drive2);",
            "  esMsg({ data: JSON.stringify({ view: view2, history: [], more: null }) });",
            "  await Promise.all(pendingFetches.splice(0));",
            "  const afterRealAnswer = {",
            "    receiptLeft: receipts.has(dec1),",
            "    unresolved: hasUnresolved(),",
            "    decisionOpen: decisionOf(dec1)?.open ?? null,",
            "    decisionAnswer: decisionOf(dec1)?.answer ?? null,",
            "    receipt: actionReceipt(dec1),",
            "    choices: choices(decItem),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  console.log(JSON.stringify({",
            "    afterOpenFetch, afterStaleSwitch, backOnDrive1, afterRealAnswer,",
            "  }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    pattern = r'<button class="([^"]*)" data-answer="[^"]*" data-value="([^"]*)"([^>]*)>'
    open_fetch = got["afterOpenFetch"]
    assert open_fetch["ok"] is False
    assert open_fetch["itemFetches"] == 1
    assert open_fetch["fetchedKind"] == "decision" and open_fetch["fetchedOpen"] is True
    assert open_fetch["receiptLeft"] is True and open_fetch["unresolved"] is True
    assert "Connection dropped before confirmation" in open_fetch["uncertain"]
    assert "Connection dropped before confirmation" in open_fetch["receipt"]
    assert "Ship now? · Yes: Connection dropped before confirmation" in open_fetch["footer"]
    for text in (open_fetch["receipt"], open_fetch["footer"]):
        assert "Saved" not in text and "✓ Sent" not in text and ">Yes<" not in text and "data-undo=" not in text
    open_btns = re.findall(pattern, open_fetch["choices"])
    assert [(val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in open_btns] == [
        ("Yes", False, True),
        ("No", False, True),
    ]

    assert got["afterStaleSwitch"]["receiptLeft"] is True
    assert "Connection dropped before confirmation" in got["afterStaleSwitch"]["footer"]

    back = got["backOnDrive1"]
    assert back["receiptLeft"] is True
    assert "Connection dropped before confirmation" in back["receipt"]
    assert "Connection dropped before confirmation" in back["footer"]
    back_btns = re.findall(pattern, back["choices"])
    assert [(val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in back_btns] == [
        ("Yes", False, True),
        ("No", False, True),
    ]

    settled = got["afterRealAnswer"]
    assert settled["receiptLeft"] is False and settled["unresolved"] is False
    assert settled["decisionOpen"] is False and settled["decisionAnswer"] == "Yes"
    assert "Connection dropped" not in settled["receipt"]
    assert '<p class="answered">' in settled["choices"] and f'data-undo="{dec_1}"' in settled["choices"]
    assert settled["footer"] == ""
    settled_btns = re.findall(pattern, settled["choices"])
    assert [(val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in settled_btns] == [
        ("Yes", True, True),
        ("No", False, True),
    ]
    assert daemon.state[dec_1].open is False and daemon.state[dec_1].answer == "Yes"


@pytest.mark.anyio
async def test_dropped_answer_warning_wraps_long_unbroken_question_and_pick_at_390(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    question, pick = "q" * 150, "p" * 30
    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/1", {"text": "Ship fix?"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": None})
    doc = {"title": question, "blocks": [{"kind": "options", "options": [{"label": pick}, {"label": "No"}]}]}
    daemon.submit("decide", "ask-1", {"doc": doc})
    dec_id = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      await window.__ccuReady();
      const origFetch = window.fetch;
      window.fetch = (...args) =>
        String(args[0]) === "/act" ? Promise.reject(new TypeError("Failed to fetch")) : origFetch(...args);
      document.querySelector(`[data-answer={json.dumps(dec_id)}][data-value={json.dumps(pick)}]`).click();
      const receipt = document.getElementById("receipt");
      await new Promise((r) => {{
        const done = () => receipt.textContent.includes("Connection dropped") && r();
        new MutationObserver(done).observe(receipt, {{ childList: true, subtree: true, characterData: true }});
        done();
      }});
      document.documentElement.dataset.probe = JSON.stringify({{
        footer: receipt.textContent.trim(),
        right: receipt.getBoundingClientRect().right,
        scrollWidth: document.documentElement.scrollWidth,
        innerWidth: window.innerWidth,
      }});
    }})()"""
    try:
        dom, _ = await picture.capture(
            f"{base}#/item/{dec_id}", tmp_path / "dropped-390", size=(390, 844), wait=wait_js
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    match = re.search(r'data-probe="([^"]*)"', dom)
    assert match is not None
    probed = json.loads(html.unescape(match[1]))
    assert (
        probed["footer"] == f"{question} · {pick}: Connection dropped before confirmation — waiting for daemon status."
    )
    assert probed["innerWidth"] == 390 and probed["scrollWidth"] <= 390 and probed["right"] <= 390


@pytest.mark.anyio
async def test_optimistic_undo_with_dropped_response_reconciles_against_confirmed_answer(tmp_path: Path) -> None:
    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "First drive"})
    drive_1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive_1, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive_1, {"brief": "Work one", "needs": {"node": "work"}})
    daemon.submit("decide", drive_1, {"doc": QUESTION | {"title": "Ship now?"}})
    dec_1 = f"dec-{daemon.state.seq}"
    daemon.submit("owner.said", "web/2", {"text": "Second drive"})
    drive_2 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive_2, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive_2, {"brief": "Work two", "needs": {"node": "work"}})

    view1 = web.project(daemon.state, now, drive_1)
    view2 = web.project(daemon.state, now, drive_2)
    assert view1["drive"] == drive_1 and dec_1 in view1["decisions"]
    assert view2["drive"] == drive_2 and dec_1 not in view2["decisions"]

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"const port = {port}, ccuToken = {json.dumps(channel.token)};",
            f"Date.now = () => {int((now + 2) * 1000)};",
            f"const drive1 = {json.dumps(drive_1)}, drive2 = {json.dumps(drive_2)}, dec1 = {json.dumps(dec_1)};",
            f"const view1 = {json.dumps(view1, default=sorted)}, view2 = {json.dumps(view2, default=sorted)};",
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue', lastAnswer = null, warmed = true;",
            "let focusId = null, focusIndex = 0, esMsg = null;",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "const location = { hash: lastHash }, history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const CSS = { escape: (s) => String(s) };",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const drafts = new Map(), receipts = new Map();",
            "const patched = {};",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: ccuToken } : null);",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {}, inline = (t) => esc(t);",
            "const mergeMoments = () => [], humanizeMoments = (m) => m;",
            "class EventSource { constructor() {} close() {}",
            "  addEventListener(k, f) { if (k === 'message') esMsg = f; } }",
            "let undoMode = 'succeed-then-drop', releaseDrop, markDrop, gateItem = null, releaseItem = null;",
            "const gateDrop = new Promise((r) => { releaseDrop = r; });",
            "const dropReached = new Promise((r) => { markDrop = r; });",
            "const rawFetch = globalThis.fetch;",
            "globalThis.fetch = async (u, o = {}) => {",
            "  const p = String(u);",
            "  const hdrs = { ...(o.headers ?? {}), ...(p === '/act' ? { Origin: `http://127.0.0.1:${port}` } : {}) };",
            "  if (p === '/act' && JSON.parse(o.body).action === `undo:${dec1}`) {",
            "    if (undoMode === 'succeed-then-drop') {",
            "      const res = await rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "      if (res.status !== 200) throw new Error(`expected 200, got ${res.status}`);",
            "      markDrop();",
            "      await gateDrop;",
            "      throw new TypeError('Failed to fetch');",
            "    }",
            "    if (undoMode === 'drop-before-server') throw new TypeError('Failed to fetch');",
            "  }",
            "  if (p === `/api/item/${encodeURIComponent(dec1)}` && gateItem) await gateItem;",
            "  return rawFetch(`http://127.0.0.1:${port}${p}`, { ...o, headers: hdrs });",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                    "formatWhen",
                    "answeredText",
                    "actionReceipt",
                    "choices",
                    "renderReceipt",
                    "isQueuePage",
                    "currentActionItem",
                    "render",
                )
            ),
            "const renderChrome = () => { renderReceipt(); };",
            "const renderPage = () => { focused(); };",
            fn("fetchItem", async_=True),
            "const pendingFetches = [], rawFetchItem = fetchItem;",
            "fetchItem = (...args) => { const p = rawFetchItem(...args); pendingFetches.push(p); return p; };",
            fn("act", async_=True),
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            "renderLoading = () => {};",
            "(async () => {",
            "  const decItem = { id: dec1, kind: 'decision', options: ['Yes', 'No'] };",
            "  connectStream(drive1);",
            "  esMsg({ data: JSON.stringify({ view: view1, history: [], more: null }) });",
            "  const answered1 = await act(`answer:${dec1}`, 'Yes', { receiptId: dec1, label: 'Yes', answer: true });",
            "  const pendingUndo = act(`undo:${dec1}`, '',",
            "    { receiptId: dec1, label: 'Undo', undo: true, answerSeq: undoSeq(dec1) });",
            "  await dropReached;",
            "  connectStream(drive2);",
            "  esMsg({ data: JSON.stringify({ view: view2, history: [], more: null }) });",
            "  releaseDrop();",
            "  const undo1Ok = await pendingUndo;",
            "  await Promise.all(pendingFetches.splice(0));",
            "  const afterSwitchUndo = {",
            "    answered1,",
            "    undo1Ok,",
            "    receiptLeft: receipts.has(dec1),",
            "    unresolved: hasUnresolved(),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  connectStream(drive1);",
            "  esMsg({ data: JSON.stringify({ view: view1, history: [], more: null }) });",
            "  const backOnDrive1 = {",
            "    receiptLeft: receipts.has(dec1),",
            "    receipt: actionReceipt(dec1),",
            "    choices: choices(decItem),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  const answered2 = await act(`answer:${dec1}`, 'No', { receiptId: dec1, label: 'No', answer: true });",
            "  undoMode = 'drop-before-server';",
            "  gateItem = new Promise((r) => { releaseItem = r; });",
            "  const undo2Ok = await act(`undo:${dec1}`, '',",
            "    { receiptId: dec1, label: 'Undo', undo: true, answerSeq: undoSeq(dec1) });",
            "  esMsg({ data: JSON.stringify({ view: {} }) });",
            "  const duringFailedUndo = {",
            "    answered2,",
            "    undo2Ok,",
            "    receiptLeft: receipts.has(dec1),",
            "    unresolved: hasUnresolved(),",
            "    receipt: actionReceipt(dec1),",
            "    choices: choices(decItem),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  releaseItem(); gateItem = null;",
            "  await Promise.all(pendingFetches.splice(0));",
            "  const afterClosedFetch = {",
            "    receiptLeft: receipts.has(dec1),",
            "    unresolved: hasUnresolved(),",
            "    receipt: actionReceipt(dec1),",
            "    choices: choices(decItem),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  const res = await rawFetch(`http://127.0.0.1:${port}/act`, {",
            "    method: 'POST',",
            "    headers: { 'X-Ccu-Token': ccuToken, Origin: `http://127.0.0.1:${port}` },",
            "    body: JSON.stringify({ action: `undo:${dec1}`, value: '',",
            "      answer_seq: fetchedOf(dec1, 'decision')?.answer_seq }),",
            "  });",
            "  if (res.status !== 200) throw new Error(`expected 200, got ${res.status}`);",
            "  esMsg({ data: JSON.stringify({ view: {} }) });",
            "  await Promise.all(pendingFetches.splice(0));",
            "  const afterCoalescedStay = {",
            "    receiptLeft: receipts.has(dec1),",
            "    unresolved: hasUnresolved(),",
            "    receipt: actionReceipt(dec1),",
            "    choices: choices(decItem),",
            "    footer: patched['#receipt'] ?? '',",
            "  };",
            "  console.log(JSON.stringify({",
            "    afterSwitchUndo, backOnDrive1, duringFailedUndo, afterClosedFetch, afterCoalescedStay,",
            "  }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    try:
        proc = await asyncio.create_subprocess_exec(
            "bun", "-e", script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await proc.communicate()
        assert proc.returncode == 0, stderr.decode()
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(stdout.decode())
    pattern = r'<button class="([^"]*)" data-answer="[^"]*" data-value="([^"]*)"([^>]*)>'
    open_btns = [("Yes", False, False), ("No", False, False)]
    disabled_btns = [("Yes", False, True), ("No", False, True)]

    def btns(html_text: str) -> list[tuple[str, bool, bool]]:
        return [
            (val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in re.findall(pattern, html_text)
        ]

    switched = got["afterSwitchUndo"]
    assert switched == {"answered1": True, "undo1Ok": False, "receiptLeft": False, "unresolved": False, "footer": ""}

    back = got["backOnDrive1"]
    assert back["receiptLeft"] is False and back["footer"] == ""
    assert "Connection dropped" not in back["receipt"]
    assert '<p class="answered">' not in back["choices"] and "data-undo=" not in back["choices"]
    assert btns(back["choices"]) == open_btns

    during = got["duringFailedUndo"]
    assert during["answered2"] is True and during["undo2Ok"] is False
    assert during["receiptLeft"] is True and during["unresolved"] is True
    assert "Connection dropped before confirmation" in during["receipt"]
    assert "Connection dropped before confirmation" in during["footer"]
    assert btns(during["choices"]) == disabled_btns

    closed = got["afterClosedFetch"]
    assert closed["receiptLeft"] is True and closed["unresolved"] is True
    assert "Connection dropped before confirmation" in closed["receipt"]
    assert "Connection dropped before confirmation" in closed["footer"]
    assert btns(closed["choices"]) == disabled_btns

    coalesced = got["afterCoalescedStay"]
    assert coalesced["receiptLeft"] is False and coalesced["unresolved"] is False and coalesced["footer"] == ""
    assert "Connection dropped" not in coalesced["receipt"]
    assert btns(coalesced["choices"]) == open_btns
    assert daemon.state[dec_1].open is True and daemon.state[dec_1].answer is None


def test_project_slims_only_older_completed_non_held_runs_and_keeps_item_detail() -> None:
    day1, day2 = 1_700_000_100.0, 1_700_000_100.0 + 86_400.0
    story = Story()
    story.at = day1
    story("owner.said", "web/1", text="Speed up cold load")
    story("judge.answered", "ask-1", question="route", lane="lane-speed", channel=None)

    story("task", "ask-1", brief="Old ok brief\nFull brief for detail fetch.", role="builder")
    old_ok = f"run-{story.state.seq}"
    story("run.started", old_ok, host="local", attach=("tmux", "a"), stream="/s/ok.jsonl", pid=1)
    story("run.ended", old_ok, outcome="ok", dollars=1.5, tokens={"opus/input": 100}, result="Old ok result.")

    story("task", "ask-1", brief="Old failed brief\nFailed detail fetch.", role="builder")
    old_fail = f"run-{story.state.seq}"
    story("run.started", old_fail, host="local", attach=("tmux", "b"), stream="/s/fail.jsonl", pid=2)
    story("run.ended", old_fail, outcome="failed", dollars=0.5, result="failed: boom\ntraceback")

    story.at = day2
    story("task", "ask-1", brief="Today done brief", role="builder")
    today_done = f"run-{story.state.seq}"
    story("run.started", today_done, host="local", stream="/s/today.jsonl", pid=3)
    story("run.ended", today_done, outcome="ok", dollars=0.25, result="Today result.")

    story("task", "ask-1", brief="Live brief", role="builder")
    live_run = f"run-{story.state.seq}"
    story("run.started", live_run, host="local", stream="/s/live.jsonl", pid=4)

    story("task", "ask-1", brief="Held brief", role="builder")
    held_run = f"run-{story.state.seq}"
    rec = Record(id="speed/N1", wait=None, kind="note", path="n1.md", title="Cold load", status="open", run=old_ok)
    story.state = story.state.put(replace(story.state[held_run], held={"run": held_run}, wait=until(BUDGET)), rec)

    view = web.project(story.state, day2)
    by_id = {r["id"]: r for r in view["runs"]}
    assert {old_ok, old_fail, today_done, live_run, held_run} <= set(by_id)

    assert not web.SLIM_RUN_DROPS & set(by_id[old_ok]) and by_id[old_ok]["tokens"] == {"opus/input": 100}
    assert by_id[old_fail]["result"] == "failed: boom\ntraceback"
    for rid in (old_ok, old_fail):
        detail = web.item_row(story.state, rid, day2)
        assert detail is not None and "result" in detail and "task_brief" in detail and "for_title" in detail
    assert (by_id[old_ok]["dollars"], by_id[old_ok]["finished"], by_id[old_ok]["status"]) == (1.5, day1, "done")
    assert [p["title"] for p in by_id[old_ok]["produced"]] == ["Cold load"]
    assert by_id[old_fail]["status"] == "failed" and by_id[old_fail]["reason"]

    for rid in (today_done, live_run, held_run):
        assert {"for_title", "summary", "tokens", "host", "has_steps", "task_title"} <= set(by_id[rid])
    assert by_id[held_run]["status"] == "held" and by_id[held_run]["held"]


@pytest.mark.anyio
async def test_selected_drive_scopes_history_spend_now_counts_and_links(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [1_700_000_100.0]
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])

    def ask(src: str, text: str, lane: str) -> str:
        daemon.submit("owner.said", src, {"text": text})
        aid = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", aid, {"question": "route", "lane": lane, "channel": None})
        return aid

    d1 = ask("web/d1", "Build query engine", "lane-shared")
    daemon.submit("task", d1, {"brief": "Work on d1", "needs": {"node": "work"}})
    r1 = f"run-{daemon.state.seq}"
    daemon.submit("run.ended", r1, {"outcome": "ok", "dollars": 1451.0, "result": "Done."})
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Ship d1?"}})
    dec1 = f"dec-{daemon.state.seq}"

    d2 = ask("web/d2", "Other drive on same lane", "lane-shared")
    daemon.submit("task", d2, {"brief": "Work on d2", "needs": {"node": "work"}})
    r2 = f"run-{daemon.state.seq}"
    daemon.submit("run.ended", r2, {"outcome": "ok", "dollars": 223.0, "result": "Done."})
    daemon.submit("task", d2, {"brief": "Second d2 task"})
    daemon.submit("run.ended", f"run-{daemon.state.seq}", {"outcome": "ok", "dollars": 0.0, "result": "Done."})

    view = web.project(daemon.state, now[0], drive=d1)
    assert view["cost"]["dollars"] == pytest.approx(1451.0)
    lane = next(ln for ln in view["lanes"] if ln["id"] == "lane-shared")
    assert lane["tasks"] == {"done": 1, "failed": 0, "working": 0, "stopped": 0, "total": 1}

    channel = web.Web(daemon)
    d1_hist = channel.page(drive=d1)["history"]
    assert d1_hist and all(m.get("ask") == d1 for m in d1_hist)
    assert r1 in {m["subject"] for m in d1_hist} and r2 not in {m["subject"] for m in d1_hist}

    for i in range(2):
        daemon.submit("task", d2, {"brief": f"Extra d2 task {i}"})
        daemon.submit("run.ended", f"run-{daemon.state.seq}", {"outcome": "ok", "dollars": 0.0, "result": "Done."})
    monkeypatch.setattr(web, "PAGE", 2)
    monkeypatch.setattr(web, "SCAN", 2)
    bounded = channel.page(drive=d1)
    assert bounded["history"] == [] and bounded["more"] is not None
    assert not bounded["range"]["complete"]
    found = channel.page(before=bounded["more"], drive=d1)
    assert [m["seq"] for m in found["history"]] == [m["seq"] for m in d1_hist[-2:]]
    calls, real_moment = 0, web.moment

    def counted(*args: Any, **kwargs: Any) -> dict[str, Any] | None:
        nonlocal calls
        calls += 1
        return real_moment(*args, **kwargs)

    monkeypatch.setattr(web, "moment", counted)
    older_d2 = channel.page(before=bounded["more"], drive=d2)
    assert calls == 1 and [m["seq"] for m in older_d2["history"]] == [web.seq(d2)] and older_d2["more"] is None
    if daemon.timer:
        daemon.timer.cancel()

    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"let view = {json.dumps(view, default=sorted)}, moments = [];",
            f"let focusId = {json.dumps(dec1)}, focusIndex = 0;",
            f"let route = {{ page: 'queue', id: '', params: new URLSearchParams('drive={d1}') }};",
            "let mapSelected = null;",
            "const location = { hash: '#/queue?drive=" + d1 + "' }, mapData = new Map(), patched = {};",
            "const expandedWords = new Set(), expandedHeadings = new Set();",
            "const drafts = new Map(), receipts = new Map();",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = () => ({ hidden: false });",
            "const renderMapFold = () => {}, shouldShowMap = () => false, mapHTML = () => '';",
            "const isQueuePage = () => route.page === 'queue';",
            "const subject = () => null, runChip = () => '', subjectRow = () => '';",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            "const agentRuns = () => view.runs.filter((r) => r.live || r.status === 'held'"
            " || (r.finished != null && dayOf(r.finished) === view.cost.day));",
            *(
                fn(n)
                for n in (
                    "relative",
                    "safeHref",
                    "link",
                    "decodeSlack",
                    "shortUrl",
                    "slackLink",
                    "plainSlack",
                    "inline",
                    "pageDecisionId",
                    "pageCardTitle",
                    "pageLabel",
                    "collectionName",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                    "wordsFold",
                    "wordsDisclosure",
                    "taskCounts",
                    "countScopeText",
                    "progressRing",
                    "askSummaryHTML",
                    "laneDisplayTitle",
                    "laneCardHTML",
                    "projectLanesHTML",
                    "nowHTML",
                    "runRowHTML",
                    "groupRuns",
                    "agentsHTML",
                    "renderContext",
                )
            ),
            "renderContext();",
            "const ctx = patched['#context'], now = nowHTML(), agents = agentsHTML();",
            "console.log(JSON.stringify({ ctx, now, agents }));",
        ]
    )
    got = json.loads(subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True).stdout)
    assert "#/page/page-lane-shared" not in got["ctx"] and "#/lane/lane-shared" in got["ctx"]
    assert "this drive" in got["now"] and "this lane, all asks" not in got["now"]
    assert "#/lane/lane-shared" in got["now"] and "#/page/page-lane-shared" not in got["now"]
    assert "#/lane/lane-shared" in got["agents"] and "#/page/page-lane-shared" not in got["agents"]


def test_directly_linked_finished_drive_shows_manual_title() -> None:
    story = Story()

    def make_drive(src: str, words: str, lane: str, manual: str, *, close: bool = False, aid: str | None = None) -> str:
        if aid:
            story("lane.configured", lane, channel=None)
            story.state = story.state.put(Ask(id=aid, wait=OWNER, words=words, source=aid, lane=lane))
            got = aid
        else:
            story("owner.said", src, text=words)
            got = f"ask-{story.state.seq}"
            story("judge.answered", got, question="route", lane=lane, channel=None)
        story("task", got, brief="Work item", needs={"node": "work"})
        story("ask.title", got, title=manual)
        if close:
            story("say", got, doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
            story("post.published", f"post-{story.state.seq}", ref=f"{src}/done", drawn="h")
        return got

    d_live = make_drive("web/live", "Live work", "lane-live", "Single-drive dashboard")
    d_done = make_drive("web/done", "Limit spend", "lane-done", "Daily spending limits per drive", close=True)
    d_defect = make_drive(
        "web/defect",
        "Fix reads",
        META,
        "Reliable design-doc reads",
        close=True,
        aid="ask-266577.defect-147418.0",
    )

    default_view = web.project(story.state, story.at)
    assert default_view["drive"] == d_live and [r["id"] for r in default_view["drives"]] == [d_live, ""]

    linked = {
        "done": web.project(story.state, story.at, drive=d_done),
        "defect": web.project(story.state, story.at, drive=d_defect),
    }
    assert linked["done"]["drive"] == d_done and linked["done"]["drive_title"] == "Daily spending limits per drive"
    assert linked["defect"]["drive"] == d_defect and linked["defect"]["drive_title"] == "Reliable design-doc reads"
    assert all([r["id"] for r in v["drives"]] == [d_live, ""] for v in linked.values())

    site = (web.SITE / "app.js").read_text()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    script = "\n".join(
        [
            f"const linked = {json.dumps(linked, default=sorted)};",
            "let view = null, route = null, moments = [];",
            "const docs = new Map(), lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const location = { hash: '#/queue' }, patched = {}, patch = (s, h) => { patched[s] = h; };",
            "const document = { title: '' }, $ = () => ({ classList: { toggle() {} }, hidden: false });",
            "const filteredQueue = () => [], queueHTML = () => '', renderDocs = () => {}, renderCcPages = () => {};",
            "const renderMap = () => {}, renderContext = () => {};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(fn(n) for n in ("safeHref", "link", "queueHref", "filters", "driveSwitcherHTML", "renderPage")),
            "const out = {};",
            "for (const [k, raw] of Object.entries(linked)) {",
            "  view = applyView(null, raw);",
            "  route = { page: 'queue', id: '', params: new URLSearchParams(`drive=${view.drive}`) };",
            "  const sw = driveSwitcherHTML();",
            "  renderPage();",
            "  out[k] = { sw, head: patched['#page-heading'], title: document.title };",
            "}",
            "console.log(JSON.stringify(out));",
        ]
    )
    got = json.loads(subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True).stdout)
    for key, did, expected in (
        ("done", d_done, "Daily spending limits per drive"),
        ("defect", d_defect, "Reliable design-doc reads"),
    ):
        summary = got[key]["sw"].split("<summary", 1)[1].split("</summary>", 1)[0]
        menu = got[key]["sw"].split('<div class="drive-menu">', 1)[1]
        assert expected in summary and did not in summary and did.capitalize() not in summary
        assert f'data-drive="{d_live}"' in menu and 'data-drive=""' in menu and did not in menu
        assert f">{expected}</h1>" in got[key]["head"] and got[key]["title"] == expected


async def _cdp_poll(devtools: picture.DevTools, session: str, expr: str, label: str, timeout: float = 8.0) -> Any:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if val := await devtools.evaluate(expr, session):
                return val
        except picture.PictureError:
            pass
        await asyncio.sleep(0.05)
    raise AssertionError(f"timeout:{label}")


async def _cdp_hit(
    devtools: picture.DevTools, session: str, finder: str, label: str, timeout: float = 8.0
) -> tuple[float, float]:
    expr = f"""(async () => {{
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const deepAt = (x, y) => {{
        let hit = document.elementFromPoint(x, y);
        while (hit?.shadowRoot) {{
          const inner = hit.shadowRoot.elementFromPoint(x, y);
          if (!inner || inner === hit) break;
          hit = inner;
        }}
        return hit;
      }};
      const el = ({finder});
      if (!el) return null;
      const r0 = el.getBoundingClientRect();
      if (r0.width <= 0 || r0.height <= 0) return null;
      const out = r0.top < 0 || r0.bottom > window.innerHeight || r0.left < 0 || r0.right > window.innerWidth;
      if (out || (!el.closest('.ds-header, .ds-pick-bar') && (r0.top < 72 || r0.bottom > window.innerHeight - 72))) {{
        el.scrollIntoView({{ block: 'center', inline: 'center' }});
        await raf2();
      }}
      const r = el.getBoundingClientRect();
      if (r.width <= 0 || r.height <= 0) return null;
      const x = r.left + r.width / 2, y = r.top + r.height / 2;
      const hit = deepAt(x, y);
      if (!hit || !el.contains(hit)) return null;
      return [x, y];
    }})()"""
    x, y = await _cdp_poll(devtools, session, expr, f"hit:{label}", timeout)
    return float(x), float(y)


async def _cdp_touch(devtools: picture.DevTools, session: str, x: float, y: float) -> None:
    for kind, points in (("touchStart", [{"x": x, "y": y}]), ("touchEnd", [])):
        await devtools.call("Input.dispatchTouchEvent", {"type": kind, "touchPoints": points}, session)


async def _cdp_click(devtools: picture.DevTools, session: str, x: float, y: float) -> None:
    for kind in ("mouseMoved", "mousePressed", "mouseReleased"):
        at = {"type": kind, "x": x, "y": y, "button": "left", "clickCount": 1}
        await devtools.call("Input.dispatchMouseEvent", at, session)


@pytest.mark.anyio
async def test_opt_in_drive_shell_preview_isolates_drives_guards_over_nine_and_reconciles_slack_race(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for path in ("/applet-preview.js", "/drive-shell.js", "/drive-shell.css"):
        assert web.served(path, "t")[0] == 200

    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)

    def make_drive(src: str, title: str, lane: str) -> str:
        daemon.submit("owner.said", src, {"text": title})
        aid = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", aid, {"question": "route", "lane": lane, "channel": None})
        daemon.submit("task", aid, {"brief": f"Hidden task {lane}", "needs": {"node": "work"}})
        return aid

    d1 = make_drive("web/d1", "Harbor sync", "lane-one")
    opts11 = [f"Choice {i}" for i in range(1, 12)]
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Pick archive move?",
                "blocks": [
                    {"kind": "text", "text": "Deciding difference between move modes."},
                    {"kind": "options", "recommended": "Choice 1", "options": [{"label": o} for o in opts11]},
                ],
            }
        },
    )
    dec11 = f"dec-{daemon.state.seq}"
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [
                    {
                        "kind": "options",
                        "recommended": "Keep single",
                        "options": [{"label": "Keep single"}, {"label": "Allow overlap"}],
                    },
                ],
            }
        },
    )
    dec_race = f"dec-{daemon.state.seq}"
    d2 = make_drive("web/d2", "Meridian billing", "lane-two")
    daemon.submit("decide", d2, {"doc": QUESTION | {"title": "Retry invoices?"}})
    dec2 = f"dec-{daemon.state.seq}"

    channel, release_d2 = web.Web(daemon), asyncio.Event()
    orig_stream = channel.stream

    async def delayed_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        if f"drive={d2}" in query and not release_d2.is_set():
            await release_d2.wait()
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(channel, "stream", delayed_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_default = """(async () => {
      await window.__ccuReady();
      document.documentElement.dataset.probe = JSON.stringify({
        shell: document.documentElement.dataset.shell ?? null,
        hasLegacyNav: Boolean(document.querySelector('#navigation a')),
        hasDriveShell: Boolean(document.querySelector('.ds-shell')),
      });
    })()"""

    async def drive_shell(devtools: picture.DevTools, url: str, size: tuple[int, int], *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        metrics = {"width": size[0], "height": size[1], "deviceScaleFactor": 1, "mobile": True}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        await devtools.call("Emulation.setTouchEmulationEnabled", {"enabled": True, "maxTouchPoints": 1}, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])

        async def tap(sel: str, label: str) -> None:
            x, y = await _cdp_hit(devtools, session, f"document.querySelector({json.dumps(sel)})", label)
            await _cdp_touch(devtools, session, x, y)

        raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"
        await devtools.evaluate(
            f"(async () => {{ await window.__ccuReady(); await {raf2};"
            " window.__trustedClicks = 0;"
            " window.addEventListener('click', (e) => { if (e.isTrusted) window.__trustedClicks += 1; }, true); })()",
            session,
        )
        initial = await devtools.evaluate(
            f"""(() => {{
              const bodyText = document.body.innerText;
              const swRect = document.querySelector('.ds-switcher .drive-trigger').getBoundingClientRect();
              return {{
                overflow: document.documentElement.scrollWidth > window.innerWidth,
                switcherVisible: swRect.width > 0 && swRect.height >= 44,
                navCount: document.querySelectorAll('.ds-nav-list a').length,
                leaks: ['Hidden task', 'holds up', {json.dumps(d1)}, {json.dumps(dec11)}, {json.dumps(dec_race)}].filter((s) => bodyText.includes(s)),
                kbds: [...document.querySelectorAll('.ds-card kbd')].map((k) => k.textContent.trim()),
              }};
            }})()""",
            session,
        )
        for digit in ("1", "0", "1", "1"):
            vk = ord(digit)
            for kind in ("keyDown", "keyUp"):
                key = {"type": kind, "key": digit, "code": f"Digit{digit}", "text": digit, "windowsVirtualKeyCode": vk}
                await devtools.call("Input.dispatchKeyEvent", key, session)
        await asyncio.sleep(0.05)
        after_digits = await devtools.evaluate(
            f'document.querySelector(\'[data-key="receipt-{dec11}"]\')?.textContent?.trim() ?? ""',
            session,
        )

        await tap(f'[data-toggle-all="{dec11}"]', "toggle-all")
        await tap(f'[data-inspect-opt="{dec11}"][data-opt-label="Choice 10"]', "inspect-10")
        await tap(f'[data-answer="{dec11}"][data-value="Choice 10"]', "pick-10")
        after_pick10 = await _cdp_poll(
            devtools,
            session,
            f'((t) => t.includes("Saved") ? t : "")(document.querySelector(\'[data-key="receipt-{dec11}"]\')?.textContent?.trim() ?? "")',
            "saved-10",
        )

        await tap(f'.ds-nav-list a[href*="{dec_race}"]', "nav-race")
        await tap(f'[data-inspect-opt="{dec_race}"][data-opt-label="Allow overlap"]', "inspect-overlap")
        rx, ry = await _cdp_hit(
            devtools,
            session,
            f'document.querySelector(\'[data-answer="{dec_race}"][data-value="Allow overlap"]\')',
            "pick-overlap",
        )
        daemon.submit("decision.answered", dec_race, {"answer": "Keep single", "source": "slack"})
        await _cdp_touch(devtools, session, rx, ry)
        after_race = await _cdp_poll(
            devtools,
            session,
            f"""(() => {{
              const receipt = document.querySelector('[data-key="receipt-{dec_race}"]')?.textContent?.trim() ?? '';
              if (!receipt.includes('Already answered')) return null;
              return {{
                receipt,
                recorded: [...document.querySelectorAll('.ds-opt-row.recorded .ds-opt-label')].map((e) => e.textContent.trim()),
              }};
            }})()""",
            "race-receipt",
        )

        await tap(".ds-switcher .drive-trigger", "open-switcher-d2")
        await devtools.evaluate(
            """(() => {
              window.__metricsBeforeD2 = window.__ccuShellMetrics.length;
              window.__duringSwitch = null;
              window.addEventListener('click', (e) => {
                if (!e.isTrusted) return;
                window.__duringSwitch = {
                  trigger: document.querySelector('.ds-switcher .drive-current')?.textContent?.trim(),
                  mainText: document.querySelector('#main')?.innerText?.trim(),
                  hasOldDecision: document.body.innerText.includes('Allow overlap'),
                  answerBtns: document.querySelectorAll('[data-answer]').length,
                };
              }, { once: true });
            })()""",
            session,
        )
        await tap(f'.ds-switcher[open] .drive-link[data-drive="{d2}"]', "switch-d2")
        during_switch = await _cdp_poll(devtools, session, "window.__duringSwitch", "during-switch")
        during_switch["metricsDelta"] = await devtools.evaluate(
            f"(async () => {{ await {raf2}; return window.__ccuShellMetrics.length - window.__metricsBeforeD2; }})()",
            session,
        )
        release_d2.set()
        after_d2 = await _cdp_poll(
            devtools,
            session,
            """(() => document.body.innerText.includes('Retry invoices?') ? ({
              trigger: document.querySelector('.ds-switcher .drive-current')?.textContent?.trim(),
              question: document.querySelector('.ds-question')?.textContent?.trim(),
            }) : null)()""",
            "after-d2",
        )

        await tap(".ds-switcher .drive-trigger", "open-switcher-d1")
        await devtools.evaluate(
            """(() => {
              window.__metricsBeforeBack = window.__ccuShellMetrics.length;
              window.__backSync = null;
              window.addEventListener('click', (e) => {
                if (!e.isTrusted) return;
                window.__backSync = {
                  trigger: document.querySelector('.ds-switcher .drive-current')?.textContent?.trim(),
                  hasOldDecision: document.body.innerText.includes('Retry invoices?'),
                };
              }, { once: true });
            })()""",
            session,
        )
        await tap(f'.ds-switcher[open] .drive-link[data-drive="{d1}"]', "switch-d1")
        await _cdp_poll(devtools, session, "window.__backSync", "back-sync")
        back_cached = await devtools.evaluate(
            f"""(async () => {{
              await {raf2};
              return {{
                trigger: document.querySelector('.ds-switcher .drive-current')?.textContent?.trim(),
                sync: window.__backSync,
                metricsDelta: window.__ccuShellMetrics.length - window.__metricsBeforeBack,
                lastMetric: window.__ccuShellMetrics.at(-1),
              }};
            }})()""",
            session,
        )
        trusted_clicks = await devtools.evaluate("window.__trustedClicks", session)
        return json.dumps(
            {
                "initial": initial,
                "afterDigits": after_digits,
                "afterPick10": after_pick10,
                "afterRace": after_race,
                "duringSwitch": during_switch,
                "afterD2": after_d2,
                "backCached": back_cached,
                "trustedClicks": trusted_clicks,
            }
        ), b""

    try:
        dom_def, _ = await picture.capture(
            f"{base}#/queue?drive={d1}", tmp_path / "def", size=(390, 844), wait=wait_default
        )
        monkeypatch.setattr(picture, "drive", drive_shell)
        probe_sh, _ = await picture.capture(f"{base}?shell=drive#/queue?drive={d1}", tmp_path / "sh", size=(390, 844))
    finally:
        release_d2.set()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    def_got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom_def)[1]))
    assert def_got == {"shell": None, "hasLegacyNav": True, "hasDriveShell": False}

    got = json.loads(probe_sh)
    assert got["trustedClicks"] == 10
    assert got["initial"] == {
        "overflow": False,
        "switcherVisible": True,
        "navCount": 2,
        "leaks": [],
        "kbds": [],
    }
    assert got["afterDigits"] == ""
    assert "✓ Saved · Choice 10" in got["afterPick10"]
    assert daemon.state[dec11].answer == "Choice 10"
    assert "Already answered: “Keep single”" in got["afterRace"]["receipt"]
    assert "✓ Saved" not in got["afterRace"]["receipt"]
    assert got["afterRace"]["recorded"] == ["Keep single"]
    assert daemon.state[dec_race].answer == "Keep single"
    assert got["duringSwitch"]["trigger"] == "Meridian billing"
    assert "Opening Meridian billing…" in got["duringSwitch"]["mainText"]
    assert got["duringSwitch"]["hasOldDecision"] is False and got["duringSwitch"]["answerBtns"] == 0
    assert got["duringSwitch"]["metricsDelta"] == 1
    assert got["afterD2"] == {"trigger": "Meridian billing", "question": "Retry invoices?"}
    assert got["backCached"]["sync"] == {"trigger": "Harbor sync", "hasOldDecision": False}
    assert got["backCached"]["metricsDelta"] == 1
    assert got["backCached"]["trigger"] == "Harbor sync" and got["backCached"]["lastMetric"]["cached"] is True
    assert daemon.state[dec2].open is True


@pytest.mark.anyio
async def test_drive_shell_ignores_fixture_query_knobs_and_omits_packaged_fixture(tmp_path: Path) -> None:
    assert not (web.SITE / "drive-shell-fixture.json").exists()
    assert web.served("/drive-shell-fixture.json", "t")[0] == 404

    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = 1_700_000_150.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/live", {"text": "Live archive rollout"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-live", "channel": None})
    daemon.submit("task", d1, {"brief": "Replay benchmark", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [
                    {
                        "kind": "options",
                        "recommended": "Keep single",
                        "options": [{"label": "Keep single"}, {"label": "Allow overlap"}],
                    },
                ],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec1,
        {
            "page": f"page-{dec1}",
            "title": "Allow overlap?",
            "blocks": [{"kind": "text", "text": "Live cc-ui evidence paragraph."}],
        },
    )

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const dec1 = {json.dumps(dec1)};
      const waitFor = (pred, label) => new Promise((r, rej) => {{
        const end = performance.now() + 4000;
        const tick = () => (
          pred() ? r() : performance.now() > end ? rej(new Error(`timeout:${{label}}`)) : requestAnimationFrame(tick)
        );
        tick();
      }});
      await window.__ccuReady();
      const trigger = () => document.querySelector('.ds-switcher .drive-current')?.textContent?.trim() ?? '';
      await waitFor(() => trigger() === 'Live archive rollout', 'trigger');
      await waitFor(() => Boolean(document.querySelector('.ds-detail-fold > summary')), 'detail-fold');
      document.querySelector('.ds-detail-fold > summary').click();
      const ccText = () => document.querySelector('#ds-cc-page')?.shadowRoot?.textContent?.trim() ?? '';
      await waitFor(() => ccText().includes('Live cc-ui evidence paragraph.'), 'cc-page');
      document.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      const rec = () => document.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '';
      await waitFor(() => rec().includes('Saved'), 'saved');
      document.documentElement.dataset.probe = JSON.stringify({{
        trigger: trigger(), ccPageText: ccText(), receipt: rec(),
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive&fixture=preview&slackRace=all&delay=5000#/queue/{dec1}?drive={d1}",
            tmp_path / "no-fixture",
            size=(1280, 720),
            wait=wait_js,
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["trigger"] == "Live archive rollout"
    assert "Live cc-ui evidence paragraph." in got["ccPageText"]
    assert "✓ Saved · Keep single" in got["receipt"]
    assert daemon.state[dec1].answer == "Keep single"


def test_applet_preview_sandbox_practice_isolation_and_eleven_option_guard() -> None:
    shell_js = (web.SITE / "drive-shell.js").read_text()
    preview_uri = (web.SITE / "applet-preview.js").resolve().as_uri()

    def fn(name: str) -> str:
        prefix = f"function {name}("
        return f"{prefix}{shell_js.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    opts3 = ["Sliding TTL with LRU", "Fixed TTL window", "Adaptive frequency cap"]
    opts11 = [
        "3 days hot",
        "7 days hot",
        "14 days hot",
        "21 days hot",
        "30 days hot",
        "45 days warm",
        "60 days warm",
        "90 days warm",
        "120 days cold",
        "180 days cold archive",
        "365 days cold archive",
    ]
    dec42 = {
        "id": "dec-42",
        "open": True,
        "title": "Choose session cache eviction policy",
        "options": opts3,
        "doc": {
            "title": "Choose session cache eviction policy",
            "blocks": [
                {
                    "kind": "options",
                    "recommended": opts3[0],
                    "reason": "Keeps active sessions hot under bursts.",
                    "options": [{"label": o, "detail": f"Detail for {o}", "cost": f"Cost of {o}"} for o in opts3],
                }
            ],
        },
    }
    dec43 = {
        "id": "dec-43",
        "open": True,
        "title": "Pick default log retention schedule",
        "options": opts11,
        "doc": {
            "title": "Pick default log retention schedule",
            "blocks": [{"kind": "options", "recommended": "90 days warm", "options": [{"label": o} for o in opts11]}],
        },
    }
    key_fn = shell_js.rsplit("document.addEventListener('keydown', ", 1)[1].split("\n});\n", 1)[0] + "\n}"
    hash42 = "#/queue/dec-42?drive=ask-1&applet=./cache-policy-applet.html"
    script = "\n".join(
        [
            f"import * as appletPreview from {json.dumps(preview_uri)};",
            f"const dec42 = {json.dumps(dec42)}, dec43 = {json.dumps(dec43)};",
            "let view = {",
            "  drive: 'ask-1', changes: {}, pages: {}, asks: {},",
            "  queue: [",
            "    { id: 'dec-42', kind: 'decision', options: dec42.options, title: dec42.title },",
            "    { id: 'dec-43', kind: 'decision', options: dec43.options, title: dec43.title },",
            "  ],",
            "  decisions: { 'dec-42': dec42, 'dec-43': dec43 },",
            "};",
            "let route = {",
            "  page: 'queue', id: 'dec-42',",
            "  params: new URLSearchParams('drive=ask-1&applet=./cache-policy-applet.html'),",
            "};",
            "let streamDrive = 'ask-1', switching = null;",
            f"globalThis.location = {{ href: 'http://127.0.0.1:8765/?shell=drive{hash42}',",
            f"  origin: 'http://127.0.0.1:8765', hash: {json.dumps(hash42)} }};",
            "const previewStore = appletPreview.createPreviewStore(), acts = [];",
            "const Element = Object, $ = () => null, decisionOf = (id) => view.decisions[id] ?? null;",
            "const pageOf = () => null, visibleQueueItems = () => view.queue, canUndo = () => true;",
            "const activeDecisionContext = () => ({ item: view.queue.find((q) => q.id === route.id) ?? view.queue[0] });",
            "const submitUndo = (id) => acts.push({ undo: id }), render = () => {};",
            "const stepDecision = () => {}, moveFocusedOption = () => {}, openSwitcher = () => {};",
            "const switchDrive = () => {}, connectStream = () => {}, routeAbout = () => '';",
            *(fn(n) for n in ("withDrive", "previewParamsFor", "decisionHref", "activeAppletPreview")),
            "const renderPreview = (item, preview) => appletPreview.renderAppletPreview({",
            "  item, decision: decisionOf(item.id), preview, store: previewStore, route,",
            "  allowDigitHints: false, fallbackHtml: '<card/>', driveKey: view.drive,",
            "});",
            "const urls = {",
            "  https: appletPreview.parseAppletUrl('https://private.example/applets/cache/'),",
            "  sameOrigin: appletPreview.parseAppletUrl('./cache-policy-applet.html'),",
            "  js: appletPreview.parseAppletUrl('javascript:alert(1)'),",
            "  data: appletPreview.parseAppletUrl('data:text/html,<script>1</script>'),",
            "  httpRemote: appletPreview.parseAppletUrl('http://example.com/applet.html'),",
            "  creds: appletPreview.parseAppletUrl('https://user:pass@private.example/a'),",
            "};",
            "const liveHtml = renderPreview(view.queue[0], urls.sameOrigin);",
            "const refusedHtml = renderPreview(view.queue[0], urls.js);",
            "appletPreview.setPracticeMode(previewStore, 'dec-42', true);",
            "appletPreview.recordPracticePick(previewStore, 'dec-42', 'Fixed TTL window', 'host');",
            "const practiceHtml = renderPreview(view.queue[0], urls.sameOrigin);",
            "const practicePick = previewStore.practicePicks.get('dec-42');",
            f"({key_fn})({{ key: 'u', target: {{ closest: () => null, matches: () => false }}, preventDefault() {{}} }});",
            "const practiceClearedByU = !previewStore.practicePicks.has('dec-42');",
            "const actsAfterPracticeU = [...acts];",
            "route = {",
            "  page: 'queue', id: 'dec-42',",
            "  params: new URLSearchParams('drive=ask-1&applet=./cache-policy-applet.html&practice=1'),",
            "};",
            "const switchedHref = decisionHref('dec-43');",
            "const otherDriveHref = withDrive('#/queue', 'ask-2');",
            "route = {",
            "  page: 'queue', id: 'dec-43',",
            "  params: new URLSearchParams('drive=ask-1&applet=./retention-applet.html'),",
            "};",
            "const elevenHtml = renderPreview(view.queue[1], appletPreview.parseAppletUrl('./retention-applet.html'));",
            "for (const k of ['1', '0', '1', '1']) {",
            f"  ({key_fn})({{ key: k, target: {{ closest: () => null, matches: () => false }}, preventDefault() {{}} }});",
            "}",
            "const actsAfterElevenDigits = [...acts];",
            "console.log(JSON.stringify({",
            "  urls, liveHtml, refusedHtml, practiceHtml, practicePick, practiceClearedByU,",
            "  actsAfterPracticeU, switchedHref, otherDriveHref, elevenHtml, actsAfterElevenDigits,",
            "}));",
        ]
    )
    got = json.loads(subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True).stdout)
    assert got["urls"]["https"]["sandbox"] == "allow-scripts allow-same-origin allow-forms"
    assert got["urls"]["https"]["sameOrigin"] is False
    assert got["urls"]["sameOrigin"]["sandbox"] == "allow-scripts"
    assert got["urls"]["sameOrigin"]["sameOrigin"] is True
    for bad in ("js", "data", "httpRemote", "creds"):
        assert "error" in got["urls"][bad] and "url" not in got["urls"][bad]
    assert 'sandbox="allow-scripts"' in got["liveHtml"] and 'referrerpolicy="no-referrer"' in got["liveHtml"]
    assert "Recommended — Keeps active sessions hot under bursts." in got["liveHtml"]
    assert "Detail for Sliding TTL with LRU" in got["liveHtml"] and "Detail for Fixed TTL window" in got["liveHtml"]
    assert "applet-refused" in got["refusedHtml"] and "<iframe" not in got["refusedHtml"]
    assert got["practicePick"] == {"label": "Fixed TTL window", "source": "host"}
    assert got["practiceClearedByU"] is True and got["actsAfterPracticeU"] == []
    assert "Practice pick · Fixed TTL window" in got["practiceHtml"] and "never sent to ccu" in got["practiceHtml"]
    assert "data-answer=" not in got["practiceHtml"] and "data-practice-pick=" in got["practiceHtml"]
    assert "applet=" not in got["switchedHref"] and "practice=" not in got["switchedHref"]
    assert "applet=" not in got["otherDriveHref"] and "practice=" not in got["otherDriveHref"]
    assert got["actsAfterElevenDigits"] == []
    assert "<kbd>" not in got["elevenHtml"]
    assert "Choose from all 11 options" in got["elevenHtml"]
    assert 'data-value="180 days cold archive"' in got["elevenHtml"]
    assert 'data-value="365 days cold archive"' in got["elevenHtml"]


@pytest.mark.anyio
async def test_applet_preview_slack_race_shows_pending_confirmation_never_saved_for_losing_choice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = 1_700_000_100.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/1", {"text": "Backup timing rollout"})
    drive = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", drive, {"question": "route", "lane": MAIN, "channel": None})
    daemon.submit("task", drive, {"brief": "Work item", "needs": {"node": "work"}})
    backup_doc = {
        "title": "Select nightly backup window",
        "blocks": [
            {
                "kind": "options",
                "recommended": "02:00 UTC maintenance window",
                "options": [
                    {"label": "02:00 UTC maintenance window"},
                    {"label": "04:00 UTC rolling snapshot"},
                    {"label": "Continuous incremental"},
                ],
            }
        ],
    }
    daemon.submit("decide", drive, {"doc": backup_doc})
    dec_id = f"dec-{daemon.state.seq}"

    channel, orig_served = web.Web(daemon), web.served
    hold_item, item_started, release_item = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class ReplayReader:
        def __init__(self, prefix: bytes, inner: asyncio.StreamReader) -> None:
            self.buf, self.inner = prefix, inner

        async def readuntil(self, sep: bytes = b"\n") -> bytes:
            if self.buf:
                out, self.buf = self.buf, b""
                return out
            return await self.inner.readuntil(sep)

        def __getattr__(self, name: str) -> Any:
            return getattr(self.inner, name)

    async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except (ConnectionError, asyncio.IncompleteReadError):
            writer.close()
            return
        first = head.split(b"\r\n", 1)[0].decode("latin-1")
        if first.startswith(f"GET /api/item/{dec_id} ") and hold_item.is_set() and not release_item.is_set():
            item_started.set()
            await release_item.wait()
        await channel.handle(ReplayReader(head, reader), writer, True)

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/test/backup-window-applet.html":
            return 200, picture.response(200, b"<!doctype html><html><body>Backup applet</body></html>", "text/html")
        if path == "/test/slack-wins":
            hold_item.set()
            daemon.submit("decision.answered", dec_id, {"answer": "04:00 UTC rolling snapshot", "source": "slack"})
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/item-started":
            return 200, picture.response(200, b"1" if item_started.is_set() else b"0", "text/plain")
        if path == "/test/release-item":
            release_item.set()
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(handle_conn, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait = f"""(async () => {{
      const decId = {json.dumps(dec_id)};
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label, ms = 6000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      await window.__ccuReady();
      await waitFor(() => Boolean(document.querySelector('iframe.applet-frame')), 'applet');
      await fetch('/test/slack-wins');
      document.querySelector(`[data-answer="${{decId}}"][data-value="02:00 UTC maintenance window"]`).click();
      await waitFor(async () => (await (await fetch('/test/item-started')).text()) === '1', 'item-started');
      await raf2();
      const pending = {{
        receipt: document.querySelector(`[data-key="receipt-${{decId}}"]`)?.textContent?.trim() ?? '',
        chosen: document.querySelectorAll('.preview-choice.chosen').length,
      }};
      await fetch('/test/release-item');
      await waitFor(() => (document.querySelector(`[data-key="receipt-${{decId}}"]`)?.textContent ?? '').includes('Already answered'), 'settled');
      await raf2();
      const settled = {{
        receipt: document.querySelector(`[data-key="receipt-${{decId}}"]`)?.textContent?.trim() ?? '',
        superseded: document.querySelector('.superseded-note')?.textContent?.trim() ?? '',
        chosen: [...document.querySelectorAll('.preview-choice.chosen .choice-label')].map((e) => e.textContent.trim()),
      }};
      document.documentElement.dataset.probe = JSON.stringify({{ pending, settled }});
    }})()"""
    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_id}?drive={drive}&applet=/test/backup-window-applet.html",
            tmp_path / "applet_race",
            size=(390, 844),
            wait=wait,
        )
    finally:
        release_item.set()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    pending, settled = got["pending"], got["settled"]
    assert "Confirming" in pending["receipt"] and "Saved" not in pending["receipt"] and pending["chosen"] == 0
    assert "Already answered: “04:00 UTC rolling snapshot”" in settled["receipt"] and "Saved" not in settled["receipt"]
    assert "04:00 UTC rolling snapshot" in settled["superseded"]
    assert settled["chosen"] == ["04:00 UTC rolling snapshot"]
    assert daemon.state[dec_id].answer == "04:00 UTC rolling snapshot"


@pytest.mark.anyio
async def test_joined_drive_shell_applet_preview_and_active_only_reconnect_cost(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    repo = Path(__file__).resolve().parent.parent
    types = picture.TYPES | {".json": "application/json"}

    async def static_file(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            parts = line.decode("ascii", "replace").split()
            while (hdr := await reader.readline()) not in (b"\r\n", b"\n", b""):
                pass
            raw_path = (parts[1] if len(parts) > 1 else "/").split("?", 1)[0].lstrip("/")
            file = (repo / raw_path).resolve()
            if file.is_relative_to(repo) and file.is_file():
                writer.write(
                    picture.response(200, file.read_bytes(), types.get(file.suffix, "application/octet-stream"))
                )
            else:
                writer.write(picture.response(404, b""))
            await writer.drain()
        finally:
            writer.close()

    server = await asyncio.start_server(static_file, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    url = (
        f"{base}/tests/fixtures/applet-preview/index.html"
        "?shell=drive&clearCache=1&delay=80&switchDelay=160"
        "#/queue/dec-42?drive=ask-1&applet=./cache-policy-applet.html"
    )
    wait = """(async () => {
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred) => new Promise((r, rej) => {
        const end = performance.now() + 4000;
        const tick = () => (pred() ? r() : performance.now() > end ? rej(new Error('timeout')) : requestAnimationFrame(tick));
        tick();
      });
      await window.__ccuReady();
      await waitFor(() => Boolean(document.querySelector('iframe.applet-frame')));
      await raf2();
      const frame0 = document.querySelector('iframe.applet-frame');
      const initial = {
        shell: document.documentElement.dataset.shell,
        overflow: document.documentElement.scrollWidth > window.innerWidth,
        src: frame0.getAttribute('src'),
        sandbox: frame0.getAttribute('sandbox'),
        header: document.querySelector('.ds-state')?.textContent?.trim(),
        navCount: document.querySelectorAll('.ds-nav-list a').length,
        recReason: document.querySelector('.preview-choice.recommended .recommendation')?.textContent?.trim() ?? '',
        optDetails: [...document.querySelectorAll('.preview-choice .choice-detail')].map((e) => e.textContent.trim()),
      };
      // Practice mode toggle + pick must NOT submit and must preserve iframe node
      document.querySelector('[data-preview-mode="practice"]').click();
      await raf2();
      document.querySelector('[data-practice-pick="dec-42"][data-value="Fixed TTL window"]').click();
      await raf2();
      const afterPractice = {
        writes: window.__fixtureWrites.length,
        banner: document.querySelector('.practice-banner')?.textContent?.trim() ?? '',
        sameFrame: document.querySelector('iframe.applet-frame') === frame0,
      };
      // Real dashboard answer on dec-42 works
      document.querySelector('[data-preview-mode="real"]').click();
      await raf2();
      document.querySelector('[data-answer="dec-42"][data-value="Sliding TTL with LRU"]').click();
      await waitFor(() => (document.querySelector('[data-key="receipt-dec-42"]')?.textContent ?? '').includes('Saved'));
      const afterAnswer = {
        writes: window.__fixtureWrites.length,
        receipt: document.querySelector('[data-key="receipt-dec-42"]')?.textContent?.trim() ?? '',
      };
      // Waiting row dec-43 (11 options) opens retention-applet.html, guards 10/11 digits, commits late option
      document.querySelector('.ds-nav-list a[href*="dec-43"]').click();
      await waitFor(() => (document.querySelector('iframe.applet-frame')?.getAttribute('src') ?? '').includes('retention-applet.html'));
      await raf2();
      const writesBeforeDigits = window.__fixtureWrites.length;
      for (const k of ['1', '0', '1', '1']) {
        document.body.dispatchEvent(new KeyboardEvent('keydown', { key: k, bubbles: true, cancelable: true }));
      }
      await new Promise((r) => setTimeout(r, 40));
      const dec43Kbds = document.querySelectorAll('.applet-answer-card kbd').length;
      const writesAfterDigits = window.__fixtureWrites.length;
      document.querySelector('.preview-drawer-toggle').click();
      await raf2();
      document.querySelector('[data-answer="dec-43"][data-value="180 days cold archive"]').click();
      await waitFor(() => (document.querySelector('[data-key="receipt-dec-43"]')?.textContent ?? '').includes('Saved'));
      const afterDec43 = {
        kbds: dec43Kbds,
        digitWrites: writesAfterDigits - writesBeforeDigits,
        receipt: document.querySelector('[data-key="receipt-dec-43"]')?.textContent?.trim() ?? '',
      };
      // Waiting row dec-44 opens backup-window-applet.html and reconciles Slack race without showing Saved
      document.querySelector('.ds-nav-list a[href*="dec-44"]').click();
      await waitFor(() => (document.querySelector('iframe.applet-frame')?.getAttribute('src') ?? '').includes('backup-window-applet.html'));
      await raf2();
      document.querySelector('[data-answer="dec-44"][data-value="02:00 UTC maintenance window"]').click();
      await waitFor(() => (document.querySelector('[data-key="receipt-dec-44"]')?.textContent ?? '').includes('Confirming'));
      const racePending = document.querySelector('[data-key="receipt-dec-44"]')?.textContent?.trim() ?? '';
      await waitFor(() => (document.querySelector('[data-key="receipt-dec-44"]')?.textContent ?? '').includes('Already answered'));
      const raceSettled = {
        receipt: document.querySelector('[data-key="receipt-dec-44"]')?.textContent?.trim() ?? '',
        superseded: document.querySelector('.superseded-note')?.textContent?.trim() ?? '',
      };
      // Criterion c1: finish last running item, then reconnect with active-only runs ([]) and full drive cost
      const finished = await window.__fixtureControl.finishLastRun('ask-1', 19.5);
      await raf2();
      const headerAfterFinish = document.querySelector('.ds-state')?.textContent?.trim() ?? '';
      const reconnected = await window.__fixtureControl.reconnectActiveOnly('ask-1');
      await raf2();
      const headerAfterReconnect = document.querySelector('.ds-state')?.textContent?.trim() ?? '';
      // Switching drives removes prior applet immediately in the click task (before hashchange)
      document.querySelector('.ds-switcher .drive-trigger').click();
      await raf2();
      document.querySelector('.drive-link[data-drive="ask-2"]').click();
      const duringSwitch = {
        frames: document.querySelectorAll('iframe.applet-frame').length,
        mainText: document.querySelector('#main')?.innerText?.trim() ?? '',
      };
      await raf2();
      await waitFor(() => document.body.innerText.includes('Meridian billing retry'));
      await raf2();
      const afterSwitch = {
        frames: document.querySelectorAll('iframe.applet-frame').length,
        trigger: document.querySelector('.ds-switcher .drive-current')?.textContent?.trim() ?? '',
        hash: location.hash,
      };
      document.documentElement.dataset.probe = JSON.stringify({
        initial, afterPractice, afterAnswer, afterDec43, racePending, raceSettled,
        finished, headerAfterFinish, reconnected, headerAfterReconnect, duringSwitch, afterSwitch,
      });
    })()"""

    try:
        dom, _ = await picture.capture(url, tmp_path / "joined", size=(390, 844), wait=wait)
    finally:
        server.close()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["initial"]["shell"] == "drive" and got["initial"]["overflow"] is False
    assert got["initial"]["src"].endswith("/cache-policy-applet.html")
    assert got["initial"]["sandbox"] == "allow-scripts"
    assert "Keeps active sessions hot" in got["initial"]["recReason"]
    assert len(got["initial"]["optDetails"]) == 3 and "Refreshes expiry on read" in got["initial"]["optDetails"][0]
    assert "1 running" in got["initial"]["header"] and "$42.75 today" in got["initial"]["header"]
    assert got["afterPractice"]["writes"] == 0 and got["afterPractice"]["sameFrame"] is True
    assert "Fixed TTL window" in got["afterPractice"]["banner"]
    assert got["afterAnswer"]["writes"] == 1 and "✓ Saved · Sliding TTL with LRU" in got["afterAnswer"]["receipt"]
    assert got["afterDec43"]["kbds"] == 0 and got["afterDec43"]["digitWrites"] == 0
    assert "✓ Saved · 180 days cold archive" in got["afterDec43"]["receipt"]
    assert "Confirming" in got["racePending"] and "Saved" not in got["racePending"]
    assert "Already answered: “04:00 UTC rolling snapshot”" in got["raceSettled"]["receipt"]
    assert "Saved" not in got["raceSettled"]["receipt"]
    assert "04:00 UTC rolling snapshot" in got["raceSettled"]["superseded"]
    assert got["finished"]["running"] == 0 and got["finished"]["dollars"] == 48.0
    assert "0 running" in got["headerAfterFinish"] and "$48.00 today" in got["headerAfterFinish"]
    assert got["reconnected"] == {"running": 0, "dollars": 48.0, "loadedRuns": 0}
    assert "0 running" in got["headerAfterReconnect"] and "$48.00 today" in got["headerAfterReconnect"]
    assert got["duringSwitch"]["frames"] == 0 and "Opening Meridian billing…" in got["duringSwitch"]["mainText"]
    assert got["afterSwitch"]["frames"] == 0 and got["afterSwitch"]["trigger"] == "Meridian billing"
    assert "applet=" not in got["afterSwitch"]["hash"]


@pytest.mark.anyio
async def test_drive_shell_keeps_focused_decision_when_slack_answers_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_100.0)
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Work item", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Store offline write batches?",
                "blocks": [
                    {
                        "kind": "options",
                        "recommended": "Local journal file",
                        "options": [{"label": "Local journal file"}, {"label": "Staging table"}],
                    }
                ],
            }
        },
    )
    dec_first = f"dec-{daemon.state.seq}"
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [
                    {
                        "kind": "options",
                        "recommended": "Keep single",
                        "options": [{"label": "Keep single"}, {"label": "Allow overlap"}],
                    }
                ],
            }
        },
    )
    dec_focused = f"dec-{daemon.state.seq}"

    channel, orig_served = web.Web(daemon), web.served

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/test/slack-first":
            daemon.submit("decision.answered", dec_focused, {"answer": "Keep single", "source": "slack"})
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait = f"""(async () => {{
      const decFirst = {json.dumps(dec_first)}, decFocused = {json.dumps(dec_focused)};
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred) => new Promise((r, rej) => {{
        const end = performance.now() + 4000;
        const tick = () => (
          pred() ? r() : performance.now() > end ? rej(new Error('timeout')) : requestAnimationFrame(tick)
        );
        tick();
      }});
      await window.__ccuReady();
      await waitFor(() => Boolean(document.querySelector(`[data-inspect-opt="${{decFocused}}"]`)));
      document.querySelector(`[data-inspect-opt="${{decFocused}}"][data-opt-label="Allow overlap"]`).click();
      await raf2();
      await fetch('/test/slack-first');
      await waitFor(() => document.querySelector('.ds-state')?.textContent?.includes('1 waiting on you'));
      await raf2();
      const afterSlack = {{
        card: document.querySelector('.ds-card')?.dataset.key ?? null,
        question: document.querySelector('.ds-question')?.textContent?.trim() ?? '',
        receipt: document.querySelector(`[data-key="receipt-${{decFocused}}"]`)?.textContent?.trim() ?? '',
        recorded: [...document.querySelectorAll('.ds-opt-row.recorded .ds-opt-label')].map((e) => e.textContent.trim()),
        answerBtns: document.querySelectorAll('[data-answer]').length,
      }};
      document.querySelector('.ds-pick-btn')?.click();
      await waitFor(() => document.querySelector('.ds-card')?.dataset.key === `card-${{decFirst}}`);
      await new Promise((r) => setTimeout(r, 80));
      document.documentElement.dataset.probe = JSON.stringify({{ afterSlack }});
    }})()"""

    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive#/queue/{dec_focused}?drive={d1}", tmp_path / "slack_first", size=(390, 844), wait=wait
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))["afterSlack"]
    assert got["card"] == f"card-{dec_focused}"
    assert got["question"] == "Allow overlap?"
    assert "Recorded · Keep single" in got["receipt"] and "Saved" not in got["receipt"]
    assert got["recorded"] == ["Keep single"]
    assert got["answerBtns"] == 0
    assert daemon.state[dec_focused].answer == "Keep single"
    assert daemon.state[dec_first].open is True and daemon.state[dec_first].answer is None


@pytest.mark.anyio
@pytest.mark.parametrize("width", [390, 1280])
@pytest.mark.parametrize("mode", ["queue", "lane", "last"])
async def test_classic_queue_keeps_withdrawn_focused_decision_against_key_and_tap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str, width: int
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = [1_700_000_100.0]
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Work item", "needs": {"node": "work"}})

    def decide(title: str) -> str:
        now[0] += 1.0
        daemon.submit("decide", d1, {"doc": QUESTION | {"title": title}})
        return f"dec-{daemon.state.seq}"

    first, second = decide("Compact cold index?"), decide("Rotate backup digest?")
    a, b = (second, first) if mode == "last" else (first, second)
    start = {"queue": "#/queue", "lane": "#/lane/lane-one", "last": f"#/queue/{a}"}[mode] + f"?drive={d1}"

    channel, writes = web.Web(daemon), []
    orig_act = channel.act

    async def wrapped_act(body: Mapping[str, Any], allowed: bool) -> tuple[int, bytes]:
        writes.append(body["action"])
        return await orig_act(body, allowed)

    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "act", wrapped_act)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    card = "document.querySelector('.queue-layout [data-key^=\"card-\"]')?.dataset.key ?? null"
    look = f"""(() => {{
      const el = document.querySelector('.queue-layout [data-key^="card-"]');
      return {{
        card: el?.dataset.key ?? null,
        position: el?.querySelector('.card-position')?.textContent.replace(/\\s+/g, '') ?? null,
        closed: Boolean(el?.querySelector('.answered')),
        waiting: Boolean(el?.querySelector('.card-reason:not([hidden])')),
        rail: (document.querySelector('[data-key="rail-{a}"] .row-why')?.textContent ?? '').startsWith('Closed'),
      }};
    }})()"""
    mobile, held = width < 600, "2/2" if mode == "last" else "1/2"

    def withdraw(dec: str) -> None:
        daemon.submit(
            "say", d1, {"doc": {"title": "Not needed", "blocks": [{"kind": "text", "text": "x"}]}, "withdraws": dec}
        )

    async def drive(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.bringToFront", {}, session)
        metrics = {"width": width, "height": 844, "deviceScaleFactor": 1, "mobile": mobile}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        await devtools.call("Emulation.setTouchEmulationEnabled", {"enabled": mobile}, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])
        await devtools.evaluate("window.__ccuReady()", session)

        async def press(key: str, code: str, vk: int) -> None:
            for kind in ("keyDown", "keyUp"):
                at = {"type": kind, "key": key, "code": code, "text": key, "windowsVirtualKeyCode": vk}
                await devtools.call("Input.dispatchKeyEvent", at, session)
            await asyncio.sleep(0.2)

        x, y = await _cdp_hit(
            devtools, session, f'document.querySelector(\'[data-answer="{a}"][data-value="Yes"]\')', "a"
        )
        steps, c = [], ""
        for dec, position, label in ((a, held, "a"), (b, "1/1", "empty"), (None, held, "c")):
            if dec:
                withdraw(dec)
            else:
                c = decide("Purge stale mirrors?")
            channel.flush()
            shown = f"(() => {{ const v = {look}; return v.card === 'card-{a}' && v.closed && v.position === '{position}'; }})()"
            await _cdp_poll(devtools, session, shown, label)
            await press("1", "Digit1", 49)
            await (_cdp_touch if mobile else _cdp_click)(devtools, session, x, y)
            await asyncio.sleep(0.2)
            steps.append(await devtools.evaluate(look, session) | {"writes": list(writes)})
        await press(*(("k", "KeyK", 75) if mode == "last" else ("j", "KeyJ", 74)))
        await _cdp_poll(devtools, session, f"{card} === 'card-{c}'", "next")
        await press("1", "Digit1", 49)
        end = time.monotonic() + 8.0
        while daemon.state[c].answer is None and time.monotonic() < end:
            await asyncio.sleep(0.05)
        return json.dumps({"steps": steps, "c": c}), b""

    try:
        monkeypatch.setattr(picture, "drive", drive)
        probe, _ = await picture.capture(f"{base}{start}", tmp_path / "withdrawn", size=(width, 844))
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got, shown = json.loads(probe), {"card": f"card-{a}", "closed": True, "waiting": False, "writes": []}
    assert got["steps"] == [
        shown | {"position": held, "rail": True},
        shown | {"position": "1/1", "rail": False},
        shown | {"position": held, "rail": True},
    ]
    assert writes == [f"key:{got['c']}"]
    assert [daemon.state[d].answer for d in (a, b, got["c"])] == [None, None, "Yes"]


@pytest.mark.anyio
async def test_classic_ignores_applet_param_and_delayed_answered_get_after_streamed_undo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_200.0)
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Work item", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep single"}, {"label": "Allow overlap"}]}],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"
    daemon.submit("owner.said", "web/d2", {"text": "Meridian billing"})
    d2 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d2, {"question": "route", "lane": "lane-two", "channel": None})
    daemon.submit("task", d2, {"brief": "Billing item", "needs": {"node": "work"}})

    channel, orig_served = web.Web(daemon), web.served
    hold_fetch, fetch_started, release_fetch = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class ReplayReader:
        def __init__(self, prefix: bytes, inner: asyncio.StreamReader) -> None:
            self.buf, self.inner = prefix, inner

        async def readuntil(self, sep: bytes = b"\n") -> bytes:
            if self.buf:
                out, self.buf = self.buf, b""
                return out
            return await self.inner.readuntil(sep)

        def __getattr__(self, name: str) -> Any:
            return getattr(self.inner, name)

    async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except (ConnectionError, asyncio.IncompleteReadError):
            writer.close()
            return
        first = head.split(b"\r\n", 1)[0].decode("latin-1")
        if first.startswith(f"GET /api/item/{dec1} ") and hold_fetch.is_set() and not release_fetch.is_set():
            stale = json.dumps(web.item_row(daemon.state, dec1, daemon.now(), daemon.log), default=sorted).encode()
            fetch_started.set()
            await release_fetch.wait()
            writer.write(picture.response(200, stale))
            await writer.drain()
            writer.close()
            return
        await channel.handle(ReplayReader(head, reader), writer, True)

    probe_html = (
        f'<!doctype html><html><body style="margin:0">'
        f'<iframe id="app" src="/#/queue/{dec1}?drive={d1}&applet=/test/applet.html" '
        f'style="width:1280px;height:720px;border:0"></iframe></body></html>'
    ).encode()

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/applet.html":
            return 200, picture.response(200, b"<!doctype html><html><body>applet</body></html>", "text/html")
        if path == "/test/arm":
            hold_fetch.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/started":
            return 200, picture.response(200, b"1" if fetch_started.is_set() else b"0", "text/plain")
        if path == "/test/undo":
            daemon.submit("decision.undone", dec1, {"source": "slack"})
            channel.flush()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/release":
            release_fetch.set()
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(handle_conn, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const d1 = {json.dumps(d1)}, d2 = {json.dumps(d2)}, dec1 = {json.dumps(dec1)};
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument, win = () => frame.contentWindow;
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label, ms = 6000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const snapApplet = () => ({{
        shell: doc().documentElement.dataset.shell ?? null,
        frames: doc().querySelectorAll('iframe.applet-frame').length,
        previewEl: Boolean(doc().querySelector('.applet-preview')),
        previewClass: doc().querySelector('.workspace')?.classList.contains('applet-preview-page') ?? false,
        btns: doc().querySelectorAll(`[data-answer="${{dec1}}"]:not([disabled])`).length,
      }});
      await waitFor(() => Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"]`)), 'queue-applet');
      await raf2();
      const queueWithApplet = snapApplet();

      win().location.hash = `#/item/${{dec1}}?drive=${{d1}}&applet=/test/applet.html`;
      await waitFor(() => win().location.hash.startsWith(`#/item/${{dec1}}`) && Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"]`)), 'item-applet');
      await raf2();
      const itemWithApplet = snapApplet();

      win().location.hash = `#/item/${{dec1}}?drive=${{d2}}`;
      await waitFor(() => Boolean(doc()?.querySelector(`.drive-link.selected[data-drive="${{d2}}"]`)) && Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]:not([disabled])`)), 'item-d2');
      await raf2();
      await fetch('/test/arm');
      doc().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(async () => (await (await fetch('/test/started')).text()) === '1', 'fetch-started');
      await fetch('/test/undo');
      win().location.hash = `#/queue/${{dec1}}?drive=${{d1}}`;
      await waitFor(() => Boolean(doc()?.querySelector(`.drive-link.selected[data-drive="${{d1}}"]`)) && Boolean(doc()?.querySelector(`[data-key="card-${{dec1}}"]`)), 'switched-d1');
      await raf2();
      await fetch('/test/release');
      await new Promise((r) => setTimeout(r, 200));
      await raf2();
      const afterDelayedGet = {{
        answeredText: doc().querySelector('.answered')?.textContent?.trim() ?? '',
        enabledBtns: doc().querySelectorAll(`[data-answer="${{dec1}}"]:not([disabled])`).length,
        disabledBtns: doc().querySelectorAll(`[data-answer="${{dec1}}"][disabled]`).length,
      }};
      document.documentElement.dataset.probe = JSON.stringify({{ queueWithApplet, itemWithApplet, afterDelayedGet }});
    }})()"""
    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "classic_inert", size=(1280, 720), wait=wait_js)
    finally:
        release_fetch.set()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    expected_inert = {"shell": None, "frames": 0, "previewEl": False, "previewClass": False, "btns": 2}
    assert got["queueWithApplet"] == expected_inert
    assert got["itemWithApplet"] == expected_inert
    assert got["afterDelayedGet"] == {"answeredText": "", "enabledBtns": 2, "disabledBtns": 0}
    assert daemon.state[dec1].open is True


@pytest.mark.anyio
async def test_drive_shell_routes_evidence_links_and_drops_stale_decision_fetches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = 1_700_000_200.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Replay crash benchmark", "needs": {"node": "work"}})
    task_id = next(t.id for t in daemon.state.of(Task) if t.ask == d1)
    run_id = next(r.id for r in daemon.state.of(Run) if r.about == task_id)
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [
                    {
                        "kind": "options",
                        "recommended": "Keep single",
                        "options": [{"label": "Keep single"}, {"label": "Allow overlap"}],
                    },
                ],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec1,
        {
            "page": f"page-{dec1}",
            "title": "Allow overlap?",
            "blocks": [
                {
                    "kind": "text",
                    "text": f"Evidence: {{{task_id}|Replay benchmark}} · {{{run_id}|Verification run}}",
                }
            ],
        },
    )
    daemon.submit("owner.said", "web/d2", {"text": "Meridian billing"})
    d2 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d2, {"question": "route", "lane": "lane-two", "channel": None})
    daemon.submit(
        "decide",
        d2,
        {
            "doc": {
                "title": "Retry invoices?",
                "blocks": [
                    {"kind": "text", "text": "Choose retry cadence for failed invoices."},
                    {
                        "kind": "text",
                        "text": (
                            f"## **Replay** `journal` note: {{{task_id}|**WAL** benchmark}}\n"
                            "Second line with *extra* markdown"
                        ),
                    },
                    {"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]},
                ],
            }
        },
    )
    dec2 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_served = web.served
    hold_fetch, fetch_started, release_fetch = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class ReplayReader:
        def __init__(self, prefix: bytes, inner: asyncio.StreamReader) -> None:
            self.buf, self.inner = prefix, inner

        async def readuntil(self, sep: bytes = b"\n") -> bytes:
            if self.buf:
                out, self.buf = self.buf, b""
                return out
            return await self.inner.readuntil(sep)

        def __getattr__(self, name: str) -> Any:
            return getattr(self.inner, name)

    async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except (ConnectionError, asyncio.IncompleteReadError):
            writer.close()
            return
        first = head.split(b"\r\n", 1)[0].decode("latin-1")
        if first.startswith(f"GET /api/item/{dec1} ") and hold_fetch.is_set() and not release_fetch.is_set():
            stale = json.dumps(web.item_row(daemon.state, dec1, daemon.now(), daemon.log), default=sorted).encode()
            fetch_started.set()
            await release_fetch.wait()
            writer.write(picture.response(200, stale))
            await writer.drain()
            writer.close()
            return
        await channel.handle(ReplayReader(head, reader), writer, True)

    probe_html = (
        f'<!doctype html><html><body style="margin:0">'
        f'<iframe id="app" src="/?shell=drive&clearCache=1#/queue/{dec1}?drive={d1}" '
        f'style="width:390px;height:844px;border:0"></iframe></body></html>'
    ).encode()

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/arm-stale-fetch":
            hold_fetch.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/stream-newer":
            daemon.submit("decision.undone", dec1, {"source": "slack"})
            daemon.submit("decision.answered", dec1, {"answer": "Allow overlap", "source": "slack"})
            channel.flush()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/fetch-started":
            return 200, picture.response(200, b"1" if fetch_started.is_set() else b"0", "text/plain")
        if path == "/test/release-stale-fetch":
            release_fetch.set()
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(handle_conn, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const d1 = {json.dumps(d1)}, dec1 = {json.dumps(dec1)}, dec2 = {json.dumps(dec2)};
      const taskId = {json.dumps(task_id)}, runId = {json.dumps(run_id)};
      const frame = document.getElementById('app');
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label = 'timeout', ms = 6000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = () => {{
          let ok = false;
          try {{ ok = Boolean(pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) {{
            let diag = '';
            try {{
              diag = JSON.stringify({{
                href: win().location.href,
                shell: doc()?.documentElement?.dataset?.shell ?? null,
                body: doc()?.body?.innerText?.slice(0, 260) ?? '',
              }});
            }} catch {{}}
            rej(new Error(`timeout:${{label}}:${{diag}}`));
          }} else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const doc = () => frame.contentDocument;
      const win = () => frame.contentWindow;
      const findTaskLink = () => (
        doc().querySelector('#ds-cc-page')?.shadowRoot?.querySelector(
          `button.cc-link[data-cc-open="#/item/${{taskId}}"]`
        )
      );

      await waitFor(() => Boolean(doc()?.querySelector('.ds-detail-fold > summary')), 'initial-detail');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findTaskLink()), 'find-task-link');
      findTaskLink().click();
      await waitFor(() => (
        win().location.search === ''
        && doc().querySelector(`article.item-page[data-key="item-${{taskId}}"]`)
      ), 'task-view');

      frame.src = `/?shell=drive#/item/${{runId}}?drive=${{d1}}`;
      await waitFor(() => (
        win().location.search === ''
        && doc().querySelector(`article.item-page[data-key="item-${{runId}}"]`)
      ), 'run-view');

      frame.src = `/?shell=drive&clearCache=1#/queue/${{dec1}}?drive=${{d1}}`;
      await waitFor(() => (
        win().location.search.includes('clearCache=1')
        && Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`))
      ), 'pick-btn');
      await fetch('/test/arm-stale-fetch');
      doc().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      let fetchStarted = false;
      for (let i = 0; i < 80; i++) {{
        if ((await (await fetch('/test/fetch-started')).text()) === '1') {{
          fetchStarted = true;
          break;
        }}
        await new Promise((r) => setTimeout(r, 25));
      }}
      if (!fetchStarted) throw new Error('stale-fetch-never-started');
      await fetch('/test/stream-newer');
      const recText = () => doc().querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '';
      await waitFor(() => recText().includes('Allow overlap'), 'stream-newer-receipt');
      await fetch('/test/release-stale-fetch');
      await new Promise((r) => setTimeout(r, 150));
      await raf2();
      const cached = JSON.parse(win().localStorage.getItem(`ccu:drive-shell:v1:live:${{d1}}`) || 'null');
      const receipt = recText();
      const recorded = [...doc().querySelectorAll('.ds-opt-row.recorded .ds-opt-label')].map((e) => e.textContent.trim());
      const cachedAnswer = cached?.view?.decisions?.[dec1]?.answer ?? null;

      frame.src = `/?shell=drive#/item/${{dec2}}?drive=${{d1}}`;
      await waitFor(() => (
        doc()?.querySelector('.ds-question')?.textContent?.includes('Retry invoices?')
        && Boolean(doc()?.querySelector('.ds-detail-fold > summary'))
      ), 'fallback-dec2');
      doc().querySelector('.ds-detail-fold > summary').click();
      await raf2();
      const fbP = doc().querySelector('.ds-detail-body p');
      const fbLink = fbP?.querySelector('a.ds-evidence-link');
      const fallbackBlock = {{
        text: fbP?.textContent?.trim() ?? '',
        linkText: fbLink?.textContent?.trim() ?? '',
        linkHref: fbLink?.getAttribute('href') ?? '',
      }};

      document.documentElement.dataset.probe = JSON.stringify({{
        receipt, recorded, cachedAnswer, fallbackBlock,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "ev", size=(390, 844), wait=wait_js)
    finally:
        release_fetch.set()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert "Allow overlap" in got["receipt"] and "✓ Saved" not in got["receipt"]
    assert got["recorded"] == ["Allow overlap"]
    assert got["cachedAnswer"] == "Allow overlap"
    assert got["fallbackBlock"]["text"] == "Replay journal note: WAL benchmark"
    assert got["fallbackBlock"]["linkText"] == "WAL benchmark"
    assert f"#/item/{task_id}" in got["fallbackBlock"]["linkHref"]
    assert "shell=drive" not in got["fallbackBlock"]["linkHref"]


@pytest.mark.anyio
async def test_drive_shell_cross_drive_evidence_opens_owning_drive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_250.0)
    daemon.submit("owner.said", "web/da", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})

    daemon.submit("owner.said", "web/db", {"text": "Linden ledger"})
    d_b = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_b, {"question": "route", "lane": "lane-linden", "channel": None})
    daemon.submit("task", d_b, {"brief": "Ledger replay check", "needs": {"node": "work"}})
    task_b = next(t.id for t in daemon.state.of(Task) if t.ask == d_b)
    run_b = next(r.id for r in daemon.state.of(Run) if r.about == task_b)
    assert [web.href(daemon.state, tid) for tid in (task_b, run_b, d_b)] == [
        f"#/item/{tid}" for tid in (task_b, run_b, d_b)
    ]

    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Keep weekly archive?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]}],
            }
        },
    )
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_a,
        {
            "page": f"page-{dec_a}",
            "title": "Keep weekly archive?",
            "blocks": [
                {
                    "kind": "text",
                    "text": f"Evidence: {{{task_b}|Ledger task}} · {{{run_b}|Ledger run}} · {{{d_b}|Linden ask}}",
                }
            ],
        },
    )

    channel = web.Web(daemon)
    orig_served = web.served
    probe_html = b'<!doctype html><html><body style="margin:0"><iframe id="app" src="about:blank" style="width:1280px;height:720px;border:0"></iframe></body></html>'

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        return (
            (200, picture.response(200, probe_html, "text/html"))
            if path == "/probe.html"
            else orig_served(path, token, accept)
        )

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const dA = {json.dumps(d_a)}, dB = {json.dumps(d_b)}, decA = {json.dumps(dec_a)};
      const targets = {json.dumps([task_b, run_b, d_b])};
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument, win = () => frame.contentWindow;
      const driveState = () => ({{
        hashDrive: new URLSearchParams(win().location.hash.split('?')[1] || '').get('drive'),
        selectedDrive: doc().querySelector('.drive-link.selected')?.dataset?.drive ?? null,
      }});
      const waitFor = (pred, label = 'timeout', ms = 6000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = () => {{
          let ok = false;
          try {{ ok = Boolean(pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}:${{win()?.location?.href ?? ''}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});

      const results = {{}};
      for (const id of targets) {{
        frame.src = `/?shell=drive&clearCache=1#/queue/${{decA}}?drive=${{dA}}`;
        await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-detail-fold > summary'), `fold-${{id}}`);
        doc().querySelector('.ds-detail-fold > summary').click();
        const findLink = () => doc().querySelector('#ds-cc-page')?.shadowRoot?.querySelector(`button.cc-link[data-cc-open="#/item/${{id}}"]`);
        await waitFor(() => Boolean(findLink()), `link-${{id}}`);
        findLink().click();
        await waitFor(() => win().location.search === '' && doc().querySelector(`article.item-page[data-key="item-${{id}}"]`) && doc().querySelector('.drive-link.selected'), `classic-${{id}}`);
        results[id] = driveState();
      }}

      frame.src = `/?shell=drive#/item/${{targets[0]}}?drive=${{dA}}`;
      await waitFor(() => win().location.search === '' && doc().querySelector(`article.item-page[data-key="item-${{targets[0]}}"]`) && doc().querySelector('.drive-link.selected'), 'explicit-drive');
      document.documentElement.dataset.probe = JSON.stringify({{ results, explicit: driveState() }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "xdrive", size=(1280, 720), wait=wait_js)
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    for tid in (task_b, run_b, d_b):
        assert got["results"][tid] == {"hashDrive": d_b, "selectedDrive": d_b}
    assert got["explicit"] == {"hashDrive": d_a, "selectedDrive": d_a}


@pytest.mark.anyio
async def test_drive_shell_defers_unsafe_evidence_handoff_routes_generic_pages_and_preserves_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_260.0)
    daemon.submit("owner.said", "web/da", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit("page", d_a, {"title": "Outage report", "blocks": [{"kind": "text", "text": "Root cause details."}]})
    generic_page = f"page-{daemon.state.seq}"

    daemon.submit("owner.said", "web/db", {"text": "Linden ledger"})
    d_b = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_b, {"question": "route", "lane": "lane-linden", "channel": None})
    daemon.submit("task", d_b, {"brief": "Ledger replay check", "needs": {"node": "work"}})
    task_b = next(t.id for t in daemon.state.of(Task) if t.ask == d_b)

    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Keep weekly archive?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]}],
            }
        },
    )
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_a,
        {
            "page": f"page-{dec_a}",
            "title": "Keep weekly archive?",
            "blocks": [
                {
                    "kind": "text",
                    "text": f"Evidence: {{{task_b}|Ledger task}} · {{{generic_page}|Outage report}} · [Report](#/page/{generic_page})",
                }
            ],
        },
    )
    daemon.submit(
        "decide",
        d_b,
        {
            "doc": {
                "title": "Prune cold snapshots?",
                "blocks": [
                    {"kind": "text", "text": "Decide snapshot pruning."},
                    {"kind": "text", "text": f"See {{{task_b}|WAL benchmark}}"},
                    {"kind": "options", "options": [{"label": "Prune"}, {"label": "Retain"}]},
                ],
            }
        },
    )
    dec_fb = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_served, orig_act = web.served, channel.act
    hold_act, act_started, release_act = asyncio.Event(), asyncio.Event(), asyncio.Event()
    act_posts: list[str] = []
    probe_html = b'<!doctype html><html><body style="margin:0"><iframe id="app" src="about:blank" style="width:1280px;height:720px;border:0"></iframe></body></html>'

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/hold-act":
            release_act.clear()
            act_started.clear()
            hold_act.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/act-started":
            return 200, picture.response(200, b"1" if act_started.is_set() else b"0", "text/plain")
        if path == "/test/release-act":
            release_act.set()
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    async def wrapped_act(body: dict[str, str], allowed: bool) -> tuple[int, bytes]:
        act_posts.append(body["action"])
        if hold_act.is_set() and not release_act.is_set():
            act_started.set()
            await release_act.wait()
        reply = await orig_act(body, allowed)
        channel.flush()
        return reply

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(channel, "act", wrapped_act)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const dA = {json.dumps(d_a)}, dB = {json.dumps(d_b)};
      const decA = {json.dumps(dec_a)}, decFb = {json.dumps(dec_fb)};
      const taskB = {json.dumps(task_b)}, genericPage = {json.dumps(generic_page)};
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument, win = () => frame.contentWindow;
      const hashDrive = () => new URLSearchParams(win().location.hash.split('?')[1] || '').get('drive');
      const waitFor = (pred, label, ms = 8000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}:${{win()?.location?.href ?? ''}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const findCcLink = (route) => doc()?.querySelector('#ds-cc-page')?.shadowRoot?.querySelector(`button.cc-link[data-cc-open="${{route}}"]`);

      // 1. Draft on cc-open evidence click defers departure with visible feedback, then completes after clear + blur
      frame.src = `/?shell=drive&clearCache=1#/queue/${{decA}}?drive=${{dA}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector(`[data-toggle-ask="${{decA}}"]`) && doc()?.querySelector('.ds-detail-fold > summary'), 'init-draft');
      doc().querySelector(`[data-toggle-ask="${{decA}}"]`).click();
      await waitFor(() => doc()?.querySelector('#ds-ask-input'), 'open-ask');
      const box = doc().querySelector('#ds-ask-input');
      box.value = 'Verify snapshot layout';
      box.dispatchEvent(new Event('input', {{ bubbles: true }}));
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findCcLink(`#/item/${{taskB}}`)), 'cc-task-link');
      findCcLink(`#/item/${{taskB}}`).click();
      await waitFor(() => doc()?.querySelector('[data-deferred-handoff]'), 'draft-notice');
      await new Promise((r) => setTimeout(r, 150));
      const draftDeferred = {{
        shell: doc()?.documentElement?.dataset?.shell ?? null,
        draft: doc()?.querySelector('#ds-ask-input')?.value ?? '',
        notice: doc()?.querySelector('[data-deferred-handoff]')?.textContent?.trim() ?? '',
        newTabHref: doc()?.querySelector('[data-handoff-new-tab]')?.getAttribute('href') ?? '',
      }};
      const clearBox = doc().querySelector('#ds-ask-input');
      clearBox.focus();
      clearBox.value = '';
      clearBox.dispatchEvent(new Event('input', {{ bubbles: true }}));
      clearBox.blur();
      await waitFor(() => win().location.search === '' && doc()?.querySelector(`article.item-page[data-key="item-${{taskB}}"]`), 'draft-cleared-handoff');
      const afterDraftClear = {{
        search: win().location.search,
        hashDrive: hashDrive(),
        selectedDrive: doc().querySelector('.drive-link.selected')?.dataset?.drive ?? null,
      }};

      // 2. Fallback a.ds-evidence-link click with draft also defers instead of native document departure
      frame.src = `/?shell=drive&clearCache=1#/item/${{decFb}}?drive=${{dA}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector(`[data-toggle-ask="${{decFb}}"]`) && doc()?.querySelector('.ds-detail-fold > summary'), 'init-fb-draft');
      doc().querySelector(`[data-toggle-ask="${{decFb}}"]`).click();
      await waitFor(() => doc()?.querySelector('#ds-ask-input'), 'open-fb-ask');
      const fbBox = doc().querySelector('#ds-ask-input');
      fbBox.value = 'Keep inline draft';
      fbBox.dispatchEvent(new Event('input', {{ bubbles: true }}));
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => doc()?.querySelector('a.ds-evidence-link'), 'fb-link');
      doc().querySelector('a.ds-evidence-link').click();
      await waitFor(() => doc()?.querySelector('[data-deferred-handoff]'), 'fb-draft-notice');
      await new Promise((r) => setTimeout(r, 150));
      const fallbackDraftDeferred = {{
        shell: doc()?.documentElement?.dataset?.shell ?? null,
        draft: doc()?.querySelector('#ds-ask-input')?.value ?? '',
        hasNotice: Boolean(doc()?.querySelector('[data-deferred-handoff]')),
      }};

      // 3. Generic #/page/<id> (direct and clicked) routes to classic page, never unrelated Pick (decA is open)
      frame.src = `/?shell=drive#/page/${{genericPage}}?drive=${{dA}}`;
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#cc-page-view') && doc()?.querySelector('#page-heading h1')?.textContent?.includes('Outage report'), 'generic-direct');
      const genericDirect = {{
        search: win().location.search,
        heading: doc().querySelector('#page-heading h1')?.textContent?.trim() ?? '',
        hasPick: Boolean(doc().querySelector('.ds-pick-btn')),
      }};

      frame.src = `/?shell=drive&clearCache=1#/queue/${{decA}}?drive=${{dA}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-detail-fold > summary'), 'init-generic-click');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findCcLink(`#/page/${{genericPage}}`)), 'generic-link');
      findCcLink(`#/page/${{genericPage}}`).click();
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#cc-page-view') && doc()?.querySelector('#page-heading h1')?.textContent?.includes('Outage report'), 'generic-click');
      const genericClick = {{
        search: win().location.search,
        heading: doc().querySelector('#page-heading h1')?.textContent?.trim() ?? '',
        hasPick: Boolean(doc().querySelector('.ds-pick-btn')),
      }};

      // 4. Normal cross-drive evidence click opens owning drive and Browser Back returns to original drive-shell decision
      frame.src = `/?shell=drive&clearCache=1#/queue/${{decA}}?drive=${{dA}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-question')?.textContent?.includes('Keep weekly archive?') && doc()?.querySelector('.ds-detail-fold > summary'), 'init-back');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findCcLink(`#/item/${{taskB}}`)), 'xdrive-link');
      findCcLink(`#/item/${{taskB}}`).click();
      await waitFor(() => win().location.search === '' && doc()?.querySelector(`article.item-page[data-key="item-${{taskB}}"]`) && doc().querySelector('.drive-link.selected'), 'xdrive-classic');
      const xdriveClassic = {{
        hashDrive: hashDrive(),
        selectedDrive: doc().querySelector('.drive-link.selected')?.dataset?.drive ?? null,
      }};
      win().history.back();
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-question')?.textContent?.includes('Keep weekly archive?'), 'xdrive-back');
      const afterBack = {{
        shell: doc()?.documentElement?.dataset?.shell ?? null,
        hashDrive: hashDrive(),
        question: doc().querySelector('.ds-question')?.textContent?.trim() ?? '',
      }};

      // 5. Held POST on evidence click defers departure without interrupting write, then completes after release
      frame.src = `/?shell=drive&clearCache=1#/queue/${{decA}}?drive=${{dA}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector(`[data-answer="${{decA}}"][data-value="Keep"]`) && doc()?.querySelector('.ds-detail-fold > summary'), 'init-held');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findCcLink(`#/item/${{taskB}}`)), 'cc-task-link-held');
      await fetch('/test/hold-act');
      doc().querySelector(`[data-answer="${{decA}}"][data-value="Keep"]`).click();
      await waitFor(async () => (await (await fetch('/test/act-started')).text()) === '1', 'act-started');
      findCcLink(`#/item/${{taskB}}`).click();
      await waitFor(() => doc()?.querySelector('[data-deferred-handoff]'), 'held-notice');
      await new Promise((r) => setTimeout(r, 150));
      const heldDeferred = {{
        shell: doc()?.documentElement?.dataset?.shell ?? null,
        receipt: doc()?.querySelector(`[data-key="receipt-${{decA}}"]`)?.textContent?.trim() ?? '',
        notice: doc()?.querySelector('[data-deferred-handoff]')?.textContent?.trim() ?? '',
      }};
      await fetch('/test/release-act');
      await waitFor(() => win().location.search === '' && doc()?.querySelector(`article.item-page[data-key="item-${{taskB}}"]`), 'held-released-handoff');
      const afterHeldRelease = {{
        search: win().location.search,
        hashDrive: hashDrive(),
        selectedDrive: doc().querySelector('.drive-link.selected')?.dataset?.drive ?? null,
      }};

      document.documentElement.dataset.probe = JSON.stringify({{
        draftDeferred, afterDraftClear, fallbackDraftDeferred, heldDeferred, afterHeldRelease,
        genericDirect, genericClick, xdriveClassic, afterBack,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "safe-handoff", size=(1280, 720), wait=wait_js)
    finally:
        release_act.set()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["draftDeferred"]["shell"] == "drive"
    assert got["draftDeferred"]["draft"] == "Verify snapshot layout"
    assert "draft" in got["draftDeferred"]["notice"].lower()
    assert (
        f"#/item/{task_b}" in got["draftDeferred"]["newTabHref"]
        and "shell=drive" not in got["draftDeferred"]["newTabHref"]
    )
    assert got["afterDraftClear"] == {"search": "", "hashDrive": d_b, "selectedDrive": d_b}
    assert got["fallbackDraftDeferred"] == {"shell": "drive", "draft": "Keep inline draft", "hasNotice": True}
    assert got["heldDeferred"]["shell"] == "drive"
    assert "Saving" in got["heldDeferred"]["receipt"] and "pending" in got["heldDeferred"]["notice"].lower()
    assert got["afterHeldRelease"] == {"search": "", "hashDrive": d_b, "selectedDrive": d_b}
    assert act_posts == [f"answer:{dec_a}"] and daemon.state[dec_a].answer == "Keep"
    assert got["genericDirect"] == {"search": "", "heading": "Outage report", "hasPick": False}
    assert got["genericClick"] == {"search": "", "heading": "Outage report", "hasPick": False}
    assert got["xdriveClassic"] == {"hashDrive": d_b, "selectedDrive": d_b}
    assert got["afterBack"] == {"shell": "drive", "hashDrive": d_a, "question": "Keep weekly archive?"}


@pytest.mark.anyio
async def test_drive_shell_decision_lead_page_link_opens_classic_and_returns_on_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_262.0)
    daemon.submit("owner.said", "web/da", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit(
        "page",
        d_a,
        {"title": "Archive status", "blocks": [{"kind": "text", "text": "Current replication health."}]},
    )
    status_page = f"page-{daemon.state.seq}"
    token_180 = "archive_segment_" + "k" * 164
    long_link_label = "replication_status_page_" + "m" * 44
    assert len(token_180) == 180
    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Keep weekly archive?",
                "blocks": [
                    {
                        "kind": "text",
                        "text": f"{token_180} {{{status_page}|{long_link_label}}} and {{not-a-route|plain note}}.",
                    },
                    {"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]},
                ],
            }
        },
    )
    dec_a = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_stream = channel.stream
    streams: list[asyncio.StreamWriter] = []

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    link_sel = ".ds-lead .ds-diff a.ds-evidence-link"

    async def drive_lead_wrap(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.bringToFront", {}, session)

        raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"
        tab_key = {"key": "Tab", "code": "Tab", "windowsVirtualKeyCode": 9, "nativeVirtualKeyCode": 9}
        enter_key = {
            "key": "Enter",
            "code": "Enter",
            "text": "\r",
            "windowsVirtualKeyCode": 13,
            "nativeVirtualKeyCode": 13,
        }

        async def press(key: dict[str, object]) -> None:
            for kind in ("keyDown", "keyUp"):
                await devtools.call("Input.dispatchKeyEvent", key | {"type": kind}, session)

        async def arm_trusted() -> None:
            await devtools.evaluate(
                """(() => {
                  if (window.__leadWrapArmed) return;
                  window.__leadWrapArmed = true;
                  const rec = (tag) => {
                    const log = JSON.parse(sessionStorage.getItem('leadWrapTrusted') || '[]');
                    log.push(tag);
                    sessionStorage.setItem('leadWrapTrusted', JSON.stringify(log));
                  };
                  window.addEventListener('click', (e) => {
                    if (!e.isTrusted) return;
                    if (e.target?.closest?.('.ds-lead .ds-diff a.ds-evidence-link')) {
                      rec(e.detail > 0 ? 'link-pointer' : 'link-key');
                    }
                  }, true);
                })()""",
                session,
            )

        async def wait_drive(tag: str) -> None:
            await _cdp_poll(
                devtools,
                session,
                f"location.search.includes('shell=drive') && Boolean(document.querySelector({json.dumps(link_sel)}))",
                f"drive:{tag}",
            )
            await devtools.evaluate(f"(async () => {{ await window.__ccuReady(); await {raf2}; }})()", session)
            await arm_trusted()

        async def wait_classic(tag: str) -> dict[str, Any]:
            return await _cdp_poll(
                devtools,
                session,
                """(() => {
                  const heading = document.querySelector('#page-heading h1')?.textContent?.trim() ?? '';
                  if (location.search !== '' || !heading.includes('Archive status')) return null;
                  return {
                    search: location.search,
                    hashPath: location.hash.split('?')[0],
                    heading,
                    hasPick: Boolean(document.querySelector('.ds-pick-btn')),
                  };
                })()""",
                f"classic:{tag}",
            )

        async def tab_to(sel: str, label: str, limit: int = 20) -> None:
            for _ in range(limit):
                await press(tab_key)
                if await devtools.evaluate(
                    f"Boolean(document.activeElement?.matches?.({json.dumps(sel)}))", session
                ):
                    return
            raise AssertionError(f"tab-target-not-reached:{label}")

        async def check_viewport(width: int, height: int, mobile: bool, tag: str) -> dict[str, Any]:
            metrics = {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": mobile}
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
            target = url.replace("clearCache=1", f"clearCache=1&vp={tag}")
            await devtools.loaded((await devtools.call("Page.navigate", {"url": target}, session))["loaderId"])
            await wait_drive(f"{tag}-init")
            await devtools.evaluate("sessionStorage.removeItem('leadWrapTrusted'); true", session)

            layout = await devtools.evaluate(
                """(() => {
                  const p = document.querySelector('.ds-lead .ds-diff');
                  const card = document.querySelector('.ds-card');
                  const link = p.querySelector('a.ds-evidence-link');
                  const pr = p.getBoundingClientRect();
                  const cr = card.getBoundingClientRect();
                  const rects = [...link.getClientRects()];
                  const allVisible = rects.length > 0 && rects.every((r) => (
                    r.width > 0 && r.height > 0
                    && r.left >= 0 && r.right <= window.innerWidth + 0.5
                    && r.left >= pr.left - 1 && r.right <= pr.right + 1
                    && r.top >= pr.top - 1 && r.bottom <= pr.bottom + 1
                  ));
                  return {
                    text: p.textContent.trim(),
                    href: link.getAttribute('href') ?? '',
                    rectCount: rects.length,
                    allVisible,
                    overflowX: document.documentElement.scrollWidth > window.innerWidth
                      || document.body.scrollWidth > window.innerWidth,
                    cardOverflowX: card.scrollWidth > card.clientWidth + 1 || cr.right > window.innerWidth + 0.5,
                    leadOverflowX: p.scrollWidth > p.clientWidth + 1,
                    unclipped: p.scrollHeight <= p.clientHeight + 1,
                  };
                })()""",
                session,
            )

            hit_pt = await _cdp_poll(
                devtools,
                session,
                f"""(async () => {{
                  const el = document.querySelector({json.dumps(link_sel)});
                  if (!el) return null;
                  const r0 = el.getClientRects()[0];
                  if (!r0 || r0.width <= 0 || r0.height <= 0 || r0.left < 0 || r0.right > window.innerWidth + 0.5) return null;
                  if (r0.top < 72 || r0.bottom > window.innerHeight - 72) {{
                    el.scrollIntoView({{ block: 'center', inline: 'nearest' }});
                    await {raf2};
                  }}
                  const r = el.getClientRects()[0];
                  if (!r || r.left < 0 || r.right > window.innerWidth + 0.5) return null;
                  const x = r.left + r.width / 2, y = r.top + r.height / 2;
                  const hit = document.elementFromPoint(x, y);
                  if (!hit || !el.contains(hit)) return null;
                  return [x, y];
                }})()""",
                f"link-hit:{tag}",
            )
            await _cdp_click(devtools, session, float(hit_pt[0]), float(hit_pt[1]))
            pointer_classic = await wait_classic(f"{tag}-pointer")
            await devtools.evaluate("history.back(); true", session)
            await wait_drive(f"{tag}-after-pointer")

            await devtools.evaluate("document.querySelector('.ds-switcher .drive-trigger')?.focus(); true", session)
            await tab_to(link_sel, f"{tag}-tab-link")
            await press(enter_key)
            key_classic = await wait_classic(f"{tag}-key")
            await devtools.evaluate("history.back(); true", session)
            await wait_drive(f"{tag}-after-key")

            after_back = await devtools.evaluate(
                f"""(() => ({{
                  shell: document.documentElement.dataset.shell ?? null,
                  question: document.querySelector('.ds-question')?.textContent?.trim() ?? '',
                  leadHref: document.querySelector({json.dumps(link_sel)})?.getAttribute('href') ?? '',
                  trusted: JSON.parse(sessionStorage.getItem('leadWrapTrusted') || '[]'),
                }}))()""",
                session,
            )
            return {
                "layout": layout,
                "pointerClassic": pointer_classic,
                "keyClassic": key_classic,
                "afterBack": after_back,
            }

        phone = await check_viewport(390, 844, True, "phone")
        desktop = await check_viewport(1280, 720, False, "desktop")
        return json.dumps({"phone": phone, "desktop": desktop}), b""

    monkeypatch.setattr(picture, "drive", drive_lead_wrap)
    try:
        probe, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_a}?drive={d_a}",
            tmp_path / "lead-page-link",
            size=(1280, 720),
        )
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(probe)
    expected_classic = {
        "search": "",
        "hashPath": f"#/page/{status_page}",
        "heading": "Archive status",
        "hasPick": False,
    }
    for name in ("phone", "desktop"):
        vp = got[name]
        assert vp["layout"]["text"] == f"{token_180} {long_link_label} and plain note.", (name, vp["layout"])
        assert vp["layout"]["href"] == f"/#/page/{status_page}", (name, vp["layout"])
        assert vp["layout"]["allVisible"] is True and vp["layout"]["unclipped"] is True, (name, vp["layout"])
        assert vp["layout"]["overflowX"] is False and vp["layout"]["cardOverflowX"] is False, (name, vp["layout"])
        assert vp["layout"]["leadOverflowX"] is False, (name, vp["layout"])
        assert vp["pointerClassic"] == expected_classic, (name, vp["pointerClassic"])
        assert vp["keyClassic"] == expected_classic, (name, vp["keyClassic"])
        assert vp["afterBack"] == {
            "shell": "drive",
            "question": "Keep weekly archive?",
            "leadHref": f"/#/page/{status_page}",
            "trusted": ["link-pointer", "link-key"],
        }, (name, vp["afterBack"])


@pytest.mark.anyio
async def test_drive_shell_phone_lead_third_line_link_and_citation_via_trusted_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/cedar", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit(
        "page",
        d_a,
        {"title": "Archive status", "blocks": [{"kind": "text", "text": "Current replication health."}]},
    )
    status_page = f"page-{daemon.state.seq}"
    long_ruling = " ".join(
        f"Retention check {i}: keep archive batches bounded and verifiable before rotating snapshots."
        for i in range(1, 25)
    )
    long_cite_label = "batch_ceiling_retention_verification_policy_reference_check"
    lead_text = (
        "Weekly archive rotation changes how long nightly snapshots remain mirrored across warm replicas "
        "before pruning older regional segments, so review "
        f"{{ruling-9|{long_cite_label}}} and {{{status_page}|status page}}."
    )
    options_block = {"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]}
    daemon.submit(
        "decide",
        d_a,
        {"doc": {"title": "Keep weekly archive?", "blocks": [{"kind": "text", "text": lead_text}, options_block]}},
    )
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Verify secondary retention?",
                "blocks": [
                    {"kind": "text", "text": "Secondary check keeps {ruling-9|shared retention} active."},
                    {"kind": "options", "options": [{"label": "Verify"}, {"label": "Skip"}]},
                ],
            }
        },
    )
    daemon.finish(
        daemon.state.put(
            Ruling(
                id="ruling-9",
                wait=None,
                words=long_ruling,
                scope="cedar-cap",
                at=1_700_000_100.0,
                source="note-9",
            ),
            Ruling(
                id="ruling-10",
                wait=None,
                words="Batch ceiling override applies only after cold checksums pass.",
                scope="cedar-override",
                at=1_700_000_101.0,
                source="note-10",
            ),
            Ruling(
                id="ruling-11",
                wait=None,
                words="Replica quorum must stay warm across scheduled rotations.",
                scope="cedar-quorum",
                at=1_700_000_102.0,
                source="note-11",
            ),
        )
    )

    channel = web.Web(daemon)
    orig_stream = channel.stream
    streams: list[asyncio.StreamWriter] = []

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    cite_sel = '.ds-lead .ds-diff .cite-link[data-lead-cite="ruling-9"]'
    link_sel = ".ds-lead .ds-diff a.ds-evidence-link"

    async def drive_phone_lead(
        devtools: picture.DevTools, url: str, size: tuple[int, int], *_: object
    ) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.bringToFront", {}, session)
        metrics = {"width": size[0], "height": size[1], "deviceScaleFactor": 1, "mobile": True}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])

        raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"
        tab_key = {"key": "Tab", "code": "Tab", "windowsVirtualKeyCode": 9, "nativeVirtualKeyCode": 9}
        enter_key = {
            "key": "Enter",
            "code": "Enter",
            "text": "\r",
            "windowsVirtualKeyCode": 13,
            "nativeVirtualKeyCode": 13,
        }
        esc_key = {"key": "Escape", "code": "Escape", "windowsVirtualKeyCode": 27, "nativeVirtualKeyCode": 27}
        help_key = {
            "key": "?",
            "code": "Slash",
            "text": "?",
            "windowsVirtualKeyCode": 191,
            "nativeVirtualKeyCode": 191,
        }

        async def press(key: dict[str, object]) -> None:
            for kind in ("keyDown", "keyUp"):
                await devtools.call("Input.dispatchKeyEvent", key | {"type": kind}, session)

        async def click_inline(sel: str, label: str) -> None:
            expr = f"""(async () => {{
              const el = document.querySelector({json.dumps(sel)});
              if (!el) return null;
              const r0 = el.getClientRects()[0] ?? el.getBoundingClientRect();
              if (!r0 || r0.width <= 0 || r0.height <= 0 || r0.left < 0 || r0.right > window.innerWidth + 0.5) return null;
              if (r0.top < 72 || r0.bottom > window.innerHeight - 72) {{
                el.scrollIntoView({{ block: 'center', inline: 'nearest' }});
                await {raf2};
              }}
              const r = el.getClientRects()[0] ?? el.getBoundingClientRect();
              if (!r || r.left < 0 || r.right > window.innerWidth + 0.5) return null;
              const x = r.left + r.width / 2, y = r.top + r.height / 2;
              const hit = document.elementFromPoint(x, y);
              if (!hit || !el.contains(hit)) return null;
              return [x, y];
            }})()"""
            x, y = await _cdp_poll(devtools, session, expr, f"inline-hit:{label}")
            await _cdp_click(devtools, session, float(x), float(y))

        async def click_el(sel: str, label: str) -> None:
            x, y = await _cdp_hit(devtools, session, f"document.querySelector({json.dumps(sel)})", label)
            await _cdp_click(devtools, session, x, y)

        async def tab_to(sel: str, label: str, limit: int = 20) -> None:
            for _ in range(limit):
                await press(tab_key)
                if await devtools.evaluate(
                    f"Boolean(document.activeElement?.matches?.({json.dumps(sel)}))", session
                ):
                    return
            raise AssertionError(f"tab-target-not-reached:{label}")

        async def arm_trusted() -> None:
            await devtools.evaluate(
                """(() => {
                  if (window.__leadTrustedArmed) return;
                  window.__leadTrustedArmed = true;
                  const rec = (tag) => {
                    const log = JSON.parse(sessionStorage.getItem('leadTrusted') || '[]');
                    log.push(tag);
                    sessionStorage.setItem('leadTrusted', JSON.stringify(log));
                  };
                  window.addEventListener('click', (e) => {
                    if (!e.isTrusted) return;
                    const mode = e.detail > 0 ? 'pointer' : 'key';
                    if (e.target?.closest?.('[data-lead-cite="ruling-9"]')) rec(`cite-${mode}`);
                    if (e.target?.closest?.('.ds-lead .ds-diff a.ds-evidence-link')) rec(`link-${mode}`);
                  }, true);
                })()""",
                session,
            )

        async def wait_drive_ready(tag: str) -> None:
            await _cdp_poll(
                devtools,
                session,
                f"""(() => location.search.includes('shell=drive')
                  && Boolean(document.querySelector({json.dumps(cite_sel)}))
                  && Boolean(document.querySelector({json.dumps(link_sel)})))()""",
                f"drive-ready:{tag}",
            )
            await devtools.evaluate(f"(async () => {{ await window.__ccuReady(); await {raf2}; }})()", session)
            await arm_trusted()

        async def wait_classic(tag: str) -> dict[str, Any]:
            return await _cdp_poll(
                devtools,
                session,
                """(() => {
                  const heading = document.querySelector('#page-heading h1')?.textContent?.trim() ?? '';
                  if (location.search !== '' || !heading.includes('Archive status')) return null;
                  return {
                    search: location.search,
                    hashPath: location.hash.split('?')[0],
                    heading,
                    hasPick: Boolean(document.querySelector('.ds-pick-btn')),
                  };
                })()""",
                f"classic:{tag}",
            )

        await wait_drive_ready("init")
        await devtools.evaluate("sessionStorage.removeItem('leadTrusted'); true", session)
        layout = await devtools.evaluate(
            f"""(() => {{
              const p = document.querySelector('.ds-lead .ds-diff');
              const card = document.querySelector('.ds-card');
              const pr = p.getBoundingClientRect();
              const cr = card.getBoundingClientRect();
              const lh = parseFloat(getComputedStyle(p).lineHeight);
              const cEl = p.querySelector({json.dumps(cite_sel)});
              const lEl = p.querySelector({json.dumps(link_sel)});
              const cRects = [...cEl.getClientRects()];
              const lRects = [...lEl.getClientRects()];
              const inside = (rects) => rects.length > 0 && rects.every((r) => (
                r.width > 0 && r.height > 0
                && r.left >= 0 && r.right <= window.innerWidth + 0.5
                && r.left >= pr.left - 1 && r.right <= pr.right + 1
                && r.top >= pr.top - 1 && r.bottom <= pr.bottom + 1
              ));
              return {{
                unclipped: p.scrollHeight <= p.clientHeight + 1,
                overflowX: document.documentElement.scrollWidth > window.innerWidth
                  || document.body.scrollWidth > window.innerWidth,
                cardOverflowX: card.scrollWidth > card.clientWidth + 1 || cr.right > window.innerWidth + 0.5,
                citeLine: Math.floor((cRects[0].top - pr.top + 2) / lh) + 1,
                linkLine: Math.floor((lRects[0].top - pr.top + 2) / lh) + 1,
                citeInside: inside(cRects),
                linkInside: inside(lRects),
              }};
            }})()""",
            session,
        )

        await click_inline(cite_sel, "pointer-cite")
        open_check = await _cdp_poll(
            devtools,
            session,
            f"""(async () => {{
              const panel = document.querySelector('.ds-lead .ds-lead-cite');
              const pick = document.querySelector('.ds-pick-btn[data-answer="{dec_a}"]');
              if (!panel || !pick) return null;
              await {raf2};
              const p0 = pick.getBoundingClientRect();
              if (p0.bottom > window.innerHeight || p0.top < 0) {{
                pick.scrollIntoView({{ block: 'center', inline: 'nearest' }});
                await {raf2};
              }}
              const panelRect = panel.getBoundingClientRect();
              const pickRect = pick.getBoundingClientRect();
              const hit = document.elementFromPoint(pickRect.left + pickRect.width / 2, pickRect.top + pickRect.height / 2);
              return {{
                popoverOpen: Boolean(document.querySelector('#cite-popover:not([hidden])')),
                expanded: document.querySelector({json.dumps(cite_sel)})?.getAttribute('aria-expanded'),
                hasStart: panel.textContent.includes('Retention check 1:'),
                hasEnd: panel.textContent.includes('Retention check 24:'),
                panelBottom: Math.round(panelRect.bottom),
                pickTop: Math.round(pickRect.top),
                pickHit: Boolean(hit && pick.contains(hit)),
                overflowX: document.documentElement.scrollWidth > window.innerWidth,
                pageHref: document.querySelector({json.dumps(link_sel)})?.getAttribute('href') ?? '',
              }};
            }})()""",
            "cite-open",
        )

        await click_el(f'.ds-pick-btn[data-answer="{dec_a}"]', "pointer-pick")
        undo_check = await _cdp_poll(
            devtools,
            session,
            f"""(async () => {{
              const undo = document.querySelector('[data-undo="{dec_a}"]:not([disabled])');
              const panel = document.querySelector('.ds-lead .ds-lead-cite');
              if (!undo || !panel) return null;
              await {raf2};
              const u0 = undo.getBoundingClientRect();
              if (u0.bottom > window.innerHeight || u0.top < 0) {{
                undo.scrollIntoView({{ block: 'center', inline: 'nearest' }});
                await {raf2};
              }}
              const panelRect = panel.getBoundingClientRect();
              const undoRect = undo.getBoundingClientRect();
              const hit = document.elementFromPoint(undoRect.left + undoRect.width / 2, undoRect.top + undoRect.height / 2);
              return {{
                panelOpen: Boolean(panel),
                panelBottom: Math.round(panelRect.bottom),
                undoTop: Math.round(undoRect.top),
                undoHit: Boolean(hit && undo.contains(hit)),
              }};
            }})()""",
            "undo-ready",
        )

        await click_el(f'[data-undo="{dec_a}"]', "pointer-undo")
        await _cdp_poll(
            devtools,
            session,
            f'Boolean(document.querySelector(\'.ds-pick-btn[data-answer="{dec_a}"]:not([disabled])\'))',
            "pick-restored",
        )
        await click_el(f'[data-close-lead-cite="{dec_a}"]', "pointer-close-cite")
        closed_check = await _cdp_poll(
            devtools,
            session,
            f"""(() => !document.querySelector('.ds-lead .ds-lead-cite') ? ({{
              expanded: document.querySelector({json.dumps(cite_sel)})?.getAttribute('aria-expanded'),
              hasPanel: Boolean(document.querySelector('.ds-lead .ds-lead-cite')),
            }}) : null)()""",
            "cite-closed",
        )

        await devtools.evaluate("document.querySelector('.ds-switcher .drive-trigger')?.focus(); true", session)
        await tab_to(cite_sel, "tab-cite")
        await press(enter_key)
        key_cite_open = await _cdp_poll(
            devtools,
            session,
            f"""(() => {{
              const panel = document.querySelector('.ds-lead .ds-lead-cite');
              if (!panel) return null;
              return {{
                popoverOpen: Boolean(document.querySelector('#cite-popover:not([hidden])')),
                expanded: document.querySelector({json.dumps(cite_sel)})?.getAttribute('aria-expanded'),
                hasEnd: panel.textContent.includes('Retention check 24:'),
              }};
            }})()""",
            "key-cite-open",
        )

        await press(help_key)
        await _cdp_poll(devtools, session, "Boolean(document.querySelector('#keys-dialog[open]'))", "keys-open-phone")
        await press(esc_key)
        phone_modal_esc = await _cdp_poll(
            devtools,
            session,
            """(() => !document.querySelector('#keys-dialog[open]') ? ({
              dialogOpen: Boolean(document.querySelector('#keys-dialog[open]')),
              panelId: document.querySelector('.ds-lead .ds-lead-cite')?.getAttribute('data-lead-cite-id') ?? null,
            }) : null)()""",
            "keys-esc-phone",
        )

        await press(esc_key)
        key_cite_closed = await _cdp_poll(
            devtools,
            session,
            f"""(() => !document.querySelector('.ds-lead .ds-lead-cite') ? ({{
              expanded: document.querySelector({json.dumps(cite_sel)})?.getAttribute('aria-expanded'),
              focusedCite: Boolean(document.activeElement?.matches?.({json.dumps(cite_sel)})),
            }}) : null)()""",
            "key-cite-closed",
        )

        await tab_to(link_sel, "tab-link", limit=5)
        await press(enter_key)
        key_link_classic = await wait_classic("key-link")
        await devtools.evaluate("history.back(); true", session)
        await wait_drive_ready("after-key-back")

        await click_inline(link_sel, "pointer-link")
        pointer_link_classic = await wait_classic("pointer-link")
        await devtools.evaluate("history.back(); true", session)
        await wait_drive_ready("after-pointer-back")

        after_back = await devtools.evaluate(
            f"""(() => ({{
              shell: document.documentElement.dataset.shell ?? null,
              question: document.querySelector('.ds-question')?.textContent?.trim() ?? '',
              leadHref: document.querySelector({json.dumps(link_sel)})?.getAttribute('href') ?? '',
              trusted: JSON.parse(sessionStorage.getItem('leadTrusted') || '[]'),
            }}))()""",
            session,
        )

        await devtools.call(
            "Emulation.setDeviceMetricsOverride",
            {"width": 1280, "height": 720, "deviceScaleFactor": 1, "mobile": False},
            session,
        )
        live_url = url.replace("clearCache=1", "clearCache=1&vp=live")
        await devtools.loaded((await devtools.call("Page.navigate", {"url": live_url}, session))["loaderId"])
        await wait_drive_ready("live-desktop")

        await devtools.evaluate("document.querySelector('.ds-switcher .drive-trigger')?.focus(); true", session)
        await tab_to(cite_sel, "live-tab-cite")
        await devtools.evaluate("window.__keptCite = document.activeElement; true", session)

        doc_b_before_a = {
            "title": "Keep weekly archive?",
            "blocks": [
                {
                    "kind": "text",
                    "text": (
                        f"Review {{ruling-10|Beta ceiling}}, {{ruling-9|{long_cite_label}}}, "
                        f"and {{{status_page}|status page}}."
                    ),
                },
                options_block,
            ],
        }
        daemon.submit("decide", d_a, {"replaces": dec_a, "doc": doc_b_before_a})
        channel.flush()
        before_enter = await _cdp_poll(
            devtools,
            session,
            """(() => {
              const btns = [...document.querySelectorAll('.ds-lead .ds-diff [data-lead-cite]')];
              if (btns.length < 2 || btns[0].dataset.leadCite !== 'ruling-10') return null;
              return {
                sameNode: document.activeElement === window.__keptCite,
                activeCite: document.activeElement?.dataset?.leadCite ?? null,
                order: btns.map((b) => b.dataset.leadCite),
                keys: btns.map((b) => b.getAttribute('data-key')),
              };
            })()""",
            "redraw-insert-before-enter",
        )

        await press(enter_key)
        opened_after_redraw = await _cdp_poll(
            devtools,
            session,
            """(() => {
              const panel = document.querySelector('.ds-lead .ds-lead-cite');
              if (!panel) return null;
              return {
                panelId: panel.getAttribute('data-lead-cite-id'),
                hasAlpha: panel.textContent.includes('Retention check 1:'),
                hasBeta: panel.textContent.includes('Batch ceiling override'),
              };
            })()""",
            "enter-opens-focused-a",
        )

        await click_el(".ds-keys-btn", "desktop-keys-btn")
        await _cdp_poll(devtools, session, "Boolean(document.querySelector('#keys-dialog[open]'))", "keys-open-desktop")
        await press(esc_key)
        desktop_modal_esc = await _cdp_poll(
            devtools,
            session,
            """(() => !document.querySelector('#keys-dialog[open]') ? ({
              dialogOpen: Boolean(document.querySelector('#keys-dialog[open]')),
              panelId: document.querySelector('.ds-lead .ds-lead-cite')?.getAttribute('data-lead-cite-id') ?? null,
            }) : null)()""",
            "keys-esc-desktop",
        )

        await devtools.evaluate("document.querySelector('.ds-switcher .drive-trigger')?.focus(); true", session)
        await tab_to(cite_sel, "live-tab-cite-open")
        await devtools.evaluate("window.__keptOpenCite = document.activeElement; true", session)

        doc_c_before_b_a = {
            "title": "Keep weekly archive?",
            "blocks": [
                {
                    "kind": "text",
                    "text": (
                        f"Review {{ruling-11|Gamma quorum}}, {{ruling-10|Beta ceiling}}, "
                        f"{{ruling-9|{long_cite_label}}}, and {{{status_page}|status page}}."
                    ),
                },
                options_block,
            ],
        }
        daemon.submit("decide", d_a, {"replaces": dec_a, "doc": doc_c_before_b_a})
        channel.flush()
        while_open = await _cdp_poll(
            devtools,
            session,
            """(() => {
              const btns = [...document.querySelectorAll('.ds-lead .ds-diff [data-lead-cite]')];
              if (btns.length < 3 || btns[0].dataset.leadCite !== 'ruling-11') return null;
              return {
                sameNode: document.activeElement === window.__keptOpenCite,
                activeCite: document.activeElement?.dataset?.leadCite ?? null,
                panelId: document.querySelector('.ds-lead .ds-lead-cite')?.getAttribute('data-lead-cite-id') ?? null,
                order: btns.map((b) => b.dataset.leadCite),
              };
            })()""",
            "redraw-insert-while-open",
        )

        doc_without_a = {
            "title": "Keep weekly archive?",
            "blocks": [
                {"kind": "text", "text": f"Review {{ruling-10|Beta ceiling}} and {{{status_page}|status page}}."},
                options_block,
            ],
        }
        daemon.submit("decide", d_a, {"replaces": dec_a, "doc": doc_without_a})
        channel.flush()
        after_remove = await _cdp_poll(
            devtools,
            session,
            f"""(async () => {{
              if (document.querySelector({json.dumps(cite_sel)})) return null;
              await {raf2};
              const beta = document.querySelector('[data-lead-cite="ruling-10"]');
              return {{
                hasPanel: Boolean(document.querySelector('.ds-lead .ds-lead-cite')),
                keptConnected: Boolean(window.__keptOpenCite?.isConnected),
                focusedBeta: Boolean(beta && document.activeElement === beta),
                activeTag: document.activeElement?.tagName ?? null,
              }};
            }})()""",
            "redraw-remove-a",
        )
        still_in_lookup = "ruling-9" in web.project(daemon.state, daemon.now(), d_a)["citations"]
        await press(enter_key)
        panel_after_remove_enter = await devtools.evaluate(
            f"(async () => {{ await {raf2}; await new Promise((r) => setTimeout(r, 120)); return Boolean(document.querySelector('.ds-lead .ds-lead-cite')); }})()",
            session,
        )

        return json.dumps(
            {
                "layout": layout,
                "openCheck": open_check,
                "undoCheck": undo_check,
                "closedCheck": closed_check,
                "keyCiteOpen": key_cite_open,
                "phoneModalEsc": phone_modal_esc,
                "keyCiteClosed": key_cite_closed,
                "keyLinkClassic": key_link_classic,
                "pointerLinkClassic": pointer_link_classic,
                "afterBack": after_back,
                "beforeEnter": before_enter,
                "openedAfterRedraw": opened_after_redraw,
                "desktopModalEsc": desktop_modal_esc,
                "whileOpen": while_open,
                "afterRemove": after_remove | {
                    "stillInLookup": still_in_lookup,
                    "panelAfterEnter": panel_after_remove_enter,
                },
            }
        ), b""

    monkeypatch.setattr(picture, "drive", drive_phone_lead)
    try:
        probe, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_a}?drive={d_a}",
            tmp_path / "phone-lead-cite",
            size=(390, 844),
        )
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(probe)
    assert got["layout"]["unclipped"] is True
    assert got["layout"]["overflowX"] is False and got["layout"]["cardOverflowX"] is False
    assert got["layout"]["citeLine"] >= 3 and got["layout"]["linkLine"] >= 3
    assert got["layout"]["citeInside"] is True and got["layout"]["linkInside"] is True
    assert got["openCheck"]["popoverOpen"] is False
    assert got["openCheck"]["expanded"] == "true"
    assert got["openCheck"]["hasStart"] is True and got["openCheck"]["hasEnd"] is True
    assert got["openCheck"]["panelBottom"] <= got["openCheck"]["pickTop"]
    assert got["openCheck"]["pickHit"] is True
    assert got["openCheck"]["overflowX"] is False
    assert got["openCheck"]["pageHref"] == f"/#/page/{status_page}"
    assert got["undoCheck"]["panelOpen"] is True
    assert got["undoCheck"]["panelBottom"] <= got["undoCheck"]["undoTop"]
    assert got["undoCheck"]["undoHit"] is True
    assert got["closedCheck"] == {"expanded": "false", "hasPanel": False}
    assert got["keyCiteOpen"] == {"popoverOpen": False, "expanded": "true", "hasEnd": True}
    assert got["phoneModalEsc"] == {"dialogOpen": False, "panelId": "ruling-9"}
    assert got["keyCiteClosed"] == {"expanded": "false", "focusedCite": True}
    expected_classic = {
        "search": "",
        "hashPath": f"#/page/{status_page}",
        "heading": "Archive status",
        "hasPick": False,
    }
    assert got["keyLinkClassic"] == expected_classic
    assert got["pointerLinkClassic"] == expected_classic
    assert got["afterBack"] == {
        "shell": "drive",
        "question": "Keep weekly archive?",
        "leadHref": f"/#/page/{status_page}",
        "trusted": ["cite-pointer", "cite-key", "link-key", "link-pointer"],
    }
    assert got["beforeEnter"]["sameNode"] is True
    assert got["beforeEnter"]["activeCite"] == "ruling-9"
    assert got["beforeEnter"]["order"] == ["ruling-10", "ruling-9"]
    assert len(set(got["beforeEnter"]["keys"])) == 2 and all(got["beforeEnter"]["keys"])
    assert got["openedAfterRedraw"] == {"panelId": "ruling-9", "hasAlpha": True, "hasBeta": False}
    assert got["desktopModalEsc"] == {"dialogOpen": False, "panelId": "ruling-9"}
    assert got["whileOpen"] == {
        "sameNode": True,
        "activeCite": "ruling-9",
        "panelId": "ruling-9",
        "order": ["ruling-11", "ruling-10", "ruling-9"],
    }
    assert got["afterRemove"] == {
        "hasPanel": False,
        "keptConnected": False,
        "focusedBeta": False,
        "activeTag": "BODY",
        "stillInLookup": True,
        "panelAfterEnter": False,
    }
    assert daemon.state[dec_a].open is True


@pytest.mark.anyio
async def test_drive_shell_hands_off_generated_and_direct_collection_links_to_classic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_265.0)
    daemon.submit("owner.said", "web/da", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})

    daemon.submit("owner.said", "web/db", {"text": "Linden ledger"})
    d_b = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_b, {"question": "route", "lane": "lane-linden", "channel": None})
    daemon.submit("task", d_b, {"brief": "Ledger replay check", "needs": {"node": "work"}})

    daemon.submit("owner.said", "web/dp", {"text": "Hot outage"})
    d_p = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_p, {"question": "route", "lane": "lane-hot", "channel": None, "rank": 1})
    daemon.submit("task", d_p, {"brief": "Mitigate hot outage", "needs": {"node": "work"}})

    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Keep weekly archive?",
                "blocks": [
                    {"kind": "text", "text": "See {lane-linden|Linden workstream} and {lane-hot|Hot priority}."},
                    {"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]},
                ],
            }
        },
    )
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_a,
        {
            "page": f"page-{dec_a}",
            "title": "Keep weekly archive?",
            "blocks": [
                {
                    "kind": "text",
                    "text": "Links: [Linden workstream](#/lane/lane-linden) · [Hot priority](#/priority/lane-hot)",
                }
            ],
        },
    )
    daemon.submit(
        "decide",
        d_b,
        {
            "doc": {
                "title": "Prune cold snapshots?",
                "blocks": [
                    {"kind": "text", "text": "Decide snapshot pruning."},
                    {"kind": "text", "text": "See {lane-linden|Linden workstream} and {lane-hot|Hot priority}."},
                    {"kind": "options", "options": [{"label": "Prune"}, {"label": "Retain"}]},
                ],
            }
        },
    )
    dec_fb = f"dec-{daemon.state.seq}"
    daemon.submit("decision.answered", dec_fb, {"answer": "Prune", "source": "web"})

    assert web.href(daemon.state, "lane-linden") == "#/lane/lane-linden"
    assert web.href(daemon.state, "lane-hot") == "#/priority/lane-hot"
    links_a = web.project(daemon.state, daemon.now(), drive=d_a)["links"]
    assert links_a["lane-linden"] == "#/lane/lane-linden"
    assert links_a["lane-hot"] == "#/priority/lane-hot"

    channel = web.Web(daemon)
    orig_served = web.served
    probe_html = b'<!doctype html><html><body style="margin:0"><iframe id="app" src="about:blank" style="width:1280px;height:720px;border:0"></iframe></body></html>'

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        return (
            (200, picture.response(200, probe_html, "text/html"))
            if path == "/probe.html"
            else orig_served(path, token, accept)
        )

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const dA = {json.dumps(d_a)}, dB = {json.dumps(d_b)}, dP = {json.dumps(d_p)};
      const decA = {json.dumps(dec_a)}, decFb = {json.dumps(dec_fb)};
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument, win = () => frame.contentWindow;
      const hashDrive = () => new URLSearchParams(win().location.hash.split('?')[1] || '').get('drive');
      const waitFor = (pred, label, ms = 8000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}:${{win()?.location?.href ?? ''}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const snapClassic = () => ({{
        search: win().location.search,
        hashPath: win().location.hash.split('?')[0],
        eyebrow: doc().querySelector('#page-heading .eyebrow')?.textContent?.trim() ?? '',
        selectedDrive: doc().querySelector('.drive-link.selected')?.dataset?.drive ?? null,
        hasPick: Boolean(doc().querySelector('.ds-pick-btn, [data-answer]')),
        hasWaitingTitle: (doc().querySelector('#screen')?.textContent ?? '').includes('Keep weekly archive?'),
      }});
      const findCcLink = (route) => doc()?.querySelector('#ds-cc-page')?.shadowRoot?.querySelector(`button.cc-link[data-cc-open="${{route}}"]`);

      // 1. Direct #/lane/<id> and #/priority/<id> URLs with another decision waiting hand off to classic
      frame.src = `/?shell=drive#/lane/lane-linden?drive=${{dA}}`;
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === 'Workstream', 'direct-lane');
      const directLane = snapClassic();

      frame.src = `/?shell=drive#/priority/lane-hot?drive=${{dA}}`;
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === '↗ Priority', 'direct-priority');
      const directPriority = snapClassic();

      // 2. Server-generated inline links use classic hrefs, defer while drafting, then complete handoff
      frame.src = `/?shell=drive&clearCache=1#/item/${{decFb}}?drive=${{dA}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector(`[data-toggle-ask="${{decFb}}"]`) && doc()?.querySelector('.ds-detail-fold > summary'), 'init-inline');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => doc()?.querySelectorAll('a.ds-evidence-link').length === 2, 'inline-links');
      const inlineHrefs = [...doc().querySelectorAll('a.ds-evidence-link')].map((a) => a.getAttribute('href'));

      doc().querySelector(`[data-toggle-ask="${{decFb}}"]`).click();
      await waitFor(() => doc()?.querySelector('#ds-ask-input'), 'open-ask');
      const box = doc().querySelector('#ds-ask-input');
      box.value = 'Check ledger impact';
      box.dispatchEvent(new Event('input', {{ bubbles: true }}));
      [...doc().querySelectorAll('a.ds-evidence-link')].find((a) => a.hash === '#/lane/lane-linden').click();
      await waitFor(() => doc()?.querySelector('[data-deferred-handoff]'), 'lane-draft-notice');
      await new Promise((r) => setTimeout(r, 150));
      const draftDeferred = {{
        shell: doc()?.documentElement?.dataset?.shell ?? null,
        draft: doc()?.querySelector('#ds-ask-input')?.value ?? '',
        newTabHref: doc()?.querySelector('[data-handoff-new-tab]')?.getAttribute('href') ?? '',
      }};
      const clearBox = doc().querySelector('#ds-ask-input');
      clearBox.focus();
      clearBox.value = '';
      clearBox.dispatchEvent(new Event('input', {{ bubbles: true }}));
      clearBox.blur();
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === 'Workstream' && doc()?.querySelector('.drive-link.selected'), 'lane-after-clear');
      const laneAfterClear = snapClassic();

      // 3. Safe click on server-generated #/priority/<id> link opens classic and Back returns to drive-shell
      frame.src = `/?shell=drive&clearCache=1#/item/${{decFb}}?drive=${{dA}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-detail-fold > summary'), 'init-prio-click');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => [...doc().querySelectorAll('a.ds-evidence-link')].some((a) => a.hash === '#/priority/lane-hot'), 'prio-link');
      [...doc().querySelectorAll('a.ds-evidence-link')].find((a) => a.hash === '#/priority/lane-hot').click();
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === '↗ Priority' && doc()?.querySelector('.drive-link.selected'), 'prio-click');
      const priorityClick = snapClassic();
      win().history.back();
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-question')?.textContent?.includes('Prune cold snapshots?'), 'prio-back');
      const afterBack = {{
        shell: doc()?.documentElement?.dataset?.shell ?? null,
        hashDrive: hashDrive(),
      }};

      // 4. cc-open collection link on waiting decision opens classic without unrelated Pick controls
      frame.src = `/?shell=drive&clearCache=1#/queue/${{decA}}?drive=${{dA}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-detail-fold > summary'), 'init-cc-lane');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findCcLink('#/lane/lane-linden')), 'cc-lane-link');
      findCcLink('#/lane/lane-linden').click();
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === 'Workstream' && doc()?.querySelector('.drive-link.selected'), 'cc-lane-classic');
      const ccLaneClick = snapClassic();

      document.documentElement.dataset.probe = JSON.stringify({{
        directLane, directPriority, inlineHrefs, draftDeferred, laneAfterClear, priorityClick, afterBack, ccLaneClick,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(
            f"{base}probe.html", tmp_path / "collection-links", size=(1280, 720), wait=wait_js
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["directLane"] == {
        "search": "",
        "hashPath": "#/lane/lane-linden",
        "eyebrow": "Workstream",
        "selectedDrive": d_a,
        "hasPick": False,
        "hasWaitingTitle": False,
    }
    assert got["directPriority"] == {
        "search": "",
        "hashPath": "#/priority/lane-hot",
        "eyebrow": "↗ Priority",
        "selectedDrive": d_a,
        "hasPick": False,
        "hasWaitingTitle": False,
    }
    assert got["inlineHrefs"] == ["/#/lane/lane-linden", "/#/priority/lane-hot"]
    assert got["draftDeferred"] == {
        "shell": "drive",
        "draft": "Check ledger impact",
        "newTabHref": "/#/lane/lane-linden",
    }
    assert got["laneAfterClear"] == {
        "search": "",
        "hashPath": "#/lane/lane-linden",
        "eyebrow": "Workstream",
        "selectedDrive": d_b,
        "hasPick": False,
        "hasWaitingTitle": False,
    }
    assert got["priorityClick"] == {
        "search": "",
        "hashPath": "#/priority/lane-hot",
        "eyebrow": "↗ Priority",
        "selectedDrive": d_p,
        "hasPick": False,
        "hasWaitingTitle": False,
    }
    assert got["afterBack"] == {"shell": "drive", "hashDrive": d_a}
    assert got["ccLaneClick"] == {
        "search": "",
        "hashPath": "#/lane/lane-linden",
        "eyebrow": "Workstream",
        "selectedDrive": d_b,
        "hasPick": False,
        "hasWaitingTitle": False,
    }


@pytest.mark.anyio
async def test_drive_shell_handles_cc_page_citations_and_lane_item_aliases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_275.0)
    daemon.submit("owner.said", "web/cedar", {"text": "Cedar harvest"})
    d_c = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_c, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_c, {"brief": "Measure cedar batch", "needs": {"node": "work"}})
    task_c = next(t.id for t in daemon.state.of(Task) if t.ask == d_c)
    run_c = next(r.id for r in daemon.state.of(Run) if r.about == task_c)

    daemon.submit("owner.said", "web/orchard", {"text": "Orchard harvest"})
    d_o = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_o, {"question": "route", "lane": "lane-orchard", "channel": None})
    daemon.submit("task", d_o, {"brief": "Measure orchard batch", "needs": {"node": "work"}})

    daemon.submit("owner.said", "web/quill", {"text": "Quill outage"})
    d_q = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_q, {"question": "route", "lane": "lane-quill", "channel": None, "rank": 1})
    daemon.submit("task", d_q, {"brief": "Stabilize quill queue", "needs": {"node": "work"}})

    daemon.submit(
        "decide",
        d_c,
        {
            "doc": {
                "title": "Archive cedar logs?",
                "blocks": [{"kind": "options", "options": [{"label": "Archive"}, {"label": "Keep"}]}],
            }
        },
    )
    dec_p = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_p,
        {
            "page": f"page-{dec_p}",
            "title": "Archive cedar logs?",
            "blocks": [{"kind": "text", "text": "Cedar archive evidence."}],
        },
    )

    daemon.submit(
        "decide",
        d_c,
        {
            "doc": {
                "title": "Keep cedar cap?",
                "blocks": [
                    {"kind": "text", "text": "Compare with {lane-orchard|Orchard lane}."},
                    {"kind": "options", "options": [{"label": "Keep cap"}, {"label": "Raise cap"}]},
                ],
            }
        },
    )
    dec_c = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_c,
        {
            "page": f"page-{dec_c}",
            "title": "Keep cedar cap?",
            "blocks": [
                {
                    "kind": "text",
                    "text": (
                        "Refs: {ruling-8|Standing ceiling} · {lane-orchard/RL001|Orchard RL001} · "
                        "{lane-orchard|Orchard lane} · {lane-quill|Quill priority} · "
                        f"{{page-{dec_p}|Archive evidence}}"
                    ),
                },
                {"kind": "tasks", "scope": f"ask:{d_c}"},
            ],
        },
    )
    produced_url = "https://github.com/o/docs/blob/def456/context/lane-cedar/RS001.md"
    daemon.finish(
        daemon.state.put(
            Ruling(
                id="ruling-8",
                wait=None,
                words="Keep batch ceiling under 50.",
                scope="orchard-cap",
                at=1_700_000_100.0,
                source="note-8",
            ),
            Ruling(
                id="ruling-lane-orchard/RL001",
                wait=None,
                words="Record RL001 keeps orchard batch bounded.",
                scope="lane-orchard",
                at=1_700_000_120.0,
            ),
            Record(
                id="lane-orchard/RL001",
                wait=None,
                kind="ruling",
                path="context/lane-orchard/RL001.md",
                title="Orchard batch bound",
                status="ruled",
                repo="o/docs",
                commit="abc123",
            ),
            Record(
                id="lane-cedar/RS001",
                wait=None,
                kind="research",
                path="context/lane-cedar/RS001.md",
                title="Cedar benchmark report",
                status="open",
                repo="o/docs",
                commit="def456",
                run=run_c,
            ),
        )
    )

    channel = web.Web(daemon)
    orig_served = web.served
    probe_html = b'<!doctype html><html><body style="margin:0"><iframe id="app" src="about:blank" style="width:1280px;height:720px;border:0"></iframe></body></html>'

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        return (
            (200, picture.response(200, probe_html, "text/html"))
            if path == "/probe.html"
            else orig_served(path, token, accept)
        )

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const dC = {json.dumps(d_c)}, dO = {json.dumps(d_o)}, dQ = {json.dumps(d_q)};
      const decC = {json.dumps(dec_c)}, decP = {json.dumps(dec_p)}, producedUrl = {json.dumps(produced_url)};
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument, win = () => frame.contentWindow;
      const waitFor = (pred, label, ms = 8000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}:${{win()?.location?.href ?? ''}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const findCcLink = (route) => doc()?.querySelector('#ds-cc-page')?.shadowRoot?.querySelector(`button.cc-link[data-cc-open="${{route}}"]`);
      const snapClassic = () => ({{
        search: win().location.search,
        hashPath: win().location.hash.split('?')[0],
        eyebrow: doc().querySelector('#page-heading .eyebrow')?.textContent?.trim() ?? '',
        selectedDrive: doc().querySelector('.drive-link.selected')?.dataset?.drive ?? null,
        hasPick: Boolean(doc().querySelector('.ds-pick-btn, [data-answer]')),
        hasWaitingTitle: (doc().querySelector('#screen')?.textContent ?? '').includes('Keep cedar cap?'),
      }});
      const snapShellCite = () => ({{
        search: win().location.search,
        hashPath: win().location.hash.split('?')[0],
        citeId: doc().querySelector('#main [data-citation-id]')?.dataset?.citationId ?? null,
        text: doc().querySelector('#main')?.textContent?.trim() ?? '',
        ghHref: doc().querySelector('#main .cite-ext')?.getAttribute('href') ?? '',
        hasPick: Boolean(doc().querySelector('.ds-pick-btn, [data-answer]')),
        stuckOpening: (doc().querySelector('#main')?.textContent ?? '').includes('Opening decision'),
      }});
      const snapPageDec = () => ({{
        question: doc().querySelector('.ds-question')?.textContent?.trim() ?? '',
        detailOpen: Boolean(doc().querySelector('.ds-detail-fold')?.open),
      }});

      // 1. Real cc-page citation clicks open in-shell popover without navigation or draft loss
      frame.src = `/?shell=drive&clearCache=1#/queue/${{decC}}?drive=${{dC}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-detail-fold > summary'), 'init');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => (
        Boolean(findCcLink('#/item/ruling-8'))
        && Boolean(findCcLink('#/item/lane-orchard%2FRL001'))
        && Boolean(findCcLink('#/item/lane-orchard'))
        && Boolean(findCcLink('#/item/lane-quill'))
        && Boolean(findCcLink(`#/item/page-${{decP}}`))
        && Boolean(findCcLink(producedUrl))
      ), 'cc-links');

      doc().querySelector(`[data-toggle-ask="${{decC}}"]`).click();
      await waitFor(() => doc()?.querySelector('#ds-ask-input'), 'open-ask');
      const box = doc().querySelector('#ds-ask-input');
      box.value = 'Check ceiling';
      box.dispatchEvent(new Event('input', {{ bubbles: true }}));

      const opened = [];
      win().open = (...args) => {{ opened.push(args); return null; }};
      findCcLink(producedUrl).click();
      for (const blocked of ['https://example.slack.com/archives/C1/p1', 'javascript:alert(1)']) {{
        doc().querySelector('#ds-cc-page').dispatchEvent(new CustomEvent('cc-open', {{ bubbles: true, composed: true, detail: {{ route: blocked }} }}));
      }}

      findCcLink('#/item/ruling-8').click();
      await waitFor(() => doc()?.querySelector('#cite-popover:not([hidden])'), 'ruling-pop');
      const rulingClick = {{
        search: win().location.search,
        hashPath: win().location.hash.split('?')[0],
        popText: doc().querySelector('#cite-popover')?.textContent?.trim() ?? '',
        draft: doc().querySelector('#ds-ask-input')?.value ?? '',
        hasNotice: Boolean(doc().querySelector('[data-deferred-handoff]')),
      }};

      findCcLink('#/item/lane-orchard%2FRL001').click();
      await waitFor(() => (doc().querySelector('#cite-popover:not([hidden])')?.textContent ?? '').includes('Record RL001'), 'record-pop');
      const recordClick = {{
        search: win().location.search,
        hashPath: win().location.hash.split('?')[0],
        popText: doc().querySelector('#cite-popover')?.textContent?.trim() ?? '',
        ghHref: doc().querySelector('#cite-popover .cite-ext')?.getAttribute('href') ?? '',
        draft: doc().querySelector('#ds-ask-input')?.value ?? '',
      }};
      doc().body.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'Escape', bubbles: true, cancelable: true }}));
      await waitFor(() => Boolean(doc()?.querySelector('#cite-popover')?.hidden), 'pop-closed');

      // 2. Real cc-page lane item alias clicks resolve by metadata, guard draft, then hand off
      findCcLink('#/item/lane-quill').click();
      await waitFor(() => doc()?.querySelector('[data-deferred-handoff]'), 'quill-deferred');
      const quillDeferred = {{
        shell: doc()?.documentElement?.dataset?.shell ?? null,
        draft: doc().querySelector('#ds-ask-input')?.value ?? '',
        newTabHref: doc().querySelector('[data-handoff-new-tab]')?.getAttribute('href') ?? '',
      }};
      const clearBox = doc().querySelector('#ds-ask-input');
      clearBox.focus();
      clearBox.value = '';
      clearBox.dispatchEvent(new Event('input', {{ bubbles: true }}));
      clearBox.blur();
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === '↗ Priority' && doc()?.querySelector('.drive-link.selected'), 'quill-handoff');
      const quillClick = snapClassic();

      frame.src = `/?shell=drive&clearCache=1#/queue/${{decC}}?drive=${{dC}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-detail-fold > summary'), 'reinit');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findCcLink('#/item/lane-orchard')), 'orchard-link');
      findCcLink('#/item/lane-orchard').click();
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === 'Workstream' && doc()?.querySelector('.drive-link.selected'), 'orchard-handoff');
      const orchardClick = snapClassic();
      win().history.back();
      await waitFor(() => win().location.search.includes('shell=drive') && (doc().querySelector('.ds-question')?.textContent ?? '').includes('Keep cedar cap?'), 'orchard-back');
      const afterBack = {{ shell: doc()?.documentElement?.dataset?.shell ?? null }};

      // 3. Direct hashes for all four observed links (no unrelated Pick or stuck Opening decision)
      frame.src = '/?shell=drive&clearCache=1#/item/ruling-8';
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('#main [data-citation-id="ruling-8"]'), 'direct-ruling');
      const directRuling = snapShellCite();

      frame.src = `/?shell=drive&clearCache=1#/item/lane-orchard%2FRL001?drive=${{dC}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('#main [data-citation-id="lane-orchard/RL001"]'), 'direct-record');
      const directRecord = snapShellCite();

      frame.src = '/?shell=drive&clearCache=1#/item/lane-orchard';
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === 'Workstream' && doc()?.querySelector('.drive-link.selected'), 'direct-orchard');
      const directOrchard = snapClassic();

      frame.src = `/?shell=drive&clearCache=1#/item/lane-quill?drive=${{dC}}`;
      await waitFor(() => win().location.search === '' && doc()?.querySelector('#screen .scope-page') && doc()?.querySelector('#page-heading .eyebrow')?.textContent?.trim() === '↗ Priority' && doc()?.querySelector('.drive-link.selected'), 'direct-quill');
      const directQuill = snapClassic();

      // 4. Inline {{page-dec-*|…}} opens #/item/page-dec-* and renders the named page on click and reload
      frame.src = `/?shell=drive&clearCache=1#/queue/${{decC}}?drive=${{dC}}`;
      await waitFor(() => win().location.search.includes('shell=drive') && doc()?.querySelector('.ds-detail-fold > summary'), 'init-page-dec');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findCcLink(`#/item/page-${{decP}}`)), 'page-dec-link');
      findCcLink(`#/item/page-${{decP}}`).click();
      await waitFor(() => (
        win().location.hash.split('?')[0] === `#/item/page-${{decP}}`
        && (doc()?.querySelector('#ds-cc-page')?.shadowRoot?.textContent ?? '').includes('Cedar archive evidence.')
      ), 'page-dec-click');
      const pageDecClick = snapPageDec();

      frame.src = 'about:blank';
      await waitFor(() => win().location.href === 'about:blank', 'page-dec-blank');
      frame.src = `/?shell=drive&clearCache=1#/item/page-${{decP}}`;
      await waitFor(() => (
        win().location.search.includes('shell=drive')
        && (doc()?.querySelector('#ds-cc-page')?.shadowRoot?.textContent ?? '').includes('Cedar archive evidence.')
      ), 'page-dec-reload');
      const pageDecReload = snapPageDec();

      document.documentElement.dataset.probe = JSON.stringify({{
        opened, rulingClick, recordClick, quillDeferred, quillClick, orchardClick, afterBack,
        directRuling, directRecord, directOrchard, directQuill, pageDecClick, pageDecReload,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "citation-open", size=(1280, 720), wait=wait_js)
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["opened"] == [[produced_url, "_blank", "noopener,noreferrer"]]
    assert "shell=drive" in got["rulingClick"]["search"]
    assert got["rulingClick"]["hashPath"] == f"#/queue/{dec_c}"
    assert "Keep batch ceiling under 50." in got["rulingClick"]["popText"]
    assert "orchard-cap" in got["rulingClick"]["popText"]
    assert got["rulingClick"]["draft"] == "Check ceiling" and got["rulingClick"]["hasNotice"] is False
    assert "shell=drive" in got["recordClick"]["search"]
    assert got["recordClick"]["hashPath"] == f"#/queue/{dec_c}"
    assert "Record RL001 keeps orchard batch bounded." in got["recordClick"]["popText"]
    assert got["recordClick"]["ghHref"] == "https://github.com/o/docs/blob/abc123/context/lane-orchard/RL001.md"
    assert got["recordClick"]["draft"] == "Check ceiling"
    assert got["quillDeferred"] == {"shell": "drive", "draft": "Check ceiling", "newTabHref": "/#/priority/lane-quill"}
    assert got["quillClick"] == {
        "search": "",
        "hashPath": "#/priority/lane-quill",
        "eyebrow": "↗ Priority",
        "selectedDrive": d_q,
        "hasPick": False,
        "hasWaitingTitle": False,
    }
    assert got["orchardClick"] == {
        "search": "",
        "hashPath": "#/lane/lane-orchard",
        "eyebrow": "Workstream",
        "selectedDrive": d_o,
        "hasPick": False,
        "hasWaitingTitle": False,
    }
    assert got["afterBack"] == {"shell": "drive"}
    assert "shell=drive" in got["directRuling"]["search"] and got["directRuling"]["hashPath"] == "#/item/ruling-8"
    assert got["directRuling"]["citeId"] == "ruling-8" and "Keep batch ceiling under 50." in got["directRuling"]["text"]
    assert got["directRuling"]["hasPick"] is False and got["directRuling"]["stuckOpening"] is False
    assert "shell=drive" in got["directRecord"]["search"] and got["directRecord"]["citeId"] == "lane-orchard/RL001"
    assert "Record RL001 keeps orchard batch bounded." in got["directRecord"]["text"]
    assert got["directRecord"]["ghHref"] == "https://github.com/o/docs/blob/abc123/context/lane-orchard/RL001.md"
    assert got["directRecord"]["hasPick"] is False and got["directRecord"]["stuckOpening"] is False
    assert got["directOrchard"] == {
        "search": "",
        "hashPath": "#/lane/lane-orchard",
        "eyebrow": "Workstream",
        "selectedDrive": d_o,
        "hasPick": False,
        "hasWaitingTitle": False,
    }
    assert got["directQuill"] == {
        "search": "",
        "hashPath": "#/priority/lane-quill",
        "eyebrow": "↗ Priority",
        "selectedDrive": d_c,
        "hasPick": False,
        "hasWaitingTitle": False,
    }
    for snap in (got["pageDecClick"], got["pageDecReload"]):
        assert snap == {"question": "Archive cedar logs?", "detailOpen": True}


@pytest.mark.anyio
async def test_drive_shell_typed_generic_page_hash_keeps_draft_and_cancels_on_dismiss_or_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_270.0)
    daemon.submit("owner.said", "web/da", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit("page", d_a, {"title": "Outage report", "blocks": [{"kind": "text", "text": "Root cause details."}]})
    generic_page = f"page-{daemon.state.seq}"
    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Keep weekly archive?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]}],
            }
        },
    )
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Rotate archive keys?",
                "blocks": [{"kind": "options", "options": [{"label": "Rotate"}, {"label": "Keep"}]}],
            }
        },
    )

    channel = web.Web(daemon)
    orig_served = web.served
    probe_html = b'<!doctype html><html><body style="margin:0"><iframe id="app" src="about:blank" style="width:1280px;height:720px;border:0"></iframe></body></html>'

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        return orig_served(path, token, accept)

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const dA = {json.dumps(d_a)}, decA = {json.dumps(dec_a)}, genericPage = {json.dumps(generic_page)};
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument, win = () => frame.contentWindow;
      const waitFor = (pred, label, ms = 8000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}:${{win()?.location?.href ?? ''}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const snap = () => ({{
        shell: doc()?.documentElement?.dataset?.shell ?? null,
        hash: win().location.hash,
        question: doc()?.querySelector('.ds-question')?.textContent?.trim() ?? '',
        empty: Boolean(doc()?.querySelector('.ds-empty-card')),
        waiting: doc()?.querySelector('.ds-nav-count')?.textContent?.trim() ?? '',
        draft: doc()?.querySelector('#ds-ask-input')?.value ?? '',
        draftVisible: (doc()?.querySelector('#ds-ask-input')?.getBoundingClientRect()?.height ?? 0) > 0,
        banner: Boolean(doc()?.querySelector('[data-deferred-handoff]')),
      }});

      frame.src = `/?shell=drive&clearCache=1#/queue/${{decA}}?drive=${{dA}}`;
      await waitFor(() => doc()?.querySelector('.ds-nav-count')?.textContent?.trim() === '2' && doc()?.querySelector(`[data-toggle-ask="${{decA}}"]`), 'init');
      doc().querySelector(`[data-toggle-ask="${{decA}}"]`).click();
      await waitFor(() => doc()?.querySelector('#ds-ask-input'), 'open-ask');
      const box = doc().querySelector('#ds-ask-input');
      box.value = 'Hold before switching';
      box.dispatchEvent(new Event('input', {{ bubbles: true }}));

      win().location.hash = `#/page/${{genericPage}}`;
      await waitFor(() => doc()?.querySelector('[data-deferred-handoff]'), 'blocked-banner');
      await new Promise((r) => setTimeout(r, 150));
      const blocked = snap();

      doc().querySelector('[data-dismiss-handoff]').click();
      await waitFor(() => !doc()?.querySelector('[data-deferred-handoff]'), 'dismissed');
      await new Promise((r) => setTimeout(r, 150));
      const afterDismiss = snap();

      win().history.back();
      await new Promise((r) => setTimeout(r, 150));
      const boxAfterBack = doc().querySelector('#ds-ask-input');
      boxAfterBack.focus();
      boxAfterBack.value = '';
      boxAfterBack.dispatchEvent(new Event('input', {{ bubbles: true }}));
      boxAfterBack.blur();
      await new Promise((r) => setTimeout(r, 200));
      const afterDismissBackClear = snap();

      const box2 = doc().querySelector('#ds-ask-input');
      box2.focus();
      box2.value = 'Second unsent draft';
      box2.dispatchEvent(new Event('input', {{ bubbles: true }}));
      win().location.hash = `#/page/${{genericPage}}`;
      await waitFor(() => doc()?.querySelector('[data-deferred-handoff]'), 'blocked-banner-2');
      win().history.back();
      await waitFor(() => !doc()?.querySelector('[data-deferred-handoff]'), 'back-canceled');
      const box3 = doc().querySelector('#ds-ask-input');
      box3.focus();
      box3.value = '';
      box3.dispatchEvent(new Event('input', {{ bubbles: true }}));
      box3.blur();
      await new Promise((r) => setTimeout(r, 200));
      const afterDirectBackClear = snap();

      document.documentElement.dataset.probe = JSON.stringify({{
        blocked, afterDismiss, afterDismissBackClear, afterDirectBackClear,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "hash-cancel", size=(1280, 720), wait=wait_js)
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    expected_hash = f"#/queue/{dec_a}?drive={d_a}"
    assert got["blocked"] == {
        "shell": "drive",
        "hash": f"#/page/{generic_page}",
        "question": "Keep weekly archive?",
        "empty": False,
        "waiting": "2",
        "draft": "Hold before switching",
        "draftVisible": True,
        "banner": True,
    }
    assert got["afterDismiss"] == {
        "shell": "drive",
        "hash": expected_hash,
        "question": "Keep weekly archive?",
        "empty": False,
        "waiting": "2",
        "draft": "Hold before switching",
        "draftVisible": True,
        "banner": False,
    }
    assert got["afterDismissBackClear"] == {
        "shell": "drive",
        "hash": expected_hash,
        "question": "Keep weekly archive?",
        "empty": False,
        "waiting": "2",
        "draft": "",
        "draftVisible": True,
        "banner": False,
    }
    assert got["afterDirectBackClear"] == {
        "shell": "drive",
        "hash": expected_hash,
        "question": "Keep weekly archive?",
        "empty": False,
        "waiting": "2",
        "draft": "",
        "draftVisible": True,
        "banner": False,
    }


def test_assets_version_changes_for_each_preview_asset_edit(tmp_path: Path) -> None:
    site = tmp_path / "site"
    shutil.copytree(web.SITE, site)
    probe = (
        "import importlib, sys; from pathlib import Path; "
        "import cc_unichat.picture as p, cc_unichat.web as w; "
        "p.SITE = Path(sys.argv[1]); print(importlib.reload(w).ASSETS)"
    )

    def version() -> str:
        return subprocess.run(
            [sys.executable, "-c", probe, str(site)], text=True, capture_output=True, check=True
        ).stdout.strip()

    base = version()
    assert base == web.ASSETS
    for name in ("drive-shell.js", "drive-shell.css", "applet-preview.js"):
        target = site / name
        orig = target.read_text()
        target.write_text(f"{orig}\n/* probe */\n")
        try:
            assert version() != base, f"ASSETS unchanged after editing {name}"
        finally:
            target.write_text(orig)


@pytest.mark.anyio
async def test_drive_shell_defers_asset_reload_for_unsent_ask_draft_until_sent_or_cleared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = 1_700_000_300.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Replay crash benchmark", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [
                    {"kind": "options", "options": [{"label": "Keep single"}, {"label": "Allow overlap"}]},
                ],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_served, orig_act, orig_stream = web.served, channel.act, channel.stream
    streams: list[asyncio.StreamWriter] = []
    act_posts: list[str] = []
    hold_act, act_started, release_act = asyncio.Event(), asyncio.Event(), asyncio.Event()
    v2, v3, v4 = f"{web.ASSETS}-v2", f"{web.ASSETS}-v3", f"{web.ASSETS}-v4"
    probe_html = (
        f'<!doctype html><html><body style="margin:0">'
        f'<iframe id="app" src="/?shell=drive&clearCache=1#/queue/{dec1}?drive={d1}" '
        f'style="width:1280px;height:720px;border:0"></iframe></body></html>'
    ).encode()

    def close_streams() -> None:
        for writer in list(streams):
            writer.close()
        streams.clear()

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/upgrade-v2":
            monkeypatch.setattr(web, "ASSETS", v2)
            close_streams()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/upgrade-v3":
            monkeypatch.setattr(web, "ASSETS", v3)
            close_streams()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/upgrade-v4":
            monkeypatch.setattr(web, "ASSETS", v4)
            close_streams()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/reconnect":
            close_streams()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/hold-act":
            release_act.clear()
            act_started.clear()
            hold_act.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/act-started":
            return 200, picture.response(200, b"1" if act_started.is_set() else b"0", "text/plain")
        if path == "/test/release-act":
            release_act.set()
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    async def wrapped_act(body: dict[str, str], allowed: bool) -> tuple[int, bytes]:
        act_posts.append(body["action"])
        if hold_act.is_set() and not release_act.is_set():
            act_started.set()
            await release_act.wait()
        reply = await orig_act(body, allowed)
        channel.flush()
        return reply

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(channel, "act", wrapped_act)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const d1 = {json.dumps(d1)}, dec1 = {json.dumps(dec1)};
      const v2 = {json.dumps(v2)}, v3 = {json.dumps(v3)}, v4 = {json.dumps(v4)};
      const cacheKey = `ccu:drive-shell:v1:live:${{d1}}`;
      const frame = document.getElementById('app');
      let loads = 1;
      frame.addEventListener('load', () => {{ loads += 1; }});
      const doc = () => frame.contentDocument;
      const win = () => frame.contentWindow;
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const cachedAt = () => {{
        try {{ return JSON.parse(win().localStorage.getItem(cacheKey) || 'null')?.cachedAt ?? 0; }} catch {{ return 0; }}
      }};
      const waitFor = (pred, label, ms = 10000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}:loads=${{loads}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});

      await waitFor(() => Boolean(doc()?.querySelector(`[data-toggle-ask="${{dec1}}"]`)) && cachedAt() > 0, 'init');
      doc().querySelector(`[data-toggle-ask="${{dec1}}"]`).click();
      await waitFor(() => Boolean(doc()?.querySelector('#ds-ask-input')), 'open-ask');
      const box = doc().querySelector('#ds-ask-input');
      box.focus();
      box.value = 'Check latency before rolling';
      box.dispatchEvent(new Event('input', {{ bubbles: true }}));

      await new Promise((r) => setTimeout(r, 15));
      const beforeFocused = cachedAt();
      await fetch('/test/upgrade-v2');
      await waitFor(() => loads > 1 || cachedAt() > beforeFocused, 'focused-upgrade');
      await raf2();
      const focused = {{ loads, draft: doc().querySelector('#ds-ask-input')?.value ?? '' }};
      if (loads !== 1) {{
        document.documentElement.dataset.probe = JSON.stringify({{ focused }});
        return;
      }}

      doc().querySelector('#ds-ask-input').blur();
      await raf2();
      await new Promise((r) => setTimeout(r, 15));
      const beforeBlurred = cachedAt();
      await fetch('/test/reconnect');
      await waitFor(() => loads > 1 || cachedAt() > beforeBlurred, 'blurred-reconnect');
      await raf2();
      const blurred = {{ loads, draft: doc().querySelector('#ds-ask-input')?.value ?? '' }};
      if (loads !== 1) {{
        document.documentElement.dataset.probe = JSON.stringify({{ focused, blurred }});
        return;
      }}

      const clearBox = doc().querySelector('#ds-ask-input');
      clearBox.focus();
      clearBox.value = '';
      clearBox.dispatchEvent(new Event('input', {{ bubbles: true }}));
      clearBox.blur();
      await waitFor(() => loads === 2 && doc()?.querySelector('meta[name=ccu-assets]')?.content === v2 && Boolean(doc()?.querySelector(`[data-toggle-ask="${{dec1}}"]`)) && cachedAt() > 0, 'after-clear');
      const afterClear = {{ loads, assets: doc().querySelector('meta[name=ccu-assets]')?.content ?? '' }};

      doc().querySelector(`[data-toggle-ask="${{dec1}}"]`).click();
      await waitFor(() => Boolean(doc()?.querySelector('#ds-ask-input')), 'open-ask-2');
      const sendBox = doc().querySelector('#ds-ask-input');
      sendBox.focus();
      sendBox.value = 'Ship after canary?';
      sendBox.dispatchEvent(new Event('input', {{ bubbles: true }}));
      sendBox.blur();
      await new Promise((r) => setTimeout(r, 15));
      const beforeSendUpgrade = cachedAt();
      await fetch('/test/upgrade-v3');
      await waitFor(() => loads > 2 || cachedAt() > beforeSendUpgrade, 'send-upgrade');
      await raf2();
      const beforeSend = {{ loads, draft: doc().querySelector('#ds-ask-input')?.value ?? '' }};
      doc().querySelector('.ask-form button[type="submit"]').click();
      await waitFor(() => loads === 3 && doc()?.querySelector('meta[name=ccu-assets]')?.content === v3 && Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`)) && cachedAt() > 0, 'after-send');
      const afterSend = {{ loads, assets: doc().querySelector('meta[name=ccu-assets]')?.content ?? '' }};

      await fetch('/test/hold-act');
      doc().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(async () => (await (await fetch('/test/act-started')).text()) === '1', 'act-started');
      await new Promise((r) => setTimeout(r, 15));
      const beforeHeldUpgrade = cachedAt();
      await fetch('/test/upgrade-v4');
      await waitFor(() => loads > 3 || cachedAt() > beforeHeldUpgrade, 'held-upgrade');
      await raf2();
      const whileHeld = {{ loads }};
      await fetch('/test/release-act');
      await waitFor(() => loads === 4 && doc()?.querySelector('meta[name=ccu-assets]')?.content === v4, 'after-release');
      const afterRelease = {{ loads, assets: doc().querySelector('meta[name=ccu-assets]')?.content ?? '' }};

      document.documentElement.dataset.probe = JSON.stringify({{
        focused, blurred, afterClear, beforeSend, afterSend, whileHeld, afterRelease,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "draft-reload", size=(1280, 720), wait=wait_js)
    finally:
        release_act.set()
        close_streams()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["focused"] == {"loads": 1, "draft": "Check latency before rolling"}
    assert got["blurred"] == {"loads": 1, "draft": "Check latency before rolling"}
    assert got["afterClear"] == {"loads": 2, "assets": v2}
    assert got["beforeSend"] == {"loads": 2, "draft": "Ship after canary?"}
    assert got["afterSend"] == {"loads": 3, "assets": v3}
    assert got["whileHeld"] == {"loads": 3}
    assert got["afterRelease"] == {"loads": 4, "assets": v4}
    assert len([a for a in act_posts if a.startswith("ask:")]) == 1
    assert [a for a in act_posts if a.startswith("answer:")] == [f"answer:{dec1}"]
    assert daemon.state[dec1].answer == "Keep single"


@pytest.mark.anyio
async def test_drive_shell_uncertain_answer_rechecks_without_duplicating_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = 1_700_000_400.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Replay crash benchmark", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [
                    {"kind": "options", "options": [{"label": "Keep single"}, {"label": "Allow overlap"}]},
                ],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_served, orig_stream = web.served, channel.stream
    streams: list[asyncio.StreamWriter] = []
    act_attempts = 0
    item_fetches = 0
    drop_next_act = False
    drop_next_item = False
    probe_html = (
        f'<!doctype html><html><body style="margin:0">'
        f'<iframe id="app" src="/?shell=drive&clearCache=1#/queue/{dec1}?drive={d1}" '
        f'style="width:1280px;height:720px;border:0"></iframe></body></html>'
    ).encode()

    class ReplayReader:
        def __init__(self, prefix: bytes, inner: asyncio.StreamReader) -> None:
            self.buf, self.inner = prefix, inner

        async def readuntil(self, sep: bytes = b"\n") -> bytes:
            if self.buf:
                out, self.buf = self.buf, b""
                return out
            return await self.inner.readuntil(sep)

        def __getattr__(self, name: str) -> Any:
            return getattr(self.inner, name)

    async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal act_attempts, item_fetches, drop_next_act, drop_next_item
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except (ConnectionError, asyncio.IncompleteReadError):
            writer.close()
            return
        lines = head.decode("latin-1").split("\r\n")
        first = lines[0]
        if first.startswith("POST /act "):
            act_attempts += 1
            if drop_next_act:
                drop_next_act = False
                headers = {
                    k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in lines[1:] if line)
                }
                await reader.readexactly(int(headers.get("content-length", "0")))
                writer.close()
                for s in list(streams):
                    s.close()
                streams.clear()
                return
        if first.startswith(f"GET /api/item/{dec1} "):
            item_fetches += 1
            if drop_next_item:
                drop_next_item = False
                writer.close()
                return
        await channel.handle(ReplayReader(head, reader), writer, True)

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        nonlocal drop_next_act, drop_next_item
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/arm-restart-drop":
            drop_next_act = True
            drop_next_item = True
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/counts":
            body = json.dumps({"acts": act_attempts, "items": item_fetches, "open": daemon.state[dec1].open}).encode()
            return 200, picture.response(200, body)
        if path == "/test/record-authoritative":
            daemon.submit("decision.answered", dec1, {"answer": "Keep single", "source": "slack"})
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(handle_conn, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const d1 = {json.dumps(d1)}, dec1 = {json.dumps(dec1)};
      const cacheKey = `ccu:drive-shell:v1:live:${{d1}}`;
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument;
      const win = () => frame.contentWindow;
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const cachedAt = () => {{
        try {{ return JSON.parse(win().localStorage.getItem(cacheKey) || 'null')?.cachedAt ?? 0; }} catch {{ return 0; }}
      }};
      const counts = async () => (await fetch('/test/counts')).json();
      const waitFor = (pred, label, ms = 10000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});

      await waitFor(() => Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`)) && cachedAt() > 0, 'init');
      await fetch('/test/arm-restart-drop');
      await new Promise((r) => setTimeout(r, 15));
      const beforeDrop = cachedAt();
      doc().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(() => cachedAt() > beforeDrop, 'reconnect-after-drop');
      await raf2();

      const snap = () => ({{
        receipt: doc().querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '',
        primary: doc().querySelector('.ds-pick-btn')?.textContent?.trim() ?? '',
        hasRecheck: Boolean(doc().querySelector(`[data-recheck="${{dec1}}"]:not([disabled])`)),
      }});
      const afterReconnect = {{ ...snap(), counts: await counts() }};
      if (!afterReconnect.hasRecheck) {{
        document.documentElement.dataset.probe = JSON.stringify({{ afterReconnect }});
        return;
      }}

      const itemsBeforeOpenRecheck = afterReconnect.counts.items;
      doc().querySelector(`[data-recheck="${{dec1}}"]`).click();
      await waitFor(async () => (await counts()).items > itemsBeforeOpenRecheck && Boolean(doc()?.querySelector(`[data-recheck="${{dec1}}"]:not([disabled])`)), 'open-recheck');
      await raf2();
      const afterOpenRecheck = {{ ...snap(), counts: await counts() }};

      await fetch('/test/record-authoritative');
      doc().querySelector(`[data-recheck="${{dec1}}"]`).click();
      await waitFor(() => (doc()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Saved'), 'saved-recheck');
      await raf2();
      const afterAuthoritativeRecheck = {{ ...snap(), counts: await counts() }};

      document.documentElement.dataset.probe = JSON.stringify({{
        afterReconnect, afterOpenRecheck, afterAuthoritativeRecheck,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "uncertain-act", size=(1280, 720), wait=wait_js)
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    after_reconnect = got["afterReconnect"]
    assert after_reconnect["counts"]["acts"] == 1 and after_reconnect["counts"]["open"] is True
    assert "Saving" not in after_reconnect["primary"] and "Saving" not in after_reconnect["receipt"]
    assert "Not saved" not in after_reconnect["receipt"] and "✓ Saved" not in after_reconnect["receipt"]
    assert "uncertain" in after_reconnect["receipt"].lower() and "open" in after_reconnect["receipt"].lower()
    assert after_reconnect["hasRecheck"] is True

    after_open = got["afterOpenRecheck"]
    assert after_open["counts"]["acts"] == 1 and after_open["counts"]["open"] is True
    assert after_open["counts"]["items"] > after_reconnect["counts"]["items"]
    assert "uncertain" in after_open["receipt"].lower() and "✓ Saved" not in after_open["receipt"]
    assert "Not saved" not in after_open["receipt"] and after_open["hasRecheck"] is True

    after_saved = got["afterAuthoritativeRecheck"]
    assert after_saved["counts"]["acts"] == 1
    assert "✓ Saved" in after_saved["receipt"] and "Keep single" in after_saved["receipt"]
    assert daemon.state[dec1].answer == "Keep single"


@pytest.mark.anyio
async def test_drive_shell_blocks_duplicate_pending_ask_and_undo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Work item", "needs": {"node": "work"}})
    daemon.submit("decide", d1, {"doc": {**QUESTION, "title": "Allow overlap?"}})
    dec1 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_served, orig_act = web.served, channel.act
    act_posts: list[str] = []
    hold_act, act_started, release_act = asyncio.Event(), asyncio.Event(), asyncio.Event()

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/test/hold-act":
            release_act.clear()
            act_started.clear()
            hold_act.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/act-started":
            return 200, picture.response(200, b"1" if act_started.is_set() else b"0", "text/plain")
        if path == "/test/release-act":
            hold_act.clear()
            release_act.set()
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    async def wrapped_act(body: dict[str, str], allowed: bool) -> tuple[int, bytes]:
        act_posts.append(body["action"])
        if hold_act.is_set() and not release_act.is_set():
            act_started.set()
            await release_act.wait()
        reply = await orig_act(body, allowed)
        channel.flush()
        return reply

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(channel, "act", wrapped_act)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const dec1 = {json.dumps(dec1)};
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label) => new Promise((r, rej) => {{
        const end = performance.now() + 8000;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});

      await window.__ccuReady();
      await waitFor(() => document.querySelector(`[data-toggle-ask="${{dec1}}"]`), 'init');
      document.querySelector(`[data-toggle-ask="${{dec1}}"]`).click();
      await waitFor(() => document.querySelector('#ds-ask-input'), 'open-ask');
      const box = document.querySelector('#ds-ask-input');
      box.focus();
      box.value = 'Check latency before rolling';
      box.dispatchEvent(new Event('input', {{ bubbles: true }}));

      await fetch('/test/hold-act');
      box.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'Enter', metaKey: true, bubbles: true, cancelable: true }}));
      await waitFor(async () => (await (await fetch('/test/act-started')).text()) === '1', 'ask-started');
      box.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'Enter', ctrlKey: true, bubbles: true, cancelable: true }}));
      await raf2();
      await new Promise((r) => setTimeout(r, 30));
      await fetch('/test/release-act');
      await waitFor(() => (document.querySelector('.form-receipt')?.textContent ?? '').includes('Question sent'), 'ask-sent');

      document.querySelector(`[data-answer="${{dec1}}"][data-value="Yes"]`).click();
      await waitFor(() => document.querySelector(`[data-undo="${{dec1}}"]`), 'answer-saved');

      await fetch('/test/hold-act');
      document.querySelector(`[data-undo="${{dec1}}"]`).click();
      await waitFor(async () => (await (await fetch('/test/act-started')).text()) === '1', 'undo-started');
      document.body.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'u', bubbles: true, cancelable: true }}));
      document.body.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'u', bubbles: true, cancelable: true }}));
      await raf2();
      await new Promise((r) => setTimeout(r, 30));
      await fetch('/test/release-act');
      await waitFor(() => (document.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Undone'), 'undo-done');
    }})()"""

    try:
        await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec1}?drive={d1}",
            tmp_path / "single-submit",
            size=(1280, 720),
            wait=wait_js,
        )
    finally:
        release_act.set()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    assert (
        len([a for a in act_posts if a.startswith("ask:")]),
        [a for a in act_posts if a.startswith("answer:")],
        [a for a in act_posts if a.startswith("undo:")],
    ) == (1, [f"answer:{dec1}"], [f"undo:{dec1}"])
    assert daemon.state[dec1].open is True


@pytest.mark.anyio
async def test_drive_shell_reconciles_stale_terminal_receipt_across_tabs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Replay crash benchmark", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [
                    {"kind": "options", "options": [{"label": "Keep single"}, {"label": "Allow overlap"}]},
                ],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_served, orig_stream = web.served, channel.stream
    streams: list[asyncio.StreamWriter] = []
    tab_url = f"/?shell=drive#/queue/{dec1}?drive={d1}"
    probe_html = (
        f'<!doctype html><html><body style="margin:0;display:flex">'
        f'<iframe id="tab-a" style="width:640px;height:720px;border:0"></iframe>'
        f'<iframe id="tab-b" style="width:640px;height:720px;border:0"></iframe>'
        f"</body></html>"
    ).encode()

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/streams":
            return 200, picture.response(200, str(len(streams)).encode(), "text/plain")
        return orig_served(path, token, accept)

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const dec1 = {json.dumps(dec1)}, tabUrl = {json.dumps(tab_url)};
      localStorage.clear();
      const frameA = document.getElementById('tab-a');
      const frameB = document.getElementById('tab-b');
      frameA.src = tabUrl;
      frameB.src = tabUrl;
      const docA = () => frameA.contentDocument;
      const docB = () => frameB.contentDocument;
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label, ms = 10000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const snap = (d) => ({{
        receipt: d().querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '',
        hasPick: Boolean(d().querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)),
        recorded: [...d().querySelectorAll('.ds-opt-row.recorded .ds-opt-label')].map((e) => e.textContent.trim()),
        state: d().querySelector('.ds-state')?.textContent?.trim() ?? '',
      }});

      await waitFor(async () => (
        Boolean(docA()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`))
        && Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`))
        && (await (await fetch('/test/streams')).text()) === '2'
      ), 'init');

      docA().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(() => (docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Saved') && Boolean(docB()?.querySelector(`[data-undo="${{dec1}}"]`)), 'a-saved-x');

      docB().querySelector(`[data-undo="${{dec1}}"]`).click();
      await waitFor(() => Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)) && (docA()?.querySelector('.ds-state')?.textContent ?? '').includes('1 waiting on you'), 'b-undid-x');
      await raf2();
      const afterUndo = snap(docA);

      let afterAPick = null;
      if (afterUndo.hasPick) {{
        docA().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
        await waitFor(() => (docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Saved') && Boolean(docB()?.querySelector(`[data-undo="${{dec1}}"]`)), 'a-repicked-x');
        await raf2();
        afterAPick = snap(docA);

        docB().querySelector(`[data-undo="${{dec1}}"]`).click();
        await waitFor(() => Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)) && (docA()?.querySelector('.ds-state')?.textContent ?? '').includes('1 waiting on you'), 'b-undid-x-2');
      }}

      docB().querySelector(`[data-inspect-opt="${{dec1}}"][data-opt-label="Allow overlap"]`).click();
      await waitFor(() => Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"][data-value="Allow overlap"]`)), 'b-focus-y');
      docB().querySelector(`[data-answer="${{dec1}}"][data-value="Allow overlap"]`).click();
      await waitFor(() => (docB()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Saved') && (docA()?.querySelector('.ds-state')?.textContent ?? '').includes('Nothing waits on you'), 'b-saved-y');
      await raf2();
      const afterAnswerY = snap(docA);

      document.documentElement.dataset.probe = JSON.stringify({{ afterUndo, afterAPick, afterAnswerY }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "receipt-tabs", size=(1280, 720), wait=wait_js)
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["afterUndo"]["hasPick"] is True
    assert "Saved" not in got["afterUndo"]["receipt"] and "Keep single" not in got["afterUndo"]["receipt"]
    assert got["afterUndo"]["recorded"] == []
    assert got["afterAPick"] is not None and "✓ Saved" in got["afterAPick"]["receipt"]
    assert "Recorded" in got["afterAnswerY"]["receipt"] and "Allow overlap" in got["afterAnswerY"]["receipt"]
    assert "Saved" not in got["afterAnswerY"]["receipt"] and "Keep single" not in got["afterAnswerY"]["receipt"]
    assert got["afterAnswerY"]["recorded"] == ["Allow overlap"]
    assert daemon.state[dec1].answer == "Allow overlap"


@pytest.mark.anyio
async def test_drive_shell_blocks_undo_and_handoff_while_held_answer_post_is_in_flight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Replay crash benchmark", "needs": {"node": "work"}})
    task1 = next(t.id for t in daemon.state.of(Task) if t.ask == d1)
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep single"}, {"label": "Allow overlap"}]}],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec1,
        {
            "page": f"page-{dec1}",
            "title": "Allow overlap?",
            "blocks": [{"kind": "text", "text": f"Evidence: {{{task1}|Replay benchmark}}"}],
        },
    )

    channel = web.Web(daemon)
    orig_served, orig_act, orig_stream = web.served, channel.act, channel.stream
    streams: list[asyncio.StreamWriter] = []
    act_posts: list[tuple[str, str]] = []
    hold_a, a_started, release_a = asyncio.Event(), asyncio.Event(), asyncio.Event()
    tab_url = f"/?shell=drive#/queue/{dec1}?drive={d1}"
    probe_html = (
        b'<!doctype html><html><body style="margin:0;display:flex">'
        b'<iframe id="tab-a" style="width:640px;height:720px;border:0"></iframe>'
        b'<iframe id="tab-b" style="width:640px;height:720px;border:0"></iframe>'
        b"</body></html>"
    )

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/streams":
            return 200, picture.response(200, str(len(streams)).encode(), "text/plain")
        if path == "/test/hold-a":
            a_started.clear()
            release_a.clear()
            hold_a.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/a-started":
            return 200, picture.response(200, b"1" if a_started.is_set() else b"0", "text/plain")
        if path == "/test/release-a":
            hold_a.clear()
            release_a.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/acts":
            return 200, picture.response(200, json.dumps(act_posts).encode(), "application/json")
        return orig_served(path, token, accept)

    async def wrapped_act(body: dict[str, str], allowed: bool) -> tuple[int, bytes]:
        act_posts.append((body["action"], body.get("value", "")))
        if (
            hold_a.is_set()
            and not release_a.is_set()
            and body["action"] == f"answer:{dec1}"
            and body.get("value") == "Keep single"
        ):
            a_started.set()
            await release_a.wait()
        reply = await orig_act(body, allowed)
        channel.flush()
        return reply

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "act", wrapped_act)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const dec1 = {json.dumps(dec1)}, task1 = {json.dumps(task1)}, tabUrl = {json.dumps(tab_url)};
      localStorage.clear();
      const frameA = document.getElementById('tab-a');
      const frameB = document.getElementById('tab-b');
      frameA.src = tabUrl;
      frameB.src = tabUrl;
      const docA = () => frameA.contentDocument, winA = () => frameA.contentWindow;
      const docB = () => frameB.contentDocument;
      const findCcLink = (route) => docA()?.querySelector('#ds-cc-page')?.shadowRoot?.querySelector(`button.cc-link[data-cc-open="${{route}}"]`);
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label, ms = 10000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});

      await waitFor(async () => (
        Boolean(docA()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`))
        && Boolean(docA()?.querySelector('.ds-detail-fold > summary'))
        && Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`))
        && (await (await fetch('/test/streams')).text()) === '2'
      ), 'init');

      docA().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => Boolean(findCcLink(`#/item/${{task1}}`)), 'a-evidence-link');

      await fetch('/test/hold-a');
      docA().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(async () => (await (await fetch('/test/a-started')).text()) === '1', 'a-held');

      docB().querySelector(`[data-inspect-opt="${{dec1}}"][data-opt-label="Allow overlap"]`).click();
      await waitFor(() => Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"][data-value="Allow overlap"]`)), 'b-focus');
      docB().querySelector(`[data-answer="${{dec1}}"][data-value="Allow overlap"]`).click();
      await waitFor(() => (
        (docB()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Saved')
        && (docA()?.querySelector('.ds-state')?.textContent ?? '').includes('Nothing waits on you')
      ), 'b-answered-streamed');
      await raf2();

      docA().querySelector(`[data-undo="${{dec1}}"]`)?.click();
      docA().body.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'u', bubbles: true, cancelable: true }}));
      await raf2();
      await new Promise((r) => setTimeout(r, 50));
      const afterUndoAttempt = {{
        hasUndo: Boolean(docA()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)),
        receipt: docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '',
        acts: await (await fetch('/test/acts')).json(),
      }};

      findCcLink(`#/item/${{task1}}`).click();
      await waitFor(() => Boolean(docA()?.querySelector('[data-deferred-handoff]')) || winA().location.search === '', 'handoff-attempt');
      await raf2();
      await new Promise((r) => setTimeout(r, 50));
      const afterHandoffAttempt = {{
        search: winA().location.search,
        shell: docA()?.documentElement?.dataset?.shell ?? null,
        notice: docA()?.querySelector('[data-deferred-handoff]')?.textContent?.trim() ?? '',
        receipt: docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '',
      }};

      await fetch('/test/release-a');
      await waitFor(() => (
        (docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Already answered')
        && Boolean(docA()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`))
      ), 'a-settled-conflict');
      await raf2();
      const afterRelease = {{
        search: winA().location.search,
        notice: docA()?.querySelector('[data-deferred-handoff]')?.textContent?.trim() ?? '',
        receipt: docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '',
        hasUndo: Boolean(docA()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)),
        acts: await (await fetch('/test/acts')).json(),
      }};

      docA().querySelector(`[data-undo="${{dec1}}"]`).click();
      await waitFor(() => (
        Boolean(docA()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`))
        && (docA()?.querySelector('.ds-state')?.textContent ?? '').includes('1 waiting on you')
      ), 'a-undo-after-settle');
      await raf2();
      const afterSettledUndo = {{
        receipt: docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '',
        hasPick: Boolean(docA()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)),
        acts: await (await fetch('/test/acts')).json(),
      }};

      document.documentElement.dataset.probe = JSON.stringify({{
        afterUndoAttempt, afterHandoffAttempt, afterRelease, afterSettledUndo,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "held-post-tabs", size=(1280, 720), wait=wait_js)
    finally:
        release_a.set()
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["afterUndoAttempt"]["hasUndo"] is False
    assert "Saving" in got["afterUndoAttempt"]["receipt"]
    assert got["afterUndoAttempt"]["acts"] == [[f"answer:{dec1}", "Keep single"], [f"answer:{dec1}", "Allow overlap"]]
    assert got["afterHandoffAttempt"]["shell"] == "drive" and "shell=drive" in got["afterHandoffAttempt"]["search"]
    assert "pending" in got["afterHandoffAttempt"]["notice"].lower()
    assert "Saving" in got["afterHandoffAttempt"]["receipt"]
    assert "shell=drive" in got["afterRelease"]["search"] and got["afterRelease"]["notice"] == ""
    assert "Already answered" in got["afterRelease"]["receipt"] and "Allow overlap" in got["afterRelease"]["receipt"]
    assert "Keep single" in got["afterRelease"]["receipt"] and got["afterRelease"]["hasUndo"] is True
    assert got["afterRelease"]["acts"] == [[f"answer:{dec1}", "Keep single"], [f"answer:{dec1}", "Allow overlap"]]
    assert got["afterSettledUndo"]["hasPick"] is True and "Undone" in got["afterSettledUndo"]["receipt"]
    assert act_posts == [(f"answer:{dec1}", "Keep single"), (f"answer:{dec1}", "Allow overlap"), (f"undo:{dec1}", "")]
    assert daemon.state[dec1].open is True and daemon.state[dec1].answer is None


@pytest.mark.anyio
async def test_drive_shell_undo_binds_answer_seq_and_reconciles_409_winner_or_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Replay crash benchmark", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep single"}, {"label": "Allow overlap"}]}],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_served, orig_act, orig_stream = web.served, channel.act, channel.stream
    streams: list[asyncio.StreamWriter] = []
    answer_history: list[int] = []
    undo_posts: list[Any] = []
    hold_undo, undo_started, release_undo = asyncio.Event(), asyncio.Event(), asyncio.Event()
    tab_url = f"/?shell=drive#/queue/{dec1}?drive={d1}"
    probe_html = (
        b'<!doctype html><html><body style="margin:0;display:flex">'
        b'<iframe id="tab-a" style="width:640px;height:720px;border:0"></iframe>'
        b'<iframe id="tab-b" style="width:640px;height:720px;border:0"></iframe>'
        b"</body></html>"
    )

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/streams":
            return 200, picture.response(200, str(len(streams)).encode(), "text/plain")
        if path == "/test/hold-undo":
            undo_started.clear()
            release_undo.clear()
            hold_undo.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/undo-started":
            return 200, picture.response(200, b"1" if undo_started.is_set() else b"0", "text/plain")
        if path == "/test/release-undo":
            hold_undo.clear()
            release_undo.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/seqs":
            return 200, picture.response(200, json.dumps(answer_history).encode(), "application/json")
        if path == "/test/undos":
            return 200, picture.response(200, json.dumps(undo_posts).encode(), "application/json")
        return orig_served(path, token, accept)

    async def wrapped_act(body: Mapping[str, Any], allowed: bool) -> tuple[int, bytes]:
        action = body["action"]
        if action == f"undo:{dec1}":
            undo_posts.append(body.get("answer_seq"))
            if hold_undo.is_set() and not release_undo.is_set():
                hold_undo.clear()
                undo_started.set()
                await release_undo.wait()
        status, reply = await orig_act(body, allowed)
        if status == 200 and action == f"answer:{dec1}":
            answer_history.append(daemon.state[dec1].answer_seq)
        channel.flush()
        return status, reply

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "act", wrapped_act)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const d1 = {json.dumps(d1)}, dec1 = {json.dumps(dec1)}, tabUrl = {json.dumps(tab_url)};
      localStorage.clear();
      const frameA = document.getElementById('tab-a');
      const frameB = document.getElementById('tab-b');
      frameA.src = tabUrl;
      frameB.src = tabUrl;
      const docA = () => frameA.contentDocument;
      const docB = () => frameB.contentDocument;
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const seqs = async () => (await fetch('/test/seqs')).json();
      const undos = async () => (await fetch('/test/undos')).json();
      const waitFor = (pred, label, ms = 10000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const snap = (d) => {{
        const cached = JSON.parse(frameA.contentWindow.localStorage.getItem(`ccu:drive-shell:v1:live:${{d1}}`) || 'null')?.view?.decisions?.[dec1];
        return {{
          receipt: d().querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '',
          hasPick: Boolean(d().querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)),
          recorded: [...d().querySelectorAll('.ds-opt-row.recorded .ds-opt-label')].map((e) => e.textContent.trim()),
          undoLabel: d().querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.textContent?.trim() ?? null,
          undoSeq: d().querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.dataset?.answerSeq ?? null,
          cachedSeq: cached?.answer_seq ?? null,
          cachedHasMeta: Boolean(cached?.answered_at != null && cached?.undo_until != null),
          cachedOpen: cached?.open ?? null,
        }};
      }};

      await waitFor(async () => (
        Boolean(docA()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`))
        && Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`))
        && (await (await fetch('/test/streams')).text()) === '2'
      ), 'init');

      docA().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(async () => {{
        const [s1] = await seqs();
        return s1
          && docA()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.dataset?.answerSeq === String(s1)
          && docB()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.dataset?.answerSeq === String(s1);
      }}, 'a-picked-1');

      await fetch('/test/hold-undo');
      docA().querySelector(`[data-undo="${{dec1}}"]`).click();
      await waitFor(async () => (await (await fetch('/test/undo-started')).text()) === '1', 'a-undo-1-held');

      docB().querySelector(`[data-undo="${{dec1}}"]`).click();
      await waitFor(() => Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)), 'b-undid-1');
      docB().querySelector(`[data-inspect-opt="${{dec1}}"][data-opt-label="Allow overlap"]`).click();
      await waitFor(() => Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"][data-value="Allow overlap"]:not([disabled])`)), 'b-focus-2');
      docB().querySelector(`[data-answer="${{dec1}}"][data-value="Allow overlap"]`).click();
      await waitFor(async () => {{
        const [, s2] = await seqs();
        return s2
          && docB()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.dataset?.answerSeq === String(s2)
          && [...docA().querySelectorAll('.ds-opt-row.recorded .ds-opt-label')].some((e) => e.textContent.trim() === 'Allow overlap');
      }}, 'b-picked-2-streamed-to-a');
      const undosDuringRefresh = await undos();

      await fetch('/test/release-undo');
      await waitFor(async () => {{
        const [, s2] = await seqs();
        return docA()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.dataset?.answerSeq === String(s2)
          && (docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Undo was not applied');
      }}, 'a-settled-winner');
      await raf2();
      const afterWinner = snap(docA);

      await fetch('/test/hold-undo');
      docA().body.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'u', bubbles: true, cancelable: true }}));
      await waitFor(async () => (await (await fetch('/test/undo-started')).text()) === '1', 'a-hotkey-undo-held');

      docB().querySelector(`[data-undo="${{dec1}}"]`).click();
      await waitFor(() => Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"][data-value="Allow overlap"]:not([disabled])`)), 'b-undid-2');
      docB().querySelector(`[data-answer="${{dec1}}"][data-value="Allow overlap"]`).click();
      await waitFor(async () => {{
        const [, , s3] = await seqs();
        return s3 && docB()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.dataset?.answerSeq === String(s3);
      }}, 'b-repicked-same-label');

      await fetch('/test/release-undo');
      await waitFor(async () => {{
        const [, , s3] = await seqs();
        return docA()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.dataset?.answerSeq === String(s3)
          && (docA()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Undo was not applied');
      }}, 'a-settled-same-label');
      await raf2();
      const afterSameLabel = snap(docA);

      await fetch('/test/hold-undo');
      docA().querySelector(`[data-undo="${{dec1}}"]`).click();
      await waitFor(async () => (await (await fetch('/test/undo-started')).text()) === '1', 'a-undo-3-held');

      docB().querySelector(`[data-undo="${{dec1}}"]`).click();
      await waitFor(() => Boolean(docB()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)), 'b-left-open');

      await fetch('/test/release-undo');
      await waitFor(() => (
        Boolean(docA()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`))
        && !docA()?.querySelector(`[data-undo="${{dec1}}"]`)
      ), 'a-settled-open');
      await raf2();
      const afterOpen = snap(docA);

      document.documentElement.dataset.probe = JSON.stringify({{
        undosDuringRefresh, afterWinner, afterSameLabel, afterOpen,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "undo-seq-tabs", size=(1280, 720), wait=wait_js)
    finally:
        release_undo.set()
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    seq1, seq2, seq3 = answer_history
    assert seq1 < seq2 < seq3
    assert got["undosDuringRefresh"] == [seq1, seq1]
    assert undo_posts == [seq1, seq1, seq2, seq2, seq3, seq3]
    assert got["afterWinner"]["hasPick"] is False
    assert got["afterWinner"]["recorded"] == ["Allow overlap"]
    assert got["afterWinner"]["undoLabel"] == "Undo “Allow overlap”"
    assert got["afterWinner"]["undoSeq"] == str(seq2)
    assert got["afterWinner"]["cachedSeq"] == seq2 and got["afterWinner"]["cachedHasMeta"] is True
    assert "Allow overlap" in got["afterWinner"]["receipt"] and "Undo was not applied" in got["afterWinner"]["receipt"]
    assert "Undone" not in got["afterWinner"]["receipt"] and "your tap" not in got["afterWinner"]["receipt"]
    assert got["afterSameLabel"]["hasPick"] is False
    assert got["afterSameLabel"]["recorded"] == ["Allow overlap"]
    assert got["afterSameLabel"]["undoLabel"] == "Undo “Allow overlap”"
    assert got["afterSameLabel"]["undoSeq"] == str(seq3)
    assert got["afterSameLabel"]["cachedSeq"] == seq3 and got["afterSameLabel"]["cachedHasMeta"] is True
    assert (
        "Allow overlap" in got["afterSameLabel"]["receipt"]
        and "Undo was not applied" in got["afterSameLabel"]["receipt"]
    )
    assert "Undone" not in got["afterSameLabel"]["receipt"]
    assert got["afterOpen"]["hasPick"] is True and got["afterOpen"]["recorded"] == []
    assert got["afterOpen"]["undoLabel"] is None and got["afterOpen"]["undoSeq"] is None
    assert got["afterOpen"]["cachedOpen"] is True and got["afterOpen"]["cachedSeq"] is None
    assert "Undone" not in got["afterOpen"]["receipt"]
    assert daemon.state[dec1].open is True and daemon.state[dec1].answer is None


@pytest.mark.anyio
async def test_drive_shell_refreshes_displayed_evidence_after_edit_and_bound_row_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Verify WAL replay", "needs": {"node": "work"}})
    task_id = next(t.id for t in daemon.state.of(Task) if t.ask == d1)
    run_id = next(r.id for r in daemon.state.of(Run) if r.about == task_id)
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [
                    {"kind": "options", "options": [{"label": "Keep single"}, {"label": "Allow overlap"}]},
                ],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"
    page_id = f"page-{dec1}"
    daemon.submit(
        "page",
        dec1,
        {
            "page": page_id,
            "title": "Allow overlap?",
            "blocks": [
                {"kind": "text", "text": "Initial evidence note"},
                {"kind": "tasks", "scope": f"ask:{d1}"},
            ],
        },
    )

    channel = web.Web(daemon)
    orig_served, orig_stream = web.served, channel.stream
    streams: list[asyncio.StreamWriter] = []
    edit_seq_after_edit: list[int] = []
    probe_html = (
        f'<!doctype html><html><body style="margin:0">'
        f'<iframe id="app" src="/?shell=drive&clearCache=1#/queue/{dec1}?drive={d1}" '
        f'style="width:960px;height:760px;border:0"></iframe></body></html>'
    ).encode()

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/edit-page":
            daemon.submit(
                "page",
                dec1,
                {
                    "page": page_id,
                    "title": "Allow overlap?",
                    "blocks": [
                        {"kind": "text", "text": "Revised evidence after edit"},
                        {"kind": "tasks", "scope": f"ask:{d1}"},
                    ],
                },
            )
            edit_seq_after_edit.append(daemon.state[page_id].edit)
            channel.flush()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/bound-update":
            daemon.submit("run.ended", run_id, {"outcome": "ok", "dollars": 0.12, "result": "WAL replay passed"})
            daemon.submit("task", d1, {"brief": "Audit snapshot lock", "needs": {"node": "work"}})
            channel.flush()
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = """(async () => {
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument;
      const ccPage = () => doc()?.querySelector('#ds-cc-page');
      const ccText = () => ccPage()?.shadowRoot?.textContent ?? '';
      const waitFor = (pred, label, ms = 10000) => new Promise((r, rej) => {
        const end = performance.now() + ms;
        const tick = () => {
          let ok = false;
          try { ok = Boolean(pred()); } catch {}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${label}:${ccText().slice(0, 260)}`));
          else requestAnimationFrame(tick);
        };
        tick();
      });

      await waitFor(() => Boolean(doc()?.querySelector('.ds-detail-fold > summary')), 'detail-fold');
      doc().querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => ccText().includes('Initial evidence note') && ccText().includes('Verify WAL replay'), 'initial');
      const pageEl0 = ccPage();
      const initial = { text: ccText(), open: Boolean(doc().querySelector('.ds-detail-fold')?.open) };

      await fetch('/test/edit-page');
      await waitFor(() => ccText().includes('Revised evidence after edit'), 'after-edit');
      const afterEdit = {
        text: ccText(),
        sameEl: ccPage() === pageEl0,
        open: Boolean(doc().querySelector('.ds-detail-fold')?.open),
      };

      await fetch('/test/bound-update');
      await waitFor(() => ccText().includes('Audit snapshot lock'), 'after-bound');
      const afterBound = {
        text: ccText(),
        sameEl: ccPage() === pageEl0,
        open: Boolean(doc().querySelector('.ds-detail-fold')?.open),
      };

      document.documentElement.dataset.probe = JSON.stringify({ initial, afterEdit, afterBound });
    })()"""

    try:
        dom, _ = await picture.capture(f"{base}probe.html", tmp_path / "fresh-ev", size=(960, 760), wait=wait_js)
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert "Initial evidence note" in got["initial"]["text"]
    assert "Verify WAL replay" in got["initial"]["text"]
    assert "Revised evidence after edit" not in got["initial"]["text"]
    assert "Audit snapshot lock" not in got["initial"]["text"]
    assert "Revised evidence after edit" in got["afterEdit"]["text"]
    assert "Initial evidence note" not in got["afterEdit"]["text"]
    assert got["afterEdit"]["sameEl"] is True and got["afterEdit"]["open"] is True
    assert "Revised evidence after edit" in got["afterBound"]["text"]
    assert "Audit snapshot lock" in got["afterBound"]["text"]
    assert got["afterBound"]["sameEl"] is True and got["afterBound"]["open"] is True
    assert edit_seq_after_edit and daemon.state[page_id].edit == edit_seq_after_edit[0]


@pytest.mark.anyio
async def test_drive_shell_omits_empty_automatic_fold_and_renders_authored_evidence_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/d1", {"text": "Quartz backup schedule"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-quartz", "channel": None})
    daemon.submit("task", d1, {"brief": "Measure backup ratios", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Rotate snapshot keys?",
                "blocks": [
                    {"kind": "text", "text": "Key rotation applies on the next nightly run."},
                    {"kind": "text", "text": "Key rotation applies on the next nightly run."},
                    {"kind": "options", "options": [{"label": "Rotate weekly"}, {"label": "Keep monthly"}]},
                ],
            }
        },
    )
    dec_auto = f"dec-{daemon.state.seq}"
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Compress cold backups?",
                "blocks": [
                    {"kind": "text", "text": "Cold archives hold 90 days of hourly dumps."},
                    {"kind": "text", "text": "Cold archives hold 90 days of hourly dumps."},
                    {
                        "kind": "text",
                        "text": "Cold archives hold 90 days of hourly dumps. Extra card note on storage quota.",
                    },
                    {"kind": "text", "text": "Shared compression benchmark note."},
                    {"kind": "options", "options": [{"label": "Use zstd"}, {"label": "Keep raw"}]},
                ],
            }
        },
    )
    dec_authored = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_authored,
        {
            "page": f"page-{dec_authored}",
            "title": "Compress cold backups?",
            "summary": "Authored compression summary.",
            "blocks": [
                {"kind": "text", "text": "Authored benchmark paragraph."},
                {"kind": "text", "text": "Shared compression benchmark note."},
            ],
        },
    )

    fetched: list[str] = []
    orig_item_row = web.item_row

    def track_item(state: Any, item_id: str, at: float, log: Log | None = None) -> dict[str, Any] | None:
        fetched.append(item_id)
        return orig_item_row(state, item_id, at, log)

    monkeypatch.setattr(web, "item_row", track_item)
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const autoPage = {json.dumps(f"page-{dec_auto}")}, decAuthored = {json.dumps(dec_authored)};
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label, ms = 8000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = () => (
          pred() ? r() : performance.now() > end ? rej(new Error(`timeout:${{label}}`)) : requestAnimationFrame(tick)
        );
        tick();
      }});
      await window.__ccuReady();
      const settled = () => performance.getEntriesByType('resource')
        .some((e) => e.name.endsWith(`/api/item/${{autoPage}}`) && e.responseEnd > 0);
      await waitFor(() => (
        (document.querySelector('.ds-question')?.textContent ?? '').includes('Rotate snapshot keys?')
        && settled()
      ), 'auto-settled');
      await raf2();
      const auto = {{
        hasFold: Boolean(document.querySelector('.ds-detail-fold')),
        hasCcPage: Boolean(document.querySelector('#ds-cc-page')),
        mainText: document.querySelector('#main')?.textContent ?? '',
      }};
      document.querySelector(`.ds-nav-list a[href*="${{decAuthored}}"]`).click();
      const ccText = () => document.querySelector('#ds-cc-page')?.shadowRoot?.textContent ?? '';
      await waitFor(() => (
        (document.querySelector('.ds-question')?.textContent ?? '').includes('Compress cold backups?')
        && Boolean(document.querySelector('.ds-detail-fold > summary'))
        && ccText().includes('Authored benchmark paragraph.')
        && ccText().includes('Authored compression summary.')
      ), 'authored-settled');
      document.querySelector('.ds-detail-fold > summary').click();
      await raf2();
      const authored = {{
        open: Boolean(document.querySelector('.ds-detail-fold')?.open),
        lightText: document.querySelector('.ds-detail-body')?.textContent ?? '',
        shadowText: ccText(),
      }};
      document.documentElement.dataset.probe = JSON.stringify({{ auto, authored }});
    }})()"""

    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_auto}?drive={d1}",
            tmp_path / "evidence-body",
            size=(1280, 720),
            wait=wait_js,
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert f"page-{dec_auto}" in fetched and f"page-{dec_authored}" in fetched
    assert got["auto"]["hasFold"] is False and got["auto"]["hasCcPage"] is False
    assert got["auto"]["mainText"].count("Key rotation applies on the next nightly run.") == 1
    assert got["authored"]["open"] is True
    assert got["authored"]["lightText"].count("Cold archives hold 90 days of hourly dumps.") == 1
    assert got["authored"]["lightText"].count("Extra card note on storage quota.") == 1
    assert "Authored compression summary." not in got["authored"]["lightText"]
    assert "Shared compression benchmark note." not in got["authored"]["lightText"]
    assert got["authored"]["shadowText"].count("Authored compression summary.") == 1
    assert got["authored"]["shadowText"].count("Authored benchmark paragraph.") == 1
    assert got["authored"]["shadowText"].count("Shared compression benchmark note.") == 1


@pytest.mark.anyio
async def test_drive_shell_bfcache_back_from_classic_handoff_reconnects_live_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/da", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit("owner.said", "web/db", {"text": "Linden ledger"})
    d_b = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_b, {"question": "route", "lane": "lane-linden", "channel": None})
    daemon.submit("task", d_b, {"brief": "Ledger replay check", "needs": {"node": "work"}})
    task_b = next(t.id for t in daemon.state.of(Task) if t.ask == d_b)
    doc_a = {
        "title": "Keep weekly archive?",
        "blocks": [{"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]}],
    }
    daemon.submit("decide", d_a, {"doc": doc_a})
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_a,
        {
            "page": f"page-{dec_a}",
            "title": "Keep weekly archive?",
            "blocks": [{"kind": "text", "text": f"Evidence: {{{task_b}|Ledger task}}"}],
        },
    )
    doc_b = {
        "title": "Prune cold snapshots?",
        "blocks": [{"kind": "options", "options": [{"label": "Prune"}, {"label": "Retain"}]}],
    }
    daemon.submit("decide", d_b, {"doc": doc_b})

    channel = web.Web(daemon)
    orig_stream = channel.stream
    streams: list[asyncio.StreamWriter] = []
    d_a_streams, hold_b_stream = 0, True
    result: dict[str, Any] = {}

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        nonlocal d_a_streams, hold_b_stream
        streams.append(writer)
        if f"drive={d_a}" in query:
            d_a_streams += 1
        if hold_b_stream and f"drive={d_b}" in query:
            hold_b_stream = False
            try:
                await reader.read(1)
            except ConnectionError:
                pass
            return
        await orig_stream(reader, writer, after, query)

    async def drive_bfcache(
        devtools: picture.DevTools,
        url: str,
        size: tuple[int, int],
        scale: int,
        wait: str,
        clip: picture.Clip | None,
    ) -> tuple[str, bytes]:
        target = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": target, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        metrics = {"width": size[0], "height": size[1], "deviceScaleFactor": scale, "mobile": False}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        nav = await devtools.call("Page.navigate", {"url": url}, session)
        await devtools.loaded(nav["loaderId"])

        async def poll(expr: str, label: str, timeout: float = 8.0) -> Any:
            end = time.monotonic() + timeout
            while time.monotonic() < end:
                try:
                    if val := await devtools.evaluate(expr, session):
                        return val
                except picture.PictureError:
                    pass
                await asyncio.sleep(0.05)
            raise AssertionError(f"timeout:{label}")

        await poll(
            f"location.search.includes('shell=drive') && Boolean(document.querySelector('[data-answer=\"{dec_a}\"]'))"
            " && Boolean(document.querySelector('.ds-detail-fold > summary'))",
            "init-shell",
        )
        await devtools.evaluate(
            "(() => { window.__inst = 1; window.__persisted = [];"
            " window.addEventListener('pageshow', (e) => window.__persisted.push(e.persisted));"
            " document.querySelector('.ds-detail-fold > summary').click(); return true; })()",
            session,
        )
        cc_link = (
            "document.querySelector('#ds-cc-page')?.shadowRoot"
            f"?.querySelector('button.cc-link[data-cc-open=\"#/item/{task_b}\"]')"
        )
        await poll(f"Boolean({cc_link})", "evidence-link")
        await devtools.evaluate(f"{cc_link}.click(); true", session)
        await poll(
            "location.search === ''"
            f" && Boolean(document.querySelector('article.item-page[data-key=\"item-{task_b}\"]'))",
            "classic-loaded",
        )
        await devtools.evaluate("history.back(); true", session)
        result["restored"] = await poll(
            "location.search.includes('shell=drive') && window.__inst === 1 && window.__persisted?.includes(true)"
            " ? { instance: window.__inst, persisted: window.__persisted } : null",
            "bfcache-restored",
        )
        end = time.monotonic() + 8.0
        while d_a_streams < 2 or d_a not in channel.drives.values():
            if time.monotonic() >= end:
                raise AssertionError(f"timeout:stream-reconnected:d_a_streams={d_a_streams}")
            await asyncio.sleep(0.05)

        daemon.submit("decision.answered", dec_a, {"answer": "Keep", "source": "slack"})
        channel.flush()
        result["peer"] = await poll(
            f"document.querySelector('[data-undo=\"{dec_a}\"]') ?"
            f" document.querySelector('[data-key=\"receipt-{dec_a}\"]')?.textContent?.trim() : ''",
            "peer-answer",
        )
        await devtools.evaluate(f"document.querySelector('[data-undo=\"{dec_a}\"]').click(); true", session)
        result["undo"] = await poll(
            f'document.querySelector(\'[data-answer="{dec_a}"][data-value="Keep"]:not([disabled])\')'
            f" && (document.querySelector('[data-key=\"receipt-{dec_a}\"]')?.textContent ?? '').includes('Undone')"
            f" ? document.querySelector('[data-key=\"receipt-{dec_a}\"]')?.textContent?.trim() : ''",
            "undo-arrived",
        )
        result["draft"] = await devtools.evaluate(
            f"(async () => {{ document.querySelector('[data-toggle-ask=\"{dec_a}\"]').click();"
            " const b = document.querySelector('#ds-ask-input'); b.value = 'Keep unsent draft';"
            " b.dispatchEvent(new Event('input', { bubbles: true }));"
            " window.dispatchEvent(new PageTransitionEvent('pageshow', { persisted: true }));"
            " await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));"
            " return { instance: window.__inst, draft: document.querySelector('#ds-ask-input')?.value ?? '' }; })()",
            session,
        )
        await devtools.evaluate(
            f"(() => {{ const sw = document.querySelector('.ds-switcher'); if (sw) sw.open = true;"
            f" document.querySelector('.drive-link[data-drive=\"{d_b}\"]').click(); return true; }})()",
            session,
        )
        await poll("Boolean(document.querySelector('[data-retry-stream]'))", "retry-shown")
        await devtools.evaluate("document.querySelector('[data-retry-stream]').click(); true", session)
        result["switched"] = await poll(
            "document.querySelector('.ds-question')?.textContent?.includes('Prune cold snapshots?')"
            " ? document.querySelector('.ds-question').textContent.trim() : ''",
            "switch-retry",
        )
        return "<html></html>", b""

    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    monkeypatch.setattr(picture, "drive", drive_bfcache)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    try:
        await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_a}?drive={d_a}",
            tmp_path / "bfcache-back",
            size=(1280, 720),
        )
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    assert result["restored"]["instance"] == 1 and True in result["restored"]["persisted"]
    assert "Recorded" in result["peer"] and "Keep" in result["peer"]
    assert "Undone" in result["undo"] and daemon.state[dec_a].open is True
    assert result["draft"] == {"instance": 1, "draft": "Keep unsent draft"}
    assert result["switched"] == "Prune cold snapshots?"


@pytest.mark.anyio
async def test_drive_shell_restores_undo_within_flush_labels_conflict_undo_and_hands_off_nav_routes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", "web/d1", {"text": "Harbor sync"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-one", "channel": None})
    daemon.submit("task", d1, {"brief": "Replay crash benchmark", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Allow overlap?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep single"}, {"label": "Allow overlap"}]}],
            }
        },
    )
    dec1 = f"dec-{daemon.state.seq}"
    daemon.submit("owner.said", "web/d2", {"text": "Orchard index"})
    d2 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d2, {"question": "route", "lane": "lane-two", "channel": None})
    daemon.submit("task", d2, {"brief": "Refresh shard map", "needs": {"node": "work"}})
    daemon.submit(
        "decide",
        d2,
        {
            "doc": {
                "title": "Keep cold replicas?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep"}, {"label": "Drop"}]}],
            }
        },
    )

    channel = web.Web(daemon)
    orig_served, orig_stream = web.served, channel.stream
    streams: list[asyncio.StreamWriter] = []
    hold_get, get_started, release_get = asyncio.Event(), asyncio.Event(), asyncio.Event()
    probe_html = (
        f'<!doctype html><html><body style="margin:0">'
        f'<iframe id="app" src="/?shell=drive&clearCache=1#/queue/{dec1}?drive={d1}" '
        f'style="width:1280px;height:720px;border:0"></iframe></body></html>'
    ).encode()

    class ReplayReader:
        def __init__(self, prefix: bytes, inner: asyncio.StreamReader) -> None:
            self.buf, self.inner = prefix, inner

        async def readuntil(self, sep: bytes = b"\n") -> bytes:
            if self.buf:
                out, self.buf = self.buf, b""
                return out
            return await self.inner.readuntil(sep)

        def __getattr__(self, name: str) -> Any:
            return getattr(self.inner, name)

    async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except (ConnectionError, asyncio.IncompleteReadError):
            writer.close()
            return
        first = head.split(b"\r\n", 1)[0].decode("latin-1")
        if first.startswith(f"GET /api/item/{dec1} ") and hold_get.is_set() and not release_get.is_set():
            stale = json.dumps(web.item_row(daemon.state, dec1, daemon.now(), daemon.log), default=sorted).encode()
            get_started.set()
            await release_get.wait()
            writer.write(picture.response(200, stale))
            await writer.drain()
            writer.close()
            return
        await channel.handle(ReplayReader(head, reader), writer, True)

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/probe.html":
            return 200, picture.response(200, probe_html, "text/html")
        if path == "/test/hold-get":
            get_started.clear()
            release_get.clear()
            hold_get.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/get-started":
            return 200, picture.response(200, b"1" if get_started.is_set() else b"0", "text/plain")
        if path == "/test/release-get":
            hold_get.clear()
            release_get.set()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/bare-undo-flush":
            daemon.submit("decision.undone", dec1, {"source": "slack"})
            channel.flush()
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/slack-win-b":
            daemon.submit("decision.answered", dec1, {"answer": "Allow overlap", "source": "slack"})
            return 200, picture.response(200, b"ok", "text/plain")
        if path == "/test/flush":
            channel.flush()
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    monkeypatch.setattr(web, "served", wrapped_served)
    monkeypatch.setattr(web, "COALESCE", 60.0)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(handle_conn, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    wait_js = f"""(async () => {{
      const d1 = {json.dumps(d1)}, d2 = {json.dumps(d2)}, dec1 = {json.dumps(dec1)};
      const frame = document.getElementById('app');
      const doc = () => frame.contentDocument, win = () => frame.contentWindow;
      const hashDrive = () => new URLSearchParams(win().location.hash.split('?')[1] || '').get('drive');
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label, ms = 8000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = async () => {{
          let ok = false;
          try {{ ok = Boolean(await pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}:${{win()?.location?.href ?? ''}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const snap = () => ({{
        receipt: doc().querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent?.trim() ?? '',
        undoLabel: doc().querySelector(`[data-undo="${{dec1}}"]:not([disabled])`)?.textContent?.trim() ?? null,
        hasPick: Boolean(doc().querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)),
        recorded: [...doc().querySelectorAll('.ds-opt-row.recorded .ds-opt-label')].map((e) => e.textContent.trim()),
        state: doc().querySelector('.ds-state')?.textContent?.trim() ?? '',
      }});

      await waitFor(() => Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`)), 'init');

      // D1: confirming GET returns answered, then bare Slack Undo within the same single flush
      doc().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(() => (doc()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Saved'), 'd1-get-saved');
      await fetch('/test/bare-undo-flush');
      await waitFor(() => Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)), 'd1-restored');
      await raf2();
      const afterFastGetUndo = snap();

      // D2: confirming GET held while bare Slack Undo + single flush arrive, then stale GET resolves
      await fetch('/test/hold-get');
      doc().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(async () => (await (await fetch('/test/get-started')).text()) === '1', 'd2-get-held');
      await fetch('/test/bare-undo-flush');
      await waitFor(() => Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)), 'd2-restored');
      await fetch('/test/release-get');
      await new Promise((r) => setTimeout(r, 150));
      await raf2();
      const cached = JSON.parse(win().localStorage.getItem(`ccu:drive-shell:v1:live:${{d1}}`) || 'null');
      const afterHeldGetUndo = {{ ...snap(), cachedOpen: cached?.view?.decisions?.[dec1]?.open ?? null }};

      // W1: losing tap shows Undo explicitly tied to winning B, never hidden while u still targets B
      await fetch('/test/slack-win-b');
      doc().querySelector(`[data-answer="${{dec1}}"][data-value="Keep single"]`).click();
      await waitFor(() => (
        (doc()?.querySelector(`[data-key="receipt-${{dec1}}"]`)?.textContent ?? '').includes('Already answered')
        && Boolean(doc()?.querySelector(`[data-undo="${{dec1}}"]:not([disabled])`))
      ), 'w1-conflict');
      await fetch('/test/flush');
      await raf2();
      const conflictSnap = snap();

      doc().body.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'u', bubbles: true, cancelable: true }}));
      await waitFor(() => Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"]:not([disabled])`)), 'w1-key-u-undone');
      await fetch('/test/flush');
      await raf2();
      const afterKeyU = snap();

      // Nav routes: #/now, #/agents, #/history carry selected drive when the link lacks one
      const navRoutes = {{}};
      win().localStorage.setItem('ccu:drive', d2);
      const handoffNav = async (hash, expectedPath, label) => {{
        if (!win().location.search.includes('shell=drive')) {{
          frame.src = `/?shell=drive#/queue/${{dec1}}?drive=${{d1}}`;
          await waitFor(() => win().location.search.includes('shell=drive') && Boolean(doc()?.querySelector(`[data-answer="${{dec1}}"]`)), `init-${{label}}`);
        }}
        win().location.hash = hash;
        await waitFor(() => (
          win().location.search === ''
          && doc()?.querySelector('#navigation a.nav-link.active')?.getAttribute('href')?.split('?')[0] === expectedPath
          && Boolean(doc()?.querySelector('.drive-link.selected'))
        ), `nav-${{label}}`);
        await raf2();
        return {{
          search: win().location.search,
          shell: doc()?.documentElement?.dataset?.shell ?? null,
          hashPath: win().location.hash.split('?')[0],
          hashDrive: hashDrive(),
          selectedDrive: doc()?.querySelector('.drive-link.selected')?.dataset?.drive ?? null,
          activeHref: doc()?.querySelector('#navigation a.nav-link.active')?.getAttribute('href')?.split('?')[0] ?? '',
          hasPick: Boolean(doc()?.querySelector('.ds-pick-btn, [data-answer]')),
        }};
      }};
      for (const name of ['now', 'agents', 'history']) {{
        navRoutes[name] = await handoffNav(`#/${{name}}`, `#/${{name}}`, name);
      }}
      navRoutes.explicit = await handoffNav(`#/now?drive=${{d2}}`, '#/now', 'explicit');

      document.documentElement.dataset.probe = JSON.stringify({{
        afterFastGetUndo, afterHeldGetUndo, conflictSnap, afterKeyU, navRoutes,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(
            f"{base}probe.html", tmp_path / "preview-matrix-fixes", size=(1280, 720), wait=wait_js
        )
    finally:
        release_get.set()
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    for snap in (got["afterFastGetUndo"], got["afterHeldGetUndo"]):
        assert snap["hasPick"] is True and snap["recorded"] == [] and snap["undoLabel"] is None
        assert "Saved" not in snap["receipt"] and "1 waiting on you" in snap["state"]
    assert got["afterHeldGetUndo"]["cachedOpen"] is True

    conflict = got["conflictSnap"]
    assert "Already answered: “Allow overlap”" in conflict["receipt"] and "Keep single" in conflict["receipt"]
    assert "Saved" not in conflict["receipt"]
    assert conflict["undoLabel"] == "Undo “Allow overlap”"
    assert got["afterKeyU"]["hasPick"] is True and "Undone" in got["afterKeyU"]["receipt"]
    assert daemon.state[dec1].open is True and daemon.state[dec1].answer is None

    for name in ("now", "agents", "history"):
        assert got["navRoutes"][name] == {
            "search": "",
            "shell": None,
            "hashPath": f"#/{name}",
            "hashDrive": d1,
            "selectedDrive": d1,
            "activeHref": f"#/{name}",
            "hasPick": False,
        }
    assert got["navRoutes"]["explicit"] == {
        "search": "",
        "shell": None,
        "hashPath": "#/now",
        "hashDrive": d2,
        "selectedDrive": d2,
        "activeHref": "#/now",
        "hasPick": False,
    }


@pytest.mark.anyio
async def test_drive_shell_hands_off_pr_item_links_without_open_approval_to_classic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_280.0)
    daemon.submit("owner.said", "web/cedar", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    task_a = next(t.id for t in daemon.state.of(Task) if t.ask == d_a)
    run_a = next(r.id for r in daemon.state.of(Run) if r.about == task_a)

    pr_open, pr_merged, pr_approved = "acme/cedar#11", "acme/cedar#12", "acme/cedar#13"
    h3 = "3" * 40
    daemon.submit("change.reported", pr_open, {"run": run_a, "head": H1})
    daemon.submit(
        "change.read",
        pr_open,
        {"asked": H1, "head": H1, **READ, "title": "feat: Add cedar index", "branch": "cedar-index"},
    )
    daemon.submit("change.reported", pr_merged, {"run": run_a, "head": H2})
    daemon.submit(
        "change.read",
        pr_merged,
        {"asked": H2, "head": H2, **READ, "title": "fix: Prune cedar cache", "state": "merged", "branch": "cedar-prune"},
    )
    daemon.submit("change.reported", pr_approved, {"run": run_a, "head": h3})
    daemon.submit(
        "change.read",
        pr_approved,
        {"asked": h3, "head": h3, **READ, "title": "feat: Rotate cedar keys", "branch": "cedar-keys"},
    )
    daemon.submit("change.graded", pr_approved, {"head": h3, "read": h3, "kind": None, "verdict": "green"})
    app_id = daemon.state[pr_approved].approval
    assert daemon.state[pr_open].approval is None and daemon.state[pr_merged].status == "merged"
    assert app_id is not None and daemon.state[app_id].open

    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Keep weekly archive?",
                "blocks": [{"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]}],
            }
        },
    )
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_a,
        {
            "page": f"page-{dec_a}",
            "title": "Keep weekly archive?",
            "blocks": [
                {
                    "kind": "text",
                    "text": (
                        f"PRs: {{{pr_open}|Open PR 11}} · {{{pr_merged}|Merged PR 12}} · "
                        f"{{{pr_approved}|Approved PR 13}}"
                    ),
                }
            ],
        },
    )

    channel = web.Web(daemon)
    orig_act = channel.act
    act_posts: list[tuple[str, str, str | None]] = []

    async def wrapped_act(body: Mapping[str, Any], allowed: bool) -> tuple[int, bytes]:
        act_posts.append((body["action"], str(body.get("value", "")), body.get("head")))
        return await orig_act(body, allowed)

    monkeypatch.setattr(channel, "act", wrapped_act)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"

    init_barrier = """(() => {
      if (!location.search.includes('shell=drive')) return;
      let sawMessage = false;
      window.__ccuInitReady = new Promise((resolve) => {
        const check = () => {
          if (sawMessage && document.querySelector('.ds-detail-fold > summary')) {
            obs.disconnect();
            resolve(true);
          }
        };
        const NativeEventSource = window.EventSource;
        window.EventSource = class extends NativeEventSource {
          constructor(...args) {
            super(...args);
            this.addEventListener('message', () => {
              sawMessage = true;
              queueMicrotask(check);
            });
          }
        };
        const obs = new MutationObserver(check);
        obs.observe(document, { childList: true, subtree: true });
        check();
      });
    })();"""

    async def drive_handoff(
        devtools: picture.DevTools, url: str, size: tuple[int, int], *_: object
    ) -> tuple[str, bytes]:
        metrics = {"width": size[0], "height": size[1], "deviceScaleFactor": 1, "mobile": False}
        tab, session = "", ""

        async def goto(target: str) -> None:
            nonlocal tab, session
            if tab:
                await devtools.call("Target.closeTarget", {"targetId": tab})
            tab = (await devtools.call("Target.createTarget", {"url": "about:blank", "newWindow": True}))["targetId"]
            session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
            await devtools.call("Page.enable", session=session)
            await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
            await devtools.call("Page.addScriptToEvaluateOnNewDocument", {"source": init_barrier}, session)
            nav = await devtools.call("Page.navigate", {"url": target}, session)
            await devtools.loaded(nav["loaderId"])

        async def click(finder: str, label: str) -> None:
            x, y = await _cdp_hit(devtools, session, finder, label)
            await _cdp_click(devtools, session, x, y)

        def cc_link(pr_id: str) -> str:
            route = f"#/item/{quote(pr_id, safe='')}"
            return (
                "document.querySelector('#ds-cc-page')?.shadowRoot"
                f"?.querySelector({json.dumps(f'button.cc-link[data-cc-open=\"{route}\"]')})"
            )

        async def wait_classic_pr(pr_id: str, title: str, label: str, expect_review: bool = False) -> dict[str, Any]:
            return await _cdp_poll(
                devtools,
                session,
                f"""(() => {{
                  const p = document.querySelector('article.item-page.pr-item-page[data-key="item-{pr_id}"] cc-page.pr-card-page');
                  const root = p?.shadowRoot;
                  const reviewed = {json.dumps(not expect_review)}
                    || (document.querySelector('[data-key="receipt-review:{pr_id}"]')?.textContent ?? '').includes('✓ Sent');
                  if (location.search !== '' || !root?.textContent?.includes({json.dumps(title)}) || !reviewed) return null;
                  return {{
                    search: location.search,
                    hashPath: decodeURIComponent(location.hash.split('?')[0]),
                    hasTitle: root.textContent.includes({json.dumps(title)}),
                    blockOptions: p?.doc?.blocks?.[0]?.options ?? null,
                    hasPick: Boolean(document.querySelector('.ds-pick-btn, [data-answer]')),
                    pickButtons: [...root.querySelectorAll('button')].map((b) => b.textContent.trim()).filter((t) => /^(?:Merge|Hold)$/i.test(t)),
                  }};
                }})()""",
                label,
            )

        async def open_decision_links(tag: str) -> None:
            await goto(f"{base}?shell=drive&clearCache=1#/queue/{dec_a}?drive={d_a}")
            try:
                ready = await asyncio.wait_for(devtools.evaluate("window.__ccuInitReady", session), 8.0)
            except TimeoutError:
                ready = False
            if not ready:
                raise AssertionError(f"timeout:init-{tag}")
            await click("document.querySelector('.ds-detail-fold > summary')", f"fold-{tag}")
            await _cdp_poll(
                devtools,
                session,
                f"Boolean({cc_link(pr_open)}) && Boolean({cc_link(pr_merged)}) && Boolean({cc_link(pr_approved)})",
                f"links-{tag}",
            )

        await open_decision_links("open-pr")
        await click(cc_link(pr_open), "click-open-pr")
        open_click = await wait_classic_pr(pr_open, "Add cedar index", "open-pr-classic", True)
        await devtools.evaluate("history.back(); true", session)
        after_back = await _cdp_poll(
            devtools,
            session,
            """(() => location.search.includes('shell=drive')
              && (document.querySelector('.ds-question')?.textContent ?? '').includes('Keep weekly archive?')
              ? { shell: document.documentElement.dataset.shell ?? null } : null)()""",
            "back-from-open",
        )

        await open_decision_links("merged-pr")
        await click(cc_link(pr_merged), "click-merged-pr")
        merged_click = await wait_classic_pr(pr_merged, "Prune cedar cache", "merged-pr-classic")

        await goto(f"{base}?shell=drive&clearCache=1#/item/{quote(pr_open, safe='')}?drive={d_a}")
        open_direct = await wait_classic_pr(pr_open, "Add cedar index", "open-pr-direct", True)

        await goto(f"{base}?shell=drive&clearCache=1#/item/{quote(pr_merged, safe='')}?drive={d_a}")
        merged_direct = await wait_classic_pr(pr_merged, "Prune cedar cache", "merged-pr-direct")

        await open_decision_links("approved-pr")
        await click(cc_link(pr_approved), "click-approved-pr")
        merge_sel = f'[data-answer="{app_id}"][data-value="Merge"][data-head="{h3}"]'
        approved_click = await _cdp_poll(
            devtools,
            session,
            f"""(() => {{
              const btn = document.querySelector({json.dumps(merge_sel)});
              if (!location.search.includes('shell=drive') || !btn) return null;
              return {{
                search: location.search,
                question: document.querySelector('.ds-question')?.textContent?.trim() ?? '',
                answer: btn.dataset.answer ?? null,
                head: btn.dataset.head ?? null,
              }};
            }})()""",
            "approved-click",
        )
        await devtools.evaluate(
            """(() => {
              window.__mergeTrusted = false;
              window.addEventListener('click', (e) => {
                if (e.target?.closest?.('[data-answer]') && e.isTrusted) window.__mergeTrusted = true;
              }, true);
            })()""",
            session,
        )
        await click(f"document.querySelector({json.dumps(merge_sel)})", "submit-merge")
        merged_submit = await _cdp_poll(
            devtools,
            session,
            f"""(() => {{
              const receipt = document.querySelector('[data-key="receipt-{app_id}"]')?.textContent?.trim() ?? '';
              return receipt.includes('Saved') ? {{ receipt, trusted: Boolean(window.__mergeTrusted) }} : null;
            }})()""",
            "merge-saved",
        )
        return json.dumps(
            {
                "openClick": open_click,
                "afterBack": after_back,
                "mergedClick": merged_click,
                "openDirect": open_direct,
                "mergedDirect": merged_direct,
                "approvedClick": approved_click,
                "mergedSubmit": merged_submit,
            }
        ), b""

    monkeypatch.setattr(picture, "drive", drive_handoff)
    try:
        probe, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_a}?drive={d_a}",
            tmp_path / "pr-item-handoff",
            size=(1280, 720),
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(probe)
    for key, pr_id in (("openClick", pr_open), ("openDirect", pr_open), ("mergedClick", pr_merged), ("mergedDirect", pr_merged)):
        assert got[key] == {
            "search": "",
            "hashPath": f"#/item/{pr_id}",
            "hasTitle": True,
            "blockOptions": None,
            "hasPick": False,
            "pickButtons": [],
        }
    assert got["afterBack"] == {"shell": "drive"}
    assert "shell=drive" in got["approvedClick"]["search"]
    assert got["approvedClick"]["question"] == "Rotate cedar keys"
    assert got["approvedClick"]["answer"] == app_id and got["approvedClick"]["head"] == h3
    assert got["mergedSubmit"]["trusted"] is True
    assert "✓ Saved · Merge" in got["mergedSubmit"]["receipt"]
    assert act_posts == [
        (f"review:{pr_open}", "", None),
        (f"review:{pr_open}", "", None),
        (f"answer:{app_id}", "Merge", h3),
    ]
    assert daemon.state[app_id].open is False and daemon.state[app_id].answer == "Merge"
    assert daemon.state[pr_approved].approved == h3
    assert daemon.state[pr_approved].tap is not None
    assert (daemon.state[pr_approved].tap["answer"], daemon.state[pr_approved].tap["head"]) == ("Merge", h3)
    assert daemon.state[dec_a].open is True and daemon.state[dec_a].answer is None


@pytest.mark.anyio
async def test_drive_shell_wrong_drive_queue_link_never_shows_another_decisions_picks(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_285.0)
    daemon.submit("owner.said", "web/da", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit("decide", d_a, {"doc": QUESTION | {"title": "Keep weekly archive?"}})

    daemon.submit("owner.said", "web/db", {"text": "Linden ledger"})
    d_b = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_b, {"question": "route", "lane": "lane-linden", "channel": None})
    daemon.submit("task", d_b, {"brief": "Ledger replay check", "needs": {"node": "work"}})
    daemon.submit("decide", d_b, {"doc": QUESTION | {"title": "Prune cold snapshots?"}})
    dec_b = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = """(async () => {
      await window.__ccuReady();
      document.documentElement.dataset.probe = JSON.stringify({
        id: document.querySelector('[data-missing-item]')?.dataset.missingItem ?? null,
        hasCard: Boolean(document.querySelector('.ds-card')),
        picks: document.querySelectorAll('[data-answer], .ds-pick-btn').length,
      });
    })()"""

    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_b}?drive={d_a}",
            tmp_path / "wrong-drive",
            size=(1280, 720),
            wait=wait_js,
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got == {"id": dec_b, "hasCard": False, "picks": 0}


@pytest.mark.anyio
async def test_drive_shell_desktop_nav_clears_header_with_handoff_notice(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_290.0)
    daemon.submit("owner.said", "web/da", {"text": "Cedar archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d_a, {"brief": "Replay snapshot benchmark", "needs": {"node": "work"}})
    task_id = next(t.id for t in daemon.state.of(Task) if t.ask == d_a)
    long_blocks = [
        {"kind": "text", "text": f"Evidence: {{{task_id}|Replay benchmark}}"},
        *[
            {"kind": "text", "text": f"Retention detail {i}: " + ("weekly snapshot verification " * 14)}
            for i in range(1, 16)
        ],
    ]
    daemon.submit(
        "decide",
        d_a,
        {
            "doc": {
                "title": "Keep weekly archive?",
                "blocks": [
                    {"kind": "text", "text": "Review archive retention before picking."},
                    {"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]},
                ],
            }
        },
    )
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_a,
        {"page": f"page-{dec_a}", "title": "Keep weekly archive?", "blocks": long_blocks},
    )
    daemon.submit("decide", d_a, {"doc": QUESTION | {"title": "Prune cold snapshots?"}})

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const decA = {json.dumps(dec_a)}, taskId = {json.dumps(task_id)};
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label, ms = 8000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = () => {{
          let ok = false;
          try {{ ok = Boolean(pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const findCcLink = (route) => document.querySelector('#ds-cc-page')?.shadowRoot?.querySelector(`button.cc-link[data-cc-open="${{route}}"]`);
      const measure = () => {{
        const header = document.querySelector('#ds-header').getBoundingClientRect();
        const nav = document.querySelector('#ds-nav').getBoundingClientRect();
        const head = document.querySelector('.ds-nav-head').getBoundingClientRect();
        const first = document.querySelector('.ds-nav-list .ds-nav-item');
        const firstRect = first.getBoundingClientRect();
        const cx = firstRect.left + firstRect.width / 2;
        return {{
          scrollY: Math.round(window.scrollY),
          notice: Boolean(document.querySelector('[data-deferred-handoff]')),
          headerHeight: Math.round(header.height),
          headerBottom: Math.round(header.bottom),
          navTop: Math.round(nav.top),
          navBottom: Math.round(nav.bottom),
          headTop: Math.round(head.top),
          firstTop: Math.round(firstRect.top),
          topHit: document.elementFromPoint(cx, firstRect.top + 4)?.closest('.ds-nav-item') === first,
          midHit: document.elementFromPoint(cx, firstRect.top + firstRect.height / 2)?.closest('.ds-nav-item') === first,
        }};
      }};

      await window.__ccuReady();
      await waitFor(() => document.querySelector('.ds-detail-fold > summary') && document.querySelector('.ds-nav-list .ds-nav-item'), 'init');
      document.querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => findCcLink(`#/item/${{taskId}}`) && document.documentElement.scrollHeight > window.innerHeight + 250, 'details');
      window.scrollTo(0, 300);
      await raf2();
      const control = measure();

      document.querySelector(`[data-toggle-ask="${{decA}}"]`).click();
      await waitFor(() => document.querySelector('#ds-ask-input'), 'ask-open');
      const box = document.querySelector('#ds-ask-input');
      box.value = 'Check snapshot retention window';
      box.dispatchEvent(new Event('input', {{ bubbles: true }}));
      findCcLink(`#/item/${{taskId}}`).click();
      await waitFor(() => document.querySelector('[data-deferred-handoff]'), 'handoff-notice');
      window.scrollTo(0, 300);
      await raf2();
      const withNotice = measure();

      document.querySelector('[data-dismiss-handoff]').click();
      await waitFor(() => !document.querySelector('[data-deferred-handoff]'), 'dismiss-notice');
      await raf2();
      const afterDismiss = measure();

      document.documentElement.dataset.probe = JSON.stringify({{ control, withNotice, afterDismiss }});
    }})()"""

    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_a}?drive={d_a}",
            tmp_path / "nav-offset",
            size=(1280, 800),
            wait=wait_js,
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    control, notice, dismissed = got["control"], got["withNotice"], got["afterDismiss"]
    for snap in (control, notice, dismissed):
        assert snap["scrollY"] >= 250
        assert snap["navTop"] >= snap["headerBottom"] + 10
        assert snap["headTop"] >= snap["headerBottom"]
        assert snap["firstTop"] >= snap["headerBottom"]
        assert snap["navBottom"] <= 800
        assert snap["topHit"] is True and snap["midHit"] is True
    assert control["notice"] is False and notice["notice"] is True and dismissed["notice"] is False
    assert notice["headerHeight"] > control["headerHeight"]
    assert notice["navTop"] > control["navTop"]
    assert dismissed["headerHeight"] == control["headerHeight"]
    assert dismissed["navTop"] == control["navTop"]


@pytest.mark.anyio
async def test_drive_shell_phone_packs_decision_card_below_nav(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_300.0)
    daemon.submit("owner.said", "web/d1", {"text": "Harbor archive"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-harbor", "channel": None})
    daemon.submit("task", d1, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Keep weekly archive?"}})

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait = """(async () => {
      await window.__ccuReady();
      await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const nav = document.querySelector('.ds-nav').getBoundingClientRect();
      const card = document.querySelector('.ds-card').getBoundingClientRect();
      document.documentElement.dataset.probe = JSON.stringify({
        banner: Boolean(document.querySelector('[data-deferred-handoff], .ds-rec-banner, .ds-receipt:not(:empty)')),
        gap: Math.round(card.top - nav.bottom),
      });
    })()"""
    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue?drive={d1}", tmp_path / "phone-gap", size=(390, 844), wait=wait
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    assert got["banner"] is False
    assert 0 <= got["gap"] <= 16


@pytest.mark.anyio
async def test_drive_shell_phone_nav_scrolls_row_without_resetting_document_scroll(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_310.0)
    daemon.submit("owner.said", "web/d1", {"text": "Harbor archive"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-harbor", "channel": None})
    daemon.submit("task", d1, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Choose cold storage window?"}})
    dec_first = f"dec-{daemon.state.seq}"
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Retain weekly archive copy?"}})
    daemon.submit(
        "decide",
        d1,
        {
            "doc": {
                "title": "Keep rolling backup tier?",
                "blocks": [
                    {"kind": "text", "text": "Compare backup tiers before picking."},
                    {"kind": "options", "options": [{"label": "Keep"}, {"label": "Daily"}]},
                ],
            }
        },
    )
    dec_selected = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec_selected,
        {
            "page": f"page-{dec_selected}",
            "title": "Keep rolling backup tier?",
            "blocks": [
                {"kind": "text", "text": f"Tier note {i}: " + ("rolling archive verification " * 14)}
                for i in range(1, 16)
            ],
        },
    )
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Rotate staging snapshot key?"}})

    channel, orig_served = web.Web(daemon), web.served

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/test/answer-first":
            daemon.submit("decision.answered", dec_first, {"answer": "Yes", "source": "slack"})
            return 200, picture.response(200, b"ok", "text/plain")
        return orig_served(path, token, accept)

    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const decSelected = {json.dumps(dec_selected)};
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred, label, ms = 8000) => new Promise((r, rej) => {{
        const end = performance.now() + ms;
        const tick = () => {{
          let ok = false;
          try {{ ok = Boolean(pred()); }} catch {{}}
          if (ok) r();
          else if (performance.now() > end) rej(new Error(`timeout:${{label}}`));
          else requestAnimationFrame(tick);
        }};
        tick();
      }});
      const measure = () => {{
        const row = document.querySelector('.ds-nav-list');
        const chip = row.querySelector('.ds-nav-item.selected');
        const rowRect = row.getBoundingClientRect();
        const chipRect = chip.getBoundingClientRect();
        return {{
          scrollY: Math.round(window.scrollY),
          rowScrollLeft: Math.round(row.scrollLeft),
          rowOverflow: row.scrollWidth > row.clientWidth,
          chipInRow: chipRect.left >= rowRect.left - 1 && chipRect.right <= rowRect.right + 1,
        }};
      }};

      await window.__ccuReady();
      await waitFor(
        () => document.querySelector('.ds-detail-fold > summary')
          && document.querySelector('.ds-nav-list .ds-nav-item.selected'),
        'init',
      );
      await raf2();
      const initial = measure();

      document.querySelector('.ds-detail-fold > summary').click();
      await waitFor(() => document.documentElement.scrollHeight > window.innerHeight + 650, 'details');
      window.scrollTo(0, 600);
      await raf2();
      const before = measure();

      document.querySelector(`[data-inspect-opt="${{decSelected}}"][data-opt-label="Daily"]`).click();
      await waitFor(
        () => document.querySelector('.ds-opt-row.focused .ds-opt-label')?.textContent?.trim() === 'Daily',
        'tap',
      );
      await raf2();
      const afterTap = measure();

      await fetch('/test/answer-first');
      await waitFor(() => document.querySelector('.ds-state')?.textContent?.includes('3 waiting on you'), 'stream');
      await raf2();
      const afterStream = measure();

      document.documentElement.dataset.probe = JSON.stringify({{ initial, before, afterTap, afterStream }});
    }})()"""

    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_selected}?drive={d1}",
            tmp_path / "phone-nav-scroll",
            size=(390, 844),
            wait=wait_js,
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(html.unescape(re.search(r'data-probe="([^"]*)"', dom)[1]))
    initial, before, after_tap, after_stream = got["initial"], got["before"], got["afterTap"], got["afterStream"]
    assert initial["rowOverflow"] is True and initial["rowScrollLeft"] > 0 and initial["chipInRow"] is True
    assert before["scrollY"] >= 550
    for snap in (after_tap, after_stream):
        assert snap["scrollY"] == before["scrollY"]
        assert snap["rowOverflow"] is True and snap["chipInRow"] is True
    assert after_stream["rowScrollLeft"] < after_tap["rowScrollLeft"]


@pytest.mark.anyio
async def test_drive_shell_phone_nav_keeps_scrolled_and_focused_chip_across_redraws(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_320.0)
    daemon.submit("owner.said", "web/d1", {"text": "Cedar catalog"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d1, {"brief": "Initial catalog check", "needs": {"node": "work"}})
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Keep quarterly catalog snapshot archive?"}})
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Archive expired vendor release drafts?"}})
    dec_b = f"dec-{daemon.state.seq}"
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Pin regional mirror sync cadence?"}})
    dec_c = f"dec-{daemon.state.seq}"
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Prune stale preview manifest records?"}})
    dec_d = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_act = channel.act
    writes: list[dict[str, Any]] = []

    async def wrapped_act(body: Mapping[str, Any], allowed: bool) -> tuple[int, bytes]:
        writes.append(dict(body))
        return await orig_act(body, allowed)

    monkeypatch.setattr(channel, "act", wrapped_act)
    monkeypatch.setitem(CAPS, 2, 12)
    monkeypatch.setattr(web, "COALESCE", 0.05)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    runs = sum(1 for r in web.project(daemon.state, daemon.now(), d1)["runs"] if r["live"])
    raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"
    sel_a = f'.ds-nav-list li[data-key="nav-{dec_a}"] a'
    sel_b = f'.ds-nav-list li[data-key="nav-{dec_b}"] a'
    sel_c = f'.ds-nav-list li[data-key="nav-{dec_c}"] a'
    sel_d = f'.ds-nav-list li[data-key="nav-{dec_d}"] a'

    async def drive_nav(devtools: picture.DevTools, url: str, size: tuple[int, int], *_: object) -> tuple[str, bytes]:
        nonlocal runs
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.bringToFront", {}, session)
        metrics = {"width": size[0], "height": size[1], "deviceScaleFactor": 1, "mobile": True}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        await devtools.call("Emulation.setTouchEmulationEnabled", {"enabled": True, "maxTouchPoints": 1}, session)

        async def open_url(tag: str) -> None:
            target = url.replace("clearCache=1", f"clearCache=1&vp={tag}")
            await devtools.loaded((await devtools.call("Page.navigate", {"url": target}, session))["loaderId"])
            await devtools.evaluate(
                f"(async () => {{ await window.__ccuReady(); await {raf2};"
                " window.__trustedClicks = 0;"
                " window.addEventListener('click', (e) => {"
                " if (e.isTrusted) window.__trustedClicks += 1; }, true); })()",
                session,
            )

        async def measure() -> dict[str, Any]:
            return await devtools.evaluate(
                f"""(() => {{
                  const row = document.querySelector('.ds-nav-list');
                  const a = document.querySelector({json.dumps(sel_a)});
                  const c = document.querySelector({json.dumps(sel_c)});
                  const selEl = row.querySelector('.ds-nav-item.selected');
                  const sel = selEl?.closest('li')?.dataset.key ?? null;
                  const rr = row.getBoundingClientRect();
                  const ar = a.getBoundingClientRect();
                  const cr = c.getBoundingClientRect();
                  const sr = selEl?.getBoundingClientRect();
                  return {{
                    scrollY: Math.round(window.scrollY),
                    rowScrollLeft: Math.round(row.scrollLeft),
                    rowRight: rr.right,
                    rowMidY: rr.top + rr.height / 2,
                    aOffscreen: ar.right <= rr.left,
                    cInRow: cr.left >= rr.left - 1 && cr.right <= rr.right + 1,
                    selectedInRow: Boolean(sr) && sr.left >= rr.left - 1 && sr.right <= rr.right + 1,
                    cCenter: [cr.left + cr.width / 2, cr.top + cr.height / 2],
                    focusedIsC: document.activeElement === c,
                    selectedKey: sel,
                  }};
                }})()""",
                session,
            )

        async def trigger_redraw() -> None:
            nonlocal runs
            runs += 1
            daemon.submit("task", d1, {"brief": f"Background check {runs}", "needs": {"node": "work"}})
            channel.flush()
            await _cdp_poll(
                devtools,
                session,
                f'document.querySelector(".ds-state-runs")?.textContent?.trim() === "{runs} running"',
                f"runs-{runs}",
            )
            await devtools.evaluate(raf2, session)

        await open_url("swipe")
        for _ in range(4):
            snap = await measure()
            if snap["aOffscreen"] and snap["cInRow"]:
                break
            sx, sy, ts = snap["rowRight"] - 20, snap["rowMidY"], time.time()
            drag = [("touchStart", sx, ts)]
            drag += [("touchMove", sx - 220 * step / 12, ts + 0.016 * step) for step in range(1, 13)]
            drag += [("touchMove", sx - 220, ts + 0.35), ("touchEnd", None, ts + 0.37)]
            for kind, px, at in drag:
                pts = [] if px is None else [{"x": px, "y": sy, "id": 1}]
                ev = {"type": kind, "touchPoints": pts, "timestamp": at}
                await devtools.call("Input.dispatchTouchEvent", ev, session)
            await devtools.evaluate(raf2, session)
        before_swipe = await measure()
        await trigger_redraw()
        after_swipe = await measure()
        cx, cy = before_swipe["cCenter"]
        hit_expr = (
            f"document.elementFromPoint({cx}, {cy})?.closest('.ds-nav-item')"
            f" === document.querySelector({json.dumps(sel_c)})"
        )
        hit_is_c = await devtools.evaluate(hit_expr, session)
        await _cdp_touch(devtools, session, cx, cy)
        await _cdp_poll(
            devtools, session, f"Boolean(document.querySelector({json.dumps(sel_c + '.selected')}))", "tap-c"
        )
        trusted_clicks = await devtools.evaluate("window.__trustedClicks", session)

        await open_url("tab")
        is_c_focused = f"document.activeElement === document.querySelector({json.dumps(sel_c)})"
        for _ in range(12):
            for kind in ("rawKeyDown", "keyUp"):
                key = {"type": kind, "key": "Tab", "code": "Tab", "windowsVirtualKeyCode": 9, "nativeVirtualKeyCode": 9}
                await devtools.call("Input.dispatchKeyEvent", key, session)
            if await devtools.evaluate(is_c_focused, session):
                break
        await devtools.evaluate(raf2, session)
        before_tab = await measure()
        await trigger_redraw()
        after_tab = await measure()
        for kind in ("keyDown", "keyUp"):
            key = {"type": kind, "key": "j", "code": "KeyJ", "text": "j", "windowsVirtualKeyCode": 74}
            await devtools.call("Input.dispatchKeyEvent", key, session)
        await _cdp_poll(
            devtools, session, f"Boolean(document.querySelector({json.dumps(sel_b + '.selected')}))", "select-b"
        )
        await devtools.evaluate(raf2, session)
        after_select = await measure()

        await devtools.evaluate(f"location.hash = {json.dumps(f'#/queue/{dec_d}?drive={d1}')}", session)
        await _cdp_poll(
            devtools, session, f"Boolean(document.querySelector({json.dumps(sel_d + '.selected')}))", "hash-d"
        )
        await devtools.evaluate(raf2, session)
        after_hash_d = await measure()

        await devtools.evaluate(f"location.hash = {json.dumps(f'#/queue/{dec_a}?drive={d1}')}", session)
        await _cdp_poll(
            devtools, session, f"Boolean(document.querySelector({json.dumps(sel_a + '.selected')}))", "hash-a"
        )
        await devtools.evaluate(raf2, session)
        after_hash_a = await measure()

        return (
            json.dumps(
                {
                    "beforeSwipe": before_swipe,
                    "afterSwipe": after_swipe,
                    "hitIsC": hit_is_c,
                    "trustedClicks": trusted_clicks,
                    "beforeTab": before_tab,
                    "afterTab": after_tab,
                    "afterSelect": after_select,
                    "afterHashD": after_hash_d,
                    "afterHashA": after_hash_a,
                }
            ),
            b"",
        )

    try:
        monkeypatch.setattr(picture, "drive", drive_nav)
        probe, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_a}?drive={d1}",
            tmp_path / "phone-nav-input",
            size=(390, 844),
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(probe)
    before_swipe, after_swipe = got["beforeSwipe"], got["afterSwipe"]
    assert before_swipe["rowScrollLeft"] > 0 and before_swipe["aOffscreen"] is True and before_swipe["cInRow"] is True
    assert before_swipe["selectedKey"] == f"nav-{dec_a}"
    assert after_swipe["rowScrollLeft"] == before_swipe["rowScrollLeft"]
    assert after_swipe["aOffscreen"] is True and after_swipe["cInRow"] is True
    assert got["hitIsC"] is True and got["trustedClicks"] >= 1

    before_tab, after_tab, after_select = got["beforeTab"], got["afterTab"], got["afterSelect"]
    after_hash_d, after_hash_a = got["afterHashD"], got["afterHashA"]
    assert before_tab["focusedIsC"] is True and before_tab["rowScrollLeft"] > 0
    assert before_tab["aOffscreen"] is True and before_tab["cInRow"] is True
    assert after_tab["focusedIsC"] is True and after_tab["aOffscreen"] is True and after_tab["cInRow"] is True
    assert after_tab["rowScrollLeft"] == before_tab["rowScrollLeft"]
    assert after_select["focusedIsC"] is True and after_select["selectedKey"] == f"nav-{dec_b}"
    assert after_select["selectedInRow"] is True and after_select["rowScrollLeft"] < before_tab["rowScrollLeft"]
    assert after_select["scrollY"] == before_tab["scrollY"]
    assert after_hash_d["focusedIsC"] is True and after_hash_d["selectedKey"] == f"nav-{dec_d}"
    assert after_hash_d["selectedInRow"] is True and after_hash_d["aOffscreen"] is True
    assert after_hash_d["scrollY"] == before_tab["scrollY"]
    assert after_hash_a["focusedIsC"] is True and after_hash_a["selectedKey"] == f"nav-{dec_a}"
    assert after_hash_a["selectedInRow"] is True and after_hash_a["rowScrollLeft"] < after_hash_d["rowScrollLeft"]
    assert after_hash_a["scrollY"] == before_tab["scrollY"]
    assert writes == []


@pytest.mark.anyio
async def test_drive_shell_preserves_focus_and_scroll_across_stream_updates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_310.0)
    daemon.submit("owner.said", "web/da", {"text": "Harbor archive"})
    d_a = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_a, {"question": "route", "lane": "lane-harbor", "channel": None})
    daemon.submit("task", d_a, {"brief": "Initial archive pass", "needs": {"node": "work"}})
    task_a = next(t.id for t in daemon.state.of(Task) if t.ask == d_a)
    tall_doc = {
        "title": "Keep weekly archive?",
        "blocks": [
            {
                "kind": "text",
                "text": "Weekly snapshots retain cold audit checkpoints across archive rotations.",
            },
            {
                "kind": "options",
                "recommended": "Weekly",
                "reason": "Balances retention with predictable storage overhead.",
                "options": [
                    {
                        "label": name,
                        "detail": f"Run {name.lower()} archive snapshots across active replicas and retain checksums.",
                        "cost": f"Predictable {name.lower()} storage and verification overhead across shards.",
                    }
                    for name in ("Weekly", "Daily", "Monthly", "Manual")
                ],
            },
            {
                "kind": "table",
                "columns": ["Option", "Retention", "Recovery", "Storage"],
                "rows": [
                    ["Weekly", "90 days across cold buckets", "Under 15 minutes from last checkpoint", "1.4 TB/mo"],
                    ["Daily", "30 days across warm buckets", "Under 3 minutes from last checkpoint", "4.8 TB/mo"],
                    ["Monthly", "365 days across glacier buckets", "Under 2 hours from last checkpoint", "0.4 TB/mo"],
                    ["Manual", "Manual retention schedule", "Depends on last manual snapshot", "Variable"],
                ],
            },
        ],
    }
    daemon.submit("decide", d_a, {"doc": tall_doc})
    dec1 = f"dec-{daemon.state.seq}"
    daemon.submit(
        "page",
        dec1,
        {
            "page": f"page-{dec1}",
            "title": "Keep weekly archive?",
            "blocks": [
                {
                    "kind": "text",
                    "text": (
                        "Evidence: {lane-linden|Linden lane} · {lane-birch|Birch lane}"
                        f" · {{lane-alder|Alder lane}} · {{{task_a}|Harbor task}}"
                    ),
                }
            ],
        },
    )
    daemon.submit("decide", d_a, {"doc": QUESTION | {"title": "Prune stale shards?"}})
    dec2 = f"dec-{daemon.state.seq}"
    daemon.submit("decide", d_a, {"doc": QUESTION | {"title": "Verify manifest digest?"}})
    dec_ans = f"dec-{daemon.state.seq}"
    daemon.submit("decision.answered", dec_ans, {"answer": "Yes", "source": "web"})

    daemon.submit("owner.said", "web/db", {"text": "Linden ledger"})
    d_b = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d_b, {"question": "route", "lane": "lane-linden", "channel": None})
    daemon.submit("task", d_b, {"brief": "Ledger replay check", "needs": {"node": "work"}})
    daemon.submit("decide", d_b, {"doc": QUESTION | {"title": "Rotate ledger key?"}})
    for slug, title in (("birch", "Birch catalog"), ("alder", "Alder index")):
        daemon.submit("owner.said", f"web/d-{slug}", {"text": title})
        did = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", did, {"question": "route", "lane": f"lane-{slug}", "channel": None})
        daemon.submit("task", did, {"brief": f"{title} pass", "needs": {"node": "work"}})
        daemon.submit("decide", did, {"doc": QUESTION | {"title": f"Verify {slug} checksum?"}})

    channel = web.Web(daemon)
    orig_stream = channel.stream
    streams: list[asyncio.StreamWriter] = []
    held_lane: str | None = None
    probe_started, release_probe, probe_closed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        if held_lane and f"about={held_lane}" in query:
            probe_started.set()
            await release_probe.wait()
            try:
                await orig_stream(reader, writer, after, query)
            finally:
                probe_closed.set()
            return
        await orig_stream(reader, writer, after, query)

    monkeypatch.setitem(CAPS, 2, 16)
    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    runs = sum(1 for r in web.project(daemon.state, daemon.now(), d_a)["runs"] if r["live"])
    raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"
    href_b = f"/#/item/{task_a}"
    href_c = "/#/lane/lane-birch"
    origin = base.rstrip("/")

    def ckey(*parts: str) -> str:
        return json.dumps(list(parts), separators=(",", ":"))

    def handoff_opened(target_url: str, suffix: str) -> bool:
        return target_url in (f"{origin}{suffix}", f"{origin}{suffix}?drive={d_a}")

    async def drive_focus(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        nonlocal runs, held_lane
        tab, session = "", ""

        async def send_tab() -> None:
            for kind in ("rawKeyDown", "keyUp"):
                key = {"type": kind, "key": "Tab", "code": "Tab", "windowsVirtualKeyCode": 9, "nativeVirtualKeyCode": 9}
                await devtools.call("Input.dispatchKeyEvent", key, session)

        async def send_enter() -> None:
            for kind in ("keyDown", "keyUp"):
                key = {
                    "type": kind,
                    "key": "Enter",
                    "code": "Enter",
                    "text": "\r",
                    "windowsVirtualKeyCode": 13,
                    "nativeVirtualKeyCode": 13,
                }
                await devtools.call("Input.dispatchKeyEvent", key, session)

        async def page_targets() -> dict[str, str]:
            infos = (await devtools.call("Target.getTargets"))["targetInfos"]
            return {t["targetId"]: t.get("url", "") for t in infos if t.get("type") == "page"}

        async def wait_new_tab(before: set[str], suffix: str) -> list[str]:
            end = time.monotonic() + 5.0
            while time.monotonic() < end:
                now = await page_targets()
                opened = [(tid, u) for tid, u in now.items() if tid not in before]
                if any(handoff_opened(u, suffix) for _, u in opened):
                    for tid, _ in opened:
                        await devtools.call("Target.closeTarget", {"targetId": tid})
                    await devtools.call("Page.bringToFront", {}, session)
                    await devtools.evaluate(raf2, session)
                    return [u for _, u in opened]
                await asyncio.sleep(0.05)
            raise AssertionError(f"timeout:new-tab:{suffix}")

        async def open_at(width: int, height: int, mobile: bool, tag: str = "") -> None:
            nonlocal tab, session
            if tab:
                await devtools.call("Target.closeTarget", {"targetId": tab})
            tab = (await devtools.call("Target.createTarget", {"url": "about:blank", "newWindow": True}))["targetId"]
            session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
            await devtools.call("Page.enable", session=session)
            await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
            await devtools.call("Page.bringToFront", {}, session)
            metrics = {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": mobile}
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
            target = url.replace("clearCache=1", f"clearCache=1&vp={tag or width}")
            await devtools.loaded((await devtools.call("Page.navigate", {"url": target}, session))["loaderId"])
            await devtools.evaluate(f"(async () => {{ await window.__ccuReady(); await {raf2}; }})()", session)

        async def check(
            selector: str,
            next_selector: str | None = None,
            *,
            open_switcher: bool = False,
            scroll_y: int = 0,
            add_decision: bool = False,
        ) -> dict[str, Any]:
            nonlocal runs
            prep = await devtools.evaluate(
                f"""(async () => {{
                  const sw = document.querySelector('.ds-switcher');
                  if (sw) sw.open = {json.dumps(open_switcher)};
                  window.scrollTo(0, {scroll_y});
                  await {raf2};
                  const el = document.querySelector({json.dumps(selector)});
                  el.focus({{ preventScroll: true }});
                  window.__kept = el;
                  return {{ focused: document.activeElement === el, y0: Math.round(window.scrollY) }};
                }})()""",
                session,
            )
            if add_decision:
                daemon.submit("decide", d_a, {"doc": QUESTION | {"title": "Compact index?"}})
                channel.flush()
                await _cdp_poll(
                    devtools,
                    session,
                    'document.querySelector(".ds-nav-count")?.textContent?.trim() === "3"',
                    "nav-count-3",
                )
            else:
                runs += 1
                daemon.submit("task", d_a, {"brief": f"Background check {runs}", "needs": {"node": "work"}})
                channel.flush()
                await _cdp_poll(
                    devtools,
                    session,
                    f'document.querySelector(".ds-state-runs")?.textContent?.trim() === "{runs} running"',
                    f"runs-{runs}",
                )
            after = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  return {{
                    sameNode: document.activeElement === window.__kept,
                    switcherOpen: Boolean(document.querySelector('.ds-switcher')?.open),
                    y1: Math.round(window.scrollY),
                  }};
                }})()""",
                session,
            )
            tab_ok = None
            tab_after = None
            if next_selector is not None:
                await send_tab()
                tab_after = await devtools.evaluate(
                    "(() => { const a = document.activeElement; return a ? `${a.tagName}:${a.className}` : null; })()",
                    session,
                )
                tab_ok = await devtools.evaluate(
                    f"document.activeElement === document.querySelector({json.dumps(next_selector)})",
                    session,
                )
            return {
                "focused": prep["focused"],
                "sameNode": after["sameNode"],
                "switcherOpen": after["switcherOpen"],
                "y0": prep["y0"],
                "scrollDelta": after["y1"] - prep["y0"],
                "tabOk": tab_ok,
                "tabAfter": tab_after,
            }

        async def check_handoff(width: int, height: int, mobile: bool, tag: str) -> dict[str, Any]:
            nonlocal runs, held_lane
            await open_at(width, height, mobile, tag)
            await devtools.evaluate(
                f"""(() => {{
                  window.__handoffClicks = [];
                  document.addEventListener('click', (e) => {{
                    const a = e.target?.closest?.('[data-handoff-new-tab]');
                    if (a) window.__handoffClicks.push(a.getAttribute('href'));
                  }}, true);
                  document.querySelector('.ds-detail-fold > summary').click();
                  document.querySelector({json.dumps(f'[data-toggle-ask="{dec1}"]')}).click();
                }})()""",
                session,
            )

            async def wait_handoff_links(label: str) -> None:
                await _cdp_poll(
                    devtools,
                    session,
                    f"""(() => {{
                      const root = document.querySelector('#ds-cc-page')?.shadowRoot;
                      return Boolean(
                        !document.hidden
                        && !document.querySelector('.ds-shell')?.inert
                        && !document.querySelector('.ds-state-wait.cached, .ds-state-refresh')
                        && document.querySelector('#ds-ask-input')
                        && root?.querySelector('button.cc-link[data-cc-open="#/item/lane-linden"]')
                        && root?.querySelector('button.cc-link[data-cc-open="#/item/lane-birch"]')
                        && root?.querySelector('button.cc-link[data-cc-open="#/item/lane-alder"]')
                        && root?.querySelector({json.dumps(f'button.cc-link[data-cc-open="#/item/{task_a}"]')})
                      );
                    }})()""",
                    label,
                )

            await wait_handoff_links(f"handoff-links-{tag}")
            await devtools.evaluate(
                """(() => {
                  const box = document.querySelector('#ds-ask-input');
                  box.value = 'Check archive retention';
                  box.dispatchEvent(new Event('input', { bubbles: true }));
                })()""",
                session,
            )

            async def click_link(route: str) -> None:
                await devtools.evaluate(
                    f"""document.querySelector('#ds-cc-page').shadowRoot
                      .querySelector({json.dumps(f'button.cc-link[data-cc-open="{route}"]')}).click()""",
                    session,
                )

            def arm_probe(lane: str) -> None:
                nonlocal held_lane
                held_lane = lane
                probe_started.clear()
                probe_closed.clear()
                release_probe.clear()

            async def focus_handoff(expected_href: str, label: str) -> dict[str, Any]:
                expr = (
                    "document.querySelector('[data-handoff-new-tab]')?.getAttribute('href') === "
                    f"{json.dumps(expected_href)}"
                )
                await _cdp_poll(devtools, session, expr, label)
                return await devtools.evaluate(
                    """(() => {
                      const notice = document.querySelector('[data-deferred-handoff]');
                      const el = document.querySelector('[data-handoff-new-tab]');
                      el.focus({ preventScroll: true });
                      window.__kept = el;
                      return {
                        focused: document.activeElement === el,
                        noticeKey: notice?.getAttribute('data-key') ?? null,
                        linkKey: el?.getAttribute('data-key') ?? null,
                      };
                    })()""",
                    session,
                )

            await click_link(f"#/item/{task_a}")
            r_prep = await focus_handoff(href_b, f"handoff-b-{tag}")
            runs += 1
            daemon.submit("task", d_a, {"brief": f"Background check {runs}", "needs": {"node": "work"}})
            channel.flush()
            await _cdp_poll(
                devtools,
                session,
                f'document.querySelector(".ds-state-runs")?.textContent?.trim() === "{runs} running"',
                f"runs-{runs}",
            )
            r_same = await devtools.evaluate(
                f"(async () => {{ await {raf2}; return document.activeElement === window.__kept; }})()",
                session,
            )
            before = set(await page_targets())
            await send_enter()
            r_opened = await wait_new_tab(before, href_b)
            await _cdp_poll(
                devtools, session, "!document.querySelector('[data-deferred-handoff]')", f"handoff-cleared-{tag}"
            )
            r_clicks = await devtools.evaluate("window.__handoffClicks.splice(0)", session)
            redraw = r_prep | {"sameNode": r_same, "opened": r_opened, "clicks": r_clicks}

            await wait_handoff_links(f"handoff-links-ready-{tag}")
            arm_probe("lane-linden")
            await click_link("#/item/lane-linden")
            await asyncio.wait_for(probe_started.wait(), timeout=5.0)
            await click_link(f"#/item/{task_a}")
            s_prep = await focus_handoff(href_b, f"handoff-b-superseded-{tag}")
            release_probe.set()
            await asyncio.wait_for(probe_closed.wait(), timeout=5.0)
            s_after = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  const notice = document.querySelector('[data-deferred-handoff]');
                  const link = document.querySelector('[data-handoff-new-tab]');
                  return {{
                    sameNode: document.activeElement === window.__kept,
                    keptConnected: Boolean(window.__kept?.isConnected),
                    href: link?.getAttribute('href') ?? null,
                    noticeKey: notice?.getAttribute('data-key') ?? null,
                    linkKey: link?.getAttribute('data-key') ?? null,
                  }};
                }})()""",
                session,
            )
            before = set(await page_targets())
            await send_enter()
            s_opened = await wait_new_tab(before, href_b)
            await _cdp_poll(
                devtools,
                session,
                "!document.querySelector('[data-deferred-handoff]')",
                f"handoff-superseded-cleared-{tag}",
            )
            s_clicks = await devtools.evaluate("window.__handoffClicks.splice(0)", session)
            superseded = s_prep | s_after | {"opened": s_opened, "clicks": s_clicks}

            await wait_handoff_links(f"handoff-links-replace-{tag}")
            await click_link(f"#/item/{task_a}")
            arm_probe("lane-birch")
            await click_link("#/item/lane-birch")
            await asyncio.wait_for(probe_started.wait(), timeout=5.0)
            c_prep = await focus_handoff(href_b, f"handoff-b-replace-{tag}")
            release_probe.set()
            await _cdp_poll(
                devtools,
                session,
                f"document.querySelector('[data-handoff-new-tab]')?.getAttribute('href') === {json.dumps(href_c)}",
                f"handoff-c-resolved-{tag}",
            )
            await asyncio.wait_for(probe_closed.wait(), timeout=5.0)
            c_after = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  const notice = document.querySelector('[data-deferred-handoff]');
                  const link = document.querySelector('[data-handoff-new-tab]');
                  return {{
                    sameNode: document.activeElement === window.__kept,
                    focusedNew: document.activeElement === link,
                    keptConnected: Boolean(window.__kept?.isConnected),
                    activeTag: document.activeElement?.tagName ?? null,
                    noticeKey: notice?.getAttribute('data-key') ?? null,
                    linkKey: link?.getAttribute('data-key') ?? null,
                  }};
                }})()""",
                session,
            )
            before = set(await page_targets())
            await send_enter()
            await devtools.evaluate(
                f"(async () => {{ await {raf2}; await new Promise((r) => setTimeout(r, 150)); }})()",
                session,
            )
            c_opened = [u for tid, u in (await page_targets()).items() if tid not in before]
            c_post = await devtools.evaluate(
                """(() => ({
                  clicks: window.__handoffClicks.splice(0),
                  noticeShown: Boolean(document.querySelector('[data-deferred-handoff]')),
                }))()""",
                session,
            )
            target_change = c_prep | c_after | c_post | {"opened": c_opened}

            arm_probe("lane-alder")
            await click_link("#/item/lane-alder")
            await asyncio.wait_for(probe_started.wait(), timeout=5.0)
            d_prep = await devtools.evaluate(
                """(() => {
                  const btn = document.querySelector('[data-dismiss-handoff]');
                  btn.focus({ preventScroll: true });
                  window.__kept = btn;
                  return {
                    focused: document.activeElement === btn,
                    dismissKey: btn?.getAttribute('data-key') ?? null,
                  };
                })()""",
                session,
            )
            await send_enter()
            await _cdp_poll(
                devtools, session, "!document.querySelector('[data-deferred-handoff]')", f"handoff-dismissed-{tag}"
            )
            release_probe.set()
            await asyncio.wait_for(probe_closed.wait(), timeout=5.0)
            d_after = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  return {{
                    sameNode: document.activeElement === window.__kept,
                    keptConnected: Boolean(window.__kept?.isConnected),
                    activeTag: document.activeElement?.tagName ?? null,
                    noticeShown: Boolean(document.querySelector('[data-deferred-handoff]')),
                  }};
                }})()""",
                session,
            )
            before = set(await page_targets())
            await send_enter()
            await devtools.evaluate(
                f"(async () => {{ await {raf2}; await new Promise((r) => setTimeout(r, 150)); }})()",
                session,
            )
            d_opened = [u for tid, u in (await page_targets()).items() if tid not in before]
            d_post = await devtools.evaluate(
                """(() => ({
                  clicks: window.__handoffClicks.splice(0),
                  noticeAfterEnter: Boolean(document.querySelector('[data-deferred-handoff]')),
                }))()""",
                session,
            )
            dismissed = d_prep | d_after | d_post | {"opened": d_opened}

            await click_link(f"#/item/{task_a}")
            m_prep = await focus_handoff(href_b, f"handoff-b-remove-{tag}")
            await devtools.evaluate(f"location.hash = {json.dumps(f'#/queue/{dec2}?drive={d_a}')}", session)
            await _cdp_poll(
                devtools, session, "!document.querySelector('[data-deferred-handoff]')", f"handoff-removed-{tag}"
            )
            m_after = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  return {{
                    sameNode: document.activeElement === window.__kept,
                    keptConnected: Boolean(window.__kept?.isConnected),
                    activeTag: document.activeElement?.tagName ?? null,
                  }};
                }})()""",
                session,
            )
            before = set(await page_targets())
            await send_enter()
            await devtools.evaluate(
                f"(async () => {{ await {raf2}; await new Promise((r) => setTimeout(r, 150)); }})()",
                session,
            )
            m_opened = [u for tid, u in (await page_targets()).items() if tid not in before]
            m_clicks = await devtools.evaluate("window.__handoffClicks.splice(0)", session)
            removed = m_prep | m_after | {"opened": m_opened, "clicks": m_clicks}

            held_lane = None
            return {
                "redraw": redraw,
                "superseded": superseded,
                "targetChange": target_change,
                "dismissed": dismissed,
                "removed": removed,
            }

        nav1 = f'.ds-nav-list li[data-key="nav-{dec1}"] a'
        nav2 = f'.ds-nav-list li[data-key="nav-{dec2}"] a'
        await open_at(1280, 720, False)
        desktop = {
            "switcher": await check(".ds-switcher > .ds-trigger", ".ds-keys-btn"),
            "switcherRow": await check(f'.ds-switcher .drive-link[data-drive="{d_b}"]', open_switcher=True),
            "shortcuts": await check(".ds-keys-btn", nav1),
            "waitingRow": await check(nav1, nav2),
            "answeredHeading": await check(".ds-answered-fold > summary", add_decision=True),
        }
        handoff_desktop = await check_handoff(1280, 720, False, "handoff-1280")
        await open_at(390, 844, True)
        phone = {
            "switcher": await check(".ds-switcher > .ds-trigger", nav1, scroll_y=140),
            "switcherRow": await check(
                f'.ds-switcher .drive-link[data-drive="{d_b}"]', open_switcher=True, scroll_y=140
            ),
            "waitingRow": await check(nav1, nav2),
        }
        handoff_phone = await check_handoff(390, 844, True, "handoff-390")
        return (
            json.dumps(
                {
                    "desktop": desktop,
                    "phone": phone,
                    "handoff": {"desktop": handoff_desktop, "phone": handoff_phone},
                }
            ),
            b"",
        )

    try:
        monkeypatch.setattr(picture, "drive", drive_focus)
        probe, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue?drive={d_a}", tmp_path / "focus", size=(1280, 720)
        )
    finally:
        held_lane = None
        release_probe.set()
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(probe)
    for name, res in got["desktop"].items():
        assert res["focused"] is True and res["sameNode"] is True and res["scrollDelta"] == 0, (name, res)
        if name == "switcherRow":
            assert res["switcherOpen"] is True
        if name in ("switcher", "shortcuts", "waitingRow"):
            assert res["tabOk"] is True, (name, res["tabAfter"])
    for name, res in got["phone"].items():
        assert res["focused"] is True and res["sameNode"] is True and res["scrollDelta"] == 0, (name, res)
        if name == "switcherRow":
            assert res["switcherOpen"] is True
        if name in ("switcher", "waitingRow"):
            assert res["tabOk"] is True, (name, res["tabAfter"])
        if name in ("switcher", "switcherRow"):
            assert res["y0"] > 0, (name, res)
    for vp, handoff in got["handoff"].items():
        redraw = handoff["redraw"]
        assert redraw["focused"] is True and redraw["sameNode"] is True, (vp, redraw)
        assert redraw["noticeKey"] == ckey("deferred-handoff", href_b), (vp, redraw)
        assert redraw["linkKey"] == ckey("handoff-link", href_b), (vp, redraw)
        assert any(handoff_opened(u, href_b) for u in redraw["opened"]) and redraw["clicks"] == [href_b], (vp, redraw)
        superseded = handoff["superseded"]
        assert superseded["focused"] is True and superseded["sameNode"] is True, (vp, superseded)
        assert superseded["keptConnected"] is True and superseded["href"] == href_b, (vp, superseded)
        assert superseded["noticeKey"] == ckey("deferred-handoff", href_b), (vp, superseded)
        assert superseded["linkKey"] == ckey("handoff-link", href_b), (vp, superseded)
        assert any(handoff_opened(u, href_b) for u in superseded["opened"]) and superseded["clicks"] == [href_b], (
            vp,
            superseded,
        )
        changed = handoff["targetChange"]
        assert changed["focused"] is True and changed["sameNode"] is False and changed["focusedNew"] is False, (
            vp,
            changed,
        )
        assert changed["keptConnected"] is False and changed["activeTag"] == "BODY", (vp, changed)
        assert changed["noticeKey"] == ckey("deferred-handoff", href_c), (vp, changed)
        assert changed["linkKey"] == ckey("handoff-link", href_c), (vp, changed)
        assert changed["opened"] == [] and changed["clicks"] == [] and changed["noticeShown"] is True, (vp, changed)
        dismissed = handoff["dismissed"]
        assert dismissed["focused"] is True and dismissed["dismissKey"] == ckey("handoff-dismiss", href_c), (
            vp,
            dismissed,
        )
        assert dismissed["sameNode"] is False and dismissed["keptConnected"] is False, (vp, dismissed)
        assert dismissed["activeTag"] == "BODY" and dismissed["noticeShown"] is False, (vp, dismissed)
        assert (
            dismissed["opened"] == [] and dismissed["clicks"] == [] and dismissed["noticeAfterEnter"] is False
        ), (vp, dismissed)
        removed = handoff["removed"]
        assert removed["focused"] is True and removed["sameNode"] is False and removed["keptConnected"] is False, (
            vp,
            removed,
        )
        assert removed["activeTag"] == "BODY" and removed["opened"] == [] and removed["clicks"] == [], (vp, removed)


@pytest.mark.anyio
@pytest.mark.parametrize("n", [1, 1000])
async def test_closed_ask_item_rows_keep_order_attempts_late_usage_and_redaction(n: int, tmp_path: Path) -> None:
    retry_brief, secret, tok = "Rebuild parser index", "ghp_1234567890abcdef", {"opus/input": 100}
    fail_tid, retry_tid, retry_rid, late_rid = f"task-{n + 1}", f"task-{n + 2}", f"run-{n + 2}", f"run-{n + 3}"

    def pair(i: int, brief: str, outcome: str = "ok", **kw: Any) -> tuple[Task, Run]:
        t = Task(id=f"task-{i}", wait=None, brief=brief, ask="ask-1", lane=MAIN, outcome=outcome)
        return t, Run(id=f"run-{i}", wait=None, role="builder", about=t.id, lane=MAIN, outcome=outcome, **kw)

    pairs = [
        *(pair(i, f"implement item {i}", dollars=0.25, tokens=tok) for i in range(1, n + 1)),
        pair(n + 1, retry_brief, "failed", result="timeout", dollars=0.1, tokens=tok),
        pair(n + 2, retry_brief, result=f"fixed {secret}", dollars=0.2, tokens=tok),
        pair(n + 3, "Audit late usage", "lost", finished=10.0),
    ]
    lane = Lane(id=MAIN, wait=None, channel="web://lane-main")
    ask = Ask(id="ask-1", wait=None, words="Ship release", source="web/1", lane=MAIN)
    state, kept = State().put(lane, ask, *(s for p in pairs for s in p)), [p for p in pairs if p[0].id != fail_tid]
    ask_row = web.item_row(state, "ask-1", 0.0)
    assert ask_row is not None and (ask_row["kind"], ask_row["open"], ask_row["his"]) == ("ask", False, True)
    assert ask_row["tasks"] == [t.id for t, _ in kept]
    attempt = [{"id": fail_tid, "role": "Builder", "status": "failed", "reason": "failed: timeout"}]
    for t, r in kept:
        row = web.item_row(state, t.id, 0.0)
        want = ("task", [r.id], "done" if t.outcome == "ok" else "stopped", t.outcome, t.brief)
        assert row is not None and tuple(row[k] for k in ("kind", "runs", "status", "outcome", "brief")) == want
        assert t.id != retry_tid or row["attempts"] == attempt
    story = Story()
    story.state = state
    assert (before := web.item_row(story.state, late_rid, 0.0)) is not None and before["dollars"] == 0.0
    assert story("run.usage", late_rid, dollars=1.25, tokens=tok, model="opus") == []
    after = web.item_row(story.state, late_rid, 0.0)
    assert after is not None and (after["dollars"], after["tokens"]) == (pytest.approx(1.25), tok)
    assert (after["model"], after["outcome"], after["finished"]) == ("opus", "lost", 10.0)
    assert story("run.usage", late_rid, dollars=9.99, tokens={"opus/input": 999}, model="sonnet") == []
    assert web.item_row(story.state, late_rid, 0.0) == after
    (daemon := Daemon(Log(tmp_path / "log.db"), {})).finish(story.state)
    channel, server, get = await serve_get(daemon)
    try:
        status, body = await get(f"/api/item/{retry_rid}", channel.token)
        assert status == b"HTTP/1.1 200 OK" and secret.encode() not in body
        got = json.loads(body)
        assert (got["kind"], got["result"], got["task_brief"]) == ("run", "fixed …", retry_brief)
    finally:
        server.close()
        daemon.log.db.close()


class MissingDriveWaiting(AssertionError): ...


@pytest.mark.xfail(strict=True, raises=MissingDriveWaiting, reason="cold drive rows omit waiting count")
def test_cold_drives_list_reports_waiting_counts_for_every_drive_row() -> None:
    story = Story()

    def ask(src: str, text: str, lane: str) -> str:
        story("owner.said", src, text=text)
        aid = f"ask-{story.state.seq}"
        story("judge.answered", aid, question="route", lane=lane, channel=None)
        return aid

    d_waiting = ask("web/waiting", "Older drive with decisions", "lane-waiting")
    story("task", d_waiting, brief="Work item", needs={"node": "work"})
    story("decide", d_waiting, doc=QUESTION | {"title": "Pick rollout?"})
    dec_open = f"dec-{story.state.seq}"
    story("decide", d_waiting, doc=QUESTION | {"title": "Keep archive?"})
    dec_answered = f"dec-{story.state.seq}"
    story("decision.answered", dec_answered, answer="Yes", source="web")

    d_empty = ask("web/empty", "Newer active drive", "lane-empty")
    story("task", d_empty, brief="Active work item", needs={"node": "work"})

    cold = web.project(story.state, story.at)
    views = {d: web.project(story.state, story.at, drive=d) for d in (d_waiting, d_empty, "")}
    assert cold["drive"] == d_waiting
    assert [r["id"] for r in cold["drives"]] == [d_empty, d_waiting, ""]
    assert all(v["drive"] == d and v["drives"] == cold["drives"] for d, v in views.items())
    assert ids(views[d_waiting]["queue"]) == [dec_open]
    answered = views[d_waiting]["decisions"][dec_answered]
    assert not answered["open"] and answered["answer"] == "Yes" and answered["undo_until"] == story.at + 600.0
    oracle = {d: len(v["queue"]) for d, v in views.items()}
    assert (oracle[d_waiting], oracle[d_empty], oracle[""]) == (1, 0, 0)
    assert all(v["band"]["decisions"] + v["band"]["changes"] == oracle[d] for d, v in views.items())

    if all("waiting" not in row for row in cold["drives"]):
        raise MissingDriveWaiting(f"cold drive rows omit waiting: {[r['id'] for r in cold['drives']]}")
    for row in cold["drives"]:
        assert "waiting" in row and type(row["waiting"]) is int and row["waiting"] == oracle[row["id"]]


def test_classic_undo_sends_captured_answer_seq_and_reconciles_409_winner_or_open() -> None:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    click_head = site.split("document.addEventListener('click', ", 1)[1]
    click_fn = click_head.split("\n});\n\ndocument.addEventListener('change'", 1)[0] + "\n}"
    key_fn = site.rsplit("document.addEventListener('keydown', ", 1)[1].split("\n});\n", 1)[0] + "\n}"
    script = "\n".join(
        [
            "const now = 1_700_000_100, future = now + 600;",
            "Date.now = () => now * 1000;",
            "let view = { drive: 'ask-1', queue: [], pages: {}, asks: {}, tasks: {}, runs: [], changes: {",
            "  'o/r#1': { id: 'o/r#1', title: 'Fix bug', head: 'h1', status: 'open',",
            "    approval: null, approval_id: 'dec-2', options: ['Hold', 'Merge'] },",
            "}, decisions: {",
            "  'dec-1': { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 10, answered_at: now - 5,",
            "    undo_until: future, picked: ['Yes'], options: ['Yes', 'No'] },",
            "  'dec-2': { id: 'dec-2', open: false, answer: 'Merge', answer_seq: 20, answered_at: now - 5,",
            "    undo_until: future, picked: ['Merge'], options: ['Hold', 'Merge'], change: 'o/r#1' },",
            "} };",
            "let route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "let lastAnswer = { id: 'dec-1', label: 'Yes', answer_seq: 10, drive: 'ask-1' }, focusId = 'dec-1';",
            "let focusIndex = 0, goKey = 0, undoneCalls = 0;",
            "const receipts = new Map(), drafts = new Map(), docs = new Map(), patched = {}, posts = [];",
            "const citeState = { id: null }, Element = Object, CSS = { escape: (s) => String(s) };",
            "const shown = () => [...`${choices(focusedItem)}${patched['#receipt'] ?? ''}`.matchAll(",
            '  /data-undo="([^"]*)"(?: data-answer-seq="(\\d+)")?( disabled)?/g)]',
            "  .map(([, undo, answerSeq, off]) => ({ dataset: { undo, answerSeq }, disabled: Boolean(off),",
            "    checkVisibility: () => true, getBoundingClientRect: () => ({ top: 0, bottom: 20, left: 0, right: 9 }),",
            "  }));",
            "const innerWidth = 1280, innerHeight = 720;",
            "const document = { activeElement: null, querySelectorAll: (s) => (s === '[data-undo]' ? shown() : []) };",
            "const patch = (s, h) => { patched[s] = h; };",
            "const $ = (s) => (s === 'meta[name=ccu-token]' ? { content: 'tok' } : null);",
            "const inline = (t) => esc(t), token = (s) => String(s), queueSlots = () => [];",
            "const humanizeRow = () => {}, humanizePageRows = () => {}, pageDecisionId = () => null;",
            "const isPrimaryDecision = () => false, link = (_h, t) => t, runChip = () => '';",
            "const thread = () => '', relatedItems = () => '';",
            "const subject = (id) => (id === 'o/r#1' ? { kind: 'Pull request', title: 'Fix bug',",
            "  data: view.changes['o/r#1'] } : null);",
            "const openComposer = () => {}, isQueuePage = () => true, step = () => {};",
            "const prStatus = () => ({ status: 'waiting', tone: 'neutral' });",
            "const parsePrBody = () => ({ media: [], diagrams: [], sections: {}, risk: '' });",
            "const formatPrTitle = (t) => t, prChecks = () => null, prReview = () => null;",
            "const prStack = () => null, prKey = (c) => c.id;",
            "const undone = () => { undoneCalls += 1; };",
            "const focusedItem = { id: 'dec-1', kind: 'decision', options: ['Yes', 'No'] };",
            "const prQueueItem = { id: 'dec-2', kind: 'change', change: 'o/r#1', title: 'Fix bug',",
            "  why: 'waiting on you', rank: 2, runs: [], options: ['Hold', 'Merge'] };",
            "const currentActionItem = () => focusedItem;",
            "const render = () => { renderReceipt(); };",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            *(
                fn(n)
                for n in (
                    "formatWhen",
                    "answeredText",
                    "actionReceipt",
                    "choices",
                    "renderReceipt",
                    "prCardBlock",
                    "prCardPage",
                    "renderHostedCard",
                    "focusCard",
                    "itemHTML",
                )
            ),
            fn("fetchItem", async_=True),
            "const pendingFetches = [], rawFetchItem = fetchItem;",
            "fetchItem = (...args) => { const p = rawFetchItem(...args); pendingFetches.push(p); return p; };",
            fn("act", async_=True),
            f"const onClick = {click_fn};",
            f"const onKey = {key_fn};",
            "const queue = [], itemQueue = [], serverDecisions = {};",
            "const resp = (status, data) => ({ status, ok: status >= 200 && status < 300, json: async () => data });",
            "globalThis.fetch = async (url, opts = {}) => {",
            "  const u = String(url);",
            "  if (u.startsWith('/api/item/')) {",
            "    const id = decodeURIComponent(u.slice('/api/item/'.length));",
            "    const next = itemQueue.length ? itemQueue.shift() : null;",
            "    if (next) return typeof next === 'function' ? await next(id) : next;",
            "    const row = serverDecisions[id];",
            "    return row ? resp(200, { kind: 'decision', ...row }) : resp(404, { error: 'missing' });",
            "  }",
            "  const body = JSON.parse(opts.body);",
            "  posts.push(body);",
            "  const next = queue.shift();",
            "  return typeof next === 'function' ? await next(body) : next;",
            "};",
            "const tick = () => new Promise((r) => setTimeout(r, 0));",
            "const drainFetches = () => Promise.all(pendingFetches.splice(0));",
            "const snapPrHosts = () => {",
            "  const queueHtml = focusCard(prQueueItem);",
            "  const queueDoc = docs.get('pr-focus-dec-2').blocks[0];",
            "  route = { page: 'item', id: 'o/r#1', params: new URLSearchParams() };",
            "  const itemHtml = itemHTML();",
            "  const itemDoc = docs.get('pr-item-o/r#1').blocks[0];",
            "  route = { page: 'queue', id: '', params: new URLSearchParams() };",
            "  const hostedHtml = renderHostedCard({ kind: 'pr', id: 'o/r#1', card: 'dec-2',",
            "    title: 'Fix bug', head: 'h1', status: 'open', options: ['Hold', 'Merge'] });",
            "  const hostedDoc = docs.get('pr-host-o/r#1').blocks[0];",
            "  return { queue: { html: queueHtml, doc: queueDoc }, item: { html: itemHtml, doc: itemDoc },",
            "    hosted: { html: hostedHtml, doc: hostedDoc } };",
            "};",
            "(async () => {",
            "  const initialChoices = choices(focusedItem);",
            "  let releaseHeld;",
            "  const heldReady = new Promise((r) => {",
            "    queue.push((b) => new Promise((res) => {",
            "      releaseHeld = () => res(resp(409, { error: 'Answer changed', answer: 'No', answer_seq: 12 }));",
            "      r(b);",
            "    }));",
            "  });",
            "  const btn = { dataset: { undo: 'dec-1', answerSeq: '10' } };",
            "  onClick({ target: { closest: (sel) => (sel === '[data-undo]' ? btn : null) } });",
            "  const heldBody = await heldReady;",
            "  view.decisions['dec-1'] = { ...view.decisions['dec-1'], answer: 'No', answer_seq: 12,",
            "    answered_at: now - 2, undo_until: future + 5, picked: ['No'] };",
            "  serverDecisions['dec-1'] = view.decisions['dec-1'];",
            "  releaseHeld();",
            "  await tick();",
            "  await drainFetches();",
            "  const afterWinner409 = {",
            "    choices: choices(focusedItem), footer: patched['#receipt'], undoneCalls, dec: view.decisions['dec-1'],",
            "  };",
            "  receipts.clear();",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 10,",
            "    answered_at: now - 5, undo_until: future, picked: ['Yes'], options: ['Yes', 'No'] };",
            "  let releaseStale409, releaseStaleItem;",
            "  const stale409Ready = new Promise((r) => {",
            "    queue.push(() => new Promise((res) => {",
            "      releaseStale409 = () => res(resp(409, { error: 'Answer changed', answer: 'No', answer_seq: 12 }));",
            "      r();",
            "    }));",
            "  });",
            "  const staleItemReady = new Promise((r) => {",
            "    itemQueue.push(() => new Promise((res) => {",
            "      releaseStaleItem = () => res(resp(200, { kind: 'decision', id: 'dec-1', open: false,",
            "        answer: 'Yes', answer_seq: 16, answered_at: now - 1, undo_until: future + 30,",
            "        picked: ['Yes'], options: ['Yes', 'No'] }));",
            "      r();",
            "    }));",
            "  });",
            "  const pendingStale409 = act('undo:dec-1', '',",
            "    { receiptId: 'dec-1', label: 'Undo', undo: true, answerSeq: 10 });",
            "  await stale409Ready;",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 16,",
            "    answered_at: now - 1, undo_until: future + 30, picked: ['Yes'], options: ['Yes', 'No'] };",
            "  releaseStale409();",
            "  await pendingStale409;",
            "  await staleItemReady;",
            "  const stale409Immediate = { dec: view.decisions['dec-1'], choices: choices(focusedItem) };",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: true, answer: null, answer_seq: null,",
            "    answered_at: null, undo_until: null, picked: [], options: ['Yes', 'No'] };",
            "  releaseStaleItem();",
            "  await drainFetches();",
            "  const staleItemVsStream = { dec: view.decisions['dec-1'], choices: choices(focusedItem) };",
            "  receipts.clear();",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 10,",
            "    answered_at: now - 5, undo_until: future, picked: ['Yes'], options: ['Yes', 'No'] };",
            "  serverDecisions['dec-1'] = { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 14,",
            "    answered_at: now - 1, undo_until: future + 10, picked: ['Yes'], options: ['Yes', 'No'] };",
            "  lastAnswer = { id: 'dec-1', label: 'Yes', answer_seq: 10, drive: 'ask-1' };",
            "  queue.push(resp(409, { error: 'Answer changed', answer: 'Yes', answer_seq: 14 }));",
            "  const sameLabelOk = await act('undo:dec-1', '',",
            "    { receiptId: 'dec-1', label: 'Undo', undo: true, answerSeq: 10 });",
            "  await drainFetches();",
            "  const afterSameLabel409 = {",
            "    ok: sameLabelOk, choices: choices(focusedItem), dec: view.decisions['dec-1'],",
            "  };",
            "  receipts.clear();",
            "  lastAnswer = { id: 'dec-1', label: 'Yes', answer_seq: 10, drive: 'ask-1' };",
            "  renderReceipt();",
            "  const supersededFooter = { footer: patched['#receipt'], lastAnswer };",
            "  serverDecisions['dec-1'] = { id: 'dec-1', open: true, answer: null, answer_seq: null,",
            "    answered_at: null, undo_until: null, picked: [], options: ['Yes', 'No'] };",
            "  queue.push(resp(409, { error: 'Already open', answer: null, answer_seq: null }));",
            "  onKey({ key: 'u', target: { closest: () => null }, preventDefault() {} });",
            "  await tick();",
            "  await drainFetches();",
            "  const afterOpen409 = { choices: choices(focusedItem), undoneCalls, dec: view.decisions['dec-1'] };",
            "  receipts.clear();",
            "  queue.push(resp(200, { seq: 18 }), resp(200, { seq: 19 }));",
            "  await act('answer:dec-1', 'Yes', { receiptId: 'dec-1', label: 'Yes', answer: true });",
            "  const afterOptimisticAnswer = actionReceipt('dec-1');",
            "  onKey({ key: 'u', target: { closest: () => null }, preventDefault() {} });",
            "  await tick();",
            "  const afterOptimisticUndo = { undoneCalls };",
            "  receipts.clear();",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 10,",
            "    answered_at: now - 5, undo_until: future, picked: ['Yes'], options: ['Yes', 'No'] };",
            "  queue.push(resp(200, { seq: 21 }));",
            "  await act('undo:dec-1', '', { receiptId: 'dec-1', label: 'Undo', undo: true, answerSeq: 10 });",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 22,",
            "    answered_at: now, undo_until: future, picked: ['Yes'], options: ['Yes', 'No'] };",
            "  const reconciledSuperseded = reconcileReceipt('dec-1', view.decisions['dec-1']);",
            "  const afterSupersededReconcile = {",
            "    reconciledSuperseded, receiptLeft: receipts.has('dec-1'), choices: choices(focusedItem),",
            "  };",
            "  receipts.clear();",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 10,",
            "    answered_at: now - 5, undo_until: future, picked: ['Yes'], options: ['Yes', 'No'] };",
            "  lastAnswer = { id: 'dec-1', label: 'Yes', answer_seq: 10, drive: 'ask-1' };",
            "  let rejectDrop;",
            "  const dropReady = new Promise((r) => {",
            "    queue.push(() => new Promise((_res, rej) => {",
            "      rejectDrop = () => rej(new TypeError('Failed to fetch')); r();",
            "    }));",
            "  });",
            "  const pendingDrop = act('undo:dec-1', '',",
            "    { receiptId: 'dec-1', label: 'Undo', undo: true, answerSeq: 10 });",
            "  await dropReady;",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'No', answer_seq: 12,",
            "    answered_at: now - 1, undo_until: future + 5, picked: ['No'], options: ['Yes', 'No'] };",
            "  rejectDrop();",
            "  const droppedFirstOk = await pendingDrop;",
            "  const droppedStreamFirst = {",
            "    ok: droppedFirstOk, receiptLeft: receipts.has('dec-1'), unresolved: hasUnresolved(),",
            "    uncertain: receipts.get('dec-1')?.uncertain ?? '',",
            "    receipt: actionReceipt('dec-1'), footer: patched['#receipt'] ?? '',",
            "  };",
            "  receipts.clear();",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'Yes', answer_seq: 10,",
            "    answered_at: now - 5, undo_until: future, picked: ['Yes'], options: ['Yes', 'No'] };",
            "  lastAnswer = { id: 'dec-1', label: 'Yes', answer_seq: 10, drive: 'ask-1' };",
            "  queue.push(() => Promise.reject(new TypeError('Failed to fetch')));",
            "  const droppedAfterOk = await act('undo:dec-1', '',",
            "    { receiptId: 'dec-1', label: 'Undo', undo: true, answerSeq: 10 });",
            "  view.decisions['dec-1'] = { id: 'dec-1', open: false, answer: 'No', answer_seq: 12,",
            "    answered_at: now - 1, undo_until: future + 5, picked: ['No'], options: ['Yes', 'No'] };",
            "  const reconciledDropped = reconcileReceipt('dec-1', view.decisions['dec-1']);",
            "  const droppedStreamAfter = {",
            "    ok: droppedAfterOk, reconciledDropped, receiptLeft: receipts.has('dec-1'),",
            "    unresolved: hasUnresolved(), uncertain: receipts.get('dec-1')?.uncertain ?? '',",
            "    receipt: actionReceipt('dec-1'), footer: patched['#receipt'] ?? '',",
            "  };",
            "  receipts.clear();",
            "  serverDecisions['dec-2'] = { id: 'dec-2', open: false, answer: 'Hold', answer_seq: 22,",
            "    answered_at: now - 1, undo_until: future + 20, picked: ['Hold'],",
            "    options: ['Hold', 'Merge'], change: 'o/r#1' };",
            "  queue.push(resp(409, { error: 'Answer changed', answer: 'Hold', answer_seq: 22 }));",
            "  await act('undo:dec-2', '', { receiptId: 'dec-2', label: 'Undo', undo: true, answerSeq: 20 });",
            "  await drainFetches();",
            "  const prWinner = prCardBlock(view.changes['o/r#1'], view.decisions['dec-2']);",
            "  const prHostsWinner = snapPrHosts();",
            "  serverDecisions['dec-2'] = { id: 'dec-2', open: true, answer: null, answer_seq: null,",
            "    answered_at: null, undo_until: null, picked: [], options: ['Hold', 'Merge'], change: 'o/r#1' };",
            "  queue.push(resp(409, { error: 'Already open', answer: null, answer_seq: null }));",
            "  await act('undo:dec-2', '', { receiptId: 'dec-2', label: 'Undo', undo: true, answerSeq: 22 });",
            "  await drainFetches();",
            "  const prOpen = prCardBlock(view.changes['o/r#1'], view.decisions['dec-2']);",
            "  console.log(JSON.stringify({",
            "    initialChoices, heldBody, posts, afterWinner409, stale409Immediate, staleItemVsStream,",
            "    afterSameLabel409, supersededFooter, afterOpen409, afterOptimisticAnswer, afterOptimisticUndo,",
            "    afterSupersededReconcile, droppedStreamFirst, droppedStreamAfter,",
            "    prWinner, prHostsWinner, prOpen,",
            "  }));",
            "})().catch((e) => { console.error(e); process.exit(1); });",
        ]
    )
    got = json.loads(subprocess.run(["bun", "-e", script], text=True, capture_output=True, check=True).stdout)

    pattern = r'<button class="([^"]*)" data-answer="[^"]*" data-value="([^"]*)"([^>]*)>'

    def btns(html_text: str) -> list[tuple[str, bool, bool]]:
        return [
            (val, "chosen" in cls.split(), " disabled" in attrs) for cls, val, attrs in re.findall(pattern, html_text)
        ]

    assert 'data-undo="dec-1" data-answer-seq="10">Undo <kbd>u</kbd>' in got["initialChoices"]
    assert got["heldBody"] == {"action": "undo:dec-1", "value": "", "answer_seq": 10}
    assert [
        (p["action"], p.get("value"), p.get("answer_seq")) for p in got["posts"] if p["action"] != "answer:dec-1"
    ] == [
        ("undo:dec-1", "", 10),
        ("undo:dec-1", "", 10),
        ("undo:dec-1", "", 10),
        ("key:dec-1", "u", 14),
        ("key:dec-1", "u", 18),
        ("undo:dec-1", "", 10),
        ("undo:dec-1", "", 10),
        ("undo:dec-1", "", 10),
        ("undo:dec-2", "", 20),
        ("undo:dec-2", "", 22),
    ]

    w409 = got["afterWinner409"]
    assert w409["undoneCalls"] == 0 and w409["dec"]["answer"] == "No" and w409["dec"]["answer_seq"] == 12
    assert w409["dec"]["answered_at"] == 1_700_000_098 and w409["dec"]["undo_until"] == 1_700_000_705
    assert "Undone" not in w409["choices"] and "Answer changed" in w409["choices"]
    assert 'data-undo="dec-1" data-answer-seq="12"' in w409["choices"]
    assert btns(w409["choices"]) == [("Yes", False, True), ("No", True, True)]
    assert "Answer changed" in w409["footer"] and "data-undo=" not in w409["footer"]

    stale_imm = got["stale409Immediate"]
    assert stale_imm["dec"]["answer"] == "Yes" and stale_imm["dec"]["answer_seq"] == 16
    assert stale_imm["dec"]["answered_at"] == 1_700_000_099 and stale_imm["dec"]["undo_until"] == 1_700_000_730
    assert "Answer changed" in stale_imm["choices"] and 'data-undo="dec-1" data-answer-seq="16"' in stale_imm["choices"]
    assert btns(stale_imm["choices"]) == [("Yes", True, True), ("No", False, True)]

    stale_item = got["staleItemVsStream"]
    assert stale_item["dec"]["open"] is True and stale_item["dec"]["answer"] is None
    assert stale_item["dec"]["answer_seq"] is None
    assert "Answer changed" in stale_item["choices"] and "data-undo=" not in stale_item["choices"]
    assert btns(stale_item["choices"]) == [("Yes", False, False), ("No", False, False)]

    same = got["afterSameLabel409"]
    assert same["ok"] is False and same["dec"]["answer"] == "Yes" and same["dec"]["answer_seq"] == 14
    assert same["dec"]["answered_at"] == 1_700_000_099 and same["dec"]["undo_until"] == 1_700_000_710
    assert "Undone" not in same["choices"] and "Answer changed" in same["choices"]
    assert 'data-undo="dec-1" data-answer-seq="14"' in same["choices"]
    assert btns(same["choices"]) == [("Yes", True, True), ("No", False, True)]
    assert got["supersededFooter"] == {"footer": "", "lastAnswer": None}

    opened = got["afterOpen409"]
    assert opened["undoneCalls"] == 0 and opened["dec"]["open"] is True
    assert opened["dec"]["answer"] is None and opened["dec"]["answer_seq"] is None
    assert "Undone" not in opened["choices"] and "Already open" in opened["choices"]
    assert '<p class="answered">' not in opened["choices"] and "data-undo=" not in opened["choices"]
    assert btns(opened["choices"]) == [("Yes", False, False), ("No", False, False)]

    assert 'data-undo="dec-1" data-answer-seq="18"' in got["afterOptimisticAnswer"]
    assert got["afterOptimisticUndo"] == {"undoneCalls": 1}

    sup = got["afterSupersededReconcile"]
    assert sup["reconciledSuperseded"] is True and sup["receiptLeft"] is False
    assert "Undone" not in sup["choices"] and 'data-undo="dec-1" data-answer-seq="22"' in sup["choices"]

    drop_first = got["droppedStreamFirst"]
    assert drop_first["ok"] is False and drop_first["receiptLeft"] is True and drop_first["unresolved"] is True
    assert "Connection dropped before confirmation" in drop_first["uncertain"]
    assert "Connection dropped before confirmation" in drop_first["receipt"]
    assert "Connection dropped before confirmation" in drop_first["footer"]

    drop_after = got["droppedStreamAfter"]
    assert drop_after["ok"] is False and drop_after["reconciledDropped"] is False
    assert drop_after["receiptLeft"] is True and drop_after["unresolved"] is True
    assert "Connection dropped before confirmation" in drop_after["uncertain"]
    assert "Connection dropped before confirmation" in drop_after["receipt"]
    assert "Connection dropped before confirmation" in drop_after["footer"]

    expected_pr_answered = {"label": "Hold", "at": 1_700_000_099, "head": "h1"}
    assert got["prWinner"]["answered"] == expected_pr_answered and "error" not in got["prWinner"]["answered"]
    for host in got["prHostsWinner"].values():
        assert host["doc"]["answered"] == expected_pr_answered and "error" not in host["doc"]["answered"]
        assert host["doc"]["options"] == ["Hold", "Merge"]
        assert 'class="item-receipt action-error"' in host["html"] and "Answer changed" in host["html"]
        assert 'data-undo="dec-2" data-answer-seq="22"' in host["html"]
    assert ["<kbd>u</kbd>" in host["html"] for host in got["prHostsWinner"].values()] == [False, True, False]

    assert "answered" not in got["prOpen"]


@pytest.mark.anyio
async def test_drive_shell_labels_remembered_inactive_waiting_counts_as_last_seen(tmp_path: Path) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1_700_000_310.0)
    ids: dict[str, str] = {}
    for key, title, lane, decisions in (
        ("active", "Cache cleanup", "lane-cache", ("Expire cold keys?", "Trim warm slabs?")),
        ("stale", "Billing sync", "lane-billing", ("Retry webhook batch?",)),
        ("zero", "Log archive", "lane-archive", ()),
        ("unseen", "Metric export", "lane-metrics", ("Flush hourly rollups?",)),
    ):
        daemon.submit("owner.said", f"web/{key}", {"text": title})
        ids[key] = did = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", did, {"question": "route", "lane": lane, "channel": None})
        daemon.submit("task", did, {"brief": f"Work on {title}", "needs": {"node": "work"}})
        for question in decisions:
            daemon.submit("decide", did, {"doc": QUESTION | {"title": question}})

    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    wait_js = f"""(async () => {{
      const ids = {json.dumps(ids)};
      const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
      const waitFor = (pred) => new Promise((r, rej) => {{
        const end = performance.now() + 5000;
        const tick = () => (
          pred() ? r() : performance.now() > end ? rej(new Error('timeout')) : requestAnimationFrame(tick)
        );
        tick();
      }});
      const vis = (el) => {{
        if (!el) return false;
        const r = el.getBoundingClientRect();
        return r.width > 0 && r.height > 0;
      }};
      const readSwitcher = () => {{
        const sw = document.querySelector('.ds-switcher');
        if (!sw.open) sw.querySelector('.drive-trigger').click();
        return Object.fromEntries(
          [...sw.querySelectorAll('.drive-link[data-drive]')].map((link) => {{
            const badge = link.querySelector('.ds-drive-badge');
            return [
              link.dataset.drive,
              {{
                visible: vis(link),
                text: link.innerText.replace(/\\s+/g, ' ').trim(),
                badge: badge ? {{ visible: vis(badge), cls: badge.className, text: badge.innerText.trim() }} : null,
              }},
            ];
          }})
        );
      }};
      const readJump = () => {{
        const link = document.querySelector('.ds-empty-actions a.ds-pick-btn.drive-link');
        return link ? {{ visible: vis(link), drive: link.dataset.drive, text: link.innerText.trim() }} : null;
      }};
      const settle = async (title) => {{
        await waitFor(() =>
          document.querySelector('.ds-switcher .drive-current')?.textContent?.trim() === title
          && !document.querySelector('.ds-loading-card')
          && !document.querySelector('.ds-state-refresh')
        );
        await raf2();
      }};

      await window.__ccuReady();
      await settle('Log archive');
      const jumpUnseen = readJump();
      readSwitcher();
      document.querySelector(`.ds-switcher .drive-link[data-drive="${{ids.stale}}"]`).click();
      await settle('Billing sync');
      readSwitcher();
      document.querySelector(`.ds-switcher .drive-link[data-drive="${{ids.active}}"]`).click();
      await settle('Cache cleanup');
      const activeWithQueue = readSwitcher();
      document.querySelector(`.ds-switcher .drive-link[data-drive="${{ids.zero}}"]`).click();
      await settle('Log archive');
      const jumpRemembered = readJump();
      const activeEmpty = readSwitcher();
      document.querySelector('.ds-empty-actions a.ds-pick-btn.drive-link').click();
      const refreshingNotice = document.querySelector('.ds-state-refresh')?.innerText?.trim() ?? '';
      const activeRefreshing = readSwitcher();
      await settle('Cache cleanup');
      const activeAfterRefresh = readSwitcher();
      document.documentElement.dataset.probe = JSON.stringify({{
        jumpUnseen,
        activeWithQueue,
        activeEmpty,
        jumpRemembered,
        refreshingNotice,
        activeRefreshing,
        activeAfterRefresh,
      }});
    }})()"""

    try:
        dom, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue?drive={ids['zero']}",
            tmp_path / "drive-totals",
            size=(1280, 720),
            wait=wait_js,
        )
    finally:
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    match = re.search(r'data-probe="([^"]*)"', dom)
    assert match is not None
    got = json.loads(html.unescape(match[1]))

    def row(label: str, badge_text: str | None = None, cls: str = "") -> dict[str, Any]:
        badge = {"visible": True, "cls": cls, "text": badge_text} if badge_text else None
        return {"visible": True, "text": f"{label} {badge_text}" if badge_text else label, "badge": badge}

    assert got["jumpUnseen"] == {"visible": True, "drive": ids["unseen"], "text": "Metric export →"}
    assert got["activeWithQueue"] == {
        ids["active"]: row("Cache cleanup", "2 waiting", "ds-drive-badge"),
        ids["stale"]: row("Billing sync", "last seen 1 waiting", "ds-drive-badge cached"),
        ids["zero"]: row("Log archive", "last seen 0 waiting", "ds-drive-badge zero cached"),
        ids["unseen"]: row("Metric export"),
    }
    assert got["activeEmpty"] == {
        ids["zero"]: row("Log archive", "0 waiting", "ds-drive-badge zero"),
        ids["active"]: row("Cache cleanup", "last seen 2 waiting", "ds-drive-badge cached"),
        ids["stale"]: row("Billing sync", "last seen 1 waiting", "ds-drive-badge cached"),
        ids["unseen"]: row("Metric export"),
    }
    assert got["jumpRemembered"] == {
        "visible": True,
        "drive": ids["active"],
        "text": "Cache cleanup · last seen 2 waiting →",
    }
    assert "refreshing" in got["refreshingNotice"]
    assert got["activeRefreshing"][ids["active"]] == row(
        "Cache cleanup", "last seen 2 waiting", "ds-drive-badge cached"
    )
    assert got["activeAfterRefresh"][ids["active"]] == row("Cache cleanup", "2 waiting", "ds-drive-badge")


@pytest.mark.anyio
async def test_drive_shell_marks_active_counts_last_seen_across_disconnect_and_reconnect_until_first_frame(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = 1_700_000_300.0
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now)
    daemon.submit("owner.said", "web/d1", {"text": "Harbor archive"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-harbor", "channel": None})
    daemon.submit("task", d1, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Keep weekly archive?"}})
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Prune cold snapshots?"}})
    dec2 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    all_gates: list[dict[str, Any]] = []
    gates: dict[str, Any] = {}

    def new_gates() -> dict[str, Any]:
        g = {
            "num": 0,
            "drop": asyncio.Event(),
            "open": asyncio.Event(),
            "frame": asyncio.Event(),
            "finish": asyncio.Event(),
        }
        all_gates.append(g)
        return g

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        g = gates
        g["num"] += 1
        n = g["num"]
        if n == 1:
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\n\r\n"
                b"retry: 50\n\n"
                + channel.snapshot(web.project(daemon.state, now, d1), after)
            )
            await writer.drain()
            await g["drop"].wait()
            return
        await g["open"].wait()
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\n\r\n: open\n\n")
        await writer.drain()
        await g["frame"].wait()
        writer.write(channel.snapshot(web.project(daemon.state, now, d1), after))
        await writer.drain()
        await g["finish"].wait()

    monkeypatch.setattr(channel, "stream", wrapped_stream)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    spy = """window.__es = { opens: 0, errors: 0, messages: 0, state: -1 };
      const NativeEventSource = window.EventSource;
      window.EventSource = class extends NativeEventSource {
        constructor(...args) {
          super(...args);
          this.addEventListener('open', () => { window.__es.opens += 1; window.__es.state = this.readyState; });
          this.addEventListener('error', () => { window.__es.errors += 1; window.__es.state = this.readyState; });
          this.addEventListener('message', () => { window.__es.messages += 1; window.__es.state = this.readyState; });
        }
      };"""
    snap_js = f"""(() => {{
      const badge = document.querySelector(`.ds-switcher .drive-link[data-drive="{d1}"] .ds-drive-badge`);
      const wait = document.querySelector('.ds-state-wait');
      const state = document.querySelector('.ds-state');
      return {{
        badge: badge ? {{ cls: badge.className, text: badge.textContent.trim(), visible: badge.getBoundingClientRect().width > 0 }} : null,
        wait: wait ? {{ cls: wait.className, text: wait.textContent.trim() }} : null,
        state: state?.textContent?.trim() ?? '',
        es: {{ ...window.__es }},
      }};
    }})()"""
    raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"
    results: dict[str, Any] = {}

    async def drive(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        nonlocal gates
        target = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": target, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.addScriptToEvaluateOnNewDocument", {"source": spy}, session)

        async def wait_js(expr: str, label: str, timeout: float = 8.0) -> None:
            end = time.monotonic() + timeout
            while time.monotonic() < end:
                if await devtools.evaluate(expr, session):
                    return
                await asyncio.sleep(0.02)
            raise AssertionError(f"timeout:{label}")

        for name, width, height, mobile in (("phone390", 390, 844, True), ("desktop1280", 1280, 720, False)):
            if not daemon.state[dec2].open:
                daemon.submit("decision.undone", dec2, {"source": "slack"})
            gates = new_gates()
            metrics = {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": mobile}
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
            await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])
            await devtools.evaluate("window.__ccuReady()", session)
            await wait_js("window.__es.messages === 1", f"{name}-live")
            await devtools.evaluate("document.querySelector('.ds-switcher').open = true", session)
            await devtools.evaluate(raf2, session)
            live = await devtools.evaluate(snap_js, session)

            daemon.submit("decision.answered", dec2, {"answer": "Yes", "source": "slack"})
            gates["drop"].set()
            await wait_js("window.__es.errors >= 1", f"{name}-disconnect")
            await devtools.evaluate(raf2, session)
            disconnected = await devtools.evaluate(snap_js, session)

            gates["open"].set()
            await wait_js("window.__es.opens >= 2", f"{name}-reconnect")
            await devtools.evaluate(raf2, session)
            reconnected = await devtools.evaluate(snap_js, session)

            gates["frame"].set()
            await wait_js("window.__es.messages >= 2", f"{name}-first-frame")
            await devtools.evaluate(raf2, session)
            fresh = await devtools.evaluate(snap_js, session)

            results[name] = {
                "live": live,
                "disconnected": disconnected,
                "reconnected": reconnected,
                "fresh": fresh,
            }
            gates["finish"].set()
            await devtools.loaded((await devtools.call("Page.navigate", {"url": "about:blank"}, session))["loaderId"])
        return json.dumps(results), b""

    monkeypatch.setattr(picture, "drive", drive)
    try:
        await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue?drive={d1}", tmp_path / "stale-reconnect", size=(390, 844)
        )
    finally:
        for g in all_gates:
            for key in ("drop", "open", "frame", "finish"):
                g[key].set()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    for name in ("phone390", "desktop1280"):
        got = results[name]
        assert got["live"]["badge"] == {"cls": "ds-drive-badge", "text": "2 waiting", "visible": True}
        assert got["live"]["wait"] == {"cls": "ds-state-wait", "text": "2 waiting on you"}
        assert "last seen" not in got["live"]["state"] and "refreshing…" not in got["live"]["state"]

        assert got["disconnected"]["badge"] == {
            "cls": "ds-drive-badge cached",
            "text": "last seen 2 waiting",
            "visible": True,
        }
        assert got["disconnected"]["wait"] == {"cls": "ds-state-wait cached", "text": "last seen 2 waiting on you"}
        assert "refreshing…" in got["disconnected"]["state"]
        assert got["disconnected"]["es"]["opens"] == 1 and got["disconnected"]["es"]["messages"] == 1

        assert got["reconnected"]["badge"] == {
            "cls": "ds-drive-badge cached",
            "text": "last seen 2 waiting",
            "visible": True,
        }
        assert got["reconnected"]["wait"] == {"cls": "ds-state-wait cached", "text": "last seen 2 waiting on you"}
        assert got["reconnected"]["es"]["opens"] == 2
        assert got["reconnected"]["es"]["state"] == 1
        assert got["reconnected"]["es"]["messages"] == 1

        assert got["fresh"]["badge"] == {"cls": "ds-drive-badge", "text": "1 waiting", "visible": True}
        assert got["fresh"]["wait"] == {"cls": "ds-state-wait", "text": "1 waiting on you"}
        assert "last seen" not in got["fresh"]["state"] and "refreshing…" not in got["fresh"]["state"]
        assert got["fresh"]["es"]["messages"] == 2


@pytest.mark.anyio
async def test_drive_shell_drops_focus_when_answer_or_next_target_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = [1_700_000_310.0]

    def doc_with(options: list[str], recommended: str) -> dict[str, Any]:
        return {
            "title": "Choose cache eviction rule?",
            "blocks": [
                {"kind": "text", "text": "Select how stale entries leave the local cache."},
                {
                    "kind": "options",
                    "recommended": recommended,
                    "options": [{"label": opt} for opt in options],
                },
            ],
        }

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])
    daemon.submit("owner.said", "web/d1", {"text": "Cedar cache"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-cedar", "channel": None})
    daemon.submit("task", d1, {"brief": "Cache eviction policy", "needs": {"node": "work"}})
    now[0] += 1.0
    daemon.submit("decide", d1, {"doc": doc_with(["Hourly sweep", "Size cap", "Manual flush"], "Hourly sweep")})
    dec1 = f"dec-{daemon.state.seq}"
    now[0] += 1.0
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Compact cold index?"}})
    dec2 = f"dec-{daemon.state.seq}"
    now[0] += 1.0
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Rotate backup digest?"}})
    dec3 = f"dec-{daemon.state.seq}"

    channel = web.Web(daemon)
    orig_stream = channel.stream
    orig_act = channel.act
    streams: list[asyncio.StreamWriter] = []
    writes: list[dict[str, Any]] = []

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    async def wrapped_act(body: Mapping[str, Any], allowed: bool) -> tuple[int, bytes]:
        writes.append(dict(body))
        return await orig_act(body, allowed)

    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    monkeypatch.setattr(channel, "act", wrapped_act)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"

    async def drive_focus(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.bringToFront", {}, session)
        metrics = {"width": 1280, "height": 720, "deviceScaleFactor": 1, "mobile": False}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])
        await devtools.evaluate(f"(async () => {{ await window.__ccuReady(); await {raf2}; }})()", session)

        async def send_enter() -> None:
            for kind in ("keyDown", "keyUp"):
                key = {"type": kind, "key": "Enter", "code": "Enter", "text": "\r", "windowsVirtualKeyCode": 13}
                await devtools.call("Input.dispatchKeyEvent", key, session)

        await devtools.evaluate(
            f"""(async () => {{
              document.querySelector('.ds-opt-select[data-opt-label="Size cap"]').click();
              await {raf2};
              const btn = document.querySelector('[data-answer="{dec1}"][data-value="Size cap"]');
              btn.focus({{ preventScroll: true }});
              window.__oldPick = btn;
              return document.activeElement === btn;
            }})()""",
            session,
        )
        daemon.submit(
            "decide",
            d1,
            {"replaces": dec1, "doc": doc_with(["Hourly sweep", "Manual flush"], "Hourly sweep")},
        )
        channel.flush()
        await _cdp_poll(
            devtools,
            session,
            f'document.querySelector(\'[data-answer="{dec1}"]\')?.dataset.value === "Hourly sweep"',
            "pick-replaced",
        )
        pick_changed_before_enter = await devtools.evaluate(
            f"""(async () => {{
              await {raf2};
              const btn = document.querySelector('[data-answer="{dec1}"]');
              return {{
                stillOnPick: document.activeElement === btn,
                oldConnected: window.__oldPick.isConnected,
                activeTag: document.activeElement?.tagName ?? null,
              }};
            }})()""",
            session,
        )
        await send_enter()
        await asyncio.sleep(0.1)
        await devtools.evaluate(raf2, session)
        writes_after_changed_pick = len(writes)
        dec1_open_after_changed_pick = daemon.state[dec1].open

        await devtools.evaluate(
            f"""(async () => {{
              document.querySelector('.ds-opt-select[data-opt-label="Manual flush"]').click();
              await {raf2};
              const btn = document.querySelector('[data-answer="{dec1}"][data-value="Manual flush"]');
              btn.focus({{ preventScroll: true }});
              window.__keptPick = btn;
              return document.activeElement === btn;
            }})()""",
            session,
        )
        daemon.submit(
            "decide",
            d1,
            {"replaces": dec1, "doc": doc_with(["Hourly sweep", "Manual flush", "Off-peak drain"], "Hourly sweep")},
        )
        channel.flush()
        await _cdp_poll(
            devtools,
            session,
            "Boolean(document.querySelector('.ds-opt-select[data-opt-label=\"Off-peak drain\"]'))",
            "pick-unchanged-update",
        )
        pick_unchanged_before_enter = await devtools.evaluate(
            f"""(async () => {{
              await {raf2};
              return {{
                sameNode: document.activeElement === window.__keptPick,
                value: document.activeElement?.dataset?.value ?? null,
              }};
            }})()""",
            session,
        )
        await send_enter()
        await _cdp_poll(
            devtools,
            session,
            f'(document.querySelector(\'[data-key="receipt-{dec1}"]\')?.textContent ?? "").includes("Saved")',
            "pick-unchanged-saved",
        )
        await _cdp_poll(
            devtools,
            session,
            f'(document.querySelector("a.ds-pick-btn")?.getAttribute("href") ?? "").includes("{dec2}")',
            "next-dec2",
        )

        hash_before_changed_next = await devtools.evaluate(
            """(async () => {
              const link = document.querySelector("a.ds-pick-btn");
              link.focus({ preventScroll: true });
              window.__oldNext = link;
              return location.hash;
            })()""",
            session,
        )
        daemon.submit("decision.answered", dec2, {"answer": "Yes", "source": "slack"})
        channel.flush()
        await _cdp_poll(
            devtools,
            session,
            f'(document.querySelector("a.ds-pick-btn")?.getAttribute("href") ?? "").includes("{dec3}")',
            "next-dec3",
        )
        next_changed_before_enter = await devtools.evaluate(
            f"""(async () => {{
              await {raf2};
              const link = document.querySelector("a.ds-pick-btn");
              return {{
                stillOnLink: document.activeElement === link,
                oldConnected: window.__oldNext.isConnected,
                activeTag: document.activeElement?.tagName ?? null,
              }};
            }})()""",
            session,
        )
        await send_enter()
        await asyncio.sleep(0.1)
        hash_after_changed_next = await devtools.evaluate(
            f"(async () => {{ await {raf2}; return location.hash; }})()", session
        )

        await devtools.evaluate(
            """(() => {
              const link = document.querySelector("a.ds-pick-btn");
              link.focus({ preventScroll: true });
              window.__keptNext = link;
              return document.activeElement === link;
            })()""",
            session,
        )
        now[0] += 1.0
        daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Verify snapshot checksum?"}})
        channel.flush()
        await _cdp_poll(
            devtools,
            session,
            'document.querySelector(".ds-nav-count")?.textContent?.trim() === "2"',
            "next-unchanged-update",
        )
        next_unchanged_before_enter = await devtools.evaluate(
            f"""(async () => {{
              await {raf2};
              return {{ sameNode: document.activeElement === window.__keptNext }};
            }})()""",
            session,
        )
        await send_enter()
        await _cdp_poll(
            devtools,
            session,
            f'location.hash.includes("{dec3}") && Boolean(document.querySelector(\'[data-key="card-{dec3}"]\'))',
            "next-unchanged-navigated",
        )
        hash_after_unchanged_next = await devtools.evaluate("location.hash", session)

        return (
            json.dumps(
                {
                    "pickChanged": pick_changed_before_enter,
                    "writesAfterChangedPick": writes_after_changed_pick,
                    "dec1OpenAfterChangedPick": dec1_open_after_changed_pick,
                    "pickUnchanged": pick_unchanged_before_enter,
                    "nextChanged": next_changed_before_enter,
                    "hashBeforeChangedNext": hash_before_changed_next,
                    "hashAfterChangedNext": hash_after_changed_next,
                    "nextUnchanged": next_unchanged_before_enter,
                    "hashAfterUnchangedNext": hash_after_unchanged_next,
                }
            ),
            b"",
        )

    try:
        monkeypatch.setattr(picture, "drive", drive_focus)
        probe, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec1}?drive={d1}", tmp_path / "answer-focus", size=(1280, 720)
        )
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(probe)
    assert got["pickChanged"] == {"stillOnPick": False, "oldConnected": False, "activeTag": "BODY"}
    assert got["writesAfterChangedPick"] == 0
    assert got["dec1OpenAfterChangedPick"] is True

    assert got["pickUnchanged"] == {"sameNode": True, "value": "Manual flush"}
    assert daemon.state[dec1].open is False and daemon.state[dec1].answer == "Manual flush"
    assert [w["value"] for w in writes] == ["Manual flush"]

    assert got["nextChanged"] == {"stillOnLink": False, "oldConnected": False, "activeTag": "BODY"}
    assert got["hashAfterChangedNext"] == got["hashBeforeChangedNext"]

    assert got["nextUnchanged"] == {"sameNode": True}
    assert dec3 in got["hashAfterUnchangedNext"]


@pytest.mark.anyio
async def test_drive_shell_withdrawn_view_and_practice_undo_after_external_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    orig_served = web.served
    reason = "Replaced by nightly rotation"
    results: dict[str, Any] = {}

    for name, width, height, mobile in (("phone390", 390, 844, True), ("desktop1280", 1280, 720, False)):
        now = time.time()
        daemon = Daemon(Log(tmp_path / f"{name}.db"), {}, now=lambda: now)
        daemon.submit("owner.said", "web/d1", {"text": "Harbor archive"})
        d1 = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-harbor", "channel": None})
        daemon.submit("task", d1, {"brief": "Archive snapshot layout", "needs": {"node": "work"}})
        daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Keep weekly archive?"}})
        dec1 = f"dec-{daemon.state.seq}"
        daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Prune cold snapshots?"}})
        dec2 = f"dec-{daemon.state.seq}"
        daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Trim old logs?"}})
        dec3 = f"dec-{daemon.state.seq}"

        daemon.submit("owner.said", "web/d2", {"text": "Solo inbox"})
        d2 = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", d2, {"question": "route", "lane": "lane-solo", "channel": None})
        daemon.submit("task", d2, {"brief": "Single queued call", "needs": {"node": "work"}})
        daemon.submit("decide", d2, {"doc": QUESTION | {"title": "Rotate nightly key?"}})
        solo = f"dec-{daemon.state.seq}"

        daemon.submit("owner.said", "web/d3", {"text": "Relay failover"})
        d3 = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", d3, {"question": "route", "lane": "lane-relay", "channel": None})
        daemon.submit("task", d3, {"brief": "Standby relay handoff", "needs": {"node": "work"}})
        daemon.submit("decide", d3, {"doc": QUESTION | {"title": "Switch primary relay?"}})
        rel1 = f"dec-{daemon.state.seq}"
        daemon.submit("decide", d3, {"doc": QUESTION | {"title": "Drain standby relay?"}})
        rel2 = f"dec-{daemon.state.seq}"
        daemon.submit("decide", d3, {"doc": QUESTION | {"title": "Flush replay buffer?"}})
        rel3 = f"dec-{daemon.state.seq}"

        def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
            if path == "/test/applet.html":
                return 200, picture.response(200, b"<!doctype html><p>preview</p>", "text/html")
            return orig_served(path, token, accept)

        monkeypatch.setattr(web, "served", wrapped_served)
        channel = web.Web(daemon)
        acts: list[dict[str, Any]] = []
        stream_hits = 0
        orig_act, orig_stream = channel.act, channel.stream

        async def tracked_act(body: Mapping[str, Any], allowed: bool) -> tuple[int, bytes]:
            acts.append(dict(body))
            return await orig_act(body, allowed)

        async def tracked_stream(*args: Any, **kwargs: Any) -> Any:
            nonlocal stream_hits
            stream_hits += 1
            return await orig_stream(*args, **kwargs)

        monkeypatch.setattr(channel, "act", tracked_act)
        monkeypatch.setattr(channel, "stream", tracked_stream)
        server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
        base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
        snap_js = """(() => {
          const practiceBtn = document.querySelector('[data-preview-mode="practice"]');
          const choices = [...document.querySelectorAll('.preview-choice')];
          const active = document.activeElement;
          const card = document.querySelector('.applet-preview') ?? document.querySelector('.ds-card');
          return {
            hash: location.hash,
            state: document.querySelector('.ds-state')?.textContent?.trim() ?? '',
            question: document.querySelector('.ds-question')?.textContent?.trim() ?? '',
            emptyCard: Boolean(document.querySelector('.ds-empty-card')),
            navHidden: Boolean(document.querySelector('#ds-nav')?.hidden),
            navCount: document.querySelector('.ds-nav-count')?.textContent?.trim() ?? '',
            navHrefs: [...document.querySelectorAll('.ds-nav-list a')].map((a) => a.getAttribute('href') ?? ''),
            answeredFold: Boolean(document.querySelector('.ds-answered-fold')),
            metaPos: document.querySelector('.ds-meta-pos')?.textContent?.trim() ?? '',
            exploreHint: document.querySelector('.ds-explore-hint')?.textContent?.trim() ?? '',
            pickBtns: document.querySelectorAll('[data-answer]:not([disabled])').length,
            badge: document.querySelector('.applet-answer-head .applet-badge')?.textContent?.trim() ?? '',
            note: document.querySelector('.applet-answer-note')?.textContent?.trim() ?? '',
            receipt: document.querySelector('[data-key^="receipt-"]')?.textContent?.trim() ?? '',
            practiceDisabled: Boolean(practiceBtn?.disabled),
            practicePressed: practiceBtn?.getAttribute('aria-pressed') ?? '',
            practicePicks: document.querySelectorAll('[data-practice-pick]').length,
            practiceBanner: document.querySelector('.practice-banner')?.textContent?.trim() ?? '',
            recordedTag: document.querySelector('.recorded-tag')?.textContent?.trim() ?? '',
            allChoicesDisabled: choices.length > 0 && choices.every((b) => b.disabled),
            cardText: card?.textContent ?? '',
            activeAnswer: active?.getAttribute?.('data-answer') ?? '',
            activePractice: active?.getAttribute?.('data-practice-pick') ?? '',
            activeTag: active?.tagName ?? '',
            activeKey: active?.getAttribute?.('data-key') ?? '',
            activeNavId: active?.closest?.('.ds-nav-list > li[data-key^="nav-"]')?.dataset.key?.slice(4) ?? '',
            activeOpt: active?.getAttribute?.('data-opt-label') ?? '',
            activeInCard: Boolean(active && card?.contains(active)),
          };
        })()"""
        raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"
        cache_key = f"ccu:drive-shell:v1:live:{d1}"

        async def drive(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
            target = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
            session = (await devtools.call("Target.attachToTarget", {"targetId": target, "flatten": True}))["sessionId"]
            await devtools.call("Page.enable", session=session)
            await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
            await devtools.call("Page.bringToFront", {}, session)
            metrics = {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": mobile}
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)

            async def wait_js(expr: str, label: str, timeout: float = 8.0) -> None:
                end = time.monotonic() + timeout
                while time.monotonic() < end:
                    if await devtools.evaluate(expr, session):
                        return
                    await asyncio.sleep(0.02)
                raise AssertionError(f"timeout:{label}")

            async def open_page(target_url: str) -> None:
                blank = await devtools.call("Page.navigate", {"url": "about:blank"}, session)
                await devtools.loaded(blank["loaderId"])
                loaded = await devtools.call("Page.navigate", {"url": target_url}, session)
                await devtools.loaded(loaded["loaderId"])
                await devtools.evaluate("window.__ccuReady()", session)

            async def click(sel: str) -> None:
                found = await devtools.evaluate(
                    f"(() => {{ const el = document.querySelector({json.dumps(sel)}); if (!el) return false;"
                    f" el.scrollIntoView({{ block: 'center', inline: 'center' }}); return true; }})()",
                    session,
                )
                assert found, f"missing:{sel}"
                await devtools.evaluate(raf2, session)
                x, y = await devtools.evaluate(
                    f"(() => {{ const r = document.querySelector({json.dumps(sel)}).getBoundingClientRect();"
                    f" return [r.left + r.width / 2, r.top + r.height / 2]; }})()",
                    session,
                )
                for kind in ("mouseMoved", "mousePressed", "mouseReleased"):
                    at = {"type": kind, "x": x, "y": y, "button": "left", "clickCount": 1}
                    await devtools.call("Input.dispatchMouseEvent", at, session)
                await devtools.evaluate(raf2, session)

            async def press_key(key: str, code: str, vk: int) -> None:
                for kind in ("keyDown", "keyUp"):
                    ev = {"type": kind, "key": key, "code": code, "text": key, "windowsVirtualKeyCode": vk}
                    await devtools.call("Input.dispatchKeyEvent", ev, session)
                await devtools.evaluate(raf2, session)

            async def tab_to(sel: str, limit: int = 20) -> None:
                match_js = f"Boolean(document.activeElement?.matches?.({json.dumps(sel)}))"
                for _ in range(limit):
                    if await devtools.evaluate(match_js, session):
                        return
                    for kind in ("rawKeyDown", "keyUp"):
                        ev = {
                            "type": kind,
                            "key": "Tab",
                            "code": "Tab",
                            "windowsVirtualKeyCode": 9,
                            "nativeVirtualKeyCode": 9,
                        }
                        await devtools.call("Input.dispatchKeyEvent", ev, session)
                    await devtools.evaluate(raf2, session)
                raise AssertionError(f"tab-missing:{sel}")

            await open_page(url)
            await wait_js("Boolean(document.querySelector('.ds-opt-select'))", f"{name}-implicit-open")
            await click('.ds-opt-select[data-opt-label="No"]')
            implicit_before = await devtools.evaluate(snap_js, session)

            daemon.submit(
                "say",
                d1,
                {
                    "doc": {"title": reason, "blocks": [{"kind": "text", "text": "No longer needed."}]},
                    "withdraws": dec1,
                },
            )
            await wait_js(
                "document.querySelector('.ds-state')?.textContent?.includes('2 waiting on you')", f"{name}-implicit-wd"
            )
            await devtools.evaluate(raf2, session)
            implicit_after = await devtools.evaluate(snap_js, session)

            await press_key("j", "KeyJ", 74)
            await wait_js(
                "document.querySelector('.ds-question')?.textContent?.trim() === 'Prune cold snapshots?'",
                f"{name}-j-two",
            )
            await devtools.evaluate(raf2, session)
            j_two_after = await devtools.evaluate(snap_js, session)

            await open_page(f"{base}?shell=drive&clearCache=1#/queue?drive={d2}&applet=auto")
            await wait_js("Boolean(document.querySelector('.ds-opt-select'))", f"{name}-solo-open")
            await tab_to(f'.ds-nav-list li[data-key="nav-{solo}"] a.ds-nav-item')
            daemon.submit(
                "say",
                d2,
                {
                    "doc": {"title": reason, "blocks": [{"kind": "text", "text": "No longer needed."}]},
                    "withdraws": solo,
                },
            )
            await wait_js(
                "document.querySelector('.ds-state')?.textContent?.includes('Nothing waits on you')", f"{name}-solo-wd"
            )
            await devtools.evaluate(raf2, session)
            solo_after = await devtools.evaluate(snap_js, session)

            focus_url = f"{base}?shell=drive#/queue?drive={d1}&focus={dec2}&applet=/test/applet.html"
            await open_page(f"{base}?shell=drive&clearCache=1#/queue?drive={d1}&focus={dec2}&applet=/test/applet.html")
            await wait_js("Boolean(document.querySelector('[data-preview-mode=\"practice\"]'))", f"{name}-focus-open")
            await click('[data-preview-mode="practice"]')
            await click(f'[data-practice-pick="{dec2}"][data-value="Yes"]')
            stale_cache = await devtools.evaluate(f"localStorage.getItem({json.dumps(cache_key)})", session)
            assert stale_cache, f"{name}-missing-cache"
            focus_before = await devtools.evaluate(snap_js, session)

            daemon.submit(
                "say",
                d1,
                {
                    "doc": {"title": reason, "blocks": [{"kind": "text", "text": "No longer needed."}]},
                    "withdraws": dec2,
                },
            )
            await wait_js(
                "document.querySelector('.ds-state')?.textContent?.includes('1 waiting on you')", f"{name}-focus-wd"
            )
            await devtools.evaluate(raf2, session)
            await click('[data-preview-mode="practice"]')
            await press_key("u", "KeyU", 85)
            focus_after = await devtools.evaluate(snap_js, session)

            await devtools.evaluate(
                f"localStorage.setItem({json.dumps(cache_key)}, {json.dumps(stale_cache)})", session
            )
            streams_before_reload = stream_hits
            await open_page(focus_url)
            await wait_js(
                "!document.querySelector('.ds-state-refresh')"
                " && document.querySelector('.ds-state')?.textContent?.includes('1 waiting on you')",
                f"{name}-reload",
            )
            await devtools.evaluate(raf2, session)
            focus_reload = await devtools.evaluate(snap_js, session)
            reload_streams = stream_hits - streams_before_reload

            await press_key("j", "KeyJ", 74)
            await wait_js(
                "document.querySelector('.ds-question')?.textContent?.trim() === 'Trim old logs?'", f"{name}-j-one"
            )
            await devtools.evaluate(raf2, session)
            j_one_after = await devtools.evaluate(snap_js, session)

            await open_page(f"{base}?shell=drive&clearCache=1#/queue?drive={d3}&applet=auto")
            await wait_js("Boolean(document.querySelector('.ds-opt-select'))", f"{name}-relay-open")
            await tab_to(f'.ds-nav-list li[data-key="nav-{rel1}"] a.ds-nav-item')
            daemon.submit(
                "say",
                d3,
                {
                    "doc": {"title": reason, "blocks": [{"kind": "text", "text": "No longer needed."}]},
                    "withdraws": rel1,
                },
            )
            await wait_js(
                "document.querySelector('.ds-state')?.textContent?.includes('2 waiting on you')", f"{name}-relay-wd1"
            )
            await devtools.evaluate(raf2, session)
            relay_focus_moved = await devtools.evaluate(snap_js, session)

            await press_key("j", "KeyJ", 74)
            await wait_js(
                "document.querySelector('.ds-question')?.textContent?.trim() === 'Drain standby relay?'",
                f"{name}-relay-j2",
            )
            await devtools.evaluate(raf2, session)
            relay_j2 = await devtools.evaluate(snap_js, session)

            await tab_to(f'.ds-nav-list li[data-key="nav-{rel3}"] a.ds-nav-item')
            daemon.submit(
                "say",
                d3,
                {
                    "doc": {"title": reason, "blocks": [{"kind": "text", "text": "No longer needed."}]},
                    "withdraws": rel2,
                },
            )
            await wait_js(
                "document.querySelector('.ds-state')?.textContent?.includes('1 waiting on you')", f"{name}-relay-wd2"
            )
            await devtools.evaluate(raf2, session)
            relay_other_link = await devtools.evaluate(snap_js, session)

            await press_key("j", "KeyJ", 74)
            await wait_js(
                "document.querySelector('.ds-question')?.textContent?.trim() === 'Flush replay buffer?'",
                f"{name}-relay-j1",
            )
            await devtools.evaluate(raf2, session)
            relay_j1 = await devtools.evaluate(snap_js, session)

            await open_page(
                f"{base}?shell=drive&clearCache=1#/queue/{dec3}?drive={d1}&applet=/test/applet.html&practice=1"
            )
            await wait_js(
                f"Boolean(document.querySelector('[data-practice-pick=\"{dec3}\"]'))", f"{name}-practice-open"
            )
            await click(f'[data-practice-pick="{dec3}"][data-value="Yes"]')
            practice_before = await devtools.evaluate(snap_js, session)

            daemon.submit("decision.answered", dec3, {"answer": "No"})
            await wait_js(
                "Boolean(document.querySelector('.recorded-tag'))"
                " && document.querySelector('.ds-state')?.textContent?.includes('Nothing waits on you')",
                f"{name}-external-ans",
            )
            await devtools.evaluate(raf2, session)
            undo_open = reduce.undo_until(daemon.state, dec3) is not None
            practice_external = await devtools.evaluate(snap_js, session)

            await press_key("u", "KeyU", 85)
            await wait_js("!document.querySelector('.practice-banner')", f"{name}-practice-undo")
            await press_key("u", "KeyU", 85)
            practice_after_u = await devtools.evaluate(snap_js, session)

            results[name] = {
                "dec1": dec1,
                "dec2": dec2,
                "dec3": dec3,
                "solo": solo,
                "rel1": rel1,
                "rel2": rel2,
                "rel3": rel3,
                "implicit_before": implicit_before,
                "implicit_after": implicit_after,
                "j_two_after": j_two_after,
                "solo_after": solo_after,
                "focus_before": focus_before,
                "focus_after": focus_after,
                "focus_reload": focus_reload,
                "j_one_after": j_one_after,
                "relay_focus_moved": relay_focus_moved,
                "relay_j2": relay_j2,
                "relay_other_link": relay_other_link,
                "relay_j1": relay_j1,
                "reload_streams": reload_streams,
                "practice_before": practice_before,
                "practice_external": practice_external,
                "practice_after_u": practice_after_u,
                "undo_open": undo_open,
                "acts": list(acts),
                "dec3_open": daemon.state[dec3].open,
                "dec3_answer": pages.answer_label(daemon.state[dec3]),
            }
            return json.dumps(results[name]), b""

        monkeypatch.setattr(picture, "drive", drive)
        try:
            await picture.capture(
                f"{base}?shell=drive&clearCache=1#/queue?drive={d1}&applet=auto",
                tmp_path / f"withdraw-{name}",
                size=(width, height),
            )
        finally:
            server.close()
            if channel.timer:
                channel.timer.cancel()
            if daemon.timer:
                daemon.timer.cancel()
            for task in daemon.running:
                task.cancel()
            daemon.log.db.close()

    for name in ("phone390", "desktop1280"):
        got = results[name]
        dec1, dec2, dec3 = got["dec1"], got["dec2"], got["dec3"]
        solo, rel1, rel2, rel3 = got["solo"], got["rel1"], got["rel2"], got["rel3"]
        assert got["acts"] == [], (name, got["acts"])

        assert got["implicit_before"]["question"] == "Keep weekly archive?"
        assert got["implicit_before"]["metaPos"] == "Decision 1 of 3"
        assert got["implicit_before"]["navCount"] == "3" and len(got["implicit_before"]["navHrefs"]) == 3

        imp = got["implicit_after"]
        assert imp["question"] == "Keep weekly archive?" and imp["emptyCard"] is False
        assert imp["metaPos"] == "Closed decision" and reason in imp["receipt"]
        assert imp["exploreHint"] == "Closed · exploring only" and imp["pickBtns"] == 0
        assert "2 waiting on you" in imp["state"] and imp["navCount"] == "2" and len(imp["navHrefs"]) == 2
        assert all(dec1 not in href for href in imp["navHrefs"]) and imp["answeredFold"] is False
        assert imp["activeOpt"] == "No" and imp["activeKey"] != f"receipt-{dec1}"

        assert got["j_two_after"]["question"] == "Prune cold snapshots?"
        assert got["j_two_after"]["metaPos"] == "Decision 1 of 2"
        assert dec2 in got["j_two_after"]["hash"]

        solo_snap = got["solo_after"]
        assert solo_snap["question"] == "Rotate nightly key?" and solo_snap["emptyCard"] is False
        assert solo_snap["metaPos"] == "Closed decision" and reason in solo_snap["receipt"]
        assert "Nothing waits on you" in solo_snap["state"] and solo_snap["navHidden"] is True
        assert solo_snap["navHrefs"] == [] and solo_snap["pickBtns"] == 0 and solo_snap["answeredFold"] is False
        assert solo_snap["activeKey"] == f"receipt-{solo}" and solo_snap["activeInCard"] is True
        assert solo_snap["activeTag"] != "BODY"

        assert got["focus_before"]["question"] == "Prune cold snapshots?"
        assert got["focus_before"]["metaPos"] == "Decision 1 of 2"
        assert got["focus_before"]["navCount"] == "2" and len(got["focus_before"]["navHrefs"]) == 2
        assert "Practice pick · Yes" in got["focus_before"]["practiceBanner"]
        assert got["focus_before"]["practicePicks"] == 2
        assert got["reload_streams"] >= 1

        for phase in ("focus_after", "focus_reload"):
            snap = got[phase]
            assert snap["question"] == "Prune cold snapshots?"
            assert "1 waiting on you" in snap["state"]
            assert "refreshing…" not in snap["state"] and "last seen" not in snap["state"]
            assert snap["navCount"] == "1" and len(snap["navHrefs"]) == 1
            assert all(dec2 not in href for href in snap["navHrefs"]) and snap["answeredFold"] is False
            assert snap["metaPos"] == "Closed decision" and snap["badge"] == "Closed decision"
            assert reason in snap["note"] and reason in snap["receipt"]
            assert "Answered" not in snap["cardText"]
            assert snap["practiceDisabled"] is True and snap["practicePressed"] == "false"
            assert snap["practicePicks"] == 0 and snap["practiceBanner"] == ""
            assert snap["allChoicesDisabled"] is True
            assert snap["activeAnswer"] == "" and snap["activePractice"] == ""

        assert got["j_one_after"]["question"] == "Trim old logs?"
        assert got["j_one_after"]["metaPos"] == "Decision 1 of 1"
        assert dec3 in got["j_one_after"]["hash"]

        assert got["relay_focus_moved"]["question"] == "Switch primary relay?"
        assert got["relay_focus_moved"]["activeKey"] == f"receipt-{rel1}"
        assert got["relay_focus_moved"]["activeInCard"] is True
        assert got["relay_j2"]["question"] == "Drain standby relay?" and rel2 in got["relay_j2"]["hash"]
        assert got["relay_other_link"]["question"] == "Drain standby relay?"
        assert got["relay_other_link"]["activeNavId"] == rel3
        assert got["relay_j1"]["question"] == "Flush replay buffer?" and rel3 in got["relay_j1"]["hash"]

        assert got["undo_open"] is True
        assert got["practice_before"]["practicePressed"] == "true"
        assert "Practice pick · Yes" in got["practice_before"]["practiceBanner"]
        assert got["practice_external"]["practiceDisabled"] is False
        assert got["practice_external"]["practicePressed"] == "true"
        assert "Practice pick · Yes" in got["practice_external"]["practiceBanner"]
        assert got["practice_external"]["recordedTag"] == "Real recorded answer"
        assert got["practice_after_u"]["practiceBanner"] == ""
        assert got["practice_after_u"]["practicePressed"] == "true"
        assert got["practice_after_u"]["recordedTag"] == "Real recorded answer"
        assert got["dec3_open"] is False and got["dec3_answer"] == "No"


@pytest.mark.anyio
async def test_drive_shell_drops_focused_link_on_href_change_and_keeps_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    def make_view(
        *,
        drive: str = "d1",
        cite_url: str = "https://example.com/cite/v1",
        cite_words: str = "Keep local index warm",
        pr_url: str = "https://example.com/pr/101",
        pr_verdict: str = "pending",
        applet_url: str = "",
        applet_title: str = "Choose retention window?",
    ) -> dict[str, Any]:
        pr_opts = ["Merge", "Hold"]
        app_opts = ["Keep 7 days", "Keep 30 days"]
        pr_doc = {
            "title": "Approve cache patch?",
            "blocks": [{"kind": "options", "options": [{"label": o} for o in pr_opts]}],
        }
        app_doc = {
            "title": applet_title,
            "blocks": [{"kind": "options", "options": [{"label": o} for o in app_opts]}],
        }
        return {
            "drive": drive,
            "drives": [{"id": "d1", "title": "Cedar cache"}, {"id": "d2", "title": "Birch index"}],
            "queue": [
                {
                    "id": "dec-pr",
                    "kind": "change",
                    "title": "Approve cache patch?",
                    "options": pr_opts,
                    "change": "o/r#101",
                },
                {
                    "id": "dec-app",
                    "kind": "decision",
                    "title": applet_title,
                    "options": app_opts,
                    "applet": applet_url,
                },
            ],
            "decisions": {
                "dec-pr": {
                    "id": "dec-pr",
                    "open": True,
                    "title": "Approve cache patch?",
                    "options": pr_opts,
                    "change": "o/r#101",
                    "doc": pr_doc,
                },
                "dec-app": {
                    "id": "dec-app",
                    "open": True,
                    "title": applet_title,
                    "options": app_opts,
                    "applet": applet_url,
                    "doc": app_doc,
                },
            },
            "changes": {
                "o/r#101": {
                    "id": "o/r#101",
                    "title": "Cache patch",
                    "url": pr_url,
                    "head": "abc123",
                    "verdict": pr_verdict,
                }
            },
            "citations": {
                "rec-1": {
                    "id": "rec-1",
                    "kind": "doc",
                    "title": "Cache guide",
                    "words": cite_words,
                    "url": cite_url,
                }
            },
            "pages": {},
            "asks": {},
            "tasks": {},
            "runs": [],
            "lanes": [],
            "priorities": [],
            "links": {},
        }

    streams: list[asyncio.StreamWriter] = []
    state: dict[str, Any] = {"seq": 1, "view": make_view()}

    def sse_frame() -> bytes:
        payload = json.dumps({"seq": state["seq"], "assets": web.ASSETS, "history": [], "view": state["view"]})
        return f"id: {state['seq']}\ndata: {payload}\n\n".encode()

    async def push(next_view: dict[str, Any]) -> None:
        state["view"] = next_view
        state["seq"] += 1
        frame = sse_frame()
        for w in list(streams):
            if w.is_closing():
                streams.remove(w)
                continue
            try:
                w.write(frame)
                await w.drain()
            except OSError:
                streams.remove(w)

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.LimitOverrunError):
            writer.close()
            return
        parts = head.split(b"\r\n", 1)[0].decode("latin1").split()
        path = (parts[1] if len(parts) >= 2 else "/").split("?", 1)[0]
        if path == "/stream":
            streams.append(writer)
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                b"Cache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n"
            )
            writer.write(sse_frame())
            await writer.drain()
            try:
                await reader.read()
            except OSError:
                pass
            finally:
                if writer in streams:
                    streams.remove(writer)
                writer.close()
            return
        static = {
            "/app.css": "text/css; charset=utf-8",
            "/drive-shell.css": "text/css; charset=utf-8",
            "/drive-shell.js": "text/javascript; charset=utf-8",
            "/applet-preview.js": "text/javascript; charset=utf-8",
        }
        if path == "/":
            body = (
                (web.SITE / "index.html")
                .read_text()
                .replace("{{token}}", "t")
                .replace("{{assets}}", web.ASSETS)
                .encode()
            )
            ctype = "text/html; charset=utf-8"
        elif path in ("/applet-a.html", "/applet-b.html"):
            body, ctype = b"<!doctype html><title>Applet</title><p>Applet</p>", "text/html; charset=utf-8"
        elif path in static:
            body, ctype = (web.SITE / path.lstrip("/")).read_bytes(), static[path]
        else:
            writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            await writer.drain()
            writer.close()
            return
        hdr = f"HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        writer.write(hdr.encode() + body)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    app_a, app_b = f"{base}applet-a.html", f"{base}applet-b.html"
    state["view"] = make_view(applet_url=app_a)
    raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"

    async def drive_focus(devtools: picture.DevTools, url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.bringToFront", {}, session)
        metrics = {"width": 1280, "height": 720, "deviceScaleFactor": 1, "mobile": False}
        await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
        await devtools.loaded((await devtools.call("Page.navigate", {"url": url}, session))["loaderId"])
        await devtools.evaluate(
            f"""(async () => {{
              await window.__ccuReady();
              await {raf2};
              window.__extClicks = [];
              document.addEventListener('click', (e) => {{
                const a = e.target?.closest?.('a[target="_blank"]');
                if (a) {{
                  window.__extClicks.push({{ trusted: e.isTrusted, href: a.getAttribute('href') }});
                  e.preventDefault();
                }}
              }});
            }})()""",
            session,
        )

        async def send_enter() -> None:
            for kind in ("keyDown", "keyUp"):
                key = {"type": kind, "key": "Enter", "code": "Enter", "text": "\r", "windowsVirtualKeyCode": 13}
                await devtools.call("Input.dispatchKeyEvent", key, session)

        async def focus_link(selector: str, slot: str) -> bool:
            return bool(
                await devtools.evaluate(
                    f"""(() => {{
                      const el = document.querySelector({json.dumps(selector)});
                      el.focus({{ preventScroll: true }});
                      window[{json.dumps(slot)}] = el;
                      return document.activeElement === el;
                    }})()""",
                    session,
                )
            )

        async def check_link(
            name: str,
            selector: str,
            on_changed: Callable[[], Awaitable[None]],
            wait_changed: str,
            on_unchanged: Callable[[], Awaitable[None]],
            wait_unchanged: str,
            *,
            wait_nav: str | None = None,
        ) -> dict[str, Any]:
            focused_before = await focus_link(selector, "__oldLink")
            clicks_before = int(await devtools.evaluate("window.__extClicks.length", session))
            await on_changed()
            await _cdp_poll(devtools, session, wait_changed, f"{name}-changed")
            changed_state = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  const el = document.querySelector({json.dumps(selector)});
                  return {{
                    stillOnLink: document.activeElement === el,
                    oldConnected: window.__oldLink.isConnected,
                    activeTag: document.activeElement?.tagName ?? null,
                    hashBeforeEnter: location.hash,
                  }};
                }})()""",
                session,
            )
            await send_enter()
            await asyncio.sleep(0.1)
            after_changed = await devtools.evaluate(
                f"(async () => {{ await {raf2};"
                " return { clicks: window.__extClicks.length, hash: location.hash }; })()",
                session,
            )
            focused_kept = await focus_link(selector, "__keptLink")
            await on_unchanged()
            await _cdp_poll(devtools, session, wait_unchanged, f"{name}-unchanged")
            same_node = bool(
                await devtools.evaluate(
                    f"(async () => {{ await {raf2}; return document.activeElement === window.__keptLink; }})()",
                    session,
                )
            )
            await send_enter()
            if wait_nav is not None:
                await _cdp_poll(devtools, session, wait_nav, f"{name}-nav")
                after_unchanged: Any = await devtools.evaluate("location.hash", session)
            else:
                await _cdp_poll(
                    devtools,
                    session,
                    f"window.__extClicks.length === {after_changed['clicks'] + 1}",
                    f"{name}-enter",
                )
                after_unchanged = await devtools.evaluate("window.__extClicks[window.__extClicks.length - 1]", session)
            return {
                "focusedBefore": focused_before,
                "changed": changed_state,
                "clicksAddedOnChanged": after_changed["clicks"] - clicks_before,
                "hashAfterChanged": after_changed["hash"],
                "focusedKept": focused_kept,
                "sameNode": same_node,
                "afterUnchanged": after_unchanged,
            }

        results: dict[str, Any] = {}

        await _cdp_poll(
            devtools,
            session,
            'document.querySelector(".cite-ext")?.getAttribute("href") === "https://example.com/cite/v1"',
            "cite-src-init",
        )
        results["citeSource"] = await check_link(
            "cite-src",
            ".cite-ext",
            lambda: push(make_view(drive="d1", cite_url="https://example.com/cite/v2", applet_url=app_a)),
            'document.querySelector(".cite-ext")?.getAttribute("href") === "https://example.com/cite/v2"',
            lambda: push(
                make_view(
                    drive="d1",
                    cite_url="https://example.com/cite/v2",
                    cite_words="Keep local index warm v2",
                    applet_url=app_a,
                )
            ),
            '(document.querySelector(".cite-words")?.textContent ?? "").includes("Keep local index warm v2")',
        )

        results["citeBack"] = await check_link(
            "cite-back",
            ".cite-card .ds-secondary-btn",
            lambda: push(
                make_view(
                    drive="d2",
                    cite_url="https://example.com/cite/v2",
                    cite_words="Keep local index warm v2",
                    applet_url=app_a,
                )
            ),
            'document.querySelector(".cite-card .ds-secondary-btn")?.getAttribute("href") === "#/queue?drive=d2"',
            lambda: push(
                make_view(
                    drive="d2",
                    cite_url="https://example.com/cite/v2",
                    cite_words="Keep local index warm v3",
                    applet_url=app_a,
                )
            ),
            '(document.querySelector(".cite-words")?.textContent ?? "").includes("Keep local index warm v3")',
            wait_nav='location.hash === "#/queue?drive=d2"',
        )

        state["view"] = make_view(drive="d1", applet_url=app_a)
        await devtools.evaluate('localStorage.clear(); location.hash = "#/queue/missing-9?drive=d1";', session)
        await _cdp_poll(
            devtools,
            session,
            'document.querySelector(\'[data-missing-item="missing-9"] .ds-secondary-btn\')'
            '?.getAttribute("href") === "#/queue?drive=d1"',
            "missing-init",
        )
        results["missingBack"] = await check_link(
            "missing-back",
            '[data-missing-item="missing-9"] .ds-secondary-btn',
            lambda: push(make_view(drive="d2", applet_url=app_a)),
            'document.querySelector(\'[data-missing-item="missing-9"] .ds-secondary-btn\')'
            '?.getAttribute("href") === "#/queue?drive=d2"',
            lambda: push(make_view(drive="d2", applet_url=app_a, applet_title="Choose retention window v2?")),
            '(document.querySelector(".ds-nav-list")?.textContent ?? "").includes("Choose retention window v2?")',
            wait_nav='location.hash === "#/queue?drive=d2"',
        )

        state["view"] = make_view(
            drive="d1", pr_url="https://example.com/pr/101", pr_verdict="pending", applet_url=app_a
        )
        await devtools.evaluate('localStorage.clear(); location.hash = "#/queue/dec-pr?drive=d1";', session)
        await _cdp_poll(
            devtools,
            session,
            'document.querySelector(".ds-pr-checks a.text-button")?.getAttribute("href")'
            ' === "https://example.com/pr/101"',
            "pr-init",
        )
        results["prLink"] = await check_link(
            "pr-link",
            ".ds-pr-checks a.text-button",
            lambda: push(
                make_view(drive="d1", pr_url="https://example.com/pr/102", pr_verdict="pending", applet_url=app_a)
            ),
            'document.querySelector(".ds-pr-checks a.text-button")?.getAttribute("href")'
            ' === "https://example.com/pr/102"',
            lambda: push(
                make_view(drive="d1", pr_url="https://example.com/pr/102", pr_verdict="green", applet_url=app_a)
            ),
            '(document.querySelector(".ds-pr-badge")?.textContent ?? "").includes("Checks passing")',
        )

        await devtools.evaluate('location.hash = "#/queue/dec-app?drive=d1&applet=auto";', session)
        await _cdp_poll(
            devtools,
            session,
            f'document.querySelector(\'a.applet-link[target="_blank"]\')?.getAttribute("href") === {json.dumps(app_a)}',
            "applet-open-init",
        )
        results["appletOpen"] = await check_link(
            "applet-open",
            'a.applet-link[target="_blank"]',
            lambda: push(make_view(drive="d1", applet_url=app_b)),
            f'document.querySelector(\'a.applet-link[target="_blank"]\')?.getAttribute("href") === {json.dumps(app_b)}',
            lambda: push(make_view(drive="d1", applet_url=app_b, applet_title="Choose retention window v2?")),
            '(document.querySelector(".ds-question")?.textContent ?? "").includes("Choose retention window v2?")',
        )

        async def change_applet_exit() -> None:
            await devtools.evaluate(
                'history.replaceState(null, "", location.pathname + location.search'
                ' + "#/queue/dec-app?drive=d1&tab=2&applet=auto");',
                session,
            )
            await push(make_view(drive="d1", applet_url=app_b, applet_title="Choose retention window v3?"))

        results["appletExit"] = await check_link(
            "applet-exit",
            ".applet-bar-actions a.applet-link:not([target])",
            change_applet_exit,
            'document.querySelector(".applet-bar-actions a.applet-link:not([target])")'
            '?.getAttribute("href") === "#/queue/dec-app?drive=d1&tab=2"',
            lambda: push(make_view(drive="d1", applet_url=app_b, applet_title="Choose retention window v4?")),
            '(document.querySelector(".ds-question")?.textContent ?? "").includes("Choose retention window v4?")',
            wait_nav='location.hash === "#/queue/dec-app?drive=d1&tab=2"',
        )

        await devtools.evaluate(
            'location.hash = "#/queue/dec-app?drive=d1&applet=http://example.com/blocked";', session
        )
        await _cdp_poll(
            devtools,
            session,
            'document.querySelector(".applet-refused a.subtle-button")?.getAttribute("href")'
            ' === "#/queue/dec-app?drive=d1"',
            "applet-refused-init",
        )
        results["appletRefusedExit"] = await check_link(
            "applet-refused-exit",
            ".applet-refused a.subtle-button",
            lambda: push(make_view(drive="d2", applet_url=app_b, applet_title="Choose retention window v4?")),
            'document.querySelector(".applet-refused a.subtle-button")?.getAttribute("href")'
            ' === "#/queue/dec-app?drive=d2"',
            lambda: push(make_view(drive="d2", applet_url=app_b, applet_title="Choose retention window v5?")),
            '(document.querySelector(".ds-question")?.textContent ?? "").includes("Choose retention window v5?")',
            wait_nav='location.hash === "#/queue/dec-app?drive=d2"',
        )

        return json.dumps(results), b""

    try:
        monkeypatch.setattr(picture, "drive", drive_focus)
        probe, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/item/rec-1?drive=d1", tmp_path / "link-focus", size=(1280, 720)
        )
    finally:
        for w in list(streams):
            w.close()
        server.close()

    got = json.loads(probe)
    for key, expected_href in (
        ("citeSource", "https://example.com/cite/v2"),
        ("prLink", "https://example.com/pr/102"),
        ("appletOpen", app_b),
    ):
        row = got[key]
        assert row["focusedBefore"] is True and row["focusedKept"] is True and row["sameNode"] is True
        assert row["changed"]["stillOnLink"] is False and row["changed"]["oldConnected"] is False
        assert row["changed"]["activeTag"] == "BODY" and row["clicksAddedOnChanged"] == 0
        assert row["afterUnchanged"] == {"trusted": True, "href": expected_href}

    for key, expected_hash in (
        ("citeBack", "#/queue?drive=d2"),
        ("missingBack", "#/queue?drive=d2"),
        ("appletExit", "#/queue/dec-app?drive=d1&tab=2"),
        ("appletRefusedExit", "#/queue/dec-app?drive=d2"),
    ):
        row = got[key]
        assert row["focusedBefore"] is True and row["focusedKept"] is True and row["sameNode"] is True
        assert row["changed"]["stillOnLink"] is False and row["changed"]["oldConnected"] is False
        assert row["changed"]["activeTag"] == "BODY"
        assert row["hashAfterChanged"] == row["changed"]["hashBeforeEnter"]
        assert row["afterUnchanged"] == expected_hash


@pytest.mark.anyio
async def test_drive_shell_drops_nav_focus_when_destination_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = [1_700_000_610.0]
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])
    daemon.submit("owner.said", "web/d1", {"text": "Birch telemetry"})
    d1 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", d1, {"question": "route", "lane": "lane-birch", "channel": None})
    daemon.submit("task", d1, {"brief": "Telemetry retention check", "needs": {"node": "work"}})
    now[0] += 1.0
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Rotate telemetry key?"}})
    dec_a = f"dec-{daemon.state.seq}"
    now[0] += 1.0
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Archive cold spans?"}})
    dec_b = f"dec-{daemon.state.seq}"
    now[0] += 1.0
    daemon.submit("decide", d1, {"doc": QUESTION | {"title": "Compress daily logs?"}})
    dec_done = f"dec-{daemon.state.seq}"
    daemon.submit("decision.answered", dec_done, {"answer": "Yes", "source": "web"})

    channel = web.Web(daemon)
    orig_stream = channel.stream
    orig_served = web.served
    streams: list[asyncio.StreamWriter] = []

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    def wrapped_served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
        if path == "/test/nav-applet.html":
            return 200, picture.response(200, b"<!doctype html><html><body>Preview applet</body></html>", "text/html")
        return orig_served(path, token, accept)

    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    monkeypatch.setattr(web, "served", wrapped_served)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"

    async def drive_focus(devtools: picture.DevTools, _url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.bringToFront", {}, session)

        async def send_key(key: str, code: str, text: str, vk: int) -> None:
            for kind in ("keyDown", "keyUp"):
                ev = {"type": kind, "key": key, "code": code, "text": text, "windowsVirtualKeyCode": vk}
                await devtools.call("Input.dispatchKeyEvent", ev, session)

        async def check_nav(
            width: int,
            height: int,
            mobile: bool,
            hash_path: str,
            selector: str,
            tag: str,
            expected_next: str,
            *,
            open_answered: bool = False,
        ) -> dict[str, Any]:
            metrics = {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": mobile}
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
            target = f"{base}?shell=drive&clearCache=1&vp={tag}{hash_path}"
            await devtools.loaded((await devtools.call("Page.navigate", {"url": target}, session))["loaderId"])
            await devtools.evaluate(f"(async () => {{ await window.__ccuReady(); await {raf2}; }})()", session)
            if open_answered:
                await _cdp_poll(
                    devtools,
                    session,
                    'Boolean(document.querySelector(".ds-answered-fold > summary"))',
                    f"{tag}-answered-fold",
                )
                await devtools.evaluate('document.querySelector(".ds-answered-fold > summary").click()', session)
            sel_js = json.dumps(selector)
            next_card_js = json.dumps(f'[data-key="card-{expected_next}"]')
            fold_cond = 'Boolean(document.querySelector(".ds-answered-fold")?.open) && ' if open_answered else ""
            await _cdp_poll(
                devtools,
                session,
                (
                    f'{fold_cond}Boolean(document.querySelector("iframe.applet-frame")) '
                    f'&& (document.querySelector({sel_js})?.getAttribute("href") ?? "").includes("applet=")'
                ),
                f"{tag}-applet-nav",
            )
            prep = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  const el = document.querySelector({sel_js});
                  el.focus({{ preventScroll: true }});
                  window.__oldNav = el;
                  return {{
                    focused: document.activeElement === el,
                    hrefBefore: el.getAttribute('href'),
                    keyBefore: el.getAttribute('data-key'),
                  }};
                }})()""",
                session,
            )
            await send_key("j", "KeyJ", "j", 74)
            await _cdp_poll(
                devtools,
                session,
                (
                    f"location.hash.includes({json.dumps(expected_next)}) "
                    f"&& Boolean(document.querySelector({next_card_js})) "
                    f'&& !(document.querySelector({sel_js})?.getAttribute("href") ?? "").includes("applet=")'
                ),
                f"{tag}-moved-next",
            )
            after_j = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  const el = document.querySelector({sel_js});
                  return {{
                    stillOnLink: document.activeElement === el,
                    oldConnected: Boolean(window.__oldNav?.isConnected),
                    activeTag: document.activeElement?.tagName ?? null,
                    hrefAfter: el?.getAttribute('href') ?? null,
                    keyAfter: el?.getAttribute('data-key') ?? null,
                    hashAfterJ: location.hash,
                  }};
                }})()""",
                session,
            )
            await send_key("Enter", "Enter", "\r", 13)
            await asyncio.sleep(0.1)
            after_enter = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  return {{
                    hashAfterEnter: location.hash,
                    cardAfterEnter: document.querySelector('.ds-card')?.getAttribute('data-key') ?? null,
                  }};
                }})()""",
                session,
            )
            return prep | after_j | after_enter

        waiting_sel = f'.ds-nav-list li[data-key="nav-{dec_a}"] a'
        answered_sel = ".ds-answered-list a.ds-nav-item"
        waiting_hash = f"#/queue/{dec_a}?drive={d1}&applet=/test/nav-applet.html"
        answered_hash = f"#/item/{dec_done}?drive={d1}&applet=/test/nav-applet.html"
        desktop_waiting = await check_nav(1280, 720, False, waiting_hash, waiting_sel, "w1280", dec_b)
        phone_waiting = await check_nav(390, 844, True, waiting_hash, waiting_sel, "w390", dec_b)
        desktop_answered = await check_nav(
            1280, 720, False, answered_hash, answered_sel, "a1280", dec_a, open_answered=True
        )
        return (
            json.dumps(
                {
                    "desktopWaiting": desktop_waiting,
                    "phoneWaiting": phone_waiting,
                    "desktopAnswered": desktop_answered,
                }
            ),
            b"",
        )

    try:
        monkeypatch.setattr(picture, "drive", drive_focus)
        probe, _ = await picture.capture(
            f"{base}?shell=drive&clearCache=1#/queue/{dec_a}?drive={d1}&applet=/test/nav-applet.html",
            tmp_path / "nav-dest-focus",
            size=(1280, 720),
        )
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(probe)
    for name, kind, item_id, expected_next in (
        ("desktopWaiting", "nav-link", dec_a, dec_b),
        ("phoneWaiting", "nav-link", dec_a, dec_b),
        ("desktopAnswered", "answered-link", dec_done, dec_a),
    ):
        res = got[name]
        assert res["focused"] is True, (name, res)
        assert "applet=" in res["hrefBefore"] and "applet=" not in res["hrefAfter"], (name, res)
        assert res["keyBefore"] == json.dumps([kind, item_id, res["hrefBefore"]], separators=(",", ":")), (name, res)
        assert res["keyAfter"] == json.dumps([kind, item_id, res["hrefAfter"]], separators=(",", ":")), (name, res)
        assert res["stillOnLink"] is False and res["oldConnected"] is False and res["activeTag"] == "BODY", (name, res)
        assert res["hashAfterEnter"] == res["hashAfterJ"] and expected_next in res["hashAfterEnter"], (name, res)
        assert res["cardAfterEnter"] == f"card-{expected_next}", (name, res)


@pytest.mark.anyio
async def test_classic_queue_drops_choice_focus_on_question_change_and_keeps_unchanged_redraw(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    now = [1_700_000_710.0]

    def doc_with(title: str, note: str, *, fold: bool | None = None) -> dict[str, Any]:
        text_block: dict[str, Any] = {"kind": "text", "text": note}
        opt_block: dict[str, Any] = {
            "kind": "options",
            "recommended": "Yes",
            "options": [{"label": "Yes"}, {"label": "No"}],
        }
        if fold is not None:
            text_block["fold"] = fold
            opt_block["fold"] = fold
        return {"title": title, "blocks": [text_block, opt_block]}

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now[0])

    def seed_drive(src: str, drive_text: str, lane: str, brief: str, title: str, note: str) -> tuple[str, str]:
        daemon.submit("owner.said", src, {"text": drive_text})
        drive_id = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", drive_id, {"question": "route", "lane": lane, "channel": None})
        daemon.submit("task", drive_id, {"brief": brief, "needs": {"node": "work"}})
        now[0] += 1.0
        daemon.submit("decide", drive_id, {"doc": doc_with(title, note)})
        return drive_id, f"dec-{daemon.state.seq}"

    d390, dec390 = seed_drive(
        "web/q390",
        "Meadow schedule",
        "lane-meadow",
        "Meadow valve plan",
        "Water north meadow at dawn?",
        "Confirm the morning valve schedule.",
    )
    d1280, dec1280 = seed_drive(
        "web/q1280",
        "Orchard ledger",
        "lane-orchard",
        "Orchard pruning plan",
        "Prune east orchard row today?",
        "Confirm the morning pruning plan.",
    )

    channel = web.Web(daemon)
    orig_stream = channel.stream
    orig_act = channel.act
    streams: list[asyncio.StreamWriter] = []
    writes: list[dict[str, Any]] = []

    async def wrapped_stream(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str
    ) -> None:
        streams.append(writer)
        await orig_stream(reader, writer, after, query)

    async def wrapped_act(body: Mapping[str, Any], allowed: bool) -> tuple[int, bytes]:
        writes.append(dict(body))
        return await orig_act(body, allowed)

    monkeypatch.setattr(web, "COALESCE", 0.05)
    monkeypatch.setattr(channel, "stream", wrapped_stream)
    monkeypatch.setattr(channel, "act", wrapped_act)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/"
    raf2 = "new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))"

    async def drive_focus(devtools: picture.DevTools, _url: str, *_: object) -> tuple[str, bytes]:
        tab = (await devtools.call("Target.createTarget", {"url": "about:blank"}))["targetId"]
        session = (await devtools.call("Target.attachToTarget", {"targetId": tab, "flatten": True}))["sessionId"]
        await devtools.call("Page.enable", session=session)
        await devtools.call("Page.setLifecycleEventsEnabled", {"enabled": True}, session)
        await devtools.call("Page.bringToFront", {}, session)

        async def send_enter() -> None:
            for kind in ("keyDown", "keyUp"):
                ev = {"type": kind, "key": "Enter", "code": "Enter", "text": "\r", "windowsVirtualKeyCode": 13}
                await devtools.call("Input.dispatchKeyEvent", ev, session)

        async def tab_to(sel: str, label: str, limit: int = 50) -> None:
            match_js = f"Boolean(document.activeElement?.matches?.({json.dumps(sel)}))"
            for _ in range(limit):
                if await devtools.evaluate(match_js, session):
                    return
                for kind in ("rawKeyDown", "keyUp"):
                    ev = {
                        "type": kind,
                        "key": "Tab",
                        "code": "Tab",
                        "windowsVirtualKeyCode": 9,
                        "nativeVirtualKeyCode": 9,
                    }
                    await devtools.call("Input.dispatchKeyEvent", ev, session)
                await devtools.evaluate(raf2, session)
            raise AssertionError(f"tab-missing:{label}:{sel}")

        async def check_width(
            width: int,
            height: int,
            mobile: bool,
            drive_id: str,
            dec_id: str,
            first_q: str,
            next_q: str,
            extra_q: str,
            note: str,
            evidence_note: str,
        ) -> dict[str, Any]:
            tag = f"w{width}"
            metrics = {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": mobile}
            await devtools.call("Emulation.setDeviceMetricsOverride", metrics, session)
            await devtools.call("Emulation.setTouchEmulationEnabled", {"enabled": mobile}, session)
            for at in ("about:blank", f"{base}#/queue?drive={drive_id}"):
                await devtools.loaded((await devtools.call("Page.navigate", {"url": at}, session))["loaderId"])
            await devtools.evaluate(f"(async () => {{ await window.__ccuReady(); await {raf2}; }})()", session)
            yes_sel = f'[data-answer="{dec_id}"][data-value="Yes"]'
            await _cdp_poll(
                devtools,
                session,
                (
                    f"Boolean(document.querySelector({json.dumps(yes_sel)})) "
                    f"&& document.querySelector('[data-key=\"card-{dec_id}\"] .card-title')"
                    f"?.textContent?.trim() === {json.dumps(first_q)}"
                ),
                f"{tag}-ready",
            )

            base_writes = len(writes)
            await tab_to(yes_sel, f"{tag}-changed")
            focused_before = await devtools.evaluate(
                f"""(() => {{
                  const btn = document.querySelector({json.dumps(yes_sel)});
                  window.__oldYes = btn;
                  window.__titleEl = document.querySelector('[data-key="card-{dec_id}"] .card-title');
                  return document.activeElement === btn;
                }})()""",
                session,
            )

            now[0] += 1.0
            daemon.submit("decide", drive_id, {"replaces": dec_id, "doc": doc_with(next_q, note)})
            channel.flush()
            await _cdp_poll(
                devtools,
                session,
                (
                    f"document.querySelector('[data-key=\"card-{dec_id}\"] .card-title')"
                    f"?.textContent?.trim() === {json.dumps(next_q)}"
                ),
                f"{tag}-replaced",
            )
            after_replace = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  const btn = document.querySelector({json.dumps(yes_sel)});
                  const card = document.querySelector('[data-key="card-{dec_id}"]');
                  const heading = card?.querySelector('.card-title');
                  const noticeSel = '[data-key="choice-notice-{dec_id}"][role="status"]';
                  const notice = card?.querySelector(noticeSel)?.textContent?.trim() ?? '';
                  return {{
                    stillOnYes: document.activeElement === btn,
                    oldConnected: Boolean(window.__oldYes?.isConnected),
                    activeTag: document.activeElement?.tagName ?? null,
                    focusedHeading: document.activeElement === heading && heading === window.__titleEl,
                    activeIsAnswer: Boolean(document.activeElement?.closest?.('.choices')),
                    notice,
                  }};
                }})()""",
                session,
            )
            await send_enter()
            await asyncio.sleep(0.1)
            await devtools.evaluate(raf2, session)
            after_changed_enter = {
                "writes": len(writes) - base_writes,
                "open": daemon.state[dec_id].open,
                "answer": daemon.state[dec_id].answer,
            }
            assert after_changed_enter == {"writes": 0, "open": True, "answer": None}, (
                tag,
                after_replace,
                after_changed_enter,
            )

            await tab_to(yes_sel, f"{tag}-evidence")
            focused_positive = await devtools.evaluate(
                f"""(() => {{
                  const btn = document.querySelector({json.dumps(yes_sel)});
                  window.__sameYes = btn;
                  return document.activeElement === btn;
                }})()""",
                session,
            )

            now[0] += 1.0
            daemon.submit(
                "decide",
                drive_id,
                {"replaces": dec_id, "doc": doc_with(next_q, evidence_note, fold=True)},
            )
            channel.flush()
            await _cdp_poll(
                devtools,
                session,
                (
                    f"Boolean(document.querySelector('[data-key=\"story-{dec_id}\"] cc-page')"
                    f"?.doc?.blocks?.some((b) => b.text === {json.dumps(evidence_note)} && b.fold === true))"
                ),
                f"{tag}-evidence-redraw",
            )
            after_evidence = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  const btn = document.querySelector({json.dumps(yes_sel)});
                  return {{
                    stillOnYes: document.activeElement === btn,
                    sameNode: btn === window.__sameYes && Boolean(window.__sameYes?.isConnected),
                  }};
                }})()""",
                session,
            )

            now[0] += 1.0
            daemon.submit("decide", drive_id, {"doc": doc_with(extra_q, note)})
            extra_id = f"dec-{daemon.state.seq}"
            channel.flush()
            await _cdp_poll(
                devtools,
                session,
                (
                    f"Boolean(document.querySelector('[data-key=\"rail-{extra_id}\"]')) "
                    f"&& document.querySelector('[data-key=\"card-{dec_id}\"] .card-position')"
                    "?.textContent?.replace(/\\s+/g, '') === '1/2'"
                ),
                f"{tag}-unchanged-redraw",
            )
            after_unchanged = await devtools.evaluate(
                f"""(async () => {{
                  await {raf2};
                  const btn = document.querySelector({json.dumps(yes_sel)});
                  return {{
                    stillOnYes: document.activeElement === btn,
                    sameNode: btn === window.__sameYes && Boolean(window.__sameYes?.isConnected),
                  }};
                }})()""",
                session,
            )
            await send_enter()
            await _cdp_poll(
                devtools,
                session,
                (
                    f"Boolean(document.querySelector('[data-key=\"card-{dec_id}\"] .answered') "
                    f'|| (document.querySelector(\'[data-key="receipt-{dec_id}"]\')?.textContent ?? "")'
                    '.includes("Saved"))'
                ),
                f"{tag}-saved",
            )
            after_unchanged_enter = {
                "writes": len(writes) - base_writes,
                "open": daemon.state[dec_id].open,
                "answer": pages.answer_label(daemon.state[dec_id]) if daemon.state[dec_id].answer else None,
            }
            return {
                "focusedBefore": focused_before,
                "afterReplace": after_replace,
                "afterChangedEnter": after_changed_enter,
                "focusedPositive": focused_positive,
                "afterEvidence": after_evidence,
                "afterUnchanged": after_unchanged,
                "afterUnchangedEnter": after_unchanged_enter,
            }

        w390 = await check_width(
            390,
            844,
            True,
            d390,
            dec390,
            "Water north meadow at dawn?",
            "Drain north meadow cistern now?",
            "Check south meadow gate?",
            "Confirm the morning valve schedule.",
            "Updated dawn moisture reading for the north valve.",
        )
        w1280 = await check_width(
            1280,
            720,
            False,
            d1280,
            dec1280,
            "Prune east orchard row today?",
            "Clear east orchard brush today?",
            "Check west orchard fence?",
            "Confirm the morning pruning plan.",
            "Updated morning pruning note for the east row.",
        )
        return json.dumps({"w390": w390, "w1280": w1280}), b""

    try:
        monkeypatch.setattr(picture, "drive", drive_focus)
        probe, _ = await picture.capture(
            f"{base}#/queue?drive={d390}", tmp_path / "classic-question-focus", size=(390, 844)
        )
    finally:
        for s in list(streams):
            s.close()
        server.close()
        if channel.timer:
            channel.timer.cancel()
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
        daemon.log.db.close()

    got = json.loads(probe)
    for tag in ("w390", "w1280"):
        res = got[tag]
        assert res["focusedBefore"] is True, (tag, res)
        assert res["afterReplace"] == {
            "stillOnYes": False,
            "oldConnected": False,
            "activeTag": "H2",
            "focusedHeading": True,
            "activeIsAnswer": False,
            "notice": "Question or choices updated — review before answering.",
        }, (tag, res)
        assert res["afterChangedEnter"] == {"writes": 0, "open": True, "answer": None}, (tag, res)
        assert res["focusedPositive"] is True, (tag, res)
        assert res["afterEvidence"] == {"stillOnYes": True, "sameNode": True}, (tag, res)
        assert res["afterUnchanged"] == {"stillOnYes": True, "sameNode": True}, (tag, res)
        assert res["afterUnchangedEnter"] == {"writes": 1, "open": False, "answer": "Yes"}, (tag, res)
    assert [(w["action"], w["value"]) for w in writes] == [
        (f"answer:{dec390}", "Yes"),
        (f"answer:{dec1280}", "Yes"),
    ]


def test_classic_choice_notices_prune_on_leave_and_closure() -> None:
    site = (web.SITE / "app.js").read_text()

    def fn(name: str, async_: bool = False) -> str:
        prefix = f"{'async ' if async_ else ''}function {name}("
        return f"{prefix}{site.split(prefix, 1)[1].split('\n}\n', 1)[0]}\n}}"

    hash_fn = site.split("window.addEventListener('hashchange'", 1)[1].split("\ndocument.addEventListener", 1)[0]
    script = "\n".join(
        [
            "let view = null, moments = [], older = null, historyRange = null;",
            "let lastHash = '#/queue?drive=ask-1', lastAnswer = null, warmed = true;",
            "let focusId = null, focusIndex = 0, mapSelected = null, historyLimit = 60;",
            "let pendingCustomHash = null, routeFromCustom = false, onHash = null;",
            "let activeKey = null, activeSectionKey = null;",
            "const sources = [], patched = {}, drafts = new Map(), receipts = new Map();",
            "const docs = new Map(), scrolls = new Map();",
            "const lastRunProgress = new Map(), lastTaskProgress = new Map();",
            "const location = { hash: lastHash };",
            "const history = { replaceState(_s, _t, u) { location.hash = u; } };",
            "const window = { addEventListener(_k, f) { onHash = f; }, scrollY: 0, scrollTo() {} };",
            "const CSS = { escape: (s) => String(s) };",
            "class Element {}",
            "const makeActive = () => Object.assign(new Element(), {",
            "  closest: (s) => (s === '.choices[data-key]' && activeKey ? {",
            "    getAttribute: () => activeKey,",
            "    closest: (p) => (p === '.decision-actions[data-key]' && activeSectionKey",
            "      ? { getAttribute: () => activeSectionKey } : null),",
            "  } : null),",
            "});",
            "const document = {",
            "  title: '',",
            "  get activeElement() { return activeKey ? makeActive() : null; },",
            "  querySelectorAll: () => [],",
            "};",
            "const stubEl = {",
            "  querySelectorAll: () => [], classList: { toggle() {} },",
            "  hidden: false, open: false, close() {},",
            "};",
            "const screenEl = {",
            "  querySelectorAll(sel) {",
            "    if (sel !== '.decision-actions[data-key^=\"choices-\"]') return [];",
            "    return [...(patched['#screen'] ?? '').matchAll(/data-key=\"(choices-[^\"]+)\"/g)]",
            "      .map(([, k]) => ({ getAttribute: () => k }));",
            "  },",
            "};",
            "const $ = (s) => (s === '#screen' ? screenEl",
            "  : s === 'meta[name=ccu-token]' ? { content: 'tok' }",
            "  : s.startsWith('[data-key=\"card-') ? null : stubEl);",
            "const patch = (s, h) => { patched[s] = h; };",
            "const setConnection = () => {}, notify = () => {}, reviewOpenItem = () => {}, hideCitation = () => {};",
            "const mergeMoments = () => [], humanizeMoments = (m) => m, inline = (t) => esc(t);",
            "const renderChrome = () => {}, renderDocs = () => {}, renderCcPages = () => {};",
            "const renderMap = () => {}, renderContext = () => {}, renderReceipt = () => {};",
            "const shouldShowMap = () => false, filters = () => '', driveSwitcherHTML = () => '';",
            "const icon = () => '', link = (_h, t) => t, answeredText = () => '', pageDecisionId = () => null;",
            "const subject = (id) => (decisionOf(id)",
            "  ? { kind: 'Decision', title: decisionOf(id).title, data: decisionOf(id) } : null);",
            "const guessKind = () => 'Item', scopeAsks = () => [], nowHTML = () => '<p>Now</p>';",
            "const currentActionItem = () => (route.page === 'queue' ? focused() : null);",
            "const queueHTML = () => { const cur = focused(); return cur ? choices(cur) : ''; };",
            "const itemHTML = () => {",
            "  const d = decisionOf(route.id);",
            "  return d ? choices({ id: route.id, kind: 'decision', title: d.title, options: d.options }) : '';",
            "};",
            "class EventSource {",
            "  constructor(u) { this.url = u; this.h = {}; sources.push(this); }",
            "  addEventListener(k, f) { (this.h[k] ??= []).push(f); }",
            "  emit(k, e) { for (const f of this.h[k] ?? []) f(e); }",
            "  close() {}",
            "}",
            "const itemResponses = new Map();",
            "globalThis.fetch = async (u) => {",
            "  const id = decodeURIComponent(String(u).split('/api/item/')[1] ?? '');",
            "  const r = itemResponses.get(id) ?? { status: 404, ok: false };",
            "  return { status: r.status, ok: r.ok, json: async () => r.body };",
            "};",
            "const esc" + site.split("const esc", 1)[1].split("\nconst paths", 1)[0],
            "const fetchedItems" + site.split("const fetchedItems", 1)[1].split("\nconst citeState", 1)[0],
            "const SHELLS" + site.split("const SHELLS", 1)[1].split("\nfunction humanizeMoments", 1)[0],
            *(
                fn(n)
                for n in (
                    "readRoute",
                    "projectFor",
                    "queueMatches",
                    "filteredQueue",
                    "queueSlots",
                    "focused",
                    "isQueuePage",
                    "actionReceipt",
                    "choices",
                    "renderPage",
                    "render",
                )
            ),
            fn("fetchItem", async_=True),
            "let route = readRoute();",
            "let stream = null;" + site.split("let stream = null;", 1)[1].split("\nif (!location.hash", 1)[0],
            f"window.addEventListener('hashchange'{hash_fn}",
            "const NOTICE = 'Question or choices updated — review before answering.';",
            "const mkDec = (id, title, open = true, extra = {}) => ({",
            "  id, open, title, options: ['Yes', 'No'], ...extra,",
            "  doc: { title, blocks: [{ kind: 'options', options: [{ label: 'Yes' }, { label: 'No' }] }] },",
            "});",
            "const mkItem = (id, title) => ({ id, kind: 'decision', title, options: ['Yes', 'No'], priorities: [] });",
            "const keyOf = (h) => h.match(/class=\"choices\" data-key=\"([^\"]+)\"/)?.[1] ?? null;",
            "const hasNotice = (h) => h.includes(NOTICE);",
            "(async () => {",
            "  connectStream('ask-1', '');",
            "  const emit = (payload) => sources.at(-1).emit('message', { data: JSON.stringify(payload) });",
            "  const base = {",
            "    drive: 'ask-1', drive_title: 'Meadow',",
            "    drives: [{ id: 'ask-1', title: 'Meadow' }, { id: 'ask-2', title: 'Orchard' }],",
            "    projects: [], nav: [], runs: [], asks: {}, tasks: {}, changes: {}, pages: {}, listed: [],",
            "    decisions: {",
            "      'dec-a': mkDec('dec-a', 'Open north gate?'),",
            "      'dec-b': mkDec('dec-b', 'Open south gate?'),",
            "    },",
            "    queue: [mkItem('dec-a', 'Open north gate?'), mkItem('dec-b', 'Open south gate?')],",
            "  };",
            "  emit({ view: base, history: [], more: null });",
            "  const k1 = keyOf(patched['#screen']);",
            "  activeKey = k1; activeSectionKey = 'choices-dec-a';",
            "  emit({ view: {",
            "    decisions: { 'dec-a': mkDec('dec-a', 'Close north gate?') },",
            "    queue: [mkItem('dec-a', 'Close north gate?'), mkItem('dec-b', 'Open south gate?')],",
            "  } });",
            "  activeKey = null; activeSectionKey = null;",
            "  const k2 = keyOf(patched['#screen']);",
            "  const noticeHtml = patched['#screen'];",
            "  const afterChange = { has: choiceNotices.get('dec-a') === k2, shown: hasNotice(noticeHtml) };",
            "  emit({ view: {",
            "    decisions: { 'dec-c': mkDec('dec-c', 'Open east gate?') },",
            "    queue: [",
            "      mkItem('dec-a', 'Close north gate?'),",
            "      mkItem('dec-b', 'Open south gate?'),",
            "      mkItem('dec-c', 'Open east gate?'),",
            "    ],",
            "  } });",
            "  const afterUnchanged = {",
            "    has: choiceNotices.get('dec-a') === k2,",
            "    shown: hasNotice(patched['#screen']),",
            "    sameHtml: patched['#screen'] === noticeHtml,",
            "  };",
            "  location.hash = '#/queue/dec-b?drive=ask-1'; onHash();",
            "  const afterSwitchAway = choiceNotices.has('dec-a');",
            "  location.hash = '#/queue/dec-a?drive=ask-1'; onHash();",
            "  const afterSwitchBack = { has: choiceNotices.has('dec-a'), shown: hasNotice(patched['#screen']) };",
            "  activeKey = k2; activeSectionKey = 'choices-dec-a';",
            "  emit({ view: {",
            "    decisions: { 'dec-a': mkDec('dec-a', 'Lock north gate?') },",
            "    queue: [mkItem('dec-a', 'Lock north gate?'), mkItem('dec-b', 'Open south gate?')],",
            "  } });",
            "  activeKey = null; activeSectionKey = null;",
            "  const k3 = keyOf(patched['#screen']);",
            "  location.hash = '#/item/dec-a?drive=ask-1'; onHash();",
            "  const afterItemRoute = { has: choiceNotices.has('dec-a'), shown: hasNotice(patched['#screen']) };",
            "  location.hash = '#/queue?drive=ask-1'; onHash();",
            "  activeKey = k3; activeSectionKey = 'choices-dec-a';",
            "  emit({ view: {",
            "    decisions: { 'dec-a': mkDec('dec-a', 'Seal north gate?') },",
            "    queue: [mkItem('dec-a', 'Seal north gate?'), mkItem('dec-b', 'Open south gate?')],",
            "  } });",
            "  activeKey = null; activeSectionKey = null;",
            "  const k4 = keyOf(patched['#screen']);",
            "  emit({ view: {",
            "    decisions: { 'dec-a': mkDec('dec-a', 'Seal north gate?', false, { answer: 'Yes' }) },",
            "    queue: [mkItem('dec-b', 'Open south gate?')],",
            "  } });",
            "  const afterClosed = choiceNotices.has('dec-a');",
            "  emit({ view: {",
            "    decisions: { 'dec-a': mkDec('dec-a', 'Seal north gate?', true) },",
            "    queue: [mkItem('dec-a', 'Seal north gate?'), mkItem('dec-b', 'Open south gate?')],",
            "  } });",
            "  focusId = 'dec-a'; render();",
            "  const afterReopened = { has: choiceNotices.has('dec-a'), shown: hasNotice(patched['#screen']) };",
            "  activeKey = k4; activeSectionKey = 'choices-dec-a';",
            "  emit({ view: {",
            "    decisions: { 'dec-a': mkDec('dec-a', 'Latch north gate?') },",
            "    queue: [mkItem('dec-a', 'Latch north gate?'), mkItem('dec-b', 'Open south gate?')],",
            "  } });",
            "  activeKey = null; activeSectionKey = null;",
            "  fetchedItems.set('dec-a', { kind: 'decision', ...mkDec('dec-a', 'Latch north gate?', true) });",
            "  emit({ view: { decisions: { 'dec-a': null }, queue: [mkItem('dec-b', 'Open south gate?')] } });",
            "  const afterRemoved = choiceNotices.has('dec-a');",
            "  choiceNotices.set('dec-x', 'k-x');",
            "  itemResponses.set('dec-x', { status: 200, ok: true,",
            "    body: { kind: 'decision', ...mkDec('dec-x', 'Closed x?', false) } });",
            "  await fetchItem('dec-x', true);",
            "  const afterFetchClosed = choiceNotices.has('dec-x');",
            "  choiceNotices.set('dec-y', 'k-y');",
            "  itemResponses.set('dec-y', { status: 404, ok: false });",
            "  await fetchItem('dec-y', true);",
            "  const afterFetch404 = choiceNotices.has('dec-y');",
            "  choiceNotices.set('dec-b', 'k-b');",
            "  connectStream('ask-2', '');",
            "  const afterDriveSwitch = choiceNotices.size;",
            "  console.log(JSON.stringify({",
            "    afterChange, afterUnchanged, afterSwitchAway, afterSwitchBack, afterItemRoute,",
            "    afterClosed, afterReopened, afterRemoved, afterFetchClosed, afterFetch404, afterDriveSwitch,",
            "  }));",
            "})();",
        ]
    )
    out = subprocess.run(["bun", "-e", script], capture_output=True, text=True, check=True)
    got = json.loads(out.stdout)
    assert got == {
        "afterChange": {"has": True, "shown": True},
        "afterUnchanged": {"has": True, "shown": True, "sameHtml": True},
        "afterSwitchAway": False,
        "afterSwitchBack": {"has": False, "shown": False},
        "afterItemRoute": {"has": False, "shown": False},
        "afterClosed": False,
        "afterReopened": {"has": False, "shown": False},
        "afterRemoved": False,
        "afterFetchClosed": False,
        "afterFetch404": False,
        "afterDriveSwitch": 0,
    }
