from __future__ import annotations

import asyncio
import json
import socket
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, picture, reduce
from cc_unichat.daemon import START_PREP, STARTING, Daemon, Drives, start_prep
from cc_unichat.effects import Outcome, Refused
from cc_unichat.log import DriveLog, Log, StateError
from cc_unichat.model import OWNER, Ask, Effect, Lane, Post, Run, State
from cc_unichat.pages import NO_PAGE
from cc_unichat.reduce import JUDGE_LEASE
from cc_unichat.slack import Slack
from cc_unichat.speak import NOWHERE
from cc_unichat.spend import BUDGET, DEFAULT

REPLY = {"title": "No reason.", "blocks": [{"kind": "text", "text": "They were held for checks."}]}
THREAD_LINK = "https://acme.slack.com/archives/C1/p1000000002000002?thread_ts=1000000001.000001&cid=C1"

pytestmark = pytest.mark.anyio


class Fakes:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.now = 0.0

    async def react(self, id: str, effect: Effect, state: State) -> Outcome:
        self.calls.append((id, effect.kind))
        return "reacted", "C1/1.0", {"emoji": "eyes"}

    async def judge(self, id: str, effect: Effect, state: State) -> Outcome:
        self.calls.append((id, effect.kind))
        if effect.data["question"] == "advice":
            return "judge.answered", effect.data["about"], {"question": "advice", "note": None}
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}

    async def broken(self, id: str, effect: Effect, state: State) -> Outcome:
        raise RuntimeError("no route to host")

    async def publish(self, id: str, effect: Effect, state: State) -> Outcome:
        return "post.published", effect.data["post"], {"ref": f"C1/{id}"}

    async def rewrite(self, id: str, effect: Effect, state: State) -> Outcome:
        return "post.rewritten", effect.data["post"], {"doc": effect.data["doc"], "was": effect.data["doc"]}

    async def title(self, id: str, effect: Effect, state: State) -> Outcome:
        self.calls.append((id, effect.kind))
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    def daemon(self, path: Path, **executors: object) -> Daemon:
        table = {
            "react": self.react,
            "judge": self.judge,
            "run.start": self.react,
            "publish": self.publish,
            "rewrite": self.rewrite,
            "title": self.title,
        }
        table |= executors
        return Daemon(Log(path / "log.db"), table, lambda: self.now)


async def settle(daemon: Daemon) -> None:
    while pending := [task for task in daemon.running if not task.done()]:
        await asyncio.gather(*pending)


async def test_each_effect_runs_once_and_its_outcome_is_an_event(tmp_path: Path) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    assert fakes.calls == [("1.0", "react"), ("1.1", "judge"), ("1.2", "title"), ("3.0", "run.start")]
    assert daemon.state["ask-1"].lane == "lane-a"
    assert daemon.log.pending() == []


async def test_a_failing_effect_becomes_one_unjudged_defect_not_a_crash(tmp_path: Path) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path, judge=fakes.broken)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    assert daemon.state.defects == {"effect.failed:judge": 1}
    assert daemon.log.pending() == []


async def test_a_restart_runs_only_the_effects_that_never_finished(tmp_path: Path) -> None:
    fakes = Fakes()
    log = Log(tmp_path / "log.db")
    state, _ = log.append(State(), 0.0, "owner.said", "C1/1.0", {"text": "ship it"})
    log.append(state, 0.0, "reacted", "C1/1.0", {"emoji": "eyes"}, done="1.0")
    daemon = fakes.daemon(tmp_path)
    daemon.resume()
    await settle(daemon)
    assert fakes.calls == [("1.1", "judge"), ("1.2", "title"), ("3.0", "run.start")]


async def test_resuming_after_a_submit_runs_each_pending_effect_once(tmp_path: Path) -> None:
    fakes = Fakes()
    log = Log(tmp_path / "log.db")
    state, _ = log.append(State(), 0.0, "owner.said", "C1/1.0", {"text": "before"})
    log.append(state, 0.0, "reacted", "C1/1.0", {"emoji": "eyes"}, done="1.0")
    daemon = fakes.daemon(tmp_path)
    daemon.submit("owner.said", "C2/2.0", {"text": "after"})
    daemon.resume()
    await settle(daemon)
    assert fakes.calls == [
        ("3.0", "react"),
        ("3.1", "judge"),
        ("3.2", "title"),
        ("1.1", "judge"),
        ("1.2", "title"),
        ("5.0", "run.start"),
        ("7.0", "run.start"),
    ]
    assert daemon.log.pending() == []
    if daemon.timer:
        daemon.timer.cancel()


async def test_a_deadline_fires_from_the_state_once_its_time_comes(tmp_path: Path) -> None:
    fakes = Fakes()

    daemon = fakes.daemon(tmp_path, judge=fakes.react)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    daemon.fire()
    assert daemon.state["ask-1"].lane is None
    fakes.now = JUDGE_LEASE
    daemon.fire()
    assert daemon.state["ask-1"].lane == "lane-main"
    await settle(daemon)
    daemon.timer.cancel()


async def test_a_tool_call_over_the_socket_is_appended_and_a_subject_can_be_read_back(tmp_path: Path) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    socket = tmp_path / "ccu.sock"
    server = await daemon.listen(socket)

    async def call(**request: object) -> dict:
        reader, writer = await asyncio.open_unix_connection(str(socket))
        writer.write(json.dumps(request).encode() + b"\n")
        return json.loads(await reader.readline())

    assert await call(kind="ruling", subject="merging", data={"words": "tooling merges without me"}) == {"seq": 1}
    assert await call(kind="decision.answered", subject="dec-1", data={"answer": "Merge"}) == {
        "refused": "decision.answered"
    }
    assert daemon.state.seq == 1
    shown = await call(kind="show", subject="ruling-1")
    assert shown["words"] == "tooling merges without me"
    card = Post(id="post-1", wait=None, about="dec-1", channel="C1", doc={}, at=5.0, ref="https://acme.slack.com/p1")
    daemon.state = daemon.state.put(card)
    shown = await call(kind="show", subject="post-1")
    assert (shown["channel"], shown["ref"], shown["at"]) == ("C1", "https://acme.slack.com/p1", 5.0)
    assert await call(kind="show", subject="post-9") == {"unknown": "post-9"}
    server.close()


async def test_a_refused_effect_is_reported_with_what_it_carried_and_a_retryable_one_is_not(tmp_path: Path) -> None:
    async def refused(id: str, effect: Effect, state: State) -> Outcome:
        raise Refused("channel_not_found")

    fakes = Fakes()
    daemon = fakes.daemon(tmp_path, judge=refused)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    failed = next(e.data for e in daemon.log.events() if e.kind == "effect.failed")
    refused = {"question": "route", "about": "ask-1", "channel": None}
    assert failed == {"kind": "judge", "error": "Refused('channel_not_found')", "refused": refused}
    (tmp_path / "retry").mkdir()
    daemon = Fakes().daemon(tmp_path / "retry", judge=Fakes().broken)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    assert "refused" not in next(e.data for e in daemon.log.events() if e.kind == "effect.failed")


async def test_a_remote_runs_tool_call_over_the_local_socket_is_refused(tmp_path: Path) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path, **{"run.follow": fakes.react, "host.release": fakes.react})
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "build it", "role": "builder"})
    daemon.submit("task", "ask-1", {"brief": "open pr", "role": "rote"})
    await settle(daemon)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.role == "owner")
    builder_run = next(r.id for r in daemon.state.of(Run) if r.role == "builder")
    rote_run = next(r.id for r in daemon.state.of(Run) if r.role == "rote")
    socket = tmp_path / "ccu.sock"
    server = await daemon.listen(socket)

    async def call(**request: object) -> dict:
        reader, writer = await asyncio.open_unix_connection(str(socket))
        writer.write(json.dumps(request).encode() + b"\n")
        reply = json.loads(await reader.readline())
        writer.close()
        return reply

    try:
        before = daemon.state.seq
        why_builder = f"{builder_run} is a remote run and must call the daemon over the tailnet"
        why_rote = f"{rote_run} is a remote run and must call the daemon over the tailnet"
        assert await call(kind="change.reported", subject="o/r#7", data={"run": builder_run, "head": "1" * 40}) == {
            "refused": why_builder
        }
        assert await call(
            kind="say", subject="ask-1", data={"run": builder_run, "doc": {"blocks": [{"kind": "text", "text": "hi"}]}}
        ) == {"refused": why_builder}
        assert await call(kind="ruling", subject="ci", data={"run": rote_run, "words": "be fast"}) == {
            "refused": why_rote
        }
        assert daemon.state.seq == before and "o/r#7" not in daemon.state.subjects

        daemon.submit("run.ended", builder_run, {"outcome": "ok"})
        await settle(daemon)
        assert await call(kind="change.reported", subject="o/r#7", data={"run": builder_run, "head": "1" * 40}) == {
            "refused": why_builder
        }
        assert "o/r#7" not in daemon.state.subjects

        ok = await call(kind="ruling", subject="ci", data={"run": owner_run, "words": "be fast"})
        assert "seq" in ok
    finally:
        server.close()
        if daemon.timer:
            daemon.timer.cancel()


async def test_rule_breaking_tool_requests_are_refused_at_request_time_with_no_event_logged(tmp_path: Path) -> None:
    fakes = Fakes()

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] == "post":
            return "judge.answered", effect.data["about"], {"question": "post"}
        if effect.data["question"] == "advice":
            return "judge.answered", effect.data["about"], {"question": "advice", "note": None}
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "channel": "C1"}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", "C1/1.0", {"emoji": "eyes"}

    daemon = fakes.daemon(tmp_path, judge=judge, **{"change.read": noop, "change.grade": noop})
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "open PR", "role": "operator"})
    await settle(daemon)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.role == "owner")
    task_run = next(r.id for r in daemon.state.of(Run) if r.role == "operator")
    head = "1" * 40
    daemon.submit("change.reported", "o/r#7", {"run": task_run, "head": head})
    daemon.submit(
        "change.read",
        "o/r#7",
        {
            "asked": head,
            "head": head,
            "title": "fix: the flake",
            "body": "",
            "state": "open",
            "base": "main",
            "branch": "fix",
            "files": ["a.py"],
            "comments": [],
            "checks": {},
        },
    )
    daemon.submit("change.graded", "o/r#7", {"head": head, "read": head, "kind": None, "verdict": "pending"})
    await settle(daemon)
    approval = f"o/r#7@{head[:7]}"
    assert daemon.state[approval].open

    before = daemon.state.seq
    events_before = len(daemon.log.events())
    doc = {"blocks": [{"kind": "text", "text": "Truncate is on main."}]}
    words = {"title": "Mine", "blocks": [{"kind": "text", "text": "hi"}]}

    say_bad = {"kind": "say", "subject": "ask-1", "data": {"run": owner_run, "doc": doc, "withdraws": approval}}
    assert daemon.answer(say_bad) == {
        "refused": "an approval card is withdrawn by holding its change: ccu change PR --hold WHY"
    }
    assert daemon.answer(say_bad, local=False) == {
        "refused": "an approval card is withdrawn by holding its change: ccu change PR --hold WHY"
    }
    say_nowhere = {"kind": "say", "subject": "ask-1", "data": {"run": owner_run, "doc": doc, "to": "lane-a"}}
    assert daemon.answer(say_nowhere) == {"refused": NOWHERE.format("lane-a")}
    report_bad = {"kind": "change.reported", "subject": "o/r#9", "data": {"run": owner_run, "head": head}}
    assert daemon.answer(report_bad) == {"refused": "o/r#9 can only be reported by a task's run"}
    page_bad_subject = {"kind": "page", "subject": "ask-1", "data": {"run": owner_run, "page": "ask-1", **words}}
    assert daemon.answer(page_bad_subject) == {"refused": f"ask-1 {NO_PAGE}"}
    page_bad_name = {"kind": "page", "subject": "ask-1", "data": {"run": owner_run, "page": "budget", **words}}
    assert daemon.answer(page_bad_name) == {"refused": f"budget {NO_PAGE}"}
    task_on_lane = {"kind": "task", "subject": "lane-a", "data": {"run": owner_run, "brief": "fix it"}}
    assert daemon.answer(task_on_lane) == {
        "refused": "lane-a is not an ask: open one with ccu ask lane-a WORDS and queue under the id it returns"
    }
    bad_role = {"kind": "task", "subject": "ask-1", "data": {"run": owner_run, "brief": "fix it", "role": "bogus"}}
    bad_reply = daemon.answer(bad_role)
    assert "refused" in bad_reply and bad_reply["refused"].startswith("unknown role bogus: expected one of ")
    assert daemon.state.seq == before
    assert len(daemon.log.events()) == events_before
    assert daemon.state.defects == {}
    assert daemon.state[approval].open

    posted = daemon.answer({"kind": "say", "subject": "ask-1", "data": {"run": owner_run, "doc": doc}})
    assert posted == {"seq": before + 1}
    await settle(daemon)
    post = daemon.state[f"post-{before + 1}"]
    assert isinstance(post, Post) and post.ref is not None and post.returned == ()
    assert daemon.state.defects == {}
    if daemon.timer:
        daemon.timer.cancel()


async def test_lane_asked_refuses_runs_remote_and_unknown_lanes_and_show_list_lists_children(tmp_path: Path) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    req = {"kind": "lane.asked", "subject": "lane-a", "data": {"text": "Start"}}
    assert "refused" in daemon.answer({**req, "data": {"text": "Start", "run": "run-1"}}, local=True)
    assert "refused" in daemon.answer(req, local=False)
    assert "refused" in daemon.answer({**req, "subject": "lane-missing"}, local=True)
    assert daemon.answer(req, local=True) == {"seq": 2, "id": "ask-2"}
    await settle(daemon)
    assert daemon.answer({"kind": "show", "subject": "", "data": {"list": True}}) == {"lane-a": "Lane open"}
    listed = daemon.answer({"kind": "show", "subject": "lane-a", "data": {"list": True}})
    assert listed["ask-2"] == "Ask open"
    assert listed["run-2"] == "Run open"
    if daemon.timer:
        daemon.timer.cancel()


async def test_a_coordinator_opens_an_ask_in_its_own_lane_for_work_no_ask_covers(tmp_path: Path) -> None:
    daemon = Fakes().daemon(tmp_path)
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    daemon.submit("lane.configured", "lane-b", {"model": "opus"})
    daemon.submit("lane.asked", "lane-a", {"text": "Root A"})
    daemon.submit("task", "ask-4", {"brief": "work", "role": "research"})
    assert daemon.state["run-4"].role == "owner" and daemon.state["run-5"].role == "research"
    before = daemon.state.seq
    note = {"kind": "lane.asked", "subject": "lane-a", "data": {"run": "run-4", "text": "Operator: add the field"}}
    assert daemon.answer({**note, "subject": "lane-b"}) == {"refused": "lane-b is outside this run's lane"}
    worker = {**note, "data": {**note["data"], "run": "run-5"}}
    assert daemon.answer(worker) == {"refused": "only a lane's coordinator opens an ask in it"}
    assert daemon.state.seq == before
    opened = daemon.answer(note)
    assert opened == {"seq": before + 1, "id": f"ask-{before + 1}"}
    ask = daemon.state[opened["id"]]
    assert isinstance(ask, Ask) and ask.lane == "lane-a" and ask.open and ask.words == "Operator: add the field"
    queued = daemon.answer({"kind": "task", "subject": ask.id, "data": {"run": "run-4", "brief": "Build it"}})
    assert queued == {"seq": before + 2} and daemon.state[f"task-{before + 2}"].ask == ask.id
    await settle(daemon)
    assert daemon.state.defects == {}
    if daemon.timer:
        daemon.timer.cancel()


async def test_socket_accepts_requests_over_64_kib(tmp_path: Path) -> None:
    daemon = Fakes().daemon(tmp_path)
    sock = tmp_path / "ccu.sock"
    async with await daemon.listen(sock):
        reader, writer = await asyncio.open_unix_connection(str(sock))
        big = "x" * 100_000
        writer.write(json.dumps({"kind": "ruling", "subject": "big", "data": {"words": big}}).encode() + b"\n")
        await writer.drain()
        assert json.loads(await reader.readline()) == {"seq": 1}
        assert daemon.state["ruling-1"].words == big
        writer.close()
        await writer.wait_closed()


async def test_lane_configured_from_run_refuses_other_lanes(tmp_path: Path) -> None:
    fakes = Fakes()
    fakes.now = 10.0
    daemon = fakes.daemon(tmp_path)
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    daemon.submit("lane.configured", "lane-b", {"model": "opus"})
    daemon.submit("lane.asked", "lane-a", {"text": "Go"})
    other = {"kind": "lane.configured", "subject": "lane-b", "data": {"run": "run-4", "brief": "hijack"}}
    assert daemon.answer(other) == {"refused": "lane-b is outside this run's lane"}
    own = {"kind": "lane.configured", "subject": "lane-a", "data": {"run": "run-4", "brief": "mine", "fresh": True}}
    assert daemon.answer(own) == {"seq": 5}
    assert daemon.state["lane-a"].brief == "mine" and daemon.state["lane-a"].curated == 10.0
    await settle(daemon)
    if daemon.timer:
        daemon.timer.cancel()


async def test_spawn_and_task_ownership_refusals(tmp_path: Path) -> None:
    daemon = Fakes().daemon(tmp_path)
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    daemon.submit("lane.configured", "lane-b", {"model": "opus"})
    daemon.submit("lane.asked", "lane-a", {"text": "Root A"})
    daemon.submit("lane.asked", "lane-b", {"text": "Root B"})
    bad_parent = {
        "kind": "lane.asked",
        "subject": "child-x",
        "data": {"run": "run-4", "text": "sub", "parent": "ask-5"},
    }
    assert daemon.answer(bad_parent) == {"refused": "ask-5 is not a live ask in this run's lane"}
    hijack_root = {
        "kind": "lane.asked",
        "subject": "lane-b",
        "data": {"run": "run-4", "text": "sub", "parent": "ask-4"},
    }
    assert daemon.answer(hijack_root) == {"refused": "lane-b is not a child of this run's lane"}
    spawn = {"kind": "lane.asked", "subject": "child-a", "data": {"run": "run-4", "text": "sub", "parent": "ask-4"}}
    assert daemon.answer(spawn) == {"seq": 6, "id": "ask-6"}
    hijack_child = {
        "kind": "lane.asked",
        "subject": "child-a",
        "data": {"run": "run-5", "text": "sub", "parent": "ask-5"},
    }
    assert daemon.answer(hijack_child) == {"refused": "child-a is not a child of this run's lane"}
    reuse = {"kind": "lane.asked", "subject": "child-a", "data": {"run": "run-4", "text": "more", "parent": "ask-4"}}
    assert daemon.answer(reuse) == {"seq": 7, "id": "ask-7"}
    other_task = {"kind": "task", "subject": "ask-5", "data": {"run": "run-4", "brief": "steal"}}
    assert daemon.answer(other_task) == {"refused": "ask-5 is outside this run's lane"}
    root_ask_parent = {"kind": "task", "subject": "ask-4", "data": {"run": "run-4", "brief": "up?", "role": "parent"}}
    assert daemon.answer(root_ask_parent) == {"refused": "only a child lane may message its parent"}
    no_run_parent = {"kind": "task", "subject": "ask-6", "data": {"brief": "up?", "role": "parent"}}
    assert daemon.answer(no_run_parent) == {"refused": "only a child lane may message its parent"}
    child_ask_parent = {"kind": "task", "subject": "ask-6", "data": {"run": "run-6", "brief": "up?", "role": "parent"}}
    assert daemon.answer(child_ask_parent) == {"seq": 8}
    daemon.submit("task", "ask-6", {"brief": "work", "role": "research"})
    unrelated_reply = {"kind": "task.answered", "subject": "task-8", "data": {"run": "run-5", "text": "nope"}}
    assert daemon.answer(unrelated_reply) == {"refused": "task-8 is outside this run's lane"}
    parent_stop_worker = {"kind": "task.stopped", "subject": "task-9", "data": {"run": "run-4", "why": "nope"}}
    assert daemon.answer(parent_stop_worker) == {"refused": "task-9 is outside this run's lane"}
    parent_stop_question = {"kind": "task.stopped", "subject": "task-8", "data": {"run": "run-4", "why": "yes"}}
    assert daemon.answer(parent_stop_question) == {"refused": "task-8 is outside this run's lane"}
    parent_reply = {"kind": "task.answered", "subject": "task-8", "data": {"run": "run-4", "text": "yes"}}
    assert daemon.answer(parent_reply) == {"seq": 10}
    assert daemon.state["task-8"].outcome == "answered" and daemon.state["task-8"].why == "yes"
    fyi_data = {"run": "run-6", "brief": "done", "role": "parent", "needs": {"fyi": True, "ref": "task-9"}}
    assert daemon.answer({"kind": "task", "subject": "task-9", "data": fyi_data}) == {"seq": 11}
    assert daemon.state["task-11"].ask == "ask-6" and daemon.state["task-11"].outcome == "forwarded"
    bad_fyi = {"kind": "task", "subject": "ask-5", "data": {**fyi_data, "needs": {"fyi": True, "ref": "ask-5"}}}
    assert daemon.answer(bad_fyi) == {"refused": "ask-5 is outside this run's lane"}
    await settle(daemon)
    if daemon.timer:
        daemon.timer.cancel()


async def test_his_words_and_a_side_runs_note_reach_the_live_runs_inbox_once(tmp_path: Path) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    daemon.submit("owner.said", "C1/2.0", {"text": "use the consensus design"})
    await settle(daemon)
    side = next(a.front for a in daemon.state.of(Ask) if a.source == "C1/2.0")
    inbox = {"kind": "inbox", "subject": daemon.state["lane-a"].run, "data": {}}

    assert "seq" in daemon.answer({"kind": "tell", "subject": side, "data": {"text": "he overruled the card"}})
    said = {"kind": "owner.said", "text": "use the consensus design"}
    told = {"kind": "tell", "text": "he overruled the card"}
    assert daemon.answer(inbox) == {"items": [said, told]}
    assert daemon.answer(inbox) == {"items": []}
    assert "refused" in daemon.answer({"kind": "tell", "subject": "lane-a", "data": {"text": "x"}})

    daemon.submit("say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Update."}]}})
    post_id = f"post-{daemon.state.seq}"
    daemon.submit("judge.answered", post_id, {"question": "advice", "note": "Contradicts CN057."})
    assert daemon.state.seq in daemon.state["lane-a"].held
    assert daemon.answer(inbox) == {"items": []}
    await settle(daemon)
    if daemon.timer:
        daemon.timer.cancel()


async def test_cci_records_and_closed_changes_format_cleanly_in_the_live_inbox(tmp_path: Path) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path, **{"change.read": fakes.react, "change.grade": fakes.react})
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    inbox = {"kind": "inbox", "subject": daemon.state["lane-a"].run, "data": {}}

    daemon.submit(
        "cci.record",
        "cci:ccu",
        {"kind": "claim", "lane": "operator", "text": "claiming recreate", "seq": 1, "to": ["lane-a"]},
    )
    daemon.submit(
        "cci.record",
        "cci:ccu",
        {"kind": "report", "lane": "operator", "text": "switch to DAG", "seq": 2, "to": ["lane-a@ccu"]},
    )
    daemon.submit(
        "cci.record",
        "cci:ccu",
        {"kind": "ask", "lane": "operator", "text": "status of #195?", "seq": 3, "to": ["lane-a@ccu"]},
    )
    daemon.submit(
        "cci.record",
        "cci:ccu",
        {"kind": "note", "text": "operator: spoofed without lane", "seq": 4, "to": ["lane-a"]},
    )
    daemon.submit("task", "ask-1", {"brief": "build", "role": "builder"})
    builder = next(r.id for r in daemon.state.live(Run) if r.role == "builder")
    daemon.submit("change.reported", "yasyf/cc-unichat#195", {"run": builder, "head": "1" * 40})
    daemon.submit(
        "change.read",
        "yasyf/cc-unichat#195",
        {
            "asked": "1" * 40,
            "head": "1" * 40,
            "state": "merged",
            "title": "fix",
            "body": "",
            "base": "main",
            "branch": "fix",
            "files": [],
            "comments": [],
            "checks": {},
        },
    )
    daemon.submit("change.reported", "yasyf/cc-unichat#196", {"run": builder, "head": "2" * 40})
    daemon.submit("change.read", "yasyf/cc-unichat#196", {"asked": "2" * 40, "head": "2" * 40, "gone": True})
    daemon.submit("change.reported", "yasyf/cc-unichat#197", {"run": builder, "head": "3" * 40})
    daemon.submit(
        "github",
        "yasyf/cc-unichat",
        {
            "guid": "g1",
            "event": "pull_request",
            "action": "closed",
            "state": "merged",
            "numbers": [197],
            "head": "3" * 40,
            "title": "fix 2",
            "body": "",
            "base": "main",
            "branch": "fix2",
        },
    )
    assert daemon.answer(inbox) == {
        "items": [
            {"kind": "cci.record", "text": "operator (claim): claiming recreate"},
            {"kind": "cci.record", "text": "operator (report): switch to DAG"},
            {"kind": "cci.record", "text": "operator (ask): status of #195?"},
            {"kind": "cci.record", "text": "unknown (note): operator: spoofed without lane"},
            {"kind": "change", "text": "yasyf/cc-unichat#195 merged"},
            {"kind": "change", "text": "yasyf/cc-unichat#196 closed"},
            {"kind": "change", "text": "yasyf/cc-unichat#197 merged"},
        ]
    }
    assert daemon.answer(inbox) == {"items": []}
    await settle(daemon)
    if daemon.timer:
        daemon.timer.cancel()


async def test_a_tool_call_its_handler_cannot_apply_is_refused_with_no_event_or_defect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "open PR", "role": "operator"})
    await settle(daemon)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.role == "owner")
    task_run = next(r.id for r in daemon.state.of(Run) if r.role == "operator")
    before, defects = daemon.state.seq, dict(daemon.state.defects)

    non_task = {"kind": "change.reported", "subject": "o/r#7", "data": {"run": owner_run, "ready": True}}
    assert daemon.answer(non_task) == {"refused": "o/r#7 can only be reported by a task's run"}
    headless = {"kind": "change.reported", "subject": "o/r#7", "data": {"run": task_run, "ready": True}}
    assert daemon.answer(headless) == {
        "refused": "o/r#7 is not known yet: its first report names its commit, ccu change o/r#7 --head SHA"
    }
    assert daemon.state.seq == before and dict(daemon.state.defects) == defects

    def broken(state: State, event: object) -> object:
        raise KeyError("ask-9")

    monkeypatch.setitem(reduce.HANDLERS, "problem", broken)
    problem = {"kind": "problem", "subject": "ask-1", "data": {"run": task_run, "words": "x"}}
    assert daemon.answer(problem) == {"refused": "problem ask-1 cannot be applied: KeyError: 'ask-9'"}
    assert daemon.state.seq == before + 1 and len(daemon.log.events()) == before + 1
    assert [(e.kind, e.data) for e in daemon.log.events()[before:]] == [
        (
            "tool.refused",
            {
                "signature": "problem:KeyError",
                "kind": "problem",
                "data": {"run": task_run, "words": "x"},
                "error": "KeyError: 'ask-9'",
            },
        )
    ]
    assert dict(daemon.state.defects) == {**defects, "problem:KeyError": 1}
    if daemon.timer:
        daemon.timer.cancel()


@pytest.mark.parametrize(
    ("about", "named"),
    [
        pytest.param("https://acme.slack.com/archives/C1/p1000000002000002", "ask-1", id="his-message-link"),
        pytest.param(THREAD_LINK, "ask-1", id="his-message-link-in-its-thread"),
        pytest.param("message:C1/1000000002.000002", "ask-1", id="his-message-frame"),
        pytest.param("ask-70", "ask-70.defect-3.0", id="the-one-id-it-begins"),
    ],
)
async def test_a_tool_names_its_subject_in_any_form_its_run_holds(tmp_path: Path, about: str, named: str) -> None:
    daemon = Fakes().daemon(tmp_path)
    daemon.submit("owner.said", THREAD_LINK, {"text": "why the wait", "user": "U1", "channel": "C1"})
    await settle(daemon)
    daemon.state = daemon.state.put(replace(daemon.state["ask-1"], id="ask-70.defect-3.0", source="ask-70.defect-3.0"))
    run, defects = next(r.id for r in daemon.state.of(Run) if r.role == "owner"), dict(daemon.state.defects)
    said = daemon.answer({"kind": "say", "subject": about, "data": {"run": run, "doc": REPLY}})
    assert said == {"seq": daemon.state.seq} and daemon.log.events()[-1].subject == named
    assert daemon.state[f"post-{daemon.state.seq}"].about == named and dict(daemon.state.defects) == defects


async def test_a_tool_naming_nothing_is_refused_in_words_with_no_event_or_defect(tmp_path: Path) -> None:
    daemon = Fakes().daemon(tmp_path)
    daemon.submit("owner.said", THREAD_LINK, {"text": "why the wait", "user": "U1", "channel": "C1"})
    await settle(daemon)
    run, before, defects = (
        next(r.id for r in daemon.state.of(Run) if r.role == "owner"),
        daemon.state.seq,
        dict(daemon.state.defects),
    )
    calls = (("say", {"doc": REPLY}), ("page", {"title": "x", "blocks": []}), ("tell", {"text": "x"}))
    for kind, data in calls:
        assert daemon.answer({"kind": kind, "subject": "ask-9", "data": {"run": run, **data}}) == {
            "refused": "ask-9 names nothing ccu holds: name an ask, decision, post, task or lane by its id, as ccu show"
            " lists them"
        }
    assert daemon.state.seq == before and dict(daemon.state.defects) == defects


async def test_a_frame_redelivered_into_the_inbox_during_replay_is_dropped_by_the_replayed_heard_marker(
    tmp_path: Path,
) -> None:
    link, now, base = "https://acme.slack.com/archives/C1/p1000000", time.time(), {"user": "U1", "channel": "C1"}
    store = DriveLog(tmp_path / "log.db")
    slice_ = store.of("drive-a")
    state, _ = slice_.append(State(), now, "owner.said", link, base | {"frame": "m-1", "text": "v0"})
    state, _ = slice_.append(state, now, "owner.edited", link, base | {"frame": "e-1", "text": "v1"})
    state, _ = slice_.append(state, now, "owner.edited", link, base | {"frame": "e-2", "text": "v2"})
    store.db.execute("delete from outbox")
    slice_.enqueue("owner.edited", link, base | {"frame": "e-1", "text": "v1"})
    store.db.close()

    reopened = DriveLog(tmp_path / "log.db")
    drives = Drives(reopened, {}, now=lambda: now + 1.0)
    daemon = drives.daemons["drive-a"]
    daemon.ready = False
    assert daemon.answer({"kind": "show", "subject": ""}) == {"refused": STARTING}
    daemon.ready = True
    seen = daemon.state.seq
    drives.resume()

    assert daemon.log.queued() == [] and daemon.log.pending() == []
    assert [e.data["frame"] for e in daemon.log.events(after=seen)] == ["e-1"]
    assert [a.words for a in daemon.state.of(Ask) if a.source == link] == ["v2"]
    if daemon.timer:
        daemon.timer.cancel()
    reopened.db.close()


async def test_execute_reclassifies_lost_on_stopped_task_and_drops_second_run_ended(tmp_path: Path) -> None:
    fakes = Fakes()
    follow_ready, release_follow, release_stop = asyncio.Event(), asyncio.Event(), asyncio.Event()
    started_worker: list[str] = []

    async def start_run(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "ready"}
        started_worker.append(effect.data["run"])
        return "run.started", effect.data["run"], {"host": "local", "stream": "/s/1.jsonl", "pid": 42}

    async def follow_run(id: str, effect: Effect, state: State) -> Outcome:
        follow_ready.set()
        await release_follow.wait()
        return (
            "run.ended",
            effect.data["run"],
            {
                "outcome": "lost",
                "result": "lost: exited",
                "tokens": {"opus/input": 1200, "opus/output": 300},
                "dollars": 0.042,
            },
        )

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        await release_stop.wait()
        return (
            "run.ended",
            effect.data["run"],
            {
                "outcome": "stopped",
                "result": "stopped: superseded",
                "tokens": {"opus/input": 1, "opus/output": 1},
                "dollars": 0.001,
            },
        )

    daemon = fakes.daemon(tmp_path, **{"run.start": start_run, "run.follow": follow_run, "run.stop": stop_run})
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "work", "role": "operator"})
    await follow_ready.wait()
    [run_id] = started_worker
    task_id = daemon.state[run_id].about
    follow_id = next(i for i, e in daemon.log.pending() if e.kind == "run.follow" and e.data["run"] == run_id)
    follow_task = next(t for t in daemon.running if t.get_name() == follow_id)

    daemon.submit("task.stopped", task_id, {"why": "superseded"})
    release_follow.set()
    await follow_task

    [first] = [e for e in daemon.log.events() if e.kind == "run.ended" and e.subject == run_id]
    assert first.data["outcome"] == "stopped"
    assert first.data["result"] == "stopped: superseded"
    assert first.data["tokens"] == {"opus/input": 1200, "opus/output": 300}
    assert first.data["dollars"] == pytest.approx(0.042)

    release_stop.set()
    await settle(daemon)
    if daemon.timer:
        daemon.timer.cancel()

    assert len([e for e in daemon.log.events() if e.kind == "run.ended" and e.subject == run_id]) == 1
    assert daemon.state[run_id].tokens == {"opus/input": 1200, "opus/output": 300}
    assert daemon.state[run_id].dollars == pytest.approx(0.042)
    assert daemon.log.pending() == []
    daemon.log.db.close()


async def test_execute_records_late_usage_once_for_closed_run_without_duplicating_run_ended(tmp_path: Path) -> None:
    fakes = Fakes()
    replies = iter(
        [
            {"outcome": "lost", "result": "lost: empty", "dollars": 0.0, "tokens": {"opus/input": 0}},
            {"outcome": "stopped", "result": "stopped: late", "dollars": 0.45, "tokens": {"opus/input": 500}},
            {"outcome": "stopped", "result": "stopped: retry", "dollars": 0.99, "tokens": {"opus/input": 999}},
        ]
    )

    async def start_run(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "ready"}
        return None

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        return "run.ended", effect.data["run"], next(replies)

    daemon = fakes.daemon(tmp_path, **{"run.start": start_run, "run.stop": stop_run})
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "work", "role": "operator"})
    await settle(daemon)
    run_id = next(r.id for r in daemon.state.of(Run) if r.role == "operator")
    deadline = daemon.state[run_id].wait.deadline
    assert deadline is not None
    daemon.submit("deadline.fired", run_id, {"deadline": deadline})
    await settle(daemon)
    assert (
        not daemon.state[run_id].open and daemon.state[run_id].outcome == "lost" and daemon.state[run_id].dollars == 0.0
    )

    await daemon.execute("late.0", Effect("run.stop", {"run": run_id}))
    assert [e.kind for e in daemon.log.events() if e.subject == run_id] == ["deadline.fired"]
    assert daemon.state[run_id].dollars == 0.0 and daemon.state[run_id].tokens == {}

    await daemon.execute("late.1", Effect("run.stop", {"run": run_id}))
    assert [e.kind for e in daemon.log.events() if e.subject == run_id] == ["deadline.fired", "run.usage"]
    assert not daemon.state[run_id].open and daemon.state[run_id].outcome == "lost"
    assert daemon.state[run_id].dollars == pytest.approx(0.45) and daemon.state[run_id].tokens == {"opus/input": 500}

    await daemon.execute("late.2", Effect("run.stop", {"run": run_id}))
    assert [e.kind for e in daemon.log.events() if e.subject == run_id] == ["deadline.fired", "run.usage"]
    assert daemon.state[run_id].dollars == pytest.approx(0.45) and daemon.state[run_id].tokens == {"opus/input": 500}
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()


async def test_execute_settles_lost_heartbeat_run_once_and_preserves_scoped_flag(tmp_path: Path) -> None:
    fakes = Fakes()
    stop_started, allow_stop = asyncio.Event(), asyncio.Event()
    replies = iter(
        [
            {
                "outcome": "stopped",
                "result": "stopped: late",
                "dollars": 3.0,
                "tokens": {"opus/input": 300},
                "scoped": True,
            },
            {
                "outcome": "stopped",
                "result": "stopped: repeat",
                "dollars": 9.0,
                "tokens": {"opus/input": 900},
                "scoped": True,
            },
        ]
    )

    async def start_run(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "ready"}
        return "run.started", effect.data["run"], {"host": "local", "stream": "/s/op.jsonl", "pid": 42}

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        stop_started.set()
        await allow_stop.wait()
        return "run.ended", effect.data["run"], next(replies)

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return None

    daemon = fakes.daemon(
        tmp_path, **{"run.start": start_run, "run.stop": stop_run, "run.follow": noop, "run.check": noop}
    )
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    daemon.submit("task", "ask-1", {"brief": "work", "role": "operator"})
    await settle(daemon)
    run_id = next(r.id for r in daemon.state.of(Run) if r.role == "operator")

    daemon.submit("run.alive", run_id, {"offset": 10, "dollars": 1.0, "tokens": {"opus/input": 100}})
    while daemon.state[run_id].open:
        dl = daemon.state[run_id].wait.deadline
        assert dl is not None
        daemon.submit("deadline.fired", run_id, {"deadline": dl})
    await stop_started.wait()
    assert not daemon.state[run_id].open and daemon.state[run_id].outcome == "lost"
    assert daemon.state[run_id].dollars == pytest.approx(1.0)
    finished_at = daemon.state[run_id].finished

    allow_stop.set()
    await settle(daemon)
    got = daemon.state[run_id]
    assert not got.open and got.outcome == "lost" and got.finished == finished_at
    assert got.dollars == pytest.approx(3.0) and got.tokens == {"opus/input": 300}
    usage_evs = [e for e in daemon.log.events() if e.subject == run_id and e.kind == "run.usage"]
    assert len(usage_evs) == 1 and usage_evs[0].data["scoped"] is True

    await daemon.execute("late.hb.2", Effect("run.stop", {"run": run_id}))
    assert len([e for e in daemon.log.events() if e.subject == run_id and e.kind == "run.usage"]) == 1
    assert daemon.state[run_id].dollars == pytest.approx(3.0) and daemon.state[run_id].tokens == {"opus/input": 300}
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()


async def test_say_and_decide_refuse_invalid_visuals_without_appending_an_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.about == "lane-a")

    async def fail(kind: str, source: str, folder: Path) -> Path:
        if kind == "chart":
            raise picture.PictureError("Invalid specification: mark missing")
        if kind == "dot":
            raise picture.PictureError("the dot graph drew nothing: add at least one node or edge")
        return folder / "ok.png"

    monkeypatch.setattr(picture, "draw", fail)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    socket = tmp_path / "ccu.sock"

    async def call(**request: object) -> dict[str, Any]:
        reader, writer = await asyncio.open_unix_connection(str(socket))
        writer.write(json.dumps(request).encode() + b"\n")
        await writer.drain()
        reply = json.loads(await reader.readline())
        writer.close()
        await writer.wait_closed()
        return reply

    before = daemon.state.seq
    events_before = len(daemon.log.events())
    bad_say = {
        "title": "Latency",
        "blocks": [
            {"kind": "text", "text": "P99 rose."},
            {"kind": "visual", "visual": "chart", "source": "{}", "caption": "Latency"},
        ],
    }
    bad_decide = {
        "title": "Ship it?",
        "blocks": [
            {"kind": "visual", "visual": "dot", "source": "digraph {}", "caption": ""},
            {
                "kind": "options",
                "options": [{"label": "Ship", "cost": "now"}, {"label": "Wait", "cost": "tomorrow"}],
                "recommended": "Ship",
                "reason": "checks are green",
            },
        ],
    }
    bad_thread = {
        "title": "Status",
        "blocks": [{"kind": "text", "text": "Green."}],
        "thread": {"blocks": [{"kind": "visual", "visual": "chart", "source": "{}", "caption": "Breakdown"}]},
    }

    try:
        async with await daemon.listen(socket):
            reply = await call(kind="say", subject="ask-1", data={"run": owner_run, "doc": bad_say})
            assert reply == {"refused": "blocks[1] (chart, 'Latency'): Invalid specification: mark missing"}

            args = ["say", "ask-1", json.dumps(bad_say)]
            said = await asyncio.to_thread(CliRunner().invoke, cli.main, args, env={"CCU_RUN": owner_run})
            assert said.exit_code == 1
            assert "blocks[1] (chart, 'Latency'): Invalid specification: mark missing" in said.output

            req = {"run": owner_run, "doc": bad_decide, "opens": True}
            decided = await call(kind="decide", subject="ask-1", data=req)
            assert decided == {"refused": "blocks[0] (dot): the dot graph drew nothing: add at least one node or edge"}

            threaded = await call(kind="say", subject="ask-1", data={"run": owner_run, "doc": bad_thread})
            assert threaded == {"refused": "thread.blocks[0] (chart, 'Breakdown'): Invalid specification: mark missing"}

        assert daemon.state.seq == before
        assert len(daemon.log.events()) == events_before
        assert daemon.state.defects == {}
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_say_with_a_valid_visual_is_accepted_and_drawn_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.about == "lane-a")

    drawn: list[tuple[str, str, Path]] = []

    async def ok(kind: str, source: str, folder: Path) -> Path:
        drawn.append((kind, source, folder))
        return folder / "ok.png"

    monkeypatch.setattr(picture, "draw", ok)
    socket = tmp_path / "ccu.sock"
    doc = {
        "title": "Flow",
        "blocks": [{"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B", "caption": "Flow"}],
    }
    before = daemon.state.seq

    try:
        async with await daemon.listen(socket):
            reader, writer = await asyncio.open_unix_connection(str(socket))
            req = {"kind": "say", "subject": "ask-1", "data": {"run": owner_run, "doc": doc}}
            writer.write(json.dumps(req).encode() + b"\n")
            await writer.drain()
            reply = json.loads(await reader.readline())
            writer.close()
            await writer.wait_closed()
        await settle(daemon)
        assert reply == {"seq": before + 1}
        assert drawn == [("mermaid", "flowchart LR\n  A --> B", picture.PICTURES)]
        post = daemon.state[f"post-{before + 1}"]
        assert isinstance(post, Post) and post.doc == doc and post.ref is not None
        assert daemon.state.defects == {}
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_say_populates_picture_cache_so_publish_draws_only_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    modules = tmp_path / "node_modules"
    (modules / "cc-ui").mkdir(parents=True)
    (modules / "cc-ui/package.json").write_text("{}")
    pics = tmp_path / "pictures"
    monkeypatch.setattr(picture, "MODULES", modules)
    monkeypatch.setattr(picture, "PICTURES", pics)

    captured: list[str] = []

    async def fake_capture(url: str, profile: Path, **kw: Any) -> tuple[str, bytes]:
        captured.append(url)
        dom = '<html data-drawn="120x60"></html>'
        if clip := kw.get("clip"):
            clip(dom)
        return dom, b"png"

    monkeypatch.setattr(picture, "capture", fake_capture)

    sent_blocks: list[list[dict[str, Any]]] = []

    async def fake_slack(*args: str) -> dict[str, Any]:
        sent_blocks.append(json.loads(args[args.index("--blocks") + 1]))
        return {"permalink": "https://acme.slack.com/archives/C1/p1700000000000001"}

    async def publish(id: str, effect: Effect, state: State) -> Outcome:
        return await Slack(fake_slack, picture.PICTURES).publish(state[effect.data["post"]], state)

    fakes = Fakes()
    daemon = fakes.daemon(tmp_path, publish=publish)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.about == "lane-a")

    socket = tmp_path / "ccu.sock"
    doc = {
        "title": "Flow",
        "blocks": [{"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B", "caption": "Flow"}],
    }
    before = daemon.state.seq

    try:
        async with await daemon.listen(socket):
            reader, writer = await asyncio.open_unix_connection(str(socket))
            req = {"kind": "say", "subject": "ask-1", "data": {"run": owner_run, "doc": doc}}
            writer.write(json.dumps(req).encode() + b"\n")
            await writer.drain()
            reply = json.loads(await reader.readline())
            writer.close()
            await writer.wait_closed()
        await settle(daemon)
        assert reply == {"seq": before + 1}
        assert len(captured) == 1
        assert len(sent_blocks) == 1
        images = [b for b in sent_blocks[0] if b["type"] == "image"]
        assert len(images) == 1 and Path(images[0]["image_url"]).is_file()
        assert Path(images[0]["image_url"]).parent == pics
        assert daemon.state.defects == {}
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_a_failed_title_keeps_its_outbox_row_and_retries_on_restart(tmp_path: Path) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path, title=fakes.broken)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    if daemon.timer:
        daemon.timer.cancel()

    failed = [(e.subject, e.data) for e in daemon.log.events() if e.kind == "effect.failed"]
    assert failed == [("1.2", {"kind": "title", "error": "RuntimeError('no route to host')"})]
    assert daemon.log.pending() == [("1.2", Effect("title", {"about": "ask-1", "text": "ship it"}))]
    assert daemon.state.defects == {"effect.failed:title": 1}
    assert daemon.state["ask-1"].title is None
    daemon.log.db.close()

    restarted_fakes = Fakes()

    async def titled(id: str, effect: Effect, state: State) -> Outcome:
        restarted_fakes.calls.append((id, effect.kind))
        return "titled", effect.data["about"], {"title": "Ship release"}

    restarted = restarted_fakes.daemon(tmp_path, title=titled)
    restarted.started()
    assert restarted.log.pending() == [("1.2", Effect("title", {"about": "ask-1", "text": "ship it"}))]
    restarted.resume()
    await settle(restarted)
    if restarted.timer:
        restarted.timer.cancel()

    [started] = [e for e in restarted.log.events() if e.kind == "daemon.started"]
    assert started.data["titling"] == ["ask-1"]
    assert restarted_fakes.calls == [("1.2", "title")]
    titled_events = [(e.subject, e.data) for e in restarted.log.events() if e.kind == "titled"]
    assert titled_events == [("ask-1", {"title": "Ship release"})]
    assert restarted.state["ask-1"].title == "Ship release"
    assert restarted.log.pending() == []
    restarted.log.db.close()


async def test_transient_title_failure_recovers_live_without_restart_or_delaying_other_messages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import httpx

    from cc_unichat import config, judge, pages

    wait_entered, release_wait = asyncio.Event(), asyncio.Event()
    attempts: dict[str, int] = {}

    def handle(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)["messages"][-1]["content"]
        key = "first" if "Fix parser crash" in body else "second"
        attempts[key] = attempts.get(key, 0) + 1
        if key == "first" and attempts[key] == 1:
            raise httpx.ConnectError("transient network drop")
        text = "Fix flaky parser crash" if key == "first" else "Trim slow query"
        return httpx.Response(200, json={"choices": [{"message": {"content": text}}]})

    async def secret(name: str, *, fresh: bool = False) -> str:
        return "csk-live"

    async def gated_wait(seconds: float) -> None:
        wait_entered.set()
        await release_wait.wait()

    real = judge.OpenAiEndpointBackend
    mocked = httpx.MockTransport(handle)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked, **kw))
    monkeypatch.setattr(config, "secret", secret)
    monkeypatch.setattr(judge, "title_wait", gated_wait)

    fakes = Fakes()
    daemon = fakes.daemon(tmp_path, title=judge.title)
    daemon.submit("owner.said", "C1/1.0", {"text": "Fix parser crash on empty input"})
    await wait_entered.wait()

    # Fallback heading works cleanly while the title retry is in flight.
    assert daemon.state["ask-1"].title is None
    assert pages.ask_heading(daemon.state, daemon.state["ask-1"]) == "Fix parser crash on empty input"

    # Unrelated message completes routing and starts work without waiting for ask-1's title retry.
    daemon.submit("owner.said", "C1/2.0", {"text": "Trim slow query on checkout"})
    ask2 = f"ask-{daemon.state.seq}"
    non_first_title = [t for t in daemon.running if t.get_name() != "1.2"]
    while non_first_title:
        await asyncio.gather(*non_first_title)
        non_first_title = [t for t in daemon.running if not t.done() and t.get_name() != "1.2"]
    assert daemon.state[ask2].lane == "lane-a"
    assert daemon.state[ask2].title == "Trim slow query"
    assert any(t.get_name() == "1.2" and not t.done() for t in daemon.running)

    # Once the outage clears, ask-1 recovers live without restarting the daemon or tallying a defect.
    release_wait.set()
    await settle(daemon)
    if daemon.timer:
        daemon.timer.cancel()

    assert attempts == {"first": 2, "second": 1}
    assert daemon.state["ask-1"].title == "Fix flaky parser crash"
    assert daemon.log.pending() == []
    assert daemon.state.defects == {}
    assert [e for e in daemon.log.events() if e.kind == "effect.failed"] == []
    daemon.log.db.close()


async def test_exhausted_title_retries_keep_outbox_for_restart_and_permanent_errors_fail_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import httpx

    from cc_unichat import config, judge

    waited: list[float] = []
    mode = {"kind": "429"}
    calls = 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if mode["kind"] == "429":
            return httpx.Response(429, json={"message": "Requests per minute limit exceeded"})
        if mode["kind"] == "400":
            return httpx.Response(400, json={"error": {"message": "bad model"}})
        return httpx.Response(200, json={"choices": [{"message": {"content": "Ship clean heading"}}]})

    async def secret(name: str, *, fresh: bool = False) -> str:
        return "csk-live"

    async def fast_wait(seconds: float) -> None:
        waited.append(seconds)

    real = judge.OpenAiEndpointBackend
    mocked = httpx.MockTransport(handle)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked, **kw))
    monkeypatch.setattr(config, "secret", secret)
    monkeypatch.setattr(judge, "title_wait", fast_wait)

    # 1. Exhausted transient 429s tally effect.failed:title, keep outbox row, and replay cleanly on restart.
    outage_dir = tmp_path / "outage"
    outage_dir.mkdir()
    daemon = Fakes().daemon(outage_dir, title=judge.title)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    if daemon.timer:
        daemon.timer.cancel()

    assert calls == 1 + len(judge.TITLE_BACKOFF)
    assert waited == list(judge.TITLE_BACKOFF)
    assert daemon.state.defects == {"effect.failed:title": 1}
    assert daemon.log.pending() == [("1.2", Effect("title", {"about": "ask-1", "text": "ship it"}))]
    daemon.log.db.close()

    mode["kind"] = "ok"
    judge.TITLE_GATE.clear()
    restarted = Fakes().daemon(outage_dir, title=judge.title)
    restarted.started()
    restarted.resume()
    await settle(restarted)
    if restarted.timer:
        restarted.timer.cancel()
    assert restarted.state["ask-1"].title == "Ship clean heading"
    assert restarted.log.pending() == []
    restarted.log.db.close()

    # 2. Permanent 400 fails on the first attempt with zero retries and normal defect visibility.
    calls, waited[:] = 0, []
    mode["kind"] = "400"
    judge.TITLE_GATE.clear()
    perm_dir = tmp_path / "perm"
    perm_dir.mkdir()
    perm = Fakes().daemon(perm_dir, title=judge.title)
    perm.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(perm)
    if perm.timer:
        perm.timer.cancel()

    assert calls == 1 and waited == []
    assert perm.state.defects == {"effect.failed:title": 1}
    failed = [e.data for e in perm.log.events() if e.kind == "effect.failed"]
    assert len(failed) == 1 and failed[0]["kind"] == "title" and "HTTP 400:" in failed[0]["error"]
    perm.log.db.close()


async def test_pending_canvas_outbox_and_inbox_drain_cleanly_without_writes_or_defects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import slack

    spawned_calls: list[tuple[str, ...]] = []

    async def fail_spawned(*argv: str, **kw: object) -> tuple[int, str]:
        spawned_calls.append(argv)
        raise AssertionError(f"unexpected cc-slack call: {argv}")

    monkeypatch.setattr(slack.changes, "spawned", fail_spawned)

    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        await settle(daemon)
        daemon.submit("say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Ready."}]}})
        await settle(daemon)
        post = next(p for p in daemon.state.of(Post) if p.about == "ask-1")
        assert post.ref is not None and not daemon.log.pending()

        # Simulate pre-upgrade pending canvas outbox effects and a queued canvas.drawn inbox event.
        daemon.log.db.execute(
            "insert into outbox values(?,?,?)", ("99.0", "canvas", json.dumps({"lane": "lane-a", "at": 10.0}))
        )
        daemon.log.db.execute("insert into outbox values(?,?,?)", ("99.1", "publish", json.dumps({"post": post.id})))
        daemon.log.enqueue("canvas.drawn", "lane-a", {"digest": "stale-d1"})

        daemon.started()
        daemon.resume()
        await settle(daemon)

        assert daemon.log.pending() == []
        assert daemon.log.queued() == []
        assert spawned_calls == []
        assert daemon.state.defects == {}
        assert [e for e in daemon.log.events() if e.kind == "effect.failed"] == []

        # Direct execute on a stray canvas effect also drops without failing or writing.
        daemon.log.db.execute(
            "insert into outbox values(?,?,?)", ("100.0", "canvas", json.dumps({"lane": "lane-a", "at": 20.0}))
        )
        await daemon.execute("100.0", Effect("canvas", {"lane": "lane-a", "at": 20.0}))
        assert daemon.log.pending() == [] and spawned_calls == [] and daemon.state.defects == {}
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_a_non_refusal_publish_failure_in_daemon_wakes_only_the_originating_lane_and_retries_cleanly(
    tmp_path: Path,
) -> None:
    from cc_unichat.slack import SlackError

    fakes = Fakes()
    failing = {"on": True}
    sent: list[str] = []

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] != "route":
            return "judge.answered", effect.data["about"], {"question": effect.data["question"], "note": None}
        lane = "lane-b" if effect.data.get("channel") == "C2" else "lane-a"
        return (
            "judge.answered",
            effect.data["about"],
            {"question": "route", "lane": lane, "channel": effect.data.get("channel")},
        )

    async def publish(id: str, effect: Effect, state: State) -> Outcome:
        pid = effect.data["post"]
        sent.append(pid)
        if failing["on"] and state[pid].about == "ask-1":
            raise SlackError("rate_limited")
        return "post.published", pid, {"ref": f"https://acme.slack.com/archives/C1/p{len(sent)}", "drawn": "ok"}

    daemon = fakes.daemon(tmp_path, judge=judge, publish=publish)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        await settle(daemon)
        daemon.submit("owner.said", "C2/1.0", {"text": "other", "channel": "C2"})
        await settle(daemon)
        ask_b = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-b")
        run_b = daemon.state["lane-b"].run
        daemon.submit("say", ask_b, {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True})
        await settle(daemon)
        daemon.submit("run.ended", run_b, {"outcome": "ok"})
        await settle(daemon)
        assert daemon.state["lane-b"].run is None

        run_a = daemon.state["lane-a"].run
        daemon.submit("say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Progress."}]}})
        post_id = next(p.id for p in daemon.state.of(Post) if p.about == "ask-1")
        daemon.submit("run.ended", run_a, {"outcome": "ok"})
        await settle(daemon)
        assert daemon.state["lane-a"].run is None

        for _ in range(reduce.PUBLISH_TRIES - 1):
            fakes.now = daemon.state[post_id].wait.deadline
            daemon.fire()
            await settle(daemon)
            assert daemon.state["lane-a"].run is None and daemon.state["lane-b"].run is None

        fakes.now = daemon.state[post_id].wait.deadline
        daemon.fire()
        await settle(daemon)

        lost = daemon.state[post_id]
        assert (
            not lost.open
            and lost.ref is None
            and lost.returned == (f"it could not be delivered after {reduce.PUBLISH_TRIES} tries",)
        )
        assert daemon.state["lane-a"].run is not None and daemon.state["lane-b"].run is None
        assert daemon.state["lane-b"].pending == () and daemon.state.defects.get("post.lost") == 1
        assert sent.count(post_id) == reduce.PUBLISH_TRIES

        failing["on"] = False
        daemon.submit("say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Progress retry."}]}})
        retry_id = max((p.id for p in daemon.state.of(Post) if p.about == "ask-1"), key=lambda i: int(i.split("-")[1]))
        await settle(daemon)
        assert (
            not daemon.state[retry_id].open
            and daemon.state[retry_id].ref is not None
            and daemon.state[retry_id].returned == ()
        )
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_disconnected_local_reads_skip_respond_while_live_and_inbox_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fakes = Fakes()
    daemon = fakes.daemon(tmp_path)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    daemon.submit("owner.said", "C1/2.0", {"text": "follow up"})
    await settle(daemon)
    run_id = daemon.state["lane-a"].run
    assert run_id is not None and daemon.state[run_id].inbox and daemon.state[run_id].read == 0

    seen: list[str] = []
    orig_respond = daemon.respond

    async def tracked_respond(request: dict[str, Any], *, local: bool = True) -> dict[str, Any]:
        seen.append(request["kind"])
        return await orig_respond(request, local=local)

    disconnected = [
        {"kind": "show", "subject": "ask-1", "data": {}},
        {"kind": "log", "subject": "", "data": {}},
        {"kind": "spend", "subject": "", "data": {}},
        {"kind": "inbox", "subject": run_id, "data": {}},
    ]
    handled, total = 0, len(disconnected) + 1
    done = asyncio.Event()
    orig_handle = daemon.handle

    async def tracked_handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal handled
        try:
            await orig_handle(reader, writer)
        except OSError:
            pass
        finally:
            handled += 1
            if handled == total:
                done.set()

    monkeypatch.setattr(daemon, "respond", tracked_respond)
    monkeypatch.setattr(daemon, "handle", tracked_handle)

    sock = tmp_path / "ccu.sock"
    live = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    show_line = json.dumps({"kind": "show", "subject": "ask-1", "data": {}}).encode() + b"\n"
    try:
        async with await daemon.listen(sock):
            for req in disconnected:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                    client.connect(str(sock))
                    client.sendall(json.dumps(req).encode() + b"\n")
            live.connect(str(sock))
            live.sendall(show_line)
            await asyncio.wait_for(done.wait(), 5.0)

        with live.makefile() as f:
            live_reply = json.loads(f.readline())
        assert sorted(seen) == ["inbox", "show"]
        assert daemon.state[run_id].read == len(daemon.state[run_id].inbox)
        assert live_reply["id"] == "ask-1" and live_reply["words"] == "ship it"
    finally:
        live.close()
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_in_flight_publish_does_not_overlap_when_lease_passes(tmp_path: Path) -> None:
    fakes = Fakes()
    hold, started, release = False, asyncio.Event(), asyncio.Event()
    edits: list[str] = []

    async def publish(id: str, effect: Effect, state: State) -> Outcome:
        pid = effect.data["post"]
        if hold and pid == post_id:
            edits.append(id)
            started.set()
            await release.wait()
        return "post.published", pid, {"ref": state[pid].ref or f"https://acme.slack.com/archives/C1/p{id}"}

    daemon = fakes.daemon(tmp_path, publish=publish)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        await settle(daemon)
        card_doc = {
            "title": "Ship?",
            "blocks": [
                {"kind": "text", "text": "Ready."},
                {"kind": "options", "options": [{"label": "Yes", "quiet": True}, {"label": "No"}]},
            ],
        }
        daemon.submit("decide", "ask-1", {"doc": card_doc})
        dec_id, post_id = f"dec-{daemon.state.seq}", f"post-{daemon.state.seq}"
        await settle(daemon)
        daemon.submit("decision.answered", dec_id, {"answer": "Yes"})
        await settle(daemon)
        while rid := daemon.state["lane-a"].run:
            daemon.submit("inbox.read", rid, {"read": len(daemon.state[rid].inbox)})
            daemon.submit("run.ended", rid, {"outcome": "ok"})
        await settle(daemon)

        hold = True
        fakes.now = daemon.state[f"undo-{dec_id}"].wait.deadline
        daemon.drift = fakes.now - time.monotonic()
        daemon.fire()
        await asyncio.wait_for(started.wait(), 5.0)
        assert daemon.timer is None

        for _ in range(reduce.PUBLISH_TRIES):
            fakes.now += reduce.PUBLISH_LEASE
            daemon.drift = fakes.now - time.monotonic()
            daemon.fire()
            await asyncio.sleep(0)

        assert len(edits) == 1
        assert daemon.state[post_id].open and daemon.state[post_id].tries == 1
        assert daemon.state.defects == {}

        release.set()
        await settle(daemon)
        assert not daemon.state[post_id].open and daemon.state[post_id].tries == 1
        assert daemon.state.defects == {}
    finally:
        release.set()
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_restart_replay_bounds_expensive_launch_prep_without_blocking_daemon_or_holding_slots_for_running_jobs(
    tmp_path: Path,
) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = log.append(State(), 0.0, "budget.configured", BUDGET, DEFAULT | {"caps": 20, "job_caps": 20})
    state, _ = log.append(state, 0.0, "lane.configured", "lane-a", {"channel": "C1"})
    state, _ = log.append(state, 0.0, "lane.asked", "lane-a", {"text": "go"})
    ask_id = f"ask-{state.seq}"
    queued_tasks = [
        *({"brief": f"r{i}", "role": "research"} for i in range(3)),
        {"brief": "lj", "role": "job", "repo": "o/r", "needs": {"command": "true", "host": "local"}},
        *({"brief": f"b{i}", "role": "builder"} for i in range(6)),
        *({"brief": f"bj{i}", "role": "job", "needs": {"command": "true", "host": "box"}} for i in range(3)),
    ]
    for data in queued_tasks:
        state, _ = log.append(state, 0.0, "task", ask_id, data)
    expected_starts = len(queued_tasks) + 1
    assert len(log.pending("run.start")) == expected_starts
    log.db.close()

    active = {"checkout": 0, "claim": 0}
    peak = {"checkout": 0, "claim": 0}
    gates: dict[str, list[asyncio.Event]] = {"checkout": [], "claim": []}
    changed, owner_started, finish_jobs = asyncio.Event(), asyncio.Event(), asyncio.Event()
    following: set[str] = set()

    async def start_run(id: str, effect: Effect, cur: State) -> Outcome:
        rid, key = effect.data["run"], start_prep(cur, effect.data)
        if key is None:
            owner_started.set()
            changed.set()
            return "run.started", rid, {"host": "local", "stream": f"/s/{rid}.jsonl", "pid": 1}
        active[key] += 1
        peak[key] = max(peak[key], active[key])
        gates[key].append(gate := asyncio.Event())
        changed.set()
        try:
            await gate.wait()
        finally:
            active[key] -= 1
            changed.set()
        host = "local" if key == "checkout" else "m-1"
        return "run.started", rid, {"host": host, "stream": f"/s/{rid}.jsonl", "pid": 1}

    async def follow_run(id: str, effect: Effect, cur: State) -> Outcome:
        following.add(effect.data["run"])
        changed.set()
        await finish_jobs.wait()
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    async def release_host(id: str, effect: Effect, cur: State) -> Outcome:
        return "host.released", effect.data["release"], {}

    daemon = Fakes().daemon(
        tmp_path, **{"run.start": start_run, "run.follow": follow_run, "host.release": release_host}
    )
    try:
        daemon.started()
        daemon.resume()

        async def wait_for(pred: Any) -> None:
            async def spin() -> None:
                while not pred():
                    changed.clear()
                    await changed.wait()

            await asyncio.wait_for(spin(), 5.0)

        await wait_for(lambda: owner_started.is_set() and active == START_PREP)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert active == START_PREP
        assert peak == START_PREP
        assert daemon.answer({"kind": "show", "subject": ask_id})["words"] == "go"

        while len(following) < expected_starts:
            for key in ("checkout", "claim"):
                while gates[key]:
                    gates[key].pop(0).set()
            if len(following) < expected_starts:
                await wait_for(lambda: len(following) >= expected_starts or any(gates.values()))

        assert len(following) == expected_starts and not finish_jobs.is_set()
        assert peak == START_PREP
        assert daemon.log.pending("run.start") == []

        finish_jobs.set()
        await settle(daemon)
        assert daemon.log.pending() == [] and daemon.state.defects == {}
    finally:
        finish_jobs.set()
        for pending_gates in gates.values():
            for gate in pending_gates:
                gate.set()
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_decide_field_correction_updates_only_named_field_in_place_and_refuses_full_replace_and_answered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import web

    monkeypatch.setattr(cli, "HOME", tmp_path)
    sent: list[tuple[str, ...]] = []

    async def fake_slack(*args: str) -> dict[str, Any]:
        sent.append(args)
        return {"permalink": f"https://acme.slack.com/archives/C1/p{len(sent)}"} if args[0] == "send" else {"ok": True}

    async def publish(id: str, effect: Effect, state: State) -> Outcome:
        return await Slack(fake_slack, tmp_path).publish(state[effect.data["post"]], state)

    daemon = Fakes().daemon(tmp_path, publish=publish)
    daemon.submit("owner.said", "C1/1.0", {"text": "pick store", "channel": "C1"})
    await settle(daemon)
    card = {
        "title": "Which store?",
        "blocks": [
            {"kind": "story", "happened": "Benchmarks finished.", "matters": "Picks the log engine."},
            {"kind": "text", "text": "Old detail."},
            {"kind": "options", "options": [{"label": "A", "cost": "$1"}, {"label": "B", "cost": "$2"}]},
        ],
    }
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            runner = CliRunner()
            opened = await asyncio.to_thread(runner.invoke, cli.main, ["decide", "ask-1", json.dumps(card)])
            assert opened.exit_code == 0, opened.output
            dec_id = json.loads(opened.output)["decision"]
            post_id = f"post-{dec_id.removeprefix('dec-')}"
            await settle(daemon)
            orig_ref = daemon.state[post_id].ref
            orig_rev = web.decision_revision(daemon.state[dec_id])
            assert [c[0] for c in sent] == ["send"]

            fixed = await asyncio.to_thread(
                runner.invoke,
                cli.main,
                ["decide", "ask-1", json.dumps("New detail."), "--correct", dec_id, "--field", "/blocks/1/text"],
            )
            assert fixed.exit_code == 0, fixed.output
            assert json.loads(fixed.output)["decision"] == dec_id
            await settle(daemon)

            assert [d.id for d in daemon.state.of(reduce.Decision)] == [dec_id]
            assert [p.id for p in daemon.state.of(Post)] == [post_id]
            assert daemon.state[post_id].ref == orig_ref
            assert web.decision_revision(daemon.state[dec_id]) != orig_rev
            assert [c[0] for c in sent] == ["send", "edit"] and sent[1][2] == orig_ref
            want = {**card, "blocks": [card["blocks"][0], {"kind": "text", "text": "New detail."}, card["blocks"][2]]}
            assert daemon.state[dec_id].doc == want and daemon.state[post_id].doc == want

            assert runner.invoke(cli.main, ["decide", "ask-1", json.dumps(card), "--replace", dec_id]).exit_code == 2
            full_rep = {"kind": "decide", "subject": "ask-1", "data": {"doc": card, "replaces": dec_id}}
            assert "full replacement" in daemon.answer(full_rep)["refused"]
            for bad_field, bad_val in (
                ("/blocks/1/missing", "x"),
                ("/blocks/9/text", "x"),
                ("/blocks/-/text", "x"),
                ("", card),
                ("/blocks", card["blocks"]),
                ("/blocks/1/text", ""),
                ("/blocks/2/options/0/label", "B"),
                ("/blocks/2", {"kind": "text", "text": "No options"}),
            ):
                bad = await asyncio.to_thread(
                    runner.invoke,
                    cli.main,
                    ["decide", "ask-1", json.dumps(bad_val), "--correct", dec_id, "--field", bad_field],
                )
                assert bad.exit_code != 0, (bad_field, bad_val)
            assert daemon.state[dec_id].doc == want

            daemon.submit("decision.answered", dec_id, {"answer": "A"})
            await settle(daemon)
            ans_bad = await asyncio.to_thread(
                runner.invoke,
                cli.main,
                ["decide", "ask-1", json.dumps("Late edit."), "--correct", dec_id, "--field", "/blocks/1/text"],
            )
            assert ans_bad.exit_code != 0 and f"{dec_id} is already answered" in ans_bad.output
            assert daemon.state[dec_id].doc == want
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_wal_durability_gates_external_effects_ordering_failure_and_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading

    from cc_unichat import changes
    from cc_unichat.model import OWNER, Lane

    monkeypatch.setitem(changes.REPOS, "acme/app", changes.Repo("acme/app", {"approval": True}))
    db_path, head = tmp_path / "drives.db", "a" * 40
    pr, app_id = "acme/app#1", f"acme/app#1@{head[:7]}"
    app_doc = {
        "blocks": [
            {"kind": "change", "change": pr},
            {"kind": "options", "options": [{"label": changes.APPROVE}, {"label": changes.HOLD}]},
        ]
    }
    seed = DriveLog(db_path)
    seed.of("ask-1").persist(
        State(),
        State().put(
            Lane(id="lane-a", wait=None, channel="C1", asks=frozenset({"ask-1"})),
            Ask(id="ask-1", wait=OWNER, words="ship", source="C1/1", lane="lane-a"),
            changes.Change(
                id=pr,
                wait=OWNER,
                repo="acme/app",
                number=1,
                ask="ask-1",
                lane="lane-a",
                head=head,
                read=head,
                graded=head,
                active=1.0,
                verdict="green",
                fresh=True,
                ready=True,
                approval=app_id,
            ),
            changes.Approval(id=app_id, wait=OWNER, ask="ask-1", lane="lane-a", change=pr, doc=app_doc),
        ),
        {},
        full=True,
    )
    seed.db.close()

    # 1. Prompt ack, off-loop WAL flush, send ordering across concurrent commits, no scan/checkpoint.
    main_tid = threading.get_ident()
    sync_tids: list[int] = []
    entered, release = [threading.Event(), threading.Event()], [threading.Event(), threading.Event()]
    dispatched: list[tuple[str, str]] = []
    judged: list[tuple[str, str]] = []
    dispatched_ev = asyncio.Event()

    async def rec_enqueue(id: str, effect: Effect, state: State) -> Outcome:
        dispatched.append((effect.kind, effect.data["change"]))
        dispatched_ev.set()
        return "change.landing", effect.data["change"], {"head": effect.data["head"]}

    async def rec_publish(id: str, effect: Effect, state: State) -> Outcome:
        dispatched.append((effect.kind, effect.data["post"]))
        dispatched_ev.set()
        return "post.published", effect.data["post"], {"ref": f"C1/{id}"}

    async def rec_judge(id: str, effect: Effect, state: State) -> None:
        judged.append((id, effect.data["about"]))
        return None

    store = DriveLog(db_path)
    assert store.db.execute("pragma checkpoint_fullfsync").fetchone()[0] == 1
    legacy_check = Log(tmp_path / "legacy-check.db")
    try:
        assert legacy_check.db.execute("pragma checkpoint_fullfsync").fetchone()[0] == 1
    finally:
        legacy_check.db.close()
    ckpt = cli.WalCheckpointer(db_path, lambda _e: None)
    try:
        assert ckpt._db.execute("pragma checkpoint_fullfsync").fetchone()[0] == 1
    finally:
        ckpt._db.close()
    real_sync, sync_n = store._wal.sync, 0

    def gated_sync() -> None:
        nonlocal sync_n
        idx = sync_n
        sync_n += 1
        sync_tids.append(threading.get_ident())
        if idx < len(entered):
            entered[idx].set()
            assert release[idx].wait(5.0)
        real_sync()

    store._wal.sync = gated_sync  # type: ignore[method-assign]
    sql_seen: list[str] = []
    store.db.set_trace_callback(lambda s: sql_seen.append(s.lower()))
    p_in, p_go = threading.Event(), threading.Event()
    drives = Drives(store, {"enqueue": rec_enqueue, "publish": rec_publish, "judge": rec_judge}, now=lambda: 10.0)
    try:
        dm = drives.daemons["ask-1"]
        dm.submit("decision.answered", app_id, {"answer": changes.APPROVE, "head": head})
        await asyncio.to_thread(entered[0].wait, 5.0)
        assert entered[0].is_set() and dispatched == [] and judged == []

        ack2 = dm.answer({"kind": "say", "subject": "ask-1", "data": {"doc": REPLY}})
        assert "seq" in ack2
        post_id = f"post-{ack2['seq']}"

        release[0].set()
        await asyncio.to_thread(entered[1].wait, 5.0)
        await asyncio.wait_for(dispatched_ev.wait(), 5.0)
        assert dispatched == [("enqueue", pr)] and judged == []

        release[1].set()
        await settle(dm)
        assert dispatched == [("enqueue", pr), ("publish", post_id)]
        assert judged == [(f"{ack2['seq']}.1", post_id)]
        assert dm.log.pending() == []
        assert len(sync_tids) >= 2 and all(tid != main_tid for tid in sync_tids)
        assert not any("wal_checkpoint" in q for q in sql_seen)
        assert not any("from events" in q and "max(seq)" not in q for q in sql_seen)

        # Pause during WAL flush: pending effects skip dispatch, keep outbox rows, and dispatch once on resume.
        def pause_sync() -> None:
            p_in.set()
            assert p_go.wait(5.0)
            real_sync()

        store._wal.sync = pause_sync  # type: ignore[method-assign]
        ack3 = dm.answer({"kind": "say", "subject": "ask-1", "data": {"doc": REPLY}})
        assert "seq" in ack3
        seq3, post3 = ack3["seq"], f"post-{ack3['seq']}"
        await asyncio.to_thread(p_in.wait, 5.0)
        assert "seq" in drives.answer({"drive": "ask-1", "kind": "drive.paused", "subject": "ask-1", "data": {"why": "hold"}})
        p_go.set()
        await settle(dm)
        assert dispatched == [("enqueue", pr), ("publish", post_id)] and judged == [(f"{ack2['seq']}.1", post_id)]
        assert [
            (oid, kind, json.loads(data))
            for oid, kind, data in store.db.execute(
                "select id, kind, data from outbox where drive = 'ask-1' order by id"
            ).fetchall()
        ] == [
            (f"{seq3}.0", "publish", {"post": post3}),
            (f"{seq3}.1", "judge", {"question": "advice", "about": post3}),
        ]
        store._wal.sync = real_sync  # type: ignore[method-assign]
        assert "seq" in drives.answer({"drive": "ask-1", "kind": "drive.resumed", "subject": "ask-1", "data": {}})
        await settle(dm)
        assert dispatched == [("enqueue", pr), ("publish", post_id), ("publish", post3)]
        assert judged == [(f"{ack2['seq']}.1", post_id), (f"{seq3}.1", post3)]
        assert dm.log.pending() == []
        assert store.db.execute("select id from outbox where drive = 'ask-1'").fetchall() == []
    finally:
        for ev in (*release, p_go):
            ev.set()
        store.db.set_trace_callback(None)
        await drives.close()
        store.db.close()

    # 2. Fail closed on flush failure: no dispatch, outbox preserved, latched across later commits.
    bad_store = DriveLog(db_path)
    failed_calls: list[tuple[str, str]] = []
    fail_notified: list[BaseException] = []
    bad_store._wal.on_fail = fail_notified.append

    def broken_sync() -> None:
        raise OSError("disk flush failed")

    async def fail_pub(id: str, effect: Effect, state: State) -> Outcome:
        failed_calls.append((id, effect.kind))
        return "post.published", effect.data["post"], {"ref": f"C1/{id}"}

    bad_store._wal.sync = broken_sync  # type: ignore[method-assign]
    bad_drives = Drives(bad_store, {"publish": fail_pub, "judge": fail_pub}, now=lambda: 20.0)
    try:
        bad_dm = bad_drives.daemons["ask-1"]
        assert "seq" in bad_dm.answer({"kind": "say", "subject": "ask-1", "data": {"doc": REPLY}})
        with pytest.raises(OSError, match="disk flush failed"):
            await asyncio.gather(*list(bad_dm.running))
        assert failed_calls == [] and len(fail_notified) == 1 and bad_dm.state.defects == {}
        assert len(bad_dm.log.pending("publish")) == 1

        bad_store._wal.sync = lambda: None  # type: ignore[method-assign]
        assert "seq" in bad_dm.answer({"kind": "say", "subject": "ask-1", "data": {"doc": REPLY}})
        with pytest.raises(OSError, match="disk flush failed"):
            await asyncio.gather(*list(bad_dm.running))
        assert failed_calls == []
        pending_both = [oid for oid, _ in bad_dm.log.pending("publish")]
        assert len(pending_both) == 2
    finally:
        await bad_drives.close()
        bad_store.db.close()

    # 3. Recovery: reopened store gates pending outbox on durable WAL sync and preserves dedup.
    rec_entered, rec_release = threading.Event(), threading.Event()
    rec_calls: list[str] = []
    rec_store = DriveLog(db_path)
    real_rec_sync = rec_store._wal.sync

    def gated_rec_sync() -> None:
        rec_entered.set()
        assert rec_release.wait(5.0)
        real_rec_sync()

    async def rec_pub_only(id: str, effect: Effect, state: State) -> Outcome:
        rec_calls.append(id)
        return "post.published", effect.data["post"], {"ref": f"C1/{id}"}

    rec_store._wal.sync = gated_rec_sync  # type: ignore[method-assign]
    rec_drives = Drives(rec_store, {"publish": rec_pub_only, "judge": rec_judge}, now=lambda: 30.0)
    try:
        rec_drives.resume()
        rec_drives.resume()
        await asyncio.to_thread(rec_entered.wait, 5.0)
        assert rec_entered.is_set() and rec_calls == []

        rec_release.set()
        rec_dm = rec_drives.daemons["ask-1"]
        await settle(rec_dm)
        assert rec_calls == pending_both and rec_dm.log.pending() == [] and rec_dm.state.defects == {}
    finally:
        rec_release.set()
        await rec_drives.close()
        rec_store.db.close()


async def test_in_flight_send_finishing_while_paused_saves_atomically_without_replay_or_paused_starts(
    tmp_path: Path,
) -> None:
    from cc_unichat import run as runner

    db_path = tmp_path / "pause-send.db"
    published, told, started, follows = list[str](), list[str](), list[str](), list[str]()
    pub_in, tell_in, follow_in, release = asyncio.Event(), asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def publish(_id: str, effect: Effect, _state: State) -> Outcome:
        published.append(effect.data["post"])
        pub_in.set()
        await release.wait()
        return "post.published", effect.data["post"], {"ref": f"C1/{effect.data['post']}.0"}

    async def tell_op(_id: str, effect: Effect, _state: State) -> Outcome:
        told.append(effect.data["text"])
        tell_in.set()
        await release.wait()
        return "operator.told", effect.data["about"], {}

    async def start_run(_id: str, effect: Effect, _state: State) -> Outcome:
        started.append(effect.data["run"])
        return "run.started", effect.data["run"], {"host": "local", "stream": str(tmp_path / f"{effect.data['run']}.jsonl")}

    async def follow_run(_id: str, effect: Effect, _state: State) -> Outcome | None:
        rid = effect.data["run"]
        follows.append(rid)
        if len(follows) == 1:
            follow_in.set()
            await release.wait()
            # Calling progress while paused raises StateError -> effect.failed; outbox MUST retain run.follow.
            runner.PROGRESS.get()(rid, {"offset": 1})
            return None
        if len(follows) == 2:
            return "run.ended", rid, {"outcome": "ok"}
        return None

    async def listen(_id: str, _effect: Effect, _state: State) -> Outcome | None:
        await asyncio.Event().wait()
        return None

    async def noop(_id: str, _effect: Effect, _state: State) -> Outcome | None:
        return None

    execs = {
        "publish": publish,
        "operator.tell": tell_op,
        "run.start": start_run,
        "run.follow": follow_run,
        "cci.follow": listen,
        "subscribe": listen,
        **dict.fromkeys(
            ("react", "judge", "title", "status", "run.stop", "run.steer", "cci.reads", "hear", "host.release"),
            noop,
        ),
    }

    store1 = DriveLog(db_path)
    seed = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=OWNER, words="initial work", source=THREAD_LINK, lane="lane-a", mail="ccu-ask-1", operator="operator"),
    )
    with store1.db:
        store1.of("drive-a").persist(State(), seed, {}, full=True)
    drives1 = Drives(store1, execs, now=lambda: 100.0)
    try:
        dm = drives1.daemons["drive-a"]
        dm.submit("budget.configured", BUDGET, DEFAULT)
        dm.submit("lane.asked", "lane-a", {"text": "kickoff"})
        await asyncio.wait_for(follow_in.wait(), 5.0)
        coord_run = dm.state["lane-a"].run
        assert coord_run is not None and started == [coord_run] and follows == [coord_run]
        dm.submit("cci.start", "cci:ccu", {})

        say_res = dm.answer({"kind": "say", "subject": "ask-1", "data": {"run": coord_run, "doc": REPLY}})
        post_id = f"post-{say_res['seq']}"
        tell_res = dm.answer({"kind": "tell", "subject": coord_run, "data": {"text": "status line", "operator": True}})
        assert "seq" in tell_res
        await asyncio.wait_for(asyncio.gather(pub_in.wait(), tell_in.wait()), 5.0)
        assert published == [post_id] and told == ["status line"]

        assert "seq" in drives1.answer({"drive": "drive-a", "kind": "drive.paused", "subject": "ask-1", "data": {"why": "holding"}})
        await asyncio.sleep(0)
        store1.of("drive-a").enqueue("lane.asked", "lane-a", {"text": "queued while paused"})
        cci_oid = store1.db.execute("select id from outbox where drive = 'drive-a' and kind = 'cci.follow'").fetchone()[0]
        follow_oid = store1.db.execute("select id from outbox where drive = 'drive-a' and kind = 'run.follow'").fetchone()[0]
        with pytest.raises(StateError, match="paused"):
            store1.of("drive-a").append(dm.state, 101.0, "lane.asked", "lane-a", {"text": "blocked"})
        with pytest.raises(StateError, match="paused"):
            store1.of("drive-a").append(dm.state, 101.0, "post.published", post_id, {"ref": "x"}, done="missing")
        with pytest.raises(StateError, match="paused"):
            store1.of("drive-a").append(dm.state, 101.0, "cci.lost", "cci:ccu", {"attempt": 1, "error": "x"}, done=cci_oid)
        with pytest.raises(StateError, match="paused"):
            store1.of("drive-a").append(dm.state, 101.0, "effect.failed", follow_oid, {"kind": "run.follow", "error": "paused"}, done=follow_oid)

        release.set()
        await asyncio.wait_for(settle(dm), 5.0)

        saved = store1.load("drive-a")
        assert store1.paused("drive-a") and saved[post_id].ref == f"C1/{post_id}.0" and not saved[post_id].open
        assert {e.kind for e in store1.of("drive-a").events()[-2:]} == {"post.published", "operator.told"}
        assert not any(e.kind == "effect.failed" for e in store1.of("drive-a").events())
        outbox_kinds = [k for (k,) in store1.db.execute("select kind from outbox where drive = 'drive-a'")]
        assert "publish" not in outbox_kinds and "operator.tell" not in outbox_kinds
        assert "cci.follow" in outbox_kinds and "run.follow" in outbox_kinds
        assert started == [coord_run] and follows == [coord_run]
        assert store1.db.execute("select count(*) from inbox where drive = 'drive-a'").fetchone()[0] == 1
    finally:
        await drives1.close()
        store1.db.close()

    store2 = DriveLog(db_path)
    drives2 = Drives(store2, execs, now=lambda: 110.0)
    try:
        drives2.started()
        drives2.resume()
        await asyncio.sleep(0)
        dm2 = drives2.daemons["drive-a"]
        assert store2.paused("drive-a") and dm2.state[post_id].ref == f"C1/{post_id}.0"
        assert published == [post_id] and told == ["status line"] and started == [coord_run] and follows == [coord_run]

        assert "seq" in drives2.answer({"drive": "drive-a", "kind": "drive.resumed", "subject": "ask-1", "data": {}})
        for _ in range(50):
            if len(started) == 2 and not dm2.state[coord_run].open and any(a.words == "queued while paused" for a in dm2.state.of(Ask)):
                break
            await asyncio.sleep(0.01)
        assert len(started) == 2 and dm2.state[coord_run].outcome == "ok"
        assert any(a.words == "queued while paused" for a in dm2.state.of(Ask))
        assert published == [post_id] and told == ["status line"] and follows[:2] == [coord_run, coord_run]
    finally:
        await drives2.close()
        store2.db.close()
