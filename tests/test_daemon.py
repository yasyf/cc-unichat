from __future__ import annotations

import asyncio
import json
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, picture, reduce
from cc_unichat.daemon import STARTING, Daemon
from cc_unichat.effects import Outcome, Refused
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Post, Run, State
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

    async def canvas(self, id: str, effect: Effect, state: State) -> Outcome:
        return "canvas.drawn", effect.data["lane"], {"digest": "d"}

    def daemon(self, path: Path, **executors: object) -> Daemon:
        table = {
            "react": self.react,
            "judge": self.judge,
            "run.start": self.react,
            "publish": self.publish,
            "rewrite": self.rewrite,
            "title": self.title,
            "canvas": self.canvas,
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
    unrelated_reply = {"kind": "task.stopped", "subject": "task-8", "data": {"run": "run-5", "why": "nope"}}
    assert daemon.answer(unrelated_reply) == {"refused": "task-8 is outside this run's lane"}
    parent_stop_worker = {"kind": "task.stopped", "subject": "task-9", "data": {"run": "run-4", "why": "nope"}}
    assert daemon.answer(parent_stop_worker) == {"refused": "task-9 is outside this run's lane"}
    parent_reply = {"kind": "task.stopped", "subject": "task-8", "data": {"run": "run-4", "why": "yes"}}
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
    assert daemon.state.seq not in daemon.state["lane-a"].held
    assert daemon.answer(inbox) == {"items": [{"kind": "judge.answered", "text": "Contradicts CN057."}]}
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
    log = Log(tmp_path / "log.db")
    state, _ = log.append(State(), now, "owner.said", link, base | {"frame": "m-1", "text": "v0"})
    state, _ = log.append(state, now, "owner.edited", link, base | {"frame": "e-1", "text": "v1"})
    state, _ = log.append(state, now, "owner.edited", link, base | {"frame": "e-2", "text": "v2"})
    log.db.execute("delete from outbox")
    log.enqueue("owner.edited", link, base | {"frame": "e-1", "text": "v1"})
    log.db.close()

    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: now + 1.0, defer=True)
    assert not daemon.ready and daemon.answer({"kind": "show", "subject": ""}) == {"refused": STARTING}
    daemon.finish(await daemon.replay())
    seen = daemon.state.seq
    daemon.resume()

    assert daemon.log.queued() == [] and daemon.log.pending() == []
    assert [e.data["frame"] for e in daemon.log.events(after=seen)] == ["e-1"]
    assert [a.words for a in daemon.state.of(Ask) if a.source == link] == ["v2"]
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()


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


async def test_execute_reconciles_partial_heartbeat_resumer_and_zero_delta_evidence(tmp_path: Path) -> None:
    fakes = Fakes()
    replies = iter(
        [
            {"outcome": "lost", "result": "lost: empty", "dollars": 0.0, "tokens": {"opus/input": 0}},
            {
                "outcome": "stopped",
                "result": "stopped: late",
                "dollars": 1.40,
                "tokens": {"opus/input": 140},
                "session": "s-partial",
            },
            {
                "outcome": "stopped",
                "result": "stopped: older",
                "dollars": 1.20,
                "tokens": {"opus/input": 120},
                "session": "s-partial",
            },
            {
                "outcome": "stopped",
                "result": "stopped: stale after resumer",
                "dollars": 1.40,
                "tokens": {"opus/input": 140},
                "session": "s-resumed",
            },
            {
                "outcome": "stopped",
                "result": "stopped: late a",
                "dollars": 3.00,
                "tokens": {"gem/input": 300},
                "session": "bc-zd",
                "usage_key": "bc-zd:cr-a",
            },
            {
                "outcome": "stopped",
                "result": "stopped: dup a",
                "dollars": 3.00,
                "tokens": {"gem/input": 300},
                "session": "bc-zd",
                "usage_key": "bc-zd:cr-a",
            },
            {
                "outcome": "stopped",
                "result": "stopped: late b",
                "dollars": 3.00,
                "tokens": {"gem/input": 300},
                "session": "bc-zd",
                "usage_key": "bc-zd:cr-b",
            },
        ]
    )

    async def start_run(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "ready"}
        return None

    async def noop_run(id: str, effect: Effect, state: State) -> Outcome:
        return None

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        return ("run.ended", effect.data["run"], next(replies)) if id.startswith("late.") else None

    daemon = fakes.daemon(
        tmp_path, **{"run.start": start_run, "run.follow": noop_run, "run.check": noop_run, "run.stop": stop_run}
    )
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    task_1 = f"task-{daemon.submit('task', 'ask-1', {'brief': 'work', 'role': 'operator'}).seq}"
    await settle(daemon)
    run_id = next(r.id for r in daemon.state.live(Run) if r.about == task_1)
    daemon.submit("run.started", run_id, {"stream": "/s/1.jsonl", "pid": 5, "host": "local"})
    daemon.submit(
        "run.alive", run_id, {"offset": 5, "dollars": 0.30, "tokens": {"opus/input": 30}, "session": "s-partial"}
    )
    while daemon.state[run_id].open:
        daemon.submit("deadline.fired", run_id, {"deadline": daemon.state[run_id].wait.deadline})
    await settle(daemon)
    assert daemon.state[run_id].outcome == "lost" and daemon.state[run_id].session is None
    assert daemon.state[run_id].dollars == pytest.approx(0.30)
    finished = daemon.state[run_id].finished

    await daemon.execute("late.0", Effect("run.stop", {"run": run_id}))
    assert "run.usage" not in [e.kind for e in daemon.log.events() if e.subject == run_id]
    assert daemon.state[run_id].dollars == pytest.approx(0.30)

    await daemon.execute("late.1", Effect("run.stop", {"run": run_id}))
    assert [e.kind for e in daemon.log.events() if e.subject == run_id and e.kind in ("run.ended", "run.usage")] == [
        "run.usage"
    ]
    got = daemon.state[run_id]
    assert not got.open and got.outcome == "lost" and got.finished == finished and got.session is None
    assert got.dollars == pytest.approx(1.40) and got.tokens == {"opus/input": 140}

    await daemon.execute("late.2", Effect("run.stop", {"run": run_id}))
    assert [e.kind for e in daemon.log.events() if e.subject == run_id and e.kind == "run.usage"] == ["run.usage"]
    assert daemon.state[run_id].dollars == pytest.approx(1.40)

    # Real loss clearing session, then resumer $2 before late $1.40: total $2.00 and no run.usage on run_a.
    task_a = f"task-{daemon.submit('task', 'ask-1', {'brief': 'resumed attempt', 'role': 'operator'}).seq}"
    await settle(daemon)
    run_a = next(r.id for r in daemon.state.live(Run) if r.about == task_a)
    daemon.submit("run.started", run_a, {"stream": "/s/a.jsonl", "pid": 6, "host": "local"})
    daemon.submit(
        "run.alive", run_a, {"offset": 5, "dollars": 0.30, "tokens": {"opus/input": 30}, "session": "s-resumed"}
    )
    while daemon.state[run_a].open:
        daemon.submit("deadline.fired", run_a, {"deadline": daemon.state[run_a].wait.deadline})
    await settle(daemon)
    run_b = next(r.id for r in daemon.state.live(Run) if r.about == task_a)
    daemon.submit(
        "run.ended",
        run_b,
        {"outcome": "ok", "dollars": 2.00, "tokens": {"opus/input": 200}, "session": "s-resumed", "usage_v": 2},
    )
    await daemon.execute("late.3", Effect("run.stop", {"run": run_a}))
    await settle(daemon)
    assert "run.usage" not in [e.kind for e in daemon.log.events() if e.subject == run_a]
    assert daemon.state[run_a].dollars == pytest.approx(0.30) and daemon.state[run_b].dollars == pytest.approx(1.70)

    # Zero-delta per-run evidence persists via daemon.execute, duplicate drops, second distinct $3 charges +$1 -> $6.
    ids = []
    for label in ("za", "zb", "zc"):
        tid = f"task-{daemon.submit('task', 'ask-1', {'brief': label, 'role': 'operator'}).seq}"
        ids.append(next(r.id for r in daemon.state.live(Run) if r.about == tid))
    za, zb, zc = ids
    daemon.submit("run.ended", za, {"outcome": "stopped"})
    daemon.submit("run.ended", zb, {"outcome": "stopped"})
    daemon.submit(
        "run.ended",
        zc,
        {"outcome": "ok", "dollars": 5.00, "tokens": {"gem/input": 500}, "session": "bc-zd", "usage_v": 2},
    )
    await daemon.execute("late.4", Effect("run.stop", {"run": za}))
    assert [e.kind for e in daemon.log.events() if e.subject == za and e.kind == "run.usage"] == ["run.usage"]
    assert daemon.state[za].dollars == 0.0
    await daemon.execute("late.5", Effect("run.stop", {"run": za}))
    assert [e.kind for e in daemon.log.events() if e.subject == za and e.kind == "run.usage"] == ["run.usage"]
    await daemon.execute("late.6", Effect("run.stop", {"run": zb}))
    await settle(daemon)
    assert daemon.state[zc].dollars + daemon.state[za].dollars + daemon.state[zb].dollars == pytest.approx(6.00)
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()


async def test_execute_late_end_carrying_both_usage_and_workspace_releases_once_and_records_usage_once(
    tmp_path: Path,
) -> None:
    fakes = Fakes()
    released: list[dict[str, Any]] = []
    late_payload = {
        "outcome": "stopped",
        "result": "late result",
        "dollars": 2.35,
        "tokens": {"opus/input": 235, "opus/output": 45},
        "session": "s-both",
        "model": "opus",
        "stream": "/s/both.jsonl",
        "workspace": "w-both",
    }

    async def start_run(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "ready"}
        return None

    async def noop_run(id: str, effect: Effect, state: State) -> Outcome:
        return None

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        if id.startswith("late."):
            return "run.ended", effect.data["run"], dict(late_payload)
        return "run.ended", effect.data["run"], {"outcome": "lost", "result": "stopped: superseded"}

    async def release_host(id: str, effect: Effect, state: State) -> Outcome:
        released.append(dict(effect.data))
        return None

    daemon = fakes.daemon(
        tmp_path,
        **{
            "run.start": start_run,
            "run.follow": noop_run,
            "run.check": noop_run,
            "run.stop": stop_run,
            "host.release": release_host,
        },
    )
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it"})
    await settle(daemon)
    task_id = f"task-{daemon.submit('task', 'ask-1', {'brief': 'remote work', 'role': 'builder'}).seq}"
    await settle(daemon)
    run_id = next(r.id for r in daemon.state.live(Run) if r.about == task_id)
    daemon.submit("task.stopped", task_id, {"why": "superseded"})
    await settle(daemon)
    closed = daemon.state[run_id]
    assert not closed.open and closed.outcome == "stopped" and closed.stream is None and closed.dollars == 0.0
    finished_at = closed.finished

    await daemon.execute("late.0", Effect("run.stop", {"run": run_id}))
    await settle(daemon)
    got = daemon.state[run_id]
    assert not got.open and got.wait is None and got.outcome == "stopped" and got.result == "stopped: superseded"
    assert got.finished == finished_at and got.session is None and got.stream == "/s/both.jsonl"
    assert got.workspace is None and got.model == "opus"
    assert got.dollars == pytest.approx(2.35) and got.tokens == {"opus/input": 235, "opus/output": 45}
    rel = daemon.state[f"release-{run_id}"]
    assert rel.open and rel.stream == "/s/both.jsonl" and rel.workspace == "w-both"
    assert released == [{"release": f"release-{run_id}", "stream": "/s/both.jsonl"}]
    assert [e.kind for e in daemon.log.events() if e.subject == run_id and e.kind in ("run.ended", "run.usage")] == [
        "run.ended",
        "run.usage",
    ]

    await daemon.execute("late.1", Effect("run.stop", {"run": run_id}))
    await settle(daemon)
    assert released == [{"release": f"release-{run_id}", "stream": "/s/both.jsonl"}]
    assert [e.kind for e in daemon.log.events() if e.subject == run_id and e.kind in ("run.ended", "run.usage")] == [
        "run.ended",
        "run.usage",
    ]
    assert daemon.state[run_id].dollars == pytest.approx(2.35)
    assert daemon.state[run_id].tokens == {"opus/input": 235, "opus/output": 45}
    if daemon.timer:
        daemon.timer.cancel()
    db_path = daemon.log.path
    daemon.log.db.close()

    for rebuild in (False, True):
        replayed = Log(db_path)
        try:
            st = replayed.replay(rebuild=rebuild)
            assert not st[run_id].open and st[run_id].outcome == "stopped" and st[run_id].finished == finished_at
            assert st[run_id].dollars == pytest.approx(2.35)
            assert st[run_id].tokens == {"opus/input": 235, "opus/output": 45}
            assert st[f"release-{run_id}"].open and st[f"release-{run_id}"].workspace == "w-both"
        finally:
            replayed.db.close()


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


async def test_a_non_slack_canvas_exception_clears_canvassing_and_recovers_on_next_update(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import slack

    fakes = Fakes()
    fail = {"on": False}
    calls: list[str] = []

    async def spawned(*argv: str, stdin: str | None = None) -> tuple[int, str]:
        channel = argv[argv.index("--channel") + 1]
        calls.append(channel)
        if fail["on"] and channel == "C1":
            raise OSError("broken pipe")
        return 0, "{}"

    monkeypatch.setattr(slack.changes, "spawned", spawned)

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["question"] != "route":
            return "judge.answered", effect.data["about"], {"question": effect.data["question"], "note": None}
        lane = "lane-b" if effect.data.get("channel") == "C2" else "lane-a"
        return (
            "judge.answered",
            effect.data["about"],
            {"question": "route", "lane": lane, "channel": effect.data.get("channel")},
        )

    daemon = fakes.daemon(tmp_path, judge=judge, canvas=slack.canvas_draw)
    try:
        daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        await settle(daemon)
        daemon.submit("owner.said", "C2/1.0", {"text": "other", "channel": "C2"})
        await settle(daemon)
        ask_a = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-a")
        ask_b = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-b")
        daemon.submit("say", ask_a, {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True})
        daemon.submit("say", ask_b, {"doc": {"blocks": [{"kind": "text", "text": "Done."}]}, "done": True})
        await settle(daemon)
        daemon.submit("run.ended", daemon.state["lane-a"].run, {"outcome": "ok"})
        daemon.submit("run.ended", daemon.state["lane-b"].run, {"outcome": "ok"})
        await settle(daemon)
        assert daemon.state["lane-a"].run is None and daemon.state["lane-b"].run is None
        # Keep lane-b synthetically in-flight to verify lane-a's failure never clobbers lane-b.
        daemon.state = daemon.state.put(replace(daemon.state["lane-b"], canvassing=True, canvas="keep-b"))

        calls.clear()
        fail["on"] = True
        runs_before = {r.id for r in daemon.state.of(Run)}
        daemon.submit("task", ask_a, {"brief": "check logs", "at": 9999.0})
        await settle(daemon)

        assert calls == ["C1"]
        assert (daemon.state["lane-a"].canvassing, daemon.state["lane-a"].canvas) == (False, None)
        assert (daemon.state["lane-b"].canvassing, daemon.state["lane-b"].canvas) == (True, "keep-b")
        assert daemon.state.defects == {"effect.failed:canvas": 1}
        failed = [e.data for e in daemon.log.events() if e.kind == "effect.failed"]
        assert failed == [{"kind": "canvas", "error": "OSError('broken pipe')", "lane": "lane-a"}]
        assert {r.id for r in daemon.state.of(Run)} == runs_before

        # Next update on lane-a triggers a fresh canvas draw that succeeds.
        fail["on"] = False
        daemon.submit("task", ask_a, {"brief": "retry canvas", "at": 9999.0})
        await settle(daemon)

        assert calls == ["C1", "C1"]
        assert not daemon.state["lane-a"].canvassing and daemon.state["lane-a"].canvas is not None
        assert (daemon.state["lane-b"].canvassing, daemon.state["lane-b"].canvas) == (True, "keep-b")
        assert daemon.state.defects == {"effect.failed:canvas": 1}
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


async def test_daemon_release_currency_serialization_and_stale_receipt_guards(tmp_path: Path) -> None:
    from cc_unichat.model import Release

    # 1. Concurrent dispatch: retry queues behind in-flight first attempt; succeeds once on success, retries on failure,
    # and different workspaces run concurrently without blocking each other.
    for first_fails in (False, True):
        sub = tmp_path / f"conc-{first_fails}"
        sub.mkdir()
        fakes = Fakes()
        fakes.now = 1000.0
        calls: list[tuple[str, str]] = []
        w1_entered, w1_gate, w2_done = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def release_exec(id: str, effect: Effect, state: State) -> Outcome:
            rid = effect.data["release"]
            calls.append((id, rid))
            rel = state.subjects.get(rid)
            ws = rel.workspace if isinstance(rel, Release) else None
            if ws == "w-1" and len([c for c in calls if c[1] == rid]) == 1:
                w1_entered.set()
                await w1_gate.wait()
                if first_fails:
                    raise RuntimeError("destroy w-1: transient failure")
            if ws == "w-2":
                w2_done.set()
            return "host.released", rid, {"host": "m-1", "workspace": ws}

        async def noop(id: str, effect: Effect, state: State) -> None:
            return None

        daemon = fakes.daemon(sub, **{"run.start": noop, "run.follow": noop, "host.release": release_exec})
        try:
            daemon.submit("owner.said", "C1/1.0", {"text": "ship", "channel": "C1"})
            await settle(daemon)
            daemon.submit("task", "ask-1", {"brief": "work 1"})
            r1 = next(r.id for r in daemon.state.live(Run) if r.role == "builder")
            daemon.submit("run.started", r1, {"host": "m-1", "workspace": "w-1", "stream": "/s/1.jsonl", "pid": 7})
            daemon.submit("task", "ask-1", {"brief": "work 2"})
            r2 = next(r.id for r in daemon.state.live(Run) if r.role == "builder" and r.id != r1)
            daemon.submit("run.started", r2, {"host": "m-2", "workspace": "w-2", "stream": "/s/2.jsonl", "pid": 8})
            await settle(daemon)

            daemon.submit("run.ended", r1, {"outcome": "ok"})
            await asyncio.wait_for(w1_entered.wait(), 5.0)
            # While w-1 release is blocked, deadline retries r1 AND w-2 finishes independently without blocking on w-1.
            fakes.now = daemon.state[f"release-{r1}"].wait.deadline
            daemon.drain()
            daemon.submit("run.ended", r2, {"outcome": "ok"})
            await asyncio.wait_for(w2_done.wait(), 5.0)
            assert [c[1] for c in calls].count(f"release-{r1}") == 1
            assert [c[1] for c in calls].count(f"release-{r2}") == 1

            w1_gate.set()
            await settle(daemon)
            r1_calls = [c for c in calls if c[1] == f"release-{r1}"]
            r1_events = [e for e in daemon.log.events() if e.kind == "host.released" and e.subject == f"release-{r1}"]
            assert len(r1_calls) == (2 if first_fails else 1)
            assert len(r1_events) == 1
            assert f"release-{r1}" not in daemon.state.subjects and f"release-{r2}" not in daemon.state.subjects
            assert daemon.log.pending() == []
            assert daemon.releasing == {}
        finally:
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()

    # 2. Stale shared:true receipt returning mid-flight after ownership transfer is dropped without logging,
    # and stale outbox retry with superseded seq is dropped before calling executor on restart.
    sub2 = tmp_path / "stale-shared"
    sub2.mkdir()
    fakes2 = Fakes()
    fakes2.now = 1000.0
    entered, release_gate = asyncio.Event(), asyncio.Event()
    called: list[str] = []

    async def shared_exec(id: str, effect: Effect, state: State) -> Outcome:
        called.append(id)
        entered.set()
        await release_gate.wait()
        return "host.released", effect.data["release"], {"host": "m-1", "workspace": "w-1", "shared": True}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    daemon2 = fakes2.daemon(sub2, **{"run.start": noop, "run.follow": noop, "host.release": shared_exec})
    try:
        daemon2.submit("owner.said", "C1/1.0", {"text": "ship", "channel": "C1"})
        await settle(daemon2)
        daemon2.submit("task", "ask-1", {"brief": "first"})
        r1 = next(r.id for r in daemon2.state.live(Run) if r.role == "builder")
        daemon2.submit("run.started", r1, {"host": "m-1", "workspace": "w-1", "stream": "/s/1.jsonl", "pid": 7})
        daemon2.submit("task", "ask-1", {"brief": "second"})
        r2 = next(r.id for r in daemon2.state.live(Run) if r.role == "builder" and r.id != r1)
        await settle(daemon2)

        daemon2.submit("run.ended", r1, {"outcome": "ok"})
        await asyncio.wait_for(entered.wait(), 5.0)
        # Ownership transfers to live r2 while r1's release executor is mid-flight returning shared=True.
        daemon2.submit("run.started", r2, {"host": "m-1", "workspace": "w-1", "stream": "/s/2.jsonl", "pid": 8})
        assert f"release-{r1}" not in daemon2.state.subjects
        release_gate.set()
        await settle(daemon2)
        assert [e for e in daemon2.log.events() if e.kind == "host.released"] == []
        assert daemon2.log.pending() == []
    finally:
        if daemon2.timer:
            daemon2.timer.cancel()
        daemon2.log.db.close()

    # Restart with both superseded seq (S1.0) and current seq (S2.0) in outbox: only S2.0 executes.
    sub3 = tmp_path / "superseded"
    sub3.mkdir()
    log3 = Log(sub3 / "log.db")
    st, _ = log3.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "ship", "channel": "C1"})
    st, _ = log3.append(st, 1001.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, _ = log3.append(st, 1002.0, "task", "ask-1", {"brief": "work"})
    r3 = next(r.id for r in st.live(Run) if r.role == "builder")
    st, _ = log3.append(st, 1003.0, "run.started", r3, {"host": "m-1", "workspace": "w-1", "stream": "/s/3.jsonl"})
    st, out1 = log3.append(st, 1004.0, "run.ended", r3, {"outcome": "ok"})
    s1_id = next(i for i, e in out1 if e.kind == "host.release")
    dl = st[f"release-{r3}"].wait.deadline
    st, out2 = log3.append(st, dl, "deadline.fired", f"release-{r3}", {"deadline": dl})
    s2_id = next(i for i, e in out2 if e.kind == "host.release")
    for oid, oe in log3.pending():
        if oe.kind != "host.release":
            log3.drop(oid)
    log3.db.close()

    seen: list[str] = []

    async def track(id: str, effect: Effect, state: State) -> Outcome:
        seen.append(id)
        return "host.released", effect.data["release"], {"host": "m-1", "workspace": "w-1"}

    fakes3 = Fakes()
    fakes3.now = dl + 1.0
    daemon3 = fakes3.daemon(sub3, **{"host.release": track})
    try:
        daemon3.resume()
        await settle(daemon3)
        assert seen == [s2_id] and s1_id not in seen
        assert f"release-{r3}" not in daemon3.state.subjects and daemon3.log.pending() == []
    finally:
        if daemon3.timer:
            daemon3.timer.cancel()
        daemon3.log.db.close()
