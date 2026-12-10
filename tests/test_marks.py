from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path

import pytest

from cc_unichat import marks
from cc_unichat import slack as slack_mod
from cc_unichat.intake import event_of
from cc_unichat.marks import mark, note
from cc_unichat.model import Effect, State
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import ASKED, SAID, Story, routed

LINK = "https://acme.slack.com/archives/C1/p1800000000000100"


def react(emoji: str, remove: bool = False) -> Effect:
    return Effect("react", {"ref": "C1/1.0", "emoji": emoji} | ({"remove": True} if remove else {}))


def test_the_reaction_on_his_message_follows_its_ask_from_eyes_to_construction_to_eyes_to_check() -> None:
    story = routed()
    assert story.effects[0] == react("eyes")
    story("task", "ask-1", brief="build it")
    assert story("run.ended", "run-2", outcome="ok") == [react("construction"), react("eyes", remove=True)]
    effects = story("run.ended", "run-3", outcome="ok")
    assert effects[:2] == [react("eyes"), react("construction", remove=True)]
    story("decide", "ask-1", doc=ASKED)
    assert story("run.ended", "run-5", outcome="ok") == []
    assert [e for e in story("decision.answered", "dec-6", answer="a") if e.kind == "react"] == []
    story("say", "ask-1", doc=SAID, done=True)
    story("judge.answered", "post-9", question="post")
    assert story("post.published", "post-9", ref="C1/2.0") == [react("white_check_mark"), react("eyes", remove=True)]


def slack() -> Story:
    story = Story()
    story("owner.said", LINK, text="where is the upload fix?", channel="C1")
    return story


def test_a_loader_line_shows_in_his_thread_while_his_lane_composes_and_clears_with_the_answer() -> None:
    story = slack()
    effects = story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    assert Effect("status", {"ref": LINK, "text": "Reading your message"}) in effects
    effects = story("say", "ask-1", doc=SAID, done=True)
    assert Effect("status", {"ref": LINK, "text": ""}) in effects
    assert Effect("publish", {"post": "post-3"}) in effects
    assert Effect("judge", {"question": "advice", "about": "post-3"}) in effects


def test_a_loader_line_follows_the_lane_owners_progress_and_clears_when_its_run_ends_without_an_answer() -> None:
    story = slack()
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    assert Effect("status", {"ref": LINK, "text": "Reading your message"}) in story.effects
    owner = "run-2"
    effects = story("run.alive", owner, progress="Reading the upload fix's CI log")
    assert Effect("status", {"ref": LINK, "text": "Reading the upload fix's CI log"}) in effects
    assert not [e for e in story("run.alive", owner, progress="Reading the upload fix's CI log") if e.kind == "status"]
    story("decide", "ask-1", doc=ASKED)
    effects = story("run.ended", owner, outcome="ok")
    assert [e for e in effects if e.kind == "status"] == [Effect("status", {"ref": LINK, "text": ""})]


def test_his_open_ask_shows_its_runs_last_step_until_a_new_run_takes_one_and_never_shows_a_title() -> None:
    story = slack()
    story("titled", "ask-1", title="Status Update: Missing Item", text="where is the upload fix?")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    assert [e.data["text"] for e in story.effects if e.kind == "status"] == ["Reading your message"]
    (first,) = story.state["ask-1"].wait.until
    story("run.alive", first, progress="Reading the upload fix's CI log")
    ask = story.state["ask-1"]
    assert ask.doing == "Reading the upload fix's CI log"
    fresh = story.state.put(replace(story.state[first], progress=None))
    assert note(fresh, ask) == "Reading the upload fix's CI log"


def test_a_deleted_ask_gets_no_reactions_or_loader_lines_even_while_its_lane_hears_the_delete() -> None:
    story = slack()
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    after = story("owner.deleted", LINK)
    assert story.state["ask-1"].deleted and not story.state["ask-1"].open
    assert after == []
    opened = story("run.ended", "run-2", outcome="ok")
    assert any(e.kind == "run.start" and e.data["events"] == [3] for e in opened)
    after += opened
    after += story("say", "ask-1", doc=SAID, done=True)
    after += story("judge.answered", "post-5", question="post")
    after += story("post.published", "post-5", ref=LINK.replace("100", "200"))
    after += story("run.ended", "run-4", outcome="ok")
    assert not [e for e in after if e.kind in ("react", "status")]

    other = LINK.replace("100", "300")
    said = story("owner.said", other, text="still on", channel="C1")
    assert Effect("react", {"ref": other, "emoji": "eyes"}) in said
    routed_other = story("judge.answered", "ask-9", question="route", lane="lane-a", channel="C1")
    assert Effect("status", {"ref": other, "text": "Reading your message"}) in routed_other
    story("say", "ask-9", doc=SAID, done=True)
    story("judge.answered", "post-11", question="post")
    done = story("post.published", "post-11", ref=LINK.replace("100", "400"))
    assert Effect("react", {"ref": other, "emoji": "white_check_mark"}) in done
    assert Effect("react", {"ref": other, "emoji": "eyes", "remove": True}) in done


def test_a_lane_run_marks_only_the_ask_whose_event_started_it_while_other_open_asks_keep_their_marks() -> None:
    story = Story()
    other, busy = LINK.replace("100", "200"), LINK.replace("100", "300")
    story("owner.said", other, text="add a README section", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story("run.ended", "run-2", outcome="ok")

    story("owner.said", busy, text="add titlecase", channel="C1")
    routed_busy = story("judge.answered", "ask-5", question="route", lane="lane-a", channel="C1")
    assert not [e for e in routed_busy if e.kind in ("react", "status") and e.data["ref"] == other]
    story("task", "ask-5", brief="add titlecase")
    story("run.ended", "run-6", outcome="ok")

    story("owner.said", LINK, text="add wordcount", channel="C1")
    routed_wc = story("judge.answered", "ask-9", question="route", lane="lane-a", channel="C1")
    assert not [e for e in routed_wc if e.kind in ("react", "status") and e.data["ref"] in (other, busy)]
    story("decide", "ask-9", doc=ASKED)
    story("run.ended", "run-10", outcome="ok")

    answered = story("decision.answered", "dec-11", answer="a")
    assert [e for e in answered if e.kind in ("react", "status")] == [
        Effect("status", {"ref": LINK, "text": "Reading your message"}),
    ]
    assert all("run-13" in story.state[id].wait.until for id in ("ask-1", "ask-5", "ask-9"))
    story("task", "ask-9", brief="add wordcount")
    story("run.ended", "run-13", outcome="ok")

    undone = story("decision.undone", "dec-11")
    assert [e for e in undone if e.kind in ("react", "status")] == [
        Effect("status", {"ref": LINK, "text": "Reading your message"}),
    ]
    assert all("run-16" in story.state[id].wait.until for id in ("ask-1", "ask-5", "ask-9"))
    stopped = story("task.stopped", "task-14", why="You undid your pick")
    assert [e for e in stopped if e.kind in ("react", "status")] == [
        Effect("react", {"ref": LINK, "emoji": "eyes"}),
        Effect("react", {"ref": LINK, "emoji": "construction", "remove": True}),
    ]
    finished = story("run.ended", "run-16", outcome="ok")
    assert [e for e in finished if e.kind in ("react", "status")] == [
        Effect("status", {"ref": LINK, "text": ""}),
    ]
    assert mark(story.state, story.state["ask-1"]) == "eyes"
    assert mark(story.state, story.state["ask-5"]) == "construction"


def test_his_reply_keeps_its_eyes_while_the_drive_waits_on_a_check_back() -> None:
    frame = json.loads((Path(__file__).parent / "fixtures/unacked-drive-reply.ndjson").read_text())
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel=frame["channel"])
    story("say", "store-v2", doc=SAID)
    story("judge.answered", f"post-{story.state.seq}", question="post")
    root = f"https://acme.slack.com/archives/{frame['channel']}/p{frame['thread_ts'].replace('.', '')}"
    story("post.published", f"post-{story.state.seq - 1}", ref=root)
    kind, subject, data = event_of(frame, "U0OWNER01")
    story(kind, subject, **data)
    ask = f"ask-{story.state.seq}"
    run = story.state["store-v2"].run
    story("task", ask, brief="Start the tooling research over once the facts are in", at=story.at + 3000)
    effects = story("run.ended", run, outcome="ok")
    removed = Effect("react", {"ref": frame["link"], "emoji": "eyes", "remove": True})
    assert removed not in effects


def test_loader_line_and_ask_progress_follow_live_task_runs_and_keep_step_across_silent_alive() -> None:
    from cc_unichat import web

    story = slack()
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="Fix upload retry")
    story("run.ended", "run-2", outcome="ok")
    assert note(story.state, story.state["ask-1"]) == ""

    effects = story("run.alive", "run-3", progress="Bash: uv run pytest")
    assert Effect("status", {"ref": LINK, "text": "Bash: uv run pytest"}) in effects
    assert web.project(story.state, 0.0)["asks"]["ask-1"]["progress"] == "Bash: uv run pytest"

    silent = story("run.alive", "run-3", offset=100)
    assert not [e for e in silent if e.kind == "status"]
    assert story.state["run-3"].progress == "Bash: uv run pytest"
    assert note(story.state, story.state["ask-1"]) == "Bash: uv run pytest"
    assert web.project(story.state, 0.0)["asks"]["ask-1"]["progress"] == "Bash: uv run pytest"

    story("task", "ask-1", brief="Verify retry logs")
    newer = story("run.alive", "run-7", progress="Read: upload.py")
    assert Effect("status", {"ref": LINK, "text": "Read: upload.py"}) in newer
    assert web.project(story.state, 0.0)["asks"]["ask-1"]["progress"] == "Read: upload.py"

    story("run.ended", "run-7", outcome="ok")
    assert note(story.state, story.state["ask-1"]) == "Bash: uv run pytest"


async def test_status_executor_is_latest_wins_per_ref_without_overlapping_subprocesses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    other = "https://acme.slack.com/archives/C1/p1800000000000200"
    active: dict[str, int] = {}
    max_active: dict[str, int] = {}
    seen: list[tuple[str, str]] = []
    first_started, release_first = asyncio.Event(), asyncio.Event()

    async def fake_cc_slack(*args: str, stdin: str | None = None) -> dict[str, str]:
        ref, text = args[2], args[4]
        active[ref] = active.get(ref, 0) + 1
        max_active[ref] = max(max_active.get(ref, 0), active[ref])
        seen.append((ref, text))
        try:
            if ref == LINK and text == "first":
                first_started.set()
                await release_first.wait()
        finally:
            active[ref] -= 1
        return {}

    monkeypatch.setattr(slack_mod, "cc_slack", fake_cc_slack)
    t1 = asyncio.create_task(marks.status("1.0", Effect("status", {"ref": LINK, "text": "first"}), State()))
    await first_started.wait()
    t2 = asyncio.create_task(marks.status("2.0", Effect("status", {"ref": LINK, "text": "stale"}), State()))
    t3 = asyncio.create_task(marks.status("3.0", Effect("status", {"ref": LINK, "text": "latest"}), State()))
    t_other = asyncio.create_task(marks.status("4.0", Effect("status", {"ref": other, "text": "other"}), State()))
    assert await asyncio.wait_for(t_other, 0.5) == ("status.shown", other, {"text": "other"})
    assert active[LINK] == 1
    release_first.set()
    r1, r2, r3 = await asyncio.wait_for(asyncio.gather(t1, t2, t3), 0.5)
    assert max_active[LINK] == 1
    assert r1 == ("status.shown", LINK, {"text": "first"})
    assert r2 is None
    assert r3 == ("status.shown", LINK, {"text": "latest"})
    assert [text for ref, text in seen if ref == LINK] == ["first", "latest"]
