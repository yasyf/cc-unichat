from __future__ import annotations

import asyncio
import json
from collections import defaultdict
from pathlib import Path

import pytest

from cc_unichat import marks, reduce
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.intake import event_of
from cc_unichat.log import Log
from cc_unichat.marks import mark
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subjects, Task, Wait, until
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import ASKED, SAID, Story, routed
from tests.walk import walk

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
    assert [e for e in undone if e.kind in ("react", "status")] == []
    assert all("run-16" in story.state[id].wait.until for id in ("ask-1", "ask-5", "ask-9"))
    stopped = story("task.stopped", "task-14", why="You undid your pick")
    assert [e for e in stopped if e.kind in ("react", "status")] == [
        Effect("react", {"ref": LINK, "emoji": "eyes"}),
        Effect("react", {"ref": LINK, "emoji": "construction", "remove": True}),
        Effect("status", {"ref": LINK, "text": "Reading your message"}),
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


def test_his_loader_line_names_the_work_and_holds_while_a_job_prints_rec_lines() -> None:
    story = slack()
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("run.alive", "run-2", progress="Bash: gh pr view 553")
    story("task", "ask-1", brief="Time CDN loads per arm in a browser")
    story("titled", "task-4", title="CDN reliability browser loads")
    (run,) = story.state["task-4"].wait.until
    for r, arm in ((28, "jsdelivr"), (29, "cdnjs(partial)"), (29, "fastly.jsdelivr")):
        story("run.alive", run, progress=f'REC {{"r": {r}, "arm": "{arm}", "ok": true, "ms": 721, "req": 66}}')
    assert [e.data["text"] for e in story.effects if e.kind == "status"] == [
        "Reading your message",
        "Working on it",
        "Working on: CDN reliability browser loads",
    ]


def walked(state: State) -> dict[tuple[str, str], frozenset[str]]:
    ties: defaultdict[tuple[str, str], set[str]] = defaultdict(set)
    for s in state.subjects.values():
        if isinstance(s, Ask | Task) and s.open:
            for i in s.wait.until:
                ties["wait", i].add(s.id)
            ties[("ask", s.ask) if isinstance(s, Task) else ("source", s.source)].add(s.id)
        if isinstance(s, Post) and s.done and s.ref:
            ties["reply", s.about].add(s.id)
    return {k: frozenset(v) for k, v in ties.items()}


def test_marks_read_only_the_asks_an_event_reaches_and_show_what_reading_every_ask_shows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    compared: list[Effect] = []

    def both(before: State, after: State, event: Event, effects: list[Effect]) -> reduce.Result:
        mark_links = {k: set(v) for k, v in after.subjects.links.items() if k[0] in {"wait", "ask", "source", "reply"}}
        assert mark_links == walked(after), event
        assert after.subjects.links == Subjects(dict(after.subjects)).links, event
        got = marks.marked(before, after, event, effects)
        with monkeypatch.context() as every:
            every.setattr(marks, "near", lambda state, _: (a.id for a in state.of(Ask)))
            want = marks.marked(before, after, event, effects)
        assert got[1] == want[1] and list(got[0].subjects.items()) == list(want[0].subjects.items()), event
        compared.extend(got[1][: len(got[1]) - len(effects)])
        return got

    monkeypatch.setattr(reduce, "AFTER", [both if f is marks.marked else f for f in reduce.AFTER])
    for seed in range(40):
        for _ in walk(seed, 60):
            pass
    assert {e.kind for e in compared} == {"react", "status"}


def test_a_title_update_marks_its_ask_without_reading_the_history_beside_it(monkeypatch: pytest.MonkeyPatch) -> None:
    story = slack()
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="Fix upload retry")
    story("run.ended", "run-2", outcome="ok")
    old = [Ask(id=f"ask-h{i}", wait=OWNER, words="old", source=f"{LINK}{i}", lane="lane-b") for i in range(2000)]
    done = [Task(id=f"task-h{i}", wait=None, ask=f"ask-h{i}", lane="lane-b", brief="old") for i in range(2000)]
    before = story.state.put(*old, *done)
    event = Event(before.seq + 1, story.at, "titled", "task-3", {"title": "Fix upload retry"})
    after, _ = reduce.HANDLERS["titled"](before, event)

    monkeypatch.setattr(State, "of", lambda *_: pytest.fail("marks read every subject"))
    later, effects = marks.marked(before, after, event, [])
    assert effects == [Effect("status", {"ref": LINK, "text": "Working on: Fix upload retry"})]
    assert later is after and later["ask-h7"] is before["ask-h7"]


@pytest.mark.anyio
async def test_mark_ignores_finished_task_referenced_by_ask_during_result_submission(tmp_path: Path) -> None:
    reacted: list[dict[str, object]] = []

    async def finish(id: str, effect: Effect, state: State) -> Outcome:
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    async def record_react(id: str, effect: Effect, state: State) -> Outcome:
        reacted.append(dict(effect.data))
        return None

    daemon = Daemon(Log(tmp_path / "log.db"), {"run.follow": finish, "react": record_react}, now=lambda: 100.0)
    due = Wait(deadline=1e12)
    daemon.finish(
        State().put(
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Ask(
                id="ask-1",
                wait=until("task-2", "task-3", "task-4", "dec-1"),
                words="work",
                source="C1/1.0",
                lane="lane-a",
            ),
            Decision(id="dec-1", wait=Wait(owner=True, deadline=1e12), ask="ask-1", lane="lane-a", doc={}),
            Run(id="run-caller", wait=due, role="operator", about="lane-a", lane="lane-a", host="local"),
            Task(
                id="task-2",
                wait=until("run-2"),
                ask="ask-1",
                lane="lane-a",
                brief="job 1",
                needs={"follow": "run-caller"},
            ),
            Run(id="run-2", wait=due, role="builder", about="task-2", lane="lane-a", host="local"),
            Task(
                id="task-3",
                wait=until("run-3"),
                ask="ask-1",
                lane="lane-a",
                brief="job 2",
                needs={"follow": "run-caller"},
            ),
            Run(id="run-3", wait=due, role="builder", about="task-3", lane="lane-a", host="local"),
            Task(id="task-4", wait=until("dec-1"), ask="ask-1", lane="lane-a", brief="blocked", after=("dec-1",)),
        )
    )
    try:
        await daemon.execute("1.0", Effect("run.follow", {"run": "run-2", "stream": "", "offset": 0}))
        assert daemon.state["task-2"].wait is None and daemon.state["task-2"].outcome == "ok"
        assert "task-2" in daemon.state["ask-1"].wait.until
        assert mark(daemon.state, daemon.state["ask-1"]) == "construction"
        assert reacted == []

        await daemon.execute("2.0", Effect("run.follow", {"run": "run-3", "stream": "", "offset": 0}))
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert daemon.state["task-3"].wait is None and daemon.state["task-3"].outcome == "ok"
        assert {"task-2", "task-3"} <= daemon.state["ask-1"].wait.until
        assert mark(daemon.state, daemon.state["ask-1"]) == "eyes"
        assert len(reacted) == 2
        assert {"ref": "C1/1.0", "emoji": "eyes"} in reacted
        assert {"ref": "C1/1.0", "emoji": "construction", "remove": True} in reacted
    finally:
        for t in list(daemon.running):
            t.cancel()
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()
