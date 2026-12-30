from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import intake
from cc_unichat.daemon import Daemon, Drives
from cc_unichat.effects import Outcome
from cc_unichat.intake import CCU, REDELIVERY, TRANSPORT, Follower, Heard, event_of, mailboxes, reading, subscriber
from cc_unichat.log import DriveLog
from cc_unichat.model import OWNER as WAIT_OWNER
from cc_unichat.model import Ask, Decision, Effect, Event, Lane, Run, State, Subjects, Task, Wait
from tests.test_reduce import Story

OWNER = "U1"
LINK = "https://acme.slack.com/archives/C1/p1000000"
CARD = "https://acme.slack.com/archives/C1/p9000000?thread_ts=1.000000&cid=C1"
DOC = {"blocks": [{"kind": "text", "text": "Merge #41 now?"}]}
WROTE = json.dumps({"id": "dec-3", "label": "Merge after the freeze", "q": "Merge #41 now?", "o": ["Merge", "Hold"]})
FIXTURE = Path(__file__).parent / "fixtures/cc-slack-transport.ndjson"


def frame(kind: str, link: str = LINK, **fields: Any) -> dict[str, Any]:
    return {"id": f"{kind}:{fields}", "kind": kind, "user": OWNER, "channel": "C1", "ts": "1.0", "link": link, **fields}


def tapped(action: str, value: str = "") -> dict[str, Any]:
    return frame("tap", CARD, ts="9.0", action_id=action, value=value)


FRAMES = {
    "answer": tapped("ccu:dec-3:0", "Merge"),
    "wrote": tapped("ccu:wrote:dec-3", WROTE),
    "undo": tapped("ccu:dec-3:undo"),
    "explain": tapped("ccu:explain:dec-3"),
    "edit": frame("edit", text="ship it today", previous="ship it"),
    "delete": frame("delete", previous="ship it"),
    "reaction": frame("reaction", reaction="thumbsup", added=True),
}


def told(story: Story, name: str) -> list[Effect]:
    kind, subject, data = event_of(FRAMES[name], OWNER)
    return story(kind, subject, **data)


def decided() -> Story:
    story = Story()
    story("owner.said", LINK, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=DOC)
    return story


def test_every_tap_kind_an_edit_a_delete_and_a_reaction_become_events() -> None:
    kinds = {name: event_of(f, OWNER)[:2] for name, f in FRAMES.items()}
    assert kinds == {
        "answer": ("decision.answered", "dec-3"),
        "wrote": ("decision.answered", "dec-3"),
        "undo": ("decision.undone", "dec-3"),
        "explain": ("decision.explain", "dec-3"),
        "edit": ("owner.edited", LINK),
        "delete": ("owner.deleted", LINK),
        "reaction": ("owner.reacted", LINK),
    }
    assert event_of(FRAMES["answer"], OWNER)[2]["answer"] == "Merge"
    assert event_of(FRAMES["wrote"], OWNER)[2]["answer"] == "Merge after the freeze"
    drawn = event_of(tapped("ccu:dec-3:0", json.dumps({"label": "Merge", "head": "1" * 40})), OWNER)[2]
    assert (drawn["answer"], drawn["head"]) == ("Merge", "1" * 40)
    assert event_of(frame("message", text="ship it"), OWNER)[:2] == ("owner.said", LINK)
    assert event_of(tapped("cc-slack-card:opt:0", "Ship it"), OWNER) is None
    assert event_of(tapped("ccu:open:https://github.com/acme/app/pull/41"), OWNER) is None


def test_wrote_takes_the_raw_decision_id_without_decoding_it_again() -> None:
    for raw_id in ("yasyf/repo_20#2@50397c0", "yasyf/repo_ff#2@50397c0", "yasyf/my_repo:v2#99@50397c0"):
        payload = json.dumps({"id": raw_id, "label": "Ship tomorrow", "head": "1" * 40})
        kind, subject, data = event_of(tapped(f"ccu:wrote:{raw_id}", payload), OWNER)
        assert (kind, subject, data["answer"], data["head"]) == ("decision.answered", raw_id, "Ship tomorrow", "1" * 40)


def test_a_teammates_message_is_kept_as_theirs_and_opens_no_ask() -> None:
    story = Story()
    kind, subject, data = event_of(frame("message", text="is the deploy done?", user="U2"), OWNER)
    assert (kind, data["user"]) == ("person.said", "U2")
    assert story(kind, subject, **data) == []
    assert not any(isinstance(s, Ask) for s in story.state.subjects.values())
    kind, subject, data = event_of(frame("message", LINK.replace("p1", "p2"), text="ship it"), OWNER)
    assert (kind, data["user"]) == ("owner.said", OWNER)


def test_a_teammates_tap_edit_delete_or_reaction_is_dropped_before_it_becomes_an_event() -> None:
    assert {name: event_of(sent | {"user": "U2"}, OWNER) for name, sent in FRAMES.items()} == dict.fromkeys(FRAMES)


def test_cc_slacks_encoding_of_each_event_reads_as_the_same_event() -> None:
    frames = [json.loads(line) for line in FIXTURE.read_text().splitlines()]
    assert [event_of(f, "U0123ABCDE") and event_of(f, "U0123ABCDE")[0] for f in frames] == [
        "owner.said",
        "owner.said",
        "decision.answered",
        "decision.undone",
        "decision.answered",
        "owner.edited",
        "owner.deleted",
        "owner.reacted",
        "owner.reacted",
    ]
    owner = "U0123ABCDE"
    assert event_of(frames[1], owner)[2]["text"] == ""
    assert event_of(frames[4], owner)[2]["answer"] == "Merge after the freeze"
    assert event_of(frames[8], owner)[2]["added"] is False
    assert {event_of(f, owner)[2]["user"] for f in frames} == {owner}
    assert event_of(frames[0], "U0SOMEONE")[0] == "person.said"


def test_opening_the_other_form_answers_nothing_and_the_card_keeps_its_buttons() -> None:
    story = decided()
    assert event_of(tapped("ccu:other:dec-3", WROTE), OWNER) is None
    assert story.state["dec-3"].open
    told(story, "wrote")
    assert story.state["dec-3"].answer == "Merge after the freeze"


def test_a_written_answer_redraws_every_post_about_the_decision_as_a_tap_does() -> None:
    drawn = []
    for name in ("answer", "wrote"):
        story = decided()
        story("say", "dec-3", doc={"blocks": [{"kind": "text", "text": "the card again, in the thread"}]})
        story("judge.answered", "post-4", question="post")
        effects = told(story, name)
        drawn.append(sorted(e.data["post"] for e in effects if e.kind == "publish"))
        assert not story.state["dec-3"].open
    assert drawn[0] == drawn[1] == ["post-3", "post-4"]


@pytest.mark.parametrize("name", sorted(FRAMES))
def test_a_frame_delivered_twice_makes_one_events_worth_of_state(name: str) -> None:
    story = decided()
    if name == "undo":
        told(story, "answer")
    told(story, name)
    once = dict(story.state.subjects)
    assert told(story, name) == []
    assert dict(story.state.subjects) == once
    assert story.state.defects == {}


def test_a_heard_frame_is_forgotten_once_no_redelivery_can_bring_it_back() -> None:
    story = decided()
    told(story, "reaction")
    [kept] = [h.id for h in story.state.of(Heard)]
    story.at += REDELIVERY - 1
    told(story, "edit")
    assert kept in story.state.subjects
    story.at += 2
    told(story, "answer")
    assert kept not in story.state.subjects and len(list(story.state.of(Heard))) == 2


def test_an_edit_rewords_the_ask_and_tells_its_lane_and_a_delete_closes_it() -> None:
    story = decided()
    story("run.ended", "run-2", outcome="ok")
    told(story, "edit")
    assert story.state["ask-1"].words == "ship it today"
    assert story.state["lane-a"].run is not None
    told(story, "delete")
    assert not story.state["ask-1"].open


def test_an_owner_reaction_on_a_lanes_post_is_only_logged() -> None:
    story = decided()
    story("run.ended", "run-2", outcome="ok")
    story("post.published", "post-3", ref=CARD)
    kind, subject, data = event_of(frame("reaction", CARD, reaction="thumbsup", added=True), OWNER)
    assert story(kind, subject, **data) == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()


def test_a_deleted_ask_ignores_later_edits_and_reactions_and_gets_no_marks() -> None:
    story = decided()
    story("run.ended", "run-2", outcome="ok")
    deleted = told(story, "delete")
    assert story.state["ask-1"].deleted and not story.state["ask-1"].open
    assert [e.kind for e in deleted] == ["run.start"]
    assert story("run.ended", "run-5", outcome="ok") == []
    before = {k: v for k, v in story.state.subjects.items() if not isinstance(v, Heard)}
    assert told(story, "edit") == []
    assert told(story, "reaction") == []
    assert story.state["ask-1"].words == "ship it"
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert {k: v for k, v in story.state.subjects.items() if not isinstance(v, Heard)} == before


def test_deleting_a_closed_ask_records_the_delete_without_waking_its_lane() -> None:
    story = decided()
    story("run.ended", "run-2", outcome="ok")
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "done"}]}, done=True)
    story("judge.answered", "post-5", question="post")
    story("post.published", "post-5", ref=CARD)
    assert not story.state["ask-1"].open
    assert told(story, "delete") == []
    assert story.state["ask-1"].deleted
    assert story.state["lane-a"].run is None
    assert told(story, "edit") == []
    assert told(story, "reaction") == []


def test_a_lost_subscription_is_state_and_a_deadline_retries_it() -> None:
    story = Story()
    assert story("transport.start", TRANSPORT) == [Effect("subscribe", {"attempt": 1})]
    assert story("transport.start", TRANSPORT) == []
    story("transport.up", TRANSPORT, attempt=1)
    assert not story.state[TRANSPORT].open
    story.at = 100.0
    story("transport.lost", TRANSPORT, attempt=1, error="ConnectionRefusedError()")
    lost = story.state[TRANSPORT]
    assert (lost.error, lost.lost, lost.wait.deadline) == ("ConnectionRefusedError()", 100.0, 101.0)
    story.at = 101.0
    assert story("deadline.fired", TRANSPORT, deadline=101.0) == [Effect("subscribe", {"attempt": 2})]
    story("transport.lost", TRANSPORT, attempt=2, error="ConnectionRefusedError()")
    assert (story.state[TRANSPORT].tries, story.state[TRANSPORT].wait.deadline, story.state[TRANSPORT].lost) == (
        2,
        103.0,
        100.0,
    )
    story("transport.up", TRANSPORT, attempt=3)
    assert story.state[TRANSPORT].open
    story.at = 103.0
    story("deadline.fired", TRANSPORT, deadline=103.0)
    story("transport.up", TRANSPORT, attempt=3)
    assert story.state[TRANSPORT].error is None and not story.state[TRANSPORT].open
    story.at = 104.0
    story("transport.lost", TRANSPORT, attempt=3, error="EOF")
    assert story.state[TRANSPORT].wait.deadline == 108.0


def test_a_stale_attempt_cannot_reopen_a_live_subscription() -> None:
    story = Story()
    story("transport.start", TRANSPORT)
    story.at = 40.0
    story("deadline.fired", TRANSPORT, deadline=30.0)
    story("transport.up", TRANSPORT, attempt=2)
    story("transport.lost", TRANSPORT, attempt=1, error="replaced by a newer subscriber")
    assert not story.state[TRANSPORT].open and story.state[TRANSPORT].attempt == 2


def test_a_long_healthy_subscription_retries_fast_when_it_drops() -> None:
    story = Story()
    story("transport.start", TRANSPORT)
    for attempt in (1, 2, 3):
        story("transport.up", TRANSPORT, attempt=attempt)
        story("transport.lost", TRANSPORT, attempt=attempt, error="EOF")
        story("deadline.fired", TRANSPORT, deadline=story.state[TRANSPORT].wait.deadline)
    story("transport.up", TRANSPORT, attempt=4)
    story.at = 1000.0
    story("transport.lost", TRANSPORT, attempt=4, error="EOF")
    assert story.state[TRANSPORT].wait.deadline == 1001.0


class SlackSide:
    def __init__(self, path: Path, frames: list[dict[str, Any]]) -> None:
        self.path, self.frames, self.acked = path, frames, asyncio.Event()
        self.acks: list[str] = []
        self.daemon: Daemon | None = None

    async def serve(self) -> asyncio.Server:
        return await asyncio.start_unix_server(self.handle, self.path)

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        assert json.loads(await reader.readline()) == {"op": "subscribe"}
        writer.write(b'{"ok":true}\n')
        for sent in [f for f in self.frames if f["id"] not in self.acks]:
            writer.write(json.dumps(sent).encode() + b"\n")
            ack = json.loads(await reader.readline())["ack"]
            assert any(e.data.get("frame") == ack for e in self.daemon.log.events()) or event_of(sent, OWNER) is None
            self.acks.append(ack)
        self.acked.set()
        await reader.readline()


async def finished(id: str, effect: Effect, state: State) -> Outcome:
    return "run.ended", effect.data["run"], {"outcome": "ok"}


async def titled(id: str, effect: Effect, state: State) -> Outcome:
    return "titled", effect.data["about"], {"title": effect.data["text"][:40]}


async def noop(id: str, effect: Effect, state: State) -> Outcome:
    return None


def started(store: DriveLog, path: Path, **executors: Any) -> tuple[Drives, Daemon]:
    table: dict[str, Any] = {"run.start": finished, "title": titled, "hear": noop, **executors}
    drives = Drives(store, table)
    table["subscribe"] = subscriber(drives, OWNER, path)
    return drives, drives.open("drive-a")


async def drained(daemon: Daemon) -> None:
    while pending := [task for task in daemon.running if not task.done()]:
        await asyncio.gather(*pending)


async def stop(drives: Drives) -> None:
    await drives.close()
    drives.store.db.close()


@pytest.mark.anyio
async def test_taps_edits_deletes_and_reactions_arrive_with_no_session_and_are_acked_after_submit(
    tmp_path: Path,
) -> None:
    slack = SlackSide(tmp_path / "t.sock", [*FRAMES.values(), tapped("cc-slack-card:opt:0", "foreign")])
    server = await slack.serve()
    store = DriveLog(tmp_path / "log.db")
    store.of("drive-a").persist(State(), State().put(Lane(id="lane-a", wait=None, channel="C1")), {}, full=True)
    drives, daemon = started(store, slack.path)
    slack.daemon = daemon
    try:
        daemon.submit("transport.start", TRANSPORT, {})
        await asyncio.wait_for(slack.acked.wait(), 5)
        assert slack.acks == [f["id"] for f in slack.frames]
        kinds = [e.kind for e in daemon.log.events()]
        assert kinds[:2] == ["transport.start", "transport.up"]
        for kind in ("decision.answered", "decision.undone", "decision.explain", "owner.edited", "owner.deleted"):
            assert kind in kinds
        assert "owner.reacted" in kinds
    finally:
        await stop(drives)
        server.close()


@pytest.mark.anyio
async def test_a_tap_sent_while_the_daemon_is_down_is_answered_after_restart(tmp_path: Path) -> None:
    path = tmp_path / "t.sock"

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}

    async def react(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data["ref"], {"emoji": effect.data["emoji"]}

    async def publish(id: str, effect: Effect, state: State) -> Outcome:
        return "post.published", effect.data["post"], {"ref": CARD, "drawn": "d"}

    async def owner(id: str, effect: Effect, state: State) -> Outcome:
        if not any(first.state.of(Decision)):
            first.submit("decide", "ask-1", {"doc": DOC})
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    fakes = {"judge": judge, "react": react, "publish": publish}
    drives1, first = started(DriveLog(tmp_path / "log.db"), path, **fakes, **{"run.start": owner})
    try:
        first.submit("owner.said", LINK, {"text": "merge #41?"})
        await drained(first)
        first.submit("transport.start", TRANSPORT, {})
        await drained(first)
        decision = next(first.state.of(Decision)).id
        assert first.state[TRANSPORT].open and first.state[decision].open
    finally:
        await stop(drives1)

    slack = SlackSide(path, [tapped(f"ccu:{decision}:0", "Merge")])
    server = await slack.serve()
    drives2, second = started(DriveLog(tmp_path / "log.db"), path, **fakes)
    slack.daemon = second
    try:
        drives2.resume()
        await asyncio.wait_for(slack.acked.wait(), 5)
        assert second.state[decision].answer == "Merge"
        assert not second.state[TRANSPORT].open
    finally:
        await stop(drives2)
        server.close()


def test_the_transport_is_told_every_lane_channel_once_it_is_up_and_whenever_the_set_changes() -> None:
    story = decided()
    assert story("lane.configured", "lane-b", channel="C2") == []
    story("transport.start", TRANSPORT)
    assert story("transport.up", TRANSPORT, attempt=1) == [Effect("hear", {"channels": ["C1", "C2"]})]
    assert story("lane.configured", "lane-a", model="fable") == []
    assert story("lane.configured", "lane-c", channel="C3") == [Effect("hear", {"channels": ["C1", "C2", "C3"]})]


def test_a_tap_that_moves_a_decision_ticks_its_card_and_an_undo_takes_the_tick_back() -> None:
    story = decided()
    tick = {"ref": CARD, "emoji": "white_check_mark"}
    assert told(story, "answer") == [Effect("publish", {"post": "post-3"}), Effect("react", tick)]
    assert told(story, "undo") == [Effect("publish", {"post": "post-3"}), Effect("react", tick | {"remove": True})]
    assert told(story, "undo") == []


def test_mailboxes_and_reading_bound_to_relevant_changes_without_history_walks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    filler = [
        *(
            Ask(id=f"ask-old-{i}", wait=None, lane="lane-a", words=f"old {i}", source=f"C1/{i}.0", mail=f"ccu-old-{i}")
            for i in range(60)
        ),
        *(
            Task(id=f"task-old-{i}", wait=None, ask=f"ask-old-{i}", lane="lane-a", brief="old", outcome="ok")
            for i in range(60)
        ),
        *(
            Run(id=f"run-old-{i}", wait=None, role="builder", about=f"task-old-{i}", lane="lane-a", outcome="ok")
            for i in range(60)
        ),
    ]
    base = State().put(
        *filler,
        Follower(id=CCU, wait=None, attempt=1, up=1.0),
        Lane(id="lane-a", wait=WAIT_OWNER, channel="C1"),
        Ask(id="ask-open", wait=WAIT_OWNER, lane="lane-a", words="drive", source="C1/99.0", mail="ccu-ask-open"),
    )
    assert base.subjects.links == Subjects(dict(base.subjects)).links

    def fail_scan(*_: Any, **__: Any) -> Any:
        raise AssertionError("unrelated history traversed")

    monkeypatch.setattr(State, "of", fail_scan)
    monkeypatch.setattr(Subjects, "values", fail_scan)

    assert mailboxes(base) == ["lane-a@ccu", "lane-a@ccu-ask-open"]

    # Adding/dropping a non-mailbox subject (e.g. a new Run) changes len(subjects) without calling mailboxes() at all.
    called: list[int] = []
    real_mailboxes = intake.mailboxes
    monkeypatch.setattr(intake, "mailboxes", lambda s: (called.append(1), real_mailboxes(s))[1])

    added_run = base.put(Run(id="run-new", wait=Wait(deadline=10.0), role="builder", about="task-1", lane="lane-a"))
    s1, eff1 = reading(base, added_run, Event(200, 2.0, "run.ended", "run-old-1", {}), [])
    assert s1 is added_run and eff1 == [] and called == []

    # Adding a new Lane triggers cci.reads via snapshot links without scanning unrelated history.
    added_lane = base.put(Lane(id="lane-b", wait=WAIT_OWNER, channel="C2"))
    _, eff2 = reading(base, added_lane, Event(201, 3.0, "lane.configured", "lane-b", {}), [])
    assert eff2 == [
        Effect("cci.follow", {"drive": "ccu-ask-open", "attempt": 1}),
        Effect("cci.reads", {"lanes": ["lane-a@ccu", "lane-a@ccu-ask-open", "lane-b@ccu"]}),
    ]
    assert added_lane.subjects.links == Subjects(dict(added_lane.subjects)).links
