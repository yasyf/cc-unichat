from __future__ import annotations

import asyncio
import json
import os
from dataclasses import replace
from pathlib import Path

import pytest

from cc_unichat import cci, intake, run, speak, webhook
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Post, State, Wait
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_changes import H1, H2, PR, built
from tests.test_reduce import Story
from tests.test_webhook import Recorder


def record(topic: str, outcome: str, attrs: dict[str, str], prs: tuple[str, ...] = (PR,)) -> dict:
    fields = {"attrs": attrs, "outcome": outcome, "commit": H2}
    return {"id": f"github:{topic}", "drive": "github", "topic": topic, "refs": {"prs": list(prs)}, "fields": fields}


def test_each_github_record_becomes_the_facts_a_webhook_delivery_would() -> None:
    pushed = record("pull_request", "synchronize", {"base": "main", "branch": "fix"})
    assert cci.github(pushed) == (
        "o/r",
        {"guid": "github:pull_request", "event": "pull_request", "numbers": [7], "action": "synchronize"}
        | {"head": H2, "state": "open", "base": "main", "branch": "fix"},
    )
    opened = {**record("pull_request", "opened", {"base": "main", "branch": "fix"}), "body": {"body": "## Context"}}
    assert cci.github(opened)[1]["body"] == "## Context"
    assert cci.github(record("pull_request", "merged", {"base": "main", "branch": "fix"}))[1]["state"] == "merged"
    review = cci.github(record("review", "changes_requested", {"reviewer": "bot"}))
    assert review[1]["review"] == {"login": "bot", "state": "CHANGES_REQUESTED", "head": H2}
    status = cci.github(record("check", "failure", {"check": "buildkite/test", "repo": "o/r"}, prs=()))
    assert status == (
        "o/r",
        {"guid": "github:check", "event": "check_run", "numbers": [], "head": H2}
        | {"check": {"buildkite/test": "failure"}},
    )
    assert cci.github(record("push", "pushed", {"repo": "o/r", "branch": "main"}, prs=())) is None
    assert cci.github(record("check", "completed", {"check": "pr-events", "repo": "o/r"})) is None


def test_a_record_reaches_only_a_change_it_names_and_a_pull_record_moves_its_head() -> None:
    story = built()
    daemon = Recorder(story.state)
    cci.take(daemon, record("pull_request", "synchronize", {"base": "main", "branch": "fix"}, prs=("o/r#8",)))
    assert daemon.submitted == []
    cci.take(daemon, record("pull_request", "synchronize", {"base": "main", "branch": "fix"}))
    kind, subject, data = daemon.submitted[0]
    story(kind, subject, **data)
    assert (kind, subject) == ("github", "o/r") and story.state[PR].head == H2
    assert story.state[PR].title == "fix: the flake"


def test_a_trunk_ejection_of_a_queued_change_is_a_failed_landing_at_its_queued_head() -> None:
    state = built().state
    ejected = {"drive": "trunk", "refs": {"prs": [PR]}, "text": f"{PR} failed in Trunk's merge queue: CONFLICT"}
    daemon = Recorder(state)
    cci.take(daemon, ejected)
    assert daemon.submitted == []
    daemon = Recorder(state.put(replace(state[PR], queued=H1)))
    cci.take(daemon, ejected)
    assert daemon.submitted == [("change.landing", PR, {"head": H1, "error": ejected["text"]})]


def test_the_daemon_follows_each_drive_a_loaded_repo_names(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"follow": ["github", "trunk"]}))
    monkeypatch.setitem(REPOS, "o/s", Repo("o/s", {}))
    assert cci.drives() == {"github", "trunk", "ccu"}
    assert cci.DRIVES["trunk"] == ("ejected",)


def test_a_lost_stream_waits_on_a_deadline_in_state_and_reconnects_when_it_fires() -> None:
    story = Story()
    assert story("cci.start", "cci:github") == [Effect("cci.follow", {"drive": "github", "attempt": 1})]
    assert story("cci.start", "cci:github") == []
    story("cci.up", "cci:github", attempt=1)
    assert not story.state["cci:github"].open
    story.at = 5.0
    story("cci.lost", "cci:github", attempt=1, error="the stream ended")
    assert story.state["cci:github"].wait == Wait(deadline=6.0)
    story.at = 6.0
    effects = story("deadline.fired", "cci:github", deadline=6.0)
    assert effects == [Effect("cci.follow", {"drive": "github", "attempt": 2})]
    story("cci.lost", "cci:github", attempt=1, error="late")
    assert story.state["cci:github"].wait == Wait(deadline=6.0 + intake.LEASE)
    story("cci.unread", "cci:github", error="KeyError('fields')")
    assert story.state.defects["cci.unread"] == 1


async def served(lines: list[bytes], requests: list[str] | None = None) -> tuple[asyncio.Server, int]:
    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = await reader.readuntil(b"\r\n\r\n")
        if requests is not None:
            requests.append(head.split(b"\r\n", 1)[0].decode())
        writer.write(b"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\n\r\n" + b"".join(lines))
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(answer, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()[1]


@pytest.mark.anyio
async def test_a_malformed_record_is_tallied_and_skipped_and_the_streams_end_is_an_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    good = record("pull_request", "synchronize", {"base": "main", "branch": "fix"}) | {"body": {"body": "x" * 100_000}}
    lines = [b"data: {not json\n", b'data: {"drive": "github"}\n', f"data: {json.dumps(good)}\n".encode()]
    server, port = await served(lines)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", port))
    daemon = Recorder(built().state)
    outcome = await cci.follower(daemon)("1.0", Effect("cci.follow", {"drive": "github", "attempt": 3}), daemon.state)
    assert outcome == ("cci.lost", "cci:github", {"attempt": 3, "error": "the stream ended"})
    kinds = [kind for kind, _, _ in daemon.submitted]
    assert kinds == ["cci.up", "github.missed", "cci.unread", "cci.unread", "github"]
    assert len(daemon.submitted[-1][2]["body"]) == 100_000
    server.close()
    await server.wait_closed()
    outcome = await cci.follower(daemon)("2.0", Effect("cci.follow", {"drive": "github", "attempt": 4}), daemon.state)
    assert outcome[:2] == ("cci.lost", "cci:github") and outcome[2]["attempt"] == 4


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("follow", "reconnected"),
    [(["github", "trunk"], 2), (["trunk"], 1), ([], 1)],
    ids=["cci-github-and-trunk", "cci-trunk-only", "webhook-only"],
)
async def test_a_start_and_each_cci_reconnect_read_the_live_changes_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, follow: list[str], reconnected: int
) -> None:
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"follow": follow}))
    server, port = await served([])
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", port))
    daemon = Recorder(built().state)
    listening = await webhook.listen(daemon, webhook.secret(tmp_path), port=0)
    for attempt, reads in ((1, 1), (2, reconnected)):
        for drive in sorted(cci.drives()):
            await cci.follower(daemon)("1.0", Effect("cci.follow", {"drive": drive, "attempt": attempt}), daemon.state)
        missed = [(kind, subject) for kind, subject, _ in daemon.submitted if kind == "github.missed"]
        assert missed == [("github.missed", "github")] * reads
    listening.close()
    server.close()
    await asyncio.gather(listening.wait_closed(), server.wait_closed())


@pytest.mark.anyio
async def test_ccu_drive_delivers_any_kind_dedupes_by_cursor_and_reconnects_with_since(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("cci.start", "cci:ccu")
    story("lane.configured", "lane-a", channel="C1")
    story("lane.configured", "lane-b", channel="C2")
    record_any = {
        "drive": "ccu",
        "kind": "answer",
        "lane": "cursor-local",
        "text": "ready",
        "seq": 42,
        "id": "rec-42",
        "re": 40,
        "topic": "pr-review",
        "refs": {"prs": ["o/r#7"]},
        "to": ["lane-a", "lane-missing", "lane-a", "lane-b"],
        "extra": "dropped",
    }
    empty_daemon = Recorder(Story().state)
    cci.take(empty_daemon, record_any)
    expected_envelope = {
        "kind": "answer",
        "lane": "cursor-local",
        "text": "ready",
        "seq": 42,
        "id": "rec-42",
        "re": 40,
        "topic": "pr-review",
        "refs": {"prs": ["o/r#7"]},
        "to": ["lane-a", "lane-missing", "lane-a", "lane-b"],
    }
    assert empty_daemon.submitted == [("cci.record", "cci:ccu", expected_envelope)]

    kind, subject, data = empty_daemon.submitted[0]
    woke = story(kind, subject, **data)
    assert sorted(e.data["lane"] for e in woke if e.kind == "run.start") == ["lane-a", "lane-b"]
    assert story.state["cci:ccu"].cursor == 42

    for lane_id in ("lane-a", "lane-b"):
        run_id = story.state[lane_id].run
        story("run.ended", run_id, outcome="ok")

    assert story("cci.record", "cci:ccu", **data) == []
    assert story("cci.record", "cci:ccu", **{**data, "seq": 41}) == []
    assert story.state["lane-a"].pending == () and story.state["lane-a"].held == ()
    assert story.state["lane-b"].pending == () and story.state["lane-b"].held == ()

    custom = {**record_any, "kind": "custom.note", "seq": 43, "to": ["lane-a"]}
    custom_daemon = Recorder(Story().state)
    cci.take(custom_daemon, custom)
    woke_custom = story(*custom_daemon.submitted[0][:2], **custom_daemon.submitted[0][2])
    assert [e.data["lane"] for e in woke_custom if e.kind == "run.start"] == ["lane-a"]
    assert story.state["cci:ccu"].cursor == 43

    first_requests: list[str] = []
    fresh = Story()
    fresh("budget.configured", BUDGET, **DEFAULT)
    fresh("cci.start", "cci:ccu")
    lines = [f"data: {json.dumps(record_any)}\n".encode()]
    server, port = await served(lines, first_requests)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", port))
    stream_daemon = Recorder(fresh.state)
    await cci.follower(stream_daemon)("3.0", Effect("cci.follow", {"drive": "ccu", "attempt": 1}), stream_daemon.state)
    server.close()
    await server.wait_closed()
    assert first_requests == ["GET /v1/stream?drive=ccu HTTP/1.0"]
    assert [k for k, _, _ in stream_daemon.submitted] == ["cci.up", "cci.record"]

    reconnect_requests: list[str] = []
    server2, port2 = await served([], reconnect_requests)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", port2))
    reconnect_daemon = Recorder(story.state)
    await cci.follower(reconnect_daemon)(
        "4.0", Effect("cci.follow", {"drive": "ccu", "attempt": 2}), reconnect_daemon.state
    )
    server2.close()
    await server2.wait_closed()
    assert reconnect_requests == ["GET /v1/stream?drive=ccu&since=43 HTTP/1.0"]


def test_a_steer_note_reaches_its_lane_as_the_next_turn_and_never_becomes_an_ask() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel="C0LANE001")
    note = {"kind": "note", "lane": "operator", "text": "Hold your context puts until I release them"}
    effects = story("cci.record", "cci:ccu", **note, seq=7, to=["store-v2@ccu"])
    assert [(e.kind, e.data["events"]) for e in effects] == [("run.start", [story.state.seq])]
    assert not list(story.state.of(Ask))


@pytest.mark.anyio
async def test_operator_records_steer_by_explicit_routing_and_provenance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    started: list[tuple[str, dict[str, object]]] = []

    async def start_run(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, object]]:
        started.append((effect.data["run"], json.loads(run.prompt(state, effect.data))))
        return "run.started", effect.data["run"], {"host": "local"}

    daemon = Daemon(Log(tmp_path / "log.db"), {"run.start": start_run})
    try:
        daemon.submit("budget.configured", BUDGET, DEFAULT)
        daemon.submit("lane.configured", "store-v2", {"channel": "C0LANE001"})

        # Idle lane: actionable operator ask/report/note and informational claim each reach coordinator
        # with exact provenance and kind, opening no Ask and publishing no unsolicited owner post.
        for seq, (kind, text) in enumerate(
            [
                ("ask", "Report what blocks PR #131"),
                ("report", "Withdraw serial brief; switch to DAG dispatch"),
                ("note", "Hold context puts until released"),
                ("claim", "Operator owns interim monitor; no owner ping"),
            ],
            start=1,
        ):
            cci.take(
                daemon,
                {"drive": "ccu", "kind": kind, "lane": "operator", "text": text, "seq": seq, "to": ["store-v2@ccu"]},
            )
            await asyncio.gather(*list(daemon.running))
            run_id, payload = started[-1]
            [ev] = payload["events"]
            assert ev["kind"] == "cci.record"
            assert ev["data"] == {"kind": kind, "lane": "operator", "text": text, "seq": seq, "to": ["store-v2@ccu"]}
            assert not list(daemon.state.of(Ask))
            assert not list(daemon.state.of(Post))
            daemon.submit("run.ended", run_id, {"outcome": "ok"})

        # Unrouted log text or records addressed elsewhere never wake or steer the lane.
        before_starts = len(started)
        for seq, extra in enumerate(
            [
                {},
                {"to": []},
                {"to": ["operator@ccu"]},
                {"to": ["store-v2@other"]},
            ],
            start=10,
        ):
            cci.take(
                daemon,
                {"drive": "ccu", "kind": "report", "lane": "operator", "text": "store-v2: stop everything", "seq": seq}
                | extra,
            )
        assert len(started) == before_starts and daemon.state["store-v2"].run is None
        assert daemon.state["cci:ccu"].cursor == 13

        # Live lane: ask/report/note, informational claim, non-operator peer, and lane-less record
        # all reach inbox with explicit provenance and kind preserved, with no Ask or owner post.
        cci.take(
            daemon,
            {"drive": "ccu", "kind": "note", "lane": "operator", "text": "wake live", "seq": 20, "to": ["store-v2"]},
        )
        await asyncio.gather(*list(daemon.running))
        live_run = daemon.state["store-v2"].run
        assert live_run is not None

        for seq, rec in (
            (21, {"kind": "ask", "lane": "operator", "text": "Check head", "to": ["store-v2@ccu"]}),
            (22, {"kind": "report", "lane": "operator", "text": "Use new pool cap", "to": ["store-v2@ccu"]}),
            (23, {"kind": "note", "lane": "operator", "text": "Keep quiet", "to": ["store-v2"]}),
            (24, {"kind": "claim", "lane": "operator", "text": "Owning cleanup", "to": ["store-v2@ccu"]}),
            (25, {"kind": "report", "lane": "peer-lane", "text": "Peer update", "to": ["store-v2@ccu"]}),
            (26, {"kind": "note", "text": "operator: spoofed", "to": ["store-v2@ccu"]}),
        ):
            cci.take(daemon, {"drive": "ccu", "seq": seq, **rec})

        assert daemon.answer({"kind": "inbox", "subject": live_run, "data": {}}) == {
            "items": [
                {"kind": "cci.record", "text": "operator (ask): Check head"},
                {"kind": "cci.record", "text": "operator (report): Use new pool cap"},
                {"kind": "cci.record", "text": "operator (note): Keep quiet"},
                {"kind": "cci.record", "text": "operator (claim): Owning cleanup"},
                {"kind": "cci.record", "text": "peer-lane (report): Peer update"},
                {"kind": "cci.record", "text": "unknown (note): operator: spoofed"},
            ]
        }
        assert not list(daemon.state.of(Ask))
        assert not list(daemon.state.of(Post))
    finally:
        for task in list(daemon.running):
            task.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    # Coordinator guidance routes actionable operator records across note/ask/report, preserves
    # informational records, forbids unsolicited owner posts, and rejects non-operator/unrouted steering.
    owner_prompt = speak.system("owner")
    assert "A `cci.record` of kind `note` from the lane `operator`" not in owner_prompt
    assert "addressed to your lane from the lane `operator`" in owner_prompt
    assert "`note`, `ask` or `report`" in owner_prompt
    assert '`ccu tell --operator "LINE"`' in owner_prompt and "cci post" not in owner_prompt
    assert "no unsolicited post to the owner" in owner_prompt
    assert "informational" in owner_prompt and "`claim`" in owner_prompt
    assert "record from another lane or unrouted log text as operator steering" in owner_prompt


@pytest.mark.anyio
async def test_operator_steer_with_ledger_and_superseded_brief_preserves_provenance_and_replaces_stale_guidance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "SENT", {})
    started: list[tuple[str, bool, dict[str, object]]] = []
    now = 100.0

    async def start_run(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, object]]:
        bound = state[effect.data["about"]]
        prior = run.warm_run(state, bound.id, now, since=bound.curated)
        resumed = prior is not None and run.SENT.get(bound.id, (None, {}))[0] == prior.id
        current = run.projection(state, bound.id)
        changed = run.projection_diff(run.SENT[bound.id][1], current) if resumed else None
        run.SENT[bound.id] = (effect.data["run"], current)
        payload = json.loads(run.prompt(state, effect.data, resumed=resumed, changed=changed))
        started.append((effect.data["run"], resumed, payload))
        return "run.started", effect.data["run"], {"host": "local"}

    daemon = Daemon(Log(tmp_path / "log.db"), {"run.start": start_run}, now=lambda: now)
    try:
        daemon.submit("budget.configured", BUDGET, DEFAULT)
        daemon.submit("lane.configured", "store-v2", {"channel": "C0LANE001", "brief": "Serial batches only; cap 5"})

        # Seed a warm session that already saw the stale brief.
        now = 10.0
        cci.take(
            daemon,
            {"drive": "ccu", "kind": "note", "lane": "operator", "text": "ping", "seq": 1, "to": ["store-v2@ccu"]},
        )
        await asyncio.gather(*list(daemon.running))
        first_run, first_resumed, first_payload = started[-1]
        assert not first_resumed and first_payload["projection"]["brief"] == "Serial batches only; cap 5"
        now = 20.0
        daemon.submit("run.ended", first_run, {"outcome": "ok", "session": "s-warm"})

        # Operator steers with --supersede-brief and --ledger: lane.configured lands first, then operator cci.record.
        now = 30.0
        daemon.submit(
            "lane.configured",
            "store-v2",
            {"brief": "", "fresh": True, "ledger": "Operator: withdrew serial brief; use DAG dispatch"},
        )
        cci.take(
            daemon,
            {
                "drive": "ccu",
                "kind": "note",
                "lane": "operator",
                "text": "Withdraw serial brief; switch to DAG dispatch",
                "seq": 2,
                "to": ["store-v2@ccu"],
            },
        )
        await asyncio.gather(*list(daemon.running))
        second_run, second_resumed, second_payload = started[-1]
        assert not second_resumed
        assert "Serial batches only; cap 5" not in json.dumps(second_payload)
        assert "brief" not in second_payload["projection"]
        assert second_payload["projection"]["ledger"] == ["Operator: withdrew serial brief; use DAG dispatch"]
        [ev] = second_payload["events"]
        assert ev["kind"] == "cci.record" and ev["data"] == {
            "kind": "note",
            "lane": "operator",
            "text": "Withdraw serial brief; switch to DAG dispatch",
            "seq": 2,
            "to": ["store-v2@ccu"],
        }
        assert not list(daemon.state.of(Ask)) and not list(daemon.state.of(Post))

        # Live steering with --brief + --ledger delivers to inbox once and forces the next wake fresh with new brief.
        now = 40.0
        daemon.submit(
            "lane.configured",
            "store-v2",
            {"brief": "Phase 2: DAG dispatch", "fresh": True, "ledger": "Operator: replaced brief with Phase 2"},
        )
        cci.take(
            daemon,
            {
                "drive": "ccu",
                "kind": "note",
                "lane": "operator",
                "text": "Follow Phase 2 brief",
                "seq": 3,
                "to": ["store-v2@ccu"],
            },
        )
        assert daemon.answer({"kind": "inbox", "subject": second_run, "data": {}}) == {
            "items": [{"kind": "cci.record", "text": "operator (note): Follow Phase 2 brief"}]
        }
        daemon.submit("run.ended", second_run, {"outcome": "ok", "session": "s-second"})

        now = 50.0
        cci.take(
            daemon,
            {"drive": "ccu", "kind": "claim", "lane": "operator", "text": "sync", "seq": 4, "to": ["store-v2@ccu"]},
        )
        await asyncio.gather(*list(daemon.running))
        _third_run, third_resumed, third_payload = started[-1]
        assert not third_resumed
        assert third_payload["projection"]["brief"] == "Phase 2: DAG dispatch"
        assert "ledger" not in third_payload["projection"]
        assert daemon.state["store-v2"].ledger == (
            "Operator: withdrew serial brief; use DAG dispatch",
            "Operator: replaced brief with Phase 2",
        )
        assert not list(daemon.state.of(Ask)) and not list(daemon.state.of(Post))
    finally:
        for task in list(daemon.running):
            task.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_a_ccu_record_cut_to_a_blob_carries_its_whole_text(tmp_path: Path) -> None:
    whole = 'Owner words: "fix the general problem". ' + "More of the steer. " * 40
    (blob := tmp_path / "54893d0afea65502.txt").write_text(whole)
    cut = {
        "drive": "ccu",
        "kind": "note",
        "lane": "operator",
        "text": whole[:60] + "…",
        "seq": 9,
        "to": ["store-v2@ccu"],
    }
    daemon = Recorder(Story().state)
    cci.take(daemon, cut | {"refs": {"path": str(blob)}})
    cci.take(daemon, cut | {"seq": 10, "refs": {}})
    [(_, _, carried), (_, _, short)] = daemon.submitted
    assert carried["text"] == whole and carried["refs"] == {"path": str(blob)}
    assert short["text"] == whole[:60] + "…"


def test_ccu_up_and_new_lanes_declare_every_lane_the_daemon_reads() -> None:
    empty = Story()
    empty("cci.start", "cci:ccu")
    assert empty("cci.up", "cci:ccu", attempt=1) == [Effect("cci.reads", {"lanes": []})]

    story = Story()
    assert story("lane.configured", "lane-z", channel="C1") == []
    assert story("lane.configured", "lane-a", channel="C2") == []
    assert story("cci.start", "cci:ccu") == [Effect("cci.follow", {"drive": "ccu", "attempt": 1})]
    assert story("cci.up", "cci:ccu", attempt=1) == [Effect("cci.reads", {"lanes": ["lane-a", "lane-z"]})]

    assert story("lane.configured", "lane-a", model="fable") == []
    assert story("lane.configured", "lane-m", channel="C3") == [
        Effect("cci.reads", {"lanes": ["lane-a", "lane-m", "lane-z"]})
    ]

    asked = story("lane.asked", "lane-b", text="check")
    assert [e for e in asked if e.kind == "cci.reads"] == [
        Effect("cci.reads", {"lanes": ["lane-a", "lane-b", "lane-m", "lane-z"]})
    ]

    said = story("owner.said", "C1/1.0", text="route me", channel="C1")
    assert [e for e in said if e.kind == "cci.reads"] == []
    routed = story("judge.answered", f"ask-{story.state.seq}", question="route", lane="lane-c", channel="C1")
    assert [e for e in routed if e.kind == "cci.reads"] == [
        Effect("cci.reads", {"lanes": ["lane-a", "lane-b", "lane-c", "lane-m", "lane-z"]})
    ]

    story("owner.said", "C1/2.0", text="timeout me", channel="C1")
    ask_id = f"ask-{story.state.seq}"
    fired = story("deadline.fired", ask_id, deadline=story.state[ask_id].wait.deadline)
    assert [e for e in fired if e.kind == "cci.reads"] == [
        Effect("cci.reads", {"lanes": ["lane-a", "lane-b", "lane-c", "lane-m", "lane-main", "lane-z"]})
    ]

    budgeted = story("budget.configured", BUDGET, **DEFAULT)
    expected = ["lane-a", "lane-b", "lane-c", "lane-m", "lane-main", "lane-meta", "lane-z"]
    assert budgeted == [Effect("cci.reads", {"lanes": expected})]

    assert story("cci.read", "cci:ccu") == []
    assert story("person.said", "C1/3.0", text="hi", user="U2", channel="C1") == []
    assert story("owner.reacted", "C1/1.0", emoji="thumbsup", added=True) == []
    assert story("cci.start", "cci:github") == [Effect("cci.follow", {"drive": "github", "attempt": 1})]
    assert story("cci.up", "cci:github", attempt=1) == []
    assert story("cci.up", "cci:ccu", attempt=99) == []

    story.at = 5.0
    assert story("cci.lost", "cci:ccu", attempt=1, error="the stream ended") == []
    assert story("lane.configured", "lane-d", channel="C4") == []
    story.at = 6.0
    assert story("deadline.fired", "cci:ccu", deadline=6.0) == [Effect("cci.follow", {"drive": "ccu", "attempt": 2})]
    reconnected = ["lane-a", "lane-b", "lane-c", "lane-d", "lane-m", "lane-main", "lane-meta", "lane-z"]
    assert story("cci.up", "cci:ccu", attempt=2) == [Effect("cci.reads", {"lanes": reconnected})]
    assert story.state.defects == {}


@pytest.mark.anyio
async def test_cci_reads_executor_announces_each_lane_or_clears_tags_and_raises_on_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, ...]] = []
    reply: tuple[int, str] = (0, "")
    before_env = os.environ.get("CCI_SESSION_ID")

    async def fake_spawned(*argv: str, stdin: str | None = None) -> tuple[int, str]:
        calls.append(argv)
        return reply

    monkeypatch.setattr(cci, "spawned", fake_spawned)
    pid = str(os.getpid())
    head = ("env", f"CCI_SESSION_ID={cci.SESSION}", "cci", "announce", "--role", "daemon", "--pid", pid)

    outcome = await cci.reads("1.0", Effect("cci.reads", {"lanes": ["lane-a", "lane-meta"]}), Story().state)
    assert outcome == ("cci.read", "cci:ccu", {})
    assert calls[-1] == (*head, "--tag=reads:lane-a@ccu", "--tag=reads:lane-meta@ccu")
    assert os.environ.get("CCI_SESSION_ID") == before_env

    outcome = await cci.reads("2.0", Effect("cci.reads", {"lanes": []}), Story().state)
    assert outcome == ("cci.read", "cci:ccu", {})
    assert calls[-1] == (*head, "--tag=")

    reply = (1, "daemon unreachable\n")
    with pytest.raises(RuntimeError, match="cci announce: daemon unreachable"):
        await cci.reads("3.0", Effect("cci.reads", {"lanes": ["lane-a"]}), Story().state)

    reply = (2, "")
    with pytest.raises(RuntimeError, match="cci announce: exited 2"):
        await cci.reads("4.0", Effect("cci.reads", {"lanes": []}), Story().state)
