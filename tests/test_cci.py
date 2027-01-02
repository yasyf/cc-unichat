from __future__ import annotations

import asyncio
import json
import os
from dataclasses import replace
from pathlib import Path

import pytest

from types import SimpleNamespace
from cc_unichat import cci, hosts, intake, run, webhook
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Post, State, Wait
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_changes import H1, H2, PR, built
from tests.test_reduce import Story
from tests.test_run import prompt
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


def test_a_cci_actions_check_record_extracts_run_id_and_closes_scoped_pending_job() -> None:
    story = built(verdict="pending")
    story.state = story.state.put(
        replace(story.state[PR], checks={"check / check": "in_progress"}, runs={"55": "check"})
    )
    rec = record("check", "success", {"check": "check", "id": "99", "repo": "o/r"})
    rec["fields"]["commit"] = H1
    rec["refs"]["url"] = "https://github.com/o/r/actions/runs/55/job/99"
    parsed = cci.github(rec)
    assert parsed == (
        "o/r",
        {"guid": "github:check", "event": "check_run", "numbers": [7], "head": H1}
        | {"check": {"check": "success"}, "run": "55"},
    )
    daemon = Recorder(story.state)
    cci.take(daemon, rec)
    kind, subject, data = daemon.submitted[0]
    assert story(kind, subject, **data) == [Effect("change.grade", {"change": PR, "head": H1})]
    assert story.state[PR].checks == {"check / check": "success"}
    assert Repo("o/r", {}).gate(story.state[PR]) == "green"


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


async def follow_as(daemon: Recorder, eid: str, effect: Effect) -> object:
    drives = SimpleNamespace(
        daemons={"drive-a": daemon}, store=SimpleNamespace(paused=lambda _: False, inert=lambda _: False)
    )
    tok = hosts.DRIVE.set("drive-a")
    try:
        return await cci.follower(drives)(eid, effect, daemon.state)
    finally:
        hosts.DRIVE.reset(tok)


@pytest.mark.anyio
async def test_a_malformed_record_is_tallied_and_skipped_and_the_streams_end_is_an_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    good = record("pull_request", "synchronize", {"base": "main", "branch": "fix"}) | {"body": {"body": "x" * 100_000}}
    lines = [b"data: {not json\n", b'data: {"drive": "github"}\n', f"data: {json.dumps(good)}\n".encode()]
    server, port = await served(lines)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", port))
    daemon = Recorder(built().state)
    outcome = await follow_as(daemon, "1.0", Effect("cci.follow", {"drive": "github", "attempt": 3}))
    assert outcome == ("cci.lost", "cci:github", {"attempt": 3, "error": "the stream ended"})
    kinds = [kind for kind, _, _ in daemon.submitted]
    assert kinds == ["cci.up", "github.missed", "cci.unread", "cci.unread", "github"]
    assert len(daemon.submitted[-1][2]["body"]) == 100_000
    server.close()
    await server.wait_closed()
    outcome = await follow_as(daemon, "2.0", Effect("cci.follow", {"drive": "github", "attempt": 4}))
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
            await follow_as(daemon, "1.0", Effect("cci.follow", {"drive": drive, "attempt": attempt}))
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
    await follow_as(stream_daemon, "3.0", Effect("cci.follow", {"drive": "ccu", "attempt": 1}))
    server.close()
    await server.wait_closed()
    assert first_requests == ["GET /v1/stream?drive=ccu HTTP/1.0"]
    assert [k for k, _, _ in stream_daemon.submitted] == ["cci.up", "cci.record"]

    reconnect_requests: list[str] = []
    server2, port2 = await served([], reconnect_requests)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", port2))
    reconnect_daemon = Recorder(story.state)
    await follow_as(reconnect_daemon, "4.0", Effect("cci.follow", {"drive": "ccu", "attempt": 2}))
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
        started.append((effect.data["run"], json.loads(prompt(state, effect.data))))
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
        payload = json.loads(prompt(state, effect.data, resumed=resumed, changed=changed))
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
    assert story("cci.up", "cci:ccu", attempt=1) == [Effect("cci.reads", {"lanes": ["lane-a@ccu", "lane-z@ccu"]})]

    assert story("lane.configured", "lane-a", model="fable") == []
    assert story("lane.configured", "lane-m", channel="C3") == [
        Effect("cci.reads", {"lanes": ["lane-a@ccu", "lane-m@ccu", "lane-z@ccu"]})
    ]

    asked = story("lane.asked", "lane-b", text="check")
    assert [e for e in asked if e.kind == "cci.reads"] == [
        Effect("cci.reads", {"lanes": ["lane-a@ccu", "lane-b@ccu", "lane-m@ccu", "lane-z@ccu"]})
    ]

    said = story("owner.said", "C1/1.0", text="route me", channel="C1")
    assert [e for e in said if e.kind == "cci.reads"] == []
    routed = story("judge.answered", f"ask-{story.state.seq}", question="route", lane="lane-c", channel="C1")
    assert [e for e in routed if e.kind == "cci.reads"] == [
        Effect("cci.reads", {"lanes": ["lane-a@ccu", "lane-b@ccu", "lane-c@ccu", "lane-m@ccu", "lane-z@ccu"]})
    ]

    story("owner.said", "C1/2.0", text="timeout me", channel="C1")
    ask_id = f"ask-{story.state.seq}"
    fired = story("deadline.fired", ask_id, deadline=story.state[ask_id].wait.deadline)
    assert [e for e in fired if e.kind == "cci.reads"] == [
        Effect(
            "cci.reads",
            {"lanes": ["lane-a@ccu", "lane-b@ccu", "lane-c@ccu", "lane-m@ccu", "lane-main@ccu", "lane-z@ccu"]},
        )
    ]

    budgeted = story("budget.configured", BUDGET, **DEFAULT)
    expected = ["lane-a@ccu", "lane-b@ccu", "lane-c@ccu", "lane-m@ccu", "lane-main@ccu", "lane-meta@ccu", "lane-z@ccu"]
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
    reconnected = sorted([*expected, "lane-d@ccu"])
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

    boxes = ["lane-a@ccu", "lane-a@ccu-ask-1", "lane-meta@ccu"]
    outcome = await cci.reads("1.0", Effect("cci.reads", {"lanes": boxes}), Story().state)
    assert outcome == ("cci.read", "cci:ccu", {})
    assert calls[-1] == (*head, "--tag=reads:lane-a@ccu", "--tag=reads:lane-a@ccu-ask-1", "--tag=reads:lane-meta@ccu")
    assert os.environ.get("CCI_SESSION_ID") == before_env

    outcome = await cci.reads("2.0", Effect("cci.reads", {"lanes": []}), Story().state)
    assert outcome == ("cci.read", "cci:ccu", {})
    assert calls[-1] == (*head, "--tag=")

    reply = (1, "daemon unreachable\n")
    with pytest.raises(RuntimeError, match="cci announce: daemon unreachable"):
        await cci.reads("3.0", Effect("cci.reads", {"lanes": ["lane-a@ccu"]}), Story().state)

    reply = (2, "")
    with pytest.raises(RuntimeError, match="cci announce: exited 2"):
        await cci.reads("4.0", Effect("cci.reads", {"lanes": []}), Story().state)


@pytest.mark.anyio
async def test_mail_and_provider_streams_share_durable_cursor_across_restarts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import log as log_mod
    from cc_unichat.changes import Change
    from cc_unichat.daemon import Drives
    from cc_unichat.model import OWNER, Lane, Task

    pr8 = "o/r#8"
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"follow": ["github", "trunk"], "context": "ctx"}))
    monkeypatch.setattr(cci, "drives", lambda: {"ccu", "github", "trunk"})

    # Synthetic cc-inbox 0.63.9 SSE server: ONE inbox-wide monotonic sequence and inbox-wide X-CCI-Head.
    records: list[dict[str, object]] = [
        {"drive": "ccu-ask-old", "seq": 50, "kind": "note", "lane": "operator", "text": "old-own-50", "to": ["lane-old@ccu-ask-old"]},
        {"drive": "ccu", "seq": 100, "kind": "note", "lane": "operator", "text": "old-backlog-100", "to": ["lane-old@ccu"]},
        {"drive": "ccu", "seq": 200, "kind": "note", "lane": "operator", "text": "precreate-200", "to": ["lane-new@ccu"]},
        record("pull_request", "merged", {"base": "main", "branch": "fix"}) | {"id": "gh-stale-300", "seq": 300},
        {"drive": "trunk", "seq": 400, "refs": {"prs": [pr8]}, "text": f"{pr8} stale ejection"},
    ]
    reqs: list[tuple[str, str | None]] = []
    waiters: list[asyncio.Event] = []
    stop_srv = asyncio.Event()
    exposed_anchor: list[tuple[int, bool]] = []
    hold_fresh = asyncio.Event()
    holding_fresh = [True]

    def push_rec(rec: dict[str, object]) -> None:
        assert not records or int(rec["seq"]) > int(records[-1]["seq"]), (rec["seq"], records[-1]["seq"])
        records.append(rec)
        for ev in list(waiters):
            ev.set()

    async def handle_cci(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        wake = asyncio.Event()
        waiters.append(wake)
        try:
            line = (await reader.readuntil(b"\r\n\r\n")).split(b"\r\n", 1)[0].decode()
            params = dict(p.split("=", 1) for p in line.split(" ", 2)[1].partition("?")[2].split("&") if "=" in p)
            drv, since_raw = params["drive"], params.get("since")
            if holding_fresh[0] and drv.startswith("ccu-ask-") and drv != "ccu-ask-old":
                hold_fresh.set()
                await stop_srv.wait()
                return
            head = max((int(r["seq"]) for r in records), default=0)
            after = int(since_raw) if since_raw is not None and since_raw.isdigit() else head
            reqs.append((drv, since_raw))
            writer.write(f"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\nX-CCI-Head: {head}\r\n\r\n".encode())
            await writer.drain()
            idx = 0
            while not stop_srv.is_set():
                wake.clear()
                while idx < len(records):
                    rec = records[idx]
                    idx += 1
                    if rec["drive"] == drv and int(rec["seq"]) > after:
                        writer.write(f"data: {json.dumps(rec)}\n".encode())
                        await writer.drain()
                wt, st = asyncio.create_task(wake.wait()), asyncio.create_task(stop_srv.wait())
                _, pend = await asyncio.wait({wt, st}, return_when=asyncio.FIRST_COMPLETED)
                for p in pend:
                    p.cancel()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            waiters.remove(wake)
            writer.close()

    async def wait_for(pred: object, timeout: float = 5.0) -> None:
        end = asyncio.get_running_loop().time() + timeout
        while not pred():  # type: ignore[operator]
            assert asyncio.get_running_loop().time() < end
            await asyncio.sleep(0.01)

    db_path = tmp_path / "drives.db"
    st0 = log_mod.DriveLog(db_path)
    st0.of("ask-old").persist(
        State(),
        State(seq=10).put(
            Lane(id="lane-old", wait=OWNER, channel="C1", context="o/r:ctx"),
            Ask(id="ask-old", wait=OWNER, words="Existing drive", source="C1/1", lane="lane-old", mail="ccu-ask-old"),
            Change(id=PR, wait=OWNER, repo="o/r", number=7, ask="ask-old", lane="lane-old", head=H2, active=1.0, read=H2),
            Change(id=pr8, wait=OWNER, repo="o/r", number=8, ask="ask-old", lane="lane-old", head=H1, active=1.0, read=H1, queued=H1),
            intake.Follower(id="cci:ccu", wait=None, attempt=1, cursor=100),
            intake.Follower(id="cci:github", wait=None, attempt=1, cursor=0),
            intake.Follower(id="cci:trunk", wait=None, attempt=1, cursor=0),
        ),
        {},
        full=True,
    )
    for drv in ("ccu", "github", "trunk"):
        st0.db.execute("insert into outbox values('ask-old', ?, 'cci.follow', ?)", (f"old:cci:{drv}", json.dumps({"drive": drv, "attempt": 1})))
    st0.db.close()

    srv = await asyncio.start_server(handle_cci, "127.0.0.1", 0)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", srv.sockets[0].getsockname()[1]))

    async def open_drives() -> tuple[log_mod.DriveLog, Drives]:
        store = log_mod.DriveLog(db_path)

        async def noop(*_: object) -> None:
            return None

        async def fake_reads(_id: str, eff: Effect, st: State) -> tuple[str, str, dict[str, object]]:
            if any(b.startswith("lane-new@") for b in eff.data["lanes"]):
                fl = st.subjects.get("cci:ccu")
                assert isinstance(fl, intake.Follower)
                exposed_anchor.append((fl.cursor, fl.anchored))
            return "cci.read", "cci:ccu", {}

        execs = dict.fromkeys(
            ("hear", "publish", "judge", "title", "react", "run.start", "subscribe", "change.read", "context.read", "withdraw"),
            noop,
        ) | {"cci.reads": fake_reads}
        dr = Drives(store, execs, budget_config=DEFAULT | {"scoped": True})
        execs["cci.follow"] = cci.follower(dr)
        dr.started()
        dr.resume()
        return store, dr

    async def close_drives(store: log_mod.DriveLog, dr: Drives) -> None:
        tasks = [*(t for dm in dr.daemons.values() for t in dm.running), *dr.tasks]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for dm in dr.daemons.values():
            if dm.timer is not None:
                dm.timer.cancel()
        store.db.close()

    def texts(dr: Drives, drive: str) -> list[str]:
        return [str(e.data["text"]) for e in dr.store.of(drive).events() if e.kind == "cci.record" and "text" in e.data]

    def kinds(dr: Drives, drive: str, kind: str) -> list[object]:
        return [e for e in dr.store.of(drive).events() if e.kind == kind]

    try:
        # 1. Existing zero-position mailbox (ask-old) anchors at inbox-wide X-CCI-Head=400 (NO since=0, NO old-own-50 replay);
        #    fresh drive.started own mailbox (lane-new) persists mail_anchored=True across restart before first connect!
        s0, d0 = await open_drives()
        try:
            assert "refused" not in d0.answer({"kind": "lane.configured", "subject": "lane-new", "data": {"channel": "C2"}})
            ask_new = d0.answer(
                {
                    "kind": "drive.started",
                    "subject": "lane-new",
                    "data": {"drive": {"deliverable": "Ship first mail", "items": [{"id": "w1", "worker": "builder", "brief": "go"}]}},
                }
            )["ask"]
            own_mail = f"ccu-{ask_new}"
            await wait_for(
                lambda: all(
                    (f := d0.daemons["ask-old"].state.subjects.get(sid)) is not None and f.up is not None
                    for sid in ("cci:ccu", "cci:ccu-ask-old", "cci:github", "cci:trunk")
                )
                and (fn := d0.daemons["lane-new"].state.subjects.get("cci:ccu")) is not None
                and fn.up is not None
                and (fo := d0.daemons["lane-new"].state.subjects.get(f"cci:{own_mail}")) is not None
                and fo.up is None
                and hold_fresh.is_set()
                and bool(exposed_anchor)
            )
            assert exposed_anchor[0] == (400, True)
            assert ("ccu-ask-old", None) in reqs and ("ccu", "100") in reqs and ("ccu", None) in reqs
            assert d0.daemons["ask-old"].state["cci:ccu-ask-old"].cursor == 400 and d0.daemons["ask-old"].state["ask-old"].mail_cursor == 400
            assert d0.daemons["ask-old"].state["ask-old"].mail_anchored is False
            assert d0.daemons["ask-old"].state["cci:github"].cursor == 400 and d0.daemons["ask-old"].state["cci:trunk"].cursor == 400
            assert d0.daemons["ask-old"].state[PR].status == "open" and d0.daemons["ask-old"].state[pr8].queued == H1
            assert d0.daemons["lane-new"].state[ask_new].mail_anchored is True and d0.daemons["lane-new"].state[f"cci:{own_mail}"].anchored is True
            assert d0.daemons["lane-new"].state["cci:ccu"].cursor == 400
            assert texts(d0, "lane-new") == [] and texts(d0, "ask-old") == []
            assert kinds(d0, "ask-old", "github") == [] and kinds(d0, "ask-old", "change.landing") == []
        finally:
            await close_drives(s0, d0)

        # Pre-connect first mail arrives at seq=401 BEFORE own_mail ever connected (inbox-wide head is now 401!).
        holding_fresh[0] = False
        push_rec({"drive": own_mail, "seq": 401, "kind": "note", "lane": "operator", "text": "preconnect-first-401", "to": [f"lane-new@{own_mail}"]})
        reqs.clear()
        s1, d1 = await open_drives()
        try:
            await wait_for(
                lambda: d1.daemons["lane-new"].state[f"cci:{own_mail}"].cursor == 401
                and all(
                    (f := d1.daemons["lane-new"].state.subjects.get(sid)) is not None and f.up is not None
                    for sid in ("cci:ccu", f"cci:{own_mail}", "cci:github", "cci:trunk")
                )
                and all(
                    (f := d1.daemons["ask-old"].state.subjects.get(sid)) is not None and f.up is not None
                    for sid in ("cci:ccu", "cci:ccu-ask-old", "cci:github", "cci:trunk")
                )
                and not d1.store.of("lane-new").pending("cci.reads")
                and not d1.store.of("ask-old").pending("cci.reads")
            )
            # Provably fresh own mailbox used since=0 through restart; existing ask-old used since=400!
            assert (own_mail, "0") in reqs and ("ccu-ask-old", "400") in reqs
            assert texts(d1, "lane-new") == ["preconnect-first-401"]

            # No unrelated saves: inherently ignored topics + unrelated GitHub PR + unrelated Trunk PR write ZERO events on either drive.
            new_ev_before = len(d1.store.of("lane-new").events())
            old_ev_before = len(d1.store.of("ask-old").events())
            push_rec({"drive": "github", "id": "gh-ign-405", "seq": 405, "topic": "issue_comment", "fields": {"attrs": {}, "outcome": "created", "commit": H1}, "refs": {"prs": [PR]}})
            push_rec({"drive": "github", "id": "gh-chk-406", "seq": 406, "topic": "check", "fields": {"attrs": {"check": "ci"}, "outcome": "completed", "commit": H2}, "refs": {"prs": [PR]}})
            push_rec(record("pull_request", "merged", {"base": "main", "branch": "other"}, prs=["other/repo#99"]) | {"id": "gh-other-407", "seq": 407})
            push_rec({"drive": "trunk", "seq": 408, "refs": {"prs": ["o/r#99"]}, "text": "unrelated pr ejection"})
            # Actionable GitHub review on ask-old PR (seq=410) + matched-unqueued Trunk ejection on ask-old PR (seq=411).
            push_rec(record("review", "changes_requested", {"reviewer": "bot"}) | {"id": "gh-rev-410", "seq": 410})
            push_rec({"drive": "trunk", "seq": 411, "refs": {"prs": [PR]}, "text": f"{PR} unqueued ejection"})
            await wait_for(
                lambda: d1.daemons["ask-old"].state["cci:github"].cursor == 410
                and d1.daemons["ask-old"].state["cci:trunk"].cursor == 411
            )
            # Zero events written on lane-new for any of 405..411; ask-old wrote ONLY github(410) + matched-unqueued trunk(411).
            assert len(d1.store.of("lane-new").events()) == new_ev_before
            assert len(d1.store.of("ask-old").events()) == old_ev_before + 2
            assert len(kinds(d1, "ask-old", "github")) == 1
            assert not [e for e in kinds(d1, "ask-old", "cci.record") if e.subject == "cci:github"]
            assert [e.data["seq"] for e in kinds(d1, "ask-old", "cci.record") if e.subject == "cci:trunk"] == [411]
            # Queue PR at a new head H2 before restart: seq=411 must NOT replay and falsely eject PR@H2 on restart #1.
            old_dm = d1.daemons["ask-old"]
            st_q = old_dm.state.put(replace(old_dm.state[PR], queued=H2))
            s1.of("ask-old").persist(old_dm.state, st_q, {})
            old_dm.state = st_q
        finally:
            await close_drives(s1, d1)

        # 2. Downtime records (one monotonic sequence): mail + multi-event GitHub merge + Trunk ejection.
        push_rec({"drive": "ccu", "seq": 420, "kind": "note", "lane": "operator", "text": "shared-first-420", "to": ["lane-new@ccu"]})
        push_rec({"drive": own_mail, "seq": 421, "kind": "ask", "lane": "lane-new", "text": "own-op-421", "to": [f"operator@{own_mail}"]})
        push_rec({"drive": "ccu-ask-old", "seq": 422, "kind": "note", "lane": "operator", "text": "old-own-422", "to": ["lane-old@ccu-ask-old"]})
        push_rec(record("pull_request", "merged", {"base": "main", "branch": "fix"}) | {"id": "gh-merge-423", "seq": 423})
        push_rec({"drive": "trunk", "seq": 424, "refs": {"prs": [pr8]}, "text": f"{pr8} downtime ejection"})

        # 3. Restart #1: all streams resume from saved cursors -> every missed downtime event delivered once.
        reqs.clear()
        s2, d2 = await open_drives()
        try:
            await wait_for(
                lambda: d2.daemons["lane-new"].state["cci:ccu"].cursor == 420
                and d2.daemons["lane-new"].state[f"cci:{own_mail}"].cursor == 421
                and d2.daemons["ask-old"].state["cci:ccu-ask-old"].cursor == 422
                and d2.daemons["ask-old"].state["cci:github"].cursor == 423
                and d2.daemons["ask-old"].state["cci:trunk"].cursor == 424
            )
            assert {("ccu", "400"), (own_mail, "401"), ("ccu-ask-old", "400"), ("github", "410"), ("trunk", "411")} <= set(reqs)
            assert sorted(texts(d2, "lane-new")) == ["own-op-421", "preconnect-first-401", "shared-first-420"]
            assert d2.daemons["lane-new"].state[ask_new].mail_cursor == 421
            assert any(t.role == "operator" and "own-op-421" in t.brief for t in d2.daemons["lane-new"].state.of(Task))
            assert texts(d2, "ask-old") == ["old-own-422"]
            assert d2.daemons["ask-old"].state[PR].status == "merged"
            assert len(kinds(d2, "ask-old", "github")) == 2 and len(kinds(d2, "ask-old", "context.merged")) == 1
            assert [e.subject for e in kinds(d2, "ask-old", "change.landing")] == [pr8]
            assert not [e for e in kinds(d2, "ask-old", "cci.record") if e.subject == "cci:github"]
            assert [e.data["seq"] for e in kinds(d2, "ask-old", "cci.record") if e.subject == "cci:trunk"] == [411]
        finally:
            await close_drives(s2, d2)

        # 4. Restart #2: zero duplicates and no stale merge/ejection replay; new mail delivered once.
        reqs.clear()
        s3, d3 = await open_drives()
        try:
            push_rec({"drive": "ccu", "seq": 430, "kind": "note", "lane": "operator", "text": "shared-after-430", "to": ["lane-new@ccu"]})
            await wait_for(
                lambda: d3.daemons["lane-new"].state["cci:ccu"].cursor == 430
                and d3.daemons["ask-old"].state["cci:github"].up is not None
                and d3.daemons["ask-old"].state["cci:trunk"].up is not None
            )
            assert {("ccu", "420"), (own_mail, "421"), ("ccu-ask-old", "422"), ("github", "423"), ("trunk", "424")} <= set(reqs)
            assert sorted(texts(d3, "lane-new")) == ["own-op-421", "preconnect-first-401", "shared-after-430", "shared-first-420"]
            assert len(kinds(d3, "ask-old", "github")) == 2 and len(kinds(d3, "ask-old", "context.merged")) == 1
            assert [e.subject for e in kinds(d3, "ask-old", "change.landing")] == [pr8]
        finally:
            await close_drives(s3, d3)
    finally:
        stop_srv.set()
        for ev in list(waiters):
            ev.set()
        srv.close()
        await srv.wait_closed()


@pytest.mark.anyio
async def test_closed_drive_reopens_on_addressed_mail_and_owned_slack_reply_preserving_isolation_stops_holds_and_paused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dataclasses import replace
    from urllib.parse import parse_qs, urlsplit

    from cc_unichat import hosts, log
    from cc_unichat.daemon import Drives
    from cc_unichat.hosts import HOLD_BOX, META
    from cc_unichat.intake import Follower
    from cc_unichat.model import Ask, Hold, Lane, State, Task, Wait
    from cc_unichat.spend import BUDGET, DEFAULT

    records: list[dict[str, Any]] = []
    head_ref, waiters, stop_srv = [500], set[asyncio.Event](), asyncio.Event()

    def push_rec(rec: dict[str, Any]) -> None:
        records.append(rec)
        head_ref[0] = max(head_ref[0], int(rec["seq"]))
        for ev in list(waiters):
            ev.set()

    async def handle_cci(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        ev = asyncio.Event()
        waiters.add(ev)
        try:
            req_line = (await reader.readline()).decode().strip()
            while (line := await reader.readline()) and line != b"\r\n":
                pass
            qs = parse_qs(urlsplit(req_line.split(" ", 2)[1]).query)
            drv = qs.get("drive", [""])[0]
            since = int(qs["since"][0]) if "since" in qs else None
            head = head_ref[0]
            writer.write(f"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\nX-CCI-Head: {head}\r\n\r\n".encode())
            await writer.drain()
            sent = since if since is not None else head
            while not stop_srv.is_set():
                for rec in list(records):
                    if rec["drive"] == drv and int(rec["seq"]) > sent:
                        writer.write(f"data: {json.dumps(rec)}\n\n".encode())
                        await writer.drain()
                        sent = int(rec["seq"])
                ev.clear()
                done, _ = await asyncio.wait(
                    [asyncio.create_task(ev.wait()), asyncio.create_task(stop_srv.wait())],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for t in done:
                    t.result()
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            waiters.discard(ev)
            writer.close()

    srv = await asyncio.start_server(handle_cci, "127.0.0.1", 0)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", srv.sockets[0].getsockname()[1]))
    monkeypatch.setattr(cci, "drives", lambda: {"ccu"})

    db_path, at = tmp_path / "reopen.db", 1_700_050_000.0
    fin_src = "https://acme.slack.com/archives/C_FIN/p1700000000000100"
    stop_src = "https://acme.slack.com/archives/C_STOP/p1700000000000200"
    paused_src = "https://acme.slack.com/archives/C_PAUSED/p1700000000000300"

    st0 = log.DriveLog(db_path)
    try:
        # 1. Finished lane-meta drive (root already closed, retains prior task history).
        meta_st = State().put(
            Lane(id=META, wait=None, channel="C_META"),
            Ask(id="ask-meta-1", wait=None, words="Live ccu fixes", source="C_META/1", lane=META, mail="ccu-ask-meta-1", operator="operator", mail_cursor=500),
            Task(id="task-hist-1", wait=None, ask="ask-meta-1", lane=META, brief="Past fix", outcome="ok"),
            Follower(id="cci:ccu", wait=None, attempt=1, up=at - 10.0, cursor=500, anchored=True),
            Follower(id="cci:ccu-ask-meta-1", wait=None, attempt=1, up=at - 10.0, cursor=500, anchored=True),
        )
        # 2. Finished sibling drive for owned Slack reply + isolation.
        fin_st = State().put(
            Lane(id="lane-fin", wait=None, channel="C_FIN"),
            Ask(id="ask-fin", wait=None, words="Finished drive", source=fin_src, lane="lane-fin", mail="ccu-ask-fin", operator="operator", mail_cursor=500),
            Task(id="task-fin-hist", wait=None, ask="ask-fin", lane="lane-fin", brief="Old work", outcome="ok"),
            Follower(id="cci:ccu", wait=None, attempt=1, up=at - 10.0, cursor=500, anchored=True),
            Follower(id="cci:ccu-ask-fin", wait=None, attempt=1, up=at - 10.0, cursor=500, anchored=True),
        )
        # 3. Explicitly stopped drive (must stay silent on mail & Slack reply).
        stop_st = State().put(
            Lane(id="lane-stop", wait=None, channel="C_STOP", stopped="owner stopped"),
            Ask(id="ask-stop", wait=None, words="Stopped drive", source=stop_src, lane="lane-stop", mail="ccu-ask-stop", operator="operator", stopped="owner stopped", mail_cursor=500),
            Follower(id="cci:ccu", wait=None, attempt=1, up=at - 10.0, cursor=500, anchored=True),
        )
        # 4. Paused drive (zero starts on mail, Slack reply, and restart).
        paused_st = State().put(
            Lane(id="lane-paused", wait=None, channel="C_PAUSED", paused="holding"),
            Ask(id="ask-paused", wait=None, words="Paused drive", source=paused_src, lane="lane-paused", mail="ccu-ask-paused", operator="operator", mail_cursor=500),
            Follower(id="cci:ccu", wait=None, attempt=1, up=at - 10.0, cursor=500, anchored=True),
        )
        # 5. Finished drive with active HOLD_BOX + held remote task (reopen preserves active Hold, zero blocked builder starts).
        hold_st = State().put(
            Lane(id="lane-hold", wait=None, channel="C_HOLD"),
            Ask(id="ask-hold", wait=None, words="Held drive", source="C_HOLD/1", lane="lane-hold", mail="ccu-ask-hold", operator="operator", mail_cursor=500),
            Task(id="task-held-box", wait=Wait(until=frozenset({HOLD_BOX})), ask="ask-hold", lane="lane-hold", brief="Held remote work", role="builder"),
            Hold(id=HOLD_BOX, wait=Wait(deadline=at + 3600.0), why="box outage"),
            Follower(id="cci:ccu", wait=None, attempt=1, up=at - 10.0, cursor=500, anchored=True),
            Follower(id="cci:ccu-ask-hold", wait=None, attempt=1, up=at - 10.0, cursor=500, anchored=True),
        )
        for did, st in (("ask-meta-1", meta_st), ("ask-fin", fin_st), ("ask-stop", stop_st), ("ask-paused", paused_st), ("ask-hold", hold_st)):
            if did == "ask-paused":
                st_unpaused = st.put(replace(st["lane-paused"], paused=None))
                st0.of(did).persist(State(), st_unpaused, {}, full=True)
                st_b, _ = st0.of(did).append(st0.load(did), at, "budget.configured", BUDGET, DEFAULT | {"scoped": True})
                st0.of(did).persist(st_b, st_b.put(replace(st_b["lane-paused"], paused="holding")), {})
            else:
                st0.of(did).persist(State(), st, {}, full=True)
                st0.of(did).append(st0.load(did), at, "budget.configured", BUDGET, DEFAULT | {"scoped": True})
            for sid in sorted(s for s in st.subjects if s.startswith("cci:")):
                drv = sid.removeprefix("cci:")
                st0.db.execute("insert into outbox values(?, ?, 'cci.follow', ?)", (did, f"init:{did}:{sid}", json.dumps({"drive": drv, "attempt": 1})))
    finally:
        st0.db.close()

    started: list[tuple[str, str, str]] = []
    judged: list[tuple[str, dict[str, Any]]] = []

    async def fake_start(_oid: str, effect: Effect, _state: State) -> None:
        started.append((hosts.DRIVE.get(), effect.data["role"], effect.data["lane"]))
        return None

    async def fake_judge(_oid: str, effect: Effect, _state: State) -> None:
        judged.append((hosts.DRIVE.get(), dict(effect.data)))
        return None

    async def fake_noop(_oid: str, _effect: Effect, _state: State) -> None:
        return None

    async def wait_for(pred: Callable[[], bool], timeout: float = 5.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while not pred():
            if asyncio.get_running_loop().time() >= deadline:
                raise AssertionError("timed out waiting for state")
            await asyncio.sleep(0.02)

    async def open_drives() -> tuple[log.DriveLog, Drives]:
        st = log.DriveLog(db_path)
        execs: dict[str, Any] = {"run.start": fake_start, "judge": fake_judge, "cci.reads": fake_noop, "publish": fake_noop, "react": fake_noop}
        dr = Drives(st, execs, now=lambda: at)
        execs["cci.follow"] = cci.follower(dr)
        for dm in dr.daemons.values():
            dm.ready = True
        dr.started()
        dr.resume()
        return st, dr

    async def close_drives(st: log.DriveLog, dr: Drives) -> None:
        for dm in dr.daemons.values():
            if dm.timer is not None:
                dm.timer.cancel()
            for t in list(dm.running):
                t.cancel()
            if dm.running:
                await asyncio.gather(*dm.running, return_exceptions=True)
        for t in list(dr.tasks):
            t.cancel()
        st.db.close()

    try:
        s1, d1 = await open_drives()
        try:
            await wait_for(
                lambda: all(
                    (f := d1.daemons[did].state.subjects.get(sid)) is not None and f.up is not None
                    for did, sid in (
                        ("ask-meta-1", "cci:ccu"),
                        ("ask-meta-1", "cci:ccu-ask-meta-1"),
                        ("ask-fin", "cci:ccu-ask-fin"),
                        ("ask-hold", "cci:ccu-ask-hold"),
                    )
                )
            )
            # Stopped & paused drives have zero followers and zero starts.
            assert "cci:ccu-ask-stop" not in d1.daemons["ask-stop"].state.subjects
            assert "cci:ccu-ask-paused" not in d1.daemons["ask-paused"].state.subjects
            assert started == []

            # 1. Unrelated mail on cci:ccu-ask-meta-1 and cci:ccu advances cursor ONLY; does NOT reopen ask-meta-1.
            push_rec({"drive": "ccu-ask-meta-1", "seq": 501, "kind": "note", "lane": "other", "text": "noise", "to": ["nobody@ccu-ask-meta-1"]})
            push_rec({"drive": "ccu", "seq": 502, "kind": "note", "lane": "other", "text": "noise-ccu", "to": ["nobody@ccu"]})
            await wait_for(
                lambda: d1.daemons["ask-meta-1"].state["cci:ccu-ask-meta-1"].cursor == 501
                and d1.daemons["ask-meta-1"].state["cci:ccu"].cursor == 502
            )
            assert not d1.daemons["ask-meta-1"].state["ask-meta-1"].open
            assert d1.daemons["ask-meta-1"].state["ask-meta-1"].mail_cursor == 501
            assert started == []

            # 2. Addressed mail to lane-meta on cci:ccu-ask-meta-1 reopens ask-meta-1 retaining root & history; sibling stays closed.
            push_rec({"drive": "ccu-ask-meta-1", "seq": 503, "kind": "note", "lane": "operator", "text": "wake meta", "to": [f"{META}@ccu-ask-meta-1"]})
            await wait_for(lambda: d1.daemons["ask-meta-1"].state["ask-meta-1"].open and len(started) == 1)
            meta_dm = d1.daemons["ask-meta-1"]
            assert meta_dm.state["ask-meta-1"].open and meta_dm.state["ask-meta-1"].mail_cursor == 503
            assert meta_dm.state["cci:ccu-ask-meta-1"].cursor == 503
            assert d1.answer({"drive": "ask-meta-1", "kind": "show", "subject": "task-hist-1"})["outcome"] == "ok"
            assert "task-hist-1" in s1.load("ask-meta-1").subjects
            assert started[-1] == ("ask-meta-1", "owner", META)
            assert not d1.daemons["ask-fin"].state["ask-fin"].open
            # operator.bound now succeeds on the reopened drive.
            assert "seq" in d1.answer({"drive": "ask-meta-1", "kind": "operator.bound", "subject": "ask-meta-1", "data": {"session": "sess-meta"}})

            # Finish ask-meta-1 via real tell(--done) + run.ended, then reopen via shared cci:ccu addressed mail to lane-meta@ccu.
            meta_run = meta_dm.state[META].run
            assert meta_run is not None
            meta_dm.submit("tell", meta_run, {"text": "done", "done": "ask-meta-1"})
            meta_dm.submit("run.ended", meta_run, {"outcome": "ok"})
            assert not meta_dm.state["ask-meta-1"].open and meta_dm.state["ask-meta-1"].operator_session is None
            push_rec({"drive": "ccu", "seq": 504, "kind": "note", "lane": "operator", "text": "wake via ccu", "to": [f"{META}@ccu"]})
            await wait_for(lambda: d1.daemons["ask-meta-1"].state["ask-meta-1"].open and len(started) == 2)
            assert started[-1] == ("ask-meta-1", "owner", META) and meta_dm.state["cci:ccu"].cursor == 504

            # 3. Owned Slack thread reply on finished drive ask-fin reopens root ask-fin + runs normal new-ask handling.
            assert d1.route_event(
                "owner.said",
                "https://acme.slack.com/archives/C_FIN/p1700000000000505?thread_ts=1700000000.000100",
                {"channel": "C_FIN", "thread": "1700000000.000100", "text": "follow up on finished drive", "frame": "f-fin-1"},
            )
            await wait_for(lambda: d1.daemons["ask-fin"].state["ask-fin"].open and len(started) == 3)
            fin_dm = d1.daemons["ask-fin"]
            assert fin_dm.state["ask-fin"].open
            assert d1.answer({"drive": "ask-fin", "kind": "show", "subject": "task-fin-hist"})["outcome"] == "ok"
            assert "task-fin-hist" in s1.load("ask-fin").subjects
            new_asks = [a for a in fin_dm.state.of(Ask) if a.id != "ask-fin"]
            assert len(new_asks) == 1 and new_asks[0].open and new_asks[0].lane == "lane-fin" and new_asks[0].words == "follow up on finished drive"
            assert started[-1] == ("ask-fin", "owner", "lane-fin")

            # Finish ask-fin again, then send top-level owned-channel Slack message -> judge route -> reopens ask-fin.
            fin_run = fin_dm.state["lane-fin"].run
            assert fin_run is not None
            fin_dm.submit("tell", fin_run, {"text": "done", "done": new_asks[0].id})
            fin_dm.submit("tell", fin_run, {"text": "done", "done": "ask-fin"})
            fin_dm.submit("run.ended", fin_run, {"outcome": "ok"})
            assert not fin_dm.state["ask-fin"].open
            assert d1.route_event(
                "owner.said",
                "https://acme.slack.com/archives/C_FIN/p1700000000000600",
                {"channel": "C_FIN", "text": "new top-level ask in owned channel", "frame": "f-fin-2"},
            )
            await wait_for(lambda: bool(judged))
            top_ask = judged[-1][1]["about"]
            fin_dm.submit("judge.answered", top_ask, {"question": "route", "lane": "lane-fin", "channel": "C_FIN"})
            await wait_for(lambda: fin_dm.state["ask-fin"].open and len(started) == 4)
            assert fin_dm.state[top_ask].open and fin_dm.state[top_ask].lane == "lane-fin" and started[-1] == ("ask-fin", "owner", "lane-fin")

            # Unowned channel still goes to unclaimed (not reopened).
            assert not d1.route_event("owner.said", "https://acme.slack.com/archives/C_UNOWNED/p1", {"channel": "C_UNOWNED", "text": "orphan", "frame": "f-unowned"})

            # 4. Stopped drive and paused drive stay silent with ZERO starts on mail and Slack reply.
            d1.route_event("owner.said", "https://acme.slack.com/archives/C_STOP/p1?thread_ts=1700000000.000200", {"channel": "C_STOP", "thread": "1700000000.000200", "text": "wake stop", "frame": "f-stop"})
            d1.route_event("owner.said", "https://acme.slack.com/archives/C_PAUSED/p1?thread_ts=1700000000.000300", {"channel": "C_PAUSED", "thread": "1700000000.000300", "text": "wake paused", "frame": "f-paused"})
            d1.daemons["ask-stop"].submit("cci.record", "cci:ccu-ask-stop", {"seq": 506, "lane": "operator", "text": "ignored", "to": ["lane-stop@ccu-ask-stop"]})
            await asyncio.sleep(0.05)
            assert not d1.daemons["ask-stop"].state["ask-stop"].open
            assert "lane-main" not in d1.daemons["ask-stop"].state.subjects
            assert not d1.daemons["ask-paused"].state["ask-paused"].open
            assert not any(dr in ("ask-stop", "ask-paused") for dr, _, _ in started), started

            # 5. Active Hold preserved: operator mail reopens ask-hold and creates operator task, while held builder stays on HOLD_BOX.
            push_rec({"drive": "ccu-ask-hold", "seq": 507, "kind": "ask", "lane": "lane-hold", "text": "op check", "to": ["operator@ccu-ask-hold"]})
            await wait_for(
                lambda: d1.daemons["ask-hold"].state["ask-hold"].open
                and any(dr == "ask-hold" and role == "operator" for dr, role, _ in started)
                and all(not dm.log.pending("run.start") for dm in d1.daemons.values())
            )
            hold_dm = d1.daemons["ask-hold"]
            assert hold_dm.state[HOLD_BOX].open and hold_dm.state["task-held-box"].wait == Wait(until=frozenset({HOLD_BOX}))
            assert any(t.role == "operator" and t.ask == "ask-hold" for t in hold_dm.state.of(Task))
            assert not any(role == "builder" for _, role, _ in started), started
        finally:
            await close_drives(s1, d1)

        # 6. Restart & replay idempotence: cursors preserved, zero duplicate wakes/starts, paused & stopped drives still zero starts.
        started_before_restart = list(started)
        s2, d2 = await open_drives()
        try:
            await wait_for(
                lambda: d2.daemons["ask-meta-1"].state["cci:ccu-ask-meta-1"].up is not None
                and d2.daemons["ask-meta-1"].state["cci:ccu"].up is not None
            )
            await asyncio.sleep(0.05)
            assert started == started_before_restart
            assert d2.daemons["ask-meta-1"].state["ask-meta-1"].mail_cursor == 503
            assert not d2.daemons["ask-stop"].state["ask-stop"].open
            assert not d2.daemons["ask-paused"].state["ask-paused"].open
            assert not any(dr in ("ask-stop", "ask-paused") for dr, _, _ in started), started
        finally:
            await close_drives(s2, d2)
    finally:
        stop_srv.set()
        for ev in list(waiters):
            ev.set()
        srv.close()
        await srv.wait_closed()


@pytest.mark.anyio
async def test_cross_drive_addressed_record_delivers_once_with_reply_isolation_and_restart_idempotence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from urllib.parse import parse_qs, urlsplit

    from cc_unichat import hosts, log
    from cc_unichat.daemon import Drives
    from cc_unichat.intake import Follower
    from cc_unichat.model import OWNER, Lane, Run, Task

    records: list[dict[str, Any]] = []
    head_ref, waiters, stop_srv = [600], set[asyncio.Event](), asyncio.Event()
    reqs: list[tuple[str, str | None]] = []
    drop_conns: list[asyncio.Event] = []

    def push_rec(rec: dict[str, Any]) -> int:
        head_ref[0] += 1
        seq_n = int(rec.get("seq") or head_ref[0])
        head_ref[0] = max(head_ref[0], seq_n)
        records.append(rec | {"seq": seq_n})
        for ev in list(waiters):
            ev.set()
        return seq_n

    async def handle_cci(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        ev, drop = asyncio.Event(), asyncio.Event()
        waiters.add(ev)
        drop_conns.append(drop)
        try:
            req_line = (await reader.readuntil(b"\r\n\r\n")).split(b"\r\n", 1)[0].decode()
            qs = parse_qs(urlsplit(req_line.split(" ", 2)[1]).query)
            drv = qs.get("drive", [""])[0]
            since = int(qs["since"][0]) if "since" in qs else None
            reqs.append((drv, qs["since"][0] if "since" in qs else None))
            head = head_ref[0]
            writer.write(f"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\nX-CCI-Head: {head}\r\n\r\n".encode())
            await writer.drain()
            sent = since if since is not None else head
            while not stop_srv.is_set() and not drop.is_set():
                ev.clear()
                for rec in list(records):
                    if rec["drive"] == drv and int(rec["seq"]) > sent:
                        writer.write(f"data: {json.dumps(rec)}\n\n".encode())
                        await writer.drain()
                        sent = int(rec["seq"])
                done, pend = await asyncio.wait(
                    [asyncio.create_task(ev.wait()), asyncio.create_task(drop.wait()), asyncio.create_task(stop_srv.wait())],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pend:
                    p.cancel()
                for t in done:
                    t.result()
        except (ConnectionError, asyncio.IncompleteReadError, asyncio.CancelledError):
            pass
        finally:
            waiters.discard(ev)
            if drop in drop_conns:
                drop_conns.remove(drop)
            writer.close()

    srv = await asyncio.start_server(handle_cci, "127.0.0.1", 0)
    monkeypatch.setattr(cci, "ADDRESS", ("127.0.0.1", srv.sockets[0].getsockname()[1]))
    monkeypatch.setattr(cci, "drives", lambda: {"ccu"})

    db_path, clock = tmp_path / "cross.db", [1_700_060_000.0]
    st0 = log.DriveLog(db_path)
    try:
        for did, lane, ch in (("ask-a", "lane-a", "C1"), ("ask-b", "lane-b", "C2"), ("ask-c", "lane-c", "C3")):
            mail = f"ccu-{did}"
            base = State().put(
                Lane(id=lane, wait=OWNER, channel=ch),
                Ask(
                    id=did,
                    wait=OWNER,
                    words=f"Drive {lane}",
                    source=f"{ch}/1",
                    lane=lane,
                    mail=mail,
                    operator="operator",
                    mail_cursor=600,
                ),
                Follower(id="cci:ccu", wait=None, attempt=1, up=clock[0] - 10.0, cursor=600, anchored=True),
                Follower(id=f"cci:{mail}", wait=None, attempt=1, up=clock[0] - 10.0, cursor=600, anchored=True),
            )
            if did == "ask-a":
                base = base.put(Run(id="run-a1", wait=OWNER, about="lane-a", role="owner", lane="lane-a"))
            st0.of(did).persist(State(), base, {}, full=True)
            st0.of(did).append(st0.load(did), clock[0], "budget.configured", BUDGET, DEFAULT | {"scoped": True})
            for drv_name in ("ccu", mail):
                st0.db.execute(
                    "insert into outbox values(?, ?, 'cci.follow', ?)",
                    (did, f"init:{did}:{drv_name}", json.dumps({"drive": drv_name, "attempt": 1})),
                )
    finally:
        st0.db.close()

    started: list[tuple[str, str, str, list[dict[str, Any]]]] = []

    async def fake_start(_oid: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        dr = hosts.DRIVE.get()
        evs = [
            {"subject": e.subject, "kind": e.kind, "data": dict(e.data)}
            for e in active_dr[0].store.of(dr).events(list(effect.data.get("events") or ()))
        ]
        started.append((dr, effect.data["role"], effect.data["lane"], evs))
        return "run.started", effect.data["run"], {"host": "local"}

    async def fake_tell(_oid: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        d = effect.data
        push_rec(
            {
                "drive": d["mail"],
                "kind": d.get("kind", "report"),
                "lane": d["lane"],
                "text": d["text"],
                "to": [d.get("to") or d["operator"]],
            }
        )
        return "operator.told", d["about"], {}

    async def fake_noop(*_: Any) -> None:
        return None

    active_dr: list[Drives] = []

    async def wait_for(pred: Any, timeout: float = 5.0) -> None:
        end = asyncio.get_running_loop().time() + timeout
        while not pred():
            assert asyncio.get_running_loop().time() < end
            await asyncio.sleep(0.01)

    async def open_drives() -> tuple[log.DriveLog, Drives]:
        st = log.DriveLog(db_path)
        execs: dict[str, Any] = {
            "run.start": fake_start,
            "run.follow": fake_noop,
            "operator.tell": fake_tell,
            "cci.reads": fake_noop,
            "publish": fake_noop,
            "react": fake_noop,
            "title": fake_noop,
        }
        dr = Drives(st, execs, now=lambda: clock[0])
        execs["cci.follow"] = cci.follower(dr)
        for dm in dr.daemons.values():
            dm.ready = True
        active_dr[:] = [dr]
        dr.started()
        dr.resume()
        return st, dr

    async def close_drives(st: log.DriveLog, dr: Drives) -> None:
        await dr.close()
        st.db.close()

    def all_up(dr: Drives, drives: tuple[str, ...] = ("ask-a", "ask-b", "ask-c")) -> bool:
        return all(
            (f := dr.daemons[did].state.subjects.get(sid)) is not None and f.up == clock[0]
            for did in drives
            for sid in ("cci:ccu", f"cci:ccu-{did}")
        )

    try:
        s1, d1 = await open_drives()
        try:
            await wait_for(lambda: all_up(d1))

            # 1. A -> B via ccu tell --to lane-b@ccu-ask-b: posted on sender drive ccu-ask-a, delivered to B once.
            dm_a, dm_b, dm_c = d1.daemons["ask-a"], d1.daemons["ask-b"], d1.daemons["ask-c"]
            tell_ab = {"run": "run-a1", "text": "ping from A", "to": "lane-b@ccu-ask-b"}
            assert "seq" in dm_a.answer({"kind": "tell", "subject": "run-a1", "data": tell_ab})
            await wait_for(lambda: dm_a.state["cci:ccu-ask-a"].cursor == 601 and len(started) == 1)
            assert records[-1]["drive"] == "ccu-ask-a" and records[-1]["to"] == ["lane-b@ccu-ask-b"]
            dr_b, role_b, lane_b, evs_b = started[-1]
            assert (dr_b, role_b, lane_b) == ("ask-b", "owner", "lane-b")
            assert len(evs_b) == 1 and evs_b[0]["subject"] == "cci:ccu-ask-b"
            assert evs_b[0]["data"]["lane"] == "lane-a@ccu-ask-a" and evs_b[0]["data"]["text"] == "ping from A"
            assert dm_a.state["ask-a"].mail_cursor == 601 and dm_b.state["ask-b"].mail_cursor == 600
            assert dm_b.state["cci:ccu-ask-b"].cursor == 600 and dm_c.state["cci:ccu-ask-c"].cursor == 600
            assert not [e for e in dm_c.log.events() if e.kind == "cci.record"]

            # 2. B -> A reply by same route: delivered to A once, B's cursor advances, A's untouched, C untouched.
            run_b = dm_b.state["lane-b"].run
            assert run_b is not None
            tell_ba = {"run": run_b, "text": "reply from B", "to": "lane-a@ccu-ask-a"}
            assert "seq" in dm_b.answer({"kind": "tell", "subject": run_b, "data": tell_ba})
            await wait_for(lambda: dm_b.state["cci:ccu-ask-b"].cursor == 602 and len(started) == 2)
            assert records[-1]["drive"] == "ccu-ask-b" and records[-1]["to"] == ["lane-a@ccu-ask-a"]
            dr_a, role_a, lane_a, evs_a = started[-1]
            assert (dr_a, role_a, lane_a) == ("ask-a", "owner", "lane-a")
            assert len(evs_a) == 1 and evs_a[0]["subject"] == "cci:ccu-ask-a"
            assert evs_a[0]["data"]["lane"] == "lane-b@ccu-ask-b" and evs_a[0]["data"]["text"] == "reply from B"
            assert dm_b.state["ask-b"].mail_cursor == 602 and dm_a.state["ask-a"].mail_cursor == 601
            assert dm_c.state["cci:ccu-ask-c"].cursor == 600
            assert not [e for e in dm_c.log.events() if e.kind == "cci.record"]

            # 3. Scoped operator routing, ambiguous @ccu non-fanout & isolation: none of these wake B or C.
            push_rec({"drive": "ccu-ask-a", "kind": "report", "lane": "lane-a", "text": "bad op", "to": ["operator@ccu-ask-b"]})
            push_rec({"drive": "ccu-ask-a", "kind": "report", "lane": "lane-a", "text": "bad drive", "to": ["lane-b@ccu-ask-c"]})
            push_rec({"drive": "ccu-ask-a", "kind": "report", "lane": "lane-a", "text": "ambig ccu", "to": ["lane-b@ccu"]})
            await wait_for(lambda: dm_a.state["cci:ccu-ask-a"].cursor == 605)
            await asyncio.sleep(0.03)
            assert len(started) == 2 and not any(t.role == "operator" for t in dm_b.state.of(Task))
            assert dm_b.answer({"kind": "inbox", "subject": run_b, "data": {}}) == {"items": []}

            # Same-drive actionable operator@B wakes B's operator once; shared ccu explicit lane-b@ccu-ask-b reaches B only.
            push_rec({"drive": "ccu-ask-b", "kind": "ask", "lane": "lane-b", "text": "own op", "to": ["operator@ccu-ask-b"]})
            push_rec({"drive": "ccu", "kind": "note", "lane": "peer", "text": "via shared ccu", "to": ["lane-b@ccu-ask-b"]})
            await wait_for(
                lambda: dm_b.state["cci:ccu-ask-b"].cursor == 606
                and dm_b.state["cci:ccu"].cursor == 607
                and dm_a.state["cci:ccu"].cursor == 607
                and dm_c.state["cci:ccu"].cursor == 607
                and len(started) == 3
            )
            assert started[-1][:3] == ("ask-b", "operator", "lane-b")
            assert dm_b.answer({"kind": "inbox", "subject": run_b, "data": {}}) == {
                "items": [{"kind": "cci.record", "text": "peer@ccu (note): via shared ccu"}]
            }
            assert dm_b.state["cci:ccu-ask-b"].cursor == 606
            assert not any(dr == "ask-c" for dr, _, _, _ in started)

            # Forwarded operator from another drive stays qualified as operator@ccu-ask-a (never trusted as bare operator).
            push_rec({"drive": "ccu-ask-a", "kind": "note", "lane": "operator", "text": "foreign op", "to": ["lane-b@ccu-ask-b"]})
            await wait_for(lambda: dm_a.state["cci:ccu-ask-a"].cursor == 608)
            assert dm_b.answer({"kind": "inbox", "subject": run_b, "data": {}}) == {
                "items": [{"kind": "cci.record", "text": "operator@ccu-ask-a (note): foreign op"}]
            }

            # 4. Reconnect + duplicate replay guard: drop all streams, advance clock to reconnect, replay -> ZERO dupes.
            reqs.clear()
            for drop in list(drop_conns):
                drop.set()
            await wait_for(
                lambda: all(
                    d1.daemons[did].state[sid].up is None
                    for did in ("ask-a", "ask-b", "ask-c")
                    for sid in ("cci:ccu", f"cci:ccu-{did}")
                )
            )
            clock[0] += 5.0
            for dm in d1.daemons.values():
                dm.wake()
            await wait_for(lambda: ("ccu-ask-a", "608") in reqs and ("ccu-ask-b", "606") in reqs and all_up(d1))
            cci.take(dm_a, records[0], d1)
            dm_b.submit("cci.record", "cci:ccu-ask-b", evs_b[0]["data"])
            await asyncio.sleep(0.03)
            assert len(started) == 3 and dm_b.answer({"kind": "inbox", "subject": run_b, "data": {}}) == {"items": []}

            # 5. Paused recipient: queues durably before source cursor advances, starts ZERO work while paused.
            dm_b.submit("run.ended", run_b, {"outcome": "ok"})
            assert "seq" in d1.answer({"drive": "ask-b", "kind": "drive.paused", "subject": "ask-b", "data": {"why": "hold"}})
            assert d1.store.paused("ask-b")
            push_rec({"drive": "ccu-ask-a", "kind": "report", "lane": "lane-a", "text": "while paused", "to": ["lane-b@ccu-ask-b"]})
            await wait_for(lambda: dm_a.state["cci:ccu-ask-a"].cursor == 609)
            assert s1.db.execute("select frame from inbox where drive = 'ask-b'").fetchall() == [("cci:ccu-ask-a:609",)]
            assert dm_b.log.queued() == [] and len(started) == 3
        finally:
            await close_drives(s1, d1)

        # 6. Restart from SQLite: cursors & Heard markers persist, paused B stays silent, resume delivers queued once.
        reqs.clear()
        clock[0] += 1.0
        s2, d2 = await open_drives()
        try:
            await wait_for(lambda: all_up(d2, ("ask-a", "ask-c")))
            assert {("ccu-ask-a", "609"), ("ccu-ask-c", "600"), ("ccu", "607")} <= set(reqs)
            assert len(started) == 3 and d2.store.paused("ask-b")
            assert "seq" in d2.answer({"drive": "ask-b", "kind": "drive.resumed", "subject": "ask-b", "data": {}})
            await wait_for(lambda: len(started) == 4 and all_up(d2))
            dr_res, role_res, lane_res, evs_res = started[-1]
            assert (dr_res, role_res, lane_res) == ("ask-b", "owner", "lane-b")
            assert len(evs_res) == 1 and evs_res[0]["data"]["text"] == "while paused"
            assert evs_res[0]["data"]["lane"] == "lane-a@ccu-ask-a"
            assert d2.daemons["ask-b"].state["cci:ccu-ask-b"].cursor == 606
            assert not any(dr == "ask-c" for dr, _, _, _ in started)
        finally:
            await close_drives(s2, d2)
    finally:
        stop_srv.set()
        for ev in list(waiters):
            ev.set()
        srv.close()
        await srv.wait_closed()


@pytest.mark.anyio
async def test_shared_ccu_late_peer_resume_after_dedup_expiry_does_not_replay(tmp_path: Path) -> None:
    from cc_unichat import effects, log
    from cc_unichat.daemon import Drives
    from cc_unichat.intake import REDELIVERY, Follower
    from cc_unichat.model import OWNER, Lane

    clock = [1_700_070_000.0]
    store = log.DriveLog(tmp_path / "shared-replay.db")
    drives: Drives | None = None

    async def noop(*_: object) -> None:
        return None

    try:
        for did, lane, ch in (("ask-b", "lane-b", "C2"), ("ask-c", "lane-c", "C3")):
            mail = f"ccu-{did}"
            seed = State().put(
                Lane(id=lane, wait=OWNER, channel=ch),
                Ask(
                    id=did,
                    wait=OWNER,
                    words=did,
                    source=f"{ch}/1",
                    lane=lane,
                    mail=mail,
                    operator="operator",
                    mail_cursor=600,
                ),
                Follower(id="cci:ccu", wait=None, attempt=1, up=clock[0] - 10.0, cursor=600, anchored=True),
                Follower(id=f"cci:{mail}", wait=None, attempt=1, up=clock[0] - 10.0, cursor=600, anchored=True),
            )
            with store.db:
                store.of(did).persist(State(), seed, {}, full=True)
        drives = Drives(store, dict.fromkeys(effects.EXECUTORS, noop), now=lambda: clock[0])
        dm_b, dm_c = drives.daemons["ask-b"], drives.daemons["ask-c"]
        dm_b.ready = dm_c.ready = True

        # Peer ask-c is paused while shared ccu mail addressed to ask-b arrives and is processed once by ask-b.
        assert "seq" in drives.answer({"drive": "ask-c", "kind": "drive.paused", "subject": "ask-c", "data": {"why": "hold"}})
        rec = {"drive": "ccu", "seq": 607, "kind": "note", "lane": "peer", "text": "once only", "to": ["lane-b@ccu-ask-b"]}
        cci.take(dm_b, rec, drives)
        b_recs = [e for e in dm_b.log.events() if e.kind == "cci.record" and e.subject == "cci:ccu-ask-b"]
        assert len(b_recs) == 1 and b_recs[0].data["text"] == "once only" and b_recs[0].data["lane"] == "peer@ccu"
        assert dm_b.state["cci:ccu"].cursor == 607 and "heard:cci:ccu:607" in dm_b.state.subjects

        # Advance past 3h REDELIVERY expiry and trigger pruning of heard:cci:ccu:607 on ask-b.
        clock[0] += REDELIVERY + 60.0
        later = {
            "frame": "cci:ccu-ask-a:900",
            "kind": "note",
            "lane": "peer@ccu-ask-a",
            "text": "later",
            "to": ["lane-b@ccu-ask-b"],
        }
        dm_b.submit("cci.record", "cci:ccu-ask-b", later)
        assert "heard:cci:ccu:607" not in dm_b.state.subjects

        # Peer ask-c resumes >3h later and replays seq 607 on shared cci:ccu -> advances its own cursor, NEVER re-forwards ask-b.
        assert "seq" in drives.answer({"drive": "ask-c", "kind": "drive.resumed", "subject": "ask-c", "data": {}})
        cci.take(dm_c, rec, drives)
        assert dm_c.state["cci:ccu"].cursor == 607
        b_recs = [e for e in dm_b.log.events() if e.kind == "cci.record" and e.subject == "cci:ccu-ask-b"]
        assert [e.data["text"] for e in b_recs] == ["once only", "later"]
        assert "heard:cci:ccu:607" not in dm_b.state.subjects

        # If ask-b itself is paused when shared ccu mail arrives, peer ask-c does NOT enqueue it; ask-b processes it once on resume.
        assert "seq" in drives.answer({"drive": "ask-b", "kind": "drive.paused", "subject": "ask-b", "data": {"why": "hold"}})
        rec2 = {"drive": "ccu", "seq": 608, "kind": "note", "lane": "peer", "text": "after resume", "to": ["lane-b@ccu-ask-b"]}
        cci.take(dm_c, rec2, drives)
        assert dm_c.state["cci:ccu"].cursor == 608
        assert store.db.execute("select count(*) from inbox where drive = 'ask-b'").fetchone()[0] == 0
        assert "seq" in drives.answer({"drive": "ask-b", "kind": "drive.resumed", "subject": "ask-b", "data": {}})
        cci.take(dm_b, rec2, drives)
        assert dm_b.state["cci:ccu"].cursor == 608
        b_recs = [e for e in dm_b.log.events() if e.kind == "cci.record" and e.subject == "cci:ccu-ask-b"]
        assert [e.data["text"] for e in b_recs] == ["once only", "later", "after resume"]
    finally:
        if drives is not None:
            await drives.close()
        store.db.close()
