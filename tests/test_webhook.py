from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import config, webhook
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import SLEPT, Daemon
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import Log
from cc_unichat.model import Effect, Event, State
from cc_unichat.reduce import reduce
from cc_unichat.webhook import facts, listen, secret, take
from tests.test_changes import H1, H2, built
from tests.test_config import git, layers, published

_ = layers

KEY = b"k" * 32
PULL = {
    "action": "synchronize",
    "pull_request": {
        "number": 7,
        "merged": False,
        "state": "open",
        "title": "fix: the flake",
        "body": None,
        "head": {"sha": H2, "ref": "fix"},
        "base": {"ref": "main"},
    },
    "repository": {"full_name": "o/r"},
}


class Recorder:
    def __init__(self, state: State) -> None:
        self.state, self.submitted = state, []

    def submit(self, kind: str, subject: str, data: dict[str, Any]) -> None:
        self.submitted.append((kind, subject, data))


def headers(body: bytes, event: str = "pull_request", key: bytes = KEY) -> dict[str, str]:
    signature = f"sha256={hmac.new(key, body, hashlib.sha256).hexdigest()}"
    return {"x-github-event": event, "x-github-delivery": "g1", "x-hub-signature-256": signature}


def test_each_delivery_kind_becomes_the_facts_a_change_reads() -> None:
    assert facts("pull_request", PULL) == {
        "numbers": [7],
        "action": "synchronize",
        "head": H2,
        "title": "fix: the flake",
        "body": "",
        "state": "open",
        "base": "main",
        "branch": "fix",
    }
    run = {"name": "ci", "conclusion": None, "status": "in_progress", "head_sha": H1, "pull_requests": [{"number": 7}]}
    assert facts("check_run", {"check_run": run}) == {"numbers": [7], "head": H1, "check": {"ci": "in_progress"}}
    assert facts("status", {"sha": H1, "context": "buildkite", "state": "failure"}) == {
        "numbers": [],
        "head": H1,
        "check": {"buildkite": "failure"},
    }
    review = {"user": {"login": "bot"}, "state": "changes_requested", "commit_id": H1}
    assert facts("pull_request_review", {"pull_request": {"number": 7}, "review": review}) == {
        "numbers": [7],
        "review": {"login": "bot", "state": "CHANGES_REQUESTED", "head": H1},
    }
    comment = {"issue": {"number": 7, "pull_request": {}}, "comment": {"body": "## Refresher"}}
    assert facts("issue_comment", comment) == {"numbers": [7], "comment": "## Refresher"}
    assert facts("issue_comment", {"issue": {"number": 7}, "comment": {"body": "x"}}) is None
    assert facts("push", {"ref": "refs/heads/main"}) is None


def test_an_unsigned_delivery_is_refused_and_one_naming_no_change_is_dropped() -> None:
    daemon = Recorder(built().state)
    body = json.dumps(PULL).encode()
    assert take(daemon, KEY, headers(body, key=b"wrong"), body) == 401
    other = json.dumps({**PULL, "pull_request": {**PULL["pull_request"], "number": 8}}).encode()
    assert take(daemon, KEY, headers(other), other) == 200
    assert daemon.submitted == []
    assert take(daemon, KEY, headers(body), body) == 200
    assert daemon.submitted == [
        ("github", "o/r", {"guid": "g1", "event": "pull_request", **facts("pull_request", PULL)})
    ]


def test_only_a_merge_into_the_config_repo_asks_for_its_fetch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(webhook, "found", lambda: ("o/r", Path("/clone"), H1))
    daemon, shut = Recorder(built().state), {**PULL["pull_request"], "number": 8, "state": "closed"}
    for repo, merged in (("o/r", True), ("o/other", True), ("o/r", False)):
        pull = {"pull_request": shut | {"merged": merged}, "repository": {"full_name": repo}}
        body = json.dumps(PULL | pull).encode()
        assert take(daemon, KEY, headers(body), body) == 200
    assert daemon.submitted == [("config.merged", "o/r", {"base": "main"})]
    merged = Event(seq=1, at=0.0, kind="config.merged", subject="o/r", data={"base": "main"})
    assert reduce(State(), merged)[1] == [Effect("config.fetch", {"base": "main"})]


@pytest.mark.anyio
async def test_a_config_fetch_rereads_the_merged_default_branch_and_skips_another_base(
    tmp_path: Path, layers: tuple[Path, Path]
) -> None:
    clone = published(tmp_path, "app", {"voice/gold.md": "# Old gold\n"})
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.raw("voice/gold.md") == "# Old gold\n"
    (source := tmp_path / "app-source" / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    git(tmp_path / "app-source", "commit", "-qam", "gold")
    fetch = EXECUTORS["config.fetch"]
    assert await fetch("e1", Effect("config.fetch", {"base": "release"}), State()) is None
    assert config.raw("voice/gold.md") == "# Old gold\n"
    assert await fetch("e2", Effect("config.fetch", {"base": "main"}), State()) is None
    assert config.raw("voice/gold.md") == source.read_text()


@pytest.mark.anyio
async def test_the_daemon_loop_serves_deliveries_and_catches_up_when_it_starts(tmp_path: Path) -> None:
    daemon, key = Recorder(built().state), secret(tmp_path)
    server = await listen(daemon, key, port=0)
    addr = server.sockets[0].getsockname()[:2]
    (await asyncio.open_connection(*addr))[1].close()
    for payload in (PULL, PULL | {"pull_request": PULL["pull_request"] | {"body": "x" * 100_000}}):
        body = json.dumps(payload).encode()
        head = b"".join(f"{k}: {v}\r\n".encode() for k, v in headers(body, key=key).items())
        reader, writer = await asyncio.open_connection(*addr)
        writer.write(b"POST /github HTTP/1.1\r\n" + head + f"Content-Length: {len(body)}\r\n\r\n".encode() + body)
        await writer.drain()
        assert (await reader.readline()).startswith(b"HTTP/1.1 200")
    server.close()
    assert [kind for kind, _, _ in daemon.submitted] == ["github.missed", "github", "github"]
    assert len(daemon.submitted[-1][2]["body"]) == 100_000
    assert (tmp_path / "webhook-secret").stat().st_mode & 0o777 == 0o600


@pytest.mark.anyio
async def test_the_daemon_loop_leaves_the_catch_up_to_the_cci_github_drive_when_a_repo_follows_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"follow": ["github"]}))
    daemon = Recorder(built().state)
    server = await listen(daemon, secret(tmp_path), port=0)
    server.close()
    await server.wait_closed()
    assert daemon.submitted == []


@pytest.mark.anyio
async def test_a_jump_of_the_wall_clock_past_the_monotonic_one_is_a_wake(tmp_path: Path) -> None:
    clock = {"now": 0.0}
    daemon = Daemon(Log(tmp_path / "log.db"), {}, lambda: clock["now"])
    daemon.submit("ruling", "merging", {"words": "w"})
    clock["now"] = SLEPT * 10
    daemon.submit("ruling", "merging", {"words": "w"})
    assert [event.kind for event in daemon.log.events()] == ["ruling", "host.woke", "ruling"]
