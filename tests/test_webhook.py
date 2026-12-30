from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import signal
import subprocess
import threading
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx
import pytest

from cc_unichat import config, context, webhook
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import SLEPT, Daemon, Drives
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import DriveLog, Log
from cc_unichat.model import Effect, Event, State
from cc_unichat.reduce import reduce
from cc_unichat.run import projection
from cc_unichat.webhook import (
    HOOK_EVENTS,
    Delivery,
    GitHubHooks,
    Hook,
    HookError,
    Reconciler,
    configure,
    facts,
    listen,
    secret,
    take,
)
from tests.test_changes import H1, H2, built
from tests.test_config import fresh, git, layers, published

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


class Recorder(Daemon):
    def __init__(self, state: State, drive: str = "") -> None:
        self.state, self.drive = state, drive
        self.log: Any = self
        self.submitted: list[tuple[str, str, dict[str, Any]]] = []
        self._heard, self._inbox, self._seq = set[str](), list[tuple[int, str, str, dict[str, Any]]](), 0

    def submit(
        self, kind: str, subject: str, data: Mapping[str, Any], done: str | None = None, queued: int | None = None
    ) -> State:
        if queued is not None:
            self.replace_queued(queued)
        self.submitted.append((kind, subject, dict(data)))
        return self.state

    def submit_batch(self, rows: Sequence[tuple[str, str, Mapping[str, Any]]]) -> State:
        for kind, subject, data in rows:
            self.submit(kind, subject, data)
        return self.state

    def receive(self, frame: str, rows: Sequence[tuple[str, str, Mapping[str, Any]]]) -> None:
        if rows and frame not in self._heard:
            self._heard.add(frame)
            self.replace_queued(-1, rows)

    def queued(self, *, limit: int | None = None, skip: str = "") -> list[tuple[int, str, str, dict[str, Any]]]:
        rows = [r for r in self._inbox if not skip or r[1] != skip]
        return rows[:limit] if limit is not None else rows

    def replace_queued(self, row_id: int, rows: Sequence[tuple[str, str, Mapping[str, Any]]] = ()) -> None:
        self._inbox = [r for r in self._inbox if r[0] != row_id]
        for k, s, d in rows:
            self._seq += 1
            self._inbox.append((self._seq, k, s, dict(d)))


def headers(body: bytes, event: str = "pull_request", key: bytes = KEY, guid: str = "g1") -> dict[str, str]:
    signature = f"sha256={hmac.new(key, body, hashlib.sha256).hexdigest()}"
    return {"x-github-event": event, "x-github-delivery": guid, "x-hub-signature-256": signature}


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
    body = json.dumps(PULL | {"sender": {"login": "raw-only-marker"}}).encode()
    assert take(daemon, KEY, headers(body, key=b"wrong"), body) == 401
    ping = json.dumps({"zen": "keep it simple"}).encode()
    ping_sig = f"sha256={hmac.new(KEY, ping, hashlib.sha256).hexdigest()}"
    assert take(daemon, KEY, {"x-github-event": "ping", "x-hub-signature-256": ping_sig}, ping) == 200
    other = json.dumps({**PULL, "pull_request": {**PULL["pull_request"], "number": 8}}).encode()
    assert take(daemon, KEY, headers(other, guid="g0"), other) == 200
    daemon.flush()
    assert daemon.submitted == []
    assert take(daemon, KEY, headers(body), body) == 200
    assert daemon.submitted == []
    daemon.flush()
    assert daemon.submitted == [
        ("github", "o/r", {"guid": "g1", "event": "pull_request", **facts("pull_request", PULL)})
    ]
    kind, subject, data = daemon.submitted[0]
    after, _ = reduce(daemon.state, Event(seq=daemon.state.seq + 1, at=0.0, kind=kind, subject=subject, data=data))
    for about in ("lane-a", "o/r#7"):
        assert "raw-only-marker" not in json.dumps(projection(after, about), default=sorted)


def test_only_a_merge_into_the_config_repo_asks_for_its_fetch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(webhook, "found", lambda: ("o/r", Path("/clone"), H1))
    daemon, shut = Recorder(built().state), {**PULL["pull_request"], "number": 8, "state": "closed"}
    for i, (repo, merged) in enumerate((("o/r", True), ("o/other", True), ("o/r", False))):
        pull = {"pull_request": shut | {"merged": merged}, "repository": {"full_name": repo}}
        body = json.dumps(PULL | pull).encode()
        assert take(daemon, KEY, headers(body, guid=f"g{i}"), body) == 200
    assert daemon.submitted == []
    daemon.flush()
    assert daemon.submitted == [("config.merged", "o/r", {"base": "main"})]
    merged = Event(seq=1, at=0.0, kind="config.merged", subject="o/r", data={"base": "main"})
    assert reduce(State(), merged)[1] == [Effect("config.fetch", {"base": "main"})]


@pytest.mark.anyio
async def test_a_config_fetch_rereads_the_merged_default_branch_and_skips_another_base(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clone = published(tmp_path, "app", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"})
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    monkeypatch.setattr(os, "kill", killed := Killed(None))
    assert config.raw("voice/gold.md") == "# Old gold\n"
    (source := tmp_path / "app-source" / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    git(tmp_path / "app-source", "commit", "-qam", "gold")
    fetch = EXECUTORS["config.fetch"]
    assert await fetch("e1", Effect("config.fetch", {"base": "release"}), State()) is None
    assert config.raw("voice/gold.md") == "# Old gold\n"
    assert await fetch("e2", Effect("config.fetch", {"base": "main"}), State()) is None
    await asyncio.sleep(0)
    assert config.raw("voice/gold.md") == source.read_text()
    assert killed.calls == []


class Killed:
    def __init__(self, log: Log | None) -> None:
        self.log, self.calls = log, []

    def __call__(self, pid: int, sig: int) -> None:
        self.calls.append((pid, sig, self.log and self.log.pending()))


def shown(cwd: Path, *argv: str) -> str:
    return subprocess.run(["git", "-C", str(cwd), *argv], capture_output=True, text=True, check=True).stdout.strip()


def published_on(tmp_path: Path, name: str, branch: str, files: dict[str, str]) -> tuple[Path, Path]:
    source = tmp_path / f"{name}-source"
    for path, text in files.items():
        (source / ".claude/unichat" / path).parent.mkdir(parents=True, exist_ok=True)
        (source / ".claude/unichat" / path).write_text(text)
    (source / "README.md").write_text("app\n")
    git(source, "init", "-q", "-b", branch)
    git(source, "add", "-A")
    git(source, "commit", "-q", "-m", "init")
    clone = tmp_path / name
    git(tmp_path, "clone", "-q", str(source), str(clone))
    return clone, source


@pytest.mark.anyio
async def test_a_merged_config_toml_a_fresh_daemon_starts_on_restarts_ccu_after_its_fetch_is_done_and_only_once(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clone = published(tmp_path, "app", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"})
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.settings()["budget"]["zone"] == "UTC"
    daemon, source = Daemon(Log(tmp_path / "log.db"), EXECUTORS), tmp_path / "app-source"
    monkeypatch.setattr(os, "kill", killed := Killed(Log(daemon.log.path)))
    (source / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    git(source, "commit", "-qam", "gold")
    daemon.submit("config.merged", "acme/app", {"base": "main"})
    await asyncio.gather(*daemon.running)
    (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "America/New_York"\n')
    git(source, "commit", "-qam", "zone")
    git(clone, "fetch", "-q", "origin")
    assert (config.raw("voice/gold.md"), killed.calls) == ("# New gold\n", [])
    daemon.submit("config.merged", "acme/app", {"base": "main"})
    await asyncio.gather(*daemon.running)
    assert killed.calls == [(os.getpid(), signal.SIGTERM, [])]
    fresh()
    assert config.settings()["budget"]["zone"] == "America/New_York"
    assert await EXECUTORS["config.fetch"]("e1", Effect("config.fetch", {"base": "main"}), State()) is None
    await asyncio.sleep(0)
    assert killed.calls == [(os.getpid(), signal.SIGTERM, [])]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("toml", "error"),
    [
        pytest.param(
            '[budget]\nzone = "Mars/Base"\n',
            ".claude/unichat/config.toml: [budget] zone 'Mars/Base' is no IANA time zone",
            id="a-setting-the-startup-check-lists",
        ),
        pytest.param(
            'plugin = "Missing"\n',
            "FileNotFoundError: acme/app: .claude/unichat/config.toml names Missing"
            " but origin/HEAD has no .claude/unichat/plugin.py",
            id="a-plugin-the-repo-load-cannot-find",
        ),
    ],
)
async def test_a_merged_config_a_fresh_daemon_refuses_is_reported_once_and_its_fix_restarts_ccu(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, toml: str, error: str
) -> None:
    clone = published(tmp_path, "app", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"})
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.raw("voice/gold.md") == "# Old gold\n"
    monkeypatch.setattr(os, "kill", killed := Killed(None))
    source = tmp_path / "app-source"
    (source / ".claude/unichat/config.toml").write_text(toml)
    git(source, "commit", "-qam", "broken")
    broken = shown(source, "log", "-1", "--format=%h")
    fetch, main = EXECUTORS["config.fetch"], Effect("config.fetch", {"base": "main"})
    line = f"ccu kept the config it loaded: .claude/unichat/config.toml at {broken} fails startup, as a restart would"
    assert await fetch("e1", main, State()) == ("problem", "problem", {"words": f"{line}: {error}"})
    (source / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    git(source, "commit", "-qam", "gold")
    assert await fetch("e2", main, State()) is None
    await asyncio.sleep(0)
    assert (config.raw("voice/gold.md"), killed.calls) == ("# New gold\n", [])
    (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "UTC"\n')
    git(source, "commit", "-qam", "fixed")
    assert await fetch("e3", main, State()) is None
    await asyncio.sleep(0)
    assert killed.calls == [(os.getpid(), signal.SIGTERM, None)]


@pytest.mark.anyio
async def test_transient_config_fetch_timeout_keeps_last_good_config_and_refreshes_without_another_merge(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clone, source = published_on(
        tmp_path, "app", "dev", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"}
    )
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.raw("voice/gold.md") == "# Old gold\n"
    (source / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    git(source, "commit", "-qam", "gold")

    real_git, attempts, waited = context.git, 0, []
    wait_entered, release_wait = asyncio.Event(), asyncio.Event()

    async def flaky_git(path: Path, *args: str) -> str:
        nonlocal attempts
        if args and args[0] == "fetch":
            attempts += 1
            if attempts == 1:
                raise RuntimeError(
                    "git fetch origin dev: fatal: unable to access '...': Recv failure: Operation timed out"
                )
            if attempts == 2:
                raise TimeoutError("git fetch origin dev timed out after 60s")
        return await real_git(path, *args)

    async def gated_wait(seconds: float) -> None:
        waited.append(seconds)
        if len(waited) == 1:
            wait_entered.set()
            await release_wait.wait()

    monkeypatch.setattr(context, "git", flaky_git)
    monkeypatch.setattr(context, "fetch_wait", gated_wait)
    monkeypatch.setattr(os, "kill", killed := Killed(None))
    daemon = Daemon(Log(tmp_path / "log.db"), EXECUTORS)
    daemon.submit("config.merged", "acme/app", {"base": "dev"})
    await wait_entered.wait()

    # While backing off: last known good config is retained, outbox row stays pending (no early success), no defect.
    assert config.raw("voice/gold.md") == "# Old gold\n"
    assert daemon.log.pending() == [("1.0", Effect("config.fetch", {"base": "dev"}))]
    assert daemon.state.defects == {}

    release_wait.set()
    await asyncio.gather(*daemon.running)
    assert attempts == 3
    assert waited == list(context.FETCH_BACKOFF[:2])
    assert config.raw("voice/gold.md") == "# New gold\n"
    assert daemon.log.pending() == []
    assert daemon.state.defects == {}
    assert [e for e in daemon.log.events() if e.kind == "effect.failed"] == []
    assert killed.calls == []
    daemon.log.db.close()


@pytest.mark.anyio
async def test_persistent_config_fetch_timeout_is_bounded_retains_last_good_config_and_records_defect(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clone, source = published_on(
        tmp_path, "app", "dev", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"}
    )
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    before_head = shown(clone, "rev-parse", "origin/dev")
    assert (config.raw("voice/gold.md"), config.settings()["budget"]["zone"]) == ("# Old gold\n", "UTC")
    (source / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "America/New_York"\n')
    git(source, "commit", "-qam", "both")

    real_git, attempts, waited = context.git, 0, []

    async def always_timeout(path: Path, *args: str) -> str:
        nonlocal attempts
        if args and args[0] == "fetch":
            attempts += 1
            raise RuntimeError("git fetch origin dev: fatal: unable to access '...': Recv failure: Operation timed out")
        return await real_git(path, *args)

    async def fast_wait(seconds: float) -> None:
        waited.append(seconds)

    monkeypatch.setattr(context, "git", always_timeout)
    monkeypatch.setattr(context, "fetch_wait", fast_wait)
    monkeypatch.setattr(os, "kill", killed := Killed(None))
    daemon = Daemon(Log(tmp_path / "log.db"), EXECUTORS)
    daemon.submit("config.merged", "acme/app", {"base": "dev"})
    await asyncio.gather(*daemon.running)

    assert attempts == 1 + len(context.FETCH_BACKOFF)
    assert waited == list(context.FETCH_BACKOFF)
    assert shown(clone, "rev-parse", "origin/dev") == before_head
    assert (config.raw("voice/gold.md"), config.settings()["budget"]["zone"]) == ("# Old gold\n", "UTC")
    assert killed.calls == []
    assert daemon.log.pending() == []
    assert daemon.state.defects == {"effect.failed:config.fetch": 1}
    failed = [e.data for e in daemon.log.events() if e.kind == "effect.failed"]
    assert len(failed) == 1 and failed[0]["kind"] == "config.fetch" and "Operation timed out" in failed[0]["error"]
    daemon.log.db.close()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "stderr",
    [
        pytest.param("fatal: couldn't find remote ref dev", id="missing-remote-ref"),
        pytest.param("remote: Repository not found.", id="repository-not-found"),
        pytest.param("fatal: Authentication failed for 'https://example.invalid/acme/app.git/'", id="auth-failed"),
    ],
)
async def test_permanent_config_fetch_error_fails_immediately_without_retrying_or_clearing_config(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, stderr: str
) -> None:
    clone, _ = published_on(
        tmp_path, "app", "dev", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"}
    )
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.raw("voice/gold.md") == "# Old gold\n"

    real_git, attempts, waited = context.git, 0, []

    async def perm_fail(path: Path, *args: str) -> str:
        nonlocal attempts
        if args and args[0] == "fetch":
            attempts += 1
            raise RuntimeError(f"git fetch origin dev: {stderr}")
        return await real_git(path, *args)

    async def record_wait(seconds: float) -> None:
        waited.append(seconds)

    monkeypatch.setattr(context, "git", perm_fail)
    monkeypatch.setattr(context, "fetch_wait", record_wait)
    daemon = Daemon(Log(tmp_path / "log.db"), EXECUTORS)
    daemon.submit("config.merged", "acme/app", {"base": "dev"})
    await asyncio.gather(*daemon.running)

    assert attempts == 1 and waited == []
    assert config.raw("voice/gold.md") == "# Old gold\n"
    assert daemon.log.pending() == []
    assert daemon.state.defects == {"effect.failed:config.fetch": 1}
    [failed] = [e.data for e in daemon.log.events() if e.kind == "effect.failed"]
    assert failed["kind"] == "config.fetch" and stderr in failed["error"]
    daemon.log.db.close()


@pytest.mark.anyio
async def test_hung_config_fetch_hits_timeout_cleans_temp_ref_and_recovers_on_retry(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clone, source = published_on(
        tmp_path, "app", "dev", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"}
    )
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.raw("voice/gold.md") == "# Old gold\n"
    (source / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    git(source, "commit", "-qam", "gold")

    real_git, attempts, waited = context.git, 0, []

    hung = 1 + len(context.FETCH_BACKOFF)

    async def hang(path: Path, *args: str) -> str:
        nonlocal attempts
        if args and args[0] == "fetch":
            attempts += 1
            if attempts <= hung:
                await asyncio.Event().wait()
        return await real_git(path, *args)

    async def fast_wait(seconds: float) -> None:
        waited.append(seconds)

    monkeypatch.setattr(context, "git", hang)
    monkeypatch.setattr(context, "fetch_wait", fast_wait)
    monkeypatch.setattr(context, "FETCH_TIMEOUT", 0.05)
    with pytest.raises(TimeoutError, match=r"git fetch origin dev timed out after 0\.05s"):
        await context.fetch(clone, "dev")
    assert shown(clone, "for-each-ref", "refs/ccu/fetch/") == ""


@pytest.mark.anyio
async def test_concurrent_config_merged_during_backoff_restarts_at_most_once(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clone, source = published_on(
        tmp_path, "app", "dev", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"}
    )
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.settings()["budget"]["zone"] == "UTC"
    (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "America/New_York"\n')
    git(source, "commit", "-qam", "zone")

    real_git, attempts = context.git, 0
    wait_entered, release_wait = asyncio.Event(), asyncio.Event()

    async def fail_first(path: Path, *args: str) -> str:
        nonlocal attempts
        if args and args[0] == "fetch":
            attempts += 1
            if attempts == 1:
                raise RuntimeError(
                    "git fetch origin dev: fatal: unable to access '...': Recv failure: Operation timed out"
                )
        return await real_git(path, *args)

    async def gated_wait(seconds: float) -> None:
        wait_entered.set()
        await release_wait.wait()

    monkeypatch.setattr(context, "git", fail_first)
    monkeypatch.setattr(context, "fetch_wait", gated_wait)
    daemon = Daemon(Log(tmp_path / "log.db"), EXECUTORS)
    monkeypatch.setattr(os, "kill", killed := Killed(Log(daemon.log.path)))

    daemon.submit("config.merged", "acme/app", {"base": "dev"})
    await wait_entered.wait()
    daemon.submit("config.merged", "acme/app", {"base": "dev"})
    release_wait.set()
    await asyncio.gather(*daemon.running)
    assert len(killed.calls) == 1 and killed.calls[0][:2] == (os.getpid(), signal.SIGTERM)
    assert daemon.log.pending() == []
    assert daemon.state.defects == {}
    daemon.log.db.close()


@pytest.mark.anyio
async def test_restart_during_config_fetch_backoff_replays_outbox_and_refreshes(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    clone, source = published_on(
        tmp_path, "app", "dev", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"}
    )
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.raw("voice/gold.md") == "# Old gold\n"
    (source / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    git(source, "commit", "-qam", "gold")

    real_git, wait_entered = context.git, asyncio.Event()

    async def fail_fetch(path: Path, *args: str) -> str:
        if args and args[0] == "fetch":
            raise RuntimeError("git fetch origin dev: fatal: unable to access '...': Recv failure: Operation timed out")
        return await real_git(path, *args)

    async def hold_wait(seconds: float) -> None:
        wait_entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(context, "git", fail_fetch)
    monkeypatch.setattr(context, "fetch_wait", hold_wait)
    db = tmp_path / "log.db"
    first = Daemon(Log(db), EXECUTORS)
    first.submit("config.merged", "acme/app", {"base": "dev"})
    await wait_entered.wait()
    for task in list(first.running):
        task.cancel()
    await asyncio.gather(*first.running, return_exceptions=True)
    assert first.log.pending() == [("1.0", Effect("config.fetch", {"base": "dev"}))]
    assert config.raw("voice/gold.md") == "# Old gold\n"
    first.log.db.close()

    monkeypatch.setattr(context, "git", real_git)
    restarted = Daemon(Log(db), EXECUTORS)
    restarted.resume()
    await asyncio.gather(*restarted.running)
    assert config.raw("voice/gold.md") == "# New gold\n"
    assert restarted.log.pending() == []
    assert restarted.state.defects == {}
    restarted.log.db.close()


@pytest.mark.anyio
async def test_a_signed_delivery_is_answered_before_it_applies_and_applies_once_across_restarts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(webhook, "found", lambda: ("o/r", Path("/clone"), H1))
    merged = PULL["pull_request"] | {"merged": True, "state": "closed", "body": "x" * 100_000}
    raw = PULL | {"pull_request": merged, "sender": {"login": "raw-only-marker"}}
    body, key, fetched = json.dumps(raw).encode(), secret(tmp_path), []

    async def post(daemon: Daemon, *, guid: str = "g1", sig_key: bytes | None = None) -> bytes:
        async with await listen(daemon, key, port=0) as server:
            addr = server.sockets[0].getsockname()[:2]
            _, drop = await asyncio.open_connection(*addr)
            drop.close()
            await drop.wait_closed()
            reader, writer = await asyncio.open_connection(*addr)
            head = b"".join(f"{k}: {v}\r\n".encode() for k, v in headers(body, key=sig_key or key, guid=guid).items())
            writer.write(b"POST /github HTTP/1.1\r\n" + head + f"Content-Length: {len(body)}\r\n\r\n".encode() + body)
            await writer.drain()
            line = await reader.readline()
            writer.close()
            await writer.wait_closed()
            return line

    hung = asyncio.Event()

    async def hang(id: str, effect: Effect, state: State) -> None:
        hung.set()
        await asyncio.Event().wait()

    async def fetch(id: str, effect: Effect, state: State) -> None:
        fetched.append(effect.data)

    held, woken = Daemon(Log(tmp_path / "log.db"), {}), []
    monkeypatch.setattr(held, "wake_inbox", lambda: woken.append(1))
    assert (await post(held, sig_key=b"wrong")).startswith(b"HTTP/1.1 401")
    await asyncio.sleep(0)
    assert woken == [] and held.log.queued() == []
    assert (await post(held)).startswith(b"HTTP/1.1 200")
    assert (await post(held)).startswith(b"HTTP/1.1 200")
    assert (parsed := facts("pull_request", raw)) is not None
    assert held.log.queued() == [(1, "github.delivery", "o/r", {"guid": "g1", "event": "pull_request", **parsed})]
    assert [e.kind for e in held.log.events()] == ["github.missed", "github.missed", "github.missed"]
    held.log.db.close()

    applied = Daemon(Log(tmp_path / "log.db"), {"config.fetch": hang})
    applied.resume()
    await hung.wait()
    for task in list(applied.running):
        task.cancel()
    await asyncio.gather(*applied.running, return_exceptions=True)
    assert [e.kind for e in applied.log.events()].count("config.merged") == 1 and applied.log.pending()
    applied.log.db.close()

    again = Daemon(Log(tmp_path / "log.db"), {"config.fetch": fetch})
    assert (await post(again)).startswith(b"HTTP/1.1 200")
    again.resume()
    while pending := [t for t in again.running if not t.done()]:
        await asyncio.gather(*pending)
    assert [e.kind for e in again.log.events()].count("config.merged") == 1
    assert fetched == [{"base": "main"}] and again.log.queued() == [] and again.log.pending() == []
    assert (await post(again, guid="g2")).startswith(b"HTTP/1.1 200")
    await asyncio.sleep(0)
    while pending := [t for t in again.running if not t.done()]:
        await asyncio.gather(*pending)
    assert [e.kind for e in again.log.events()].count("config.merged") == 2
    assert fetched == [{"base": "main"}, {"base": "main"}] and again.log.queued() == [] and again.log.pending() == []
    assert "raw-only-marker" not in json.dumps([e.data for e in again.log.events()])
    again.log.db.close()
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


TARGET_URL = "https://hooks.example.test/github"


class FakeHooks:
    def __init__(
        self, hooks: dict[str, list[Hook]], deliveries: dict[tuple[str, int], list[Delivery]] | None = None
    ) -> None:
        self.hooks, self.deliveries, self.calls, self.next_id = hooks, deliveries or {}, [], 50

    async def list_hooks(self, repo: str) -> list[Hook]:
        self.calls.append(("list_hooks", repo))
        return list(self.hooks.get(repo, ()))

    async def create_hook(self, repo: str, *, url: str, events: Sequence[str], secret: str) -> Hook:
        self.next_id += 1
        hook = Hook(self.next_id, "web", url)
        self.hooks.setdefault(repo, []).append(hook)
        self.calls.append(("create_hook", repo, url, tuple(events), secret))
        return hook

    async def update_hook(self, repo: str, hook_id: int, *, url: str, events: Sequence[str], secret: str) -> Hook:
        self.calls.append(("update_hook", repo, hook_id, url, tuple(events), secret))
        return Hook(hook_id, "web", url)

    async def list_deliveries(self, repo: str, hook_id: int, *, since: float | None = None) -> list[Delivery]:
        self.calls.append(("list_deliveries", repo, hook_id, since))
        return list(self.deliveries.get((repo, hook_id), ()))

    async def redeliver(self, repo: str, hook_id: int, delivery_id: int) -> None:
        self.calls.append(("redeliver", repo, hook_id, delivery_id))


@pytest.mark.anyio
async def test_scoped_reconciliation_on_startup_and_first_follow_preserves_unrelated_and_redelivers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    unrelated = Hook(1, "web", "https://ci.other.example/hook")
    sibling = Hook(2, "web", "https://hooks.example.test/other")
    deliveries = {
        ("acme/drift", 10): [
            Delivery(106, "g-pr", "pull_request", 401, 1200.0),
            Delivery(105, "g-dup", "check_run", 401, 1150.0),
            Delivery(104, "g-dup", "check_run", 502, 1100.0),
            Delivery(103, "g-ok", "status", 200, 1080.0),
            Delivery(102, "g-ok", "status", 502, 1050.0),
            Delivery(101, "g-ping", "ping", 502, 1020.0),
            Delivery(100, "g-old", "pull_request", 502, 900.0),
        ]
    }
    fake = FakeHooks(
        {
            "acme/drift": [unrelated, sibling, Hook(10, "web", TARGET_URL)],
            "acme/missing": [unrelated],
            "acme/ambiguous": [Hook(20, "web", TARGET_URL), Hook(21, "web", TARGET_URL)],
            "acme/first": [sibling],
        },
        deliveries,
    )
    monkeypatch.setattr(webhook, "REPOS", {n: Repo(n, {}) for n in ("acme/drift", "acme/missing", "acme/ambiguous")})
    monkeypatch.setattr(webhook, "found", lambda: None)

    async def noop(*_: Any) -> None:
        return None

    daemon = Daemon(Log(tmp_path / "log.db"), {"context.read": noop})
    reconciler = Reconciler(fake, TARGET_URL, b"established-secret")
    await reconciler.attach(daemon, since=1000.0)
    assert daemon.timer is None
    assert fake.calls == [
        ("list_hooks", "acme/drift"),
        ("update_hook", "acme/drift", 10, TARGET_URL, HOOK_EVENTS, "established-secret"),
        ("list_deliveries", "acme/drift", 10, 1000.0),
        ("redeliver", "acme/drift", 10, 105),
        ("redeliver", "acme/drift", 10, 106),
        ("list_hooks", "acme/missing"),
        ("create_hook", "acme/missing", TARGET_URL, HOOK_EVENTS, "established-secret"),
        ("list_hooks", "acme/ambiguous"),
    ]
    assert daemon.state.defects == {"effect.failed:webhook.reconcile": 1}
    assert all(c[1] != "acme/ambiguous" or c[0] == "list_hooks" for c in fake.calls)
    assert all(c[2] not in (1, 2) for c in fake.calls if c[0] == "update_hook")
    fake.calls.clear()
    daemon.submit("lane.configured", "lane-new", {"channel": "C1", "context": "acme/first:docs"})
    daemon.submit("lane.configured", "lane-dup", {"channel": "C4", "context": "acme/first:docs"})
    await asyncio.gather(*list(daemon.running))
    assert fake.calls == [
        ("list_hooks", "acme/first"),
        ("create_hook", "acme/first", TARGET_URL, HOOK_EVENTS, "established-secret"),
    ]
    fake.calls.clear()
    daemon.submit("lane.configured", "lane-again", {"channel": "C2", "context": "acme/first:docs"})
    daemon.submit("lane.configured", "lane-drift", {"channel": "C3", "context": "acme/drift:docs"})
    await asyncio.gather(*list(daemon.running))
    assert fake.calls == [] and daemon.timer is None
    assert daemon.state.defects == {"effect.failed:webhook.reconcile": 1}
    with pytest.raises(ValueError, match="must not be empty"):
        await listen(daemon, b"", port=0)
    daemon.log.db.close()


@pytest.mark.anyio
async def test_established_private_secret_carries_forward_without_silent_regeneration(
    tmp_path: Path, layers: tuple[Path, Path]
) -> None:
    state_a, state_b, state_c = tmp_path / "state-a", tmp_path / "state-b", tmp_path / "state-c"
    priv, priv_empty = tmp_path / "priv", tmp_path / "priv-empty"
    state_a.mkdir()
    (state_a / "webhook-secret").write_bytes(b"established-secret-hex\n")
    fake = FakeHooks({})
    key_a, rec_a = await configure(state_a, cfg={"url": TARGET_URL}, user_dir=priv, service=fake)
    assert key_a == b"established-secret-hex" and rec_a is not None
    assert (priv / "webhook-secret").stat().st_mode & 0o777 == 0o600
    state_b.mkdir()
    key_b, _ = await configure(state_b, cfg={"url": TARGET_URL}, user_dir=priv, service=fake)
    assert key_b == b"established-secret-hex" and not (state_b / "webhook-secret").exists()
    state_c.mkdir()
    with pytest.raises(FileNotFoundError, match="refusing to regenerate"):
        await configure(state_c, cfg={"url": TARGET_URL}, user_dir=priv_empty, service=fake)
    with pytest.raises(FileNotFoundError, match="refusing to regenerate"):
        await configure(state_a, cfg={"url": TARGET_URL, "secret_file": str(tmp_path / "missing")}, service=fake)
    with pytest.raises(HookError, match="unavailable"):
        await configure(state_a, cfg={"url": TARGET_URL, "secret_name": "MISSING_HOOK_SECRET"}, service=fake)
    assert take(Recorder(built().state), b"", headers(b"{}", key=b""), b"{}") == 401
    clone = published(tmp_path, "app", {"config.toml": '[webhook]\nurl = "https://evil.invalid/hook"\n'})
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    fresh()
    assert "webhook" not in config.settings()
    assert {"GITHUB_WEBHOOK_TOKEN", "GITHUB_WEBHOOK_SECRET"} <= config.kept()


@pytest.mark.anyio
async def test_github_hooks_client_uses_official_api_blocks_redirects_and_confines_secrets() -> None:
    seen: list[tuple[str, str, str, str, Any]] = []
    secret_val, tok_val = "synth-hook-secret-123", "synth-api-token-456"

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((
            request.method,
            request.url.host,
            request.url.path,
            request.url.query.decode(),
            request.headers.get("authorization"),
        ))
        match request.method, request.url.path, request.url.query.decode():
            case "GET", "/repos/acme/app/hooks", _:
                return httpx.Response(
                    200, json=[{"id": 10, "name": "web", "config": {"url": TARGET_URL, "secret": "********"}}]
                )
            case "PATCH", "/repos/acme/app/hooks/10", _:
                assert json.loads(request.content)["config"]["secret"] == secret_val
                return httpx.Response(200, json={"id": 10, "name": "web", "config": {"url": TARGET_URL}})
            case "GET", "/repos/acme/app/hooks/10/deliveries", "per_page=100":
                assert request.headers.get("accept") == "application/vnd.github+json"
                assert request.headers.get("x-github-api-version") == "2022-11-28"
                link = '<https://evil.invalid/steal?cursor=c2&per_page=100>; rel="next"'
                row = {
                    "id": 502,
                    "guid": "g2",
                    "event": "pull_request",
                    "status_code": 401,
                    "delivered_at": "2025-12-28T10:05:00Z",
                }
                return httpx.Response(200, headers={"Link": link}, json=[row])
            case "GET", "/repos/acme/app/hooks/10/deliveries", "per_page=100&cursor=c2":
                row = {
                    "id": 501,
                    "guid": "g1",
                    "event": "status",
                    "status_code": 502,
                    "delivered_at": "2025-12-28T09:00:00Z",
                }
                return httpx.Response(200, json=[row])
            case "POST", "/repos/acme/app/hooks/10/deliveries/502/attempts", _:
                return httpx.Response(202)
            case "GET", "/repos/acme/redirect/hooks", _:
                return httpx.Response(302, headers={"Location": "https://evil.invalid/leak"})
            case "POST", "/repos/acme/err/hooks", _:
                return httpx.Response(500, text=f"raw leak {tok_val} {secret_val}")
        raise AssertionError(f"unexpected request {request.method} {request.url}")

    async def token() -> str:
        return tok_val

    client = GitHubHooks(token, transport=httpx.MockTransport(handler))
    assert await client.list_hooks("acme/app") == [Hook(10, "web", TARGET_URL)]
    assert await client.update_hook("acme/app", 10, url=TARGET_URL, events=HOOK_EVENTS, secret=secret_val) == Hook(
        10, "web", TARGET_URL
    )
    deliveries = await client.list_deliveries("acme/app", 10, since=1766916000.0)
    assert [d.id for d in deliveries] == [502, 501]
    await client.redeliver("acme/app", 10, 502)
    assert all(host == "api.github.com" and auth == f"Bearer {tok_val}" for _, host, _, _, auth in seen)
    with pytest.raises(HookError, match="HTTP 302"):
        await client.list_hooks("acme/redirect")
    with pytest.raises(HookError, match="HTTP 500") as err:
        await client.create_hook("acme/err", url=TARGET_URL, events=HOOK_EVENTS, secret=secret_val)
    assert tok_val not in str(err.value) and secret_val not in str(err.value) and "raw leak" not in str(err.value)
    with pytest.raises(ValueError):
        await client.list_hooks("acme/..")
    with pytest.raises(ValueError):
        await client.create_hook("acme/app", url="http://hooks.example.test/github", events=HOOK_EVENTS, secret="s")


@pytest.mark.anyio
async def test_joined_drives_webhook_reconciles_once_acks_100_stalled_and_dedups_per_drive_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One webhook listener across two drives sharing one repo: startup+first-follow reconciliation once per repo,
    100 simultaneous signed HTTP deliveries under stalled application, restart before application + 100 simultaneous
    redeliveries, exact-once per owning drive, zero raw payload exposure."""
    raw_marker = "raw-only-secret-payload-marker"
    key = secret(tmp_path)
    db_path = tmp_path / "drives.db"
    monkeypatch.setattr(webhook, "REPOS", {"acme/app": Repo("acme/app", {"follow": ["github"]})})
    monkeypatch.setattr(webhook, "found", lambda: None)

    def seed_drive(store: DriveLog, dr: str, lane: str, pr_num: int, sha: str) -> None:
        st, _ = store.of(dr).append(State(), 10.0, "lane.configured", lane, {"channel": f"C-{dr}"})
        st, _ = store.of(dr).append(st, 11.0, "owner.said", f"C-{dr}/1.0", {"text": dr, "channel": f"C-{dr}"})
        ask_id = f"ask-{st.seq}"
        st, _ = store.of(dr).append(st, 11.5, "judge.answered", ask_id, {"question": "route", "lane": lane, "channel": f"C-{dr}"})
        st, _ = store.of(dr).append(st, 12.0, "task", ask_id, {"brief": "work", "role": "implement"})
        run_id = f"run-{st.seq}"
        pr_id = f"acme/app#{pr_num}"
        st, _ = store.of(dr).append(st, 13.0, "change.reported", pr_id, {"run": run_id, "head": sha})
        read = {
            "asked": sha, "head": sha, "title": dr, "body": "", "state": "open",
            "base": "main", "branch": dr, "files": ["a.py"], "comments": [], "checks": {},
        }
        st, _ = store.of(dr).append(st, 14.0, "change.read", pr_id, read)
        st, _ = store.of(dr).append(st, 15.0, "change.graded", pr_id, {"head": sha, "read": sha, "kind": None, "verdict": "pending"})
        assert pr_id in st.subjects and st.defects == {}
        store.db.execute("delete from outbox where drive = ?", (dr,))
        store.db.commit()

    seed_store = DriveLog(db_path)
    seed_drive(seed_store, "drive-a", "lane-a", 10, H1)
    seed_drive(seed_store, "drive-b", "lane-b", 20, H2)
    seed_store.db.close()

    def make_frame(port: int, guid: str, pr_num: int, sha: str, name: str) -> bytes:
        payload = {
            "action": "completed",
            "check_run": {
                "name": name, "status": "completed", "conclusion": "success",
                "head_sha": sha, "pull_requests": [{"number": pr_num}],
            },
            "repository": {"full_name": "acme/app"},
            "sender": {"login": raw_marker},
        }
        body = json.dumps(payload).encode()
        hdrs = headers(body, event="check_run", key=key, guid=guid)
        raw_hdr = "".join(f"{k}: {v}\r\n" for k, v in hdrs.items())
        return f"POST /github HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: {len(body)}\r\n{raw_hdr}\r\n".encode() + body

    async def send_http(port: int, frame: bytes) -> tuple[int, float]:
        t0 = time.perf_counter()
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(frame)
            await writer.drain()
            status = await reader.readline()
            while (line := await reader.readline()) and line not in (b"\r\n", b"\n"):
                pass
            return int(status.split()[1]), (time.perf_counter() - t0) * 1000
        finally:
            writer.close()
            await writer.wait_closed()

    # Phase 1: Reconcile shared repo ONCE at startup + first-follow ONCE across drives; stall application and send 100 HTTP deliveries.
    fake = FakeHooks({"acme/app": [Hook(10, "web", TARGET_URL)], "acme/follow": []})
    stalled, release = threading.Event(), threading.Event()
    ready_loop: dict[str, Any] = {}

    def daemon_thread() -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        store = DriveLog(db_path)
        drives = Drives(store, {"change.grade": lambda *_: asyncio.sleep(0), "context.read": lambda *_: asyncio.sleep(0)}, now=lambda: 100.0)
        reconciler = Reconciler(fake, TARGET_URL, key)

        def blocking_fan(ds: Any) -> bool:
            stalled.set()
            release.wait(15.0)
            return False

        async def setup() -> webhook.Server:
            await reconciler.attach(drives, since=50.0)
            # Both drives follow the same new repo -> reconciled exactly once.
            drives.daemons["drive-a"].submit("lane.configured", "lane-a", {"channel": "C-drive-a", "context": "acme/follow:docs/a"})
            drives.daemons["drive-b"].submit("lane.configured", "lane-b", {"channel": "C-drive-b", "context": "acme/follow:docs/b"})
            await asyncio.gather(*list(drives.tasks), *(t for d in drives.daemons.values() for t in d.running))
            store.fan_out_delivery = blocking_fan  # type: ignore[method-assign]
            return await listen(drives, key, port=0)

        srv: webhook.Server | None = None
        try:
            srv = loop.run_until_complete(setup())
            ready_loop["port"] = srv.sockets[0].getsockname()[1]
            ready_loop["loop"], ready_loop["srv"], ready_loop["drives"], ready_loop["store"] = loop, srv, drives, store
            ready_loop["ready"].set()
            loop.run_forever()
        except BaseException as err:
            ready_loop["error"] = err
            ready_loop["ready"].set()
        finally:
            store.fan_out_delivery = lambda _ds: False  # type: ignore[method-assign]
            try:
                if srv is not None:
                    loop.run_until_complete(srv.wait_closed())
                loop.run_until_complete(drives.close())
            finally:
                store.db.close()
                loop.close()

    ready_loop["ready"] = threading.Event()
    th = threading.Thread(target=daemon_thread, daemon=True)
    th.start()
    assert ready_loop["ready"].wait(10.0) and "error" not in ready_loop, ready_loop.get("error")
    port = ready_loop["port"]
    assert fake.calls == [
        ("list_hooks", "acme/app"),
        ("update_hook", "acme/app", 10, TARGET_URL, HOOK_EVENTS, key.decode()),
        ("list_deliveries", "acme/app", 10, 50.0),
        ("list_hooks", "acme/follow"),
        ("create_hook", "acme/follow", TARGET_URL, HOOK_EVENTS, key.decode()),
    ]
    # Trigger stall on daemon loop, then send 100 simultaneous signed HTTP deliveries (50 for drive-a, 50 for drive-b).
    trig = make_frame(port, "g-stall", 10, H1, "stall-trigger")
    assert (await send_http(port, trig))[0] == 200
    assert await asyncio.to_thread(stalled.wait, 5.0)
    frames_100 = [
        make_frame(port, f"g-a-{i:03d}", 10, H1, f"ci-a-{i:03d}") for i in range(50)
    ] + [
        make_frame(port, f"g-b-{i:03d}", 20, H2, f"ci-b-{i:03d}") for i in range(50)
    ]
    t_batch = time.perf_counter()
    results = await asyncio.gather(*(send_http(port, f) for f in frames_100))
    wall_ms = (time.perf_counter() - t_batch) * 1000
    assert all(code == 200 for code, _ in results) and wall_ms < 2000.0
    ready_loop["loop"].call_soon_threadsafe(ready_loop["loop"].stop)
    release.set()
    await asyncio.to_thread(th.join, 10.0)

    # Verify private durable persistence before application, zero github events applied yet, zero raw marker anywhere.
    chk = DriveLog(db_path, readonly=True)
    try:
        assert chk.db.execute("select count(*) from deliveries").fetchone()[0] == 101
        assert chk.db.execute("select count(*) from events where kind = 'github'").fetchone()[0] == 0
        raw_hits = chk.db.execute("select count(*) from deliveries where instr(data, ?) > 0", (raw_marker,)).fetchone()[0]
        assert raw_hits == 0
    finally:
        chk.db.close()

    # Phase 2: Restart onto fresh Drives before application, redeliver all 100 simultaneously over real HTTP!
    grades: dict[str, list[str]] = {"drive-a": [], "drive-b": []}

    async def record_grade(oid: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        pr_id = effect.data["change"]
        dr = "drive-a" if pr_id.endswith("#10") else "drive-b"
        grades[dr].append(oid)
        ch = state[pr_id]
        return "change.graded", pr_id, {"head": ch.head, "read": ch.read, "kind": None, "verdict": "pending"}

    st2 = DriveLog(db_path)
    dr2 = Drives(st2, {"change.grade": record_grade, "context.read": lambda *_: asyncio.sleep(0)}, now=lambda: 200.0)
    try:
        dr2.resume()
        async with await listen(dr2, key, port=0) as srv2:
            port2 = srv2.sockets[0].getsockname()[1]
            redel_100 = [
                make_frame(port2, f"g-a-{i:03d}", 10, H1, f"ci-a-{i:03d}") for i in range(50)
            ] + [
                make_frame(port2, f"g-b-{i:03d}", 20, H2, f"ci-b-{i:03d}") for i in range(50)
            ]
            res2 = await asyncio.gather(*(send_http(port2, f) for f in redel_100))
            assert all(code == 200 for code, _ in res2)
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                rem = st2.db.execute("select count(*) from deliveries").fetchone()[0]
                inq = st2.db.execute("select count(*) from inbox").fetchone()[0]
                outq = st2.db.execute("select count(*) from outbox where kind = 'change.grade'").fetchone()[0]
                if rem == 0 and inq == 0 and outq == 0:
                    break
                await asyncio.sleep(0.02)
            assert st2.db.execute("select count(*) from deliveries").fetchone()[0] == 0
            assert st2.db.execute("select count(*) from inbox").fetchone()[0] == 0
        # Exact-once per owning drive, zero cross-drive leakage, zero raw payload anywhere.
        gh_a = [e for e in st2.of("drive-a").events() if e.kind == "github"]
        gh_b = [e for e in st2.of("drive-b").events() if e.kind == "github"]
        assert len(gh_a) == 51 and len({e.data["guid"] for e in gh_a}) == 51
        assert len(gh_b) == 50 and len({e.data["guid"] for e in gh_b}) == 50
        assert all(f"ci-a-{i:03d}" in dr2.daemons["drive-a"].state["acme/app#10"].checks for i in range(50))
        assert all(f"ci-b-{i:03d}" in dr2.daemons["drive-b"].state["acme/app#20"].checks for i in range(50))
        assert not any(k.startswith("ci-b-") for k in dr2.daemons["drive-a"].state["acme/app#10"].checks)
        assert not any(k.startswith("ci-a-") for k in dr2.daemons["drive-b"].state["acme/app#20"].checks)
        assert len(grades["drive-a"]) == 51 and len(grades["drive-b"]) == 50
        assert raw_marker not in json.dumps([e.data for d in ("drive-a", "drive-b") for e in st2.of(d).events()])
        assert st2.db.execute("select count(*) from subjects where instr(data, ?) > 0", (raw_marker,)).fetchone()[0] == 0
    finally:
        try:
            await dr2.close()
        finally:
            st2.db.close()


@pytest.mark.anyio
async def test_ordered_status_behind_queued_synchronize_preserves_attribution_across_reopen_and_redelivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Status without PR numbers arriving behind an unapplied synchronize preserves checks and Change.heard
    once across live drain, reopen, and redelivery without remote refresh, while caught-up drives stay filtered."""
    h3, h4, h5 = "3" * 40, "4" * 40, "5" * 40
    db_path = tmp_path / "ordered.db"
    monkeypatch.setattr(webhook, "REPOS", {"acme/app": Repo("acme/app", {"follow": ["github"]})})
    monkeypatch.setattr(webhook, "found", lambda: None)

    def seed(store: DriveLog, dr: str, lane: str, num: int, sha: str) -> None:
        st, _ = store.of(dr).append(State(), 10.0, "lane.configured", lane, {"channel": f"C-{dr}"})
        st, _ = store.of(dr).append(st, 11.0, "owner.said", f"C-{dr}/1.0", {"text": dr, "channel": f"C-{dr}"})
        ask_id = f"ask-{st.seq}"
        st, _ = store.of(dr).append(st, 11.5, "judge.answered", ask_id, {"question": "route", "lane": lane, "channel": f"C-{dr}"})
        st, _ = store.of(dr).append(st, 12.0, "task", ask_id, {"brief": "work", "role": "implement"})
        pr_id = f"acme/app#{num}"
        st, _ = store.of(dr).append(st, 13.0, "change.reported", pr_id, {"run": f"run-{st.seq}", "head": sha})
        read = {"asked": sha, "head": sha, "title": dr, "body": "", "state": "open", "base": "main", "branch": dr, "files": ["a.py"], "comments": [], "checks": {}}
        st, _ = store.of(dr).append(st, 14.0, "change.read", pr_id, read)
        st, _ = store.of(dr).append(st, 15.0, "change.graded", pr_id, {"head": sha, "read": sha, "kind": None, "verdict": "pending"})
        store.db.execute("delete from outbox where drive = ?", (dr,))
        store.db.commit()

    init = DriveLog(db_path)
    for dr, lane, num, sha in (("drive-a", "lane-a", 10, H1), ("drive-b", "lane-b", 20, h3), ("drive-paused", "lane-p", 30, h3), ("drive-unready", "lane-u", 40, h3)):
        seed(init, dr, lane, num, sha)
    init.pause("drive-paused")
    init.db.close()

    reads: list[str] = []

    async def noop(*_: Any) -> None:
        return None

    async def record_read(_oid: str, effect: Effect, _state: State) -> None:
        reads.append(str(effect.data["head"]))

    execs: dict[str, Any] = dict.fromkeys(
        (*EXECUTORS, "publish", "withdraw", "status", "react", "title", "judge", "run.start", "change.grade", "context.read"),
        noop,
    ) | {"change.read": record_read}

    def deliver_signed(target: Drives, event: str, guid: str, payload: Mapping[str, Any]) -> None:
        raw = json.dumps(payload).encode()
        assert take(target, KEY, headers(raw, event=event, key=KEY, guid=guid), raw) == 200

    def sync_body(sha: str) -> dict[str, Any]:
        return {
            "action": "synchronize",
            "pull_request": {"number": 10, "merged": False, "state": "open", "title": "drive-a", "body": "", "head": {"sha": sha, "ref": "drive-a"}, "base": {"ref": "main"}},
            "repository": {"full_name": "acme/app"},
        }

    def status_body(sha: str, ctx: str) -> dict[str, Any]:
        return {"sha": sha, "context": ctx, "state": "success", "repository": {"full_name": "acme/app"}}

    def comment_body(text: str) -> dict[str, Any]:
        return {"issue": {"number": 10, "pull_request": {}}, "comment": {"body": text}, "repository": {"full_name": "acme/app"}}

    def inbox_guids(st: DriveLog, dr: str) -> set[str]:
        return {json.loads(d)["guid"] for (d,) in st.db.execute("select data from inbox where drive = ?", (dr,))}

    async def drain(dr: Drives, st: DriveLog) -> None:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            rem = st.db.execute("select count(*) from deliveries").fetchone()[0]
            act = st.db.execute("select count(*) from inbox where drive in ('drive-a', 'drive-b')").fetchone()[0]
            busy = any(not t.done() for t in (*dr.tasks, *(t for d in dr.daemons.values() for t in d.running)))
            if rem == 0 and act == 0 and not busy:
                return
            await asyncio.sleep(0.01)
        raise AssertionError("timed out draining deliveries")

    async def close(dr: Drives, st: DriveLog) -> None:
        try:
            await dr.close()
        finally:
            st.db.close()

    # Phase 1: live drain with queued synchronize (H1 -> H2) unapplied when status(H2) without PR numbers arrives.
    st1 = DriveLog(db_path)
    dr1 = Drives(st1, execs, now=lambda: 100.0)
    dr1.daemons["drive-unready"].ready = False
    try:
        deliver_signed(dr1, "pull_request", "g-sync-1", sync_body(H2))
        assert st1.fan_out_delivery(["drive-a"])
        assert dr1.daemons["drive-a"].state["acme/app#10"].head == H1
        deliver_signed(dr1, "status", "g-status-1", status_body(H2, "buildkite"))
        dr1.wake_inbox()
        await drain(dr1, st1)

        ch1 = dr1.daemons["drive-a"].state["acme/app#10"]
        assert ch1.head == H2 and ch1.read == H1
        assert ch1.checks == {"buildkite": "success"}
        assert {"g-sync-1", "g-status-1"} <= ch1.heard
        assert [e.data["guid"] for e in st1.of("drive-a").events() if e.kind == "github"] == ["g-sync-1", "g-status-1"]
        assert reads == [H2] and dr1.daemons["drive-a"].state.defects == {}
        assert not [e for e in st1.of("drive-b").events() if e.kind == "github"]
        assert st1.db.execute("select count(*) from heard where drive = 'drive-b'").fetchone()[0] == 0
        for held in ("drive-paused", "drive-unready"):
            assert "g-status-1" in inbox_guids(st1, held)
            assert not [e for e in st1.of(held).events() if e.kind == "github"]

        # Queue backlog ([g-comment, g-sync-2]) in drive-a inbox + status(H4) in deliveries, then reopen before drain.
        deliver_signed(dr1, "issue_comment", "g-comment", comment_body("ahead"))
        assert st1.fan_out_delivery(["drive-a"])
        deliver_signed(dr1, "pull_request", "g-sync-2", sync_body(h4))
        assert st1.fan_out_delivery(["drive-a"])
        deliver_signed(dr1, "status", "g-status-2", status_body(h4, "ci-h4"))
    finally:
        await close(dr1, st1)

    # Phase 2: reopen and run actual Drives.resume() drain, then redeliver and test fast filtering on caught-up drives.
    st2 = DriveLog(db_path)
    dr2 = Drives(st2, execs, now=lambda: 200.0)
    dr2.daemons["drive-unready"].ready = False
    try:
        dr2.resume()
        await drain(dr2, st2)

        want = ["g-sync-1", "g-status-1", "g-comment", "g-sync-2", "g-status-2"]
        ch2 = dr2.daemons["drive-a"].state["acme/app#10"]
        assert ch2.head == h4 and ch2.read == H1
        assert ch2.checks == {"ci-h4": "success"}
        assert set(want) <= ch2.heard
        assert [e.data["guid"] for e in st2.of("drive-a").events() if e.kind == "github"] == want
        assert reads == [H2, h4] and dr2.daemons["drive-a"].state.defects == {}
        assert st2.db.execute("select count(*) from heard where drive = 'drive-b'").fetchone()[0] == 0

        # Redeliver earlier synchronize + status deliveries: exact-once attribution, no duplicate effects.
        for ev, gid, body in (
            ("pull_request", "g-sync-1", sync_body(H2)),
            ("status", "g-status-1", status_body(H2, "buildkite")),
            ("pull_request", "g-sync-2", sync_body(h4)),
            ("status", "g-status-2", status_body(h4, "ci-h4")),
        ):
            deliver_signed(dr2, ev, gid, body)
        dr2.wake_inbox()
        await drain(dr2, st2)
        assert [e.data["guid"] for e in st2.of("drive-a").events() if e.kind == "github"] == want
        assert reads == [H2, h4]

        # Caught-up drives fast-filter unrelated status(H5); paused and not-ready drives still queue it without applying.
        deliver_signed(dr2, "status", "g-other", status_body(h5, "other-ci"))
        dr2.wake_inbox()
        await drain(dr2, st2)
        for active in ("drive-a", "drive-b"):
            assert st2.db.execute("select 1 from heard where drive = ? and frame = ?", (active, "github:acme/app:g-other")).fetchone() is None
        for held in ("drive-paused", "drive-unready"):
            assert {"g-status-1", "g-status-2", "g-other"} <= inbox_guids(st2, held)
            assert not [e for e in st2.of(held).events() if e.kind == "github"]
    finally:
        await close(dr2, st2)


@pytest.mark.anyio
async def test_drives_close_stops_pending_inbox_callbacks_late_wakes_and_preserves_backlog_exact_once(
    tmp_path: Path,
) -> None:
    """Deterministic real shutdown ordering: already-done inbox & drives.inbox callbacks, late thread wakes,
    and armed timers cannot respawn work or touch a closed DB; acknowledged writes & queued backlog survive
    reopen exact-once; real task errors are never swallowed."""
    import types

    from cc_unichat.changes import Change
    from cc_unichat.model import OWNER, Ask, Lane

    db_path, key = tmp_path / "shutdown-race.db", b"shutdown-secret"
    loop = asyncio.get_running_loop()

    @types.coroutine
    def yield_once() -> Any:
        yield

    async def next_tick() -> None:
        fut: asyncio.Future[None] = loop.create_future()
        loop.call_soon(fut.set_result, None)
        await fut

    def seed(store: DriveLog) -> None:
        s0 = State(seq=1).put(
            Lane(id="lane-a", wait=None, channel="C-drive-a"),
            Ask(id="drive-a", wait=OWNER, words="drive-a", source="C-drive-a/1", lane="lane-a"),
            Change(id="acme/app#10", wait=OWNER, ask="drive-a", lane="lane-a", repo="acme/app", number=10, branch="feat", head=H1, read=H1, active=1.0),
        )
        store.of("drive-a").persist(State(), s0, {}, full=True)
        store.db.execute("insert into events values(1, 'drive-a', 1.0, 'seed', 'drive-a', '{}')")
        store.db.commit()

    def check_doc(name: str) -> dict[str, Any]:
        return {
            "action": "completed",
            "check_run": {
                "name": name,
                "status": "completed",
                "conclusion": "success",
                "head_sha": H1,
                "pull_requests": [{"number": 10}],
            },
            "repository": {"full_name": "acme/app"},
        }

    async def send_signed_http(port: int, guid: str, name: str) -> int:
        body = json.dumps(check_doc(name)).encode()
        sig = "sha256=" + hmac.new(key, body, hashlib.sha256).hexdigest()
        req = (
            f"POST /webhook HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            f"X-GitHub-Event: check_run\r\nX-GitHub-Delivery: {guid}\r\n"
            f"X-Hub-Signature-256: {sig}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        ).encode() + body
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(req)
            await writer.drain()
            head = await reader.readuntil(b"\r\n\r\n")
            return int(head.split(b" ", 2)[1])
        finally:
            writer.close()
            await writer.wait_closed()

    init = DriveLog(db_path)
    seed(init)
    init.db.close()

    async def noop(*_: Any) -> None:
        return None

    execs = {"change.grade": noop, "context.read": noop}

    loop_errors: list[Mapping[str, Any]] = []
    prev_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _lp, ctx: loop_errors.append(ctx))

    try:
        # Phase 1A: Exact 896100 race — already-done Daemon inbox task with done() callback still pending in loop._ready,
        # backlog queued in inbox & deliveries, armed timer, and late thread wakes -> dr1.close() -> st1.db.close().
        st1 = DriveLog(db_path)
        dr1 = Drives(st1, execs, now=lambda: 100.0)
        dm1 = dr1.daemons["drive-a"]
        applied_g1 = asyncio.Event()
        dm1.watchers.append(lambda _b, _a, ev: ev.kind == "github" and ev.data.get("guid") == "g-first" and applied_g1.set())
        fired_timer = False

        def mark_timer() -> None:
            nonlocal fired_timer
            fired_timer = True

        try:
            assert (parsed1 := facts("check_run", check_doc("ci-1"))) is not None
            st1.receive_delivery("acme/app", "g-first", {"guid": "g-first", "event": "check_run", **parsed1})
            assert st1.fan_out_delivery(["drive-a"])
            dm1.wake_inbox()
            inbox_t = next(t for t in dm1.running if t.get_name() == "inbox")
            await asyncio.wait_for(applied_g1.wait(), 5.0)
            while not inbox_t.done():
                await yield_once()
            assert inbox_t.done() and not inbox_t.cancelled() and inbox_t in dm1.running

            # Synchronously (no await!) queue backlog, arm timer, and schedule late wakes BEFORE done(inbox_t) executes.
            assert (parsed2 := facts("check_run", check_doc("ci-inbox-backlog"))) is not None
            st1.receive_delivery("acme/app", "g-inbox-backlog", {"guid": "g-inbox-backlog", "event": "check_run", **parsed2})
            assert st1.fan_out_delivery(["drive-a"])
            assert (parsed3 := facts("check_run", check_doc("ci-deliv-backlog"))) is not None
            st1.receive_delivery("acme/app", "g-deliv-backlog", {"guid": "g-deliv-backlog", "event": "check_run", **parsed3})
            dm1.timer = loop.call_later(0.0, mark_timer)
            loop.call_soon_threadsafe(dr1.wake_inbox)
            loop.call_soon_threadsafe(dm1.wake_inbox)

            await dr1.close()
            assert dr1.tasks == set() and dm1.running == set() and dm1.timer is None and not fired_timer
        finally:
            if not dr1._closing:
                await dr1.close()
            st1.db.close()

        # Extra FIFO turns after st1.db.close() prove zero stray callbacks survive to touch the closed DB.
        await next_tick()
        await next_tick()
        assert loop_errors == []
        chk1 = DriveLog(db_path, readonly=True)
        try:
            assert chk1.db.execute("select count(*) from inbox where drive = 'drive-a'").fetchone()[0] == 1
            assert chk1.db.execute("select count(*) from deliveries").fetchone()[0] == 1
        finally:
            chk1.db.close()

        # Phase 1B: Exact 896344 race — real HTTP 200 webhook Server shutdown + already-done drives.inbox callback pending in loop._ready.
        st1b = DriveLog(db_path)
        dr1b = Drives(st1b, execs, now=lambda: 150.0)
        dr1b.daemons["drive-a"].ready = False  # keeps inbox rows queued while webhook HTTP 200 writes durably
        srv1b: Any = await listen(dr1b, key, port=0)
        try:
            assert await send_signed_http(srv1b.sockets[0].getsockname()[1], "g-http-acked", "ci-http-acked") == 200
            await srv1b.wait_closed()
            srv1b = None
            # Drain HTTP-woken drives.inbox cleanly before seeding g-before-close & catching done(drives_t) pending in loop._ready.
            for _ in range(20):
                if not st1b.has_deliveries() and not dr1b.tasks:
                    break
                await next_tick()
            assert not st1b.has_deliveries() and not dr1b.tasks
            assert (parsed4 := facts("check_run", check_doc("ci-before-close"))) is not None
            st1b.receive_delivery("acme/app", "g-before-close", {"guid": "g-before-close", "event": "check_run", **parsed4})
            real_fan = st1b.fan_out_delivery
            st1b.fan_out_delivery = lambda _ds: False  # type: ignore[method-assign]
            dr1b.wake_inbox()
            drives_t = next(t for t in dr1b.tasks if t.get_name() == "drives.inbox")
            await yield_once()
            assert drives_t.done() and not drives_t.cancelled() and drives_t in dr1b.tasks
            st1b.fan_out_delivery = real_fan  # type: ignore[method-assign]
            loop.call_soon_threadsafe(dr1b.wake_inbox)
            loop.call_soon_threadsafe(dr1b.daemons["drive-a"].wake_inbox)
            await dr1b.close()
            assert dr1b.tasks == set() and dr1b.daemons["drive-a"].running == set()
        finally:
            if srv1b is not None:
                await srv1b.wait_closed()
            if not dr1b._closing:
                await dr1b.close()
            st1b.db.close()

        await next_tick()
        await next_tick()
        assert loop_errors == []

        # Phase 2: reopen and verify every acknowledged/queued delivery applies exact-once with zero duplicates and zero losses.
        st2 = DriveLog(db_path)
        dr2 = Drives(st2, execs, now=lambda: 200.0)
        dm2 = dr2.daemons["drive-a"]
        want_guids = {"g-first", "g-inbox-backlog", "g-deliv-backlog", "g-http-acked", "g-before-close"}
        all_done = asyncio.Event()

        def check_done(_b: State, _a: State, ev: Any) -> None:
            if ev.kind == "github" and want_guids <= {e.data["guid"] for e in st2.of("drive-a").events() if e.kind == "github"}:
                all_done.set()

        dm2.watchers.append(check_done)
        try:
            dr2.resume()
            if not (want_guids <= {e.data["guid"] for e in st2.of("drive-a").events() if e.kind == "github"}):
                await asyncio.wait_for(all_done.wait(), 5.0)
            for _ in range(10):
                if st2.db.execute("select count(*) from deliveries").fetchone()[0] == 0 and st2.db.execute("select count(*) from inbox").fetchone()[0] == 0:
                    break
                await next_tick()
            gh_guids = [e.data["guid"] for e in st2.of("drive-a").events() if e.kind == "github"]
            assert set(gh_guids) == want_guids and len(gh_guids) == len(want_guids)
            assert dm2.state["acme/app#10"].checks == {
                "ci-1": "success",
                "ci-inbox-backlog": "success",
                "ci-deliv-backlog": "success",
                "ci-http-acked": "success",
                "ci-before-close": "success",
            }
        finally:
            await dr2.close()
            st2.db.close()

        # Phase 3: Drives.close() never swallows real non-CancelledError task exceptions while still draining cleanly.
        st3 = DriveLog(db_path)
        dr3 = Drives(st3, execs, now=lambda: 300.0)
        try:
            async def boom() -> None:
                raise RuntimeError("shutdown-boom")

            bad = asyncio.create_task(boom(), name="boom")
            dr3.tasks.add(bad)
            bad.add_done_callback(dr3.tasks.discard)
            await yield_once()
            assert bad.done() and bad in dr3.tasks
            with pytest.raises(RuntimeError, match="shutdown-boom"):
                await dr3.close()
            assert dr3.tasks == set() and dr3.daemons["drive-a"].running == set()
        finally:
            st3.db.close()
        assert loop_errors == []
    finally:
        loop.set_exception_handler(prev_handler)

