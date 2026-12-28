from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import signal
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import Future
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import config, context, webhook
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import SLEPT, Daemon
from cc_unichat.effects import EXECUTORS
from cc_unichat.log import Log
from cc_unichat.model import Effect, Event, State
from cc_unichat.reduce import reduce
from cc_unichat.run import projection
from cc_unichat.webhook import facts, listen, secret, take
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


class Recorder:
    def __init__(self, state: State) -> None:
        self.state, self.submitted, self.log = state, [], self

    def submit(self, kind: str, subject: str, data: dict[str, Any]) -> None:
        self.submitted.append((kind, subject, data))

    def receive(self, frame: str, rows: list[tuple[str, str, dict[str, Any]]]) -> None:
        for kind, subject, data in rows:
            if kind == "github.delivery":
                body = {k: v for k, v in data.items() if k != "commit"}
                self.submitted += webhook.deliveries(self.state, subject, body, data.get("commit"))
            else:
                self.submitted.append((kind, subject, data))

    def flush(self) -> None:
        pass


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
    assert take(daemon, KEY, headers(other), other) == 200
    assert daemon.submitted == []
    assert take(daemon, KEY, headers(body), body) == 200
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
    for repo, merged in (("o/r", True), ("o/other", True), ("o/r", False)):
        pull = {"pull_request": shut | {"merged": merged}, "repository": {"full_name": repo}}
        body = json.dumps(PULL | pull).encode()
        assert take(daemon, KEY, headers(body), body) == 200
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
async def test_a_merged_config_a_fresh_daemon_refuses_is_told_once_and_its_fix_restarts_ccu(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, toml: str, error: str
) -> None:
    clone = published(tmp_path, "app", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"})
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.raw("voice/gold.md") == "# Old gold\n"
    seen, fake = tmp_path / "seen", tmp_path / "cci"
    fake.write_text(
        f"#!{sys.executable}\nimport sys\n"
        f"open({str(seen)!r}, 'a').write(' '.join(sys.argv[1:]) + chr(10) + sys.stdin.read() + chr(10))\n"
    )
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    monkeypatch.setattr(os, "kill", killed := Killed(None))
    source = tmp_path / "app-source"
    (source / ".claude/unichat/config.toml").write_text(toml)
    git(source, "commit", "-qam", "broken")
    broken = shown(source, "log", "-1", "--format=%h")
    fetch, main = EXECUTORS["config.fetch"], Effect("config.fetch", {"base": "main"})
    told = await fetch("e1", main, State())
    assert told == ("operator.told", "acme/app", {})
    assert reduce(State(), Event(seq=1, at=0.0, kind=told[0], subject=told[1], data=told[2])) == (State(seq=1), [])
    (source / ".claude/unichat/voice/gold.md").write_text("# New gold\n")
    git(source, "commit", "-qam", "gold")
    assert await fetch("e2", main, State()) is None
    await asyncio.sleep(0)
    assert (config.raw("voice/gold.md"), killed.calls) == ("# New gold\n", [])
    post = f"post --drive ccu --lane ccu --kind report --id ccu-config-refused-{broken} --to operator@ccu --path -"
    line = f"ccu kept the config it loaded: .claude/unichat/config.toml at {broken} fails startup, as a restart would"
    line += f": {error}"
    assert seen.read_text() == f"{post}\n{line}\n"
    (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "UTC"\n')
    git(source, "commit", "-qam", "fixed")
    assert await fetch("e3", main, State()) is None
    await asyncio.sleep(0)
    assert (killed.calls, seen.read_text()) == ([(os.getpid(), signal.SIGTERM, None)], f"{post}\n{line}\n")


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

    started = asyncio.Event()

    async def hang(id: str, effect: Effect, state: State) -> None:
        started.set()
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
    queued = held.log.queued()
    assert len(queued) == 1 and queued[0][:3] == (1, "github.delivery", "o/r")
    assert "raw-only-marker" not in json.dumps(queued)
    assert [e.kind for e in held.log.events()] == ["github.missed", "github.missed", "github.missed"]
    held.log.db.close()

    applied = Daemon(Log(tmp_path / "log.db"), {"config.fetch": hang})
    applied.resume()
    await asyncio.wait_for(started.wait(), 5.0)
    for task in list(applied.running):
        task.cancel()
    await asyncio.gather(*applied.running, return_exceptions=True)
    applied.log.db.close()

    again = Daemon(Log(tmp_path / "log.db"), {"config.fetch": fetch})
    assert (await post(again)).startswith(b"HTTP/1.1 200")
    again.resume()
    while again.running:
        await asyncio.gather(*list(again.running))
    assert [e.kind for e in again.log.events()].count("config.merged") == 1
    assert fetched == [{"base": "main"}] and again.log.queued() == [] and again.log.pending() == []
    assert (await post(again, guid="g2")).startswith(b"HTTP/1.1 200")
    while again.running or again.log.queued():
        if again.running:
            await asyncio.gather(*list(again.running))
        else:
            await asyncio.sleep(0)
    assert [e.kind for e in again.log.events()].count("config.merged") == 2
    assert fetched == [{"base": "main"}, {"base": "main"}] and again.log.queued() == [] and again.log.pending() == []
    assert "raw-only-marker" not in json.dumps([e.data for e in again.log.events()])
    again.log.db.close()
    assert (tmp_path / "webhook-secret").stat().st_mode & 0o777 == 0o600


@pytest.mark.anyio
async def test_100_simultaneous_deliveries_ack_under_stalled_application_and_apply_once_after_restart(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db, key = tmp_path / "log.db", secret(tmp_path)
    seed, st = Log(db), State()
    read_data = {
        "asked": H1, "head": H1, "title": "t", "body": "", "state": "open",
        "base": "main", "branch": "fix", "files": ["a.py"], "comments": [], "checks": {},
    }
    for kind, subj, data in (
        ("owner.said", "C1/1.0", {"text": "fix the flake", "channel": "C1"}),
        ("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        ("task", "ask-1", {"brief": "fix it"}),
        ("change.reported", "o/r#7", {"run": "run-3", "head": H1}),
        ("change.read", "o/r#7", read_data),
        ("change.graded", "o/r#7", {"head": H1, "read": H1, "kind": None, "verdict": "pending"}),
    ):
        st, _ = seed.append(st, 1.0, kind, subj, data)
    seed.db.execute("delete from outbox")
    seed.db.close()

    def frame(guid: str, check: str, number: int = 7, head: str = H1) -> bytes:
        run = {
            "name": check, "status": "completed", "conclusion": "success",
            "head_sha": head, "pull_requests": [{"number": number}],
        }
        payload = {
            "action": "completed", "check_run": run,
            "repository": {"full_name": "o/r"}, "sender": {"login": "raw-only-marker"},
        }
        body = json.dumps(payload).encode()
        hdrs = headers(body, event="check_run", key=key, guid=guid)
        raw_head = b"".join(f"{k}: {v}\r\n".encode() for k, v in hdrs.items())
        return b"POST /github HTTP/1.1\r\n" + raw_head + f"Content-Length: {len(body)}\r\n\r\n".encode() + body

    async def send(addr: tuple[str, int], raw: bytes) -> tuple[bytes, float]:
        t0 = time.perf_counter()
        reader, writer = await asyncio.open_connection(*addr)
        try:
            writer.write(raw)
            await writer.drain()
            line = await reader.readline()
            return line, (time.perf_counter() - t0) * 1000
        finally:
            writer.close()
            await writer.wait_closed()

    stalled, release = threading.Event(), threading.Event()
    ready: Future[tuple[asyncio.AbstractEventLoop, tuple[str, int]]] = Future()

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    def run_stalled() -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        first = Daemon(Log(db), {"change.read": noop, "change.grade": noop}, now=lambda: 2.0)

        def block_apply(*_: Any) -> None:
            stalled.set()
            release.wait()
            raise asyncio.CancelledError

        first._apply_row = block_apply  # type: ignore[method-assign]
        srv = loop.run_until_complete(listen(first, key, port=0))
        ready.set_result((loop, srv.sockets[0].getsockname()[:2]))
        try:
            loop.run_forever()
            loop.run_until_complete(srv.wait_closed())
            for task in list(first.running):
                task.cancel()
            if first.running:
                loop.run_until_complete(asyncio.gather(*first.running, return_exceptions=True))
            if first.timer:
                first.timer.cancel()
        finally:
            first.log.db.close()
            loop.close()

    holder = threading.Thread(target=run_stalled, daemon=True)
    holder.start()
    first_loop, addr = await asyncio.wrap_future(ready)
    frames = [frame(f"synth-{i:03d}", f"ci-{i:03d}") for i in range(100)]
    try:
        status, _ = await send(addr, frame("synth-stall", "ci-stall", number=999, head=H2))
        assert status.startswith(b"HTTP/1.1 200")
        assert await asyncio.to_thread(stalled.wait, 5.0)

        results = await asyncio.gather(*(send(addr, raw) for raw in frames))
        assert all(line.startswith(b"HTTP/1.1 200") for line, _ in results)
        latencies = [ms for _, ms in results]
        med, mx, over = statistics.median(latencies), max(latencies), sum(ms > 100.0 for ms in latencies)
        with capsys.disabled():
            print(f"\ndelivery-100: count={len(latencies)} median={med:.1f}ms max={mx:.1f}ms over_100ms={over}")
        assert mx < 1000.0

        probe = Log(db, readonly=True)
        assert len(probe.queued()) == 101
        assert [e for e in probe.events() if e.kind == "github"] == []
        assert "raw-only-marker" not in json.dumps(probe.queued())
        probe.db.close()
    finally:
        release.set()
        first_loop.call_soon_threadsafe(first_loop.stop)
        await asyncio.to_thread(holder.join)

    before_restart = Log(db, readonly=True)
    assert [e for e in before_restart.events() if e.kind == "github"] == []
    before_restart.db.close()

    graded: list[str] = []

    async def grade_exec(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        graded.append(id)
        return "change.graded", effect.data["change"], {"head": H1, "read": H1, "kind": None, "verdict": "pending"}

    restarted = Daemon(Log(db), {"change.read": noop, "change.grade": grade_exec}, now=lambda: 2.0)
    try:
        async with await listen(restarted, key, port=0) as srv2:
            addr2 = srv2.sockets[0].getsockname()[:2]
            restarted.resume()
            redelivered = await asyncio.gather(*(send(addr2, raw) for raw in frames))
            assert all(line.startswith(b"HTTP/1.1 200") for line, _ in redelivered)
            while restarted.running or restarted.log.queued():
                if restarted.running:
                    await asyncio.gather(*list(restarted.running))
                else:
                    restarted.wake_inbox()
                    await asyncio.sleep(0)
        guids = [e.data["guid"] for e in restarted.log.events() if e.kind == "github"]
        assert len(guids) == 100 and set(guids) == {f"synth-{i:03d}" for i in range(100)}
        assert len(graded) == 100
        assert len([e for e in restarted.log.events() if e.kind == "change.graded"]) == 101
        assert set(restarted.state["o/r#7"].checks) == {f"ci-{i:03d}" for i in range(100)}
        assert restarted.log.queued() == [] and restarted.log.pending() == [] and restarted.state.defects == {}
        assert "raw-only-marker" not in json.dumps([e.data for e in restarted.log.events()])
    finally:
        if restarted.timer:
            restarted.timer.cancel()
        restarted.log.db.close()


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
