from __future__ import annotations

import asyncio
import json
import math
import os
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import run
from cc_unichat.changes import PRE_PUSH, identities, push_guard
from cc_unichat.cli import main
from cc_unichat.model import Event, Run, State, Wait
from cc_unichat.reduce import reduce

SEED = (
    "git init -q --bare -b main remote.git && git init -q -b main seed && git -C seed commit -q --allow-empty -m root"
    ' && git -C seed commit -q --allow-empty -m next && git -C seed push -q "$PWD/remote.git" main'
)
UNRELATED = (
    "git init -q -b feat work && git -C work commit -q --allow-empty -m private"
    ' && git -C work remote add origin "$PWD/remote.git"'
)
MERGED = (
    f"{UNRELATED} && git -C work fetch -q origin && git -C work merge -q --allow-unrelated-histories -m m origin/main"
)


@pytest.mark.parametrize(
    ("keys", "pushed"),
    [
        pytest.param(["github"], [("keys", "push", "--only", "github", "bx_1")], id="only-the-named-keys"),
        pytest.param([], [], id="an-empty-list-pushes-no-keys"),
        pytest.param(None, [("keys", "push", "bx_1")], id="no-list-pushes-every-key"),
    ],
)
async def test_a_box_gets_only_the_keys_its_config_names(
    monkeypatch: pytest.MonkeyPatch, keys: list[str] | None, pushed: list[tuple[str, ...]]
) -> None:
    calls: list[tuple[str, ...]] = []

    async def output(*argv: str) -> bytes:
        calls.append(argv)
        return b""

    monkeypatch.setattr(run, "remote", lambda *verb: list(verb))
    monkeypatch.setattr(run, "output", output)
    monkeypatch.setattr(run, "KEYS", {})
    await run.keyed("bx_1", keys)
    assert calls == pushed
    assert ("bx_1" in run.KEYS) == bool(pushed), "a pushed box renews its keys only once they near expiry"


@pytest.mark.parametrize("keys", [["github", "github_app"], []])
async def test_a_box_renews_only_its_configured_keys_and_retries_a_missing_one_three_times(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str], keys: list[str]
) -> None:
    calls: list[tuple[str, ...]] = []

    async def output(*argv: str) -> bytes:
        calls.append(argv)
        return json.dumps(
            {"machine": "bx_1", "missing": {"github_app": "github_app key command: exit status 1"}}
        ).encode()

    async def alive(*args: object) -> tuple[str, str, dict]:
        return "run.alive", "run-1", {}

    monkeypatch.setattr(run, "remote", lambda *verb: list(verb))
    monkeypatch.setattr(run, "output", output)
    monkeypatch.setitem(run.PROFILES["hosts"], "box_keys", keys)
    for name in ("KEYS", "RENEWING", "MISSED", "MISSING"):
        monkeypatch.setattr(run, name, {})
    monkeypatch.setattr(run.Host, "probe", alive)
    box = Run(id="run-1", wait=Wait(deadline=1.0), role="builder", about="a", host="bx_1")
    head = {"driver": run.BOX, "host": "bx_1", "step": "ccu-1"}
    await run.keyed("bx_1", run.scope(head))
    for _ in range(5):
        if run.KEYS.get("bx_1", 0.0) < math.inf:
            run.KEYS["bx_1"] = time.time() + run.RENEW
        await run.BOX_HOST.probe(box, tmp_path / "s.jsonl", (head, 0, None, None, None, {}, 0, None), "1.0", State())
        await asyncio.gather(*list(run.RENEWING.values()))
    scoped = ("keys", "push", "--only", "github,github_app", "bx_1")
    assert calls == ([scoped] * 4 if keys else []), "a box's renewals push only its box_keys, three retries at most"
    assert not keys or run.KEYS["bx_1"] == math.inf, "after three retries a missing key waits for the next renewal"
    assert not keys or "no more after 4 pushes" in capsys.readouterr().err


def test_an_old_logs_box_that_broke_before_its_command_exited_still_replays_as_a_defect() -> None:
    state, _ = reduce(State(), Event(1, 0.0, "box.ran", "run-1", {"ref": "spike", "exit": 1, "seconds": 9}))
    assert not state.defects
    state, _ = reduce(state, Event(2, 1.0, "box.ran", "run-1", {"ref": "spike", "exit": None, "seconds": 3}))
    assert dict(state.defects) == {"box.failed": 1}


def test_a_box_for_another_repos_ref_fetches_it_from_that_repo_in_a_fresh_clone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hosts = run.PROFILES["hosts"] | {"box_checkout": "~/app", "box_repo": "acme/app"}
    monkeypatch.setitem(run.PROFILES, "hosts", hosts)
    clone = "git init -q ~/box/cc-slack && cd ~/box/cc-slack && git remote add origin https://github.com/yasyf/cc-slack"
    fetch = "git fetch -q --depth 1 origin 107ce88 && git checkout -q FETCH_HEAD && go test ./..."
    assert run.box_script("go test ./...", "107ce88", "yasyf/cc-slack") == f"{clone} && {fetch}"
    assert run.box_script("make", "dev", "ACME/app").startswith("cd ~/app && git fetch -q --depth 1 origin dev && ")
    monkeypatch.setitem(run.PROFILES, "hosts", run.PROFILES["hosts"] | {"box_checkout": "", "box_repo": ""})
    with pytest.raises(RuntimeError, match="box_checkout"):
        run.box_script("make", ref="dev")


@pytest.mark.parametrize(
    ("work", "refused"),
    [
        pytest.param(
            "git clone -q remote.git work && git -C work checkout -q -b feat", False, id="a-branch-of-its-main"
        ),
        pytest.param('git clone -q --depth 1 "file://$PWD/remote.git" work', False, id="a-branch-of-a-shallow-clone"),
        pytest.param(UNRELATED, True, id="history-its-main-never-held"),
        pytest.param(MERGED, True, id="that-history-with-its-main-merged-in"),
    ],
)
def test_a_box_push_refuses_history_the_remotes_default_branch_never_held(
    tmp_path: Path, work: str, refused: bool
) -> None:
    setup, config = identities()
    names = {f"GIT_{who}_{what}": "t" for who in ("AUTHOR", "COMMITTER") for what in ("NAME", "EMAIL")}
    env = os.environ | names | {"HOME": str(tmp_path), "GIT_CONFIG_NOSYSTEM": "1"} | config
    script = f"{setup} && {SEED} && {work} && git -C work commit -q --allow-empty -m feat"
    subprocess.run(["sh", "-c", script], cwd=tmp_path, env=env, check=True)
    push = ["git", "-C", "work", "push", "-q", "origin", "HEAD:feat"]
    pushed = subprocess.run(push, cwd=tmp_path, env=env, capture_output=True, text=True)
    landed = ["git", "-C", "remote.git", "rev-parse", "-q", "--verify", "feat"]
    held = subprocess.run(landed, cwd=tmp_path, env=env, capture_output=True).returncode == 0
    assert (pushed.returncode != 0, "ccu: refusing to push" in pushed.stderr, held) == (refused, refused, not refused)


def test_push_guard_writes_once_refreshes_stale_and_preserves_prior_git_config_parameters(tmp_path: Path) -> None:
    home = tmp_path / "ccu's home"
    params = push_guard(home, prior="'user.name'='Ada'")
    script = home / "pre-push"
    assert script.is_file() and script.stat().st_mode & 0o100 and script.read_text() == PRE_PUSH
    assert params.startswith("'user.name'='Ada' 'hook.ccu-history.event'='pre-push' ")
    inode = script.stat().st_ino
    assert push_guard(home) == push_guard(home) and script.stat().st_ino == inode
    script.write_text("#!/bin/sh\nexit 0\n")
    script.chmod(0o644)
    push_guard(home)
    assert script.read_text() == PRE_PUSH and script.stat().st_mode & 0o100
    assert list(home.iterdir()) == [script]


class Reply:
    def __init__(self, status: int, lines: list[str]) -> None:
        self.status_code, self.lines = status, lines

    def __enter__(self) -> Reply:
        return self

    def __exit__(self, *_: object) -> None:
        pass

    def iter_lines(self) -> Iterator[str]:
        return iter(self.lines)


@pytest.mark.parametrize(
    ("url", "repo"),
    [("https://github.com/yasyf/cc-slack.git", "yasyf/cc-slack"), ("git@github.com:yasyf/cc-slack", "yasyf/cc-slack")],
)
def test_ccu_box_names_its_clones_repo_and_exits_with_the_commands_status(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, url: str, repo: str
) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "remote", "add", "origin", url], check=True)
    sent: list[dict[str, str]] = []
    monkeypatch.setenv("CCU_URL", "http://daemon/")
    monkeypatch.chdir(tmp_path)
    lines = ["ccu box: following task-9", "ok", "exit 3"]
    monkeypatch.setattr(httpx.Client, "stream", lambda *_, json, **__: sent.append(json) or Reply(200, lines))
    result = CliRunner().invoke(main, ["box", "--ref", "107ce88", "--", "go", "test", "./..."])
    assert (result.exit_code, sent) == (3, [{"ref": "107ce88", "command": "go test ./...", "repo": repo}])
    assert result.stdout == "ok\n"


def test_ccu_box_rides_through_a_dropped_reply_and_a_restarting_daemon_from_the_next_line(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def dropped() -> Reply:
        raise httpx.ReadError("connection reset")

    replies = [
        lambda: Reply(200, ["ccu box: following task-9", "uv sync done"]),
        dropped,
        lambda: Reply(200, ["ccu box: following task-9", "412 passed", "exit 0"]),
    ]
    sent: list[dict[str, object]] = []
    monkeypatch.setenv("CCU_URL", "http://daemon/")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(httpx.Client, "stream", lambda *_, json, **__: sent.append(json) or replies.pop(0)())
    result = CliRunner().invoke(main, ["box", "--", "uv", "run", "pytest"])
    assert (result.exit_code, result.stdout) == (0, "uv sync done\n412 passed\n")
    assert sent[1:] == [{"task": "task-9", "lines": 1}, {"task": "task-9", "lines": 1}]
    assert "ccu box --follow task-9" in result.stderr


def test_ccu_box_against_a_daemon_that_names_no_job_still_prints_every_line(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("CCU_URL", "http://daemon/")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(httpx.Client, "stream", lambda *_, **__: Reply(200, ["exit 2"]))
    assert CliRunner().invoke(main, ["box", "--", "make"]).exit_code == 2


def test_ccu_box_says_why_the_daemon_refused_it(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("CCU_URL", "http://daemon/")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(httpx.Client, "stream", lambda *_, **__: Reply(403, ['{"refused": "invalid --ref"}']))
    result = CliRunner().invoke(main, ["box", "--ref", "dev", "--", "make"])
    assert result.exit_code == 1 and "invalid --ref" in result.output
