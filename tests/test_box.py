from __future__ import annotations

import subprocess
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import run
from cc_unichat.cli import main
from cc_unichat.model import Event, State
from cc_unichat.reduce import reduce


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
    await run.keyed("bx_1", keys)
    assert calls == pushed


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
