from __future__ import annotations

import json
import subprocess
from pathlib import Path

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import run
from cc_unichat.cli import main
from cc_unichat.model import Event, State
from cc_unichat.reduce import reduce


class Writer:
    def __init__(self) -> None:
        self.sent = b""

    def write(self, data: bytes) -> None:
        self.sent += data

    async def drain(self) -> None:
        pass


@pytest.mark.parametrize(
    ("keys", "pushed"),
    [
        pytest.param(["github"], [("keys", "push", "--only", "github", "bx_1")], id="only-the-named-keys"),
        pytest.param([], [], id="an-empty-list-pushes-no-keys"),
    ],
)
async def test_a_box_runs_the_pushed_ref_streams_its_output_and_status_and_is_destroyed_after(
    monkeypatch: pytest.MonkeyPatch, keys: list[str], pushed: list[tuple[str, ...]]
) -> None:
    calls: list[tuple[str, ...]] = []

    async def output(*argv: str) -> bytes:
        calls.append(argv)
        return json.dumps({"machine": "bx_1", "workspace": "pool-1"}).encode() if argv[0] == "pool" else b""

    monkeypatch.setattr(run, "remote", lambda *verb: ["echo"] if verb[0] == "step" else list(verb))
    monkeypatch.setattr(run, "output", output)
    hosts = run.PROFILES["hosts"] | {"box_checkout": "~/app", "box_keys": keys}
    monkeypatch.setitem(run.PROFILES, "hosts", hosts)
    writer = Writer()
    assert await run.boxed(writer, "spike/reads", "cargo test -p store") == 0
    head, _, body = writer.sent.decode().partition("\r\n\r\n")
    assert head.startswith("HTTP/1.1 200")
    assert "cd ~/app && git fetch -q --depth 1 origin spike/reads && git checkout -q FETCH_HEAD && cargo test" in body
    assert body.endswith("\nexit 0\n")
    assert calls[0][0] == "pool" and calls[-1] == ("destroy", "pool-1")
    assert [c for c in calls if c[0] == "keys"] == pushed


def test_a_box_that_broke_before_its_command_exited_is_a_defect_and_a_failing_command_is_not() -> None:
    state, _ = reduce(State(), Event(1, 0.0, "box.ran", "run-1", {"ref": "spike", "exit": 1, "seconds": 9}))
    assert not state.defects
    state, _ = reduce(state, Event(2, 1.0, "box.ran", "run-1", {"ref": "spike", "exit": None, "seconds": 3}))
    assert dict(state.defects) == {"box.failed": 1}


async def test_a_box_for_another_repos_ref_fetches_it_from_that_repo_in_a_fresh_clone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def output(*argv: str) -> bytes:
        return json.dumps({"machine": "bx_1", "workspace": "pool-1"}).encode() if argv[0] == "pool" else b""

    monkeypatch.setattr(run, "remote", lambda *verb: ["echo"] if verb[0] == "step" else list(verb))
    monkeypatch.setattr(run, "output", output)
    hosts = run.PROFILES["hosts"] | {"box_checkout": "~/app", "box_repo": "acme/app"}
    monkeypatch.setitem(run.PROFILES, "hosts", hosts)
    writer = Writer()
    assert await run.boxed(writer, "107ce88", "go test ./...", "yasyf/cc-slack") == 0
    clone = "git init -q ~/box/cc-slack && cd ~/box/cc-slack && git remote add origin https://github.com/yasyf/cc-slack"
    assert (
        f"{clone} && git fetch -q --depth 1 origin 107ce88 && git checkout -q FETCH_HEAD && go test"
        in writer.sent.decode()
    )
    writer = Writer()
    assert await run.boxed(writer, "dev", "make", "ACME/app") == 0
    assert "cd ~/app && git fetch -q --depth 1 origin dev && " in writer.sent.decode()
    monkeypatch.setitem(run.PROFILES, "hosts", run.PROFILES["hosts"] | {"box_checkout": "", "box_repo": ""})
    with pytest.raises(RuntimeError, match="box_checkout"):
        run.box_script("make", ref="dev")


async def test_a_box_that_fails_before_its_command_runs_prints_why(monkeypatch: pytest.MonkeyPatch) -> None:
    async def output(*argv: str) -> bytes:
        raise RuntimeError("cc-remote pool exited 1: no machine free")

    monkeypatch.setattr(run, "remote", lambda *verb: list(verb))
    monkeypatch.setattr(run, "output", output)
    writer = Writer()
    with pytest.raises(RuntimeError):
        await run.boxed(writer, "spike/reads", "cargo test")
    assert writer.sent.decode().endswith("\nccu box: cc-remote pool exited 1: no machine free\n")


class Reply:
    def __init__(self, status: int, lines: list[str]) -> None:
        self.status_code, self.lines = status, lines

    def __enter__(self) -> Reply:
        return self

    def __exit__(self, *_: object) -> None:
        pass

    def iter_lines(self) -> list[str]:
        return self.lines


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
    monkeypatch.setattr(httpx, "stream", lambda *_, json, **__: sent.append(json) or Reply(200, ["ok", "exit 3"]))
    result = CliRunner().invoke(main, ["box", "--ref", "107ce88", "--", "go", "test", "./..."])
    assert (result.exit_code, sent) == (3, [{"ref": "107ce88", "command": "go test ./...", "repo": repo}])


def test_ccu_box_says_why_when_the_daemon_sends_no_exit_status(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("CCU_URL", "http://daemon/")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(httpx, "stream", lambda *_, **__: Reply(502, []))
    result = CliRunner().invoke(main, ["box", "--ref", "dev", "--", "make"])
    assert result.exit_code == 1
    assert "ccu box: the daemon answered HTTP 502 and sent no exit status" in result.output
