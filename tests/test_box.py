from __future__ import annotations

import asyncio
import json
import os
import subprocess
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import cli, hosts, run
from cc_unichat.changes import PRE_PUSH, identities, push_guard
from cc_unichat.cli import main
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Event, Lane, Run, State, Task, Wait, until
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


async def test_keyed_signs_grant_and_pipes_it_on_stdin(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[tuple[tuple[str, ...], str | bytes | None]] = []

    async def fake_output(*argv: str, stdin: str | bytes | None = None) -> bytes:
        calls.append((argv, stdin))
        return b"signed-grant-secret\n" if argv[0] == "/opt/signer" else b'{"machine": "bx_1"}\n'

    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "output", fake_output)

    (tmp_path / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    await run.keyed("bx_1", "run-1", "o/r")
    assert calls == []

    (tmp_path / "config.toml").write_text(
        '[remote]\ncommand = ["cc-remote"]\nflags = ["--config", "c.yaml"]\n'
        'credential_url = "https://creds.example.test"\n'
        'credential_grant = ["/opt/signer", "sign"]\n'
        'credential_ttl = "12h"\n'
    )
    await run.keyed("bx_1", "run-7", "o/r")
    monkeypatch.setitem(run.PROFILES, "hosts", run.PROFILES["hosts"] | {"box_repo": "acme/mono"})
    await run.keyed("bx_2", "run-8")
    monkeypatch.setitem(run.PROFILES, "hosts", run.PROFILES["hosts"] | {"box_repo": ""})
    await run.keyed("bx_3", "run-9")

    assert calls == [
        (("/opt/signer", "sign", "--run", "run-7", "--box", "bx_1", "--repo", "o/r", "--ttl", "12h"), None),
        (
            (
                "cc-remote",
                "keys",
                "push",
                "--credential-url",
                "https://creds.example.test",
                "--credential-grant-file",
                "-",
                "bx_1",
                "--config",
                "c.yaml",
            ),
            "signed-grant-secret\n",
        ),
        (("/opt/signer", "sign", "--run", "run-8", "--box", "bx_2", "--repo", "acme/mono", "--ttl", "12h"), None),
        (
            (
                "cc-remote",
                "keys",
                "push",
                "--credential-url",
                "https://creds.example.test",
                "--credential-grant-file",
                "-",
                "bx_2",
                "--config",
                "c.yaml",
            ),
            "signed-grant-secret\n",
        ),
        (("/opt/signer", "sign", "--run", "run-9", "--box", "bx_3", "--ttl", "12h"), None),
        (
            (
                "cc-remote",
                "keys",
                "push",
                "--credential-url",
                "https://creds.example.test",
                "--credential-grant-file",
                "-",
                "bx_3",
                "--config",
                "c.yaml",
            ),
            "signed-grant-secret\n",
        ),
    ]
    assert all("signed-grant-secret" not in " ".join(argv) for argv, _ in calls)


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param('credential_url = "https://creds.example.test"\n', id="url-without-grant"),
        pytest.param('credential_grant = ["/opt/signer", "sign"]\n', id="grant-without-url"),
        pytest.param('credential_url = "https://creds.example.test"\ncredential_grant = []\n', id="empty-grant-argv"),
        pytest.param('credential_url = " "\ncredential_grant = ["/opt/signer"]\n', id="blank-url"),
    ],
)
async def test_keyed_rejects_incomplete_credential_config(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, extra: str
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    (tmp_path / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n' + extra)
    with pytest.raises(RuntimeError, match="credential_url and credential_grant"):
        await run.keyed("bx_1", "run-1", "o/r")


async def test_keyed_rejects_empty_grant_and_missing_keys_without_leaking_secrets(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    (tmp_path / "config.toml").write_text(
        '[remote]\ncommand = ["cc-remote"]\n'
        'credential_url = "https://creds.example.test"\n'
        'credential_grant = ["/opt/signer", "sign"]\n'
    )

    async def empty_signer(*argv: str, stdin: str | bytes | None = None) -> bytes:
        return b"   \n"

    monkeypatch.setattr(run, "output", empty_signer)
    with pytest.raises(RuntimeError, match="empty output"):
        await run.keyed("bx_1", "run-1", "o/r")

    async def missing_keys(*argv: str, stdin: str | bytes | None = None) -> bytes:
        if argv[0] == "/opt/signer":
            return b"grant-secret-xyz\n"
        return json.dumps({"machine": "bx_1", "missing": {"claude": "secret-val"}}).encode()

    monkeypatch.setattr(run, "output", missing_keys)
    with pytest.raises(RuntimeError) as exc:
        await run.keyed("bx_1", "run-1", "o/r")
    assert "bx_1 missing required keys: claude" in str(exc.value)
    assert "secret-val" not in str(exc.value) and "grant-secret-xyz" not in str(exc.value)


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
    fetch = "git fetch -q --filter=blob:none origin 107ce88 && git checkout -q FETCH_HEAD && go test ./..."
    assert run.box_script("go test ./...", "107ce88", "yasyf/cc-slack") == f"{clone} && {fetch}"
    assert run.box_script("make", "dev", "ACME/app").startswith(
        "cd ~/app && git fetch -q --filter=blob:none origin dev && "
    )
    monkeypatch.setitem(run.PROFILES, "hosts", run.PROFILES["hosts"] | {"box_checkout": "", "box_repo": ""})
    with pytest.raises(RuntimeError, match="box_checkout"):
        run.box_script("make", ref="dev")


def test_a_box_clone_of_a_branch_merges_its_advanced_main_and_passes_the_push_guard(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(run, "PUBLIC_GIT", f"file://{tmp_path}")
    setup, config = identities()
    names = {f"GIT_{who}_{what}": "t" for who in ("AUTHOR", "COMMITTER") for what in ("NAME", "EMAIL")}
    env = os.environ | names | {"HOME": str(tmp_path), "GIT_CONFIG_NOSYSTEM": "1"} | config
    clone = run.box_script(None, "feat", "remote", at=tmp_path / "work")
    tip = "(cd seed && git checkout -q {} && git commit -q --allow-empty -m tip && git push -q ../remote.git {})"
    merge = "git -C work fetch -q origin main && git -C work merge -q -m merge FETCH_HEAD"
    script = " && ".join([setup, SEED, tip.format("-b feat", "feat"), f"({clone})", tip.format("main", "main"), merge])
    subprocess.run(["sh", "-c", script], cwd=tmp_path, env=env, check=True)
    pushed = subprocess.run(["git", "-C", "work", "push", "-q", "origin", "HEAD:feat"], cwd=tmp_path, env=env)
    read = "git -C work rev-parse --is-shallow-repository && git -C work config --get remote.origin.partialclonefilter"
    said = subprocess.run(["sh", "-c", read], cwd=tmp_path, env=env, capture_output=True, text=True).stdout
    assert (pushed.returncode, said) == (0, "false\nblob:none\n")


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


@pytest.mark.anyio
async def test_local_operator_ccu_box_uses_ccu_sock_when_ccu_url_is_unset(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.chdir(tmp_path)
    stream = tmp_path / "box-job.jsonl"

    async def start_job(id: str, effect: Effect, state: State) -> Outcome:
        out = [json.dumps({"type": "job.out", "text": "built ok"}), json.dumps({"type": "result", "exit": 3})]
        stream.write_text("\n".join(out) + "\n")
        daemon.submit("run.started", effect.data["run"], {"host": "bx_1", "stream": str(stream), "pid": 1})
        return "run.ended", effect.data["run"], {"outcome": "failed"}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "run.alive", effect.data["run"], {}

    daemon = Daemon(Log(tmp_path / "log.db"), {"run.start": start_job, "run.follow": noop, "run.release": noop})
    daemon.state = State().put(
        Lane(id="lane-meta", wait=until("ask-1"), channel="C1"),
        Ask(id="ask-1", wait=until("task-88242"), words="run box", source="C1/1", lane="lane-meta"),
        Task(
            id="task-88242",
            wait=until("run-88242"),
            ask="ask-1",
            lane="lane-meta",
            brief="operator session",
            role="operator",
            repo="yasyf/cc-unichat",
        ),
        Run(
            id="run-88242",
            wait=Wait(deadline=1e12),
            role="operator",
            about="task-88242",
            lane="lane-meta",
            host="local",
        ),
    )
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            result = await asyncio.to_thread(
                CliRunner().invoke, main, ["box", "--ref", "main", "--", "pytest", "-q"], env={"CCU_RUN": "run-88242"}
            )
            missing = await asyncio.to_thread(CliRunner().invoke, main, ["box", "--", "pytest", "-q"], env={})
    finally:
        for t in list(daemon.running):
            t.cancel()
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    assert result.exit_code == 3 and result.stdout == "built ok\n" and "ccu box --follow task-" in result.stderr
    jobs = [t for t in daemon.state.of(Task) if t.role == hosts.JOB]
    assert len(jobs) == 1 and jobs[0].repo == "yasyf/cc-unichat" and jobs[0].ask == "ask-1"
    assert jobs[0].needs == {"command": "pytest -q", "ref": "main", "host": hosts.BOX, "follow": "run-88242"}
    assert missing.exit_code == 1 and "no open local run" in missing.output
