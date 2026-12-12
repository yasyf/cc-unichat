from __future__ import annotations

import asyncio
import errno
import io
import json
import math
import os
import select
import shlex
import shutil
import subprocess
import sys
import time
import tomllib
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, cli, codex, config, context, effects, intake, reduce, run, spend
from cc_unichat.changes import REPOS, Approval, Change, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import CAPS, META, PROFILES, queued
from cc_unichat.log import Log
from cc_unichat.meta import Defect
from cc_unichat.model import (
    OWNER,
    Ask,
    Decision,
    Effect,
    Event,
    Lane,
    Post,
    Record,
    Release,
    Ruling,
    Run,
    State,
    Task,
    Wait,
    until,
)
from cc_unichat.reduce import RUN_LEASE
from cc_unichat.run import command, environment, warm
from cc_unichat.speak import prefix, system
from cc_unichat.spend import BUDGET, DEFAULT, Budget

from .test_reduce import ASKED, Story, routed

pytestmark = pytest.mark.anyio

FIXTURES = Path(__file__).parent / "fixtures"
MAC = FIXTURES / "claude-2.1.326.jsonl"
SPRITE = FIXTURES / "claude-2.1.285.jsonl"
CODEX = FIXTURES / "codex-0.160.1.jsonl"
ROLLOUT = FIXTURES / "codex-0.160.1-rollout.jsonl"
CLAUDE_OWNER = {
    "model": "opus",
    "advisor": "fable",
    "effort": "high",
    "host": "local",
    "resume": True,
    "plugin": True,
    "env": {"DISABLE_AUTO_COMPACT": "1"},
    "args": ["--tools", "Bash,Skill"],
}
CC_REMOTE = """#!/bin/sh
printf '%s\\n' "$*" >> "$FAKE_LOG/cc-remote"
case "$1 $2" in
  "pool claim") [ -z "${FAKE_REFUSE:-}" ] || { echo "no warm workspace" >&2; exit 1; }
    echo '{"workspace": "w-1", "machine": "m-1", "allocation": "warm"}' ;;
  "orca pool") [ -z "${FAKE_POOL_FAIL:-}" ] || { echo "pool status unavailable" >&2; exit 1; }
    echo '{"members": '"${FAKE_POOL:-null}"'}' ;;
  "keys push") [ -n "${FAKE_KEYS:-}" ] && printf '%s\\n' "$FAKE_KEYS" || echo '{"machine": "m-1"}' ;;
  "step attach") tail -c "+$(( $6 + 1 ))" "$FAKE_STREAM" ;;
  "destroy w-1") [ -z "${FAKE_DESTROY:-}" ] || { echo "no workspace is recorded" >&2; exit 1; } ;;
  status*) [ -z "${FAKE_STATUS_FAIL:-}" ] || { echo "status unavailable" >&2; exit 1; }
    echo '{"workspaces": '"${FAKE_RECORDED:-null}"'}' ;;
  step*) while [ "$1" != "--" ]; do shift; done; shift; HOME="$FAKE_LOG/box" exec "$@" ;;
esac
"""
UV = """#!/bin/sh
printf '%s\\n' "$*" >> "$FAKE_LOG/uv"
"""


def result(fixture: Path) -> dict:
    return json.loads(fixture.read_text().splitlines()[-1])


def fake_agent(name: str, stream_var: str) -> str:
    return f"""#!/bin/sh
{{ printf '%s' "$*" | tr '\\n' ' '; echo; }} >> "$FAKE_LOG/{name}"
for arg; do [ "${{prev:-}}" != --append-system-prompt-file ] || cp "$arg" "$FAKE_LOG/system.$$"; prev=$arg; done
cat > "$FAKE_LOG/stdin.$$"
pwd -P > "$FAKE_LOG/cwd"
git log -1 --format=%s > "$FAKE_LOG/head" 2> /dev/null
(unset CLICOLOR_FORCE CLICOLOR; ls ..) > "$FAKE_LOG/siblings"
echo "${{DOCS_ROOT:-}}" > "$FAKE_LOG/roots"
if [ -n "${{FAKE_SAY:-}}" ]; then
  $FAKE_CCU say "$FAKE_SAY" '{{"blocks": [{{"kind": "text", "text": "on it"}}]}}' --done > /dev/null
fi
head -n "${{FAKE_SPLIT:-0}}" "${stream_var}"
if [ -n "${{FAKE_GATE:-}}" ]; then while [ ! -e "$FAKE_GATE" ]; do sleep 0.02; done; fi
sleep "${{FAKE_PAUSE:-0}}"
tail -n "+$(( ${{FAKE_SPLIT:-0}} + 1 ))" "${stream_var}"
"""


def pin_claude_owner(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(PROFILES["role"], "owner", dict(CLAUDE_OWNER))


def codex_overrides(argv: list[str]) -> list[str]:
    return [argv[i + 1] for i, arg in enumerate(argv) if arg == "-c"]


def rules_of(launch: tuple[list[str], bytes]) -> str:
    argv, lead = launch
    if argv[0] == "codex":
        raw = next(
            item.split("=", 1)[1] for item in codex_overrides(argv) if item.startswith("developer_instructions=")
        )
        return json.loads(raw)
    return lead.decode()


@contextmanager
def ticking(spool: object) -> Iterator[object]:
    yield lambda: asyncio.sleep(0.02)


@pytest.fixture(autouse=True)
def woken(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    monkeypatch.setattr(run, "REFRESHING", {})
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)


@pytest.fixture
def fakes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    bin, log = tmp_path / "bin", tmp_path / "log"
    bin.mkdir()
    log.mkdir()
    for name, body in (
        ("claude", fake_agent("claude", "FAKE_STREAM")),
        ("codex", fake_agent("codex", "FAKE_CODEX_STREAM")),
        ("cc-remote", CC_REMOTE),
        ("uv", UV),
    ):
        (bin / name).write_text(body)
        (bin / name).chmod(0o755)
    home = tmp_path / "state" / "cc-unichat"
    home.mkdir(parents=True)
    (home / "config.toml").write_text(f'[remote]\ncommand = ["{bin / "cc-remote"}"]\nflags = ["--config", "c.yaml"]\n')
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(run, "ALIVE", 0.2)
    monkeypatch.setenv("PATH", f"{bin}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("FAKE_LOG", str(log))
    monkeypatch.setenv("FAKE_STREAM", str(MAC))
    monkeypatch.setenv("FAKE_CODEX_STREAM", str(CODEX))
    monkeypatch.setenv("FAKE_CCU", f"{sys.executable} -m cc_unichat")
    return log


async def judge(id: str, effect: Effect, state: State) -> Outcome:
    answers = {
        "route": {"lane": "lane-a", "channel": "C1"},
        "post": {"waits": False, "breaks": []},
        "advice": {"note": None},
    }
    question = effect.data["question"]
    return "judge.answered", effect.data["about"], {"question": question, **answers[question]}


async def react(id: str, effect: Effect, state: State) -> Outcome:
    return "reacted", effect.data["ref"], {}


async def publish(id: str, effect: Effect, state: State) -> Outcome:
    return "post.published", effect.data["post"], {"ref": "C1/2.0"}


async def rewrite(id: str, effect: Effect, state: State) -> Outcome:
    return "post.rewritten", effect.data["post"], {"doc": effect.data["doc"], "was": effect.data["doc"]}


async def title(id: str, effect: Effect, state: State) -> Outcome:
    return "titled", effect.data["about"], {"title": effect.data["text"][:40]}


def daemon(home: Path) -> Daemon:
    executors = {
        **EXECUTORS,
        "judge": judge,
        "react": react,
        "publish": publish,
        "rewrite": rewrite,
        "title": title,
    }
    return Daemon(Log(home / "log.db"), executors)


async def settle(daemon: Daemon) -> None:
    while pending := [task for task in daemon.running if not task.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()


def kinds(daemon: Daemon, kind: str, subject: str) -> list[Event]:
    return [event for event in daemon.log.events() if event.kind == kind and event.subject == subject]


async def until_true(check: object) -> None:
    for _ in range(500):
        if check():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("never happened")


async def test_a_local_run_streams_its_tool_calls_progress_and_cost(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pin_claude_owner(monkeypatch)
    monkeypatch.setenv("FAKE_SPLIT", "3")
    monkeypatch.setenv("FAKE_PAUSE", "0.6")
    monkeypatch.setenv("FAKE_SAY", "ask-1")
    server = daemon(run.HOME)
    async with await server.listen(run.HOME / "ccu.sock"):
        server.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        await settle(server)
    [started] = [event for event in server.log.events() if event.kind == "run.started"]
    id = started.subject
    assert started.data["host"] == "local" and started.data["pid"] > 0
    [said] = kinds(server, "say", "ask-1")
    assert said.data["run"] == id
    alive = kinds(server, "run.alive", id)
    assert all(e.data["progress"] for e in alive if "progress" in e.data)
    assert [e.data["progress"] for e in alive if "progress" in e.data][:1] == ["Print hi"]
    assert len(alive) < len(MAC.read_text().splitlines())
    [ended] = kinds(server, "run.ended", id)
    assert ended.data["outcome"] == "ok"
    assert ended.data["dollars"] == result(MAC)["total_cost_usd"]
    assert ended.data["tokens"]["claude-sonnet-5-5/cache_write"] == 8391
    assert ended.data["session"] == result(MAC)["session_id"]
    assert server.state[id].dollars == result(MAC)["total_cost_usd"]
    assert not server.state["ask-1"].open
    assert (fakes / "cwd").read_text().strip() == str((run.HOME / "runs").resolve())
    argv = (fakes / "claude").read_text()
    assert "--model opus --effort high --strict-mcp-config --advisor fable" in argv
    assert "--output-format stream-json --verbose" in argv


async def test_a_checkout_role_works_in_fresh_checkouts_of_every_clone_and_removes_them_when_it_exits(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(PROFILES["role"]["owner"], "checkout", True)

    def git(*argv: str) -> None:
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *argv], check=True, capture_output=True)

    clones = {}
    for name in ("mono", "docs"):
        origin, clone, pusher = tmp_path / f"{name}.git", tmp_path / name, tmp_path / f"{name}-pusher"
        git("init", "-q", "--bare", str(origin))
        git("clone", "-q", str(origin), str(pusher))
        git("-C", str(pusher), "commit", "-q", "--allow-empty", "-m", "old")
        git("-C", str(pusher), "push", "-q", "origin", "HEAD")
        git("clone", "-q", str(origin), str(clone))
        git("-C", str(clone), "checkout", "-q", "-b", "someone-elses-branch")
        git("-C", str(pusher), "commit", "-q", "--allow-empty", "-m", f"{name} today")
        git("-C", str(pusher), "push", "-q", "origin", "HEAD")
        clones[name] = clone
        monkeypatch.setitem(REPOS, f"o/{name}", Repo(f"o/{name}", {}, clone))
    monkeypatch.setitem(PROFILES["session"], "roots", {"DOCS_ROOT": "o/docs"})
    server = daemon(run.HOME)
    async with await server.listen(run.HOME / "ccu.sock"):
        server.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        await settle(server)
    cwd = Path((fakes / "cwd").read_text().strip())
    assert cwd.name == "mono" and cwd.parent.parent == (run.HOME / "checkouts").resolve()
    assert (fakes / "head").read_text().strip() == "mono today"
    assert (fakes / "siblings").read_text().split() == ["docs", "mono"]
    assert (fakes / "roots").read_text().strip() == str(cwd.parent / "docs")
    await until_true(lambda: not cwd.parent.exists())
    for clone in clones.values():
        listed = subprocess.run(["git", "-C", str(clone), "worktree", "list"], capture_output=True, text=True)
        assert len(listed.stdout.splitlines()) == 1
        assert (
            subprocess.run(
                ["git", "-C", str(clone), "branch", "--show-current"], capture_output=True, text=True
            ).stdout.strip()
            == "someone-elses-branch"
        )


@pytest.fixture
def clone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    def git(*argv: str) -> None:
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *argv], check=True, capture_output=True)

    origin, clone = tmp_path / "mono.git", tmp_path / "mono"
    git("init", "-q", "--bare", str(origin))
    git("clone", "-q", str(origin), str(clone))
    git("-C", str(clone), "commit", "-q", "--allow-empty", "-m", "today")
    git("-C", str(clone), "push", "-q", "origin", "HEAD")
    monkeypatch.setitem(REPOS, "o/mono", Repo("o/mono", {}, clone))
    return clone


def worktrees(clone: Path) -> int:
    listed = subprocess.run(["git", "-C", str(clone), "worktree", "list"], capture_output=True, text=True)
    return len(listed.stdout.splitlines())


async def test_a_start_cut_short_by_a_restart_checks_out_again_over_its_own_tree(clone: Path) -> None:
    first = await run.checkouts("run-7")
    second = await run.checkouts("run-7")

    assert first == second and (second[0] / ".git").exists()
    assert worktrees(clone) == 2


async def test_a_start_that_fails_after_its_checkout_leaves_no_checkout_behind(
    clone: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path / "home")
    monkeypatch.setattr(run, "detach", lambda *a, **kw: (_ for _ in ()).throw(OSError("spawn failed")))
    events, state = Log(tmp_path / "log.db"), State()
    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a"}),
    ):
        state, outbox = events.append(state, time.time(), kind, subject, data)
    [start] = [e for _, e in outbox if e.kind == "run.start"]

    kind, _, ended = await run.start("2.0", start, state)

    assert kind == "run.ended" and ended["outcome"] == "unstarted"
    assert not (tmp_path / "home" / "checkouts" / "2.0").exists() and worktrees(clone) == 1


@pytest.mark.parametrize(
    ("fails", "expected_head"),
    [
        pytest.param(2, "mono today", id="succeeds-on-second-retry"),
        pytest.param(99, "old", id="falls-back-to-origin-head"),
    ],
)
async def test_a_checkout_retries_failed_fetch_twice_and_falls_back_to_origin_head(
    fakes: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fails: int,
    expected_head: str,
) -> None:
    monkeypatch.setitem(PROFILES["role"]["owner"], "checkout", True)
    real_git = shutil.which("git")
    assert real_git is not None

    def git(*argv: str) -> None:
        subprocess.run([real_git, "-c", "user.name=t", "-c", "user.email=t@t", *argv], check=True, capture_output=True)

    origin, clone, pusher = tmp_path / "mono.git", tmp_path / "mono", tmp_path / "mono-pusher"
    git("init", "-q", "--bare", str(origin))
    git("clone", "-q", str(origin), str(pusher))
    git("-C", str(pusher), "commit", "-q", "--allow-empty", "-m", "old")
    git("-C", str(pusher), "push", "-q", "origin", "HEAD")
    git("clone", "-q", str(origin), str(clone))
    git("-C", str(clone), "checkout", "-q", "-b", "someone-elses-branch")
    git("-C", str(clone), "commit", "-q", "--allow-empty", "-m", "local wip")
    git("-C", str(pusher), "commit", "-q", "--allow-empty", "-m", "mono today")
    git("-C", str(pusher), "push", "-q", "origin", "HEAD")
    monkeypatch.setitem(REPOS, "o/mono", Repo("o/mono", {}, clone))

    wrapper = tmp_path / "bin" / "git"
    wrapper.write_text(
        "#!/bin/sh\n"
        'if [ "$3" = "fetch" ]; then\n'
        '  n=$(cat "$FAKE_LOG/fetches" 2>/dev/null || echo 0)\n'
        "  n=$((n + 1))\n"
        '  echo "$n" > "$FAKE_LOG/fetches"\n'
        f'  if [ "$n" -le {fails} ]; then\n'
        '    echo "fatal: unable to access: Recv failure: Operation timed out" >&2\n'
        "    exit 128\n"
        "  fi\n"
        "fi\n"
        f'exec {shlex.quote(real_git)} "$@"\n'
    )
    wrapper.chmod(0o755)

    monkeypatch.setenv("FAKE_SAY", "ask-1")
    server = daemon(run.HOME)
    async with await server.listen(run.HOME / "ccu.sock"):
        server.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
        await settle(server)

    [started] = [event for event in server.log.events() if event.kind == "run.started"]
    [ended] = kinds(server, "run.ended", started.subject)
    assert ended.data["outcome"] == "ok"
    assert not server.state["ask-1"].open
    assert (fakes / "fetches").read_text().strip() == "3"
    assert (fakes / "head").read_text().strip() == expected_head
    warnings = [line for line in capsys.readouterr().err.splitlines() if "origin/HEAD" in line]
    if fails > 2:
        assert len(warnings) == 1 and "Recv failure: Operation timed out" in warnings[0]
    else:
        assert warnings == []
    cwd = Path((fakes / "cwd").read_text().strip())
    await until_true(lambda: not cwd.parent.exists())


async def test_a_daemon_restart_reattaches_to_its_running_session(fakes: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pin_claude_owner(monkeypatch)
    gate = fakes / "gate"
    monkeypatch.setenv("FAKE_SPLIT", "2")
    monkeypatch.setenv("FAKE_GATE", str(gate))
    first = daemon(run.HOME)
    first.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})

    def launched() -> list[Event]:
        return [event for event in first.log.events() if event.kind == "run.started"]

    await until_true(lambda: launched() and len(Path(launched()[0].data["stream"]).read_text().splitlines()) >= 3)
    id = launched()[0].subject
    for task in list(first.running):
        task.cancel()
    await asyncio.gather(*first.running, return_exceptions=True)
    first.log.db.close()
    assert len((fakes / "claude").read_text().splitlines()) == 1

    second = daemon(run.HOME)
    second.resume()
    gate.touch()
    await settle(second)
    [ended] = kinds(second, "run.ended", id)
    assert ended.data["outcome"] == "ok" and ended.data["dollars"] == result(MAC)["total_cost_usd"]
    assert len(kinds(second, "run.started", id)) == 1
    assert (
        f"--resume {second.state[id].session} --append-system-prompt-file "
        in (fakes / "claude").read_text().splitlines()[1]
    )


async def test_a_replayed_start_launches_once_and_recovers_the_launched_pid(fakes: Path) -> None:
    state = Story()
    state("owner.said", "C1/1.0", text="ship it", channel="C1")
    state("judge.answered", "ask-1", question="route", lane="lane-a")
    effect = Effect("run.start", {"run": "run-2", "role": "owner", "about": "lane-a", "lane": "lane-a"})
    kind, _, data = await run.start("2.0", effect, state.state)
    assert kind == "run.started" and data["pid"] > 0
    gate = run.HOME / "runs" / "2.0.pid"
    await until_true(lambda: gate.exists() and gate.read_text().strip())
    Path(data["stream"]).write_bytes(b"")
    again = await run.start("2.0", effect, state.state)
    assert again == ("run.started", "run-2", {"stream": data["stream"], "pid": data["pid"], "host": "local", "read": 0})
    launched = fakes / "codex"
    await until_true(lambda: launched.exists() and launched.read_text().endswith("\n"))
    assert len(launched.read_text().splitlines()) == 1


async def test_a_second_launch_on_the_same_gate_exits_before_running_anything(tmp_path: Path) -> None:
    stream, gate = tmp_path / "1.0.jsonl", tmp_path / "1.0.pid"
    run.detach(["sh", "-c", "echo one"], stream, b"", gate)
    run.detach(["sh", "-c", "echo two"], stream, b"", gate)
    await until_true(lambda: stream.exists() and "ccu.exit" in stream.read_text())
    await asyncio.sleep(0.2)
    assert stream.read_text().count("ccu.exit") == 1
    assert run.detach(["sh", "-c", "echo three"], stream, b"", gate) == int(gate.read_text())


async def test_a_replayed_remote_start_with_a_claim_but_no_step_launches_that_step_and_claims_nothing(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    head = {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-6-0"}
    (run.HOME / "runs").mkdir()
    (run.HOME / "runs" / "6.0.jsonl").write_text(json.dumps(head) + "\n")
    state = Story()
    state("owner.said", "C1/1.0", text="ship it", channel="C1")
    state("judge.answered", "ask-1", question="route", lane="lane-a")
    state("task", "ask-1", brief="build it")
    effect = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    kind, _, data = await run.start("6.0", effect, state.state)
    assert (kind, data["host"], data["workspace"]) == ("run.started", "m-1", "w-1") and data["pid"] > 0
    logged = fakes / "cc-remote"
    await until_true(lambda: len(logged.read_text().splitlines()) >= 4)
    calls = logged.read_text().splitlines()
    assert not [c for c in calls if c.startswith("pool claim")]
    assert calls[1] == f"step m-1 --config c.yaml -- uv tool install -q -p 3.13 {run.CCU}"
    assert calls[2].startswith("step m-1 --config c.yaml -- sh -c mkdir -p ~/.config/ccu")
    assert calls[3].startswith("step --id ccu-6-0 --stdin m-1")


async def test_a_refused_claim_ends_the_run_at_once_requeues_its_task_once_then_tells_the_lane_owner(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_REFUSE", "1")
    story = routed()
    story("task", "ask-1", brief="build it")
    effect = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    kind, subject, data = await run.start("3.0", effect, story.state)
    assert (kind, subject, data["outcome"]) == ("run.ended", "run-3", "unstarted")
    assert "no warm workspace" in data["result"]
    retried = story(kind, subject, **data)
    [again] = [e.data["run"] for e in retried if e.kind == "run.start"]
    assert story.state["task-3"].open and story.state["task-3"].wait == until(again)
    story("run.ended", again, outcome="unstarted", result="RuntimeError: no warm workspace")
    assert (story.state["task-3"].open, story.state["task-3"].outcome) == (False, "unstarted")
    story("run.ended", "run-2", outcome="ok")
    assert story.state["lane-a"].run is not None


def spool(tmp: Path, head: dict, body: bytes) -> Path:
    path = tmp / "spool.jsonl"
    path.write_bytes(json.dumps(head).encode() + b"\n" + body)
    return path


def rollout(home: Path) -> None:
    (day := home / "codex" / "sessions" / "2026" / "12" / "09").mkdir(parents=True)
    shutil.copy(ROLLOUT, day / "rollout-2026-12-09T10-02-11-01a25a8a-3cd0-7401-9cea-c5f5ca7d86e2.jsonl")


def dead() -> int:
    process = subprocess.Popen(["true"])
    process.wait()
    return process.pid


async def test_a_lapsed_lease_reads_the_stream_before_calling_a_run_lost(tmp_path: Path) -> None:
    lines = MAC.read_bytes().splitlines(keepends=True)
    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, b"".join(lines[:2]))
    gate = path.with_suffix(".pid")
    pid = run.detach(["sleep", "30"], path, b"", gate)
    try:
        await until_true(lambda: gate.exists() and gate.read_text().strip())
        living = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="lane-a", stream=str(path), pid=pid)
        state = State().put(living)
        assert await run.check("9.0", Effect("run.check", {"run": "run-1"}), state) == (
            "run.alive",
            "run-1",
            {"progress": "Print hi"},
        )
        assert path.read_bytes().count(b"\n") == 3
    finally:
        os.killpg(pid, 9)
        os.waitpid(pid, 0)

    gone_pid = dead()
    gone = State().put(
        Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="lane-a", stream=str(path), pid=gone_pid)
    )
    why = f"lost: local process {gone_pid} is gone"
    checked = await run.check("9.0", Effect("run.check", {"run": "run-1"}), gone)
    lost = ("run.ended", "run-1", {"outcome": "lost", "result": why, "offset": path.stat().st_size})
    assert checked == lost
    effect = Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": 0})
    assert await run.follow("9.1", effect, gone) == lost
    assert await run.check("9.2", Effect("run.check", {"run": "run-1"}), gone) == lost


async def test_progress_carries_the_spend_so_far_priced_from_each_messages_usage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.2)
    lines = MAC.read_bytes().splitlines(keepends=True)
    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, b"".join(lines[:2]))
    living = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="lane-a", stream=str(path))
    effect = Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": 0})
    kind, _, data = await run.follow("9.0", effect, State().put(living))
    first = (2 * 2.0 + 16 * 10.0 + 11460 * 0.1 + 8310 * 4.0) / 1_000_000
    assert kind == "run.alive" and data["dollars"] == pytest.approx(first)
    model = "claude-sonnet-5-5"
    assert data["tokens"] == {f"{model}/input": 2, f"{model}/output": 16, f"{model}/cache_read": 11460} | {
        f"{model}/cache_write": 8310
    }
    with path.open("ab") as out:
        out.write(lines[1] + lines[4])
    updated = Run(
        id="run-1",
        wait=Wait(deadline=1.0),
        role="owner",
        about="lane-a",
        stream=str(path),
        dollars=data["dollars"],
        tokens=data["tokens"],
    )
    again = Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": data["offset"]})
    kind2, _, data2 = await run.follow("9.1", again, State().put(updated))
    second = (2 * 2.0 + 3 * 10.0 + 19770 * 0.1 + 81 * 2.5) / 1_000_000
    assert kind2 == "run.alive" and data2["dollars"] == pytest.approx(first + second)
    assert data2["tokens"] == {f"{model}/input": 4, f"{model}/output": 19, f"{model}/cache_read": 31230} | {
        f"{model}/cache_write": 8391
    }


def test_fable_usage_is_priced_at_fable_rates() -> None:
    usage = {
        "input_tokens": 1000,
        "output_tokens": 500,
        "cache_read_input_tokens": 10000,
        "cache_creation_input_tokens": 300,
        "cache_creation": {"ephemeral_5m_input_tokens": 200, "ephemeral_1h_input_tokens": 100},
    }
    dollars, tokens = run.cost({"model": "claude-fable-5-2", "usage": usage})
    want = (1000 * 8.0 + 500 * 40.0 + 10000 * 0.2 + 200 * 10.0 + 100 * 16.0) / 1_000_000
    assert dollars == pytest.approx(want)
    assert run.cost({"model": "claude-fable-5-2", "usage": usage | {"inference_geo": "us"}})[0] == pytest.approx(
        want * 1.1
    )
    assert tokens == {
        "claude-fable-5-2/input": 1000,
        "claude-fable-5-2/output": 500,
        "claude-fable-5-2/cache_read": 10000,
        "claude-fable-5-2/cache_write": 300,
    }


def test_ending_sums_model_usage_cost_and_resumed_runs_subtract_prior_session_spend() -> None:
    first = {
        "subtype": "success",
        "is_error": False,
        "session_id": "s-1",
        "total_cost_usd": 99.0,
        "result": "ok",
        "modelUsage": {
            "claude-opus-5-5": {"inputTokens": 10, "outputTokens": 842, "costUSD": 0.42},
            "claude-fable-5-2": {"inputTokens": 500, "outputTokens": 100, "costUSD": 1.10},
        },
    }
    second = {
        **first,
        "modelUsage": {
            "claude-opus-5-5": {"inputTokens": 20, "outputTokens": 1200, "costUSD": 0.65},
            "claude-fable-5-2": {"inputTokens": 900, "outputTokens": 150, "costUSD": 2.00},
            "claude-sonnet-5-5": {"inputTokens": 5, "outputTokens": 400, "costUSD": 0.15},
        },
    }
    end1, end2 = run.ending(first, 0, 10), run.ending(second, 0, 20)
    assert end1["dollars"] == pytest.approx(1.52) and end2["dollars"] == pytest.approx(2.80)
    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a")
    story("run.alive", "run-2", offset=5, dollars=0.10, tokens={"claude-opus-5-5/output": 18})
    assert story.state["run-2"].dollars == pytest.approx(0.10)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "done"}]}, done=True)
    story("run.ended", "run-2", **end1)
    assert story.state["run-2"].dollars == pytest.approx(1.52)
    assert story.state["run-2"].tokens["claude-opus-5-5/output"] == 842
    story("owner.said", "C1/2.0", text="next", channel="C1")
    story("judge.answered", "ask-6", question="route", lane="lane-a")
    story("run.ended", "run-7", **end2)
    assert story.state["run-7"].dollars == pytest.approx(1.28)
    assert story.state["run-7"].tokens["claude-opus-5-5/output"] == 358


async def test_stopping_a_run_ends_the_process_it_launched_removes_its_checkout_and_never_ends_one_it_did_not(
    tmp_path: Path,
) -> None:
    stream = spool(tmp_path, {"type": "ccu.start", "host": "local"}, b"")
    gate = stream.with_suffix(".pid")
    clone, tree = tmp_path / "clone", tmp_path / "checkouts" / "9.0" / "clone"
    subprocess.run(["git", "init", "-q", str(clone)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(clone),
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "a",
        ],
        check=True,
    )
    subprocess.run(["git", "-C", str(clone), "worktree", "add", "-q", "--detach", str(tree)], check=True)
    pid = run.detach(["sleep", "30"], stream, b"", gate, trees=[tree])
    await until_true(lambda: gate.exists() and gate.read_text().strip())
    launched = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="a", stream=str(stream), pid=pid)
    kind, _, data = await run.stop("9.0", Effect("run.stop", {"run": "run-1"}), State().put(launched))
    assert (kind, data["outcome"]) == ("run.ended", "lost") and data["result"].startswith("stopped")
    assert os.waitpid(pid, 0)[1] != 0
    assert not tree.parent.exists()
    assert (
        len(
            subprocess.run(
                ["git", "-C", str(clone), "worktree", "list"], capture_output=True, text=True
            ).stdout.splitlines()
        )
        == 1
    )
    stranger = subprocess.Popen(["sleep", "30"])
    other = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="a", stream=str(stream), pid=stranger.pid)
    await run.stop("9.1", Effect("run.stop", {"run": "run-1"}), State().put(other))
    assert stranger.poll() is None
    stranger.terminate()
    stranger.wait()


CUT_OFF = """#!/bin/sh
{ printf '%s' "$*" | tr '\\n' ' '; echo; } >> "$FAKE_LOG/claude"
cat > /dev/null
case " $* " in
  *" --resume "*)
    test -f "$HOME/saved.txt" || { echo "missing saved work" >&2; exit 2; }
    cat "$FAKE_STREAM"
    ;;
  *)
    echo "wip-commit" > "$HOME/saved.txt"
    head -n 20 "$FAKE_STREAM"
    exit 1
    ;;
esac
"""


def wrap_cc_remote(fakes: Path, extra_cases: str) -> None:
    path = fakes.parent / "bin" / "cc-remote"
    path.write_text(
        f"""#!/bin/sh
printf '%s\\n' "$*" >> "$FAKE_LOG/cc-remote"
case "$1 $2" in
{extra_cases}
  "pool claim") [ -z "${{FAKE_REFUSE:-}}" ] || {{ echo "no warm workspace" >&2; exit 1; }}
    echo '{{"workspace": "w-1", "machine": "m-1", "allocation": "warm"}}' ;;
  "orca pool") [ -z "${{FAKE_POOL_FAIL:-}}" ] || {{ echo "pool status unavailable" >&2; exit 1; }}
    echo '{{"members": '"${{FAKE_POOL:-null}}"'}}' ;;
  "keys push") [ -n "${{FAKE_KEYS:-}}" ] && printf '%s\\n' "$FAKE_KEYS" || echo '{{"machine": "m-1"}}' ;;
  "step attach") tail -c "+$(( $6 + 1 ))" "$FAKE_STREAM" ;;
  "destroy w-1") [ -z "${{FAKE_DESTROY:-}}" ] || {{ echo "no workspace is recorded" >&2; exit 1; }} ;;
  status*) [ -n "${{FAKE_STATUS_FAIL:-}}" ] && {{ echo "status unavailable" >&2; exit 1; }}
    echo '{{"workspaces": '"${{FAKE_RECORDED:-null}}"'}}' ;;
  step*) while [ "$1" != "--" ]; do shift; done; shift; HOME="$FAKE_LOG/box" exec "$@" ;;
esac
"""
    )
    path.chmod(0o755)


FOLLOW = """if [ -e "$FAKE_LOG/box/.cc-remote/steps/$sid/lock" ]; then
      [ -z "${FAKE_FOLLOW_FAIL:-}" ] || { echo "boat attach error" >&2; exit 1; }
      cat "$FAKE_STREAM"; exit 0
    fi"""


@pytest.mark.parametrize(
    ("body", "said", "code", "kept", "ended"),
    [
        pytest.param(b"", b"cc-remote: boat detach command: 503\n", 1, False, {"outcome": "unstarted"}, id="silent"),
        pytest.param(b"", b"", 1, False, {"outcome": "unstarted"}, id="silent, no stderr"),
        pytest.param(b"", b"", 1, True, {"outcome": "lost"}, id="silent on a kept box"),
        pytest.param(b'{"type":"system"}\n', b"", 1, False, {"outcome": "lost"}, id="cut off mid-work"),
        pytest.param(b"", b"", None, False, {"outcome": "lost"}, id="its follower vanished"),
    ],
)
def test_a_step_that_exits_having_written_nothing_never_started(
    tmp_path: Path, body: bytes, said: bytes, code: int | None, kept: bool, ended: dict
) -> None:
    stream = tmp_path / "1.0.jsonl"
    head = {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-1-0"} | (
        {"kept": True} if kept else {}
    )
    stream.write_bytes(
        (json.dumps(head) + "\n").encode() + body + run.EXIT.encode() + json.dumps(code).encode() + b"}\n"
    )
    stream.with_suffix(".log").write_bytes(b"cc-remote: step ccu-1-0 on m-1\n" + said)
    out = run.ending(None, code, 10, None, stream)
    reason = (said.decode().strip() or "cc-remote: step ccu-1-0 on m-1") if ended["outcome"] == "unstarted" else None
    assert out == ended | {"offset": 10} | ({"result": f"unstarted: {reason}"} if reason else {})


@pytest.mark.usefixtures("quiet_meta")
async def test_a_builder_whose_step_never_started_retries_on_a_fresh_box_and_tallies_no_lost_host(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wrap_cc_remote(
        fakes,
        """  "step --id")
    if [ ! -f "$FAKE_LOG/refused" ]; then : > "$FAKE_LOG/refused"; echo "boat detach command: 503" >&2; exit 1; fi
    while [ "$1" != "--" ]; do shift; done; shift; HOME="$FAKE_LOG/box" exec "$@" ;;""",
    )
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')
    server = daemon(run.HOME)
    server.submit("owner.said", "C1/1.0", {"text": "publish the page", "channel": "C1"})
    await settle(server)
    seq = server.submit("task", "ask-1", {"brief": "publish the page", "role": "builder"}).seq
    await settle(server)
    calls = (fakes / "cc-remote").read_text().splitlines()
    [first, second] = sorted((r for r in server.state.of(Run) if r.about == f"task-{seq}"), key=lambda r: r.started)
    assert (first.outcome, second.outcome, server.state[f"task-{seq}"].outcome) == ("unstarted", "ok", "ok")
    assert first.result == "unstarted: boat detach command: 503"
    assert len([c for c in calls if c.startswith("pool claim")]) == 2
    assert calls.count("destroy w-1 --config c.yaml") == 2 and not any(c.startswith("step attach") for c in calls)
    assert not [d for d in server.state.defects if d.startswith("host.lost")]


@pytest.mark.usefixtures("quiet_meta")
async def test_a_builder_cut_off_mid_work_resumes_its_session_on_the_same_box(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (fakes.parent / "bin" / "claude").write_text(CUT_OFF)
    wrap_cc_remote(
        fakes,
        """  "step --id")
    sid="$3"
    while [ "$1" != "--" ]; do shift; done; shift
    HOME="$FAKE_LOG/box" "$@"
    rc=$?
    mkdir -p "$FAKE_LOG/box/.cc-remote/steps/$sid"
    : > "$FAKE_LOG/box/.cc-remote/steps/$sid/lock"
    printf '%s\\n' "$$" > "$FAKE_LOG/box/.cc-remote/steps/$sid/pid"
    printf '%s\\n' "$rc" > "$FAKE_LOG/box/.cc-remote/steps/$sid/exit"
    exit "$rc" ;;""",
    )
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')
    server = daemon(run.HOME)
    server.submit("owner.said", "C1/1.0", {"text": "rebase public-sanitize", "channel": "C1"})
    await settle(server)
    seq = server.submit("task", "ask-1", {"brief": "rebase public-sanitize", "role": "builder"}).seq
    await settle(server)
    calls = (fakes / "cc-remote").read_text().splitlines()
    [first, second] = sorted((r for r in server.state.of(Run) if r.about == f"task-{seq}"), key=lambda r: r.started)
    assert (first.outcome, second.outcome, server.state[f"task-{seq}"].outcome) == ("lost", "ok", "ok")
    assert (first.host, first.workspace, second.host, second.workspace) == ("m-1", "w-1", "m-1", "w-1")
    assert [c for c in calls if c.startswith("pool claim")] == [f"pool claim ccu-{seq}-0 --config c.yaml"]
    steps = [c.split()[2] for c in calls if c.startswith("step --id")]
    assert len(steps) == 2 and steps[0] != steps[1]
    assert calls.count("destroy w-1 --config c.yaml") == 1 and calls[-1] == "destroy w-1 --config c.yaml"
    [cold, resumed] = (fakes / "claude").read_text().splitlines()
    assert (
        "--resume" not in cold
        and "--resume 37b41fd0-30c3-4480-8913-fb6cef305d18 --append-system-prompt-file " in resumed
    )


@pytest.mark.usefixtures("quiet_meta")
async def test_a_builder_whose_stream_fails_while_its_step_is_still_running_reattaches_without_a_second_writer(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (fakes.parent / "bin" / "claude").write_text(CUT_OFF)
    holder_pid_file = fakes / "holder.pid"
    holder_script = (
        "import fcntl, os, pathlib, sys, time\n"
        "lock = pathlib.Path(sys.argv[1])\n"
        "lock.parent.mkdir(parents=True, exist_ok=True)\n"
        "fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)\n"
        "fcntl.flock(fd, fcntl.LOCK_EX)\n"
        "pathlib.Path(sys.argv[2]).write_text(str(os.getpid()))\n"
        "time.sleep(30)\n"
    )
    holder_py = fakes / "hold_lock.py"
    holder_py.write_text(holder_script)
    holder_cmd = f"{shlex.quote(sys.executable)} {shlex.quote(str(holder_py))}"
    holder_pid_arg = shlex.quote(str(holder_pid_file))
    wrap_cc_remote(
        fakes,
        f"""  "step --id")
    sid="$3"
    while [ "$1" != "--" ]; do shift; done; shift
    {FOLLOW}
    {holder_cmd} "$FAKE_LOG/box/.cc-remote/steps/$sid/lock" {holder_pid_arg} &
    while [ ! -s {holder_pid_arg} ]; do sleep 0.01; done
    HOME="$FAKE_LOG/box" exec "$@" ;;""",
    )
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')
    server = daemon(run.HOME)
    try:
        server.submit("owner.said", "C1/1.0", {"text": "rebase public-sanitize", "channel": "C1"})
        await settle(server)
        seq = server.submit("task", "ask-1", {"brief": "rebase public-sanitize", "role": "builder"}).seq
        await settle(server)
    finally:
        if holder_pid_file.is_file() and (raw := holder_pid_file.read_text().strip()).isdigit():
            try:
                os.kill(int(raw), 9)
            except ProcessLookupError:
                pass
    calls = (fakes / "cc-remote").read_text().splitlines()
    [first, second] = sorted((r for r in server.state.of(Run) if r.about == f"task-{seq}"), key=lambda r: r.started)
    assert (first.outcome, second.outcome, server.state[f"task-{seq}"].outcome) == ("lost", "ok", "ok")
    assert (first.host, first.workspace, second.host, second.workspace) == ("m-1", "w-1", "m-1", "w-1")
    assert [c for c in calls if c.startswith("pool claim")] == [f"pool claim ccu-{seq}-0 --config c.yaml"]
    steps = [c for c in calls if c.startswith("step --id")]
    assert len(steps) == 2 and all(c.startswith(f"step --id ccu-{seq}-0 ") for c in steps)
    assert len((fakes / "claude").read_text().splitlines()) == 1
    assert calls.count("destroy w-1 --config c.yaml") == 1 and calls[-1] == "destroy w-1 --config c.yaml"
    assert (fakes / "box" / "saved.txt").read_text().strip() == "wip-commit"
    head, _, body = Path(second.stream).read_bytes().partition(b"\n")
    assert json.loads(head)["step"] == f"ccu-{seq}-0" and body.startswith(SPRITE.read_bytes())


PROBE_FAILS = """
  "step m-1")
    case "$*" in *"ccu.step:"*) echo "box unreachable" >&2; exit 1 ;; esac
    while [ "$1" != "--" ]; do shift; done; shift; HOME="$FAKE_LOG/box" exec "$@" ;;"""


@pytest.mark.parametrize("follows", [True, False], ids=["follow recovers", "follow fails again"])
@pytest.mark.parametrize("mode", ["status_fails", "probe_fails"])
@pytest.mark.usefixtures("quiet_meta")
async def test_a_builder_with_unknown_step_state_follows_its_own_step_and_keeps_its_box_until_it_ends(
    mode: str, follows: bool, fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (fakes.parent / "bin" / "claude").write_text(CUT_OFF)
    step = f"""  "step --id")
    sid="$3"
    {FOLLOW}
    while [ "$1" != "--" ]; do shift; done; shift
    mkdir -p "$FAKE_LOG/box/.cc-remote/steps/$sid" && : > "$FAKE_LOG/box/.cc-remote/steps/$sid/lock"
    HOME="$FAKE_LOG/box" exec "$@" ;;"""
    status_after_claim = (
        """
  status*)
    if grep -q "^pool claim" "$FAKE_LOG/cc-remote" 2>/dev/null; then
      echo "status unavailable" >&2; exit 1
    fi
    echo '{"workspaces": []}' ;;"""
        if mode == "status_fails"
        else ""
    )
    wrap_cc_remote(fakes, step + status_after_claim + (PROBE_FAILS if mode == "probe_fails" else ""))
    if not follows:
        monkeypatch.setenv("FAKE_FOLLOW_FAIL", "1")
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')
    server = daemon(run.HOME)
    server.submit("owner.said", "C1/1.0", {"text": "rebase public-sanitize", "channel": "C1"})
    await settle(server)
    seq = server.submit("task", "ask-1", {"brief": "rebase public-sanitize", "role": "builder"}).seq
    await settle(server)
    calls = (fakes / "cc-remote").read_text().splitlines()
    [first, second] = sorted((r for r in server.state.of(Run) if r.about == f"task-{seq}"), key=lambda r: r.started)
    ended = ("lost", "ok", "ok") if follows else ("lost", "lost", "lost")
    assert (first.outcome, second.outcome, server.state[f"task-{seq}"].outcome) == ended
    assert (first.host, first.workspace, second.host, second.workspace) == ("m-1", "w-1", "m-1", "w-1")
    assert [c for c in calls if c.startswith("pool claim")] == [f"pool claim ccu-{seq}-0 --config c.yaml"]
    steps = [c for c in calls if c.startswith("step --id")]
    assert len(steps) == 2 and all(c.startswith(f"step --id ccu-{seq}-0 ") for c in steps)
    assert len((fakes / "claude").read_text().splitlines()) == 1
    assert (fakes / "box" / "saved.txt").read_text().strip() == "wip-commit"
    assert calls.count("destroy w-1 --config c.yaml") == 1
    assert not list(server.state.of(Release))


@pytest.mark.usefixtures("quiet_meta")
async def test_a_lost_builder_follows_exit_zero_resumes_dead_pgrp_and_releases_workspace_on_retry_loss(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (fakes.parent / "bin" / "claude").write_text(CUT_OFF)
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))

    # 1. Step finished with exit 0 while stream was down -> following it recovers the result with no second writer.
    wrap_cc_remote(
        fakes,
        f"""  "step --id")
    sid="$3"
    {FOLLOW}
    while [ "$1" != "--" ]; do shift; done; shift
    HOME="$FAKE_LOG/box" "$@"
    rc=$?
    mkdir -p "$FAKE_LOG/box/.cc-remote/steps/$sid"
    : > "$FAKE_LOG/box/.cc-remote/steps/$sid/lock"
    printf '0\\n' > "$FAKE_LOG/box/.cc-remote/steps/$sid/exit"
    exit "$rc" ;;""",
    )
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')
    server = daemon(run.HOME)
    server.submit("owner.said", "C1/1.0", {"text": "rebase", "channel": "C1"})
    await settle(server)
    seq1 = server.submit("task", "ask-1", {"brief": "finish cleanly", "role": "builder"}).seq
    await settle(server)
    calls1 = (fakes / "cc-remote").read_text().splitlines()
    assert server.state[f"task-{seq1}"].outcome == "ok"
    assert len((fakes / "claude").read_text().splitlines()) == 1
    assert [c.split()[2] for c in calls1 if c.startswith("step --id")] == [f"ccu-{seq1}-0"] * 2
    assert calls1.count("destroy w-1 --config c.yaml") == 1

    # 2. Step died without exit file (dead pgrp) -> confirmed finished -> resumes on same box and cleans up.
    (fakes / "cc-remote").write_text("")
    (fakes / "claude").write_text("")
    dead_pid = dead()
    wrap_cc_remote(
        fakes,
        f"""  "step --id")
    sid="$3"
    while [ "$1" != "--" ]; do shift; done; shift
    HOME="$FAKE_LOG/box" "$@"
    rc=$?
    mkdir -p "$FAKE_LOG/box/.cc-remote/steps/$sid"
    : > "$FAKE_LOG/box/.cc-remote/steps/$sid/lock"
    printf '{dead_pid}\\n' > "$FAKE_LOG/box/.cc-remote/steps/$sid/pid"
    exit "$rc" ;;""",
    )
    seq2 = server.submit("task", "ask-1", {"brief": "killed mid-step", "role": "builder"}).seq
    await settle(server)
    calls2 = (fakes / "cc-remote").read_text().splitlines()
    assert server.state[f"task-{seq2}"].outcome == "ok"
    assert [c for c in calls2 if c.startswith("pool claim")] == [f"pool claim ccu-{seq2}-0 --config c.yaml"]
    assert len((fakes / "claude").read_text().splitlines()) == 2
    assert calls2.count("destroy w-1 --config c.yaml") == 1

    # 3. Following fails a second time -> task closes and retained workspace is released once.
    (fakes / "cc-remote").write_text("")
    (fakes / "claude").write_text("")
    monkeypatch.setenv("FAKE_FOLLOW_FAIL", "1")
    wrap_cc_remote(
        fakes,
        f"""  "step --id")
    sid="$3"
    {FOLLOW}
    while [ "$1" != "--" ]; do shift; done; shift
    HOME="$FAKE_LOG/box" "$@"
    rc=$?
    mkdir -p "$FAKE_LOG/box/.cc-remote/steps/$sid"
    : > "$FAKE_LOG/box/.cc-remote/steps/$sid/lock"
    printf '0\\n' > "$FAKE_LOG/box/.cc-remote/steps/$sid/exit"
    exit "$rc" ;;""",
    )
    seq3 = server.submit("task", "ask-1", {"brief": "attach drops twice", "role": "builder"}).seq
    await settle(server)
    calls3 = (fakes / "cc-remote").read_text().splitlines()
    assert server.state[f"task-{seq3}"].outcome == "lost"
    assert len((fakes / "claude").read_text().splitlines()) == 1
    assert calls3.count("destroy w-1 --config c.yaml") == 1
    assert not list(server.state.of(Release))
    monkeypatch.delenv("FAKE_FOLLOW_FAIL")

    # 4. Resume setup fails (keys push fails before run.started) -> task closes, retained workspace released once.
    (fakes / "cc-remote").write_text("")
    (fakes / "claude").write_text("")
    wrap_cc_remote(
        fakes,
        """  "keys push")
    if [ -f "$FAKE_LOG/keys_once" ]; then echo "keys down" >&2; exit 1; fi
    : > "$FAKE_LOG/keys_once"
    echo '{"machine": "m-1"}' ;;
  "step --id")
    sid="$3"
    while [ "$1" != "--" ]; do shift; done; shift
    HOME="$FAKE_LOG/box" "$@"
    rc=$?
    mkdir -p "$FAKE_LOG/box/.cc-remote/steps/$sid"
    : > "$FAKE_LOG/box/.cc-remote/steps/$sid/lock"
    printf '%s\\n' "$rc" > "$FAKE_LOG/box/.cc-remote/steps/$sid/exit"
    exit "$rc" ;;""",
    )
    seq4 = server.submit("task", "ask-1", {"brief": "keys fail on resume", "role": "builder"}).seq
    await settle(server)
    calls4 = (fakes / "cc-remote").read_text().splitlines()
    assert server.state[f"task-{seq4}"].outcome == "lost"
    assert len((fakes / "claude").read_text().splitlines()) == 1
    assert calls4.count("destroy w-1 --config c.yaml") == 1
    assert not list(server.state.of(Release))

    # 5. Box confirmed gone from status -> retry claims a fresh box and runs fresh (no --resume).
    (fakes / "cc-remote").write_text("")
    (fakes / "claude").write_text("")
    (fakes.parent / "bin" / "claude").write_text(
        """#!/bin/sh
{ printf '%s' "$*" | tr '\\n' ' '; echo; } >> "$FAKE_LOG/claude"
cat > /dev/null
if [ ! -f "$FAKE_LOG/first_done" ]; then
  : > "$FAKE_LOG/first_done"
  head -n 20 "$FAKE_STREAM"
  exit 1
fi
cat "$FAKE_STREAM"
"""
    )
    wrap_cc_remote(fakes, "")
    monkeypatch.setenv("FAKE_RECORDED", "[]")
    seq5 = server.submit("task", "ask-1", {"brief": "box vanished", "role": "builder"}).seq
    await settle(server)
    calls5 = (fakes / "cc-remote").read_text().splitlines()
    assert server.state[f"task-{seq5}"].outcome == "ok"
    assert len([c for c in calls5 if c.startswith("pool claim")]) == 2
    assert all("--resume" not in line for line in (fakes / "claude").read_text().splitlines())
    assert calls5.count("destroy w-1 --config c.yaml") == 1


async def test_a_builder_whose_rules_pass_linuxs_one_argument_limit_starts_and_reads_them_whole(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    words = "The owner's words: don't stop.\n" * 5000
    assert len(words.encode()) > 128 * 1024
    monkeypatch.setitem(REPOS, "o/big", Repo("o/big", {"rules": words}))
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    pin_claude_owner(monkeypatch)
    server = daemon(run.HOME)
    server.submit("owner.said", "C1/1.0", {"text": "fix the flaky test", "channel": "C1"})
    await settle(server)
    seq = server.submit("task", "ask-1", {"brief": "fix the flaky test", "role": "builder"}).seq
    await settle(server)
    assert server.state[f"task-{seq}"].outcome == "ok"
    assert all(len(c) < 16 * 1024 for c in (fakes / "cc-remote").read_text().splitlines())
    systems = [p.read_text() for p in fakes.glob("system.*")]
    assert run.command("builder", None, False)[1].decode() in systems
    assert all(words.strip() in system for system in systems)
    briefs = [
        b["projection"]["subject"] for p in fakes.glob("stdin.*") if "projection" in (b := json.loads(p.read_text()))
    ]
    assert [b["brief"] for b in briefs if b["id"] == f"task-{seq}"] == ["fix the flaky test"]


async def test_a_builder_runs_on_a_claimed_sprite_with_its_whole_brief_and_releases_it(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setattr(effects, "URL", "https://mac.tail.ts.net:41330/")
    server = daemon(run.HOME)
    server.submit("owner.said", "C1/1.0", {"text": "fix the flaky test", "channel": "C1"})
    await settle(server)
    server.submit("ruling", "ci", {"words": "retry only the failed tests"})
    seq = server.submit("task", "ask-1", {"brief": "fix the flaky test", "role": "builder"}).seq
    await settle(server)
    calls = (fakes / "cc-remote").read_text().splitlines()
    calls = calls[calls.index(f"pool claim ccu-{seq}-0 --config c.yaml") :]
    assert calls[1] == "keys push m-1 --config c.yaml"
    assert calls[2] == f"step m-1 --config c.yaml -- uv tool install -q -p 3.13 {run.CCU}"
    assert calls[3].startswith("step m-1 --config c.yaml -- sh -c mkdir -p ~/.config/ccu && git config --file ")
    assert calls[4].startswith(f"step --id ccu-{seq}-0 --stdin m-1 --config c.yaml -- env ")
    assert f"CCU_RUN=run-{seq}" in calls[4]
    assert "CCU_URL=https://mac.tail.ts.net:41330/" in calls[4]
    assert "CLAUDE_CODE_PROMPT_CACHE_TTL=5m" in calls[4]
    assert "claude -p --output-format stream-json" in calls[4] and "--model opus --effort high" in calls[4]
    assert calls[-1] == "destroy w-1 --config c.yaml"
    assert set((fakes / "uv").read_text().splitlines()) == {f"tool install -q -p 3.13 {run.CCU}"}
    [ended] = kinds(server, "run.ended", f"run-{seq}")
    assert ended.data["outcome"] == "ok" and ended.data["dollars"] == result(SPRITE)["total_cost_usd"]
    assert server.state[f"run-{seq}"].host == "m-1"
    assert server.state[f"run-{seq}"].workspace == "w-1"
    assert server.state[f"run-{seq}"].attach == [
        str(fakes.parent / "bin" / "cc-remote"),
        "attach",
        "w-1",
        "--config",
        "c.yaml",
    ]
    assert kinds(server, "host.released", f"release-run-{seq}")
    assert f"release-run-{seq}" not in server.state.subjects
    briefs = [json.loads(path.read_text()) for path in fakes.glob("stdin.*")]
    [projection] = [
        b["projection"] for b in briefs if "projection" in b and b["projection"]["subject"]["id"] == f"task-{seq}"
    ]
    assert projection["subject"]["brief"] == "fix the flaky test"
    assert {s["id"] for s in projection["lineage"]} == {"ask-1", "lane-a"}
    assert [r["words"] for r in projection["rulings"]] == ["retry only the failed tests"]


COMMITS = """#!/bin/sh
for clone in $FAKE_CLONES; do
  git -C "$clone" commit -q --allow-empty -m x
  git -C "$clone" log -1 --format='%ae %ce' >> "$FAKE_LOG/emails.$CCU_RUN"
done
cat "$FAKE_STREAM"
"""


async def test_a_remote_run_commits_to_a_yasyf_clone_as_the_noreply_address_and_to_any_other_as_the_host_keys_say(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clones = []
    urls = ("https://github.com/yasyf/cc-unichat.git", "git@github.com:yasyf/cc-slack", "https://github.com/acme/app")
    for url in urls:
        clones.append(clone := tmp_path / "clones" / url.rsplit("/", 1)[1])
        subprocess.run(["git", "init", "-q", str(clone)], check=True)
        subprocess.run(["git", "-C", str(clone), "remote", "add", "origin", url], check=True)
    (fakes.parent / "bin" / "claude").write_text(COMMITS)
    keys = {"GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "user.name", "GIT_CONFIG_VALUE_0": "Ada Lovelace"}
    for name, value in (keys | {"GIT_CONFIG_KEY_1": "user.email", "GIT_CONFIG_VALUE_1": "dev@acme.example"}).items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("FAKE_CLONES", " ".join(map(str, clones)))
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    server = daemon(run.HOME)
    server.submit("owner.said", "C1/1.0", {"text": "fix the flaky test", "channel": "C1"})
    await settle(server)
    seq = server.submit("task", "ask-1", {"brief": "fix the flaky test", "role": "builder"}).seq
    await settle(server)
    noreply, other = "709645+yasyf@users.noreply.github.com", "dev@acme.example"
    assert (fakes / f"emails.run-{seq}").read_text().splitlines() == [f"{noreply} {noreply}"] * 2 + [f"{other} {other}"]


async def test_a_dropped_builder_client_reattaches_to_its_spool_on_the_sprite(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1", "machine": "m-1"}]')
    held = b"".join(SPRITE.read_bytes().splitlines(keepends=True)[:15])
    head = {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-6-0"}
    path = spool(tmp_path, head, held)
    state = State().put(
        Run(id="run-6", wait=Wait(deadline=1.0), role="builder", about="t", stream=str(path), pid=dead())
    )
    kind, _, data = await run.check("9.0", Effect("run.check", {"run": "run-6"}), state)
    assert kind == "run.alive" and data["pid"] > 0
    offset, ended = 0, ("", "", {})
    for _ in range(50):
        follow_eff = Effect("run.follow", {"run": "run-6", "stream": str(path), "offset": offset})
        ended = await run.follow("9.1", follow_eff, state)
        if ended[0] == "run.ended":
            break
        assert ended[0] == "run.alive"
        offset = ended[2]["offset"]
    assert ended[0] == "run.ended" and ended[2]["outcome"] == "ok"
    assert f"step attach m-1 ccu-6-0 --offset {len(held)} --config c.yaml" in (fakes / "cc-remote").read_text()
    body = path.read_bytes().splitlines()[1:-1]
    assert b"\n".join(body) + b"\n" == SPRITE.read_bytes()


def test_queued_tasks_start_in_rank_then_seq_order_within_each_rank_cap_and_waiting_is_no_defect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(CAPS, 1, 1)
    monkeypatch.setitem(CAPS, 2, 1)
    story = Story()
    story("owner.said", "C1/1.0", text="a", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", rank=2)
    story("owner.said", "C2/1.0", text="b", channel="C2")
    story("judge.answered", "ask-3", question="route", lane="lane-b", rank=1)
    assert story.kinds(story("task", "ask-1", brief="a1")) == ["run.start", "title"]
    assert story.kinds(story("task", "ask-1", brief="a2")) == ["title"]
    assert story.kinds(story("task", "ask-3", brief="b1")) == ["run.start", "title"]
    assert story.kinds(story("task", "ask-3", brief="b2")) == ["title"]
    assert story.kinds(story("task", "ask-1", brief="a3")) == ["title"]
    assert story.state.defects == {} and not [t for t in story.state.of(Task) if t.lane == META]
    assert [t.id for t in queued(story.state)] == ["task-8", "task-6", "task-9"]
    assert story.state["task-6"].wait == until("run-5")
    started = story("run.ended", "run-7", outcome="ok")
    assert [e.data["about"] for e in started if e.kind == "run.start" and e.data["role"] == "builder"] == ["task-8"]
    started = story("run.ended", "run-5", outcome="ok")
    assert [e.data["about"] for e in started if e.kind == "run.start" and e.data["role"] == "builder"] == ["task-6"]
    assert story.state["task-9"].wait == until("run-11-task-6")
    assert story.state["task-5"].outcome == "ok" and story.state["task-5"].wait is None


def test_incidents_outrank_priorities_which_outrank_the_rest() -> None:
    assert CAPS[0] > CAPS[1] > CAPS[2] >= 1


COMMAND_ROLES = sorted(role for role, p in PROFILES["role"].items() if p["host"] != "cursor")


@pytest.mark.parametrize("role", COMMAND_ROLES)
async def test_every_role_runs_light_at_high_or_medium_effort_with_no_advisor(
    role: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path / "home")
    monkeypatch.delenv("CODEX_HOME", raising=False)
    argv = command(role, None, True)[0]
    profile = PROFILES["role"][role]
    assert profile["effort"] in ("high", "medium")
    assert "--advisor" not in argv
    if codex.is_codex(profile["model"]):
        assert profile["model"] == "gpt-6.3-astra" and profile["effort"] == "medium"
        assert "advisor" not in profile
        assert argv[:2] == ["codex", "exec"] and argv[argv.index("-m") + 1] == "gpt-6.3-astra"
        overrides = codex_overrides(argv)
        want = [
            "model_reasoning_effort=medium",
            codex.OAIAPI,
            "model_provider=oaiapi",
            "features.multi_agent=false",
            "features.skip_host_skill_discovery=true",
            codex.SHELL_ENV,
            "features.hooks=true",
        ]
        if role == "owner":
            want += [
                'web_search="disabled"',
                "features.view_image=false",
                "skills.bundled.enabled=false",
                "skills.include_instructions=false",
                'personality="none"',
                "include_apps_instructions=false",
                "include_collaboration_mode_instructions=false",
                'model_reasoning_summary="none"',
            ]
            inst_raw = next(item.split("=", 1)[1] for item in overrides if item.startswith("model_instructions_file="))
            assert Path(json.loads(inst_raw)) == Path(codex.__file__).parent / "roles" / "codex.md"
        for item in want:
            assert item in overrides
        plugin = [str(run.PLUGIN)] if profile.get("plugin") else []
    else:
        assert profile["model"] in ("opus", "sonnet")
        assert "--advisor" not in argv
        assert argv[argv.index("--disallowedTools") + 1] == "AskUserQuestion,EnterPlanMode,ExitPlanMode"
        assert ("--strict-mcp-config" in argv) is (role not in ("operator", "research"))
        settings = json.loads(argv[argv.index("--settings") + 1])
        assert settings["autoMemoryEnabled"] is False
        assert settings["claudeMdExcludes"] == [
            str(Path.home() / ".claude" / "CLAUDE.md"),
            str(run.HOME / "checkouts/**"),
        ]
        assert "allowedMcpServers" not in settings and argv.count("--disallowedTools") == 1
        assert settings["enabledPlugins"] == {"captain-hook@captain-hook": True}
        plugin = [argv[argv.index("--plugin-dir") + 1]] if "--plugin-dir" in argv else []
    monkeypatch.setattr(run, "REPOS", {})
    env = await environment("run-1", role)
    assert env["CCU_RUN"] == env["HOOKS_CCU_RUN"] == "run-1"
    assert Path(env["HOOKS_CCU"]).name == "ccu"
    assert env["CAPT_HOOK_PACKS"].split(os.pathsep) == ["cc-notes@cc-notes", *plugin]
    assert env["HOOKS_CCN_REPOS"] == ""
    assert env["HOOKS_CCN_LEDGER_NOTE"] == "off"
    assert env["CLAUDE_CODE_PROMPT_CACHE_TTL"] == "5m"
    if codex.is_codex(profile["model"]):
        assert env["CODEX_HOME"] == str(run.HOME / "codex")
        assert (run.HOME / "codex" / "hooks.json").is_file()
    else:
        assert "CODEX_HOME" not in env
    first, second = tmp_path / "mono", tmp_path / "docs"
    monkeypatch.setattr(
        run,
        "REPOS",
        {"o/mono": Repo("o/mono", {}, first), "o/none": Repo("o/none", {}), "o/docs": Repo("o/docs", {}, second)},
    )
    configured = await environment("run-1", role)
    assert configured["HOOKS_CCN_REPOS"] == os.pathsep.join([str(first), str(second)])
    assert configured["HOOKS_CCN_LEDGER_NOTE"] == "off"


SEARCH = {"search": {"type": "http", "url": "https://mcp.example/mcp", "headers": {"x-api-key": "${SEARCH_KEY:-}"}}}


def test_a_roles_configured_mcp_servers_and_denied_tools_reach_it_and_a_builder_gets_neither(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert "mcp" not in PROFILES["role"]["owner"]
    pin_claude_owner(monkeypatch)
    monkeypatch.setitem(PROFILES["role"], "owner", PROFILES["role"]["owner"] | {"mcp": SEARCH})
    monkeypatch.setitem(PROFILES["session"], "denied", ["mcp__plugin_metrics__delete_*", "mcp__plugin_metrics__edit_*"])
    owner, builder = command("owner", None, True)[0], command("builder", None, False)[0]
    assert json.loads(owner[owner.index("--mcp-config") + 1])["mcpServers"] == SEARCH
    assert json.loads(builder[builder.index("--mcp-config") + 1]) == {"mcpServers": {}}
    assert [owner[i + 1] for i, arg in enumerate(owner) if arg == "--disallowedTools"] == [
        "AskUserQuestion,EnterPlanMode,ExitPlanMode",
        "mcp__plugin_metrics__delete_*,mcp__plugin_metrics__edit_*",
    ]


def test_checkout_and_a_strict_mcp_config_are_two_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(PROFILES["role"], "find", PROFILES["role"]["find"] | {"checkout": True})
    monkeypatch.setitem(PROFILES["role"], "review", PROFILES["role"]["review"] | {"strict_mcp": False})
    assert "--strict-mcp-config" in command("find", None, True)[0]
    assert "--strict-mcp-config" not in command("review", None, True)[0]


async def test_the_daemon_runs_each_secret_command_once_and_every_run_inherits_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[list[str]] = []

    async def secret(*argv: str, **_: object) -> tuple[int, str]:
        asked.append(list(argv))
        return 0, "search-secret\n"

    monkeypatch.setattr(changes, "spawned", secret)
    monkeypatch.setitem(PROFILES, "secrets", {"SEARCH_KEY": ["keychain", "read", "search-key"]})
    monkeypatch.setitem(PROFILES["role"], "research", PROFILES["role"]["research"] | {"mcp": SEARCH})
    monkeypatch.setenv("SEARCH_KEY", "")
    assert await run.remember_secrets() == []
    envs = [await environment(f"run-{n}", role) for n in range(100) for role in ("owner", "operator", "research")]
    assert asked == [["keychain", "read", "search-key"]]
    assert {env["SEARCH_KEY"] for env in envs} == {"search-secret"}
    argv = command("research", None, True)[0]
    assert json.loads(argv[argv.index("--mcp-config") + 1])["mcpServers"]["search"]["headers"] == {
        "x-api-key": "${SEARCH_KEY:-}"
    }
    assert not any("search-secret" in arg for arg in argv)


async def test_a_secret_set_inherit_false_is_read_only_when_used_and_never_reaches_a_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[list[str]] = []

    async def secret(*argv: str, **_: object) -> tuple[int, str]:
        asked.append(list(argv))
        return 0, f"{argv[-1]}-secret\n"

    monkeypatch.setattr(changes, "spawned", secret)
    kept = {"command": ["keychain", "read", "deploy"], "inherit": False}
    monkeypatch.setitem(PROFILES, "secrets", {"SEARCH_KEY": ["keychain", "read", "search"], "DEPLOY_KEY": kept})
    monkeypatch.setenv("DEPLOY_KEY", "from-the-shell")
    assert await run.remember_secrets() == []
    assert asked == [["keychain", "read", "search"]] and "DEPLOY_KEY" not in await environment("run-1", "owner")
    assert await run.config.secret("DEPLOY_KEY") == "deploy-secret" and asked[-1] == ["keychain", "read", "deploy"]


async def test_a_local_job_filters_kept_secrets_from_its_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path / "home")
    reader = tmp_path / "read-search"
    reader.write_text(f"#!{sys.executable}\nprint('search-secret')\n")
    reader.chmod(0o755)
    kept = {"command": [str(tmp_path / "never-run")], "inherit": False}
    monkeypatch.setitem(PROFILES, "secrets", {"SEARCH_KEY": [str(reader)], "DEPLOY_KEY": kept})
    monkeypatch.setenv("DEPLOY_KEY", "deploy-from-shell")
    monkeypatch.setenv("CEREBRAS_API_KEY", "title-from-shell")
    monkeypatch.setenv("CLAUDECODE", "1")
    monkeypatch.delenv("SEARCH_KEY", raising=False)
    keys = ("SEARCH_KEY", "DEPLOY_KEY", "CEREBRAS_API_KEY", "CLAUDECODE", "CCU_RUN")
    script = f"import json, os; print(json.dumps({{k: os.environ.get(k) for k in {keys!r}}}))"
    probe = f"{shlex.quote(sys.executable)} -c {shlex.quote(script)}"
    lane = Lane(id="lane-a", wait=OWNER, channel="C1")
    task = Task(
        id="task-1",
        wait=OWNER,
        ask="ask-1",
        lane="lane-a",
        brief="env check",
        role=run.JOB,
        needs={"command": probe, "host": "local"},
    )
    started_run = Run(id="run-1", wait=OWNER, about="task-1", lane="lane-a", role=run.JOB)
    state = State().put(lane, task, started_run)
    effect = Effect("run.start", {"run": "run-1", "about": "task-1", "role": run.JOB, "lane": "lane-a"})
    kind, subject, data = await run.start("1.0", effect, state)
    assert (kind, subject) == ("run.started", "run-1") and data["host"] == "local"
    running = state.put(replace(started_run, stream=data["stream"], pid=data["pid"], host="local"))
    end_kind, end_subject, end_data = await run.follow(
        "1.1", Effect("run.follow", {"run": "run-1", "stream": data["stream"], "offset": 0}), running
    )
    assert (end_kind, end_subject, end_data["outcome"]) == ("run.ended", "run-1", "ok")
    assert json.loads(end_data["result"].strip().splitlines()[-1]) == {
        "SEARCH_KEY": "search-secret",
        "DEPLOY_KEY": None,
        "CEREBRAS_API_KEY": None,
        "CLAUDECODE": None,
        "CCU_RUN": "run-1",
    }


@pytest.mark.parametrize(
    ("failure", "why"),
    [
        pytest.param(FileNotFoundError("keychain"), "FileNotFoundError", id="missing-binary"),
        pytest.param(TimeoutError(), "TimeoutError", id="timeout"),
        pytest.param(
            UnicodeDecodeError("utf-8", b"\xffsecret-bytes", 0, 1, "invalid start byte"),
            "UnicodeDecodeError",
            id="invalid-utf8",
        ),
        pytest.param(
            (44, "stderr-secret-token\nsecond stderr line\n"),
            "exit 44",
            id="nonzero-exit",
        ),
        pytest.param((0, "   \n"), "empty output", id="empty-output"),
    ],
)
async def test_a_failed_secret_read_logs_once_and_retries_until_it_loads(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure: BaseException | tuple[int, str],
    why: str,
) -> None:
    calls, failing = 0, True

    async def secret(*_: str, **__: object) -> tuple[int, str]:
        nonlocal calls
        calls += 1
        if failing:
            if isinstance(failure, BaseException):
                raise failure
            return failure
        return 0, "super-secret-value\n"

    monkeypatch.setattr(changes, "spawned", secret)
    monkeypatch.setitem(PROFILES, "secrets", {"SEARCH_KEY": ["keychain", "read", "--token", "inline-arg-secret"]})
    monkeypatch.delenv("SEARCH_KEY", raising=False)

    assert await run.remember_secrets() == ["SEARCH_KEY"]
    assert "SEARCH_KEY" not in config.KEYS
    startup_err = capsys.readouterr().err.splitlines()
    assert len(startup_err) == 1
    assert "SEARCH_KEY" in startup_err[0] and "(keychain)" in startup_err[0] and startup_err[0].endswith(f": {why}")
    for leaked in (
        "read",
        "--token",
        "inline-arg-secret",
        "stderr-secret-token",
        "second stderr line",
        "secret-bytes",
        "super-secret-value",
    ):
        assert leaked not in startup_err[0]

    assert "SEARCH_KEY" not in await environment("run-1", "research")
    first_err = capsys.readouterr().err.splitlines()
    assert len(first_err) == 1 and "SEARCH_KEY" in first_err[0] and first_err[0].endswith(f": {why}")

    failing = False
    assert (await environment("run-2", "research"))["SEARCH_KEY"] == "super-secret-value"
    assert (await environment("run-3", "research"))["SEARCH_KEY"] == "super-secret-value"
    assert calls == 3 and "super-secret-value" not in capsys.readouterr().err


async def test_a_real_secret_command_recovers_without_leaking_its_value_or_blocking_the_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from cc_unichat import judge

    value_file, marker = tmp_path / "secret.txt", tmp_path / "seen"
    value_file.write_text("top-secret-exa-token")
    reader = tmp_path / "read-secret"
    reader.write_text(
        f"#!{sys.executable}\n"
        "import pathlib, sys\n"
        f"val = pathlib.Path({str(value_file)!r}).read_text()\n"
        f"marker = pathlib.Path({str(marker)!r})\n"
        "if not marker.exists():\n"
        "    marker.write_text('1')\n"
        "    print(val)\n"
        "    print('leaked-stderr-token\\nsecond line', file=sys.stderr)\n"
        "    sys.exit(44)\n"
        "marker.write_text(str(int(marker.read_text()) + 1))\n"
        "print(val)\n"
    )
    reader.chmod(0o755)
    monkeypatch.setitem(PROFILES, "secrets", {"SEARCH_KEY": [str(reader), "--token", "inline-cli-secret"]})
    monkeypatch.delenv("SEARCH_KEY", raising=False)

    assert "SEARCH_KEY" not in await environment("run-1", "owner")
    err_lines = capsys.readouterr().err.splitlines()
    assert len(err_lines) == 1
    assert "SEARCH_KEY" in err_lines[0] and f"({reader})" in err_lines[0] and err_lines[0].endswith(": exit 44")
    for leaked in ("--token", "inline-cli-secret", "leaked-stderr-token", "second line", "top-secret-exa-token"):
        assert leaked not in err_lines[0]

    assert (await environment("run-2", "owner"))["SEARCH_KEY"] == "top-secret-exa-token"
    assert (await environment("run-3", "owner"))["SEARCH_KEY"] == "top-secret-exa-token"
    assert marker.read_text() == "2" and capsys.readouterr().err == ""

    bad_utf8 = tmp_path / "bad-utf8"
    bad_utf8.write_text(
        f"#!{sys.executable}\nimport sys\nsys.stdout.buffer.write(b'\\xff\\xfe\\x80raw-binary-secret\\n')\n"
    )
    bad_utf8.chmod(0o755)
    monkeypatch.setattr(judge, "UNTITLED", set())
    monkeypatch.setitem(PROFILES, "secrets", {"CEREBRAS_API_KEY": [str(bad_utf8), "--token", "utf8-cli-secret"]})
    assert await config.secret("CEREBRAS_API_KEY") is None and "CEREBRAS_API_KEY" not in config.KEYS
    utf8_err = capsys.readouterr().err.splitlines()
    assert len(utf8_err) == 1
    assert (
        "CEREBRAS_API_KEY" in utf8_err[0]
        and f"({bad_utf8})" in utf8_err[0]
        and utf8_err[0].endswith(": UnicodeDecodeError")
    )
    for leaked in ("raw-binary-secret", "\\xff", "--token", "utf8-cli-secret"):
        assert leaked not in utf8_err[0]

    daemon = Daemon(Log(tmp_path / "log.db"), EXECUTORS)
    try:
        await daemon.execute("1.0", Effect("title", {"about": "ask-1", "text": "Fix parser"}))
        logged = daemon.log.page("1=1", 0, daemon.state.seq + 1, 50, ())
        assert [ev.kind for ev in logged] == ["title.off"]
        raw_log = json.dumps([ev.data for ev in logged])
        assert "raw-binary-secret" not in raw_log and "UnicodeDecodeError" not in raw_log
    finally:
        daemon.log.db.close()
    title_err = capsys.readouterr().err
    assert f"({bad_utf8}): UnicodeDecodeError" in title_err
    assert "no titles until [secrets] CEREBRAS_API_KEY gives a key" in title_err
    for leaked in ("raw-binary-secret", "\\xff", "--token", "utf8-cli-secret"):
        assert leaked not in title_err

    slow = [sys.executable, "-c", "import time; time.sleep(5)"]
    monkeypatch.setitem(PROFILES, "secrets", {"SLOW_KEY": slow})
    monkeypatch.setattr(config, "SECRET_TIMEOUT", 0.05)
    ticks = 0

    async def tick() -> None:
        nonlocal ticks
        for _ in range(3):
            await asyncio.sleep(0.01)
            ticks += 1

    got, _ = await asyncio.gather(config.secret("SLOW_KEY"), tick())
    assert got is None and ticks == 3 and "SLOW_KEY" not in config.KEYS
    timeout_err = capsys.readouterr().err.splitlines()
    assert len(timeout_err) == 1
    assert "SLOW_KEY" in timeout_err[0] and f"({sys.executable})" in timeout_err[0]
    assert timeout_err[0].endswith(": TimeoutError")
    assert "-c" not in timeout_err[0] and "time.sleep" not in timeout_err[0]


def test_roles_get_the_models_the_owner_set() -> None:
    picked = {role: (p["model"], p["effort"], p["host"]) for role, p in PROFILES["role"].items()}
    assert picked == {
        "owner": ("gpt-6.3-astra", "medium", "local"),
        "side": ("gpt-6.3-astra", "medium", "local"),
        "builder": ("opus", "high", "remote"),
        "rote": ("sonnet", "medium", "remote"),
        "operator": ("opus", "high", "local"),
        "find": ("sonnet", "medium", "local"),
        "research": ("opus", "medium", "local"),
        "review": ("opus", "high", "local"),
        "implement": ("gemini-4-neon", "high", "cursor"),
    }
    advisors = {role: p.get("advisor") for role, p in PROFILES["role"].items() if "advisor" in p}
    assert advisors == {}
    assert PROFILES["role"]["owner"]["instructions"] == "roles/codex.md"
    for role in COMMAND_ROLES:
        for lane_model in (None, "fable", "opus"):
            argv = command(role, None, PROFILES["role"][role]["host"] == "local", model=lane_model)[0]
            assert "--advisor" not in argv
    owner = command("owner", None, True)
    told = rules_of(owner)
    assert told.startswith(system("owner")) and "ccu task ASK BRIEF [--at ETA]" in told
    assert "ccu ask LANE WORDS [--parent ASK]" in told
    assert "ccu context put FILES... [--name TEXT] [--lane TEXT]" in told
    for role in ("builder", "rote"):
        text = run.told(role)
        assert "ccu change" in text and "ccu say" in text and "Nothing on the owner's Mac is reachable" not in text


@pytest.mark.parametrize("role", COMMAND_ROLES)
def test_every_role_reads_his_voice_rules_before_its_own_prompt(role: str) -> None:
    assert rules_of(command(role, None, True)).startswith(prefix())


def test_the_side_chat_is_told_the_block_format_of_its_say_since_its_first_call_posts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    state = State().put(Run(id="run-6", wait=None, role="side", about="ask-5"))
    body = json.loads(run.prompt(state, {"run": "run-6", "role": "side", "about": "ask-5", "events": []}))["role"]
    flat = " ".join(body.split())
    assert 'Each block is {"kind": ..., ...}: text {"text"}' in flat and "{target|words}" in flat


def test_a_side_chat_is_told_the_ask_its_say_answers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log, state = Log(tmp_path / "log.db"), State()
    state, _ = log.append(state, 0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, _ = log.append(state, 0.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    state, _ = log.append(state, 0.0, "owner.said", "C1/2.0", {"text": "and this", "channel": "C1"})
    state, outbox = log.append(state, 0.0, "judge.answered", "ask-3", {"question": "route", "lane": "lane-a"})
    [side] = [effect.data for _, effect in outbox if effect.kind == "run.start"]
    ask = json.loads(run.prompt(state, side))["ask"]
    assert (ask, state[ask].front, side["role"]) == ("ask-3", side["run"], "side")


def test_a_loaded_repos_rules_follow_every_roles_prompt(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"rules": "Land through the queue."}))
    monkeypatch.setitem(REPOS, "o/s", Repo("o/s", {}))
    for role in COMMAND_ROLES:
        argv, lead = command(role, None, role != "builder")
        prompt = rules_of((argv, lead))
        assert prompt.count("Land through") == 1
        if argv[0] == "codex" and PROFILES["role"][role].get("plugin"):
            assert "</usage>\n\nLand through the queue.\n\n" in prompt
        else:
            assert prompt.endswith("\n\nLand through the queue.")


def test_a_turn_resumes_only_while_the_cache_is_warm_and_always_gets_the_projection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    lane = Lane(id="lane-a", wait=until("run-9"), channel="C1")
    ended = Run(id="run-2", wait=None, role="owner", about="lane-a", outcome="ok", session="s-1", finished=100.0)
    state = State().put(lane, ended)
    assert warm(state, "lane-a", 100.0 + run.WARM - 1) == "s-1"
    assert warm(state, "lane-a", 100.0 + run.WARM + 1) is None
    gpt = state.put(replace(ended, model="gpt-6.3-astra"))
    assert warm(gpt, "lane-a", 100.0 + codex.WARM - 1) == "s-1"
    assert warm(gpt, "lane-a", 100.0 + codex.WARM + 1) is None
    assert warm(state.put(Run(**{**ended.__dict__, "outcome": "failed"})), "lane-a", 101.0) is None
    turn = json.loads(run.prompt(state, {"run": "run-2", "role": "owner", "about": "lane-a", "events": []}))
    assert turn["events"] == [] and turn["projection"]["subject"]["id"] == "lane-a"
    assert command("owner", "s-1", True)[0][-3:] == ["resume", "s-1", "-"]


def test_a_cold_turn_is_handed_the_events_it_wakes_for_not_their_numbers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log, state = Log(tmp_path / "log.db"), State()
    for kind, subject, data in (
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}),
        ("decide", "ask-1", {"doc": ASKED}),
        ("decision.answered", "dec-3", {"answer": "b"}),
        ("run.ended", "run-2", {"outcome": "ok"}),
    ):
        state, outbox = log.append(state, 0.0, kind, subject, data)
    [turn] = [effect.data for _, effect in outbox if effect.kind == "run.start"]
    [answered] = json.loads(run.prompt(state, turn))["events"]
    assert (answered["kind"], answered["subject"], answered["data"]) == ("decision.answered", "dec-3", {"answer": "b"})
    assert "returned" not in answered


def test_a_returned_post_carries_its_return_reasons_in_the_lanes_prompt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log, state = Log(tmp_path / "log.db"), State()
    sent = {"title": "All eight tool tests done", "blocks": [{"kind": "text", "text": "Done."}]}
    for kind, subject, data in (
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}),
        ("task", "ask-1", {"brief": "work"}),
        ("say", "ask-1", {"run": "run-2", "doc": sent}),
        ("judge.answered", "post-4", {"question": "post"}),
        ("post.published", "post-4", {"ref": "https://s/archives/C1/p1"}),
        ("run.ended", "run-2", {"outcome": "ok"}),
    ):
        state, _ = log.append(state, 0.0, kind, subject, data)
    said = {"blocks": [{"kind": "text", "text": "Fixed."}]}
    state, _ = log.append(state, 0.0, "say", "ask-1", {"doc": said})
    post = f"post-{state.seq}"
    state, _ = log.append(state, 0.0, "judge.answered", post, {"question": "post"})
    refusal = {"kind": "publish", "error": "SlackRefused('channel_not_found')", "refused": {"post": post}}
    state, outbox = log.append(state, 0.0, "effect.failed", "9.0", refusal)
    [again] = [effect.data for _, effect in outbox if effect.kind == "run.start"]
    [refused] = json.loads(run.prompt(state, again))["events"]
    assert (refused["kind"], refused["doc"]) == ("effect.failed", said)
    assert "SlackRefused('channel_not_found')" in refused["returned"][0]


def test_a_lost_post_without_refusal_carries_its_return_reason_and_doc_in_the_lanes_prompt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log, state = Log(tmp_path / "log.db"), State()
    for kind, subject, data in (
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-1", {"question": "route", "lane": "lane-a"}),
        ("task", "ask-1", {"brief": "work"}),
        ("run.ended", "run-2", {"outcome": "ok"}),
    ):
        state, _ = log.append(state, 0.0, kind, subject, data)
    said = {"blocks": [{"kind": "text", "text": "Progress update."}]}
    state, _ = log.append(state, 0.0, "say", "ask-1", {"doc": said})
    post = f"post-{state.seq}"
    for n in range(1, reduce.PUBLISH_TRIES + 1):
        state, _ = log.append(
            state, float(n), "effect.failed", f"9.{n}", {"kind": "publish", "error": "SlackError('500')"}
        )
        state, outbox = log.append(
            state, float(n) * 30.0, "deadline.fired", post, {"deadline": state[post].wait.deadline}
        )
    [again] = [effect.data for _, effect in outbox if effect.kind == "run.start"]
    [lost] = json.loads(run.prompt(state, again))["events"]
    assert (lost["kind"], lost["subject"], lost["doc"]) == ("deadline.fired", post, said)
    assert lost["returned"] == [f"it could not be delivered after {reduce.PUBLISH_TRIES} tries"]


def test_a_tell_sent_before_the_coordinator_starts_reaches_its_first_prompt_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log, state = Log(tmp_path / "log.db"), State()
    state, _ = log.append(state, 0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, outbox = log.append(state, 0.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    [lead] = [effect.data for _, effect in outbox if effect.kind == "run.start"]
    state, _ = log.append(state, 0.0, "owner.said", "C1/2.0", {"text": "use the consensus design", "channel": "C1"})
    state, _ = log.append(state, 0.0, "judge.answered", "ask-3", {"question": "route", "lane": "lane-a"})
    side = state["ask-3"].front
    state, _ = log.append(state, 0.0, "tell", side, {"run": side, "text": "he overruled the card"})
    assert state[lead["run"]].stream is None

    told = [e for e in json.loads(run.prompt(state, lead))["events"] if e["kind"] == "tell"]
    assert [e["data"]["text"] for e in told] == ["he overruled the card"]
    started = {"stream": "/s/2.jsonl", "pid": 7, "host": "local", "read": len(state[lead["run"]].inbox)}
    state, _ = log.append(state, 0.0, "run.started", lead["run"], started)
    coordinator = state[lead["run"]]
    assert coordinator.read == len(coordinator.inbox) and coordinator.inbox[coordinator.read :] == ()


def test_a_builders_final_result_is_on_its_end_event_its_run_and_its_lane_owners_projection() -> None:
    ended = run.ending(result(SPRITE), 0, 9)
    assert ended["result"] == "finished"
    story = routed()
    story("task", "ask-1", brief="build it\nwith detail")
    live = run.projection(story.state, "lane-a")
    assert live["tasks"] == [{"id": "task-3", "role": "builder", "title": "build it\nwith detail", "outcome": None}]
    assert live["runs"] == [{"id": "run-3", "role": "builder", "outcome": None, "dollars": 0.0}]
    assert all(s["id"] not in ("task-3", "run-3") for s in live["open"])
    story("run.ended", "run-3", **ended)
    assert story.state["run-3"].result == "finished"
    closed = run.projection(story.state, "lane-a")
    assert closed["tasks"] == [{"id": "task-3", "role": "builder", "title": "build it\nwith detail", "outcome": "ok"}]
    assert "brief" not in closed["tasks"][0] and closed["runs"] == []


async def test_owner_wake_respects_per_role_resume_setting(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    seen: list[list[str]] = []
    monkeypatch.setattr(run, "detach", lambda argv, *a, **kw: (seen.append(argv), 7)[1])
    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a")
    prior = Run(
        id="run-0", wait=None, role="owner", about="lane-a", outcome="ok", session="s-warm", finished=time.time()
    )
    state = story.state.put(prior)
    monkeypatch.setitem(run.SENT, "lane-a", ("run-0", run.projection(state, "lane-a")))
    effect = Effect("run.start", {"run": "run-2", "role": "owner", "about": "lane-a", "lane": "lane-a"})
    assert (await run.start("2.0", effect, state))[0] == "run.started"
    assert seen[0][-3:] == ["resume", "s-warm", "-"]
    monkeypatch.setitem(PROFILES["role"]["owner"], "resume", False)
    assert (await run.start("2.1", effect, state))[0] == "run.started"
    assert "resume" not in seen[1] and seen[1][-1] == "-"


async def test_a_side_run_forks_the_live_coordinators_codex_session_ephemerally(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    seen: list[tuple[list[str], bytes]] = []
    monkeypatch.setattr(run, "detach", lambda argv, stream, body, *a, **kw: (seen.append((argv, body)), 7)[1])
    live = tmp_path / "live.jsonl"
    live.write_text(json.dumps({"type": "thread.started", "thread_id": "t-live"}) + "\n")
    base = {
        "input_tokens": 352796,
        "cached_input_tokens": 340000,
        "cache_write_input_tokens": 0,
        "output_tokens": 1200,
    }
    rollout = tmp_path / "codex" / "sessions" / "2026" / "12" / "09" / "rollout-x-t-live.jsonl"
    rollout.parent.mkdir(parents=True)
    row = {"type": "event_msg", "payload": {"type": "token_count", "info": {"total_token_usage": base}}}
    rollout.write_text(json.dumps(row) + "\n")
    story = routed()
    story("run.started", "run-2", stream=str(live), pid=7)
    story("run.alive", "run-2", progress="Merging the gate")
    story("owner.said", "C1/2.0", text="and this", channel="C1")
    routing = story("judge.answered", "ask-5", question="route", lane="lane-a", channel="C1")
    side = next(e for e in routing if e.kind == "run.start")

    kind, _, started = await run.start("5.0", side, story.state)
    assert kind == "run.started"

    argv, body = seen[0]
    assert argv[-4:] == ["--ephemeral", "fork", "t-live", "-"]
    gate = next(item for item in codex_overrides(argv) if item.startswith("hooks.PreToolUse="))
    assert "cc_unichat.codex gate say show search tell" in gate
    assert rules_of((argv, b"")) == rules_of(command("owner", None, True))
    parsed = json.loads(body)
    assert "aside" not in parsed
    assert parsed["role"] == f"{run.told('side')}\n\n<usage>\n{cli.usage('say', 'show', 'search', 'tell')}\n</usage>"
    assert run.header(Path(started["stream"]))[0]["base"] == base


def test_a_late_start_of_a_remote_run_whose_lease_already_lapsed_stops_it_and_releases_its_host() -> None:
    story = routed()
    story("task", "ask-1", brief="build it")
    story.at = RUN_LEASE
    story("deadline.fired", "run-3", deadline=RUN_LEASE)
    assert story.state["run-3"].outcome == "lost"
    effects = story("run.started", "run-3", stream="/s/3.jsonl", pid=7, host="m-1", workspace="w-1")
    release = Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})
    assert effects == [Effect("run.stop", {"run": "run-3"}), release]
    assert story.state["release-run-3"].open
    assert not story.state["run-3"].open and story.state["run-3"].outcome == "lost"
    assert (story.state["run-3"].stream, story.state["run-3"].pid, story.state["run-3"].workspace) == (
        "/s/3.jsonl",
        7,
        None,
    )
    assert story("run.started", "run-3", stream="/s/3.jsonl", pid=7, host="m-1", workspace="w-1") == []

    # Box jobs also get immediate stop + release on a late start, never a 120s delay.
    story("task", "ask-1", brief="run spike", role="job", needs={"command": "echo hi"})
    jid = f"run-{story.state.seq}"
    story.at += RUN_LEASE
    story("deadline.fired", jid, deadline=story.at)
    job_effects = story("run.started", jid, stream="/s/job.jsonl", pid=8, host="m-2", workspace="w-2")
    assert job_effects == [
        Effect("run.stop", {"run": jid}),
        Effect("host.release", {"release": f"release-{jid}", "stream": "/s/job.jsonl"}),
    ]
    assert story.state[f"release-{jid}"].open


@pytest.mark.usefixtures("quiet_meta")
async def test_a_late_box_start_after_stop_releases_immediately_kills_attach_and_spares_another_owners_workspace(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    gate = asyncio.Event()
    started_box = asyncio.Event()
    late_info: dict[str, Any] = {}
    clock = [1000.0]
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_PAUSE", "30")
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')

    async def gated_start(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "builder":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "stubbed owner"}
        outcome = await EXECUTORS["run.start"](id, effect, state)
        late_info.update(outcome[2])
        started_box.set()
        await gate.wait()
        return outcome

    executors = {
        **EXECUTORS,
        "run.start": gated_start,
        "judge": judge,
        "react": react,
        "publish": publish,
        "rewrite": rewrite,
        "title": title,
    }
    server = Daemon(Log(run.HOME / "log.db"), executors, now=lambda: clock[0])
    server.submit("owner.said", "C1/1.0", {"text": "build it", "channel": "C1"})
    await settle(server)
    tid = f"task-{server.submit('task', 'ask-1', {'brief': 'build it', 'role': 'builder'}).seq}"
    rid = next(r.id for r in server.state.live(Run) if r.about == tid)
    await asyncio.wait_for(started_box.wait(), 5.0)
    for _ in range(50):
        if await run.ours(late_info["pid"], Path(late_info["stream"])):
            break
        await asyncio.sleep(0.01)
    assert await run.ours(late_info["pid"], Path(late_info["stream"]))

    server.submit("task.stopped", tid, {"why": "not needed"})
    await until_true(lambda: not server.state[rid].open)
    assert [e.data["outcome"] for e in kinds(server, "run.ended", rid)] == ["stopped"]
    assert not any(c.startswith("destroy ") for c in (fakes / "cc-remote").read_text().splitlines())

    gate.set()
    await settle(server)

    calls = (fakes / "cc-remote").read_text().splitlines()
    # Box release ran immediately at t=1000.0 without advancing the clock by RELEASE_LEASE (120s).
    assert calls.count("destroy w-1 --config c.yaml") == 1
    assert f"release-{rid}" not in server.state.subjects
    assert [e.data["outcome"] for e in kinds(server, "run.ended", rid)] == ["stopped"]
    assert server.state[rid].result == "stopped: not needed"
    assert not any(k.startswith(("effect.failed", "host.")) for k in server.state.defects)
    for _ in range(50):
        if not await run.ours(server.state[rid].pid, Path(server.state[rid].stream)):
            break
        await asyncio.sleep(0.01)
    assert not await run.ours(server.state[rid].pid, Path(server.state[rid].stream))

    # Immediate Box release never destroys a workspace currently owned by another live run.
    (fakes / "cc-remote").write_text("")
    other_stream = spool(
        tmp_path, {"type": "ccu.start", "host": "m-shared", "workspace": "w-shared", "step": "s-1"}, b""
    )
    live_owner = Run(
        id="run-owner",
        wait=Wait(deadline=2000.0),
        role="builder",
        about="task-other",
        lane="lane-a",
        host="m-shared",
        workspace="w-shared",
        stream=str(other_stream),
    )
    closed_late = Run(
        id="run-late-other",
        wait=None,
        role="builder",
        about=tid,
        lane="lane-a",
        outcome="stopped",
    )
    server.state = server.state.put(live_owner, closed_late)
    server.submit(
        "run.started",
        "run-late-other",
        {"host": "m-shared", "workspace": "w-shared", "stream": str(other_stream), "pid": None},
    )
    await settle(server)
    assert "release-run-late-other" not in server.state.subjects
    assert (fakes / "cc-remote").read_text().splitlines() == []
    assert kinds(server, "run.ended", "run-late-other") == []

    # Immediate Box release also spares a workspace retained by another open retrying task (no live run on it).
    (retrying_dir := tmp_path / "retrying").mkdir()
    retry_stream = spool(
        retrying_dir, {"type": "ccu.start", "host": "m-retry", "workspace": "w-retry", "step": "s-2"}, b""
    )
    retrying_task = Task(id="task-retrying", wait=OWNER, ask="ask-1", lane="lane-a", brief="retry", role="builder")
    retrying_lost = Run(
        id="run-retrying-1",
        wait=None,
        role="builder",
        about="task-retrying",
        lane="lane-a",
        host="m-retry",
        workspace="w-retry",
        stream=str(retry_stream),
        outcome="lost",
        finished=990.0,
    )
    closed_late_retry = Run(
        id="run-late-retrying", wait=None, role="builder", about=tid, lane="lane-a", outcome="stopped"
    )
    server.state = server.state.put(retrying_task, retrying_lost, closed_late_retry)
    server.submit(
        "run.started",
        "run-late-retrying",
        {"host": "m-retry", "workspace": "w-retry", "stream": str(retry_stream), "pid": None},
    )
    await settle(server)
    assert "release-run-late-retrying" not in server.state.subjects
    assert (fakes / "cc-remote").read_text().splitlines() == []
    assert kinds(server, "run.ended", "run-late-retrying") == []


async def test_kept_returns_a_lost_run_and_skips_a_late_started_workspace_on_retry(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')
    stream_x = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-3-0"}, b"")

    # Positive control: a genuinely kept lost run with a recorded workspace is returned.
    run_x = Run(
        id="run-3",
        wait=None,
        role="builder",
        about="task-3",
        lane="lane-a",
        host="m-1",
        workspace="w-1",
        outcome="lost",
        stream=str(stream_x),
        finished=600.0,
    )
    run_y = Run(
        id="run-4",
        wait=None,
        role="builder",
        about="task-3",
        lane="lane-a",
        outcome="unstarted",
        finished=605.0,
    )
    run_z = Run(id="run-5", wait=Wait(deadline=1200.0), role="builder", about="task-3", lane="lane-a")
    found = await run.kept(State().put(run_x, run_y, run_z), "task-3")
    assert found == {"host": "m-1", "workspace": "w-1", "step": "ccu-3-0", "session": None}

    # Full reducer + fake-provider interleaving: loss X -> late start X -> Y unstarted -> Z claims fresh w-2.
    wrap_cc_remote(
        fakes,
        """  "pool claim") echo '{"workspace": "w-2", "machine": "m-2", "allocation": "warm"}' ;;""",
    )
    story = routed()
    story("task", "ask-1", brief="build it", role="builder")
    story.at = RUN_LEASE
    story("deadline.fired", "run-3", deadline=RUN_LEASE)
    [run_y_id] = [r.id for r in story.state.live(Run) if r.about == "task-3"]
    late_effects = story("run.started", "run-3", host="m-1", workspace="w-1", stream=str(stream_x), pid=7)
    assert Effect("host.release", {"release": "release-run-3", "stream": str(stream_x)}) in late_effects
    assert story.state["run-3"].workspace is None and story.state["release-run-3"].open
    # Suppose release-run-3 has not finished yet (w-1 still listed by fake provider), Y ends unstarted, Z retries.
    story.at += 5.0
    retry_effects = story("run.ended", run_y_id, outcome="unstarted", result="unstarted: transient")
    start_z = next(e for e in retry_effects if e.kind == "run.start" and e.data["about"] == "task-3")
    assert await run.kept(story.state, "task-3") is None
    (fakes / "cc-remote").write_text("")
    kind, subject, data = await run.start("9.0", start_z, story.state)
    assert (kind, subject, data["host"], data["workspace"]) == ("run.started", start_z.data["run"], "m-2", "w-2")
    calls = (fakes / "cc-remote").read_text().splitlines()
    assert any(c.startswith("pool claim ") for c in calls)
    assert not any("ccu-3-0" in c for c in calls)
    assert not run.header(Path(data["stream"]))[0].get("kept")


def test_a_late_start_of_a_local_run_stops_its_process_without_a_release() -> None:
    story = routed()
    story("task", "ask-1", brief="look it up", role="operator")
    rid = next(r.id for r in story.state.live(Run) if r.role == "operator")
    story.at = RUN_LEASE
    story("deadline.fired", rid, deadline=RUN_LEASE)
    assert story("run.started", rid, stream="/s/op.jsonl", pid=9, host="local") == [Effect("run.stop", {"run": rid})]
    assert not story.state[rid].open and story.state[rid].pid == 9


async def test_a_task_stopped_while_its_run_launches_stops_the_launched_process_and_ends_once(tmp_path: Path) -> None:
    gate, stops = asyncio.Event(), []

    async def start(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "owner":
            await gate.wait()
        return "run.started", effect.data["run"], {"stream": str(tmp_path / f"{id}.jsonl"), "pid": 4, "host": "local"}

    async def stop(id: str, effect: Effect, state: State) -> Outcome:
        stops.append((effect.data["run"], state[effect.data["run"]].pid))
        return "run.ended", effect.data["run"], {"outcome": "lost", "result": "lost: killed"}

    async def follow(id: str, effect: Effect, state: State) -> None:
        return None

    fakes = {"run.start": start, "run.stop": stop, "run.follow": follow}
    server = Daemon(Log(tmp_path / "log.db"), {**EXECUTORS, "judge": judge, "title": title, **fakes})
    server.submit("owner.said", "C1/1.0", {"text": "build it", "channel": "C1"})
    await settle(server)
    tid = f"task-{server.submit('task', 'ask-1', {'brief': 'build it', 'role': 'builder'}).seq}"
    rid = next(r.id for r in server.state.live(Run) if r.about == tid)
    for _ in range(5):
        await asyncio.sleep(0)
    server.submit("task.stopped", tid, {"why": "not needed"})
    for _ in range(5):
        await asyncio.sleep(0)
    assert not server.state[rid].open and stops == [(rid, None)]
    gate.set()
    await settle(server)
    assert stops == [(rid, None), (rid, 4)]
    assert [e.data["outcome"] for e in kinds(server, "run.ended", rid)] == ["stopped"]
    assert server.state[rid].result == "stopped: not needed" and server.state[rid].stream is not None


def test_a_failed_host_release_is_retried_on_its_deadline_until_it_is_released() -> None:
    story = routed()
    story("task", "ask-1", brief="build it")
    story("run.started", "run-3", stream="/s/3.jsonl", pid=7, host="m-1")
    release = Effect("host.release", {"release": "release-run-3", "stream": "/s/3.jsonl"})
    assert release in story("run.ended", "run-3", outcome="ok")
    defects = dict(story.state.defects)
    story("effect.failed", "5.2", kind="host.release", error="RuntimeError('no route to host')")
    held = story.state["release-run-3"]
    assert held.open
    story.at = held.wait.deadline
    assert story("deadline.fired", "release-run-3", deadline=story.at) == [release]
    story("host.released", "release-run-3", host="m-1", workspace="w-1")
    assert "release-run-3" not in story.state.subjects
    assert story("host.released", "release-run-3", host="m-1", workspace="w-1") == []
    assert dict(story.state.defects) == defects


def test_only_a_release_that_keeps_failing_is_a_defect() -> None:
    story = routed()
    story("task", "ask-1", brief="build it")
    story("run.started", "run-3", stream="/s/3.jsonl", pid=7, host="m-1")
    story("run.ended", "run-3", outcome="ok")
    for n in range(reduce.RELEASE_TRIES):
        assert story.state.defects.get("host.unreleased", 0) == 0
        story("effect.failed", f"5.{n}", kind="host.release", error="RuntimeError('TLS handshake timeout')")
        story.at = story.state["release-run-3"].wait.deadline
        story("deadline.fired", "release-run-3", deadline=story.at)
    assert story.state.defects["host.unreleased"] == 1
    assert "effect.failed:host.release" not in story.state.defects
    assert story.state["release-run-3"].open


async def test_a_release_whose_destroy_fails_counts_only_once_the_workspace_is_gone(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-6-0"}, b"")
    effect = Effect("host.release", {"release": "release-run-6", "stream": str(path)})
    monkeypatch.setenv("FAKE_DESTROY", "1")
    released = ("host.released", "release-run-6", {"host": "m-1", "workspace": "w-1"})
    assert await run.release("9.0", effect, State()) == released
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')
    with pytest.raises(RuntimeError, match="no workspace is recorded"):
        await run.release("9.1", effect, State())


async def test_release_rejects_mismatched_or_missing_stream_header_preserves_unknown_target_and_skips_shared(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (wrong_dir := tmp_path / "wrong").mkdir()
    wrong = spool(wrong_dir, {"type": "ccu.start", "host": "m-1", "workspace": "w-other", "step": "ccu-6-0"}, b"")
    owner_run = Run(
        id="run-6", wait=None, role="builder", about="task-6", host="m-1", workspace="w-1", stream=str(wrong)
    )
    with pytest.raises(RuntimeError, match="release target mismatch"):
        await run.release(
            "9.0", Effect("host.release", {"release": "release-run-6", "stream": str(wrong)}), State().put(owner_run)
        )
    assert not (fakes / "cc-remote").exists()

    missing = tmp_path / "missing.jsonl"
    missing_run = replace(owner_run, stream=str(missing))
    with pytest.raises(RuntimeError, match="release target mismatch"):
        await run.release(
            "9.1",
            Effect("host.release", {"release": "release-run-6", "stream": str(missing)}),
            State().put(missing_run),
        )
    assert not (fakes / "cc-remote").exists()

    # Unknown target (run absent or workspace=None) with missing stream preserves prior LOCAL_HOST no-op behavior.
    unknown_eff = Effect("host.release", {"release": "release-run-6", "stream": str(missing)})
    unknown_out = ("host.released", "release-run-6", {"host": None, "workspace": None})
    assert await run.release("9.1a", unknown_eff, State()) == unknown_out
    assert await run.release("9.1b", unknown_eff, State().put(replace(missing_run, workspace=None))) == unknown_out
    assert not (fakes / "cc-remote").exists()

    (good_dir := tmp_path / "good").mkdir()
    good = spool(good_dir, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-6-0"}, b"")
    good_run = replace(owner_run, stream=str(good))
    # Shared with another open task that retains w-1 (no live run with workspace="w-1" yet) -> skips destroy.
    other_task = Task(id="task-9", wait=OWNER, ask="ask-1", lane="lane-a", brief="retry", role="builder")
    other_lost = Run(
        id="run-9",
        wait=None,
        role="builder",
        about="task-9",
        host="m-1",
        workspace="w-1",
        stream=str(good),
        outcome="lost",
        finished=5.0,
    )
    eff = Effect("host.release", {"release": "release-run-6", "stream": str(good)})
    assert await run.release("9.2", eff, State().put(good_run, other_task, other_lost)) == (
        "host.released",
        "release-run-6",
        {"host": "m-1", "workspace": "w-1"},
    )
    assert not (fakes / "cc-remote").exists()

    # Blank inventory row in cc-remote status must not crash or block release when destroy fails on gone workspace.
    monkeypatch.setenv("FAKE_DESTROY", "1")
    monkeypatch.setenv("FAKE_RECORDED", '[{}, {"name": "w-2"}]')
    assert await run.release("9.3", eff, State().put(good_run)) == (
        "host.released",
        "release-run-6",
        {"host": "m-1", "workspace": "w-1"},
    )

    # Release.workspace enforces target validation even when Run.workspace is None (failed start or late start),
    # rejects headers missing a BoxHost step, and rejects Release vs Run workspace disagreement.
    monkeypatch.delenv("FAKE_DESTROY", raising=False)
    monkeypatch.delenv("FAKE_RECORDED", raising=False)
    (fakes / "cc-remote").unlink(missing_ok=True)
    rel_only = Release(id="release-run-6", wait=Wait(deadline=120.0), stream=str(wrong), workspace="w-1")
    no_ws_run = replace(owner_run, workspace=None)
    with pytest.raises(RuntimeError, match="release target mismatch"):
        await run.release(
            "9.4",
            Effect("host.release", {"release": "release-run-6", "stream": str(wrong)}),
            State().put(rel_only, no_ws_run),
        )
    (nostep_dir := tmp_path / "nostep").mkdir()
    nostep = spool(nostep_dir, {"type": "ccu.start", "host": "m-1", "workspace": "w-1"}, b"")
    with pytest.raises(RuntimeError, match="release target mismatch"):
        await run.release(
            "9.5",
            Effect("host.release", {"release": "release-run-6", "stream": str(nostep)}),
            State().put(replace(rel_only, stream=str(nostep)), no_ws_run),
        )
    with pytest.raises(RuntimeError, match="release target mismatch"):
        await run.release(
            "9.6",
            eff,
            State().put(replace(rel_only, stream=str(good), workspace="w-1"), replace(good_run, workspace="w-2")),
        )
    assert not (fakes / "cc-remote").exists()


@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_start_failure_after_claim_hands_workspace_to_durable_release_across_restart_retry_and_confirm(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, role: str, task_extra: dict[str, Any]
) -> None:
    clock = [1000.0]
    wrap_cc_remote(
        fakes,
        """  "pool claim")
    if [ -f "$FAKE_LOG/claimed" ]; then echo "no warm workspace" >&2; exit 1; fi
    : > "$FAKE_LOG/claimed"
    echo '{"workspace": "w-1", "machine": "m-1", "allocation": "warm"}'
    ;;
  "keys push") echo "ssh unreachable" >&2; exit 1 ;;""",
    )
    monkeypatch.setenv("FAKE_DESTROY", "1")
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')

    async def judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {**EXECUTORS, "run.start": stub_start, "judge": judge, "react": noop, "publish": noop, "title": noop}
    db_path = run.HOME / "log.db"
    server = Daemon(Log(db_path), execs, now=lambda: clock[0])
    server.submit("owner.said", "C1/1.0", {"text": "run it", "channel": "C1"})
    await settle(server)
    tid = f"task-{server.submit('task', 'ask-1', {'brief': 'fail setup', 'role': role, **task_extra}).seq}"
    await settle(server)

    # First run claimed w-1, wrote header, failed keys push, handed w-1 to durable Release; retry refused claim.
    runs = sorted(
        (r for r in server.state.of(Run) if r.about == tid and r.role != "judge"), key=lambda r: run.seq(r.id)
    )
    assert len(runs) == 2 and all(r.outcome == "unstarted" for r in runs)
    r1, r2 = runs
    assert r1.stream and run.header(Path(r1.stream))[0]["workspace"] == "w-1" and r1.workspace is None
    assert r2.stream is None and r2.workspace is None
    rel_id = f"release-{r1.id}"
    assert server.state[rel_id].open and server.state[rel_id].workspace == "w-1"
    assert not any(e.kind == "run.start" for _, e in server.log.pending())
    assert "effect.failed:run.start" not in server.state.defects
    assert "effect.failed:host.release" not in server.state.defects
    calls = (fakes / "cc-remote").read_text().splitlines()
    assert calls.count("destroy w-1 --config c.yaml") == 1
    server.log.db.close()

    # Restart + replay (both persisted state load and rebuild=True) preserve durable Release ownership.
    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt[rel_id].open and rebuilt[rel_id].workspace == "w-1"
    second = Daemon(Log(db_path), execs, now=lambda: clock[0])
    second.started()
    second.resume()
    await settle(second)
    assert second.state[rel_id].open and second.state[rel_id].workspace == "w-1"

    # First deadline retry still fails while provider reports w-1 present -> Release stays open with workspace.
    clock[0] = second.state[rel_id].wait.deadline
    second.drain()
    await settle(second)
    assert second.state[rel_id].open and second.state[rel_id].tries == 1 and second.state[rel_id].workspace == "w-1"
    assert (fakes / "cc-remote").read_text().splitlines().count("destroy w-1 --config c.yaml") == 2

    # Next retry sees destroy error + provider confirms w-1 gone -> host.released drops Release cleanly.
    monkeypatch.setenv("FAKE_RECORDED", "[]")
    clock[0] = second.state[rel_id].wait.deadline
    second.drain()
    await settle(second)
    assert rel_id not in second.state.subjects
    assert (fakes / "cc-remote").read_text().splitlines().count("destroy w-1 --config c.yaml") == 3
    second.log.db.close()


@pytest.mark.parametrize("race", ["stop-closed", "stop-open", "timeout-closed"])
@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_start_failure_racing_with_stop_or_timeout_preserves_outcome_and_releases_workspace(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, race: str, role: str, task_extra: dict[str, Any]
) -> None:
    clock = [1000.0]
    wrap_cc_remote(fakes, '  "keys push") echo "ssh unreachable" >&2; exit 1 ;;')
    failed_start, gate = asyncio.Event(), asyncio.Event()
    stop_gate = asyncio.Event()

    async def judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    first_run: list[str] = []

    async def gated_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        if first_run:
            return "run.ended", effect.data["run"], {"outcome": "unstarted", "result": "skipped retry"}
        first_run.append(effect.data["run"])
        outcome = await EXECUTORS["run.start"](id, effect, state)
        failed_start.set()
        await gate.wait()
        return outcome

    async def gated_stop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if race == "stop-open":
            await stop_gate.wait()
        return await EXECUTORS["run.stop"](id, effect, state)

    execs = {
        **EXECUTORS,
        "run.start": gated_start,
        "run.stop": gated_stop,
        "judge": judge,
        "react": noop,
        "publish": noop,
        "title": noop,
    }
    server = Daemon(Log(run.HOME / "log.db"), execs, now=lambda: clock[0])
    server.submit("owner.said", "C1/1.0", {"text": "run it", "channel": "C1"})
    await settle(server)
    tid = f"task-{server.submit('task', 'ask-1', {'brief': 'race', 'role': role, **task_extra}).seq}"
    await asyncio.wait_for(failed_start.wait(), 5.0)
    [rid] = first_run

    if race == "stop-closed":
        server.submit("task.stopped", tid, {"why": "cancel"})
        await until_true(lambda: not server.state[rid].open)
        expected_outcome, expected_result = "stopped", "stopped: cancel"
    elif race == "stop-open":
        server.submit("task.stopped", tid, {"why": "cancel"})
        assert server.state[rid].open and not server.state[tid].open
        expected_outcome, expected_result = "stopped", "stopped: cancel"
    else:
        clock[0] = server.state[rid].wait.deadline
        server.drain()
        assert not server.state[rid].open
        expected_outcome, expected_result = "lost", "lost: run never started"

    gate.set()
    stop_gate.set()
    await settle(server)
    assert server.state[rid].outcome == expected_outcome and server.state[rid].result == expected_result
    assert server.state[rid].workspace is None
    assert f"release-{rid}" not in server.state.subjects
    assert (fakes / "cc-remote").read_text().splitlines().count("destroy w-1 --config c.yaml") == 1
    assert not any(k.startswith(("effect.failed", "host.unreleased")) for k in server.state.defects)
    server.log.db.close()


async def test_start_failure_rejects_unwritten_or_mismatched_header_and_preserves_prior_workspace_reuse(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # 1. Empty workspace or missing/mismatched header on disk hands off nothing (no ownerless/wrong-target Release).
    wrap_cc_remote(
        fakes,
        """  "pool claim") echo '{"workspace": "", "machine": "m-1"}' ;;
  "keys push") echo "ssh unreachable" >&2; exit 1 ;;""",
    )
    s_empty = routed()
    s_empty("task", "ask-1", brief="empty ws")
    eff = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    k, sub, data = await run.start("3.0", eff, s_empty.state)
    assert (k, sub, data["outcome"]) == ("run.ended", "run-3", "unstarted")
    assert "stream" not in data and "workspace" not in data

    # Tampered/mismatched header on disk when setup fails refuses the tampered stream path and hands off the fresh claim
    # headerless (stream="", workspace="w-1") so w-1 is destroyed and w-other is never touched.
    wrap_cc_remote(fakes, '  "keys push") echo "ssh unreachable" >&2; exit 1 ;;')
    stream_path = run.HOME / "runs" / "3.1.jsonl"
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    orig_output = run.output

    async def tamper_on_keys(*argv: str) -> bytes:
        if "keys" in argv:
            stream_path.write_text(
                json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-other", "step": "s"}) + "\n"
            )
            raise RuntimeError("keys failed")
        return await orig_output(*argv)

    monkeypatch.setattr(run, "output", tamper_on_keys)
    k2, sub2, data2 = await run.start("3.1", eff, s_empty.state)
    assert (k2, sub2, data2["outcome"], data2["stream"], data2["workspace"]) == (
        "run.ended",
        "run-3",
        "unstarted",
        "",
        "w-1",
    )
    monkeypatch.setattr(run, "output", orig_output)
    (fakes / "cc-remote").write_text("")
    rel_hl = Release(id="release-run-3", wait=Wait(deadline=120.0), stream="", workspace="w-1")
    hl_run = replace(s_empty.state["run-3"], wait=None, outcome="unstarted", stream="", workspace=None)
    assert await run.release(
        "3.2", Effect("host.release", {"release": "release-run-3", "stream": ""}), State().put(rel_hl, hl_run)
    ) == ("host.released", "release-run-3", {"host": None, "workspace": "w-1"})
    hl_calls = (fakes / "cc-remote").read_text().splitlines()
    assert hl_calls == ["destroy w-1 --config c.yaml"]
    # Headerless host.release refuses empty/unknown target or Run vs Release disagreement without calling cc-remote.
    (fakes / "cc-remote").write_text("")
    with pytest.raises(RuntimeError, match="release target mismatch"):
        await run.release("3.3", Effect("host.release", {"release": "release-run-3", "stream": ""}), State())
    with pytest.raises(RuntimeError, match="release target mismatch"):
        await run.release(
            "3.4",
            Effect("host.release", {"release": "release-run-3", "stream": ""}),
            State().put(rel_hl, replace(hl_run, workspace="w-other")),
        )
    assert (fakes / "cc-remote").read_text() == ""

    # 2. Prior-workspace reuse (replayed header with kept=True) stays lost and never hands off as newly claimed.
    s_keep = routed()
    s_keep("task", "ask-1", brief="reuse")
    prior_stream = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-3-0"}, b"")
    s_keep("run.started", "run-3", host="m-1", workspace="w-1", stream=str(prior_stream), pid=7)
    s_keep.at = 10.0
    s_keep("run.ended", "run-3", outcome="lost")
    [retry_run] = [r for r in s_keep.state.live(Run) if r.about == "task-3"]
    replay_stream = run.HOME / "runs" / "5.0.jsonl"
    replay_stream.write_text(
        json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-1", "kept": True, "step": "ccu-3-0"}) + "\n"
    )
    eff_retry = Effect("run.start", {"run": retry_run.id, "role": "builder", "about": "task-3", "lane": "lane-a"})
    kr, subr, datar = await run.start("5.0", eff_retry, s_keep.state)
    assert (kr, subr, datar["outcome"]) == ("run.ended", retry_run.id, "lost")
    assert "stream" not in datar and "workspace" not in datar

    # 3. Replayed newly-claimed header (crash after header write, before run.ended) fails setup without re-claiming
    # and still hands off (stream, workspace) for both worker and box job.
    (fakes / "cc-remote").write_text("")
    s_rep = routed()
    s_rep("task", "ask-1", brief="replay job", role="job", needs={"command": "echo hi"})
    [jrun] = [r for r in s_rep.state.live(Run) if r.about == "task-3"]
    job_stream = run.HOME / "runs" / "7.0.jsonl"
    job_head = {"type": "ccu.start", "driver": run.BOX, "host": "m-1", "workspace": "w-rep", "step": "ccu-7-0"}
    job_stream.write_text(json.dumps(job_head) + "\n")
    je = Effect("run.start", {"run": jrun.id, "role": "job", "about": "task-3", "lane": "lane-a"})
    kj, subj, dataj = await run.start("7.0", je, s_rep.state)
    assert (kj, subj, dataj["outcome"], dataj["stream"], dataj["workspace"]) == (
        "run.ended",
        jrun.id,
        "unstarted",
        str(job_stream),
        "w-rep",
    )
    assert not any(c.startswith("pool claim") for c in (fakes / "cc-remote").read_text().splitlines())


@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_enospc_on_header_write_hands_fresh_claim_to_durable_release_with_visible_destroy_failure_and_replay(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, role: str, task_extra: dict[str, Any]
) -> None:
    clock = [1000.0]
    wrap_cc_remote(
        fakes,
        """  "pool claim")
    if [ -f "$FAKE_LOG/claimed" ]; then echo "no warm workspace" >&2; exit 1; fi
    : > "$FAKE_LOG/claimed"
    echo '{"workspace": "w-1", "machine": "m-1", "allocation": "warm"}'
    ;;
  "status")
    if [ -n "${FAKE_STATUS_FAIL:-}" ]; then echo "status timeout" >&2; exit 1; fi
    echo "{\\"workspaces\\": ${FAKE_RECORDED:-[]}}"
    ;;""",
    )
    monkeypatch.setenv("FAKE_DESTROY", "1")
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')

    real_write_text = Path.write_text

    def enospc_runs(self: Path, data: str, *args: Any, **kwargs: Any) -> int:
        if self.parent == run.HOME / "runs" and self.suffix == ".jsonl":
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write_text(self, data, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", enospc_runs)

    async def judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {**EXECUTORS, "run.start": stub_start, "judge": judge, "react": noop, "publish": noop, "title": noop}
    db_path = run.HOME / "log.db"
    server = Daemon(Log(db_path), execs, now=lambda: clock[0])
    server.submit("owner.said", "C1/1.0", {"text": "run it", "channel": "C1"})
    await settle(server)
    tid = f"task-{server.submit('task', 'ask-1', {'brief': 'enospc', 'role': role, **task_extra}).seq}"
    await settle(server)

    runs = sorted(
        (r for r in server.state.of(Run) if r.about == tid and r.role != "judge"), key=lambda r: run.seq(r.id)
    )
    assert len(runs) == 2 and all(r.outcome == "unstarted" for r in runs)
    r1, r2 = runs
    assert r1.stream == "" and r1.workspace is None and r2.stream is None and r2.workspace is None
    rel_id = f"release-{r1.id}"
    assert server.state[rel_id].open and server.state[rel_id].stream == "" and server.state[rel_id].workspace == "w-1"
    # Destroy failure is visibly recorded with workspace identity in effect.failed and durable Release.
    failed = [e for e in server.log.events(list(range(1, server.state.seq + 1))) if e.kind == "effect.failed"]
    assert len(failed) == 1 and failed[0].data["kind"] == "host.release" and "w-1" in failed[0].data["error"]
    calls = (fakes / "cc-remote").read_text().splitlines()
    assert calls.count("destroy w-1 --config c.yaml") == 1
    assert not any("w-1" in c and c.startswith("pool claim") for c in calls)
    server.log.db.close()

    # Restart + replay (both persisted load and rebuild=True) preserve durable Release ownership.
    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt[rel_id].open and rebuilt[rel_id].stream == "" and rebuilt[rel_id].workspace == "w-1"
    second = Daemon(Log(db_path), execs, now=lambda: clock[0])
    second.started()
    second.resume()
    await settle(second)
    assert second.state[rel_id].open and second.state[rel_id].workspace == "w-1"

    # Retry when BOTH destroy AND status fail still keeps workspace identity visible and Release open.
    monkeypatch.setenv("FAKE_STATUS_FAIL", "1")
    for n in range(1, reduce.RELEASE_TRIES + 1):
        clock[0] = second.state[rel_id].wait.deadline
        second.drain()
        await settle(second)
        assert second.state[rel_id].open and second.state[rel_id].tries == n and second.state[rel_id].workspace == "w-1"
    assert second.state.defects["host.unreleased"] == 1
    assert all(
        "w-1" in e.data["error"]
        for e in second.log.events(list(range(1, second.state.seq + 1)))
        if e.kind == "effect.failed" and e.data["kind"] == "host.release"
    )

    # Once provider confirms w-1 gone, durable Release completes and drops cleanly without any reclaim.
    monkeypatch.delenv("FAKE_STATUS_FAIL")
    monkeypatch.setenv("FAKE_RECORDED", "[]")
    clock[0] = second.state[rel_id].wait.deadline
    second.drain()
    await settle(second)
    assert rel_id not in second.state.subjects
    all_calls = (fakes / "cc-remote").read_text().splitlines()
    assert not any("w-1" in c and c.startswith("pool claim") for c in all_calls)
    second.log.db.close()


@pytest.mark.parametrize("race", ["stop-closed", "stop-open", "timeout-closed"])
@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_enospc_on_header_write_handles_stop_and_timeout_races_for_both_roles(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, race: str, role: str, task_extra: dict[str, Any]
) -> None:
    clock = [1000.0]
    wrap_cc_remote(fakes, "")
    real_write_text = Path.write_text

    def enospc_runs(self: Path, data: str, *args: Any, **kwargs: Any) -> int:
        if self.parent == run.HOME / "runs" and self.suffix == ".jsonl":
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write_text(self, data, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", enospc_runs)
    failed_start, gate, stop_gate = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    first_run: list[str] = []

    async def gated_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        if first_run:
            return "run.ended", effect.data["run"], {"outcome": "unstarted", "result": "skipped retry"}
        first_run.append(effect.data["run"])
        outcome = await EXECUTORS["run.start"](id, effect, state)
        failed_start.set()
        await gate.wait()
        return outcome

    async def gated_stop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if race == "stop-open":
            await stop_gate.wait()
        return await EXECUTORS["run.stop"](id, effect, state)

    execs = {
        **EXECUTORS,
        "run.start": gated_start,
        "run.stop": gated_stop,
        "judge": judge,
        "react": noop,
        "publish": noop,
        "title": noop,
    }
    server = Daemon(Log(run.HOME / "log.db"), execs, now=lambda: clock[0])
    server.submit("owner.said", "C1/1.0", {"text": "run it", "channel": "C1"})
    await settle(server)
    tid = f"task-{server.submit('task', 'ask-1', {'brief': 'enospc race', 'role': role, **task_extra}).seq}"
    await asyncio.wait_for(failed_start.wait(), 5.0)
    [rid] = first_run

    if race == "stop-closed":
        server.submit("task.stopped", tid, {"why": "cancel"})
        await until_true(lambda: not server.state[rid].open)
        expected_outcome, expected_result = "stopped", "stopped: cancel"
    elif race == "stop-open":
        server.submit("task.stopped", tid, {"why": "cancel"})
        assert server.state[rid].open and not server.state[tid].open
        expected_outcome, expected_result = "stopped", "stopped: cancel"
    else:
        clock[0] = server.state[rid].wait.deadline
        server.drain()
        assert not server.state[rid].open
        expected_outcome, expected_result = "lost", "lost: run never started"

    gate.set()
    stop_gate.set()
    await settle(server)
    assert server.state[rid].outcome == expected_outcome and server.state[rid].result == expected_result
    assert server.state[rid].stream == "" and server.state[rid].workspace is None
    assert f"release-{rid}" not in server.state.subjects
    assert (fakes / "cc-remote").read_text().splitlines().count("destroy w-1 --config c.yaml") == 1
    assert not any(k.startswith(("effect.failed", "host.unreleased")) for k in server.state.defects)
    server.log.db.close()


async def test_enospc_on_reused_workspace_never_destroys_retained_workspace(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    wrap_cc_remote(fakes, "")
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')
    s = routed()
    s("task", "ask-1", brief="reuse enospc")
    prior_stream = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-3-0"}, b"")
    s("run.started", "run-3", host="m-1", workspace="w-1", stream=str(prior_stream), pid=7)
    s.at = 10.0
    s("run.ended", "run-3", outcome="lost")
    [retry_run] = [r for r in s.state.live(Run) if r.about == "task-3"]

    async def fake_step_state(host: str, step: str) -> tuple[str, str]:
        return "running", ""

    monkeypatch.setattr(run, "step_state", fake_step_state)
    real_write_text = Path.write_text

    def enospc_runs(self: Path, data: str, *args: Any, **kwargs: Any) -> int:
        if self.parent == run.HOME / "runs" and self.suffix == ".jsonl":
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write_text(self, data, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", enospc_runs)
    eff = Effect("run.start", {"run": retry_run.id, "role": "builder", "about": "task-3", "lane": "lane-a"})
    k, sub, data = await run.start("5.0", eff, s.state)
    assert (k, sub, data["outcome"]) == ("run.ended", retry_run.id, "lost")
    assert "stream" not in data and "workspace" not in data
    assert not any(c.startswith("destroy") for c in (fakes / "cc-remote").read_text().splitlines())


@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_crash_after_header_before_detach_spend_gate_preserves_ownership_without_bypassing_ceiling(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, role: str, task_extra: dict[str, Any]
) -> None:
    now = [time.time()]
    wrap_cc_remote(
        fakes,
        """  "pool claim")
    n=1
    [ -f "$FAKE_LOG/n" ] && n=$(( $(cat "$FAKE_LOG/n") + 1 ))
    echo "$n" > "$FAKE_LOG/n"
    echo "{\\"workspace\\": \\"w-$n\\", \\"machine\\": \\"m-$n\\", \\"allocation\\": \\"warm\\"}"
    ;;""",
    )
    monkeypatch.setenv("FAKE_DESTROY", "1")
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-1"}]')

    async def judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["question"] == "route":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a"}
        return "judge.answered", effect.data["about"], {"question": effect.data["question"]}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner", "dollars": 0.0}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {**EXECUTORS, "run.start": stub_start, "judge": judge, "react": noop, "publish": noop, "title": noop}
    db_path = run.HOME / "log.db"
    # Build log state with a pending run.start whose header was written on disk before crash (no .pid gate),
    # and rank-2 spend ceiling already reached before restart.
    events = Log(db_path)
    st, _ = events.append(
        State(),
        now[0],
        "budget.configured",
        spend.BUDGET,
        {"ceilings": {"0": 3.0, "1": 2.0, "2": 1.0}, "meta": 0.15, "zone": spend.DEFAULT["zone"]},
    )
    st, _ = events.append(st, now[0], "owner.said", "C1/1.0", {"text": "work", "channel": "C1"})
    st, _ = events.append(
        st, now[0], "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}
    )
    st, out = events.append(st, now[0], "task", "ask-2", {"brief": "crash pre-detach", "role": role, **task_extra})
    start_id, start_eff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid = start_eff.data["run"]
    # Spend $1.00 on owner run-3 so rank-2 ceiling is reached before restart; drop unrelated outbox effects.
    st, _ = events.append(st, now[0], "run.ended", "run-3", {"outcome": "ok", "dollars": 1.0})
    for eid, _ in events.pending():
        if eid != start_id:
            events.drop(eid)
    events.db.close()

    # Simulate crash after writing fresh BOX_HOST header and before detach (.pid absent).
    stream_path = run.HOME / "runs" / f"{start_id}.jsonl"
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    head = {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-" + start_id.replace(".", "-")}
    if role == "job":
        head["driver"] = run.BOX
    stream_path.write_text(json.dumps(head) + "\n")
    assert not stream_path.with_suffix(".pid").exists()

    # Restart daemon: spend gate MUST hold the run without bypassing ceiling AND hand w-1 to durable Release.
    restarted = Daemon(Log(db_path), execs, now=lambda: now[0])
    restarted.started()
    restarted.resume()
    await settle(restarted)

    assert restarted.state[rid].open and restarted.state[rid].held == dict(start_eff.data)
    assert restarted.state[rid].wait == until(spend.BUDGET)
    assert restarted.state[rid].stream is None and restarted.state[rid].workspace is None
    rels = list(restarted.state.of(Release))
    assert len(rels) == 1 and rels[0].open and rels[0].workspace == "w-1" and rels[0].stream == str(stream_path)
    rel_id = rels[0].id
    calls = (fakes / "cc-remote").read_text().splitlines()
    assert calls.count("destroy w-1 --config c.yaml") == 1
    assert not any(c.startswith(("pool claim", "keys push", "step")) for c in calls)
    failed = [e for e in restarted.log.events(list(range(1, restarted.state.seq + 1))) if e.kind == "effect.failed"]
    assert len(failed) == 1 and failed[0].data["kind"] == "host.release" and "w-1" in failed[0].data["error"]
    restarted.log.db.close()

    # Replay rebuild=True preserves both held run and durable Release.
    rebuilt = Log(db_path).replay(rebuild=True)
    assert rebuilt[rid].held == dict(start_eff.data) and rebuilt[rel_id].open and rebuilt[rel_id].workspace == "w-1"

    # Raising ceiling while w-1 Release is still open unholds r1 onto a fresh workspace w-2 without Release collision,
    # and confirming w-1 gone drops rel_id cleanly.
    monkeypatch.setenv("FAKE_RECORDED", "[]")
    third = Daemon(Log(db_path), execs, now=lambda: now[0])
    third.started()
    third.resume()
    third.submit(
        "budget.configured",
        spend.BUDGET,
        {"ceilings": {"0": 3.0, "1": 2.0, "2": 10.0}, "meta": 0.15, "zone": spend.DEFAULT["zone"]},
    )
    now[0] = third.state[rel_id].wait.deadline
    third.drain()
    await settle(third)
    assert rel_id not in third.state.subjects
    assert third.state[rid].held is None
    third.log.db.close()

    # Reused workspace (kept=True) crash after header before detach with spend gate holds run WITHOUT releasing w-1.
    if role == "builder":
        sr = Story()
        sr.at = now[0]
        sr(
            "budget.configured",
            spend.BUDGET,
            ceilings={"0": 3.0, "1": 2.0, "2": 1.0},
            meta=0.15,
            zone=spend.DEFAULT["zone"],
        )
        sr("owner.said", "C1/1.0", text="ship", channel="C1")
        sr("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
        sr("task", "ask-2", brief="reused spend gate")
        prior = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-kept", "step": "ccu-4-0"}, b"")
        sr("run.started", "run-4", host="m-1", workspace="w-kept", stream=str(prior), pid=7)
        sr.at += 10.0
        sr("run.ended", "run-4", outcome="lost")
        [r_retry] = [r for r in sr.state.live(Run) if r.about == "task-4"]
        sr("run.ended", "run-3", outcome="ok", dollars=1.0)
        kept_stream = run.HOME / "runs" / "99.0.jsonl"
        kept_stream.write_text(
            json.dumps({"type": "ccu.start", "host": "m-1", "workspace": "w-kept", "kept": True, "step": "ccu-4-0"})
            + "\n"
        )
        eff_kept = Effect("run.start", {"run": r_retry.id, "role": "builder", "about": "task-4", "lane": "lane-a"})
        kh, sh_id, dh = await run.start("99.0", eff_kept, sr.state)
        assert (kh, sh_id, dh) == ("run.held", r_retry.id, dict(eff_kept.data))
        assert "stream" not in dh and "workspace" not in dh


async def test_release_execution_guards_stale_retries_overlapping_claims_new_lifetimes_and_headerless_replay(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    wrap_cc_remote(fakes, "")
    stream = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-3-0"}, b"")
    (new_dir := tmp_path / "new").mkdir()
    stream_new = spool(new_dir, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "ccu-9-0"}, b"")

    async def judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    execs = {
        **EXECUTORS,
        "judge": judge,
        "react": noop,
        "publish": noop,
        "title": noop,
        "run.start": noop,
        "run.follow": noop,
    }

    # 1. Stale pending retry left in outbox after earlier success (streamed, headerless, reverse order, and while new
    # run holds w-1) never destroys twice, never raises target mismatch, and never logs a stale second host.released.
    for mode in ("streamed-retry-left", "headerless-retry-left", "reverse-initial-left", "held-by-new-run"):
        (fakes / "cc-remote").write_text("")
        db = tmp_path / f"{mode}.db"
        lg = Log(db)
        st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        st, _ = lg.append(
            st, 1001.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}
        )
        st, _ = lg.append(st, 1002.0, "task", "ask-1", {"brief": mode})
        r1 = next(r.id for r in st.live(Run) if r.role == "builder")
        if mode == "headerless-retry-left":
            st, out1 = lg.append(
                st, 1003.0, "run.ended", r1, {"outcome": "unstarted", "stream": "", "workspace": "w-1"}
            )
        else:
            st, _ = lg.append(
                st, 1003.0, "run.started", r1, {"host": "m-1", "workspace": "w-1", "stream": str(stream), "pid": 7}
            )
            st, out1 = lg.append(st, 1004.0, "run.ended", r1, {"outcome": "ok"})
        s1_id = next(i for i, e in out1 if e.kind == "host.release")
        dl = st[f"release-{r1}"].wait.deadline
        st, out2 = lg.append(st, dl, "deadline.fired", f"release-{r1}", {"deadline": dl})
        s2_id = next(i for i, e in out2 if e.kind == "host.release")
        winner = s2_id if mode == "reverse-initial-left" else s1_id
        st, _ = lg.append(
            st, dl + 1.0, "host.released", f"release-{r1}", {"host": "m-1", "workspace": "w-1"}, done=winner
        )
        r_new = None
        if mode == "held-by-new-run":
            st, _ = lg.append(st, dl + 2.0, "task", "ask-1", {"brief": "new life"})
            r_new = next(r.id for r in st.live(Run) if r.role == "builder" and r.id != r1)
            st, _ = lg.append(
                st,
                dl + 3.0,
                "run.started",
                r_new,
                {"host": "m-1", "workspace": "w-1", "stream": str(stream_new), "pid": 9},
            )
        for oid, oe in lg.pending():
            if oe.kind != "host.release":
                lg.drop(oid)
        lg.db.close()

        restarted = Daemon(Log(db), execs, now=lambda: dl + 5.0)
        try:
            restarted.resume()
            await settle(restarted)
            assert (fakes / "cc-remote").read_text().splitlines() == []
            assert len([e for e in restarted.log.events() if e.kind == "host.released"]) == 1
            assert not [e for e in restarted.log.events() if e.kind == "effect.failed"]
            assert restarted.log.pending() == []
            if r_new is not None:
                restarted.submit("run.ended", r_new, {"outcome": "ok"})
                await settle(restarted)
                assert (fakes / "cc-remote").read_text().splitlines() == ["destroy w-1 --config c.yaml"]
                assert len([e for e in restarted.log.events() if e.kind == "host.released"]) == 2
        finally:
            if restarted.timer:
                restarted.timer.cancel()
            restarted.log.db.close()

    # 2. Overlapping release-{run} and release-{run}.{seq} in either order destroy once (live events + upgraded pair),
    # and legitimate new lifetime after unhold destroys recycled w-1 once.
    for order in ("held-then-ended", "ended-then-held", "pair-run-first", "pair-seq-first"):
        (fakes / "cc-remote").write_text("")
        db = tmp_path / f"{order}.db"
        d = Daemon(Log(db), execs, now=lambda: 1000.0)
        try:
            d.submit(
                "budget.configured",
                spend.BUDGET,
                {"ceilings": {"0": 3.0, "1": 2.0, "2": 1.0}, "meta": 0.15, "zone": spend.DEFAULT["zone"]},
            )
            d.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
            await settle(d)
            d.submit("task", "ask-2", {"brief": order})
            await settle(d)
            r1 = next(r.id for r in d.state.live(Run) if r.role == "builder")
            t1 = d.state[r1].about
            d.submit("run.ended", "run-3", {"outcome": "ok", "dollars": 1.0})
            base = {"run": r1, "role": "builder", "about": t1, "lane": "lane-a"}
            if order == "held-then-ended":
                d.submit("run.held", r1, {**base, "stream": str(stream), "workspace": "w-1"})
                await settle(d)
                d.submit("run.ended", r1, {"outcome": "unstarted", "stream": "", "workspace": "w-1"})
                await settle(d)
            elif order == "ended-then-held":
                d.submit("run.ended", r1, {"outcome": "unstarted", "stream": str(stream), "workspace": "w-1"})
                await settle(d)
                d.submit("run.held", r1, {**base, "stream": str(stream), "workspace": "w-1"})
                await settle(d)
            else:
                rel_a = Release(
                    id=f"release-{r1}", wait=Wait(deadline=1120.0), stream=str(stream), workspace="w-1", seq=0
                )
                rel_b = Release(
                    id=f"release-{r1}.10", wait=Wait(deadline=1120.0), stream=str(stream), workspace="w-1", seq=0
                )
                d.state = d.state.put(rel_a, rel_b)
                pair = [("9.0", rel_a.id), ("9.1", rel_b.id)]
                if order == "pair-seq-first":
                    pair.reverse()
                for eid, rid_target in pair:
                    d.spawn(eid, Effect("host.release", {"release": rid_target, "stream": str(stream)}))
                await settle(d)
            assert (fakes / "cc-remote").read_text().splitlines() == ["destroy w-1 --config c.yaml"]
            assert len([e for e in d.log.events() if e.kind == "host.released"]) == 1
            assert not list(d.state.of(Release))
        finally:
            if d.timer:
                d.timer.cancel()
            d.log.db.close()

    # 3. Held w-1 released -> unheld -> recycled w-1 runs & completes -> destroys new w-1 once + replay matches rebuild.
    (fakes / "cc-remote").write_text("")
    db_life = tmp_path / "new-lifetime.db"
    dl_server = Daemon(Log(db_life), execs, now=lambda: 1000.0)
    try:
        dl_server.submit(
            "budget.configured",
            spend.BUDGET,
            {"ceilings": {"0": 3.0, "1": 2.0, "2": 1.0}, "meta": 0.15, "zone": spend.DEFAULT["zone"]},
        )
        dl_server.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        await settle(dl_server)
        dl_server.submit("task", "ask-2", {"brief": "recycled w-1"})
        await settle(dl_server)
        r1 = next(r.id for r in dl_server.state.live(Run) if r.role == "builder")
        t1 = dl_server.state[r1].about
        dl_server.submit("run.ended", "run-3", {"outcome": "ok", "dollars": 1.0})
        base = {"run": r1, "role": "builder", "about": t1, "lane": "lane-a"}
        dl_server.submit("run.held", r1, {**base, "stream": str(stream), "workspace": "w-1"})
        await settle(dl_server)
        assert (fakes / "cc-remote").read_text().splitlines() == ["destroy w-1 --config c.yaml"]
        dl_server.submit(
            "budget.configured",
            spend.BUDGET,
            {"ceilings": {"0": 3.0, "1": 2.0, "2": 10.0}, "meta": 0.15, "zone": spend.DEFAULT["zone"]},
        )
        await settle(dl_server)
        dl_server.submit("run.started", r1, {"host": "m-1", "workspace": "w-1", "stream": str(stream_new), "pid": 8})
        dl_server.submit("run.ended", r1, {"outcome": "ok"})
        await settle(dl_server)
        assert (fakes / "cc-remote").read_text().splitlines() == [
            "destroy w-1 --config c.yaml",
            "destroy w-1 --config c.yaml",
        ]
        assert not list(dl_server.state.of(Release))
        assert dl_server.log.replay(rebuild=True) == dl_server.state
    finally:
        if dl_server.timer:
            dl_server.timer.cancel()
        dl_server.log.db.close()


@pytest.mark.usefixtures("quiet_meta")
@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_interrupted_pool_claim_with_and_without_allocation_reconciles_across_restart_retry_and_failed_teardown(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, role: str, task_extra: dict[str, Any]
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))

    async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {
        **EXECUTORS,
        "run.start": stub_start,
        "judge": stub_judge,
        "react": noop,
        "publish": noop,
        "title": noop,
        "operator.tell": noop,
    }

    for allocated in (True, False):
        sub = tmp_path / f"alloc-{allocated}"
        sub.mkdir()
        home = sub / "state"
        home.mkdir()
        (home / "config.toml").write_text((run.HOME / "config.toml").read_text())
        monkeypatch.setattr(run, "HOME", home)
        (fakes / "cc-remote").write_text("")
        clock = [1000.0]

        wrap_cc_remote(
            fakes,
            """  "pool claim")
    ws="$3"
    echo "{\\"workspace\\": \\"$ws\\", \\"machine\\": \\"m-1\\", \\"allocation\\": \\"warm\\"}"
    ;;
  destroy*)
    if [ -n "${FAKE_DESTROY_FAIL:-}" ] && [ "$2" = "$FAKE_DESTROY_FAIL" ]; then
      echo "provider 503" >&2
      exit 1
    fi
    ;;""",
        )

        db_path = home / "log.db"
        lg = Log(db_path)
        st, _ = lg.append(State(), clock[0], "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        st, _ = lg.append(
            st, clock[0], "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}
        )
        st, out = lg.append(
            st, clock[0], "task", "ask-1", {"brief": f"interrupted {allocated}", "role": role, **task_extra}
        )
        start_id, start_eff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
        r1_id, t_id = start_eff.data["run"], start_eff.data["about"]
        step1 = "ccu-" + start_id.replace(".", "-")
        for eid, _ in lg.pending():
            if eid != start_id:
                lg.drop(eid)
        lg.db.close()

        # Simulate restart killing in-flight pool claim after writing durable .claim (no .jsonl header).
        (home / "runs").mkdir(parents=True, exist_ok=True)
        rec = {"workspace": step1, "run": r1_id, "at": clock[0], "deadline": clock[0] + 480.0, "proven": True}
        (home / "runs" / f"{start_id}.claim").write_text(json.dumps(rec) + "\n")
        monkeypatch.setenv("FAKE_RECORDED", json.dumps([{"name": step1, "machine": "m-1"}]) if allocated else "[]")
        if allocated:
            monkeypatch.setenv("FAKE_DESTROY_FAIL", step1)
        else:
            monkeypatch.delenv("FAKE_DESTROY_FAIL", raising=False)
        monkeypatch.delenv("FAKE_STATUS_FAIL", raising=False)

        clock[0] = 1050.0
        restarted = Daemon(Log(db_path), execs, now=lambda: clock[0])
        try:
            restarted.started()
            restarted.resume()
            await settle(restarted)

            calls = (fakes / "cc-remote").read_text().splitlines()
            # Never replays pool claim with the interrupted step name!
            assert f"pool claim {step1} --config c.yaml" not in calls
            runs = sorted(
                (r for r in restarted.state.of(Run) if r.about == t_id and r.role != "judge"),
                key=lambda r: run.seq(r.id),
            )
            assert len(runs) == 2 and runs[0].id == r1_id and runs[0].outcome == "unstarted"
            assert runs[1].outcome == "ok" and runs[1].workspace != step1
            assert not (home / "runs" / f"{start_id}.claim").exists()
            rel_id = f"release-{r1_id}"

            if not allocated:
                assert rel_id not in restarted.state.subjects
                assert not any(c.startswith(f"destroy {step1}") for c in calls)
                assert restarted.log.replay(rebuild=True) == restarted.state
            else:
                assert restarted.state[rel_id].open and restarted.state[rel_id].workspace == step1
                assert restarted.state[rel_id].stream == ""
                assert calls.count(f"destroy {step1} --config c.yaml") == 1
                assert restarted.log.replay(rebuild=True)[rel_id].workspace == step1

                # Failed teardown across retries (with status failing) retains Release and tallies host.unreleased.
                monkeypatch.setenv("FAKE_STATUS_FAIL", "1")
                for n in range(1, reduce.RELEASE_TRIES + 1):
                    clock[0] = restarted.state[rel_id].wait.deadline
                    restarted.drain()
                    await settle(restarted)
                    assert restarted.state[rel_id].open and restarted.state[rel_id].tries == n
                assert restarted.state.defects["host.unreleased"] == 1

                # Once provider confirms step1 gone, durable Release completes cleanly without reclaiming step1.
                monkeypatch.delenv("FAKE_STATUS_FAIL", raising=False)
                monkeypatch.setenv("FAKE_RECORDED", "[]")
                clock[0] = restarted.state[rel_id].wait.deadline
                restarted.drain()
                await settle(restarted)
                assert rel_id not in restarted.state.subjects
                all_calls = (fakes / "cc-remote").read_text().splitlines()
                assert f"pool claim {step1} --config c.yaml" not in all_calls
                assert restarted.log.replay(rebuild=True) == restarted.state
        finally:
            if restarted.timer:
                restarted.timer.cancel()
            restarted.log.db.close()


@pytest.mark.usefixtures("quiet_meta")
async def test_hung_pool_claim_is_bounded_below_run_lease_including_across_restart_and_kills_process_group(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(run, "CLAIM_TIMEOUT", 0.25)
    child_pid_file = fakes / "grandchild.pid"
    state_ws = fakes / "provider_ws"
    wrap_cc_remote(
        fakes,
        f"""  "pool claim")
    ws="$3"
    echo "$ws" > "{state_ws}"
    sleep 30 &
    echo $! > "{child_pid_file}"
    wait
    ;;
  status*)
    if [ -f "{state_ws}" ]; then
      ws=$(cat "{state_ws}")
      echo '{{"workspaces": [{{"name": "'"$ws"'", "machine": "m-1"}}]}}'
    else
      echo '{{"workspaces": []}}'
    fi
    ;;
  destroy*)
    rm -f "{state_ws}"
    ;;""",
    )

    async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {**EXECUTORS, "run.start": stub_start, "judge": stub_judge, "react": noop, "publish": noop, "title": noop}
    clock = [1000.0]
    server = Daemon(Log(run.HOME / "log.db"), execs, now=lambda: clock[0])
    try:
        server.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        await settle(server)
        t0 = time.monotonic()
        tid = f"task-{server.submit('task', 'ask-1', {'brief': 'hung claim', 'role': 'builder'}).seq}"
        await settle(server)
        elapsed = time.monotonic() - t0
        assert elapsed < 5.0

        runs = sorted(
            (r for r in server.state.of(Run) if r.about == tid and r.role != "judge"), key=lambda r: run.seq(r.id)
        )
        assert len(runs) == 2 and all(r.outcome == "unstarted" for r in runs)
        assert all("TimeoutError" in (r.result or "") for r in runs)
        assert child_pid_file.is_file()
        gpid = int(child_pid_file.read_text().strip())
        await until_true(lambda: not run.living(gpid))
        # Both timed-out attempts allocated their step workspaces and released them cleanly.
        calls = (fakes / "cc-remote").read_text().splitlines()
        destroys = [c for c in calls if c.startswith("destroy ccu-")]
        assert len(destroys) == 2 and not list(server.state.of(Release))
    finally:
        if server.timer:
            server.timer.cancel()
        server.log.db.close()

    # Part B: Across restart, daemon.started preserves original launch lease and expired budget refuses fresh claim.
    monkeypatch.setattr(run, "CLAIM_TIMEOUT", 480.0)
    wrap_cc_remote(fakes, "")
    monkeypatch.setenv("FAKE_REFUSE", "1")
    monkeypatch.setenv("FAKE_RECORDED", "[]")
    db2 = tmp_path / "restart-bound.db"
    home2 = tmp_path / "home2"
    home2.mkdir()
    (home2 / "config.toml").write_text((run.HOME / "config.toml").read_text())
    monkeypatch.setattr(run, "HOME", home2)
    (fakes / "cc-remote").write_text("")
    lg2 = Log(db2)
    st, _ = lg2.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    st, _ = lg2.append(st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, out = lg2.append(st, 1000.0, "task", "ask-1", {"brief": "restart budget", "role": "builder"})
    start_id, start_eff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid = start_eff.data["run"]
    for eid, _ in lg2.pending():
        if eid != start_id:
            lg2.drop(eid)
    lg2.db.close()

    now2 = [1500.0]  # 500s elapsed (> CLAIM_TIMEOUT=480s, < RUN_LEASE=600s)
    d2 = Daemon(Log(db2), execs, now=lambda: now2[0])
    try:
        d2.started()
        assert d2.state[rid].wait == Wait(deadline=1600.0)
        d2.resume()
        await settle(d2)
        assert d2.state[rid].outcome == "unstarted" and "TimeoutError" in (d2.state[rid].result or "")
        # First run never spawned pool claim because its budget from t=1000 was already exhausted at t=1500.
        assert (
            f"pool claim ccu-{start_id.replace('.', '-')} --config c.yaml"
            not in (fakes / "cc-remote").read_text().splitlines()
        )
    finally:
        if d2.timer:
            d2.timer.cancel()
        d2.log.db.close()


@pytest.mark.usefixtures("quiet_meta")
async def test_surviving_claim_is_fenced_and_killed_before_replay_late_allocation_or_destroy(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    late_marker = fakes / "late_allocated"
    step_name = "ccu-3-0"
    surviving_script = tmp_path / "surviving-claim.sh"
    surviving_script.write_text(
        f"""#!/bin/sh
# {step_name}
sleep 0.4
echo "late" > "{late_marker}"
"""
    )
    surviving_script.chmod(0o755)

    wrap_cc_remote(
        fakes,
        """  "pool claim")
    ws="$3"
    echo "{\\"workspace\\": \\"$ws\\", \\"machine\\": \\"m-1\\", \\"allocation\\": \\"warm\\"}"
    ;;""",
    )

    async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {**EXECUTORS, "run.start": stub_start, "judge": stub_judge, "react": noop, "publish": noop, "title": noop}
    db_path = run.HOME / "log.db"
    lg = Log(db_path)
    st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    st, _ = lg.append(st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, out = lg.append(st, 1000.0, "task", "ask-1", {"brief": "surviving claim", "role": "builder"})
    start_id, start_eff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid = start_eff.data["run"]
    step1 = "ccu-" + start_id.replace(".", "-")
    for eid, _ in lg.pending():
        if eid != start_id:
            lg.drop(eid)
    lg.db.close()

    # Spawn a real surviving process group whose command line contains step1 and would allocate late if not killed.
    surviving_script.write_text(
        f"""#!/bin/sh
sleep 0.5
echo "late" > "{late_marker}"
"""
    )
    (run.HOME / "runs").mkdir(parents=True, exist_ok=True)
    rec = {"workspace": step1, "run": rid, "at": 1000.0, "deadline": 1480.0, "proven": True}
    (run.HOME / "runs" / f"{start_id}.claim").write_text(json.dumps(rec) + "\n")
    proc = subprocess.Popen([str(surviving_script), step1], start_new_session=True)
    (run.HOME / "runs" / f"{start_id}.cpid").write_text(f"{proc.pid}\n")
    monkeypatch.setenv("FAKE_RECORDED", json.dumps([{"name": step1, "machine": "m-1"}]))

    d = Daemon(Log(db_path), execs, now=lambda: 1010.0)
    try:
        d.started()
        d.resume()
        await settle(d)
        assert not run.living(proc.pid)
        await asyncio.sleep(0.55)
        assert not late_marker.exists()
        calls = (fakes / "cc-remote").read_text().splitlines()
        assert f"pool claim {step1} --config c.yaml" not in calls
        assert calls.count(f"destroy {step1} --config c.yaml") == 1
        assert not list(d.state.of(Release))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        if d.timer:
            d.timer.cancel()
        d.log.db.close()

    # Part B: Pre-PID atomic fence prevents a tardy CLAIM_SH wrapper from exec'ing cc-remote.
    fence_pid = tmp_path / "fenced.cpid"
    assert await run.kill_claim(fence_pid, "ccu-99-0") is True
    assert fence_pid.read_text().strip() == "0"
    tardy_marker = tmp_path / "tardy_ran"
    res = subprocess.run(
        ["sh", "-c", run.CLAIM_SH, str(fence_pid), "sh", "-c", f'echo ran > "{tardy_marker}"'],
        capture_output=True,
    )
    assert res.returncode == 97 and not tardy_marker.exists()

    # Part C: Concurrent duplicate in-process run.start calls for the same outbox id execute pool claim only once.
    (fakes / "cc-remote").write_text("")
    wrap_cc_remote(
        fakes,
        """  "pool claim")
    sleep 0.1
    echo '{"workspace": "w-1", "machine": "m-1", "allocation": "warm"}'
    ;;""",
    )
    monkeypatch.setenv("FAKE_RECORDED", "[]")
    s_dup = routed()
    s_dup("task", "ask-1", brief="dup replay")
    eff_dup = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    res_a, res_b = await asyncio.gather(
        run.start("55.0", eff_dup, s_dup.state),
        run.start("55.0", eff_dup, s_dup.state),
    )
    assert res_a is not None and res_b is not None and res_a[0] == "run.started" and res_b[0] == "run.started"
    assert res_a[2]["pid"] == res_b[2]["pid"]
    dup_calls = (fakes / "cc-remote").read_text().splitlines()
    assert [c for c in dup_calls if c.startswith("pool claim")] == ["pool claim ccu-55-0 --config c.yaml"]


@pytest.mark.usefixtures("quiet_meta")
async def test_concurrent_stop_late_claim_success_and_spend_hold_preserve_ownership_without_leak(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    claim_entered = fakes / "claim_entered"
    claim_gate = fakes / "claim_gate"
    provider_ws = fakes / "provider_ws"
    wrap_cc_remote(
        fakes,
        f"""  "pool claim")
    ws="$3"
    echo "$ws" > "{provider_ws}"
    : > "{claim_entered}"
    while [ ! -e "{claim_gate}" ]; do sleep 0.02; done
    echo '{{"workspace": "'"$ws"'", "machine": "m-1", "allocation": "warm"}}'
    ;;
  status*)
    if [ -f "{provider_ws}" ]; then
      ws=$(cat "{provider_ws}")
      echo '{{"workspaces": [{{"name": "'"$ws"'", "machine": "m-1"}}]}}'
    else
      echo '{{"workspaces": []}}'
    fi
    ;;
  destroy*)
    rm -f "{provider_ws}"
    ;;""",
    )

    async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {**EXECUTORS, "run.start": stub_start, "judge": stub_judge, "react": noop, "publish": noop, "title": noop}

    # Part A: task.stopped during pool claim aborts claim, keeps stopped outcome, and destroys workspace.
    d1 = Daemon(Log(run.HOME / "log.db"), execs, now=lambda: 1000.0)
    try:
        d1.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        await settle(d1)
        tid = f"task-{d1.submit('task', 'ask-1', {'brief': 'stop mid-claim', 'role': 'builder'}).seq}"
        rid = next(r.id for r in d1.state.live(Run) if r.about == tid)
        await until_true(claim_entered.exists)
        claimed_name = provider_ws.read_text().strip()
        d1.submit("task.stopped", tid, {"why": "user cancelled"})
        await settle(d1)
        assert d1.state[rid].outcome == "stopped" and d1.state[rid].result == "stopped: user cancelled"
        calls = (fakes / "cc-remote").read_text().splitlines()
        assert calls.count(f"destroy {claimed_name} --config c.yaml") == 1
        assert not any(c.startswith(("keys push", "step")) for c in calls)
        assert not list(d1.state.of(Release))
    finally:
        if d1.timer:
            d1.timer.cancel()
        d1.log.db.close()

    # Part B: Late pool claim JSON success right as stop aborts hands returned workspace to Release without launching.
    (fakes / "cc-remote").write_text("")
    s_late = routed()
    s_late("task", "ask-1", brief="late json")
    orig_output = run.output
    entered_late, release_late = asyncio.Event(), asyncio.Event()

    async def late_output(*argv: str) -> bytes:
        if argv[1:3] == ("pool", "claim"):
            entered_late.set()
            await release_late.wait()
            return json.dumps({"workspace": "w-late", "machine": "m-1"}).encode()
        return await orig_output(*argv)

    monkeypatch.setattr(run, "output", late_output)
    eff_late = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    task_late = asyncio.create_task(run.start("77.0", eff_late, s_late.state))
    await asyncio.wait_for(entered_late.wait(), 5.0)
    run.abort_claim("run-3")
    release_late.set()
    k_late, sub_late, d_late = await asyncio.wait_for(task_late, 5.0)
    monkeypatch.setattr(run, "output", orig_output)
    assert (k_late, sub_late, d_late["outcome"], d_late["stream"], d_late["workspace"]) == (
        "run.ended",
        "run-3",
        "unstarted",
        "",
        "w-late",
    )
    assert not any(c.startswith(("keys push", "step")) for c in (fakes / "cc-remote").read_text().splitlines())

    # Part C: Restart after task.stopped closed run with pending run.start (with and without .claim).
    for had_claim in (True, False):
        sub_c = tmp_path / f"stopped-restart-{had_claim}"
        sub_c.mkdir()
        home_c = sub_c / "state"
        home_c.mkdir()
        (home_c / "config.toml").write_text((run.HOME / "config.toml").read_text())
        monkeypatch.setattr(run, "HOME", home_c)
        (fakes / "cc-remote").write_text("")
        db_c = home_c / "log.db"
        lg = Log(db_c)
        st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        st, _ = lg.append(
            st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}
        )
        st, out = lg.append(st, 1000.0, "task", "ask-1", {"brief": "stopped before restart", "role": "builder"})
        sid, seff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
        rid_c, tid_c = seff.data["run"], seff.data["about"]
        step_c = "ccu-" + sid.replace(".", "-")
        st, _ = lg.append(st, 1005.0, "task.stopped", tid_c, {"why": "no longer needed"})
        st, _ = lg.append(st, 1005.0, "run.ended", rid_c, {"outcome": "stopped", "result": "stopped: no longer needed"})
        for eid, _ in lg.pending():
            if eid != sid:
                lg.drop(eid)
        lg.db.close()

        if had_claim:
            (home_c / "runs").mkdir(parents=True, exist_ok=True)
            rec = {"workspace": step_c, "run": rid_c, "at": 1000.0, "deadline": 1480.0, "proven": True}
            (home_c / "runs" / f"{sid}.claim").write_text(json.dumps(rec) + "\n")
            provider_ws.write_text(step_c)
        else:
            provider_ws.unlink(missing_ok=True)

        dc = Daemon(Log(db_c), execs, now=lambda: 1010.0)
        try:
            dc.started()
            dc.resume()
            await settle(dc)
            assert dc.state[rid_c].outcome == "stopped" and dc.state[rid_c].result == "stopped: no longer needed"
            calls = (fakes / "cc-remote").read_text().splitlines()
            assert not any(c.startswith("pool claim") for c in calls)
            assert calls.count(f"destroy {step_c} --config c.yaml") == (1 if had_claim else 0)
            assert not list(dc.state.of(Release))
        finally:
            if dc.timer:
                dc.timer.cancel()
            dc.log.db.close()

    # Part D: Interrupted .claim + spend ceiling reached on restart holds run AND destroys allocated workspace.
    now_d = [time.time()]
    sub_d = tmp_path / "spend-claim"
    sub_d.mkdir()
    home_d = sub_d / "state"
    home_d.mkdir()
    (home_d / "config.toml").write_text((run.HOME / "config.toml").read_text())
    monkeypatch.setattr(run, "HOME", home_d)
    (fakes / "cc-remote").write_text("")
    db_d = home_d / "log.db"
    lg = Log(db_d)
    st, _ = lg.append(
        State(),
        now_d[0],
        "budget.configured",
        spend.BUDGET,
        {"ceilings": {"0": 3.0, "1": 2.0, "2": 1.0}, "meta": 0.15, "zone": spend.DEFAULT["zone"]},
    )
    st, _ = lg.append(st, now_d[0], "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    st, _ = lg.append(st, now_d[0], "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, out = lg.append(st, now_d[0], "task", "ask-2", {"brief": "spend mid-claim", "role": "builder"})
    sid_d, seff_d = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid_d = seff_d.data["run"]
    step_d = "ccu-" + sid_d.replace(".", "-")
    st, _ = lg.append(st, now_d[0], "run.ended", "run-3", {"outcome": "ok", "dollars": 1.0})
    for eid, _ in lg.pending():
        if eid != sid_d:
            lg.drop(eid)
    lg.db.close()

    (home_d / "runs").mkdir(parents=True, exist_ok=True)
    rec = {"workspace": step_d, "run": rid_d, "at": now_d[0], "deadline": now_d[0] + 480.0, "proven": True}
    (home_d / "runs" / f"{sid_d}.claim").write_text(json.dumps(rec) + "\n")
    provider_ws.write_text(step_d)

    dd = Daemon(Log(db_d), execs, now=lambda: now_d[0])
    try:
        dd.started()
        dd.resume()
        await settle(dd)
        assert dd.state[rid_d].open and dd.state[rid_d].held == dict(seff_d.data)
        assert dd.state[rid_d].wait == until(spend.BUDGET)
        calls = (fakes / "cc-remote").read_text().splitlines()
        assert not any(c.startswith("pool claim") for c in calls)
        assert calls.count(f"destroy {step_d} --config c.yaml") == 1
        assert not list(dd.state.of(Release))
    finally:
        if dd.timer:
            dd.timer.cancel()
        dd.log.db.close()


@pytest.mark.usefixtures("quiet_meta")
async def test_never_destroys_foreign_retained_or_ambiguous_workspace_and_surfaces_ambiguity_once(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from cc_unichat.daemon import release_match
    from cc_unichat.effects import Refused

    wrap_cc_remote(fakes, "")

    # Part A: Foreign workspace already present in provider status before claim -> refuses claim and never destroys.
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "ccu-3-0"}]')
    s_foreign = routed()
    s_foreign("task", "ask-1", brief="foreign collision")
    eff_f = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    kf, subf, df = await run.start("3.0", eff_f, s_foreign.state)
    assert (kf, subf, df["outcome"]) == ("run.ended", "run-3", "unstarted")
    assert "already exists" in df["result"] and "workspace" not in df
    calls_f = (fakes / "cc-remote").read_text().splitlines()
    assert not any(c.startswith(("pool claim", "destroy")) for c in calls_f)

    # Part B & C: Ambiguous interrupted claim (proven=False from pre-claim status failure, or corrupt .claim)
    # never destroys, retains durable Release(wait=OWNER) across restart & rebuild, and surfaces operator.tell ONCE.
    for mode in ("unproven", "corrupt"):
        sub = tmp_path / mode
        sub.mkdir()
        home = sub / "state"
        home.mkdir()
        (home / "config.toml").write_text((run.HOME / "config.toml").read_text())
        monkeypatch.setattr(run, "HOME", home)
        (fakes / "cc-remote").write_text("")
        told: list[dict[str, Any]] = []

        async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
            return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

        async def noop(id: str, effect: Effect, state: State) -> None:
            return None

        async def record_tell(id: str, effect: Effect, state: State) -> Outcome:
            told.append(dict(effect.data))
            return "operator.told", effect.data["about"], {}

        async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
            if effect.data["role"] == "owner":
                return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
            return await EXECUTORS["run.start"](id, effect, state)

        execs = {
            **EXECUTORS,
            "run.start": stub_start,
            "judge": stub_judge,
            "react": noop,
            "publish": noop,
            "title": noop,
            "operator.tell": record_tell,
        }

        db = home / "log.db"
        lg = Log(db)
        st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        st, _ = lg.append(
            st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}
        )
        st, out = lg.append(st, 1000.0, "task", "ask-1", {"brief": f"ambiguous {mode}", "role": "builder"})
        sid, seff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
        rid = seff.data["run"]
        step = "ccu-" + sid.replace(".", "-")
        for eid, _ in lg.pending():
            if eid != sid:
                lg.drop(eid)
        lg.db.close()

        (home / "runs").mkdir(parents=True, exist_ok=True)
        body = (
            json.dumps({"workspace": step, "run": rid, "at": 1000.0, "deadline": 1480.0, "proven": False}) + "\n"
            if mode == "unproven"
            else "{not-json\n"
        )
        (home / "runs" / f"{sid}.claim").write_text(body)
        monkeypatch.setenv("FAKE_RECORDED", json.dumps([{"name": step}]))
        # Make retry's pool claim fail cleanly without allocation so only r1's ambiguous obligation is checked.
        monkeypatch.setenv("FAKE_REFUSE", "1")

        d = Daemon(Log(db), execs, now=lambda: 1010.0)
        try:
            d.started()
            d.resume()
            await settle(d)
            rel_id = f"release-{rid}"
            rel = d.state[rel_id]
            assert rel.open and rel.wait == OWNER and rel.workspace == step
            assert d.state.defects["host.unreleased"] == 1
            assert len(told) == 1 and step in told[0]["text"]
            assert not any(c.startswith("destroy") for c in (fakes / "cc-remote").read_text().splitlines())
            # Both release_match and run.release refuse to execute destroy on an OWNER-held ambiguous Release.
            rel_eff = Effect("host.release", {"release": rel_id, "stream": ""})
            assert release_match(d.state, "99.0", rel_eff, current=False) is None
            with pytest.raises(Refused, match="ambiguous"):
                await run.release("99.0", rel_eff, d.state)
            assert not any(c.startswith("destroy") for c in (fakes / "cc-remote").read_text().splitlines())
            # Restart + rebuild preserve ambiguous Release without re-surfacing or destroying.
            assert d.log.replay(rebuild=True) == d.state
            d.log.db.close()
            d_again = Daemon(Log(db), execs, now=lambda: 1200.0)
            try:
                d_again.started()
                d_again.resume()
                await settle(d_again)
                assert d_again.state[rel_id].open and d_again.state[rel_id].wait == OWNER
                assert d_again.state.defects["host.unreleased"] == 1 and len(told) == 1
            finally:
                if d_again.timer:
                    d_again.timer.cancel()
                d_again.log.db.close()
        finally:
            if d.timer:
                d.timer.cancel()
            with suppress(Exception):
                d.log.db.close()
        monkeypatch.delenv("FAKE_REFUSE", raising=False)

    # Part D: Retained workspace named step held by another open task is never clobbered or destroyed.
    (fakes / "cc-remote").write_text("")
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "ccu-88-0"}]')
    s_ret = routed()
    s_ret("task", "ask-1", brief="owner of retained")
    prior_s = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "ccu-88-0", "step": "ccu-3-0"}, b"")
    s_ret("run.started", "run-3", host="m-1", workspace="ccu-88-0", stream=str(prior_s), pid=7)
    s_ret.at = 10.0
    s_ret("run.ended", "run-3", outcome="lost")
    s_ret("task", "ask-1", brief="second task")
    r_other = next(r for r in s_ret.state.live(Run) if r.about == f"task-{s_ret.state.seq}")
    eff_ret = Effect("run.start", {"run": r_other.id, "role": "builder", "about": r_other.about, "lane": "lane-a"})
    k_ret, _, d_ret = await run.start("88.0", eff_ret, s_ret.state)
    assert k_ret == "run.ended" and "already owned" in d_ret["result"] and "workspace" not in d_ret
    # Even if a synthetic .claim exists for a retained workspace, reconcile_claim spares it completely.
    (run.HOME / "runs").mkdir(parents=True, exist_ok=True)
    ret_stream = run.HOME / "runs" / "88.0.jsonl"
    ret_stream.with_suffix(".claim").write_text(
        json.dumps({"workspace": "ccu-88-0", "run": r_other.id, "at": 10.0, "deadline": 490.0, "proven": True}) + "\n"
    )
    assert await run.reconcile_claim(ret_stream, "ccu-88-0", s_ret.state, r_other) == []
    assert not any(c.startswith(("pool claim", "destroy")) for c in (fakes / "cc-remote").read_text().splitlines())


@pytest.mark.usefixtures("quiet_meta")
@pytest.mark.parametrize("mstate", ["claimed", "prepared", "failed"])
@pytest.mark.parametrize(
    ("role", "task_extra"),
    [
        pytest.param("builder", {}, id="worker"),
        pytest.param("job", {"needs": {"command": "echo hi"}}, id="box-job"),
    ],
)
async def test_interrupted_warm_pool_claim_reconciles_actual_member_name_not_step(
    fakes: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    role: str,
    task_extra: dict[str, Any],
    mstate: str,
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))

    async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {**EXECUTORS, "run.start": stub_start, "judge": stub_judge, "react": noop, "publish": noop, "title": noop}
    home = tmp_path / "warm-state"
    home.mkdir()
    (home / "config.toml").write_text((run.HOME / "config.toml").read_text())
    monkeypatch.setattr(run, "HOME", home)
    (fakes / "cc-remote").write_text("")
    wrap_cc_remote(
        fakes,
        """  "pool claim")
    echo '{"workspace": "pool-fresh-99", "machine": "m-99", "allocation": "warm"}' ;;""",
    )

    db = home / "log.db"
    lg = Log(db)
    st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    st, _ = lg.append(st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, out = lg.append(st, 1000.0, "task", "ask-1", {"brief": f"warm {mstate}", "role": role, **task_extra})
    sid, seff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid, tid = seff.data["run"], seff.data["about"]
    step = "ccu-" + sid.replace(".", "-")
    for eid, _ in lg.pending():
        if eid != sid:
            lg.drop(eid)
    lg.db.close()

    (home / "runs").mkdir(parents=True, exist_ok=True)
    rec = {"workspace": step, "run": rid, "at": 1000.0, "deadline": 1480.0, "proven": True}
    (home / "runs" / f"{sid}.claim").write_text(json.dumps(rec) + "\n")
    # Warm claim keeps member name (pool-warm-42) with lane=step; status has no row named step.
    monkeypatch.setenv(
        "FAKE_POOL",
        json.dumps(
            [
                {"name": "pool-spare-9", "state": "ready"},
                {"name": "pool-other-7", "lane": "ccu-999-0", "state": "prepared"},
                {"name": "pool-warm-42", "lane": step, "state": mstate},
            ]
        ),
    )
    monkeypatch.setenv(
        "FAKE_RECORDED",
        json.dumps(
            [
                {"name": "pool-spare-9", "machine": "m-9"},
                {"name": "pool-other-7", "machine": "m-7"},
                {"name": "pool-warm-42", "machine": "m-42"},
            ]
        ),
    )

    d = Daemon(Log(db), execs, now=lambda: 1020.0)
    try:
        d.started()
        d.resume()
        await settle(d)
        calls = (fakes / "cc-remote").read_text().splitlines()
        assert f"pool claim {step} --config c.yaml" not in calls
        assert calls.count("destroy pool-warm-42 --config c.yaml") == 1
        assert not any(c.startswith(f"destroy {step}") for c in calls)
        assert not any("pool-spare-9" in c or "pool-other-7" in c for c in calls if c.startswith("destroy "))
        runs = sorted((r for r in d.state.of(Run) if r.about == tid and r.role != "judge"), key=lambda r: run.seq(r.id))
        assert len(runs) == 2 and runs[0].outcome == "unstarted" and runs[1].outcome == "ok"
        assert runs[1].workspace == "pool-fresh-99"
        assert not (home / "runs" / f"{sid}.claim").exists()
        assert not list(d.state.of(Release))
        assert d.log.replay(rebuild=True) == d.state
    finally:
        if d.timer:
            d.timer.cancel()
        d.log.db.close()


@pytest.mark.usefixtures("quiet_meta")
@pytest.mark.parametrize(
    ("case", "recorded", "pool", "status_fail", "pool_fail", "want_ws", "want_msg"),
    [
        pytest.param(
            "machine-less-unverified",
            [{"name": "{step}", "machine": "", "unverified": True}],
            [],
            False,
            False,
            "{step}",
            "unverified",
            id="machine-less-unverified",
        ),
        pytest.param(
            "machine-less",
            [{"name": "{step}", "machine": ""}],
            [],
            False,
            False,
            "{step}",
            "no machine",
            id="machine-less",
        ),
        pytest.param(
            "unverified-with-machine",
            [{"name": "{step}", "machine": "m-1", "unverified": True}],
            [],
            False,
            False,
            "{step}",
            "unverified",
            id="unverified-with-machine",
        ),
        pytest.param(
            "stopped-member",
            [{"name": "pool-stopped-1", "machine": "m-1"}],
            [{"name": "pool-stopped-1", "lane": "{step}", "state": "stopped"}],
            False,
            False,
            "pool-stopped-1",
            "stopped",
            id="stopped-member",
        ),
        pytest.param(
            "member-missing-status",
            [],
            [{"name": "pool-nomach-1", "lane": "{step}", "state": "claimed"}],
            False,
            False,
            "pool-nomach-1",
            "missing from status",
            id="member-missing-status",
        ),
        pytest.param(
            "both-lookups-fail",
            [],
            [],
            True,
            True,
            None,
            "lookup failed",
            id="both-lookups-fail",
        ),
        pytest.param(
            "pool-lookup-fails-empty-status",
            [],
            [],
            False,
            True,
            None,
            "lookup failed",
            id="pool-lookup-fails-empty-status",
        ),
        pytest.param(
            "status-lookup-fails-warm-known",
            [],
            [{"name": "pool-partial-1", "lane": "{step}", "state": "claimed"}],
            True,
            False,
            "pool-partial-1",
            "lookup failed",
            id="status-lookup-fails-warm-known",
        ),
        pytest.param(
            "pool-lookup-fails-step-known",
            [{"name": "{step}", "machine": "m-1"}],
            [],
            False,
            True,
            "{step}",
            "lookup failed",
            id="pool-lookup-fails-step-known",
        ),
    ],
)
async def test_uncertain_interrupted_claims_hand_to_named_owner_once_without_destroy_retries(
    fakes: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    case: str,
    recorded: list[dict[str, Any]],
    pool: list[dict[str, Any]],
    status_fail: bool,
    pool_fail: bool,
    want_ws: str | None,
    want_msg: str,
) -> None:
    home = tmp_path / case / "state"
    home.mkdir(parents=True)
    (home / "config.toml").write_text((run.HOME / "config.toml").read_text())
    monkeypatch.setattr(run, "HOME", home)
    (fakes / "cc-remote").write_text("")
    wrap_cc_remote(fakes, "")
    told: list[dict[str, Any]] = []

    async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def record_tell(id: str, effect: Effect, state: State) -> Outcome:
        told.append(dict(effect.data))
        return "operator.told", effect.data["about"], {}

    async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {
        **EXECUTORS,
        "run.start": stub_start,
        "judge": stub_judge,
        "react": noop,
        "publish": noop,
        "title": noop,
        "operator.tell": record_tell,
    }

    db = home / "log.db"
    lg = Log(db)
    st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    st, _ = lg.append(st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, out = lg.append(st, 1000.0, "task", "ask-1", {"brief": f"uncertain {case}", "role": "builder"})
    sid, seff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid = seff.data["run"]
    step = "ccu-" + sid.replace(".", "-")
    for eid, _ in lg.pending():
        if eid != sid:
            lg.drop(eid)
    lg.db.close()

    def sub_step(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{k: (v.format(step=step) if isinstance(v, str) else v) for k, v in r.items()} for r in rows]

    (home / "runs").mkdir(parents=True, exist_ok=True)
    rec = {"workspace": step, "run": rid, "at": 1000.0, "deadline": 1480.0, "proven": True}
    (home / "runs" / f"{sid}.claim").write_text(json.dumps(rec) + "\n")
    monkeypatch.setenv("FAKE_RECORDED", json.dumps(sub_step(recorded)))
    monkeypatch.setenv("FAKE_POOL", json.dumps(sub_step(pool)))
    monkeypatch.setenv("FAKE_REFUSE", "1")
    if status_fail:
        monkeypatch.setenv("FAKE_STATUS_FAIL", "1")
    else:
        monkeypatch.delenv("FAKE_STATUS_FAIL", raising=False)
    if pool_fail:
        monkeypatch.setenv("FAKE_POOL_FAIL", "1")
    else:
        monkeypatch.delenv("FAKE_POOL_FAIL", raising=False)

    expected_ws = want_ws.format(step=step) if want_ws is not None else None
    d = Daemon(Log(db), execs, now=lambda: 1010.0)
    try:
        d.started()
        d.resume()
        await settle(d)
        rel_id = f"release-{rid}"
        rel = d.state[rel_id]
        assert rel.open and rel.wait == OWNER and rel.workspace == expected_ws
        assert want_msg in (rel.title or "")
        assert d.state.defects["host.unreleased"] == 1
        assert len(told) == 1 and want_msg in told[0]["text"]
        if expected_ws:
            assert expected_ws in told[0]["text"]
        assert not (home / "runs" / f"{sid}.claim").exists()
        assert not any(c.startswith("destroy") for c in (fakes / "cc-remote").read_text().splitlines())
        assert d.log.replay(rebuild=True) == d.state
        d.log.db.close()

        # Restart preserves OWNER handoff once without re-alerting or retrying destroy.
        d2 = Daemon(Log(db), execs, now=lambda: 1300.0)
        try:
            d2.started()
            d2.resume()
            await settle(d2)
            assert d2.state[rel_id].open and d2.state[rel_id].wait == OWNER
            assert d2.state[rel_id].workspace == expected_ws
            assert d2.state.defects["host.unreleased"] == 1 and len(told) == 1
            assert not any(c.startswith("destroy") for c in (fakes / "cc-remote").read_text().splitlines())
        finally:
            if d2.timer:
                d2.timer.cancel()
            d2.log.db.close()
    finally:
        if d.timer:
            d.timer.cancel()
        with suppress(Exception):
            d.log.db.close()


@pytest.mark.usefixtures("quiet_meta")
async def test_precheck_refuses_claim_when_unavailable_or_preexisting_in_status_or_pool(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    scenarios = [
        ("status-unavailable", {"FAKE_STATUS_FAIL": "1"}, "", "pre-claim status unavailable"),
        ("pool-status-unavailable", {"FAKE_POOL_FAIL": "1"}, "", "pre-claim pool status unavailable"),
        ("pool-status-bad-schema", {}, '  "orca pool") echo \'{"key": "k"}\' ;;', "pre-claim pool status unavailable"),
        ("preexisting-status", {"FAKE_RECORDED": '[{"name": "ccu-3-0", "machine": "m-1"}]'}, "", "already exists"),
        (
            "preexisting-pool-lane",
            {"FAKE_POOL": '[{"name": "pool-pre-1", "lane": "ccu-3-0", "state": "claimed"}]'},
            "",
            "already exists",
        ),
        (
            "preexisting-pool-name",
            {"FAKE_POOL": '[{"name": "ccu-3-0", "state": "ready"}]'},
            "",
            "already exists",
        ),
    ]
    for name, env, extra, want in scenarios:
        home = tmp_path / name
        home.mkdir()
        (home / "config.toml").write_text((run.HOME / "config.toml").read_text())
        monkeypatch.setattr(run, "HOME", home)
        (fakes / "cc-remote").write_text("")
        wrap_cc_remote(fakes, extra)
        for key in ("FAKE_STATUS_FAIL", "FAKE_POOL_FAIL", "FAKE_RECORDED", "FAKE_POOL"):
            monkeypatch.delenv(key, raising=False)
        for key, val in env.items():
            monkeypatch.setenv(key, val)

        s = routed()
        s("task", "ask-1", brief=name)
        eff = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
        k, sub, data = await run.start("3.0", eff, s.state)
        assert (k, sub, data["outcome"]) == ("run.ended", "run-3", "unstarted"), name
        assert want in data["result"] and "workspace" not in data and "ambiguous" not in data, (name, data)
        assert not (home / "runs" / "3.0.claim").exists(), name
        calls = (fakes / "cc-remote").read_text().splitlines()
        assert not any(c.startswith(("pool claim", "destroy")) for c in calls), (name, calls)


@pytest.mark.usefixtures("quiet_meta")
@pytest.mark.parametrize(
    ("case", "recorded", "pool", "want_names"),
    [
        pytest.param(
            "two-warm-members",
            [{"name": "pool-dup-a", "machine": "m-a"}, {"name": "pool-dup-b", "machine": "m-b"}],
            [
                {"name": "pool-dup-a", "lane": "{step}", "state": "claimed"},
                {"name": "pool-dup-b", "lane": "{step}", "state": "prepared"},
            ],
            ["pool-dup-a", "pool-dup-b"],
            id="two-warm-members",
        ),
        pytest.param(
            "warm-plus-cold-step",
            [{"name": "pool-mix-a", "machine": "m-a"}, {"name": "{step}", "machine": "m-b"}],
            [{"name": "pool-mix-a", "lane": "{step}", "state": "claimed"}],
            ["pool-mix-a", "{step}"],
            id="warm-plus-cold-step",
        ),
    ],
)
async def test_multiple_matches_preserve_every_actual_workspace_obligation_without_guessing_or_destroy(
    fakes: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    case: str,
    recorded: list[dict[str, Any]],
    pool: list[dict[str, Any]],
    want_names: list[str],
) -> None:
    home = tmp_path / case / "state"
    home.mkdir(parents=True)
    (home / "config.toml").write_text((run.HOME / "config.toml").read_text())
    monkeypatch.setattr(run, "HOME", home)
    (fakes / "cc-remote").write_text("")
    wrap_cc_remote(fakes, "")
    told: list[dict[str, Any]] = []

    async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def record_tell(id: str, effect: Effect, state: State) -> Outcome:
        told.append(dict(effect.data))
        return "operator.told", effect.data["about"], {}

    async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    execs = {
        **EXECUTORS,
        "run.start": stub_start,
        "judge": stub_judge,
        "react": noop,
        "publish": noop,
        "title": noop,
        "operator.tell": record_tell,
    }
    db = home / "log.db"
    lg = Log(db)
    st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    st, _ = lg.append(st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, out = lg.append(st, 1000.0, "task", "ask-1", {"brief": case, "role": "builder"})
    sid, seff = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid = seff.data["run"]
    step = "ccu-" + sid.replace(".", "-")
    for eid, _ in lg.pending():
        if eid != sid:
            lg.drop(eid)
    lg.db.close()

    def sub_step(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{k: (v.format(step=step) if isinstance(v, str) else v) for k, v in r.items()} for r in rows]

    expected = [w.format(step=step) for w in want_names]
    (home / "runs").mkdir(parents=True, exist_ok=True)
    rec = {"workspace": step, "run": rid, "at": 1000.0, "deadline": 1480.0, "proven": True}
    (home / "runs" / f"{sid}.claim").write_text(json.dumps(rec) + "\n")
    monkeypatch.setenv("FAKE_RECORDED", json.dumps(sub_step(recorded)))
    monkeypatch.setenv("FAKE_POOL", json.dumps(sub_step(pool)))
    monkeypatch.setenv("FAKE_REFUSE", "1")

    d = Daemon(Log(db), execs, now=lambda: 1010.0)
    try:
        d.started()
        d.resume()
        await settle(d)
        rels = {r.workspace: r for r in d.state.live(Release)}
        assert set(rels) == set(expected)
        assert all(r.wait == OWNER and "multiple workspaces matched" in (r.title or "") for r in rels.values())
        assert d.state.defects["host.unreleased"] == 1
        assert len(told) == 1 and all(w in told[0]["text"] for w in expected)
        assert not (home / "runs" / f"{sid}.claim").exists()
        assert not any(c.startswith("destroy") for c in (fakes / "cc-remote").read_text().splitlines())
        assert d.log.replay(rebuild=True) == d.state
    finally:
        if d.timer:
            d.timer.cancel()
        d.log.db.close()


@pytest.mark.usefixtures("quiet_meta")
async def test_never_reclaims_reassigned_or_foreign_warm_workspaces(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    wrap_cc_remote(fakes, "")
    (run.HOME / "runs").mkdir(parents=True, exist_ok=True)

    # 1. Reassigned workspace currently held by another live Run is never reclaimed even if lane==step appears.
    s = routed()
    s("task", "ask-1", brief="live owner")
    live_s = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "pool-live-1", "step": "ccu-3-0"}, b"")
    s("run.started", "run-3", host="m-1", workspace="pool-live-1", stream=str(live_s), pid=7)
    s("task", "ask-1", brief="interrupted second")
    r2 = next(r for r in s.state.live(Run) if r.about == f"task-{s.state.seq}")
    stream2 = run.HOME / "runs" / "90.0.jsonl"
    stream2.with_suffix(".claim").write_text(
        json.dumps({"workspace": "ccu-90-0", "run": r2.id, "at": 10.0, "deadline": 490.0, "proven": True}) + "\n"
    )
    monkeypatch.setenv("FAKE_POOL", json.dumps([{"name": "pool-live-1", "lane": "ccu-90-0", "state": "claimed"}]))
    monkeypatch.setenv("FAKE_RECORDED", json.dumps([{"name": "pool-live-1", "machine": "m-1"}]))
    assert await run.reconcile_claim(stream2, "ccu-90-0", s.state, r2) == []

    # 2. Foreign pool workspace whose name equals step but lane belongs to another step is never reclaimed.
    monkeypatch.setenv("FAKE_POOL", json.dumps([{"name": "ccu-90-0", "lane": "ccu-other-0", "state": "prepared"}]))
    monkeypatch.setenv("FAKE_RECORDED", json.dumps([{"name": "ccu-90-0", "machine": "m-1"}]))
    assert await run.reconcile_claim(stream2, "ccu-90-0", s.state, r2) == []
    assert not any(c.startswith("destroy") for c in (fakes / "cc-remote").read_text().splitlines())


@pytest.mark.usefixtures("quiet_meta")
async def test_stop_waits_for_pending_claim_reconciliation_and_handles_restart_crash_and_late_results(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))

    async def stub_judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": effect.data["question"], "lane": "lane-a"}

    async def noop(id: str, effect: Effect, state: State) -> None:
        return None

    async def stub_start(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.data["role"] == "owner":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner"}
        return await EXECUTORS["run.start"](id, effect, state)

    # Part A: Concurrent Stop cannot report completion while claim or reconciliation is pending; once reconciled,
    # it destroys actual warm workspace name and clears .claim only after durable handoff.
    claim_entered, pool_entered, pool_gate = fakes / "c_in", fakes / "p_in", fakes / "p_go"
    warm_state = fakes / "warm_state"
    wrap_cc_remote(
        fakes,
        f"""  "pool claim")
    ws="$3"
    echo "$ws" > "{warm_state}"
    : > "{claim_entered}"
    sleep 30
    ;;
  "orca pool")
    if [ -f "{warm_state}" ]; then
      step=$(cat "{warm_state}")
      : > "{pool_entered}"
      while [ ! -e "{pool_gate}" ]; do sleep 0.02; done
      echo '{{"members": [{{"name": "pool-stop-1", "lane": "'"$step"'", "state": "claimed"}}]}}'
    else
      echo '{{"members": []}}'
    fi
    ;;
  status*)
    if [ -f "{warm_state}" ]; then
      echo '{{"workspaces": [{{"name": "pool-stop-1", "machine": "m-1"}}]}}'
    else
      echo '{{"workspaces": []}}'
    fi
    ;;
  destroy*)
    rm -f "{warm_state}"
    ;;""",
    )
    execs = {**EXECUTORS, "run.start": stub_start, "judge": stub_judge, "react": noop, "publish": noop, "title": noop}
    d1 = Daemon(Log(run.HOME / "log.db"), execs, now=lambda: 1000.0)
    try:
        d1.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        await settle(d1)
        tid = f"task-{d1.submit('task', 'ask-1', {'brief': 'stop pending claim', 'role': 'builder'}).seq}"
        rid = next(r.id for r in d1.state.live(Run) if r.about == tid)
        await until_true(claim_entered.exists)
        step_a = warm_state.read_text().strip()
        d1.submit("task.stopped", tid, {"why": "abort now"})
        await until_true(pool_entered.exists)
        # Reconciliation is blocked: Stop MUST NOT have reported run.ended or cleared .claim yet!
        assert d1.state[rid].open
        assert list((run.HOME / "runs").glob("*.claim"))
        pool_gate.write_text("go")
        await settle(d1)
        assert not d1.state[rid].open and d1.state[rid].outcome == "stopped"
        assert d1.state[rid].result == "stopped: abort now"
        assert not list((run.HOME / "runs").glob("*.claim"))
        calls = (fakes / "cc-remote").read_text().splitlines()
        assert calls.count("destroy pool-stop-1 --config c.yaml") == 1
        assert not any(c.startswith(f"destroy {step_a}") for c in calls)
        assert not list(d1.state.of(Release))
        assert d1.log.replay(rebuild=True) == d1.state
    finally:
        if d1.timer:
            d1.timer.cancel()
        d1.log.db.close()

    # Part B: After restart with task.stopped + pending .claim where run.stop runs alone (before/without run.start),
    # Stop reconciles actual warm name (and on lookup failure hands off to named owner once) before closing run.
    for mode in ("warm", "lookup-fail"):
        sub = tmp_path / f"stop-alone-{mode}"
        sub.mkdir()
        home_b = sub / "state"
        home_b.mkdir()
        (home_b / "config.toml").write_text((run.HOME / "config.toml").read_text())
        monkeypatch.setattr(run, "HOME", home_b)
        (fakes / "cc-remote").write_text("")
        wrap_cc_remote(fakes, "")
        told_b: list[dict[str, Any]] = []

        async def record_tell_b(id: str, effect: Effect, state: State) -> Outcome:
            told_b.append(dict(effect.data))
            return "operator.told", effect.data["about"], {}

        execs_b = {**execs, "operator.tell": record_tell_b}
        db_b = home_b / "log.db"
        lg = Log(db_b)
        st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
        st, _ = lg.append(
            st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}
        )
        st, out = lg.append(st, 1000.0, "task", "ask-1", {"brief": f"stop alone {mode}", "role": "builder"})
        sid_b, seff_b = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
        rid_b, tid_b = seff_b.data["run"], seff_b.data["about"]
        step_b = "ccu-" + sid_b.replace(".", "-")
        st, out_stop = lg.append(st, 1005.0, "task.stopped", tid_b, {"why": "stop on restart"})
        stop_id = next(eid for eid, eff in out_stop if eff.kind == "run.stop")
        for eid, _ in lg.pending():
            if eid != stop_id:
                lg.drop(eid)
        lg.db.close()

        (home_b / "runs").mkdir(parents=True, exist_ok=True)
        rec = {"workspace": step_b, "run": rid_b, "at": 1000.0, "deadline": 1480.0, "proven": True}
        (home_b / "runs" / f"{sid_b}.claim").write_text(json.dumps(rec) + "\n")
        if mode == "warm":
            monkeypatch.delenv("FAKE_POOL_FAIL", raising=False)
            monkeypatch.delenv("FAKE_STATUS_FAIL", raising=False)
            monkeypatch.setenv("FAKE_POOL", json.dumps([{"name": "pool-stop-r", "lane": step_b, "state": "claimed"}]))
            monkeypatch.setenv("FAKE_RECORDED", json.dumps([{"name": "pool-stop-r", "machine": "m-1"}]))
        else:
            monkeypatch.setenv("FAKE_POOL_FAIL", "1")
            monkeypatch.delenv("FAKE_STATUS_FAIL", raising=False)
            monkeypatch.setenv("FAKE_RECORDED", "[]")

        db_inst = Daemon(Log(db_b), execs_b, now=lambda: 1010.0)
        try:
            db_inst.started()
            db_inst.resume()
            await settle(db_inst)
            assert not db_inst.state[rid_b].open and db_inst.state[rid_b].outcome == "stopped"
            assert not (home_b / "runs" / f"{sid_b}.claim").exists()
            calls_b = (fakes / "cc-remote").read_text().splitlines()
            if mode == "warm":
                assert calls_b.count("destroy pool-stop-r --config c.yaml") == 1
                assert not list(db_inst.state.of(Release))
            else:
                rel = db_inst.state[f"release-{rid_b}"]
                assert rel.open and rel.wait == OWNER and rel.workspace is None
                assert len(told_b) == 1 and not any(c.startswith("destroy") for c in calls_b)
        finally:
            if db_inst.timer:
                db_inst.timer.cancel()
            db_inst.log.db.close()

    # Part C: If reconciliation crashes (effect.failed), .claim is NOT cleared and Stop stays open until retry succeeds.
    sub_c = tmp_path / "reconcile-crash"
    sub_c.mkdir()
    home_c = sub_c / "state"
    home_c.mkdir()
    (home_c / "config.toml").write_text((run.HOME / "config.toml").read_text())
    monkeypatch.setattr(run, "HOME", home_c)
    monkeypatch.delenv("FAKE_POOL_FAIL", raising=False)
    monkeypatch.delenv("FAKE_STATUS_FAIL", raising=False)
    (fakes / "cc-remote").write_text("")
    wrap_cc_remote(fakes, "")

    db_c = home_c / "log.db"
    lg = Log(db_c)
    st, _ = lg.append(State(), 1000.0, "owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    st, _ = lg.append(st, 1000.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    st, out = lg.append(st, 1000.0, "task", "ask-1", {"brief": "crash reconcile", "role": "builder"})
    sid_c, seff_c = next((eid, eff) for eid, eff in out if eff.kind == "run.start")
    rid_c, tid_c = seff_c.data["run"], seff_c.data["about"]
    step_c = "ccu-" + sid_c.replace(".", "-")
    st, out_stop = lg.append(st, 1005.0, "task.stopped", tid_c, {"why": "stop crash"})
    stop_id_c = next(eid for eid, eff in out_stop if eff.kind == "run.stop")
    for eid, _ in lg.pending():
        if eid != stop_id_c:
            lg.drop(eid)
    lg.db.close()

    (home_c / "runs").mkdir(parents=True, exist_ok=True)
    rec = {"workspace": step_c, "run": rid_c, "at": 1000.0, "deadline": 1480.0, "proven": True}
    (home_c / "runs" / f"{sid_c}.claim").write_text(json.dumps(rec) + "\n")
    monkeypatch.setenv("FAKE_POOL", json.dumps([{"name": "pool-recover-1", "lane": step_c, "state": "claimed"}]))
    monkeypatch.setenv("FAKE_RECORDED", json.dumps([{"name": "pool-recover-1", "machine": "m-1"}]))

    orig_kill = run.kill_claim
    boom = [True]

    async def flaky_kill(pid_file: Path, step: str) -> bool:
        if boom[0]:
            boom[0] = False
            raise OSError("ps unavailable")
        return await orig_kill(pid_file, step)

    monkeypatch.setattr(run, "kill_claim", flaky_kill)
    clock_c = [1010.0]
    dc = Daemon(Log(db_c), execs, now=lambda: clock_c[0])
    try:
        dc.started()
        dc.resume()
        await settle(dc)
        assert dc.state[rid_c].open
        assert (home_c / "runs" / f"{sid_c}.claim").is_file()
        assert not any(c.startswith("destroy") for c in (fakes / "cc-remote").read_text().splitlines())
        # Retry on CHECK_LEASE succeeds, reconciles pool-recover-1, closes run, and clears .claim.
        clock_c[0] = dc.state[rid_c].wait.deadline
        dc.drain()
        await settle(dc)
        assert not dc.state[rid_c].open and dc.state[rid_c].outcome == "stopped"
        assert not (home_c / "runs" / f"{sid_c}.claim").exists()
        assert (fakes / "cc-remote").read_text().splitlines().count("destroy pool-recover-1 --config c.yaml") == 1
    finally:
        monkeypatch.setattr(run, "kill_claim", orig_kill)
        if dc.timer:
            dc.timer.cancel()
        dc.log.db.close()

    # Part D: Late pool claim JSON success (both healthy warm name after timeout and machine-less create stdout).
    monkeypatch.setenv("FAKE_POOL", "[]")
    monkeypatch.setenv("FAKE_RECORDED", "[]")
    for late_case, payload in (
        ("warm-after-timeout", {"workspace": "pool-late-warm", "machine": "m-9", "allocation": "warm"}),
        ("machine-less-stdout", {"workspace": "pool-late-nomach", "machine": "", "allocation": "created"}),
    ):
        sub_d = tmp_path / late_case
        sub_d.mkdir()
        home_d = sub_d / "state"
        home_d.mkdir()
        (home_d / "config.toml").write_text((run.HOME / "config.toml").read_text())
        monkeypatch.setattr(run, "HOME", home_d)
        (fakes / "cc-remote").write_text("")
        wrap_cc_remote(fakes, "")
        told_d: list[dict[str, Any]] = []

        async def record_tell_d(id: str, effect: Effect, state: State) -> Outcome:
            told_d.append(dict(effect.data))
            return "operator.told", effect.data["about"], {}

        orig_out = run.output
        entered_d, release_d, first_d = asyncio.Event(), asyncio.Event(), [True]

        async def late_out(*argv: str) -> bytes:
            if argv[1:3] == ("pool", "claim"):
                if first_d[0]:
                    first_d[0] = False
                    entered_d.set()
                    await release_d.wait()
                    return json.dumps(payload).encode()
                raise RuntimeError("retry refused in test")
            return await orig_out(*argv)

        monkeypatch.setattr(run, "output", late_out)
        clock_d = [1000.0]
        dd = Daemon(Log(home_d / "log.db"), {**execs, "operator.tell": record_tell_d}, now=lambda: clock_d[0])
        try:
            dd.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
            await settle(dd)
            tid_d = f"task-{dd.submit('task', 'ask-1', {'brief': late_case, 'role': 'builder'}).seq}"
            rid_d = next(r.id for r in dd.state.live(Run) if r.about == tid_d)
            await asyncio.wait_for(entered_d.wait(), 5.0)
            if late_case == "warm-after-timeout":
                # Timeout closes run-3 as lost before late claim returns; late result still releases pool-late-warm.
                clock_d[0] = dd.state[rid_d].wait.deadline
                dd.drain()
                assert not dd.state[rid_d].open and dd.state[rid_d].outcome == "lost"
            else:
                dd.submit("task.stopped", tid_d, {"why": "cancel"})
            release_d.set()
            await settle(dd)
            calls_d = (fakes / "cc-remote").read_text().splitlines()
            assert not any(c.startswith(("keys push", "step")) for c in calls_d)
            if late_case == "warm-after-timeout":
                assert dd.state[rid_d].outcome == "lost"
                assert calls_d.count("destroy pool-late-warm --config c.yaml") == 1
                assert not list(dd.state.of(Release))
            else:
                rel = dd.state[f"release-{rid_d}"]
                assert rel.open and rel.wait == OWNER and rel.workspace == "pool-late-nomach"
                assert len(told_d) == 1 and "pool-late-nomach" in told_d[0]["text"]
                assert not any(c.startswith("destroy") for c in calls_d)
        finally:
            monkeypatch.setattr(run, "output", orig_out)
            if dd.timer:
                dd.timer.cancel()
            dd.log.db.close()


async def test_the_follower_reads_only_what_was_appended_each_time_it_is_woken(tmp_path: Path) -> None:
    body = MAC.read_bytes() + (run.EXIT + "0}\n").encode()
    path = tmp_path / "spool.jsonl"
    path.write_bytes(body[:7])
    cuts = iter(range(7, len(body), 997))
    woken = 0

    async def wake() -> None:
        nonlocal woken
        woken += 1
        with path.open("ab") as out:
            out.write(body[next(cuts) :][:997])

    following = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="a", stream=str(path))
    with path.open("rb") as spool:
        kind, _, data = await run.appended(spool, following, 0, wake)
    assert (kind, data["outcome"], data["offset"]) == ("run.ended", "ok", len(body))
    assert data["dollars"] == result(MAC)["total_cost_usd"]
    assert woken == -(-(len(body) - 7) // 997)


async def test_a_follower_left_on_a_long_silent_run_ends_when_the_run_is_stopped(tmp_path: Path) -> None:
    lines = MAC.read_bytes().splitlines(keepends=True)
    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, b"".join(lines[:2]))
    effect = Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": 0})
    living = State().put(Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="a", stream=str(path)))
    following = asyncio.ensure_future(run.follow("9.0", effect, living))
    await asyncio.sleep(0.1)
    assert not following.done()
    stopped = await run.stop("9.1", Effect("run.stop", {"run": "run-1"}), living)
    assert stopped[:2] == ("run.ended", "run-1") and stopped[2]["outcome"] == "lost"
    assert await asyncio.wait_for(following, 5) == (
        "run.ended",
        "run-1",
        {"outcome": "lost", "result": stopped[2]["result"], "offset": stopped[2]["offset"]},
    )


@pytest.mark.skipif(not hasattr(select, "kqueue"), reason="the daemon runs on macOS; Linux stubs the wake")
async def test_the_spool_watch_wakes_on_an_append_without_a_child_process(tmp_path: Path) -> None:
    path = tmp_path / "spool.jsonl"
    path.write_bytes(b"")
    with path.open("rb") as spool, run.watched(spool) as wake:
        asyncio.get_running_loop().call_soon(path.write_bytes, b"x\n")
        await asyncio.wait_for(wake(), 5)


async def test_stopping_a_run_for_a_stopped_task_records_the_lanes_reason(tmp_path: Path) -> None:
    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, b"")
    task = Task(
        id="task-1",
        wait=None,
        ask="ask-1",
        lane="lane-a",
        brief="rename",
        outcome="stopped",
        why="owner undid dec-161",
    )
    live = Run(id="run-1", wait=Wait(deadline=1.0), role="operator", about="task-1", lane="lane-a", stream=str(path))
    kind, subject, data = await run.stop("9.0", Effect("run.stop", {"run": "run-1"}), State().put(task, live))
    assert (kind, subject, data["outcome"], data["result"]) == (
        "run.ended",
        "run-1",
        "stopped",
        "stopped: owner undid dec-161",
    )

    unstarted = Run(id="run-2", wait=Wait(deadline=1.0), role="operator", about="task-1", lane="lane-a")
    assert await run.stop("9.1", Effect("run.stop", {"run": "run-2"}), State().put(task, unstarted)) == (
        "run.ended",
        "run-2",
        {"outcome": "stopped", "result": "stopped: owner undid dec-161"},
    )

    (lapsed_dir := tmp_path / "lapsed").mkdir()
    lapsed_path = spool(lapsed_dir, {"type": "ccu.start", "host": "local"}, b"")
    open_task = Task(id="task-2", wait=until("run-3"), ask="ask-1", lane="lane-a", brief="still open")
    lapsed = Run(
        id="run-3", wait=Wait(deadline=1.0), role="operator", about="task-2", lane="lane-a", stream=str(lapsed_path)
    )
    k3, _, d3 = await run.stop("9.2", Effect("run.stop", {"run": "run-3"}), State().put(open_task, lapsed))
    assert (k3, d3["outcome"], d3["result"]) == (
        "run.ended",
        "lost",
        "stopped: no heartbeat through its checks",
    )


async def test_stopping_a_run_whose_stream_already_holds_its_result_keeps_that_cost_and_session(
    tmp_path: Path,
) -> None:
    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, MAC.read_bytes())
    task = Task(id="task-1", wait=None, ask="ask-1", lane="lane-a", brief="rename", outcome="stopped", why="merged")
    live = Run(id="run-1", wait=Wait(deadline=1.0), role="operator", about="task-1", lane="lane-a", stream=str(path))
    kind, _, data = await run.stop("9.0", Effect("run.stop", {"run": "run-1"}), State().put(task, live))
    done = result(MAC)
    assert (kind, data["outcome"], data["result"]) == ("run.ended", "stopped", "stopped: merged")
    assert (data["dollars"], data["session"], data["model"]) == (0.0125, done["session_id"], "claude-sonnet-5-5")
    assert data["tokens"]["claude-sonnet-5-5/output"] == done["modelUsage"]["claude-sonnet-5-5"]["outputTokens"]


def test_steps_pairs_claude_and_cursor_tool_calls_with_pagination(tmp_path: Path) -> None:
    claude = Path(__file__).parent / "fixtures/claude-2.1.326.jsonl"
    page = run.steps(claude)
    assert page["next"] is None and len(page["steps"]) == 2
    step, note = page["steps"]
    assert (step["tool"], step["arg"], step["description"], step["input"], step["ok"], step["output"]) == (
        "Bash",
        "echo hi",
        "Print hi",
        "echo hi",
        True,
        "hi",
    )
    assert (note["tool"], note["description"], note["ok"]) == ("note", "done", True) and "output" not in note

    big = "x" * 5000
    cursor = tmp_path / "cursor.jsonl"
    cursor.write_text(
        "\n".join(
            [
                "not json noise",
                json.dumps({"type": "cursor.assistant", "text": "Checking "}),
                json.dumps({"type": "text-delta", "text": "ignored"}),
                json.dumps({"type": "cursor.assistant", "text": "the test suite."}),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c0",
                        "name": "ToolSearch",
                        "args": {"query": "select:TaskCreate"},
                        "result": {"success": {"content": "ok"}},
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c1",
                        "name": "Shell",
                        "args": {
                            "command": "pytest",
                            "explanation": "Run tests",
                            "parsingResult": {"ast": [1, 2, 3]},
                            "simpleCommands": ["pytest"],
                        },
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c1",
                        "name": "Shell",
                        "result": {"success": {"stdout": big, "stderr": "", "exitCode": 0}},
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c2",
                        "name": "Read",
                        "args": {"path": "a.py"},
                        "result": {"error": {"message": "nope"}},
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c3",
                        "name": "Edit",
                        "args": {"path": "b.py", "old_string": "a\nb", "new_string": "c\nd"},
                        "result": {"success": {"content": "ok"}},
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c4",
                        "name": "grep_search",
                        "args": {"pattern": "foo"},
                        "result": {
                            "success": {
                                "workspaceResults": {
                                    "/w": {"content": {"matches": [{"file": "x.py"}, {"file": "y.py"}]}},
                                    "/w2": {"files": {"files": ["z.py"]}},
                                }
                            }
                        },
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c5",
                        "name": "file_search",
                        "args": {"pattern": "*.py"},
                        "result": {"success": {"pattern": "*.py", "path": "/w"}},
                    }
                ),
            ]
        )
        + "\n"
    )
    first = run.steps(cursor, after=0, size=2)
    assert first["next"] == 2 and [s["id"] for s in first["steps"]] == ["note-0", "c1"]
    assert first["steps"][0]["description"] == "Checking the test suite."
    assert (first["steps"][1]["arg"], first["steps"][1]["description"], first["steps"][1]["input"]) == (
        "pytest",
        "Run tests",
        "pytest",
    )
    assert first["steps"][1]["ok"] is True and len(first["steps"][1]["output"]) == 4000
    assert not first["steps"][1]["output"].startswith("{")
    second = run.steps(cursor, after=2, size=4)
    assert second["next"] is None and [s["id"] for s in second["steps"]] == ["c2", "c3", "c4", "c5"]
    assert (second["steps"][0]["ok"], second["steps"][0]["output"]) == (False, "nope")
    assert (second["steps"][1]["ok"], second["steps"][1]["input"], second["steps"][1]["output"]) == (
        True,
        "b.py\n- a\n- b\n+ c\n+ d",
        "ok",
    )
    assert (second["steps"][2]["ok"], second["steps"][2]["output"]) == (True, "z.py\nx.py\ny.py")
    assert (second["steps"][3]["ok"], second["steps"][3]["output"]) == (True, "")


async def test_resumed_owner_wake_omits_projection_and_strips_run_ended_noise(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    seen: list[tuple[list[str], bytes]] = []
    monkeypatch.setattr(run, "detach", lambda argv, stream, body, *a, **kw: (seen.append((argv, body)), 7)[1])
    log, state = Log(tmp_path / "log.db"), State()
    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a"}),
    ):
        state, outbox = log.append(state, time.time(), kind, subject, data)
    [first] = [effect for _, effect in outbox if effect.kind == "run.start"]
    kind, subject, started = await run.start("3.0", first, state)
    assert kind == "run.started"
    state, _ = log.append(state, time.time(), kind, subject, started)
    seen.clear()
    for kind, subject, data in (
        ("task", "ask-2", {"brief": "work"}),
        ("run.ended", "run-3", {"outcome": "ok", "session": "s-warm"}),
        (
            "run.ended",
            "run-5",
            {
                "outcome": "ok",
                "result": "done",
                "tokens": {"m/input": 9},
                "dollars": 0.4,
                "session": "s-t",
                "offset": 12,
            },
        ),
    ):
        state, outbox = log.append(state, time.time(), kind, subject, data)
    [turn] = [effect for _, effect in outbox if effect.kind == "run.start"]
    assert (await run.start("7.0", turn, state))[0] == "run.started"
    resumed = json.loads(seen[0][1])
    assert seen[0][0][-3:] == ["resume", "s-warm", "-"] and "projection" not in resumed
    assert resumed["changed"] == {"tasks": [{"id": "task-5", "role": "builder", "title": "work", "outcome": "ok"}]}
    [ended] = resumed["events"]
    assert ended["data"] == {"outcome": "ok", "result": "done"}

    now = time.time()
    warm_task = Task(
        id="task-9",
        wait=Wait(deadline=now + 60.0),
        ask="ask-2",
        lane="lane-a",
        role="research",
        brief="Check the new spec",
        needs={"scope": "v2"},
    )
    prior_task = Run(
        id="run-8",
        wait=None,
        role="research",
        about="task-9",
        lane="lane-a",
        outcome="ok",
        session="s-task",
        started=now - 10.0,
        finished=now - 1.0,
    )
    live_task = Run(id="run-9", wait=Wait(deadline=now + 60.0), role="research", about="task-9", lane="lane-a")
    task_eff = Effect("run.start", {"run": "run-9", "role": "research", "about": "task-9", "lane": "lane-a"})
    assert (await run.start("7.3", task_eff, state.put(warm_task, prior_task, live_task)))[0] == "run.started"
    non_owner = json.loads(seen[1][1][int(seen[1][0][3]) :])
    assert seen[1][0][:3] == PROFILES["session"]["prelude"] and seen[1][0][-2:] == ["--resume", "s-task"]
    assert non_owner["projection"]["subject"]["id"] == "task-9"
    assert non_owner["projection"]["subject"]["brief"] == "Check the new spec"
    assert non_owner["projection"]["subject"]["needs"] == {"scope": "v2"}

    monkeypatch.setitem(PROFILES["role"]["owner"], "resume", False)
    assert (await run.start("7.1", turn, state))[0] == "run.started"
    fresh = json.loads(seen[2][1])
    assert "resume" not in seen[2][0] and seen[2][0][-1] == "-" and fresh["projection"]["subject"]["id"] == "lane-a"


async def test_fresh_lane_cuts_off_warm_sessions_and_carries_missed_returns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run.time, "time", lambda: 210.0)
    seen: list[tuple[list[str], bytes]] = []
    monkeypatch.setattr(run, "detach", lambda argv, stream, body, *a, **kw: (seen.append((argv, body)), 7)[1])
    log, state = Log(tmp_path / "log.db"), State()
    timeline = (
        (201.0, "budget.configured", BUDGET, DEFAULT),
        (202.0, "lane.configured", "lane-b", {}),
        (203.0, "lane.asked", "lane-b", {"text": "Collect both findings"}),
        (203.5, "run.started", "run-3", {"host": "local", "stream": "/unused"}),
        (204.0, "task", "ask-3", {"brief": "first", "role": "research", "needs": {"batch": True}}),
        (205.0, "task", "ask-3", {"brief": "second", "role": "research", "needs": {"batch": True}}),
        (206.0, "run.ended", "run-3", {"outcome": "ok", "session": "pre-upgrade-session"}),
        (207.0, "run.ended", "run-5", {"outcome": "ok", "result": "First sibling found a release blocker"}),
        (208.0, "lane.configured", "lane-b", {"fresh": True}),
        (209.0, "run.ended", "run-6", {"outcome": "ok", "result": "Second sibling finished"}),
    )
    for at, kind, subject, data in timeline:
        state, outbox = log.append(state, at, kind, subject, data)
    assert state["lane-b"].curated == 208.0
    assert warm(state, "lane-b", 210.0) == "pre-upgrade-session"
    assert warm(state, "lane-b", 210.0, since=state["lane-b"].curated) is None
    [turn] = [effect for _, effect in outbox if effect.kind == "run.start"]
    assert (await run.start("10.0", turn, state))[0] == "run.started"
    argv, raw = seen[0]
    payload = json.loads(raw)
    assert "resume" not in argv and argv[-1] == "-" and "session" not in payload
    assert payload["projection"]["returns"] == [
        {"task": "task-5", "run": "run-5", "outcome": "ok", "result": "First sibling found a release blocker"},
        {"task": "task-6", "run": "run-6", "outcome": "ok", "result": "Second sibling finished"},
    ]

    prior_task = Task(id="task-0", wait=None, ask="ask-3", lane="lane-b", role="research", brief="old", outcome="ok")
    prior_run = Run(
        id="run-0",
        wait=None,
        role="research",
        about="task-0",
        lane="lane-b",
        outcome="ok",
        finished=202.5,
        result="Already seen",
    )
    with_prior = run.projection(state.put(prior_task, prior_run), "lane-b")
    assert all(item["run"] != "run-0" for item in with_prior["returns"])

    restarted, _ = log.append(state, 250.0, "budget.configured", BUDGET, DEFAULT)
    assert restarted["lane-b"].curated == 208.0


def test_warm_returns_none_when_newest_run_failed() -> None:
    ok = Run(id="run-1", wait=None, role="owner", about="lane-a", outcome="ok", session="s-1", finished=100.0)
    bad = Run(id="run-2", wait=None, role="owner", about="lane-a", outcome="failed", session="s-2", finished=110.0)
    assert warm(State().put(ok, bad), "lane-a", 120.0) is None
    assert warm(State().put(ok), "lane-a", 120.0) == "s-1"


async def test_curated_brief_fresh_restart_and_context_meter(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "ALIVE", 0.05)
    lines = MAC.read_bytes().splitlines(keepends=True)
    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, b"".join(lines[:2]))
    living = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="lane-a", stream=str(path))
    first = Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": 0})
    k1, _, d1 = await run.follow("1.0", first, State().put(living))
    assert k1 == "run.alive" and d1["context"] == 2 + 11460 + 8310
    with path.open("ab") as out:
        out.write(b"".join(lines[2:]) + run.EXIT.encode() + b"0}\n")
    second = Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": d1["offset"]})
    k2, _, d2 = await run.follow("1.1", second, State().put(living))
    assert k2 == "run.ended" and d2["context"] == 2 + 19770 + 81

    prior = Run(
        id="run-1",
        wait=None,
        role="owner",
        about="lane-a",
        outcome="ok",
        session="s-1",
        started=90.0,
        finished=100.0,
        context=84213,
    )
    lane = Lane(id="lane-a", wait=until("run-9"), channel="C1", brief="Goal: ship", curated=95.0)
    state = State().put(lane, prior)
    assert warm(state, "lane-a", 110.0, since=lane.curated) is None
    assert warm(state, "lane-a", 110.0, since=80.0) == "s-1"
    wake = {"run": "run-1", "role": "owner", "about": "lane-a", "events": []}
    resumed = json.loads(run.prompt(state, wake, resumed=True))
    posting = config.text("voice/turn.md").strip()
    assert resumed.pop("now") and resumed == {"events": [], "posting": posting, "session": {"context": 84213}}
    assert "posting" not in json.loads(run.prompt(state, wake | {"role": "builder"}, resumed=True))
    assert json.loads(run.prompt(state, wake | {"role": "side"}, resumed=True))["posting"] == posting
    restarted = json.loads(run.prompt(state, wake, resumed=False))
    assert restarted["projection"]["brief"] == "Goal: ship" and "brief" not in restarted["projection"]["subject"]
    bare = state.put(Lane(id="lane-b", wait=until("run-9"), channel="C1"))
    empty = json.loads(run.prompt(bare, {"run": "run-1", "role": "owner", "about": "lane-b", "events": []}))
    assert "brief" not in empty["projection"]


async def test_only_root_coordinator_gets_advisor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pin_claude_owner(monkeypatch)
    monkeypatch.setattr(run, "HOME", tmp_path)
    seen: list[list[str]] = []
    monkeypatch.setattr(run, "detach", lambda argv, *a, **kw: (seen.append(argv), 7)[1])
    root_default = Lane(id="lane-root", wait=until("run-1"), channel="C1")
    root_opus = Lane(id="lane-opus", wait=until("run-2"), channel="C1", model="opus")
    child = Lane(id="lane-child", wait=until("run-3"), channel="C1", model="fable", parent="lane-root")
    state = State().put(root_default, root_opus, child)
    for idx, lid in enumerate(("lane-root", "lane-opus", "lane-child"), 1):
        r = Run(id=f"run-{idx}", wait=Wait(deadline=1.0), role="owner", about=lid, lane=lid)
        eff = Effect("run.start", {"run": r.id, "role": "owner", "about": lid, "lane": lid})
        assert (await run.start(f"{idx}.0", eff, state.put(r)))[0] == "run.started"
    assert seen[0][seen[0].index("--advisor") + 1] == "fable"
    assert seen[1][seen[1].index("--advisor") + 1] == "opus"
    assert "--advisor" not in seen[2]


def test_a_warm_wake_gets_one_short_line_per_changed_subject_and_reads_the_rest_with_show() -> None:
    lane_old = Lane(
        id="lane-a",
        wait=until("run-1"),
        channel="C1",
        run="run-1",
        pending=(1,),
        held=(2,),
        asks=frozenset({"ask-1"}),
        context="o/r:ctx/proj",
        indexed="c1",
        brief="Phase one",
    )
    ask_keep = Ask(id="ask-1", wait=until("run-1"), words="keep me", source="C1/1", lane="lane-a")
    ask_edit = Ask(id="ask-2", wait=until("run-1"), words="edit me", source="C1/2", lane="lane-a")
    dec_drop = Decision(id="dec-1", wait=Wait(deadline=10.0), ask="ask-1", lane="lane-a", doc=ASKED)
    task_done = Task(id="task-1", wait=until("run-10"), ask="ask-1", lane="lane-a", brief="finish it")
    task_live = Task(id="task-2", wait=until("run-11"), ask="ask-1", lane="lane-a", brief="still going")
    run_done = Run(id="run-10", wait=Wait(deadline=20.0), role="builder", about="task-1", lane="lane-a", dollars=0.1)
    run_live = Run(id="run-11", wait=Wait(deadline=20.0), role="builder", about="task-2", lane="lane-a", dollars=0.2)
    ruling_old = Ruling(id="ruling-1", wait=None, words="old rule", scope="lane-a", at=1.0)
    rec_old = Record(
        id="proj/RL001",
        wait=None,
        kind="ruling",
        path="ctx/proj/rulings/RL001.md",
        title="Old",
        status="open",
        lane="lane-a",
        commit="c1",
        repo="o/r",
    )
    before_state = State().put(
        lane_old, ask_keep, ask_edit, dec_drop, task_done, task_live, run_done, run_live, ruling_old, rec_old
    )
    before = run.projection(before_state, "lane-a")

    lane_new = replace(
        lane_old,
        wait=until("run-9"),
        run="run-9",
        pending=(7,),
        held=(),
        asks=frozenset(),
        model="fable",
        indexed="c2",
        brief="Phase two",
    )
    ask_keep_new = replace(ask_keep, wait=until("run-9"))
    ask_edit_new = replace(ask_edit, wait=until("run-9"), title="Edited title")
    dec_drop_closed = replace(dec_drop, wait=None, answer="a")
    dec_added = Decision(id="dec-2", wait=Wait(deadline=30.0), ask="ask-1", lane="lane-a", doc=ASKED)
    task_done_new = replace(task_done, wait=None, outcome="ok")
    task_added = Task(id="task-3", wait=until("run-12"), ask="ask-2", lane="lane-a", role="research", brief="look up")
    run_owner = Run(id="run-1", wait=None, role="owner", about="lane-a", outcome="ok", started=10.0, finished=20.0)
    run_done_new = replace(run_done, wait=None, outcome="ok", finished=50.0, result="done", dollars=0.9)
    run_live_new = replace(run_live, wait=Wait(deadline=40.0), dollars=1.5)
    run_added = Run(id="run-12", wait=Wait(deadline=40.0), role="research", about="task-3", lane="lane-a", dollars=0.05)
    ruling_new = Ruling(id="ruling-2", wait=None, words="new rule", scope="ask-1", at=2.0, supersedes="ruling-1")
    rec_new = Record(
        id="proj/RL002",
        wait=None,
        kind="ruling",
        path="ctx/proj/rulings/RL002.md",
        title="New",
        status="open",
        lane="lane-a",
        commit="c2",
        repo="o/r",
    )
    budget = Budget(id=BUDGET, wait=None, ceilings={"0": 1.0, "1": 1.0, "2": 1.0}, meta=0.15, zone="UTC")
    after_state = before_state.drop("ruling-1").put(
        budget,
        lane_new,
        ask_keep_new,
        ask_edit_new,
        dec_drop_closed,
        dec_added,
        task_done_new,
        task_added,
        run_owner,
        run_done_new,
        run_live_new,
        run_added,
        ruling_new,
        rec_new,
    )
    after = run.projection(after_state, "lane-a")
    assert after["returns"] == [{"task": "task-1", "run": "run-10", "outcome": "ok", "result": "done"}]

    delta = run.projection_diff(before, after)
    assert "returns" not in delta and delta["caps"] == "changed"
    assert delta["brief"] == "changed"
    assert delta["open"][0] == {"id": "ask-1", "kind": "ask", "status": "waiting on you", "words": "keep me"}
    assert delta["open"][1] == {
        "id": "ask-2",
        "kind": "ask",
        "status": "working",
        "title": "Edited title",
        "words": "edit me",
    }
    assert delta["open"][2] == {"id": "dec-2", "kind": "decision", "title": "Which?"}
    assert [row["id"] for row in delta["open"]] == ["ask-1", "ask-2", "dec-2", "dec-1"]
    assert delta["open"][-1] == {"id": "dec-1", "removed": True}
    assert delta["tasks"] == [
        {"id": "task-1", "role": "builder", "title": "finish it", "outcome": "ok"},
        {"id": "task-3", "role": "research", "title": "look up"},
    ]
    assert delta["runs"] == [{"id": "run-12", "role": "research"}, {"id": "run-10", "removed": True}]
    assert delta["rulings"] == [
        {"id": "ruling-2", "words": "new rule", "supersedes": "ruling-1"},
        {"id": "ruling-1", "removed": True},
    ]
    assert len(json.dumps(delta)) < len(json.dumps(after, default=sorted)) / 2

    cleared = run.projection(after_state.put(replace(lane_new, brief="")), "lane-a")
    clear_delta = run.projection_diff(after, cleared)
    assert clear_delta["brief"] is None


def test_cold_projection_with_pr_change_and_finished_tasks_stays_small() -> None:
    brief = "Goal: shrink cold wakes\n" + ("background detail " * 1000)
    lane = Lane(id="lane-a", wait=until("run-9"), channel="C1", brief=brief)
    ask = Ask(id="ask-1", wait=until("run-9"), words="land the PR", source="C1/1", lane="lane-a")
    pr = Change(
        id="o/r#42",
        wait=Wait(deadline=100.0),
        repo="o/r",
        number=42,
        ask="ask-1",
        lane="lane-a",
        head="deadbeef",
        active=10.0,
        title="Shrink cold wake",
        body="x" * 20_000,
        status="open",
        base="main",
        files=tuple(f"pkg/mod_{i}.py" for i in range(100)),
        comments=tuple(f"bot comment {i}: " + ("y" * 500) for i in range(30)),
        checks={"ci": "success", "lint": "success", "typecheck": "success"},
        reviewed=tuple({"author": "alice", "body": "z" * 400} for _ in range(20)),
        ready=True,
        verdict="green",
        heard=frozenset(f"c-{i}" for i in range(50)),
    )
    budget = Budget(id=BUDGET, wait=None, ceilings={"0": 1.0, "1": 1.0, "2": 1.0}, meta=0.15, zone="UTC")
    owner = Run(id="run-100", wait=None, role="owner", about="lane-a", outcome="ok", started=500.0, finished=510.0)
    history = [
        item
        for i in range(1, 61)
        for item in (
            Task(id=f"task-{i}", wait=None, ask="ask-1", lane="lane-a", brief=f"old work {i}", outcome="ok"),
            Run(
                id=f"run-{i}",
                wait=None,
                role="builder",
                about=f"task-{i}",
                lane="lane-a",
                outcome="ok",
                started=float(i),
                finished=float(i) + 1.0,
                result="r" * 200,
            ),
        )
    ]
    stopped_task = Task(id="task-61", wait=None, ask="ask-1", lane="lane-a", brief="cancelled", outcome="stopped")
    stopped_run = Run(
        id="run-61", wait=None, role="builder", about="task-61", lane="lane-a", outcome="stopped", finished=520.0
    )
    open_task = Task(id="task-62", wait=until("run-62"), ask="ask-1", lane="lane-a", brief="keep going")
    open_run = Run(id="run-62", wait=Wait(deadline=600.0), role="builder", about="task-62", lane="lane-a")
    done_task = Task(id="task-63", wait=None, ask="ask-1", lane="lane-a", brief="just finished", outcome="ok")
    done_run = Run(
        id="run-63",
        wait=None,
        role="research",
        about="task-63",
        lane="lane-a",
        outcome="ok",
        finished=530.0,
        result="ready to merge",
    )
    failed_task = Task(id="task-64", wait=None, ask="ask-1", lane="lane-a", brief="flaked", outcome="failed")
    failed_run = Run(
        id="run-64", wait=None, role="builder", about="task-64", lane="lane-a", outcome="failed", finished=535.0
    )
    state = State().put(
        budget,
        lane,
        ask,
        pr,
        owner,
        *history,
        stopped_task,
        stopped_run,
        open_task,
        open_run,
        done_task,
        done_run,
        failed_task,
        failed_run,
    )

    proj = run.projection(state, "lane-a")
    assert proj["brief"] == brief and "brief" not in proj["subject"]
    pr_row = next(row for row in proj["open"] if row["id"] == "o/r#42")
    assert pr_row == {
        "id": "o/r#42",
        "kind": "change",
        "status": "open",
        "title": "Shrink cold wake",
        "head": "deadbeef",
        "ready": True,
        "checks": "green",
    }
    assert not ({"body", "files", "comments", "heard", "prs", "reviewed"} & pr_row.keys())
    assert [t["id"] for t in proj["tasks"]] == ["task-62", "task-63", "task-64"]
    assert proj["returns"] == [{"task": "task-63", "run": "run-63", "outcome": "ok", "result": "ready to merge"}]

    raw = json.dumps(proj, default=sorted)
    assert raw.count("Goal: shrink cold wakes") == 1
    assert len(raw) - len(brief) < 2_500

    task_proj = run.projection(state, "task-62")
    assert task_proj["subject"]["brief"] == "keep going" and task_proj["brief"] == brief
    assert all("brief" not in item for item in task_proj["lineage"] if item["id"] == "lane-a")


def test_cold_projection_keeps_everything_coordinator_needs_for_next_step() -> None:
    budget = Budget(
        id=BUDGET,
        wait=None,
        ceilings={"0": 1.0, "1": 1.0, "2": 1.0},
        meta=0.15,
        zone="UTC",
    )
    lane = Lane(id="lane-a", wait=until("run-9"), channel="C1", brief="Ship v2", context="o/r:ctx/proj", indexed="c1")
    ask_stalled = Ask(
        id="ask-1",
        wait=until("run-9"),
        title="Fix auth",
        words="auth is broken",
        source="C1/1",
        lane="lane-a",
    )
    post_sent = Post(
        id="post-1",
        wait=None,
        about="ask-1",
        channel="C1",
        doc={"blocks": [{"kind": "text", "text": "patching token now"}]},
        at=10.0,
        ref="C1/2",
    )
    post_ret = Post(
        id="post-2",
        wait=None,
        about="ask-1",
        channel="C1",
        doc={"blocks": [{"kind": "text", "text": "draft"}]},
        at=12.0,
        returned=("say what changed",),
    )
    ask_ok = Ask(id="ask-2", wait=until("run-9"), words="check CI", source="C1/3", lane="lane-a")
    pr = Change(
        id="o/r#7",
        wait=Wait(deadline=100.0),
        repo="o/r",
        number=7,
        ask="ask-2",
        lane="lane-a",
        head="abc1234",
        active=10.0,
        title="Add tests",
        status="open",
        ready=False,
        checks={"ci": "failure"},
    )
    approval = Approval(id="o/r#7@abc1234", wait=OWNER, ask="ask-2", lane="lane-a", doc={"blocks": []}, change="o/r#7")
    decision = Decision(id="dec-1", wait=OWNER, ask="ask-1", lane="lane-a", doc=ASKED)
    deviation = Record(
        id="proj/DV001",
        wait=OWNER,
        kind="deviation",
        path="ctx/proj/deviations/DV001.md",
        title="Scope drifted",
        status="open",
        lane="lane-a",
        commit="c1",
        repo="o/r",
    )
    ruling = Ruling(id="ruling-1", wait=None, words="keep it small", scope="lane-a", at=5.0)
    owner = Run(id="run-1", wait=None, role="owner", about="lane-a", outcome="ok", started=20.0, finished=25.0)
    task_open = Task(id="task-1", wait=until("run-2"), ask="ask-1", lane="lane-a", title="Patch token", brief="patch")
    run_open = Run(
        id="run-2",
        wait=Wait(deadline=90.0),
        role="builder",
        about="task-1",
        lane="lane-a",
        started=30.0,
        progress="editing",
    )
    task_done = Task(
        id="task-2",
        wait=None,
        ask="ask-2",
        lane="lane-a",
        role="research",
        title="Read logs",
        brief="read",
        outcome="ok",
    )
    run_done = Run(
        id="run-3",
        wait=None,
        role="research",
        about="task-2",
        lane="lane-a",
        outcome="ok",
        started=26.0,
        finished=35.0,
        result="flake in auth",
    )
    task_old = Task(id="task-0", wait=None, ask="ask-1", lane="lane-a", title="Old work", brief="old", outcome="ok")
    run_old = Run(
        id="run-0",
        wait=None,
        role="builder",
        about="task-0",
        lane="lane-a",
        outcome="ok",
        started=1.0,
        finished=15.0,
        result="done long ago",
    )
    state = State().put(
        budget,
        lane,
        ask_stalled,
        post_sent,
        post_ret,
        ask_ok,
        pr,
        approval,
        decision,
        deviation,
        ruling,
        owner,
        task_open,
        run_open,
        task_done,
        run_done,
        task_old,
        run_old,
    )

    proj = run.projection(state, "lane-a")
    by_id = {row["id"]: row for row in proj["open"]}
    assert by_id["ask-1"]["kind"] == "ask"
    assert by_id["ask-1"]["title"] == "Fix auth" and by_id["ask-1"]["words"] == "auth is broken"
    assert "stalled" not in by_id["ask-1"]
    assert [row["task"] for row in by_id["ask-1"]["running"]] == ["task-1"]
    assert by_id["ask-1"]["last_told"]["post"] == "post-1"
    assert by_id["ask-1"]["last_told"]["summary"] == "patching token now"
    assert by_id["ask-2"] == {
        "id": "ask-2",
        "kind": "ask",
        "status": "waiting on you",
        "words": "check CI",
        "running": [],
        "last_told": None,
    }
    assert by_id["o/r#7"] == {
        "id": "o/r#7",
        "kind": "change",
        "status": "open",
        "title": "Add tests",
        "head": "abc1234",
        "ready": False,
        "checks": "red",
    }
    assert by_id["o/r#7@abc1234"] == {"id": "o/r#7@abc1234", "kind": "approval", "title": "Add tests"}
    assert by_id["dec-1"] == {"id": "dec-1", "kind": "decision", "title": "Which?"}
    assert by_id["proj/DV001"] == {"id": "proj/DV001", "kind": "record", "status": "open", "title": "Scope drifted"}
    assert [t["id"] for t in proj["tasks"]] == ["task-1", "task-2"]
    assert [r["id"] for r in proj["runs"]] == ["run-2"]
    assert proj["returns"] == [{"task": "task-2", "run": "run-3", "outcome": "ok", "result": "flake in auth"}]
    assert [r["words"] for r in proj["rulings"]] == ["keep it small"]
    assert proj["brief"] == "Ship v2" and "brief" not in proj["subject"]
    assert proj["context"] == ["proj/DV001 [deviation open] Scope drifted"]
    assert "caps" in proj

    green_pr = replace(pr, head="def5678", ready=True, checks={"ci": "success"}, verdict="green")
    delta = run.projection_diff(proj, run.projection(state.put(green_pr), "lane-a"))
    assert delta["open"] == [
        {
            "id": "o/r#7",
            "kind": "change",
            "status": "open",
            "title": "Add tests",
            "head": "def5678",
            "ready": True,
            "checks": "green",
        }
    ]


async def test_quiet_wake_with_only_bookkeeping_changes_sends_no_changed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    seen: list[tuple[list[str], bytes]] = []
    monkeypatch.setattr(run, "detach", lambda argv, stream, body, *a, **kw: (seen.append((argv, body)), 7)[1])
    log, state = Log(tmp_path / "log.db"), State()
    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a"}),
    ):
        state, outbox = log.append(state, time.time(), kind, subject, data)
    state, _ = log.append(state, time.time(), "task", "ask-2", {"brief": "watch", "role": "research"})
    task_id, task_run = f"task-{state.seq}", f"run-{state.seq}"
    [first] = [effect for _, effect in outbox if effect.kind == "run.start"]
    kind, subject, started = await run.start("3.0", first, state)
    assert kind == "run.started"
    state, _ = log.append(state, time.time(), kind, subject, started)
    state, _ = log.append(state, time.time(), "run.alive", task_run, {"dollars": 2.5, "offset": 10})
    state, _ = log.append(
        state, time.time(), "run.ended", "run-3", {"outcome": "ok", "session": "s-warm", "context": 1234}
    )
    state = state.put(replace(state["lane-a"], held=(state.seq,)))
    state, outbox = log.append(
        state, time.time(), "cci.record", "cci:ccu", {"kind": "report", "text": "b", "seq": 1, "to": ["lane-a"]}
    )
    [second] = [effect for _, effect in outbox if effect.kind == "run.start"]
    seen.clear()
    assert (await run.start("8.0", second, state))[0] == "run.started"
    argv, raw = seen[0]
    payload = json.loads(raw)
    assert argv[-3:] == ["resume", "s-warm", "-"]
    assert "projection" not in payload and "changed" not in payload
    assert payload["session"] == {"context": 1234}
    assert state[task_id].open and state[task_run].dollars == 2.5


async def test_ruling_added_superseded_and_removed_shows_only_in_its_lanes_diff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    seen: list[tuple[list[str], bytes]] = []
    monkeypatch.setattr(run, "detach", lambda argv, stream, body, *a, **kw: (seen.append((argv, body)), 7)[1])
    log, state = Log(tmp_path / "log.db"), State()
    state, _ = log.append(state, time.time(), "budget.configured", BUDGET, DEFAULT)
    state, _ = log.append(state, time.time(), "lane.configured", "lane-a", {"channel": "C1", "context": "o/r:ctx/proj"})
    state, _ = log.append(state, time.time(), "lane.configured", "lane-b", {"channel": "C2"})
    state, _ = log.append(state, time.time(), "lane.configured", "lane-idle", {"channel": "C3"})

    asks: dict[str, str] = {}
    for idx, lane_id in enumerate(("lane-a", "lane-b"), 1):
        state, outbox = log.append(state, time.time(), "lane.asked", lane_id, {"text": f"work {lane_id}"})
        asks[lane_id] = f"ask-{state.seq}"
        [start_eff] = [e for _, e in outbox if e.kind == "run.start"]
        state, _ = log.append(
            state, time.time(), "task", asks[lane_id], {"brief": f"open {lane_id}", "role": "research"}
        )
        kind, subj, started = await run.start(f"init-{idx}.0", start_eff, state)
        state, _ = log.append(state, time.time(), kind, subj, started)
        state, _ = log.append(
            state, time.time(), "run.ended", start_eff.data["run"], {"outcome": "ok", "session": f"s-{lane_id}"}
        )

    async def wake_both(seq_num: int) -> dict[str, tuple[list[str], dict[str, Any]]]:
        nonlocal state
        state, outbox = log.append(
            state,
            time.time(),
            "cci.record",
            "cci:ccu",
            {"kind": "report", "text": f"wake {seq_num}", "seq": seq_num, "to": ["lane-a", "lane-b"]},
        )
        out: dict[str, tuple[list[str], dict[str, Any]]] = {}
        for i, eff in enumerate(e for _, e in outbox if e.kind == "run.start"):
            seen.clear()
            k, s, data = await run.start(f"w{seq_num}.{i}", eff, state)
            assert k == "run.started"
            out[eff.data["lane"]] = (seen[0][0], json.loads(seen[0][1]))
            state, _ = log.append(state, time.time(), k, s, data)
            state, _ = log.append(
                state,
                time.time(),
                "run.ended",
                eff.data["run"],
                {"outcome": "ok", "session": f"s-{eff.data['lane']}"},
            )
        return out

    state, _ = log.append(state, time.time(), "ruling", "lane-a", {"words": "Hold all deploys"})
    r_lane = f"ruling-{state.seq}"
    state, _ = log.append(state, time.time(), "ruling", asks["lane-a"], {"words": "Keep feature flag"})
    r_ask = f"ruling-{state.seq}"
    rec1 = {
        "id": "proj/RL001",
        "project": "proj",
        "kind": "ruling",
        "path": "ctx/proj/rulings/RL001.md",
        "title": "Use WAL",
        "status": "open",
        "words": "Use WAL",
        "lane": "lane-a",
    }
    state, _ = log.append(
        state,
        time.time(),
        "context.indexed",
        "o/r",
        {"commit": "c1", "base": "ctx/proj", "project": "proj", "lane": "lane-a", "records": [rec1], "removed": []},
    )
    woke1 = await wake_both(1)
    argv_a, body_a = woke1["lane-a"]
    argv_b, body_b = woke1["lane-b"]
    assert argv_a[-3:] == ["resume", "s-lane-a", "-"] and "projection" not in body_a
    assert {r["id"] for r in body_a["changed"]["rulings"]} == {r_lane, r_ask, "ruling-proj/RL001"}
    assert argv_b[-3:] == ["resume", "s-lane-b", "-"] and "projection" not in body_b and "changed" not in body_b

    state, _ = log.append(state, time.time(), "ruling", "lane-a", {"words": "Deploys allowed", "supersedes": r_lane})
    r_sup = f"ruling-{state.seq}"
    rec2 = {
        "id": "proj/RL002",
        "project": "proj",
        "kind": "ruling",
        "path": "ctx/proj/rulings/RL002.md",
        "title": "Use MVCC",
        "status": "open",
        "words": "Use MVCC",
        "supersedes": "RL001",
        "lane": "lane-a",
    }
    state, _ = log.append(
        state,
        time.time(),
        "context.indexed",
        "o/r",
        {"commit": "c2", "records": [{**rec1, "status": "superseded"}, rec2], "removed": []},
    )
    woke2 = await wake_both(2)
    _, body_a2 = woke2["lane-a"]
    _, body_b2 = woke2["lane-b"]
    added2 = {r["id"]: r for r in body_a2["changed"]["rulings"] if not r.get("removed")}
    assert set(added2) == {r_sup, "ruling-proj/RL002"}
    assert added2[r_sup]["supersedes"] == r_lane and added2["ruling-proj/RL002"]["supersedes"] == "ruling-proj/RL001"
    assert [r["id"] for r in body_a2["changed"]["rulings"] if r.get("removed")] == [r_lane, "ruling-proj/RL001"]
    assert r_lane in state.subjects
    assert "changed" not in body_b2

    state, _ = log.append(
        state,
        time.time(),
        "context.indexed",
        "o/r",
        {"commit": "c3", "records": [], "removed": ["ctx/proj/rulings/RL002.md"]},
    )
    woke3 = await wake_both(3)
    _, body_a3 = woke3["lane-a"]
    _, body_b3 = woke3["lane-b"]
    assert body_a3["changed"]["rulings"] == [{"id": "ruling-proj/RL002", "removed": True}]
    assert "changed" not in body_b3

    state, _ = log.append(state, time.time(), "ruling", "ci", {"words": "Retry only failed"})
    r_global = f"ruling-{state.seq}"
    assert {r["id"] for r in run.projection(state, "lane-idle")["rulings"]} == {r_global}
    assert r_ask not in {r["id"] for r in run.projection(state, "lane-b")["rulings"]}
    assert r_ask in {r["id"] for r in run.projection(state, "lane-a")["rulings"]}


def test_parent_child_lane_family_rulings_travel_to_coordinators_and_tasks_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()

    parent = Lane(id="lane-parent", wait=until("ask-1"), channel="C1")
    child = Lane(id="lane-child", wait=None, channel="C1", parent="lane-parent")
    grandchild = Lane(id="lane-grandchild", wait=until("ask-4"), channel="C1", parent="lane-child")
    sibling = Lane(id="lane-sibling", wait=until("ask-5"), channel="C1", parent="lane-parent")
    other = Lane(id="lane-other", wait=until("ask-6"), channel="C2")

    ask_parent = Ask(id="ask-1", wait=until("task-1"), words="main work", source="C1/1", lane="lane-parent")
    ask_parent_2 = Ask(id="ask-2", wait=until("task-2"), words="follow-up work", source="C1/2", lane="lane-parent")
    ask_child = Ask(id="ask-3", wait=None, words="sub work", source="ask-3", lane="lane-child", parent="ask-1")
    ask_grandchild = Ask(
        id="ask-4", wait=until("task-4"), words="leaf work", source="ask-4", lane="lane-grandchild", parent="ask-3"
    )
    ask_sibling = Ask(
        id="ask-5", wait=until("task-5"), words="side work", source="ask-5", lane="lane-sibling", parent="ask-1"
    )
    ask_other = Ask(id="ask-6", wait=until("task-6"), words="unrelated", source="C2/1", lane="lane-other")

    task_parent = Task(id="task-1", wait=OWNER, ask="ask-1", lane="lane-parent", brief="parent build")
    task_parent_2 = Task(id="task-2", wait=OWNER, ask="ask-2", lane="lane-parent", brief="follow-up")
    task_child = Task(id="task-3", wait=OWNER, ask="ask-3", lane="lane-child", brief="child build")
    task_grandchild = Task(id="task-4", wait=OWNER, ask="ask-4", lane="lane-grandchild", brief="leaf build")
    task_sibling = Task(id="task-5", wait=OWNER, ask="ask-5", lane="lane-sibling", brief="side build")
    task_other = Task(id="task-6", wait=OWNER, ask="ask-6", lane="lane-other", brief="other build")

    run_parent_owner = Run(id="run-10", wait=OWNER, role="owner", about="lane-parent", lane="lane-parent")
    run_parent_task = Run(id="run-11", wait=OWNER, role="builder", about="task-2", lane="lane-parent")
    run_other_task = Run(id="run-12", wait=OWNER, role="builder", about="task-6", lane="lane-other")

    r_global_1 = Ruling(id="ruling-1", wait=None, words="global first", scope="policy", at=1.0)
    r_parent = Ruling(id="ruling-2", wait=None, words="parent choice", scope="lane-parent", at=2.0)
    r_other = Ruling(id="ruling-3", wait=None, words="other choice", scope="lane-other", at=3.0)
    r_child = Ruling(id="ruling-4", wait=None, words="child choice", scope="lane-child", at=4.0)
    r_sibling = Ruling(id="ruling-5", wait=None, words="sibling choice", scope="lane-sibling", at=5.0)
    r_grandchild = Ruling(id="ruling-6", wait=None, words="leaf choice", scope="lane-grandchild", at=6.0)
    r_child_ask = Ruling(id="ruling-7", wait=None, words="child ask choice", scope="ask-3", at=7.0)
    r_global_2 = Ruling(id="ruling-8", wait=None, words="global second", scope="style", at=8.0)

    state = State().put(
        parent,
        child,
        grandchild,
        sibling,
        other,
        ask_parent,
        ask_parent_2,
        ask_child,
        ask_grandchild,
        ask_sibling,
        ask_other,
        task_parent,
        task_parent_2,
        task_child,
        task_grandchild,
        task_sibling,
        task_other,
        run_parent_owner,
        run_parent_task,
        run_other_task,
        r_global_1,
        r_parent,
        r_other,
        r_child,
        r_sibling,
        r_grandchild,
        r_child_ask,
        r_global_2,
    )

    def ruling_ids(about: str) -> list[str]:
        return [r["id"] for r in run.projection(state, about)["rulings"]]

    assert ruling_ids("lane-parent") == [
        "ruling-1",
        "ruling-2",
        "ruling-4",
        "ruling-5",
        "ruling-6",
        "ruling-7",
        "ruling-8",
    ]
    assert ruling_ids("task-1") == [
        "ruling-1",
        "ruling-2",
        "ruling-4",
        "ruling-5",
        "ruling-6",
        "ruling-7",
        "ruling-8",
    ]
    assert ruling_ids("task-2") == [
        "ruling-1",
        "ruling-2",
        "ruling-4",
        "ruling-5",
        "ruling-6",
        "ruling-8",
    ]
    assert ruling_ids("lane-child") == [
        "ruling-1",
        "ruling-2",
        "ruling-4",
        "ruling-6",
        "ruling-7",
        "ruling-8",
    ]
    assert ruling_ids("task-3") == [
        "ruling-1",
        "ruling-2",
        "ruling-4",
        "ruling-6",
        "ruling-7",
        "ruling-8",
    ]
    assert ruling_ids("lane-grandchild") == [
        "ruling-1",
        "ruling-2",
        "ruling-4",
        "ruling-6",
        "ruling-7",
        "ruling-8",
    ]
    assert ruling_ids("task-4") == [
        "ruling-1",
        "ruling-2",
        "ruling-4",
        "ruling-6",
        "ruling-7",
        "ruling-8",
    ]
    assert ruling_ids("lane-sibling") == ["ruling-1", "ruling-2", "ruling-5", "ruling-8"]
    assert ruling_ids("task-5") == ["ruling-1", "ruling-2", "ruling-5", "ruling-8"]
    assert ruling_ids("lane-other") == ["ruling-1", "ruling-3", "ruling-8"]
    assert ruling_ids("task-6") == ["ruling-1", "ruling-3", "ruling-8"]

    owner_body = json.loads(run.prompt(state, {"run": "run-10", "role": "owner", "about": "lane-parent"}))
    task_body = json.loads(run.prompt(state, {"run": "run-11", "role": "builder", "about": "task-2"}))
    other_body = json.loads(run.prompt(state, {"run": "run-12", "role": "builder", "about": "task-6"}))
    assert [r["id"] for r in owner_body["projection"]["rulings"]] == ruling_ids("lane-parent")
    assert [r["id"] for r in task_body["projection"]["rulings"]] == ruling_ids("task-2")
    assert [r["id"] for r in other_body["projection"]["rulings"]] == ruling_ids("task-6")

    before_parent = run.projection(state, "lane-parent")
    before_other = run.projection(state, "lane-other")
    r_child_new = Ruling(id="ruling-9", wait=None, words="new child choice", scope="lane-child", at=9.0)
    updated = state.put(r_child_new)
    assert run.projection_diff(before_parent, run.projection(updated, "lane-parent")) == {
        "rulings": [{"id": "ruling-9", "words": "new child choice"}]
    }
    assert run.projection_diff(before_other, run.projection(updated, "lane-other")) == {}


def test_superseded_event_rulings_are_omitted_from_projections_while_history_and_rl_status_stay_intact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()

    lane_a = Lane(id="lane-a", wait=until("ask-1"), channel="C1", context="o/r:ctx/proj")
    lane_b = Lane(id="lane-b", wait=until("ask-3"), channel="C2")
    ask_a = Ask(id="ask-1", wait=until("task-1"), words="work a", source="C1/1", lane="lane-a")
    ask_closed = Ask(id="ask-2", wait=None, words="done ask", source="C1/2", lane="lane-a")
    ask_b = Ask(id="ask-3", wait=until("task-2"), words="work b", source="C2/1", lane="lane-b")
    task_a = Task(id="task-1", wait=OWNER, ask="ask-1", lane="lane-a", role="implement", brief="implement a")
    task_b = Task(id="task-2", wait=OWNER, ask="ask-3", lane="lane-b", role="builder", brief="build b")
    run_owner_a = Run(id="run-10", wait=OWNER, role="owner", about="lane-a", lane="lane-a")
    run_task_a = Run(id="run-11", wait=OWNER, role="implement", about="task-1", lane="lane-a")
    run_task_b = Run(id="run-12", wait=OWNER, role="builder", about="task-2", lane="lane-b")

    rulings = [
        Ruling(id="ruling-1", wait=None, words="old lane rule", scope="lane-a", at=1.0),
        Ruling(id="ruling-2", wait=None, words="new lane rule", scope="lane-a", at=2.0, supersedes="ruling-1"),
        Ruling(id="ruling-3", wait=None, words="limit 100", scope="limit", at=3.0),
        Ruling(id="ruling-4", wait=None, words="limit 200", scope="limit", at=4.0, supersedes="ruling-3"),
        Ruling(id="ruling-5", wait=None, words="limit 300", scope="limit", at=5.0, supersedes="ruling-4"),
        Ruling(id="ruling-6", wait=None, words="keep retries small", scope="lane-a", at=6.0),
        Ruling(id="ruling-7", wait=None, words="skip gate", scope="lane-a", at=7.0, supersedes="replaces ruling-6"),
        Ruling(id="ruling-8", wait=None, words="no hold", scope="policy", at=8.0, supersedes="earlier verbal hold"),
        Ruling(id="ruling-9", wait=None, words="self ref stays", scope="lane-a", at=9.0, supersedes="ruling-9"),
        Ruling(id="ruling-10", wait=None, words="other lane rule", scope="lane-b", at=10.0),
        Ruling(id="ruling-11", wait=None, words="retired via ask", scope="lane-a", at=11.0),
        Ruling(id="ruling-12", wait=None, words="closed ask override", scope="ask-2", at=12.0, supersedes="ruling-11"),
        Ruling(id="ruling-13", wait=None, words="replaced by RL", scope="lane-a", at=13.0),
    ]
    state = State().put(
        lane_a, lane_b, ask_a, ask_closed, ask_b, task_a, task_b, run_owner_a, run_task_a, run_task_b, *rulings
    )

    rl1 = {
        "id": "proj/RL001",
        "project": "proj",
        "kind": "ruling",
        "path": "ctx/proj/rulings/RL001.md",
        "title": "RL one",
        "status": "open",
        "words": "RL one",
        "lane": "lane-a",
    }
    rl2 = {
        "id": "proj/RL002",
        "project": "proj",
        "kind": "ruling",
        "path": "ctx/proj/rulings/RL002.md",
        "title": "RL two",
        "status": "open",
        "words": "RL two",
        "supersedes": "RL001",
        "lane": "lane-a",
    }
    rl3 = {
        "id": "proj/RL003",
        "project": "proj",
        "kind": "ruling",
        "path": "ctx/proj/rulings/RL003.md",
        "title": "RL three",
        "status": "open",
        "words": "RL three",
        "supersedes": "ruling-13",
        "lane": "lane-a",
    }
    state, _ = reduce.reduce(
        state, Event(14, 14.0, "context.indexed", "o/r", {"commit": "c1", "records": [rl1, rl2, rl3], "removed": []})
    )

    want_a = [
        "ruling-2",
        "ruling-5",
        "ruling-6",
        "ruling-7",
        "ruling-8",
        "ruling-9",
        "ruling-proj/RL001",
        "ruling-proj/RL002",
        "ruling-proj/RL003",
    ]
    want_b = ["ruling-5", "ruling-8", "ruling-10"]
    assert [r["id"] for r in run.projection(state, "lane-a")["rulings"]] == want_a
    assert [r["id"] for r in run.projection(state, "task-1")["rulings"]] == want_a
    assert [r["id"] for r in run.projection(state, "lane-b")["rulings"]] == want_b
    assert [r["id"] for r in run.projection(state, "task-2")["rulings"]] == want_b

    owner_body = json.loads(run.prompt(state, {"run": "run-10", "role": "owner", "about": "lane-a"}))
    task_a_body = json.loads(run.prompt(state, {"run": "run-11", "role": "implement", "about": "task-1"}))
    task_b_body = json.loads(run.prompt(state, {"run": "run-12", "role": "builder", "about": "task-2"}))
    assert [r["id"] for r in owner_body["projection"]["rulings"]] == want_a
    assert [r["id"] for r in task_a_body["projection"]["rulings"]] == want_a
    assert [r["id"] for r in task_b_body["projection"]["rulings"]] == want_b

    for old_id in ("ruling-1", "ruling-3", "ruling-4", "ruling-11", "ruling-13"):
        assert old_id in state.subjects

    before_rl = run.projection(state, "lane-a")
    sup_rl = {"commit": "c2", "records": [{**rl1, "status": "superseded"}], "removed": []}
    state, _ = reduce.reduce(state, Event(15, 15.0, "context.indexed", "o/r", sup_rl))
    assert "ruling-proj/RL001" not in [r["id"] for r in run.projection(state, "lane-a")["rulings"]]
    assert run.projection_diff(before_rl, run.projection(state, "lane-a"))["rulings"] == [
        {"id": "ruling-proj/RL001", "removed": True}
    ]


def test_preexisting_ruling_history_omits_superseded_rulings_across_log_replay_and_consumers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db_path = tmp_path / "log.db"
    log, state = Log(db_path), State()
    state, _ = log.append(state, 1.0, "budget.configured", BUDGET, DEFAULT)
    state, _ = log.append(state, 2.0, "lane.configured", "lane-a", {"channel": "C1"})
    state, _ = log.append(state, 3.0, "ruling", "lane-a", {"words": "v1 direct"})
    r_direct_1 = f"ruling-{state.seq}"
    state, _ = log.append(state, 4.0, "ruling", "lane-a", {"words": "v2 direct", "supersedes": r_direct_1})
    r_direct_2 = f"ruling-{state.seq}"
    state, _ = log.append(state, 5.0, "ruling", "limit", {"words": "chain 1"})
    r_chain_1 = f"ruling-{state.seq}"
    state, _ = log.append(state, 6.0, "ruling", "limit", {"words": "chain 2", "supersedes": r_chain_1})
    r_chain_2 = f"ruling-{state.seq}"
    state, _ = log.append(state, 7.0, "ruling", "limit", {"words": "chain 3", "supersedes": r_chain_2})
    r_chain_3 = f"ruling-{state.seq}"
    state, _ = log.append(state, 8.0, "ruling", "lane-a", {"words": "unrelated active", "supersedes": "informal note"})
    r_unrelated = f"ruling-{state.seq}"
    state, outbox = log.append(state, 9.0, "lane.asked", "lane-a", {"text": "check active rulings"})
    [start_eff] = [e for _, e in outbox if e.kind == "run.start"]
    log.db.close()

    reopened = Log(db_path)
    saved = reopened.replay()
    rebuilt = reopened.replay(rebuild=True)
    sent_proj = reopened.sent()["lane-a"][1]
    want = [r_direct_2, r_chain_3, r_unrelated]
    for candidate in (saved, rebuilt):
        for old_id in (r_direct_1, r_chain_1, r_chain_2):
            assert old_id in candidate.subjects
        assert [r["id"] for r in run.projection(candidate, "lane-a")["rulings"]] == want
        prompted = json.loads(run.prompt(candidate, start_eff.data))
        assert [r["id"] for r in prompted["projection"]["rulings"]] == want
    assert [r["id"] for r in sent_proj["rulings"]] == want

    before = run.projection(saved, "lane-a")
    after_state, _ = reopened.append(saved, 10.0, "ruling", "limit", {"words": "chain 4", "supersedes": r_chain_3})
    r_chain_4 = f"ruling-{after_state.seq}"
    reopened.db.close()
    assert [r["id"] for r in run.projection(after_state, "lane-a")["rulings"]] == [r_direct_2, r_unrelated, r_chain_4]
    assert run.projection_diff(before, run.projection(after_state, "lane-a")) == {
        "rulings": [
            {"id": r_chain_4, "words": "chain 4", "supersedes": r_chain_3},
            {"id": r_chain_3, "removed": True},
        ]
    }
    assert r_chain_3 in after_state.subjects


async def test_a_restart_forgets_the_sent_projection_and_starts_fresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    seen: list[tuple[list[str], bytes]] = []
    monkeypatch.setattr(run, "detach", lambda argv, stream, body, *a, **kw: (seen.append((argv, body)), 7)[1])
    log, state = Log(tmp_path / "log.db"), State()
    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a"}),
    ):
        state, outbox = log.append(state, time.time(), kind, subject, data)
    [first] = [e for _, e in outbox if e.kind == "run.start"]
    state, _ = log.append(state, time.time(), "task", "ask-2", {"brief": "work", "role": "research"})
    kind, subj, started = await run.start("3.0", first, state)
    assert kind == "run.started"
    assert run.SENT["lane-a"][0] == first.data["run"]
    state, _ = log.append(state, time.time(), kind, subj, started)
    state, _ = log.append(state, time.time(), "run.ended", first.data["run"], {"outcome": "ok", "session": "s-warm"})
    run.SENT.clear()

    state, outbox = log.append(
        state, time.time(), "cci.record", "cci:ccu", {"kind": "report", "text": "ping", "seq": 1, "to": ["lane-a"]}
    )
    assert isinstance(state["cci:ccu"], intake.Follower)
    [second] = [e for _, e in outbox if e.kind == "run.start"]
    seen.clear()
    kind2, subj2, started2 = await run.start("7.0", second, state)
    assert kind2 == "run.started"
    argv, raw = seen[0]
    payload = json.loads(raw)
    assert "resume" not in argv and argv[-1] == "-"
    assert payload["projection"]["subject"]["id"] == "lane-a"
    assert "changed" not in payload and "session" not in payload
    assert run.SENT["lane-a"][0] == second.data["run"]

    state, _ = log.append(state, time.time(), kind2, subj2, started2)
    state, _ = log.append(state, time.time(), "run.ended", second.data["run"], {"outcome": "ok", "session": "s-fresh"})
    state, outbox = log.append(
        state, time.time(), "cci.record", "cci:ccu", {"kind": "report", "text": "again", "seq": 2, "to": ["lane-a"]}
    )
    [third] = [e for _, e in outbox if e.kind == "run.start"]
    seen.clear()
    assert (await run.start("10.0", third, state))[0] == "run.started"
    argv3, raw3 = seen[0]
    payload3 = json.loads(raw3)
    assert argv3[-3:] == ["resume", "s-fresh", "-"]
    assert "projection" not in payload3 and "changed" not in payload3


def test_a_cold_owner_wake_carries_its_lane_notes_and_a_warm_one_does_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()
    owner = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="lane-a")
    state = State().put(Lane(id="lane-a", wait=OWNER, channel="C1"), owner)
    notes = {"read": "abc123", "text": "# Notes\nwaiting on task-9"}
    wake = {"run": owner.id, "role": "owner", "about": "lane-a"}
    cold = json.loads(run.prompt(state, wake, notes=notes))
    assert cold["notes"] == notes and "projection" in cold
    warm = json.loads(run.prompt(state, wake, resumed=True, notes=notes))
    assert "notes" not in warm and "projection" not in warm


def test_a_daemon_restart_remembers_each_lanes_last_sent_projection_from_the_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "SENT", {})
    log, state = Log(tmp_path / "log.db"), State()
    state, _ = log.append(state, 0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    state, outbox = log.append(state, 0.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a"})
    [first] = [effect.data for _, effect in outbox if effect.kind == "run.start"]
    started, outbox = log.append(state, 0.0, "run.ended", first["run"], {"outcome": "unstarted"})
    [again] = [effect.data for _, effect in outbox if effect.kind == "run.start"]
    assert run.replay_remembering_sent(log) == log.replay()
    assert run.SENT == {"lane-a": (again["run"], run.projection(started, "lane-a"))} and again["run"] != first["run"]


def test_every_lane_turn_shows_each_live_run_with_its_start_and_latest_step_even_when_nothing_changed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    zone = Budget(id=BUDGET, wait=None, ceilings={"0": 100.0}, meta=0.15, zone="America/Los_Angeles", caps=10)
    lane = Lane(id="lane-a", wait=until("run-owner"), channel="C1", run="run-owner")
    defect = Defect(id="defect-1", wait=None, signatures=("reported: a stall",))
    ask = Ask(id="ask-2", wait=until("task-3", "task-4"), words="fix the stall", source="defect-1", lane="lane-a")
    fix = Task(id="task-3", wait=until("run-3"), ask="ask-2", lane="lane-a", role="implement", brief="Fix it")
    suite = Task(id="task-4", wait=until("run-4"), ask="ask-2", lane="lane-a", role="job", brief="Full suite")
    other = Task(id="task-5", wait=until("run-5"), ask="ask-9", lane="lane-b", role="implement", brief="Elsewhere")
    runs = [
        Run(
            id="run-3",
            wait=Wait(deadline=2000.0),
            role="implement",
            about="task-3",
            lane="lane-a",
            host="cursor:bc-1",
            started=1_796_852_172.0,
            progress="run_terminal_cmd: uv run pytest",
        ),
        Run(
            id="run-4",
            wait=Wait(deadline=2000.0),
            role="job",
            about="task-4",
            lane="lane-a",
            host="bx_1",
            started=1_796_848_380.0,
        ),
        Run(
            id="run-5",
            wait=Wait(deadline=2000.0),
            role="implement",
            about="task-5",
            lane="lane-b",
            started=1_796_852_172.0,
        ),
        Run(id="run-owner", wait=Wait(deadline=2000.0), role="owner", about="lane-a", lane="lane-a"),
    ]
    state = State().put(zone, lane, defect, ask, fix, suite, other, *runs)
    assert not reduce.owner_ask(state, ask)
    wake = {"run": "run-owner", "about": "lane-a", "role": "owner", "events": []}

    body = json.loads(run.prompt(state, wake, resumed=True))
    assert body["running"] == [
        {
            "task": "task-3",
            "role": "implement",
            "title": "Fix it",
            "status": "running",
            "run": "run-3",
            "host": "cursor:bc-1",
            "progress": "run_terminal_cmd: uv run pytest",
            "started": "Wed 1:36 PM PST",
        },
        {
            "task": "task-4",
            "role": "job",
            "title": "Full suite",
            "status": "running",
            "run": "run-4",
            "host": "bx_1",
            "started": "Wed 12:33 PM PST",
        },
    ]
    assert json.loads(run.prompt(state, wake))["running"] == body["running"]
    task_turn = {"run": "run-3", "about": "task-3", "role": "implement", "events": []}
    assert "running" not in json.loads(run.prompt(state, task_turn))


def test_cursor_summary_keeps_actions_while_steps_keeps_calls_names_mcp_and_dedupes(tmp_path: Path) -> None:
    def call(name: str, args: Any = None, **extra: Any) -> dict[str, Any]:
        ev: dict[str, Any] = {"type": "cursor.tool_call", "name": name, **extra}
        return ev | ({"args": args} if args is not None else {})

    thought = {"type": "cursor.thinking", "text": "**Refining Branch Name**\n\nWeighing options.\n"}
    assert run.summary(thought) is None
    assert run.summary({"type": "cursor.thinking", "text": "  "}) is None
    assert run.summary({"type": "cursor.assistant", "text": "Checking layout\nsecond line"}) == "Checking layout"

    assert run.summary(call("run_terminal_cmd", {"command": "git status", "description": "Check status"})) == (
        "Check status"
    )
    assert run.summary(call("Shell", {"command": "pytest", "explanation": "Run tests"})) == "Run tests"
    assert (
        run.summary(
            call(
                "mcp",
                {
                    "serverIdentifier": "tracker",
                    "toolName": "read_issue",
                    "args": {"id": "1", "description": "Fetch issue details"},
                },
            )
        )
        == "Fetch issue details"
    )

    assert run.summary(call("read_file", {"path": "app/main.py"})) == "Read app/main.py"
    assert run.summary(call("edit_file", {"path": "app/main.py"})) == "Edit app/main.py"
    assert run.summary(call("write_file", {"path": "app/new.py"})) == "Write app/new.py"
    assert run.summary(call("delete_file", {"path": "app/old.py"})) == "Delete app/old.py"
    assert run.summary(call("grep_search", {"pattern": "TODO", "path": "app"})) == "Grep TODO"
    assert run.summary(call("file_search", {"targetDirectory": "/repo", "globPattern": "tests/*.py"})) == (
        "Glob tests/*.py"
    )
    assert run.summary(call("web_fetch", {"url": "https://example.com/docs"})) == "WebFetch https://example.com/docs"
    assert run.summary(call("web_search", {"searchTerm": "python dataclasses"})) == "WebSearch python dataclasses"

    assert run.summary(call("run_terminal_cmd", {"command": "git status"})) is None
    assert run.summary(call("Shell", {"command": "ls -la"})) is None
    assert (
        run.summary(
            call(
                "mcp",
                {
                    "name": "cursor-github-compare_commits",
                    "serverIdentifier": "cursor-github",
                    "toolName": "compare_commits",
                    "args": {"base": "2fed723", "head": "13579ab"},
                },
            )
        )
        is None
    )
    assert run.summary(call("get_mcp_tools", {"server": "cursor-github", "toolName": "compare_commits"})) is None
    assert run.summary(call("list_dir", {"targetDirectory": "/repo"})) is None
    assert run.summary(call("read_file", {})) is None
    assert run.summary(call("mcp")) is None

    stream = tmp_path / "cursor-steps.jsonl"
    events = [
        {"type": "cursor.thinking", "text": "**Refining Branch Name**"},
        call("get_mcp_tools", {"server": "cursor-github", "toolName": "compare_commits"}, callId="g1"),
        call("get_mcp_tools", {"server": "cursor-github", "toolName": "get_commit"}, callId="g2"),
        call("get_mcp_tools", {"server": "cursor-github", "toolName": "get_file_contents"}, callId="g3"),
        call("get_mcp_tools", {"server": "cursor-github", "toolName": "get_pull_request"}, callId="g4"),
        call("mcp", callId="m1"),
        call(
            "mcp",
            {
                "name": "cursor-github-get_pull_request",
                "providerIdentifier": "cursor-github",
                "serverIdentifier": "cursor-github",
                "toolName": "get_pull_request",
                "args": {"owner": "o", "base": "2fed723", "head": "13579ab"},
            },
            callId="m1",
            result={"success": {"text": "pr details"}},
        ),
        call(
            "mcp",
            {
                "serverIdentifier": "cursor-github",
                "toolName": "get_file_contents",
                "args": {"owner": "o", "repo": "r", "path": "docs/notes/a.md"},
            },
            callId="f1",
            result={"success": {"text": "alpha"}},
        ),
        call(
            "mcp",
            {
                "serverIdentifier": "cursor-github",
                "toolName": "get_file_contents",
                "args": {"owner": "o", "repo": "r", "path": "docs/notes/b.md"},
            },
            callId="f2",
            result={"success": {"text": "beta"}},
        ),
        call(
            "mcp",
            {
                "serverIdentifier": "cursor-github",
                "toolName": "get_file_contents",
                "args": {"owner": "o", "repo": "r", "path": "docs/notes/b.md"},
            },
            callId="f3",
            result={"success": {"text": "beta"}},
        ),
        call("run_terminal_cmd", {"command": "git status"}, callId="s1", result={"success": {"stdout": "clean"}}),
        call("list_dir", {"targetDirectory": "/repo"}, callId="l1", result={"success": {"files": ["a.py"]}}),
        call("read_file", callId="r1"),
        call("read_file", {"path": "a.py"}, callId="r1", result={"success": {"content": "v1"}}),
        call("read_file", {"path": "a.py"}, callId="r2", result={"success": {"content": "v1"}}),
        call("edit_file", {"path": "a.py"}, callId="e1", result={"success": {"content": "ok"}}),
        call("read_file", {"path": "a.py"}, callId="r4", result={"success": {"content": "v2"}}),
        call("mcp", callId="m2"),
        call(
            "mcp",
            {
                "serverIdentifier": "tracker",
                "toolName": "read_issue",
                "args": {"id": "7", "description": "Fetch issue"},
            },
            callId="m2",
            result={"success": {"text": "open"}},
        ),
        call(
            "mcp",
            {
                "serverIdentifier": "tracker",
                "toolName": "read_issue",
                "args": {"id": "7", "description": "Fetch issue"},
            },
            callId="m3",
            result={"success": {"text": "open"}},
        ),
        {"type": "cursor.thinking", "text": "**Planning Next Edit**"},
        call("run_terminal_cmd", {"command": "git diff"}, callId="s2", result={"success": {"stdout": "diff --git"}}),
    ]
    stream.write_text("\n".join(json.dumps(e) for e in events) + "\n")
    rows = run.steps(stream)["steps"]
    assert [(r["id"], r["tool"], r["title"]) for r in rows] == [
        ("g1", "get_mcp_tools", "cursor-github"),
        ("m1", "cursor-github: get_pull_request", "cursor-github: get_pull_request"),
        ("f1", "cursor-github: get_file_contents", "cursor-github: get_file_contents docs/notes/a.md"),
        ("f2", "cursor-github: get_file_contents", "cursor-github: get_file_contents docs/notes/b.md"),
        ("s1", "Shell", "git status"),
        ("l1", "list_dir", "/repo"),
        ("r1", "Read", "a.py"),
        ("e1", "Edit", "a.py"),
        ("r4", "Read", "a.py"),
        ("m2", "tracker: read_issue", "Fetch issue"),
        ("s2", "Shell", "git diff"),
    ]
    by_id = {r["id"]: r for r in rows}
    assert by_id["m1"]["description"] == "cursor-github: get_pull_request"
    assert "arg" not in by_id["m1"] and by_id["m1"]["output"] == "pr details"
    assert by_id["f1"]["description"] == "cursor-github: get_file_contents docs/notes/a.md"
    assert by_id["f2"]["description"] == "cursor-github: get_file_contents docs/notes/b.md"
    assert "arg" not in by_id["f1"] and "arg" not in by_id["f2"] and "f3" not in by_id
    assert by_id["s1"]["ok"] is True and by_id["s1"]["output"] == "clean"
    assert by_id["s2"]["ok"] is True and by_id["s2"]["output"] == "diff --git"
    assert by_id["l1"]["output"] == "a.py"
    assert run.inspect_stream(stream)[4] == "Fetch issue"


def test_coordinator_projection_and_guidance_are_gated_and_show_running_last_told_and_caps(tmp_path: Path) -> None:
    lane = Lane(id="lane-a", wait=until("run-owner"), channel="C1", run="run-owner", rank=2)
    child = Lane(id="lane-child", wait=until("task-2"), channel="C1", parent="lane-a", rank=2)
    ask = Ask(
        id="ask-1",
        wait=until("task-1", "task-cb", "ask-child"),
        words="run spikes",
        source="C1/1.0",
        lane="lane-a",
    )
    ask_child = Ask(
        id="ask-child", wait=until("task-2"), words="sub", source="ask-child", lane="lane-child", parent="ask-1"
    )
    t1 = Task(
        id="task-1",
        wait=until("run-1"),
        ask="ask-1",
        lane="lane-a",
        role="builder",
        brief="Spike A",
        needs={"eta": 1_796_778_000.0},
    )
    t_cb = Task(id="task-cb", wait=Wait(deadline=1_796_779_000.0), ask="ask-1", lane="lane-a", brief="Check back")
    t2 = Task(id="task-2", wait=until("run-2"), ask="ask-child", lane="lane-child", role="implement", brief="Spike B")
    r1 = Run(
        id="run-1",
        wait=Wait(deadline=2000.0),
        role="builder",
        about="task-1",
        lane="lane-a",
        host="m-4",
        started=1_796_774_400.0,
        progress="Bash: ccu box --ref spike/a",
        stepped=1_796_776_200.0,
    )
    r2 = Run(
        id="run-2",
        wait=Wait(deadline=2000.0),
        role="implement",
        about="task-2",
        lane="lane-child",
        host="cursor:bc-1",
        started=1_796_775_000.0,
    )
    ro = Run(
        id="run-owner",
        wait=Wait(deadline=2000.0),
        role="owner",
        about="lane-a",
        lane="lane-a",
        started=1_796_776_000.0,
    )
    p1 = Post(
        id="post-5",
        wait=None,
        about="ask-1",
        channel="C1",
        doc={"blocks": [{"kind": "text", "text": "Spike A is running, landing around 5 PM."}]},
        at=1_796_774_700.0,
        ref="https://acme.slack.com/archives/C1/p5",
        lands=1_796_778_000.0,
    )
    base = Budget(
        id=BUDGET,
        wait=None,
        ceilings={"0": 100.0, "1": 100.0, "2": 100.0},
        meta=0.15,
        zone="America/Los_Angeles",
        caps=10,
    )
    on_prompt = rules_of(command("owner", None, True))
    assert "`caps` in your projection" in on_prompt

    on_state = State().put(base, lane, child, ask, ask_child, t1, t_cb, t2, r1, r2, ro, p1)
    proj = run.projection(on_state, "lane-a")
    assert proj["caps"] == {
        "agents": {"in_use": 1, "cap": 10, "scope": "lane"},
        "jobs": {"in_use": 0, "cap": run.hosts.BOXES, "scope": "shared"},
        "local": {"in_use": 1, "cap": 12, "scope": "machine"},
    }
    [shown] = [item for item in proj["open"] if item["id"] == "ask-1"]
    assert [row["task"] for row in shown["running"]] == ["task-1"]
    assert shown["running"][0]["host"] == "m-4" and shown["running"][0]["progress"] == "Bash: ccu box --ref spike/a"
    assert shown["running"][0]["started"].endswith("PST") and shown["running"][0]["lands"].endswith("PST")
    assert (shown["running"][0]["started"], shown["running"][0]["stepped"]) == ("Tue 4:00 PM PST", "Tue 4:30 PM PST")
    assert shown["last_told"]["post"] == "post-5"
    assert shown["last_told"]["lands"].endswith("PST")

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.state = on_state
    try:
        asked = daemon.answer({"kind": "show", "subject": "ask-1", "data": {"json": True}})
        child_asked = daemon.answer({"kind": "show", "subject": "ask-child", "data": {"json": True}})
    finally:
        daemon.log.db.close()
    assert asked["words"] == "run spikes"
    assert (asked["running"], asked["last_told"]) == (shown["running"], shown["last_told"])
    assert child_asked["running"] == [
        {
            "task": "task-2",
            "role": "implement",
            "title": "Spike B",
            "status": "running",
            "run": "run-2",
            "host": "cursor:bc-1",
            "started": "Tue 4:10 PM PST",
        }
    ]
    assert child_asked["last_told"] is None


async def test_a_remote_host_gets_its_keys_again_before_its_github_app_token_expires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, ...]] = []
    hour = datetime.fromtimestamp(time.time() + 3600, UTC).isoformat()

    async def pushing(*argv: str) -> bytes:
        calls.append(argv)
        return json.dumps({"machine": "m-1", "expires": hour}).encode()

    monkeypatch.setattr(run, "output", pushing)
    monkeypatch.setattr(run, "remote", lambda *verb: list(verb))
    monkeypatch.setattr(run, "KEYS", {})
    monkeypatch.setattr(run, "RENEWING", {})
    task = run.renew("m-1")
    assert task is not None and run.renew("m-1") is None
    await task
    assert run.renew("m-1") is None and calls == [("keys", "push", "m-1")] and run.RENEWING == {}
    run.KEYS["m-1"] = time.time() + run.RENEW - 1
    task = run.renew("m-1")
    assert task is not None
    await task
    assert calls == [("keys", "push", "m-1")] * 2

    soon = datetime.fromtimestamp(time.time() + 10, UTC).isoformat()
    run.pushed("m-1", json.dumps({"machine": "m-1", "expires": soon}).encode())
    assert run.KEYS["m-1"] - time.time() > run.RENEW and run.renew("m-1") is None

    for reply in (RuntimeError("cc-remote keys exited 1: mint failed"), b"[]", b'{"expires": 123}'):

        async def bad(*argv: str, reply: bytes | Exception = reply) -> bytes:
            calls.append(argv)
            if isinstance(reply, Exception):
                raise reply
            return reply

        monkeypatch.setattr(run, "output", bad)
        run.KEYS["m-1"] = 0.0
        task = run.renew("m-1")
        assert task is not None
        await task
        assert run.KEYS["m-1"] - time.time() > run.RENEW and run.renew("m-1") is None

    assert len(calls) == 5 and run.renew(None) is None
    run.pushed("m-2", b'{"machine": "m-2"}')
    assert run.renew("m-2") is None and len(calls) == 5 and run.KEYS["m-2"] == math.inf


async def test_a_hung_key_push_never_blocks_follow_or_probe_and_runs_one_push_per_host(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[tuple[str, ...]] = []
    started, release = asyncio.Event(), asyncio.Event()

    hour = datetime.fromtimestamp(time.time() + 3600, UTC).isoformat()

    async def hung(*argv: str) -> bytes:
        calls.append(argv)
        started.set()
        await release.wait()
        return json.dumps({"machine": "m-1", "expires": hour}).encode()

    async def ok(*args: object) -> tuple[str, str, dict]:
        return "run.alive", "run-1", {}

    monkeypatch.setattr(run, "output", hung)
    monkeypatch.setattr(run, "remote", lambda *verb: list(verb))
    monkeypatch.setattr(run, "KEYS", {})
    monkeypatch.setattr(run, "RENEWING", {})
    monkeypatch.setattr(run.Host, "follow", ok)
    monkeypatch.setattr(run.Host, "probe", ok)
    spool = lambda head: (head, 0, None, None, None, {}, 0, None)  # noqa: E731
    stream, box = tmp_path / "s.jsonl", Run(id="run-1", wait=Wait(deadline=1.0), role="builder", about="a", host="m-2")
    assert await run.BOX_HOST.follow(box, stream, spool({"host": "m-1"}), 0, State()) == ("run.alive", "run-1", {})
    await started.wait()
    assert await run.BOX_HOST.probe(box, stream, spool({"host": "m-1"}), "9.0", State()) == ("run.alive", "run-1", {})
    run.KEYS["m-1"] = 0.0
    assert run.renew("m-1") is None
    assert await run.BOX_HOST.probe(box, stream, spool({}), "9.0", State()) == ("run.alive", "run-1", {})
    await asyncio.sleep(0)
    assert calls == [("keys", "push", "m-1"), ("keys", "push", "m-2")]
    release.set()
    await asyncio.gather(*list(run.RENEWING.values()))
    assert run.RENEWING == {}


async def test_a_timed_out_key_push_kills_its_child_and_backs_off(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pid_file = tmp_path / "push.pid"
    monkeypatch.setattr(run, "remote", lambda *verb: ["sh", "-c", 'echo $$ > "$1"; exec sleep 60', "_", str(pid_file)])
    monkeypatch.setattr(run, "KEYS", {})
    monkeypatch.setattr(run, "RENEWING", {})
    monkeypatch.setattr(run, "RENEW_TIMEOUT", 0.2)
    task = run.renew("m-1")
    assert task is not None
    await task
    pid = int(pid_file.read_text().strip())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
    assert run.RENEWING == {} and run.KEYS["m-1"] - time.time() > run.RENEW


async def test_start_ignores_unparseable_keys_push_output_and_clears_cached_expiry(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    monkeypatch.setenv("FAKE_KEYS", "[1]")
    monkeypatch.setattr(run, "KEYS", {"m-1": time.time() + 7200})
    story = routed()
    story("task", "ask-1", brief="build it")
    effect = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    kind, _, data = await run.start("6.0", effect, story.state)
    assert (kind, data["host"]) == ("run.started", "m-1") and "m-1" not in run.KEYS


def make_remote_config_repo(tmp_path: Path, *, repo_url: str = "https://github.com/acme/mono") -> tuple[Path, Path]:
    def git(*argv: str) -> None:
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *argv], check=True, capture_output=True)

    origin, pusher = tmp_path / "origin.git", tmp_path / "pusher"
    git("init", "--bare", "-b", "dev", str(origin))
    git("clone", str(origin), str(pusher))
    (pusher / "tools" / "cc-remote").mkdir(parents=True)
    (pusher / "tools" / "cc-remote" / "config.yaml").write_text(f"repository: {repo_url}\nref: dev\n")
    (pusher / "tools" / "cc-remote" / "inventory.yaml").write_text("ccx: 0.96.48\ncaptain_hook: 12.122.4\n")
    (pusher / "tools" / "cc-remote" / "payload-url").write_text("#!/bin/sh\necho ok\n")
    (pusher / "tools" / "cc-remote" / "payload-url").chmod(0o755)
    (pusher / "tools" / "artifact.sh").write_text("#!/bin/sh\necho presigned\n")
    (pusher / "tools" / "artifact.sh").chmod(0o755)
    git("-C", str(pusher), "add", ".")
    git("-C", str(pusher), "commit", "-m", "v1")
    git("-C", str(pusher), "push", "-u", "origin", "dev")
    return origin, pusher


async def test_remote_config_refreshes_when_stale_and_swaps_atomically(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def git(*argv: str) -> None:
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *argv], check=True, capture_output=True)

    (gitconfig := tmp_path / "gitconfig").write_text("[fetch]\n\tprune = true\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(gitconfig))
    origin, pusher = make_remote_config_repo(tmp_path)
    clone = tmp_path / "mono"
    git("clone", str(origin), str(clone))
    monkeypatch.setitem(REPOS, "acme/mono", Repo("acme/mono", {}, clone))

    root = run.HOME / "remote-config-dev"
    cfg = root / "tools" / "cc-remote" / "config.yaml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text("repository: https://github.com/acme/mono\nref: dev\n")
    (cfg.parent / "inventory.yaml").write_text("ccx: 0.89.18\n")
    now = 1_800_000_000.0
    os.utime(cfg, (now - 600, now - 600))
    monkeypatch.setattr(run.time, "time", lambda: now)

    bin_dir = fakes.parent / "bin"
    (run.HOME / "config.toml").write_text(
        f'[remote]\ncommand = ["{bin_dir / "cc-remote"}"]\nflags = ["--config", "{cfg}"]\n'
    )
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    story = routed()
    story("task", "ask-1", brief="build it")
    effect = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    kind, _, _ = await run.start("6.0", effect, story.state)
    assert kind == "run.started"
    assert root.is_symlink()
    assert (cfg.parent / "inventory.yaml").read_text() == "ccx: 0.96.48\ncaptain_hook: 12.122.4\n"
    assert (root / "tools" / "artifact.sh").stat().st_mode & 0o111
    assert (cfg.parent / "payload-url").stat().st_mode & 0o111
    refs = subprocess.run(["git", "-C", str(clone), "for-each-ref"], check=True, capture_output=True, text=True).stdout
    assert "refs/ccu/" not in refs
    first_target = root.resolve()

    (pusher / "README.md").write_text("unrelated\n")
    git("-C", str(pusher), "add", "README.md")
    git("-C", str(pusher), "commit", "-m", "readme")
    git("-C", str(pusher), "push", "origin", "dev")
    now += 400.0
    await run.refresh_remote_config()
    assert root.resolve() == first_target

    (pusher / "tools" / "cc-remote" / "inventory.yaml").write_text("ccx: 0.97.0\n")
    git("-C", str(pusher), "add", "tools/cc-remote/inventory.yaml")
    git("-C", str(pusher), "commit", "-m", "v2")
    git("-C", str(pusher), "push", "origin", "dev")
    now += 400.0
    await run.refresh_remote_config()
    second_target = root.resolve()
    assert second_target != first_target
    assert (cfg.parent / "inventory.yaml").read_text() == "ccx: 0.97.0\n"

    (pusher / "tools" / "cc-remote" / "inventory.yaml").write_text("ccx: 0.98.0\n")
    git("-C", str(pusher), "add", "tools/cc-remote/inventory.yaml")
    git("-C", str(pusher), "commit", "-m", "v3")
    git("-C", str(pusher), "push", "origin", "dev")
    now += 400.0
    await run.refresh_remote_config()
    versions = run.HOME / ".remote-config-dev.d"
    kept = [p for p in versions.iterdir() if not p.name.startswith(".") and p.is_dir()]
    assert len(kept) == 2 and root.resolve() in kept
    assert (cfg.parent / "inventory.yaml").read_text() == "ccx: 0.98.0\n"
    assert capsys.readouterr().err == ""


async def test_remote_config_skips_refresh_when_fresh_and_dedupes_concurrent_refreshes(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, _ = make_remote_config_repo(tmp_path)
    clone = tmp_path / "mono"
    subprocess.run(["git", "clone", str(origin), str(clone)], check=True, capture_output=True)
    monkeypatch.setitem(REPOS, "acme/mono", Repo("acme/mono", {}, clone))
    root = run.HOME / "remote-config-dev"
    cfg = root / "tools" / "cc-remote" / "config.yaml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text("repository: https://github.com/acme/mono\nref: dev\n")
    (cfg.parent / "inventory.yaml").write_text("ccx: current\n")
    now = 1_800_000_000.0
    os.utime(cfg, (now - 10, now - 10))
    monkeypatch.setattr(run.time, "time", lambda: now)
    (run.HOME / "config.toml").write_text(f'[remote]\ncommand = ["cc-remote"]\nflags = ["--config", "{cfg}"]\n')

    git_calls: list[tuple[str, ...]] = []
    real_git = context.git

    async def spy_git(repo_dir: Path, *args: str) -> str:
        git_calls.append(args)
        return await real_git(repo_dir, *args)

    monkeypatch.setattr(context, "git", spy_git)
    await run.refresh_remote_config()
    assert git_calls == []
    assert (cfg.parent / "inventory.yaml").read_text() == "ccx: current\n"

    now += 400.0
    await asyncio.gather(run.refresh_remote_config(), run.refresh_remote_config(), run.refresh_remote_config())
    fetches = [a for a in git_calls if a[0] == "fetch"]
    assert len(fetches) == 1 and "--refmap=" in fetches[0] and fetches[0][-1].startswith("+dev:refs/ccu/fetch/")
    assert not any("FETCH_HEAD" in a for a in git_calls)
    assert (cfg.parent / "inventory.yaml").read_text() == "ccx: 0.96.48\ncaptain_hook: 12.122.4\n"

    git_calls.clear()
    now += 10.0
    await run.refresh_remote_config()
    assert git_calls == []


async def test_remote_config_refresh_failure_keeps_old_copy_and_logs(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    clone = tmp_path / "mono"
    subprocess.run(["git", "init", "-q", str(clone)], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(clone), "remote", "add", "origin", str(tmp_path / "missing.git")],
        check=True,
        capture_output=True,
    )
    monkeypatch.setitem(REPOS, "acme/mono", Repo("acme/mono", {}, clone))
    root = run.HOME / "remote-config-dev"
    cfg = root / "tools" / "cc-remote" / "config.yaml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text("repository: https://github.com/acme/mono\nref: dev\n")
    (cfg.parent / "inventory.yaml").write_text("ccx: 0.89.18\n")
    now = 1_800_000_000.0
    os.utime(cfg, (now - 600, now - 600))
    monkeypatch.setattr(run.time, "time", lambda: now)

    bin_dir = fakes.parent / "bin"
    (run.HOME / "config.toml").write_text(
        f'[remote]\ncommand = ["{bin_dir / "cc-remote"}"]\nflags = ["--config", "{cfg}"]\n'
    )
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))
    story = routed()
    story("task", "ask-1", brief="build it")
    effect = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    kind, _, _ = await run.start("6.0", effect, story.state)
    assert kind == "run.started"
    assert (cfg.parent / "inventory.yaml").read_text() == "ccx: 0.89.18\n"
    err = capsys.readouterr().err
    assert "remote config refresh failed" in err and "keeping existing copy: RuntimeError:" in err
    versions = run.HOME / ".remote-config-dev.d"
    assert not [p for p in versions.iterdir() if not p.name.startswith(".")]
    assert not list(versions.glob(".archive-*.tar"))


async def test_remote_config_failed_fetch_backs_off_for_ttl_and_logs_error_type(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    clone = tmp_path / "mono"
    clone.mkdir()
    monkeypatch.setitem(REPOS, "acme/mono", Repo("acme/mono", {}, clone))
    root = run.HOME / "remote-config-dev"
    cfg = root / "tools" / "cc-remote" / "config.yaml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text("repository: https://github.com/acme/mono\nref: dev\n")
    (cfg.parent / "inventory.yaml").write_text("ccx: 0.89.18\n")
    now = 1_800_000_000.0
    os.utime(cfg, (now - 600, now - 600))
    monkeypatch.setattr(run.time, "time", lambda: now)

    bin_dir = fakes.parent / "bin"
    (run.HOME / "config.toml").write_text(
        f'[remote]\ncommand = ["{bin_dir / "cc-remote"}"]\nflags = ["--config", "{cfg}"]\n'
    )
    monkeypatch.setenv("FAKE_STREAM", str(SPRITE))

    fetches: list[tuple[str, ...]] = []

    async def timeout_git(repo_dir: Path, *args: str) -> str:
        fetches.append(args)
        raise TimeoutError()

    monkeypatch.setattr(context, "git", timeout_git)
    story = routed()
    story("task", "ask-1", brief="build one")
    story("task", "ask-1", brief="build two")
    e1 = Effect("run.start", {"run": "run-3", "role": "builder", "about": "task-3", "lane": "lane-a"})
    e2 = Effect("run.start", {"run": "run-4", "role": "builder", "about": "task-4", "lane": "lane-a"})

    kind1, _, _ = await run.start("6.0", e1, story.state)
    assert kind1 == "run.started"
    assert len(fetches) == 1
    assert "TimeoutError:" in capsys.readouterr().err

    now += 10.0
    kind2, _, _ = await run.start("7.0", e2, story.state)
    assert kind2 == "run.started"
    assert len(fetches) == 1
    assert capsys.readouterr().err == ""

    now += 400.0
    await run.refresh_remote_config()
    assert len(fetches) == 2
    assert "TimeoutError:" in capsys.readouterr().err

    marker = root / ".ccu-refreshed"
    marker.write_text("deadbeef\n")
    os.utime(marker, (now - 600, now - 600))
    await run.refresh_remote_config()
    await run.refresh_remote_config()
    assert len(fetches) == 3
    assert "TimeoutError:" in capsys.readouterr().err


async def test_remote_config_skips_paths_outside_home_or_unregistered_repos(
    fakes: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    outside = tmp_path / "user-checkout" / "tools" / "cc-remote" / "config.yaml"
    outside.parent.mkdir(parents=True)
    outside.write_text("repository: https://github.com/acme/mono\nref: dev\n")
    (run.HOME / "config.toml").write_text(f'[remote]\ncommand = ["cc-remote"]\nflags = ["--config", "{outside}"]\n')

    async def boom(*args: Any) -> str:
        raise AssertionError(f"git must not run: {args}")

    monkeypatch.setattr(context, "git", boom)
    await run.refresh_remote_config()
    assert not (tmp_path / "user-checkout").is_symlink()

    cfg = run.HOME / "remote-config-dev" / "tools" / "cc-remote" / "config.yaml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text("repository: https://github.com/unknown/repo\nref: dev\n")
    (run.HOME / "config.toml").write_text(f'[remote]\ncommand = ["cc-remote"]\nflags = ["--config", "{cfg}"]\n')
    await run.refresh_remote_config()
    assert not (run.HOME / "remote-config-dev").is_symlink()


def test_cold_projection_carries_only_ledger_lines_since_last_brief_while_show_keeps_all(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Ship feature", ledger="first decision")
    ask_id = f"ask-{story.state.seq}"
    owner_run = story.state["lane-a"].run
    assert owner_run is not None
    story("task", ask_id, brief="Build PR", ledger="second decision")
    task_id = f"task-{story.state.seq}"

    before_brief = run.projection(story.state, "lane-a")
    assert before_brief["ledger"] == ["first decision", "second decision"]
    assert "ledger" not in before_brief["subject"] and "briefed" not in before_brief["subject"]

    story("lane.configured", "lane-a", brief="Summarized phase 1", fresh=True)
    at_brief = run.projection(story.state, "lane-a")
    assert at_brief["brief"] == "Summarized phase 1"
    assert "ledger" not in at_brief
    assert "first decision" not in json.dumps(at_brief, default=sorted)
    assert "second decision" not in json.dumps(at_brief, default=sorted)

    story("task", ask_id, brief="Follow-up", ledger="third decision")
    after_brief = run.projection(story.state, "lane-a")
    assert after_brief["brief"] == "Summarized phase 1"
    assert after_brief["ledger"] == ["third decision"]
    assert "first decision" not in json.dumps(after_brief, default=sorted)

    task_proj = run.projection(story.state, task_id)
    assert task_proj["ledger"] == ["third decision"]
    assert "first decision" not in json.dumps(task_proj, default=sorted)

    cold = json.loads(
        run.prompt(story.state, {"run": owner_run, "role": "owner", "about": "lane-a", "events": []}, resumed=False)
    )
    assert cold["projection"]["brief"] == "Summarized phase 1"
    assert cold["projection"]["ledger"] == ["third decision"]

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.state = story.state
    try:
        shown = daemon.answer({"kind": "show", "subject": "lane-a"})
    finally:
        daemon.log.db.close()
    assert shown["ledger"] == ("first decision", "second decision", "third decision")
    assert shown["brief"] == "Summarized phase 1"


@pytest.mark.anyio
async def test_superseding_stale_brief_forces_fresh_wake_and_shows_correction_once_without_destroying_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "SENT", {})
    seen: list[tuple[list[str], bytes]] = []
    monkeypatch.setattr(run, "detach", lambda argv, _s, body, *_a, **_kw: (seen.append((argv, body)), 77)[1])
    now = 100.0
    monkeypatch.setattr(run.time, "time", lambda: now)

    log, state = Log(tmp_path / "log.db"), State()
    try:
        for at, kind, subject, data in (
            (10.0, "budget.configured", BUDGET, DEFAULT),
            (11.0, "lane.configured", "lane-a", {"channel": "C1", "ledger": "L1: old"}),
            (12.0, "lane.configured", "lane-a", {"brief": "Stale brief: run serially"}),
            (13.0, "lane.configured", "lane-a", {"ledger": "L2: unsummarized"}),
            (14.0, "lane.asked", "lane-a", {"text": "Ship feature"}),
            (15.0, "run.started", "run-5", {"host": "local", "stream": "/unused"}),
            (16.0, "task", "ask-5", {"brief": "Build PR", "role": "research"}),
            (20.0, "run.ended", "run-5", {"outcome": "ok", "session": "s-stale"}),
        ):
            state, _ = log.append(state, at, kind, subject, data)
        run.SENT["lane-a"] = ("run-5", run.projection(state, "lane-a"))
        assert run.warm(state, "lane-a", now) == "s-stale"

        # Path A: supersede stale brief by clearing it and recording the correction in ledger.
        state, _ = log.append(
            state,
            30.0,
            "lane.configured",
            "lane-a",
            {"brief": "", "fresh": True, "ledger": "Operator: withdrew serial brief; use DAG"},
        )
        state, outbox = log.append(state, 31.0, "run.ended", "run-7", {"outcome": "ok", "result": "done"})
        [turn1] = [e for _, e in outbox if e.kind == "run.start" and e.data["role"] == "owner"]
        assert (await run.start("10.0", turn1, state))[0] == "run.started"
        argv1, body1 = seen[-1]
        payload1 = json.loads(
            body1.decode().split("\n\n")[-1] if body1.startswith(b"#") else body1[body1.index(b'{"') :]
        )
        assert "--resume" not in argv1 and "s-stale" not in argv1 and "session" not in payload1
        assert "Stale brief: run serially" not in json.dumps(payload1)
        assert "brief" not in payload1["projection"]
        assert payload1["projection"]["ledger"] == ["L2: unsummarized", "Operator: withdrew serial brief; use DAG"]

        task_proj = run.projection(state, "task-7")
        assert "brief" not in task_proj and task_proj["ledger"] == [
            "L2: unsummarized",
            "Operator: withdrew serial brief; use DAG",
        ]

        # Path B: replace brief with a new curated brief + provenance ledger line; prompt sees new brief once.
        state, _ = log.append(state, 32.0, "run.started", turn1.data["run"], {"host": "local", "stream": "/unused"})
        state, _ = log.append(state, 35.0, "run.ended", turn1.data["run"], {"outcome": "ok", "session": "s-mid"})
        state, _ = log.append(
            state,
            40.0,
            "lane.configured",
            "lane-a",
            {"brief": "Phase 2: DAG dispatch", "fresh": True, "ledger": "Operator: wrote Phase 2 brief"},
        )
        state, outbox2 = log.append(
            state,
            41.0,
            "cci.record",
            "cci:ccu",
            {"kind": "note", "lane": "operator", "text": "Proceed with Phase 2", "seq": 1, "to": ["lane-a@ccu"]},
        )
        [turn2] = [e for _, e in outbox2 if e.kind == "run.start" and e.data["role"] == "owner"]
        assert (await run.start("11.0", turn2, state))[0] == "run.started"
        argv2, body2 = seen[-1]
        payload2 = json.loads(body2[body2.index(b'{"') :])
        assert "--resume" not in argv2 and "s-mid" not in argv2 and "session" not in payload2
        assert payload2["projection"]["brief"] == "Phase 2: DAG dispatch"
        assert "ledger" not in payload2["projection"]
        assert "Stale brief: run serially" not in json.dumps(payload2)

        # Full ledger + prior brief event history survive in state, show, and full replay.
        assert state["lane-a"].ledger == (
            "L1: old",
            "L2: unsummarized",
            "Operator: withdrew serial brief; use DAG",
            "Operator: wrote Phase 2 brief",
        )
        historical_briefs = [e.data["brief"] for e in log.events() if e.kind == "lane.configured" and "brief" in e.data]
        assert historical_briefs == ["Stale brief: run serially", "", "Phase 2: DAG dispatch"]
        rebuilt = log.replay(rebuild=True)
        assert rebuilt["lane-a"].brief == "Phase 2: DAG dispatch" and rebuilt["lane-a"].ledger == state["lane-a"].ledger
    finally:
        log.db.close()


def test_task_return_prompt_names_run_and_task_ids_and_owner_prompt_points_to_ccu_show(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    long_brief = "Review parser migration\n\n" + "\n".join(f"Section {i}: " + ("brief " * 15) for i in range(15)) + "\n"
    long_result = "Findings\n\n" + "\n".join(f"- Finding {i}: " + ("evidence " * 15) for i in range(15)) + "\n"
    log, state = Log(tmp_path / "log.db"), State()
    outbox: list[tuple[str, Effect]] = []
    try:
        for kind, subject, data in (
            ("budget.configured", BUDGET, DEFAULT),
            ("lane.configured", "lane-a", {"model": "opus"}),
            ("lane.asked", "lane-a", {"text": "review PR"}),
            ("run.started", "run-3", {"host": "local", "stream": "/unused"}),
            ("task", "ask-3", {"brief": long_brief, "role": "review"}),
            ("run.ended", "run-3", {"outcome": "ok", "session": "s-owner"}),
            (
                "run.ended",
                "run-5",
                {
                    "outcome": "ok",
                    "result": long_result,
                    "tokens": {"m/input": 10},
                    "dollars": 0.25,
                    "session": "s-rev",
                    "offset": 99,
                },
            ),
        ):
            state, outbox = log.append(state, time.time(), kind, subject, data)
    finally:
        log.db.close()

    [turn] = [effect for _, effect in outbox if effect.kind == "run.start"]
    resumed = json.loads(run.prompt(state, turn.data, resumed=True))
    [ended] = resumed["events"]
    assert ended["subject"] == "run-5" and ended["task"] == "task-5"
    assert ended["data"] == {"outcome": "ok", "result": long_result}

    cold = json.loads(run.prompt(state, turn.data, resumed=False))
    [cold_ended] = cold["events"]
    assert cold_ended["subject"] == "run-5" and cold_ended["task"] == "task-5"

    assert run.returned(state, Event(6, 0.0, "run.ended", "run-3", {"outcome": "ok"})) == {}

    owner_prompt = system("owner")
    assert "ccu show" in owner_prompt and "ccu task <ask> -" in owner_prompt and "scratch files" in owner_prompt
    assert "writes nothing" in owner_prompt and "never as a call of its own" in owner_prompt
    assert '`ccu tell --operator "LINE"`' in owner_prompt and "cci post" not in owner_prompt
    skill_text = (run.PLUGIN / "skills" / "coordinate" / "SKILL.md").read_text()
    assert "writes nothing" in skill_text and "never as a call of its own" in skill_text


def test_coordinator_guidance_parallelizes_independent_decisions_without_serial_or_duplicate_rules() -> None:
    prompt = rules_of(command("owner", None, True))
    owner_prompt = system("owner")
    owner_only = run.config.text("roles/owner.md")
    for phrase in (
        "Own the work graph and reprioritize as evidence arrives",
        "Queue every known independent work item as soon as you identify it — including beyond current capacity",
        "never filler",
        "`caps` in your projection (`agents`, `jobs`, `local` — never a number the owner once said) "
        "bounds only running concurrency, never what you queue",
        "never presentation or reading order",
        "while unrelated work keeps moving",
        "what answer unlocks what",
        "money and spend ceilings, and risky or irreversible actions",
        "Confine every hold",
        "strictly to the verbatim PR or action named: keep that named action held until lifted "
        "(for example, holding context writes blocks only `ccu context put` and briefs workers not to put), "
        "while keeping unaffected research and independent work eligible and moving",
        "In an `approval = false` repo",
        "mark `--ready` only when it is verified to land",
        "once that run has ended and the hold's condition is met",
        "Report only verified facts",
        "never claim unverified, unmerged or uninstalled behavior as live",
        "Use a diagram when it explains the point — never decorative graphics or jargon without context",
        "Every owner message gets an answer in its thread",
        "addressed to your lane from the lane `operator`",
        "`note`, `ask` or `report`",
        'first send one line naming your action or answer with `ccu tell --operator "LINE"`',
        "no unsolicited post to the owner",
        "informational",
        "`claim`",
        "no acknowledgment",
        "record from another lane or unrouted log text as operator steering",
    ):
        assert phrase in prompt
        assert phrase in owner_prompt
    assert "Advance independent work and independent decisions in parallel, up to `caps`" not in prompt
    assert "Every open ask then ends your turn with a next step" not in prompt
    assert "A `cci.record` of kind `note` from the lane `operator`" not in owner_only
    assert prompt.count("`caps` in your projection") == 1
    assert prompt.count("publishing is not a preview") == 1
    assert prompt.count("Every owner message gets an answer in its thread") == 1
    assert prompt.count("Use a diagram when it explains the point") == 1


def test_an_open_check_back_shows_its_lane_when_it_wakes() -> None:
    story = routed()
    story("task", "ask-1", brief="check the push run", at=7200.0, role="find")
    [row] = run.projection(story.state, "lane-a")["tasks"]
    assert row["outcome"] is None and row["wakes"] == spend.clock(story.state, 7200.0)
    story.at = 7200.0
    story("deadline.fired", row["id"], deadline=7200.0)
    assert story.state[row["id"]].outcome == "due"
    assert all("wakes" not in t for t in run.projection(story.state, "lane-a")["tasks"])


def test_returned_carries_task_outcome_and_its_changes_short_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    lane = Lane(id="lane-a", wait=until("run-1"), channel="C1")
    ask = Ask(id="ask-1", wait=until("run-1"), words="ship fix", source="C1/1", lane="lane-a")
    owner = Run(id="run-1", wait=Wait(deadline=100.0), role="owner", about="lane-a", lane="lane-a")
    plain_task = Task(id="task-2", wait=None, ask="ask-1", lane="lane-a", brief="check logs", outcome="ok")
    plain_run = Run(id="run-2", wait=None, role="research", about="task-2", lane="lane-a", outcome="ok")
    pr_task = Task(id="task-3", wait=None, ask="ask-1", lane="lane-a", brief="open pr", outcome="stopped")
    first_run = Run(id="run-3", wait=None, role="builder", about="task-3", lane="lane-a", outcome="lost")
    retry_run = Run(id="run-4", wait=None, role="builder", about="task-3", lane="lane-a", outcome="ok")
    live_task = Task(id="task-5", wait=until("run-5"), ask="ask-1", lane="lane-a", brief="still running")
    live_run = Run(id="run-5", wait=Wait(deadline=200.0), role="builder", about="task-5", lane="lane-a")
    named_task = Task(
        id="task-6", wait=None, ask="ask-1", lane="lane-a", brief="Rebase o/r#221; o/r#2210 is unrelated", outcome="ok"
    )
    named_run = Run(id="run-6", wait=None, role="rote", about="task-6", lane="lane-a", outcome="ok")
    merged = Change(
        id="o/r#221",
        wait=None,
        repo="o/r",
        number=221,
        ask="ask-1",
        lane="lane-a",
        head="deadbeef",
        active=50.0,
        run="run-3",
        title="Refuse unloadable state",
        body="long body " * 200,
        status="merged",
        files=("cc_unichat/log.py",),
        comments=("long comment " * 200,),
        checks={"ci": "success"},
        ready=True,
        verdict="green",
    )
    state = State().put(lane, ask, owner, plain_task, plain_run, pr_task, first_run, retry_run, live_task, live_run)
    state = state.put(named_task, named_run)
    state = state.put(merged)

    assert run.returned(state, Event(10, 0.0, "run.ended", "run-2", {"outcome": "ok"})) == {
        "task": "task-2",
        "outcome": "ok",
    }
    expected_change = {
        "id": "o/r#221",
        "kind": "change",
        "status": "merged",
        "title": "Refuse unloadable state",
        "head": "deadbeef",
        "ready": True,
        "checks": "green",
    }
    for ev in (
        Event(11, 0.0, "run.ended", "run-4", {"outcome": "ok"}),
        Event(12, 0.0, "deadline.fired", "run-3", {"deadline": 50.0}),
    ):
        got = run.returned(state, ev)
        assert got == {"task": "task-3", "outcome": "stopped", "changes": [expected_change]}
        assert not ({"body", "comments", "prs", "files", "reviewed"} & got["changes"][0].keys())

    assert run.returned(state, Event(14, 0.0, "run.ended", "run-6", {"outcome": "ok"})) == {
        "task": "task-6",
        "outcome": "ok",
        "changes": [expected_change],
    }

    assert run.returned(state, Event(13, 0.0, "deadline.fired", "run-5", {"deadline": 200.0})) == {}

    log, live_state = Log(tmp_path / "log.db"), State()
    outbox: list[tuple[str, Effect]] = []
    try:
        for kind, subject, data in (
            ("budget.configured", BUDGET, DEFAULT),
            ("lane.configured", "lane-a", {"model": "opus"}),
            ("lane.asked", "lane-a", {"text": "land PR"}),
            ("run.started", "run-3", {"host": "local", "stream": "/unused"}),
            ("task", "ask-3", {"brief": "open PR", "role": "builder"}),
            ("change.reported", "o/r#99", {"run": "run-5", "head": "a" * 40}),
            ("run.ended", "run-3", {"outcome": "ok", "session": "s-owner"}),
            ("run.ended", "run-5", {"outcome": "ok", "result": "opened #99"}),
        ):
            live_state, outbox = log.append(live_state, time.time(), kind, subject, data)
    finally:
        log.db.close()

    live_state = live_state.put(replace(live_state["o/r#99"], wait=None, status="merged", verdict="green"))
    [turn] = [effect for _, effect in outbox if effect.kind == "run.start"]
    [cold_ev] = json.loads(run.prompt(live_state, turn.data, resumed=False))["events"]
    [warm_ev] = json.loads(run.prompt(live_state, turn.data, resumed=True))["events"]
    for ev in (cold_ev, warm_ev):
        assert ev["task"] == "task-5" and ev["outcome"] == "ok"
        assert ev["changes"] == [
            {
                "id": "o/r#99",
                "kind": "change",
                "status": "merged",
                "head": "a" * 40,
                "ready": True,
                "checks": "green",
            }
        ]


async def test_codex_command_builds_fresh_and_resumed_argv_with_skills_instructions_and_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = PROFILES["role"]["owner"] | {
        "model": "gpt-6.2-sol",
        "effort": "high",
        "instructions": "roles/codex.md",
        "codex_config": ['web_search="disabled"', "features.view_image=false"],
    }
    monkeypatch.setitem(PROFILES["role"], "owner", profile)
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setenv("OPENAI_API_KEY", "openai-secret")

    fresh = command("owner", None, True, model="fable", project_rules="Keep it short.")[0]
    resumed = command("owner", "01a25a8a-3cd0-7401-9cea-c5f5ca7d86e2", True)[0]

    assert fresh[:8] == [
        "codex",
        "exec",
        "--json",
        "--skip-git-repo-check",
        "--dangerously-bypass-approvals-and-sandbox",
        "--dangerously-bypass-hook-trust",
        "-m",
        "gpt-6.2-sol",
    ]
    assert fresh[-1] == "-" and "resume" not in fresh and "--advisor" not in fresh
    assert resumed[-3:] == ["resume", "01a25a8a-3cd0-7401-9cea-c5f5ca7d86e2", "-"]
    assert not any("openai-secret" in arg for arg in fresh)

    overrides = [fresh[i + 1] for i, arg in enumerate(fresh) if arg == "-c"]
    for want in (
        "model_reasoning_effort=high",
        codex.OAIAPI,
        "model_provider=oaiapi",
        "features.multi_agent=false",
        "features.skip_host_skill_discovery=true",
        codex.SHELL_ENV,
        "features.hooks=true",
        'web_search="disabled"',
        "features.view_image=false",
    ):
        assert want in overrides

    inst_raw = next(item.split("=", 1)[1] for item in overrides if item.startswith("model_instructions_file="))
    assert Path(json.loads(inst_raw)) == Path(codex.__file__).parent / "roles" / "codex.md"

    dev_raw = next(item.split("=", 1)[1] for item in overrides if item.startswith("developer_instructions="))
    dev = json.loads(dev_raw)
    assert dev.startswith(system("owner")) and "<usage>" in dev and "Keep it short." in dev
    for skill in sorted((run.PLUGIN / "skills").glob("*/SKILL.md")):
        assert skill.read_text().strip() in dev

    env = await environment("run-1", "owner")
    assert env["CODEX_HOME"] == str(tmp_path / "codex")
    hooks = json.loads((tmp_path / "codex" / "hooks.json").read_text())
    [post] = hooks["hooks"]["PostToolUse"]
    assert post == {
        "hooks": [{"type": "command", "command": "CAPT_HOOK_PROVIDER=codex hook run PostToolUse", "timeout": 10}],
    }
    [pre] = hooks["hooks"]["PreToolUse"]
    assert pre == {
        "matcher": "Bash",
        "hooks": [{"type": "command", "command": "CAPT_HOOK_PROVIDER=codex hook run PreToolUse", "timeout": 10}],
    }
    assert env["CAPT_HOOK_PACKS"].split(os.pathsep) == ["cc-notes@cc-notes", str(run.PLUGIN)]


def test_a_codex_roles_mcp_servers_reach_it_and_its_side_chats_with_header_secrets_read_from_its_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    headers = {"x-api-key": "${SEARCH_KEY:-}", "x-client": "ccu"}
    search = {"type": "http", "url": "https://mcp.example/mcp", "headers": headers}
    tools = {"command": "tools-mcp", "args": ["--root", "/work/📚/notes"], "env": {"MODE": "read"}}
    owner = PROFILES["role"]["owner"] | {"mcp": {"search": search, "tools": tools}}
    monkeypatch.setitem(PROFILES["role"], "owner", owner)
    monkeypatch.setitem(PROFILES["role"], "review", PROFILES["role"]["review"] | {"model": "gpt-6.2-sol"})

    def servers(argv: list[str]) -> dict[str, Any]:
        found = [tomllib.loads(item) for item in argv if item.startswith("mcp_servers.")]
        return {name: spec for item in found for name, spec in item["mcp_servers"].items()}

    want = {
        "search": {
            "url": "https://mcp.example/mcp",
            "http_headers": {"x-client": "ccu"},
            "env_http_headers": {"x-api-key": "SEARCH_KEY"},
        },
        "tools": tools,
    }
    assert servers(command("owner", None, True)[0]) == want
    assert servers(command("side", None, True, fork="01a25a8a-3cd0-7401-9cea-c5f5ca7d86e2")[0]) == want
    assert servers(command("review", None, True)[0]) == {}


def test_a_failed_codex_turn_records_its_last_calls_context(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    rollout(tmp_path)
    failed = {"type": "result", "subtype": "error", "is_error": True, "result": "upstream 500"}
    session = {"session_id": "01a25a8a-3cd0-7401-9cea-c5f5ca7d86e2"}
    assert run.ending(failed | session, 1, 0)["context"] == 46176
    assert "context" not in run.ending(failed | {"session_id": "claude-session"}, 1, 0)


def test_codex_stream_drives_summary_steps_inspect_and_ending(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    raw_events = [json.loads(line) for line in CODEX.read_text().splitlines()]
    expected_msg = (
        "Recorded the corrected constraints and queued the server and Android tool comparisons. "
        "Sam has the update; no decision is needed from him. The dashboard page refresh failed and was reported."
    )
    assert [run.summary(e) for e in raw_events] == [
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        expected_msg,
        None,
    ]
    empty_msg = {"type": "item.completed", "item": {"id": "item_6", "type": "agent_message", "text": ""}}
    assert run.summary(empty_msg) is None

    page = run.steps(CODEX)
    assert page["next"] is None
    assert [(s["id"], s["tool"], s["ok"]) for s in page["steps"]] == [
        ("item_2", "Bash", True),
        ("item_3", "Bash", False),
        ("item_4", "Bash", True),
        ("note-3", "note", True),
    ]
    assert page["steps"][0]["arg"] == '/bin/zsh -lc "ccu show ask-8800 --json"'
    assert page["steps"][0]["output"] == '{"id": "ask-8800", "title": "Pick the sync engine\'s tools"}\n'
    assert page["steps"][1]["output"] == '{"seq": 1}\nerror: page failed\n'

    path = spool(
        tmp_path,
        {"type": "ccu.start", "host": "local", "model": "gpt-6.2-astra"},
        CODEX.read_bytes() + run.EXIT.encode() + b"0}\n",
    )
    info = run.inspect_stream(path)
    assert info[4] == expected_msg and info[5] == {}
    outcome = run.ended_from(Run(id="run-1", wait=OWNER, role="owner", about="lane-a"), info)
    assert outcome is not None
    kind, subject, data = outcome
    assert (kind, subject) == ("run.ended", "run-1")
    assert data["outcome"] == "ok"
    assert data["session"] == "01a25a8a-3cd0-7401-9cea-c5f5ca7d86e2"
    assert data["model"] == "gpt-6.2-astra"
    assert data["result"] == expected_msg
    assert data["tokens"] == {
        "gpt-6.2-astra/input": 300,
        "gpt-6.2-astra/output": 1564,
        "gpt-6.2-astra/cache_read": 64572,
        "gpt-6.2-astra/cache_write": 23304,
    }
    want_astra = (300 * 8.0 + 64572 * 0.4 + 23304 * 10.0 + 1564 * 40.0) / 1_000_000
    assert data["dollars"] == pytest.approx(want_astra)
    assert "context" not in data
    rollout(tmp_path)
    owner = Run(id="run-1", wait=OWNER, role="owner", about="lane-a")
    assert run.ended_from(owner, info) == ("run.ended", "run-1", data | {"context": 46176})

    want_sol = (300 * 2.0 + 64572 * 0.1 + 23304 * 2.5 + 1564 * 10.0) / 1_000_000
    assert codex.dollars("gpt-6.2-sol", 300, 64572, 23304, 1564) == pytest.approx(want_sol)

    tr = codex.Translator("gpt-6.2-sol")
    tr.translate({"type": "thread.started", "thread_id": "t-err"})
    tr.translate({"type": "item.completed", "item": {"id": "i1", "type": "agent_message", "text": "real text"}})
    tr.translate({"type": "item.completed", "item": {"id": "i2", "type": "agent_message", "text": ""}})
    res_ok = tr.translate({"type": "turn.completed", "usage": {"input_tokens": 100, "output_tokens": 10}})
    assert res_ok["result"] == "real text"
    failed = tr.translate({"type": "turn.failed", "error": {"message": "rate limited"}})
    assert run.ending(failed, 1, 50) == {
        "outcome": "failed",
        "tokens": {},
        "dollars": 0.0,
        "model": None,
        "session": "t-err",
        "result": "rate limited",
        "offset": 50,
    }
    err_ev = tr.translate({"type": "error", "message": "upstream reset"})
    assert run.ending(err_ev, 1, 60)["result"] == "upstream reset"


def test_codex_resumed_session_subtracts_cumulative_usage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    rollout(tmp_path)
    first_dir, second_dir = tmp_path / "first", tmp_path / "second"
    first_dir.mkdir()
    second_dir.mkdir()
    first_path = spool(
        first_dir,
        {"type": "ccu.start", "host": "local", "model": "gpt-6.2-sol"},
        CODEX.read_bytes() + run.EXIT.encode() + b"0}\n",
    )
    second_body = (
        "\n".join(
            [
                json.dumps({"type": "thread.started", "thread_id": "01a25a8a-3cd0-7401-9cea-c5f5ca7d86e2"}),
                json.dumps(
                    {"type": "item.completed", "item": {"id": "item_9", "type": "agent_message", "text": "next"}}
                ),
                json.dumps(
                    {
                        "type": "turn.completed",
                        "usage": {
                            "input_tokens": 190000,
                            "cached_input_tokens": 152000,
                            "cache_write_input_tokens": 37000,
                            "output_tokens": 3564,
                        },
                    }
                ),
                run.EXIT + "0}",
            ]
        ).encode()
        + b"\n"
    )
    head = {"type": "ccu.start", "host": "local", "model": "gpt-6.2-sol"}
    second_path = spool(second_dir, head, second_body)

    r1 = run.ended_from(Run(id="run-2", wait=OWNER, role="owner", about="lane-a"), run.inspect_stream(first_path))
    r2 = run.ended_from(Run(id="run-7", wait=OWNER, role="owner", about="lane-a"), run.inspect_stream(second_path))
    assert r1 is not None and r2 is not None
    dollars1 = (300 * 2.0 + 64572 * 0.1 + 23304 * 2.5 + 1564 * 10.0) / 1_000_000
    dollars2 = (1000 * 2.0 + 152000 * 0.1 + 37000 * 2.5 + 3564 * 10.0) / 1_000_000

    story = Story()
    story("owner.said", "C1/1.0", text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a")
    story("run.alive", "run-2", offset=5, dollars=0.0, tokens={}, context=0)
    assert (story.state["run-2"].dollars, story.state["run-2"].context) == (0.0, 0)
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "done"}]}, done=True)
    story("run.ended", "run-2", **r1[2])
    assert story.state["run-2"].dollars == pytest.approx(dollars1)
    assert story.state["run-2"].context == 46176
    assert story.state["run-2"].tokens == {
        "gpt-6.2-sol/input": 300,
        "gpt-6.2-sol/output": 1564,
        "gpt-6.2-sol/cache_read": 64572,
        "gpt-6.2-sol/cache_write": 23304,
    }
    story("owner.said", "C1/2.0", text="next", channel="C1")
    story("judge.answered", "ask-6", question="route", lane="lane-a")
    story("run.ended", "run-7", **r2[2])
    assert story.state["run-7"].dollars == pytest.approx(dollars2 - dollars1)
    assert story.state["run-7"].context == 46176
    assert story.state["run-7"].tokens == {
        "gpt-6.2-sol/input": 700,
        "gpt-6.2-sol/output": 2000,
        "gpt-6.2-sol/cache_read": 87428,
        "gpt-6.2-sol/cache_write": 13696,
    }


async def test_codex_appended_streams_progress_then_result_across_offset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.05)
    monkeypatch.setattr(run, "HOME", tmp_path)
    rollout(tmp_path)
    lines = CODEX.read_bytes().splitlines(keepends=True)
    path = spool(tmp_path, {"type": "ccu.start", "host": "local", "model": "gpt-6.2-astra"}, b"".join(lines[:11]))
    living = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="lane-a", stream=str(path))
    first = Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": 0})
    k1, _, d1 = await run.follow("1.0", first, State().put(living))
    assert k1 == "run.alive" and d1["dollars"] == 0.0 and d1["tokens"] == {} and d1["context"] == 0
    assert d1["progress"].startswith("Recorded the corrected constraints")

    with path.open("ab") as out:
        out.write(lines[11] + run.EXIT.encode() + b"0}\n")
    second = Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": d1["offset"]})
    k2, _, d2 = await run.follow("1.1", second, State().put(living))
    assert k2 == "run.ended" and d2["outcome"] == "ok" and d2["model"] == "gpt-6.2-astra"
    assert d2["session"] == "01a25a8a-3cd0-7401-9cea-c5f5ca7d86e2"
    assert d2["result"].startswith("Recorded the corrected constraints")
    assert d2["context"] == 46176


@pytest.mark.anyio
async def test_follow_omits_progress_when_alive_window_saw_no_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.05)
    step = (
        json.dumps(
            {
                "type": "assistant",
                "message": {
                    "id": "m1",
                    "content": [
                        {
                            "type": "tool_use",
                            "name": "Read",
                            "input": {"file_path": "web.py", "description": "Read: web.py"},
                        }
                    ],
                },
            }
        )
        + "\n"
    ).encode()
    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, step)
    living = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="lane-a", stream=str(path))
    k1, _, d1 = await run.follow(
        "1.0", Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": 0}), State().put(living)
    )
    assert k1 == "run.alive" and d1["progress"] == "Read: web.py"

    with path.open("ab") as out:
        out.write(b'{"type":"user","message":{"role":"user","content":[]}}\n')
    k2, _, d2 = await run.follow(
        "1.1", Effect("run.follow", {"run": "run-1", "stream": str(path), "offset": d1["offset"]}), State().put(living)
    )
    assert k2 == "run.alive" and "progress" not in d2


@pytest.mark.parametrize(
    ("cmd", "allowed"),
    [
        pytest.param("""ccu say ask-1 '{"title": "a; b | c $(x)"}'""", True, id="say-with-quoted-metachars"),
        pytest.param("ccu tell 'note'", True, id="tell-with-note"),
        pytest.param("cci post --to operator@ccu x", False, id="non-ccu-command"),
        pytest.param("ccu task ask-1 x", False, id="disallowed-ccu-verb"),
        pytest.param("ccu say ask-1 x; gh pr merge 1", False, id="semicolon-chain"),
        pytest.param("ccu show x | head", False, id="pipe"),
        pytest.param('ccu say ask-1 "$(gh pr merge 1)"', False, id="command-substitution"),
        pytest.param('ccu say ask-1 "`gh pr merge 1`"', False, id="backtick-substitution"),
        pytest.param("ccu say ask-1 'unbalanced", False, id="unbalanced-quote"),
    ],
)
def test_codex_gate_hook_allows_only_plain_configured_ccu_verbs(
    cmd: str, allowed: bool, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    verbs = ("say", "show", "search", "tell")
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"tool_input": {"command": cmd}})))
    if allowed:
        codex.gate_hook(verbs)
        assert capsys.readouterr().err == ""
    else:
        with pytest.raises(SystemExit) as exited:
            codex.gate_hook(verbs)
        assert exited.value.code == 2
        want = "a side chat runs only ccu say, ccu show, ccu search and ccu tell, one command per call"
        assert want in capsys.readouterr().err


def test_codex_translator_subtracts_fork_base_before_pricing() -> None:
    base = {
        "input_tokens": 352796,
        "cached_input_tokens": 340000,
        "cache_write_input_tokens": 10000,
        "output_tokens": 2000,
    }
    totals = {
        "input_tokens": 436466,
        "cached_input_tokens": 422000,
        "cache_write_input_tokens": 10000,
        "output_tokens": 2500,
    }
    tr = codex.Translator()
    tr.translate({"type": "ccu.start", "host": "local", "model": "gpt-6.2-astra", "base": base})
    tr.translate({"type": "thread.started", "thread_id": "t-fork"})
    res = tr.translate({"type": "turn.completed", "usage": totals})
    usage = res["modelUsage"]["gpt-6.2-astra"]
    assert usage == {
        "inputTokens": 1670,
        "outputTokens": 500,
        "cacheReadInputTokens": 82000,
        "cacheCreationInputTokens": 0,
        "costUSD": pytest.approx(codex.dollars("gpt-6.2-astra", 1670, 82000, 0, 500)),
    }


def test_returned_says_why_a_run_failed_and_what_a_check_back_was_for(tmp_path: Path) -> None:
    (tmp_path / "7.0.log").write_text("cc-remote: step ccu-7-0\ncc-remote: boat attach error (box_unresponsive)\n\n")
    task = Task(id="task-7", wait=None, ask="ask-1", lane="lane-a", brief="rebase o/r#5", outcome="failed")
    died = Run(
        id="run-7",
        wait=None,
        role="builder",
        about="task-7",
        lane="lane-a",
        outcome="failed",
        stream=str(tmp_path / "7.0.jsonl"),
    )
    quiet = replace(died, id="run-8", stream=str(tmp_path / "8.0.jsonl"))
    told = replace(died, id="run-9", result="box gone, nothing pushed")
    check = Task(
        id="task-10",
        wait=None,
        ask="ask-1",
        lane="lane-a",
        brief="Check-back: did release.yml run green?",
        outcome="due",
    )
    queued = Change(
        id="o/r#5",
        wait=None,
        repo="o/r",
        number=5,
        ask="ask-1",
        lane="lane-a",
        head="h1",
        active=1.0,
        status="open",
        queued="h1",
        verdict="green",
    )
    state = State().put(task, died, quiet, told, check, queued)

    assert run.returned(state, Event(1, 0.0, "run.ended", "run-7", {"outcome": "failed"}))["why"] == (
        "cc-remote: boat attach error (box_unresponsive)"
    )
    assert "why" not in run.returned(state, Event(2, 0.0, "run.ended", "run-8", {"outcome": "failed"}))
    assert "why" not in run.returned(state, Event(3, 0.0, "run.ended", "run-9", {"outcome": "failed"}))
    assert run.returned(state, Event(4, 0.0, "deadline.fired", "task-10", {"deadline": 1.0})) == {
        "task": "task-10",
        "brief": "Check-back: did release.yml run green?",
    }
    assert (
        run.returned(state, Event(5, 0.0, "run.ended", "run-7", {"outcome": "failed"}))["changes"][0]["queued"] == "h1"
    )


def test_returned_matches_suffixed_change_ids_and_routes_unsuffixed_to_live_replacement() -> None:
    old = Change(
        id="o/r#221",
        wait=None,
        repo="o/r",
        number=221,
        ask="ask-1",
        lane="lane-a",
        head="h1",
        active=1.0,
        title="old PR",
        status="merged",
        verdict="green",
    )
    live = Change(
        id="o/r#221.42",
        wait=Wait(deadline=10.0),
        repo="o/r",
        number=221,
        ask="ask-2",
        lane="lane-a",
        head="h2",
        active=2.0,
        title="new PR",
        status="open",
        verdict="green",
    )
    t_suffixed = Task(id="task-1", wait=None, ask="ask-2", lane="lane-a", brief="Review o/r#221.42.", outcome="ok")
    r_suffixed = Run(id="run-1", wait=None, role="review", about="task-1", lane="lane-a", outcome="ok")
    t_bare = Task(id="task-2", wait=None, ask="ask-2", lane="lane-a", brief="Review o/r#221.", outcome="ok")
    r_bare = Run(id="run-2", wait=None, role="review", about="task-2", lane="lane-a", outcome="ok")
    state = State().put(old, live, t_suffixed, r_suffixed, t_bare, r_bare)

    got_suffixed = run.returned(state, Event(10, 0.0, "run.ended", "run-1", {"outcome": "ok"}))
    assert [c["id"] for c in got_suffixed["changes"]] == ["o/r#221.42"]

    got_bare = run.returned(state, Event(11, 0.0, "run.ended", "run-2", {"outcome": "ok"}))
    assert [c["id"] for c in got_bare["changes"]] == ["o/r#221.42"]

    closed_new = state.put(replace(live, wait=None, status="merged"))
    got_suffixed_closed = run.returned(closed_new, Event(12, 0.0, "run.ended", "run-1", {"outcome": "ok"}))
    assert [c["id"] for c in got_suffixed_closed["changes"]] == ["o/r#221.42"]


async def test_stopping_a_live_run_emits_one_stopped_ended_event_and_a_dead_open_run_still_ends_lost(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pin_claude_owner(monkeypatch)
    gate = fakes / "gate"
    monkeypatch.setenv("FAKE_SPLIT", "2")
    monkeypatch.setenv("FAKE_GATE", str(gate))

    async def start_worker(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != "operator":
            return "run.ended", effect.data["run"], {"outcome": "ok", "result": "owner ready"}
        return await run.start(id, effect, state)

    executors = {
        **EXECUTORS,
        "run.start": start_worker,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
    }
    server = Daemon(Log(run.HOME / "log.db"), executors)
    server.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    await settle(server)

    def started_workers() -> list[Event]:
        return [
            e for e in server.log.events() if e.kind == "run.started" and server.state[e.subject].role == "operator"
        ]

    server.submit("task", "ask-1", {"brief": "work", "role": "operator"})
    await until_true(lambda: started_workers() and kinds(server, "run.alive", started_workers()[0].subject))
    stop_run_id = started_workers()[0].subject
    stop_task_id = server.state[stop_run_id].about
    await until_true(
        lambda: any(e.kind == "run.follow" and e.data["run"] == stop_run_id for _, e in server.log.pending())
    )

    server.submit("task.stopped", stop_task_id, {"why": "superseded"})
    await settle(server)

    [ended] = kinds(server, "run.ended", stop_run_id)
    assert ended.data["outcome"] == "stopped"
    assert ended.data["result"] == "stopped: superseded"
    assert server.log.pending() == []

    server.submit("task", "ask-1", {"brief": "vanish", "role": "operator"})
    await until_true(lambda: len(started_workers()) == 2 and kinds(server, "run.alive", started_workers()[1].subject))
    lost_run_id = started_workers()[1].subject
    lost_pid = server.state[lost_run_id].pid
    assert lost_pid is not None
    os.killpg(lost_pid, 9)
    await until_true(lambda: not run.living(lost_pid))
    gate.touch()
    deadline = server.state[lost_run_id].wait.deadline
    server.submit("deadline.fired", lost_run_id, {"deadline": deadline})
    await settle(server)

    [lost] = kinds(server, "run.ended", lost_run_id)
    assert lost.data["outcome"] == "lost"
    assert server.log.pending() == []
    server.log.db.close()


def test_steps_titles_prefer_tool_description_normalize_cursor_tools_and_unwrap_shell(tmp_path: Path) -> None:
    stream = tmp_path / "steps.jsonl"
    stream.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {
                            "content": [
                                {
                                    "type": "tool_use",
                                    "id": "t1",
                                    "name": "Bash",
                                    "input": {"command": "git status", "description": "Check working tree"},
                                },
                                {
                                    "type": "tool_use",
                                    "id": "t2",
                                    "name": "Bash",
                                    "input": {"command": '/bin/zsh -lc "git log -1 --oneline"'},
                                },
                            ]
                        },
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c1",
                        "name": "run_terminal_cmd",
                        "args": {"command": "pytest -q", "description": "Run unit tests"},
                        "result": {"success": {"stdout": "ok"}},
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c2",
                        "name": "file_search",
                        "args": {"targetDirectory": "/repo", "globPattern": "tests/*.py"},
                        "result": {"success": {"files": ["tests/test_a.py"]}},
                    }
                ),
                json.dumps(
                    {
                        "type": "cursor.tool_call",
                        "callId": "c3",
                        "name": "mcp",
                        "args": {
                            "serverIdentifier": "tracker",
                            "toolName": "read_issue",
                            "args": {"url": "https://example.com/1", "description": "Fetch issue details"},
                        },
                        "result": {"success": {"text": "done"}},
                    }
                ),
            ]
        )
        + "\n"
    )
    rows = run.steps(stream)["steps"]
    assert [(r["id"], r["tool"], r["title"]) for r in rows] == [
        ("t1", "Bash", "Check working tree"),
        ("t2", "Bash", "git log -1 --oneline"),
        ("c1", "Shell", "Run unit tests"),
        ("c2", "Glob", "tests/*.py"),
        ("c3", "tracker: read_issue", "Fetch issue details"),
    ]
    summary_event = {
        "type": "cursor.tool_call",
        "name": "run_terminal_cmd",
        "args": {"command": "ls", "description": "List files"},
    }
    assert run.summary(summary_event) == "List files"
    long_cmd = "/bin/zsh -lc '" + "x" * 130 + "'"
    assert run.step_input({"command": long_cmd})["title"] == "x" * 120


def test_summary_falls_back_to_tool_and_arg_when_description_is_missing() -> None:
    def tool(name: str, inp: dict[str, Any]) -> dict[str, Any]:
        return {"type": "assistant", "message": {"content": [{"type": "tool_use", "name": name, "input": inp}]}}

    assert run.summary(tool("Read", {"file_path": "cc_unichat/run.py"})) == "Read cc_unichat/run.py"
    assert run.summary(tool("Grep", {"pattern": "ALIVE", "path": "cc_unichat"})) == "Grep ALIVE"
    assert run.summary(tool("Glob", {"pattern": "**/*.py"})) == "Glob **/*.py"
    assert run.summary(tool("Edit", {"file_path": "cc_unichat/marks.py", "old_string": "a", "new_string": "b"})) == (
        "Edit cc_unichat/marks.py"
    )
    assert run.summary(tool("Bash", {"command": "git status"})) is None
    assert run.summary(tool("Bash", {"command": "echo hi", "description": "Print hi"})) == "Print hi"
    assert run.summary(tool("ToolSearch", {"query": "select:Read"})) is None


async def test_bash_tool_use_without_description_keeps_previous_progress_and_with_description_sets_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 0.08)
    monkeypatch.setattr(run, "STEP", 0.02)

    def line(id: str, name: str, inp: dict[str, Any]) -> bytes:
        msg = {
            "type": "assistant",
            "message": {"id": id, "content": [{"type": "tool_use", "name": name, "input": inp}]},
        }
        return (json.dumps(msg) + "\n").encode()

    raw_bash = line("m2", "Bash", {"command": 'ccu tell --operator "done" && ccu stop'})
    described_bash = line("m3", "Bash", {"command": "git status", "description": "Check working tree"})
    body = line("m1", "Read", {"file_path": "a.py"}) + raw_bash
    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, body)
    assert run.inspect_stream(path)[4] == "Read a.py"

    ev = asyncio.Event()

    async def wake() -> None:
        await ev.wait()
        ev.clear()

    living = Run(
        id="run-1",
        wait=Wait(deadline=1.0),
        role="owner",
        about="lane-a",
        stream=str(path),
        progress="Read a.py",
    )
    offset = path.stat().st_size - len(raw_bash)
    with path.open("rb") as fh:
        kind, _, data = await asyncio.wait_for(run.appended(fh, living, offset, wake), 1.0)
    assert kind == "run.alive" and "progress" not in data

    story = Story()
    story.state = story.state.put(living)
    story(kind, "run-1", **data)
    assert story.state["run-1"].progress == "Read a.py"

    with path.open("ab") as out:
        out.write(described_bash)
    assert run.inspect_stream(path)[4] == "Check working tree"
    with path.open("rb") as fh:
        kind2, _, data2 = await asyncio.wait_for(run.appended(fh, story.state["run-1"], data["offset"], wake), 1.0)
    assert kind2 == "run.alive" and data2["progress"] == "Check working tree"
    story(kind2, "run-1", **data2)
    assert story.state["run-1"].progress == "Check working tree"


async def test_appended_emits_alive_on_step_change_with_step_floor_and_keeps_alive_window_when_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "ALIVE", 30.0)
    monkeypatch.setattr(run, "STEP", 0.08)

    def line(name: str, inp: dict[str, Any]) -> bytes:
        msg = {
            "type": "assistant",
            "message": {"id": name, "content": [{"type": "tool_use", "name": name, "input": inp}]},
        }
        return (json.dumps(msg) + "\n").encode()

    path = spool(tmp_path, {"type": "ccu.start", "host": "local"}, line("Read", {"file_path": "a.py"}))
    ev = asyncio.Event()

    async def wake() -> None:
        await ev.wait()
        ev.clear()

    loop = asyncio.get_running_loop()
    living = Run(id="run-1", wait=Wait(deadline=1.0), role="owner", about="lane-a", stream=str(path))
    started = loop.time()
    with path.open("rb") as fh:
        task = asyncio.create_task(run.appended(fh, living, 0, wake))
        await asyncio.sleep(0.02)
        assert not task.done()
        with path.open("ab") as out:
            out.write(line("Edit", {"file_path": "b.py"}))
        ev.set()
        kind, _, data = await asyncio.wait_for(task, 1.0)
    elapsed = loop.time() - started
    assert kind == "run.alive" and data["progress"] == "Edit b.py"
    assert 0.06 <= elapsed < 1.0

    with path.open("ab") as out:
        out.write(line("Edit", {"file_path": "b.py"}))
    same = replace(living, progress="Edit b.py")
    with path.open("rb") as fh:
        task2 = asyncio.create_task(run.appended(fh, same, data["offset"], wake))
        await asyncio.sleep(0.14)
        assert not task2.done()
        t_change = loop.time()
        with path.open("ab") as out:
            out.write(line("Grep", {"pattern": "ALIVE"}))
        ev.set()
        kind2, _, data2 = await asyncio.wait_for(task2, 0.5)
    assert kind2 == "run.alive" and data2["progress"] == "Grep ALIVE"
    assert loop.time() - t_change < 0.25
