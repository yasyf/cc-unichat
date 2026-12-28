from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Effect, Run, State, Task

ROOT = Path(__file__).resolve().parent.parent
ARM = ROOT / "evals" / "ccu_arm.py"


class ObservedDaemon(Daemon):
    def __init__(self, log: Log, executors: Mapping[str, Any], now: Any) -> None:
        super().__init__(log, executors, now=now)
        self.shows: dict[str, int] = defaultdict(int)
        self.waiters: list[tuple[str, int, asyncio.Event]] = []

    def answer(self, request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
        reply = super().answer(request, local=local)
        if request["kind"] == "show":
            sub = str(request["subject"])
            self.shows[sub] += 1
            for want, count, ev in list(self.waiters):
                if want == sub and self.shows[sub] >= count:
                    ev.set()
        return reply

    async def wait_shows(self, subject: str, count: int) -> None:
        if self.shows[subject] >= count:
            return
        ev = asyncio.Event()
        self.waiters.append((subject, count, ev))
        try:
            await asyncio.wait_for(ev.wait(), timeout=5.0)
        finally:
            self.waiters.remove((subject, count, ev))


def git_run(repo: Path, *args: str) -> str:
    cmd = ["git", "-C", str(repo), "-c", "core.hooksPath=/dev/null", "-c", "user.name=t", "-c", "user.email=t@t", *args]
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()


def make_repos(tmp_path: Path) -> tuple[Path, Path, str, str, str]:
    origin, workdir, worker = tmp_path / "origin", tmp_path / "work", tmp_path / "worker"
    origin.mkdir()
    git_run(origin, "init", "-q", "-b", "main")
    (origin / "data.txt").write_text("initial\n")
    git_run(origin, "add", ".")
    git_run(origin, "commit", "-q", "-m", "init")
    base = git_run(origin, "rev-parse", "HEAD")
    subprocess.run(["git", "clone", "-q", "--no-checkout", str(origin), str(workdir)], check=True)
    git_run(workdir, "checkout", "-q", "--detach", base)
    subprocess.run(["git", "clone", "-q", str(origin), str(worker)], check=True)
    heads: list[str] = []
    for name, body in (("good", "fixed\n"), ("bad", "broken\n")):
        git_run(worker, "checkout", "-q", "--detach", base)
        (worker / "data.txt").write_text(body)
        git_run(worker, "commit", "-q", "-am", name)
        git_run(worker, "push", "-q", "origin", f"HEAD:refs/heads/ccu/{name}")
        heads.append(git_run(worker, "rev-parse", "HEAD"))
    return origin, workdir, base, heads[0], heads[1]


@asynccontextmanager
async def serve_daemon(
    tmp_path: Path, executors: Mapping[str, Any], children: list[subprocess.Popen[bytes]], now: Any = time.time
) -> AsyncIterator[tuple[ObservedDaemon, Path]]:
    daemon = ObservedDaemon(Log(tmp_path / "log.db"), executors, now=now)
    sock = tmp_path / "c.sock"
    server = await daemon.listen(sock)
    try:
        yield daemon, sock
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=5)
        server.close()
        if daemon.timer:
            daemon.timer.cancel()
        for t in list(daemon.running):
            t.cancel()


def base_env(home: Path, workdir: Path, origin: Path) -> dict[str, str]:
    return {"PATH": os.environ["PATH"], "HOME": str(home), "EVAL_CWD": str(workdir), "EVAL_REPO": str(origin)}


async def noop_title(id: str, effect: Effect, state: State) -> Outcome:
    return "titled", effect.data["about"], {"title": "eval", "text": effect.data["text"]}


async def noop_release(id: str, effect: Effect, state: State) -> Outcome:
    return "host.released", effect.data["release"], {}


async def run_cli(*argv: str, cwd: Path, env: Mapping[str, str]) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(ARM),
        *argv,
        cwd=str(cwd),
        env=dict(env),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await asyncio.wait_for(proc.communicate(), timeout=15.0)
    return proc.returncode or 0, out.decode(), err.decode()


def test_eval_arm_stays_within_80_formatted_lines() -> None:
    assert len(ARM.read_text().splitlines()) <= 80
    ruff = Path(sys.executable).parent / "ruff"
    if ruff.is_file():
        res = subprocess.run([str(ruff), "format", "--check", str(ARM)], capture_output=True, text=True)
        assert res.returncode == 0, res.stdout + res.stderr


async def test_eval_arm_result_pushed_checkout_and_failed_check(tmp_path: Path) -> None:
    origin, workdir, base, good, bad = make_repos(tmp_path)
    clock, children, active, owner_stops = [1000.0], [], {}, {}
    pi_tok = {
        "anthropic/claude-haiku-5-5/input": 1000,
        "anthropic/claude-haiku-5-5/cache_write": 250,
        "anthropic/claude-haiku-5-5/output": 300,
        "anthropic/claude-haiku-5-5/cache_read": 4000,
    }
    cc_tok = {
        "claude-haiku-5-5/input": 2000,
        "claude-haiku-5-5/cache_write": 500,
        "claude-haiku-5-5/output": 400,
        "claude-haiku-5-5/cache_read": 6000,
    }
    owner_specs = iter(
        [
            {
                "local": True,
                "end": 1013.0,
                "dollars": 0.004,
                "tokens": {"gpt-6.3-astra/input": 200, "gpt-6.3-astra/output": 50, "gpt-6.3-astra/cache_read": 500},
            },
            {
                "local": False,
                "end": 2018.5,
                "dollars": 0.003,
                "tokens": {"gpt-6.3-astra/input": 100, "gpt-6.3-astra/output": 25, "gpt-6.3-astra/cache_read": 250},
            },
        ]
    )
    worker_specs = iter(
        [
            {"local": True, "end": 1012.5, "head": good, "dollars": 0.0175, "tokens": pi_tok},
            {"local": False, "end": 2018.25, "head": bad, "dollars": 0.032, "tokens": cc_tok},
        ]
    )

    async def start(id: str, effect: Effect, state: State) -> Outcome:
        rid, is_owner = effect.data["run"], effect.data["role"] == "owner"
        spec = next(owner_specs if is_owner else worker_specs)
        child = subprocess.Popen([sys.executable, "-c", "import signal; signal.pause()"]) if spec["local"] else None
        if child is not None:
            children.append(child)
        active[rid] = (spec, child, is_owner)
        if is_owner:
            owner_stops[rid] = asyncio.Event()
        data: dict[str, Any] = {"host": "local" if spec["local"] else "box-1", "stream": str(tmp_path / f"{rid}.jsonl")}
        return "run.started", rid, data | ({"pid": child.pid} if child is not None else {})

    async def follow(id: str, effect: Effect, state: State) -> Outcome | None:
        rid = effect.data["run"]
        spec, child, is_owner = active[rid]
        if is_owner:
            await owner_stops[rid].wait()
            return None
        if child is not None:
            await daemon.wait_shows(rid, 2)
            child.terminate()
            child.wait(timeout=5)
        clock[0] = spec["end"]
        return "run.ended", rid, {"outcome": "ok", **{k: spec[k] for k in ("head", "dollars", "tokens")}}

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        rid = effect.data["run"]
        spec, child, _ = active[rid]
        if child is not None and child.poll() is None:
            child.terminate()
            child.wait(timeout=5)
        if ev := owner_stops.get(rid):
            ev.set()
        clock[0] = spec["end"]
        return "run.ended", rid, {"outcome": "stopped", "dollars": spec["dollars"], "tokens": spec["tokens"]}

    env = base_env(tmp_path / "home", workdir, origin)
    check = '[ "$(cat data.txt)" = fixed ]'
    execs = {
        "run.start": start,
        "run.follow": follow,
        "run.stop": stop_run,
        "host.release": noop_release,
        "title": noop_title,
    }
    async with serve_daemon(tmp_path, execs, children, lambda: clock[0]) as (daemon, sock):
        common = ("--socket", str(sock), "--lane", "eval-pi", "--prompt", "Fix data.txt")
        rc, out, err = await run_cli(
            *common, "--model", "pi:anthropic/claude-haiku-5-5", "--ref", base, "--check", check, cwd=workdir, env=env
        )
        assert rc == 0 and len(out.strip().splitlines()) == 1, err
        got = json.loads(out)
        assert got["ok"] is True and got["seconds"] == pytest.approx(13.0) and got["dollars"] == pytest.approx(0.0215)
        assert (got["input_tokens"], got["output_tokens"], got["cache_read_tokens"]) == (1450, 350, 4500)
        assert (
            got["mac_processes"]["peak"] >= 1 and got["mac_processes"]["end"] == 0 and got["mac_processes"]["commands"]
        )
        assert all(c.poll() is not None for c in children)
        assert (workdir / "data.txt").read_text() == "fixed\n"

        clock[0] = 2000.0
        git_run(workdir, "checkout", "-q", "--detach", base)
        rc2, out2, err2 = await run_cli(*common, "--model", "claude-haiku-5-5", "--check", check, cwd=workdir, env=env)
        assert rc2 == 0, err2
        got2 = json.loads(out2)
        assert (
            got2["ok"] is False and got2["seconds"] == pytest.approx(18.5) and got2["dollars"] == pytest.approx(0.035)
        )
        assert (got2["input_tokens"], got2["output_tokens"], got2["cache_read_tokens"]) == (2600, 425, 6250)
        assert got2["mac_processes"] == {"peak": 0, "end": 0, "commands": []}
        assert (workdir / "data.txt").read_text() == "broken\n"
        assert "lane-main" not in daemon.state.subjects and not daemon.state.defects


async def test_eval_arm_budget_kill_and_sigterm_report_partial_spend(tmp_path: Path) -> None:
    origin, workdir, _, good, _ = make_repos(tmp_path)
    children, by_rid, stops = [], {}, {}
    alive_ready, alive_rid, mode = asyncio.Event(), [], iter(["dollars", "owner_over", "wall"])
    owner_starts: list[str] = []

    async def start(id: str, effect: Effect, state: State) -> Outcome:
        rid = effect.data["run"]
        if effect.data["role"] == "owner":
            owner_starts.append(rid)
            stops[rid] = asyncio.Event()
            return "run.started", rid, {"host": "box-1", "stream": str(tmp_path / f"{rid}.jsonl")}
        child = subprocess.Popen([sys.executable, "-c", "import signal; signal.pause()"])
        children.append(child)
        by_rid[rid], stops[rid] = child, asyncio.Event()
        return "run.started", rid, {"host": "local", "pid": child.pid, "stream": str(tmp_path / f"{rid}.jsonl")}

    async def follow(id: str, effect: Effect, state: State) -> Outcome | None:
        rid = effect.data["run"]
        if rid in owner_starts:
            await stops[rid].wait()
            return None
        await daemon.wait_shows(rid, 1)
        kind = next(mode)
        if kind == "dollars":
            tok = {"m/input": 800, "m/cache_write": 200, "m/output": 150, "m/cache_read": 3000}
            daemon.submit("run.alive", rid, {"dollars": 0.08, "tokens": tok})
        elif kind == "owner_over":
            child = by_rid[rid]
            child.terminate()
            child.wait(timeout=5)
            return "run.ended", rid, {"outcome": "ok", "head": good, "dollars": 0.04, "tokens": {"m/input": 300}}
        else:
            daemon.submit("run.alive", rid, {"dollars": 0.02, "tokens": {"m/input": 400, "m/output": 80}})
            alive_rid.append(rid)
            alive_ready.set()
        await stops[rid].wait()
        return None

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        rid = effect.data["run"]
        if (child := by_rid.get(rid)) and child.poll() is None:
            child.terminate()
            child.wait(timeout=5)
        if ev := stops.get(rid):
            ev.set()
        extra = {"dollars": 0.02, "tokens": {"owner/input": 100}} if rid in owner_starts else {}
        return "run.ended", rid, {"outcome": "stopped"} | extra

    env = base_env(tmp_path / "home", workdir, origin)
    execs = {
        "run.start": start,
        "run.follow": follow,
        "run.stop": stop_run,
        "host.release": noop_release,
        "title": noop_title,
    }
    async with serve_daemon(tmp_path, execs, children) as (daemon, sock):
        args = ("--socket", str(sock), "--lane", "eval-budget", "--prompt", "Work")
        rc, out, err = await run_cli(*args, "--check", "true", cwd=workdir, env=env | {"EVAL_MAX_DOLLARS": "0.05"})
        assert rc == 0, err
        got = json.loads(out)
        assert got["ok"] is False and got["dollars"] == pytest.approx(0.08)
        assert (got["input_tokens"], got["output_tokens"], got["cache_read_tokens"]) == (1000, 150, 3000)
        assert got["mac_processes"]["peak"] >= 1 and got["mac_processes"]["end"] == 0
        assert any(t.outcome == "stopped" and t.why == "eval dollars budget" for t in daemon.state.of(Task))
        assert owner_starts == [] and all(c.poll() is not None for c in children)

        rc_o, out_o, err_o = await run_cli(
            *args, "--check", "true", cwd=workdir, env=env | {"EVAL_MAX_DOLLARS": "0.05"}
        )
        assert rc_o == 0, err_o
        got_o = json.loads(out_o)
        assert got_o["ok"] is False and got_o["dollars"] == pytest.approx(0.06) and got_o["input_tokens"] == 400
        assert len(owner_starts) == 1

        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            str(ARM),
            *args,
            cwd=str(workdir),
            env=dict(env | {"EVAL_MAX_DOLLARS": "1.0"}),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        await asyncio.wait_for(alive_ready.wait(), timeout=5.0)
        rid = alive_rid[0]
        await daemon.wait_shows(rid, daemon.shows[rid] + 1)
        t_sig = time.monotonic()
        proc.terminate()
        out2, err2 = await asyncio.wait_for(proc.communicate(), timeout=5.0)
        assert time.monotonic() - t_sig < 0.8 and proc.returncode == 0, err2.decode()
        got2 = json.loads(out2.decode())
        assert got2["ok"] is False and got2["dollars"] == pytest.approx(0.02)
        assert (got2["input_tokens"], got2["output_tokens"]) == (400, 80)
        assert any(t.outcome == "stopped" and t.why == "eval wall budget" for t in daemon.state.of(Task))
        assert len(owner_starts) == 1 and "lane-main" not in daemon.state.subjects and not daemon.state.defects


async def test_eval_arm_refuses_live_daemon_and_non_eval_lanes(tmp_path: Path) -> None:
    fake_home = tmp_path / "home"
    live_sock = fake_home / ".local" / "state" / "cc-unichat" / "ccu.sock"
    live_sock.parent.mkdir(parents=True)
    env = {"PATH": os.environ["PATH"], "HOME": str(fake_home)}

    rc, _, err = await run_cli("--socket", str(live_sock), "--prompt", "hi", cwd=tmp_path, env=env)
    assert rc != 0 and "refusing live daemon" in err

    async with serve_daemon(tmp_path, {}, []) as (daemon, sock):
        rc2, _, err2 = await run_cli(
            "--socket", str(sock), "--lane", "lane-main", "--prompt", "hi", cwd=tmp_path, env=env
        )
        assert rc2 != 0 and "non-eval lane" in err2 and daemon.state.seq == 0

        daemon.submit("lane.configured", "lane-main", {})
        rc3, _, err3 = await run_cli(
            "--socket", str(sock), "--lane", "eval-test", "--prompt", "hi", cwd=tmp_path, env=env
        )
        assert rc3 != 0 and "non-eval lanes" in err3
        assert list(daemon.state.of(Task)) == [] and list(daemon.state.of(Run)) == []
