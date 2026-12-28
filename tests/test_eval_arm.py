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

from cc_unichat import run as ccu_run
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
    ruff = Path(sys.executable).parent / "ruff"
    res = subprocess.run([str(ruff), "format", "--check", str(ARM)], capture_output=True, text=True)
    assert res.returncode == 0, res.stdout + res.stderr
    assert len(ARM.read_text().splitlines()) <= 80


async def test_eval_arm_pushing_and_non_push_roles_with_effort_and_metadata(tmp_path: Path) -> None:
    origin, workdir, base, good, _ = make_repos(tmp_path)
    clock, children, active, owner_stops = [1000.0], [], {}, {}
    pi_tok = {
        "claude-haiku-5-5/input": 1000,
        "claude-haiku-5-5/cache_write": 250,
        "claude-haiku-5-5/output": 300,
        "claude-haiku-5-5/cache_read": 4000,
    }
    res_tok = {
        "claude-opus-5-6/input": 2000,
        "claude-opus-5-6/cache_write": 500,
        "claude-opus-5-6/output": 400,
        "claude-opus-5-6/cache_read": 6000,
    }
    own_tok = {"gpt-6.3-astra/input": 200, "gpt-6.3-astra/output": 50, "gpt-6.3-astra/cache_read": 500}
    owner_specs = iter(
        [
            {"local": True, "end": 1013.0, "dollars": 0.004, "tokens": own_tok, "model": "gpt-6.3-astra"},
            {"local": False, "end": 1510.0, "dollars": 0.002, "tokens": own_tok, "model": "gpt-6.3-astra"},
            {"local": False, "end": 2018.5, "dollars": 0.003, "tokens": own_tok, "model": "gpt-6.3-astra"},
            {"local": False, "end": 2510.0, "dollars": 0.001, "tokens": own_tok, "model": "gpt-6.3-astra"},
        ]
    )
    worker_specs = iter(
        [
            {
                "local": True,
                "end": 1012.5,
                "head": good,
                "result": "fixed",
                "model": "claude-haiku-5-5",
                "driver": "pi",
                "dollars": 0.0175,
                "tokens": pi_tok,
            },
            {
                "local": False,
                "end": 1509.0,
                "head": None,
                "result": "no push",
                "model": "claude-haiku-5-5",
                "dollars": 0.01,
                "tokens": pi_tok,
            },
            {
                "local": True,
                "end": 2018.25,
                "head": None,
                "result": "finding: cache hit 92%\n",
                "model": "claude-opus-5-6",
                "dollars": 0.032,
                "tokens": res_tok,
            },
            {
                "local": True,
                "end": 2509.0,
                "head": None,
                "result": "   ",
                "model": "claude-opus-5-6",
                "dollars": 0.005,
                "tokens": res_tok,
            },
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
        data: dict[str, Any] = {
            "host": "local" if spec["local"] else "box-1",
            "stream": str(tmp_path / f"{rid}.jsonl"),
            "model": spec["model"],
        }
        if "driver" in spec:
            data["driver"] = spec["driver"]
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
        out = {"outcome": "ok", **{k: spec[k] for k in ("result", "model", "dollars", "tokens")}}
        return "run.ended", rid, out | ({"head": spec["head"]} if spec["head"] else {})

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
    execs = {
        "run.start": start,
        "run.follow": follow,
        "run.stop": stop_run,
        "host.release": noop_release,
        "title": noop_title,
    }
    async with serve_daemon(tmp_path, execs, children, lambda: clock[0]) as (daemon, sock):
        base_args = ("--socket", str(sock), "--lane", "eval-roles", "--prompt", "Run task")
        rc, out, err = await run_cli(
            *base_args,
            "--role",
            "builder",
            "--model",
            "pi:anthropic/claude-haiku-5-5",
            "--effort",
            "xhigh",
            "--ref",
            base,
            cwd=workdir,
            env=env,
        )
        assert rc == 0 and len(out.strip().splitlines()) == 1, err
        got = json.loads(out)
        assert got["ok"] is True and got["seconds"] == pytest.approx(13.0) and got["dollars"] == pytest.approx(0.0215)
        assert (got["input_tokens"], got["output_tokens"], got["cache_read_tokens"]) == (1450, 350, 4500)
        assert (got["model"], got["driver"], got["host"], got["effort"]) == ("claude-haiku-5-5", "pi", "local", "xhigh")
        assert got["mac_processes"]["peak"] >= 1 and got["mac_processes"]["end"] == 0
        assert (workdir / "data.txt").read_text() == "fixed\n" and not (workdir / ".eval-reply.txt").exists()
        t1 = next(t for t in daemon.state.of(Task) if t.role == "builder")
        assert t1.effort == "xhigh" and t1.needs["max_rework"] == 2

        clock[0] = 1500.0
        git_run(workdir, "checkout", "-q", "--detach", base)
        rc_np, out_np, err_np = await run_cli(*base_args, "--role", "builder", cwd=workdir, env=env)
        assert rc_np == 0, err_np
        got_np = json.loads(out_np)
        assert got_np["ok"] is False and got_np["driver"] == "claude" and got_np["host"] == "box-1"
        assert got_np["effort"] == "high" and not (workdir / ".eval-reply.txt").exists()

        clock[0] = 2000.0
        rc_r, out_r, err_r = await run_cli(
            *base_args, "--role", "research", "--model", "claude-opus-5-6", cwd=workdir, env=env
        )
        assert rc_r == 0, err_r
        got_r = json.loads(out_r)
        assert got_r["ok"] is True and got_r["seconds"] == pytest.approx(18.5)
        assert got_r["dollars"] == pytest.approx(0.035)
        assert (got_r["input_tokens"], got_r["output_tokens"], got_r["cache_read_tokens"]) == (2700, 450, 6500)
        assert (got_r["model"], got_r["driver"], got_r["host"], got_r["effort"]) == (
            "claude-opus-5-6",
            "claude",
            "local",
            "medium",
        )
        assert (workdir / ".eval-reply.txt").read_text() == "finding: cache hit 92%\n"
        assert (workdir / "data.txt").read_text() == "initial\n"

        (workdir / ".eval-reply.txt").unlink()
        clock[0] = 2500.0
        rc_e, out_e, err_e = await run_cli(*base_args, "--role", "research", cwd=workdir, env=env)
        assert rc_e == 0, err_e
        assert json.loads(out_e)["ok"] is False and not (workdir / ".eval-reply.txt").exists()
        assert "lane-main" not in daemon.state.subjects and not daemon.state.defects


async def test_eval_arm_coordinator_config_wakes_inbox_and_subsequent_turn(tmp_path: Path) -> None:
    origin, workdir, _, _, _ = make_repos(tmp_path)
    children, resident_by_lane, active, seen = [], {}, {}, {"wakes": [], "inbox": [], "steers": 0}
    turns = {"pi": 0, "astra": 0}

    async def start(id: str, effect: Effect, state: State) -> Outcome:
        rid, role, lid = effect.data["run"], effect.data["role"], effect.data["lane"]
        stream = str(tmp_path / f"{rid}.jsonl")
        if role == "owner" and state[lid].driver == "pi":
            child = resident_by_lane.get(lid)
            if child is None or child.poll() is not None:
                child = subprocess.Popen([sys.executable, "-c", "import signal; signal.pause()"])
                children.append(child)
                resident_by_lane[lid] = child
            turns["pi"] += 1
            active[rid] = ("pi", turns["pi"], lid, child)
            info = {"host": "local", "pid": child.pid, "stream": stream, "driver": "pi", "model": "claude-opus-5-6"}
            return "run.started", rid, info | {"session": f"sid-{lid}"}
        if role == "owner":
            turns["astra"] += 1
            active[rid] = ("astra", turns["astra"], lid, None)
            return "run.started", rid, {"host": "local", "stream": stream, "model": "gpt-6.3-astra"}
        active[rid] = ("worker", 1, lid, None)
        return "run.started", rid, {"host": "local", "stream": stream, "model": "claude-opus-5-6"}

    async def follow(id: str, effect: Effect, state: State) -> Outcome | None:
        rid = effect.data["run"]
        kind, turn, lid, _ = active[rid]
        await daemon.wait_shows(rid, 2)
        if kind == "pi" and turn == 1:
            daemon.submit("cci.record", "cci:ccu", {"seq": 1, "to": [lid], "text": "report ready"})
            seen["wakes"].append(daemon.state.seq)
            tok = {"claude-opus-5-6/input": 100, "claude-opus-5-6/output": 20}
            out = {"outcome": "ok", "model": "claude-opus-5-6", "result": "turn 1", "scoped": True}
            return "run.ended", rid, out | {"dollars": 0.01, "tokens": tok}
        if kind == "pi" and turn == 2:
            tok = {"claude-opus-5-6/input": 200, "claude-opus-5-6/output": 40}
            out = {
                "outcome": "ok",
                "model": "claude-opus-5-6",
                "result": "pi coordinator final synthesis",
                "scoped": True,
            }
            return "run.ended", rid, out | {"dollars": 0.015, "tokens": tok}
        if kind == "astra" and turn == 1:
            ask_id = next(iter(state[rid].asks))
            res = daemon.answer(
                {"kind": "task", "subject": ask_id, "data": {"brief": "inspect", "role": "research", "run": rid}}
            )
            assert "seq" in res
            w_rid = next(r.id for r in daemon.state.of(Run) if r.role == "research" and r.lane == lid)
            daemon.submit("tell", w_rid, {"text": "interim note"})
            seen["inbox"].append(daemon.state.seq)
            tok = {"gpt-6.3-astra/input": 150, "gpt-6.3-astra/output": 30}
            return (
                "run.ended",
                rid,
                {"outcome": "ok", "model": "gpt-6.3-astra", "result": "dispatched", "dollars": 0.01, "tokens": tok},
            )
        if kind == "worker":
            tok = {"claude-opus-5-6/input": 300, "claude-opus-5-6/output": 60}
            return (
                "run.ended",
                rid,
                {
                    "outcome": "ok",
                    "model": "claude-opus-5-6",
                    "result": "worker findings",
                    "dollars": 0.012,
                    "tokens": tok,
                },
            )
        tok = {"gpt-6.3-astra/input": 250, "gpt-6.3-astra/output": 50}
        out = {"outcome": "ok", "model": "gpt-6.3-astra", "result": "astra coordinator final verdict"}
        return "run.ended", rid, out | {"dollars": 0.02, "tokens": tok}

    async def steer_run(id: str, effect: Effect, state: State) -> Outcome | None:
        seen["steers"] += 1
        return None

    async def stop_lane_res(id: str, effect: Effect, state: State) -> Outcome | None:
        if (child := resident_by_lane.pop(effect.data["lane"], None)) and child.poll() is None:
            child.terminate()
            child.wait(timeout=5)
        return None

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        rid = effect.data["run"]
        if (info := active.get(rid)) and info[3] is not None and info[3].poll() is None:
            info[3].terminate()
            info[3].wait(timeout=5)
        return "run.ended", rid, {"outcome": "stopped"}

    env = base_env(tmp_path / "home", workdir, origin)
    execs = {
        "run.start": start,
        "run.follow": follow,
        "run.stop": stop_run,
        "run.steer": steer_run,
        "lane.stop": stop_lane_res,
        "host.release": noop_release,
        "title": noop_title,
    }
    async with serve_daemon(tmp_path, execs, children) as (daemon, sock):
        rc_bad, _, err_bad = await run_cli(
            "--socket",
            str(sock),
            "--lane",
            "eval-coord",
            "--role",
            "owner",
            "--effort",
            "high",
            "--prompt",
            "Go",
            cwd=workdir,
            env=env,
        )
        assert rc_bad != 0 and "owner effort" in err_bad

        rc, out, err = await run_cli(
            "--socket",
            str(sock),
            "--lane",
            "eval-pi-coord",
            "--role",
            "owner",
            "--model",
            "pi:anthropic/claude-opus-5-6",
            "--prompt",
            "Coordinate release",
            cwd=workdir,
            env=env,
        )
        assert rc == 0, err
        got = json.loads(out)
        pi_lane = next(k for k in daemon.state.subjects if k.startswith("eval-pi-coord-"))
        assert daemon.state[pi_lane].model == "pi:anthropic/claude-opus-5-6"
        assert got["ok"] is True and got["turns"] == 2 and got["dollars"] == pytest.approx(0.025)
        assert got["wakes"] == seen["wakes"] and got["inbox"] == seen["wakes"] and seen["steers"] >= 1
        assert (got["model"], got["driver"], got["host"], got["effort"]) == ("claude-opus-5-6", "pi", "local", "medium")
        assert got["mac_processes"]["peak"] >= 1 and got["mac_processes"]["end"] == 0
        assert (workdir / ".eval-reply.txt").read_text() == "pi coordinator final synthesis"

        (workdir / ".eval-reply.txt").unlink()
        rc2, out2, err2 = await run_cli(
            "--socket",
            str(sock),
            "--lane",
            "eval-astra-coord",
            "--role",
            "owner",
            "--prompt",
            "Coordinate check",
            cwd=workdir,
            env=env,
        )
        assert rc2 == 0, err2
        got2 = json.loads(out2)
        assert got2["ok"] is True and got2["turns"] == 2 and got2["dollars"] == pytest.approx(0.042)
        assert got2["inbox"] == seen["inbox"] and got2["wakes"] == []
        assert (got2["model"], got2["driver"], got2["host"], got2["effort"]) == (
            "gpt-6.3-astra",
            "codex",
            "local",
            "medium",
        )
        assert (workdir / ".eval-reply.txt").read_text() == "astra coordinator final verdict"
        assert "lane-main" not in daemon.state.subjects and not daemon.state.defects


async def test_eval_arm_pi_stream_feeds_cost_and_budget_kills(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    origin, workdir, _, good, _ = make_repos(tmp_path)
    children, by_rid, stops, streams = [], {}, {}, {}
    alive_ready, alive_rid, mode = asyncio.Event(), [], iter(["pi_dollars", "owner_over", "wall"])
    owner_starts: list[str] = []
    cost_calls: list[tuple[float, dict[str, int]]] = []
    real_cost = ccu_run.cost

    def spy_cost(message: Mapping[str, Any]) -> tuple[float, dict[str, int]]:
        res = real_cost(message)
        cost_calls.append(res)
        return res

    monkeypatch.setattr(ccu_run, "cost", spy_cost)
    monkeypatch.setattr(ccu_run, "ALIVE", 0.01)
    monkeypatch.setattr(ccu_run, "STEP", 0.01)

    async def start(id: str, effect: Effect, state: State) -> Outcome:
        rid = effect.data["run"]
        if effect.data["role"] == "owner":
            owner_starts.append(rid)
            stops[rid] = asyncio.Event()
            return "run.started", rid, {"host": "box-1", "stream": str(tmp_path / f"{rid}.jsonl")}
        child = subprocess.Popen([sys.executable, "-c", "import signal; signal.pause()"])
        children.append(child)
        by_rid[rid], stops[rid] = child, asyncio.Event()
        kind = next(mode)
        stream = tmp_path / f"{rid}.jsonl"
        streams[rid] = (kind, stream)
        extra: dict[str, Any] = {}
        if kind == "pi_dollars":
            head = {"type": "ccu.start", "driver": "pi", "host": "local", "model": "claude-opus-5-6"}
            usage = {"input": 5000, "output": 1000, "cacheRead": 20000, "cacheWrite": 4000, "cacheWrite1h": 1000}
            msg = {
                "type": "message_end",
                "message": {
                    "role": "assistant",
                    "model": "claude-opus-5-6",
                    "responseId": "pi-m1",
                    "stopReason": "toolUse",
                    "content": [{"type": "text", "text": "reading"}],
                    "usage": usage,
                },
            }
            stream.write_text(json.dumps(head) + "\n" + json.dumps(msg) + "\n")
            extra = {"driver": "pi", "model": "claude-opus-5-6"}
        return "run.started", rid, {"host": "local", "pid": child.pid, "stream": str(stream)} | extra

    async def follow(id: str, effect: Effect, state: State) -> Outcome | None:
        rid = effect.data["run"]
        if rid in owner_starts:
            await stops[rid].wait()
            return None
        kind, stream = streams[rid]
        if kind == "pi_dollars":
            head = json.loads(stream.read_text().splitlines()[0])
            never = asyncio.Event()
            with stream.open("rb") as spool:
                return await ccu_run.appended(
                    spool, state[rid], effect.data["offset"], never.wait, head=head, stream=stream
                )
        await daemon.wait_shows(rid, 1)
        if kind == "owner_over":
            child = by_rid[rid]
            child.terminate()
            child.wait(timeout=5)
            return "run.ended", rid, {"outcome": "ok", "head": good, "dollars": 0.04, "tokens": {"m/input": 300}}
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
        extra = {"dollars": 0.02, "tokens": {"gpt-6.3-astra/input": 100}} if rid in owner_starts else {}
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
        rc, out, err = await run_cli(*args, cwd=workdir, env=env | {"EVAL_MAX_DOLLARS": "0.05"})
        assert rc == 0, err
        got = json.loads(out)
        assert cost_calls and cost_calls[0][0] == pytest.approx(0.067)
        assert got["ok"] is False and got["killed"] == "dollars" and got["dollars"] == pytest.approx(0.067)
        assert (got["input_tokens"], got["output_tokens"], got["cache_read_tokens"]) == (9000, 1000, 20000)
        assert (got["model"], got["driver"]) == ("claude-opus-5-6", "pi")
        assert got["mac_processes"]["peak"] >= 1 and got["mac_processes"]["end"] == 0
        assert any(t.outcome == "stopped" and t.why == "eval dollars budget" for t in daemon.state.of(Task))
        assert owner_starts == [] and all(c.poll() is not None for c in children)

        rc_o, out_o, err_o = await run_cli(*args, cwd=workdir, env=env | {"EVAL_MAX_DOLLARS": "0.05"})
        assert rc_o == 0, err_o
        got_o = json.loads(out_o)
        assert got_o["ok"] is False and got_o["killed"] == "dollars"
        assert got_o["dollars"] == pytest.approx(0.06) and got_o["input_tokens"] == 400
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
        assert got2["ok"] is False and got2["killed"] == "wall" and got2["dollars"] == pytest.approx(0.02)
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
