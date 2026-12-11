from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, context, run, spend, web
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome, Refused
from cc_unichat.log import Log
from cc_unichat.model import Effect, Record, Run, State, until
from cc_unichat.reduce import RULES
from cc_unichat.sim.grade import dangling, stalled


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(cwd), *args], check=True, capture_output=True, text=True).stdout.strip()


def init_docs_repo(tmp_path: Path) -> tuple[Path, Path]:
    origin, clone = tmp_path / "origin.git", tmp_path / "clone"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    subprocess.run(["git", "clone", "-q", str(origin), str(clone)], check=True)
    git(clone, "config", "user.email", "t@example.com")
    git(clone, "config", "user.name", "Test")
    return origin, clone


def replay(log: Log, state: State, events: list[tuple[float, str, str, dict[str, Any]]]) -> tuple[State, list[Effect]]:
    out: list[Effect] = []
    for at, kind, subject, data in events:
        state, box = log.append(state, at, kind, subject, data)
        out.extend(effect for _, effect in box)
    return state, out


@pytest.mark.anyio
async def test_quiet_window_queues_explicit_and_running_task_puts_without_affecting_other_lanes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    for proj in ("proj-a", "proj-b", "proj-c"):
        (clone / f"context/{proj}").mkdir(parents=True)
        (clone / f"context/{proj}/PRIMER.md").write_text(f"# {proj}\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "init")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    head_sha = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)

    gh_calls: list[tuple[str, ...]] = []
    pr_num = 10

    async def fake_gh(*argv: str) -> str:
        nonlocal pr_num
        gh_calls.append(argv)
        if argv[:2] == ("pr", "create"):
            pr_num += 1
            return f"https://github.com/o/docs/pull/{pr_num}\n"
        return ""

    monkeypatch.setattr(context, "gh", fake_gh)

    async def fake_channel(id: str, effect: Effect, state: State) -> Outcome:
        return "lane.configured", effect.data["lane"], {"channel": f"C-{effect.data['lane']}"}

    async def fake_title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    async def fake_run(id: str, effect: Effect, state: State) -> Outcome:
        return None

    daemon = Daemon(
        Log(tmp_path / "log.db"),
        {
            "context.write": context.write,
            "context.read": context.read,
            "channel.create": fake_channel,
            "title": fake_title,
            "run.start": fake_run,
        },
    )

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            for lid, proj in (("lane-a", "proj-a"), ("lane-b", "proj-b"), ("lane-c", "proj-c")):
                res = await asyncio.to_thread(
                    CliRunner().invoke,
                    cli.main,
                    ["lane", lid, "--model", "fable", "--context", f"o/docs:context/{proj}"],
                )
                assert res.exit_code == 0, res.output
                await drain()

            # Open PR #11 on lane-a BEFORE enabling quiet window (must not be retracted).
            pre_file = tmp_path / "pre.md"
            pre_file.write_text("---\nkind: chunk\ncites: [RQ001]\n---\n# Pre-hold chunk\n")
            pre_res = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(pre_file), "--lane", "lane-a"]
            )
            assert pre_res.exit_code == 0, pre_res.output
            pre_reply = json.loads(pre_res.stdout)
            assert pre_reply["id"] == "proj-a/CH01" and "status" not in pre_reply
            await drain()
            assert daemon.state["proj-a/CH01"].status == "pending" and daemon.state["proj-a/CH01"].pr == 11

            # Start already-running tasks in lane-a and lane-b BEFORE enabling quiet window.
            daemon.submit("lane.asked", "lane-a", {"text": "Work in lane A"})
            ask_a = f"ask-{daemon.state.seq}"
            daemon.submit("task", ask_a, {"brief": "Already running A", "role": "research"})
            task_a_run = f"run-{daemon.state.seq}"
            daemon.submit("lane.asked", "lane-b", {"text": "Work in lane B"})
            ask_b = f"ask-{daemon.state.seq}"
            daemon.submit("task", ask_b, {"brief": "Already running B", "role": "research"})
            task_b_run = f"run-{daemon.state.seq}"
            await drain()

            # Enable opt-in quiet window on lane-a and lane-c; lane-b stays default (unheld).
            gh_calls.clear()
            hold_a = await asyncio.to_thread(CliRunner().invoke, cli.main, ["lane", "lane-a", "--context-puts", "hold"])
            hold_c = await asyncio.to_thread(CliRunner().invoke, cli.main, ["lane", "lane-c", "--context-puts", "hold"])
            assert hold_a.exit_code == 0 and json.loads(hold_a.output)["context_held"] is True
            assert hold_c.exit_code == 0 and json.loads(hold_c.output)["context_held"] is True
            assert daemon.state["lane-a"].context_held is True
            assert daemon.state["lane-b"].context_held is False
            assert daemon.state["proj-a/CH01"].pr == 11 and daemon.state["proj-a/CH01"].status == "pending"
            assert gh_calls == []

            # Other lane.configured updates must not silently release the hold.
            brief_res = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["lane", "lane-a", "--brief", "still holding"]
            )
            assert brief_res.exit_code == 0 and daemon.state["lane-a"].context_held is True

            # Cross-lane run cannot release lane-a.
            cross = daemon.answer(
                {"kind": "lane.configured", "subject": "lane-a", "data": {"run": task_b_run, "context_held": False}}
            )
            assert cross == {"refused": "lane-a is outside this run's lane"}
            assert daemon.state["lane-a"].context_held is True

            # 1) Explicit batched context put on lane-a is acknowledged as queued without publishing.
            q1, q2 = tmp_path / "q1.md", tmp_path / "q2.md"
            q1.write_text("---\nkind: chunk\ncites: [RQ001]\n---\n# Queued chunk\n")
            q2.write_text("---\nkind: master-plan\ncites: [RQ001]\n---\n# Master\n")
            put_a1 = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["context", "put", str(q1), str(q2), "--lane", "lane-a", "--read", head_sha],
            )
            assert put_a1.exit_code == 0, put_a1.output
            rep_a1 = json.loads(put_a1.output)
            assert rep_a1["status"] == "queued" and rep_a1["op"].startswith("ctx-op-")
            assert len(rep_a1["records"]) == 2

            # 2) Explicit context put from ALREADY-RUNNING task in lane-a (via CCU_RUN, no --lane) is queued.
            q_task = tmp_path / "task_obs.md"
            q_task.write_text("---\nkind: observation\n---\n# From running task\n")
            put_a2 = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["context", "put", str(q_task), "--read", head_sha],
                env={"CCU_RUN": task_a_run},
            )
            assert put_a2.exit_code == 0, put_a2.output
            rep_a2 = json.loads(put_a2.output)
            assert rep_a2["status"] == "queued" and rep_a2["id"] == "proj-a/OB001"

            # 3) Root-idless put on lane-a is also queued.
            q_brief = tmp_path / "brief.md"
            q_brief.write_text("# Updated brief\n")
            put_a3 = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["context", "put", str(q_brief), "--lane", "lane-a", "--read", head_sha],
            )
            assert put_a3.exit_code == 0, put_a3.output
            rep_a3 = json.loads(put_a3.output)
            assert rep_a3["status"] == "queued" and rep_a3["op"].startswith("ctx-op-")

            # 4) Queue one put on held lane-c (must stay queued when lane-a releases).
            qc = tmp_path / "qc.md"
            qc.write_text("---\nkind: observation\n---\n# Lane C obs\n")
            put_c = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(qc), "--lane", "lane-c"]
            )
            assert put_c.exit_code == 0 and json.loads(put_c.output)["status"] == "queued"
            rep_c = json.loads(put_c.output)

            await drain()
            assert gh_calls == []
            assert daemon.state["proj-a/CH02"].status == "queued" and daemon.state["proj-a/CH02"].pr is None
            assert daemon.state["proj-a/master"].status == "queued" and daemon.state["proj-a/OB001"].status == "queued"
            assert daemon.state["proj-a/OB001"].run == task_a_run
            assert [e.data["op"] for _, e in daemon.writes("lane-a")] == [rep_a1["op"], rep_a2["op"], rep_a3["op"]]
            assert all(e.data["read"] == head_sha for _, e in daemon.writes("lane-a"))

            # Visible state in projection and `ccu show` live summary.
            assert run.projection(daemon.state, "lane-a")["subject"]["context_held"] is True
            assert "context-held" in spend.live(daemon.state, 100.0)

            # Unaffected lane-b publishes immediately with unchanged unheld reply format.
            qb = tmp_path / "qb.md"
            qb.write_text("---\nkind: chunk\ncites: [RQ001]\n---\n# Lane B immediate\n")
            put_b = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(qb), "--lane", "lane-b"]
            )
            assert put_b.exit_code == 0
            rep_b = json.loads(put_b.stdout)
            assert rep_b["id"] == "proj-b/CH01" and "status" not in rep_b and "op" not in rep_b
            await drain()
            assert daemon.state["proj-b/CH01"].pr == 12
            assert len([c for c in gh_calls if c[:2] == ("pr", "create")]) == 1
            assert daemon.state["proj-a/CH02"].status == "queued" and daemon.state["proj-a/OB001"].status == "queued"

            # Release lane-a: publishes lane-a's 3 queued puts ONCE in strict FIFO order; lane-c stays queued.
            gh_calls.clear()
            rel_a = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["lane", "lane-a", "--context-puts", "release"]
            )
            assert rel_a.exit_code == 0, rel_a.output
            rel_reply = json.loads(rel_a.output)
            assert rel_reply["context_held"] is False
            assert rel_reply["released"] == [rep_a1["op"], rep_a2["op"], rep_a3["op"]]

            # Duplicate release while in-flight emits nothing extra.
            dup_in_flight = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["lane", "lane-a", "--context-puts", "release"]
            )
            assert dup_in_flight.exit_code == 0 and json.loads(dup_in_flight.output)["released"] == []

            await drain()
            creates = [c for c in gh_calls if c[:2] == ("pr", "create")]
            assert len(creates) == 3
            heads = [c[c.index("--head") + 1] for c in creates]
            assert heads == [f"ccu-context-{r['seq']}-0" for r in (rep_a1, rep_a2, rep_a3)]
            assert daemon.state["proj-a/CH02"].status == "pending" and daemon.state["proj-a/CH02"].pr == 13
            assert daemon.state["proj-a/master"].pr == 13
            assert daemon.state["proj-a/OB001"].status == "pending" and daemon.state["proj-a/OB001"].pr == 14
            assert all(r["op"] not in daemon.state.subjects for r in (rep_a1, rep_a2, rep_a3))
            assert daemon.writes("lane-a") == []

            # Lane-c remained unaffected and still queued.
            assert daemon.state["lane-c"].context_held is True
            assert daemon.state["proj-c/OB001"].status == "queued"
            assert [e.data["op"] for _, e in daemon.writes("lane-c")] == [rep_c["op"]]

            # Duplicate release after completion is a no-op.
            gh_calls.clear()
            dup_done = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["lane", "lane-a", "--context-puts", "release"]
            )
            assert dup_done.exit_code == 0 and json.loads(dup_done.output)["released"] == []
            await drain()
            assert gh_calls == []
            assert dangling(daemon.state) == [] and stalled(daemon.state) == []
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_quiet_window_strict_fifo_serialization_and_restart_mid_drain(tmp_path: Path) -> None:
    db_path = tmp_path / "log.db"
    log = Log(db_path)
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/p", "channel": "C1"}),
            (2.0, "context.indexed", "o/docs", {"commit": "sha0", "base": "context/p", "project": "p", "records": []}),
            (3.0, "lane.configured", "lane-a", {"context_held": True}),
        ],
    )
    log.db.execute("delete from outbox")
    ops = []
    for i in (1, 2, 3):
        state, _ = log.append(
            state, 3.0 + i, "context.put", "lane-a", {"name": f"c{i}.md", "text": f"---\nkind: chunk\n---\n# C{i}\n"}
        )
        ops.append(f"ctx-op-{state.seq}")
    log.db.close()

    # Release and complete only op1, then stop before op2 finishes to simulate crash/restart mid-drain.
    trace: list[str] = []
    gate = asyncio.Event()
    op2_started = asyncio.Event()

    async def write_part1(id: str, effect: Effect, st: State) -> Outcome:
        op = effect.data["op"]
        trace.append(f"start:{op}")
        if op == ops[0]:
            await asyncio.sleep(0.02)
            trace.append(f"end:{op}")
            return "context.written", effect.data["id"], {"repo": "o/docs", "path": effect.data["path"], "op": op}
        op2_started.set()
        await gate.wait()
        return None

    daemon1 = Daemon(Log(db_path), {"context.write": write_part1})
    try:
        rel = daemon1.answer({"kind": "lane.configured", "subject": "lane-a", "data": {"context_held": False}})
        assert rel["released"] == ops
        await asyncio.wait_for(op2_started.wait(), timeout=2.0)
        # op1 finished BEFORE op2 even started, and op3 has NOT started yet.
        assert trace == [f"start:{ops[0]}", f"end:{ops[0]}", f"start:{ops[1]}"]
        for t in list(daemon1.running):
            t.cancel()
        await asyncio.gather(*daemon1.running, return_exceptions=True)
    finally:
        daemon1.log.db.close()

    # Restart mid-drain: outbox holds [op2, op3] in FIFO order; resume runs op2 then op3 without re-running op1.
    async def write_part2(id: str, effect: Effect, st: State) -> Outcome:
        op = effect.data["op"]
        trace.append(f"resume-start:{op}")
        await asyncio.sleep(0.01)
        trace.append(f"resume-end:{op}")
        return "context.written", effect.data["id"], {"repo": "o/docs", "path": effect.data["path"], "op": op}

    daemon2 = Daemon(Log(db_path), {"context.write": write_part2})
    try:
        assert [e.data["op"] for _, e in daemon2.writes("lane-a")] == ops[1:]
        daemon2.resume()
        while pending := [t for t in daemon2.running if not t.done()]:
            await asyncio.gather(*pending)
        assert trace == [
            f"start:{ops[0]}",
            f"end:{ops[0]}",
            f"start:{ops[1]}",
            f"resume-start:{ops[1]}",
            f"resume-end:{ops[1]}",
            f"resume-start:{ops[2]}",
            f"resume-end:{ops[2]}",
        ]
        assert daemon2.writes("lane-a") == []
    finally:
        daemon2.log.db.close()


@pytest.mark.anyio
async def test_quiet_window_persists_read_provenance_and_op_identity_across_restart_and_runs_stale_check_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "lanes/lane-store").mkdir(parents=True)
    notes_rel = "context/store-v2/lanes/lane-store/notes.md"
    other_rel = "context/store-v2/observations/OB001-keep.md"
    (proj / "observations").mkdir(parents=True)
    (clone / notes_rel).write_text("---\nkind: notes\nlane: lane-store\n---\n# Notes v1\n")
    (clone / other_rel).write_text("---\nid: OB001\nkind: observation\n---\n# Keep v1\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed v1")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    sha1 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)

    gh_calls: list[tuple[str, ...]] = []
    woken: list[dict[str, Any]] = []
    pr_num = 76

    async def fake_gh(*argv: str) -> str:
        nonlocal pr_num
        gh_calls.append(argv)
        if argv[:2] == ("pr", "create"):
            pr_num += 1
            return f"https://github.com/o/docs/pull/{pr_num}\n"
        return ""

    async def fake_run(id: str, effect: Effect, state: State) -> Outcome:
        woken.append(json.loads(run.prompt(state, effect.data)))
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    monkeypatch.setattr(context, "gh", fake_gh)

    db_path = tmp_path / "log.db"
    log = Log(db_path)
    state, _ = replay(
        log,
        State(),
        [
            (
                1.0,
                "lane.configured",
                "lane-store",
                {"model": "fable", "context": "o/docs:context/store-v2", "channel": "C1"},
            ),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {
                    "commit": sha1,
                    "base": "context/store-v2",
                    "project": "store-v2",
                    "records": [
                        {
                            "id": "store-v2/notes-lane-store",
                            "project": "store-v2",
                            "kind": "notes",
                            "path": notes_rel,
                            "title": "Notes v1",
                            "status": "open",
                            "cites": [],
                            "lane": "lane-store",
                        },
                        {
                            "id": "store-v2/OB001",
                            "project": "store-v2",
                            "kind": "observation",
                            "path": other_rel,
                            "title": "Keep v1",
                            "status": "open",
                            "cites": [],
                            "lane": "lane-store",
                        },
                    ],
                },
            ),
            (3.0, "lane.configured", "lane-store", {"context_held": True}),
        ],
    )
    log.db.execute("delete from outbox")

    state, _ = log.append(
        state,
        4.0,
        "context.put",
        "lane-store",
        {"name": "notes.md", "text": "---\nkind: notes\n---\n# Notes stale update\n", "read": sha1},
    )
    op1 = f"ctx-op-{state.seq}"
    state, _ = log.append(
        state,
        5.0,
        "context.put",
        "lane-store",
        {"name": "ob.md", "text": "---\nid: OB001\nkind: observation\n---\n# Keep\n\nv2\n", "read": sha1},
    )
    op2 = f"ctx-op-{state.seq}"
    state, _ = log.append(
        state,
        6.0,
        "context.put",
        "lane-store",
        {"name": "ob2.md", "text": "---\nkind: observation\n---\n# Third in FIFO order\n", "read": sha1},
    )
    op3 = f"ctx-op-{state.seq}"
    assert [(i, e.data["op"], e.data["read"]) for i, e in log.pending()] == [
        ("4.0", op1, sha1),
        ("5.0", op2, sha1),
        ("6.0", op3, sha1),
    ]
    log.db.close()

    # Restart: saved-state replay and full rebuild from seq 0 preserve hold, op ids, FIFO order, and read provenance.
    reopened = Log(db_path)
    loaded = reopened.replay()
    rebuilt = reopened.replay(rebuild=True)
    assert loaded == state and rebuilt == state
    assert loaded["lane-store"].context_held is True
    assert loaded["store-v2/notes-lane-store"].status == "queued"
    assert loaded["store-v2/OB001"].status == "queued"
    assert loaded["store-v2/OB002"].status == "queued"

    executors = {"context.write": context.write, "run.start": fake_run}
    daemon = Daemon(reopened, executors)

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        # resume() must NOT publish while held.
        daemon.resume()
        await drain()
        assert gh_calls == []
        assert [e.data["op"] for _, e in daemon.writes("lane-store")] == [op1, op2, op3]

        # Advance main on notes.md during the quiet window; leave OB001 untouched.
        (clone / notes_rel).write_text("---\nkind: notes\nlane: lane-store\n---\n# Notes concurrent main edit\n")
        git(clone, "add", notes_rel)
        git(clone, "commit", "-qm", "advance notes on main")
        git(clone, "push", "-qu", "origin", "HEAD")

        # Release once after restart: replays in strict FIFO order [op1, op2, op3].
        release_reply = daemon.answer(
            {"kind": "lane.configured", "subject": "lane-store", "data": {"context_held": False}}
        )
        assert release_reply["context_held"] is False and release_reply["released"] == [op1, op2, op3]
        await drain()

        # op1 failed stale-write check with original read sha1 and original op_id.
        assert daemon.state["store-v2/notes-lane-store"].status == "failed"
        assert daemon.state["store-v2/notes-lane-store"].pr is None
        assert op1 not in daemon.state.subjects
        failed_events = [e for p in woken for e in p["events"] if e["kind"] == "context.failed"]
        assert len(failed_events) == 1
        assert failed_events[0]["data"]["op_id"] == op1
        assert f"changed on main since {sha1}" in failed_events[0]["data"]["error"]

        # op2 and op3 passed stale-write check and opened PRs #77 and #78 in FIFO order.
        assert daemon.state["store-v2/OB001"].status == "pending" and daemon.state["store-v2/OB001"].pr == 77
        assert daemon.state["store-v2/OB002"].status == "pending" and daemon.state["store-v2/OB002"].pr == 78
        assert op2 not in daemon.state.subjects and op3 not in daemon.state.subjects
        creates = [c for c in gh_calls if c[:2] == ("pr", "create")]
        assert [c[c.index("--head") + 1] for c in creates] == ["ccu-context-5-0", "ccu-context-6-0"]

        # Duplicate release AND another restart + release produce zero extra writes.
        gh_calls.clear()
        dup1 = daemon.answer({"kind": "lane.configured", "subject": "lane-store", "data": {"context_held": False}})
        assert dup1["released"] == []
        await drain()
        assert gh_calls == []
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    daemon2 = Daemon(Log(db_path), executors)
    try:
        daemon2.resume()
        await drain()
        dup2 = daemon2.answer({"kind": "lane.configured", "subject": "lane-store", "data": {"context_held": False}})
        assert dup2["released"] == []
        await drain()
        assert gh_calls == []
        assert dangling(daemon2.state) == [] and stalled(daemon2.state) == []
    finally:
        if daemon2.timer:
            daemon2.timer.cancel()
        daemon2.log.db.close()


@pytest.mark.anyio
async def test_quiet_window_effect_failed_on_released_write_with_simultaneous_rebind_preserves_op_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db_path = tmp_path / "log.db"
    log = Log(db_path)
    state, _ = replay(
        log,
        State(),
        [
            (
                1.0,
                "lane.configured",
                "lane-store",
                {"model": "fable", "context": "o/docs:context/store-v2", "channel": "C1"},
            ),
            (
                2.0,
                "context.indexed",
                "o/docs",
                {"commit": "sha0", "base": "context/store-v2", "project": "store-v2", "records": []},
            ),
            (3.0, "lane.configured", "lane-store", {"context_held": True}),
            (4.0, "context.put", "lane-store", {"name": "c.md", "text": "---\nkind: chunk\n---\n# Lexer\n"}),
        ],
    )
    log.db.execute("delete from outbox where kind = 'context.read'")
    log.db.close()

    woken: list[dict[str, Any]] = []

    async def fail_write(id: str, effect: Effect, st: State) -> Outcome:
        raise Refused("blocked")

    async def fake_read(id: str, effect: Effect, st: State) -> Outcome:
        return None

    async def fake_run(id: str, effect: Effect, st: State) -> Outcome:
        woken.append(json.loads(run.prompt(st, effect.data)))
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    daemon = Daemon(Log(db_path), {"context.write": fail_write, "context.read": fake_read, "run.start": fake_run})
    try:
        # Releasing while ALSO rebinding context creates ctx-op-5 (context.read) at seq 5 alongside held 4.0;
        # effect.failed on 4.0 still resolves to ctx-op-4, not ctx-op-5.
        rel = daemon.answer(
            {
                "kind": "lane.configured",
                "subject": "lane-store",
                "data": {"context": "o/docs:context/store-v3", "context_held": False},
            }
        )
        assert rel["released"] == ["ctx-op-4"]
        assert daemon.state["ctx-op-5"].op == "context.read"
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert daemon.state["store-v2/CH01"].status == "failed"
        assert woken and woken[0]["events"][0]["context"]["id"] == "ctx-op-4"
        assert "blocked" in woken[0]["events"][0]["context"]["error"]
    finally:
        daemon.log.db.close()


def test_research_run_end_never_auto_publishes_or_queues_under_quiet_window(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(
        log,
        State(),
        [
            (1.0, "lane.configured", "lane-store", {"context": "o/docs:context/store-v2", "channel": "C1"}),
            (2.0, "lane.configured", "lane-store", {"context_held": True}),
            (3.0, "lane.asked", "lane-store", {"text": "Check verification picks"}),
            (4.0, "task", "ask-3", {"brief": "Research only, no context put", "role": "research"}),
        ],
    )
    state, ended_out = log.append(state, 5.0, "run.ended", "run-4", {"outcome": "ok", "result": "Local draft only."})
    assert not [e for _, e in ended_out if e.kind.startswith("context.")]
    assert [e for _, e in log.pending() if e.kind == "context.write"] == []
    assert list(state.of(Record)) == []

    state, released_out = log.append(state, 6.0, "lane.configured", "lane-store", {"context_held": False})
    assert released_out == []
    assert list(state.of(Record)) == []
    log.db.close()


@pytest.mark.anyio
async def test_quiet_window_rules_idempotence_rehold_and_help_scope(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = replay(log, State(), [(1.0, "lane.configured", "lane-no-ctx", {"model": "fable", "channel": "C1"})])

    assert RULES["lane.configured"](state.subjects, "lane-no-ctx", {"context_held": "hold"}) is not None
    assert (
        RULES["lane.configured"](state.subjects, "lane-no-ctx", {"context_held": True})
        == "lane-no-ctx has no bound context"
    )
    assert (
        RULES["lane.configured"](state.subjects, "lane-missing", {"context_held": False})
        == "lane-missing has no bound context"
    )
    assert (
        RULES["lane.configured"](state.subjects, "lane-new", {"context": "o/docs:context/p", "context_held": True})
        is None
    )

    state, _ = replay(
        log,
        state,
        [
            (2.0, "lane.configured", "lane-a", {"context": "o/docs:context/p", "channel": "C2"}),
            (3.0, "context.indexed", "o/docs", {"commit": "sha0", "base": "context/p", "project": "p", "records": []}),
        ],
    )
    log.db.execute("delete from outbox")
    log.db.close()

    written: list[str] = []

    async def fake_write(id: str, effect: Effect, st: State) -> Outcome:
        written.append(effect.data["op"])
        return (
            "context.written",
            effect.data["id"],
            {"repo": "o/docs", "path": effect.data["path"], "op": effect.data["op"]},
        )

    daemon = Daemon(Log(tmp_path / "log.db"), {"context.write": fake_write})
    try:
        # Releasing when not held and holding twice are idempotent.
        assert (
            daemon.answer({"kind": "lane.configured", "subject": "lane-a", "data": {"context_held": False}})["released"]
            == []
        )
        assert (
            daemon.answer({"kind": "lane.configured", "subject": "lane-a", "data": {"context_held": True}})["queued"]
            == []
        )
        assert (
            daemon.answer({"kind": "lane.configured", "subject": "lane-a", "data": {"context_held": True}})["queued"]
            == []
        )

        q1 = daemon.answer(
            {
                "kind": "context.put",
                "subject": "lane-a",
                "data": {"name": "a.md", "text": "---\nkind: chunk\n---\n# One\n"},
            }
        )
        assert q1["status"] == "queued" and written == []
        rel1 = daemon.answer({"kind": "lane.configured", "subject": "lane-a", "data": {"context_held": False}})
        assert rel1["released"] == [q1["op"]]
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert written == [q1["op"]]

        # Re-hold and queue a second put: releasing only emits q2, never re-emits q1.
        assert (
            daemon.answer({"kind": "lane.configured", "subject": "lane-a", "data": {"context_held": True}})["queued"]
            == []
        )
        q2 = daemon.answer(
            {
                "kind": "context.put",
                "subject": "lane-a",
                "data": {"name": "b.md", "text": "---\nkind: chunk\n---\n# Two\n"},
            }
        )
        assert q2["status"] == "queued" and written == [q1["op"]]
        rel2 = daemon.answer({"kind": "lane.configured", "subject": "lane-a", "data": {"context_held": False}})
        assert rel2["released"] == [q2["op"]]
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert written == [q1["op"], q2["op"]]
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
    finally:
        daemon.log.db.close()

    shown = cli.usage("lane")
    assert "[--context-puts hold|release]" in shown
    assert "does not retract open PRs" in shown
    help_out = CliRunner().invoke(cli.main, ["lane", "--help"])
    assert help_out.exit_code == 0 and "--context-puts" in help_out.output and "retract" in help_out.output


@pytest.mark.anyio
async def test_quiet_window_put_returns_queued_over_http_and_socket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    (clone / "context/store-v2/plans").mkdir(parents=True)
    (clone / "context/store-v2/plans/CH01-existing.md").write_text("---\nid: CH01\nkind: chunk\n---\n# Existing\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)

    async def fake_gh(*argv: str) -> str:
        return "https://github.com/o/docs/pull/41\n" if argv[:2] == ("pr", "create") else ""

    monkeypatch.setattr(context, "gh", fake_gh)

    async def fake_channel(id: str, effect: Effect, state: State) -> Outcome:
        return "lane.configured", effect.data["lane"], {"channel": "C99"}

    daemon = Daemon(
        Log(tmp_path / "log.db"),
        {"context.write": context.write, "context.read": context.read, "channel.create": fake_channel},
    )

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    async def fake_tailscale(*args: str) -> str | None:
        return json.dumps({"Node": {"Name": "pool-a.example.invalid."}, "UserProfile": {"LoginName": "u"}})

    monkeypatch.setattr(web, "run", fake_tailscale)
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
    url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            daemon.submit("lane.configured", "lane-store", {"model": "fable", "context": "o/docs:context/store-v2"})
            await drain()
            daemon.submit("lane.configured", "lane-store", {"context_held": True})
            daemon.state = daemon.state.put(
                Run(
                    id="run-remote",
                    wait=until("task-1"),
                    role="builder",
                    about="task-1",
                    lane="lane-store",
                    host="m-a",
                    workspace="pool-a",
                )
            )

            monkeypatch.delenv("CCU_URL", raising=False)
            f_sock = tmp_path / "sock.md"
            f_sock.write_text("---\nkind: chunk\n---\n# Queued over socket\n")
            r_sock = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(f_sock), "--lane", "lane-store"]
            )
            assert r_sock.exit_code == 0 and json.loads(r_sock.stdout)["status"] == "queued"

            monkeypatch.setenv("CCU_URL", url)
            f_http = tmp_path / "http.md"
            f_http.write_text("---\nkind: chunk\n---\n# Queued over http\n")
            r_http = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(f_http), "--lane", "lane-store"]
            )
            assert r_http.exit_code == 0 and json.loads(r_http.stdout)["status"] == "queued"
            assert len(daemon.writes("lane-store")) == 2
    finally:
        server.close()
        await server.wait_closed()
        await drain()
        daemon.log.db.close()
