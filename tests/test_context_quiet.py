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
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Effect, Record, Run, State, until
from cc_unichat.reduce import RULES
from cc_unichat.sim.grade import dangling, stalled
from tests.test_context import merge_gh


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
async def test_quiet_window_queues_explicit_puts_and_already_running_task_puts_without_affecting_other_lanes(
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
        return None  # leave started runs open so already-running task runs stay live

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
            assert "accepted ctx-op-" in pre_res.stderr
            pre_reply = json.loads(pre_res.stdout)
            assert pre_reply["status"] == "pending" and pre_reply["id"] == "proj-a/CH01"
            assert pre_reply["pr"] == "https://github.com/o/docs/pull/11"
            await drain()
            assert daemon.state["proj-a/CH01"].status == "pending" and daemon.state["proj-a/CH01"].pr == 11

            # Start an already-running task in lane-a (and one in lane-b) BEFORE enabling quiet window.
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
            # Already-open PR #11 stays untouched and no gh calls happen to retract it.
            assert daemon.state["proj-a/CH01"].pr == 11 and daemon.state["proj-a/CH01"].status == "pending"
            assert gh_calls == []

            # Other lane.configured updates (brief/model/ledger) must not silently release the hold.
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

            # 1) Explicit batched context put on lane-a is queued without publishing.
            q1 = tmp_path / "q1.md"
            q2 = tmp_path / "q2.md"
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
            assert put_a3.exit_code == 0 and json.loads(put_a3.output)["status"] == "queued"
            rep_a3 = json.loads(put_a3.output)

            # 4) Queue one put on held lane-c too (must stay queued when lane-a releases).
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
            assert daemon.state[rep_a1["op"]].queued["read"] == head_sha
            assert daemon.state[rep_a2["op"]].queued["read"] == head_sha

            # Visible distinction in projection and `ccu show` live summary.
            proj_a = run.projection(daemon.state, "lane-a")
            assert proj_a["subject"]["context_held"] is True
            assert [q["id"] for q in proj_a["queued_context"]] == [rep_a1["op"], rep_a2["op"], rep_a3["op"]]
            live_text = spend.live(daemon.state, 100.0)
            assert "context-held" in live_text and f"{rep_a2['op']}  context.put  lane-a  queued" in live_text

            # Unaffected lane-b still publishes immediately without waiting for lane-a.
            qb = tmp_path / "qb.md"
            qb.write_text("---\nkind: chunk\ncites: [RQ001]\n---\n# Lane B immediate\n")
            put_b = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(qb), "--lane", "lane-b"]
            )
            assert put_b.exit_code == 0
            assert "accepted ctx-op-" in put_b.stderr
            rep_b = json.loads(put_b.stdout)
            assert rep_b["status"] == "pending" and rep_b["pr"] == "https://github.com/o/docs/pull/12"
            await drain()
            assert daemon.state["proj-b/CH01"].pr == 12
            assert len([c for c in gh_calls if c[:2] == ("pr", "create")]) == 1
            # lane-a's puts are STILL queued!
            assert daemon.state["proj-a/CH02"].status == "queued" and daemon.state["proj-a/OB001"].status == "queued"

            # Release lane-a: publishes lane-a's 3 queued puts ONCE in order; lane-c stays queued.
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
            assert daemon.state["proj-a/CH02"].status == "pending" and daemon.state["proj-a/CH02"].pr is not None
            assert daemon.state["proj-a/master"].pr == daemon.state["proj-a/CH02"].pr
            assert daemon.state["proj-a/OB001"].status == "pending" and daemon.state["proj-a/OB001"].pr is not None
            assert rep_a1["op"] not in daemon.state.subjects and rep_a2["op"] not in daemon.state.subjects
            assert rep_a3["op"] not in daemon.state.subjects
            assert "queued_context" not in run.projection(daemon.state, "lane-a")

            # Lane-c remained unaffected and still queued.
            assert daemon.state["lane-c"].context_held is True
            assert daemon.state["proj-c/OB001"].status == "queued"
            assert daemon.state[rep_c["op"]].queued is not None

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
    # Clear initial context.read outbox item so outbox reflects only quiet-window puts.
    log.db.execute("delete from outbox")

    state, out1 = log.append(
        state,
        4.0,
        "context.put",
        "lane-store",
        {"name": "notes.md", "text": "---\nkind: notes\n---\n# Notes stale update\n", "read": sha1},
    )
    op1 = f"ctx-op-{state.seq}"
    state, out2 = log.append(
        state,
        5.0,
        "context.put",
        "lane-store",
        {"name": "ob.md", "text": "---\nid: OB001\nkind: observation\n---\n# Keep\n\nv2\n", "read": sha1},
    )
    op2 = f"ctx-op-{state.seq}"
    state, out3 = log.append(
        state,
        6.0,
        "context.put",
        "lane-store",
        {"name": "ob2.md", "text": "---\nkind: observation\n---\n# Third in FIFO order\n", "read": sha1},
    )
    op3 = f"ctx-op-{state.seq}"
    assert out1 == [] and out2 == [] and out3 == []
    assert log.pending() == []
    log.db.close()

    # Restart: saved-state replay and full rebuild from seq 0 must preserve hold, op ids, order, and read provenance.
    reopened = Log(db_path)
    loaded = reopened.replay()
    rebuilt = reopened.replay(rebuild=True)
    assert loaded == state and rebuilt == state
    assert loaded["lane-store"].context_held is True
    assert [p.id for p in context.queued_ops(loaded, "lane-store")] == [op1, op2, op3]
    assert loaded[op1].queued["op"] == op1 and loaded[op1].queued["read"] == sha1
    assert loaded[op2].queued["op"] == op2 and loaded[op2].queued["read"] == sha1
    assert loaded[op3].queued["op"] == op3 and loaded[op3].queued["read"] == sha1
    assert loaded["store-v2/notes-lane-store"].status == "queued"
    assert loaded["store-v2/OB001"].status == "queued"
    assert loaded["store-v2/OB002"].status == "queued"
    assert reopened.pending() == []

    # Start a fresh Daemon after restart; resume() must NOT publish while held.
    executors = {"context.write": context.write, "run.start": fake_run}
    daemon = Daemon(reopened, executors)

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        daemon.resume()
        await drain()
        assert gh_calls == []
        assert all(daemon.state[op].queued is not None for op in (op1, op2, op3))

        # Advance main on notes.md during the quiet window; leave OB001 untouched.
        (clone / notes_rel).write_text("---\nkind: notes\nlane: lane-store\n---\n# Notes concurrent main edit\n")
        git(clone, "add", notes_rel)
        git(clone, "commit", "-qm", "advance notes on main")
        git(clone, "push", "-qu", "origin", "HEAD")

        # Release once after restart: emits in exact FIFO order [op1, op2, op3].
        release_reply = daemon.answer(
            {"kind": "lane.configured", "subject": "lane-store", "data": {"context_held": False}}
        )
        assert release_reply["context_held"] is False and release_reply["released"] == [op1, op2, op3]
        assert [daemon.state[op].effect for op in (op1, op2, op3)] == [
            f"{release_reply['seq']}.0",
            f"{release_reply['seq']}.1",
            f"{release_reply['seq']}.2",
        ]
        await drain()

        # op1 failed stale-write check with original read sha1/op_id; targeted rollback restored prior committed state.
        assert (daemon.state["store-v2/notes-lane-store"].status, daemon.state["store-v2/notes-lane-store"].title) == (
            "open",
            "Notes v1",
        )
        assert daemon.state["store-v2/notes-lane-store"].pr is None
        assert op1 not in daemon.state.subjects
        failed_events = [e for p in woken for e in p["events"] if e["kind"] == "context.failed"]
        assert len(failed_events) == 1
        assert failed_events[0]["data"]["op_id"] == op1
        assert f"changed on main since {sha1}" in failed_events[0]["data"]["error"]

        # op2 and op3 passed stale-write check with original read sha1 and opened PRs #77 and #78 once.
        assert daemon.state["store-v2/OB001"].status == "pending" and daemon.state["store-v2/OB001"].pr is not None
        assert daemon.state["store-v2/OB002"].status == "pending" and daemon.state["store-v2/OB002"].pr is not None
        assert op2 not in daemon.state.subjects and op3 not in daemon.state.subjects
        assert len([c for c in gh_calls if c[:2] == ("pr", "create")]) == 2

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


def test_quiet_window_effect_failed_on_released_write_preserves_original_op_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    log = Log(tmp_path / "log.db")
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
    orig_op = "ctx-op-4"
    assert state[orig_op].queued is not None and state["store-v2/CH01"].status == "queued"

    # Releasing while ALSO rebinding context creates ctx-op-5 (context.read) at seq 5 alongside released effect 5.0;
    # effect.failed on 5.0 must still resolve to orig_op (ctx-op-4), not ctx-op-5.
    state, rel_box = log.append(
        state, 5.0, "lane.configured", "lane-store", {"context": "o/docs:context/store-v3", "context_held": False}
    )
    assert [(i, e.kind) for i, e in rel_box] == [("5.0", "context.write"), ("5.1", "context.read")]
    eff_id, eff = rel_box[0]
    assert eff.data["op"] == orig_op
    assert state[orig_op].effect == "5.0" and state[orig_op].queued is None
    assert state["ctx-op-5"].op == "context.read"

    state, woke = log.append(
        state, 6.0, "effect.failed", eff_id, {"kind": "context.write", "error": "Refused('blocked')"}
    )
    assert state["store-v2/CH01"].status == "failed"
    assert [e.kind for _, e in woke] == ["run.start"]
    payload = json.loads(run.prompt(state, woke[0][1].data))
    assert payload["events"][0]["context"]["id"] == orig_op
    assert "blocked" in payload["events"][0]["context"]["error"]
    log.db.close()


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
    assert context.queued_ops(state, "lane-store") == []
    assert list(state.of(Record)) == []

    state, released_out = log.append(state, 6.0, "lane.configured", "lane-store", {"context_held": False})
    assert released_out == []
    assert list(state.of(Record)) == []
    log.db.close()


def test_quiet_window_rules_idempotence_and_help_scope(tmp_path: Path) -> None:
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

    # Releasing when not held and holding twice are both idempotent; re-holding after release only holds new puts.
    state, _ = replay(
        log,
        state,
        [
            (2.0, "lane.configured", "lane-a", {"context": "o/docs:context/p", "channel": "C2"}),
            (3.0, "context.indexed", "o/docs", {"commit": "sha0", "base": "context/p", "project": "p", "records": []}),
        ],
    )
    state, noop_rel = log.append(state, 4.0, "lane.configured", "lane-a", {"context_held": False})
    assert noop_rel == []

    state, hold1 = log.append(state, 5.0, "lane.configured", "lane-a", {"context_held": True})
    state, hold2 = log.append(state, 6.0, "lane.configured", "lane-a", {"context_held": True})
    assert hold1 == [] and hold2 == []

    state, q1 = log.append(
        state, 7.0, "context.put", "lane-a", {"name": "a.md", "text": "---\nkind: chunk\n---\n# One\n"}
    )
    assert q1 == []
    state, rel1 = log.append(state, 8.0, "lane.configured", "lane-a", {"context_held": False})
    assert [e.data["op"] for _, e in rel1] == ["ctx-op-7"]

    # Re-hold and queue a second put: releasing only emits ctx-op-10, never re-emits ctx-op-7.
    state, _ = log.append(state, 9.0, "lane.configured", "lane-a", {"context_held": True})
    state, q2 = log.append(
        state, 10.0, "context.put", "lane-a", {"name": "b.md", "text": "---\nkind: chunk\n---\n# Two\n"}
    )
    assert q2 == []
    state, rel2 = log.append(state, 11.0, "lane.configured", "lane-a", {"context_held": False})
    assert [e.data["op"] for _, e in rel2] == ["ctx-op-10"]
    assert dangling(state) == [] and stalled(state) == []
    log.db.close()

    # CLI help and usage document opt-in lane control and explicitly do not claim open PR retraction.
    shown = cli.usage("lane")
    assert "[--context-puts hold|release]" in shown
    assert "does not retract open PRs" in shown
    help_out = CliRunner().invoke(cli.main, ["lane", "--help"])
    assert help_out.exit_code == 0 and "--context-puts" in help_out.output and "retract" in help_out.output


@pytest.mark.anyio
async def test_quiet_window_put_returns_queued_immediately_over_http_and_socket_without_context_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    proj = clone / "context/store-v2"
    (proj / "plans").mkdir(parents=True)
    existing_rel = "context/store-v2/plans/CH01-existing.md"
    (clone / existing_rel).write_text("---\nid: CH01\nkind: chunk\nstatus: open\n---\n# Existing\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    monkeypatch.setattr(cli, "HOME", tmp_path)
    pr_num = 40

    async def fake_gh(*argv: str) -> str:
        nonlocal pr_num
        if argv[:2] == ("pr", "create"):
            pr_num += 1
            return f"https://github.com/o/docs/pull/{pr_num}\n"
        return ""

    monkeypatch.setattr(context, "gh", fake_gh)

    async def fake_channel(id: str, effect: Effect, state: State) -> Outcome:
        return "lane.configured", effect.data["lane"], {"channel": "C99"}

    async def fake_title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": "t"}

    db_path = tmp_path / "log.db"
    executors = {
        "context.write": context.write,
        "context.read": context.read,
        "channel.create": fake_channel,
        "title": fake_title,
    }
    daemon = Daemon(Log(db_path), executors)

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    async def fake_tailscale(*args: str) -> str | None:
        return json.dumps({"Node": {"Name": "pool-a.example.invalid."}, "UserProfile": {"LoginName": "u"}})

    monkeypatch.setattr(web, "run", fake_tailscale)
    channel = web.Web(daemon)
    server = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
    url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"

    seen_rpc: list[str] = []
    real_rpc = cli.rpc

    def spy_rpc(kind: str, subject: str, **data: Any) -> dict[str, Any]:
        seen_rpc.append(kind)
        return real_rpc(kind, subject, **data)

    monkeypatch.setattr(cli, "rpc", spy_rpc)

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

            # 1. Socket put on hold returns queued immediately without calling context.wait.
            monkeypatch.delenv("CCU_URL", raising=False)
            f_sock = tmp_path / "sock.md"
            f_sock.write_text("---\nkind: chunk\n---\n# Queued over socket\n")
            seen_rpc.clear()
            r_sock = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(f_sock), "--lane", "lane-store"]
            )
            assert r_sock.exit_code == 0 and r_sock.stderr == "" and seen_rpc == ["context.put"]
            sock_rep = json.loads(r_sock.stdout)
            assert sock_rep["status"] == "queued" and sock_rep["op"].startswith("ctx-op-")

            # 2. HTTP put on hold ALSO returns queued immediately without calling context.wait.
            monkeypatch.setenv("CCU_URL", url)
            f_stale = tmp_path / "stale.md"
            f_stale.write_text(
                "---\nid: CH01\nkind: chunk\nstatus: done\n---\n# Existing\n\nOverwrite without --read\n"
            )
            seen_rpc.clear()
            r_http = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "put", str(f_stale), "--lane", "lane-store"]
            )
            assert r_http.exit_code == 0 and r_http.stderr == "" and seen_rpc == ["context.put"]
            http_rep = json.loads(r_http.stdout)
            assert http_rep["status"] == "queued" and http_rep["op"].startswith("ctx-op-")

            # 3. context wait --timeout 0 while still queued reports queued cleanly.
            w0 = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["context", "wait", sock_rep["op"], "--timeout", "0"]
            )
            assert w0.exit_code == 1 and "is queued" in w0.output

            # 4. Active context wait wakes as soon as the lane is released and prints PR.
            wait_task = asyncio.create_task(
                asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", sock_rep["op"]])
            )
            await asyncio.sleep(0.05)
            rel = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["lane", "lane-store", "--context-puts", "release"]
            )
            assert rel.exit_code == 0
            assert json.loads(rel.stdout)["released"] == [sock_rep["op"], http_rep["op"]]
            waited = await wait_task
            assert waited.exit_code == 0 and json.loads(waited.stdout)["pr"] == "https://github.com/o/docs/pull/41"
            await drain()

            # 5. Held put without --read hit #146's stale-write refusal on release; context wait prints why.
            w_stale = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", http_rep["op"]])
            assert w_stale.exit_code == 1 and f"{existing_rel} is on main: pass --read" in w_stale.output
    finally:
        server.close()
        await server.wait_closed()
        await drain()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_quiet_window_context_wait_correlates_released_effect_failed_and_success_on_simultaneous_rebind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    gate = asyncio.Event()

    async def fake_write(id: str, effect: Effect, state: State) -> Outcome:
        d = dict(effect.data)
        await gate.wait()
        if "Crash first" in d["text"]:
            raise RuntimeError("boom on released write")
        return "context.written", d["id"], {"repo": d["repo"], "path": d["path"], "op": d["op"], "pr": "o/docs/pull/55"}

    async def fake_read(id: str, effect: Effect, state: State) -> Outcome:
        return "context.indexed", effect.data["repo"], {"commit": "sha1", "records": [], "op": effect.data.get("op")}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data.get("about", id), {"title": "t"}

    db_path = tmp_path / "log.db"
    executors = {"context.write": fake_write, "context.read": fake_read, "title": noop}
    daemon = Daemon(Log(db_path), executors)
    daemon.submit(
        "lane.configured",
        "lane-store",
        {"model": "fable", "context": "o/docs:context/store-v2", "channel": "C1"},
    )
    daemon.submit(
        "context.indexed",
        "o/docs",
        {"commit": "sha0", "base": "context/store-v2", "project": "store-v2", "records": []},
    )
    daemon.submit("lane.configured", "lane-store", {"context_held": True})

    f1, f2 = tmp_path / "one.md", tmp_path / "two.md"
    f1.write_text("---\nkind: chunk\n---\n# Crash first\n")
    f2.write_text("---\nkind: chunk\n---\n# Succeed second\n")

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            try:
                p1 = await asyncio.to_thread(
                    CliRunner().invoke, cli.main, ["context", "put", str(f1), "--lane", "lane-store"]
                )
                p2 = await asyncio.to_thread(
                    CliRunner().invoke, cli.main, ["context", "put", str(f2), "--lane", "lane-store"]
                )
                op1, op2 = json.loads(p1.stdout)["op"], json.loads(p2.stdout)["op"]

                # Start active waiters for BOTH queued ops, then release AND rebind context simultaneously.
                w1_task = asyncio.create_task(
                    daemon.respond({"kind": "context.wait", "subject": op1, "data": {"wait": 5.0}})
                )
                w2_task = asyncio.create_task(
                    daemon.respond({"kind": "context.wait", "subject": op2, "data": {"wait": 5.0}})
                )
                await asyncio.sleep(0.05)

                rel = daemon.answer(
                    {
                        "kind": "lane.configured",
                        "subject": "lane-store",
                        "data": {"context": "o/docs:context/store-v3", "context_held": False},
                    }
                )
                assert rel["released"] == [op1, op2]
                assert daemon.state[op1].effect == f"{rel['seq']}.0"
                assert daemon.state[op2].effect == f"{rel['seq']}.1"
                assert daemon.state[f"ctx-op-{rel['seq']}"].op == "context.read"

                gate.set()
                w1, w2 = await asyncio.gather(w1_task, w2_task)
                assert "boom on released write" in w1.get("failed", "") and "pr" not in w1
                assert w2.get("pr") == "o/docs/pull/55" and "failed" not in w2
                assert daemon.watchers == []

                c1 = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op1])
                c2 = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op2])
                assert c1.exit_code == 1 and "boom on released write" in c1.output and "pull/55" not in c1.output
                assert c2.exit_code == 0 and json.loads(c2.stdout)["pr"] == "o/docs/pull/55"
            finally:
                gate.set()
    finally:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending, return_exceptions=True)
        daemon.log.db.close()

    # After restart, context wait STILL correlates both ops accurately from persisted state + log.
    restarted = Daemon(Log(db_path), executors)
    try:
        async with await restarted.listen(tmp_path / "ccu.sock"):
            r1 = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op1])
            r2 = await asyncio.to_thread(CliRunner().invoke, cli.main, ["context", "wait", op2])
            assert r1.exit_code == 1 and "boom on released write" in r1.output
            assert r2.exit_code == 0 and json.loads(r2.stdout)["pr"] == "o/docs/pull/55"
    finally:
        while pending := [t for t in restarted.running if not t.done()]:
            await asyncio.gather(*pending, return_exceptions=True)
        restarted.log.db.close()


@pytest.mark.anyio
async def test_combined_quiet_window_preserves_locks_prior_consistency_and_restart_reconciliation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin, clone = init_docs_repo(tmp_path)
    obs = clone / "context/store-v2/observations"
    obs.mkdir(parents=True)
    ob1_rel = "context/store-v2/observations/OB001-cache.md"
    (clone / ob1_rel).write_text("---\nid: OB001\nkind: observation\nstatus: open\ncites: [RQ001]\n---\n# Cache\n")
    git(clone, "add", ".")
    git(clone, "commit", "-qm", "seed")
    git(clone, "push", "-qu", "origin", "HEAD")
    git(clone, "remote", "set-head", "origin", "-a")
    default_ref = git(origin, "symbolic-ref", "HEAD")
    sha0 = git(clone, "rev-parse", "HEAD")

    monkeypatch.setitem(REPOS, "o/docs", Repo("o/docs", {"context": "context"}, clone=clone))
    monkeypatch.setattr(context, "HOME", tmp_path)
    prs, fake_gh = merge_gh(origin, default_ref, 60)
    monkeypatch.setattr(context, "gh", fake_gh)

    log = Log(tmp_path / "log.db")
    day_ts = 1796601600.0
    state, out = log.append(
        State(), day_ts, "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    )
    read_id, read_eff = next(item for item in out if item[1].kind == "context.read")
    state, _ = log.append(state, day_ts + 1, *await context.read(read_id, read_eff, state))
    state, _ = log.append(state, day_ts + 1.5, "lane.configured", "lane-a", {"context_held": True})

    # 1. Wrong-record numbered filename carrying OB001 is refused EVEN under a quiet window.
    bad = {
        "name": "OB300-columnar-copies.md",
        "text": "---\nid: OB001\nkind: observation\n---\n# Columnar copies\n",
        "read": sha0,
    }
    assert "conflicts with id" in (RULES["context.put"](state.subjects, "lane-a", bad) or "")

    # 2. Valid edit queued under quiet window preserves prior, op, run, cites, read and locks against writers + index.
    edit = {
        "name": "OB001-cache.md",
        "text": "---\nid: OB001\nkind: observation\nstatus: closed\ncites: [RQ001, RQ002]\n---\n# Cache\n\nUpdated.\n",
        "read": sha0,
        "run": "run-77",
    }
    state, out_q = log.append(state, day_ts + 2, "context.put", "lane-a", edit)
    assert out_q == []
    op_id = f"ctx-op-{state.seq}"
    rec = state["store-v2/OB001"]
    assert rec.status == "queued" and rec.op == op_id and rec.run == "run-77"
    assert rec.cites == ("RQ001", "RQ002") and rec.prior is not None and rec.prior["status"] == "open"
    assert state[op_id].queued["read"] == sha0 and state[op_id].queued["run"] == "run-77"

    # Second writer targeting queued OB001 is blocked even with current --read sha0.
    assert "already has a queued put" in (RULES["context.put"](state.subjects, "lane-a", edit) or "")

    # Incoming context.indexed cannot overwrite or drop the queued record!
    state, _ = log.append(
        state,
        day_ts + 2.5,
        "context.indexed",
        "o/docs",
        {"commit": sha0, "rev": 1, "records": [], "removed": [ob1_rel]},
    )
    assert state["store-v2/OB001"] == rec

    # 3. Release transitions queued -> pending and emits context.write; restart after merge reconciles as success.
    state, rel = log.append(state, day_ts + 3, "lane.configured", "lane-a", {"context_held": False})
    writes = [item for item in rel if item[1].kind == "context.write"]
    assert len(writes) == 1
    assert state["store-v2/OB001"].status == "pending" and state["store-v2/OB001"].op == op_id
    eff_id, eff = writes[0]
    wk, ws, wd = await context.write(eff_id, eff, state)
    assert wk == "context.written" and wd["pr"].endswith("/61")
    _, sha1 = prs[61]

    # Simulate restart before recording context.written: replay exact released effect reconciles as success!
    rk, rs, rd = await context.write(eff_id, eff, state)
    assert rk == "context.written" and rd.get("unchanged") is True and rd.get("noop") is False
    state, _ = log.append(state, day_ts + 4, rk, rs, rd)
    assert (state["store-v2/OB001"].status, state["store-v2/OB001"].commit, state["store-v2/OB001"].run) == (
        "closed",
        sha1,
        "run-77",
    )
    assert log.replay()["store-v2/OB001"] == state["store-v2/OB001"]
