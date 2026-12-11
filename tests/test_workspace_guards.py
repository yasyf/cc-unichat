from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Effect, Release, Run, State, Wait
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT

pytestmark = pytest.mark.anyio


async def noop_exec(id: str, effect: Effect, state: State) -> None:
    return None


def spool(folder: Path, head: dict[str, Any], name: str = "r.jsonl") -> Path:
    path = folder / name
    path.write_text(json.dumps(head) + "\n")
    return path


def routed(db: Path) -> Daemon:
    base = {
        k: noop_exec
        for k in (
            "run.start",
            "run.stop",
            "run.follow",
            "run.check",
            "host.release",
            "judge",
            "publish",
            "react",
            "status",
            "title",
        )
    }
    server = Daemon(Log(db), base)
    server.submit("budget.configured", BUDGET, DEFAULT)
    server.submit("owner.said", "C1/1.0", {"text": "build", "channel": "C1"})
    server.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    server.submit("say", "ask-2", {"doc": {"title": "On it", "blocks": [{"kind": "text", "text": "Building."}]}})
    server.submit("post.published", f"post-{server.state.seq}", {"ref": "C1/2.0"})
    server.submit("run.ended", "run-3", {"outcome": "ok"})
    assert server.state["lane-a"].run is None
    return server


async def close_daemon(server: Daemon) -> None:
    if server.timer:
        server.timer.cancel()
    for t in list(server.running):
        t.cancel()
    if server.running:
        await asyncio.gather(*server.running, return_exceptions=True)
    server.log.db.close()


async def test_shared_foreign_unknown_and_unverifiable_box_releases_skip_and_remain_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destroyed: list[str] = []
    inventory: list[dict[str, Any]] | None = []

    async def fake_output(*argv: str) -> bytes:
        if "status" in argv:
            return json.dumps({"workspaces": inventory}).encode()
        if "destroy" in argv:
            ws = argv[argv.index("destroy") + 1]
            destroyed.append(ws)
            return b""
        raise AssertionError(f"unexpected argv: {argv}")

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *args: ["cc-remote", *args])

    # 1. Shared workspace held by another live run -> skipped, never destroyed.
    p = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "s1"}, "1.jsonl")
    live = Run(id="run-9", wait=Wait(deadline=100.0), role="builder", about="task-9", host="m-1", workspace="w-1")
    inventory = [{"name": "w-1", "machine": "m-1"}]
    eff = Effect("host.release", {"release": "release-run-1", "stream": str(p)})
    assert (await run.release("1.0", eff, State().put(live)))[0] == "host.release.skipped"
    assert destroyed == []

    # 2. Shared machine: another workspace on the same machine (both when w-1 is listed and when w-1 is absent).
    inventory = [{"name": "w-1", "machine": "m-1"}, {"name": "w-foreign", "machine": "m-1"}]
    assert (await run.release("1.1", eff, State()))[0] == "host.release.skipped"
    inventory = [{"name": "w-foreign", "machine": "m-1"}]
    assert (await run.release("1.2", eff, State()))[0] == "host.release.skipped"
    assert destroyed == []

    # 3. Foreign machine mismatch: header says m-1, inventory says w-1 is on m-2 -> skipped.
    inventory = [{"name": "w-1", "machine": "m-2"}]
    assert (await run.release("1.3", eff, State()))[0] == "host.release.skipped"
    assert destroyed == []

    # 4. Unknown machine in inventory (missing "machine" field) -> skipped, stays unverified.
    inventory = [{"name": "w-1"}]
    assert (await run.release("1.4", eff, State()))[0] == "host.release.skipped"
    assert destroyed == []

    # 5. Unverifiable releases: missing workspace, missing host with absent entry, or corrupt header on remote/cursor.
    p_nows = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "step": "s2"}, "nows.jsonl")
    assert (
        await run.release("1.5", Effect("host.release", {"release": "release-run-2", "stream": str(p_nows)}), State())
    )[0] == "host.release.skipped"

    p_nohost = spool(tmp_path, {"type": "ccu.start", "workspace": "w-x", "step": "s3"}, "nohost.jsonl")
    inventory = []
    assert (
        await run.release("1.6", Effect("host.release", {"release": "release-run-3", "stream": str(p_nohost)}), State())
    )[0] == "host.release.skipped"

    corrupt = tmp_path / "corrupt.jsonl"
    corrupt.write_text("")
    no_ws_run = Run(id="run-4", wait=None, role="builder", about="task-4", host="m-1", workspace=None, outcome="lost")
    assert (
        await run.release(
            "1.7",
            Effect("host.release", {"release": "release-run-4", "stream": str(corrupt)}),
            State().put(no_ws_run),
        )
    )[0] == "host.release.skipped"

    no_aid_run = Run(id="run-5", wait=None, role="implement", about="task-5", host=None, outcome="lost")
    assert (
        await run.release(
            "1.8",
            Effect("host.release", {"release": "release-run-5", "stream": str(corrupt)}),
            State().put(no_aid_run),
        )
    )[0] == "host.release.skipped"
    assert destroyed == []

    # 6. Null workspaces JSON from cc-remote status is valid empty inventory; non-list fails loudly.
    inventory = None
    kind, sub, done = await run.release("1.9", eff, State())
    assert (kind, sub, done) == ("host.released", "release-run-1", {"host": "m-1", "workspace": "w-1"})
    assert destroyed == ["w-1"]

    inventory = "corrupt"  # type: ignore[assignment]
    assert (await run.release("1.10", eff, State()))[0] == "host.release.skipped"


async def test_skipped_release_retries_bounded_then_escalates_durably_without_endless_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    server = routed(db)
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})

    # Task 1 loses its box run and is waiting to retry (task 2 takes the cap slot).
    s1 = server.submit("task", "ask-2", {"brief": "first", "role": "builder"}).seq
    t1, r1 = f"task-{s1}", f"run-{s1}"
    server.submit("run.started", r1, {"host": "m-1", "workspace": "w-1", "stream": "/s/1.jsonl", "pid": 7})
    s2 = server.submit("task", "ask-2", {"brief": "higher rank", "role": "builder"}).seq
    t2 = f"task-{s2}"
    server.state = server.state.put(replace(server.state[t2], rank=0))
    server.submit("run.ended", r1, {"outcome": "lost"})

    assert server.state[t1].open and f"release-{r1}" not in server.state.subjects
    bws, bhost = reduce.held_hosts(server.state)
    assert "w-1" in bws and "m-1" in bhost

    # Stopping t1 releases its kept workspace.
    server.submit("task.stopped", t1, {"why": "superseded", "run": "run-3"})
    rid = f"release-{r1}"
    assert isinstance(server.state.subjects.get(rid), Release) and server.state[rid].open
    if told := server.state["lane-a"].run:  # sent under the ended turn run-3, so the next turn hears it
        server.submit("run.ended", told, {"outcome": "ok"})
    assert server.state["lane-a"].run is None

    # Bounded skip retries: attempts 1 and 2 reschedule on RELEASE_LEASE without resetting tries or escalating.
    for attempt in range(reduce.RELEASE_TRIES - 1):
        server.submit("host.release.skipped", rid, {"host": "m-1", "workspace": "w-1"})
        held = server.state[rid]
        assert held.open and held.wait.deadline is not None and held.tries == attempt
        assert server.state.defects.get("host.unreleased", 0) == 0
        assert server.state["lane-a"].run is None
        server.submit("deadline.fired", rid, {"deadline": held.wait.deadline})
        assert server.state[rid].tries == attempt + 1

    # Attempt 3 (RELEASE_TRIES-th skip): STOPS the 120s loop (wait=OWNER), tallies defect, wakes lane coordinator!
    server.submit("host.release.skipped", rid, {"host": "m-1", "workspace": "w-1"})
    escalated = server.state[rid]
    assert escalated.open and escalated.wait == OWNER and escalated.wait.deadline is None
    assert escalated.tries == reduce.RELEASE_TRIES
    assert server.state.defects["host.unreleased"] == 1
    owner_run = server.state["lane-a"].run
    assert owner_run is not None and server.state[owner_run].role == "owner"
    eff = next(e for _, e in server.log.pending() if e.kind == "run.start" and e.data["run"] == owner_run)
    monkeypatch.setattr(run, "HOME", db.parent)
    evs = json.loads(run.prompt(server.state, eff.data))["events"]
    assert any(e["kind"] == "host.release.skipped" and e["subject"] == rid for e in evs)

    # Duplicate skip after escalation is a no-op (no double defect, no second wake).
    before_defects = dict(server.state.defects)
    server.submit("host.release.skipped", rid, {"host": "m-1", "workspace": "w-1"})
    assert dict(server.state.defects) == before_defects and server.state[owner_run].inbox == ()
    assert dangling(server.state) == [] and stalled(server.state) == []

    # Restart does NOT re-spawn a 120s retry loop for an escalated Release; it stays durably open on OWNER.
    await close_daemon(server)
    restarted = Daemon(Log(db), {k: noop_exec for k in ("run.start", "run.check", "run.follow", "host.release")})
    restarted.started()
    assert restarted.state[rid].open and restarted.state[rid].wait == OWNER
    assert restarted.state[rid].tries == reduce.RELEASE_TRIES
    assert dangling(restarted.state) == [] and stalled(restarted.state) == []

    # Only an actual host.released closes it.
    restarted.submit("host.released", rid, {"host": "m-1", "workspace": "w-1"})
    assert rid not in restarted.state.subjects
    await close_daemon(restarted)

    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert rid not in reloaded.subjects
        assert dangling(reloaded) == [] and stalled(reloaded) == []


async def test_abort_workspace_protects_shared_and_foreign_and_preserves_leftover(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destroyed: list[str] = []
    inventory: list[dict[str, Any]] = [{"name": "w-1", "machine": "m-1"}, {"name": "w-other", "machine": "m-1"}]

    async def fake_output(*argv: str) -> bytes:
        if "status" in argv:
            return json.dumps({"workspaces": inventory}).encode()
        if "destroy" in argv:
            destroyed.append(argv[argv.index("destroy") + 1])
            return b""
        raise AssertionError(f"unexpected argv: {argv}")

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *args: ["cc-remote", *args])

    stream = tmp_path / "abort.jsonl"
    head = {"host": "m-1", "workspace": "w-1", "step": "s1"}
    leftover = await run.abort_workspace(head, stream, State())
    assert destroyed == []
    assert leftover == {"stream": str(stream), "host": "m-1", "workspace": "w-1"}

    # Once machine is not shared, abort_workspace destroys cleanly and returns {}.
    inventory[:] = [{"name": "w-1", "machine": "m-1"}]
    assert await run.abort_workspace(head, stream, State()) == {}
    assert destroyed == ["w-1"]


async def test_cursor_release_skips_when_shared_or_missing_agent_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archived: list[str] = []

    class FakeClient:
        async def archive(self, aid: str) -> None:
            archived.append(aid)

    monkeypatch.setattr(run, "cursor_client", lambda: FakeClient())
    p = spool(tmp_path, {"type": "ccu.start", "driver": "cursor", "host": "cursor:bc-1", "agent_id": "bc-1"})
    live = Run(id="run-2", wait=Wait(deadline=100.0), role="implement", about="task-2", host="cursor:bc-1")
    eff = Effect("host.release", {"release": "release-run-1", "stream": str(p)})
    assert (await run.release("2.0", eff, State().put(live)))[0] == "host.release.skipped"
    assert archived == []

    p_bad = spool(tmp_path, {"type": "ccu.start", "driver": "cursor", "host": "cursor:bc-1"}, "bad.jsonl")
    assert (
        await run.release("2.1", Effect("host.release", {"release": "release-run-9", "stream": str(p_bad)}), State())
    )[0] == "host.release.skipped"
    assert archived == []

    assert (await run.release("2.2", eff, State()))[0] == "host.released"
    assert archived == ["bc-1"]
