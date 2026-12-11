from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest

from cc_unichat import cli, log, reduce, run, spend
from cc_unichat.daemon import Daemon, mail
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Effect, Release, Run, State, Wait, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT

pytestmark = pytest.mark.anyio


async def noop_exec(id: str, effect: Effect, state: State) -> None:
    return None


def spool(folder: Path, head: dict[str, Any], name: str = "r.jsonl") -> Path:
    path = folder / name
    path.write_text(json.dumps(head) + "\n")
    return path


def routed(db: Path, extra_execs: dict[str, Any] | None = None) -> Daemon:
    base: dict[str, Any] = {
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
    } | (extra_execs or {})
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


async def drain(server: Daemon) -> None:
    while server.running:
        await asyncio.gather(*list(server.running), return_exceptions=True)


async def test_shared_foreign_blank_machine_unknown_and_unverifiable_box_releases_skip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destroyed: list[str] = []
    inventory: list[dict[str, Any]] | None = []
    fail_destroy = False

    async def fake_output(*argv: str) -> bytes:
        if "status" in argv:
            return json.dumps({"workspaces": inventory}).encode()
        if "destroy" in argv:
            ws = argv[argv.index("destroy") + 1]
            destroyed.append(ws)
            if fail_destroy:
                raise RuntimeError("no workspace is recorded")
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

    # 2. Shared machine: foreign workspace on the same machine (both when w-1 is listed and when w-1 is absent).
    inventory = [{"name": "w-1", "machine": "m-1"}, {"name": "w-foreign", "machine": "m-1"}]
    assert (await run.release("1.1", eff, State()))[0] == "host.release.skipped"
    inventory = [{"name": "w-foreign", "machine": "m-1"}]
    assert (await run.release("1.2", eff, State()))[0] == "host.release.skipped"
    assert destroyed == []

    # 3. Foreign row with blank or missing machine -> blocks destroy!
    for bad_row in ({"name": "w-other"}, {"name": "w-other", "machine": ""}, {"name": "w-other", "machine": None}):
        inventory = [{"name": "w-1", "machine": "m-1"}, bad_row]
        assert (await run.release("1.2b", eff, State()))[0] == "host.release.skipped"
    assert destroyed == []

    # 4. Foreign machine mismatch: header says m-1, inventory says w-1 is on m-2 -> skipped.
    inventory = [{"name": "w-1", "machine": "m-2"}]
    assert (await run.release("1.3", eff, State()))[0] == "host.release.skipped"
    assert destroyed == []

    # 5. Unknown machine on target row (missing "machine" field) -> skipped, stays unverified.
    inventory = [{"name": "w-1"}]
    assert (await run.release("1.4", eff, State()))[0] == "host.release.skipped"
    assert destroyed == []

    # 6. Unverifiable identities: missing workspace, missing host with absent entry, corrupt spool, unknown driver.
    p_nows = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "step": "s2"}, "nows.jsonl")
    assert (
        await run.release("1.5", Effect("host.release", {"release": "release-run-2", "stream": str(p_nows)}), State())
    )[0] == "host.release.skipped"

    p_nohost = spool(tmp_path, {"type": "ccu.start", "workspace": "w-x", "step": "s3"}, "nohost.jsonl")
    inventory = []
    assert (
        await run.release("1.6", Effect("host.release", {"release": "release-run-3", "stream": str(p_nohost)}), State())
    )[0] == "host.release.skipped"

    p_nodriver = spool(tmp_path, {"type": "ccu.start", "host": "m-9"}, "nodriver.jsonl")
    assert (
        await run.release(
            "1.6b", Effect("host.release", {"release": "release-run-3b", "stream": str(p_nodriver)}), State()
        )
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

    # 7. Null workspaces JSON is valid empty inventory; provider-confirmed absence on destroy error -> host.released.
    inventory = None
    fail_destroy = True
    kind, sub, done = await run.release("1.9", eff, State())
    assert (kind, sub, done) == ("host.released", "release-run-1", {"host": "m-1", "workspace": "w-1"})
    assert destroyed == ["w-1"]

    # Destroy error while workspace is STILL present in inventory -> skipped (never falsely marked deleted).
    inventory = [{"name": "w-1", "machine": "m-1"}]
    assert (await run.release("1.9b", eff, State()))[0] == "host.release.skipped"

    # Invalid non-list inventory -> skipped.
    inventory = "corrupt"  # type: ignore[assignment]
    assert (await run.release("1.10", eff, State()))[0] == "host.release.skipped"


async def test_exhausted_release_is_visible_has_clear_next_action_and_safe_retry_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destroyed: list[str] = []
    inventory: list[dict[str, Any]] = [{"name": "w-1", "machine": "m-1"}, {"name": "w-foreign", "machine": "m-1"}]

    async def fake_output(*argv: str) -> bytes:
        if "status" in argv:
            return json.dumps({"workspaces": inventory}).encode()
        if "destroy" in argv:
            ws = argv[argv.index("destroy") + 1]
            destroyed.append(ws)
            inventory[:] = [w for w in inventory if w.get("name") != ws]
            return b""
        raise AssertionError(f"unexpected argv: {argv}")

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *args: ["cc-remote", *args])
    monkeypatch.setattr(run, "HOME", tmp_path)

    db = tmp_path / "log.db"
    server = routed(db, {"host.release": run.release})
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})

    s1 = server.submit("task", "ask-2", {"brief": "first", "role": "builder"}).seq
    t1, r1 = f"task-{s1}", f"run-{s1}"
    p1 = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "s1"}, "1.jsonl")
    server.submit("run.started", r1, {"host": "m-1", "workspace": "w-1", "stream": str(p1), "pid": 7})
    s2 = server.submit("task", "ask-2", {"brief": "higher rank", "role": "builder"}).seq
    t2 = f"task-{s2}"
    server.state = server.state.put(replace(server.state[t2], rank=0))
    server.submit("run.ended", r1, {"outcome": "lost"})

    assert server.state[t1].open and f"release-{r1}" not in server.state.subjects
    bws, bhost = reduce.held_hosts(server.state)
    assert "w-1" in bws and "m-1" in bhost

    # Stopping t1 starts release; foreign row blocks it across bounded RELEASE_TRIES.
    server.submit("task.stopped", t1, {"why": "superseded"})
    rid = f"release-{r1}"
    await drain(server)
    for attempt in range(reduce.RELEASE_TRIES - 1):
        held = server.state[rid]
        assert held.open and held.wait.deadline is not None and held.tries == attempt
        assert server.state.defects.get("host.unreleased", 0) == 0
        assert server.state["lane-a"].run is None
        server.submit("deadline.fired", rid, {"deadline": held.wait.deadline})
        await drain(server)

    # Exhausted: stops retrying, hands visibly to lane-a on OWNER, tallies defect once, zero destroys.
    escalated = server.state[rid]
    assert destroyed == []
    assert escalated.open and escalated.wait == OWNER and escalated.wait.deadline is None
    assert escalated.tries == reduce.RELEASE_TRIES and escalated.lane == "lane-a"
    assert server.state.defects["host.unreleased"] == 1
    owner_run = server.state["lane-a"].run
    assert owner_run is not None and server.state[owner_run].role == "owner"

    # Visible across ALL existing work/status paths!
    proj = run.projection(server.state, "lane-a")
    rel_open = [row for row in proj["open"] if row["id"] == rid]
    assert len(rel_open) == 1
    assert rel_open[0]["kind"] == "release" and rel_open[0]["status"] == "needs retry"
    assert f"ccu release {rid}" in rel_open[0]["words"] and "w-1" in rel_open[0]["title"]

    shown_live = spend.live(server.state, server.now())
    assert "Unreleased (1):" in shown_live and rid in shown_live and f"ccu release {rid}" in shown_live

    shown_hosts = spend.hosts(server.state, server.now())
    assert len(shown_hosts["unreleased"]) == 1
    assert shown_hosts["unreleased"][0]["id"] == rid and shown_hosts["unreleased"][0]["next"] == f"ccu release {rid}"

    listed = server.answer({"kind": "show", "subject": "lane-a", "data": {"list": True}})
    assert listed[rid] == "Release open"

    one = server.answer({"kind": "show", "subject": rid, "data": {}})
    assert one["lane"] == "lane-a" and one["workspace"] == "w-1" and one["next"] == f"ccu release {rid}"

    # Nobody can falsely mark deletion via RPC; foreign lane cannot retry another lane's release.
    assert "refused" in server.answer({"kind": "host.released", "subject": rid, "data": {"host": "m-1"}})
    other = Run(
        id="run-other", wait=Wait(deadline=server.now() + 999.0), role="owner", about="lane-other", lane="lane-other"
    )
    server.state = server.state.put(other)
    assert "refused" in server.answer({"kind": "host.release.retry", "subject": rid, "data": {"run": "run-other"}})
    assert rid in server.state.subjects and server.state[rid].open

    # Duplicate skip is a no-op; never-returned deadline mail never says "None on None".
    before_defects = dict(server.state.defects)
    server.submit("host.release.skipped", rid, {"host": "m-1", "workspace": "w-1"})
    assert dict(server.state.defects) == before_defects
    ev_skip = next(e for e in reversed(server.log.events()) if e.kind == "host.release.skipped")
    assert "ccu release" in mail(ev_skip)["text"] and "None" not in mail(ev_skip)["text"]
    assert "None" not in mail(replace(ev_skip, kind="deadline.fired", data={"deadline": 1.0}))["text"]

    # Owning lane retries once foreign workspace is gone -> real host.release destroys w-1 and closes release.
    inventory[:] = [{"name": "w-1", "machine": "m-1"}]
    reply = server.answer({"kind": "host.release.retry", "subject": rid, "data": {"run": owner_run}})
    assert "seq" in reply
    await drain(server)
    assert destroyed == ["w-1"]
    assert rid not in server.state.subjects
    assert spend.hosts(server.state, server.now())["unreleased"] == []
    assert not any(row["id"] == rid for row in run.projection(server.state, "lane-a")["open"])
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)

    for reloaded in (Log(db).replay(), Log(db).replay(rebuild=True)):
        assert rid not in reloaded.subjects
        assert dangling(reloaded) == [] and stalled(reloaded) == []


async def test_never_returned_release_and_missing_lane_escalate_to_lane_meta(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    server = routed(db)
    orphan = Run(
        id="run-99",
        wait=None,
        role="builder",
        about="task-missing",
        lane=None,
        host="m-9",
        workspace="w-9",
        stream="/s/99.jsonl",
        outcome="ok",
        finished=10.0,
    )
    rel = Release(id="release-run-99", wait=Wait(deadline=130.0), stream="/s/99.jsonl", tries=0)
    server.state = server.state.put(orphan, rel)
    for _ in range(reduce.RELEASE_TRIES):
        cur = server.state["release-run-99"]
        assert cur.wait.deadline is not None
        server.submit("deadline.fired", "release-run-99", {"deadline": cur.wait.deadline})

    held = server.state["release-run-99"]
    assert held.open and held.wait == OWNER and held.lane == "lane-meta" and held.tries == reduce.RELEASE_TRIES
    assert server.state.defects["host.unreleased"] == 1
    assert server.state["lane-meta"].run is not None
    assert any(row["id"] == "release-run-99" for row in run.projection(server.state, "lane-meta")["open"])
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_shared_and_retry_machines_defer_to_surviving_owner_without_six_minute_paging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destroyed: list[str] = []
    inventory: list[dict[str, Any]] = [{"name": "w-1", "machine": "m-1"}]

    async def fake_output(*argv: str) -> bytes:
        if "status" in argv:
            return json.dumps({"workspaces": inventory}).encode()
        if "destroy" in argv:
            ws = argv[argv.index("destroy") + 1]
            destroyed.append(ws)
            inventory[:] = [w for w in inventory if w.get("name") != ws]
            return b""
        raise AssertionError(f"unexpected argv: {argv}")

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *args: ["cc-remote", *args])

    db = tmp_path / "log.db"
    server = routed(db, {"host.release": run.release})
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 4})

    # Task 1 runs on m-1 / w-1 (surviving owner). Task 2 also ended on m-1 / w-1 (or shared machine m-1).
    s1 = server.submit("task", "ask-2", {"brief": "owner work", "role": "builder"}).seq
    t1, r1 = f"task-{s1}", f"run-{s1}"
    p1 = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "s1"}, "1.jsonl")
    server.submit("run.started", r1, {"host": "m-1", "workspace": "w-1", "stream": str(p1), "pid": 11})

    s2 = server.submit("task", "ask-2", {"brief": "shared work", "role": "builder"}).seq
    r2 = f"run-{s2}"
    p2 = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "s2"}, "2.jsonl")
    server.submit("run.started", r2, {"host": "m-1", "workspace": "w-1", "stream": str(p2), "pid": 12})

    # Task 2 finishes while Task 1's run-1 is still live on m-1.
    server.submit("run.ended", r2, {"outcome": "ok"})
    await drain(server)
    rid2 = f"release-{r2}"
    assert server.state[rid2].open and server.state[rid2].wait == until(r1)
    assert server.state[rid2].wait.deadline is None
    assert destroyed == []
    assert server.state.defects.get("host.unreleased", 0) == 0
    assert "waiting on" in spend.live(server.state, server.now())
    assert dangling(server.state) == [] and stalled(server.state) == []

    # Clear the owner turn woken by task 2 finishing, so we can prove NO paging happens during long wait!
    if server.state["lane-a"].run:
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    assert server.state["lane-a"].run is None

    # Even manual retry while surviving owner is live still defers instead of destroying or paging!
    server.answer({"kind": "host.release.retry", "subject": rid2, "data": {}})
    await drain(server)
    assert server.state[rid2].wait == until(r1) and destroyed == []

    # Task 1 loses run-1 while another higher-rank task occupies the single cap slot, so Task 1 stays queued to retry.
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
    s_hi = server.submit("task", "ask-2", {"brief": "priority", "role": "builder"}).seq
    t_hi = f"task-{s_hi}"
    server.state = server.state.put(replace(server.state[t_hi], rank=0))
    server.submit("run.ended", r1, {"outcome": "lost"})
    await drain(server)
    # release-run-2 smoothly shifts its wait from closed run-1 -> open retry task t1 (zero dangling, zero page!).
    assert server.state[t1].open and server.state[rid2].wait == until(t1)
    assert server.state[rid2].wait.deadline is None
    assert server.state.defects.get("host.unreleased", 0) == 0
    assert server.state["lane-a"].run is None
    assert destroyed == []
    assert dangling(server.state) == [] and stalled(server.state) == []

    # Once the priority task finishes, Task 1 starts its retry run; release-run-2 stays deferred on t1 + retry run!
    [r_hi_run] = [r for r in server.state.live(Run) if r.about == t_hi]
    p_hi = spool(tmp_path, {"type": "ccu.start", "host": "m-2", "workspace": "w-2", "step": "shi"}, "hi.jsonl")
    server.submit("run.started", r_hi_run.id, {"host": "m-2", "workspace": "w-2", "stream": str(p_hi), "pid": 13})
    server.submit("run.ended", r_hi_run.id, {"outcome": "ok"})
    await drain(server)
    if server.state["lane-a"].run:
        server.submit("run.ended", server.state["lane-a"].run, {"outcome": "ok"})
    retry_runs = [r for r in server.state.live(Run) if r.about == t1]
    assert len(retry_runs) == 1
    r1_retry = retry_runs[0].id
    server.submit("run.started", r1_retry, {"host": "m-1", "workspace": "w-1", "stream": str(p1), "pid": 14})
    assert server.state[rid2].open and server.state[rid2].wait.until and server.state[rid2].wait.deadline is None
    assert destroyed == ["w-2"]  # Only m-2/w-2 was destroyed; m-1/w-1 is STILL protected!

    # Now Task 1's retry run finishes ok -> surviving owner is gone -> release-run-2 wakes and releases cleanly!
    server.submit("run.ended", r1_retry, {"outcome": "ok"})
    await drain(server)
    assert rid2 not in server.state.subjects and f"release-{r1_retry}" not in server.state.subjects
    assert "w-1" in destroyed
    assert server.state.defects.get("host.unreleased", 0) == 0
    assert dangling(server.state) == [] and stalled(server.state) == []

    # Also verify skip-time host discovery defers to a live owner instead of burning retries.
    s3 = server.submit("task", "ask-2", {"brief": "live owner on m-5", "role": "builder"}).seq
    r3 = f"run-{s3}"
    server.submit("run.started", r3, {"host": "m-5", "workspace": "w-5", "stream": str(p1), "pid": 15})
    rel_x = Release(
        id="release-run-x", wait=Wait(deadline=server.now() + 120.0), stream=str(p2), tries=2, lane="lane-a"
    )
    server.state = server.state.put(rel_x)
    server.submit("host.release.skipped", "release-run-x", {"host": "m-5", "workspace": "w-x", "why": "machine held"})
    assert server.state["release-run-x"].wait == until(r3) and server.state["release-run-x"].tries == 0
    assert server.state.defects.get("host.unreleased", 0) == 0
    assert dangling(server.state) == [] and stalled(server.state) == []
    await close_daemon(server)


async def test_upgrade_and_restart_hands_off_three_historical_dec10_workspaces_without_auto_destroy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, ...]] = []
    inventory: list[dict[str, Any]] = [
        {"name": "w-dec10-a", "machine": "m-dec10-a"},
        {"name": "w-dec10-b", "machine": "m-dec10-b"},
        {"name": "w-dec10-c", "machine": "m-dec10-c"},
        {"name": "w-active-retry", "machine": "m-active"},
    ]

    async def fake_output(*argv: str) -> bytes:
        calls.append(argv)
        if "status" in argv:
            return json.dumps({"workspaces": inventory}).encode()
        if "destroy" in argv:
            ws = argv[argv.index("destroy") + 1]
            inventory[:] = [w for w in inventory if w.get("name") != ws]
            return b""
        raise AssertionError(f"unexpected argv: {argv}")

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *args: ["cc-remote", *args])

    # Build a persisted log.db as installed 13c668ae would have left it:
    # - 3 historical Dec 10 lost remote runs on closed tasks (two in lane-a, one with missing lane -> lane-meta)
    # - 1 active lost remote run whose task is STILL OPEN for retry (must stay protected)
    # - 1 pre-existing pre-upgrade Release row saved without new fields (must NOT be discarded or declared released)
    db = tmp_path / "log.db"
    server = routed(db)
    s_live = server.submit("task", "ask-2", {"brief": "still retrying", "role": "builder"}).seq
    t_live, r_live = f"task-{s_live}", f"run-{s_live}"
    server.state = server.state.put(
        replace(server.state[t_live], wait=OWNER),
        Run(
            id=r_live,
            wait=None,
            role="builder",
            about=t_live,
            lane="lane-a",
            host="m-active",
            workspace="w-active-retry",
            stream=str(tmp_path / "active.jsonl"),
            outcome="lost",
            finished=1797000000.0,
        ),
    )

    hist = [
        ("run-90001", "task-90001", "lane-a", "m-dec10-a", "w-dec10-a", 1796910000.0),
        ("run-90002", "task-90002", "lane-a", "m-dec10-b", "w-dec10-b", 1796920000.0),
        ("run-90003", "task-90003", "lane-gone", "m-dec10-c", "w-dec10-c", 1796930000.0),
    ]
    for rid, tid, lid, h, ws, fin in hist:
        server.state = server.state.put(
            Run(
                id=rid,
                wait=None,
                role="builder",
                about=tid,
                lane=lid,
                host=h,
                workspace=ws,
                stream=str(tmp_path / f"{rid}.jsonl"),
                outcome="lost",
                finished=fin,
            )
        )
    # Persist state and rewrite one pre-existing Release row in exact pre-upgrade 13c668ae JSON shape.
    known_duty = Release(id="release-run-88888", wait=OWNER, stream=str(tmp_path / "88888.jsonl"), tries=3)
    server.state = server.state.put(known_duty)
    server.log.persist(State(), server.state, {}, full=True)
    old_schema = log.schema()
    old_schema["Release"] = {
        k: v
        for k, v in old_schema["Release"].items()
        if k in ("id", "wait", "title", "title_digest", "stream", "tries")
    }
    server.log.db.execute("update state set value = ? where key = 'schema'", (json.dumps(old_schema, sort_keys=True),))
    old_row = {
        k: v for k, v in json.loads(log.row(known_duty)[2]).items() if k not in ("lane", "host", "workspace", "why")
    }
    server.log.db.execute("update subjects set data = ? where id = 'release-run-88888'", (json.dumps(old_row),))
    await close_daemon(server)

    # Upgrade boot #1: loads persisted state cleanly (NO refold!), ZERO cc-remote calls, ZERO auto-destroys!
    execs: dict[str, Any] = {
        k: noop_exec
        for k in ("run.start", "run.stop", "run.follow", "run.check", "judge", "publish", "react", "status", "title")
    } | {"host.release": run.release}
    upgraded = Daemon(Log(db), execs)
    upgraded.started()
    upgraded.resume()
    await drain(upgraded)

    assert calls == []  # ZERO cc-remote status or destroy calls merely because this version started!
    assert not [e for e in upgraded.log.events() if e.kind == "host.released"]
    assert upgraded.state.defects.get("host.unreleased", 0) == 0

    # All three historical Dec 10 workspaces are now visible open Release(wait=OWNER) duties on named lanes!
    assert upgraded.state["release-run-90001"].open and upgraded.state["release-run-90001"].wait == OWNER
    assert upgraded.state["release-run-90001"].lane == "lane-a"
    assert upgraded.state["release-run-90002"].open and upgraded.state["release-run-90002"].wait == OWNER
    assert upgraded.state["release-run-90002"].lane == "lane-a"
    assert upgraded.state["release-run-90003"].open and upgraded.state["release-run-90003"].wait == OWNER
    assert upgraded.state["release-run-90003"].lane == "lane-meta"  # missing lane-gone falls back to lane-meta

    # Pre-existing duty preserved (not discarded, not declared released); active retry box untouched!
    assert upgraded.state["release-run-88888"].open and upgraded.state["release-run-88888"].wait == OWNER
    assert f"release-{r_live}" not in upgraded.state.subjects

    # lane-a wakes ONCE (one owner run sees both release-run-90001 and release-run-90002), lane-meta wakes ONCE!
    assert upgraded.state["lane-a"].run is not None
    assert upgraded.state["lane-meta"].run is not None
    open_a = {r["id"] for r in run.projection(upgraded.state, "lane-a")["open"] if r["kind"] == "release"}
    open_m = {r["id"] for r in run.projection(upgraded.state, "lane-meta")["open"] if r["kind"] == "release"}
    assert open_a == {"release-run-90001", "release-run-90002"}
    assert "release-run-90003" in open_m and "release-run-88888" in open_m
    assert "ccu release release-run-90001" in spend.live(upgraded.state, upgraded.now())
    assert dangling(upgraded.state) == [] and stalled(upgraded.state) == []

    # Finish the one-time upgrade wake turns, then do Upgrade boot #2 (restart before action):
    upgraded.submit("run.ended", upgraded.state["lane-a"].run, {"outcome": "ok"})
    upgraded.submit("run.ended", upgraded.state["lane-meta"].run, {"outcome": "ok"})
    await close_daemon(upgraded)

    restarted = Daemon(Log(db), execs)
    restarted.started()
    restarted.resume()
    await drain(restarted)
    assert calls == []  # Still ZERO destroy calls!
    assert restarted.state["lane-a"].run is None and restarted.state["lane-meta"].run is None  # No repeat wake!
    assert all(restarted.state[f"release-{r}"].wait == OWNER for r, *_ in hist)

    # Explicit safe retry on ONE of the three (even with missing spool file!) uses Run metadata and destroys ONLY it!
    reply = restarted.answer({"kind": "host.release.retry", "subject": "release-run-90001", "data": {}})
    assert "seq" in reply
    await drain(restarted)
    assert any("destroy" in c and "w-dec10-a" in c for c in calls)
    assert not any("w-dec10-b" in c or "w-dec10-c" in c for c in calls)
    assert "release-run-90001" not in restarted.state.subjects
    assert restarted.state["release-run-90002"].open and restarted.state["release-run-90003"].open
    assert dangling(restarted.state) == [] and stalled(restarted.state) == []
    await close_daemon(restarted)


async def test_abort_workspace_protects_shared_foreign_and_blank_machine(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destroyed: list[str] = []
    inventory: list[dict[str, Any]] = [{"name": "w-1", "machine": "m-1"}, {"name": "w-other", "machine": ""}]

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

    inventory[:] = [{"name": "w-1", "machine": "m-1"}]
    assert await run.abort_workspace(head, stream, State()) == {}
    assert destroyed == ["w-1"]


async def test_cursor_release_defers_to_live_owner_and_handles_confirmed_404(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archived: list[str] = []
    status_code = 200
    agent_present = True

    class FakeClient:
        async def archive(self, aid: str) -> None:
            archived.append(aid)
            if status_code != 200:
                req = httpx.Request("POST", f"https://api.cursor.com/v1/agents/{aid}/archive")
                raise httpx.HTTPStatusError("err", request=req, response=httpx.Response(status_code, request=req))

        async def agent(self, aid: str) -> dict[str, Any] | None:
            return {"agent": {"id": aid}} if agent_present else None

    monkeypatch.setattr(run, "cursor_client", lambda: FakeClient())
    p = spool(tmp_path, {"type": "ccu.start", "driver": "cursor", "host": "cursor:bc-1", "agent_id": "bc-1"})
    live = Run(id="run-2", wait=Wait(deadline=100.0), role="implement", about="task-2", host="cursor:bc-1")
    eff = Effect("host.release", {"release": "release-run-1", "stream": str(p)})

    # Shared live run skips at executor level too.
    assert (await run.release("2.0", eff, State().put(live)))[0] == "host.release.skipped"
    assert archived == []

    # Missing agent_id skips.
    p_bad = spool(tmp_path, {"type": "ccu.start", "driver": "cursor", "host": "cursor:bc-1"}, "bad.jsonl")
    assert (
        await run.release("2.1", Effect("host.release", {"release": "release-run-9", "stream": str(p_bad)}), State())
    )[0] == "host.release.skipped"

    # 500 error skips (never falsely marks released).
    status_code = 500
    assert (await run.release("2.2", eff, State()))[0] == "host.release.skipped"

    # 404 confirmed absent by agent() -> host.released!
    status_code, agent_present = 404, False
    assert (await run.release("2.3", eff, State()))[0] == "host.released"

    # 200 ok -> host.released!
    status_code = 200
    assert (await run.release("2.4", eff, State()))[0] == "host.released"
    assert "ccu release SUBJECT" in cli.usage()


async def test_deferred_release_and_lost_run_survive_restart_with_replay_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destroyed: list[str] = []
    inventory: list[dict[str, Any]] = [{"name": "w-1", "machine": "m-1"}]

    async def fake_output(*argv: str) -> bytes:
        if "status" in argv:
            return json.dumps({"workspaces": inventory}).encode()
        if "destroy" in argv:
            ws = argv[argv.index("destroy") + 1]
            destroyed.append(ws)
            inventory[:] = [w for w in inventory if w.get("name") != ws]
            return b""
        raise AssertionError(f"unexpected argv: {argv}")

    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "remote", lambda *args: ["cc-remote", *args])

    db = tmp_path / "log.db"
    execs: dict[str, Any] = {
        k: noop_exec
        for k in ("run.start", "run.stop", "run.follow", "run.check", "judge", "publish", "react", "status", "title")
    } | {"host.release": run.release}
    server = routed(db, {"host.release": run.release})
    server.submit("budget.configured", BUDGET, DEFAULT | {"caps": 4})

    s1 = server.submit("task", "ask-2", {"brief": "owner", "role": "builder"}).seq
    r1 = f"run-{s1}"
    p1 = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "s1"}, "1.jsonl")
    server.submit("run.started", r1, {"host": "m-1", "workspace": "w-1", "stream": str(p1), "pid": 21})

    s2 = server.submit("task", "ask-2", {"brief": "sibling", "role": "builder"}).seq
    r2 = f"run-{s2}"
    p2 = spool(tmp_path, {"type": "ccu.start", "host": "m-1", "workspace": "w-1", "step": "s2"}, "2.jsonl")
    server.submit("run.started", r2, {"host": "m-1", "workspace": "w-1", "stream": str(p2), "pid": 22})
    server.submit("run.ended", r2, {"outcome": "ok"})
    await drain(server)
    rid2 = f"release-{r2}"
    assert server.state[rid2].wait == until(r1) and destroyed == []

    # Restart while r1 is still live and rid2 is deferred on r1.
    await close_daemon(server)
    restarted = Daemon(Log(db), execs)
    restarted.started()
    restarted.resume()
    await drain(restarted)
    assert restarted.state[rid2].wait == until(r1) and destroyed == []
    assert dangling(restarted.state) == [] and stalled(restarted.state) == []

    # r1 finishes after restart -> rid2 and release-r1 both wake and clean up w-1.
    restarted.submit("run.ended", r1, {"outcome": "ok"})
    await drain(restarted)
    assert rid2 not in restarted.state.subjects and f"release-{r1}" not in restarted.state.subjects
    assert "w-1" in destroyed
    await close_daemon(restarted)

    persisted, rebuilt = Log(db).replay(), Log(db).replay(rebuild=True)
    assert persisted == rebuilt
    assert dangling(persisted) == [] and stalled(persisted) == []
