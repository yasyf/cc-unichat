from __future__ import annotations

import asyncio
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, cloud, config, reduce, run
from cc_unichat.daemon import Daemon
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Event, Lane, Run, State, Task, until
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT


class StubProvider:
    def __init__(self, name: str = "stub", reply: Any = None) -> None:
        self.name = name
        self.reply = reply
        self.calls: list[str] = []

    async def verify(self, cleanup: cloud.Cleanup, cfg: Mapping[str, Any]) -> Any:
        self.calls.append(cleanup.id)
        if callable(self.reply):
            res = self.reply(cleanup, cfg)
            return await res if asyncio.iscoroutine(res) else res
        return self.reply


def step(
    state: State, seq: int, kind: str, subject: str, data: Mapping[str, Any], at: float | None = None
) -> tuple[State, list[Effect]]:
    ev = Event(seq, float(seq) if at is None else at, kind, subject, data)
    nxt, effs = reduce.reduce(state, ev)
    assert dangling(nxt) == [], (ev, dangling(nxt))
    assert stalled(nxt) == [], (ev, stalled(nxt))
    return nxt, effs


def good_identity(run_id: str) -> dict[str, Any]:
    return {
        "run": run_id,
        "session_name": cloud.aws_session_name(run_id),
        "default_attributed": True,
        "enforced": True,
        "env_override": None,
        "active_profile": "scratch-admin",
        "attributed": ("scratch-admin",),
        "preserved": ("managed-box",),
        "uncovered": {},
    }


def setup_lane_and_ask(state: State = State()) -> tuple[State, int]:
    s, _ = step(state, 1, "budget.configured", BUDGET, DEFAULT | {"job_caps": 5})
    s, _ = step(s, 2, "owner.said", "C1/1", {"text": "run spike", "channel": "C1"})
    s, _ = step(s, 3, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    return s, 4


def test_unconfigured_cloud_assigns_no_fake_duties(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(config.settings(), "cloud", {})
    s, n = setup_lane_and_ask()
    s, effs = step(s, n, "task", "ask-2", {"brief": "work", "role": "operator"})
    assert any(e.kind == "run.start" for e in effs)
    assert list(s.of(cloud.Cleanup)) == []


def test_prelaunch_durable_acceptance_for_worker_and_local_job_and_fail_closed_without_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(config.settings(), "cloud", {"provider": "stub"})
    s, n = setup_lane_and_ask()

    # 1. Local worker gets durable Cleanup accepted by lane-a in the same transaction as run.start.
    s, effs = step(s, n, "task", "ask-2", {"brief": "local worker", "role": "operator"})
    run_eff = next(e for e in effs if e.kind == "run.start")
    worker_run = run_eff.data["run"]
    c = s[f"cleanup-{worker_run}"]
    assert isinstance(c, cloud.Cleanup)
    assert (c.lane, c.ask, c.run, c.status, c.session) == (
        "lane-a",
        "ask-2",
        worker_run,
        "accepted",
        cloud.aws_session_name(worker_run),
    )
    assert c.wait == until(worker_run)

    # 2. Local shell job maps to requesting lane and derives session from durable run ID.
    s, effs = step(
        s,
        n + 1,
        "task",
        "ask-2",
        {"brief": "local shell job", "role": "job", "needs": {"command": "echo hi", "host": "local"}},
    )
    job_eff = next(e for e in effs if e.kind == "run.start")
    job_run = job_eff.data["run"]
    cj = s[f"cleanup-{job_run}"]
    assert isinstance(cj, cloud.Cleanup)
    assert (cj.lane, cj.ask, cj.run, cj.session, cj.status) == (
        "lane-a",
        "ask-2",
        job_run,
        cloud.aws_session_name(job_run),
        "accepted",
    )

    # 3. Remote box job is NOT tracked as a local assume-role launch.
    s, effs = step(
        s,
        n + 2,
        "task",
        "ask-2",
        {"brief": "remote box job", "role": "job", "needs": {"command": "echo hi", "host": "box"}},
    )
    box_eff = next(e for e in effs if e.kind == "run.start")
    assert f"cleanup-{box_eff.data['run']}" not in s.subjects

    # 4. Fail-closed in reducer if no valid named owning Lane exists for a tracked run.
    orphan_ask = Ask(id="ask-orphan", wait=OWNER, words="x", source="C1/99", lane="lane-missing")
    orphan_task = Task(id="task-99", wait=OWNER, ask="ask-orphan", lane="lane-missing", brief="orphan", role="operator")
    orphan_state = State().put(orphan_ask, orphan_task)
    # Schedule directly via run.start emission check
    r_orphan = Run(id="run-99", wait=OWNER, role="operator", about="task-99", lane="lane-missing")
    orphan_state = orphan_state.put(r_orphan)
    after_refused, refused_effs = cloud.track(
        orphan_state,
        orphan_state,
        Event(10, 10.0, "task", "ask-orphan", {}),
        [Effect("run.start", {"run": "run-99", "role": "operator", "about": "task-99", "lane": "lane-missing"})],
    )
    assert not any(e.kind == "run.start" for e in refused_effs)
    assert after_refused["run-99"].outcome == "unstarted"
    assert "named owning lane" in (after_refused["run-99"].result or "")
    assert "cleanup-run-99" not in after_refused.subjects


@pytest.mark.anyio
async def test_executor_fail_closed_refuses_spawn_without_durable_cleanup_acceptance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(config.settings(), "cloud", {"provider": "stub"})
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(cloud, "HOME", tmp_path)
    lane = Lane(id="lane-a", wait=OWNER, channel="C1")
    task = Task(
        id="task-1",
        wait=OWNER,
        ask="ask-1",
        lane="lane-a",
        brief="job",
        role=run.JOB,
        needs={"command": "echo should-not-run", "host": "local"},
    )
    r = Run(id="run-1", wait=OWNER, about="task-1", lane="lane-a", role=run.JOB, host="local")
    # Intentionally omit Cleanup subject from state
    kind, subj, data = await run.start(
        "1.0",
        Effect("run.start", {"run": "run-1", "about": "task-1", "role": run.JOB, "lane": "lane-a"}),
        State().put(lane, task, r),
    )
    assert (kind, subj, data["outcome"]) == ("run.ended", "run-1", "unstarted")
    assert "durable cleanup acceptance" in data["result"]


def test_completion_stop_loss_and_never_launched_transitions(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(config.settings(), "cloud", {"provider": "stub"})
    s, n = setup_lane_and_ask()

    # Case A: Normal completion -> enters verifying (never infers zero resources from task completion).
    s, effs = step(s, n, "task", "ask-2", {"brief": "work ok", "role": "operator"})
    r_ok = next(e.data["run"] for e in effs if e.kind == "run.start")
    s, _ = step(
        s, n + 1, "run.started", r_ok, {"host": "local", "stream": "/s/1", "pid": 1, "identity": good_identity(r_ok)}
    )
    s, effs = step(s, n + 2, "run.ended", r_ok, {"outcome": "ok", "result": "done"})
    assert s[f"cleanup-{r_ok}"].status == "verifying"
    assert any(e.kind == "cloud.verify" and e.data["cleanup"] == f"cleanup-{r_ok}" for e in effs)

    # Case B: Stop -> task.stopped preserves exact why (no stop-text changes) and run.ended enters verifying.
    s, effs = step(s, n + 3, "task", "ask-2", {"brief": "work stop", "role": "operator"})
    t_stop = f"task-{n + 3}"
    r_stop = next(e.data["run"] for e in effs if e.kind == "run.start")
    s, _ = step(
        s,
        n + 4,
        "run.started",
        r_stop,
        {"host": "local", "stream": "/s/2", "pid": 2, "identity": good_identity(r_stop)},
    )
    s, _ = step(s, n + 5, "task.stopped", t_stop, {"why": "exact stop reason"})
    assert s[t_stop].why == "exact stop reason"
    s, effs = step(s, n + 6, "run.ended", r_stop, {"outcome": "stopped", "result": "stopped: exact stop reason"})
    assert s[f"cleanup-{r_stop}"].status == "verifying"
    assert any(e.kind == "cloud.verify" and e.data["cleanup"] == f"cleanup-{r_stop}" for e in effs)

    # Case C: Loss (heartbeat timeout -> deadline.fired) -> enters verifying, never infers zero.
    s, effs = step(s, n + 7, "task", "ask-2", {"brief": "work lost", "role": "operator"})
    r_lost = next(e.data["run"] for e in effs if e.kind == "run.start")
    s, effs = step(s, n + 8, "deadline.fired", r_lost, {"deadline": s[r_lost].wait.deadline})
    assert s[r_lost].outcome == "lost"
    assert s[f"cleanup-{r_lost}"].status == "verifying"
    assert any(e.kind == "cloud.verify" and e.data["cleanup"] == f"cleanup-{r_lost}" for e in effs)

    # Case D: Pre-spawn unstarted closes verified(never_launched), then late run.started re-opens verifying.
    s, effs = step(s, n + 9, "task", "ask-2", {"brief": "never spawned", "role": "operator"})
    r_un = next(e.data["run"] for e in effs if e.kind == "run.start")
    s, _ = step(s, n + 10, "run.ended", r_un, {"outcome": "unstarted", "result": "missing binary"})
    assert s[f"cleanup-{r_un}"].status == "verified" and not s[f"cleanup-{r_un}"].open
    assert s[f"cleanup-{r_un}"].evidence["never_launched"] is True
    s, effs = step(
        s,
        n + 11,
        "run.started",
        r_un,
        {"host": "local", "stream": "/s/late", "pid": 9, "identity": good_identity(r_un)},
    )
    assert s[f"cleanup-{r_un}"].status == "verifying" and s[f"cleanup-{r_un}"].open
    assert any(e.kind == "cloud.verify" and e.data["cleanup"] == f"cleanup-{r_un}" for e in effs)


def test_receipts_delayed_audit_timeout_unobservable_and_owner_disposition(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(config.settings(), "cloud", {"provider": "stub"})
    s, n = setup_lane_and_ask()

    # 1. Delayed audit without complete receipt stays unresolved; complete receipt with verified absence resolves.
    s, effs = step(s, n, "task", "ask-2", {"brief": "delayed", "role": "operator"})
    r1 = next(e.data["run"] for e in effs if e.kind == "run.start")
    c1 = f"cleanup-{r1}"
    s, _ = step(
        s, n + 1, "run.started", r1, {"host": "local", "stream": "/s/1", "pid": 1, "identity": good_identity(r1)}
    )
    s, _ = step(
        s,
        n + 2,
        "cloud.receipt",
        r1,
        {
            "resources": [{"id": "i-111", "kind": "ec2_instance", "account": "111", "region": "us-west-2"}],
            "complete": False,
        },
    )
    s, _ = step(s, n + 3, "run.ended", r1, {"outcome": "ok"})
    # Delayed audit returns empty resources & audit_complete=False without affirmative
    # absence of i-111 -> MUST stay unresolved & keep i-111!
    s, _ = step(
        s, n + 4, "cloud.verified", c1, {"resources": [], "absent": [], "incomplete": [], "audit_complete": False}
    )
    assert s[c1].status == "unresolved" and s[c1].open
    assert [r["id"] for r in s[c1].resources] == ["i-111"]
    assert any("audit_incomplete" in u for u in s[c1].unresolved)

    # Now record a complete receipt and affirmative absence of i-111 -> resolves verified (receipt_backed=True)!
    s, _ = step(
        s,
        n + 5,
        "cloud.receipt",
        c1,
        {
            "resources": [{"id": "i-111", "kind": "ec2_instance", "account": "111", "region": "us-west-2"}],
            "complete": True,
            "source": "wrapper",
        },
    )
    s, _ = step(s, n + 6, "cloud.check", c1, {})
    s, _ = step(
        s,
        n + 7,
        "cloud.verified",
        c1,
        {
            "resources": [],
            "absent": [{"id": "i-111", "kind": "ec2_instance", "account": "111", "region": "us-west-2"}],
            "incomplete": [],
            "audit_complete": False,
        },
    )
    assert s[c1].status == "verified" and not s[c1].open and s[c1].evidence["receipt_backed"] is True

    # 2. Timeout never infers zero resources; explicit owner disposition closes without deletion; worker waiver refused.
    s, effs = step(s, n + 8, "task", "ask-2", {"brief": "timeout", "role": "operator"})
    r2 = next(e.data["run"] for e in effs if e.kind == "run.start")
    c2 = f"cleanup-{r2}"
    s, _ = step(
        s, n + 9, "run.started", r2, {"host": "local", "stream": "/s/2", "pid": 2, "identity": good_identity(r2)}
    )
    s, _ = step(s, n + 10, "run.ended", r2, {"outcome": "ok"})
    s, _ = step(s, n + 11, "deadline.fired", c2, {"deadline": s[c2].wait.deadline})
    assert s[c2].status == "unresolved" and "lookup_timeout" in s[c2].unresolved

    # Worker self-waiver refused by rule
    assert cloud.dispose_rule(s.subjects, c2, {"run": r2, "disposition": "keep", "why": "self"}) is not None
    # Explicit owner disposition succeeds
    assert cloud.dispose_rule(s.subjects, c2, {"disposition": "owner_handled", "why": "Owner confirmed kept"}) is None
    s, _ = step(
        s,
        n + 12,
        "cloud.dispose",
        c2,
        {"disposition": "owner_handled", "why": "Owner confirmed kept", "source": "slack"},
    )
    assert s[c2].status == "disposed" and not s[c2].open
    assert s[c2].disposition["disposition"] == "owner_handled"


@pytest.mark.anyio
async def test_restart_preserves_unresolved_ids_without_duplicate_wakes_and_surfaces_to_owners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(config.settings(), "cloud", {"provider": "stub"})
    prov = StubProvider(
        reply={
            "resources": [
                {
                    "id": "vol-io2-1",
                    "kind": "ebs_volume",
                    "account": "111",
                    "region": "us-west-2",
                    "state": "available",
                },
                {"id": "bucket-29tb", "kind": "s3_bucket", "account": "111", "region": "us-west-2", "state": "exists"},
            ],
            "absent": [],
            "incomplete": [],
            "audit_complete": True,
            "scopes_checked": ["111/us-west-2", "111/us-east-1"],
        }
    )
    monkeypatch.setitem(cloud.PROVIDERS, "stub", prov)
    db_path = tmp_path / "log.db"
    d = Daemon(Log(db_path), {"cloud.verify": cloud.verify_effect}, now=lambda: 100.0)
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "C1/1", {"text": "spike", "channel": "C1"})
    d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    # Simulate an active owner run so we test live inbox delivery + projection_diff
    owner_run = d.state["lane-a"].run
    assert owner_run is not None
    d.submit("task", "ask-2", {"brief": "local launch", "role": "operator"})
    worker_run = next(r.id for r in d.state.live(Run) if r.role == "operator")
    cid = f"cleanup-{worker_run}"

    before_proj = run.projection(d.state, "lane-a")
    d.submit(
        "run.started", worker_run, {"host": "local", "stream": "/s/w", "pid": 5, "identity": good_identity(worker_run)}
    )
    d.submit("run.ended", worker_run, {"outcome": "ok"})
    # Execute cloud.verify effect directly
    outcome = await cloud.verify_effect("v.0", Effect("cloud.verify", {"cleanup": cid, "run": worker_run}), d.state)
    assert outcome is not None
    d.submit(outcome[0], outcome[1], outcome[2])

    c = d.state[cid]
    assert c.status == "unresolved" and c.open
    assert {r["id"] for r in c.resources} == {"vol-io2-1", "bucket-29tb"}
    assert all(r["store"] is True for r in c.resources)

    # Live owner received inbox notification AND projection_diff detects the new unresolved Cleanup for warm resume!
    assert len(d.state[owner_run].inbox) >= 1
    after_proj = run.projection(d.state, "lane-a")
    diff = run.projection_diff(before_proj, after_proj)
    assert any(row["id"] == cid for row in after_proj["open"])
    assert any(row["id"] == cid for row in diff.get("open", ()))
    open_entry = next(row for row in after_proj["open"] if row["id"] == cid)
    assert set(open_entry["resources"]) == {"vol-io2-1", "bucket-29tb"}

    # Owner replies to ask-2, reads inbox, and completes its turns -> lane-a is idle; restart MUST NOT repeat wakes!
    d.submit("say", "ask-2", {"doc": {"blocks": [{"kind": "text", "text": "checking retained stores"}]}})
    while (live_owner := d.state["lane-a"].run) is not None:
        if inbox := d.state[live_owner].inbox:
            d.submit("inbox.read", live_owner, {"read": len(inbox)})
        d.submit("run.ended", live_owner, {"outcome": "ok", "session": "s-owner"})
    assert d.state["lane-a"].run is None and d.state["lane-a"].pending == ()

    restarted = Daemon(Log(db_path), {"cloud.verify": cloud.verify_effect}, now=lambda: 200.0)
    restarted.started()
    assert restarted.state[cid].status == "unresolved"
    assert {r["id"] for r in restarted.state[cid].resources} == {"vol-io2-1", "bucket-29tb"}
    assert restarted.state["lane-a"].run is None and restarted.state["lane-a"].pending == ()
    assert dangling(restarted.state) == [] and stalled(restarted.state) == []
    if d.timer:
        d.timer.cancel()
    if restarted.timer:
        restarted.timer.cancel()


def test_repo_plugin_extension_point_supplies_cloud_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(config.settings(), "cloud", {})

    class CustomRepo(changes.Repo):
        cloud_provider = StubProvider(name="plugin-aws")

    monkeypatch.setitem(changes.REPOS, "acme/app", CustomRepo("acme/app", {}))
    s, n = setup_lane_and_ask()
    s, effs = step(s, n, "task", "ask-2", {"brief": "repo work", "role": "operator", "repo": "acme/app"})
    rid = next(e.data["run"] for e in effs if e.kind == "run.start")
    c = s[f"cleanup-{rid}"]
    assert c.provider == "plugin-aws"
    prov, _ = cloud.resolve_provider(s, c)
    assert prov is CustomRepo.cloud_provider
