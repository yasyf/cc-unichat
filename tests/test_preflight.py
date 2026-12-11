from __future__ import annotations

import asyncio
import copy
import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, preflight, reduce, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Event, Run, State, Task, until
from cc_unichat.sim.grade import dangling, stalled


def valid_drive() -> dict[str, Any]:
    return {
        "deliverable": "Benchmark query plans and choose storage engine",
        "kinds": {
            "research": {
                "worker": "research",
                "produces": "research note",
                "criteria": ["Cite measured latency and memory"],
                "checks": [{"id": "note", "kind": "evidence", "summary": "Measured numbers with refs"}],
                "verify": True,
            },
            "experiment": {
                "worker": {"role": "builder", "batch": True},
                "produces": "benchmark",
                "criteria": ["Reproducible throughput table"],
                "checks": ["pytest -q tests/bench"],
                "resources": [{"kind": "cloud-vm", "scope": "sandbox"}],
            },
            "decision": {
                "worker": "review",
                "card": True,
                "produces": "card",
                "criteria": ["Names tradeoffs and cost per option"],
                "checks": [{"id": "card-doc", "kind": "doc", "doc_kind": "decide"}],
            },
            "teardown": {
                "worker": "operator",
                "produces": "cleanup receipt",
                "criteria": ["Confirm all sandbox VMs terminated"],
                "verify": True,
            },
        },
        "items": [
            {"id": "r1", "kind": "research", "brief": "Profile engine A read path"},
            {"id": "r2", "kind": "research", "brief": "Profile engine B write path"},
            {
                "id": "exp1",
                "kind": "experiment",
                "brief": "Run synthetic benchmark on sandbox VM",
                "teardown": {"item": "cleanup"},
            },
            {
                "id": "j1",
                "worker": "job",
                "brief": "Run baseline unit tests",
                "command": "pytest -q",
                "criteria": ["Baseline green"],
                "checks": [{"id": "suite", "kind": "job"}],
            },
            {"id": "cleanup", "kind": "teardown", "brief": "Terminate sandbox VMs from exp1"},
            {
                "id": "pick",
                "kind": "decision",
                "brief": "Draft storage engine decision card",
                "doc": {
                    "title": "Pick storage engine",
                    "blocks": [
                        {
                            "kind": "options",
                            "options": [{"label": "Engine A", "cost": "low"}, {"label": "Engine B", "cost": "medium"}],
                            "recommended": "Engine A",
                            "reason": "Lower p99 latency in benchmarks",
                        }
                    ],
                },
            },
            {
                "id": "impl1",
                "worker": {"role": "implement", "repo": "yasyf/cc-unichat", "effort": "high"},
                "brief": "Implement chosen storage engine",
                "priority": 5,
                "acceptance": ["All engine tests pass"],
                "checks": {"deterministic": ["pytest tests/engine"], "judgment": ["No regressions"]},
            },
        ],
        "edges": [
            {"from": "exp1", "to": "cleanup"},
            {"from": "r1", "to": "pick"},
            {"from": "r2", "to": "pick"},
            {"from": "pick", "to": "impl1"},
        ],
        "limits": {"workers": 3, "jobs": 10},
    }


def make_invalid_cases() -> list[tuple[str, dict[str, Any], str, str]]:
    cases: list[tuple[str, dict[str, Any], str, str]] = []

    def add(name: str, mut: Any, code: str, offending: str) -> None:
        d = valid_drive()
        mut(d)
        cases.append((name, d, code, offending))

    add(
        "unknown-edge-from",
        lambda d: d["edges"].append({"from": "ghost", "to": "pick"}),
        "unknown_endpoint",
        "edges[4]",
    )
    add("unknown-edge-to", lambda d: d["edges"].append({"from": "r1", "to": "ghost"}), "unknown_endpoint", "edges[4]")
    add("unknown-item-after", lambda d: d["items"][-1].update({"after": ["ghost"]}), "unknown_endpoint", "impl1")
    add("self-cycle", lambda d: d["edges"].append({"from": "r1", "to": "r1"}), "cycle", "r1")
    add("multi-node-cycle", lambda d: d["edges"].append({"from": "impl1", "to": "r1"}), "cycle", "r1")
    add(
        "criteria-no-check-or-verify",
        lambda d: d["items"].append(
            {"id": "bad-crit", "worker": "research", "brief": "Unverified work", "criteria": ["Must be fast"]}
        ),
        "unverified_criteria",
        "bad-crit",
    )
    add(
        "acceptance-empty-checks",
        lambda d: d["items"].append(
            {"id": "bad-acc", "worker": "builder", "brief": "Empty checks", "acceptance": ["Passes"], "checks": []}
        ),
        "unverified_criteria",
        "bad-acc",
    )
    add(
        "kind-verify-overridden-false",
        lambda d: d["items"].append(
            {"id": "bad-over", "kind": "research", "brief": "Disabled verify", "checks": [], "verify": False}
        ),
        "unverified_criteria",
        "bad-over",
    )
    add(
        "review-checks-empty",
        lambda d: d["items"].append(
            {
                "id": "bad-rev",
                "worker": "builder",
                "brief": "Empty review checks",
                "criteria": ["Clean diff"],
                "checks": {"deterministic": [], "judgment": []},
            }
        ),
        "unverified_criteria",
        "bad-rev",
    )
    add(
        "criterion-unknown-check-ref",
        lambda d: d["items"].append(
            {
                "id": "bad-ref",
                "worker": "builder",
                "brief": "Bad ref",
                "criteria": [{"text": "Passes", "check": "missing"}],
                "checks": [{"id": "other", "kind": "evidence"}],
            }
        ),
        "unverified_criteria",
        "bad-ref",
    )
    add("narrow-first-gen", lambda d: d["limits"].update({"workers": 4}), "narrow_first_gen", "limits.workers")
    add(
        "resource-no-teardown",
        lambda d: d["items"].append(
            {
                "id": "leak1",
                "worker": "builder",
                "brief": "Launch untracked box",
                "resources": [{"kind": "cloud-vm", "scope": "sandbox"}],
            }
        ),
        "missing_teardown",
        "leak1",
    )
    add(
        "resource-blank-owner",
        lambda d: d["items"].append(
            {
                "id": "leak2",
                "worker": "builder",
                "brief": "Blank owner",
                "resources": ["sandbox-vm"],
                "teardown": {"owner": "   "},
            }
        ),
        "missing_teardown",
        "leak2",
    )
    add(
        "resource-teardown-item-not-downstream",
        lambda d: d["items"][2].update({"teardown": {"item": "r1"}}),
        "missing_teardown",
        "exp1",
    )
    add(
        "resource-teardown-item-missing",
        lambda d: d["items"][2].update({"teardown": {"item": "nonexistent"}}),
        "missing_teardown",
        "exp1",
    )
    add(
        "card-no-research",
        lambda d: d["items"].append({"id": "bare-card", "kind": "decision", "brief": "Ask owner without research"}),
        "unsupported_card",
        "bare-card",
    )
    add(
        "card-only-builder-upstream",
        lambda d: (
            d["items"].append({"id": "builder-card", "kind": "decision", "brief": "Card after builder only"}),
            d["edges"].append({"from": "exp1", "to": "builder-card"}),
        ),
        "unsupported_card",
        "builder-card",
    )
    add(
        "card-research-role-self-unbacked",
        lambda d: d["items"].append(
            {"id": "self-card", "worker": "research", "card": True, "brief": "Self-only research card"}
        ),
        "unsupported_card",
        "self-card",
    )
    add(
        "resource-mixed-second-missing-teardown",
        lambda d: d["items"].append(
            {
                "id": "leak3",
                "worker": "builder",
                "brief": "Mixed per-resource teardown",
                "resources": [{"kind": "vm", "teardown": {"owner": "operator"}}, {"kind": "bucket"}],
            }
        ),
        "missing_teardown",
        "leak3",
    )
    add(
        "invalid-last-item-doc-null",
        lambda d: d["items"].append({"id": "bad-doc", "kind": "decision", "brief": "Bad doc", "doc": None}),
        "schema",
        "bad-doc",
    )
    add(
        "invalid-last-item-implement-no-repo",
        lambda d: d["items"].append({"id": "last-bad", "worker": "implement", "brief": "Missing repo"}),
        "schema",
        "last-bad",
    )
    return cases


def test_valid_fixture_passes_preflight_and_cli_check_offline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setenv("CCU_URL", "http://127.0.0.1:1")

    def forbid(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError(f"ccu drive check must stay offline: {args} {kwargs}")

    monkeypatch.setattr(cli, "rpc", forbid)
    monkeypatch.setattr(cli, "send", forbid)

    drive = valid_drive()
    plan = preflight.validate(drive)
    assert plan.deliverable == drive["deliverable"]
    assert plan.first_generation == ("r1", "r2", "exp1")
    assert [it.id for it in plan.items] == ["r1", "r2", "exp1", "j1", "cleanup", "pick", "impl1"]
    assert plan.limits == {"workers": 3, "jobs": 10}

    path = tmp_path / "drive.json"
    path.write_text(json.dumps(drive))
    runner = CliRunner()
    for argv, stdin in (
        (["drive", "check", str(path)], None),
        (["drive", "check", json.dumps(drive)], None),
        (["drive", "check", "-"], json.dumps(drive)),
    ):
        res = runner.invoke(cli.main, argv, input=stdin)
        assert res.exit_code == 0, res.output
        out = json.loads(res.output)
        assert out == {
            "ok": True,
            "deliverable": drive["deliverable"],
            "kinds": ["decision", "experiment", "research", "teardown"],
            "items": ["r1", "r2", "exp1", "j1", "cleanup", "pick", "impl1"],
            "first_generation": ["r1", "r2", "exp1"],
            "limits": {"workers": 3, "jobs": 10},
        }

    # No daemon state files written during offline check.
    assert [p.name for p in tmp_path.iterdir()] == ["drive.json"]

    # Usage advertises both drive check and drive start without altering ccu check.
    shown = cli.usage()
    assert "ccu drive check DEFINITION" in shown
    assert "ccu drive start TARGET DEFINITION" in shown
    assert "ccu check page|say|decide DOC" in shown


def test_cards_with_cited_research_or_transitive_research_and_owner_teardown_pass() -> None:
    drive = valid_drive()
    drive["items"][2]["teardown"] = {"owner": "operator", "how": "terminate sandbox VMs"}
    drive["items"].append(
        {
            "id": "prior-card",
            "worker": "review",
            "card": True,
            "brief": "Card citing prior research record",
            "research": ["RS-42"],
            "criteria": ["Options priced"],
            "verify": True,
        }
    )
    drive["items"].append(
        {
            "id": "transitive-card",
            "worker": "review",
            "produces": "card",
            "brief": "Card after research -> job",
            "criteria": ["Backed by benchmark"],
            "verify": "review",
        }
    )
    drive["edges"].extend([{"from": "r1", "to": "j1"}, {"from": "j1", "to": "transitive-card"}])
    plan = preflight.validate(drive)
    assert "prior-card" in [it.id for it in plan.items]
    assert "transitive-card" in [it.id for it in plan.items]


@pytest.mark.anyio
@pytest.mark.parametrize(("name", "bad_drive", "expected_code", "offending"), make_invalid_cases())
async def test_invalid_cases_rejected_with_item_and_fix_and_zero_partial_launches(
    name: str, bad_drive: dict[str, Any], expected_code: str, offending: str, tmp_path: Path
) -> None:
    # 1. Direct validator raises PreflightError naming offending item, code, and fix.
    with pytest.raises(preflight.PreflightError) as exc_info:
        preflight.validate(bad_drive)
    err = exc_info.value
    matched = [i for i in err.issues if i.code == expected_code and i.item == offending]
    assert matched, (name, err.issues)
    assert all(i.fix.strip() for i in err.issues)
    msg = str(err)
    assert f"[{offending}] ({expected_code})" in msg and "Fix:" in msg

    # 2. Offline CLI `ccu drive check` and `ccu drive start` emit the exact same rejection without contacting daemon.
    runner = CliRunner()
    chk = runner.invoke(cli.main, ["drive", "check", json.dumps(bad_drive)])
    st = runner.invoke(cli.main, ["drive", "start", "lane-a", json.dumps(bad_drive)])
    assert chk.exit_code == 2 and f"[{offending}] ({expected_code})" in chk.output and "Fix:" in chk.output
    assert st.exit_code == 2 and f"[{offending}] ({expected_code})" in st.output and "Fix:" in st.output

    # 3. Direct daemon RPC rejects BEFORE appending any event, creating any Task/Ask, or launching any Run.
    launched: list[str] = []

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        launched.append(effect.data["run"])
        return "run.started", effect.data["run"], {"host": "sim"}

    daemon = Daemon(Log(tmp_path / f"{name}.db"), {"run.start": fake_start}, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        seq_before = daemon.state.seq
        asks_before = list(daemon.state.of(Ask))
        reply = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": bad_drive}})
        assert "refused" in reply and f"[{offending}] ({expected_code})" in reply["refused"]
        assert daemon.state.seq == seq_before
        assert list(daemon.state.of(Task)) == []
        assert list(daemon.state.of(Run)) == []
        assert list(daemon.state.of(Ask)) == asks_before
        assert launched == []
        assert daemon.log.pending() == []
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_schema_and_target_refusals(tmp_path: Path) -> None:
    for raw in ("not-an-object", {}, {"deliverable": "", "kinds": {}, "items": [], "edges": [], "limits": {}}):
        with pytest.raises(preflight.PreflightError):
            preflight.validate(raw)

    bad_role = valid_drive()
    bad_role["items"][0]["worker"] = "card"
    with pytest.raises(preflight.PreflightError, match="mark cards with card: true"):
        preflight.validate(bad_role)

    remote_local_job = valid_drive()
    remote_local_job["items"][3]["host"] = "local"
    assert preflight.validate(remote_local_job, local=True)
    with pytest.raises(preflight.PreflightError, match="remote run may schedule only box jobs"):
        preflight.validate(remote_local_job, local=False)

    daemon = Daemon(Log(tmp_path / "auth.db"), {}, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        daemon.submit("lane.configured", "lane-b", {"channel": "C2"})
        daemon.submit("lane.asked", "lane-a", {"text": "open ask"})
        owner_a = next(r.id for r in daemon.state.live(Run) if r.lane == "lane-a" and r.role == "owner")
        daemon.submit("task", "ask-4", {"brief": "worker", "role": "research"})
        worker_a = next(r.id for r in daemon.state.live(Run) if r.role == "research")

        # Cross-lane refused.
        r1 = daemon.answer(
            {"kind": "drive.started", "subject": "lane-b", "data": {"run": owner_a, "drive": valid_drive()}}
        )
        assert r1 == {"refused": "lane-b is outside this run's lane"}
        # Non-coordinator run cannot open a drive directly on a lane.
        r2 = daemon.answer(
            {"kind": "drive.started", "subject": "lane-a", "data": {"run": worker_a, "drive": valid_drive()}}
        )
        assert r2 == {"refused": "only a lane's coordinator opens a drive on it"}
        # Remote call with no run refused.
        r3 = daemon.answer(
            {"kind": "drive.started", "subject": "lane-a", "data": {"drive": valid_drive()}}, local=False
        )
        assert r3 == {"refused": "lane-a is outside this run's lane"}
        # Closed ask refused.
        daemon.state = daemon.state.put(
            Ask(id="ask-closed", wait=None, words="done", source="ask-closed", lane="lane-a")
        )
        r4 = daemon.answer({"kind": "drive.started", "subject": "ask-closed", "data": {"drive": valid_drive()}})
        assert r4 == {"refused": "ask-closed is already closed"}
        # Non-lane/ask subject refused.
        r5 = daemon.answer({"kind": "drive.started", "subject": "task-5", "data": {"drive": valid_drive()}})
        assert r5 == {"refused": "task-5 is not a lane or ask"}
    finally:
        for t in list(daemon.running):
            t.cancel()
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_valid_drive_start_dispatches_dag_via_cli_and_replays_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)

    started: list[tuple[str, str]] = []

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        started.append((effect.data["about"], effect.data["role"]))
        return "run.started", effect.data["run"], {"host": "sim"}

    async def fake_title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    daemon = Daemon(Log(tmp_path / "live.db"), {"run.start": fake_start, "title": fake_title}, now=lambda: 100.0)

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    daemon.submit("lane.configured", "lane-a", {"channel": "C1"})

    drive = valid_drive()
    drive_file = tmp_path / "valid.json"
    drive_file.write_text(json.dumps(drive))

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            res = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["drive", "start", "lane-a", str(drive_file), "--ledger", "started engine drive"],
            )
            assert res.exit_code == 0, res.output
            await drain()
            reply = json.loads(res.output)
            ask_id, task_map = reply["ask"], reply["tasks"]
            assert ask_id == f"ask-{reply['seq']}"
            assert set(task_map) == {"r1", "r2", "exp1", "j1", "cleanup", "pick", "impl1"}
            assert daemon.state[ask_id].deliverable == drive["deliverable"]
            assert daemon.state["lane-a"].ledger == ("started engine drive",)

            # Gen-0 tasks started immediately (3 workers + 1 shared job); downstream tasks wait on exact prerequisites.
            assert set(started) == {
                (task_map["r1"], "research"),
                (task_map["r2"], "research"),
                (task_map["exp1"], "builder"),
                (task_map["j1"], "job"),
            }
            assert daemon.state[task_map["cleanup"]].after == (task_map["exp1"],)
            assert daemon.state[task_map["cleanup"]].wait == until(task_map["exp1"])
            assert daemon.state[task_map["pick"]].after == (task_map["r1"], task_map["r2"])
            assert daemon.state[task_map["pick"]].wait == until(task_map["r1"], task_map["r2"])
            assert daemon.state[task_map["impl1"]].after == (task_map["pick"],)
            assert daemon.state[task_map["impl1"]].priority == 5
            assert daemon.state[task_map["impl1"]].repo == "yasyf/cc-unichat"
            assert daemon.state[task_map["r1"]].needs["kind"] == "research"
            assert "criteria" not in daemon.state[task_map["r1"]].needs  # inherited from kind, not copied
            assert dangling(daemon.state) == [] and stalled(daemon.state) == []

            # Complete r1 and r2 -> pick unlocks automatically via task-105025's scheduler!
            for iid in ("r1", "r2"):
                rid = next(r.id for r in daemon.state.live(Run) if r.about == task_map[iid])
                daemon.submit("run.ended", rid, {"outcome": "ok"})
            await drain()
            assert (task_map["pick"], "review") in started
            assert dangling(daemon.state) == [] and stalled(daemon.state) == []

            # Replay from seq 0 reproduces identical State.
            check_log = Log(tmp_path / "live.db")
            try:
                replayed = check_log.replay(rebuild=True)
            finally:
                check_log.db.close()
            assert replayed == daemon.state
    finally:
        for t in list(daemon.running):
            t.cancel()
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_drive_start_on_existing_open_ask_and_kind_defined_hook(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    defined: list[tuple[str, dict[str, Any]]] = []

    def fake_kind_defined(state: State, event: Event) -> reduce.Result:
        defined.append((event.subject, dict(event.data)))
        return state, []

    monkeypatch.setitem(reduce.HANDLERS, "kind.defined", fake_kind_defined)
    daemon = Daemon(Log(tmp_path / "ask.db"), {}, now=lambda: 50.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        daemon.submit("lane.asked", "lane-a", {"text": "start engine drive"})
        ask_id = next(a.id for a in daemon.state.of(Ask))
        drive = copy.deepcopy(valid_drive())
        drive["kinds"]["contracted"] = {
            "worker": "builder",
            "deliverable": "patch",
            "acceptance": ["tests green"],
            "verify": True,
        }
        reply = daemon.answer({"kind": "drive.started", "subject": ask_id, "data": {"drive": drive}})
        assert reply["ask"] == ask_id
        assert daemon.state[ask_id].deliverable == drive["deliverable"]
        assert {d["name"] for _, d in defined} == {"research", "experiment", "decision", "teardown", "contracted"}
        contracted = next(d for _, d in defined if d["name"] == "contracted")
        assert contracted["produces"] == "patch" and contracted["criteria"] == ["tests green"]
        # Only 106531 KIND_FIELDS forwarded to kind.defined.
        for lane_id, payload in defined:
            assert lane_id == "lane-a"
            assert set(payload) <= {"name", *preflight.KIND_FIELDS}
    finally:
        for t in list(daemon.running):
            t.cancel()
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()
