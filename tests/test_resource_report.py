from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, config, resources
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import Effect, State
from cc_unichat.resources import ScopeInventory
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_config import layers as config_layers
from tests.test_config import published

pytestmark = pytest.mark.anyio
_ = config_layers


def _noop_executors() -> dict[str, Any]:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    return dict.fromkeys(
        "react judge publish title rewrite status run.start run.follow run.stop run.check "
        "host.release operator.tell change.read change.grade enqueue withdraw".split(),
        noop,
    )


async def _close(d: Daemon) -> None:
    if d.timer:
        d.timer.cancel()
    for t in list(d.running):
        t.cancel()
    if d.running:
        await asyncio.gather(*list(d.running), return_exceptions=True)
    d.log.db.close()


def _setup_stopped_lane(d: Daemon, lane: str = "lane-drive") -> tuple[str, str]:
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "run drive", "channel": "C1"})
    d.submit("judge.answered", "ask-2", {"question": "route", "lane": lane, "channel": "C1"})
    d.submit("run.ended", d.state[lane].run, {"outcome": "ok"})
    d.submit("task", "ask-2", {"brief": "launch spike", "role": "builder"})
    run_id = next(r.id for r in d.state.live(resources.Run) if r.role == "builder")
    task_id = d.state[run_id].about
    d.submit("run.started", run_id, {"host": "bx_1", "workspace": "w-1", "stream": "/s/b.jsonl", "pid": 11})
    d.submit("run.ended", run_id, {"outcome": "ok"})
    d.submit("host.released", f"release-{run_id}", {"host": "bx_1", "workspace": "w-1"})
    while d.state[lane].run:
        d.submit("run.ended", d.state[lane].run, {"outcome": "ok"})
    return task_id, run_id


async def test_offline_acceptance_plat_dev_empty_and_plat_sandbox_untagged_spike_boxes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Offline acceptance: plat-dev empty, plat-sandbox has two i4i.8xlarge spike boxes without task tags."""
    cfg = {
        "complete": True,
        "scopes": [
            {"account": "plat-dev", "regions": ["us-east-1", "us-west-2"]},
            {"account": "plat-sandbox", "regions": ["us-east-1", "us-west-2"]},
        ],
        "task_tag_keys": ["ccu:task", "task_id"],
        "lane_tag_keys": ["ccu:lane"],
        "lane_rules": [
            {
                "lane": "lane-drive",
                "tag_key": "drive-v2-spike",
                "tag_values": ["cold-first-touch-options", "cold-mid-tier"],
            }
        ],
    }
    queried: list[tuple[str, str]] = []
    sandbox_boxes = (
        {
            "id": "i-spike-first-touch",
            "kind": "ec2_instance",
            "instance_type": "i4i.8xlarge",
            "state": "running",
            "tags": {"drive-v2-spike": "cold-first-touch-options"},
        },
        {
            "id": "i-spike-mid-tier",
            "kind": "ec2_instance",
            "instance_type": "i4i.8xlarge",
            "state": "running",
            "tags": {"drive-v2-spike": "cold-mid-tier"},
        },
    )

    def provider(account: str, region: str) -> ScopeInventory:
        queried.append((account, region))
        if (account, region) == ("plat-sandbox", "us-east-1"):
            return ScopeInventory(status="ok", items=sandbox_boxes, complete=True)
        return ScopeInventory(status="ok", items=(), complete=True)

    monkeypatch.setattr(cli, "HOME", tmp_path)
    d = Daemon(Log(tmp_path / "log.db"), _noop_executors(), now=lambda: 1000.0, inventory=provider, resources_cfg=cfg)
    try:
        _, builder_run = _setup_stopped_lane(d, "lane-drive")
        d.submit("lane.configured", "lane-ops", {"model": "opus"})

        # Without --owner: unresolved external boxes are NEVER marked verified_recorded and flag owner_required
        rep_no_owner = d.answer({"kind": "lane.stopped", "subject": "lane-drive", "data": {"why": "halt spike"}})
        assert queried == [
            ("plat-dev", "us-east-1"),
            ("plat-dev", "us-west-2"),
            ("plat-sandbox", "us-east-1"),
            ("plat-sandbox", "us-west-2"),
        ]
        assert rep_no_owner["confirmed_absence"]["harness_resources_released"] is True
        assert rep_no_owner["confirmed_absence"]["external_cloud_resources"] is False
        assert rep_no_owner["cleanup"]["status"] == "owner_required"
        assert rep_no_owner["cleanup"]["owner"] is None
        assert set(rep_no_owner["cleanup"]["unresolved"]) == {"i-spike-first-touch", "i-spike-mid-tier"}
        assert set(rep_no_owner["unknown_coverage"]["unassigned_unresolved"]) == {
            "i-spike-first-touch",
            "i-spike-mid-tier",
        }

        # With --owner operator over the real stop-lane CLI interface: named surviving owner assigned
        queried.clear()
        async with await d.listen(tmp_path / "ccu.sock"):
            res = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["stop-lane", "lane-drive", "halt spike", "--owner", "operator"],
                env={},
            )
        assert res.exit_code == 0, res.output
        out = json.loads(res.output)
        assert len(queried) == 4
        assert out["cleanup"]["status"] == "handed_off"
        assert out["cleanup"]["owner"] == "operator"
        assert out["confirmed_absence"]["external_cloud_resources"] is False

        scopes = {(s["account"], s["region"]): s for s in out["cloud_coverage"]["scopes"]}
        assert scopes[("plat-dev", "us-east-1")]["status"] == "confirmed_empty"
        assert scopes[("plat-dev", "us-west-2")]["status"] == "confirmed_empty"
        assert scopes[("plat-sandbox", "us-west-2")]["status"] == "confirmed_empty"
        assert scopes[("plat-sandbox", "us-east-1")]["status"] == "resources_found"
        assert scopes[("plat-sandbox", "us-east-1")]["counts"] == {
            "lane_matched": 2,
            "ambiguous": 0,
            "unknown": 0,
            "other_lane": 0,
        }
        assert out["cloud_coverage"]["status"] == "resources_found"
        assert out["cloud_coverage"]["unknown_scopes"] == []
        assert out["cloud_coverage"]["ownership"]["cleanup_owner"] == "operator"
        assert out["cloud_coverage"]["ownership"]["unassigned"] == []

        by_id = {r["id"]: r for r in out["resources"]}
        for bid, val in (
            ("i-spike-first-touch", "cold-first-touch-options"),
            ("i-spike-mid-tier", "cold-mid-tier"),
        ):
            row = by_id[bid]
            assert row["account"] == "plat-sandbox" and row["region"] == "us-east-1"
            assert row["instance_type"] == "i4i.8xlarge"
            assert row["verified_absent"] is False
            assert row["attribution"] == "lane_matched"
            assert row["matched_via"] == ["lane_rule"]
            assert row["has_task_tag"] is False
            assert f"lane_rule:drive-v2-spike={val}" in row["evidence"]
            assert row["ownership"] == {
                "lane": "lane-drive",
                "status": "attributed",
                "cleanup_owner": "operator",
                "needs_owner": False,
            }

        # Prelaunch ownership decision stays pending and launch-path gaps are reported separately
        gaps = out["launch_path_gaps"]
        assert gaps["prelaunch_ownership_decision"] == "pending"
        assert set(gaps["resources_without_task_tag"]) == {"i-spike-first-touch", "i-spike-mid-tier"}
        assert builder_run in gaps["untracked_execution_runs"]
        assert gaps["incomplete_launch_scope_config"] is False
    finally:
        await _close(d)


async def test_confirmed_empty_requires_complete_multi_scope_unfiltered_inventory_and_no_active_runs(
    tmp_path: Path,
) -> None:
    cfg = {
        "complete": True,
        "scopes": [
            {"account": "plat-dev", "regions": ["us-east-1"]},
            {"account": "plat-sandbox", "regions": ["us-east-1", "us-west-2"]},
        ],
    }

    def empty_provider(account: str, region: str) -> ScopeInventory:
        return ScopeInventory(status="ok", items=(), complete=True)

    d = Daemon(
        Log(tmp_path / "clean.db"), _noop_executors(), now=lambda: 100.0, inventory=empty_provider, resources_cfg=cfg
    )
    try:
        _setup_stopped_lane(d, "lane-a")
        rep = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "done", "owner": "operator"}})
        assert rep["confirmed_absence"]["external_cloud_resources"] is True
        assert rep["cloud_coverage"]["status"] == "confirmed_empty"
        assert rep["unknown_coverage"]["external_cloud_launches"] == "confirmed_empty"
        assert all(s["status"] == "confirmed_empty" for s in rep["cloud_coverage"]["scopes"])
        assert rep["launch_path_gaps"]["prelaunch_ownership_decision"] == "pending"

        # Active run still stopping prevents confirmed_empty even if point-in-time inventory is empty
        d.submit("lane.configured", "lane-live", {"model": "opus"})
        d.submit("lane.asked", "lane-live", {"text": "work"})
        ask_live = next(a.id for a in d.state.live(resources.model.Ask) if a.lane == "lane-live")
        d.submit("run.ended", d.state["lane-live"].run, {"outcome": "ok"})
        d.submit("task", ask_live, {"brief": "running worker", "role": "builder"})
        live_rid = next(r.id for r in d.state.live(resources.Run) if r.lane == "lane-live")
        d.submit("run.started", live_rid, {"host": "bx_2", "workspace": "w-2", "stream": "/s/2.jsonl", "pid": 22})
        rep_live = d.answer({"kind": "lane.stopped", "subject": "lane-live", "data": {"why": "halt"}})
        assert rep_live["confirmed_absence"]["active_lane_runs"] is False
        assert rep_live["confirmed_absence"]["external_cloud_resources"] is False
        assert rep_live["cloud_coverage"]["status"] == "incomplete"
        assert rep_live["launch_path_gaps"]["active_runs_still_stopping"] == [live_rid]
    finally:
        await _close(d)


async def test_distinguishes_incomplete_config_missing_region_access_denied_unqueried_and_tag_filtered(
    tmp_path: Path,
) -> None:
    d = Daemon(Log(tmp_path / "gaps.db"), _noop_executors(), now=lambda: 100.0)
    try:
        _setup_stopped_lane(d, "lane-a")
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "operator"}})
        state = d.state

        # 1. Single account / config not marked complete -> NEVER confirmed_empty
        r_inc = resources.report(
            state,
            "lane-a",
            provider=lambda a, r: ScopeInventory(status="ok", items=(), complete=True),
            cfg={"complete": False, "scopes": [{"account": "plat-dev", "regions": ["us-east-1"]}]},
        )
        assert r_inc["confirmed_absence"]["external_cloud_resources"] is False
        assert r_inc["cloud_coverage"]["launch_scope_config"] == "incomplete"
        assert "launch_scope_config_incomplete" in r_inc["cloud_coverage"]["config_gaps"]
        assert r_inc["launch_path_gaps"]["incomplete_launch_scope_config"] is True

        # 2. Missing region + missing account -> incomplete_config in unknown_scopes
        r_reg = resources.report(
            state,
            "lane-a",
            provider=lambda a, r: ScopeInventory(status="ok", items=(), complete=True),
            cfg={
                "complete": True,
                "scopes": [
                    {"account": "plat-dev", "regions": ["us-east-1"]},
                    {"account": "plat-sandbox", "regions": []},
                    {"account": "plat-bad-str", "regions": "us-east-1"},
                    {"account": "", "regions": ["us-east-1"]},
                ],
            },
        )
        assert r_reg["confirmed_absence"]["external_cloud_resources"] is False
        assert r_reg["cloud_coverage"]["launch_scope_config"] == "incomplete"
        unk_by_acct = {(u["account"], u["status"]): u["reason"] for u in r_reg["cloud_coverage"]["unknown_scopes"]}
        assert unk_by_acct[("plat-sandbox", "incomplete_config")] == "missing_region"
        assert unk_by_acct[("plat-bad-str", "incomplete_config")] == "missing_region"
        assert unk_by_acct[(None, "incomplete_config")] == "missing_account"

        # 3. No provider -> every configured scope explicitly unqueried
        two_scopes = {
            "complete": True,
            "scopes": [
                {"account": "plat-dev", "regions": ["us-east-1"]},
                {"account": "plat-sandbox", "regions": ["us-east-1"]},
            ],
        }
        r_none = resources.report(state, "lane-a", provider=None, cfg=two_scopes)
        assert r_none["confirmed_absence"]["external_cloud_resources"] is False
        assert r_none["cloud_coverage"]["status"] == "unknown"
        assert all(s["status"] == "unqueried" for s in r_none["cloud_coverage"]["scopes"])
        assert len(r_none["cloud_coverage"]["unknown_scopes"]) == 2

        # 4. Access denied / query error / malformed provider payload -> NEVER confirmed_empty
        def failing_provider(account: str, region: str) -> Any:
            if account == "plat-dev":
                return ScopeInventory(status="ok", items=(), complete=True)
            if account == "plat-sandbox":
                raise PermissionError("sts assume-role denied")
            if account == "plat-err":
                raise RuntimeError("throttle")
            return {"status": "ok", "items": ["not-a-dict"], "complete": True}

        r_err = resources.report(
            state,
            "lane-a",
            provider=failing_provider,
            cfg={
                "complete": True,
                "scopes": [
                    {"account": "plat-dev", "regions": ["us-east-1"]},
                    {"account": "plat-sandbox", "regions": ["us-east-1"]},
                    {"account": "plat-err", "regions": ["us-east-1"]},
                    {"account": "plat-bad", "regions": ["us-east-1"]},
                ],
            },
        )
        assert r_err["confirmed_absence"]["external_cloud_resources"] is False
        unk_map = {u["account"]: (u["status"], u["reason"]) for u in r_err["cloud_coverage"]["unknown_scopes"]}
        assert unk_map["plat-sandbox"] == ("access_denied", "sts assume-role denied")
        assert unk_map["plat-err"][0] == "query_error" and "throttle" in unk_map["plat-err"][1]
        assert unk_map["plat-bad"] == ("query_error", "invalid_item_payload")

        # 5. Task-tag-only / truncated / missing_types inventory returning 0 items -> NEVER confirmed_empty
        def partial_provider(account: str, region: str) -> ScopeInventory:
            if account == "plat-dev":
                return ScopeInventory(status="ok", items=(), complete=True, tag_filtered=True)
            return ScopeInventory(status="ok", items=(), complete=True, truncated=True, missing_types=("ebs_volume",))

        r_part = resources.report(state, "lane-a", provider=partial_provider, cfg=two_scopes)
        assert r_part["confirmed_absence"]["external_cloud_resources"] is False
        assert r_part["cloud_coverage"]["status"] == "incomplete"
        reasons = {u["account"]: u["reason"] for u in r_part["cloud_coverage"]["unknown_scopes"]}
        assert reasons["plat-dev"] == "tag_filtered_inventory"
        assert "truncated_inventory" in reasons["plat-sandbox"]
        assert "missing_resource_types:ebs_volume" in reasons["plat-sandbox"]
        assert all(s["status"] == "partial_inventory" for s in r_part["cloud_coverage"]["scopes"])

        # 6. Partial inventory that DOES find a box still reports the box AND keeps the scope in unknown_scopes
        partial_hit = resources.report(
            state,
            "lane-a",
            provider=lambda a, r: ScopeInventory(
                status="ok",
                items=({"id": "i-part-1", "kind": "ec2_instance", "tags": {"ccu:lane": "lane-a"}},)
                if a == "plat-sandbox"
                else (),
                complete=False,
                tag_filtered=a == "plat-sandbox",
            ),
            cfg=two_scopes | {"lane_tag_keys": ["ccu:lane"]},
        )
        assert "i-part-1" in partial_hit["unresolved"]
        assert partial_hit["cloud_coverage"]["status"] == "incomplete"
        assert any(
            u["account"] == "plat-sandbox" and u["status"] == "partial_inventory"
            for u in partial_hit["cloud_coverage"]["unknown_scopes"]
        )
        assert partial_hit["unknown_coverage"]["external_cloud_launches"] == "unknown"
    finally:
        await _close(d)


async def test_unknown_cloud_scopes_require_named_owner_on_stop_report(tmp_path: Path) -> None:
    cfg = {
        "complete": True,
        "scopes": [
            {"account": "plat-dev", "regions": ["us-east-1"]},
            {"account": "plat-sandbox", "regions": ["us-east-1"]},
        ],
    }

    def denied_sandbox(account: str, region: str) -> ScopeInventory:
        if account == "plat-sandbox":
            raise PermissionError("access denied")
        return ScopeInventory(status="ok", items=(), complete=True)

    d = Daemon(
        Log(tmp_path / "ownreq.db"), _noop_executors(), now=lambda: 100.0, inventory=denied_sandbox, resources_cfg=cfg
    )
    try:
        _setup_stopped_lane(d, "lane-a")
        rep_no_owner = d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt"}})
        assert rep_no_owner["cleanup"]["status"] == "owner_required"
        assert rep_no_owner["confirmed_absence"]["external_cloud_resources"] is False
        rep_with_owner = d.answer(
            {"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "operator"}}
        )
        assert rep_with_owner["cleanup"]["status"] == "handed_off"
        assert rep_with_owner["cleanup"]["owner"] == "operator"
    finally:
        await _close(d)


async def test_ownership_attribution_distinguishes_unknown_ambiguous_other_lane_and_task_tags(
    tmp_path: Path,
) -> None:
    d = Daemon(Log(tmp_path / "own.db"), _noop_executors(), now=lambda: 100.0)
    try:
        task_a, run_a = _setup_stopped_lane(d, "lane-a")
        d.submit("lane.configured", "lane-b", {"model": "opus"})
        d.submit("lane.asked", "lane-b", {"text": "other lane"})
        ask_b = next(a.id for a in d.state.live(resources.model.Ask) if a.lane == "lane-b")
        d.submit("run.ended", d.state["lane-b"].run, {"outcome": "ok"})
        d.submit("task", ask_b, {"brief": "other build", "role": "builder"})
        task_b = next(t.id for t in d.state.of(resources.Task) if t.lane == "lane-b")
        d.answer({"kind": "lane.stopped", "subject": "lane-a", "data": {"why": "halt", "owner": "operator"}})

        cfg = {
            "complete": True,
            "scopes": [{"account": "plat-sandbox", "regions": ["us-east-1"]}],
            "task_tag_keys": ["ccu:task", "ccu:run"],
            "lane_tag_keys": ["ccu:lane"],
            "lane_rules": [
                {"lane": "lane-a", "tag_key": "drive-spike", "tag_values": ["x", "y"], "accounts": ["plat-sandbox"]},
                {"lane": "lane-b", "name_prefix": "shared-", "regions": ["us-east-1"], "kinds": ["ec2_instance"]},
                {"lane": "lane-a"},  # invalid: no predicates -> must NEVER wildcard-match!
            ],
        }
        items = (
            {"id": "i-task-a", "kind": "ec2_instance", "tags": {"ccu:task": task_a}},
            {"id": "i-run-a", "kind": "ec2_instance", "tags": {"ccu:run": run_a}},
            {"id": "i-other-b", "kind": "ec2_instance", "tags": {"ccu:task": task_b}},
            {"id": "i-untagged", "kind": "ec2_instance", "tags": {}},
            {"id": "i-unmatched-val", "kind": "ec2_instance", "tags": {"drive-spike": "other-val"}},
            {"id": "i-unrec-task", "kind": "ec2_instance", "tags": {"ccu:task": "task-999999"}},
            {"id": "i-conflict", "kind": "ec2_instance", "name": "shared-1", "tags": {"drive-spike": "x"}},
            {
                "id": "i-unrec-plus-rule",
                "kind": "ec2_instance",
                "tags": {"ccu:task": "task-888888", "drive-spike": "y"},
            },
        )
        rep = resources.report(
            d.state,
            "lane-a",
            provider=lambda a, r: ScopeInventory(status="ok", items=items, complete=True),
            cfg=cfg,
        )
        by_id = {r["id"]: r for r in rep["resources"]}
        assert by_id["i-task-a"]["attribution"] == "lane_matched" and by_id["i-task-a"]["has_task_tag"] is True
        assert by_id["i-run-a"]["attribution"] == "lane_matched" and by_id["i-run-a"]["has_task_tag"] is True
        assert by_id["i-other-b"]["attribution"] == "other_lane"
        assert by_id["i-other-b"]["ownership"]["cleanup_owner"] == "lane-b"
        assert "i-other-b" not in rep["unresolved"]
        assert by_id["i-untagged"]["attribution"] == "unknown"
        assert by_id["i-unmatched-val"]["attribution"] == "unknown"
        assert by_id["i-unrec-task"]["attribution"] == "unknown"
        assert by_id["i-conflict"]["attribution"] == "ambiguous"
        assert by_id["i-conflict"]["candidate_lanes"] == ["lane-a", "lane-b"]
        assert by_id["i-unrec-plus-rule"]["attribution"] == "ambiguous"
        assert "invalid_lane_rule" in rep["cloud_coverage"]["config_gaps"]

        own = rep["cloud_coverage"]["ownership"]
        assert set(own["lane_matched"]) == {"i-task-a", "i-run-a"}
        assert own["other_lane"] == ["i-other-b"]
        assert set(own["unknown_ownership"]) == {"i-untagged", "i-unmatched-val", "i-unrec-task"}
        assert set(own["ambiguous"]) == {"i-conflict", "i-unrec-plus-rule"}
        assert rep["confirmed_absence"]["external_cloud_resources"] is False
        assert rep["unknown_coverage"]["external_cloud_launches"] == "unknown"

        # Invalid owner (self lane or stopped lane) is rejected even when passed explicitly
        rep_bad_owner = resources.report(
            d.state,
            "lane-a",
            owner="lane-a",
            provider=lambda a, r: ScopeInventory(status="ok", items=(items[3],), complete=True),
            cfg={"complete": True, "scopes": [{"account": "plat-sandbox", "regions": ["us-east-1"]}]},
        )
        assert rep_bad_owner["cloud_coverage"]["ownership"]["cleanup_owner"] is None
        assert rep_bad_owner["cloud_coverage"]["ownership"]["unassigned"] == ["i-untagged"]

        # Scope containing ONLY other-lane resources is marked other_lane_only (not confirmed_empty for account)
        rep_other = resources.report(
            d.state,
            "lane-a",
            provider=lambda a, r: ScopeInventory(status="ok", items=(items[2],), complete=True),
            cfg={
                "complete": True,
                "scopes": [{"account": "plat-sandbox", "regions": ["us-east-1"]}],
                "task_tag_keys": ["ccu:task"],
            },
        )
        assert rep_other["cloud_coverage"]["scopes"][0]["status"] == "other_lane_only"
        assert rep_other["confirmed_absence"]["external_cloud_resources"] is True
        assert rep_other["unresolved"] == []
    finally:
        await _close(d)


async def test_target_repo_config_layers_resources_scopes_without_core_hardcoding(
    tmp_path: Path, config_layers: tuple[Path, Path]
) -> None:
    state_cfg, _ = config_layers
    clone = published(
        tmp_path,
        "app",
        {
            "config.toml": (
                "[resources]\n"
                "complete = true\n"
                'task_tag_keys = ["ccu:task"]\n'
                'scopes = [{ account = "plat-dev", regions = ["us-east-1"] }, '
                '{ account = "plat-sandbox", regions = ["us-east-1"] }]\n'
                'lane_rules = [{ lane = "lane-drive", tag_key_prefix = "spike-" }]\n'
            )
        },
    )
    state_cfg.write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.problems() == []

    def provider(account: str, region: str) -> dict[str, Any]:
        if account == "plat-sandbox":
            return {
                "status": "ok",
                "complete": True,
                "items": [{"id": "i-cfg-1", "kind": "ec2_instance", "tags": {"spike-run": "cold-mid-tier"}}],
            }
        return {"status": "ok", "complete": True, "items": []}

    d = Daemon(Log(tmp_path / "layered.db"), _noop_executors(), now=lambda: 100.0, inventory=provider)
    try:
        _setup_stopped_lane(d, "lane-drive")
        rep = d.answer({"kind": "lane.stopped", "subject": "lane-drive", "data": {"why": "halt", "owner": "operator"}})
        assert rep["cloud_coverage"]["launch_scope_config"] == "complete"
        assert rep["cloud_coverage"]["ownership"]["lane_matched"] == ["i-cfg-1"]
        assert rep["confirmed_absence"]["external_cloud_resources"] is False
    finally:
        await _close(d)
