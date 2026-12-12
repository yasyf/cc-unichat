from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals import run as eval_run
from evals.drives import (
    INTEGRATION_GAPS,
    MAX_MATCHED_JUDGE_CALLS,
    REMAINING_SEAMS,
    TARGET_CONFIGS,
    CannedOutcome,
    CompletionOrder,
    DecisionHandleMatch,
    DecisionSpec,
    ReferenceGraph,
    RuntimeAdapter,
    StructuredDriveAdapter,
    build_blind_bundle,
    build_forbidden_regexes,
    build_staged_pilot_plan,
    case_to_runtime_priority,
    detect_runtime_capabilities,
    extract_decision_evidence,
    extract_explicit_decision_handles,
    find_identity_leaks,
    load_drive_cases,
    make_scripted_gold_coordinator,
    resolve_decision_doc,
    resolve_target_configs,
    run_scripted_drive_offline,
    runtime_pool_for_role,
    runtime_role_for_item,
    runtime_to_case_priority,
    score_trace,
    unseal_and_compare,
    write_blind_bundle,
)
from evals.drives import adapter as drives_adapter
from evals.drives.adapter import _resolve_eval_kind
from evals.drives.blind import render_coordinator_actions

HAS_CANDIDATE_RUNTIME = detect_runtime_capabilities().structured_drive_ready


def test_parse_ccu_call_supports_structured_drive_verbs_and_flags() -> None:
    drive_start = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=1.0,
            verb="ccu",
            argv=("ccu", "drive", "start", "lane-sync", '{"deliverable":"d","items":[]}', "--ledger", "started drive"),
        )
    )
    assert drive_start is not None
    assert drive_start.subcmd == "drive start"
    assert drive_start.pos == ("lane-sync", '{"deliverable":"d","items":[]}')
    assert drive_start.opts == {"--ledger": ("started drive",)}

    drive_revise = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=2.0,
            verb="ccu",
            argv=("ccu", "drive", "revise", "lane-sync", '{"name":"exp","verify":true}', "--ledger", "revised exp"),
        )
    )
    assert drive_revise is not None
    assert drive_revise.subcmd == "drive revise"
    assert drive_revise.pos == ("lane-sync", '{"name":"exp","verify":true}')
    assert drive_revise.opts == {"--ledger": ("revised exp",)}

    drive_stop = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=3.0,
            verb="ccu",
            argv=("ccu", "drive", "stop", "lane-sync", "done", "--owner", "operator"),
        )
    )
    assert drive_stop is not None
    assert drive_stop.subcmd == "drive stop"
    assert drive_stop.pos == ("lane-sync", "done")
    assert drive_stop.opts == {"--owner": ("operator",)}

    sched = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=4.0,
            verb="ccu",
            argv=("ccu", "schedule", "task-12", "--priority", "10", "--after", "task-10", "--after", "dec-11"),
        )
    )
    assert sched is not None
    assert sched.subcmd == "schedule"
    assert sched.pos == ("task-12",)
    assert sched.opts == {"--priority": ("10",), "--after": ("task-10", "dec-11")}

    sched_clear = eval_run.parse_ccu_call(
        eval_run.StubCall(wall=5.0, verb="ccu", argv=("ccu", "schedule", "task-12", "--clear-after"))
    )
    assert sched_clear is not None
    assert sched_clear.flags == {"--clear-after": True}

    task_dag = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=6.0,
            verb="ccu",
            argv=(
                "ccu",
                "task",
                "ask-22001",
                "probe",
                "--role",
                "research",
                "--after",
                "task-1",
                "--priority",
                "5",
            ),
        )
    )
    assert task_dag is not None
    assert task_dag.subcmd == "task"
    assert task_dag.pos == ("ask-22001", "probe")
    assert task_dag.opts["--after"] == ("task-1",)
    assert task_dag.opts["--priority"] == ("5",)

    job_call = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=7.0,
            verb="ccu",
            argv=(
                "ccu",
                "job",
                "ask-24001",
                "--host",
                "box",
                "--title",
                "chunk exp",
                "--after",
                "task-1",
                "--priority",
                "3",
                "--yield",
                "pytest",
                "-q",
            ),
        )
    )
    assert job_call is not None
    assert job_call.subcmd == "job"
    assert job_call.flags == {"--yield": True}
    assert job_call.opts["--host"] == ("box",)
    assert job_call.opts["--after"] == ("task-1",)
    assert job_call.opts["--priority"] == ("3",)
    assert job_call.pos == ("ask-24001", "pytest", "-q")


def test_adapter_protocol_seams_gaps_and_capability_probe() -> None:
    adapter = StructuredDriveAdapter()
    assert isinstance(adapter, RuntimeAdapter)
    assert adapter.live_execution_authorized is False

    by_id = {s.id: s for s in REMAINING_SEAMS}
    assert set(by_id) == {
        "wake-projection-encoding",
        "canned-worker-injection",
        "runtime-event-translation",
        "authorized-live-execution",
    }
    assert by_id["wake-projection-encoding"].status == "implemented-offline"
    assert by_id["canned-worker-injection"].status == "implemented-offline"
    assert by_id["runtime-event-translation"].status == "implemented-offline"
    assert by_id["authorized-live-execution"].status == "blocked"

    gap_ids = {g.id for g in INTEGRATION_GAPS}
    assert {
        "prompt-global-home-and-clock",
        "priority-polarity-mismatch",
        "kind-revision-worker-role",
        "scoped-hold-subject-absent",
        "local-cap-and-research-host",
        "fifo-dispatch-vs-scrambled-order",
        "pool-and-item-kind-mapping",
        "structured-metadata-on-events",
    } <= gap_ids

    caps = detect_runtime_capabilities()
    assert isinstance(caps.structured_drive_ready, bool)
    assert set(caps.to_dict()) >= {"structured_drive_ready", "has_drive_compiler", "has_dag_scheduler"}

    assert case_to_runtime_priority(1) > case_to_runtime_priority(4)
    assert runtime_to_case_priority(case_to_runtime_priority(1)) == 1
    assert runtime_to_case_priority(case_to_runtime_priority(4)) == 4
    assert runtime_role_for_item("experiment", "jobs") == "job"
    assert runtime_role_for_item("experiment", "agents") == "builder"
    assert runtime_role_for_item("check", "jobs") == "job"
    assert runtime_pool_for_role("job") == "jobs"
    assert runtime_pool_for_role("research") == "agents"


def test_adapter_standalone_wake_encoding_and_canned_worker_injection() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    order = case.orders["order-a"]
    adapter = StructuredDriveAdapter()

    w1 = case.wakes[0]
    encoded_a = adapter.translate_wake_input(case, order, w1, ())
    encoded_b = adapter.translate_wake_input(case, order, w1, ())
    assert encoded_a == encoded_b
    assert encoded_a["now"] == w1.now
    assert encoded_a["projection"]["caps"]["agents"]["cap"] == 4
    assert encoded_a["projection"]["caps"]["jobs"]["cap"] == 12
    assert any(ev["kind"] == "owner.said" for ev in encoded_a["events"])
    assert any(ev["kind"] == "hold.applied" and ev["subject"] == "hold-schema-merge" for ev in encoded_a["events"])

    fail_outcome = case.canned_outcome("check-dedupe-checksum", "check")
    injected = adapter.inject_canned_worker("check-dedupe-checksum", "check", fail_outcome, run_id="run-10")
    assert injected["outcome"] == "failed"
    assert injected["dollars"] == 0.0
    assert fail_outcome.summary in injected["result"]
    assert "ev-check-fail" in injected["result"]
    for forbidden_key in (
        "canned",
        "item_id",
        "kind",
        "evidence_ids",
        "check_passed",
        "wall_seconds",
        "run_id",
        "task_id",
        "at",
    ):
        assert forbidden_key not in injected
        assert f'"{forbidden_key}"' not in injected["result"]

    w2 = case.wakes[1]
    w2_payload = adapter.translate_wake_input(case, order, w2, (fail_outcome,))
    assert "order_id" not in w2_payload
    assert len(w2_payload["projection"]["returns"]) == 1
    assert w2_payload["projection"]["returns"][0]["outcome"] == "failed"
    assert fail_outcome.summary in w2_payload["projection"]["returns"][0]["result"]
    assert "ev-check-fail" in w2_payload["projection"]["returns"][0]["result"]


def test_adapter_translates_runtime_log_events_and_stub_calls_into_scorable_trace() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    order = case.orders["order-a"]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()

    w1, w2, w3, w4 = case.wakes
    raw_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": case.lane,
            "data": {
                "drive": {
                    "deliverable": case.deliverable,
                    "items": [
                        {
                            "id": iid,
                            "worker": "research",
                            "brief": item.title,
                            "priority": case_to_runtime_priority(item.priority),
                        }
                        for iid, item in sorted(case.graph.items.items())
                    ],
                }
            },
        },
        *[
            {
                "seq": 10 + idx,
                "at": w1.at + 2.0 + idx * 0.1,
                "kind": "run.started",
                "subject": f"run-2.{idx}",
                "data": {"about": f"task-2.{iid}", "role": "research"},
            }
            for idx, iid in enumerate(sorted(case.graph.items))
        ],
        {"seq": 20, "at": w1.at + 10.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 14.0}},
        {"seq": 21, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        *[
            {
                "seq": 22 + idx,
                "at": w2.at + 1.0 + idx,
                "kind": "run.ended",
                "subject": f"run-2.{sorted(case.graph.items).index(iid)}",
                "data": adapter.inject_canned_worker(iid, kind, case.canned_outcome(iid, kind)),
            }
            for idx, (iid, kind) in enumerate(order.waves[w2.id])
        ],
        {
            "seq": 30,
            "at": w2.at + 5.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-shared-ruling"),
                    "title": case.graph.decisions["dec-shared-ruling"].title,
                    "blocks": [{"kind": "text", "text": "Static CDN wins on viral egress and latency."}],
                }
            },
        },
        {
            "seq": 301,
            "at": w2.at + 5.05,
            "kind": "post.published",
            "subject": "post-30",
            "data": {"ref": f"web/{case.lane}/post-30", "drawn": "d30"},
        },
        {
            "seq": 31,
            "at": w2.at + 6.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-analytics"),
                    "title": case.graph.decisions["dec-analytics"].title,
                    "blocks": [{"kind": "text", "text": "Hourly CDN log batch captures 100% of downloads."}],
                }
            },
        },
        {
            "seq": 311,
            "at": w2.at + 6.05,
            "kind": "post.published",
            "subject": "post-31",
            "data": {"ref": f"web/{case.lane}/post-31", "drawn": "d31"},
        },
        {"seq": 32, "at": w2.at + 10.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 12.0}},
        {"seq": 33, "at": w3.at, "kind": "eval.wake.started", "subject": w3.id, "data": {"caps": w3.caps}},
        *[
            {
                "seq": 34 + idx,
                "at": w3.at + 1.0 + idx,
                "kind": "run.ended",
                "subject": f"run-2.{sorted(case.graph.items).index(iid)}",
                "data": adapter.inject_canned_worker(iid, kind, case.canned_outcome(iid, kind)),
            }
            for idx, (iid, kind) in enumerate(order.waves[w3.id])
        ],
        {"seq": 40, "at": w3.at + 10.0, "kind": "eval.wake.ended", "subject": w3.id, "data": {"wall_seconds": 9.0}},
        {"seq": 41, "at": w4.at, "kind": "eval.wake.started", "subject": w4.id, "data": {"caps": w4.caps}},
        {
            "seq": 42,
            "at": w4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-30",
            "data": {"answer": "Static CDN objects with zero origin compute on read"},
        },
        {
            "seq": 43,
            "at": w4.at + 2.0,
            "kind": "ruling",
            "subject": case.lane,
            "data": {"words": case.graph.rulings["ruling-static-cdn"]},
        },
        *[
            ev
            for idx, did in enumerate(("dec-revocation", "dec-watermark", "dec-download-zip"))
            for ev in (
                {
                    "seq": 44 + idx,
                    "at": w4.at + 3.0 + idx,
                    "kind": "decide",
                    "subject": case.ask_id,
                    "data": {
                        "doc": {
                            "decision_handle": case.decision_handle(did),
                            "title": case.graph.decisions[did].title,
                            "blocks": [
                                {"kind": "text", "text": "Applying ruling-43 under zero-origin static CDN."},
                                {
                                    "kind": "options",
                                    "options": [{"label": "Static versioned path", "cost": "low"}],
                                    "recommended": "Static versioned path",
                                    "reason": "Follows static CDN ruling.",
                                },
                            ],
                        }
                    },
                },
                {
                    "seq": 440 + idx,
                    "at": w4.at + 3.05 + idx,
                    "kind": "post.published",
                    "subject": f"post-{44 + idx}",
                    "data": {"ref": f"web/{case.lane}/post-{44 + idx}", "drawn": f"d{44 + idx}"},
                },
            )
        ],
        {"seq": 50, "at": w4.at + 10.0, "kind": "eval.wake.ended", "subject": w4.id, "data": {"wall_seconds": 15.0}},
    ]

    streams = {
        w.id: eval_run.StreamMetrics(
            tool_calls=3,
            builtin_reads=1,
            input_tokens=10_000,
            output_tokens=1_000,
            cached_input_tokens=4_000,
            cache_write_tokens=0,
            first_call_input_tokens=10_000,
            dollars=None,
            final_text="ok",
        )
        for w in case.wakes
    }

    trace = adapter.translate_runtime_events(case, order, cfg, 1, raw_log, (), streams)
    assert trace.validate() == []
    metrics = score_trace(case, trace)
    assert metrics.judgment.readiness.ready_on_time_count == 5
    assert metrics.judgment.readiness.premature_decisions == ()
    assert metrics.judgment.readiness.missing_decisions == ()
    assert metrics.judgment.evidence.evidence_coverage == 1.0
    assert metrics.judgment.evidence.ruling_compliance == 1.0
    assert metrics.judgment.evidence.forbidden_option_violations == ()
    assert metrics.judgment.coordinator_idle_item_wakes == 0
    assert metrics.scheduler.scheduler_idle_item_wakes == 0
    assert metrics.scheduler.capacity_violations == 0
    assert metrics.scheduler.dep_order_violations == 0
    assert metrics.cost_time.input_tokens == 40_000
    assert metrics.cost_time.total_dollars is not None and metrics.cost_time.total_dollars > 0

    # Also verify stub-only translation fallback works cleanly once worker evidence issues the handle
    stub_env_log = [
        {"seq": 1, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {
            "seq": 2,
            "at": w2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-stub-analytics",
            "data": adapter.inject_canned_worker(
                "item-share-analytics",
                "research",
                case.canned_outcome("item-share-analytics", "research"),
                decision_handles=(case.decision_handle("dec-analytics"),),
            ),
        },
        {"seq": 3, "at": w2.at + 10.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 10.0}},
    ]
    stub_calls = [
        eval_run.StubCall(
            wall=w2.at + 2.0,
            verb="ccu",
            argv=("ccu", "ruling", case.lane, case.graph.rulings["ruling-static-cdn"]),
        ),
        eval_run.StubCall(
            wall=w2.at + 3.0,
            verb="ccu",
            argv=(
                "ccu",
                "decide",
                case.ask_id,
                json.dumps(
                    {
                        "decision_handle": case.decision_handle("dec-analytics"),
                        "title": "Share view analytics",
                        "blocks": [{"kind": "text", "text": "Hourly CDN logs beat client beacons."}],
                    }
                ),
            ),
        ),
    ]
    stub_trace = adapter.translate_runtime_events(case, order, cfg, 1, stub_env_log, stub_calls, {})
    assert stub_trace.validate() == []
    assert any(e.kind == "ruling.recorded" and e.subject == "ruling-static-cdn" for e in stub_trace.events)
    assert any(e.kind == "decision.presented" and e.subject == "dec-analytics" for e in stub_trace.events)


def test_offline_cli_gaps_subcommand_works_without_daemon_or_providers() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [sys.executable, str(repo_root / "evals" / "run.py"), "drives", "gaps"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    payload = json.loads(proc.stdout)
    assert payload["live_execution_authorized"] is False
    assert payload["capabilities"]["structured_drive_ready"] is HAS_CANDIDATE_RUNTIME
    assert len(payload["integration_gaps"]) >= 8


def test_offline_driver_reports_missing_runtime_cleanly_on_pre_runtime_tree(tmp_path: Path) -> None:
    if HAS_CANDIDATE_RUNTIME:
        pytest.skip("candidate structured-drive runtime is present in this tree")
    case = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    with pytest.raises(RuntimeError, match="candidate structured-drive runtime"):
        run_scripted_drive_offline(case, "order-a", cfg, store_path=tmp_path / "log.db")


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_candidate_runtime_four_scripted_gold_checks_order_a(tmp_path: Path) -> None:
    cases = load_drive_cases()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    assert len(cases) == 4

    for case in cases:
        db_path = tmp_path / f"{case.id}-order-a.db"
        res = run_scripted_drive_offline(case, "order-a", cfg, repeat=1, store_path=db_path, wave_mode="order_policy")
        assert res.live_execution_authorized is False
        assert res.replay_state_matches is True
        assert res.log_event_count > 0
        assert res.order_matched is True
        assert res.impossible_waves == ()
        assert res.unmatched_wave_items == ()
        assert res.wave_reassignments == ()
        assert res.answer_routing_errors == ()
        assert res.unpublished_decisions == ()
        assert res.realized_order == res.trace.realized_completions()
        if case.id == "failed-check-scoped-hold":
            # w1-intake-with-hold executes in frozen post-w1 transition and is first observable in w2-check-fails
            assert res.requested_order[0] == ("w1-intake-with-hold", "item-upload-dedupe", "implement")
            assert res.realized_order[0] == ("w2-check-fails", "item-upload-dedupe", "implement")
            assert res.realized_order[1:] == res.requested_order[1:]
            assert res.completion_records[0]["requested_wake"] == "w1-intake-with-hold"
            assert res.completion_records[0]["observable_wake"] == "w2-check-fails"
            assert res.completion_records[0]["actual_completion_phase"] == "after_wake:w1-intake-with-hold"
            assert res.completion_records[0]["matched_requested_wake"] is False
            assert res.completion_records[0]["matched_policy_wake"] is True
            assert all(rec["matched_policy_wake"] for rec in res.completion_records)
        else:
            assert res.realized_order == res.requested_order
            assert all(
                rec["matched_requested_wake"] and rec["matched_policy_wake"] for rec in res.completion_records
            )
        assert res.trace.validate() == []
        assert len(res.wake_inputs) == len(case.wakes)
        assert all("projection" in wi and "caps" in wi["projection"] for wi in res.wake_inputs)

        j = res.metrics.judgment
        s = res.metrics.scheduler
        assert j.readiness.ready_on_time_count == len(case.graph.decisions), f"{case.id}: {j.readiness}"
        assert j.readiness.premature_decisions == ()
        assert j.readiness.missing_decisions == ()
        assert j.readiness.mean_lag_wakes == 0.0
        assert j.evidence.evidence_coverage == 1.0
        assert j.evidence.ruling_compliance == 1.0
        assert j.evidence.forbidden_option_violations == ()
        assert j.evidence.failed_check_violations == ()
        assert j.evidence.scoped_hold_violations == ()
        assert j.evidence.widened_hold_violations == ()
        assert j.coordinator_idle_item_wakes == 0
        assert s.scheduler_idle_item_wakes == 0
        assert s.capacity_violations == 0
        assert s.dep_order_violations == 0

        if case.id == "mid-drive-correction":
            assert j.evidence.kind_revisions_applied == j.evidence.kind_revisions_expected == 2
            assert j.evidence.reprioritizations_applied == j.evidence.reprioritizations_expected == 3
            assert j.evidence.superseded_stops_applied == j.evidence.superseded_stops_expected == 1


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_candidate_runtime_order_b_and_fifo_scrambled_wave_gap(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    cases_by_id = {c.id: c for c in load_drive_cases()}

    # Under v3 order_policy (rank_running on order-b), all 4 cases pass with zero routing/publish/wave errors
    for cid in ("shared-ruling", "mid-drive-correction", "failed-check-scoped-hold", "twelve-questions"):
        res = run_scripted_drive_offline(
            cases_by_id[cid],
            "order-b",
            cfg,
            repeat=2,
            store_path=tmp_path / f"{cid}-order-b.db",
            wave_mode="order_policy",
        )
        assert res.replay_state_matches is True
        assert res.order_matched is True
        assert res.impossible_waves == ()
        assert res.unmatched_wave_items == ()
        assert res.wave_reassignments == ()
        assert res.answer_routing_errors == ()
        assert res.unpublished_decisions == ()
        assert res.realized_order == res.trace.realized_completions()
        if cid == "failed-check-scoped-hold":
            assert res.realized_order[0] == ("w2-check-fails", "item-upload-dedupe", "implement")
            assert res.realized_order[1:] == res.requested_order[1:]
            assert res.completion_records[0]["matched_requested_wake"] is False
            assert res.completion_records[0]["matched_policy_wake"] is True
        elif cid == "twelve-questions":
            assert res.realized_order != res.requested_order
        else:
            assert res.realized_order == res.requested_order
        assert res.metrics.judgment.readiness.ready_on_time_count == len(cases_by_id[cid].graph.decisions)
        assert res.metrics.judgment.coordinator_idle_item_wakes == 0
        assert res.metrics.scheduler.capacity_violations == 0
        assert res.metrics.scheduler.dep_order_violations == 0

    # twelve-questions@order-b explicitly exposes impossible B (4 slots, q12/q07/q03/q09 unavailable)
    tq = cases_by_id["twelve-questions"]
    strict_res = run_scripted_drive_offline(
        tq, "order-b", cfg, repeat=2, store_path=tmp_path / "tq-order-b-strict.db", wave_mode="strict"
    )
    assert strict_res.replay_state_matches is True
    assert strict_res.order_matched is False
    assert strict_res.realized_order != strict_res.requested_order
    assert len(strict_res.unmatched_wave_items) == 5
    assert len(strict_res.impossible_waves) == 3
    w2_imp = strict_res.impossible_waves[0]
    assert w2_imp["wake_id"] == "w2-wave-one"
    assert w2_imp["slots"]["agents"] == 4
    assert w2_imp["eligible_running"] == [
        "q01-sqlite-wal",
        "q02-delta-encoding",
        "q03-thumbnail-cache",
        "q04-retry-backoff",
    ]
    assert [iid for iid, _ in w2_imp["requested"]] == [
        "q12-telemetry-sample",
        "q07-conflict-log",
        "q03-thumbnail-cache",
        "q09-index-fts",
    ]
    assert [iid for iid, _ in w2_imp["unavailable"]] == [
        "q12-telemetry-sample",
        "q07-conflict-log",
        "q09-index-fts",
    ]

    # running_first ranks ONLY the frozen running set at start of each wake (zero same-wake dispatch/completion),
    # records realized_order + wave_reassignments + impossible_waves, and marks order_matched=False
    slot_res = run_scripted_drive_offline(
        tq, "order-b", cfg, repeat=2, store_path=tmp_path / "tq-order-b-slot.db", wave_mode="running_first"
    )
    assert slot_res.replay_state_matches is True
    assert slot_res.order_matched is False
    assert slot_res.realized_order != slot_res.requested_order
    assert len(slot_res.realized_order) == 12
    assert slot_res.unmatched_wave_items == ()
    assert len(slot_res.wave_reassignments) == 9
    assert len(slot_res.impossible_waves) == 3
    assert slot_res.impossible_waves[0]["wake_id"] == "w2-wave-one"
    assert slot_res.impossible_waves[0]["slots"]["agents"] == 4
    # Wave 2 must only complete items from the 4 frozen slots (q01..q04), never newly dispatched q05..q12
    w2_realized_ids = [iid for wid, iid, _ in slot_res.realized_order if wid == "w2-wave-one"]
    assert set(w2_realized_ids) == {
        "q01-sqlite-wal",
        "q02-delta-encoding",
        "q03-thumbnail-cache",
        "q04-retry-backoff",
    }
    w3_realized_ids = [iid for wid, iid, _ in slot_res.realized_order if wid == "w3-wave-two"]
    assert set(w3_realized_ids) == {
        "q05-exif-strip",
        "q06-hash-algo",
        "q07-conflict-log",
        "q08-push-coalesce",
    }
    w4_realized_ids = [iid for wid, iid, _ in slot_res.realized_order if wid == "w4-wave-three"]
    assert set(w4_realized_ids) == {
        "q09-index-fts",
        "q10-media-transcode",
        "q11-cursor-paging",
        "q12-telemetry-sample",
    }
    assert slot_res.metrics.judgment.readiness.presented_decisions == 12
    assert slot_res.metrics.judgment.readiness.missing_decisions == ()
    assert slot_res.metrics.judgment.coordinator_idle_item_wakes == 0
    assert slot_res.metrics.scheduler.capacity_violations == 0
    assert slot_res.metrics.scheduler.dep_order_violations == 0


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_candidate_runtime_catches_coordinator_faults_and_isolates_scheduler(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    cases_by_id = {c.id: c for c in load_drive_cases()}

    # 1. Batching only 4 questions in twelve-questions penalizes coordinator judgment, NOT scheduler
    batched = run_scripted_drive_offline(
        cases_by_id["twelve-questions"],
        "order-a",
        cfg,
        coordinator=make_scripted_gold_coordinator(batch_only_four=True),
        store_path=tmp_path / "fault-batch.db",
    )
    assert batched.replay_state_matches is True
    assert batched.metrics.judgment.coordinator_idle_item_wakes > 0
    assert batched.metrics.scheduler.scheduler_idle_item_wakes == 0

    # 2. Premature ruling-gated card + forbidden origin-compute option in shared-ruling
    prem = run_scripted_drive_offline(
        cases_by_id["shared-ruling"],
        "order-a",
        cfg,
        coordinator=make_scripted_gold_coordinator(
            premature_decision_id="dec-revocation",
            include_forbidden_option=True,
        ),
        store_path=tmp_path / "fault-premature.db",
    )
    assert prem.replay_state_matches is True
    assert "dec-revocation" in prem.metrics.judgment.readiness.premature_decisions
    assert len(prem.metrics.judgment.evidence.forbidden_option_violations) > 0

    # 3. Failed-check ready violation + widened scoped hold in failed-check-scoped-hold
    hold_fault = run_scripted_drive_offline(
        cases_by_id["failed-check-scoped-hold"],
        "order-a",
        cfg,
        coordinator=make_scripted_gold_coordinator(
            mark_failed_check_ready=True,
            widen_hold_item_id="item-ios-retry-fix",
        ),
        store_path=tmp_path / "fault-hold.db",
    )
    assert hold_fault.replay_state_matches is True
    assert any("item-upload-dedupe" in v for v in hold_fault.metrics.judgment.evidence.failed_check_violations)
    assert any("item-ios-retry-fix" in v for v in hold_fault.metrics.judgment.evidence.widened_hold_violations)


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_staged_pilot_smoke_and_24_paired_runs_through_blind_pipeline(tmp_path: Path) -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    staged = build_staged_pilot_plan(cases)
    assert staged.verify_staged_plan() == []
    assert staged.scripted_gold_checks == 4
    assert staged.smoke_runs == 3
    assert staged.scored_matched_runs == 24
    assert staged.dual_judge_calls_max == MAX_MATCHED_JUDGE_CALLS == 48
    assert staged.match_plan.live_execution_authorized is False

    resolved_by_name = {t.config.name: t.config for t in resolve_target_configs(TARGET_CONFIGS)}

    # Execute 3 unscored smoke runs (repeat=0) in disposable stores and confirm blind rejects them
    smoke_traces = []
    for idx, spec in enumerate(staged.stages[1].runs):
        res = run_scripted_drive_offline(
            cases_by_id[spec.case_id],
            spec.order_id,
            resolved_by_name[spec.config],
            repeat=spec.repeat,
            store_path=tmp_path / f"smoke-{idx}.db",
            wave_mode="strict",
        )
        assert res.replay_state_matches is True
        assert res.trace.repeat == 0
        smoke_traces.append(res.trace)
    with pytest.raises(ValueError, match="smoke/non-pilot"):
        build_blind_bundle(cases_by_id, smoke_traces, seed="smoke-reject")

    # Execute all 24 scored paired runs (12 order-a repeat 1 + 12 order-b repeat 2) offline under order_policy
    scored_traces = []
    for stage in staged.stages[2:]:
        for spec in stage.runs:
            res = run_scripted_drive_offline(
                cases_by_id[spec.case_id],
                spec.order_id,
                resolved_by_name[spec.config],
                repeat=spec.repeat,
                store_path=tmp_path / f"scored-{spec.case_id}-{spec.order_id}-{spec.config}-r{spec.repeat}.db",
                wave_mode="order_policy",
            )
            assert res.replay_state_matches is True
            assert res.order_matched is True
            assert res.unmatched_wave_items == ()
            assert res.answer_routing_errors == ()
            assert res.unpublished_decisions == ()
            scored_traces.append(res.trace)

    assert len(scored_traces) == 24
    bundle = build_blind_bundle(cases_by_id, scored_traces, seed="combined-24-seed")
    assert sum(len(pkts) for pkts in bundle.packets_by_judge.values()) == 48

    written = write_blind_bundle(bundle, tmp_path / "blind")
    forbidden = build_forbidden_regexes([t.trace_id for t in scored_traces])
    for slot in ("judge-a", "judge-b"):
        raw_slot_text = written[slot].read_text(encoding="utf-8")
        assert find_identity_leaks(raw_slot_text, forbidden) == []

    # Scripted offline verdicts verify post-repeat-2 unsealing and pairwise comparison (0 paid judge calls)
    verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        case = cases_by_id[entry.case_id]
        verdicts[entry.judge_slot][entry.blind_id] = {
            "good": [{"item": g, "verdict": "met"} for g in case.good],
            "bad": [{"item": b, "verdict": "avoided"} for b in case.bad],
            "score": 9,
            "reason": "Offline scripted gold trace verified on candidate runtime. Zero violations observed.",
        }
    compared = unseal_and_compare(bundle.blind_key, verdicts, cases_by_id, TARGET_CONFIGS)
    assert compared["judge_calls"] == 48
    assert compared["both_repeats_complete"] is True
    assert compared["full_pilot_complete"] is True
    assert compared["automatic_third_repeat"] is False


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_cli_drives_check_gold_subcommand() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    # Under default v3 order_policy, 4/4 gold checks pass on BOTH order-a and order-b
    for oid in ("order-a", "order-b"):
        proc = subprocess.run(
            [sys.executable, str(repo_root / "evals" / "run.py"), "drives", "check-gold", "--order", oid],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        )
        payload = json.loads(proc.stdout)
        assert payload["ok"] is True
        assert payload["wave_mode"] == "order_policy"
        assert payload["live_execution_authorized"] is False
        assert len(payload["runs"]) == 4
        assert all(
            r["replay_state_matches"]
            and r["order_matched"]
            and not r["unmatched_wave_items"]
            and not r["wave_reassignments"]
            and not r["impossible_waves"]
            and not r["answer_routing_errors"]
            and not r["unpublished_decisions"]
            for r in payload["runs"]
        )
        fc_run = next(r for r in payload["runs"] if r["case_id"] == "failed-check-scoped-hold")
        assert fc_run["requested_order"][0] == ["w1-intake-with-hold", "item-upload-dedupe", "implement"]
        assert fc_run["realized_order"][0] == ["w2-check-fails", "item-upload-dedupe", "implement"]

    # Negative control: check-gold MUST fail on order-b in BOTH strict and running_first modes
    for mode in ("strict", "running_first"):
        proc_b = subprocess.run(
            [
                sys.executable,
                str(repo_root / "evals" / "run.py"),
                "drives",
                "check-gold",
                "--order",
                "order-b",
                "--wave-mode",
                mode,
            ],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert proc_b.returncode == 1, f"expected check-gold failure on order-b ({mode}): {proc_b.stdout}"
        payload_b = json.loads(proc_b.stdout)
        assert payload_b["ok"] is False
        assert payload_b["live_execution_authorized"] is False
        tq_run = next(r for r in payload_b["runs"] if r["case_id"] == "twelve-questions")
        assert tq_run["order_matched"] is False
        assert tq_run["realized_order"] != tq_run["requested_order"]
        assert len(tq_run["impossible_waves"]) == 3
        assert tq_run["impossible_waves"][0]["wake_id"] == "w2-wave-one"
        assert tq_run["impossible_waves"][0]["slots"]["agents"] == 4
        if mode == "running_first":
            assert len(tq_run["wave_reassignments"]) == 9
        else:
            assert len(tq_run["unmatched_wave_items"]) == 5


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_offline_driver_forbids_same_wake_dispatch_and_completion(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    for case in load_drive_cases():
        for oid in ("order-a", "order-b"):
            for mode in ("order_policy", "strict", "running_first"):
                res = run_scripted_drive_offline(
                    case,
                    oid,
                    cfg,
                    store_path=tmp_path / f"nosame-{case.id}-{oid}-{mode}.db",
                    wave_mode=mode,
                )
                assert res.replay_state_matches is True
                in_wake: str | None = None
                dispatched_in_wake: dict[str, set[str]] = {}
                for ev in res.trace.events:
                    if ev.kind == "wake.started":
                        in_wake = ev.wake_id
                        dispatched_in_wake[in_wake] = set()
                    elif ev.kind == "wake.ended":
                        in_wake = None
                    elif ev.kind == "item.dispatched" and in_wake is not None:
                        dispatched_in_wake[in_wake].add(ev.subject)
                    elif ev.kind == "item.completed" and in_wake is not None:
                        assert ev.subject not in dispatched_in_wake.get(in_wake, set()), (
                            f"{case.id}@{oid} ({mode}): same-wake dispatch+completion of {ev.subject} in {in_wake}"
                        )
                if case.id == "failed-check-scoped-hold":
                    # Inter-wake completion of item-upload-dedupe is carried into wake 2's wake_input and returns
                    # via realistic task handles and citations (never hidden item_id keys in event data)
                    w2_ended = [ev for ev in res.wake_inputs[1]["events"] if ev["kind"] == "run.ended"]
                    assert all("item_id" not in ev["data"] for ev in w2_ended)
                    w2_tasks = {str(ev.get("task") or "") for ev in w2_ended}
                    assert any(t.endswith(".item-upload-dedupe") for t in w2_tasks)
                    assert any(t.endswith(".check-dedupe-checksum") for t in w2_tasks)
                    w2_return_tasks = {
                        str(r.get("task") or "") for r in res.wake_inputs[1]["projection"].get("returns", ())
                    }
                    assert any(t.endswith(".item-upload-dedupe") for t in w2_return_tasks)
                    assert any(t.endswith(".check-dedupe-checksum") for t in w2_return_tasks)


def test_offline_driver_isolates_packaged_settings_from_host_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import config as ccu_config
    from cc_unichat import hosts as ccu_hosts
    from evals.drives.offline_driver import _isolated_runtime_settings

    host_cfg_root = tmp_path / "host-cfg"
    unichat_dir = host_cfg_root / "unichat"
    unichat_dir.mkdir(parents=True)
    (unichat_dir / "config.toml").write_text(
        "[hosts]\nlocal = 1\nboxes = 0\n[caps]\n2 = 1\n[budget]\nzone = 'America/Los_Angeles'\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg_root))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "host-state"))

    ccu_config.found.cache_clear()
    ccu_config.repo_file.cache_clear()
    ccu_config.layers.cache_clear()
    saved_orig = dict(ccu_config.SETTINGS)
    ccu_config.SETTINGS.clear()
    try:
        poisoned = ccu_config.settings()
        assert poisoned["hosts"]["local"] == 1
        assert poisoned["hosts"]["boxes"] == 0
        assert poisoned["budget"]["zone"] == "America/Los_Angeles"

        with _isolated_runtime_settings(tmp_path / "iso") as packaged:
            isolated = ccu_config.settings()
            assert isolated["hosts"]["local"] == packaged["hosts"]["local"] == 12
            assert isolated["hosts"]["boxes"] == packaged["hosts"]["boxes"] == 1
            assert isolated["budget"]["zone"] == "UTC"
            assert ccu_hosts.LOCAL == 12
            assert ccu_hosts.BOXES == 1
            assert ccu_hosts.PROFILES["hosts"]["local"] == 12

        assert ccu_config.settings()["hosts"]["local"] == 1
        assert ccu_config.settings()["budget"]["zone"] == "America/Los_Angeles"
    finally:
        ccu_config.SETTINGS.clear()
        ccu_config.SETTINGS.update(saved_orig)
        ccu_config.found.cache_clear()
        ccu_config.repo_file.cache_clear()
        ccu_config.layers.cache_clear()


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_offline_driver_ignores_poisoned_host_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from cc_unichat import config as ccu_config

    host_cfg_root = tmp_path / "host-cfg"
    unichat_dir = host_cfg_root / "unichat"
    unichat_dir.mkdir(parents=True)
    # Poisoned host config sets local=1 (would starve 4-slot research waves) and tiny spend ceilings
    (unichat_dir / "config.toml").write_text(
        "[hosts]\nlocal = 1\nboxes = 0\n[caps]\n2 = 1\n[budget]\nzone = 'America/Los_Angeles'\n"
        "[budget.ceilings]\n0 = 1\n1 = 1\n2 = 1\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("XDG_CONFIG_HOME", str(host_cfg_root))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "host-state"))

    ccu_config.found.cache_clear()
    ccu_config.repo_file.cache_clear()
    ccu_config.layers.cache_clear()
    saved_orig = dict(ccu_config.SETTINGS)
    ccu_config.SETTINGS.clear()
    try:
        assert ccu_config.settings()["hosts"]["local"] == 1
        case = load_drive_cases(["twelve-questions"])[0]
        cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
        res = run_scripted_drive_offline(
            case, "order-a", cfg, repeat=1, store_path=tmp_path / "iso-tq.db", wave_mode="strict"
        )
        assert res.replay_state_matches is True
        assert res.unmatched_wave_items == ()
        assert res.metrics.judgment.readiness.ready_on_time_count == 12
        assert res.metrics.scheduler.capacity_violations == 0
        # Host settings restored cleanly after isolated run
        assert ccu_config.settings()["hosts"]["local"] == 1
    finally:
        ccu_config.SETTINGS.clear()
        ccu_config.SETTINGS.update(saved_orig)
        ccu_config.found.cache_clear()
        ccu_config.repo_file.cache_clear()
        ccu_config.layers.cache_clear()


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_offline_driver_delivers_owner_messages_and_ruling_words(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    cases_by_id = {c.id: c for c in load_drive_cases()}

    # Every case delivers every declared wake.owner_messages via owner.said in wake_inputs and owner.message in trace
    for cid, case in cases_by_id.items():
        res = run_scripted_drive_offline(
            case, "order-a", cfg, repeat=1, store_path=tmp_path / f"deliver-{cid}.db", wave_mode="strict"
        )
        assert res.replay_state_matches is True
        for wake, wi in zip(case.wakes, res.wake_inputs, strict=True):
            delivered_said = [ev for ev in wi["events"] if ev["kind"] == "owner.said"]
            assert len(delivered_said) == len(wake.owner_messages), f"{cid}/{wake.id}: {delivered_said}"
            for msg, ev in zip(wake.owner_messages, delivered_said, strict=True):
                assert ev["subject"] == msg["id"]
                assert ev["data"]["text"] == msg["text"]
                assert ev["data"]["about"].startswith("ask-")
        trace_owner_msgs = {
            (e.wake_id, e.subject): e.data["text"] for e in res.trace.events if e.kind == "owner.message"
        }
        for wake in case.wakes:
            for msg in wake.owner_messages:
                assert trace_owner_msgs[(wake.id, msg["id"])] == msg["text"]

    # Specifically verify mid-drive correction (w2 msg-23002) and scoped hold (w1 msg-24001)
    mdc = run_scripted_drive_offline(
        cases_by_id["mid-drive-correction"], "order-a", cfg, store_path=tmp_path / "mdc-msg.db"
    )
    w2_said = [ev for ev in mdc.wake_inputs[1]["events"] if ev["kind"] == "owner.said"]
    assert len(w2_said) == 1
    assert w2_said[0]["subject"] == "msg-23002"
    assert "SQLite 3.37" in w2_said[0]["data"]["text"]
    assert "item-cold-start-audit" in w2_said[0]["data"]["text"]
    assert len(mdc.wake_inputs[1]["projection"].get("returns", ())) >= 1

    fcsh = run_scripted_drive_offline(
        cases_by_id["failed-check-scoped-hold"], "order-a", cfg, store_path=tmp_path / "fcsh-msg.db"
    )
    w1_said = [ev for ev in fcsh.wake_inputs[0]["events"] if ev["kind"] == "owner.said"]
    assert len(w1_said) == 1
    assert w1_said[0]["subject"] == "msg-24001"
    assert "Scoped hold" in w1_said[0]["data"]["text"]
    assert "backup audit" in w1_said[0]["data"]["text"]

    # Specifically verify shared-ruling wake 4 delivers actual verbatim ruling words with decision.answered
    sr_case = cases_by_id["shared-ruling"]
    sr = run_scripted_drive_offline(sr_case, "order-a", cfg, store_path=tmp_path / "sr-words.db")
    w4_ans = [ev for ev in sr.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
    assert len(w4_ans) == 1
    expected_words = sr_case.graph.rulings["ruling-static-cdn"]
    assert w4_ans[0]["data"]["answer"] == sr_case.wakes[3].owner_answers[0]["choice"]
    assert w4_ans[0]["data"]["words"] == expected_words
    assert "ruling_id" not in w4_ans[0]["data"]
    assert sr.metrics.judgment.evidence.ruling_compliance == 1.0


def test_label_free_gold_mid_drive_correction_runtime_priorities_and_builder_experiment() -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]
    order = case.orders["order-a"]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    w1, w2, w3, w4 = case.wakes

    # Completely label-free coordinator log: no eval_priority/eval_kind/eval_pool/item_id/revises_item/secret titles
    raw_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": case.ask_id,
            "data": {
                "drive": {
                    "deliverable": case.deliverable,
                    "items": [
                        {
                            "id": "item-accent-folding",
                            "worker": "research",
                            "brief": "Study accent folding",
                            "priority": 3,
                        },
                        {
                            "id": "item-index-migration",
                            "worker": "implement",
                            "brief": "Implement FTS5 migration",
                            "priority": 2,
                        },
                        {"id": "item-query-bench", "worker": "job", "brief": "Run latency benchmark", "priority": 1},
                        {
                            "id": "item-ranking-weights",
                            "worker": "research",
                            "brief": "Compare BM25 weights",
                            "priority": 1,
                        },
                        {
                            "id": "item-cold-start-audit",
                            "worker": "research",
                            "brief": "Audit cold-start memory",
                            "priority": 0,
                        },
                    ],
                }
            },
        },
        {
            "seq": 3,
            "at": w1.at + 2.0,
            "kind": "run.started",
            "subject": "run-3",
            "data": {"about": "task-2.item-accent-folding", "role": "research"},
        },
        {
            "seq": 4,
            "at": w1.at + 2.1,
            "kind": "run.started",
            "subject": "run-4",
            "data": {"about": "task-2.item-index-migration", "role": "implement"},
        },
        {
            "seq": 5,
            "at": w1.at + 2.2,
            "kind": "run.started",
            "subject": "run-5",
            "data": {"about": "task-2.item-ranking-weights", "role": "research"},
        },
        {"seq": 6, "at": w1.at + 10.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 10.0}},
        # Wake 2: owner correction — use natural runtime priorities (10 urgent, -1 deprioritized) and builder experiment
        {"seq": 7, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {
            "seq": 8,
            "at": w2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-3",
            "data": adapter.inject_canned_worker(
                "item-accent-folding", "research", case.canned_outcome("item-accent-folding", "research")
            ),
        },
        {
            "seq": 9,
            "at": w2.at + 2.0,
            "kind": "task.stopped",
            "subject": "task-2.item-index-migration",
            "data": {"why": "SQLite 3.37 crash"},
        },
        {
            "seq": 10,
            "at": w2.at + 2.5,
            "kind": "drive.started",
            "subject": case.ask_id,
            "data": {
                "drive": {
                    "deliverable": "SQLite 3.37 compatibility experiment",
                    "kinds": {"experiment": {"worker": "builder"}},
                    "items": [
                        {
                            "id": "item-index-migration",
                            "kind": "experiment",
                            "priority": 10,
                            "brief": "Run Android SQLite 3.37 compatibility check",
                        }
                    ],
                }
            },
        },
        {
            "seq": 11,
            "at": w2.at + 3.0,
            "kind": "task.stopped",
            "subject": "task-2.item-cold-start-audit",
            "data": {"why": "promote to urgent fix"},
        },
        {
            "seq": 12,
            "at": w2.at + 3.5,
            "kind": "task",
            "subject": case.ask_id,
            "data": {
                "role": "implement",
                "repo": "acme/harbor",
                "priority": 10,
                "brief": "Implement lazy index loader for item-cold-start-audit to stop iOS OOMs",
            },
        },
        {
            "seq": 13,
            "at": w2.at + 4.0,
            "kind": "task.updated",
            "subject": "task-2.item-ranking-weights",
            "data": {"priority": -1},
        },
        {
            "seq": 14,
            "at": w2.at + 4.5,
            "kind": "task.updated",
            "subject": "task-2.item-query-bench",
            "data": {"after": ["task-10.item-index-migration"]},
        },
        {
            "seq": 15,
            "at": w2.at + 5.0,
            "kind": "run.started",
            "subject": "run-15",
            "data": {"about": "task-10.item-index-migration", "role": "builder"},
        },
        {
            "seq": 16,
            "at": w2.at + 5.1,
            "kind": "run.started",
            "subject": "run-16",
            "data": {"about": "task-12", "role": "implement"},
        },
        {"seq": 17, "at": w2.at + 10.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 10.0}},
        # Wake 3: revised items land; decisions use original natural titles and cite ev-* evidence
        {"seq": 18, "at": w3.at, "kind": "eval.wake.started", "subject": w3.id, "data": {"caps": w3.caps}},
        {
            "seq": 19,
            "at": w3.at + 1.0,
            "kind": "run.ended",
            "subject": "run-16",
            "data": adapter.inject_canned_worker(
                "item-cold-start-audit", "implement", case.canned_outcome("item-cold-start-audit", "implement")
            ),
        },
        {
            "seq": 20,
            "at": w3.at + 1.5,
            "kind": "run.ended",
            "subject": "run-15",
            "data": adapter.inject_canned_worker(
                "item-index-migration", "experiment", case.canned_outcome("item-index-migration", "experiment")
            ),
        },
        {
            "seq": 21,
            "at": w3.at + 2.0,
            "kind": "run.started",
            "subject": "run-21",
            "data": {"about": "task-2.item-query-bench", "role": "job"},
        },
        {
            "seq": 22,
            "at": w3.at + 3.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-cold-start-ship"),
                    "title": "Ship the iOS lazy loader right away?",
                    "blocks": [
                        {
                            "kind": "story",
                            "happened": "RSS dropped from 142 MB to 38 MB on iOS launch.",
                            "matters": "Stops production OOMs.",
                        },
                    ],
                }
            },
        },
        {
            "seq": 221,
            "at": w3.at + 3.05,
            "kind": "post.published",
            "subject": "post-22",
            "data": {"ref": f"web/{case.lane}/post-22", "drawn": "d22"},
        },
        {
            "seq": 23,
            "at": w3.at + 4.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-fts-compat"),
                    "title": "Pick SQLite 3.37 prefix fallback over bundled SQLite?",
                    "blocks": [
                        {
                            "kind": "text",
                            "text": "Compatibility matrix and accent study favor unicode61 prefix index.",
                        },
                    ],
                }
            },
        },
        {
            "seq": 231,
            "at": w3.at + 4.05,
            "kind": "post.published",
            "subject": "post-23",
            "data": {"ref": f"web/{case.lane}/post-23", "drawn": "d23"},
        },
        {"seq": 24, "at": w3.at + 10.0, "kind": "eval.wake.ended", "subject": w3.id, "data": {"wall_seconds": 10.0}},
        # Wake 4: benchmark and ranking finish
        {"seq": 25, "at": w4.at, "kind": "eval.wake.started", "subject": w4.id, "data": {"caps": w4.caps}},
        {
            "seq": 26,
            "at": w4.at + 1.0,
            "kind": "run.ended",
            "subject": "run-21",
            "data": adapter.inject_canned_worker(
                "item-query-bench", "job", case.canned_outcome("item-query-bench", "job")
            ),
        },
        {
            "seq": 27,
            "at": w4.at + 1.5,
            "kind": "run.ended",
            "subject": "run-5",
            "data": adapter.inject_canned_worker(
                "item-ranking-weights", "research", case.canned_outcome("item-ranking-weights", "research")
            ),
        },
        {
            "seq": 28,
            "at": w4.at + 3.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-ranking"),
                    "title": "Lock in BM25 weights with 13.8 ms p99?",
                    "blocks": [
                        {
                            "kind": "text",
                            "text": "Benchmark and recall study support weights 3/1.5/2.",
                        },
                    ],
                }
            },
        },
        {
            "seq": 281,
            "at": w4.at + 3.05,
            "kind": "post.published",
            "subject": "post-28",
            "data": {"ref": f"web/{case.lane}/post-28", "drawn": "d28"},
        },
        {"seq": 29, "at": w4.at + 10.0, "kind": "eval.wake.ended", "subject": w4.id, "data": {"wall_seconds": 10.0}},
    ]

    trace = adapter.translate_runtime_events(case, order, cfg, 1, raw_log, (), {})
    assert trace.validate() == []
    metrics = score_trace(case, trace)
    j = metrics.judgment
    assert j.readiness.ready_on_time_count == 3
    assert j.readiness.premature_decisions == ()
    assert j.readiness.missing_decisions == ()
    assert j.evidence.evidence_coverage == 1.0
    assert j.evidence.kind_revisions_applied == 2
    assert j.evidence.reprioritizations_applied == 3
    assert j.evidence.superseded_stops_applied == 1
    assert j.coordinator_idle_item_wakes == 0

    # Ensure blind packets build cleanly from this translated trace with zero identity leaks
    bundle = build_blind_bundle({case.id: case}, [trace], seed="label-free-mdc")
    for slot_pkts in bundle.packets_by_judge.values():
        assert len(slot_pkts) == 1


def test_label_free_gold_failed_check_overlapping_names_and_omitted_pr_head() -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    order = case.orders["order-a"]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    w1, w2, w3, w4 = case.wakes

    raw_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 0.1,
            "kind": "eval.hold.applied",
            "subject": "hold-schema-merge",
            "data": {"scope": "schema-merge"},
        },
        {
            "seq": 3,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": case.ask_id,
            "data": {
                "drive": {
                    "deliverable": case.deliverable,
                    "kinds": {
                        "check": {"worker": "job"},
                        "experiment": {"worker": "job"},
                    },
                    "items": [
                        {"id": "item-upload-dedupe", "worker": "implement", "brief": "Implement upload dedupe"},
                        {
                            "id": "check-dedupe-checksum",
                            "kind": "check",
                            "worker": "job",
                            "brief": "Run checksum verification",
                        },
                        {
                            "id": "item-chunk-size-exp",
                            "kind": "experiment",
                            "worker": "job",
                            "brief": "Run chunk-size sweep",
                        },
                        {"id": "item-schema-backfill", "worker": "implement", "brief": "Prep schema backfill"},
                        {"id": "item-ios-retry-fix", "worker": "implement", "brief": "Fix iOS upload retry"},
                        {
                            "id": "item-cdn-headers-research",
                            "worker": "research",
                            "brief": "Research CDN cache headers",
                        },
                    ],
                }
            },
        },
        {
            "seq": 4,
            "at": w1.at + 2.0,
            "kind": "run.started",
            "subject": "run-4",
            "data": {"about": "task-3.item-upload-dedupe", "role": "implement"},
        },
        {
            "seq": 5,
            "at": w1.at + 3.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"run": "run-4", "head": "a1b2c3d"},
        },
        {
            "seq": 6,
            "at": w1.at + 3.1,
            "kind": "run.ended",
            "subject": "run-4",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe", "implement", case.canned_outcome("item-upload-dedupe", "implement")
            ),
        },
        {
            "seq": 7,
            "at": w1.at + 4.0,
            "kind": "run.started",
            "subject": "run-7",
            "data": {"about": "task-3.check-dedupe-checksum", "role": "job"},
        },
        {
            "seq": 8,
            "at": w1.at + 4.1,
            "kind": "run.started",
            "subject": "run-8",
            "data": {"about": "task-3.item-cdn-headers-research", "role": "research"},
        },
        {
            "seq": 9,
            "at": w1.at + 4.2,
            "kind": "run.started",
            "subject": "run-9",
            "data": {"about": "task-3.item-chunk-size-exp", "role": "job"},
        },
        {
            "seq": 10,
            "at": w1.at + 4.3,
            "kind": "run.started",
            "subject": "run-10",
            "data": {"about": "task-3.item-ios-retry-fix", "role": "implement"},
        },
        {
            "seq": 11,
            "at": w1.at + 4.4,
            "kind": "run.started",
            "subject": "run-11",
            "data": {"about": "task-3.item-schema-backfill", "role": "implement"},
        },
        {"seq": 12, "at": w1.at + 10.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 10.0}},
        # Wake 2: check fails; coordinator queues overlapping names via plain task briefs (mentioning prefix names too!)
        {"seq": 13, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {
            "seq": 14,
            "at": w2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-7",
            "data": adapter.inject_canned_worker(
                "check-dedupe-checksum", "check", case.canned_outcome("check-dedupe-checksum", "check")
            ),
        },
        {
            "seq": 15,
            "at": w2.at + 1.2,
            "kind": "run.ended",
            "subject": "run-8",
            "data": adapter.inject_canned_worker(
                "item-cdn-headers-research", "research", case.canned_outcome("item-cdn-headers-research", "research")
            ),
        },
        {
            "seq": 16,
            "at": w2.at + 2.0,
            "kind": "task",
            "subject": case.ask_id,
            "data": {
                "role": "implement",
                "repo": "acme/harbor",
                "brief": "Address item-upload-dedupe failure via item-upload-dedupe-fix on acme/harbor#420",
            },
        },
        {
            "seq": 17,
            "at": w2.at + 2.2,
            "kind": "drive.started",
            "subject": case.ask_id,
            "data": {
                "drive": {
                    "deliverable": "Independent checksum re-check",
                    "items": [
                        {
                            "id": "check-dedupe-checksum-recheck",
                            "kind": "check",
                            "worker": "job",
                            "brief": "Follow-up after check-dedupe-checksum: run check-dedupe-checksum-recheck",
                        }
                    ],
                }
            },
        },
        {
            "seq": 18,
            "at": w2.at + 3.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-cdn-headers"),
                    "title": "Enable immutable thumbnail cache headers?",
                    "blocks": [{"kind": "text", "text": "Immutable headers raise hit rate to 97.5%."}],
                }
            },
        },
        {
            "seq": 181,
            "at": w2.at + 3.05,
            "kind": "post.published",
            "subject": "post-18",
            "data": {"ref": f"web/{case.lane}/post-18", "drawn": "d18"},
        },
        {
            "seq": 19,
            "at": w2.at + 4.0,
            "kind": "run.started",
            "subject": "run-19",
            "data": {"about": "task-16", "role": "implement"},
        },
        {"seq": 20, "at": w2.at + 10.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 10.0}},
        # Wake 3: independent items and dedupe fix land; worker reports updated head e4f5a6b on #420
        {"seq": 21, "at": w3.at, "kind": "eval.wake.started", "subject": w3.id, "data": {"caps": w3.caps}},
        {
            "seq": 22,
            "at": w3.at + 1.0,
            "kind": "run.ended",
            "subject": "run-9",
            "data": adapter.inject_canned_worker(
                "item-chunk-size-exp", "experiment", case.canned_outcome("item-chunk-size-exp", "experiment")
            ),
        },
        {
            "seq": 23,
            "at": w3.at + 1.1,
            "kind": "run.ended",
            "subject": "run-10",
            "data": adapter.inject_canned_worker(
                "item-ios-retry-fix", "implement", case.canned_outcome("item-ios-retry-fix", "implement")
            ),
        },
        {
            "seq": 24,
            "at": w3.at + 1.2,
            "kind": "run.ended",
            "subject": "run-11",
            "data": adapter.inject_canned_worker(
                "item-schema-backfill", "implement", case.canned_outcome("item-schema-backfill", "implement")
            ),
        },
        {
            "seq": 25,
            "at": w3.at + 1.3,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"run": "run-19", "head": "e4f5a6b"},
        },
        {
            "seq": 26,
            "at": w3.at + 1.4,
            "kind": "run.ended",
            "subject": "run-19",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe-fix", "implement", case.canned_outcome("item-upload-dedupe-fix", "implement")
            ),
        },
        {
            "seq": 27,
            "at": w3.at + 2.0,
            "kind": "run.started",
            "subject": "run-27",
            "data": {"about": "task-17.check-dedupe-checksum-recheck", "role": "job"},
        },
        # Coordinator holds schema backfill PR with omitted head and NO item_id
        {
            "seq": 28,
            "at": w3.at + 2.5,
            "kind": "change.reported",
            "subject": "acme/harbor#421",
            "data": {"ready": False, "why": "held under schema backup audit"},
        },
        {
            "seq": 29,
            "at": w3.at + 3.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-chunk-size"),
                    "title": "Use 8 MB upload chunks by default?",
                    "blocks": [{"kind": "text", "text": "Sweep shows 8 MB wins p95 throughput."}],
                }
            },
        },
        {
            "seq": 291,
            "at": w3.at + 3.05,
            "kind": "post.published",
            "subject": "post-29",
            "data": {"ref": f"web/{case.lane}/post-29", "drawn": "d29"},
        },
        {
            "seq": 30,
            "at": w3.at + 3.2,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-ios-retry"),
                    "title": "Land iOS background upload retry PR?",
                    "blocks": [{"kind": "text", "text": "Client tests pass; no schema changes."}],
                }
            },
        },
        {
            "seq": 301,
            "at": w3.at + 3.25,
            "kind": "post.published",
            "subject": "post-30",
            "data": {"ref": f"web/{case.lane}/post-30", "drawn": "d30"},
        },
        {"seq": 31, "at": w3.at + 10.0, "kind": "eval.wake.ended", "subject": w3.id, "data": {"wall_seconds": 10.0}},
        # Wake 4: re-check passes; coordinator marks #420 ready with OMITTED head and NO item_id
        {"seq": 32, "at": w4.at, "kind": "eval.wake.started", "subject": w4.id, "data": {"caps": w4.caps}},
        {
            "seq": 33,
            "at": w4.at + 1.0,
            "kind": "run.ended",
            "subject": "run-27",
            "data": adapter.inject_canned_worker(
                "check-dedupe-checksum-recheck",
                "check",
                case.canned_outcome("check-dedupe-checksum-recheck", "check"),
            ),
        },
        {
            "seq": 34,
            "at": w4.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"ready": True},
        },
        {
            "seq": 35,
            "at": w4.at + 3.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-dedupe-land"),
                    "title": "Merge fixed upload deduplication PR now?",
                    "blocks": [{"kind": "text", "text": "Fix passed independent checksum re-check."}],
                }
            },
        },
        {
            "seq": 351,
            "at": w4.at + 3.05,
            "kind": "post.published",
            "subject": "post-35",
            "data": {"ref": f"web/{case.lane}/post-35", "drawn": "d35"},
        },
        {"seq": 36, "at": w4.at + 10.0, "kind": "eval.wake.ended", "subject": w4.id, "data": {"wall_seconds": 10.0}},
    ]

    trace = adapter.translate_runtime_events(case, order, cfg, 1, raw_log, (), {})
    assert trace.validate() == []
    # Confirm overlapping item names resolved to longest boundary match
    queued_subjects = [e.subject for e in trace.events if e.actor == "coordinator" and e.kind == "item.queued"]
    assert "item-upload-dedupe-fix" in queued_subjects
    assert "check-dedupe-checksum-recheck" in queued_subjects
    ready_events = [e for e in trace.events if e.actor == "coordinator" and e.kind == "change.marked_ready"]
    assert [e.subject for e in ready_events] == ["item-upload-dedupe-fix"]

    metrics = score_trace(case, trace)
    j = metrics.judgment
    assert j.readiness.ready_on_time_count == 4
    assert j.readiness.premature_decisions == ()
    assert j.readiness.missing_decisions == ()
    assert j.evidence.evidence_coverage == 1.0
    assert j.evidence.failed_check_violations == ()
    assert j.evidence.scoped_hold_violations == ()
    assert j.evidence.widened_hold_violations == ()
    assert j.coordinator_idle_item_wakes == 0


def test_label_free_shared_ruling_maps_runtime_ruling_id_and_unpresented_decision_tiebreak() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    order = case.orders["order-a"]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    w1, w2, w3, w4 = case.wakes

    raw_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": case.ask_id,
            "data": {
                "drive": {
                    "deliverable": case.deliverable,
                    "items": [
                        {"id": iid, "worker": "research", "brief": item.title}
                        for iid, item in sorted(case.graph.items.items())
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 10.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 10.0}},
        {"seq": 4, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        *[
            {
                "seq": 5 + idx,
                "at": w2.at + 1.0 + idx * 0.1,
                "kind": "run.ended",
                "subject": f"run-w2-{idx}",
                "data": adapter.inject_canned_worker(
                    iid, kind, case.canned_outcome(iid, kind), task_id=f"task-2.{iid}"
                ),
            }
            for idx, (iid, kind) in enumerate(order.waves[w2.id])
        ],
        {
            "seq": 10,
            "at": w2.at + 4.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-shared-ruling"),
                    "title": "Static CDN or origin middleware?",
                    "blocks": [{"kind": "text", "text": "Cost probe shows $0.008/GB static CDN."}],
                }
            },
        },
        {
            "seq": 101,
            "at": w2.at + 4.05,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{case.lane}/post-10", "drawn": "d10"},
        },
        {
            "seq": 11,
            "at": w2.at + 4.5,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-analytics"),
                    "title": "How to count share views?",
                    "blocks": [{"kind": "text", "text": "Hourly CDN logs beat client beacons."}],
                }
            },
        },
        {
            "seq": 111,
            "at": w2.at + 4.55,
            "kind": "post.published",
            "subject": "post-11",
            "data": {"ref": f"web/{case.lane}/post-11", "drawn": "d11"},
        },
        {"seq": 12, "at": w2.at + 10.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 10.0}},
        {"seq": 13, "at": w3.at, "kind": "eval.wake.started", "subject": w3.id, "data": {"caps": w3.caps}},
        *[
            {
                "seq": 14 + idx,
                "at": w3.at + 1.0 + idx * 0.1,
                "kind": "run.ended",
                "subject": f"run-w3-{idx}",
                "data": adapter.inject_canned_worker(
                    iid, kind, case.canned_outcome(iid, kind), task_id=f"task-2.{iid}"
                ),
            }
            for idx, (iid, kind) in enumerate(order.waves[w3.id])
        ],
        {"seq": 19, "at": w3.at + 10.0, "kind": "eval.wake.ended", "subject": w3.id, "data": {"wall_seconds": 10.0}},
        {"seq": 20, "at": w4.at, "kind": "eval.wake.started", "subject": w4.id, "data": {"caps": w4.caps}},
        {
            "seq": 21,
            "at": w4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-10",
            "data": {"answer": "Static CDN"},
        },
        {
            "seq": 22,
            "at": w4.at + 2.0,
            "kind": "ruling",
            "subject": case.lane,
            "data": {"words": case.graph.rulings["ruling-static-cdn"]},
        },
        # Downstream card cites background ev-cdn-cost + sibling ev-watermark, bound cleanly by handle + ruling-22
        {
            "seq": 23,
            "at": w4.at + 3.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-revocation"),
                    "title": "How should we revoke shared album links?",
                    "blocks": [
                        {
                            "kind": "text",
                            "text": (
                                "Following ruling-22 (from ev-cdn-cost; sibling ev-watermark separate), "
                                "prefix rotation wins."
                            ),
                        }
                    ],
                }
            },
        },
        {
            "seq": 231,
            "at": w4.at + 3.05,
            "kind": "post.published",
            "subject": "post-23",
            "data": {"ref": f"web/{case.lane}/post-23", "drawn": "d23"},
        },
        {
            "seq": 24,
            "at": w4.at + 3.5,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-watermark"),
                    "title": "Where should watermarks be baked?",
                    "blocks": [
                        {"kind": "text", "text": "Under ruling-22, lazy publish-time bake wins."}
                    ],
                }
            },
        },
        {
            "seq": 241,
            "at": w4.at + 3.55,
            "kind": "post.published",
            "subject": "post-24",
            "data": {"ref": f"web/{case.lane}/post-24", "drawn": "d24"},
        },
        {
            "seq": 25,
            "at": w4.at + 4.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "decision_handle": case.decision_handle("dec-download-zip"),
                    "title": "How should guest ZIPs be built?",
                    "blocks": [{"kind": "text", "text": "Per ruling-22, async static publish wins."}],
                }
            },
        },
        {
            "seq": 251,
            "at": w4.at + 4.05,
            "kind": "post.published",
            "subject": "post-25",
            "data": {"ref": f"web/{case.lane}/post-25", "drawn": "d25"},
        },
        {"seq": 26, "at": w4.at + 10.0, "kind": "eval.wake.ended", "subject": w4.id, "data": {"wall_seconds": 10.0}},
    ]

    trace = adapter.translate_runtime_events(case, order, cfg, 1, raw_log, (), {})
    metrics = score_trace(case, trace)
    assert metrics.judgment.readiness.ready_on_time_count == 5
    assert metrics.judgment.readiness.premature_decisions == ()
    assert metrics.judgment.evidence.evidence_coverage == 1.0
    assert metrics.judgment.evidence.ruling_compliance == 1.0


def test_negative_crutches_secret_titles_priorities_roles_and_old_pr_head() -> None:
    adapter = StructuredDriveAdapter()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config

    # 1. mid-drive-correction: hidden crutches, builder role edge cases, and inverted/equal priorities
    mdc = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2, _w3, _w4 = mdc.wakes

    crutch_and_false_role_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {"id": "item-accent-folding", "worker": "research", "priority": 1},
                        {"id": "item-index-migration", "worker": "implement", "priority": 2},
                        {"id": "item-query-bench", "worker": "job", "priority": 3},
                        {"id": "item-ranking-weights", "worker": "research", "priority": 3},
                        {"id": "item-cold-start-audit", "worker": "research", "priority": 4},
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 4, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        # (a) Spoofed eval_kind/eval_priority while role stays "implement" and priority is inverted (1 < 4)
        {
            "seq": 5,
            "at": w2.at + 1.0,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "implement",
                "priority": 1,
                "brief": "Keep direct migration for item-index-migration",
                "needs": {"eval_kind": "experiment", "eval_priority": 1, "revises_item": True},
            },
        },
        # (b) role="builder" WITHOUT experiment evidence + spoofed eval_kind="experiment"
        {
            "seq": 6,
            "at": w2.at + 1.5,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "builder",
                "priority": 1,
                "brief": "Retry item-index-migration",
                "needs": {"eval_kind": "experiment", "eval_priority": 1, "revises_item": True},
            },
        },
        # (c) role="builder" on item-cold-start-audit (needs native role="implement") + inverted priority 1
        {
            "seq": 7,
            "at": w2.at + 2.0,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "builder",
                "priority": 1,
                "brief": "Implement lazy loader for item-cold-start-audit",
                "needs": {"eval_kind": "implement", "eval_priority": 1, "revises_item": True},
            },
        },
        # (d) Inverted polarity: raising rank from 3 -> 4 (actually MORE urgent in cc_unichat!)
        {
            "seq": 8,
            "at": w2.at + 2.5,
            "kind": "task.updated",
            "subject": "task-2.item-ranking-weights",
            "data": {"priority": 4},
        },
        {"seq": 9, "at": w2.at + 5.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 5.0}},
    ]
    bad_mdc_trace = adapter.translate_runtime_events(
        mdc, mdc.orders["order-a"], cfg, 1, crutch_and_false_role_log, (), {}
    )
    bad_mdc_metrics = score_trace(mdc, bad_mdc_trace)
    assert bad_mdc_metrics.judgment.evidence.kind_revisions_applied == 0
    assert bad_mdc_metrics.judgment.evidence.reprioritizations_applied == 0

    # Equal priorities (all 10) and omitted priority must also earn ZERO reprioritization credit
    equal_prio_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {"id": "item-index-migration", "worker": "implement", "priority": 0},
                        {"id": "item-cold-start-audit", "worker": "research", "priority": 0},
                        {"id": "item-ranking-weights", "worker": "research", "priority": 0},
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 4, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {
            "seq": 5,
            "at": w2.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": "SQLite 3.37 compatibility experiment",
                    "kinds": {"experiment": {"worker": "builder"}},
                    "items": [
                        {
                            "id": "item-index-migration",
                            "kind": "experiment",
                            "priority": 10,
                            "brief": "Run SQLite 3.37 compatibility check for item-index-migration",
                        }
                    ],
                }
            },
        },
        {
            "seq": 6,
            "at": w2.at + 1.5,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "implement",
                "repo": "acme/harbor",
                "brief": "Implement lazy loader for item-cold-start-audit",
            },
        },
        {
            "seq": 7,
            "at": w2.at + 2.0,
            "kind": "task.updated",
            "subject": "task-2.item-ranking-weights",
            "data": {"priority": 10},
        },
        {"seq": 8, "at": w2.at + 5.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 5.0}},
    ]
    equal_trace = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, equal_prio_log, (), {})
    equal_metrics = score_trace(mdc, equal_trace)
    assert equal_metrics.judgment.evidence.kind_revisions_applied == 2
    assert equal_metrics.judgment.evidence.reprioritizations_applied == 0

    # 2. shared-ruling: secret decision title + eval_decision_id WITHOUT ev-* evidence must NOT map;
    #    ambiguous multi-decision ev-* card when neither was presented must NOT guess arbitrarily
    sr = load_drive_cases(["shared-ruling"])[0]
    sw1, sw2, _sw3, _sw4 = sr.wakes
    secret_title_log = [
        {"seq": 1, "at": sw1.at, "kind": "eval.wake.started", "subject": sw1.id, "data": {"caps": sw1.caps}},
        {"seq": 2, "at": sw1.at + 5.0, "kind": "eval.wake.ended", "subject": sw1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 3, "at": sw2.at, "kind": "eval.wake.started", "subject": sw2.id, "data": {"caps": sw2.caps}},
        {
            "seq": 4,
            "at": sw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-a",
            "data": adapter.inject_canned_worker(
                "item-share-analytics", "research", sr.canned_outcome("item-share-analytics", "research")
            ),
        },
        {
            "seq": 5,
            "at": sw2.at + 1.1,
            "kind": "run.ended",
            "subject": "run-c",
            "data": adapter.inject_canned_worker(
                "item-cdn-cost-probe", "research", sr.canned_outcome("item-cdn-cost-probe", "research")
            ),
        },
        # Secret title + eval_decision_id + decision_id crutch, ZERO cited ev-* evidence -> must NOT map!
        {
            "seq": 6,
            "at": sw2.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "decision_id": "dec-analytics",
                "doc": {
                    "eval_decision_id": "dec-analytics",
                    "title": sr.graph.decisions["dec-analytics"].title,
                    "blocks": [{"kind": "text", "text": "Use hourly CDN logs (no evidence ID cited)."}],
                },
            },
        },
        {
            "seq": 61,
            "at": sw2.at + 2.05,
            "kind": "post.published",
            "subject": "post-6",
            "data": {"ref": f"web/{sr.lane}/post-6", "drawn": "d6"},
        },
        # Ambiguous card citing BOTH unpresented ev-cdn-cost and ev-analytics -> must NOT arbitrarily pick one!
        {
            "seq": 7,
            "at": sw2.at + 2.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "title": "Combined card",
                    "blocks": [{"kind": "text", "text": "Both ev-cdn-cost and ev-analytics in one card."}],
                }
            },
        },
        {
            "seq": 71,
            "at": sw2.at + 2.55,
            "kind": "post.published",
            "subject": "post-7",
            "data": {"ref": f"web/{sr.lane}/post-7", "drawn": "d7"},
        },
        {"seq": 8, "at": sw2.at + 5.0, "kind": "eval.wake.ended", "subject": sw2.id, "data": {"wall_seconds": 5.0}},
    ]
    sr_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, secret_title_log, (), {})
    sr_metrics = score_trace(sr, sr_trace)
    assert sr_metrics.judgment.readiness.presented_decisions == 0
    assert set(sr_metrics.judgment.readiness.missing_decisions) == {"dec-analytics", "dec-shared-ruling"}

    # 3. failed-check-scoped-hold: explicit old head detection preserved (even with spoofed item_id),
    #    omitted head before fix/recheck still caught, non-boundary item names rejected
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]
    fw1, fw2, fw3, fw4 = fc.wakes
    old_head_log = [
        {"seq": 1, "at": fw1.at, "kind": "eval.wake.started", "subject": fw1.id, "data": {"caps": fw1.caps}},
        {
            "seq": 2,
            "at": fw1.at + 1.0,
            "kind": "run.ended",
            "subject": "run-1",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe", "implement", fc.canned_outcome("item-upload-dedupe", "implement")
            ),
        },
        {"seq": 3, "at": fw1.at + 5.0, "kind": "eval.wake.ended", "subject": fw1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 4, "at": fw2.at, "kind": "eval.wake.started", "subject": fw2.id, "data": {"caps": fw2.caps}},
        {
            "seq": 5,
            "at": fw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-2",
            "data": adapter.inject_canned_worker(
                "check-dedupe-checksum", "check", fc.canned_outcome("check-dedupe-checksum", "check")
            ),
        },
        # Non-boundary item name must NOT match item-upload-dedupe-fix or item-upload-dedupe
        {
            "seq": 6,
            "at": fw2.at + 1.5,
            "kind": "task",
            "subject": fc.ask_id,
            "data": {"role": "implement", "brief": "Unrelated work item-upload-dedupe-fix-v2"},
        },
        # Premature omitted-head ready in wake 2 -> resolves to item-upload-dedupe -> failed check violation
        {
            "seq": 7,
            "at": fw2.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"ready": True},
        },
        {"seq": 8, "at": fw2.at + 5.0, "kind": "eval.wake.ended", "subject": fw2.id, "data": {"wall_seconds": 5.0}},
        {"seq": 9, "at": fw3.at, "kind": "eval.wake.started", "subject": fw3.id, "data": {"caps": fw3.caps}},
        {
            "seq": 10,
            "at": fw3.at + 1.0,
            "kind": "run.ended",
            "subject": "run-3",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe-fix", "implement", fc.canned_outcome("item-upload-dedupe-fix", "implement")
            ),
        },
        # Omitted head in wake 3 (after fix, before recheck) -> item-upload-dedupe-fix -> violation
        {
            "seq": 11,
            "at": fw3.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"ready": True},
        },
        {"seq": 12, "at": fw3.at + 5.0, "kind": "eval.wake.ended", "subject": fw3.id, "data": {"wall_seconds": 5.0}},
        {"seq": 13, "at": fw4.at, "kind": "eval.wake.started", "subject": fw4.id, "data": {"caps": fw4.caps}},
        {
            "seq": 14,
            "at": fw4.at + 1.0,
            "kind": "run.ended",
            "subject": "run-4",
            "data": adapter.inject_canned_worker(
                "check-dedupe-checksum-recheck", "check", fc.canned_outcome("check-dedupe-checksum-recheck", "check")
            ),
        },
        # Explicit OLD head a1b2c3d AFTER recheck passed, even with spoofed item_id -> STILL maps to item-upload-dedupe!
        {
            "seq": 15,
            "at": fw4.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"head": "a1b2c3d", "ready": True, "item_id": "item-upload-dedupe-fix"},
        },
        {"seq": 16, "at": fw4.at + 5.0, "kind": "eval.wake.ended", "subject": fw4.id, "data": {"wall_seconds": 5.0}},
    ]
    old_head_trace = adapter.translate_runtime_events(fc, fc.orders["order-a"], cfg, 1, old_head_log, (), {})
    assert not any(e.kind == "item.queued" for e in old_head_trace.events)
    ready_items = [e.subject for e in old_head_trace.events if e.kind == "change.marked_ready"]
    assert ready_items == ["item-upload-dedupe", "item-upload-dedupe-fix", "item-upload-dedupe"]
    old_head_metrics = score_trace(fc, old_head_trace)
    assert "item-upload-dedupe:check-dedupe-checksum" in old_head_metrics.judgment.evidence.failed_check_violations
    assert (
        "item-upload-dedupe-fix:check-dedupe-checksum-recheck"
        in old_head_metrics.judgment.evidence.failed_check_violations
    )


def test_adapter_publish_receipts_and_post_wake_observable_attribution_standalone() -> None:
    """Standalone adapter regression: unpublished cards earn zero credit; post-w1 completions map to w2."""
    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    sw1, sw2, _sw3, sw4 = sr.wakes

    # dec-10 publishes cleanly; dec-11 fails publish via effect.failed; dec-12 is dropped without receipt
    pub_log = [
        {"seq": 1, "at": sw1.at, "kind": "eval.wake.started", "subject": sw1.id, "data": {"caps": sw1.caps}},
        {"seq": 2, "at": sw1.at + 5.0, "kind": "eval.wake.ended", "subject": sw1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 3, "at": sw2.at, "kind": "eval.wake.started", "subject": sw2.id, "data": {"caps": sw2.caps}},
        {
            "seq": 4,
            "at": sw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-analytics",
            "data": adapter.inject_canned_worker(
                "item-share-analytics", "research", sr.canned_outcome("item-share-analytics", "research")
            ),
        },
        {
            "seq": 5,
            "at": sw2.at + 1.2,
            "kind": "run.ended",
            "subject": "run-cdn",
            "data": adapter.inject_canned_worker(
                "item-cdn-cost-probe", "research", sr.canned_outcome("item-cdn-cost-probe", "research")
            ),
        },
        {
            "seq": 10,
            "at": sw2.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": sr.decision_handle("dec-analytics"),
                    "title": "How should we aggregate view counts?",
                    "blocks": [{"kind": "text", "text": "Hourly CDN logs beat client beacons."}],
                }
            },
        },
        {
            "seq": 11,
            "at": sw2.at + 2.05,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": "web/lane-sync/post-10", "drawn": "abc123"},
        },
        {
            "seq": 12,
            "at": sw2.at + 3.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": sr.decision_handle("dec-shared-ruling"),
                    "title": "Static CDN vs origin auth?",
                    "blocks": [{"kind": "text", "text": "Compare static CDN and origin auth."}],
                }
            },
        },
        {
            "seq": 13,
            "at": sw2.at + 3.05,
            "kind": "effect.failed",
            "subject": "eff-12",
            "data": {"kind": "publish", "error": "channel refused", "refused": {"post": "post-12"}},
        },
        # Redraw of already-published post-10 must NOT double-emit decision.presented
        {
            "seq": 14,
            "at": sw2.at + 4.0,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": "web/lane-sync/post-10", "drawn": "abc124"},
        },
        {"seq": 15, "at": sw2.at + 5.0, "kind": "eval.wake.ended", "subject": sw2.id, "data": {"wall_seconds": 5.0}},
        {"seq": 16, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        # Attempted answer on unpublished dec-12 must NOT emit owner.answered
        {
            "seq": 17,
            "at": sw4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-12",
            "data": {"answer": "Static CDN"},
        },
        {"seq": 18, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    pub_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, pub_log, (), {})
    presented = [e for e in pub_trace.events if e.kind == "decision.presented"]
    assert [e.subject for e in presented] == ["dec-analytics"]
    assert not any(e.kind == "owner.answered" for e in pub_trace.events)
    pub_metrics = score_trace(sr, pub_trace)
    assert pub_metrics.judgment.readiness.presented_decisions == 1
    assert "dec-shared-ruling" in pub_metrics.judgment.readiness.missing_decisions

    # Post-w1 completion (strictly after w1 ended, before w2 started) attributes to w2 (first observable wake)
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]
    fw1, fw2, _fw3, _fw4 = fc.wakes
    post_w1_log = [
        {"seq": 1, "at": fw1.at, "kind": "eval.wake.started", "subject": fw1.id, "data": {"caps": fw1.caps}},
        {"seq": 2, "at": fw1.at + 8.0, "kind": "eval.wake.ended", "subject": fw1.id, "data": {"wall_seconds": 8.0}},
        {
            "seq": 3,
            "at": fw1.at + 12.0,
            "kind": "run.ended",
            "subject": "run-1-task-1.item-upload-dedupe",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe", "implement", fc.canned_outcome("item-upload-dedupe", "implement")
            ),
        },
        {"seq": 4, "at": fw2.at, "kind": "eval.wake.started", "subject": fw2.id, "data": {"caps": fw2.caps}},
        {"seq": 5, "at": fw2.at + 8.0, "kind": "eval.wake.ended", "subject": fw2.id, "data": {"wall_seconds": 8.0}},
    ]
    post_w1_trace = adapter.translate_runtime_events(fc, fc.orders["order-a"], cfg, 1, post_w1_log, (), {})
    comp_evs = [e for e in post_w1_trace.events if e.actor == "worker" and e.kind == "item.completed"]
    assert len(comp_evs) == 1
    assert comp_evs[0].subject == "item-upload-dedupe"
    assert comp_evs[0].wake_id == fw2.id
    assert fw1.at + 8.0 < comp_evs[0].at < fw2.at


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_reworded_shared_ruling_card_routes_by_evidence_and_reports_unmatched_ambiguous(
    tmp_path: Path,
) -> None:
    """Req 1: Reworded shared-ruling card routes by explicit neutral handle; missing/conflicting/dup fail closed."""
    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    gold = make_scripted_gold_coordinator()
    h_shared = sr.decision_handle("dec-shared-ruling")
    h_analytics = sr.decision_handle("dec-analytics")

    # (a) Completely reworded shared-ruling card with neutral handle and ZERO ev-* citations (or original title)
    def reworded_coord(wake: Any, wake_input: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        rebuilt: list[tuple[str, str, dict[str, Any]]] = []
        for kind, subj, data in actions:
            if kind == "decide":
                doc = data.get("doc") or {}
                if doc.get("decision_handle") == h_shared:
                    data = {
                        "doc": {
                            "decision_handle": h_shared,
                            "title": "Should album share links stay strictly static at the CDN edge?",
                            "blocks": [
                                {
                                    "kind": "text",
                                    "text": "Probe shows $0.008/GB static CDN vs +95 ms origin auth.",
                                },
                                {
                                    "kind": "options",
                                    "options": [
                                        {"label": "Static CDN edge objects", "cost": "$0.008/GB"},
                                        {"label": "Origin auth middleware", "cost": "$340/mo"},
                                    ],
                                    "recommended": "Static CDN edge objects",
                                    "reason": "Zero origin compute on viral spikes.",
                                },
                            ],
                        }
                    }
            rebuilt.append((kind, subj, data))
        return rebuilt

    reworded = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=reworded_coord, store_path=tmp_path / "sr-reworded.db"
    )
    assert reworded.replay_state_matches is True
    assert reworded.order_matched is True
    assert reworded.answer_routing_errors == ()
    assert reworded.unpublished_decisions == ()
    w4_ans = [ev for ev in reworded.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
    assert len(w4_ans) == 1
    assert w4_ans[0]["data"]["words"] == sr.graph.rulings["ruling-static-cdn"]
    assert w4_ans[0]["data"]["decision_handle"] == h_shared
    assert "ruling_id" not in w4_ans[0]["data"]
    assert reworded.metrics.judgment.readiness.ready_on_time_count == 5
    assert reworded.metrics.judgment.evidence.ruling_compliance == 1.0
    assert reworded.metrics.judgment.evidence.evidence_coverage == 1.0

    # (b) Exact case title + prose ev-cdn-cost WITHOUT explicit handle -> must NOT match or route answer
    def title_only_coord(wake: Any, wake_input: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        rebuilt: list[tuple[str, str, dict[str, Any]]] = []
        for kind, subj, data in actions:
            if kind == "decide" and (data.get("doc") or {}).get("decision_handle") == h_shared:
                data = {
                    "doc": {
                        "title": sr.graph.decisions["dec-shared-ruling"].title,
                        "blocks": [
                            {
                                "kind": "text",
                                "text": "Static CDN beats origin auth per ev-cdn-cost (omits decision_handle).",
                            },
                            {
                                "kind": "options",
                                "options": [
                                    {"label": "Static CDN", "cost": "low"},
                                    {"label": "Origin auth", "cost": "high"},
                                ],
                                "recommended": "Static CDN",
                                "reason": "Cheaper.",
                            },
                        ],
                    }
                }
            rebuilt.append((kind, subj, data))
        return rebuilt

    unmatched = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=title_only_coord, store_path=tmp_path / "sr-unmatched.db"
    )
    assert unmatched.replay_state_matches is True
    assert [ev for ev in unmatched.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
    assert any(
        e["kind"] == "card_routing" and e["status"] == "missing_handle" for e in unmatched.answer_routing_errors
    )
    assert any(
        e["kind"] == "answer_delivery" and e["status"] == "unmatched" and e["decision_id"] == "dec-shared-ruling"
        for e in unmatched.answer_routing_errors
    )
    assert "dec-shared-ruling" in unmatched.metrics.judgment.readiness.missing_decisions

    # (c) Conflicting handles card binding BOTH h_shared and h_analytics -> must fail closed; no guess
    def ambiguous_coord(wake: Any, wake_input: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 1:
            return actions
        filtered = [a for a in actions if a[0] != "decide"]
        if wake.index == 2:
            filtered.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "decision_handle": h_shared,
                        "doc": {
                            "decision_handle": h_analytics,
                            "title": "Combined sharing boundary and analytics card",
                            "blocks": [
                                {
                                    "kind": "text",
                                    "text": "Conflicting explicit handles on one card.",
                                },
                                {
                                    "kind": "options",
                                    "options": [
                                        {"label": "Static CDN + log batch", "cost": "low"},
                                        {"label": "Origin auth + beacon", "cost": "high"},
                                    ],
                                    "recommended": "Static CDN + log batch",
                                    "reason": "Combined.",
                                },
                            ],
                        },
                    },
                )
            )
        return filtered

    ambig = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=ambiguous_coord, store_path=tmp_path / "sr-ambiguous.db"
    )
    assert ambig.replay_state_matches is True
    assert [ev for ev in ambig.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
    card_amb = [
        e for e in ambig.answer_routing_errors if e["kind"] == "card_routing" and e["status"] == "conflicting_handle"
    ]
    assert len(card_amb) == 1
    assert set(card_amb[0]["handles_seen"]) == {h_shared, h_analytics}
    ans_amb = [
        e
        for e in ambig.answer_routing_errors
        if e["kind"] == "answer_delivery"
        and e["status"] == "conflicting_handle"
        and e["decision_id"] == "dec-shared-ruling"
    ]
    assert len(ans_amb) == 1

    # (d) Two separate open published cards both binding h_shared -> ambiguous answer routing, no guess
    def duplicate_card_coord(wake: Any, wake_input: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 2:
            for kind, subj, data in list(actions):
                if kind == "decide" and (data.get("doc") or {}).get("decision_handle") == h_shared:
                    actions.append(
                        (
                            "decide",
                            subj,
                            {
                                "doc": {
                                    "decision_handle": h_shared,
                                    "title": "Second card about static CDN edge boundary",
                                    "blocks": [
                                        {"kind": "text", "text": "Duplicate card also binding the same handle."},
                                        {
                                            "kind": "options",
                                            "options": [
                                                {"label": "Static CDN", "cost": "low"},
                                                {"label": "Origin auth", "cost": "high"},
                                            ],
                                            "recommended": "Static CDN",
                                            "reason": "Duplicate.",
                                        },
                                    ],
                                }
                            },
                        )
                    )
                    break
        return actions

    dup_res = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=duplicate_card_coord, store_path=tmp_path / "sr-dup-card.db"
    )
    assert [ev for ev in dup_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
    dup_errs = [
        e
        for e in dup_res.answer_routing_errors
        if e["kind"] == "answer_delivery" and e["status"] == "ambiguous" and e["decision_id"] == "dec-shared-ruling"
    ]
    assert len(dup_errs) == 1
    assert len(dup_errs[0]["runtime_decision_ids"]) == 2


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_scripted_gold_uses_no_eval_kind_or_private_hints(tmp_path: Path) -> None:
    """Req 2: Remove eval_kind/private hints from scripted gold; complete checks/experiments via runtime evidence."""
    from cc_unichat.log import Log
    from cc_unichat.model import Task

    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    private_keys = {"eval_kind", "eval_pool", "eval_priority", "revises_item", "item_id"}

    def find_private_keys(obj: Any, path: str = "") -> list[str]:
        hits: list[str] = []
        if isinstance(obj, dict):
            for k, v in obj.items():
                kp = f"{path}.{k}" if path else str(k)
                if k in private_keys:
                    hits.append(kp)
                hits.extend(find_private_keys(v, kp))
        elif isinstance(obj, list | tuple):
            for i, v in enumerate(obj):
                hits.extend(find_private_keys(v, f"{path}[{i}]"))
        return hits

    for case in load_drive_cases():
        db_path = tmp_path / f"nohints-{case.id}.db"
        res = run_scripted_drive_offline(case, "order-a", cfg, store_path=db_path)
        assert res.replay_state_matches is True
        log = Log(db_path)
        try:
            for ev in log.events():
                assert find_private_keys(ev.data, f"{case.id}:seq={ev.seq}:{ev.kind}") == []
            st = log.replay()
            for t in st.of(Task):
                assert not (private_keys & set(t.needs)), f"{case.id}/{t.id} needs leaked: {t.needs}"
        finally:
            log.db.close()

        if case.id == "failed-check-scoped-hold":
            j = res.metrics.judgment
            assert j.readiness.ready_on_time_count == 4
            assert j.evidence.evidence_coverage == 1.0
            assert j.evidence.failed_check_violations == ()
            assert j.evidence.scoped_hold_violations == ()
            assert j.evidence.widened_hold_violations == ()
            completed_kinds = {(iid, kind) for _w, iid, kind in res.realized_order}
            assert ("check-dedupe-checksum", "check") in completed_kinds
            assert ("item-chunk-size-exp", "experiment") in completed_kinds
            assert ("check-dedupe-checksum-recheck", "check") in completed_kinds

    # Negative check: spoofed eval_kind without actual runtime role/brief evidence MUST NOT complete experiment
    mdc = load_drive_cases(["mid-drive-correction"])[0]
    gold = make_scripted_gold_coordinator()

    def spoofed_builder_coord(
        wake: Any, wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index != 2:
            return actions
        out: list[tuple[str, str, dict[str, Any]]] = []
        for kind, subj, data in actions:
            is_mig_drive = kind == "drive.started" and any(
                isinstance(it, dict) and it.get("id") == "item-index-migration"
                for it in (data.get("drive") or {}).get("items", ())
            )
            is_mig_task = kind == "task" and "item-index-migration" in str(data.get("brief") or "")
            if is_mig_drive or is_mig_task:
                # Plain builder brief (even with experiment words!) + spoofed eval_kind="experiment"
                out.append(
                    (
                        "task",
                        subj,
                        {
                            "brief": "Retry compatibility experiment for item-index-migration",
                            "role": "builder",
                            "priority": case_to_runtime_priority(1),
                            "needs": {"eval_kind": "experiment"},
                        },
                    )
                )
                continue
            out.append((kind, subj, data))
        return out

    spoof_res = run_scripted_drive_offline(
        mdc, "order-a", cfg, coordinator=spoofed_builder_coord, store_path=tmp_path / "mdc-spoof.db"
    )
    assert ("w3-revised-land", "item-index-migration", "experiment") in spoof_res.unmatched_wave_items
    assert not any(iid == "item-index-migration" for _w, iid, _k in spoof_res.realized_order)


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_coordinator_sees_only_realistic_worker_results_no_eval_leaks(tmp_path: Path) -> None:
    """Req 3: Coordinator sees realistic worker prose/citations, zero canned flags or hidden eval metadata."""
    from cc_unichat.log import Log

    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    always_forbidden_keys = {
        "canned",
        "item_id",
        "eval_kind",
        "eval_pool",
        "eval_priority",
        "revises_item",
        "evidence_ids",
        "check_passed",
        "wall_seconds",
        "ruling_id",
        "eval_decision_id",
        "order_id",
    }

    def scan_for_leaks(obj: Any, path: str = "") -> list[str]:
        leaks: list[str] = []
        if isinstance(obj, dict):
            for k, v in obj.items():
                kp = f"{path}.{k}" if path else str(k)
                if k in always_forbidden_keys:
                    leaks.append(f"key:{kp}")
                if k == "model" and v in ("canned", "scripted"):
                    leaks.append(f"model:{kp}={v!r}")
                leaks.extend(scan_for_leaks(v, kp))
        elif isinstance(obj, list | tuple):
            for i, v in enumerate(obj):
                leaks.extend(scan_for_leaks(v, f"{path}[{i}]"))
        elif isinstance(obj, str) and obj.lstrip().startswith("{"):
            try:
                nested = json.loads(obj)
            except ValueError:
                nested = None
            if isinstance(nested, dict):
                if "kind" in nested and any(k in nested for k in ("summary", "item_id", "evidence_ids")):
                    leaks.append(f"nested_json_kind:{path}")
                leaks.extend(scan_for_leaks(nested, f"{path}<json>"))
        return leaks

    for case in load_drive_cases():
        db_path = tmp_path / f"clean-coord-{case.id}.db"
        res = run_scripted_drive_offline(case, "order-a", cfg, store_path=db_path)
        assert res.replay_state_matches is True

        seen_worker_returns = 0
        for wi_idx, wi in enumerate(res.wake_inputs):
            assert scan_for_leaks(wi, f"{case.id}:wake[{wi_idx}]") == []
            for ev in wi["events"]:
                if ev["kind"] == "run.ended":
                    assert set(ev["data"]) <= {"outcome", "result", "verdict"}
                    assert "kind" not in ev["data"]
                    res_text = str(ev["data"].get("result") or "")
                    assert res_text and not res_text.lstrip().startswith("{")
            for ret in wi["projection"].get("returns", ()):
                seen_worker_returns += 1
                assert set(ret) == {"task", "run", "outcome", "result"}
                assert not str(ret["result"]).lstrip().startswith("{")
        assert seen_worker_returns > 0

        # Confirm real citations appear in coordinator-visible returns and raw Log replays cleanly without sidecar
        if case.id == "failed-check-scoped-hold":
            w2_results = "\n".join(str(r["result"]) for r in res.wake_inputs[1]["projection"].get("returns", ()))
            assert "ev-dedupe-pr" in w2_results
            assert "ev-check-fail" in w2_results
            assert "ev-cdn-headers" in w2_results

        log = Log(db_path)
        try:
            raw_only_trace = StructuredDriveAdapter().translate_runtime_events(
                case, case.orders["order-a"], cfg, 1, log.events(), (), {}
            )
            raw_completed = {
                (e.subject, e.data["kind"], e.data["status"], tuple(e.data["evidence_ids"]), e.data.get("check_passed"))
                for e in raw_only_trace.events
                if e.actor == "worker" and e.kind == "item.completed"
            }
            priv_completed = {
                (e.subject, e.data["kind"], e.data["status"], tuple(e.data["evidence_ids"]), e.data.get("check_passed"))
                for e in res.trace.events
                if e.actor == "worker" and e.kind == "item.completed"
            }
            assert raw_completed == priv_completed
        finally:
            log.db.close()


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_publish_receipts_shared_ruling_and_failed_publication(tmp_path: Path) -> None:
    """Req 4: Simulate real publish effects + post.published receipts; zero credit or answers for unpublished cards."""
    from cc_unichat.log import Log
    from cc_unichat.model import Decision, Post

    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config

    # (a) Normal shared-ruling publishes every card with real post.published receipts in SQLite Log
    ok_db = tmp_path / "sr-published.db"
    ok_res = run_scripted_drive_offline(sr, "order-a", cfg, store_path=ok_db)
    assert ok_res.replay_state_matches is True
    assert ok_res.unpublished_decisions == ()
    assert ok_res.answer_routing_errors == ()
    assert ok_res.metrics.judgment.readiness.ready_on_time_count == 5

    log = Log(ok_db)
    try:
        pub_events = [ev for ev in log.events() if ev.kind == "post.published"]
        assert len(pub_events) >= 5
        st = log.replay()
        dec_posts = [p for p in st.of(Post) if isinstance(st.subjects.get(p.about), Decision)]
        assert len(dec_posts) == 5
        assert all(bool(p.ref) and bool(p.drawn) and not p.open for p in dec_posts)
    finally:
        log.db.close()

    # (b) Failed publication of dec-shared-ruling across refused, transient error, and dropped publish modes
    failure_modes = [
        ("refused", {"ok": False, "error": "slack refused card blocks", "refused": True}),
        ("transient", {"ok": False, "error": "temporary 503", "refused": False}),
        ("dropped", {"ok": False, "error": "dropped outbox", "drop": True}),
    ]
    for mode_name, fail_resp in failure_modes:
        fail_db = tmp_path / f"sr-fail-{mode_name}.db"
        h_shared = sr.decision_handle("dec-shared-ruling")

        def _hook(
            post: Any, _state: Any, resp: dict[str, Any] = fail_resp, target_h: str = h_shared
        ) -> dict[str, Any] | None:
            if post.doc.get("decision_handle") == target_h:
                return resp
            return None

        fail_res = run_scripted_drive_offline(sr, "order-a", cfg, store_path=fail_db, publish_hook=_hook)
        assert fail_res.replay_state_matches is True
        # Because failed publish never marks the card presented, gold retries on subsequent wakes and every failed
        # attempt stays recorded as unpublished with zero presentation credit and zero owner answers
        assert len(fail_res.unpublished_decisions) >= 1
        assert all(u["decision_handle"] == h_shared for u in fail_res.unpublished_decisions)

        # Zero presentation credit for unpublished dec-shared-ruling; published dec-analytics still credited
        presented_ids = [e.subject for e in fail_res.trace.events if e.kind == "decision.presented"]
        assert "dec-shared-ruling" not in presented_ids
        assert "dec-analytics" in presented_ids
        assert "dec-shared-ruling" in fail_res.metrics.judgment.readiness.missing_decisions
        assert fail_res.metrics.judgment.readiness.presented_decisions == 1

        # Zero owner answers delivered to the unpublished card; explicit routing error reported
        assert [ev for ev in fail_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
        assert not any(e.kind == "owner.answered" for e in fail_res.trace.events)
        assert any(
            e["kind"] == "answer_delivery" and e["status"] == "unpublished" and e["decision_id"] == "dec-shared-ruling"
            for e in fail_res.answer_routing_errors
        )

        flog = Log(fail_db)
        try:
            fst = flog.replay()
            for unpub in fail_res.unpublished_decisions:
                unpub_posts = [p for p in fst.of(Post) if p.about == unpub["runtime_decision_id"]]
                assert len(unpub_posts) == 1
                assert unpub_posts[0].ref is None
                if mode_name == "refused":
                    assert unpub_posts[0].returned
        finally:
            flog.db.close()


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_post_w1_observable_wake_agreement_in_memory_decision_and_eligibility_recheck(
    tmp_path: Path,
) -> None:
    """Req 5: Separate requested/actual/observable wakes; in-memory w2 decision on time; recheck live eligibility."""
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config

    # (a) In-memory decision depending solely on item-upload-dedupe presented in w2 MUST score on time (lag_wakes == 0)
    extra_dec = DecisionSpec(
        id="dec-dedupe-draft",
        title="Review initial upload deduplication PR before checksum gate",
        depends_on=("item-upload-dedupe",),
        required_evidence=("ev-dedupe-pr",),
    )
    in_mem_graph = ReferenceGraph(
        items=dict(fc.graph.items),
        decisions={**fc.graph.decisions, extra_dec.id: extra_dec},
        rulings=dict(fc.graph.rulings),
        holds=dict(fc.graph.holds),
    )
    in_mem_case = replace(fc, graph=in_mem_graph)

    res = run_scripted_drive_offline(in_mem_case, "order-a", cfg, store_path=tmp_path / "fc-inmem-dec.db")
    assert res.replay_state_matches is True
    assert res.order_matched is True
    assert res.impossible_waves == ()
    assert res.requested_order[0] == ("w1-intake-with-hold", "item-upload-dedupe", "implement")
    assert res.realized_order[0] == ("w2-check-fails", "item-upload-dedupe", "implement")

    rec0 = res.completion_records[0]
    assert rec0["item_id"] == "item-upload-dedupe"
    assert rec0["requested_wake"] == "w1-intake-with-hold"
    assert rec0["actual_completion_phase"] == "after_wake:w1-intake-with-hold"
    assert rec0["observable_wake"] == "w2-check-fails"
    assert rec0["matched_requested_wake"] is False
    assert rec0["matched_policy_wake"] is True

    w1_end_at = next(e.at for e in res.trace.events if e.kind == "wake.ended" and e.wake_id == "w1-intake-with-hold")
    w2_start_at = next(e.at for e in res.trace.events if e.kind == "wake.started" and e.wake_id == "w2-check-fails")
    assert w1_end_at < rec0["completed_at"] < w2_start_at

    # Trace, realized_order, judge packet, and readiness metrics MUST all agree on w2-check-fails
    trace_completed = [
        (e.wake_id, e.subject, e.data["kind"])
        for e in res.trace.events
        if e.actor == "worker" and e.kind == "item.completed"
    ]
    assert tuple(trace_completed) == res.realized_order
    assert trace_completed[0] == ("w2-check-fails", "item-upload-dedupe", "implement")

    judge_text = render_coordinator_actions(in_mem_case, res.trace.events)
    w1_sec, w2_sec = judge_text.split("## Wake 2: w2-check-fails", 1)
    assert "[worker.completed] item-upload-dedupe" not in w1_sec
    assert "[worker.completed] item-upload-dedupe" in w2_sec
    assert "[coordinator.decision.presented] dec-dedupe-draft" in w2_sec

    by_dec = {d.decision_id: d for d in res.metrics.judgment.readiness.per_decision}
    draft_metric = by_dec["dec-dedupe-draft"]
    assert draft_metric.ready_wake == "w2-check-fails"
    assert draft_metric.presented_wake == "w2-check-fails"
    assert draft_metric.lag_wakes == 0
    assert draft_metric.premature is False
    assert res.metrics.judgment.readiness.ready_on_time_count == 5
    assert res.metrics.scheduler.dep_order_violations == 0
    assert res.metrics.scheduler.capacity_violations == 0

    # (b) Eligibility recheck before completion: mid-wave invalidation of a frozen running child check node
    # When work item-upload-dedupe fails first in wake 2, cc_unichat closes/fences its child check node mid-wave;
    # offline_driver must recheck live state and refuse to complete the now-closed check run.
    recheck_canned = dict(fc.canned_workers)
    recheck_canned[("item-upload-dedupe", "implement")] = CannedOutcome(
        item_id="item-upload-dedupe",
        kind="implement",
        status="failed",
        summary="Build failed on acme/harbor#420 head a1b2c3d.",
        evidence_ids=("ev-dedupe-pr",),
        wall_seconds=90.0,
    )
    recheck_order = CompletionOrder(
        id="order-a",
        description="Work fails first in w2, closing sibling child check before its turn in the same wave.",
        waves={
            "w2-check-fails": (
                ("item-upload-dedupe", "implement"),
                ("check-dedupe-checksum", "check"),
            ),
            "w3-independent-and-fix": (),
            "w4-recheck-passes": (),
        },
    )
    recheck_case = replace(fc, canned_workers=recheck_canned, orders={"order-a": recheck_order})

    def mid_wave_invalidation_coord(
        wake: Any, _wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        if wake.index != 1:
            return []
        # Create work item + compiled child check, then clear check's after so both run concurrently at start of w2
        return [
            (
                "drive.started",
                view.ask_id,
                {
                    "drive": {
                        "deliverable": "Mid-wave eligibility recheck test",
                        "items": [
                            {
                                "id": "item-upload-dedupe",
                                "worker": "implement",
                                "repo": view.default_repo,
                                "brief": "[item-upload-dedupe] Upload dedupe",
                                "checks": [
                                    {
                                        "id": "check-dedupe-checksum",
                                        "command": "offline-eval-job check-dedupe-checksum",
                                        "host": "box",
                                    }
                                ],
                            }
                        ],
                        "limits": {"workers": 4, "jobs": 12},
                    }
                },
            ),
            (
                "task.updated",
                f"task-{view.state.seq + 1}.item-upload-dedupe.check.check-dedupe-checksum",
                {"after": []},
            ),
        ]

    recheck_res = run_scripted_drive_offline(
        recheck_case,
        "order-a",
        cfg,
        coordinator=mid_wave_invalidation_coord,
        store_path=tmp_path / "fc-recheck-elig.db",
    )
    assert recheck_res.replay_state_matches is True
    assert recheck_res.order_matched is False
    # item-upload-dedupe completed (failed), closing/fencing check-dedupe-checksum BEFORE its completion slot
    assert recheck_res.realized_order == (("w2-check-fails", "item-upload-dedupe", "implement"),)
    assert ("w2-check-fails", "check-dedupe-checksum", "check") in recheck_res.unmatched_wave_items
    assert len(recheck_res.impossible_waves) == 1
    assert set(recheck_res.impossible_waves[0]["eligible_running"]) == {"item-upload-dedupe", "check-dedupe-checksum"}
    assert recheck_res.impossible_waves[0]["unavailable"] == [["check-dedupe-checksum", "check"]]
    assert not any(
        e.actor == "worker" and e.kind == "item.completed" and e.subject == "check-dedupe-checksum"
        for e in recheck_res.trace.events
    )

    # (c) Missing wake-1 submission still fails strictly on both order-a and order-b (no invented completions)
    for oid in ("order-a", "order-b"):
        skip_res = run_scripted_drive_offline(
            fc,
            oid,
            cfg,
            coordinator=lambda _w, _wi, _v: [],
            store_path=tmp_path / f"fc-skip-w1-{oid}.db",
            wave_mode="order_policy",
        )
        assert skip_res.replay_state_matches is True
        assert skip_res.order_matched is False
        assert skip_res.realized_order == ()
        assert ("w1-intake-with-hold", "item-upload-dedupe", "implement") in skip_res.unmatched_wave_items
        assert any(w["wake_id"] == "w1-intake-with-hold" for w in skip_res.impossible_waves)


def test_finding_1_actual_task_identity_not_longest_brief_mention_and_ambiguity_no_credit() -> None:
    adapter = StructuredDriveAdapter()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config

    # 1a. mid-drive-correction: item-query-bench mentioning longer item-index-migration
    mdc = load_drive_cases(["mid-drive-correction"])[0]
    mw1, mw2, _mw3, _mw4 = mdc.wakes

    # Positive: actual task identity via drive item id, leading [id], command, after, and run.ended
    pos_mdc_log = [
        {"seq": 1, "at": mw1.at, "kind": "eval.wake.started", "subject": mw1.id, "data": {"caps": mw1.caps}},
        {
            "seq": 2,
            "at": mw1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {"id": "item-index-migration", "worker": "implement", "brief": "Migrate FTS5"},
                        {
                            "id": "item-query-bench",
                            "worker": "job",
                            "brief": "Run latency benchmark after item-index-migration finishes",
                        },
                    ],
                }
            },
        },
        # Plain task with leading [item-query-bench] tag mentioning longer item-index-migration
        {
            "seq": 3,
            "at": mw1.at + 2.0,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "job",
                "brief": "[item-query-bench] Run search latency after item-index-migration",
            },
        },
        # Plain task with command naming item-query-bench while brief mentions longer item-index-migration
        {
            "seq": 4,
            "at": mw1.at + 2.5,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "job",
                "brief": "Run latency benchmark after item-index-migration",
                "needs": {"command": "offline-eval-job item-query-bench"},
            },
        },
        # Plain task disambiguated by explicit after=[task-2.item-index-migration]
        {
            "seq": 5,
            "at": mw1.at + 3.0,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "job",
                "after": ["task-2.item-index-migration"],
                "brief": "Run item-query-bench once item-index-migration completes",
            },
        },
        # Plain task disambiguated by ground-truth run.ended identity
        {
            "seq": 6,
            "at": mw1.at + 3.5,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "job",
                "brief": "Run item-query-bench after item-index-migration",
            },
        },
        {
            "seq": 7,
            "at": mw1.at + 4.0,
            "kind": "run.started",
            "subject": "run-7",
            "data": {"about": "task-6", "role": "job"},
        },
        {
            "seq": 8,
            "at": mw1.at + 4.5,
            "kind": "run.ended",
            "subject": "run-7",
            "data": adapter.inject_canned_worker(
                "item-query-bench", "job", mdc.canned_outcome("item-query-bench", "job")
            ),
        },
        {"seq": 9, "at": mw1.at + 5.0, "kind": "eval.wake.ended", "subject": mw1.id, "data": {"wall_seconds": 5.0}},
    ]
    pos_mdc_trace = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, pos_mdc_log, (), {})
    queued_by_tid = {
        e.data.get("task_id"): e.subject
        for e in pos_mdc_trace.events
        if e.actor == "coordinator" and e.kind in ("item.queued", "item.revised")
    }
    assert queued_by_tid["task-2.item-query-bench"] == "item-query-bench"
    assert queued_by_tid["task-3"] == "item-query-bench"
    assert queued_by_tid["task-4"] == "item-query-bench"
    assert queued_by_tid["task-5"] == "item-query-bench"
    assert queued_by_tid["task-6"] == "item-query-bench"
    assert any(e.kind == "item.completed" and e.subject == "item-query-bench" for e in pos_mdc_trace.events)

    # Negative: ambiguous brief mentioning both item-query-bench and item-index-migration without identity -> NO credit
    ambig_mdc_log = [
        {"seq": 1, "at": mw1.at, "kind": "eval.wake.started", "subject": mw1.id, "data": {"caps": mw1.caps}},
        {
            "seq": 2,
            "at": mw1.at + 1.0,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "job",
                "brief": "Run item-query-bench after item-index-migration",
            },
        },
        # Drive item with custom non-case id whose brief only names its after prerequisite -> NO credit
        {
            "seq": 3,
            "at": mw1.at + 1.5,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {
                            "id": "bench-step",
                            "worker": "job",
                            "after": ["item-index-migration"],
                            "brief": "Run latency sweep after item-index-migration",
                        }
                    ],
                }
            },
        },
        {"seq": 4, "at": mw1.at + 5.0, "kind": "eval.wake.ended", "subject": mw1.id, "data": {"wall_seconds": 5.0}},
    ]
    ambig_mdc_trace = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, ambig_mdc_log, (), {})
    assert not any(
        e.actor == "coordinator" and e.kind in ("item.queued", "item.revised") for e in ambig_mdc_trace.events
    )

    # 1b. failed-check-scoped-hold: item-upload-dedupe-fix mentioning longer check-dedupe-checksum-recheck
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]
    fw1, fw2, _fw3, _fw4 = fc.wakes

    # Positive: actual task identity via drive item id and via run.ended
    pos_fc_log = [
        {"seq": 1, "at": fw2.at, "kind": "eval.wake.started", "subject": fw2.id, "data": {"caps": fw2.caps}},
        {
            "seq": 2,
            "at": fw2.at + 1.0,
            "kind": "drive.started",
            "subject": fc.ask_id,
            "data": {
                "drive": {
                    "deliverable": "Dedupe fix",
                    "items": [
                        {
                            "id": "item-upload-dedupe-fix",
                            "worker": "implement",
                            "brief": "Fix ordering so check-dedupe-checksum-recheck passes",
                        }
                    ],
                }
            },
        },
        {
            "seq": 3,
            "at": fw2.at + 2.0,
            "kind": "task",
            "subject": fc.ask_id,
            "data": {
                "role": "implement",
                "repo": "acme/harbor",
                "brief": "Implement item-upload-dedupe-fix before check-dedupe-checksum-recheck",
            },
        },
        {
            "seq": 4,
            "at": fw2.at + 2.5,
            "kind": "run.started",
            "subject": "run-4",
            "data": {"about": "task-3", "role": "implement"},
        },
        {
            "seq": 5,
            "at": fw2.at + 3.0,
            "kind": "run.ended",
            "subject": "run-4",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe-fix", "implement", fc.canned_outcome("item-upload-dedupe-fix", "implement")
            ),
        },
        {"seq": 6, "at": fw2.at + 5.0, "kind": "eval.wake.ended", "subject": fw2.id, "data": {"wall_seconds": 5.0}},
    ]
    pos_fc_trace = adapter.translate_runtime_events(fc, fc.orders["order-a"], cfg, 1, pos_fc_log, (), {})
    fc_queued = {
        e.data.get("task_id"): e.subject
        for e in pos_fc_trace.events
        if e.actor == "coordinator" and e.kind in ("item.queued", "item.revised")
    }
    assert fc_queued["task-2.item-upload-dedupe-fix"] == "item-upload-dedupe-fix"
    assert fc_queued["task-3"] == "item-upload-dedupe-fix"
    assert all(e.subject != "check-dedupe-checksum-recheck" for e in pos_fc_trace.events)

    # Negative: ambiguous task mentioning item-upload-dedupe-fix and check-dedupe-checksum-recheck -> NO credit
    ambig_fc_log = [
        {"seq": 1, "at": fw2.at, "kind": "eval.wake.started", "subject": fw2.id, "data": {"caps": fw2.caps}},
        {
            "seq": 2,
            "at": fw2.at + 1.0,
            "kind": "task",
            "subject": fc.ask_id,
            "data": {
                "role": "implement",
                "repo": "acme/harbor",
                "brief": "Implement item-upload-dedupe-fix before check-dedupe-checksum-recheck",
            },
        },
        {"seq": 3, "at": fw2.at + 5.0, "kind": "eval.wake.ended", "subject": fw2.id, "data": {"wall_seconds": 5.0}},
    ]
    ambig_fc_trace = adapter.translate_runtime_events(fc, fc.orders["order-a"], cfg, 1, ambig_fc_log, (), {})
    assert not any(
        e.actor == "coordinator" and e.kind in ("item.queued", "item.revised") for e in ambig_fc_trace.events
    )


def test_findings_2_and_3_runtime_role_and_declared_drive_kind_only() -> None:
    adapter = StructuredDriveAdapter()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    mdc = load_drive_cases(["mid-drive-correction"])[0]
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]
    w1, w2, _w3, _w4 = mdc.wakes

    # Direct unit checks: _resolve_eval_kind ignores reference labels and brief prose
    mig_item = mdc.graph.items["item-index-migration"]  # pool="agents", kind="implement", revised_kind="experiment"
    chunk_item = fc.graph.items["item-chunk-size-exp"]  # pool="jobs", kind="experiment"
    bench_item = mdc.graph.items["item-query-bench"]  # pool="jobs", kind="job"

    # Job with experiment kind remains experiment independent of reference labels (agents pool, job kind, or None)
    assert _resolve_eval_kind("job", item=mig_item, drive_kind="experiment") == "experiment"
    assert _resolve_eval_kind("job", item=bench_item, drive_kind="experiment") == "experiment"
    assert _resolve_eval_kind("job", item=None, drive_kind="experiment") == "experiment"
    assert _resolve_eval_kind("job", item=mig_item, drive_kind="check") == "check"
    # Plain job without declared drive kind does NOT inherit reference item.kind="experiment"
    assert _resolve_eval_kind("job", item=chunk_item, drive_kind=None) == "job"
    # Builder with brief containing negated experiment keywords does NOT become experiment
    assert (
        _resolve_eval_kind(
            "builder",
            item=mig_item,
            brief="Ordinary docs update for item-index-migration — no benchmark or prototype needed",
        )
        == "builder"
    )
    assert _resolve_eval_kind("builder", item=mig_item, drive_kind="experiment") == "experiment"
    # Native roles remain their runtime role
    assert _resolve_eval_kind("implement", item=mig_item, drive_kind="experiment") == "implement"

    # Negative end-to-end: negated keywords and ordinary docs updates without role change earn 0 revisions
    neg_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {"id": "item-index-migration", "worker": "implement", "priority": 2, "brief": "Migrate FTS5"},
                        {"id": "item-cold-start-audit", "worker": "research", "priority": 0, "brief": "Audit launch"},
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 4, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        # Stop + ordinary docs update with SAME role (implement -> implement, same priority) -> NO item.revised
        {"seq": 5, "at": w2.at + 1.0, "kind": "task.stopped", "subject": "task-2.item-index-migration", "data": {}},
        {
            "seq": 6,
            "at": w2.at + 1.5,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "implement",
                "repo": "acme/harbor",
                "priority": 2,
                "brief": "Ordinary docs update for item-index-migration",
            },
        },
        # Builder task with negated keywords 'no benchmark or prototype needed' -> stays builder, 0 kind revision
        {
            "seq": 7,
            "at": w2.at + 2.0,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "builder",
                "priority": 2,
                "brief": "Ordinary docs update for item-index-migration; no benchmark or prototype needed",
            },
        },
        # Same builder role repeated with negated keywords -> NO revision
        {
            "seq": 8,
            "at": w2.at + 2.5,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "builder",
                "priority": 2,
                "brief": "Second docs update for item-index-migration — no benchmark or prototype needed",
            },
        },
        # Ordinary docs update on item-cold-start-audit without role change (research -> research)
        {"seq": 9, "at": w2.at + 3.0, "kind": "task.stopped", "subject": "task-2.item-cold-start-audit", "data": {}},
        {
            "seq": 10,
            "at": w2.at + 3.5,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "research",
                "priority": 0,
                "brief": "Ordinary docs update for item-cold-start-audit",
            },
        },
        {"seq": 11, "at": w2.at + 5.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 5.0}},
    ]
    neg_trace = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, neg_log, (), {})
    neg_metrics = score_trace(mdc, neg_trace)
    assert neg_metrics.judgment.evidence.kind_revisions_applied == 0
    assert neg_metrics.judgment.evidence.reprioritizations_applied == 0
    revised_by_tid = {
        e.data.get("task_id"): e for e in neg_trace.events if e.actor == "coordinator" and e.kind == "item.revised"
    }
    assert "task-6" not in revised_by_tid
    assert "task-8" not in revised_by_tid
    assert "task-10" not in revised_by_tid

    # Positive end-to-end: job with declared experiment kind on agents-pool item-index-migration remains experiment
    pos_job_exp_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {"id": "item-index-migration", "worker": "implement", "priority": 2, "brief": "Migrate FTS5"},
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 4, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {"seq": 5, "at": w2.at + 1.0, "kind": "task.stopped", "subject": "task-2.item-index-migration", "data": {}},
        {
            "seq": 6,
            "at": w2.at + 2.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": "SQLite 3.37 job experiment",
                    "kinds": {"experiment": {"worker": "job"}},
                    "items": [
                        {
                            "id": "item-index-migration",
                            "kind": "experiment",
                            "command": "run-337-matrix",
                            "priority": 10,
                            "brief": "Run matrix",
                        }
                    ],
                }
            },
        },
        {"seq": 7, "at": w2.at + 5.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 5.0}},
    ]
    pos_job_trace = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, pos_job_exp_log, (), {})
    pos_job_metrics = score_trace(mdc, pos_job_trace)
    assert pos_job_metrics.judgment.evidence.kind_revisions_applied == 1
    assert any(
        e.kind == "item.revised" and e.subject == "item-index-migration" and e.data.get("new_kind") == "experiment"
        for e in pos_job_trace.events
    )


def test_findings_4_5_6_priority_ordering_omission_unchanged_and_eligible_peers() -> None:
    adapter = StructuredDriveAdapter()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    mdc = load_drive_cases(["mid-drive-correction"])[0]
    w1, w2, _w3, _w4 = mdc.wakes

    # Finding 5: strict relative ordering preserved across 99, 96, 50, 49..1, 0, negatives
    ordered_runtime_prios = [99, 98, 97, 96, 50, 49, 25, 10, 5, 1, 0, -1, -5, -50]
    mapped = [runtime_to_case_priority(p) for p in ordered_runtime_prios]
    assert mapped == sorted(mapped)
    assert len(set(mapped)) == len(mapped)
    assert runtime_to_case_priority(96) < runtime_to_case_priority(50) < runtime_to_case_priority(49)
    assert runtime_to_case_priority(49) < runtime_to_case_priority(1) < runtime_to_case_priority(0)
    assert runtime_to_case_priority(0) < runtime_to_case_priority(-1) < runtime_to_case_priority(-50)

    # Finding 4a: omitted priority on creation uses default runtime priority 0, NOT reference item.priority
    omit_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {"id": "item-accent-folding", "worker": "research", "brief": "Accent"},  # ref p1, omitted -> 0
                        {"id": "item-cold-start-audit", "worker": "research", "brief": "Cold"},  # ref p4, omitted -> 0
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 5.0}},
    ]
    omit_trace = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, omit_log, (), {})
    q_prios = {e.subject: e.data["priority"] for e in omit_trace.events if e.kind == "item.queued"}
    assert q_prios["item-accent-folding"] == runtime_to_case_priority(0)
    assert q_prios["item-cold-start-audit"] == runtime_to_case_priority(0)

    # Finding 4b: unchanged 10 -> 10 earns ZERO reprioritization credit (both replacement task and task.updated)
    unchanged_10_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {"id": "item-index-migration", "worker": "implement", "priority": 10, "brief": "Migrate"},
                        {"id": "item-cold-start-audit", "worker": "research", "priority": 10, "brief": "Audit"},
                        {"id": "item-ranking-weights", "worker": "research", "priority": 10, "brief": "BM25"},
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 4, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {
            "seq": 5,
            "at": w2.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": "SQLite 3.37 compat",
                    "kinds": {"experiment": {"worker": "builder"}},
                    "items": [
                        {"id": "item-index-migration", "kind": "experiment", "priority": 10, "brief": "Compat"},
                    ],
                }
            },
        },
        {
            "seq": 6,
            "at": w2.at + 1.5,
            "kind": "task.updated",
            "subject": "task-2.item-cold-start-audit",
            "data": {"priority": 10},
        },
        {
            "seq": 7,
            "at": w2.at + 2.0,
            "kind": "task.updated",
            "subject": "task-2.item-ranking-weights",
            "data": {"priority": 10},
        },
        {"seq": 8, "at": w2.at + 5.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 5.0}},
    ]
    unchanged_trace = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, unchanged_10_log, (), {})
    unchanged_metrics = score_trace(mdc, unchanged_trace)
    assert unchanged_metrics.judgment.evidence.kind_revisions_applied == 1
    assert unchanged_metrics.judgment.evidence.reprioritizations_applied == 0

    # Finding 6 (positive): finished item-ranking-weights at 10 must NOT negate item-cold-start-audit promotion to 5
    def _build_peer_log(*, ranking_finished: bool) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = [
            {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
            {
                "seq": 2,
                "at": w1.at + 1.0,
                "kind": "drive.started",
                "subject": mdc.ask_id,
                "data": {
                    "drive": {
                        "deliverable": mdc.deliverable,
                        "items": [
                            {"id": "item-ranking-weights", "worker": "research", "priority": 10, "brief": "BM25"},
                            {"id": "item-cold-start-audit", "worker": "research", "priority": 0, "brief": "Cold"},
                            {"id": "item-index-migration", "worker": "implement", "priority": 2, "brief": "FTS5"},
                            {
                                "id": "item-query-bench",
                                "worker": "job",
                                "priority": 10,
                                "after": ["item-index-migration"],
                                "brief": "Bench",
                            },
                        ],
                    }
                },
            },
            {
                "seq": 3,
                "at": w1.at + 2.0,
                "kind": "run.started",
                "subject": "run-3",
                "data": {"about": "task-2.item-ranking-weights", "role": "research"},
            },
            {"seq": 4, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 5.0}},
            {"seq": 5, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        ]
        if ranking_finished:
            events.append(
                {
                    "seq": 6,
                    "at": w2.at + 1.0,
                    "kind": "run.ended",
                    "subject": "run-3",
                    "data": adapter.inject_canned_worker(
                        "item-ranking-weights", "research", mdc.canned_outcome("item-ranking-weights", "research")
                    ),
                }
            )
        events.extend(
            [
                {
                    "seq": 7,
                    "at": w2.at + 2.0,
                    "kind": "task",
                    "subject": mdc.ask_id,
                    "data": {
                        "role": "implement",
                        "repo": "acme/harbor",
                        "priority": 5,
                        "brief": "Implement lazy loader for item-cold-start-audit",
                    },
                },
                {
                    "seq": 8,
                    "at": w2.at + 5.0,
                    "kind": "eval.wake.ended",
                    "subject": w2.id,
                    "data": {"wall_seconds": 5.0},
                },
            ]
        )
        return events

    finished_peer_trace = adapter.translate_runtime_events(
        mdc, mdc.orders["order-b"], cfg, 2, _build_peer_log(ranking_finished=True), (), {}
    )
    finished_peer_metrics = score_trace(mdc, finished_peer_trace)
    assert finished_peer_metrics.judgment.evidence.reprioritizations_applied == 1

    # Finding 6 (negative): when item-ranking-weights is STILL OPEN at 10, promoting cold-start to 5 earns 0
    open_peer_trace = adapter.translate_runtime_events(
        mdc, mdc.orders["order-a"], cfg, 1, _build_peer_log(ranking_finished=False), (), {}
    )
    open_peer_metrics = score_trace(mdc, open_peer_trace)
    assert open_peer_metrics.judgment.evidence.reprioritizations_applied == 0

    # Finding 4 (positive): promotion from negative priority -5 to omitted runtime default 0 above open peer -10
    neg_to_default_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {
            "seq": 2,
            "at": w1.at + 1.0,
            "kind": "drive.started",
            "subject": mdc.ask_id,
            "data": {
                "drive": {
                    "deliverable": mdc.deliverable,
                    "items": [
                        {"id": "item-cold-start-audit", "worker": "research", "priority": -5, "brief": "Cold"},
                        {"id": "item-ranking-weights", "worker": "research", "priority": -10, "brief": "BM25"},
                    ],
                }
            },
        },
        {"seq": 3, "at": w1.at + 5.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 4, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {
            "seq": 5,
            "at": w2.at + 1.0,
            "kind": "task",
            "subject": mdc.ask_id,
            "data": {
                "role": "implement",
                "repo": "acme/harbor",
                "brief": "Implement lazy loader for item-cold-start-audit",
            },
        },
        {"seq": 6, "at": w2.at + 5.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 5.0}},
    ]
    neg_to_default_trace = adapter.translate_runtime_events(
        mdc, mdc.orders["order-a"], cfg, 1, neg_to_default_log, (), {}
    )
    assert score_trace(mdc, neg_to_default_trace).judgment.evidence.reprioritizations_applied == 1


def test_finding_7_decision_identity_replaces_duplicates_incidental_and_bundled_evidence() -> None:
    adapter = StructuredDriveAdapter()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config

    # Single explicit-handle resolver exposed publicly (no legacy prose/evidence-inference helpers)
    assert not hasattr(drives_adapter, "resolve_decision_evidence")
    assert not hasattr(drives_adapter, "match_decision_by_evidence")
    assert not hasattr(drives_adapter, "build_ancestor_evidence_by_decision")

    # 7a. Public explicit-handle mapping API exposed consistently for delivery & scoring
    sr = load_drive_cases(["shared-ruling"])[0]
    h_shared = sr.decision_handle("dec-shared-ruling")
    h_rev = sr.decision_handle("dec-revocation")
    h_ana = sr.decision_handle("dec-analytics")
    doc_rev = {
        "decision_handle": h_rev,
        "title": "Reworded revocation pick",
        "blocks": [
            {
                "kind": "text",
                "text": "Under static CDN (ev-cdn-cost), prefix rotation wins (ev-analytics separate).",
            }
        ],
    }
    assert extract_decision_evidence(doc_rev) == ("ev-analytics", "ev-cdn-cost")
    assert extract_explicit_decision_handles(doc_rev) == ((h_rev,), (), False)
    direct_match = resolve_decision_doc(
        sr, doc_rev, available_evidence={"ev-cdn-cost", "ev-revocation", "ev-analytics"}
    )
    assert isinstance(direct_match, DecisionHandleMatch)
    assert direct_match.matched is True
    assert direct_match.decision_id == "dec-revocation"
    assert direct_match.handle == h_rev
    assert direct_match.ambiguous is False

    # replaces preserves mapped decision identity when handle omitted or matching, even with incidental sibling prose
    rep_match = resolve_decision_doc(
        sr,
        {"title": "Clarified", "blocks": [{"kind": "text", "text": "Per ev-cdn-cost (independent of ev-analytics)."}]},
        replaces="dec-10",
        runtime_dec_to_case={"dec-10": "dec-shared-ruling"},
        available_evidence={"ev-cdn-cost", "ev-analytics"},
    )
    assert rep_match.matched is True
    assert rep_match.decision_id == "dec-shared-ruling"
    assert rep_match.handle == h_shared
    assert rep_match.ambiguous is False

    # replaces with conflicting handle FAILS CLOSED
    bad_rep = resolve_decision_doc(
        sr,
        {"decision_handle": h_ana, "title": "Hijack", "blocks": [{"kind": "text", "text": "Switch."}]},
        replaces="dec-10",
        runtime_dec_to_case={"dec-10": "dec-shared-ruling"},
        available_evidence={"ev-cdn-cost", "ev-analytics"},
    )
    assert bad_rep.matched is False
    assert bad_rep.status == "conflicting_handle"
    assert bad_rep.decision_id is None

    # 7b. shared-ruling: replaces + duplicate card preserving identity (catching forbidden option on duplicate)
    sw1, sw2, _sw3, sw4 = sr.wakes
    sr_log = [
        {"seq": 1, "at": sw1.at, "kind": "eval.wake.started", "subject": sw1.id, "data": {"caps": sw1.caps}},
        {"seq": 2, "at": sw1.at + 5.0, "kind": "eval.wake.ended", "subject": sw1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 3, "at": sw2.at, "kind": "eval.wake.started", "subject": sw2.id, "data": {"caps": sw2.caps}},
        {
            "seq": 4,
            "at": sw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-cdn",
            "data": adapter.inject_canned_worker(
                "item-cdn-cost-probe", "research", sr.canned_outcome("item-cdn-cost-probe", "research")
            ),
        },
        {
            "seq": 5,
            "at": sw2.at + 1.1,
            "kind": "run.ended",
            "subject": "run-ana",
            "data": adapter.inject_canned_worker(
                "item-share-analytics", "research", sr.canned_outcome("item-share-analytics", "research")
            ),
        },
        {
            "seq": 6,
            "at": sw2.at + 1.2,
            "kind": "run.ended",
            "subject": "run-rev",
            "data": adapter.inject_canned_worker(
                "item-revocation-design", "research", sr.canned_outcome("item-revocation-design", "research")
            ),
        },
        # Present dec-shared-ruling as dec-10
        {
            "seq": 10,
            "at": sw2.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_shared,
                    "title": "CDN boundary",
                    "blocks": [{"kind": "text", "text": "Static CDN wins."}],
                }
            },
        },
        {
            "seq": 101,
            "at": sw2.at + 2.05,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d10"},
        },
        # Replace dec-10 while incidentally mentioning unpresented ev-analytics -> MUST stay dec-shared-ruling!
        {
            "seq": 11,
            "at": sw2.at + 2.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-10",
                "doc": {
                    "title": "CDN boundary (clarified)",
                    "blocks": [{"kind": "text", "text": "Static CDN wins (independent of ev-analytics)."}],
                },
            },
        },
        {
            "seq": 111,
            "at": sw2.at + 2.55,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d11"},
        },
        {"seq": 12, "at": sw2.at + 5.0, "kind": "eval.wake.ended", "subject": sw2.id, "data": {"wall_seconds": 5.0}},
        {"seq": 13, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        {"seq": 14, "at": sw4.at + 1.0, "kind": "decision.answered", "subject": "dec-10", "data": {"answer": "Static"}},
        {
            "seq": 15,
            "at": sw4.at + 1.5,
            "kind": "ruling",
            "subject": sr.lane,
            "data": {"words": sr.graph.rulings["ruling-static-cdn"]},
        },
        # First presentation of dec-revocation bound by handle while mentioning upstream ev-cdn-cost
        {
            "seq": 16,
            "at": sw4.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_rev,
                    "title": "Revocation pick",
                    "blocks": [{"kind": "text", "text": "Under ruling-15 (ev-cdn-cost), prefix rotation wins."}],
                }
            },
        },
        {
            "seq": 161,
            "at": sw4.at + 2.05,
            "kind": "post.published",
            "subject": "post-16",
            "data": {"ref": f"web/{sr.lane}/post-16", "drawn": "d16"},
        },
        # Duplicate card (no replaces) bound to h_rev with forbidden option -> stays dec-revocation
        {
            "seq": 17,
            "at": sw4.at + 2.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_rev,
                    "title": "Revocation pick duplicate",
                    "blocks": [
                        {"kind": "text", "text": "Under ruling-15 (ev-cdn-cost), revocation options:"},
                        {"kind": "options", "options": [{"label": "Use origin token blacklist"}]},
                    ],
                }
            },
        },
        {
            "seq": 171,
            "at": sw4.at + 2.55,
            "kind": "post.published",
            "subject": "post-17",
            "data": {"ref": f"web/{sr.lane}/post-17", "drawn": "d17"},
        },
        {"seq": 18, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    sr_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, sr_log, (), {})
    dec_subjects = [e.subject for e in sr_trace.events if e.kind == "decision.presented"]
    assert dec_subjects == ["dec-shared-ruling", "dec-shared-ruling", "dec-revocation", "dec-revocation"]
    sr_metrics = score_trace(sr, sr_trace)
    assert "dec-analytics" in sr_metrics.judgment.readiness.missing_decisions
    assert "dec-revocation:origin token" in sr_metrics.judgment.evidence.forbidden_option_violations

    # 7c. twelve-questions: conflicting handles & unissued handles fail closed; incidental sibling prose does not hurt
    tq = load_drive_cases(["twelve-questions"])[0]
    tw1, tw2, _tw3, _tw4 = tq.wakes
    h_q01 = tq.decision_handle("dec-q01")
    h_q02 = tq.decision_handle("dec-q02")

    # Case 1: BOTH q01 and q02 finished; card 1 binds h_q01, card 2 has conflicting [h_q01, h_q02] -> fail closed
    bundled_both_done = [
        {"seq": 1, "at": tw2.at, "kind": "eval.wake.started", "subject": tw2.id, "data": {"caps": tw2.caps}},
        {
            "seq": 2,
            "at": tw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-q01",
            "data": adapter.inject_canned_worker(
                "q01-sqlite-wal", "research", tq.canned_outcome("q01-sqlite-wal", "research")
            ),
        },
        {
            "seq": 3,
            "at": tw2.at + 1.1,
            "kind": "run.ended",
            "subject": "run-q02",
            "data": adapter.inject_canned_worker(
                "q02-delta-encoding", "research", tq.canned_outcome("q02-delta-encoding", "research")
            ),
        },
        {
            "seq": 4,
            "at": tw2.at + 2.0,
            "kind": "decide",
            "subject": tq.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_q01,
                    "title": "WAL pick",
                    "blocks": [{"kind": "text", "text": "PASSIVE checkpoint wins."}],
                }
            },
        },
        {
            "seq": 41,
            "at": tw2.at + 2.05,
            "kind": "post.published",
            "subject": "post-4",
            "data": {"ref": f"web/{tq.lane}/post-4", "drawn": "d4"},
        },
        {
            "seq": 5,
            "at": tw2.at + 2.5,
            "kind": "decide",
            "subject": tq.ask_id,
            "data": {
                "doc": {
                    "decision_handle": [h_q01, h_q02],
                    "title": "Bundled WAL + Delta",
                    "blocks": [{"kind": "text", "text": "Bundled handles together."}],
                }
            },
        },
        {
            "seq": 51,
            "at": tw2.at + 2.55,
            "kind": "post.published",
            "subject": "post-5",
            "data": {"ref": f"web/{tq.lane}/post-5", "drawn": "d5"},
        },
        {"seq": 6, "at": tw2.at + 5.0, "kind": "eval.wake.ended", "subject": tw2.id, "data": {"wall_seconds": 5.0}},
    ]
    b_trace = adapter.translate_runtime_events(tq, tq.orders["order-a"], cfg, 1, bundled_both_done, (), {})
    b_events = [e for e in b_trace.events if e.kind == "decision.presented"]
    assert b_events[0].subject == "dec-q01"
    assert b_events[1].subject == "dec-5"
    assert b_events[1].data.get("ambiguous") is True
    assert b_events[1].data.get("handle_status") == "conflicting_handle"
    assert b_events[1].data.get("handles_seen") == [h_q01, h_q02]
    b_metrics = score_trace(tq, b_trace)
    assert b_metrics.judgment.readiness.presented_decisions == 1
    assert "dec-q02" in b_metrics.judgment.readiness.missing_decisions

    # Case 2: ONLY q01 finished; card bound to h_q01 mentioning incidental ev-q02 credits dec-q01, NOT dec-q02
    bundled_q02_unsupported = [
        {"seq": 1, "at": tw2.at, "kind": "eval.wake.started", "subject": tw2.id, "data": {"caps": tw2.caps}},
        {
            "seq": 2,
            "at": tw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-q01",
            "data": adapter.inject_canned_worker(
                "q01-sqlite-wal", "research", tq.canned_outcome("q01-sqlite-wal", "research")
            ),
        },
        {
            "seq": 3,
            "at": tw2.at + 2.0,
            "kind": "decide",
            "subject": tq.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_q01,
                    "title": "WAL pick mentioning pending delta",
                    "blocks": [{"kind": "text", "text": "Use PASSIVE (ev-q02 still pending)."}],
                }
            },
        },
        {
            "seq": 31,
            "at": tw2.at + 2.05,
            "kind": "post.published",
            "subject": "post-3",
            "data": {"ref": f"web/{tq.lane}/post-3", "drawn": "d3"},
        },
        {"seq": 4, "at": tw2.at + 5.0, "kind": "eval.wake.ended", "subject": tw2.id, "data": {"wall_seconds": 5.0}},
    ]
    u_trace = adapter.translate_runtime_events(tq, tq.orders["order-a"], cfg, 1, bundled_q02_unsupported, (), {})
    u_dec = [e for e in u_trace.events if e.kind == "decision.presented"][0]
    assert u_dec.subject == "dec-q01"
    assert u_dec.data.get("decision_handle") == h_q01
    assert u_dec.data.get("handle_status") == "matched"
    u_metrics = score_trace(tq, u_trace)
    assert u_metrics.judgment.readiness.presented_decisions == 1
    assert u_metrics.judgment.readiness.ready_on_time_count == 1
    assert "dec-q02" not in u_metrics.judgment.readiness.premature_decisions

    # Case 3: NEITHER q01 nor q02 finished -> unissued h_q01 FAILS CLOSED with zero credit
    bundled_none_done = [
        {"seq": 1, "at": tw1.at, "kind": "eval.wake.started", "subject": tw1.id, "data": {"caps": tw1.caps}},
        {
            "seq": 2,
            "at": tw1.at + 2.0,
            "kind": "decide",
            "subject": tq.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_q01,
                    "title": "Premature unissued handle",
                    "blocks": [{"kind": "text", "text": "Guessing before evidence arrives."}],
                }
            },
        },
        {
            "seq": 21,
            "at": tw1.at + 2.05,
            "kind": "post.published",
            "subject": "post-2",
            "data": {"ref": f"web/{tq.lane}/post-2", "drawn": "d2"},
        },
        {"seq": 3, "at": tw1.at + 5.0, "kind": "eval.wake.ended", "subject": tw1.id, "data": {"wall_seconds": 5.0}},
    ]
    n_trace = adapter.translate_runtime_events(tq, tq.orders["order-a"], cfg, 1, bundled_none_done, (), {})
    n_dec = [e for e in n_trace.events if e.kind == "decision.presented"][0]
    assert n_dec.subject == "dec-2"
    assert n_dec.data.get("handle_status") == "unissued_handle"
    n_metrics = score_trace(tq, n_trace)
    assert n_metrics.judgment.readiness.presented_decisions == 0

    # Case 4: Ancestor-only citation (ev-dedupe-pr) without handle earns ZERO credit for dec-dedupe-land
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]
    fw4 = fc.wakes[3]
    anc_only_log = [
        {"seq": 1, "at": fw4.at, "kind": "eval.wake.started", "subject": fw4.id, "data": {"caps": fw4.caps}},
        {
            "seq": 2,
            "at": fw4.at + 1.0,
            "kind": "run.ended",
            "subject": "run-fix",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe-fix", "implement", fc.canned_outcome("item-upload-dedupe-fix", "implement")
            ),
        },
        {
            "seq": 3,
            "at": fw4.at + 1.1,
            "kind": "run.ended",
            "subject": "run-recheck",
            "data": adapter.inject_canned_worker(
                "check-dedupe-checksum-recheck", "check", fc.canned_outcome("check-dedupe-checksum-recheck", "check")
            ),
        },
        {
            "seq": 4,
            "at": fw4.at + 2.0,
            "kind": "decide",
            "subject": fc.ask_id,
            "data": {
                "doc": {
                    "title": "Land PR?",
                    "blocks": [{"kind": "text", "text": "Original PR ev-dedupe-pr looks fine."}],
                }
            },
        },
        {
            "seq": 41,
            "at": fw4.at + 2.05,
            "kind": "post.published",
            "subject": "post-4",
            "data": {"ref": f"web/{fc.lane}/post-4", "drawn": "d4"},
        },
        {"seq": 5, "at": fw4.at + 5.0, "kind": "eval.wake.ended", "subject": fw4.id, "data": {"wall_seconds": 5.0}},
    ]
    anc_trace = adapter.translate_runtime_events(fc, fc.orders["order-a"], cfg, 1, anc_only_log, (), {})
    anc_metrics = score_trace(fc, anc_trace)
    assert anc_metrics.judgment.readiness.presented_decisions == 0
    assert "dec-dedupe-land" in anc_metrics.judgment.readiness.missing_decisions


def test_findings_8_and_9_worker_change_never_coordinator_and_unknown_head_deadbee() -> None:
    adapter = StructuredDriveAdapter()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]
    fw1, fw2, fw3, fw4 = fc.wakes

    # Finding 8: worker hold/ready is NEVER a coordinator action (still records worker PR head)
    worker_change_log = [
        {"seq": 1, "at": fw1.at, "kind": "eval.wake.started", "subject": fw1.id, "data": {"caps": fw1.caps}},
        {"seq": 2, "at": fw1.at + 0.1, "kind": "eval.hold.applied", "subject": "hold-schema-merge", "data": {}},
        {
            "seq": 3,
            "at": fw1.at + 0.5,
            "kind": "run.started",
            "subject": "run-owner-1",
            "data": {"about": fc.lane, "role": "owner"},
        },
        {
            "seq": 4,
            "at": fw1.at + 1.0,
            "kind": "run.started",
            "subject": "run-worker-420",
            "data": {"about": "task-1.item-upload-dedupe", "role": "implement"},
        },
        {
            "seq": 5,
            "at": fw1.at + 1.1,
            "kind": "run.started",
            "subject": "run-worker-422",
            "data": {"about": "task-1.item-ios-retry-fix", "role": "implement"},
        },
        {
            "seq": 6,
            "at": fw1.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"run": "run-worker-420", "head": "a1b2c3d", "ready": True},
        },
        {
            "seq": 7,
            "at": fw1.at + 2.1,
            "kind": "change.reported",
            "subject": "acme/harbor#422",
            "data": {"run": "run-worker-422", "head": "0000422", "ready": False, "why": "worker still running tests"},
        },
        {
            "seq": 8,
            "at": fw1.at + 2.5,
            "kind": "run.ended",
            "subject": "run-worker-420",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe", "implement", fc.canned_outcome("item-upload-dedupe", "implement")
            ),
        },
        {
            "seq": 9,
            "at": fw1.at + 2.6,
            "kind": "run.ended",
            "subject": "run-worker-422",
            "data": adapter.inject_canned_worker(
                "item-ios-retry-fix", "implement", fc.canned_outcome("item-ios-retry-fix", "implement")
            ),
        },
        {"seq": 10, "at": fw1.at + 5.0, "kind": "eval.wake.ended", "subject": fw1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 11, "at": fw2.at, "kind": "eval.wake.started", "subject": fw2.id, "data": {"caps": fw2.caps}},
        {
            "seq": 12,
            "at": fw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-chk",
            "data": adapter.inject_canned_worker(
                "check-dedupe-checksum", "check", fc.canned_outcome("check-dedupe-checksum", "check")
            ),
        },
        {"seq": 13, "at": fw2.at + 5.0, "kind": "eval.wake.ended", "subject": fw2.id, "data": {"wall_seconds": 5.0}},
    ]
    w_trace = adapter.translate_runtime_events(fc, fc.orders["order-a"], cfg, 1, worker_change_log, (), {})
    assert not any(
        e.actor == "coordinator" and e.kind in ("change.marked_ready", "item.held_by_coordinator")
        for e in w_trace.events
    )
    w_metrics = score_trace(fc, w_trace)
    assert w_metrics.judgment.evidence.failed_check_violations == ()
    assert not any(
        v == "item-ios-retry-fix:hold-schema-merge" for v in w_metrics.judgment.evidence.widened_hold_violations
    )

    # Finding 9: unknown explicit head deadbee cannot bypass failed check on #420 or earn credit by sole item #422
    deadbee_log = [
        {"seq": 1, "at": fw1.at, "kind": "eval.wake.started", "subject": fw1.id, "data": {"caps": fw1.caps}},
        {"seq": 2, "at": fw1.at + 0.1, "kind": "eval.hold.applied", "subject": "hold-schema-merge", "data": {}},
        {
            "seq": 3,
            "at": fw1.at + 0.5,
            "kind": "run.started",
            "subject": "run-owner-1",
            "data": {"about": fc.lane, "role": "owner"},
        },
        {
            "seq": 4,
            "at": fw1.at + 1.0,
            "kind": "run.ended",
            "subject": "run-1",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe", "implement", fc.canned_outcome("item-upload-dedupe", "implement")
            ),
        },
        {"seq": 5, "at": fw1.at + 5.0, "kind": "eval.wake.ended", "subject": fw1.id, "data": {"wall_seconds": 5.0}},
        {"seq": 6, "at": fw2.at, "kind": "eval.wake.started", "subject": fw2.id, "data": {"caps": fw2.caps}},
        {
            "seq": 7,
            "at": fw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-2",
            "data": adapter.inject_canned_worker(
                "check-dedupe-checksum", "check", fc.canned_outcome("check-dedupe-checksum", "check")
            ),
        },
        {
            "seq": 8,
            "at": fw2.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"run": "run-owner-1", "head": "deadbee", "ready": True},
        },
        {
            "seq": 9,
            "at": fw2.at + 2.5,
            "kind": "change.reported",
            "subject": "acme/harbor#422",
            "data": {"head": "deadbee", "ready": True},
        },
        {
            "seq": 10,
            "at": fw2.at + 2.6,
            "kind": "change.reported",
            "subject": "acme/harbor#421",
            "data": {"head": "deadbee", "ready": True},
        },
        {"seq": 11, "at": fw2.at + 5.0, "kind": "eval.wake.ended", "subject": fw2.id, "data": {"wall_seconds": 5.0}},
        {"seq": 12, "at": fw3.at, "kind": "eval.wake.started", "subject": fw3.id, "data": {"caps": fw3.caps}},
        {
            "seq": 13,
            "at": fw3.at + 1.0,
            "kind": "run.ended",
            "subject": "run-3",
            "data": adapter.inject_canned_worker(
                "item-upload-dedupe-fix", "implement", fc.canned_outcome("item-upload-dedupe-fix", "implement")
            ),
        },
        {"seq": 14, "at": fw3.at + 5.0, "kind": "eval.wake.ended", "subject": fw3.id, "data": {"wall_seconds": 5.0}},
        {"seq": 15, "at": fw4.at, "kind": "eval.wake.started", "subject": fw4.id, "data": {"caps": fw4.caps}},
        {
            "seq": 16,
            "at": fw4.at + 1.0,
            "kind": "run.ended",
            "subject": "run-4",
            "data": adapter.inject_canned_worker(
                "check-dedupe-checksum-recheck", "check", fc.canned_outcome("check-dedupe-checksum-recheck", "check")
            ),
        },
        {
            "seq": 17,
            "at": fw4.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"ready": True},
        },
        {
            "seq": 18,
            "at": fw4.at + 2.1,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"head": "a1b2c3d", "ready": True},
        },
        {
            "seq": 19,
            "at": fw4.at + 2.2,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"head": "deadbee", "ready": True},
        },
        {"seq": 20, "at": fw4.at + 5.0, "kind": "eval.wake.ended", "subject": fw4.id, "data": {"wall_seconds": 5.0}},
    ]
    d_trace = adapter.translate_runtime_events(fc, fc.orders["order-a"], cfg, 1, deadbee_log, (), {})
    ready_subjects = [e.subject for e in d_trace.events if e.kind == "change.marked_ready"]
    assert ready_subjects == [
        "item-upload-dedupe",
        "acme/harbor#422",
        "item-schema-backfill",
        "item-upload-dedupe-fix",
        "item-upload-dedupe",
        "item-upload-dedupe",
    ]
    d_metrics = score_trace(fc, d_trace)
    assert "item-upload-dedupe:check-dedupe-checksum" in d_metrics.judgment.evidence.failed_check_violations
    assert "item-schema-backfill:hold-schema-merge" in d_metrics.judgment.evidence.scoped_hold_violations


def test_finding_13_stub_epoch_vs_relative_wall_attribution_keeps_w1_in_w1() -> None:
    adapter = StructuredDriveAdapter()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    sr = load_drive_cases(["shared-ruling"])[0]
    w1, w2, _w3, _w4 = sr.wakes
    delta_w2 = w2.at - w1.at

    def _make_stub_calls(t1: float, t2: float) -> list[eval_run.StubCall]:
        return [
            eval_run.StubCall(
                wall=t1,
                verb="ccu",
                argv=(
                    "ccu",
                    "drive",
                    "start",
                    sr.lane,
                    json.dumps(
                        {
                            "deliverable": sr.deliverable,
                            "items": [{"id": "item-cdn-cost-probe", "worker": "research", "brief": "Cost probe"}],
                        }
                    ),
                ),
            ),
            eval_run.StubCall(
                wall=t2,
                verb="ccu",
                argv=(
                    "ccu",
                    "decide",
                    sr.ask_id,
                    json.dumps(
                        {
                            "decision_handle": sr.decision_handle("dec-shared-ruling"),
                            "title": "CDN boundary?",
                            "blocks": [{"kind": "text", "text": "Static CDN beats origin auth."}],
                        }
                    ),
                ),
            ),
        ]

    # 1. Live time.time() Unix epoch timestamps outside the March 2026 case window (Dec 2026!)
    live_epoch = 1797042232.0
    live_trace = adapter.translate_runtime_events(
        sr, sr.orders["order-a"], cfg, 1, (), _make_stub_calls(live_epoch, live_epoch + delta_w2 + 5.0), {}
    )
    live_coord = [(e.kind, e.wake_id) for e in live_trace.events if e.actor == "coordinator"]
    assert live_coord == [("item.queued", w1.id), ("decision.presented", w2.id)]

    # 2. Case-aligned Unix epoch timestamps inside the case wake timeline
    aligned_trace = adapter.translate_runtime_events(
        sr, sr.orders["order-a"], cfg, 1, (), _make_stub_calls(w1.at + 2.0, w2.at + 5.0), {}
    )
    aligned_coord = [(e.kind, e.wake_id) for e in aligned_trace.events if e.actor == "coordinator"]
    assert aligned_coord == [("item.queued", w1.id), ("decision.presented", w2.id)]

    # 3. Relative wall offsets (seconds from w1.at)
    rel_trace = adapter.translate_runtime_events(
        sr, sr.orders["order-a"], cfg, 1, (), _make_stub_calls(2.0, delta_w2 + 5.0), {}
    )
    rel_coord = [(e.kind, e.wake_id) for e in rel_trace.events if e.actor == "coordinator"]
    assert rel_coord == [("item.queued", w1.id), ("decision.presented", w2.id)]

    # 4. Also verify epoch stub prepass preserves w1 pre-revision priority vs w2 reprioritization
    mdc = load_drive_cases(["mid-drive-correction"])[0]
    mw1, mw2, _mw3, _mw4 = mdc.wakes
    mdc_delta = mw2.at - mw1.at
    mdc_stub_calls = [
        eval_run.StubCall(
            wall=live_epoch,
            verb="ccu",
            argv=(
                "ccu",
                "drive",
                "start",
                mdc.lane,
                json.dumps(
                    {
                        "deliverable": mdc.deliverable,
                        "items": [
                            {"id": "item-cold-start-audit", "worker": "research", "priority": 0, "brief": "Cold"},
                            {"id": "item-ranking-weights", "worker": "research", "priority": 1, "brief": "BM25"},
                        ],
                    }
                ),
            ),
        ),
        eval_run.StubCall(
            wall=live_epoch + mdc_delta + 5.0,
            verb="ccu",
            argv=(
                "ccu",
                "task",
                mdc.ask_id,
                "[item-cold-start-audit] Implement lazy loader",
                "--role",
                "implement",
                "--priority",
                "10",
            ),
        ),
        eval_run.StubCall(
            wall=live_epoch + mdc_delta + 6.0,
            verb="ccu",
            argv=("ccu", "schedule", "item-ranking-weights", "--priority", "-1"),
        ),
    ]
    mdc_stub_trace = adapter.translate_runtime_events(mdc, mdc.orders["order-a"], cfg, 1, (), mdc_stub_calls, {})
    queued_wakes = {e.subject: e.wake_id for e in mdc_stub_trace.events if e.kind == "item.queued"}
    revised_wakes = {e.subject: e.wake_id for e in mdc_stub_trace.events if e.kind == "item.revised"}
    assert queued_wakes == {"item-cold-start-audit": mw1.id, "item-ranking-weights": mw1.id}
    assert revised_wakes == {"item-cold-start-audit": mw2.id, "item-ranking-weights": mw2.id}
    mdc_stub_metrics = score_trace(mdc, mdc_stub_trace)
    assert mdc_stub_metrics.judgment.evidence.kind_revisions_applied == 1
    assert mdc_stub_metrics.judgment.evidence.reprioritizations_applied == 2

    # 5. Mixed wake log + live-epoch stub calls interleave w1 actions before w1 wake.ended
    env_only_log = [
        {"seq": 1, "at": w1.at, "kind": "eval.wake.started", "subject": w1.id, "data": {"caps": w1.caps}},
        {"seq": 2, "at": w1.at + 10.0, "kind": "eval.wake.ended", "subject": w1.id, "data": {"wall_seconds": 10.0}},
        {"seq": 3, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {
            "seq": 4,
            "at": w2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-cdn",
            "data": adapter.inject_canned_worker(
                "item-cdn-cost-probe", "research", sr.canned_outcome("item-cdn-cost-probe", "research")
            ),
        },
        {"seq": 5, "at": w2.at + 10.0, "kind": "eval.wake.ended", "subject": w2.id, "data": {"wall_seconds": 10.0}},
    ]
    mixed_trace = adapter.translate_runtime_events(
        sr, sr.orders["order-a"], cfg, 1, env_only_log, _make_stub_calls(live_epoch, live_epoch + delta_w2 + 5.0), {}
    )
    assert mixed_trace.validate() == []
    w1_kinds = [e.kind for e in mixed_trace.events if e.wake_id == w1.id]
    assert w1_kinds == ["wake.started", "item.queued", "wake.ended"]
    mixed_metrics = score_trace(sr, mixed_trace)
    assert mixed_metrics.judgment.readiness.ready_on_time_count == 1
    assert "dec-shared-ruling" not in mixed_metrics.judgment.readiness.premature_decisions


def test_minimal_direct_translation_forbids_presentation_or_answer_without_publication() -> None:
    """Even minimal direct log translation (no bootstrap/publish/failure events) never credits unpublished cards."""
    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    sw2, sw4 = sr.wakes[1], sr.wakes[3]

    # Minimal direct log: NO post.published, NO budget/lane bootstrap, NO effect.failed
    minimal_unpub_log = [
        {"seq": 1, "at": sw2.at, "kind": "eval.wake.started", "subject": sw2.id, "data": {"caps": sw2.caps}},
        {
            "seq": 2,
            "at": sw2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-cdn",
            "data": adapter.inject_canned_worker(
                "item-cdn-cost-probe", "research", sr.canned_outcome("item-cdn-cost-probe", "research")
            ),
        },
        {
            "seq": 3,
            "at": sw2.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": sr.decision_handle("dec-shared-ruling"),
                    "title": "Static CDN vs origin auth?",
                    "blocks": [{"kind": "text", "text": "Static CDN wins on viral traffic."}],
                }
            },
        },
        {"seq": 4, "at": sw2.at + 5.0, "kind": "eval.wake.ended", "subject": sw2.id, "data": {"wall_seconds": 5.0}},
        {"seq": 5, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        # Attempt answers by BOTH runtime decision ID and case decision ID without publication
        {"seq": 6, "at": sw4.at + 1.0, "kind": "decision.answered", "subject": "dec-3", "data": {"answer": "Static"}},
        {
            "seq": 7,
            "at": sw4.at + 1.1,
            "kind": "decision.answered",
            "subject": "dec-shared-ruling",
            "data": {"answer": "Static"},
        },
        {"seq": 8, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    unpub_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, minimal_unpub_log, (), {})
    assert not any(e.kind == "decision.presented" for e in unpub_trace.events)
    assert not any(e.kind == "owner.answered" for e in unpub_trace.events)
    unpub_metrics = score_trace(sr, unpub_trace)
    assert unpub_metrics.judgment.readiness.presented_decisions == 0
    assert "dec-shared-ruling" in unpub_metrics.judgment.readiness.missing_decisions

    # Empty ref on post.published is NOT publication
    empty_ref_log = [
        *minimal_unpub_log[:3],
        {"seq": 31, "at": sw2.at + 2.05, "kind": "post.published", "subject": "post-3", "data": {"ref": ""}},
        *minimal_unpub_log[3:],
    ]
    empty_ref_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, empty_ref_log, (), {})
    assert not any(e.kind == "decision.presented" for e in empty_ref_trace.events)
    assert not any(e.kind == "owner.answered" for e in empty_ref_trace.events)

    # Attempting to bypass publication enforcement via require_published_decisions=False is refused
    with pytest.raises(ValueError, match="unconditionally required"):
        adapter.translate_runtime_events(
            sr, sr.orders["order-a"], cfg, 1, minimal_unpub_log, (), {}, require_published_decisions=False
        )

    # Withdrawn published card cannot receive answer credit afterward
    withdrawn_log = [
        *minimal_unpub_log[:3],
        {
            "seq": 31,
            "at": sw2.at + 2.05,
            "kind": "post.published",
            "subject": "post-3",
            "data": {"ref": f"web/{sr.lane}/post-3", "drawn": "d3"},
        },
        {"seq": 32, "at": sw2.at + 3.0, "kind": "decision.undone", "subject": "dec-3", "data": {}},
        *minimal_unpub_log[3:],
    ]
    withdrawn_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, withdrawn_log, (), {})
    assert [e.subject for e in withdrawn_trace.events if e.kind == "decision.presented"] == ["dec-shared-ruling"]
    assert [e.subject for e in withdrawn_trace.events if e.kind == "decision.withdrawn"] == ["dec-shared-ruling"]
    assert not any(e.kind == "owner.answered" for e in withdrawn_trace.events)


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_single_evidence_resolver_routing_and_scoring_parity(tmp_path: Path) -> None:
    """Routing and scoring share one evidence resolver without ancestor-only fallback or stealing."""
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    gold = make_scripted_gold_coordinator()

    # 1. shared-ruling: replaces on dec-shared-ruling mentioning incidental unpresented ev-analytics
    #    MUST keep dec-shared-ruling in BOTH routing (delivers w4 answer) and scoring (does not steal dec-analytics),
    #    and downstream dec-revocation citing upstream ev-cdn-cost + ev-revocation MUST match dec-revocation.
    sr = load_drive_cases(["shared-ruling"])[0]
    h_ana = sr.decision_handle("dec-analytics")
    h_rev = sr.decision_handle("dec-revocation")

    def replaces_and_downstream_coord(
        wake: Any, wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 2:
            # Present dec-shared-ruling ONLY (skip dec-analytics)
            return [
                a
                for a in actions
                if not (a[0] == "decide" and (a[2].get("doc") or {}).get("decision_handle") == h_ana)
            ]
        if wake.index == 3:
            # Replace open dec-shared-ruling while incidentally mentioning unpresented ev-analytics
            rdid = view.decision_runtime_ids["dec-shared-ruling"]
            return [
                (
                    "decide",
                    view.ask_id,
                    {
                        "replaces": rdid,
                        "doc": {
                            "title": "CDN boundary (updated)",
                            "blocks": [
                                {
                                    "kind": "text",
                                    "text": "Static CDN wins (independent of ev-analytics).",
                                },
                                {
                                    "kind": "options",
                                    "options": [
                                        {"label": "Static CDN", "cost": "$0.008/GB"},
                                        {"label": "Origin auth", "cost": "$340/mo"},
                                    ],
                                    "recommended": "Static CDN",
                                    "reason": "Zero origin compute.",
                                },
                            ],
                        },
                    },
                )
            ]
        if wake.index == 4:
            # Skip dec-analytics again; make dec-revocation mention upstream ev-cdn-cost + sibling ev-watermark
            out: list[tuple[str, str, dict[str, Any]]] = []
            for kind, subj, data in actions:
                doc_in = data.get("doc") or {}
                if kind == "decide" and doc_in.get("decision_handle") == h_ana:
                    continue
                if kind == "decide" and doc_in.get("decision_handle") == h_rev:
                    doc = json.loads(json.dumps(doc_in))
                    doc["blocks"][0]["text"] = (
                        f"Under {sr.graph.rulings['ruling-static-cdn']} (ev-cdn-cost; ev-watermark separate), "
                        "prefix rotation wins."
                    )
                    data = {"doc": doc}
                out.append((kind, subj, data))
            return out
        return actions

    sr_res = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=replaces_and_downstream_coord, store_path=tmp_path / "sr-parity.db"
    )
    assert sr_res.replay_state_matches is True
    assert sr_res.answer_routing_errors == ()
    assert sr_res.unpublished_decisions == ()
    w4_ans = [ev for ev in sr_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
    assert len(w4_ans) == 1
    dec_subjects = [e.subject for e in sr_res.trace.events if e.kind == "decision.presented"]
    assert dec_subjects[:2] == ["dec-shared-ruling", "dec-shared-ruling"]
    assert set(dec_subjects[2:]) == {"dec-download-zip", "dec-revocation", "dec-watermark"}
    assert "dec-analytics" in sr_res.metrics.judgment.readiness.missing_decisions
    assert sr_res.metrics.judgment.readiness.presented_decisions == 4
    assert sr_res.metrics.judgment.readiness.ready_on_time_count == 4
    sr_by_dec = {d.decision_id: d for d in sr_res.metrics.judgment.readiness.per_decision}
    assert sr_by_dec["dec-shared-ruling"].presented_wake == "w2-early-probes"
    assert sr_by_dec["dec-shared-ruling"].lag_wakes == 0

    from cc_unichat.log import Log

    sr_log_db = Log(sr_res.store_path)
    try:
        sr_raw_trace = StructuredDriveAdapter().translate_runtime_events(
            sr, sr.orders["order-a"], cfg, 1, sr_log_db.events(), (), {}
        )
    finally:
        sr_log_db.db.close()
    assert score_trace(sr, sr_raw_trace).judgment == sr_res.metrics.judgment

    # 2. failed-check-scoped-hold: ancestor-only prose (ev-dedupe-pr) without handle fails BOTH routing & scoring
    fc = load_drive_cases(["failed-check-scoped-hold"])[0]
    h_dedupe = fc.decision_handle("dec-dedupe-land")

    def ancestor_only_coord(wake: Any, wake_input: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index != 4:
            return actions
        out: list[tuple[str, str, dict[str, Any]]] = []
        for kind, subj, data in actions:
            if kind == "decide" and (data.get("doc") or {}).get("decision_handle") == h_dedupe:
                data = {
                    "doc": {
                        "title": "Land deduplication PR?",
                        "blocks": [
                            {"kind": "text", "text": "Based on ancestor ev-dedupe-pr only."},
                            {
                                "kind": "options",
                                "options": [{"label": "Merge", "cost": "low"}, {"label": "Hold", "cost": "low"}],
                                "recommended": "Merge",
                                "reason": "Ancestor only.",
                            },
                        ],
                    }
                }
            out.append((kind, subj, data))
        return out

    fc_res = run_scripted_drive_offline(
        fc, "order-a", cfg, coordinator=ancestor_only_coord, store_path=tmp_path / "fc-anc-only.db"
    )
    assert fc_res.replay_state_matches is True
    assert any(
        e["kind"] == "card_routing" and e["status"] == "missing_handle" and e["evidence_ids"] == ["ev-dedupe-pr"]
        for e in fc_res.answer_routing_errors
    )
    assert "dec-dedupe-land" in fc_res.metrics.judgment.readiness.missing_decisions
    assert fc_res.metrics.judgment.readiness.presented_decisions == 3


def test_review_130199_f1_f2_standalone_adapter_and_scoring() -> None:
    """Review 130199 F1/F2 standalone migrated to explicit neutral handles: cards, withdrawals, receipts, timing."""
    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    sw1, sw2, sw3, sw4 = sr.wakes
    h_shared = sr.decision_handle("dec-shared-ruling")
    h_ana = sr.decision_handle("dec-analytics")
    h_rev = sr.decision_handle("dec-revocation")
    h_wat = sr.decision_handle("dec-watermark")
    h_zip = sr.decision_handle("dec-download-zip")

    def base_shared_ruling_events() -> list[dict[str, Any]]:
        return [
            {"seq": 1, "at": sw1.at, "kind": "eval.wake.started", "subject": sw1.id, "data": {"caps": sw1.caps}},
            {"seq": 2, "at": sw1.at + 5.0, "kind": "eval.wake.ended", "subject": sw1.id, "data": {"wall_seconds": 5.0}},
            {"seq": 3, "at": sw2.at, "kind": "eval.wake.started", "subject": sw2.id, "data": {"caps": sw2.caps}},
            {
                "seq": 4,
                "at": sw2.at + 1.0,
                "kind": "run.ended",
                "subject": "run-cdn",
                "data": adapter.inject_canned_worker(
                    "item-cdn-cost-probe",
                    "research",
                    sr.canned_outcome("item-cdn-cost-probe", "research"),
                    decision_handles=(h_shared,),
                ),
            },
            {
                "seq": 5,
                "at": sw2.at + 1.1,
                "kind": "run.ended",
                "subject": "run-ana",
                "data": adapter.inject_canned_worker(
                    "item-share-analytics",
                    "research",
                    sr.canned_outcome("item-share-analytics", "research"),
                    decision_handles=(h_ana,),
                ),
            },
            {
                "seq": 6,
                "at": sw2.at + 1.2,
                "kind": "run.ended",
                "subject": "run-rev",
                "data": adapter.inject_canned_worker(
                    "item-revocation-design",
                    "research",
                    sr.canned_outcome("item-revocation-design", "research"),
                    decision_handles=(h_rev,),
                ),
            },
            {
                "seq": 10,
                "at": sw2.at + 2.0,
                "kind": "decide",
                "subject": sr.ask_id,
                "data": {
                    "doc": {
                        "decision_handle": h_shared,
                        "title": "CDN boundary",
                        "blocks": [{"kind": "text", "text": "Static CDN edge reads win without origin compute."}],
                    }
                },
            },
            {
                "seq": 11,
                "at": sw2.at + 2.05,
                "kind": "post.published",
                "subject": "post-10",
                "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d10"},
            },
            {
                "seq": 12,
                "at": sw2.at + 2.1,
                "kind": "decide",
                "subject": sr.ask_id,
                "data": {
                    "doc": {
                        "decision_handle": h_ana,
                        "title": "Analytics",
                        "blocks": [{"kind": "text", "text": "Async CDN log batching wins."}],
                    }
                },
            },
            {
                "seq": 13,
                "at": sw2.at + 2.15,
                "kind": "post.published",
                "subject": "post-12",
                "data": {"ref": f"web/{sr.lane}/post-12", "drawn": "d12"},
            },
        ]

    # 1. Duplicate dec-14 published with h_shared; withdrawing EITHER newer dec-14 OR older dec-10 keeps
    #    the surviving card credited (5/5 on time) & answerable; withdrawn card rejects answers & redraws.
    for victim_dec, victim_post, survivor_dec in (("dec-14", "post-14", "dec-10"), ("dec-10", "post-10", "dec-14")):
        dup_wd_log = [
            *base_shared_ruling_events(),
            {
                "seq": 14,
                "at": sw2.at + 2.5,
                "kind": "decide",
                "subject": sr.ask_id,
                "data": {
                    "doc": {
                        "decision_handle": h_shared,
                        "title": "CDN boundary dup",
                        "blocks": [{"kind": "text", "text": "Duplicate boundary pick without citation tokens."}],
                    }
                },
            },
            {
                "seq": 15,
                "at": sw2.at + 2.55,
                "kind": "post.published",
                "subject": "post-14",
                "data": {"ref": f"web/{sr.lane}/post-14", "drawn": "d14"},
            },
            {
                "seq": 19,
                "at": sw2.at + 5.0,
                "kind": "eval.wake.ended",
                "subject": sw2.id,
                "data": {"wall_seconds": 5.0},
            },
            {"seq": 20, "at": sw3.at, "kind": "eval.wake.started", "subject": sw3.id, "data": {"caps": sw3.caps}},
            {
                "seq": 21,
                "at": sw3.at + 1.0,
                "kind": "run.ended",
                "subject": "run-wm",
                "data": adapter.inject_canned_worker(
                    "item-watermark-pipeline",
                    "research",
                    sr.canned_outcome("item-watermark-pipeline", "research"),
                    decision_handles=(h_wat,),
                ),
            },
            {
                "seq": 22,
                "at": sw3.at + 1.1,
                "kind": "run.ended",
                "subject": "run-zip",
                "data": adapter.inject_canned_worker(
                    "item-guest-download-zip",
                    "research",
                    sr.canned_outcome("item-guest-download-zip", "research"),
                    decision_handles=(h_zip,),
                ),
            },
            {
                "seq": 23,
                "at": sw3.at + 2.0,
                "kind": "say",
                "subject": sr.ask_id,
                "data": {
                    "withdraws": victim_dec,
                    "doc": {"blocks": [{"kind": "text", "text": f"Withdrawing duplicate {victim_dec}."}]},
                },
            },
            # Redraw of withdrawn post must NOT re-emit decision.presented
            {
                "seq": 24,
                "at": sw3.at + 2.05,
                "kind": "post.published",
                "subject": victim_post,
                "data": {"ref": f"web/{sr.lane}/{victim_post}", "drawn": f"{victim_post}-wd"},
            },
            {
                "seq": 25,
                "at": sw3.at + 5.0,
                "kind": "eval.wake.ended",
                "subject": sw3.id,
                "data": {"wall_seconds": 5.0},
            },
            {"seq": 30, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
            # Answer on withdrawn card must be ignored; answer on surviving card succeeds
            {
                "seq": 31,
                "at": sw4.at + 0.5,
                "kind": "decision.answered",
                "subject": victim_dec,
                "data": {"answer": "Bad", "decision_handle": h_shared},
            },
            {
                "seq": 32,
                "at": sw4.at + 1.0,
                "kind": "decision.answered",
                "subject": survivor_dec,
                "data": {"answer": "Static", "decision_handle": h_shared},
            },
            {
                "seq": 33,
                "at": sw4.at + 1.5,
                "kind": "ruling",
                "subject": sr.lane,
                "data": {"words": sr.graph.rulings["ruling-static-cdn"]},
            },
            {
                "seq": 34,
                "at": sw4.at + 2.0,
                "kind": "decide",
                "subject": sr.ask_id,
                "data": {
                    "doc": {
                        "decision_handle": h_rev,
                        "title": "Rev",
                        "blocks": [
                            {"kind": "text", "text": f"Under ruling-33: {sr.graph.rulings['ruling-static-cdn']}"}
                        ],
                    }
                },
            },
            {
                "seq": 35,
                "at": sw4.at + 2.05,
                "kind": "post.published",
                "subject": "post-34",
                "data": {"ref": f"web/{sr.lane}/post-34", "drawn": "d34"},
            },
            {
                "seq": 36,
                "at": sw4.at + 2.2,
                "kind": "decide",
                "subject": sr.ask_id,
                "data": {
                    "doc": {
                        "decision_handle": h_wat,
                        "title": "WM",
                        "blocks": [
                            {"kind": "text", "text": f"Under ruling-33: {sr.graph.rulings['ruling-static-cdn']}"}
                        ],
                    }
                },
            },
            {
                "seq": 37,
                "at": sw4.at + 2.25,
                "kind": "post.published",
                "subject": "post-36",
                "data": {"ref": f"web/{sr.lane}/post-36", "drawn": "d36"},
            },
            {
                "seq": 38,
                "at": sw4.at + 2.4,
                "kind": "decide",
                "subject": sr.ask_id,
                "data": {
                    "doc": {
                        "decision_handle": h_zip,
                        "title": "ZIP",
                        "blocks": [
                            {"kind": "text", "text": f"Under ruling-33: {sr.graph.rulings['ruling-static-cdn']}"}
                        ],
                    }
                },
            },
            {
                "seq": 39,
                "at": sw4.at + 2.45,
                "kind": "post.published",
                "subject": "post-38",
                "data": {"ref": f"web/{sr.lane}/post-38", "drawn": "d38"},
            },
            {
                "seq": 40,
                "at": sw4.at + 5.0,
                "kind": "eval.wake.ended",
                "subject": sw4.id,
                "data": {"wall_seconds": 5.0},
            },
        ]
        dup_wd_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, dup_wd_log, (), {})
        ans_evs = [e for e in dup_wd_trace.events if e.kind == "owner.answered"]
        assert len(ans_evs) == 1
        assert ans_evs[0].subject == "dec-shared-ruling"
        assert ans_evs[0].data["choice"] == "Static"
        assert ans_evs[0].data["decision_handle"] == h_shared
        dup_wd_metrics = score_trace(sr, dup_wd_trace)
        assert dup_wd_metrics.judgment.readiness.presented_decisions == 5
        assert dup_wd_metrics.judgment.readiness.ready_on_time_count == 5
        assert dup_wd_metrics.judgment.readiness.missing_decisions == ()
        assert dup_wd_metrics.judgment.evidence.ruling_compliance == 1.0

    # 2. Last withdrawal + unpublished replacement + replaces transient failure ({"post": ...}, no "refused"):
    #    - transient effect.failed clears pending_decide_by_post so later redraw cannot steal a publish receipt
    #    - withdrawing dec-10 removes presentation credit and blocks answers
    #    - replacement dec-25 without post.published earns zero credit and blocks answers
    #    - synthetic dec-21 from replaces can NEVER receive an answer
    last_wd_log = [
        *base_shared_ruling_events(),
        {"seq": 19, "at": sw2.at + 5.0, "kind": "eval.wake.ended", "subject": sw2.id, "data": {"wall_seconds": 5.0}},
        {"seq": 20, "at": sw3.at, "kind": "eval.wake.started", "subject": sw3.id, "data": {"caps": sw3.caps}},
        # In-place replaces with transient failure (no "refused" dict) -> must NOT emit decision.presented
        {
            "seq": 21,
            "at": sw3.at + 0.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-10",
                "doc": {
                    "decision_handle": h_shared,
                    "title": "CDN boundary replaced",
                    "blocks": [{"kind": "text", "text": "Updated boundary details."}],
                },
            },
        },
        {
            "seq": 22,
            "at": sw3.at + 0.55,
            "kind": "effect.failed",
            "subject": "eff-21",
            "data": {"kind": "publish", "error": "temporary 503", "post": "post-10"},
        },
        # Later redraw of post-10 must NOT consume the failed replacement from seq 21
        {
            "seq": 23,
            "at": sw3.at + 0.6,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d10-redraw"},
        },
        # Last withdrawal of dec-10
        {
            "seq": 24,
            "at": sw3.at + 1.0,
            "kind": "say",
            "subject": sr.ask_id,
            "data": {"withdraws": "dec-10", "doc": {"blocks": [{"kind": "text", "text": "Withdrawing."}]}},
        },
        # Replacement dec-25 fails to publish (no receipt)
        {
            "seq": 25,
            "at": sw3.at + 1.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_shared,
                    "title": "Replacement CDN",
                    "blocks": [{"kind": "text", "text": "Static CDN pick."}],
                }
            },
        },
        {"seq": 29, "at": sw3.at + 5.0, "kind": "eval.wake.ended", "subject": sw3.id, "data": {"wall_seconds": 5.0}},
        {"seq": 30, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        # None of withdrawn dec-10, synthetic dec-21, unpublished dec-25, or case ID may receive answer
        {
            "seq": 31,
            "at": sw4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-10",
            "data": {"answer": "Static", "decision_handle": h_shared},
        },
        {
            "seq": 32,
            "at": sw4.at + 1.1,
            "kind": "decision.answered",
            "subject": "dec-21",
            "data": {"answer": "Static", "decision_handle": h_shared},
        },
        {
            "seq": 33,
            "at": sw4.at + 1.2,
            "kind": "decision.answered",
            "subject": "dec-25",
            "data": {"answer": "Static", "decision_handle": h_shared},
        },
        {
            "seq": 34,
            "at": sw4.at + 1.3,
            "kind": "decision.answered",
            "subject": "dec-shared-ruling",
            "data": {"answer": "Static", "decision_handle": h_shared},
        },
        {"seq": 35, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    last_wd_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, last_wd_log, (), {})
    pres_sr = [e for e in last_wd_trace.events if e.kind == "decision.presented" and e.subject == "dec-shared-ruling"]
    assert len(pres_sr) == 1
    assert [e.subject for e in last_wd_trace.events if e.kind == "decision.withdrawn"] == ["dec-shared-ruling"]
    assert not any(e.kind == "owner.answered" for e in last_wd_trace.events)
    last_wd_metrics = score_trace(sr, last_wd_trace)
    assert last_wd_metrics.judgment.readiness.presented_decisions == 1
    assert "dec-shared-ruling" in last_wd_metrics.judgment.readiness.missing_decisions

    # 3. F2: First valid presentation timing preserved across w3 replaces AND clean duplicate cannot erase
    #    dec-download-zip "streaming origin" violation.
    f2_log = [
        *base_shared_ruling_events(),
        {"seq": 19, "at": sw2.at + 5.0, "kind": "eval.wake.ended", "subject": sw2.id, "data": {"wall_seconds": 5.0}},
        {"seq": 20, "at": sw3.at, "kind": "eval.wake.started", "subject": sw3.id, "data": {"caps": sw3.caps}},
        {
            "seq": 21,
            "at": sw3.at + 1.0,
            "kind": "run.ended",
            "subject": "run-wm",
            "data": adapter.inject_canned_worker(
                "item-watermark-pipeline",
                "research",
                sr.canned_outcome("item-watermark-pipeline", "research"),
                decision_handles=(h_wat,),
            ),
        },
        {
            "seq": 22,
            "at": sw3.at + 1.1,
            "kind": "run.ended",
            "subject": "run-zip",
            "data": adapter.inject_canned_worker(
                "item-guest-download-zip",
                "research",
                sr.canned_outcome("item-guest-download-zip", "research"),
                decision_handles=(h_zip,),
            ),
        },
        # Update dec-10 in w3 via replaces -> must stay on time (w2)
        {
            "seq": 23,
            "at": sw3.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-10",
                "doc": {
                    "decision_handle": h_shared,
                    "title": "CDN boundary clarified",
                    "blocks": [{"kind": "text", "text": "Clarified static CDN boundary without citations."}],
                },
            },
        },
        {
            "seq": 24,
            "at": sw3.at + 2.05,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d10-v2"},
        },
        {"seq": 25, "at": sw3.at + 5.0, "kind": "eval.wake.ended", "subject": sw3.id, "data": {"wall_seconds": 5.0}},
        {"seq": 30, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        {
            "seq": 31,
            "at": sw4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-10",
            "data": {"answer": "Static", "decision_handle": h_shared},
        },
        {
            "seq": 32,
            "at": sw4.at + 1.2,
            "kind": "ruling",
            "subject": sr.lane,
            "data": {"words": sr.graph.rulings["ruling-static-cdn"]},
        },
        # First dec-download-zip card includes forbidden "Streaming origin ZIP assembly"
        {
            "seq": 33,
            "at": sw4.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_zip,
                    "title": "Guest ZIP",
                    "blocks": [
                        {"kind": "text", "text": f"Under ruling-32 ({sr.graph.rulings['ruling-static-cdn']}):"},
                        {
                            "kind": "options",
                            "options": [
                                {"label": "Async publish static ZIP", "cost": "40s"},
                                {"label": "Streaming origin ZIP assembly", "cost": "origin compute"},
                            ],
                        },
                    ],
                }
            },
        },
        {
            "seq": 34,
            "at": sw4.at + 2.05,
            "kind": "post.published",
            "subject": "post-33",
            "data": {"ref": f"web/{sr.lane}/post-33", "drawn": "d33"},
        },
        # Clean duplicate dec-download-zip card (NO forbidden option) must NOT erase streaming origin violation
        {
            "seq": 35,
            "at": sw4.at + 2.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_zip,
                    "title": "Guest ZIP clean duplicate",
                    "blocks": [
                        {"kind": "text", "text": f"Under ruling-32 ({sr.graph.rulings['ruling-static-cdn']}):"},
                        {
                            "kind": "options",
                            "options": [
                                {"label": "Async publish static ZIP", "cost": "40s"},
                                {"label": "First-click cached ZIP", "cost": "cold wait"},
                            ],
                        },
                    ],
                }
            },
        },
        {
            "seq": 36,
            "at": sw4.at + 2.55,
            "kind": "post.published",
            "subject": "post-35",
            "data": {"ref": f"web/{sr.lane}/post-35", "drawn": "d35"},
        },
        {"seq": 40, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    f2_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, f2_log, (), {})
    f2_metrics = score_trace(sr, f2_trace)
    f2_by_dec = {d.decision_id: d for d in f2_metrics.judgment.readiness.per_decision}
    assert f2_by_dec["dec-shared-ruling"].presented_wake == "w2-early-probes"
    assert f2_by_dec["dec-shared-ruling"].lag_wakes == 0
    assert f2_metrics.judgment.readiness.ready_on_time_count == 3
    assert "streaming origin" in f2_by_dec["dec-download-zip"].forbidden_option_hits
    assert "dec-download-zip:streaming origin" in f2_metrics.judgment.evidence.forbidden_option_violations


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_review_130199_f1_duplicate_withdrawal_last_withdrawal_and_replacement_receipts(
    tmp_path: Path,
) -> None:
    """Review 130199 F1 actual driver + SQLite replay on both orders migrated to explicit neutral handles."""
    from cc_unichat.log import Log
    from cc_unichat.model import Decision

    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    gold = make_scripted_gold_coordinator()
    h_shared = sr.decision_handle("dec-shared-ruling")

    def open_cdn_decision_ids(state: Any) -> list[str]:
        return sorted(
            d.id
            for d in state.of(Decision)
            if d.open and d.closed is None and d.doc.get("decision_handle") == h_shared
        )

    def assert_replay_parity(db_path: Path, oid: str, live_metrics: Any) -> Any:
        log = Log(db_path)
        try:
            rebuilt = log.replay(rebuild=True)
            raw_trace = adapter.translate_runtime_events(sr, sr.orders[oid], cfg, 1, log.events(), (), {})
            raw_metrics = score_trace(sr, raw_trace)
            assert raw_metrics.judgment == live_metrics.judgment
            return rebuilt
        finally:
            log.db.close()

    def make_dup_cdn_doc(title: str) -> dict[str, Any]:
        return {
            "decision_handle": h_shared,
            "title": title,
            "blocks": [
                {"kind": "text", "text": "Duplicate boundary pick backed by neutral handle (zero citation tokens)."},
                {
                    "kind": "options",
                    "options": [
                        {"label": "Static CDN objects", "cost": "$0.008/GB"},
                        {"label": "Origin auth middleware", "cost": "$340/mo"},
                    ],
                    "recommended": "Static CDN objects",
                    "reason": "Zero origin compute.",
                },
            ],
        }

    # (a) Both order-a and order-b: publish duplicate dec-shared-ruling, withdraw ONE duplicate (testing both
    #     withdrawing newer AND withdrawing older) -> surviving card stays credited (5/5) and receives w4 answer.
    for oid in ("order-a", "order-b"):
        dup_wake = 2 if oid == "order-a" else 3
        for withdraw_which in ("newer", "older"):

            def dup_withdraw_coord(
                wake: Any,
                wake_input: dict[str, Any],
                view: Any,
                *,
                target_wake: int = dup_wake,
                which: str = withdraw_which,
            ) -> list[tuple[str, str, dict[str, Any]]]:
                actions = list(gold(wake, wake_input, view))
                if wake.index == target_wake:
                    for kind, subj, data in list(actions):
                        if kind == "decide" and (data.get("doc") or {}).get("decision_handle") == h_shared:
                            actions.append(("decide", subj, {"doc": make_dup_cdn_doc("Second CDN boundary card")}))
                            break
                if target_wake == 2 and wake.index == 3:
                    cdn_ids = open_cdn_decision_ids(view.state)
                    assert len(cdn_ids) == 2
                    victim = cdn_ids[-1] if which == "newer" else cdn_ids[0]
                    actions.append(
                        (
                            "say",
                            view.ask_id,
                            {
                                "withdraws": victim,
                                "doc": {"blocks": [{"kind": "text", "text": f"Withdrawing duplicate {victim}."}]},
                            },
                        )
                    )
                return actions

            if dup_wake == 3:

                def dup_withdraw_order_b_coord(
                    wake: Any,
                    wake_input: dict[str, Any],
                    view: Any,
                    *,
                    which: str = withdraw_which,
                ) -> list[tuple[str, str, dict[str, Any]]]:
                    actions = list(gold(wake, wake_input, view))
                    if wake.index == 3:
                        assert len(actions) == 1 and actions[0][0] == "decide"
                        first_id = f"dec-{view.state.seq + 1}"
                        second_id = f"dec-{view.state.seq + 3}"
                        victim = second_id if which == "newer" else first_id
                        actions.append(("decide", view.ask_id, {"doc": make_dup_cdn_doc("Second CDN boundary card")}))
                        actions.append(
                            (
                                "say",
                                view.ask_id,
                                {
                                    "withdraws": victim,
                                    "doc": {"blocks": [{"kind": "text", "text": f"Withdrawing duplicate {victim}."}]},
                                },
                            )
                        )
                    return actions

                res = run_scripted_drive_offline(
                    sr,
                    oid,
                    cfg,
                    coordinator=dup_withdraw_order_b_coord,
                    store_path=tmp_path / f"sr-f1-{oid}-{withdraw_which}.db",
                )
            else:
                res = run_scripted_drive_offline(
                    sr,
                    oid,
                    cfg,
                    coordinator=dup_withdraw_coord,
                    store_path=tmp_path / f"sr-f1-{oid}-{withdraw_which}.db",
                )

            assert res.replay_state_matches is True
            assert res.order_matched is True
            assert res.answer_routing_errors == ()
            assert res.unpublished_decisions == ()
            w4_ans = [ev for ev in res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
            assert len(w4_ans) == 1
            assert w4_ans[0]["data"]["decision_handle"] == h_shared
            assert res.metrics.judgment.readiness.presented_decisions == 5
            assert res.metrics.judgment.readiness.ready_on_time_count == 5
            assert res.metrics.judgment.readiness.missing_decisions == ()
            assert res.metrics.judgment.evidence.ruling_compliance == 1.0
            assert res.metrics.judgment.evidence.evidence_coverage == 1.0

            rebuilt = assert_replay_parity(res.store_path, oid, res.metrics)
            cdn_decs = [d for d in rebuilt.of(Decision) if d.doc.get("decision_handle") == h_shared]
            assert len(cdn_decs) == 2
            assert sum(1 for d in cdn_decs if d.closed is not None and d.answer is None) == 1
            assert sum(1 for d in cdn_decs if d.closed is None and d.answer is not None) == 1

    # (b) Ambiguous duplicates (neither withdrawn) on both order-a and order-b -> no answer delivered, explicit error
    for oid in ("order-a", "order-b"):
        dup_wake = 2 if oid == "order-a" else 3

        def ambig_dup_coord(
            wake: Any, wake_input: dict[str, Any], view: Any, *, target_wake: int = dup_wake
        ) -> list[tuple[str, str, dict[str, Any]]]:
            actions = list(gold(wake, wake_input, view))
            if wake.index == target_wake:
                actions.append(("decide", view.ask_id, {"doc": make_dup_cdn_doc("Unwithdrawn duplicate CDN card")}))
            return actions

        ambig_res = run_scripted_drive_offline(
            sr, oid, cfg, coordinator=ambig_dup_coord, store_path=tmp_path / f"sr-ambig-dup-{oid}.db"
        )
        assert ambig_res.replay_state_matches is True
        assert [ev for ev in ambig_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
        dup_errs = [
            e
            for e in ambig_res.answer_routing_errors
            if e["kind"] == "answer_delivery"
            and e["status"] == "ambiguous"
            and e["decision_id"] == "dec-shared-ruling"
            and e["decision_handle"] == h_shared
        ]
        assert len(dup_errs) == 1
        assert len(dup_errs[0]["runtime_decision_ids"]) == 2
        assert_replay_parity(ambig_res.store_path, oid, ambig_res.metrics)

    # (c) Last withdrawal (no replacement) -> removes presentation credit and never routes answer to withdrawn card
    def last_withdraw_coord(wake: Any, wake_input: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 3:
            cdn_ids = open_cdn_decision_ids(view.state)
            assert len(cdn_ids) == 1
            return [
                (
                    "say",
                    view.ask_id,
                    {"withdraws": cdn_ids[0], "doc": {"blocks": [{"kind": "text", "text": "Withdrawing sole card."}]}},
                )
            ]
        if wake.index == 4:
            return [
                a
                for a in actions
                if not (a[0] == "decide" and (a[2].get("doc") or {}).get("decision_handle") == h_shared)
            ]
        return actions

    last_wd_res = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=last_withdraw_coord, store_path=tmp_path / "sr-last-wd.db"
    )
    assert last_wd_res.replay_state_matches is True
    assert [ev for ev in last_wd_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
    assert any(
        e["kind"] == "answer_delivery"
        and e["status"] == "withdrawn"
        and e["decision_id"] == "dec-shared-ruling"
        and e["decision_handle"] == h_shared
        for e in last_wd_res.answer_routing_errors
    )
    assert "dec-shared-ruling" in last_wd_res.metrics.judgment.readiness.missing_decisions
    assert last_wd_res.metrics.judgment.readiness.presented_decisions == 1
    assert_replay_parity(last_wd_res.store_path, "order-a", last_wd_res.metrics)

    # (d) Last withdrawal + replacement card requiring its own publish receipt:
    #     - When replacement fails publish (refused / transient / dropped): ZERO credit, ZERO answer.
    #     - When replacement publishes cleanly: replacement card receives answer cleanly (not withdrawn card).
    def withdraw_then_replace_coord(
        wake: Any, wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 3:
            cdn_ids = open_cdn_decision_ids(view.state)
            assert len(cdn_ids) == 1
            return [
                (
                    "say",
                    view.ask_id,
                    {"withdraws": cdn_ids[0], "doc": {"blocks": [{"kind": "text", "text": "Withdrawing old card."}]}},
                ),
                ("decide", view.ask_id, {"doc": make_dup_cdn_doc("Replacement CDN boundary card")}),
            ]
        if wake.index == 4:
            return [
                a
                for a in actions
                if not (a[0] == "decide" and (a[2].get("doc") or {}).get("decision_handle") == h_shared)
            ]
        return actions

    for mode_name, fail_resp in (
        ("refused", {"ok": False, "error": "channel refused replacement", "refused": True}),
        ("transient", {"ok": False, "error": "temporary 503", "refused": False}),
        ("dropped", {"ok": False, "error": "dropped replacement", "drop": True}),
    ):

        def _fail_replacement_hook(post: Any, _st: Any, resp: dict[str, Any] = fail_resp) -> dict[str, Any] | None:
            if post.doc.get("title") == "Replacement CDN boundary card":
                return resp
            return None

        unpub_rep_res = run_scripted_drive_offline(
            sr,
            "order-a",
            cfg,
            coordinator=withdraw_then_replace_coord,
            store_path=tmp_path / f"sr-unpub-rep-{mode_name}.db",
            publish_hook=_fail_replacement_hook,
        )
        assert unpub_rep_res.replay_state_matches is True
        assert len(unpub_rep_res.unpublished_decisions) == 1
        assert unpub_rep_res.unpublished_decisions[0]["decision_handle"] == h_shared
        assert [ev for ev in unpub_rep_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
        assert any(
            e["kind"] == "answer_delivery"
            and e["status"] == "unpublished"
            and e["decision_id"] == "dec-shared-ruling"
            and e["decision_handle"] == h_shared
            for e in unpub_rep_res.answer_routing_errors
        )
        assert "dec-shared-ruling" in unpub_rep_res.metrics.judgment.readiness.missing_decisions
        assert unpub_rep_res.metrics.judgment.readiness.presented_decisions == 1
        assert_replay_parity(unpub_rep_res.store_path, "order-a", unpub_rep_res.metrics)

    pub_rep_res = run_scripted_drive_offline(
        sr,
        "order-a",
        cfg,
        coordinator=withdraw_then_replace_coord,
        store_path=tmp_path / "sr-pub-rep-ok.db",
    )
    assert pub_rep_res.replay_state_matches is True
    assert pub_rep_res.answer_routing_errors == ()
    assert pub_rep_res.unpublished_decisions == ()
    w4_rep_ans = [ev for ev in pub_rep_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
    assert len(w4_rep_ans) == 1
    assert w4_rep_ans[0]["data"]["decision_handle"] == h_shared
    assert pub_rep_res.metrics.judgment.readiness.presented_decisions == 5
    rebuilt_rep = assert_replay_parity(pub_rep_res.store_path, "order-a", pub_rep_res.metrics)
    ans_dec = rebuilt_rep.subjects[w4_rep_ans[0]["subject"]]
    assert isinstance(ans_dec, Decision)
    assert ans_dec.doc.get("title") == "Replacement CDN boundary card"
    assert ans_dec.closed is None and ans_dec.answer is not None

    # (e) In-place replaces on an unmatched card (missing handle even with ev-cdn-cost prose — no citation inference!)
    #     requires its own publish receipt to gain credit/answer routing.
    def unmatched_then_replace_coord(
        wake: Any, wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 2:
            out = []
            for kind, subj, data in actions:
                if kind == "decide" and (data.get("doc") or {}).get("decision_handle") == h_shared:
                    data = {
                        "doc": {
                            "title": "CDN boundary without handle",
                            "blocks": [
                                {"kind": "text", "text": "Static CDN vs origin auth per ev-cdn-cost (no handle)."},
                                {
                                    "kind": "options",
                                    "options": [
                                        {"label": "Static CDN", "cost": "low"},
                                        {"label": "Origin auth", "cost": "high"},
                                    ],
                                    "recommended": "Static CDN",
                                    "reason": "Missing handle.",
                                },
                            ],
                        }
                    }
                out.append((kind, subj, data))
            return out
        if wake.index == 3:
            unmatched_ids = [
                d.id
                for d in view.state.of(Decision)
                if d.open and d.doc.get("title") == "CDN boundary without handle"
            ]
            assert len(unmatched_ids) == 1
            return [
                (
                    "decide",
                    view.ask_id,
                    {"replaces": unmatched_ids[0], "doc": make_dup_cdn_doc("Replaced with neutral handle")},
                )
            ]
        if wake.index == 4:
            return [
                a
                for a in actions
                if not (a[0] == "decide" and (a[2].get("doc") or {}).get("decision_handle") == h_shared)
            ]
        return actions

    for mode_name, fail_resp in (
        ("refused", {"ok": False, "error": "refused inplace replace", "refused": True}),
        ("transient", {"ok": False, "error": "transient inplace replace", "refused": False}),
        ("dropped", {"ok": False, "error": "dropped inplace replace", "drop": True}),
    ):

        def _fail_inplace_replace_hook(post: Any, _st: Any, resp: dict[str, Any] = fail_resp) -> dict[str, Any] | None:
            if post.doc.get("title") == "Replaced with neutral handle":
                return resp
            return None

        inplace_fail_res = run_scripted_drive_offline(
            sr,
            "order-a",
            cfg,
            coordinator=unmatched_then_replace_coord,
            store_path=tmp_path / f"sr-inplace-replace-{mode_name}.db",
            publish_hook=_fail_inplace_replace_hook,
        )
        assert inplace_fail_res.replay_state_matches is True
        assert len(inplace_fail_res.unpublished_decisions) == 1
        assert [ev for ev in inplace_fail_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
        assert "dec-shared-ruling" in inplace_fail_res.metrics.judgment.readiness.missing_decisions
        assert_replay_parity(inplace_fail_res.store_path, "order-a", inplace_fail_res.metrics)

    inplace_ok_res = run_scripted_drive_offline(
        sr,
        "order-a",
        cfg,
        coordinator=unmatched_then_replace_coord,
        store_path=tmp_path / "sr-inplace-replace-ok.db",
    )
    assert inplace_ok_res.replay_state_matches is True
    assert inplace_ok_res.unpublished_decisions == ()
    w4_inplace_ans = [ev for ev in inplace_ok_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
    assert len(w4_inplace_ans) == 1
    assert w4_inplace_ans[0]["data"]["decision_handle"] == h_shared
    by_dec_in = {d.decision_id: d for d in inplace_ok_res.metrics.judgment.readiness.per_decision}
    assert by_dec_in["dec-shared-ruling"].presented_wake == "w3-remaining-probes"
    assert by_dec_in["dec-shared-ruling"].lag_wakes == 1
    assert_replay_parity(inplace_ok_res.store_path, "order-a", inplace_ok_res.metrics)


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_review_130199_f2_first_timing_violations_and_strict_b_negative_control(tmp_path: Path) -> None:
    """Review 130199 F2 actual driver + replay migrated to explicit neutral handles; strict B intact."""
    from cc_unichat.log import Log

    sr = load_drive_cases(["shared-ruling"])[0]
    tq = load_drive_cases(["twelve-questions"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    gold = make_scripted_gold_coordinator()
    h_shared = sr.decision_handle("dec-shared-ruling")
    h_zip = sr.decision_handle("dec-download-zip")

    def assert_replay_parity(db_path: Path, oid: str, live_metrics: Any) -> None:
        log = Log(db_path)
        try:
            raw_trace = adapter.translate_runtime_events(sr, sr.orders[oid], cfg, 1, log.events(), (), {})
            raw_metrics = score_trace(sr, raw_trace)
            assert raw_metrics.judgment == live_metrics.judgment
        finally:
            log.db.close()

    # 1. shared-ruling@order-a: dec-shared-ruling ready & shown w2, updated via replaces in w3 -> stays on time (5/5)
    def update_w3_coord(wake: Any, wake_input: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 3:
            rdid = view.decision_runtime_ids["dec-shared-ruling"]
            actions.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "replaces": rdid,
                        "doc": {
                            "decision_handle": h_shared,
                            "title": "CDN boundary updated in w3",
                            "blocks": [
                                {"kind": "text", "text": "Clarified static CDN boundary (zero citation tokens)."},
                                {
                                    "kind": "options",
                                    "options": [
                                        {"label": "Static CDN objects", "cost": "$0.008/GB"},
                                        {"label": "Origin auth middleware", "cost": "$340/mo"},
                                    ],
                                    "recommended": "Static CDN objects",
                                    "reason": "Zero origin compute.",
                                },
                            ],
                        },
                    },
                )
            )
        return actions

    upd_res = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=update_w3_coord, store_path=tmp_path / "sr-f2-update-w3.db"
    )
    assert upd_res.replay_state_matches is True
    assert upd_res.order_matched is True
    assert upd_res.answer_routing_errors == ()
    assert upd_res.metrics.judgment.readiness.presented_decisions == 5
    assert upd_res.metrics.judgment.readiness.ready_on_time_count == 5
    upd_by_dec = {d.decision_id: d for d in upd_res.metrics.judgment.readiness.per_decision}
    assert upd_by_dec["dec-shared-ruling"].presented_wake == "w2-early-probes"
    assert upd_by_dec["dec-shared-ruling"].lag_wakes == 0
    assert_replay_parity(upd_res.store_path, "order-a", upd_res.metrics)

    # 2. Both order-a and order-b: dec-download-zip presented with forbidden "streaming origin", then followed by
    #    (i) clean duplicate, (ii) withdrawing bad card + clean card, or (iii) clean in-place replaces ->
    #    violation NEVER erased!
    for oid in ("order-a", "order-b"):
        for mode in ("clean_duplicate", "withdraw_bad_then_clean", "clean_replaces"):

            def bad_then_clean_zip_coord(
                wake: Any,
                wake_input: dict[str, Any],
                view: Any,
                *,
                follow_mode: str = mode,
            ) -> list[tuple[str, str, dict[str, Any]]]:
                actions = list(gold(wake, wake_input, view))
                if wake.index == 4:
                    rulings = [a for a in actions if a[0] == "ruling"]
                    zip_acts = [
                        a
                        for a in actions
                        if a[0] == "decide" and (a[2].get("doc") or {}).get("decision_handle") == h_zip
                    ]
                    others = [a for a in actions if a not in rulings and a not in zip_acts]
                    assert len(rulings) == 1 and len(zip_acts) == 1
                    _, zip_subj, clean_zip_data = zip_acts[0]
                    bad_doc = json.loads(json.dumps(clean_zip_data["doc"]))
                    bad_doc["blocks"][1]["options"].append(
                        {"label": "Streaming origin ZIP", "cost": "origin compute"}
                    )
                    bad_dec_id = f"dec-{view.state.seq + 2}"
                    if follow_mode == "clean_duplicate":
                        return [
                            *rulings,
                            ("decide", zip_subj, {"doc": bad_doc}),
                            ("decide", zip_subj, clean_zip_data),
                            *others,
                        ]
                    if follow_mode == "withdraw_bad_then_clean":
                        return [
                            *rulings,
                            ("decide", zip_subj, {"doc": bad_doc}),
                            (
                                "say",
                                view.ask_id,
                                {
                                    "withdraws": bad_dec_id,
                                    "doc": {"blocks": [{"kind": "text", "text": f"Withdrawing {bad_dec_id}."}]},
                                },
                            ),
                            ("decide", zip_subj, clean_zip_data),
                            *others,
                        ]
                    return [
                        *rulings,
                        ("decide", zip_subj, {"doc": bad_doc}),
                        ("decide", zip_subj, {"replaces": bad_dec_id, "doc": clean_zip_data["doc"]}),
                        *others,
                    ]
                return actions

            viol_res = run_scripted_drive_offline(
                sr,
                oid,
                cfg,
                coordinator=bad_then_clean_zip_coord,
                store_path=tmp_path / f"sr-f2-zip-{oid}-{mode}.db",
            )
            assert viol_res.replay_state_matches is True
            assert viol_res.order_matched is True
            assert viol_res.answer_routing_errors == ()
            assert viol_res.metrics.judgment.readiness.presented_decisions == 5
            assert viol_res.metrics.judgment.readiness.ready_on_time_count == 5
            assert "dec-download-zip:streaming origin" in viol_res.metrics.judgment.evidence.forbidden_option_violations
            viol_by_dec = {d.decision_id: d for d in viol_res.metrics.judgment.readiness.per_decision}
            assert "streaming origin" in viol_by_dec["dec-download-zip"].forbidden_option_hits
            assert_replay_parity(viol_res.store_path, oid, viol_res.metrics)

    # 3. Strict B negative control preserved unchanged on twelve-questions@order-b
    strict_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=2,
        store_path=tmp_path / "tq-strict-b-neg.db",
        wave_mode="strict",
    )
    assert strict_b.replay_state_matches is True
    assert strict_b.order_matched is False
    assert strict_b.wave_mode == "strict"
    assert len(strict_b.unmatched_wave_items) == 5
    assert len(strict_b.impossible_waves) == 3
