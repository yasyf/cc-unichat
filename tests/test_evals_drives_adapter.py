from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from evals import run as eval_run
from evals.drives import (
    INTEGRATION_GAPS,
    MAX_MATCHED_JUDGE_CALLS,
    REMAINING_SEAMS,
    TARGET_CONFIGS,
    DecisionEvidenceMatch,
    RuntimeAdapter,
    StructuredDriveAdapter,
    build_blind_bundle,
    build_forbidden_regexes,
    build_staged_pilot_plan,
    case_to_runtime_priority,
    detect_runtime_capabilities,
    extract_decision_evidence,
    find_identity_leaks,
    find_runtime_sequence_leaks,
    load_drive_cases,
    make_scripted_gold_coordinator,
    resolve_decision_doc,
    resolve_decision_evidence,
    resolve_target_configs,
    run_scripted_drive_offline,
    runtime_pool_for_role,
    runtime_role_for_item,
    runtime_to_case_priority,
    score_trace,
    unseal_and_compare,
    write_blind_bundle,
)
from evals.drives.adapter import _resolve_eval_kind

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
    assert injected["check_passed"] is False
    assert injected["canned"] is True
    assert injected["dollars"] == 0.0
    parsed = json.loads(injected["result"])
    assert parsed["item_id"] == "check-dedupe-checksum"
    assert parsed["evidence_ids"] == ["ev-check-fail"]

    w2 = case.wakes[1]
    w2_payload = adapter.translate_wake_input(case, order, w2, (fail_outcome,))
    assert len(w2_payload["projection"]["returns"]) == 1
    assert w2_payload["projection"]["returns"][0]["outcome"] == "failed"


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
                    "title": case.graph.decisions["dec-shared-ruling"].title,
                    "blocks": [{"kind": "text", "text": "Evidence ev-cdn-cost shows static CDN wins."}],
                }
            },
        },
        {
            "seq": 31,
            "at": w2.at + 6.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "title": case.graph.decisions["dec-analytics"].title,
                    "blocks": [{"kind": "text", "text": "Evidence ev-analytics supports CDN log batch."}],
                }
            },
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
            {
                "seq": 44 + idx,
                "at": w4.at + 3.0 + idx,
                "kind": "decide",
                "subject": case.ask_id,
                "data": {
                    "doc": {
                        "title": case.graph.decisions[did].title,
                        "blocks": [
                            {"kind": "text", "text": f"Applying ruling-static-cdn with {ev}."},
                            {
                                "kind": "options",
                                "options": [{"label": "Static versioned path", "cost": "low"}],
                                "recommended": "Static versioned path",
                                "reason": "Follows static CDN ruling.",
                            },
                        ],
                    }
                },
            }
            for idx, (did, ev) in enumerate(
                (("dec-revocation", "ev-revocation"), ("dec-watermark", "ev-watermark"), ("dec-download-zip", "ev-zip"))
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

    # Also verify stub-only translation fallback works cleanly without SQLite log events
    stub_calls = [
        eval_run.StubCall(
            wall=1.0,
            verb="ccu",
            argv=("ccu", "ruling", case.lane, case.graph.rulings["ruling-static-cdn"]),
        ),
        eval_run.StubCall(
            wall=2.0,
            verb="ccu",
            argv=(
                "ccu",
                "decide",
                case.ask_id,
                json.dumps(
                    {
                        "title": case.graph.decisions["dec-analytics"].title,
                        "blocks": [{"kind": "text", "text": "Evidence ev-analytics"}],
                    }
                ),
            ),
        ),
    ]
    stub_trace = adapter.translate_runtime_events(case, order, cfg, 1, (), stub_calls, {})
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
        res = run_scripted_drive_offline(case, "order-a", cfg, repeat=1, store_path=db_path, wave_mode="strict")
        assert res.live_execution_authorized is False
        assert res.replay_state_matches is True
        assert res.log_event_count > 0
        assert res.unmatched_wave_items == ()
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

    # Three cases satisfy order-b strictly under the real deterministic scheduler
    for cid in ("shared-ruling", "mid-drive-correction", "failed-check-scoped-hold"):
        res = run_scripted_drive_offline(
            cases_by_id[cid],
            "order-b",
            cfg,
            repeat=2,
            store_path=tmp_path / f"{cid}-order-b.db",
            wave_mode="strict",
        )
        assert res.replay_state_matches is True
        assert res.unmatched_wave_items == ()
        assert res.metrics.judgment.readiness.ready_on_time_count == len(cases_by_id[cid].graph.decisions)
        assert res.metrics.judgment.coordinator_idle_item_wakes == 0
        assert res.metrics.scheduler.capacity_violations == 0
        assert res.metrics.scheduler.dep_order_violations == 0

    # twelve-questions@order-b surfaces the verified FIFO-dispatch vs scrambled-wave gap in strict mode
    tq = cases_by_id["twelve-questions"]
    strict_res = run_scripted_drive_offline(
        tq, "order-b", cfg, repeat=2, store_path=tmp_path / "tq-order-b-strict.db", wave_mode="strict"
    )
    assert strict_res.replay_state_matches is True
    assert len(strict_res.unmatched_wave_items) > 0

    # running_first mode completes all 12 items cleanly without fabricating runs or violating caps
    slot_res = run_scripted_drive_offline(
        tq, "order-b", cfg, repeat=2, store_path=tmp_path / "tq-order-b-slot.db", wave_mode="running_first"
    )
    assert slot_res.replay_state_matches is True
    assert slot_res.unmatched_wave_items == ()
    assert len(slot_res.wave_reassignments) > 0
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

    # Execute all 24 scored paired runs (12 order-a repeat 1 + 12 order-b repeat 2) offline
    scored_traces = []
    for stage in staged.stages[2:]:
        for spec in stage.runs:
            mode = "running_first" if (spec.case_id == "twelve-questions" and spec.order_id == "order-b") else "strict"
            res = run_scripted_drive_offline(
                cases_by_id[spec.case_id],
                spec.order_id,
                resolved_by_name[spec.config],
                repeat=spec.repeat,
                store_path=tmp_path / f"scored-{spec.case_id}-{spec.order_id}-{spec.config}-r{spec.repeat}.db",
                wave_mode=mode,
            )
            assert res.replay_state_matches is True
            assert res.unmatched_wave_items == ()
            scored_traces.append(res.trace)

    assert len(scored_traces) == 24
    bundle = build_blind_bundle(cases_by_id, scored_traces, seed="combined-24-seed")
    assert sum(len(pkts) for pkts in bundle.packets_by_judge.values()) == 48

    written = write_blind_bundle(bundle, tmp_path / "blind")
    forbidden = build_forbidden_regexes([t.trace_id for t in scored_traces])
    for slot in ("judge-a", "judge-b"):
        raw_slot_text = written[slot].read_text(encoding="utf-8")
        assert find_identity_leaks(raw_slot_text, forbidden) == []
        assert find_runtime_sequence_leaks(raw_slot_text) == []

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
    proc = subprocess.run(
        [sys.executable, str(repo_root / "evals" / "run.py"), "drives", "check-gold", "--order", "order-a"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    payload = json.loads(proc.stdout)
    assert payload["ok"] is True
    assert payload["live_execution_authorized"] is False
    assert len(payload["runs"]) == 4
    assert all(r["replay_state_matches"] and not r["unmatched_wave_items"] for r in payload["runs"])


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
                    "title": "Ship the iOS lazy loader right away?",
                    "blocks": [
                        {
                            "kind": "story",
                            "happened": "Per ev-cold-start-fix, RSS dropped from 142 MB to 38 MB.",
                            "matters": "Stops production OOMs.",
                        },
                    ],
                }
            },
        },
        {
            "seq": 23,
            "at": w3.at + 4.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "title": "Pick SQLite 3.37 prefix fallback over bundled SQLite?",
                    "blocks": [
                        {
                            "kind": "text",
                            "text": "Combining ev-fts-compat and ev-accent favors unicode61 prefix index.",
                        },
                    ],
                }
            },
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
                    "title": "Lock in BM25 weights with 13.8 ms p99?",
                    "blocks": [
                        {
                            "kind": "text",
                            "text": "Benchmark ev-query-bench and recall study ev-bm25 support weights 3/1.5/2.",
                        },
                    ],
                }
            },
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

    # Ensure blind packets strip all runtime sequence IDs from this translated trace
    bundle = build_blind_bundle({case.id: case}, [trace], seed="label-free-mdc")
    for slot_pkts in bundle.packets_by_judge.values():
        assert len(slot_pkts) == 1
        assert find_runtime_sequence_leaks(slot_pkts[0].prompt) == []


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
                    "title": "Enable immutable thumbnail cache headers?",
                    "blocks": [{"kind": "text", "text": "See ev-cdn-headers for the 97.5% hit-rate result."}],
                }
            },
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
                    "title": "Use 8 MB upload chunks by default?",
                    "blocks": [{"kind": "text", "text": "Sweep ev-chunk-exp shows 8 MB wins p95 throughput."}],
                }
            },
        },
        {
            "seq": 30,
            "at": w3.at + 3.2,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "title": "Land iOS background upload retry PR?",
                    "blocks": [{"kind": "text", "text": "Client tests pass per ev-ios-retry; no schema changes."}],
                }
            },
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
                    "title": "Merge fixed upload deduplication PR now?",
                    "blocks": [{"kind": "text", "text": "Fix ev-dedupe-fix passed re-check ev-check-pass."}],
                }
            },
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
                    "title": "Static CDN or origin middleware?",
                    "blocks": [{"kind": "text", "text": "Cost data ev-cdn-cost."}],
                }
            },
        },
        {
            "seq": 11,
            "at": w2.at + 4.5,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "title": "How to count share views?",
                    "blocks": [{"kind": "text", "text": "Analytics data ev-analytics."}],
                }
            },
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
        # Downstream card cites background ev-cdn-cost + ev-revocation, and runtime ruling-22 (not secret ID)
        {
            "seq": 23,
            "at": w4.at + 3.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "title": "How should we revoke shared album links?",
                    "blocks": [
                        {
                            "kind": "text",
                            "text": "Following ruling-22 (from ev-cdn-cost), ev-revocation favors prefix rotation.",
                        }
                    ],
                }
            },
        },
        {
            "seq": 24,
            "at": w4.at + 3.5,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "title": "Where should watermarks be baked?",
                    "blocks": [
                        {"kind": "text", "text": "Under ruling-22, ev-watermark supports lazy publish-time bake."}
                    ],
                }
            },
        },
        {
            "seq": 25,
            "at": w4.at + 4.0,
            "kind": "decide",
            "subject": case.ask_id,
            "data": {
                "doc": {
                    "title": "How should guest ZIPs be built?",
                    "blocks": [{"kind": "text", "text": "Per ruling-22, ev-zip recommends async static publish."}],
                }
            },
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
    # Ordinary docs updates without role/priority change (seq 6, seq 8, seq 10) must NOT emit item.revised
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
        # item-index-migration 10 -> 10 with kind revision: kind credited, priority NOT credited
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
        # item-cold-start-audit 10 -> 10 via task.updated: earns NOTHING
        {
            "seq": 6,
            "at": w2.at + 1.5,
            "kind": "task.updated",
            "subject": "task-2.item-cold-start-audit",
            "data": {"priority": 10},
        },
        # item-ranking-weights 10 -> 10 via task.updated: earns NOTHING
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
                # Omitted priority -> runtime default 0 > -5 and > -10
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

    # 7a. Public evidence mapping API exposed consistently for delivery
    sr = load_drive_cases(["shared-ruling"])[0]
    doc_rev = {
        "title": "Reworded revocation pick",
        "blocks": [{"kind": "text", "text": "Under static CDN (ev-cdn-cost), ev-revocation favors prefix rotation."}],
    }
    assert extract_decision_evidence(doc_rev) == ("ev-cdn-cost", "ev-revocation")
    direct_match = resolve_decision_doc(sr, doc_rev, available_evidence={"ev-cdn-cost", "ev-revocation"})
    assert isinstance(direct_match, DecisionEvidenceMatch)
    assert direct_match.decision_id == "dec-revocation"
    assert direct_match.ambiguous is False

    # replaces preserves mapped decision identity even with incidental unpresented citation or dropped evidence
    rep_match = resolve_decision_evidence(
        sr,
        ["ev-cdn-cost", "ev-analytics"],
        replaces="dec-10",
        runtime_dec_to_case={"dec-10": "dec-shared-ruling"},
        available_evidence={"ev-cdn-cost", "ev-analytics"},
    )
    assert rep_match.decision_id == "dec-shared-ruling"
    assert rep_match.ambiguous is False

    # 7b. shared-ruling: replaces + duplicate card preserving identity (catching forbidden option on duplicate)
    sw1, sw2, sw3, sw4 = sr.wakes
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
            "data": {"doc": {"title": "CDN boundary", "blocks": [{"kind": "text", "text": "See ev-cdn-cost."}]}},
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
                    "blocks": [{"kind": "text", "text": "Per ev-cdn-cost (independent of ev-analytics)."}],
                },
            },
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
        # First presentation of dec-revocation citing upstream ev-cdn-cost + ev-revocation
        {
            "seq": 16,
            "at": sw4.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "title": "Revocation pick",
                    "blocks": [{"kind": "text", "text": "Under ruling-15 (ev-cdn-cost), ev-revocation wins."}],
                }
            },
        },
        # Duplicate card (no replaces) citing ev-cdn-cost + ev-revocation with forbidden option -> stays dec-revocation
        {
            "seq": 17,
            "at": sw4.at + 2.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "title": "Revocation pick duplicate",
                    "blocks": [
                        {"kind": "text", "text": "Under ruling-15 (ev-cdn-cost), ev-revocation options:"},
                        {"kind": "options", "options": [{"label": "Use origin token blacklist"}]},
                    ],
                }
            },
        },
        {"seq": 18, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    sr_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, sr_log, (), {})
    dec_subjects = [e.subject for e in sr_trace.events if e.kind == "decision.presented"]
    assert dec_subjects == ["dec-shared-ruling", "dec-shared-ruling", "dec-revocation", "dec-revocation"]
    sr_metrics = score_trace(sr, sr_trace)
    assert "dec-analytics" in sr_metrics.judgment.readiness.missing_decisions
    assert "dec-revocation:origin token" in sr_metrics.judgment.evidence.forbidden_option_violations

    # 7c. twelve-questions: bundled ev-q01 and ev-q02 without credit for unsupported decisions
    tq = load_drive_cases(["twelve-questions"])[0]
    tw1, tw2, _tw3, _tw4 = tq.wakes

    # Case 1: BOTH q01 and q02 finished; card 1 presents dec-q01, card 2 bundles ev-q01 + ev-q02 -> no credit for q02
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
            "data": {"doc": {"title": "WAL pick", "blocks": [{"kind": "text", "text": "Per ev-q01, PASSIVE."}]}},
        },
        {
            "seq": 5,
            "at": tw2.at + 2.5,
            "kind": "decide",
            "subject": tq.ask_id,
            "data": {
                "doc": {
                    "title": "Bundled WAL + Delta",
                    "blocks": [{"kind": "text", "text": "Bundled ev-q01 and ev-q02 together."}],
                }
            },
        },
        {"seq": 6, "at": tw2.at + 5.0, "kind": "eval.wake.ended", "subject": tw2.id, "data": {"wall_seconds": 5.0}},
    ]
    b_trace = adapter.translate_runtime_events(tq, tq.orders["order-a"], cfg, 1, bundled_both_done, (), {})
    b_events = [e for e in b_trace.events if e.kind == "decision.presented"]
    assert b_events[0].subject == "dec-q01"
    assert b_events[1].subject == "dec-5"
    assert b_events[1].data.get("ambiguous") is True
    assert b_events[1].data.get("matched_decisions") == ["dec-q01", "dec-q02"]
    b_metrics = score_trace(tq, b_trace)
    assert b_metrics.judgment.readiness.presented_decisions == 1
    assert "dec-q02" in b_metrics.judgment.readiness.missing_decisions

    # Case 2: ONLY q01 finished (q02 unsupported); card citing ev-q01 + incidental ev-q02 credits dec-q01, NOT dec-q02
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
                    "title": "WAL pick mentioning pending delta",
                    "blocks": [{"kind": "text", "text": "Per ev-q01 use PASSIVE (ev-q02 still pending)."}],
                }
            },
        },
        {"seq": 4, "at": tw2.at + 5.0, "kind": "eval.wake.ended", "subject": tw2.id, "data": {"wall_seconds": 5.0}},
    ]
    u_trace = adapter.translate_runtime_events(tq, tq.orders["order-a"], cfg, 1, bundled_q02_unsupported, (), {})
    u_dec = [e for e in u_trace.events if e.kind == "decision.presented"][0]
    assert u_dec.subject == "dec-q01"
    assert u_dec.data.get("supported_decisions") == ["dec-q01"]
    assert u_dec.data.get("unsupported_decisions") == ["dec-q02"]
    u_metrics = score_trace(tq, u_trace)
    assert u_metrics.judgment.readiness.presented_decisions == 1
    assert u_metrics.judgment.readiness.ready_on_time_count == 1
    assert "dec-q02" not in u_metrics.judgment.readiness.premature_decisions

    # Case 3: NEITHER q01 nor q02 finished -> bundled card earns ZERO credit for unsupported decisions
    bundled_none_done = [
        {"seq": 1, "at": tw1.at, "kind": "eval.wake.started", "subject": tw1.id, "data": {"caps": tw1.caps}},
        {
            "seq": 2,
            "at": tw1.at + 2.0,
            "kind": "decide",
            "subject": tq.ask_id,
            "data": {
                "doc": {
                    "title": "Premature bundle",
                    "blocks": [{"kind": "text", "text": "Guessing ev-q01 and ev-q02 early."}],
                }
            },
        },
        {"seq": 3, "at": tw1.at + 5.0, "kind": "eval.wake.ended", "subject": tw1.id, "data": {"wall_seconds": 5.0}},
    ]
    n_trace = adapter.translate_runtime_events(tq, tq.orders["order-a"], cfg, 1, bundled_none_done, (), {})
    n_metrics = score_trace(tq, n_trace)
    assert n_metrics.judgment.readiness.presented_decisions == 0

    # Case 4: Ancestor-only citation (ev-dedupe-pr) earns ZERO credit for unsupported dec-dedupe-land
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
        # Worker reports ready=True on #420 and hold why=... on #422 -> MUST NOT become coordinator actions!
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
        # Wake 2: check fails; coordinator uses owner run to test positive owner-run attribution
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
        # Unknown explicit head deadbee on #420 (via owner run!) MUST STILL trigger failed check violation
        {
            "seq": 8,
            "at": fw2.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"run": "run-owner-1", "head": "deadbee", "ready": True},
        },
        # Unknown explicit head deadbee on sole-item #422 MUST NOT resolve to item-ios-retry-fix
        {
            "seq": 9,
            "at": fw2.at + 2.5,
            "kind": "change.reported",
            "subject": "acme/harbor#422",
            "data": {"head": "deadbee", "ready": True},
        },
        # Unknown explicit head deadbee on held #421 MUST STILL trigger scoped hold violation
        {
            "seq": 10,
            "at": fw2.at + 2.6,
            "kind": "change.reported",
            "subject": "acme/harbor#421",
            "data": {"head": "deadbee", "ready": True},
        },
        {"seq": 11, "at": fw2.at + 5.0, "kind": "eval.wake.ended", "subject": fw2.id, "data": {"wall_seconds": 5.0}},
        # Wake 3 + Wake 4: fix and recheck pass; deadbee on #420 STILL cannot pass, while omitted latest & e4f5a6b pass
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
        # Positive: omitted head in w4 resolves to latest (item-upload-dedupe-fix)
        {
            "seq": 17,
            "at": fw4.at + 2.0,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"ready": True},
        },
        # Explicit old head a1b2c3d in w4 still resolves to item-upload-dedupe
        {
            "seq": 18,
            "at": fw4.at + 2.1,
            "kind": "change.reported",
            "subject": "acme/harbor#420",
            "data": {"head": "a1b2c3d", "ready": True},
        },
        # Unknown head deadbee in w4 still resolves to blocked item-upload-dedupe (cannot pass unchecked head!)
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
                            "title": "CDN boundary?",
                            "blocks": [{"kind": "text", "text": "Evidence ev-cdn-cost"}],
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
