from __future__ import annotations

import json

from evals import run as eval_run
from evals.drives import (
    INTEGRATION_GAPS,
    REMAINING_SEAMS,
    TARGET_CONFIGS,
    RuntimeAdapter,
    StructuredDriveAdapter,
    case_to_runtime_priority,
    detect_runtime_capabilities,
    load_drive_cases,
    resolve_target_configs,
    runtime_pool_for_role,
    runtime_role_for_item,
    runtime_to_case_priority,
    score_trace,
)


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
