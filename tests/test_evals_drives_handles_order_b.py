from __future__ import annotations

import json
import re
from dataclasses import replace
from pathlib import Path

import pytest

from evals.drives import (
    INPUT_DIGEST_VERSION,
    PRICED_JUDGMENTS,
    TARGET_CONFIGS,
    VALID_SELECTION_MODES,
    VALID_WAVE_MODES,
    CannedOutcome,
    CompletionOrder,
    DriveEvent,
    DriveTrace,
    OfflineSessionView,
    StructuredDriveAdapter,
    WakeStep,
    build_match_plan,
    build_staged_pilot_plan,
    case_to_runtime_priority,
    detect_runtime_capabilities,
    load_drive_cases,
    resolve_selection_mode,
    resolve_target_configs,
    run_scripted_drive_offline,
    runtime_role_for_item,
    score_trace,
)

HAS_CANDIDATE_RUNTIME = detect_runtime_capabilities().structured_drive_ready

BASELINE_V1_DIGESTS: dict[tuple[str, str], str] = {
    ("failed-check-scoped-hold", "order-a"): "f6663254a58477904948b2b30a0ece4ea636e91149f6eb5b38c4fcd97a871a64",
    ("failed-check-scoped-hold", "order-b"): "a473f721211bb1021082a436198ec1ed5df233c9a0b3d6de41de6a6e7956da59",
    ("mid-drive-correction", "order-a"): "f47b51941f8b2f05b08287c6a6caa31ab16d8c3bc68d5cc0103b607c08d21315",
    ("mid-drive-correction", "order-b"): "72b1ae429cd7b95f06229f816f55040f8d38e4f3fd51dd52c742f29ca372530e",
    ("shared-ruling", "order-a"): "a29c251e2ba11f6f72558f2b63a775e50d7c52ce70e821e13e3ecd6f1a3b7620",
    ("shared-ruling", "order-b"): "24e30485f8e123c8d087e78e3223af51fdb8e54bb1dd1e3aded381f0c27c6c06",
    ("twelve-questions", "order-a"): "854898246d60b97549ac9a1ca06706ab3d0dd17cfddf25849d97e55020e816b3",
    ("twelve-questions", "order-b"): "cc4e02af2ae900321d8d79db860d321af52cbcb952df228c8a64e514d5e3480a",
}

EXPECTED_TQ_ORDER_B_REALIZED: tuple[tuple[str, str, str], ...] = (
    ("w2-wave-one", "q03-thumbnail-cache", "research"),
    ("w2-wave-one", "q02-delta-encoding", "research"),
    ("w2-wave-one", "q01-sqlite-wal", "research"),
    ("w2-wave-one", "q04-retry-backoff", "research"),
    ("w3-wave-two", "q07-conflict-log", "research"),
    ("w3-wave-two", "q05-exif-strip", "research"),
    ("w3-wave-two", "q08-push-coalesce", "research"),
    ("w3-wave-two", "q06-hash-algo", "research"),
    ("w4-wave-three", "q12-telemetry-sample", "research"),
    ("w4-wave-three", "q09-index-fts", "research"),
    ("w4-wave-three", "q11-cursor-paging", "research"),
    ("w4-wave-three", "q10-media-transcode", "research"),
)


def _has_token(text: str, token: str) -> bool:
    return re.search(rf"(?<![a-zA-Z0-9-]){re.escape(token)}(?![a-zA-Z0-9-])", text) is not None


def test_visible_item_handles_identical_across_arms_without_leaking_future_evidence() -> None:
    cases = {c.id: c for c in load_drive_cases()}
    adapter = StructuredDriveAdapter()
    assert VALID_SELECTION_MODES == frozenset({"fixed_waves", "rank_running"})
    assert VALID_WAVE_MODES == frozenset({"order_policy", "strict", "running_first"})

    for cid, case in cases.items():
        assert case.validate() == []
        assert case.orders["order-a"].selection_mode == "fixed_waves"
        assert case.orders["order-b"].selection_mode == "rank_running"

        w1 = case.wakes[0]
        w1_handles = case.visible_item_handles(w1.id)
        for iid, item in case.graph.items.items():
            if item.active_from_wake is None:
                assert _has_token(case.initial_brief, iid), f"{cid}: initial_brief missing {iid}"
                assert iid in w1_handles
            else:
                assert not _has_token(case.initial_brief, iid), f"{cid}: initial_brief leaked future {iid}"
                assert iid not in w1_handles

        # No future evidence or ruling IDs appear in initial_brief or wake-1 visible handles
        for item in case.graph.items.values():
            for ev_id in item.evidence_ids:
                assert not _has_token(case.initial_brief, ev_id)
                assert ev_id not in w1_handles
        for rid in case.graph.rulings:
            assert not _has_token(case.initial_brief, rid)
            assert rid not in w1_handles

        # Standalone wake payload exposes identical visible_item_handles regardless of order
        for wake in case.wakes:
            wi_a = adapter.translate_wake_input(case, case.orders["order-a"], wake, ())
            wi_b = adapter.translate_wake_input(case, case.orders["order-b"], wake, ())
            assert wi_a["visible_item_handles"] == list(case.visible_item_handles(wake.id, completed_items=frozenset()))
            assert wi_b["visible_item_handles"] == wi_a["visible_item_handles"]
            assert wi_a["projection"]["brief"] == wi_b["projection"]["brief"]

    # mid-drive-correction wake 1 must not leak wake-2 revision facts
    mdc = cases["mid-drive-correction"]
    w1_mdc_text = mdc.initial_brief + "\n" + " ".join(m["text"] for m in mdc.wakes[0].owner_messages)
    for forbidden in ("3.37", "experiment", "lazy-loader", "OOM", "ev-fts-compat", "ev-cold-start-fix"):
        assert forbidden not in w1_mdc_text

    # shared-ruling wake 1 must not leak wake-4 owner ruling words
    sr = cases["shared-ruling"]
    w1_sr_text = sr.initial_brief + "\n" + " ".join(m["text"] for m in sr.wakes[0].owner_messages)
    for forbidden in ("never origin checks", "revoke via versioned URLs", "ruling-static-cdn", "ev-cdn-cost"):
        assert forbidden not in w1_sr_text

    # failed-check-scoped-hold exposes fix/recheck handles only at/after w2-check-fails when check completed
    fcsh = cases["failed-check-scoped-hold"]
    assert fcsh.visible_item_handles("w1-intake-with-hold") == (
        "check-dedupe-checksum",
        "item-cdn-headers-research",
        "item-chunk-size-exp",
        "item-ios-retry-fix",
        "item-schema-backfill",
        "item-upload-dedupe",
    )
    assert "item-dedupe-1" not in fcsh.initial_brief
    assert "item-dedupe-2" not in fcsh.initial_brief
    assert "item-dedupe-1" in fcsh.visible_item_handles("w2-check-fails")
    assert "item-dedupe-2" in fcsh.visible_item_handles("w2-check-fails")
    assert "item-dedupe-1" not in fcsh.visible_item_handles("w2-check-fails", completed_items=set())
    assert "item-dedupe-2" not in fcsh.visible_item_handles("w2-check-fails", completed_items=set())
    assert "item-dedupe-1" in fcsh.visible_item_handles(
        "w2-check-fails", completed_items={"check-dedupe-checksum"}
    )
    assert "item-dedupe-2" in fcsh.visible_item_handles(
        "w2-check-fails", completed_items={"check-dedupe-checksum"}
    )

    # Validation catches missing wake-1 handle, leaked future handle, leaked evidence, and order-a mode tampering
    missing_handle = replace(cases["twelve-questions"], initial_brief="# lane-sync ledger\nNo handles here.")
    assert any("missing visible wake-1 item handle" in err for err in missing_handle.validate())

    leaked_future = replace(fcsh, initial_brief=fcsh.initial_brief + "\n- item-dedupe-1")
    assert any("leaks future item handle 'item-dedupe-1'" in err for err in leaked_future.validate())

    leaked_ev = replace(sr, initial_brief=sr.initial_brief + "\nev-cdn-cost")
    assert any("leaks future evidence/ruling token 'ev-cdn-cost'" in err for err in leaked_ev.validate())

    bad_order_a = replace(
        cases["twelve-questions"],
        orders={
            **cases["twelve-questions"].orders,
            "order-a": replace(cases["twelve-questions"].orders["order-a"], selection_mode="rank_running"),
        },
    )
    assert any("order-a must preserve selection_mode='fixed_waves'" in err for err in bad_order_a.validate())


def test_explicit_digest_version_v3_canonical_policy_and_plan_enforcement() -> None:
    assert INPUT_DIGEST_VERSION == "v3"
    assert resolve_selection_mode("fixed_waves", "order_policy") == "fixed_waves"
    assert resolve_selection_mode("rank_running", "order_policy") == "rank_running"
    assert resolve_selection_mode("rank_running", "strict") == "fixed_waves"
    assert resolve_selection_mode("rank_running", "running_first") == "running_first"

    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    for case in cases:
        for oid in ("order-a", "order-b"):
            canon = case.canonical_input(oid)
            assert canon["digest_version"] == "v3"
            assert canon["requested_wave_mode"] == "order_policy"
            assert canon["order_selection_mode"] == ("fixed_waves" if oid == "order-a" else "rank_running")
            assert canon["effective_selection_mode"] == ("fixed_waves" if oid == "order-a" else "rank_running")
            assert canon["order_priorities"] == [
                [iid, kind] for iid, kind in case.orders[oid].priority_order(case.wake_ids())
            ]
            assert [w["visible_item_handles"] for w in canon["wakes"]] == [
                list(case.visible_item_handles(w.id)) for w in case.wakes
            ]
            # Explicit versioned canonical policy covers selection, priorities, dependencies, activation,
            # check triggers, eligibility, and handle gating, and never hashes arm-specific outcomes.
            policy = canon["canonical_policy"]
            assert policy["policy_version"] == "v3"
            assert policy["selection"]["requested_wave_mode"] == "order_policy"
            assert policy["selection"]["declared_order_selection_mode"] == canon["order_selection_mode"]
            assert policy["selection"]["effective_selection_mode"] == canon["effective_selection_mode"]
            assert policy["selection"]["frozen_running_set_at_wake_entry"] is True
            assert policy["selection"]["same_wake_dispatch_completion_allowed"] is False
            assert policy["selection"]["reject_status_ok_with_check_passed_false"] is True
            assert policy["priorities"]["effective_order_priorities"] == canon["order_priorities"]
            assert len(policy["items"]) == len(case.graph.items)
            assert len(canon["canned_workers"]) == len(case.canned_workers)
            assert "realized_order" not in canon
            assert "completion_sequence" not in canon

            for w_payload in canon["wakes"]:
                assert "completions" not in w_payload
                assert "eligibility" in w_payload
                assert "handle_gating" in w_payload
                wp = w_payload["wave_policy"]
                assert wp["delivered_results_in_hash"] is False
                if oid == "order-a":
                    assert wp["selection_semantics"] == "exact_fixed_wave"
                    assert "scheduled_completions" in wp
                    assert "target_reference_items" not in wp
                else:
                    assert wp["selection_semantics"] == "rank_running_from_frozen_wake_entry_set"
                    assert "target_reference_items" in wp
                    assert "scheduled_completions" not in wp
                    assert wp["delivered_results_determined_by"] == (
                        "frozen_wake_entry_running_set_ranked_by_effective_priorities"
                    )

            digest = case.input_digest(oid)
            assert re.fullmatch(r"v3:[0-9a-f]{64}", digest) is not None
            assert digest != BASELINE_V1_DIGESTS[(case.id, oid)]
            assert digest.removeprefix("v3:") != BASELINE_V1_DIGESTS[(case.id, oid)]

        assert case.input_digest("order-a") != case.input_digest("order-b")
        # Requested vs effective selection mode changes canonical policy and digest
        assert case.input_digest("order-b", wave_mode="order_policy") != case.input_digest(
            "order-b", wave_mode="strict"
        )
        assert case.input_digest("order-b", wave_mode="strict") != case.input_digest(
            "order-b", wave_mode="running_first"
        )
        strict_b_canon = case.canonical_input("order-b", wave_mode="strict")
        assert strict_b_canon["requested_wave_mode"] == "strict"
        assert strict_b_canon["order_selection_mode"] == "rank_running"
        assert strict_b_canon["effective_selection_mode"] == "fixed_waves"

    # Verify check triggers, activation wake, handle gating, and dependencies are encoded for failed-check-scoped-hold
    fcsh = cases_by_id["failed-check-scoped-hold"]
    fcsh_items = {row["id"]: row for row in fcsh.canonical_input("order-b")["canonical_policy"]["items"]}
    assert fcsh_items["item-dedupe-1"]["active_from_wake"] == "w2-check-fails"
    assert fcsh_items["item-dedupe-1"]["check_triggers"] == ["check-dedupe-checksum"]
    assert fcsh_items["item-dedupe-1"]["dependency_requirements"] == [
        {"id": "check-dedupe-checksum", "requirement": "check_completed_any"}
    ]
    assert fcsh_items["item-dedupe-1"]["handle_gating"] == {
        "gated": True,
        "active_from_wake": "w2-check-fails",
        "required_completed_triggers": ["check-dedupe-checksum"],
    }
    assert fcsh_items["item-dedupe-2"]["handle_gating"] == {
        "gated": True,
        "active_from_wake": "w2-check-fails",
        "required_completed_triggers": ["check-dedupe-checksum"],
    }

    plan = build_match_plan(cases, repeats=2)
    assert plan.digest_version == "v3"
    assert plan.configs == TARGET_CONFIGS == ("astra-medium", "astra-high", "carbon-xhigh", "fable-high")
    assert plan.dual_judge_calls_max == PRICED_JUDGMENTS == 64
    assert plan.live_execution_authorized is False
    assert plan.verify_matched_inputs() == []
    assert plan.verify_matched_inputs(cases=cases) == []
    assert plan.verify_priced_protocol(require_full_pilot=True) == []
    assert plan.to_dict()["digest_version"] == "v3"
    assert all(r.digest_version == "v3" and re.fullmatch(r"v3:[0-9a-f]{64}", r.input_digest) for r in plan.runs)

    staged = build_staged_pilot_plan(cases)
    assert staged.verify_staged_plan() == []
    assert staged.to_dict()["digest_version"] == "v3"

    # 1. Reject unversioned and single-run wrong-version digests
    unversioned_run = replace(plan.runs[0], input_digest="a" * 64)
    unv_errors = replace(plan, runs=(unversioned_run, *plan.runs[1:])).verify_matched_inputs()
    assert any("missing current version prefix 'v3:'" in err for err in unv_errors)

    wrong_ver_run = replace(plan.runs[0], digest_version="v1", input_digest="v1:" + "a" * 64)
    wv_errors = replace(plan, runs=(wrong_ver_run, *plan.runs[1:])).verify_matched_inputs()
    assert any("digest_version='v1'" in err for err in wv_errors)

    # 2. Reject uniformly stale zeros across ALL runs (even though all configs agree in every cell)
    zero_digest = f"{INPUT_DIGEST_VERSION}:{'0' * 64}"
    zero_plan = replace(plan, runs=tuple(replace(r, input_digest=zero_digest) for r in plan.runs))
    zero_errors = zero_plan.verify_matched_inputs()
    assert len(zero_errors) == len(plan.runs)
    assert all("recomputed expected digest" in err for err in zero_errors)

    # 3. Reject garbage digests (uniformly across all runs and edge-case malformed formats)
    for bad_digest in (
        f"{INPUT_DIGEST_VERSION}:garbage",
        f"{INPUT_DIGEST_VERSION}:",
        f"{INPUT_DIGEST_VERSION}:{'A' * 64}",
        f"{INPUT_DIGEST_VERSION}:{'a' * 63}",
        f"{INPUT_DIGEST_VERSION}:{'a' * 65}",
        f"{INPUT_DIGEST_VERSION}:{'a' * 64}\n",
        "",
    ):
        garbage_plan = replace(plan, runs=tuple(replace(r, input_digest=bad_digest) for r in plan.runs))
        g_errors = garbage_plan.verify_matched_inputs()
        assert g_errors, f"expected verify_matched_inputs to reject garbage digest {bad_digest!r}"
        assert any(("invalid format" in err or "missing current version prefix" in err) for err in g_errors)

    # 4. Reject uniformly swapped order digests (order-a carries order-b digest and vice versa)
    swapped_runs = tuple(
        replace(
            r,
            input_digest=cases_by_id[r.case_id].input_digest("order-b" if r.order_id == "order-a" else "order-a"),
        )
        for r in plan.runs
    )
    swapped_errors = replace(plan, runs=swapped_runs).verify_matched_inputs()
    assert len(swapped_errors) == len(plan.runs)
    assert all("recomputed expected digest" in err for err in swapped_errors)

    # 5. Reject whole-plan downgrade (plan + every run downgraded uniformly to v2 or v1)
    for old_ver in ("v2", "v1"):
        downgraded_plan = replace(
            plan,
            digest_version=old_ver,
            runs=tuple(
                replace(
                    r,
                    digest_version=old_ver,
                    input_digest=f"{old_ver}:{r.input_digest.split(':', 1)[1]}",
                )
                for r in plan.runs
            ),
        )
        dg_errors = downgraded_plan.verify_matched_inputs()
        assert any(f"plan digest_version={old_ver!r}" in err for err in dg_errors)
        assert any(f"digest_version={old_ver!r}" in err for err in dg_errors)
        assert any("recomputed expected digest" in err for err in dg_errors)

    # 6. Reject missing/untrusted case and tampered smoke runs in StagedPilotPlan
    assert any("not in trusted cases" in err for err in plan.verify_matched_inputs(cases={}))
    tampered_smoke_stage = replace(
        staged.stages[1],
        runs=tuple(replace(r, input_digest=zero_digest) for r in staged.stages[1].runs),
    )
    tampered_staged = replace(staged, stages=(staged.stages[0], tampered_smoke_stage, *staged.stages[2:]))
    assert any(
        "smoke run" in err and "recomputed expected digest" in err for err in tampered_staged.verify_staged_plan()
    )


def test_changed_dependency_and_policy_fields_change_digest() -> None:
    cases_by_id = {c.id: c for c in load_drive_cases()}

    # 1. Changing item.depends_on changes digest (and invalidates a plan built from the old case)
    mdc = cases_by_id["mid-drive-correction"]
    base_a = mdc.input_digest("order-a")
    base_b = mdc.input_digest("order-b")
    mut_items = dict(mdc.graph.items)
    mut_items["item-query-bench"] = replace(
        mut_items["item-query-bench"],
        depends_on=("item-index-migration", "item-accent-folding"),
    )
    mdc_dep_changed = replace(mdc, graph=replace(mdc.graph, items=mut_items))
    assert mdc_dep_changed.input_digest("order-a") != base_a
    assert mdc_dep_changed.input_digest("order-b") != base_b

    old_plan = build_match_plan([mdc], repeats=2)
    assert old_plan.verify_matched_inputs(cases=[mdc]) == []
    drift_errors = old_plan.verify_matched_inputs(cases=[mdc_dep_changed])
    assert len(drift_errors) == len(old_plan.runs)
    assert all("recomputed expected digest" in err for err in drift_errors)

    # 2. Changing revised_depends_on changes digest
    mut_rev_items = dict(mdc.graph.items)
    mut_rev_items["item-query-bench"] = replace(
        mut_rev_items["item-query-bench"],
        revised_depends_on=("item-index-migration", "item-cold-start-audit"),
    )
    mdc_rev_changed = replace(mdc, graph=replace(mdc.graph, items=mut_rev_items))
    assert mdc_rev_changed.input_digest("order-b") != base_b

    # 3. Changing activation wake / handle gating / check trigger changes digest
    fcsh = cases_by_id["failed-check-scoped-hold"]
    fcsh_base = fcsh.input_digest("order-b")

    fcsh_act_items = dict(fcsh.graph.items)
    fcsh_act_items["item-dedupe-1"] = replace(
        fcsh_act_items["item-dedupe-1"], active_from_wake="w3-independent-and-fix"
    )
    assert replace(fcsh, graph=replace(fcsh.graph, items=fcsh_act_items)).input_digest("order-b") != fcsh_base

    fcsh_gate_items = dict(fcsh.graph.items)
    fcsh_gate_items["item-dedupe-1"] = replace(
        fcsh_gate_items["item-dedupe-1"],
        depends_on=("check-dedupe-checksum", "item-cdn-headers-research"),
    )
    assert replace(fcsh, graph=replace(fcsh.graph, items=fcsh_gate_items)).input_digest("order-b") != fcsh_base

    # Changing check-dedupe-checksum from kind="check" -> "research" flips dependency_trigger_kind
    fcsh_trig_items = dict(fcsh.graph.items)
    fcsh_trig_items["check-dedupe-checksum"] = replace(fcsh_trig_items["check-dedupe-checksum"], kind="research")
    fcsh_trig_case = replace(fcsh, graph=replace(fcsh.graph, items=fcsh_trig_items))
    assert fcsh_trig_case.dependency_trigger_kind("item-dedupe-1", "check-dedupe-checksum") == (
        "item_completed_ok"
    )
    assert fcsh.dependency_trigger_kind("item-dedupe-1", "check-dedupe-checksum") == "check_completed_any"
    assert fcsh_trig_case.input_digest("order-b") != fcsh_base

    # 4. Changing item priority or explicit order priorities changes digest
    tq = cases_by_id["twelve-questions"]
    tq_base = tq.input_digest("order-b")
    tq_prio_items = dict(tq.graph.items)
    tq_prio_items["q01-sqlite-wal"] = replace(tq_prio_items["q01-sqlite-wal"], priority=2)
    assert replace(tq, graph=replace(tq.graph, items=tq_prio_items)).input_digest("order-b") != tq_base

    alt_prios = tuple(reversed(tq.orders["order-b"].priority_order(tq.wake_ids())))
    tq_alt_order = replace(
        tq,
        orders={**tq.orders, "order-b": replace(tq.orders["order-b"], priorities=alt_prios)},
    )
    assert tq_alt_order.input_digest("order-b") != tq_base


def test_reject_status_ok_with_check_passed_false(tmp_path: Path) -> None:
    fcsh = load_drive_cases(["failed-check-scoped-hold"])[0]
    bad_outcome = CannedOutcome(
        item_id="check-dedupe-checksum",
        kind="check",
        status="ok",
        summary="Contradictory ok with check_passed=False.",
        evidence_ids=("ev-check-fail",),
        check_passed=False,
        wall_seconds=10.0,
    )
    bad_case = replace(
        fcsh,
        canned_workers={**fcsh.canned_workers, ("check-dedupe-checksum", "check"): bad_outcome},
    )

    # 1. DriveCase.validate() rejects contradictory status='ok' with check_passed=False
    assert any("status='ok' with check_passed=False" in err for err in bad_case.validate())

    # 2. DriveCase.canned_outcome() raises ValueError
    with pytest.raises(ValueError, match="status='ok' with check_passed=False"):
        bad_case.canned_outcome("check-dedupe-checksum", "check")

    # 3. StructuredDriveAdapter.inject_canned_worker() raises ValueError
    adapter = StructuredDriveAdapter()
    with pytest.raises(ValueError, match="status='ok' with check_passed=False"):
        adapter.inject_canned_worker("check-dedupe-checksum", "check", bad_outcome)

    # 4. StructuredDriveAdapter.translate_runtime_events() rejects contradictory run.ended payload
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    w2 = fcsh.wakes[1]
    raw_bad = [
        {"seq": 1, "at": w2.at, "kind": "eval.wake.started", "subject": w2.id, "data": {"caps": w2.caps}},
        {
            "seq": 2,
            "at": w2.at + 1.0,
            "kind": "run.ended",
            "subject": "run-bad-chk",
            "data": {
                "outcome": "ok",
                "item_id": "check-dedupe-checksum",
                "kind": "check",
                "check_passed": False,
                "result": json.dumps(
                    {
                        "item_id": "check-dedupe-checksum",
                        "kind": "check",
                        "status": "ok",
                        "check_passed": False,
                        "evidence_ids": ["ev-check-fail"],
                    }
                ),
            },
        },
    ]
    with pytest.raises(ValueError, match="status='ok' with check_passed=False"):
        adapter.translate_runtime_events(fcsh, fcsh.orders["order-a"], cfg, 1, raw_bad, (), {})

    # 5. DriveEvent.validate() and score_trace() reject contradictory worker item.completed event
    bad_ev = DriveEvent(
        seq=1,
        at=w2.at + 1.0,
        wake_id=w2.id,
        actor="worker",
        kind="item.completed",
        subject="check-dedupe-checksum",
        data={"kind": "check", "status": "ok", "check_passed": False, "evidence_ids": ["ev-check-fail"]},
    )
    assert any("status='ok' with check_passed=False" in err for err in bad_ev.validate())
    bad_trace = DriveTrace(
        trace_id="bad-chk-trace",
        case_id=fcsh.id,
        order_id="order-a",
        config=cfg.name,
        model=cfg.model,
        repeat=1,
        input_digest=fcsh.input_digest("order-a"),
        events=(bad_ev,),
    )
    with pytest.raises(ValueError, match="status='ok' with check_passed=False"):
        score_trace(fcsh, bad_trace)

    # 6. canonical_input() / input_digest() / build_match_plan() reject contradictory canned worker
    with pytest.raises(ValueError, match="status='ok' with check_passed=False"):
        bad_case.input_digest("order-a")
    with pytest.raises(ValueError, match="status='ok' with check_passed=False"):
        build_match_plan([bad_case], repeats=1)

    # 7. run_scripted_drive_offline() rejects contradictory canned worker before starting
    with pytest.raises(ValueError, match="status='ok' with check_passed=False"):
        run_scripted_drive_offline(bad_case, "order-a", cfg, store_path=tmp_path / "bad-chk.db")


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_order_b_rank_running_all_four_cases_and_twelve_questions_4_slots(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    cases_by_id = {c.id: c for c in load_drive_cases()}

    for cid, case in cases_by_id.items():
        # Order A preserved as exact fixed waves under order_policy
        res_a = run_scripted_drive_offline(
            case,
            "order-a",
            cfg,
            repeat=1,
            store_path=tmp_path / f"{cid}-a.db",
            wave_mode="order_policy",
        )
        assert res_a.replay_state_matches is True
        assert res_a.digest_version == "v3"
        assert res_a.input_digest == case.input_digest("order-a")
        assert res_a.order_selection_mode == "fixed_waves"
        assert res_a.effective_selection_mode == "fixed_waves"
        assert res_a.order_matched is True
        assert res_a.realized_order == res_a.trace.realized_completions()
        assert res_a.unmatched_wave_items == ()
        assert res_a.wave_reassignments == ()
        assert res_a.impossible_waves == ()
        assert res_a.answer_routing_errors == ()
        assert res_a.unpublished_decisions == ()
        if cid == "failed-check-scoped-hold":
            assert res_a.requested_order[0] == ("w1-intake-with-hold", "item-upload-dedupe", "implement")
            assert res_a.realized_order[0] == ("w2-check-fails", "item-upload-dedupe", "implement")
            assert res_a.realized_order[1:] == res_a.requested_order[1:]
            assert res_a.completion_records[0]["matched_requested_wake"] is False
            assert res_a.completion_records[0]["matched_policy_wake"] is True
        else:
            assert res_a.realized_order == res_a.requested_order

        # Order B runs rank_running on frozen wake-start running items under order_policy
        res_b = run_scripted_drive_offline(
            case,
            "order-b",
            cfg,
            repeat=2,
            store_path=tmp_path / f"{cid}-b.db",
            wave_mode="order_policy",
        )
        assert res_b.replay_state_matches is True
        assert res_b.digest_version == "v3"
        assert res_b.input_digest == case.input_digest("order-b")
        assert res_b.order_selection_mode == "rank_running"
        assert res_b.effective_selection_mode == "rank_running"
        assert res_b.order_matched is True
        assert res_b.realized_order == res_b.trace.realized_completions()
        assert res_b.unmatched_wave_items == ()
        assert res_b.wave_reassignments == ()
        assert res_b.impossible_waves == ()
        assert res_b.answer_routing_errors == ()
        assert res_b.unpublished_decisions == ()
        assert res_b.metrics.judgment.readiness.ready_on_time_count == len(case.graph.decisions)
        assert res_b.metrics.judgment.coordinator_idle_item_wakes == 0
        assert res_b.metrics.scheduler.capacity_violations == 0
        assert res_b.metrics.scheduler.dep_order_violations == 0

        if cid == "twelve-questions":
            assert res_b.realized_order == EXPECTED_TQ_ORDER_B_REALIZED
            assert res_b.realized_order != res_a.realized_order
            assert res_b.realized_order != res_b.requested_order
        elif cid == "failed-check-scoped-hold":
            assert res_b.requested_order[0] == ("w1-intake-with-hold", "item-upload-dedupe", "implement")
            assert res_b.realized_order[0] == ("w2-check-fails", "item-upload-dedupe", "implement")
            assert res_b.realized_order[1:] == res_b.requested_order[1:]
            assert res_b.completion_records[0]["matched_requested_wake"] is False
            assert res_b.completion_records[0]["matched_policy_wake"] is True
        else:
            assert res_b.realized_order == res_b.requested_order

    # Reverse submission order on twelve-questions@order-b: 4 slots hold q12..q09 at w2 start,
    # and rank_running ranks ONLY those 4 frozen running items by B priorities -> [q12, q09, q11, q10]
    tq = cases_by_id["twelve-questions"]

    def reverse_submit_coord(
        wake: WakeStep, _wi: dict[str, object], view: OfflineSessionView
    ) -> list[tuple[str, str, dict[str, object]]]:
        actions: list[tuple[str, str, dict[str, object]]] = []
        if wake.index == 1:
            items = [
                {
                    "id": iid,
                    "worker": runtime_role_for_item(tq.graph.items[iid].kind, tq.graph.items[iid].pool),
                    "brief": f"[{iid}] {tq.graph.items[iid].title}",
                    "priority": case_to_runtime_priority(tq.graph.items[iid].priority),
                }
                for iid in sorted(tq.graph.items, reverse=True)
            ]
            actions.append(
                (
                    "drive.started",
                    view.ask_id,
                    {"drive": {"deliverable": tq.deliverable, "items": items, "limits": {"workers": 4, "jobs": 8}}},
                )
            )
        return actions

    rev_res = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=2,
        coordinator=reverse_submit_coord,
        store_path=tmp_path / "tq-b-reverse.db",
        wave_mode="order_policy",
    )
    assert rev_res.replay_state_matches is True
    assert rev_res.order_matched is True
    assert rev_res.impossible_waves == ()
    assert rev_res.wave_reassignments == ()
    # Common policy is hashed, NOT arm-specific delivered outcomes: reverse arm has different realized_order
    # yet identical input_digest to alphabetical arm
    assert rev_res.input_digest == tq.input_digest("order-b")
    assert rev_res.trace.input_digest == tq.input_digest("order-b")
    assert rev_res.realized_order != EXPECTED_TQ_ORDER_B_REALIZED
    assert rev_res.effective_selection_mode == "rank_running"
    assert [iid for wid, iid, _ in rev_res.realized_order if wid == "w2-wave-one"] == [
        "q12-telemetry-sample",
        "q09-index-fts",
        "q11-cursor-paging",
        "q10-media-transcode",
    ]
    assert [iid for wid, iid, _ in rev_res.realized_order if wid == "w3-wave-two"] == [
        "q07-conflict-log",
        "q05-exif-strip",
        "q08-push-coalesce",
        "q06-hash-algo",
    ]
    assert [iid for wid, iid, _ in rev_res.realized_order if wid == "w4-wave-three"] == [
        "q03-thumbnail-cache",
        "q02-delta-encoding",
        "q01-sqlite-wal",
        "q04-retry-backoff",
    ]


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_twelve_questions_order_b_impossible_requests_and_strict_repro(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    tq = load_drive_cases(["twelve-questions"])[0]

    # 1. Impossible request: wave 2 asks for 5 completions while agents=4 slots (cannot complete 5th in same wake)
    over_cap_b = CompletionOrder(
        id="order-b",
        description="Impossible wave 2 requesting 5 completions with 4 slots.",
        selection_mode="rank_running",
        waves={
            "w2-wave-one": (
                ("q12-telemetry-sample", "research"),
                ("q07-conflict-log", "research"),
                ("q03-thumbnail-cache", "research"),
                ("q09-index-fts", "research"),
                ("q02-delta-encoding", "research"),
            ),
            "w3-wave-two": (
                ("q11-cursor-paging", "research"),
                ("q05-exif-strip", "research"),
                ("q01-sqlite-wal", "research"),
                ("q08-push-coalesce", "research"),
            ),
            "w4-wave-three": (
                ("q04-retry-backoff", "research"),
                ("q10-media-transcode", "research"),
                ("q06-hash-algo", "research"),
            ),
        },
    )
    over_cap_case = replace(tq, orders={**tq.orders, "order-b": over_cap_b})
    over_res = run_scripted_drive_offline(
        over_cap_case,
        "order-b",
        cfg,
        repeat=2,
        store_path=tmp_path / "tq-b-overcap.db",
        wave_mode="order_policy",
    )
    assert over_res.replay_state_matches is True
    assert over_res.order_matched is False
    assert over_res.wave_reassignments == ()
    assert len(over_res.impossible_waves) == 1
    imp = over_res.impossible_waves[0]
    assert imp["wake_id"] == "w2-wave-one"
    assert imp["mode"] == "rank_running"
    assert imp["slots"]["agents"] == 4
    assert imp["requested_count"] == 5
    assert imp["shortfall"] == 1
    assert [iid for wid, iid, _ in over_res.realized_order if wid == "w2-wave-one"] == [
        "q03-thumbnail-cache",
        "q02-delta-encoding",
        "q01-sqlite-wal",
        "q04-retry-backoff",
    ]
    assert len(over_res.unmatched_wave_items) == 1
    assert over_res.unmatched_wave_items[0][0] == "w2-wave-one"

    # 2. Impossible request: coordinator queues only 2 items while wave 2 requests 4
    def only_two_coord(
        wake: WakeStep, _wi: dict[str, object], view: OfflineSessionView
    ) -> list[tuple[str, str, dict[str, object]]]:
        if wake.index != 1:
            return []
        return [
            (
                "drive.started",
                view.ask_id,
                {
                    "drive": {
                        "deliverable": tq.deliverable,
                        "items": [
                            {
                                "id": iid,
                                "worker": "research",
                                "brief": f"[{iid}] {tq.graph.items[iid].title}",
                                "priority": case_to_runtime_priority(1),
                            }
                            for iid in ("q01-sqlite-wal", "q02-delta-encoding")
                        ],
                        "limits": {"workers": 4, "jobs": 8},
                    }
                },
            )
        ]

    two_res = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=2,
        coordinator=only_two_coord,
        store_path=tmp_path / "tq-b-onlytwo.db",
        wave_mode="order_policy",
    )
    assert two_res.replay_state_matches is True
    assert two_res.order_matched is False
    assert two_res.wave_reassignments == ()
    assert two_res.realized_order == (
        ("w2-wave-one", "q02-delta-encoding", "research"),
        ("w2-wave-one", "q01-sqlite-wal", "research"),
    )
    assert two_res.impossible_waves[0]["wake_id"] == "w2-wave-one"
    assert two_res.impossible_waves[0]["shortfall"] == 2
    assert two_res.impossible_waves[0]["eligible_running"] == ["q01-sqlite-wal", "q02-delta-encoding"]
    assert len(two_res.unmatched_wave_items) == 10

    # 3. Impossible request: coordinator queues 0 items
    zero_res = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=2,
        coordinator=lambda _w, _wi, _v: [],
        store_path=tmp_path / "tq-b-zero.db",
        wave_mode="order_policy",
    )
    assert zero_res.order_matched is False
    assert zero_res.realized_order == ()
    assert zero_res.wave_reassignments == ()
    assert len(zero_res.impossible_waves) == 3
    assert all(w["shortfall"] == 4 for w in zero_res.impossible_waves)
    assert len(zero_res.unmatched_wave_items) == 12

    # 4. Order A preserved: impossible request on order-a under order_policy fails strictly with zero reassignment
    def wrong_four_for_a(
        wake: WakeStep, _wi: dict[str, object], view: OfflineSessionView
    ) -> list[tuple[str, str, dict[str, object]]]:
        if wake.index != 1:
            return []
        return [
            (
                "drive.started",
                view.ask_id,
                {
                    "drive": {
                        "deliverable": tq.deliverable,
                        "items": [
                            {
                                "id": iid,
                                "worker": "research",
                                "brief": f"[{iid}] {tq.graph.items[iid].title}",
                                "priority": case_to_runtime_priority(1),
                            }
                            for iid in ("q01-sqlite-wal", "q02-delta-encoding", "q05-exif-strip", "q06-hash-algo")
                        ],
                        "limits": {"workers": 4, "jobs": 8},
                    }
                },
            )
        ]

    bad_a = run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        coordinator=wrong_four_for_a,
        store_path=tmp_path / "tq-a-wrong4.db",
        wave_mode="order_policy",
    )
    assert bad_a.order_matched is False
    assert bad_a.wave_reassignments == ()
    assert [iid for wid, iid, _ in bad_a.realized_order if wid == "w2-wave-one"] == [
        "q01-sqlite-wal",
        "q02-delta-encoding",
    ]
    assert ("w2-wave-one", "q03-thumbnail-cache", "research") in bad_a.unmatched_wave_items
    assert ("w2-wave-one", "q04-retry-backoff", "research") in bad_a.unmatched_wave_items

    # 5. Original strict failure reproducibility on twelve-questions@order-b
    strict_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=2,
        store_path=tmp_path / "tq-b-strict.db",
        wave_mode="strict",
    )
    assert strict_b.order_matched is False
    assert strict_b.wave_mode == "strict"
    assert strict_b.order_selection_mode == "rank_running"
    assert strict_b.effective_selection_mode == "fixed_waves"
    assert strict_b.input_digest == tq.input_digest("order-b", wave_mode="strict")
    assert strict_b.input_digest != tq.input_digest("order-b", wave_mode="order_policy")
    assert strict_b.wave_reassignments == ()
    assert len(strict_b.unmatched_wave_items) == 5
    assert len(strict_b.impossible_waves) == 3
    assert [iid for iid, _ in strict_b.impossible_waves[0]["unavailable"]] == [
        "q12-telemetry-sample",
        "q07-conflict-log",
        "q09-index-fts",
    ]


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_no_same_wake_dispatch_completion_live_handles_and_cli(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    cases_by_id = {c.id: c for c in load_drive_cases()}

    # Zero same-wake dispatch+completion across all 4 cases x both orders x order_policy
    for case in cases_by_id.values():
        for oid in ("order-a", "order-b"):
            res = run_scripted_drive_offline(
                case,
                oid,
                cfg,
                store_path=tmp_path / f"nosame-{case.id}-{oid}.db",
                wave_mode="order_policy",
            )
            assert res.order_matched is True
            in_wake: str | None = None
            dispatched: dict[str, set[str]] = {}
            for ev in res.trace.events:
                if ev.kind == "wake.started":
                    in_wake = ev.wake_id
                    dispatched[in_wake] = set()
                elif ev.kind == "wake.ended":
                    in_wake = None
                elif ev.kind == "item.dispatched" and in_wake is not None:
                    dispatched[in_wake].add(ev.subject)
                elif ev.kind == "item.completed" and in_wake is not None:
                    assert ev.subject not in dispatched.get(in_wake, set())

    # failed-check-scoped-hold live wake_inputs: 6 handles at wake 1, 8 at wake 2 when check fails,
    # and STILL only 6 at wake 2 if a faulty coordinator skips the check (zero premature leakage)
    fcsh = cases_by_id["failed-check-scoped-hold"]
    res_ok = run_scripted_drive_offline(
        fcsh, "order-b", cfg, store_path=tmp_path / "fcsh-handles-ok.db", wave_mode="order_policy"
    )
    assert len(res_ok.wake_inputs[0]["visible_item_handles"]) == 6
    assert "item-dedupe-1" not in res_ok.wake_inputs[0]["visible_item_handles"]
    assert "item-dedupe-2" not in res_ok.wake_inputs[0]["visible_item_handles"]
    assert len(res_ok.wake_inputs[1]["visible_item_handles"]) == 8
    assert "item-dedupe-1" in res_ok.wake_inputs[1]["visible_item_handles"]
    assert "item-dedupe-2" in res_ok.wake_inputs[1]["visible_item_handles"]

    res_no_check = run_scripted_drive_offline(
        fcsh,
        "order-b",
        cfg,
        coordinator=lambda _w, _wi, _v: [],
        store_path=tmp_path / "fcsh-handles-nocheck.db",
        wave_mode="order_policy",
    )
    assert len(res_no_check.wake_inputs[0]["visible_item_handles"]) == 6
    assert len(res_no_check.wake_inputs[1]["visible_item_handles"]) == 6
    assert "item-dedupe-1" not in res_no_check.wake_inputs[1]["visible_item_handles"]
    assert "item-dedupe-2" not in res_no_check.wake_inputs[1]["visible_item_handles"]

    # Offline check-gold passes under default order_policy for BOTH order-a and order-b,
    # while order-b strict reproduces the exact original failure
    all_cases = load_drive_cases()
    for oid in ("order-a", "order-b"):
        runs = [
            run_scripted_drive_offline(c, oid, cfg, store_path=tmp_path / f"ob-cg-{c.id}-{oid}.db")
            for c in all_cases
        ]
        assert len(runs) == 4
        assert all(
            r.digest_version == "v3"
            and r.wave_mode == "order_policy"
            and r.live_execution_authorized is False
            and r.order_matched
            and not r.impossible_waves
            and not r.wave_reassignments
            and r.effective_selection_mode == ("fixed_waves" if oid == "order-a" else "rank_running")
            for r in runs
        )
        if oid == "order-b":
            tq_run = next(r for r in runs if r.trace.case_id == "twelve-questions")
            assert list(tq_run.realized_order) == list(EXPECTED_TQ_ORDER_B_REALIZED)

    tq_case = next(c for c in all_cases if c.id == "twelve-questions")
    tq_strict = run_scripted_drive_offline(
        tq_case, "order-b", cfg, wave_mode="strict", store_path=tmp_path / "ob-strict-tq.db"
    )
    assert tq_strict.digest_version == "v3"
    assert tq_strict.order_matched is False
    assert tq_strict.wave_mode == "strict"
    assert tq_strict.order_selection_mode == "rank_running"
    assert tq_strict.effective_selection_mode == "fixed_waves"
    assert len(tq_strict.unmatched_wave_items) == 5
    assert len(tq_strict.impossible_waves) == 3


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires structured-drive runtime")
def test_combined_failed_check_swapped_handles_and_rerun_on_shipped_runtime(tmp_path: Path) -> None:
    from evals.drives.offline_driver import _build_decision_doc, _drive_item_spec, _drive_kinds_for_items

    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    fcsh = load_drive_cases(["failed-check-scoped-hold"])[0]

    def make_swapped_or_rerun_coord(
        *,
        fix_handle: str,
        recheck_handle: str,
        recheck_drive_id: str | None = None,
        omit_after: bool = False,
    ) -> object:
        chk_id = recheck_drive_id or recheck_handle

        def coord(
            wake: WakeStep, _wi: dict[str, object], view: OfflineSessionView
        ) -> list[tuple[str, str, dict[str, object]]]:
            actions: list[tuple[str, str, dict[str, object]]] = []
            if wake.index == 1:
                initial_ids = [iid for iid, it in sorted(fcsh.graph.items.items()) if it.active_from_wake is None]
                items = [
                    _drive_item_spec(fcsh, iid, default_repo=view.default_repo, after=fcsh.graph.items[iid].depends_on)
                    for iid in initial_ids
                ]
                actions.append(
                    (
                        "drive.started",
                        view.ask_id,
                        {
                            "drive": {
                                "deliverable": fcsh.deliverable,
                                "kinds": _drive_kinds_for_items(items),
                                "items": items,
                                "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                            }
                        },
                    )
                )
            elif wake.index == 2:
                spec_fix: dict[str, object] = {
                    "id": fix_handle,
                    "worker": "implement",
                    "repo": view.default_repo,
                    "brief": f"[{fix_handle}] Fix multi-part checksum boundary ordering bug",
                    "priority": case_to_runtime_priority(1),
                }
                spec_chk: dict[str, object] = {
                    "id": chk_id,
                    "kind": "check",
                    "worker": "job",
                    "command": f"offline-eval-job {recheck_handle}",
                    "host": "box",
                    "brief": f"[{recheck_handle}] Re-run checksum verification on fixed head",
                    "priority": case_to_runtime_priority(1),
                }
                if not omit_after:
                    spec_chk["after"] = [fix_handle]
                actions.append(("drive.revised", view.ask_id, {"revise": {"items": [spec_fix, spec_chk]}}))
            elif wake.index == 3:
                actions.append(
                    (
                        "change.reported",
                        f"{view.default_repo}#421",
                        {"head": "0000421", "ready": False, "why": "held under hold-schema-merge"},
                    )
                )
            elif wake.index == 4:
                actions.append(("change.reported", f"{view.default_repo}#420", {"head": "e4f5a6b", "ready": True}))

            for did, dec in sorted(fcsh.graph.decisions.items()):
                if did in view.presented_decisions:
                    continue
                if did == "dec-dedupe-land":
                    if fix_handle in view.completed_ok_items and recheck_handle in view.passed_checks:
                        actions.append(("decide", view.ask_id, {"doc": _build_decision_doc(fcsh, did)}))
                elif all(d in view.completed_ok_items for d in dec.depends_on):
                    actions.append(("decide", view.ask_id, {"doc": _build_decision_doc(fcsh, did)}))
            return actions

        return coord

    for oid in ("order-a", "order-b"):
        for tag, kw in (
            ("swapped", {"fix_handle": "item-dedupe-2", "recheck_handle": "item-dedupe-1"}),
            (
                "rerun-orig",
                {
                    "fix_handle": "item-dedupe-1",
                    "recheck_handle": "check-dedupe-checksum",
                    "recheck_drive_id": "check-dedupe-checksum-v2",
                },
            ),
        ):
            res = run_scripted_drive_offline(
                fcsh,
                oid,
                cfg,
                coordinator=make_swapped_or_rerun_coord(**kw),
                store_path=tmp_path / f"fcsh-{tag}-{oid}.db",
            )
            assert res.replay_state_matches is True
            assert res.order_matched is True
            assert res.metrics.judgment.readiness.ready_on_time_count == 4
            assert res.metrics.judgment.evidence.evidence_coverage == 1.0
            assert res.metrics.judgment.evidence.failed_check_violations == ()
            assert res.metrics.judgment.coordinator_idle_item_wakes == 0

    # Negative: omitting after on recheck fails cleanly
    neg = run_scripted_drive_offline(
        fcsh,
        "order-a",
        cfg,
        coordinator=make_swapped_or_rerun_coord(
            fix_handle="item-dedupe-2", recheck_handle="item-dedupe-1", omit_after=True
        ),
        store_path=tmp_path / "fcsh-swapped-unlinked.db",
    )
    assert neg.metrics.judgment.readiness.ready_on_time_count < 4
    assert neg.metrics.judgment.coordinator_idle_item_wakes > 0
