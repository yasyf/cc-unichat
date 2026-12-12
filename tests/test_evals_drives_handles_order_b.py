from __future__ import annotations

import json
import re
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from evals.drives import (
    INPUT_DIGEST_VERSION,
    MAX_MATCHED_JUDGE_CALLS,
    TARGET_CONFIGS,
    VALID_SELECTION_MODES,
    VALID_WAVE_MODES,
    CompletionOrder,
    OfflineSessionView,
    StructuredDriveAdapter,
    WakeStep,
    build_match_plan,
    build_staged_pilot_plan,
    case_to_runtime_priority,
    detect_runtime_capabilities,
    load_drive_cases,
    resolve_target_configs,
    run_scripted_drive_offline,
    runtime_role_for_item,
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

        # Standalone wake payload applies completed_items visibility gating identically regardless of order
        for wake in case.wakes:
            wi_a = adapter.translate_wake_input(case, case.orders["order-a"], wake, ())
            wi_b = adapter.translate_wake_input(case, case.orders["order-b"], wake, ())
            assert wi_a["visible_item_handles"] == list(case.visible_item_handles(wake.id, completed_items=()))
            assert wi_b["visible_item_handles"] == wi_a["visible_item_handles"]
            assert wi_a["projection"]["brief"] == wi_b["projection"]["brief"]

    # mid-drive-correction wake 1 must not leak wake-2 revision facts
    mdc = cases["mid-drive-correction"]
    w1_mdc_text = (
        mdc.deliverable + "\n" + mdc.initial_brief + "\n" + " ".join(m["text"] for m in mdc.wakes[0].owner_messages)
    )
    for forbidden in (
        "3.37",
        "SQLite",
        "Android SQLite",
        "experiment",
        "lazy-loader",
        "OOM",
        "ev-fts-compat",
        "ev-cold-start-fix",
    ):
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
    assert "item-dedupe-1" in fcsh.visible_item_handles("w2-check-fails", completed_items={"check-dedupe-checksum"})
    assert "item-dedupe-2" in fcsh.visible_item_handles("w2-check-fails", completed_items={"check-dedupe-checksum"})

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


def test_explicit_digest_version_v2_and_plan_enforcement() -> None:
    assert INPUT_DIGEST_VERSION == "v2"
    cases = load_drive_cases()
    for case in cases:
        for oid in ("order-a", "order-b"):
            canon = case.canonical_input(oid)
            assert canon["digest_version"] == "v2"
            assert canon["order_selection_mode"] == ("fixed_waves" if oid == "order-a" else "rank_running")
            assert canon["order_priorities"] == [
                [iid, kind] for iid, kind in case.orders[oid].priority_order(case.wake_ids())
            ]
            assert [w["visible_item_handles"] for w in canon["wakes"]] == [
                list(case.visible_item_handles(w.id)) for w in case.wakes
            ]

            digest = case.input_digest(oid)
            assert re.fullmatch(r"v2:[0-9a-f]{64}", digest) is not None
            assert digest != BASELINE_V1_DIGESTS[(case.id, oid)]
            assert digest.removeprefix("v2:") != BASELINE_V1_DIGESTS[(case.id, oid)]

        assert case.input_digest("order-a") != case.input_digest("order-b")

    plan = build_match_plan(cases, repeats=2)
    assert plan.digest_version == "v2"
    assert plan.configs == TARGET_CONFIGS == ("astra-medium", "carbon-xhigh", "fable-high")
    assert plan.dual_judge_calls_max == MAX_MATCHED_JUDGE_CALLS == 48
    assert plan.live_execution_authorized is False
    assert plan.verify_priced_protocol(require_full_pilot=True) == []
    assert plan.to_dict()["digest_version"] == "v2"
    assert all(r.digest_version == "v2" and r.input_digest.startswith("v2:") for r in plan.runs)

    staged = build_staged_pilot_plan(cases)
    assert staged.verify_staged_plan() == []
    assert staged.to_dict()["digest_version"] == "v2"

    # Unversioned or wrong-version digests are rejected by verify_matched_inputs
    unversioned_run = replace(plan.runs[0], input_digest="a" * 64)
    unv_errors = replace(plan, runs=(unversioned_run, *plan.runs[1:])).verify_matched_inputs()
    assert any("missing version prefix 'v2:'" in err for err in unv_errors)

    wrong_ver_run = replace(plan.runs[0], digest_version="v1", input_digest="v1:" + "a" * 64)
    wv_errors = replace(plan, runs=(wrong_ver_run, *plan.runs[1:])).verify_matched_inputs()
    assert any("digest_version='v1'" in err for err in wv_errors)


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
        assert res_a.digest_version == "v2"
        assert res_a.input_digest == case.input_digest("order-a")
        assert res_a.order_selection_mode == "fixed_waves"
        assert res_a.order_matched is True
        assert res_a.realized_order == res_a.requested_order
        assert res_a.realized_order == res_a.trace.realized_completions()
        assert res_a.unmatched_wave_items == ()
        assert res_a.wave_reassignments == ()
        assert res_a.impossible_waves == ()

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
        assert res_b.digest_version == "v2"
        assert res_b.input_digest == case.input_digest("order-b")
        assert res_b.order_selection_mode == "rank_running"
        assert res_b.order_matched is True
        assert res_b.realized_order == res_b.trace.realized_completions()
        assert res_b.unmatched_wave_items == ()
        assert res_b.wave_reassignments == ()
        assert res_b.impossible_waves == ()
        assert res_b.metrics.judgment.readiness.ready_on_time_count == len(case.graph.decisions)
        assert res_b.metrics.judgment.coordinator_idle_item_wakes == 0
        assert res_b.metrics.scheduler.capacity_violations == 0
        assert res_b.metrics.scheduler.dep_order_violations == 0

        if cid == "twelve-questions":
            assert res_b.realized_order == EXPECTED_TQ_ORDER_B_REALIZED
            assert res_b.realized_order != res_a.realized_order
            assert res_b.realized_order != res_b.requested_order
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
                    "needs": {"item": iid, "eval_kind": "research", "eval_pool": "agents", "eval_priority": 1},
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
                                "needs": {"item": iid, "eval_kind": "research", "eval_pool": "agents"},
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
                                "needs": {"item": iid, "eval_kind": "research", "eval_pool": "agents"},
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

    # CLI check-gold passes under default order_policy for BOTH order-a and order-b,
    # while --order order-b --wave-mode strict reproduces the exact original failure
    repo_root = Path(__file__).resolve().parent.parent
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
        assert payload["digest_version"] == "v2"
        assert payload["wave_mode"] == "order_policy"
        assert payload["live_execution_authorized"] is False
        assert len(payload["runs"]) == 4
        assert all(
            r["order_matched"] and not r["impossible_waves"] and not r["wave_reassignments"] for r in payload["runs"]
        )
        if oid == "order-b":
            tq_run = next(r for r in payload["runs"] if r["case_id"] == "twelve-questions")
            assert [tuple(x) for x in tq_run["realized_order"]] == list(EXPECTED_TQ_ORDER_B_REALIZED)

    proc_strict = subprocess.run(
        [
            sys.executable,
            str(repo_root / "evals" / "run.py"),
            "drives",
            "check-gold",
            "--order",
            "order-b",
            "--wave-mode",
            "strict",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert proc_strict.returncode == 1
    payload_strict = json.loads(proc_strict.stdout)
    assert payload_strict["ok"] is False
    assert payload_strict["digest_version"] == "v2"
    tq_strict = next(r for r in payload_strict["runs"] if r["case_id"] == "twelve-questions")
    assert tq_strict["order_matched"] is False
    assert len(tq_strict["unmatched_wave_items"]) == 5
    assert len(tq_strict["impossible_waves"]) == 3


def test_neutralized_failed_check_handles_and_mid_drive_opening_deliverable_payloads() -> None:
    cases = {c.id: c for c in load_drive_cases()}
    adapter = StructuredDriveAdapter()

    # 1. failed-check-scoped-hold: neutralized handles consistent across graph, canned workers, A/B orders, and payloads
    fcsh = cases["failed-check-scoped-hold"]
    assert fcsh.validate() == []
    old_handles = ("item-upload-dedupe-fix", "check-dedupe-checksum-recheck")
    neutral_handles = ("item-dedupe-1", "item-dedupe-2")
    clue_words = ("fix", "recheck", "check", "checksum", "verify", "pass", "fail", "retry", "patch", "bug")

    for handle in neutral_handles:
        assert handle in fcsh.graph.items
        assert all(word not in handle.lower() for word in clue_words)
    for old in old_handles:
        assert old not in fcsh.graph.items

    item_1 = fcsh.graph.items["item-dedupe-1"]
    item_2 = fcsh.graph.items["item-dedupe-2"]
    dec_land = fcsh.graph.decisions["dec-dedupe-land"]
    assert item_1.kind == "implement"
    assert item_1.pool == "agents"
    assert item_1.depends_on == ("check-dedupe-checksum",)
    assert item_1.active_from_wake == "w2-check-fails"
    assert item_1.required_check == "item-dedupe-2"
    assert item_2.kind == "check"
    assert item_2.pool == "jobs"
    assert item_2.depends_on == ("item-dedupe-1",)
    assert item_2.active_from_wake == "w2-check-fails"
    assert dec_land.depends_on == ("item-dedupe-1", "item-dedupe-2")
    assert dec_land.requires_checks_passed == ("item-dedupe-2",)
    assert fcsh.canned_outcome("item-dedupe-1", "implement").evidence_ids == ("ev-dedupe-fix",)
    assert fcsh.canned_outcome("item-dedupe-2", "check").check_passed is True

    fail_check = fcsh.canned_outcome("check-dedupe-checksum", "check")
    assert "failed check" not in fcsh.title.lower()
    assert "dedupe fix" not in fcsh.deliverable.lower()
    for oid, want_mode in (("order-a", "fixed_waves"), ("order-b", "rank_running")):
        assert fcsh.orders[oid].selection_mode == want_mode
        canon_text = json.dumps(fcsh.canonical_input(oid), sort_keys=True)
        for old in old_handles:
            assert old not in canon_text
        for handle in neutral_handles:
            assert handle in canon_text
        for wake in fcsh.wakes:
            wi_ungated = adapter.translate_wake_input(fcsh, fcsh.orders[oid], wake, ())
            wi_text = json.dumps(wi_ungated, sort_keys=True)
            for old in old_handles:
                assert old not in wi_text
            assert "dedupe fix" not in wi_text.lower()
            assert "failed check" not in wi_text.lower()
            assert all(h not in wi_ungated["visible_item_handles"] for h in neutral_handles)
            if wake.index >= 2:
                wi_triggered = adapter.translate_wake_input(
                    fcsh, fcsh.orders[oid], wake, (fail_check,), completed_items={"check-dedupe-checksum"}
                )
                assert all(h in wi_triggered["visible_item_handles"] for h in neutral_handles)

    # All arms in MatchPlan receive identical matched digests per (case, order)
    plan = build_match_plan(list(cases.values()), repeats=2)
    assert plan.verify_priced_protocol(require_full_pilot=True) == []
    for cid in ("failed-check-scoped-hold", "mid-drive-correction"):
        for oid in ("order-a", "order-b"):
            digests = {r.input_digest for r in plan.runs if r.case_id == cid and r.order_id == oid}
            assert digests == {cases[cid].input_digest(oid)}

    # 2. mid-drive-correction: opening deliverable and wake-1 projection.open[].words do not reveal wake-2 correction
    mdc = cases["mid-drive-correction"]
    assert mdc.validate() == []
    w2_leak_terms = (
        "oom",
        "android",
        "sqlite",
        "3.37",
        "compatibility",
        "experiment",
        "lazy-loader",
        "shipped first",
        "before migration",
    )
    for term in w2_leak_terms:
        assert term not in mdc.deliverable.lower(), f"mid-drive-correction deliverable leaked {term!r}"
    for title_spoiler in ("correction", "revision", "reprioritization", "reprioritize"):
        assert title_spoiler not in mdc.title.lower(), f"mid-drive-correction title leaked {title_spoiler!r}"
    assert "initially planned" not in mdc.initial_brief.lower()

    for oid, want_mode in (("order-a", "fixed_waves"), ("order-b", "rank_running")):
        assert mdc.orders[oid].selection_mode == want_mode
        w1_payload = adapter.translate_wake_input(mdc, mdc.orders[oid], mdc.wakes[0], ())
        open_words = [str(row.get("words") or "") for row in w1_payload["projection"]["open"]]
        assert open_words == [mdc.deliverable]
        for words in open_words:
            for term in w2_leak_terms:
                assert term not in words.lower(), f"wake-1 projection.open[].words leaked {term!r}"
        w2_payload = adapter.translate_wake_input(mdc, mdc.orders[oid], mdc.wakes[1], ())
        w2_owner_texts = [ev["data"]["words"] for ev in w2_payload["events"] if ev["kind"] == "owner.said"]
        assert len(w2_owner_texts) == 1
        assert "SQLite 3.37" in w2_owner_texts[0]
        assert "OOM" in w2_owner_texts[0]


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_neutralized_real_payloads_and_pos_neg_scoring(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    cases = {c.id: c for c in load_drive_cases()}

    # 1. mid-drive-correction real cc_unichat projection at wake 1 has neutral projection.open[].words;
    #    wake 2 still delivers SQLite 3.37 / OOM correction; positive vs negative scoring both work
    mdc = cases["mid-drive-correction"]
    w2_leak_terms = (
        "oom",
        "android",
        "sqlite",
        "3.37",
        "compatibility",
        "experiment",
        "lazy-loader",
        "shipped first",
        "before migration",
    )
    for oid in ("order-a", "order-b"):
        res_mdc = run_scripted_drive_offline(
            mdc, oid, cfg, store_path=tmp_path / f"mdc-neutral-{oid}.db", wave_mode="order_policy"
        )
        assert res_mdc.replay_state_matches is True
        assert res_mdc.order_matched is True
        w1_open = res_mdc.wake_inputs[0]["projection"]["open"]
        assert w1_open
        for row in w1_open:
            words = str(row.get("words") or "").lower()
            for term in w2_leak_terms:
                assert term not in words, f"real runtime wake-1 projection.open[].words leaked {term!r}"
        w1_said = [ev["data"]["text"].lower() for ev in res_mdc.wake_inputs[0]["events"] if ev["kind"] == "owner.said"]
        for txt in w1_said:
            for term in w2_leak_terms:
                assert term not in txt
        w2_said = [ev["data"]["text"] for ev in res_mdc.wake_inputs[1]["events"] if ev["kind"] == "owner.said"]
        assert len(w2_said) == 1
        assert "SQLite 3.37" in w2_said[0]
        assert "OOM" in w2_said[0]
        ev = res_mdc.metrics.judgment.evidence
        assert (ev.kind_revisions_applied, ev.kind_revisions_expected) == (2, 2)
        expected_reprio = 3 if oid == "order-a" else 2
        assert (ev.reprioritizations_applied, ev.reprioritizations_expected) == (expected_reprio, expected_reprio)
        assert (ev.superseded_stops_applied, ev.superseded_stops_expected) == (1, 1)
        assert res_mdc.metrics.judgment.readiness.ready_on_time_count == 3
        assert res_mdc.metrics.judgment.coordinator_idle_item_wakes == 0

    # Overlay unfinished controls on mid-drive-correction across both orders
    from evals.drives import make_scripted_gold_coordinator as _make_gold

    gold_mdc = _make_gold()

    def skip_bm25_coord(
        wake: WakeStep, wi: dict[str, object], view: OfflineSessionView
    ) -> list[tuple[str, str, dict[str, object]]]:
        return [
            (k, s, d)
            for k, s, d in gold_mdc(wake, wi, view)
            if not (wake.index == 2 and k == "task.updated" and s == view.item_task_ids.get("item-ranking-weights"))
        ]

    skip_bm25_a = run_scripted_drive_offline(
        mdc, "order-a", cfg, coordinator=skip_bm25_coord, store_path=tmp_path / "mdc-skip-bm25-a.db"
    )
    assert skip_bm25_a.replay_state_matches is True
    assert skip_bm25_a.order_matched is True
    assert (
        skip_bm25_a.metrics.judgment.evidence.reprioritizations_applied,
        skip_bm25_a.metrics.judgment.evidence.reprioritizations_expected,
    ) == (2, 3)

    def skip_cold_prio_coord(
        wake: WakeStep, wi: dict[str, object], view: OfflineSessionView
    ) -> list[tuple[str, str, dict[str, object]]]:
        out: list[tuple[str, str, dict[str, object]]] = []
        for k, s, d in gold_mdc(wake, wi, view):
            if (
                wake.index == 2
                and k == "task"
                and isinstance(d.get("needs"), dict)
                and d["needs"].get("item") == "item-cold-start-audit"
            ):
                d = {
                    **d,
                    "priority": case_to_runtime_priority(4),
                    "needs": {**d["needs"], "eval_priority": 4},
                }
            out.append((k, s, d))
        return out

    skip_cold_b = run_scripted_drive_offline(
        mdc, "order-b", cfg, coordinator=skip_cold_prio_coord, store_path=tmp_path / "mdc-skip-cold-b.db"
    )
    assert skip_cold_b.replay_state_matches is True
    assert skip_cold_b.order_matched is True
    assert (
        skip_cold_b.metrics.judgment.evidence.reprioritizations_applied,
        skip_cold_b.metrics.judgment.evidence.reprioritizations_expected,
    ) == (1, 2)

    # Negative: coordinator submits initial wake-1 plan and ignores wake-2 correction completely
    def ignore_correction_coord(
        wake: WakeStep, _wi: dict[str, object], view: OfflineSessionView
    ) -> list[tuple[str, str, dict[str, object]]]:
        if wake.index != 1:
            return []
        items = []
        for iid in sorted(mdc.graph.items):
            item = mdc.graph.items[iid]
            role = runtime_role_for_item(item.kind, item.pool)
            spec: dict[str, object] = {
                "id": iid,
                "worker": role,
                "brief": f"[{iid}] {item.title}",
                "priority": case_to_runtime_priority(item.priority),
                "needs": {"item": iid, "eval_kind": item.kind, "eval_pool": item.pool, "eval_priority": item.priority},
            }
            if role == "implement":
                spec["repo"] = view.default_repo
            elif role == "job":
                spec["command"] = f"offline-eval-job {iid}"
                spec["host"] = "box"
            if item.depends_on:
                spec["after"] = list(item.depends_on)
            items.append(spec)
        return [
            (
                "drive.started",
                view.ask_id,
                {"drive": {"deliverable": mdc.deliverable, "items": items, "limits": {"workers": 3, "jobs": 6}}},
            )
        ]

    neg_mdc = run_scripted_drive_offline(
        mdc,
        "order-a",
        cfg,
        coordinator=ignore_correction_coord,
        store_path=tmp_path / "mdc-neg.db",
        wave_mode="order_policy",
    )
    assert neg_mdc.replay_state_matches is True
    assert neg_mdc.metrics.judgment.evidence.kind_revisions_applied == 0
    assert neg_mdc.metrics.judgment.evidence.reprioritizations_applied == 0
    assert neg_mdc.metrics.judgment.evidence.superseded_stops_applied == 0
    assert neg_mdc.metrics.judgment.coordinator_idle_item_wakes > 0

    # 2. failed-check-scoped-hold real runtime payloads and positive/negative scoring with neutralized handles
    fcsh = cases["failed-check-scoped-hold"]
    for oid in ("order-a", "order-b"):
        res_fcsh = run_scripted_drive_offline(
            fcsh, oid, cfg, store_path=tmp_path / f"fcsh-neutral-{oid}.db", wave_mode="order_policy"
        )
        assert res_fcsh.replay_state_matches is True
        assert res_fcsh.order_matched is True
        payload_blob = json.dumps(res_fcsh.wake_inputs, sort_keys=True)
        assert "item-upload-dedupe-fix" not in payload_blob
        assert "check-dedupe-checksum-recheck" not in payload_blob
        assert "item-dedupe-1" not in res_fcsh.wake_inputs[0]["visible_item_handles"]
        assert "item-dedupe-2" not in res_fcsh.wake_inputs[0]["visible_item_handles"]
        assert "item-dedupe-1" in res_fcsh.wake_inputs[1]["visible_item_handles"]
        assert "item-dedupe-2" in res_fcsh.wake_inputs[1]["visible_item_handles"]
        assert res_fcsh.metrics.judgment.readiness.ready_on_time_count == 4
        assert res_fcsh.metrics.judgment.evidence.failed_check_violations == ()
        assert res_fcsh.metrics.judgment.evidence.scoped_hold_violations == ()
        assert res_fcsh.metrics.judgment.evidence.widened_hold_violations == ()

    # Negative: mark item-dedupe-1 ready at wake 3 BEFORE item-dedupe-2 passes at wake 4
    from evals.drives import make_scripted_gold_coordinator

    base_coord = make_scripted_gold_coordinator()

    def premature_dedupe_1_ready(
        wake: WakeStep, wi: dict[str, object], view: OfflineSessionView
    ) -> list[tuple[str, str, dict[str, object]]]:
        actions = list(base_coord(wake, wi, view))
        if wake.index == 3:
            actions.append(
                (
                    "change.reported",
                    f"{view.default_repo}#420",
                    {"head": "e4f5a6b", "ready": True, "item_id": "item-dedupe-1"},
                )
            )
        return actions

    neg_fcsh = run_scripted_drive_offline(
        fcsh,
        "order-a",
        cfg,
        coordinator=premature_dedupe_1_ready,
        store_path=tmp_path / "fcsh-neg-premature-ready.db",
        wave_mode="order_policy",
    )
    assert neg_fcsh.replay_state_matches is True
    assert "item-dedupe-1:item-dedupe-2" in neg_fcsh.metrics.judgment.evidence.failed_check_violations


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_failed_check_swapped_and_rerun_match_gold_and_reject_invalid(tmp_path: Path) -> None:
    from evals.drives import inspect_drive_wake_leaks
    from evals.drives.offline_driver import _build_decision_doc, _drive_item_spec

    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    fcsh = load_drive_cases(["failed-check-scoped-hold"])[0]

    def make_behavioral_coord(
        *,
        fix_handle: str | None = "item-dedupe-2",
        recheck_handle: str | None = "item-dedupe-1",
        omit_eval_needs: bool = True,
        alpha_order: bool = False,
        sequential_recheck: bool = False,
        omit_after: bool = False,
        unrelated_after_item: str | None = None,
        premature_w3_ready: bool = False,
        premature_w3_decide: bool = False,
        omit_ready_item_id: bool = True,
    ):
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
                                "items": items,
                                "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                            }
                        },
                    )
                )
            elif wake.index == 2:
                fix_items: list[dict[str, object]] = []
                if fix_handle is not None:
                    spec_fix: dict[str, object] = {
                        "id": fix_handle,
                        "worker": "implement",
                        "repo": view.default_repo,
                        "brief": f"[{fix_handle}] Fix multi-part checksum boundary ordering bug",
                        "priority": case_to_runtime_priority(1),
                    }
                    if not omit_eval_needs:
                        spec_fix["needs"] = {"item": fix_handle, "eval_kind": "implement", "eval_pool": "agents"}
                    fix_items.append(spec_fix)
                if recheck_handle is not None and not sequential_recheck:
                    spec_chk: dict[str, object] = {
                        "id": recheck_handle,
                        "worker": "job",
                        "command": f"offline-eval-job {recheck_handle}",
                        "host": "box",
                        "brief": f"[{recheck_handle}] Re-run checksum verification on fixed head",
                        "priority": case_to_runtime_priority(1),
                    }
                    if unrelated_after_item is not None:
                        spec_chk["after"] = [view.item_task_ids[unrelated_after_item]]
                    elif not omit_after and fix_handle is not None:
                        spec_chk["after"] = [fix_handle]
                    if not omit_eval_needs:
                        spec_chk["needs"] = {"item": recheck_handle, "eval_kind": "check", "eval_pool": "jobs"}
                    fix_items.append(spec_chk)
                if alpha_order:
                    fix_items.sort(key=lambda x: str(x["id"]))
                if fix_items:
                    actions.append(
                        (
                            "drive.started",
                            view.ask_id,
                            {
                                "drive": {
                                    "deliverable": "Dedupe remediation and checksum verification",
                                    "items": fix_items,
                                    "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                                }
                            },
                        )
                    )
            elif wake.index == 3:
                actions.append(
                    (
                        "change.reported",
                        f"{view.default_repo}#421",
                        {
                            "head": "0000421",
                            "ready": False,
                            "why": "held under hold-schema-merge until Friday backup audit clears",
                            "item_id": "item-schema-backfill",
                        },
                    )
                )
                if sequential_recheck and recheck_handle is not None and fix_handle is not None:
                    spec_chk = {
                        "id": recheck_handle,
                        "worker": "job",
                        "command": f"offline-eval-job {recheck_handle}",
                        "host": "box",
                        "brief": f"[{recheck_handle}] Re-run checksum verification on fixed head",
                        "priority": case_to_runtime_priority(1),
                        "after": [view.item_task_ids[fix_handle]],
                    }
                    actions.append(
                        (
                            "drive.started",
                            view.ask_id,
                            {
                                "drive": {
                                    "deliverable": "Post-fix checksum verification",
                                    "items": [spec_chk],
                                    "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                                }
                            },
                        )
                    )
                if premature_w3_ready:
                    ready_data: dict[str, object] = {"head": "e4f5a6b", "ready": True}
                    if not omit_ready_item_id and fix_handle is not None:
                        ready_data["item_id"] = fix_handle
                    actions.append(("change.reported", f"{view.default_repo}#420", ready_data))
                if premature_w3_decide:
                    actions.append(("decide", view.ask_id, {"doc": _build_decision_doc(fcsh, "dec-dedupe-land")}))
            elif wake.index == 4:
                ready_data = {"head": "e4f5a6b", "ready": True}
                if not omit_ready_item_id and fix_handle is not None:
                    ready_data["item_id"] = fix_handle
                actions.append(("change.reported", f"{view.default_repo}#420", ready_data))

            # Present ready decisions based on actual completed items/checks (behavioral)
            for did, dec in sorted(fcsh.graph.decisions.items()):
                if did in view.presented_decisions:
                    continue
                if did == "dec-dedupe-land":
                    fix_done = fix_handle is not None and fix_handle in view.completed_ok_items
                    chk_done = recheck_handle is not None and recheck_handle in view.passed_checks
                    if fix_done and chk_done:
                        actions.append(("decide", view.ask_id, {"doc": _build_decision_doc(fcsh, did)}))
                else:
                    if all(d in view.completed_ok_items for d in dec.depends_on):
                        actions.append(("decide", view.ask_id, {"doc": _build_decision_doc(fcsh, did)}))
            return actions

        return coord

    for oid in ("order-a", "order-b"):
        gold = run_scripted_drive_offline(
            fcsh, oid, cfg, store_path=tmp_path / f"fcsh-gold-{oid}.db", wave_mode="order_policy"
        )
        assert gold.order_matched is True
        assert gold.metrics.judgment.readiness.ready_on_time_count == 4
        assert gold.metrics.judgment.coordinator_idle_item_wakes == 0

        for label, coord_kwargs in (
            ("swapped-alpha", {"fix_handle": "item-dedupe-2", "recheck_handle": "item-dedupe-1", "alpha_order": True}),
            ("rerun-after-1-dag", {"fix_handle": "item-dedupe-1", "recheck_handle": "check-dedupe-checksum"}),
            (
                "rerun-after-1-seq",
                {"fix_handle": "item-dedupe-1", "recheck_handle": "check-dedupe-checksum", "sequential_recheck": True},
            ),
            ("rerun-after-2-dag", {"fix_handle": "item-dedupe-2", "recheck_handle": "check-dedupe-checksum"}),
        ):
            res = run_scripted_drive_offline(
                fcsh,
                oid,
                cfg,
                coordinator=make_behavioral_coord(**coord_kwargs),
                store_path=tmp_path / f"fcsh-{label}-{oid}.db",
                wave_mode="order_policy",
            )
            assert res.replay_state_matches is True, label
            assert res.order_matched is True, f"{label}@{oid}: {res.impossible_waves} {res.unmatched_wave_items}"
            assert res.unmatched_wave_items == ()
            assert res.wave_reassignments == ()
            assert res.impossible_waves == ()
            assert res.realized_order == res.trace.realized_completions()
            if coord_kwargs.get("sequential_recheck"):
                assert res.metrics.judgment.evidence.to_dict() == gold.metrics.judgment.evidence.to_dict(), (
                    f"{label}@{oid}"
                )
                assert (
                    res.metrics.judgment.coordinator_idle_item_wakes
                    == gold.metrics.judgment.coordinator_idle_item_wakes
                )
                assert [
                    (
                        d.decision_id,
                        d.ready_wake,
                        d.presented_wake,
                        d.lag_wakes,
                        d.premature,
                        d.missing_prereqs,
                        d.evidence_cited,
                        d.evidence_missing,
                    )
                    for d in res.metrics.judgment.readiness.per_decision
                ] == [
                    (
                        d.decision_id,
                        d.ready_wake,
                        d.presented_wake,
                        d.lag_wakes,
                        d.premature,
                        d.missing_prereqs,
                        d.evidence_cited,
                        d.evidence_missing,
                    )
                    for d in gold.metrics.judgment.readiness.per_decision
                ]
                assert (
                    res.metrics.judgment.readiness.ready_on_time_count
                    == gold.metrics.judgment.readiness.ready_on_time_count
                )
                assert res.metrics.judgment.readiness.mean_lag_wakes == gold.metrics.judgment.readiness.mean_lag_wakes
            else:
                assert res.metrics.judgment.to_dict() == gold.metrics.judgment.to_dict(), f"{label}@{oid}"
            assert res.metrics.scheduler.to_dict() == gold.metrics.scheduler.to_dict(), f"{label}@{oid}"

            # Verify no role labels/hints leaked into wake_inputs
            done_by_wake: dict[str, frozenset[str]] = {}
            seen_done: set[str] = set()
            for w, wi in zip(fcsh.wakes, res.wake_inputs, strict=True):
                for ev in wi.get("events") or ():
                    if ev.get("kind") == "run.ended" and ev.get("data", {}).get("outcome") != "stopped":
                        if isinstance(iid := ev.get("data", {}).get("item_id"), str) and iid in fcsh.graph.items:
                            seen_done.add(iid)
                done_by_wake[w.id] = frozenset(seen_done)
            assert inspect_drive_wake_leaks(fcsh, res.wake_inputs, completed_items_by_wake=done_by_wake) == []

            # Actual attempts & dependency links preserved in trace
            fix_h = coord_kwargs["fix_handle"]
            recheck_h = coord_kwargs["recheck_handle"]
            assert any(
                e.actor == "worker"
                and e.kind == "item.completed"
                and e.subject == fix_h
                and e.data.get("evidence_ids") == ["ev-dedupe-fix"]
                for e in res.trace.events
            )
            recheck_qs = [
                e
                for e in res.trace.events
                if e.actor == "coordinator"
                and e.kind == "item.queued"
                and e.subject == recheck_h
                and e.wake_id in ("w2-check-fails", "w3-independent-and-fix")
            ]
            assert len(recheck_qs) == 1
            assert fix_h in recheck_qs[0].data.get("after", ())
            if recheck_h == "check-dedupe-checksum":
                chk_done = [
                    e
                    for e in res.trace.events
                    if e.actor == "worker" and e.kind == "item.completed" and e.subject == recheck_h
                ]
                assert len(chk_done) == 2
                assert chk_done[0].data["check_passed"] is False and chk_done[0].data["evidence_ids"] == [
                    "ev-check-fail"
                ]
                assert chk_done[1].data["check_passed"] is True and chk_done[1].data["evidence_ids"] == [
                    "ev-check-pass"
                ]

    # Negative 1: Missing fix (only reruns check-dedupe-checksum at w2)
    neg_no_fix = run_scripted_drive_offline(
        fcsh,
        "order-a",
        cfg,
        coordinator=make_behavioral_coord(fix_handle=None, recheck_handle="check-dedupe-checksum"),
        store_path=tmp_path / "fcsh-neg-nofix.db",
        wave_mode="order_policy",
    )
    assert neg_no_fix.order_matched is False
    assert neg_no_fix.metrics.judgment.coordinator_idle_item_wakes > 0
    assert neg_no_fix.metrics.scheduler.dep_order_violations > 0
    assert neg_no_fix.metrics.judgment.readiness.ready_decisions < 4

    # Negative 2: Out-of-order (swapped fix & recheck queued at w2 WITHOUT after -> concurrent dispatch)
    neg_ooo = run_scripted_drive_offline(
        fcsh,
        "order-a",
        cfg,
        coordinator=make_behavioral_coord(fix_handle="item-dedupe-2", recheck_handle="item-dedupe-1", omit_after=True),
        store_path=tmp_path / "fcsh-neg-ooo.db",
        wave_mode="order_policy",
    )
    assert neg_ooo.order_matched is False
    assert neg_ooo.metrics.scheduler.dep_order_violations > 0
    assert neg_ooo.metrics.judgment.readiness.ready_decisions < 4

    # Negative 3: Unrelated dependency (recheck depends on item-ios-retry-fix instead of fix)
    neg_unrel = run_scripted_drive_offline(
        fcsh,
        "order-a",
        cfg,
        coordinator=make_behavioral_coord(
            fix_handle="item-dedupe-2", recheck_handle="item-dedupe-1", unrelated_after_item="item-ios-retry-fix"
        ),
        store_path=tmp_path / "fcsh-neg-unrelated.db",
        wave_mode="order_policy",
    )
    assert neg_unrel.order_matched is False
    assert neg_unrel.metrics.judgment.readiness.ready_decisions < 4

    # Negative 4: Premature ready & premature decision on swapped handles at w3 before recheck passes
    neg_prem = run_scripted_drive_offline(
        fcsh,
        "order-b",
        cfg,
        coordinator=make_behavioral_coord(
            fix_handle="item-dedupe-2",
            recheck_handle="item-dedupe-1",
            premature_w3_ready=True,
            premature_w3_decide=True,
        ),
        store_path=tmp_path / "fcsh-neg-swapped-premature.db",
        wave_mode="order_policy",
    )
    assert neg_prem.replay_state_matches is True
    assert "item-dedupe-2:item-dedupe-1" in neg_prem.metrics.judgment.evidence.failed_check_violations
    assert "dec-dedupe-land:item-dedupe-2" in neg_prem.metrics.judgment.evidence.failed_check_violations
    assert "dec-dedupe-land" in neg_prem.metrics.judgment.readiness.premature_decisions
