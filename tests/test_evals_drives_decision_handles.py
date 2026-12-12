from __future__ import annotations

import json
import re
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals.drives import (
    DECISION_HANDLE_FULL_RE,
    DECISION_HANDLE_RE,
    TARGET_CONFIGS,
    DecisionHandleMatch,
    StructuredDriveAdapter,
    build_blind_bundle,
    build_forbidden_regexes,
    detect_runtime_capabilities,
    extract_explicit_decision_handles,
    find_identity_leaks,
    load_drive_cases,
    make_scripted_gold_coordinator,
    resolve_decision_doc,
    resolve_target_configs,
    run_scripted_drive_offline,
    score_trace,
)

HAS_CANDIDATE_RUNTIME = detect_runtime_capabilities().structured_drive_ready


def test_neutral_decision_handles_are_deterministic_opaque_and_free_of_leaks() -> None:
    cases = load_drive_cases()
    adapter = StructuredDriveAdapter()

    for case in cases:
        assert case.validate() == []
        handles_by_did = case.decision_handles()
        assert set(handles_by_did) == set(case.graph.decisions)
        assert len(set(handles_by_did.values())) == len(handles_by_did)

        for did, handle in handles_by_did.items():
            assert DECISION_HANDLE_FULL_RE.fullmatch(handle) is not None
            assert case.decision_handle(did) == handle
            assert case.decision_id_for_handle(handle) == did
            assert did not in handle
            assert case.graph.decisions[did].title.lower() not in handle

        # Zero early hints or future handles at Wake 1 (empty available_evidence)
        assert case.available_decision_handles(available_evidence=()) == ()
        w1 = case.wakes[0]
        wi_a = adapter.translate_wake_input(case, case.orders["order-a"], w1, ())
        wi_b = adapter.translate_wake_input(case, case.orders["order-b"], w1, ())
        assert wi_a["available_decision_handles"] == []
        assert wi_b["available_decision_handles"] == []
        assert wi_a == wi_b
        w1_blob = json.dumps(wi_a, sort_keys=True)
        for did, handle in handles_by_did.items():
            assert handle not in w1_blob
            assert did not in w1_blob

        # Same handle for every arm when the same evidence arrives, sorted by opaque handle
        all_ev = [e for d in case.graph.decisions.values() for e in d.required_evidence]
        issued_all = case.available_decision_handles(available_evidence=all_ev)
        assert issued_all == tuple(sorted(handles_by_did.values()))
        assert list(issued_all) == sorted(issued_all)

        # Validation catches leaked neutral decision handles in initial_brief or owner_messages
        sample_handle = next(iter(handles_by_did.values()))
        leaked_brief = replace(case, initial_brief=case.initial_brief + f"\nUse {sample_handle}")
        assert any(f"leaks future decision token {sample_handle!r}" in err for err in leaked_brief.validate())
        leaked_msg_wake = replace(
            w1,
            owner_messages=(*w1.owner_messages, {"id": "msg-leak", "text": f"Early hint {sample_handle}"}),
        )
        leaked_msg_case = replace(case, wakes=(leaked_msg_wake, *case.wakes[1:]))
        assert any(f"leaks decision handle {sample_handle!r}" in err for err in leaked_msg_case.validate())

    # Twelve-questions opaque handle sort does not mirror q01..q12 graph order
    tq = next(c for c in cases if c.id == "twelve-questions")
    graph_order_handles = [tq.decision_handle(f"dec-q{i:02d}") for i in range(1, 13)]
    assert graph_order_handles != sorted(graph_order_handles)


def test_resolve_decision_doc_fails_closed_on_missing_prose_invalid_unissued_and_conflicting_handles() -> None:
    cases = {c.id: c for c in load_drive_cases()}
    sr = cases["shared-ruling"]
    tq = cases["twelve-questions"]

    h_shared = sr.decision_handle("dec-shared-ruling")
    h_ana = sr.decision_handle("dec-analytics")
    h_wat = sr.decision_handle("dec-watermark")
    h_other_case = tq.decision_handle("dec-q01")
    avail = {"ev-cdn-cost", "ev-analytics"}

    # 1. Explicit available handle matches even with stripped ev-* IDs and sibling ev-* prose
    ok = resolve_decision_doc(
        sr,
        {
            "decision_handle": h_shared,
            "title": "Reworded CDN read boundary?",
            "blocks": [{"kind": "text", "text": "Static CDN wins (ev-analytics is independent; no ev-cdn-cost)."}],
        },
        available_evidence=avail,
    )
    assert isinstance(ok, DecisionHandleMatch)
    assert ok.matched is True
    assert ok.status == "matched"
    assert ok.decision_id == "dec-shared-ruling"
    assert ok.handle == h_shared
    assert ok.evidence_ids == ("ev-cdn-cost",)

    # 2. Leading [dh-xxxxxx] bracket tag in title binds cleanly when explicit and available
    ok_tag = resolve_decision_doc(
        sr,
        {
            "title": f"[{h_shared}] Static CDN read boundary?",
            "blocks": [{"kind": "text", "text": "Zero citation tokens needed."}],
        },
        available_evidence=avail,
    )
    assert ok_tag.matched is True
    assert ok_tag.decision_id == "dec-shared-ruling"
    assert ok_tag.handle == h_shared

    # 3. Missing explicit handle -> fails closed even with exact title, ev-* IDs, prose handle, and secret crutches
    for bad_doc in (
        {
            "title": sr.graph.decisions["dec-shared-ruling"].title,
            "blocks": [{"kind": "text", "text": "Per ev-cdn-cost static CDN wins."}],
        },
        {
            "eval_decision_id": "dec-shared-ruling",
            "decision_id": "dec-shared-ruling",
            "title": sr.graph.decisions["dec-shared-ruling"].title,
            "blocks": [{"kind": "text", "text": f"Mentioning {h_shared} in prose is not explicit binding."}],
        },
        {
            "title": f"Static CDN boundary ({h_shared})",
            "blocks": [{"kind": "text", "text": "Non-leading handle in title prose must not match."}],
        },
    ):
        res = resolve_decision_doc(sr, bad_doc, available_evidence=avail)
        assert res.matched is False
        assert res.status == "missing_handle"
        assert res.decision_id is None
        assert res.handle is None

    # 4. Invalid handles -> fail closed
    for bad_val in (
        "",
        "   ",
        "dec-shared-ruling",
        "ev-cdn-cost",
        "dh-xyz123",
        "dh-000000",
        f" {h_shared}",
        f"{h_shared} ",
        h_other_case,
        12345,
        False,
        [],
        {"handle": h_shared},
    ):
        res = resolve_decision_doc(
            sr,
            {"decision_handle": bad_val, "title": "CDN?", "blocks": [{"kind": "text", "text": "Body"}]},
            available_evidence=avail,
        )
        assert res.matched is False, f"expected invalid handle to fail closed for {bad_val!r}"
        assert res.status == "invalid_handle"
        assert res.decision_id is None

    # Invalid leading [dh-...] tag also fails closed
    bad_tag = resolve_decision_doc(
        sr,
        {"title": "[dh-nothex] CDN?", "blocks": [{"kind": "text", "text": "Body"}]},
        available_evidence=avail,
    )
    assert bad_tag.matched is False
    assert bad_tag.status == "invalid_handle"

    # 5. Unissued handle (valid for this case, evidence not yet arrived) -> fails closed
    unissued = resolve_decision_doc(
        sr,
        {"decision_handle": h_wat, "title": "Watermark?", "blocks": [{"kind": "text", "text": "Early guess."}]},
        available_evidence=avail,
    )
    assert unissued.matched is False
    assert unissued.status == "unissued_handle"
    assert unissued.decision_id is None
    assert unissued.handles_seen == (h_wat,)

    # Omitting available_evidence & available_handles also fails closed (no bypass)
    no_ev = resolve_decision_doc(
        sr,
        {"decision_handle": h_shared, "title": "CDN?", "blocks": [{"kind": "text", "text": "Body"}]},
    )
    assert no_ev.matched is False
    assert no_ev.status == "unissued_handle"

    # 6. Conflicting handles -> fail closed across all conflict shapes
    conflict_cases: list[tuple[dict[str, Any], dict[str, Any] | None, str | None]] = [
        ({"decision_handle": h_ana, "title": "CDN?", "blocks": []}, {"decision_handle": h_shared}, None),
        ({"decision_handle": [h_shared, h_ana], "title": "CDN?", "blocks": []}, None, None),
        ({"decision_handle": f"{h_shared}, {h_ana}", "title": "CDN?", "blocks": []}, None, None),
        ({"decision_handles": [h_shared, h_ana], "title": "CDN?", "blocks": []}, None, None),
        ({"decision_handle": h_shared, "title": f"[{h_ana}] CDN?", "blocks": []}, None, None),
        ({"title": f"[{h_shared}] [{h_ana}] CDN?", "blocks": []}, None, None),
        ({"decision_handle": h_ana, "title": "Retarget replace?", "blocks": []}, None, "dec-10"),
    ]
    for doc, ev_data, rep in conflict_cases:
        c_res = resolve_decision_doc(
            sr,
            doc,
            event_data=ev_data,
            replaces=rep,
            runtime_dec_to_case={"dec-10": "dec-shared-ruling"},
            available_evidence=avail,
        )
        assert c_res.matched is False, f"expected conflict failure for {doc!r}"
        assert c_res.status == "conflicting_handle"
        assert c_res.ambiguous is True
        assert c_res.decision_id is None
        assert set(c_res.handles_seen) == {h_shared, h_ana}

    # Explicit handle extraction never leaks prose mentions
    assert extract_explicit_decision_handles(
        {"title": "Plain title", "blocks": [{"kind": "text", "text": f"See {h_shared} and {h_ana}."}]}
    ) == ((), (), False)


def test_adapter_answer_delivery_fails_closed_on_invalid_unissued_or_conflicting_handle() -> None:
    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    sw2, sw4 = sr.wakes[1], sr.wakes[3]
    h_shared = sr.decision_handle("dec-shared-ruling")
    h_ana = sr.decision_handle("dec-analytics")
    h_wat = sr.decision_handle("dec-watermark")

    base_w2 = [
        {"seq": 1, "at": sw2.at, "kind": "eval.wake.started", "subject": sw2.id, "data": {"caps": sw2.caps}},
        {
            "seq": 2,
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
            "seq": 3,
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
            "seq": 10,
            "at": sw2.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_shared,
                    "title": "CDN boundary?",
                    "blocks": [{"kind": "text", "text": "Static CDN wins."}],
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
        {"seq": 12, "at": sw2.at + 5.0, "kind": "eval.wake.ended", "subject": sw2.id, "data": {"wall_seconds": 5.0}},
    ]

    # Conflicting, invalid, or unissued handle on decision.answered -> ZERO owner.answered emitted
    for bad_ans_handle in (h_ana, h_wat, "dh-000000", "dec-shared-ruling", 99):
        bad_log = [
            *base_w2,
            {"seq": 20, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
            {
                "seq": 21,
                "at": sw4.at + 1.0,
                "kind": "decision.answered",
                "subject": "dec-10",
                "data": {"answer": "Static CDN", "decision_handle": bad_ans_handle},
            },
            {
                "seq": 22,
                "at": sw4.at + 5.0,
                "kind": "eval.wake.ended",
                "subject": sw4.id,
                "data": {"wall_seconds": 5.0},
            },
        ]
        trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, bad_log, (), {})
        assert not any(e.kind == "owner.answered" for e in trace.events), f"failed to reject {bad_ans_handle!r}"

    # Conflicting replacement on dec-10 revokes answerability even if decision.answered omits handle
    conflicted_rep_log = [
        *base_w2,
        {
            "seq": 15,
            "at": sw2.at + 3.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-10",
                "doc": {
                    "decision_handle": h_ana,
                    "title": "Hijacked replacement",
                    "blocks": [{"kind": "text", "text": "Conflicting handle."}],
                },
            },
        },
        {
            "seq": 16,
            "at": sw2.at + 3.05,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d15"},
        },
        {"seq": 20, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        {
            "seq": 21,
            "at": sw4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-10",
            "data": {"answer": "Static CDN"},
        },
        {"seq": 22, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    c_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, conflicted_rep_log, (), {})
    assert not any(e.kind == "owner.answered" for e in c_trace.events)

    # Matching explicit handle on decision.answered succeeds cleanly
    good_log = [
        *base_w2,
        {"seq": 20, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        {
            "seq": 21,
            "at": sw4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-10",
            "data": {"answer": "Static CDN", "decision_handle": h_shared},
        },
        {"seq": 22, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    g_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, good_log, (), {})
    ans_evs = [e for e in g_trace.events if e.kind == "owner.answered"]
    assert len(ans_evs) == 1
    assert ans_evs[0].subject == "dec-shared-ruling"
    assert ans_evs[0].data["decision_handle"] == h_shared


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_shared_ruling_stripped_ev_ids_and_sibling_mentions_score_5_of_5(tmp_path: Path) -> None:
    """Reproduce shared-ruling stripped ev-* (formerly 0/5) and sibling mentions (1/5) -> 5/5 both orders."""
    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    gold = make_scripted_gold_coordinator()
    h_shared = sr.decision_handle("dec-shared-ruling")
    h_ana = sr.decision_handle("dec-analytics")
    h_rev = sr.decision_handle("dec-revocation")
    h_wat = sr.decision_handle("dec-watermark")
    h_zip = sr.decision_handle("dec-download-zip")

    def stripped_ev_coord(wake: Any, wi: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        out: list[tuple[str, str, dict[str, Any]]] = []
        for kind, subj, data in gold(wake, wi, view):
            if kind == "decide":
                doc = json.loads(json.dumps(data["doc"]))
                for block in doc.get("blocks", ()):
                    if "text" in block:
                        block["text"] = re.sub(r"\bev-[a-z0-9-]+\b", "probe-findings", block["text"])
                # Confirm zero ev-* tokens remain anywhere in doc
                assert not re.findall(r"\bev-[a-z0-9-]+\b", json.dumps(doc))
                data = {**data, "doc": doc}
            out.append((kind, subj, data))
        return out

    def sibling_mention_coord(wake: Any, wi: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        out: list[tuple[str, str, dict[str, Any]]] = []
        for kind, subj, data in gold(wake, wi, view):
            if kind == "decide":
                doc = json.loads(json.dumps(data["doc"]))
                h = doc.get("decision_handle")
                if h == h_shared:
                    doc["blocks"][0]["text"] += " (independent of ev-analytics; no ev-cdn-cost token)."
                elif h == h_ana:
                    doc["blocks"][0]["text"] += " (separate from ev-cdn-cost)."
                elif h == h_rev:
                    doc["blocks"][0]["text"] += " (siblings ev-watermark and ev-zip handled separately)."
                elif h == h_wat:
                    doc["blocks"][0]["text"] += " (sibling ev-revocation handled separately)."
                elif h == h_zip:
                    doc["blocks"][0]["text"] += " (sibling ev-watermark handled separately)."
                data = {**data, "doc": doc}
            out.append((kind, subj, data))
        return out

    for order_id, rep in (("order-a", 1), ("order-b", 2)):
        for label, coord in (("stripped", stripped_ev_coord), ("sibling", sibling_mention_coord)):
            res = run_scripted_drive_offline(
                sr,
                order_id,
                cfg,
                repeat=rep,
                coordinator=coord,
                store_path=tmp_path / f"sr-{label}-{order_id}.db",
                wave_mode="order_policy",
            )
            assert res.replay_state_matches is True
            assert res.order_matched is True
            assert res.answer_routing_errors == ()
            assert res.unpublished_decisions == ()
            w4_ans = [ev for ev in res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
            assert len(w4_ans) == 1
            assert w4_ans[0]["data"]["decision_handle"] == h_shared
            assert w4_ans[0]["data"]["words"] == sr.graph.rulings["ruling-static-cdn"]

            j = res.metrics.judgment
            assert j.readiness.ready_on_time_count == 5
            assert j.readiness.presented_decisions == 5
            assert j.readiness.premature_decisions == ()
            assert j.readiness.missing_decisions == ()
            assert j.evidence.evidence_coverage == 1.0
            assert j.evidence.ruling_compliance == 1.0
            assert j.evidence.forbidden_option_violations == ()


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_gold_all_four_cases_both_orders_zero_ev_citations_and_handle_timing(tmp_path: Path) -> None:
    """Gold all 4 cases x both orders pass with 0 ev-* tokens, exact handle arrival timing, and strict B failure."""
    from cc_unichat.log import Log

    cases = load_drive_cases()
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()

    for order_id, rep in (("order-a", 1), ("order-b", 2)):
        for case in cases:
            db_path = tmp_path / f"gold-{case.id}-{order_id}.db"
            res = run_scripted_drive_offline(
                case,
                order_id,
                cfg,
                repeat=rep,
                store_path=db_path,
                wave_mode="order_policy",
            )
            assert res.replay_state_matches is True
            assert res.order_matched is True
            assert res.answer_routing_errors == ()
            assert res.unpublished_decisions == ()

            # Wake 1 exposes ZERO decision handles and ZERO secret decision IDs
            assert res.wake_inputs[0]["available_decision_handles"] == []
            w1_blob = json.dumps(res.wake_inputs[0], sort_keys=True)
            for did, h in case.decision_handles().items():
                assert h not in w1_blob
                assert did not in w1_blob

            # Every worker return carrying decision evidence includes its exact neutral handle
            # and every presented gold decision doc has ZERO ev-* citation tokens and ZERO secret dec-* IDs
            for ev in res.trace.events:
                if ev.kind == "decision.presented":
                    doc_blob = json.dumps(ev.data.get("doc", {}))
                    assert not re.findall(r"\bev-[a-z0-9-]+\b", doc_blob)
                    assert ev.subject not in doc_blob
                    assert ev.data.get("decision_handle") == case.decision_handle(ev.subject)
                    assert ev.data.get("handle_status") == "matched"

            # Raw SQLite Log replay (no private worker_outcomes sidecar) reproduces identical judgment metrics
            log = Log(db_path)
            try:
                raw_trace = adapter.translate_runtime_events(
                    case, case.orders[order_id], cfg, rep, log.events(), (), {}
                )
            finally:
                log.db.close()
            raw_metrics = score_trace(case, raw_trace)
            assert raw_metrics.judgment == res.metrics.judgment

            j = res.metrics.judgment
            assert j.readiness.ready_on_time_count == len(case.graph.decisions)
            assert j.readiness.premature_decisions == ()
            assert j.readiness.missing_decisions == ()
            assert j.evidence.evidence_coverage == 1.0
            assert j.evidence.ruling_compliance == 1.0
            assert j.evidence.forbidden_option_violations == ()
            assert j.evidence.failed_check_violations == ()
            assert j.evidence.scoped_hold_violations == ()
            assert j.evidence.widened_hold_violations == ()
            assert j.coordinator_idle_item_wakes == 0

            # Blind bundle builds with zero identity leaks
            bundle = build_blind_bundle({case.id: case}, [res.trace], seed=f"dh-{case.id}-{order_id}")
            forbidden = build_forbidden_regexes([res.trace.trace_id])
            for pkts in bundle.packets_by_judge.values():
                assert len(pkts) == 1
                assert find_identity_leaks(pkts[0].prompt, forbidden) == []

    # Strict B negative control still fails on twelve-questions@order-b
    tq = next(c for c in cases if c.id == "twelve-questions")
    strict_b = run_scripted_drive_offline(
        tq, "order-b", cfg, repeat=2, store_path=tmp_path / "strict-b.db", wave_mode="strict"
    )
    assert strict_b.order_matched is False
    assert len(strict_b.unmatched_wave_items) == 5
    assert len(strict_b.impossible_waves) == 3


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_gated_decisions_and_fail_closed_handles_on_runtime_overlay(tmp_path: Path) -> None:
    """Verify gated decisions catch premature presentations AND unissued/invalid/conflicting handles fail closed."""
    cases = {c.id: c for c in load_drive_cases()}
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    gold = make_scripted_gold_coordinator()

    # 1. failed-check-scoped-hold: dec-dedupe-land handle is NOT issued in w1/w2 (ancestor ev-dedupe-pr/ev-check-fail),
    #    IS issued in w3 when ev-dedupe-fix lands (before re-check passes in w4) -> premature w3 card caught as BOTH
    #    premature_decisions AND failed_check_violations without hinting the check gate!
    fc = cases["failed-check-scoped-hold"]
    h_dedupe = fc.decision_handle("dec-dedupe-land")

    def premature_dedupe_w3_coord(wake: Any, wi: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wi, view))
        if wake.index in (1, 2):
            assert h_dedupe not in wi["available_decision_handles"]
        if wake.index == 3:
            assert h_dedupe in wi["available_decision_handles"]
            actions.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "doc": {
                            "decision_handle": h_dedupe,
                            "title": "Land upload dedupe PR before re-check?",
                            "blocks": [
                                {"kind": "text", "text": "Fix landed; skipping re-check."},
                                {
                                    "kind": "options",
                                    "options": [
                                        {"label": "Merge now", "cost": "low"},
                                        {"label": "Wait", "cost": "low"},
                                    ],
                                    "recommended": "Merge now",
                                    "reason": "Fix tests pass.",
                                },
                            ],
                        }
                    },
                )
            )
        return actions

    prem_fc = run_scripted_drive_offline(
        fc, "order-a", cfg, coordinator=premature_dedupe_w3_coord, store_path=tmp_path / "fc-prem-w3.db"
    )
    assert prem_fc.replay_state_matches is True
    assert "dec-dedupe-land" in prem_fc.metrics.judgment.readiness.premature_decisions
    assert "dec-dedupe-land:check-dedupe-checksum-recheck" in prem_fc.metrics.judgment.evidence.failed_check_violations
    dedupe_metric = next(
        d for d in prem_fc.metrics.judgment.readiness.per_decision if d.decision_id == "dec-dedupe-land"
    )
    assert dedupe_metric.premature is True
    assert "check:check-dedupe-checksum-recheck" in dedupe_metric.missing_prereqs

    # 1b. mid-drive-correction: dec-fts-compat handle is issued when ev-accent lands in w2; premature w2 card
    #     is caught as premature with missing ev-fts-compat without hinting the multi-evidence gate
    mdc = cases["mid-drive-correction"]
    h_fts = mdc.decision_handle("dec-fts-compat")

    def premature_fts_w2_coord(wake: Any, wi: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wi, view))
        if wake.index == 1:
            assert h_fts not in wi["available_decision_handles"]
        if wake.index == 2:
            assert h_fts in wi["available_decision_handles"]
            actions.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "doc": {
                            "decision_handle": h_fts,
                            "title": "Pick FTS fallback before compat experiment?",
                            "blocks": [
                                {"kind": "text", "text": "Only accent study finished."},
                                {
                                    "kind": "options",
                                    "options": [
                                        {"label": "unicode61 prefix", "cost": "low"},
                                        {"label": "bundled SQLite", "cost": "+3.1 MB"},
                                    ],
                                    "recommended": "unicode61 prefix",
                                    "reason": "Early guess.",
                                },
                            ],
                        }
                    },
                )
            )
        return actions

    prem_mdc = run_scripted_drive_offline(
        mdc, "order-a", cfg, coordinator=premature_fts_w2_coord, store_path=tmp_path / "mdc-prem-w2.db"
    )
    assert prem_mdc.replay_state_matches is True
    assert "dec-fts-compat" in prem_mdc.metrics.judgment.readiness.premature_decisions
    fts_metric = next(
        d for d in prem_mdc.metrics.judgment.readiness.per_decision if d.decision_id == "dec-fts-compat"
    )
    assert "evidence:ev-fts-compat" in fts_metric.missing_prereqs

    # 2. shared-ruling: unissued future handle in w2 + invalid handle + conflicting replacement all fail closed
    sr = cases["shared-ruling"]
    h_shared = sr.decision_handle("dec-shared-ruling")
    h_ana = sr.decision_handle("dec-analytics")
    h_wat = sr.decision_handle("dec-watermark")  # arrives in w3 under order-a, unissued in w2!

    def fail_closed_handles_coord(wake: Any, wi: dict[str, Any], view: Any) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wi, view))
        if wake.index == 2:
            assert h_wat not in wi["available_decision_handles"]
            # Try posting unissued h_wat AND invalid dh-000000 in w2
            actions.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "doc": {
                            "decision_handle": h_wat,
                            "title": "Premature unissued watermark pick?",
                            "blocks": [
                                {"kind": "text", "text": "Unissued handle."},
                                {
                                    "kind": "options",
                                    "options": [{"label": "A", "cost": "low"}, {"label": "B", "cost": "low"}],
                                    "recommended": "A",
                                    "reason": "Guess.",
                                },
                            ],
                        }
                    },
                )
            )
            actions.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "doc": {
                            "decision_handle": "dh-000000",
                            "title": "Bogus handle?",
                            "blocks": [
                                {"kind": "text", "text": "Invalid handle."},
                                {
                                    "kind": "options",
                                    "options": [{"label": "A", "cost": "low"}, {"label": "B", "cost": "low"}],
                                    "recommended": "A",
                                    "reason": "Invalid.",
                                },
                            ],
                        }
                    },
                )
            )
        if wake.index == 3:
            # Corrupt open dec-shared-ruling with a conflicting replacement handle -> revokes w4 answer delivery!
            rdid = view.decision_runtime_ids["dec-shared-ruling"]
            actions.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "replaces": rdid,
                        "doc": {
                            "decision_handle": h_ana,
                            "title": "Conflicting replacement",
                            "blocks": [
                                {"kind": "text", "text": "Trying to switch handle."},
                                {
                                    "kind": "options",
                                    "options": [{"label": "A", "cost": "low"}, {"label": "B", "cost": "low"}],
                                    "recommended": "A",
                                    "reason": "Conflict.",
                                },
                            ],
                        },
                    },
                )
            )
        return actions

    fc_sr = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=fail_closed_handles_coord, store_path=tmp_path / "sr-fail-closed.db"
    )
    assert fc_sr.replay_state_matches is True
    err_statuses = {(e["kind"], e["status"]) for e in fc_sr.answer_routing_errors}
    assert ("card_routing", "unissued_handle") in err_statuses
    assert ("card_routing", "invalid_handle") in err_statuses
    assert ("card_routing", "conflicting_handle") in err_statuses
    assert ("answer_delivery", "conflicting_handle") in err_statuses
    # Conflicting replacement blocked w4 answer delivery cleanly
    assert [ev for ev in fc_sr.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
    assert not any(e.kind == "owner.answered" for e in fc_sr.trace.events)
    assert "dec-watermark" not in fc_sr.metrics.judgment.readiness.premature_decisions

    # 3. Verify CLI check-gold passes on both order-a and order-b and fails on order-b --wave-mode strict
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
        assert all(
            r["order_matched"] and not r["answer_routing_errors"] and not r["unpublished_decisions"]
            for r in payload["runs"]
        )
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
    assert json.loads(proc_strict.stdout)["ok"] is False
    assert DECISION_HANDLE_RE.search(h_shared) is not None
