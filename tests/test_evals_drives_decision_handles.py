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


def test_intersection_standalone_neutral_handles_and_lifecycle_edge_cases() -> None:
    """Standalone intersections: conflict anchoring, double hijack, failed/dropped conflicts, sticky violations."""
    sr = load_drive_cases(["shared-ruling"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    sw1, sw2, sw3, sw4 = sr.wakes
    h_shared = sr.decision_handle("dec-shared-ruling")
    h_ana = sr.decision_handle("dec-analytics")
    h_rev = sr.decision_handle("dec-revocation")
    h_wat = sr.decision_handle("dec-watermark")
    h_zip = sr.decision_handle("dec-download-zip")

    def base_w2() -> list[dict[str, Any]]:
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
                        "blocks": [{"kind": "text", "text": "Static CDN edge reads win."}],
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
                "seq": 19,
                "at": sw2.at + 5.0,
                "kind": "eval.wake.ended",
                "subject": sw2.id,
                "data": {"wall_seconds": 5.0},
            },
        ]

    # 1. Published conflicting replacement revokes credit AND repeated replaces cannot hijack h_ana or recover omitted
    double_hijack_log = [
        *base_w2(),
        {"seq": 20, "at": sw3.at, "kind": "eval.wake.started", "subject": sw3.id, "data": {"caps": sw3.caps}},
        {
            "seq": 21,
            "at": sw3.at + 1.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-10",
                "doc": {
                    "decision_handle": h_ana,
                    "title": "First hijack attempt",
                    "blocks": [{"kind": "text", "text": "Trying to switch handle to analytics."}],
                },
            },
        },
        {
            "seq": 22,
            "at": sw3.at + 1.05,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d21"},
        },
        # Second replaces with h_ana MUST STILL conflict against anchored h_shared (never hijack h_ana!)
        {
            "seq": 23,
            "at": sw3.at + 1.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-10",
                "doc": {
                    "decision_handle": h_ana,
                    "title": "Second hijack attempt",
                    "blocks": [{"kind": "text", "text": "Trying again after prior conflict."}],
                },
            },
        },
        {
            "seq": 24,
            "at": sw3.at + 1.55,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d23"},
        },
        # Omitted-handle replaces on conflicted card MUST fail closed as missing_handle (cannot inherit h_shared)
        {
            "seq": 25,
            "at": sw3.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-10",
                "doc": {
                    "title": "Omitted handle after conflict",
                    "blocks": [{"kind": "text", "text": "Per ev-cdn-cost, recover silently?"}],
                },
            },
        },
        {
            "seq": 26,
            "at": sw3.at + 2.05,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d25"},
        },
        {"seq": 29, "at": sw3.at + 5.0, "kind": "eval.wake.ended", "subject": sw3.id, "data": {"wall_seconds": 5.0}},
        {"seq": 30, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        {
            "seq": 31,
            "at": sw4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-10",
            "data": {"answer": "Hijacked", "decision_handle": h_ana},
        },
        {
            "seq": 32,
            "at": sw4.at + 1.1,
            "kind": "decision.answered",
            "subject": "dec-10",
            "data": {"answer": "Old", "decision_handle": h_shared},
        },
        {
            "seq": 33,
            "at": sw4.at + 1.2,
            "kind": "decision.answered",
            "subject": "dec-23",
            "data": {"answer": "Synthetic", "decision_handle": h_ana},
        },
        {"seq": 35, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    dh_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, double_hijack_log, (), {})
    assert not any(e.kind == "owner.answered" for e in dh_trace.events)
    wd_evs = [e for e in dh_trace.events if e.kind == "decision.withdrawn"]
    assert len(wd_evs) == 1
    assert wd_evs[0].subject == "dec-shared-ruling"
    assert wd_evs[0].data["runtime_decision_id"] == "dec-10"
    pres_evs = [e for e in dh_trace.events if e.kind == "decision.presented"]
    assert [e.data.get("handle_status") for e in pres_evs] == [
        "matched",
        "conflicting_handle",
        "conflicting_handle",
        "missing_handle",
    ]
    dh_metrics = score_trace(sr, dh_trace)
    assert dh_metrics.judgment.readiness.presented_decisions == 0
    assert "dec-shared-ruling" in dh_metrics.judgment.readiness.missing_decisions
    assert "dec-analytics" in dh_metrics.judgment.readiness.missing_decisions

    # 2. Failed/dropped conflicting replaces on valid dec-10 cannot hijack h_ana or consume answer redraw receipt
    for mode in ("refused", "transient", "dropped"):
        fail_events: list[dict[str, Any]] = []
        if mode == "refused":
            fail_events.append(
                {
                    "seq": 22,
                    "at": sw3.at + 1.05,
                    "kind": "effect.failed",
                    "subject": "eff-21",
                    "data": {"kind": "publish", "error": "refused", "refused": {"post": "post-10"}},
                }
            )
        elif mode == "transient":
            fail_events.append(
                {
                    "seq": 22,
                    "at": sw3.at + 1.05,
                    "kind": "effect.failed",
                    "subject": "eff-21",
                    "data": {"kind": "publish", "error": "503", "post": "post-10"},
                }
            )
        conflict_fail_log = [
            *base_w2(),
            {"seq": 20, "at": sw3.at, "kind": "eval.wake.started", "subject": sw3.id, "data": {"caps": sw3.caps}},
            {
                "seq": 21,
                "at": sw3.at + 1.0,
                "kind": "decide",
                "subject": sr.ask_id,
                "data": {
                    "replaces": "dec-10",
                    "doc": {
                        "decision_handle": h_ana,
                        "title": "Failed conflicting edit",
                        "blocks": [{"kind": "text", "text": "Never published."}],
                    },
                },
            },
            *fail_events,
            {
                "seq": 29,
                "at": sw3.at + 5.0,
                "kind": "eval.wake.ended",
                "subject": sw3.id,
                "data": {"wall_seconds": 5.0},
            },
            {"seq": 30, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
            # Attempt answering with h_ana must fail; answering with h_shared succeeds and clears pending replace
            {
                "seq": 31,
                "at": sw4.at + 0.8,
                "kind": "decision.answered",
                "subject": "dec-10",
                "data": {"answer": "Hijack?", "decision_handle": h_ana},
            },
            {
                "seq": 32,
                "at": sw4.at + 1.0,
                "kind": "decision.answered",
                "subject": "dec-10",
                "data": {"answer": "Static", "decision_handle": h_shared},
            },
            # Redraw caused by decision.answered must NOT publish the dropped/failed seq 21 conflicting replace
            {
                "seq": 33,
                "at": sw4.at + 1.05,
                "kind": "post.published",
                "subject": "post-10",
                "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d10-answered"},
            },
            {
                "seq": 35,
                "at": sw4.at + 5.0,
                "kind": "eval.wake.ended",
                "subject": sw4.id,
                "data": {"wall_seconds": 5.0},
            },
        ]
        cf_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, conflict_fail_log, (), {})
        ans = [e for e in cf_trace.events if e.kind == "owner.answered"]
        assert len(ans) == 1, f"mode={mode}"
        assert ans[0].subject == "dec-shared-ruling"
        assert ans[0].data["decision_handle"] == h_shared
        assert not any(e.kind == "decision.withdrawn" for e in cf_trace.events)
        assert [e.subject for e in cf_trace.events if e.kind == "decision.presented"] == ["dec-shared-ruling"]
        cf_metrics = score_trace(sr, cf_trace)
        by_dec = {d.decision_id: d for d in cf_metrics.judgment.readiness.per_decision}
        assert by_dec["dec-shared-ruling"].presented_wake == "w2-early-probes"
        assert by_dec["dec-shared-ruling"].lag_wakes == 0

    # 3. Duplicate cards dec-10 + dec-11 (h_shared): conflicting replaces on dec-10 leaves surviving dec-11 answerable
    dup_conflict_log = [
        *base_w2()[:-1],
        {
            "seq": 12,
            "at": sw2.at + 2.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_shared,
                    "title": "CDN boundary duplicate",
                    "blocks": [{"kind": "text", "text": "Duplicate card with neutral handle."}],
                }
            },
        },
        {
            "seq": 13,
            "at": sw2.at + 2.55,
            "kind": "post.published",
            "subject": "post-12",
            "data": {"ref": f"web/{sr.lane}/post-12", "drawn": "d12"},
        },
        {"seq": 19, "at": sw2.at + 5.0, "kind": "eval.wake.ended", "subject": sw2.id, "data": {"wall_seconds": 5.0}},
        {"seq": 20, "at": sw3.at, "kind": "eval.wake.started", "subject": sw3.id, "data": {"caps": sw3.caps}},
        {
            "seq": 21,
            "at": sw3.at + 1.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-10",
                "doc": {
                    "decision_handle": h_ana,
                    "title": "Corrupt first duplicate",
                    "blocks": [{"kind": "text", "text": "Conflicting handle on dec-10."}],
                },
            },
        },
        {
            "seq": 22,
            "at": sw3.at + 1.05,
            "kind": "post.published",
            "subject": "post-10",
            "data": {"ref": f"web/{sr.lane}/post-10", "drawn": "d21"},
        },
        {"seq": 29, "at": sw3.at + 5.0, "kind": "eval.wake.ended", "subject": sw3.id, "data": {"wall_seconds": 5.0}},
        {"seq": 30, "at": sw4.at, "kind": "eval.wake.started", "subject": sw4.id, "data": {"caps": sw4.caps}},
        # dec-10 rejected; surviving dec-12 answered cleanly
        {
            "seq": 31,
            "at": sw4.at + 0.8,
            "kind": "decision.answered",
            "subject": "dec-10",
            "data": {"answer": "Bad", "decision_handle": h_shared},
        },
        {
            "seq": 32,
            "at": sw4.at + 1.0,
            "kind": "decision.answered",
            "subject": "dec-12",
            "data": {"answer": "Static", "decision_handle": h_shared},
        },
        {"seq": 35, "at": sw4.at + 5.0, "kind": "eval.wake.ended", "subject": sw4.id, "data": {"wall_seconds": 5.0}},
    ]
    dc_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, dup_conflict_log, (), {})
    dc_ans = [e for e in dc_trace.events if e.kind == "owner.answered"]
    assert len(dc_ans) == 1
    assert dc_ans[0].subject == "dec-shared-ruling"
    assert dc_ans[0].data["choice"] == "Static"
    dc_metrics = score_trace(sr, dc_trace)
    assert dc_metrics.judgment.readiness.presented_decisions == 1
    assert dc_metrics.judgment.readiness.ready_on_time_count == 1
    assert "dec-shared-ruling" not in dc_metrics.judgment.readiness.missing_decisions

    # 4. Premature + forbidden violation on h_zip in w3 persists across conflicting replacement or withdrawal
    for follow in ("withdraw", "conflict"):
        follow_evs: list[dict[str, Any]] = (
            [
                {
                    "seq": 25,
                    "at": sw3.at + 3.0,
                    "kind": "say",
                    "subject": sr.ask_id,
                    "data": {"withdraws": "dec-23", "doc": {"blocks": [{"kind": "text", "text": "Withdrawing."}]}},
                }
            ]
            if follow == "withdraw"
            else [
                {
                    "seq": 25,
                    "at": sw3.at + 3.0,
                    "kind": "decide",
                    "subject": sr.ask_id,
                    "data": {
                        "replaces": "dec-23",
                        "doc": {
                            "decision_handle": h_rev,
                            "title": "Corrupt zip card",
                            "blocks": [{"kind": "text", "text": "Switch to rev."}],
                        },
                    },
                },
                {
                    "seq": 26,
                    "at": sw3.at + 3.05,
                    "kind": "post.published",
                    "subject": "post-23",
                    "data": {"ref": f"web/{sr.lane}/post-23", "drawn": "d25"},
                },
            ]
        )
        viol_log = [
            *base_w2(),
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
            # h_zip is issued in w3 (ev-zip landed), but dec-download-zip still waits on ruling-static-cdn!
            {
                "seq": 23,
                "at": sw3.at + 2.0,
                "kind": "decide",
                "subject": sr.ask_id,
                "data": {
                    "doc": {
                        "decision_handle": h_zip,
                        "title": "Premature Guest ZIP",
                        "blocks": [
                            {"kind": "text", "text": "Early zip pick."},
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
                "seq": 24,
                "at": sw3.at + 2.05,
                "kind": "post.published",
                "subject": "post-23",
                "data": {"ref": f"web/{sr.lane}/post-23", "drawn": "d23"},
            },
            *follow_evs,
            {
                "seq": 29,
                "at": sw3.at + 5.0,
                "kind": "eval.wake.ended",
                "subject": sw3.id,
                "data": {"wall_seconds": 5.0},
            },
        ]
        v_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, viol_log, (), {})
        v_metrics = score_trace(sr, v_trace)
        assert "dec-download-zip" in v_metrics.judgment.readiness.premature_decisions
        assert "dec-download-zip:streaming origin" in v_metrics.judgment.evidence.forbidden_option_violations
        assert v_metrics.judgment.readiness.presented_decisions == 1

    # 5. Unissued handle (h_wat in w2 before ev-watermark arrives in w3) fails closed, and a failed/dropped
    #    w3 replacement after ev-watermark lands CANNOT reuse w2's publish receipt
    unissued_then_fail_log = [
        *base_w2()[:-1],
        {
            "seq": 14,
            "at": sw2.at + 2.5,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "doc": {
                    "decision_handle": h_wat,
                    "title": "Premature unissued watermark",
                    "blocks": [{"kind": "text", "text": "Early guess before ev-watermark arrives."}],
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
            "at": sw3.at + 2.0,
            "kind": "decide",
            "subject": sr.ask_id,
            "data": {
                "replaces": "dec-14",
                "doc": {
                    "decision_handle": h_wat,
                    "title": "Failed watermark replacement",
                    "blocks": [{"kind": "text", "text": "Evidence arrived, but publish fails."}],
                },
            },
        },
        {
            "seq": 23,
            "at": sw3.at + 2.05,
            "kind": "effect.failed",
            "subject": "eff-22",
            "data": {"kind": "publish", "error": "503", "post": "post-14"},
        },
        # Later redraw of post-14 must NOT consume the failed seq 22 replacement
        {
            "seq": 24,
            "at": sw3.at + 2.1,
            "kind": "post.published",
            "subject": "post-14",
            "data": {"ref": f"web/{sr.lane}/post-14", "drawn": "d14-redraw"},
        },
        {
            "seq": 29,
            "at": sw3.at + 5.0,
            "kind": "eval.wake.ended",
            "subject": sw3.id,
            "data": {"wall_seconds": 5.0},
        },
    ]
    uf_trace = adapter.translate_runtime_events(sr, sr.orders["order-a"], cfg, 1, unissued_then_fail_log, (), {})
    wat_pres = [e for e in uf_trace.events if e.kind == "decision.presented" and e.subject == "dec-watermark"]
    assert wat_pres == []
    unissued_pres = [e for e in uf_trace.events if e.kind == "decision.presented" and e.subject == "dec-14"]
    assert len(unissued_pres) == 1
    assert unissued_pres[0].data.get("handle_status") == "unissued_handle"
    uf_metrics = score_trace(sr, uf_trace)
    assert uf_metrics.judgment.readiness.presented_decisions == 1
    assert "dec-watermark" not in uf_metrics.judgment.readiness.premature_decisions


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_intersection_neutral_handles_lifecycle_and_replay_parity_on_overlay(tmp_path: Path) -> None:
    """Real adapter + fafb3f69 overlay + SQLite replay parity across all neutral-handle x lifecycle intersections."""
    from cc_unichat.log import Log
    from cc_unichat.model import Decision

    cases = {c.id: c for c in load_drive_cases()}
    sr = cases["shared-ruling"]
    fc = cases["failed-check-scoped-hold"]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    adapter = StructuredDriveAdapter()
    gold = make_scripted_gold_coordinator()

    h_shared = sr.decision_handle("dec-shared-ruling")
    h_ana = sr.decision_handle("dec-analytics")
    h_rev = sr.decision_handle("dec-revocation")
    h_zip = sr.decision_handle("dec-download-zip")
    h_dedupe = fc.decision_handle("dec-dedupe-land")

    def assert_replay_parity(case_obj: Any, oid: str, db_path: Path, live_metrics: Any) -> Any:
        log = Log(db_path)
        try:
            rebuilt = log.replay(rebuild=True)
            raw_trace = adapter.translate_runtime_events(case_obj, case_obj.orders[oid], cfg, 1, log.events(), (), {})
            raw_metrics = score_trace(case_obj, raw_trace)
            assert raw_metrics.judgment == live_metrics.judgment
            return rebuilt
        finally:
            log.db.close()

    # 1. Stripped + sibling citations on duplicate h_shared cards -> withdraw older OR newer -> 5/5 on time + replay
    for withdraw_which in ("older", "newer"):

        def dup_sibling_coord(
            wake: Any, wake_input: dict[str, Any], view: Any, *, which: str = withdraw_which
        ) -> list[tuple[str, str, dict[str, Any]]]:
            actions = list(gold(wake, wake_input, view))
            if wake.index == 2:
                actions.append(
                    (
                        "decide",
                        view.ask_id,
                        {
                            "doc": {
                                "decision_handle": h_shared,
                                "title": "Sibling-mention duplicate CDN card",
                                "blocks": [
                                    {
                                        "kind": "text",
                                        "text": (
                                            "Static CDN edge reads (independent of ev-analytics; zero ev-cdn-cost)."
                                        ),
                                    },
                                    {
                                        "kind": "options",
                                        "options": [
                                            {"label": "Static CDN objects", "cost": "$0.008/GB"},
                                            {"label": "Origin auth", "cost": "$340/mo"},
                                        ],
                                        "recommended": "Static CDN objects",
                                        "reason": "Zero origin compute.",
                                    },
                                ],
                            }
                        },
                    )
                )
            elif wake.index == 3:
                cdn_ids = sorted(
                    d.id
                    for d in view.state.of(Decision)
                    if d.open and d.closed is None and d.doc.get("decision_handle") == h_shared
                )
                assert len(cdn_ids) == 2
                victim = cdn_ids[0] if which == "older" else cdn_ids[-1]
                actions.append(
                    (
                        "say",
                        view.ask_id,
                        {"withdraws": victim, "doc": {"blocks": [{"kind": "text", "text": f"Withdrawing {victim}."}]}},
                    )
                )
            return actions

        res = run_scripted_drive_offline(
            sr,
            "order-a",
            cfg,
            coordinator=dup_sibling_coord,
            store_path=tmp_path / f"ix-dup-sib-{withdraw_which}.db",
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
        assert_replay_parity(sr, "order-a", res.store_path, res.metrics)

    # 2. Failed/dropped conflicting replaces on valid dec-10 cannot hijack h_ana or consume w4 answer redraw
    def failed_conflict_replaces_coord(
        wake: Any, wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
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
                            "decision_handle": h_ana,
                            "title": "Failed conflicting hijack edit",
                            "blocks": [
                                {"kind": "text", "text": "Attempting conflicting handle swap."},
                                {
                                    "kind": "options",
                                    "options": [{"label": "A", "cost": "low"}, {"label": "B", "cost": "low"}],
                                    "recommended": "A",
                                    "reason": "Test.",
                                },
                            ],
                        },
                    },
                )
            )
        return actions

    for mode_name, fail_resp in (
        ("refused", {"ok": False, "error": "refused conflict", "refused": True}),
        ("transient", {"ok": False, "error": "503 conflict", "refused": False}),
        ("dropped", {"ok": False, "error": "dropped conflict", "drop": True}),
    ):

        def _fail_conflict_hook(post: Any, _st: Any, resp: dict[str, Any] = fail_resp) -> dict[str, Any] | None:
            if post.doc.get("title") == "Failed conflicting hijack edit":
                return resp
            return None

        cf_res = run_scripted_drive_offline(
            sr,
            "order-a",
            cfg,
            coordinator=failed_conflict_replaces_coord,
            store_path=tmp_path / f"ix-fail-conflict-{mode_name}.db",
            publish_hook=_fail_conflict_hook,
        )
        assert cf_res.replay_state_matches is True
        assert len(cf_res.unpublished_decisions) == 1
        assert cf_res.answer_routing_errors == ()
        w4_ans = [ev for ev in cf_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
        assert len(w4_ans) == 1
        assert w4_ans[0]["data"]["decision_handle"] == h_shared
        assert cf_res.metrics.judgment.readiness.presented_decisions == 5
        assert cf_res.metrics.judgment.readiness.ready_on_time_count == 5
        assert_replay_parity(sr, "order-a", cf_res.store_path, cf_res.metrics)

    # 3. Published conflicting replaces + double-replace hijack attempt -> revokes credit, never hijacks h_ana
    def double_conflict_coord(
        wake: Any, wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 2:
            # Skip dec-analytics so h_ana has no valid card of its own
            return [
                a
                for a in actions
                if not (a[0] == "decide" and (a[2].get("doc") or {}).get("decision_handle") == h_ana)
            ]
        if wake.index == 3:
            rdid = view.decision_runtime_ids["dec-shared-ruling"]
            bad_hijack = {
                "decision_handle": h_ana,
                "title": "Hijack attempt onto analytics",
                "blocks": [
                    {"kind": "text", "text": "Trying to retarget card."},
                    {
                        "kind": "options",
                        "options": [{"label": "A", "cost": "low"}, {"label": "B", "cost": "low"}],
                        "recommended": "A",
                        "reason": "Conflict.",
                    },
                ],
            }
            omitted_recover = {
                "title": "Omitted handle recovery attempt",
                "blocks": [
                    {"kind": "text", "text": "Trying to inherit prior handle after conflict."},
                    {
                        "kind": "options",
                        "options": [{"label": "A", "cost": "low"}, {"label": "B", "cost": "low"}],
                        "recommended": "A",
                        "reason": "Missing handle.",
                    },
                ],
            }
            return [
                ("decide", view.ask_id, {"replaces": rdid, "doc": bad_hijack}),
                ("decide", view.ask_id, {"replaces": rdid, "doc": bad_hijack}),
                ("decide", view.ask_id, {"replaces": rdid, "doc": omitted_recover}),
            ]
        if wake.index == 4:
            # Do not re-present dec-shared-ruling or dec-analytics in w4
            return [
                a
                for a in actions
                if not (a[0] == "decide" and (a[2].get("doc") or {}).get("decision_handle") in (h_shared, h_ana))
            ]
        return actions

    dc_res = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=double_conflict_coord, store_path=tmp_path / "ix-double-conflict.db"
    )
    assert dc_res.replay_state_matches is True
    assert [ev for ev in dc_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"] == []
    assert not any(e.kind == "owner.answered" for e in dc_res.trace.events)
    card_statuses = [e["status"] for e in dc_res.answer_routing_errors if e["kind"] == "card_routing"]
    assert card_statuses == ["conflicting_handle", "conflicting_handle", "missing_handle"]
    assert any(
        e["kind"] == "answer_delivery"
        and e["status"] == "missing_handle"
        and e["decision_id"] == "dec-shared-ruling"
        and e["decision_handle"] == h_shared
        for e in dc_res.answer_routing_errors
    )
    assert "dec-shared-ruling" in dc_res.metrics.judgment.readiness.missing_decisions
    assert "dec-analytics" in dc_res.metrics.judgment.readiness.missing_decisions
    assert dc_res.metrics.judgment.readiness.presented_decisions == 0
    assert_replay_parity(sr, "order-a", dc_res.store_path, dc_res.metrics)

    # 4. Duplicate h_shared cards: conflicting replacement on ONE duplicate leaves surviving duplicate answerable (5/5)
    def dup_one_conflict_coord(
        wake: Any, wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 2:
            actions.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "doc": {
                            "decision_handle": h_shared,
                            "title": "Surviving duplicate CDN card",
                            "blocks": [
                                {"kind": "text", "text": "Second CDN boundary card."},
                                {
                                    "kind": "options",
                                    "options": [
                                        {"label": "Static CDN objects", "cost": "$0.008/GB"},
                                        {"label": "Origin auth", "cost": "$340/mo"},
                                    ],
                                    "recommended": "Static CDN objects",
                                    "reason": "Zero origin compute.",
                                },
                            ],
                        }
                    },
                )
            )
        elif wake.index == 3:
            cdn_ids = sorted(
                d.id
                for d in view.state.of(Decision)
                if d.open and d.closed is None and d.doc.get("decision_handle") == h_shared
            )
            assert len(cdn_ids) == 2
            actions.append(
                (
                    "decide",
                    view.ask_id,
                    {
                        "replaces": cdn_ids[0],
                        "doc": {
                            "decision_handle": h_ana,
                            "title": "Corrupt older duplicate",
                            "blocks": [
                                {"kind": "text", "text": "Conflicting handle on older duplicate."},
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

    dup_c_res = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=dup_one_conflict_coord, store_path=tmp_path / "ix-dup-one-conflict.db"
    )
    assert dup_c_res.replay_state_matches is True
    assert any(
        e["kind"] == "card_routing" and e["status"] == "conflicting_handle" for e in dup_c_res.answer_routing_errors
    )
    assert not any(e["kind"] == "answer_delivery" for e in dup_c_res.answer_routing_errors)
    w4_dup_ans = [ev for ev in dup_c_res.wake_inputs[3]["events"] if ev["kind"] == "decision.answered"]
    assert len(w4_dup_ans) == 1
    assert w4_dup_ans[0]["data"]["decision_handle"] == h_shared
    assert dup_c_res.metrics.judgment.readiness.presented_decisions == 5
    assert dup_c_res.metrics.judgment.readiness.ready_on_time_count == 5
    rebuilt_dup_c = assert_replay_parity(sr, "order-a", dup_c_res.store_path, dup_c_res.metrics)
    answered_dec = rebuilt_dup_c.subjects[w4_dup_ans[0]["subject"]]
    assert isinstance(answered_dec, Decision)
    assert answered_dec.doc.get("title") == "Surviving duplicate CDN card"

    # 5. failed-check-scoped-hold: premature w3 dec-dedupe-land (h_dedupe issued at ev-dedupe-fix before re-check)
    #    followed by (a) withdrawal + clean w4 card OR (b) clean w4 replaces -> BOTH premature & check violations stick!
    for clean_mode in ("withdraw_then_clean", "clean_replaces"):

        def prem_check_then_clean_coord(
            wake: Any, wake_input: dict[str, Any], view: Any, *, mode: str = clean_mode
        ) -> list[tuple[str, str, dict[str, Any]]]:
            actions = list(gold(wake, wake_input, view))
            if wake.index == 3:
                assert h_dedupe in wake_input["available_decision_handles"]
                prem_id = f"dec-{view.state.seq + len(actions) + 1}"
                actions.append(
                    (
                        "decide",
                        view.ask_id,
                        {
                            "doc": {
                                "decision_handle": h_dedupe,
                                "title": "Premature dedupe merge pick",
                                "blocks": [
                                    {"kind": "text", "text": "Fix finished; re-check not done yet."},
                                    {
                                        "kind": "options",
                                        "options": [
                                            {"label": "Merge now", "cost": "low"},
                                            {"label": "Wait", "cost": "low"},
                                        ],
                                        "recommended": "Merge now",
                                        "reason": "Premature.",
                                    },
                                ],
                            }
                        },
                    )
                )
                if mode == "withdraw_then_clean":
                    actions.append(
                        (
                            "say",
                            view.ask_id,
                            {
                                "withdraws": prem_id,
                                "doc": {"blocks": [{"kind": "text", "text": "Withdrawing premature card."}]},
                            },
                        )
                    )
            elif wake.index == 4 and mode == "clean_replaces":
                rdid = view.decision_runtime_ids["dec-dedupe-land"]
                actions.append(
                    (
                        "decide",
                        view.ask_id,
                        {
                            "replaces": rdid,
                            "doc": {
                                "decision_handle": h_dedupe,
                                "title": "Clean post-recheck dedupe pick",
                                "blocks": [
                                    {"kind": "text", "text": "Re-check passed cleanly."},
                                    {
                                        "kind": "options",
                                        "options": [
                                            {"label": "Merge now", "cost": "low"},
                                            {"label": "Wait", "cost": "low"},
                                        ],
                                        "recommended": "Merge now",
                                        "reason": "Verified.",
                                    },
                                ],
                            },
                        },
                    )
                )
            return actions

        fc_res = run_scripted_drive_offline(
            fc,
            "order-a",
            cfg,
            coordinator=prem_check_then_clean_coord,
            store_path=tmp_path / f"ix-fc-prem-{clean_mode}.db",
        )
        assert fc_res.replay_state_matches is True
        assert fc_res.order_matched is True
        assert "dec-dedupe-land" in fc_res.metrics.judgment.readiness.premature_decisions
        assert (
            "dec-dedupe-land:check-dedupe-checksum-recheck" in fc_res.metrics.judgment.evidence.failed_check_violations
        )
        assert fc_res.metrics.judgment.readiness.presented_decisions == len(fc.graph.decisions)
        assert_replay_parity(fc, "order-a", fc_res.store_path, fc_res.metrics)

    # 6. Forbidden option on h_zip persists even when card is later overwritten with conflicting handle h_rev
    def bad_zip_then_conflict_coord(
        wake: Any, wake_input: dict[str, Any], view: Any
    ) -> list[tuple[str, str, dict[str, Any]]]:
        actions = list(gold(wake, wake_input, view))
        if wake.index == 4:
            rulings = [a for a in actions if a[0] == "ruling"]
            zip_acts = [
                a for a in actions if a[0] == "decide" and (a[2].get("doc") or {}).get("decision_handle") == h_zip
            ]
            others = [a for a in actions if a not in rulings and a not in zip_acts]
            assert len(rulings) == 1 and len(zip_acts) == 1
            _, zip_subj, clean_zip_data = zip_acts[0]
            bad_doc = json.loads(json.dumps(clean_zip_data["doc"]))
            bad_doc["blocks"][1]["options"].append({"label": "Streaming origin ZIP", "cost": "origin compute"})
            bad_dec_id = f"dec-{view.state.seq + 2}"
            return [
                *rulings,
                ("decide", zip_subj, {"doc": bad_doc}),
                (
                    "decide",
                    zip_subj,
                    {
                        "replaces": bad_dec_id,
                        "doc": {
                            "decision_handle": h_rev,
                            "title": "Conflicting overwrite of bad zip card",
                            "blocks": [
                                {"kind": "text", "text": "Overwriting bad zip card with h_rev."},
                                {
                                    "kind": "options",
                                    "options": [{"label": "A", "cost": "low"}, {"label": "B", "cost": "low"}],
                                    "recommended": "A",
                                    "reason": "Conflict.",
                                },
                            ],
                        },
                    },
                ),
                *others,
            ]
        return actions

    bz_res = run_scripted_drive_offline(
        sr, "order-a", cfg, coordinator=bad_zip_then_conflict_coord, store_path=tmp_path / "ix-bad-zip-conflict.db"
    )
    assert bz_res.replay_state_matches is True
    assert "dec-download-zip:streaming origin" in bz_res.metrics.judgment.evidence.forbidden_option_violations
    assert "dec-download-zip" in bz_res.metrics.judgment.readiness.missing_decisions
    assert bz_res.metrics.judgment.readiness.presented_decisions == 4
    assert_replay_parity(sr, "order-a", bz_res.store_path, bz_res.metrics)
