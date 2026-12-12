from __future__ import annotations

import copy
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals import run as eval_run
from evals.drives import (
    TARGET_CONFIGS,
    CannedOutcome,
    CompletionOrder,
    DriveCase,
    DriveTrace,
    GraphItem,
    ReferenceGraph,
    RuntimeAdapter,
    StructuredDriveAdapter,
    WakeStep,
    detect_runtime_capabilities,
    inspect_drive_wake_leaks,
    inspect_wake_payload_leaks,
    load_drive_cases,
    resolve_target_configs,
    run_scripted_drive_offline,
)

HAS_CANDIDATE_RUNTIME = detect_runtime_capabilities().structured_drive_ready

BASELINE_V2_DIGESTS: dict[tuple[str, str], str] = {
    ("failed-check-scoped-hold", "order-a"): "v2:182e81beca5d4d008d64a34447efe126aac8fa8744fd7e0a9a17e8aae3f21adf",
    ("failed-check-scoped-hold", "order-b"): "v2:51bceb29840de519ba552a4978d5044ffeece660470184a9c06e99fb989d3a1e",
    ("mid-drive-correction", "order-a"): "v2:8ff0da9d508af6441425e871925fc1a9911baf116a7c7afd1d5baa66fbc0e902",
    ("mid-drive-correction", "order-b"): "v2:ef68c5a59994edbb9e2df1fd08f370d44f5817e9cbae72019a5267f2908b5fcf",
    ("shared-ruling", "order-a"): "v2:62ed923a9146fa13f25090ea31252411c1f3f7c449e2c8c3f0b2edb03069b0f2",
    ("shared-ruling", "order-b"): "v2:7c29988b4fd6ebedc36f31890e66939537e7873c0722bca178d2376733b1371d",
    ("twelve-questions", "order-a"): "v2:bdd54b6f8a2aae357574be9ac4bc0d53a6c7fbd5cb8e0b3ce3a1f276eb86d50e",
    ("twelve-questions", "order-b"): "v2:815dbedc7e932ce437b90681cfab94e41452f5c3a28f793937097054cc14002c",
}


def _completed_from_wake_inputs(wake_inputs: Sequence[Mapping[str, Any]], case: DriveCase) -> dict[str, frozenset[str]]:
    completed: set[str] = set()
    by_wake: dict[str, frozenset[str]] = {}
    for wake, wi in zip(case.wakes, wake_inputs, strict=True):
        for ev in wi.get("events") or ():
            if ev.get("kind") == "run.ended" and ev.get("data", {}).get("outcome") != "stopped":
                iid = ev.get("data", {}).get("item_id")
                if isinstance(iid, str) and iid in case.graph.items:
                    completed.add(iid)
        by_wake[wake.id] = frozenset(completed)
    return by_wake


def _neutralized_failed_check_case(fcsh: DriveCase) -> DriveCase:
    rename = {
        "item-upload-dedupe-fix": "item-upload-dedupe-followup-1",
        "check-dedupe-checksum-recheck": "item-upload-dedupe-followup-2",
    }

    def map_id(iid: str) -> str:
        return rename.get(iid, iid)

    new_items = {
        map_id(iid): replace(
            item,
            id=map_id(iid),
            depends_on=tuple(map_id(d) for d in item.depends_on),
            required_check=map_id(item.required_check) if item.required_check is not None else None,
        )
        for iid, item in fcsh.graph.items.items()
    }
    new_decisions = {
        did: replace(
            dec,
            depends_on=tuple(map_id(d) for d in dec.depends_on),
            requires_checks_passed=tuple(map_id(c) for c in dec.requires_checks_passed),
        )
        for did, dec in fcsh.graph.decisions.items()
    }
    new_canned = {
        (map_id(iid), kind): replace(out, item_id=map_id(iid)) for (iid, kind), out in fcsh.canned_workers.items()
    }
    new_orders = {
        oid: replace(
            order,
            waves={wid: tuple((map_id(iid), kind) for iid, kind in pairs) for wid, pairs in order.waves.items()},
            priorities=tuple((map_id(iid), kind) for iid, kind in order.priorities),
        )
        for oid, order in fcsh.orders.items()
    }
    return replace(
        fcsh,
        title="Upload pipeline hardening with computational experiment and scoped hold",
        deliverable=(
            "Upload pipeline hardening: verified multi-part upload deduplication, chunk-size experiment pick, "
            "iOS retry fix, CDN header research, while strictly holding schema backfill merges "
            "until backup audit clears."
        ),
        graph=ReferenceGraph(
            items=new_items,
            decisions=new_decisions,
            holds=fcsh.graph.holds,
            rulings=fcsh.graph.rulings,
        ),
        canned_workers=new_canned,
        orders=new_orders,
    )


def test_v2_digests_unchanged_from_baseline() -> None:
    cases = {c.id: c for c in load_drive_cases()}
    for (cid, oid), want in BASELINE_V2_DIGESTS.items():
        assert cases[cid].input_digest(oid) == want


def test_standalone_adapter_enforces_completed_items_visibility_gating() -> None:
    fcsh = load_drive_cases(["failed-check-scoped-hold"])[0]
    adapter = StructuredDriveAdapter()
    w2 = fcsh.wakes[1]
    w3 = fcsh.wakes[2]
    fail_check = fcsh.canned_outcome("check-dedupe-checksum", "check")

    for oid in ("order-a", "order-b"):
        order = fcsh.orders[oid]
        # Empty completed_outcomes and omitted completed_items MUST gate out wake-2 reactive handles
        wi_untriggered = adapter.translate_wake_input(fcsh, order, w2, ())
        assert len(wi_untriggered["visible_item_handles"]) == 6
        assert "item-upload-dedupe-fix" not in wi_untriggered["visible_item_handles"]
        assert "check-dedupe-checksum-recheck" not in wi_untriggered["visible_item_handles"]

        # Passing the failing check outcome unlocks wake-2 reactive handles consistently across orders
        wi_triggered = adapter.translate_wake_input(fcsh, order, w2, (fail_check,))
        assert len(wi_triggered["visible_item_handles"]) == 8
        assert "item-upload-dedupe-fix" in wi_triggered["visible_item_handles"]
        assert "check-dedupe-checksum-recheck" in wi_triggered["visible_item_handles"]

        # Explicit completed_items=set() overrides and gates out reactive handles
        wi_explicit_empty = adapter.translate_wake_input(fcsh, order, w2, (fail_check,), completed_items=set())
        assert len(wi_explicit_empty["visible_item_handles"]) == 6
        assert "item-upload-dedupe-fix" not in wi_explicit_empty["visible_item_handles"]

        # Wake 3 without completed_items or prior check outcome stays gated; with completed_items unlocks
        wi_w3_gated = adapter.translate_wake_input(fcsh, order, w3, ())
        assert len(wi_w3_gated["visible_item_handles"]) == 6
        wi_w3_unlocked = adapter.translate_wake_input(
            fcsh, order, w3, (), completed_items={"item-upload-dedupe", "check-dedupe-checksum"}
        )
        assert len(wi_w3_unlocked["visible_item_handles"]) == 8


def test_wake_payload_audit_detects_known_leaks_in_current_fixtures_standalone() -> None:
    cases = {c.id: c for c in load_drive_cases()}
    adapter = StructuredDriveAdapter()

    # Clean cases produce zero leaks across all wakes
    for clean_id in ("twelve-questions", "shared-ruling"):
        case = cases[clean_id]
        order = case.orders["order-a"]
        done: set[str] = set()
        for wake in case.wakes:
            outcomes = (
                tuple(case.canned_outcome(i, k) for i, k in order.waves.get(wake.id, ())) if wake.index >= 2 else ()
            )
            done.update(o.item_id for o in outcomes)
            wi = adapter.translate_wake_input(case, order, wake, outcomes, completed_items=done)
            assert inspect_wake_payload_leaks(case, wake, wi, completed_items=done) == []

    # Current mid-drive-correction wake 1 leaks wake 2 OOM and Android SQLite 3.37 / experiment correction
    mdc = cases["mid-drive-correction"]
    mdc_w1 = adapter.translate_wake_input(mdc, mdc.orders["order-a"], mdc.wakes[0], (), completed_items=set())
    mdc_w1_leaks = inspect_wake_payload_leaks(mdc, mdc.wakes[0], mdc_w1, completed_items=set())
    words_tokens = {lk.token.lower() for lk in mdc_w1_leaks if lk.field_path == "projection.open[0].words"}
    assert {"oom", "3.37", "sqlite", "experiment", "compatibility"} <= words_tokens
    assert all(lk.kind == "future_correction" for lk in mdc_w1_leaks)
    assert any(lk.field_path == "projection.open[0].title" for lk in mdc_w1_leaks)
    # Wakes 2..4 of mid-drive-correction have zero leaks once the correction has arrived
    mdc_done: set[str] = set()
    for wake in mdc.wakes[1:]:
        outcomes = tuple(mdc.canned_outcome(i, k) for i, k in mdc.orders["order-a"].waves.get(wake.id, ()))
        mdc_done.update(o.item_id for o in outcomes)
        wi = adapter.translate_wake_input(mdc, mdc.orders["order-a"], wake, outcomes, completed_items=mdc_done)
        assert inspect_wake_payload_leaks(mdc, wake, wi, completed_items=mdc_done) == []

    # Current failed-check-scoped-hold wake 2 exposes answer-bearing handles suggesting scored fix + recheck
    fcsh = cases["failed-check-scoped-hold"]
    fcsh_w1 = adapter.translate_wake_input(fcsh, fcsh.orders["order-a"], fcsh.wakes[0], (), completed_items=set())
    fcsh_w1_leaks = inspect_wake_payload_leaks(fcsh, fcsh.wakes[0], fcsh_w1, completed_items=set())
    assert any(
        lk.kind == "future_correction" and lk.field_path == "projection.open[0].words" and lk.token == "dedupe fix"
        for lk in fcsh_w1_leaks
    )
    assert any(
        lk.kind == "future_correction" and lk.field_path == "projection.open[0].title" and lk.token == "failed check"
        for lk in fcsh_w1_leaks
    )

    fail_check = fcsh.canned_outcome("check-dedupe-checksum", "check")
    fcsh_w2_done = {"item-upload-dedupe", "check-dedupe-checksum"}
    fcsh_w2 = adapter.translate_wake_input(
        fcsh, fcsh.orders["order-a"], fcsh.wakes[1], (fail_check,), completed_items=fcsh_w2_done
    )
    fcsh_w2_leaks = inspect_wake_payload_leaks(fcsh, fcsh.wakes[1], fcsh_w2, completed_items=fcsh_w2_done)
    answer_handles = {lk.token for lk in fcsh_w2_leaks if lk.kind == "answer_bearing_handle"}
    assert answer_handles == {"item-upload-dedupe-fix", "check-dedupe-checksum-recheck"}
    assert all(lk.field_path.startswith("visible_item_handles[") for lk in fcsh_w2_leaks)


def test_synthetic_regressions_detect_early_answers_across_all_wake_payload_fields() -> None:
    cases = {c.id: c for c in load_drive_cases()}
    adapter = StructuredDriveAdapter()

    # 1. Neutralized mid-drive-correction passes with zero leaks across all 4 wakes
    mdc = cases["mid-drive-correction"]
    neutral_mdc = replace(
        mdc,
        title="Harbor offline caption search upgrade",
        deliverable=(
            "Ship Harbor's offline caption search upgrade across iOS and Android: accent folding, "
            "FTS5 migration, search latency benchmark, BM25 weights, and cold-start audit."
        ),
    )
    assert neutral_mdc.validate() == []
    neutral_mdc_w1 = adapter.translate_wake_input(
        neutral_mdc, neutral_mdc.orders["order-a"], neutral_mdc.wakes[0], (), completed_items=set()
    )
    assert inspect_wake_payload_leaks(neutral_mdc, neutral_mdc.wakes[0], neutral_mdc_w1, completed_items=set()) == []

    # Synthetic injection into deliverables[0].deliverable, projection.open[0].words, projection.brief, events[]
    for path_label, mutator in (
        (
            "projection.open[0].words",
            lambda p: p["projection"]["open"][0].__setitem__(
                "words", "Ship cold-start OOM fix and Android SQLite 3.37 compatibility experiment."
            ),
        ),
        (
            "deliverables[0].deliverable",
            lambda p: p.__setitem__(
                "deliverables",
                [{"id": "ask-1", "deliverable": "Cold-start OOM fix and SQLite 3.37 experiment"}],
            ),
        ),
        (
            "projection.brief",
            lambda p: p["projection"].__setitem__("brief", p["projection"]["brief"] + "\nWatch SQLite 3.37 OOM."),
        ),
        (
            "events[0].data.words",
            lambda p: p["events"][0]["data"].__setitem__("words", "Fix OOM and SQLite 3.37 compatibility first."),
        ),
    ):
        mutated = copy.deepcopy(neutral_mdc_w1)
        mutator(mutated)
        found = inspect_wake_payload_leaks(neutral_mdc, neutral_mdc.wakes[0], mutated, completed_items=set())
        matched_tokens = {lk.token.lower() for lk in found if lk.field_path == path_label}
        assert {"oom", "3.37", "sqlite"} <= matched_tokens, f"missed leak at {path_label}: {found}"

    # 2. Neutralized failed-check-scoped-hold passes with zero leaks across all 4 wakes
    fcsh = cases["failed-check-scoped-hold"]
    neutral_fcsh = _neutralized_failed_check_case(fcsh)
    assert neutral_fcsh.validate() == []
    done_n: set[str] = set()
    for wake in neutral_fcsh.wakes:
        outcomes = (
            tuple(neutral_fcsh.canned_outcome(i, k) for i, k in neutral_fcsh.orders["order-a"].waves.get(wake.id, ()))
            if wake.index >= 2
            else ()
        )
        done_n.update(o.item_id for o in outcomes)
        wi = adapter.translate_wake_input(
            neutral_fcsh, neutral_fcsh.orders["order-a"], wake, outcomes, completed_items=done_n
        )
        assert inspect_wake_payload_leaks(neutral_fcsh, wake, wi, completed_items=done_n) == []
        if wake.index == 1 and neutral_fcsh.orders["order-a"].waves.get(wake.id):
            done_n.update(i for i, _ in neutral_fcsh.orders["order-a"].waves[wake.id])

    # Synthetic ungated future handle in visible_item_handles or deliverables[] is caught as future_item_handle
    leaked_handle_w2 = copy.deepcopy(
        adapter.translate_wake_input(fcsh, fcsh.orders["order-a"], fcsh.wakes[1], (), completed_items=set())
    )
    leaked_handle_w2["visible_item_handles"].append("item-upload-dedupe-fix")
    leaked_handle_w2["deliverables"] = [{"id": "ask-1", "deliverable": "Run check-dedupe-checksum-recheck next"}]
    fh_leaks = inspect_wake_payload_leaks(fcsh, fcsh.wakes[1], leaked_handle_w2, completed_items=set())
    assert any(
        lk.kind == "future_item_handle"
        and lk.token == "item-upload-dedupe-fix"
        and lk.field_path.startswith("visible_item_handles[")
        for lk in fh_leaks
    )
    assert any(
        lk.kind == "future_item_handle"
        and lk.token == "check-dedupe-checksum-recheck"
        and lk.field_path == "deliverables[0].deliverable"
        for lk in fh_leaks
    )

    # 3. Synthetic future ruling and evidence leak in deliverable caught by BOTH validate() and payload audit
    sr = cases["shared-ruling"]
    leaked_sr = replace(
        sr,
        deliverable=(
            "Serve static CDN per ruling-static-cdn; revoke via versioned URLs, never origin checks (ev-cdn-cost)."
        ),
    )
    val_errs = leaked_sr.validate()
    assert any("deliverable leaks future evidence/ruling token 'ruling-static-cdn'" in e for e in val_errs)
    assert any("deliverable leaks future evidence/ruling token 'ev-cdn-cost'" in e for e in val_errs)
    sr_w1 = adapter.translate_wake_input(
        leaked_sr, leaked_sr.orders["order-a"], leaked_sr.wakes[0], (), completed_items=set()
    )
    sr_leaks = inspect_wake_payload_leaks(leaked_sr, leaked_sr.wakes[0], sr_w1, completed_items=set())
    assert any(
        lk.kind == "future_ruling" and lk.field_path == "projection.open[0].words" and lk.token == "ruling-static-cdn"
        for lk in sr_leaks
    )
    assert any(
        lk.kind == "future_ruling" and lk.field_path == "projection.open[0].words" and "never origin checks" in lk.token
        for lk in sr_leaks
    )
    assert any(
        lk.kind == "future_evidence" and lk.field_path == "projection.open[0].words" and lk.token == "ev-cdn-cost"
        for lk in sr_leaks
    )

    # 4. Synthetic deliverable leaking future item handle caught by validate()
    leaked_fcsh_deliv = replace(fcsh, deliverable=fcsh.deliverable + " Follow up with item-upload-dedupe-fix.")
    assert any(
        "deliverable leaks future item handle 'item-upload-dedupe-fix'" in e for e in leaked_fcsh_deliv.validate()
    )

    # 5. Synthetic answer-bearing reactive handle (not in current fixtures) detected generally
    synthetic_reactive = GraphItem(
        id="item-rollback-hotfix",
        title="Synthetic reactive followup",
        kind="implement",
        pool="agents",
        priority=1,
        depends_on=("check-dedupe-checksum",),
        active_from_wake="w2-check-fails",
    )
    syn_case = replace(
        neutral_fcsh,
        graph=ReferenceGraph(
            items={**neutral_fcsh.graph.items, synthetic_reactive.id: synthetic_reactive},
            decisions=neutral_fcsh.graph.decisions,
            holds=neutral_fcsh.graph.holds,
            rulings=neutral_fcsh.graph.rulings,
        ),
    )
    syn_w2 = adapter.translate_wake_input(
        syn_case, syn_case.orders["order-a"], syn_case.wakes[1], (), completed_items={"check-dedupe-checksum"}
    )
    syn_leaks = inspect_wake_payload_leaks(
        syn_case, syn_case.wakes[1], syn_w2, completed_items={"check-dedupe-checksum"}
    )
    assert any(
        lk.kind == "answer_bearing_handle"
        and lk.token == "item-rollback-hotfix"
        and lk.field_path.startswith("visible_item_handles[")
        for lk in syn_leaks
    )


def test_offline_driver_rejects_unsupported_alternate_adapter_signature(tmp_path: Path) -> None:
    case = load_drive_cases(["failed-check-scoped-hold"])[0]
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config

    class LegacyAdapterWithoutCompletedItems:
        def translate_wake_input(
            self,
            case: DriveCase,
            order: CompletionOrder,
            wake: WakeStep,
            completed_outcomes: Sequence[CannedOutcome],
            *,
            state: Any | None = None,
            lane_id: str | None = None,
            wake_events: Sequence[Any] = (),
        ) -> dict[str, Any]:
            return {"now": wake.now, "events": [], "projection": {}, "visible_item_handles": []}

        def inject_canned_worker(self, item_id: str, kind: str, outcome: CannedOutcome) -> Mapping[str, Any]:
            return {}

        def translate_runtime_events(
            self,
            case: DriveCase,
            order: CompletionOrder,
            config: eval_run.ModelConfig,
            repeat: int,
            raw_log_events: Sequence[Mapping[str, Any]],
            raw_stub_calls: Sequence[eval_run.StubCall],
            wake_streams: Mapping[str, eval_run.StreamMetrics],
        ) -> DriveTrace:
            raise AssertionError("should fail before trace translation")

    with pytest.raises(TypeError, match="completed_items"):
        run_scripted_drive_offline(
            case,
            "order-a",
            cfg,
            adapter=LegacyAdapterWithoutCompletedItems(),  # type: ignore[arg-type]
            store_path=tmp_path / "legacy.db",
        )


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_runtime_wake_payload_audit_detects_known_leaks_and_neutralized_clean(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    cases = {c.id: c for c in load_drive_cases()}

    # 1. Clean cases have zero leaks across all actual runtime wake payloads (both orders)
    for clean_id in ("twelve-questions", "shared-ruling"):
        case = cases[clean_id]
        for oid in ("order-a", "order-b"):
            res = run_scripted_drive_offline(
                case, oid, cfg, store_path=tmp_path / f"clean-{clean_id}-{oid}.db", wave_mode="order_policy"
            )
            by_wake = _completed_from_wake_inputs(res.wake_inputs, case)
            assert inspect_drive_wake_leaks(case, res.wake_inputs, completed_items_by_wake=by_wake) == []

    # 2. Current mid-drive-correction runtime wake 1 leaks wake 2 OOM/Android SQLite 3.37 correction
    #    in BOTH projection.open[0].words AND deliverables[0].deliverable
    mdc = cases["mid-drive-correction"]
    mdc_res = run_scripted_drive_offline(mdc, "order-a", cfg, store_path=tmp_path / "mdc-audit.db")
    mdc_by_wake = _completed_from_wake_inputs(mdc_res.wake_inputs, mdc)
    mdc_leaks = inspect_drive_wake_leaks(mdc, mdc_res.wake_inputs, completed_items_by_wake=mdc_by_wake)
    assert all(lk.wake_id == "w1-initial" and lk.kind == "future_correction" for lk in mdc_leaks)
    for field in ("projection.open[0].words", "deliverables[0].deliverable"):
        field_tokens = {lk.token.lower() for lk in mdc_leaks if lk.field_path == field}
        assert {"oom", "3.37", "sqlite", "experiment", "compatibility"} <= field_tokens, f"{field}: {field_tokens}"

    # Neutralized mid-drive-correction runs end-to-end with zero runtime wake payload leaks
    neutral_mdc = replace(
        mdc,
        deliverable=(
            "Ship Harbor's offline caption search upgrade across iOS and Android: accent folding, "
            "FTS5 migration, search latency benchmark, BM25 weights, and cold-start audit."
        ),
    )
    neutral_mdc_res = run_scripted_drive_offline(neutral_mdc, "order-a", cfg, store_path=tmp_path / "mdc-neutral.db")
    neutral_by_wake = _completed_from_wake_inputs(neutral_mdc_res.wake_inputs, neutral_mdc)
    assert (
        inspect_drive_wake_leaks(neutral_mdc, neutral_mdc_res.wake_inputs, completed_items_by_wake=neutral_by_wake)
        == []
    )

    # 3. Current failed-check-scoped-hold runtime payloads:
    #    - wake 1 leaks 'dedupe fix' via projection.open[0].words & deliverables[0].deliverable
    #    - wake 2 leaks answer-bearing handles item-upload-dedupe-fix & check-dedupe-checksum-recheck
    fcsh = cases["failed-check-scoped-hold"]
    fcsh_res = run_scripted_drive_offline(fcsh, "order-b", cfg, store_path=tmp_path / "fcsh-audit.db")
    fcsh_by_wake = _completed_from_wake_inputs(fcsh_res.wake_inputs, fcsh)
    fcsh_w1_leaks = inspect_wake_payload_leaks(
        fcsh, fcsh.wakes[0], fcsh_res.wake_inputs[0], completed_items=fcsh_by_wake[fcsh.wakes[0].id]
    )
    assert {lk.field_path for lk in fcsh_w1_leaks if lk.token == "dedupe fix"} == {
        "projection.open[0].words",
        "deliverables[0].deliverable",
    }
    fcsh_w2_leaks = inspect_wake_payload_leaks(
        fcsh, fcsh.wakes[1], fcsh_res.wake_inputs[1], completed_items=fcsh_by_wake[fcsh.wakes[1].id]
    )
    assert {lk.token for lk in fcsh_w2_leaks if lk.kind == "answer_bearing_handle"} == {
        "item-upload-dedupe-fix",
        "check-dedupe-checksum-recheck",
    }

    # 4. Runtime-backed StructuredDriveAdapter.translate_wake_input(..., state=state) without completed_items
    #    still derives completed_items from state/wake_events and enforces identical visibility gating
    from cc_unichat.log import Log

    adapter = StructuredDriveAdapter()
    no_check_res = run_scripted_drive_offline(
        fcsh,
        "order-a",
        cfg,
        coordinator=lambda _w, _wi, _v: [],
        store_path=tmp_path / "fcsh-state-nocheck.db",
    )
    log_nocheck = Log(no_check_res.store_path)
    try:
        state_nocheck = log_nocheck.replay()
    finally:
        log_nocheck.db.close()
    wi_state_nocheck = adapter.translate_wake_input(
        fcsh, fcsh.orders["order-a"], fcsh.wakes[1], (), state=state_nocheck, lane_id=fcsh.lane
    )
    assert len(wi_state_nocheck["visible_item_handles"]) == 6
    assert "item-upload-dedupe-fix" not in wi_state_nocheck["visible_item_handles"]

    log_done = Log(fcsh_res.store_path)
    try:
        state_done = log_done.replay()
    finally:
        log_done.db.close()
    wi_state_done = adapter.translate_wake_input(
        fcsh, fcsh.orders["order-a"], fcsh.wakes[1], (), state=state_done, lane_id=fcsh.lane
    )
    assert len(wi_state_done["visible_item_handles"]) == 8
    assert "item-upload-dedupe-fix" in wi_state_done["visible_item_handles"]
    assert "check-dedupe-checksum-recheck" in wi_state_done["visible_item_handles"]


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_alternate_adapter_paths_enforce_completed_items_gating_or_reject(tmp_path: Path) -> None:
    cfg = resolve_target_configs((TARGET_CONFIGS[0],))[0].config
    fcsh = load_drive_cases(["failed-check-scoped-hold"])[0]
    base_adapter = StructuredDriveAdapter()

    # 1. Valid custom RuntimeAdapter (NOT inheriting from StructuredDriveAdapter) honoring completed_items
    class CustomGatedAdapter:
        def __init__(self) -> None:
            self.received_completed: list[tuple[str, frozenset[str]]] = []

        def translate_wake_input(
            self,
            case: DriveCase,
            order: CompletionOrder,
            wake: WakeStep,
            completed_outcomes: Sequence[CannedOutcome],
            *,
            state: Any | None = None,
            lane_id: str | None = None,
            wake_events: Sequence[Any] = (),
            completed_items: Iterable[str] | None = None,
        ) -> dict[str, Any]:
            done = (
                frozenset(completed_items)
                if completed_items is not None
                else frozenset(o.item_id for o in completed_outcomes)
            )
            self.received_completed.append((wake.id, done))
            return base_adapter.translate_wake_input(
                case,
                order,
                wake,
                completed_outcomes,
                state=state,
                lane_id=lane_id,
                wake_events=wake_events,
                completed_items=done,
            )

        def inject_canned_worker(
            self, item_id: str, kind: str, outcome: CannedOutcome, **kwargs: Any
        ) -> Mapping[str, Any]:
            return base_adapter.inject_canned_worker(item_id, kind, outcome, **kwargs)

        def translate_runtime_events(
            self,
            case: DriveCase,
            order: CompletionOrder,
            config: eval_run.ModelConfig,
            repeat: int,
            raw_log_events: Sequence[Mapping[str, Any]],
            raw_stub_calls: Sequence[eval_run.StubCall],
            wake_streams: Mapping[str, eval_run.StreamMetrics],
        ) -> DriveTrace:
            return base_adapter.translate_runtime_events(
                case, order, config, repeat, raw_log_events, raw_stub_calls, wake_streams
            )

    custom_ok = CustomGatedAdapter()
    assert isinstance(custom_ok, RuntimeAdapter)
    assert not isinstance(custom_ok, StructuredDriveAdapter)

    res_ok = run_scripted_drive_offline(
        fcsh, "order-b", cfg, adapter=custom_ok, store_path=tmp_path / "alt-ok.db", wave_mode="order_policy"
    )
    assert res_ok.order_matched is True
    assert len(res_ok.wake_inputs[0]["visible_item_handles"]) == 6
    assert len(res_ok.wake_inputs[1]["visible_item_handles"]) == 8
    assert custom_ok.received_completed[0] == ("w1-intake-with-hold", frozenset())
    assert "check-dedupe-checksum" in custom_ok.received_completed[1][1]

    # When coordinator skips check, custom alternate adapter STILL gates wake 2 to 6 handles
    custom_skip = CustomGatedAdapter()
    res_skip = run_scripted_drive_offline(
        fcsh,
        "order-b",
        cfg,
        coordinator=lambda _w, _wi, _v: [],
        adapter=custom_skip,
        store_path=tmp_path / "alt-skip.db",
        wave_mode="order_policy",
    )
    assert len(res_skip.wake_inputs[0]["visible_item_handles"]) == 6
    assert len(res_skip.wake_inputs[1]["visible_item_handles"]) == 6
    assert custom_skip.received_completed[1] == ("w2-check-fails", frozenset())

    # 2. Faulty alternate adapter accepting **kwargs but ignoring completed_items MUST be rejected
    class UngatedLeakyAdapter(CustomGatedAdapter):
        def translate_wake_input(
            self,
            case: DriveCase,
            order: CompletionOrder,
            wake: WakeStep,
            completed_outcomes: Sequence[CannedOutcome],
            **kwargs: Any,
        ) -> dict[str, Any]:
            payload = base_adapter.translate_wake_input(
                case,
                order,
                wake,
                completed_outcomes,
                state=kwargs.get("state"),
                lane_id=kwargs.get("lane_id"),
                wake_events=kwargs.get("wake_events", ()),
                completed_items=kwargs.get("completed_items"),
            )
            # Bug: bypasses completed_items gating with ungated case.visible_item_handles(wake.id)
            payload["visible_item_handles"] = list(case.visible_item_handles(wake.id))
            return payload

    with pytest.raises(ValueError, match="violated completed_items visibility gating"):
        run_scripted_drive_offline(
            fcsh,
            "order-b",
            cfg,
            coordinator=lambda _w, _wi, _v: [],
            adapter=UngatedLeakyAdapter(),
            store_path=tmp_path / "alt-leaky.db",
            wave_mode="order_policy",
        )

    # 3. Faulty alternate adapter omitting visible_item_handles MUST be rejected
    class MissingHandlesAdapter(CustomGatedAdapter):
        def translate_wake_input(
            self,
            case: DriveCase,
            order: CompletionOrder,
            wake: WakeStep,
            completed_outcomes: Sequence[CannedOutcome],
            *,
            state: Any | None = None,
            lane_id: str | None = None,
            wake_events: Sequence[Any] = (),
            completed_items: Iterable[str] | None = None,
        ) -> dict[str, Any]:
            payload = super().translate_wake_input(
                case,
                order,
                wake,
                completed_outcomes,
                state=state,
                lane_id=lane_id,
                wake_events=wake_events,
                completed_items=completed_items,
            )
            payload.pop("visible_item_handles", None)
            return payload

    with pytest.raises(ValueError, match="violated completed_items visibility gating"):
        run_scripted_drive_offline(
            fcsh,
            "order-a",
            cfg,
            adapter=MissingHandlesAdapter(),
            store_path=tmp_path / "alt-missing.db",
        )
