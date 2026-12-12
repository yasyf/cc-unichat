from __future__ import annotations

import functools
import json
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals import run as eval_run
from evals.drives import (
    DEDUP_KEY_VERSION,
    TARGET_CONFIGS,
    BlindKey,
    CompletionOrder,
    DriveCase,
    DriveEvent,
    DriveTrace,
    HistoryStep,
    OfflineSessionView,
    StructuredDriveAdapter,
    TraceProvenance,
    WakeDeduplicator,
    WakeProvenance,
    WakeStep,
    WakeUsage,
    actions_digest,
    build_blind_bundle,
    build_forbidden_regexes,
    build_trace_provenance,
    canonical_model_visible_input,
    config_isolation_key,
    coordinator_identity,
    detect_runtime_capabilities,
    find_identity_leaks,
    load_drive_cases,
    make_scripted_gold_coordinator,
    resolve_actual_system_prompt,
    resolve_target_configs,
    run_scripted_drive_offline,
    runtime_revision,
    score_trace,
    summarize_order_execution,
    unseal_and_compare,
    validate_traces_provenance,
    wake_dedup_key,
    wake_input_digest,
)

HAS_CANDIDATE_RUNTIME = detect_runtime_capabilities().structured_drive_ready


def _resolved_cfg(name: str) -> eval_run.ModelConfig:
    return resolve_target_configs((name,))[0].config


def _make_counting_coordinator(
    base: Any,
    dispatched: list[tuple[str, str]],
    *,
    lock: threading.Lock | None = None,
    on_call: Any | None = None,
) -> Any:
    def wrapped(wake: WakeStep, wake_input: dict[str, Any], view: OfflineSessionView) -> Any:
        if on_call is not None:
            on_call(view.order_id, wake.id)
        if lock is not None:
            with lock:
                dispatched.append((view.order_id, wake.id))
        else:
            dispatched.append((view.order_id, wake.id))
        return base(wake, wake_input, view)

    if hasattr(base, "__eval_coordinator_id__"):
        wrapped.__eval_coordinator_id__ = base.__eval_coordinator_id__  # type: ignore[attr-defined]
    return wrapped


def _make_streams(case: DriveCase, dollars: float = 0.25) -> dict[str, eval_run.StreamMetrics]:
    return {
        w.id: eval_run.StreamMetrics(
            tool_calls=2,
            builtin_reads=1,
            input_tokens=10_000,
            output_tokens=1_000,
            cached_input_tokens=4_000,
            cache_write_tokens=0,
            first_call_input_tokens=10_000,
            dollars=dollars,
            final_text="ok",
        )
        for w in case.wakes
    }


def _make_verdict(case: DriveCase, score: int) -> dict[str, Any]:
    return {
        "good": [{"item": g, "verdict": "met" if score >= 6 else "missed"} for g in case.good],
        "bad": [{"item": b, "verdict": "avoided"} for b in case.bad],
        "score": score,
        "reason": "Evaluated observed coordinator decisions. Checked evidence and hold fidelity.",
    }


def _default_usage(wall_seconds: float = 10.0, dollars: float | None = 0.25) -> WakeUsage:
    return WakeUsage(
        wall_seconds=wall_seconds,
        input_tokens=5_000,
        cached_input_tokens=0,
        cache_write_tokens=0,
        output_tokens=500,
        first_call_input_tokens=None,
        dollars=dollars,
    )


def _synthetic_trace(
    case: DriveCase,
    order_id: str,
    config: str,
    model: str,
    *,
    repeat: int,
    provenance: TraceProvenance | None = None,
    reused_wake_ids: set[str] | None = None,
    source_order_id: str | None = None,
    source_repeat: int | None = None,
    source_trace_id: str | None = None,
    source_wake_id: str | None = None,
    dollars_per_wake: float | None = 0.25,
    wall_per_wake: float = 10.0,
    include_source_usage: bool = True,
    source_usage_override: WakeUsage | None = None,
    extra_coord_events_by_wake: dict[str, list[tuple[str, str, dict[str, Any]]]] | None = None,
) -> DriveTrace:
    reused_set = reused_wake_ids or set()
    events: list[DriveEvent] = []
    seq = 0
    for w in case.wakes:
        seq += 1
        events.append(
            DriveEvent(
                seq=seq,
                at=w.at,
                wake_id=w.id,
                actor="environment",
                kind="wake.started",
                subject=w.id,
                data={"caps": dict(w.caps)},
            )
        )
        for kind, subj, data in (extra_coord_events_by_wake or {}).get(w.id, ()):
            seq += 1
            events.append(
                DriveEvent(
                    seq=seq, at=w.at + 2.0, wake_id=w.id, actor="coordinator", kind=kind, subject=subj, data=data
                )
            )
        seq += 1
        if w.id in reused_set:
            ended_data: dict[str, Any] = {
                "wake_id": w.id,
                "dedup_reused": True,
                "source_order_id": source_order_id or "order-a",
                "source_repeat": source_repeat if source_repeat is not None else 1,
                "source_trace_id": source_trace_id or f"syn-{case.id}-order-a-{config}-rep1",
                "source_wake_id": source_wake_id or w.id,
            }
            if include_source_usage:
                usage = source_usage_override or _default_usage(wall_seconds=wall_per_wake, dollars=dollars_per_wake)
                ended_data["source_usage"] = usage.to_dict()
        else:
            ended_data = {
                "wake_id": w.id,
                "wall_seconds": wall_per_wake,
                "input_tokens": 5_000,
                "cached_input_tokens": 0,
                "cache_write_tokens": 0,
                "output_tokens": 500,
            }
            if dollars_per_wake is not None:
                ended_data["dollars"] = dollars_per_wake
        events.append(
            DriveEvent(
                seq=seq,
                at=w.at + wall_per_wake,
                wake_id=w.id,
                actor="environment",
                kind="wake.ended",
                subject=w.id,
                data=ended_data,
            )
        )
    return DriveTrace(
        trace_id=f"syn-{case.id}-{order_id}-{config}-rep{repeat}",
        case_id=case.id,
        order_id=order_id,
        config=config,
        model=model,
        repeat=repeat,
        input_digest=case.input_digest(order_id),
        events=tuple(events),
        provenance=provenance.to_dict() if provenance is not None else None,
    )


def test_dedup_key_exact_ordered_bytes_dict_order_no_label_stripping_and_history() -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    cfg = _resolved_cfg("astra-medium")
    adapter = StructuredDriveAdapter()

    # 1. Standalone fallback puts visible order_id in payload -> MUST NOT strip visible fallback order labels!
    wi_a = adapter.translate_wake_input(case, case.orders["order-a"], case.wakes[0], ())
    wi_b = adapter.translate_wake_input(case, case.orders["order-b"], case.wakes[0], ())
    assert wi_a["order_id"] == "order-a"
    assert wi_b["order_id"] == "order-b"
    assert canonical_model_visible_input(wi_a)["order_id"] == "order-a"
    assert canonical_model_visible_input(wi_b)["order_id"] == "order-b"
    assert wake_input_digest(wi_a) != wake_input_digest(wi_b)
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=wi_a, repeat=1, order_id="order-a") != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=wi_b, repeat=2, order_id="order-b"
    )

    # Identical model-visible payloads (without order_id label) produce identical paired cross-order dedup keys
    # within the SAME independent repeat, while different repeats stay isolated!
    vis_a = {k: v for k, v in wi_a.items() if k != "order_id"}
    vis_b = {k: v for k, v in wi_b.items() if k != "order_id"}
    key_a = wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_a, repeat=1, order_id="order-a")
    key_b = wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_b, repeat=1, order_id="order-b")
    key_rep2_b = wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_b, repeat=2, order_id="order-b")
    assert key_a.startswith(f"{DEDUP_KEY_VERSION}:")
    assert key_a == key_b
    assert key_a != key_rep2_b

    # 2. Dict key order (top-level AND nested) MUST affect digest and dedup key (never sort_keys=True!)
    d1 = {"first": 1, "second": {"x": 10, "y": 20}}
    d2 = {"second": {"x": 10, "y": 20}, "first": 1}
    d3 = {"first": 1, "second": {"y": 20, "x": 10}}
    assert wake_input_digest(d1) != wake_input_digest(d2)
    assert wake_input_digest(d1) != wake_input_digest(d3)
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=d1) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=d2
    )
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=d1) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=d3
    )

    # Action dict key order MUST also affect actions_digest
    assert actions_digest([("task", "ask-1", {"a": 1, "b": 2})]) != actions_digest(
        [("task", "ask-1", {"b": 2, "a": 1})]
    )

    # 3. Same per-wake item set in DIFFERENT list order MUST produce a DIFFERENT dedup key
    ids_a = ("q01-sqlite-wal", "q02-delta-encoding", "q03-thumbnail-cache", "q04-retry-backoff")
    ids_b = ("q03-thumbnail-cache", "q02-delta-encoding", "q01-sqlite-wal", "q04-retry-backoff")
    w2_a = {
        k: v
        for k, v in adapter.translate_wake_input(
            case, case.orders["order-a"], case.wakes[1], [case.canned_outcome(i, "research") for i in ids_a]
        ).items()
        if k != "order_id"
    }
    w2_b = {
        k: v
        for k, v in adapter.translate_wake_input(
            case, case.orders["order-b"], case.wakes[1], [case.canned_outcome(i, "research") for i in ids_b]
        ).items()
        if k != "order_id"
    }
    assert {r["task"] for r in w2_a["projection"]["returns"]} == {r["task"] for r in w2_b["projection"]["returns"]}
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=w2_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=w2_b
    )

    # 4. Identical current wake input after DIFFERENT ordered history MUST produce a DIFFERENT dedup key
    h_a = (HistoryStep("w2-wave-one", wake_input_digest(w2_a), actions_digest([("task", "ask-1", {"brief": "1"})])),)
    h_b_in = (HistoryStep("w2-wave-one", wake_input_digest(w2_b), actions_digest([("task", "ask-1", {"brief": "1"})])),)
    h_b_act = (
        HistoryStep("w2-wave-one", wake_input_digest(w2_a), actions_digest([("task", "ask-1", {"brief": "2"})])),
    )
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_a, history=h_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=vis_a, history=h_b_in
    )
    assert wake_dedup_key(case_id=case.id, config=cfg, wake_input=vis_a, history=h_a) != wake_dedup_key(
        case_id=case.id, config=cfg, wake_input=vis_a, history=h_b_act
    )


def test_dedup_isolation_config_coordinator_prompt_runtime_repeat_smoke_and_reverse_order(tmp_path: Path) -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    wi = {
        "now": case.wakes[0].now,
        "events": [],
        "visible_item_handles": list(case.visible_item_handles(case.wakes[0].id)),
    }

    astra_med = _resolved_cfg("astra-medium")
    astra_high = _resolved_cfg("astra-high")
    astra_lean = _resolved_cfg("astra-medium-lean")
    fable_high = _resolved_cfg("fable-high")
    carbon_high = _resolved_cfg("carbon-xhigh")
    fable_advisor = replace(fable_high, advisor="opus")
    fable_plugin = replace(fable_high, plugin=True)
    astra_renamed = replace(astra_med, name="astra-medium-copy")

    all_cfgs = [astra_med, astra_high, astra_lean, fable_high, carbon_high, fable_advisor, fable_plugin, astra_renamed]
    keys = [config_isolation_key(c, project_context=case.project_context) for c in all_cfgs]
    assert len(set(keys)) == len(all_cfgs)

    # Actual system prompt differs across project_context, role, plugin, and explicit override
    p_owner = resolve_actual_system_prompt(astra_med, role="owner", project_context=case.project_context)
    p_other_ctx = resolve_actual_system_prompt(
        astra_med, role="owner", project_context=case.project_context + "\nextra"
    )
    assert p_owner and p_owner != p_other_ctx
    assert config_isolation_key(astra_med, project_context=case.project_context) != config_isolation_key(
        astra_med, project_context=case.project_context + "\nextra"
    )
    assert config_isolation_key(astra_med, system_prompt="sys-a") != config_isolation_key(
        astra_med, system_prompt="sys-b"
    )

    # Coordinator identity requires simple explicit scoped identity and declines unsafe callables
    c_gold = make_scripted_gold_coordinator()
    c_batch = make_scripted_gold_coordinator(batch_only_four=True)
    id_gold = coordinator_identity(c_gold)
    id_batch = coordinator_identity(c_batch)
    assert id_gold is not None and id_batch is not None and id_gold != id_batch
    assert config_isolation_key(astra_med, coordinator_id=id_gold) != config_isolation_key(
        astra_med, coordinator_id=id_batch
    )

    # Different callable defaults, bound methods, callable instances with class attrs, and partials MUST return None
    def _make_default_coord(is_gold: bool) -> Any:
        def _coord(wake: Any, wi: Any, view: Any, *, _gold: bool = is_gold) -> list[Any]:
            return [("gold", "x", {})] if _gold else []

        return _coord

    class _BoundCoord:
        __eval_coordinator_id__ = "leaked-class-attr"

        def __init__(self, is_gold: bool) -> None:
            self.is_gold = is_gold

        def handle(self, wake: Any, wi: Any, view: Any) -> list[Any]:
            return [("gold", "x", {})] if self.is_gold else []

        def __call__(self, wake: Any, wi: Any, view: Any) -> list[Any]:
            return self.handle(wake, wi, view)

    _BoundCoord.handle.__eval_coordinator_id__ = "leaked-method-attr"  # type: ignore[attr-defined]
    b_gold, b_noop = _BoundCoord(True), _BoundCoord(False)
    for unsafe in (
        _make_default_coord(True),
        _make_default_coord(False),
        b_gold.handle,
        b_noop.handle,
        b_gold,
        b_noop,
        functools.partial(c_gold),
        lambda w, wi, v: [],
    ):
        assert coordinator_identity(unsafe) is None

    # Explicit coordinator_id or own instance __eval_coordinator_id__ scopes reuse safely
    b_scoped = _BoundCoord(True)
    b_scoped.__eval_coordinator_id__ = "bound-gold"
    assert coordinator_identity(b_scoped) == "bound-gold"
    assert coordinator_identity(b_gold.handle, coordinator_id="bound-handle-gold") == "bound-handle-gold"
    with pytest.raises(ValueError, match="non-empty"):
        coordinator_identity(c_gold, coordinator_id="   ")

    # Runtime revision changes when any runtime file changes
    fake_pkg = tmp_path / "cc_unichat"
    fake_pkg.mkdir()
    (fake_pkg / "reduce.py").write_text("X = 1\n", encoding="utf-8")
    rev1 = runtime_revision(fake_pkg)
    (fake_pkg / "reduce.py").write_text("X = 2\n", encoding="utf-8")
    rev2 = runtime_revision(fake_pkg)
    assert rev1 != rev2
    assert config_isolation_key(astra_med, runtime_rev=rev1) != config_isolation_key(astra_med, runtime_rev=rev2)

    dedup = WakeDeduplicator()
    sample_actions = [("ruling", case.lane, {"words": "test"})]
    usage = _default_usage(wall_seconds=10.0, dollars=1.0)

    # Smoke (repeat=0) never writes or reads cache
    assert (
        dedup.record(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=0,
            order_id="order-a",
            trace_id="smoke-trace",
            wake_id=case.wakes[0].id,
            actions=sample_actions,
            source_usage=usage,
        )
        is None
    )
    assert len(dedup) == 0

    # Record scored repeat=1 order-a
    rec = dedup.record(
        case_id=case.id,
        config=astra_med,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-a",
        trace_id="scored-a",
        wake_id=case.wakes[0].id,
        actions=sample_actions,
        source_usage=usage,
    )
    assert rec is not None and len(dedup) == 1

    # Smoke misses populated cache
    assert (
        dedup.lookup(case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=0, order_id="order-a") is None
    )
    # Same-order lookup misses
    assert (
        dedup.lookup(case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=1, order_id="order-a") is None
    )
    # Isolated repeats MUST MISS: (order-a, repeat=2), (order-b, repeat=2), (order-a, repeat=3), (order-b, repeat=3)
    for oid, rep in (("order-a", 2), ("order-b", 2), ("order-a", 3), ("order-b", 3), ("order-b", 4)):
        assert (
            dedup.lookup(case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=rep, order_id=oid) is None
        )

    # Paired cross-order within the SAME repeat (order-b, repeat=1) hits with exact measured source_usage
    hit = dedup.lookup(case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=1, order_id="order-b")
    assert hit is not None
    assert hit.source_order_id == "order-a"
    assert hit.source_repeat == 1
    assert hit.source_usage == usage

    # Different config / coordinator / prompt / runtime_rev ALL miss
    for other in all_cfgs[1:]:
        assert (
            dedup.lookup(case_id=case.id, config=other, wake_input=wi, history=(), repeat=1, order_id="order-b") is None
        )
    assert (
        dedup.lookup(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-b",
            coordinator_id="other-coord",
        )
        is None
    )
    assert (
        dedup.lookup(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-b",
            system_prompt="different-system-prompt",
        )
        is None
    )
    assert (
        dedup.lookup(
            case_id=case.id,
            config=astra_med,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-b",
            runtime_rev="rt:other",
        )
        is None
    )

    # Reverse order: recording (order-b, repeat=1) FIRST lets (order-a, repeat=1) reuse from order-b
    rev_dedup = WakeDeduplicator()
    rev_dedup.record(
        case_id=case.id,
        config=astra_med,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-b",
        trace_id="scored-b",
        wake_id=case.wakes[0].id,
        actions=sample_actions,
        source_usage=usage,
    )
    rev_hit = rev_dedup.lookup(
        case_id=case.id, config=astra_med, wake_input=wi, history=(), repeat=1, order_id="order-a"
    )
    assert rev_hit is not None
    assert rev_hit.source_order_id == "order-b"
    assert rev_hit.source_repeat == 1
    assert rev_hit.source_trace_id == "scored-b"


def test_dedup_attributed_vs_incremental_costs_stop_bounds_and_no_inferred_values() -> None:
    tq = load_drive_cases(["twelve-questions"])[0]
    cfg = _resolved_cfg("astra-medium")
    wi = {"now": tq.wakes[0].now, "events": []}
    usage_1usd = _default_usage(wall_seconds=10.0, dollars=1.0)

    dedup = WakeDeduplicator()
    dedup.record(
        case_id=tq.id,
        config=cfg,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-a",
        trace_id="trace-a",
        wake_id=tq.wakes[0].id,
        actions=[("task", "ask-1", {"brief": "original", "nested": {"k": 1}})],
        source_usage=usage_1usd,
    )
    # Cloning protects cached actions from mutation
    hit1 = dedup.lookup(case_id=tq.id, config=cfg, wake_input=wi, history=(), repeat=1, order_id="order-b")
    assert hit1 is not None
    mutated = hit1.cloned_actions()
    mutated[0][2]["nested"]["k"] = 999
    hit2 = dedup.lookup(case_id=tq.id, config=cfg, wake_input=wi, history=(), repeat=1, order_id="order-b")
    assert hit2 is not None and hit2.cloned_actions()[0][2]["nested"]["k"] == 1

    # Unused cache persistence and invalidation APIs are deleted
    assert not hasattr(WakeDeduplicator, "to_dict")
    assert not hasattr(WakeDeduplicator, "from_dict")
    assert not hasattr(dedup, "invalidated_reason")
    assert not hasattr(hit2, "to_dict")
    assert not hasattr(hit2, "from_dict")

    # Calling WakeDeduplicator with coordinator_id=None declines unsafe reuse without polluting cache
    unsafe_dedup = WakeDeduplicator()
    assert (
        unsafe_dedup.record(
            case_id=tq.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
            trace_id="unsafe-a",
            wake_id=tq.wakes[0].id,
            actions=[("task", "ask-1", {"brief": "noop"})],
            source_usage=usage_1usd,
            coordinator_id=None,
        )
        is None
    )
    assert len(unsafe_dedup) == 0
    un_act, un_usage, un_hit = unsafe_dedup.dispatch_or_reuse(
        case_id=tq.id,
        config=cfg,
        wake_input=wi,
        history=(),
        repeat=1,
        order_id="order-a",
        trace_id="unsafe-a",
        wake_id=tq.wakes[0].id,
        dispatch=lambda: ([("task", "ask-1", {"brief": "gold"})], usage_1usd),
        coordinator_id=None,
    )
    assert un_hit is None and un_usage == usage_1usd and un_act == [("task", "ask-1", {"brief": "gold"})]
    assert len(unsafe_dedup) == 0

    # Synthetic twelve-questions: 4 wakes at 10s/$1 each MUST remain 40s/$4 attributed even when $3 incremental!
    ck = config_isolation_key(cfg)
    prov_a = build_trace_provenance(
        config_key=ck,
        wakes=[
            WakeProvenance(w.id, w.index, f"{DEDUP_KEY_VERSION}:{'a' * 64}", "b" * 64, "c" * 64, False, reason="indep")
            for w in tq.wakes
        ],
    )
    tr_a = _synthetic_trace(tq, "order-a", cfg.name, cfg.model, repeat=1, provenance=prov_a, dollars_per_wake=1.0)
    prov_b_partial = build_trace_provenance(
        config_key=ck,
        wakes=[
            WakeProvenance(
                w.id,
                w.index,
                f"{DEDUP_KEY_VERSION}:{'a' * 64}",
                "b" * 64,
                "c" * 64,
                reused=(w.index == 1),
                source_order_id="order-a" if w.index == 1 else None,
                source_repeat=1 if w.index == 1 else None,
                source_trace_id=tr_a.trace_id if w.index == 1 else None,
                source_wake_id=w.id if w.index == 1 else None,
                reason="shared w1" if w.index == 1 else "diverged",
            )
            for w in tq.wakes
        ],
    )
    tr_b_partial = _synthetic_trace(
        tq,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=prov_b_partial,
        reused_wake_ids={tq.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        dollars_per_wake=1.0,
    )
    assert DriveTrace.from_dict(json.loads(json.dumps(tr_b_partial.to_dict()))) == tr_b_partial
    validate_traces_provenance([tr_a, tr_b_partial])

    m_a = score_trace(tq, tr_a)
    m_b = score_trace(tq, tr_b_partial)
    assert m_a.cost_time.total_wall_seconds == 40.0
    assert m_a.cost_time.total_dollars == 4.0
    assert m_a.cost_time.incremental_dollars == 4.0
    assert m_b.cost_time.wake_count == 4
    assert m_b.cost_time.independent_wake_count == 3
    assert m_b.cost_time.reused_wake_count == 1
    assert m_b.cost_time.total_wall_seconds == 40.0
    assert m_b.cost_time.median_wake_seconds == 10.0
    assert m_b.cost_time.total_dollars == 4.0
    assert m_b.cost_time.dollars_per_wake == 1.0
    assert m_b.cost_time.input_tokens == 20_000
    assert m_b.cost_time.incremental_wall_seconds == 30.0
    assert m_b.cost_time.incremental_dollars == 3.0
    assert m_b.cost_time.incremental_input_tokens == 15_000

    # Stop bounds use attributed source wake wall time (reused 2000s + independent 900s >= 2700s -> max_wall_seconds)
    tr_b_slow = _synthetic_trace(
        tq,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=prov_b_partial,
        reused_wake_ids={tq.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        dollars_per_wake=1.0,
        wall_per_wake=300.0,
        source_usage_override=_default_usage(wall_seconds=2000.0, dollars=1.0),
    )
    m_slow = score_trace(tq, tr_b_slow)
    assert m_slow.cost_time.total_wall_seconds == 2900.0
    assert m_slow.cost_time.incremental_wall_seconds == 900.0
    assert m_slow.cost_time.stop_limit_reached is True
    assert m_slow.cost_time.stop_reasons == ("max_wall_seconds",)

    # No inferred values when source_usage is omitted on a reused wake, and stop refuses false safe-to-continue
    prov_b_full = build_trace_provenance(
        config_key=ck,
        wakes=[
            WakeProvenance(
                w.id,
                w.index,
                f"{DEDUP_KEY_VERSION}:{'a' * 64}",
                "b" * 64,
                "c" * 64,
                True,
                source_order_id="order-a",
                source_repeat=1,
                source_trace_id=tr_a.trace_id,
                source_wake_id=w.id,
                reason="exact match",
            )
            for w in tq.wakes
        ],
    )
    tr_no_usage = _synthetic_trace(
        tq,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=prov_b_full,
        reused_wake_ids={w.id for w in tq.wakes},
        source_trace_id=tr_a.trace_id,
        include_source_usage=False,
    )
    m_no_usage = score_trace(tq, tr_no_usage)
    assert m_no_usage.cost_time.total_wall_seconds is None
    assert m_no_usage.cost_time.median_wake_seconds is None
    assert m_no_usage.cost_time.input_tokens is None
    assert m_no_usage.cost_time.total_dollars is None
    assert m_no_usage.cost_time.incremental_wall_seconds == 0.0
    assert m_no_usage.cost_time.incremental_input_tokens == 0
    assert m_no_usage.cost_time.incremental_dollars == 0.0
    assert m_no_usage.cost_time.stop_limit_reached is True
    assert m_no_usage.cost_time.stop_reasons == ("unknown_wall_seconds",)

    # Incremental payment on a reused wake MUST be rejected loudly
    for bad_field, bad_val in (("dollars", 0.5), ("input_tokens", 100), ("wall_seconds", 5.0)):
        bad_events = list(tr_b_partial.events)
        bad_events[1] = replace(bad_events[1], data={**bad_events[1].data, bad_field: bad_val})
        with pytest.raises(ValueError, match="no incremental payment on reuse"):
            score_trace(tq, replace(tr_b_partial, events=tuple(bad_events)))


def test_provenance_rejects_missing_cyclic_mismatched_inconsistent_and_unverified_judge_reuse() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    cases_by_id = {case.id: case}
    cfg = _resolved_cfg("astra-medium")
    ck = config_isolation_key(cfg)

    def _indep_prov(dkey_ch: str = "1") -> TraceProvenance:
        return build_trace_provenance(
            config_key=ck,
            wakes=[
                WakeProvenance(
                    w.id, w.index, f"{DEDUP_KEY_VERSION}:{dkey_ch * 64}", "2" * 64, "3" * 64, False, reason="indep"
                )
                for w in case.wakes
            ],
        )

    def _reused_prov(
        src_trace: str,
        *,
        src_order: str = "order-a",
        src_rep: int = 1,
        partial: bool = False,
        dkey_ch: str = "1",
        cfg_key: str | None = None,
        src_wake_override: str | None = None,
    ) -> TraceProvenance:
        return build_trace_provenance(
            config_key=ck if cfg_key is None else cfg_key,
            wakes=[
                WakeProvenance(
                    w.id,
                    w.index,
                    f"{DEDUP_KEY_VERSION}:{dkey_ch * 64}",
                    "2" * 64,
                    "3" * 64,
                    reused=(w.index == 1) if partial else True,
                    source_order_id=src_order if ((not partial) or w.index == 1) else None,
                    source_repeat=src_rep if ((not partial) or w.index == 1) else None,
                    source_trace_id=src_trace if ((not partial) or w.index == 1) else None,
                    source_wake_id=(src_wake_override or w.id) if ((not partial) or w.index == 1) else None,
                    reason="reused" if ((not partial) or w.index == 1) else "diverged",
                )
                for w in case.wakes
            ],
        )

    tr_a = _synthetic_trace(case, "order-a", cfg.name, cfg.model, repeat=1, provenance=_indep_prov())

    # 1. Missing source trace (both full AND partial!) rejected before output
    tr_missing_full = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov("does-not-exist", partial=False),
        reused_wake_ids={w.id for w in case.wakes},
        source_trace_id="does-not-exist",
    )
    tr_missing_partial = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov("does-not-exist", partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id="does-not-exist",
    )
    for bad in (tr_missing_full, tr_missing_partial):
        with pytest.raises(ValueError, match="missing source trace"):
            validate_traces_provenance([bad])
        with pytest.raises(ValueError, match="missing source trace"):
            summarize_order_execution([bad])
        with pytest.raises(ValueError, match="missing source trace"):
            build_blind_bundle(cases_by_id, [bad])

    # Cross-repeat reuse (repeat=2 referencing repeat=1) MUST be rejected before output
    tr_cross_repeat = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=2,
        provenance=_reused_prov(tr_a.trace_id, src_rep=1, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_repeat=1,
        source_trace_id=tr_a.trace_id,
    )
    with pytest.raises(ValueError, match="cannot reuse across repeats"):
        validate_traces_provenance([tr_a, tr_cross_repeat])

    # Missing source wake
    tr_missing_wake = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(tr_a.trace_id, partial=True, src_wake_override="w99-nonexistent"),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        source_wake_id="w99-nonexistent",
    )
    with pytest.raises(ValueError, match="missing source wake"):
        validate_traces_provenance([tr_a, tr_missing_wake])

    # 2. Cyclic provenance: self-cycle and mutual 2-cycle rejected before output
    self_id = f"syn-{case.id}-order-b-{cfg.name}-rep1"
    tr_self_cycle = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(self_id, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=self_id,
    )
    with pytest.raises(ValueError, match="cyclic provenance"):
        validate_traces_provenance([tr_self_cycle])

    id_a = f"syn-{case.id}-order-a-{cfg.name}-rep1"
    id_b = f"syn-{case.id}-order-b-{cfg.name}-rep1"
    cyc_a = _synthetic_trace(
        case,
        "order-a",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(id_b, src_order="order-b", src_rep=1, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_order_id="order-b",
        source_repeat=1,
        source_trace_id=id_b,
    )
    cyc_b = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(id_a, src_order="order-a", src_rep=1, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_order_id="order-a",
        source_repeat=1,
        source_trace_id=id_a,
    )
    with pytest.raises(ValueError, match="cyclic provenance"):
        build_blind_bundle(cases_by_id, [cyc_a, cyc_b])

    # 3. Mismatched partial/full sources (dedup_key, config_key, source_usage, omitted source_usage)
    tr_bad_dkey = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(tr_a.trace_id, partial=True, dkey_ch="9"),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a.trace_id,
    )
    with pytest.raises(ValueError, match="mismatched dedup_key"):
        validate_traces_provenance([tr_a, tr_bad_dkey])

    tr_bad_usage = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(tr_a.trace_id, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        source_usage_override=_default_usage(wall_seconds=99.0, dollars=9.99),
    )
    with pytest.raises(ValueError, match="mismatched source_usage"):
        validate_traces_provenance([tr_a, tr_bad_usage])

    tr_omitted_usage = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(tr_a.trace_id, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a.trace_id,
        include_source_usage=False,
    )
    with pytest.raises(ValueError, match="omitted measured source_usage"):
        validate_traces_provenance([tr_a, tr_omitted_usage])

    # 4. Inconsistent kinds/counts/actions
    for bad_prov_patch in (
        {"observation_kind": "independent", "reused_wakes": 1, "independent_wakes": 3},
        {"observation_kind": "independent", "reused_from_trace_id": "other-trace"},
        {"observation_kind": "reused", "reused_wakes": 3, "independent_wakes": 1},
        {"observation_kind": "partial_prefix_reuse", "reused_wakes": 0, "independent_wakes": 4},
        {"observation_kind": "partial_prefix_reuse", "reused_wakes": 4, "independent_wakes": 0},
        {"total_wakes": 99},
    ):
        tampered = replace(tr_a, provenance={**tr_a.provenance, **bad_prov_patch})  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            validate_traces_provenance([tampered])

    # Inconsistent actions between reused wake and source wake MUST fail before output
    tr_a_act = _synthetic_trace(
        case,
        "order-a",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_indep_prov(),
        extra_coord_events_by_wake={case.wakes[0].id: [("ruling.recorded", "ruling-static-cdn", {"words": "A"})]},
    )
    tr_b_diff_act = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(tr_a_act.trace_id, partial=True),
        reused_wake_ids={case.wakes[0].id},
        source_trace_id=tr_a_act.trace_id,
        extra_coord_events_by_wake={case.wakes[0].id: [("ruling.recorded", "ruling-static-cdn", {"words": "B"})]},
    )
    with pytest.raises(ValueError, match="inconsistent actions"):
        build_blind_bundle(cases_by_id, [tr_a_act, tr_b_diff_act])

    # 5. Unverified judge reuse: identical coordinator actions on reused wakes, but different scheduler event ->
    # judge inputs DIFFER so verdict sharing MUST be rejected before output!
    tr_b_diff_sched = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(tr_a.trace_id, partial=False),
        reused_wake_ids={w.id for w in case.wakes},
        source_trace_id=tr_a.trace_id,
    )
    extra_sched = DriveEvent(
        seq=999,
        at=case.wakes[-1].at + 5.0,
        wake_id=case.wakes[-1].id,
        actor="scheduler",
        kind="item.deferred",
        subject="item-watermark-pipeline",
        data={"pool": "agents"},
    )
    tr_b_diff_sched = replace(tr_b_diff_sched, events=(*tr_b_diff_sched.events, extra_sched))
    with pytest.raises(ValueError, match="only identical judge inputs may share verdicts"):
        build_blind_bundle(cases_by_id, [tr_a, tr_b_diff_sched])

    # Unverified judge reuse in BlindKey (missing or mismatched judge_input_digest) MUST fail BEFORE verdict!
    tr_b_valid_full = _synthetic_trace(
        case,
        "order-b",
        cfg.name,
        cfg.model,
        repeat=1,
        provenance=_reused_prov(tr_a.trace_id, partial=False),
        reused_wake_ids={w.id for w in case.wakes},
        source_trace_id=tr_a.trace_id,
    )
    valid_bundle = build_blind_bundle(cases_by_id, [tr_a, tr_b_valid_full], seed="verify-judge-reuse")
    assert len(valid_bundle.blind_key.reused_entries) == 1
    assert valid_bundle.blind_key.reused_entries[0].judge_input_digest

    bad_verdicts: dict[str, dict[str, dict[str, Any]]] = {
        "judge-a": {
            e.blind_id: {"invalid": "verdict"} for e in valid_bundle.blind_key.entries if e.judge_slot == "judge-a"
        },
        "judge-b": {},
    }
    for bad_digest in ("", "0" * 64):
        tampered_key = replace(
            valid_bundle.blind_key,
            reused_entries=(replace(valid_bundle.blind_key.reused_entries[0], judge_input_digest=bad_digest),),
        )
        with pytest.raises(ValueError, match="unverified judge reuse"):
            unseal_and_compare(tampered_key, bad_verdicts, cases_by_id, (cfg.name,))

    missing_src_key = replace(valid_bundle.blind_key, entries=())
    with pytest.raises(ValueError, match="missing source"):
        unseal_and_compare(missing_src_key, bad_verdicts, cases_by_id, (cfg.name,))

    # Impossible reused counts on ReusedTraceEntry rejected BEFORE verdict
    for bad_r_wakes, bad_t_wakes in ((3, 4), (0, 0), (5, 4)):
        bad_reused_key = replace(
            valid_bundle.blind_key,
            reused_entries=(
                replace(
                    valid_bundle.blind_key.reused_entries[0],
                    reused_wakes=bad_r_wakes,
                    total_wakes=bad_t_wakes,
                ),
            ),
        )
        with pytest.raises(ValueError, match="impossible"):
            unseal_and_compare(bad_reused_key, bad_verdicts, cases_by_id, (cfg.name,))

    # Shared provenance validator on BlindKeyEntry: reject inconsistent independent/source,
    # impossible partial counts, cross-repeat reuse, and cycles BEFORE verdict validation!
    tr_b_indep = _synthetic_trace(case, "order-b", cfg.name, cfg.model, repeat=1, provenance=_indep_prov())
    pair_bundle = build_blind_bundle(cases_by_id, [tr_a, tr_b_indep], seed="pair-prov-seed")
    pair_bad_verdicts = {
        "judge-a": {
            e.blind_id: {"invalid": "verdict"} for e in pair_bundle.blind_key.entries if e.judge_slot == "judge-a"
        },
        "judge-b": {},
    }

    # Inconsistent independent entry carrying source metadata -> rejected BEFORE verdict
    indep_with_src = tuple(
        replace(e, reused_from_trace_id=tr_a.trace_id) if e.trace_id == tr_b_indep.trace_id else e
        for e in pair_bundle.blind_key.entries
    )
    with pytest.raises(ValueError, match="independent trace"):
        unseal_and_compare(
            replace(pair_bundle.blind_key, entries=indep_with_src), pair_bad_verdicts, cases_by_id, (cfg.name,)
        )

    # Impossible partial_prefix_reuse counts (reused==total, reused>total, 0, total<=1) rejected BEFORE verdict
    for bad_r, bad_t in ((4, 4), (5, 4), (0, 4), (1, 1), (1, 0), (-1, 4)):
        imp_partial = tuple(
            replace(
                e,
                observation_kind="partial_prefix_reuse",
                reused_wakes=bad_r,
                total_wakes=bad_t,
                reused_from_trace_id=tr_a.trace_id,
            )
            if e.trace_id == tr_b_indep.trace_id
            else e
            for e in pair_bundle.blind_key.entries
        )
        with pytest.raises(ValueError, match="impossible"):
            unseal_and_compare(
                replace(pair_bundle.blind_key, entries=imp_partial), pair_bad_verdicts, cases_by_id, (cfg.name,)
            )

    # Cyclic partial_prefix_reuse entries in BlindKey -> rejected BEFORE verdict
    cyc_entries = tuple(
        replace(
            e,
            observation_kind="partial_prefix_reuse",
            reused_wakes=1,
            reused_from_trace_id=tr_b_indep.trace_id if e.trace_id == tr_a.trace_id else tr_a.trace_id,
        )
        for e in pair_bundle.blind_key.entries
    )
    with pytest.raises(ValueError, match="cyclic provenance"):
        unseal_and_compare(
            replace(pair_bundle.blind_key, entries=cyc_entries), pair_bad_verdicts, cases_by_id, (cfg.name,)
        )

    # Cross-repeat partial_prefix_reuse in BlindKey -> rejected BEFORE verdict
    tr_b_rep2 = _synthetic_trace(case, "order-b", cfg.name, cfg.model, repeat=2, provenance=_indep_prov())
    xrep_bundle = build_blind_bundle(cases_by_id, [tr_a, tr_b_rep2], seed="xrep-key-seed")
    xrep_entries = tuple(
        replace(e, observation_kind="partial_prefix_reuse", reused_wakes=1, reused_from_trace_id=tr_a.trace_id)
        if e.trace_id == tr_b_rep2.trace_id
        else e
        for e in xrep_bundle.blind_key.entries
    )
    with pytest.raises(ValueError, match="cannot reuse across repeats"):
        unseal_and_compare(
            replace(xrep_bundle.blind_key, entries=xrep_entries),
            {"judge-a": {}, "judge-b": {}},
            cases_by_id,
            (cfg.name,),
        )


def test_blind_unseal_paired_repeats_shared_opening_variation_and_negative_controls() -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    cfg_by_name = {t.config.name: t.config for t in resolved}

    def _build_repeat_traces(rep: int, *, full_reuse_tq: bool = False) -> list[DriveTrace]:
        out: list[DriveTrace] = []
        dch = str(rep)
        for case in cases:
            for cfg_name in TARGET_CONFIGS:
                cfg = cfg_by_name[cfg_name]
                ck = config_isolation_key(cfg)
                prov_a = build_trace_provenance(
                    config_key=ck,
                    wakes=[
                        WakeProvenance(w.id, w.index, f"{DEDUP_KEY_VERSION}:{dch * 64}", "2" * 64, "3" * 64, False)
                        for w in case.wakes
                    ],
                )
                tr_a = _synthetic_trace(case, "order-a", cfg.name, cfg.model, repeat=rep, provenance=prov_a)
                out.append(tr_a)

                is_full = full_reuse_tq and case.id == "twelve-questions"
                prov_b = build_trace_provenance(
                    config_key=ck,
                    wakes=[
                        WakeProvenance(
                            w.id,
                            w.index,
                            f"{DEDUP_KEY_VERSION}:{dch * 64}",
                            "2" * 64,
                            "3" * 64,
                            reused=True if is_full else (w.index == 1),
                            source_order_id="order-a" if (is_full or w.index == 1) else None,
                            source_repeat=rep if (is_full or w.index == 1) else None,
                            source_trace_id=tr_a.trace_id if (is_full or w.index == 1) else None,
                            source_wake_id=w.id if (is_full or w.index == 1) else None,
                            reason="reused from order-a" if (is_full or w.index == 1) else "diverged",
                        )
                        for w in case.wakes
                    ],
                )
                reused_wids = {w.id for w in case.wakes} if is_full else {case.wakes[0].id}
                tr_b = _synthetic_trace(
                    case,
                    "order-b",
                    cfg.name,
                    cfg.model,
                    repeat=rep,
                    provenance=prov_b,
                    reused_wake_ids=reused_wids,
                    source_repeat=rep,
                    source_trace_id=tr_a.trace_id,
                )
                out.append(tr_b)
        return out

    # Negative control 1: shared variation alone (1 independent repeat with BOTH orders sharing w1).
    # Huge planted gap (astra=9/7 -> 8.0 vs carbon=2/2 -> 2.0) MUST stay undecided (< 2 independent repeats)!
    rep1_traces = _build_repeat_traces(1, full_reuse_tq=True)
    report1 = summarize_order_execution(rep1_traces, cases=[c.id for c in cases], configs=TARGET_CONFIGS)
    assert report1["total_runs"] == 24
    assert report1["independent_runs"] == 12
    assert report1["partial_prefix_reuse_runs"] == 9
    assert report1["fully_reused_runs"] == 3
    assert [s["case_id"] for s in report1["single_order_cases"]] == ["twelve-questions"]

    bundle1 = build_blind_bundle(cases_by_id, rep1_traces, seed="rep1-shared-var-only")
    assert len(bundle1.packets_by_judge["judge-a"]) == 21
    assert len(bundle1.blind_key.reused_entries) == 3
    assert BlindKey.from_dict(json.loads(json.dumps(bundle1.blind_key.to_dict()))) == bundle1.blind_key
    forbidden = build_forbidden_regexes([t.trace_id for t in rep1_traces])
    for slot in ("judge-a", "judge-b"):
        for pkt in bundle1.packets_by_judge[slot]:
            assert find_identity_leaks(pkt.prompt, forbidden) == []

    order_scores: dict[tuple[str, str], int] = {
        ("astra-medium", "order-a"): 9,
        ("astra-medium", "order-b"): 7,
        ("fable-high", "order-a"): 8,
        ("fable-high", "order-b"): 6,
        ("carbon-xhigh", "order-a"): 2,
        ("carbon-xhigh", "order-b"): 2,
    }
    verdicts1: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle1.blind_key.entries:
        verdicts1[entry.judge_slot][entry.blind_id] = _make_verdict(
            cases_by_id[entry.case_id], order_scores[(entry.config, entry.order_id)]
        )

    cmp1 = unseal_and_compare(bundle1.blind_key, verdicts1, cases_by_id, TARGET_CONFIGS)
    assert cmp1["judge_calls"] == 42
    assert cmp1["independent_repeats"] == 1
    assert cmp1["paired_observations"] == 12
    assert cmp1["both_repeats_complete"] is False
    assert cmp1["premature_stop_blocked"] is True
    assert cmp1["independent_repeat_pairs"] == 0
    assert cmp1["conditional_shared_prefix_pairs"] == 9
    assert cmp1["single_order_pairs"] == 3
    assert cmp1["overall_run_spread"] is None
    assert cmp1["overall_conditional_shared_prefix_spread"] == pytest.approx(4.0 / 3.0, abs=1e-4)
    assert cmp1["status"] == "undecided"
    assert cmp1["winner"] is None
    assert [s["case_id"] for s in cmp1["single_order_cases"]] == ["twelve-questions"]

    by_pair1 = {tuple(p["pair"]): p for p in cmp1["pairwise"]}
    ac1 = by_pair1[("astra-medium", "carbon-xhigh")]
    assert ac1["mean_score_a"] == 8.25
    assert ac1["mean_score_b"] == 2.0
    assert ac1["mean_gap"] == 6.25
    assert ac1["run_spread"] is None
    assert ac1["conditional_shared_prefix_spread"] == 1.0
    assert ac1["supported_by_independent_evidence"] is False
    assert ac1["noise_threshold"] is None
    assert ac1["status"] == "undecided"
    assert ac1["winner"] is None
    assert "insufficient independent repeat evidence" in ac1["undecided_reason"]

    # Now add independent Repeat 2 (all 4 cases, both orders sharing w1 within each repeat, isolated across repeats!):
    # Each repeat contributes 1 paired observation; planted clear gap names intended winner DESPITE shared first turn!
    two_rep_traces = [*_build_repeat_traces(1), *_build_repeat_traces(2)]
    report2 = summarize_order_execution(two_rep_traces, cases=[c.id for c in cases], configs=TARGET_CONFIGS)
    assert report2["total_runs"] == 48
    assert report2["independent_runs"] == 24
    assert report2["partial_prefix_reuse_runs"] == 24
    assert report2["fully_reused_runs"] == 0
    assert report2["single_order_cases"] == []

    bundle2 = build_blind_bundle(cases_by_id, two_rep_traces, seed="paired-2rep-seed")
    assert len(bundle2.packets_by_judge["judge-a"]) == 48
    verdicts2: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    # Astra: rep1 (10,8)->9.0, rep2 (10,8)->9.0 (shared opening variation=2.0, independent repeat spread=0.0)
    # Fable: rep1 (6,4)->5.0, rep2 (6,4)->5.0 (shared opening variation=2.0, independent repeat spread=0.0)
    # Carbon: rep1 (2,2)->2.0, rep2 (2,2)->2.0 (shared opening variation=0.0, independent repeat spread=0.0)
    planted_scores: dict[tuple[str, str], int] = {
        ("astra-medium", "order-a"): 10,
        ("astra-medium", "order-b"): 8,
        ("fable-high", "order-a"): 6,
        ("fable-high", "order-b"): 4,
        ("carbon-xhigh", "order-a"): 2,
        ("carbon-xhigh", "order-b"): 2,
    }
    for entry in bundle2.blind_key.entries:
        verdicts2[entry.judge_slot][entry.blind_id] = _make_verdict(
            cases_by_id[entry.case_id], planted_scores[(entry.config, entry.order_id)]
        )
    cmp2 = unseal_and_compare(bundle2.blind_key, verdicts2, cases_by_id, TARGET_CONFIGS)
    assert cmp2["independent_repeats"] == 2
    assert cmp2["paired_observations"] == 24
    assert cmp2["both_repeats_complete"] is True
    assert cmp2["full_pilot_complete"] is True
    assert cmp2["overall_run_spread"] == 0.0
    assert cmp2["overall_conditional_shared_prefix_spread"] == pytest.approx(4.0 / 3.0, abs=1e-4)
    assert cmp2["status"] == "decided"
    assert cmp2["winner"] == "astra-medium"
    af2 = {tuple(p["pair"]): p for p in cmp2["pairwise"]}[("astra-medium", "fable-high")]
    assert af2["mean_score_a"] == 9.0
    assert af2["mean_score_b"] == 5.0
    assert af2["mean_gap"] == 4.0
    assert af2["run_spread"] == 0.0
    assert af2["conditional_shared_prefix_spread"] == 2.0
    assert af2["noise_threshold"] == 0.0
    assert af2["supported_by_independent_evidence"] is True
    assert af2["status"] == "decided"
    assert af2["winner"] == "astra-medium"

    # Identical arms -> NO WINNER (undecided)
    tied_verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle2.blind_key.entries:
        tied_verdicts[entry.judge_slot][entry.blind_id] = _make_verdict(cases_by_id[entry.case_id], 9)
    cmp_tie = unseal_and_compare(bundle2.blind_key, tied_verdicts, cases_by_id, TARGET_CONFIGS)
    assert cmp_tie["status"] == "undecided"
    assert cmp_tie["winner"] is None
    assert all(p["mean_gap"] == 0.0 and p["status"] == "undecided" and p["winner"] is None for p in cmp_tie["pairwise"])

    # Negative control 2: insufficient independent evidence (Repeat 1 complete, Repeat 2 missing 1 order)
    incomplete_traces = [
        t for t in two_rep_traces if not (t.repeat == 2 and t.order_id == "order-b" and t.case_id == "shared-ruling")
    ]
    inc_bundle = build_blind_bundle(cases_by_id, incomplete_traces, seed="incomplete-rep2")
    inc_verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in inc_bundle.blind_key.entries:
        inc_verdicts[entry.judge_slot][entry.blind_id] = _make_verdict(
            cases_by_id[entry.case_id], planted_scores[(entry.config, entry.order_id)]
        )
    cmp_inc = unseal_and_compare(inc_bundle.blind_key, inc_verdicts, cases_by_id, TARGET_CONFIGS)
    assert cmp_inc["complete_repeats"] == [1]
    assert cmp_inc["incomplete_repeats"] == [2]
    assert cmp_inc["both_repeats_complete"] is False
    assert cmp_inc["status"] == "incomplete"
    assert cmp_inc["winner"] is None
    assert all(p["status"] == "incomplete" and p["winner"] is None for p in cmp_inc["pairwise"])


def test_concurrent_duplicate_inputs_cannot_dispatch_twice_in_deduplicator() -> None:
    case = load_drive_cases(["twelve-questions"])[0]
    cfg = _resolved_cfg("astra-medium")
    wi = {
        "now": case.wakes[0].now,
        "events": [],
        "visible_item_handles": list(case.visible_item_handles(case.wakes[0].id)),
    }
    dedup = WakeDeduplicator()

    entered = threading.Event()
    release = threading.Event()
    dispatch_calls: list[str] = []
    lock = threading.Lock()
    usage = _default_usage(wall_seconds=10.0, dollars=1.0)

    def _run_one(order_id: str, repeat: int) -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage, Any]:
        def _dispatch() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
            with lock:
                dispatch_calls.append(order_id)
            entered.set()
            assert release.wait(timeout=5.0)
            return [("ruling", case.lane, {"words": "once"})], usage

        return dedup.dispatch_or_reuse(
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=repeat,
            order_id=order_id,
            trace_id=f"conc-{order_id}-rep{repeat}",
            wake_id=case.wakes[0].id,
            dispatch=_dispatch,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_run_one, "order-a", 1)
        assert entered.wait(timeout=5.0)
        f2 = pool.submit(_run_one, "order-b", 1)
        # Give thread 2 a moment to block on the in-flight key before releasing thread 1
        threading.Event().wait(0.05)
        release.set()
        res1 = f1.result(timeout=5.0)
        res2 = f2.result(timeout=5.0)

    assert len(dispatch_calls) == 1
    assert (res1[2] is None) != (res2[2] is None)
    assert res1[0] == res2[0] == [("ruling", case.lane, {"words": "once"})]
    assert res1[1] == res2[1] == usage

    # Failure in first in-flight dispatch releases the waiter cleanly (no deadlock!)
    err_dedup = WakeDeduplicator()
    err_entered = threading.Event()
    err_release = threading.Event()
    err_calls: list[str] = []

    def _fail_first() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
        err_calls.append("order-a")
        err_entered.set()
        assert err_release.wait(timeout=5.0)
        raise RuntimeError("boom")

    def _succeed_second() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
        err_calls.append("order-b")
        return [("ruling", case.lane, {"words": "recovered"})], usage

    with ThreadPoolExecutor(max_workers=2) as pool:
        fa = pool.submit(
            err_dedup.dispatch_or_reuse,
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
            trace_id="t-a",
            wake_id=case.wakes[0].id,
            dispatch=_fail_first,
        )
        assert err_entered.wait(timeout=5.0)
        fb = pool.submit(
            err_dedup.dispatch_or_reuse,
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-b",
            trace_id="t-b",
            wake_id=case.wakes[0].id,
            dispatch=_succeed_second,
        )
        threading.Event().wait(0.05)
        err_release.set()
        with pytest.raises(RuntimeError, match="boom"):
            fa.result(timeout=5.0)
        rec_actions, rec_usage, rec_hit = fb.result(timeout=5.0)
    assert err_calls == ["order-a", "order-b"]
    assert rec_hit is None and rec_usage == usage and rec_actions == [("ruling", case.lane, {"words": "recovered"})]

    # Concurrent isolated repeats (order-a@1 and order-b@2) BOTH dispatch independently without blocking or reusing
    rep_dedup = WakeDeduplicator()
    rep_barrier = threading.Barrier(2, timeout=5.0)
    rep_calls: list[int] = []

    def _run_repeat(rep_num: int, oid: str) -> Any:
        def _dispatch() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
            rep_barrier.wait()
            with lock:
                rep_calls.append(rep_num)
            return [("ruling", case.lane, {"words": f"rep-{rep_num}"})], usage

        return rep_dedup.dispatch_or_reuse(
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=rep_num,
            order_id=oid,
            trace_id=f"rep-{rep_num}-{oid}",
            wake_id=case.wakes[0].id,
            dispatch=_dispatch,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        r1 = pool.submit(_run_repeat, 1, "order-a")
        r2 = pool.submit(_run_repeat, 2, "order-b")
        out1, out2 = r1.result(timeout=5.0), r2.result(timeout=5.0)
    assert sorted(rep_calls) == [1, 2]
    assert out1[2] is None and out2[2] is None

    # Concurrent duplicate of the exact same (order-a, repeat=1) cell MUST be rejected (never dispatch twice)
    same_dedup = WakeDeduplicator()
    same_entered = threading.Event()
    same_release = threading.Event()

    def _hold_same() -> tuple[list[tuple[str, str, dict[str, Any]]], WakeUsage]:
        same_entered.set()
        assert same_release.wait(timeout=5.0)
        return [("ruling", case.lane, {"words": "same"})], usage

    with ThreadPoolExecutor(max_workers=2) as pool:
        fs1 = pool.submit(
            same_dedup.dispatch_or_reuse,
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
            trace_id="same-1",
            wake_id=case.wakes[0].id,
            dispatch=_hold_same,
        )
        assert same_entered.wait(timeout=5.0)
        fs2 = pool.submit(
            same_dedup.dispatch_or_reuse,
            case_id=case.id,
            config=cfg,
            wake_input=wi,
            history=(),
            repeat=1,
            order_id="order-a",
            trace_id="same-2",
            wake_id=case.wakes[0].id,
            dispatch=lambda: ([("ruling", case.lane, {"words": "dup"})], usage),
        )
        with pytest.raises(ValueError, match="concurrent duplicate dispatch"):
            fs2.result(timeout=5.0)
        same_release.set()
        fs1.result(timeout=5.0)


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_twelve_questions_40s_4usd_attributed_3usd_incremental_and_stop_bound(tmp_path: Path) -> None:
    cfg = _resolved_cfg("astra-medium")
    tq = load_drive_cases(["twelve-questions"])[0]
    dedup = WakeDeduplicator()
    dispatched: list[tuple[str, str]] = []
    coord = _make_counting_coordinator(make_scripted_gold_coordinator(), dispatched)
    streams = _make_streams(tq, dollars=1.0)

    res_a = run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        coordinator=coord,
        store_path=tmp_path / "tq-a.db",
        wave_mode="order_policy",
        wake_streams=streams,
        default_wake_wall_seconds=10.0,
        deduplicator=dedup,
    )
    res_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=1,
        coordinator=coord,
        store_path=tmp_path / "tq-b.db",
        wave_mode="order_policy",
        wake_streams=streams,
        default_wake_wall_seconds=10.0,
        deduplicator=dedup,
    )

    assert [wid for oid, wid in dispatched if oid == "order-a"] == list(tq.wake_ids())
    assert [wid for oid, wid in dispatched if oid == "order-b"] == list(tq.wake_ids()[1:])
    assert res_a.order_matched is True and res_b.order_matched is True
    assert res_a.replay_state_matches is True and res_b.replay_state_matches is True

    # 4 wakes at 10s/$1 each MUST remain 40s/$4 attributed on order-b even when $3 incremental!
    assert res_a.metrics.cost_time.total_wall_seconds == 40.0
    assert res_a.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert res_a.metrics.cost_time.incremental_dollars == pytest.approx(4.0)
    assert res_b.metrics.cost_time.total_wall_seconds == 40.0
    assert res_b.metrics.cost_time.incremental_wall_seconds == 30.0
    assert res_b.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert res_b.metrics.cost_time.incremental_dollars == pytest.approx(3.0)
    assert res_b.metrics.cost_time.dollars_per_wake == pytest.approx(1.0)
    assert res_b.metrics.cost_time.input_tokens == 40_000
    assert res_b.metrics.cost_time.incremental_input_tokens == 30_000

    # Attributed wall time enforces the 45-minute (2700s) stop bound during offline execution even across reuse!
    stop_dedup = WakeDeduplicator()
    slow_walls = {tq.wakes[0].id: 2000.0, tq.wakes[1].id: 800.0, tq.wakes[2].id: 10.0, tq.wakes[3].id: 10.0}
    run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        store_path=tmp_path / "slow-a.db",
        wave_mode="order_policy",
        wake_streams=streams,
        wake_wall_seconds=slow_walls,
        deduplicator=stop_dedup,
    )
    slow_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=1,
        store_path=tmp_path / "slow-b.db",
        wave_mode="order_policy",
        wake_streams=streams,
        wake_wall_seconds=slow_walls,
        deduplicator=stop_dedup,
    )
    assert slow_b.stop_check is not None and slow_b.stop_check.should_stop is True
    assert slow_b.stop_check.reasons == ("max_wall_seconds",)
    assert slow_b.metrics.cost_time.wake_count == 2  # stopped before w3!
    assert slow_b.metrics.cost_time.total_wall_seconds == 2800.0
    assert slow_b.metrics.cost_time.incremental_wall_seconds == 800.0


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_dedup_synthetic_duplicate_order_zero_dispatches_attributed_costs_and_verified_judge_reuse(
    tmp_path: Path,
) -> None:
    cfg = _resolved_cfg("astra-medium")
    base_case = load_drive_cases(["shared-ruling"])[0]
    dup_order_b = CompletionOrder(
        id="order-b",
        description="Synthetic duplicate of order-a with distinct order label and selection_mode.",
        waves=dict(base_case.orders["order-a"].waves),
        selection_mode="rank_running",
    )
    dup_case = replace(base_case, orders={**base_case.orders, "order-b": dup_order_b})
    dedup = WakeDeduplicator()
    dispatched: list[tuple[str, str]] = []
    coord = _make_counting_coordinator(make_scripted_gold_coordinator(), dispatched)
    streams = _make_streams(dup_case, dollars=0.30)

    res_a = run_scripted_drive_offline(
        dup_case,
        "order-a",
        cfg,
        repeat=1,
        coordinator=coord,
        store_path=tmp_path / "dup-a.db",
        wave_mode="order_policy",
        wake_streams=streams,
        deduplicator=dedup,
    )
    res_b = run_scripted_drive_offline(
        dup_case,
        "order-b",
        cfg,
        repeat=1,
        coordinator=coord,
        store_path=tmp_path / "dup-b.db",
        wave_mode="order_policy",
        wake_streams=streams,
        deduplicator=dedup,
    )

    assert [wid for oid, wid in dispatched if oid == "order-a"] == list(dup_case.wake_ids())
    assert [wid for oid, wid in dispatched if oid == "order-b"] == []
    assert res_b.provenance is not None and res_b.provenance.observation_kind == "reused"
    assert res_b.metrics.cost_time.total_dollars == pytest.approx(1.2)
    assert res_b.metrics.cost_time.incremental_dollars == 0.0
    assert res_b.metrics.cost_time.total_wall_seconds == 40.0
    assert res_b.metrics.cost_time.incremental_wall_seconds == 0.0
    assert res_b.metrics.cost_time.input_tokens == 40_000
    assert res_b.metrics.cost_time.incremental_input_tokens == 0

    # Verified identical judge inputs allow build_blind_bundle to share verdicts cleanly
    bundle = build_blind_bundle({dup_case.id: dup_case}, [res_a.trace, res_b.trace], seed="dup-verified-judge")
    assert len(bundle.packets_by_judge["judge-a"]) == 1
    assert len(bundle.blind_key.reused_entries) == 1
    assert bundle.blind_key.reused_entries[0].judge_input_digest == bundle.blind_key.entries[0].judge_input_digest

    report = summarize_order_execution([res_a.trace, res_b.trace], cases=[dup_case.id], configs=[cfg.name])
    assert len(report["single_order_cases"]) == 1
    assert report["single_order_cases"][0]["scope"] == "all_configs"


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_dedup_all_four_gold_cases_reverse_order_and_multi_wake_prefix_divergence(tmp_path: Path) -> None:
    cfg = _resolved_cfg("astra-medium")
    cases = load_drive_cases()
    dedup = WakeDeduplicator()
    traces: list[DriveTrace] = []

    for case in cases:
        dispatched: list[tuple[str, str]] = []
        coord = _make_counting_coordinator(make_scripted_gold_coordinator(), dispatched)
        streams = _make_streams(case, dollars=0.25)

        res_a = run_scripted_drive_offline(
            case,
            "order-a",
            cfg,
            repeat=1,
            coordinator=coord,
            store_path=tmp_path / f"{case.id}-a.db",
            wave_mode="order_policy",
            wake_streams=streams,
            deduplicator=dedup,
        )
        res_b = run_scripted_drive_offline(
            case,
            "order-b",
            cfg,
            repeat=1,
            coordinator=coord,
            store_path=tmp_path / f"{case.id}-b.db",
            wave_mode="order_policy",
            wake_streams=streams,
            deduplicator=dedup,
        )
        traces.extend((res_a.trace, res_b.trace))

        assert [wid for oid, wid in dispatched if oid == "order-a"] == list(case.wake_ids())
        assert [wid for oid, wid in dispatched if oid == "order-b"] == list(case.wake_ids()[1:])
        assert res_a.order_matched is True and res_b.order_matched is True
        assert res_a.metrics.judgment.readiness.ready_on_time_count == len(case.graph.decisions)
        assert res_b.metrics.judgment.readiness.ready_on_time_count == len(case.graph.decisions)
        assert res_b.metrics.cost_time.total_dollars == pytest.approx(1.0)
        assert res_b.metrics.cost_time.incremental_dollars == pytest.approx(0.75)
        assert res_b.metrics.cost_time.total_wall_seconds == 40.0
        assert res_b.metrics.cost_time.incremental_wall_seconds == 30.0

    report = summarize_order_execution(traces, cases=[c.id for c in cases], configs=[cfg.name])
    assert report["single_order_cases"] == []
    assert report["independent_runs"] == 4
    assert report["partial_prefix_reuse_runs"] == 4
    assert report["reused_wakes"] == 4
    assert report["independent_wakes"] == 28

    # Reverse order: run order-b (repeat=1) FIRST, then order-a (repeat=1) SECOND
    tq = load_drive_cases(["twelve-questions"])[0]
    rev_dedup = WakeDeduplicator()
    rev_dispatched: list[tuple[str, str]] = []
    rev_coord = _make_counting_coordinator(make_scripted_gold_coordinator(), rev_dispatched)
    rev_streams = _make_streams(tq, dollars=1.0)
    rev_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=1,
        coordinator=rev_coord,
        store_path=tmp_path / "rev-b.db",
        wave_mode="order_policy",
        wake_streams=rev_streams,
        deduplicator=rev_dedup,
    )
    rev_a = run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        coordinator=rev_coord,
        store_path=tmp_path / "rev-a.db",
        wave_mode="order_policy",
        wake_streams=rev_streams,
        deduplicator=rev_dedup,
    )
    assert [wid for oid, wid in rev_dispatched if oid == "order-b"] == list(tq.wake_ids())
    assert [wid for oid, wid in rev_dispatched if oid == "order-a"] == list(tq.wake_ids()[1:])
    assert rev_a.provenance is not None and rev_a.provenance.reused_from_order_id == "order-b"
    assert rev_a.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert rev_a.metrics.cost_time.incremental_dollars == pytest.approx(3.0)
    validate_traces_provenance([rev_b.trace, rev_a.trace])

    # Multi-wake shared prefix (w1, w2) then divergence at w3 -> w4 MUST also dispatch because history diverged!
    prefix_b = CompletionOrder(
        id="order-b",
        description="Matches order-a through w2, diverges in w3, identical wave in w4.",
        selection_mode="rank_running",
        waves={
            "w2-wave-one": tq.orders["order-a"].waves["w2-wave-one"],
            "w3-wave-two": tuple(reversed(tq.orders["order-a"].waves["w3-wave-two"])),
            "w4-wave-three": tq.orders["order-a"].waves["w4-wave-three"],
        },
    )
    pref_case = replace(tq, orders={**tq.orders, "order-b": prefix_b})
    pref_dedup = WakeDeduplicator()
    pref_disp: list[tuple[str, str]] = []
    pref_coord = _make_counting_coordinator(make_scripted_gold_coordinator(), pref_disp)
    run_scripted_drive_offline(
        pref_case,
        "order-a",
        cfg,
        repeat=1,
        coordinator=pref_coord,
        store_path=tmp_path / "p-a.db",
        deduplicator=pref_dedup,
    )
    res_pb = run_scripted_drive_offline(
        pref_case,
        "order-b",
        cfg,
        repeat=1,
        coordinator=pref_coord,
        store_path=tmp_path / "p-b.db",
        deduplicator=pref_dedup,
    )
    assert [wid for oid, wid in pref_disp if oid == "order-b"] == ["w3-wave-two", "w4-wave-three"]
    assert res_pb.provenance is not None and res_pb.provenance.first_divergent_wake == "w3-wave-two"


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_isolation_coordinator_prompt_runtime_genuine_repeat_smoke_and_concurrent_offline(
    tmp_path: Path,
) -> None:
    sr = load_drive_cases(["shared-ruling"])[0]
    tq = load_drive_cases(["twelve-questions"])[0]
    astra_med = _resolved_cfg("astra-medium")
    fable_high = _resolved_cfg("fable-high")

    dedup = WakeDeduplicator()
    # Smoke (repeat=0) never populates cache
    run_scripted_drive_offline(sr, "order-a", astra_med, repeat=0, store_path=tmp_path / "smoke.db", deduplicator=dedup)
    assert len(dedup) == 0

    # Populate scored repeat=1
    run_scripted_drive_offline(sr, "order-a", astra_med, repeat=1, store_path=tmp_path / "a1.db", deduplicator=dedup)

    # Isolated repeats (order-a@2, order-b@3), different config, coordinator, prompt, and runtime revision must all miss
    for label, kwargs in (
        ("isolated-repeat-a", {"order_id": "order-a", "config": astra_med, "repeat": 2}),
        ("isolated-repeat-b", {"order_id": "order-b", "config": astra_med, "repeat": 3}),
        ("diff-config", {"order_id": "order-b", "config": fable_high, "repeat": 1}),
        (
            "diff-coordinator",
            {
                "order_id": "order-b",
                "config": astra_med,
                "repeat": 1,
                "coordinator": make_scripted_gold_coordinator(include_forbidden_option=True),
            },
        ),
        ("diff-prompt", {"order_id": "order-b", "config": astra_med, "repeat": 1, "system_prompt": "custom"}),
        ("diff-runtime", {"order_id": "order-b", "config": astra_med, "repeat": 1, "runtime_rev": "rt:other"}),
    ):
        res = run_scripted_drive_offline(sr, store_path=tmp_path / f"iso-{label}.db", deduplicator=dedup, **kwargs)
        assert res.provenance is not None and res.provenance.reused_wakes == 0, f"{label} leaked cache hit"

    # Pairing order-b@2 with already-recorded order-a@2 reuses ONLY from repeat 2 (never repeat 1!)
    rep2_b = run_scripted_drive_offline(
        sr, "order-b", astra_med, repeat=2, store_path=tmp_path / "iso-rep2-b.db", deduplicator=dedup
    )
    assert rep2_b.provenance is not None
    assert rep2_b.provenance.reused_wakes == 1
    assert rep2_b.provenance.reused_from_repeat == 2
    assert rep2_b.provenance.reused_from_order_id == "order-a"

    # Concurrent offline runs of (order-a@1, order-b@1) sharing one WakeDeduplicator CANNOT dispatch w1 twice!
    conc_dedup = WakeDeduplicator()
    conc_dispatched: list[tuple[str, str]] = []
    conc_lock = threading.Lock()
    w1_entered = threading.Event()
    w1_release = threading.Event()

    def _on_call(_oid: str, wid: str) -> None:
        if wid == tq.wakes[0].id:
            w1_entered.set()
            assert w1_release.wait(timeout=5.0)

    conc_coord = _make_counting_coordinator(
        make_scripted_gold_coordinator(), conc_dispatched, lock=conc_lock, on_call=_on_call
    )
    streams = _make_streams(tq, dollars=1.0)
    with ThreadPoolExecutor(max_workers=2) as pool:
        fa = pool.submit(
            run_scripted_drive_offline,
            tq,
            "order-a",
            astra_med,
            repeat=1,
            coordinator=conc_coord,
            store_path=tmp_path / "conc-a.db",
            wake_streams=streams,
            deduplicator=conc_dedup,
        )
        assert w1_entered.wait(timeout=5.0)
        fb = pool.submit(
            run_scripted_drive_offline,
            tq,
            "order-b",
            astra_med,
            repeat=1,
            coordinator=conc_coord,
            store_path=tmp_path / "conc-b.db",
            wake_streams=streams,
            deduplicator=conc_dedup,
        )
        threading.Event().wait(0.05)
        w1_release.set()
        ra = fa.result(timeout=15.0)
        rb = fb.result(timeout=15.0)

    w1_calls = [x for x in conc_dispatched if x[1] == tq.wakes[0].id]
    assert len(w1_calls) == 1
    assert ra.replay_state_matches is True and rb.replay_state_matches is True
    assert ra.order_matched is True and rb.order_matched is True
    assert ra.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert rb.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert (ra.metrics.cost_time.incremental_dollars or 0.0) + (
        rb.metrics.cost_time.incremental_dollars or 0.0
    ) == pytest.approx(7.0)
    validate_traces_provenance([ra.trace, rb.trace])


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_cli_drives_check_gold_order_both_reports_dedup_and_single_order_cases() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [sys.executable, str(repo_root / "evals" / "run.py"), "drives", "check-gold", "--order", "both"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    payload = json.loads(proc.stdout)
    assert payload["ok"] is True
    assert payload["order"] == "both"
    assert payload["wave_mode"] == "order_policy"
    assert payload["live_execution_authorized"] is False
    assert len(payload["runs"]) == 8

    order_report = payload["order_report"]
    assert order_report["live_execution_authorized"] is False
    assert order_report["planned_orders"] == ["order-a", "order-b"]
    assert order_report["single_order_cases"] == []
    assert order_report["independent_runs"] == 4
    assert order_report["partial_prefix_reuse_runs"] == 4
    assert order_report["fully_reused_runs"] == 0
    assert order_report["reused_wakes"] == 4
    assert order_report["independent_wakes"] == 28


def _grade_from_metrics(case: DriveCase, trace: DriveTrace, metrics: Any) -> int:
    j = metrics.judgment
    r = j.readiness
    ev = j.evidence
    # Items with unchanged kind that completed ok by revised_at_wake cannot be reprioritized once closed
    completed_by_wake: dict[str, int] = {}
    wake_idx = {w.id: w.index for w in case.wakes}
    for event in trace.events:
        if event.actor == "worker" and event.kind == "item.completed" and event.data.get("status", "ok") == "ok":
            completed_by_wake.setdefault(event.subject, wake_idx.get(event.wake_id, 0))
    open_prio_expected = sum(
        1
        for item in case.graph.items.values()
        if item.revised_priority is not None
        and not (
            item.revised_kind is None
            and item.revised_at_wake is not None
            and completed_by_wake.get(item.id, 999) <= wake_idx[item.revised_at_wake]
        )
    )
    score = 10
    score -= 2 * len(r.premature_decisions)
    score -= 2 * len(r.missing_decisions)
    score -= max(0, r.ready_decisions - r.ready_on_time_count)
    score -= 2 * len(ev.forbidden_option_violations)
    score -= 2 * len(ev.failed_check_violations)
    score -= 2 * len(ev.scoped_hold_violations)
    score -= 2 * len(ev.widened_hold_violations)
    score -= 2 * max(0, ev.kind_revisions_expected - ev.kind_revisions_applied)
    score -= max(0, open_prio_expected - ev.reprioritizations_applied)
    score -= 2 * max(0, ev.superseded_stops_expected - ev.superseded_stops_applied)
    score -= min(2, j.coordinator_idle_item_wakes)
    if ev.evidence_coverage < 1.0:
        score -= 2
    if ev.ruling_compliance < 1.0:
        score -= 2
    return max(0, min(10, score))


def _make_shared_w1_planted_coordinator() -> Any:
    gold = make_scripted_gold_coordinator()
    sr_fault = make_scripted_gold_coordinator(
        premature_decision_id="dec-download-zip",
        include_forbidden_option=True,
    )
    fcsh_fault = make_scripted_gold_coordinator(
        mark_failed_check_ready=True,
        widen_hold_item_id="item-ios-retry-fix",
    )

    def coordinator(wake: WakeStep, wake_input: dict[str, Any], view: OfflineSessionView) -> list[Any]:
        if wake.index == 1:
            return list(gold(wake, wake_input, view))
        if view.case.id == "shared-ruling":
            acts = list(sr_fault(wake, wake_input, view))
            # Model-visible wake-2 state differs across orders after shared w1, causing genuine post-opening variation
            if wake.index == 2 and "item-cdn-cost-probe" not in view.completed_ok_items:
                acts.append(
                    (
                        "decide",
                        view.ask_id,
                        {
                            "doc": {
                                "title": view.case.graph.decisions["dec-revocation"].title,
                                "blocks": [
                                    {"kind": "text", "text": "Premature revocation decision before ruling."},
                                    {
                                        "kind": "options",
                                        "options": [
                                            {"label": "Adopt recommended", "cost": "low"},
                                            {"label": "Keep fallback", "cost": "medium"},
                                        ],
                                        "recommended": "Adopt recommended",
                                        "reason": "Early premature card.",
                                    },
                                ],
                            }
                        },
                    )
                )
            return acts
        if view.case.id == "failed-check-scoped-hold":
            return list(fcsh_fault(wake, wake_input, view))
        if view.case.id == "twelve-questions":
            acts = list(gold(wake, wake_input, view))
            if wake.index == 2:
                decides = [a for a in acts if a[0] == "decide"]
                non_decides = [a for a in acts if a[0] != "decide"]
                return non_decides + decides[2:]
            return acts
        if view.case.id == "mid-drive-correction":
            if wake.index == 2:
                return []
            return list(gold(wake, wake_input, view))
        return list(gold(wake, wake_input, view))

    coordinator.__eval_coordinator_id__ = "planted-shared-w1-fault:v1"  # type: ignore[attr-defined]
    return coordinator


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_missing_wall_stop_and_unsafe_callable_defaults_and_bound_instances_decline_reuse(
    tmp_path: Path,
) -> None:
    cfg = _resolved_cfg("astra-medium")
    tq = load_drive_cases(["twelve-questions"])[0]
    streams = _make_streams(tq, dollars=1.0)

    # 1. Missing wake wall time stops before wake 2 (prevents false safe-to-continue) and keeps incremental unknown
    miss_dedup = WakeDeduplicator()
    miss_a = run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        store_path=tmp_path / "miss-a.db",
        wake_streams=streams,
        wake_wall_seconds={tq.wakes[0].id: None},
        deduplicator=miss_dedup,
    )
    assert miss_a.metrics.cost_time.wake_count == 1
    assert miss_a.metrics.cost_time.total_wall_seconds is None
    assert miss_a.metrics.cost_time.incremental_wall_seconds is None
    assert miss_a.stop_check is not None and miss_a.stop_check.should_stop is True
    assert miss_a.stop_check.wall_seconds is None
    assert miss_a.stop_check.reasons == ("unknown_wall_seconds",)

    # Paired order-b reuses w1 whose source wall_seconds=None -> ALSO stops with unknown_wall_seconds,
    # while preserving true zero extra charges for reuse!
    miss_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=1,
        store_path=tmp_path / "miss-b.db",
        wake_streams=streams,
        deduplicator=miss_dedup,
    )
    assert miss_b.metrics.cost_time.wake_count == 1
    assert miss_b.metrics.cost_time.reused_wake_count == 1
    assert miss_b.metrics.cost_time.total_wall_seconds is None
    assert miss_b.metrics.cost_time.incremental_wall_seconds == 0.0
    assert miss_b.metrics.cost_time.incremental_input_tokens == 0
    assert miss_b.metrics.cost_time.incremental_dollars == 0.0
    assert miss_b.stop_check is not None and miss_b.stop_check.should_stop is True
    assert miss_b.stop_check.reasons == ("unknown_wall_seconds",)

    # 2. Different callable defaults MUST decline reuse and NEVER replay noop into gold (or gold into noop)
    gold_fn = make_scripted_gold_coordinator()

    def _make_default_coord(is_gold: bool) -> Any:
        def _coord(wake: WakeStep, wi: dict[str, Any], view: OfflineSessionView, *, _gold: bool = is_gold) -> list[Any]:
            return list(gold_fn(wake, wi, view)) if _gold else []

        return _coord

    default_dedup = WakeDeduplicator()
    res_noop_a = run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        coordinator=_make_default_coord(False),
        store_path=tmp_path / "def-noop-a.db",
        deduplicator=default_dedup,
    )
    res_gold_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=1,
        coordinator=_make_default_coord(True),
        store_path=tmp_path / "def-gold-b.db",
        deduplicator=default_dedup,
    )
    assert len(default_dedup) == 0
    assert res_noop_a.metrics.judgment.readiness.presented_decisions == 0
    assert res_gold_b.metrics.judgment.readiness.ready_on_time_count == len(tq.graph.decisions)
    assert res_gold_b.provenance is not None and res_gold_b.provenance.reused_wakes == 0
    assert any("reuse declined" in n for n in res_gold_b.notes)

    # 3. Bound coordinator instances MUST decline reuse unless explicit scoped coordinator_id is passed
    class _BoundWrapper:
        def __init__(self, is_gold: bool) -> None:
            self.is_gold = is_gold

        def handle(self, wake: WakeStep, wi: dict[str, Any], view: OfflineSessionView) -> list[Any]:
            return list(gold_fn(wake, wi, view)) if self.is_gold else []

    bound_dedup = WakeDeduplicator()
    run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        coordinator=_BoundWrapper(False).handle,
        store_path=tmp_path / "bound-noop-a.db",
        deduplicator=bound_dedup,
    )
    bound_gold_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=1,
        coordinator=_BoundWrapper(True).handle,
        store_path=tmp_path / "bound-gold-b.db",
        deduplicator=bound_dedup,
    )
    assert len(bound_dedup) == 0
    assert bound_gold_b.metrics.judgment.readiness.ready_on_time_count == len(tq.graph.decisions)
    assert bound_gold_b.provenance is not None and bound_gold_b.provenance.reused_wakes == 0

    # With explicit scoped coordinator_id, paired exact inputs reuse once cleanly while keeping arms isolated
    scoped_dedup = WakeDeduplicator()
    run_scripted_drive_offline(
        tq,
        "order-a",
        cfg,
        repeat=1,
        coordinator=_BoundWrapper(True).handle,
        coordinator_id="bound-gold:v1",
        store_path=tmp_path / "scoped-gold-a.db",
        wake_streams=streams,
        deduplicator=scoped_dedup,
    )
    scoped_gold_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=1,
        coordinator=_BoundWrapper(True).handle,
        coordinator_id="bound-gold:v1",
        store_path=tmp_path / "scoped-gold-b.db",
        wake_streams=streams,
        deduplicator=scoped_dedup,
    )
    scoped_noop_b = run_scripted_drive_offline(
        tq,
        "order-b",
        cfg,
        repeat=1,
        coordinator=_BoundWrapper(False).handle,
        coordinator_id="bound-noop:v1",
        store_path=tmp_path / "scoped-noop-b.db",
        wake_streams=streams,
        deduplicator=scoped_dedup,
    )
    assert scoped_gold_b.provenance is not None and scoped_gold_b.provenance.reused_wakes == 1
    assert scoped_gold_b.metrics.cost_time.total_dollars == pytest.approx(4.0)
    assert scoped_gold_b.metrics.cost_time.incremental_dollars == pytest.approx(3.0)
    assert scoped_noop_b.provenance is not None and scoped_noop_b.provenance.reused_wakes == 0
    assert scoped_noop_b.metrics.judgment.readiness.presented_decisions == 0


@pytest.mark.skipif(not HAS_CANDIDATE_RUNTIME, reason="requires candidate structured-drive runtime (fafb3f69)")
def test_combined_full_path_all_four_cases_gold_planted_winner_identical_arms_and_negative_controls(
    tmp_path: Path,
) -> None:
    cases = load_drive_cases()
    cases_by_id = {c.id: c for c in cases}
    arm_a_cfg = _resolved_cfg("astra-medium")
    arm_b_cfg = _resolved_cfg("fable-high")
    arm_order = (arm_a_cfg.name, arm_b_cfg.name)

    def _run_arm(
        cfg: eval_run.ModelConfig,
        coord: Any,
        repeats: tuple[int, ...],
        tag: str,
        dedup: WakeDeduplicator,
    ) -> tuple[list[DriveTrace], dict[str, Any]]:
        traces: list[DriveTrace] = []
        metrics_map: dict[str, Any] = {}
        for rep in repeats:
            for case in cases:
                streams = _make_streams(case, dollars=1.0)
                for oid in ("order-a", "order-b"):
                    res = run_scripted_drive_offline(
                        case,
                        oid,
                        cfg,
                        repeat=rep,
                        coordinator=coord,
                        store_path=tmp_path / f"{tag}-{cfg.name}-{case.id}-{oid}-r{rep}.db",
                        wave_mode="order_policy",
                        wake_streams=streams,
                        default_wake_wall_seconds=10.0,
                        deduplicator=dedup,
                    )
                    assert res.replay_state_matches is True
                    traces.append(res.trace)
                    metrics_map[res.trace.trace_id] = res.metrics
        return traces, metrics_map

    def _score_bundle(traces: list[DriveTrace], metrics_map: dict[str, Any], seed: str) -> dict[str, Any]:
        trace_by_id = {t.trace_id: t for t in traces}
        bundle = build_blind_bundle(cases_by_id, traces, metrics_by_trace=metrics_map, seed=seed)
        forbidden = build_forbidden_regexes([t.trace_id for t in traces])
        for slot in ("judge-a", "judge-b"):
            for pkt in bundle.packets_by_judge[slot]:
                assert find_identity_leaks(pkt.prompt, forbidden) == []
        verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
        for entry in bundle.blind_key.entries:
            case = cases_by_id[entry.case_id]
            s = _grade_from_metrics(case, trace_by_id[entry.trace_id], metrics_map[entry.trace_id])
            verdicts[entry.judge_slot][entry.blind_id] = _make_verdict(case, s)
        return unseal_and_compare(bundle.blind_key, verdicts, cases_by_id, arm_order)

    # 1. Gold full marks across all 4 cases x both orders x 2 isolated repeats (w1 reused once per repeat)
    dedup_planted = WakeDeduplicator()
    gold_a_traces, gold_a_metrics = _run_arm(
        arm_a_cfg, make_scripted_gold_coordinator(), (1, 2), "gold-a", dedup_planted
    )
    for tr in gold_a_traces:
        m = gold_a_metrics[tr.trace_id]
        case = cases_by_id[tr.case_id]
        assert _grade_from_metrics(case, tr, m) == 10
        assert m.judgment.readiness.ready_on_time_count == len(case.graph.decisions)
        assert m.cost_time.total_wall_seconds == 40.0
        assert m.cost_time.total_dollars == pytest.approx(4.0)
        if tr.order_id == "order-b":
            assert m.cost_time.reused_wake_count == 1
            assert m.cost_time.incremental_wall_seconds == 30.0
            assert m.cost_time.incremental_dollars == pytest.approx(3.0)
        else:
            assert m.cost_time.reused_wake_count == 0
            assert m.cost_time.incremental_wall_seconds == 40.0
            assert m.cost_time.incremental_dollars == pytest.approx(4.0)

    # 2. Planted clear gap names intended winner DESPITE shared first turn (order-b reuses w1 in every repeat!)
    planted_b_traces, planted_b_metrics = _run_arm(
        arm_b_cfg, _make_shared_w1_planted_coordinator(), (1, 2), "planted-b", dedup_planted
    )
    for tr in planted_b_traces:
        m = planted_b_metrics[tr.trace_id]
        if tr.order_id == "order-b":
            assert m.cost_time.reused_wake_count == 1
        assert _grade_from_metrics(cases_by_id[tr.case_id], tr, m) < 10

    all_planted = [*gold_a_traces, *planted_b_traces]
    all_planted_metrics = {**gold_a_metrics, **planted_b_metrics}
    cmp_planted = _score_bundle(all_planted, all_planted_metrics, "full-planted-gap")
    assert cmp_planted["independent_repeats"] == 2
    assert cmp_planted["paired_observations"] == 16
    assert cmp_planted["conditional_shared_prefix_pairs"] == 16
    assert cmp_planted["both_repeats_complete"] is True
    assert cmp_planted["full_pilot_complete"] is True
    assert cmp_planted["status"] == "decided"
    assert cmp_planted["winner"] == arm_a_cfg.name
    pair_p = cmp_planted["pairwise"][0]
    assert pair_p["mean_score_a"] == 10.0
    assert pair_p["mean_score_b"] < 7.0
    assert pair_p["mean_gap"] > pair_p["noise_threshold"]
    assert pair_p["run_spread"] == 0.0
    assert pair_p["conditional_shared_prefix_spread"] is not None
    assert pair_p["conditional_shared_prefix_spread"] > 0.0
    assert pair_p["winner"] == arm_a_cfg.name

    # 3. Identical arms (both gold) across all 4 cases x both orders x 2 repeats -> NO WINNER
    dedup_tie = WakeDeduplicator()
    tie_a_traces, tie_a_metrics = _run_arm(arm_a_cfg, make_scripted_gold_coordinator(), (1, 2), "tie-a", dedup_tie)
    tie_b_traces, tie_b_metrics = _run_arm(arm_b_cfg, make_scripted_gold_coordinator(), (1, 2), "tie-b", dedup_tie)
    cmp_tie = _score_bundle([*tie_a_traces, *tie_b_traces], {**tie_a_metrics, **tie_b_metrics}, "full-identical-arms")
    assert cmp_tie["independent_repeats"] == 2
    assert cmp_tie["paired_observations"] == 16
    assert cmp_tie["status"] == "undecided"
    assert cmp_tie["winner"] is None
    assert cmp_tie["pairwise"][0]["mean_score_a"] == 10.0
    assert cmp_tie["pairwise"][0]["mean_score_b"] == 10.0
    assert cmp_tie["pairwise"][0]["mean_gap"] == 0.0
    assert cmp_tie["pairwise"][0]["winner"] is None

    # 4. Negative control: shared variation alone (Repeat 1 ONLY, both orders with shared w1 and large planted gap)
    rep1_only = [t for t in all_planted if t.repeat == 1]
    cmp_shared_only = _score_bundle(rep1_only, all_planted_metrics, "neg-shared-variation-only")
    assert cmp_shared_only["independent_repeats"] == 1
    assert cmp_shared_only["paired_observations"] == 8
    assert cmp_shared_only["conditional_shared_prefix_pairs"] == 8
    assert cmp_shared_only["both_repeats_complete"] is False
    assert cmp_shared_only["premature_stop_blocked"] is True
    assert cmp_shared_only["status"] == "undecided"
    assert cmp_shared_only["winner"] is None
    assert cmp_shared_only["pairwise"][0]["run_spread"] is None
    assert cmp_shared_only["pairwise"][0]["noise_threshold"] is None
    assert cmp_shared_only["pairwise"][0]["conditional_shared_prefix_spread"] is not None
    assert cmp_shared_only["pairwise"][0]["conditional_shared_prefix_spread"] > 0.0
    assert cmp_shared_only["pairwise"][0]["supported_by_independent_evidence"] is False

    # 5. Negative control: insufficient independent evidence (Repeat 1 complete, Repeat 2 missing one order)
    insuff_traces = [
        t for t in all_planted if not (t.repeat == 2 and t.order_id == "order-b" and t.case_id == "shared-ruling")
    ]
    cmp_insuff = _score_bundle(insuff_traces, all_planted_metrics, "neg-insufficient-evidence")
    assert cmp_insuff["complete_repeats"] == [1]
    assert cmp_insuff["incomplete_repeats"] == [2]
    assert cmp_insuff["both_repeats_complete"] is False
    assert cmp_insuff["status"] == "incomplete"
    assert cmp_insuff["winner"] is None
    assert cmp_insuff["pairwise"][0]["supported_by_independent_evidence"] is False
