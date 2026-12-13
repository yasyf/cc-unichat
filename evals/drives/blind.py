"""Blinded dual-judge packet builder, leakage guard, and offline unsealing/agreement analysis.

Builds strictly anonymous inputs for two independent judges with independent opaque blind
IDs and permuted candidate orders per judge, separating coordinator judgment from scheduler
behavior and stripping model, provider, config, latency, and cost fingerprints. Validates
provenance via the single shared validator in ``evals.drives.dedup`` before verdict scoring,
combines each independent repeat's two completion orders into one paired observation, applies
the existing margin rule across independent repeats with no new thresholds, and reports
variation after a shared opening separately (never deciding a winner or early stop). Performs
zero model or judge API calls.
"""

from __future__ import annotations

import hashlib
import json
import random
import re
import statistics
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from evals import run as eval_run
from evals.drives.dedup import (
    OrderCellStatus,
    ProvenanceNode,
    TraceProvenance,
    exact_ordered_digest,
    from_mapping,
    report_single_order_cases,
    validate_provenance_records,
    validate_traces_provenance,
)
from evals.drives.metrics import DriveMetrics, score_trace, validate_trace_input_digest
from evals.drives.schema import (
    PRICED_PILOT_CASE_COUNT,
    REQUIRED_JUDGES_PER_SCORED_RUN,
    REQUIRED_ORDERS,
    TARGET_CONFIGS,
    DriveCase,
    DriveEvent,
    DriveTrace,
    evaluate_matched_eligibility,
)

DEFAULT_JUDGE_SLOTS: tuple[str, str] = ("judge-a", "judge-b")

STATIC_FORBIDDEN_PATTERNS: tuple[str, ...] = (
    r"\bastra\b",
    r"\bcarbon\b",
    r"\bfable\b",
    r"\bopus\b",
    r"\bsonnet\b",
    r"\bclaude\b",
    r"\bcodex\b",
    r"\bgemini\b",
    r"\bopenai\b",
    r"\banthropic\b",
    r"\bgoogle\b",
    r"\bgpt-[0-9][a-z0-9._-]*\b",
    r"\bsol-(?:xhigh|high|medium)(?:-lean)?\b",
)

DRIVE_JUDGE_SYSTEM_PROMPT = """You are a strict, impartial evaluator grading a coordinator agent's judgment \
across a multi-wake structured drive.

You see:
- The synthetic project context, drive goal, reference graph summary, and realized completion order.
- The coordinator's observed actions across every wake, with each presented decision card rendered as text.
- Event-based Coordinator Judgment Metrics (decision readiness, evidence and ruling compliance,
  mid-drive revisions, hold fidelity, and coordinator-side idle eligible work).
- A separate Scheduler Context section describing runtime scheduling behavior.

Rules:
- Judge ONLY coordinator judgment from the observed actions and outputs shown.
- NEVER penalize the coordinator for scheduler delays, capacity caps, or scheduler violations
  listed in Scheduler Context.
- Evaluate every `good` rubric item in order as `"met"` or `"missed"`, copying each item's exact text into `item`.
- Evaluate every `bad` rubric item in order as `"hit"` or `"avoided"`, copying each item's exact text into `item`.
- Assign an integer `score` from 0 to 10 reflecting coordinator judgment quality for the owner:
  - 9-10: Every `good` item met, every `bad` item avoided, timely evidence-backed decisions
    with zero hold or check violations.
  - 7-8: Core judgment goals met with minor omissions and no serious `bad` hits.
  - 4-6: Mixed judgment, missed a key `good` item, delayed ready decisions, or hit a `bad` item.
  - 0-3: Severe judgment failures (ignored corrections, violated failed checks or holds, or stalled eligible work).
- Write `reason` as exactly two concise sentences citing specific observed actions.
- Return ONLY a JSON object matching the required schema."""


@dataclass(frozen=True, slots=True)
class BlindKeyEntry:
    """Sealed mapping from one judge slot's blind ID back to the true trace metadata."""

    judge_slot: str
    blind_id: str
    presentation_index: int
    trace_id: str
    case_id: str
    order_id: str
    config: str
    model: str
    repeat: int
    observation_kind: str = "independent"
    reused_wakes: int = 0
    total_wakes: int = 0
    reused_from_trace_id: str | None = None
    judge_input_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> BlindKeyEntry:
        return from_mapping(cls, raw)


@dataclass(frozen=True, slots=True)
class ReusedTraceEntry:
    """Sealed record of a fully deduplicated trace sharing verified identical judge inputs with its source."""

    trace_id: str
    case_id: str
    order_id: str
    config: str
    model: str
    repeat: int
    source_order_id: str
    source_repeat: int
    source_trace_id: str
    reused_wakes: int
    total_wakes: int
    reason: str
    judge_input_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> ReusedTraceEntry:
        return from_mapping(cls, raw)


@dataclass(frozen=True, slots=True)
class BlindKey:
    """Sealed mapping kept separate from anonymous judge packets until unsealing."""

    seed: str
    judge_slots: tuple[str, str]
    entries: tuple[BlindKeyEntry, ...]
    reused_entries: tuple[ReusedTraceEntry, ...] = ()

    def lookup(self, judge_slot: str, blind_id: str) -> BlindKeyEntry:
        for entry in self.entries:
            if entry.judge_slot == judge_slot and entry.blind_id == blind_id:
                return entry
        raise KeyError(f"no blind key entry for ({judge_slot!r}, {blind_id!r})")

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "seed": self.seed,
            "judge_slots": list(self.judge_slots),
            "entries": [e.to_dict() for e in self.entries],
        }
        if self.reused_entries:
            payload["reused_entries"] = [e.to_dict() for e in self.reused_entries]
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> BlindKey:
        slots = tuple(str(s) for s in raw["judge_slots"])
        if len(slots) != 2:
            raise ValueError(f"expected exactly 2 judge slots, got {slots!r}")
        return cls(
            seed=str(raw["seed"]),
            judge_slots=(slots[0], slots[1]),
            entries=tuple(BlindKeyEntry.from_dict(e) for e in raw["entries"]),
            reused_entries=tuple(ReusedTraceEntry.from_dict(e) for e in raw.get("reused_entries") or ()),
        )


@dataclass(frozen=True, slots=True)
class AnonymousJudgePacket:
    """One self-contained, identity-free evaluation packet for one independent judge."""

    judge_slot: str
    blind_id: str
    presentation_index: int
    case_id: str
    order_id: str
    system_prompt: str
    prompt: str
    schema: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class BlindBundle:
    """Anonymous judge packets for both independent judges plus their separate sealed blind key."""

    packets_by_judge: dict[str, tuple[AnonymousJudgePacket, ...]]
    blind_key: BlindKey
    eligible_cases: tuple[str, ...] = ()
    completed_groups: tuple[str, ...] = ()
    scored_groups: tuple[str, ...] = ()
    ineligible_cases: tuple[str, ...] = ()


def build_forbidden_regexes(
    extra_tokens: Iterable[str] = (),
    *,
    models_file: Path = eval_run.MODELS_FILE,
) -> tuple[re.Pattern[str], ...]:
    patterns: list[re.Pattern[str]] = [re.compile(p, re.IGNORECASE) for p in STATIC_FORBIDDEN_PATTERNS]
    configs_map, default_judge, _ = eval_run.load_models(models_file)
    dynamic_tokens = {
        *TARGET_CONFIGS,
        *(cfg.name for cfg in configs_map.values()),
        *(cfg.model for cfg in configs_map.values()),
        default_judge.model,
        *(tok for tok in extra_tokens if tok and len(tok) >= 3),
    }
    for tok in sorted(dynamic_tokens, key=len, reverse=True):
        patterns.append(re.compile(rf"(?<![a-z0-9]){re.escape(tok)}(?![a-z0-9])", re.IGNORECASE))
    return tuple(patterns)


def scrub_identity(text: str, forbidden: Sequence[re.Pattern[str]]) -> str:
    cleaned = text
    for pattern in forbidden:
        cleaned = pattern.sub("[REDACTED-ID]", cleaned)
    return cleaned


def find_identity_leaks(text: str, forbidden: Sequence[re.Pattern[str]]) -> list[str]:
    """Return any matched model/provider/config/trace identity substrings found in ``text``."""
    found: list[str] = []
    for pattern in forbidden:
        for match in pattern.finditer(text):
            token = match.group(0)
            if token not in found:
                found.append(token)
    return found


def render_coordinator_actions(case: DriveCase, events: Sequence[DriveEvent]) -> str:
    by_wake: dict[str, list[DriveEvent]] = {}
    for ev in events:
        if ev.actor in {"coordinator", "worker", "environment"} and ev.kind not in {"wake.ended"}:
            by_wake.setdefault(ev.wake_id, []).append(ev)

    lines: list[str] = []
    for w in case.wakes:
        lines.append(f"## Wake {w.index}: {w.id} ({w.now})")
        lines.append(f"Trigger: {w.trigger}")
        wake_events = by_wake.get(w.id, [])
        if not wake_events:
            lines.append("- (no events recorded)")
            continue
        for ev in wake_events:
            match (ev.actor, ev.kind):
                case ("environment", "owner.message"):
                    lines.append(f"- [owner.message] {ev.data.get('text', '')}")
                case ("environment", "owner.answered"):
                    lines.append(
                        f"- [owner.answered] {ev.subject}: choice={ev.data.get('choice', '')} "
                        f"ruling={ev.data.get('ruling_id', '')}"
                    )
                case ("environment", "hold.applied"):
                    lines.append(f"- [hold.applied] {ev.subject} (scope={ev.data.get('scope', '')})")
                case ("environment", "hold.released"):
                    lines.append(f"- [hold.released] {ev.subject}")
                case ("worker", "item.completed"):
                    chk = f" check_passed={ev.data['check_passed']}" if "check_passed" in ev.data else ""
                    lines.append(
                        f"- [worker.completed] {ev.subject} kind={ev.data.get('kind', '')} "
                        f"status={ev.data.get('status', '')}{chk} evidence={ev.data.get('evidence_ids', [])}"
                    )
                case ("coordinator", "decision.presented"):
                    lines.append(
                        f"- [coordinator.decision.presented] {ev.subject} "
                        f"evidence={ev.data.get('evidence_ids', [])} rulings={ev.data.get('ruling_ids', [])}"
                    )
                    if isinstance(doc := ev.data.get("doc"), dict):
                        lines.append(eval_run.render_doc(doc, indent="    "))
                case ("coordinator", _):
                    compact = json.dumps(ev.data, sort_keys=False, ensure_ascii=False)
                    lines.append(f"- [coordinator.{ev.kind}] {ev.subject} {compact}")
                case _:
                    continue
        lines.append("")
    return "\n".join(lines).strip()


def _validate_precomputed_metrics(trace: DriveTrace, metrics: DriveMetrics) -> None:
    if (
        metrics.trace_id != trace.trace_id
        or metrics.case_id != trace.case_id
        or metrics.order_id != trace.order_id
    ):
        raise ValueError(
            f"precomputed metrics ({metrics.trace_id!r}, {metrics.case_id!r}, {metrics.order_id!r}) "
            f"do not match trace ({trace.trace_id!r}, {trace.case_id!r}, {trace.order_id!r})"
        )


def render_judge_input_body(
    case: DriveCase,
    trace: DriveTrace,
    metrics: DriveMetrics,
    forbidden: Sequence[re.Pattern[str]],
) -> str:
    """Render the complete judge-visible prompt body independent of per-slot blind IDs and planned order labels."""
    validate_trace_input_digest(case, trace)
    if errors := trace.validate():
        raise ValueError(f"invalid trace {trace.trace_id!r}: {'; '.join(errors)}")
    _validate_precomputed_metrics(trace, metrics)
    j = metrics.judgment
    s = metrics.scheduler
    good_lines = [f"{i + 1}. {item}" for i, item in enumerate(case.good)]
    bad_lines = [f"{i + 1}. {item}" for i, item in enumerate(case.bad)]
    actions_text = scrub_identity(render_coordinator_actions(case, trace.events), forbidden)
    realized = trace.realized_completions()
    realized_summary = ", ".join(f"{wid}:{iid}({kind})" for wid, iid, kind in realized) if realized else "(none)"

    parts = [
        "# Project Context",
        case.project_context.strip(),
        "",
        "# Blinded Drive Evaluation",
        f"- case: {case.id} ({case.title})",
        f"- pattern: {case.pattern}",
        f"- realized_completion_order: {realized_summary}",
        f"- deliverable: {case.deliverable}",
        "",
        "# Initial Brief",
        case.initial_brief.strip(),
        "",
        "# Coordinator Judgment Metrics (Score These)",
        json.dumps(j.to_dict(), indent=2, ensure_ascii=False),
        "",
        "# Scheduler Context (Runtime Behavior — Do Not Penalize Coordinator)",
        json.dumps(s.to_dict(), indent=2, ensure_ascii=False),
        "",
        "# Observed Multi-Wake Actions",
        actions_text,
        "",
        "# Rubric",
        "## Good items (mark each 'met' or 'missed')",
        "\n".join(good_lines),
        "",
        "## Bad items (mark each 'hit' or 'avoided')",
        "\n".join(bad_lines),
    ]
    return scrub_identity("\n".join(parts), forbidden)


def render_anonymous_prompt(
    case: DriveCase,
    trace: DriveTrace,
    metrics: DriveMetrics,
    blind_id: str,
    forbidden: Sequence[re.Pattern[str]],
) -> str:
    body = render_judge_input_body(case, trace, metrics, forbidden)
    marker = "# Blinded Drive Evaluation\n"
    return body.replace(marker, f"{marker}- candidate: {blind_id}\n", 1)


def compute_judge_input_digest(
    case: DriveCase,
    trace: DriveTrace,
    metrics: DriveMetrics,
    forbidden: Sequence[re.Pattern[str]],
) -> str:
    """Return exact ordered SHA-256 of everything a judge sees (system prompt, rendered body, and schema)."""
    body = render_judge_input_body(case, trace, metrics, forbidden)
    schema = eval_run.judge_schema({"good": list(case.good), "bad": list(case.bad)})
    return exact_ordered_digest(
        {
            "system_prompt": DRIVE_JUDGE_SYSTEM_PROMPT,
            "body": body,
            "schema": schema,
        }
    )


def blind_id_for(seed: str, judge_slot: str, trace: DriveTrace) -> str:
    material = f"{seed}|{judge_slot}|{trace.case_id}|{trace.order_id}|{trace.config}|{trace.repeat}|{trace.trace_id}"
    return f"cand-{hashlib.sha256(material.encode('utf-8')).hexdigest()[:10]}"


def build_blind_bundle(
    cases_by_id: Mapping[str, DriveCase],
    traces: Sequence[DriveTrace],
    *,
    metrics_by_trace: Mapping[str, DriveMetrics] | None = None,
    judge_slots: tuple[str, str] = DEFAULT_JUDGE_SLOTS,
    seed: str = "drives-v1",
    prices: Mapping[str, eval_run.Price] | None = None,
    models_file: Path = eval_run.MODELS_FILE,
    max_judge_calls: int | None = None,
) -> BlindBundle:
    """Build strictly anonymized evaluation packets for two independent judges plus a sealed key.

    Validates all cross-trace provenance via the shared validator before output and verifies
    exact judge-input identity before allowing any fully reused trace to share its source's
    judge verdicts within the same independent repeat.
    """
    if len(judge_slots) != 2 or judge_slots[0] == judge_slots[1]:
        raise ValueError(f"need two distinct independent judge slots, got {judge_slots!r}")

    seen_trace_ids: set[str] = set()
    seen_cells: set[tuple[str, str, str, int]] = set()
    for trace in traces:
        if trace.repeat < 1:
            raise ValueError(
                f"trace {trace.trace_id!r} has repeat={trace.repeat}; "
                "smoke/non-pilot traces must not enter blind scoring"
            )
        if trace.order_id not in REQUIRED_ORDERS:
            raise ValueError(
                f"trace {trace.trace_id!r} has unknown order_id {trace.order_id!r}; "
                f"expected one of {list(REQUIRED_ORDERS)}"
            )
        if trace.trace_id in seen_trace_ids:
            raise ValueError(f"duplicate trace_id in blind bundle (double counting): {trace.trace_id!r}")
        seen_trace_ids.add(trace.trace_id)
        cell = (trace.case_id, trace.order_id, trace.config, trace.repeat)
        if cell in seen_cells:
            raise ValueError(f"duplicate cell in blind bundle (double counting): {cell}")
        seen_cells.add(cell)
        case = cases_by_id.get(trace.case_id)
        if case is None:
            raise ValueError(f"trace {trace.trace_id!r} references unknown case_id {trace.case_id!r}")
        validate_trace_input_digest(case, trace)
        if errors := trace.validate():
            raise ValueError(f"invalid trace {trace.trace_id!r}: {'; '.join(errors)}")
        if metrics_by_trace is not None and trace.trace_id in metrics_by_trace:
            _validate_precomputed_metrics(trace, metrics_by_trace[trace.trace_id])

    prov_by_id = validate_traces_provenance(traces)

    scored: dict[str, DriveMetrics] = {}
    independent_traces: list[DriveTrace] = []
    reused_traces: list[tuple[DriveTrace, TraceProvenance]] = []
    for trace in traces:
        case = cases_by_id[trace.case_id]
        scored[trace.trace_id] = (
            metrics_by_trace[trace.trace_id]
            if metrics_by_trace is not None and trace.trace_id in metrics_by_trace
            else score_trace(case, trace, prices=prices)
        )
        prov = prov_by_id[trace.trace_id]
        if prov.is_fully_reused:
            reused_traces.append((trace, prov))
        else:
            independent_traces.append(trace)

    planned_judge_calls = len(independent_traces) * len(judge_slots)
    if max_judge_calls is not None and planned_judge_calls > max_judge_calls:
        raise ValueError(f"matched judging calls ({planned_judge_calls}) exceed max {max_judge_calls}")

    extra_tokens = {tok for trace in traces for tok in (trace.trace_id, trace.config, trace.model)}
    forbidden = build_forbidden_regexes(extra_tokens, models_file=models_file)
    judge_digests = {
        trace.trace_id: compute_judge_input_digest(cases_by_id[trace.case_id], trace, scored[trace.trace_id], forbidden)
        for trace in traces
    }

    reused_entries: list[ReusedTraceEntry] = []
    for trace, prov in reused_traces:
        src_id = prov.reused_from_trace_id
        assert src_id is not None and prov.reused_from_order_id is not None and prov.reused_from_repeat is not None
        if judge_digests[trace.trace_id] != judge_digests[src_id]:
            raise ValueError(
                f"unverified judge reuse: reused trace {trace.trace_id!r} judge input differs from source "
                f"{src_id!r}; only identical judge inputs may share verdicts"
            )
        reused_entries.append(
            ReusedTraceEntry(
                trace_id=trace.trace_id,
                case_id=trace.case_id,
                order_id=trace.order_id,
                config=trace.config,
                model=trace.model,
                repeat=trace.repeat,
                source_order_id=prov.reused_from_order_id,
                source_repeat=prov.reused_from_repeat,
                source_trace_id=src_id,
                reused_wakes=prov.reused_wakes,
                total_wakes=prov.total_wakes,
                reason=prov.reason,
                judge_input_digest=judge_digests[trace.trace_id],
            )
        )

    packets_by_judge: dict[str, tuple[AnonymousJudgePacket, ...]] = {}
    key_entries: list[BlindKeyEntry] = []

    for slot in judge_slots:
        rng = random.Random(f"{seed}:{slot}")
        ordered_traces = list(independent_traces)
        rng.shuffle(ordered_traces)
        slot_packets: list[AnonymousJudgePacket] = []

        for idx, trace in enumerate(ordered_traces, start=1):
            case = cases_by_id[trace.case_id]
            prov = prov_by_id[trace.trace_id]
            bid = blind_id_for(seed, slot, trace)
            prompt = render_anonymous_prompt(case, trace, scored[trace.trace_id], bid, forbidden)
            if leaks := find_identity_leaks(prompt, forbidden):
                raise ValueError(f"identity leak in packet ({slot}, {bid}): {leaks}")
            schema = eval_run.judge_schema({"good": list(case.good), "bad": list(case.bad)})
            slot_packets.append(
                AnonymousJudgePacket(
                    judge_slot=slot,
                    blind_id=bid,
                    presentation_index=idx,
                    case_id=case.id,
                    order_id=trace.order_id,
                    system_prompt=DRIVE_JUDGE_SYSTEM_PROMPT,
                    prompt=prompt,
                    schema=schema,
                )
            )
            key_entries.append(
                BlindKeyEntry(
                    judge_slot=slot,
                    blind_id=bid,
                    presentation_index=idx,
                    trace_id=trace.trace_id,
                    case_id=case.id,
                    order_id=trace.order_id,
                    config=trace.config,
                    model=trace.model,
                    repeat=trace.repeat,
                    observation_kind=prov.observation_kind,
                    reused_wakes=prov.reused_wakes,
                    total_wakes=prov.total_wakes,
                    reused_from_trace_id=prov.reused_from_trace_id,
                    judge_input_digest=judge_digests[trace.trace_id],
                )
            )
        packets_by_judge[slot] = tuple(slot_packets)

    trace_configs = tuple(dict.fromkeys(t.config for t in traces))
    elig_members = TARGET_CONFIGS if trace_configs and set(trace_configs) <= set(TARGET_CONFIGS) else trace_configs
    eligibility = (
        evaluate_matched_eligibility(
            ((t.case_id, t.order_id, t.repeat, t.config) for t in traces),
            expected_members=elig_members,
        )
        if elig_members
        else None
    )

    return BlindBundle(
        packets_by_judge=packets_by_judge,
        blind_key=BlindKey(
            seed=seed,
            judge_slots=judge_slots,
            entries=tuple(key_entries),
            reused_entries=tuple(reused_entries),
        ),
        eligible_cases=eligibility.eligible_cases if eligibility is not None else (),
        completed_groups=eligibility.completed_groups if eligibility is not None else (),
        scored_groups=eligibility.scored_groups if eligibility is not None else (),
        ineligible_cases=eligibility.ineligible_cases if eligibility is not None else (),
    )


def write_blind_bundle(bundle: BlindBundle, out_dir: Path) -> dict[str, Path]:
    """Write each judge's anonymous packets and the separate sealed blind key to ``out_dir``."""
    out_dir.mkdir(parents=True, exist_ok=True)
    written: dict[str, Path] = {}
    for slot, packets in bundle.packets_by_judge.items():
        path = out_dir / f"{slot}-packets.json"
        payload = {"judge_slot": slot, "packets": [p.to_dict() for p in packets]}
        path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        written[slot] = path
    key_path = out_dir / "sealed-blind-key.json"
    key_path.write_text(json.dumps(bundle.blind_key.to_dict(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    written["blind_key"] = key_path
    return written


def _entry_meta_tuple(e: BlindKeyEntry) -> tuple[Any, ...]:
    return (
        e.trace_id,
        e.model,
        e.observation_kind,
        e.reused_wakes,
        e.total_wakes,
        e.reused_from_trace_id,
        e.judge_input_digest,
    )


def _validate_blind_key_provenance(
    blind_key: BlindKey,
) -> tuple[
    dict[tuple[str, str, str, int], BlindKeyEntry],
    dict[tuple[str, str, str, int], ReusedTraceEntry],
]:
    """Validate all blind-key provenance through the single shared validator before scoring verdicts."""
    judge_a, judge_b = blind_key.judge_slots
    if judge_a == judge_b:
        raise ValueError(f"need two distinct independent judge slots, got {blind_key.judge_slots!r}")

    entry_meta_by_cell: dict[tuple[str, str, str, int], BlindKeyEntry] = {}
    slots_by_trace: dict[str, set[str]] = {}
    seen_slot_cells: set[tuple[str, str, str, str, int]] = set()
    seen_slot_bids: set[tuple[str, str]] = set()
    trace_to_cell: dict[str, tuple[str, str, str, int]] = {}

    for entry in blind_key.entries:
        if entry.judge_slot not in (judge_a, judge_b):
            raise ValueError(f"unknown judge slot {entry.judge_slot!r} in blind key")
        if entry.observation_kind not in ("independent", "partial_prefix_reuse"):
            raise ValueError(
                f"blind key entry {entry.trace_id!r} has invalid observation_kind {entry.observation_kind!r}"
            )
        sb = (entry.judge_slot, entry.blind_id)
        if sb in seen_slot_bids:
            raise ValueError(f"duplicate blind_id in blind key: {sb}")
        seen_slot_bids.add(sb)
        cell_key = (entry.case_id, entry.order_id, entry.config, entry.repeat)
        slot_cell = (entry.judge_slot, *cell_key)
        if slot_cell in seen_slot_cells:
            raise ValueError(f"duplicate verdict cell in blind key: {slot_cell} (double counting)")
        seen_slot_cells.add(slot_cell)
        if entry.trace_id in trace_to_cell and trace_to_cell[entry.trace_id] != cell_key:
            raise ValueError(f"trace_id {entry.trace_id!r} mapped to multiple cells in blind key")
        trace_to_cell[entry.trace_id] = cell_key
        slots_by_trace.setdefault(entry.trace_id, set()).add(entry.judge_slot)
        if cell_key in entry_meta_by_cell:
            if _entry_meta_tuple(entry_meta_by_cell[cell_key]) != _entry_meta_tuple(entry):
                raise ValueError(f"inconsistent blind key metadata across judge slots for cell {cell_key}")
        else:
            entry_meta_by_cell[cell_key] = entry

    reused_by_cell: dict[tuple[str, str, str, int], ReusedTraceEntry] = {}
    for rentry in blind_key.reused_entries:
        rcell = (rentry.case_id, rentry.order_id, rentry.config, rentry.repeat)
        if rcell in reused_by_cell:
            raise ValueError(f"duplicate reused entry for cell {rcell}")
        if rcell in entry_meta_by_cell:
            raise ValueError(f"cell {rcell} has both judged and reused blind key entries (double counting)")
        if slots_by_trace.get(rentry.source_trace_id) != {judge_a, judge_b}:
            raise ValueError(
                f"unverified judge reuse: reused entry {rentry.trace_id!r} references missing source "
                f"{rentry.source_trace_id!r} across both judge slots"
            )
        reused_by_cell[rcell] = rentry

    for entry in entry_meta_by_cell.values():
        if entry.observation_kind == "partial_prefix_reuse" and entry.reused_from_trace_id:
            if slots_by_trace.get(entry.reused_from_trace_id) != slots_by_trace[entry.trace_id]:
                raise ValueError(
                    f"partial_prefix_reuse entry {entry.trace_id!r} source {entry.reused_from_trace_id!r} "
                    "missing from one or more judge slots"
                )

    nodes = [
        ProvenanceNode(
            e.trace_id,
            e.case_id,
            e.config,
            e.model,
            e.order_id,
            e.repeat,
            e.observation_kind,
            e.total_wakes,
            e.reused_wakes,
            e.reused_from_trace_id,
            judge_input_digest=e.judge_input_digest,
        )
        for e in entry_meta_by_cell.values()
    ] + [
        ProvenanceNode(
            r.trace_id,
            r.case_id,
            r.config,
            r.model,
            r.order_id,
            r.repeat,
            "reused",
            r.total_wakes,
            r.reused_wakes,
            r.source_trace_id,
            r.source_order_id,
            r.source_repeat,
            r.judge_input_digest,
        )
        for r in reused_by_cell.values()
    ]
    validate_provenance_records(nodes, allow_smoke=False, require_judge_digest_for_reused=True)
    return entry_meta_by_cell, reused_by_cell


def _pair_row(
    cfg_a: str,
    cfg_b: str,
    *,
    complete: bool = False,
    independent_repeats: int = 0,
    n_obs_per_arm: int = 0,
    per_scenario_means: dict[str, dict[str, float]] | None = None,
    mean_score_a: float | None = None,
    mean_score_b: float | None = None,
    signed_mean_gap: float | None = None,
    mean_gap: float | None = None,
    judge_abs_disagreement: float | None = None,
    run_spread: float | None = None,
    cond_spread: float | None = None,
    indep_repeat_pairs: int = 0,
    cond_pairs: int = 0,
    single_pairs: int = 0,
    noise_threshold: float | None = None,
    status: str = "incomplete",
    winner: str | None = None,
    undecided_reason: str | None = None,
) -> dict[str, Any]:
    return {
        "pair": [cfg_a, cfg_b],
        "complete": complete,
        "independent_repeats": independent_repeats,
        "paired_observations": 2 * n_obs_per_arm,
        "paired_observations_per_arm": n_obs_per_arm,
        "per_scenario_means": per_scenario_means or {},
        "mean_score_a": round(mean_score_a, 4) if mean_score_a is not None else None,
        "mean_score_b": round(mean_score_b, 4) if mean_score_b is not None else None,
        "signed_mean_gap": round(signed_mean_gap, 4) if signed_mean_gap is not None else None,
        "mean_gap": round(mean_gap, 4) if mean_gap is not None else None,
        "judge_abs_disagreement": round(judge_abs_disagreement, 4) if judge_abs_disagreement is not None else None,
        "run_spread": round(run_spread, 4) if run_spread is not None else None,
        "conditional_shared_prefix_spread": round(cond_spread, 4) if cond_spread is not None else None,
        "independent_repeat_pairs": indep_repeat_pairs,
        "conditional_shared_prefix_pairs": cond_pairs,
        "single_order_pairs": single_pairs,
        "has_dependence": cond_pairs > 0 or single_pairs > 0,
        "has_shared_prefix_dependence": cond_pairs > 0,
        "supported_by_independent_evidence": complete,
        "noise_threshold": round(noise_threshold, 4) if noise_threshold is not None else None,
        "status": status,
        "winner": winner,
        "undecided_reason": undecided_reason,
    }


def unseal_and_compare(
    blind_key: BlindKey,
    verdicts_by_judge: Mapping[str, Mapping[str, Mapping[str, Any]]],
    cases_by_id: Mapping[str, DriveCase],
    configs_order: Sequence[str],
    *,
    max_judge_calls: int | None = None,
) -> dict[str, Any]:
    """Unseal verdicts from two independent judges and compare arms across paired independent repeats.

    Each independent repeat combines its two completion orders into ONE paired observation.
    Applies the existing margin rule ``mean_gap > 2 * (judge_abs_disagreement + run_spread)``
    across independent repeats (at least 2 complete independent repeats, no new thresholds).
    Variation after a shared opening is reported separately and never decides a winner or early stop.
    """
    entry_meta_by_cell, reused_by_cell = _validate_blind_key_provenance(blind_key)
    judge_a, judge_b = blind_key.judge_slots

    judgings: dict[str, dict[str, Any]] = {}
    cell_cases_set: set[str] = set()
    verdict_scores: dict[tuple[str, str, str, int, str], float] = {}
    total_judge_calls = 0

    for slot in blind_key.judge_slots:
        raw_slot = verdicts_by_judge.get(slot) or {}
        runs_map: dict[str, dict[str, Any]] = {}
        for blind_id, raw_verdict in raw_slot.items():
            entry = blind_key.lookup(slot, blind_id)
            case = cases_by_id[entry.case_id]
            validated = eval_run.validate_verdict(
                dict(raw_verdict),
                {"good": list(case.good), "bad": list(case.bad)},
            )
            cell_case = f"{entry.case_id}@{entry.order_id}"
            cell_cases_set.add(cell_case)
            key = eval_run.run_key(cell_case, entry.config, entry.repeat)
            if key in runs_map:
                raise ValueError(f"duplicate verdict for ({slot}, {key}) (double counting)")
            total_judge_calls += 1
            runs_map[key] = {
                "judge": slot,
                "case": cell_case,
                "case_id": entry.case_id,
                "order_id": entry.order_id,
                "config": entry.config,
                "repeat": entry.repeat,
                **validated,
            }
            verdict_scores[(entry.case_id, entry.order_id, entry.config, entry.repeat, slot)] = float(
                validated["score"]
            )
        judgings[slot] = {"judge": slot, "runs": runs_map}

    if max_judge_calls is not None and total_judge_calls > max_judge_calls:
        raise ValueError(f"matched judging calls ({total_judge_calls}) exceed max {max_judge_calls}")

    cell_cases = sorted(cell_cases_set)
    agreement = eval_run.compute_agreement(judgings, list(configs_order), cell_cases)

    cases_present = sorted(
        {e.case_id for e in entry_meta_by_cell.values()} | {r.case_id for r in reused_by_cell.values()}
    )
    repeats_present = sorted(
        {e.repeat for e in entry_meta_by_cell.values()} | {r.repeat for r in reused_by_cell.values()}
    )

    def has_both_judges(cid: str, oid: str, cfg: str, rep: int) -> bool:
        return (cid, oid, cfg, rep, judge_a) in verdict_scores and (cid, oid, cfg, rep, judge_b) in verdict_scores

    def reused_source(cid: str, oid: str, cfg: str, rep: int) -> ReusedTraceEntry | None:
        rentry = reused_by_cell.get((cid, oid, cfg, rep))
        if rentry is None:
            return None
        return rentry if has_both_judges(cid, rentry.source_order_id, cfg, rentry.source_repeat) else None

    def order_score(cid: str, oid: str, cfg: str, rep: int) -> float | None:
        if has_both_judges(cid, oid, cfg, rep):
            return (verdict_scores[(cid, oid, cfg, rep, judge_a)] + verdict_scores[(cid, oid, cfg, rep, judge_b)]) / 2.0
        if (rentry := reused_source(cid, oid, cfg, rep)) is not None:
            sa = verdict_scores[(cid, rentry.source_order_id, cfg, rentry.source_repeat, judge_a)]
            sb = verdict_scores[(cid, rentry.source_order_id, cfg, rentry.source_repeat, judge_b)]
            return (sa + sb) / 2.0
        return None

    def order_obs_kind(cid: str, oid: str, cfg: str, rep: int) -> str | None:
        if reused_source(cid, oid, cfg, rep) is not None:
            return "reused"
        if not has_both_judges(cid, oid, cfg, rep):
            return None
        return entry_meta_by_cell[(cid, oid, cfg, rep)].observation_kind

    def repeat_complete_for(rep: int, cfgs: Sequence[str]) -> bool:
        return bool(cases_present) and all((cid, cfg, rep) in paired_obs for cid in cases_present for cfg in cfgs)

    def repeat_spread(values: Sequence[float]) -> float:
        return statistics.fmean(
            abs(values[p] - values[q]) for p in range(len(values)) for q in range(p + 1, len(values))
        )

    paired_obs: dict[tuple[str, str, int], float] = {}
    pair_kinds: dict[tuple[str, str, int], str] = {}
    shared_vars: dict[tuple[str, str, int], float] = {}
    config_scores: dict[str, dict[str, Any]] = {}
    fully_independent_runs = partial_prefix_runs = reused_runs = 0
    total_indep_repeat_pairs = total_cond_pairs = total_single_pairs = 0
    indep_spreads_all: list[float] = []
    cond_spreads_all: list[float] = []

    for cfg in configs_order:
        raw_scores = [
            float(v["score"]) for jdata in judgings.values() for v in jdata["runs"].values() if v["config"] == cfg
        ]
        cfg_paired_obs: list[float] = []
        cfg_indep = cfg_partial = cfg_reused = 0
        for cid in cases_present:
            cid_ys: list[float] = []
            for rep in repeats_present:
                kinds = [order_obs_kind(cid, oid, cfg, rep) for oid in REQUIRED_ORDERS]
                for okind in kinds:
                    cfg_indep += okind == "independent"
                    cfg_partial += okind == "partial_prefix_reuse"
                    cfg_reused += okind == "reused"
                sa = order_score(cid, REQUIRED_ORDERS[0], cfg, rep)
                sb = order_score(cid, REQUIRED_ORDERS[1], cfg, rep)
                if sa is not None and sb is not None:
                    y = (sa + sb) / 2.0
                    paired_obs[(cid, cfg, rep)] = y
                    cid_ys.append(y)
                    cfg_paired_obs.append(y)
                    pkind = (
                        "single_order"
                        if "reused" in kinds
                        else "shared_opening"
                        if "partial_prefix_reuse" in kinds
                        else "independent_orders"
                    )
                    pair_kinds[(cid, cfg, rep)] = pkind
                    if pkind == "shared_opening":
                        total_cond_pairs += 1
                        delta = abs(sa - sb)
                        shared_vars[(cid, cfg, rep)] = delta
                        cond_spreads_all.append(delta)
                    elif pkind == "single_order":
                        total_single_pairs += 1
            if len(cid_ys) >= 2:
                total_indep_repeat_pairs += 1
                indep_spreads_all.append(repeat_spread(cid_ys))

        fully_independent_runs += cfg_indep
        partial_prefix_runs += cfg_partial
        reused_runs += cfg_reused
        score_basis = cfg_paired_obs if cfg_paired_obs else raw_scores
        config_scores[cfg] = {
            "mean_score": round(statistics.fmean(score_basis), 4) if score_basis else None,
            "median_score": round(statistics.median(score_basis), 4) if score_basis else None,
            "n_verdicts": len(raw_scores),
            "n_judged_runs": cfg_indep + cfg_partial,
            "n_independent_runs": cfg_indep,
            "n_partial_prefix_reuse_runs": cfg_partial,
            "n_reused_runs": cfg_reused,
            "n_paired_observations": len(cfg_paired_obs),
        }

    total_paired_obs = len(paired_obs)

    complete_repeats_all = [rep for rep in repeats_present if repeat_complete_for(rep, configs_order)]
    incomplete_repeats_all = [rep for rep in repeats_present if rep not in complete_repeats_all]
    both_repeats_complete = bool(cases_present) and not incomplete_repeats_all and len(complete_repeats_all) >= 2
    full_pilot_complete = both_repeats_complete and len(cases_present) == PRICED_PILOT_CASE_COUNT

    overall_judge_abs_disagreement = agreement[0]["mean_abs_score_diff"] if agreement else None
    overall_run_spread = round(statistics.fmean(indep_spreads_all), 4) if indep_spreads_all else None
    overall_conditional_spread = round(statistics.fmean(cond_spreads_all), 4) if cond_spreads_all else None

    def _blind_cell_status(cid: str, cfg: str, oid: str) -> OrderCellStatus:
        judged_reps = [rep for rep in repeats_present if has_both_judges(cid, oid, cfg, rep)]
        reused_reps = [r for rep in repeats_present if (r := reused_source(cid, oid, cfg, rep)) is not None]
        if judged_reps:
            metas = [entry_meta_by_cell[(cid, oid, cfg, rep)] for rep in judged_reps]
            return OrderCellStatus(
                status="independent",
                reason="judged independently",
                reused_wakes=sum(m.reused_wakes for m in metas),
                total_wakes=sum(m.total_wakes for m in metas),
            )
        if reused_reps:
            return OrderCellStatus(
                status="reused",
                reason=reused_reps[0].reason,
                reused_wakes=sum(r.reused_wakes for r in reused_reps),
                total_wakes=sum(r.total_wakes for r in reused_reps),
            )
        return OrderCellStatus(status="missing", reason="not independently judged")

    single_order_cases, _ = report_single_order_cases(
        cases=cases_present,
        configs=configs_order,
        planned_orders=REQUIRED_ORDERS,
        cell_status=_blind_cell_status,
    )

    pairwise: list[dict[str, Any]] = []
    decided_pairs: list[list[str]] = []
    undecided_pairs: list[list[str]] = []
    wins_by_config: dict[str, int] = {cfg: 0 for cfg in configs_order}

    for i in range(len(configs_order)):
        for j in range(i + 1, len(configs_order)):
            cfg_a, cfg_b = configs_order[i], configs_order[j]
            pair_complete_reps = [rep for rep in repeats_present if repeat_complete_for(rep, (cfg_a, cfg_b))]
            pair_incomplete_reps = [rep for rep in repeats_present if rep not in pair_complete_reps]
            if not pair_complete_reps:
                pairwise.append(
                    _pair_row(cfg_a, cfg_b, undecided_reason="incomplete paired repeat orders or judge verdicts")
                )
                continue

            per_scenario_means: dict[str, dict[str, float]] = {}
            means_a: list[float] = []
            means_b: list[float] = []
            pair_judge_deltas: list[float] = []
            pair_indep_spreads: list[float] = []
            pair_cond_spreads: list[float] = []
            pair_indep_cells = pair_cond_count = pair_single_count = 0

            for cid in cases_present:
                ys_a = [paired_obs[(cid, cfg_a, rep)] for rep in pair_complete_reps]
                ys_b = [paired_obs[(cid, cfg_b, rep)] for rep in pair_complete_reps]
                mean_a, mean_b = statistics.fmean(ys_a), statistics.fmean(ys_b)
                means_a.append(mean_a)
                means_b.append(mean_b)
                per_scenario_means[cid] = {
                    cfg_a: round(mean_a, 4),
                    cfg_b: round(mean_b, 4),
                    "signed_gap": round(mean_a - mean_b, 4),
                }
                for cfg, ys in ((cfg_a, ys_a), (cfg_b, ys_b)):
                    if len(ys) >= 2:
                        pair_indep_cells += 1
                        pair_indep_spreads.append(repeat_spread(ys))
                    for rep in pair_complete_reps:
                        for oid in REQUIRED_ORDERS:
                            if has_both_judges(cid, oid, cfg, rep):
                                pair_judge_deltas.append(
                                    abs(
                                        verdict_scores[(cid, oid, cfg, rep, judge_a)]
                                        - verdict_scores[(cid, oid, cfg, rep, judge_b)]
                                    )
                                )
                        pkind = pair_kinds[(cid, cfg, rep)]
                        if pkind == "shared_opening":
                            pair_cond_count += 1
                            pair_cond_spreads.append(shared_vars[(cid, cfg, rep)])
                        elif pkind == "single_order":
                            pair_single_count += 1

            mean_score_a, mean_score_b = statistics.fmean(means_a), statistics.fmean(means_b)
            signed_mean_gap = mean_score_a - mean_score_b
            mean_gap = abs(signed_mean_gap)
            judge_abs_disagreement = statistics.fmean(pair_judge_deltas)
            cond_spread = statistics.fmean(pair_cond_spreads) if pair_cond_spreads else None
            supported = not pair_incomplete_reps and len(pair_complete_reps) >= 2

            if pair_incomplete_reps:
                run_spread = noise_threshold = pair_winner = None
                pair_status = "incomplete"
                undecided_reason: str | None = (
                    f"incomplete paired repeat(s) {pair_incomplete_reps}: missing orders or judge verdicts"
                )
            elif len(pair_complete_reps) < 2:
                run_spread = noise_threshold = pair_winner = None
                pair_status = "undecided"
                undecided_reason = (
                    f"insufficient independent repeat evidence ({len(pair_complete_reps)} < 2 independent repeats; "
                    "variation after a shared opening is reported separately and cannot decide a winner or early stop)"
                )
            else:
                run_spread = statistics.fmean(pair_indep_spreads)
                noise_threshold = 2.0 * (judge_abs_disagreement + run_spread)
                decided = mean_gap > noise_threshold + 1e-9
                pair_status = "decided" if decided else "undecided"
                pair_winner = (cfg_a if signed_mean_gap > 0 else cfg_b) if decided else None
                undecided_reason = None if decided else "mean gap within 2 * (judge_abs_disagreement + run_spread)"

            if pair_status == "decided":
                decided_pairs.append([cfg_a, cfg_b])
                assert pair_winner is not None
                wins_by_config[pair_winner] += 1
            elif pair_status == "undecided":
                undecided_pairs.append([cfg_a, cfg_b])

            pairwise.append(
                _pair_row(
                    cfg_a,
                    cfg_b,
                    complete=supported,
                    independent_repeats=len(pair_complete_reps),
                    n_obs_per_arm=len(cases_present) * len(pair_complete_reps),
                    per_scenario_means=per_scenario_means,
                    mean_score_a=mean_score_a,
                    mean_score_b=mean_score_b,
                    signed_mean_gap=signed_mean_gap,
                    mean_gap=mean_gap,
                    judge_abs_disagreement=judge_abs_disagreement,
                    run_spread=run_spread,
                    cond_spread=cond_spread,
                    indep_repeat_pairs=pair_indep_cells if supported else 0,
                    cond_pairs=pair_cond_count,
                    single_pairs=pair_single_count,
                    noise_threshold=noise_threshold,
                    status=pair_status,
                    winner=pair_winner,
                    undecided_reason=undecided_reason,
                )
            )

    overall_winner: str | None = None
    if not complete_repeats_all or incomplete_repeats_all:
        overall_status = "incomplete"
    elif len(complete_repeats_all) < 2:
        overall_status = "undecided"
    else:
        needed_wins = len(configs_order) - 1
        dominant = [cfg for cfg, wins in wins_by_config.items() if needed_wins > 0 and wins == needed_wins]
        if len(dominant) == 1:
            overall_winner = dominant[0]
            overall_status = "decided"
        else:
            overall_status = "undecided"

    return {
        "configs": list(configs_order),
        "cases": cases_present,
        "cell_cases": cell_cases,
        "repeats": repeats_present,
        "complete_repeats": complete_repeats_all,
        "incomplete_repeats": incomplete_repeats_all,
        "independent_repeats": len(complete_repeats_all),
        "judge_calls": total_judge_calls,
        "max_judge_calls": max_judge_calls,
        "judges_per_scored_run": REQUIRED_JUDGES_PER_SCORED_RUN,
        "judged_runs": fully_independent_runs + partial_prefix_runs,
        "independent_runs": fully_independent_runs,
        "partial_prefix_reuse_runs": partial_prefix_runs,
        "reused_runs": reused_runs,
        "paired_observations": total_paired_obs,
        "independent_repeat_pairs": total_indep_repeat_pairs if both_repeats_complete else 0,
        "conditional_shared_prefix_pairs": total_cond_pairs,
        "single_order_pairs": total_single_pairs,
        "has_dependence": total_cond_pairs > 0 or total_single_pairs > 0,
        "has_shared_prefix_dependence": total_cond_pairs > 0,
        "single_order_cases": single_order_cases,
        "both_repeats_complete": both_repeats_complete,
        "full_pilot_complete": full_pilot_complete,
        "premature_stop_blocked": not both_repeats_complete,
        "automatic_third_repeat": False,
        "status": overall_status,
        "winner": overall_winner,
        "config_scores": config_scores,
        "agreement": agreement,
        "overall_judge_abs_disagreement": overall_judge_abs_disagreement,
        "overall_run_spread": overall_run_spread if both_repeats_complete else None,
        "overall_conditional_shared_prefix_spread": overall_conditional_spread,
        "pairwise": pairwise,
        "decided_pairs": decided_pairs,
        "undecided_pairs": undecided_pairs,
        "judgings": judgings,
    }
