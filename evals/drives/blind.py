"""Blinded dual-judge packet builder, leakage guard, and offline unsealing/agreement analysis.

Builds strictly anonymous inputs for two independent judges with independent opaque blind
IDs and permuted candidate orders per judge, separating coordinator judgment from scheduler
behavior and stripping model, provider, config, latency, and cost fingerprints. Verifies
cross-trace provenance and exact judge-input identity before allowing verdict reuse, exposes
shared-prefix dependence, distinguishes conditional shared-prefix spread from independent
repeat spread, and leaves decisions unsupported by independent evidence undecided pending
policy (no new thresholds). Performs zero model or judge API calls.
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
    TraceProvenance,
    exact_ordered_digest,
    from_mapping,
    report_single_order_cases,
    validate_traces_provenance,
)
from evals.drives.metrics import DriveMetrics, score_trace
from evals.drives.schema import (
    MAX_MATCHED_JUDGE_CALLS,
    PRICED_PILOT_CASE_COUNT,
    PRICED_PILOT_REPEATS,
    REQUIRED_ORDERS,
    TARGET_CONFIGS,
    DriveCase,
    DriveEvent,
    DriveTrace,
    order_for_repeat,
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


def render_judge_input_body(
    case: DriveCase,
    trace: DriveTrace,
    metrics: DriveMetrics,
    forbidden: Sequence[re.Pattern[str]],
) -> str:
    """Render the complete judge-visible prompt body independent of per-slot blind IDs and planned order labels."""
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
) -> BlindBundle:
    """Build strictly anonymized evaluation packets for two independent judges plus a sealed key.

    Validates all cross-trace provenance before output and verifies exact judge-input identity
    before allowing any fully reused trace to share its source trace's judge verdicts.
    """
    if len(judge_slots) != 2 or judge_slots[0] == judge_slots[1]:
        raise ValueError(f"need two distinct independent judge slots, got {judge_slots!r}")

    seen_trace_ids: set[str] = set()
    seen_cells: set[tuple[str, str, str, int]] = set()
    seen_case_order_cfg: set[tuple[str, str, str]] = set()
    if len(traces) * len(judge_slots) > MAX_MATCHED_JUDGE_CALLS:
        raise ValueError(
            f"matched judging calls ({len(traces) * len(judge_slots)}) exceed priced max {MAX_MATCHED_JUDGE_CALLS}"
        )
    for trace in traces:
        if trace.repeat < 1:
            raise ValueError(
                f"trace {trace.trace_id!r} has repeat={trace.repeat}; "
                "smoke/non-pilot traces must not enter blind scoring"
            )
        if trace.repeat > PRICED_PILOT_REPEATS:
            raise ValueError(
                f"trace {trace.trace_id!r} has repeat={trace.repeat}; "
                f"pilot widened beyond {PRICED_PILOT_REPEATS} repeats (no automatic third repeat)"
            )
        expected_order = order_for_repeat(trace.repeat)
        if trace.order_id != expected_order:
            raise ValueError(
                f"trace {trace.trace_id!r} pairs repeat={trace.repeat} with {trace.order_id!r}; "
                f"repeat {trace.repeat} must use {expected_order!r} (no repeat/order cross-product)"
            )
        if trace.trace_id in seen_trace_ids:
            raise ValueError(f"duplicate trace_id in blind bundle (double counting): {trace.trace_id!r}")
        seen_trace_ids.add(trace.trace_id)
        cell = (trace.case_id, trace.order_id, trace.config, trace.repeat)
        if cell in seen_cells:
            raise ValueError(f"duplicate cell in blind bundle (double counting): {cell}")
        seen_cells.add(cell)
        case_order_cfg = (trace.case_id, trace.order_id, trace.config)
        if case_order_cfg in seen_case_order_cfg:
            raise ValueError(f"duplicate (case, order, config) across repeats: {case_order_cfg}")
        seen_case_order_cfg.add(case_order_cfg)

    # Reject missing, cyclic, mismatched partial/full sources and inconsistent kinds/counts/actions before output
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
            if (
                prov.reused_from_trace_id is None
                or prov.reused_from_order_id is None
                or prov.reused_from_repeat is None
            ):
                raise ValueError(
                    f"trace {trace.trace_id!r} claims observation_kind='reused' without single source provenance"
                )
            reused_traces.append((trace, prov))
        else:
            independent_traces.append(trace)

    extra_tokens = {tok for trace in traces for tok in (trace.trace_id, trace.config, trace.model)}
    forbidden = build_forbidden_regexes(extra_tokens, models_file=models_file)
    judge_digests = {
        trace.trace_id: compute_judge_input_digest(cases_by_id[trace.case_id], trace, scored[trace.trace_id], forbidden)
        for trace in traces
    }

    independent_by_id = {t.trace_id: t for t in independent_traces}
    reused_entries: list[ReusedTraceEntry] = []
    for trace, prov in reused_traces:
        assert prov.reused_from_trace_id is not None
        assert prov.reused_from_order_id is not None
        assert prov.reused_from_repeat is not None
        src = independent_by_id.get(prov.reused_from_trace_id)
        if src is None:
            raise ValueError(
                f"reused trace {trace.trace_id!r} references missing independent source trace "
                f"{prov.reused_from_trace_id!r}"
            )
        if judge_digests[trace.trace_id] != judge_digests[src.trace_id]:
            raise ValueError(
                f"unverified judge reuse: reused trace {trace.trace_id!r} judge input differs from source "
                f"{src.trace_id!r}; only identical judge inputs may share verdicts"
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
                source_trace_id=prov.reused_from_trace_id,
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

    return BlindBundle(
        packets_by_judge=packets_by_judge,
        blind_key=BlindKey(
            seed=seed,
            judge_slots=judge_slots,
            entries=tuple(key_entries),
            reused_entries=tuple(reused_entries),
        ),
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


def unseal_and_compare(
    blind_key: BlindKey,
    verdicts_by_judge: Mapping[str, Mapping[str, Mapping[str, Any]]],
    cases_by_id: Mapping[str, DriveCase],
    configs_order: Sequence[str],
) -> dict[str, Any]:
    """Unseal verdicts from two independent judges and evaluate the post-repeat-2 pairwise stop rule.

    Verifies all reused and partial-prefix key entries before output, distinguishes independent
    repeat spread from conditional shared-prefix spread, exposes dependence explicitly, and
    leaves decisions unsupported by independent evidence undecided pending policy with no new
    thresholds.
    """
    judge_a, judge_b = blind_key.judge_slots
    judgings: dict[str, dict[str, Any]] = {}
    cell_cases_set: set[str] = set()
    verdict_scores: dict[tuple[str, str, int, str], float] = {}
    total_judge_calls = 0

    # Index blind key entries by (judge_slot, trace_id) and (case, config, repeat) for pre-output validation
    entries_by_slot_trace: dict[tuple[str, str], BlindKeyEntry] = {}
    entry_meta_by_cell: dict[tuple[str, str, int], BlindKeyEntry] = {}
    for entry in blind_key.entries:
        if entry.observation_kind not in ("independent", "partial_prefix_reuse"):
            raise ValueError(
                f"blind key entry {entry.trace_id!r} has invalid observation_kind {entry.observation_kind!r}"
            )
        if entry.observation_kind == "independent" and entry.reused_wakes != 0:
            raise ValueError(
                f"blind key entry {entry.trace_id!r} claims independent with reused_wakes={entry.reused_wakes}"
            )
        if entry.observation_kind == "partial_prefix_reuse" and entry.reused_wakes <= 0:
            raise ValueError(
                f"blind key entry {entry.trace_id!r} claims partial_prefix_reuse with reused_wakes={entry.reused_wakes}"
            )
        entries_by_slot_trace[(entry.judge_slot, entry.trace_id)] = entry
        cell_key = (entry.case_id, entry.config, entry.repeat)
        if cell_key in entry_meta_by_cell:
            prev = entry_meta_by_cell[cell_key]
            if (prev.trace_id, prev.observation_kind, prev.reused_wakes, prev.judge_input_digest) != (
                entry.trace_id,
                entry.observation_kind,
                entry.reused_wakes,
                entry.judge_input_digest,
            ):
                raise ValueError(f"inconsistent blind key metadata across judge slots for cell {cell_key}")
        else:
            entry_meta_by_cell[cell_key] = entry

    # Validate partial-prefix source links in blind_key.entries (no missing, cyclic, or mismatched partial sources)
    all_entry_trace_ids = {e.trace_id for e in blind_key.entries}
    partial_edges: dict[str, str] = {}
    for entry in blind_key.entries:
        if entry.observation_kind == "partial_prefix_reuse":
            if not entry.reused_from_trace_id:
                raise ValueError(
                    f"partial_prefix_reuse entry {entry.trace_id!r} missing reused_from_trace_id source link"
                )
            if entry.reused_from_trace_id == entry.trace_id:
                raise ValueError(f"cyclic blind key entry: {entry.trace_id!r} references itself")
            if entry.reused_from_trace_id not in all_entry_trace_ids:
                raise ValueError(
                    f"partial_prefix_reuse entry {entry.trace_id!r} references missing source trace "
                    f"{entry.reused_from_trace_id!r}"
                )
            partial_edges[entry.trace_id] = entry.reused_from_trace_id
            src_slot_entry = entries_by_slot_trace.get((entry.judge_slot, entry.reused_from_trace_id))
            if src_slot_entry is not None and (
                src_slot_entry.case_id != entry.case_id
                or src_slot_entry.config != entry.config
                or src_slot_entry.order_id == entry.order_id
            ):
                raise ValueError(
                    f"mismatched partial source {entry.reused_from_trace_id!r} for entry {entry.trace_id!r}"
                )
    p_color: dict[str, int] = {}
    for start_tid in partial_edges:
        if p_color.get(start_tid, 0) != 0:
            continue
        seen_path: list[str] = []
        cur: str | None = start_tid
        while cur is not None and cur in partial_edges:
            if p_color.get(cur) == 1:
                raise ValueError(f"cyclic blind key partial_prefix_reuse entries involving {cur!r}")
            if p_color.get(cur) == 2:
                break
            p_color[cur] = 1
            seen_path.append(cur)
            cur = partial_edges[cur]
        for tid in seen_path:
            p_color[tid] = 2

    for slot in blind_key.judge_slots:
        raw_slot = verdicts_by_judge.get(slot) or {}
        runs_map: dict[str, dict[str, Any]] = {}
        for blind_id, raw_verdict in raw_slot.items():
            entry = blind_key.lookup(slot, blind_id)
            if entry.repeat < 1:
                raise ValueError(
                    f"smoke/non-pilot verdict for ({slot}, {blind_id!r}) with repeat={entry.repeat} "
                    "must not enter matched scoring"
                )
            if entry.repeat > PRICED_PILOT_REPEATS:
                raise ValueError(
                    f"verdict for ({slot}, {blind_id!r}) has repeat={entry.repeat}; "
                    f"max {PRICED_PILOT_REPEATS} repeats allowed (no automatic third repeat)"
                )
            expected_order = order_for_repeat(entry.repeat)
            if entry.order_id != expected_order:
                raise ValueError(
                    f"verdict for ({slot}, {blind_id!r}) pairs repeat={entry.repeat} with {entry.order_id!r}; "
                    f"repeat {entry.repeat} must use {expected_order!r}"
                )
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
            verdict_scores[(entry.case_id, entry.config, entry.repeat, slot)] = float(validated["score"])
        judgings[slot] = {"judge": slot, "runs": runs_map}

    if total_judge_calls > MAX_MATCHED_JUDGE_CALLS:
        raise ValueError(f"matched judging calls ({total_judge_calls}) exceed priced max {MAX_MATCHED_JUDGE_CALLS}")

    reused_trace_ids = {r.trace_id for r in blind_key.reused_entries}
    reused_by_cell: dict[tuple[str, str, int], ReusedTraceEntry] = {}
    for rentry in blind_key.reused_entries:
        if rentry.repeat < 1 or rentry.repeat > PRICED_PILOT_REPEATS:
            raise ValueError(
                f"reused entry {rentry.trace_id!r} has invalid repeat={rentry.repeat}; "
                f"expected 1..{PRICED_PILOT_REPEATS}"
            )
        if rentry.order_id != order_for_repeat(rentry.repeat):
            raise ValueError(f"reused entry {rentry.trace_id!r} pairs repeat={rentry.repeat} with {rentry.order_id!r}")
        if rentry.source_repeat < 1 or rentry.source_repeat > PRICED_PILOT_REPEATS:
            raise ValueError(f"reused entry {rentry.trace_id!r} has invalid source_repeat={rentry.source_repeat}")
        if rentry.source_order_id != order_for_repeat(rentry.source_repeat):
            raise ValueError(
                f"reused entry {rentry.trace_id!r} pairs source_repeat={rentry.source_repeat} with "
                f"{rentry.source_order_id!r}"
            )
        if rentry.source_order_id == rentry.order_id:
            raise ValueError(f"reused entry {rentry.trace_id!r} cannot reuse same order {rentry.order_id!r}")
        if rentry.source_trace_id == rentry.trace_id or rentry.source_trace_id in reused_trace_ids:
            raise ValueError(
                f"cyclic or chained judge reuse: reused entry {rentry.trace_id!r} points to {rentry.source_trace_id!r}"
            )
        if not rentry.judge_input_digest:
            raise ValueError(
                f"unverified judge reuse: reused entry {rentry.trace_id!r} missing verified judge_input_digest"
            )
        for slot in (judge_a, judge_b):
            src_entry = entries_by_slot_trace.get((slot, rentry.source_trace_id))
            if src_entry is None:
                raise ValueError(
                    f"unverified judge reuse: reused entry {rentry.trace_id!r} references missing source "
                    f"{rentry.source_trace_id!r} in {slot!r}"
                )
            if (
                src_entry.case_id != rentry.case_id
                or src_entry.config != rentry.config
                or src_entry.model != rentry.model
                or src_entry.order_id != rentry.source_order_id
                or src_entry.repeat != rentry.source_repeat
            ):
                raise ValueError(f"mismatched judge reuse source {src_entry.trace_id!r} for {rentry.trace_id!r}")
            if not src_entry.judge_input_digest or src_entry.judge_input_digest != rentry.judge_input_digest:
                raise ValueError(
                    f"unverified judge reuse: {rentry.trace_id!r} judge_input_digest "
                    f"({rentry.judge_input_digest!r}) != source {src_entry.trace_id!r} "
                    f"({src_entry.judge_input_digest!r}); only identical judge inputs may share verdicts"
                )
        rcell = (rentry.case_id, rentry.config, rentry.repeat)
        if rcell in reused_by_cell:
            raise ValueError(f"duplicate reused entry for cell {rcell}")
        if any((rentry.case_id, rentry.config, rentry.repeat, slot) in verdict_scores for slot in (judge_a, judge_b)):
            raise ValueError(f"cell {rcell} has both independent verdicts and a reused entry (double counting)")
        reused_by_cell[rcell] = rentry

    cell_cases = sorted(cell_cases_set)
    agreement = eval_run.compute_agreement(judgings, list(configs_order), cell_cases)

    cases_present = sorted(
        {e.case_id for e in blind_key.entries}
        | {e.case_id for e in blind_key.reused_entries}
        | {v["case_id"] for jdata in judgings.values() for v in jdata["runs"].values()}
    )

    def has_both_judges(cid: str, cfg: str, rep: int) -> bool:
        return (cid, cfg, rep, judge_a) in verdict_scores and (cid, cfg, rep, judge_b) in verdict_scores

    def cell_observation_kind(cid: str, cfg: str, rep: int) -> str | None:
        if (cid, cfg, rep) in reused_by_cell:
            return "reused"
        if not has_both_judges(cid, cfg, rep):
            return None
        meta = entry_meta_by_cell.get((cid, cfg, rep))
        return meta.observation_kind if meta is not None else "independent"

    def reused_source(cid: str, cfg: str, rep: int) -> ReusedTraceEntry | None:
        entry = reused_by_cell.get((cid, cfg, rep))
        if entry is None:
            return None
        return entry if has_both_judges(cid, cfg, entry.source_repeat) else None

    def is_resolved(cid: str, cfg: str, rep: int) -> bool:
        return has_both_judges(cid, cfg, rep) or reused_source(cid, cfg, rep) is not None

    def cell_pair_kind(cid: str, cfg: str) -> str:
        """Classify a resolved (case, config) repeat pair as independent, shared_prefix, single_order, or incomplete."""
        if not (is_resolved(cid, cfg, 1) and is_resolved(cid, cfg, 2)):
            return "incomplete"
        k1 = cell_observation_kind(cid, cfg, 1)
        k2 = cell_observation_kind(cid, cfg, 2)
        if k1 == "reused" or k2 == "reused":
            return "single_order"
        if k1 == "partial_prefix_reuse" or k2 == "partial_prefix_reuse":
            return "shared_prefix"
        return "independent"

    config_scores: dict[str, dict[str, Any]] = {}
    for cfg in configs_order:
        scores = [
            float(v["score"]) for jdata in judgings.values() for v in jdata["runs"].values() if v["config"] == cfg
        ]
        fully_indep = sum(
            1 for cid in cases_present for rep in (1, 2) if cell_observation_kind(cid, cfg, rep) == "independent"
        )
        partial_prefix = sum(
            1
            for cid in cases_present
            for rep in (1, 2)
            if cell_observation_kind(cid, cfg, rep) == "partial_prefix_reuse"
        )
        reused_run_count = sum(1 for cid in cases_present for rep in (1, 2) if reused_source(cid, cfg, rep) is not None)
        config_scores[cfg] = {
            "mean_score": round(statistics.fmean(scores), 4) if scores else None,
            "median_score": round(statistics.median(scores), 4) if scores else None,
            "n_verdicts": len(scores),
            "n_judged_runs": fully_indep + partial_prefix,
            "n_independent_runs": fully_indep,
            "n_partial_prefix_reuse_runs": partial_prefix,
            "n_reused_runs": reused_run_count,
        }

    both_repeats_complete = bool(cases_present) and all(
        is_resolved(cid, cfg, rep) for cid in cases_present for cfg in configs_order for rep in (1, 2)
    )
    full_pilot_complete = both_repeats_complete and len(cases_present) == PRICED_PILOT_CASE_COUNT

    indep_spreads_all: list[float] = []
    cond_spreads_all: list[float] = []
    total_indep_pairs = 0
    total_cond_pairs = 0
    total_single_pairs = 0

    for cid in cases_present:
        for cfg in configs_order:
            pkind = cell_pair_kind(cid, cfg)
            if pkind == "independent":
                total_indep_pairs += 1
                r1 = (verdict_scores[(cid, cfg, 1, judge_a)] + verdict_scores[(cid, cfg, 1, judge_b)]) / 2.0
                r2 = (verdict_scores[(cid, cfg, 2, judge_a)] + verdict_scores[(cid, cfg, 2, judge_b)]) / 2.0
                indep_spreads_all.append(abs(r1 - r2))
            elif pkind == "shared_prefix":
                total_cond_pairs += 1
                r1 = (verdict_scores[(cid, cfg, 1, judge_a)] + verdict_scores[(cid, cfg, 1, judge_b)]) / 2.0
                r2 = (verdict_scores[(cid, cfg, 2, judge_a)] + verdict_scores[(cid, cfg, 2, judge_b)]) / 2.0
                cond_spreads_all.append(abs(r1 - r2))
            elif pkind == "single_order":
                total_single_pairs += 1

    overall_judge_abs_disagreement = agreement[0]["mean_abs_score_diff"] if agreement else None
    overall_run_spread = round(statistics.fmean(indep_spreads_all), 4) if indep_spreads_all else None
    overall_conditional_spread = round(statistics.fmean(cond_spreads_all), 4) if cond_spreads_all else None

    # Use the sole shared single-order reporter from dedup.py
    def _blind_cell_status(cid: str, cfg: str, oid: str) -> OrderCellStatus:
        rep = 1 if oid == REQUIRED_ORDERS[0] else 2
        if has_both_judges(cid, cfg, rep):
            meta = entry_meta_by_cell.get((cid, cfg, rep))
            return OrderCellStatus(
                status="independent",
                reason="judged independently",
                reused_wakes=meta.reused_wakes if meta is not None else 0,
                total_wakes=meta.total_wakes if meta is not None else 0,
            )
        if (rentry := reused_by_cell.get((cid, cfg, rep))) is not None:
            return OrderCellStatus(
                status="reused",
                reason=rentry.reason,
                reused_wakes=rentry.reused_wakes,
                total_wakes=rentry.total_wakes,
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
            if not both_repeats_complete:
                pairwise.append(
                    {
                        "pair": [cfg_a, cfg_b],
                        "complete": False,
                        "per_scenario_means": {},
                        "mean_score_a": None,
                        "mean_score_b": None,
                        "signed_mean_gap": None,
                        "mean_gap": None,
                        "judge_abs_disagreement": None,
                        "run_spread": None,
                        "conditional_shared_prefix_spread": None,
                        "independent_repeat_pairs": 0,
                        "conditional_shared_prefix_pairs": 0,
                        "single_order_pairs": 0,
                        "has_dependence": False,
                        "has_shared_prefix_dependence": False,
                        "supported_by_independent_evidence": False,
                        "noise_threshold": None,
                        "status": "incomplete",
                        "winner": None,
                        "undecided_reason": "incomplete repeats or judge verdicts",
                    }
                )
                continue

            per_scenario_means: dict[str, dict[str, float]] = {}
            means_a: list[float] = []
            means_b: list[float] = []
            pair_judge_deltas: list[float] = []
            pair_indep_spreads: list[float] = []
            pair_cond_spreads: list[float] = []
            pair_indep_count = 0
            pair_cond_count = 0
            pair_single_count = 0

            for cid in cases_present:
                reps_a = [rep for rep in (1, 2) if has_both_judges(cid, cfg_a, rep)]
                scores_a = [
                    (verdict_scores[(cid, cfg_a, rep, judge_a)] + verdict_scores[(cid, cfg_a, rep, judge_b)]) / 2.0
                    for rep in reps_a
                ]
                mean_a = statistics.fmean(scores_a)

                reps_b = [rep for rep in (1, 2) if has_both_judges(cid, cfg_b, rep)]
                scores_b = [
                    (verdict_scores[(cid, cfg_b, rep, judge_a)] + verdict_scores[(cid, cfg_b, rep, judge_b)]) / 2.0
                    for rep in reps_b
                ]
                mean_b = statistics.fmean(scores_b)

                means_a.append(mean_a)
                means_b.append(mean_b)
                per_scenario_means[cid] = {
                    cfg_a: round(mean_a, 4),
                    cfg_b: round(mean_b, 4),
                    "signed_gap": round(mean_a - mean_b, 4),
                }

                for cfg, reps, rep_scores in ((cfg_a, reps_a, scores_a), (cfg_b, reps_b, scores_b)):
                    for rep in reps:
                        pair_judge_deltas.append(
                            abs(verdict_scores[(cid, cfg, rep, judge_a)] - verdict_scores[(cid, cfg, rep, judge_b)])
                        )
                    pkind = cell_pair_kind(cid, cfg)
                    if pkind == "independent":
                        pair_indep_count += 1
                        pair_indep_spreads.append(abs(rep_scores[0] - rep_scores[1]))
                    elif pkind == "shared_prefix":
                        pair_cond_count += 1
                        pair_cond_spreads.append(abs(rep_scores[0] - rep_scores[1]))
                    elif pkind == "single_order":
                        pair_single_count += 1

            mean_score_a = statistics.fmean(means_a)
            mean_score_b = statistics.fmean(means_b)
            signed_mean_gap = mean_score_a - mean_score_b
            mean_gap = abs(signed_mean_gap)
            judge_abs_disagreement = statistics.fmean(pair_judge_deltas)

            expected_pair_cells = 2 * len(cases_present)
            has_shared_prefix_dep = pair_cond_count > 0
            has_dep = pair_cond_count > 0 or pair_single_count > 0
            supported = pair_indep_count == expected_pair_cells and not has_dep

            run_spread: float | None = statistics.fmean(pair_indep_spreads) if pair_indep_spreads else None
            cond_spread: float | None = statistics.fmean(pair_cond_spreads) if pair_cond_spreads else None

            if supported and run_spread is not None:
                noise_threshold: float | None = 2.0 * (judge_abs_disagreement + run_spread)
                decided = mean_gap > noise_threshold + 1e-9
                undecided_reason = None if decided else "mean gap within 2 * (judge_abs_disagreement + run_spread)"
            else:
                noise_threshold = None
                decided = False
                reasons: list[str] = []
                if pair_cond_count > 0:
                    reasons.append(f"{pair_cond_count} conditional shared-prefix pair(s)")
                if pair_single_count > 0:
                    reasons.append(f"{pair_single_count} single-order reused pair(s)")
                undecided_reason = (
                    "unsupported by independent repeat evidence pending policy ("
                    + ", ".join(reasons)
                    + "; conditional shared-prefix spread cannot substitute for independent repeats)"
                )

            pair_winner = (cfg_a if signed_mean_gap > 0 else cfg_b) if decided else None
            pair_status = "decided" if decided else "undecided"
            if decided:
                decided_pairs.append([cfg_a, cfg_b])
                assert pair_winner is not None
                wins_by_config[pair_winner] += 1
            else:
                undecided_pairs.append([cfg_a, cfg_b])

            pairwise.append(
                {
                    "pair": [cfg_a, cfg_b],
                    "complete": True,
                    "per_scenario_means": per_scenario_means,
                    "mean_score_a": round(mean_score_a, 4),
                    "mean_score_b": round(mean_score_b, 4),
                    "signed_mean_gap": round(signed_mean_gap, 4),
                    "mean_gap": round(mean_gap, 4),
                    "judge_abs_disagreement": round(judge_abs_disagreement, 4),
                    "run_spread": round(run_spread, 4) if run_spread is not None else None,
                    "conditional_shared_prefix_spread": round(cond_spread, 4) if cond_spread is not None else None,
                    "independent_repeat_pairs": pair_indep_count,
                    "conditional_shared_prefix_pairs": pair_cond_count,
                    "single_order_pairs": pair_single_count,
                    "has_dependence": has_dep,
                    "has_shared_prefix_dependence": has_shared_prefix_dep,
                    "supported_by_independent_evidence": supported,
                    "noise_threshold": round(noise_threshold, 4) if noise_threshold is not None else None,
                    "status": pair_status,
                    "winner": pair_winner,
                    "undecided_reason": undecided_reason,
                }
            )

    overall_winner: str | None = None
    if not both_repeats_complete:
        overall_status = "incomplete"
    else:
        needed_wins = len(configs_order) - 1
        dominant = [cfg for cfg, wins in wins_by_config.items() if needed_wins > 0 and wins == needed_wins]
        if len(dominant) == 1:
            overall_winner = dominant[0]
            overall_status = "decided"
        else:
            overall_status = "undecided"

    fully_independent_runs = sum(
        1
        for cid in cases_present
        for cfg in configs_order
        for rep in (1, 2)
        if cell_observation_kind(cid, cfg, rep) == "independent"
    )
    partial_prefix_runs = sum(
        1
        for cid in cases_present
        for cfg in configs_order
        for rep in (1, 2)
        if cell_observation_kind(cid, cfg, rep) == "partial_prefix_reuse"
    )
    reused_runs = sum(
        1
        for cid in cases_present
        for cfg in configs_order
        for rep in (1, 2)
        if reused_source(cid, cfg, rep) is not None
    )

    return {
        "configs": list(configs_order),
        "cases": cases_present,
        "cell_cases": cell_cases,
        "judge_calls": total_judge_calls,
        "max_judge_calls": MAX_MATCHED_JUDGE_CALLS,
        "judged_runs": fully_independent_runs + partial_prefix_runs,
        "independent_runs": fully_independent_runs,
        "partial_prefix_reuse_runs": partial_prefix_runs,
        "reused_runs": reused_runs,
        "independent_repeat_pairs": total_indep_pairs,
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
        "overall_run_spread": overall_run_spread,
        "overall_conditional_shared_prefix_spread": overall_conditional_spread,
        "pairwise": pairwise,
        "decided_pairs": decided_pairs,
        "undecided_pairs": undecided_pairs,
        "judgings": judgings,
    }
