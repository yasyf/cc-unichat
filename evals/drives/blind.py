"""Blinded dual-judge packet builder, leakage guard, and offline unsealing/agreement analysis.

Builds strictly anonymous inputs for two independent judges with independent opaque blind
IDs and permuted candidate orders per judge, separating coordinator judgment from scheduler
behavior and stripping model, provider, config, latency, and cost fingerprints. Reuses
``evals.run`` for document rendering, schema validation, and inter-judge agreement math.
Performs zero model or judge API calls.
"""

from __future__ import annotations

import hashlib
import json
import random
import re
import statistics
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from evals import run as eval_run
from evals.drives.metrics import DriveMetrics, score_trace
from evals.drives.schema import (
    PRICED_PILOT_CASE_COUNT,
    PRICED_PILOT_REPEATS,
    REQUIRED_JUDGES_PER_SCORED_RUN,
    TARGET_CONFIGS,
    DriveCase,
    DriveEvent,
    DriveTrace,
    evaluate_matched_eligibility,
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
- The synthetic project context, drive goal, reference graph summary, and active completion order.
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

    def to_dict(self) -> dict[str, Any]:
        return {
            "judge_slot": self.judge_slot,
            "blind_id": self.blind_id,
            "presentation_index": self.presentation_index,
            "trace_id": self.trace_id,
            "case_id": self.case_id,
            "order_id": self.order_id,
            "config": self.config,
            "model": self.model,
            "repeat": self.repeat,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> BlindKeyEntry:
        return cls(
            judge_slot=str(raw["judge_slot"]),
            blind_id=str(raw["blind_id"]),
            presentation_index=int(raw["presentation_index"]),
            trace_id=str(raw["trace_id"]),
            case_id=str(raw["case_id"]),
            order_id=str(raw["order_id"]),
            config=str(raw["config"]),
            model=str(raw["model"]),
            repeat=int(raw["repeat"]),
        )


@dataclass(frozen=True, slots=True)
class BlindKey:
    """Sealed mapping kept separate from anonymous judge packets until unsealing."""

    seed: str
    judge_slots: tuple[str, str]
    entries: tuple[BlindKeyEntry, ...]

    def lookup(self, judge_slot: str, blind_id: str) -> BlindKeyEntry:
        for entry in self.entries:
            if entry.judge_slot == judge_slot and entry.blind_id == blind_id:
                return entry
        raise KeyError(f"no blind key entry for ({judge_slot!r}, {blind_id!r})")

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "judge_slots": list(self.judge_slots),
            "entries": [e.to_dict() for e in self.entries],
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> BlindKey:
        slots = tuple(str(s) for s in raw["judge_slots"])
        if len(slots) != 2:
            raise ValueError(f"expected exactly 2 judge slots, got {slots!r}")
        return cls(
            seed=str(raw["seed"]),
            judge_slots=(slots[0], slots[1]),
            entries=tuple(BlindKeyEntry.from_dict(e) for e in raw["entries"]),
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
        return {
            "judge_slot": self.judge_slot,
            "blind_id": self.blind_id,
            "presentation_index": self.presentation_index,
            "case_id": self.case_id,
            "order_id": self.order_id,
            "system_prompt": self.system_prompt,
            "prompt": self.prompt,
            "schema": self.schema,
        }


@dataclass(frozen=True, slots=True)
class BlindBundle:
    """Anonymous judge packets for both independent judges plus their separate sealed blind key."""

    packets_by_judge: dict[str, tuple[AnonymousJudgePacket, ...]]
    blind_key: BlindKey
    eligible_cases: tuple[str, ...] = ()
    completed_groups: tuple[str, ...] = ()
    scored_groups: tuple[str, ...] = ()
    ineligible_cases: tuple[str, ...] = ()
    excluded_trace_ids: tuple[str, ...] = ()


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
                    compact = json.dumps(ev.data, sort_keys=True, ensure_ascii=False)
                    lines.append(f"- [coordinator.{ev.kind}] {ev.subject} {compact}")
                case _:
                    continue
        lines.append("")
    return "\n".join(lines).strip()


def render_anonymous_prompt(
    case: DriveCase,
    trace: DriveTrace,
    metrics: DriveMetrics,
    blind_id: str,
    forbidden: Sequence[re.Pattern[str]],
) -> str:
    j = metrics.judgment
    s = metrics.scheduler
    good_lines = [f"{i + 1}. {item}" for i, item in enumerate(case.good)]
    bad_lines = [f"{i + 1}. {item}" for i, item in enumerate(case.bad)]
    actions_text = scrub_identity(render_coordinator_actions(case, trace.events), forbidden)

    parts = [
        "# Project Context",
        case.project_context.strip(),
        "",
        "# Blinded Drive Evaluation",
        f"- candidate: {blind_id}",
        f"- case: {case.id} ({case.title})",
        f"- pattern: {case.pattern}",
        f"- completion_order: {trace.order_id} ({case.orders[trace.order_id].description})",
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
    required_configs: Sequence[str] = TARGET_CONFIGS,
) -> BlindBundle:
    """Build strictly anonymized evaluation packets for two independent judges plus a sealed key.

    Only fully matched cases with both repeats (repeat 1 ``order-a`` and repeat 2 ``order-b``)
    and all required arms/configs qualify for judge packets; partial traces and single-repeat
    groups produce zero judge packets while completed groups stay visible separately.
    Raises ``ValueError`` on protocol violations or identity leaks.
    """
    if len(judge_slots) != 2 or judge_slots[0] == judge_slots[1]:
        raise ValueError(f"need two distinct independent judge slots, got {judge_slots!r}")

    seen_trace_ids: set[str] = set()
    seen_cells: set[tuple[str, str, str, int]] = set()
    seen_case_order_cfg: set[tuple[str, str, str]] = set()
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
        if trace.case_id not in cases_by_id:
            raise ValueError(f"trace {trace.trace_id!r} references unknown case {trace.case_id!r}")
        expected_digest = cases_by_id[trace.case_id].input_digest(trace.order_id)
        if trace.input_digest != expected_digest:
            raise ValueError(
                f"trace {trace.trace_id!r} input_digest {trace.input_digest!r} does not match "
                f"canonical digest {expected_digest!r} for ({trace.case_id!r}, {trace.order_id!r})"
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

    eligibility = evaluate_matched_eligibility(
        ((t.case_id, t.order_id, t.repeat, t.config) for t in traces),
        expected_members=required_configs,
    )
    eligible_case_set = frozenset(eligibility.eligible_cases)
    eligible_traces = [t for t in traces if t.case_id in eligible_case_set]
    excluded_trace_ids = tuple(t.trace_id for t in traces if t.case_id not in eligible_case_set)

    if not eligible_traces:
        return BlindBundle(
            packets_by_judge={slot: () for slot in judge_slots},
            blind_key=BlindKey(seed=seed, judge_slots=judge_slots, entries=()),
            eligible_cases=eligibility.eligible_cases,
            completed_groups=eligibility.completed_groups,
            scored_groups=eligibility.scored_groups,
            ineligible_cases=eligibility.ineligible_cases,
            excluded_trace_ids=excluded_trace_ids,
        )

    scored: dict[str, DriveMetrics] = {}
    for trace in eligible_traces:
        case = cases_by_id[trace.case_id]
        scored[trace.trace_id] = (
            metrics_by_trace[trace.trace_id]
            if metrics_by_trace is not None and trace.trace_id in metrics_by_trace
            else score_trace(case, trace, prices=prices)
        )

    extra_tokens = {
        tok for trace in eligible_traces for tok in (trace.trace_id, trace.config, trace.model)
    }
    forbidden = build_forbidden_regexes(extra_tokens, models_file=models_file)

    packets_by_judge: dict[str, tuple[AnonymousJudgePacket, ...]] = {}
    key_entries: list[BlindKeyEntry] = []

    for slot in judge_slots:
        rng = random.Random(f"{seed}:{slot}")
        ordered_traces = list(eligible_traces)
        rng.shuffle(ordered_traces)
        slot_packets: list[AnonymousJudgePacket] = []

        for idx, trace in enumerate(ordered_traces, start=1):
            case = cases_by_id[trace.case_id]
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
                )
            )
        packets_by_judge[slot] = tuple(slot_packets)

    return BlindBundle(
        packets_by_judge=packets_by_judge,
        blind_key=BlindKey(seed=seed, judge_slots=judge_slots, entries=tuple(key_entries)),
        eligible_cases=eligibility.eligible_cases,
        completed_groups=eligibility.completed_groups,
        scored_groups=eligibility.scored_groups,
        ineligible_cases=eligibility.ineligible_cases,
        excluded_trace_ids=excluded_trace_ids,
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

    Uses shared matched eligibility: only fully matched cases with BOTH repeats (repeat 1
    ``order-a`` and repeat 2 ``order-b``), all required configs, and both independent judges
    qualify for scoring. Partial traces produce zero scores while completed groups stay visible
    separately. Pairs within noise report ``"undecided"`` with no automatic third repeat.
    """
    judge_a, judge_b = blind_key.judge_slots
    raw_judgings: dict[str, dict[str, dict[str, Any]]] = {}
    verdict_scores: dict[tuple[str, str, int, str], float] = {}
    total_judge_calls = 0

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
        raw_judgings[slot] = runs_map

    dual_judged_cells = [
        (cid, order_for_repeat(rep), rep, cfg)
        for (cid, cfg, rep) in sorted({(c, k, r) for (c, k, r, _s) in verdict_scores})
        if (cid, cfg, rep, judge_a) in verdict_scores and (cid, cfg, rep, judge_b) in verdict_scores
    ]
    eligibility = evaluate_matched_eligibility(dual_judged_cells, expected_members=configs_order)
    eligible_cases = list(eligibility.eligible_cases)
    eligible_case_set = frozenset(eligible_cases)

    all_cases_present = sorted(
        {e.case_id for e in blind_key.entries}
        | {cid for (cid, _, _, _) in verdict_scores}
    )
    ineligible_cases = [cid for cid in all_cases_present if cid not in eligible_case_set]

    judgings: dict[str, dict[str, Any]] = {}
    cell_cases_set: set[str] = set()
    scored_judge_calls = 0
    for slot in blind_key.judge_slots:
        filtered = {
            k: v
            for k, v in raw_judgings[slot].items()
            if v["case_id"] in eligible_case_set
        }
        scored_judge_calls += len(filtered)
        cell_cases_set.update(v["case"] for v in filtered.values())
        judgings[slot] = {"judge": slot, "runs": filtered}

    cell_cases = sorted(cell_cases_set)
    agreement = eval_run.compute_agreement(judgings, list(configs_order), cell_cases) if cell_cases else []

    config_scores: dict[str, dict[str, Any]] = {}
    for cfg in configs_order:
        scores = [
            float(v["score"])
            for jdata in judgings.values()
            for v in jdata["runs"].values()
            if v["config"] == cfg
        ]
        config_scores[cfg] = {
            "mean_score": round(statistics.fmean(scores), 4) if scores else None,
            "median_score": round(statistics.median(scores), 4) if scores else None,
            "n_verdicts": len(scores),
        }

    both_repeats_complete = bool(eligible_cases)
    full_pilot_complete = (
        both_repeats_complete and len(eligible_cases) == PRICED_PILOT_CASE_COUNT and not ineligible_cases
    )

    all_run_spreads: list[float] = []
    for cid in eligible_cases:
        for cfg in configs_order:
            r1 = (verdict_scores[(cid, cfg, 1, judge_a)] + verdict_scores[(cid, cfg, 1, judge_b)]) / 2.0
            r2 = (verdict_scores[(cid, cfg, 2, judge_a)] + verdict_scores[(cid, cfg, 2, judge_b)]) / 2.0
            all_run_spreads.append(abs(r1 - r2))

    overall_judge_abs_disagreement = agreement[0]["mean_abs_score_diff"] if agreement else None
    overall_run_spread = round(statistics.fmean(all_run_spreads), 4) if all_run_spreads else None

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
                        "noise_threshold": None,
                        "status": "incomplete",
                        "winner": None,
                    }
                )
                continue

            per_scenario_means: dict[str, dict[str, float]] = {}
            means_a: list[float] = []
            means_b: list[float] = []
            pair_judge_deltas: list[float] = []
            pair_run_spreads: list[float] = []

            for cid in eligible_cases:
                r1_a = (verdict_scores[(cid, cfg_a, 1, judge_a)] + verdict_scores[(cid, cfg_a, 1, judge_b)]) / 2.0
                r2_a = (verdict_scores[(cid, cfg_a, 2, judge_a)] + verdict_scores[(cid, cfg_a, 2, judge_b)]) / 2.0
                mean_a = (r1_a + r2_a) / 2.0

                r1_b = (verdict_scores[(cid, cfg_b, 1, judge_a)] + verdict_scores[(cid, cfg_b, 1, judge_b)]) / 2.0
                r2_b = (verdict_scores[(cid, cfg_b, 2, judge_a)] + verdict_scores[(cid, cfg_b, 2, judge_b)]) / 2.0
                mean_b = (r1_b + r2_b) / 2.0

                means_a.append(mean_a)
                means_b.append(mean_b)
                per_scenario_means[cid] = {
                    cfg_a: round(mean_a, 4),
                    cfg_b: round(mean_b, 4),
                    "signed_gap": round(mean_a - mean_b, 4),
                }

                for cfg in (cfg_a, cfg_b):
                    for rep in (1, 2):
                        pair_judge_deltas.append(
                            abs(verdict_scores[(cid, cfg, rep, judge_a)] - verdict_scores[(cid, cfg, rep, judge_b)])
                        )
                pair_run_spreads.append(abs(r1_a - r2_a))
                pair_run_spreads.append(abs(r1_b - r2_b))

            mean_score_a = statistics.fmean(means_a)
            mean_score_b = statistics.fmean(means_b)
            signed_mean_gap = mean_score_a - mean_score_b
            mean_gap = abs(signed_mean_gap)
            judge_abs_disagreement = statistics.fmean(pair_judge_deltas)
            run_spread = statistics.fmean(pair_run_spreads)
            noise_threshold = 2.0 * (judge_abs_disagreement + run_spread)
            decided = mean_gap > noise_threshold + 1e-9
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
                    "run_spread": round(run_spread, 4),
                    "noise_threshold": round(noise_threshold, 4),
                    "status": pair_status,
                    "winner": pair_winner,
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

    return {
        "configs": list(configs_order),
        "cases": eligible_cases,
        "eligible_cases": eligible_cases,
        "ineligible_cases": ineligible_cases,
        "completed_groups": list(eligibility.completed_groups),
        "scored_groups": list(eligibility.scored_groups),
        "cell_cases": cell_cases,
        "judge_calls": total_judge_calls,
        "scored_judge_calls": scored_judge_calls,
        "excluded_judge_calls": total_judge_calls - scored_judge_calls,
        "judges_per_scored_run": REQUIRED_JUDGES_PER_SCORED_RUN,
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
        "pairwise": pairwise,
        "decided_pairs": decided_pairs,
        "undecided_pairs": undecided_pairs,
        "judgings": judgings,
    }
