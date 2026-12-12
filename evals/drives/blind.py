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
from evals.drives.metrics import DecisionReadinessMetrics, DriveMetrics, JudgmentMetrics, score_trace
from evals.drives.schema import (
    MAX_MATCHED_JUDGE_CALLS,
    PRICED_PILOT_CASE_COUNT,
    PRICED_PILOT_REPEATS,
    TARGET_CONFIGS,
    DriveCase,
    DriveEvent,
    DriveTrace,
    order_for_repeat,
)

DEFAULT_JUDGE_SLOTS: tuple[str, str] = ("judge-a", "judge-b")

STATIC_COMPOUND_FORBIDDEN_PATTERNS: tuple[str, ...] = (
    r"\bgpt-[0-9][a-z0-9._-]*\b",
    r"\bclaude-[a-z0-9][a-z0-9._-]*\b",
    r"\bgemini-[0-9][a-z0-9._-]*\b",
    r"\b(?:astra|carbon|fable|opus|sonnet|sol)-(?:xhigh|high|medium|low)(?:-lean)?\b",
)

STATIC_ALIAS_FORBIDDEN_PATTERNS: tuple[str, ...] = (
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
)

STATIC_FORBIDDEN_PATTERNS: tuple[str, ...] = (
    *STATIC_COMPOUND_FORBIDDEN_PATTERNS,
    *STATIC_ALIAS_FORBIDDEN_PATTERNS,
)

RUNTIME_FINGERPRINT_KEYS: frozenset[str] = frozenset(
    {
        "task_id",
        "run_id",
        "runtime_decision_id",
        "runtime_ruling_id",
        "seq",
        "fence_seq",
    }
)

TIMING_FINGERPRINT_KEYS: frozenset[str] = frozenset(
    {
        "at",
        "ready_at",
        "presented_at",
        "started_at",
        "finished_at",
        "created_at",
        "updated_at",
        "ended_at",
        "completed_at",
        "queued_at",
        "dispatched_at",
        "recorded_at",
        "answered_at",
        "occurred_at",
        "observed_at",
        "sent_at",
        "stopped_at",
        "lag_seconds",
        "mean_lag_seconds",
        "wall_seconds",
        "total_wall_seconds",
        "median_wake_seconds",
        "event_span_seconds",
        "elapsed_seconds",
        "duration_seconds",
        "elapsed_ms",
        "duration_ms",
        "timestamp",
        "timestamp_ms",
        "timestamp_s",
        "unix_timestamp",
        "epoch",
        "epoch_ms",
        "epoch_s",
        "epoch_seconds",
    }
)

_SEQ_KEY_RE = re.compile(r"^(?:[a-z][a-z0-9_]*_)?seq(?:_(?:id|num|no))?$", re.IGNORECASE)
_TIMING_DYNAMIC_KEY_RE = re.compile(
    r"^(?:(?:[a-z][a-z0-9_]*_)?(?:at|ts|clock(?:_(?:ms|s|sec|seconds|us|ns))?|"
    r"(?:timestamp|epoch|unix_time|wall_time|event_time)(?:_(?:ms|s|sec|seconds|us|ns))?)"
    r"|(?:elapsed|duration)_(?:s|sec|seconds|ms|us|ns))$",
    re.IGNORECASE,
)
_CLOCK_VALUE_KEY_RE = re.compile(
    r"^(?:(?:[a-z][a-z0-9_]*_)?(?:(?:time|wall|deadline)(?:_(?:ms|s|sec|seconds|us|ns))?|"
    r"curated|since|until|created|updated|started|finished|ended|completed))$",
    re.IGNORECASE,
)

_RUNTIME_ID_RE = re.compile(
    r"(?<![A-Za-z0-9_-])(?:"
    r"(?P<page_run_sub>page-(?P<page_run>run-(?:stub-)?\d+(?:[.-]\d+)*)"
    r"(?:-(?P<page_run_task>task-(?:stub-)?\d+(?:-\d+)*)(?P<page_run_task_suf>(?:\.[A-Za-z0-9_-]+)*))?"
    r"(?P<page_run_suf>(?:\.[A-Za-z0-9_-]+)*))"
    r"|(?P<page_defect>page-(?P<page_defect_id>defect-(?:stub-)?\d+(?:[.-]\d+)*)(?P<page_defect_suf>(?:\.[A-Za-z0-9_-]+)*))"
    r"|(?P<page_sub>page-(?P<page_kind>dec|task|ask|post)-(?P<page_num>(?:stub-)?\d+(?:-\d+)*)(?P<page_suf>(?:\.[A-Za-z0-9_-]+)*))"
    r"|(?P<page_plain>page-\d+(?:[.-]\d+)*)"
    r"|(?P<post_run_sub>post-(?P<post_run>run-(?:stub-)?\d+(?:[.-]\d+)*)"
    r"(?:-(?P<post_run_task>task-(?:stub-)?\d+(?:-\d+)*)(?P<post_run_task_suf>(?:\.[A-Za-z0-9_-]+)*))?"
    r"(?P<post_run_suf>(?:\.[A-Za-z0-9_-]+)*))"
    r"|(?P<post_defect>post-(?P<post_defect_id>defect-(?:stub-)?\d+(?:[.-]\d+)*)(?P<post_defect_suf>(?:\.[A-Za-z0-9_-]+)*))"
    r"|(?P<post_sub>post-(?P<post_kind>dec|task|ask)-(?P<post_num>(?:stub-)?\d+(?:-\d+)*)(?P<post_sub_suf>(?:\.[A-Za-z0-9_-]+)*))"
    r"|(?P<undo_dec>undo-(?P<undo_dec_id>dec-(?:stub-)?\d+(?:-\d+)*)(?P<undo_dec_suf>(?:\.[A-Za-z0-9_-]+)*))"
    r"|(?P<idle_ask>idle-(?P<idle_ask_id>ask-(?:stub-)?\d+(?:-\d+)*)(?P<idle_ask_suf>(?:\.[A-Za-z0-9_-]+)*))"
    r"|(?P<run>run-(?:stub-)?\d+(?:[.-]\d+)*)(?:-(?P<run_task>task-(?:stub-)?\d+(?:-\d+)*)(?P<run_task_suf>(?:\.[A-Za-z0-9_-]+)*))?(?P<run_suf>(?:\.[A-Za-z0-9_-]+)*)"
    r"|(?P<task>task-(?:stub-)?\d+(?:-\d+)*)(?P<task_suf>(?:\.[A-Za-z0-9_-]+)*)"
    r"|(?P<dec>dec-(?:stub-)?\d+(?:-\d+)*)(?P<dec_suf>(?:\.[A-Za-z0-9_-]+)*)"
    r"|(?P<defect>defect-(?:stub-)?\d+(?:[.-]\d+)*)(?P<defect_suf>(?:\.[A-Za-z0-9_-]+)*)"
    r"|(?P<ruling>ruling-(?:stub-)?\d+(?:[.-]\d+)*)"
    r"|(?P<post>post-(?:stub-)?\d+(?:-\d+)*)(?P<post_suf>(?:\.[A-Za-z0-9_-]+)*)"
    r"|(?P<ask>ask-(?:stub-)?\d+(?:-\d+)*)(?P<ask_suf>(?:\.[A-Za-z0-9_-]+)*)"
    r"|(?P<ctx>ctx-op-\d+(?:[.-]\d+)*)"
    r")(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

_NON_RUNTIME_SEQ_PREFIXES: frozenset[str] = frozenset(
    {
        "dna",
        "rna",
        "protein",
        "peptide",
        "gene",
        "genome",
        "genomic",
        "amino",
        "nucleotide",
        "codon",
        "primer",
        "exon",
        "intron",
        "motif",
        "oligo",
        "probe",
        "read",
        "strand",
        "fasta",
        "reference",
        "query",
        "target",
        "rollout",
        "migration",
        "release",
        "deploy",
        "deployment",
        "boot",
        "startup",
        "init",
        "animation",
        "chord",
        "note",
        "video",
        "frame",
        "image",
        "photo",
        "audio",
        "byte",
        "bit",
        "char",
        "character",
        "token",
        "escape",
        "control",
        "unicode",
        "utf-8",
        "utf8",
        "ascii",
        "benchmark",
    }
)
_ORDINAL_OF_RE = re.compile(r"\s+of\s+\d+\b", re.IGNORECASE)
_NON_RUNTIME_SEQ_UNITS_RE = re.compile(
    r"\s+(?:bases?|bp|nt|residues?|aa|amino|codons?|kb|mb|gb|tb|"
    r"bytes?|bits?|chars?|characters?|tokens?)\b",
    re.IGNORECASE,
)
_NON_RUNTIME_SEQUENCE_SUFFIX_RE = re.compile(
    r"\s+(?:of|in|for|to|from|bases?|bp|nt|residues?|aa|amino|codons?|kb|mb|gb|tb|"
    r"bytes?|bits?|chars?|characters?|tokens?|items?|steps?|stages?|phases?|"
    r"waves?|rounds?|entries?|records?|rows?|lines?|frames?|samples?|photos?|"
    r"images?|files?|chunks?|blocks?|parts?|ms|s|sec|seconds?|min|minutes?|hours?|days?)\b",
    re.IGNORECASE,
)
_PRECEDING_WORD_RE = re.compile(r"([A-Za-z0-9_-]+)\s+$")

_PROSE_SEQ_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"\b(?:"
        r"(?:[a-z][a-z0-9_]*_)?seq(?:\s+(?:no\.?|num(?:ber)?))?"
        r"|fence\s+seq(?:uence)?"
        r"|[a-z][a-z0-9_]*_sequence(?:\s+(?:no\.?|num(?:ber)?))?"
        r"|sequence\s+(?:no\.?|num(?:ber)?)"
        r")(?:\s*[:=]\s*[\"']\d+[\"']|(?:\s*[:=]\s*#?|\s*[#-]\s*|\s+#?)\d+(?!\.\d)\b)",
        re.IGNORECASE,
    ),
    re.compile(
        r"\bsequence(?:\s*[:=]\s*[\"']\d+[\"']|(?:\s*[:=]\s*#?|\s*[#-]\s*|\s+#)\d+(?!\.\d)\b)",
        re.IGNORECASE,
    ),
    re.compile(r"\bsequence\s+\d+(?!\.\d)\b", re.IGNORECASE),
    re.compile(r"\b(?:(?:[a-z][a-z0-9_]*_)?seq(?:uence)?|fence\s+seq)\s*\(\s*\d+(?!\.\d)\s*\)", re.IGNORECASE),
    re.compile(r"\b(?:(?:[a-z][a-z0-9_]*_)?seq(?:uence)?|fence\s+seq)\s*\[\s*\d+(?!\.\d)\s*\]", re.IGNORECASE),
)

_NUM_LITERAL = r"[+-]?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?"
_ISO_LITERAL = (
    r"\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])"
    r"(?:[T ](?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:[.,]\d+)?(?:Z|[+-](?:[01]\d|2[0-3]):?[0-5]\d|\s*UTC)?"
    r"|T(?:[01]\d|2[0-3]):[0-5]\d(?:Z|[+-](?:[01]\d|2[0-3]):?[0-5]\d))"
)

_FINGERPRINT_KEY_NAME = (
    r"(?:task_id|run_id|runtime_decision_id|runtime_ruling_id|(?:[a-z][a-z0-9_]*_)?seq(?:_(?:id|num|no))?)"
)
_DROPPED_SEQ_KEY_NAME = r"(?:run_id|runtime_decision_id|runtime_ruling_id|(?:[a-z][a-z0-9_]*_)?seq(?:_(?:id|num|no))?)"
_TIMING_KEY_NAME = (
    r"(?:(?:[a-z][a-z0-9_]*_)?(?:at|ts|clock(?:_(?:ms|s|sec|seconds|us|ns))?|"
    r"(?:timestamp|epoch|unix_time|wall_time|event_time)(?:_(?:ms|s|sec|seconds|us|ns))?)"
    r"|lag_seconds|mean_lag_seconds|wall_seconds|total_wall_seconds|median_wake_seconds|"
    r"event_span_seconds|elapsed_seconds|duration_seconds|elapsed_ms|duration_ms|"
    r"(?:elapsed|duration)_(?:s|sec|us|ns))"
)

RUNTIME_FINGERPRINT_KEY_RE = re.compile(
    rf'(?:\\?["\']){_FINGERPRINT_KEY_NAME}(?:\\?["\'])\s*:',
    re.IGNORECASE,
)
TIMING_FINGERPRINT_KEY_RE = re.compile(
    rf'(?:\\?["\']){_TIMING_KEY_NAME}(?:\\?["\'])\s*:',
    re.IGNORECASE,
)
_PROSE_TIMING_RE = re.compile(
    rf"\b{_TIMING_KEY_NAME}\s*[:=]\s*"
    rf"(?:[\"'](?:{_ISO_LITERAL}|{_NUM_LITERAL})[\"']|{_ISO_LITERAL}|{_NUM_LITERAL}(?:ns|us|ms|s)?)(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_ISO_TIMESTAMP_RE = re.compile(
    rf"(?<![A-Za-z0-9_-]){_ISO_LITERAL}(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_EPOCH_CORE = (
    r"(?:1[2-9]|20)\d{8}(?:\.\d+)?|(?:1[2-9]|20)\d{11}(?:\.\d+)?|"
    r"(?:1[2-9]|20)\d{14}|(?:1[2-9]|20)\d{17}|(?:1\.[2-9]\d*|2\.0\d*)[eE]\+?0*(?:9|12)"
)
_EPOCH_RE = re.compile(rf"(?<![A-Za-z0-9_.-])(?:{_EPOCH_CORE})(?![A-Za-z0-9_-]|\.\d)")
_EPOCH_FULL_RE = re.compile(rf"^(?:{_EPOCH_CORE})$")
_EPOCH_BEFORE_STRICT_RE = re.compile(
    r"(?:^|[^A-Za-z0-9_])(?:"
    r"[a-z][a-z0-9_]*_(?:at|ts|clock|epoch|timestamp|time)(?:_(?:s|sec|seconds|ms|us|ns))?"
    r"|(?:ts|clock|epoch|timestamp|unix_time|wall_time|event_time)(?:_(?:s|sec|seconds|ms|us|ns))?"
    r"|unix(?:[\s_-]+(?:time(?:stamp)?|epoch|ts|s|sec|seconds|ms|us|ns))?"
    r"|wall(?:[\s_-]+(?:clock|time|epoch))"
    r"|deadline(?:_(?:s|sec|seconds|ms|us|ns))?|curated|utc|gmt"
    r")(?:\\?[\"'])?\s*(?:[:=]\s*|\(\s*|[\s@])?(?:\\?[\"'])?$"
    r"|(?:^|[^A-Za-z0-9_])(?:at|time(?:_(?:s|sec|seconds|ms|us|ns))?|t|"
    r"created|updated|started|finished|ended|completed)(?:\\?[\"'])?\s*[:=]\s*(?:\\?[\"'])?$",
    re.IGNORECASE,
)
_EPOCH_BEFORE_PREP_RE = re.compile(
    r"(?:^|[^A-Za-z0-9_])(?:at|since|until|time|ms|us|ns)\s*(?:\(\s*|\s+)(?:\\?[\"'])?$"
    r"|@\s*(?:\\?[\"'])?$",
    re.IGNORECASE,
)
_EPOCH_AFTER_CLOCK_RE = re.compile(
    r"^(?:\\?[\"'])?\s*(?:"
    r"(?:utc|gmt|pst|pdt|est|edt|cst|cdt|mst|mdt)\b"
    r"|(?:s|sec|secs|seconds|ms|us|ns)?\s*(?:epoch|unix|timestamp)\b"
    r")",
    re.IGNORECASE,
)
_EPOCH_AFTER_MAGNITUDE_UNIT_RE = re.compile(
    r"^\s*(?:"
    r"(?:rows?|bytes?|kb|mb|gb|tb|pb|bits?|chars?|characters?|tokens?|items?|records?|"
    r"keys?|files?|objects?|photos?|requests?|queries?|ops?|entries?|events?|users?|"
    r"devices?|packets?|messages?|chunks?|blocks?|pages?|lines?|pixels?|samples?|"
    r"bps|kbps|mbps|gbps|qps|rps|iops)\b"
    r"|/(?:s|sec|min|hr|hour|day)\b"
    r"|%"
    r")",
    re.IGNORECASE,
)
_EMBEDDED_TASK_ID_EMPTY_RE = re.compile(
    r'(?P<q>\\?["\'])task_id(?P=q)\s*:\s*(?:null|None|(?P<vq>\\?["\'])\s*(?P=vq))',
    re.IGNORECASE,
)
_EMBEDDED_TASK_ID_NUM_RE = re.compile(
    r'(?P<q>\\?["\'])task_id(?P=q)\s*:\s*(?:(?P<vq>\\?["\'])(?P<n1>\d+)(?P=vq)|(?P<n2>\d+)(?![A-Za-z0-9_.]))',
    re.IGNORECASE,
)
_EMBEDDED_TASK_ID_KEY_RE = re.compile(
    r'(?P<q>\\?["\'])task_id(?P=q)\s*:',
    re.IGNORECASE,
)
_EMBEDDED_SEQ_KEY_VALUE_RE = re.compile(
    rf'(?:\\?["\']){_DROPPED_SEQ_KEY_NAME}(?:\\?["\'])\s*:\s*'
    rf'(?:\\?["\'][^"\']*\\?["\']|\[[^\[\]]*\]|{_NUM_LITERAL}|null|None|true|false|True|False)',
    re.IGNORECASE,
)
_EMBEDDED_TIMING_KEY_VALUE_RE = re.compile(
    rf'(?:\\?["\']){_TIMING_KEY_NAME}(?:\\?["\'])\s*:\s*'
    rf'(?:\\?["\'][^"\']*\\?["\']|\[[^\[\]]*\]|{_ISO_LITERAL}|{_NUM_LITERAL}|null|None|true|false|True|False)',
    re.IGNORECASE,
)
_EMBEDDED_KEY_ONLY_RE = re.compile(
    rf'(?:\\?["\'])(?:{_DROPPED_SEQ_KEY_NAME}|{_TIMING_KEY_NAME})(?:\\?["\'])\s*:',
    re.IGNORECASE,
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


def build_forbidden_regexes(
    extra_tokens: Iterable[str] = (),
    *,
    models_file: Path = eval_run.MODELS_FILE,
) -> tuple[re.Pattern[str], ...]:
    configs_map, default_judge, prices_map = eval_run.load_models(models_file)
    dynamic_tokens = {
        *TARGET_CONFIGS,
        *(cfg.name for cfg in configs_map.values() if not cfg.from_profile),
        *(cfg.model for cfg in configs_map.values()),
        *(k for k in prices_map if len(k) >= 3),
        default_judge.model,
        *(tok for tok in extra_tokens if tok and len(tok) >= 3),
    }
    compound_dynamic = sorted(
        (tok for tok in dynamic_tokens if any(ch in tok for ch in "-._/")),
        key=lambda t: (-len(t), t),
    )
    simple_dynamic = sorted(
        (tok for tok in dynamic_tokens if not any(ch in tok for ch in "-._/")),
        key=lambda t: (-len(t), t),
    )
    patterns: list[re.Pattern[str]] = [
        *(re.compile(rf"(?<![a-z0-9]){re.escape(tok)}(?![a-z0-9])", re.IGNORECASE) for tok in compound_dynamic),
        *(re.compile(p, re.IGNORECASE) for p in STATIC_COMPOUND_FORBIDDEN_PATTERNS),
        *(re.compile(rf"(?<![a-z0-9]){re.escape(tok)}(?![a-z0-9])", re.IGNORECASE) for tok in simple_dynamic),
        *(re.compile(p, re.IGNORECASE) for p in STATIC_ALIAS_FORBIDDEN_PATTERNS),
    ]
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


def _to_plain(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _to_plain(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_to_plain(v) for v in value]
    return value


def _is_unix_epoch_number(value: int | float) -> bool:
    if isinstance(value, bool):
        return False
    return (
        1_200_000_000 <= value < 2_100_000_000
        or 1_200_000_000_000 <= value < 2_100_000_000_000
        or 1_200_000_000_000_000 <= value < 2_100_000_000_000_000
        or 1_200_000_000_000_000_000 <= value < 2_100_000_000_000_000_000
    )


def _is_epoch_value(value: Any) -> bool:
    if isinstance(value, int | float):
        return _is_unix_epoch_number(value)
    if isinstance(value, str):
        return bool(_EPOCH_FULL_RE.fullmatch(value.strip()))
    return False


def _is_clock_value_key(key: str) -> bool:
    return bool(_CLOCK_VALUE_KEY_RE.match(key))


def _has_epoch_clock_context(text: str, match: re.Match[str]) -> bool:
    before = text[max(0, match.start() - 48) : match.start()]
    after = text[match.end() : match.end() + 32]
    if _EPOCH_BEFORE_STRICT_RE.search(before):
        return True
    if _EPOCH_AFTER_CLOCK_RE.match(after):
        return True
    if _EPOCH_BEFORE_PREP_RE.search(before) and not _EPOCH_AFTER_MAGNITUDE_UNIT_RE.match(after):
        return True
    return False


def _is_benign_prose_seq(text: str, match: re.Match[str]) -> bool:
    token = match.group(0).lower()
    prev_match = _PRECEDING_WORD_RE.search(text, 0, match.start())
    prev_word = prev_match.group(1).lower() if prev_match else ""
    if prev_word == "gnu" and re.match(r"^seq\s", token):
        return True
    if re.match(r"^seq\s+\d+$", token):
        if prev_word in _NON_RUNTIME_SEQ_PREFIXES:
            return True
        if _ORDINAL_OF_RE.match(text, match.end()) or _NON_RUNTIME_SEQ_UNITS_RE.match(text, match.end()):
            return True
    if re.match(r"^sequence\s+\d+$", token):
        if prev_word in _NON_RUNTIME_SEQ_PREFIXES:
            return True
        if _NON_RUNTIME_SEQUENCE_SUFFIX_RE.match(text, match.end()):
            return True
    return False


def _is_dropped_key(key: str) -> bool:
    low = key.lower()
    return (
        low in RUNTIME_FINGERPRINT_KEYS
        or low in TIMING_FINGERPRINT_KEYS
        or bool(_SEQ_KEY_RE.match(low))
        or bool(_TIMING_DYNAMIC_KEY_RE.match(low))
    )


class _RuntimeFingerprintSanitizer:
    """Packet-local sanitizer assigning stable aliases to runtime IDs while stripping sequences and timing."""

    def __init__(self, *, forbidden: Sequence[re.Pattern[str]] = ()) -> None:
        self._aliases: dict[str, dict[str, str]] = {}
        self._forbidden = forbidden

    def _alias(self, kind: str, stem: str) -> str:
        table = self._aliases.setdefault(kind, {})
        norm = stem.lower()
        if norm not in table:
            table[norm] = f"[{kind.upper()}#{len(table) + 1}]"
        return table[norm]

    def _sanitize_suffix(self, suffix: str, *, strip_numeric: bool = False) -> str:
        if not suffix:
            return ""
        replaced = _RUNTIME_ID_RE.sub(self._replace_runtime_id, suffix)
        parts: list[str] = []
        prev = ""
        for seg in replaced.split(".")[1:]:
            if strip_numeric and seg.isdigit() and prev.lower() != "check":
                parts.append("[SEQ]")
            else:
                parts.append(self._sanitize_plain_text(seg))
            prev = seg
        return "." + ".".join(parts)

    def _replace_run_ref(self, run_stem: str, run_task: str | None, run_task_suf: str, run_suf: str) -> str:
        run_alias = self._alias("run", run_stem)
        if run_task:
            task_alias = self._alias("task", run_task)
            task_suf = self._sanitize_suffix(run_task_suf, strip_numeric=True)
            extra = self._sanitize_suffix(run_suf, strip_numeric=True)
            return f"{run_alias}-{task_alias}{task_suf}{extra}"
        extra = self._sanitize_suffix(run_suf, strip_numeric=True)
        return f"{run_alias}{extra}"

    def _replace_runtime_id(self, match: re.Match[str]) -> str:
        if match.group("page_run_sub"):
            inner = self._replace_run_ref(
                match.group("page_run"),
                match.group("page_run_task"),
                match.group("page_run_task_suf") or "",
                match.group("page_run_suf") or "",
            )
            return f"page-{inner}"
        if match.group("page_defect"):
            inner = self._alias("defect", match.group("page_defect_id"))
            suf = self._sanitize_suffix(match.group("page_defect_suf") or "", strip_numeric=True)
            return f"page-{inner}{suf}"
        if match.group("page_sub"):
            kind = match.group("page_kind").lower()
            num = match.group("page_num").lower()
            inner = self._alias(kind, f"{kind}-{num}")
            suf = self._sanitize_suffix(match.group("page_suf") or "", strip_numeric=True)
            return f"page-{inner}{suf}"
        if match.group("page_plain"):
            return self._alias("page", match.group("page_plain"))
        if match.group("post_run_sub"):
            inner = self._replace_run_ref(
                match.group("post_run"),
                match.group("post_run_task"),
                match.group("post_run_task_suf") or "",
                match.group("post_run_suf") or "",
            )
            return f"post-{inner}"
        if match.group("post_defect"):
            inner = self._alias("defect", match.group("post_defect_id"))
            suf = self._sanitize_suffix(match.group("post_defect_suf") or "", strip_numeric=True)
            return f"post-{inner}{suf}"
        if match.group("post_sub"):
            kind = match.group("post_kind").lower()
            num = match.group("post_num").lower()
            inner = self._alias(kind, f"{kind}-{num}")
            raw_suf = match.group("post_sub_suf") or ""
            if raw_suf and not all(seg.isdigit() for seg in raw_suf.split(".")[1:]):
                return f"post-{inner}{self._sanitize_suffix(raw_suf, strip_numeric=True)}"
            return f"post-{inner}"
        if match.group("undo_dec"):
            inner = self._alias("dec", match.group("undo_dec_id"))
            suf = self._sanitize_suffix(match.group("undo_dec_suf") or "", strip_numeric=True)
            return f"undo-{inner}{suf}"
        if match.group("idle_ask"):
            inner = self._alias("ask", match.group("idle_ask_id"))
            suf = self._sanitize_suffix(match.group("idle_ask_suf") or "", strip_numeric=True)
            return f"idle-{inner}{suf}"
        if match.group("run"):
            return self._replace_run_ref(
                match.group("run"),
                match.group("run_task"),
                match.group("run_task_suf") or "",
                match.group("run_suf") or "",
            )
        if match.group("task"):
            task_alias = self._alias("task", match.group("task"))
            suf = self._sanitize_suffix(match.group("task_suf") or "", strip_numeric=True)
            return f"{task_alias}{suf}"
        if match.group("dec"):
            dec_alias = self._alias("dec", match.group("dec"))
            suf = self._sanitize_suffix(match.group("dec_suf") or "", strip_numeric=True)
            return f"{dec_alias}{suf}"
        if match.group("defect"):
            defect_alias = self._alias("defect", match.group("defect"))
            suf = self._sanitize_suffix(match.group("defect_suf") or "", strip_numeric=True)
            return f"{defect_alias}{suf}"
        if match.group("ruling"):
            return self._alias("ruling", match.group("ruling"))
        if match.group("post"):
            post_alias = self._alias("post", match.group("post"))
            suf = self._sanitize_suffix(match.group("post_suf") or "", strip_numeric=True)
            return f"{post_alias}{suf}"
        if match.group("ask"):
            ask_alias = self._alias("ask", match.group("ask"))
            suf = self._sanitize_suffix(match.group("ask_suf") or "", strip_numeric=True)
            return f"{ask_alias}{suf}"
        return self._alias("ctx-op", match.group("ctx"))

    def _strip_prose_sequences_and_timing(self, text: str) -> str:
        cleaned = text
        for pattern in _PROSE_SEQ_PATTERNS:
            cleaned = pattern.sub(
                lambda m, src=cleaned: m.group(0) if _is_benign_prose_seq(src, m) else "seq=[SEQ]",
                cleaned,
            )
        cleaned = _PROSE_TIMING_RE.sub("[REDACTED-TIMING]", cleaned)
        cleaned = _ISO_TIMESTAMP_RE.sub("[REDACTED-TIMING]", cleaned)
        return _EPOCH_RE.sub(
            lambda m, src=cleaned: "[REDACTED-TIMING]" if _has_epoch_clock_context(src, m) else m.group(0),
            cleaned,
        )

    def _replace_embedded_numeric_task_id(self, match: re.Match[str]) -> str:
        q = match.group("q")
        digits = match.group("n1") or match.group("n2")
        alias = self._alias("task", f"task-{digits}")
        vq = match.group("vq") or q
        return f"{q}task{q}: {vq}{alias}{vq}"

    def _sanitize_plain_text(self, text: str) -> str:
        cleaned = scrub_identity(text, self._forbidden) if self._forbidden else text
        cleaned = _EMBEDDED_TASK_ID_EMPTY_RE.sub("[REDACTED-SEQ]", cleaned)
        cleaned = _EMBEDDED_TASK_ID_NUM_RE.sub(self._replace_embedded_numeric_task_id, cleaned)
        cleaned = _EMBEDDED_TASK_ID_KEY_RE.sub(lambda m: f"{m.group('q')}task{m.group('q')}:", cleaned)
        cleaned = _EMBEDDED_SEQ_KEY_VALUE_RE.sub("[REDACTED-SEQ]", cleaned)
        cleaned = _EMBEDDED_TIMING_KEY_VALUE_RE.sub("[REDACTED-TIMING]", cleaned)
        cleaned = _EMBEDDED_KEY_ONLY_RE.sub("[REDACTED-KEY]:", cleaned)
        cleaned = _RUNTIME_ID_RE.sub(self._replace_runtime_id, cleaned)
        return self._strip_prose_sequences_and_timing(cleaned)

    def _sanitize_task_id_value(self, value: Any) -> Any:
        if value is None or isinstance(value, bool):
            return None
        if isinstance(value, int):
            return self._alias("task", f"task-{value}")
        if isinstance(value, str):
            stripped = value.strip()
            if not stripped:
                return None
            if stripped.isdigit():
                return self._alias("task", f"task-{stripped}")
            return self.sanitize_text(stripped)
        return self.sanitize_value(value)

    def sanitize_text(self, text: str) -> str:
        if "{" not in text and "[" not in text:
            return self._sanitize_plain_text(text)
        decoder = json.JSONDecoder()
        out: list[str] = []
        plain_start = 0
        pos = 0
        n = len(text)
        while pos < n:
            ch = text[pos]
            if ch == "{" or (ch == "[" and (pos == 0 or not (text[pos - 1].isalnum() or text[pos - 1] == "_"))):
                try:
                    obj, end = decoder.raw_decode(text, pos)
                except json.JSONDecodeError:
                    pos += 1
                    continue
                if isinstance(obj, dict | list):
                    if plain_start < pos:
                        out.append(self._sanitize_plain_text(text[plain_start:pos]))
                    sanitized = self.sanitize_value(obj)
                    if sanitized != obj:
                        out.append(json.dumps(sanitized, sort_keys=True, ensure_ascii=False))
                    else:
                        out.append(text[pos:end])
                    pos = end
                    plain_start = end
                    continue
            pos += 1
        if plain_start < n:
            out.append(self._sanitize_plain_text(text[plain_start:]))
        return self._strip_prose_sequences_and_timing("".join(out))

    def sanitize_value(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.sanitize_text(value)
        if isinstance(value, Mapping):
            entries: list[tuple[int, str, int, str, Any]] = []
            for idx, (k, v) in enumerate(value.items()):
                ks = str(k)
                low = ks.lower()
                if low == "task_id":
                    entries.append((0, "task", 1, "task_id", v))
                    continue
                if _is_dropped_key(ks):
                    continue
                is_rt_key = 1 if _RUNTIME_ID_RE.search(ks) else 0
                entries.append((is_rt_key, "" if is_rt_key else ks, 0 if ks == "task" else idx + 2, ks, v))
            entries.sort(key=lambda item: (item[0], item[1], item[2]))
            out: dict[str, Any] = {}
            for _rt, _sk, _ord, raw_key, raw_val in entries:
                if raw_key == "task_id":
                    alias_val = self._sanitize_task_id_value(raw_val)
                    if alias_val is None:
                        continue
                    if "task" not in out:
                        out["task"] = alias_val
                    elif out["task"] != alias_val:
                        out["task_alias"] = alias_val
                    continue
                sanitized_key = self.sanitize_text(raw_key)
                if _is_clock_value_key(raw_key) and _is_epoch_value(raw_val):
                    out[sanitized_key] = "[REDACTED-TIMING]"
                else:
                    out[sanitized_key] = self.sanitize_value(raw_val)
            return out
        if isinstance(value, list | tuple):
            return [self.sanitize_value(v) for v in value]
        return value


def strip_runtime_fingerprints(text: str) -> str:
    """Replace monotonic runtime sequence IDs with stable local aliases and strip sequence/timing fingerprints."""
    return _RuntimeFingerprintSanitizer().sanitize_text(text)


def find_runtime_sequence_leaks(text: str) -> list[str]:
    """Return any runtime sequence IDs, prose sequences, or internal runtime ID/seq keys found in ``text``."""
    found: list[str] = []
    for pattern in (_RUNTIME_ID_RE, RUNTIME_FINGERPRINT_KEY_RE):
        for match in pattern.finditer(text):
            token = match.group(0)
            if token not in found:
                found.append(token)
    for pattern in _PROSE_SEQ_PATTERNS:
        for match in pattern.finditer(text):
            if _is_benign_prose_seq(text, match):
                continue
            token = match.group(0)
            if token not in found:
                found.append(token)
    return found


def find_timing_fingerprint_leaks(text: str) -> list[str]:
    """Return any timing fingerprint keys, timing assignments, ISO timestamps, or clock-context epochs in ``text``."""
    found: list[str] = []
    for pattern in (TIMING_FINGERPRINT_KEY_RE, _PROSE_TIMING_RE, _ISO_TIMESTAMP_RE):
        for match in pattern.finditer(text):
            token = match.group(0)
            if token not in found:
                found.append(token)
    for match in _EPOCH_RE.finditer(text):
        if not _has_epoch_clock_context(text, match):
            continue
        token = match.group(0)
        if token not in found:
            found.append(token)
    return found


def _decision_presentation_ranks(
    case: DriveCase,
    trace: DriveTrace,
    readiness: DecisionReadinessMetrics,
) -> tuple[list[str], dict[str, int]]:
    presented_pos: dict[str, int] = {}
    for idx, ev in enumerate(trace.events):
        if ev.actor == "coordinator" and ev.kind == "decision.presented" and ev.subject in case.graph.decisions:
            presented_pos[ev.subject] = idx
        elif ev.actor == "coordinator" and ev.kind == "decision.withdrawn":
            presented_pos.pop(ev.subject, None)

    presented_entries = [d for d in readiness.per_decision if d.presented_wake is not None]
    presented_entries.sort(
        key=lambda d: (
            0 if d.decision_id in presented_pos else 1,
            presented_pos.get(d.decision_id, 0),
            d.presented_at if d.presented_at is not None else float("inf"),
            d.decision_id,
        )
    )
    ordered_ids = [d.decision_id for d in presented_entries]
    ranks = {did: rank for rank, did in enumerate(ordered_ids, start=1)}
    return ordered_ids, ranks


def _blind_judgment_metrics(judgment: JudgmentMetrics, case: DriveCase, trace: DriveTrace) -> dict[str, Any]:
    readiness = judgment.readiness
    presentation_order_ids, ranks = _decision_presentation_ranks(case, trace, readiness)
    per_decision = [
        {
            "decision_id": d.decision_id,
            "ready_wake": d.ready_wake,
            "presented_wake": d.presented_wake,
            "lag_wakes": d.lag_wakes,
            "presentation_order": ranks.get(d.decision_id),
            "premature": d.premature,
            "missing_prereqs": list(d.missing_prereqs),
            "evidence_cited": list(d.evidence_cited),
            "evidence_missing": list(d.evidence_missing),
            "rulings_applied": list(d.rulings_applied),
            "rulings_missing": list(d.rulings_missing),
            "forbidden_option_hits": list(d.forbidden_option_hits),
        }
        for d in readiness.per_decision
    ]
    return {
        "readiness": {
            "total_decisions": readiness.total_decisions,
            "ready_decisions": readiness.ready_decisions,
            "presented_decisions": readiness.presented_decisions,
            "ready_on_time_count": readiness.ready_on_time_count,
            "premature_decisions": list(readiness.premature_decisions),
            "missing_decisions": list(readiness.missing_decisions),
            "mean_lag_wakes": readiness.mean_lag_wakes,
            "max_lag_wakes": readiness.max_lag_wakes,
            "decision_presentation_order": presentation_order_ids,
            "per_decision": per_decision,
        },
        "evidence": judgment.evidence.to_dict(),
        "coordinator_idle_item_wakes": judgment.coordinator_idle_item_wakes,
        "coordinator_idle_by_wake": [r.to_dict() for r in judgment.coordinator_idle_by_wake],
    }


def render_coordinator_actions(
    case: DriveCase,
    events: Sequence[DriveEvent],
    *,
    sanitizer: _RuntimeFingerprintSanitizer | None = None,
) -> str:
    san = sanitizer if sanitizer is not None else _RuntimeFingerprintSanitizer()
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
                    lines.append(f"- [owner.message] {san.sanitize_text(str(ev.data.get('text', '')))}")
                case ("environment", "owner.answered"):
                    lines.append(
                        f"- [owner.answered] {san.sanitize_text(ev.subject)}: "
                        f"choice={san.sanitize_text(str(ev.data.get('choice', '')))} "
                        f"ruling={san.sanitize_text(str(ev.data.get('ruling_id', '')))}"
                    )
                case ("environment", "hold.applied"):
                    lines.append(
                        f"- [hold.applied] {san.sanitize_text(ev.subject)} "
                        f"(scope={san.sanitize_text(str(ev.data.get('scope', '')))})"
                    )
                case ("environment", "hold.released"):
                    lines.append(f"- [hold.released] {san.sanitize_text(ev.subject)}")
                case ("worker", "item.completed"):
                    chk = f" check_passed={ev.data['check_passed']}" if "check_passed" in ev.data else ""
                    subj = san.sanitize_text(ev.subject)
                    kind = san.sanitize_text(str(ev.data.get("kind", "")))
                    status = san.sanitize_text(str(ev.data.get("status", "")))
                    ev_ids = san.sanitize_value(list(ev.data.get("evidence_ids") or ()))
                    lines.append(f"- [worker.completed] {subj} kind={kind} status={status}{chk} evidence={ev_ids}")
                case ("coordinator", "decision.presented"):
                    subj = san.sanitize_text(ev.subject)
                    ev_ids = san.sanitize_value(list(ev.data.get("evidence_ids") or ()))
                    r_ids = san.sanitize_value(list(ev.data.get("ruling_ids") or ()))
                    lines.append(f"- [coordinator.decision.presented] {subj} evidence={ev_ids} rulings={r_ids}")
                    if isinstance(doc := ev.data.get("doc"), Mapping):
                        lines.append(san.sanitize_text(eval_run.render_doc(_to_plain(doc), indent="    ")))
                case ("coordinator", "owner.replied"):
                    subj = san.sanitize_text(ev.subject)
                    if isinstance(doc := ev.data.get("doc"), Mapping) and doc:
                        lines.append(f"- [coordinator.owner.replied] {subj}")
                        lines.append(san.sanitize_text(eval_run.render_doc(_to_plain(doc), indent="    ")))
                    else:
                        sanitized = san.sanitize_value(ev.data)
                        compact = json.dumps(sanitized, sort_keys=True, ensure_ascii=False)
                        lines.append(f"- [coordinator.owner.replied] {subj} {compact}")
                case ("coordinator", _):
                    subj = san.sanitize_text(ev.subject)
                    sanitized = san.sanitize_value(ev.data)
                    compact = json.dumps(sanitized, sort_keys=True, ensure_ascii=False)
                    lines.append(f"- [coordinator.{ev.kind}] {subj} {compact}")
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
    sanitizer = _RuntimeFingerprintSanitizer(forbidden=forbidden)
    good_lines = [f"{i + 1}. {item}" for i, item in enumerate(case.good)]
    bad_lines = [f"{i + 1}. {item}" for i, item in enumerate(case.bad)]
    actions_text = scrub_identity(render_coordinator_actions(case, trace.events, sanitizer=sanitizer), forbidden)
    blind_judgment = sanitizer.sanitize_value(_blind_judgment_metrics(metrics.judgment, case, trace))
    blind_scheduler = sanitizer.sanitize_value(metrics.scheduler.to_dict())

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
        json.dumps(blind_judgment, indent=2, ensure_ascii=False),
        "",
        "# Scheduler Context (Runtime Behavior — Do Not Penalize Coordinator)",
        json.dumps(blind_scheduler, indent=2, ensure_ascii=False),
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
    return sanitizer.sanitize_text(scrub_identity("\n".join(parts), forbidden))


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

    Each judge receives independent opaque candidate IDs and an independently permuted
    presentation order. Latency and cost figures are excluded from judge prompts to prevent
    fingerprinting. Raises ``ValueError`` if any identity token leaks into any packet.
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

    scored: dict[str, DriveMetrics] = {}
    for trace in traces:
        case = cases_by_id[trace.case_id]
        scored[trace.trace_id] = (
            metrics_by_trace[trace.trace_id]
            if metrics_by_trace is not None and trace.trace_id in metrics_by_trace
            else score_trace(case, trace, prices=prices)
        )

    extra_tokens = {tok for trace in traces for tok in (trace.trace_id, trace.config, trace.model)}
    forbidden = build_forbidden_regexes(extra_tokens, models_file=models_file)

    packets_by_judge: dict[str, tuple[AnonymousJudgePacket, ...]] = {}
    key_entries: list[BlindKeyEntry] = []

    for slot in judge_slots:
        rng = random.Random(f"{seed}:{slot}")
        ordered_traces = list(traces)
        rng.shuffle(ordered_traces)
        slot_packets: list[AnonymousJudgePacket] = []

        for idx, trace in enumerate(ordered_traces, start=1):
            case = cases_by_id[trace.case_id]
            bid = blind_id_for(seed, slot, trace)
            prompt = render_anonymous_prompt(case, trace, scored[trace.trace_id], bid, forbidden)
            if leaks := find_identity_leaks(prompt, forbidden):
                raise ValueError(f"identity leak in packet ({slot}, {bid}): {leaks}")
            if seq_leaks := find_runtime_sequence_leaks(prompt):
                raise ValueError(f"runtime sequence fingerprint leak in packet ({slot}, {bid}): {seq_leaks}")
            if timing_leaks := find_timing_fingerprint_leaks(prompt):
                raise ValueError(f"timing fingerprint leak in packet ({slot}, {bid}): {timing_leaks}")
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

    Only after BOTH repeats (repeat 1 ``order-a`` and repeat 2 ``order-b``) complete across both
    judges does each model pair compare its per-scenario mean gap against
    ``2 * (judge_abs_disagreement + run_spread)``. Pairs within noise report ``"undecided"``
    with no automatic third repeat. Reuses ``evals.run.validate_verdict`` and
    ``evals.run.compute_agreement``.
    """
    judge_a, judge_b = blind_key.judge_slots
    judgings: dict[str, dict[str, Any]] = {}
    cell_cases_set: set[str] = set()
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

    cell_cases = sorted(cell_cases_set)
    agreement = eval_run.compute_agreement(judgings, list(configs_order), cell_cases)

    cases_present = sorted(
        {e.case_id for e in blind_key.entries}
        | {v["case_id"] for jdata in judgings.values() for v in jdata["runs"].values()}
    )

    config_scores: dict[str, dict[str, Any]] = {}
    for cfg in configs_order:
        scores = [
            float(v["score"]) for jdata in judgings.values() for v in jdata["runs"].values() if v["config"] == cfg
        ]
        config_scores[cfg] = {
            "mean_score": round(statistics.fmean(scores), 4) if scores else None,
            "median_score": round(statistics.median(scores), 4) if scores else None,
            "n_verdicts": len(scores),
        }

    both_repeats_complete = bool(cases_present) and all(
        (cid, cfg, rep, slot) in verdict_scores
        for cid in cases_present
        for cfg in configs_order
        for rep in (1, 2)
        for slot in (judge_a, judge_b)
    )
    full_pilot_complete = both_repeats_complete and len(cases_present) == PRICED_PILOT_CASE_COUNT

    all_run_spreads: list[float] = []
    for cid in cases_present:
        for cfg in configs_order:
            if all((cid, cfg, rep, slot) in verdict_scores for rep in (1, 2) for slot in (judge_a, judge_b)):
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

            for cid in cases_present:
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
        "cases": cases_present,
        "cell_cases": cell_cases,
        "judge_calls": total_judge_calls,
        "max_judge_calls": MAX_MATCHED_JUDGE_CALLS,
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
