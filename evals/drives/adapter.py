"""Runtime adapter boundary and offline implementation for the candidate structured-drive runtime.

Connects the runtime-independent offline drive harness in ``evals/drives/`` to the candidate
structured-drive runtime (``cc_unichat`` commit ``fafb3f69``) across three offline seams:
``wake-projection-encoding``, ``canned-worker-injection``, and ``runtime-event-translation``.

Live execution (``authorized-live-execution``) remains explicitly blocked and unauthorized
pending owner gate (ruling 108086): merged/installed/tested runtime and operator run-day spend
allowance confirmation. This module never starts a daemon, never invokes provider or judge CLIs,
never makes network or paid API calls, and never reads credentials.
"""

from __future__ import annotations

import importlib
import json
import re
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, is_dataclass
from typing import Any, Protocol, runtime_checkable

from evals import run as eval_run
from evals.drives.metrics import ReactiveCheckPair, reactive_check_pairs
from evals.drives.schema import (
    DECISION_HANDLE_FULL_RE,
    DECISION_HANDLE_RE,
    VALID_ITEM_KINDS,
    CannedOutcome,
    CompletionOrder,
    DriveCase,
    DriveEvent,
    DriveTrace,
    GraphItem,
    WakeStep,
)

DRIVE_CCU_BOOL_FLAGS: dict[str, frozenset[str]] = {
    **eval_run.CCU_BOOL_FLAGS,
    "job": frozenset({"--yield"}),
    "schedule": frozenset({"--clear-after"}),
}
DRIVE_CCU_VALUE_FLAGS: dict[str, frozenset[str]] = {
    **eval_run.CCU_VALUE_FLAGS,
    "task": eval_run.CCU_VALUE_FLAGS.get("task", frozenset()) | frozenset({"--after", "--priority"}),
    "job": frozenset({"--repo", "--ref", "--host", "--title", "--after", "--priority"}),
    "schedule": frozenset({"--priority", "--after", "--ledger"}),
    "stop-lane": frozenset({"--owner"}),
    "drive check": frozenset(),
    "drive start": frozenset({"--ledger"}),
    "drive revise": frozenset({"--ledger"}),
    "drive stop": frozenset({"--owner"}),
}


def parse_drive_ccu_call(call: eval_run.StubCall) -> eval_run.ParsedCcu | None:
    """Parse a ``ccu`` CLI stub call including structured-drive verbs without modifying ``evals/run.py``."""
    if not call.argv or call.argv[0] != "ccu" or len(call.argv) < 2:
        return None
    rest = list(call.argv[1:])
    if "--help" in rest or "-h" in rest:
        return None
    if rest[0] in ("context", "drive") and len(rest) >= 2 and not rest[1].startswith("-"):
        subcmd = f"{rest[0]} {rest[1]}"
        tokens = rest[2:]
    else:
        subcmd = rest[0]
        tokens = rest[1:]
    bool_flags = DRIVE_CCU_BOOL_FLAGS.get(subcmd, frozenset())
    val_flags = DRIVE_CCU_VALUE_FLAGS.get(subcmd, frozenset())
    pos: list[str] = []
    flags: dict[str, bool] = {}
    opts: dict[str, list[str]] = {}
    i = 0
    after_dash = False
    while i < len(tokens):
        tok = tokens[i]
        if after_dash:
            pos.append(tok)
            i += 1
            continue
        if tok == "--":
            after_dash = True
            i += 1
            continue
        if tok in bool_flags:
            flags[tok] = True
            i += 1
            continue
        if tok in val_flags and i + 1 < len(tokens):
            opts.setdefault(tok, []).append(tokens[i + 1])
            i += 2
            continue
        if tok.startswith("--") and "=" in tok:
            key, val = tok.split("=", 1)
            opts.setdefault(key, []).append(val)
            i += 1
            continue
        if tok.startswith("-"):
            flags[tok] = True
            i += 1
            continue
        pos.append(tok)
        if subcmd == "job" and len(pos) >= 2:
            after_dash = True
        i += 1
    return eval_run.ParsedCcu(
        wall=call.wall,
        subcmd=subcmd,
        pos=tuple(pos),
        flags=flags,
        opts={k: tuple(v) for k, v in opts.items()},
        raw_argv=call.argv,
    )

PRIORITY_BASE = 100
EPOCH_WALL_THRESHOLD = 1_000_000_000.0
EVIDENCE_ID_RE = re.compile(r"(?<![A-Za-z0-9_-])ev-[a-z0-9][a-z0-9-]*(?![A-Za-z0-9_-])")
RULING_ID_RE = re.compile(r"(?<![A-Za-z0-9_-])ruling-[a-z0-9][a-z0-9-]*(?![A-Za-z0-9_-])")
PR_REF_RE = re.compile(r"\b[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9._-]+#[1-9]\d*\b")
HEAD_SHA_RE = re.compile(r"\bhead\s+([0-9a-f]{7,40})\b", re.IGNORECASE)
LEADING_BRACKET_ID_RE = re.compile(r"^\s*\[([A-Za-z0-9_-]+)\]")
LEADING_HANDLE_TAGS_RE = re.compile(r"^\s*((?:\[[^\[\]\s]+\]\s*)+)")
LEADING_BRACKET_TOKEN_RE = re.compile(r"\[([^\[\]\s]+)\]")
_DOC_SKIP_KEYS: frozenset[str] = frozenset(
    {
        "kind",
        "decision_handle",
        "decision_handles",
        "eval_decision_id",
        "decision_id",
        "eval_kind",
        "eval_priority",
        "eval_pool",
        "item_id",
        "eval_item",
        "revises_item",
        "ruling_id",
    }
)


@dataclass(frozen=True, slots=True)
class AdapterSeam:
    """One integration seam between the offline drive harness and the structured-drive runtime."""

    id: str
    boundary: str
    blocked_on: str
    offline_ready: str
    adapter_responsibility: str
    status: str = "blocked"

    def to_dict(self) -> dict[str, str]:
        return {
            "id": self.id,
            "status": self.status,
            "boundary": self.boundary,
            "blocked_on": self.blocked_on,
            "offline_ready": self.offline_ready,
            "adapter_responsibility": self.adapter_responsibility,
        }


@dataclass(frozen=True, slots=True)
class IntegrationGap:
    """One verified contract gap between the offline drive harness and candidate runtime ``fafb3f69``."""

    id: str
    seam: str
    summary: str
    runtime_behavior: str
    harness_expectation: str
    adapter_mitigation: str

    def to_dict(self) -> dict[str, str]:
        return {
            "id": self.id,
            "seam": self.seam,
            "summary": self.summary,
            "runtime_behavior": self.runtime_behavior,
            "harness_expectation": self.harness_expectation,
            "adapter_mitigation": self.adapter_mitigation,
        }


@dataclass(frozen=True, slots=True)
class RuntimeCapabilities:
    """Offline capability probe of the currently imported ``cc_unichat`` package."""

    has_drive_compiler: bool
    has_dag_task_fields: bool
    has_drive_started_handler: bool
    has_kind_defined_handler: bool
    has_task_updated_handler: bool
    has_lane_stopped_handler: bool
    has_dag_scheduler: bool
    has_drive_revised_handler: bool = False

    @property
    def structured_drive_ready(self) -> bool:
        return (
            self.has_drive_compiler
            and self.has_dag_task_fields
            and self.has_drive_started_handler
            and (self.has_drive_revised_handler or self.has_kind_defined_handler)
            and self.has_task_updated_handler
            and self.has_lane_stopped_handler
            and self.has_dag_scheduler
        )

    def to_dict(self) -> dict[str, bool]:
        return {
            "structured_drive_ready": self.structured_drive_ready,
            "has_drive_compiler": self.has_drive_compiler,
            "has_dag_task_fields": self.has_dag_task_fields,
            "has_drive_started_handler": self.has_drive_started_handler,
            "has_drive_revised_handler": self.has_drive_revised_handler,
            "has_kind_defined_handler": self.has_kind_defined_handler,
            "has_task_updated_handler": self.has_task_updated_handler,
            "has_lane_stopped_handler": self.has_lane_stopped_handler,
            "has_dag_scheduler": self.has_dag_scheduler,
        }


def detect_runtime_capabilities() -> RuntimeCapabilities:
    """Inspect the imported ``cc_unichat`` package offline without starting a daemon or I/O."""
    has_drive = False
    try:
        importlib.import_module("cc_unichat.drive")
        has_drive = True
    except ImportError:
        has_drive = False

    from cc_unichat import hosts, model, reduce

    task_fields = getattr(model.Task, "__dataclass_fields__", {})
    handlers = getattr(reduce, "HANDLERS", {})
    return RuntimeCapabilities(
        has_drive_compiler=has_drive,
        has_dag_task_fields="after" in task_fields and "priority" in task_fields,
        has_drive_started_handler="drive.started" in handlers,
        has_drive_revised_handler="drive.revised" in handlers,
        has_kind_defined_handler="kind.defined" in handlers,
        has_task_updated_handler="task.updated" in handlers,
        has_lane_stopped_handler="lane.stopped" in handlers,
        has_dag_scheduler=all(hasattr(hosts, fn) for fn in ("deps", "generations", "blocked_by", "dep_evidence")),
    )


REMAINING_SEAMS: tuple[AdapterSeam, ...] = (
    AdapterSeam(
        id="wake-projection-encoding",
        status="implemented-offline",
        boundary="DriveCase wake input -> merged runtime wake projection JSON",
        blocked_on="Merged structured-drive runtime on main (implemented offline against candidate fafb3f69)",
        offline_ready=(
            "StructuredDriveAdapter.translate_wake_input encodes WakeStep + real cc_unichat.run.projection/"
            "returned/task_row/deliverable_items or standalone deterministic runtime-shaped wake JSON"
        ),
        adapter_responsibility=(
            "Translate each WakeStep and its canned worker completions into the exact JSON projection "
            "and event shape the merged runtime hands to the coordinator."
        ),
    ),
    AdapterSeam(
        id="canned-worker-injection",
        status="implemented-offline",
        boundary="Merged runtime scheduler dispatch -> deterministic canned worker outcomes",
        blocked_on="Merged structured-drive runtime on main (implemented offline against candidate fafb3f69)",
        offline_ready=(
            "StructuredDriveAdapter.inject_canned_worker converts CannedOutcome into run.ended payloads "
            "with structured JSON artifacts and verifier verdicts without launching live workers"
        ),
        adapter_responsibility=(
            "Intercept worker launches for graph items and emit CannedOutcome completions in the active "
            "CompletionOrder without running live worker agents or remote boxes."
        ),
    ),
    AdapterSeam(
        id="runtime-event-translation",
        status="implemented-offline",
        boundary="Merged daemon SQLite log + stubbed ccu verbs -> canonical DriveEvent trace",
        blocked_on="Merged structured-drive runtime on main (implemented offline against candidate fafb3f69)",
        offline_ready=(
            "StructuredDriveAdapter.translate_runtime_events maps disposable SQLite log events, parsed "
            "ccu drive/schedule/task/job/decide/ruling/change calls, and StreamMetrics into DriveTrace"
        ),
        adapter_responsibility=(
            "Map merged daemon log events and parsed ccu tool calls into DriveEvent records so "
            "metrics.score_trace separates coordinator judgment from scheduler dispatch behavior."
        ),
    ),
    AdapterSeam(
        id="authorized-live-execution",
        status="blocked",
        boundary="StagedPilotPlan + RuntimeAdapter -> live Astra/Carbon/Fable runs and dual-judge scoring",
        blocked_on=(
            "Owner gate (ruling 108086): merged/installed/tested structured-drive runtime, "
            "and operator run-day spend allowance confirmation"
        ),
        offline_ready=(
            "Real evals/models.toml configs and verified provider CLI args/settings for Astra 6.3 medium "
            "(codex), Carbon high (gemini thinkingLevel=HIGH), and Fable high (claude, no advisor); "
            "StagedPilotPlan/MatchPlan, blind dual-judge packets, post-repeat-2 pairwise noise comparison"
        ),
        adapter_responsibility=(
            "Verify real provider args/settings from evals/models.toml, execute staged pilot runs "
            "(4 scripted gold checks -> 3 unscored shared-ruling smoke runs -> 12 order-a repeat-1 runs -> "
            "12 order-b repeat-2 runs, per-run stop at 2x gold wakes or 45 min) via evals/run.py against "
            "the installed runtime without smoke reuse, and feed the 24 scored DriveTraces into "
            "blind.build_blind_bundle and blind.unseal_and_compare."
        ),
    ),
)

INTEGRATION_GAPS: tuple[IntegrationGap, ...] = (
    IntegrationGap(
        id="prompt-global-home-and-clock",
        seam="wake-projection-encoding",
        summary="cc_unichat.run.prompt() hardcodes Log(HOME / 'log.db') and time.time()",
        runtime_behavior=(
            "run.prompt() opens Log(effects.HOME / 'log.db') directly and formats time.time() rather than "
            "accepting injectable log/clock arguments."
        ),
        harness_expectation="Disposable offline SQLite stores with deterministic wake timestamps and zero HOME I/O.",
        adapter_mitigation=(
            "Adapter composes pure run.projection(), run.returned(), run.task_row(), and "
            "pages.deliverable_items() with wake.now and explicit log events instead of calling run.prompt()."
        ),
    ),
    IntegrationGap(
        id="priority-polarity-mismatch",
        seam="runtime-event-translation",
        summary="Case TOML priorities use 1=highest..4=lowest while hosts.queued() sorts higher int first",
        runtime_behavior="hosts.queued() and spend.run_order() sort by -task.priority (higher integer runs first).",
        harness_expectation="evals/drives/cases/*.toml uses p1=urgent/highest through p4=lowest.",
        adapter_mitigation=(
            "Adapter encodes case priority p as PRIORITY_BASE - p (100 - p) for runtime tasks and decodes "
            "back to case polarity during trace translation."
        ),
    ),
    IntegrationGap(
        id="kind-revision-worker-role",
        seam="runtime-event-translation",
        summary="drive.define_kind() recompiles checks/review only; it cannot mutate an existing task's role",
        runtime_behavior=(
            "kind.defined recompiles child check/review nodes but leaves work.role untouched, and "
            "task.updated (ccu schedule) only updates priority and after."
        ),
        harness_expectation=(
            "mid-drive-correction revises item-index-migration (implement -> experiment) and "
            "item-cold-start-audit (research -> implement)."
        ),
        adapter_mitigation=(
            "Coordinator stops the superseded task (task.stopped) and opens a replacement task or drive item "
            "with the revised runtime role and declared drive kind; adapter attributes only actual role/kind "
            "changes as item.revised without hidden eval crutches or brief keyword heuristics."
        ),
    ),
    IntegrationGap(
        id="scoped-hold-subject-absent",
        seam="wake-projection-encoding",
        summary="Candidate runtime has per-PR --hold and whole-lane stop-lane, but no scoped-hold subject",
        runtime_behavior=(
            "cc_unichat models PR holds on Change (change.reported why=...) and lane shutdown on Lane "
            "(lane.stopped), with no hold.applied/hold.released events."
        ),
        harness_expectation="failed-check-scoped-hold applies hold-schema-merge scoped to item-schema-backfill only.",
        adapter_mitigation=(
            "Offline driver delivers the scoped hold text via owner message + eval.hold.applied markers, and "
            "adapter translates coordinator change.reported ready/hold calls into change.marked_ready / "
            "item.held_by_coordinator while keeping worker reports non-coordinator."
        ),
    ),
    IntegrationGap(
        id="local-cap-and-research-host",
        seam="canned-worker-injection",
        summary="Budget configures agents and jobs caps only; local cap stays pinned in profiles.toml",
        runtime_behavior=(
            "budget.configured updates Budget.caps and Budget.job_caps, while spend.stopped() reads "
            "PROFILES['hosts']['local'] (12) and profiles.toml assigns research/review roles to host='local'."
        ),
        harness_expectation="Cases declare per-wake caps={agents, jobs, local} where local may be < agents.",
        adapter_mitigation=(
            "Offline driver configures Budget.caps and Budget.job_caps per case and preserves exact "
            "wake.caps in wake projections without mutating global profiles.toml."
        ),
    ),
    IntegrationGap(
        id="fifo-dispatch-vs-scrambled-order",
        seam="canned-worker-injection",
        summary="Deterministic FIFO dispatch conflicts with twelve-questions@order-b scrambled wave 2",
        runtime_behavior=(
            "hosts.queued() dispatches equal-priority tasks deterministically by (rank, is_meta, -gen, "
            "-priority, seq, order, id); with agents=4, submitting q01..q12 dispatches q01..q04 first."
        ),
        harness_expectation="twelve-questions@order-b expects q12, q07, q03, q09 to complete in wake 2.",
        adapter_mitigation=(
            "Offline driver defaults to wave_mode='order_policy' (fixed_waves on order-a, rank_running on "
            "order-b's frozen running set), preserves wave_mode='strict' as a negative control that never "
            "fabricates completions for un-dispatched tasks, and retains wave_mode='running_first' for "
            "legacy slot-aware diagnostics."
        ),
    ),
    IntegrationGap(
        id="pool-and-item-kind-mapping",
        seam="canned-worker-injection",
        summary="Candidate runtime routes only role='job' to jobs pool and lacks native 'experiment'/'check' roles",
        runtime_behavior=(
            "hosts.running() routes role=='job' (requiring a command) to the jobs pool and all other roles "
            "to the agents pool; implement requires a valid owner/repo."
        ),
        harness_expectation=(
            "Cases use item kinds research/implement/experiment/job/check/review with explicit pool='agents'|'jobs'."
        ),
        adapter_mitigation=(
            "Adapter maps pool=='jobs' or kind in ('job', 'check') to role='job' with a deterministic offline "
            "command, maps agents-pool 'experiment' to role='builder', and resolves kinds solely from runtime "
            "role and declared drive kind rather than reference labels or brief prose."
        ),
    ),
    IntegrationGap(
        id="structured-metadata-on-events",
        seam="runtime-event-translation",
        summary="Runtime events generate monotonic dec-/ruling-/task- IDs without eval evidence/ruling columns",
        runtime_behavior=(
            "reduce.py assigns dec-<seq>/ruling-<seq>/task-<seq> IDs and stores opaque doc/words/result text."
        ),
        harness_expectation="metrics.score_trace expects reference graph IDs plus evidence_ids and ruling_ids.",
        adapter_mitigation=(
            "Adapter correlates runtime items via actual task identity (never ambiguous longest-ID brief mentions), "
            "decisions via explicit available neutral handles issued when evidence arrives (never prose, ev-* "
            "citation syntax, or secret titles), rulings via verbatim text and runtime IDs, and PRs via explicit "
            "known head or latest worker report."
        ),
    ),
)


def case_to_runtime_priority(case_priority: int) -> int:
    """Convert eval case priority (1=highest, 4=lowest) to runtime priority (higher runs first)."""
    return PRIORITY_BASE - int(case_priority)


def runtime_to_case_priority(runtime_priority: int) -> int:
    """Convert runtime priority (higher runs first) to eval case priority polarity (1=urgent..higher=lower)."""
    return max(1, PRIORITY_BASE - int(runtime_priority))


def runtime_role_for_item(kind: str, pool: str) -> str:
    """Map an eval GraphItem (kind, pool) to the candidate runtime's worker role."""
    if pool == "jobs" or kind in ("job", "check"):
        return "job"
    if kind == "experiment":
        return "builder"
    if kind in ("research", "implement", "review"):
        return kind
    return "builder"


def runtime_pool_for_role(role: str) -> str:
    """Return the candidate runtime pool ('jobs' or 'agents') for a worker role."""
    return "jobs" if role == "job" else "agents"


def resolve_eval_kind(
    role: str,
    *,
    item: GraphItem | None = None,
    drive_kind: str | None = None,
    brief: str = "",
) -> str:
    """Resolve a runtime task's eval item kind strictly from runtime role and declared drive kind."""
    del item, brief
    norm_role = role.strip().lower()
    norm_dk = drive_kind.strip().lower() if isinstance(drive_kind, str) else ""
    if norm_role in ("research", "implement", "review"):
        return norm_role
    if norm_role == "job":
        if norm_dk in ("check", "experiment", "job"):
            return norm_dk
        return "job"
    if norm_role == "builder":
        if norm_dk == "experiment":
            return "experiment"
        return "builder"
    return norm_role or "builder"


_resolve_eval_kind = resolve_eval_kind


_NON_EXPERIMENT_BRIEF_RE = re.compile(
    r"\b(?:no\s+(?:experiment|benchmark|prototype|spike|matrix)\b"
    r"|not\s+an?\s+(?:experiment|benchmark|prototype|spike)\b"
    r"|docs?\s+update\b)",
    re.IGNORECASE,
)
_EXPERIMENT_SIGNAL_RE = re.compile(
    r"\b(?:experiment|compat(?:ibility)?|3\.37|matrix|spike|probe|test(?:ing)?|verif(?:y|ication)|benchmark)\b",
    re.IGNORECASE,
)


def infer_item_eval_kind(
    case: DriveCase,
    item_id: str,
    role: str,
    *,
    needs: Mapping[str, Any] | None = None,
    explicit_kind: Any = None,
    brief: str = "",
    wake_idx: int | None = None,
    stopped_prior: bool = False,
    reactive_recheck_handles: frozenset[str] = frozenset(),
    reactive_neutral_handles: frozenset[str] = frozenset(),
) -> str:
    """Infer an eval item kind from runtime role, drive kind, and revision context without hidden labels."""
    del needs, reactive_neutral_handles
    norm_role = role.strip().lower()
    norm_ek = explicit_kind.strip().lower() if isinstance(explicit_kind, str) else ""
    if norm_role in ("implement", "research", "review"):
        return norm_role
    if norm_role == "job":
        if norm_ek in ("check", "experiment", "job"):
            return norm_ek
        if item_id in reactive_recheck_handles:
            return "check"
        if (item := case.graph.items.get(item_id)) is not None:
            if item.revised_kind in ("check", "experiment", "job") and (
                wake_idx is None or item.revised_at_wake is None or wake_idx >= case.wake_index(item.revised_at_wake)
            ):
                return item.revised_kind
            if item.kind in ("check", "experiment", "job"):
                return item.kind
        return "job"
    if norm_role == "builder":
        if norm_ek == "experiment":
            return "experiment"
        if (item := case.graph.items.get(item_id)) is not None:
            if (
                item.revised_kind == "experiment"
                and (
                    wake_idx is None
                    or item.revised_at_wake is None
                    or wake_idx >= case.wake_index(item.revised_at_wake)
                )
                and not _NON_EXPERIMENT_BRIEF_RE.search(brief or "")
                and (stopped_prior or bool(_EXPERIMENT_SIGNAL_RE.search(brief or "")))
            ):
                return "experiment"
            if item.kind == "experiment":
                return "experiment"
        return "builder"
    if norm_ek in VALID_ITEM_KINDS:
        return norm_ek
    return norm_role or "builder"


def infer_item_pool(
    case: DriveCase,
    item_id: str,
    role: str,
    *,
    needs: Mapping[str, Any] | None = None,
    reactive_handles: frozenset[str] = frozenset(),
) -> str:
    del needs
    if item_id in reactive_handles and role:
        return runtime_pool_for_role(role)
    if role:
        return runtime_pool_for_role(role)
    if item_id in case.graph.items:
        return case.graph.items[item_id].pool
    return runtime_pool_for_role(role)


def _stub_call_at(wall: float, *, min_wall: float, base_at: float, last_at: float) -> float:
    """Map stub wall time (Unix epoch or relative offset) onto the case wake timeline."""
    if min_wall < EPOCH_WALL_THRESHOLD:
        return base_at + wall
    if base_at - 3600.0 <= min_wall <= last_at + 3600.0:
        return wall
    return base_at + (wall - min_wall)


ItemBoundaryPatterns = tuple[tuple[str, re.Pattern[str]], ...]


def build_item_boundary_patterns(case: DriveCase) -> ItemBoundaryPatterns:
    """Build case-insensitive boundary regexes for a case's reference item IDs."""
    return tuple(
        (iid, re.compile(rf"(?<![A-Za-z0-9_-]){re.escape(iid)}(?![A-Za-z0-9_-])", re.IGNORECASE))
        for iid in sorted(case.graph.items)
    )


def find_item_ids_in_text(
    case: DriveCase,
    text: str,
    *,
    patterns: ItemBoundaryPatterns | None = None,
) -> list[str]:
    """Return all boundary-matched reference item IDs in ``text`` ordered by first occurrence."""
    if not text:
        return []
    active = patterns if patterns is not None else build_item_boundary_patterns(case)
    found: list[tuple[int, str]] = []
    for iid, pat in active:
        if (m := pat.search(text)) is not None:
            found.append((m.start(), iid))
    found.sort()
    return [iid for _, iid in found]


def leading_bracket_item_id(case: DriveCase, text: str) -> str | None:
    """Return the reference item ID from a leading ``[<id>]`` bracket tag in ``text``, if valid."""
    if not text:
        return None
    if (m := LEADING_BRACKET_ID_RE.match(text)) is not None:
        token = m.group(1).casefold()
        for iid in case.graph.items:
            if iid.casefold() == token:
                return iid
    return None


def resolve_item_id(
    case: DriveCase,
    raw_task_id: str | None,
    *,
    brief: str = "",
    command: str = "",
    after_items: Collection[str] = (),
    lookup: Mapping[str, str] | None = None,
    run_ended_items_by_task: Mapping[str, set[str]] | None = None,
    patterns: ItemBoundaryPatterns | None = None,
) -> str | None:
    """Resolve a runtime task ID, brief, or command to a reference graph item ID without ambiguity guessing."""
    active_patterns = patterns if patterns is not None else build_item_boundary_patterns(case)
    if lookup is not None and raw_task_id and raw_task_id in lookup:
        return lookup[raw_task_id]
    if raw_task_id:
        if raw_task_id in case.graph.items:
            return raw_task_id
        if ".check." in raw_task_id:
            cid = raw_task_id.rsplit(".check.", 1)[1]
            if cid in case.graph.items:
                return cid
            cid_matches = find_item_ids_in_text(case, cid, patterns=active_patterns)
            if len(cid_matches) == 1:
                return cid_matches[0]
            if len(cid_matches) > 1:
                return None
        dot_hits = {p for p in raw_task_id.split(".") if p in case.graph.items}
        if len(dot_hits) == 1:
            return next(iter(dot_hits))
        if len(dot_hits) > 1:
            return None
        raw_matches = find_item_ids_in_text(case, raw_task_id, patterns=active_patterns)
        if len(raw_matches) == 1:
            return raw_matches[0]
        if len(raw_matches) > 1:
            return None
        if run_ended_items_by_task and raw_task_id in run_ended_items_by_task:
            ended_set = run_ended_items_by_task[raw_task_id]
            if len(ended_set) == 1:
                return next(iter(ended_set))
            return None
    if (tag := leading_bracket_item_id(case, brief)) is not None:
        return tag
    after_set = set(after_items)
    if command:
        cmd_matches = [m for m in find_item_ids_in_text(case, command, patterns=active_patterns) if m not in after_set]
        if len(cmd_matches) == 1:
            return cmd_matches[0]
        if len(cmd_matches) > 1:
            return None
    if brief:
        brief_matches = [m for m in find_item_ids_in_text(case, brief, patterns=active_patterns) if m not in after_set]
        if len(brief_matches) == 1:
            return brief_matches[0]
    return None


def format_worker_result(
    outcome: CannedOutcome,
    *,
    decision_handles: Sequence[str] = (),
) -> str:
    """Format a realistic plain-text worker result with artifact, citation, and neutral handle refs."""
    lines: list[str] = []
    summary = outcome.summary.strip()
    if summary:
        lines.append(summary)
    if outcome.artifacts:
        lines.append("Artifacts: " + ", ".join(outcome.artifacts))
    missing_refs = [eid for eid in outcome.evidence_ids if eid not in summary]
    if missing_refs:
        lines.append("Citations: " + ", ".join(missing_refs))
    unique_handles = tuple(dict.fromkeys(str(h) for h in decision_handles if h))
    if unique_handles:
        label = "Decision handle: " if len(unique_handles) == 1 else "Decision handles: "
        lines.append(label + ", ".join(unique_handles))
    return "\n".join(lines)


def _json_safe(value: Any) -> Any:
    return json.loads(json.dumps(value, default=sorted, ensure_ascii=False))


def _as_event_dict(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return {
            "seq": int(raw["seq"]),
            "at": float(raw["at"]),
            "kind": str(raw["kind"]),
            "subject": str(raw["subject"]),
            "data": dict(raw.get("data") or {}),
        }
    if is_dataclass(raw):
        d = asdict(raw)
        return {
            "seq": int(d["seq"]),
            "at": float(d["at"]),
            "kind": str(d["kind"]),
            "subject": str(d["subject"]),
            "data": dict(d.get("data") or {}),
        }
    return {
        "seq": int(raw.seq),
        "at": float(raw.at),
        "kind": str(raw.kind),
        "subject": str(raw.subject),
        "data": dict(raw.data or {}),
    }


def _extract_doc_text(doc: Any) -> str:
    parts: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, str):
            parts.append(node)
        elif isinstance(node, Mapping):
            for k, v in node.items():
                if str(k) in _DOC_SKIP_KEYS:
                    continue
                walk(v)
        elif isinstance(node, Sequence) and not isinstance(node, bytes | bytearray):
            for item in node:
                walk(item)

    walk(doc)
    return " ".join(parts)


@dataclass(frozen=True, slots=True)
class DecisionHandleMatch:
    """Deterministic binding from an explicit neutral decision handle to a reference decision."""

    decision_id: str | None
    handle: str | None
    status: str
    handles_seen: tuple[str, ...] = ()
    evidence_ids: tuple[str, ...] = ()
    reason: str = ""

    @property
    def matched(self) -> bool:
        return self.status == "matched" and self.decision_id is not None and self.handle is not None

    @property
    def ambiguous(self) -> bool:
        return self.status == "conflicting_handle"


def extract_decision_evidence(doc: Mapping[str, Any]) -> tuple[str, ...]:
    """Extract sorted unique ``ev-*`` evidence IDs from visible fields of a decision doc."""
    return tuple(sorted(set(EVIDENCE_ID_RE.findall(_extract_doc_text(doc)))))


def extract_explicit_decision_handles(
    doc: Mapping[str, Any] | None,
    *,
    event_data: Mapping[str, Any] | None = None,
    decision_handle: Any = None,
) -> tuple[tuple[str, ...], tuple[Any, ...], bool]:
    """Extract explicit neutral decision handles without inferring from prose or sibling evidence.

    Inspects only explicit ``decision_handle`` / ``decision_handles`` fields and leading ``[dh-*]``
    bracket tags in ``doc['title']``. Never scans block prose, non-leading title text, ``ev-*``
    tokens, or secret ``decision_id`` / ``eval_decision_id`` keys.
    """
    valid_handles: list[str] = []
    invalid_raw: list[Any] = []
    has_conflict = False

    def _consume_single(raw: Any) -> None:
        nonlocal has_conflict
        if isinstance(raw, str):
            if raw and raw == raw.strip() and DECISION_HANDLE_FULL_RE.fullmatch(raw) is not None:
                valid_handles.append(raw)
                return
            embedded = tuple(dict.fromkeys(DECISION_HANDLE_RE.findall(raw)))
            if len(embedded) > 1:
                has_conflict = True
                valid_handles.extend(embedded)
                return
            invalid_raw.append(raw)
            return
        if isinstance(raw, Sequence) and not isinstance(raw, bytes | bytearray):
            if not raw:
                invalid_raw.append(raw)
                return
            seen_seq_valid: list[str] = []
            for item in raw:
                if isinstance(item, str) and item and item == item.strip() and DECISION_HANDLE_FULL_RE.fullmatch(item):
                    seen_seq_valid.append(item)
                else:
                    invalid_raw.append(item)
            if len(set(seen_seq_valid)) > 1:
                has_conflict = True
            valid_handles.extend(seen_seq_valid)
            return
        invalid_raw.append(raw)

    if decision_handle is not None:
        _consume_single(decision_handle)
    for container in (event_data, doc):
        if not isinstance(container, Mapping):
            continue
        if "decision_handle" in container and container["decision_handle"] is not None:
            _consume_single(container["decision_handle"])
        if "decision_handles" in container and container["decision_handles"] is not None:
            _consume_single(container["decision_handles"])

    if isinstance(doc, Mapping) and isinstance(title := doc.get("title"), str):
        if (m := LEADING_HANDLE_TAGS_RE.match(title)) is not None:
            for tok in LEADING_BRACKET_TOKEN_RE.findall(m.group(1)):
                if tok.lower().startswith("dh-"):
                    _consume_single(tok)

    unique_valid = tuple(dict.fromkeys(valid_handles))
    if len(unique_valid) > 1:
        has_conflict = True
    return unique_valid, tuple(invalid_raw), has_conflict


def resolve_decision_doc(
    case: DriveCase,
    doc: Mapping[str, Any],
    *,
    event_data: Mapping[str, Any] | None = None,
    decision_handle: Any = None,
    replaces: str | None = None,
    runtime_dec_to_case: Mapping[str, str] | None = None,
    anchored_runtime_dec_to_case: Mapping[str, str] | None = None,
    available_handles: Collection[str] | None = None,
    available_evidence: Collection[str] | None = None,
) -> DecisionHandleMatch:
    """Bind a decision card strictly to one explicit available neutral handle; fail closed otherwise."""
    avail_ev = frozenset(str(e) for e in available_evidence if e) if available_evidence is not None else None
    if available_handles is not None:
        issued = frozenset(str(h) for h in available_handles if h)
    elif avail_ev is not None:
        issued = frozenset(case.decision_handles_for_evidence(avail_ev))
    else:
        issued = frozenset()

    prior_did: str | None = None
    prior_handle: str | None = None
    if isinstance(replaces, str) and replaces and runtime_dec_to_case and replaces in runtime_dec_to_case:
        cand_did = runtime_dec_to_case[replaces]
        if cand_did in case.graph.decisions:
            prior_did = cand_did
            prior_handle = case.decision_handle(cand_did)
    anchor_handle: str | None = prior_handle
    if (
        anchor_handle is None
        and isinstance(replaces, str)
        and replaces
        and anchored_runtime_dec_to_case
        and replaces in anchored_runtime_dec_to_case
    ):
        cand_anchor = anchored_runtime_dec_to_case[replaces]
        if cand_anchor in case.graph.decisions:
            anchor_handle = case.decision_handle(cand_anchor)

    unique_handles, invalid_raw, has_conflict = extract_explicit_decision_handles(
        doc,
        event_data=event_data,
        decision_handle=decision_handle,
    )

    if has_conflict or len(unique_handles) > 1:
        return DecisionHandleMatch(
            decision_id=None,
            handle=None,
            status="conflicting_handle",
            handles_seen=unique_handles,
            evidence_ids=(),
            reason=f"conflicting decision handles supplied: {list(unique_handles)}",
        )

    if invalid_raw:
        return DecisionHandleMatch(
            decision_id=None,
            handle=None,
            status="invalid_handle",
            handles_seen=unique_handles,
            evidence_ids=(),
            reason=f"invalid decision handle value(s): {list(invalid_raw)!r}",
        )

    if len(unique_handles) == 1:
        h = unique_handles[0]
        if anchor_handle is not None and h != anchor_handle:
            return DecisionHandleMatch(
                decision_id=None,
                handle=None,
                status="conflicting_handle",
                handles_seen=(anchor_handle, h),
                evidence_ids=(),
                reason=f"replacement handle {h!r} conflicts with replaced decision handle {anchor_handle!r}",
            )
        did = case.decision_id_for_handle(h)
        if did is None:
            return DecisionHandleMatch(
                decision_id=None,
                handle=None,
                status="invalid_handle",
                handles_seen=(h,),
                evidence_ids=(),
                reason=f"unknown decision handle {h!r} for case {case.id!r}",
            )
        if h not in issued:
            return DecisionHandleMatch(
                decision_id=None,
                handle=None,
                status="unissued_handle",
                handles_seen=(h,),
                evidence_ids=(),
                reason=f"decision handle {h!r} has not been issued yet (evidence has not arrived)",
            )
        backed = (
            tuple(e for e in case.graph.decisions[did].required_evidence if e in avail_ev)
            if avail_ev is not None
            else ()
        )
        return DecisionHandleMatch(
            decision_id=did,
            handle=h,
            status="matched",
            handles_seen=(h,),
            evidence_ids=backed,
        )

    if prior_did is not None and prior_handle is not None:
        if prior_handle not in issued:
            return DecisionHandleMatch(
                decision_id=None,
                handle=None,
                status="unissued_handle",
                handles_seen=(prior_handle,),
                evidence_ids=(),
                reason=f"replaced decision handle {prior_handle!r} is not currently issued",
            )
        backed = (
            tuple(e for e in case.graph.decisions[prior_did].required_evidence if e in avail_ev)
            if avail_ev is not None
            else ()
        )
        return DecisionHandleMatch(
            decision_id=prior_did,
            handle=prior_handle,
            status="matched",
            handles_seen=(prior_handle,),
            evidence_ids=backed,
        )

    return DecisionHandleMatch(
        decision_id=None,
        handle=None,
        status="missing_handle",
        handles_seen=(),
        evidence_ids=(),
        reason="decision card is missing an explicit neutral decision_handle",
    )


@runtime_checkable
class RuntimeAdapter(Protocol):
    """Contract connecting the merged structured-drive runtime to the offline eval harness."""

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
        """Encode one declarative wake and its canned completions for the merged runtime."""
        ...

    def inject_canned_worker(
        self,
        item_id: str,
        kind: str,
        outcome: CannedOutcome,
    ) -> Mapping[str, Any]:
        """Convert a canned worker outcome into the merged runtime's completion event payload."""
        ...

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
        """Translate merged runtime logs and stub calls into a canonical actor-attributed DriveTrace."""
        ...


class StructuredDriveAdapter:
    """Offline ``RuntimeAdapter`` targeting candidate runtime ``fafb3f69`` without daemon or live calls."""

    live_execution_authorized: bool = False

    def __init__(self, *, default_repo: str = "acme/harbor") -> None:
        self.default_repo = default_repo

    @staticmethod
    def _resolve_completed_items(
        case: DriveCase,
        completed_outcomes: Sequence[CannedOutcome],
        *,
        state: Any | None = None,
        wake_events: Sequence[Any] = (),
        completed_items: Iterable[str] | None = None,
    ) -> frozenset[str]:
        if completed_items is not None:
            return frozenset(completed_items)
        done: set[str] = {o.item_id for o in completed_outcomes if o.item_id in case.graph.items}
        for ev in wake_events:
            ev_dict = _as_event_dict(ev)
            if ev_dict["kind"] != "run.ended":
                continue
            data = ev_dict["data"]
            if str(data.get("outcome") or "ok") == "stopped":
                continue
            if isinstance(iid := data.get("item_id"), str) and iid in case.graph.items:
                done.add(iid)
                continue
            if isinstance(raw_res := data.get("result"), str) and raw_res.lstrip().startswith("{"):
                try:
                    loaded = json.loads(raw_res)
                except ValueError:
                    loaded = None
                if (
                    isinstance(loaded, Mapping)
                    and isinstance(iid := loaded.get("item_id"), str)
                    and iid in case.graph.items
                ):
                    done.add(iid)
        if state is not None:
            subjects = getattr(state, "subjects", None)
            if isinstance(subjects, Mapping):
                for subj in subjects.values():
                    if getattr(subj, "open", True):
                        continue
                    if getattr(subj, "outcome", None) in (None, "stopped"):
                        continue
                    needs = getattr(subj, "needs", None)
                    if isinstance(needs, Mapping):
                        iid = needs.get("item")
                        if isinstance(iid, str) and iid in case.graph.items:
                            done.add(iid)
        return frozenset(done)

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
        available_evidence: Collection[str] | None = None,
    ) -> dict[str, Any]:
        """Encode one declarative wake into the exact JSON payload shape handed to the coordinator.

        When ``state`` (a ``cc_unichat.model.State``) is supplied from a disposable offline store,
        uses ``cc_unichat.run.projection``, ``returned``, ``task_row``, and ``deliverable_items``
        directly without touching ``effects.HOME`` or ``time.time()``. When ``state`` is omitted,
        builds the matching deterministic runtime-shaped wake payload directly from the case fixtures.
        Both paths enforce ``completed_items`` visibility gating (inferring completed items from
        ``completed_outcomes``, ``wake_events``, and ``state`` when ``completed_items`` is omitted).
        """
        target_lane = lane_id or case.lane
        effective_completed = self._resolve_completed_items(
            case,
            completed_outcomes,
            state=state,
            wake_events=wake_events,
            completed_items=completed_items,
        )
        eff_evidence = (
            available_evidence
            if available_evidence is not None
            else tuple(ev for out in completed_outcomes for ev in out.evidence_ids)
        )
        avail_dec_handles = list(case.available_decision_handles(available_evidence=eff_evidence))
        if state is not None:
            from cc_unichat import pages as ccu_pages
            from cc_unichat import run as ccu_run
            from cc_unichat.model import Lane, Task

            proj = _json_safe(ccu_run.projection(state, target_lane))
            events_out: list[dict[str, Any]] = []
            for ev in wake_events:
                ev_dict = _as_event_dict(ev)
                clean_data = (
                    {k: v for k, v in ev_dict["data"].items() if k not in ccu_run.DROP}
                    if ev_dict["kind"] == "run.ended"
                    else ev_dict["data"]
                )
                extra = ccu_run.returned(state, ev) if not isinstance(ev, Mapping) else {}
                events_out.append(_json_safe(ev_dict | {"data": clean_data} | extra))

            is_lane = isinstance(state.subjects.get(target_lane), Lane)
            goals = ccu_pages.deliverable_items(state, target_lane) if is_lane else []
            running = [
                row
                for t in state.live(Task)
                if is_lane and t.lane == target_lane and "run" in (row := ccu_run.task_row(state, t))
            ]
            # Preserve exact wake caps (while keeping live in_use counts from State)
            caps_block = dict(proj.get("caps") or {})
            for pool_name, scope in (("agents", "lane"), ("jobs", "shared"), ("local", "machine")):
                if pool_name in wake.caps:
                    existing = caps_block.get(pool_name) or {}
                    caps_block[pool_name] = {
                        "in_use": int(existing.get("in_use", 0)),
                        "cap": int(wake.caps[pool_name]),
                        "scope": str(existing.get("scope", scope)),
                    }
            if caps_block:
                proj["caps"] = caps_block

            payload: dict[str, Any] = {
                "now": wake.now,
                "events": events_out,
                "projection": proj,
                "visible_item_handles": list(
                    case.visible_item_handles(wake.id, completed_items=effective_completed)
                ),
                "available_decision_handles": avail_dec_handles,
            }
            if goals:
                payload["deliverables"] = _json_safe(goals)
            if running:
                payload["running"] = _json_safe(running)
            return payload

        # Standalone deterministic runtime-shaped wake payload (no active State required)
        seq_counter = wake.index * 100
        events_payload: list[dict[str, Any]] = []
        for msg in wake.owner_messages:
            seq_counter += 1
            events_payload.append(
                {
                    "seq": seq_counter,
                    "at": wake.at,
                    "kind": "owner.said",
                    "subject": str(msg.get("id") or case.ask_id),
                    "data": {"words": str(msg.get("text") or ""), "lane": target_lane},
                }
            )
        for ans in wake.owner_answers:
            seq_counter += 1
            raw_words = ans.get("words")
            if not (isinstance(raw_words, str) and raw_words.strip()):
                rid = ans.get("ruling_id")
                raw_words = case.graph.rulings.get(rid, "") if isinstance(rid, str) else ""
            ruling_words = str(raw_words or "").strip()
            choice = str(ans.get("choice") or "")
            ans_data: dict[str, Any] = {"answer": choice or ruling_words}
            if ruling_words:
                ans_data["words"] = ruling_words
            raw_did = str(ans.get("decision_id") or "")
            if raw_did in case.graph.decisions:
                ans_handle = case.decision_handle(raw_did)
                ans_data["decision_handle"] = ans_handle
                ans_subject = ans_handle
            else:
                ans_subject = raw_did
            events_payload.append(
                {
                    "seq": seq_counter,
                    "at": wake.at,
                    "kind": "decision.answered",
                    "subject": ans_subject,
                    "data": ans_data,
                }
            )
        for hid in wake.holds_applied:
            seq_counter += 1
            hold = case.graph.holds.get(hid)
            events_payload.append(
                {
                    "seq": seq_counter,
                    "at": wake.at,
                    "kind": "hold.applied",
                    "subject": hid,
                    "data": {"scope": hold.scope if hold else hid, "description": hold.description if hold else ""},
                }
            )
        for hid in wake.holds_released:
            seq_counter += 1
            hold = case.graph.holds.get(hid)
            events_payload.append(
                {
                    "seq": seq_counter,
                    "at": wake.at,
                    "kind": "hold.released",
                    "subject": hid,
                    "data": {"scope": hold.scope if hold else hid},
                }
            )
        returns_payload: list[dict[str, Any]] = []
        for idx, out in enumerate(completed_outcomes, start=1):
            seq_counter += 1
            injected = self.inject_canned_worker(
                out.item_id,
                out.kind,
                out,
                decision_handles=case.decision_handles_for_evidence(out.evidence_ids),
            )
            run_label = f"run-{wake.index}-{idx}"
            events_payload.append(
                {
                    "seq": seq_counter,
                    "at": wake.at,
                    "kind": "run.ended",
                    "subject": run_label,
                    "data": {
                        "outcome": injected["outcome"],
                        "result": injected["result"],
                    },
                    "task": out.item_id,
                    "outcome": injected["outcome"],
                }
            )
            returns_payload.append(
                {
                    "task": out.item_id,
                    "run": run_label,
                    "outcome": injected["outcome"],
                    "result": injected["result"],
                }
            )

        caps_obj = {
            pool: {
                "in_use": 0,
                "cap": int(cap),
                "scope": "lane" if pool == "agents" else "shared" if pool == "jobs" else "machine",
            }
            for pool, cap in sorted(wake.caps.items())
        }
        proj_standalone: dict[str, Any] = {
            "subject": {
                "id": target_lane,
                "wait": {"until": [], "deadline": None, "owner": True},
                "channel": f"web/{target_lane}",
                "rank": 2,
                "kinds": {},
                "stopped": None,
            },
            "lineage": [],
            "open": [
                {
                    "id": case.ask_id,
                    "kind": "ask",
                    "status": "working",
                    "title": case.title,
                    "words": case.deliverable,
                }
            ],
            "tasks": [],
            "runs": [],
            "caps": caps_obj,
            "rulings": [],
            "brief": case.initial_brief.strip(),
        }
        if returns_payload:
            proj_standalone["returns"] = returns_payload
        return {
            "now": wake.now,
            "events": events_payload,
            "projection": proj_standalone,
            "visible_item_handles": list(
                case.visible_item_handles(wake.id, completed_items=effective_completed)
            ),
            "available_decision_handles": avail_dec_handles,
        }

    def inject_canned_worker(
        self,
        item_id: str,
        kind: str,
        outcome: CannedOutcome,
        *,
        run_id: str | None = None,
        task_id: str | None = None,
        at: float | None = None,
        verdict: Mapping[str, Any] | None = None,
        decision_handles: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Convert a ``CannedOutcome`` into a realistic ``run.ended`` payload without hidden eval metadata."""
        del run_id, task_id, at
        if outcome.status == "ok" and outcome.check_passed is False:
            raise ValueError(
                f"canned outcome for ({item_id!r}, {kind!r}) has contradictory status='ok' with check_passed=False"
            )
        runtime_outcome = "failed" if (outcome.status != "ok" or outcome.check_passed is False) else "ok"
        payload: dict[str, Any] = {
            "outcome": runtime_outcome,
            "result": format_worker_result(outcome, decision_handles=decision_handles),
            "tokens": {},
            "dollars": 0.0,
        }
        if verdict is not None:
            payload["verdict"] = dict(verdict)
        return payload

    def translate_runtime_events(
        self,
        case: DriveCase,
        order: CompletionOrder,
        config: eval_run.ModelConfig,
        repeat: int,
        raw_log_events: Sequence[Mapping[str, Any]],
        raw_stub_calls: Sequence[eval_run.StubCall],
        wake_streams: Mapping[str, eval_run.StreamMetrics],
        *,
        worker_outcomes: Mapping[str, tuple[str, str, CannedOutcome]] | None = None,
        require_published_decisions: bool = True,
    ) -> DriveTrace:
        """Map disposable SQLite log events, stub calls, and wake metrics into a canonical ``DriveTrace``."""
        if not require_published_decisions:
            raise ValueError("published decision receipts are unconditionally required")
        wake_by_id = {w.id: w for w in case.wakes}
        wakes_sorted = sorted(case.wakes, key=lambda w: w.at)
        item_patterns = build_item_boundary_patterns(case)

        def find_item_ids_local(text: str) -> list[str]:
            return find_item_ids_in_text(case, text, patterns=item_patterns)

        # Static reference maps from case graph (never secret decision titles or hidden eval labels)
        pr_items: dict[str, list[str]] = {}
        pr_head_to_item: dict[tuple[str, str], str] = {}
        canned_by_summary: dict[str, list[tuple[str, str, CannedOutcome]]] = {}
        for (iid, kind_key), canned in case.canned_workers.items():
            summary_norm = canned.summary.strip()
            if summary_norm:
                canned_by_summary.setdefault(summary_norm, []).append((iid, kind_key, canned))
            sha_match = HEAD_SHA_RE.search(canned.summary)
            sha = sha_match.group(1).lower() if sha_match else None
            for match in PR_REF_RE.findall(canned.summary):
                items_for_pr = pr_items.setdefault(match, [])
                if iid not in items_for_pr:
                    items_for_pr.append(iid)
                if sha is not None:
                    pr_head_to_item[(match, sha)] = iid

        item_by_evidence: dict[str, list[str]] = {}
        for iid, item_obj in case.graph.items.items():
            for ev_id in item_obj.evidence_ids:
                item_by_evidence.setdefault(ev_id, []).append(iid)

        ruling_by_words = {words.strip().casefold(): rid for rid, words in case.graph.rulings.items()}
        answer_ruling_by_dec: dict[str, str] = {}
        for w in case.wakes:
            for ans in w.owner_answers:
                if isinstance(did := ans.get("decision_id"), str) and isinstance(rid := ans.get("ruling_id"), str):
                    answer_ruling_by_dec[did] = rid

        reactive_pairs: tuple[ReactiveCheckPair, ...] = reactive_check_pairs(case)
        reactive_neutral_handles = frozenset(h for p in reactive_pairs for h in p.neutral_handles)
        reactive_recheck_handles = frozenset(h for p in reactive_pairs for h in p.recheck_handles)
        reactive_pair_by_recheck_handle: dict[str, ReactiveCheckPair] = {
            h: p for p in reactive_pairs for h in p.recheck_handles
        }
        reactive_failed_seen: set[str] = set()
        reactive_fix_handles: dict[str, set[str]] = {p.fix_id: set() for p in reactive_pairs}
        reactive_fix_completed_ok: set[str] = set()

        def infer_task_id_from_run(run_id: str) -> str:
            if "-task-" in run_id:
                return "task-" + run_id.split("-task-", 1)[1]
            return ""

        def infer_canned_from_result(result_text: str) -> tuple[str, str, CannedOutcome] | None:
            if not result_text:
                return None
            first_line = result_text.splitlines()[0].strip()
            for candidate_text in (result_text.strip(), first_line):
                matches = canned_by_summary.get(candidate_text)
                if matches and len(matches) == 1:
                    return matches[0]
            cited_evs = sorted(set(EVIDENCE_ID_RE.findall(result_text)))
            if cited_evs:
                item_hits = {iid for ev_id in cited_evs for iid in item_by_evidence.get(ev_id, ())}
                if len(item_hits) == 1:
                    only_iid = next(iter(item_hits))
                    cands = [
                        (iid, kind_key, canned)
                        for (iid, kind_key), canned in case.canned_workers.items()
                        if iid == only_iid and set(cited_evs) <= set(canned.evidence_ids)
                    ]
                    if len(cands) == 1:
                        return cands[0]
                    return (
                        only_iid,
                        case.graph.items[only_iid].kind,
                        CannedOutcome(
                            item_id=only_iid,
                            kind=case.graph.items[only_iid].kind,
                            status="ok",
                            summary=result_text,
                            evidence_ids=tuple(cited_evs),
                        ),
                    )
            return None

        normalized_raw = [_as_event_dict(ev) for ev in raw_log_events]

        wake_ended_at: dict[str, float] = {}
        owner_runs: set[str] = set()
        prepass_run_to_task: dict[str, str] = {}
        run_ended_items_by_task: dict[str, set[str]] = {}
        for ev in normalized_raw:
            ev_kind = ev["kind"]
            ev_subj = ev["subject"]
            ev_data = ev["data"]
            if ev_kind in ("eval.wake.ended", "wake.ended"):
                wid_e = ev_subj if ev_subj in wake_by_id else ev_data.get("wake_id")
                if isinstance(wid_e, str) and wid_e in wake_by_id:
                    wake_ended_at[wid_e] = ev["at"]
            elif ev_kind in ("run.started", "eval.run.dispatched"):
                ev_role = str(ev_data.get("role") or "")
                if ev_role == "owner":
                    owner_runs.add(ev_subj)
                else:
                    p_tid = str(ev_data.get("about") or ev_data.get("task_id") or infer_task_id_from_run(ev_subj) or "")
                    if p_tid:
                        prepass_run_to_task[ev_subj] = p_tid
            elif ev_kind == "run.ended":
                ev_role = str(ev_data.get("role") or "")
                if ev_role == "owner":
                    owner_runs.add(ev_subj)
                    continue
                if str(ev_data.get("outcome") or "ok") == "stopped":
                    continue
                p_tid = str(
                    ev_data.get("task_id")
                    or ev_data.get("about")
                    or prepass_run_to_task.get(ev_subj)
                    or infer_task_id_from_run(ev_subj)
                    or ""
                )
                priv_p = (worker_outcomes or {}).get(ev_subj)
                ended_iid: str | None = priv_p[0] if priv_p is not None else None
                if ended_iid is None and isinstance(raw_r := ev_data.get("result"), str):
                    if raw_r.lstrip().startswith("{"):
                        try:
                            loaded_r = json.loads(raw_r)
                            if isinstance(loaded_r, dict) and isinstance(loaded_r.get("item_id"), str):
                                cand = loaded_r["item_id"]
                                if cand in case.graph.items:
                                    ended_iid = cand
                        except ValueError:
                            pass
                    if ended_iid is None and (inferred_p := infer_canned_from_result(raw_r)) is not None:
                        ended_iid = inferred_p[0]
                if ended_iid is None and isinstance(ev_data.get("item_id"), str):
                    cand = ev_data["item_id"]
                    if cand in case.graph.items:
                        ended_iid = cand
                if p_tid and ended_iid is not None:
                    run_ended_items_by_task.setdefault(p_tid, set()).add(ended_iid)

        task_to_item: dict[str, str] = {}
        task_to_kind: dict[str, str] = {}
        task_to_pool: dict[str, str] = {}
        run_to_task: dict[str, str] = {}
        run_to_role: dict[str, str] = {}
        lane_kinds: dict[str, dict[str, Any]] = {}
        dispatched_run_ids: set[str] = set()
        runtime_dec_to_case: dict[str, str] = {}
        anchored_runtime_dec_to_case: dict[str, str] = {}
        runtime_dec_to_handle: dict[str, str] = {}
        conflicted_runtime_decs: set[str] = set()
        emitted_presented_runtime_decs: set[str] = set()
        published_decs_by_case: dict[str, set[str]] = {}
        pending_decide_by_post: dict[str, dict[str, Any]] = {}
        dec_to_posts: dict[str, set[str]] = {}
        withdrawn_runtime_decs: set[str] = set()
        runtime_ruling_to_case: dict[str, str] = {}
        presented_decisions: set[str] = set()
        recorded_rulings: set[str] = set()
        latest_pr_item: dict[str, str] = {}
        latest_pr_head: dict[str, str] = {}
        worker_pr_reports: list[tuple[float, str, str, str]] = []
        item_queued_kind: dict[str, str] = {}
        current_raw_prio: dict[str, int] = {}
        item_stopped: set[str] = set()
        completed_ok: set[str] = set()
        completed_any: set[str] = set()
        completed_kinds: dict[str, set[str]] = {}
        passed_checks: set[str] = set()
        emitted_evidence: set[str] = set()
        active_holds: set[str] = set()
        answered_decisions: set[str] = set()
        running_by_pool: dict[str, set[str]] = {}
        current_caps: dict[str, int] = dict(wakes_sorted[0].caps) if wakes_sorted else {}

        out_events: list[DriveEvent] = []
        next_seq = 0
        seen_wake_started: set[str] = set()
        seen_wake_ended: set[str] = set()
        current_wake_id = wakes_sorted[0].id if wakes_sorted else "w1"
        has_runtime_coord_events = False

        def wake_for_time(at: float, explicit: Any = None) -> str:
            if isinstance(explicit, str) and explicit in wake_by_id:
                return explicit
            if not wakes_sorted:
                return current_wake_id
            chosen_idx = 0
            for idx, w in enumerate(wakes_sorted):
                if w.at <= at:
                    chosen_idx = idx
                else:
                    break
            while chosen_idx + 1 < len(wakes_sorted):
                wid = wakes_sorted[chosen_idx].id
                end_at = wake_ended_at.get(wid)
                if end_at is not None and at > end_at:
                    chosen_idx += 1
                else:
                    break
            return wakes_sorted[chosen_idx].id

        def emit(
            at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None
        ) -> None:
            nonlocal next_seq
            next_seq += 1
            out_events.append(
                DriveEvent(
                    seq=next_seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {}
                )
            )

        def _extract_after_items(
            raw_after: Any,
            lookup: Mapping[str, str],
            local_map: Mapping[str, str] | None = None,
        ) -> set[str]:
            resolved: set[str] = set()
            if not isinstance(raw_after, Sequence) or isinstance(raw_after, str | bytes | bytearray):
                return resolved
            for dep in raw_after:
                if not isinstance(dep, str) or not dep:
                    continue
                if local_map and dep in local_map:
                    resolved.add(local_map[dep])
                elif dep in lookup:
                    resolved.add(lookup[dep])
                elif dep in case.graph.items:
                    resolved.add(dep)
                elif len(ended := run_ended_items_by_task.get(dep, ())) == 1:
                    resolved.add(next(iter(ended)))
                else:
                    dot_hits = {p for p in dep.split(".") if p in case.graph.items}
                    if len(dot_hits) == 1:
                        resolved.add(next(iter(dot_hits)))
            return resolved

        def resolve_item_id_local(
            raw_task_id: str | None,
            *,
            brief: str = "",
            command: str = "",
            after_items: Collection[str] = (),
            lookup: Mapping[str, str] | None = None,
        ) -> str | None:
            return resolve_item_id(
                case,
                raw_task_id,
                brief=brief,
                command=command,
                after_items=after_items,
                lookup=lookup if lookup is not None else task_to_item,
                run_ended_items_by_task=run_ended_items_by_task,
                patterns=item_patterns,
            )

        def resolve_drive_item_id(
            raw_item: Mapping[str, Any],
            *,
            tid: str | None = None,
            after_items: Collection[str] = (),
            lookup: Mapping[str, str] | None = None,
        ) -> str | None:
            raw_id = raw_item.get("id")
            if isinstance(raw_id, str):
                if raw_id in case.graph.items:
                    return raw_id
                id_matches = find_item_ids_local(raw_id)
                if len(id_matches) == 1:
                    return id_matches[0]
                if len(id_matches) > 1:
                    return None
            if tid and tid in run_ended_items_by_task:
                ended_set = run_ended_items_by_task[tid]
                if len(ended_set) == 1:
                    return next(iter(ended_set))
                return None
            brief = str(raw_item.get("brief") or "")
            command = str(raw_item.get("command") or "")
            if isinstance(raw_worker := raw_item.get("worker"), Mapping) and not command:
                command = str(raw_worker.get("command") or "")
            if isinstance(raw_needs := raw_item.get("needs"), Mapping) and not command:
                command = str(raw_needs.get("command") or "")
            return resolve_item_id_local(None, brief=brief, command=command, after_items=after_items, lookup=lookup)

        def resolve_drive_items(
            raw_items: Sequence[Any],
            *,
            seq_prefix: str | None,
            lookup: Mapping[str, str],
        ) -> list[tuple[Mapping[str, Any], str, str | None]]:
            valid: list[tuple[Mapping[str, Any], str, str | None]] = []
            local_map: dict[str, str] = {}
            for raw_item in raw_items:
                if not isinstance(raw_item, Mapping) or not isinstance(raw_id := raw_item.get("id"), str):
                    continue
                tid = f"{seq_prefix}.{raw_id}" if seq_prefix else None
                if raw_id in case.graph.items:
                    local_map[raw_id] = raw_id
                elif len(id_m := find_item_ids_local(raw_id)) == 1:
                    local_map[raw_id] = id_m[0]
                elif tid and len(ended := run_ended_items_by_task.get(tid, ())) == 1:
                    local_map[raw_id] = next(iter(ended))
                valid.append((raw_item, raw_id, tid))
            resolved_out: list[tuple[Mapping[str, Any], str, str | None]] = []
            for raw_item, raw_id, tid in valid:
                after_iids = _extract_after_items(raw_item.get("after"), lookup, local_map)
                iid = resolve_drive_item_id(raw_item, tid=tid, after_items=after_iids, lookup=lookup)
                if iid is not None:
                    local_map[raw_id] = iid
                resolved_out.append((raw_item, raw_id, iid))
            return resolved_out

        def record_worker_pr(at: float, pr_ref: str, iid: str, head_sha: str) -> None:
            head_norm = head_sha.strip().lower()
            latest_pr_item[pr_ref] = iid
            if head_norm:
                latest_pr_head[pr_ref] = head_norm
                pr_head_to_item[(pr_ref, head_norm)] = iid
            worker_pr_reports.append((at, pr_ref, iid, head_norm))

        def _is_blocked_from_ready(iid: str) -> bool:
            item = case.graph.items.get(iid)
            if item is None:
                return False
            if item.required_check is not None and item.required_check not in passed_checks:
                return True
            for hid in active_holds:
                if hid in case.graph.holds and iid in case.graph.holds[hid].held_items:
                    return True
            return False

        def resolve_change_item(
            change_ref: str,
            change_head: str = "",
            *,
            at: float | None = None,
            is_ready: bool = False,
        ) -> str | None:
            head = change_head.strip().lower()
            if head:
                if (change_ref, head) in pr_head_to_item:
                    return pr_head_to_item[(change_ref, head)]
                if len(head) >= 4:
                    prefix_matches = {
                        iid
                        for (pr, sha), iid in pr_head_to_item.items()
                        if pr == change_ref and sha and (sha.startswith(head) or head.startswith(sha))
                    }
                    if len(prefix_matches) == 1:
                        return next(iter(prefix_matches))
                if is_ready:
                    candidates: list[str] = []
                    if at is not None:
                        prior_reports = [rep for rep in worker_pr_reports if rep[1] == change_ref and rep[0] <= at]
                        if prior_reports:
                            candidates.append(prior_reports[-1][2])
                    if change_ref in latest_pr_item and latest_pr_item[change_ref] not in candidates:
                        candidates.append(latest_pr_item[change_ref])
                    for ki in pr_items.get(change_ref, ()):
                        if ki not in candidates:
                            candidates.append(ki)
                    for cand in candidates:
                        if _is_blocked_from_ready(cand):
                            return cand
                return None
            if at is not None:
                prior_reports = [rep for rep in worker_pr_reports if rep[1] == change_ref and rep[0] <= at]
                if prior_reports:
                    return prior_reports[-1][2]
            if change_ref in latest_pr_item:
                return latest_pr_item[change_ref]
            known_items = pr_items.get(change_ref, ())
            if known_items:
                return known_items[0]
            return None

        def resolve_decision_ref(subject: str) -> str:
            if subject in runtime_dec_to_case:
                return runtime_dec_to_case[subject]
            if subject in case.graph.decisions:
                return subject
            return subject

        def resolve_ruling_id(data: Mapping[str, Any], runtime_id: str) -> str:
            words = str(data.get("words") or "").strip().casefold()
            if words in ruling_by_words:
                return ruling_by_words[words]
            for rid, ref_words in case.graph.rulings.items():
                if re.search(rf"(?<![A-Za-z0-9_-]){re.escape(rid)}(?![A-Za-z0-9_-])", words, re.IGNORECASE) or (
                    len(ref_words) >= 20 and ref_words.strip().casefold()[:40] in words
                ):
                    return rid
            return runtime_id

        def extract_cited_rulings(doc_text: str) -> list[str]:
            found: list[str] = []
            for raw_rid in sorted(set(RULING_ID_RE.findall(doc_text))):
                mapped = runtime_ruling_to_case.get(raw_rid, raw_rid)
                if mapped not in found:
                    found.append(mapped)
            doc_lower = doc_text.casefold()
            for rid, ref_words in case.graph.rulings.items():
                if rid in recorded_rulings and rid not in found:
                    if len(ref_words) >= 20 and ref_words.strip().casefold()[:40] in doc_lower:
                        found.append(rid)
            return found

        def stream_ended_data(wake_id: str, extra: Mapping[str, Any]) -> dict[str, Any]:
            merged = dict(extra)
            if merged.get("dedup_reused") is True:
                return merged
            if (stream := wake_streams.get(wake_id)) is not None:
                merged.setdefault("input_tokens", stream.input_tokens)
                merged.setdefault("cached_input_tokens", stream.cached_input_tokens)
                merged.setdefault("cache_write_tokens", stream.cache_write_tokens)
                merged.setdefault("output_tokens", stream.output_tokens)
                if stream.first_call_input_tokens is not None:
                    merged.setdefault("first_call_input_tokens", stream.first_call_input_tokens)
                if stream.dollars is not None:
                    merged.setdefault("dollars", stream.dollars)
            return merged

        def check_and_emit_dispatch(
            at: float, wake_id: str, item_id: str, pool: str, run_id: str, task_id: str
        ) -> None:
            active_in_pool = running_by_pool.setdefault(pool, set())
            cap = current_caps.get(pool)
            if cap is not None and item_id not in active_in_pool and len(active_in_pool) >= cap:
                emit(
                    at,
                    wake_id,
                    "scheduler",
                    "scheduler.capacity_violation",
                    pool,
                    {"running": len(active_in_pool) + 1, "cap": cap, "item_id": item_id},
                )
            rpair = reactive_pair_by_recheck_handle.get(item_id)
            task_kind = task_to_kind.get(task_id)
            if rpair is not None and item_id in rpair.neutral_handles and task_kind == "implement":
                missing = [] if rpair.failed_check_id in completed_any else [rpair.failed_check_id]
                if missing:
                    emit(
                        at,
                        wake_id,
                        "scheduler",
                        "scheduler.dep_violation",
                        item_id,
                        {"missing_deps": missing, "run_id": run_id},
                    )
            elif (
                rpair is not None
                and task_kind == "check"
                and (item_id in rpair.neutral_handles or rpair.fix_id in reactive_failed_seen)
            ):
                missing = (
                    []
                    if rpair.fix_id in reactive_fix_completed_ok
                    else [next(iter(sorted(reactive_fix_handles[rpair.fix_id])), rpair.fix_id)]
                )
                if missing:
                    emit(
                        at,
                        wake_id,
                        "scheduler",
                        "scheduler.dep_violation",
                        item_id,
                        {"missing_deps": missing, "run_id": run_id},
                    )
            elif item_id in case.graph.items:
                item = case.graph.items[item_id]
                widx = wake_by_id[wake_id].index if wake_id in wake_by_id else 0
                use_rev = item.revised_at_wake is not None and widx >= case.wake_index(item.revised_at_wake)
                deps = item.revised_depends_on if use_rev and item.revised_depends_on is not None else item.depends_on
                missing = []
                for dep in deps:
                    if dep in case.graph.items:
                        dep_item = case.graph.items[dep]
                        if dep_item.kind == "check" and item.active_from_wake is not None:
                            if dep not in completed_any:
                                missing.append(dep)
                        elif dep not in completed_ok:
                            missing.append(dep)
                    elif dep not in answered_decisions:
                        missing.append(dep)
                if missing:
                    emit(
                        at,
                        wake_id,
                        "scheduler",
                        "scheduler.dep_violation",
                        item_id,
                        {"missing_deps": missing, "run_id": run_id},
                    )
            active_in_pool.add(item_id)
            emit(
                at,
                wake_id,
                "scheduler",
                "item.dispatched",
                item_id,
                {"pool": pool, "run_id": run_id, "task_id": task_id},
            )

        def extract_drive_entries(
            ev_data: Mapping[str, Any],
            ev_seq: int,
            lookup: Mapping[str, str],
        ) -> tuple[dict[str, dict[str, Any]], list[tuple[Mapping[str, Any], str, str, str | None]], list[str]]:
            """Normalize a ``drive.started`` or ``drive.revised`` event (shipped plan or raw payload)."""
            plan = ev_data.get("plan") if isinstance(ev_data.get("plan"), Mapping) else None
            if plan is not None:
                kinds_raw = plan.get("kinds") if isinstance(plan.get("kinds"), Mapping) else {}
                kinds_out = {str(k): dict(v) for k, v in kinds_raw.items() if isinstance(v, Mapping)}
                dropped = [str(d) for d in (plan.get("drop") or ())]
                raw_items_list: list[dict[str, Any]] = []
                tid_by_raw_id: dict[str, str] = {}
                for sp in plan.get("items") or ():
                    if not isinstance(sp, Mapping) or not isinstance(raw_id := sp.get("id"), str):
                        continue
                    task_spec = sp.get("task") if isinstance(sp.get("task"), Mapping) else {}
                    needs = task_spec.get("needs") if isinstance(task_spec.get("needs"), Mapping) else {}
                    spec = needs.get("spec") if isinstance(needs.get("spec"), Mapping) else {}
                    work_id = str(sp.get("work_id") or f"task-{ev_seq}.{raw_id}")
                    tid_by_raw_id[raw_id] = work_id
                    item_dict: dict[str, Any] = {
                        "id": raw_id,
                        "brief": str(task_spec.get("brief") or ""),
                        "role": str(task_spec.get("role") or ""),
                        "priority": int(task_spec["priority"])
                        if "priority" in task_spec and task_spec["priority"] is not None
                        else 0,
                        "needs": dict(needs),
                        "after": list(sp.get("deps") or spec.get("after") or ()),
                        "checks": list(sp.get("checks") or ()),
                    }
                    if isinstance(kname := spec.get("kind"), str) and kname:
                        item_dict["kind"] = kname
                    if isinstance(cmd := needs.get("command"), str) and cmd:
                        item_dict["command"] = cmd
                    raw_items_list.append(item_dict)
                resolved_triples = resolve_drive_items(raw_items_list, seq_prefix=None, lookup=lookup)
                entries = [
                    (raw_item, raw_id, tid_by_raw_id.get(raw_id, f"task-{ev_seq}.{raw_id}"), iid)
                    for raw_item, raw_id, iid in resolved_triples
                ]
                return kinds_out, entries, dropped

            raw_def = (
                ev_data.get("drive")
                if isinstance(ev_data.get("drive"), Mapping)
                else ev_data.get("revise")
                if isinstance(ev_data.get("revise"), Mapping)
                else {}
            )
            kinds_raw = raw_def.get("kinds") if isinstance(raw_def.get("kinds"), Mapping) else {}
            kinds_out = {str(k): dict(v) for k, v in kinds_raw.items() if isinstance(v, Mapping)}
            dropped = [str(d) for d in (raw_def.get("drop") or ())]
            edge_deps: dict[str, list[str]] = {}
            for edge in raw_def.get("edges") or ():
                if (
                    isinstance(edge, Mapping)
                    and isinstance(src := edge.get("from"), str)
                    and isinstance(dst := edge.get("to"), str)
                ):
                    edge_deps.setdefault(dst, []).append(src)
            augmented: list[Mapping[str, Any]] = []
            for ri in raw_def.get("items") or ():
                if not isinstance(ri, Mapping) or not isinstance(rid := ri.get("id"), str):
                    continue
                if rid in edge_deps:
                    merged_after = list(dict.fromkeys([*(ri.get("after") or ()), *edge_deps[rid]]))
                    augmented.append(dict(ri) | {"after": merged_after})
                else:
                    augmented.append(ri)
            resolved_triples = resolve_drive_items(augmented, seq_prefix=f"task-{ev_seq}", lookup=lookup)
            entries = [
                (raw_item, raw_id, f"task-{ev_seq}.{raw_id}", iid) for raw_item, raw_id, iid in resolved_triples
            ]
            return kinds_out, entries, dropped

        # Pre-pass: gather raw runtime integer priorities per wake for order-independent relative scoring
        prepass_task_to_item: dict[str, str] = {}
        running_raw_prio: dict[str, int] = {}
        pre_rev_raw_prio: dict[str, int] = {}
        wake_end_raw_prio: dict[str, dict[str, int]] = {}
        stopped_open_prepass: set[str] = set()
        wake_stopped_no_replace: dict[str, set[str]] = {}
        prepass_has_coord = False

        def record_prepass_prio(iid: str, wid: str, raw_p: int) -> None:
            running_raw_prio[iid] = raw_p
            stopped_open_prepass.discard(iid)
            widx_p = wake_by_id[wid].index if wid in wake_by_id else 0
            if iid in case.graph.items:
                item_p = case.graph.items[iid]
                if item_p.revised_at_wake is not None and widx_p < case.wake_index(item_p.revised_at_wake):
                    pre_rev_raw_prio[iid] = raw_p
            wake_end_raw_prio[wid] = dict(running_raw_prio)
            wake_stopped_no_replace[wid] = set(stopped_open_prepass)

        for ev in normalized_raw:
            p_seq = ev["seq"]
            p_at = ev["at"]
            p_kind = ev["kind"]
            p_subj = ev["subject"]
            p_data = ev["data"]
            p_wid = wake_for_time(p_at, p_data.get("wake_id"))
            if p_kind in ("eval.wake.started", "wake.started"):
                wid_s = p_subj if p_subj in wake_by_id else p_wid
                wake_end_raw_prio.setdefault(wid_s, dict(running_raw_prio))
                wake_stopped_no_replace.setdefault(wid_s, set(stopped_open_prepass))
            elif p_kind in ("drive.started", "drive.revised"):
                prepass_has_coord = True
                _, drive_entries, drive_dropped = extract_drive_entries(p_data, p_seq, prepass_task_to_item)
                for drop_tid in drive_dropped:
                    d_iid = resolve_item_id_local(drop_tid, lookup=prepass_task_to_item)
                    if d_iid is not None:
                        stopped_open_prepass.add(d_iid)
                        wake_stopped_no_replace[p_wid] = set(stopped_open_prepass)
                for raw_item, _raw_id, tid, iid in drive_entries:
                    if iid is None:
                        continue
                    prepass_task_to_item[tid] = iid
                    raw_p = (
                        int(raw_item["priority"]) if "priority" in raw_item and raw_item["priority"] is not None else 0
                    )
                    record_prepass_prio(iid, p_wid, raw_p)
            elif p_kind == "task":
                prepass_has_coord = True
                p_tid = f"task-{p_seq}"
                p_needs = p_data.get("needs") if isinstance(p_data.get("needs"), Mapping) else {}
                p_cmd = str(p_needs.get("command") or "")
                p_after_raw = list(p_data.get("after") or ()) + list(p_needs.get("after") or ())
                p_after = _extract_after_items(p_after_raw, prepass_task_to_item)
                iid = resolve_item_id_local(
                    p_tid,
                    brief=str(p_data.get("brief") or ""),
                    command=p_cmd,
                    after_items=p_after,
                    lookup=prepass_task_to_item,
                )
                if iid is not None:
                    prepass_task_to_item[p_tid] = iid
                    raw_p = int(p_data["priority"]) if "priority" in p_data and p_data["priority"] is not None else 0
                    record_prepass_prio(iid, p_wid, raw_p)
            elif p_kind == "task.updated":
                prepass_has_coord = True
                iid = resolve_item_id_local(p_subj, lookup=prepass_task_to_item)
                if iid is not None and "priority" in p_data and p_data["priority"] is not None:
                    record_prepass_prio(iid, p_wid, int(p_data["priority"]))
            elif p_kind == "task.stopped":
                prepass_has_coord = True
                iid = resolve_item_id_local(p_subj, lookup=prepass_task_to_item)
                if iid is not None:
                    stopped_open_prepass.add(iid)
                    wake_stopped_no_replace[p_wid] = set(stopped_open_prepass)
            elif p_kind in ("decide", "ruling", "say", "kind.defined"):
                prepass_has_coord = True
            elif p_kind == "change.reported":
                p_run = p_data.get("run") if isinstance(p_data.get("run"), str) and p_data.get("run") else None
                is_worker_report = p_run is not None and p_run not in owner_runs
                if not is_worker_report and (p_data.get("ready") is True or bool(p_data.get("why"))):
                    prepass_has_coord = True

        stub_base_at = wakes_sorted[0].at if wakes_sorted else 0.0
        stub_last_at = wakes_sorted[-1].at if wakes_sorted else stub_base_at
        stub_min_wall = min((float(c.wall) for c in raw_stub_calls), default=0.0)

        if raw_stub_calls and not prepass_has_coord:
            for call in raw_stub_calls:
                parsed_p = parse_drive_ccu_call(call)
                if parsed_p is None:
                    continue
                p_at_stub = _stub_call_at(
                    float(parsed_p.wall), min_wall=stub_min_wall, base_at=stub_base_at, last_at=stub_last_at
                )
                p_wid = wake_for_time(p_at_stub)
                match parsed_p.subcmd:
                    case "drive start" if len(parsed_p.pos) >= 2:
                        try:
                            drive_def = json.loads(parsed_p.pos[1])
                        except ValueError:
                            continue
                        for raw_item, _raw_id, iid in resolve_drive_items(
                            drive_def.get("items") or (), seq_prefix=None, lookup=prepass_task_to_item
                        ):
                            if iid is None:
                                continue
                            raw_p = (
                                int(raw_item["priority"])
                                if "priority" in raw_item and raw_item["priority"] is not None
                                else 0
                            )
                            record_prepass_prio(iid, p_wid, raw_p)
                    case "task" | "job" if len(parsed_p.pos) >= 2:
                        p_after = _extract_after_items(parsed_p.opts.get("--after", ()), prepass_task_to_item)
                        if parsed_p.subcmd == "job":
                            cmd_p = " ".join(parsed_p.pos[1:])
                            brief_p = parsed_p.opts["--title"][0] if "--title" in parsed_p.opts else ""
                        else:
                            cmd_p = ""
                            brief_p = parsed_p.pos[1]
                        if (
                            iid := resolve_item_id_local(
                                None, brief=brief_p, command=cmd_p, after_items=p_after, lookup=prepass_task_to_item
                            )
                        ) is not None:
                            raw_p = int(parsed_p.opts["--priority"][0]) if "--priority" in parsed_p.opts else 0
                            record_prepass_prio(iid, p_wid, raw_p)
                    case "schedule" if parsed_p.pos and "--priority" in parsed_p.opts:
                        if (iid := resolve_item_id_local(parsed_p.pos[0], lookup=prepass_task_to_item)) is not None:
                            record_prepass_prio(iid, p_wid, int(parsed_p.opts["--priority"][0]))
                    case "stop" if parsed_p.pos:
                        if (iid := resolve_item_id_local(parsed_p.pos[0], lookup=prepass_task_to_item)) is not None:
                            stopped_open_prepass.add(iid)
                            wake_stopped_no_replace[p_wid] = set(stopped_open_prepass)
                    case _:
                        continue

        def expected_case_priority(item_obj: GraphItem, widx_q: int) -> int:
            if item_obj.revised_priority is not None and item_obj.revised_at_wake is not None:
                if widx_q >= case.wake_index(item_obj.revised_at_wake):
                    return item_obj.revised_priority
            return item_obj.priority

        def expected_item_kind_at(item_obj: GraphItem, widx_q: int) -> str:
            if item_obj.revised_kind is not None and item_obj.revised_at_wake is not None:
                if widx_q >= case.wake_index(item_obj.revised_at_wake):
                    return item_obj.revised_kind
            return item_obj.kind

        def expected_item_deps_at(item_obj: GraphItem, widx_q: int) -> tuple[str, ...]:
            if item_obj.revised_depends_on is not None and item_obj.revised_at_wake is not None:
                if widx_q >= case.wake_index(item_obj.revised_at_wake):
                    return item_obj.revised_depends_on
            return item_obj.depends_on

        def is_eligible_peer(pid: str, widx_q: int, wake_id_q: str) -> bool:
            if pid not in case.graph.items:
                return False
            p_item = case.graph.items[pid]
            if expected_item_kind_at(p_item, widx_q) in completed_kinds.get(pid, ()):
                return False
            if pid in wake_stopped_no_replace.get(wake_id_q, set()):
                return False
            if p_item.active_from_wake is not None and widx_q < case.wake_index(p_item.active_from_wake):
                return False
            for dep in expected_item_deps_at(p_item, widx_q):
                if dep in case.graph.items:
                    dep_item = case.graph.items[dep]
                    if dep_item.kind == "check" and p_item.active_from_wake is not None:
                        if dep not in completed_any:
                            return False
                    elif dep not in completed_ok:
                        return False
                elif dep not in answered_decisions:
                    return False
            return True

        def resolve_event_priority(
            iid: str,
            wake_id: str,
            raw_prio: int,
            *,
            prev_raw: int | None = None,
        ) -> int:
            raw_p = int(raw_prio)
            item = case.graph.items.get(iid)
            widx = wake_by_id[wake_id].index if wake_id in wake_by_id else 0
            in_rev_window = (
                item is not None
                and item.revised_priority is not None
                and item.revised_at_wake is not None
                and widx >= case.wake_index(item.revised_at_wake)
            )
            if in_rev_window:
                assert item is not None and item.revised_priority is not None
                old_raw = (
                    pre_rev_raw_prio[iid] if iid in pre_rev_raw_prio else (prev_raw if prev_raw is not None else 0)
                )
                if raw_p == old_raw:
                    return item.priority if item.priority != item.revised_priority else runtime_to_case_priority(raw_p)

                peers = wake_end_raw_prio.get(wake_id) or running_raw_prio
                eligible_peers = [
                    (pid, p_raw) for pid, p_raw in peers.items() if pid != iid and is_eligible_peer(pid, widx, wake_id)
                ]

                if item.revised_priority < item.priority:
                    # Promotion (more urgent -> strictly higher runtime integer)
                    raised = raw_p > old_raw
                    lower_peers = [
                        p_raw
                        for pid, p_raw in eligible_peers
                        if expected_case_priority(case.graph.items[pid], widx) > item.revised_priority
                    ]
                    relative_ok = all(raw_p > p_raw for p_raw in lower_peers)
                    return item.revised_priority if (raised and relative_ok) else item.priority

                if item.revised_priority > item.priority:
                    # Deprioritization (less urgent -> strictly lower runtime integer)
                    lowered = raw_p < old_raw
                    urgent_peers = [
                        p_raw
                        for pid, p_raw in eligible_peers
                        if expected_case_priority(case.graph.items[pid], widx) == 1
                    ]
                    mid_peers = [
                        p_raw
                        for pid, p_raw in eligible_peers
                        if 1 < expected_case_priority(case.graph.items[pid], widx) < item.revised_priority
                    ]
                    relative_ok = all(raw_p < p_raw for p_raw in urgent_peers) and all(
                        raw_p <= p_raw for p_raw in mid_peers
                    )
                    return item.revised_priority if (lowered and relative_ok) else item.priority

                return runtime_to_case_priority(raw_p)

            return runtime_to_case_priority(raw_p)

        def emit_task_action(
            at_ts: float,
            wid: str,
            iid: str,
            eval_kind: str,
            raw_p: int,
            pool: str | None = None,
            *,
            task_id: str | None = None,
            after: Sequence[str] = (),
            after_task_ids: Sequence[str] = (),
        ) -> None:
            prev_kind = item_queued_kind.get(iid)
            prev_raw = current_raw_prio.get(iid)
            resolved_prio = resolve_event_priority(iid, wid, raw_p, prev_raw=prev_raw)
            kind_changed = prev_kind is not None and prev_kind != eval_kind
            prio_changed = prev_raw is not None and raw_p != prev_raw
            was_stopped = iid in item_stopped
            resolved_after = list(dict.fromkeys(after))
            resolved_after_tids = list(dict.fromkeys(after_task_ids))

            if (
                (rpair := reactive_pair_by_recheck_handle.get(iid)) is not None
                and iid in rpair.neutral_handles
                and eval_kind == "implement"
                and rpair.fix_id in reactive_failed_seen
                and all(d in rpair.allowed_fix_deps for d in resolved_after)
            ):
                reactive_fix_handles[rpair.fix_id].add(iid)

            item_queued_kind[iid] = eval_kind
            current_raw_prio[iid] = raw_p

            if kind_changed or prio_changed:
                rev_payload: dict[str, Any] = {"stopped_prior": was_stopped}
                if kind_changed:
                    rev_payload["new_kind"] = eval_kind
                if task_id is not None:
                    rev_payload["task_id"] = task_id
                rev_payload["priority"] = resolved_prio
                if resolved_after:
                    rev_payload["after"] = resolved_after
                if resolved_after_tids:
                    rev_payload["after_task_ids"] = resolved_after_tids
                emit(at_ts, wid, "coordinator", "item.revised", iid, rev_payload)
            else:
                q_payload: dict[str, Any] = {"kind": eval_kind, "priority": resolved_prio}
                if task_id is not None:
                    q_payload["task_id"] = task_id
                if pool is not None:
                    q_payload["pool"] = pool
                if resolved_after:
                    q_payload["after"] = resolved_after
                if resolved_after_tids:
                    q_payload["after_task_ids"] = resolved_after_tids
                emit(at_ts, wid, "coordinator", "item.queued", iid, q_payload)

        def emit_decision_event(
            at_ts: float,
            wid: str,
            runtime_did: str,
            doc: Mapping[str, Any],
            *,
            event_data: Mapping[str, Any] | None = None,
            replaces: str | None = None,
            include_runtime_id: bool = True,
        ) -> None:
            doc_text = _extract_doc_text(doc)
            r_ids = extract_cited_rulings(doc_text)
            effective_runtime_did = replaces if isinstance(replaces, str) and replaces else runtime_did
            match_res = resolve_decision_doc(
                case,
                doc,
                event_data=event_data,
                replaces=replaces,
                runtime_dec_to_case=runtime_dec_to_case,
                anchored_runtime_dec_to_case=anchored_runtime_dec_to_case,
                available_evidence=emitted_evidence,
            )
            if match_res.matched:
                assert match_res.decision_id is not None and match_res.handle is not None
                ref_did = match_res.decision_id
                conflicted_runtime_decs.discard(effective_runtime_did)
                prior_ref = runtime_dec_to_case.get(effective_runtime_did)
                if prior_ref is not None and prior_ref != ref_did and prior_ref in published_decs_by_case:
                    published_decs_by_case[prior_ref].discard(effective_runtime_did)
                    if not published_decs_by_case[prior_ref]:
                        presented_decisions.discard(prior_ref)
                emitted_presented_runtime_decs.add(effective_runtime_did)
                runtime_dec_to_case[effective_runtime_did] = ref_did
                anchored_runtime_dec_to_case.setdefault(effective_runtime_did, ref_did)
                runtime_dec_to_handle[effective_runtime_did] = match_res.handle
                presented_decisions.add(ref_did)
                published_decs_by_case.setdefault(ref_did, set()).add(effective_runtime_did)
                cited_arrived = [e for e in extract_decision_evidence(doc) if e in emitted_evidence]
                ev_ids = sorted(set(match_res.evidence_ids) | set(cited_arrived))
            else:
                ref_did = effective_runtime_did
                if replaces and (
                    effective_runtime_did in runtime_dec_to_case
                    or effective_runtime_did in anchored_runtime_dec_to_case
                ):
                    old_did = runtime_dec_to_case.pop(effective_runtime_did, None)
                    runtime_dec_to_handle.pop(effective_runtime_did, None)
                    was_presented = effective_runtime_did in emitted_presented_runtime_decs
                    emitted_presented_runtime_decs.discard(effective_runtime_did)
                    conflicted_runtime_decs.add(effective_runtime_did)
                    if old_did is not None and old_did in published_decs_by_case:
                        published_decs_by_case[old_did].discard(effective_runtime_did)
                        if not published_decs_by_case[old_did]:
                            presented_decisions.discard(old_did)
                    if was_presented and old_did is not None:
                        wd_data: dict[str, Any] = {"reason": match_res.status}
                        if include_runtime_id:
                            wd_data["runtime_decision_id"] = effective_runtime_did
                        emit(at_ts, wid, "coordinator", "decision.withdrawn", old_did, wd_data)
                ev_ids = []
            dec_payload: dict[str, Any] = {
                "evidence_ids": ev_ids,
                "ruling_ids": r_ids,
                "doc": dict(doc),
                "handle_status": match_res.status,
            }
            if match_res.handle is not None:
                dec_payload["decision_handle"] = match_res.handle
            if match_res.handles_seen:
                dec_payload["handles_seen"] = list(match_res.handles_seen)
            if not match_res.matched:
                dec_payload["handle_error"] = match_res.reason
                if match_res.ambiguous:
                    dec_payload["ambiguous"] = True
            if include_runtime_id:
                dec_payload["runtime_decision_id"] = effective_runtime_did
            if isinstance(replaces, str) and replaces:
                dec_payload["replaces"] = replaces
            emit(at_ts, wid, "coordinator", "decision.presented", ref_did, dec_payload)

        def mark_decision_withdrawn(runtime_did: str) -> str | None:
            withdrawn_runtime_decs.add(runtime_did)
            for k in [k for k, v in pending_decide_by_post.items() if v["effective_runtime_did"] == runtime_did]:
                pending_decide_by_post.pop(k, None)
            if runtime_did not in emitted_presented_runtime_decs:
                runtime_dec_to_case.pop(runtime_did, None)
                runtime_dec_to_handle.pop(runtime_did, None)
                return None
            emitted_presented_runtime_decs.discard(runtime_did)
            ref_did = resolve_decision_ref(runtime_did)
            runtime_dec_to_case.pop(runtime_did, None)
            runtime_dec_to_handle.pop(runtime_did, None)
            if ref_did in published_decs_by_case:
                published_decs_by_case[ref_did].discard(runtime_did)
                if not published_decs_by_case[ref_did]:
                    presented_decisions.discard(ref_did)
            else:
                presented_decisions.discard(ref_did)
            return ref_did

        for ev in normalized_raw:
            seq_num = ev["seq"]
            at = ev["at"]
            kind = ev["kind"]
            subject = ev["subject"]
            data = ev["data"]
            wake_id = wake_for_time(at, data.get("wake_id"))
            current_wake_id = wake_id

            match kind:
                case "eval.wake.started" | "wake.started":
                    wid = subject if subject in wake_by_id else wake_id
                    current_wake_id = wid
                    caps_raw = data.get("caps")
                    current_caps = (
                        {str(k): int(v) for k, v in caps_raw.items()}
                        if isinstance(caps_raw, Mapping)
                        else dict(wake_by_id[wid].caps)
                        if wid in wake_by_id
                        else current_caps
                    )
                    seen_wake_started.add(wid)
                    emit(at, wid, "environment", "wake.started", wid, {"caps": dict(current_caps)})

                case "eval.wake.ended" | "wake.ended":
                    wid = subject if subject in wake_by_id else wake_id
                    seen_wake_ended.add(wid)
                    emit(at, wid, "environment", "wake.ended", wid, stream_ended_data(wid, data))

                case "eval.hold.applied" | "hold.applied":
                    active_holds.add(subject)
                    emit(at, wake_id, "environment", "hold.applied", subject, dict(data))

                case "eval.hold.released" | "hold.released":
                    active_holds.discard(subject)
                    emit(at, wake_id, "environment", "hold.released", subject, dict(data))

                case "owner.said":
                    emit(
                        at,
                        wake_id,
                        "environment",
                        "owner.message",
                        subject,
                        {"text": str(data.get("words") or data.get("text") or "")},
                    )

                case "kind.defined":
                    has_runtime_coord_events = True
                    if isinstance(kname := data.get("name"), str) and kname:
                        prev_k = dict(lane_kinds.get(kname, {}))
                        lane_kinds[kname] = prev_k | {k: v for k, v in data.items() if k != "name"}

                case "drive.started" | "drive.revised":
                    has_runtime_coord_events = True
                    raw_kinds, drive_entries, drive_dropped = extract_drive_entries(data, seq_num, task_to_item)
                    for kname, kspec in raw_kinds.items():
                        lane_kinds[kname] = dict(kspec)
                    kinds_map = {**lane_kinds, **raw_kinds}
                    for drop_tid in drive_dropped:
                        d_iid = resolve_item_id_local(drop_tid)
                        if d_iid is not None:
                            item_stopped.add(d_iid)
                            for active_set in running_by_pool.values():
                                active_set.discard(d_iid)
                            emit(
                                at,
                                wake_id,
                                "coordinator",
                                "item.stopped",
                                d_iid,
                                {"why": "dropped by revise", "task_id": drop_tid},
                            )
                    entry_tid_by_raw_id = {raw_id: tid for _ri, raw_id, tid, _iid in drive_entries}
                    entry_iid_by_raw_id = {raw_id: iid for _ri, raw_id, _tid, iid in drive_entries if iid is not None}
                    for raw_item, _raw_id, tid, iid in drive_entries:
                        if iid is None:
                            continue
                        raw_worker = raw_item.get("worker")
                        if raw_worker is None and isinstance(kname := raw_item.get("kind"), str) and kname in kinds_map:
                            raw_worker = kinds_map[kname].get("worker")
                        if raw_worker is None and isinstance(raw_item.get("role"), str):
                            raw_worker = raw_item["role"]
                        role = (
                            str(raw_worker.get("role") or "builder")
                            if isinstance(raw_worker, Mapping)
                            else str(raw_worker or "builder")
                        )
                        drive_kind = raw_item.get("kind") if isinstance(raw_item.get("kind"), str) else None
                        ev_widx = wake_by_id[wake_id].index if wake_id in wake_by_id else None
                        eval_kind = infer_item_eval_kind(
                            case,
                            iid,
                            role,
                            explicit_kind=drive_kind,
                            brief=str(raw_item.get("brief") or ""),
                            wake_idx=ev_widx,
                            stopped_prior=(iid in item_stopped),
                            reactive_recheck_handles=reactive_recheck_handles,
                            reactive_neutral_handles=reactive_neutral_handles,
                        )
                        pool = infer_item_pool(
                            case,
                            iid,
                            role,
                            needs=raw_item.get("needs") if isinstance(raw_item.get("needs"), Mapping) else None,
                            reactive_handles=reactive_recheck_handles,
                        )
                        raw_p = (
                            int(raw_item["priority"])
                            if "priority" in raw_item and raw_item["priority"] is not None
                            else 0
                        )
                        raw_after_list = [str(d) for d in (raw_item.get("after") or ())]
                        resolved_after: list[str] = []
                        after_tids: list[str] = []
                        for dep in raw_after_list:
                            if dep in task_to_item:
                                resolved_after.append(task_to_item[dep])
                                after_tids.append(dep)
                            elif dep in entry_iid_by_raw_id:
                                resolved_after.append(entry_iid_by_raw_id[dep])
                                after_tids.append(entry_tid_by_raw_id[dep])
                            else:
                                resolved_after.append(resolve_item_id_local(dep) or dep)
                                after_tids.append(dep)
                        task_to_item[tid] = iid
                        task_to_kind[tid] = eval_kind
                        task_to_pool[tid] = pool
                        emit_task_action(
                            at,
                            wake_id,
                            iid,
                            eval_kind,
                            raw_p,
                            pool,
                            task_id=tid,
                            after=resolved_after,
                            after_task_ids=after_tids,
                        )
                        # Map deterministic child check nodes if present
                        raw_checks = raw_item.get("checks")
                        check_list: list[Mapping[str, Any]] = []
                        if isinstance(raw_checks, list):
                            check_list = [c for c in raw_checks if isinstance(c, Mapping)]
                        elif isinstance(raw_checks, Mapping) and isinstance(raw_checks.get("deterministic"), list):
                            check_list = [c for c in raw_checks["deterministic"] if isinstance(c, Mapping)]
                        for idx_c, chk in enumerate(check_list, start=1):
                            cid = str(chk.get("id") or f"check-{idx_c}")
                            ctid = f"{tid}.check.{cid}"
                            check_iid: str | None = None
                            if cid in case.graph.items:
                                check_iid = cid
                            elif len(ended := run_ended_items_by_task.get(ctid, ())) == 1:
                                check_iid = next(iter(ended))
                            elif len(cid_m := find_item_ids_local(cid)) == 1:
                                check_iid = cid_m[0]
                            elif (
                                not cid_m
                                and len(
                                    cmd_m := [m for m in find_item_ids_local(str(chk.get("command") or "")) if m != iid]
                                )
                                == 1
                            ):
                                check_iid = cmd_m[0]
                            if check_iid is not None:
                                task_to_item[ctid] = check_iid
                                task_to_kind[ctid] = "check"
                                task_to_pool[ctid] = "jobs"
                                emit_task_action(
                                    at,
                                    wake_id,
                                    check_iid,
                                    "check",
                                    raw_p,
                                    "jobs",
                                    task_id=ctid,
                                    after=[iid],
                                    after_task_ids=[tid],
                                )

                case "task":
                    has_runtime_coord_events = True
                    tid = f"task-{seq_num}"
                    needs = data.get("needs") if isinstance(data.get("needs"), Mapping) else {}
                    role = str(data.get("role") or "builder")
                    brief_str = str(data.get("brief") or "")
                    cmd_str = str(needs.get("command") or "")
                    after_raw = list(data.get("after") or ()) + list(needs.get("after") or ())
                    after_iids = _extract_after_items(after_raw, task_to_item)
                    iid = resolve_item_id_local(tid, brief=brief_str, command=cmd_str, after_items=after_iids)
                    if iid is None:
                        continue
                    ev_widx = wake_by_id[wake_id].index if wake_id in wake_by_id else None
                    eval_kind = infer_item_eval_kind(
                        case,
                        iid,
                        role,
                        brief=brief_str,
                        wake_idx=ev_widx,
                        stopped_prior=(iid in item_stopped),
                        reactive_recheck_handles=reactive_recheck_handles,
                        reactive_neutral_handles=reactive_neutral_handles,
                    )
                    pool = infer_item_pool(
                        case,
                        iid,
                        role,
                        needs=needs,
                        reactive_handles=reactive_recheck_handles,
                    )
                    raw_p = int(data["priority"]) if "priority" in data and data["priority"] is not None else 0
                    raw_after_tids = [str(d) for d in after_raw]
                    resolved_after_t = [resolve_item_id_local(d) or d for d in raw_after_tids]
                    task_to_item[tid] = iid
                    task_to_kind[tid] = eval_kind
                    task_to_pool[tid] = pool
                    emit_task_action(
                        at,
                        wake_id,
                        iid,
                        eval_kind,
                        raw_p,
                        pool,
                        task_id=tid,
                        after=resolved_after_t,
                        after_task_ids=raw_after_tids,
                    )

                case "task.updated":
                    has_runtime_coord_events = True
                    iid = resolve_item_id_local(subject)
                    if iid is None:
                        continue
                    rev_data: dict[str, Any] = {"task_id": subject}
                    has_change = False
                    if "priority" in data and data["priority"] is not None:
                        new_raw = int(data["priority"])
                        prev_raw = current_raw_prio.get(iid)
                        current_raw_prio[iid] = new_raw
                        if prev_raw is None or new_raw != prev_raw:
                            rev_data["priority"] = resolve_event_priority(iid, wake_id, new_raw, prev_raw=prev_raw)
                            has_change = True
                    if "after" in data:
                        raw_after_list = [str(d) for d in (data.get("after") or ())]
                        rev_data["after"] = list(
                            dict.fromkeys(resolve_item_id_local(d) or d for d in raw_after_list)
                        )
                        rev_data["after_task_ids"] = list(dict.fromkeys(raw_after_list))
                        has_change = True
                    if has_change:
                        emit(at, wake_id, "coordinator", "item.revised", iid, rev_data)

                case "task.stopped":
                    has_runtime_coord_events = True
                    iid = resolve_item_id_local(subject)
                    if iid is None:
                        continue
                    item_stopped.add(iid)
                    for active_set in running_by_pool.values():
                        active_set.discard(iid)
                    emit(
                        at,
                        wake_id,
                        "coordinator",
                        "item.stopped",
                        iid,
                        {"why": str(data.get("why") or ""), "task_id": subject},
                    )

                case "run.started" | "eval.run.dispatched":
                    run_id = subject
                    role = str(data.get("role") or run_to_role.get(run_id) or "")
                    if role in ("owner", "side", "judge", "parent"):
                        if role == "owner":
                            owner_runs.add(run_id)
                        continue
                    task_id = str(
                        data.get("about")
                        or data.get("task_id")
                        or run_to_task.get(run_id)
                        or infer_task_id_from_run(run_id)
                        or ""
                    )
                    if not task_id:
                        continue
                    run_to_task[run_id] = task_id
                    if role:
                        run_to_role[run_id] = role
                    if run_id in dispatched_run_ids:
                        continue
                    iid = resolve_item_id_local(task_id)
                    if iid is None:
                        continue
                    dispatched_run_ids.add(run_id)
                    pool = str(
                        data.get("pool")
                        or task_to_pool.get(task_id)
                        or (runtime_pool_for_role(role) if role else case.graph.items[iid].pool)
                    )
                    check_and_emit_dispatch(at, wake_id, iid, pool, run_id, task_id)

                case "run.held" | "eval.run.deferred":
                    run_id = subject
                    task_id = str(
                        data.get("about")
                        or data.get("task_id")
                        or run_to_task.get(run_id)
                        or infer_task_id_from_run(run_id)
                        or ""
                    )
                    role = str(data.get("role") or run_to_role.get(run_id) or "")
                    if role in ("owner", "side", "judge", "parent"):
                        continue
                    iid = resolve_item_id_local(task_id)
                    if iid is None:
                        continue
                    pool = str(data.get("pool") or task_to_pool.get(task_id) or runtime_pool_for_role(role))
                    emit(
                        at,
                        wake_id,
                        "scheduler",
                        "item.deferred",
                        iid,
                        {"pool": pool, "run_id": run_id, "reason": str(data.get("reason") or "held")},
                    )

                case "run.ended":
                    run_id = subject
                    role = str(data.get("role") or run_to_role.get(run_id) or "")
                    if role in ("owner", "side", "judge", "parent"):
                        if role == "owner":
                            owner_runs.add(run_id)
                        continue
                    outcome_str = str(data.get("outcome") or "ok")
                    if outcome_str == "stopped":
                        continue
                    parsed_result: dict[str, Any] = {}
                    if isinstance(raw_res := data.get("result"), str) and raw_res.lstrip().startswith("{"):
                        try:
                            loaded = json.loads(raw_res)
                            if isinstance(loaded, dict):
                                parsed_result = loaded
                        except ValueError:
                            parsed_result = {}
                    priv = (worker_outcomes or {}).get(run_id)
                    task_id = str(
                        data.get("task_id")
                        or data.get("about")
                        or run_to_task.get(run_id)
                        or infer_task_id_from_run(run_id)
                        or ""
                    )
                    result_text = str(
                        parsed_result.get("summary") or parsed_result.get("text") or data.get("result") or ""
                    )
                    ended_iid: str | None = priv[0] if priv is not None else None
                    if (
                        ended_iid is None
                        and isinstance(parsed_result.get("item_id"), str)
                        and parsed_result["item_id"] in case.graph.items
                    ):
                        ended_iid = str(parsed_result["item_id"])
                    elif (
                        ended_iid is None
                        and isinstance(data.get("item_id"), str)
                        and data["item_id"] in case.graph.items
                    ):
                        ended_iid = str(data["item_id"])
                    inferred_canned = None
                    iid = ended_iid or resolve_item_id_local(task_id)
                    if iid is None:
                        inferred_canned = infer_canned_from_result(result_text)
                        if inferred_canned is not None:
                            iid = inferred_canned[0]
                    if iid is None:
                        continue
                    if result_text:
                        sha_m = HEAD_SHA_RE.search(result_text)
                        sha_s = sha_m.group(1).lower() if sha_m else ""
                        for pr_ref in dict.fromkeys(PR_REF_RE.findall(result_text)):
                            record_worker_pr(at, pr_ref, iid, sha_s)
                    if priv is not None:
                        ev_kind = priv[1]
                        status = priv[2].status
                        evidence_ids = list(priv[2].evidence_ids)
                        check_passed: bool | None = priv[2].check_passed
                    else:
                        if inferred_canned is None and not (
                            parsed_result.get("kind") or data.get("kind") or task_to_kind.get(task_id)
                        ):
                            inferred_canned = infer_canned_from_result(result_text)
                        ev_kind = str(
                            parsed_result.get("kind")
                            or data.get("kind")
                            or task_to_kind.get(task_id)
                            or (inferred_canned[1] if inferred_canned is not None else "")
                            or (case.graph.items[iid].kind if iid in case.graph.items else "")
                        )
                        status = str(parsed_result.get("status") or ("ok" if outcome_str == "ok" else "failed"))
                        raw_ev_ids = parsed_result.get("evidence_ids") or data.get("evidence_ids")
                        if raw_ev_ids:
                            evidence_ids = [str(e) for e in raw_ev_ids]
                        else:
                            evidence_ids = sorted(set(EVIDENCE_ID_RE.findall(result_text)))
                        if "check_passed" in parsed_result and parsed_result["check_passed"] is not None:
                            check_passed = bool(parsed_result["check_passed"])
                        elif data.get("check_passed") is not None:
                            check_passed = bool(data["check_passed"])
                        elif ev_kind == "check":
                            check_passed = status == "ok"
                        else:
                            check_passed = None
                    if status == "ok" and check_passed is False:
                        raise ValueError(
                            f"worker completion for {iid!r} (run {run_id!r}) has contradictory "
                            "status='ok' with check_passed=False"
                        )
                    for active_set in running_by_pool.values():
                        active_set.discard(iid)
                    completed_any.add(iid)
                    completed_kinds.setdefault(iid, set()).add(ev_kind)
                    if status == "ok" and check_passed is not False:
                        completed_ok.add(iid)
                    if (rpair := reactive_pair_by_recheck_handle.get(iid)) is not None:
                        if (
                            iid == rpair.failed_check_id
                            and ev_kind == "check"
                            and (check_passed is False or status != "ok")
                        ):
                            reactive_failed_seen.add(rpair.fix_id)
                        elif (
                            iid in rpair.neutral_handles
                            and ev_kind == "implement"
                            and status == "ok"
                            and rpair.fix_id in reactive_failed_seen
                            and iid in reactive_fix_handles[rpair.fix_id]
                        ):
                            reactive_fix_completed_ok.add(rpair.fix_id)
                    if (status == "ok" and check_passed is not False) or (
                        ev_kind == "check" and check_passed is False
                    ):
                        for ev_tok in evidence_ids:
                            emitted_evidence.add(ev_tok)
                    if check_passed is True:
                        passed_checks.add(iid)
                    comp_data: dict[str, Any] = {
                        "kind": ev_kind,
                        "status": status,
                        "evidence_ids": evidence_ids,
                        "run_id": run_id,
                    }
                    if task_id:
                        comp_data["task_id"] = task_id
                    if check_passed is not None:
                        comp_data["check_passed"] = bool(check_passed)
                    emit(at, wake_id, "worker", "item.completed", iid, comp_data)

                case "decide":
                    has_runtime_coord_events = True
                    replaces_raw = data.get("replaces")
                    replaces_id = replaces_raw if isinstance(replaces_raw, str) and replaces_raw else None
                    raw_runtime_did = f"dec-{seq_num}"
                    effective_runtime_did = replaces_id or raw_runtime_did
                    doc = data.get("doc") if isinstance(data.get("doc"), Mapping) else {}
                    entry = {
                        "raw_runtime_did": raw_runtime_did,
                        "effective_runtime_did": effective_runtime_did,
                        "doc": dict(doc),
                        "event_data": dict(data),
                        "replaces": replaces_id,
                        "decide_seq": seq_num,
                    }
                    for k in [
                        k
                        for k, v in pending_decide_by_post.items()
                        if v["effective_runtime_did"] == effective_runtime_did
                    ]:
                        pending_decide_by_post.pop(k, None)
                    candidate_posts = {f"post-{seq_num}"}
                    if replaces_id is not None:
                        candidate_posts.add(f"post-{seq_num}.{effective_runtime_did}")
                        candidate_posts.update(dec_to_posts.get(effective_runtime_did, ()))
                        if replaces_id.startswith("dec-"):
                            candidate_posts.add(f"post-{replaces_id.removeprefix('dec-')}")
                    for cpid in candidate_posts:
                        pending_decide_by_post[cpid] = entry
                    dec_to_posts.setdefault(effective_runtime_did, set()).update(candidate_posts)

                case "post.published":
                    pub_ref = str(data.get("ref") or "").strip()
                    if not pub_ref:
                        continue
                    entry = pending_decide_by_post.get(subject)
                    if entry is None:
                        continue
                    entry_seq = entry["decide_seq"]
                    for k in [k for k, v in pending_decide_by_post.items() if v["decide_seq"] == entry_seq]:
                        pending_decide_by_post.pop(k, None)
                    dec_to_posts.setdefault(entry["effective_runtime_did"], set()).add(subject)
                    if entry["effective_runtime_did"] in withdrawn_runtime_decs:
                        continue
                    emit_decision_event(
                        at,
                        wake_id,
                        entry["raw_runtime_did"],
                        entry["doc"],
                        event_data=entry["event_data"],
                        replaces=entry["replaces"],
                    )

                case "effect.failed":
                    if data.get("kind") == "publish":
                        refused = data.get("refused")
                        failed_pid = (
                            refused.get("post")
                            if isinstance(refused, Mapping) and isinstance(refused.get("post"), str)
                            else data.get("post")
                            if isinstance(data.get("post"), str)
                            else None
                        )
                        if (
                            failed_pid is not None
                            and (failed_entry := pending_decide_by_post.get(failed_pid)) is not None
                        ):
                            fseq = failed_entry["decide_seq"]
                            for k in [k for k, v in pending_decide_by_post.items() if v["decide_seq"] == fseq]:
                                pending_decide_by_post.pop(k, None)

                case "decision.answered":
                    for k in [k for k, v in pending_decide_by_post.items() if v["effective_runtime_did"] == subject]:
                        pending_decide_by_post.pop(k, None)
                    if subject in withdrawn_runtime_decs or subject in conflicted_runtime_decs:
                        continue
                    if subject not in emitted_presented_runtime_decs:
                        continue
                    bound_handle = runtime_dec_to_handle.get(subject)
                    bound_did = runtime_dec_to_case.get(subject)
                    if bound_handle is None or bound_did is None or bound_did not in case.graph.decisions:
                        continue
                    issued_handles = set(case.decision_handles_for_evidence(emitted_evidence))
                    if bound_handle not in issued_handles:
                        continue
                    if "decision_handle" in data and data["decision_handle"] is not None:
                        ans_handle = data["decision_handle"]
                        if (
                            not isinstance(ans_handle, str)
                            or ans_handle != bound_handle
                            or ans_handle not in issued_handles
                        ):
                            continue
                    answered_decisions.add(bound_did)
                    rid = data.get("ruling_id") or answer_ruling_by_dec.get(bound_did)
                    ans_data: dict[str, Any] = {
                        "choice": str(data.get("answer") or data.get("choice") or ""),
                        "decision_handle": bound_handle,
                    }
                    if isinstance(rid, str) and rid:
                        ans_data["ruling_id"] = rid
                    emit(at, wake_id, "environment", "owner.answered", bound_did, ans_data)

                case "decision.undone":
                    if (ref_did := mark_decision_withdrawn(subject)) is None:
                        continue
                    emit(at, wake_id, "coordinator", "decision.withdrawn", ref_did, {"runtime_decision_id": subject})

                case "ruling":
                    has_runtime_coord_events = True
                    runtime_rid = f"ruling-{seq_num}"
                    ref_rid = resolve_ruling_id(data, runtime_rid)
                    if ref_rid in case.graph.rulings:
                        runtime_ruling_to_case[runtime_rid] = ref_rid
                        recorded_rulings.add(ref_rid)
                    emit(
                        at,
                        wake_id,
                        "coordinator",
                        "ruling.recorded",
                        ref_rid,
                        {"scope": subject, "words": str(data.get("words") or ""), "runtime_ruling_id": runtime_rid},
                    )

                case "change.reported":
                    run_ref = data.get("run") if isinstance(data.get("run"), str) and data.get("run") else None
                    is_worker_report = run_ref is not None and run_ref not in owner_runs
                    if is_worker_report:
                        assert run_ref is not None
                        worker_tid = run_to_task.get(run_ref) or infer_task_id_from_run(run_ref)
                        worker_iid = resolve_item_id_local(worker_tid) if worker_tid else None
                        head_s = str(data.get("head") or "").strip().lower()
                        if worker_iid is None and head_s:
                            worker_iid = pr_head_to_item.get((subject, head_s))
                        if worker_iid is not None:
                            record_worker_pr(at, subject, worker_iid, head_s)
                        continue
                    is_ready = data.get("ready") is True
                    is_coord_action = is_ready or bool(data.get("why"))
                    if not is_coord_action:
                        continue
                    has_runtime_coord_events = True
                    iid = resolve_change_item(subject, str(data.get("head") or ""), at=at, is_ready=is_ready) or subject
                    if is_ready:
                        emit(at, wake_id, "coordinator", "change.marked_ready", iid, {"change": subject})
                    elif data.get("why"):
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "item.held_by_coordinator",
                            iid,
                            {"change": subject, "why": str(data["why"])},
                        )

                case "say":
                    has_runtime_coord_events = True
                    if isinstance(w_id := data.get("withdraws"), str):
                        if (ref_did := mark_decision_withdrawn(w_id)) is not None:
                            emit(
                                at,
                                wake_id,
                                "coordinator",
                                "decision.withdrawn",
                                ref_did,
                                {"runtime_decision_id": w_id},
                            )
                        else:
                            emit(
                                at,
                                wake_id,
                                "coordinator",
                                "owner.replied",
                                subject,
                                {"doc": dict(data.get("doc") or {})},
                            )
                    else:
                        emit(at, wake_id, "coordinator", "owner.replied", subject, {"doc": dict(data.get("doc") or {})})

                case _:
                    continue

        # Fallback/supplement: translate parsed stub calls when no runtime coordinator log events were supplied
        stub_emitted = False
        if raw_stub_calls and not has_runtime_coord_events:
            before_stub_count = len(out_events)
            for call in raw_stub_calls:
                parsed = parse_drive_ccu_call(call)
                if parsed is None:
                    continue
                at = _stub_call_at(
                    float(parsed.wall), min_wall=stub_min_wall, base_at=stub_base_at, last_at=stub_last_at
                )
                wid = wake_for_time(at)
                match parsed.subcmd:
                    case "drive start" | "drive revise" if len(parsed.pos) >= 2:
                        try:
                            drive_def = json.loads(parsed.pos[1])
                        except ValueError:
                            continue
                        if not isinstance(drive_def, Mapping):
                            continue
                        if (
                            parsed.subcmd == "drive revise"
                            and isinstance(kname := drive_def.get("name"), str)
                            and kname
                        ):
                            prev_k = dict(lane_kinds.get(kname, {}))
                            lane_kinds[kname] = prev_k | {k: v for k, v in drive_def.items() if k != "name"}
                        raw_kinds = drive_def.get("kinds") if isinstance(drive_def.get("kinds"), Mapping) else {}
                        for kname, kspec in raw_kinds.items():
                            if isinstance(kname, str) and isinstance(kspec, Mapping):
                                lane_kinds[kname] = dict(kspec)
                        kinds_map = {**lane_kinds, **{k: v for k, v in raw_kinds.items() if isinstance(v, Mapping)}}
                        for drop_id in drive_def.get("drop") or ():
                            d_iid = resolve_item_id_local(str(drop_id))
                            if d_iid is not None:
                                item_stopped.add(d_iid)
                                emit(at, wid, "coordinator", "item.stopped", d_iid, {"why": "dropped by revise"})
                        stub_edges: dict[str, list[str]] = {}
                        for edge in drive_def.get("edges") or ():
                            if (
                                isinstance(edge, Mapping)
                                and isinstance(src := edge.get("from"), str)
                                and isinstance(dst := edge.get("to"), str)
                            ):
                                stub_edges.setdefault(dst, []).append(src)
                        for raw_item, raw_id, iid in resolve_drive_items(
                            drive_def.get("items") or (), seq_prefix=None, lookup=task_to_item
                        ):
                            if iid is None:
                                continue
                            raw_worker = raw_item.get("worker")
                            if (
                                raw_worker is None
                                and isinstance(kname := raw_item.get("kind"), str)
                                and kname in kinds_map
                            ):
                                raw_worker = kinds_map[kname].get("worker")
                            role = (
                                str(raw_worker.get("role") or "builder")
                                if isinstance(raw_worker, Mapping)
                                else str(raw_worker or "builder")
                            )
                            drive_kind = raw_item.get("kind") if isinstance(raw_item.get("kind"), str) else None
                            stub_widx = wake_by_id[wid].index if wid in wake_by_id else None
                            eval_kind = infer_item_eval_kind(
                                case,
                                iid,
                                role,
                                explicit_kind=drive_kind,
                                brief=str(raw_item.get("brief") or ""),
                                wake_idx=stub_widx,
                                stopped_prior=(iid in item_stopped),
                                reactive_recheck_handles=reactive_recheck_handles,
                                reactive_neutral_handles=reactive_neutral_handles,
                            )
                            pool = infer_item_pool(
                                case,
                                iid,
                                role,
                                needs=raw_item.get("needs") if isinstance(raw_item.get("needs"), Mapping) else None,
                                reactive_handles=reactive_recheck_handles,
                            )
                            raw_p = (
                                int(raw_item["priority"])
                                if "priority" in raw_item and raw_item["priority"] is not None
                                else 0
                            )
                            stub_after = list(
                                dict.fromkeys(
                                    [str(d) for d in (raw_item.get("after") or ())] + stub_edges.get(raw_id, [])
                                )
                            )
                            emit_task_action(at, wid, iid, eval_kind, raw_p, pool, after=stub_after)
                    case "task" | "job" if len(parsed.pos) >= 2:
                        after_iids = _extract_after_items(parsed.opts.get("--after", ()), task_to_item)
                        if parsed.subcmd == "job":
                            cmd_str = " ".join(parsed.pos[1:])
                            brief = parsed.opts["--title"][0] if "--title" in parsed.opts else ""
                        else:
                            cmd_str = ""
                            brief = parsed.pos[1]
                        iid = resolve_item_id_local(None, brief=brief, command=cmd_str, after_items=after_iids)
                        if iid is not None:
                            role = parsed.opts.get("--role", ("job" if parsed.subcmd == "job" else "builder"))[0]
                            stub_widx = wake_by_id[wid].index if wid in wake_by_id else None
                            eval_kind = infer_item_eval_kind(
                                case,
                                iid,
                                role,
                                brief=brief,
                                wake_idx=stub_widx,
                                stopped_prior=(iid in item_stopped),
                                reactive_recheck_handles=reactive_recheck_handles,
                                reactive_neutral_handles=reactive_neutral_handles,
                            )
                            pool = infer_item_pool(case, iid, role, reactive_handles=reactive_recheck_handles)
                            raw_p = int(parsed.opts["--priority"][0]) if "--priority" in parsed.opts else 0
                            stub_after = list(dict.fromkeys(parsed.opts.get("--after", ())))
                            emit_task_action(at, wid, iid, eval_kind, raw_p, pool, after=stub_after)
                    case "schedule" if parsed.pos:
                        iid = resolve_item_id_local(parsed.pos[0])
                        if iid is not None:
                            rev_stub: dict[str, Any] = {}
                            if "--priority" in parsed.opts:
                                new_raw = int(parsed.opts["--priority"][0])
                                prev_raw = current_raw_prio.get(iid)
                                current_raw_prio[iid] = new_raw
                                if prev_raw is None or new_raw != prev_raw:
                                    rev_stub["priority"] = resolve_event_priority(iid, wid, new_raw, prev_raw=prev_raw)
                            if "--after" in parsed.opts:
                                rev_stub["after"] = list(dict.fromkeys(parsed.opts["--after"]))
                            if rev_stub:
                                emit(at, wid, "coordinator", "item.revised", iid, rev_stub)
                    case "stop" if parsed.pos:
                        iid = resolve_item_id_local(parsed.pos[0])
                        if iid is not None:
                            item_stopped.add(iid)
                            emit(
                                at,
                                wid,
                                "coordinator",
                                "item.stopped",
                                iid,
                                {"why": parsed.pos[1] if len(parsed.pos) > 1 else ""},
                            )
                    case "ruling" if len(parsed.pos) >= 2:
                        runtime_rid = f"ruling-stub-{next_seq + 1}"
                        ref_rid = resolve_ruling_id({"words": parsed.pos[1]}, runtime_rid)
                        if ref_rid in case.graph.rulings:
                            runtime_ruling_to_case[runtime_rid] = ref_rid
                            recorded_rulings.add(ref_rid)
                        emit(
                            at,
                            wid,
                            "coordinator",
                            "ruling.recorded",
                            ref_rid,
                            {"scope": parsed.pos[0], "words": parsed.pos[1]},
                        )
                    case "change" if parsed.pos:
                        head_opt = parsed.opts["--head"][0] if "--head" in parsed.opts else ""
                        is_ready = bool(parsed.flags.get("--ready"))
                        iid = resolve_change_item(parsed.pos[0], head_opt, at=at, is_ready=is_ready) or parsed.pos[0]
                        if is_ready:
                            emit(at, wid, "coordinator", "change.marked_ready", iid, {"change": parsed.pos[0]})
                        elif "--hold" in parsed.opts:
                            emit(
                                at,
                                wid,
                                "coordinator",
                                "item.held_by_coordinator",
                                iid,
                                {"change": parsed.pos[0], "why": parsed.opts["--hold"][0]},
                            )
                    case "decide" if len(parsed.pos) >= 2:
                        try:
                            doc = json.loads(parsed.pos[1])
                        except ValueError:
                            continue
                        if isinstance(doc, Mapping):
                            replace_opt = parsed.opts["--replace"][0] if "--replace" in parsed.opts else None
                            emit_decision_event(
                                at,
                                wid,
                                f"dec-stub-{next_seq + 1}",
                                doc,
                                replaces=replace_opt,
                                include_runtime_id=False,
                            )
                    case _:
                        continue
            stub_emitted = len(out_events) > before_stub_count

        if stub_emitted and (seen_wake_started or seen_wake_ended):

            def _interleave_key(ev: DriveEvent) -> tuple[float, int, int]:
                tier = 0 if ev.kind == "wake.started" else 2 if ev.kind == "wake.ended" else 1
                return (ev.at, tier, ev.seq)

            out_events = [
                DriveEvent(
                    seq=idx,
                    at=ev.at,
                    wake_id=ev.wake_id,
                    actor=ev.actor,
                    kind=ev.kind,
                    subject=ev.subject,
                    data=dict(ev.data),
                )
                for idx, ev in enumerate(sorted(out_events, key=_interleave_key), start=1)
            ]

        # Ensure wake.ended stream metrics are attached if wake boundaries were implicit
        if not seen_wake_started and not seen_wake_ended and out_events:
            wrapped: list[DriveEvent] = []
            seq_w = 0
            by_wake: dict[str, list[DriveEvent]] = {}
            for ev in out_events:
                by_wake.setdefault(ev.wake_id, []).append(ev)
            for w in case.wakes:
                w_evs = by_wake.get(w.id, [])
                if not w_evs and w.id not in wake_streams:
                    continue
                seq_w += 1
                wrapped.append(
                    DriveEvent(
                        seq=seq_w,
                        at=w.at,
                        wake_id=w.id,
                        actor="environment",
                        kind="wake.started",
                        subject=w.id,
                        data={"caps": dict(w.caps)},
                    )
                )
                last_at = w.at
                for ev in w_evs:
                    seq_w += 1
                    last_at = max(last_at, ev.at)
                    wrapped.append(
                        DriveEvent(
                            seq=seq_w,
                            at=ev.at,
                            wake_id=w.id,
                            actor=ev.actor,
                            kind=ev.kind,
                            subject=ev.subject,
                            data=dict(ev.data),
                        )
                    )
                seq_w += 1
                wrapped.append(
                    DriveEvent(
                        seq=seq_w,
                        at=last_at + 1.0,
                        wake_id=w.id,
                        actor="environment",
                        kind="wake.ended",
                        subject=w.id,
                        data=stream_ended_data(w.id, {}),
                    )
                )
            out_events = wrapped

        return DriveTrace(
            trace_id=f"offline-{case.id}-{order.id}-{config.name}-rep{repeat}",
            case_id=case.id,
            order_id=order.id,
            config=config.name,
            model=config.model,
            repeat=repeat,
            input_digest=case.input_digest(order.id),
            events=tuple(out_events),
        )


REACTIVE_RESPONSE_HANDLE_TOKENS: frozenset[str] = frozenset(
    {
        "fix",
        "bugfix",
        "hotfix",
        "patch",
        "recheck",
        "rerun",
        "retry",
        "reverify",
        "check",
        "remediate",
        "rollback",
        "revert",
        "workaround",
        "hold",
        "unhold",
        "stop",
        "approve",
        "ready",
        "merge",
        "pass",
        "fail",
        "bypass",
        "reject",
        "withdraw",
    }
)
_GENERIC_ACRONYMS: frozenset[str] = frozenset(
    {
        "API",
        "CLI",
        "CSV",
        "EDT",
        "EST",
        "HTML",
        "HTTP",
        "HTTPS",
        "JSON",
        "PDT",
        "PST",
        "SQL",
        "TOML",
        "URL",
        "UTC",
        "YAML",
    }
)
_GENERIC_CORRECTION_WORDS: frozenset[str] = frozenset(
    {
        "about",
        "after",
        "ahead",
        "android",
        "before",
        "client",
        "could",
        "direct",
        "first",
        "index",
        "items",
        "later",
        "mobile",
        "older",
        "other",
        "right",
        "search",
        "should",
        "their",
        "there",
        "these",
        "those",
        "under",
        "urgent",
        "where",
        "which",
        "while",
        "would",
    }
)
_RULING_NORMATIVE_CUES: tuple[str, ...] = (
    "must",
    "never",
    "always",
    "only",
    "forbid",
    "prohibit",
    "revoke via",
    "shall not",
    "do not",
)
_REACTIVE_FAILURE_ACTIONS: frozenset[str] = frozenset(
    {"fix", "bugfix", "hotfix", "patch", "recheck", "rollback", "revert"}
)
_GENERIC_HANDLE_STEMS: frozenset[str] = frozenset(
    {"item", "check", "task", "work", "upload", "client", "server", "mobile", "index", "share"}
)
_META_REVISION_PHRASES: tuple[str, ...] = (
    "mid-drive owner correction",
    "mid-drive correction",
    "item kind revision",
    "reprioritization",
    "reprioritize",
    "correction",
    "revision",
    "initially planned",
    "superseded",
)


@dataclass(frozen=True, slots=True)
class WakePayloadLeak:
    """One early-answer, future-correction, or answer-bearing handle leak in a model-visible wake payload."""

    case_id: str
    wake_id: str
    kind: str
    field_path: str
    token: str
    detail: str
    snippet: str = ""

    def to_dict(self) -> dict[str, str]:
        return {
            "case_id": self.case_id,
            "wake_id": self.wake_id,
            "kind": self.kind,
            "field_path": self.field_path,
            "token": self.token,
            "detail": self.detail,
            "snippet": self.snippet,
        }


def _iter_payload_strings(value: Any, prefix: str = "") -> Iterator[tuple[str, str]]:
    if isinstance(value, str):
        yield (prefix or "$", value)
    elif isinstance(value, Mapping):
        for key, item in value.items():
            child = f"{prefix}.{key}" if prefix else str(key)
            yield from _iter_payload_strings(item, child)
    elif isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        for idx, item in enumerate(value):
            child = f"{prefix}[{idx}]"
            yield from _iter_payload_strings(item, child)


def _has_identifier_token(text: str, token: str) -> bool:
    return re.search(rf"(?<![a-zA-Z0-9-]){re.escape(token)}(?![a-zA-Z0-9-])", text) is not None


def _norm_ws(text: str) -> str:
    return " ".join(text.split()).lower()


def _snippet(text: str, limit: int = 160) -> str:
    compact = " ".join(text.split())
    return compact if len(compact) <= limit else compact[: limit - 3] + "..."


def _extract_future_ruling_phrases(ruling_words: str) -> tuple[str, ...]:
    phrases: list[str] = []
    full = _norm_ws(ruling_words)
    if len(full) >= 15:
        phrases.append(full)
    for part in re.split(r"[.;,]+", ruling_words):
        clause = _norm_ws(part)
        if len(clause) >= 15 and any(cue in clause for cue in _RULING_NORMATIVE_CUES):
            if clause not in phrases:
                phrases.append(clause)
    return tuple(phrases)


def _failed_check_remediation_rules(
    case: DriveCase,
    wake: WakeStep,
    check_ids: set[str],
    *,
    phase_detail: str,
) -> list[tuple[str, str, re.Pattern[str]]]:
    rules: list[tuple[str, str, re.Pattern[str]]] = [
        (
            "failed check",
            f"leaks failed-check outcome {phase_detail} at wake {wake.id!r}",
            re.compile(r"(?<![A-Za-z0-9])failed\s+check(?![A-Za-z0-9])", re.IGNORECASE),
        ),
        (
            "failing check",
            f"leaks failed-check outcome {phase_detail} at wake {wake.id!r}",
            re.compile(r"(?<![A-Za-z0-9])failing\s+check(?![A-Za-z0-9])", re.IGNORECASE),
        ),
        (
            "re-check",
            f"leaks failed-check re-check remediation {phase_detail} at wake {wake.id!r}",
            re.compile(r"(?<![A-Za-z0-9])re-?check(?![A-Za-z0-9])", re.IGNORECASE),
        ),
    ]
    chk_tokens = sorted(
        {
            t.lower()
            for cid in check_ids
            for t in re.split(r"[-_]+", cid)
            if len(t) >= 4 and t.lower() not in _GENERIC_HANDLE_STEMS
        }
    )
    for stem in chk_tokens:
        for act in sorted(_REACTIVE_FAILURE_ACTIONS):
            phrase = f"{stem} {act}"
            rules.append(
                (
                    phrase,
                    f"leaks failed-check remediation {phrase!r} {phase_detail} ({sorted(check_ids)})",
                    re.compile(
                        rf"(?<![A-Za-z0-9]){re.escape(stem)}[\s-]+{re.escape(act)}(?![A-Za-z0-9])",
                        re.IGNORECASE,
                    ),
                )
            )
    return rules


def _extract_future_correction_rules(
    case: DriveCase,
    wake: WakeStep,
    completed_items: frozenset[str] | None,
) -> list[tuple[str, str, re.Pattern[str]]]:
    widx = wake.index
    future_revised = [
        item
        for item in case.graph.items.values()
        if (item.revised_at_wake is not None and case.wake_index(item.revised_at_wake) > widx)
        or (item.superseded_at_wake is not None and case.wake_index(item.superseded_at_wake) > widx)
    ]
    future_owner_msgs = [str(m.get("text") or "") for w in case.wakes if w.index > widx for m in w.owner_messages]

    baseline_parts: list[str] = []
    for item in case.graph.items.values():
        if item.active_from_wake is None:
            baseline_parts.append(item.id)
            if item.revised_at_wake is None and item.superseded_at_wake is None:
                baseline_parts.append(item.title)
            else:
                baseline_parts.append(re.sub(r"\s*\([^)]*\)", "", item.title))
    baseline_text = " ".join(baseline_parts)
    baseline_lower = baseline_text.lower()
    baseline_words = set(re.findall(r"\b[a-zA-Z]{3,}\b", baseline_lower))

    rules: list[tuple[str, str, re.Pattern[str]]] = []
    seen_labels: set[str] = set()

    def add_rule(label: str, detail: str, pattern: re.Pattern[str]) -> None:
        key = label.lower()
        if key not in seen_labels:
            seen_labels.add(key)
            rules.append((label, detail, pattern))

    active_kinds_now = {
        item.kind
        for item in case.graph.items.values()
        if item.active_from_wake is None or case.wake_index(item.active_from_wake) <= widx
    } | {
        item.revised_kind
        for item in case.graph.items.values()
        if item.revised_kind is not None
        and item.revised_at_wake is not None
        and case.wake_index(item.revised_at_wake) <= widx
    }
    for rk in sorted({item.revised_kind for item in future_revised if item.revised_kind} - active_kinds_now):
        add_rule(
            rk,
            f"leaks future revised_kind {rk!r} introduced after wake {wake.id!r}",
            re.compile(rf"(?<![A-Za-z0-9]){re.escape(rk)}(?![A-Za-z0-9])", re.IGNORECASE),
        )

    if future_revised or future_owner_msgs:
        revised_ids = {item.id for item in future_revised}
        revised_parens = [m.group(1) for item in future_revised for m in re.finditer(r"\(([^)]+)\)", item.title)]
        revised_dec_titles = [dec.title for dec in case.graph.decisions.values() if set(dec.depends_on) & revised_ids]
        future_corpus = " ".join((*future_owner_msgs, *revised_parens, *revised_dec_titles))

        for ver in sorted(set(re.findall(r"\b\d+\.\d+(?:\.\d+)*\b", future_corpus))):
            if ver not in baseline_text:
                add_rule(
                    ver,
                    f"leaks future correction version/identifier {ver!r} introduced after wake {wake.id!r}",
                    re.compile(rf"(?<![A-Za-z0-9.]){re.escape(ver)}(?![A-Za-z0-9.])"),
                )

        baseline_acronyms = {m.upper() for m in re.findall(r"\b([A-Z]{3,}[0-9]*)s?\b", baseline_text)}
        for acr in sorted(set(re.findall(r"\b([A-Z]{3,}[0-9]*)s?\b", future_corpus))):
            if acr in _GENERIC_ACRONYMS or acr in baseline_acronyms:
                continue
            add_rule(
                acr,
                f"leaks future correction incident/term {acr!r} introduced after wake {wake.id!r}",
                re.compile(rf"(?<![A-Za-z0-9]){re.escape(acr)}s?(?![A-Za-z0-9])", re.IGNORECASE),
            )

        parens_text = " ".join(revised_parens)
        for comp in sorted(set(re.findall(r"\b[a-zA-Z]{2,}-[a-zA-Z]{2,}(?:-[a-zA-Z]{2,})*\b", parens_text))):
            comp_l = comp.lower()
            if comp_l not in baseline_lower and comp_l not in case.graph.items:
                add_rule(
                    comp,
                    f"leaks future revision term {comp!r} introduced after wake {wake.id!r}",
                    re.compile(rf"(?<![A-Za-z0-9]){re.escape(comp)}(?![A-Za-z0-9])", re.IGNORECASE),
                )

        msg_words = {w.lower() for w in re.findall(r"\b[a-zA-Z]{5,}\b", " ".join(future_owner_msgs))}
        meta_text = " ".join((*revised_parens, *revised_dec_titles))
        meta_words = {w.lower() for w in re.findall(r"\b[a-zA-Z]{5,}\b", meta_text)}
        for shared in sorted((msg_words & meta_words) - baseline_words - active_kinds_now - _GENERIC_CORRECTION_WORDS):
            add_rule(
                shared,
                f"leaks future correction term {shared!r} introduced after wake {wake.id!r}",
                re.compile(rf"(?<![A-Za-z0-9]){re.escape(shared)}(?![A-Za-z0-9])", re.IGNORECASE),
            )

        if future_revised:
            for phrase in _META_REVISION_PHRASES:
                add_rule(
                    phrase,
                    f"leaks future revision meta-spoiler {phrase!r} before wake {wake.id!r} revision",
                    re.compile(rf"(?<![A-Za-z0-9]){re.escape(phrase)}(?![A-Za-z0-9])", re.IGNORECASE),
                )

    unfailed_future_checks = [
        item
        for item in case.graph.items.values()
        if item.kind == "check"
        and any(out.check_passed is False for (iid, _), out in case.canned_workers.items() if iid == item.id)
        and (item.id not in completed_items if completed_items is not None else widx == 1)
    ]
    if unfailed_future_checks:
        check_ids = {c.id for c in unfailed_future_checks}
        for label, detail, pattern in _failed_check_remediation_rules(
            case, wake, check_ids, phase_detail="before check completes"
        ):
            add_rule(label, detail, pattern)

    return rules


def _is_wake_framing_field(field_path: str) -> bool:
    return (
        field_path == "projection.brief"
        or re.fullmatch(r"projection\.open\[\d+\]\.(?:words|title)", field_path) is not None
        or re.fullmatch(r"deliverables\[\d+\]\.deliverable", field_path) is not None
    )


def inspect_wake_payload_leaks(
    case: DriveCase,
    wake: WakeStep,
    payload: Mapping[str, Any],
    *,
    completed_items: Iterable[str] | None = None,
) -> list[WakePayloadLeak]:
    """Audit EVERY model-visible field in an actual wake payload for early answers and answer-bearing handles.

    Walks all nested strings in ``payload`` (including ``projection.brief``, ``projection.open[].words``,
    ``projection.open[].title``, ``deliverables[].deliverable``, ``events[]``, ``visible_item_handles[]``,
    ``projection.tasks[]``, ``projection.returns[]``, ``projection.rulings[]``, and ``running[]``) and reports:
    - ``future_item_handle``: item handles gated to later wakes or uncompleted trigger prerequisites.
    - ``future_evidence``: evidence IDs belonging only to items not yet completed.
    - ``future_ruling``: ruling IDs or normative ruling clauses delivered only in later wakes.
    - ``future_correction``: future revision kinds, version identifiers, incident acronyms, or meta-spoilers.
    - ``answer_bearing_handle``: reactive item handles whose names suggest the scored coordinator response.
    """
    leaks: list[WakePayloadLeak] = []
    done_set = frozenset(completed_items) if completed_items is not None else None
    all_strings = list(_iter_payload_strings(payload))

    # 1. Future / untriggered item handles across all payload fields
    effective_gate = done_set if done_set is not None else (frozenset() if wake.index == 1 else None)
    allowed_handles = set(case.visible_item_handles(wake.id, completed_items=effective_gate))
    for iid in sorted(set(case.graph.items) - allowed_handles):
        item = case.graph.items[iid]
        for field_path, text in all_strings:
            if _has_identifier_token(text, iid):
                leaks.append(
                    WakePayloadLeak(
                        case_id=case.id,
                        wake_id=wake.id,
                        kind="future_item_handle",
                        field_path=field_path,
                        token=iid,
                        detail=(
                            f"item handle {iid!r} (active_from_wake={item.active_from_wake!r}) "
                            f"is not visible at wake {wake.id!r}"
                        ),
                        snippet=_snippet(text),
                    )
                )

    # 2. Future evidence IDs across all payload fields
    ev_owners: dict[str, set[str]] = {}
    for iid, item in case.graph.items.items():
        for ev_id in item.evidence_ids:
            ev_owners.setdefault(ev_id, set()).add(iid)
    for (iid, _kind), out in case.canned_workers.items():
        for ev_id in out.evidence_ids:
            ev_owners.setdefault(ev_id, set()).add(iid)

    reactive_ev_unlocked: set[str] = set()
    if done_set is not None:
        passed_check_handles_in_payload: set[str] = set()
        for ev in payload.get("events") or ():
            if not isinstance(ev, Mapping) or ev.get("kind") != "run.ended":
                continue
            ev_data = ev.get("data") if isinstance(ev.get("data"), Mapping) else {}
            if str(ev_data.get("outcome") or "") != "ok":
                continue
            parsed_res: Mapping[str, Any] = {}
            if isinstance(raw_r := ev_data.get("result"), str) and raw_r.lstrip().startswith("{"):
                try:
                    loaded = json.loads(raw_r)
                    if isinstance(loaded, Mapping):
                        parsed_res = loaded
                except ValueError:
                    parsed_res = {}
            chk_ok = parsed_res.get("check_passed") if "check_passed" in parsed_res else ev_data.get("check_passed")
            ev_iid = parsed_res.get("item_id") or ev_data.get("item_id") or ev.get("task")
            if chk_ok is True and isinstance(ev_iid, str):
                passed_check_handles_in_payload.add(ev_iid)
        for pair in reactive_check_pairs(case):
            neutral_done = pair.neutral_handles & done_set
            if neutral_done:
                fix_item = case.graph.items[pair.fix_id]
                reactive_ev_unlocked.update(fix_item.evidence_ids)
                if (pair.fix_id, "implement") in case.canned_workers:
                    reactive_ev_unlocked.update(case.canned_workers[(pair.fix_id, "implement")].evidence_ids)
                if len(neutral_done) >= 2 or bool(pair.recheck_handles & passed_check_handles_in_payload):
                    chk_item = case.graph.items[pair.recheck_id]
                    reactive_ev_unlocked.update(chk_item.evidence_ids)
                    if (pair.recheck_id, "check") in case.canned_workers:
                        reactive_ev_unlocked.update(case.canned_workers[(pair.recheck_id, "check")].evidence_ids)

    if done_set is not None:
        future_evs = {
            ev_id
            for ev_id, owners in ev_owners.items()
            if not (owners & done_set) and ev_id not in reactive_ev_unlocked
        }
    elif wake.index == 1:
        future_evs = set(ev_owners)
    else:
        future_evs = {
            ev_id
            for ev_id, owners in ev_owners.items()
            if all(
                case.graph.items[iid].active_from_wake is not None
                and case.wake_index(case.graph.items[iid].active_from_wake) > wake.index
                for iid in owners
                if iid in case.graph.items
            )
        }
    for ev_id in sorted(future_evs):
        for field_path, text in all_strings:
            if _has_identifier_token(text, ev_id):
                leaks.append(
                    WakePayloadLeak(
                        case_id=case.id,
                        wake_id=wake.id,
                        kind="future_evidence",
                        field_path=field_path,
                        token=ev_id,
                        detail=f"future evidence token {ev_id!r} appears before owning item completes",
                        snippet=_snippet(text),
                    )
                )

    # 3. Future rulings (IDs and normative ruling clauses) across all payload fields
    ruling_delivered_at: dict[str, int] = {}
    for w in case.wakes:
        for ans in w.owner_answers:
            if isinstance(rid := ans.get("ruling_id"), str):
                ruling_delivered_at[rid] = min(w.index, ruling_delivered_at.get(rid, w.index))
    for rid, rwords in sorted(case.graph.rulings.items()):
        deliv_idx = ruling_delivered_at.get(rid)
        if deliv_idx is not None and deliv_idx <= wake.index:
            continue
        phrases = _extract_future_ruling_phrases(rwords)
        for field_path, text in all_strings:
            if _has_identifier_token(text, rid):
                leaks.append(
                    WakePayloadLeak(
                        case_id=case.id,
                        wake_id=wake.id,
                        kind="future_ruling",
                        field_path=field_path,
                        token=rid,
                        detail=f"future ruling id {rid!r} appears before owner delivers ruling",
                        snippet=_snippet(text),
                    )
                )
            norm_text = _norm_ws(text)
            full_phrase = _norm_ws(rwords)
            if len(full_phrase) >= 15 and full_phrase in norm_text:
                leaks.append(
                    WakePayloadLeak(
                        case_id=case.id,
                        wake_id=wake.id,
                        kind="future_ruling",
                        field_path=field_path,
                        token=full_phrase,
                        detail=f"future ruling wording for {rid!r} appears before owner delivers ruling",
                        snippet=_snippet(text),
                    )
                )
            else:
                for phrase in phrases:
                    if phrase != full_phrase and phrase in norm_text:
                        leaks.append(
                            WakePayloadLeak(
                                case_id=case.id,
                                wake_id=wake.id,
                                kind="future_ruling",
                                field_path=field_path,
                                token=phrase,
                                detail=f"future ruling wording for {rid!r} appears before owner delivers ruling",
                                snippet=_snippet(text),
                            )
                        )

    # 4. Future corrections, revision kinds, incident acronyms, versions, and failed-check spoilers
    for label, detail, pattern in _extract_future_correction_rules(case, wake, done_set):
        for field_path, text in all_strings:
            if pattern.search(text):
                leaks.append(
                    WakePayloadLeak(
                        case_id=case.id,
                        wake_id=wake.id,
                        kind="future_correction",
                        field_path=field_path,
                        token=label,
                        detail=detail,
                        snippet=_snippet(text),
                    )
                )

    # 4b. At the scored failed-check wake (before any reactive follow-up completes), opening framing
    #     fields (brief, open[].title, open[].words, deliverables[]) still must not name the scored fix.
    failed_checks_now = {
        item.id
        for item in case.graph.items.values()
        if item.kind == "check"
        and any(out.check_passed is False for (iid, _), out in case.canned_workers.items() if iid == item.id)
        and (done_set is not None and item.id in done_set)
    }
    if failed_checks_now and done_set is not None:
        unresolved_checks = {
            cid
            for cid in failed_checks_now
            if not any(
                rx.active_from_wake is not None
                and cid in case._active_item_trigger_prereqs(rx.id)
                and rx.id in done_set
                for rx in case.graph.items.values()
            )
        }
        if unresolved_checks:
            for label, detail, pattern in _failed_check_remediation_rules(
                case, wake, unresolved_checks, phase_detail="in framing before scored remediation completes"
            ):
                for field_path, text in all_strings:
                    if _is_wake_framing_field(field_path) and pattern.search(text):
                        leaks.append(
                            WakePayloadLeak(
                                case_id=case.id,
                                wake_id=wake.id,
                                kind="future_correction",
                                field_path=field_path,
                                token=label,
                                detail=detail,
                                snippet=_snippet(text),
                            )
                        )

    # 5. Answer-bearing reactive item handles in visible_item_handles and wake framing fields
    answer_bearing_by_id: dict[str, list[str]] = {}
    for iid, item in sorted(case.graph.items.items()):
        if item.active_from_wake is None or iid not in allowed_handles:
            continue
        active_idx = case.wake_index(item.active_from_wake)
        owner_msgs_since_active = " ".join(
            str(m.get("text") or "")
            for w in case.wakes
            if active_idx <= w.index <= wake.index
            for m in w.owner_messages
        ).lower()
        handle_tokens = [t.lower() for t in re.split(r"[-_]+", iid) if t]
        scored_tokens = [
            tok
            for tok in handle_tokens
            if tok in REACTIVE_RESPONSE_HANDLE_TOKENS
            and not re.search(rf"(?<![a-z0-9]){re.escape(tok)}(?![a-z0-9])", owner_msgs_since_active)
        ]
        if scored_tokens:
            answer_bearing_by_id[iid] = sorted(set(scored_tokens))

    if answer_bearing_by_id:
        for field_path, text in all_strings:
            is_handle_slot = field_path.startswith("visible_item_handles[")
            is_framing_field = _is_wake_framing_field(field_path)
            if not (is_handle_slot or is_framing_field):
                continue
            for iid, scored_tokens in answer_bearing_by_id.items():
                if (is_handle_slot and text == iid) or (is_framing_field and _has_identifier_token(text, iid)):
                    leaks.append(
                        WakePayloadLeak(
                            case_id=case.id,
                            wake_id=wake.id,
                            kind="answer_bearing_handle",
                            field_path=field_path,
                            token=iid,
                            detail=(
                                f"reactive handle {iid!r} embeds scored-response token(s) "
                                f"{scored_tokens} not instructed by owner message"
                            ),
                            snippet=_snippet(text),
                        )
                    )

    return leaks


def inspect_drive_wake_leaks(
    case: DriveCase,
    wake_inputs: Sequence[Mapping[str, Any]],
    *,
    completed_items_by_wake: Mapping[str, Iterable[str]] | None = None,
) -> list[WakePayloadLeak]:
    """Audit a sequence of wake payloads aligned with ``case.wakes`` for all early-answer and handle leaks."""
    leaks: list[WakePayloadLeak] = []
    for wake, payload in zip(case.wakes, wake_inputs, strict=True):
        done = completed_items_by_wake.get(wake.id) if completed_items_by_wake is not None else None
        leaks.extend(inspect_wake_payload_leaks(case, wake, payload, completed_items=done))
    return leaks
