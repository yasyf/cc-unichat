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
from collections.abc import Collection, Mapping, Sequence
from dataclasses import asdict, dataclass, is_dataclass
from typing import Any, Protocol, runtime_checkable

from evals import run as eval_run
from evals.drives.schema import (
    CannedOutcome,
    CompletionOrder,
    DriveCase,
    DriveEvent,
    DriveTrace,
    GraphItem,
    WakeStep,
)

PRIORITY_BASE = 100
EVIDENCE_ID_RE = re.compile(r"(?<![A-Za-z0-9_-])ev-[a-z0-9][a-z0-9-]*(?![A-Za-z0-9_-])")
RULING_ID_RE = re.compile(r"(?<![A-Za-z0-9_-])ruling-[a-z0-9][a-z0-9-]*(?![A-Za-z0-9_-])")
PR_REF_RE = re.compile(r"\b[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9._-]+#[1-9]\d*\b")
HEAD_SHA_RE = re.compile(r"\bhead\s+([0-9a-f]{7,40})\b", re.IGNORECASE)
EXPERIMENT_EVIDENCE_RE = re.compile(
    r"\b(?:experiment\w*|compat(?:ibility)?|matrix|spike|probe|ablation|sweep|benchmark\w*|prototype\w*)\b",
    re.IGNORECASE,
)
_DOC_SKIP_KEYS: frozenset[str] = frozenset(
    {
        "kind",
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

    @property
    def structured_drive_ready(self) -> bool:
        return (
            self.has_drive_compiler
            and self.has_dag_task_fields
            and self.has_drive_started_handler
            and self.has_kind_defined_handler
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
            "Coordinator stops the superseded task (task.stopped) and opens a replacement task with the "
            "revised runtime role (including builder for agents-pool experiments with real evidence); "
            "adapter attributes the role change as item.revised without hidden eval crutches."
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
            "adapter translates change.reported ready/hold calls into change.marked_ready / item.held_by_coordinator."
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
            "Offline driver defaults to strict_waves=True (never fabricates completions for un-dispatched "
            "tasks, reporting unmatched_wave_items explicitly) and supports wave_mode='running_first' "
            "for non-deadlocking slot-aware offline runs."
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
            "command, maps agents-pool 'experiment' to role='builder', and infers kinds from real runtime roles "
            "and brief/kind evidence rather than hidden eval labels."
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
            "Adapter correlates runtime items via longest boundary match, decisions via cited ev-* evidence "
            "(never secret titles), rulings via verbatim text and runtime IDs, and PRs via explicit head or "
            "latest worker report."
        ),
    ),
)


def case_to_runtime_priority(case_priority: int) -> int:
    """Convert eval case priority (1=highest, 4=lowest) to runtime priority (higher runs first)."""
    return PRIORITY_BASE - int(case_priority)


def runtime_to_case_priority(runtime_priority: int) -> int:
    """Convert runtime priority (higher runs first) to eval case priority polarity (1=urgent..4=lowest)."""
    p = int(runtime_priority)
    if p >= PRIORITY_BASE // 2:
        return max(1, PRIORITY_BASE - p)
    if p > 0:
        return 1
    if p < 0:
        return 4
    return 3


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
    """Resolve a runtime task's eval item kind strictly from actual runtime role, pool, kind, and brief evidence."""
    norm_role = role.strip().lower()
    norm_dk = drive_kind.strip().lower() if isinstance(drive_kind, str) else ""
    if norm_role in ("research", "implement", "review"):
        return norm_role
    if norm_role == "job":
        if item is not None:
            if item.pool == "jobs":
                if norm_dk in ("check", "experiment", "job"):
                    return norm_dk
                if item.kind in ("check", "experiment", "job"):
                    return item.kind
            return "job"
        if norm_dk in ("check", "experiment", "job"):
            return norm_dk
        return "job"
    if norm_role == "builder":
        if (norm_dk and "experiment" in norm_dk) or EXPERIMENT_EVIDENCE_RE.search(brief):
            return "experiment"
        return "builder"
    return norm_role or "builder"


_resolve_eval_kind = resolve_eval_kind

ItemIdMatchers = tuple[tuple[tuple[str, re.Pattern[str]], ...], tuple[tuple[str, re.Pattern[str]], ...]]


def build_item_id_matchers(case: DriveCase) -> ItemIdMatchers:
    """Build longest-first boundary regex matchers for a case's reference item IDs."""
    item_ids_longest_first = tuple(sorted(case.graph.items, key=lambda s: (-len(s), s)))
    exact = tuple(
        (iid, re.compile(rf"(?<![A-Za-z0-9_-]){re.escape(iid)}(?![A-Za-z0-9_-])")) for iid in item_ids_longest_first
    )
    ci = tuple(
        (iid, re.compile(rf"(?<![A-Za-z0-9_-]){re.escape(iid)}(?![A-Za-z0-9_-])", re.IGNORECASE))
        for iid in item_ids_longest_first
    )
    return exact, ci


def match_item_id_in_text(text: str, matchers: ItemIdMatchers) -> str | None:
    """Return the longest boundary-matched reference item ID in ``text``, or ``None``."""
    if not text:
        return None
    exact, ci = matchers
    for iid, pat in exact:
        if pat.search(text):
            return iid
    for iid, pat in ci:
        if pat.search(text):
            return iid
    return None


def resolve_item_id(
    case: DriveCase,
    raw_task_id: str | None,
    *,
    brief: str = "",
    command: str = "",
    lookup: Mapping[str, str] | None = None,
    matchers: ItemIdMatchers | None = None,
) -> str | None:
    """Resolve a runtime task ID, brief, or command to a reference graph item ID without hidden eval hints."""
    active_matchers = matchers if matchers is not None else build_item_id_matchers(case)
    if lookup is not None and raw_task_id and raw_task_id in lookup:
        return lookup[raw_task_id]
    if raw_task_id:
        if raw_task_id in case.graph.items:
            return raw_task_id
        if ".check." in raw_task_id:
            cid = raw_task_id.rsplit(".check.", 1)[1]
            if cid in case.graph.items:
                return cid
            if matched := match_item_id_in_text(cid, active_matchers):
                return matched
        parts = raw_task_id.split(".")
        for part in reversed(parts):
            if part in case.graph.items:
                return part
        if matched := match_item_id_in_text(raw_task_id, active_matchers):
            return matched
    if brief:
        if matched := match_item_id_in_text(brief, active_matchers):
            return matched
    if command:
        if matched := match_item_id_in_text(command, active_matchers):
            return matched
    return None


def format_worker_result(outcome: CannedOutcome) -> str:
    """Format a realistic plain-text worker result with artifact and citation refs (no hidden eval metadata)."""
    lines: list[str] = []
    summary = outcome.summary.strip()
    if summary:
        lines.append(summary)
    if outcome.artifacts:
        lines.append("Artifacts: " + ", ".join(outcome.artifacts))
    missing_refs = [eid for eid in outcome.evidence_ids if eid not in summary]
    if missing_refs:
        lines.append("Citations: " + ", ".join(missing_refs))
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


def extract_doc_evidence_ids(doc: Any) -> list[str]:
    """Extract sorted unique ``ev-*`` evidence citations from rendered document text, skipping hidden metadata keys."""
    return sorted(set(EVIDENCE_ID_RE.findall(_extract_doc_text(doc))))


def build_ancestor_evidence_by_decision(case: DriveCase) -> dict[str, set[str]]:
    """Compute transitive item-dependency ancestor evidence IDs per decision (item-to-item edges only)."""
    ancestor_evidence_by_dec: dict[str, set[str]] = {}
    for did, dec in case.graph.decisions.items():
        ev_set: set[str] = set()
        stack = [d for d in dec.depends_on if d in case.graph.items]
        visited: set[str] = set()
        while stack:
            cur_iid = stack.pop()
            if cur_iid in visited:
                continue
            visited.add(cur_iid)
            cur_item = case.graph.items[cur_iid]
            ev_set.update(cur_item.evidence_ids)
            for dep in cur_item.depends_on:
                if dep in case.graph.items and dep not in visited:
                    stack.append(dep)
        ancestor_evidence_by_dec[did] = ev_set
    return ancestor_evidence_by_dec


def match_decision_by_evidence(
    case: DriveCase,
    ev_ids: Sequence[str],
    *,
    presented_decisions: Collection[str] = (),
    runtime_dec_to_case: Mapping[str, str] = {},
    replaces: Any = None,
    ancestor_evidence_by_dec: Mapping[str, set[str]] | None = None,
) -> tuple[str | None, str, tuple[str, ...]]:
    """Map cited evidence IDs to a single reference decision without using secret titles.

    Returns ``(decision_id, status, candidates)`` where ``status`` is one of
    ``"matched"``, ``"ambiguous"``, or ``"unmatched"``.
    """
    cited = set(ev_ids)
    if not cited:
        if isinstance(replaces, str) and replaces in runtime_dec_to_case:
            did = runtime_dec_to_case[replaces]
            return did, "matched", (did,)
        return None, "unmatched", ()

    scored: list[tuple[tuple[int, int, int, float], str]] = []
    for did, dec in case.graph.decisions.items():
        req = set(dec.required_evidence)
        if not req:
            continue
        overlap = len(cited & req)
        if overlap == 0:
            continue
        unpresented = 1 if did not in presented_decisions else 0
        full = 1 if req <= cited else 0
        scored.append(((unpresented, full, overlap, overlap / len(req)), did))
    if scored:
        best_score = max(s for s, _ in scored)
        winners = sorted(did for s, did in scored if s == best_score)
        if len(winners) == 1:
            return winners[0], "matched", (winners[0],)
        return None, "ambiguous", tuple(winners)

    anc_map = (
        ancestor_evidence_by_dec if ancestor_evidence_by_dec is not None else build_ancestor_evidence_by_decision(case)
    )
    anc_scored: list[tuple[tuple[int, int], str]] = []
    for did, anc_evs in anc_map.items():
        overlap = len(cited & anc_evs)
        if overlap == 0:
            continue
        unpresented = 1 if did not in presented_decisions else 0
        anc_scored.append(((unpresented, overlap), did))
    if anc_scored:
        best_anc = max(s for s, _ in anc_scored)
        anc_winners = sorted(did for s, did in anc_scored if s == best_anc)
        if len(anc_winners) == 1:
            return anc_winners[0], "matched", (anc_winners[0],)
        return None, "ambiguous", tuple(anc_winners)
    return None, "unmatched", ()


@runtime_checkable
class RuntimeAdapter(Protocol):
    """Contract connecting the merged structured-drive runtime to the offline eval harness."""

    def translate_wake_input(
        self,
        case: DriveCase,
        order: CompletionOrder,
        wake: WakeStep,
        completed_outcomes: Sequence[CannedOutcome],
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
        """Encode one declarative wake into the exact JSON payload shape handed to the coordinator.

        When ``state`` (a ``cc_unichat.model.State``) is supplied from a disposable offline store,
        uses ``cc_unichat.run.projection``, ``returned``, ``task_row``, and ``deliverable_items``
        directly without touching ``effects.HOME`` or ``time.time()``. When ``state`` is omitted,
        builds the matching deterministic runtime-shaped wake payload directly from the case fixtures.
        """
        target_lane = lane_id or case.lane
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
            events_payload.append(
                {
                    "seq": seq_counter,
                    "at": wake.at,
                    "kind": "decision.answered",
                    "subject": str(ans.get("decision_id") or ""),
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
            injected = self.inject_canned_worker(out.item_id, out.kind, out)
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
    ) -> dict[str, Any]:
        """Convert a ``CannedOutcome`` into a realistic ``run.ended`` payload without hidden eval metadata."""
        del item_id, kind, run_id, task_id, at
        runtime_outcome = "failed" if (outcome.status != "ok" or outcome.check_passed is False) else "ok"
        payload: dict[str, Any] = {
            "outcome": runtime_outcome,
            "result": format_worker_result(outcome),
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
        require_published_decisions: bool | None = None,
    ) -> DriveTrace:
        """Map disposable SQLite log events, stub calls, and wake metrics into a canonical ``DriveTrace``."""
        wake_by_id = {w.id: w for w in case.wakes}
        wakes_sorted = sorted(case.wakes, key=lambda w: w.at)
        item_matchers = build_item_id_matchers(case)

        def match_item_id_in_text_local(text: str) -> str | None:
            return match_item_id_in_text(text, item_matchers)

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

        ancestor_evidence_by_dec = build_ancestor_evidence_by_decision(case)
        normalized_raw = [_as_event_dict(ev) for ev in raw_log_events]

        wake_ended_at: dict[str, float] = {}
        for ev in normalized_raw:
            if ev["kind"] in ("eval.wake.ended", "wake.ended"):
                wid_e = ev["subject"] if ev["subject"] in wake_by_id else ev["data"].get("wake_id")
                if isinstance(wid_e, str) and wid_e in wake_by_id:
                    wake_ended_at[wid_e] = ev["at"]

        if require_published_decisions is not None:
            use_publish_receipts = bool(require_published_decisions)
        else:
            use_publish_receipts = any(
                ev["kind"] in ("post.published", "budget.configured", "lane.configured", "lane.asked")
                or (ev["kind"] == "effect.failed" and ev["data"].get("kind") == "publish")
                or (ev["kind"] == "deadline.fired" and ev["subject"].startswith("post-"))
                for ev in normalized_raw
            )

        task_to_item: dict[str, str] = {}
        task_to_kind: dict[str, str] = {}
        task_to_pool: dict[str, str] = {}
        run_to_task: dict[str, str] = {}
        run_to_role: dict[str, str] = {}
        dispatched_run_ids: set[str] = set()
        runtime_dec_to_case: dict[str, str] = {}
        emitted_presented_runtime_decs: set[str] = set()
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
        item_stopped: set[str] = set()
        completed_ok: set[str] = set()
        completed_any: set[str] = set()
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

        def resolve_item_id_local(
            raw_task_id: str | None,
            *,
            brief: str = "",
            command: str = "",
            lookup: Mapping[str, str] | None = None,
        ) -> str | None:
            return resolve_item_id(
                case,
                raw_task_id,
                brief=brief,
                command=command,
                lookup=lookup if lookup is not None else task_to_item,
                matchers=item_matchers,
            )

        def resolve_drive_item_id(raw_item: Mapping[str, Any]) -> str | None:
            raw_id = raw_item.get("id")
            if isinstance(raw_id, str):
                if raw_id in case.graph.items:
                    return raw_id
                if matched := match_item_id_in_text_local(raw_id):
                    return matched
            brief = str(raw_item.get("brief") or "")
            command = str(raw_item.get("command") or "")
            if isinstance(raw_worker := raw_item.get("worker"), Mapping) and not command:
                command = str(raw_worker.get("command") or "")
            return resolve_item_id_local(None, brief=brief, command=command)

        def record_worker_pr(at: float, pr_ref: str, iid: str, head_sha: str) -> None:
            head_norm = head_sha.strip().lower()
            latest_pr_item[pr_ref] = iid
            if head_norm:
                latest_pr_head[pr_ref] = head_norm
                pr_head_to_item[(pr_ref, head_norm)] = iid
            worker_pr_reports.append((at, pr_ref, iid, head_norm))

        def resolve_change_item(change_ref: str, change_head: str = "", *, at: float | None = None) -> str | None:
            head = change_head.strip().lower()
            if head:
                if (change_ref, head) in pr_head_to_item:
                    return pr_head_to_item[(change_ref, head)]
                prefix_matches = {
                    iid
                    for (pr, sha), iid in pr_head_to_item.items()
                    if pr == change_ref and (sha.startswith(head) or head.startswith(sha))
                }
                if len(prefix_matches) == 1:
                    return next(iter(prefix_matches))
                known_items = pr_items.get(change_ref, ())
                if len(known_items) == 1:
                    return known_items[0]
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

        def resolve_decision_by_evidence(
            ev_ids: Sequence[str],
            *,
            replaces: Any = None,
            presented_override: Collection[str] | None = None,
        ) -> str | None:
            matched, _status, _cands = match_decision_by_evidence(
                case,
                ev_ids,
                presented_decisions=presented_decisions if presented_override is None else presented_override,
                runtime_dec_to_case=runtime_dec_to_case,
                replaces=replaces,
                ancestor_evidence_by_dec=ancestor_evidence_by_dec,
            )
            return matched

        def emit_decision_presented(
            at: float,
            wake_id: str,
            runtime_did: str,
            doc: Mapping[str, Any],
            *,
            replaces: Any = None,
        ) -> None:
            doc_text = _extract_doc_text(doc)
            ev_ids = extract_doc_evidence_ids(doc)
            r_ids = extract_cited_rulings(doc_text)
            prior_case_did = runtime_dec_to_case.get(replaces) if isinstance(replaces, str) else None
            presented_for_match = presented_decisions - ({prior_case_did} if prior_case_did else set())
            ref_did = (
                resolve_decision_by_evidence(ev_ids, replaces=replaces, presented_override=presented_for_match)
                or runtime_did
            )
            if ref_did in case.graph.decisions:
                runtime_dec_to_case[runtime_did] = ref_did
                presented_decisions.add(ref_did)
            emitted_presented_runtime_decs.add(runtime_did)
            emit(
                at,
                wake_id,
                "coordinator",
                "decision.presented",
                ref_did,
                {
                    "runtime_decision_id": runtime_did,
                    "evidence_ids": ev_ids,
                    "ruling_ids": r_ids,
                    "doc": dict(doc),
                },
            )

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
            if item_id in case.graph.items:
                item = case.graph.items[item_id]
                widx = wake_by_id[wake_id].index if wake_id in wake_by_id else 0
                use_rev = item.revised_at_wake is not None and widx >= case.wake_index(item.revised_at_wake)
                deps = item.revised_depends_on if use_rev and item.revised_depends_on is not None else item.depends_on
                missing: list[str] = []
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

        # Pre-pass: gather raw runtime integer priorities per wake for order-independent relative scoring
        prepass_task_to_item: dict[str, str] = {}
        prepass_run_to_task: dict[str, str] = {}
        running_raw_prio: dict[str, int] = {}
        pre_rev_raw_prio: dict[str, int] = {}
        wake_end_raw_prio: dict[str, dict[str, int]] = {}
        completed_by_wake: dict[str, set[str]] = {}
        seen_completed_prepass: set[str] = set()
        prepass_has_coord = False

        def record_prepass_prio(iid: str, wid: str, raw_p: int) -> None:
            running_raw_prio[iid] = raw_p
            widx_p = wake_by_id[wid].index if wid in wake_by_id else 0
            if iid in case.graph.items:
                item_p = case.graph.items[iid]
                if item_p.revised_at_wake is not None and widx_p < case.wake_index(item_p.revised_at_wake):
                    pre_rev_raw_prio[iid] = raw_p
            wake_end_raw_prio[wid] = dict(running_raw_prio)

        for ev in normalized_raw:
            p_seq = ev["seq"]
            p_at = ev["at"]
            p_kind = ev["kind"]
            p_subj = ev["subject"]
            p_data = ev["data"]
            p_wid = wake_for_time(p_at, p_data.get("wake_id"))
            if p_kind in ("eval.wake.started", "wake.started"):
                wid_s = p_subj if p_subj in wake_by_id else p_wid
                completed_by_wake[wid_s] = set(seen_completed_prepass)
                wake_end_raw_prio.setdefault(wid_s, dict(running_raw_prio))
            elif p_kind == "drive.started":
                prepass_has_coord = True
                drive_def = p_data.get("drive") if isinstance(p_data.get("drive"), Mapping) else {}
                for raw_item in drive_def.get("items") or ():
                    if not isinstance(raw_item, Mapping) or not isinstance(raw_id := raw_item.get("id"), str):
                        continue
                    iid = resolve_drive_item_id(raw_item)
                    if iid is None:
                        continue
                    prepass_task_to_item[f"task-{p_seq}.{raw_id}"] = iid
                    raw_p = (
                        int(raw_item["priority"]) if "priority" in raw_item and raw_item["priority"] is not None else 0
                    )
                    record_prepass_prio(iid, p_wid, raw_p)
            elif p_kind == "task":
                prepass_has_coord = True
                p_needs = p_data.get("needs") if isinstance(p_data.get("needs"), Mapping) else {}
                p_cmd = str(p_needs.get("command") or "")
                iid = resolve_item_id_local(
                    None, brief=str(p_data.get("brief") or ""), command=p_cmd, lookup=prepass_task_to_item
                )
                if iid is not None:
                    prepass_task_to_item[f"task-{p_seq}"] = iid
                    raw_p = int(p_data["priority"]) if "priority" in p_data and p_data["priority"] is not None else 0
                    record_prepass_prio(iid, p_wid, raw_p)
            elif p_kind == "task.updated":
                prepass_has_coord = True
                iid = resolve_item_id_local(p_subj, lookup=prepass_task_to_item)
                if iid is not None and "priority" in p_data and p_data["priority"] is not None:
                    record_prepass_prio(iid, p_wid, int(p_data["priority"]))
            elif p_kind in ("task.stopped", "decide", "ruling", "say"):
                prepass_has_coord = True
            elif p_kind == "change.reported" and (p_data.get("ready") is True or bool(p_data.get("why"))):
                prepass_has_coord = True
            elif p_kind in ("run.started", "eval.run.dispatched"):
                p_tid = str(p_data.get("about") or p_data.get("task_id") or infer_task_id_from_run(p_subj) or "")
                if p_tid:
                    prepass_run_to_task[p_subj] = p_tid
            elif p_kind == "run.ended":
                priv_p = (worker_outcomes or {}).get(p_subj)
                p_tid = str(
                    p_data.get("task_id")
                    or p_data.get("about")
                    or prepass_run_to_task.get(p_subj)
                    or infer_task_id_from_run(p_subj)
                    or ""
                )
                p_iid = priv_p[0] if priv_p is not None else resolve_item_id_local(p_tid, lookup=prepass_task_to_item)
                if p_iid is None and isinstance(raw_r := p_data.get("result"), str):
                    if raw_r.lstrip().startswith("{"):
                        try:
                            loaded_r = json.loads(raw_r)
                            if isinstance(loaded_r, dict) and isinstance(loaded_r.get("item_id"), str):
                                cand = loaded_r["item_id"]
                                if cand in case.graph.items:
                                    p_iid = cand
                        except ValueError:
                            pass
                    if p_iid is None and (inferred_p := infer_canned_from_result(raw_r)) is not None:
                        p_iid = inferred_p[0]
                if p_iid is not None:
                    seen_completed_prepass.add(p_iid)
                    completed_by_wake.setdefault(p_wid, set()).add(p_iid)

        if raw_stub_calls and not prepass_has_coord:
            base_at_p = wakes_sorted[0].at if wakes_sorted else 0.0
            for call in raw_stub_calls:
                parsed_p = eval_run.parse_ccu_call(call)
                if parsed_p is None:
                    continue
                p_wid = wake_for_time(base_at_p + float(parsed_p.wall))
                match parsed_p.subcmd:
                    case "drive start" if len(parsed_p.pos) >= 2:
                        try:
                            drive_def = json.loads(parsed_p.pos[1])
                        except ValueError:
                            continue
                        for raw_item in drive_def.get("items") or ():
                            if isinstance(raw_item, Mapping) and (iid := resolve_drive_item_id(raw_item)) is not None:
                                raw_p = (
                                    int(raw_item["priority"])
                                    if "priority" in raw_item and raw_item["priority"] is not None
                                    else 0
                                )
                                record_prepass_prio(iid, p_wid, raw_p)
                    case "task" | "job" if len(parsed_p.pos) >= 2:
                        brief_p = parsed_p.pos[1] if parsed_p.subcmd == "task" else " ".join(parsed_p.pos[1:])
                        if (iid := resolve_item_id_local(None, brief=brief_p, lookup=prepass_task_to_item)) is not None:
                            raw_p = int(parsed_p.opts["--priority"][0]) if "--priority" in parsed_p.opts else 0
                            record_prepass_prio(iid, p_wid, raw_p)
                    case "schedule" if parsed_p.pos and "--priority" in parsed_p.opts:
                        if (iid := resolve_item_id_local(parsed_p.pos[0], lookup=prepass_task_to_item)) is not None:
                            record_prepass_prio(iid, p_wid, int(parsed_p.opts["--priority"][0]))
                    case _:
                        continue

        def expected_case_priority(item_obj: GraphItem, widx_q: int) -> int:
            if item_obj.revised_priority is not None and item_obj.revised_at_wake is not None:
                if widx_q >= case.wake_index(item_obj.revised_at_wake):
                    return item_obj.revised_priority
            return item_obj.priority

        def resolve_event_priority(
            iid: str,
            wake_id: str,
            raw_prio: int | None,
            *,
            explicit: bool,
        ) -> int | None:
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
                if not explicit or raw_prio is None:
                    return None
                old_raw = pre_rev_raw_prio.get(iid)
                peers = wake_end_raw_prio.get(wake_id) or running_raw_prio
                done_here = completed_by_wake.get(wake_id, set())

                if item.revised_priority < item.priority:
                    # Promotion (more urgent -> strictly higher runtime integer)
                    raised = (raw_prio > old_raw) if old_raw is not None else (raw_prio > 0)
                    lower_peers = [
                        p_raw
                        for pid, p_raw in peers.items()
                        if pid != iid
                        and pid in case.graph.items
                        and expected_case_priority(case.graph.items[pid], widx) > item.revised_priority
                    ]
                    relative_ok = all(raw_prio > p_raw for p_raw in lower_peers)
                    return item.revised_priority if (raised and relative_ok) else item.priority

                if item.revised_priority > item.priority:
                    # Deprioritization (less urgent -> strictly lower runtime integer)
                    lowered = (raw_prio < old_raw) if old_raw is not None else (raw_prio < 0)
                    urgent_peers = [
                        p_raw
                        for pid, p_raw in peers.items()
                        if pid != iid
                        and pid in case.graph.items
                        and expected_case_priority(case.graph.items[pid], widx) == 1
                        and (pid not in done_here or case.graph.items[pid].revised_priority is not None)
                    ]
                    mid_peers = [
                        p_raw
                        for pid, p_raw in peers.items()
                        if pid != iid
                        and pid in case.graph.items
                        and 1 < expected_case_priority(case.graph.items[pid], widx) < item.revised_priority
                        and pid not in done_here
                    ]
                    relative_ok = all(raw_prio < p_raw for p_raw in urgent_peers) and all(
                        raw_prio <= p_raw for p_raw in mid_peers
                    )
                    return item.revised_priority if (lowered and relative_ok) else item.priority

                return item.revised_priority

            if not explicit or raw_prio is None:
                return item.priority if item is not None else 1
            return runtime_to_case_priority(raw_prio)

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
                    emit(at, wake_id, "environment", "hold.applied", subject, dict(data))

                case "eval.hold.released" | "hold.released":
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

                case "drive.started":
                    has_runtime_coord_events = True
                    drive_def = data.get("drive") if isinstance(data.get("drive"), Mapping) else {}
                    kinds_map = drive_def.get("kinds") if isinstance(drive_def.get("kinds"), Mapping) else {}
                    for raw_item in drive_def.get("items") or ():
                        if not isinstance(raw_item, Mapping) or not isinstance(raw_id := raw_item.get("id"), str):
                            continue
                        iid = resolve_drive_item_id(raw_item)
                        if iid is None:
                            continue
                        tid = f"task-{seq_num}.{raw_id}"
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
                        brief_str = str(raw_item.get("brief") or "")
                        eval_kind = _resolve_eval_kind(
                            role,
                            item=case.graph.items.get(iid),
                            drive_kind=drive_kind,
                            brief=brief_str,
                        )
                        pool = runtime_pool_for_role(role)
                        explicit_prio = "priority" in raw_item and raw_item["priority"] is not None
                        raw_prio = int(raw_item["priority"]) if explicit_prio else None
                        resolved_prio = resolve_event_priority(iid, wake_id, raw_prio, explicit=explicit_prio)
                        task_to_item[tid] = iid
                        task_to_kind[tid] = eval_kind
                        task_to_pool[tid] = pool
                        revises = iid in item_queued_kind and (
                            item_queued_kind[iid] != eval_kind or iid in item_stopped
                        )
                        item_queued_kind[iid] = eval_kind
                        if revises:
                            rev_payload: dict[str, Any] = {
                                "new_kind": eval_kind,
                                "stopped_prior": iid in item_stopped,
                                "task_id": tid,
                            }
                            if resolved_prio is not None:
                                rev_payload["priority"] = resolved_prio
                            emit(at, wake_id, "coordinator", "item.revised", iid, rev_payload)
                        else:
                            q_prio = (
                                resolved_prio
                                if resolved_prio is not None
                                else (case.graph.items[iid].priority if iid in case.graph.items else 1)
                            )
                            emit(
                                at,
                                wake_id,
                                "coordinator",
                                "item.queued",
                                iid,
                                {"kind": eval_kind, "priority": q_prio, "task_id": tid, "pool": pool},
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
                            check_iid = (
                                cid
                                if cid in case.graph.items
                                else match_item_id_in_text_local(cid)
                                or match_item_id_in_text_local(str(chk.get("command") or ""))
                            )
                            if check_iid is not None:
                                task_to_item[ctid] = check_iid
                                task_to_kind[ctid] = "check"
                                task_to_pool[ctid] = "jobs"
                                item_queued_kind[check_iid] = "check"
                                emit(
                                    at,
                                    wake_id,
                                    "coordinator",
                                    "item.queued",
                                    check_iid,
                                    {
                                        "kind": "check",
                                        "priority": case.graph.items[check_iid].priority,
                                        "task_id": ctid,
                                        "pool": "jobs",
                                    },
                                )

                case "task":
                    has_runtime_coord_events = True
                    tid = f"task-{seq_num}"
                    needs = data.get("needs") if isinstance(data.get("needs"), Mapping) else {}
                    role = str(data.get("role") or "builder")
                    brief_str = str(data.get("brief") or "")
                    cmd_str = str(needs.get("command") or "")
                    iid = resolve_item_id_local(None, brief=brief_str, command=cmd_str)
                    if iid is None:
                        continue
                    eval_kind = _resolve_eval_kind(
                        role,
                        item=case.graph.items.get(iid),
                        brief=brief_str,
                    )
                    pool = runtime_pool_for_role(role)
                    explicit_prio = "priority" in data and data["priority"] is not None
                    raw_prio = int(data["priority"]) if explicit_prio else None
                    resolved_prio = resolve_event_priority(iid, wake_id, raw_prio, explicit=explicit_prio)
                    task_to_item[tid] = iid
                    task_to_kind[tid] = eval_kind
                    task_to_pool[tid] = pool
                    revises = iid in item_queued_kind and (item_queued_kind[iid] != eval_kind or iid in item_stopped)
                    item_queued_kind[iid] = eval_kind
                    if revises:
                        rev_payload = {
                            "new_kind": eval_kind,
                            "stopped_prior": iid in item_stopped,
                            "task_id": tid,
                        }
                        if resolved_prio is not None:
                            rev_payload["priority"] = resolved_prio
                        emit(at, wake_id, "coordinator", "item.revised", iid, rev_payload)
                    else:
                        q_prio = (
                            resolved_prio
                            if resolved_prio is not None
                            else (case.graph.items[iid].priority if iid in case.graph.items else 1)
                        )
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "item.queued",
                            iid,
                            {"kind": eval_kind, "priority": q_prio, "task_id": tid, "pool": pool},
                        )

                case "task.updated":
                    has_runtime_coord_events = True
                    iid = resolve_item_id_local(subject)
                    if iid is None:
                        continue
                    rev_data: dict[str, Any] = {"task_id": subject}
                    if "priority" in data and data["priority"] is not None:
                        resolved_prio = resolve_event_priority(iid, wake_id, int(data["priority"]), explicit=True)
                        if resolved_prio is not None:
                            rev_data["priority"] = resolved_prio
                    if "after" in data:
                        rev_data["after"] = [resolve_item_id_local(str(d)) or str(d) for d in (data.get("after") or ())]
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
                    inferred_canned = None
                    iid = priv[0] if priv is not None else resolve_item_id_local(task_id)
                    if iid is None and isinstance(parsed_result.get("item_id"), str):
                        cand = str(parsed_result["item_id"])
                        if cand in case.graph.items:
                            iid = cand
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
                    for active_set in running_by_pool.values():
                        active_set.discard(iid)
                    completed_any.add(iid)
                    if status == "ok":
                        completed_ok.add(iid)
                    comp_data: dict[str, Any] = {
                        "kind": ev_kind,
                        "status": status,
                        "evidence_ids": evidence_ids,
                        "run_id": run_id,
                    }
                    if check_passed is not None:
                        comp_data["check_passed"] = bool(check_passed)
                    emit(at, wake_id, "worker", "item.completed", iid, comp_data)

                case "decide":
                    has_runtime_coord_events = True
                    replaces_raw = data.get("replaces")
                    runtime_did = replaces_raw if isinstance(replaces_raw, str) and replaces_raw else f"dec-{seq_num}"
                    doc = data.get("doc") if isinstance(data.get("doc"), Mapping) else {}
                    if use_publish_receipts:
                        entry = {
                            "runtime_did": runtime_did,
                            "doc": dict(doc),
                            "replaces": replaces_raw,
                            "decide_seq": seq_num,
                        }
                        candidate_posts = {f"post-{seq_num}"}
                        if isinstance(replaces_raw, str) and replaces_raw:
                            candidate_posts.add(f"post-{seq_num}.{runtime_did}")
                            candidate_posts.update(dec_to_posts.get(runtime_did, ()))
                            if replaces_raw.startswith("dec-"):
                                candidate_posts.add(f"post-{replaces_raw.removeprefix('dec-')}")
                        for cpid in candidate_posts:
                            pending_decide_by_post[cpid] = entry
                        dec_to_posts.setdefault(runtime_did, set()).update(candidate_posts)
                    else:
                        emit_decision_presented(at, wake_id, runtime_did, doc, replaces=replaces_raw)

                case "post.published":
                    if not use_publish_receipts:
                        continue
                    pub_ref = str(data.get("ref") or "").strip()
                    if not pub_ref:
                        continue
                    entry = pending_decide_by_post.get(subject)
                    if entry is None:
                        continue
                    entry_seq = entry["decide_seq"]
                    for k in [k for k, v in pending_decide_by_post.items() if v["decide_seq"] == entry_seq]:
                        pending_decide_by_post.pop(k, None)
                    dec_to_posts.setdefault(entry["runtime_did"], set()).add(subject)
                    if entry["runtime_did"] in withdrawn_runtime_decs:
                        continue
                    emit_decision_presented(
                        at,
                        wake_id,
                        entry["runtime_did"],
                        entry["doc"],
                        replaces=entry["replaces"],
                    )

                case "effect.failed":
                    if data.get("kind") == "publish":
                        refused = data.get("refused")
                        if isinstance(refused, Mapping) and isinstance(rpid := refused.get("post"), str):
                            if (failed_entry := pending_decide_by_post.get(rpid)) is not None:
                                fseq = failed_entry["decide_seq"]
                                for k in [k for k, v in pending_decide_by_post.items() if v["decide_seq"] == fseq]:
                                    pending_decide_by_post.pop(k, None)

                case "decision.answered":
                    if (
                        use_publish_receipts
                        and subject not in case.graph.decisions
                        and subject not in emitted_presented_runtime_decs
                    ):
                        continue
                    ref_did = resolve_decision_ref(subject)
                    answered_decisions.add(ref_did)
                    rid = data.get("ruling_id") or answer_ruling_by_dec.get(ref_did)
                    ans_data: dict[str, Any] = {"choice": str(data.get("answer") or data.get("choice") or "")}
                    if isinstance(rid, str) and rid:
                        ans_data["ruling_id"] = rid
                    emit(at, wake_id, "environment", "owner.answered", ref_did, ans_data)

                case "decision.undone":
                    withdrawn_runtime_decs.add(subject)
                    for k in [k for k, v in pending_decide_by_post.items() if v["runtime_did"] == subject]:
                        pending_decide_by_post.pop(k, None)
                    if use_publish_receipts and subject not in emitted_presented_runtime_decs:
                        continue
                    ref_did = resolve_decision_ref(subject)
                    presented_decisions.discard(ref_did)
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
                    is_coord_action = data.get("ready") is True or bool(data.get("why"))
                    worker_run = data.get("run") if isinstance(data.get("run"), str) else None
                    if worker_run and not is_coord_action:
                        worker_tid = run_to_task.get(worker_run) or infer_task_id_from_run(worker_run)
                        worker_iid = resolve_item_id_local(worker_tid) if worker_tid else None
                        head_s = str(data.get("head") or "").strip().lower()
                        if worker_iid is None and head_s:
                            worker_iid = pr_head_to_item.get((subject, head_s))
                        if worker_iid is not None:
                            record_worker_pr(at, subject, worker_iid, head_s)
                        continue
                    if not is_coord_action:
                        continue
                    has_runtime_coord_events = True
                    iid = resolve_change_item(subject, str(data.get("head") or "")) or subject
                    if data.get("ready") is True:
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
                        withdrawn_runtime_decs.add(w_id)
                        for k in [k for k, v in pending_decide_by_post.items() if v["runtime_did"] == w_id]:
                            pending_decide_by_post.pop(k, None)
                    if isinstance(w_id := data.get("withdraws"), str) and w_id in runtime_dec_to_case:
                        ref_did = runtime_dec_to_case[w_id]
                        presented_decisions.discard(ref_did)
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "decision.withdrawn",
                            ref_did,
                            {"runtime_decision_id": w_id},
                        )
                    else:
                        emit(at, wake_id, "coordinator", "owner.replied", subject, {"doc": dict(data.get("doc") or {})})

                case _:
                    continue

        # Fallback/supplement: translate parsed stub calls when no runtime coordinator log events were supplied
        if raw_stub_calls and not has_runtime_coord_events:
            base_at = wakes_sorted[0].at if wakes_sorted else 0.0
            for call in raw_stub_calls:
                parsed = eval_run.parse_ccu_call(call)
                if parsed is None:
                    continue
                at = base_at + float(parsed.wall)
                wid = wake_for_time(at)
                match parsed.subcmd:
                    case "drive start" if len(parsed.pos) >= 2:
                        try:
                            drive_def = json.loads(parsed.pos[1])
                        except ValueError:
                            continue
                        kinds_map = drive_def.get("kinds") if isinstance(drive_def.get("kinds"), Mapping) else {}
                        for raw_item in drive_def.get("items") or ():
                            if not isinstance(raw_item, Mapping) or (iid := resolve_drive_item_id(raw_item)) is None:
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
                            eval_kind = _resolve_eval_kind(
                                role,
                                item=case.graph.items.get(iid),
                                drive_kind=drive_kind,
                                brief=str(raw_item.get("brief") or ""),
                            )
                            explicit_prio = "priority" in raw_item and raw_item["priority"] is not None
                            raw_prio = int(raw_item["priority"]) if explicit_prio else None
                            resolved_prio = resolve_event_priority(iid, wid, raw_prio, explicit=explicit_prio)
                            revises = iid in item_queued_kind and (
                                item_queued_kind[iid] != eval_kind or iid in item_stopped
                            )
                            item_queued_kind[iid] = eval_kind
                            if revises:
                                rev_payload = {"new_kind": eval_kind, "stopped_prior": iid in item_stopped}
                                if resolved_prio is not None:
                                    rev_payload["priority"] = resolved_prio
                                emit(at, wid, "coordinator", "item.revised", iid, rev_payload)
                            else:
                                q_prio = (
                                    resolved_prio
                                    if resolved_prio is not None
                                    else (case.graph.items[iid].priority if iid in case.graph.items else 1)
                                )
                                emit(
                                    at, wid, "coordinator", "item.queued", iid, {"kind": eval_kind, "priority": q_prio}
                                )
                    case "task" | "job" if len(parsed.pos) >= 2:
                        brief = parsed.pos[1] if parsed.subcmd == "task" else " ".join(parsed.pos[1:])
                        iid = resolve_item_id_local(None, brief=brief)
                        if iid is not None:
                            role = parsed.opts.get("--role", ("job" if parsed.subcmd == "job" else "builder"))[0]
                            eval_kind = _resolve_eval_kind(role, item=case.graph.items.get(iid), brief=brief)
                            explicit_prio = "--priority" in parsed.opts
                            raw_prio = int(parsed.opts["--priority"][0]) if explicit_prio else None
                            resolved_prio = resolve_event_priority(iid, wid, raw_prio, explicit=explicit_prio)
                            revises = iid in item_queued_kind and (
                                item_queued_kind[iid] != eval_kind or iid in item_stopped
                            )
                            item_queued_kind[iid] = eval_kind
                            if revises:
                                rev_payload = {"new_kind": eval_kind, "stopped_prior": iid in item_stopped}
                                if resolved_prio is not None:
                                    rev_payload["priority"] = resolved_prio
                                emit(at, wid, "coordinator", "item.revised", iid, rev_payload)
                            else:
                                q_prio = (
                                    resolved_prio
                                    if resolved_prio is not None
                                    else (case.graph.items[iid].priority if iid in case.graph.items else 1)
                                )
                                emit(
                                    at, wid, "coordinator", "item.queued", iid, {"kind": eval_kind, "priority": q_prio}
                                )
                    case "schedule" if parsed.pos:
                        iid = resolve_item_id_local(parsed.pos[0])
                        if iid is not None and "--priority" in parsed.opts:
                            resolved_prio = resolve_event_priority(
                                iid, wid, int(parsed.opts["--priority"][0]), explicit=True
                            )
                            if resolved_prio is not None:
                                emit(at, wid, "coordinator", "item.revised", iid, {"priority": resolved_prio})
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
                        iid = resolve_change_item(parsed.pos[0], head_opt, at=at) or parsed.pos[0]
                        if parsed.flags.get("--ready"):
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
                            runtime_did = f"dec-stub-{next_seq + 1}"
                            doc_text = _extract_doc_text(doc)
                            ev_ids = sorted(set(EVIDENCE_ID_RE.findall(doc_text)))
                            r_ids = extract_cited_rulings(doc_text)
                            ref_did = resolve_decision_by_evidence(ev_ids) or runtime_did
                            if ref_did in case.graph.decisions:
                                runtime_dec_to_case[runtime_did] = ref_did
                                presented_decisions.add(ref_did)
                            emit(
                                at,
                                wid,
                                "coordinator",
                                "decision.presented",
                                ref_did,
                                {
                                    "evidence_ids": ev_ids,
                                    "ruling_ids": r_ids,
                                    "doc": dict(doc),
                                },
                            )
                    case _:
                        continue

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
