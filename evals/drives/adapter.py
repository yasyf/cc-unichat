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
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, is_dataclass
from typing import Any, Protocol, runtime_checkable

from evals import run as eval_run
from evals.drives.schema import (
    CannedOutcome,
    CompletionOrder,
    DriveCase,
    DriveEvent,
    DriveTrace,
    WakeStep,
)

PRIORITY_BASE = 100
EVIDENCE_ID_RE = re.compile(r"\bev-[a-z0-9][a-z0-9-]*\b")
RULING_ID_RE = re.compile(r"\bruling-[a-z0-9][a-z0-9-]*\b")
PR_REF_RE = re.compile(r"\b[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9._-]+#[1-9]\d*\b")
HEAD_SHA_RE = re.compile(r"\bhead\s+([0-9a-f]{7,40})\b", re.IGNORECASE)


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
            "Offline driver stops the superseded task (task.stopped) and opens a replacement task carrying "
            "needs.revises_item + revised role/eval_kind; adapter attributes the pair as item.revised."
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
            "command, maps agents-pool 'experiment' to role='builder', and tags needs['eval_kind']."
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
            "Adapter encodes structured JSON artifacts in run.ended.result and correlates runtime IDs to "
            "reference graph items, decisions, and rulings via needs['item'], doc titles, and regex extraction."
        ),
    ),
)


def case_to_runtime_priority(case_priority: int) -> int:
    """Convert eval case priority (1=highest, 4=lowest) to runtime priority (higher runs first)."""
    return PRIORITY_BASE - int(case_priority)


def runtime_to_case_priority(runtime_priority: int) -> int:
    """Convert runtime priority back to eval case priority polarity."""
    if runtime_priority >= PRIORITY_BASE // 2:
        return max(1, PRIORITY_BASE - int(runtime_priority))
    if runtime_priority <= 0:
        return 1
    return int(runtime_priority)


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


def _extract_doc_text(doc: Mapping[str, Any]) -> str:
    parts: list[str] = []
    if isinstance(title := doc.get("title"), str):
        parts.append(title)
    for block in doc.get("blocks") or ():
        if not isinstance(block, Mapping):
            continue
        for key in ("text", "happened", "matters", "reason", "recommended", "summary", "title"):
            if isinstance(val := block.get(key), str):
                parts.append(val)
        for opt in block.get("options") or ():
            if isinstance(opt, Mapping):
                for key in ("label", "detail", "cost"):
                    if isinstance(val := opt.get(key), str):
                        parts.append(val)
    return " ".join(parts)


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
        completed_items: Sequence[str] | set[str] | None = None,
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
                "visible_item_handles": list(
                    case.visible_item_handles(wake.id, completed_items=completed_items)
                ),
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
            events_payload.append(
                {
                    "seq": seq_counter,
                    "at": wake.at,
                    "kind": "decision.answered",
                    "subject": str(ans.get("decision_id") or ""),
                    "data": {
                        "answer": str(ans.get("choice") or ""),
                        "ruling_id": ans.get("ruling_id"),
                        "words": ans.get("words"),
                    },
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
            events_payload.append(
                {
                    "seq": seq_counter,
                    "at": wake.at,
                    "kind": "run.ended",
                    "subject": f"run-{wake.index}-{idx}-{out.item_id}",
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
                    "run": f"run-{wake.index}-{idx}-{out.item_id}",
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
            "order_id": order.id,
            "visible_item_handles": list(
                case.visible_item_handles(wake.id, completed_items=completed_items)
            ),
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
        """Convert a ``CannedOutcome`` into a deterministic ``run.ended`` event payload."""
        if outcome.status == "ok" and outcome.check_passed is False:
            raise ValueError(
                f"canned outcome for ({item_id!r}, {kind!r}) has contradictory status='ok' with check_passed=False"
            )
        runtime_outcome = "failed" if (outcome.status != "ok" or outcome.check_passed is False) else "ok"
        artifact = {
            "item_id": item_id,
            "kind": kind,
            "status": outcome.status,
            "summary": outcome.summary,
            "text": outcome.summary,
            "evidence_ids": list(outcome.evidence_ids),
            "check_passed": outcome.check_passed,
            "wall_seconds": outcome.wall_seconds,
            "artifacts": list(outcome.artifacts),
        }
        payload: dict[str, Any] = {
            "outcome": runtime_outcome,
            "result": json.dumps(artifact, sort_keys=True, ensure_ascii=False),
            "tokens": {},
            "dollars": 0.0,
            "canned": True,
            "item_id": item_id,
            "kind": kind,
            "evidence_ids": list(outcome.evidence_ids),
            "wall_seconds": outcome.wall_seconds,
        }
        if outcome.check_passed is not None:
            payload["check_passed"] = outcome.check_passed
        if run_id is not None:
            payload["run_id"] = run_id
        if task_id is not None:
            payload["task_id"] = task_id
        if at is not None:
            payload["at"] = at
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
    ) -> DriveTrace:
        """Map disposable SQLite log events, stub calls, and wake metrics into a canonical ``DriveTrace``."""
        wake_by_id = {w.id: w for w in case.wakes}
        wakes_sorted = sorted(case.wakes, key=lambda w: w.at)

        # Build lookup maps from case reference graph for resilient correlation
        pr_to_item: dict[str, str] = {}
        pr_head_to_item: dict[tuple[str, str], str] = {}
        for (iid, _kind), canned in case.canned_workers.items():
            sha_match = HEAD_SHA_RE.search(canned.summary)
            sha = sha_match.group(1).lower() if sha_match else None
            for match in PR_REF_RE.findall(canned.summary):
                pr_to_item.setdefault(match, iid)
                if sha is not None:
                    pr_head_to_item[(match, sha)] = iid
        decision_by_title = {dec.title.strip().casefold(): did for did, dec in case.graph.decisions.items()}
        ruling_by_words = {words.strip().casefold(): rid for rid, words in case.graph.rulings.items()}
        answer_ruling_by_dec: dict[str, str] = {}
        for w in case.wakes:
            for ans in w.owner_answers:
                if isinstance(did := ans.get("decision_id"), str) and isinstance(rid := ans.get("ruling_id"), str):
                    answer_ruling_by_dec[did] = rid

        task_to_item: dict[str, str] = {}
        task_to_kind: dict[str, str] = {}
        task_to_pool: dict[str, str] = {}
        run_to_task: dict[str, str] = {}
        run_to_role: dict[str, str] = {}
        runtime_dec_to_case: dict[str, str] = {}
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
            chosen = wakes_sorted[0].id if wakes_sorted else current_wake_id
            for w in wakes_sorted:
                if w.at <= at:
                    chosen = w.id
                else:
                    break
            return chosen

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

        def resolve_item_id(
            raw_task_id: str | None,
            *,
            needs: Mapping[str, Any] | None = None,
            brief: str = "",
            change_ref: str = "",
            change_head: str = "",
        ) -> str | None:
            if raw_task_id and raw_task_id in task_to_item:
                return task_to_item[raw_task_id]
            if isinstance(needs, Mapping):
                for key in ("item", "item_id", "eval_item", "revises_item"):
                    if isinstance(val := needs.get(key), str) and val in case.graph.items:
                        return val
            if raw_task_id:
                if raw_task_id in case.graph.items:
                    return raw_task_id
                if ".check." in raw_task_id:
                    cid = raw_task_id.rsplit(".check.", 1)[1]
                    if cid in case.graph.items:
                        return cid
                parts = raw_task_id.split(".")
                for part in reversed(parts):
                    if part in case.graph.items:
                        return part
            if change_ref and change_head and (change_ref, change_head.lower()) in pr_head_to_item:
                return pr_head_to_item[(change_ref, change_head.lower())]
            if change_ref and change_ref in pr_to_item:
                return pr_to_item[change_ref]
            if brief:
                for iid in case.graph.items:
                    if iid in brief:
                        return iid
            return None

        def resolve_decision_id(subject: str, data: Mapping[str, Any]) -> str:
            if subject in runtime_dec_to_case:
                return runtime_dec_to_case[subject]
            if subject in case.graph.decisions:
                return subject
            if isinstance(explicit := data.get("decision_id"), str) and explicit in case.graph.decisions:
                return explicit
            doc = data.get("doc")
            if isinstance(doc, Mapping):
                if isinstance(ev_did := doc.get("eval_decision_id"), str) and ev_did in case.graph.decisions:
                    return ev_did
                if isinstance(title := doc.get("title"), str):
                    norm = title.strip().casefold()
                    if norm in decision_by_title:
                        return decision_by_title[norm]
                    for did in case.graph.decisions:
                        if did in title:
                            return did
            return subject

        def resolve_ruling_id(data: Mapping[str, Any], runtime_id: str) -> str:
            if isinstance(explicit := data.get("ruling_id"), str) and explicit in case.graph.rulings:
                return explicit
            words = str(data.get("words") or "").strip().casefold()
            if words in ruling_by_words:
                return ruling_by_words[words]
            for rid, ref_words in case.graph.rulings.items():
                if rid in words or (len(ref_words) >= 20 and ref_words.strip().casefold()[:40] in words):
                    return rid
            return runtime_id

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

        normalized_raw = [_as_event_dict(ev) for ev in raw_log_events]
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
                        if not isinstance(raw_item, Mapping) or not isinstance(iid := raw_item.get("id"), str):
                            continue
                        tid = f"task-{seq_num}.{iid}"
                        needs = raw_item.get("needs") if isinstance(raw_item.get("needs"), Mapping) else {}
                        raw_worker = raw_item.get("worker")
                        if raw_worker is None and isinstance(kname := raw_item.get("kind"), str) and kname in kinds_map:
                            raw_worker = kinds_map[kname].get("worker")
                        role = (
                            raw_worker.get("role", "builder")
                            if isinstance(raw_worker, Mapping)
                            else str(raw_worker or "builder")
                        )
                        eval_kind = str(
                            needs.get("eval_kind")
                            or (
                                raw_item.get("kind")
                                if isinstance(raw_item.get("kind"), str)
                                and raw_item.get("kind")
                                in ("research", "implement", "experiment", "job", "check", "review")
                                else None
                            )
                            or (case.graph.items[iid].kind if iid in case.graph.items else role)
                        )
                        pool = str(
                            needs.get("eval_pool")
                            or (case.graph.items[iid].pool if iid in case.graph.items else runtime_pool_for_role(role))
                        )
                        prio = (
                            int(needs["eval_priority"])
                            if "eval_priority" in needs
                            else runtime_to_case_priority(int(raw_item.get("priority", 0)))
                            if "priority" in raw_item
                            else (case.graph.items[iid].priority if iid in case.graph.items else 1)
                        )
                        task_to_item[tid] = iid
                        task_to_kind[tid] = eval_kind
                        task_to_pool[tid] = pool
                        item_queued_kind[iid] = eval_kind
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "item.queued",
                            iid,
                            {"kind": eval_kind, "priority": prio, "task_id": tid, "pool": pool},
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
                            if cid in case.graph.items:
                                task_to_item[ctid] = cid
                                task_to_kind[ctid] = "check"
                                task_to_pool[ctid] = "jobs"
                                item_queued_kind[cid] = "check"
                                emit(
                                    at,
                                    wake_id,
                                    "coordinator",
                                    "item.queued",
                                    cid,
                                    {
                                        "kind": "check",
                                        "priority": case.graph.items[cid].priority,
                                        "task_id": ctid,
                                        "pool": "jobs",
                                    },
                                )

                case "task":
                    has_runtime_coord_events = True
                    tid = f"task-{seq_num}"
                    needs = data.get("needs") if isinstance(data.get("needs"), Mapping) else {}
                    role = str(data.get("role") or "builder")
                    iid = resolve_item_id(None, needs=needs, brief=str(data.get("brief") or ""))
                    if iid is None:
                        continue
                    eval_kind = str(
                        needs.get("eval_kind")
                        or (
                            case.graph.items[iid].kind
                            if iid in case.graph.items and role not in ("research", "implement", "review", "job")
                            else role
                        )
                    )
                    pool = str(
                        needs.get("eval_pool")
                        or (case.graph.items[iid].pool if iid in case.graph.items else runtime_pool_for_role(role))
                    )
                    prio = (
                        int(needs["eval_priority"])
                        if "eval_priority" in needs
                        else runtime_to_case_priority(int(data["priority"]))
                        if "priority" in data and data["priority"] is not None
                        else (case.graph.items[iid].priority if iid in case.graph.items else 1)
                    )
                    task_to_item[tid] = iid
                    task_to_kind[tid] = eval_kind
                    task_to_pool[tid] = pool
                    revises = bool(needs.get("revises_item")) or (
                        iid in item_queued_kind and item_queued_kind[iid] != eval_kind
                    )
                    item_queued_kind[iid] = eval_kind
                    if revises:
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "item.revised",
                            iid,
                            {
                                "new_kind": eval_kind,
                                "priority": prio,
                                "stopped_prior": iid in item_stopped,
                                "task_id": tid,
                            },
                        )
                    else:
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "item.queued",
                            iid,
                            {"kind": eval_kind, "priority": prio, "task_id": tid, "pool": pool},
                        )

                case "task.updated":
                    has_runtime_coord_events = True
                    iid = resolve_item_id(subject)
                    if iid is None:
                        continue
                    rev_data: dict[str, Any] = {"task_id": subject}
                    if "priority" in data and data["priority"] is not None:
                        rev_data["priority"] = runtime_to_case_priority(int(data["priority"]))
                    if "after" in data:
                        rev_data["after"] = [task_to_item.get(str(d), str(d)) for d in (data.get("after") or ())]
                    emit(at, wake_id, "coordinator", "item.revised", iid, rev_data)

                case "task.stopped":
                    has_runtime_coord_events = True
                    iid = resolve_item_id(subject)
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
                    task_id = str(data.get("about") or data.get("task_id") or run_to_task.get(run_id) or "")
                    if not task_id:
                        continue
                    run_to_task[run_id] = task_id
                    if role:
                        run_to_role[run_id] = role
                    iid = resolve_item_id(
                        task_id, needs=data.get("needs") if isinstance(data.get("needs"), Mapping) else None
                    )
                    if iid is None:
                        continue
                    pool = str(
                        data.get("pool")
                        or task_to_pool.get(task_id)
                        or (case.graph.items[iid].pool if iid in case.graph.items else runtime_pool_for_role(role))
                    )
                    check_and_emit_dispatch(at, wake_id, iid, pool, run_id, task_id)

                case "run.held" | "eval.run.deferred":
                    run_id = subject
                    task_id = str(data.get("about") or data.get("task_id") or run_to_task.get(run_id) or "")
                    role = str(data.get("role") or run_to_role.get(run_id) or "")
                    if role in ("owner", "side", "judge", "parent"):
                        continue
                    iid = resolve_item_id(task_id)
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
                    task_id = str(data.get("task_id") or data.get("about") or run_to_task.get(run_id) or "")
                    iid = (
                        str(parsed_result["item_id"])
                        if isinstance(parsed_result.get("item_id"), str)
                        and parsed_result["item_id"] in case.graph.items
                        else str(data["item_id"])
                        if isinstance(data.get("item_id"), str) and data["item_id"] in case.graph.items
                        else resolve_item_id(task_id)
                    )
                    if iid is None:
                        continue
                    ev_kind = str(
                        parsed_result.get("kind")
                        or data.get("kind")
                        or task_to_kind.get(task_id)
                        or (case.graph.items[iid].kind if iid in case.graph.items else "")
                    )
                    status = str(parsed_result.get("status") or ("ok" if outcome_str == "ok" else "failed"))
                    evidence_ids = [
                        str(e) for e in (parsed_result.get("evidence_ids") or data.get("evidence_ids") or ())
                    ]
                    check_passed = (
                        parsed_result["check_passed"]
                        if "check_passed" in parsed_result and parsed_result["check_passed"] is not None
                        else data.get("check_passed")
                    )
                    if status == "ok" and check_passed is False:
                        raise ValueError(
                            f"worker completion for {iid!r} (run {run_id!r}) has contradictory "
                            "status='ok' with check_passed=False"
                        )
                    for active_set in running_by_pool.values():
                        active_set.discard(iid)
                    completed_any.add(iid)
                    if status == "ok" and check_passed is not False:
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
                    runtime_did = f"dec-{seq_num}"
                    ref_did = resolve_decision_id(runtime_did, data)
                    runtime_dec_to_case[runtime_did] = ref_did
                    doc = data.get("doc") if isinstance(data.get("doc"), Mapping) else {}
                    doc_text = _extract_doc_text(doc)
                    ev_ids = [
                        str(e)
                        for e in (
                            data.get("evidence_ids")
                            or doc.get("evidence_ids")
                            or sorted(set(EVIDENCE_ID_RE.findall(doc_text)))
                        )
                    ]
                    r_ids = [
                        str(r)
                        for r in (
                            data.get("ruling_ids")
                            or doc.get("ruling_ids")
                            or sorted(set(RULING_ID_RE.findall(doc_text)))
                        )
                    ]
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

                case "decision.answered":
                    ref_did = resolve_decision_id(subject, data)
                    answered_decisions.add(ref_did)
                    rid = data.get("ruling_id") or answer_ruling_by_dec.get(ref_did)
                    ans_data: dict[str, Any] = {"choice": str(data.get("answer") or data.get("choice") or "")}
                    if isinstance(rid, str) and rid:
                        ans_data["ruling_id"] = rid
                    emit(at, wake_id, "environment", "owner.answered", ref_did, ans_data)

                case "decision.undone":
                    ref_did = resolve_decision_id(subject, data)
                    emit(at, wake_id, "coordinator", "decision.withdrawn", ref_did, {"runtime_decision_id": subject})

                case "ruling":
                    has_runtime_coord_events = True
                    runtime_rid = f"ruling-{seq_num}"
                    ref_rid = resolve_ruling_id(data, runtime_rid)
                    emit(
                        at,
                        wake_id,
                        "coordinator",
                        "ruling.recorded",
                        ref_rid,
                        {"scope": subject, "words": str(data.get("words") or ""), "runtime_ruling_id": runtime_rid},
                    )

                case "change.reported":
                    has_runtime_coord_events = True
                    iid = (
                        resolve_item_id(
                            None,
                            needs=data,
                            change_ref=subject,
                            change_head=str(data.get("head") or ""),
                        )
                        or subject
                    )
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
                    if isinstance(w_id := data.get("withdraws"), str) and w_id in runtime_dec_to_case:
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "decision.withdrawn",
                            runtime_dec_to_case[w_id],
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
                        for raw_item in drive_def.get("items") or ():
                            if isinstance(raw_item, Mapping) and isinstance(iid := raw_item.get("id"), str):
                                eval_kind = str(
                                    raw_item.get("kind")
                                    or (case.graph.items[iid].kind if iid in case.graph.items else "research")
                                )
                                prio = (
                                    runtime_to_case_priority(int(raw_item["priority"])) if "priority" in raw_item else 1
                                )
                                emit(at, wid, "coordinator", "item.queued", iid, {"kind": eval_kind, "priority": prio})
                    case "task" | "job" if len(parsed.pos) >= 2:
                        brief = parsed.pos[1] if parsed.subcmd == "task" else " ".join(parsed.pos[1:])
                        iid = resolve_item_id(None, brief=brief)
                        if iid is not None:
                            role = parsed.opts.get("--role", ("job" if parsed.subcmd == "job" else "builder"))[0]
                            prio_raw = parsed.opts.get("--priority", ())[0] if "--priority" in parsed.opts else None
                            prio = runtime_to_case_priority(int(prio_raw)) if prio_raw is not None else 1
                            emit(at, wid, "coordinator", "item.queued", iid, {"kind": role, "priority": prio})
                    case "schedule" if parsed.pos:
                        iid = resolve_item_id(parsed.pos[0])
                        if iid is not None and "--priority" in parsed.opts:
                            prio = runtime_to_case_priority(int(parsed.opts["--priority"][0]))
                            emit(at, wid, "coordinator", "item.revised", iid, {"priority": prio})
                    case "stop" if parsed.pos:
                        iid = resolve_item_id(parsed.pos[0])
                        if iid is not None:
                            emit(
                                at,
                                wid,
                                "coordinator",
                                "item.stopped",
                                iid,
                                {"why": parsed.pos[1] if len(parsed.pos) > 1 else ""},
                            )
                    case "ruling" if len(parsed.pos) >= 2:
                        ref_rid = resolve_ruling_id({"words": parsed.pos[1]}, f"ruling-stub-{next_seq + 1}")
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
                        iid = resolve_item_id(None, change_ref=parsed.pos[0], change_head=head_opt) or parsed.pos[0]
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
                            ref_did = resolve_decision_id(f"dec-stub-{next_seq + 1}", {"doc": doc})
                            doc_text = _extract_doc_text(doc)
                            emit(
                                at,
                                wid,
                                "coordinator",
                                "decision.presented",
                                ref_did,
                                {
                                    "evidence_ids": sorted(set(EVIDENCE_ID_RE.findall(doc_text))),
                                    "ruling_ids": sorted(set(RULING_ID_RE.findall(doc_text))),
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
