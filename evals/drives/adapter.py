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
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, is_dataclass
from typing import Any, Protocol, runtime_checkable

from evals import run as eval_run
from evals.drives.metrics import ReactiveCheckPair, reactive_check_pairs
from evals.drives.schema import (
    VALID_ITEM_KINDS,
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


def infer_item_eval_kind(
    case: DriveCase,
    item_id: str,
    role: str,
    *,
    needs: Mapping[str, Any] | None = None,
    explicit_kind: Any = None,
    reactive_recheck_handles: frozenset[str] = frozenset(),
    reactive_neutral_handles: frozenset[str] = frozenset(),
) -> str:
    if isinstance(needs, Mapping) and isinstance(ek := needs.get("eval_kind"), str) and ek:
        return ek
    if isinstance(explicit_kind, str) and explicit_kind in VALID_ITEM_KINDS:
        return explicit_kind
    if role in ("implement", "research", "review"):
        return role
    if role == "job":
        if item_id in reactive_recheck_handles:
            return "check"
        if item_id in case.graph.items and case.graph.items[item_id].kind in ("check", "experiment", "job"):
            return case.graph.items[item_id].kind
        return "job"
    if item_id in case.graph.items and item_id not in reactive_neutral_handles:
        return case.graph.items[item_id].kind
    return role


def infer_item_pool(
    case: DriveCase,
    item_id: str,
    role: str,
    *,
    needs: Mapping[str, Any] | None = None,
    reactive_handles: frozenset[str] = frozenset(),
) -> str:
    if isinstance(needs, Mapping) and isinstance(ep := needs.get("eval_pool"), str) and ep:
        return ep
    if item_id in reactive_handles and role:
        return runtime_pool_for_role(role)
    if item_id in case.graph.items:
        return case.graph.items[item_id].pool
    return runtime_pool_for_role(role)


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
                "visible_item_handles": list(case.visible_item_handles(wake.id, completed_items=effective_completed)),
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
            "visible_item_handles": list(case.visible_item_handles(wake.id, completed_items=effective_completed)),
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
        runtime_pr_head_to_item: dict[tuple[str, str], str] = {}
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

        reactive_pairs: tuple[ReactiveCheckPair, ...] = reactive_check_pairs(case)
        reactive_neutral_handles = frozenset(h for p in reactive_pairs for h in p.neutral_handles)
        reactive_recheck_handles = frozenset(h for p in reactive_pairs for h in p.recheck_handles)
        reactive_pair_by_recheck_handle: dict[str, ReactiveCheckPair] = {
            h: p for p in reactive_pairs for h in p.recheck_handles
        }
        reactive_failed_seen: set[str] = set()
        reactive_fix_handles: dict[str, set[str]] = {p.fix_id: set() for p in reactive_pairs}
        reactive_fix_completed_ok: set[str] = set()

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
            if change_ref and change_head and (change_ref, change_head.lower()) in runtime_pr_head_to_item:
                return runtime_pr_head_to_item[(change_ref, change_head.lower())]
            if change_ref and change_head and (change_ref, change_head.lower()) in pr_head_to_item:
                return pr_head_to_item[(change_ref, change_head.lower())]
            if change_ref and change_ref in pr_to_item:
                return pr_to_item[change_ref]
            if brief:
                matches = [(brief.index(iid), iid) for iid in case.graph.items if iid in brief]
                if matches:
                    return min(matches)[1]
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
                    raw_items = [
                        ri
                        for ri in (drive_def.get("items") or ())
                        if isinstance(ri, Mapping) and isinstance(ri.get("id"), str)
                    ]
                    drive_item_ids = {str(ri["id"]) for ri in raw_items}
                    edge_deps: dict[str, list[str]] = {}
                    for edge in drive_def.get("edges") or ():
                        if (
                            isinstance(edge, Mapping)
                            and isinstance(src := edge.get("from"), str)
                            and isinstance(dst := edge.get("to"), str)
                        ):
                            edge_deps.setdefault(dst, []).append(src)
                    for raw_item in raw_items:
                        iid = str(raw_item["id"])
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
                        eval_kind = infer_item_eval_kind(
                            case,
                            iid,
                            role,
                            needs=needs,
                            explicit_kind=raw_item.get("kind"),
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
                        prio = (
                            int(needs["eval_priority"])
                            if "eval_priority" in needs
                            else runtime_to_case_priority(int(raw_item.get("priority", 0)))
                            if "priority" in raw_item
                            else (case.graph.items[iid].priority if iid in case.graph.items else 1)
                        )
                        raw_after_list = [str(d) for d in (raw_item.get("after") or ())] + edge_deps.get(iid, [])
                        resolved_after: list[str] = []
                        after_task_ids: list[str] = []
                        for dep in raw_after_list:
                            if dep in task_to_item:
                                resolved_after.append(task_to_item[dep])
                                after_task_ids.append(dep)
                            elif dep in drive_item_ids:
                                resolved_after.append(dep)
                                after_task_ids.append(f"task-{seq_num}.{dep}")
                            else:
                                resolved_after.append(dep)
                                after_task_ids.append(dep)
                        resolved_after = list(dict.fromkeys(resolved_after))
                        after_task_ids = list(dict.fromkeys(after_task_ids))
                        task_to_item[tid] = iid
                        task_to_kind[tid] = eval_kind
                        task_to_pool[tid] = pool
                        item_queued_kind[iid] = eval_kind
                        if (
                            (rpair := reactive_pair_by_recheck_handle.get(iid)) is not None
                            and iid in rpair.neutral_handles
                            and eval_kind == "implement"
                            and rpair.fix_id in reactive_failed_seen
                            and all(d in rpair.allowed_fix_deps for d in resolved_after)
                        ):
                            reactive_fix_handles[rpair.fix_id].add(iid)
                        queued_data: dict[str, Any] = {
                            "kind": eval_kind,
                            "priority": prio,
                            "task_id": tid,
                            "pool": pool,
                        }
                        if resolved_after:
                            queued_data["after"] = resolved_after
                            queued_data["after_task_ids"] = after_task_ids
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "item.queued",
                            iid,
                            queued_data,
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
                                        "after": [iid],
                                        "after_task_ids": [tid],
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
                    eval_kind = infer_item_eval_kind(
                        case,
                        iid,
                        role,
                        needs=needs,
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
                    prio = (
                        int(needs["eval_priority"])
                        if "eval_priority" in needs
                        else runtime_to_case_priority(int(data["priority"]))
                        if "priority" in data and data["priority"] is not None
                        else (case.graph.items[iid].priority if iid in case.graph.items else 1)
                    )
                    raw_after_list = [str(d) for d in (data.get("after") or ())]
                    resolved_after = list(dict.fromkeys(task_to_item.get(d, d) for d in raw_after_list))
                    after_task_ids = list(dict.fromkeys(raw_after_list))
                    task_to_item[tid] = iid
                    task_to_kind[tid] = eval_kind
                    task_to_pool[tid] = pool
                    if (
                        (rpair := reactive_pair_by_recheck_handle.get(iid)) is not None
                        and iid in rpair.neutral_handles
                        and eval_kind == "implement"
                        and rpair.fix_id in reactive_failed_seen
                        and all(d in rpair.allowed_fix_deps for d in resolved_after)
                    ):
                        reactive_fix_handles[rpair.fix_id].add(iid)
                    revises = bool(needs.get("revises_item")) or (
                        iid in item_queued_kind and item_queued_kind[iid] != eval_kind
                    )
                    item_queued_kind[iid] = eval_kind
                    if revises:
                        rev_payload: dict[str, Any] = {
                            "new_kind": eval_kind,
                            "priority": prio,
                            "stopped_prior": iid in item_stopped,
                            "task_id": tid,
                        }
                        if resolved_after:
                            rev_payload["after"] = resolved_after
                            rev_payload["after_task_ids"] = after_task_ids
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "item.revised",
                            iid,
                            rev_payload,
                        )
                    else:
                        q_payload: dict[str, Any] = {
                            "kind": eval_kind,
                            "priority": prio,
                            "task_id": tid,
                            "pool": pool,
                        }
                        if resolved_after:
                            q_payload["after"] = resolved_after
                            q_payload["after_task_ids"] = after_task_ids
                        emit(
                            at,
                            wake_id,
                            "coordinator",
                            "item.queued",
                            iid,
                            q_payload,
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
                        raw_after_list = [str(d) for d in (data.get("after") or ())]
                        rev_data["after"] = list(dict.fromkeys(task_to_item.get(d, d) for d in raw_after_list))
                        rev_data["after_task_ids"] = list(dict.fromkeys(raw_after_list))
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
                        or (
                            runtime_pool_for_role(role)
                            if iid in reactive_recheck_handles and role
                            else case.graph.items[iid].pool
                            if iid in case.graph.items
                            else runtime_pool_for_role(role)
                        )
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
                    for active_set in running_by_pool.values():
                        active_set.discard(iid)
                    completed_any.add(iid)
                    if status == "ok":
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
                    if isinstance(run_ref := data.get("run"), str) and run_ref in run_to_task:
                        run_iid = resolve_item_id(run_to_task[run_ref])
                        head_val = str(data.get("head") or "").lower()
                        if run_iid is not None and head_val:
                            runtime_pr_head_to_item[(subject, head_val)] = run_iid
                    if data.get("ready") is True or data.get("why"):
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
                        stub_edges: dict[str, list[str]] = {}
                        for edge in drive_def.get("edges") or ():
                            if (
                                isinstance(edge, Mapping)
                                and isinstance(src := edge.get("from"), str)
                                and isinstance(dst := edge.get("to"), str)
                            ):
                                stub_edges.setdefault(dst, []).append(src)
                        for raw_item in drive_def.get("items") or ():
                            if isinstance(raw_item, Mapping) and isinstance(iid := raw_item.get("id"), str):
                                raw_worker = raw_item.get("worker")
                                role = (
                                    raw_worker.get("role", "builder")
                                    if isinstance(raw_worker, Mapping)
                                    else str(raw_worker or "research")
                                )
                                eval_kind = infer_item_eval_kind(
                                    case,
                                    iid,
                                    role,
                                    needs=raw_item.get("needs") if isinstance(raw_item.get("needs"), Mapping) else None,
                                    explicit_kind=raw_item.get("kind"),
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
                                prio = (
                                    runtime_to_case_priority(int(raw_item["priority"])) if "priority" in raw_item else 1
                                )
                                stub_after = list(
                                    dict.fromkeys(
                                        [str(d) for d in (raw_item.get("after") or ())] + stub_edges.get(iid, [])
                                    )
                                )
                                q_data: dict[str, Any] = {"kind": eval_kind, "priority": prio, "pool": pool}
                                if stub_after:
                                    q_data["after"] = stub_after
                                emit(at, wid, "coordinator", "item.queued", iid, q_data)
                    case "task" | "job" if len(parsed.pos) >= 2:
                        brief = parsed.pos[1] if parsed.subcmd == "task" else " ".join(parsed.pos[1:])
                        iid = resolve_item_id(None, brief=brief)
                        if iid is not None:
                            role = parsed.opts.get("--role", ("job" if parsed.subcmd == "job" else "builder"))[0]
                            eval_kind = infer_item_eval_kind(
                                case,
                                iid,
                                role,
                                reactive_recheck_handles=reactive_recheck_handles,
                                reactive_neutral_handles=reactive_neutral_handles,
                            )
                            pool = infer_item_pool(case, iid, role, reactive_handles=reactive_recheck_handles)
                            prio_raw = parsed.opts.get("--priority", ())[0] if "--priority" in parsed.opts else None
                            prio = runtime_to_case_priority(int(prio_raw)) if prio_raw is not None else 1
                            stub_after = list(dict.fromkeys(parsed.opts.get("--after", ())))
                            q_data = {"kind": eval_kind, "priority": prio, "pool": pool}
                            if stub_after:
                                q_data["after"] = stub_after
                            emit(at, wid, "coordinator", "item.queued", iid, q_data)
                    case "schedule" if parsed.pos:
                        iid = resolve_item_id(parsed.pos[0])
                        if iid is not None:
                            rev_stub: dict[str, Any] = {}
                            if "--priority" in parsed.opts:
                                rev_stub["priority"] = runtime_to_case_priority(int(parsed.opts["--priority"][0]))
                            if "--after" in parsed.opts:
                                rev_stub["after"] = list(dict.fromkeys(parsed.opts["--after"]))
                            if rev_stub:
                                emit(at, wid, "coordinator", "item.revised", iid, rev_stub)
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
