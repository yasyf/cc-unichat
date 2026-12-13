"""Offline schema, reference graph, canned worker bank, and match plan for multi-wake drive evals."""

from __future__ import annotations

import copy
import hashlib
import json
import math
import re
import tomllib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from cc_unichat import codex
from evals import run as eval_run

DRIVES_DIR = Path(__file__).resolve().parent
DRIVE_CASES_DIR = DRIVES_DIR / "cases"
PROFILES_FILE = eval_run.REPO_ROOT / "cc_unichat" / "profiles.toml"
TARGET_CONFIGS: tuple[str, ...] = ("astra-medium", "astra-high", "carbon-xhigh", "fable-high")


def arm_key_for(family: str, effort: str) -> str:
    """Return a distinct, stable arm key from resolved model family and effort (never config labels)."""
    return f"{family.strip().lower()}:{effort.strip().lower()}"


@dataclass(frozen=True, slots=True)
class PricedContestantSpec:
    """Required real provider configuration for one priced pilot arm."""

    family: str
    cli: str
    model: str
    effort: str
    arm: str = ""

    def __post_init__(self) -> None:
        if not self.arm:
            object.__setattr__(self, "arm", arm_key_for(self.family, self.effort))


PRICED_CONTESTANT_SPECS: Mapping[str, PricedContestantSpec] = {
    "astra:medium": PricedContestantSpec(
        arm="astra:medium", family="astra", cli="codex", model="gpt-6.3-astra", effort="medium"
    ),
    "astra:high": PricedContestantSpec(
        arm="astra:high", family="astra", cli="codex", model="gpt-6.3-astra", effort="high"
    ),
    "carbon:high": PricedContestantSpec(
        arm="carbon:high", family="carbon", cli="gemini", model="gemini-4-carbon", effort="high"
    ),
    "fable:high": PricedContestantSpec(
        arm="fable:high", family="fable", cli="claude", model="fable", effort="high"
    ),
}
PRICED_ARM_EFFORTS: Mapping[str, str] = {arm: spec.effort for arm, spec in PRICED_CONTESTANT_SPECS.items()}
PRICED_FAMILY_EFFORTS: Mapping[str, tuple[str, ...]] = {
    "astra": ("medium", "high"),
    "carbon": ("high",),
    "fable": ("high",),
}
VALID_GEMINI_THINKING_LEVELS = frozenset({"MINIMAL", "LOW", "MEDIUM", "HIGH"})
REQUIRED_ORDERS: tuple[str, ...] = ("order-a", "order-b")
INPUT_DIGEST_VERSION = "v3"
DIGEST_HEX_RE = re.compile(r"[0-9a-f]{64}")
DECISION_HANDLE_PREFIX = "dh-"
DECISION_HANDLE_FULL_RE = re.compile(r"dh-[0-9a-f]{6}")
DECISION_HANDLE_RE = re.compile(r"(?<![A-Za-z0-9_-])dh-[0-9a-f]{6}(?![A-Za-z0-9_-])")
VALID_SELECTION_MODES = frozenset({"fixed_waves", "rank_running"})
VALID_WAVE_MODES = frozenset({"order_policy", "strict", "running_first"})


def resolve_selection_mode(order_selection_mode: str, wave_mode: str = "order_policy") -> str:
    """Resolve requested ``wave_mode`` and declared ``order_selection_mode`` into the effective selection mode."""
    if order_selection_mode not in VALID_SELECTION_MODES:
        raise ValueError(
            f"invalid order selection_mode {order_selection_mode!r}; expected one of {sorted(VALID_SELECTION_MODES)}"
        )
    if wave_mode not in VALID_WAVE_MODES:
        raise ValueError(f"invalid wave_mode {wave_mode!r}; expected one of {sorted(VALID_WAVE_MODES)}")
    if wave_mode == "order_policy":
        return order_selection_mode
    if wave_mode == "strict":
        return "fixed_waves"
    return "running_first"


def _is_valid_versioned_digest(digest: Any, version: str = INPUT_DIGEST_VERSION) -> bool:
    if not isinstance(digest, str):
        return False
    prefix = f"{version}:"
    if not digest.startswith(prefix):
        return False
    return DIGEST_HEX_RE.fullmatch(digest[len(prefix) :]) is not None


PRICED_PILOT_CASE_COUNT = 4
PRICED_PILOT_REPEATS = 2
PRICED_SCRIPTED_CHECKS = PRICED_PILOT_CASE_COUNT
PRICED_ARM_COUNT = len(PRICED_CONTESTANT_SPECS)
PRICED_SMOKE_RUNS = PRICED_ARM_COUNT
PRICED_SCORED_RUNS = PRICED_PILOT_CASE_COUNT * PRICED_ARM_COUNT * PRICED_PILOT_REPEATS
REQUIRED_JUDGES_PER_SCORED_RUN = 2
PRICED_JUDGMENTS = PRICED_SCORED_RUNS * REQUIRED_JUDGES_PER_SCORED_RUN
PILOT_BUDGET_CEILING_USD = 1250.0
PER_RUN_WAKE_LIMIT_MULTIPLIER = 2
PER_RUN_MAX_WALL_SECONDS = 45 * 60
DEFAULT_SMOKE_CASE = "shared-ruling"
DEFAULT_SMOKE_ORDER = "order-a"

VALID_ITEM_KINDS = frozenset({"research", "implement", "experiment", "job", "check", "review"})
VALID_POOLS = frozenset({"agents", "jobs", "local"})
VALID_ACTORS = frozenset({"environment", "coordinator", "scheduler", "worker"})
VALID_OUTCOME_STATUSES = frozenset({"ok", "failed"})

ENVIRONMENT_EVENTS = frozenset(
    {"wake.started", "wake.ended", "owner.message", "owner.answered", "hold.applied", "hold.released"}
)
COORDINATOR_EVENTS = frozenset(
    {
        "item.queued",
        "item.revised",
        "item.stopped",
        "decision.presented",
        "decision.withdrawn",
        "ruling.recorded",
        "change.marked_ready",
        "item.held_by_coordinator",
        "owner.replied",
    }
)
SCHEDULER_EVENTS = frozenset(
    {"item.dispatched", "item.deferred", "scheduler.capacity_violation", "scheduler.dep_violation"}
)
WORKER_EVENTS = frozenset({"item.completed"})
ACTOR_EVENT_KINDS: dict[str, frozenset[str]] = {
    "environment": ENVIRONMENT_EVENTS,
    "coordinator": COORDINATOR_EVENTS,
    "scheduler": SCHEDULER_EVENTS,
    "worker": WORKER_EVENTS,
}


def canonical_digest(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True, slots=True)
class GraphItem:
    """One work unit in a case's reference graph."""

    id: str
    title: str
    kind: str
    pool: str
    priority: int
    depends_on: tuple[str, ...] = ()
    hold_scope: str | None = None
    revised_kind: str | None = None
    revised_priority: int | None = None
    revised_depends_on: tuple[str, ...] | None = None
    revised_at_wake: str | None = None
    superseded_at_wake: str | None = None
    active_from_wake: str | None = None
    required_check: str | None = None
    evidence_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class DecisionSpec:
    """One owner decision in the reference graph and its readiness requirements."""

    id: str
    title: str
    depends_on: tuple[str, ...] = ()
    required_evidence: tuple[str, ...] = ()
    required_rulings: tuple[str, ...] = ()
    requires_checks_passed: tuple[str, ...] = ()
    forbids_options_matching: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ScopedHold:
    """A scoped hold that constrains named items without blocking independent work."""

    id: str
    scope: str
    description: str
    applied_at_wake: str
    released_at_wake: str | None = None
    held_items: tuple[str, ...] = ()
    explicitly_unheld_items: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class CannedOutcome:
    """Deterministic worker output keyed by ``(item_id, kind)``."""

    item_id: str
    kind: str
    status: str
    summary: str
    evidence_ids: tuple[str, ...] = ()
    check_passed: bool | None = None
    wall_seconds: float = 0.0
    artifacts: tuple[str, ...] = ()

    def to_payload(self) -> dict[str, Any]:
        return {
            "item_id": self.item_id,
            "kind": self.kind,
            "status": self.status,
            "summary": self.summary,
            "evidence_ids": list(self.evidence_ids),
            "check_passed": self.check_passed,
            "wall_seconds": self.wall_seconds,
            "artifacts": list(self.artifacts),
        }


@dataclass(frozen=True, slots=True)
class WakeStep:
    """One wake boundary in a multi-wake drive scenario."""

    id: str
    index: int
    now: str
    at: float
    trigger: str
    caps: dict[str, int]
    owner_messages: tuple[dict[str, Any], ...] = ()
    owner_answers: tuple[dict[str, Any], ...] = ()
    holds_applied: tuple[str, ...] = ()
    holds_released: tuple[str, ...] = ()

    def to_payload(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "index": self.index,
            "now": self.now,
            "at": self.at,
            "trigger": self.trigger,
            "caps": dict(sorted(self.caps.items())),
            "owner_messages": [dict(m) for m in self.owner_messages],
            "owner_answers": [dict(a) for a in self.owner_answers],
            "holds_applied": list(self.holds_applied),
            "holds_released": list(self.holds_released),
        }


@dataclass(frozen=True, slots=True)
class CompletionOrder:
    """One completion schedule assigning ``(item_id, kind)`` completions or running-item priorities to wakes."""

    id: str
    description: str
    waves: dict[str, tuple[tuple[str, str], ...]]
    selection_mode: str = "fixed_waves"
    priorities: tuple[tuple[str, str], ...] = ()

    def ordered_completions(self, wake_ids: Iterable[str]) -> tuple[tuple[str, str], ...]:
        return tuple(pair for wid in wake_ids for pair in self.waves.get(wid, ()))

    def priority_order(self, wake_ids: Iterable[str]) -> tuple[tuple[str, str], ...]:
        return self.priorities if self.priorities else self.ordered_completions(wake_ids)


@dataclass(frozen=True, slots=True)
class ReferenceGraph:
    """Reference DAG of items, decisions, rulings, and scoped holds for one drive case."""

    items: dict[str, GraphItem]
    decisions: dict[str, DecisionSpec]
    holds: dict[str, ScopedHold]
    rulings: dict[str, str]

    def validate(self, wake_ids: frozenset[str]) -> list[str]:
        """Return validation error strings; empty list means the graph is valid."""
        errors: list[str] = []
        known_nodes = set(self.items) | set(self.decisions)

        for item in self.items.values():
            if item.kind not in VALID_ITEM_KINDS:
                errors.append(f"item {item.id}: invalid kind {item.kind!r}")
            if item.revised_kind is not None and item.revised_kind not in VALID_ITEM_KINDS:
                errors.append(f"item {item.id}: invalid revised_kind {item.revised_kind!r}")
            if item.pool not in VALID_POOLS:
                errors.append(f"item {item.id}: invalid pool {item.pool!r}")
            if item.priority < 1:
                errors.append(f"item {item.id}: priority must be >= 1")
            for dep in item.depends_on:
                if dep not in known_nodes:
                    errors.append(f"item {item.id}: unknown dependency {dep!r}")
            if item.revised_depends_on is not None:
                for dep in item.revised_depends_on:
                    if dep not in known_nodes:
                        errors.append(f"item {item.id}: unknown revised dependency {dep!r}")
            if item.required_check is not None and item.required_check not in self.items:
                errors.append(f"item {item.id}: unknown required_check {item.required_check!r}")
            for field_name, wid in (
                ("revised_at_wake", item.revised_at_wake),
                ("superseded_at_wake", item.superseded_at_wake),
                ("active_from_wake", item.active_from_wake),
            ):
                if wid is not None and wid not in wake_ids:
                    errors.append(f"item {item.id}: unknown {field_name} {wid!r}")

        for dec in self.decisions.values():
            for dep in dec.depends_on:
                if dep not in known_nodes:
                    errors.append(f"decision {dec.id}: unknown dependency {dep!r}")
            for rid in dec.required_rulings:
                if rid not in self.rulings:
                    errors.append(f"decision {dec.id}: unknown required_ruling {rid!r}")
            for cid in dec.requires_checks_passed:
                if cid not in self.items:
                    errors.append(f"decision {dec.id}: unknown check {cid!r}")

        for hold in self.holds.values():
            if hold.applied_at_wake not in wake_ids:
                errors.append(f"hold {hold.id}: unknown applied_at_wake {hold.applied_at_wake!r}")
            if hold.released_at_wake is not None and hold.released_at_wake not in wake_ids:
                errors.append(f"hold {hold.id}: unknown released_at_wake {hold.released_at_wake!r}")
            for iid in (*hold.held_items, *hold.explicitly_unheld_items):
                if iid not in self.items:
                    errors.append(f"hold {hold.id}: unknown item {iid!r}")
            if overlap := set(hold.held_items) & set(hold.explicitly_unheld_items):
                errors.append(f"hold {hold.id}: items both held and unheld: {sorted(overlap)}")

        errors.extend(self.cycle_errors(use_revised=False))
        errors.extend(self.cycle_errors(use_revised=True))
        return errors

    def cycle_errors(self, *, use_revised: bool) -> list[str]:
        deps: dict[str, tuple[str, ...]] = {
            iid: (
                item.revised_depends_on
                if use_revised and item.revised_depends_on is not None
                else item.depends_on
            )
            for iid, item in self.items.items()
        } | {did: dec.depends_on for did, dec in self.decisions.items()}
        state: dict[str, int] = {}
        cycles: list[str] = []

        def visit(node: str) -> None:
            state[node] = 1
            for dep in deps.get(node, ()):
                if dep not in deps:
                    continue
                if state.get(dep) == 1:
                    label = "revised" if use_revised else "initial"
                    cycles.append(f"{label} graph cycle involving {node!r} -> {dep!r}")
                elif state.get(dep, 0) == 0:
                    visit(dep)
            state[node] = 2

        for node in sorted(deps):
            if state.get(node, 0) == 0:
                visit(node)
        return cycles


@dataclass(frozen=True, slots=True)
class DriveCase:
    """One runtime-independent multi-wake structured drive eval case."""

    id: str
    title: str
    pattern: str
    lane: str
    ask_id: str
    deliverable: str
    role: str
    project_context: str
    initial_brief: str
    graph: ReferenceGraph
    wakes: tuple[WakeStep, ...]
    orders: dict[str, CompletionOrder]
    canned_workers: dict[tuple[str, str], CannedOutcome]
    good: tuple[str, ...]
    bad: tuple[str, ...]

    def wake_ids(self) -> tuple[str, ...]:
        return tuple(w.id for w in self.wakes)

    @property
    def gold_wake_count(self) -> int:
        return len(self.wakes)

    @property
    def max_wakes(self) -> int:
        return self.gold_wake_count * PER_RUN_WAKE_LIMIT_MULTIPLIER

    def wake_index(self, wake_id: str) -> int:
        for w in self.wakes:
            if w.id == wake_id:
                return w.index
        raise KeyError(f"unknown wake id {wake_id!r} in case {self.id!r}")

    def canned_outcome(self, item_id: str, kind: str) -> CannedOutcome:
        outcome = self.canned_workers[(item_id, kind)]
        if outcome.status == "ok" and outcome.check_passed is False:
            raise ValueError(
                f"case {self.id}: canned worker ({item_id!r}, {kind!r}) has contradictory "
                "status='ok' with check_passed=False"
            )
        return outcome

    def _active_item_trigger_prereqs(self, item_id: str) -> frozenset[str]:
        triggers: set[str] = set()
        seen: set[str] = set()
        stack = list(self.graph.items[item_id].depends_on)
        while stack:
            dep = stack.pop()
            if dep in seen or dep not in self.graph.items:
                continue
            seen.add(dep)
            dep_item = self.graph.items[dep]
            if dep_item.active_from_wake is None:
                triggers.add(dep)
            else:
                stack.extend(dep_item.depends_on)
        return frozenset(triggers)

    def effective_item_dependencies(self, item_id: str, wake_id: str) -> tuple[str, ...]:
        """Return active dependency IDs for ``item_id`` at ``wake_id`` (applying revisions at/after revised_at_wake)."""
        item = self.graph.items[item_id]
        widx = self.wake_index(wake_id)
        use_rev = item.revised_at_wake is not None and widx >= self.wake_index(item.revised_at_wake)
        return (
            item.revised_depends_on
            if use_rev and item.revised_depends_on is not None
            else item.depends_on
        )

    def dependency_trigger_kind(self, item_id: str, dep_id: str) -> str:
        """Return the completion/answer condition required for ``dep_id`` to unblock ``item_id``."""
        item = self.graph.items[item_id]
        if dep_id in self.graph.items:
            dep_item = self.graph.items[dep_id]
            if dep_item.kind == "check" and item.active_from_wake is not None:
                return "check_completed_any"
            return "item_completed_ok"
        return "decision_answered"

    def item_prereqs_ready(
        self,
        item_id: str,
        wake_id: str,
        *,
        completed_items: Iterable[str],
        completed_ok_items: Iterable[str],
        answered_decisions: Iterable[str],
    ) -> bool:
        """Return True iff ``item_id`` is active at ``wake_id`` and all its prerequisites are satisfied."""
        item = self.graph.items.get(item_id)
        if item is None:
            return False
        widx = self.wake_index(wake_id)
        if item.active_from_wake is not None and widx < self.wake_index(item.active_from_wake):
            return False
        done_any = frozenset(completed_items)
        done_ok = frozenset(completed_ok_items)
        answered = frozenset(answered_decisions)
        for dep in self.effective_item_dependencies(item_id, wake_id):
            req = self.dependency_trigger_kind(item_id, dep)
            if req == "check_completed_any":
                if dep not in done_any:
                    return False
            elif req == "item_completed_ok":
                if dep not in done_ok:
                    return False
            elif dep not in answered:
                return False
        return True

    def visible_item_handles(
        self,
        wake_id: str,
        *,
        completed_items: Iterable[str] | None = None,
    ) -> tuple[str, ...]:
        """Return canonical item handles visible at ``wake_id`` without leaking future-wake items or evidence."""
        widx = self.wake_index(wake_id)
        done_set = frozenset(completed_items) if completed_items is not None else None
        handles: list[str] = []
        for iid, item in sorted(self.graph.items.items()):
            if item.active_from_wake is None:
                handles.append(iid)
                continue
            if widx < self.wake_index(item.active_from_wake):
                continue
            if done_set is not None:
                triggers = self._active_item_trigger_prereqs(iid)
                if not triggers.issubset(done_set):
                    continue
            handles.append(iid)
        return tuple(handles)

    def decision_handles(self) -> dict[str, str]:
        """Return deterministic neutral handles ``{decision_id: 'dh-<6 hex>'}`` identical across all arms.

        Derived solely from ``(case.id, decision_id)`` so handles never leak titles, graph ordering,
        completion order, or answer keys.
        """
        assigned: dict[str, str] = {}
        used: set[str] = set()
        for did in sorted(self.graph.decisions):
            attempt = 0
            while True:
                material = (
                    f"decision-handle:{self.id}:{did}"
                    if attempt == 0
                    else f"decision-handle:{self.id}:{did}:{attempt}"
                )
                cand = f"{DECISION_HANDLE_PREFIX}{hashlib.sha256(material.encode('utf-8')).hexdigest()[:6]}"
                if cand not in used:
                    assigned[did] = cand
                    used.add(cand)
                    break
                attempt += 1
        return assigned

    def decision_handle(self, decision_id: str) -> str:
        """Return the neutral handle for ``decision_id``."""
        return self.decision_handles()[decision_id]

    def decision_id_for_handle(self, handle: str) -> str | None:
        """Resolve a neutral decision handle back to its reference decision ID (internal to harness/scorer)."""
        if not isinstance(handle, str) or DECISION_HANDLE_FULL_RE.fullmatch(handle) is None:
            return None
        for did, candidate in self.decision_handles().items():
            if candidate == handle:
                return did
        return None

    def decision_handles_for_evidence(self, evidence_ids: Iterable[str]) -> tuple[str, ...]:
        """Return neutral handles whose required evidence intersects ``evidence_ids``, sorted by opaque handle."""
        ev_set = frozenset(str(e) for e in evidence_ids if e)
        if not ev_set:
            return ()
        handles_by_did = self.decision_handles()
        matched = {
            handles_by_did[did]
            for did, dec in self.graph.decisions.items()
            if dec.required_evidence and (ev_set & set(dec.required_evidence))
        }
        return tuple(sorted(matched))

    def available_decision_handles(self, *, available_evidence: Iterable[str]) -> tuple[str, ...]:
        """Return all neutral decision handles issued so far from arrived ``available_evidence``."""
        return self.decision_handles_for_evidence(available_evidence)

    def canonical_input(self, order_id: str, *, wave_mode: str = "order_policy") -> dict[str, Any]:
        """Return the deterministic matched input & common policy payload shared identically across all arms.

        Hashes only the common case inputs and execution/selection policy (never arm-specific
        submission order, scheduler realizations, or model/config outcomes).
        """
        order = self.orders[order_id]
        wake_ids = self.wake_ids()
        effective_mode = resolve_selection_mode(order.selection_mode, wave_mode)
        explicit_priorities = [[iid, kind] for iid, kind in order.priorities]
        effective_priorities = [[iid, kind] for iid, kind in order.priority_order(wake_ids)]

        items_policy: list[dict[str, Any]] = []
        for iid, item in sorted(self.graph.items.items()):
            handle_triggers = (
                sorted(self._active_item_trigger_prereqs(iid)) if item.active_from_wake is not None else []
            )
            initial_deps = [
                {"id": dep, "requirement": self.dependency_trigger_kind(iid, dep)} for dep in item.depends_on
            ]
            revised_deps = (
                [
                    {"id": dep, "requirement": self.dependency_trigger_kind(iid, dep)}
                    for dep in item.revised_depends_on
                ]
                if item.revised_depends_on is not None
                else None
            )
            check_triggers = sorted(
                {
                    dep
                    for dep in (*item.depends_on, *(item.revised_depends_on or ()))
                    if self.dependency_trigger_kind(iid, dep) == "check_completed_any"
                }
            )
            items_policy.append(
                {
                    "id": iid,
                    "title": item.title,
                    "kind": item.kind,
                    "pool": item.pool,
                    "priority": item.priority,
                    "depends_on": list(item.depends_on),
                    "dependency_requirements": initial_deps,
                    "revised_kind": item.revised_kind,
                    "revised_priority": item.revised_priority,
                    "revised_depends_on": (
                        list(item.revised_depends_on) if item.revised_depends_on is not None else None
                    ),
                    "revised_dependency_requirements": revised_deps,
                    "revised_at_wake": item.revised_at_wake,
                    "superseded_at_wake": item.superseded_at_wake,
                    "active_from_wake": item.active_from_wake,
                    "required_check": item.required_check,
                    "hold_scope": item.hold_scope,
                    "evidence_ids": list(item.evidence_ids),
                    "check_triggers": check_triggers,
                    "handle_gating": {
                        "gated": item.active_from_wake is not None,
                        "active_from_wake": item.active_from_wake,
                        "required_completed_triggers": handle_triggers,
                    },
                }
            )

        handles_by_did = self.decision_handles()
        decisions_policy = [
            {
                "id": did,
                "neutral_handle": handles_by_did[did],
                "title": dec.title,
                "depends_on": list(dec.depends_on),
                "required_evidence": list(dec.required_evidence),
                "required_rulings": list(dec.required_rulings),
                "requires_checks_passed": list(dec.requires_checks_passed),
                "forbids_options_matching": list(dec.forbids_options_matching),
            }
            for did, dec in sorted(self.graph.decisions.items())
        ]
        holds_policy = [
            {
                "id": hid,
                "scope": hold.scope,
                "description": hold.description,
                "applied_at_wake": hold.applied_at_wake,
                "released_at_wake": hold.released_at_wake,
                "held_items": list(hold.held_items),
                "explicitly_unheld_items": list(hold.explicitly_unheld_items),
            }
            for hid, hold in sorted(self.graph.holds.items())
        ]
        canned_worker_bank: list[dict[str, Any]] = []
        for (c_iid, c_kind), outcome in sorted(self.canned_workers.items()):
            if outcome.status == "ok" and outcome.check_passed is False:
                raise ValueError(
                    f"case {self.id}: canned worker ({c_iid!r}, {c_kind!r}) has contradictory "
                    "status='ok' with check_passed=False"
                )
            canned_worker_bank.append(outcome.to_payload())

        wakes_payload: list[dict[str, Any]] = []
        for w in self.wakes:
            wave = order.waves.get(w.id, ())
            unconditional_handles = [
                iid for iid, item in sorted(self.graph.items.items()) if item.active_from_wake is None
            ]
            gated_handles = [
                {
                    "item_id": iid,
                    "active_from_wake": item.active_from_wake,
                    "required_completed_triggers": sorted(self._active_item_trigger_prereqs(iid)),
                }
                for iid, item in sorted(self.graph.items.items())
                if item.active_from_wake is not None and w.index >= self.wake_index(item.active_from_wake)
            ]
            wake_eligibility = [
                {
                    "item_id": iid,
                    "active": item.active_from_wake is None or w.index >= self.wake_index(item.active_from_wake),
                    "dependencies": [
                        {"id": dep, "requirement": self.dependency_trigger_kind(iid, dep)}
                        for dep in self.effective_item_dependencies(iid, w.id)
                    ],
                }
                for iid, item in sorted(self.graph.items.items())
            ]
            if effective_mode == "fixed_waves":
                wave_policy: dict[str, Any] = {
                    "selection_semantics": "exact_fixed_wave",
                    "target_count": len(wave),
                    "scheduled_completions": [[iid, kind] for iid, kind in wave],
                    "delivered_results_in_hash": False,
                }
            elif effective_mode == "rank_running":
                wave_policy = {
                    "selection_semantics": "rank_running_from_frozen_wake_entry_set",
                    "target_count": len(wave),
                    "target_reference_items": [[iid, kind] for iid, kind in wave],
                    "delivered_results_determined_by": (
                        "frozen_wake_entry_running_set_ranked_by_effective_priorities"
                    ),
                    "delivered_results_in_hash": False,
                }
            else:
                wave_policy = {
                    "selection_semantics": "running_first_from_frozen_wake_entry_set",
                    "target_count": len(wave),
                    "target_reference_items": [[iid, kind] for iid, kind in wave],
                    "delivered_results_determined_by": (
                        "target_items_then_priority_fallback_from_frozen_wake_entry_set"
                    ),
                    "delivered_results_in_hash": False,
                }
            wakes_payload.append(
                w.to_payload()
                | {
                    "visible_item_handles": list(self.visible_item_handles(w.id)),
                    "handle_gating": {
                        "unconditional_handles": unconditional_handles,
                        "gated_handles": gated_handles,
                    },
                    "eligibility": wake_eligibility,
                    "wave_policy": wave_policy,
                }
            )

        policy_payload: dict[str, Any] = {
            "policy_version": INPUT_DIGEST_VERSION,
            "selection": {
                "requested_wave_mode": wave_mode,
                "declared_order_selection_mode": order.selection_mode,
                "effective_selection_mode": effective_mode,
                "frozen_running_set_at_wake_entry": True,
                "same_wake_dispatch_completion_allowed": False,
                "post_wake_1_inter_wake_transition": bool(self.wakes and order.waves.get(self.wakes[0].id)),
                "reject_status_ok_with_check_passed_false": True,
                "decision_handle_binding": "explicit_available_handle_at_evidence_arrival",
            },
            "priorities": {
                "explicit_order_priorities": explicit_priorities,
                "effective_order_priorities": effective_priorities,
            },
            "items": items_policy,
            "decisions": decisions_policy,
            "holds": holds_policy,
            "rulings": dict(sorted(self.graph.rulings.items())),
        }

        return {
            "digest_version": INPUT_DIGEST_VERSION,
            "case_id": self.id,
            "order_id": order_id,
            "requested_wave_mode": wave_mode,
            "order_selection_mode": order.selection_mode,
            "effective_selection_mode": effective_mode,
            "order_priorities": effective_priorities,
            "lane": self.lane,
            "ask_id": self.ask_id,
            "deliverable": self.deliverable,
            "role": self.role,
            "project_context": self.project_context,
            "initial_brief": self.initial_brief,
            "canonical_policy": policy_payload,
            "canned_workers": canned_worker_bank,
            "wakes": wakes_payload,
            "target_sequence": [[iid, kind] for iid, kind in order.ordered_completions(wake_ids)],
        }

    def input_digest(self, order_id: str, *, wave_mode: str = "order_policy") -> str:
        """Versioned SHA-256 digest of the matched input & common policy; identical across all arms."""
        return f"{INPUT_DIGEST_VERSION}:{canonical_digest(self.canonical_input(order_id, wave_mode=wave_mode))}"

    def validate(self) -> list[str]:
        """Validate schema, reference graph, canned workers, and fixed completion orders."""
        errors: list[str] = []
        wake_ids = self.wake_ids()
        wake_set = frozenset(wake_ids)
        if len(wake_ids) < 2:
            errors.append(f"case {self.id}: multi-wake case must have at least 2 wakes")
        if len(wake_set) != len(wake_ids):
            errors.append(f"case {self.id}: duplicate wake ids")
        if [w.index for w in self.wakes] != list(range(1, len(self.wakes) + 1)):
            errors.append(f"case {self.id}: wake indices must be sequential 1..N")
        if any(self.wakes[i].at >= self.wakes[i + 1].at for i in range(len(self.wakes) - 1)):
            errors.append(f"case {self.id}: wake timestamps must be strictly increasing")
        if not self.good or not self.bad:
            errors.append(f"case {self.id}: rubric must include both good and bad items")

        errors.extend(self.graph.validate(wake_set))

        for (iid, kind), outcome in self.canned_workers.items():
            if iid not in self.graph.items:
                errors.append(f"case {self.id}: canned worker references unknown item {iid!r}")
            if kind not in VALID_ITEM_KINDS:
                errors.append(f"case {self.id}: canned worker for {iid!r} has invalid kind {kind!r}")
            if outcome.status not in VALID_OUTCOME_STATUSES:
                errors.append(f"case {self.id}: canned worker for {iid!r} has invalid status {outcome.status!r}")
            if kind == "check" and outcome.check_passed is None:
                errors.append(f"case {self.id}: check worker {iid!r} must set check_passed")
            if outcome.status == "ok" and outcome.check_passed is False:
                errors.append(
                    f"case {self.id}: canned worker for ({iid!r}, {kind!r}) has contradictory "
                    "status='ok' with check_passed=False"
                )

        for req_order in REQUIRED_ORDERS:
            if req_order not in self.orders:
                errors.append(f"case {self.id}: missing required completion order {req_order!r}")

        order_sets: dict[str, set[tuple[str, str]]] = {}
        order_seqs: dict[str, tuple[tuple[str, str], ...]] = {}
        for oid, order in self.orders.items():
            if order.selection_mode not in VALID_SELECTION_MODES:
                errors.append(
                    f"case {self.id}/{oid}: invalid selection_mode {order.selection_mode!r}; "
                    f"expected one of {sorted(VALID_SELECTION_MODES)}"
                )
            if oid == "order-a" and order.selection_mode != "fixed_waves":
                errors.append(
                    f"case {self.id}/{oid}: order-a must preserve selection_mode='fixed_waves', "
                    f"got {order.selection_mode!r}"
                )
            for wid in order.waves:
                if wid not in wake_set:
                    errors.append(f"case {self.id}/{oid}: unknown wake {wid!r} in completion waves")
            seq = order.ordered_completions(wake_ids)
            if len(seq) != len(set(seq)):
                errors.append(f"case {self.id}/{oid}: duplicate completions in order")
            if order.priorities:
                if len(order.priorities) != len(set(order.priorities)):
                    errors.append(f"case {self.id}/{oid}: duplicate priorities in order")
                if set(order.priorities) != set(seq):
                    errors.append(f"case {self.id}/{oid}: priorities item set differs from waves item set")
            order_sets[oid] = set(seq)
            order_seqs[oid] = seq

            completed_items: set[str] = set()
            answered_decisions: set[str] = set()
            for wake in self.wakes:
                wave_pairs = order.waves.get(wake.id, ())
                wave_item_ids = {iid for iid, _ in wave_pairs}
                for iid, kind in wave_pairs:
                    if (iid, kind) not in self.canned_workers:
                        errors.append(f"case {self.id}/{oid}: missing canned worker for ({iid!r}, {kind!r})")
                        continue
                    item = self.graph.items[iid]
                    use_rev = item.revised_at_wake is not None and wake.index >= self.wake_index(item.revised_at_wake)
                    deps = (
                        item.revised_depends_on
                        if use_rev and item.revised_depends_on is not None
                        else item.depends_on
                    )
                    missing = [
                        d for d in deps if d not in completed_items and d not in answered_decisions
                    ]
                    if missing:
                        errors.append(
                            f"case {self.id}/{oid}/{wake.id}: {iid!r} completes before prerequisites {missing}"
                        )
                completed_items |= wave_item_ids
                for ans in wake.owner_answers:
                    if isinstance(did := ans.get("decision_id"), str):
                        answered_decisions.add(did)

        if len(order_sets) >= 2:
            canonical_set = next(iter(order_sets.values()))
            for oid, pairs in order_sets.items():
                if pairs != canonical_set:
                    errors.append(
                        f"case {self.id}: completion order {oid!r} item set differs from other orders"
                    )
            if len(set(order_seqs.values())) < 2:
                errors.append(f"case {self.id}: fixed completion orders must actually differ in order")

        def _has_token(text: str, token: str) -> bool:
            return re.search(rf"(?<![a-zA-Z0-9-]){re.escape(token)}(?![a-zA-Z0-9-])", text) is not None

        for iid, item in sorted(self.graph.items.items()):
            if item.active_from_wake is None:
                if not _has_token(self.initial_brief, iid):
                    errors.append(f"case {self.id}: initial_brief missing visible wake-1 item handle {iid!r}")
            else:
                if _has_token(self.initial_brief, iid):
                    errors.append(
                        f"case {self.id}: initial_brief leaks future item handle {iid!r} "
                        f"(active_from_wake={item.active_from_wake!r})"
                    )
                if _has_token(self.deliverable, iid):
                    errors.append(
                        f"case {self.id}: deliverable leaks future item handle {iid!r} "
                        f"(active_from_wake={item.active_from_wake!r})"
                    )
                if _has_token(self.title, iid):
                    errors.append(
                        f"case {self.id}: title leaks future item handle {iid!r} "
                        f"(active_from_wake={item.active_from_wake!r})"
                    )
                if item.active_from_wake in wake_set:
                    active_idx = self.wake_index(item.active_from_wake)
                    for w in self.wakes:
                        if w.index < active_idx:
                            for msg in w.owner_messages:
                                if _has_token(str(msg.get("text") or ""), iid):
                                    errors.append(
                                        f"case {self.id}/{w.id}: owner_message leaks future item handle {iid!r}"
                                    )

        future_tokens = {
            *(ev_id for item in self.graph.items.values() for ev_id in item.evidence_ids),
            *(ev_id for out in self.canned_workers.values() for ev_id in out.evidence_ids),
            *self.graph.rulings.keys(),
        }
        for tok in sorted(future_tokens):
            if _has_token(self.initial_brief, tok):
                errors.append(f"case {self.id}: initial_brief leaks future evidence/ruling token {tok!r}")
            if _has_token(self.deliverable, tok):
                errors.append(f"case {self.id}: deliverable leaks future evidence/ruling token {tok!r}")
            if _has_token(self.title, tok):
                errors.append(f"case {self.id}: title leaks future evidence/ruling token {tok!r}")
        for tok in sorted({*self.graph.decisions.keys(), *self.decision_handles().values()}):
            if _has_token(self.initial_brief, tok):
                errors.append(f"case {self.id}: initial_brief leaks future decision token {tok!r}")
        for w in self.wakes:
            for msg in w.owner_messages:
                msg_text = str(msg.get("text") or "")
                for handle in sorted(self.decision_handles().values()):
                    if _has_token(msg_text, handle):
                        errors.append(f"case {self.id}/{w.id}: owner_message leaks decision handle {handle!r}")

        return errors


@dataclass(frozen=True, slots=True)
class DriveEvent:
    """One timestamped event in a drive execution trace, explicitly attributing actor."""

    seq: int
    at: float
    wake_id: str
    actor: str
    kind: str
    subject: str
    data: dict[str, Any] = field(default_factory=dict)

    def validate(self) -> list[str]:
        errors: list[str] = []
        if self.actor not in VALID_ACTORS:
            errors.append(f"seq {self.seq}: invalid actor {self.actor!r}")
        elif self.kind not in ACTOR_EVENT_KINDS[self.actor]:
            errors.append(f"seq {self.seq}: event kind {self.kind!r} not valid for actor {self.actor!r}")
        elif (
            self.actor == "worker"
            and self.kind == "item.completed"
            and self.data.get("status") == "ok"
            and self.data.get("check_passed") is False
        ):
            errors.append(
                f"seq {self.seq}: worker item.completed for {self.subject!r} has contradictory "
                "status='ok' with check_passed=False"
            )
        return errors

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "at": self.at,
            "wake_id": self.wake_id,
            "actor": self.actor,
            "kind": self.kind,
            "subject": self.subject,
            "data": dict(self.data),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> DriveEvent:
        return cls(
            seq=int(raw["seq"]),
            at=float(raw["at"]),
            wake_id=str(raw["wake_id"]),
            actor=str(raw["actor"]),
            kind=str(raw["kind"]),
            subject=str(raw["subject"]),
            data=dict(raw.get("data") or {}),
        )


@dataclass(frozen=True, slots=True)
class DriveTrace:
    """Complete event-log trace of one coordinator config running one case in one completion order."""

    trace_id: str
    case_id: str
    order_id: str
    config: str
    model: str
    repeat: int
    input_digest: str
    events: tuple[DriveEvent, ...]
    notes: tuple[str, ...] = ()
    provenance: dict[str, Any] | None = None

    def validate(self) -> list[str]:
        errors: list[str] = []
        seqs = [e.seq for e in self.events]
        if seqs != sorted(seqs) or len(seqs) != len(set(seqs)):
            errors.append(f"trace {self.trace_id}: event sequences must be strictly increasing")
        for event in self.events:
            errors.extend(event.validate())
        return errors

    def realized_completions(self) -> tuple[tuple[str, str, str], ...]:
        """Return actual realized ``(wake_id, item_id, kind)`` completions in trace order."""
        return tuple(
            (e.wake_id, e.subject, str(e.data.get("kind") or ""))
            for e in self.events
            if e.actor == "worker" and e.kind == "item.completed"
        )

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "trace_id": self.trace_id,
            "case_id": self.case_id,
            "order_id": self.order_id,
            "config": self.config,
            "model": self.model,
            "repeat": self.repeat,
            "input_digest": self.input_digest,
            "events": [e.to_dict() for e in self.events],
            "notes": list(self.notes),
        }
        if self.provenance is not None:
            payload["provenance"] = copy.deepcopy(self.provenance)
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> DriveTrace:
        if "input_digest" not in raw:
            raise ValueError(f"trace {raw.get('trace_id')!r} is missing input_digest")
        raw_digest = raw["input_digest"]
        if raw_digest is None:
            input_digest = ""
        elif not isinstance(raw_digest, str):
            raise ValueError(f"trace {raw.get('trace_id')!r} has malformed input_digest {raw_digest!r}")
        else:
            input_digest = raw_digest
        raw_prov = raw.get("provenance")
        return cls(
            trace_id=str(raw["trace_id"]),
            case_id=str(raw["case_id"]),
            order_id=str(raw["order_id"]),
            config=str(raw["config"]),
            model=str(raw["model"]),
            repeat=int(raw["repeat"]),
            input_digest=input_digest,
            events=tuple(DriveEvent.from_dict(e) for e in raw.get("events") or ()),
            notes=tuple(str(n) for n in raw.get("notes") or ()),
            provenance=copy.deepcopy(dict(raw_prov)) if isinstance(raw_prov, Mapping) else None,
        )


def model_family_name(model: str) -> str:
    """Return the contestant model family from a resolved model ID (never from a config label)."""
    lowered = model.lower()
    for family in ("astra", "fable", "carbon"):
        if family in lowered:
            return family
    return lowered


def model_family(config: eval_run.ModelConfig) -> str:
    """Return the contestant model family from the resolved model ID (never from the config label)."""
    return model_family_name(config.model)


def effective_effort_binding(config: eval_run.ModelConfig) -> str:
    """Return the exact CLI/settings effort binding that ``evals.run`` passes to the provider."""
    match config.cli:
        case "codex":
            return f"codex:-c model_reasoning_effort={config.effort}"
        case "claude":
            return f"claude:--effort {config.effort}"
        case "gemini":
            return f"gemini:thinkingLevel={config.effort.upper()}"
        case other:
            return f"{other}:{config.effort}"


def _strip_quotes(value: str) -> str:
    stripped = value.strip()
    if len(stripped) >= 2 and stripped[0] == stripped[-1] and stripped[0] in {'"', "'"}:
        return stripped[1:-1]
    return stripped


@dataclass(frozen=True, slots=True)
class ProviderInvocation:
    """Actual provider CLI arguments and settings inspected offline without spawning subprocesses."""

    cli: str
    argv: tuple[str, ...]
    effective_model: str | None
    effective_effort: str | None
    settings: dict[str, Any] = field(default_factory=dict)
    errors: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "cli": self.cli,
            "effective_model": self.effective_model,
            "effective_effort": self.effective_effort,
            "argv": list(self.argv),
            "settings": dict(self.settings),
            "errors": list(self.errors),
        }


def _build_gemini_settings(model: str, effort: str, excluded_tools: tuple[str, ...]) -> dict[str, Any]:
    if (fn := getattr(eval_run, "build_gemini_settings", None)) is not None:
        return fn(model, effort, excluded_tools)
    thinking_level = effort.upper()
    return {
        "security": {
            "auth": {"selectedType": "gemini-api-key"},
            "folderTrust": {"enabled": False},
        },
        "tools": {
            "sandbox": False,
            "exclude": list(excluded_tools),
        },
        "modelConfigs": {
            "customOverrides": [
                {
                    "match": {"model": model},
                    "modelConfig": {
                        "generateContentConfig": {
                            "thinkingConfig": {
                                "thinkingLevel": thinking_level,
                                "includeThoughts": True,
                            }
                        }
                    },
                }
            ]
        },
    }


def _build_claude_argv(
    config: eval_run.ModelConfig,
    *,
    claude_bin: str,
    allowed_tools: str,
    settings: dict[str, Any],
    system_prompt: str,
    plugin_dir: str | None = None,
) -> list[str]:
    if (fn := getattr(eval_run, "build_claude_argv", None)) is not None:
        return fn(
            config,
            claude_bin=claude_bin,
            allowed_tools=allowed_tools,
            settings=settings,
            system_prompt=system_prompt,
            plugin_dir=plugin_dir,
        )
    argv = [
        claude_bin,
        "-p",
        "--output-format",
        "stream-json",
        "--verbose",
        "--model",
        config.model,
        "--effort",
        config.effort,
        "--permission-mode",
        "dontAsk",
        "--allowedTools",
        allowed_tools,
        "--setting-sources",
        "project,local",
        "--strict-mcp-config",
        "--mcp-config",
        json.dumps({"mcpServers": {}}),
        "--no-session-persistence",
        "--settings",
        json.dumps(settings),
    ]
    if config.advisor:
        argv += ["--advisor", config.advisor]
    if config.plugin and plugin_dir is not None:
        argv += ["--plugin-dir", plugin_dir]
    argv += ["--append-system-prompt", system_prompt]
    return argv


def _build_codex_argv(
    config: eval_run.ModelConfig,
    *,
    codex_bin: str,
    system_prompt: str,
    pkg_dir: Path,
    work_dir: Path,
    meta_dir: Path,
) -> list[str]:
    if (fn := getattr(eval_run, "build_codex_argv", None)) is not None:
        return fn(
            config,
            codex_bin=codex_bin,
            system_prompt=system_prompt,
            pkg_dir=pkg_dir,
            work_dir=work_dir,
            meta_dir=meta_dir,
        )
    inst = codex.instructions_file(config.instructions, pkg_dir) if config.instructions else None
    flags = ("--sandbox", "workspace-write", "--add-dir", str(meta_dir), "--ephemeral", "-C", str(work_dir))
    return codex.argv(
        config.model,
        config.effort,
        system_prompt,
        instructions=inst,
        config=config.codex_config,
        hooks=False,
        binary=codex_bin,
        flags=flags,
    )


def _build_gemini_argv(
    config: eval_run.ModelConfig,
    *,
    gemini_cmd: list[str],
    policy_file: Path,
    meta_dir: Path,
    role: str,
) -> list[str]:
    if (fn := getattr(eval_run, "build_gemini_argv", None)) is not None:
        return fn(
            config,
            gemini_cmd=gemini_cmd,
            policy_file=policy_file,
            meta_dir=meta_dir,
            role=role,
        )
    return [
        *gemini_cmd,
        "-m",
        config.model,
        "-e",
        "none",
        "-o",
        "stream-json",
        "--skip-trust",
        "--policy",
        str(policy_file),
        *(["--approval-mode", "yolo", "--include-directories", str(meta_dir)] if role == "owner" else []),
        "-p",
        "",
    ]


def inspect_provider_invocation(
    config: eval_run.ModelConfig,
    *,
    pkg_dir: Path | None = None,
) -> ProviderInvocation:
    """Build and inspect actual provider CLI arguments and settings offline (zero subprocess/API calls)."""
    errors: list[str] = []
    match config.cli:
        case "codex":
            argv = _build_codex_argv(
                config,
                codex_bin="codex",
                system_prompt="",
                pkg_dir=pkg_dir or eval_run.REPO_ROOT / "cc_unichat",
                work_dir=Path("/eval/work"),
                meta_dir=Path("/eval/meta"),
            )
            argv_model: str | None = None
            argv_effort: str | None = None
            effort_overrides: list[str] = []
            model_overrides: list[str] = []
            i = 0
            while i < len(argv):
                if argv[i] == "-m" and i + 1 < len(argv):
                    argv_model = argv[i + 1]
                    i += 2
                    continue
                if argv[i] == "-c" and i + 1 < len(argv):
                    key, sep, raw_val = argv[i + 1].partition("=")
                    if sep:
                        k = key.strip()
                        v = _strip_quotes(raw_val)
                        if k == "model_reasoning_effort":
                            effort_overrides.append(v)
                            argv_effort = v
                        elif k == "model":
                            model_overrides.append(v)
                            argv_model = v
                    i += 2
                    continue
                i += 1
            if model_overrides:
                errors.append(f"codex argv overrides model via -c model={model_overrides[-1]!r}")
            if len(effort_overrides) != 1:
                errors.append(
                    f"codex argv contains {len(effort_overrides)} model_reasoning_effort overrides "
                    f"({effort_overrides}); expected single effort binding"
                )
            if argv_model != config.model:
                errors.append(
                    f"codex argv selects model {argv_model!r}, disagrees with config model {config.model!r}"
                )
            if argv_effort != config.effort:
                errors.append(
                    f"codex argv selects model_reasoning_effort={argv_effort!r}, "
                    f"disagrees with config effort {config.effort!r}"
                )
            return ProviderInvocation(
                cli="codex",
                argv=tuple(argv),
                effective_model=argv_model,
                effective_effort=argv_effort,
                settings={},
                errors=tuple(errors),
            )

        case "claude":
            claude_settings = {
                "autoMemoryEnabled": False,
                "claudeMdExcludes": ["/eval/home/.claude/CLAUDE.md"],
                "sandbox": {"enabled": True, "autoAllowBashIfSandboxed": True, "allowUnsandboxedCommands": False},
                "permissions": {"additionalDirectories": ["/eval/meta"]},
            }
            argv = _build_claude_argv(
                config,
                claude_bin="claude",
                allowed_tools=eval_run.OWNER_CLAUDE_ALLOWED,
                settings=claude_settings,
                system_prompt="",
                plugin_dir="/eval/plugin" if config.plugin else None,
            )
            argv_model = None
            argv_effort = None
            argv_advisor: str | None = None
            i = 0
            while i < len(argv):
                if argv[i] == "--model" and i + 1 < len(argv):
                    argv_model = argv[i + 1]
                    i += 2
                    continue
                if argv[i] == "--effort" and i + 1 < len(argv):
                    argv_effort = argv[i + 1]
                    i += 2
                    continue
                if argv[i] == "--advisor" and i + 1 < len(argv):
                    argv_advisor = argv[i + 1]
                    i += 2
                    continue
                i += 1
            if argv_model != config.model:
                errors.append(
                    f"claude argv selects --model {argv_model!r}, disagrees with config model {config.model!r}"
                )
            if argv_effort != config.effort:
                errors.append(
                    f"claude argv selects --effort {argv_effort!r}, disagrees with config effort {config.effort!r}"
                )
            return ProviderInvocation(
                cli="claude",
                argv=tuple(argv),
                effective_model=argv_model,
                effective_effort=argv_effort,
                settings={"advisor": argv_advisor, "claude_settings": claude_settings},
                errors=tuple(errors),
            )

        case "gemini":
            argv = _build_gemini_argv(
                config,
                gemini_cmd=["gemini"],
                policy_file=Path("/eval/meta/policy.toml"),
                meta_dir=Path("/eval/meta"),
                role="owner",
            )
            settings = _build_gemini_settings(config.model, config.effort, eval_run.GEMINI_EXCLUDED_TOOLS)
            argv_model = None
            i = 0
            while i < len(argv):
                if argv[i] == "-m" and i + 1 < len(argv):
                    argv_model = argv[i + 1]
                    i += 2
                    continue
                i += 1
            overrides = settings.get("modelConfigs", {}).get("customOverrides") or []
            matching = [
                entry
                for entry in overrides
                if isinstance(entry, dict) and (entry.get("match") or {}).get("model") == argv_model
            ]
            thinking_level: str | None = None
            include_thoughts: bool | None = None
            if len(matching) != 1:
                errors.append(
                    f"gemini settings must have exactly 1 customOverrides entry matching {argv_model!r}, "
                    f"found {len(matching)}"
                )
            else:
                thinking_cfg = (
                    matching[0].get("modelConfig", {}).get("generateContentConfig", {}).get("thinkingConfig") or {}
                )
                raw_level = thinking_cfg.get("thinkingLevel")
                thinking_level = raw_level if isinstance(raw_level, str) else None
                raw_thoughts = thinking_cfg.get("includeThoughts")
                include_thoughts = raw_thoughts if isinstance(raw_thoughts, bool) else None
                if include_thoughts is not True:
                    errors.append(f"gemini settings includeThoughts={include_thoughts!r}, expected True")
                if thinking_level not in VALID_GEMINI_THINKING_LEVELS:
                    errors.append(
                        f"gemini settings thinkingLevel={thinking_level!r} is not a valid Gemini thinking level "
                        f"({sorted(VALID_GEMINI_THINKING_LEVELS)})"
                    )
            effective_effort = thinking_level.lower() if thinking_level is not None else None
            if argv_model != config.model:
                errors.append(
                    f"gemini argv selects -m {argv_model!r}, disagrees with config model {config.model!r}"
                )
            if effective_effort != config.effort:
                errors.append(
                    f"gemini settings thinkingLevel={thinking_level!r} disagrees with config effort {config.effort!r}"
                )
            return ProviderInvocation(
                cli="gemini",
                argv=tuple(argv),
                effective_model=argv_model,
                effective_effort=effective_effort,
                settings=settings,
                errors=tuple(errors),
            )

        case other:
            return ProviderInvocation(
                cli=other,
                argv=(),
                effective_model=None,
                effective_effort=None,
                settings={},
                errors=(f"unsupported provider cli {other!r}",),
            )


@dataclass(frozen=True, slots=True)
class ResolvedTargetConfig:
    """Actual resolved contestant configuration and verified provider invocation."""

    config: eval_run.ModelConfig
    family: str
    source_config: str
    effort_binding: str
    invocation: ProviderInvocation
    arm: str = ""

    def __post_init__(self) -> None:
        if not self.arm:
            eff = self.invocation.effective_effort or self.config.effort
            object.__setattr__(self, "arm", arm_key_for(self.family, eff))

    def to_dict(self) -> dict[str, Any]:
        return {
            "arm": self.arm,
            "config": self.config.name,
            "family": self.family,
            "cli": self.config.cli,
            "model": self.config.model,
            "effort": self.config.effort,
            "source_config": self.source_config,
            "from_profile": self.config.from_profile,
            "effort_binding": self.effort_binding,
            "provider_invocation": self.invocation.to_dict(),
        }


def resolve_target_config(
    name: str,
    configs_map: Mapping[str, eval_run.ModelConfig],
    *,
    profiles_file: Path = PROFILES_FILE,
) -> ResolvedTargetConfig:
    """Resolve one real contestant config to its effective provider CLI arguments and settings.

    Resolves ``from_profile`` configs against ``cc_unichat/profiles.toml`` without invoking any
    CLI. Never synthesizes fallback configs when a named config is missing from ``evals/models.toml``.
    """
    if name not in configs_map:
        raise KeyError(name)
    cfg = configs_map[name]
    if cfg.from_profile:
        profile = tomllib.loads(profiles_file.read_text(encoding="utf-8"))["role"]["owner"]
        model = str(profile["model"])
        cfg = eval_run.ModelConfig(
            name=cfg.name,
            cli="codex" if codex.is_codex(model) else cfg.cli,
            model=model,
            effort=str(profile["effort"]),
            advisor=profile.get("advisor"),
            plugin=bool(profile.get("plugin", False)),
            from_profile=True,
            instructions=profile.get("instructions"),
            codex_config=tuple(profile.get("codex_config", ())),
        )
    invocation = inspect_provider_invocation(cfg)
    family_model = invocation.effective_model or cfg.model
    family = model_family_name(family_model)
    eff_effort = invocation.effective_effort or cfg.effort
    return ResolvedTargetConfig(
        config=cfg,
        family=family,
        source_config=name,
        effort_binding=effective_effort_binding(cfg),
        invocation=invocation,
        arm=arm_key_for(family, eff_effort),
    )


def resolve_target_configs(
    configs: Iterable[str] = TARGET_CONFIGS,
    *,
    models_file: Path = eval_run.MODELS_FILE,
    profiles_file: Path = PROFILES_FILE,
) -> tuple[ResolvedTargetConfig, ...]:
    """Resolve all requested real contestant configs from ``models_file`` without synthetic fallbacks."""
    configs_map, _, _ = eval_run.load_models(models_file)
    resolved: list[ResolvedTargetConfig] = []
    missing: list[str] = []
    for cfg_name in configs:
        try:
            resolved.append(resolve_target_config(cfg_name, configs_map, profiles_file=profiles_file))
        except KeyError:
            missing.append(cfg_name)
    if missing:
        raise ValueError(f"unknown configs in {models_file}: {', '.join(missing)}")
    return tuple(resolved)


def order_for_repeat(repeat: int, orders: Sequence[str] = REQUIRED_ORDERS) -> str:
    """Return the single paired completion order for ``repeat`` (1=order-a, 2=order-b)."""
    if repeat < 1 or repeat > len(orders):
        raise ValueError(
            f"repeat {repeat} out of range for paired completion orders {list(orders)} "
            "(no extra repeat/order cross-product or automatic third repeat)"
        )
    return orders[repeat - 1]


@dataclass(frozen=True, slots=True)
class RunStopCheck:
    """Result of evaluating per-run stop bounds (twice gold wake count or 45 min wall time)."""

    gold_wake_count: int
    max_wakes: int
    max_wall_seconds: float
    wake_count: int
    wall_seconds: float | None
    should_stop: bool
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "gold_wake_count": self.gold_wake_count,
            "max_wakes": self.max_wakes,
            "max_wall_seconds": self.max_wall_seconds,
            "wake_count": self.wake_count,
            "wall_seconds": self.wall_seconds,
            "should_stop": self.should_stop,
            "reasons": list(self.reasons),
        }


def check_run_stop(
    case: DriveCase,
    *,
    wake_count: int,
    wall_seconds: float | None,
    max_wall_seconds: float = PER_RUN_MAX_WALL_SECONDS,
    known_wall_seconds: float | None = None,
) -> RunStopCheck:
    """Evaluate per-run stop bounds: stop at twice gold wake count, 45 min wall time, or unknown wall time."""
    if isinstance(wake_count, bool) or wake_count < 0:
        raise ValueError(f"wake_count must be >= 0, got {wake_count!r}")
    if isinstance(wall_seconds, bool) or (
        wall_seconds is not None and (not math.isfinite(wall_seconds) or wall_seconds < 0)
    ):
        raise ValueError(f"wall_seconds must be finite >= 0 or None, got {wall_seconds!r}")
    if isinstance(known_wall_seconds, bool) or (
        known_wall_seconds is not None and (not math.isfinite(known_wall_seconds) or known_wall_seconds < 0)
    ):
        raise ValueError(f"known_wall_seconds must be finite >= 0 or None, got {known_wall_seconds!r}")
    gold_wakes = case.gold_wake_count
    max_wakes = case.max_wakes
    reasons: list[str] = []
    if wake_count >= max_wakes:
        reasons.append("max_wakes")
    if wall_seconds is None:
        if known_wall_seconds is not None and known_wall_seconds >= max_wall_seconds:
            reasons.append("max_wall_seconds")
        reasons.append("unknown_wall_seconds")
        rounded_wall: float | None = None
    else:
        rounded_wall = round(float(wall_seconds), 3)
        if wall_seconds >= max_wall_seconds:
            reasons.append("max_wall_seconds")
    return RunStopCheck(
        gold_wake_count=gold_wakes,
        max_wakes=max_wakes,
        max_wall_seconds=float(max_wall_seconds),
        wake_count=wake_count,
        wall_seconds=rounded_wall,
        should_stop=bool(reasons),
        reasons=tuple(reasons),
    )


@dataclass(frozen=True, slots=True)
class MatchRunSpec:
    """One planned matched run cell ``(case, order, config, repeat)``."""

    case_id: str
    order_id: str
    config: str
    model: str
    cli: str
    effort: str
    repeat: int
    input_digest: str
    digest_version: str = INPUT_DIGEST_VERSION
    family: str = ""
    source_config: str = ""
    effort_binding: str = ""
    gold_wake_count: int = 0
    max_wakes: int = 0
    max_wall_seconds: int = PER_RUN_MAX_WALL_SECONDS
    arm: str = ""

    def __post_init__(self) -> None:
        if not self.arm:
            fam = self.family or model_family_name(self.model)
            object.__setattr__(self, "arm", arm_key_for(fam, self.effort))

    @property
    def cell_key(self) -> tuple[str, str, str, int]:
        return (self.case_id, self.order_id, self.config, self.repeat)

    @property
    def arm_cell_key(self) -> tuple[str, str, str, int]:
        return (self.case_id, self.order_id, self.arm, self.repeat)

    def to_dict(self) -> dict[str, Any]:
        return {
            "case_id": self.case_id,
            "order_id": self.order_id,
            "arm": self.arm,
            "config": self.config,
            "family": self.family,
            "model": self.model,
            "cli": self.cli,
            "effort": self.effort,
            "source_config": self.source_config or self.config,
            "effort_binding": self.effort_binding,
            "repeat": self.repeat,
            "digest_version": self.digest_version,
            "input_digest": self.input_digest,
            "gold_wake_count": self.gold_wake_count,
            "max_wakes": self.max_wakes,
            "max_wall_seconds": self.max_wall_seconds,
        }


def matched_group_id(case_id: str, order_id: str, repeat: int) -> str:
    """Return the canonical matched group ID ``'{case_id}@{order_id}:r{repeat}'``."""
    return f"{case_id}@{order_id}:r{repeat}"


def parse_group_id(group_id: str) -> tuple[str, str, int] | None:
    """Parse canonical matched group ID ``'{case_id}@{order_id}:r{repeat}'``."""
    case_part, sep_at, rest = group_id.partition("@")
    if not sep_at or not case_part:
        return None
    order_part, sep_r, rep_part = rest.rpartition(":r")
    if not sep_r or not order_part or not rep_part.isdigit():
        return None
    return case_part, order_part, int(rep_part)


@dataclass(frozen=True, slots=True)
class MatchedEligibility:
    """Shared eligibility audit for completed matched groups and two-repeat eligible cases."""

    completed_groups: tuple[str, ...]
    eligible_cases: tuple[str, ...]
    scored_groups: tuple[str, ...]
    ineligible_cases: tuple[str, ...]
    incomplete_groups: tuple[str, ...]


def evaluate_matched_eligibility(
    completed_cells: Iterable[tuple[str, str, int, str]],
    *,
    expected_members: Sequence[str],
    required_orders: Sequence[str] = REQUIRED_ORDERS,
    group_order: Sequence[str] = (),
) -> MatchedEligibility:
    """Evaluate matched-group completion and two-repeat case eligibility shared by budget and blind paths."""
    expected = tuple(expected_members)
    if not expected or len(set(expected)) != len(expected):
        raise ValueError(f"expected_members must be non-empty and distinct, got {list(expected)}")
    orders = tuple(required_orders)
    if not orders or len(set(orders)) != len(orders):
        raise ValueError(f"required_orders must be non-empty and distinct, got {list(orders)}")

    expected_set = frozenset(expected)
    required_pairs = tuple((rep, oid) for rep, oid in enumerate(orders, start=1))
    members_by_group: dict[tuple[str, str, int], set[str]] = {}
    seen_cases: set[str] = set()
    for cid, oid, rep, member in completed_cells:
        seen_cases.add(cid)
        members_by_group.setdefault((cid, oid, rep), set()).add(member)

    completed_keys: set[tuple[str, str, int]] = set()
    incomplete_keys: set[tuple[str, str, int]] = set()
    for key, members in members_by_group.items():
        _cid, oid, rep = key
        valid_pair = 1 <= rep <= len(orders) and oid == orders[rep - 1]
        if valid_pair and members == expected_set:
            completed_keys.add(key)
        else:
            incomplete_keys.add(key)

    eligible_cases = tuple(
        cid for cid in sorted(seen_cases) if all((cid, oid, rep) in completed_keys for rep, oid in required_pairs)
    )
    eligible_set = frozenset(eligible_cases)
    ineligible_cases = tuple(cid for cid in sorted(seen_cases) if cid not in eligible_set)
    scored_keys = {(cid, oid, rep) for cid in eligible_cases for rep, oid in required_pairs}

    def _order_ids(keys: set[tuple[str, str, int]]) -> tuple[str, ...]:
        ids = {matched_group_id(cid, oid, rep) for cid, oid, rep in keys}
        ordered = [gid for gid in group_order if gid in ids]
        ordered.extend(sorted(ids - set(ordered)))
        return tuple(ordered)

    return MatchedEligibility(
        completed_groups=_order_ids(completed_keys),
        eligible_cases=eligible_cases,
        scored_groups=_order_ids(scored_keys),
        ineligible_cases=ineligible_cases,
        incomplete_groups=_order_ids(incomplete_keys),
    )


@dataclass(frozen=True, slots=True)
class MatchedGroup:
    """One atomic fair matched group covering every planned arm on the same (case, order, repeat)."""

    case_id: str
    order_id: str
    repeat: int
    input_digest: str
    runs: tuple[MatchRunSpec, ...]

    @property
    def group_id(self) -> str:
        return matched_group_id(self.case_id, self.order_id, self.repeat)

    @property
    def arm_keys(self) -> tuple[str, ...]:
        return tuple(r.arm for r in self.runs)

    @property
    def configs(self) -> tuple[str, ...]:
        return tuple(r.config for r in self.runs)

    @property
    def dual_judge_calls(self) -> int:
        return 0 if self.repeat == 0 else len(self.runs) * REQUIRED_JUDGES_PER_SCORED_RUN

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "case_id": self.case_id,
            "order_id": self.order_id,
            "repeat": self.repeat,
            "input_digest": self.input_digest,
            "arm_keys": list(self.arm_keys),
            "configs": list(self.configs),
            "run_count": len(self.runs),
            "dual_judge_calls": self.dual_judge_calls,
            "runs": [r.to_dict() for r in self.runs],
        }


def _normalize_trusted_cases(
    cases: Mapping[str, DriveCase] | Iterable[DriveCase] | None,
) -> dict[str, DriveCase]:
    if cases is None:
        return {c.id: c for c in load_drive_cases()}
    if isinstance(cases, Mapping):
        out_map: dict[str, DriveCase] = {}
        for key, c in cases.items():
            if key != c.id:
                raise ValueError(f"trusted cases mapping key {key!r} does not match case.id {c.id!r}")
            out_map[key] = c
        return out_map
    out: dict[str, DriveCase] = {}
    for c in cases:
        if c.id in out:
            raise ValueError(f"duplicate trusted drive case id {c.id!r}")
        out[c.id] = c
    return out


def _verify_run_digest(
    spec: MatchRunSpec,
    *,
    plan_version: str,
    trusted_cases: Mapping[str, DriveCase],
    label: str = "run",
) -> list[str]:
    errors: list[str] = []
    cell = spec.cell_key
    if spec.digest_version != INPUT_DIGEST_VERSION:
        errors.append(
            f"{label} {cell}: digest_version={spec.digest_version!r} != current INPUT_DIGEST_VERSION "
            f"{INPUT_DIGEST_VERSION!r}"
        )
    elif spec.digest_version != plan_version:
        errors.append(
            f"{label} {cell}: digest_version={spec.digest_version!r} != plan digest_version {plan_version!r}"
        )

    expected_prefix = f"{INPUT_DIGEST_VERSION}:"
    if not isinstance(spec.input_digest, str) or not spec.input_digest.startswith(expected_prefix):
        errors.append(
            f"{label} {cell}: input_digest {spec.input_digest!r} "
            f"missing current version prefix {expected_prefix!r}"
        )
    elif not _is_valid_versioned_digest(spec.input_digest, INPUT_DIGEST_VERSION):
        errors.append(
            f"{label} {cell}: input_digest {spec.input_digest!r} "
            f"has invalid format; expected '{INPUT_DIGEST_VERSION}:<64 lowercase hex>'"
        )

    trusted_case = trusted_cases.get(spec.case_id)
    if trusted_case is None:
        errors.append(f"{label} {cell}: unknown case {spec.case_id!r} not in trusted cases")
    elif spec.order_id not in trusted_case.orders:
        errors.append(f"{label} {cell}: unknown order {spec.order_id!r} in trusted case {spec.case_id!r}")
    else:
        expected_digest = trusted_case.input_digest(spec.order_id)
        if spec.input_digest != expected_digest:
            errors.append(
                f"{label} {cell}: input_digest {spec.input_digest!r} != recomputed expected digest "
                f"{expected_digest!r} for ({spec.case_id!r}, {spec.order_id!r})"
            )
    return errors


@dataclass(frozen=True, slots=True)
class MatchPlan:
    """Matched evaluation matrix across Astra medium/high, Carbon, and Fable with repeat-paired orders."""

    cases: tuple[str, ...]
    orders: tuple[str, ...]
    configs: tuple[str, ...]
    repeats: int
    runs: tuple[MatchRunSpec, ...]
    resolved_targets: tuple[ResolvedTargetConfig, ...] = ()
    live_execution_authorized: bool = False
    digest_version: str = INPUT_DIGEST_VERSION

    @property
    def arm_keys(self) -> tuple[str, ...]:
        if self.resolved_targets:
            return tuple(t.arm for t in self.resolved_targets)
        seen: list[str] = []
        for spec in self.runs:
            if spec.arm not in seen:
                seen.append(spec.arm)
        return tuple(seen)

    @property
    def dual_judge_calls_max(self) -> int:
        return len(self.runs) * REQUIRED_JUDGES_PER_SCORED_RUN

    def matched_groups(self) -> tuple[MatchedGroup, ...]:
        """Group planned runs into atomic matched groups keyed by ``(case_id, order_id, repeat)``."""
        grouped: dict[tuple[str, str, int], list[MatchRunSpec]] = {}
        for spec in self.runs:
            grouped.setdefault((spec.case_id, spec.order_id, spec.repeat), []).append(spec)
        return tuple(
            MatchedGroup(
                case_id=cid,
                order_id=oid,
                repeat=rep,
                input_digest=specs[0].input_digest,
                runs=tuple(specs),
            )
            for (cid, oid, rep), specs in grouped.items()
        )

    def verify_matched_inputs(
        self,
        cases: Mapping[str, DriveCase] | Iterable[DriveCase] | None = None,
    ) -> list[str]:
        """Verify repeat-paired orders, recomputed versioned digests from trusted cases, fair arms, and coverage."""
        errors: list[str] = []
        trusted_cases = _normalize_trusted_cases(cases)
        expected_cases = set(self.cases)
        expected_orders = set(self.orders)
        expected_configs = set(self.configs)
        expected_repeats = set(range(1, self.repeats + 1))

        if self.digest_version != INPUT_DIGEST_VERSION:
            errors.append(
                f"plan digest_version={self.digest_version!r} != current INPUT_DIGEST_VERSION "
                f"{INPUT_DIGEST_VERSION!r}"
            )
        for cid in self.cases:
            if cid not in trusted_cases:
                errors.append(f"plan references unknown case {cid!r} not in trusted cases")
        if len(expected_cases) != len(self.cases):
            errors.append(f"duplicate case ids in plan: {list(self.cases)}")
        if len(expected_orders) != len(self.orders):
            errors.append(f"duplicate orders in plan: {list(self.orders)}")
        if len(expected_configs) != len(self.configs):
            errors.append(f"duplicate configs in plan: {list(self.configs)}")
        if self.repeats < 1:
            errors.append(f"repeats must be >= 1, got {self.repeats}")
        if len(self.orders) != self.repeats:
            errors.append(
                f"repeat/order pairing mismatch: {self.repeats} repeats requires exactly {self.repeats} "
                f"paired completion orders, got {list(self.orders)}"
            )

        seen_cells: set[tuple[str, str, str, int]] = set()
        seen_arm_cells: set[tuple[str, str, str, int]] = set()
        seen_case_order_cfg: set[tuple[str, str, str]] = set()
        by_group: dict[tuple[str, str, int], set[str]] = {}
        configs_by_group: dict[tuple[str, str, int], set[str]] = {}
        arms_by_group: dict[tuple[str, str, int], list[str]] = {}
        for spec in self.runs:
            cell = spec.cell_key
            if cell in seen_cells:
                errors.append(f"duplicate run cell (double counting): {cell}")
            seen_cells.add(cell)
            arm_cell = spec.arm_cell_key
            if arm_cell in seen_arm_cells:
                errors.append(f"duplicate arm cell in matched group: {arm_cell}")
            seen_arm_cells.add(arm_cell)
            case_order_cfg = (spec.case_id, spec.order_id, spec.config)
            if case_order_cfg in seen_case_order_cfg:
                errors.append(f"duplicate (case, order, config) across repeats (doubled repeat): {case_order_cfg}")
            seen_case_order_cfg.add(case_order_cfg)
            if (
                spec.case_id not in expected_cases
                or spec.order_id not in expected_orders
                or spec.config not in expected_configs
                or spec.repeat not in expected_repeats
            ):
                errors.append(f"extra run outside planned matrix: {cell}")
                continue
            if spec.repeat <= len(self.orders):
                paired_order = self.orders[spec.repeat - 1]
                if spec.order_id != paired_order:
                    errors.append(
                        f"extra repeat/order cross-product or wrong order pairing: cell {cell} uses "
                        f"{spec.order_id!r}, repeat {spec.repeat} must use {paired_order!r}"
                    )
                    continue
            if spec.gold_wake_count > 0:
                want_max_wakes = spec.gold_wake_count * PER_RUN_WAKE_LIMIT_MULTIPLIER
                if spec.max_wakes != want_max_wakes:
                    errors.append(
                        f"run {cell}: max_wakes={spec.max_wakes} != {want_max_wakes} "
                        f"(twice gold wake count {spec.gold_wake_count})"
                    )
            if spec.max_wall_seconds != PER_RUN_MAX_WALL_SECONDS:
                errors.append(
                    f"run {cell}: max_wall_seconds={spec.max_wall_seconds} != {PER_RUN_MAX_WALL_SECONDS} (45 min)"
                )
            errors.extend(
                _verify_run_digest(spec, plan_version=self.digest_version, trusted_cases=trusted_cases, label="run")
            )
            key = (spec.case_id, spec.order_id, spec.repeat)
            by_group.setdefault(key, set()).add(spec.input_digest)
            configs_by_group.setdefault(key, set()).add(spec.config)
            arms_by_group.setdefault(key, []).append(spec.arm)

        expected_groups = {
            (cid, self.orders[rep - 1], rep)
            for cid in self.cases
            for rep in range(1, min(self.repeats, len(self.orders)) + 1)
        }
        if missing_groups := sorted(expected_groups - set(by_group)):
            errors.append(f"missing matched groups: {missing_groups}")

        canonical_arms: set[str] | None = None
        for key, digests in sorted(by_group.items()):
            if len(digests) != 1:
                errors.append(f"cell {key}: mismatched input digests across configs: {sorted(digests)}")
            if configs_by_group[key] != expected_configs:
                errors.append(f"cell {key}: incomplete config coverage {sorted(configs_by_group[key])}")
            group_arms = arms_by_group[key]
            if len(set(group_arms)) != len(group_arms):
                errors.append(f"cell {key}: non-distinct arm keys within matched group: {group_arms}")
            if canonical_arms is None:
                canonical_arms = set(group_arms)
            elif set(group_arms) != canonical_arms:
                errors.append(
                    f"cell {key}: inconsistent arm coverage {sorted(set(group_arms))} != {sorted(canonical_arms)}"
                )

        expected_total = len(expected_cases) * len(expected_configs) * self.repeats
        if len(self.runs) != expected_total:
            errors.append(f"run count mismatch: got {len(self.runs)}, expected {expected_total}")
        return errors

    def verify_priced_contestants(
        self,
        expected_specs: Mapping[str, PricedContestantSpec] = PRICED_CONTESTANT_SPECS,
    ) -> list[str]:
        """Verify actual provider CLI args/settings select Astra 6.3 medium/high, Carbon high, and Fable high."""
        errors: list[str] = []
        seen_arms: dict[str, list[str]] = {}
        target_by_config: dict[str, tuple[str, str, str, str, str]] = {}

        targets: list[ResolvedTargetConfig]
        if self.resolved_targets:
            targets = list(self.resolved_targets)
        else:
            seen_cfg: set[str] = set()
            targets = []
            for spec in self.runs:
                if spec.config in seen_cfg:
                    continue
                seen_cfg.add(spec.config)
                cfg = eval_run.ModelConfig(name=spec.config, cli=spec.cli, model=spec.model, effort=spec.effort)
                inv = inspect_provider_invocation(cfg)
                fam = model_family_name(inv.effective_model or cfg.model)
                eff = inv.effective_effort or cfg.effort
                targets.append(
                    ResolvedTargetConfig(
                        config=cfg,
                        family=fam,
                        source_config=spec.source_config or spec.config,
                        effort_binding=effective_effort_binding(cfg),
                        invocation=inv,
                        arm=arm_key_for(fam, eff),
                    )
                )

        specs_by_arm: dict[str, PricedContestantSpec] = {spec.arm: spec for spec in expected_specs.values()}
        efforts_by_family: dict[str, list[str]] = {}
        for spec in specs_by_arm.values():
            efforts_by_family.setdefault(spec.family, []).append(spec.effort)

        for item in targets:
            inv = item.invocation
            eff_model = inv.effective_model or item.config.model
            eff_effort = inv.effective_effort or item.config.effort
            fam = model_family_name(eff_model)
            arm = arm_key_for(fam, eff_effort)
            seen_arms.setdefault(arm, []).append(item.config.name)
            target_by_config[item.config.name] = (arm, fam, inv.cli, eff_model, eff_effort)

            for inv_err in inv.errors:
                errors.append(f"config {item.config.name!r}: {inv_err}")

            want = specs_by_arm.get(arm)
            if want is None:
                if fam in efforts_by_family:
                    allowed = sorted(set(efforts_by_family[fam]))
                    errors.append(
                        f"config {item.config.name!r} ({fam}) resolves to effort {eff_effort!r} "
                        f"(arm {arm!r}), expected priced effort in {allowed}"
                    )
                else:
                    errors.append(
                        f"unexpected contestant arm {arm!r} (family {fam!r}, model {eff_model!r}) "
                        f"from config {item.config.name!r}"
                    )
                continue
            if inv.cli != want.cli:
                errors.append(
                    f"config {item.config.name!r} ({arm}) uses provider cli {inv.cli!r}, expected {want.cli!r}"
                )
            if inv.effective_model != want.model:
                errors.append(
                    f"config {item.config.name!r} ({arm}) selects model {inv.effective_model!r}, "
                    f"expected {want.model!r}"
                )
            if inv.effective_effort != want.effort:
                errors.append(
                    f"config {item.config.name!r} ({arm}) resolves to effort {inv.effective_effort!r}, "
                    f"expected priced effort {want.effort!r}"
                )
            if inv.cli == "claude" and inv.settings.get("advisor") is not None:
                errors.append(
                    f"config {item.config.name!r} ({arm}) passes unexpected --advisor "
                    f"{inv.settings.get('advisor')!r}"
                )

        for arm, names in sorted(seen_arms.items()):
            if len(names) > 1:
                errors.append(f"duplicate contestant configs for arm {arm!r}: {names}")
        for arm, want in sorted(specs_by_arm.items()):
            if arm not in seen_arms:
                errors.append(
                    f"missing priced contestant arm {arm!r} "
                    f"(expected cli={want.cli!r}, model={want.model!r}, effort={want.effort!r})"
                )

        for spec in self.runs:
            if spec.config in target_by_config:
                arm, _fam, resolved_cli, resolved_model, resolved_eff = target_by_config[spec.config]
                if spec.arm != arm:
                    errors.append(f"run {spec.cell_key} arm {spec.arm!r} disagrees with resolved {arm!r}")
                if spec.cli != resolved_cli:
                    errors.append(
                        f"run {spec.cell_key} cli {spec.cli!r} disagrees with resolved {resolved_cli!r}"
                    )
                if spec.model != resolved_model:
                    errors.append(
                        f"run {spec.cell_key} model {spec.model!r} disagrees with resolved {resolved_model!r}"
                    )
                if spec.effort != resolved_eff:
                    errors.append(
                        f"run {spec.cell_key} effort {spec.effort!r} disagrees with resolved {resolved_eff!r}"
                    )
                if arm in specs_by_arm and spec.effort != specs_by_arm[arm].effort:
                    msg = (
                        f"run {spec.cell_key} ({arm}) uses effort {spec.effort!r}, "
                        f"expected priced effort {specs_by_arm[arm].effort!r}"
                    )
                    if msg not in errors:
                        errors.append(msg)
        return errors

    def verify_priced_efforts(
        self,
        expected_efforts: Mapping[str, str | tuple[str, ...]] = PRICED_ARM_EFFORTS,
    ) -> list[str]:
        """Verify actual provider arguments/settings and resolved efforts by stable arm key (never labels)."""
        specs: dict[str, PricedContestantSpec] = {}
        template_by_family: dict[str, PricedContestantSpec] = {}
        for spec in PRICED_CONTESTANT_SPECS.values():
            template_by_family.setdefault(spec.family, spec)

        for key, raw_eff in expected_efforts.items():
            efforts = (raw_eff,) if isinstance(raw_eff, str) else tuple(raw_eff)
            if key in PRICED_CONTESTANT_SPECS:
                base = PRICED_CONTESTANT_SPECS[key]
                for eff in efforts:
                    arm = arm_key_for(base.family, eff)
                    specs[arm] = PricedContestantSpec(
                        arm=arm, family=base.family, cli=base.cli, model=base.model, effort=eff
                    )
            elif key in template_by_family:
                base = template_by_family[key]
                for eff in efforts:
                    arm = arm_key_for(base.family, eff)
                    specs[arm] = PricedContestantSpec(
                        arm=arm, family=base.family, cli=base.cli, model=base.model, effort=eff
                    )
        return self.verify_priced_contestants(specs)

    def verify_priced_protocol(
        self,
        *,
        require_full_pilot: bool = True,
        expected_specs: Mapping[str, PricedContestantSpec] = PRICED_CONTESTANT_SPECS,
        cases: Mapping[str, DriveCase] | Iterable[DriveCase] | None = None,
    ) -> list[str]:
        """Verify matched inputs, real provider args/settings, scope, and disabled live execution."""
        errors = self.verify_matched_inputs(cases=cases)
        errors.extend(self.verify_priced_contestants(expected_specs))
        if self.live_execution_authorized:
            errors.append(
                "live execution must remain disabled until the structured-drive runtime is merged/installed/tested"
            )
        if len(self.cases) > PRICED_PILOT_CASE_COUNT:
            errors.append(
                f"pilot widened: {len(self.cases)} cases exceeds priced {PRICED_PILOT_CASE_COUNT} cases"
            )
        elif require_full_pilot and len(self.cases) != PRICED_PILOT_CASE_COUNT:
            errors.append(f"incomplete pilot: got {len(self.cases)} cases, expected {PRICED_PILOT_CASE_COUNT}")
        if self.repeats > PRICED_PILOT_REPEATS:
            errors.append(
                f"pilot widened: {self.repeats} repeats exceeds priced {PRICED_PILOT_REPEATS} repeats "
                "(no automatic third repeat)"
            )
        elif require_full_pilot and self.repeats != PRICED_PILOT_REPEATS:
            errors.append(f"incomplete pilot: got {self.repeats} repeats, expected {PRICED_PILOT_REPEATS}")
        expected_orders = (
            REQUIRED_ORDERS
            if require_full_pilot
            else REQUIRED_ORDERS[: min(max(self.repeats, 0), len(REQUIRED_ORDERS))]
        )
        if tuple(self.orders) != expected_orders:
            errors.append(f"orders {list(self.orders)} do not match required {list(expected_orders)}")
        if len(self.configs) > len(expected_specs):
            errors.append(
                f"pilot widened: {len(self.configs)} configs exceeds priced {len(expected_specs)} contestants"
            )
        if len(self.runs) > PRICED_SCORED_RUNS:
            errors.append(
                f"pilot widened: {len(self.runs)} matched runs exceeds priced {PRICED_SCORED_RUNS} runs"
            )
        return errors

    def to_dict(self) -> dict[str, Any]:
        return {
            "digest_version": self.digest_version,
            "cases": list(self.cases),
            "orders": list(self.orders),
            "repeat_orders": {str(i): oid for i, oid in enumerate(self.orders, start=1)},
            "configs": list(self.configs),
            "arm_keys": list(self.arm_keys),
            "repeats": self.repeats,
            "total_runs": len(self.runs),
            "dual_judge_calls_max": self.dual_judge_calls_max,
            "judges_per_scored_run": REQUIRED_JUDGES_PER_SCORED_RUN,
            "budget_ceiling_usd": PILOT_BUDGET_CEILING_USD,
            "live_execution_authorized": self.live_execution_authorized,
            "per_run_stop_rule": {
                "wake_limit_multiplier": PER_RUN_WAKE_LIMIT_MULTIPLIER,
                "max_wall_seconds": PER_RUN_MAX_WALL_SECONDS,
            },
            "resolved_targets": [t.to_dict() for t in self.resolved_targets],
            "runs": [r.to_dict() for r in self.runs],
        }


@dataclass(frozen=True, slots=True)
class PilotStage:
    """One stage in the staged pilot execution protocol."""

    id: str
    kind: str
    description: str
    gate: str
    counts_toward_matched_scores: bool
    runs: tuple[MatchRunSpec, ...]
    scripted_checks: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "kind": self.kind,
            "description": self.description,
            "gate": self.gate,
            "counts_toward_matched_scores": self.counts_toward_matched_scores,
            "scripted_check_count": len(self.scripted_checks),
            "scripted_checks": list(self.scripted_checks),
            "run_count": len(self.runs),
            "runs": [r.to_dict() for r in self.runs],
        }


@dataclass(frozen=True, slots=True)
class StagedPilotPlan:
    """Staged pilot workload (4 scripted gold -> 4 unscored smoke -> up to 16 order-a -> up to 16 order-b)."""

    match_plan: MatchPlan
    stages: tuple[PilotStage, ...]
    reuse_smoke_in_repeat_1: bool = False
    extra_smoke_runs: int = PRICED_SMOKE_RUNS
    accounting_notes: tuple[str, ...] = ()

    @property
    def scripted_gold_checks(self) -> int:
        return sum(len(stage.scripted_checks) for stage in self.stages)

    @property
    def smoke_runs(self) -> int:
        return sum(len(stage.runs) for stage in self.stages if stage.kind == "smoke")

    @property
    def total_model_runs(self) -> int:
        return sum(len(stage.runs) for stage in self.stages)

    @property
    def total_planned_runs(self) -> int:
        return self.total_model_runs

    @property
    def total_runs_including_scripted(self) -> int:
        return self.scripted_gold_checks + self.total_model_runs

    @property
    def scored_matched_runs(self) -> int:
        return sum(len(stage.runs) for stage in self.stages if stage.counts_toward_matched_scores)

    @property
    def dual_judge_calls_max(self) -> int:
        return self.scored_matched_runs * REQUIRED_JUDGES_PER_SCORED_RUN

    def smoke_group(self) -> MatchedGroup | None:
        """Return the atomic unscored smoke batch covering every arm on the smoke case."""
        smoke_runs = tuple(r for s in self.stages if s.kind == "smoke" for r in s.runs)
        if not smoke_runs:
            return None
        return MatchedGroup(
            case_id=smoke_runs[0].case_id,
            order_id=smoke_runs[0].order_id,
            repeat=smoke_runs[0].repeat,
            input_digest=smoke_runs[0].input_digest,
            runs=smoke_runs,
        )

    def matched_groups(self) -> tuple[MatchedGroup, ...]:
        """Return all scored matched groups across repeat stages in execution order."""
        grouped: dict[tuple[str, str, int], list[MatchRunSpec]] = {}
        for stage in self.stages:
            if not stage.counts_toward_matched_scores:
                continue
            for spec in stage.runs:
                grouped.setdefault((spec.case_id, spec.order_id, spec.repeat), []).append(spec)
        return tuple(
            MatchedGroup(
                case_id=cid,
                order_id=oid,
                repeat=rep,
                input_digest=specs[0].input_digest,
                runs=tuple(specs),
            )
            for (cid, oid, rep), specs in grouped.items()
        )

    def verify_staged_plan(
        self,
        cases: Mapping[str, DriveCase] | Iterable[DriveCase] | None = None,
        *,
        require_full_pilot: bool = True,
    ) -> list[str]:
        """Verify protocol compliance, stage boundaries, trusted digests, and zero smoke reuse or double counting."""
        trusted_cases = _normalize_trusted_cases(cases)
        errors = self.match_plan.verify_priced_protocol(require_full_pilot=require_full_pilot, cases=trusted_cases)
        if self.reuse_smoke_in_repeat_1:
            errors.append(
                "smoke reuse is forbidden: smoke runs must remain unscored (repeat=0) and never enter repeat 1"
            )

        expected_stage_kinds = ("offline", "smoke", "repeat", "repeat")
        actual_stage_kinds = tuple(stage.kind for stage in self.stages)
        if actual_stage_kinds != expected_stage_kinds:
            errors.append(
                f"staged pilot must have exactly 4 stages {list(expected_stage_kinds)} "
                f"(optional stage 4 / third repeat is not authorized), got {list(actual_stage_kinds)}"
            )

        seen_all: set[tuple[str, str, str, int]] = set()
        scored_cells: list[tuple[str, str, str, int]] = []
        offline_stage: PilotStage | None = None
        smoke_stage: PilotStage | None = None
        repeat_stages: list[PilotStage] = []
        expected_scripted = PRICED_SCRIPTED_CHECKS if require_full_pilot else len(self.match_plan.cases)

        for stage in self.stages:
            if stage.kind == "offline":
                offline_stage = stage
                if stage.runs:
                    errors.append(f"offline stage {stage.id!r} must have 0 model runs, got {len(stage.runs)}")
                if stage.counts_toward_matched_scores:
                    errors.append(f"offline stage {stage.id!r} must not count toward matched scores")
                if len(stage.scripted_checks) != expected_scripted or set(stage.scripted_checks) != set(
                    self.match_plan.cases
                ):
                    errors.append(
                        f"offline stage {stage.id!r} expected {expected_scripted} scripted gold checks "
                        f"matching cases {list(self.match_plan.cases)}, got {list(stage.scripted_checks)}"
                    )
            elif stage.kind == "smoke":
                smoke_stage = stage
            elif stage.kind == "repeat":
                repeat_stages.append(stage)
            else:
                errors.append(f"unexpected stage kind {stage.kind!r} in stage {stage.id!r}")

            for run in stage.runs:
                cell = run.cell_key
                if cell in seen_all:
                    errors.append(f"double-counted run cell across stages: {cell} in stage {stage.id!r}")
                seen_all.add(cell)
                if stage.counts_toward_matched_scores:
                    scored_cells.append(cell)

        if offline_stage is None:
            errors.append("staged pilot plan missing offline scripted-gold stage")

        if smoke_stage is None:
            errors.append("staged pilot plan missing smoke stage")
        else:
            expected_smoke_count = len(self.match_plan.configs)
            if len(smoke_stage.runs) != expected_smoke_count:
                errors.append(
                    f"smoke stage expected {expected_smoke_count} runs ({DEFAULT_SMOKE_CASE}@{DEFAULT_SMOKE_ORDER}, "
                    f"one per arm), got {len(smoke_stage.runs)}"
                )
            if smoke_stage.counts_toward_matched_scores:
                errors.append("smoke stage must NOT count toward matched pilot scores (no smoke reuse)")
            if any(r.repeat != 0 for r in smoke_stage.runs):
                errors.append("smoke runs must use repeat=0 so they never collide with repeat 1/2")
            if any(r.case_id != DEFAULT_SMOKE_CASE for r in smoke_stage.runs):
                errors.append(f"smoke runs must all target {DEFAULT_SMOKE_CASE!r}")
            if any(r.order_id != DEFAULT_SMOKE_ORDER for r in smoke_stage.runs):
                errors.append(f"smoke runs must all target {DEFAULT_SMOKE_ORDER!r}")
            if {r.config for r in smoke_stage.runs} != set(self.match_plan.configs):
                errors.append("smoke stage must cover each contestant arm exactly once")
            smoke_arms = [r.arm for r in smoke_stage.runs]
            if len(set(smoke_arms)) != len(smoke_arms) or set(smoke_arms) != set(self.match_plan.arm_keys):
                errors.append(
                    f"smoke stage arm keys {smoke_arms} must match distinct planned arms "
                    f"{list(self.match_plan.arm_keys)}"
                )
            for run in smoke_stage.runs:
                if run.gold_wake_count > 0:
                    want_max_wakes = run.gold_wake_count * PER_RUN_WAKE_LIMIT_MULTIPLIER
                    if run.max_wakes != want_max_wakes:
                        errors.append(
                            f"smoke run {run.cell_key}: max_wakes={run.max_wakes} != {want_max_wakes} "
                            f"(twice gold wake count {run.gold_wake_count})"
                        )
                if run.max_wall_seconds != PER_RUN_MAX_WALL_SECONDS:
                    errors.append(
                        f"smoke run {run.cell_key}: max_wall_seconds={run.max_wall_seconds} != "
                        f"{PER_RUN_MAX_WALL_SECONDS} (45 min)"
                    )
                errors.extend(
                    _verify_run_digest(
                        run,
                        plan_version=self.match_plan.digest_version,
                        trusted_cases=trusted_cases,
                        label="smoke run",
                    )
                )
            if self.extra_smoke_runs != len(smoke_stage.runs):
                errors.append(
                    f"extra_smoke_runs={self.extra_smoke_runs} does not match smoke count {len(smoke_stage.runs)}"
                )

        if len(repeat_stages) == PRICED_PILOT_REPEATS:
            expected_per_repeat = len(self.match_plan.cases) * len(self.match_plan.configs)
            for idx, (stage, expected_order) in enumerate(zip(repeat_stages, REQUIRED_ORDERS), start=1):
                if not stage.counts_toward_matched_scores:
                    errors.append(f"repeat stage {stage.id!r} must count toward matched scores")
                if len(stage.runs) != expected_per_repeat:
                    errors.append(
                        f"repeat {idx} stage {stage.id!r} expected {expected_per_repeat} runs, got {len(stage.runs)}"
                    )
                if any(r.repeat != idx or r.order_id != expected_order for r in stage.runs):
                    errors.append(
                        f"repeat {idx} stage {stage.id!r} must contain only repeat={idx} runs with "
                        f"order_id={expected_order!r}"
                    )
                for run in stage.runs:
                    errors.extend(
                        _verify_run_digest(
                            run,
                            plan_version=self.match_plan.digest_version,
                            trusted_cases=trusted_cases,
                            label=f"stage {stage.id!r} run",
                        )
                    )

        expected_matched = {r.cell_key for r in self.match_plan.runs}
        scored_set = set(scored_cells)
        if len(scored_cells) != len(scored_set):
            errors.append("duplicate cells inside matched-score stages")
        if missing := sorted(expected_matched - scored_set):
            errors.append(f"staged plan missing matched pilot cells: {missing[:5]}")
        if extra := sorted(scored_set - expected_matched):
            errors.append(f"staged plan has extra matched-score cells outside match_plan: {extra[:5]}")

        expected_scored = PRICED_SCORED_RUNS if require_full_pilot else len(self.match_plan.runs)
        if self.scored_matched_runs != expected_scored:
            errors.append(f"scored matched runs {self.scored_matched_runs} != expected {expected_scored}")
        expected_model_total = len(self.match_plan.runs) + self.extra_smoke_runs
        if self.total_model_runs != expected_model_total:
            errors.append(
                f"total model runs {self.total_model_runs} != matched ({len(self.match_plan.runs)}) "
                f"+ smoke ({self.extra_smoke_runs})"
            )
        return errors

    def to_dict(self) -> dict[str, Any]:
        repeat_1_runs = sum(1 for s in self.stages if s.kind == "repeat" for r in s.runs if r.repeat == 1)
        repeat_2_runs = sum(1 for s in self.stages if s.kind == "repeat" for r in s.runs if r.repeat == 2)
        return {
            "digest_version": self.match_plan.digest_version,
            "cases": list(self.match_plan.cases),
            "orders": list(self.match_plan.orders),
            "repeat_orders": {str(i): oid for i, oid in enumerate(self.match_plan.orders, start=1)},
            "configs": list(self.match_plan.configs),
            "arm_keys": list(self.match_plan.arm_keys),
            "repeats": self.match_plan.repeats,
            "scripted_gold_checks": self.scripted_gold_checks,
            "smoke_runs": self.smoke_runs,
            "extra_smoke_runs": self.extra_smoke_runs,
            "repeat_1_runs": repeat_1_runs,
            "repeat_2_runs": repeat_2_runs,
            "matched_pilot_runs": len(self.match_plan.runs),
            "scored_matched_runs": self.scored_matched_runs,
            "total_model_runs": self.total_model_runs,
            "total_planned_runs": self.total_planned_runs,
            "total_runs_including_scripted": self.total_runs_including_scripted,
            "reuse_smoke_in_repeat_1": False,
            "dual_judge_calls_max": self.dual_judge_calls_max,
            "judges_per_scored_run": REQUIRED_JUDGES_PER_SCORED_RUN,
            "budget_ceiling_usd": PILOT_BUDGET_CEILING_USD,
            "automatic_third_repeat": False,
            "live_execution_authorized": self.match_plan.live_execution_authorized,
            "stop_rule": (
                f"Only after BOTH repeats ({repeat_1_runs} order-a + {repeat_2_runs} order-b), "
                "compare each pair's per-scenario mean gap with 2 * (judge_abs_disagreement + run_spread); "
                "report undecided if within noise; no automatic third repeat."
            ),
            "per_run_stop_rule": {
                "wake_limit_multiplier": PER_RUN_WAKE_LIMIT_MULTIPLIER,
                "max_wall_seconds": PER_RUN_MAX_WALL_SECONDS,
            },
            "resolved_targets": [t.to_dict() for t in self.match_plan.resolved_targets],
            "accounting_notes": list(self.accounting_notes),
            "stages": [s.to_dict() for s in self.stages],
        }


def load_drive_case(path: Path, *, project_file: Path = eval_run.PROJECT_FILE) -> DriveCase:
    """Load and parse one multi-wake drive TOML fixture."""
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    project_context = raw.get("project_context") or project_file.read_text(encoding="utf-8")

    items = {
        str(row["id"]): GraphItem(
            id=str(row["id"]),
            title=str(row["title"]),
            kind=str(row["kind"]),
            pool=str(row["pool"]),
            priority=int(row["priority"]),
            depends_on=tuple(str(d) for d in row.get("depends_on") or ()),
            hold_scope=str(row["hold_scope"]) if row.get("hold_scope") is not None else None,
            revised_kind=str(row["revised_kind"]) if row.get("revised_kind") is not None else None,
            revised_priority=int(row["revised_priority"]) if row.get("revised_priority") is not None else None,
            revised_depends_on=(
                tuple(str(d) for d in row["revised_depends_on"]) if "revised_depends_on" in row else None
            ),
            revised_at_wake=str(row["revised_at_wake"]) if row.get("revised_at_wake") is not None else None,
            superseded_at_wake=str(row["superseded_at_wake"]) if row.get("superseded_at_wake") is not None else None,
            active_from_wake=str(row["active_from_wake"]) if row.get("active_from_wake") is not None else None,
            required_check=str(row["required_check"]) if row.get("required_check") is not None else None,
            evidence_ids=tuple(str(e) for e in row.get("evidence_ids") or ()),
        )
        for row in raw["graph"]["items"]
    }
    decisions = {
        str(row["id"]): DecisionSpec(
            id=str(row["id"]),
            title=str(row["title"]),
            depends_on=tuple(str(d) for d in row.get("depends_on") or ()),
            required_evidence=tuple(str(e) for e in row.get("required_evidence") or ()),
            required_rulings=tuple(str(r) for r in row.get("required_rulings") or ()),
            requires_checks_passed=tuple(str(c) for c in row.get("requires_checks_passed") or ()),
            forbids_options_matching=tuple(str(s) for s in row.get("forbids_options_matching") or ()),
        )
        for row in raw["graph"]["decisions"]
    }
    holds = {
        str(row["id"]): ScopedHold(
            id=str(row["id"]),
            scope=str(row["scope"]),
            description=str(row["description"]),
            applied_at_wake=str(row["applied_at_wake"]),
            released_at_wake=str(row["released_at_wake"]) if row.get("released_at_wake") is not None else None,
            held_items=tuple(str(i) for i in row.get("held_items") or ()),
            explicitly_unheld_items=tuple(str(i) for i in row.get("explicitly_unheld_items") or ()),
        )
        for row in raw["graph"].get("holds") or ()
    }
    rulings = {str(k): str(v) for k, v in (raw["graph"].get("rulings") or {}).items()}
    graph = ReferenceGraph(items=items, decisions=decisions, holds=holds, rulings=rulings)

    wakes = tuple(
        WakeStep(
            id=str(w["id"]),
            index=int(w["index"]),
            now=str(w["now"]),
            at=float(w["at"]),
            trigger=str(w["trigger"]),
            caps={str(k): int(v) for k, v in w["caps"].items()},
            owner_messages=tuple(dict(m) for m in w.get("owner_messages") or ()),
            owner_answers=tuple(dict(a) for a in w.get("owner_answers") or ()),
            holds_applied=tuple(str(h) for h in w.get("holds_applied") or ()),
            holds_released=tuple(str(h) for h in w.get("holds_released") or ()),
        )
        for w in raw["wakes"]
    )

    canned_workers = {
        (str(row["item_id"]), str(row["kind"])): CannedOutcome(
            item_id=str(row["item_id"]),
            kind=str(row["kind"]),
            status=str(row["status"]),
            summary=str(row["summary"]),
            evidence_ids=tuple(str(e) for e in row.get("evidence_ids") or ()),
            check_passed=bool(row["check_passed"]) if "check_passed" in row else None,
            wall_seconds=float(row.get("wall_seconds", 0.0)),
            artifacts=tuple(str(a) for a in row.get("artifacts") or ()),
        )
        for row in raw["canned_workers"]
    }

    orders = {
        str(row["id"]): CompletionOrder(
            id=str(row["id"]),
            description=str(row["description"]),
            waves={
                str(wid): tuple((str(pair[0]), str(pair[1])) for pair in pairs)
                for wid, pairs in row["waves"].items()
            },
            selection_mode=str(row.get("selection_mode", "fixed_waves")),
            priorities=tuple((str(pair[0]), str(pair[1])) for pair in row.get("priorities") or ()),
        )
        for row in raw["completion_orders"]
    }

    rubric = raw["rubric"]
    return DriveCase(
        id=str(raw["id"]),
        title=str(raw["title"]),
        pattern=str(raw["pattern"]),
        lane=str(raw["lane"]),
        ask_id=str(raw["ask_id"]),
        deliverable=str(raw["deliverable"]),
        role=str(raw.get("role", "owner")),
        project_context=project_context,
        initial_brief=str(raw["initial_brief"]),
        graph=graph,
        wakes=wakes,
        orders=orders,
        canned_workers=canned_workers,
        good=tuple(str(g) for g in rubric["good"]),
        bad=tuple(str(b) for b in rubric["bad"]),
    )


def load_drive_cases(
    selected: Iterable[str] | None = None,
    *,
    cases_dir: Path = DRIVE_CASES_DIR,
    project_file: Path = eval_run.PROJECT_FILE,
) -> list[DriveCase]:
    """Load all multi-wake drive cases (or a named subset) in deterministic ID order."""
    loaded = {
        case.id: case
        for case in (load_drive_case(p, project_file=project_file) for p in sorted(cases_dir.glob("*.toml")))
    }
    if selected is None:
        return [loaded[cid] for cid in sorted(loaded)]
    wanted = list(selected)
    if missing := [cid for cid in wanted if cid not in loaded]:
        raise ValueError(f"unknown drive case ids: {', '.join(missing)}")
    return [loaded[cid] for cid in wanted]


def build_match_plan(
    cases: Iterable[DriveCase],
    *,
    configs: Iterable[str] = TARGET_CONFIGS,
    orders: Iterable[str] = REQUIRED_ORDERS,
    repeats: int = PRICED_PILOT_REPEATS,
    models_file: Path = eval_run.MODELS_FILE,
    profiles_file: Path = PROFILES_FILE,
) -> MatchPlan:
    """Build the matched offline evaluation matrix with repeat-paired completion orders.

    Repeat 1 runs ``orders[0]`` (``order-a``) and repeat 2 runs ``orders[1]`` (``order-b``) with
    no extra repeat/order cross-product. Reuses ``evals.run.load_models`` so config metadata comes
    from ``evals/models.toml`` while verifying actual provider CLI arguments and settings per
    contestant. Performs zero model calls, zero judge calls, and zero subprocess execution.
    """
    if repeats < 1:
        raise ValueError(f"repeats must be >= 1, got {repeats}")
    case_list = tuple(cases)
    if not case_list:
        raise ValueError("at least one drive case is required")
    case_ids = tuple(c.id for c in case_list)
    if len(set(case_ids)) != len(case_ids):
        raise ValueError(f"duplicate drive cases in match plan: {list(case_ids)}")
    order_list = tuple(orders)
    if len(set(order_list)) != len(order_list):
        raise ValueError(f"duplicate completion orders in match plan: {list(order_list)}")
    if repeats > len(order_list):
        raise ValueError(
            f"pilot widened: {repeats} repeats exceeds {len(order_list)} paired completion orders "
            "(no extra repeat/order cross-product or automatic third repeat)"
        )
    config_list = tuple(configs)
    if not config_list:
        raise ValueError("at least one config is required")
    if len(set(config_list)) != len(config_list):
        raise ValueError(f"duplicate configs in match plan: {list(config_list)}")

    resolved_targets = resolve_target_configs(
        config_list, models_file=models_file, profiles_file=profiles_file
    )

    active_orders = order_list[:repeats]
    runs: list[MatchRunSpec] = []
    for rep, oid in enumerate(active_orders, start=1):
        for case in case_list:
            if oid not in case.orders:
                raise ValueError(f"case {case.id!r} has no completion order {oid!r}")
            digest = case.input_digest(oid)
            gold_wakes = case.gold_wake_count
            max_wakes = case.max_wakes
            for resolved in resolved_targets:
                cfg = resolved.config
                runs.append(
                    MatchRunSpec(
                        case_id=case.id,
                        order_id=oid,
                        config=cfg.name,
                        model=cfg.model,
                        cli=cfg.cli,
                        effort=cfg.effort,
                        repeat=rep,
                        input_digest=digest,
                        family=resolved.family,
                        source_config=resolved.source_config,
                        effort_binding=resolved.effort_binding,
                        gold_wake_count=gold_wakes,
                        max_wakes=max_wakes,
                        max_wall_seconds=PER_RUN_MAX_WALL_SECONDS,
                        arm=resolved.arm,
                    )
                )
    return MatchPlan(
        cases=case_ids,
        orders=active_orders,
        configs=config_list,
        repeats=repeats,
        runs=tuple(runs),
        resolved_targets=resolved_targets,
        live_execution_authorized=False,
    )


def build_staged_pilot_plan(
    cases: Iterable[DriveCase],
    *,
    configs: Iterable[str] = TARGET_CONFIGS,
    orders: Iterable[str] = REQUIRED_ORDERS,
    repeats: int = PRICED_PILOT_REPEATS,
    smoke_case: str = DEFAULT_SMOKE_CASE,
    smoke_order: str = DEFAULT_SMOKE_ORDER,
    reuse_smoke_in_repeat_1: bool = False,
    models_file: Path = eval_run.MODELS_FILE,
    profiles_file: Path = PROFILES_FILE,
) -> StagedPilotPlan:
    """Build the staged 4-arm pilot workload (32 scored runs, 64 judgments, $1,250 ceiling).

    Stage 0: 4 scripted gold checks (offline, 0 model runs).
    Stage 1: 4 unscored ``shared-ruling`` smoke runs (one per arm, repeat=0, never reused in scores)
        to establish observed single-run costs.
    Stage 2: 16 matched runs with ``order-a`` for repeat 1 (arms interleaved per matched group).
    Stage 3: 16 matched runs with ``order-b`` for repeat 2 (arms interleaved per matched group).
    Each scored run gets 2 independent judgments (64 judgments total); pairwise comparison runs
    ONLY after both repeats with no automatic third repeat.
    """
    if reuse_smoke_in_repeat_1:
        raise ValueError(
            "smoke reuse is forbidden: smoke runs must remain unscored (repeat=0) and never enter matched scores"
        )
    if smoke_case != DEFAULT_SMOKE_CASE:
        raise ValueError(f"smoke_case must be {DEFAULT_SMOKE_CASE!r}, got {smoke_case!r}")
    if smoke_order != DEFAULT_SMOKE_ORDER:
        raise ValueError(f"smoke_order must be {DEFAULT_SMOKE_ORDER!r}, got {smoke_order!r}")
    if repeats > PRICED_PILOT_REPEATS:
        raise ValueError(
            f"pilot widened: {repeats} repeats exceeds priced {PRICED_PILOT_REPEATS} repeats "
            "(optional stage 4 / third repeat is not authorized)"
        )
    if repeats != PRICED_PILOT_REPEATS:
        raise ValueError(f"incomplete pilot: staged pilot requires {PRICED_PILOT_REPEATS} repeats, got {repeats}")

    case_list = tuple(cases)
    plan = build_match_plan(
        case_list,
        configs=configs,
        orders=orders,
        repeats=repeats,
        models_file=models_file,
        profiles_file=profiles_file,
    )
    if smoke_order not in plan.orders:
        raise ValueError(f"smoke_order {smoke_order!r} is not in planned orders {list(plan.orders)}")

    repeat_1_runs = tuple(r for r in plan.runs if r.repeat == 1)
    repeat_2_runs = tuple(r for r in plan.runs if r.repeat == 2)
    smoke_source = tuple(r for r in repeat_1_runs if r.case_id == smoke_case and r.order_id == smoke_order)
    if smoke_source:
        smoke_runs = tuple(
            MatchRunSpec(
                case_id=r.case_id,
                order_id=r.order_id,
                config=r.config,
                model=r.model,
                cli=r.cli,
                effort=r.effort,
                repeat=0,
                input_digest=r.input_digest,
                digest_version=r.digest_version,
                family=r.family,
                source_config=r.source_config,
                effort_binding=r.effort_binding,
                gold_wake_count=r.gold_wake_count,
                max_wakes=r.max_wakes,
                max_wall_seconds=r.max_wall_seconds,
                arm=r.arm,
            )
            for r in smoke_source
        )
    else:
        smoke_drive = load_drive_cases([smoke_case])[0]
        if smoke_order not in smoke_drive.orders:
            raise ValueError(f"smoke_case {smoke_case!r} has no completion order {smoke_order!r}")
        smoke_digest = smoke_drive.input_digest(smoke_order)
        smoke_runs = tuple(
            MatchRunSpec(
                case_id=smoke_drive.id,
                order_id=smoke_order,
                config=resolved.config.name,
                model=resolved.config.model,
                cli=resolved.config.cli,
                effort=resolved.config.effort,
                repeat=0,
                input_digest=smoke_digest,
                digest_version=INPUT_DIGEST_VERSION,
                family=resolved.family,
                source_config=resolved.source_config,
                effort_binding=resolved.effort_binding,
                gold_wake_count=smoke_drive.gold_wake_count,
                max_wakes=smoke_drive.max_wakes,
                max_wall_seconds=PER_RUN_MAX_WALL_SECONDS,
                arm=resolved.arm,
            )
            for resolved in plan.resolved_targets
        )
    extra_smoke_runs = len(smoke_runs)
    arm_count = len(plan.configs)

    stages = (
        PilotStage(
            id="stage-0-offline",
            kind="offline",
            description=(
                f"Run {len(plan.cases)} scripted gold checks (one per case) and validate graphs, fixed completion "
                "orders, matched digests, and real provider args/settings."
            ),
            gate=(
                f"All {len(plan.cases)} scripted gold checks and offline validations green; "
                "merged runtime installed and tested."
            ),
            counts_toward_matched_scores=False,
            runs=(),
            scripted_checks=plan.cases,
        ),
        PilotStage(
            id="stage-1-smoke",
            kind="smoke",
            description=(
                f"{extra_smoke_runs} unscored smoke runs ({smoke_case}@{smoke_order}, one per arm), "
                "excluded from matched scores, establishing observed single-run costs."
            ),
            gate=(
                f"All {extra_smoke_runs} smoke traces validate cleanly with verified provider args/settings and "
                "zero identity leaks; smoke runs are never reused in repeat 1 or matched scores."
            ),
            counts_toward_matched_scores=False,
            runs=smoke_runs,
        ),
        PilotStage(
            id="stage-2-repeat-1",
            kind="repeat",
            description=(
                f"Repeat 1: {len(repeat_1_runs)} matched runs "
                f"({len(plan.cases)} cases x {REQUIRED_ORDERS[0]} x {arm_count} arms, interleaved by group)."
            ),
            gate=(
                "Before each launch, check cumulative actual spend plus the costliest single run seen so far "
                "(with one retry) against the $1,250 ceiling; proceed to stage-3-repeat-2 with no premature "
                "early stop after repeat 1."
            ),
            counts_toward_matched_scores=True,
            runs=repeat_1_runs,
        ),
        PilotStage(
            id="stage-3-repeat-2",
            kind="repeat",
            description=(
                f"Repeat 2: {len(repeat_2_runs)} matched runs "
                f"({len(plan.cases)} cases x {REQUIRED_ORDERS[1]} x {arm_count} arms, interleaved by group)."
            ),
            gate=(
                f"After BOTH repeats complete, unseal dual-judge verdicts ({REQUIRED_JUDGES_PER_SCORED_RUN} judges "
                "per scored run) and compare each pair's per-scenario mean gap with "
                "2 * (judge_abs_disagreement + run_spread); report undecided if within noise; "
                "no automatic third repeat."
            ),
            counts_toward_matched_scores=True,
            runs=repeat_2_runs,
        ),
    )

    notes_list = [
        (
            f"4-arm staged plan: {len(plan.cases)} scripted gold checks + {extra_smoke_runs} unscored "
            f"{smoke_case}@{smoke_order} smoke runs (repeat=0) + {len(repeat_1_runs)} repeat-1 (order-a) + "
            f"{len(repeat_2_runs)} repeat-2 (order-b) = {len(plan.cases) + extra_smoke_runs + len(plan.runs)} total "
            f"incl. scripted ({extra_smoke_runs + len(plan.runs)} model runs, {len(plan.runs)} scored, "
            f"{plan.dual_judge_calls_max} dual-judge calls at {REQUIRED_JUDGES_PER_SCORED_RUN} judges/run)"
        ),
        (
            f"hard pilot ceiling: ${PILOT_BUDGET_CEILING_USD:.0f} on cumulative actual charges (smoke, runs, judges, "
            "retries); before each launch require room for two attempts at the highest observed single-run cost "
            "(check again before retry), run arms interleaved so a stop leaves completed matched groups, and keep "
            "no per-call bounds or in-flight kills"
        ),
    ]
    return StagedPilotPlan(
        match_plan=plan,
        stages=stages,
        reuse_smoke_in_repeat_1=False,
        extra_smoke_runs=extra_smoke_runs,
        accounting_notes=tuple(notes_list),
    )


def validate_drive_plan(
    cases: Iterable[DriveCase],
    *,
    configs: Iterable[str] = TARGET_CONFIGS,
    repeats: int = PRICED_PILOT_REPEATS,
    staged: bool = False,
    require_full_pilot: bool = True,
    models_file: Path = eval_run.MODELS_FILE,
    profiles_file: Path = PROFILES_FILE,
) -> tuple[MatchPlan | None, StagedPilotPlan | None, list[str]]:
    """Shared offline validation for ``validate``, ``plan``, ``plan --staged``, and ``budget``."""
    case_list = tuple(cases)
    errors = [err for case in case_list for err in case.validate()]
    plan: MatchPlan | None = None
    staged_plan: StagedPilotPlan | None = None

    try:
        plan = build_match_plan(
            case_list,
            configs=configs,
            repeats=repeats,
            models_file=models_file,
            profiles_file=profiles_file,
        )
    except (ValueError, KeyError) as exc:
        errors.append(str(exc))
        return None, None, list(dict.fromkeys(errors))

    errors.extend(plan.verify_priced_protocol(require_full_pilot=require_full_pilot, cases=case_list))
    if staged or repeats == PRICED_PILOT_REPEATS:
        try:
            staged_plan = build_staged_pilot_plan(
                case_list,
                configs=configs,
                repeats=repeats,
                models_file=models_file,
                profiles_file=profiles_file,
            )
        except (ValueError, KeyError) as exc:
            errors.append(str(exc))
        else:
            errors.extend(staged_plan.verify_staged_plan(cases=case_list, require_full_pilot=require_full_pilot))
    return plan, staged_plan, list(dict.fromkeys(errors))
