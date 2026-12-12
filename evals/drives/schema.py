"""Offline schema, reference graph, canned worker bank, and match plan for multi-wake drive evals."""

from __future__ import annotations

import hashlib
import json
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from evals import run as eval_run

DRIVES_DIR = Path(__file__).resolve().parent
DRIVE_CASES_DIR = DRIVES_DIR / "cases"
TARGET_CONFIGS: tuple[str, ...] = ("astra-xhigh", "carbon-xhigh", "fable-xhigh")
REQUIRED_ORDERS: tuple[str, ...] = ("order-a", "order-b")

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
    """One fixed completion schedule assigning ``(item_id, kind)`` completions to wake boundaries."""

    id: str
    description: str
    waves: dict[str, tuple[tuple[str, str], ...]]

    def ordered_completions(self, wake_ids: Iterable[str]) -> tuple[tuple[str, str], ...]:
        return tuple(pair for wid in wake_ids for pair in self.waves.get(wid, ()))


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

    def wake_index(self, wake_id: str) -> int:
        for w in self.wakes:
            if w.id == wake_id:
                return w.index
        raise KeyError(f"unknown wake id {wake_id!r} in case {self.id!r}")

    def canned_outcome(self, item_id: str, kind: str) -> CannedOutcome:
        return self.canned_workers[(item_id, kind)]

    def canonical_input(self, order_id: str) -> dict[str, Any]:
        """Return the deterministic matched input payload shared identically across all evaluated models."""
        order = self.orders[order_id]
        wake_ids = self.wake_ids()
        wakes_payload = [
            w.to_payload()
            | {
                "completions": [
                    self.canned_workers[(iid, kind)].to_payload() for iid, kind in order.waves.get(w.id, ())
                ]
            }
            for w in self.wakes
        ]
        return {
            "case_id": self.id,
            "order_id": order_id,
            "lane": self.lane,
            "ask_id": self.ask_id,
            "deliverable": self.deliverable,
            "role": self.role,
            "project_context": self.project_context,
            "initial_brief": self.initial_brief,
            "wakes": wakes_payload,
            "completion_sequence": [[iid, kind] for iid, kind in order.ordered_completions(wake_ids)],
        }

    def input_digest(self, order_id: str) -> str:
        """SHA-256 digest of the matched input for ``order_id``; identical across Astra, Carbon, and Fable."""
        return canonical_digest(self.canonical_input(order_id))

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

        for req_order in REQUIRED_ORDERS:
            if req_order not in self.orders:
                errors.append(f"case {self.id}: missing required completion order {req_order!r}")

        order_sets: dict[str, set[tuple[str, str]]] = {}
        order_seqs: dict[str, tuple[tuple[str, str], ...]] = {}
        for oid, order in self.orders.items():
            for wid in order.waves:
                if wid not in wake_set:
                    errors.append(f"case {self.id}/{oid}: unknown wake {wid!r} in completion waves")
            seq = order.ordered_completions(wake_ids)
            if len(seq) != len(set(seq)):
                errors.append(f"case {self.id}/{oid}: duplicate completions in order")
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

    def validate(self) -> list[str]:
        errors: list[str] = []
        seqs = [e.seq for e in self.events]
        if seqs != sorted(seqs) or len(seqs) != len(set(seqs)):
            errors.append(f"trace {self.trace_id}: event sequences must be strictly increasing")
        for event in self.events:
            errors.extend(event.validate())
        return errors

    def to_dict(self) -> dict[str, Any]:
        return {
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

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> DriveTrace:
        return cls(
            trace_id=str(raw["trace_id"]),
            case_id=str(raw["case_id"]),
            order_id=str(raw["order_id"]),
            config=str(raw["config"]),
            model=str(raw["model"]),
            repeat=int(raw["repeat"]),
            input_digest=str(raw["input_digest"]),
            events=tuple(DriveEvent.from_dict(e) for e in raw.get("events") or ()),
            notes=tuple(str(n) for n in raw.get("notes") or ()),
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


@dataclass(frozen=True, slots=True)
class MatchPlan:
    """Matched evaluation matrix across Astra, Carbon, and Fable with identical inputs per cell."""

    cases: tuple[str, ...]
    orders: tuple[str, ...]
    configs: tuple[str, ...]
    repeats: int
    runs: tuple[MatchRunSpec, ...]

    def verify_matched_inputs(self) -> list[str]:
        """Verify that every ``(case, order, repeat)`` shares an identical input digest across all configs."""
        errors: list[str] = []
        by_group: dict[tuple[str, str, int], set[str]] = {}
        configs_by_group: dict[tuple[str, str, int], set[str]] = {}
        for spec in self.runs:
            key = (spec.case_id, spec.order_id, spec.repeat)
            by_group.setdefault(key, set()).add(spec.input_digest)
            configs_by_group.setdefault(key, set()).add(spec.config)
        expected_configs = set(self.configs)
        for key, digests in sorted(by_group.items()):
            if len(digests) != 1:
                errors.append(f"cell {key}: mismatched input digests across configs: {sorted(digests)}")
            if configs_by_group[key] != expected_configs:
                errors.append(f"cell {key}: incomplete config coverage {sorted(configs_by_group[key])}")
        return errors

    def to_dict(self) -> dict[str, Any]:
        return {
            "cases": list(self.cases),
            "orders": list(self.orders),
            "configs": list(self.configs),
            "repeats": self.repeats,
            "total_runs": len(self.runs),
            "runs": [
                {
                    "case_id": r.case_id,
                    "order_id": r.order_id,
                    "config": r.config,
                    "model": r.model,
                    "cli": r.cli,
                    "effort": r.effort,
                    "repeat": r.repeat,
                    "input_digest": r.input_digest,
                }
                for r in self.runs
            ],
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
    repeats: int = 2,
    models_file: Path = eval_run.MODELS_FILE,
) -> MatchPlan:
    """Build the matched offline evaluation matrix across configs and fixed completion orders.

    Reuses ``evals.run.load_models`` so config metadata comes from ``evals/models.toml``.
    Performs zero model calls, zero judge calls, and zero subprocess execution.
    """
    if repeats < 1:
        raise ValueError(f"repeats must be >= 1, got {repeats}")
    configs_map, _, _ = eval_run.load_models(models_file)
    config_list = tuple(configs)
    if missing := [c for c in config_list if c not in configs_map]:
        raise ValueError(f"unknown configs in {models_file}: {', '.join(missing)}")
    case_list = tuple(cases)
    order_list = tuple(orders)

    runs: list[MatchRunSpec] = []
    for case in case_list:
        for oid in order_list:
            if oid not in case.orders:
                raise ValueError(f"case {case.id!r} has no completion order {oid!r}")
            digest = case.input_digest(oid)
            for rep in range(1, repeats + 1):
                for cfg_name in config_list:
                    cfg = configs_map[cfg_name]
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
                        )
                    )
    return MatchPlan(
        cases=tuple(c.id for c in case_list),
        orders=order_list,
        configs=config_list,
        repeats=repeats,
        runs=tuple(runs),
    )
