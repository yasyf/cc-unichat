"""Offline $1,250 ceiling spend guard and matched-group accounting for multi-wake drive evals.

Enforces the Operator 1569117 launch rule with exact decimal arithmetic: before each launch, check
cumulative actual charges (smoke, runs, judges, retries; reused openings counted once) plus the
costliest single run seen so far with one retry (two attempts before an initial launch, one attempt
checked again before a retry) against the $1,250 ceiling. Runs start with smoke to establish
observed costs, run sequentially without overlapping stale totals, and interleave arms by matched
group so a stop keeps completed matched groups and reports any partial group as incomplete and
unscored. No per-call bounds, no in-flight kills, no 48-call cap, and zero paid/live calls.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any

from evals.drives.schema import (
    PILOT_BUDGET_CEILING_USD,
    REQUIRED_JUDGES_PER_SCORED_RUN,
    MatchedGroup,
    StagedPilotPlan,
)

HARD_CEILING_DEC = Decimal(str(PILOT_BUDGET_CEILING_USD))
ZERO = Decimal("0")
_ACTUAL_USD_KEYS = ("smoke_usd", "runs_usd", "judges_usd", "retries_usd")
_ACTUAL_ALLOWED_KEYS = frozenset((*_ACTUAL_USD_KEYS, "judge_calls", "shared_openings"))
_ATTEMPT_ALLOWED_KEYS = frozenset(("run_usd", "judges_usd", "succeeded", "judge_calls", "opening_id", "opening_usd"))
_PAYLOAD_ALLOWED_KEYS = frozenset(
    (
        "smoke",
        "groups",
        "default_group",
        "smoke_actual",
        "group_actuals",
        "in_flight_groups",
        "extra_reservations",
        "smoke_runs",
        "scored_runs",
        "initial_highest_single_run_usd",
    )
)


def _parse_usd(value: Any, label: str) -> tuple[Decimal | None, str | None]:
    if value is None:
        return None, f"{label} is unknown (None)"
    if isinstance(value, bool) or not isinstance(value, int | float | Decimal | str):
        return None, f"{label} has non-numeric value {value!r}"
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except InvalidOperation:
        return None, f"{label} has unparseable value {value!r}"
    if not dec.is_finite():
        return None, f"{label} must be finite, got {value!r}"
    if dec < ZERO:
        return None, f"{label} must be >= 0, got {value!r}"
    return dec, None


def _require_usd(value: Any, label: str) -> Decimal:
    dec, err = _parse_usd(value, label)
    if err is not None or dec is None:
        raise ValueError(err or f"invalid {label}")
    return dec


def _require_non_neg_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{label} must be an int >= 0, got {value!r}")
    return value


def _require_id(value: Any, label: str = "reservation_id") -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{label} must be a non-empty trimmed string, got {value!r}")
    return value


def _to_float(dec: Decimal) -> float:
    return float(dec.quantize(Decimal("0.000001")))


def _parse_shared_openings(raw: Any, label: str) -> dict[str, Decimal]:
    if not raw:
        return {}
    if not isinstance(raw, Mapping):
        raise ValueError(f"{label}.shared_openings must be a mapping of opening_id -> usd")
    return {
        _require_id(k, f"{label}.shared_openings.key"): _require_usd(v, f"{label}.shared_openings[{k!r}]")
        for k, v in raw.items()
    }


def _validate_actual_for_kind(
    kind: str,
    *,
    smoke_usd: float | Decimal | None,
    runs_usd: float | Decimal | None,
    judges_usd: float | Decimal | None,
    retries_usd: float | Decimal | None,
    judge_calls: int | None,
    shared_openings: Mapping[str, float | Decimal] | None = None,
    required_judge_calls: int,
    label: str,
) -> tuple[Decimal, Decimal, Decimal, Decimal, int, dict[str, Decimal]]:
    if all(v is None for v in (smoke_usd, runs_usd, judges_usd, retries_usd)):
        raise ValueError(f"{label}: actual spend record is empty (no dollar fields provided)")

    s_smoke = _require_usd(smoke_usd, f"{label}.smoke_usd") if smoke_usd is not None else ZERO
    s_runs = _require_usd(runs_usd, f"{label}.runs_usd") if runs_usd is not None else ZERO
    s_judges = _require_usd(judges_usd, f"{label}.judges_usd") if judges_usd is not None else ZERO
    s_retries = _require_usd(retries_usd, f"{label}.retries_usd") if retries_usd is not None else ZERO
    openings = _parse_shared_openings(shared_openings, label)

    if kind == "smoke":
        if smoke_usd is None:
            raise ValueError(f"{label}: incomplete smoke actual (smoke_usd is required)")
        if s_runs > ZERO or s_judges > ZERO:
            raise ValueError(f"{label}: smoke actual cannot record nonzero runs_usd or judges_usd")
        if openings:
            raise ValueError(f"{label}: smoke actual cannot record shared_openings")
    elif kind == "matched_group":
        if missing := [n for n, v in (("runs_usd", runs_usd), ("judges_usd", judges_usd)) if v is None]:
            raise ValueError(f"{label}: incomplete matched_group actual (missing {', '.join(missing)})")
        if s_smoke > ZERO:
            raise ValueError(f"{label}: matched_group actual cannot record nonzero smoke_usd")
        if sum(openings.values(), ZERO) > s_runs:
            raise ValueError(f"{label}: shared_openings total exceeds runs_usd")
    elif kind == "retry":
        if retries_usd is None:
            raise ValueError(f"{label}: incomplete retry actual (retries_usd is required)")
        if openings:
            raise ValueError(f"{label}: retry actual cannot record shared_openings")
    else:
        raise ValueError(f"{label}: unsupported reservation kind {kind!r}")

    settled_calls = (
        required_judge_calls if judge_calls is None else _require_non_neg_int(judge_calls, f"{label}.judge_calls")
    )
    if kind == "matched_group" and settled_calls < required_judge_calls:
        raise ValueError(
            f"{label}: matched_group settlement requires at least {required_judge_calls} judge calls "
            f"({REQUIRED_JUDGES_PER_SCORED_RUN} judges per scored run), got {settled_calls}; "
            "missing judge calls are never freed as savings"
        )
    return s_smoke, s_runs, s_judges, s_retries, settled_calls, openings


@dataclass(frozen=True, slots=True)
class ArmWorstCaseEstimate:
    """Worst-case dollar estimate for one arm in a smoke batch or matched group."""

    arm: str
    run_usd: float | Decimal | None
    judge_usd: float | Decimal | None
    retry_usd: float | Decimal | None

    def validated_total(self, *, require_judge: bool) -> tuple[Decimal | None, list[str]]:
        """Validate all required worst-case cost components and return their exact sum."""
        errors: list[str] = []
        run_d, run_err = _parse_usd(self.run_usd, f"{self.arm}.run_usd")
        if run_err:
            errors.append(run_err)
        if self.judge_usd is None and not require_judge:
            judge_d = ZERO
        else:
            judge_d, judge_err = _parse_usd(self.judge_usd, f"{self.arm}.judge_usd")
            if judge_err:
                errors.append(judge_err)
        retry_d, retry_err = _parse_usd(self.retry_usd, f"{self.arm}.retry_usd")
        if retry_err:
            errors.append(retry_err)
        if errors or run_d is None or judge_d is None or retry_d is None:
            return None, errors
        return run_d + judge_d + retry_d, []

    @classmethod
    def from_dict(cls, arm: str, raw: Mapping[str, Any]) -> ArmWorstCaseEstimate:
        return cls(arm=arm, run_usd=raw.get("run_usd"), judge_usd=raw.get("judge_usd"), retry_usd=raw.get("retry_usd"))


@dataclass(frozen=True, slots=True)
class ActualSpend:
    """Settled actual spend recorded when a smoke batch, matched group, or retry settles."""

    smoke_usd: float | Decimal | None = None
    runs_usd: float | Decimal | None = None
    judges_usd: float | Decimal | None = None
    retries_usd: float | Decimal | None = None
    judge_calls: int | None = None
    shared_openings: Mapping[str, float | Decimal] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> ActualSpend:
        if not isinstance(raw, Mapping) or not raw:
            raise ValueError("actual spend record must be a non-empty mapping")
        if unknown := sorted(set(raw) - _ACTUAL_ALLOWED_KEYS):
            raise ValueError(f"actual spend record has unknown fields: {unknown}")
        parsed = {k: _require_usd(raw[k], k) if k in raw else None for k in _ACTUAL_USD_KEYS}
        if all(v is None for v in parsed.values()):
            raise ValueError(
                "actual spend record is empty: provide at least one dollar field "
                "(smoke_usd, runs_usd, judges_usd, or retries_usd)"
            )
        calls = _require_non_neg_int(raw["judge_calls"], "judge_calls") if "judge_calls" in raw else None
        return cls(
            smoke_usd=parsed["smoke_usd"],
            runs_usd=parsed["runs_usd"],
            judges_usd=parsed["judges_usd"],
            retries_usd=parsed["retries_usd"],
            judge_calls=calls,
            shared_openings=_parse_shared_openings(raw.get("shared_openings"), "actual"),
        )


@dataclass(frozen=True, slots=True)
class RunAttemptOutcome:
    """One offline single-run attempt outcome used to simulate the per-launch spend guard."""

    run_usd: float | Decimal
    judges_usd: float | Decimal | None = None
    succeeded: bool = True
    judge_calls: int | None = None
    opening_id: str | None = None
    opening_usd: float | Decimal | None = None

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any], *, label: str) -> RunAttemptOutcome:
        if not isinstance(raw, Mapping):
            raise ValueError(f"{label} must be a JSON object")
        if unknown := sorted(set(raw) - _ATTEMPT_ALLOWED_KEYS):
            raise ValueError(f"{label} has unknown fields: {unknown}")
        if "run_usd" not in raw:
            raise ValueError(f"{label} is missing required 'run_usd'")
        succeeded = raw.get("succeeded", True)
        if not isinstance(succeeded, bool):
            raise ValueError(f"{label}.succeeded must be a bool, got {succeeded!r}")
        raw_oid = raw.get("opening_id")
        opening_id = _require_id(raw_oid, f"{label}.opening_id") if raw_oid is not None else None
        raw_ousd = raw.get("opening_usd")
        opening_d = _require_usd(raw_ousd, f"{label}.opening_usd") if raw_ousd is not None else None
        if opening_d is not None and opening_id is None:
            raise ValueError(f"{label}.opening_usd requires opening_id")
        raw_judges = raw.get("judges_usd")
        raw_calls = raw.get("judge_calls")
        return cls(
            run_usd=_require_usd(raw["run_usd"], f"{label}.run_usd"),
            judges_usd=_require_usd(raw_judges, f"{label}.judges_usd") if raw_judges is not None else None,
            succeeded=succeeded,
            judge_calls=_require_non_neg_int(raw_calls, f"{label}.judge_calls") if raw_calls is not None else None,
            opening_id=opening_id,
            opening_usd=opening_d,
        )


@dataclass(frozen=True, slots=True)
class BudgetReservation:
    """One active in-flight spend commitment."""

    reservation_id: str
    kind: str
    reserved_usd: float
    judge_calls: int
    arm_keys: tuple[str, ...]
    case_id: str | None = None
    order_id: str | None = None
    repeat: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "reservation_id": self.reservation_id,
            "kind": self.kind,
            "reserved_usd": self.reserved_usd,
            "judge_calls": self.judge_calls,
            "arm_keys": list(self.arm_keys),
            "case_id": self.case_id,
            "order_id": self.order_id,
            "repeat": self.repeat,
        }


@dataclass(frozen=True, slots=True)
class AdmissionDecision:
    """Outcome of checking one launch, retry, smoke batch, or matched group against the $1,250 ceiling."""

    group_id: str
    kind: str
    admitted: bool
    reasons: tuple[str, ...]
    details: tuple[str, ...]
    worst_case_usd: float | None
    committed_before_usd: float
    committed_after_usd: float
    remaining_after_usd: float
    ceiling_usd: float
    judge_calls_requested: int
    judge_calls_committed_after: int
    arm_keys: tuple[str, ...]
    arm: str | None = None
    attempt: int | None = None
    is_retry: bool = False
    highest_single_run_usd: float | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "group_id": self.group_id,
            "kind": self.kind,
            "admitted": self.admitted,
            "reasons": list(self.reasons),
            "details": list(self.details),
            "worst_case_usd": self.worst_case_usd,
            "committed_before_usd": self.committed_before_usd,
            "committed_after_usd": self.committed_after_usd,
            "remaining_after_usd": self.remaining_after_usd,
            "ceiling_usd": self.ceiling_usd,
            "judge_calls_requested": self.judge_calls_requested,
            "judge_calls_committed_after": self.judge_calls_committed_after,
            "arm_keys": list(self.arm_keys),
        }
        if self.arm is not None:
            out["arm"] = self.arm
            out["attempt"] = self.attempt
            out["is_retry"] = self.is_retry
        if self.highest_single_run_usd is not None:
            out["highest_single_run_usd"] = self.highest_single_run_usd
        return out


class PilotBudgetGate:
    """$1,250 cumulative spend guard for interleaved runs, matched groups, retries, and commitments."""

    live_execution_authorized: bool = False

    def __init__(
        self,
        expected_arms: Sequence[str],
        *,
        ceiling_usd: float | Decimal = PILOT_BUDGET_CEILING_USD,
        judge_slots: int = REQUIRED_JUDGES_PER_SCORED_RUN,
        planned_group_ids: Sequence[str] = (),
        smoke_group_id: str | None = None,
        initial_highest_single_run_usd: float | Decimal | None = None,
    ) -> None:
        arms = tuple(expected_arms)
        if not arms or len(set(arms)) != len(arms):
            raise ValueError(f"expected_arms must be non-empty and distinct, got {list(arms)}")
        ceiling_dec = _require_usd(ceiling_usd, "ceiling_usd")
        if ceiling_dec <= ZERO:
            raise ValueError(f"ceiling_usd must be > 0, got {ceiling_usd!r}")
        if ceiling_dec > HARD_CEILING_DEC:
            raise ValueError(
                f"ceiling_usd {ceiling_usd} exceeds hard pilot ceiling ${PILOT_BUDGET_CEILING_USD:.2f} "
                "(cannot silently expand)"
            )
        if (
            isinstance(judge_slots, bool)
            or not isinstance(judge_slots, int)
            or judge_slots != REQUIRED_JUDGES_PER_SCORED_RUN
        ):
            raise ValueError(
                f"dual-judge scoring requires exactly {REQUIRED_JUDGES_PER_SCORED_RUN} judges per scored run, "
                f"got judge_slots={judge_slots!r}"
            )
        planned = tuple(_require_id(gid, "planned_group_id") for gid in planned_group_ids)
        if len(set(planned)) != len(planned):
            raise ValueError(f"planned_group_ids must be distinct, got {list(planned)}")
        smoke_id = _require_id(smoke_group_id, "smoke_group_id") if smoke_group_id is not None else None
        if smoke_id is not None and smoke_id in planned:
            raise ValueError(f"smoke_group_id {smoke_id!r} collides with planned_group_ids")

        self.expected_arms: tuple[str, ...] = arms
        self._expected_arm_set: frozenset[str] = frozenset(arms)
        self._ceiling: Decimal = ceiling_dec
        self.judge_slots: int = judge_slots
        self.planned_group_ids: tuple[str, ...] = planned
        self._smoke_group_id: str | None = smoke_id
        self._planned_reservation_ids: frozenset[str] = frozenset(
            (*planned, *((smoke_id,) if smoke_id is not None else ()))
        )

        self._spent_smoke = self._spent_runs = self._spent_judges = self._spent_retries = ZERO
        self._settled_judge_calls = 0
        self._highest_single_run: Decimal | None = (
            _require_usd(initial_highest_single_run_usd, "initial_highest_single_run_usd")
            if initial_highest_single_run_usd is not None
            else None
        )
        self._charged_openings: dict[str, Decimal] = {}
        self._reused_opening_dedup = ZERO

        self._reservations: dict[str, tuple[BudgetReservation, Decimal]] = {}
        self._seen_reservation_ids: set[str] = set()
        self._seen_group_ids: set[str] = set()
        self._admitted_groups: list[str] = []
        self._settled_groups: set[str] = set()
        self._smoke_settled = False

        self._active_run: dict[str, Any] | None = None
        self._smoke_completed_arms: list[str] = []
        self._smoke_started = False
        self._group_completed_arms: dict[str, list[str]] = {}
        self._group_started: list[str] = []
        self._run_attempts: dict[tuple[str, str], int] = {}
        self._launch_order: list[dict[str, Any]] = []

        self._settlement_breaches: list[str] = []
        self._refusals: list[AdmissionDecision] = []

    @property
    def ceiling_usd(self) -> float:
        return _to_float(self._ceiling)

    @property
    def _spent_dec(self) -> Decimal:
        return self._spent_smoke + self._spent_runs + self._spent_judges + self._spent_retries

    @property
    def _reserved_dec(self) -> Decimal:
        return sum((amt for _, amt in self._reservations.values()), ZERO)

    @property
    def _committed_dec(self) -> Decimal:
        return self._spent_dec + self._reserved_dec

    @property
    def spent_usd(self) -> float:
        return _to_float(self._spent_dec)

    @property
    def reserved_usd(self) -> float:
        return _to_float(self._reserved_dec)

    @property
    def committed_usd(self) -> float:
        return _to_float(self._committed_dec)

    @property
    def remaining_usd(self) -> float:
        return _to_float(self._ceiling - self._committed_dec)

    @property
    def highest_single_run_usd(self) -> float | None:
        return _to_float(self._highest_single_run) if self._highest_single_run is not None else None

    @property
    def reserved_judge_calls(self) -> int:
        return sum(res.judge_calls for res, _ in self._reservations.values())

    @property
    def committed_judge_calls(self) -> int:
        return self._settled_judge_calls + self.reserved_judge_calls

    @property
    def admitted_groups(self) -> tuple[str, ...]:
        return tuple(self._admitted_groups)

    @property
    def settled_groups(self) -> tuple[str, ...]:
        return tuple(sorted(self._settled_groups))

    def _recheck_ceiling(self) -> None:
        if self._committed_dec > self._ceiling and "budget_ceiling_exceeded" not in self._settlement_breaches:
            self._settlement_breaches.append("budget_ceiling_exceeded")

    def _dedup_openings(self, runs_dec: Decimal, openings: Mapping[str, Decimal]) -> Decimal:
        deduct = ZERO
        new_openings: dict[str, Decimal] = {}
        for oid, cost in openings.items():
            if oid in self._charged_openings:
                expected = self._charged_openings[oid]
                if cost != expected:
                    raise ValueError(f"opening_id {oid!r} cost mismatch: {cost} != {expected}")
                deduct += expected
            else:
                new_openings[oid] = cost
        if deduct > runs_dec:
            raise ValueError(f"reused opening deduction {deduct} exceeds runs_usd {runs_dec}")
        self._charged_openings.update(new_openings)
        self._reused_opening_dedup += deduct
        return runs_dec - deduct

    def _apply_spend(
        self,
        *,
        smoke: Decimal = ZERO,
        runs: Decimal = ZERO,
        judges: Decimal = ZERO,
        retries: Decimal = ZERO,
        calls: int = 0,
        openings: Mapping[str, Decimal] | None = None,
        dedup_into_retries: bool = False,
    ) -> Decimal:
        if openings:
            if dedup_into_retries:
                retries = self._dedup_openings(retries, openings)
            else:
                runs = self._dedup_openings(runs, openings)
        self._spent_smoke += smoke
        self._spent_runs += runs
        self._spent_judges += judges
        self._spent_retries += retries
        self._settled_judge_calls += calls
        self._recheck_ceiling()
        return smoke + runs + judges + retries

    def _make_decision(
        self,
        *,
        group_id: str,
        kind: str,
        reasons: Sequence[str],
        details: Sequence[str],
        worst_dec: Decimal | None,
        committed_before: Decimal,
        req_judge_calls: int,
        arm_keys: tuple[str, ...],
        arm: str | None = None,
        attempt: int | None = None,
        is_retry: bool = False,
    ) -> AdmissionDecision:
        committed_after = self._committed_dec
        decision = AdmissionDecision(
            group_id=group_id,
            kind=kind,
            admitted=not reasons,
            reasons=tuple(dict.fromkeys(reasons)),
            details=tuple(details),
            worst_case_usd=_to_float(worst_dec) if worst_dec is not None else None,
            committed_before_usd=_to_float(committed_before),
            committed_after_usd=_to_float(committed_after),
            remaining_after_usd=_to_float(self._ceiling - committed_after),
            ceiling_usd=self.ceiling_usd,
            judge_calls_requested=req_judge_calls,
            judge_calls_committed_after=self.committed_judge_calls,
            arm_keys=arm_keys,
            arm=arm,
            attempt=attempt,
            is_retry=is_retry,
            highest_single_run_usd=self.highest_single_run_usd,
        )
        if not decision.admitted:
            self._refusals.append(decision)
        return decision

    def _validate_group_fairness(self, group: MatchedGroup) -> tuple[list[str], list[str]]:
        reasons: list[str] = []
        details: list[str] = []
        arms, configs = list(group.arm_keys), list(group.configs)
        if len(set(arms)) != len(arms):
            reasons.append("duplicate_arm_in_group")
            details.append(f"group {group.group_id!r} contains duplicate arm keys: {arms}")
        if len(set(configs)) != len(configs):
            reasons.append("duplicate_arm_in_group")
            details.append(f"group {group.group_id!r} contains duplicate configs: {configs}")
        if set(arms) != self._expected_arm_set:
            reasons.append("unfair_partial_group")
            missing = sorted(self._expected_arm_set - set(arms))
            extra = sorted(set(arms) - self._expected_arm_set)
            details.append(f"group {group.group_id!r} must include every arm: missing={missing}, extra={extra}")
        digests = {r.input_digest for r in group.runs}
        if digests != {group.input_digest} or any(
            (r.case_id, r.order_id, r.repeat) != (group.case_id, group.order_id, group.repeat) for r in group.runs
        ):
            reasons.append("unmatched_group_inputs")
            details.append(f"group {group.group_id!r} has mismatched digests or (case, order, repeat) metadata")
        return reasons, details

    def _evaluate_estimates(
        self,
        group: MatchedGroup,
        estimates: Mapping[str, ArmWorstCaseEstimate] | None,
        *,
        require_judge: bool,
    ) -> tuple[Decimal | None, list[str]]:
        if not estimates:
            return None, [f"group {group.group_id!r}: worst-case estimates missing for all arms"]
        total = ZERO
        errors: list[str] = []
        for arm in self.expected_arms:
            est = estimates.get(arm)
            if est is None:
                errors.append(f"group {group.group_id!r}: missing worst-case estimate for arm {arm!r}")
            elif est.arm != arm:
                errors.append(f"group {group.group_id!r}: estimate key {arm!r} disagrees with est.arm {est.arm!r}")
            else:
                arm_total, arm_errs = est.validated_total(require_judge=require_judge)
                if arm_errs or arm_total is None:
                    errors.extend(f"group {group.group_id!r}: {e}" for e in arm_errs)
                else:
                    total += arm_total
        return (None, errors) if errors else (total, [])

    def launch_run(
        self,
        group_id: str,
        arm: str,
        *,
        kind: str = "matched_group",
        is_retry: bool = False,
    ) -> AdmissionDecision:
        """Check cumulative spend + costliest single run (with one retry) before launching one run."""
        group_id = _require_id(group_id, "group_id")
        if arm not in self._expected_arm_set:
            raise ValueError(f"unknown arm {arm!r}; expected one of {list(self.expected_arms)}")
        if kind not in {"smoke", "matched_group"}:
            raise ValueError(f"unsupported launch kind {kind!r}")

        committed_before = self._committed_dec
        reasons: list[str] = []
        details: list[str] = []

        def reject(code: str, msg: str) -> None:
            reasons.append(code)
            details.append(msg)

        if self._active_run is not None or any(
            res.kind in {"smoke", "matched_group"} for res, _ in self._reservations.values()
        ):
            reject("overlapping_run_in_flight", "cannot start overlapping run against stale cumulative totals")

        if kind == "matched_group":
            if self._smoke_started and not self._smoke_settled:
                reject("smoke_incomplete", "finish smoke runs before launching scored matched-group runs")
            elif self._highest_single_run is None:
                reject("no_observed_cost", "start with smoke to establish observed costs before scored runs")
            elif self._smoke_group_id is not None and not self._smoke_settled:
                reject("smoke_incomplete", "complete smoke batch before launching scored matched-group runs")
            if group_id in self._settled_groups:
                reject("duplicate_group", f"group {group_id!r} is already completed")
            elif arm in self._group_completed_arms.get(group_id, ()):
                reject("duplicate_run", f"run ({group_id!r}, {arm!r}) already completed")
            open_partial = next((gid for gid in self._group_started if gid not in self._settled_groups), None)
            if open_partial is not None and open_partial != group_id:
                reject("partial_group_open", f"interleave arms within {open_partial!r} before starting {group_id!r}")
        else:
            if self._smoke_settled:
                reject("duplicate_group", f"smoke batch {group_id!r} is already completed")
            elif arm in self._smoke_completed_arms:
                reject("duplicate_run", f"smoke run ({group_id!r}, {arm!r}) already completed")

        prev_attempts = self._run_attempts.get((group_id, arm), 0)
        if not is_retry:
            if prev_attempts > 0:
                reject("duplicate_run", f"({group_id!r}, {arm!r}) already attempted; pass is_retry=True")
            attempts_needed = 2
        else:
            if prev_attempts == 0:
                reject("invalid_retry", f"cannot retry ({group_id!r}, {arm!r}) before initial attempt")
            elif prev_attempts >= 2:
                reject("retry_limit_exceeded", f"({group_id!r}, {arm!r}) already used its single retry")
            attempts_needed = 1

        headroom: Decimal | None = None
        if self._highest_single_run is not None:
            headroom = self._highest_single_run * attempts_needed
            if committed_before + headroom > self._ceiling:
                reject(
                    "budget_ceiling_exceeded",
                    f"({group_id!r}, {arm!r}) needs {attempts_needed}x ${_to_float(self._highest_single_run):.2f} "
                    f"+ ${_to_float(committed_before):.2f} > ${_to_float(self._ceiling):.2f}",
                )
        elif committed_before >= self._ceiling:
            reject("budget_ceiling_exceeded", f"committed ${_to_float(committed_before):.2f} at/over ceiling")

        next_attempt = prev_attempts + 1
        admitted = not reasons
        self._launch_order.append(
            {
                "group_id": group_id,
                "arm": arm,
                "kind": kind,
                "attempt": next_attempt,
                "is_retry": is_retry,
                "admitted": admitted,
                "reasons": list(dict.fromkeys(reasons)),
            }
        )
        if admitted:
            self._active_run = {
                "group_id": group_id,
                "arm": arm,
                "kind": kind,
                "attempt": next_attempt,
                "is_retry": is_retry,
            }
            self._run_attempts[(group_id, arm)] = next_attempt
            if kind == "smoke":
                self._smoke_started = True
            else:
                if group_id not in self._group_started:
                    self._group_started.append(group_id)
                if group_id not in self._admitted_groups:
                    self._admitted_groups.append(group_id)

        return self._make_decision(
            group_id=group_id,
            kind=kind,
            reasons=reasons,
            details=details,
            worst_dec=headroom,
            committed_before=committed_before,
            req_judge_calls=self.judge_slots if kind == "matched_group" else 0,
            arm_keys=(arm,),
            arm=arm,
            attempt=next_attempt,
            is_retry=is_retry,
        )

    def complete_run(
        self,
        group_id: str,
        arm: str,
        *,
        run_usd: float | Decimal,
        judges_usd: float | Decimal | None = None,
        succeeded: bool = True,
        judge_calls: int | None = None,
        opening_id: str | None = None,
        opening_usd: float | Decimal | None = None,
    ) -> dict[str, Any]:
        """Record actual charges for the currently active run and update the observed single-run high."""
        if self._active_run is None or self._active_run["group_id"] != group_id or self._active_run["arm"] != arm:
            raise KeyError(f"no active run for ({group_id!r}, {arm!r})")

        kind = str(self._active_run["kind"])
        is_retry = bool(self._active_run["is_retry"])
        attempt = int(self._active_run["attempt"])
        label = f"{group_id}/{arm}#a{attempt}"
        run_dec = _require_usd(run_usd, f"{label}.run_usd")

        if kind == "smoke":
            if judges_usd is not None and _require_usd(judges_usd, f"{label}.judges_usd") > ZERO:
                raise ValueError(f"{label}: smoke run cannot record nonzero judges_usd")
            if judge_calls is not None and _require_non_neg_int(judge_calls, f"{label}.judge_calls") > 0:
                raise ValueError(f"{label}: smoke run cannot record nonzero judge_calls")
            if opening_id is not None or opening_usd is not None:
                raise ValueError(f"{label}: smoke run cannot share opening_id with scored runs")
            judges_dec, settled_calls = ZERO, 0
        elif succeeded:
            if judges_usd is None:
                raise ValueError(f"{label}: incomplete scored run actual (judges_usd is required)")
            judges_dec = _require_usd(judges_usd, f"{label}.judges_usd")
            settled_calls = (
                self.judge_slots if judge_calls is None else _require_non_neg_int(judge_calls, f"{label}.judge_calls")
            )
            if settled_calls < self.judge_slots:
                raise ValueError(
                    f"{label}: scored run requires at least {self.judge_slots} judge calls "
                    f"({REQUIRED_JUDGES_PER_SCORED_RUN} judges per scored run), got {settled_calls}; "
                    "missing judge calls are never freed as savings"
                )
        else:
            judges_dec = _require_usd(judges_usd, f"{label}.judges_usd") if judges_usd is not None else ZERO
            settled_calls = 0 if judge_calls is None else _require_non_neg_int(judge_calls, f"{label}.judge_calls")

        openings: dict[str, Decimal] = {}
        if opening_id is not None:
            oid = _require_id(opening_id, f"{label}.opening_id")
            if oid in self._charged_openings:
                op_dec = (
                    _require_usd(opening_usd, f"{label}.opening_usd")
                    if opening_usd is not None
                    else self._charged_openings[oid]
                )
            else:
                op_dec = _require_usd(opening_usd, f"{label}.opening_usd")
                if op_dec > run_dec:
                    raise ValueError(f"{label}: opening_usd {op_dec} exceeds run_usd {run_dec}")
            openings[oid] = op_dec
        elif opening_usd is not None:
            raise ValueError(f"{label}: opening_usd requires opening_id")

        if is_retry:
            charged = self._apply_spend(
                retries=run_dec, judges=judges_dec, calls=settled_calls, openings=openings, dedup_into_retries=True
            )
        elif kind == "smoke":
            charged = self._apply_spend(smoke=run_dec)
        else:
            charged = self._apply_spend(runs=run_dec, judges=judges_dec, calls=settled_calls, openings=openings)

        self._active_run = None
        observed = run_dec + judges_dec
        self._highest_single_run = (
            observed if self._highest_single_run is None else max(self._highest_single_run, observed)
        )
        if succeeded:
            if kind == "smoke":
                self._smoke_completed_arms.append(arm)
                if set(self._smoke_completed_arms) == self._expected_arm_set:
                    self._smoke_settled = True
                    self._seen_group_ids.add(group_id)
            else:
                done = self._group_completed_arms.setdefault(group_id, [])
                done.append(arm)
                if set(done) == self._expected_arm_set:
                    self._settled_groups.add(group_id)
                    self._seen_group_ids.add(group_id)

        return {
            "group_id": group_id,
            "arm": arm,
            "kind": kind,
            "attempt": attempt,
            "succeeded": succeeded,
            "charged_usd": _to_float(charged),
            "observed_single_run_usd": _to_float(observed),
            "highest_single_run_usd": self.highest_single_run_usd,
            "spent_usd": self.spent_usd,
        }

    def admit_smoke(
        self,
        smoke_group: MatchedGroup,
        estimates: Mapping[str, ArmWorstCaseEstimate] | None,
    ) -> AdmissionDecision:
        """Admit the atomic unscored smoke batch only if all arms are present and worst-case fits the ceiling."""
        if smoke_group.repeat != 0:
            raise ValueError(f"smoke batch must use repeat=0, got repeat={smoke_group.repeat}")
        return self._admit_matched_unit(smoke_group, estimates, kind="smoke", require_judge=False)

    def admit_group(
        self,
        group: MatchedGroup,
        estimates: Mapping[str, ArmWorstCaseEstimate] | None,
    ) -> AdmissionDecision:
        """Admit the next fair matched group atomically or refuse without dropping expensive arms."""
        if group.repeat < 1:
            raise ValueError(f"scored matched group must use repeat >= 1, got repeat={group.repeat}")
        return self._admit_matched_unit(group, estimates, kind="matched_group", require_judge=True)

    def _admit_matched_unit(
        self,
        group: MatchedGroup,
        estimates: Mapping[str, ArmWorstCaseEstimate] | None,
        *,
        kind: str,
        require_judge: bool,
        record_existing: bool = False,
    ) -> AdmissionDecision:
        committed_before = self._committed_dec
        reasons: list[str] = []
        details: list[str] = []

        if group.group_id in self._seen_group_ids:
            reasons.append("duplicate_group")
            details.append(f"group {group.group_id!r} was already admitted")
        elif group.group_id in self._seen_reservation_ids or group.group_id in self._reservations:
            reasons.append("duplicate_reservation")
            details.append(f"group {group.group_id!r} collides with an existing reservation id")

        fair_reasons, fair_details = self._validate_group_fairness(group)
        reasons.extend(fair_reasons)
        details.extend(fair_details)

        worst_dec, est_errors = self._evaluate_estimates(group, estimates, require_judge=require_judge)
        if est_errors or worst_dec is None:
            reasons.append("unknown_worst_case")
            details.extend(est_errors)

        req_calls = len(self.expected_arms) * self.judge_slots if require_judge else 0
        if (worst_dec is not None and committed_before + worst_dec > self._ceiling) or committed_before > self._ceiling:
            reasons.append("budget_ceiling_exceeded")
            add_str = f"${_to_float(worst_dec):.2f}" if worst_dec is not None else "unknown"
            details.append(
                f"group {group.group_id!r} worst-case {add_str} + committed ${_to_float(committed_before):.2f} "
                f"exceeds ceiling ${_to_float(self._ceiling):.2f}"
            )

        non_ceiling = [r for r in reasons if r != "budget_ceiling_exceeded"]
        if (not reasons) or (record_existing and not non_ceiling and worst_dec is not None):
            assert worst_dec is not None
            res = BudgetReservation(
                reservation_id=group.group_id,
                kind=kind,
                reserved_usd=_to_float(worst_dec),
                judge_calls=req_calls,
                arm_keys=group.arm_keys,
                case_id=group.case_id,
                order_id=group.order_id,
                repeat=group.repeat,
            )
            self._reservations[group.group_id] = (res, worst_dec)
            self._seen_reservation_ids.add(group.group_id)
            self._seen_group_ids.add(group.group_id)
            if kind == "matched_group":
                self._admitted_groups.append(group.group_id)
            self._recheck_ceiling()

        return self._make_decision(
            group_id=group.group_id,
            kind=kind,
            reasons=reasons,
            details=details,
            worst_dec=worst_dec,
            committed_before=committed_before,
            req_judge_calls=req_calls,
            arm_keys=group.arm_keys,
        )

    def reserve_retry(
        self,
        reservation_id: str,
        worst_case_usd: float | Decimal | None,
        *,
        judge_calls: int = 0,
        record_existing: bool = False,
    ) -> AdmissionDecision:
        """Reserve worst-case budget for an explicit retry (or record an already-existing commitment)."""
        reservation_id = _require_id(reservation_id)
        judge_calls = _require_non_neg_int(judge_calls, "judge_calls")
        committed_before = self._committed_dec
        reasons: list[str] = []
        details: list[str] = []

        if (
            reservation_id in self._reservations
            or reservation_id in self._seen_reservation_ids
            or reservation_id in self._planned_reservation_ids
        ):
            reasons.append("duplicate_reservation")
            details.append(f"reservation {reservation_id!r} collides with an existing or planned reservation id")
        worst_dec, err = _parse_usd(worst_case_usd, f"{reservation_id}.worst_case_usd")
        if err or worst_dec is None:
            reasons.append("unknown_worst_case")
            details.append(err or f"{reservation_id}: unknown worst-case cost")
        if (worst_dec is not None and committed_before + worst_dec > self._ceiling) or committed_before > self._ceiling:
            reasons.append("budget_ceiling_exceeded")
            add_str = f"${_to_float(worst_dec):.2f}" if worst_dec is not None else "unknown"
            details.append(
                f"retry {reservation_id!r} {add_str} + committed ${_to_float(committed_before):.2f} "
                f"exceeds ceiling ${_to_float(self._ceiling):.2f}"
            )

        non_ceiling = [r for r in reasons if r != "budget_ceiling_exceeded"]
        if (not reasons) or (record_existing and not non_ceiling and worst_dec is not None):
            assert worst_dec is not None
            res = BudgetReservation(
                reservation_id=reservation_id,
                kind="retry",
                reserved_usd=_to_float(worst_dec),
                judge_calls=judge_calls,
                arm_keys=(),
            )
            self._reservations[reservation_id] = (res, worst_dec)
            self._seen_reservation_ids.add(reservation_id)
            self._recheck_ceiling()

        return self._make_decision(
            group_id=reservation_id,
            kind="retry",
            reasons=reasons,
            details=details,
            worst_dec=worst_dec,
            committed_before=committed_before,
            req_judge_calls=judge_calls,
            arm_keys=(),
        )

    def record_spend(
        self,
        *,
        smoke_usd: float | Decimal = 0.0,
        runs_usd: float | Decimal = 0.0,
        judges_usd: float | Decimal = 0.0,
        retries_usd: float | Decimal = 0.0,
        judge_calls: int = 0,
        shared_openings: Mapping[str, float | Decimal] | None = None,
    ) -> None:
        """Record already-settled spend (smoke, runs, judges, retries) against the $1,250 ceiling."""
        self._apply_spend(
            smoke=_require_usd(smoke_usd, "smoke_usd"),
            runs=_require_usd(runs_usd, "runs_usd"),
            judges=_require_usd(judges_usd, "judges_usd"),
            retries=_require_usd(retries_usd, "retries_usd"),
            calls=_require_non_neg_int(judge_calls, "judge_calls"),
            openings=_parse_shared_openings(shared_openings, "record_spend"),
        )

    def record_settled_group(self, group: MatchedGroup, actual: ActualSpend, *, kind: str) -> None:
        """Record an already-settled smoke batch or matched group once without requiring an estimate."""
        if group.group_id in self._seen_group_ids or group.group_id in self._seen_reservation_ids:
            raise ValueError(f"group {group.group_id!r} was already recorded")
        req_calls = len(self.expected_arms) * self.judge_slots if kind == "matched_group" else 0
        s_smoke, s_runs, s_judges, s_retries, calls, openings = _validate_actual_for_kind(
            kind,
            smoke_usd=actual.smoke_usd,
            runs_usd=actual.runs_usd,
            judges_usd=actual.judges_usd,
            retries_usd=actual.retries_usd,
            judge_calls=actual.judge_calls,
            shared_openings=actual.shared_openings,
            required_judge_calls=req_calls,
            label=group.group_id,
        )
        self._apply_spend(
            smoke=s_smoke, runs=s_runs, judges=s_judges, retries=s_retries, calls=calls, openings=openings
        )
        self._seen_group_ids.add(group.group_id)
        self._seen_reservation_ids.add(group.group_id)
        if kind == "smoke":
            self._smoke_settled = True
        else:
            self._admitted_groups.append(group.group_id)
            self._settled_groups.add(group.group_id)

    def settle(
        self,
        reservation_id: str,
        *,
        smoke_usd: float | Decimal | None = None,
        runs_usd: float | Decimal | None = None,
        judges_usd: float | Decimal | None = None,
        retries_usd: float | Decimal | None = None,
        judge_calls: int | None = None,
        shared_openings: Mapping[str, float | Decimal] | None = None,
    ) -> None:
        """Release an active reservation and record its exact settled spend across categories."""
        if reservation_id not in self._reservations:
            raise KeyError(f"no active reservation {reservation_id!r}")
        res, _ = self._reservations[reservation_id]
        s_smoke, s_runs, s_judges, s_retries, calls, openings = _validate_actual_for_kind(
            res.kind,
            smoke_usd=smoke_usd,
            runs_usd=runs_usd,
            judges_usd=judges_usd,
            retries_usd=retries_usd,
            judge_calls=judge_calls,
            shared_openings=shared_openings,
            required_judge_calls=res.judge_calls,
            label=reservation_id,
        )
        self._apply_spend(
            smoke=s_smoke, runs=s_runs, judges=s_judges, retries=s_retries, calls=calls, openings=openings
        )
        del self._reservations[reservation_id]
        if res.kind == "smoke":
            self._smoke_settled = True
        elif res.kind == "matched_group":
            self._settled_groups.add(reservation_id)

    def report(self) -> dict[str, Any]:
        """Return the complete offline budget, interleaving, and completion status audit."""
        if self.planned_group_ids:
            completed_groups = [gid for gid in self.planned_group_ids if gid in self._settled_groups]
            completed_groups.extend(sorted(self._settled_groups - set(completed_groups)))
        else:
            completed_groups = sorted(self._settled_groups)

        started_set = set(self._group_started)
        ordered_started = [gid for gid in self.planned_group_ids if gid in started_set]
        ordered_started.extend(gid for gid in self._group_started if gid not in ordered_started)
        partial_groups = [
            {
                "group_id": gid,
                "status": "incomplete",
                "scored": False,
                "completed_arms": (done := list(self._group_completed_arms.get(gid, ()))),
                "missing_arms": [arm for arm in self.expected_arms if arm not in done],
            }
            for gid in ordered_started
            if gid not in self._settled_groups
        ]

        unadmitted_planned = [gid for gid in self.planned_group_ids if gid not in self._admitted_groups]
        unsettled_planned = [
            gid for gid in self.planned_group_ids if gid in self._admitted_groups and gid not in self._settled_groups
        ]
        reasons: list[str] = list(
            dict.fromkeys(
                [
                    *(r for ref in self._refusals for r in ref.reasons),
                    *self._settlement_breaches,
                    *(("budget_ceiling_exceeded",) if self._committed_dec > self._ceiling else ()),
                    *(("overlapping_run_in_flight",) if self._active_run is not None else ()),
                    *(("smoke_incomplete",) if self._smoke_started and not self._smoke_settled else ()),
                    *(("partial_group_incomplete",) if partial_groups else ()),
                    *(("outstanding_reservations",) if self._reservations else ()),
                    *(("unadmitted_planned_groups",) if unadmitted_planned else ()),
                    *(("unsettled_planned_groups",) if unsettled_planned else ()),
                ]
            )
        )
        complete = (
            bool(self.planned_group_ids) and not reasons
            if self.planned_group_ids
            else (not reasons and bool(self._settled_groups))
        )
        high = self._highest_single_run
        return {
            "status": "complete" if complete else "incomplete",
            "complete": complete,
            "incomplete": not complete,
            "incomplete_reasons": reasons,
            "ceiling_usd": self.ceiling_usd,
            "spent_usd": self.spent_usd,
            "spent_breakdown": {
                "smoke_usd": _to_float(self._spent_smoke),
                "runs_usd": _to_float(self._spent_runs),
                "judges_usd": _to_float(self._spent_judges),
                "retries_usd": _to_float(self._spent_retries),
            },
            "reused_opening_dedup_usd": _to_float(self._reused_opening_dedup),
            "reserved_usd": self.reserved_usd,
            "committed_usd": self.committed_usd,
            "remaining_usd": self.remaining_usd,
            "highest_single_run_usd": _to_float(high) if high is not None else None,
            "next_launch_headroom_usd": _to_float(high * 2) if high is not None else None,
            "next_retry_headroom_usd": _to_float(high) if high is not None else None,
            "judges_per_scored_run": self.judge_slots,
            "settled_judge_calls": self._settled_judge_calls,
            "reserved_judge_calls": self.reserved_judge_calls,
            "committed_judge_calls": self.committed_judge_calls,
            "expected_arms": list(self.expected_arms),
            "arms_dropped": [],
            "admitted_groups": list(self._admitted_groups),
            "settled_groups": sorted(self._settled_groups),
            "completed_groups": completed_groups,
            "scored_groups": list(completed_groups),
            "partial_groups": partial_groups,
            "launch_order": list(self._launch_order),
            "outstanding_reservations": [res.to_dict() for res, _ in self._reservations.values()],
            "refused_groups": [r.to_dict() for r in self._refusals],
            "unadmitted_planned_groups": unadmitted_planned,
            "live_execution_authorized": False,
        }


def _resolve_group_estimates(
    group_id: str, group_estimates: Mapping[str, Any] | None
) -> Mapping[str, ArmWorstCaseEstimate] | None:
    if not group_estimates:
        return None
    if isinstance(next(iter(group_estimates.values())), ArmWorstCaseEstimate):
        return group_estimates
    selected = group_estimates.get(group_id)
    return selected if isinstance(selected, Mapping) else None


def _normalize_run_outcomes(
    items: Sequence[tuple[str, str, Sequence[RunAttemptOutcome]]] | None,
    *,
    expected_arms: frozenset[str],
    valid_group_ids: set[str],
    label: str,
) -> dict[tuple[str, str], tuple[RunAttemptOutcome, ...]]:
    out: dict[tuple[str, str], tuple[RunAttemptOutcome, ...]] = {}
    for idx, (gid, arm, attempts) in enumerate(items or ()):
        gid = _require_id(gid, f"{label}[{idx}].group_id")
        if gid not in valid_group_ids:
            raise ValueError(f"{label}[{idx}]: unknown group_id {gid!r}")
        if arm not in expected_arms:
            raise ValueError(f"{label}[{idx}]: unknown arm {arm!r}")
        if not attempts:
            raise ValueError(f"{label}[{idx}]: attempts must be non-empty")
        if (gid, arm) in out:
            raise ValueError(f"{label}[{idx}]: duplicate entry for ({gid!r}, {arm!r})")
        out[(gid, arm)] = tuple(attempts)
    return out


def evaluate_staged_pilot_budget(
    staged: StagedPilotPlan,
    *,
    smoke_estimates: Mapping[str, ArmWorstCaseEstimate] | None = None,
    group_estimates: (
        Mapping[str, Mapping[str, ArmWorstCaseEstimate]] | Mapping[str, ArmWorstCaseEstimate] | None
    ) = None,
    smoke_actual: ActualSpend | None = None,
    group_actuals: Mapping[str, ActualSpend] | None = None,
    in_flight_groups: Iterable[str] = (),
    extra_reservations: Sequence[tuple[str, float | Decimal | None, int]] = (),
    smoke_runs: Sequence[tuple[str, Sequence[RunAttemptOutcome]]] | None = None,
    scored_runs: Sequence[tuple[str, str, Sequence[RunAttemptOutcome]]] | None = None,
    initial_highest_single_run_usd: float | Decimal | None = None,
    ceiling_usd: float | Decimal = PILOT_BUDGET_CEILING_USD,
) -> dict[str, Any]:
    """Simulate offline $1,250 budget admission across a ``StagedPilotPlan`` (zero paid calls)."""
    smoke = staged.smoke_group()
    matched_groups = staged.matched_groups()
    group_by_id = {g.group_id: g for g in matched_groups}
    known_ids = set(group_by_id) | ({smoke.group_id} if smoke is not None else set())
    expected_arms = frozenset(staged.match_plan.arm_keys)

    in_flight_list = [_require_id(gid, "in_flight_group") for gid in in_flight_groups]
    if len(set(in_flight_list)) != len(in_flight_list):
        raise ValueError(f"duplicate entries in in_flight_groups: {in_flight_list}")
    if unknown := sorted(set(in_flight_list) - known_ids):
        raise ValueError(f"unknown in_flight_groups: {unknown}")
    in_flight = set(in_flight_list)

    validated_extras: list[tuple[str, float | Decimal | None, int]] = []
    for idx, item in enumerate(extra_reservations):
        if not isinstance(item, Sequence) or isinstance(item, str | bytes) or len(item) != 3:
            raise ValueError(f"extra_reservations[{idx}] must be (reservation_id, worst_case_usd, judge_calls)")
        res_id = _require_id(item[0], f"extra_reservations[{idx}].reservation_id")
        res_calls = _require_non_neg_int(item[2], f"extra_reservations[{idx}].judge_calls")
        validated_extras.append((res_id, item[1], res_calls))

    if smoke_actual is not None:
        if smoke is None:
            raise ValueError("smoke_actual provided for staged plan without a smoke stage")
        if smoke_runs is not None:
            raise ValueError("provide either smoke_actual or smoke_runs, not both")
        _validate_actual_for_kind(
            "smoke",
            smoke_usd=smoke_actual.smoke_usd,
            runs_usd=smoke_actual.runs_usd,
            judges_usd=smoke_actual.judges_usd,
            retries_usd=smoke_actual.retries_usd,
            judge_calls=smoke_actual.judge_calls,
            shared_openings=smoke_actual.shared_openings,
            required_judge_calls=0,
            label=smoke.group_id,
        )

    if group_actuals is not None:
        if unknown_actuals := sorted(set(group_actuals) - set(group_by_id)):
            raise ValueError(f"unknown group_actuals: {unknown_actuals}")
        for gid, actual in group_actuals.items():
            if not isinstance(actual, ActualSpend):
                raise ValueError(f"group_actuals[{gid!r}] must be an ActualSpend instance")
            _validate_actual_for_kind(
                "matched_group",
                smoke_usd=actual.smoke_usd,
                runs_usd=actual.runs_usd,
                judges_usd=actual.judges_usd,
                retries_usd=actual.retries_usd,
                judge_calls=actual.judge_calls,
                shared_openings=actual.shared_openings,
                required_judge_calls=group_by_id[gid].dual_judge_calls,
                label=gid,
            )

    if smoke_runs is not None and smoke is None:
        raise ValueError("smoke_runs provided for staged plan without a smoke stage")
    smoke_outcomes = _normalize_run_outcomes(
        [(smoke.group_id, arm, attempts) for arm, attempts in smoke_runs] if smoke_runs is not None and smoke else None,
        expected_arms=expected_arms,
        valid_group_ids={smoke.group_id} if smoke else set(),
        label="smoke_runs",
    )
    scored_outcomes = _normalize_run_outcomes(
        scored_runs, expected_arms=expected_arms, valid_group_ids=set(group_by_id), label="scored_runs"
    )
    if group_actuals and scored_outcomes:
        if overlap := sorted({gid for gid, _ in scored_outcomes} & (set(group_actuals) - in_flight)):
            raise ValueError(f"groups present in both group_actuals and scored_runs: {overlap}")

    gate = PilotBudgetGate(
        staged.match_plan.arm_keys,
        ceiling_usd=ceiling_usd,
        planned_group_ids=[g.group_id for g in matched_groups],
        smoke_group_id=smoke.group_id if smoke is not None else None,
        initial_highest_single_run_usd=initial_highest_single_run_usd,
    )
    decisions: list[dict[str, Any]] = []

    def finalize() -> dict[str, Any]:
        return gate.report() | {"decisions": decisions}

    # Phase 1: Record settled actuals and existing commitments once before any refusal.
    phase1_refused = False
    if smoke is not None and smoke_actual is not None and smoke.group_id not in in_flight:
        gate.record_settled_group(smoke, smoke_actual, kind="smoke")
    for group in matched_groups:
        if group_actuals and group.group_id in group_actuals and group.group_id not in in_flight:
            gate.record_settled_group(group, group_actuals[group.group_id], kind="matched_group")
    for res_id, res_usd, res_calls in validated_extras:
        dec = gate.reserve_retry(res_id, res_usd, judge_calls=res_calls, record_existing=True)
        decisions.append(dec.to_dict())
        phase1_refused = phase1_refused or not dec.admitted
    if smoke is not None and smoke.group_id in in_flight:
        dec = gate._admit_matched_unit(smoke, smoke_estimates, kind="smoke", require_judge=False, record_existing=True)
        decisions.append(dec.to_dict())
        phase1_refused = phase1_refused or not dec.admitted
    for group in matched_groups:
        if group.group_id in in_flight:
            est = _resolve_group_estimates(group.group_id, group_estimates)
            dec = gate._admit_matched_unit(group, est, kind="matched_group", require_judge=True, record_existing=True)
            decisions.append(dec.to_dict())
            phase1_refused = phase1_refused or not dec.admitted
    if phase1_refused or gate._committed_dec > gate._ceiling:
        return finalize()

    # Phase 2A: Interleaved per-launch observed-cost mode (Operator 1569117).
    if smoke_runs is not None or scored_runs is not None:
        def _run_attempts(group_id: str, arm: str, *, kind: str, attempts: Sequence[RunAttemptOutcome]) -> bool:
            for idx, outcome in enumerate(attempts):
                dec = gate.launch_run(group_id, arm, kind=kind, is_retry=idx > 0)
                decisions.append(dec.to_dict())
                if not dec.admitted:
                    return False
                gate.complete_run(
                    group_id,
                    arm,
                    run_usd=outcome.run_usd,
                    judges_usd=outcome.judges_usd,
                    succeeded=outcome.succeeded,
                    judge_calls=outcome.judge_calls,
                    opening_id=outcome.opening_id,
                    opening_usd=outcome.opening_usd,
                )
                if outcome.succeeded:
                    return True
            return False

        if smoke is not None and smoke_runs is not None and not gate._smoke_settled and smoke.group_id not in in_flight:
            for spec in smoke.runs:
                if (attempts := smoke_outcomes.get((smoke.group_id, spec.arm))) is None:
                    return finalize()
                if not _run_attempts(smoke.group_id, spec.arm, kind="smoke", attempts=attempts):
                    return finalize()
        for group in matched_groups:
            if group.group_id in gate._settled_groups or group.group_id in in_flight:
                continue
            for spec in group.runs:
                if (attempts := scored_outcomes.get((group.group_id, spec.arm))) is None:
                    return finalize()
                if not _run_attempts(group.group_id, spec.arm, kind="matched_group", attempts=attempts):
                    return finalize()
        return finalize()

    # Phase 2B: Estimate-based admission for remaining unsettled smoke and matched groups.
    if smoke is not None and not gate._smoke_settled and smoke.group_id not in in_flight:
        dec = gate.admit_smoke(smoke, smoke_estimates)
        decisions.append(dec.to_dict())
        if not dec.admitted:
            return finalize()
    for group in matched_groups:
        if group.group_id in gate._settled_groups or group.group_id in in_flight:
            continue
        dec = gate.admit_group(group, _resolve_group_estimates(group.group_id, group_estimates))
        decisions.append(dec.to_dict())
        if not dec.admitted:
            return finalize()
    return finalize()


def _parse_arm_estimate_map(raw: Any, label: str) -> dict[str, ArmWorstCaseEstimate] | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise ValueError(f"{label} must be a mapping of arm -> estimate")
    out: dict[str, ArmWorstCaseEstimate] = {}
    for arm, val in raw.items():
        if not isinstance(val, Mapping):
            raise ValueError(f"{label}[{arm!r}] must be a mapping of cost components")
        out[str(arm)] = ArmWorstCaseEstimate.from_dict(str(arm), val)
    return out


def _parse_attempts(raw: Mapping[str, Any], *, label: str, id_keys: frozenset[str]) -> tuple[RunAttemptOutcome, ...]:
    if "attempts" in raw:
        raw_attempts = raw["attempts"]
        if not isinstance(raw_attempts, Sequence) or isinstance(raw_attempts, str | bytes) or not raw_attempts:
            raise ValueError(f"{label}.attempts must be a non-empty list")
        if extra := sorted(set(raw) - id_keys - {"attempts"}):
            raise ValueError(f"{label} cannot combine 'attempts' with {extra}")
        return tuple(RunAttemptOutcome.from_dict(a, label=f"{label}.attempts[{i}]") for i, a in enumerate(raw_attempts))
    return (RunAttemptOutcome.from_dict({k: v for k, v in raw.items() if k not in id_keys}, label=label),)


def parse_budget_estimates_payload(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Parse an offline JSON payload for ``evaluate_staged_pilot_budget``."""
    if not isinstance(raw, Mapping):
        raise ValueError("budget estimates payload must be a JSON object")
    if unknown := sorted(set(raw) - _PAYLOAD_ALLOWED_KEYS):
        raise ValueError(f"budget payload has unknown fields: {unknown}")

    smoke_estimates = _parse_arm_estimate_map(raw.get("smoke"), "smoke")
    group_estimates: dict[str, Any] | None = None
    if raw.get("groups") is not None:
        if not isinstance(raw["groups"], Mapping):
            raise ValueError("groups must be a mapping of group_id -> arm estimates")
        group_estimates = {}
        for gid, arm_map in raw["groups"].items():
            parsed = _parse_arm_estimate_map(arm_map, f"groups[{gid!r}]")
            if parsed is None:
                raise ValueError(f"groups[{gid!r}] must be a mapping of arm estimates")
            group_estimates[str(gid)] = parsed
    elif raw.get("default_group") is not None:
        group_estimates = _parse_arm_estimate_map(raw["default_group"], "default_group")

    smoke_actual = ActualSpend.from_dict(raw["smoke_actual"]) if raw.get("smoke_actual") is not None else None
    group_actuals: dict[str, ActualSpend] | None = None
    if raw.get("group_actuals") is not None:
        if not isinstance(raw["group_actuals"], Mapping):
            raise ValueError("group_actuals must be a mapping of group_id -> actual spend")
        group_actuals = {str(gid): ActualSpend.from_dict(val) for gid, val in raw["group_actuals"].items()}

    in_flight_groups: list[str] = []
    if raw.get("in_flight_groups") is not None:
        raw_inf = raw["in_flight_groups"]
        if not isinstance(raw_inf, Sequence) or isinstance(raw_inf, str | bytes):
            raise ValueError("in_flight_groups must be a list of group ids")
        in_flight_groups = [_require_id(g, f"in_flight_groups[{i}]") for i, g in enumerate(raw_inf)]

    extra_reservations: list[tuple[str, float | Decimal | None, int]] = []
    if raw.get("extra_reservations") is not None:
        raw_ex = raw["extra_reservations"]
        if not isinstance(raw_ex, Sequence) or isinstance(raw_ex, str | bytes):
            raise ValueError("extra_reservations must be a list of reservation objects")
        for idx, item in enumerate(raw_ex):
            if not isinstance(item, Mapping):
                raise ValueError(f"extra_reservations[{idx}] must be a JSON object")
            if "reservation_id" not in item:
                raise ValueError(f"extra_reservations[{idx}] is missing required 'reservation_id'")
            res_id = _require_id(item["reservation_id"], f"extra_reservations[{idx}].reservation_id")
            res_calls = _require_non_neg_int(item.get("judge_calls", 0), f"extra_reservations[{idx}].judge_calls")
            extra_reservations.append((res_id, item.get("worst_case_usd"), res_calls))

    smoke_runs: list[tuple[str, tuple[RunAttemptOutcome, ...]]] | None = None
    if raw.get("smoke_runs") is not None:
        raw_sr = raw["smoke_runs"]
        if not isinstance(raw_sr, Sequence) or isinstance(raw_sr, str | bytes):
            raise ValueError("smoke_runs must be a list of run objects")
        smoke_runs = []
        for idx, item in enumerate(raw_sr):
            if not isinstance(item, Mapping) or "arm" not in item:
                raise ValueError(f"smoke_runs[{idx}] must be an object with 'arm'")
            arm = _require_id(item["arm"], f"smoke_runs[{idx}].arm")
            smoke_runs.append((arm, _parse_attempts(item, label=f"smoke_runs[{idx}]", id_keys=frozenset(("arm",)))))

    scored_runs: list[tuple[str, str, tuple[RunAttemptOutcome, ...]]] | None = None
    if raw.get("scored_runs") is not None:
        raw_sc = raw["scored_runs"]
        if not isinstance(raw_sc, Sequence) or isinstance(raw_sc, str | bytes):
            raise ValueError("scored_runs must be a list of run objects")
        scored_runs = []
        for idx, item in enumerate(raw_sc):
            if not isinstance(item, Mapping) or "group_id" not in item or "arm" not in item:
                raise ValueError(f"scored_runs[{idx}] must be an object with 'group_id' and 'arm'")
            gid = _require_id(item["group_id"], f"scored_runs[{idx}].group_id")
            arm = _require_id(item["arm"], f"scored_runs[{idx}].arm")
            attempts = _parse_attempts(item, label=f"scored_runs[{idx}]", id_keys=frozenset(("group_id", "arm")))
            scored_runs.append((gid, arm, attempts))

    raw_high = raw.get("initial_highest_single_run_usd")
    initial_high = _require_usd(raw_high, "initial_highest_single_run_usd") if raw_high is not None else None

    return {
        "smoke_estimates": smoke_estimates,
        "group_estimates": group_estimates,
        "smoke_actual": smoke_actual,
        "group_actuals": group_actuals,
        "in_flight_groups": in_flight_groups,
        "extra_reservations": extra_reservations,
        "smoke_runs": smoke_runs,
        "scored_runs": scored_runs,
        "initial_highest_single_run_usd": initial_high,
    }
