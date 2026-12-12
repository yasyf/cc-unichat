"""Offline $1,250 hard-ceiling budget and matched-group admission gate for multi-wake drive evals.

Accounts for smoke runs, scored coordinator runs, dual-judge calls, retries, and outstanding
in-flight reservations using exact decimal arithmetic. Refuses admission before any spend whenever
a planned cohort cannot reach a verdict under existing judge limits, or refuses the next matched
group whenever worst-case cost is unknown, exceeds the $1,250 ceiling, drops any arm, or exceeds
existing judge-call limits — reporting ``incomplete`` rather than selecting cheaper arms or
silently expanding limits. Performs zero live execution and zero paid calls.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

from evals.drives.schema import (
    MAX_MATCHED_JUDGE_CALLS,
    PILOT_BUDGET_CEILING_USD,
    MatchedGroup,
    StagedPilotPlan,
)

HARD_CEILING_DEC = Decimal(str(PILOT_BUDGET_CEILING_USD))
ZERO = Decimal("0")
REQUIRED_JUDGES_PER_SCORED_RUN = 2
_ACTUAL_USD_KEYS = ("smoke_usd", "runs_usd", "judges_usd", "retries_usd")
_ACTUAL_ALLOWED_KEYS = frozenset((*_ACTUAL_USD_KEYS, "judge_calls"))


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


def _require_reservation_id(value: Any, label: str = "reservation_id") -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{label} must be a non-empty trimmed string, got {value!r}")
    return value


def _to_float(dec: Decimal) -> float:
    return float(dec.quantize(Decimal("0.000001")))


def _validate_actual_for_kind(
    kind: str,
    *,
    smoke_usd: float | Decimal | None,
    runs_usd: float | Decimal | None,
    judges_usd: float | Decimal | None,
    retries_usd: float | Decimal | None,
    judge_calls: int | None,
    required_judge_calls: int,
    label: str,
) -> tuple[Decimal, Decimal, Decimal, Decimal, int]:
    if all(v is None for v in (smoke_usd, runs_usd, judges_usd, retries_usd)):
        raise ValueError(f"{label}: actual spend record is empty (no dollar fields provided)")

    s_smoke = _require_usd(smoke_usd, f"{label}.smoke_usd") if smoke_usd is not None else ZERO
    s_runs = _require_usd(runs_usd, f"{label}.runs_usd") if runs_usd is not None else ZERO
    s_judges = _require_usd(judges_usd, f"{label}.judges_usd") if judges_usd is not None else ZERO
    s_retries = _require_usd(retries_usd, f"{label}.retries_usd") if retries_usd is not None else ZERO

    if kind == "smoke":
        if smoke_usd is None:
            raise ValueError(f"{label}: incomplete smoke actual (smoke_usd is required)")
        if s_runs > ZERO or s_judges > ZERO:
            raise ValueError(f"{label}: smoke actual cannot record nonzero runs_usd or judges_usd")
    elif kind == "matched_group":
        missing = [
            name
            for name, val in (("runs_usd", runs_usd), ("judges_usd", judges_usd))
            if val is None
        ]
        if missing:
            raise ValueError(f"{label}: incomplete matched_group actual (missing {', '.join(missing)})")
        if s_smoke > ZERO:
            raise ValueError(f"{label}: matched_group actual cannot record nonzero smoke_usd")
    elif kind == "retry":
        if retries_usd is None:
            raise ValueError(f"{label}: incomplete retry actual (retries_usd is required)")
    else:
        raise ValueError(f"{label}: unsupported reservation kind {kind!r}")

    settled_calls = (
        required_judge_calls
        if judge_calls is None
        else _require_non_neg_int(judge_calls, f"{label}.judge_calls")
    )
    if kind == "matched_group" and settled_calls < required_judge_calls:
        raise ValueError(
            f"{label}: matched_group settlement requires at least {required_judge_calls} judge calls "
            f"({REQUIRED_JUDGES_PER_SCORED_RUN} judges per scored run), got {settled_calls}; "
            "missing judge calls are never freed as savings"
        )
    return s_smoke, s_runs, s_judges, s_retries, settled_calls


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
        return cls(
            arm=arm,
            run_usd=raw.get("run_usd"),
            judge_usd=raw.get("judge_usd"),
            retry_usd=raw.get("retry_usd"),
        )


@dataclass(frozen=True, slots=True)
class ActualSpend:
    """Settled actual spend recorded when a reservation completes or fails."""

    smoke_usd: float | Decimal | None = None
    runs_usd: float | Decimal | None = None
    judges_usd: float | Decimal | None = None
    retries_usd: float | Decimal | None = None
    judge_calls: int | None = None

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> ActualSpend:
        if not isinstance(raw, Mapping) or not raw:
            raise ValueError("actual spend record must be a non-empty mapping")
        if unknown := sorted(set(raw) - _ACTUAL_ALLOWED_KEYS):
            raise ValueError(f"actual spend record has unknown fields: {unknown}")
        parsed: dict[str, Decimal | None] = {}
        for key in _ACTUAL_USD_KEYS:
            parsed[key] = _require_usd(raw[key], key) if key in raw else None
        if all(v is None for v in parsed.values()):
            raise ValueError(
                "actual spend record is empty: provide at least one dollar field "
                "(smoke_usd, runs_usd, judges_usd, or retries_usd)"
            )
        raw_calls = _require_non_neg_int(raw["judge_calls"], "judge_calls") if "judge_calls" in raw else None
        return cls(
            smoke_usd=parsed["smoke_usd"],
            runs_usd=parsed["runs_usd"],
            judges_usd=parsed["judges_usd"],
            retries_usd=parsed["retries_usd"],
            judge_calls=raw_calls,
        )


@dataclass(frozen=True, slots=True)
class BudgetReservation:
    """One active in-flight worst-case spend and judge-call reservation."""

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
    """Outcome of evaluating one smoke batch, matched group, cohort, or retry reservation against the hard ceiling."""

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
    max_judge_calls: int
    arm_keys: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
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
            "max_judge_calls": self.max_judge_calls,
            "arm_keys": list(self.arm_keys),
        }


class PilotBudgetGate:
    """Hard-ceiling admission controller for fair matched groups, smoke runs, judges, retries, and reservations."""

    live_execution_authorized: bool = False

    def __init__(
        self,
        expected_arms: Sequence[str],
        *,
        ceiling_usd: float | Decimal = PILOT_BUDGET_CEILING_USD,
        max_judge_calls: int = MAX_MATCHED_JUDGE_CALLS,
        judge_slots: int = REQUIRED_JUDGES_PER_SCORED_RUN,
        planned_group_ids: Sequence[str] = (),
        smoke_group_id: str | None = None,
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
        _require_non_neg_int(max_judge_calls, "max_judge_calls")
        if max_judge_calls > MAX_MATCHED_JUDGE_CALLS:
            raise ValueError(
                f"max_judge_calls {max_judge_calls} exceeds existing MAX_MATCHED_JUDGE_CALLS={MAX_MATCHED_JUDGE_CALLS} "
                "(never silently expand existing judge limits)"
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

        planned = tuple(_require_reservation_id(gid, "planned_group_id") for gid in planned_group_ids)
        if len(set(planned)) != len(planned):
            raise ValueError(f"planned_group_ids must be distinct, got {list(planned)}")
        validated_smoke_id = (
            _require_reservation_id(smoke_group_id, "smoke_group_id") if smoke_group_id is not None else None
        )
        if validated_smoke_id is not None and validated_smoke_id in planned:
            raise ValueError(f"smoke_group_id {validated_smoke_id!r} collides with planned_group_ids")

        self.expected_arms: tuple[str, ...] = arms
        self._expected_arm_set: frozenset[str] = frozenset(arms)
        self._ceiling: Decimal = ceiling_dec
        self.max_judge_calls: int = max_judge_calls
        self.judge_slots: int = judge_slots
        self.planned_group_ids: tuple[str, ...] = planned
        self._smoke_group_id: str | None = validated_smoke_id
        self._planned_reservation_ids: frozenset[str] = frozenset(
            (*planned, *((validated_smoke_id,) if validated_smoke_id is not None else ()))
        )

        self._spent_smoke: Decimal = ZERO
        self._spent_runs: Decimal = ZERO
        self._spent_judges: Decimal = ZERO
        self._spent_retries: Decimal = ZERO
        self._settled_judge_calls: int = 0
        self._reservations: dict[str, tuple[BudgetReservation, Decimal]] = {}
        self._seen_reservation_ids: set[str] = set()
        self._seen_group_ids: set[str] = set()
        self._admitted_groups: list[str] = []
        self._settled_groups: set[str] = set()
        self._settlement_breaches: list[str] = []
        self._refusals: list[AdmissionDecision] = []
        self._history: list[AdmissionDecision] = []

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

    def _record_decision(self, decision: AdmissionDecision) -> AdmissionDecision:
        self._history.append(decision)
        if not decision.admitted:
            self._refusals.append(decision)
        return decision

    def _recheck_limits_after_spend(self) -> None:
        if self._committed_dec > self._ceiling and "budget_ceiling_exceeded" not in self._settlement_breaches:
            self._settlement_breaches.append("budget_ceiling_exceeded")
        if (
            self.committed_judge_calls > self.max_judge_calls
            and "judge_limit_exceeded" not in self._settlement_breaches
        ):
            self._settlement_breaches.append("judge_limit_exceeded")

    def _validate_group_fairness(self, group: MatchedGroup) -> tuple[list[str], list[str]]:
        reasons: list[str] = []
        details: list[str] = []
        arms = list(group.arm_keys)
        configs = list(group.configs)

        if len(set(arms)) != len(arms):
            reasons.append("duplicate_arm_in_group")
            details.append(f"group {group.group_id!r} contains duplicate arm keys: {arms}")
        if len(set(configs)) != len(configs):
            if "duplicate_arm_in_group" not in reasons:
                reasons.append("duplicate_arm_in_group")
            details.append(f"group {group.group_id!r} contains duplicate configs: {configs}")

        arm_set = set(arms)
        if arm_set != self._expected_arm_set:
            reasons.append("unfair_partial_group")
            missing = sorted(self._expected_arm_set - arm_set)
            extra = sorted(arm_set - self._expected_arm_set)
            details.append(
                f"group {group.group_id!r} must include every expected arm fairly (never drop arms): "
                f"missing={missing}, extra={extra}"
            )

        digests = {r.input_digest for r in group.runs}
        if digests != {group.input_digest} or any(
            r.case_id != group.case_id or r.order_id != group.order_id or r.repeat != group.repeat for r in group.runs
        ):
            reasons.append("unmatched_group_inputs")
            details.append(
                f"group {group.group_id!r} has mismatched digests or (case, order, repeat) metadata across arms"
            )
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
                continue
            if est.arm != arm:
                errors.append(
                    f"group {group.group_id!r}: estimate key {arm!r} disagrees with "
                    f"ArmWorstCaseEstimate.arm {est.arm!r}"
                )
                continue
            arm_total, arm_errs = est.validated_total(require_judge=require_judge)
            if arm_errs or arm_total is None:
                errors.extend(f"group {group.group_id!r}: {e}" for e in arm_errs)
            else:
                total += arm_total
        if errors:
            return None, errors
        return total, []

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

        req_judge_calls = len(self.expected_arms) * self.judge_slots if require_judge else 0
        if (
            (req_judge_calls > 0 and self.committed_judge_calls + req_judge_calls > self.max_judge_calls)
            or self.committed_judge_calls > self.max_judge_calls
        ):
            reasons.append("judge_limit_exceeded")
            details.append(
                f"group {group.group_id!r} needs {req_judge_calls} dual-judge calls "
                f"(committed {self.committed_judge_calls} + {req_judge_calls} = "
                f"{self.committed_judge_calls + req_judge_calls} > existing max {self.max_judge_calls}; "
                "not silently expanded)"
            )

        if (worst_dec is not None and committed_before + worst_dec > self._ceiling) or committed_before > self._ceiling:
            reasons.append("budget_ceiling_exceeded")
            add_str = f"${_to_float(worst_dec):.2f}" if worst_dec is not None else "unknown"
            details.append(
                f"group {group.group_id!r} worst-case {add_str} + committed "
                f"${_to_float(committed_before):.2f} exceeds hard ceiling ${_to_float(self._ceiling):.2f}; "
                "reporting incomplete rather than selecting cheaper arms"
            )

        if reasons:
            return self._record_decision(
                AdmissionDecision(
                    group_id=group.group_id,
                    kind=kind,
                    admitted=False,
                    reasons=tuple(dict.fromkeys(reasons)),
                    details=tuple(details),
                    worst_case_usd=_to_float(worst_dec) if worst_dec is not None else None,
                    committed_before_usd=_to_float(committed_before),
                    committed_after_usd=_to_float(committed_before),
                    remaining_after_usd=_to_float(self._ceiling - committed_before),
                    ceiling_usd=self.ceiling_usd,
                    judge_calls_requested=req_judge_calls,
                    judge_calls_committed_after=self.committed_judge_calls,
                    max_judge_calls=self.max_judge_calls,
                    arm_keys=group.arm_keys,
                )
            )

        assert worst_dec is not None
        res = BudgetReservation(
            reservation_id=group.group_id,
            kind=kind,
            reserved_usd=_to_float(worst_dec),
            judge_calls=req_judge_calls,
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
        committed_after = self._committed_dec
        return self._record_decision(
            AdmissionDecision(
                group_id=group.group_id,
                kind=kind,
                admitted=True,
                reasons=(),
                details=(),
                worst_case_usd=_to_float(worst_dec),
                committed_before_usd=_to_float(committed_before),
                committed_after_usd=_to_float(committed_after),
                remaining_after_usd=_to_float(self._ceiling - committed_after),
                ceiling_usd=self.ceiling_usd,
                judge_calls_requested=req_judge_calls,
                judge_calls_committed_after=self.committed_judge_calls,
                max_judge_calls=self.max_judge_calls,
                arm_keys=group.arm_keys,
            )
        )

    def reserve_retry(
        self,
        reservation_id: str,
        worst_case_usd: float | Decimal | None,
        *,
        judge_calls: int = 0,
    ) -> AdmissionDecision:
        """Reserve worst-case budget for an explicit retry before launching it."""
        reservation_id = _require_reservation_id(reservation_id)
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
        if (
            (judge_calls > 0 and self.committed_judge_calls + judge_calls > self.max_judge_calls)
            or self.committed_judge_calls > self.max_judge_calls
        ):
            reasons.append("judge_limit_exceeded")
            details.append(
                f"retry {reservation_id!r} judge calls {self.committed_judge_calls + judge_calls} "
                f"> existing max {self.max_judge_calls}"
            )
        if (worst_dec is not None and committed_before + worst_dec > self._ceiling) or committed_before > self._ceiling:
            reasons.append("budget_ceiling_exceeded")
            add_str = f"${_to_float(worst_dec):.2f}" if worst_dec is not None else "unknown"
            details.append(
                f"retry {reservation_id!r} worst-case {add_str} + committed "
                f"${_to_float(committed_before):.2f} exceeds hard ceiling ${_to_float(self._ceiling):.2f}"
            )

        if reasons:
            return self._record_decision(
                AdmissionDecision(
                    group_id=reservation_id,
                    kind="retry",
                    admitted=False,
                    reasons=tuple(dict.fromkeys(reasons)),
                    details=tuple(details),
                    worst_case_usd=_to_float(worst_dec) if worst_dec is not None else None,
                    committed_before_usd=_to_float(committed_before),
                    committed_after_usd=_to_float(committed_before),
                    remaining_after_usd=_to_float(self._ceiling - committed_before),
                    ceiling_usd=self.ceiling_usd,
                    judge_calls_requested=judge_calls,
                    judge_calls_committed_after=self.committed_judge_calls,
                    max_judge_calls=self.max_judge_calls,
                    arm_keys=(),
                )
            )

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
        committed_after = self._committed_dec
        return self._record_decision(
            AdmissionDecision(
                group_id=reservation_id,
                kind="retry",
                admitted=True,
                reasons=(),
                details=(),
                worst_case_usd=_to_float(worst_dec),
                committed_before_usd=_to_float(committed_before),
                committed_after_usd=_to_float(committed_after),
                remaining_after_usd=_to_float(self._ceiling - committed_after),
                ceiling_usd=self.ceiling_usd,
                judge_calls_requested=judge_calls,
                judge_calls_committed_after=self.committed_judge_calls,
                max_judge_calls=self.max_judge_calls,
                arm_keys=(),
            )
        )

    def record_spend(
        self,
        *,
        smoke_usd: float | Decimal = 0.0,
        runs_usd: float | Decimal = 0.0,
        judges_usd: float | Decimal = 0.0,
        retries_usd: float | Decimal = 0.0,
        judge_calls: int = 0,
    ) -> None:
        """Record already-settled spend (smoke, runs, judges, retries) against the hard ceiling."""
        s_smoke = _require_usd(smoke_usd, "smoke_usd")
        s_runs = _require_usd(runs_usd, "runs_usd")
        s_judges = _require_usd(judges_usd, "judges_usd")
        s_retries = _require_usd(retries_usd, "retries_usd")
        judge_calls = _require_non_neg_int(judge_calls, "judge_calls")
        self._spent_smoke += s_smoke
        self._spent_runs += s_runs
        self._spent_judges += s_judges
        self._spent_retries += s_retries
        self._settled_judge_calls += judge_calls
        self._recheck_limits_after_spend()

    def settle(
        self,
        reservation_id: str,
        *,
        smoke_usd: float | Decimal | None = None,
        runs_usd: float | Decimal | None = None,
        judges_usd: float | Decimal | None = None,
        retries_usd: float | Decimal | None = None,
        judge_calls: int | None = None,
    ) -> None:
        """Release an active reservation and record its exact settled spend across categories.

        Rejects empty or incomplete actuals and refuses to free missing dual-judge calls on scored
        groups. Retains true settlement overages against the $1,250 ceiling and 48 judge-call limit
        and marks the gate incomplete if either limit is breached.
        """
        if reservation_id not in self._reservations:
            raise KeyError(f"no active reservation {reservation_id!r}")
        res, _ = self._reservations[reservation_id]
        s_smoke, s_runs, s_judges, s_retries, settled_calls = _validate_actual_for_kind(
            res.kind,
            smoke_usd=smoke_usd,
            runs_usd=runs_usd,
            judges_usd=judges_usd,
            retries_usd=retries_usd,
            judge_calls=judge_calls,
            required_judge_calls=res.judge_calls,
            label=reservation_id,
        )

        del self._reservations[reservation_id]
        self._spent_smoke += s_smoke
        self._spent_runs += s_runs
        self._spent_judges += s_judges
        self._spent_retries += s_retries
        self._settled_judge_calls += settled_calls
        if res.kind == "matched_group":
            self._settled_groups.add(reservation_id)
        self._recheck_limits_after_spend()

    def report(self) -> dict[str, Any]:
        """Return the complete offline budget and completion status audit."""
        unadmitted_planned = [gid for gid in self.planned_group_ids if gid not in self._admitted_groups]
        unsettled_planned = [
            gid for gid in self.planned_group_ids if gid in self._admitted_groups and gid not in self._settled_groups
        ]
        incomplete_reasons: list[str] = []
        for refusal in self._refusals:
            for r in refusal.reasons:
                if r not in incomplete_reasons:
                    incomplete_reasons.append(r)
        for breach in self._settlement_breaches:
            if breach not in incomplete_reasons:
                incomplete_reasons.append(breach)
        if self._committed_dec > self._ceiling and "budget_ceiling_exceeded" not in incomplete_reasons:
            incomplete_reasons.append("budget_ceiling_exceeded")
        planned_judge_calls = len(self.planned_group_ids) * len(self.expected_arms) * self.judge_slots
        if (
            (self.committed_judge_calls > self.max_judge_calls or planned_judge_calls > self.max_judge_calls)
            and "judge_limit_exceeded" not in incomplete_reasons
        ):
            incomplete_reasons.append("judge_limit_exceeded")
        if self._reservations and "outstanding_reservations" not in incomplete_reasons:
            incomplete_reasons.append("outstanding_reservations")
        if unadmitted_planned and "unadmitted_planned_groups" not in incomplete_reasons:
            incomplete_reasons.append("unadmitted_planned_groups")
        if unsettled_planned and "unsettled_planned_groups" not in incomplete_reasons:
            incomplete_reasons.append("unsettled_planned_groups")

        complete = (
            bool(self.planned_group_ids) and not incomplete_reasons
            if self.planned_group_ids
            else (not incomplete_reasons and bool(self._settled_groups))
        )
        judge_limit_compatible = "judge_limit_exceeded" not in incomplete_reasons
        return {
            "status": "complete" if complete else "incomplete",
            "complete": complete,
            "incomplete": not complete,
            "incomplete_reasons": incomplete_reasons,
            "ceiling_usd": self.ceiling_usd,
            "spent_usd": self.spent_usd,
            "spent_breakdown": {
                "smoke_usd": _to_float(self._spent_smoke),
                "runs_usd": _to_float(self._spent_runs),
                "judges_usd": _to_float(self._spent_judges),
                "retries_usd": _to_float(self._spent_retries),
            },
            "reserved_usd": self.reserved_usd,
            "committed_usd": self.committed_usd,
            "remaining_usd": self.remaining_usd,
            "max_judge_calls": self.max_judge_calls,
            "settled_judge_calls": self._settled_judge_calls,
            "reserved_judge_calls": self.reserved_judge_calls,
            "committed_judge_calls": self.committed_judge_calls,
            "judge_limit_compatible": judge_limit_compatible,
            "expected_arms": list(self.expected_arms),
            "arms_dropped": [],
            "admitted_groups": list(self._admitted_groups),
            "settled_groups": sorted(self._settled_groups),
            "outstanding_reservations": [res.to_dict() for res, _ in self._reservations.values()],
            "refused_groups": [r.to_dict() for r in self._refusals],
            "unadmitted_planned_groups": unadmitted_planned,
            "live_execution_authorized": False,
        }


def _resolve_group_estimates(
    group_id: str,
    group_estimates: Mapping[str, Any] | None,
) -> Mapping[str, ArmWorstCaseEstimate] | None:
    if not group_estimates:
        return None
    sample = next(iter(group_estimates.values()))
    if isinstance(sample, ArmWorstCaseEstimate):
        return group_estimates
    selected = group_estimates.get(group_id)
    return selected if isinstance(selected, Mapping) else None


def evaluate_staged_pilot_budget(
    staged: StagedPilotPlan,
    *,
    smoke_estimates: Mapping[str, ArmWorstCaseEstimate] | None,
    group_estimates: Mapping[str, Mapping[str, ArmWorstCaseEstimate]]
    | Mapping[str, ArmWorstCaseEstimate]
    | None,
    smoke_actual: ActualSpend | None = None,
    group_actuals: Mapping[str, ActualSpend] | None = None,
    in_flight_groups: Iterable[str] = (),
    extra_reservations: Sequence[tuple[str, float | Decimal | None, int]] = (),
    ceiling_usd: float | Decimal = PILOT_BUDGET_CEILING_USD,
    max_judge_calls: int = MAX_MATCHED_JUDGE_CALLS,
) -> dict[str, Any]:
    """Simulate offline budget and judge-limit admission across a ``StagedPilotPlan`` (zero paid calls)."""
    smoke = staged.smoke_group()
    matched_groups = staged.matched_groups()
    group_by_id = {g.group_id: g for g in matched_groups}
    known_group_ids = set(group_by_id) | ({smoke.group_id} if smoke is not None else set())

    in_flight_list = [_require_reservation_id(gid, "in_flight_group") for gid in in_flight_groups]
    if len(set(in_flight_list)) != len(in_flight_list):
        raise ValueError(f"duplicate entries in in_flight_groups: {in_flight_list}")
    if unknown_in_flight := sorted(set(in_flight_list) - known_group_ids):
        raise ValueError(f"unknown in_flight_groups: {unknown_in_flight}")
    in_flight = set(in_flight_list)

    validated_extras: list[tuple[str, float | Decimal | None, int]] = []
    for idx, item in enumerate(extra_reservations):
        if not isinstance(item, Sequence) or isinstance(item, str | bytes) or len(item) != 3:
            raise ValueError(
                f"extra_reservations[{idx}] must be a 3-tuple (reservation_id, worst_case_usd, judge_calls)"
            )
        raw_id, raw_usd, raw_calls = item
        res_id = _require_reservation_id(raw_id, f"extra_reservations[{idx}].reservation_id")
        res_calls = _require_non_neg_int(raw_calls, f"extra_reservations[{idx}].judge_calls")
        validated_extras.append((res_id, raw_usd, res_calls))

    if smoke_actual is not None:
        if smoke is None:
            raise ValueError("smoke_actual provided for staged plan without a smoke stage")
        _validate_actual_for_kind(
            "smoke",
            smoke_usd=smoke_actual.smoke_usd,
            runs_usd=smoke_actual.runs_usd,
            judges_usd=smoke_actual.judges_usd,
            retries_usd=smoke_actual.retries_usd,
            judge_calls=smoke_actual.judge_calls,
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
                required_judge_calls=group_by_id[gid].dual_judge_calls,
                label=gid,
            )

    gate = PilotBudgetGate(
        staged.match_plan.arm_keys,
        ceiling_usd=ceiling_usd,
        max_judge_calls=max_judge_calls,
        planned_group_ids=[g.group_id for g in matched_groups],
        smoke_group_id=smoke.group_id if smoke is not None else None,
    )
    decisions: list[dict[str, Any]] = []

    unique_extra_calls: dict[str, int] = {}
    for res_id, _, res_calls in validated_extras:
        if res_id not in unique_extra_calls and res_id not in known_group_ids:
            unique_extra_calls[res_id] = res_calls
    extra_judge_calls = sum(unique_extra_calls.values())

    def finalize() -> dict[str, Any]:
        judge_report = staged.judge_limit_report(
            max_judge_calls=max_judge_calls,
            extra_judge_calls=extra_judge_calls,
            observed_judge_calls=gate.committed_judge_calls,
        )
        rep = gate.report()
        if not judge_report.compatible:
            if "judge_limit_exceeded" not in rep["incomplete_reasons"]:
                rep["incomplete_reasons"].append("judge_limit_exceeded")
            rep["status"] = "incomplete"
            rep["complete"] = False
            rep["incomplete"] = True
        rep["judge_limit_compatible"] = judge_report.compatible and (
            "judge_limit_exceeded" not in rep["incomplete_reasons"]
        )
        shortfall = (
            None
            if judge_report.compatible
            else {
                "judge_calls": judge_report.excess_judge_calls,
                "scored_runs": max(0, staged.scored_matched_runs - judge_report.max_compatible_scored_runs),
                "matched_groups": max(0, len(matched_groups) - judge_report.max_compatible_matched_groups),
                "planned_matched_groups": len(matched_groups),
                "max_compatible_matched_groups": judge_report.max_compatible_matched_groups,
                "required_judge_calls": judge_report.required_judge_calls,
                "max_judge_calls": judge_report.max_judge_calls,
                "extra_reserved_judge_calls": extra_judge_calls,
            }
        )
        return rep | {
            "judge_limit": judge_report.to_dict(),
            "shortfall": shortfall,
            "decisions": decisions,
        }

    # Phase 1: Count ALL existing obligations (extra reservations + all in-flight groups incl. later groups)
    # before admitting any new work.
    for res_id, res_usd, res_calls in validated_extras:
        retry_dec = gate.reserve_retry(res_id, res_usd, judge_calls=res_calls)
        decisions.append(retry_dec.to_dict())
        if not retry_dec.admitted:
            return finalize()

    if smoke is not None and smoke.group_id in in_flight:
        smoke_dec = gate.admit_smoke(smoke, smoke_estimates)
        decisions.append(smoke_dec.to_dict())
        if not smoke_dec.admitted:
            return finalize()

    for group in matched_groups:
        if group.group_id not in in_flight:
            continue
        est = _resolve_group_estimates(group.group_id, group_estimates)
        dec = gate.admit_group(group, est)
        decisions.append(dec.to_dict())
        if not dec.admitted:
            return finalize()

    # Phase 2: Refuse before any new spend if the scorer cannot reach a verdict on the planned cohort
    # under existing judge limits (no greedy partial-cohort admission).
    cohort_judge_report = staged.judge_limit_report(
        max_judge_calls=max_judge_calls,
        extra_judge_calls=extra_judge_calls,
        observed_judge_calls=gate.committed_judge_calls,
    )
    if not cohort_judge_report.compatible:
        cohort_dec = gate._record_decision(
            AdmissionDecision(
                group_id="staged_cohort",
                kind="cohort",
                admitted=False,
                reasons=("judge_limit_exceeded",),
                details=(cohort_judge_report.incompatibility or "planned cohort exceeds existing judge limit",),
                worst_case_usd=None,
                committed_before_usd=gate.committed_usd,
                committed_after_usd=gate.committed_usd,
                remaining_after_usd=gate.remaining_usd,
                ceiling_usd=gate.ceiling_usd,
                judge_calls_requested=cohort_judge_report.required_judge_calls,
                judge_calls_committed_after=gate.committed_judge_calls,
                max_judge_calls=gate.max_judge_calls,
                arm_keys=staged.match_plan.arm_keys,
            )
        )
        decisions.append(cohort_dec.to_dict())
        return finalize()

    # Phase 3: Admit and settle remaining units, counting already-settled groups before new unsettled work.
    def _admit_smoke_unit() -> bool:
        if smoke is None or smoke.group_id in in_flight:
            return True
        smoke_dec = gate.admit_smoke(smoke, smoke_estimates)
        decisions.append(smoke_dec.to_dict())
        if not smoke_dec.admitted:
            return False
        if smoke_actual is not None:
            gate.settle(
                smoke.group_id,
                smoke_usd=smoke_actual.smoke_usd,
                runs_usd=smoke_actual.runs_usd,
                judges_usd=smoke_actual.judges_usd,
                retries_usd=smoke_actual.retries_usd,
                judge_calls=smoke_actual.judge_calls,
            )
            if gate._committed_dec > gate._ceiling or gate.committed_judge_calls > gate.max_judge_calls:
                return False
        return True

    def _admit_and_settle_groups(groups_seq: Sequence[MatchedGroup], *, settle_known: bool) -> bool:
        for group in groups_seq:
            est = _resolve_group_estimates(group.group_id, group_estimates)
            dec = gate.admit_group(group, est)
            decisions.append(dec.to_dict())
            if not dec.admitted:
                return False
            if settle_known and group_actuals and group.group_id in group_actuals:
                actual = group_actuals[group.group_id]
                gate.settle(
                    group.group_id,
                    smoke_usd=actual.smoke_usd,
                    runs_usd=actual.runs_usd,
                    judges_usd=actual.judges_usd,
                    retries_usd=actual.retries_usd,
                    judge_calls=actual.judge_calls,
                )
                if gate._committed_dec > gate._ceiling or gate.committed_judge_calls > gate.max_judge_calls:
                    return False
        return True

    settled_candidates = [
        g for g in matched_groups if g.group_id not in in_flight and group_actuals and g.group_id in group_actuals
    ]
    unsettled_candidates = [
        g
        for g in matched_groups
        if g.group_id not in in_flight and not (group_actuals and g.group_id in group_actuals)
    ]

    if smoke_actual is not None or not settled_candidates:
        if not _admit_smoke_unit():
            return finalize()
        if not _admit_and_settle_groups(settled_candidates, settle_known=True):
            return finalize()
    else:
        if not _admit_and_settle_groups(settled_candidates, settle_known=True):
            return finalize()
        if not _admit_smoke_unit():
            return finalize()

    _admit_and_settle_groups(unsettled_candidates, settle_known=False)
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


def parse_budget_estimates_payload(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Parse an offline JSON budget-estimates payload for ``evaluate_staged_pilot_budget``."""
    if not isinstance(raw, Mapping):
        raise ValueError("budget estimates payload must be a JSON object")

    smoke_estimates = _parse_arm_estimate_map(raw.get("smoke"), "smoke")
    group_estimates: dict[str, Any] | None = None
    if raw.get("groups") is not None:
        raw_groups = raw["groups"]
        if not isinstance(raw_groups, Mapping):
            raise ValueError("groups must be a mapping of group_id -> arm estimates")
        parsed_groups: dict[str, dict[str, ArmWorstCaseEstimate]] = {}
        for gid, arm_map in raw_groups.items():
            parsed = _parse_arm_estimate_map(arm_map, f"groups[{gid!r}]")
            if parsed is None:
                raise ValueError(f"groups[{gid!r}] must be a mapping of arm estimates")
            parsed_groups[str(gid)] = parsed
        group_estimates = parsed_groups
    elif raw.get("default_group") is not None:
        group_estimates = _parse_arm_estimate_map(raw["default_group"], "default_group")

    smoke_actual: ActualSpend | None = None
    if "smoke_actual" in raw and raw["smoke_actual"] is not None:
        smoke_actual = ActualSpend.from_dict(raw["smoke_actual"])

    group_actuals: dict[str, ActualSpend] | None = None
    if "group_actuals" in raw and raw["group_actuals"] is not None:
        raw_ga = raw["group_actuals"]
        if not isinstance(raw_ga, Mapping):
            raise ValueError("group_actuals must be a mapping of group_id -> actual spend")
        group_actuals = {str(gid): ActualSpend.from_dict(val) for gid, val in raw_ga.items()}

    in_flight_groups: list[str] = []
    if "in_flight_groups" in raw and raw["in_flight_groups"] is not None:
        raw_in_flight = raw["in_flight_groups"]
        if not isinstance(raw_in_flight, Sequence) or isinstance(raw_in_flight, str | bytes):
            raise ValueError("in_flight_groups must be a list of group ids")
        in_flight_groups = [
            _require_reservation_id(g, f"in_flight_groups[{i}]") for i, g in enumerate(raw_in_flight)
        ]

    extra_reservations: list[tuple[str, float | Decimal | None, int]] = []
    if "extra_reservations" in raw and raw["extra_reservations"] is not None:
        raw_extras = raw["extra_reservations"]
        if not isinstance(raw_extras, Sequence) or isinstance(raw_extras, str | bytes):
            raise ValueError("extra_reservations must be a list of reservation objects")
        for idx, item in enumerate(raw_extras):
            if not isinstance(item, Mapping):
                raise ValueError(f"extra_reservations[{idx}] must be a JSON object")
            if "reservation_id" not in item:
                raise ValueError(f"extra_reservations[{idx}] is missing required 'reservation_id'")
            res_id = _require_reservation_id(item["reservation_id"], f"extra_reservations[{idx}].reservation_id")
            raw_calls = item.get("judge_calls", 0)
            res_calls = _require_non_neg_int(raw_calls, f"extra_reservations[{idx}].judge_calls")
            extra_reservations.append((res_id, item.get("worst_case_usd"), res_calls))

    return {
        "smoke_estimates": smoke_estimates,
        "group_estimates": group_estimates,
        "smoke_actual": smoke_actual,
        "group_actuals": group_actuals,
        "in_flight_groups": in_flight_groups,
        "extra_reservations": extra_reservations,
    }
