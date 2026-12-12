"""Offline $1,250 hard-ceiling budget and matched-group admission gate for multi-wake drive evals.

Accounts for smoke runs, scored coordinator runs, dual-judge calls, retries, and outstanding
in-flight reservations using exact decimal arithmetic. Refuses the next matched group whenever
worst-case cost is unknown, exceeds the $1,250 ceiling, drops any arm, or exceeds existing
judge-call limits — reporting ``incomplete`` rather than selecting cheaper arms or silently
expanding limits. Performs zero live execution and zero paid calls.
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


def _to_float(dec: Decimal) -> float:
    return float(dec.quantize(Decimal("0.000001")))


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

    smoke_usd: float | Decimal = 0.0
    runs_usd: float | Decimal = 0.0
    judges_usd: float | Decimal = 0.0
    retries_usd: float | Decimal = 0.0
    judge_calls: int | None = None

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> ActualSpend:
        raw_calls = raw.get("judge_calls")
        if raw_calls is not None and (isinstance(raw_calls, bool) or not isinstance(raw_calls, int)):
            raise ValueError(f"judge_calls must be an int or None, got {raw_calls!r}")
        return cls(
            smoke_usd=raw.get("smoke_usd", 0.0),
            runs_usd=raw.get("runs_usd", 0.0),
            judges_usd=raw.get("judges_usd", 0.0),
            retries_usd=raw.get("retries_usd", 0.0),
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
    """Outcome of evaluating one smoke batch, matched group, or retry reservation against the hard ceiling."""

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
        judge_slots: int = 2,
        planned_group_ids: Sequence[str] = (),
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
        if isinstance(max_judge_calls, bool) or not isinstance(max_judge_calls, int) or max_judge_calls < 0:
            raise ValueError(f"max_judge_calls must be an int >= 0, got {max_judge_calls!r}")
        if max_judge_calls > MAX_MATCHED_JUDGE_CALLS:
            raise ValueError(
                f"max_judge_calls {max_judge_calls} exceeds existing MAX_MATCHED_JUDGE_CALLS={MAX_MATCHED_JUDGE_CALLS} "
                "(never silently expand existing judge limits)"
            )
        if isinstance(judge_slots, bool) or not isinstance(judge_slots, int) or judge_slots < 1:
            raise ValueError(f"judge_slots must be an int >= 1, got {judge_slots!r}")

        self.expected_arms: tuple[str, ...] = arms
        self._expected_arm_set: frozenset[str] = frozenset(arms)
        self._ceiling: Decimal = ceiling_dec
        self.max_judge_calls: int = max_judge_calls
        self.judge_slots: int = judge_slots
        self.planned_group_ids: tuple[str, ...] = tuple(planned_group_ids)

        self._spent_smoke: Decimal = ZERO
        self._spent_runs: Decimal = ZERO
        self._spent_judges: Decimal = ZERO
        self._spent_retries: Decimal = ZERO
        self._settled_judge_calls: int = 0
        self._reservations: dict[str, tuple[BudgetReservation, Decimal]] = {}
        self._seen_group_ids: set[str] = set()
        self._admitted_groups: list[str] = []
        self._settled_groups: set[str] = set()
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

        fair_reasons, fair_details = self._validate_group_fairness(group)
        reasons.extend(fair_reasons)
        details.extend(fair_details)

        worst_dec, est_errors = self._evaluate_estimates(group, estimates, require_judge=require_judge)
        if est_errors or worst_dec is None:
            reasons.append("unknown_worst_case")
            details.extend(est_errors)

        req_judge_calls = len(self.expected_arms) * self.judge_slots if require_judge else 0
        if req_judge_calls > 0 and self.committed_judge_calls + req_judge_calls > self.max_judge_calls:
            reasons.append("judge_limit_exceeded")
            details.append(
                f"group {group.group_id!r} needs {req_judge_calls} dual-judge calls "
                f"(committed {self.committed_judge_calls} + {req_judge_calls} = "
                f"{self.committed_judge_calls + req_judge_calls} > existing max {self.max_judge_calls}; "
                "not silently expanded)"
            )

        if worst_dec is not None and committed_before + worst_dec > self._ceiling:
            reasons.append("budget_ceiling_exceeded")
            details.append(
                f"group {group.group_id!r} worst-case ${_to_float(worst_dec):.2f} + committed "
                f"${_to_float(committed_before):.2f} = ${_to_float(committed_before + worst_dec):.2f} "
                f"exceeds hard ceiling ${_to_float(self._ceiling):.2f}; reporting incomplete rather than "
                "selecting cheaper arms"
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
        if isinstance(judge_calls, bool) or not isinstance(judge_calls, int) or judge_calls < 0:
            raise ValueError(f"judge_calls must be an int >= 0, got {judge_calls!r}")
        committed_before = self._committed_dec
        reasons: list[str] = []
        details: list[str] = []

        if reservation_id in self._reservations:
            reasons.append("duplicate_reservation")
            details.append(f"reservation {reservation_id!r} is already active")
        worst_dec, err = _parse_usd(worst_case_usd, f"{reservation_id}.worst_case_usd")
        if err or worst_dec is None:
            reasons.append("unknown_worst_case")
            details.append(err or f"{reservation_id}: unknown worst-case cost")
        if judge_calls > 0 and self.committed_judge_calls + judge_calls > self.max_judge_calls:
            reasons.append("judge_limit_exceeded")
            details.append(
                f"retry {reservation_id!r} judge calls {self.committed_judge_calls + judge_calls} "
                f"> existing max {self.max_judge_calls}"
            )
        if worst_dec is not None and committed_before + worst_dec > self._ceiling:
            reasons.append("budget_ceiling_exceeded")
            details.append(
                f"retry {reservation_id!r} worst-case ${_to_float(worst_dec):.2f} + committed "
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
        if isinstance(judge_calls, bool) or not isinstance(judge_calls, int) or judge_calls < 0:
            raise ValueError(f"judge_calls must be an int >= 0, got {judge_calls!r}")
        self._spent_smoke += s_smoke
        self._spent_runs += s_runs
        self._spent_judges += s_judges
        self._spent_retries += s_retries
        self._settled_judge_calls += judge_calls

    def settle(
        self,
        reservation_id: str,
        *,
        smoke_usd: float | Decimal = 0.0,
        runs_usd: float | Decimal = 0.0,
        judges_usd: float | Decimal = 0.0,
        retries_usd: float | Decimal = 0.0,
        judge_calls: int | None = None,
    ) -> None:
        """Release an active reservation and record its exact settled spend across categories."""
        if reservation_id not in self._reservations:
            raise KeyError(f"no active reservation {reservation_id!r}")
        res, _ = self._reservations[reservation_id]
        s_smoke = _require_usd(smoke_usd, "smoke_usd")
        s_runs = _require_usd(runs_usd, "runs_usd")
        s_judges = _require_usd(judges_usd, "judges_usd")
        s_retries = _require_usd(retries_usd, "retries_usd")
        settled_calls = res.judge_calls if judge_calls is None else judge_calls
        if isinstance(settled_calls, bool) or not isinstance(settled_calls, int) or settled_calls < 0:
            raise ValueError(f"judge_calls must be an int >= 0, got {settled_calls!r}")

        del self._reservations[reservation_id]
        self._spent_smoke += s_smoke
        self._spent_runs += s_runs
        self._spent_judges += s_judges
        self._spent_retries += s_retries
        self._settled_judge_calls += settled_calls
        if res.kind == "matched_group":
            self._settled_groups.add(reservation_id)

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
        return group_estimates  # uniform per-arm worst-case mapping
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
    matched_groups = staged.matched_groups()
    gate = PilotBudgetGate(
        staged.match_plan.arm_keys,
        ceiling_usd=ceiling_usd,
        max_judge_calls=max_judge_calls,
        planned_group_ids=[g.group_id for g in matched_groups],
    )
    in_flight = set(in_flight_groups)
    decisions: list[dict[str, Any]] = []

    if (smoke := staged.smoke_group()) is not None:
        smoke_dec = gate.admit_smoke(smoke, smoke_estimates)
        decisions.append(smoke_dec.to_dict())
        if smoke_dec.admitted and smoke_actual is not None and smoke.group_id not in in_flight:
            gate.settle(
                smoke.group_id,
                smoke_usd=smoke_actual.smoke_usd,
                runs_usd=smoke_actual.runs_usd,
                judges_usd=smoke_actual.judges_usd,
                retries_usd=smoke_actual.retries_usd,
                judge_calls=smoke_actual.judge_calls,
            )
        if not smoke_dec.admitted:
            return gate.report() | {
                "judge_limit": staged.judge_limit_report(max_judge_calls=max_judge_calls).to_dict(),
                "decisions": decisions,
            }

    for res_id, res_usd, res_calls in extra_reservations:
        retry_dec = gate.reserve_retry(res_id, res_usd, judge_calls=res_calls)
        decisions.append(retry_dec.to_dict())
        if not retry_dec.admitted:
            return gate.report() | {
                "judge_limit": staged.judge_limit_report(max_judge_calls=max_judge_calls).to_dict(),
                "decisions": decisions,
            }

    for group in matched_groups:
        est = _resolve_group_estimates(group.group_id, group_estimates)
        dec = gate.admit_group(group, est)
        decisions.append(dec.to_dict())
        if not dec.admitted:
            break
        if group.group_id not in in_flight and group_actuals and group.group_id in group_actuals:
            actual = group_actuals[group.group_id]
            gate.settle(
                group.group_id,
                smoke_usd=actual.smoke_usd,
                runs_usd=actual.runs_usd,
                judges_usd=actual.judges_usd,
                retries_usd=actual.retries_usd,
                judge_calls=actual.judge_calls,
            )

    return gate.report() | {
        "judge_limit": staged.judge_limit_report(max_judge_calls=max_judge_calls).to_dict(),
        "decisions": decisions,
    }


def _parse_arm_estimate_map(raw: Any) -> dict[str, ArmWorstCaseEstimate] | None:
    if not isinstance(raw, Mapping):
        return None
    out: dict[str, ArmWorstCaseEstimate] = {}
    for arm, val in raw.items():
        if isinstance(val, Mapping):
            out[str(arm)] = ArmWorstCaseEstimate.from_dict(str(arm), val)
    return out


def parse_budget_estimates_payload(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Parse an offline JSON budget-estimates payload for ``evaluate_staged_pilot_budget``."""
    smoke_estimates = _parse_arm_estimate_map(raw.get("smoke"))
    group_estimates: dict[str, Any] | None = None
    if isinstance(raw_groups := raw.get("groups"), Mapping):
        parsed_groups: dict[str, dict[str, ArmWorstCaseEstimate]] = {}
        for gid, arm_map in raw_groups.items():
            if (parsed := _parse_arm_estimate_map(arm_map)) is not None:
                parsed_groups[str(gid)] = parsed
        group_estimates = parsed_groups
    elif isinstance(raw_default := raw.get("default_group"), Mapping):
        group_estimates = _parse_arm_estimate_map(raw_default)

    smoke_actual = ActualSpend.from_dict(raw["smoke_actual"]) if isinstance(raw.get("smoke_actual"), Mapping) else None
    group_actuals = (
        {str(gid): ActualSpend.from_dict(val) for gid, val in raw["group_actuals"].items() if isinstance(val, Mapping)}
        if isinstance(raw.get("group_actuals"), Mapping)
        else None
    )
    in_flight_groups = [str(g) for g in raw.get("in_flight_groups") or ()]
    extra_reservations = [
        (str(item["reservation_id"]), item.get("worst_case_usd"), item.get("judge_calls", 0))
        for item in raw.get("extra_reservations") or ()
        if isinstance(item, Mapping) and "reservation_id" in item
    ]
    return {
        "smoke_estimates": smoke_estimates,
        "group_estimates": group_estimates,
        "smoke_actual": smoke_actual,
        "group_actuals": group_actuals,
        "in_flight_groups": in_flight_groups,
        "extra_reservations": extra_reservations,
    }
