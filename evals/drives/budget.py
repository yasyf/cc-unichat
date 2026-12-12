"""Offline $1,250 ceiling spend guard and matched-group accounting for multi-wake drive evals.

Enforces the Operator 1569117 launch rule with exact decimal arithmetic: before each launch, check
cumulative actual charges (smoke, runs, judges, retries; reused openings counted once) plus the
costliest single run seen so far with one retry (two attempts before an initial launch, one attempt
checked again before a retry) against the $1,250 ceiling. Estimates may inform planning or value
existing in-flight liabilities but never authorize launches. Only fully matched two-repeat cases
with all required arms and orders qualify for judge calls or scoring; completed single-repeat
groups remain visible separately. Zero paid or live calls.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any

from evals.drives.schema import (
    PILOT_BUDGET_CEILING_USD,
    REQUIRED_JUDGES_PER_SCORED_RUN,
    MatchedEligibility,
    MatchedGroup,
    StagedPilotPlan,
    evaluate_matched_eligibility,
    parse_group_id,
)

HARD_CEILING_DEC = Decimal(str(PILOT_BUDGET_CEILING_USD))
ZERO = Decimal("0")
_ACTUAL_USD_KEYS = ("smoke_usd", "runs_usd", "judges_usd", "retries_usd")
_ACTUAL_ALLOWED_KEYS = frozenset((*_ACTUAL_USD_KEYS, "judge_calls", "shared_openings"))
_ATTEMPT_ALLOWED_KEYS = frozenset(("run_usd", "judges_usd", "succeeded", "judge_calls", "opening_id", "opening_usd"))
_JUDGE_CHARGE_ALLOWED_KEYS = frozenset(("group_id", "arm", "judges_usd", "judge_calls"))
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
        "judge_charges",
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
) -> tuple[Decimal, Decimal, Decimal, Decimal, int, dict[str, Decimal], bool]:
    if all(v is None for v in (smoke_usd, runs_usd, judges_usd, retries_usd)):
        raise ValueError(f"{label}: actual spend record is empty (no dollar fields provided)")

    s_smoke = _require_usd(smoke_usd, f"{label}.smoke_usd") if smoke_usd is not None else ZERO
    s_runs = _require_usd(runs_usd, f"{label}.runs_usd") if runs_usd is not None else ZERO
    s_judges = _require_usd(judges_usd, f"{label}.judges_usd") if judges_usd is not None else ZERO
    s_retries = _require_usd(retries_usd, f"{label}.retries_usd") if retries_usd is not None else ZERO
    openings = _parse_shared_openings(shared_openings, label)
    judges_provided = judges_usd is not None

    if kind == "smoke":
        if smoke_usd is None:
            raise ValueError(f"{label}: incomplete smoke actual (smoke_usd is required)")
        if s_runs > ZERO or s_judges > ZERO:
            raise ValueError(f"{label}: smoke actual cannot record nonzero runs_usd or judges_usd")
        if judge_calls is not None and _require_non_neg_int(judge_calls, f"{label}.judge_calls") > 0:
            raise ValueError(f"{label}: smoke actual cannot record nonzero judge_calls")
        if openings:
            raise ValueError(f"{label}: smoke actual cannot record shared_openings")
        settled_calls = 0
    elif kind == "matched_group":
        if runs_usd is None:
            raise ValueError(f"{label}: incomplete matched_group actual (missing runs_usd)")
        if s_smoke > ZERO:
            raise ValueError(f"{label}: matched_group actual cannot record nonzero smoke_usd")
        if sum(openings.values(), ZERO) > s_runs:
            raise ValueError(f"{label}: shared_openings total exceeds runs_usd")
        if judges_provided:
            settled_calls = (
                required_judge_calls
                if judge_calls is None
                else _require_non_neg_int(judge_calls, f"{label}.judge_calls")
            )
            if settled_calls < required_judge_calls:
                raise ValueError(
                    f"{label}: matched_group settlement requires at least {required_judge_calls} judge calls "
                    f"({REQUIRED_JUDGES_PER_SCORED_RUN} judges per scored run), got {settled_calls}; "
                    "missing judge calls are never freed as savings"
                )
        else:
            if judge_calls is not None and _require_non_neg_int(judge_calls, f"{label}.judge_calls") > 0:
                raise ValueError(f"{label}: judge_calls requires judges_usd")
            settled_calls = 0
    elif kind == "retry":
        if retries_usd is None:
            raise ValueError(f"{label}: incomplete retry actual (retries_usd is required)")
        if openings:
            raise ValueError(f"{label}: retry actual cannot record shared_openings")
        settled_calls = (
            required_judge_calls if judge_calls is None else _require_non_neg_int(judge_calls, f"{label}.judge_calls")
        )
    else:
        raise ValueError(f"{label}: unsupported reservation kind {kind!r}")

    return s_smoke, s_runs, s_judges, s_retries, settled_calls, openings, judges_provided


@dataclass(frozen=True, slots=True)
class ArmWorstCaseEstimate:
    """Planning cost estimate for one arm (informs planning and existing liabilities; never authorizes launches)."""

    arm: str
    run_usd: float | Decimal | None
    judge_usd: float | Decimal | None
    retry_usd: float | Decimal | None

    def validated_total(self, *, require_judge: bool) -> tuple[Decimal | None, list[str]]:
        """Validate all required cost components and return their exact sum."""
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
    """Outcome of checking one sequential launch, retry, or existing in-flight commitment against $1,250."""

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
    """Single sequential $1,250 spend guard for interleaved runs, retries, and deferred judge charges."""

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
        self._closed_incomplete_groups: dict[str, dict[str, Any]] = {}
        self._smoke_settled = False
        self._smoke_failed_arm: str | None = None

        self._active_run: dict[str, Any] | None = None
        self._smoke_completed_arms: list[str] = []
        self._smoke_started = False
        self._group_completed_arms: dict[str, list[str]] = {}
        self._group_started: list[str] = []
        self._run_attempts: dict[tuple[str, str], int] = {}
        self._run_full_usd: dict[tuple[str, str], Decimal] = {}
        self._judged_runs: set[tuple[str, str]] = set()
        self._judged_groups: set[str] = set()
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

    def _plan_opening_dedup(
        self,
        base_dec: Decimal,
        openings: Mapping[str, Decimal],
    ) -> tuple[Decimal, Decimal, dict[str, Decimal]]:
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
        if deduct > base_dec:
            raise ValueError(f"reused opening deduction {deduct} exceeds runs_usd {base_dec}")
        return base_dec - deduct, deduct, new_openings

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
        release_reservation_id: str | None = None,
    ) -> Decimal:
        deduct = ZERO
        new_openings: dict[str, Decimal] = {}
        if openings:
            if dedup_into_retries:
                retries, deduct, new_openings = self._plan_opening_dedup(retries, openings)
            else:
                runs, deduct, new_openings = self._plan_opening_dedup(runs, openings)
        if release_reservation_id is not None:
            del self._reservations[release_reservation_id]
        if new_openings:
            self._charged_openings.update(new_openings)
        self._reused_opening_dedup += deduct
        self._spent_smoke += smoke
        self._spent_runs += runs
        self._spent_judges += judges
        self._spent_retries += retries
        self._settled_judge_calls += calls
        self._recheck_ceiling()
        return smoke + runs + judges + retries

    def _eligibility(self, *, extra_cell: tuple[str, str] | None = None) -> MatchedEligibility:
        cells: list[tuple[str, str, int, str]] = []
        for gid, arms in self._group_completed_arms.items():
            if gid in self._closed_incomplete_groups:
                continue
            if (parsed := parse_group_id(gid)) is None:
                continue
            cid, oid, rep = parsed
            for arm in arms:
                cells.append((cid, oid, rep, arm))
        if extra_cell is not None:
            gid, arm = extra_cell
            if gid not in self._closed_incomplete_groups and (parsed := parse_group_id(gid)) is not None:
                cid, oid, rep = parsed
                cells.append((cid, oid, rep, arm))
        return evaluate_matched_eligibility(
            cells,
            expected_members=self.expected_arms,
            group_order=self.planned_group_ids,
        )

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
        record_refusal: bool = True,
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
        if record_refusal and not decision.admitted:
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

    def _check_launch_run(
        self,
        group_id: str,
        arm: str,
        *,
        kind: str = "matched_group",
        is_retry: bool = False,
    ) -> tuple[list[str], list[str], Decimal | None, int]:
        committed_before = self._committed_dec
        reasons: list[str] = []
        details: list[str] = []

        def reject(code: str, msg: str) -> None:
            reasons.append(code)
            details.append(msg)

        if self._active_run is not None or self._reservations:
            reject("overlapping_run_in_flight", "cannot start overlapping run against stale cumulative totals")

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

        if kind == "matched_group":
            if (self._smoke_started or self._smoke_failed_arm is not None) and not self._smoke_settled:
                reject("smoke_incomplete", "finish smoke runs before launching scored matched-group runs")
            elif self._highest_single_run is None:
                reject("no_observed_cost", "start with smoke or provide observed high before scored runs")
            elif self._smoke_group_id is not None and not self._smoke_settled:
                reject("smoke_incomplete", "complete smoke batch before launching scored matched-group runs")
            if group_id in self._settled_groups:
                reject("duplicate_group", f"group {group_id!r} is already completed")
            elif group_id in self._closed_incomplete_groups:
                reject("group_closed_incomplete", f"group {group_id!r} closed incomplete after exhausted retry")
            elif arm in self._group_completed_arms.get(group_id, ()):
                reject("duplicate_run", f"run ({group_id!r}, {arm!r}) already completed")
            open_partial = next(
                (
                    gid
                    for gid in self._group_started
                    if gid not in self._settled_groups and gid not in self._closed_incomplete_groups
                ),
                None,
            )
            if open_partial is not None and open_partial != group_id:
                reject("partial_group_open", f"interleave arms within {open_partial!r} before starting {group_id!r}")
        else:
            if self._smoke_settled:
                reject("duplicate_group", f"smoke batch {group_id!r} is already completed")
            elif self._smoke_failed_arm is not None:
                reject("smoke_incomplete", f"smoke batch {group_id!r} failed on {self._smoke_failed_arm!r}")
            elif arm in self._smoke_completed_arms:
                reject("duplicate_run", f"smoke run ({group_id!r}, {arm!r}) already completed")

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

        return reasons, details, headroom, prev_attempts + 1

    def launch_run(
        self,
        group_id: str,
        arm: str,
        *,
        kind: str = "matched_group",
        is_retry: bool = False,
    ) -> AdmissionDecision:
        """Check cumulative spend + costliest single run (with one retry) before launching one sequential run."""
        group_id = _require_id(group_id, "group_id")
        if arm not in self._expected_arm_set:
            raise ValueError(f"unknown arm {arm!r}; expected one of {list(self.expected_arms)}")
        if kind not in {"smoke", "matched_group"}:
            raise ValueError(f"unsupported launch kind {kind!r}")

        committed_before = self._committed_dec
        reasons, details, headroom, next_attempt = self._check_launch_run(group_id, arm, kind=kind, is_retry=is_retry)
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
            req_judge_calls=0,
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
        """Record actual charges for the active run and update the observed full single-run high."""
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
            judged_inline = False
        elif not succeeded:
            if judges_usd is not None and _require_usd(judges_usd, f"{label}.judges_usd") > ZERO:
                raise ValueError(f"{label}: failed run cannot record judge charges")
            if judge_calls is not None and _require_non_neg_int(judge_calls, f"{label}.judge_calls") > 0:
                raise ValueError(f"{label}: failed run cannot record judge calls")
            judges_dec, settled_calls = ZERO, 0
            judged_inline = False
        elif judges_usd is None:
            if judge_calls is not None and _require_non_neg_int(judge_calls, f"{label}.judge_calls") > 0:
                raise ValueError(f"{label}: judge_calls requires judges_usd")
            judges_dec, settled_calls = ZERO, 0
            judged_inline = False
        else:
            if group_id not in self._eligibility(extra_cell=(group_id, arm)).scored_groups:
                raise ValueError(
                    f"{label}: cannot record judge calls/charges for partial or ineligible trace; "
                    "record judge charges via record_judge_charges once both repeats complete"
                )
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
            judged_inline = True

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
                self._run_full_usd[(group_id, arm)] = run_dec
                if judged_inline:
                    self._judged_runs.add((group_id, arm))
                done = self._group_completed_arms.setdefault(group_id, [])
                done.append(arm)
                if set(done) == self._expected_arm_set:
                    self._settled_groups.add(group_id)
                    self._seen_group_ids.add(group_id)
                    if all((group_id, a) in self._judged_runs for a in self.expected_arms):
                        self._judged_groups.add(group_id)
        elif attempt >= 2:
            if kind == "smoke":
                self._smoke_failed_arm = arm
            else:
                self._closed_incomplete_groups[group_id] = {"failed_arm": arm, "reason": "retry_exhausted"}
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
            "group_closed_incomplete": group_id in self._closed_incomplete_groups,
        }

    def record_judge_charges(
        self,
        group_id: str,
        arm: str,
        *,
        judges_usd: float | Decimal,
        judge_calls: int | None = None,
    ) -> dict[str, Any]:
        """Account later dual-judge charges exactly once for one run in an eligible two-repeat case."""
        group_id = _require_id(group_id, "group_id")
        if arm not in self._expected_arm_set:
            raise ValueError(f"unknown arm {arm!r}; expected one of {list(self.expected_arms)}")
        label = f"{group_id}/{arm}"
        if group_id not in self._eligibility().scored_groups:
            raise ValueError(
                f"{label}: cannot record judge charges for partial or ineligible group "
                "(requires both repeats and all required arms/orders)"
            )
        if arm not in self._group_completed_arms.get(group_id, ()):
            raise ValueError(f"{label}: run has not completed")
        if (group_id, arm) in self._judged_runs or group_id in self._judged_groups:
            raise ValueError(f"{label}: judge charges already recorded")

        judges_dec = _require_usd(judges_usd, f"{label}.judges_usd")
        calls = self.judge_slots if judge_calls is None else _require_non_neg_int(judge_calls, f"{label}.judge_calls")
        if calls < self.judge_slots:
            raise ValueError(
                f"{label}: scored run requires at least {self.judge_slots} judge calls "
                f"({REQUIRED_JUDGES_PER_SCORED_RUN} judges per scored run), got {calls}; "
                "missing judge calls are never freed as savings"
            )
        self._apply_spend(judges=judges_dec, calls=calls)
        self._judged_runs.add((group_id, arm))
        if all((group_id, a) in self._judged_runs for a in self.expected_arms):
            self._judged_groups.add(group_id)
        if (group_id, arm) in self._run_full_usd:
            full_total = self._run_full_usd[(group_id, arm)] + judges_dec
            self._highest_single_run = (
                full_total if self._highest_single_run is None else max(self._highest_single_run, full_total)
            )
        return {
            "group_id": group_id,
            "arm": arm,
            "judges_usd": _to_float(judges_dec),
            "judge_calls": calls,
            "highest_single_run_usd": self.highest_single_run_usd,
            "spent_usd": self.spent_usd,
        }

    def record_group_judge_charges(
        self,
        group_id: str,
        *,
        judges_usd: float | Decimal,
        judge_calls: int | None = None,
    ) -> dict[str, Any]:
        """Account later group-level dual-judge charges exactly once for an eligible resumed group."""
        group_id = _require_id(group_id, "group_id")
        if group_id not in self._eligibility().scored_groups:
            raise ValueError(
                f"{group_id}: cannot record judge charges for partial or ineligible group "
                "(requires both repeats and all required arms/orders)"
            )
        if group_id in self._judged_groups or any((group_id, a) in self._judged_runs for a in self.expected_arms):
            raise ValueError(f"{group_id}: judge charges already recorded")

        req_calls = len(self.expected_arms) * self.judge_slots
        judges_dec = _require_usd(judges_usd, f"{group_id}.judges_usd")
        calls = req_calls if judge_calls is None else _require_non_neg_int(judge_calls, f"{group_id}.judge_calls")
        if calls < req_calls:
            raise ValueError(
                f"{group_id}: matched_group settlement requires at least {req_calls} judge calls "
                f"({REQUIRED_JUDGES_PER_SCORED_RUN} judges per scored run), got {calls}; "
                "missing judge calls are never freed as savings"
            )
        self._apply_spend(judges=judges_dec, calls=calls)
        self._judged_groups.add(group_id)
        for arm in self.expected_arms:
            self._judged_runs.add((group_id, arm))
        return {
            "group_id": group_id,
            "judges_usd": _to_float(judges_dec),
            "judge_calls": calls,
            "highest_single_run_usd": self.highest_single_run_usd,
            "spent_usd": self.spent_usd,
        }

    def record_in_flight_group(
        self,
        group: MatchedGroup,
        estimates: Mapping[str, ArmWorstCaseEstimate] | None,
        *,
        kind: str,
    ) -> AdmissionDecision:
        """Record an already-running in-flight group liability from a snapshot (never authorizes new launches)."""
        if kind not in {"smoke", "matched_group"}:
            raise ValueError(f"unsupported in-flight group kind {kind!r}")
        require_judge = kind == "matched_group"
        committed_before = self._committed_dec
        reasons: list[str] = []
        details: list[str] = []

        if group.group_id in self._seen_group_ids:
            reasons.append("duplicate_group")
            details.append(f"group {group.group_id!r} was already recorded")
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
                f"in-flight group {group.group_id!r} liability {add_str} + committed "
                f"${_to_float(committed_before):.2f} exceeds ceiling ${_to_float(self._ceiling):.2f}"
            )

        non_ceiling = [r for r in reasons if r != "budget_ceiling_exceeded"]
        if not non_ceiling and worst_dec is not None:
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
        """Reserve worst-case budget for an explicit retry or record an already-existing liability."""
        reservation_id = _require_id(reservation_id)
        judge_calls = _require_non_neg_int(judge_calls, "judge_calls")
        committed_before = self._committed_dec
        reasons: list[str] = []
        details: list[str] = []

        if not record_existing and (self._active_run is not None or self._reservations):
            reasons.append("overlapping_run_in_flight")
            details.append("cannot reserve overlapping retry while another run or reservation is active")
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
        """Record an already-settled smoke batch or matched group once without inferring single-run high."""
        if (
            group.group_id in self._seen_group_ids
            or group.group_id in self._seen_reservation_ids
            or group.group_id in self._reservations
        ):
            raise ValueError(f"group {group.group_id!r} was already recorded")
        req_calls = len(self.expected_arms) * self.judge_slots if kind == "matched_group" else 0
        s_smoke, s_runs, s_judges, s_retries, calls, openings, judges_provided = _validate_actual_for_kind(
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
            self._group_completed_arms[group.group_id] = list(self.expected_arms)
            if judges_provided:
                self._judged_groups.add(group.group_id)
                for arm in self.expected_arms:
                    self._judged_runs.add((group.group_id, arm))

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
        """Atomically replace an active reservation with settled actual spend before checking the ceiling."""
        if reservation_id not in self._reservations:
            raise KeyError(f"no active reservation {reservation_id!r}")
        res, _ = self._reservations[reservation_id]
        s_smoke, s_runs, s_judges, s_retries, calls, openings, judges_provided = _validate_actual_for_kind(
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
            smoke=s_smoke,
            runs=s_runs,
            judges=s_judges,
            retries=s_retries,
            calls=calls,
            openings=openings,
            release_reservation_id=reservation_id,
        )
        if res.kind == "smoke":
            self._smoke_settled = True
        elif res.kind == "matched_group":
            if reservation_id not in self._admitted_groups:
                self._admitted_groups.append(reservation_id)
            self._settled_groups.add(reservation_id)
            self._group_completed_arms[reservation_id] = list(self.expected_arms)
            if judges_provided:
                self._judged_groups.add(reservation_id)
                for arm in self.expected_arms:
                    self._judged_runs.add((reservation_id, arm))

    def report(self) -> dict[str, Any]:
        """Return the complete offline budget, interleaving, shared eligibility, and judge accounting audit."""
        eligibility = self._eligibility()
        if self.planned_group_ids:
            completed_groups = [gid for gid in self.planned_group_ids if gid in self._settled_groups]
            completed_groups.extend(sorted(self._settled_groups - set(completed_groups)))
        else:
            completed_groups = sorted(self._settled_groups)

        scored_groups = list(eligibility.scored_groups)
        eligible_cases = list(eligibility.eligible_cases)
        ineligible_cases = list(eligibility.ineligible_cases)

        pending_judge_groups: list[str] = []
        pending_judge_runs: list[dict[str, str]] = []
        for gid in scored_groups:
            if gid in self._judged_groups:
                continue
            missing_arms = [arm for arm in self.expected_arms if (gid, arm) not in self._judged_runs]
            if missing_arms:
                pending_judge_groups.append(gid)
                pending_judge_runs.extend({"group_id": gid, "arm": arm} for arm in missing_arms)

        started_set = set(self._group_started)
        ordered_started = [gid for gid in self.planned_group_ids if gid in started_set]
        ordered_started.extend(gid for gid in self._group_started if gid not in ordered_started)
        partial_groups: list[dict[str, Any]] = []
        for gid in ordered_started:
            if gid in self._settled_groups:
                continue
            done = list(self._group_completed_arms.get(gid, ()))
            entry: dict[str, Any] = {
                "group_id": gid,
                "status": "incomplete",
                "scored": False,
                "completed_arms": done,
                "missing_arms": [arm for arm in self.expected_arms if arm not in done],
                "closed": gid in self._closed_incomplete_groups,
            }
            if gid in self._closed_incomplete_groups:
                entry.update(self._closed_incomplete_groups[gid])
            partial_groups.append(entry)

        unadmitted_planned = [
            gid for gid in self.planned_group_ids if gid not in self._admitted_groups and gid not in self._reservations
        ]
        unsettled_planned = [
            gid
            for gid in self.planned_group_ids
            if (gid in self._admitted_groups or gid in self._reservations) and gid not in self._settled_groups
        ]
        reasons: list[str] = list(
            dict.fromkeys(
                [
                    *(r for ref in self._refusals for r in ref.reasons),
                    *self._settlement_breaches,
                    *(("budget_ceiling_exceeded",) if self._committed_dec > self._ceiling else ()),
                    *(
                        ("overlapping_run_in_flight",)
                        if self._active_run is not None or len(self._reservations) > 1
                        else ()
                    ),
                    *(
                        ("smoke_incomplete",)
                        if (self._smoke_started or self._smoke_failed_arm is not None) and not self._smoke_settled
                        else ()
                    ),
                    *(
                        ("retry_exhausted",)
                        if self._closed_incomplete_groups or self._smoke_failed_arm is not None
                        else ()
                    ),
                    *(("partial_group_incomplete",) if partial_groups else ()),
                    *(("pending_judge_charges",) if pending_judge_groups else ()),
                    *(("outstanding_reservations",) if self._reservations else ()),
                    *(("unadmitted_planned_groups",) if unadmitted_planned else ()),
                    *(("unsettled_planned_groups",) if unsettled_planned else ()),
                ]
            )
        )
        complete = (
            bool(self.planned_group_ids) and not reasons and set(scored_groups) == set(self.planned_group_ids)
            if self.planned_group_ids
            else (not reasons and bool(scored_groups))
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
            "eligible_cases": eligible_cases,
            "ineligible_cases": ineligible_cases,
            "scored_groups": scored_groups,
            "pending_judge_groups": pending_judge_groups,
            "pending_judge_runs": pending_judge_runs,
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
    is_smoke: bool,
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
        for a_idx, outcome in enumerate(attempts):
            a_lbl = f"{label}[{idx}].attempts[{a_idx}]"
            _require_usd(outcome.run_usd, f"{a_lbl}.run_usd")
            if is_smoke:
                if outcome.judges_usd is not None and _require_usd(outcome.judges_usd, f"{a_lbl}.judges_usd") > ZERO:
                    raise ValueError(f"{a_lbl}: smoke run cannot record nonzero judges_usd")
                if (
                    outcome.judge_calls is not None
                    and _require_non_neg_int(outcome.judge_calls, f"{a_lbl}.judge_calls") > 0
                ):
                    raise ValueError(f"{a_lbl}: smoke run cannot record nonzero judge_calls")
                if outcome.opening_id is not None or outcome.opening_usd is not None:
                    raise ValueError(f"{a_lbl}: smoke run cannot share opening_id with scored runs")
            elif not outcome.succeeded:
                if outcome.judges_usd is not None and _require_usd(outcome.judges_usd, f"{a_lbl}.judges_usd") > ZERO:
                    raise ValueError(f"{a_lbl}: failed run cannot record judge charges")
                if (
                    outcome.judge_calls is not None
                    and _require_non_neg_int(outcome.judge_calls, f"{a_lbl}.judge_calls") > 0
                ):
                    raise ValueError(f"{a_lbl}: failed run cannot record judge calls")
            elif outcome.judges_usd is None:
                if (
                    outcome.judge_calls is not None
                    and _require_non_neg_int(outcome.judge_calls, f"{a_lbl}.judge_calls") > 0
                ):
                    raise ValueError(f"{a_lbl}: judge_calls requires judges_usd")
            else:
                _require_usd(outcome.judges_usd, f"{a_lbl}.judges_usd")
                if outcome.judge_calls is not None:
                    calls = _require_non_neg_int(outcome.judge_calls, f"{a_lbl}.judge_calls")
                    if calls < REQUIRED_JUDGES_PER_SCORED_RUN:
                        raise ValueError(
                            f"{a_lbl}: scored run requires at least {REQUIRED_JUDGES_PER_SCORED_RUN} judge calls, "
                            f"got {calls}; missing judge calls are never freed as savings"
                        )
        out[(gid, arm)] = tuple(attempts)
    return out


def _normalize_judge_charges(
    raw: Mapping[str, Any] | Sequence[Mapping[str, Any]] | None,
    *,
    expected_arms: frozenset[str],
    valid_group_ids: set[str],
) -> tuple[dict[tuple[str, str], tuple[Decimal, int | None]], dict[str, tuple[Decimal, int | None]]]:
    run_charges: dict[tuple[str, str], tuple[Decimal, int | None]] = {}
    group_charges: dict[str, tuple[Decimal, int | None]] = {}
    if raw is None:
        return run_charges, group_charges

    def add_run(gid: str, arm: str, raw_usd: Any, raw_calls: Any, label: str) -> None:
        gid = _require_id(gid, f"{label}.group_id")
        if gid not in valid_group_ids:
            raise ValueError(f"{label}: unknown group_id {gid!r}")
        if arm not in expected_arms:
            raise ValueError(f"{label}: unknown arm {arm!r}")
        if gid in group_charges or (gid, arm) in run_charges:
            raise ValueError(f"{label}: duplicate judge charges for ({gid!r}, {arm!r})")
        usd = _require_usd(raw_usd, f"{label}.judges_usd")
        calls = _require_non_neg_int(raw_calls, f"{label}.judge_calls") if raw_calls is not None else None
        run_charges[(gid, arm)] = (usd, calls)

    def add_group(gid: str, raw_usd: Any, raw_calls: Any, label: str) -> None:
        gid = _require_id(gid, f"{label}.group_id")
        if gid not in valid_group_ids:
            raise ValueError(f"{label}: unknown group_id {gid!r}")
        if gid in group_charges or any(g == gid for g, _ in run_charges):
            raise ValueError(f"{label}: duplicate judge charges for group {gid!r}")
        usd = _require_usd(raw_usd, f"{label}.judges_usd")
        calls = _require_non_neg_int(raw_calls, f"{label}.judge_calls") if raw_calls is not None else None
        group_charges[gid] = (usd, calls)

    if isinstance(raw, Mapping):
        for gid, val in raw.items():
            lbl = f"judge_charges[{gid!r}]"
            if not isinstance(val, Mapping):
                raise ValueError(f"{lbl} must be a JSON object")
            if "judges_usd" in val:
                if unknown := sorted(set(val) - {"judges_usd", "judge_calls"}):
                    raise ValueError(f"{lbl} has unknown fields: {unknown}")
                add_group(str(gid), val["judges_usd"], val.get("judge_calls"), lbl)
            else:
                if not val:
                    raise ValueError(f"{lbl} must not be empty")
                for arm, arm_val in val.items():
                    albl = f"{lbl}[{arm!r}]"
                    if not isinstance(arm_val, Mapping):
                        raise ValueError(f"{albl} must be a JSON object")
                    if unknown := sorted(set(arm_val) - {"judges_usd", "judge_calls"}):
                        raise ValueError(f"{albl} has unknown fields: {unknown}")
                    if "judges_usd" not in arm_val:
                        raise ValueError(f"{albl} is missing required 'judges_usd'")
                    add_run(str(gid), str(arm), arm_val["judges_usd"], arm_val.get("judge_calls"), albl)
    elif isinstance(raw, Sequence) and not isinstance(raw, str | bytes):
        for idx, item in enumerate(raw):
            lbl = f"judge_charges[{idx}]"
            if not isinstance(item, Mapping):
                raise ValueError(f"{lbl} must be a JSON object")
            if unknown := sorted(set(item) - _JUDGE_CHARGE_ALLOWED_KEYS):
                raise ValueError(f"{lbl} has unknown fields: {unknown}")
            if "group_id" not in item or "judges_usd" not in item:
                raise ValueError(f"{lbl} requires 'group_id' and 'judges_usd'")
            if "arm" in item and item["arm"] is not None:
                add_run(str(item["group_id"]), str(item["arm"]), item["judges_usd"], item.get("judge_calls"), lbl)
            else:
                add_group(str(item["group_id"]), item["judges_usd"], item.get("judge_calls"), lbl)
    else:
        raise ValueError("judge_charges must be a mapping or list of judge charge objects")

    return run_charges, group_charges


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
    judge_charges: Mapping[str, Any] | Sequence[Mapping[str, Any]] | None = None,
    initial_highest_single_run_usd: float | Decimal | None = None,
    ceiling_usd: float | Decimal = PILOT_BUDGET_CEILING_USD,
) -> dict[str, Any]:
    """Simulate the single sequential $1,250 launch guard across a ``StagedPilotPlan`` (zero paid calls)."""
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
        if smoke.group_id in in_flight:
            raise ValueError(
                f"smoke group {smoke.group_id!r} cannot be both settled in smoke_actual and in_flight_groups"
            )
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
        if overlap := sorted(set(group_actuals) & in_flight):
            raise ValueError(f"groups cannot be both settled in group_actuals and in_flight_groups: {overlap}")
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

    if smoke_runs is not None:
        if smoke is None:
            raise ValueError("smoke_runs provided for staged plan without a smoke stage")
        if smoke.group_id in in_flight:
            raise ValueError(f"smoke group {smoke.group_id!r} cannot be both in smoke_runs and in_flight_groups")

    smoke_outcomes = _normalize_run_outcomes(
        [(smoke.group_id, arm, attempts) for arm, attempts in smoke_runs] if smoke_runs is not None and smoke else None,
        expected_arms=expected_arms,
        valid_group_ids={smoke.group_id} if smoke else set(),
        label="smoke_runs",
        is_smoke=True,
    )
    scored_outcomes = _normalize_run_outcomes(
        scored_runs,
        expected_arms=expected_arms,
        valid_group_ids=set(group_by_id),
        label="scored_runs",
        is_smoke=False,
    )
    if scored_outcomes:
        scored_gids = {gid for gid, _ in scored_outcomes}
        if overlap := sorted(scored_gids & in_flight):
            raise ValueError(f"groups cannot be both in scored_runs and in_flight_groups: {overlap}")
        if group_actuals and (overlap := sorted(scored_gids & set(group_actuals))):
            raise ValueError(f"groups present in both group_actuals and scored_runs: {overlap}")

    explicit_run_judges, explicit_group_judges = _normalize_judge_charges(
        judge_charges, expected_arms=expected_arms, valid_group_ids=set(group_by_id)
    )
    if group_actuals:
        for gid, actual in group_actuals.items():
            if actual.judges_usd is not None and (
                gid in explicit_group_judges or any(g == gid for g, _ in explicit_run_judges)
            ):
                raise ValueError(f"duplicate judge charges for group {gid!r} already judged in group_actuals")
    for (gid, arm), attempts in scored_outcomes.items():
        if any(o.succeeded and o.judges_usd is not None for o in attempts) and (
            gid in explicit_group_judges or (gid, arm) in explicit_run_judges
        ):
            raise ValueError(f"duplicate judge charges for ({gid!r}, {arm!r})")

    present_cells: list[tuple[str, str, int, str]] = []
    for gid in group_actuals or ():
        g = group_by_id[gid]
        present_cells.extend((g.case_id, g.order_id, g.repeat, arm) for arm in staged.match_plan.arm_keys)
    for gid, arm in scored_outcomes:
        g = group_by_id[gid]
        present_cells.append((g.case_id, g.order_id, g.repeat, arm))
    potential_scored = frozenset(
        evaluate_matched_eligibility(
            present_cells,
            expected_members=staged.match_plan.arm_keys,
            group_order=[g.group_id for g in matched_groups],
        ).scored_groups
    )
    if invalid_judge_groups := sorted(
        {gid for gid in (*explicit_group_judges, *(g for g, _ in explicit_run_judges)) if gid not in potential_scored}
    ):
        raise ValueError(
            f"cannot record judge charges for partial or ineligible groups: {invalid_judge_groups} "
            "(requires both repeats and all required arms/orders)"
        )

    gate = PilotBudgetGate(
        staged.match_plan.arm_keys,
        ceiling_usd=ceiling_usd,
        planned_group_ids=[g.group_id for g in matched_groups],
        smoke_group_id=smoke.group_id if smoke is not None else None,
        initial_highest_single_run_usd=initial_highest_single_run_usd,
    )
    decisions: list[dict[str, Any]] = []
    deferred_run_judges: dict[tuple[str, str], tuple[Decimal, int | None]] = {}

    def settle_newly_eligible_judges() -> None:
        for gid in gate._eligibility().scored_groups:
            if gid in gate._judged_groups:
                continue
            if gid in explicit_group_judges:
                usd, calls = explicit_group_judges.pop(gid)
                gate.record_group_judge_charges(gid, judges_usd=usd, judge_calls=calls)
                continue
            for arm in gate.expected_arms:
                if (gid, arm) in gate._judged_runs:
                    continue
                if (gid, arm) in explicit_run_judges:
                    usd, calls = explicit_run_judges.pop((gid, arm))
                    gate.record_judge_charges(gid, arm, judges_usd=usd, judge_calls=calls)
                elif (gid, arm) in deferred_run_judges:
                    usd, calls = deferred_run_judges.pop((gid, arm))
                    gate.record_judge_charges(gid, arm, judges_usd=usd, judge_calls=calls)

    def probe_blocked(group_id: str, arm: str, *, kind: str) -> None:
        reasons, details, headroom, next_attempt = gate._check_launch_run(group_id, arm, kind=kind, is_retry=False)
        if reasons:
            dec = gate._make_decision(
                group_id=group_id,
                kind=kind,
                reasons=reasons,
                details=details,
                worst_dec=headroom,
                committed_before=gate._committed_dec,
                req_judge_calls=0,
                arm_keys=(arm,),
                arm=arm,
                attempt=next_attempt,
                is_retry=False,
            )
            decisions.append(dec.to_dict())

    def finalize() -> dict[str, Any]:
        settle_newly_eligible_judges()
        return gate.report() | {"decisions": decisions}

    # Phase 1: Record settled actuals and existing commitments once before any refusal.
    phase1_refused = False
    if smoke is not None and smoke_actual is not None:
        gate.record_settled_group(smoke, smoke_actual, kind="smoke")
    for group in matched_groups:
        if group_actuals and group.group_id in group_actuals:
            gate.record_settled_group(group, group_actuals[group.group_id], kind="matched_group")
    settle_newly_eligible_judges()

    for res_id, res_usd, res_calls in validated_extras:
        dec = gate.reserve_retry(res_id, res_usd, judge_calls=res_calls, record_existing=True)
        decisions.append(dec.to_dict())
        phase1_refused = phase1_refused or not dec.admitted
    if smoke is not None and smoke.group_id in in_flight:
        dec = gate.record_in_flight_group(smoke, smoke_estimates, kind="smoke")
        decisions.append(dec.to_dict())
        phase1_refused = phase1_refused or not dec.admitted
    for group in matched_groups:
        if group.group_id in in_flight:
            est = _resolve_group_estimates(group.group_id, group_estimates)
            dec = gate.record_in_flight_group(group, est, kind="matched_group")
            decisions.append(dec.to_dict())
            phase1_refused = phase1_refused or not dec.admitted
    if phase1_refused or gate._committed_dec > gate._ceiling:
        return finalize()

    # Phase 2: Single sequential launch guard (estimates never authorize launches).
    def run_attempts(group_id: str, arm: str, *, kind: str, attempts: Sequence[RunAttemptOutcome]) -> str:
        for idx, outcome in enumerate(attempts):
            dec = gate.launch_run(group_id, arm, kind=kind, is_retry=idx > 0)
            decisions.append(dec.to_dict())
            if not dec.admitted:
                return "stopped"
            gate.complete_run(
                group_id,
                arm,
                run_usd=outcome.run_usd,
                succeeded=outcome.succeeded,
                opening_id=outcome.opening_id,
                opening_usd=outcome.opening_usd,
            )
            if outcome.succeeded:
                if kind == "matched_group" and outcome.judges_usd is not None:
                    if group_id in explicit_group_judges or (group_id, arm) in explicit_run_judges:
                        raise ValueError(f"duplicate judge charges for ({group_id!r}, {arm!r})")
                    deferred_run_judges[(group_id, arm)] = (
                        _require_usd(outcome.judges_usd, f"{group_id}/{arm}.judges_usd"),
                        outcome.judge_calls,
                    )
                return "succeeded"
            if idx >= 1:
                return "retry_exhausted"
        return "stopped"

    if smoke is not None and not gate._smoke_settled and smoke.group_id not in in_flight:
        if smoke_runs is not None:
            for spec in smoke.runs:
                if (attempts := smoke_outcomes.get((smoke.group_id, spec.arm))) is None:
                    probe_blocked(smoke.group_id, spec.arm, kind="smoke")
                    return finalize()
                if run_attempts(smoke.group_id, spec.arm, kind="smoke", attempts=attempts) != "succeeded":
                    return finalize()
        elif scored_outcomes:
            first_group = next((g for g in matched_groups if g.group_id not in gate._settled_groups), None)
            if first_group is not None:
                dec = gate.launch_run(first_group.group_id, first_group.runs[0].arm, kind="matched_group")
                decisions.append(dec.to_dict())
            return finalize()
        else:
            probe_blocked(smoke.group_id, smoke.runs[0].arm, kind="smoke")
            return finalize()

    for group in matched_groups:
        if group.group_id in gate._settled_groups or group.group_id in gate._closed_incomplete_groups:
            continue
        if group.group_id in in_flight:
            continue
        has_group_runs = any((group.group_id, spec.arm) in scored_outcomes for spec in group.runs)
        if not has_group_runs:
            probe_blocked(group.group_id, group.runs[0].arm, kind="matched_group")
            return finalize()
        for spec in group.runs:
            if (attempts := scored_outcomes.get((group.group_id, spec.arm))) is None:
                probe_blocked(group.group_id, spec.arm, kind="matched_group")
                return finalize()
            outcome_status = run_attempts(group.group_id, spec.arm, kind="matched_group", attempts=attempts)
            if outcome_status == "retry_exhausted":
                break
            if outcome_status != "succeeded":
                return finalize()
        settle_newly_eligible_judges()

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

    judge_charges = raw.get("judge_charges")
    if judge_charges is not None and (
        isinstance(judge_charges, str | bytes) or not isinstance(judge_charges, Mapping | Sequence)
    ):
        raise ValueError("judge_charges must be a mapping or list of judge charge objects")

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
        "judge_charges": judge_charges,
        "initial_highest_single_run_usd": initial_high,
    }
