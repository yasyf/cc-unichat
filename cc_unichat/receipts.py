from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from .model import Ask, Event, Lane, State, Subject, Wait
from .reduce import RULES, WAKE, Result, deliver, on, settle

DEFAULT_INTERVAL = 3600.0
OPEN_STATUSES = frozenset({"pending", "active", "retained"})
UNVERIFIED_BASES = frozenset({"empty_lookup", "task_ended", "missing", "none", "unknown"})


@dataclass(frozen=True, kw_only=True)
class Receipt(Subject):
    lane: str
    owner: str
    token: str
    ask: str | None = None
    run: str | None = None
    kind: str = ""
    spec: Mapping[str, Any] = field(default_factory=dict)
    target: str = ""
    retained: tuple[str, ...] = ()
    status: str = "pending"
    proof: str = ""
    interval: float = DEFAULT_INTERVAL


def nonempty(val: Any) -> bool:
    return isinstance(val, str) and bool(val.strip())


def own_ask(state: State, r: Receipt) -> str | None:
    ask = state.subjects.get(r.ask or "")
    return ask.id if isinstance(ask, Ask) and ask.open and ask.lane == r.lane else None


def open_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if not isinstance(subjects.get(subject), Lane):
        return f"{subject} is not a lane"
    if not nonempty(data.get("owner")):
        return "receipt requires a named owner"
    if not nonempty(token := data.get("token")):
        return "receipt requires a deterministic pre-create token"
    if any(isinstance(s, Receipt) and s.token == token for s in subjects.values()):
        return f"receipt token {token!r} already exists"
    if (ask := data.get("ask")) is not None and not (isinstance(a := subjects.get(ask), Ask) and a.lane == subject):
        return f"{ask} is not an ask in {subject}"
    iv = data.get("interval", DEFAULT_INTERVAL)
    if isinstance(iv, bool) or not isinstance(iv, int | float) or not math.isfinite(iv) or iv <= 0:
        return "receipt interval must be positive seconds"
    return None


def live_receipt(subjects: Mapping[str, Subject], subject: str) -> Receipt | str:
    if not isinstance(r := subjects.get(subject), Receipt):
        return f"{subject} is not a receipt"
    return r if r.open else f"{subject} is already closed"


def update_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if isinstance(r := live_receipt(subjects, subject), str):
        return r
    if (new_lane := data.get("lane")) is not None and not isinstance(subjects.get(new_lane), Lane):
        return f"{new_lane} is not a lane"
    if "owner" in data and not nonempty(data["owner"]):
        return "receipt owner must be non-empty"
    if (st := data.get("status")) is not None and st not in OPEN_STATUSES:
        return f"invalid open receipt status {st!r}"
    if (ret := data.get("retained")) is not None and not (isinstance(ret, list) and all(nonempty(x) for x in ret)):
        return "retained must be a list of non-empty handles"
    return None


def close_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    if isinstance(r := live_receipt(subjects, subject), str):
        return r
    if r.retained:
        return f"{subject} still holds retained resources: {', '.join(r.retained)}"
    if data.get("verified") is not True:
        return "receipt close requires verified=true"
    if not nonempty(basis := data.get("basis")) or basis.strip().lower() in UNVERIFIED_BASES:
        return f"basis {basis!r} cannot prove termination"
    return None if nonempty(data.get("proof")) else "receipt close requires non-empty verification proof"


def record(state: State, event: Event, r: Receipt, *, wake: bool = False) -> Result:
    return settle(deliver(state.put(r), r.lane, event, own_ask(state, r), wake=wake, live=not wake), r.lane, event)


@on("receipt.opened")
def opened(state: State, event: Event) -> Result:
    d, iv = event.data, float(event.data.get("interval", DEFAULT_INTERVAL))
    owner, kind = d["owner"].strip(), str(d.get("kind") or "")
    r = Receipt(
        id=f"rcpt-{event.seq}",
        wait=Wait(deadline=event.at + iv),
        title=d.get("title") or f"{kind or 'launch'} ({owner})",
        lane=event.subject,
        owner=owner,
        token=d["token"],
        ask=d.get("ask"),
        run=d.get("run"),
        kind=kind,
        spec=dict(d.get("spec") or {}),
        interval=iv,
    )
    return record(state, event, r)


@on("receipt.updated")
def updated(state: State, event: Event) -> Result:
    r, d = state[event.subject], event.data
    old_lane = r.lane
    patch: dict[str, Any] = {k: d[k] for k in ("lane", "target", "status") if k in d}
    patch |= {"owner": d["owner"].strip()} if "owner" in d else {}
    patch |= {"retained": tuple(d["retained"])} if "retained" in d else {}
    patch |= {"spec": {**r.spec, **d["spec"]}} if isinstance(d.get("spec"), Mapping) else {}
    patch |= {"ask": None} if patch.get("lane", old_lane) != old_lane else {}
    state, effects = record(state, event, (r := replace(r, **patch)))
    if r.lane != old_lane:
        state, more = settle(state, old_lane, event)
        effects = [*effects, *more]
    return state, effects


@on("receipt.closed")
def closed(state: State, event: Event) -> Result:
    return record(
        state, event, replace(state[event.subject], wait=None, status="closed", proof=event.data["proof"].strip())
    )


def due(state: State, event: Event, receipt: Receipt) -> Result:
    return record(state, event, replace(receipt, wait=Wait(deadline=event.at + receipt.interval)), wake=True)


RULES |= {"receipt.opened": open_rule, "receipt.updated": update_rule, "receipt.closed": close_rule}
WAKE[Receipt] = due
