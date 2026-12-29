from __future__ import annotations

import re
from collections.abc import Mapping
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Any

from . import config
from .changes import spawned
from .effects import Outcome, executor, wait
from .hosts import DRIVE, META, reachable, seq
from .model import OWNER, Ask, Effect, Event, Lane, Run, State, Subject, Task, Wait, dashboard
from .reduce import AFTER, HANDLERS, JUDGE_LEASE, WAKE, Result, deliver, drive_of, lane_of, mail, on, schedule, settle

BLOCKING, REPORTED, BUS_DOWN, RETELL, tell_wait = "ask.", "reported: ", 75, 30.0, wait
ALERT_KINDS = frozenset(("problem", "fault", "unclaimed"))
ALERT_TTL = "336h"
ALERT_SUMMARY = {"problem": "Problem reported", "fault": "Repeated fault", "unclaimed": "Unclaimed event"}
ALERT_KEYS = {
    "problem": ("drive", "run", "lane", "ask", "origin", "about", "seq"),
    "fault": ("drive", "run", "lane", "ask", "origin", "defect", "seen", "seq"),
    "unclaimed": ("frame", "event_kind", "channel", "lane"),
}
SAFE_TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:#/@-]{0,127}$")
MAILBOX: ContextVar[str | None] = ContextVar("ccu_fault_mailbox", default=None)


@dataclass(frozen=True, kw_only=True)
class Alert(Subject):
    category: str
    summary: str
    post_id: str
    about: str
    lane: str
    at: float = 0.0
    code: int = 1
    drive: str = ""
    run: str = ""
    ask: str = ""
    origin: str = ""
    defect: str = ""
    seq: int | None = None
    seen: int | None = None


def _safe_val(value: Any) -> str | int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and SAFE_TOKEN.fullmatch(s := value.strip()):
        return s
    return None


def alert_fields(kind: str, data: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key in ALERT_KEYS.get(kind, ()):
        raw = data.get(key)
        if key == "drive" and not raw and kind != "unclaimed":
            raw = DRIVE.get()
        if (val := _safe_val(raw)) is not None:
            out[key] = val
    return out


def alert_text(kind: str, data: Mapping[str, Any]) -> str:
    summary = ALERT_SUMMARY[kind]
    refs = ", ".join(f"{k}={v}" for k, v in alert_fields(kind, data).items())
    return f"[{kind}] {summary} ({refs})" if refs else f"[{kind}] {summary}"


@dataclass(frozen=True, kw_only=True)
class Defect(Subject):
    signatures: tuple[str, ...]
    tasked: int = 0
    ask: str | None = None

    def edges(self) -> set[tuple[str, str]]:
        out = super().edges()
        if not self.signatures:
            return out
        out.update(("defect_sig", s) for i, s in enumerate(self.signatures) if not i or s.startswith(REPORTED))
        if any(i and not s.startswith(REPORTED) for i, s in enumerate(self.signatures)):
            out.add(("defect_stray", ""))
        if not self.open:
            out.add(("cluster", ""))
            out.add(("defect_asked", "") if self.ask else ("defect_free", ""))
        return out


def clusters(state: State) -> list[Defect]:
    return [state[did] for did in sorted(state.linked("cluster", ""), key=state.subjects.ordinal)]


def count(state: State, defect: Defect) -> int:
    return sum(state.defects.get(signature, 0) for signature in defect.signatures)


def detach(state: State, event: Event, defect: Defect, pre: int, origin: int = 0) -> Result:
    if count(state, defect) <= pre or not (isinstance(ask := state.subjects.get(defect.ask or ""), Ask) and ask.open):
        return state, []
    if ask.front is not None:
        return state, []
    asks = reachable((ask.id,), lambda aid: state.linked("ask_parent", aid))
    if any(state.linked("child", aid) for aid in asks) or not any(state.linked("merged", aid) for aid in asks):
        return state, []
    state = state.put(detached := replace(defect, ask=None, tasked=pre))
    if earns(state, detached) or not (origin or event.kind == "problem") or ask.lane not in state.subjects:
        return state, []
    if origin and origin != event.seq:
        state = deliver(state, ask.lane, replace(event, seq=origin), ask.id, wake=False, live=True)
    return settle(deliver(state, ask.lane, event, ask.id, live=True), ask.lane, event)


def earns(state: State, defect: Defect) -> bool:
    blocking = any(signature.startswith(BLOCKING) for signature in defect.signatures)
    return defect.ask is None and count(state, defect) - defect.tasked >= (1 if blocking else 2)


def isolated(state: State) -> bool:
    return bool(DRIVE.get()) or getattr(state.subjects.get("budget"), "scoped", False)


def fault_mail(
    state: State, event: Event, *, about: str, kind: str, text: str, extra: Mapping[str, Any] | None = None
) -> Effect:
    run_id = run if isinstance(run := event.data.get("run"), str) and run else ""
    found = drive_of(state.subjects, event.subject) or drive_of(state.subjects, run_id)
    if found is None and (ids := state.linked("ask_mail", "") or state.linked("ask_mail_any", "")):
        found = max((state[i] for i in ids), key=lambda a: (a.open, seq(a.id)))
    lane = (
        lane_of(state, event.subject)
        or lane_of(state, run_id)
        or (found.lane if found and found.lane else None)
        or next(iter(sorted(state.linked("lane", ""), key=state.subjects.ordinal)), None)
        or DRIVE.get()
        or "daemon"
    )
    dr = DRIVE.get() or (d if isinstance(d := event.data.get("drive"), str) and d else "") or (found.id if found else "")
    box = found.mail if found and found.mail else (f"ccu-{dr}" if dr else "ccu")
    raw = MAILBOX.get()
    if raw is None:
        raw = (config.settings().get("faults") or {}).get("mailbox", "")
    op = raw.strip() if isinstance(raw, str) and raw.strip() else f"{(found.operator if found else None) or 'operator'}@{box}"
    corr = {k: v for k, v in (("drive", dr), ("ask", found.id if found else ""), ("run", run_id)) if v}
    if isinstance(r := state.subjects.get(run_id), Run) and r.about and r.about != corr.get("ask"):
        corr["origin"] = r.about
    if event.subject and event.subject not in ("problem", about) and _safe_val(event.subject) is not None:
        corr["subject"] = event.subject
    refs = ", ".join(f"{k}={v}" for k, v in (*corr.items(), ("lane", lane), ("seq", event.seq)))
    payload = {"about": about, "lane": lane, "kind": kind, "text": f"{text} ({refs})", "mail": box, "operator": op}
    return Effect("operator.tell", payload | {"seq": event.seq, **corr, **(extra or {})})


def earn(state: State, event: Event, defect: Defect) -> Result:
    seen = (total := count(state, defect)) - defect.tasked
    if isolated(state):
        extra = {"defect": defect.id, "signatures": list(defect.signatures), "seen": seen}
        effect = fault_mail(state, event, about=defect.id, kind="fault", text=ALERT_SUMMARY["fault"], extra=extra)
        return state.put(replace(defect, tasked=total, ask=f"mail-{event.seq}.{defect.id}")), [effect]
    words = (
        f"The defect {', '.join(defect.signatures)} happened {seen} times. Find its cause in the log, which `ccu log`"
        " reads from any host, and make the whole class impossible, removing the patches it made necessary."
    )
    lane = state.subjects.get(META) or Lane(id=META, wait=OWNER, channel=dashboard(META))
    rank = 1 if any(s.startswith(BLOCKING) for s in defect.signatures) else lane.rank
    ask = Ask(id=f"ask-{event.seq}.{defect.id}", wait=OWNER, words=words, source=defect.id, lane=META)
    task = Task(id=f"task-{event.seq}.{defect.id}", wait=OWNER, ask=ask.id, lane=META, brief=words, rank=rank)
    state, effects = schedule(state.put(lane, ask, task, replace(defect, tasked=total, ask=ask.id)), event)
    state, more = settle(state, META, event)
    return state, [*effects, *more]


def tallied(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    strays: set[str] = set()
    if stray_ids := state.linked("defect_stray", ""):
        strays = {
            s
            for did in stray_ids
            for i, s in enumerate(state[did].signatures)
            if i and not s.startswith(REPORTED) and not state.linked("defect_sig", s)
        }
        if strays:
            trimmed = [
                replace(t, tasked=min(d.tasked, count(state, t)))
                for did in sorted(stray_ids, key=state.subjects.ordinal)
                if strays.intersection((d := state[did]).signatures)
                for t in (replace(d, signatures=tuple(s for s in d.signatures if s not in strays)),)
            ]
            state = state.put(*trimmed) if trimmed else state
    for n, signature in enumerate(s for s in state.defects if not state.linked("defect_sig", s)):
        reported, seen = signature.startswith(REPORTED), state.defects[signature] if signature in strays else 0
        wait = Wait(deadline=event.at + JUDGE_LEASE) if reported else None
        defect = Defect(id=f"defect-{event.seq}.{n}", wait=wait, signatures=(signature,), tasked=seen)
        named = {d.id: d.signatures[0] for d in clusters(state)} if reported else {}
        judge = {"question": "defect", "about": defect.id, "defect": signature, "clusters": named}
        state, effects = state.put(defect), [*effects, *([Effect("judge", judge)] if reported else [])]
    if before.defects is not state.defects:
        for d in [state[did] for did in sorted(state.linked("defect_asked", ""), key=state.subjects.ordinal)]:
            state, more = detach(state, event, d, count(before, d))
            effects = [*effects, *more]
    fixed = [
        d
        for did in sorted(state.linked("defect_asked", ""), key=state.subjects.ordinal)
        if (ask := state.subjects.get((d := state[did]).ask or "")) and not ask.open
    ]
    state = state.put(*(replace(d, ask=None, tasked=count(state, d)) for d in fixed)) if fixed else state
    for defect in [
        d
        for did in sorted(state.linked("defect_free", ""), key=state.subjects.ordinal)
        if earns(state, d := state[did])
    ]:
        state, more = earn(state, event, defect)
        effects = [*effects, *more]
    return state, effects


def forwarded(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    id = event.subject if event.kind == "judge.answered" else f"ask-{event.seq}"
    ask, was = after.subjects.get(id), before.subjects.get(id)
    if event.kind not in ("owner.said", "judge.answered") or not isinstance(ask, Ask) or ask.lane != META:
        return after, effects
    drive = drive_of(after.subjects, ask.id) or drive_of(after.subjects, META)
    if getattr(was, "lane", None) == META or drive is None:
        return after, effects
    text = f"The owner wrote to lane-meta ({ask.id}): “{ask.words}” {ask.source}"
    return after, [*effects, mail(drive, ask.id, META, text, kind="owner")]


AFTER.extend([tallied, forwarded])


@executor("operator.tell")
async def tell(id: str, effect: Effect, state: State) -> Outcome:
    data, box, op = effect.data, effect.data.get("mail"), effect.data.get("operator")
    if not box or (not data.get("to") and not op):
        found = drive_of(state.subjects, data.get("about")) or drive_of(state.subjects, data.get("lane"))
        if found is None and (works := {t.ask for t in state.of(Task) if t.needs.get("node") == "work"}):
            found = next((a for a in state.of(Ask) if a.id in works and a.lane == data.get("lane")), None)
        box = box or (found.mail or f"ccu-{found.id}" if isinstance(found, Ask) else "ccu")
        op = op or f"{(found.operator if isinstance(found, Ask) else None) or 'operator'}@{box}"
    raw_kind = data.get("kind")
    kind, text, post_id = raw_kind or "report", data["text"], f"ccu-{id}"
    if raw_kind in ALERT_KINDS:
        kind, text = "report", alert_text(raw_kind, data)
        if scope := ("" if raw_kind == "unclaimed" else (data.get("drive") or DRIVE.get() or box.removeprefix("ccu-"))):
            post_id = f"ccu-{scope}-{id}"
    argv = ["--drive", box, "--lane", data["lane"], "--kind", kind, "--id", post_id]
    if raw_kind in ALERT_KINDS:
        argv += ["--ttl", ALERT_TTL]
    argv += ["--to", data.get("to") or op, "--path", "-"]
    while (posted := await spawned("cci", "post", *argv, stdin=text, warned=True))[0] == BUS_DOWN:
        await tell_wait(RETELL)  # cci stored nothing; the same --id lands the tell once its bus answers
    code, said = posted
    if code and raw_kind in ALERT_KINDS and "to" not in data:
        return "alert.refused", post_id, {
            "category": raw_kind,
            "summary": ALERT_SUMMARY[raw_kind],
            "post_id": post_id,
            "about": _safe_val(data.get("about")) or "",
            "lane": _safe_val(data.get("lane")) or "",
            "code": code,
            **alert_fields(raw_kind, data),
        }
    if code and "to" not in data:
        raise RuntimeError(f"cci post: {said.strip() or f'exited {code}'}")
    how = "did not deliver to {}:" if code else "stored the tell to {} and said:"
    told = {"text": f"cci {how.format(data['to'])} {said.strip()}"} if "to" in data and (code or said.strip()) else {}
    return "operator.told", data["about"], told


@on("alert.refused")
def refused_alert(state: State, event: Event) -> Result:
    data = event.data
    alert = Alert(
        id=event.subject,
        wait=None,
        category=str(data.get("category") or ""),
        summary=str(data.get("summary") or "Undelivered alert"),
        post_id=str(data.get("post_id") or event.subject),
        about=str(data.get("about") or ""),
        lane=str(data.get("lane") or ""),
        at=event.at,
        code=data["code"] if isinstance(data.get("code"), int) else 1,
        drive=str(data.get("drive") or DRIVE.get() or ""),
        run=str(data.get("run") or ""),
        ask=str(data.get("ask") or ""),
        origin=str(data.get("origin") or ""),
        defect=str(data.get("defect") or ""),
        seq=data["seq"] if isinstance(data.get("seq"), int) else None,
        seen=data["seen"] if isinstance(data.get("seen"), int) else None,
    )
    return state.put(alert), []


HANDLERS["operator.told"] = lambda state, event: HANDLERS["tell"](state, event) if "text" in event.data else (state, [])
HANDLERS["tool.refused"] = lambda state, event: (state.defect(event.data["signature"]), [])


@on("problem")
def reported(state: State, event: Event) -> Result:
    words = event.data["words"]
    if isolated(state):
        return state, [fault_mail(state, event, about=f"problem-{event.seq}", kind="problem", text=ALERT_SUMMARY["problem"], extra={"words": words})]
    return state.defect(f"{REPORTED}{words}"), []


def joined(state: State, event: Event, defect: Defect, cluster: str) -> Result:
    defect = replace(defect, wait=None)
    if not (isinstance(into := state.subjects.get(cluster), Defect) and into.signatures and not into.open):
        return state.put(defect), []
    merged = replace(into, signatures=(*into.signatures, *defect.signatures))
    return detach(state.put(merged, replace(defect, signatures=())), event, merged, count(state, into), seq(defect.id))


@on("judge:defect")
def clustered(state: State, event: Event) -> Result:
    defect = state[event.subject]
    return joined(state, event, defect, event.data["cluster"]) if defect.open else (state, [])


WAKE[Defect] = lambda state, event, defect: joined(state, event, defect, "new")
