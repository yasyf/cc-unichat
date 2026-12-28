from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass, replace
from types import MappingProxyType

from .changes import spawned
from .effects import Outcome, executor, wait
from .hosts import META, reachable, seq
from .model import OWNER, Ask, Effect, Event, Lane, State, Subject, Task, Wait, dashboard
from .reduce import AFTER, HANDLERS, JUDGE_LEASE, WAKE, Result, deliver, drive_of, mail, on, schedule, settle

BLOCKING, REPORTED, EARNED, BUS_DOWN, RETELL, tell_wait = "ask.", "reported: ", "defect.earned", 75, 30.0, wait
ISOLATED: ContextVar[bool] = ContextVar("ccu_isolated", default=False)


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


def earn(state: State, event: Event, defect: Defect) -> Result:
    seen = (total := count(state, defect)) - defect.tasked
    if (lane := state.subjects.get(META)) is None and (
        ISOLATED.get() or getattr(state.subjects.get("budget"), "scoped", False)
    ):
        data = {"defect": defect.id, "signatures": list(defect.signatures), "seen": seen}
        return state.put(replace(defect, tasked=total)), [Effect(EARNED, data)]
    words = (
        f"The defect {', '.join(defect.signatures)} happened {seen} times. Find its cause in the log, which `ccu log`"
        " reads from any host, and make the whole class impossible, removing the patches it made necessary."
    )
    lane = lane or Lane(id=META, wait=OWNER, channel=dashboard(META))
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
    argv = ["--drive", box, "--lane", data["lane"], "--kind", data.get("kind", "report"), "--id", f"ccu-{id}"]
    argv += ["--to", data.get("to") or op, "--path", "-"]
    while (posted := await spawned("cci", "post", *argv, stdin=data["text"], warned=True))[0] == BUS_DOWN:
        await tell_wait(RETELL)  # cci stored nothing; the same --id lands the tell once its bus answers
    code, said = posted
    if code and "to" not in data:
        raise RuntimeError(f"cci post: {said.strip() or f'exited {code}'}")
    how = "did not deliver to {}:" if code else "stored the tell to {} and said:"
    told = {"text": f"cci {how.format(data['to'])} {said.strip()}"} if "to" in data and (code or said.strip()) else {}
    return "operator.told", data["about"], told


HANDLERS["operator.told"] = lambda state, event: HANDLERS["tell"](state, event) if "text" in event.data else (state, [])
HANDLERS["problem"] = lambda state, event: (state.defect(f"{REPORTED}{event.data['words']}"), [])
HANDLERS["tool.refused"] = lambda state, event: (state.defect(event.data["signature"]), [])


def joined(state: State, event: Event, defect: Defect, cluster: str) -> Result:
    defect = replace(defect, wait=None)
    if not (isinstance(into := state.subjects.get(cluster), Defect) and into.signatures and not into.open):
        return state.put(defect), []
    merged = replace(into, signatures=(*into.signatures, *defect.signatures))
    return detach(state.put(merged, replace(defect, signatures=())), event, merged, count(state, into), seq(defect.id))


@on(EARNED)
def earned(state: State, event: Event) -> Result:
    sigs, seen = tuple(event.data["signatures"]), int(event.data["seen"])
    if not sigs or seen <= 0:
        return state, []
    found = [
        state[did]
        for s in sigs
        for did in sorted(state.linked("defect_sig", s), key=state.subjects.ordinal)
        if not state[did].open
    ]
    if found:
        into = found[0]
        extra = tuple(s for s in sigs if s not in into.signatures and s.startswith(REPORTED))
        state = state.put(replace(into, signatures=(*into.signatures, *extra))) if extra else state
        key = into.signatures[0]
    else:
        state, key = state.put(Defect(id=f"defect-{event.seq}.0", wait=None, signatures=sigs)), sigs[0]
    return replace(state, defects=MappingProxyType({**state.defects, key: state.defects.get(key, 0) + seen})), []


@on("judge:defect")
def clustered(state: State, event: Event) -> Result:
    defect = state[event.subject]
    return joined(state, event, defect, event.data["cluster"]) if defect.open else (state, [])


WAKE[Defect] = lambda state, event, defect: joined(state, event, defect, "new")
