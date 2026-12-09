from __future__ import annotations

from dataclasses import dataclass, replace

from .changes import spawned
from .effects import Outcome, executor
from .hosts import META
from .model import OWNER, Ask, Effect, Event, Lane, State, Subject, Task, Wait, dashboard
from .reduce import AFTER, HANDLERS, JUDGE_LEASE, WAKE, Result, on, schedule, settle

BLOCKING, REPORTED = "ask.", "reported: "


@dataclass(frozen=True, kw_only=True)
class Defect(Subject):
    signatures: tuple[str, ...]
    tasked: int = 0
    ask: str | None = None


def clusters(state: State) -> list[Defect]:
    return [d for d in state.of(Defect) if d.signatures and not d.open]


def count(state: State, defect: Defect) -> int:
    return sum(state.defects.get(signature, 0) for signature in defect.signatures)


def earns(state: State, defect: Defect) -> bool:
    blocking = any(signature.startswith(BLOCKING) for signature in defect.signatures)
    return defect.ask is None and count(state, defect) - defect.tasked >= (1 if blocking else 2)


def earn(state: State, event: Event, defect: Defect) -> Result:
    total = count(state, defect)
    seen = total - defect.tasked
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
    # A cluster is one counted fault, its founder, plus the reports runs wrote about it. A counted signature is
    # already its own exact class, so it is never judged into another: a cluster named by every signature it
    # gathered drew each new fault in, and one blocking member made the whole cluster earn a task at its first hit.
    kept = {s for d in state.of(Defect) for i, s in enumerate(d.signatures) if not i or s.startswith(REPORTED)}
    strays = {s for d in state.of(Defect) for s in d.signatures} - kept
    for d in [d for d in state.of(Defect) if strays.intersection(d.signatures)]:
        trimmed = replace(d, signatures=tuple(s for s in d.signatures if s not in strays))
        state = state.put(replace(trimmed, tasked=min(d.tasked, count(state, trimmed))))
    for n, signature in enumerate(s for s in state.defects if s not in kept):
        reported, seen = signature.startswith(REPORTED), state.defects[signature] if signature in strays else 0
        wait = Wait(deadline=event.at + JUDGE_LEASE) if reported else None
        defect = Defect(id=f"defect-{event.seq}.{n}", wait=wait, signatures=(signature,), tasked=seen)
        named = {d.id: d.signatures[0] for d in clusters(state)}
        judge = {"question": "defect", "about": defect.id, "defect": signature, "clusters": named}
        state, effects = state.put(defect), [*effects, *([Effect("judge", judge)] if reported else [])]
    fixed = [d for d in clusters(state) if d.ask and (ask := state.subjects.get(d.ask)) and not ask.open]
    state = state.put(*(replace(d, ask=None, tasked=count(state, d)) for d in fixed))
    for defect in [d for d in clusters(state) if earns(state, d)]:
        state, more = earn(state, event, defect)
        effects = [*effects, *more]
    return state, effects


AFTER.append(tallied)


def forwarded(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    id = event.subject if event.kind == "judge.answered" else f"ask-{event.seq}"
    ask, was = after.subjects.get(id), before.subjects.get(id)
    if event.kind not in ("owner.said", "judge.answered") or not isinstance(ask, Ask) or ask.lane != META:
        return after, effects
    if getattr(was, "lane", None) == META:
        return after, effects
    return after, [*effects, Effect("operator.tell", {"ask": ask.id, "text": ask.words, "link": ask.source})]


AFTER.append(forwarded)


@executor("operator.tell")
async def tell(id: str, effect: Effect, state: State) -> Outcome:
    data = effect.data
    text = f"The owner wrote to lane-meta ({data['ask']}): “{data['text']}” {data['link']}"
    argv = ["--drive", "ccu", "--lane", META, "--kind", "owner", "--id", f"ccu-{data['ask']}", "--to", "operator@ccu"]
    code, said = await spawned("cci", "post", *argv, text)
    if code:
        raise RuntimeError(f"cci post: {said.strip() or f'exited {code}'}")
    return "operator.told", data["ask"], {}


HANDLERS["operator.told"] = lambda state, event: (state, [])
HANDLERS["problem"] = lambda state, event: (state.defect(f"{REPORTED}{event.data['words']}"), [])
HANDLERS["tool.refused"] = lambda state, event: (state.defect(event.data["signature"]), [])


def joined(state: State, defect: Defect, cluster: str) -> State:
    defect = replace(defect, wait=None)
    if not (isinstance(into := state.subjects.get(cluster), Defect) and into.signatures and not into.open):
        return state.put(defect)
    return state.put(replace(into, signatures=(*into.signatures, *defect.signatures)), replace(defect, signatures=()))


@on("judge:defect")
def clustered(state: State, event: Event) -> Result:
    defect = state[event.subject]
    return (joined(state, defect, event.data["cluster"]), []) if defect.open else (state, [])


WAKE[Defect] = lambda state, event, defect: (joined(state, defect, "new"), [])
