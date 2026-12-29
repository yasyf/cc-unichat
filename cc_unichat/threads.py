from __future__ import annotations

from dataclasses import replace

from .changes import Approval
from .doc import Doc
from .model import OWNER, Ask, Decision, Event, Lane, State, Subject, dashboard, until
from .reduce import HANDLERS, Result, about, lane_of, on, owning, route

core_said, core_routed = HANDLERS["owner.said"], HANDLERS["judge:route"]


def bound(state: State, channel: str, thread: str) -> tuple[str, Ask | None, Decision | None] | None:
    match about(state, f"{channel}/{thread.replace('.', '')}"):
        case Ask(lane=str(lane)) as ask:
            return lane, ask, None
        case Decision(lane=str(lane), ask=ask) as card:
            return lane, state.subjects.get(ask) if ask else None, card if card.open else None
        case Lane(id=lane):
            return lane, None, None
        case Subject(id=id):
            if (ask := owning(state, id)) is not None:
                return (ask.lane, ask, None) if ask.lane is not None else None
            if (lane := lane_of(state, id)) is not None:
                return lane, None, None
    return None


def placed(event: Event, by: Ask | None) -> Event:
    data = {**event.data, "project": by.project if by else None, "priorities": list(by.priorities) if by else []}
    return replace(event, data=data)


def answer(state: State, event: Event, ask: Ask, card: Decision, words: str) -> Result:
    change = state[card.change] if isinstance(card, Approval) else None
    head = change.head if change and card.id.endswith(f"@{change.head[:7]}") else None
    tap = replace(event, kind="decision.answered", subject=card.id, data={"answer": words, "head": head})
    state, effects = HANDLERS["decision.answered"](state, tap)
    if state[card.id].open:
        state, more = route(state, placed(event, state.subjects.get(card.ask)), state[ask.id], card.lane)
        return state, [*effects, *more]
    return state.put(replace(state[ask.id], wait=None, lane=card.lane, title=None)), effects


@on("owner.said")
def said(state: State, event: Event) -> Result:
    thread = event.data.get("thread")
    found = bound(state, event.data["channel"], thread) if thread else None
    if thread and found is None:
        root = about(state, f"{event.data['channel']}/{thread.replace('.', '')}")
        if not (isinstance(root, Ask) and root.open and root.lane is None and root.about is None):
            return state, []
        if any(a.source == event.subject for a in state.of(Ask)):
            return state, []
        ask = Ask(id=f"ask-{event.seq}", wait=until(root.id), words=event.data["text"], source=event.subject, about=root.id)
        return state.put(ask), []
    state, effects = core_said(state, event)
    ask = state.subjects.get(f"ask-{event.seq}")
    if found is None or ask is None:
        return state, effects
    lane, by, card = found
    if card is not None:
        state = state.put(ask := replace(ask, about=card.id))
        words, options = ask.words.strip().casefold(), Doc.of(card.doc).options
        if not (labels := [o.label for o in options.options if o.label.casefold() == words] if options else []):
            return state, effects
        state, more = answer(state, event, ask, card, labels[0])
        return state, [*(e for e in effects if e.kind != "judge"), *more]
    state, more = route(state, placed(event, by), ask, lane)
    return state, [*(e for e in effects if e.kind != "judge"), *more]


@on("judge:route")
def routed(state: State, event: Event) -> Result:
    ask = state[event.subject]
    if ask.about and ask.open and ask.lane is None:
        if isinstance(card := state.subjects.get(ask.about), Decision):
            if event.data.get("answers") and card.open:
                return answer(state, event, ask, card, ask.words)
            return route(state, placed(event, state.subjects.get(card.ask)), ask, card.lane)
        if isinstance(state.subjects.get(ask.about), Ask):
            return state, []
    channel = event.data.get("channel")
    opened = [
        Lane(id=id, wait=OWNER, channel=channel or dashboard(id), rank=rank)
        for id, rank in event.data.get("opens", {}).items()
        if id not in state.subjects
    ]
    if opened and state[event.subject].lane is None and state[event.subject].open:
        state = state.put(*opened)
    return core_routed(state, event)
