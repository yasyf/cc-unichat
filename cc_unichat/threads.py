from __future__ import annotations

from dataclasses import replace

from .changes import Approval
from .doc import Doc
from .model import OWNER, Ask, Decision, Event, Lane, Post, State, Subject, dashboard
from .reduce import HANDLERS, Result, lane_of, on, owning, permalink, route

core_said, core_routed = HANDLERS["owner.said"], HANDLERS["judge:route"]


def about(state: State, root: str) -> Subject | None:
    if ask := next((a for a in state.of(Ask) if permalink(a.source) == root), None):
        return ask
    posts = list(state.of(Post))
    post = next((p for p in posts if permalink(p.ref) == root), None) or next(
        (p for p in reversed(posts) if permalink(p.to) == root), None
    )
    return state[post.about] if post else None


def named(state: State, ref: str) -> str | None:
    """The id of the subject REF names: its id, the Slack link or message frame of the message that opened it or of
    its post, or the one id REF begins, as ask-64875 begins ask-64875.defect-64636.0."""
    if ref in state.subjects:
        return ref
    frame = ref.removeprefix("message:").replace(".", "") if ref.startswith("message:") else None
    if (key := permalink(ref) or frame) and (found := about(state, key)):
        return found.id
    longer = [id for id in state.subjects if id.startswith(f"{ref}.")]
    return longer[0] if len(longer) == 1 else None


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
    return state.put(replace(state[ask.id], wait=None, lane=card.lane)), effects


@on("owner.said")
def said(state: State, event: Event) -> Result:
    thread = event.data.get("thread")
    found = bound(state, event.data["channel"], thread) if thread else None
    if thread and found is None:
        return state, []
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
    if ask.about and ask.open and ask.lane is None and isinstance(card := state.subjects.get(ask.about), Decision):
        if event.data.get("answers") and card.open:
            return answer(state, event, ask, card, ask.words)
        return route(state, placed(event, state.subjects.get(card.ask)), ask, card.lane)
    channel = event.data.get("channel")
    opened = [
        Lane(id=id, wait=OWNER, channel=channel or dashboard(id), rank=rank)
        for id, rank in event.data.get("opens", {}).items()
        if id not in state.subjects
    ]
    if opened and state[event.subject].lane is None and state[event.subject].open:
        state = state.put(*opened)
    return core_routed(state, event)
