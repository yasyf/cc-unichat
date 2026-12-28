from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace

from . import slack
from .effects import Outcome, executor
from .hosts import seq
from .model import Ask, Decision, Effect, Event, Run, State, Task
from .reduce import AFTER, HANDLERS, Result


def mark(state: State, ask: Ask | None) -> str | None:
    if ask is None or ask.deleted or ask.source in state.subjects:
        return None
    if not ask.open:
        decided = isinstance(card := state.subjects.get(ask.about or ""), Decision) and card.answer is not None
        return "white_check_mark" if state.linked("reply", ask.id) or decided else None
    on = [state.subjects.get(id) for id in ask.wait.until]
    if any(isinstance(s, Task) and any(isinstance(state.subjects.get(r), Run) for r in s.wait.until) for s in on):
        return "construction"
    return "eyes"


def note(state: State, ask: Ask | None) -> str:
    if ask is None or ask.deleted or not ask.open:
        return ""
    get, on = state.subjects.get, [state.subjects.get(i) for i in ask.wait.until]
    own = [r for r in on if isinstance(r, Run) and r.open and ask.id in (r.asks if r.role == "owner" else (r.about,))]
    tasks = (state[t] for t in state.linked("ask", ask.id))
    work = [r for t in tasks for i in t.wait.until if isinstance(r := get(i), Run) and r.open]
    seen = [(r.wait.deadline or r.started or 0.0, seq(r.id), r.progress) for r in (*own, *work) if r.progress]
    return max(seen)[2] if seen else (ask.doing or "Reading your message") if own else ""


def near(state: State, id: str) -> Iterator[str]:
    yield id
    yield from state.linked("source", id)
    if isinstance(s := state.subjects.get(id), Task):
        yield s.ask
    for w in state.linked("wait", id):
        yield w
        if isinstance(t := state[w], Task):
            yield t.ask
            yield from state.linked("wait", w)


def marked(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    shown: list[Effect] = []
    ids = {i for id in after.changed(before) for state in (before, after) for i in near(state, id)}
    asks = (a for i in ids if isinstance(a := after.subjects.get(i), Ask))
    for ask in sorted(asks, key=lambda a: after.subjects.ordinal(a.id)):
        was = before.subjects.get(ask.id)
        if ask.deleted or (was is not None and not (ask.open or was.open)):
            continue
        if (old := mark(before, was)) != (new := mark(after, ask)):
            shown += [Effect("react", {"ref": ask.source, "emoji": new})] if new else []
            shown += [Effect("react", {"ref": ask.source, "emoji": old, "remove": True})] if old else []
        if ask.source.startswith("https://") and note(before, was) != (line := note(after, ask)):
            shown.append(Effect("status", {"ref": ask.source, "text": line}))
            after = after.put(replace(ask, doing=line))
    return after, [*shown, *effects]


AFTER.append(marked)
HANDLERS["status.shown"] = HANDLERS["reacted"]


@executor("status")
async def status(id: str, effect: Effect, state: State) -> Outcome:
    await slack.cc_slack("status", "--url", effect.data["ref"], "--status", effect.data["text"])
    return "status.shown", effect.data["ref"], {"text": effect.data["text"]}
