from __future__ import annotations

from collections.abc import Iterable

from . import slack
from .effects import Outcome, executor
from .hosts import seq
from .model import Ask, Decision, Effect, Event, Post, Run, State, Task
from .pages import short
from .reduce import AFTER, HANDLERS, Result

WORKING = "Working on: "
STATUS_CHARS = 50


def mark(state: State, ask: Ask | None) -> str | None:
    if ask is None or ask.deleted or ask.source in state.subjects:
        return None
    if not ask.open:
        posted = any(p.about == ask.id and p.done and p.ref for p in state.of(Post))
        decided = isinstance(card := state.subjects.get(ask.about or ""), Decision) and card.answer is not None
        return "white_check_mark" if posted or decided else None
    on = [state.subjects.get(id) for id in ask.wait.until]
    if any(isinstance(s, Task) and any(isinstance(state.subjects.get(r), Run) for r in s.wait.until) for s in on):
        return "construction"
    return "eyes"


def note(state: State, ask: Ask | None) -> str:
    if ask is None or ask.deleted or not ask.open:
        return ""
    if work := [t for t in state.of(Task) if t.ask == ask.id and t.open and live(state, t.wait.until)]:
        if not (title := max(work, key=lambda t: seq(t.id)).title):
            return "Working on it"
        return f"{WORKING}{short(title, STATUS_CHARS - len(WORKING))}"
    own = [r for r in live(state, ask.wait.until) if ask.id in (r.asks if r.role == "owner" else (r.about,))]
    return "Reading your message" if own else ""


def live(state: State, ids: Iterable[str]) -> list[Run]:
    return [r for i in ids if isinstance(r := state.subjects.get(i), Run) and r.open]


def marked(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    shown: list[Effect] = []
    for ask in after.of(Ask):
        was = before.subjects.get(ask.id)
        if ask.deleted or (was is not None and not (ask.open or was.open)):
            continue
        if (old := mark(before, was)) != (new := mark(after, ask)):
            shown += [Effect("react", {"ref": ask.source, "emoji": new})] if new else []
            shown += [Effect("react", {"ref": ask.source, "emoji": old, "remove": True})] if old else []
        if ask.source.startswith("https://") and note(before, was) != (line := note(after, ask)):
            shown.append(Effect("status", {"ref": ask.source, "text": line}))
    return after, [*shown, *effects]


AFTER.append(marked)
HANDLERS["status.shown"] = HANDLERS["reacted"]


@executor("status")
async def status(id: str, effect: Effect, state: State) -> Outcome:
    await slack.cc_slack("status", "--url", effect.data["ref"], "--status", effect.data["text"])
    return "status.shown", effect.data["ref"], {"text": effect.data["text"]}
