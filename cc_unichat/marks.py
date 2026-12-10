from __future__ import annotations

import asyncio
from collections.abc import Iterable
from dataclasses import replace

from . import slack
from .effects import Outcome, executor
from .hosts import seq
from .model import Ask, Decision, Effect, Event, Post, Run, State, Task
from .reduce import AFTER, HANDLERS, Result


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


def progress(state: State, ask: Ask, tasks: Iterable[Task] | None = None) -> tuple[str | None, bool]:
    get, on = state.subjects.get, [state.subjects.get(i) for i in ask.wait.until]
    own = [r for r in on if isinstance(r, Run) and r.open and ask.id in (r.asks if r.role == "owner" else (r.about,))]
    tasks = [t for t in (state.of(Task) if tasks is None else tasks) if t.ask == ask.id and t.open]
    work = [r for t in tasks for i in t.wait.until if isinstance(r := get(i), Run) and r.open]
    seen = [(r.wait.deadline or r.started or 0.0, seq(r.id), r.progress) for r in (*own, *work) if r.progress]
    return (max(seen)[2] if seen else None), bool(own)


def note(state: State, ask: Ask | None) -> str:
    if ask is None or ask.deleted or not ask.open:
        return ""
    step, own = progress(state, ask)
    return step or ((ask.doing or "Reading your message") if own else "")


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
            after = after.put(replace(ask, doing=line))
    return after, [*shown, *effects]


AFTER.append(marked)
HANDLERS["status.shown"] = HANDLERS["reacted"]


BUSY: dict[str, asyncio.Event] = {}
LATEST: dict[str, object] = {}


@executor("status")
async def status(id: str, effect: Effect, state: State) -> Outcome:
    ref, text, token = effect.data["ref"], effect.data["text"], object()
    LATEST[ref] = token
    while done := BUSY.get(ref):
        await done.wait()
        if LATEST.get(ref) is not token:
            return None
    BUSY[ref] = done = asyncio.Event()
    try:
        await slack.cc_slack("status", "--url", ref, "--status", text)
    finally:
        BUSY.pop(ref, None)
        if LATEST.get(ref) is token:
            LATEST.pop(ref, None)
        done.set()
    return "status.shown", ref, {"text": text}
