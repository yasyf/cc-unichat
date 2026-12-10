from __future__ import annotations

from dataclasses import replace

from .hosts import PROFILES
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Post, State, Wait
from .reduce import AFTER, WAKE, Result, fold_posts, owning, post_key, publish
from .spend import clock
from .web import blocking, holders, rank

AGAIN = {int(rank): float(seconds) for rank, seconds in PROFILES["resurface"].items()}


def waiting(state: State, decision: Decision) -> list[Ask]:
    asks = [state[id] for id in sorted(blocking(holders(state), decision.id)) if isinstance(state[id], Ask)]
    own = owning(state, decision.id)
    return asks or ([own] if own else [])


def due(state: State, event: Event, decision: Decision) -> Decision:
    level = min((rank(state, ask) for ask in waiting(state, decision)), default=2)
    return replace(decision, wait=Wait(owner=True, deadline=event.at + AGAIN[level]))


def armed(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    if bare := [d for d in after.live(Decision) if d.wait.deadline is None]:
        after = after.put(*(due(after, event, d) for d in bare))
    return after, effects


def resurface(state: State, event: Event, decision: Decision) -> Result:
    state = state.put(due(state, event, decision))
    shown = [
        p for p in state.of(Post) if p.about == decision.id and p.ref and not p.draft and not p.where.startswith(WEB)
    ]
    if not (live := [p for p in shown if not p.gone]):
        return state, []
    last = max(live, key=lambda p: (not p.folded, p.at, post_key(p)))
    first = min(p.at for p in shown)
    asked = clock(state, first, "%a %-I:%M %p")
    held = "; ".join(f"“{ask.words}”" for ask in waiting(state, decision))
    line = f"Still waiting on you, first asked {asked}" + (f". It holds up {held}." if held else ".")
    doc = {**decision.doc, "blocks": [*decision.doc["blocks"], {"kind": "status", "state": "waiting", "text": line}]}
    id = f"post-{event.seq}.{decision.id}"
    again = replace(
        last, id=id, wait=OWNER, doc=doc, at=event.at, ref=None, drawn=None, broadcast=True, folded=False, cover=None
    )
    stale = [last, *(p for p in state.of(Post) if p.about == decision.id and not (p.ref or p.draft or p.gone))]
    state, folded = fold_posts(state, event, stale, id)
    state, more = publish(state, event, again)
    return state, [*folded, *more]


AFTER.append(armed)
WAKE[Decision] = resurface
