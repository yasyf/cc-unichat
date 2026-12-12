from __future__ import annotations

from dataclasses import replace

from .hosts import PROFILES
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Post, State, Wait
from .reduce import AFTER, WAKE, Result, is_card, is_root, owning, post_key, publish, root_card
from .spend import clock
from .web import blocking, holders, rank

AGAIN = {int(rank): float(seconds) for rank, seconds in PROFILES["resurface"].items()}


def waiting(state: State, decision: Decision) -> list[Ask]:
    asks = [state[id] for id in sorted(blocking(holders(state), decision.id)) if isinstance(state[id], Ask)]
    return asks or ([own] if (own := owning(state, decision.id)) else [])


def due(state: State, event: Event, decision: Decision) -> Decision:
    level = min((rank(state, ask) for ask in waiting(state, decision)), default=2)
    return replace(decision, wait=Wait(owner=True, deadline=event.at + AGAIN[level]))


def armed(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    bare = [due(after, event, d) for d in after.live(Decision) if d.wait.deadline is None]
    return (after.put(*bare) if bare else after), effects


def resurface(state: State, event: Event, decision: Decision) -> Result:
    state = state.put(due(state, event, decision))
    posts = [p for p in state.of(Post) if p.about == decision.id and not p.draft and is_card(p, decision)]
    shown = [p for p in posts if p.ref and not p.where.startswith(WEB)]
    if not (live := [p for p in shown if not p.gone]):
        return state, []
    asked = clock(state, min(p.at for p in shown), "%a %-I:%M %p")
    held = "; ".join(f"“{ask.words}”" for ask in waiting(state, decision))
    line = f"Still waiting on you, first asked {asked}" + (f". It holds up {held}." if held else ".")
    doc = {**decision.doc, "blocks": [*decision.doc["blocks"], {"kind": "status", "state": "waiting", "text": line}]}
    last = max(live, key=lambda p: (not p.folded, p.at, post_key(p)))
    ch = state[decision.lane].channel if decision.lane in state.subjects else ""
    ch = ch if ch and not ch.startswith(WEB) else last.channel
    keep = root_card(state.subjects, decision, ch) or root_card(state.subjects, decision, last.channel)
    keep = keep or (last if last.folded and is_root(last) and last.channel == ch else None)
    if keep is not None:
        return publish(state, event, replace(keep, doc=doc, folded=False, cover=None, tries=1, returned=()))
    nid = f"post-{event.seq}.{decision.id}"
    return publish(state, event, Post(id=nid, wait=OWNER, about=decision.id, channel=ch, doc=doc, at=event.at))


AFTER.append(armed)
WAKE[Decision] = resurface
