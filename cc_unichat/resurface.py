from __future__ import annotations

from dataclasses import replace

from .hosts import PROFILES
from .model import OWNER, WEB, Ask, Decision, Effect, Event, Post, State, Wait
from .reduce import AFTER, PERMALINK, WAKE, Result, is_card, is_root, lane_stopped, owning, post_key, publish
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
    if lane_stopped(state, decision.lane):
        return state, []
    state = state.put(due(state, event, decision))
    posts = [p for p in state.of(Post) if p.about == decision.id and not (p.draft or p.where.startswith(WEB))]
    slack = [p for p in posts if is_card(p, decision)]
    if not (live := [p for p in slack if p.ref and not p.gone]):
        return state, []
    asked = clock(state, min(p.at for p in slack if p.ref), "%a %-I:%M %p")
    held = "; ".join(f"“{ask.words}”" for ask in waiting(state, decision))
    line = f"Still waiting on you, first asked {asked}" + (f". It holds up {held}." if held else ".")
    doc = {**decision.doc, "blocks": [*decision.doc["blocks"], {"kind": "status", "state": "waiting", "text": line}]}
    last = max([p for p in live if is_root(p)] or live, key=lambda p: (not p.folded, p.at, post_key(p)))
    ch = m[1] if last.channel.startswith(WEB) and (m := PERMALINK.search(f"{last.ref} {last.to}")) else last.channel
    pend = [p for p in slack if is_root(p) and not (p.ref or p.gone or p.folded) and p.to is None and p.channel == ch]
    keep = last if is_root(last) and not last.folded else max((p for p in pend if p.open), key=post_key, default=None)
    if keep := keep or (last if is_root(last) else max(pend, key=post_key, default=None)):
        return publish(state, event, replace(keep, doc=doc, folded=False, cover=None, tries=1, returned=()))
    if ch.startswith(WEB):
        return state, []
    post = Post(id=f"post-{event.seq}.{decision.id}", wait=OWNER, about=decision.id, channel=ch, doc=doc, at=event.at)
    return publish(state, event, post)


AFTER.append(armed)
WAKE[Decision] = resurface
