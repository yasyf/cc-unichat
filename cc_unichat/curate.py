from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any

from .doc import Doc
from .hosts import PROFILES
from .judge import Pick, Questions, question
from .model import WEB, Ask, Decision, Effect, Event, Post, State, Subject, Wait
from .reduce import AFTER, RULES, WAKE, Result, about, lane_of, on, owning, permalink, publish, tidy
from .speak import flat
from .spend import clock

AFTER_SECONDS, LEASE = float(PROFILES["curate"]["after"]), float(PROFILES["curate"]["lease"])
SEQ = re.compile(r"-(\d+)")
ASK = (
    "`posts` went to the owner, a busy reader, in one Slack thread, oldest first, beside their own words there,"
    " `owner_words`; `open_cards` are the open decision cards waiting on them in this thread. The goal: the thread"
    " costs them the least to read, what still needs them stands out, nothing overwhelms them, and nothing they still"
    " need is lost. Remove duplicate acknowledgements and posts that only restate a later post or an open card; fold"
    " superseded updates. What should happen to `posts.{id}`?"
)
PICKS = {"keep": "Keep it as it is.", "fold": "Fold it to its title, a tap away.", "remove": "Delete it."}


@dataclass(frozen=True, kw_only=True)
class Curation(Subject):
    lane: str
    since: float = 0.0


def thread(post: Post) -> str:
    return (permalink(post.to, True) or "") if post.to and post.to.startswith("https://") else post.where


def shown(state: State, lane: str) -> list[Post]:
    posts = [p for p in state.of(Post) if p.ref and not (p.gone or p.folded or p.where.startswith(WEB))]
    kept = (p for p in posts if lane_of(state, p.about) == lane)
    return sorted((p for p in kept if not isinstance(state.subjects.get(p.about), Decision)), key=lambda p: p.at)


def drawn(subjects: Mapping[str, Subject], ids: Any) -> tuple[str, ...]:
    """Each id, with a card's id standing for the posts that drew it."""
    def posts(id: str) -> list[str]:
        if not isinstance(subjects.get(id), Decision):
            return [id]
        return [p.id for p in subjects.values() if isinstance(p, Post) and p.about == id and not p.gone] or [id]

    return tuple(p for id in ids for p in posts(id))


def refused(subjects: Mapping[str, Subject], lane: str, data: Mapping[str, Any]) -> str | None:
    remove = set(drawn(subjects, data.get("remove", ())))
    for id in (*drawn(subjects, data.get("fold", ())), *remove, *data.get("keep", ())):
        post = subjects.get(id)
        if not isinstance(post, Post) or post.gone or not (post.ref or id in remove):
            return f"{id} is no post the owner can see"
        if isinstance(card := subjects.get(post.about), Decision) and card.open:
            return f"{id} is the card for {card.id}, which resurfaces on its own until the owner answers"
        if lane_of(State(subjects=subjects), post.about) != lane:
            return f"{id} is not in {lane}"
    return None


RULES["curated"] = refused


@on("curated")
def curated(state: State, event: Event) -> Result:
    fold, remove = (drawn(state.subjects, event.data.get(pick, ())) for pick in ("fold", "remove"))
    effects: list[Effect] = []
    for id in event.data.get("keep", ()):
        state, more = publish(state, event, replace(state[id], folded=False))
        effects += more
    if fold or remove or effects:
        state, more = tidy(state, event, fold, remove)
        return state, [*effects, *more]
    now = Curation(id=f"curate-{event.subject}", wait=Wait(deadline=event.at), lane=event.subject)
    return state.put(now), []


def seq_of(id: str) -> int:
    return int(m[1]) if (m := SEQ.search(id)) else 0


def answered(state: State, post: Post) -> bool:
    key = permalink(post.to if post.to and post.to.startswith("https://") else post.ref, True)
    at = seq_of(post.id)
    return bool(key) and any(
        a.source.startswith("https://") and permalink(a.source, True) == key and seq_of(a.id) > at
        for a in state.of(Ask)
    )


def armed(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    lane: str | None = None
    if event.kind == "post.published" and not getattr(before.subjects.get(event.subject), "ref", ""):
        if isinstance(post := after.subjects.get(event.subject), Post) and (s := after.subjects.get(post.about)):
            lane = None if isinstance(s, Decision) else lane_of(after, post.about)
    elif event.kind == "owner.said" and before is not after:
        base, key = permalink(event.subject), permalink(event.subject, True)
        if (ts := event.data.get("thread")) and (ch := event.data.get("channel")) and (base is None or key == base):
            key = f"{ch}/{str(ts).replace('.', '')}"
        if key and (event.data.get("thread") or (base is not None and key != base)):
            found = about(after, key)
            lanes = (ln for p in after.of(Post) if thread(p) == key and (ln := lane_of(after, p.about)))
            lane = (lane_of(after, found.id) if found else None) or next(lanes, None)
    if not lane or isinstance(cur := after.subjects.get(f"curate-{lane}"), Curation) and cur.open:
        return after, effects
    since = cur.since if isinstance(cur, Curation) else 0.0
    due = Curation(id=f"curate-{lane}", wait=Wait(deadline=event.at + AFTER_SECONDS), lane=lane, since=since)
    return after.put(due), effects


def wake(state: State, event: Event, cur: Curation) -> Result:
    posts = shown(state, cur.lane)
    keys = [thread(p) for p in posts]
    unanswered = [thread(p) for p in posts if not answered(state, p)]
    if not (threads := [k for k in dict.fromkeys(unanswered) if keys.count(k) > 1]):
        return state.put(replace(cur, wait=None, since=event.at)), []
    state = state.put(replace(cur, wait=Wait(deadline=event.at + LEASE)))
    return state, [Effect("judge", {"question": "curate", "about": cur.id, "thread": key}) for key in threads]


AFTER.append(armed)
WAKE[Curation] = wake


def picked(state: State, data: Mapping[str, Any], answers: Mapping[str, bool | str]) -> dict[str, Any]:
    return {pick: [id for id, got in answers.items() if got == pick] for pick in ("fold", "remove")}


@question("curate", picked)
def ask(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    cur, key = state[data["about"]], data["thread"]
    posts = [p for p in shown(state, cur.lane) if thread(p) == key]
    asked = [a for a in state.of(Ask) if a.source.startswith("https://")]
    words = {a.id: a.words for a in state.of(Ask) if permalink(a.source, True) == key}
    seen = {p.id: {"at": clock(state, p.at, "%a %-I:%M %p"), "post": flat(p.doc)} for p in posts}
    for p in posts:
        if (owner := owning(state, p.about)) in asked:
            seen[p.id]["answers"] = owner.id if owner.id in words else owner.words
        if (root := permalink(p.ref, True)) != key:
            under = [a.words for a in asked if a.source != p.ref and permalink(a.source, True) == root]
            seen[p.id] |= {"owner_replies_under_it": under} if under else {}
    refs, live = {r for p in posts for r in Doc.of(p.doc).refs}, [p for p in state.of(Post) if not p.gone]
    cards = {
        d.id: flat(d.doc)
        for d in state.live(Decision)
        if d.lane == cur.lane
        and (
            d.id in refs
            or (isinstance(a := state.subjects.get(d.ask), Ask) and permalink(a.source, True) == key)
            or any(p.about == d.id and key in (thread(p), permalink(p.ref, True)) for p in live)
        )
    }
    return {"posts": seen, "owner_words": words, "open_cards": cards}, {
        p.id: Pick(ASK.format(id=p.id), PICKS) for p in posts[:-1]
    }


@on("judge:curate")
def judged(state: State, event: Event) -> Result:
    cur = state[event.subject]
    state = state.put(replace(cur, wait=None, since=event.at))
    fold, remove = (
        tuple(id for id in event.data[pick] if not refused(state.subjects, cur.lane, {pick: [id]}))
        for pick in ("fold", "remove")
    )
    return tidy(state, event, fold, remove)
