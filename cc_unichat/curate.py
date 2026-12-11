from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any

from . import reduce
from .doc import Doc
from .hosts import PROFILES, seq
from .judge import Pick, Questions, question
from .model import WEB, Ask, Decision, Effect, Event, Post, State, Subject, Wait
from .reduce import AFTER, RULES, WAKE, Result, label, lane_of, on, owning, permalink, tidy
from .speak import flat
from .spend import clock

AFTER_SECONDS, LEASE = float(PROFILES["curate"]["after"]), float(PROFILES["curate"]["lease"])
ASK = (
    "`posts` went to the owner, a busy reader, in one Slack thread, oldest first, beside their own words there,"
    " `owner_words`; `open_cards` are the open decision cards waiting on them in this thread. The goal: the thread"
    " costs them the least to read, what still needs them stands out, nothing overwhelms them, and nothing they still"
    " need is lost. Fold duplicate acknowledgements, superseded updates, and posts that only restate a later post or"
    " an open card, so nothing is deleted. What should happen to `posts.{id}`?"
)
PICKS = {"keep": "Keep it as it is.", "fold": "Fold it."}


@dataclass(frozen=True, kw_only=True)
class Curation(Subject):
    lane: str


def thread(post: Post) -> str:
    return permalink(post.to if post.to and post.to.startswith("https://") else post.ref, True) or ""


def covers(posts: list[Post]) -> dict[str, str]:
    def later(i: int, p: Post) -> list[str]:
        return [q.id for q in posts[i + 1 :] if not q.folded and q.about == p.about and q.id != f"{p.id}.thread"]

    return {p.id: found[-1] for i, p in enumerate(posts[:-1]) if (found := later(i, p))}


def shown(state: State, lane: str, *, folded: bool = False) -> list[Post]:
    posts = (p for p in state.of(Post) if p.ref and not (p.gone or p.where.startswith(WEB)))
    kept = (p for p in posts if (folded or not p.folded) and lane_of(state, p.about) == lane)
    return sorted((p for p in kept if not isinstance(state.subjects.get(p.about), Decision)), key=lambda p: p.at)


def refused(subjects: Mapping[str, Subject], lane: str, data: Mapping[str, Any]) -> str | None:
    st, prune = State(subjects=subjects), set(data.get("prune", ()))
    if prune & {*data.get("fold", ()), *data.get("keep", ())}:
        return "cannot both prune and fold or keep the same post"
    for id in (*data.get("fold", ()), *data.get("keep", ()), *data.get("prune", ())):
        if isinstance(post := subjects.get(id), Decision):
            return f"{id} is a decision; its card keeps its card form"
        if not isinstance(post, Post) or (id not in prune and (post.gone or not post.ref)):
            return f"{id} is no post the owner can see"
        if isinstance(card := subjects.get(post.about), Decision):
            return f"{id} is the card for {card.id}, which keeps its card form"
        if lane_of(st, post.about) != lane:
            return f"{id} is not in {lane}"
        if id in prune and not post.gone:
            if not post.folded:
                return f"{id} is not a folded stub; only folded posts can be pruned"
            if reduce.has_replies(st, post):
                return f"{id} has replies; restore it with ccu curate {lane} --keep {id}"
    return None


RULES["curated"] = refused


@on("curated")
def curated(state: State, event: Event) -> Result:
    fold, prune = tuple(event.data.get("fold", ())), tuple(event.data.get("prune", ()))
    state, effects = reduce.sync_posts(
        state, event, [replace(state[i], folded=False, cover=None) for i in event.data.get("keep", ())]
    )
    for id in prune:
        if not (post := state[id]).gone:
            state, more = reduce.retract(state, event, replace(post, tries=1))
            effects += more
    if fold or prune or effects:
        posts = [
            replace(p, folded=p.folded or p.id in fold)
            for p in (shown(state, event.subject, folded=True) if fold else [])
        ]
        state, more = tidy(state, event, fold, covers(posts) or None)
        return state, [*effects, *more]
    return state.put(Curation(id=f"curate-{event.subject}", wait=Wait(deadline=event.at), lane=event.subject)), []


def armed(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    lane: str | None = None
    if event.kind == "post.published" and not getattr(before.subjects.get(event.subject), "ref", ""):
        post = after.subjects.get(event.subject)
        if isinstance(post, Post) and not post.folded and (s := after.subjects.get(post.about)):
            lane = None if isinstance(s, Decision) else lane_of(after, post.about)
    elif (
        event.kind == "owner.said"
        and event.data.get("thread")
        and isinstance(ask := after.subjects.get(f"ask-{event.seq}"), Ask)
    ):
        lane = ask.lane or lane_of(after, ask.about or "")
    if not lane or isinstance(cur := after.subjects.get(f"curate-{lane}"), Curation) and cur.open:
        return after, effects
    due = Curation(id=f"curate-{lane}", wait=Wait(deadline=event.at + AFTER_SECONDS), lane=lane)
    return after.put(due), effects


def wake(state: State, event: Event, cur: Curation) -> Result:
    posts = shown(state, cur.lane)
    keys = [thread(p) for p in posts]
    heard = {
        k: seq(a.id) for a in state.of(Ask) if a.source.startswith("https://") and (k := permalink(a.source, True))
    }
    unanswered = [k for p, k in zip(posts, keys) if seq(p.id) > heard.get(k, 0)]
    if not (threads := [k for k in dict.fromkeys(unanswered) if keys.count(k) > 1]):
        return state.put(replace(cur, wait=None)), []
    state = state.put(replace(cur, wait=Wait(deadline=event.at + LEASE)))
    return state, [Effect("judge", {"question": "curate", "about": cur.id, "thread": key}) for key in threads]


AFTER.append(armed)
WAKE[Curation] = wake


def picked(state: State, data: Mapping[str, Any], answers: Mapping[str, bool | str]) -> dict[str, Any]:
    fold = [id for id, got in answers.items() if got == "fold"]
    posts = [p for p in shown(state, state[data["about"]].lane) if thread(p) == data["thread"]]
    covered = covers([replace(p, folded=p.folded or p.id in fold) for p in posts])
    return {"fold": fold, "covers": {id: covered[id] for id in fold if id in covered}}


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
    here = {r for p in posts for r in Doc.of(p.doc).refs} | {
        p.about for p in state.of(Post) if not (p.gone or p.folded) and thread(p) == key
    }
    cards = {
        d.id: f"{label(state, d.doc)}: {flat(d.doc)}"
        for d in state.live(Decision)
        if d.lane == cur.lane
        and (d.id in here or ((a := owning(state, d.id)) is not None and permalink(a.source, True) == key))
    }
    covered = covers(posts)
    return {"posts": seen, "owner_words": words, "open_cards": cards}, {
        p.id: Pick(
            ASK.format(id=p.id),
            PICKS | ({"fold": f"Fold it as covered by `posts.{c}`."} if (c := covered.get(p.id)) else {}),
        )
        for p in posts[:-1]
    }


@on("judge:curate")
def judged(state: State, event: Event) -> Result:
    cur = state[event.subject]
    fold = tuple(id for id in event.data.get("fold", ()) if not refused(state.subjects, cur.lane, {"fold": [id]}))
    return tidy(state.put(replace(cur, wait=None)), event, fold, event.data.get("covers"))
