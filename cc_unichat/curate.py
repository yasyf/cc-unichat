from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any

from . import reduce
from .doc import Doc
from .hosts import PROFILES, seq
from .judge import Pick, Questions, question
from .model import WEB, Ask, Decision, Effect, Event, Post, State, Subject, Wait
from .reduce import AFTER, RULES, WAKE, Result, label, lane_of, on, owning, permalink, post_key, post_place, publish
from .speak import flat
from .spend import clock

AFTER_SECONDS, LEASE = float(PROFILES["curate"]["after"]), float(PROFILES["curate"]["lease"])
KEEP = "Keep it readable: no single later post here actually replaces it."
ASK = (
    "`posts` went to the owner in one Slack place (channel root or one thread), oldest first, beside `owner_words` and"
    " `open_cards`. Fold `posts.{id}` only if one specific later post in `posts` actually replaces or supersedes it"
    " (duplicate ack, superseded update on the same topic, or restatement), not merely a newer post on the same ask."
    " If uncertain or later posts cover different points, pick `keep`. What should happen to `posts.{id}`?"
)


@dataclass(frozen=True, kw_only=True)
class Curation(Subject):
    lane: str


def shown(state: State, lane: str, *, folded: bool = False) -> list[Post]:
    posts = (p for p in state.of(Post) if p.ref and not (p.gone or p.retiring or p.where.startswith(WEB)))
    kept = (p for p in posts if (folded or not p.folded) and lane_of(state, p.about) == lane)
    return sorted((p for p in kept if not isinstance(state.subjects.get(p.about), Decision)), key=post_key)


def refused(subjects: Mapping[str, Subject], lane: str, data: Mapping[str, Any]) -> str | None:
    st, prune, fold, keep = (
        State(subjects=subjects),
        set(data.get("prune", ())),
        set(data.get("fold", ())),
        set(data.get("keep", ())),
    )
    if prune & (fold | keep):
        return "cannot both prune and fold or keep the same post"
    drop = fold | prune
    subs = {k: (replace(v, folded=True) if k in drop and isinstance(v, Post) else v) for k, v in subjects.items()}
    after_drop = State(subjects=subs) if prune else st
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
            if not post.ref and post.open:
                return f"{id} is still being sent; wait for delivery before pruning"
            if reduce.has_replies(st, post):
                return f"{id} has replies; restore it with ccu curate {lane} --keep {id}"
            if reduce.thread_capable(post):
                return f"{id} is a thread-capable root post and cannot be safely deleted from Slack; keep it or correct it in place"
            if reduce.ref_reused(st, post) or reduce.is_live_cover(st, post):
                return f"{id} shares or covers a live post and cannot be pruned"
            if not reduce.cover_for(after_drop, post):
                return f"{id} has no delivered live replacement in the same place"
    return None


RULES["curated"] = refused


@on("curated")
def curated(state: State, event: Event) -> Result:
    d, effects = event.data, []
    fold, keep, prune = tuple(d.get("fold", ())), tuple(d.get("keep", ())), tuple(d.get("prune", ()))
    for id in keep:
        if (post := state[id]).folded or post.cover is not None or post.retiring:
            state, more = publish(state, event, replace(post, folded=False, cover=None, retiring=False, tries=1))
            effects += more
    for id in prune:
        if not (post := state[id]).gone and not post.retiring:
            state, more = reduce.retract(state, event, replace(post, tries=1))
            effects += more
    if fold or keep or prune:
        covers = {id: c for id in fold if (c := reduce.cover_for(state, state[id], event.data.get("covers")))}
        state, more = reduce.tidy(state, event, fold, covers or None)
        return state, [*effects, *more]
    return state.put(Curation(id=f"curate-{event.subject}", wait=Wait(deadline=event.at), lane=event.subject)), []


def armed(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    lane: str | None = None
    if event.kind == "post.published" and not getattr(before.subjects.get(event.subject), "ref", ""):
        p = after.subjects.get(event.subject)
        if isinstance(p, Post) and not p.folded and (s := after.subjects.get(p.about)):
            lane = None if isinstance(s, Decision) else lane_of(after, p.about)
    elif event.kind == "owner.said" and event.data.get("thread"):
        if isinstance(a := after.subjects.get(f"ask-{event.seq}"), Ask):
            lane = a.lane or lane_of(after, a.about or "")
    if not lane or isinstance(cur := after.subjects.get(f"curate-{lane}"), Curation) and cur.open:
        return after, effects
    return after.put(Curation(id=f"curate-{lane}", wait=Wait(deadline=event.at + AFTER_SECONDS), lane=lane)), effects


def wake(state: State, event: Event, cur: Curation) -> Result:
    posts = shown(state, cur.lane)
    keys = [post_place(p) for p in posts]
    heard = {k: seq(a.id) for a in state.of(Ask) if a.source[0:8] == "https://" and (k := permalink(a.source, True))}
    unanswered = [k for p, k in zip(posts, keys) if seq(p.id) > heard.get(k, 0)]
    if not (places := [k for k in dict.fromkeys(unanswered) if keys.count(k) > 1]):
        return state.put(replace(cur, wait=None)), []
    state = state.put(replace(cur, wait=Wait(deadline=event.at + LEASE)))
    return state, [Effect("judge", {"question": "curate", "about": cur.id, "thread": key}) for key in places]


AFTER.append(armed)
WAKE[Curation] = wake


def picked(state: State, data: Mapping[str, Any], answers: Mapping[str, bool | str]) -> dict[str, Any]:
    posts = {p.id: p for p in shown(state, state[data["about"]].lane) if post_place(p) == data["thread"]}
    raw = {id: g for id, g in answers.items() if id in posts and isinstance(g, str) and g in posts}
    covers = {}
    for id in (i for i in posts if i in raw):
        if c := reduce.valid_cover(state, posts[id], reduce.follow_cover(state, id, raw[id], raw)):
            covers[id] = c
    return {"fold": list(covers), "covers": covers}


@question("curate", picked)
def ask(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    cur, key = state[data["about"]], data["thread"]
    posts = [p for p in shown(state, cur.lane) if post_place(p) == key]
    asked = [a for a in state.of(Ask) if a.source.startswith("https://")]
    tkey, owned = None if key.startswith("root:") else key, {o.id for p in posts if (o := owning(state, p.about))}
    words = {a.id: a.words for a in asked if (permalink(a.source, True) == tkey if tkey else a.id in owned)}
    seen = {p.id: {"at": clock(state, p.at, "%a %-I:%M %p"), "post": flat(p.doc)} for p in posts}
    for p in posts:
        if (owner := owning(state, p.about)) in asked:
            seen[p.id]["answers"] = owner.id if owner.id in words else owner.words
        if (root := permalink(p.ref, True)) != tkey:
            under = [a.words for a in asked if a.source != p.ref and permalink(a.source, True) == root]
            seen[p.id] |= {"owner_replies_under_it": under} if under else {}
    here = {r for p in posts for r in Doc.of(p.doc).refs}
    here |= {p.about for p in state.of(Post) if not (p.gone or p.folded) and post_place(p) == key}
    cards = {
        d.id: f"{label(state, d.doc)}: {flat(d.doc)}"
        for d in state.live(Decision)
        if d.lane == cur.lane
        and (d.id in here or (tkey and (a := owning(state, d.id)) is not None and permalink(a.source, True) == tkey))
    }
    qs = {}
    for i, p in enumerate(posts[:-1]):
        if later := [q for q in posts[i + 1 :] if reduce.valid_cover(state, p, q.id)]:
            opts = {"keep": KEEP} | {q.id: f"Fold it as replaced by `posts.{q.id}`." for q in later}
            qs[p.id] = Pick(ASK.format(id=p.id), opts)
    return {"posts": seen, "owner_words": words, "open_cards": cards}, qs


@on("judge:curate")
def judged(state: State, event: Event) -> Result:
    cur = state[event.subject]
    fold = tuple(id for id in event.data.get("fold", ()) if not refused(state.subjects, cur.lane, {"fold": [id]}))
    return reduce.tidy(state.put(replace(cur, wait=None)), event, fold, event.data.get("covers"))
