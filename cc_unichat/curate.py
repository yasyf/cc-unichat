from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any

from . import pages, reduce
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
    posts = (p for p in state.of(Post) if p.ref and not (p.gone or p.where.startswith(WEB)))
    kept = (p for p in posts if (folded or not p.folded) and lane_of(state, p.about) == lane)
    return sorted((p for p in kept if not isinstance(state.subjects.get(p.about), Decision)), key=post_key)


def fold_blocked(subjects: Mapping[str, Subject], post: Post, folding: tuple[str, ...] = ()) -> str | None:
    if reduce.root_blocked(subjects, post, folding):
        return f"{post.id} is a thread root whose only covering post is in its own thread"
    refs = (*Doc.of(post.doc).refs, *([a.about] if isinstance(a := subjects.get(post.about), pages.Page) else ()))
    cid = next((t for t in refs if isinstance(d := subjects.get(t), Decision) and d.open), None)
    return f"{post.id} carries open decision {cid}'s buttons" if cid else None


def picks(state: State, posts: list[Post]) -> Questions:
    return {
        p.id: Pick(ASK.format(id=p.id), {"keep": KEEP} | {q.id: f"Fold it as replaced by `posts.{q.id}`." for q in ls})
        for i, p in enumerate(posts[:-1])
        if not (p.kept or fold_blocked(state.subjects, p))
        and (ls := [q for q in posts[i + 1 :] if reduce.valid_cover(state, p, q.id)])
    }


def known_cover(state: State, post: Post, explicit: Mapping[str, str] | None = None) -> str | None:
    if explicit and post.id in explicit:
        return reduce.valid_cover(state, post, explicit[post.id])
    sup = sorted((p for p in state.of(Post) if p.supersedes == post.id and not p.gone), key=post_key, reverse=True)
    for c in (*(p.id for p in sup), post.cover):
        if found := reduce.valid_cover(state, post, reduce.follow_cover(state, post.id, c)):
            return found
    return None


def refused(subjects: Mapping[str, Subject], lane: str, data: Mapping[str, Any]) -> str | None:
    fold = tuple(data.get("fold", ()))
    for id in (*fold, *data.get("keep", ())):
        if isinstance(post := subjects.get(id), Decision):
            return f"{id} is a decision; its card keeps its card form"
        if not isinstance(post, Post) or post.gone or not post.ref:
            return f"{id} is no post the owner can see"
        if isinstance(card := subjects.get(post.about), Decision):
            return f"{id} is the card for {card.id}, which keeps its card form"
        if lane_of(State(subjects=subjects), post.about) != lane:
            return f"{id} is not in {lane}"
        if id in fold and (why := fold_blocked(subjects, post, fold)):
            return why
    return None


RULES["curated"] = refused


@on("curated")
def curated(state: State, event: Event) -> Result:
    fold, keep, effects = tuple(event.data.get("fold", ())), tuple(event.data.get("keep", ())), []
    for id in keep:
        kept = replace(post := state[id], folded=False, cover=None, kept=True)
        state, more = publish(state, event, kept) if post.folded or post.cover is not None else (state.put(kept), [])
        effects += more
    if fold or keep:
        covers = {id: c for id in fold if (c := known_cover(state, state[id], event.data.get("covers")))}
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
    heard = {k: seq(a.id) for a in state.of(Ask) if a.source[:8] == "https://" and (k := permalink(a.source, True))}
    unanswered = dict.fromkeys(k for p in posts if seq(p.id) > heard.get(k := post_place(p), 0))
    if not (places := [k for k in unanswered if picks(state, [p for p in posts if post_place(p) == k])]):
        return state.put(replace(cur, wait=None)), []
    state = state.put(replace(cur, wait=Wait(deadline=event.at + LEASE)))
    return state, [Effect("judge", {"question": "curate", "about": cur.id, "thread": key}) for key in places]


AFTER.append(armed)
WAKE[Curation] = wake


def picked(state: State, data: Mapping[str, Any], answers: Mapping[str, bool | str]) -> dict[str, Any]:
    posts = {p.id: p for p in shown(state, state[data["about"]].lane) if post_place(p) == data["thread"]}
    ok = {i for i, p in posts.items() if not (p.kept or fold_blocked(state.subjects, p))}
    raw = {i: g for i, g in answers.items() if i in ok and isinstance(g, str) and g in posts}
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
    return {"posts": seen, "owner_words": words, "open_cards": cards}, picks(state, posts)


@on("judge:curate")
def judged(state: State, event: Event) -> Result:
    cur, s = state[event.subject], state.subjects
    fold = tuple(i for i in event.data.get("fold", ()) if not (refused(s, cur.lane, {"fold": [i]}) or state[i].kept))
    return reduce.tidy(state.put(replace(cur, wait=None)), event, fold, event.data.get("covers"))
