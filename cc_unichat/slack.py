from __future__ import annotations

import hashlib
import json
import re
import tempfile
import tomllib
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from . import changes, intake, pages, picture, prcard, reduce
from .doc import MARKDOWN_LINK, REF, Block, Change, Doc, DocError, Options, Status, Story, Table, Text, Visual
from .effects import HOME, Outcome, Refused, executor
from .model import Decision, Effect, Event, Post, State, Subject
from .reduce import AFTER, Result, active_card, lane_of, owning, publish, undo_until

ACTION, CARD_ACTION, SECTION_CHARS, GONE, TICK = "ccu", "cc-slack-card:", 3000, "message_not_found", "white_check_mark"
INFO, NEEDS = "ℹ️", "🙋"
TRANSPORT_VERBS = {"send", "reply", "edit", "react", "status", "channel-create", "hear"}
MARKS = {"working": "🚧", "waiting": "⏳", "blocked": "⛔", "failed": "❌", "done": "✅"}
LANDED = {"MERGED": "🟣 Merged", "CLOSED": "⚪ Closed without merging", "OPEN": "Open"}
TAPPED = {"Merge": "Approved", "Hold": "Held"}
TAPPED |= {"Merge past the queue": "Approved past the queue", "Keep it in the queue": "Kept in the queue"}
WIRE_LIMIT, WIRE_HASH, WIRE_SAFE = 50, "_h", re.compile(r"[^A-Za-z0-9.-]")
REFUSALS = ("channel_not_found", "not_in_channel", "is_archived", "user_not_found", "invalid_blocks", "msg_too_long")
PR = re.compile(r"https://github\.com/[^/\s]+/([^/\s]+)/pull/(\d+)")
TOKEN = re.compile(
    r"(?P<fence>```.*?```)|(?P<code>`[^`\n]+`)"
    r"|\{(?P<target>[^{}|\s]+)\|(?P<words>[^{}]+)\}"
    r"|\[(?P<label>[^\]\n]+)\]\((?P<href>[^)\s]+)\)"
    r"|(?P<url>https?://[^\s<>()|]+)",
    re.DOTALL,
)
HEADING, BULLET = re.compile(r"^#{1,6}[ \t]+(.+?)[ \t#]*$", re.M), re.compile(r"^([ \t]*)[-*+][ \t]+", re.M)
LEAD_HEAD, BLOCK_START = re.compile(r"^([ \t]*#{1,6}[ \t]+)"), re.compile(r"^[ \t]*(?:[-*+] |\d+\. |> |```)")
MARK = re.compile(r"^(?:(?:ℹ️?|🙋[\U0001f3fb-\U0001f3ff]?(?:\u200d[♂♀]\ufe0f?)?)[ \t]*)+")
BOLD, MASK = re.compile(r"\*\*(.+?)\*\*|__(.+?)__"), re.compile(r"\x00(\d+)\x00")
SBOLD = re.compile(r"(?<![*\w])\*([^\s*](?:[^*\n]*?[^\s*])?)\*(?![*\w])")
STRIKE = re.compile(r"(?<![~\w])~([^\s~](?:[^~\n]*?[^\s~])?)~(?![~\w])")
LINK_ITEM = r"(?:\{[^{}|\s]+\|[^{}]+\}|\[[^\]\n]+\]\([^)\s]+\)|https?://[^\s<>()|]+)"
FOOTER = re.compile(
    rf"^(?:(?:\*{{1,2}})?(?:sources?|links?|refs?)(?::(?:\*{{1,2}})?|(?:\*{{1,2}})?:)[ \t]*)?"
    rf"{LINK_ITEM}(?:[ \t]*[·|•,;—–/-]?[ \t]+{LINK_ITEM})*[ \t]*$",
    re.IGNORECASE,
)

Run = Callable[..., Awaitable[Mapping[str, Any]]]


class SlackError(Exception): ...


class SlackRefused(SlackError, Refused): ...


@dataclass(frozen=True)
class View:
    decision: str | None = None
    answer: str | None = None
    links: Mapping[str, str] = field(default_factory=dict)
    changes: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    cards: Mapping[str, Sequence[Mapping[str, Any]]] = field(default_factory=dict)
    pictures: Mapping[Visual, Path] = field(default_factory=dict)
    question: str = ""
    needs: tuple[tuple[str, str], ...] = ()
    asked: frozenset[str] = frozenset()
    waiting: Mapping[str, tuple[str, Options]] = field(default_factory=dict)
    page: tuple[str, str] | None = None
    answered_at: float | None = None
    closed: str | None = None
    closed_at: float | None = None
    undo: bool = True
    status: bool = True


@dataclass(frozen=True)
class Drawn:
    text: str
    blocks: list[dict[str, Any]]
    undrawn: tuple[str, ...] = ()

    @property
    def digest(self) -> str:
        base = hashlib.sha256(json.dumps([self.text, self.blocks], sort_keys=True).encode()).hexdigest()[:16]
        els = (e for b in self.blocks if b.get("type") == "actions" for e in b.get("elements", ()))
        return f"{base}:undo" if any(e.get("action_id", "").endswith(":undo") for e in els) else base


@dataclass(frozen=True)
class Slack:
    """The Slack channel: draws a Post's Doc as Block Kit and sends it through the cc-slack CLI."""

    run: Run
    pictures: Path

    async def publish(self, post: Post, state: State, force: bool = False) -> Outcome:
        drawn = await self.draw(post, state)
        tag = f"{reduce.digest(post.doc)}/{drawn.digest}"
        body = ["--text", drawn.text, "--blocks", json.dumps(drawn.blocks)]
        extra = {"undrawn": list(drawn.undrawn)} if drawn.undrawn else {}
        if post.ref:
            if force or drawn.digest != (post.drawn or "").rpartition("/")[2]:
                await self.run("edit", "--url", post.ref, *body)
            return "post.published", post.id, {"ref": post.ref, "drawn": tag} | extra
        if lane := lane_of(state, post.about):
            body += ["--sender", f"claude · {pages.lane_name(state, lane)}"]
        sent = await self.run(*target(post), *body, "--request-key", f"{int(post.at * 1000)}-{wire(post.id)}")
        return "post.published", post.id, {"ref": sent["permalink"], "drawn": tag} | extra

    async def draw(self, post: Post, state: State) -> Drawn:
        doc, about = Doc.of(post.doc), state[post.about]
        dec = about if isinstance(about, Decision) and doc.options else None
        answer = pages.answer_label(dec) if dec and dec.answer is not None else None
        decision, closed = (dec.id, dec.closed) if dec else (None, None)
        rendered = {b.change: asdict(state[b.change]) for b in doc.blocks if isinstance(b, Change)}
        cards = {
            id: await self.card(prcard.card(c, wire(decision) if decision else "", doc.options))
            for id, c in rendered.items()
            if answer is None and closed is None and not all(pr["state"] in ("MERGED", "CLOSED") for pr in c["prs"])
        }
        pictures, undrawn = {}, []
        for b in (v for v in doc.blocks if isinstance(v, Visual)):
            try:
                pictures[b] = await picture.draw(b.visual, b.source, self.pictures)
            except picture.PictureError as error:
                undrawn.append(str(error))
        asked = frozenset(t for t in doc.refs if isinstance(state.subjects.get(t), Decision))
        lines = any(isinstance(b, Text) and (m := REF.fullmatch(b.text.strip())) and m[1] in asked for b in doc.blocks)
        open = {t: w for text in doc.texts for t, w in REF.findall(text) if t in asked and state[t].open}
        needs = tuple(open.items()) if post.needs or lines else ()
        paged = about.about if isinstance(about, pages.Page) else None
        named = [*open, *([paged] if isinstance(state.subjects.get(paged), Decision) and state[paged].open else [])]
        ws = ((t, Doc.of(state[t].doc).options) for t in dict.fromkeys(named) if t != post.about)
        waiting = {t: (state[t].doc.get("title", ""), o) for t, o in ws if o}
        pgs = ((id, pages.url(id)) for id in (post.about, *doc.refs) if isinstance(state.subjects.get(id), pages.Page))
        page, ask = next(pgs, None), owning(state, paged or post.about)
        view = View(decision, answer, links(doc, state), rendered, cards, pictures, "", needs, asked, waiting, page)
        view = replace(view, status=not post.folded and (ask is None or ask.open))
        if dec is not None:
            ts, seen = closed_refs(dec, state) if closed is not None else [], frozenset({dec.id})
            if isinstance(dec, changes.Approval) and closed is not None and ts and not REF.search(closed):
                closed = f"{{{ts[0]}|{closed}}}"
            ext = {t: u for t in ts if (u := next((r for x in trail(t, state, seen) if (r := resolved(x, state))), ""))}
            at, can = (dec.answered_at, dec.closed_at), undo_until(state, dec.id) is not None
            view = replace(view, links=view.links | ext, answered_at=at[0], closed=closed, closed_at=at[1], undo=can)
        drawn = replace(layout(doc, view), undrawn=tuple(undrawn))
        cover = resolved(cid, state) if (cid := reduce.valid_cover(state, post, post.cover)) else None
        return folded(drawn, cover or None) if post.folded else drawn

    async def card(self, card: Mapping[str, Any]) -> Sequence[Mapping[str, Any]]:
        with tempfile.NamedTemporaryFile("w", suffix=".json") as file:
            json.dump(card, file)
            file.flush()
            return (await self.run("card", "render", "--card", file.name))["blocks"]


async def cc_slack(*args: str) -> Mapping[str, Any]:
    via = ("transport",) if args[0] in TRANSPORT_VERBS else ()
    code, said = await changes.spawned("cc-slack", *via, *args)
    if code:
        why = said.strip() or f"cc-slack {args[0]} exited {code}"
        raise (SlackRefused if any(tag in why for tag in REFUSALS) else SlackError)(why)
    return json.loads(said)


@executor("publish")
async def published(id: str, effect: Effect, state: State) -> Outcome:
    post, force = state[effect.data["post"]], effect.data.get("force", False)
    return await Slack(cc_slack, picture.PICTURES).publish(post, state, force)


@executor("channel.create")
async def channel_created(id: str, effect: Effect, state: State) -> Outcome:
    owner = tomllib.loads((HOME / "config.toml").read_text())["owner"]
    made = await cc_slack("channel-create", "--name", f"ccu-{effect.data['lane']}", "--private", "--user", owner)
    return "lane.configured", effect.data["lane"], {"channel": made["channel"]}


@executor("react")
async def reacted(id: str, effect: Effect, state: State) -> Outcome:
    removes = ["--remove"] if effect.data.get("remove") else []
    try:
        await cc_slack("react", "--url", effect.data["ref"], "--name", effect.data["emoji"], *removes)
    except SlackError as error:
        if GONE not in str(error):
            raise
    return "reacted", effect.data["ref"], {"emoji": effect.data["emoji"]}


@executor("hear")
async def hear(id: str, effect: Effect, state: State) -> Outcome:
    cs = sorted({*effect.data["channels"], *(c for r in changes.REPOS.values() for c in r.config.get("hear", ()))})
    await cc_slack("hear", *(arg for channel in cs for arg in ("--channel", channel)))
    return "transport.heard", intake.TRANSPORT, {"channels": cs}


def doc_refs(raw: Mapping[str, Any]) -> tuple[str, ...]:
    try:
        return tuple(dict.fromkeys(Doc.of(raw).refs))
    except DocError:
        return ()


def touched(before: State, after: State) -> Iterable[str]:
    if before.subjects is after.subjects:
        return ()
    if (ids := after.changed(before)) is not None:
        return ids
    bget = before.subjects.get
    return [k for k, s in after.subjects.items() if s is not bget(k)]


def live_post(s: Subject | None) -> bool:
    return isinstance(s, Post) and bool(s.ref) and not (s.gone or s.draft or s.folded)


def edge(table: dict[str, dict[str, None]], key: str, value: str, add: bool) -> None:
    if add:
        table.setdefault(key, {})[value] = None
    elif (bucket := table.get(key)) is not None:
        bucket.pop(value, None)
        if not bucket:
            table.pop(key, None)


class StateIndex:
    def __init__(self) -> None:
        self.base: State | None = None
        self.at: State | None = None
        self.dirty: set[str] = set()

    def _update(self, id: str, prev: Subject | None, cur: Subject | None, state: State) -> None: ...
    def _reset(self, state: State) -> None: ...

    def _apply(self, keys: Iterable[str], old: Mapping[str, Subject], target: State) -> None:
        new = target.subjects
        for k in keys:
            if (prev := old.get(k)) is not (cur := new.get(k)):
                self._update(k, prev, cur, target)

    def _step(self, target: State) -> bool:
        if (at := self.at) is None:
            return False
        if target.subjects is at.subjects:
            return True
        if (base := self.base) is not None and target.subjects is base.subjects:
            self._apply(self.dirty, at.subjects, target)
            self.base, self.at, self.dirty = target, target, set()
        elif (step := target.changed(at)) is not None:
            self._apply(step, at.subjects, target)
            self.base, self.at, self.dirty = at, target, set(step)
        elif base is not None and (step := target.changed(base)) is not None:
            self._apply(self.dirty | step.keys(), at.subjects, target)
            self.at, self.dirty = target, set(step)
        else:
            return False
        return True

    def rebuild(self, before: State, after: State) -> None:
        self._reset(after)
        step = None if after.subjects is before.subjects else after.changed(before)
        self.base = before if after.subjects is before.subjects or step is not None else after
        self.at, self.dirty = after, set(step) if step is not None else set()

    def sync(self, before: State, after: State) -> None:
        if self._step(after):
            if after.subjects is before.subjects:
                self.base, self.dirty = before, set()
            return
        if self._step(before):
            self.base, self.dirty = before, set()
            if self._step(after):
                return
        self.rebuild(before, after)

    def put(self, after: State, ids: Iterable[str]) -> None:
        if self.at is not None:
            keys = set(ids)
            self._apply(keys, self.at.subjects, after)
            self.at = after
            self.dirty.update(keys)


class NoticeIndex(StateIndex):
    def __init__(self) -> None:
        super().__init__()
        self.covered: dict[str, dict[str, None]] = {}
        self.by_about: dict[str, dict[str, None]] = {}
        self.by_ref: dict[str, dict[str, None]] = {}
        self.post_refs: dict[str, tuple[str, ...]] = {}
        self.pages_by_about: dict[str, dict[str, None]] = {}
        self.closed_by_target: dict[str, dict[str, None]] = {}
        self.closed_of: dict[str, tuple[str, ...]] = {}
        self.fallbacks: dict[str, dict[str, None]] = {}

    def _set_closed(self, id: str, dec: Subject | None, state: State) -> None:
        for t in self.closed_of.pop(id, ()):
            edge(self.closed_by_target, t, id, False)
        if isinstance(dec, Decision) and dec.closed is not None:
            if ts := tuple(dict.fromkeys(closed_refs(dec, state))):
                self.closed_of[id] = ts
                for t in ts:
                    edge(self.closed_by_target, t, id, True)

    def _post(self, id: str, post: Post, add: bool, refs: bool) -> None:
        if post.folded and post.cover and not post.gone:
            edge(self.covered, post.cover, id, add)
        if post.ref and not (post.gone or post.draft):
            edge(self.by_about, post.about, id, add)
        if not refs:
            return
        if not add:
            for t in self.post_refs.pop(id, ()):
                edge(self.by_ref, t, id, False)
        elif live_post(post) and (found := doc_refs(post.doc)):
            self.post_refs[id] = found
            for t in found:
                edge(self.by_ref, t, id, True)

    def _update(self, id: str, prev: Subject | None, cur: Subject | None, state: State) -> None:
        same = isinstance(prev, Post) and isinstance(cur, Post) and live_post(prev) and live_post(cur)
        same = same and cur.doc is prev.doc
        if isinstance(prev, Post):
            self._post(id, prev, False, not same)
        elif isinstance(prev, pages.Page):
            edge(self.pages_by_about, prev.about, id, False)
        elif isinstance(prev, Decision):
            if isinstance(prev, changes.Approval) and prev.closed is not None:
                edge(self.fallbacks, prev.change, id, False)
            self._set_closed(id, None, state)
        if isinstance(cur, Post):
            self._post(id, cur, True, not same)
        elif isinstance(cur, pages.Page):
            edge(self.pages_by_about, cur.about, id, True)
        elif isinstance(cur, Decision) and cur.closed is not None:
            if isinstance(cur, changes.Approval) and not any(t != id for t, _ in REF.findall(cur.closed)):
                edge(self.fallbacks, cur.change, id, True)
            self._set_closed(id, cur, state)
        elif isinstance(prev, changes.Change) or isinstance(cur, changes.Change):
            if not (
                isinstance(prev, changes.Change) and isinstance(cur, changes.Change) and prev.approval == cur.approval
            ):
                for aid in list(self.fallbacks.get(id, ())):
                    self._set_closed(aid, state.subjects.get(aid), state)

    def _reset(self, state: State) -> None:
        for table in (
            self.covered, self.by_about, self.by_ref, self.post_refs,
            self.pages_by_about, self.closed_by_target, self.closed_of, self.fallbacks,
        ):
            table.clear()
        for s in state.subjects.values():
            if isinstance(s, Post | Decision | pages.Page):
                self._update(s.id, None, s, state)


SLACK_INDEX = NoticeIndex()


def marked(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    SLACK_INDEX.sync(before, after)
    if not (ids := touched(before, after)):
        return after, effects
    was, subs, moved, hits = before.subjects, after.subjects, {}, {}
    for i in ids:
        if (s := subs.get(i)) is None or s is (b := was.get(i)):
            continue
        if isinstance(s, Decision) and isinstance(b, Decision):
            if b.open != s.open:
                moved[i] = None
            if s.closed is not None and b.closed != s.closed:
                hits[i] = None
        elif isinstance(s, Post) and s.ref and not (s.gone or s.folded):
            if not isinstance(b, Post) or not b.ref or b.folded:
                hits[s.id] = hits[s.about] = None
    if not (moved or hits):
        return after, effects
    already = {e.data["post"] for e in effects if e.kind == "publish"}
    stale, queue, seen = {}, list(hits), set(hits)
    while queue:
        for dec_id in SLACK_INDEX.closed_by_target.get(queue.pop(), ()):
            if dec_id not in seen:
                seen.add(dec_id)
                stale[dec_id] = None
                queue.append(dec_id)
    about, refs, pgs = SLACK_INDEX.by_about, SLACK_INDEX.by_ref, SLACK_INDEX.pages_by_about
    cand = {
        pid: None
        for pid in (
            *(p for d in stale for p in about.get(d, ())),
            *(p for d in moved for p in refs.get(d, ())),
            *(p for d in moved for g in pgs.get(d, ()) for p in about.get(g, ())),
        )
        if pid not in already
    }
    updated: list[str] = []
    for pid in cand:
        post, is_stale = after[pid], after[pid].about in stale
        if is_stale or (not post.folded and post.about not in moved):
            after, more = publish(after, event, replace(post, tries=1, returned=()) if is_stale else post)
            effects = [*effects, *more]
            updated.append(pid)
    if updated:
        SLACK_INDEX.put(after, updated)
    return after, effects


def tapped(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    tap = event.kind in ("decision.answered", "decision.undone") and "frame" in event.data
    if not tap or before.subjects.get(event.subject) is after.subjects.get(event.subject):
        return after, effects
    mark = {"ref": event.data["ref"], "emoji": TICK} | ({"remove": True} if event.kind == "decision.undone" else {})
    return after, [*effects, Effect("react", mark)]


def uncovered(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    SLACK_INDEX.sync(before, after)
    if not (ids := touched(before, after)):
        return after, effects
    was, subs, fail, hid = before.subjects, after.subjects, event.kind in ("effect.failed", "deadline.fired"), []
    for i in ids:
        if isinstance(p := subs.get(i), Post) and isinstance(b := was.get(i), Post):
            if p.folded > b.folded or p.gone > b.gone or (fail and not p.ref and b.open > p.open):
                hid.append(i)
    already = {e.data["post"] for e in effects if e.kind == "publish"}
    affected = [after[pid] for c in hid for pid in SLACK_INDEX.covered.get(c, ())]
    for post in affected:
        nxt = reduce.follow_cover(after, post.id, after[post.cover].cover if after[post.cover].folded else None)
        live = reduce.valid_cover(after, post, nxt, pending=True)
        after = after.put(post := replace(post, folded=bool(live), cover=live))
        if post.ref and post.id not in already and (not post.folded or after[post.cover].ref):
            after, more = publish(after, event, post)
            effects = [*effects, *more]
    if affected:
        SLACK_INDEX.put(after, (p.id for p in affected))
    return after, effects


AFTER.extend([uncovered, marked, tapped])


def wire(id: str) -> str:
    encoded = WIRE_SAFE.sub(lambda m: "".join(f"_{b:02x}" for b in m[0].encode()), id)
    return encoded if len(encoded) <= WIRE_LIMIT else f"{WIRE_HASH}{hashlib.sha256(id.encode()).hexdigest()[:16]}"


def tagged(decision: str, wired: str, plain: str) -> str:
    return json.dumps({"id": decision, "label": plain}) if wired.startswith(WIRE_HASH) else plain


def target(post: Post) -> list[str]:
    if not isinstance(to := post.to, str):
        return ["send", "--channel", post.channel]
    if to.startswith("https://"):
        return ["reply", "--url", to, *(["--broadcast"] if post.broadcast else [])]
    return ["send", "--user", to]


def links(doc: Doc, state: State) -> dict[str, str]:
    return {t: u for t in doc.refs if (u := resolved(t, state))}


def closed_refs(dec: Decision, state: State) -> list[str]:
    ch = state.subjects.get(dec.change) if isinstance(dec, changes.Approval) and dec.closed is not None else None
    fallback = [ch.approval] if isinstance(ch, changes.Change) and ch.approval and ch.approval != dec.id else []
    return [t for t, _ in REF.findall(dec.closed or "") if t != dec.id] or fallback


def trail(target: str, state: State, seen: frozenset[str] = frozenset()) -> list[str]:
    sub = None if target in seen else state.subjects.get(target)
    nxt = closed_refs(sub, state) if isinstance(sub, Decision) and sub.closed is not None else ()
    return [] if target in seen else [*(x for n in nxt for x in trail(n, state, seen | {target})), target]


def resolved(target: str, state: State) -> str:
    match state.subjects.get(target):
        case Decision() as dec:
            return card.ref if (card := active_card(state.subjects, dec)) else ""
        case Post(ref=str(ref), gone=False):
            return ref
        case pages.Page(id=id):
            return pages.url(id)
    return ""


def when(at: float | None) -> str:
    fb = datetime.fromtimestamp(at, UTC).strftime("%b %-d %H:%M UTC") if at is not None else ""
    return f" · <!date^{int(at)}^{{date_short_pretty}} {{time}}|{fb}>" if at is not None else ""


def badge(text: str, mark: str = "") -> str:
    rest = MARK.sub("", text.lstrip(" \t"))
    return (f"{mark} {rest}" if rest else mark) if mark else (rest.strip() or text)


def led(body: list[dict[str, Any]], mark: str, fallback: str) -> list[dict[str, Any]]:
    match body:
        case [{"type": "markdown", "text": t} as b, *rest] if m := LEAD_HEAD.match(t):
            return [b | {"text": f"{m[1]}{badge(t[m.end() :], mark)}"}, *rest]
        case [{"type": "markdown", "text": t} as b, *rest] if not BLOCK_START.match(t):
            return [b | {"text": badge(t, mark)}, *rest]
        case [{"type": "section", "text": t} as b, *rest]:
            return [b | {"text": t | {"text": badge(t["text"], mark)}}, *rest]
    return [context(badge(escape(fallback), mark))] if not body else [context(mark), *body]


def layout(doc: Doc, view: View) -> Drawn:
    picked = escape(TAPPED.get(view.answer, view.answer)) if view.answer is not None else None
    ans = [context(f"✅ *{picked}*{when(view.answered_at)}")] if picked is not None else []
    out = [] if (c := view.closed) is None else [context(f"Withdrawn: {mrkdwn(c, view.links)}{when(view.closed_at)}")]
    if change := next((b for b in doc.blocks if isinstance(b, Change)), None):
        c, card = view.changes[change.change], view.cards.get(change.change)
        title = badge(doc.title or prcard.card(c, "", None)["title"])
        marks = [d for b in doc.blocks if isinstance(b, Status) and not (ans or out) for d in blocks(b, view)]
        if card is not None:
            mark = NEEDS if (owner := view.decision if doc.options else None) else INFO
            body = rebind(card, owner, c["head"], doc.options.reason if doc.options else "", view.links)
            if body and body[0].get("type") == "header":
                body[0] = header(badge(body[0]["text"]["text"], mark))
            return Drawn(badge(title, mark), [*body, *marks])
        is_landed = all(pr["state"] in ("MERGED", "CLOSED") for pr in c["prs"])
        if out and not is_landed:
            return Drawn(title, [header(title), *ans, *out, *marks])
        done = f"{picked}{when(view.answered_at)}" if view.answer else ""
        rows = [(pr, done if pr["state"] == "OPEN" and done else LANDED[pr["state"]]) for pr in c["prs"]]
        lines = [f"{link(pr['url'], prcard.plain_title(pr['title']))} · {lbl}" for pr, lbl in rows]
        again = [undo(view.decision)] if view.answer and view.decision and view.undo and not is_landed else []
        return Drawn(title, [header(title), *sections("\n".join(lines)), *again, *marks])
    raw = MARKDOWN_LINK.sub(r"\1", REF.sub(r"\2", next(t for t in doc.texts if t.strip()))) if not doc.title else ""
    text = badge(doc.title or next(ln for ln in HEADING.sub(r"\1", BOLD.sub(r"\1\2", raw)).splitlines() if ln.strip()))
    if doc.options and view.decision and (ans or out):
        again = [undo(view.decision)] if ans and view.undo and not out else []
        return Drawn(text, [*([header(badge(doc.title))] if doc.title else []), *ans, *out, *again])
    mark = NEEDS if (doc.options and view.decision) or view.needs or view.waiting else INFO
    head, view = ([header(badge(doc.title, mark))] if doc.title else []), replace(view, question=text)
    lead = " · ".join(link(view.links.get(t, ""), w) for t, w in view.needs)
    body = [*head, *([context(f"{'' if head else f'{NEEDS} '}*Needs you:* {lead}")] if view.needs else [])]
    raw_b = (b for b in doc.blocks if view.status or not isinstance(b, Status))
    shown = [
        b for b in raw_b if not (isinstance(b, Text) and (m := REF.fullmatch(b.text.strip())) and m[1] in view.asked)
    ]
    for i, b in enumerate(shown):
        body.extend(blocks(b, view, i == len(shown) - 1 and bool(body)))
    body = body if head or view.needs else led(body, mark, text)
    pg = [button("Open page", f"{ACTION}:open:{wire(view.page[0])}") | {"url": view.page[1]}] if view.page else []
    asks = [
        {"type": "actions", "elements": [*tapped(options, id), other(options, id, replace(view, question=q))]}
        for id, (q, options) in view.waiting.items()
    ]
    return Drawn(badge(text, mark), [*body, *([{"type": "actions", "elements": pg}] if pg else []), *asks])


def pack(items: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    packed: list[dict[str, Any]] = []
    for item in items:
        prev = packed[-1] if packed else None
        if prev and prev["type"] == item["type"] == "section" and "accessory" not in prev and "accessory" not in item:
            if len(joined := f"{prev['text']['text']}\n\n{item['text']['text']}") <= SECTION_CHARS:
                packed[-1] = prev | {"text": prev["text"] | {"text": joined}}
                continue
        packed.append(item)
    return packed


def folded(drawn: Drawn, cover: str | None = None) -> Drawn:
    kept = [
        {k: v for k, v in item.items() if k != "accessory"}
        for b in drawn.blocks
        if b["type"] not in ("header", "actions")
        for item in (sections(mrkdwn(b["text"], {})) if b["type"] == "markdown" else [b])
    ]
    kept = pack(kept) if len(kept) > 10 else kept
    link_el = {"type": "link", "url": cover, "text": "a later post covers it"}
    head = [{"type": "text", "text": "Folded: "}, link_el] if cover else [{"type": "text", "text": "Folded"}]
    t = badge(drawn.text)[:150]
    if not kept or len(kept) > 10:
        lead = [{"type": "text", "text": t, "style": {"bold": True}}, {"type": "text", "text": " — "}]
        return replace(drawn, text=t, blocks=[rt([*lead, *head])])
    fold = {"type": "container", "title": {"type": "plain_text", "text": t, "emoji": True}, "is_collapsible": True}
    return replace(drawn, text=t, blocks=[rt(head), fold | {"default_collapsed": True, "child_blocks": kept}])


def blocks(block: Block, view: View, trailing: bool = False) -> list[dict[str, Any]]:
    match block:
        case Text(text=text):
            return text_blocks(text, view.links, trailing)
        case Story(happened=happened, matters=matters, rulings=rulings):
            story = f"{mrkdwn(happened, view.links)} {mrkdwn(matters, view.links)}"
            words = [context("\n".join(f"Your standing words: “{escape(r)}”" for r in rulings))] if rulings else []
            return [*sections(story), *words]
        case Options() if view.decision:
            return choices(block, view.decision, view)
        case Table():
            return [table(block, view.links)]
        case Visual(caption=caption) if block in view.pictures:
            t = {"type": "plain_text", "text": (w := caption[:2000])}
            return [{"type": "image", "image_url": str(view.pictures[block]), "alt_text": w, "title": t}]
        case Visual():
            return []
        case Status(state=state, text=text):
            return [context(f"{MARKS[state]} {mrkdwn(text, view.links)}")] if view.status else []
    raise DocError(f"{block!r} draws only on a decision's card")


def choices(options: Options, decision: str, view: View) -> list[dict[str, Any]]:
    rec, why = options.recommended, options.reason and f"_Recommended:_ {options.reason}"
    told = [
        mrkdwn("\n".join(filter(None, [o.detail, o.cost and f"_Costs:_ {o.cost}", o.label == rec and why])), view.links)
        for o in options.options
    ]
    items, mrk = list(zip(told, tapped(options, decision))), {"type": "mrkdwn", "verbatim": True}
    rows = [
        {"type": "section", "text": mrk | {"text": f"*{escape(o.label)}*\n{txt}"}, "accessory": b}
        for o, (txt, b) in zip(options.options, items)
        if txt.strip()
    ]
    loose = [b for txt, b in items if not txt.strip()]
    return [*rows, {"type": "actions", "elements": [*loose, other(options, decision, view)]}]


def tapped(options: Options, decision: str) -> list[dict[str, Any]]:
    wired = wire(decision)
    return [
        button(o.label, f"{ACTION}:{wired}:{i}", tagged(decision, wired, o.label), o.label == options.recommended)
        for i, o in enumerate(options.options)
    ]


def other(options: Options, decision: str, view: View) -> dict[str, Any]:
    asked = {"id": decision, "label": "Other", "q": view.question, "o": [o.label for o in options.options]}
    return button("Other", f"{ACTION}:other:{wire(decision)}", json.dumps(asked))


def rebind(
    card: Sequence[Mapping[str, Any]], decision: str | None, head: str, reason: str, links: Mapping[str, str]
) -> list[dict[str, Any]]:
    kept: list[dict[str, Any]] = []
    for block in card:
        if block.get("block_id") == "card-tag":
            continue
        if accessory := block.get("accessory"):
            block = block | {"accessory": rebound(accessory, decision, head)}
        if block["type"] == "actions":
            if not (elements := [e for e in (rebound(e, decision, head, True) for e in block["elements"]) if e]):
                continue
            if reason and block.get("block_id") == "card-actions":
                kept.append(context(f"_Recommended:_ {mrkdwn(reason, links)}"))
            block = block | {"elements": elements}
        kept.append(dict(block))
    return kept


def rebound(el: Mapping[str, Any], decision: str | None, head: str, drop: bool = False) -> dict[str, Any] | None:
    action, wired = el["action_id"], wire(decision) if decision else ""
    match action.removeprefix(CARD_ACTION).split(":", 2) if action.startswith(CARD_ACTION) else []:
        case ["wait", index, _] if decision:
            payload = {"label": json.loads(el["value"])["label"], "head": head}
            payload |= {"id": decision} if wired.startswith(WIRE_HASH) else {}
            return el | {"action_id": f"{ACTION}:{wired}:{index}", "value": json.dumps(payload)}
        case ["other", *_] if decision:
            asked = json.loads(el["value"]) | {"id": decision, "head": head}
            return el | {"action_id": f"{ACTION}:other:{wired}", "value": json.dumps(asked)}
        case ["explain", *_] if decision:
            return el | {"action_id": f"{ACTION}:explain:{wired}", "value": tagged(decision, wired, "Explain")}
        case ["explain", *_] | ["ack" | "pause" | "fold"] if drop and not decision:
            return None
        case ["link", target]:
            return el | {"action_id": f"{ACTION}:open:{target}"}
    raise SlackRefused(f"cc-slack drew a control the daemon cannot answer: {action}")


def resolved_token(m: re.Match[str], links: Mapping[str, str]) -> tuple[str, str]:
    url = (t if t.startswith("https://") else links.get(t, "")) if (t := m["target"]) else m["href"] or m["url"] or ""
    lbl = f"{pr[1]} #{pr[2]}" if (pr := PR.match(url)) else urlparse(url).netloc
    return url, m["words"] or m["label"] or lbl


def markdown(text: str, links: Mapping[str, str]) -> str:
    kept: list[str] = []

    def tok(m: re.Match[str]) -> str:
        url, words = resolved_token(m, links) if not (m["fence"] or m["code"]) else ("", "")
        kept.append(m[0] if m["fence"] or m["code"] else f"[{words}]({url})" if url else words)
        return f"\x00{len(kept) - 1}\x00"

    prose = STRIKE.sub(r"~~\1~~", SBOLD.sub(r"**\1**", TOKEN.sub(tok, text)))
    return MASK.sub(lambda m: kept[int(m[1])], prose)


def mrkdwn(text: str, links: Mapping[str, str]) -> str:
    kept: list[str] = []

    def tok(m: re.Match[str]) -> str:
        kept.append(escape(m[0]) if m["fence"] or m["code"] else link(*resolved_token(m, links)))
        return f"\x00{len(kept) - 1}\x00"

    prose = BULLET.sub(r"\1• ", HEADING.sub(r"**\1**", escape(TOKEN.sub(tok, text))))
    prose = re.sub(r"~~(.+?)~~", r"~\1~", BOLD.sub(lambda m: f"*{m[1] or m[2]}*", prose))
    return MASK.sub(lambda m: kept[int(m[1])], prose)


def link(url: str, words: str) -> str:
    return f"<{url}|{escape(words)}>" if url else escape(words)


def escape(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def sections(text: str) -> list[dict[str, Any]]:
    chunks: list[str] = []
    for p in text.split("\n\n"):
        if chunks and len(chunks[-1]) + 2 + len(p) <= SECTION_CHARS:
            chunks[-1] += f"\n\n{p}"
        else:
            chunks.append(p)
    return [{"type": "section", "text": {"type": "mrkdwn", "text": c, "verbatim": True}} for c in chunks]


def header(text: str) -> dict[str, Any]:
    if len(text.encode("utf-16-le")) // 2 > 150:
        text = text.encode("utf-16-le")[:298].decode("utf-16-le", "ignore").rstrip() + "…"
    return {"type": "header", "text": {"type": "plain_text", "text": text, "emoji": True}}


def context(text: str) -> dict[str, Any]:
    return {"type": "context", "elements": [{"type": "mrkdwn", "text": text, "verbatim": True}]}


def button(text: str, action: str, value: str | None = None, primary: bool = False) -> dict[str, Any]:
    drawn = {"type": "button", "text": {"type": "plain_text", "text": text, "emoji": True}, "action_id": action}
    return drawn | ({"value": value} if value is not None else {}) | ({"style": "primary"} if primary else {})


def undo(decision: str) -> dict[str, Any]:
    wired = wire(decision)
    return {"type": "actions", "elements": [button("Undo", f"{ACTION}:{wired}:undo", tagged(decision, wired, "Undo"))]}


def text_blocks(text: str, links: Mapping[str, str], trailing: bool = False) -> list[dict[str, Any]]:
    lines = text.rstrip().splitlines()
    foot = bool(lines) and "\n".join(lines[:-1]).count("```") % 2 == 0 and bool(FOOTER.fullmatch(lines[-1].strip()))
    if not (foot and (any(ln.strip() for ln in lines[:-1]) or trailing)):
        return [{"type": "markdown", "text": markdown(text, links)}]
    footer, body = lines.pop().strip(), "\n".join(lines).rstrip()
    md = [{"type": "markdown", "text": markdown(body, links)}] if body.strip() else []
    return [*md, context(mrkdwn(footer, links))]


def rt(els: list[dict[str, Any]]) -> dict[str, Any]:
    return {"type": "rich_text", "elements": [{"type": "rich_text_section", "elements": els}]}


def table(table: Table, links: Mapping[str, str]) -> dict[str, Any]:
    head = [rt([{"type": "text", "text": c.strip() or "—", "style": {"bold": True}}]) for c in table.columns]
    rows = [[cell(text, links) for text in row] for row in table.rows]
    return {"type": "table", "column_settings": [{"is_wrapped": True}] * len(table.columns), "rows": [head, *rows]}


def cell(text: str, links: Mapping[str, str]) -> dict[str, Any]:
    if not text.strip() or not (found := [m for m in TOKEN.finditer(text) if not (m["fence"] or m["code"])]):
        return {"type": "raw_text", "text": text if text.strip() else "—"}
    elements, at = [], 0
    for match in found:
        url, words = resolved_token(match, links)
        el = {"type": "link", "url": url, "text": words} if url else {"type": "text", "text": words}
        elements.extend([{"type": "text", "text": text[at : match.start()]}, el])
        at = match.end()
    return rt([e for e in [*elements, {"type": "text", "text": text[at:]}] if e["text"]])
