from __future__ import annotations

import hashlib
import json
import re
import tempfile
import tomllib
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from . import changes, hosts, intake, pages, picture, prcard, reduce
from .doc import MARKDOWN_LINK, REF, Block, Change, Doc, DocError, Options, Status, Story, Table, Text, Visual
from .effects import HOME, Outcome, Refused, executor
from .model import Decision, Effect, Event, Lane, Post, State, ref_changes
from .reduce import AFTER, Result, active_card, drive_of, lane_of, on, owning, publish, undo_until
from .run import SECRET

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
        if _decision_page(post, Doc.of(post.doc), state) is not None and not any(b.get("type") == "image" for b in drawn.blocks):
            raise SlackError(f"decision page picture failed: {'; '.join(drawn.undrawn) or 'no visual could be drawn'}")
        tag = f"{reduce.post_digest(state, post)}/{drawn.digest}"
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
        dec_page, synth = _decision_page(post, doc, state), None
        if dec_page is not None and not any(isinstance(b, Visual) for b in doc.blocks):
            for cand in _page_visuals(*dec_page):
                try:
                    pictures[cand] = await picture.draw(cand.visual, cand.source, self.pictures)
                    synth = cand
                    break
                except picture.PictureError as error:
                    undrawn.append(str(error))
        if synth is not None:
            at = next((i for i, b in enumerate(doc.blocks) if isinstance(b, Options)), len(doc.blocks))
            doc = replace(doc, blocks=(*doc.blocks[:at], synth, *doc.blocks[at:]))
        asked = frozenset(t for t in doc.refs if isinstance(state.subjects.get(t), Decision))
        lines = any(isinstance(b, Text) and (m := REF.fullmatch(b.text.strip())) and m[1] in asked for b in doc.blocks)
        open = {t: w for text in doc.texts for t, w in REF.findall(text) if t in asked and state[t].open}
        needs = tuple(open.items()) if post.needs or lines else ()
        paged = (
            about.id.removeprefix("page-")
            if isinstance(about, pages.Page) and about.id.startswith("page-dec-")
            else about.about
            if isinstance(about, pages.Page)
            else None
        )
        named = [*open, *([paged] if isinstance(state.subjects.get(paged), Decision) and state[paged].open else [])]
        ws = ((t, Doc.of(state[t].doc).options) for t in dict.fromkeys(named) if t != post.about)
        waiting = {t: (state[t].doc.get("title", ""), o) for t, o in ws if o}
        pgs = ((id, _page_url(id, state)) for id in (post.about, *doc.refs) if isinstance(state.subjects.get(id), pages.Page))
        page = next(pgs, None) or ((dec_page[1].id, _page_url(dec_page[1].id, state)) if dec_page else None)
        ask = owning(state, paged or post.about)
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


def refresh(after: State, event: Event, effects: list[Effect], moved: set[str], hits: set[str]) -> Result:
    if not (moved or hits):
        return after, effects
    already = {e.data["post"] for e in effects if e.kind == "publish"}
    stale, queue, seen = set(), list(hits), set(hits)
    while queue:
        cur = queue.pop()
        refs = (
            *after.linked("closed_ref", cur),
            *(a for c in after.linked("change_approval", cur) for a in after.linked("closed_approval", c) if a != cur),
        )
        for dec_id in refs:
            if dec_id not in seen:
                seen.add(dec_id)
                stale.add(dec_id)
                queue.append(dec_id)
    cand = {
        pid
        for pid in (
            *(p for d in stale for p in after.linked("post_about", d)),
            *(p for d in moved for p in after.linked("post_ref", d)),
            *(p for d in moved for g in after.linked("page_about", d) for p in after.linked("post_about", g)),
        )
        if pid not in already
    }
    for pid in sorted(cand, key=after.subjects.ordinal):
        post, is_stale = after[pid], after[pid].about in stale
        if is_stale or (not post.folded and post.about not in moved):
            after, more = publish(after, event, replace(post, tries=1, returned=()) if is_stale else post)
            effects = [*effects, *more]
    return after, effects


def marked(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    return refresh(after, event, effects, *ref_changes(before, after))


@on("ref.changed")
def ref_changed(state: State, event: Event) -> Result:
    moved = {event.subject} if event.data.get("moved") else set()
    hits = {event.subject} if event.data.get("hit") else set()
    return refresh(state, event, [], moved, hits)


def tapped(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    tap = event.kind in ("decision.answered", "decision.undone") and "frame" in event.data and "ref" in event.data
    if not tap or before.subjects.get(event.subject) is after.subjects.get(event.subject):
        return after, effects
    mark = {"ref": event.data["ref"], "emoji": TICK} | ({"remove": True} if event.kind == "decision.undone" else {})
    return after, [*effects, Effect("react", mark)]


def uncovered(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    if before.subjects is after.subjects:
        return after, effects
    was, subs, fail, hid = before.subjects, after.subjects, event.kind in ("effect.failed", "deadline.fired"), []
    for i in after.changed(before):
        if isinstance(p := subs.get(i), Post) and isinstance(b := was.get(i), Post):
            if p.folded > b.folded or p.gone > b.gone or (fail and not p.ref and b.open > p.open):
                hid.append(i)
    if not hid:
        return after, effects
    already = {e.data["post"] for e in effects if e.kind == "publish"}
    for pid in sorted({pid for c in hid for pid in after.linked("cover", c)}, key=after.subjects.ordinal):
        post = after[pid]
        nxt = reduce.follow_cover(after, post.id, after[post.cover].cover if after[post.cover].folded else None)
        live = reduce.valid_cover(after, post, nxt, pending=True)
        after = after.put(post := replace(post, folded=bool(live), cover=live))
        if post.ref and post.id not in already and (not post.folded or after[post.cover].ref):
            after, more = publish(after, event, post)
            effects = [*effects, *more]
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


def _page_url(page_id: str, state: State) -> str:
    drive = hosts.DRIVE.get() or None
    if not drive and isinstance(pg := state.subjects.get(page_id), pages.Page):
        if (drv := drive_of(state.subjects, pg.about) or drive_of(state.subjects, pg.lane)) is not None:
            drive = drv.id
    return pages.url(page_id, drive)


def resolved(target: str, state: State) -> str:
    match state.subjects.get(target):
        case Decision() as dec:
            return card.ref if (card := active_card(state.subjects, dec)) else ""
        case Post(ref=str(ref), gone=False):
            return ref
        case pages.Page(id=id):
            return _page_url(id, state)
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


def _clean(text: Any, limit: int = 160) -> str:
    if not isinstance(text, str):
        return ""
    s = " ".join(MARKDOWN_LINK.sub(r"\1", REF.sub(r"\2", SECRET.sub(r"\1…", text))).split())
    return s if len(s) <= limit else f"{s[: limit - 1].rstrip()}…"


def _decision_page(post: Post, doc: Doc, state: State) -> tuple[Decision, pages.Page] | None:
    if post.folded or any(isinstance(b, Change) for b in doc.blocks):
        return None
    about = state[post.about]
    if isinstance(about, pages.Page):
        dec = state.subjects.get(about.id.removeprefix("page-") if about.id.startswith("page-dec-") else about.about)
        if not (isinstance(dec, Decision) and dec.open and dec.answer is None and dec.closed is None):
            return None
        ddoc = Doc.of(dec.doc)
        ok = ddoc.options and not any(isinstance(b, Change) for b in ddoc.blocks) and (about.blocks or about.head)
        return (dec, about) if ok and not pages.withdrawn(state, about) else None
    if not (isinstance(about, Decision) and doc.options and about.open and about.answer is None and about.closed is None):
        return None
    cands = [f"page-{about.id}", *sorted(state.linked("page_about", about.id), key=state.subjects.ordinal), *doc.refs]
    for cid in dict.fromkeys(cands):
        pg = state.subjects.get(cid)
        if not (isinstance(pg, pages.Page) and (pg.blocks or pg.head) and not pages.withdrawn(state, pg)):
            continue
        own = pg.id == f"page-{about.id}" or pg.about == about.id
        linked = not pg.id.startswith("page-dec-") and not isinstance(state.subjects.get(pg.about), Decision | Lane)
        if own or (linked and pg.lane == about.lane):
            return about, pg
    return None


def _chart_spec(block: Mapping[str, Any]) -> dict[str, Any] | None:
    if isinstance(spec := block.get("spec"), Mapping):
        return dict(spec)
    if not (rows := [r for r in (block.get("data") or ()) if isinstance(r, Mapping) and "x" in r and "y" in r]):
        return None
    mark = block.get("chartType") if block.get("chartType") in ("bar", "line", "area") else "bar"
    x_type = "quantitative" if all(type(r["x"]) in (int, float) for r in rows) else "nominal"
    enc: dict[str, Any] = {
        "x": {"field": "x", "type": x_type} | ({"title": _clean(block["xLabel"], 60)} if block.get("xLabel") else {}),
        "y": {"field": "y", "type": "quantitative"} | ({"title": _clean(block["yLabel"], 60)} if block.get("yLabel") else {}),
    }
    if any(r.get("series") is not None for r in rows):
        enc |= {"color": {"field": "series", "type": "nominal"}} | ({"xOffset": {"field": "series"}} if mark == "bar" else {})
    return {"data": {"values": rows}, "mark": mark, "encoding": enc} | ({"title": _clean(block["title"], 80)} if block.get("title") else {})


def _compare_item(o: Mapping[str, Any]) -> dict[str, Any]:
    pts = [p for p in (_clean(o.get("consequence"), 140), *(_clean(x, 140) for x in (o.get("points") or ()))) if p][:6]
    code = {"code": SECRET.sub(r"\1…", c)} if isinstance(c := o.get("code"), str) and c.strip() else {}
    lang = {"language": lg.strip().lower()} if code and isinstance(lg := o.get("language"), str) and lg.strip() else {}
    name = _clean(o.get("title") or o.get("name") or o.get("label"), 60) or "Option"
    return {"name": name, "recommended": bool(o.get("recommended")), "points": pts} | code | lang


def _block_visual(block: Mapping[str, Any], fallback_cap: str) -> Visual | None:
    kind, cap = block.get("kind"), _clean(block.get("caption") or block.get("title") or fallback_cap, 180) or fallback_cap
    if kind == "diagram":
        if isinstance(arch := block.get("arch"), Mapping):
            return Visual("arch", SECRET.sub(r"\1…", json.dumps(arch)), cap)
        if isinstance(src := block.get("source"), str) and src.strip():
            return Visual("dot" if block.get("format") == "dot" else "mermaid", SECRET.sub(r"\1…", src), cap)
    elif kind == "chart" and (spec := _chart_spec(block)) is not None:
        return Visual("chart", SECRET.sub(r"\1…", json.dumps(spec)), cap)
    elif kind == "compare" and isinstance(raw_opts := block.get("options"), list | tuple):
        if opts := [_compare_item(o) for o in raw_opts if isinstance(o, Mapping)]:
            return Visual("compare", json.dumps({"options": opts}), cap)
    elif kind == "visual" and isinstance(vk := block.get("visual"), str) and vk.split(":")[0] in ("arch", "mermaid", "dot", "chart", "compare"):
        if isinstance(src := block.get("source"), str) and src.strip():
            return Visual(vk, SECRET.sub(r"\1…", src), cap)
    elif kind == "before_after" and isinstance(block.get("before"), str) and isinstance(block.get("after"), str):
        before, after = _clean(block["before"], 160), _clean(block["after"], 160)
        if before or after:
            opts = [{"name": "Before", "points": [before] * bool(before)}, {"name": "After", "recommended": True, "points": [after] * bool(after)}]
            return Visual("compare", json.dumps({"options": opts}), cap)
    return None


def _summary_visual(dec: Decision, pg: pages.Page, cap: str) -> Visual:
    ddoc = Doc.of(dec.doc)
    assert (opts := ddoc.options) is not None
    labels, facts = {o.label.strip().casefold() for o in opts.options}, dict[str, list[str]]()
    page_tables = [
        (
            [str(c) for c in b["columns"]],
            [
                [c.get("text", "") if isinstance(c, Mapping) else str(c) for c in raw_cells]
                for r in (b.get("rows") or ())
                if isinstance(raw_cells := (r.get("cells") if isinstance(r, Mapping) else r), list | tuple)
            ],
        )
        for b in pg.blocks
        if isinstance(b, Mapping) and b.get("kind") == "table" and isinstance(b.get("columns"), list | tuple)
    ]
    for cols, rows in [*page_tables, *((b.columns, b.rows) for b in ddoc.blocks if isinstance(b, Table))]:
        for row in rows if len(cols) >= 2 else ():
            if row and (key := _clean(row[0], 80).casefold()) in labels:
                vals = facts.setdefault(key, [])
                for col, val in zip(cols[1:], row[1:]):
                    if (c := _clean(col, 40)) and (v := _clean(val, 100)) and (line := f"{c}: {v}") not in vals:
                        vals.append(line)
    panels = []
    for o in opts.options[:6]:
        pts = [
            _clean(o.detail, 140),
            f"- {c}" if (c := _clean(o.cost, 120)) else "",
            *facts.get(o.label.strip().casefold(), ())[:4],
            f"+ {r}" if o.label == opts.recommended and (r := _clean(opts.reason, 140)) else "",
        ]
        panels.append({"name": _clean(o.label, 60) or "Option", "recommended": o.label == opts.recommended, "points": list(dict.fromkeys(p for p in pts if p))[:5]})
    head = pg.head or {}
    g = head.get("glance") if isinstance(head.get("glance"), Mapping) else {}
    notes = [_clean(head.get("summary"), 140), *(_clean(g.get(k), 120) for k in ("changed", "status", "next"))]
    notes += [f"- {r}" for b in pg.blocks if isinstance(b, Mapping) and b.get("kind") == "risk" and (r := _clean(b.get("text"), 140))]
    if not any(notes):
        notes += [_clean(b.get("text") or b.get("happened") or b.get("matters"), 140) for b in pg.blocks if isinstance(b, Mapping) and b.get("kind") in ("text", "callout", "story") and not b.get("fold")]
    if clean_notes := list(dict.fromkeys(n for n in notes if n))[:3]:
        title = _clean(pg.title, 48)
        label = title if title and title.casefold() != _clean(ddoc.title, 48).casefold() else "Decision context"
        panels.append({"name": label, "points": clean_notes})
    return Visual("compare", json.dumps({"options": panels}), cap)


def _page_visuals(dec: Decision, pg: pages.Page) -> list[Visual]:
    cap = _clean(pg.title or dec.doc.get("title") or "Decision visual", 180) or "Decision visual"
    ordered = [b for b in pg.blocks if isinstance(b, Mapping) and not b.get("fold")] + [b for b in pg.blocks if isinstance(b, Mapping) and b.get("fold")]
    return [*(v for b in ordered if (v := _block_visual(b, cap)) is not None), _summary_visual(dec, pg, cap)]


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
