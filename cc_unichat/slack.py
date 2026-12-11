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

from . import changes, intake, pages, picture, prcard, reduce
from .doc import MARKDOWN_LINK, REF, Block, Change, Doc, DocError, Options, Status, Story, Table, Text, Visual
from .effects import HOME, Outcome, Refused, executor
from .model import Ask, Decision, Effect, Event, Lane, Post, State, Task
from .reduce import AFTER, Result, active_card, lane_of, on, owning, publish, undo_until

ACTION, CARD_ACTION, SECTION_CHARS, GONE, TICK = "ccu", "cc-slack-card:", 3000, "message_not_found", "white_check_mark"
INFO, NEEDS = "ℹ️", "🙋"
TRANSPORT_VERBS = {"send", "reply", "edit", "delete", "react", "status", "channel-create", "hear", "canvas"}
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
        if post.gone:
            if post.ref:
                await ignoring_gone(self.run, "delete", "--url", post.ref)
            return "post.retracted", post.id, {"ref": post.ref} if post.ref else {}
        drawn = await self.draw(post, state)
        body = ["--text", drawn.text, "--blocks", json.dumps(drawn.blocks)]
        extra = {"undrawn": list(drawn.undrawn)} if drawn.undrawn else {}
        if post.ref:
            if force or drawn.digest != post.drawn:
                await self.run("edit", "--url", post.ref, *body)
            return "post.published", post.id, {"ref": post.ref, "drawn": drawn.digest} | extra
        if lane := lane_of(state, post.about):
            body += ["--sender", f"claude · {pages.lane_name(state, lane)}"]
        sent = await self.run(*target(post), *body, "--request-key", f"{int(post.at * 1000)}-{wire(post.id)}")
        return "post.published", post.id, {"ref": sent["permalink"], "drawn": drawn.digest} | extra

    async def draw(self, post: Post, state: State) -> Drawn:
        doc, about = Doc.of(post.doc), state[post.about]
        dec = about if isinstance(about, Decision) else None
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
        get = state.subjects.get
        asked = frozenset(t for t in doc.refs if isinstance(get(t), Decision))
        lines = any(isinstance(b, Text) and (m := REF.fullmatch(b.text.strip())) and m[1] in asked for b in doc.blocks)
        open = {t: w for text in doc.texts for t, w in REF.findall(text) if t in asked and state[t].open}
        needs = tuple(open.items()) if post.needs or lines else ()
        paged = about.about if isinstance(about, pages.Page) else None
        named = [*open, *([paged] if isinstance(get(paged), Decision) and state[paged].open else [])]
        ws = ((t, Doc.of(state[t].doc).options) for t in dict.fromkeys(named) if t != decision)
        waiting = {t: (state[t].doc.get("title", ""), o) for t, o in ws if o}
        pgs = ((i, pages.url(i)) for i in (post.about, *doc.refs) if isinstance(p := get(i), pages.Page) and not p.gone)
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


async def cc_slack(*args: str, stdin: str | None = None) -> Mapping[str, Any]:
    via = ("transport",) if args[0] in TRANSPORT_VERBS else ()
    code, said = await changes.spawned("cc-slack", *via, *args, stdin=stdin)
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


async def ignoring_gone(run: Run, *args: str) -> None:
    try:
        await run(*args)
    except SlackError as error:
        if GONE not in str(error):
            raise


@executor("react")
async def reacted(id: str, effect: Effect, state: State) -> Outcome:
    removes = ["--remove"] if effect.data.get("remove") else []
    await ignoring_gone(cc_slack, "react", "--url", effect.data["ref"], "--name", effect.data["emoji"], *removes)
    return "reacted", effect.data["ref"], {"emoji": effect.data["emoji"]}


@executor("hear")
async def hear(id: str, effect: Effect, state: State) -> Outcome:
    cs = sorted({*effect.data["channels"], *(c for r in changes.REPOS.values() for c in r.config.get("hear", ()))})
    await cc_slack("hear", *(arg for channel in cs for arg in ("--channel", channel)))
    return "transport.heard", intake.TRANSPORT, {"channels": cs}


def marked(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    was, decs = before.subjects, list(after.of(Decision))
    moved = {d.id for d in decs if d is not (b := was.get(d.id)) and b and b.open != d.open}
    closed = {d.id for d in decs if d.closed is not None and (b := was.get(d.id)) and b.closed != d.closed}
    live = (p for p in after.of(Post) if p.ref and not (p.gone or p.folded))
    new = (p for p in live if not isinstance(b := was.get(p.id), Post) or not b.ref or b.folded)
    if not (moved | (hits := closed | {x for p in new for x in (p.id, p.about)})):
        return after, effects
    already = {e.data["post"] for e in effects if e.kind == "publish"}
    stale = {d.id for d in decs if d.closed is not None and d.id not in hits and hits & set(trail(d.id, after))}
    for post in [p for p in after.of(Post) if p.ref and not (p.gone or p.draft) and p.id not in already]:
        paged = a.about if isinstance(a := after.subjects.get(post.about), pages.Page) else None
        refs = bool(moved & set(Doc.of(post.doc).refs) or paged in moved)
        if post.about in stale or (moved and not post.folded and post.about not in moved and refs):
            after, more = publish(after, event, replace(post, tries=1, returned=()) if post.about in stale else post)
            effects = [*effects, *more]
    return after, effects


def tapped(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    tap = event.kind in ("decision.answered", "decision.undone") and "frame" in event.data
    if not tap or before.subjects.get(event.subject) is after.subjects.get(event.subject):
        return after, effects
    mark = {"ref": event.data["ref"], "emoji": TICK} | ({"remove": True} if event.kind == "decision.undone" else {})
    return after, [*effects, Effect("react", mark)]


def canvas(state: State, lane: str, at: float) -> str:
    page = pages.view(state, f"page-{lane}", at)

    def md(text: str) -> str:
        linked = REF.sub(lambda m: f"[{m[2]}]({u})" if (u := resolved(m[1], state)) else m[2], text)
        return re.sub(r"(?<![*\w])\*([^*\n]+)\*(?![*\w])", r"**\1**", linked).replace("• ", "- ")

    rows = {b["id"]: page["rows"].get(b["id"], {}).get("items", ()) for b in page["blocks"]}
    whole = pages.url(page["id"])
    named = {i["id"]: f"[{i['title']}]({resolved(i['id'], state) or whole})" for v in rows.values() for i in v}
    waiting = [named[i["id"]] for v in rows.values() for i in v if i["status"] == "waiting on you"]
    lines = [f"# {page['title']}", *([f"**Waiting on you:** {' · '.join(waiting)}"] if waiting else [])]
    for b in page["blocks"]:
        lines += [md(b["text"])] if b["kind"] in ("text", "status") else []
        head = " · ".join(f"**{c}**" for c in b.get("columns", ()))
        if b["kind"] == "table":
            lines.append("\n".join([head, *(f"- {' · '.join(map(md, r))}" for r in b.get("rows", ()))]))
        if items := [f"- {named[i['id']]}: {i.get('answer') or i['status']}" for i in rows[b["id"]]]:
            lines.append("\n".join(items))
    return "\n\n".join([*lines, f"[The whole page on the dashboard]({whole})"])


def canvassed(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    sub = after.subjects.get(event.subject)
    about = after.subjects.get(getattr(sub, "about", None) or "")
    drawn = isinstance(sub, pages.Page | Decision | changes.Change | Task | Ask)
    drawn = drawn or isinstance(about, Decision | changes.Change)
    one = [lane_of(after, event.subject) or lane_of(after, getattr(about, "id", "")) or ""] if drawn else []
    ids = [lane.id for lane in after.of(Lane)] if event.kind == "daemon.started" else one
    for lane in (after.subjects.get(id) for id in ids):
        pg = after.subjects.get(f"page-{lane.id}") if isinstance(lane, Lane) else None
        if isinstance(lane, Lane) and lane.channel.startswith("C") and isinstance(pg, pages.Page) and not pg.gone:
            if event.kind == "daemon.started" or not lane.canvassing:
                after, effects = (
                    after.put(replace(lane, canvassing=True)),
                    [*effects, Effect("canvas", {"lane": lane.id, "at": event.at})],
                )
    return after, effects


def uncovered(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    was, fail, hid = before.subjects, event.kind in ("effect.failed", "deadline.fired"), set()
    for p in after.of(Post):
        if isinstance(b := was.get(p.id), Post):
            if p.folded > b.folded or p.gone > b.gone or (fail and not p.ref and b.open > p.open):
                hid.add(p.id)
    already = {e.data["post"] for e in effects if e.kind == "publish"}
    for post in [p for p in after.of(Post) if p.folded and p.cover in hid and not p.gone] if hid else ():
        nxt = reduce.follow_cover(after, post.id, after[post.cover].cover if after[post.cover].folded else None)
        live = reduce.valid_cover(after, post, nxt, pending=True)
        after = after.put(post := replace(post, folded=bool(live), cover=live))
        if post.ref and post.id not in already and (not post.folded or after[post.cover].ref):
            after, more = publish(after, event, post)
            effects = [*effects, *more]
    return after, effects


AFTER.extend([uncovered, marked, tapped, canvassed])


@on("canvas.drawn")
def canvas_drawn(state: State, event: Event) -> Result:
    return state.put(replace(state[event.subject], canvassing=False, canvas=event.data["digest"])), []


@executor("canvas")
async def canvas_draw(id: str, effect: Effect, state: State) -> Outcome:
    lane = state[effect.data["lane"]]
    drawn = canvas(state, lane.id, effect.data["at"])
    if (digest := hashlib.sha256(drawn.encode()).hexdigest()[:16]) != lane.canvas:
        try:
            await cc_slack("canvas", "--channel", lane.channel, "--title", state[f"page-{lane.id}"].title, stdin=drawn)
        except SlackError as error:
            return "canvas.drawn", lane.id, {"digest": None, "refused": str(error)}
    return "canvas.drawn", lane.id, {"digest": digest}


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
        case pages.Page(id=id, gone=False):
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
            mark = NEEDS if doc.options and view.decision else INFO
            body = rebind(card, view.decision, c["head"], doc.options.reason if doc.options else "", view.links)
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
        {"type": "actions", "elements": [*tapped(o, i), other(o, i, replace(view, question=q))]}
        for i, (q, o) in view.waiting.items()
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
    raw_b = (
        sections(mrkdwn(b["text"], {})) if b["type"] == "markdown" else [b]
        for b in drawn.blocks
        if b["type"] not in ("header", "actions")
    )
    kept = [{k: v for k, v in item.items() if k != "accessory"} for group in raw_b for item in group]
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
        {"type": "section", "text": mrk | {"text": f"*{escape(o.label)}*\n{t}"}, "accessory": b}
        for o, (t, b) in zip(options.options, items)
        if t.strip()
    ]
    loose = [b for txt, b in items if not txt.strip()]
    return [*rows, {"type": "actions", "elements": [*loose, other(options, decision, view)]}]


def tapped(options: Options, decision: str) -> list[dict[str, Any]]:
    w = wire(decision)
    return [
        button(o.label, f"{ACTION}:{w}:{i}", tagged(decision, w, o.label), o.label == options.recommended)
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
            if not (elements := [e for e in (rebound(e, decision, head) for e in block["elements"]) if e]):
                continue
            if reason and block.get("block_id") == "card-actions":
                kept.append(context(f"_Recommended:_ {mrkdwn(reason, links)}"))
            block = block | {"elements": elements}
        kept.append(dict(block))
    return kept


def rebound(element: Mapping[str, Any], decision: str | None, head: str) -> dict[str, Any] | None:
    action, wired = element["action_id"], wire(decision) if decision else ""
    match action.removeprefix(CARD_ACTION).split(":", 2):
        case ["wait", index, _] if decision:
            payload = {"label": json.loads(element["value"])["label"], "head": head}
            payload |= {"id": decision} if wired.startswith(WIRE_HASH) else {}
            return element | {"action_id": f"{ACTION}:{wired}:{index}", "value": json.dumps(payload)}
        case ["other", *_] if decision:
            asked = json.loads(element["value"]) | {"id": decision, "head": head}
            return element | {"action_id": f"{ACTION}:other:{wired}", "value": json.dumps(asked)}
        case ["explain", *_] if decision:
            return element | {"action_id": f"{ACTION}:explain:{wired}", "value": tagged(decision, wired, "Explain")}
        case ["explain", *_]:
            return None
        case ["link", target]:
            return element | {"action_id": f"{ACTION}:open:{target}"}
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
