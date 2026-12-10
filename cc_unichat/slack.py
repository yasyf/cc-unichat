from __future__ import annotations

import hashlib
import json
import re
import tempfile
import tomllib
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from . import changes, intake, pages, picture, prcard
from .doc import MARKDOWN_LINK, REF, Change, Doc, DocError, Options, Status, Story, Table, Text, Visual
from .effects import HOME, Outcome, Refused, executor
from .model import Ask, Decision, Effect, Event, Lane, Post, State, Task
from .reduce import AFTER, Result, lane_of, on, permalink, publish

ACTION, CARD_ACTION, SECTION_CHARS, GONE, TICK = "ccu", "cc-slack-card:", 3000, "message_not_found", "white_check_mark"
PICTURES, TRANSPORT_VERBS = HOME / "pictures", {"send", "reply", "edit", "delete", "react", "status", "channel-create"}
TRANSPORT_VERBS |= {"hear", "canvas"}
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
HEADING = re.compile(r"^#{1,6}[ \t]+(.+?)[ \t#]*$", re.MULTILINE)
BULLET = re.compile(r"^([ \t]*)[-*+][ \t]+", re.MULTILINE)
BULLET_LINE = re.compile(r"^([ \t]*)[-*+•][ \t]+(\S.*)$")
BOLD, MASK = re.compile(r"\*\*(.+?)\*\*|__(.+?)__"), re.compile(r"\x00(\d+)\x00")
INLINE = re.compile(
    r"`(?P<code>[^`\n]+)`|\*\*(?P<bold>.+?)\*\*|__(?P<bold2>.+?)__|(?<![*\w])\*(?P<sbold>\S(?:[^*\n]*?\S)?)\*(?![*\w])"
    r"|\{(?P<target>[^{}|\s]+)\|(?P<words>[^{}]+)\}"
    r"|\[(?P<label>[^\]\n]+)\]\((?P<href>[^)\s]+)\)|(?P<url>https?://[^\s<>()|]+)"
)
LINK_ITEM = r"(?:\{[^{}|\s]+\|[^{}]+\}|\[[^\]\n]+\]\([^)\s]+\)|https?://[^\s<>()|]+)"
FOOTER = re.compile(
    rf"^(?:(?:\*{{1,2}})?(?:sources?|links?|refs?)(?:\*{{1,2}})?:[ \t]*)?"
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


@dataclass(frozen=True)
class Drawn:
    text: str
    blocks: list[dict[str, Any]]
    undrawn: tuple[str, ...] = ()

    @property
    def digest(self) -> str:
        return hashlib.sha256(json.dumps([self.text, self.blocks], sort_keys=True).encode()).hexdigest()[:16]


@dataclass(frozen=True)
class Slack:
    """The Slack channel: draws a Post's Doc as Block Kit and sends it through the cc-slack CLI."""

    run: Run
    pictures: Path

    async def publish(self, post: Post, state: State, force: bool = False) -> Outcome:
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
        decision, answer = (about.id, about.answer) if isinstance(about, Decision) else (None, None)
        rendered = {b.change: asdict(state[b.change]) for b in doc.blocks if isinstance(b, Change)}
        cards = {
            id: await self.card(prcard.card(c, wire(decision) if decision else "", doc.options))
            for id, c in rendered.items()
            if answer is None and not all(pr["state"] in ("MERGED", "CLOSED") for pr in c["prs"])
        }
        pictures: dict[Visual, Path] = {}
        undrawn: list[str] = []
        for b in [v for v in doc.blocks if isinstance(v, Visual)]:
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
        waiting = {
            t: (state[t].doc.get("title", ""), options)
            for t in dict.fromkeys(named)
            if t != decision and (options := Doc.of(state[t].doc).options)
        }
        pgs = ((id, pages.url(id)) for id in (post.about, *doc.refs) if isinstance(state.subjects.get(id), pages.Page))
        page = next(pgs, None)
        view = View(decision, answer, links(doc, state), rendered, cards, pictures, "", needs, asked, waiting, page)
        drawn = replace(layout(doc, view), undrawn=tuple(undrawn))
        return folded(drawn, covered(post, state)) if post.folded else drawn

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
    return await Slack(cc_slack, PICTURES).publish(state[effect.data["post"]], state, effect.data.get("force", False))


@executor("channel.create")
async def channel_created(id: str, effect: Effect, state: State) -> Outcome:
    owner = tomllib.loads((HOME / "config.toml").read_text())["owner"]
    made = await cc_slack("channel-create", "--name", f"ccu-{effect.data['lane']}", "--private", "--user", owner)
    return "lane.configured", effect.data["lane"], {"channel": made["channel"]}


@executor("retract")
async def retracted(id: str, effect: Effect, state: State) -> Outcome:
    try:
        await cc_slack("delete", "--url", state[effect.data["post"]].ref)
    except SlackError as error:
        if GONE not in str(error):
            raise
    return "post.retracted", effect.data["post"], {}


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
    named = (channel for repo in changes.REPOS.values() for channel in repo.config.get("hear", ()))
    channels = sorted({*effect.data["channels"], *named})
    await cc_slack("hear", *(arg for channel in channels for arg in ("--channel", channel)))
    return "transport.heard", intake.TRANSPORT, {"channels": channels}


def marked(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    was = before.subjects
    if not (moved := {d.id for d in after.of(Decision) if d is not (b := was.get(d.id)) and b and b.open != d.open}):
        return after, effects
    for post in [p for p in after.of(Post) if p.ref and not (p.gone or p.draft) and p.about not in moved]:
        if moved & set(Doc.of(post.doc).refs):
            after, more = publish(after, event, post)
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
        table = [head, *(f"- {' · '.join(map(md, r))}" for r in b.get("rows", ()))]
        lines += ["\n".join(table)] if b["kind"] == "table" else []
        items = [f"- {named[i['id']]}: {i.get('answer') or i['status']}" for i in rows[b["id"]]]
        lines += ["\n".join(items)] if items else []
    return "\n\n".join([*lines, f"[The whole page on the dashboard]({whole})"])


def canvassed(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    subject = after.subjects.get(event.subject)
    about = after.subjects.get(getattr(subject, "about", None) or "")
    drawn = isinstance(subject, pages.Page | Decision | changes.Change | Task | Ask)
    drawn = drawn or isinstance(about, Decision | changes.Change)
    if event.kind == "daemon.started":
        ids = [lane.id for lane in after.of(Lane)]
    else:
        ids = [lane_of(after, event.subject) or lane_of(after, getattr(about, "id", "")) or ""] if drawn else []
    for lane in (after.subjects.get(id) for id in ids):
        if isinstance(lane, Lane) and lane.channel.startswith("C") and f"page-{lane.id}" in after.subjects:
            if event.kind == "daemon.started" or not lane.canvassing:
                after = after.put(replace(lane, canvassing=True))
                effects = [*effects, Effect("canvas", {"lane": lane.id, "at": event.at})]
    return after, effects


AFTER.extend([marked, tapped, canvassed])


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


def resolved(target: str, state: State) -> str:
    match state.subjects.get(target):
        case Decision():
            posts = (p.ref for p in reversed(list(state.of(Post))) if p.about == target and p.ref and not p.gone)
            return next(posts, "")
        case Post(ref=str(ref), gone=False):
            return ref
        case pages.Page(id=id):
            return pages.url(id)
    return ""


def layout(doc: Doc, view: View) -> Drawn:
    if change := next((b for b in doc.blocks if isinstance(b, Change)), None):
        c, card = view.changes[change.change], view.cards.get(change.change)
        title = doc.title or prcard.card(c, "", None)["title"]
        marks = [d for b in doc.blocks if isinstance(b, Status) and view.answer is None for d in blocks(b, view)]
        if card is not None:
            body = rebind(card, view.decision, c["head"], doc.options.reason if doc.options else "", view.links)
        else:
            done = escape(TAPPED.get(view.answer, view.answer)) if view.answer else ""
            rows = [(pr, done if pr["state"] == "OPEN" and done else LANDED[pr["state"]]) for pr in c["prs"]]
            lines = [f"{link(pr['url'], prcard.plain_title(pr['title']))} · {lbl}" for pr, lbl in rows]
            is_landed = all(pr["state"] in ("MERGED", "CLOSED") for pr in c["prs"])
            again = [undo(view.decision)] if view.answer and view.decision and not is_landed else []
            head_t = {"type": "plain_text", "text": prcard.card(c, "", None)["title"], "emoji": True}
            body = [{"type": "header", "text": head_t}, *sections("\n".join(lines)), *again]
        return Drawn(title, [*body, *marks])
    raw = MARKDOWN_LINK.sub(r"\1", REF.sub(r"\2", next(t for t in doc.texts if t.strip()))) if not doc.title else ""
    text = doc.title or next(ln for ln in HEADING.sub(r"\1", BOLD.sub(r"\1\2", raw)).splitlines() if ln.strip())
    head = [{"type": "header", "text": {"type": "plain_text", "text": doc.title, "emoji": True}}] if doc.title else []
    if doc.options and view.decision and view.answer is not None:
        answered = [*head, context(f"✅ *{escape(TAPPED.get(view.answer, view.answer))}*"), undo(view.decision)]
        return Drawn(text, answered)
    view = replace(view, question=text)
    marks = [context("🙋 *Needs you:* " + " · ".join(link(view.links.get(t, ""), w) for t, w in view.needs))]
    body = [*head, *(marks if view.needs else [])]
    shown = [
        b
        for b in doc.blocks
        if not (isinstance(b, Text) and (m := REF.fullmatch(b.text.strip())) and m[1] in view.asked)
    ]
    for i, b in enumerate(shown):
        body.extend(blocks(b, view, trailing=i == len(shown) - 1 and bool(body)))
    open_page = [{"type": "actions", "elements": [link_button("Open page", *view.page)]}] if view.page else []
    asks = [
        {"type": "actions", "elements": [*tapped(options, id), other(options, id, replace(view, question=q))]}
        for id, (q, options) in view.waiting.items()
    ]
    return Drawn(f"Needs you: {text}" if view.needs else text, [*body, *open_page, *asks])


def covered(post: Post, state: State) -> tuple[str, str] | None:
    posts = [(p, p.ref) for p in state.of(Post) if p.ref and not p.gone]
    if newer := [ref for p, ref in posts if p.supersedes == post.id]:
        return newer[-1], "the newer post"
    index = {p.id: i for i, (p, _) in enumerate(posts)}
    after, lane = index.get(post.id, -1), lane_of(state, post.about)
    live = [(p, r) for p, r in posts if not p.folded and not isinstance(state.subjects.get(p.about), Decision)]
    key = permalink(post.to if post.to and post.to.startswith("https://") else post.ref, True)
    in_thread = [(p, r) for p, r in live if p.to and p.to.startswith("https://") and permalink(p.to, True) == key]
    if post.to and post.to.startswith("https://"):
        later = [r for p, r in in_thread if index[p.id] > after]
    elif post.to is None:
        roots = [
            r
            for p, r in live
            if p.to is None and p.channel == post.channel and lane_of(state, p.about) == lane and index[p.id] > after
        ]
        later = [r for _, r in in_thread] or roots
    else:
        later = []
    if later:
        return later[-1], "the newer post"
    refs = (post.about, *Doc.of(post.doc).refs, *([f"page-{lane}"] if lane else ()))
    found = (
        (pages.url(pg.id), pg.title or "the page")
        for r in refs
        if isinstance(pg := state.subjects.get(r), pages.Page)
    )
    return next(found, None)


def pack(items: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    packed: list[dict[str, Any]] = []
    for item in items:
        prev = packed[-1] if packed else None
        if prev and prev["type"] == item["type"] == "section" and "accessory" not in prev and "accessory" not in item:
            if len(joined := f"{prev['text']['text']}\n\n{item['text']['text']}") <= SECTION_CHARS:
                packed[-1] = prev | {"text": prev["text"] | {"text": joined}}
                continue
        if prev and prev["type"] == item["type"] == "rich_text":
            packed[-1] = prev | {"elements": [*prev["elements"], *item["elements"]]}
            continue
        packed.append(item)
    return packed


def folded(drawn: Drawn, cover: tuple[str, str] | None = None) -> Drawn:
    kept = [b for b in drawn.blocks if b["type"] != "header"]
    kept = pack(kept) if len(kept) > 10 else kept
    plain = {"type": "plain_text", "text": "Folded: a later post covers it"}
    subs = (f"Folded: {link(cover[0], lbl)}" for lbl in (cover[1], "covered here")) if cover else ()
    sub = next((s for s in subs if len(s) <= 150), "")
    under = {"type": "mrkdwn", "text": sub, "verbatim": True} if sub else plain
    if not kept or len(kept) > 10 or (cover and not sub and len(kept) >= 10):
        tail = f"Folded: {link(*cover)}" if cover else plain["text"]
        return replace(drawn, blocks=[context(f"*{escape(drawn.text[:150])}* — {tail}")])
    kept = [*kept, context(f"Covered by {link(*cover)}")] if cover and not sub else kept
    title = {"type": "plain_text", "text": drawn.text[:150], "emoji": True}
    fold = {"type": "container", "title": title, "subtitle": under, "is_collapsible": True, "default_collapsed": True}
    return replace(drawn, blocks=[fold | {"child_blocks": kept}])


def blocks(
    block: Text | Story | Options | Table | Visual | Status | Change, view: View, trailing: bool = False
) -> list[dict[str, Any]]:
    match block:
        case Text(text=text) if (card := REF.fullmatch(text.strip())) and card[1] in view.asked:
            return []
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
            w = caption[:2000]
            t = {"type": "plain_text", "text": w}
            return [{"type": "image", "image_url": str(view.pictures[block]), "alt_text": w, "title": t}]
        case Visual():
            return []
        case Status(state=state, text=text):
            return [context(f"{MARKS[state]} {mrkdwn(text, view.links)}")]
    raise DocError(f"{block!r} draws only on a decision's card")


def choices(options: Options, decision: str, view: View) -> list[dict[str, Any]]:
    rec, why = options.recommended, options.reason and f"_Recommended:_ {options.reason}"
    told = [
        mrkdwn("\n".join(filter(None, [o.detail, o.cost and f"_Costs:_ {o.cost}", o.label == rec and why])), view.links)
        for o in options.options
    ]
    items = list(zip(told, tapped(options, decision)))
    rows = [
        {
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*{escape(o.label)}*\n{txt}", "verbatim": True},
            "accessory": b,
        }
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
    raw = (t if t.startswith("https://") else links.get(t, "")) if (t := m["target"]) else m["href"] or m["url"] or ""
    url = raw
    lbl = f"{pr[1]} #{pr[2]}" if (pr := PR.match(url)) else urlparse(url).netloc
    return url, m["words"] or m["label"] or lbl


def mrkdwn(text: str, links: Mapping[str, str]) -> str:
    kept: list[str] = []

    def tok(m: re.Match[str]) -> str:
        kept.append(escape(m[0]) if m["fence"] or m["code"] else link(*resolved_token(m, links)))
        return f"\x00{len(kept) - 1}\x00"

    prose = BULLET.sub(r"\1• ", HEADING.sub(r"**\1**", escape(TOKEN.sub(tok, text))))
    return MASK.sub(lambda m: kept[int(m[1])], BOLD.sub(lambda m: f"*{m[1] or m[2]}*", prose))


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


def context(text: str) -> dict[str, Any]:
    return {"type": "context", "elements": [{"type": "mrkdwn", "text": text, "verbatim": True}]}


def button(text: str, action: str, value: str, primary: bool = False) -> dict[str, Any]:
    drawn = {"type": "button", "text": {"type": "plain_text", "text": text, "emoji": True}, "action_id": action}
    return drawn | {"value": value} | ({"style": "primary"} if primary else {})


def link_button(text: str, target: str, url: str) -> dict[str, Any]:
    lbl = {"type": "plain_text", "text": text, "emoji": True}
    return {"type": "button", "text": lbl, "action_id": f"{ACTION}:open:{wire(target)}", "url": url}


def rich_inline(text: str, links: Mapping[str, str], style: dict[str, bool] | None = None) -> list[dict[str, Any]]:
    els: list[dict[str, Any]] = []
    at, extra = 0, {"style": dict(style)} if style else {}
    for m in INLINE.finditer(text):
        els += [{"type": "text", "text": text[at : m.start()]} | extra] if m.start() > at else []
        if code := m["code"]:
            els.append({"type": "text", "text": code, "style": (style or {}) | {"code": True}})
        elif bold := m["bold"] or m["bold2"] or m["sbold"]:
            els.extend(rich_inline(bold, links, (style or {}) | {"bold": True}))
        else:
            url, words = resolved_token(m, links)
            item = {"type": "link", "url": url, "text": words} if url else {"type": "text", "text": words}
            els.append(item | extra)
        at = m.end()
    return [*els, *([{"type": "text", "text": text[at:]} | extra] if at < len(text) else [])]


def rich_list(items: list[tuple[int, str]], links: Mapping[str, str]) -> dict[str, Any]:
    groups: list[dict[str, Any]] = []
    for indent, text in items:
        row = {"type": "rich_text_section", "elements": rich_inline(text, links)}
        if groups and groups[-1].get("indent", 0) == indent:
            groups[-1]["elements"].append(row)
        else:
            extra = {"indent": indent} if indent else {}
            groups.append({"type": "rich_text_list", "style": "bullet", "elements": [row]} | extra)
    return {"type": "rich_text", "elements": groups}


def text_blocks(text: str, links: Mapping[str, str], trailing: bool = False) -> list[dict[str, Any]]:
    lines = text.splitlines()
    while lines and not lines[-1].strip():
        lines.pop()
    fenced, in_fence = [], False
    for line in lines:
        flip = line.lstrip().startswith("```") and line.count("```") % 2 == 1
        in_fence = not in_fence if flip else in_fence
        fenced.append(in_fence or flip)
    is_foot = bool(lines) and not fenced[-1] and bool(FOOTER.fullmatch(lines[-1].strip()))
    footer = lines.pop().strip() if is_foot and (any(ln.strip() for ln in lines[:-1]) or trailing) else None
    out: list[dict[str, Any]] = []
    prose, bullets = [], []
    for line, inside in zip(lines, fenced):
        if not inside and (m := BULLET_LINE.match(line)):
            out += sections(mrkdwn("\n".join(prose).strip("\n"), links)) if any(p.strip() for p in prose) else []
            prose.clear()
            bullets.append((len(m[1].expandtabs(2)) // 2, m[2]))
        else:
            out += [rich_list(bullets, links)] if bullets else []
            bullets.clear()
            prose.append(line)
    out += [rich_list(bullets, links)] if bullets else []
    out += sections(mrkdwn("\n".join(prose).strip("\n"), links)) if any(p.strip() for p in prose) else []
    return [*out, *([context(mrkdwn(footer, links))] if footer is not None else [])]


def undo(decision: str) -> dict[str, Any]:
    wired = wire(decision)
    return {"type": "actions", "elements": [button("Undo", f"{ACTION}:{wired}:undo", tagged(decision, wired, "Undo"))]}


def table(table: Table, links: Mapping[str, str]) -> dict[str, Any]:
    def rt(els: list[dict[str, Any]]) -> dict[str, Any]:
        return {"type": "rich_text", "elements": [{"type": "rich_text_section", "elements": els}]}

    head = [rt([{"type": "text", "text": c.strip() or "—", "style": {"bold": True}}]) for c in table.columns]
    rows = [[cell(text, links, rt) for text in row] for row in table.rows]
    return {"type": "table", "column_settings": [{"is_wrapped": True}] * len(table.columns), "rows": [head, *rows]}


def cell(text: str, links: Mapping[str, str], rt: Callable[[list[dict[str, Any]]], dict[str, Any]]) -> dict[str, Any]:
    if not text.strip():
        return {"type": "raw_text", "text": "—"}
    if not (found := [m for m in TOKEN.finditer(text) if not (m["fence"] or m["code"])]):
        return {"type": "raw_text", "text": text}
    elements, at = [], 0
    for match in found:
        elements.append({"type": "text", "text": text[at : match.start()]})
        url, words = resolved_token(match, links)
        elements.append({"type": "link", "url": url, "text": words} if url else {"type": "text", "text": words})
        at = match.end()
    return rt([e for e in [*elements, {"type": "text", "text": text[at:]}] if e["text"]])
