from __future__ import annotations

import asyncio
import bisect
import concurrent.futures
import hashlib
import html
import json
import math
import os
import re
import secrets
import ssl
import threading
import time
import uuid
import zlib
from collections import Counter, defaultdict
from collections.abc import Collection, Coroutine, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, unquote

from ccu import diag
from ccu.ro import read_db

from . import config, effects, hosts, meta, pages, prcard, speak, spend, webhook
from . import run as runner
from .changes import APPROVE, HOLD, PR_ID, Approval, Change, PastQueue, change_id, resolve_change, spawned
from .daemon import STARTING, Daemon, Drives, _first, drive_ask
from .doc import REF, DocError
from .effects import EXECUTORS, Outcome, executor
from .hosts import META, seq
from .log import DriveLog, Log
from .model import WEB, Ask, Decision, Effect, Event, Lane, Post, Record, Ruling, Run, State, Subject, Task, Wait
from .picture import response
from .reduce import (
    HANDLERS, JUDGE_LEASE, MAIN, RULES, UNDO_PASSED, Result, current_task_run, digest, drive_of, lane_of, on, owning,
    route, stopped_msg, task_runs, task_stopped, undo_until,
)
from .run import SECRET, steps, transcript, transcript_source
from .threads import placed

PORT, TOKEN, PAGE, SCAN, HOLD_WAIT, MAX_HELD_TRANSCRIPTS, RUNS_PAGE, RUNS_MAX = (
    41330, b"{{token}}", 200, 5, 30.0, 64, 20, 100
)
BOARD = Path(__file__).parent / "dashboard"
BOARD_ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
}
DASHBOARD_CSP = (
    "default-src 'none'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
    "connect-src 'self'; frame-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
)
PAGE_CSP = "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'"
NOSNIFF = {"X-Content-Type-Options": "nosniff"}
BOARD_HTML_HDRS = {"Content-Security-Policy": DASHBOARD_CSP, "Referrer-Policy": "no-referrer", **NOSNIFF}
PAGE_HTML_HDRS = {"Content-Security-Policy": PAGE_CSP, "Referrer-Policy": "no-referrer", **NOSNIFF}
_SHELL_TOKEN = '    <meta name="ccu-token" content="{{token}}">\n'
_SHELL_TITLE = "<title>ccu — one-drive dashboard</title>"
_SHELL_SCRIPT = '<script type="module" src="app.js" fetchpriority="high"></script>'
_SHELL_STYLE = '<link rel="stylesheet" href="styles.css" />'
CARD_FIELDS = {
    "text": ("text",),
    "story": ("happened", "matters", "rulings"),
    "options": ("options", "recommended", "reason"),
    "table": ("title", "text", "columns", "rows"),
    "visual": ("visual", "source", "caption"),
    "status": ("state", "text"),
    "change": ("change",),
}
RAW_ID = re.compile(
    r"\b(?:ask|task|dec|run|page|lane|post|ruling|apr|chg|hold|undo)-[A-Za-z0-9._-]+\b"
    r"|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+#\d+\b"
    r"|\b(?=[0-9a-fA-F]*[a-fA-F])(?=[0-9a-fA-F]*\d)[0-9a-fA-F]{7,40}\b"
)
RAW_PATH = re.compile(
    r"(?:^|[\s(`\"'\[])(?:~/|\.\.?/|\.[A-Za-z0-9_-]+/|/(?:Users|home|tmp|var|private|etc|opt|srv|mnt|Volumes|root)(?:/|$)|/[A-Za-z0-9._-]+/[A-Za-z0-9._/-]+)"
    r"|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*\.[A-Za-z0-9]{1,6}\b"
    r"|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\b|\$[A-Z_][A-Z0-9_]*"
)
SHA256_RE, PAGE_REF_RE = re.compile(r"[0-9a-f]{64}"), re.compile(r"page-[A-Za-z0-9._-]+")
COALESCE = 0.25
MOMENTS = (
    "kind in ('owner.said', 'decision.answered', 'decide', 'run.ended') or "
    "kind in ('github', 'change.read') and json_extract(data, '$.state') = 'merged'"
    " and json_extract(data, '$.report') is null or "
    "kind = 'change.reported' and json_extract(data, '$.head') is not null"
)
STALE = "Not recorded: this card changed since it was drawn. Read it again, then answer."
FORBIDDEN = "Not recorded: the daemon did not recognize this tab. Reload the page, then answer."
CUSTOM = "Not recorded: custom frames may not send write actions."
UNDONE = "Undo did not apply: the answer changed or this tab is out of date. Save drafts, then reload to see it."
ANSWER_FIELDS = ("drive", "id", "option_id", "revision", "request_id")
APPROVE_FIELDS = ("action", "head", "request_id")
APPROVAL_ACTIONS = {"approve": APPROVE, "hold": HOLD}


_SECRET_CS = ("ghp_", "gho_", "ghs_", "ghu_", "ghr_", "github_pat_", "xoxb-", "xoxp-", "xapp-")
_SECRET_CI = ("token=", "sig=", "signature=", "x-amz-credential=", "authorization", "x-ccu-token")
_SK_RE = re.compile(r"(?:(?<![\w-])|(?<=\\[nrt]))sk-")


def _redact(text: str) -> str:
    if any(k in text for k in _SECRET_CS) or _SK_RE.search(text) is not None:
        return SECRET.sub(r"\1…", text)
    low = text.lower()
    return SECRET.sub(r"\1…", text) if any(k in low for k in _SECRET_CI) else text


class WebError(ValueError): ...


def _json(code: int, payload: Any, *, accept: str = "", redact: bool = False) -> bytes:
    raw = json.dumps(payload, default=sorted)
    body = (_redact(raw) if redact else raw).encode()
    return response(code, body, accept=accept, cache="no-store", headers=NOSNIFF)


core_said = HANDLERS["owner.said"]
core_publish, core_react = EXECUTORS["publish"], EXECUTORS["react"]


def _question_target(state: State, about: str | None) -> tuple[Ask | None, str | None]:
    if not about:
        return None, None
    sub = state.subjects.get(about)
    under = (sub.id[5:] if sub.id.startswith("page-dec-") else sub.about) if isinstance(sub, pages.Page) else sub.about if isinstance(sub, Run) else None
    home = owning(state, about) or (owning(state, under) if under else None)
    lane = (
        (home.lane if home is not None else None)
        or (lane_of(state, about) if isinstance(sub, Decision | Task | Change | Run | Lane) else None)
        or (lane_of(state, under) if under else None)
    )
    return home, lane


@on("owner.said")
def said(state: State, event: Event) -> Result:
    data, about = event.data, event.data.get("about")
    home, lane = _question_target(state, about)
    lane = lane or data.get("lane")
    if lane is None or any(ask.source == event.subject for ask in state.of(Ask)):
        return core_said(state, event)
    wait = Wait(deadline=event.at + JUDGE_LEASE)
    ask = Ask(id=f"ask-{event.seq}", wait=wait, words=data["text"], source=event.subject, about=about)
    return route(state.put(ask), placed(event, home), ask, lane)


@executor("publish")
async def published(id: str, effect: Effect, state: State) -> Outcome:
    if (p := state[effect.data["post"]]).where.startswith(WEB):
        return "post.published", p.id, {"ref": p.where, "drawn": digest(p.doc)}
    return await core_publish(id, effect, state)


@executor("react")
async def reacted(id: str, effect: Effect, state: State) -> Outcome:
    ref, emoji = effect.data["ref"], effect.data["emoji"]
    return ("reacted", ref, {"emoji": emoji}) if ref.startswith(WEB) else await core_react(id, effect, state)


def lane_names(state: State) -> dict[str, str]:
    return {id: pages.lane_name(state, id) for id in (MAIN, META, *(ln.id for ln in state.of(Lane)))}


def run_title(state: State | None, r: Subject | None) -> str | None:
    if not isinstance(r, Run) or not pages.run_titled(r) or not (own := pages.heading(r.title, "", source=r.result)):
        return None
    about = state.subjects.get(r.about) if state else None
    return None if state and isinstance(about, Ask) and pages.answered_card(state, about) is not None else own


def option_id(decision_id: str, option: str | Mapping[str, Any], occurrence: int = 0) -> str:
    return f"opt-{digest([decision_id, option, occurrence])[:16]}"


def decision_options(d: Decision) -> list[dict[str, str]]:
    seen_ids: set[str] = set()
    counts, out = Counter[str](), []
    for b in d.doc.get("blocks", ()):
        if not isinstance(b, Mapping):
            continue
        for o in b.get("options", ()):
            if not isinstance(o, Mapping) or not isinstance(label := o.get("label"), str):
                continue
            raw_id = o.get("id")
            if isinstance(raw_id, str) and (cid := raw_id.strip()) and cid not in seen_ids:
                oid = cid
            else:
                k = digest(o)
                oid = option_id(d.id, o, counts[k])
                counts[k] += 1
            seen_ids.add(oid)
            out.append({"id": oid, "label": label})
    return out


def decision_revision(d: Decision) -> str:
    return f"rev-{digest([d.id, d.doc])[:16]}"


def _origin(state: State, d: Decision) -> Run | None:
    if d.open or d.answer is None or d.answer_seq is None or not isinstance(o := state.subjects.get(d.run or ""), Run):
        return None
    if not hosts.DRIVE.get() and (od := drive_of(state.subjects, o.id)) is not None and (drv := drive_of(state.subjects, d.id)) is not None and od.id != drv.id:
        return None
    return o


def delivered_at(state: State, d: Decision) -> float | None:
    if (o := _origin(state, d)) is None or d.answer_seq not in o.inbox[: o.read]:
        return None
    if isinstance(at := o.read_at.get(str(d.answer_seq)), int | float) and at > 0:
        return float(at)
    # Legacy fallback for pre-read_at runs: answer time gated on confirmed consumption.
    return d.answered_at if d.answered_at and d.answered_at > 0 else 1.0


def _undo_until(state: State, id: str, at: float) -> float | None:
    dl = undo_until(state, id)
    return dl if dl is not None and at < dl else None


def _approval_undo_until(state: State, app: Approval, at: float) -> float | None:
    ch = state.subjects.get(app.change)
    if (
        not isinstance(ch, Change)
        or not ch.open
        or ch.status != "open"
        or ch.approval != app.id
        or not (ch.ready and ch.graded is not None and not (ch.kind or ch.porting))
    ):
        return None
    return _undo_until(state, app.id, at)


def _approval_delivery(state: State, app: Approval) -> dict[str, Any]:
    if (o := _origin(state, app)) is None:
        return {}
    return {"delivered": True} if app.answer_seq in o.inbox[: o.read] else {"waiting_for_run": True} if o.open and app.answer_seq in o.inbox[o.read :] else {}


def citation(state: State, s: Ruling | Record) -> dict[str, Any]:
    r = state.subjects.get(s.id.removeprefix("ruling-")) if isinstance(s, Ruling) else s
    u = f"https://github.com/{r.repo}/blob/{r.commit}/{r.path}" if isinstance(r, Record) and r.repo and r.commit else ""
    base = {"id": s.id} | ({"url": u} if u else {})
    if isinstance(s, Ruling):
        return base | {"kind": "ruling", "words": s.words, "scope": s.scope, "at": s.at, "source": s.source}
    words = w.words if isinstance(w := state.subjects.get(f"ruling-{s.id}"), Ruling) else s.title
    return base | {"kind": s.kind, "title": s.title or s.id, "words": words, "status": s.status, "path": s.path}


def holders(state: State) -> dict[str, set[str]]:
    held: dict[str, set[str]] = defaultdict(set)
    for subject in state.subjects.values():
        for id in subject.wait.until if subject.wait else ():
            held[id].add(subject.id)
    return held


def blocking(held: Mapping[str, set[str]], id: str) -> set[str]:
    return hosts.reachable(held.get(id, ()), lambda u: held.get(u, ()))


def rank(state: State, ask: Ask | None) -> int:
    lanes = [state.subjects.get(id) for id in (ask.lane, *ask.priorities) if id] if ask else []
    return min((lane.rank for lane in lanes if isinstance(lane, Lane)), default=2)


def title(doc: Mapping[str, Any]) -> str:
    if doc.get("title"):
        return doc["title"]
    first = next((t for b in doc.get("blocks", ()) if (t := b.get("text") or b.get("happened") or "").strip()), "")
    return REF.sub(r"\2", first).strip().splitlines()[0] if first else ""


def about_title(state: State | None, id: str | None, names: Mapping[str, str]) -> tuple[str | None, str | None]:
    if not (state and id):
        return None, None
    if isinstance(ask := state.subjects.get(spend.ask_of(state, id) or ""), Ask):
        return ask.id, pages.ask_heading(state, ask, 72)
    return None, names.get(lane) if (lane := spend.lane_of(state, id)) else None


def moment(
    event: Event, state: State | None, names: Mapping[str, str], *, by_source: Mapping[str, Ask] | None = None
) -> dict[str, Any] | None:
    data, subject = event.data, change_id(event.subject)
    ask_id, for_title = about_title(state, subject, names)
    sub = state.subjects.get(subject) if state else None
    match event.kind:
        case "owner.said":
            found = by_source.get(event.subject) if by_source is not None else next((a for a in state.of(Ask) if a.source == event.subject), None) if state else None
            if found is not None and state and (card := pages.answered_card(state, found)) is not None:
                text = f"{pages.ask_heading(state, found, 72)}: {pages.answer_label(card, found.words)}"
                said, ask_id, for_title = {"label": "You decided", "text": text}, card.ask, None
            else:
                said, ask_id, for_title = {"label": "You asked", "text": data["text"]}, found and found.id, None
        case "decision.answered":
            head = state[sub.change].title if isinstance(sub, Approval) else ""
            head = head or (title(sub.doc) if isinstance(sub, Decision) else "")
            ans = pages.answer_label(sub, data["answer"]) if isinstance(sub, Decision) else "answered"
            said = {"label": "You decided", "text": f"{head}: {ans}" if head else ans}
        case "decide" if "doc" in data:
            said = {"label": "Decision opened", "text": title(data["doc"])}
        case "github" | "change.read" if data.get("state") == "merged" and "report" not in data:
            if event.kind == "github" and len(nums := data.get("numbers") or ()) == 1:
                h, t = data.get("head"), data.get("title")
                matched = resolve_change(state, subject, nums[0], head=h, title=t) if state else None
                subject = matched.id if matched else f"{subject}#{nums[0]}"
                ask_id, for_title = about_title(state, subject, names)
                sub = matched or (state.subjects.get(subject) if state else None)
            text = data.get("title") or (sub.title if isinstance(sub, Change) and sub.title else subject)
            said = {"label": "PR merged", "text": text}
        case "change.reported" if "head" in data:
            r = data.get("run")
            rs = state.subjects.get(r) if state and r else None
            if state and PR_ID.fullmatch(subject) and (p := subject.partition("#")):
                rf = about_title(state, r, names)
                at = min(event.at, rs.started) if isinstance(rs, Run) and rs.started is not None else event.at
                same = isinstance(sub, Change) and (
                    sub.open or event.seq <= sub.head_seq or at < sub.active or rf[0] in (None, sub.ask)
                )
                sub = resolve_change(state, p[0], int(p[2]), run=r, head=data.get("head")) or (sub if same else None)
                subject, (ask_id, for_title) = (sub.id, about_title(state, sub.id, names)) if sub else (subject, rf)
            text = (sub.title if isinstance(sub, Change) else None) or run_title(state, rs) or subject
            said = {"label": "PR opened", "text": text}
        case "run.ended" if not (isinstance(sub, Run) and sub.role == "owner"):
            run_sub = sub if isinstance(sub, Run) else None
            role, outcome = pages.role_name(run_sub.role) if run_sub else "Agent", data["outcome"]
            st = "done" if outcome in pages.OK else "stopped" if outcome == "stopped" or data.get("hold") else "failed"
            res = data.get("result") or (run_sub.result if run_sub else None)
            about = state.subjects.get(run_sub.about) if state and run_sub else None
            task = pages.heading(about.title, about.brief) if isinstance(about, Task) else None
            done = run_title(state, run_sub) or task or for_title or "Turn completed"
            paid = run_sub.dollars if run_sub else data.get("dollars", 0.0)
            body = res.strip() if st != "done" and isinstance(res, str) else ""
            tail = SECRET.sub(r"\1…", body.removeprefix(f"{outcome}: ")[-2000:]) if "\n" in body else ""
            reason = None if st == "done" else f"{outcome}: {tail}" if tail else pages.failure(outcome, res)
            lbl = f"{role} {'finished' if st == 'done' else st}"
            said = {"label": lbl, "status": st, "dollars": paid, "text": done} | ({"reason": reason} if reason else {})
        case _:
            return None
    kind = "merged" if event.kind in ("github", "change.read") else event.kind
    extra = {k: v for k, v in (("ask", ask_id), ("for_title", for_title)) if v}
    return {"seq": event.seq, "at": event.at, "kind": kind, "subject": subject} | extra | said


def _walk_refs(ro: Log, subs: dict[str, Subject], *, depth: int = 8, seen: set[str] | None = None) -> None:
    seen, fresh = set() if seen is None else seen, list[Subject]()
    for _ in range(depth):
        need: list[str] = []
        for sid, s in list(subs.items()):
            if sid in seen:
                continue
            seen.add(sid)
            fresh.append(s)
            for attr in ("about", "ask", "parent", "lane", "change"):
                if isinstance(v := getattr(s, attr, None), str) and v and v not in subs:
                    need.append(v)
            if isinstance(s, Run):
                need.extend(a for a in s.asks if a not in subs)
        if not need:
            break
        subs.update(ro.by_ids(need))
    for s in fresh:
        if isinstance(s, Ask) and not s.open and isinstance(subs.get(s.about or ""), Decision):
            subs.update(ro.has_non_meta_ref(s.id))


def _load_lane_names(ro: Log, subs: dict[str, Subject], lane_ids: Iterable[str]) -> None:
    need = [lid for lid in dict.fromkeys(lane_ids) if lid not in (MAIN, META) and not (isinstance(ln := subs.get(lid), Lane) and ln.context)]
    if need:
        subs.update(ro.by_ids(lid.removeprefix("lane-") for lid in need))
        subs.update(ro.lane_name_asks(need))
        subs.update(ro.prioritized_asks())


def _load_posts(ro: Log, subs: dict[str, Subject], abouts: Iterable[str]) -> None:
    if ids := [a for a in abouts if a]:
        subs.update(ro.by_field("about", ids, ("Post",)))


def _load_page_deps(ro: Log, subs: dict[str, Subject], pgs: Iterable[Subject]) -> None:
    if not (loaded := [p for p in pgs if isinstance(p, pages.Page)]):
        return
    targets = [x for p in loaded for x in (p.id.removeprefix("page-"), p.about) if x and x not in subs]
    if spend.BUDGET not in subs:
        targets.append(spend.BUDGET)
    if targets:
        subs.update(ro.by_ids(targets))
    chs = [s.change for s in subs.values() if isinstance(s, Approval) and s.change and s.change not in subs]
    chs += [
        b["change"]
        for s in subs.values()
        if isinstance(s, Decision) and not s.open
        for b in s.doc.get("blocks") or ()
        if isinstance(b, Mapping) and b.get("kind") == "change" and isinstance(b.get("change"), str) and b["change"] not in subs
    ]
    if chs:
        subs.update(ro.by_ids(dict.fromkeys(chs)))
    if asks := [s.ask for s in subs.values() if isinstance(s, Change) and s.ask and s.ask not in subs]:
        _load_ask_chains(ro, subs, asks)
    _load_posts(ro, subs, (x for p in loaded for x in (p.id, p.id.removeprefix("page-"), p.about)))
    if any(isinstance(s, Decision) and not s.open and s.answer is None and s.closed is None for s in subs.values()):
        subs.update(ro.by_kind("Post"))


def _short_authored(val: Any) -> str | None:
    if not isinstance(val, str) or "\n" in val or "\r" in val:
        return None
    t = " ".join(REF.sub(r"\2", val).split())
    return None if not t or len(t) > 60 or t.endswith(("…", "...")) or RAW_ID.search(t) or RAW_PATH.search(t) else t


def _human_slug(val: Any) -> str | None:
    s = val.strip() if isinstance(val, str) else ""
    if not s or s in (MAIN, META) or s.startswith("lane-") or RAW_ID.search(s) or not any(c.isalpha() for c in s):
        return None
    lbl = " ".join(s.replace("-", " ").replace("_", " ").split())
    return (lbl[:1].upper() + lbl[1:] if lbl.islower() else lbl) if lbl and len(lbl) <= 60 else None


def _drive_root(state: State, drive_id: str) -> Ask | None:
    if isinstance(s := state.subjects.get(drive_id), Ask) and not s.deleted:
        return s
    asks = [a for a in state.of(Ask) if not a.deleted]
    roots = [a for a in asks if a.parent is None]
    pool = next((p for p in ([a for a in roots if a.mail], [a for a in roots if a.deliverable], roots, asks) if p), ())
    return min(pool, key=lambda a: (seq(a.id), a.id), default=None)


def _drive_name(state: State, drive_id: str, root: Ask | None) -> str:
    if root is None:
        return _human_slug(drive_id) or drive_id
    if root.title_digest == "manual" and (t := pages.short(root.title or "", 60)) and not RAW_ID.fullmatch(t):
        return t
    ln = state.subjects.get(root.lane) if root.lane else None
    pa, pl = state.subjects.get(f"page-{root.id}"), state.subjects.get(f"page-{root.lane}") if root.lane else None
    proj = None if isinstance(root.project, str) and root.project.startswith("lane-") else root.project
    ctx = ln.context.partition(":")[2].strip("/").rsplit("/", 1)[-1] if isinstance(ln, Lane) and ln.context and ":" in ln.context else None
    cands = (
        *map(_short_authored, (root.title, getattr(pa, "title", None) if isinstance(pa, pages.Page) else None, getattr(pl, "title", None) if isinstance(pl, pages.Page) else None, ln.title if isinstance(ln, Lane) else None, proj, root.deliverable)),
        _human_slug(ctx),
        _human_slug(root.lane),
        *(t for raw in (root.title, root.deliverable, root.words) if raw and (t := pages.short(raw, 60)) and not RAW_ID.fullmatch(t)),
    )
    return next((c for c in cands if c), "Untitled drive")


def _in_drive_asks(state: State, ask_id: str | None) -> bool:
    seen: set[str] = set()
    cur = ask_id
    while isinstance(cur, str) and cur and cur not in seen:
        seen.add(cur)
        a = state.subjects.get(cur)
        if not isinstance(a, Ask) or a.deleted:
            return False
        if a.parent is None:
            return True
        cur = a.parent
    return False


def _drive_core(
    drive_id: str, state: State, *, inert: bool = False, root_open: bool | None = None
) -> tuple[Any, ...]:
    root, posts = _drive_root(state, drive_id), pages.posts_by(state)
    decs = sorted(
        (d for d in state.of(Decision) if d.open and not isinstance(d, Approval | PastQueue) and not pages.rejected(state, d, posts)),
        key=lambda d: (seq(d.id), d.id),
    )
    apps = [
        (c, a)
        for c in state.live(Change)
        if _in_drive_asks(state, c.ask)
        and c.approval
        and isinstance(a := state.subjects.get(c.approval), Approval)
        and a.open
        and not pages.rejected(state, a, posts)
    ]
    has_ctrl = bool(apps) or any(d.open for d in state.of(PastQueue))
    open_runs = [r for r in state.live(Run) if r.role != "judge"]
    running, open_tasks, ctrl_ids = [r for r in open_runs if r.held is None], list(state.live(Task)), {c.id for c, _ in apps}
    has_work = bool(open_tasks or open_runs or any(c.id not in ctrl_ids and _in_drive_asks(state, c.ask) for c in state.live(Change)))
    is_root_open = root_open if root_open is not None else bool(root and root.open) or any(a.open for a in state.of(Ask) if not a.deleted)
    paused = any(ln.paused is not None for ln in state.of(Lane))
    if inert:
        st, active = "done", False
    elif paused:
        st, active = "paused", False
    else:
        st = "waiting on you" if decs else "approval waiting" if has_ctrl else "done" if not is_root_open and not has_work else "idle" if not has_work else "held" if open_runs and all(r.held is not None for r in open_runs) else "working"
        active = bool(decs or has_ctrl or has_work or is_root_open)
    return _drive_name(state, drive_id, root), posts, decs, apps, running, open_tasks, st, active


def drive_summary(drive_id: str, state: State, *, inert: bool = False, root_open: bool | None = None) -> dict[str, Any]:
    name, _, decs, _, running, _, st, active = _drive_core(drive_id, state, inert=inert, root_open=root_open)
    return {"id": drive_id, "name": name, "state": st, "waiting": len(decs), "running_count": len(running), "active": active}


def _collect_targets(payload: Any) -> list[str]:
    found: dict[str, None] = {}
    for t, _ in REF.findall(json.dumps(payload, ensure_ascii=False, default=sorted)):
        found.setdefault(t, None)

    def walk(node: Any) -> None:
        if isinstance(node, Mapping):
            if node.get("kind") == "links":
                for it in node.get("items") or ():
                    if isinstance(it, Mapping) and not it.get("href") and not it.get("url") and isinstance(t := it.get("target"), str) and t.strip():
                        found.setdefault(t.strip(), None)
            for v in node.values():
                walk(v)
        elif isinstance(node, list | tuple):
            for v in node:
                walk(v)

    walk(payload)
    return list(found)


def _page_ref_id(target: str) -> str:
    raw = target.removeprefix("#/page/")
    return raw if raw.startswith("page-") else f"page-{raw}"


def _page_href(pid: str, drive_id: str | None) -> str:
    return f"/api/pages/{pid}?drive={quote(drive_id, safe='')}" if drive_id else f"/api/pages/{pid}"


def _board_href(
    target: str,
    state: State,
    posts: Mapping[str, Sequence[Post]],
    *,
    archived: Mapping[str, tuple[str, Subject]] | None = None,
    drive_id: str | None = None,
) -> str | None:
    if target.startswith("https://"):
        return target
    pid = _page_ref_id(target)
    if PAGE_REF_RE.fullmatch(pid) and isinstance(p := state.subjects.get(pid), pages.Page) and not pages.withdrawn(state, p, posts):
        return _page_href(pid, drive_id)
    if archived and drive_id and (found := archived.get(target)) is not None and isinstance(found[1], Ruling | Record):
        return f"/api/drives/{quote(drive_id, safe='')}/citations/{quote(target, safe='')}"
    return None


def _scoped_links(
    state: State,
    posts: Mapping[str, Sequence[Post]],
    payload: Any,
    *,
    archived: Mapping[str, tuple[str, Subject]] | None = None,
    drive_id: str | None = None,
) -> dict[str, str | None]:
    return {t: _board_href(t, state, posts, archived=archived, drive_id=drive_id) for t in _collect_targets(payload)}


def _load_archived_refs(ro: Log, subs: Mapping[str, Subject], payload: Any) -> dict[str, tuple[str, Subject]]:
    missing = [
        t
        for t in _collect_targets(payload)
        if not t.startswith("https://") and t not in subs and _page_ref_id(t) not in subs
    ]
    return ro.archived_citations(missing) if missing else {}


def _load_ref_pages(ro: Log, subs: dict[str, Subject], payload: Any) -> None:
    pids = [
        pid
        for t in _collect_targets(payload)
        if not t.startswith("https://") and PAGE_REF_RE.fullmatch(pid := _page_ref_id(t)) and pid not in subs
    ]
    if pids:
        loaded = ro.by_ids(pids)
        subs.update(loaded)
        _load_page_deps(ro, subs, loaded.values())


def _live_decision_href(
    state: State, pg: pages.Page, posts: Mapping[str, Sequence[Post]], drive_id: str | None
) -> str | None:
    if not drive_id:
        return None
    dec_id = pg.id.removeprefix("page-") if pg.id.startswith("page-dec-") else pg.about
    dec = state.subjects.get(dec_id)
    if isinstance(dec, Decision) and not isinstance(dec, Approval | PastQueue) and dec.open and not pages.rejected(state, dec, posts):
        return f"/#/drives/{quote(drive_id, safe='')}/decisions/{quote(dec.id, safe='')}"
    return None


def _card_blocks(state: State, d: Decision, posts: Mapping[str, Sequence[Post]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for b in (b for b in d.doc.get("blocks") or () if isinstance(b, Mapping)):
        if fields := CARD_FIELDS.get(kind := b.get("kind") or ""):
            blk = {k: b[k] for k in ("kind", *fields) if k in b}
            if "options" in blk:
                blk["options"] = [{k: o[k] for k in ("label", "detail", "cost") if k in o} for o in blk["options"] if isinstance(o, Mapping)]
            elif kind == "change":
                ch = state.subjects.get(cid) if isinstance(cid := b.get("change"), str) else None
                if isinstance(ch, Change) and _in_drive_asks(state, ch.ask):
                    app = _exact_approval(state, ch, posts) or (d if isinstance(d, Approval) and d.change == ch.id else None)
                    blk["change_detail"] = _change_detail(ch, app)
                else:
                    blk["change_detail"] = None
            out.append(blk)
    return out


def _stored_live_block(b: Mapping[str, Any], drive_id: str | None) -> tuple[dict[str, Any], tuple[str, str] | None]:
    if not pages.live_list_block(b):
        return dict(b), None
    title_val = b["title"].strip() if isinstance(b.get("title"), str) and b["title"].strip() else b["kind"].capitalize()
    intro = f"{b['text'].strip()}\n\n" if isinstance(b.get("text"), str) and b["text"].strip() else ""
    if not drive_id:
        body, link_pair = f"{intro}Live {b['kind']} list is unavailable on this page.", None
    else:
        key = f"drive-list:{drive_id}"
        body, link_pair = f"{intro}View live {b['kind']} on {{{key}|this drive's list}}.", (key, f"/#/drives/{quote(drive_id, safe='')}")
    out = {k: b[k] for k in ("id", "fold", "group", "tab") if k in b}
    return out | {"kind": "callout", "tone": "info", "title": title_val, "text": body}, link_pair


def _page_content_bytes(
    state: State,
    pg: pages.Page,
    posts: Mapping[str, Sequence[Post]],
    *,
    archived: Mapping[str, tuple[str, Subject]] | None = None,
    drive_id: str | None = None,
    standalone: bool = False,
    at: float = 0.0,
    inert: bool = False,
) -> tuple[bytes, str] | None:
    dec_id = pg.id.removeprefix("page-") if pg.id.startswith("page-dec-") else pg.about
    dec_sub = state.subjects.get(dec_id)
    withdrawn_reason = pages.closed_line(state, dec_sub, at, posts) if isinstance(dec_sub, Decision) else None
    answered_line = pages.answered_line(state, dec_sub, at, posts) if isinstance(dec_sub, Decision) else None
    closed_card = isinstance(dec_sub, Decision) and (withdrawn_reason is not None or answered_line is not None)
    card_blks = _card_blocks(state, dec_sub, posts) if closed_card else []
    head = pg.head or {}
    story = s.strip() if isinstance(s := head.get("summary"), str) and s.strip() else None
    rg = head.get("glance") if isinstance(head.get("glance"), Mapping) else None
    glance = {k: v.strip() for k in ("tone", "status", "next", "changed", "why") if rg and isinstance(v := rg.get(k), str) and v.strip()} or None
    page_blks: list[dict[str, Any]] = []
    live_links: dict[str, str] = {}
    for raw_b in pg.blocks:
        blk, lp = _stored_live_block(raw_b, drive_id) if isinstance(raw_b, Mapping) else (raw_b, None)
        page_blks.append(blk)
        if lp is not None:
            live_links[lp[0]] = lp[1]
    if not standalone and not (page_blks or story or glance or card_blks or withdrawn_reason or answered_line):
        return None
    link_src: list[Any] = [page_blks, story, glance]
    if card_blks:
        link_src.append([{k: v for k, v in b.items() if k != "change_detail"} for b in card_blks])
        link_src.extend(b["change_detail"] for b in card_blks if b.get("change_detail"))
    links = _scoped_links(state, posts, link_src, archived=archived, drive_id=drive_id) | live_links
    dec_title = (title(dec_sub.doc) or dec_sub.title or "").strip() if isinstance(dec_sub, Decision) else ""
    pg_title = pg.title or dec_title or pg.id
    norm_t = lambda s: " ".join(REF.sub(r"\2", s).split()).casefold()
    card_title = dec_title if closed_card and dec_title and norm_t(dec_title) != norm_t(pg_title) else None
    body: dict[str, Any] = {
        "page_blocks": page_blks,
        "story": story,
        "glance": glance,
        "links": links,
        **({"card_title": card_title} if card_title else {}),
        **({"card_blocks": card_blks} if card_blks else {}),
        **({"withdrawn_reason": withdrawn_reason} if withdrawn_reason else {}),
        **({"answered_line": answered_line} if answered_line else {}),
    }
    live_href = _live_decision_href(state, pg, posts, drive_id) if standalone and not inert else None
    meta_top = {"id": pg.id, "title": pg_title} | ({"live_decision_href": live_href} if live_href else {})
    payload = (meta_top | body) if standalone else body
    raw = _redact(json.dumps(payload, separators=(",", ":"), ensure_ascii=False, default=sorted)).encode("utf-8")
    return raw, hashlib.sha256(raw).hexdigest()


def _doc_recommendation(d: Decision | None) -> tuple[str | None, str | None]:
    if d is None or not isinstance(d.doc, Mapping):
        return None, None
    for b in d.doc.get("blocks") or ():
        if isinstance(b, Mapping) and b.get("kind") == "options":
            opts = decision_options(d)
            labels, by_id = {o["label"] for o in opts}, {o["id"]: o["label"] for o in opts}
            rec = b.get("recommended")
            lbl = rec if isinstance(rec, str) and rec in labels else by_id.get(rec) if isinstance(rec, str) else None
            return (lbl if isinstance(lbl, str) and lbl.strip() else None), (r.strip() if isinstance(r := b.get("reason"), str) and r.strip() else None)
    return None, None


def _exact_approval(state: State, ch: Change, posts: Mapping[str, Sequence[Post]]) -> Approval | None:
    if not ch.open or ch.status != "open" or not ch.head or not ch.approval or ch.approval != f"{ch.id}@{ch.head[:7]}":
        return None
    app = state.subjects.get(ch.approval)
    return app if isinstance(app, Approval) and app.open and app.change == ch.id and not pages.rejected(state, app, posts) else None


def _change_detail(ch: Change, app: Approval | None = None) -> dict[str, Any]:
    sub = lambda s: SECRET.sub(r"\1…", s)
    raw = prcard.row(ch.prs[0])
    rec, reason = _doc_recommendation(app)
    return {
        "title": sub(ch.title) if isinstance(ch.title, str) else "",
        "body": sub(ch.body) if isinstance(ch.body, str) else "",
        "sections": {k: sub(v) for k in ("title", "description", "staging") if isinstance(v := raw.get(k), str) and v},
        "files": [sub(f) for f in ch.files if isinstance(f, str)],
        "checks": {sub(k): sub(v) for k, v in ch.checks.items() if isinstance(k, str) and isinstance(v, str)},
        "base": sub(ch.base) if isinstance(ch.base, str) else "",
        "branch": sub(ch.branch) if isinstance(ch.branch, str) else "",
        "url": sub(ch.url) if isinstance(ch.url, str) else "",
        "recommended": sub(rec) if rec is not None else None,
        "reason": sub(reason) if reason is not None else None,
    }


def _decision_detail(
    drive_id: str,
    state: State,
    d: Decision,
    posts: Mapping[str, Sequence[Post]],
    held: Mapping[str, set[str]],
    *,
    archived: Mapping[str, tuple[str, Subject]] | None = None,
    deferred_pages: Collection[str] = (),
) -> dict[str, Any]:
    cell = lambda v: v.strip() if isinstance(v, str) else str(v) if isinstance(v, int | float) and not isinstance(v, bool) else ""
    norm = lambda s: " ".join(s.strip().strip("`*_").split()).casefold()
    notes, opt_items, card_blks, rec, reason, seen_opts = defaultdict(list), [], _card_blocks(state, d, posts), None, None, False
    for b in (b for b in d.doc.get("blocks") or () if isinstance(b, Mapping)):
        kind = b.get("kind") or ""
        if kind == "options" and not seen_opts:
            seen_opts, opt_items = True, [o for o in b.get("options") or () if isinstance(o, Mapping) and isinstance(o.get("label"), str)]
            rec, reason = b.get("recommended"), r.strip() if isinstance(r := b.get("reason"), str) and r.strip() else None
        elif kind == "table":
            cols = [cell(c) for c in b.get("columns") or ()]
            for row in ([cell(c) for c in r] for r in b.get("rows") or () if isinstance(r, list | tuple) and r):
                if k := norm(row[0]):
                    notes[k].extend(f"{cols[i]}: {v}" if i < len(cols) and cols[i] else v for i, v in enumerate(row[1:], 1) if v)
    options = decision_options(d)
    consequences = {
        o["label"]: "; ".join([
            *(v.strip() for v in (o.get("detail"),) if isinstance(v, str) and v.strip()),
            *(f"Cost: {c.strip()}" for c in (o.get("cost"),) if isinstance(c, str) and c.strip()),
            *notes.get(norm(o["label"]), ()),
        ]) or None
        for o in opt_items
    }
    labels, by_id = {o["label"] for o in options}, {o["id"]: o["label"] for o in options}
    rec_label = rec if isinstance(rec, str) and rec in labels else by_id.get(rec) if isinstance(rec, str) else None
    pg_id = f"page-{d.id}"
    if pg_id in deferred_pages:
        pg, split, page_content_url, page_deferred = None, None, None, True
    else:
        pg = p if isinstance(p := state.subjects.get(pg_id), pages.Page) and not pages.withdrawn(state, p, posts) else None
        split = _page_content_bytes(state, pg, posts, archived=archived, drive_id=drive_id) if pg else None
        page_content_url = f"/api/drives/{quote(drive_id, safe='')}/pages/{quote(pg.id, safe='')}/{split[1]}" if pg and split else None
        page_deferred = False
    since = int(min(p.at for p in ps)) if (ps := posts.get(d.id)) else None
    bkinds = (
        (Change, 0, lambda s: s.title or "A pull request"),
        (Task, 1, lambda s: pages.heading(s.advances or s.title, s.advances or s.brief, 60) or "A task"),
        (Decision, 2, lambda s: title(s.doc) or s.title or ("A pull request approval" if isinstance(s, Approval) else "A decision")),
    )
    b_rows = sorted((n, s.id, fn(s)) for i in blocking(held, d.id) for cls, n, fn in bkinds if isinstance(s := state.subjects.get(i), cls))
    out = {
        "id": d.id,
        "ask": d.ask,
        "title": title(d.doc) or d.title or "",
        "since": since,
        "options": options,
        "recommended": rec_label,
        "revision": decision_revision(d),
        "blockers": [{"id": i, "title": lbl} for _, i, lbl in b_rows],
        "bundle": None,
        "reason": reason,
        "consequences": consequences,
        "page_url": _page_href(pg.id, drive_id) if pg and split else None,
        "page_content_url": page_content_url,
        "card_blocks": card_blks,
        "links": _scoped_links(
            state,
            posts,
            [{k: v for k, v in b.items() if k != "change_detail"} for b in card_blks],
            archived=archived,
            drive_id=drive_id,
        ),
    }
    if page_deferred:
        out["page_deferred"] = True
    return out


_UNSET: Any = object()


def _drive_progress(tasks: Iterable[Task]) -> dict[str, int] | None:
    nodes = [t for t in tasks if t.needs.get("node") in ("work", "check", "review")]
    passed = {(t.ask, t.needs.get("work"), t.needs.get("node"), t.needs.get("check_id")) for t in nodes if t.outcome == "ok"}
    proven = remaining = 0
    for t in nodes:
        if t.needs.get("node") != "work" or t.needs.get("dropped"):
            continue
        for c in t.needs.get("criteria") or ():
            proof = (t.ask, t.id, "check", c["check"]) if "check" in c else (t.ask, t.id, "review", None)
            if proof in passed:
                proven += 1
            else:
                remaining += 1
    return {"proven": proven, "remaining": remaining} if proven or remaining else None


def _approval_eligible(state: State, ch: Change, app: Approval, *, writable: bool) -> bool:
    ln = state.subjects.get(ch.lane)
    return (
        writable
        and isinstance(ln, Lane)
        and ln.stopped is None
        and ln.paused is None
        and bool(ch.head)
        and ch.read == ch.head
        and ch.approval == app.id
        and app.id == f"{ch.id}@{ch.head[:7]}"
        and not stopped_msg(state.subjects, app.id)
    )


def _ask_coordinator(state: State, drive_id: str, *, writable: bool) -> str | None:
    if not writable or (drv := drive_ask(state, drive_id)) is None or not (drv.open and drv.mail and drv.lane):
        return None
    return None if stopped_msg(state.subjects, drv.lane) else drv.lane


def _question_lane(state: State, drive_id: str, about: str | None) -> str | None:
    if about is not None:
        sub = state.subjects.get(about)
        if not isinstance(sub, Ask | Decision | Change | Task | Run | pages.Page | Lane):
            return None
        if (isinstance(sub, Ask) and sub.deleted) or (isinstance(sub, Decision) and pages.rejected(state, sub)):
            return None
        if isinstance(sub, pages.Page) and pages.withdrawn(state, sub):
            return None
        _, lane = _question_target(state, about)
        if lane is not None:
            ln = state.subjects.get(lane)
            return ln.id if isinstance(ln, Lane) and ln.stopped is None else None
    if (root := _drive_root(state, drive_id)) is not None and root.lane:
        ln = state.subjects.get(root.lane)
        return ln.id if isinstance(ln, Lane) and ln.stopped is None else None
    lanes = sorted((ln for ln in state.of(Lane) if ln.stopped is None), key=lambda ln: (seq(ln.id), ln.id))
    return lanes[0].id if lanes else None


def _queued_stop_eligible(state: State, t: Task, *, writable: bool) -> bool:
    return writable and t.open and t.role != "parent" and not task_runs(state.subjects, t.id)


def _queued_stoppable(state: State, *, writable: bool) -> list[dict[str, str]]:
    return [
        {"task": t.id, "title": pages.heading(t.title, t.advances or t.needs.get("item") or t.brief, 120)}
        for t in state.live(Task)
        if _queued_stop_eligible(state, t, writable=writable)
    ]


def _post_text(doc: Mapping[str, Any]) -> str:
    try:
        return speak.flat(doc).strip()
    except DocError:
        return title(doc).strip()


def _drive_questions(
    state: State, posts: Mapping[str, Sequence[Post]], receipts: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    by_to: dict[str, list[Post]] = defaultdict(list)
    for p in state.of(Post):
        if p.to:
            by_to[p.to].append(p)
    rows: list[dict[str, Any]] = []
    for rec in sorted(receipts, key=lambda r: (r.get("seq", 0), r.get("request_id", ""))):
        req_id, ask_id = rec.get("request_id"), rec.get("ask")
        if not isinstance(req_id, str) or not req_id:
            continue
        ask = state.subjects.get(ask_id) if isinstance(ask_id, str) else None
        if isinstance(ask, Ask) and ask.deleted:
            continue
        src, about, text = (ask.source, ask.about, ask.words) if isinstance(ask, Ask) else (rec.get("source"), rec.get("about"), rec.get("text", ""))
        cand = {
            p.id: p
            for p in (*(posts.get(ask_id, ()) if isinstance(ask_id, str) else ()), *(by_to.get(src, ()) if isinstance(src, str) else ()))
            if p.ref and not (p.gone or p.folded or p.returned)
        }
        sup = {p.supersedes for p in cand.values() if p.supersedes}
        live = sorted((p for p in cand.values() if p.id not in sup), key=lambda p: (p.at, seq(p.id), p.id))
        reply = "\n\n".join(t for p in live if (t := _post_text(p.doc)))
        row: dict[str, Any] = {"request_id": req_id, "text": text}
        if isinstance(about, str) and about:
            row["about"] = about
        if reply:
            row["reply"] = reply
        rows.append(row)
    return rows


def _load_questions(ro: Log, subs: dict[str, Subject]) -> list[dict[str, Any]]:
    recs = ro.receipts("question")
    if not recs:
        return []
    q_asks = [r["ask"] for r in recs if isinstance(r.get("ask"), str)]
    q_sources = [r["source"] for r in recs if isinstance(r.get("source"), str)]
    if missing := [i for i in q_asks if i not in subs]:
        subs.update(ro.by_ids(missing))
    if q_asks:
        subs.update(ro.by_field("about", q_asks, ("Post",)))
    if q_sources:
        subs.update(ro.by_field("to", q_sources, ("Post",)))
    return recs


def _stop_eligible(state: State, r: Run, *, writable: bool) -> bool:
    t = state.subjects.get(r.about)
    return (
        writable
        and r.open
        and r.held is None
        and r.role not in ("owner", "judge")
        and not task_stopped(state, r)
        and isinstance(t, Task)
        and t.open
        and t.role != "parent"
        and current_task_run(state.subjects, t) == r
    )


def _run_label(subjects: Mapping[str, Subject], r: Run) -> str:
    t = subjects.get(r.about)
    tc = (t.title, t.advances, t.needs.get("item"), t.brief) if isinstance(t, Task) else ()
    return next((pages.short(v, 120) for v in (r.title, *tc, pages.role_name(r.role)) if isinstance(v, str) and v.strip()), "A run")


def _run_step(r: Run) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if r.progress and (p := " ".join(r.progress.split())):
        out["progress"] = _redact(p)
    if r.stepped is not None and r.stepped > 0:
        out["stepped"] = r.stepped
    return out


def _parse_runs_cursor(raw: str) -> tuple[float, str] | None:
    ts_s, sep, rid = raw.partition(":")
    if not sep or not rid or "\x00" in rid:
        return None
    try:
        ts = float(ts_s)
    except ValueError:
        return None
    return (ts, rid) if math.isfinite(ts) else None


def _spend_today(state: State, at: float) -> dict[str, Any]:
    zone = spend.budget(state).zone
    today_runs = spend.spent(state, at, zone)
    usd = float(sum((Decimal(str(r.dollars)) for r in today_runs if r.held is None and r.dollars > 0), Decimal("0")))
    return {"usd": usd, "window": "today Pacific" if zone == "America/Los_Angeles" else f"today {zone}", "zone": zone}


def _spend_today_ro(ro: Log, subs: Mapping[str, Subject], at: float, zone: str) -> dict[str, Any]:
    start, end = spend.bounds(at, zone)
    live = sum(
        (
            Decimal(str(r.dollars))
            for r in subs.values()
            if isinstance(r, Run) and r.open and r.held is None and r.dollars > 0 and (r.finished is None or start <= r.finished < end)
        ),
        Decimal("0"),
    )
    return {"usd": float(ro.spend_finished(start, end) + live), "window": "today Pacific" if zone == "America/Los_Angeles" else f"today {zone}", "zone": zone}


def _load_drive_root(ro: Log, subs: dict[str, Subject], drive_id: str) -> Ask | None:
    if drive_id not in subs:
        subs.update(ro.by_ids((drive_id,)))
    if isinstance(s := subs.get(drive_id), Ask) and not s.deleted:
        return s
    if diag.ENABLED and (sub := diag.current_subspan()) is not None:
        sub["root_fallback_asks"] = sub.get("root_fallback_asks", 0) + 1
    subs.update(ro.by_kind("Ask"))
    return _drive_root(_LiteState(ro.order_subs(subs), 0), drive_id)  # type: ignore[arg-type]


def _load_ask_chains(ro: Log, subs: dict[str, Subject], ask_ids: Iterable[str | None]) -> None:
    seen: set[str] = set()
    cur = [aid for aid in dict.fromkeys(ask_ids) if isinstance(aid, str) and aid]
    while cur:
        missing, nxt = list[str](), list[str]()
        for aid in cur:
            if aid in seen:
                continue
            seen.add(aid)
            if (sub := subs.get(aid)) is None:
                missing.append(aid)
            elif isinstance(sub, Ask) and sub.parent and sub.parent not in seen:
                nxt.append(sub.parent)
        if missing:
            loaded = ro.by_ids(missing)
            subs.update(loaded)
            nxt.extend(a.parent for a in loaded.values() if isinstance(a, Ask) and a.parent and a.parent not in seen)
        cur = nxt


class _LiteState:
    __slots__ = ("subjects", "seq", "_by_type")

    def __init__(self, subjects: Mapping[str, Subject], seq: int) -> None:
        self.subjects, self.seq, self._by_type = subjects, seq, {}

    def __getitem__(self, id: str) -> Subject:
        return self.subjects[id]

    def of[T: Subject](self, cls: type[T]) -> list[T]:
        if (got := self._by_type.get(cls)) is None:
            got = self._by_type[cls] = [s for s in self.subjects.values() if isinstance(s, cls)]
        return got

    def live[T: Subject](self, cls: type[T]) -> list[T]:
        return [s for s in self.of(cls) if s.open]

    def linked(self, kind: str, key: str) -> set[str]:
        if kind == "of_ask":
            return {s.id for s in self.subjects.values() if getattr(s, "ask", None) == key}
        if kind == "post_ok":
            return {p.id for p in self.of(Post) if p.about == key and not p.returned}
        if kind == "post_ret":
            return {p.id for p in self.of(Post) if p.about == key and p.returned}
        if kind == "post_live":
            return {p.id for p in self.of(Post) if p.about == key and (p.ref or p.open)}
        if kind == "page_about":
            return {p.id for p in self.of(pages.Page) if p.about == key}
        if kind == "teardown_work":
            return {
                t.id
                for t in self.of(Task)
                if t.lane == key and t.needs.get("node") == "work" and t.needs.get("teardown") and not t.needs.get("dropped")
            }
        if kind == "run_of":
            return {r.id for r in self.of(Run) if r.about == key}
        if kind == "run_about":
            return {r.id for r in self.live(Run) if r.role != "judge" and r.about == key}
        if kind == "live_run":
            return {r.id for r in self.live(Run) if r.held is None}
        if kind == "ask_mail_any":
            return {a.id for a in self.of(Ask) if a.mail}
        raise ValueError(f"unsupported lite link kind: {kind!r}")


def drive_detail(
    drive_id: str,
    state: State,
    at: float,
    hist: Mapping[str, Any],
    *,
    inert: bool = False,
    archived: Mapping[str, tuple[str, Subject]] | None = None,
    has_finished_runs: bool | None = None,
    question_receipts: Sequence[Mapping[str, Any]] = (),
    deferred_pages: Collection[str] = (),
    counts: Mapping[str, int] | None = None,
    spend_info: Mapping[str, Any] | None = None,
    progress: Any = _UNSET,
    past_decs: Sequence[Decision] | None = None,
) -> dict[str, Any]:
    name, posts, decs, apps, running_runs, open_tasks, st, active = _drive_core(drive_id, state, inert=inert)
    held, writable = holders(state), not inert and not any(ln.paused is not None for ln in state.of(Lane))
    decisions = [
        _decision_detail(drive_id, state, d, posts, held, archived=archived, deferred_pages=deferred_pages)
        for d in decs
    ]
    approvals = [
        {
            "id": c.id,
            "title": c.title or c.id,
            "head": c.head,
            "checks": c.verdict or "pending",
            "approval": a.id,
            "lane": c.lane,
            "actions": ["approve", "hold"] if _approval_eligible(state, c, a, writable=writable) else [],
        }
        for c, a in apps
    ]
    running = [
        {
            "id": r.id,
            "title": _run_label(state.subjects, r),
            "about": r.about,
            "role": r.role,
            "model": spend.model_of(r),
            "started": r.started if isinstance(r.started, int | float) and r.started > 0 else None,
        }
        | _run_step(r)
        for r in running_runs
    ]
    running_tasks = {r.about for r in running_runs}
    live_runs = state.live(Run)
    runs_by_task, occ = pages.grouped(live_runs, lambda r: r.about), hosts.occupancy(state, live_runs)
    work = [
        {
            "id": t.id,
            "title": pages.heading(t.title, t.advances or t.needs.get("item") or t.brief, 120),
            "status": "working" if t.id in running_tasks else "queued",
            **({"wait_reason": wr} if t.id not in running_tasks and (wr := pages.wait_reason(state, t, runs_by_task.get(t.id, ()), at, occ=occ)) else {}),
        }
        for t in open_tasks
    ]
    if counts is None:
        task_c: dict[str, int] = defaultdict(int)
        for t in (t for t in state.of(Task) if t.open or t.outcome != "due"):
            sup = not t.open and t.outcome not in (*pages.OK, "stopped", "held") and isinstance(a := state.subjects.get(t.ask), Ask) and not a.open
            task_c["working" if t.open else "stopped" if sup or t.outcome == "stopped" else "done" if t.outcome in pages.OK else "failed"] += 1
        counts_out = dict(task_c)
    else:
        counts_out = dict(counts)
    past_src = (
        past_decs
        if past_decs is not None
        else sorted(
            (d for d in state.of(Decision) if not d.open and d.answer is not None and not isinstance(d, Approval | PastQueue) and not pages.rejected(state, d, posts)),
            key=lambda d: (d.answered_at or 0.0, d.answer_seq or 0, d.id),
            reverse=True,
        )[:PAGE]
    )
    past = [
        {"id": d.id, "title": title(d.doc) or d.title or "", "answer": pages.answer_label(d), "answer_seq": d.answer_seq, "undo_until": _undo_until(state, d.id, at), "delivered_at": delivered_at(state, d)}
        for d in past_src
    ]
    approval_delivery = {
        a.id: {"delivered_at": delivered_at(state, a), "undo_until": _approval_undo_until(state, a, at)}
        for a in state.of(Approval)
        if not a.open and a.answer is not None and not pages.rejected(state, a, posts)
    }
    alerts = [
        {
            "id": a.id,
            "category": a.category,
            "summary": meta.ALERT_SUMMARY[a.category],
            "at": a.at,
            **{k: v for k in ("drive", "lane", "run", "defect", "seen") if (v := a.fields.get(k)) not in ("", None)},
        }
        for a in sorted(state.of(meta.Alert), key=lambda a: (a.at, a.fields.get("seq", 0), a.id), reverse=True)
    ]
    has_fin = bool(has_finished_runs) if has_finished_runs is not None else any(not r.open and r.finished is not None and r.role != "judge" for r in state.of(Run))
    return {
        "id": drive_id,
        "name": name,
        "state": st,
        "active": active,
        "waiting": len(decisions),
        "running_count": len(running),
        "has_finished_runs": has_fin,
        "position": state.seq,
        "decisions": decisions,
        "approvals": approvals,
        "approval_delivery": approval_delivery,
        "alerts": alerts,
        "running": running,
        "coordinator": _ask_coordinator(state, drive_id, writable=writable),
        "stoppable": {r.id: r.about for r in running_runs if _stop_eligible(state, r, writable=writable)},
        "queued_stoppable": _queued_stoppable(state, writable=writable),
        "questions": _drive_questions(state, posts, question_receipts),
        "work": work,
        "counts": counts_out,
        "spend": _spend_today(state, at) if spend_info is None else dict(spend_info),
        "progress": _drive_progress(state.of(Task)) if progress is _UNSET else progress,
        "past_decisions": past,
        "history": list(hist["history"]),
        "history_more": hist["more"],
        "server_now": at,
    }


def _load_drive_summary(ro: Log, drive_id: str, *, inert: bool = False) -> dict[str, Any]:
    sub = diag.current_subspan() if diag.ENABLED else None
    t0 = time.monotonic_ns() if sub is not None else 0
    with ro.snapshot() as seq_n:
        subs: dict[str, Subject] = {}
        subs.update(ro.by_kind("Lane"))
        subs.update(ro.open_subjects(("Decision", "Approval", "PastQueue", "Run", "Task", "Change")))
        root = _load_drive_root(ro, subs, drive_id)
        _load_ask_chains(ro, subs, (s.ask for s in subs.values() if isinstance(s, Change)))
        _load_posts(ro, subs, (s.id for s in subs.values() if isinstance(s, Decision)))
        if tpages := [p for p in (f"page-{root.id}" if root else "", f"page-{root.lane}" if root and root.lane else "") if p]:
            subs.update(ro.by_ids(tpages))
        root_open = bool(root and root.open) or ro.has_open_ask()
        ordered = ro.order_subs(subs)
        tp0 = time.monotonic_ns() if sub is not None else 0
        out = drive_summary(drive_id, _LiteState(ordered, seq_n), inert=inert, root_open=root_open)  # type: ignore[arg-type]
        if sub is not None:
            sub["py_ms"] = (time.monotonic_ns() - tp0) / 1e6
    if sub is not None:
        sub["total_ms"] = (time.monotonic_ns() - t0) / 1e6
    return out


def _existing_page_ids(ro: Log, pids: Sequence[str]) -> set[str]:
    if not pids:
        return set()
    on, d = ro._on
    found: set[str] = set()
    for i in range(0, len(pids), 500):
        chunk = pids[i : i + 500]
        qs = ",".join("?" for _ in chunk)
        rows = ro.db.execute(f"select id from subjects where {on}kind = 'Page' and id in ({qs})", (*d, *chunk)).fetchall()
        found.update(r[0] for r in rows)
    return found


def _primary_decision_id(decs: Sequence[Decision], posts: Mapping[str, Sequence[Post]]) -> str | None:
    oldest_id, oldest_since = None, None
    for d in decs:
        since = int(min(p.at for p in ps)) if (ps := posts.get(d.id)) else None
        if since and since > 0 and (oldest_since is None or since < oldest_since):
            oldest_id, oldest_since = d.id, since
    return oldest_id or (decs[0].id if decs else None)


def _load_drive_detail_at(
    ro: Log,
    seq_n: int,
    drive_id: str,
    at: float,
    *,
    inert: bool = False,
    include_history: bool = True,
) -> dict[str, Any]:
    subs: dict[str, Subject] = {}
    subs.update(ro.by_kind("Lane", "Budget", "Alert"))
    plan = subs.get(spend.BUDGET)
    zone = plan.zone if isinstance(plan, spend.Budget) else spend.DEFAULT["zone"]
    subs.update(ro.open_subjects())
    root = _load_drive_root(ro, subs, drive_id)
    open_decs = [s for s in subs.values() if isinstance(s, Decision) and s.open]
    open_cards = [d for d in open_decs if not isinstance(d, Approval | PastQueue)]
    if card_changes := [
        cid
        for d in open_cards
        for b in d.doc.get("blocks") or ()
        if isinstance(b, Mapping) and b.get("kind") == "change" and isinstance(cid := b.get("change"), str) and cid not in subs
    ]:
        subs.update(ro.by_ids(card_changes))
    _load_ask_chains(ro, subs, (s.ask for s in subs.values() if isinstance(s, Change)))
    if run_abouts := [s.about for s in subs.values() if isinstance(s, Run) and s.about and s.about not in subs]:
        subs.update(ro.by_ids(run_abouts))
    if task_deps := [dep for s in subs.values() if isinstance(s, Task) for dep in hosts.deps(s) if dep not in subs]:
        subs.update(ro.by_ids(task_deps))
    _load_posts(ro, subs, (d.id for d in open_decs))
    base_state = _LiteState(ro.order_subs(subs), seq_n)
    posts = pages.posts_by(base_state)  # type: ignore[arg-type]
    live_cards = sorted(
        (d for d in open_cards if not pages.rejected(base_state, d, posts)),  # type: ignore[arg-type]
        key=lambda d: (seq(d.id), d.id),
    )
    primary = _primary_decision_id(live_cards, posts)
    eager_ids = {f"page-{primary}"} if primary else set()
    deferred_pages = _existing_page_ids(ro, [f"page-{d.id}" for d in live_cards if f"page-{d.id}" not in eager_ids])
    title_pids = [p for p in (f"page-{root.id}" if root else "", f"page-{root.lane}" if root and root.lane else "") if p]
    pids = [*eager_ids, *(p for p in title_pids if p not in eager_ids)]
    loaded_dec_pages: list[pages.Page] = []
    if pids:
        loaded_p = ro.by_ids(pids)
        subs.update(loaded_p)
        loaded_dec_pages = [p for pid, p in loaded_p.items() if pid in eager_ids and isinstance(p, pages.Page)]
        if loaded_dec_pages:
            _load_page_deps(ro, subs, loaded_dec_pages)
    ref_payload = [*(d.doc for d in live_cards), *((p.blocks, p.head) for p in loaded_dec_pages)]
    _load_ref_pages(ro, subs, ref_payload)
    archived = _load_archived_refs(ro, subs, ref_payload)
    q_recs = _load_questions(ro, subs)
    answered_apps = ro.answered_approvals()
    subs.update(answered_apps)
    past_decs = ro.past_decisions(PAGE)
    if orig_runs := [d.run for d in (*past_decs, *answered_apps.values()) if isinstance(d, Decision) and d.run and d.run not in subs]:
        subs.update(ro.read_runs(orig_runs))
    spend_info = _spend_today_ro(ro, subs, at, zone)
    counts = ro.task_counts()
    progress = ro.drive_progress()
    if include_history:
        hist = _load_page(ro, seq_n)
    else:
        has_hist = seq_n > 0 and bool(ro.page(MOMENTS, 0, seq_n + 1, 1))
        hist = {"history": [], "more": seq_n + 1 if has_hist else None}
    return drive_detail(
        drive_id,
        _LiteState(ro.order_subs(subs), seq_n),  # type: ignore[arg-type]
        at,
        hist,
        inert=inert,
        archived=archived,
        has_finished_runs=ro.has_finished_runs(),
        question_receipts=q_recs,
        deferred_pages=deferred_pages,
        counts=counts,
        spend_info=spend_info,
        progress=progress,
        past_decs=past_decs,
    )


def _load_drive_detail(
    ro: Log, drive_id: str, at: float, *, inert: bool = False, include_history: bool = True
) -> dict[str, Any]:
    with ro.snapshot() as seq_n:
        return _load_drive_detail_at(ro, seq_n, drive_id, at, inert=inert, include_history=include_history)


def _load_drive_runs(ro: Log, limit: int = RUNS_PAGE, before: tuple[float, str] | None = None) -> dict[str, Any]:
    with ro.snapshot():
        found = ro.finished_runs_page(limit + 1, before)
        page, more = found[:limit], len(found) > limit
        abouts = ro.by_ids(r.about for r in page if r.about)
        items = [
            {
                "id": r.id,
                "title": _run_label(abouts, r),
                "about": r.about,
                "role": r.role,
                "model": spend.model_of(r),
                "lane": r.lane,
                "outcome": r.outcome,
                "started": r.started if isinstance(r.started, int | float) and r.started > 0 else None,
                "finished": r.finished,
                "has_steps": bool(r.stream),
            }
            for r in page
        ]
        cursor = f"{page[-1].finished!r}:{page[-1].id}" if more and page else None
        return {"runs": items, "next_before": cursor}


def _load_drive_spend(ro: Log, at: float) -> dict[str, Any]:
    with ro.snapshot():
        plan = ro.by_ids((spend.BUDGET,)).get(spend.BUDGET)
        zone = plan.zone if isinstance(plan, spend.Budget) else spend.DEFAULT["zone"]
        return _spend_today_ro(ro, ro.open_subjects(("Run",)), at, zone) | {"all_time_usd": ro.spend_total()}


def _load_live_page(
    ro: Log, page_id: str, *, with_refs: bool = False
) -> tuple[pages.Page, State, Mapping[str, list[Post]], dict[str, tuple[str, Subject]]] | None:
    with ro.snapshot() as seq_n:
        subs = ro.by_ids((page_id,))
        if not isinstance(pg := subs.get(page_id), pages.Page):
            return None
        _load_page_deps(ro, subs, (pg,))
        dec_sub = subs.get(pg.id.removeprefix("page-") if pg.id.startswith("page-dec-") else pg.about)
        archived: dict[str, tuple[str, Subject]] = {}
        if with_refs:
            ref_src: list[Any] = [pg.blocks, pg.head]
            if isinstance(dec_sub, Decision) and not dec_sub.open:
                ref_src.append(dec_sub.doc)
                for b in dec_sub.doc.get("blocks") or ():
                    if isinstance(b, Mapping) and b.get("kind") == "change" and isinstance(cid := b.get("change"), str) and isinstance(ch := subs.get(cid), Change):
                        ref_src.append(_change_detail(ch))
            _load_ref_pages(ro, subs, ref_src)
            archived = _load_archived_refs(ro, subs, ref_src)
        st = ro.state(subs, seq_n)
        posts = pages.posts_by(st)
        return None if pages.withdrawn(st, pg, posts) else (pg, st, posts, archived)


def _load_page_content(ro: Log, drive_id: str, page_id: str, *, at: float = 0.0) -> tuple[bytes, str] | None:
    loaded = _load_live_page(ro, page_id, with_refs=True)
    return None if loaded is None else _page_content_bytes(loaded[1], loaded[0], loaded[2], archived=loaded[3], drive_id=drive_id, at=at)


def _load_lane_approval(
    ro: Log, drive_id: str, lane_id: str, approval_id: str, *, writable: bool = True
) -> dict[str, Any] | None:
    with ro.snapshot() as seq_n:
        subs = ro.by_ids((approval_id, lane_id))
        app, ln = subs.get(approval_id), subs.get(lane_id)
        if not isinstance(app, Approval) or not app.open or not isinstance(ln, Lane):
            return None
        subs.update(ro.by_ids((app.change,)))
        ch = subs.get(app.change)
        if not isinstance(ch, Change) or not ch.open or ch.status != "open" or ch.lane != lane_id or not ch.head or ch.approval != approval_id or approval_id != f"{ch.id}@{ch.head[:7]}":
            return None
        _load_ask_chains(ro, subs, (ch.ask,))
        _load_posts(ro, subs, (approval_id,))
        detail = _change_detail(ch, app)
        _load_ref_pages(ro, subs, detail)
        archived = _load_archived_refs(ro, subs, detail)
        st = ro.state(subs, seq_n)
        posts = pages.posts_by(st)
        if not _in_drive_asks(st, ch.ask) or pages.rejected(st, app, posts):
            return None
        return {
            "drive_id": drive_id,
            "lane_id": lane_id,
            "lane_title": ln.title or lane_id,
            "id": f"{ch.repo}#{ch.number}",
            "title": ch.title or ch.id,
            "head": ch.head,
            "checks": ch.verdict or "pending",
            "approval": approval_id,
            "actions": ["approve", "hold"] if _approval_eligible(st, ch, app, writable=writable) else [],
            "change_detail": detail,
            "links": _scoped_links(st, posts, detail, archived=archived, drive_id=drive_id),
        }


def _render_citation_html(target: str, arch: str, sub: Ruling | Record) -> bytes:
    esc = lambda v: html.escape(SECRET.sub(r"\1…", str(v)), quote=True)
    row = citation(State(), sub)
    head = row.get("title") or row.get("scope") or target
    body = row.get("words") or row.get("text") or ""
    meta_bits = [f"archived ({arch}, inert)", *(f"{k}: {row[k]}" for k in ("scope", "source") if row.get(k))]
    parts = [f"<h1>{esc(head)}</h1>", f"<p>{esc(' · '.join(meta_bits))}</p>", *(f"<p>{esc(body)}</p>" for _ in (0,) if body)]
    doc = f'<!doctype html><html lang="en"><head><meta charset="utf-8"><title>{esc(target)}</title></head><body><main>{"".join(parts)}</main></body></html>'
    return doc.encode("utf-8")


def _board_file(name: str) -> Path | None:
    root = BOARD.resolve()
    file = (root / name).resolve()
    return file if file.parent == root and file.is_file() else None


def _safe_embed_json(raw_json: bytes) -> str:
    return (
        raw_json.decode("utf-8")
        .replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _render_page_shell(raw_json: bytes) -> tuple[bytes, dict[str, str]] | None:
    if (index_file := _board_file("index.html")) is None or _board_file("app.js") is None:
        return None
    doc = index_file.read_text("utf-8")
    if not all(tok in doc for tok in (_SHELL_TOKEN, _SHELL_SCRIPT, _SHELL_STYLE, "</body>")):
        return None
    nonce = secrets.token_urlsafe(18)
    title = html.escape(REF.sub(r"\2", str(json.loads(raw_json).get("title") or "")), quote=True)
    doc = doc.replace(_SHELL_TOKEN, "", 1).replace(_SHELL_STYLE, '<link rel="stylesheet" href="/styles.css" />', 1)
    doc = doc.replace(_SHELL_SCRIPT, f'<script type="module" src="/app.js" nonce="{nonce}" fetchpriority="high"></script>', 1)
    if title and _SHELL_TITLE in doc:
        doc = doc.replace(_SHELL_TITLE, f"<title>{title}</title>", 1)
    doc = doc.replace("</body>", f'    <script type="application/json" id="ccu-page">{_safe_embed_json(raw_json)}</script>\n  </body>', 1)
    csp = (
        f"default-src 'none'; script-src 'nonce-{nonce}'; style-src 'self' 'unsafe-inline'; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'self'"
    )
    return doc.encode("utf-8"), {"Content-Security-Policy": csp, "Referrer-Policy": "no-referrer", **NOSNIFF}


def _load_page(ro: Log, seq_n: int, after: int = 0, before: int | None = None) -> dict[str, Any]:
    cursor, full = before or seq_n + 1, False
    subs: dict[str, Subject] = {}
    subs.update(ro.by_kind("Lane"))
    subs.update(ro.open_subjects(("Ask", "Run")))
    _load_lane_names(ro, subs, (s.id for s in subs.values() if isinstance(s, Lane)))
    walked, seen_sources = set[str](), {s.source for s in subs.values() if isinstance(s, Ask)}
    _walk_refs(ro, subs, seen=walked)
    rows: dict[str | int, dict[str, Any]] = {}
    for _ in range(SCAN):
        if len(rows) >= PAGE or not (chunk := ro.page(MOMENTS, after, cursor, PAGE)):
            break
        cursor, full = chunk[0].seq, len(chunk) == PAGE
        ids, sources, nums = list[str](), list[str](), list[tuple[str, int]]()
        for e in chunk:
            cid = change_id(e.subject)
            if e.kind == "owner.said":
                if e.subject not in seen_sources:
                    sources.append(e.subject)
                    seen_sources.add(e.subject)
            else:
                if e.subject not in subs:
                    ids.append(e.subject)
                if cid not in subs:
                    ids.append(cid)
            if isinstance(r := e.data.get("run"), str) and r not in subs:
                ids.append(r)
            if e.kind == "github" and len(ns := e.data.get("numbers") or ()) == 1:
                nums.append((cid, ns[0]))
            elif e.kind == "change.reported" and PR_ID.fullmatch(cid):
                repo, _, num = cid.partition("#")
                nums.append((repo, int(num)))
        if ids:
            subs.update(ro.by_ids(ids))
        if sources:
            subs.update(ro.by_field("source", sources, ("Ask",)))
        if nums:
            subs.update(ro.changes_by_num(nums))
        _walk_refs(ro, subs, seen=walked)
        state = _LiteState(ro.order_subs(subs), seq_n)
        names = lane_names(state)  # type: ignore[arg-type]
        by_source: dict[str, Ask] = {}
        for a in state.of(Ask):
            by_source.setdefault(a.source, a)
        for e in reversed(chunk):
            if m := moment(e, state, names, by_source=by_source):  # type: ignore[arg-type]
                rows[m["subject"] if m["kind"] in ("merged", "run.ended") else m["seq"]] = m
        if not full:
            break
    hist = sorted(rows.values(), key=lambda m: m["seq"])
    extra = len(hist) > PAGE
    hist = hist[-PAGE:]
    has_older = extra or (full and bool(ro.page(MOMENTS, after, cursor, 1)))
    more = (hist[0]["seq"] if extra else cursor) if has_older else None
    lo, hi = (hist[0]["at"], hist[-1]["at"]) if hist else (None, None)
    span = {"from": lo, "to": hi, "complete": more is None}
    return {"history": hist, "more": more, "since": 0 if more is not None else after, "range": span}


class _BridgeWriter:
    def __init__(self, writer: asyncio.StreamWriter, loop: asyncio.AbstractEventLoop) -> None:
        self._writer, self._loop = writer, loop

    def write(self, data: bytes) -> None:
        self._loop.call_soon_threadsafe(self._writer.write, data)

    async def drain(self) -> None:
        await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(self._writer.drain(), self._loop))


class Web:
    """The web channel: serves scoped dashboard reads in one independent read-only worker and pushes changes over SSE."""

    def __init__(self, daemon: Drives, owner: str | None = None) -> None:
        self.daemon, self.owner = daemon, owner
        self.drives: dict[asyncio.Event, str] = {}
        self._db_path = daemon.store.path
        self.token = webhook.secret(self._db_path.parent, "web-token").decode()
        self.streams: dict[asyncio.Event, dict[str, Any]] = {}
        self.timer: asyncio.TimerHandle | None = None
        self._writer_loop: asyncio.AbstractEventLoop | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ro_store: DriveLog | None = None
        self._servers: list[asyncio.Server] = []
        self._tx_waiters: dict[str, dict[asyncio.Event, str]] = defaultdict(dict)
        self._tx_w_waiters: set[asyncio.Event] = set()
        self._tx_coord: dict[str, tuple[int, str | None, bool, tuple[tuple[int, str], ...]]] = {}
        self._tx_workers: dict[str, tuple[int, frozenset[str]]] = {}
        self._held_tx = 0
        daemon.reader = self
        daemon.watchers.append(lambda dr, b, a, e: self.changed(b, a, e, dr))

    def _is_inert(self, drive: str) -> bool:
        with self._ro_drives() as ro_store:
            return ro_store.inert(drive)

    def _dm(
        self, drive: str | None, *, read_only: bool = False, ro_store: DriveLog | None = None
    ) -> tuple[Daemon | None, bytes]:
        if not drive:
            return None, response(400, json.dumps({"error": "drive id is required"}).encode(), cache="no-store")
        if drive in self.daemon.daemons:
            return self.daemon.daemons[drive], b""
        inert = ro_store.inert(drive) if ro_store is not None else self._is_inert(drive)
        if read_only and inert:
            return None, b""
        code = 409 if inert else 404
        msg = f"drive {drive} is inert" if code == 409 else f"unknown drive {drive}"
        return None, response(code, json.dumps({"error": msg}).encode(), cache="no-store")

    def _ready_drive(self, drive_id: str, ro_store: DriveLog) -> tuple[Daemon | None, bytes]:
        dm, err = self._dm(drive_id, read_only=True, ro_store=ro_store)
        if err:
            return None, err
        if dm is not None and not dm.ready:
            return None, _json(503, {"error": STARTING})
        return dm, b""

    @contextmanager
    def _ro_drives(self) -> Iterator[DriveLog]:
        if self._ro_store is not None and threading.current_thread() is self._thread:
            yield self._ro_store
            return
        ro_store = DriveLog(self._db_path, readonly=True)
        try:
            yield ro_store
        finally:
            ro_store.db.close()

    @contextmanager
    def _reader(self, drive: str) -> Iterator[Log]:
        with self._ro_drives() as ro_store:
            yield ro_store.of(drive)

    async def _on_writer[T](self, coro: Coroutine[Any, Any, T]) -> T:
        if self._writer_loop is None or self._writer_loop is asyncio.get_running_loop():
            return await coro
        return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, self._writer_loop))

    def heard(self, action: str, daemon: Daemon) -> Outcome:
        """Turn an undo on the dashboard into the event Slack would produce for it."""
        verb, _, rest = action.partition(":")
        if verb == "undo" and isinstance(daemon.state.subjects.get(rest), Decision):
            return "decision.undone", rest, {"source": "web"}
        raise WebError(f"not a control the dashboard draws: {action}")

    def _record(self, said: list[dict[str, Any]], drive: str, seq_n: int = 0, notify_dirty: bool = True) -> None:
        any_wake = False
        for woke, p in self.streams.items():
            if self.drives[woke] != drive:
                continue
            if said:
                p["moments"] = [*p.get("moments", []), *said][-PAGE:]
            if (notify_dirty or said) and seq_n > p.get("sent_seq", 0):
                p["dirty"] = True
                p["seq"] = max(p.get("seq", 0), seq_n)
                any_wake = True
        if any_wake and self.streams and self.timer is None:
            self.timer = asyncio.get_running_loop().call_later(COALESCE, self.flush)

    def _wake_tx(self, drive: str, rids: set[str], snap: tuple[int, str | None, bool, tuple[tuple[int, str], ...]] | None, wsnap: tuple[int, frozenset[str]] | None) -> None:
        def put(cache: dict[str, Any], val: tuple[Any, ...] | None) -> bool:
            if val is None or ((prev := cache.get(drive)) is not None and val[0] < prev[0]):
                return False
            cache[drive] = val
            return prev is None or prev[1:] != val[1:]

        wake_c, wake_w = put(self._tx_coord, snap), put(self._tx_workers, wsnap)
        for ev, key in list(self._tx_waiters.get(drive, {}).items()):
            if (wake_c and key == "") or (key and key in rids) or (wake_w and ev in self._tx_w_waiters):
                ev.set()

    def changed(self, before: State, after: State, event: Event, drive: str) -> None:
        loop = self._loop if self._loop is not None and self._loop.is_running() else None
        if self._tx_waiters.get(drive) or drive in self._tx_coord or drive in self._tx_workers:
            diff = [(k, before.subjects.get(k), after.subjects.get(k)) for k in after.changed(before)]
            rids = {k for k, b, a in diff if ((b.open, b.stream) if isinstance(b, Run) else None) != ((a.open, a.stream) if isinstance(a, Run) else None)}
            ck = lambda s: (s.about,) if isinstance(s, Run) and s.role == "owner" and s.held is None else (s.stopped is not None,) if isinstance(s, Lane) else (s.mail, s.lane, s.parent is None, s.open) if isinstance(s, Ask) and s.mail else None
            wk = lambda s: s.open if isinstance(s, Run) and s.role not in ("judge", "owner") else None
            coord_ch, w_ch = any(ck(b) != ck(a) for _, b, a in diff), any(wk(b) != wk(a) for _, b, a in diff)
            if coord_ch or w_ch or rids:
                lane = drv.lane if coord_ch and (drv := drive_ask(after, drive)) else None
                snap = (event.seq, lane, bool(stopped_msg(after.subjects, lane)), tuple(dm.coord_turns(lane)) if lane and (dm := self.daemon.daemons.get(drive)) else ()) if coord_ch else None
                wsnap = (event.seq, frozenset(r.id for r in after.live(Run) if r.role not in ("judge", "owner"))) if w_ch else None
                loop.call_soon_threadsafe(self._wake_tx, drive, rids, snap, wsnap) if loop else self._wake_tx(drive, rids, snap, wsnap)
        if not self.streams or drive not in self.drives.values():
            return
        m = moment(event, after, lane_names(after))
        was = before.subjects.get(m["subject"]) if m and m["kind"] in ("merged", "run.ended") else None
        said = [m] if m and not (isinstance(was, Change | Run) and not was.open) else []
        if event.kind == "run.alive":
            b_run, a_run = before.subjects.get(event.subject), after.subjects.get(event.subject)
            notify_dirty = isinstance(b_run, Run) and isinstance(a_run, Run) and (a_run.read > b_run.read or a_run.progress != b_run.progress)
        else:
            notify_dirty = event.kind != "reacted"
        loop.call_soon_threadsafe(self._record, said, drive, event.seq, notify_dirty) if loop else self._record(said, drive, event.seq, notify_dirty)

    async def _wait_transcript(self, drive: str, subject: str, after: int, follow_turn: bool, workers: frozenset[str] | None = None) -> dict[str, Any]:
        if self._held_tx >= MAX_HELD_TRANSCRIPTS:
            return {"refused": "too many held transcript followers"}

        def probe(pos: int) -> tuple[Run | None, dict[str, Any], Path | None]:
            with self._reader(drive) as ro, ro.snapshot():
                cur = ro.by_ids((subject,)).get(subject) if isinstance(subject, str) and subject else None
            if not isinstance(cur, Run):
                return None, {"unknown": subject}, None
            if cur.stream:
                t = transcript_source(p) if (has := (p := Path(cur.stream)).is_file()) else p
                return cur, (transcript(p, pos) if has else {"entries": [], "next": pos}), next((c for c in (t, *t.parents) if c.exists()), None)
            return cur, {"entries": [], "next": pos}, None

        def w_changed() -> bool:
            if workers is not None and self._tx_workers.get(drive) is None:
                with self._reader(drive) as ro, ro.snapshot() as seq_n:
                    self._tx_workers[drive] = (seq_n, frozenset(r.id for r in ro.open_subjects(("Run",)).values() if isinstance(r, Run) and r.role not in ("judge", "owner")))
            return workers is not None and self._tx_workers[drive][1] != workers

        def next_coord(run: Run | None) -> tuple[str | None, str | None, bool]:
            if run is not None and (run.role != "owner" or not run.about):
                return None, None, False
            if (cached := self._tx_coord.get(drive)) is None:
                with self._reader(drive) as ro, ro.snapshot() as seq_n:
                    subs = (asks := ro.mail_asks()) | ro.by_ids(a.lane for a in asks.values() if isinstance(a, Ask) and a.lane)
                    coord_lane = drv.lane if (drv := drive_ask(_LiteState(subs, seq_n), drive)) else None  # type: ignore[arg-type]
                    cached = self._tx_coord[drive] = (seq_n, coord_lane, bool(stopped_msg(subs, coord_lane)), tuple(sorted((seq(rid), rid) for rid in (ro.owner_run_ids(coord_lane) if coord_lane else ()))))
            _, coord_lane, is_stop, turns = cached
            if not coord_lane or (run is not None and run.about != coord_lane):
                return None, None, False
            i = bisect.bisect_right(turns, (seq(run.id), run.id)) if run is not None else 0
            return coord_lane, (turns[i][1] if i < len(turns) else None), is_stop

        def reply(run: Run, out: dict[str, Any]) -> dict[str, Any]:
            nxt = next_coord(run)[1] if not run.open and not out["entries"] and follow_turn else None
            return out | {"ended": not run.open} | ({"next_run": nxt} if nxt else {}) | ({"workers_changed": True} if w_changed() else {})

        self._held_tx += 1
        moved = asyncio.Event()
        self._tx_waiters[drive][moved] = subject if subject != "" or not follow_turn else ""
        if workers is not None:
            self._tx_w_waiters.add(moved)
        try:
            pos, loop, r, src, deadline = after, (lp := asyncio.get_running_loop()), None, None, lp.time() + HOLD_WAIT
            if subject != "" or not follow_turn:
                r, out, src = probe(pos)
                if r is None:
                    return out
                pos = out["next"]
                if out["entries"] or (r.open and w_changed()):
                    return reply(r, out)
            if r is not None and r.open:
                while True:
                    with ExitStack() as stack:
                        wake = None
                        if src:
                            try:
                                stack.callback(os.close, fd := os.open(src, os.O_RDONLY))
                                wake = stack.enter_context(runner.watched(fd))
                            except FileNotFoundError:
                                src = None
                        while True:
                            moved.clear()
                            r, out, cur_src = probe(pos)
                            if r is None:
                                return out
                            pos = out["next"]
                            if out["entries"] or not r.open or w_changed():
                                return reply(r, out)
                            if cur_src != src:
                                src = cur_src
                                break
                            if (rem := deadline - loop.time()) <= 0:
                                return {"entries": [], "next": pos, "ended": False}
                            try:
                                await asyncio.wait_for(_first(wake(), moved.wait()) if wake else moved.wait(), rem)
                            except TimeoutError:
                                return {"entries": [], "next": pos, "ended": False}
            if not follow_turn:
                return {"entries": [], "next": pos, "ended": True} | ({"workers_changed": True} if w_changed() else {})
            self._tx_waiters[drive][moved] = ""
            while True:
                moved.clear()
                coord_lane, nxt, is_stopped = next_coord(r)
                wc = {"workers_changed": True} if w_changed() else {}
                if (done := not coord_lane or nxt is not None or is_stopped) or wc:
                    return {"entries": [], "next": pos, "ended": True} | ({"next_run": nxt} if nxt else {}) | ({} if done else {"waiting": True}) | wc
                if (rem := deadline - loop.time()) <= 0:
                    return {"entries": [], "next": pos, "ended": True, "waiting": True}
                try:
                    await asyncio.wait_for(moved.wait(), rem)
                except TimeoutError:
                    return {"entries": [], "next": pos, "ended": True, "waiting": True}
        finally:
            self._tx_w_waiters.discard(moved)
            self._tx_waiters[drive].pop(moved, None)
            if not self._tx_waiters[drive]:
                self._tx_waiters.pop(drive, None)
            self._held_tx -= 1

    async def wait_transcript(self, drive: str, subject: str, after: int, follow_turn: bool, workers: frozenset[str] | None = None) -> dict[str, Any]:
        if (loop := self._loop) is not None and loop.is_running() and loop is not asyncio.get_running_loop():
            fut = asyncio.run_coroutine_threadsafe(self._wait_transcript(drive, subject, after, follow_turn, workers), loop)
            try:
                return await asyncio.wrap_future(fut)
            except asyncio.CancelledError:
                fut.cancel()
                raise
        return await self._wait_transcript(drive, subject, after, follow_turn, workers)

    def flush(self) -> None:
        if (loop := self._loop) is not None and loop.is_running() and threading.current_thread() is not self._thread:
            fut: concurrent.futures.Future[None] = concurrent.futures.Future()

            def run_flush() -> None:
                try:
                    self.flush()
                    fut.set_result(None)
                except BaseException as exc:
                    fut.set_exception(exc)

            loop.call_soon_threadsafe(run_flush)
            fut.result(timeout=10.0)
            return
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
        if not self.streams:
            return
        for woke, p in self.streams.items():
            said = p.get("moments", [])
            if not p.get("dirty") and not said:
                continue
            seq_out = p.get("seq", p.get("sent_seq", 0))
            if seq_out <= p.get("sent_seq", 0) and not said:
                p["dirty"] = False
                continue
            p["dirty"] = False
            p["sent_seq"] = max(p.get("sent_seq", 0), seq_out)
            p["seq"] = seq_out
            p["moments"] = said
            woke.set()

    def page(self, after: int = 0, before: int | None = None, *, drive: str) -> dict[str, Any]:
        with self._reader(drive) as ro, ro.snapshot() as seq_n:
            return _load_page(ro, seq_n, after, before)

    async def listen(self, port: int = PORT, home: Path | None = None) -> list[str]:
        """Serve on loopback and on this machine's tailnet addresses in one independent read-only worker."""
        self._writer_loop = asyncio.get_running_loop()
        net, tls = (await tailscale() if home else None), None
        if net is not None:
            self.owner = net["login"]
            if home and net["https"]:
                (folder := home / "web").mkdir(parents=True, exist_ok=True)
                cert, key = folder / "tls.crt", folder / "tls.key"
                cmd = ("tailscale", "cert", "--cert-file", str(cert), "--key-file", str(key), net["name"])
                if await run(*cmd) is not None:
                    (tls := ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)).load_cert_chain(cert, key)
        loop, started = asyncio.new_event_loop(), threading.Event()
        self._loop = loop

        def worker() -> None:
            asyncio.set_event_loop(loop)
            self._ro_store = DriveLog(self._db_path, readonly=True)
            started.set()
            try:
                loop.run_forever()
            finally:
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                if self._ro_store is not None:
                    self._ro_store.db.close()
                    self._ro_store = None
                loop.close()

        self._thread = threading.Thread(target=worker, name="ccu-web-reader", daemon=True)
        self._thread.start()
        started.wait()

        async def bind() -> list[str]:
            server = await asyncio.start_server(lambda r, w: self.handle(r, w, True), "127.0.0.1", port)
            self._servers.append(server)
            bound = port or server.sockets[0].getsockname()[1]
            if net is None:
                return [f"http://127.0.0.1:{bound}/"]
            for address in net["addresses"]:
                srv = await asyncio.start_server(lambda r, w: self.handle(r, w, False), address, bound, ssl=tls)
                self._servers.append(srv)
            scheme, host = ("https", net["name"]) if tls else ("http", net["name"].split(".")[0])
            effects.URL = f"{scheme}://{host}:{bound}/"
            return [effects.URL, f"http://127.0.0.1:{bound}/"]

        try:
            return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(bind(), loop))
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        if (loop := self._loop) is None:
            return
        thread = self._thread
        self._loop, self._thread = None, None

        async def stop_servers() -> None:
            if self.timer is not None:
                self.timer.cancel()
                self.timer = None
            for srv in self._servers:
                srv.close()
            for srv in self._servers:
                await srv.wait_closed()
            self._servers.clear()

        if loop.is_running():
            try:
                await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(stop_servers(), loop))
            finally:
                loop.call_soon_threadsafe(loop.stop)
        if thread is not None:
            await asyncio.to_thread(thread.join, 5.0)

    async def _whois(self, writer: asyncio.StreamWriter) -> dict[str, Any] | None:
        peer = writer.get_extra_info("peername")
        raw = await run("tailscale", "whois", "--json", peer[0]) if peer else None
        try:
            return who if raw is not None and isinstance(who := json.loads(raw), dict) else None
        except json.JSONDecodeError:
            return None

    def drives_api(self, path: str, qs: Mapping[str, list[str]], accept: str = "", defer_hdr: str = "") -> bytes:
        if path == "/api/drives":
            if not all(d.ready for d in self.daemon.daemons.values()):
                return _json(503, {"error": STARTING})
            if not diag.ENABLED or (span := diag.current_span()) is None:
                with self._ro_drives() as ro_store:
                    archives = set(ro_store.archives())
                    ids = sorted((set(ro_store.drives()) | set(self.daemon.daemons)) - archives)
                    items = [_load_drive_summary(ro_store.of(did), did) for did in ids]
                items.sort(key=lambda d: (0 if d["waiting"] else 1 if d["running_count"] else 2, -d["waiting"], -d["running_count"], d["id"]))
                return _json(200, {"drives": items}, accept=accept, redact=True)
            t0 = time.monotonic_ns()
            with self._ro_drives() as ro_store:
                archives = set(ro_store.archives())
                ids = sorted((set(ro_store.drives()) | set(self.daemon.daemons)) - archives)
                t1 = time.monotonic_ns()
                items, subs_diag = [], []
                for did in ids:
                    sub = diag.new_subspan(drive=did)
                    with diag.use_subspan(sub):
                        items.append(_load_drive_summary(ro_store.of(did), did))
                    subs_diag.append(sub)
            t2 = time.monotonic_ns()
            items.sort(key=lambda d: (0 if d["waiting"] else 1 if d["running_count"] else 2, -d["waiting"], -d["running_count"], d["id"]))
            t3 = time.monotonic_ns()
            resp = _json(200, {"drives": items}, accept=accept, redact=True)
            t4 = time.monotonic_ns()
            diag.add_phase("list_drives_sql_ms", (t1 - t0) / 1e6, span)
            diag.add_phase("summaries_loop_ms", (t2 - t1) / 1e6, span)
            diag.add_phase("sort_ms", (t3 - t2) / 1e6, span)
            diag.add_phase("encode_redact_ms", (t4 - t3) / 1e6, span)
            cum_by_op: dict[str, list[float | int]] = {}
            for sd in subs_diag:
                for op, vals in sd["by_op"].items():
                    cur = cum_by_op.get(op)
                    if cur is None:
                        cum_by_op[op] = [vals[0], vals[1], vals[2], vals[3]]
                    else:
                        cur[0] += vals[0]
                        cur[1] += vals[1]
                        cur[2] += vals[2]
                        cur[3] += vals[3]
            def _dist(vals: list[float]) -> dict[str, float]:
                if not vals:
                    return {}
                s = sorted(vals)
                n = len(s)
                return {
                    "min": s[0],
                    "med": s[n // 2],
                    "p95": s[min(n - 1, math.ceil(0.95 * n) - 1)],
                    "max": s[-1],
                    "sum": sum(s),
                }
            top3 = sorted(subs_diag, key=lambda x: x.get("total_ms", 0.0), reverse=True)[:3]
            span["n_drives"] = len(subs_diag)
            span["cum"] = {
                "sql_ms": sum(x["sql_ms"] for x in subs_diag),
                "decode_ms": sum(x["decode_ms"] for x in subs_diag),
                "decode_schema_ms": sum(x["decode_schema_ms"] for x in subs_diag),
                "decode_row_ms": sum(x["decode_row_ms"] for x in subs_diag),
                "snapshot_ms": sum(x["snapshot_ms"] for x in subs_diag),
                "py_ms": sum(x.get("py_ms", 0.0) for x in subs_diag),
                "rows": sum(x["rows"] for x in subs_diag),
                "queries": sum(x["queries"] for x in subs_diag),
                "root_fallback_asks": sum(x.get("root_fallback_asks", 0) for x in subs_diag),
                "by_op": cum_by_op,
            }
            span["per_summary"] = {
                "total_ms": _dist([x.get("total_ms", 0.0) for x in subs_diag]),
                "sql_ms": _dist([x["sql_ms"] for x in subs_diag]),
                "decode_ms": _dist([x["decode_ms"] for x in subs_diag]),
                "decode_schema_ms": _dist([x["decode_schema_ms"] for x in subs_diag]),
                "decode_row_ms": _dist([x["decode_row_ms"] for x in subs_diag]),
                "snapshot_ms": _dist([x["snapshot_ms"] for x in subs_diag]),
                "py_ms": _dist([x.get("py_ms", 0.0) for x in subs_diag]),
                "top_slowest": [
                    {
                        "drive": x["drive"],
                        "total_ms": x.get("total_ms", 0.0),
                        "sql_ms": x["sql_ms"],
                        "decode_ms": x["decode_ms"],
                        "snapshot_ms": x["snapshot_ms"],
                        "py_ms": x.get("py_ms", 0.0),
                        "rows": x["rows"],
                        "queries": x["queries"],
                        "root_fallback_asks": x.get("root_fallback_asks", 0),
                    }
                    for x in top3
                ],
            }
            return resp
        parts = path[12:].split("/")
        if self._is_approval_path(path):
            if (scope := self._approval_scope(path, qs)) is None:
                return _json(404, {"error": "not_found"})
            drive_id, lane_id, pr_id = scope
            with self._ro_drives() as ro_store:
                dm, err = self._ready_drive(drive_id, ro_store)
                if err:
                    return err
                writable = dm is not None and not ro_store.inert(drive_id) and not ro_store.paused(drive_id)
                found = _load_lane_approval(ro_store.of(drive_id), drive_id, lane_id, pr_id, writable=writable)
            return _json(404, {"error": "not_found"}) if found is None else _json(200, found, accept=accept, redact=True)
        if len(parts) == 3 and parts[1] == "citations":
            drive_id, target = unquote(parts[0]), unquote(parts[2])
            if any(not v or "/" in v or "\x00" in v for v in (drive_id, target)):
                return _json(404, {"error": "not_found"})
            with self._ro_drives() as ro_store:
                _, err = self._ready_drive(drive_id, ro_store)
                if err:
                    return err
                found = ro_store.of(drive_id).archived_citations((target,)).get(target)
            if found is None or not isinstance(found[1], Ruling | Record):
                return _json(404, {"error": "not_found"})
            return response(200, _render_citation_html(target, found[0], found[1]), "text/html; charset=utf-8", accept, cache="no-store", headers=PAGE_HTML_HDRS)
        if len(parts) == 3 and parts[1] == "pages":
            drive_id, page_id = unquote(parts[0]), unquote(parts[2])
            if any(not v or "/" in v or "\x00" in v for v in (drive_id, page_id)) or not PAGE_REF_RE.fullmatch(page_id):
                return _json(404, {"error": "not_found"})
            with self._ro_drives() as ro_store:
                _, err = self._ready_drive(drive_id, ro_store)
                if err:
                    return err
                loaded = _load_page_content(ro_store.of(drive_id), drive_id, page_id, at=self.daemon.now())
            if loaded is None:
                return _json(404, {"error": "not_found"})
            page_content_url = f"/api/drives/{quote(drive_id, safe='')}/pages/{quote(page_id, safe='')}/{loaded[1]}"
            out = json.loads(loaded[0]) | {"page_url": _page_href(page_id, drive_id), "page_content_url": page_content_url}
            return _json(200, out, accept=accept)
        if len(parts) == 4 and parts[1] == "pages":
            drive_id, page_id, sha = unquote(parts[0]), unquote(parts[2]), parts[3]
            if any(not v or "/" in v or "\x00" in v for v in (drive_id, page_id)) or not SHA256_RE.fullmatch(sha):
                return _json(404, {"error": "not_found"})
            with self._ro_drives() as ro_store:
                _, err = self._ready_drive(drive_id, ro_store)
                if err:
                    return err
                loaded = _load_page_content(ro_store.of(drive_id), drive_id, page_id, at=self.daemon.now())
            if loaded is None or loaded[1] != sha:
                return _json(404, {"error": "not_found"})
            return response(200, loaded[0], "application/json", accept, cache="private, max-age=31536000, immutable", headers=NOSNIFF)
        if len(parts) not in (1, 2) or not (drive_id := unquote(parts[0])) or "/" in drive_id or "\x00" in drive_id or (len(parts) == 2 and parts[1] not in ("runs", "spend")):
            return _json(404, {"error": "not_found"})
        sub = parts[1] if len(parts) == 2 else ""
        with self._ro_drives() as ro_store:
            _, err = self._ready_drive(drive_id, ro_store)
            if err:
                return err
            ro = ro_store.of(drive_id)
            if sub == "runs":
                raw_before, raw_limit = qs.get("before", []), qs.get("limit", [])
                if len(raw_before) > 1 or len(raw_limit) > 1:
                    return _json(400, {"error": "invalid_query"})
                before = None
                if raw_before and raw_before[0]:
                    if (before := _parse_runs_cursor(raw_before[0])) is None:
                        return _json(400, {"error": "invalid_cursor"})
                limit = RUNS_PAGE
                if raw_limit and raw_limit[0]:
                    if not (raw_limit[0].isascii() and raw_limit[0].isdigit()) or (limit := int(raw_limit[0])) < 1:
                        return _json(400, {"error": "invalid_limit"})
                    limit = min(limit, RUNS_MAX)
                out = _load_drive_runs(ro, limit, before)
            elif sub == "spend":
                out = _load_drive_spend(ro, self.daemon.now())
            else:
                defer_history = any(t.strip().lower() == "history" for t in defer_hdr.split(","))
                out = _load_drive_detail(ro, drive_id, self.daemon.now(), inert=ro_store.inert(drive_id), include_history=not defer_history)
        return _json(200, out, accept=accept, redact=True)

    def page_html_api(self, path: str, qdrive: str | None, accept: str = "", *, as_json: bool = False) -> bytes:
        page_id = unquote(path[11:])
        if not PAGE_REF_RE.fullmatch(page_id):
            return _json(404, {"error": "not_found"})
        with self._ro_drives() as ro_store:
            if qdrive is not None:
                _, err = self._ready_drive(qdrive, ro_store)
                if err:
                    return err
                drive_id = qdrive
            else:
                rows = ro_store.db.execute("select drive from subjects where id = ? and kind = 'Page'", (page_id,)).fetchall()
                if len(rows) != 1:
                    return _json(404, {"error": "not_found"})
                drive_id = rows[0][0]
                if (dm := self.daemon.daemons.get(drive_id)) is not None and not dm.ready:
                    return _json(503, {"error": STARTING})
            if (loaded := _load_live_page(ro_store.of(drive_id), page_id, with_refs=True)) is None:
                return _json(404, {"error": "not_found"})
            pg_bytes = _page_content_bytes(
                loaded[1],
                loaded[0],
                loaded[2],
                archived=loaded[3],
                drive_id=drive_id,
                standalone=True,
                at=self.daemon.now(),
                inert=ro_store.inert(drive_id),
            )
            if pg_bytes is None:
                return _json(404, {"error": "not_found"})
            if as_json:
                return response(200, pg_bytes[0], "application/json", accept, cache="no-store", headers={**NOSNIFF, "X-CCU-Drive": quote(drive_id, safe="")})
            if (shell := _render_page_shell(pg_bytes[0])) is None:
                return _json(404, {"error": "not_found"})
            body, hdrs = shell
        return response(200, body, "text/html; charset=utf-8", accept, cache="no-store", headers=hdrs)

    def resolve_link_api(self, qs: Mapping[str, list[str]], accept: str = "") -> bytes:
        kinds, ids = qs.get("kind", []), qs.get("id", [])
        if len(kinds) != 1 or len(ids) != 1:
            return _json(400, {"error": "invalid_query"})
        raw_kind, raw_id = kinds[0], ids[0]
        if raw_kind not in ("item", "lane", "queue") or not raw_id or "\x00" in raw_id or len(raw_id) > 256:
            return _json(404, {"error": "not_found"})
        with self._ro_drives() as ro_store:
            archives = set(ro_store.archives())
            sql = "select drive, kind from subjects where id = ? and kind = 'Lane'" if raw_kind == "lane" else "select drive, kind from subjects where id = ?"
            rows = [(d, k) for d, k in ro_store.db.execute(sql, (raw_id,)).fetchall() if d not in archives]
            if not rows:
                return _json(404, {"error": "not_found"})
            if len(rows) > 1:
                return _json(409, {"error": "ambiguous"})
            drive_id = rows[0][0]
            if (dm := self.daemon.daemons.get(drive_id)) is not None and not dm.ready:
                return _json(503, {"error": STARTING})
            ro, at = ro_store.of(drive_id), self.daemon.now()
            with ro.snapshot() as seq_n:
                subs = ro.by_ids((raw_id, spend.BUDGET))
                sub = subs.get(raw_id)
                if sub is None:
                    return _json(404, {"error": "not_found"})
                if raw_kind == "lane" or isinstance(sub, Lane):
                    st_l = "stopped" if sub.stopped else "paused" if sub.paused else "active"
                    return _json(200, {"drive": drive_id, "kind": "lane", "id": sub.id, "title": sub.title or sub.id, "status": st_l}, accept=accept, redact=True)
                if isinstance(sub, pages.Page):
                    _load_page_deps(ro, subs, (sub,))
                    st = ro.state(subs, seq_n)
                    if pages.withdrawn(st, sub, pages.posts_by(st)):
                        return _json(404, {"error": "not_found"})
                    return _json(200, {"drive": drive_id, "kind": "page", "id": sub.id}, accept=accept, redact=True)
                if isinstance(sub, Approval):
                    if sub.change:
                        subs.update(ro.by_ids((sub.change,)))
                    _load_posts(ro, subs, (sub.id,))
                    ch = subs.get(sub.change)
                    if isinstance(ch, Change):
                        _load_ask_chains(ro, subs, (ch.ask,))
                    if not sub.open and sub.answer is None and sub.closed is None:
                        subs.update(ro.by_kind("Post"))
                    st = ro.state(subs, seq_n)
                    posts = pages.posts_by(st)
                    if pages.rejected(st, sub, posts):
                        return _json(404, {"error": "not_found"})
                    if isinstance(ch, Change) and _exact_approval(st, ch, posts) is not None and _in_drive_asks(st, ch.ask):
                        return _json(200, {"drive": drive_id, "kind": "approval", "id": sub.id, "lane": ch.lane}, accept=accept, redact=True)
                    cl = pages.closed_line(st, sub, at, posts)
                    lbl = ch.title if isinstance(ch, Change) and ch.title else sub.id
                    return _json(200, {"drive": drive_id, "kind": "item", "subject_kind": "approval", "id": sub.id, "title": lbl, "status": "withdrawn" if cl else (pages.answer_label(sub) or "done"), **({"reason": cl} if cl else {})}, accept=accept, redact=True)
                if isinstance(sub, Decision):
                    _load_posts(ro, subs, (sub.id,))
                    if not sub.open and sub.answer is None and sub.closed is None:
                        subs.update(ro.by_kind("Post"))
                    st = ro.state(subs, seq_n)
                    posts = pages.posts_by(st)
                    if pages.rejected(st, sub, posts):
                        return _json(404, {"error": "not_found"})
                    if sub.open and not isinstance(sub, PastQueue):
                        return _json(200, {"drive": drive_id, "kind": "decision", "id": sub.id}, accept=accept, redact=True)
                    cl = pages.closed_line(st, sub, at, posts)
                    lbl = title(sub.doc) or sub.title or sub.id
                    return _json(200, {"drive": drive_id, "kind": "item", "subject_kind": "decision", "id": sub.id, "title": lbl, "status": "withdrawn" if cl else (pages.answer_label(sub) or "done"), **({"reason": cl} if cl else {})}, accept=accept, redact=True)
                if isinstance(sub, Change):
                    if sub.approval:
                        subs.update(ro.by_ids((sub.approval,)))
                        _load_posts(ro, subs, (sub.approval,))
                    _load_ask_chains(ro, subs, (sub.ask,))
                    st = ro.state(subs, seq_n)
                    if _in_drive_asks(st, sub.ask) and (app := _exact_approval(st, sub, pages.posts_by(st))) is not None:
                        return _json(200, {"drive": drive_id, "kind": "approval", "id": app.id, "lane": sub.lane}, accept=accept, redact=True)
                    return _json(200, {"drive": drive_id, "kind": "item", "subject_kind": "change", "id": sub.id, "title": sub.title or sub.id, "status": sub.status or "open"}, accept=accept, redact=True)
                if isinstance(sub, Task):
                    subs.update(ro.open_subjects())
                    if deps := [dep for dep in hosts.deps(sub) if dep not in subs]:
                        subs.update(ro.by_ids(deps))
                    st = ro.state(subs, seq_n)
                    runs = [r for r in st.live(Run) if r.about == sub.id]
                    active_run = any(r.held is None for r in runs)
                    st_t = ("working" if active_run else "queued") if sub.open else ("done" if sub.outcome in pages.OK else "stopped" if sub.outcome == "stopped" else "failed")
                    why = pages.wait_reason(st, sub, runs, at) if sub.open and not active_run else (None if st_t == "done" else sub.why)
                    lbl = pages.heading(sub.title, sub.advances or sub.needs.get("item") or sub.brief, 120)
                    return _json(200, {"drive": drive_id, "kind": "item", "subject_kind": "task", "id": sub.id, "title": lbl, "status": st_t, **({"reason": why} if why else {})}, accept=accept, redact=True)
                if isinstance(sub, Run):
                    subs.update(ro.open_subjects())
                    if sub.about and sub.about not in subs:
                        subs.update(ro.by_ids((sub.about,)))
                    st = ro.state(subs, seq_n)
                    st_r, _, why = pages.run_status(st, sub)
                    return _json(200, {"drive": drive_id, "kind": "item", "subject_kind": "run", "id": sub.id, "about": sub.about, "title": _run_label(st.subjects, sub), "status": st_r, **({"reason": why} if why else {})}, accept=accept, redact=True)
                if isinstance(sub, Ask):
                    st = ro.state(subs, seq_n)
                    st_a = "stopped" if sub.stopped else "open" if sub.open else "done"
                    return _json(200, {"drive": drive_id, "kind": "item", "subject_kind": "ask", "id": sub.id, "title": pages.ask_heading(st, sub, 72), "status": st_a, **({"reason": sub.stopped} if sub.stopped else {})}, accept=accept, redact=True)
                return _json(200, {"drive": drive_id, "kind": "item", "subject_kind": type(sub).__name__.lower(), "id": sub.id, "title": getattr(sub, "title", None) or sub.id}, accept=accept, redact=True)

    def _resolve_remote_worker(
        self, node: str | None, body: Mapping[str, Any], qdrive: str | None
    ) -> tuple[str | None, Run | None, str | None]:
        if not node:
            return None, None, "no open remote run for peer"
        raw_data = body.get("data")
        explicits = [
            v
            for v in (
                body.get("drive"),
                raw_data.get("drive") if isinstance(raw_data, Mapping) else None,
                qdrive,
            )
            if isinstance(v, str) and v
        ]
        if len(set(explicits)) > 1:
            return None, None, f"conflicting drive {explicits[0]} vs {explicits[1]}"
        explicit = explicits[0] if explicits else None
        with self._ro_drives() as ro_store:
            rows = ro_store.db.execute(
                "select drive, id, data from subjects where kind = 'Run' and json_valid(data) "
                "and json_extract(data, '$.wait') is not null and json_extract(data, '$.workspace') = ?",
                (node,),
            ).fetchall()
            matches: list[tuple[str, Run]] = []
            for dr, rid, raw in rows:
                sub = ro_store.of(dr).decode_rows(((rid, "Run", raw),)).get(rid)
                if isinstance(sub, Run) and sub.open and sub.workspace == node and hosts.host(sub) == "remote":
                    matches.append((dr, sub))
            if not matches:
                return None, None, f"no open remote run for {node}"
            if len(matches) > 1:
                return None, None, f"ambiguous drive for remote peer {node}"
            owned_drive, auth_run = matches[0]
            id_rows = ro_store.run_drives(auth_run.id)
            if len(id_rows) != 1 or id_rows[0][0] != owned_drive:
                return None, None, f"ambiguous drive for run {auth_run.id}"
            if explicit and explicit != owned_drive:
                return None, None, f"run {auth_run.id} belongs to {owned_drive}, not {explicit}"
            return owned_drive, auth_run, None

    @staticmethod
    def _is_approval_path(path: str) -> bool:
        return (
            path.startswith("/api/drives/")
            and len(parts := path[12:].split("/")) == 4
            and parts[1] == "lanes"
            and parts[3] == "approval"
        )

    @classmethod
    def _approval_scope(cls, path: str, qs: Mapping[str, list[str]]) -> tuple[str, str, str] | None:
        if not cls._is_approval_path(path):
            return None
        parts = path[12:].split("/")
        drive_id, lane_id, ids = unquote(parts[0]), unquote(parts[2]), qs.get("id", [])
        pr_id = ids[0] if len(ids) == 1 else ""
        if any(not v or "/" in v or "\x00" in v for v in (drive_id, lane_id)) or not pr_id or "\x00" in pr_id:
            return None
        return drive_id, lane_id, pr_id

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, local: bool) -> None:
        t0 = time.monotonic_ns() if diag.ENABLED else 0
        span: dict[str, Any] | None = None
        sub: dict[str, Any] | None = None
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            t_head = time.monotonic_ns() if diag.ENABLED else 0
            method, target, _ = head[0].split(" ", 2)
            headers = {k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in head[1:] if line)}
            path, _, query = target.partition("?")
            diag_op = headers.get("x-ccu-diag-op", "") if diag.ENABLED else ""
            worker = method == "POST" and path in ("/ccu", "/box")
            qs, signed = parse_qs(query, keep_blank_values=True), secrets.compare_digest(headers.get("x-ccu-token", ""), self.token)
            qdrive, same = qs.get("drive", [None])[0], bool(host := headers.get("host")) and headers.get("origin", "").partition("://")[2] == host
            is_steps = path.startswith("/api/run/") and path.endswith("/steps")
            is_app_post = method == "POST" and self._is_approval_path(path)
            who = None if local or worker or not self.owner else await self._whois(writer)
            denied = not local and not worker and not (isinstance(p := (who or {}).get("UserProfile"), Mapping) and p.get("LoginName") == self.owner)
            ready = all(d.ready for d in self.daemon.daemons.values())
            _, err = self._dm(qdrive, read_only=True) if not denied and method == "GET" and (path in ("/stream", "/history") or is_steps) else (None, b"")
            t_pre = time.monotonic_ns() if diag.ENABLED else 0
            if diag.ENABLED:
                rec_type = "web_drives" if (method == "GET" and path == "/api/drives") else "web_write" if (method == "POST" and path == "/api/answers") else "web_read"
                span = diag.new_span(rec_type, method=method, path=path, diag_op=diag_op)
                span["t0_ns"] = t0
                diag.add_phase("http_head_ms", (t_head - t0) / 1e6, span)
                diag.add_phase("http_precheck_ms", (t_pre - t_head) / 1e6, span)
                if rec_type == "web_read":
                    sub = diag.new_subspan()
            if denied or (not ready and (path in ("/stream", "/history", "/act", "/api/answers", "/ccu") or is_steps or is_app_post)):
                if not denied and path == "/stream":
                    return
                if method == "POST":
                    await reader.readexactly(int(headers.get("content-length", "0")))
                code, out = (403, {"error": FORBIDDEN}) if denied else (403, {"refused": STARTING}) if path == "/ccu" else (503, {"error": STARTING})
                reply = response(code, json.dumps(out).encode(), cache="no-store")
            elif err:
                reply = err
            elif method == "GET" and (path == "/api/drives" or path.startswith("/api/drives/")):
                if span is not None:
                    with diag.use_span(span), diag.use_subspan(sub):
                        reply = self.drives_api(path, qs, headers.get("accept-encoding", ""), headers.get("x-ccu-defer", ""))
                else:
                    reply = self.drives_api(path, qs, headers.get("accept-encoding", ""), headers.get("x-ccu-defer", ""))
            elif method == "GET" and path.startswith("/api/pages/"):
                reply = self.page_html_api(path, qdrive, headers.get("accept-encoding", ""), as_json=qs.get("format") == ["json"])
            elif method == "GET" and path == "/api/resolve":
                reply = self.resolve_link_api(qs, headers.get("accept-encoding", ""))
            elif method == "GET" and path == "/stream":
                assert qdrive is not None
                raw_mode, raw_since = qs.get("mode", [""])[0], qs.get("since", [""])[0]
                if raw_mode not in ("", "notify"):
                    reply = _json(400, {"error": "invalid_mode"})
                elif raw_since and not (raw_since.isascii() and raw_since.isdigit()):
                    reply = _json(400, {"error": "invalid_since"})
                else:
                    raw_last = headers.get("last-event-id") or ""
                    after_n = int(raw_last) if raw_last.isascii() and raw_last.isdigit() else 0
                    since_n = int(raw_since) if raw_since else None
                    if span is not None:
                        with diag.use_span(span), diag.use_subspan(sub):
                            return await self.stream(reader, writer, after_n, qdrive, since=since_n)
                    return await self.stream(reader, writer, after_n, qdrive, since=since_n)
            elif method == "GET" and path == "/history":
                assert qdrive is not None
                if span is not None:
                    with diag.use_span(span), diag.use_subspan(sub):
                        page_out = self.page(before=int(b) if (b := qs.get("before", [""])[0]) else None, drive=qdrive)
                        te0 = time.monotonic_ns()
                        reply = response(200, json.dumps(page_out).encode())
                        diag.add_phase("encode_ms", (time.monotonic_ns() - te0) / 1e6, span)
                else:
                    reply = response(200, json.dumps(self.page(before=int(b) if (b := qs.get("before", [""])[0]) else None, drive=qdrive)).encode())
            elif method == "GET" and is_steps:
                out: dict[str, Any] | None = {"error": FORBIDDEN}
                bad = False
                if signed:
                    assert qdrive is not None
                    rid, raw_after = unquote(path[9:-6]), qs.get("after", [""])[0]
                    if raw_after and not (raw_after.isascii() and raw_after.isdigit()):
                        bad, out = True, {"error": "invalid_after"}
                    else:
                        with self._reader(qdrive) as ro, ro.snapshot():
                            r = ro.by_ids((rid,)).get(rid)
                        p = Path(r.stream) if isinstance(r, Run) and r.stream else None
                        out = steps(p, int(raw_after or 0)) if p and p.is_file() else None
                body = SECRET.sub(r"\1…", json.dumps(out, default=sorted)).encode() if out else b""
                code = 403 if not signed else 400 if bad else 200 if out else 404
                reply = response(code, body, cache="no-store" if code != 200 else "no-cache", headers=NOSNIFF)
            elif method == "POST" and path == "/api/answers":
                tb0 = time.monotonic_ns() if span is not None else 0
                raw_body = await reader.readexactly(int(headers.get("content-length", "0")))
                if span is None:
                    _, reply = await self._on_writer(self.answer_api(raw_body, same and signed))
                else:
                    tb1 = time.monotonic_ns()
                    diag.add_phase("http_body_read_ms", (tb1 - tb0) / 1e6, span)
                    t_enq = tb1
                    t_w_end = 0

                    async def _run_answer() -> tuple[int, bytes]:
                        nonlocal t_w_end
                        tw_start = time.monotonic_ns()
                        diag.add_phase("writer_queue_ms", (tw_start - t_enq) / 1e6, span)
                        with diag.use_span(span):
                            res = await self.answer_api(raw_body, same and signed)
                        t_w_end = time.monotonic_ns()
                        diag.add_phase("writer_exec_ms", (t_w_end - tw_start) / 1e6, span)
                        return res

                    _, reply = await self._on_writer(_run_answer())
                    if t_w_end:
                        diag.add_phase("writer_return_wait_ms", (time.monotonic_ns() - t_w_end) / 1e6, span)
            elif is_app_post:
                raw_body = await reader.readexactly(int(headers.get("content-length", "0")))
                if (scope := self._approval_scope(path, qs)) is None:
                    reply = _json(404, {"error": "not_found"})
                else:
                    _, reply = await self._on_writer(self.approve_api(*scope, raw_body, same and signed))
            elif method == "POST" and path in ("/act", "/ccu", "/box"):
                body = json.loads(await reader.readexactly(int(headers.get("content-length", "0"))))
                if worker:
                    who = None if local else await self._whois(writer)
                    node = name.partition(".")[0] if isinstance(n := (who or {}).get("Node"), Mapping) and isinstance(name := n.get("Name"), str) else None
                    dr, auth_run, why = self._resolve_remote_worker(node, body, qdrive)
                    if why is not None or auth_run is None or dr is None:
                        reply = response(403, json.dumps({"refused": why or "no open remote run"}).encode(), cache="no-store")
                    else:
                        dm, err = self._dm(dr)
                        if err or dm is None:
                            msg = f"drive {dr} is inert" if self._is_inert(dr) else f"unknown drive {dr}"
                            reply = response(403, json.dumps({"refused": msg}).encode(), cache="no-store")
                        elif path == "/box":
                            await self._on_writer(dm.wait_ready())
                            with self._ro_drives() as ro_store:
                                paused = ro_store.paused(dr)
                            if paused:
                                reply = response(403, json.dumps({"refused": f"drive {dr} is paused"}).encode(), cache="no-store")
                            else:
                                cur = asyncio.get_running_loop()
                                out_w = writer if self._writer_loop in (None, cur) else _BridgeWriter(writer, cur)
                                return await self._on_writer(dm.box(out_w, auth_run, body, local=False))
                        else:
                            data = {**(body.get("data") or {}), "run": auth_run.id}
                            if body.get("kind") in ("show", "spend", "log"):
                                with self._reader(dr) as ro:
                                    ans = read_db(ro.db, body["kind"], body.get("subject", ""), data, now=self.daemon.now(), local=False, drive=dr, prof=config.settings())
                            else:
                                ans = await self._on_writer(dm.respond({**body, "data": data}, local=False))
                            reply = response(403 if "refused" in ans else 200, json.dumps(ans, default=sorted).encode())
                else:
                    dr = body.get("drive") or qdrive
                    dm, err = self._dm(dr)
                    if err or dm is None:
                        reply = err
                    else:
                        _, reply = await self._on_writer(self.act(body, same and signed, dm))
            else:
                _, reply = served_board(path, self.token, headers.get("accept-encoding", "")) if method == "GET" else (404, _json(404, {"error": "not_found"}))
            tw0 = time.monotonic_ns() if span is not None else 0
            writer.write(reply)
            await writer.drain()
            if span is not None:
                diag.add_phase("write_drain_ms", (time.monotonic_ns() - tw0) / 1e6, span)
                if sub is not None:
                    span["sub"] = sub
                diag.finish_span(span)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    def _parse_write_api(
        self, raw: bytes, allowed: bool, fields: tuple[str, ...], drive_id: str | None = None
    ) -> tuple[dict[str, Any] | None, Daemon | None, tuple[int, bytes] | None]:
        t0 = time.monotonic_ns() if diag.ENABLED else 0
        if not allowed:
            return None, None, (403, _json(403, {"error": FORBIDDEN}))
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            return None, None, (400, _json(400, {"error": "invalid json"}))
        if not isinstance(body, dict) or (extra := sorted(set(body) - set(fields))):
            return None, None, (400, _json(400, {"error": f"unexpected fields: {', '.join(extra)}" if isinstance(body, dict) else "invalid body"}))
        if bad := next((k for k in fields if not (isinstance(v := body.get(k), str) and v.strip())), None):
            return None, None, (400, _json(400, {"error": f"{bad} is required"}))
        if drive_id is not None and body["action"] not in APPROVAL_ACTIONS:
            return None, None, (400, _json(400, {"error": "action must be approve or hold"}))
        dr = body["drive"] if drive_id is None else drive_id
        dm, err = self._dm(dr)
        if err or dm is None:
            return None, None, (int(err.split(b" ", 2)[1]) if err else 404, err)
        if dm._is_paused():
            return None, None, (409, _json(409, {"error": f"drive {dm.drive} is paused"}))
        t1 = time.monotonic_ns() if diag.ENABLED else 0
        dm.flush(skip="github.delivery")
        t2 = time.monotonic_ns() if diag.ENABLED else 0
        dm.drain()
        if diag.ENABLED:
            t3 = time.monotonic_ns()
            diag.add_phase("parse_validate_ms", (t1 - t0) / 1e6)
            diag.add_phase("parse_flush_ms", (t2 - t1) / 1e6)
            diag.add_phase("parse_drain_ms", (t3 - t2) / 1e6)
        return body, dm, None

    async def answer_api(self, raw: bytes, allowed: bool) -> tuple[int, bytes]:
        body, dm, fail = self._parse_write_api(raw, allowed, ANSWER_FIELDS)
        if fail is not None or body is None or dm is None:
            return fail or (400, _json(400, {"error": "invalid body"}))
        dec_id, opt_id, rev, req_id = body["id"], body["option_id"], body["revision"], body["request_id"]
        if diag.ENABLED and (sp := diag.current_span()) is not None:
            sp["request_id"] = req_id
            sp["drive"] = dm.drive
            sp["dec_id"] = dec_id
        dec = dm.state.subjects.get(dec_id)
        if prior := dm.log.answer_request(req_id):
            seq_p, sub_p, dp = prior
            ok = (sub_p, dp.get("option_id"), dp.get("revision")) == (dec_id, opt_id, rev) and isinstance(dec, Decision) and dec.answer_seq == seq_p and dec.answer is not None
            return (200, _json(200, {"saved": True, "private": True, "receipt": seq_p, "option_id": opt_id, "label": dec.answer})) if ok else (409, _json(409, {"error": "request_id already used for a different answer"}))
        t_chk0 = time.monotonic_ns() if diag.ENABLED else 0
        if isinstance(dec, Approval | PastQueue):
            return 400, _json(400, {"error": "approvals require the head-bound approval path"})
        if not isinstance(dec, Decision) or not dec.open or pages.rejected(dm.state, dec) or decision_revision(dec) != rev:
            return 409, _json(409, {"error": STALE})
        if (label := {o["id"]: o["label"] for o in decision_options(dec)}.get(opt_id)) is None:
            return 409, _json(409, {"error": f"unknown option_id {opt_id}"})
        t_sub0 = time.monotonic_ns() if diag.ENABLED else 0
        committed = dm.submit("decision.answered", dec_id, {"answer": label, "source": "web", "option_id": opt_id, "revision": rev, "request_id": req_id})[dec_id]
        t_sub1 = time.monotonic_ns() if diag.ENABLED else 0
        if committed.answer is None or committed.answer_seq is None:
            return 409, _json(409, {"error": STALE})
        resp = _json(200, {"saved": True, "private": True, "receipt": committed.answer_seq, "option_id": opt_id, "label": committed.answer})
        if diag.ENABLED:
            t_enc1 = time.monotonic_ns()
            diag.add_phase("answer_rev_opts_ms", (t_sub0 - t_chk0) / 1e6)
            diag.add_phase("answer_submit_ms", (t_sub1 - t_sub0) / 1e6)
            diag.add_phase("encode_resp_ms", (t_enc1 - t_sub1) / 1e6)
        return 200, resp

    async def approve_api(
        self, drive_id: str, lane_id: str, approval_id: str, raw: bytes, allowed: bool
    ) -> tuple[int, bytes]:
        body, dm, fail = self._parse_write_api(raw, allowed, APPROVE_FIELDS, drive_id)
        if fail is not None or body is None or dm is None:
            return fail or (400, _json(400, {"error": "invalid body"}))
        action, head, req_id = body["action"], body["head"], body["request_id"]
        want, flag = APPROVAL_ACTIONS[action], "approved" if action == "approve" else "held"
        if prior := dm.log.answer_request(req_id):
            seq_p, sub_p, dp = prior
            cur = dm.state.subjects.get(approval_id)
            ok = (sub_p, dp.get("answer"), dp.get("head"), dp.get("lane")) == (approval_id, want, head, lane_id) and isinstance(cur, Approval) and cur.answer_seq == seq_p and cur.answer == want
            return (200, _json(200, {flag: True, "action": action, "head": head, "request_id": req_id, "receipt": seq_p} | _approval_delivery(dm.state, cur))) if ok else (409, _json(409, {"error": "request_id already used for a different approval"}))
        app, ln = dm.state.subjects.get(approval_id), dm.state.subjects.get(lane_id)
        ch = dm.state.subjects.get(app.change) if isinstance(app, Approval) else None
        if not isinstance(app, Approval) or not isinstance(ln, Lane) or not isinstance(ch, Change) or ch.lane != lane_id or not _in_drive_asks(dm.state, ch.ask) or not ch.open or ch.status != "open" or pages.rejected(dm.state, app):
            return 404, _json(404, {"error": "not_found"})
        if not app.open or ch.head != head or not _approval_eligible(dm.state, ch, app, writable=True):
            return 409, _json(409, {"error": STALE})
        committed = dm.submit("decision.answered", approval_id, {"answer": want, "source": "web", "head": head, "request_id": req_id, "lane": lane_id})[approval_id]
        if committed.answer != want or committed.answer_seq is None:
            return 409, _json(409, {"error": STALE})
        return 200, _json(200, {flag: True, "action": action, "head": head, "request_id": req_id, "receipt": committed.answer_seq} | _approval_delivery(dm.state, committed))

    async def act(self, body: Mapping[str, Any], allowed: bool, daemon: Daemon) -> tuple[int, bytes]:
        dm = daemon

        def out(code: int, data: Mapping[str, Any]) -> tuple[int, bytes]:
            return code, _json(code, data)

        if not allowed or body.get("fromCustom"):
            return out(403, {"error": FORBIDDEN if not allowed else CUSTOM})
        if dm._is_paused():
            return out(409, {"error": f"drive {dm.drive} is paused"})
        action = body.get("action")
        if action == "question":
            text, req_id, about = body.get("value"), body.get("request_id"), body.get("about")
            if not isinstance(text, str) or not text.strip():
                return out(400, {"error": "question text is required"})
            if not isinstance(req_id, str) or not req_id.strip():
                return out(400, {"error": "request_id is required"})
            if about is not None and (not isinstance(about, str) or not about.strip()):
                return out(400, {"error": "about must be a non-empty string"})
            dm.flush(skip="github.delivery")
            dm.drain()
            if seen := dm.log.receipt("question", req_id):
                if (seen.get("text"), seen.get("about")) == (text, about):
                    return out(200, {"seq": seen["seq"], "request_id": req_id})
                return out(409, {"error": f"request_id {req_id} already used for a different question"})
            if (lane := _question_lane(dm.state, dm.drive, about)) is None:
                msg = f"{about} is not an item in {dm.drive}" if about else f"drive {dm.drive} has no active lane"
                return out(409, {"error": msg})
            ev_data = {"text": text, "request_id": req_id, "lane": lane} | ({"about": about} if about is not None else {})
            state = dm.submit("owner.said", f"{WEB}{uuid.uuid4()}", ev_data)
            return out(200, {"seq": state.seq, "request_id": req_id})
        if isinstance(action, str) and (action == "ask" or action.startswith("ask:")):
            text, req_id = body.get("value"), body.get("request_id")
            if not isinstance(text, str) or not text.strip():
                return out(400, {"error": "ask text is required"})
            if not isinstance(req_id, str) or not req_id.strip():
                return out(400, {"error": "request_id is required"})
            explicit = action[4:] if action.startswith("ask:") else body.get("lane")
            if explicit is not None and (not isinstance(explicit, str) or not explicit.strip()):
                return out(400, {"error": "coordinator lane must be a non-empty string"})
            dm.flush(skip="github.delivery")
            dm.drain()
            if (coord := _ask_coordinator(dm.state, dm.drive, writable=True)) is None:
                return out(409, {"error": f"drive {dm.drive} has no active coordinator"})
            target = explicit or coord
            res = dm.answer({"kind": "steer", "subject": target, "data": {"text": text, "request_id": req_id}}, local=True)
            if "refused" in res:
                return out(409, {"error": res["refused"]})
            return out(200, res | {"lane": target, "request_id": req_id})
        if isinstance(action, str) and action.startswith("stop:"):
            task_id, why, has_exp, expected_run, req_id = (
                action[5:],
                body.get("value", ""),
                "expected_run" in body,
                body.get("expected_run"),
                body.get("request_id"),
            )
            if not task_id.strip():
                return out(400, {"error": "task id is required"})
            if not isinstance(why, str):
                return out(400, {"error": "stop reason must be a string"})
            if not has_exp or (expected_run is not None and (not isinstance(expected_run, str) or not expected_run.strip())):
                return out(400, {"error": "expected_run must be a non-empty run id or null"})
            if expected_run is None:
                if not why.strip():
                    return out(400, {"error": "stop reason is required"})
                if not isinstance(req_id, str) or not req_id.strip():
                    return out(400, {"error": "request_id is required"})
            elif req_id is not None and (not isinstance(req_id, str) or not req_id.strip()):
                return out(400, {"error": "request_id must be a non-empty string"})
            dm.flush(skip="github.delivery")
            dm.drain()
            if req_id is not None and (seen := dm.log.receipt("stop", req_id)):
                if (seen.get("task"), seen.get("expected_run"), seen.get("why")) == (task_id, expected_run, why):
                    return out(200, {"seq": seen["seq"], "task": task_id, "expected_run": expected_run, "request_id": req_id})
                return out(409, {"error": f"request_id {req_id} already used for a different stop"})
            if expected_run is not None:
                t = dm.state.subjects.get(task_id)
                cur = current_task_run(dm.state.subjects, t) if isinstance(t, Task) else None
                if not isinstance(t, Task) or (t.open and cur is not None and cur.id == expected_run and not _stop_eligible(dm.state, cur, writable=True)):
                    return out(409, {"error": f"{task_id} is not an eligible running worker task"})
            data = {"why": why, "source": "web", "expected_run": expected_run} | ({"request_id": req_id} if req_id else {})
            res = dm.answer({"kind": "task.stopped", "subject": task_id, "data": data}, local=True)
            if "refused" in res:
                return out(409, {"error": res["refused"]})
            return out(200, res | {"task": task_id, "expected_run": expected_run} | ({"request_id": req_id} if req_id else {}))
        try:
            outcome = self.heard(body["action"], dm)
        except WebError as error:
            return out(400, {"error": str(error)})
        dm.drain()
        if (rule := RULES.get(outcome[0])) and (why := rule(dm.state.subjects, outcome[1], outcome[2])):
            return out(409, {"error": why})
        d = outcome[0] == "decision.undone" and dm.state[outcome[1]]
        if d:
            if d.answer_seq is None or d.answer_seq != body.get("answer_seq"):
                won = {"answer": pages.answer_label(d) if d.answer else None, "answer_seq": d.answer_seq}
                return out(409, {"error": UNDONE} | won)
            if isinstance(d, Approval) and _approval_undo_until(dm.state, d, dm.now()) is None:
                return out(409, {"error": UNDO_PASSED})
        state = dm.submit(*outcome)
        if outcome[0] == "decision.undone" and not state[outcome[1]].open:
            return out(409, {"error": UNDONE})
        return out(200, {"seq": state.seq})

    async def stream(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        after: int,
        drive: str,
        *,
        since: int | None = None,
    ) -> None:
        woke, pending, gz = asyncio.Event(), {}, zlib.compressobj(1, wbits=31)
        eof = asyncio.create_task(reader.read(1))
        eof.add_done_callback(lambda _: woke.set())
        self.streams[woke], self.drives[woke] = pending, drive
        try:
            with self._reader(drive) as ro, ro.snapshot() as seq_n:
                pending["sent_seq"] = seq_n
                baseline = max(after, since or 0)
                changed = (since is not None or after > 0) and seq_n > baseline
                payload = json.dumps({"seq": seq_n, "changed": changed})
            raw = f"id: {seq_n}\ndata: {payload}\n\n".encode()
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                b"Content-Encoding: gzip\r\nCache-Control: no-store\r\n\r\n"
                + gz.compress(raw)
                + gz.flush(zlib.Z_SYNC_FLUSH)
            )
            tw0 = time.monotonic_ns() if diag.ENABLED else 0
            await writer.drain()
            if diag.ENABLED and (sp := diag.current_span()) is not None:
                diag.add_phase("write_drain_ms", (time.monotonic_ns() - tw0) / 1e6, sp)
                if (sub := diag.current_subspan()) is not None:
                    sp["sub"] = sub
                diag.finish_span(sp)
            while True:
                await woke.wait()
                if eof.done():
                    return
                woke.clear()
                seq_out = pending.get("seq", seq_n)
                sent_seq = pending.get("sent_seq", seq_out)
                frame = {"seq": seq_out, "changed": True} | ({"moments": m} if (m := pending.get("moments")) else {})
                pending.clear()
                pending["sent_seq"] = sent_seq
                raw = f"id: {seq_out}\ndata: {_redact(json.dumps(frame, default=sorted))}\n\n".encode()
                writer.write(gz.compress(raw) + gz.flush(zlib.Z_SYNC_FLUSH))
                await writer.drain()
        finally:
            eof.cancel()
            if eof.done() and not eof.cancelled():
                eof.exception()
            for d in (self.streams, self.drives):
                d.pop(woke, None)


def served_board(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
    if (spec := BOARD_ASSETS.get(path)) is None:
        return 404, _json(404, {"error": "not_found"})
    name, ctype = spec
    if (file := _board_file(name)) is None:
        return 404, _json(404, {"error": "not_found"})
    raw = file.read_bytes()
    is_html = name == "index.html"
    body = raw.replace(TOKEN, token.encode()) if is_html else raw
    return 200, response(200, body, ctype, accept, cache="no-store", headers=BOARD_HTML_HDRS if is_html else NOSNIFF)


async def run(*args: str) -> str | None:
    try:
        code, out = await spawned(*args)
    except FileNotFoundError:
        return None
    return out if code == 0 else None


async def tailscale() -> dict[str, Any] | None:
    if (status := await run("tailscale", "status", "--self", "--peers=false", "--json")) is None:
        return None
    read = json.loads(status)
    me, https = read["Self"], bool(read.get("CertDomains"))
    login = read["User"][str(me["UserID"])]["LoginName"]
    return {"name": me["DNSName"].rstrip("."), "addresses": me["TailscaleIPs"], "login": login, "https": https}
