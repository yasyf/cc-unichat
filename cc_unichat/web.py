from __future__ import annotations

import asyncio
import bisect
import concurrent.futures
import hashlib
import html
import json
import math
import re
import secrets
import ssl
import threading
import uuid
import zlib
from collections import Counter, defaultdict
from collections.abc import Coroutine, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, unquote

from ccu.ro import read_db

from . import config, context, effects, hosts, pages, prcard, speak, spend, webhook
from . import run as runner
from .changes import APPROVE, PR_ID, Approval, Change, PastQueue, change_id, resolve_change, spawned
from .daemon import STARTING, Daemon, Drives, _first, drive_ask
from .doc import REF, DocError
from .effects import EXECUTORS, Outcome, Refused, executor
from .hosts import META, seq
from .log import DriveLog, DriveSlice, Log
from .model import WEB, Ask, Decision, Effect, Event, Lane, Post, Record, Ruling, Run, State, Subject, Task, Wait
from .picture import LOCAL, MODULES, SITE, TYPES, grammar, response
from .reduce import (
    HANDLERS, JUDGE_LEASE, MAIN, RULES, Result, current_task_run, digest, drive_of, lane_of, on, owning, route,
    stopped_msg, task_runs, task_stopped, undo_until,
)
from .run import SECRET, steps, transcript, transcript_source
from .threads import placed

PORT, TOKEN, ASSET, PAGE, SCAN, HOLD_WAIT, MAX_HELD_TRANSCRIPTS, RUNS_PAGE, RUNS_MAX = (
    41330, b"{{token}}", b"{{assets}}", 200, 5, 30.0, 64, 20, 100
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
ASSETS = digest([(SITE / f).read_text() for f in "index.html app.js app.css kinds.js visuals.js package.json drive-shell.js drive-shell.css applet-preview.js".split()])
COALESCE = 2.0
RANKS = ("Incident", "Priority", "")
NAV = (("queue", "Queue"), ("now", "Now"), ("agents", "Agents"), ("history", "History"))
KEYS = {"a": "Approve the PR in focus", "u": "Undo your answer", "1-9": "Pick that option, nine or fewer"}
KEYS |= {"j": "Next item", "k": "Previous item", "o": "Open its full view", "/": "Ask about it"}
KEYS |= {"g": "Go to a screen: q queue, n now, a agents, h history"}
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
SLIM_RUN_DROPS = frozenset("attach outcome result progress has_steps summary task_title held ask".split())
ANSWER_FIELDS = ("drive", "id", "option_id", "revision", "request_id")
APPROVE_FIELDS = ("action", "head", "request_id")


class WebError(ValueError): ...


def _json(code: int, payload: Any, *, accept: str = "", redact: bool = False) -> bytes:
    raw = json.dumps(payload, default=sorted)
    body = (SECRET.sub(r"\1…", raw) if redact else raw).encode()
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


def run_row(
    state: State, r: Run, names: Mapping[str, str], made: Mapping[str, list[dict[str, Any]]], *, full: bool = True
) -> dict[str, Any]:
    st, h, why_r = pages.run_status(state, r)
    aid, ftitle = about_title(state, r.id, names)
    a, extra = state.subjects.get(r.about), {}
    if isinstance(a, Task):
        extra = {"task_title": pages.heading(a.title, a.brief)} | ({"task_brief": a.brief} if full else {})
    row = {f: getattr(r, f) for f in "id role about host attach outcome dollars started finished".split()}
    if full or r.open or st == "failed" or not r.result:
        row["result"] = r.result
    row |= {"produced": made.get(r.id, []), "model": spend.model_of(r), "lane": r.lane or spend.lane_of(state, r.id)}
    row |= {"label": pages.role_name(r.role), "progress": r.progress if r.open else None, "has_steps": bool(r.stream)}
    own = run_title(state, r)
    row |= {"summary": own or extra.get("task_title") or ftitle, "tokens": dict(r.tokens), "live": st == "working"}
    return row | extra | {"held": h, "status": st, "reason": why_r, "ask": aid, "for_title": ftitle}


def change_row(state: State, c: Change, names: Mapping[str, str]) -> dict[str, Any]:
    fs = "id repo number lane url title body head status base branch staging verdict ready refused changed".split()
    ask, app = state.subjects.get(c.ask), c.approval if c.approval and state[c.approval].open else None
    row = {f: getattr(c, f) for f in fs} | {"files": list(c.files), "lead": dict(c.lead), "checks": dict(c.checks)}
    row |= {"reviewed": list(c.reviewed), "stored": list(c.stored), "ask": c.ask, "sections": prcard.row(c.prs[0])}
    row |= {"tap": c.tap["answer"] if c.tap else None, "approval": app, "approval_id": c.approval}
    return row | {"project": project_name(state, ask, names) if isinstance(ask, Ask) else None}


def ask_row(
    state: State,
    a: Ask,
    summary: pages.AskSummary | None,
    held: Mapping[str, set[str]],
    names: Mapping[str, str],
    posts: Sequence[dict[str, Any]],
    ask_pages: Sequence[pages.Page],
    tasks: Sequence[Task],
    changes: Sequence[Change],
    decs: Sequence[Decision],
    words: str | None,
) -> dict[str, Any]:
    s = summary or pages.AskSummary("stopped" if a.stopped is not None else "done", a.stopped, False, (), (), None)
    made = [{"id": p.id, "title": pages.page_title(state, p)} for p in ask_pages]
    extra = {k: v for k, v in (("your_words", words), ("deliverable", context.deliverable_of(a))) if v}
    row = {f: getattr(a, f) for f in ("id", "lane", "about", "words", "open")} | {"progress": s.progress, "pages": made}
    row |= {"has_work": s.has_work, "his": a.parent is None and a.source not in state.subjects} | extra
    row |= {"title": pages.ask_heading(state, a, 72), "status": s.status, "reason": s.reason}
    row |= {"blocks": len(blocking(held, a.id)), "project": project_name(state, a, names), "rank": rank(state, a)}
    row |= {"priorities": list(a.priorities), "posts": list(posts), "on": list(s.on)}
    cs = dict.fromkeys([*(c.id for c in changes), *(c for c in s.controls if isinstance(state[c], Change))])
    ds = dict.fromkeys([*(d.id for d in decs), *(c for c in s.controls if isinstance(state[c], Decision))])
    return row | {"tasks": [t.id for t in tasks], "changes": list(cs), "decisions": list(ds)}


def task_row(
    state: State, t: Task, runs: Sequence[Run], prior: Sequence[dict[str, Any]], at: float, *, full: bool = True
) -> dict[str, Any]:
    row = {f: getattr(t, f) for f in ("id", "ask", "lane", "rank", "open", "outcome", "role")}
    if full or t.open or not t.brief:
        row["brief"] = t.brief
    row |= {"title": pages.heading(t.title, t.brief), "runs": [r.id for r in runs]}
    return row | dict(zip(("status", "reason", "progress", "attempts"), pages.task_info(state, t, runs, prior, at)))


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


def _approval_delivery(state: State, app: Approval) -> dict[str, Any]:
    if (o := _origin(state, app)) is None:
        return {}
    return {"delivered": True} if app.answer_seq in o.inbox[: o.read] else {"waiting_for_run": True} if o.open and app.answer_seq in o.inbox[o.read :] else {}


def _decision_choices(d: Decision, *, isolated: bool = False) -> dict[str, Any]:
    if isolated and not isinstance(d, Approval | PastQueue):
        return {"options": decision_options(d), "revision": decision_revision(d)}
    return {"options": pages.option_labels(d)}


def decision_row(
    state: State, d: Decision, at: float, posts: Mapping[str, Sequence[Post]], *, isolated: bool = False
) -> dict[str, Any]:
    ch = d.change if isinstance(d, Approval) else None
    live = d.open and not pages.rejected(state, d, posts)
    row = {f: getattr(d, f) for f in ("id", "answered_at", "answer_seq", "closed_at", "picked", "ask", "lane")}
    row |= {"answer": pages.answer_label(d) if d.answer else None, "delivered_at": delivered_at(state, d), "open": live, "doc": d.doc}
    row |= {"title": state[ch].title if ch else title(d.doc) or d.title, "change": ch}
    row |= {"undo_until": undo_until(state, d.id), "status": "waiting on you" if live else "done"}
    closed = {"closed": c} if (c := pages.closed_line(state, d, at, posts)) else {}
    return row | closed | _decision_choices(d, isolated=isolated)


def replaced(state: State | None, id: str, log: Log | None) -> str:
    if log is None or not (id.startswith("dec-") or id.startswith("page-dec-")):
        return id
    prefix, did = ("page-", id[5:]) if id.startswith("page-dec-") else ("", id)
    lookup = state.subjects if state is not None else log.by_ids((did,))
    if isinstance(lookup.get(did), Decision) or not (n := did[4:]).isdigit():
        return id
    events = log.events([int(n)])
    if not events or events[0].kind != "decide":
        return id
    if not isinstance(target := events[0].data.get("correct") or events[0].data.get("replaces"), str):
        return id
    resolved = f"{prefix}{target}"
    got = state.subjects if state is not None else log.by_ids((target, resolved))
    return resolved if isinstance(got.get(target), Decision) and resolved in got else id


def item_row(
    state: State, id: str, at: float, log: Log | None = None, *, isolated: bool = False
) -> dict[str, Any] | None:
    req, id = id, replaced(state, id, log)
    alias = {"alias": req} if id != req else {}
    if id == pages.COST or (isinstance(s := state.subjects.get(id), pages.Page) and not pages.withdrawn(state, s)):
        return {"kind": "page"} | pages.view(state, id, at) | alias
    if isinstance(s, Ask):
        kept, _ = pages.units(state, [t.id for t in state.of(Task) if t.ask == id])
        posts = pages.posts_by(state)
        summary = pages.ask_summaries(state, pages.runs_by(state), at, posts).get(id) if s.open else None
        ps = [{"id": p.id, "doc": p.doc, "at": p.at} for p in posts[id] if p.ref]
        pgs, cs = [p for p in state.of(pages.Page) if p.about == id], [c for c in state.of(Change) if c.ask == id]
        ds = [d for d in state.of(Decision) if d.ask == id and not pages.rejected(state, d, posts)]
        words = pages.owner_words(state, [s]).get(id)
        return {"kind": "ask"} | ask_row(
            state, s, summary, holders(state), lane_names(state), ps, pgs, [state[i] for i in kept], cs, ds, words
        )
    if isinstance(s, Task):
        ask_tasks = [t.id for t in state.of(Task) if t.ask == s.ask] if s.ask else [s.id]
        _, absorbed = pages.units(state, ask_tasks)
        runs = [r for r in state.of(Run) if r.role != "judge" and r.about == s.id]
        return {"kind": "task"} | task_row(state, s, runs, absorbed.get(s.id, ()), at)
    if isinstance(s, Change):
        return {"kind": "change"} | change_row(state, s, lane_names(state))
    if isinstance(s, Run):
        return {"kind": "run"} | run_row(state, s, lane_names(state), pages.produced(state))
    if isinstance(s, Ruling):
        return citation(state, s)
    row = decision_row(state, s, at, pages.posts_by(state), isolated=isolated) if isinstance(s, Decision) else None
    return {"kind": "decision", "seq": state.seq} | row | alias if row is not None else None


def citation(state: State, s: Ruling | Record) -> dict[str, Any]:
    r = state.subjects.get(s.id.removeprefix("ruling-")) if isinstance(s, Ruling) else s
    u = f"https://github.com/{r.repo}/blob/{r.commit}/{r.path}" if isinstance(r, Record) and r.repo and r.commit else ""
    base = {"id": s.id} | ({"url": u} if u else {})
    if isinstance(s, Ruling):
        return base | {"kind": "ruling", "words": s.words, "scope": s.scope, "at": s.at, "source": s.source}
    words = w.words if isinstance(w := state.subjects.get(f"ruling-{s.id}"), Ruling) else s.title
    return base | {"kind": s.kind, "title": s.title or s.id, "words": words, "status": s.status, "path": s.path}


def live_drives(state: State) -> set[str]:
    return spend.drives(state) & {a.id for a in state.live(Ask)}


def run_home(state: State, works: set[str], r: Run) -> str:
    ids = r.asks if isinstance(state.subjects.get(r.about), Lane) else (spend.ask_of(state, r.about),)
    return max((spend.ask_drive(state, works, a) or "" for a in ids), key=lambda d: seq(d) if d else 0, default="")


def moment_drive(state: State, works: set[str], m: Mapping[str, Any]) -> str:
    if aid := m.get("ask"):
        return spend.ask_drive(state, works, aid) or ""
    return run_home(state, works, sub) if isinstance(sub := state.subjects.get(m["subject"]), Run) else ""


def drives(state: State, live_asks: Sequence[Ask], works: set[str]) -> tuple[dict[str, str], list[dict[str, Any]]]:
    found = spend.ask_drives(state, works, (a.id for a in live_asks))
    homes = {a.id: found[a.id] or "" for a in live_asks}
    recent: dict[str, int] = {}
    for r in state.live(Run):
        if r.role != "judge" and (d := run_home(state, works, r)):
            recent[d] = max(recent.get(d, 0), seq(r.id))
    ordered = sorted({*works, ""}, key=lambda d: (not d, -recent.get(d, 0), -seq(d) if d else 0))
    rows = [{"id": d, "title": pages.ask_heading(state, state[d], 72) if d else "Outside drives"} for d in ordered]
    return homes, rows


def _selected_drive(
    state: State,
    drive: str | None,
    about: str | None,
    works: set[str],
    live_asks: Sequence[Ask],
    homes: Mapping[str, str],
    drive_rows: Sequence[Mapping[str, Any]],
    all_posts: Mapping[str, Sequence[Post]],
) -> str:
    bare = about.removeprefix("page-") if about else ""
    if drive == "" or (drive and isinstance(state.subjects.get(drive), Ask)):
        return drive
    if about and (aid := spend.ask_of(state, about) or spend.ask_of(state, bare)):
        return spend.ask_drive(state, works, aid) or ""
    if about and isinstance(
        ln := state.subjects.get(getattr(state.subjects.get(about), "about", None) or bare), Lane
    ):
        on_lane = {homes[a.id] for a in live_asks if a.lane == ln.id and homes[a.id]}
        return next((r["id"] for r in drive_rows if r["id"] in on_lane), "")
    if about and (about in state.subjects or bare in state.subjects or about == pages.COST):
        return ""
    waiting = {homes.get(d.ask or "") for d in state.live(Decision) if not pages.rejected(state, d, all_posts)}
    return next((r["id"] for r in drive_rows if r["id"] and r["id"] in waiting), drive_rows[0]["id"])


def _scope_lanes(
    state: State,
    asks: Sequence[Ask],
    tasks: Sequence[Task],
    decs: Sequence[Decision],
    chgs: Sequence[Change],
    today: Sequence[Run],
    selected: str,
) -> set[str]:
    return (
        {s.lane for s in (*asks, *tasks, *decs, *chgs) if s.lane}
        | {p for a in asks for p in a.priorities}
        | {lid for r in today if (lid := r.lane or spend.lane_of(state, r.id))}
        | ({META} if not selected and META in state.subjects else set())
    )


def project(
    state: State, at: float, drive: str | None = None, about: str | None = None, *, isolated: bool = False
) -> dict[str, Any]:
    """Everything the dashboard draws for one drive at time `at`, as one JSON value: a pure function of state."""
    all_posts, live_asks = pages.posts_by(state), list(state.live(Ask))
    all_tasks, works = list(state.of(Task)), live_drives(state)
    homes, drive_rows = drives(state, live_asks, works)
    selected = _selected_drive(state, drive, about, works, live_asks, homes, drive_rows, all_posts)
    if isolated:
        drive_rows = [{"id": selected, "title": pages.ask_heading(state, state[selected], 72)}] if selected in state.subjects else []
    held, asks = holders(state), [a for a in live_asks if homes[a.id] == selected]
    asked = {a.id for a in asks}
    tasks = [t for t in all_tasks if t.ask in asked or (t.open and not selected and t.ask not in homes)]
    live_changes = [c for c in state.live(Change) if homes.get(c.ask or "", "") == selected]
    decisions = [
        d for d in state.of(Decision)
        if (d.ask in asked or ((d.open or undo_until(state, d.id) is not None) and not selected and d.ask not in homes))
        and not pages.rejected(state, d, all_posts)
    ]
    zone = spend.budget(state).zone
    spent_today = spend.spent(state, at, zone)
    today_all = spent_today if isolated else [r for r in spent_today if run_home(state, works, r) == selected]
    cost, today = spend.summary(state, at, today_all), [r for r in today_all if r.role != "judge"]
    ids, today_ids = asked | {s.id for s in (*tasks, *decisions, *live_changes)}, {r.id for r in today}
    lane_ids = _scope_lanes(state, asks, tasks, decisions, live_changes, today, selected)
    scope = tasks if selected else [t for t in all_tasks if t.lane in lane_ids or t.id in ids]
    kept_all, absorbed = pages.units(state, [t.id for t in scope])
    kept = set(kept_all)
    by_lane = pages.grouped((state[i] for i in kept_all), lambda t: t.lane)
    lane_counts = {lid: pages.task_counts(state, (t.id for t in ts)) for lid, ts in by_lane.items()}
    posts_by, since_by, docs = defaultdict(list), {}, [d.doc for d in decisions]
    for i in asked | {d.id for d in decisions if d.open}:
        for p in all_posts.get(i, ()):
            if i in asked:
                docs.append(p.doc)
                if p.ref:
                    posts_by[i].append({"id": p.id, "doc": p.doc, "at": p.at})
            since_by[i] = min(p.at, since_by.get(i, p.at))
    targets = {t for doc in docs for t, _ in REF.findall(json.dumps(doc))}
    names = lane_names(state)
    by_proj: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    asks_by_lane, busy_decs = defaultdict(list), set()
    for a in asks:
        by_proj[project_name(state, a, names)][a.lane or ""].append(a.id)
        for lid in {lid for lid in (a.lane, *a.priorities) if lid}:
            asks_by_lane[lid].append(a.id)
        if a.about and a.wait and a.wait.until:
            busy_decs.add(a.about)
    staff = [
        r for r in state.of(Run)
        if r.role != "judge" and (
            r.about in ids or bool(r.asks & asked) or r.id in today_ids
            or (r.open and r.about in lane_ids and not r.asks)
        )
    ]
    ran = pages.grouped(staff, lambda r: r.lane or spend.lane_of(state, r.id))
    run_at = {lid: max(r.finished or r.started or 0.0 for r in rs) for lid, rs in ran.items()}
    queue = sorted(
        (item(state, d, held, d.id in busy_decs, since_by.get(d.id), names, isolated=isolated) for d in decisions if d.open),
        key=lambda i: (i["answering"], i["rank"], -i["blocks"], i["since"] or 0.0, i["id"]),
    )
    lanes, lane_at = [], {}
    for ln in (ln for ln in state.of(Lane) if ln.id in lane_ids):
        page = p if isinstance(p := state.subjects.get(f"page-{ln.id}"), pages.Page) else None
        head = (page.head or {}) if page else {}
        lane_at[ln.id] = at_ln = max(page.at if page else 0.0, run_at.get(ln.id, 0.0))
        headline = page.title if page and page.blocks else None
        fallback = headline if headline and headline != names[ln.id] else ""
        summary = head.get("summary") or (head.get("glance") or {}).get("status") or fallback
        row = {"id": ln.id, "name": names[ln.id], "rank": ln.rank, "run": ln.run, "at": at_ln}
        row |= {"kind": "priority" if ln.rank < 2 else "project", "asks": asks_by_lane[ln.id]}
        row |= {"title": names[ln.id], "headline": headline, "summary": summary}
        counts = lane_counts.get(ln.id, {"done": 0, "failed": 0, "working": 0, "stopped": 0, "total": 0})
        paid = cost["by"]["lane"].get(ln.id, 0.0)
        lanes.append(row | {"page": page.id if page else None, "tasks": dict(counts), "dollars": paid})
    projs = [
        {
            "name": p,
            "key": p,
            "lanes": [
                {"id": i, "asks": a} for i, a in sorted(d.items(), key=lambda x: (-lane_at.get(x[0], 0.0), x[0]))
            ],
        }
        for p, d in sorted(
            by_proj.items(), key=lambda kv: (-max((lane_at.get(i, 0.0) for i in kv[1]), default=0.0), kv[0])
        )
    ]
    start = spend.bounds(at, zone)[0]
    runs_by, made_by = pages.grouped(staff, lambda r: r.about), pages.produced(state)
    keep = today_ids | {r.id for t in tasks for r in runs_by[t.id]}
    runs = []
    for r in (r for r in staff if r.open or r.id in keep):
        row = run_row(state, r, names, made_by, full=False)
        if row["status"] in ("done", "stopped") and r.id not in today_ids and (r.finished or at) < start:
            row = {k: v for k, v in row.items() if k not in SLIM_RUN_DROPS}
        runs.append(row)
    inc = [
        {"id": a.id, "title": pages.ask_heading(state, a, 72), "drive": homes[a.id]}
        for a in (asks if isolated else live_asks)
        if rank(state, a) == 0
    ]
    out: dict[str, Any] = {"nav": [{"id": id, "label": label, "href": f"#/{id}"} for id, label in NAV], "keys": KEYS}
    drive_title = pages.ask_heading(state, state[selected], 72) if selected else "Outside drives"
    out |= {"drive": selected, "drive_title": drive_title, "drives": drive_rows}
    decs, chgs = sum(i["kind"] == "decision" for i in queue), sum(i["kind"] == "change" for i in queue)
    out["band"] = {"decisions": decs, "changes": chgs, "incidents": inc}
    out |= {"queue": queue, "projects": projs, "priorities": [x for x in lanes if x["rank"] < 2], "lanes": lanes}
    all_pages = [
        p for p in state.of(pages.Page)
        if p.about in ids or p.id.removeprefix("page-") in ids
        or (not p.id.startswith("page-dec-") and p.about in lane_ids)
        or (not selected and p.about not in state.subjects)
    ]
    shown_pages = [p for p in all_pages if not pages.withdrawn(state, p, all_posts)]
    pages_by, sums = pages.grouped(shown_pages, lambda p: p.about), pages.ask_summaries(state, runs_by, at, all_posts)
    tasks_by = pages.grouped((t for t in tasks if t.id in kept), lambda t: t.ask)
    chgs_by, decs_by = pages.grouped(live_changes, lambda c: c.ask), pages.grouped(decisions, lambda d: d.ask)
    words = pages.owner_words(state, asks)
    out["asks"] = {
        a.id: ask_row(
            state,
            a,
            sums[a.id],
            held,
            names,
            posts_by[a.id],
            pages_by[a.id],
            tasks_by[a.id],
            chgs_by[a.id],
            decs_by[a.id],
            words.get(a.id),
        )
        for a in asks
    }
    out["tasks"] = {t.id: task_row(state, t, runs_by[t.id], absorbed.get(t.id, ()), at, full=False) for t in tasks}
    out |= {"runs": runs, "changes": {c.id: change_row(state, c, names) for c in live_changes}}
    out["repos"] = sorted({c.repo for c in state.of(Change)})
    out["decisions"] = {d.id: decision_row(state, d, at, all_posts, isolated=isolated) for d in decisions}
    drive_lanes = {a.lane for a in live_asks if homes[a.id] and a.lane} - lane_ids

    def in_drive(p: pages.Page) -> bool:
        match state.subjects.get(p.id[5:] if p.id.startswith("page-dec-") else p.about):
            case Lane(id=lid):
                return lid in drive_lanes
            case Ask(id=aid) | Task(ask=aid) | Decision(ask=aid) | Change(ask=aid):
                return bool(homes.get(aid or ""))
            case _:
                return False

    listed_pages = shown_pages if selected else [p for p in state.of(pages.Page) if not in_drive(p)]
    out |= {"cost": cost, "listed": pages.listed(state, listed_pages, at, all_posts)}
    out["zone"] = zone
    cost_pages = {} if selected else {pages.COST: pages.view(state, pages.COST, at)}
    out["pages"] = cost_pages | {p.id: pages.view(state, p.id, at, full=False) for p in shown_pages}
    cited = targets | {t for p in all_pages for t, _ in REF.findall(json.dumps((p.blocks, p.head)))}
    out["citations"] = {t: citation(state, s) for t in cited if isinstance(s := state.subjects.get(t), Ruling | Record)}
    return out | {"links": {t: href(state, t) for t in targets if t in state.subjects}}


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


def project_name(state: State, ask: Ask, names: Mapping[str, str]) -> str:
    homed = ask.lane == META or isinstance(ln := state.subjects.get(ask.lane or ""), Lane) and bool(ln.context)
    lid = ask.project if ask.project and ask.project != MAIN else ask.lane if homed else MAIN
    if isinstance(ln := state.subjects.get(lid), Lane) and ln.context:
        return context.project_of(ln.context)
    return names.get(lid, lid)


def item(
    state: State,
    decision: Decision,
    held: Mapping[str, set[str]],
    busy: bool,
    since: float | None,
    names: Mapping[str, str],
    *,
    isolated: bool = False,
) -> dict[str, Any]:
    ask, change = owning(state, decision.id), state[decision.change] if isinstance(decision, Approval) else None
    kinds = (
        (Change, 0, "change", lambda s: s.title or s.id),
        (Task, 1, "task", lambda s: pages.heading((a := s.advances.strip()) or s.title, a or s.brief, 60)),
        (Decision, 2, "decision", lambda s: title(s.doc) or s.title or s.id),
        (Ask, 3, "ask", lambda s: pages.ask_heading(state, s, 60)),
    )
    rows = sorted(
        (n, s.id, {"id": s.id, "kind": k, "title": f(s)})
        for i in blocking(held, decision.id) - ({change.id} if change else set())
        for cls, n, k, f in kinds
        if isinstance(s := state.subjects.get(i), cls)
    )
    level = rank(state, ask) if ask else (state[decision.lane].rank if decision.lane in state.subjects else 2)
    unlocks, head = [r for _, _, r in rows], change.title if change else title(decision.doc) or decision.title
    out = {"id": decision.id, "kind": "change" if change else "decision", "lane": decision.lane, "rank": level}
    out |= {"title": head, "ask": ask.id if ask else None, "runs": [], "answering": busy, "since": since}
    project = project_name(state, ask, names) if ask else names.get(decision.lane)
    out |= {"project": project, "change": change.id if change else None}
    out |= {"priorities": list(ask.priorities) if ask else [], "blocks": len(unlocks), "unlocks": unlocks}
    out |= _decision_choices(decision, isolated=isolated)
    if busy:
        return out | {"why": "Being answered: it ranks lower until the reply comes back"}
    named = [names[p] for p in ask.priorities if p in names and state[p].rank == 1] if level == 1 and ask else []
    labels = [f"“{u['title']}”" for u in unlocks]
    tail = "" if len(labels) < 2 else f" and {labels[1] if len(labels) == 2 else f'{len(labels) - 1} more'}"
    holds = f"holds up {labels[0]}{tail}" if labels else "holds nothing else up"
    why = " · ".join(filter(None, [f"Priority: {', '.join(named)}" if named else RANKS[level], holds]))
    return out | {"why": why}


def title(doc: Mapping[str, Any]) -> str:
    if doc.get("title"):
        return doc["title"]
    first = next((t for b in doc.get("blocks", ()) if (t := b.get("text") or b.get("happened") or "").strip()), "")
    return REF.sub(r"\2", first).strip().splitlines()[0] if first else ""


def href(state: State, target: str) -> str:
    """Where a reference opens on the dashboard: the exact view of the subject, never Slack."""
    if isinstance(s := state.subjects.get(target), Post):
        return href(state, s.about)
    if isinstance(s, Decision) or (isinstance(s, Change) and s.approval and state[s.approval].open):
        return f"#/queue/{s.id if isinstance(s, Decision) else s.approval}"
    if isinstance(s, Lane):
        return f"#/{'priority' if s.rank < 2 else 'lane'}/{s.id}"
    return f"#/page/{s.id}" if isinstance(s, pages.Page) else f"#/item/{s.id}" if isinstance(s, Subject) else ""


def news(before: State, after: State) -> list[dict[str, str]]:
    """What a push tells the owner with a browser notification: a new item waiting on them, or a reply to their ask."""
    d_new = [d for d in after.live(Decision) if not (d.id in before.subjects and before[d.id].open)]
    told = [
        {
            "title": "Needs you",
            "body": after[d.change].title if isinstance(d, Approval) else title(d.doc) or d.title,
            "href": href(after, d.id),
        }
        for d in d_new
    ]
    for p in after.of(Post):
        was = before.subjects.get(p.id)
        if p.ref and not (was and was.ref) and isinstance(asked := after.subjects.get(p.about), Ask):
            body = title(p.doc) or pages.ask_heading(after, asked, 72)
            told.append({"title": "Reply", "body": body, "href": href(after, asked.id)})
    return told


def about_title(state: State | None, id: str | None, names: Mapping[str, str]) -> tuple[str | None, str | None]:
    if not (state and id):
        return None, None
    if isinstance(ask := state.subjects.get(spend.ask_of(state, id) or ""), Ask):
        return ask.id, pages.ask_heading(state, ask, 72)
    return None, names.get(lane) if (lane := spend.lane_of(state, id)) else None


def moment(event: Event, state: State | None, names: Mapping[str, str]) -> dict[str, Any] | None:
    data, subject = event.data, change_id(event.subject)
    ask_id, for_title = about_title(state, subject, names)
    sub = state.subjects.get(subject) if state else None
    match event.kind:
        case "owner.said":
            found = next((a for a in state.of(Ask) if a.source == event.subject), None) if state else None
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


MAPS = frozenset(("pages", "tasks", "asks", "decisions", "changes", "citations", "links"))


def keyed(key: str, value: Any) -> dict[str, Any] | None:
    return value if key in MAPS else {r["id"]: r for r in value} if key == "runs" else None


def fingerprints(view: Mapping[str, Any]) -> dict[str, Any]:
    return {
        k: {sk: digest(sv) for sk, sv in items.items()} if (items := keyed(k, v)) is not None else digest(v)
        for k, v in view.items()
    }


def diff_view(prev: Mapping[str, Any], curr: Mapping[str, Any], view: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, d in curr.items():
        if prev.get(k) == d:
            continue
        if (items := keyed(k, view[k])) is not None:
            old = prev.get(k, {})
            out[k] = {sk: items[sk] for sk, sd in d.items() if old.get(sk) != sd} | {
                sk: None for sk in old if sk not in d
            }
        else:
            out[k] = view[k]
    return out


def _walk_refs(ro: Log, subs: dict[str, Subject], *, depth: int = 8) -> None:
    seen = set[str]()
    for _ in range(depth):
        need: list[str] = []
        for sid, s in list(subs.items()):
            if sid in seen:
                continue
            seen.add(sid)
            for attr in ("about", "ask", "parent", "lane", "change", "approval", "bypass", "decision", "source"):
                if isinstance(v := getattr(s, attr, None), str) and v and v not in subs:
                    need.append(v)
            if isinstance(s, Run):
                need.extend(a for a in s.asks if a not in subs)
            elif isinstance(s, Task):
                need.extend(d for d in s.after if d not in subs)
        if not need:
            break
        subs.update(ro.by_ids(need))
    for s in list(subs.values()):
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
        if refs := [s.ref for s in subs.values() if isinstance(s, Post) and s.ref]:
            subs.update(ro.by_field("to", refs, ("Post",)))


def _load_page_deps(ro: Log, subs: dict[str, Subject], pgs: Iterable[Subject]) -> None:
    if not (loaded := [p for p in pgs if isinstance(p, pages.Page)]):
        return
    if targets := [x for p in loaded for x in (p.id.removeprefix("page-"), p.about) if x and x not in subs]:
        subs.update(ro.by_ids(targets))
    _load_posts(ro, subs, (x for p in loaded for x in (p.id, p.id.removeprefix("page-"), p.about)))


def _load_spend(ro: Log, subs: dict[str, Subject], at: float) -> None:
    subs.update(ro.by_ids((spend.BUDGET, META)))
    subs.update(ro.by_kind("Lane", "Raise"))
    subs.update(ro.open_subjects(("Run",)))
    plan = subs.get(spend.BUDGET)
    if isinstance(plan, spend.Budget) and (extra := [k for k in plan.ceilings if k not in spend.RANKS]):
        subs.update(ro.by_ids(extra))
    zone = plan.zone if isinstance(plan, spend.Budget) else spend.DEFAULT["zone"]
    start, end = spend.bounds(at, zone)
    subs.update(ro.runs_finished(start))
    subs.update(ro.drive_work_rows())
    subs.update(ro.merged_changes(start, end))
    subs.update(ro.done_posts(start, end))
    _walk_refs(ro, subs)


def _load_item(ro: Log, seq_n: int, req_id: str, at: float, *, isolated: bool = False) -> dict[str, Any] | None:
    sid = replaced(None, req_id, ro)
    subs: dict[str, Subject] = {}
    kw = {"isolated": True} if isolated else {}
    if sid == pages.COST:
        _load_spend(ro, subs, at)
        subs.update(ro.open_subjects(("Ask",)))
        _load_lane_names(ro, subs, (s.id for s in subs.values() if isinstance(s, Lane)))
        return item_row(ro.state(subs, seq_n), req_id, at, ro, **kw)
    subs.update(ro.by_ids((sid,)))
    if (s := subs.get(sid)) is None:
        if (cited := ro.archived_citations((sid,)).get(sid)) is not None and isinstance(cited[1], Ruling | Record):
            return citation(State(), cited[1]) | {"archived": True, "archive": cited[0], "inert": True}
        return None
    if isinstance(s, pages.Page):
        subs.update(ro.by_kind("Lane"))
        subs.update(ro.open_subjects())
        subs.update(ro.by_ids((spend.BUDGET, s.about, sid.removeprefix("page-"))))
        target = subs.get(sid.removeprefix("page-"))
        about = target if isinstance(target, Decision) else subs.get(s.about)
        sub = subs.get(about.ask or "") if isinstance(about, Decision | Change | Task) else about
        if isinstance(target, Lane):
            subs.update(ro.by_field("lane", (target.id,), ("Ask", "Task", "Decision", "Approval", "PastQueue", "Raise", "Change")))
            l_asks = [x.id for x in subs.values() if isinstance(x, Ask) and x.lane == target.id]
            subs.update(ro.by_field("ask", l_asks, ("Task", "Decision", "Approval", "PastQueue", "Raise", "Change")))
            subs.update(ro.by_field("parent", [x.id for x in subs.values() if isinstance(x, Ask) and x.open and x.lane == target.id], ("Ask",)))
            if target.context:
                subs.update(ro.records_with_prefix(f"{context.project_of(target.context)}/"))
        default_scope = f"ask:{sub.id}" if isinstance(sub, Ask) else "all"
        for blk in s.blocks:
            if blk.get("kind") == "cost":
                _load_spend(ro, subs, at)
                continue
            steps_ids = [i for st in blk.get("steps", ()) for i in st.get("items", ())]
            picked = [*blk.get("items", ()), *blk.get("questions", ()), *blk.get("prs", ()), *steps_ids]
            if blk.get("change"):
                picked.append(blk["change"])
            if picked:
                subs.update(ro.by_ids(picked))
            elif pages.bound(blk):
                sk, _, of = blk.get("scope", default_scope).partition(":")
                work_kinds = ("Task", "Decision", "PastQueue", "Raise", "Change")
                if sk == "all":
                    subs.update(ro.by_field("ask", [x.id for x in subs.values() if isinstance(x, Ask) and x.open], work_kinds))
                elif sk == "ask":
                    subs.update(ro.by_ids((of,)))
                    subs.update(ro.by_field("ask", (of,), work_kinds))
                else:
                    subs.update(ro.by_field("lane", (of,), ("Ask", *work_kinds)))
                    subs.update(ro.prioritized_asks())
                    m_asks = [x.id for x in subs.values() if isinstance(x, Ask) and of in (x.lane, *x.priorities)]
                    subs.update(ro.by_field("ask", m_asks, work_kinds))
        if isinstance(sub, Ask):
            subs.update(ro.by_field("ask", (sub.id,), ("Task", "Decision", "PastQueue", "Raise", "Change")))
        t_ids = [x.id for x in subs.values() if isinstance(x, Task)]
        subs.update(ro.by_field("about", t_ids, ("Run",)))
        r_ids = [x.id for x in subs.values() if isinstance(x, Run)]
        subs.update(ro.by_field("run", r_ids, ("Record", "Change")))
        _load_posts(ro, subs, (x.id for x in subs.values() if isinstance(x, Ask | Decision)))
        _walk_refs(ro, subs)
    elif isinstance(s, Ask):
        subs.update(ro.by_kind("Lane"))
        subs.update(ro.open_subjects())
        subs.update(ro.by_ids((spend.BUDGET,)))
        subs.update(ro.by_field("ask", (sid,), ("Task", "Change", "Decision", "Approval", "PastQueue", "Raise")))
        subs.update(ro.by_field("about", (sid,), ("Page",)))
        d_ids = [x.id for x in subs.values() if isinstance(x, Decision) and x.ask == sid]
        t_ids = [x.id for x in subs.values() if isinstance(x, Task) and x.ask == sid]
        subs.update(ro.by_field("about", t_ids, ("Run",)))
        _load_posts(ro, subs, (sid, *d_ids))
        _walk_refs(ro, subs)
    elif isinstance(s, Task):
        subs.update(ro.open_subjects())
        subs.update(ro.by_ids((spend.BUDGET,)))
        if s.ask:
            subs.update(ro.by_field("ask", (s.ask,), ("Task",)))
        t_ids = [x.id for x in subs.values() if isinstance(x, Task) and (x.ask == s.ask if s.ask else x.id == sid)]
        subs.update(ro.by_field("about", t_ids, ("Run",)))
        _walk_refs(ro, subs)
    elif isinstance(s, Change):
        subs.update(ro.by_kind("Lane"))
        subs.update(ro.open_subjects(("Ask",)))
        _walk_refs(ro, subs)
    elif isinstance(s, Run):
        subs.update(ro.by_kind("Lane"))
        subs.update(ro.open_subjects())
        subs.update(ro.by_field("run", (sid,), ("Record", "Change")))
        _walk_refs(ro, subs)
    elif isinstance(s, Decision):
        subs.update(ro.open_subjects(("Undo",)))
        subs.update(ro.by_ids((spend.BUDGET,)))
        _load_posts(ro, subs, (sid,))
        _walk_refs(ro, subs)
    return item_row(ro.state(subs, seq_n), req_id, at, ro, **kw)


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


def _drive_core(drive_id: str, state: State, *, inert: bool = False) -> tuple[Any, ...]:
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
    root_open = bool(root and root.open) or any(a.open for a in state.of(Ask) if not a.deleted)
    paused = any(ln.paused is not None for ln in state.of(Lane))
    if inert:
        st, active = "done", False
    elif paused:
        st, active = "paused", False
    else:
        st = "waiting on you" if decs else "approval waiting" if has_ctrl else "done" if not root_open and not has_work else "idle" if not has_work else "held" if open_runs and all(r.held is not None for r in open_runs) else "working"
        active = bool(decs or has_ctrl or has_work or root_open)
    return _drive_name(state, drive_id, root), posts, decs, apps, running, open_tasks, st, active


def drive_summary(drive_id: str, state: State, *, inert: bool = False) -> dict[str, Any]:
    name, _, decs, _, running, _, st, active = _drive_core(drive_id, state, inert=inert)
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
    pid = target if target.startswith("page-") else f"page-{target}"
    if PAGE_REF_RE.fullmatch(pid) and isinstance(p := state.subjects.get(pid), pages.Page) and not pages.withdrawn(state, p, posts):
        return f"/api/pages/{pid}"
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
        if not t.startswith("https://") and t not in subs and (t if t.startswith("page-") else f"page-{t}") not in subs
    ]
    return ro.archived_citations(missing) if missing else {}


def _load_ref_pages(ro: Log, subs: dict[str, Subject], payload: Any) -> None:
    pids = [
        pid
        for t in _collect_targets(payload)
        if not t.startswith("https://") and PAGE_REF_RE.fullmatch(pid := t if t.startswith("page-") else f"page-{t}") and pid not in subs
    ]
    if pids:
        loaded = ro.by_ids(pids)
        subs.update(loaded)
        _load_page_deps(ro, subs, loaded.values())


def _page_content_bytes(
    state: State,
    pg: pages.Page,
    posts: Mapping[str, Sequence[Post]],
    *,
    archived: Mapping[str, tuple[str, Subject]] | None = None,
    drive_id: str | None = None,
    standalone: bool = False,
) -> tuple[bytes, str] | None:
    head = pg.head or {}
    story = s.strip() if isinstance(s := head.get("summary"), str) and s.strip() else None
    rg = head.get("glance") if isinstance(head.get("glance"), Mapping) else None
    glance = {k: v.strip() for k in ("tone", "status", "next", "changed") if rg and isinstance(v := rg.get(k), str) and v.strip()} or None
    page_blks = list(pg.blocks)
    if not standalone and not (page_blks or story or glance):
        return None
    links = _scoped_links(state, posts, [page_blks, story, glance], archived=archived, drive_id=drive_id)
    body = {"page_blocks": page_blks, "story": story, "glance": glance, "links": links}
    payload = ({"id": pg.id, "title": pg.title or pg.id} | body) if standalone else body
    raw = SECRET.sub(r"\1…", json.dumps(payload, separators=(",", ":"), ensure_ascii=False, default=sorted)).encode("utf-8")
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
        "sections": {k: sub(v) for k in ("title", "description") if isinstance(v := raw.get(k), str) and v},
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
) -> dict[str, Any]:
    cell = lambda v: v.strip() if isinstance(v, str) else str(v) if isinstance(v, int | float) and not isinstance(v, bool) else ""
    norm = lambda s: " ".join(s.strip().strip("`*_").split()).casefold()
    texts, tables, opt_items, card_blks, rec, reason, seen_opts = [], [], [], [], None, None, False
    for b in (b for b in d.doc.get("blocks") or () if isinstance(b, Mapping)):
        if fields := CARD_FIELDS.get(kind := b.get("kind") or ""):
            blk = {k: b[k] for k in ("kind", *fields) if k in b}
            if "options" in blk:
                blk["options"] = [{k: o[k] for k in ("label", "detail", "cost") if k in o} for o in blk["options"] if isinstance(o, Mapping)]
            elif kind == "change":
                ch = state.subjects.get(cid) if isinstance(cid := b.get("change"), str) else None
                blk["change_detail"] = _change_detail(ch, _exact_approval(state, ch, posts)) if isinstance(ch, Change) and _in_drive_asks(state, ch.ask) else None
            card_blks.append(blk)
        if kind == "text" and isinstance(t := b.get("text"), str) and t.strip():
            texts.append(t.strip())
        elif kind == "options" and not seen_opts:
            seen_opts, opt_items = True, [o for o in b.get("options") or () if isinstance(o, Mapping) and isinstance(o.get("label"), str)]
            rec, reason = b.get("recommended"), r.strip() if isinstance(r := b.get("reason"), str) and r.strip() else None
        elif kind == "table":
            cols, rows = [cell(c) for c in b.get("columns") or ()], [[cell(c) for c in r] for r in b.get("rows") or () if isinstance(r, list | tuple) and r]
            if cols or rows:
                tables.append({"columns": cols, "rows": rows})
    options, notes = decision_options(d), defaultdict(list)
    for tbl in tables:
        for row in tbl["rows"]:
            if k := norm(row[0]):
                notes[k].extend(f"{tbl['columns'][i]}: {v}" if i < len(tbl["columns"]) and tbl["columns"][i] else v for i, v in enumerate(row[1:], 1) if v)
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
    pg = p if isinstance(p := state.subjects.get(f"page-{d.id}"), pages.Page) and not pages.withdrawn(state, p, posts) else None
    split = _page_content_bytes(state, pg, posts, archived=archived, drive_id=drive_id) if pg else None
    page_content_url = f"/api/drives/{quote(drive_id, safe='')}/pages/{quote(pg.id, safe='')}/{split[1]}" if pg and split else None
    since = int(min(p.at for p in ps)) if (ps := posts.get(d.id)) else None
    bkinds = (
        (Change, 0, lambda s: s.title or "A pull request"),
        (Task, 1, lambda s: pages.heading(s.advances or s.title, s.advances or s.brief, 60) or "A task"),
        (Decision, 2, lambda s: title(s.doc) or s.title or ("A pull request approval" if isinstance(s, Approval) else "A decision")),
    )
    b_rows = sorted((n, s.id, fn(s)) for i in blocking(held, d.id) for cls, n, fn in bkinds if isinstance(s := state.subjects.get(i), cls))
    return {
        "id": d.id,
        "ask": d.ask,
        "title": title(d.doc) or d.title or "",
        "since": since,
        "options": options,
        "recommended": rec_label,
        "revision": decision_revision(d),
        "blockers": [{"id": i, "title": lbl} for _, i, lbl in b_rows],
        "bundle": None,
        "explanation": "\n\n".join(texts) or None,
        "reason": reason,
        "consequences": consequences,
        "tables": tables,
        "page_url": f"/api/pages/{pg.id}" if pg and split else None,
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


def _drive_progress(state: State) -> dict[str, int] | None:
    tasks = [t for t in state.of(Task) if t.needs.get("node") in ("work", "check", "review")]
    passed = {(t.ask, t.needs.get("work"), t.needs.get("node"), t.needs.get("check_id")) for t in tasks if t.outcome == "ok"}
    proven = remaining = 0
    for t in tasks:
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
) -> dict[str, Any]:
    name, posts, decs, apps, running_runs, open_tasks, st, active = _drive_core(drive_id, state, inert=inert)
    held, writable = holders(state), not inert and not any(ln.paused is not None for ln in state.of(Lane))
    decisions = [_decision_detail(drive_id, state, d, posts, held, archived=archived) for d in decs]
    approvals = [
        {
            "id": c.id,
            "title": c.title or c.id,
            "head": c.head,
            "checks": c.verdict or "pending",
            "approval": a.id,
            "lane": c.lane,
            "actions": ["approve"] if _approval_eligible(state, c, a, writable=writable) else [],
        }
        for c, a in apps
    ]
    running = [
        {"id": r.id, "title": _run_label(state.subjects, r), "about": r.about, "role": r.role, "model": spend.model_of(r), "started": r.started if isinstance(r.started, int | float) and r.started > 0 else None}
        for r in running_runs
    ]
    running_tasks = {r.about for r in running_runs}
    work = [
        {"id": t.id, "title": pages.heading(t.title, t.advances or t.needs.get("item") or t.brief, 120), "status": "working" if t.id in running_tasks else "queued"}
        for t in open_tasks
    ]
    counts: dict[str, int] = defaultdict(int)
    for t in (t for t in state.of(Task) if t.open or t.outcome != "due"):
        sup = not t.open and t.outcome not in (*pages.OK, "stopped", "held") and isinstance(a := state.subjects.get(t.ask), Ask) and not a.open
        counts["working" if t.open else "stopped" if sup or t.outcome == "stopped" else "done" if t.outcome in pages.OK else "failed"] += 1
    past = [
        {"id": d.id, "title": title(d.doc) or d.title or "", "answer": pages.answer_label(d), "answer_seq": d.answer_seq, "undo_until": undo_until(state, d.id), "delivered_at": delivered_at(state, d)}
        for d in sorted(
            (d for d in state.of(Decision) if not d.open and d.answer is not None and not isinstance(d, Approval | PastQueue) and not pages.rejected(state, d, posts)),
            key=lambda d: (d.answered_at or 0.0, d.answer_seq or 0, d.id),
            reverse=True,
        )[:PAGE]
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
        "running": running,
        "coordinator": _ask_coordinator(state, drive_id, writable=writable),
        "stoppable": {r.id: r.about for r in running_runs if _stop_eligible(state, r, writable=writable)},
        "queued_stoppable": _queued_stoppable(state, writable=writable),
        "questions": _drive_questions(state, posts, question_receipts),
        "work": work,
        "counts": dict(counts),
        "spend": _spend_today(state, at),
        "progress": _drive_progress(state),
        "past_decisions": past,
        "history": list(hist["history"]),
        "history_more": hist["more"],
    }


def _load_drive_summary(ro: Log, drive_id: str, *, inert: bool = False) -> dict[str, Any]:
    with ro.snapshot() as seq_n:
        subs: dict[str, Subject] = {}
        subs.update(ro.by_kind("Ask", "Lane"))
        subs.update(ro.open_subjects(("Decision", "Approval", "PastQueue", "Run", "Task", "Change")))
        _load_posts(ro, subs, (s.id for s in subs.values() if isinstance(s, Decision)))
        root = _drive_root(ro.state(subs, seq_n), drive_id)
        if tpages := [p for p in (f"page-{root.id}" if root else "", f"page-{root.lane}" if root and root.lane else "") if p]:
            subs.update(ro.by_ids(tpages))
        return drive_summary(drive_id, ro.state(subs, seq_n), inert=inert)


def _load_drive_detail(ro: Log, drive_id: str, at: float, *, inert: bool = False) -> dict[str, Any]:
    with ro.snapshot() as seq_n:
        subs: dict[str, Subject] = {}
        subs.update(ro.by_kind("Ask", "Lane", "Task", "Decision", "Approval", "PastQueue", "Raise", "Change", "Budget"))
        plan = subs.get(spend.BUDGET)
        zone = plan.zone if isinstance(plan, spend.Budget) else spend.DEFAULT["zone"]
        subs.update(ro.open_subjects(("Run", "Undo")))
        subs.update(ro.runs_finished(*spend.bounds(at, zone)))
        if orig_runs := [d.run for d in subs.values() if isinstance(d, Decision) and not d.open and d.run and d.run not in subs]:
            subs.update(ro.by_ids(orig_runs))
        _load_posts(ro, subs, (s.id for s in subs.values() if isinstance(s, Decision)))
        root = _drive_root(ro.state(subs, seq_n), drive_id)
        open_decs = [s for s in subs.values() if isinstance(s, Decision) and s.open and not isinstance(s, Approval | PastQueue)]
        pids = [*(f"page-{d.id}" for d in open_decs), *(p for p in (f"page-{root.id}" if root else "", f"page-{root.lane}" if root and root.lane else "") if p)]
        if pids:
            loaded_p = ro.by_ids(pids)
            subs.update(loaded_p)
            _load_posts(ro, subs, (x for p in loaded_p.values() if isinstance(p, pages.Page) for x in (p.id, p.about)))
        ref_payload = [*(d.doc for d in open_decs), *((p.blocks, p.head) for p in subs.values() if isinstance(p, pages.Page))]
        _load_ref_pages(ro, subs, ref_payload)
        archived = _load_archived_refs(ro, subs, ref_payload)
        q_recs = _load_questions(ro, subs)
        hist = _load_page(ro, seq_n, drive=drive_id, multi=True)
        return drive_detail(
            drive_id,
            ro.state(subs, seq_n),
            at,
            hist,
            inert=inert,
            archived=archived,
            has_finished_runs=ro.has_finished_runs(),
            question_receipts=q_recs,
        )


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
    with ro.snapshot() as seq_n:
        subs = ro.by_ids((spend.BUDGET,))
        plan = subs.get(spend.BUDGET)
        zone = plan.zone if isinstance(plan, spend.Budget) else spend.DEFAULT["zone"]
        subs.update(ro.open_subjects(("Run",)))
        subs.update(ro.runs_finished(*spend.bounds(at, zone)))
        return _spend_today(ro.state(subs, seq_n), at) | {"all_time_usd": ro.spend_total()}


def _load_live_page(
    ro: Log, page_id: str, *, with_refs: bool = False
) -> tuple[pages.Page, State, Mapping[str, list[Post]], dict[str, tuple[str, Subject]]] | None:
    with ro.snapshot() as seq_n:
        subs = ro.by_ids((page_id,))
        if not isinstance(pg := subs.get(page_id), pages.Page):
            return None
        _load_page_deps(ro, subs, (pg,))
        archived: dict[str, tuple[str, Subject]] = {}
        if with_refs:
            _load_ref_pages(ro, subs, [pg.blocks, pg.head])
            archived = _load_archived_refs(ro, subs, [pg.blocks, pg.head])
        st = ro.state(subs, seq_n)
        posts = pages.posts_by(st)
        return None if pages.withdrawn(st, pg, posts) else (pg, st, posts, archived)


def _load_page_content(ro: Log, drive_id: str, page_id: str) -> tuple[bytes, str] | None:
    loaded = _load_live_page(ro, page_id, with_refs=True)
    return None if loaded is None else _page_content_bytes(loaded[1], loaded[0], loaded[2], archived=loaded[3], drive_id=drive_id)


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
        subs.update(ro.by_kind("Ask"))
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
            "actions": ["approve"] if _approval_eligible(st, ch, app, writable=writable) else [],
            "change_detail": detail,
            "links": _scoped_links(st, posts, detail, archived=archived, drive_id=drive_id),
        }


def _render_citation_html(target: str, arch: str, sub: Ruling | Record) -> bytes:
    esc = lambda v: html.escape(str(v), quote=True)
    row = citation(State(), sub)
    head = row.get("title") or row.get("scope") or target
    body = row.get("words") or row.get("text") or ""
    meta_bits = [f"archived ({arch}, inert)", *(f"{k}: {row[k]}" for k in ("scope", "source") if row.get(k))]
    parts = [f"<h1>{esc(head)}</h1>", f"<p>{esc(' · '.join(meta_bits))}</p>", *(f"<p>{esc(body)}</p>" for _ in (0,) if body)]
    doc = f'<!doctype html><html lang="en"><head><meta charset="utf-8"><title>{esc(target)}</title></head><body><main>{"".join(parts)}</main></body></html>'
    return SECRET.sub(r"\1…", doc).encode("utf-8")


def _render_page_html(pg: pages.Page) -> bytes:
    esc = lambda v: html.escape(REF.sub(r"\2", str(v)), quote=True)
    head = pg.head or {}
    parts = [f"<h1>{esc(pg.title or pg.id)}</h1>"]
    if isinstance(s := head.get("summary"), str) and s.strip():
        parts.append(f"<p>{esc(s.strip())}</p>")
    for b in pg.blocks:
        if isinstance(b, Mapping):
            if isinstance(t := b.get("title"), str) and t.strip():
                parts.append(f"<h2>{esc(t.strip())}</h2>")
            if isinstance(tx := b.get("text"), str) and tx.strip():
                parts.append(f"<p>{esc(tx.strip())}</p>")
    doc = f'<!doctype html><html lang="en"><head><meta charset="utf-8"><title>{esc(pg.title or pg.id)}</title></head><body><main>{"".join(parts)}</main></body></html>'
    return SECRET.sub(r"\1…", doc).encode("utf-8")


def _load_page(
    ro: Log, seq_n: int, after: int = 0, before: int | None = None, drive: str | None = None, *, multi: bool = False
) -> dict[str, Any]:
    cursor, full, idx = before or seq_n + 1, False, "" if multi else "moments"
    floor = max(after, seq(drive) - 1) if drive and not multi else after
    subs: dict[str, Subject] = {}
    subs.update(ro.by_kind("Lane"))
    subs.update(ro.open_subjects(("Ask", "Run")))
    subs.update(ro.drive_work_rows())
    _load_lane_names(ro, subs, (s.id for s in subs.values() if isinstance(s, Lane)))
    _walk_refs(ro, subs)
    rows: dict[str | int, dict[str, Any]] = {}
    for _ in range(SCAN):
        if len(rows) >= PAGE or not (chunk := ro.page(MOMENTS, floor, cursor, PAGE, index=idx)):
            break
        cursor, full = chunk[0].seq, len(chunk) == PAGE
        ids, sources, nums = list[str](), list[str](), list[tuple[str, int]]()
        for e in chunk:
            cid = change_id(e.subject)
            ids.extend((e.subject, cid))
            if isinstance(r := e.data.get("run"), str):
                ids.append(r)
            if e.kind == "owner.said":
                sources.append(e.subject)
            elif e.kind == "github" and len(ns := e.data.get("numbers") or ()) == 1:
                nums.append((cid, ns[0]))
            elif e.kind == "change.reported" and PR_ID.fullmatch(cid):
                repo, _, num = cid.partition("#")
                nums.append((repo, int(num)))
        subs.update(ro.by_ids(ids))
        if sources:
            subs.update(ro.by_field("source", sources, ("Ask",)))
        if nums:
            subs.update(ro.changes_by_num(nums))
        _walk_refs(ro, subs)
        state = ro.state(subs, seq_n)
        names, works = lane_names(state), live_drives(state)
        for e in reversed(chunk):
            if (m := moment(e, state, names)) and (multi or drive is None or moment_drive(state, works, m) == drive):
                rows[m["subject"] if m["kind"] in ("merged", "run.ended") else m["seq"]] = m
        if not full:
            break
    hist = sorted(rows.values(), key=lambda m: m["seq"])
    extra = len(hist) > PAGE
    hist = hist[-PAGE:]
    has_older = extra or (full and bool(ro.page(MOMENTS, floor, cursor, 1, index=idx)))
    more = (hist[0]["seq"] if extra else cursor) if has_older else None
    lo, hi = (hist[0]["at"], hist[-1]["at"]) if hist else (None, None)
    span = {"from": lo, "to": hi, "complete": more is None}
    return {"history": hist, "more": more, "since": 0 if more is not None else after, "range": span}


def _load_project(
    ro: Log, seq_n: int, at: float, drive: str | None = None, about: str | None = None, *, isolated: bool = False
) -> dict[str, Any]:
    about = replaced(None, about, ro) if about else None
    bare = about.removeprefix("page-") if about else ""
    subs: dict[str, Subject] = {}
    _load_spend(ro, subs, at)
    subs.update(ro.open_subjects())
    if drive or about:
        subs.update(ro.by_ids((drive or "", about or "", bare)))
    _walk_refs(ro, subs)
    open_decs = [s.id for s in subs.values() if isinstance(s, Decision) and s.open]
    if open_decs:
        subs.update(ro.by_field("about", open_decs, ("Post",)))
    base = ro.state(subs, seq_n)
    all_posts, live_asks, works = pages.posts_by(base), list(base.live(Ask)), live_drives(base)
    homes, drive_rows = drives(base, live_asks, works)
    selected = _selected_drive(base, drive, about, works, live_asks, homes, drive_rows, all_posts)
    asks = [a for a in live_asks if homes[a.id] == selected]
    asked = {a.id for a in asks}
    if asked:
        subs.update(ro.by_field("ask", asked, ("Task", "Decision", "Approval", "PastQueue", "Raise")))
    live_chgs = [c for c in base.live(Change) if homes.get(c.ask or "", "") == selected]
    decs = [s for s in subs.values() if isinstance(s, Decision) and (s.ask in asked or (not selected and (s.open or undo_until(base, s.id) is not None) and s.ask not in homes))]
    tasks = [s for s in subs.values() if isinstance(s, Task) and (s.ask in asked or (s.open and not selected and s.ask not in homes))]
    zone = spend.budget(base).zone
    today = [
        r
        for r in spend.spent(base, at, zone)
        if (isolated or run_home(base, works, r) == selected) and r.role != "judge"
    ]
    lane_ids = _scope_lanes(base, asks, tasks, decs, live_chgs, today, selected)
    if not selected and lane_ids:
        subs.update(ro.by_field("lane", lane_ids, ("Task",)))
        tasks = [s for s in subs.values() if isinstance(s, Task) and (s.ask in asked or s.lane in lane_ids or (s.open and s.ask not in homes))]
    ids = asked | {s.id for s in (*tasks, *decs, *live_chgs)}
    subs.update(ro.by_field("about", ids, ("Run",)))
    for lid in lane_ids:
        subs.update(ro.latest_owner_run(lid, asked))
    if orig_runs := [d.run for d in decs if d.run and d.run not in subs]:
        subs.update(ro.by_ids(orig_runs))
    _load_posts(ro, subs, asked | {d.id for d in decs})
    if selected:
        subs.update(ro.by_field("about", ids | lane_ids, ("Page",)))
        subs.update(ro.by_ids(f"page-{i}" for i in ids | lane_ids))
    else:
        subs.update(ro.by_kind("Page"))
    page_targets = [
        p.id[5:] if p.id.startswith("page-dec-") else p.about
        for p in subs.values()
        if isinstance(p, pages.Page)
    ]
    subs.update(ro.by_ids(page_targets))
    _load_posts(ro, subs, (t for t in page_targets if isinstance(subs.get(t), Decision)))
    run_ids = [s.id for s in subs.values() if isinstance(s, Run) and s.role != "judge"]
    if run_ids:
        subs.update(ro.by_field("run", run_ids, ("Record", "Change")))
    docs = [d.doc for d in decs] + [p.doc for p in subs.values() if isinstance(p, Post) and p.about in asked]
    p_refs = [(p.blocks, p.head) for p in subs.values() if isinstance(p, pages.Page)]
    doc_targets = {t for doc in docs for t, _ in REF.findall(json.dumps(doc))}
    targets = doc_targets | {t for doc in p_refs for t, _ in REF.findall(json.dumps(doc))}
    archived_cites: dict[str, tuple[str, Subject]] = {}
    if targets:
        subs.update(ro.by_ids(targets))
        if missing := [t for t in targets if t not in subs]:
            archived_cites = ro.archived_citations(missing)
        extra_refs = [t.removeprefix("ruling-") for t in targets if isinstance(subs.get(t), Ruling)]
        extra_refs += [f"ruling-{t}" for t in targets if isinstance(subs.get(t), Record)]
        if extra_refs:
            subs.update(ro.by_ids(extra_refs))
    _load_lane_names(ro, subs, (s.id for s in subs.values() if isinstance(s, Lane)))
    _walk_refs(ro, subs)
    q_recs = _load_questions(ro, subs) if isolated else []
    st = ro.state(subs, seq_n)
    view = project(st, at, drive, about, **({"isolated": True} if isolated else {}))
    for tid, (arch, sub) in archived_cites.items():
        if tid not in view["citations"] and isinstance(sub, Ruling | Record):
            view["citations"][tid] = citation(State(), sub) | {"archived": True, "archive": arch, "inert": True}
            if tid in doc_targets:
                view["links"][tid] = f"#/item/{tid}"
    view["repos"] = ro.change_repos()
    if isolated:
        writable = not (isinstance(ro, DriveSlice) and ro.store.paused(ro.drive)) and not any(ln.paused is not None for ln in st.of(Lane))
        view["questions"] = _drive_questions(st, pages.posts_by(st), q_recs)
        view["queued_stoppable"] = _queued_stoppable(st, writable=writable)
    return view


class _BridgeWriter:
    def __init__(self, writer: asyncio.StreamWriter, loop: asyncio.AbstractEventLoop) -> None:
        self._writer, self._loop = writer, loop

    def write(self, data: bytes) -> None:
        self._loop.call_soon_threadsafe(self._writer.write, data)

    async def drain(self) -> None:
        await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(self._writer.drain(), self._loop))


class Web:
    """The web channel: serves dashboard reads in one independent read-only worker and pushes changes over SSE."""

    def __init__(self, daemon: Daemon | Drives, owner: str | None = None) -> None:
        self.daemon, self.owner, self.multi = daemon, owner, isinstance(daemon, Drives)
        self.drives: dict[asyncio.Event, str] = {}
        self._db_path = daemon.store.path if isinstance(daemon, Drives) else daemon.log.path
        self.token = webhook.secret(self._db_path.parent, "web-token").decode()
        self.streams: dict[asyncio.Event, dict[str, Any]] = {}
        self.digests: dict[asyncio.Event, list[dict[str, Any]]] = {}
        self.timer: asyncio.TimerHandle | None = None
        self._writer_loop: asyncio.AbstractEventLoop | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ro: Log | None = None
        self._ro_store: DriveLog | None = None
        self._servers: list[asyncio.Server] = []
        self._tx_waiters: dict[str, set[asyncio.Event]] = defaultdict(set)
        self._held_tx = 0
        daemon.reader = self
        if isinstance(daemon, Drives):
            daemon.watchers.append(lambda dr, b, a, e: self.changed(b, a, e, dr))
            return
        daemon.watchers.append(self.changed)
        sql, db = f"create index moments on events (seq) where {MOMENTS}", daemon.log.db
        row = db.execute("select sql from sqlite_master where type='index' and name='moments'").fetchone()
        if not row or row[0].lower() != sql.lower():
            db.execute("drop index if exists moments")
            db.execute(sql)

    def _is_inert(self, drive: str) -> bool:
        with self._ro_drives() as ro_store:
            return ro_store.inert(drive)

    def _dm(
        self, drive: str | None, *, read_only: bool = False, ro_store: DriveLog | None = None
    ) -> tuple[Daemon | None, bytes]:
        if not isinstance(self.daemon, Drives):
            return self.daemon, b""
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
    def _reader(self, drive: str | None = None) -> Iterator[Log]:
        if self.multi:
            assert drive is not None
            with self._ro_drives() as ro_store:
                yield ro_store.of(drive)
            return
        if self._ro is not None and threading.current_thread() is self._thread:
            yield self._ro
        else:
            ro = Log(self._db_path, readonly=True)
            try:
                yield ro
            finally:
                ro.db.close()

    async def _on_writer[T](self, coro: Coroutine[Any, Any, T]) -> T:
        if self._writer_loop is None or self._writer_loop is asyncio.get_running_loop():
            return await coro
        return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, self._writer_loop))

    def heard(self, action: str, value: str, head: str | None = None, daemon: Daemon | None = None) -> Outcome | None:
        """Turn a tap, key, answer or question on the dashboard into the event Slack would produce for it."""
        dm = daemon or self.daemon
        verb, _, rest = action.partition(":")
        match verb, dm.state.subjects.get(rest):
            case "answer", Decision(id=id):
                return "decision.answered", id, {"answer": value, "source": "web", "head": head}
            case "undo", Decision(id=id):
                return "decision.undone", id, {"source": "web"}
            case "key", Decision() as decision:
                return pressed(decision, value, head)
            case "review", Change(id=id, head=head):
                text = "Opened this change on the dashboard to review it"
                return "owner.said", f"{WEB}review/{id}@{head}", {"text": text, "about": id}
            case "stop", Task(id=id):
                return "task.stopped", id, {"why": value, "source": "web"}
            case "ask", _:
                id, _, about = rest.partition(":")
                return "owner.said", f"{WEB}{id}", {"text": value} | ({"about": about} if about else {})
        raise WebError(f"not a control the dashboard draws: {action}")

    def _record(
        self, told: list[dict[str, str]], said: list[dict[str, Any]], m_drive: str | None, drive: str | None = None
    ) -> None:
        for woke, p in self.streams.items():
            if told and (drive is None or self.drives[woke] == drive):
                p["news"] = [*p.get("news", []), *told][-PAGE:]
            if said and self.drives[woke] == m_drive:
                p["moments"] = [*p.get("moments", []), *said][-PAGE:]
        if self.streams and self.timer is None:
            self.timer = asyncio.get_running_loop().call_later(COALESCE, self.flush)

    def _wake_tx(self, drive: str) -> None:
        for ev in list(self._tx_waiters.get(drive, ())):
            ev.set()

    def changed(self, before: State, after: State, event: Event, drive: str | None = None) -> None:
        key = drive or ""
        if self._tx_waiters.get(key):
            if (loop := self._loop) is not None and loop.is_running():
                loop.call_soon_threadsafe(self._wake_tx, key)
            else:
                self._wake_tx(key)
        if not self.streams or (drive is not None and drive not in self.drives.values()):
            return
        m = moment(event, after, lane_names(after))
        was = before.subjects.get(m["subject"]) if m and m["kind"] in ("merged", "run.ended") else None
        told, said = news(before, after), [m] if m and not (isinstance(was, Change | Run) and not was.open) else []
        m_drive = drive if drive is not None else moment_drive(after, live_drives(after), said[0]) if said else None
        if (loop := self._loop) is not None and loop.is_running():
            loop.call_soon_threadsafe(self._record, told, said, m_drive, drive)
        else:
            self._record(told, said, m_drive, drive)

    async def _wait_transcript(
        self, drive: str | None, subject: str, after: int, follow_turn: bool
    ) -> dict[str, Any]:
        if self._held_tx >= MAX_HELD_TRANSCRIPTS:
            return {"refused": "too many held transcript followers"}

        def probe(pos: int) -> tuple[Run | None, dict[str, Any], Path | None]:
            with self._reader(drive) as ro, ro.snapshot():
                cur = ro.by_ids((subject,)).get(subject) if isinstance(subject, str) and subject else None
            if not isinstance(cur, Run):
                return None, {"unknown": subject}, None
            if cur.stream and (p := Path(cur.stream)).is_file():
                src = transcript_source(p)
                return cur, transcript(p, pos), src if src.is_file() else None
            return cur, {"entries": [], "next": pos}, None

        def next_coord(run: Run) -> tuple[str | None, str | None, bool]:
            if run.role != "owner" or not run.about:
                return None, None, False
            with self._reader(drive) as ro, ro.snapshot() as seq_n:
                subs = ro.by_kind("Ask", "Lane")
                drv = drive_ask(ro.state(subs, seq_n), drive or "")
                coord_lane = drv.lane if drv else None
                if not coord_lane or run.about != coord_lane:
                    return None, None, False
                subs.update(ro.by_field("about", (coord_lane,), ("Run",)))
                st = ro.state(subs, seq_n)
                turns = sorted(
                    (seq(x.id), x.id)
                    for x in st.of(Run)
                    if x.role == "owner" and x.held is None and x.about == coord_lane
                )
                i = bisect.bisect_right(turns, (seq(run.id), run.id))
                nxt = turns[i][1] if i < len(turns) else None
                return coord_lane, nxt, bool(stopped_msg(st.subjects, coord_lane))

        def reply(run: Run, out: dict[str, Any]) -> dict[str, Any]:
            nxt = next_coord(run)[1] if not run.open and not out["entries"] and follow_turn else None
            return out | {"ended": not run.open} | ({"next_run": nxt} if nxt else {})

        self._held_tx += 1
        key, moved = drive or "", asyncio.Event()
        self._tx_waiters[key].add(moved)
        try:
            pos, loop = after, asyncio.get_running_loop()
            deadline = loop.time() + HOLD_WAIT
            r, out, src = probe(pos)
            if r is None:
                return out
            pos = out["next"]
            if out["entries"]:
                return reply(r, out)
            if r.open:
                while True:
                    with ExitStack() as stack:
                        wake = stack.enter_context(runner.watched(stack.enter_context(open(src, "rb")))) if src else None
                        while True:
                            moved.clear()
                            r, out, cur_src = probe(pos)
                            if r is None:
                                return out
                            pos = out["next"]
                            if out["entries"] or not r.open:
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
                return {"entries": [], "next": pos, "ended": True}
            while True:
                moved.clear()
                coord_lane, nxt, is_stopped = next_coord(r)
                if not coord_lane or nxt is not None or is_stopped:
                    return {"entries": [], "next": pos, "ended": True} | ({"next_run": nxt} if nxt else {})
                if (rem := deadline - loop.time()) <= 0:
                    return {"entries": [], "next": pos, "ended": True}
                try:
                    await asyncio.wait_for(moved.wait(), rem)
                except TimeoutError:
                    return {"entries": [], "next": pos, "ended": True}
        finally:
            self._tx_waiters[key].discard(moved)
            if not self._tx_waiters[key]:
                self._tx_waiters.pop(key, None)
            self._held_tx -= 1

    async def wait_transcript(
        self, drive: str | None, subject: str, after: int, follow_turn: bool
    ) -> dict[str, Any]:
        if (loop := self._loop) is not None and loop.is_running() and loop is not asyncio.get_running_loop():
            fut = asyncio.run_coroutine_threadsafe(self._wait_transcript(drive, subject, after, follow_turn), loop)
            try:
                return await asyncio.wrap_future(fut)
            except asyncio.CancelledError:
                fut.cancel()
                raise
        return await self._wait_transcript(drive, subject, after, follow_turn)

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
        now = self.daemon.now()
        views: dict[str, tuple[dict[str, Any], dict[str, dict[str, str]], int]] = {}
        if self.multi:
            for d in set(self.drives.values()):
                with self._reader(d) as ro, ro.snapshot() as seq_n:
                    v = _load_project(ro, seq_n, now, d, isolated=True)
                    views[d] = (v, fingerprints(v), seq_n)
        else:
            with self._reader() as ro, ro.snapshot() as seq_n:
                for d in set(self.drives.values()):
                    v = _load_project(ro, seq_n, now, d)
                    views[d] = (v, fingerprints(v), seq_n)
        for woke, p in self.streams.items():
            sent, (view, shown, seq_n) = self.digests[woke], views[self.drives[woke]]
            told, said = p.get("news", []), p.get("moments", [])
            if shown == sent[1] and not told and not said:
                continue
            delta = diff_view(sent[0], shown, view)
            p |= {"seq": seq_n, "view": delta, "news": told, "moments": said}
            sent[1] = shown
            woke.set()

    def page(self, after: int = 0, before: int | None = None, drive: str | None = None) -> dict[str, Any]:
        with self._reader(drive) as ro, ro.snapshot() as seq_n:
            return _load_page(ro, seq_n, after, before, drive, multi=self.multi)

    def snapshot(self, view: Mapping[str, Any], after: int = 0, drive: str | None = None) -> bytes:
        dr = view["drive"] if drive is None else drive
        with self._reader(dr) as ro, ro.snapshot() as seq_n:
            page = _load_page(ro, seq_n, after, drive=dr, multi=self.multi)
        payload = json.dumps({"view": view, "assets": ASSETS, **page}, default=sorted)
        return f"id: {seq_n}\ndata: {payload}\n\n".encode()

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
            if self.multi:
                self._ro_store = DriveLog(self._db_path, readonly=True)
            else:
                self._ro = Log(self._db_path, readonly=True)
            started.set()
            try:
                loop.run_forever()
            finally:
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                if self._ro is not None:
                    self._ro.db.close()
                    self._ro = None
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

    def drives_api(self, path: str, qs: Mapping[str, list[str]], accept: str = "") -> bytes:
        assert isinstance(self.daemon, Drives)
        if path == "/api/drives":
            if not all(d.ready for d in self.daemon.daemons.values()):
                return _json(503, {"error": STARTING})
            with self._ro_drives() as ro_store:
                archives = set(ro_store.archives())
                ids = sorted((set(ro_store.drives()) | set(self.daemon.daemons)) - archives)
                items = [_load_drive_summary(ro_store.of(did), did) for did in ids]
            items.sort(key=lambda d: (0 if d["waiting"] else 1 if d["running_count"] else 2, -d["waiting"], -d["running_count"], d["id"]))
            return _json(200, {"drives": items}, accept=accept, redact=True)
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
        if len(parts) == 4 and parts[1] == "pages":
            drive_id, page_id, sha = unquote(parts[0]), unquote(parts[2]), parts[3]
            if any(not v or "/" in v or "\x00" in v for v in (drive_id, page_id)) or not SHA256_RE.fullmatch(sha):
                return _json(404, {"error": "not_found"})
            with self._ro_drives() as ro_store:
                _, err = self._ready_drive(drive_id, ro_store)
                if err:
                    return err
                loaded = _load_page_content(ro_store.of(drive_id), drive_id, page_id)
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
                out = _load_drive_detail(ro, drive_id, self.daemon.now(), inert=ro_store.inert(drive_id))
        return _json(200, out, accept=accept, redact=True)

    def page_html_api(self, path: str, qdrive: str | None, accept: str = "", *, as_json: bool = False) -> bytes:
        assert isinstance(self.daemon, Drives)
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
            if (loaded := _load_live_page(ro_store.of(drive_id), page_id, with_refs=as_json)) is None:
                return _json(404, {"error": "not_found"})
            if as_json:
                pg_bytes = _page_content_bytes(loaded[1], loaded[0], loaded[2], archived=loaded[3], drive_id=drive_id, standalone=True)
                return response(200, pg_bytes[0], "application/json", accept, cache="no-store", headers=NOSNIFF) if pg_bytes else _json(404, {"error": "not_found"})
            body = _render_page_html(loaded[0])
        return response(200, body, "text/html; charset=utf-8", accept, cache="no-store", headers=PAGE_HTML_HDRS)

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

    @staticmethod
    def _approval_scope(path: str, qs: Mapping[str, list[str]]) -> tuple[str, str, str] | None:
        if not Web._is_approval_path(path):
            return None
        parts = path[12:].split("/")
        drive_id, lane_id, ids = unquote(parts[0]), unquote(parts[2]), qs.get("id", [])
        pr_id = ids[0] if len(ids) == 1 else ""
        if any(not v or "/" in v or "\x00" in v for v in (drive_id, lane_id)) or not pr_id or "\x00" in pr_id:
            return None
        return drive_id, lane_id, pr_id

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, local: bool) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            method, target, _ = head[0].split(" ", 2)
            headers = {k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in head[1:] if line)}
            path, _, query = target.partition("?")
            worker = method == "POST" and path in ("/ccu", "/box")
            qs, signed = parse_qs(query, keep_blank_values=True), secrets.compare_digest(headers.get("x-ccu-token", ""), self.token)
            qdrive, same = qs.get("drive", [None])[0], bool(host := headers.get("host")) and headers.get("origin", "").partition("://")[2] == host
            is_tx = path.startswith("/api/run/") and path.endswith("/transcript")
            is_app_post = method == "POST" and self.multi and self._is_approval_path(path)
            api = path.startswith("/api/item/") or (path.startswith("/api/run/") and path.endswith("/steps")) or is_tx
            who = None if local or worker or not self.owner else await self._whois(writer)
            denied = not local and not worker and not (isinstance(p := (who or {}).get("UserProfile"), Mapping) and p.get("LoginName") == self.owner)
            if worker and path == "/box" and not isinstance(self.daemon, Drives):
                await self._on_writer(self.daemon.wait_ready())
            ready = all(d.ready for d in self.daemon.daemons.values()) if isinstance(self.daemon, Drives) else self.daemon.ready
            _, err = self._dm(qdrive, read_only=True) if not denied and method == "GET" and (path in ("/stream", "/history") or api) else (None, b"")
            if denied or (not ready and (path in ("/stream", "/history", "/act", "/api/answers", "/ccu", "/box") or api or is_app_post)):
                if not denied and path == "/stream":
                    return
                if method == "POST":
                    await reader.readexactly(int(headers.get("content-length", "0")))
                code, out = (403, {"error": FORBIDDEN}) if denied else (403, {"refused": STARTING}) if path == "/ccu" else (503, {"error": STARTING})
                reply = response(code, json.dumps(out).encode(), cache="no-store")
            elif method == "GET" and is_tx:
                raw_a = qs.get("after", ["0"])[0] or "0"
                raw_w, raw_f = (qs.get("wait", ["0"])[0] or "0").lower(), (qs.get("follow_turn", ["0"])[0] or "0").lower()
                bool_map = {"0": False, "false": False, "1": True, "true": True}
                if not signed:
                    reply = response(403, json.dumps({"error": FORBIDDEN}).encode(), cache="no-store")
                elif err:
                    reply = err
                elif not (raw_a.isascii() and raw_a.isdigit()):
                    reply = response(400, json.dumps({"error": "after must be a non-negative integer"}).encode(), cache="no-store")
                elif raw_w not in bool_map or raw_f not in bool_map:
                    reply = response(400, json.dumps({"error": "wait and follow_turn must be booleans"}).encode(), cache="no-store")
                else:
                    rid, after_n, wait_b, follow_b = unquote(path[9:-11]), int(raw_a), bool_map[raw_w], bool_map[raw_f]
                    with self._reader(qdrive) as ro, ro.snapshot() as seq_n:
                        r = ro.by_ids((rid,)).get(rid)
                        scoped = self.multi or not qdrive
                        if not scoped and isinstance(r, Run):
                            st = ro.state(ro.by_kind("Ask", "Lane", "Task") | {rid: r}, seq_n)
                            scoped = qdrive in (run_home(st, spend.drives(st), r), getattr(drive_of(st.subjects, r.id), "id", None))
                    if not (scoped and isinstance(r, Run)):
                        reply = response(404, b"", cache="no-store")
                    elif wait_b:
                        req_t = asyncio.ensure_future(self._wait_transcript(qdrive if self.multi else None, rid, after_n, follow_b))
                        eof_t = asyncio.ensure_future(reader.read(1))
                        try:
                            done, _ = await asyncio.wait({req_t, eof_t}, return_when=asyncio.FIRST_COMPLETED)
                            if req_t not in done:
                                return
                            tx_out = req_t.result()
                        finally:
                            [t.cancel() for t in (req_t, eof_t) if not t.done()]
                            await asyncio.gather(req_t, eof_t, return_exceptions=True)
                        if "refused" in tx_out:
                            reply = response(429, json.dumps({"error": tx_out["refused"]}).encode(), cache="no-store")
                        elif "unknown" in tx_out:
                            reply = response(404, b"", cache="no-store")
                        else:
                            reply = response(200, SECRET.sub(r"\1…", json.dumps(tx_out, default=sorted)).encode(), cache="no-store")
                    else:
                        tx_out = transcript(p, after_n) if r.stream and (p := Path(r.stream)).is_file() else None
                        reply = response(200 if tx_out else 404, SECRET.sub(r"\1…", json.dumps(tx_out, default=sorted)).encode() if tx_out else b"", cache="no-store")
            elif err:
                reply = err
            elif method == "GET" and self.multi and (path == "/api/drives" or path.startswith("/api/drives/")):
                reply = self.drives_api(path, qs, headers.get("accept-encoding", ""))
            elif method == "GET" and self.multi and path.startswith("/api/pages/"):
                reply = self.page_html_api(path, qdrive, headers.get("accept-encoding", ""), as_json=qs.get("format") == ["json"])
            elif method == "GET" and path == "/stream":
                return await self.stream(reader, writer, int(headers.get("last-event-id") or 0), query)
            elif method == "GET" and path == "/history":
                reply = response(200, json.dumps(self.page(before=int(b) if (b := qs.get("before", [""])[0]) else None, drive=qdrive)).encode())
            elif method == "GET" and api:
                out: dict[str, Any] | None = {"error": FORBIDDEN}
                bad = False
                if signed and path.startswith("/api/run/"):
                    rid, raw_after = unquote(path[9:-6]), qs.get("after", [""])[0]
                    if raw_after and not (raw_after.isascii() and raw_after.isdigit()):
                        bad, out = True, {"error": "invalid_after"}
                    else:
                        with self._reader(qdrive) as ro, ro.snapshot():
                            r = ro.by_ids((rid,)).get(rid)
                        p = Path(r.stream) if isinstance(r, Run) and r.stream else None
                        out = steps(p, int(raw_after or 0)) if p and p.is_file() else None
                elif signed:
                    with self._reader(qdrive) as ro, ro.snapshot() as seq_n:
                        out = _load_item(ro, seq_n, unquote(path[10:]), self.daemon.now(), isolated=self.multi)
                body = SECRET.sub(r"\1…", json.dumps(out, default=sorted)).encode() if out else b""
                code = 403 if not signed else 400 if bad else 200 if out else 404
                reply = response(code, body, cache="no-store" if code != 200 else "no-cache", headers=NOSNIFF)
            elif method == "POST" and path == "/api/answers":
                raw_body = await reader.readexactly(int(headers.get("content-length", "0")))
                _, reply = await self._on_writer(self.answer_api(raw_body, same and signed))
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
                    if self.multi:
                        dr, auth_run, why = self._resolve_remote_worker(node, body, qdrive)
                    else:
                        dr = body.get("drive") or qdrive
                        with self._reader(dr) as ro, ro.snapshot():
                            live = [s for s in ro.open_subjects(("Run",)).values() if isinstance(s, Run) and node and s.workspace == node and hosts.host(s) == "remote"]
                        auth_run, why = (live[0], None) if len(live) == 1 else (None, f"no open remote run for {node or 'peer'}")
                    if why is not None or auth_run is None or (self.multi and dr is None):
                        reply = response(403, json.dumps({"refused": why or "no open remote run"}).encode(), cache="no-store")
                    else:
                        dm, err = self._dm(dr)
                        if err or dm is None:
                            reply = err
                        elif path == "/box":
                            if dm._is_paused():
                                reply = response(403, json.dumps({"refused": f"drive {dr} is paused"}).encode(), cache="no-store")
                            else:
                                cur = asyncio.get_running_loop()
                                out_w = writer if self._writer_loop in (None, cur) else _BridgeWriter(writer, cur)
                                return await self._on_writer(dm.box(out_w, auth_run, body, local=False))
                        else:
                            data = {**(body.get("data") or {}), "run": auth_run.id}
                            if body.get("kind") in ("show", "spend", "log"):
                                with self._reader(dr) as ro:
                                    ans = read_db(ro.db, body["kind"], body.get("subject", ""), data, now=self.daemon.now(), local=False, drive=dr if self.multi else None, prof=config.settings())
                            else:
                                ans = await self._on_writer(dm.respond({**body, "data": data}, local=False))
                            reply = response(403 if "refused" in ans else 200, json.dumps(ans, default=sorted).encode())
                else:
                    dr = body.get("drive") or qdrive
                    dm, err = self._dm(dr)
                    if err:
                        reply = err
                    else:
                        _, reply = await self._on_writer(self.act(body, same and signed, *((dm,) if self.multi else ())))
            elif self.multi:
                _, reply = served_board(path, self.token, headers.get("accept-encoding", "")) if method == "GET" else (404, _json(404, {"error": "not_found"}))
            else:
                _, reply = served(path, self.token, headers.get("accept-encoding", ""))
            writer.write(reply)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    def _parse_write_api(
        self, raw: bytes, allowed: bool, fields: tuple[str, ...], drive_id: str | None = None
    ) -> tuple[dict[str, Any] | None, Daemon | None, tuple[int, bytes] | None]:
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
        if drive_id is not None and body["action"] != "approve":
            return None, None, (400, _json(400, {"error": "action must be approve"}))
        dr = body["drive"] if drive_id is None else drive_id
        dm, err = self._dm(dr)
        if err or dm is None:
            return None, None, (int(err.split(b" ", 2)[1]) if err else 404, err)
        if dm._is_paused():
            return None, None, (409, _json(409, {"error": f"drive {dm.drive} is paused"}))
        dm.flush(skip="github.delivery")
        dm.drain()
        return body, dm, None

    async def answer_api(self, raw: bytes, allowed: bool) -> tuple[int, bytes]:
        body, dm, fail = self._parse_write_api(raw, allowed, ANSWER_FIELDS)
        if fail is not None or body is None or dm is None:
            return fail or (400, _json(400, {"error": "invalid body"}))
        dec_id, opt_id, rev, req_id = body["id"], body["option_id"], body["revision"], body["request_id"]
        dec = dm.state.subjects.get(dec_id)
        if prior := dm.log.answer_request(req_id):
            seq_p, sub_p, dp = prior
            ok = (sub_p, dp.get("option_id"), dp.get("revision")) == (dec_id, opt_id, rev) and isinstance(dec, Decision) and dec.answer_seq == seq_p and dec.answer is not None
            return (200, _json(200, {"saved": True, "private": True, "receipt": seq_p, "option_id": opt_id, "label": dec.answer})) if ok else (409, _json(409, {"error": "request_id already used for a different answer"}))
        if isinstance(dec, Approval | PastQueue):
            return 400, _json(400, {"error": "approvals require the head-bound approval path"})
        if not isinstance(dec, Decision) or not dec.open or pages.rejected(dm.state, dec) or decision_revision(dec) != rev:
            return 409, _json(409, {"error": STALE})
        if (label := {o["id"]: o["label"] for o in decision_options(dec)}.get(opt_id)) is None:
            return 409, _json(409, {"error": f"unknown option_id {opt_id}"})
        committed = dm.submit("decision.answered", dec_id, {"answer": label, "source": "web", "option_id": opt_id, "revision": rev, "request_id": req_id})[dec_id]
        if committed.answer is None or committed.answer_seq is None:
            return 409, _json(409, {"error": STALE})
        return 200, _json(200, {"saved": True, "private": True, "receipt": committed.answer_seq, "option_id": opt_id, "label": committed.answer})

    async def approve_api(
        self, drive_id: str, lane_id: str, approval_id: str, raw: bytes, allowed: bool
    ) -> tuple[int, bytes]:
        body, dm, fail = self._parse_write_api(raw, allowed, APPROVE_FIELDS, drive_id)
        if fail is not None or body is None or dm is None:
            return fail or (400, _json(400, {"error": "invalid body"}))
        head, req_id = body["head"], body["request_id"]
        if prior := dm.log.answer_request(req_id):
            seq_p, sub_p, dp = prior
            cur = dm.state.subjects.get(approval_id)
            ok = (sub_p, dp.get("answer"), dp.get("head"), dp.get("lane")) == (approval_id, APPROVE, head, lane_id) and isinstance(cur, Approval) and cur.answer_seq == seq_p and cur.answer == APPROVE
            return (200, _json(200, {"approved": True, "action": "approve", "head": head, "request_id": req_id, "receipt": seq_p} | _approval_delivery(dm.state, cur))) if ok else (409, _json(409, {"error": "request_id already used for a different approval"}))
        app, ln = dm.state.subjects.get(approval_id), dm.state.subjects.get(lane_id)
        ch = dm.state.subjects.get(app.change) if isinstance(app, Approval) else None
        if not isinstance(app, Approval) or not isinstance(ln, Lane) or not isinstance(ch, Change) or ch.lane != lane_id or not _in_drive_asks(dm.state, ch.ask) or not ch.open or ch.status != "open" or pages.rejected(dm.state, app):
            return 404, _json(404, {"error": "not_found"})
        if not app.open or ch.head != head or not _approval_eligible(dm.state, ch, app, writable=True):
            return 409, _json(409, {"error": STALE})
        committed = dm.submit("decision.answered", approval_id, {"answer": APPROVE, "source": "web", "head": head, "request_id": req_id, "lane": lane_id})[approval_id]
        if committed.answer != APPROVE or committed.answer_seq is None:
            return 409, _json(409, {"error": STALE})
        return 200, _json(200, {"approved": True, "action": "approve", "head": head, "request_id": req_id, "receipt": committed.answer_seq} | _approval_delivery(dm.state, committed))

    async def act(self, body: Mapping[str, Any], allowed: bool, daemon: Daemon | None = None) -> tuple[int, bytes]:
        dm = daemon or self.daemon

        def out(code: int, data: Mapping[str, Any]) -> tuple[int, bytes]:
            return code, response(
                code,
                json.dumps(data).encode(),
                cache="no-store" if self.multi else "no-cache",
                headers=NOSNIFF if self.multi else None,
            )

        if not allowed or body.get("fromCustom"):
            return out(403, {"error": FORBIDDEN if not allowed else CUSTOM})
        if dm._is_paused():
            return out(409, {"error": f"drive {dm.drive} is paused"})
        action = body.get("action")
        if self.multi and action == "question":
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
        if self.multi and isinstance(action, str) and (action == "ask" or action.startswith("ask:")):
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
        if isinstance(action, str) and action.startswith("stop:") and (self.multi or "expected_run" in body):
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
        if isinstance(action, str) and action.startswith("steer:"):
            run_id, text = action[6:], body.get("value")
            if not isinstance(text, str) or not text.strip():
                return out(400, {"error": "steer text is required"})
            dm.flush(skip="github.delivery")
            dm.drain()
            r = dm.state.subjects.get(run_id)
            if not (isinstance(r, Run) and _stop_eligible(dm.state, r, writable=True)):
                return out(409, {"error": f"{run_id} is not an active worker run"})
            steer_fn = dm.executors.get("run.steer")
            if steer_fn is None:
                return out(409, {"error": "run.steer executor is unavailable"})
            drive_id = dm.drive or (d if isinstance(d := body.get("drive"), str) and d else "") or (drv.id if (drv := drive_of(dm.state.subjects, run_id)) else "")
            tok = hosts.DRIVE.set(dm.drive)
            lp_tok = runner.LOG_PATH.set(dm.log.path)
            try:
                await steer_fn(f"steer:{run_id}", Effect("run.steer", {"drive": drive_id, "run": run_id, "text": text}), dm.state)
            except Refused as err:
                return out(409, {"error": str(err)})
            finally:
                runner.LOG_PATH.reset(lp_tok)
                hosts.DRIVE.reset(tok)
            return out(200, {"seq": dm.state.seq, "run": run_id, "status": "queued"})
        try:
            outcome = self.heard(body["action"], body.get("value", ""), body.get("head"), dm)
        except WebError as error:
            return out(400, {"error": str(error)})
        dm.drain()
        if (rule := RULES.get(outcome[0])) and (why := rule(dm.state.subjects, outcome[1], outcome[2])):
            return out(409, {"error": why})
        d = outcome[0] == "decision.undone" and dm.state[outcome[1]]
        if d and (d.answer_seq is None or d.answer_seq != body.get("answer_seq")):
            won = {"answer": pages.answer_label(d) if d.answer else None, "answer_seq": d.answer_seq}
            return out(409, {"error": UNDONE} | won)
        state = dm.submit(*outcome)
        if outcome[0] == "decision.answered" and state[outcome[1]].answer is None:
            return out(409, {"error": STALE})
        return out(200, {"seq": state.seq})

    async def stream(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str) -> None:
        qs = parse_qs(query, keep_blank_values=True)
        drive, about = (qs[k][0] if k in qs else None for k in ("drive", "about"))
        woke, pending, gz = asyncio.Event(), {}, zlib.compressobj(4, wbits=31)
        now = self.daemon.now()
        with self._reader(drive) as ro, ro.snapshot() as seq_n:
            view = _load_project(ro, seq_n, now, drive, about, isolated=self.multi)
            key = drive if self.multi and drive is not None else view["drive"]
            page = _load_page(ro, seq_n, after, drive=key, multi=self.multi)
        shown = fingerprints(view)
        payload = json.dumps({"view": view, "assets": ASSETS, **page}, default=sorted)
        digests, raw = [shown, shown], f"id: {seq_n}\ndata: {payload}\n\n".encode()
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
            b"Content-Encoding: gzip\r\nCache-Control: no-store\r\n\r\n"
            + gz.compress(raw)
            + gz.flush(zlib.Z_SYNC_FLUSH)
        )
        self.streams[woke], self.digests[woke], self.drives[woke] = pending, digests, key
        eof = asyncio.create_task(reader.read(1))
        eof.add_done_callback(lambda _: woke.set())
        try:
            await writer.drain()
            while True:
                await woke.wait()
                if eof.done():
                    return
                woke.clear()
                raw = f"id: {pending['seq']}\ndata: {json.dumps(pending, default=sorted)}\n\n".encode()
                pending.clear()
                digests[0] = digests[1]
                writer.write(gz.compress(raw) + gz.flush(zlib.Z_SYNC_FLUSH))
                await writer.drain()
        finally:
            eof.cancel()
            if eof.done() and not eof.cancelled():
                eof.exception()
            for d in (self.streams, self.digests, self.drives):
                d.pop(woke)


def pressed(decision: Decision, key: str, head: str | None) -> Outcome:
    """What a hotkey on an item in focus does: `a` approves a PR, a digit picks that option, `u` undoes."""
    labels = pages.option_labels(decision)
    match key:
        case "a" if isinstance(decision, Approval):
            return "decision.answered", decision.id, {"answer": APPROVE, "source": "web", "head": head}
        case "u":
            return "decision.undone", decision.id, {"source": "web"}
        case digit if len(labels) <= 9 and digit.isdigit() and 0 < int(digit) <= len(labels):
            return "decision.answered", decision.id, {"answer": labels[int(digit) - 1], "source": "web", "head": head}
    raise WebError(f"{key} does nothing on {decision.id}")


def served_board(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
    if (spec := BOARD_ASSETS.get(path)) is None:
        return 404, _json(404, {"error": "not_found"})
    name, ctype = spec
    root = BOARD.resolve()
    file = (root / name).resolve()
    if file.parent != root or not file.is_file():
        return 404, _json(404, {"error": "not_found"})
    raw = file.read_bytes()
    is_html = name == "index.html"
    body = raw.replace(TOKEN, token.encode()) if is_html else raw
    return 200, response(200, body, ctype, accept, cache="no-store", headers=BOARD_HTML_HDRS if is_html else NOSNIFF)


def served(path: str, token: str, accept: str = "") -> tuple[int, bytes]:
    if path.startswith(LOCAL):
        return grammar(path.removeprefix(LOCAL), config.grammars(), accept)
    name = path.lstrip("/") or "index.html"
    root = (MODULES if name.startswith("node_modules/") else SITE).resolve()
    file = (root / name.removeprefix("node_modules/")).resolve()
    if not (file.is_relative_to(root) and file.is_file()):
        return 404, response(404, b"")
    raw = file.read_bytes()
    body = raw.replace(TOKEN, token.encode()).replace(ASSET, ASSETS.encode()) if file.name == "index.html" else raw
    return 200, response(200, body, TYPES.get(file.suffix, "application/octet-stream"), accept)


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
