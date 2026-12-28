from __future__ import annotations

import asyncio
import json
import re
import secrets
import ssl
import zlib
from collections import defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote

from . import config, context, effects, hosts, pages, prcard, spend, webhook
from .changes import APPROVE, PR_ID, Approval, Change, PastQueue, change_id, resolve_change, spawned
from .daemon import STARTING, Daemon, Drives
from .doc import REF
from .effects import EXECUTORS, Outcome, executor
from .hosts import META, seq
from .log import Log
from .model import WEB, Ask, Decision, Effect, Event, Lane, Post, Record, Ruling, Run, State, Subject, Task, Wait
from .picture import LOCAL, MODULES, SITE, TYPES, grammar, response
from .reduce import HANDLERS, JUDGE_LEASE, MAIN, RULES, Result, digest, lane_of, on, owning, route, undo_until
from .run import steps
from .threads import placed

PORT, TOKEN, ASSET, PAGE, SCAN = 41330, b"{{token}}", b"{{assets}}", 200, 5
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
ANSWER_FIELDS = frozenset("drive id option_id revision request_id".split())
CARD_FIELDS = {
    "text": ("text",), "story": ("happened", "matters", "rulings"), "options": ("options", "recommended", "reason"),
    "table": ("title", "text", "columns", "rows"), "visual": ("visual", "source", "caption"),
    "status": ("state", "text"), "change": ("change",),
}
RAW_ID = re.compile(r"\b(?:ask|task|dec|run|page|lane|post|ruling|apr|chg|hold|undo)-[A-Za-z0-9._-]+\b|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+#\d+\b|\b(?=[0-9a-fA-F]*[a-fA-F])(?=[0-9a-fA-F]*\d)[0-9a-fA-F]{7,40}\b")
RAW_PATH = re.compile(r"(?:^|[\s(`\"'\[])(?:~/|\.\.?/|\.[A-Za-z0-9_-]+/|/(?:Users|home|tmp|var|private|etc|opt|srv|mnt|Volumes|root)(?:/|$)|/[A-Za-z0-9._-]+/[A-Za-z0-9._/-]+)|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*\.[A-Za-z0-9]{1,6}\b|\b[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\b|\$[A-Z_][A-Z0-9_]*")
SECRET = re.compile(
    r"(?i:([?&](?:access_token|token|signature|sig|x-amz-signature|x-amz-credential)=)[^&\s\"'\\]+)"
    r"|(?:(?<![\w-])|(?<=\\[nrt]))(?:gh[posur]_|github_pat_|sk-|xox[bp]-|xapp-)[A-Za-z0-9_-]{10,}"
)


class WebError(ValueError): ...


core_said = HANDLERS["owner.said"]
core_publish, core_react = EXECUTORS["publish"], EXECUTORS["react"]


@on("owner.said")
def said(state: State, event: Event) -> Result:
    data, about = event.data, event.data.get("about")
    home = owning(state, about) if about else None
    card = state.subjects.get(about) if about else None
    lane = home.lane if home is not None else lane_of(state, about) if isinstance(card, Decision) else None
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


def run_row(state: State, r: Run, names: Mapping[str, str], made: Mapping[str, list[dict[str, Any]]], *, full: bool = True) -> dict[str, Any]:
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


def ask_row(state: State, a: Ask, summary: pages.AskSummary | None, held: Mapping[str, set[str]], names: Mapping[str, str], posts: Sequence[dict[str, Any]], ask_pages: Sequence[pages.Page], tasks: Sequence[Task], changes: Sequence[Change], decs: Sequence[Decision], words: dict[str, str | None] | None = None) -> dict[str, Any]:
    s = summary or pages.AskSummary("stopped" if a.stopped is not None else "done", a.stopped, False, (), (), None)
    made = [{"id": p.id, "title": pages.page_title(state, p)} for p in ask_pages]
    extra = {k: v for k, v in (("your_words", pages.owner_words(state, a, words)), ("deliverable", context.deliverable_of(a))) if v}
    row = {f: getattr(a, f) for f in ("id", "lane", "about", "words", "open")} | {"progress": s.progress, "pages": made}
    row |= {"has_work": s.has_work, "his": a.parent is None and a.source not in state.subjects} | extra
    row |= {"title": pages.ask_heading(state, a, 72), "status": s.status, "reason": s.reason}
    row |= {"blocks": len(blocking(held, a.id)), "project": project_name(state, a, names), "rank": rank(state, a)}
    row |= {"priorities": list(a.priorities), "posts": list(posts), "on": list(s.on)}
    cs = dict.fromkeys([*(c.id for c in changes), *(c for c in s.controls if isinstance(state[c], Change))])
    ds = dict.fromkeys([*(d.id for d in decs), *(c for c in s.controls if isinstance(state[c], Decision))])
    return row | {"tasks": [t.id for t in tasks], "changes": list(cs), "decisions": list(ds)}


def task_row(state: State, t: Task, runs: Sequence[Run], prior: Sequence[dict[str, Any]], at: float, *, full: bool = True) -> dict[str, Any]:
    row = {f: getattr(t, f) for f in ("id", "ask", "lane", "rank", "open", "outcome", "role")}
    if full or t.open or not t.brief:
        row["brief"] = t.brief
    row |= {"title": pages.heading(t.title, t.brief), "runs": [r.id for r in runs]}
    return row | dict(zip(("status", "reason", "progress", "attempts"), pages.task_info(state, t, runs, prior, at)))


def option_id(decision_id: str, label: str) -> str:
    return f"opt-{digest([decision_id, label])[:16]}"


def decision_options(d: Decision) -> list[dict[str, str]]:
    return [{"id": option_id(d.id, label), "label": label} for label in pages.option_labels(d)]


def decision_revision(d: Decision) -> str:
    return f"rev-{digest([d.id, d.doc])[:16]}"


def decision_row(state: State, d: Decision, at: float, posts: Mapping[str, Sequence[Post]], *, isolated: bool = False) -> dict[str, Any]:
    ch = d.change if isinstance(d, Approval) else None
    live = d.open and not pages.rejected(state, d, posts)
    row = {f: getattr(d, f) for f in ("id", "answered_at", "answer_seq", "closed_at", "picked", "ask", "lane")}
    row |= {"answer": pages.answer_label(d) if d.answer else None, "open": live, "doc": d.doc}
    row |= {"title": state[ch].title if ch else title(d.doc) or d.title, "change": ch}
    row |= {"undo_until": undo_until(state, d.id), "status": "waiting on you" if live else "done"}
    closed = {"closed": c} if (c := pages.closed_line(state, d, at, posts)) else {}
    opts = {"options": decision_options(d), "revision": decision_revision(d)} if isolated else {"options": pages.option_labels(d)}
    return row | closed | opts


def replaced(state: State, id: str, log: Log | None) -> str:
    if log is None or not (id.startswith("dec-") or id.startswith("page-dec-")):
        return id
    prefix, did = ("page-", id[5:]) if id.startswith("page-dec-") else ("", id)
    if isinstance(state.subjects.get(did), Decision) or not (n := did[4:]).isdigit():
        return id
    events = log.events([int(n)])
    if not events or events[0].kind != "decide" or not isinstance(target := events[0].data.get("replaces"), str):
        return id
    resolved = f"{prefix}{target}"
    return resolved if isinstance(state.subjects.get(target), Decision) and resolved in state.subjects else id


def item_row(state: State, id: str, at: float, log: Log | None = None, *, isolated: bool = False) -> dict[str, Any] | None:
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
        return {"kind": "ask"} | ask_row(state, s, summary, holders(state), lane_names(state), ps, pgs, [state[i] for i in kept], cs, ds)
    if isinstance(s, Task):
        ask_tasks = [t.id for t in state.of(Task) if t.ask == s.ask] if s.ask else [s.id]
        _, absorbed = pages.units(state, ask_tasks)
        runs = [r for r in state.of(Run) if r.role != "judge" and r.about == s.id]
        return {"kind": "task"} | task_row(state, s, runs, absorbed.get(s.id, ()), at)
    if isinstance(s, Change):
        return {"kind": "change"} | change_row(state, s, lane_names(state))
    if isinstance(s, Run):
        return {"kind": "run"} | run_row(state, s, lane_names(state), pages.produced(state))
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


def run_home(state: State, works: set[str], r: Run, memo: dict[str, str | None] | None = None) -> str:
    ids = r.asks if isinstance(state.subjects.get(r.about), Lane) else (spend.ask_of(state, r.about),)
    return max((spend.ask_drive(state, works, a, memo) or "" for a in ids), key=lambda d: seq(d) if d else 0, default="")


def moment_drive(state: State, works: set[str], m: Mapping[str, Any]) -> str:
    if aid := m.get("ask"):
        return spend.ask_drive(state, works, aid) or ""
    return run_home(state, works, sub) if isinstance(sub := state.subjects.get(m["subject"]), Run) else ""


def drives(state: State, live_asks: Sequence[Ask], works: set[str], memo: dict[str, str | None] | None = None) -> tuple[dict[str, str], list[dict[str, Any]]]:
    homes = {a.id: spend.ask_drive(state, works, a.id, memo) or "" for a in live_asks}
    recent: dict[str, int] = {}
    for r in state.live(Run):
        if r.role != "judge" and (d := run_home(state, works, r, memo)):
            recent[d] = max(recent.get(d, 0), seq(r.id))
    ordered = sorted({*works, ""}, key=lambda d: (not d, -recent.get(d, 0), -seq(d) if d else 0))
    rows = [{"id": d, "title": pages.ask_heading(state, state[d], 72) if d else "Outside drives"} for d in ordered]
    return homes, rows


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
    if isinstance(s := state.subjects.get(drive_id), Ask):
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
        _human_slug(ctx), _human_slug(root.lane),
        *(t for raw in (root.title, root.deliverable, root.words) if raw and (t := pages.short(raw, 60)) and not RAW_ID.fullmatch(t)),
    )
    return next((c for c in cands if c), "Untitled drive")


def _drive_core(drive_id: str, state: State) -> tuple[Any, ...]:
    root, posts = _drive_root(state, drive_id), pages.posts_by(state)
    decs = sorted((d for d in state.of(Decision) if d.open and not isinstance(d, Approval | PastQueue) and not pages.rejected(state, d, posts)), key=lambda d: (seq(d.id), d.id))
    apps = [(c, a) for c in state.live(Change) if c.approval and isinstance(a := state.subjects.get(c.approval), Approval) and a.open and not pages.rejected(state, a, posts)]
    has_ctrl = bool(apps) or any(d.open for d in state.of(PastQueue))
    open_runs = [r for r in state.live(Run) if r.role != "judge"]
    running, open_tasks, ctrl_ids = [r for r in open_runs if r.held is None], list(state.live(Task)), {c.id for c, _ in apps}
    has_work = bool(open_tasks or open_runs or any(c.id not in ctrl_ids for c in state.live(Change)))
    root_open = bool(root and root.open) or any(a.open for a in state.of(Ask) if not a.deleted)
    st = "waiting on you" if decs or has_ctrl else "done" if not root_open and not has_work else "idle" if not has_work else "held" if open_runs and all(r.held is not None for r in open_runs) else "working"
    return _drive_name(state, drive_id, root), posts, decs, apps, running, open_tasks, st, bool(decs or has_ctrl or has_work or root_open)


def drive_summary(drive_id: str, state: State) -> dict[str, Any]:
    name, _, decs, _, running, _, st, active = _drive_core(drive_id, state)
    return {"id": drive_id, "name": name, "state": st, "waiting": len(decs), "running_count": len(running), "active": active}


def _decision_detail(state: State, d: Decision, posts: Mapping[str, Sequence[Post]], held: Mapping[str, set[str]]) -> dict[str, Any]:
    cell = lambda v: v.strip() if isinstance(v, str) else str(v) if isinstance(v, int | float) and not isinstance(v, bool) else ""
    norm = lambda s: " ".join(s.strip().strip("`*_").split()).casefold()
    texts, tables, opt_items, card_blks, rec, reason, seen_opts = [], [], [], [], None, None, False
    for b in (b for b in d.doc.get("blocks") or () if isinstance(b, Mapping)):
        if fields := CARD_FIELDS.get(kind := b.get("kind") or ""):
            blk = {k: b[k] for k in ("kind", *fields) if k in b}
            if "options" in blk:
                blk["options"] = [{k: o[k] for k in ("label", "detail", "cost") if k in o} for o in blk["options"] if isinstance(o, Mapping)]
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
    pg = p if isinstance(p := state.subjects.get(f"page-{d.id}"), pages.Page) and not pages.withdrawn(state, p, posts) else None
    head = (pg.head or {}) if pg else {}
    story = s.strip() if isinstance(s := head.get("summary"), str) and s.strip() else None
    rg = head.get("glance") if isinstance(head.get("glance"), Mapping) else None
    glance = {k: v.strip() for k in ("status", "next") if rg and isinstance(v := rg.get(k), str) and v.strip()} or None
    page_blks, since = list(pg.blocks) if pg else [], int(min(p.at for p in ps)) if (ps := posts.get(d.id)) else None
    bkinds = (
        (Change, 0, lambda s: s.title or "A pull request"),
        (Task, 1, lambda s: pages.heading(s.advances or s.title, s.advances or s.brief, 60) or "A task"),
        (Decision, 2, lambda s: title(s.doc) or s.title or ("A pull request approval" if isinstance(s, Approval) else "A decision")),
    )
    b_rows = sorted((n, s.id, fn(s)) for i in blocking(held, d.id) for cls, n, fn in bkinds if isinstance(s := state.subjects.get(i), cls))
    blockers = [{"id": i, "title": lbl} for _, i, lbl in b_rows]
    links = {
        t: (t if t.startswith("https://") else f"/api/pages/{pid}" if isinstance(p := state.subjects.get(pid := t if t.startswith("page-") else f"page-{t}"), pages.Page) and not pages.withdrawn(state, p, posts) else None)
        for t, _ in REF.findall(json.dumps([card_blks, page_blks, story, glance], ensure_ascii=False, default=sorted))
    }
    return {
        "id": d.id, "ask": d.ask, "title": title(d.doc) or d.title or "", "since": since, "options": options,
        "recommended": rec if isinstance(rec, str) and rec in {o["label"] for o in options} else None,
        "revision": decision_revision(d), "blockers": blockers, "bundle": None,
        "explanation": "\n\n".join(texts) or None, "reason": reason, "consequences": consequences, "tables": tables,
        "page_url": f"/api/pages/{pg.id}" if pg else None, "story": story, "glance": glance,
        "card_blocks": card_blks, "page_blocks": page_blks, "links": links,
    }


def _drive_progress(state: State) -> dict[str, list[str]] | None:
    tasks = [t for t in state.of(Task) if t.needs.get("node") in ("work", "check", "review")]
    passed = {(t.ask, t.needs.get("work"), t.needs.get("node"), t.needs.get("check_id")) for t in tasks if t.outcome == "ok"}
    proven, remaining = [], []
    for t in sorted((t for t in tasks if t.needs.get("node") == "work" and not t.needs.get("dropped")), key=lambda t: (t.needs.get("order") or 0, seq(t.id))):
        lbl = next((pages.short(v, 60) for v in (t.advances, t.title) if isinstance(v, str) and (c := " ".join(REF.sub(r"\2", v).split())) and not RAW_ID.search(c) and not RAW_PATH.search(c)), None)
        for c in t.needs.get("criteria") or ():
            proof = (t.ask, t.id, "check", c["check"]) if "check" in c else (t.ask, t.id, "review", None)
            out = pages.short(c.get("text") or "", 90) or ("automated check" if "check" in c else "independent review")
            (proven if proof in passed else remaining).append((lbl if out.casefold() == lbl.casefold() else f"{lbl} — {out}") if lbl else out)
    return {"proven": proven, "remaining": remaining} if proven or remaining else None


def drive_detail(drive_id: str, state: State, at: float, hist: Mapping[str, Any]) -> dict[str, Any]:
    name, posts, decs, apps, running_runs, open_tasks, st, active = _drive_core(drive_id, state)
    held = holders(state)
    decisions = [_decision_detail(state, d, posts, held) for d in decs]
    approvals = [{"id": c.id, "title": c.title or c.id, "head": c.head, "checks": c.verdict or "pending", "approval": a.id, "lane": c.lane, "actions": []} for c, a in apps]
    def run_label(r: Run) -> str:
        t = state.subjects.get(r.about)
        tc = (t.title, t.advances, t.needs.get("item"), t.brief) if isinstance(t, Task) else ()
        return next((pages.short(v, 120) for v in (r.title, *tc, pages.role_name(r.role)) if isinstance(v, str) and v.strip()), "A run")
    running = [{"id": r.id, "title": run_label(r), "worker": pages.role_name(r.role), "role": r.role, "lane": r.lane or spend.lane_of(state, r.id), "about": r.about, "progress": r.progress} for r in running_runs]
    work = [{"id": t.id, "title": pages.heading(t.title, t.advances or t.needs.get("item") or t.brief, 120), "worker": pages.role_name(t.role), "role": t.role, "lane": t.lane, "ask": t.ask, "status": "working"} for t in open_tasks]
    counts: dict[str, int] = defaultdict(int)
    for t in (t for t in state.of(Task) if t.open or t.outcome != "due"):
        sup = not t.open and t.outcome not in (*pages.OK, "stopped", "held") and isinstance(a := state.subjects.get(t.ask), Ask) and not a.open
        counts["working" if t.open else "stopped" if sup or t.outcome == "stopped" else "done" if t.outcome in pages.OK else "failed"] += 1
    zone = spend.budget(state).zone
    today_runs, win = spend.spent(state, at, zone), "today Pacific" if zone == "America/Los_Angeles" else f"today {zone}"
    past = [
        {"id": d.id, "title": title(d.doc) or d.title or "", "answer": pages.answer_label(d), "answer_seq": d.answer_seq, "undo_until": undo_until(state, d.id)}
        for d in sorted(
            (d for d in state.of(Decision) if not d.open and d.answer is not None and not isinstance(d, Approval | PastQueue) and not pages.rejected(state, d, posts)),
            key=lambda d: (d.answered_at or 0.0, d.answer_seq or 0, d.id), reverse=True,
        )[:PAGE]
    ]
    return {
        "id": drive_id, "name": name, "state": st, "active": active, "waiting": len(decisions), "running_count": len(running),
        "position": state.seq, "decisions": decisions, "approvals": approvals, "running": running, "work": work,
        "counts": dict(counts), "spend": {"usd": sum(r.dollars for r in today_runs), "window": win} if today_runs else None,
        "progress": _drive_progress(state), "past_decisions": past, "history": list(hist["history"]), "history_more": hist["more"],
    }


def project(state: State, at: float, drive: str | None = None, about: str | None = None, *, isolated: bool = False) -> dict[str, Any]:
    """Everything the dashboard draws for one drive at time `at`, as one JSON value: a pure function of state."""
    all_posts, live_asks = pages.posts_by(state), list(state.live(Ask))
    all_tasks, works, memo = list(state.of(Task)), live_drives(state), dict[str, str | None]()
    homes, drive_rows = drives(state, live_asks, works, memo)
    bare = about.removeprefix("page-") if about else ""
    if drive == "" or (drive and isinstance(state.subjects.get(drive), Ask)):
        selected = drive
    elif about and (aid := spend.ask_of(state, about) or spend.ask_of(state, bare)):
        selected = spend.ask_drive(state, works, aid, memo) or ""
    elif about and isinstance(
        ln := state.subjects.get(getattr(state.subjects.get(about), "about", None) or bare), Lane
    ):
        on_lane = {homes[a.id] for a in live_asks if a.lane == ln.id and homes[a.id]}
        selected = next((r["id"] for r in drive_rows if r["id"] in on_lane), "")
    elif about and (about in state.subjects or bare in state.subjects or about == pages.COST):
        selected = ""
    else:
        waiting = {homes.get(d.ask or "") for d in state.live(Decision) if not pages.rejected(state, d, all_posts)}
        selected = next((r["id"] for r in drive_rows if r["id"] and r["id"] in waiting), drive_rows[0]["id"])
    if isolated:
        drive_rows = [{"id": selected, "title": pages.ask_heading(state, state[selected], 72)}] if selected in state.subjects else []
    asks = [a for a in live_asks if homes[a.id] == selected]
    asked = {a.id for a in asks}
    tasks = [t for t in all_tasks if t.ask in asked or (t.open and not selected and t.ask not in homes)]
    live_changes = [c for c in state.live(Change) if homes.get(c.ask or "", "") == selected]
    decisions = [
        d for d in state.of(Decision)
        if (d.ask in asked or ((d.open or undo_until(state, d.id) is not None) and not selected and d.ask not in homes))
        and not pages.rejected(state, d, all_posts)
    ]
    held = holders(state)
    zone = spend.budget(state).zone
    today_all = [r for r in spend.spent(state, at, zone) if run_home(state, works, r, memo) == selected]
    cost, today = spend.summary(state, at, today_all), [r for r in today_all if r.role != "judge"]
    ids, today_ids = asked | {s.id for s in (*tasks, *decisions, *live_changes)}, {r.id for r in today}
    lane_ids = (
        {s.lane for s in (*asks, *tasks, *decisions, *live_changes) if s.lane} | {p for a in asks for p in a.priorities}
        | {lid for r in today if (lid := r.lane or spend.lane_of(state, r.id))} | ({META} if not selected and META in state.subjects else set())
    )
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
        if r.role != "judge" and (r.about in ids or bool(r.asks & asked) or r.id in today_ids or (r.open and r.about in lane_ids and not r.asks))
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
        {"name": p, "key": p, "lanes": [{"id": i, "asks": a} for i, a in sorted(d.items(), key=lambda x: (-lane_at.get(x[0], 0.0), x[0]))]}
        for p, d in sorted(by_proj.items(), key=lambda kv: (-max((lane_at.get(i, 0.0) for i in kv[1]), default=0.0), kv[0]))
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
    inc = [{"id": a.id, "title": pages.ask_heading(state, a, 72), "drive": homes[a.id]} for a in (asks if isolated else live_asks) if rank(state, a) == 0]
    out: dict[str, Any] = {"nav": [{"id": id, "label": label, "href": f"#/{id}"} for id, label in NAV], "keys": KEYS}
    drive_title = pages.ask_heading(state, state[selected], 72) if selected else "Outside drives"
    out |= {"drive": selected, "drive_title": drive_title, "drives": drive_rows}
    decs, chgs = sum(i["kind"] == "decision" for i in queue), sum(i["kind"] == "change" for i in queue)
    out["band"] = {"decisions": decs, "changes": chgs, "incidents": inc}
    out |= {"queue": queue, "projects": projs, "priorities": [x for x in lanes if x["rank"] < 2], "lanes": lanes}
    all_pages = [
        p for p in state.of(pages.Page)
        if p.about in ids or p.id.removeprefix("page-") in ids or (not p.id.startswith("page-dec-") and p.about in lane_ids) or (not selected and p.about not in state.subjects)
    ]
    shown_pages = [p for p in all_pages if not pages.withdrawn(state, p, all_posts)]
    pages_by, sums = pages.grouped(shown_pages, lambda p: p.about), pages.ask_summaries(state, runs_by, at, all_posts)
    tasks_by = pages.grouped((t for t in tasks if t.id in kept), lambda t: t.ask)
    chgs_by, decs_by = pages.grouped(live_changes, lambda c: c.ask), pages.grouped(decisions, lambda d: d.ask)
    words_memo: dict[str, str | None] = {}
    out["asks"] = {a.id: ask_row(state, a, sums[a.id], held, names, posts_by[a.id], pages_by[a.id], tasks_by[a.id], chgs_by[a.id], decs_by[a.id], words_memo) for a in asks}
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


def item(state: State, decision: Decision, held: Mapping[str, set[str]], busy: bool, since: float | None, names: Mapping[str, str], *, isolated: bool = False) -> dict[str, Any]:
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
        for cls, n, k, f in kinds if isinstance(s := state.subjects.get(i), cls)
    )
    level = rank(state, ask) if ask else (state[decision.lane].rank if decision.lane in state.subjects else 2)
    unlocks, head = [r for _, _, r in rows], change.title if change else title(decision.doc) or decision.title
    out = {"id": decision.id, "kind": "change" if change else "decision", "lane": decision.lane, "rank": level}
    out |= {"title": head, "ask": ask.id if ask else None, "runs": [], "answering": busy, "since": since}
    project = project_name(state, ask, names) if ask else names.get(decision.lane)
    out |= {"project": project, "change": change.id if change else None}
    out |= {"priorities": list(ask.priorities) if ask else [], "blocks": len(unlocks), "unlocks": unlocks}
    out |= {"options": decision_options(decision), "revision": decision_revision(decision)} if isolated else {"options": pages.option_labels(decision)}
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
    told = [{"title": "Needs you", "body": after[d.change].title if isinstance(d, Approval) else title(d.doc) or d.title, "href": href(after, d.id)} for d in d_new]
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
        case "decide":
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
    return {k: {sk: digest(sv) for sk, sv in items.items()} if (items := keyed(k, v)) is not None else digest(v) for k, v in view.items()}


def diff_view(prev: Mapping[str, Any], curr: Mapping[str, Any], view: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, d in curr.items():
        if prev.get(k) == d:
            continue
        if (items := keyed(k, view[k])) is not None:
            old = prev.get(k, {})
            out[k] = {sk: items[sk] for sk, sd in d.items() if old.get(sk) != sd} | {sk: None for sk in old if sk not in d}
        else:
            out[k] = view[k]
    return out


class Web:
    """The web channel: serves the dashboard from the daemon's own loop and pushes each change over one SSE stream."""

    def __init__(self, daemon: Daemon | Drives, owner: str | None = None) -> None:
        self.daemon, self.owner, self.multi = daemon, owner, isinstance(daemon, Drives)
        self.drives, self.streams, self.digests, self.timer = dict[asyncio.Event, str](), dict[asyncio.Event, dict[str, Any]](), dict[asyncio.Event, list[dict[str, Any]]](), None
        root = daemon.store.path.parent if isinstance(daemon, Drives) else daemon.log.path.parent
        self.token = webhook.secret(root, "web-token").decode()
        if isinstance(daemon, Drives):
            daemon.watchers.append(lambda dr, b, a, e: self.changed(b, a, e, dr))
            return
        daemon.watchers.append(self.changed)
        sql, db = f"create index moments on events (seq) where {MOMENTS}", daemon.log.db
        row = db.execute("select sql from sqlite_master where type='index' and name='moments'").fetchone()
        if not row or row[0].lower() != sql.lower():
            db.execute("drop index if exists moments")
            db.execute(sql)

    def _dm(self, drive: str | None) -> tuple[Daemon | None, bytes]:
        if not isinstance(self.daemon, Drives):
            return self.daemon, b""
        if not drive or drive not in self.daemon.daemons:
            code, msg = (400, "drive id is required") if not drive else (404, f"unknown drive {drive}")
            return None, response(code, json.dumps({"error": msg}).encode())
        return self.daemon.daemons[drive], b""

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

    def changed(self, before: State, after: State, event: Event, drive: str | None = None) -> None:
        if not self.streams or (drive is not None and drive not in self.drives.values()):
            return
        m = moment(event, after, lane_names(after))
        was = before.subjects.get(m["subject"]) if m and m["kind"] in ("merged", "run.ended") else None
        told, said = news(before, after), [m] if m and not (isinstance(was, Change | Run) and not was.open) else []
        m_drive = drive if drive is not None else moment_drive(after, live_drives(after), said[0]) if said else None
        for woke, p in self.streams.items():
            if told and (drive is None or self.drives[woke] == drive):
                p["news"] = [*p.get("news", []), *told][-PAGE:]
            if said and self.drives[woke] == m_drive:
                p["moments"] = [*p.get("moments", []), *said][-PAGE:]
        if self.timer is None:
            self.timer = asyncio.get_running_loop().call_later(COALESCE, self.flush)

    def flush(self) -> None:
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
        dms, kw = (self.daemon.daemons, {"isolated": True}) if isinstance(self.daemon, Drives) else ({}, {})
        views = {
            d: (v := project((dm := dms.get(d, self.daemon)).state, dm.now(), d, **kw), fingerprints(v), dm.state.seq)
            for d in set(self.drives.values())
        }
        for woke, p in self.streams.items():
            sent, (view, shown, seq_now) = self.digests[woke], views[self.drives[woke]]
            told, said = p.get("news", []), p.get("moments", [])
            if shown == sent[1] and not told and not said:
                continue
            delta = diff_view(sent[0], shown, view)
            p |= {"seq": seq_now, "view": delta, "news": told, "moments": said}
            sent[1] = shown
            woke.set()

    def page(self, after: int = 0, before: int | None = None, drive: str | None = None) -> dict[str, Any]:
        dm = self.daemon.daemons[drive] if isinstance(self.daemon, Drives) and drive else self.daemon
        state, cursor, idx = dm.state, before or dm.state.seq + 1, "" if self.multi else "moments"
        names, works, full = lane_names(state), live_drives(state), False
        floor = max(after, seq(drive) - 1) if drive and not self.multi else after
        rows: dict[str | int, dict[str, Any]] = {}
        for _ in range(SCAN):
            if len(rows) >= PAGE or not (chunk := dm.log.page(MOMENTS, floor, cursor, PAGE, index=idx)):
                break
            cursor, full = chunk[0].seq, len(chunk) == PAGE
            for e in reversed(chunk):
                if (m := moment(e, state, names)) and (self.multi or drive is None or moment_drive(state, works, m) == drive):
                    rows[m["subject"] if m["kind"] in ("merged", "run.ended") else m["seq"]] = m
            if not full:
                break
        hist = sorted(rows.values(), key=lambda m: m["seq"])
        extra = len(hist) > PAGE
        hist = hist[-PAGE:]
        has_older = extra or (full and bool(dm.log.page(MOMENTS, floor, cursor, 1, index=idx)))
        more = (hist[0]["seq"] if extra else cursor) if has_older else None
        span = {"from": hist[0]["at"] if hist else None, "to": hist[-1]["at"] if hist else None, "complete": more is None}
        return {"history": hist, "more": more, "since": 0 if more is not None else after, "range": span}

    def snapshot(self, view: Mapping[str, Any], after: int = 0, daemon: Daemon | None = None, drive: str | None = None) -> bytes:
        dm = daemon or self.daemon
        dr = view["drive"] if drive is None else drive
        payload = json.dumps({"view": view, "assets": ASSETS, **self.page(after, drive=dr)}, default=sorted)
        return f"id: {dm.state.seq}\ndata: {payload}\n\n".encode()

    async def listen(self, port: int = PORT, home: Path | None = None) -> list[str]:
        """Serve on loopback and on this machine's tailnet addresses; return the links, the tailnet one first."""
        server = await asyncio.start_server(lambda r, w: self.handle(r, w, True), "127.0.0.1", port)
        port = port or server.sockets[0].getsockname()[1]
        if (net := await tailscale() if home else None) is None:
            return [f"http://127.0.0.1:{port}/"]
        self.owner, tls = net["login"], None
        if home and net["https"]:
            (folder := home / "web").mkdir(parents=True, exist_ok=True)
            cert, key = folder / "tls.crt", folder / "tls.key"
            cmd = ("tailscale", "cert", "--cert-file", str(cert), "--key-file", str(key), net["name"])
            if await run(*cmd) is not None:
                (tls := ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)).load_cert_chain(cert, key)
        for address in net["addresses"]:
            await asyncio.start_server(lambda r, w: self.handle(r, w, False), address, port, ssl=tls)
        scheme, host = ("https", net["name"]) if tls else ("http", net["name"].split(".")[0])
        effects.URL = f"{scheme}://{host}:{port}/"
        return [effects.URL, f"http://127.0.0.1:{port}/"]

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, local: bool) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            method, target, _ = head[0].split(" ", 2)
            headers = {k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in head[1:] if line)}
            path, _, query = target.partition("?")
            qs, signed = parse_qs(query, keep_blank_values=True), secrets.compare_digest(headers.get("x-ccu-token", ""), self.token)
            qdrive = qs["drive"][0] if "drive" in qs else None
            if path == "/box" and not isinstance(self.daemon, Drives):
                await self.daemon.wait_ready()
            api = path.startswith("/api/item/") or (path.startswith("/api/run/") and path.endswith("/steps"))
            ready = all(d.ready for d in self.daemon.daemons.values()) if isinstance(self.daemon, Drives) else self.daemon.ready
            dm, err = self._dm(qdrive) if method == "GET" and (path in ("/stream", "/history") or api) else (self.daemon, b"")
            if not ready and (path in ("/stream", "/history", "/act", "/api/answers", "/ccu", "/box") or api):
                if path == "/stream":
                    return
                if method == "POST":
                    await reader.readexactly(int(headers.get("content-length", "0")))
                code, out = (403, {"refused": STARTING}) if path == "/ccu" else (503, {"error": STARTING})
                reply = response(code, json.dumps(out).encode())
            elif err:
                reply = err
            elif method == "GET" and path == "/stream":
                args = (reader, writer, int(headers.get("last-event-id") or 0), query)
                return await self.stream(*args, *((dm,) if self.multi else ()))
            elif method == "GET" and path == "/history":
                b = qs["before"][0] if "before" in qs else None
                reply = response(200, json.dumps(self.page(before=int(b) if b else None, drive=qdrive)).encode())
            elif method == "GET" and self.multi and (path == "/api/drives" or path.startswith("/api/drives/")):
                reply = self.drives_api(path)
            elif method == "GET" and api:
                s, out = dm.state, {"error": FORBIDDEN}
                if signed and path.startswith("/api/run/"):
                    r = s.subjects.get(unquote(path[9:-6]))
                    p = Path(r.stream) if isinstance(r, Run) and r.stream else None
                    after = int(target.partition("after=")[2].split("&")[0] or 0)
                    out = steps(p, after) if p and p.is_file() else None
                elif signed:
                    out = item_row(s, unquote(path[10:]), dm.now(), dm.log, **({"isolated": True} if self.multi else {}))
                body = SECRET.sub(r"\1…", json.dumps(out, default=sorted)).encode() if out else b""
                reply = response(403 if not signed else 200 if out else 404, body)
            elif method == "POST" and path == "/api/answers":
                raw_body = await reader.readexactly(int(headers.get("content-length", "0")))
                same = bool(host := headers.get("host")) and headers.get("origin", "").partition("://")[2] == host
                raw = None if local or not (same and signed) else await run("tailscale", "whois", "--json", writer.get_extra_info("peername")[0])
                owns = local or (raw is not None and json.loads(raw)["UserProfile"]["LoginName"] == self.owner)
                _, reply = self.answer_api(raw_body, same and signed and owns)
            elif method == "POST" and path in ("/act", "/ccu", "/box"):
                body = json.loads(await reader.readexactly(int(headers.get("content-length", "0"))))
                dm, err = self._dm(body.get("drive") or qdrive)
                raw = None if local or err else await run("tailscale", "whois", "--json", writer.get_extra_info("peername")[0])
                who = json.loads(raw) if raw is not None else None
                if err:
                    reply = err
                elif path != "/act":
                    node, runs = who["Node"]["Name"].partition(".")[0] if who else None, dm.state.live(Run)
                    live = [r for r in runs if node and r.workspace == node and hosts.host(r) == "remote"]
                    if len(live) != 1:
                        reply = response(403, json.dumps({"refused": f"no open remote run for {node or 'peer'}"}).encode())
                    elif path == "/box":
                        return await dm.box(writer, live[0], body, local=False)
                    else:
                        data = {**(body.get("data") or {}), "run": live[0].id}
                        ans = await dm.respond({**body, "data": data}, local=False)
                        reply = response(403 if "refused" in ans else 200, json.dumps(ans, default=sorted).encode())
                else:
                    same = headers.get("origin", "").partition("://")[2] == headers.get("host")
                    owns = local or (who is not None and who["UserProfile"]["LoginName"] == self.owner)
                    _, reply = await self.act(body, same and signed and owns, *((dm,) if self.multi else ()))
            else:
                _, reply = served(path, self.token, headers.get("accept-encoding", ""))
            writer.write(reply)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    def drives_api(self, path: str) -> bytes:
        assert isinstance(self.daemon, Drives)
        if path == "/api/drives":
            if not all(d.ready for d in self.daemon.daemons.values()):
                return response(503, json.dumps({"error": STARTING}).encode())
            items = sorted((drive_summary(did, dm.state) for did, dm in self.daemon.daemons.items()), key=lambda d: (0 if d["waiting"] else 1 if d["running_count"] else 2, -d["waiting"], -d["running_count"], d["id"]))
            return response(200, SECRET.sub(r"\1…", json.dumps({"drives": items}, default=sorted)).encode())
        tail = path[12:]
        drive_id = unquote(tail) if tail and "/" not in tail else ""
        if not drive_id or "/" in drive_id or "\x00" in drive_id:
            return response(404, json.dumps({"error": "not_found"}).encode())
        dm, err = self._dm(drive_id)
        if err or dm is None:
            return err
        if not dm.ready:
            return response(503, json.dumps({"error": STARTING}).encode())
        return response(200, SECRET.sub(r"\1…", json.dumps(drive_detail(drive_id, dm.state, dm.now(), self.page(drive=drive_id)), default=sorted)).encode())

    def answer_api(self, raw: bytes, allowed: bool) -> tuple[int, bytes]:
        def out(code: int, payload: Mapping[str, Any]) -> tuple[int, bytes]:
            return code, response(code, json.dumps(payload).encode())
        if not allowed:
            return out(403, {"error": FORBIDDEN})
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            return out(400, {"error": "invalid json"})
        if not isinstance(body, dict) or (extra := sorted(set(body) - ANSWER_FIELDS)):
            return out(400, {"error": f"unexpected fields: {', '.join(extra)}" if isinstance(body, dict) else "invalid body"})
        if bad := next((k for k in ("drive", "id", "option_id", "revision", "request_id") if not (isinstance(v := body.get(k), str) and v.strip())), None):
            return out(400, {"error": f"{bad} is required"})
        dm, err = self._dm(body["drive"])
        if err:
            return 404, err
        dm.flush()
        dm.drain()
        dec_id, opt_id, rev, req_id = body["id"], body["option_id"], body["revision"], body["request_id"]
        if prior := dm.log.answer_request(req_id):
            seq_p, sub_p, dp = prior
            dec = dm.state.subjects.get(dec_id)
            ok = (sub_p, dp.get("option_id"), dp.get("revision")) == (dec_id, opt_id, rev) and isinstance(dec, Decision) and dec.answer_seq == seq_p and dec.answer is not None
            return out(200, {"saved": True, "private": True, "receipt": seq_p, "option_id": opt_id, "label": dec.answer}) if ok else out(409, {"error": "request_id already used for a different answer"})
        dec = dm.state.subjects.get(dec_id)
        if isinstance(dec, Approval | PastQueue):
            return out(400, {"error": "approvals require the head-bound approval path"})
        if not isinstance(dec, Decision) or not dec.open or pages.rejected(dm.state, dec) or decision_revision(dec) != rev:
            return out(409, {"error": STALE})
        if (label := {o["id"]: o["label"] for o in decision_options(dec)}.get(opt_id)) is None:
            return out(409, {"error": f"unknown option_id {opt_id}"})
        data = {"answer": label, "source": "web", "option_id": opt_id, "revision": rev, "request_id": req_id}
        committed = dm.submit("decision.answered", dec_id, data)[dec_id]
        if committed.answer is None or committed.answer_seq is None:
            return out(409, {"error": STALE})
        return out(200, {"saved": True, "private": True, "receipt": committed.answer_seq, "option_id": opt_id, "label": committed.answer})

    async def act(self, body: Mapping[str, Any], allowed: bool, daemon: Daemon | None = None) -> tuple[int, bytes]:
        dm = daemon or self.daemon
        if not allowed or body.get("fromCustom"):
            return 403, response(403, json.dumps({"error": FORBIDDEN if not allowed else CUSTOM}).encode())
        try:
            outcome = self.heard(body["action"], body.get("value", ""), body.get("head"), dm)
        except WebError as error:
            return 400, response(400, json.dumps({"error": str(error)}).encode())
        dm.drain()
        if (rule := RULES.get(outcome[0])) and (why := rule(dm.state.subjects, outcome[1], outcome[2])):
            return 409, response(409, json.dumps({"error": why}).encode())
        d = outcome[0] == "decision.undone" and dm.state[outcome[1]]
        if d and (d.answer_seq is None or d.answer_seq != body.get("answer_seq")):
            won = {"answer": pages.answer_label(d) if d.answer else None, "answer_seq": d.answer_seq}
            return 409, response(409, json.dumps({"error": UNDONE} | won).encode())
        state = dm.submit(*outcome)
        if outcome[0] == "decision.answered" and state[outcome[1]].answer is None:
            return 409, response(409, json.dumps({"error": STALE}).encode())
        return 200, response(200, json.dumps({"seq": state.seq}).encode())

    async def stream(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, query: str, daemon: Daemon | None = None) -> None:
        dm = daemon or self.daemon
        qs = parse_qs(query, keep_blank_values=True)
        drive, about = (qs[k][0] if k in qs else None for k in ("drive", "about"))
        woke, pending, gz = asyncio.Event(), {}, zlib.compressobj(4, wbits=31)
        about = replaced(dm.state, about, dm.log) if about else None
        shown = fingerprints(view := project(dm.state, dm.now(), drive, about, **({"isolated": True} if self.multi else {})))
        key = drive if self.multi and drive is not None else view["drive"]
        digests, raw = [shown, shown], self.snapshot(view, after, dm, key)
        hdr = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Encoding: gzip\r\nCache-Control: no-store\r\n\r\n"
        writer.write(hdr + gz.compress(raw) + gz.flush(zlib.Z_SYNC_FLUSH))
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
