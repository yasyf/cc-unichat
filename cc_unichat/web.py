from __future__ import annotations

import asyncio
import concurrent.futures
import json
import re
import secrets
import ssl
import threading
import zlib
from collections import defaultdict
from collections.abc import Coroutine, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote

from ccu.ro import read_db

from . import config, context, effects, hosts, pages, prcard, spend, webhook
from .changes import APPROVE, PR_ID, Approval, Change, change_id, resolve_change, spawned
from .daemon import STARTING, Daemon, Drives
from .doc import REF
from .effects import EXECUTORS, Outcome, executor
from .hosts import META, seq
from .log import DriveLog, Log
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


def decision_row(state: State, d: Decision, at: float, posts: Mapping[str, Sequence[Post]]) -> dict[str, Any]:
    ch = d.change if isinstance(d, Approval) else None
    live = d.open and not pages.rejected(state, d, posts)
    row = {f: getattr(d, f) for f in ("id", "answered_at", "answer_seq", "closed_at", "picked", "ask", "lane")}
    row |= {"answer": pages.answer_label(d) if d.answer else None, "open": live, "doc": d.doc}
    row |= {"title": state[ch].title if ch else title(d.doc) or d.title, "change": ch}
    row |= {"undo_until": undo_until(state, d.id), "status": "waiting on you" if live else "done"}
    closed = {"closed": c} if (c := pages.closed_line(state, d, at, posts)) else {}
    return row | closed | {"options": pages.option_labels(d)}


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


def item_row(state: State, id: str, at: float, log: Log | None = None) -> dict[str, Any] | None:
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
    row = decision_row(state, s, at, pages.posts_by(state)) if isinstance(s, Decision) else None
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


def project(
    state: State, at: float, drive: str | None = None, about: str | None = None, *, isolated: bool = False
) -> dict[str, Any]:
    """Everything the dashboard draws for one drive at time `at`, as one JSON value: a pure function of state."""
    all_posts, live_asks = pages.posts_by(state), list(state.live(Ask))
    all_tasks, works = list(state.of(Task)), live_drives(state)
    homes, drive_rows = drives(state, live_asks, works)
    bare = about.removeprefix("page-") if about else ""
    if drive == "" or (drive and isinstance(state.subjects.get(drive), Ask)):
        selected = drive
    elif about and (aid := spend.ask_of(state, about) or spend.ask_of(state, bare)):
        selected = spend.ask_drive(state, works, aid) or ""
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
    lane_ids = (
        {s.lane for s in (*asks, *tasks, *decisions, *live_changes) if s.lane}
        | {p for a in asks for p in a.priorities}
        | {lid for r in today if (lid := r.lane or spend.lane_of(state, r.id))}
        | ({META} if not selected and META in state.subjects else set())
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
        if r.role != "judge" and (
            r.about in ids or bool(r.asks & asked) or r.id in today_ids
            or (r.open and r.about in lane_ids and not r.asks)
        )
    ]
    ran = pages.grouped(staff, lambda r: r.lane or spend.lane_of(state, r.id))
    run_at = {lid: max(r.finished or r.started or 0.0 for r in rs) for lid, rs in ran.items()}
    queue = sorted(
        (item(state, d, held, d.id in busy_decs, since_by.get(d.id), names) for d in decisions if d.open),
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
    out["decisions"] = {d.id: decision_row(state, d, at, all_posts) for d in decisions}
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
    out["options"] = pages.option_labels(decision)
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


def _load_post_replies(ro: Log, subs: dict[str, Subject]) -> None:
    refs = [s.ref for s in subs.values() if isinstance(s, Post) and s.ref]
    if refs:
        subs.update(ro.by_field("to", refs, ("Post",)))


def _load_spend(ro: Log, subs: dict[str, Subject], at: float) -> None:
    subs.update(ro.by_ids((spend.BUDGET, META)))
    subs.update(ro.by_kind("Lane", "Raise"))
    subs.update(ro.open_subjects(("Run",)))
    plan = subs.get(spend.BUDGET)
    zone = plan.zone if isinstance(plan, spend.Budget) else spend.DEFAULT["zone"]
    start, end = spend.bounds(at, zone)
    subs.update(ro.runs_finished(start))
    subs.update(ro.drive_work_rows())
    subs.update(ro.merged_changes(start, end))
    subs.update(ro.done_posts(start, end))
    _walk_refs(ro, subs)


def _resolve_replaced(ro: Log, sid: str) -> str:
    if not (sid.startswith("dec-") or sid.startswith("page-dec-")):
        return sid
    prefix, did = ("page-", sid[5:]) if sid.startswith("page-dec-") else ("", sid)
    if isinstance(ro.by_ids((did,)).get(did), Decision) or not (n := did[4:]).isdigit():
        return sid
    events = ro.events([int(n)])
    if not events or events[0].kind != "decide" or not isinstance(target := events[0].data.get("replaces"), str):
        return sid
    resolved = f"{prefix}{target}"
    got = ro.by_ids((target, resolved))
    return resolved if isinstance(got.get(target), Decision) and resolved in got else sid


def _load_item(ro: Log, seq_n: int, req_id: str, at: float) -> dict[str, Any] | None:
    sid = _resolve_replaced(ro, req_id)
    subs: dict[str, Subject] = {}
    if sid == pages.COST:
        _load_spend(ro, subs, at)
        subs.update(ro.open_subjects(("Ask",)))
        _load_lane_names(ro, subs, (s.id for s in subs.values() if isinstance(s, Lane)))
        return item_row(ro.state(subs, seq_n), req_id, at, ro)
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
        p_abouts = [x.id for x in subs.values() if isinstance(x, Ask | Decision)]
        subs.update(ro.by_field("about", p_abouts, ("Post",)))
        _load_post_replies(ro, subs)
        _walk_refs(ro, subs)
    elif isinstance(s, Ask):
        subs.update(ro.by_kind("Lane"))
        subs.update(ro.open_subjects())
        subs.update(ro.by_ids((spend.BUDGET,)))
        subs.update(ro.by_field("ask", (sid,), ("Task", "Change", "Decision", "Approval", "PastQueue", "Raise")))
        subs.update(ro.by_field("about", (sid,), ("Page",)))
        d_ids = [x.id for x in subs.values() if isinstance(x, Decision) and x.ask == sid]
        t_ids = [x.id for x in subs.values() if isinstance(x, Task) and x.ask == sid]
        subs.update(ro.by_field("about", [sid, *d_ids], ("Post",)))
        subs.update(ro.by_field("about", t_ids, ("Run",)))
        _load_post_replies(ro, subs)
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
        subs.update(ro.by_field("about", (sid,), ("Post",)))
        _load_post_replies(ro, subs)
        _walk_refs(ro, subs)
    return item_row(ro.state(subs, seq_n), req_id, at, ro)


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
    about = _resolve_replaced(ro, about) if about else None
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
    if drive == "" or (drive and isinstance(base.subjects.get(drive), Ask)):
        selected = drive
    elif about and (aid := spend.ask_of(base, about) or spend.ask_of(base, bare)):
        selected = spend.ask_drive(base, works, aid) or ""
    elif about and isinstance(
        ln := base.subjects.get(getattr(base.subjects.get(about), "about", None) or bare), Lane
    ):
        on_lane = {homes[a.id] for a in live_asks if a.lane == ln.id and homes[a.id]}
        selected = next((r["id"] for r in drive_rows if r["id"] in on_lane), "")
    elif about and (about in base.subjects or bare in base.subjects or about == pages.COST):
        selected = ""
    else:
        waiting = {homes.get(d.ask or "") for d in base.live(Decision) if not pages.rejected(base, d, all_posts)}
        selected = next((r["id"] for r in drive_rows if r["id"] and r["id"] in waiting), drive_rows[0]["id"])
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
    lane_ids = (
        {s.lane for s in (*asks, *tasks, *decs, *live_chgs) if s.lane}
        | {p for a in asks for p in a.priorities}
        | {lid for r in today if (lid := r.lane or spend.lane_of(base, r.id))}
        | ({META} if not selected and META in subs else set())
    )
    if not selected and lane_ids:
        subs.update(ro.by_field("lane", lane_ids, ("Task",)))
        tasks = [s for s in subs.values() if isinstance(s, Task) and (s.ask in asked or s.lane in lane_ids or (s.open and s.ask not in homes))]
    ids = asked | {s.id for s in (*tasks, *decs, *live_chgs)}
    subs.update(ro.by_field("about", ids, ("Run",)))
    for lid in lane_ids:
        subs.update(ro.latest_owner_run(lid, asked))
    subs.update(ro.by_field("about", asked | {d.id for d in decs}, ("Post",)))
    _load_post_replies(ro, subs)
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
    page_decs = [t for t in page_targets if isinstance(subs.get(t), Decision)]
    if page_decs:
        subs.update(ro.by_field("about", page_decs, ("Post",)))
        _load_post_replies(ro, subs)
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
    view = project(ro.state(subs, seq_n), at, drive, about, **({"isolated": True} if isolated else {}))
    for tid, (arch, sub) in archived_cites.items():
        if tid not in view["citations"] and isinstance(sub, Ruling | Record):
            view["citations"][tid] = citation(State(), sub) | {"archived": True, "archive": arch, "inert": True}
            if tid in doc_targets:
                view["links"][tid] = f"#/item/{tid}"
    view["repos"] = ro.change_repos()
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
        if self._ro_store is not None and threading.current_thread() is self._thread:
            return self._ro_store.inert(drive)
        ro_store = DriveLog(self._db_path, readonly=True)
        try:
            return ro_store.inert(drive)
        finally:
            ro_store.db.close()

    def _dm(self, drive: str | None, *, read_only: bool = False) -> tuple[Daemon | None, bytes]:
        if not isinstance(self.daemon, Drives):
            return self.daemon, b""
        if not drive:
            return None, response(400, json.dumps({"error": "drive id is required"}).encode())
        if drive in self.daemon.daemons:
            return self.daemon.daemons[drive], b""
        inert = self._is_inert(drive)
        if read_only and inert:
            return None, b""
        code = 409 if inert else 404
        msg = f"drive {drive} is inert" if code == 409 else f"unknown drive {drive}"
        return None, response(code, json.dumps({"error": msg}).encode())

    @contextmanager
    def _reader(self, drive: str | None = None) -> Iterator[Log]:
        if self.multi:
            assert drive is not None
            if self._ro_store is not None and threading.current_thread() is self._thread:
                yield self._ro_store.of(drive)
            else:
                ro_store = DriveLog(self._db_path, readonly=True)
                try:
                    yield ro_store.of(drive)
                finally:
                    ro_store.db.close()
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

    def changed(self, before: State, after: State, event: Event, drive: str | None = None) -> None:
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

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, local: bool) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            method, target, _ = head[0].split(" ", 2)
            headers = {k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in head[1:] if line)}
            path, _, query = target.partition("?")
            qs, signed = parse_qs(query, keep_blank_values=True), secrets.compare_digest(headers.get("x-ccu-token", ""), self.token)
            qdrive = qs["drive"][0] if "drive" in qs else None
            if path == "/box" and not isinstance(self.daemon, Drives):
                await self._on_writer(self.daemon.wait_ready())
            api = path.startswith("/api/item/") or (path.startswith("/api/run/") and path.endswith("/steps"))
            ready = all(d.ready for d in self.daemon.daemons.values()) if isinstance(self.daemon, Drives) else self.daemon.ready
            _, err = self._dm(qdrive, read_only=True) if method == "GET" and (path in ("/stream", "/history") or api) else (None, b"")
            if not ready and (path in ("/stream", "/history", "/act", "/ccu", "/box") or api):
                if path == "/stream":
                    return
                if method == "POST":
                    await reader.readexactly(int(headers.get("content-length", "0")))
                code, out = (403, {"refused": STARTING}) if path == "/ccu" else (503, {"error": STARTING})
                reply = response(code, json.dumps(out).encode())
            elif err:
                reply = err
            elif method == "GET" and path == "/stream":
                return await self.stream(reader, writer, int(headers.get("last-event-id") or 0), query)
            elif method == "GET" and path == "/history":
                b = qs["before"][0] if "before" in qs else None
                reply = response(200, json.dumps(self.page(before=int(b) if b else None, drive=qdrive)).encode())
            elif method == "GET" and api:
                out: dict[str, Any] | None = {"error": FORBIDDEN}
                if signed and path.startswith("/api/run/"):
                    rid = unquote(path[9:-6])
                    with self._reader(qdrive) as ro, ro.snapshot():
                        r = ro.by_ids((rid,)).get(rid)
                    p = Path(r.stream) if isinstance(r, Run) and r.stream else None
                    after = int(target.partition("after=")[2].split("&")[0] or 0)
                    out = steps(p, after) if p and p.is_file() else None
                elif signed:
                    with self._reader(qdrive) as ro, ro.snapshot() as seq_n:
                        out = _load_item(ro, seq_n, unquote(path[10:]), self.daemon.now())
                body = SECRET.sub(r"\1…", json.dumps(out, default=sorted)).encode() if out else b""
                reply = response(403 if not signed else 200 if out else 404, body)
            elif method == "POST" and path in ("/act", "/ccu", "/box"):
                body = json.loads(await reader.readexactly(int(headers.get("content-length", "0"))))
                dr = body.get("drive") or qdrive
                dm, err = self._dm(dr)
                raw = None if local or err else await run("tailscale", "whois", "--json", writer.get_extra_info("peername")[0])
                who = json.loads(raw) if raw is not None else None
                if err:
                    reply = err
                elif path != "/act":
                    node = who["Node"]["Name"].partition(".")[0] if who else None
                    with self._reader(dr) as ro, ro.snapshot():
                        runs = [s for s in ro.open_subjects(("Run",)).values() if isinstance(s, Run)]
                    live = [r for r in runs if node and r.workspace == node and hosts.host(r) == "remote"]
                    if len(live) != 1:
                        err_b = {"refused": f"no open remote run for {node or 'peer'}"}
                        reply = response(403, json.dumps(err_b).encode())
                    elif path == "/box":
                        cur = asyncio.get_running_loop()
                        out_w = writer if self._writer_loop in (None, cur) else _BridgeWriter(writer, cur)
                        return await self._on_writer(dm.box(out_w, live[0], body, local=False))
                    elif body.get("kind") in ("show", "spend", "log"):
                        data = {**(body.get("data") or {}), "run": live[0].id}
                        with self._reader(dr) as ro:
                            ans = read_db(
                                ro.db,
                                body["kind"],
                                body.get("subject", ""),
                                data,
                                now=self.daemon.now(),
                                local=False,
                                drive=dr if self.multi else None,
                            )
                        reply = response(403 if "refused" in ans else 200, json.dumps(ans, default=sorted).encode())
                    else:
                        data = {**(body.get("data") or {}), "run": live[0].id}
                        ans = await self._on_writer(dm.respond({**body, "data": data}, local=False))
                        reply = response(403 if "refused" in ans else 200, json.dumps(ans, default=sorted).encode())
                else:
                    same = headers.get("origin", "").partition("://")[2] == headers.get("host")
                    owns = local or (who is not None and who["UserProfile"]["LoginName"] == self.owner)
                    _, reply = await self._on_writer(self.act(body, same and signed and owns, *((dm,) if self.multi else ())))
            else:
                _, reply = served(path, self.token, headers.get("accept-encoding", ""))
            writer.write(reply)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    async def act(self, body: Mapping[str, Any], allowed: bool, daemon: Daemon | None = None) -> tuple[int, bytes]:
        dm = daemon or self.daemon

        def out(code: int, data: Mapping[str, Any]) -> tuple[int, bytes]:
            return code, response(code, json.dumps(data).encode())

        if not allowed or body.get("fromCustom"):
            return out(403, {"error": FORBIDDEN if not allowed else CUSTOM})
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
