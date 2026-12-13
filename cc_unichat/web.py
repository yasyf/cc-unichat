from __future__ import annotations

import asyncio
import json
import re
import secrets
import ssl
import zlib
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from . import config, context, effects, hosts, pages, spend, webhook
from . import run as runner
from .changes import APPROVE, PR_ID, Approval, Change, change_id, resolve_change, spawned
from .daemon import STARTING, Daemon
from .doc import REF
from .effects import EXECUTORS, Outcome, executor
from .hosts import JOB, META, seq
from .log import Log
from .model import WEB, Ask, Decision, Effect, Event, Lane, Post, Record, Ruling, Run, State, Subject, Task, Undo, Wait
from .picture import LOCAL, MODULES, SITE, TYPES, grammar, response
from .reduce import HANDLERS, JUDGE_LEASE, MAIN, RULES, Result, digest, lane_of, on, owning, route, undo_until
from .run import box_lines, steps
from .threads import placed

PORT, TOKEN, PAGE = 41330, b"{{token}}", 200
RANKS = ("Incident", "Priority", "")
NAV = (("queue", "Queue"), ("now", "Now"), ("agents", "Agents"), ("history", "History"))
KEYS = {"a": "Approve the PR in focus", "u": "Undo your answer", "1-9": "Pick that option", "j": "Next item"}
KEYS |= {"k": "Previous item", "o": "Open its full view", "/": "Ask about it"}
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


def run_row(state: State, r: Run, names: Mapping[str, str], made: Mapping[str, list[dict[str, Any]]]) -> dict[str, Any]:
    st, h, why_r = pages.run_status(state, r)
    aid, ftitle = about_title(state, r.id, names)
    a, extra = state.subjects.get(r.about), {}
    if isinstance(a, Task):
        extra = {"task_title": pages.heading(a.title, a.brief), "task_brief": a.brief}
    row = {f: getattr(r, f) for f in "id role about host attach outcome dollars result started finished".split()}
    row |= {"produced": made.get(r.id, []), "model": spend.model_of(r), "lane": r.lane or spend.lane_of(state, r.id)}
    row |= {"label": pages.role_name(r.role), "progress": r.progress if r.open else None, "has_steps": bool(r.stream)}
    own = run_title(state, r)
    row |= {"summary": own or extra.get("task_title") or ftitle, "tokens": dict(r.tokens), "live": st == "working"}
    return row | extra | {"held": h, "status": st, "reason": why_r, "ask": aid, "for_title": ftitle}


def change_row(state: State, c: Change, names: Mapping[str, str]) -> dict[str, Any]:
    fs = "id repo number lane url title body head status base branch staging verdict ready refused changed".split()
    ask, app = state.subjects.get(c.ask), c.approval if c.approval and state[c.approval].open else None
    row = {f: getattr(c, f) for f in fs} | {"files": list(c.files), "lead": dict(c.lead), "checks": dict(c.checks)}
    row |= {"reviewed": list(c.reviewed), "stored": list(c.stored), "ask": c.ask}
    row |= {"tap": c.tap["answer"] if c.tap else None, "approval": app}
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
) -> dict[str, Any]:
    s = summary or pages.AskSummary("stopped" if a.stopped is not None else "done", a.stopped, False, (), (), None)
    made = [{"id": p.id, "title": pages.page_title(state, p)} for p in ask_pages]
    extra = {
        k: v for k, v in (("your_words", pages.owner_words(state, a)), ("deliverable", context.deliverable_of(a))) if v
    }
    row = {f: getattr(a, f) for f in ("id", "lane", "about", "words", "open")} | {"progress": s.progress, "pages": made}
    row |= {"has_work": s.has_work, "his": a.parent is None and a.source not in state.subjects} | extra
    row |= {"title": pages.ask_heading(state, a, 72), "status": s.status, "reason": s.reason}
    row |= {"blocks": len(blocking(held, a.id)), "project": project_name(state, a, names), "rank": rank(state, a)}
    row |= {"priorities": list(a.priorities), "posts": list(posts), "on": list(s.on)}
    cs = dict.fromkeys([*(c.id for c in changes), *(c for c in s.controls if isinstance(state[c], Change))])
    ds = dict.fromkeys([*(d.id for d in decs), *(c for c in s.controls if isinstance(state[c], Decision))])
    return row | {"tasks": [t.id for t in tasks], "changes": list(cs), "decisions": list(ds)}


def task_row(state: State, t: Task, runs: Sequence[Run], prior: Sequence[dict[str, Any]], at: float) -> dict[str, Any]:
    row = {f: getattr(t, f) for f in ("id", "brief", "ask", "lane", "rank", "open", "outcome", "role")}
    row |= {"title": pages.heading(t.title, t.brief), "runs": [r.id for r in runs]}
    return row | dict(zip(("status", "reason", "progress", "attempts"), pages.task_info(state, t, runs, prior, at)))


def decision_row(state: State, d: Decision, at: float, posts: Mapping[str, Sequence[Post]]) -> dict[str, Any]:
    ch = d.change if isinstance(d, Approval) else None
    live = d.open and not pages.rejected(state, d, posts)
    row = {f: getattr(d, f) for f in ("id", "answered_at", "closed_at", "picked", "ask", "lane")}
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
    id = replaced(state, id, log)
    if id == pages.COST or (isinstance(s := state.subjects.get(id), pages.Page) and not pages.withdrawn(state, s)):
        return {"kind": "page"} | pages.view(state, id, at)
    if isinstance(s, pages.Page):
        return None
    if isinstance(s, Ask):
        kept, _ = pages.units(state, [t.id for t in state.of(Task) if t.ask == id])
        posts = pages.posts_by(state)
        summary = pages.ask_summaries(state, pages.runs_by(state), at, posts).get(id) if s.open else None
        ps = [{"id": p.id, "doc": p.doc, "at": p.at} for p in posts[id] if p.ref]
        pgs, cs = [p for p in state.of(pages.Page) if p.about == id], [c for c in state.of(Change) if c.ask == id]
        ds = [d for d in state.of(Decision) if d.ask == id and not pages.rejected(state, d, posts)]
        return {"kind": "ask"} | ask_row(
            state, s, summary, holders(state), lane_names(state), ps, pgs, [state[i] for i in kept], cs, ds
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
    return {"kind": "decision"} | decision_row(state, s, at, pages.posts_by(state)) if isinstance(s, Decision) else None


def citation(state: State, s: Ruling | Record) -> dict[str, Any]:
    r = state.subjects.get(s.id.removeprefix("ruling-")) if isinstance(s, Ruling) else s
    u = f"https://github.com/{r.repo}/blob/{r.commit}/{r.path}" if isinstance(r, Record) and r.repo and r.commit else ""
    base = {"id": s.id} | ({"url": u} if u else {})
    if isinstance(s, Ruling):
        return base | {"kind": "ruling", "words": s.words, "scope": s.scope, "at": s.at, "source": s.source}
    words = w.words if isinstance(w := state.subjects.get(f"ruling-{s.id}"), Ruling) else s.title
    return base | {"kind": s.kind, "title": s.title or s.id, "words": words, "status": s.status, "path": s.path}


def _queue_band(
    state: State,
    held: Mapping[str, set[str]],
    names: Mapping[str, str],
    posts: Mapping[str, Sequence[Post]],
    asks: Sequence[Ask],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    busy_decs = {a.about for a in asks if a.about and a.wait and a.wait.until}
    live_decs = [d for d in state.live(Decision) if not pages.rejected(state, d, posts)]
    since_by = {d.id: min((p.at for p in posts.get(d.id, ())), default=None) for d in live_decs}
    queue = sorted(
        (item(state, d, held, d.id in busy_decs, since_by.get(d.id), names) for d in live_decs),
        key=lambda i: (i["answering"], i["rank"], -i["blocks"], i["since"] or 0.0, i["id"]),
    )
    decs, chgs = sum(i["kind"] == "decision" for i in queue), sum(i["kind"] == "change" for i in queue)
    return queue, {"decisions": decs, "changes": chgs, "incidents": [a.id for a in asks if rank(state, a) == 0]}


def _lanes_projects(
    state: State,
    names: Mapping[str, str],
    cost: Mapping[str, Any],
    asks: Sequence[Ask],
    kept_all: Sequence[str],
    staff: Sequence[Run],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    by_lane = pages.grouped((state[i] for i in kept_all), lambda t: t.lane)
    lane_counts = {lid: pages.task_counts(state, (t.id for t in ts)) for lid, ts in by_lane.items()}
    lane_asks = pages.grouped(state.of(Ask), lambda a: a.lane)
    by_proj: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    active, asks_by_lane = {}, defaultdict(list)
    for a in asks:
        by_proj[project_name(state, a, names)][a.lane or ""].append(a.id)
        if a.lane:
            active[a.lane] = min(s := seq(a.id), active.get(a.lane, s))
        for lid in {lid for lid in (a.lane, *a.priorities) if lid}:
            asks_by_lane[lid].append(a.id)
    ran = pages.grouped(staff, lambda r: r.lane or spend.lane_of(state, r.id))
    run_at = {lid: max(r.finished or r.started or 0.0 for r in rs) for lid, rs in ran.items()}
    lanes, lane_at = [], {}
    for ln in state.of(Lane):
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
        if ln.id not in active and (
            lane_asks.get(ln.id) or counts["total"] or ln.id in run_at or (page and (page.blocks or head))
        ):
            named = next((a.project for a in lane_asks.get(ln.id, ()) if a.project and a.project != MAIN), None)
            lid = named or (ln.id if ln.context or ln.id == META else MAIN)
            by_proj[lane_project(state, lid, names)].setdefault(ln.id, [])
    projs = [
        {
            "name": p,
            "key": p,
            "lanes": [
                {"id": i, "asks": a}
                for i, a in sorted(d.items(), key=lambda x: (not x[1], -lane_at.get(x[0], 0.0), x[0]))
            ],
        }
        for p, d in sorted(
            by_proj.items(),
            key=lambda kv: (not any(kv[1].values()), -max((lane_at.get(i, 0.0) for i in kv[1]), default=0.0), kv[0]),
        )
    ]
    return lanes, [x for x in lanes if x["rank"] < 2], projs


def project(state: State, at: float) -> dict[str, Any]:
    """Everything the dashboard draws at time `at`, as one JSON value: a pure function of the daemon's state."""
    held, asks = holders(state), list(state.live(Ask))
    asked, live_changes = {a.id for a in asks}, list(state.live(Change))
    all_tasks = list(state.of(Task))
    tasks = [t for t in all_tasks if t.open or t.ask in asked]
    kept_all, absorbed = pages.units(state, [t.id for t in all_tasks])
    kept, all_posts = set(kept_all), pages.posts_by(state)
    decisions = [
        d
        for d in state.of(Decision)
        if (d.open or d.ask in asked or undo_until(state, d.id) is not None) and not pages.rejected(state, d, all_posts)
    ]
    posts_by, docs = defaultdict(list), [d.doc for d in decisions]
    for p in state.of(Post):
        if p.about in asked:
            docs.append(p.doc)
            if p.ref:
                posts_by[p.about].append({"id": p.id, "doc": p.doc, "at": p.at})
    targets, names = {t for doc in docs for t, _ in REF.findall(json.dumps(doc))}, lane_names(state)
    staff = [r for r in state.of(Run) if r.role != "judge"]
    queue, band = _queue_band(state, held, names, all_posts, asks)
    cost, zone = spend.summary(state, at), spend.budget(state).zone
    lanes, priorities, projs = _lanes_projects(state, names, cost, asks, kept_all, staff)
    runs_by, made_by = pages.grouped(staff, lambda r: r.about), pages.produced(state)
    keep = {r.id for r in spend.spent(state, at, zone) if r.role != "judge"} | {
        r.id for t in tasks for r in runs_by[t.id]
    }
    runs = [run_row(state, r, names, made_by) for r in staff if r.open or r.id in keep]
    out: dict[str, Any] = {"nav": [{"id": id, "label": label, "href": f"#/{id}"} for id, label in NAV], "keys": KEYS}
    out |= {"band": band, "queue": queue, "projects": projs, "priorities": priorities, "lanes": lanes}
    all_pages = list(state.of(pages.Page))
    shown_pages = [p for p in all_pages if not pages.withdrawn(state, p, all_posts)]
    pages_by, sums = pages.grouped(shown_pages, lambda p: p.about), pages.ask_summaries(state, runs_by, at, all_posts)
    tasks_by = pages.grouped((t for t in tasks if t.id in kept), lambda t: t.ask)
    chgs_by, decs_by = pages.grouped(live_changes, lambda c: c.ask), pages.grouped(decisions, lambda d: d.ask)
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
        )
        for a in asks
    }
    out["tasks"] = {t.id: task_row(state, t, runs_by[t.id], absorbed.get(t.id, ()), at) for t in tasks}
    out |= {"runs": runs, "changes": {c.id: change_row(state, c, names) for c in live_changes}}
    out["repos"] = sorted({c.repo for c in state.of(Change)})
    out["decisions"] = {d.id: decision_row(state, d, at, all_posts) for d in decisions}
    out |= {"cost": cost, "listed": pages.listed(state, at, all_posts), "zone": zone}
    pre = (runs_by, sums, made_by, all_posts)
    out["pages"] = {id: pages.view(state, id, at, pre) for id in [pages.COST, *(p.id for p in shown_pages)]}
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
    seen, todo = set(), [id]
    while todo:
        todo.extend(fresh := held.get(todo.pop(), set()) - seen)
        seen |= fresh
    return seen


def rank(state: State, ask: Ask | None) -> int:
    lanes = [state.subjects.get(id) for id in (ask.lane, *ask.priorities) if id] if ask else []
    return min((lane.rank for lane in lanes if isinstance(lane, Lane)), default=2)


def lane_project(state: State, lid: str, names: Mapping[str, str]) -> str:
    if isinstance(ln := state.subjects.get(lid), Lane) and ln.context:
        return context.project_of(ln.context)
    return names.get(lid, lid)


def project_name(state: State, ask: Ask, names: Mapping[str, str]) -> str:
    homed = ask.lane == META or isinstance(ln := state.subjects.get(ask.lane or ""), Lane) and bool(ln.context)
    lid = ask.project if ask.project and ask.project != MAIN else ask.lane if homed else MAIN
    return lane_project(state, lid, names)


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
        (Task, 1, "task", lambda s: pages.heading(s.title, s.brief, 60)),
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


def news(before: State, after: State, ids: Iterable[str] | None = None) -> list[dict[str, str]]:
    """What a push tells the owner with a browser notification: a new item waiting on them, or a reply to their ask."""
    subs = after.subjects.values() if ids is None else (s for i in ids if (s := after.subjects.get(i)) is not None)
    told, replies = [], []
    for s in subs:
        if isinstance(s, Decision) and s.open and not (s.id in before.subjects and before[s.id].open):
            body = after[s.change].title if isinstance(s, Approval) else title(s.doc) or s.title
            told.append({"title": "Needs you", "body": body, "href": href(after, s.id)})
        elif isinstance(s, Post) and s.ref and not ((was := before.subjects.get(s.id)) and was.ref):
            if isinstance(asked := after.subjects.get(s.about), Ask):
                body = title(s.doc) or pages.ask_heading(after, asked, 72)
                replies.append({"title": "Reply", "body": body, "href": href(after, asked.id)})
    return told + replies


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
            st = "done" if outcome in pages.OK else "stopped" if outcome == "stopped" else "failed"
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


def history(events: Iterable[Event], state: State | None = None) -> list[dict[str, Any]]:
    """The timeline the history screen draws, read from the event log."""
    names, seen, out = lane_names(state) if state else {}, set(), []
    for m in (m for e in events if (m := moment(e, state, names))):
        if m["kind"] not in ("merged", "run.ended") or m["subject"] not in seen:
            out.append(m)
            seen.update((m["subject"],) if m["kind"] in ("merged", "run.ended") else ())
    return out


MOMENT_KINDS = frozenset("owner.said decision.answered decide github change.read change.reported run.ended".split())
RUN_VIS = (
    "role about lane host attach model tokens dollars progress "
    "outcome stream started finished held result asks title open"
).split()
RUN_LIFE = ("dollars", "tokens", "open", "finished", "started", "held", "stream", "host", "model")
LANE_VIS = "channel rank run asks title context stopped stopped_at open".split()


def diff_subjects(before: State, after: State) -> set[str]:
    if before.subjects is after.subjects:
        return set()
    b, a, bg = before.subjects, after.subjects, before.subjects.get
    out = {k for k, v in a.items() if bg(k) is not v}
    if len(b) != len(a) - sum(k not in b for k in out):
        out |= b.keys() - a.keys()
    return out


def affected(before: State, after: State, raw: set[str]) -> set[str]:
    out: set[str] = set()

    def get(i: str) -> Subject | None:
        return after.subjects.get(i) or before.subjects.get(i)

    def add_page(i: str) -> None:
        if (p := f"page-{i}") in after.subjects or p in before.subjects:
            out.add(p)

    def add_lane(lid: str | None) -> None:
        if lid:
            out.add(lid)
            add_page(lid)

    def add_ask(aid: str | None) -> None:
        seen: set[str] = set()
        while aid and aid not in seen:
            seen.add(aid)
            out.add(aid)
            aid = a.parent if isinstance(a := get(aid), Ask) else None

    def add_dec(d: Decision) -> None:
        out.add(d.id)
        add_page(d.id)
        add_ask(d.ask or (own.id if (own := owning(after, d.id) or owning(before, d.id)) else None))
        add_lane(d.lane)
        if isinstance(d, Approval) and d.change:
            out.add(d.change)

    for id in raw:
        old, new = before.subjects.get(id), after.subjects.get(id)
        if (s := new or old) is None:
            continue
        ou, nu = (
            (old.wait.until if old and old.wait else frozenset()),
            (new.wait.until if new and new.wait else frozenset()),
        )
        if ou != nu or (old is None) != (new is None):
            todo, seen = list(ou | nu), set()
            while todo:
                if (u := todo.pop()) not in seen:
                    seen.add(u)
                    if isinstance(t := get(u), Decision | Ask):
                        out.add(u)
                        if isinstance(t, Decision):
                            add_page(u)
                    if t and t.wait:
                        todo.extend(t.wait.until)
        pair = [x for x in (old, new) if x is not None]
        if isinstance(s, Run):
            same = isinstance(old, Run) and isinstance(new, Run)
            if same and all(getattr(old, f) == getattr(new, f) for f in RUN_VIS):
                continue
            life = not (same and all(getattr(old, f) == getattr(new, f) for f in RUN_LIFE[:5]))
            paid = not (same and all(getattr(old, f) == getattr(new, f) for f in RUN_LIFE))
            lid = s.lane or spend.lane_of(after, id) or spend.lane_of(before, id)
            if paid:
                out.add(pages.COST)
            if s.role == "judge":
                if lid and (not same or old.dollars != new.dollars):
                    out.add(lid)
                continue
            out.add(id)
            if lid:
                add_lane(lid) if life else add_page(lid)
            for r in pair:
                for aid in r.asks:
                    add_ask(aid)
                match get(r.about):
                    case Task() | Change() as t:
                        out.add(t.id)
                        add_ask(t.ask)
                    case Ask() as a:
                        add_ask(a.id)
                    case Lane() as ln:
                        add_lane(ln.id) if life else add_page(ln.id)
        elif isinstance(s, Task):
            out.add(id)
            for t in pair:
                add_ask(t.ask)
                add_lane(t.lane)
        elif isinstance(s, Ask):
            add_ask(id)
            for a in pair:
                add_ask(a.parent)
                add_lane(a.lane)
                out.update(a.priorities)
                if a.about:
                    out.add(a.about)
                    if isinstance(get(a.about), Decision):
                        add_page(a.about)
        elif isinstance(s, Decision):
            if isinstance(s, spend.Raise):
                out.add(pages.COST)
            for d in pair:
                add_dec(d)
        elif isinstance(s, Change):
            out.add(id)
            if any(c.status == "merged" for c in pair):
                out.add(pages.COST)
            for c in pair:
                add_ask(c.ask)
                add_lane(c.lane)
                for did in (c.approval, c.bypass):
                    if did:
                        out.add(did)
                        add_page(did)
                if c.run:
                    out.add(c.run)
        elif isinstance(s, Post):
            if any(p.done for p in pair):
                out.add(pages.COST)
            match get(s.about):
                case Decision() as ab:
                    add_dec(ab)
                case Ask() as ab if any(x.ref for x in pair):
                    add_ask(ab.id)
                case pages.Page() as ab:
                    out.add(ab.id)
        elif isinstance(s, pages.Page):
            out.add(id)
            for pg in pair:
                if pg.about:
                    add_ask(pg.about) if isinstance(get(pg.about), Ask) else out.add(pg.about)
                if pg.lane:
                    out.add(pg.lane)
        elif isinstance(s, Lane):
            if not (
                isinstance(old, Lane)
                and isinstance(new, Lane)
                and all(getattr(old, f) == getattr(new, f) for f in LANE_VIS)
            ):
                add_lane(id)
        elif isinstance(s, Undo):
            out.add(s.decision)
            add_page(s.decision)
            if isinstance(d := get(s.decision), Decision):
                add_dec(d)
        elif id == spend.BUDGET:
            out.add(pages.COST)
        elif isinstance(s, Ruling):
            out.add(id)
            if id.startswith("ruling-") and (rec := id.removeprefix("ruling-")) in after.subjects:
                out.add(rec)
        elif isinstance(s, Record):
            out.add(id)
            if (rl := f"ruling-{id}") in after.subjects or rl in before.subjects:
                out.add(rl)
            for rec in pair:
                if rec.run:
                    out.add(rec.run)
                add_lane(rec.lane)
    return out


def _bucket(id: str) -> str:
    if id == pages.COST or id.startswith("page-"):
        return "pages"
    for p, b in (("ask-", "asks"), ("task-", "tasks"), ("run-", "runs")):
        if id.startswith(p):
            return b
    if id.startswith("dec-") or ("@" in id and PR_ID.match(id)):
        return "decisions"
    return "changes" if PR_ID.match(id) else "citations"


def sync_view(
    state: State, at: float, ids: Sequence[str] = (), slices: Sequence[str] = (), log: Log | None = None
) -> dict[str, Any]:
    """Build only the requested subject rows and aggregate slices, without a full projection or history scan."""
    out: dict[str, Any] = {}
    want, cache = set(slices), {}
    zone = spend.budget(state).zone
    start, end = spend.bounds(at, zone)
    makers = {
        "names": lambda: lane_names(state),
        "posts": lambda: pages.posts_by(state),
        "runs_by": lambda: pages.runs_by(state),
        "made": lambda: pages.produced(state),
        "sums": lambda: pages.ask_summaries(state, need("runs_by"), at, need("posts")),
        "held": lambda: holders(state),
        "cost": lambda: spend.summary(state, at),
        "asks": lambda: list(state.live(Ask)),
    }

    def need(key: str) -> Any:
        if key not in cache:
            cache[key] = makers[key]()
        return cache[key]

    def units_for(aid: str) -> tuple[list[str], dict[str, list[dict[str, Any]]]]:
        key = f"u:{aid}"
        if key not in cache:
            cache[key] = pages.units(state, [t.id for t in state.of(Task) if t.ask == aid])
        return cache[key]

    if "queue" in want:
        out["queue"], out["band"] = _queue_band(state, need("held"), need("names"), need("posts"), need("asks"))
    if "lanes" in want:
        kept_all, _ = pages.units(state, [t.id for t in state.of(Task)])
        staff = [r for r in state.of(Run) if r.role != "judge"]
        out["lanes"], out["priorities"], out["projects"] = _lanes_projects(
            state, need("names"), need("cost"), need("asks"), kept_all, staff
        )
    if "listed" in want:
        out["listed"] = pages.listed(state, at, need("posts"))
    if "cost" in want:
        out["cost"], out["zone"] = need("cost"), zone
    if "repos" in want:
        out["repos"] = sorted({c.repo for c in state.of(Change)})

    docs_refs, cite_refs = [], []
    for raw_id in dict.fromkeys(ids):
        id = replaced(state, raw_id, log)
        s = state.subjects.get(id)
        if id == pages.COST or isinstance(s, pages.Page):
            if id == pages.COST or not pages.withdrawn(state, s, need("posts")):
                pre = None if id == pages.COST else (need("runs_by"), need("sums"), need("made"), need("posts"))
                out.setdefault("pages", {})[id] = pages.view(state, id, at, pre)
                if isinstance(s, pages.Page):
                    cite_refs.append((s.blocks, s.head))
            else:
                out.setdefault("pages", {})[id] = None
        elif isinstance(s, Ask):
            if s.open:
                kept, _ = units_for(id)
                ps = [{"id": p.id, "doc": p.doc, "at": p.at} for p in need("posts")[id] if p.ref]
                docs_refs.extend(p["doc"] for p in ps)
                pgs = [
                    p for p in state.of(pages.Page) if p.about == id and not pages.withdrawn(state, p, need("posts"))
                ]
                cs = [c for c in state.live(Change) if c.ask == id]
                ds = [d for d in state.of(Decision) if d.ask == id and not pages.rejected(state, d, need("posts"))]
                out.setdefault("asks", {})[id] = ask_row(
                    state, s, need("sums")[id], need("held"), need("names"), ps, pgs, [state[i] for i in kept], cs, ds
                )
            else:
                out.setdefault("asks", {})[id] = None
                dead_t = {t.id for t in state.of(Task) if t.ask == id and not t.open}
                for d in state.of(Decision):
                    if d.ask == id and not d.open and undo_until(state, d.id) is None:
                        out.setdefault("decisions", {})[d.id] = None
                if dead_t:
                    out.setdefault("tasks", {}).update(dict.fromkeys(dead_t))
                    for r in state.of(Run):
                        if (
                            r.role != "judge"
                            and r.about in dead_t
                            and not r.open
                            and not (r.finished is not None and start <= r.finished < end)
                        ):
                            out.setdefault("runs", {})[r.id] = None
        elif isinstance(s, Task):
            if s.open or (isinstance(a := state.subjects.get(s.ask), Ask) and a.open):
                _, absorbed = units_for(s.ask) if s.ask else ([s.id], {})
                rs = (
                    cache["runs_by"][id]
                    if "runs_by" in cache
                    else [r for r in state.of(Run) if r.role != "judge" and r.about == id]
                )
                out.setdefault("tasks", {})[id] = task_row(state, s, rs, absorbed.get(id, ()), at)
            else:
                out.setdefault("tasks", {})[id] = None
        elif isinstance(s, Run) and s.role != "judge":
            t = state.subjects.get(s.about)
            live_t = isinstance(t, Task) and (t.open or (isinstance(a := state.subjects.get(t.ask), Ask) and a.open))
            live_r = s.open or (s.finished is not None and start <= s.finished < end) or live_t
            out.setdefault("runs", {})[id] = run_row(state, s, need("names"), need("made")) if live_r else None
        elif isinstance(s, Change):
            out.setdefault("changes", {})[id] = change_row(state, s, need("names")) if s.open else None
            out["repos"] = sorted({c.repo for c in state.of(Change)})
        elif isinstance(s, Decision):
            live = (
                s.open
                or (isinstance(a := state.subjects.get(s.ask or ""), Ask) and a.open)
                or undo_until(state, id) is not None
            ) and not pages.rejected(state, s, need("posts"))
            if live:
                out.setdefault("decisions", {})[id] = decision_row(state, s, at, need("posts"))
                docs_refs.append(s.doc)
            else:
                out.setdefault("decisions", {})[id] = None
        elif isinstance(s, Ruling | Record):
            out.setdefault("citations", {})[id] = citation(state, s)
        elif s is None:
            out.setdefault(_bucket(id), {})[id] = None

    if docs_refs or cite_refs:
        targets = {t for doc in docs_refs for t, _ in REF.findall(json.dumps(doc))}
        cited = targets | {t for doc in cite_refs for t, _ in REF.findall(json.dumps(doc))}
        for t in cited:
            if isinstance(cs := state.subjects.get(t), Ruling | Record):
                out.setdefault("citations", {})[t] = citation(state, cs)
        for t in targets:
            if t in state.subjects:
                out.setdefault("links", {})[t] = href(state, t)
    return out


class Web:
    """The web channel: serves the dashboard from the daemon's own loop and pushes each change over one SSE stream."""

    def __init__(self, daemon: Daemon, owner: str | None = None) -> None:
        self.daemon, self.owner = daemon, owner
        self.token = webhook.secret(daemon.log.path.parent, "web-token").decode()
        self.streams: dict[asyncio.Event, dict[str, Any]] = {}
        self.followers: dict[asyncio.Event, str] = {}
        self.awake = asyncio.Event()  # set by the first event once the daemon is ready
        daemon.watchers.append(self.changed)
        sql, db = f"create index moments on events (seq) where {MOMENTS}", daemon.log.db
        row = db.execute("select sql from sqlite_master where type='index' and name='moments'").fetchone()
        if not row or row[0].lower() != sql.lower():
            db.execute("drop index if exists moments")
            db.execute(sql)

    def heard(self, action: str, value: str, head: str | None = None) -> Outcome | None:
        """Turn a tap, key, answer or question on the dashboard into the event Slack would produce for it."""
        verb, _, rest = action.partition(":")
        match verb, self.daemon.state.subjects.get(rest):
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

    def changed(self, before: State, after: State, event: Event) -> None:
        moved = after.subjects.get(event.subject)
        self.awake.set()
        for woke, task in self.followers.items():
            if event.subject == task or (isinstance(moved, Run) and moved.about == task):
                woke.set()
        if not self.streams:
            return
        raw = diff_subjects(before, after)
        ids = affected(before, after, raw) if raw else set()
        m = moment(event, after, lane_names(after)) if event.kind in MOMENT_KINDS else None
        was = before.subjects.get(m["subject"]) if m and m["kind"] in ("merged", "run.ended") else None
        said = [m] if m and not (isinstance(was, Change | Run) and not was.open) else []
        told = news(before, after, raw) if raw else []
        if not (ids or said or told):
            return
        for woke, p in self.streams.items():
            p["seq"] = after.seq
            p.setdefault("changed", set()).update(ids)
            p["news"] = [*p.get("news", []), *told][-PAGE:]
            p["moments"] = [*p.get("moments", []), *said][-PAGE:]
            woke.set()

    def page(self, after: int = 0, before: int | None = None) -> dict[str, Any]:
        state, cursor = self.daemon.state, before or self.daemon.state.seq + 1
        names, full = lane_names(state), False
        rows: dict[str | int, dict[str, Any]] = {}
        while len(rows) < PAGE and (chunk := self.daemon.log.page(MOMENTS, after, cursor, PAGE)):
            cursor, full = chunk[0].seq, len(chunk) == PAGE
            for e in reversed(chunk):
                if (m := moment(e, state, names)) is not None:
                    rows[m["subject"] if m["kind"] in ("merged", "run.ended") else m["seq"]] = m
            if not full:
                break
        hist = sorted(rows.values(), key=lambda m: m["seq"])
        extra = len(hist) > PAGE
        hist = hist[-PAGE:]
        has_older = extra or (full and bool(self.daemon.log.page(MOMENTS, after, cursor, 1)))
        more = (hist[0]["seq"] if extra else cursor) if hist and has_older else None
        span = {
            "from": hist[0]["at"] if hist else None,
            "to": hist[-1]["at"] if hist else None,
            "complete": more is None,
        }
        return {"history": hist, "more": more, "since": 0 if more is not None else after, "range": span}

    def snapshot(self, after: int = 0) -> bytes:
        view = project(self.daemon.state, self.daemon.now())
        payload = json.dumps({"view": view, **self.page(after)}, default=sorted)
        return f"id: {self.daemon.state.seq}\ndata: {payload}\n\n".encode()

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
            path = target.split("?")[0]
            signed = secrets.compare_digest(headers.get("x-ccu-token", ""), self.token)
            if path == "/box" and not self.daemon.ready:  # a box caller rides through a restart: hold it till ready
                await self.awake.wait()
            api = (
                path == "/api/sync"
                or path.startswith("/api/item/")
                or (path.startswith("/api/run/") and path.endswith("/steps"))
            )
            if not self.daemon.ready and (path in ("/stream", "/history", "/act", "/ccu", "/box") or api):
                if path == "/stream":
                    return
                if method == "POST":
                    await reader.readexactly(int(headers.get("content-length", "0")))
                code, out = (403, {"refused": STARTING}) if path == "/ccu" else (503, {"error": STARTING})
                reply = response(code, json.dumps(out).encode())
            elif method == "GET" and path == "/stream":
                return await self.stream(writer, int(headers.get("last-event-id") or 0))
            elif method == "GET" and path == "/history":
                before = int(b) if (b := target.partition("before=")[2].split("&")[0]) else None
                reply = response(200, json.dumps(self.page(before=before)).encode())
            elif method == "POST" and path == "/api/sync":
                body = json.loads(await reader.readexactly(int(headers.get("content-length", "0"))))
                out = (
                    {
                        "seq": self.daemon.state.seq,
                        "view": sync_view(
                            self.daemon.state,
                            self.daemon.now(),
                            body.get("ids") or (),
                            body.get("slices") or (),
                            self.daemon.log,
                        ),
                    }
                    if signed
                    else {"error": FORBIDDEN}
                )
                reply = response(200 if signed else 403, SECRET.sub(r"\1…", json.dumps(out, default=sorted)).encode())
            elif method == "GET" and api and path != "/api/sync":
                s, out = self.daemon.state, {"error": FORBIDDEN}
                if signed and path.startswith("/api/run/"):
                    r = s.subjects.get(unquote(path[9:-6]))
                    p = Path(r.stream) if isinstance(r, Run) and r.stream else None
                    after = int(target.partition("after=")[2].split("&")[0] or 0)
                    out = steps(p, after) if p and p.is_file() else None
                elif signed:
                    out = item_row(s, unquote(path[10:]), self.daemon.now(), self.daemon.log)
                body = SECRET.sub(r"\1…", json.dumps(out, default=sorted)).encode() if out else b""
                reply = response(403 if not signed else 200 if out else 404, body)
            elif method == "POST" and path in ("/act", "/ccu", "/box"):
                body = json.loads(await reader.readexactly(int(headers.get("content-length", "0"))))
                raw = None if local else await run("tailscale", "whois", "--json", writer.get_extra_info("peername")[0])
                who = json.loads(raw) if raw is not None else None
                if path != "/act":
                    node, runs = who["Node"]["Name"].partition(".")[0] if who else None, self.daemon.state.live(Run)
                    live = [r for r in runs if node and r.workspace == node and hosts.host(r) == "remote"]
                    if len(live) != 1:
                        err = {"refused": f"no open remote run for {node or 'peer'}"}
                        reply = response(403, json.dumps(err).encode())
                    elif path == "/box":
                        return await self.box(writer, live[0], body)
                    else:
                        data = {**(body.get("data") or {}), "run": live[0].id}
                        ans = await self.daemon.respond({**body, "data": data}, local=False)
                        reply = response(403 if "refused" in ans else 200, json.dumps(ans, default=sorted).encode())
                else:
                    same = headers.get("origin", "").partition("://")[2] == headers.get("host")
                    owns = local or (who is not None and who["UserProfile"]["LoginName"] == self.owner)
                    _, reply = await self.act(body, same and signed and owns)
            else:
                _, reply = served(path, self.token)
            writer.write(reply)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    async def box(self, writer: asyncio.StreamWriter, caller: Run, body: Mapping[str, Any]) -> None:
        """Start a box job for a remote run, or follow one from its lines-th line; either reply ends with exit N."""
        ans: dict[str, Any] = {}
        if (task := body.get("task")) is None:
            needs = {k: body[k] for k in ("command", "ref") if body.get(k) is not None} | {"host": hosts.BOX}
            data = {"run": caller.id, "brief": body.get("command"), "role": JOB, "repo": body.get("repo")}
            data["needs"] = needs | {"follow": caller.id}
            ans = self.daemon.answer({"kind": "task", "subject": "", "data": data}, local=False)
            task = f"task-{ans.get('seq')}"
        elif not isinstance(t := self.daemon.state.subjects.get(task), Task) or (t.role, t.lane) != (JOB, caller.lane):
            ans = {"refused": f"{task} is not a box job of this run's lane"}
        if "refused" in ans:
            writer.write(response(403, json.dumps(ans).encode()))
            return await writer.drain()
        writer.write(f"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\nccu box: following {task}\n".encode())
        moved, sent, seen = asyncio.Event(), int(body.get("lines") or 0), {}
        self.followers[moved] = task
        try:
            while True:
                moved.clear()
                lines, code = box_lines(self.daemon.state, task, seen)
                said = [*lines[sent:], *[f"exit {code}"] * (code is not None)]
                writer.write("".join(f"{line}\n" for line in said).encode())
                sent = max(sent, len(lines))
                await writer.drain()
                if code is not None:
                    return
                live = [Path(r.stream) for r in self.daemon.state.live(Run) if r.about == task and r.stream]
                if not (live and live[-1].is_file()):
                    await moved.wait()
                    continue
                with open(live[-1], "rb") as spool, runner.watched(spool) as wake:
                    waits = [asyncio.ensure_future(wake()), asyncio.ensure_future(moved.wait())]
                    await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
                    for waiting in waits:
                        waiting.cancel()
        finally:
            self.followers.pop(moved, None)

    async def act(self, body: Mapping[str, Any], allowed: bool) -> tuple[int, bytes]:
        if not allowed or body.get("fromCustom"):
            return 403, response(403, json.dumps({"error": FORBIDDEN if not allowed else CUSTOM}).encode())
        try:
            outcome = self.heard(body["action"], body.get("value", ""), body.get("head"))
        except WebError as error:
            return 400, response(400, json.dumps({"error": str(error)}).encode())
        self.daemon.drain()
        if (rule := RULES.get(outcome[0])) and (why := rule(self.daemon.state.subjects, outcome[1], outcome[2])):
            return 409, response(409, json.dumps({"error": why}).encode())
        state = self.daemon.submit(*outcome)
        if outcome[0] == "decision.answered" and state[outcome[1]].answer is None:
            return 409, response(409, json.dumps({"error": STALE}).encode())
        return 200, response(200, json.dumps({"seq": state.seq}).encode())

    async def stream(self, writer: asyncio.StreamWriter, after: int) -> None:
        woke, pending, gz = asyncio.Event(), {}, zlib.compressobj(4, wbits=31)
        raw = self.snapshot(after)
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
            b"Content-Encoding: gzip\r\nCache-Control: no-store\r\n\r\n"
            + gz.compress(raw)
            + gz.flush(zlib.Z_SYNC_FLUSH)
        )
        self.streams[woke] = pending
        try:
            await writer.drain()
            while True:
                await woke.wait()
                woke.clear()
                raw = f"id: {pending['seq']}\ndata: {json.dumps(pending, default=sorted)}\n\n".encode()
                pending.clear()
                writer.write(gz.compress(raw) + gz.flush(zlib.Z_SYNC_FLUSH))
                await writer.drain()
        finally:
            self.streams.pop(woke)


def pressed(decision: Decision, key: str, head: str | None) -> Outcome:
    """What a hotkey on an item in focus does: `a` approves a PR, a digit picks that option, `u` undoes."""
    labels = pages.option_labels(decision)
    match key:
        case "a" if isinstance(decision, Approval):
            return "decision.answered", decision.id, {"answer": APPROVE, "source": "web", "head": head}
        case "u" if decision.answer is not None:
            return "decision.undone", decision.id, {"source": "web"}
        case digit if digit.isdigit() and 0 < int(digit) <= len(labels):
            return "decision.answered", decision.id, {"answer": labels[int(digit) - 1], "source": "web", "head": head}
    raise WebError(f"{key} does nothing on {decision.id}")


def served(path: str, token: str) -> tuple[int, bytes]:
    if path.startswith(LOCAL):
        return grammar(path.removeprefix(LOCAL), config.grammars())
    name = path.lstrip("/") or "index.html"
    root = (MODULES if name.startswith("node_modules/") else SITE).resolve()
    file = (root / name.removeprefix("node_modules/")).resolve()
    if not (file.is_relative_to(root) and file.is_file()):
        return 404, response(404, b"")
    body = file.read_bytes().replace(TOKEN, token.encode()) if file.name == "index.html" else file.read_bytes()
    return 200, response(200, body, TYPES.get(file.suffix, "application/octet-stream"))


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
