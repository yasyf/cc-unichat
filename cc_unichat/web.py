from __future__ import annotations

import asyncio
import bisect
import concurrent.futures
import hashlib
import html
import json
import re
import secrets
import ssl
import threading
import zlib
from collections import Counter, defaultdict
from collections.abc import Coroutine, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, unquote

from ccu.ro import read_db

from . import effects, hosts, pages, spend, webhook
from . import run as runner
from .changes import APPROVE, PR_ID, Approval, Change, PastQueue, change_id, resolve_change, spawned
from .daemon import HOLD_WAIT, MAX_HELD_TRANSCRIPTS, STARTING, Daemon, Drives, _first, drive_ask
from .doc import REF
from .effects import EXECUTORS, Outcome, Refused, executor
from .hosts import META, seq
from .log import DriveLog, Log
from .model import WEB, Ask, Decision, Effect, Event, Lane, Post, Run, State, Subject, Task, Wait
from .picture import response
from .reduce import (
    HANDLERS, JUDGE_LEASE, MAIN, RULES, Result, current_task_run, digest, drive_of, lane_of, on, owning, route,
    stopped_msg, task_stopped, undo_until,
)
from .run import SECRET, steps, transcript, transcript_source
from .threads import placed

PORT, TOKEN, PAGE, SCAN = 41330, b"{{token}}", 200, 5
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
COALESCE = 2.0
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
ANSWER_FIELDS = frozenset("drive id option_id revision request_id".split())
APPROVE_FIELDS = frozenset("action head request_id".split())


_SECRET_CS = ("ghp_", "gho_", "ghs_", "ghu_", "ghr_", "github_pat_", "xoxb-", "xoxp-", "xapp-")
_SECRET_CI = ("token=", "sig=", "signature=", "x-amz-credential=", "authorization", "x-ccu-token")
_SK_RE = re.compile(r"sk-[A-Za-z0-9_-]{10,}")


def _redact(text: str) -> str:
    if any(k in text for k in _SECRET_CS) or _SK_RE.search(text) is not None:
        return SECRET.sub(r"\1…", text)
    low = text.lower()
    return SECRET.sub(r"\1…", text) if any(k in low for k in _SECRET_CI) else text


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


LIST_MAPS = frozenset(("decisions", "approvals", "running", "work", "past_decisions"))


def keyed(key: str, value: Any) -> dict[str, Any] | None:
    return {r["id"]: r for r in value} if key in LIST_MAPS else None


def fingerprints(view: Mapping[str, Any]) -> dict[str, Any]:
    return {
        k: {sk: digest(sv) for sk, sv in items.items()} if (items := keyed(k, v)) is not None else digest(v)
        for k, v in view.items()
        if k != "position"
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


def _walk_refs(ro: Log, subs: dict[str, Subject], *, depth: int = 8, seen: set[str] | None = None) -> None:
    seen = set() if seen is None else seen
    for _ in range(depth):
        need: list[str] = []
        for sid, s in list(subs.items()):
            if sid in seen:
                continue
            seen.add(sid)
            attrs = ("about", "ask", "parent", "lane", "change", "approval", "bypass", "decision") + (() if isinstance(s, Ask) else ("source",))
            for attr in attrs:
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
        st = "waiting on you" if decs or has_ctrl else "done" if not is_root_open and not has_work else "idle" if not has_work else "held" if open_runs and all(r.held is not None for r in open_runs) else "working"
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


def _board_href(target: str, state: State, posts: Mapping[str, Sequence[Post]]) -> str | None:
    if target.startswith("https://"):
        return target
    pid = target if target.startswith("page-") else f"page-{target}"
    if PAGE_REF_RE.fullmatch(pid) and isinstance(p := state.subjects.get(pid), pages.Page) and not pages.withdrawn(state, p, posts):
        return f"/api/pages/{pid}"
    return None


def _scoped_links(state: State, posts: Mapping[str, Sequence[Post]], payload: Any) -> dict[str, str | None]:
    return {t: _board_href(t, state, posts) for t in _collect_targets(payload)}


def _load_ref_pages(ro: Log, subs: dict[str, Subject], payload: Any) -> None:
    pids = [
        pid
        for t in _collect_targets(payload)
        if not t.startswith("https://") and PAGE_REF_RE.fullmatch(pid := t if t.startswith("page-") else f"page-{t}") and pid not in subs
    ]
    if not pids:
        return
    loaded = ro.by_ids(pids)
    subs.update(loaded)
    targets = [x for p in loaded.values() if isinstance(p, pages.Page) for x in (p.id.removeprefix("page-"), p.about) if x and x not in subs]
    if targets:
        subs.update(ro.by_ids(targets))
    abouts = [x for p in loaded.values() if isinstance(p, pages.Page) for x in (p.id, p.id.removeprefix("page-"), p.about) if x]
    if abouts:
        subs.update(ro.by_field("about", abouts, ("Post",)))
        _load_post_replies(ro, subs)


def _page_content_bytes(state: State, pg: pages.Page, posts: Mapping[str, Sequence[Post]]) -> tuple[bytes, str] | None:
    head = pg.head or {}
    story = s.strip() if isinstance(s := head.get("summary"), str) and s.strip() else None
    rg = head.get("glance") if isinstance(head.get("glance"), Mapping) else None
    glance = {k: v.strip() for k in ("status", "next") if rg and isinstance(v := rg.get(k), str) and v.strip()} or None
    page_blks = list(pg.blocks)
    if not (page_blks or story or glance):
        return None
    payload = {"page_blocks": page_blks, "story": story, "glance": glance, "links": _scoped_links(state, posts, [page_blks, story, glance])}
    raw = SECRET.sub(r"\1…", json.dumps(payload, separators=(",", ":"), ensure_ascii=False, default=sorted)).encode("utf-8")
    return raw, hashlib.sha256(raw).hexdigest()


def _decision_detail(drive_id: str, state: State, d: Decision, posts: Mapping[str, Sequence[Post]], held: Mapping[str, set[str]]) -> dict[str, Any]:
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
    labels, by_id = {o["label"] for o in options}, {o["id"]: o["label"] for o in options}
    rec_label = rec if isinstance(rec, str) and rec in labels else by_id.get(rec) if isinstance(rec, str) else None
    pg = p if isinstance(p := state.subjects.get(f"page-{d.id}"), pages.Page) and not pages.withdrawn(state, p, posts) else None
    split = _page_content_bytes(state, pg, posts) if pg else None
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
        "links": _scoped_links(state, posts, card_blks),
    }


_UNSET: Any = object()


def _progress_of(tasks: Iterable[Task]) -> dict[str, int] | None:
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


def _drive_progress(state: State) -> dict[str, int] | None:
    return _progress_of(state.of(Task))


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


def drive_detail(
    drive_id: str,
    state: State,
    at: float,
    hist: Mapping[str, Any],
    *,
    inert: bool = False,
    counts: Mapping[str, int] | None = None,
    spent_info: tuple[int, float] | None = None,
    progress: Any = _UNSET,
    past_decs: Sequence[Decision] | None = None,
) -> dict[str, Any]:
    name, posts, decs, apps, running_runs, open_tasks, st, active = _drive_core(drive_id, state, inert=inert)
    held, writable = holders(state), not inert and not any(ln.paused is not None for ln in state.of(Lane))
    decisions = [_decision_detail(drive_id, state, d, posts, held) for d in decs]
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

    def run_label(r: Run) -> str:
        t = state.subjects.get(r.about)
        tc = (t.title, t.advances, t.needs.get("item"), t.brief) if isinstance(t, Task) else ()
        return next((pages.short(v, 120) for v in (r.title, *tc, pages.role_name(r.role)) if isinstance(v, str) and v.strip()), "A run")

    running = [
        {"id": r.id, "title": run_label(r), "about": r.about, "role": r.role, "model": spend.model_of(r), "started": r.started if isinstance(r.started, int | float) and r.started > 0 else None}
        for r in running_runs
    ]
    work = [{"id": t.id, "title": pages.heading(t.title, t.advances or t.needs.get("item") or t.brief, 120), "status": "working"} for t in open_tasks]
    if counts is None:
        task_c: dict[str, int] = defaultdict(int)
        for t in (t for t in state.of(Task) if t.open or t.outcome != "due"):
            sup = not t.open and t.outcome not in (*pages.OK, "stopped", "held") and isinstance(a := state.subjects.get(t.ask), Ask) and not a.open
            task_c["working" if t.open else "stopped" if sup or t.outcome == "stopped" else "done" if t.outcome in pages.OK else "failed"] += 1
        counts_out = dict(task_c)
    else:
        counts_out = dict(counts)
    zone = spend.budget(state).zone
    win = "today Pacific" if zone == "America/Los_Angeles" else f"today {zone}"
    if spent_info is None:
        today_runs = spend.spent(state, at, zone)
        spend_out = {"usd": sum(r.dollars for r in today_runs), "window": win} if today_runs else None
    else:
        spend_out = {"usd": spent_info[1], "window": win} if spent_info[0] else None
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
        {"id": d.id, "title": title(d.doc) or d.title or "", "answer": pages.answer_label(d), "answer_seq": d.answer_seq, "undo_until": undo_until(state, d.id)}
        for d in past_src
    ]
    return {
        "id": drive_id,
        "name": name,
        "state": st,
        "active": active,
        "waiting": len(decisions),
        "running_count": len(running),
        "position": state.seq,
        "decisions": decisions,
        "approvals": approvals,
        "running": running,
        "work": work,
        "counts": counts_out,
        "spend": spend_out,
        "progress": _drive_progress(state) if progress is _UNSET else progress,
        "past_decisions": past,
        "history": list(hist["history"]),
        "history_more": hist["more"],
    }


def _load_drive_root(ro: Log, subs: dict[str, Subject], drive_id: str) -> Ask | None:
    if drive_id not in subs:
        subs.update(ro.by_ids((drive_id,)))
    if isinstance(s := subs.get(drive_id), Ask) and not s.deleted:
        return s
    subs.update(ro.by_kind("Ask"))
    asks = [a for a in subs.values() if isinstance(a, Ask) and not a.deleted]
    roots = [a for a in asks if a.parent is None]
    pool = next((p for p in ([a for a in roots if a.mail], [a for a in roots if a.deliverable], roots, asks) if p), ())
    return min(pool, key=lambda a: (seq(a.id), a.id), default=None)


def _load_ask_chains(ro: Log, subs: dict[str, Subject], ask_ids: Iterable[str | None]) -> None:
    need = [aid for aid in dict.fromkeys(ask_ids) if isinstance(aid, str) and aid and aid not in subs]
    while need:
        loaded = ro.by_ids(need)
        subs.update(loaded)
        need = [a.parent for a in loaded.values() if isinstance(a, Ask) and a.parent and a.parent not in subs]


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
        if kind == "page_about":
            return {p.id for p in self.of(pages.Page) if p.about == key}
        return set()


def _load_drive_summary(ro: Log, drive_id: str, *, inert: bool = False) -> dict[str, Any]:
    with ro.snapshot() as seq_n:
        subs: dict[str, Subject] = {}
        subs.update(ro.by_kind("Lane"))
        subs.update(ro.open_subjects(("Decision", "Approval", "PastQueue", "Run", "Task", "Change")))
        root = _load_drive_root(ro, subs, drive_id)
        _load_ask_chains(ro, subs, (s.ask for s in subs.values() if isinstance(s, Change)))
        if dec_ids := [s.id for s in subs.values() if isinstance(s, Decision)]:
            subs.update(ro.by_field("about", dec_ids, ("Post",)))
        tpages = [p for p in (f"page-{root.id}" if root else "", f"page-{root.lane}" if root and root.lane else "") if p]
        if tpages:
            subs.update(ro.by_ids(tpages))
        root_open = bool(root and root.open) or ro.has_open_ask()
        return drive_summary(drive_id, _LiteState(subs, seq_n), inert=inert, root_open=root_open)  # type: ignore[arg-type]


def _load_drive_detail_at(
    ro: Log, seq_n: int, drive_id: str, at: float, *, inert: bool = False
) -> tuple[dict[str, Any], dict[str, Any]]:
    subs: dict[str, Subject] = {}
    subs.update(ro.by_kind("Lane", "Budget"))
    plan = subs.get(spend.BUDGET)
    zone = plan.zone if isinstance(plan, spend.Budget) else spend.DEFAULT["zone"]
    subs.update(ro.open_subjects())
    root = _load_drive_root(ro, subs, drive_id)
    _load_ask_chains(ro, subs, (s.ask for s in subs.values() if isinstance(s, Change)))
    if run_abouts := [s.about for s in subs.values() if isinstance(s, Run) and s.about and s.about not in subs]:
        subs.update(ro.by_ids(run_abouts))
    open_decs = [s for s in subs.values() if isinstance(s, Decision) and s.open]
    if dec_ids := [d.id for d in open_decs]:
        subs.update(ro.by_field("about", dec_ids, ("Post",)))
    open_cards = [d for d in open_decs if not isinstance(d, Approval | PastQueue)]
    pids = [*(f"page-{d.id}" for d in open_cards), *(p for p in (f"page-{root.id}" if root else "", f"page-{root.lane}" if root and root.lane else "") if p)]
    if pids:
        loaded_p = ro.by_ids(pids)
        subs.update(loaded_p)
        if p_abouts := [x for p in loaded_p.values() if isinstance(p, pages.Page) for x in (p.id, p.about) if x]:
            subs.update(ro.by_field("about", p_abouts, ("Post",)))
    ref_payload = [*(d.doc for d in open_cards), *((p.blocks, p.head) for p in subs.values() if isinstance(p, pages.Page))]
    _load_ref_pages(ro, subs, ref_payload)
    start, end = spend.bounds(at, zone)
    fin_n, fin_usd = ro.spend_finished(start, end)
    live_runs = [s for s in subs.values() if isinstance(s, Run) and s.open and s.held is None and (s.finished is None or start <= s.finished < end)]
    spent_info = (fin_n + len(live_runs), fin_usd + sum(r.dollars for r in live_runs))
    counts = ro.task_counts()
    progress = _progress_of(t for t in ro.progress_tasks().values() if isinstance(t, Task))
    past_decs = ro.past_decisions(PAGE)
    hist = _load_page(ro, seq_n)
    return (
        drive_detail(
            drive_id,
            _LiteState(subs, seq_n),  # type: ignore[arg-type]
            at,
            hist,
            inert=inert,
            counts=counts,
            spent_info=spent_info,
            progress=progress,
            past_decs=past_decs,
        ),
        hist,
    )


def _load_drive_detail(ro: Log, drive_id: str, at: float, *, inert: bool = False) -> dict[str, Any]:
    with ro.snapshot() as seq_n:
        return _load_drive_detail_at(ro, seq_n, drive_id, at, inert=inert)[0]


def _load_page_content(ro: Log, page_id: str) -> tuple[bytes, str] | None:
    with ro.snapshot() as seq_n:
        subs = ro.by_ids((page_id,))
        pg = subs.get(page_id)
        if not isinstance(pg, pages.Page):
            return None
        targets = [p for p in (pg.id.removeprefix("page-"), pg.about) if p and p not in subs]
        if targets:
            subs.update(ro.by_ids(targets))
        subs.update(ro.by_field("about", [p for p in (pg.id, pg.id.removeprefix("page-"), pg.about) if p], ("Post",)))
        _load_post_replies(ro, subs)
        _load_ref_pages(ro, subs, [pg.blocks, pg.head])
        st = ro.state(subs, seq_n)
        posts = pages.posts_by(st)
        return None if pages.withdrawn(st, pg, posts) else _page_content_bytes(st, pg, posts)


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
        if not isinstance(ch, Change) or not ch.open or ch.status != "open" or ch.lane != lane_id or ch.approval != approval_id or approval_id != f"{ch.id}@{ch.head[:7]}":
            return None
        subs.update(ro.by_kind("Ask"))
        subs.update(ro.by_field("about", (approval_id,), ("Post",)))
        _load_post_replies(ro, subs)
        st = ro.state(subs, seq_n)
        if not _in_drive_asks(st, ch.ask) or pages.rejected(st, app, pages.posts_by(st)):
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
        }


def _render_page_html(pg: pages.Page) -> bytes:
    esc = lambda v: html.escape(SECRET.sub(r"\1…", REF.sub(r"\2", str(v))), quote=True)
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
            if e.kind == "change.reported" and isinstance(r := e.data.get("run"), str) and r not in subs:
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
        state = _LiteState(subs, seq_n)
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
        self.digests: dict[asyncio.Event, list[dict[str, Any]]] = {}
        self.timer: asyncio.TimerHandle | None = None
        self._writer_loop: asyncio.AbstractEventLoop | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ro_store: DriveLog | None = None
        self._servers: list[asyncio.Server] = []
        self._tx_waiters: dict[str, set[asyncio.Event]] = defaultdict(set)
        self._held_tx = 0
        daemon.reader = self
        daemon.watchers.append(lambda dr, b, a, e: self.changed(b, a, e, dr))

    def _is_inert(self, drive: str) -> bool:
        if self._ro_store is not None and threading.current_thread() is self._thread:
            return self._ro_store.inert(drive)
        ro_store = DriveLog(self._db_path, readonly=True)
        try:
            return ro_store.inert(drive)
        finally:
            ro_store.db.close()

    def _dm(self, drive: str | None, *, read_only: bool = False) -> tuple[Daemon | None, bytes]:
        if not drive:
            return None, response(400, json.dumps({"error": "drive id is required"}).encode(), cache="no-store")
        if drive in self.daemon.daemons:
            return self.daemon.daemons[drive], b""
        inert = self._is_inert(drive)
        if read_only and inert:
            return None, b""
        code = 409 if inert else 404
        msg = f"drive {drive} is inert" if code == 409 else f"unknown drive {drive}"
        return None, response(code, json.dumps({"error": msg}).encode(), cache="no-store")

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

    def heard(self, action: str, value: str, head: str | None = None, daemon: Daemon | None = None) -> Outcome | None:
        """Turn a tap, key, answer or question on the dashboard into the event Slack would produce for it."""
        assert daemon is not None
        verb, _, rest = action.partition(":")
        match verb, daemon.state.subjects.get(rest):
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

    def _record(self, said: list[dict[str, Any]], drive: str) -> None:
        for woke, p in self.streams.items():
            if said and self.drives[woke] == drive:
                p["moments"] = [*p.get("moments", []), *said][-PAGE:]
        if self.streams and self.timer is None:
            self.timer = asyncio.get_running_loop().call_later(COALESCE, self.flush)

    def has_separate_reader(self) -> bool:
        return self._loop is not None and self._loop.is_running() and self._loop is not asyncio.get_running_loop()

    def _wake_tx(self, drive: str) -> None:
        for ev in list(self._tx_waiters.get(drive, ())):
            ev.set()

    def changed(self, before: State, after: State, event: Event, drive: str) -> None:
        if self._tx_waiters.get(drive):
            if (loop := self._loop) is not None and loop.is_running():
                loop.call_soon_threadsafe(self._wake_tx, drive)
            else:
                self._wake_tx(drive)
        if not self.streams or drive not in self.drives.values():
            return
        m = moment(event, after, lane_names(after))
        was = before.subjects.get(m["subject"]) if m and m["kind"] in ("merged", "run.ended") else None
        said = [m] if m and not (isinstance(was, Change | Run) and not was.open) else []
        if (loop := self._loop) is not None and loop.is_running():
            loop.call_soon_threadsafe(self._record, said, drive)
        else:
            self._record(said, drive)

    async def _wait_transcript(
        self, drive: str, subject: str, after: int, follow_turn: bool, *, timeout: float = HOLD_WAIT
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
                drv = drive_ask(ro.state(subs, seq_n), drive)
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
        key, moved = drive, asyncio.Event()
        self._tx_waiters[key].add(moved)
        try:
            pos, loop = after, asyncio.get_running_loop()
            deadline = loop.time() + min(HOLD_WAIT, max(0.0, timeout))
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

    async def wait_transcript_from_writer(
        self, drive: str, subject: str, after: int, follow_turn: bool
    ) -> dict[str, Any]:
        assert self._loop is not None
        fut = asyncio.run_coroutine_threadsafe(self._wait_transcript(drive, subject, after, follow_turn), self._loop)
        try:
            return await asyncio.wrap_future(fut)
        except asyncio.CancelledError:
            fut.cancel()
            raise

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
        views: dict[str, tuple[dict[str, Any], dict[str, Any], int]] = {}
        with self._ro_drives() as ro_store:
            for d in set(self.drives.values()):
                v = _load_drive_detail(ro_store.of(d), d, now, inert=ro_store.inert(d))
                views[d] = (v, fingerprints(v), v["position"])
        for woke, p in self.streams.items():
            sent, (view, shown, seq_n) = self.digests[woke], views[self.drives[woke]]
            said = p.get("moments", [])
            if shown == sent[1] and not said:
                continue
            delta = diff_view(sent[0], shown, view)
            p |= {"seq": seq_n, "view": delta, "moments": said}
            sent[1] = shown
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

    def drives_api(self, path: str, qs: Mapping[str, list[str]], accept: str = "") -> bytes:
        no_store = lambda code, obj: response(code, json.dumps(obj).encode(), cache="no-store", headers=NOSNIFF)
        if path == "/api/drives":
            if not all(d.ready for d in self.daemon.daemons.values()):
                return no_store(503, {"error": STARTING})
            with self._ro_drives() as ro_store:
                archives = set(ro_store.archives())
                ids = sorted((set(ro_store.drives()) | set(self.daemon.daemons)) - archives)
                items = [_load_drive_summary(ro_store.of(did), did) for did in ids]
            items.sort(key=lambda d: (0 if d["waiting"] else 1 if d["running_count"] else 2, -d["waiting"], -d["running_count"], d["id"]))
            body = _redact(json.dumps({"drives": items}, default=sorted)).encode()
            return response(200, body, accept=accept, cache="no-store", headers=NOSNIFF)
        parts = path[12:].split("/")
        if len(parts) == 4 and parts[1] == "lanes" and parts[3] == "approval":
            drive_id, lane_id, ids = unquote(parts[0]), unquote(parts[2]), qs.get("id", [])
            pr_id = ids[0] if len(ids) == 1 else ""
            if any(not v or "/" in v or "\x00" in v for v in (drive_id, lane_id)) or not pr_id or "\x00" in pr_id:
                return no_store(404, {"error": "not_found"})
            dm, err = self._dm(drive_id, read_only=True)
            if err:
                return err
            if dm is not None and not dm.ready:
                return no_store(503, {"error": STARTING})
            with self._ro_drives() as ro_store:
                writable = dm is not None and not ro_store.inert(drive_id) and not ro_store.paused(drive_id)
                found = _load_lane_approval(ro_store.of(drive_id), drive_id, lane_id, pr_id, writable=writable)
            if found is None:
                return no_store(404, {"error": "not_found"})
            body = SECRET.sub(r"\1…", json.dumps(found, default=sorted)).encode()
            return response(200, body, accept=accept, cache="no-store", headers=NOSNIFF)
        if len(parts) == 4 and parts[1] == "pages":
            drive_id, page_id, sha = unquote(parts[0]), unquote(parts[2]), parts[3]
            if any(not v or "/" in v or "\x00" in v for v in (drive_id, page_id)) or not SHA256_RE.fullmatch(sha):
                return no_store(404, {"error": "not_found"})
            dm, err = self._dm(drive_id, read_only=True)
            if err:
                return err
            if dm is not None and not dm.ready:
                return no_store(503, {"error": STARTING})
            with self._reader(drive_id) as ro:
                loaded = _load_page_content(ro, page_id)
            if loaded is None or loaded[1] != sha:
                return no_store(404, {"error": "not_found"})
            return response(200, loaded[0], "application/json", accept, cache="private, max-age=31536000, immutable", headers=NOSNIFF)
        if len(parts) != 1 or not parts[0]:
            return no_store(404, {"error": "not_found"})
        drive_id = unquote(parts[0])
        if not drive_id or "/" in drive_id or "\x00" in drive_id:
            return no_store(404, {"error": "not_found"})
        dm, err = self._dm(drive_id, read_only=True)
        if err:
            return err
        if dm is not None and not dm.ready:
            return no_store(503, {"error": STARTING})
        with self._ro_drives() as ro_store:
            inert = ro_store.inert(drive_id)
            detail = _load_drive_detail(ro_store.of(drive_id), drive_id, self.daemon.now(), inert=inert)
        body = _redact(json.dumps(detail, default=sorted)).encode()
        return response(200, body, accept=accept, cache="no-store", headers=NOSNIFF)

    def page_html_api(self, path: str, qdrive: str | None, accept: str = "") -> bytes:
        no_store = lambda code, obj: response(code, json.dumps(obj).encode(), cache="no-store", headers=NOSNIFF)
        page_id = unquote(path[11:])
        if not PAGE_REF_RE.fullmatch(page_id):
            return no_store(404, {"error": "not_found"})
        with self._ro_drives() as ro_store:
            if qdrive is not None:
                dm, err = self._dm(qdrive, read_only=True)
                if err:
                    return err
                if dm is not None and not dm.ready:
                    return no_store(503, {"error": STARTING})
                drive_id = qdrive
            else:
                rows = ro_store.db.execute("select drive from subjects where id = ? and kind = 'Page'", (page_id,)).fetchall()
                if len(rows) != 1:
                    return no_store(404, {"error": "not_found"})
                drive_id = rows[0][0]
                if (dm := self.daemon.daemons.get(drive_id)) is not None and not dm.ready:
                    return no_store(503, {"error": STARTING})
            ro = ro_store.of(drive_id)
            with ro.snapshot() as seq_n:
                subs = ro.by_ids((page_id,))
                pg = subs.get(page_id)
                if not isinstance(pg, pages.Page):
                    return no_store(404, {"error": "not_found"})
                targets = [p for p in (pg.id.removeprefix("page-"), pg.about) if p and p not in subs]
                if targets:
                    subs.update(ro.by_ids(targets))
                subs.update(ro.by_field("about", [p for p in (pg.id, pg.id.removeprefix("page-"), pg.about) if p], ("Post",)))
                _load_post_replies(ro, subs)
                st = ro.state(subs, seq_n)
                if pages.withdrawn(st, pg, pages.posts_by(st)):
                    return no_store(404, {"error": "not_found"})
                body = _render_page_html(pg)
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
    def _approval_scope(path: str, qs: Mapping[str, list[str]]) -> tuple[str, str, str] | None:
        if not path.startswith("/api/drives/"):
            return None
        parts = path[12:].split("/")
        if len(parts) != 4 or parts[1] != "lanes" or parts[3] != "approval":
            return None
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
            is_steps = path.startswith("/api/run/") and path.endswith("/steps")
            is_app_post = method == "POST" and path.startswith("/api/drives/") and len(path[12:].split("/")) == 4 and path[12:].split("/")[1] == "lanes" and path[12:].split("/")[3] == "approval"
            who = None if local or worker or not self.owner else await self._whois(writer)
            denied = not local and not worker and not (isinstance(p := (who or {}).get("UserProfile"), Mapping) and p.get("LoginName") == self.owner)
            if worker and path == "/box":
                for dm in list(self.daemon.daemons.values()):
                    if not dm.ready:
                        await self._on_writer(dm.wait_ready())
            ready = all(d.ready for d in self.daemon.daemons.values())
            _, err = self._dm(qdrive, read_only=True) if not denied and method == "GET" and (path in ("/stream", "/history") or is_steps or is_tx) else (None, b"")
            if denied or (not ready and (path in ("/stream", "/history", "/act", "/api/answers", "/ccu", "/box") or is_steps or is_tx or is_app_post)):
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
                    assert qdrive is not None
                    rid, after_n, wait_b, follow_b = unquote(path[9:-11]), int(raw_a), bool_map[raw_w], bool_map[raw_f]
                    with self._reader(qdrive) as ro, ro.snapshot():
                        r = ro.by_ids((rid,)).get(rid)
                    if not isinstance(r, Run):
                        reply = response(404, b"", cache="no-store")
                    elif wait_b:
                        req_t = asyncio.ensure_future(self._wait_transcript(qdrive, rid, after_n, follow_b))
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
            elif method == "GET" and (path == "/api/drives" or path.startswith("/api/drives/")):
                reply = self.drives_api(path, qs, headers.get("accept-encoding", ""))
            elif method == "GET" and path.startswith("/api/pages/"):
                reply = self.page_html_api(path, qdrive, headers.get("accept-encoding", ""))
            elif method == "GET" and path == "/stream":
                assert qdrive is not None
                return await self.stream(reader, writer, int(headers.get("last-event-id") or 0), qdrive)
            elif method == "GET" and path == "/history":
                assert qdrive is not None
                hist = self.page(before=int(b) if (b := qs.get("before", [""])[0]) else None, drive=qdrive)
                reply = response(200, _redact(json.dumps(hist)).encode())
            elif method == "GET" and is_steps:
                out: dict[str, Any] | None = {"error": FORBIDDEN}
                if signed:
                    assert qdrive is not None
                    rid = unquote(path[9:-6])
                    with self._reader(qdrive) as ro, ro.snapshot():
                        r = ro.by_ids((rid,)).get(rid)
                    p = Path(r.stream) if isinstance(r, Run) and r.stream else None
                    out = steps(p, int(qs.get("after", ["0"])[0] or 0)) if p and p.is_file() else None
                body = SECRET.sub(r"\1…", json.dumps(out, default=sorted)).encode() if out else b""
                code = 403 if not signed else 200 if out else 404
                reply = response(code, body, cache="no-store" if code != 200 else "no-cache")
            elif method == "POST" and path == "/api/answers":
                raw_body = await reader.readexactly(int(headers.get("content-length", "0")))
                _, reply = await self._on_writer(self.answer_api(raw_body, same and signed))
            elif is_app_post:
                raw_body = await reader.readexactly(int(headers.get("content-length", "0")))
                if (scope := self._approval_scope(path, qs)) is None:
                    reply = response(404, json.dumps({"error": "not_found"}).encode(), cache="no-store", headers=NOSNIFF)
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
                            reply = err
                        elif path == "/box":
                            if dm._is_paused():
                                reply = response(403, json.dumps({"refused": f"drive {dr} is paused"}).encode(), cache="no-store")
                            else:
                                cur = asyncio.get_running_loop()
                                out_w = writer if self._writer_loop in (None, cur) else _BridgeWriter(writer, cur)
                                return await self._on_writer(dm.box(out_w, auth_run, body, local=False))
                        elif body.get("kind") in ("show", "spend", "log"):
                            data = {**(body.get("data") or {}), "run": auth_run.id}
                            with self._reader(dr) as ro:
                                ans = read_db(ro.db, body["kind"], body.get("subject", ""), data, now=self.daemon.now(), local=False, drive=dr)
                            reply = response(403 if "refused" in ans else 200, json.dumps(ans, default=sorted).encode())
                        else:
                            data = {**(body.get("data") or {}), "run": auth_run.id}
                            ans = await self._on_writer(dm.respond({**body, "data": data}, local=False))
                            reply = response(403 if "refused" in ans else 200, json.dumps(ans, default=sorted).encode())
                else:
                    dr = body.get("drive") or qdrive
                    dm, err = self._dm(dr)
                    if err:
                        reply = err
                    else:
                        _, reply = await self._on_writer(self.act(body, same and signed, dm))
            else:
                _, reply = served_board(path, self.token, headers.get("accept-encoding", "")) if method == "GET" else (404, response(404, json.dumps({"error": "not_found"}).encode(), cache="no-store", headers=NOSNIFF))
            writer.write(reply)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    async def answer_api(self, raw: bytes, allowed: bool) -> tuple[int, bytes]:
        def out(code: int, payload: Mapping[str, Any]) -> tuple[int, bytes]:
            return code, response(code, json.dumps(payload).encode(), cache="no-store", headers=NOSNIFF)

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
        if err or dm is None:
            return (409 if self._is_inert(body["drive"]) else 404), err
        if dm._is_paused():
            return out(409, {"error": f"drive {dm.drive} is paused"})
        dm.flush(skip="github.delivery")
        dm.drain()
        dec_id, opt_id, rev, req_id = body["id"], body["option_id"], body["revision"], body["request_id"]
        dec = dm.state.subjects.get(dec_id)
        if prior := dm.log.answer_request(req_id):
            seq_p, sub_p, dp = prior
            ok = (sub_p, dp.get("option_id"), dp.get("revision")) == (dec_id, opt_id, rev) and isinstance(dec, Decision) and dec.answer_seq == seq_p and dec.answer is not None
            return out(200, {"saved": True, "private": True, "receipt": seq_p, "option_id": opt_id, "label": dec.answer}) if ok else out(409, {"error": "request_id already used for a different answer"})
        if isinstance(dec, Approval | PastQueue):
            return out(400, {"error": "approvals require the head-bound approval path"})
        if not isinstance(dec, Decision) or not dec.open or pages.rejected(dm.state, dec) or decision_revision(dec) != rev:
            return out(409, {"error": STALE})
        if (label := {o["id"]: o["label"] for o in decision_options(dec)}.get(opt_id)) is None:
            return out(409, {"error": f"unknown option_id {opt_id}"})
        committed = dm.submit("decision.answered", dec_id, {"answer": label, "source": "web", "option_id": opt_id, "revision": rev, "request_id": req_id})[dec_id]
        if committed.answer is None or committed.answer_seq is None:
            return out(409, {"error": STALE})
        return out(200, {"saved": True, "private": True, "receipt": committed.answer_seq, "option_id": opt_id, "label": committed.answer})

    async def approve_api(
        self, drive_id: str, lane_id: str, approval_id: str, raw: bytes, allowed: bool
    ) -> tuple[int, bytes]:
        def out(code: int, payload: Mapping[str, Any]) -> tuple[int, bytes]:
            return code, response(code, json.dumps(payload).encode(), cache="no-store", headers=NOSNIFF)

        if not allowed:
            return out(403, {"error": FORBIDDEN})
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            return out(400, {"error": "invalid json"})
        if not isinstance(body, dict) or (extra := sorted(set(body) - APPROVE_FIELDS)):
            return out(400, {"error": f"unexpected fields: {', '.join(extra)}" if isinstance(body, dict) else "invalid body"})
        if bad := next((k for k in ("action", "head", "request_id") if not (isinstance(v := body.get(k), str) and v.strip())), None):
            return out(400, {"error": f"{bad} is required"})
        if body["action"] != "approve":
            return out(400, {"error": "action must be approve"})
        dm, err = self._dm(drive_id)
        if err or dm is None:
            return (409 if self._is_inert(drive_id) else 404), err
        if dm._is_paused():
            return out(409, {"error": f"drive {drive_id} is paused"})
        dm.flush(skip="github.delivery")
        dm.drain()
        head, req_id = body["head"], body["request_id"]
        if prior := dm.log.answer_request(req_id):
            seq_p, sub_p, dp = prior
            cur = dm.state.subjects.get(approval_id)
            ok = (sub_p, dp.get("answer"), dp.get("head"), dp.get("lane")) == (approval_id, APPROVE, head, lane_id) and isinstance(cur, Approval) and cur.answer_seq == seq_p and cur.answer == APPROVE
            return out(200, {"approved": True, "action": "approve", "head": head, "request_id": req_id, "receipt": seq_p}) if ok else out(409, {"error": "request_id already used for a different approval"})
        app, ln = dm.state.subjects.get(approval_id), dm.state.subjects.get(lane_id)
        ch = dm.state.subjects.get(app.change) if isinstance(app, Approval) else None
        if (
            not isinstance(app, Approval)
            or not isinstance(ln, Lane)
            or not isinstance(ch, Change)
            or ch.lane != lane_id
            or not _in_drive_asks(dm.state, ch.ask)
            or not ch.open
            or ch.status != "open"
            or pages.rejected(dm.state, app)
        ):
            return out(404, {"error": "not_found"})
        if (
            not app.open
            or ch.approval != approval_id
            or approval_id != f"{ch.id}@{ch.head[:7]}"
            or ch.head != head
            or ch.read != head
            or ln.stopped is not None
            or ln.paused is not None
            or stopped_msg(dm.state.subjects, approval_id)
        ):
            return out(409, {"error": STALE})
        committed = dm.submit("decision.answered", approval_id, {"answer": APPROVE, "source": "web", "head": head, "request_id": req_id, "lane": lane_id})[approval_id]
        if committed.answer != APPROVE or committed.answer_seq is None:
            return out(409, {"error": STALE})
        return out(200, {"approved": True, "action": "approve", "head": head, "request_id": req_id, "receipt": committed.answer_seq})

    async def act(self, body: Mapping[str, Any], allowed: bool, daemon: Daemon | None = None) -> tuple[int, bytes]:
        def out(code: int, data: Mapping[str, Any]) -> tuple[int, bytes]:
            return code, response(code, json.dumps(data).encode())

        if not allowed or body.get("fromCustom"):
            return out(403, {"error": FORBIDDEN if not allowed else CUSTOM})
        dm = daemon
        if dm is None:
            dr = body.get("drive") if isinstance(body.get("drive"), str) else None
            dm, err = self._dm(dr)
            if err or dm is None:
                return (409 if dr and self._is_inert(dr) else 404 if dr else 400), err
        if dm._is_paused():
            return out(409, {"error": f"drive {dm.drive} is paused"})
        action = body.get("action")
        if isinstance(action, str) and action.startswith("steer:"):
            run_id, text = action[6:], body.get("value")
            if not isinstance(text, str) or not text.strip():
                return out(400, {"error": "steer text is required"})
            dm.flush(skip="github.delivery")
            dm.drain()
            r = dm.state.subjects.get(run_id)
            t = dm.state.subjects.get(r.about) if isinstance(r, Run) else None
            if not (
                isinstance(r, Run)
                and r.open
                and r.held is None
                and r.role not in ("owner", "judge")
                and not task_stopped(dm.state, r)
                and isinstance(t, Task)
                and t.open
                and t.role != "parent"
                and current_task_run(dm.state.subjects, t) == r
            ):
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

    async def stream(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, after: int, drive: str) -> None:
        woke, pending, gz = asyncio.Event(), {}, zlib.compressobj(1, wbits=31)
        now = self.daemon.now()
        with self._ro_drives() as ro_store:
            inert, ro = ro_store.inert(drive), ro_store.of(drive)
            with ro.snapshot() as seq_n:
                view, hist = _load_drive_detail_at(ro, seq_n, drive, now, inert=inert)
                page = _load_page(ro, seq_n, after) if after else hist
        shown = fingerprints(view)
        payload = _redact(json.dumps({"view": view, **page}, default=sorted))
        digests, raw = [shown, shown], f"id: {seq_n}\ndata: {payload}\n\n".encode()
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
            b"Content-Encoding: gzip\r\nCache-Control: no-store\r\n\r\n"
            + gz.compress(raw)
            + gz.flush(zlib.Z_SYNC_FLUSH)
        )
        self.streams[woke], self.digests[woke], self.drives[woke] = pending, digests, drive
        eof = asyncio.create_task(reader.read(1))
        eof.add_done_callback(lambda _: woke.set())
        try:
            await writer.drain()
            while True:
                await woke.wait()
                if eof.done():
                    return
                woke.clear()
                data = _redact(json.dumps(pending, default=sorted))
                raw = f"id: {pending['seq']}\ndata: {data}\n\n".encode()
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
        return 404, response(404, json.dumps({"error": "not_found"}).encode(), cache="no-store", headers=NOSNIFF)
    name, ctype = spec
    root = BOARD.resolve()
    file = (root / name).resolve()
    if file.parent != root or not file.is_file():
        return 404, response(404, json.dumps({"error": "not_found"}).encode(), cache="no-store", headers=NOSNIFF)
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
