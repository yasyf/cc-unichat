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
from .model import WEB, Ask, Decision, Effect, Event, Lane, Post, Record, Ruling, Run, State, Subject, Task, Wait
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
    r"(?i:([?&](?:access_token|token|signature|sig|x-amz-signature|x-amz-credential|(?:proxy[-_])?authorization)=)"
    r"[^&\s\"'\\]+)"
    r"|(?:(?<![\w-])|(?<=\\[nrt]))(?:gh[posur]_|github_pat_|sk-|xox[bp]-|xapp-)[A-Za-z0-9_-]{10,}"
)
AUTH_NAMES = frozenset(("authorization", "proxy-authorization", "proxy_authorization"))
AUTH_KV = re.compile(r'(?i)(?P<q>\\"|["\'])\s*(?:proxy[-_])?authorization\s*(?P=q)\s*:\s*')
AUTH_HAR = re.compile(
    r'(?i)[bB]?(?P<q>\\"|["\'])(?:name|key|header)(?P=q)\s*:\s*'
    r'[bB]?(?P<q2>\\"|["\'])\s*(?:proxy[-_])?authorization\s*:?\s*(?P=q2)'
)
AUTH_VAL = re.compile(r'(?i)[bB]?(?P<q>\\"|["\'])value(?P=q)\s*:\s*')
AUTH_PAIR = re.compile(r'(?i)[\[(]\s*[bB]?(?P<q>\\"|["\'])\s*(?:proxy[-_])?authorization\s*(?P=q)\s*,\s*')
AUTH_HDR = re.compile(r"(?i)(?:(?<![\w-])|(?<=\\[nrt]))((?:proxy[-_])?authorization[ \t]*:[ \t]*)")
AUTH_EQ = re.compile(
    r"(?i)(?:(?<![\w-])|(?<=\\[nrt]))((?:proxy[-_])?authorization[ \t]*=[ \t]*)"
    r"""(?:(?P<q>["'])[ \t]*(?:basic|bearer)[ \t]+[^"'\\\r\n]*(?P=q)"""
    r"""|(?:basic|bearer)(?:[ \t]+|%20|\+)[^\s"'\\&,;)]+)"""
)
FOLD = re.compile(r"(?:\r?\n|\\r\\n|\\n|\\r)([ \t]+)(?=\S)")
BARE_SKIP = re.compile(r"(?i)(?:null|none|true|false)(?=$|[\s,}\]])")


def _bs(s: str, pos: int, floor: int = 0) -> int:
    k = pos - 1
    while k >= floor and s[k] == "\\":
        k -= 1
    return pos - 1 - k


def _scan_q(s: str, i: int, q: str) -> tuple[int, bool]:
    j, n, esc = i + len(q), len(s), len(q) - 1
    while j < n:
        if s[j] == q[-1]:
            bs = _bs(s, j, i + len(q))
            if (bs % 2 == 0) if esc == 0 else (bs % 4 == 1):
                return j + 1, True
            if esc == 1 and bs % 2 == 0:
                return j, False
        j += 1
    return n, False


def _val_q(s: str, i: int, q: str) -> tuple[int, str] | None:
    if len(q) == 2:
        return (i, '\\"') if s.startswith('\\"', i) else None
    if i + 1 < len(s) and s[i] in "bB" and s[i + 1] in ('"', "'"):
        return i + 1, s[i + 1]
    return (i, s[i]) if i < len(s) and s[i] in ('"', "'") else None


def _mask_q(s: str, i: int, qi: int, vq: str) -> tuple[int, str]:
    end, closed = _scan_q(s, qi, vq)
    inner = s[qi + len(vq) : end - (len(vq) if closed else 0)]
    return (end, s[i:qi] + (f"{vq}…{vq}" if closed else f"{vq}…")) if inner.strip() else (end, s[i:end])


def _redact_val(s: str, i: int, q: str, bare: bool = False) -> tuple[int, str] | None:
    n = len(s)
    if v := _val_q(s, i, q):
        return _mask_q(s, i, *v)
    if i < n and s[i] in ("[", "("):
        oc, cc, j, depth, parts = s[i], ("]" if s[i] == "[" else ")"), i + 1, 1, [s[i]]
        while j < n and depth > 0:
            if len(q) == 2 and s[j] == '"' and _bs(s, j, i) % 2 == 0:
                break
            if v := _val_q(s, j, q):
                j, rep = _mask_q(s, j, *v)
                parts.append(rep)
                continue
            depth += (s[j] == oc) - (s[j] == cc)
            parts.append(s[j])
            j += 1
        return j, "".join(parts)
    if bare and i < n and s[i] not in "{},]\r\n" and not BARE_SKIP.match(s, i):
        j = next((k for k in range(i, n) if s[k] in ",}\r\n"), n)
        return (j, "…") if s[i:j].strip() else None
    return None


def _patch(s: str, spans: list[tuple[int, int, str]]) -> str:
    out, cur = [], 0
    for a, b, rep in sorted(spans):
        if a >= cur:
            out.extend((s[cur:a], rep))
            cur = b
    return "".join((*out, s[cur:])) if spans else s


def _redact_har(s: str) -> str:
    spans, n = [], len(s)
    for m in AUTH_HAR.finditer(s):
        q = m.group("q")
        if len(q) != len(m.group("q2")):
            continue

        def is_q(p: int, c: str, ql: int = len(q)) -> bool:
            return s[p] == c and (_bs(s, p) % 2 == 0 if ql == 1 else _bs(s, p) % 4 == 1)

        i, depth = m.start() - 1, 0
        while i >= 0:
            ch = s[i]
            if (ch in ('"', "'") if len(q) == 1 else ch == '"') and is_q(i, ch):
                i = next((k for k in range(i - len(q), -1, -1) if is_q(k, ch)), -1) - len(q)
                continue
            if ch == "{" and depth == 0:
                break
            depth += (ch == "}") - (ch == "{")
            i -= 1
        if i < 0:
            continue
        j, depth = i + 1, 1
        while j < n and depth > 0:
            if len(q) == 2 and s[j] == '"' and _bs(s, j, i) % 2 == 0:
                break
            if depth == 1 and (vm := AUTH_VAL.match(s, j)) and len(vm.group("q")) == len(q):
                if res := _redact_val(s, vm.end(), q):
                    spans.append((vm.end(), *res))
                    j = res[0]
                    continue
            if v := _val_q(s, j, q):
                j, _ = _scan_q(s, *v)
                continue
            depth += (s[j] == "{") - (s[j] == "}")
            j += 1
    return _patch(s, spans)


def _quote_stack(prefix: str) -> list[str]:
    stack, i, n = [], 0, len(prefix)
    while i < n:
        ch = prefix[i]
        if ch == "\\":
            if i + 1 < n and prefix[i + 1] == '"' and '"' in stack:
                stack.pop() if stack[-1] == '\\"' else stack.append('\\"')
            i += 2
            continue
        if ch == '"':
            if '"' in stack:
                del stack[stack.index('"') :]
            elif not stack or stack[-1] != "'":
                stack.append('"')
        elif ch == "'":
            if stack and stack[-1] == "'":
                stack.pop()
            elif (not stack or stack[-1] == '"') and not (
                0 < i < n - 1 and prefix[i - 1].isalnum() and prefix[i + 1].isalnum()
            ):
                stack.append("'")
        i += 1
    return stack


def _redact_headers(s: str) -> str:
    spans, n = [], len(s)
    for m in AUTH_HDR.finditer(s):
        ls = max(s.rfind("\n", 0, m.start()), s.rfind("\r", 0, m.start())) + 1
        vis = max((ls, *(p + 2 for sep in ("\\n", "\\r") if (p := s.rfind(sep, ls, m.start())) >= 0)))
        indent = len(s[vis : m.start()]) - len(s[vis : m.start()].lstrip(" \t"))
        stack = _quote_stack(s[ls : m.start()])
        delim, stops, j = (stack[-1] if stack else None), {d[-1] for d in stack}, m.end()
        if delim is None and j < n and s[j] == "[":
            k = next((p for p in range(j + 1, n) if s[p] in "]\r\n"), n)
            if k < n and s[k] == "]" and s[j + 1 : k].strip():
                spans.append((j + 1, k, "…"))
                continue
        if delim is None and j < n and s[j] in ('"', "'"):
            end, rep = _mask_q(s, j, j, s[j])
            after = s[end:].lstrip(" \t")
            if not after or after[0] in ",}])\r\n":
                spans.append((j, end, rep))
                continue
        while j < n:
            if s[j] in "\r\n" or (s[j : j + 2] in ("\\r", "\\n") and _bs(s, j, ls) % 2 == 0):
                if (fm := FOLD.match(s, j)) and len(fm.group(1)) > indent:
                    j = fm.end()
                    continue
                break
            if s[j] == "\\":
                if delim == '\\"' and j + 1 < n and s[j + 1] == '"' and _bs(s, j + 1, ls) % 4 == 1:
                    break
                j += 2
                continue
            if s[j] in stops:
                break
            j += 1
        if s[m.end() : j].strip():
            spans.append((m.end(), j, "…"))
    return _patch(s, spans)


def redact(text: str) -> str:
    """Mask query secrets, API tokens, and authorization header values in displayed text."""
    text = SECRET.sub(r"\1…", text)
    if "authorization" not in text.lower():
        return text
    kvs = [(m.end(), *r) for m in AUTH_KV.finditer(text) if (r := _redact_val(text, m.end(), m.group("q"), True))]
    text = _redact_har(_patch(text, kvs))
    pairs = [
        (m.end(), *r)
        for m in AUTH_PAIR.finditer(text)
        if (r := _redact_val(text, m.end(), m.group("q"))) is not None
        and (
            not (tail := text[r[0] :].lstrip(" \t\r\n"))
            or tail[0] in "])"
            or (len(m.group("q")) == 2 and tail[0] == '"')
        )
    ]
    text = _redact_headers(_patch(text, pairs))
    return AUTH_EQ.sub(lambda m: f"{m.group(1)}{m.group('q') or ''}…{m.group('q') or ''}", text)


def scrub(value: Any) -> Any:
    if isinstance(value, str):
        return redact(value)
    if isinstance(value, Mapping):
        har = any(
            isinstance(k, str)
            and k.lower() in ("name", "key", "header")
            and isinstance(v, str)
            and v.strip().lower() in AUTH_NAMES
            for k, v in value.items()
        )
        return {
            k: (["…" if x else x for x in v] if isinstance(v, list | tuple) else ("…" if v else v))
            if isinstance(k, str) and ((har and k.lower() == "value") or k.lower() in AUTH_NAMES)
            else scrub(v)
            for k, v in value.items()
        }
    if isinstance(value, set | frozenset):
        return [scrub(x) for x in sorted(value)]
    return [scrub(x) for x in value] if isinstance(value, list | tuple) else value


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
    row["result"] = redact(row["result"]) if isinstance(row["result"], str) else row["result"]
    prog = redact(r.progress) if r.open and isinstance(r.progress, str) else None
    row |= {"produced": made.get(r.id, []), "model": spend.model_of(r), "lane": r.lane or spend.lane_of(state, r.id)}
    row |= {"label": pages.role_name(r.role), "progress": prog, "has_steps": bool(r.stream)}
    own = run_title(state, r)
    row |= {"summary": own or extra.get("task_title") or ftitle, "tokens": dict(r.tokens), "live": st == "working"}
    reason = redact(why_r) if isinstance(why_r, str) else why_r
    return row | extra | {"held": h, "status": st, "reason": reason, "ask": aid, "for_title": ftitle}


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


def project(state: State, at: float) -> dict[str, Any]:
    """Everything the dashboard draws at time `at`, as one JSON value: a pure function of the daemon's state."""
    held, asks = holders(state), list(state.live(Ask))
    asked, live_changes = {a.id for a in asks}, list(state.live(Change))
    all_tasks = list(state.of(Task))
    tasks = [t for t in all_tasks if t.open or t.ask in asked]
    kept_all, absorbed = pages.units(state, [t.id for t in all_tasks])
    kept = set(kept_all)
    by_lane = pages.grouped((state[i] for i in kept_all), lambda t: t.lane)
    lane_counts = {lid: pages.task_counts(state, (t.id for t in ts)) for lid, ts in by_lane.items()}
    all_posts = pages.posts_by(state)
    decisions = [
        d
        for d in state.of(Decision)
        if (d.open or d.ask in asked or undo_until(state, d.id) is not None) and not pages.rejected(state, d, all_posts)
    ]
    posts_by, since_by, docs = defaultdict(list), {}, [d.doc for d in decisions]
    for p in state.of(Post):
        if p.about in asked:
            docs.append(p.doc)
            if p.ref:
                posts_by[p.about].append({"id": p.id, "doc": p.doc, "at": p.at})
        since_by[p.about] = min(p.at, since_by.get(p.about, p.at))
    targets = {t for doc in docs for t, _ in REF.findall(json.dumps(doc))}
    names = lane_names(state)
    lane_asks = pages.grouped(state.of(Ask), lambda a: a.lane)
    by_proj: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    active, asks_by_lane, busy_decs = {}, defaultdict(list), set()
    for a in asks:
        by_proj[project_name(state, a, names)][a.lane or ""].append(a.id)
        if a.lane:
            active[a.lane] = min(s := seq(a.id), active.get(a.lane, s))
        for lid in {lid for lid in (a.lane, *a.priorities) if lid}:
            asks_by_lane[lid].append(a.id)
        if a.about and a.wait and a.wait.until:
            busy_decs.add(a.about)
    staff = [r for r in state.of(Run) if r.role != "judge"]
    ran = pages.grouped(staff, lambda r: r.lane or spend.lane_of(state, r.id))
    run_at = {lid: max(r.finished or r.started or 0.0 for r in rs) for lid, rs in ran.items()}
    queue = sorted(
        (item(state, d, held, d.id in busy_decs, since_by.get(d.id), names) for d in decisions if d.open),
        key=lambda i: (i["answering"], i["rank"], -i["blocks"], i["since"] or 0.0, i["id"]),
    )
    cost, zone = spend.summary(state, at), spend.budget(state).zone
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
    runs_by, made_by = pages.grouped(staff, lambda r: r.about), pages.produced(state)
    keep = {r.id for r in spend.spent(state, at, zone) if r.role != "judge"} | {
        r.id for t in tasks for r in runs_by[t.id]
    }
    runs = [run_row(state, r, names, made_by) for r in staff if r.open or r.id in keep]
    decs, chgs = sum(i["kind"] == "decision" for i in queue), sum(i["kind"] == "change" for i in queue)
    out: dict[str, Any] = {"nav": [{"id": id, "label": label, "href": f"#/{id}"} for id, label in NAV], "keys": KEYS}
    out["band"] = {"decisions": decs, "changes": chgs, "incidents": [a.id for a in asks if rank(state, a) == 0]}
    out |= {"queue": queue, "projects": projs, "priorities": [x for x in lanes if x["rank"] < 2], "lanes": lanes}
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
    out |= {"cost": cost, "listed": pages.listed(state, at, all_posts)}
    out["zone"] = zone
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
            st = "done" if outcome in pages.OK else "stopped" if outcome == "stopped" else "failed"
            res = data.get("result") or (run_sub.result if run_sub else None)
            about = state.subjects.get(run_sub.about) if state and run_sub else None
            task = pages.heading(about.title, about.brief) if isinstance(about, Task) else None
            done = run_title(state, run_sub) or task or for_title or "Turn completed"
            paid = run_sub.dollars if run_sub else data.get("dollars", 0.0)
            body = res.strip() if st != "done" and isinstance(res, str) else ""
            tail = body.removeprefix(f"{outcome}: ")[-2000:] if "\n" in body else ""
            reason = None if st == "done" else redact(f"{outcome}: {tail}" if tail else pages.failure(outcome, res))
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


class Web:
    """The web channel: serves the dashboard from the daemon's own loop and pushes each change over one SSE stream."""

    def __init__(self, daemon: Daemon, owner: str | None = None) -> None:
        self.daemon, self.owner = daemon, owner
        self.shown: dict[str, Any] = {}
        self.token = webhook.secret(daemon.log.path.parent, "web-token").decode()
        self.streams: dict[asyncio.Event, dict[str, Any]] = {}
        self.digests: dict[asyncio.Event, list[dict[str, Any]]] = {}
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
        if not self.streams or (shown := fingerprints(view := project(after, self.daemon.now()))) == self.shown:
            return
        self.shown, m = shown, moment(event, after, lane_names(after))
        was = before.subjects.get(m["subject"]) if m and m["kind"] in ("merged", "run.ended") else None
        told, said = news(before, after), [m] if m and not (isinstance(was, Change | Run) and not was.open) else []
        for woke, p in self.streams.items():
            sent = self.digests[woke]
            delta = diff_view(sent[0], shown, view)
            p |= {"seq": after.seq, "view": delta, "news": [*p.get("news", []), *told][-PAGE:]}
            p["moments"] = [*p.get("moments", []), *said][-PAGE:]
            sent[1] = shown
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
        self.shown = fingerprints(view := project(self.daemon.state, self.daemon.now()))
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
            api = path.startswith("/api/item/") or (path.startswith("/api/run/") and path.endswith("/steps"))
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
            elif method == "GET" and api:
                s, out = self.daemon.state, {"error": FORBIDDEN}
                if signed and path.startswith("/api/run/"):
                    r = s.subjects.get(unquote(path[9:-6]))
                    p = Path(r.stream) if isinstance(r, Run) and r.stream else None
                    after = int(target.partition("after=")[2].split("&")[0] or 0)
                    out = steps(p, after) if p and p.is_file() else None
                elif signed:
                    out = item_row(s, unquote(path[10:]), self.daemon.now(), self.daemon.log)
                body = json.dumps(scrub(out), default=sorted).encode() if out else b""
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
        digests = [self.shown, self.shown]
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
            b"Content-Encoding: gzip\r\nCache-Control: no-store\r\n\r\n"
            + gz.compress(raw)
            + gz.flush(zlib.Z_SYNC_FLUSH)
        )
        self.streams[woke], self.digests[woke] = pending, digests
        try:
            await writer.drain()
            while True:
                await woke.wait()
                woke.clear()
                raw = f"id: {pending['seq']}\ndata: {json.dumps(pending, default=sorted)}\n\n".encode()
                pending.clear()
                digests[0] = digests[1]
                writer.write(gz.compress(raw) + gz.flush(zlib.Z_SYNC_FLUSH))
                await writer.drain()
        finally:
            self.streams.pop(woke)
            self.digests.pop(woke)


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
