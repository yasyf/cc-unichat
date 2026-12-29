from __future__ import annotations

import contextlib
import functools
import importlib.util
import json
import re
import shutil
import subprocess
import tempfile
import tomllib
from collections import Counter, defaultdict, namedtuple
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import anyio
from jsonschema import Draft202012Validator
from jsonschema.exceptions import best_match

from . import context, doc, model, prcard, reduce
from .changes import APPROVE, HOLD, Approval, Change
from .doc import CTRL, MANUAL, REF, clean_title, usable_title
from .effects import HOME
from .hosts import JOB, META, PROFILES, blocked_by, blockers, capped, failed_ancestor, local, reachable, running, seq
from .model import Ask, Decision, Effect, Event, Hold, Lane, Post, Record, Run, State, Subject, Task, Wait
from .picture import MODULES, SITE
from .reduce import BEFORE, HANDLERS, MAIN, RULES, Result, addressed, live_by, on, publish, redraw, undo_until, unheard
from .spend import BUDGET, Raise, answered_card, clock, lane_of, summary

COST, DASHBOARD, OK = "cost", "http://127.0.0.1:41330/", ("ok", "handoff", "due", "forwarded", "answered")
BOUND = set("cards live progress tasks waits approve stack staging path change cost metrics custom".split())
KINDS = json.loads((SITE / "kinds.schema.json").read_text())
STOP = frozenset("a an and for from in of on the to with".split())
ROLES = {"owner": "Coordinator", "builder": "Builder", "implement": "Implementer", "side": "Side chat"}
ROLES |= {"rote": "Worker", "operator": "Operator", "judge": "Triage"}
UNITS = {"Length": "character", "Items": "item", "Properties": "field"}
RUN_TITLE_WORDS = model.RUN_TITLE_WORDS
IDLE_GRACE = reduce.RUN_LEASE
OPEN_REC, DONE_REC = model.OPEN_REC, model.DONE_REC
AskSummary = namedtuple("AskSummary", "status reason has_work controls on progress")


def bound(block: Mapping[str, Any]) -> bool:
    if not (isinstance(kind := block.get("kind"), str) and kind in BOUND):
        return False
    rows = bool(block.get("scope") or block.get("items"))
    if kind == "tasks":
        return rows or not block.get("tasks")
    if kind in ("progress", "path") and isinstance(steps := block.get("steps"), list | tuple):
        return rows or any(isinstance(s, Mapping) and (s.get("items") or s.get("orders")) for s in steps)
    return kind != "change" or bool(block.get("change") or block.get("scope"))


@dataclass(frozen=True, kw_only=True)
class Idle(Subject):
    target: str
    lane: str
    reported: bool = False
    notified: bool = False

    def edges(self) -> set[tuple[str, str]]:
        return {("idle", ""), ("lane_idle", self.lane)}


@dataclass(frozen=True, kw_only=True)
class Page(Subject):
    about: str
    lane: str | None
    title: str
    at: float
    blocks: tuple[Mapping[str, Any], ...] = ()
    post: str | None = None
    head: Mapping[str, Any] | None = None
    edit: int = 0

    @property
    def doc(self) -> dict[str, Any]:
        return {"title": self.title} | (self.head or {}) | {"blocks": list(self.blocks)}

    def edges(self) -> set[tuple[str, str]]:
        return {("page_about", self.about)}


def role_name(name: str) -> str:
    return ROLES.get(name, name.capitalize())


def short(text: str, limit: int = 96, title: bool = False) -> str:
    body = CTRL.sub("", REF.sub(r"\2", text))
    if not (first := next((line.strip() for line in body.splitlines() if line.strip()), "")):
        return ""
    raw = re.sub(r"^[#*\-\s]+", "", " ".join(re.sub(r"\*\*([^*]+)\*\*", r"\1", first).split()))
    head = re.split(r"(?<![.\s][A-Za-z])[.!?]\s+", raw, maxsplit=1)[0].rstrip(".")
    if len(head) > limit and " (" in head[:limit] and head[:limit].count("(") > head[:limit].count(")"):
        head = head[: head[:limit].rfind(" (")].rstrip(" ,;:-—") or head
    if len(head) > limit:
        head = f"{head[:limit].rsplit(' ', 1)[0].rstrip(' ,;:-—(') or head[:limit]}…"
    return head[:1].upper() + head[1:] if title and head else head


def heading(title: str | None, fallback: str, limit: int = 96, source: str | None = None) -> str:
    clean = clean_title(title)
    return clean if usable_title(clean, fallback if source is None else source) else short(fallback, limit, True)


def run_titled(run: Run) -> bool:
    return run.outcome == "ok" and len((run.result or "").split()) >= RUN_TITLE_WORDS


def card_title(state: State, card: Decision, limit: int = 96) -> str:
    if isinstance(card, Approval) and isinstance(ch := state.subjects.get(card.change), Change) and ch.title:
        return heading(ch.title, ch.title, limit)
    if head := card.doc.get("title") or card.title:
        return heading(head, head, limit)
    text = next((t for b in card.doc.get("blocks", ()) if (t := b.get("text") or b.get("happened") or "").strip()), "")
    return short(text, limit, True) if text else ""


def option_labels(card: Decision) -> list[str]:
    return [o["label"] for b in card.doc.get("blocks", ()) for o in b.get("options", ())]


def answer_label(card: Decision, answer: str | None = None) -> str:
    if (raw := card.answer if answer is None else answer) is None:
        return "answered"
    key = raw.strip().casefold()
    if matched := next((o for o in option_labels(card) if o.casefold() == key), None):
        return matched
    if card.picked and (answer is None or (card.answer is not None and key == card.answer.strip().casefold())):
        return ", ".join(card.picked)
    return "answered"


def ask_heading(state: State, ask: Ask, limit: int = 96) -> str:
    if (card := answered_card(state, ask)) is not None:
        if head := card_title(state, card, limit):
            return head
        if isinstance(parent := state.subjects.get(card.ask or ask.parent or ""), Ask) and parent.id != ask.id:
            return ask_heading(state, parent, limit)
        return card.id
    return ask.title if ask.title_digest == MANUAL else heading(ask.title, ask.words, limit)


def lane_name(state: State, lane_id: str, one_ask: bool = False) -> str:
    if one_ask:
        asks = [a for a in state.of(Ask) if a.lane == lane_id]
        real = [a for a in asks if answered_card(state, a) is None] or asks
        if len(live := [a for a in real if a.open] or real) == 1:
            return ask_heading(state, live[0], 72)
    if lane_id in (MAIN, META):
        return "Your asks" if lane_id == MAIN else "System improvements"
    asks = [a for a in state.of(Ask) if a.lane == lane_id or lane_id in a.priorities]
    named = next((a.project for a in asks if a.project and not a.project.startswith("lane-")), None)
    lane = state.subjects.get(lane_id)
    if named and isinstance(lane, Lane) and lane.rank >= 2:
        return named
    if isinstance(lane, Lane) and lane.context:
        return context.project_of(lane.context)
    if isinstance(origin := state.subjects.get(lane_id.removeprefix("lane-")), Ask):
        return ask_heading(state, origin, 60)
    fallback = short(lane_id.removeprefix("lane-").replace("-", " "), 60, True)
    real = [a for a in asks if answered_card(state, a) is None] or asks
    return ask_heading(state, real[0], 60) if real else fallback


def failure(outcome: str | None, result: str | None = None) -> str:
    text = short((result or "").removeprefix(f"{outcome}: "), 120)
    return text if outcome == "stopped" else f"{outcome}: {text}" if text else outcome or "failed"


def held_on(state: State, ids: Iterable[str], at: float = 0.0) -> str | None:
    if not (h := next((s for i in ids if isinstance(s := state.subjects.get(i), Hold) and s.open), None)):
        return None
    if (due := h.wait.deadline) is None:
        return h.why
    same = not at or clock(state, due, "%Y-%m-%d") == clock(state, at, "%Y-%m-%d")
    return f"{h.why}, frees {clock(state, due, '%-I:%M %p %Z' if same else '%b %-d %-I:%M %p %Z')}"


def run_status(state: State, run: Run) -> tuple[str, str | None, str | None]:
    held, ids = None, (run.wait.until if run.open and run.held is not None and run.wait else frozenset())
    if run.open and run.held is not None:
        on = [r for id in ids if isinstance(r := state.subjects.get(id), Run)]
        loc = (
            local(run)
            and on
            and all(local(r) for r in on)
            and (len(on) >= PROFILES["hosts"]["local"] or not capped(run.role))
        )
        slot = "a local" if loc else "a job" if run.role == JOB else "an agent"
        held = held_on(state, ids) or ("Spend ceiling reached" if BUDGET in ids else f"Waiting for {slot} slot")
    end = "done" if run.outcome in OK else "stopped" if run.outcome in ("stopped", "held") else "failed"
    st = "held" if held else "working" if run.open else end
    return st, held, held or (failure(run.outcome, run.result) or None if st in ("failed", "stopped") else None)


def grouped(items: Iterable[Any], key: Any) -> dict[Any, list[Any]]:
    out: dict[Any, list[Any]] = defaultdict(list)
    for x in items:
        if (k := key(x)) is not None:
            out[k].append(x)
    return out


def runs_by(state: State) -> dict[str, list[Run]]:
    return grouped((r for r in state.of(Run) if r.role != "judge"), lambda r: r.about)


def produced(state: State) -> dict[str, list[dict[str, Any]]]:
    """What each run made, keyed by run id: its context records and the pull requests it reported."""
    out: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for x in (x for x in [*state.of(Record), *state.of(Change)] if x.run):
        u = f"https://github.com/{x.repo}/blob/{x.commit}/{x.path}" if isinstance(x, Record) and x.commit else None
        r = {"kind": "pr", "url": x.url} if isinstance(x, Change) else {"kind": x.kind, "path": x.path}
        head = short(x.title, 96) if x.title else x.id
        out[x.run].append(r | {"title": head, "href": f"#/item/{x.id}"} | ({"url": u} if u else {}))
    return out


def units(state: State, ids: Sequence[str]) -> tuple[list[str], dict[str, list[dict[str, Any]]]]:
    tasks = sorted((state[i] for i in ids if isinstance(state.subjects.get(i), Task)), key=lambda t: seq(t.id))
    absorbed, skip, runs = {}, {t.id for t in tasks if not t.open and t.outcome == "due"}, None
    for group in grouped((t for t in tasks if t.id not in skip), lambda t: t.ask).values():
        if not any(not t.open and t.outcome not in (*OK, "stopped") for t in group):
            continue
        bags = {t.id: set(re.findall(r"[a-z0-9]{3,}", short(t.brief).lower())) - STOP for t in group}
        for idx, t in enumerate(group):
            if t.open or t.outcome in (*OK, "stopped"):
                continue
            for nxt in group[idx + 1 :]:
                same = bool((a := bags[t.id]) and (b := bags[nxt.id]) and len(a & b) / min(len(a), len(b)) >= 0.4)
                if t.group and t.group == nxt.group or same or t.outcome == "unstarted" and idx == len(group) - 2:
                    if runs is None:
                        runs = {r.about: r for r in state.of(Run) if r.role != "judge"}
                    last = runs.get(t.id)
                    why = failure(t.outcome, last.result if last else None)
                    row = {"id": t.id, "role": role_name(last.role if last else t.role), "status": "failed"}
                    skip.add(t.id)
                    absorbed.setdefault(nxt.id, []).extend([*absorbed.pop(t.id, ()), row | {"reason": why}])
                    break
    return [id for id in ids if id not in skip], absorbed


def due_at(state: State, task: Task, at: float = 0.0) -> str | None:
    if not (task.open and (due := task.wait.deadline) is not None and not task.wait.until):
        return None
    same = not at or clock(state, due, "%Y-%m-%d") == clock(state, at, "%Y-%m-%d")
    return f"looks again {clock(state, due, 'at %-I:%M %p' if same else '%b %-d at %-I:%M %p')}"


def ask_summaries(
    state: State,
    by: Mapping[str, Sequence[Run]] | None = None,
    at: float = 0.0,
    posts: Mapping[str, Sequence[Post]] | None = None,
    *,
    asks: Iterable[str] | None = None,
) -> dict[str, AskSummary]:
    kids, heard = live_by(state) if asks is None else live_by(state, asks)
    out, meta = {}, {}
    for aid, own in kids.items():
        own = [s for s in own if not (isinstance(s, Decision) and rejected(state, s, posts))]
        ask, sub = state[aid], [(out[s.id], meta[s.id]) for s in own if isinstance(s, Ask)]
        open_c = {s.id: (s.change if isinstance(s, Approval) else s.id,) for s in own if isinstance(s, Decision)}
        open_c |= {
            s.id: tuple(s.id if c == s.approval else c for c in (s.approval, s.bypass) if c and state[c].open)
            for s in own
            if isinstance(s, Change)
        }
        ctrls = tuple(dict.fromkeys(c for v in (*open_c.values(), *(k.controls for k, _ in sub)) for c in v))
        due = {s.id: (s.wait.deadline, d) for s in own if isinstance(s, Task) and (d := due_at(state, s, at))}
        tm = min((*(m[0] for _, m in sub if m[0]), *due.values()), default=None)
        work = [s for s in own if not isinstance(s, Ask) and s.id not in due and not open_c.get(s.id)]
        non_tm = bool(work) or ask.wait.deadline is not None or any(m[1] for _, m in sub)
        rs = [
            r
            for s in work
            for r in (
                [s]
                if isinstance(s, Run)
                else by.get(s.id, ())
                if by is not None
                else (state[rid] for rid in sorted(state.linked("run_about", s.id), key=state.subjects.ordinal))
            )
            if r.open
        ]
        dh = [run_status(state, r)[1] or "" for r in rs]
        th = [h for s in work if isinstance(s, Task) and (h := held_on(state, s.wait.until, at))]
        hs = [h for h in (*(m[2] for _, m in sub), *dh, *th) if h is not None]
        held = (hs[-1] if all(hs) else "") if hs else None
        ps = [(r.wait.deadline or r.started or 0, seq(r.id), p) for r, h in zip(rs, dh) if not h and (p := r.progress)]
        prog, has_work = max([*(m[3] for _, m in sub if m[3]), *ps], default=None), non_tm or tm is not None
        on_own = (
            s.change if isinstance(s, Approval) else s.id
            for s in own
            if not isinstance(s, Ask) or out[s.id].controls or out[s.id].has_work
        )
        st, why = (
            ("waiting on you", None)
            if ctrls
            else (("unanswered" if unheard(state, ask, heard) else "idle"), None)
            if not has_work
            else (tm[1], None)
            if not non_tm and tm
            else ("held", held)
            if held
            else ("working", None)
        )
        out[aid] = AskSummary(st, why, has_work, ctrls, tuple(sorted({*on_own, *ctrls})), prog[2] if prog else None)
        meta[aid] = (tm, non_tm, held, prog)
    return out


def ask_status(ask: Ask, summaries: Mapping[str, AskSummary]) -> tuple[str, str | None]:
    if ask.open:
        return summaries[ask.id].status, summaries[ask.id].reason
    return ("stopped", ask.stopped) if ask.stopped is not None else ("done", None)


def task_counts(state: State, kept: Iterable[str]) -> dict[str, int]:
    tasks = (t for i in kept if isinstance(t := state.subjects.get(i), Task))
    c = Counter("working" if t.open else task_info(state, t, ())[0] for t in tasks)
    counts = {k: c[k] for k in ("done", "failed", "working")}
    return counts | {"stopped": c["stopped"], "total": sum(counts.values())}


def task_info(
    state: State, task: Task, runs: Sequence[Run], prior: Sequence[dict[str, Any]] = (), at: float = 0.0
) -> tuple[Any, ...]:
    live, attempts, fine = [r for r in runs if r.open], list(prior), (*OK, "stopped", "held")
    if task.open or task.outcome in fine:
        attempts += [
            {"id": r.id, "role": role_name(r.role), "status": "failed", "reason": failure(r.outcome, r.result)}
            for r in runs
            if not r.open and r.outcome not in fine
        ]
    progress = next((r.progress for r in reversed(runs) if r.progress), None) if task.open else None
    if not task.open:
        if task.outcome not in fine and isinstance(ask := state.subjects.get(task.ask), Ask) and not ask.open:
            return "stopped", "Superseded by later work", None, attempts
        said = "done" if task.outcome in OK else "stopped" if task.outcome == "stopped" else "failed"
        reason = task.why or (runs[-1].result if runs else None)
        return said, None if said == "done" else failure(task.outcome, reason), None, attempts
    if due := due_at(state, task, at):
        return due, None, None, attempts
    held = run_status(state, live[-1])[1] if live and all(r.held is not None for r in live) else None
    held = held_on(state, task.wait.until, at) or held
    if others := slotless(state, task):
        held = f"Waiting for {'a job' if task.role == JOB else 'an agent'} slot, all {len(others)} in use"
    if not live and (blk := blocked_by(state, task)):
        parts = [f"{id} ({st})" if st not in ("running", "queued") else id for id, st in blk.items()]
        held = f"Blocked by {', '.join(parts)}"
    return ("held" if held else "working"), held, progress, attempts


def slotless(state: State, task: Task) -> list[Run]:
    ids = task.wait.until if task.wait else ()
    if not ids or any(not isinstance(r := state.subjects.get(id), Run) or r.about == task.id for id in ids):
        return []
    held = running(state, task)[0]
    return [state[id] for id in held] if ids == set(held) else []


def installed() -> bool:
    pinned = json.loads((SITE / "package.json").read_text())["dependencies"]["cc-ui"].rpartition("#v")[2]
    return (got := MODULES / "cc-ui/package.json").is_file() and json.loads(got.read_text())["version"] == pinned


async def install() -> None:
    """Install cc-ui into ccu's state dir, where a package reinstall never reaches, at site/package.json's pin."""
    if installed():
        return
    MODULES.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".install-", dir=MODULES.parent) as stage:
        root = Path(stage)
        for name in ("package.json", "bun.lock"):
            shutil.copy2(SITE / name, root / name)
        await anyio.run_process(["bun", "install", "--frozen-lockfile"], cwd=root, stdout=subprocess.DEVNULL)
        if installed():
            return
        with contextlib.suppress(FileNotFoundError):
            MODULES.rename(root / "old")
        try:
            (root / "node_modules").rename(MODULES)
        except OSError:
            if not installed():
                raise
        schema_for.cache_clear()


@functools.cache
def schema_for(path: Path) -> Draft202012Validator:
    ui, mine = json.loads(path.read_text()), KINDS["$defs"]
    base, drop = {"type": "object", "additionalProperties": False} | mine["base"], {"$ref", "unevaluatedProperties"}
    own = {
        k: base | {f: v for f, v in b.items() if f not in drop} | {"properties": base["properties"] | b["properties"]}
        for k, b in mine.items()
        if b.get("$ref") == "#/$defs/base"
    }
    kinds = {b["properties"]["kind"]["const"]: b for b in ui["$defs"]["block"]["oneOf"]} | own
    kinds["options"]["properties"]["reason"] = {"type": "string", "minLength": 1}
    then = [{"if": {"properties": {"kind": {"const": k}}}, "then": b} for k, b in kinds.items()]
    block = {"type": "object", "required": ["kind"], "properties": {"kind": {"enum": sorted(kinds)}}, "allOf": then}
    return Draft202012Validator(ui | {"$defs": ui["$defs"] | mine | own | {"block": block}})


@functools.cache
def _decision_lint() -> Any:
    path = Path(__file__).with_name("plugin") / "skills/authoring-decisions/lint.py"
    spec = importlib.util.spec_from_file_location("_decision_lint", path)
    assert spec and spec.loader
    spec.loader.exec_module(mod := importlib.util.module_from_spec(spec))
    return mod


def decision_numbers(raw: Mapping[str, Any]) -> list[dict[str, Any]] | None:
    if not (mod := _decision_lint()).is_decision_applet(raw):
        return None
    entries, problems = mod.number_audit(raw)
    if problems:
        raise doc.DocError("; ".join(problems))
    return entries


def check(raw: Mapping[str, Any]) -> None:
    """Refuse a page document that neither cc-ui nor this drive's own kinds can draw, naming the first problem."""
    if not (isinstance(raw, Mapping) and isinstance(raw.get("title"), str) and raw["title"].strip()):
        raise doc.DocError('a page is {"title": ..., "blocks": [...]} with at least one block')
    doc.check_options(raw)
    if not installed():
        raise doc.DocError("cc-ui is not installed yet")
    if error := best_match(schema_for(MODULES / "cc-ui/dist/page.schema.json").iter_errors(raw)):
        msg, val, kind = error.message, error.validator_value, error.validator
        if kind == "additionalProperties":
            extra = sorted(error.instance.keys() - error.schema["properties"].keys())
            msg = f"unexpected field {extra[0]!r}; takes {sorted(error.schema['properties'])}"
        elif kind in ("anyOf", "oneOf") and "is not valid under any" in msg:
            if all(isinstance(s, dict) and list(s) == ["required"] for s in val):
                msg = f"needs one of {[', '.join(s['required']) for s in val]}"
        elif kind[:3] in ("max", "min") and (u := UNITS.get(kind[3:])):
            n, cmp = len(error.instance), "exceeds max" if kind.startswith("max") else "is below min"
            msg = f"{n} {u}{'' if n == 1 else 's'} {cmp} {val} {u}{'' if val == 1 else 's'}"
        raise doc.DocError(f"page{''.join(f'[{p!r}]' for p in error.absolute_path)}: {msg}")
    ids = [b["id"] for b in raw["blocks"] if "id" in b]
    if dup := next((id for i, id in enumerate(ids) if id in ids[:i]), None):
        raise doc.DocError(f"duplicate block id {dup!r}")
    decision_numbers(raw)


def url(id: str) -> str:
    base = tomllib.loads(c.read_text()).get("web", {}).get("url") if (c := HOME / "config.toml").exists() else None
    return f"{base or DASHBOARD}#/page/{id}"


def link(state: State, event: Event, page: Page, id: str | None = None) -> Post:
    words = {"blocks": [{"kind": "text", "text": f"{{{page.id}|{page.title}}}"}]}
    return addressed(state, replace(event, at=page.at), id or f"post-{event.seq}", page.id, words)


@on("page")
def made(state: State, event: Event) -> Result:
    data, about = event.data, state[event.subject].id
    canon = isinstance(state[about], Decision) and f"page-{about}" in state.subjects
    id = data.get("page") or (f"page-{about}" if canon else f"page-{event.seq}")
    old, head = state.subjects.get(id), {k: data[k] for k in ("summary", "glance") if data.get(k)} or None
    about = old.about if about == id and isinstance(old, Page) else about
    page = Page(id=id, wait=None, about=about, lane=lane_of(state, about), title=data["title"], at=event.at, head=head)
    page = replace(page, blocks=tuple(data["blocks"]), post=old.post if isinstance(old, Page) else None, edit=event.seq)
    state, fresh = state.put(page), not isinstance(old, Page) or not (data.get("page") or old.blocks)
    state, effects = publish(state, event, link(state, event, page)) if fresh else redraw(state, event, id)
    return state, [*effects, Effect("judge", {"question": "advice", "about": id})]


core = {k: HANDLERS[k] for k in ("decide", "judge:route", "lane.configured", "post.rewritten")}
NO_PAGE = (
    "names no page: --page revises a page that exists or draws page-<lane> for a lane; leave it off to draw a new"
    " page, and ccu decide draws a decision's page"
)
RULES["page"] = lambda s, _, d: (
    f"{id} {NO_PAGE}"
    if (id := d.get("page"))
    and not (isinstance(s.get(id), Page) or id[:5] == "page-" and isinstance(s.get(id[5:]), Lane))
    else "; ".join(_decision_lint().number_audit(d)[1]) or None
)


@on("post.rewritten")
def rewritten(state: State, event: Event) -> Result:
    if not isinstance(p := state.subjects.get(event.subject), Page):
        return core["post.rewritten"](state, event)
    n, w = event.data.get("doc"), event.data.get("was")
    if "edit" in event.data and (type(e := event.data["edit"]) is not int or not p.edit or e != p.edit):
        return state, []
    if p.doc != w or not (isinstance(n, Mapping) and set(n) == set(w) and isinstance(bs := n["blocks"], list | tuple)):
        return state, []
    kept = [b for b in p.blocks if bound(b)]
    kinds = [b["kind"] if isinstance(b, Mapping) and bound(b) else None for b in bs]
    if [k for k in kinds if k] != [b["kind"] for b in kept]:
        return state, []
    it = iter(kept)
    with contextlib.suppress(doc.DocError):
        if (n := dict(n) | {"blocks": [next(it) if k else b for b, k in zip(bs, kinds)]}) != w and check(n) is None:
            h = {k: n[k] for k in ("summary", "glance") if n.get(k)} or None
            updated = replace(p, title=n["title"], blocks=tuple(n["blocks"]), head=h, edit=event.seq)
            return redraw(state.put(updated), event, p.id)
    return state, []


@on("lane.configured")
def configured(state: State, event: Event) -> Result:
    state, effects = core["lane.configured"](state, event)
    lane = state[event.subject]
    if not lane.context or f"page-{lane.id}" in state.subjects:
        return state, effects
    title = context.project_of(lane.context)
    page = Page(id=f"page-{lane.id}", wait=None, about=lane.id, lane=lane.id, title=title, at=event.at)
    return state.put(page), effects


@on("decide")
def decide(state: State, event: Event) -> Result:
    dec_id = event.data.get("correct") or event.data.get("replaces") or f"dec-{event.seq}"
    state, effects = core["decide"](state, event)
    id, title = f"page-{dec_id}", state[dec_id].doc.get("title", "")
    if isinstance(old := state.subjects.get(id), Page):
        return state.put(replace(old, title=title)), effects
    return state.put(Page(id=id, wait=None, about=dec_id, lane=state[dec_id].lane, title=title, at=event.at)), effects


@on("judge:route")
def routed(state: State, event: Event) -> Result:
    lane, fresh = event.data["lane"], state[event.subject].lane is None
    state, effects = core["judge:route"](state, event)
    if not fresh or lane not in state.subjects or f"page-{lane}" in state.subjects:
        return state, effects
    ask = state[event.subject]
    title = ask_heading(state, ask, 72) if answered_card(state, ask) else prcard.titled(ask.words)
    page = Page(id=f"page-{lane}", wait=None, about=lane, lane=lane, title=title, at=event.at, post=f"post-{event.seq}")
    return state.put(page), effects


BEFORE.append(
    lambda s, e, i: (
        publish(s, replace(e, at=p.at), link(s, e, p, i))[0]
        if (p := next((p for p in s.of(Page) if p.post == i), None)) and (not p.lane or p.lane in s.subjects)
        else s
    )
)


def shown(
    state: State,
    id: str,
    by: Mapping[str, Sequence[Run]],
    summaries: Mapping[str, AskSummary],
    attempts: Sequence[dict[str, Any]] = (),
    at: float = 0.0,
    posts: Mapping[str, Sequence[Post]] | None = None,
) -> dict[str, Any]:
    s, waits = state[id], sorted(state[id].wait.until) if state[id].wait else []
    base: dict[str, Any] = {"id": id, "kind": type(s).__name__.lower(), "open": s.open, "waits": waits}
    match s:
        case Ask():
            st, reason = ask_status(s, summaries)
            extra = {"reason": reason} if reason else {}
            return base | {"title": ask_heading(state, s, 72), "status": st} | extra
        case Task():
            st, reason, progress, prior = task_info(state, s, by.get(id, ()), attempts, at)
            extra = {k: v for k, v in (("reason", reason), ("progress", progress), ("attempts", prior)) if v}
            return base | {"title": heading(s.title, s.brief), "brief": s.brief, "status": st} | extra
        case Decision():
            title = state[s.change].title if isinstance(s, Approval) else s.doc.get("title") or s.title or id
            ans = {"answer": answer_label(s), "answer_seq": s.answer_seq} if s.answer else {}
            live = s.open and not rejected(state, s, posts)
            times = {"answered_at": s.answered_at, "closed_at": s.closed_at, "undo_until": undo_until(state, s.id)}
            return base | {"open": live, "title": title, "status": "waiting on you" if live else "done"} | ans | times
        case Change():
            wait_you = bool(s.approval and state[s.approval].open)
            st = "done" if s.status in ("merged", "closed") else "waiting on you" if wait_you else "working"
            return base | {"title": s.title or id, "status": st}
        case Run():
            st, _, reason = run_status(state, s)
            return base | {"title": role_name(s.role), "status": st} | ({"reason": reason} if reason else {})
        case Record():
            st = "done" if s.status in ("done", "ruled", "superseded", "closed") else "working"
            return base | {"title": s.title or id, "status": st, "record_kind": s.kind, "path": s.path}
    return base | {"title": getattr(s, "title", None) or id, "status": "working" if s.open else "done"}


def rows(
    state: State,
    block: Mapping[str, Any],
    at: float,
    by: Mapping[str, Sequence[Run]],
    summaries: Mapping[str, AskSummary],
    made: Mapping[str, Sequence[dict[str, Any]]],
    posts: Mapping[str, Sequence[Post]] | None = None,
) -> dict[str, Any]:
    """What a cc-ui block draws live: its `items`, or every task, decision and PR under its `scope`, as they stand."""
    if block["kind"] == "cost":
        cost = summary(state, at)
        lanes = {id: lane_name(state, id) for id in cost["by"]["lane"] if id != "unknown"}
        asks = {
            id: ask_heading(state, a, 72) for id in cost["by"]["ask"] if isinstance(a := state.subjects.get(id), Ask)
        }
        return {"cost": cost, "lanes": lanes, "asks": asks, "roles": {r: role_name(r) for r in cost["by"]["role"]}}
    kind, _, of = block.get("scope", "all").partition(":")
    asks = {a.id for a in state.of(Ask) if {"all": a.open, "ask": of == a.id}.get(kind, of in (a.lane, *a.priorities))}
    work = (s for s in state.subjects.values() if isinstance(s, Task | Decision | Change) and type(s) is not Approval)
    steps = [i for s in block.get("steps", ()) for i in s.get("items", ())]
    picked = list(dict.fromkeys([*block.get("items", ()), *block.get("questions", ()), *block.get("prs", ()), *steps]))
    named = picked or ([block["change"]] if block.get("change") else None)
    ids = named or [s.id for s in work if s.ask in asks or kind in ("lane", "priority") and s.lane == of]
    if not named and block["kind"] == "waits":
        ids = list(dict.fromkeys([*ids, *(c for a in asks if a in summaries for c in summaries[a].controls)]))
    tasks_only = block["kind"] == "tasks"
    live_ids = [i for i in ids if i in state.subjects and (not tasks_only or isinstance(state[i], Task))]
    kept, absorbed = units(state, live_ids)
    items = [shown(state, i, by, summaries, absorbed.get(i, ()), at, posts) for i in kept]
    out: dict[str, Any] = {"tasks": []} if tasks_only else {"items": items, "decisions": [], "prs": [], "tasks": []}
    for item, s in ((i, state[i["id"]]) for i in items):
        runs = by.get(s.id, ())
        if isinstance(s, Task):
            ended = max((r.finished for r in runs if r.finished), default=None) if not s.open else None
            spent = {"started": min((r.started for r in runs if r.started), default=None), "finished": ended}
            rec = next((x for r in runs for x in made.get(r.id, ())), None)
            spent |= {"dollars": sum(r.dollars for r in runs), "record": rec, "role": role_name(s.role)}
            row = {k: v for k, v in item.items() if k != "brief"} if tasks_only else item
            out["tasks"].append(row | spent | {"state": item["status"], "href": f"#/item/{s.id}"})
        elif isinstance(s, Change) and (s.open or named):
            card = s.approval if s.approval and state[s.approval].open else None
            opts = next((b for b in state[card].doc["blocks"] if b["kind"] == "options"), {}) if card else {}
            pr = {"card": card, "url": s.url, "head": s.head, "checks": dict(s.checks), "waiting": bool(card)}
            pr |= {"options": [APPROVE, HOLD], "ready": s.ready, "staging": s.staging, "sections": prcard.row(s.prs[0])}
            out["prs"].append(item | pr | {k: opts[k] for k in ("recommended", "reason") if opts.get(k)})
        elif isinstance(s, Decision) and type(s) is not Approval and (named or not rejected(state, s, posts)):
            opts = next((b for b in s.doc["blocks"] if b["kind"] == "options"), {})
            story = next((b for b in s.doc["blocks"] if b["kind"] == "story"), {})
            choices = {"card": s.id, "options": opts.get("options", []), "recommended": opts.get("recommended")}
            extra = {
                k: v
                for k, v in (
                    ("reason", opts.get("reason")),
                    ("happened", story.get("happened")),
                    ("matters", story.get("matters")),
                    ("picked", list(s.picked)),
                )
                if v
            }
            tail = {"answered": {"label": item["answer"]}} if s.answer else {}
            tail |= {"closed": c} if not s.answer and (c := closed_line(state, s, at, posts)) else {}
            out["decisions"].append(item | choices | extra | tail)
    order = {"working": 0, "held": 0, "failed": 1, "done": 2, "stopped": 3}
    out["tasks"].sort(
        key=lambda t: (
            order.get(t["state"], 0),
            -(t["finished"] or t["started"] or 0.0) if t["state"] in ("done", "stopped") else 0.0,
            -seq(t["id"]) if t["state"] in ("done", "stopped") else 0,
        )
    )
    if n := len({state[t["id"]].ask for t in out["tasks"]}):
        out["asks"] = n
    return out


def page_title(state: State, page: Page) -> str:
    if isinstance(d := state.subjects.get(page.id.removeprefix("page-")), Decision):
        return d.doc.get("title") or d.title or page.title
    is_lane = not page.blocks and isinstance(state.subjects.get(page.about), Lane)
    return lane_name(state, page.about, True) if is_lane else page.title


def derived(
    state: State, about: Lane, summaries: Mapping[str, AskSummary], posts: Mapping[str, Sequence[Post]] | None = None
) -> list[dict[str, Any]]:
    lid, asks = about.id, {a.id: a for a in state.of(Ask) if a.lane == about.id}
    tasks = [t.id for t in state.of(Task) if t.lane == lid or t.ask in asks]
    live = [id for id, a in asks.items() if a.open]
    wait = [
        s.id
        for s in [*state.live(Decision), *state.live(Change)]
        if type(s) is not Approval and s.lane == lid and not (isinstance(s, Decision) and rejected(state, s, posts))
    ]
    wait = list(dict.fromkeys([*wait, *(c for id in live for c in summaries[id].controls)]))
    live_asks = [] if len(live) == 1 else live
    if about.context:
        prefix = f"{context.project_of(about.context)}/"
        recs = sorted((r for r in state.of(Record) if r.commit and r.id.startswith(prefix)), key=lambda r: r.id)
        cited = {ref for d in state.live(Decision) if d.lane == lid for ref in context.cited(d.doc)}
        devs = [r.id for r in recs if r.kind == "deviation" and r.open and r.id not in cited]
        edges = [r.id for r in recs if r.kind == "edge" and r.status == "open"]
        chunks = [r.id for r in recs if r.kind == "chunk"]
        pairs = (("cards", devs), ("live", [*edges, *live_asks]), ("progress", chunks), ("tasks", tasks))
    else:
        pairs = (("live", live_asks), ("tasks", tasks))
    waits = [{"kind": "waits", "title": "Waiting on you", "items": wait}] if wait else []
    raw = [*waits, *({"kind": k, "items": xs} for k, xs in pairs if xs)]
    if not raw and len(live) == 1:
        st, reason = ask_status(state[live[0]], summaries)
        kind = {"working": "working", "held": "blocked", "done": "done"}.get(st, "waiting")
        txt = reason or ("Working on it" if st == "working" else st.capitalize())
        raw = [{"kind": "status", "state": kind, "text": txt}]
    return raw


def deliverable_items(state: State, lane_id: str) -> list[dict[str, Any]]:
    def label(t: Task) -> str:
        head = t.advances or heading(t.title, t.brief, 72)
        return f"{head} (pick: {t.pick})" if t.pick else head

    def goal_of(k: Ask) -> str:
        return context.deliverable_of(k) or ask_heading(state, k, 72)

    out, of = [], state.of
    for a in sorted((a for a in state.live(Ask) if a.lane == lane_id), key=lambda a: seq(a.id)):
        if not (goal := context.deliverable_of(a)):
            continue
        ts = sorted((t for t in of(Task) if t.ask == a.id and t.role != "parent"), key=lambda t: seq(t.id))
        ds = sorted((d for d in of(Decision) if d.ask == a.id and type(d) is not Approval), key=lambda d: seq(d.id))
        cs = sorted((c for c in of(Change) if c.ask == a.id), key=lambda c: c.id)
        ks = sorted((k for k in of(Ask) if k.parent == a.id), key=lambda k: seq(k.id))
        done = [
            *(f"{t.id}: {label(t)}" for t in ts if not t.open and t.outcome in OK),
            *(f"{d.id}: {d.doc.get('title') or d.title or d.id} -> {answer_label(d)}" for d in ds if d.answer),
            *(f"{c.id}: {c.title or c.id} (merged)" for c in cs if c.status == "merged"),
            *(f"{k.id}: {goal_of(k)}" for k in ks if not k.open and k.stopped is None),
        ]
        left = [
            *(f"{d.id} (decision): {d.doc.get('title') or d.title or d.id}" for d in ds if d.open),
            *(f"{c.id} (PR): {c.title or c.id}" for c in cs if c.open),
            *(f"{t.id} ({t.role}): {label(t)}" for t in ts if t.open),
            *(f"{k.id} (child): {goal_of(k)}" for k in ks if k.open),
        ]
        out.append({"id": a.id, "deliverable": goal, "done": done[-3:], "done_total": len(done), "left": left})
    return out


def deliverable_blocks(state: State, about: Lane) -> list[dict[str, Any]]:
    if not (items := deliverable_items(state, about.id)):
        return []
    parts = []
    for i in items:
        a, goal, done, total, left = state[i["id"]], i["deliverable"], i["done"], i["done_total"], i["left"]
        head = f"### {ask_heading(state, a, 72)}\n" if len(items) > 1 else ""
        rem = "\n".join(f"- {x}" for x in left) if left else ("Waiting on final answer" if done else "Not started yet")
        tail = f"\n**Done ({total}):** {', '.join(done)}" if done else ""
        parts.append(f"{head}**Deliverable:** {goal}\n**Left:**\n{rem}{tail}")
    return [{"kind": "text", "title": "Deliverables" if len(items) > 1 else "Deliverable", "text": "\n\n".join(parts)}]


def view(state: State, id: str, at: float, *, full: bool = True) -> dict[str, Any]:
    """A page drawn from live state: its blocks with every bound subject read as it stands now."""
    if id == COST:
        return {
            "id": COST,
            "title": "Where the money goes",
            "blocks": [{"id": "b0", "kind": "cost"}],
            "rows": {"b0": rows(state, {"kind": "cost"}, at, {}, {}, {})},
        }
    page, raw, about = state[id], state[id].blocks, state.subjects.get(state[id].about)
    target = state.subjects.get(id.removeprefix("page-"))
    if isinstance(target, Decision):
        about = target
    sub = state.subjects.get(about.ask or "") if isinstance(about, Decision | Change | Task) else about
    out: dict[str, Any] = {"id": id, "title": page_title(state, page), "about": page.about} | (page.head or {})
    if isinstance(sub, Ask):
        out["ask"] = {"id": sub.id, "title": ask_heading(state, sub, 96), "words": sub.words}
        out["ask"] |= {"open": sub.open, "his": sub.parent is None and sub.source not in state.subjects}
        out["ask"] |= {"deliverable": goal} if (goal := context.deliverable_of(sub)) else {}
        out["ask"] |= {"your_words": words} if (words := owner_words(state, [sub]).get(sub.id)) else {}
    if not full:
        return out | {"edit": page.edit} | ({"has_blocks": True} if page.blocks else {})
    by, made, posts = runs_by(state), produced(state), posts_by(state)
    s = ask_summaries(state, by, at, posts)
    match target:
        case Decision() as dec:
            raw = [{"kind": "cards", "items": [dec.id]}, *raw]
        case Lane() as lane:
            kept = {b["kind"] for b in raw if bound(b)}
            tail = [b for b in derived(state, lane, s, posts) if b["kind"] not in kept and (not raw or bound(b))]
            raw = [*deliverable_blocks(state, lane), *raw, *tail]
    blocks = [{"id": f"b{i}"} | b for i, b in enumerate(raw)]
    default = {"scope": f"ask:{sub.id}"} if isinstance(sub, Ask) else {}
    out["blocks"] = blocks
    out["rows"] = {b["id"]: rows(state, default | b, at, by, s, made, posts) for b in blocks if bound(b)}
    return out


def owner_words(state: State, asks: Sequence[Ask]) -> dict[str, str]:
    tops: dict[str, Ask | None] = {}
    for a in asks:
        path, ask = [a.id], a
        while ask.id not in tops and isinstance(up := state.subjects.get(ask.parent or ""), Ask):
            path.append((ask := up).id)
        tops |= dict.fromkeys(path, tops[ask.id] if ask.id in tops else ask if ask.parent is None else None)
    return {a.id: top.words for a in asks if a.parent and (top := tops[a.id]) and top.source not in state.subjects}


def posts_by(state: State) -> dict[str, list[Post]]:
    return grouped(state.of(Post), lambda p: p.about)


def rejected(state: State, d: Decision, posts: Mapping[str, Sequence[Post]] | None = None) -> bool:
    if d.answer is not None:
        return False
    if posts is None:
        return bool(state.linked("post_ret", d.id)) and not state.linked("post_live", d.id)
    ps = posts.get(d.id, ())
    return bool(ps) and not any(p.ref or p.open for p in ps) and any(p.returned for p in ps)


def closed_line(
    state: State, dec: Decision, at: float = 0.0, posts: Mapping[str, Sequence[Post]] | None = None
) -> str | None:
    if dec.open or dec.answer is not None or rejected(state, dec, posts):
        return None
    when, why = dec.closed_at, dec.closed
    if why is None and isinstance(dec, Approval) and isinstance(c := state.subjects.get(dec.change), Change):
        why = f"the PR {c.status}" if c.status != "open" else "the PR changed"
    elif why is None:
        ps = posts.get(dec.id, ()) if posts is not None else [p for p in state.of(Post) if p.about == dec.id]
        if refs := {p.ref for p in ps if p.ref}:
            if replies := sorted((p for p in state.of(Post) if p.to in refs), key=lambda p: p.at):
                when, why = replies[-1].at, replies[-1].doc.get("title") or "withdrawn"
    same = bool(when and at) and clock(state, when, "%Y-%m-%d") == clock(state, at, "%Y-%m-%d")
    stamp = f" {clock(state, when, '%-I:%M %p' if same else '%b %-d %-I:%M %p')}" if when else ""
    return f"Closed{stamp}: {doc.MARKDOWN_LINK.sub(r'\1', REF.sub(r'\2', why)) if why else 'withdrawn'}"


def withdrawn(state: State, page: Page, posts: Mapping[str, Sequence[Post]] | None = None) -> bool:
    dec = page.id.startswith("page-dec-")
    s = state.subjects.get(page.id.removeprefix("page-") if dec else page.about)
    return rejected(state, s, posts) if isinstance(s, Decision) else dec


def listed(
    state: State, shown: Iterable[Page], at: float = 0.0, posts: Mapping[str, Sequence[Post]] | None = None
) -> list[dict[str, Any]]:
    """The given pages, newest first, for the dashboard's Pages section and its filters."""
    picked: dict[str, tuple[Page, Subject | None]] = {}
    for p in sorted(shown, key=lambda p: (bool(p.blocks or p.head), p.id.startswith("page-dec-"), p.at, seq(p.id))):
        if not withdrawn(state, p, posts):
            s = state.subjects.get(p.id[5:] if p.id.startswith("page-dec-") else p.about)
            picked[s.id if isinstance(s, Decision) else p.id] = (p, s)
    out = []
    for p, s in sorted(picked.values(), key=lambda x: -x[0].at):
        row = {"id": p.id, "title": page_title(state, p), "about": p.about, "lane": p.lane, "at": p.at}
        d = s if isinstance(s, Decision) else None
        cl = closed_line(state, d, at, posts) if d else None
        meta = {"open": bool(s and s.open), "undo_until": undo_until(state, d.id) if d else None}
        meta |= {f: getattr(d, f, None) for f in ("answered_at", "answer_seq", "closed_at")}
        meta["answer"] = answer_label(d) if d and d.answer else None
        out.append(row | ({"closed": cl} if cl else {}) | meta)
    return out


def open_record_lanes(state: State) -> set[str]:
    out: set[str] = set()
    for rid in state.linked("open_rec", ""):
        r = state[rid]
        if r.lane:
            out.add(r.lane)
        if "/" in r.id:
            out.update(state.linked("proj_lane", f"{r.id.partition('/')[0]}/"))
    return out


def lane_has_open_records(state: State, lane_id: str) -> bool:
    ln = state.subjects.get(lane_id)
    has_ctx = isinstance(ln, Lane) and ln.context and ln.parent is None
    return bool(state.linked("rec_lane", lane_id)) or bool(
        has_ctx and state.linked("rec_prefix", model.project_prefix(ln.context))
    )


def task_waits(state: State, task: Task) -> tuple[bool, bool, bool, bool]:
    anc = reachable((task.id,), lambda u: blockers(state, t)[0] if isinstance(t := state.subjects.get(u), Task) else ())
    act = qd = bad = dec = False
    for u in anc:
        match state.subjects.get(u):
            case Task() as t if t.wait.deadline is None and t.role != "parent":
                rs = [r for rid in state.linked("run_about", u) if isinstance(r := state.subjects.get(rid), Run)]
                act |= any(r.held is None for r in rs)
                bad |= bool(failed := blockers(state, t)[1])
                qd |= not failed and (bool(rs) or not blockers(state, t)[0])
            case Decision() as d if d.open and not rejected(state, d):
                dec = True
    return act, qd, bad, dec


def ask_activity(state: State, ask: Ask) -> tuple[str, list[str], bool]:
    asks, seen, kids = [ask], {ask.id}, {}
    for cur in asks:
        kids[cur.id] = own = reduce.ask_kids(state, cur)
        for s in own:
            if isinstance(s, Ask) and s.open and s.id not in seen:
                seen.add(s.id)
                asks.append(s)
    raw = {s.id: s for a in asks for s in kids[a.id] if not isinstance(s, Ask)}
    active = queued_w = work_live = waited = prog_wait = False
    for a in asks:
        ln = state.subjects.get(a.lane or "")
        if a.lane is None or bool(a.wait and a.wait.deadline is not None):
            active = work_live = True
        if isinstance(ln, Lane):
            queued_w |= bool(ln.pending) and (not ln.asks or a.id in ln.asks)
            if isinstance(r := state.subjects.get(ln.run or ""), Run) and r.open and (not r.asks or a.id in r.asks):
                raw[r.id] = r
    failed: list[str] = []
    for s in raw.values():
        match s:
            case Run() if s.role != "judge":
                active, queued_w = active or s.held is None, queued_w or s.held is not None
                work_live |= s.role != "owner" or s.lane != ask.lane
            case Post():
                active = True
            case Task() if s.wait.deadline is None and s.role != "parent":
                a_up, q_up, bad, d_up = task_waits(state, s)
                active, queued_w = active or a_up, queued_w or q_up
                work_live |= (a_up or q_up) and s.role != "operator"
                if bad:
                    failed.append(f"{s.id} ({', '.join(f'{k}: {v}' for k, v in blocked_by(state, s).items())})")
                else:
                    waited, prog_wait = waited or d_up, prog_wait or d_up
            case _ if not isinstance(s, Run) and not (isinstance(s, Decision) and rejected(state, s)):
                waited, prog_wait = True, prog_wait or not isinstance(s, Raise)
    st = "active" if active else "queued" if queued_w else "stranded" if failed or not waited else "waiting"
    return st, failed, work_live or (prog_wait and not failed)


def stranded_for(state: State, ask_ids: Iterable[str] | None = None) -> dict[str, tuple[Ask, str, list[str], bool]]:
    asks = (
        state.live(Ask)
        if ask_ids is None
        else (a for i in ask_ids if isinstance(a := state.subjects.get(i), Ask) and a.open)
    )
    live = [a for a in asks if not a.deleted and a.lane in state.subjects and answered_card(state, a) is None]
    live = sorted((a for a in live if not reduce.lane_inactive(state, a.lane)), key=lambda a: (seq(a.id), a.id))
    if not live:
        return {}
    goals, has_goal = {a.id: context.deliverable_of(a) for a in live}, {}

    def lane_goal(lid: str) -> bool:
        if lid not in has_goal:
            has_goal[lid] = any(
                not a.deleted and answered_card(state, a) is None and bool(context.deliverable_of(a))
                for i in state.linked("lane_ask", lid)
                if isinstance(a := state.subjects.get(i), Ask)
            )
        return has_goal[lid]

    def has_failed(aid: str) -> bool:
        return any(
            isinstance(t := state.subjects.get(tid), Task)
            and t.wait.deadline is None
            and t.role != "parent"
            and failed_ancestor(state, t)
            for tid in state.linked("child", aid)
        )

    targets = [
        a
        for a in live
        if goals[a.id]
        or has_failed(a.id)
        or (a.parent is None and lane_has_open_records(state, a.lane) and not lane_goal(a.lane))
    ]
    return {f"idle-{a.id}": (a, *ask_activity(state, a)) for a in targets}


def stranded_targets(state: State) -> dict[str, tuple[Ask, str, list[str], bool]]:
    return stranded_for(state)


def _quiet_run(was: Subject | None, now: Subject | None) -> bool:
    return (
        isinstance(was, Run)
        and isinstance(now, Run)
        and (was.open, was.held is None, was.role, was.about, was.lane, was.asks)
        == (now.open, now.held is None, now.role, now.about, now.lane, now.asks)
    )


def _ask_waiters(state: State, key: str) -> Iterable[str]:
    return (i for i in state.linked("wait", key) if isinstance(state.subjects.get(i), Ask))


def idle_scope(before: State, after: State, actual: Sequence[str]) -> tuple[set[str], set[str]]:
    was_s, now_s, asks, lanes, idles = before.subjects, after.subjects, set(), set(), set()

    def add_dep(tid: str) -> None:
        for u in reachable((tid,), lambda x: after.linked("dep", x)):
            asks.update(s.ask for src in (was_s, now_s) if isinstance(s := src.get(u), Task | Decision) and s.ask)
            asks.update(_ask_waiters(after, u))
        if isinstance(was_s.get(tid), Decision) or isinstance(now_s.get(tid), Decision):
            for aid in after.linked("ask_about", tid):
                asks.add(aid)
                lanes.update([a.lane] if isinstance(a := now_s.get(aid), Ask) and a.lane else ())

    def open_rec(s: Subject | None) -> bool:
        return isinstance(s, Record) and s.kind in OPEN_REC and s.status not in DONE_REC

    for k in actual:
        was, now = was_s.get(k), now_s.get(k)
        if _quiet_run(was, now):
            continue
        if not (isinstance(was, Run) or isinstance(now, Run)):
            asks.update(_ask_waiters(after, k))
        if isinstance(was, Lane) and isinstance(now, Lane):
            if (was.stopped, was.paused, was.context, was.parent) != (now.stopped, now.paused, now.context, now.parent):
                lanes.add(k)
            else:
                if was.run != now.run:
                    for src, rid in ((was_s, was.run), (now_s, now.run)):
                        if isinstance(r := src.get(rid or ""), Run):
                            asks.update(r.asks) if r.asks else lanes.add(k)
                if (bool(was.pending), was.asks) != (bool(now.pending), now.asks):
                    for p, a in ((was.pending, was.asks), (now.pending, now.asks)):
                        if p:
                            asks.update(a) if a else lanes.add(k)
            continue
        if isinstance(was, Ask) and isinstance(now, Ask):
            asks.add(k)
            same = (was.open, was.deleted, was.lane, was.deliverable, was.about, was.words) == (
                now.open,
                now.deleted,
                now.lane,
                now.deliverable,
                now.about,
                now.words,
            )
            if not same:
                lanes.update(ln for ln in (was.lane, now.lane) if ln)
            continue
        if isinstance(was, Record) or isinstance(now, Record):
            if open_rec(was) != open_rec(now) or (open_rec(now) and isinstance(was, Record) and was.lane != now.lane):
                for s in (was, now):
                    if isinstance(s, Record):
                        lanes.update([s.lane] if s.lane else ())
                        lanes.update(after.linked("proj_lane", f"{s.id.partition('/')[0]}/") if "/" in s.id else ())
            continue
        for s in (was, now):
            match s:
                case Run() if s.role != "judge":
                    if s.role == "owner":
                        asks.update(s.asks) if s.asks else lanes.update([s.lane] if s.lane else ())
                    elif s.role == "side":
                        asks.add(s.about)
                    else:
                        add_dep(s.about)
                case Task() | Decision():
                    add_dep(s.id)
                case Post():
                    asks.update([s.about] if s.draft or s.done else ())
                    if isinstance(was_s.get(s.about), Decision) or isinstance(now_s.get(s.about), Decision):
                        add_dep(s.about)
                case Ask():
                    asks.add(s.id)
                    lanes.update([s.lane] if s.lane else ())
                case Lane():
                    lanes.add(s.id)
                case Idle():
                    idles.add(s.id)
                    asks.add(s.target)
                case _ if (aid := getattr(s, "ask", None)) is not None:
                    asks.add(aid)

    for lid in lanes:
        asks.update(after.linked("lane_ask", lid))
        idles.update(after.linked("lane_idle", lid))
    asks.update(s.target for i in idles if isinstance(s := now_s.get(i), Idle))
    asks = reachable(
        asks,
        lambda aid: (
            *(s.parent for s in (was_s.get(aid), now_s.get(aid)) if isinstance(s, Ask) and s.parent),
            *_ask_waiters(after, aid),
        ),
    )
    idles.update(iid for aid in asks if isinstance(now_s.get(iid := f"idle-{aid}"), Idle))
    return asks, idles


def stranded_notices(
    before: State, after: State, event: Event, by_id: Mapping[str, tuple[Ask, str, list[str], bool]], drops: set[str]
) -> tuple[list[Idle], list[Effect]]:
    was, now = before.subjects.get(event.subject), after.subjects.get(event.subject)
    if not (
        event.kind == "run.ended"
        and isinstance(was, Run)
        and was.open
        and isinstance(now, Run)
        and not now.open
        and now.role == "owner"
        and now.outcome == "ok"
    ):
        return [], []
    idles, notices = [], []
    for i, (a, st, failed, _) in by_id.items():
        if st != "stranded" or i in drops or not isinstance(cur := after.subjects.get(i), Idle):
            continue
        if cur.open or not cur.reported or cur.notified or cur.lane != now.lane:
            continue
        if now.asks and cur.target not in now.asks:
            continue
        drive = reduce.drive_of(after.subjects, a.id)
        if not (drive and drive.open and drive.mail and drive.operator and not reduce.lane_inactive(after, drive.lane)):
            continue
        goal = f", {g}" if (g := context.deliverable_of(a)) else ""
        why = "; ".join(failed) or "no active, queued, or waited work"
        text = f"Stranded drive {cur.lane} ({a.id}{goal}): coordinator finished without progress ({why})."
        idles.append(replace(cur, notified=True))
        notices.append(reduce.mail(drive, a.id, cur.lane, text))
    return idles, notices


def watch_idle(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    was_s, now_s = before.subjects, after.subjects
    if was_s is now_s and event.kind != "daemon.started":
        return after, effects
    if event.kind == "daemon.started":
        existing, by_id = [after[i] for i in after.linked("idle", "")], stranded_targets(after)
    else:
        actual = after.changed(before)
        if not actual or all(_quiet_run(was_s.get(k), now_s.get(k)) for k in actual):
            return after, effects
        cand_asks, cand_idles = idle_scope(before, after, actual)
        if not cand_asks and not cand_idles:
            return after, effects
        existing = [s for i in cand_idles if isinstance(s := now_s.get(i), Idle)]
        by_id = stranded_for(after, cand_asks)
    due = Wait(deadline=event.at + IDLE_GRACE)
    drops = {
        s.id
        for s in existing
        if (info := by_id.get(s.id)) is None
        or (
            info[1] != "stranded"
            if s.open
            else info[3]
            or (isinstance(old := was_s.get(info[0].id), Ask) and old.deliverable != info[0].deliverable)
        )
    }
    updates = [
        Idle(id=i, wait=due, target=a.id, lane=a.lane)
        for i, (a, st, _, _) in by_id.items()
        if st == "stranded"
        and (i in drops or not (isinstance(cur := now_s.get(i), Idle) and (cur.open or cur.reported)))
    ]
    notified, notices = stranded_notices(before, after, event, by_id, drops)
    updates += notified
    drops -= {u.id for u in updates}
    after = after.drop(*drops) if drops else after
    return (after.put(*updates) if updates else after), ([*effects, *notices] if notices else effects)


def wake_idle(state: State, event: Event, idle: Idle) -> Result:
    if not ((info := stranded_for(state, (idle.target,)).get(idle.id)) and info[1] == "stranded"):
        return state.drop(idle.id), []
    ask = info[0]
    state = reduce.deliver(state.put(replace(idle, wait=None, reported=True)), ask.lane, event, ask.id)
    return reduce.settle(state, ask.lane, event)


reduce.AFTER.append(watch_idle)
reduce.WAKE[Idle] = wake_idle
