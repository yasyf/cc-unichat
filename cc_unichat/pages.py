from __future__ import annotations

import asyncio
import contextlib
import functools
import importlib.util
import json
import re
import shutil
import subprocess
import tempfile
import tomllib
from collections import defaultdict, namedtuple
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from urllib.parse import quote

from jsonschema import Draft202012Validator
from jsonschema.exceptions import best_match

from . import context, doc, model, prcard, reduce
from .changes import Approval, Change
from .doc import CTRL, MANUAL, REF, clean_title, usable_title
from .effects import HOME
from .hosts import JOB, META, PROFILES, blocked_by, blockers, capped, failed_ancestor, local, occupancy, reachable, running, seq
from .model import Ask, Decision, Effect, Event, Hold, Lane, Post, Record, Run, State, Subject, Task, Wait
from .picture import MODULES, SITE
from .reduce import BEFORE, HANDLERS, MAIN, RULES, Result, addressed, live_by, on, publish, redraw, unheard
from .spend import BUDGET, Raise, answered_card, clock, lane_of

DASHBOARD, OK = "http://127.0.0.1:41330/", ("ok", "handoff", "due", "forwarded", "answered")
BOUND = set("cards live progress tasks waits approve stack staging path change cost metrics custom".split())
LIVE_LISTS = frozenset("cards live waits approve stack staging cost metrics".split())
STATIC_LISTS = {"tasks": "tasks", "progress": "steps", "path": "steps", "timeline": "events", "diff": "files"}
KINDS = json.loads((SITE / "kinds.schema.json").read_text())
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


def live_list_block(block: Mapping[str, Any]) -> bool:
    if not isinstance(kind := block.get("kind"), str):
        return False
    if kind in LIVE_LISTS:
        return True
    if kind in STATIC_LISTS:
        if block.get("scope") or block.get("items"):
            return True
        vals = block.get(STATIC_LISTS[kind])
        if not (isinstance(vals, list | tuple) and vals):
            return True
        return kind in ("progress", "path") and any(isinstance(s, Mapping) and (s.get("items") or s.get("orders")) for s in vals)
    if kind == "run":
        has_inline = any(block.get(k) is not None for k in ("result", "status")) or any(
            isinstance(block.get(k), list | tuple) and block[k] for k in ("steps", "produced")
        )
        return bool(block.get("scope")) or not has_inline
    return False


def live_list_error(raw: Mapping[str, Any]) -> str | None:
    for i, b in enumerate(raw.get("blocks") or ()):
        if isinstance(b, Mapping) and live_list_block(b):
            return (
                f"page['blocks'][{i}]: self-filling {b['kind']!r} block is not supported; "
                "write static items or a link to the drive list instead"
            )
    return None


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


def wait_reason(
    state: State, task: Task, runs: Sequence[Run] = (), at: float = 0.0, *, occ: Mapping[str | None, list[tuple[str, Task | None]]] | None = None
) -> str | None:
    if not task.open:
        return None
    if due := due_at(state, task, at):
        return due
    live = [r for r in runs if r.open]
    held = run_status(state, live[-1])[1] if live and all(r.held is not None for r in live) else None
    held = held_on(state, task.wait.until, at) or held
    if others := slotless(state, task, occ=occ):
        held = f"Waiting for {'a job' if task.role == JOB else 'an agent'} slot, all {len(others)} in use"
    if not live and (blk := blocked_by(state, task)):
        parts = [f"{id} ({st})" if st not in ("running", "queued") else id for id, st in blk.items()]
        held = f"Blocked by {', '.join(parts)}"
    return held


def slotless(state: State, task: Task, *, occ: Mapping[str | None, list[tuple[str, Task | None]]] | None = None) -> list[Run]:
    ids = task.wait.until if task.wait else ()
    if not ids or any(not isinstance(r := state.subjects.get(id), Run) or r.about == task.id for id in ids):
        return []
    held = running(state, task, occ=occupancy(state, state.live(Run)) if occ is None else occ)[0]
    return [state[id] for id in held] if ids == set(held) else []


def installed() -> bool:
    pinned = json.loads((SITE / "package.json").read_text())["dependencies"]["cc-ui"].rpartition("#v")[2]
    return (got := MODULES / "cc-ui/package.json").is_file() and json.loads(got.read_text())["version"] == pinned


async def _run_bun(cmd: list[str], *, cwd: Path, stdout: Any = subprocess.DEVNULL) -> None:
    proc = await asyncio.create_subprocess_exec(*cmd, cwd=cwd, stdout=stdout, stderr=subprocess.PIPE)
    try:
        _, err = await proc.communicate()
    except BaseException:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        await proc.wait()
        raise
    if proc.returncode:
        raise subprocess.CalledProcessError(proc.returncode, cmd, stderr=err)


def _stage_ui() -> Path:
    MODULES.parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix=".install-", dir=MODULES.parent))
    for name in ("package.json", "bun.lock"):
        shutil.copy2(SITE / name, root / name)
    return root


def _swap_ui(root: Path) -> None:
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


async def install() -> None:
    """Install cc-ui into ccu's state dir, where a package reinstall never reaches, at site/package.json's pin."""
    if await asyncio.to_thread(installed):
        return
    root = await asyncio.to_thread(_stage_ui)
    try:
        await _run_bun(["bun", "install", "--frozen-lockfile"], cwd=root, stdout=subprocess.DEVNULL)
        await asyncio.to_thread(_swap_ui, root)
    except BaseException:
        shutil.rmtree(root, ignore_errors=True)
        raise
    await asyncio.to_thread(shutil.rmtree, root, True)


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


def interactive_block(block: Mapping[str, Any]) -> bool:
    if block.get("kind") == "custom":
        return isinstance(code := block.get("code"), str) and bool(code.strip())
    if block.get("fold"):
        return False
    arch = block.get("arch") if block.get("kind") == "diagram" else None
    if arch is None and block.get("kind") == "visual" and block.get("visual") == "arch" and isinstance(s := block.get("source"), str):
        with contextlib.suppress(ValueError):
            arch = json.loads(s)
    return isinstance(arch, Mapping) and isinstance(st := arch.get("stories"), list | tuple) and (
        len(st) >= 2 or (len(st) == 1 and isinstance(arch.get("path"), Mapping))
    )


def is_decision_target(*, about: str | None = None, page: str | None = None, subjects: Mapping[str, Subject] | None = None) -> bool:
    key = page or about
    if not key:
        return False
    if key.startswith(("page-dec-", "dec-")):
        return True
    if subjects is None:
        return False
    sub = subjects.get(key)
    return (
        (not page and type(sub) is Decision)
        or (isinstance(sub, Page) and (sub.id.startswith("page-dec-") or type(subjects.get(sub.about)) is Decision))
        or (bool(page) and type(subjects.get(key.removeprefix("page-"))) is Decision)
    )


def decision_applet_error(raw: Mapping[str, Any], *, about: str | None = None, page: str | None = None, no_applet: Any = None, subjects: Mapping[str, Subject] | None = None) -> str | None:
    if no_applet is not None and not (isinstance(no_applet, str) and no_applet.strip()):
        return "--no-applet requires a nonblank reason explaining why this decision page has no interactive applet"
    if not is_decision_target(about=about, page=page, subjects=subjects) or (isinstance(no_applet, str) and no_applet.strip()):
        return None
    if any(isinstance(b, Mapping) and interactive_block(b) for b in raw.get("blocks") or ()):
        return None
    return (
        "decision pages require an interactive applet (a custom block with nonblank code, or an unfolded arch "
        "diagram with multiple stories; static compare/before_after/tables do not count), or pass --no-applet "
        "REASON with a nonblank reason why none applies"
    )


def check(raw: Mapping[str, Any], *, allow_live: bool = False, about: str | None = None, page: str | None = None, no_applet: Any = None) -> None:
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
    if not allow_live and (why := live_list_error(raw)):
        raise doc.DocError(why)
    decision_numbers(raw)
    if why := decision_applet_error(raw, about=about, page=page, no_applet=no_applet):
        raise doc.DocError(why)


def url(id: str, drive: str | None = None) -> str:
    base = tomllib.loads(c.read_text()).get("web", {}).get("url") if (c := HOME / "config.toml").exists() else None
    root = base or DASHBOARD
    return f"{root}#/drives/{quote(drive, safe='')}/pages/{quote(id, safe='')}" if drive else f"{root}#/page/{id}"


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
        if (n := dict(n) | {"blocks": [next(it) if k else b for b, k in zip(bs, kinds)]}) != w and check(n, allow_live=True) is None:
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


def page_title(state: State, page: Page) -> str:
    if isinstance(d := state.subjects.get(page.id.removeprefix("page-")), Decision):
        return d.doc.get("title") or d.title or page.title
    is_lane = not page.blocks and isinstance(state.subjects.get(page.about), Lane)
    return lane_name(state, page.about, True) if is_lane else page.title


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


def answered_line(
    state: State, dec: Decision, at: float = 0.0, posts: Mapping[str, Sequence[Post]] | None = None
) -> str | None:
    if dec.open or dec.answer is None or rejected(state, dec, posts):
        return None
    when = dec.answered_at
    same = bool(when and at) and clock(state, when, "%Y-%m-%d") == clock(state, at, "%Y-%m-%d")
    stamp = f" {clock(state, when, '%-I:%M %p' if same else '%b %-d %-I:%M %p')}" if when else ""
    raw, lbl = dec.answer.strip(), answer_label(dec)
    actual = raw if lbl == "answered" and raw else lbl
    return f"Answered{stamp}: {doc.MARKDOWN_LINK.sub(r'\1', REF.sub(r'\2', actual)) if actual else 'answered'}"


def withdrawn(state: State, page: Page, posts: Mapping[str, Sequence[Post]] | None = None) -> bool:
    dec = page.id.startswith("page-dec-")
    s = state.subjects.get(page.id.removeprefix("page-") if dec else page.about)
    return rejected(state, s, posts) if isinstance(s, Decision) else dec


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


def _lane_work_busy(state: State, lane_id: str | None) -> bool:
    if not isinstance(ln := state.subjects.get(lane_id or ""), Lane):
        return False
    return (
        bool(ln.pending)
        or (isinstance(r := state.subjects.get(ln.run or ""), Run) and r.open)
        or any(r.lane == ln.id and r.role not in ("judge", "operator") for r in state.live(Run))
        or any(t.lane == ln.id and t.wait.deadline is None and t.role not in ("parent", "operator") and any(task_waits(state, t)[:2]) for t in state.live(Task))
    )


def _deferred_by_work(state: State, lane_id: str, target: str, last_work: float | None) -> bool:
    if last_work is None:
        return False
    own = (
        r.finished for rid in state.linked("run_of", lane_id)
        if isinstance(r := state.subjects.get(rid), Run) and not r.open and r.role == "owner"
        and r.outcome == "ok" and r.finished is not None and (not r.asks or target in r.asks)
    )
    return (last_own := max(own, default=None)) is not None and last_work >= last_own


def stranded_notices(
    before: State, after: State, event: Event, by_id: Mapping[str, tuple[Ask, str, list[str], bool]], drops: set[str]
) -> tuple[list[Idle], list[Effect]]:
    was, now = before.subjects.get(event.subject), after.subjects.get(event.subject)
    if not (
        event.kind == "run.ended" and isinstance(was, Run) and was.open
        and isinstance(now, Run) and not now.open and now.role == "owner" and now.outcome == "ok"
    ) or _lane_work_busy(after, now.lane):
        return [], []
    extra = [
        c.target for i in after.linked("lane_idle", now.lane)
        if i not in by_id and i not in drops and isinstance(c := after.subjects.get(i), Idle) and not c.open and c.reported and not c.notified
    ]
    pool = dict(by_id) | (stranded_for(after, extra) if extra else {})
    need_work = now.asks and any(
        isinstance(s := after.subjects.get(i), Idle) and not s.open and s.reported and not s.notified and s.target not in now.asks for i in pool
    )
    last_work = max(
        (r.finished for r in after.of(Run) if not r.open and r.lane == now.lane and r.role not in ("owner", "judge", "operator") and r.finished is not None),
        default=None,
    ) if need_work else None
    by_drive: dict[str, tuple[Ask, list[tuple[Idle, Ask, list[str]]]]] = {}
    for i, (a, st, failed, _) in pool.items():
        if st != "stranded" or i in drops or not isinstance(cur := after.subjects.get(i), Idle):
            continue
        if cur.open or not cur.reported or cur.notified or cur.lane != now.lane:
            continue
        if now.asks and cur.target not in now.asks and not _deferred_by_work(after, now.lane, cur.target, last_work):
            continue
        drive = reduce.drive_of(after.subjects, a.id)
        if not (drive and drive.open and drive.mail and drive.operator and not reduce.lane_inactive(after, drive.lane)):
            continue
        by_drive.setdefault(drive.id, (drive, []))[1].append((cur, a, failed))
    idles, notices = [], []
    for drive, items in by_drive.values():
        idles.extend(replace(cur, notified=True) for cur, _, _ in items)
        cur, a, _ = items[0]
        ids = ", ".join(x.id for _, x, _ in items)
        goal = f", {g}" if len(items) == 1 and (g := context.deliverable_of(a)) else ""
        why = "; ".join(dict.fromkeys(r for _, _, f in items for r in f)) or "no active, queued, or waited work"
        notices.append(reduce.mail(drive, a.id, cur.lane, f"Stranded drive {cur.lane} ({ids}{goal}): coordinator finished without progress ({why})."))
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
