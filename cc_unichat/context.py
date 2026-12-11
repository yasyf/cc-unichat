from __future__ import annotations

import asyncio
import json
import os
import re
import signal
import sys
import tempfile
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from weakref import WeakKeyDictionary

from . import config, model
from .changes import CONFIG, PLUGIN, RED, REPOS, gh, repo, spawned
from .doc import REF
from .effects import EXECUTORS, HOME, Outcome, Refused, executor, wait
from .model import OWNER, Ask, Decision, Effect, Event, Lane, Record, Ruling, Run, State, Subject, Wait, until
from .reduce import AFTER, HANDLERS, RULES, WAKE, Result, addressed, deliver, on, publish, settle

MODELS, FOLDERS = ("fable", "opus", "sonnet"), {"research": "research", "edge": "edges"}
READ_RETRY, READ_TRIES = 30.0, 2
NUMBERED = {"ruling": ("RL", "rulings", 3), "question": ("QN", "questions", 2), "chunk": ("CH", "plans", 2)}
NUMBERED |= {"constraint": ("CN", "constraints", 3), "observation": ("OB", "observations", 3)}
PREFIXES = {"RL": "ruling", "QN": "question", "CH": "chunk", "RS": "research", "EC": "edge", "DV": "deviation"}
PREFIXES |= {"CN": "constraint", "OB": "observation"}
ROOT_IDLESS = frozenset({"PRIMER.md", "RULES.md", "brief.md", "architecture.md", "terms.md"})
IDLESS_KINDS = frozenset({"notes", "requirements"})
FRONT = re.compile(r"\A---\r?\n(.*?)\r?\n---(?:\r?\n|\Z)", re.DOTALL)
HEADING, QUOTE = re.compile(r"^#\s+(.+)$", re.MULTILINE), re.compile(r"^>\s*(.+)$", re.MULTILINE)
DIGITS, DV_ID = re.compile(r"(\d+)"), re.compile(r"DV-(.+)-(\d+)")
HEX, NUM_FILE = re.compile(r"[0-9a-fA-F]{4,40}"), re.compile(r"^([A-Z]{2}\d+)(?:-(.+))?$")
SLUG, PART = re.compile(r"[^a-z0-9]+"), re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
CONFIG_BACKOFF, CONFIG_TIMEOUT, config_wait = (2.0, 4.0, 8.0, 16.0), 60.0, wait
CONFIG_LOCK: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = WeakKeyDictionary()
READ_LOCK: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, asyncio.Lock]] = WeakKeyDictionary()
TRANSIENT_FETCH = re.compile(
    r"(?i)timed?\s*out|could not resolve|temporar(?:y failure|ily unavailable)|failed to connect|recv (?:failure|error)"
    r"|connection (?:reset|refused|closed|aborted)|network is unreachable|no route to host|early eof|broken pipe"
    r"|unexpected (?:disconnect|eof)|hung up unexpectedly|transfer closed|not closed cleanly|rpc failed"
    r"|internal server error|(?:returned error:|http) (?:429|5\d\d)|cannot lock ref"
)


@dataclass(frozen=True, kw_only=True)
class Pending(Subject):
    op: str
    repo: str
    lane: str | None = None
    record: str | None = None
    path: str | None = None
    records: tuple[tuple[str, str], ...] = ()
    error: str = ""
    tries: int = 0
    queued: Mapping[str, Any] | None = None
    effect: str | None = None


def valid_rel(path: str) -> bool:
    return bool(parts := path.split("/")) and all(PART.fullmatch(p) for p in parts)


def check(value: str, label: str, *, rel: bool = False) -> str:
    if not (valid_rel(value) if rel else bool(PART.fullmatch(value))):
        raise ValueError(f"invalid {label}: {value!r}")
    return value


def split_context(ctx: str) -> tuple[str, str]:
    repo_name, _, path = ctx.partition(":")
    return repo_name, path.strip("/")


def project_of(ctx: str) -> str:
    return Path(split_context(ctx)[1]).name


def as_cites(value: Any) -> tuple[str, ...]:
    if isinstance(value, list):
        return tuple(str(v) for v in value if v)
    return (value.strip(),) if isinstance(value, str) and value.strip() else ()


def parse(text: str) -> tuple[dict[str, Any], str]:
    if not (m := FRONT.match(text)):
        return {}, text
    meta: dict[str, Any] = {}
    current: str | None = None

    def strip(v: str) -> str:
        return s[1:-1] if len(s := v.strip()) >= 2 and s[0] == s[-1] and s[0] in ("'", '"') else s

    for raw in m[1].splitlines():
        if not (line := raw.strip()):
            continue
        if current and line.startswith("- "):
            meta.setdefault(current, []).append(strip(line[2:]))
        elif ":" not in raw:
            current = None
        else:
            key, _, rest = raw.partition(":")
            name, val = key.strip(), rest.strip()
            if not val:
                meta[name], current = [], name
            elif val.startswith("[") and val.endswith("]"):
                meta[name], current = [strip(p) for p in val[1:-1].split(",") if p.strip()], None
            else:
                meta[name], current = strip(val), None
    return {k: ("" if v == [] and k != "cites" else v) for k, v in meta.items()}, text[m.end() :]


def stamp(text: str, local_id: str | None, lane: str | None = None, *, kind: str = "", updated: str = "") -> str:
    defaults = [pair for pair in (("kind", kind), ("status", "open"), ("updated", updated), ("lane", lane)) if pair[1]]
    lines, body = (m[1].splitlines(), text[m.end() :]) if (m := FRONT.match(text)) else ([], text)
    fill, out, seen = dict(defaults), [], set()
    for line in lines:
        key, sep, rest = line.partition(":")
        name = key.strip() if sep and not line[:1].isspace() else ""
        if name == "id":
            out, seen = ([*out, f"id: {local_id}"], seen | {"id"}) if local_id else (out, seen)
        elif name in fill and (name != "status" or not rest.strip()):
            out, seen = [*out, f"{name}: {fill[name]}"], seen | {name}
        else:
            out, seen = [*out, line], seen | ({name} if name else set())
    if local_id and "id" not in seen:
        out.insert(0, f"id: {local_id}")
    out += [f"{k}: {v}" for k, v in defaults if k not in seen]
    return "---\n" + "\n".join(out) + "\n---\n" + body


def title_of(meta: Mapping[str, Any], body: str, fallback: str) -> str:
    return str(t).strip() if (t := meta.get("title")) else (m[1].strip() if (m := HEADING.search(body)) else fallback)


def slug_of(title: str) -> str:
    return SLUG.sub("-", title.lower()).strip("-")[:48]


def target_path(base: str, kind: str, local_id: str, title: str, lane: str | None) -> str:
    check(base, "context path", rel=True)
    check(local_id, "record id")
    if kind == "master-plan":
        return f"{base}/plans/master.md"
    if kind in NUMBERED:
        slug = slug_of(title)
        return f"{base}/{NUMBERED[kind][1]}/{f'{local_id}-{slug}' if slug else local_id}.md"
    if kind in FOLDERS:
        return f"{base}/{FOLDERS[kind]}/{local_id}.md"
    if kind in ("deviation", "notes"):
        leaf = f"{local_id}.md" if kind == "deviation" else "notes.md"
        return f"{base}/lanes/{check(lane or 'main', 'lane')}/{leaf}"
    if kind != "requirements" and f"{local_id}.md" not in ROOT_IDLESS:
        raise ValueError(f"{local_id}.md needs a kind: or an id:")
    return f"{base}/{local_id}.md"


def safe_dest(wt: Path, base: str, rel_path: str) -> Path:
    if not (valid_rel(base) and valid_rel(rel_path) and rel_path.startswith(f"{base}/")):
        raise Refused(f"{rel_path} escapes {base}")
    cur = wt
    for part in Path(rel_path).parts:
        if (cur := cur / part).is_symlink():
            raise Refused(f"{rel_path} traverses symlink {cur.relative_to(wt)}")
    wt_root, base_dir, dest = wt.resolve(), (wt / base).resolve(), (wt / rel_path).resolve()
    if not (base_dir.is_relative_to(wt_root) and dest.is_relative_to(base_dir) and dest != base_dir):
        raise Refused(f"{rel_path} resolves outside {base}")
    return dest


def qualifies(state: State, cites: tuple[str, ...], criterion: str | None = None) -> bool:
    return bool(criterion and str(criterion).strip()) or any(
        (local := ref.rpartition("/")[2]).startswith(("RQ", "RL", "AC"))
        or (local.startswith("CH") and (":" in local or "#" in local))
        or (isinstance(found := state.subjects.get(ref), Record) and found.kind == "ruling")
        for ref in cites
    )


def bound_lane(state: State, repo_name: str, project: str, lane_id: str | None = None) -> Lane | None:
    if lane_id and isinstance(found := state.subjects.get(lane_id), Lane):
        return found
    lanes = (ln for ln in state.of(Lane) if ln.context and split_context(ln.context)[0] == repo_name)
    return next((ln for ln in lanes if project_of(ln.context or "") == project), None)


def resolve_lane(state: State, subject: str, data: Mapping[str, Any], meta: Mapping[str, Any]) -> Lane | None:
    run = state.subjects.get(data.get("run") or "")
    candidates = [subject, run.lane if isinstance(run, Run) else None, data.get("lane"), meta.get("lane")]
    for cid in candidates:
        if cid and isinstance(lane := state.subjects.get(str(cid)), Lane) and lane.context:
            return lane
    bound = [ln for ln in state.of(Lane) if ln.context] if not any(candidates[:3]) else []
    return bound[0] if len(bound) == 1 else None


def wake_lanes(state: State, event: Event, lanes: Iterable[str]) -> Result:
    effects: list[Effect] = []
    for lid in sorted(set(lanes)):
        if lid in state.subjects:
            state, more = settle(deliver(state, lid, event), lid, event)
            effects += more
    return state, effects


def affected_lanes(state: State, repo_name: str, lane_id: str | None) -> list[str]:
    if lane_id and lane_id in state.subjects:
        return [lane_id]
    return [ln.id for ln in state.of(Lane) if ln.context and split_context(ln.context)[0] == repo_name]


def index_rows(state: State, ctx: str) -> list[str]:
    prefix, rows = f"{project_of(ctx)}/", []
    for r in sorted((r for r in state.of(Record) if r.commit and r.id.startswith(prefix)), key=lambda r: r.id):
        line = f"{r.id} [{r.kind} {r.status}] {r.title}" + (f" cites:{','.join(r.cites)}" if r.cites else "")
        rows.append(line if len(line) <= 120 else f"{line[:119]}…")
    return rows


async def owner_words(ctx: str) -> dict[str, str]:
    repo_name, base = split_context(ctx)
    if (target := REPOS.get(repo_name)) is None or (clone := target.clone) is None:
        return {}
    listing = ("ls-tree", "--name-only", "origin/HEAD", f"{base}/constraints/")
    code, listed = await spawned("git", "-C", str(clone), *listing)
    paths = [f"{base}/RULES.md", f"{base}/brief.md", *(listed.split() if code == 0 else [])]
    shown = await asyncio.gather(*(spawned("git", "-C", str(clone), "show", f"origin/HEAD:{path}") for path in paths))
    return {path.removeprefix(f"{base}/"): text.strip() for path, (code, text) in zip(paths, shown) if code == 0}


async def notes_for(ctx: str, lane: str) -> dict[str, str]:
    repo_name, base = split_context(ctx)
    if (target := REPOS.get(repo_name)) is None or (clone := target.clone) is None:
        return {}
    path, git = f"{base}/lanes/{lane}/notes.md", ("git", "-C", str(clone))
    (_, commit), (code, text) = await asyncio.gather(
        spawned(*git, "rev-parse", "origin/HEAD"), spawned(*git, "show", f"origin/HEAD:{path}")
    )
    return {"read": commit.strip(), "text": text} if code == 0 else {}


async def rules_for(ctx: str) -> str:
    words = await owner_words(ctx)
    told = [f"`{path}`, the owner's words verbatim:\n\n{text}" for path, text in words.items() if path != "RULES.md"]
    return "\n\n".join(filter(None, [words.get("RULES.md", ""), *told]))


def deliverable_of(ask: Ask) -> str:
    configured = (d[ask.lane] for r in REPOS.values() if ask.lane in (d := r.config.get("deliverables", {})))
    return ask.deliverable or next(configured, "")


def queued_ops(state: State, lane: str | None = None) -> list[Pending]:
    ops = (p for p in state.of(Pending) if p.queued is not None and (lane is None or p.lane == lane))
    return sorted(ops, key=lambda p: int(p.id.removeprefix("ctx-op-")))


@on("lane.configured")
def configured(state: State, event: Event) -> Result:
    data, existing, new_ctx = event.data, state.subjects.get(event.subject), event.data.get("context")
    fresh = Lane(id=event.subject, wait=OWNER, channel=model.dashboard(event.subject))
    old = existing if isinstance(existing, Lane) else fresh
    same_ctx = old is existing and (new_ctx is None or old.context == new_ctx)
    lane = replace(
        old,
        model=data.get("model") or old.model,
        context=new_ctx or old.context,
        indexed=old.indexed if same_ctx else None,
        indexed_rev=old.indexed_rev if same_ctx else 0,
        channel=data.get("channel") or old.channel,
        brief=data.get("brief", old.brief),
        briefed=len(old.ledger) if "brief" in data else old.briefed,
        curated=event.at if data.get("fresh") else old.curated,
        context_held=data.get("context_held", old.context_held),
    )
    state = state.put(lane)
    made = [Effect("channel.create", {"lane": lane.id})] if lane.context and lane.channel.startswith(model.WEB) else []
    for d in (d for d in state.live(Decision) if d.lane == lane.id and old is existing and old.channel != lane.channel):
        state, more = publish(state, event, addressed(state, event, f"post-{event.seq}.{d.id}", d.id, d.doc))
        made += more
    for p in () if lane.context_held else queued_ops(state, lane.id):
        recs = [
            replace(r, status="pending")
            for rid, _ in p.records
            if isinstance(r := state.subjects.get(rid), Record) and r.status == "queued" and r.op in (None, p.id)
        ]
        state = state.put(*recs, replace(p, queued=None, effect=f"{event.seq}.{len(made)}"))
        made.append(Effect("context.write", dict(p.queued)))
    failed_bind = [
        p
        for p in state.of(Pending)
        if p.op == "context.read" and p.lane == lane.id and p.error and p.wait is None and p.path
    ]
    if not lane.context or (same_ctx and not (lane.indexed is None and failed_bind)):
        return state, made
    if same_ctx:
        state = state.drop(*(p.id for p in failed_bind))
    repo_name, base = split_context(lane.context)
    project = Path(base).name
    op, eff = make_read(state, repo_name, f"ctx-op-{event.seq}", base=base, lane=lane.id)
    state, effects = state.put(op), [*made, eff]
    orphans = [
        r
        for r in state.live(Record)
        if r.kind == "deviation" and r.lane in (None, lane.id) and r.id.startswith(f"{project}/")
    ]
    if not orphans:
        return state, effects
    state = state.put(*(replace(r, lane=lane.id, wait=until(lane.id)) for r in orphans))
    state, more = settle(deliver(state, lane.id, event), lane.id, event)
    return state, [*effects, *more]


RULES["lane.configured"] = lambda s, subject, data: (
    f"unknown model {m}: expected one of {', '.join(MODELS)}"
    if (m := data.get("model")) is not None and m not in MODELS
    else "context must be owner/repo:path"
    if (c := data.get("context")) is not None and not (split_context(c)[0] and valid_rel(split_context(c)[1]))
    else "context_held must be a boolean"
    if (h := data.get("context_held")) is not None and not isinstance(h, bool)
    else f"{subject} has no bound context"
    if h is not None and not (data.get("context") or (isinstance(ln := s.get(subject), Lane) and ln.context))
    else None
)


def owns(r: Record, op: str | None = None, pr: int | None = None, cl: Any = None, rn: str | None = None) -> bool:
    if (want := cl.get("repo") if cl is not None else rn) and r.repo not in ("", want):
        return False
    if cl is not None or pr is not None:
        return r.pr == (cl["pr"] if cl is not None else pr)
    return (r.op == op if r.op else r.pr is None) if op else r.pr is None


def snap(r: Record, entry: Mapping[str, Any] | None = None, run: Any = ...) -> dict[str, Any]:
    st, ti = (entry["status"], entry["title"]) if entry else ("open" if r.status == "pending" else r.status, r.title)
    ln, ci = (entry.get("lane") or r.lane, tuple(entry.get("cites") or ())) if entry else (r.lane, r.cites)
    return {"status": st, "lane": ln, "title": ti, "cites": ci, "run": r.run if run is ... else run}


def release_pending(
    state: State, ids: Iterable[str], status: str, **kw: Any
) -> tuple[State, bool, dict[str, dict[str, str]]]:
    op, pr, clm, rn = kw.get("op"), kw.get("pr"), kw.get("claimed") or {}, kw.get("repo")
    drop_pr, head, rev = kw.get("drop_pr", False), kw.get("head"), int(kw.get("rev") or 0)
    recs, sync = [], ({} if kw.get("sync") is None else kw["sync"])
    for i in ids:
        cl = clm.get(i)
        if not (isinstance(r := state.subjects.get(i), Record) and r.status == "pending" and owns(r, op, pr, cl, rn)):
            continue
        commit = head if head and cl is not None and (cl["state"] == "MERGED" or not r.commit) else r.commit
        new_rev = max(r.rev, rev) if commit == head and head else r.rev
        upd = dict(r.prior) | {"pr": None} if r.prior else {"status": status, "pr": None if drop_pr else r.pr}
        recs.append(nr := replace(r, **upd, prior=None, op=None, commit=commit, rev=new_rev))
        sr = r.repo or (cl.get("repo") if cl else rn)
        if nr.pr is None and sr and (r.commit or r.prior or drop_pr or r.kind not in NUMBERED):
            sync.setdefault(sr, {})[r.path] = r.id.partition("/")[0]
    return (state.put(*recs), True, sync) if recs else (state, False, sync)


def make_read(state: State, rn: str, oid: str, **kw: Any) -> tuple[Pending, Effect]:
    base, lane, paths, tries = kw.get("base"), kw.get("lane"), kw.get("paths"), kw.get("tries", 0)
    data: dict[str, Any] = {"repo": rn, "op": oid}
    if base is not None:
        data |= {"base": base, "project": Path(base).name} | ({"lane": lane} if lane else {})
    elif paths is not None:
        data |= {"paths": dict(paths)} | ({"lane": lane} if lane else {})
    else:
        prev = sorted({ln.indexed for ln in state.of(Lane) if ln.indexed and split_context(ln.context or "")[0] == rn})
        for k, v in (("commit", kw.get("commit")), ("number", kw.get("number")), ("since", prev)):
            if v is not None and v != "" and v != []:
                data[k] = v
    recs = tuple(sorted(paths.items())) if paths else ()
    return Pending(
        id=oid, wait=None, op="context.read", repo=rn, lane=lane, path=base, records=recs, tries=tries
    ), Effect("context.read", data)


def sync_reads(
    state: State, event: Event, sync: Mapping[str, Mapping[str, str]], lane: str | None = None, offset: int = 0
) -> Result:
    effects: list[Effect] = []
    for rn, paths in sorted((k, v) for k, v in sync.items() if k and v):
        op, eff = make_read(state, rn, f"ctx-op-{event.seq}.{offset + len(effects)}", lane=lane, paths=paths)
        state, effects = state.put(op), [*effects, eff]
    return state, effects


def next_id(state: State, project: str, prefix: str, width: int) -> str:
    head = f"{project}/{prefix}"
    nums = [int(m[1]) for r in state.of(Record) if r.id.startswith(head) and (m := DIGITS.fullmatch(r.id[len(head) :]))]
    return f"{prefix}{max(nums, default=0) + 1:0{width}d}"


def resolve_one(
    state: State, subject: str, data: Mapping[str, Any], seq: int = 0, ids: State | None = None
) -> dict[str, Any]:
    text, raw_name, read = data.get("text", ""), data.get("name"), str(data.get("read") or "").strip()
    if isinstance(raw_name, str) and ("/" in raw_name or "\\" in raw_name):
        raise ValueError(f"invalid record name: {raw_name!r}")
    meta, body = parse(text)
    if (lane := resolve_lane(state, subject, data, meta)) is None or not lane.context:
        raise ValueError("no lane with a bound context: bind one with ccu lane <lane> --context <repo>:<path>")
    repo_name, base = split_context(lane.context)
    project = Path(check(base, "context path", rel=True)).name
    raw_id = check(raw, "record id") if (raw := str(meta.get("id") or "").strip()) else ""
    dv = DV_ID.fullmatch(raw_id)
    rec_lane = check((dv[1] if dv else str(meta.get("lane") or "").strip()) or lane.id, "lane")
    meta_kind = str(meta.get("kind") or "").strip()
    kind = PREFIXES.get(raw_id[:2], meta_kind) or (
        "master-plan" if raw_id == "master" else "requirements" if not raw_id and raw_name == "requirements.md" else ""
    )
    if kind == "edge" and not raw_id:
        raise ValueError("edge records require an id")
    stem = Path(raw_name).stem if isinstance(raw_name, str) and raw_name else ""
    fm = NUM_FILE.fullmatch(stem)
    file_id = fm[1] if fm and PREFIXES.get(fm[1][:2]) in NUMBERED else stem if DV_ID.fullmatch(stem) else ""
    if file_id and raw_id and file_id != raw_id:
        raise ValueError(f"filename {raw_name!r} conflicts with id {raw_id!r}")
    if file_id and not raw_id and (kind in NUMBERED or kind == "deviation"):
        raise ValueError(f"numbered filename {raw_name!r} requires matching id: {file_id}")
    fixed = {"master-plan": "master", "notes": f"notes-{rec_lane}", "requirements": "requirements"}
    derived = fixed.get(kind) or (f"RS-{rec_lane}" if kind == "research" and not raw_id else raw_id)
    existing, probe = state.subjects.get(f"{project}/{derived}") if derived else None, False
    if isinstance(existing, Record):
        local_id, rel_path, kind = derived, existing.path, existing.kind or kind
        title = title_of(meta, body, local_id)
        if not (valid_rel(rel_path) and rel_path.startswith(f"{base}/")):
            raise ValueError(f"{rel_path} escapes {base}")
        if meta_kind and existing.kind and meta_kind != existing.kind:
            raise ValueError(f"kind {meta_kind!r} conflicts with {existing.id} ({existing.kind})")
        if file_id and Path(raw_name).name != Path(rel_path).name:
            raise ValueError(f"filename {raw_name!r} does not match {existing.id} at {rel_path}")
        if kind in NUMBERED:
            stored_stem = Path(rel_path).stem
            path_slug = stored_stem[len(local_id) + 1 :] if stored_stem.startswith(f"{local_id}-") else ""
            old_slug = slug_of(existing.title) if existing.title and existing.title != local_id else ""
            allowed = {s for s in (path_slug, old_slug) if s}
            if allowed and slug_of(title) not in allowed:
                raise ValueError(f"title {title!r} conflicts with {existing.id} at {rel_path}")
        if raw_id and (kind in NUMBERED or kind == "deviation") and existing.status in ("pending", "queued"):
            live_w = (s for s in state.of(Pending) if s.op == "context.write" and not s.error)
            busy = any(i == existing.id for s in live_w for i, _ in s.records)
            if existing.status == "queued" or busy or not read or existing.pr is None:
                ref = (
                    f" (PR #{existing.pr})"
                    if existing.pr is not None
                    else " (PR unknown)"
                    if not busy and existing.status == "pending"
                    else ""
                )
                tail = (
                    ""
                    if existing.status == "queued" or busy or existing.pr is None
                    else "; pass --read <commit> if already merged or closed"
                )
                raise ValueError(f"{existing.id} already has a {existing.status} put{ref}{tail}")
            probe = True
    else:
        if kind in NUMBERED or (kind == "deviation" and not raw_id):
            if lane.indexed is None:
                raise PermissionError(f"{lane.id} has not finished indexing {lane.context}")
            if raw_id and kind in NUMBERED:
                raise ValueError(
                    f"{project}/{raw_id} is not indexed; wait for indexing before updating it,"
                    f" or omit id: only to create a new {kind}"
                )
            prefix, width = (NUMBERED[kind][0], NUMBERED[kind][2]) if kind in NUMBERED else (f"DV-{rec_lane}-", 2)
            local_id = next_id(ids or state, project, prefix, width)
        elif derived:
            local_id = check(derived, "record id")
        else:
            local_id = check(Path(raw_name or f"rec-{seq}").stem, "record id")
        title = title_of(meta, body, local_id)
        rel_path = target_path(base, kind, local_id, title, rec_lane)
    head = {"lane": lane, "repo": repo_name, "base": base, "id": f"{project}/{local_id}", "local": local_id}
    mid = {"kind": kind, "path": rel_path, "title": title, "rec_lane": rec_lane, "probe": probe}
    return head | mid | {"existing": existing, "meta": meta, "text": text}


def resolve_put(state: State, subject: str, data: Mapping[str, Any], seq: int = 0) -> list[dict[str, Any]]:
    raw_files = data.get("files")
    if raw_files is not None and (not isinstance(raw_files, list) or not raw_files):
        raise ValueError("context.put files must be a non-empty list")
    shared = {k: data[k] for k in ("run", "lane", "read") if data.get(k)}
    items = [shared | item for item in raw_files] if raw_files is not None else [dict(data)]
    work, out, paths, ids = state, [], set(), set()
    for i, item in enumerate(items):
        p = resolve_one(state, subject, item, seq + i, work)
        if out and (p["repo"], p["base"]) != (out[0]["repo"], out[0]["base"]):
            raise ValueError("context.put files must target one context directory")
        if p["path"] in paths:
            raise ValueError(f"duplicate target path in context.put: {p['path']}")
        if p["id"] in ids:
            raise ValueError(f"duplicate record id in context.put: {p['id']}")
        paths.add(p["path"])
        ids.add(p["id"])
        out.append(p)
        work = work.put(Record(id=p["id"], wait=None, kind=p["kind"], path=p["path"], title="", status="pending"))
    return out


def op_base(seq: int, op: str, p: Any, ev: Event | None = None) -> dict[str, Any]:
    if isinstance(p, Pending) and p.record:
        recs, st = [{"id": i, "path": pt} for i, pt in p.records], "queued" if p.queued is not None else "pending"
        out = {"seq": seq, "op": op, "id": p.record, "path": p.path, "status": st}
        return out | ({"records": recs} if len(recs) > 1 else {})
    if ev is None or ev.kind not in ("context.written", "context.failed"):
        return {"seq": seq, "op": op}
    d = ev.data
    recs = [{"id": i, "path": pt} for i, pt in zip(d.get("ids") or (), d.get("paths") or ())]
    info = {"id": d.get("id") or ev.subject} | ({"path": d["path"]} if d.get("path") else {})
    return {"seq": seq, "op": op} | info | ({"records": recs} if recs else {})


def settled(op: str, ev: Event, state: State | None = None) -> dict[str, Any] | None:
    k, d = ev.kind, ev.data
    if k == "context.written" and d.get("op") == op:
        return {"pr": d.get("pr")}
    p = failed_op(state, ev) if state is not None and k == "effect.failed" else None
    mine = p.id == op if p is not None else (d.get("op") == op or ev.subject.startswith(f"{op[7:]}."))
    ef = k == "effect.failed" and d.get("kind") == "context.write" and mine
    if ef or (k == "context.failed" and d.get("op_id") == op):
        return {"failed": str(d.get("error") or "context.write failed")}
    return None


def put_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    try:
        resolve_put(State(subjects=subjects), subject, data)
    except (ValueError, PermissionError) as error:
        return str(error)
    return None


RULES["context.put"] = put_rule


@on("context.put")
def put(state: State, event: Event) -> Result:
    if (seq := event.data.get("cci")) is not None:
        stream = state["cci:context"]
        if seq <= stream.cursor:
            return state, []
        state = state.put(replace(stream, cursor=seq))
    items = resolve_put(state, event.subject, event.data, event.seq)
    day, first, op_id = datetime.fromtimestamp(event.at, UTC).date().isoformat(), items[0], f"ctx-op-{event.seq}"
    held, rec_status = first["lane"].context_held, "queued" if first["lane"].context_held else "pending"
    run_id, files, records = event.data.get("run"), [], []
    for p in items:
        ex, rel_path, probe = p["existing"], p["path"], p["probe"]
        cites = as_cites(p["meta"].get("cites"))
        skip = rel_path.rpartition("/")[0] == p["base"] and Path(rel_path).name in ROOT_IDLESS
        lid = None if p["kind"] in IDLESS_KINDS else p["local"]
        text = p["text"] if skip else stamp(p["text"], lid, p["rec_lane"], kind=p["kind"], updated=day)
        if not skip and not probe:
            has = isinstance(ex, Record) and bool(ex.commit)
            base_r = ex if has else Record(id=p["id"], wait=None, kind=p["kind"], path=rel_path, title="", status="")
            upd = {
                "title": p["title"],
                "status": rec_status,
                "cites": cites,
                "lane": first["lane"].id,
                "repo": p["repo"],
            }
            records.append(
                replace(base_r, **upd, pr=None, run=run_id, prior=(ex.prior or snap(ex)) if has else None, op=op_id)
            )
        extra = {"pending": {"repo": ex.repo or p["repo"], "pr": ex.pr}} if probe else {}
        extra |= {"cites": list(cites)} if cites else {}
        files.append({"id": p["id"], "path": rel_path, "text": text, "title": p["title"]} | extra)
    recs = tuple((p["id"], p["path"]) for p in items)
    single = {"text": files[0]["text"]} | {k: files[0][k] for k in ("pending", "cites") if k in files[0]}
    head = {k: first[k] for k in ("repo", "base", "path", "id", "title")} | {"lane": first["lane"].id, "op": op_id}
    tail = {"read": event.data.get("read", "")} | ({"run": run_id} if run_id is not None else {})
    payload: dict[str, Any] = head | tail | ({"files": files} if len(files) > 1 else single)
    op = Pending(
        id=op_id,
        wait=None,
        op="context.write",
        repo=first["repo"],
        lane=first["lane"].id,
        record=first["id"],
        path=first["path"],
        records=recs,
        queued=payload if held else None,
    )
    return state.put(*records, op), ([] if held else [Effect("context.write", payload)])


@on("context.written")
def written(state: State, event: Event) -> Result:
    d, ids = event.data, event.data.get("ids") or (event.subject,)
    if (op_id := d.get("op")) and op_id in state.subjects:
        state = state.drop(op_id)
    claimed, found, edits = d.get("claimed") or {}, d.get("found") or {}, d.get("edits") or {}
    rn, head, rev = d.get("repo") or "", d.get("head"), int(d.get("rev") or 0)
    if raw := d.get("pr"):
        pr, lane, recs = int(str(raw).rstrip("/").rpartition("/")[2]), d.get("lane"), []
        for i in ids:
            r, cl = state.subjects.get(i), claimed.get(i)
            if not (isinstance(r, Record) and r.status == "pending" and owns(r, op_id, None, cl, rn)):
                continue
            ext: dict[str, Any] = {}
            if cl is not None:
                ed, base = edits.get(i), found.get(i)
                ext = {"lane": lane or r.lane, "op": op_id}
                if ed:
                    ext |= {"title": ed["title"], "cites": tuple(ed.get("cites") or ()), "run": d.get("run")}
                if cl["state"] == "MERGED" or (cl["state"] == "CLOSED" and r.commit and base):
                    kr = r.run if cl["state"] == "MERGED" else (r.prior.get("run") if r.prior else None)
                    ext |= {
                        "prior": snap(r, base, kr) if base else (r.prior or snap(r)),
                        "commit": head or r.commit,
                        "rev": max(r.rev, rev) if head else r.rev,
                    }
            recs.append(replace(r, pr=pr, **ext))
        return (state.put(*recs) if recs else state), []
    if not d.get("unchanged"):
        return state, []
    wake, sync, noop = set(), {}, d.get("noop")
    for i in ids:
        r, cl = state.subjects.get(i), claimed.get(i)
        if not (isinstance(r, Record) and r.status == "pending" and owns(r, op_id, None, cl, rn)):
            continue
        if item := found.get(i):
            rep, pr_c = r.repo or (cl.get("repo") if cl else rn), r.prior
            ln = bound_lane(state, rep, item["project"], item.get("lane"))
            cur = (item["status"], item["title"], tuple(item.get("cites") or ()), ln.id if ln else item.get("lane"))
            same = pr_c is not None and cur == tuple(pr_c.get(k) for k in ("status", "title", "cites", "lane"))
            is_noop = bool(noop) if noop is not None else same
            commit = r.commit if cl is None and r.commit and is_noop else head or r.commit
            rec_rev = r.rev if commit == r.commit and not head else max(r.rev, rev)
            if cl and cl["state"] == "MERGED":
                rec_run = r.run
            else:
                rec_run = pr_c["run"] if is_noop and pr_c and "run" in pr_c else (None if cl else r.run)
            state, woke = apply_entry(state, rep, commit, item, event.at, rec_run, rev=rec_rev)
            wake |= {woke} if woke else set()
        else:
            kw = {"op": op_id, "claimed": claimed, "repo": rn, "drop_pr": True, "head": head, "rev": rev, "sync": sync}
            state, _, _ = release_pending(state, (i,), "open", **kw)
    state, effects = wake_lanes(state, event, wake)
    state, more = sync_reads(state, event, sync, d.get("lane"), len(effects))
    return state, [*effects, *more]


def check_failed(state: State, repo_name: str, data: Mapping[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    closed = data.get("event") == "pull_request" and data.get("state") == "closed"
    required = repo(repo_name).config.get("required", ())
    red = {k: v for k, v in (data.get("check") or {}).items() if k in required and v in RED - {"cancelled"}}
    if not ((closed or red) and (numbers := set(data.get("numbers") or ()))):
        return []
    by_pr: dict[int, list[Record]] = {}
    for rec in sorted(state.of(Record), key=lambda r: r.id):
        if rec.repo == repo_name and rec.status == "pending" and rec.pr is not None and rec.pr in numbers:
            by_pr.setdefault(rec.pr, []).append(rec)
    detail = ", ".join(f"{k}: {v}" for k, v in sorted(red.items()))
    op = "context.closed" if closed else "context.check"
    return [
        (
            recs[0].id,
            {
                "op": op,
                "id": recs[0].id,
                "path": recs[0].path,
                "repo": repo_name,
                "lane": recs[0].lane,
                "pr": pr,
                "error": f"PR #{pr} closed without merging" if closed else f"PR #{pr} check failed ({detail})",
                **({"ids": [r.id for r in recs], "paths": [r.path for r in recs]} if len(recs) > 1 else {}),
            },
        )
        for pr, recs in sorted(by_pr.items())
    ]


@on("context.merged")
def merged(state: State, event: Event) -> Result:
    op, eff = make_read(
        state, event.subject, f"ctx-op-{event.seq}", commit=event.data["commit"], number=event.data.get("number")
    )
    return state.put(op), [eff]


def fail_op(state: State, op: Pending, at: float, err: str) -> State:
    if op.op == "context.read":
        if op.error:
            return state
        wait = Wait(deadline=at + READ_RETRY * (op.tries + 1)) if op.tries < READ_TRIES else None
        return state.put(replace(op, wait=wait, error=err or "failed"))
    return state.put(replace(op, error=err or "failed"))


def retry_read(state: State, event: Event, op: Pending) -> Result:
    if op.op != "context.read":
        return state.put(replace(op, wait=None)), []
    nxt, eff = make_read(
        state,
        op.repo,
        f"ctx-op-{event.seq}",
        base=op.path,
        lane=op.lane,
        paths=dict(op.records) or None,
        tries=op.tries + 1,
    )
    return state.drop(op.id).put(nxt), [eff]


def failed_op(state: State, event: Event) -> Pending | None:
    kind, subj = event.data.get("kind"), event.subject
    ref = event.data.get("refused")
    ref_op = ref["op"] if isinstance(ref, Mapping) and isinstance(ref.get("op"), str) else None
    by_eff = next((p for p in state.of(Pending) if p.effect == subj and kind in (None, p.op)), None)
    for cid in (event.data.get("op"), ref_op):
        if cid and isinstance(op := state.subjects.get(cid), Pending) and kind in (None, op.op):
            return op
    if by_eff is not None:
        return by_eff
    for cid in (f"ctx-op-{subj}", f"ctx-op-{subj.partition('.')[0]}"):
        if isinstance(op := state.subjects.get(cid), Pending) and kind in (None, op.op):
            return op
    return None


@on("context.failed")
def ctx_failed(state: State, event: Event) -> Result:
    data = event.data
    op = state.subjects.get(op_id) if (op_id := data.get("op_id")) else None
    if isinstance(op, Pending) and op.op == "context.read":
        state = fail_op(state, op, event.at, str(data.get("error") or ""))
    elif op_id and op_id in state.subjects:
        state = state.drop(op_id)
    ids = data.get("ids") or ([data["id"]] if data.get("id") else ())
    pr, drop_pr = data.get("pr"), data.get("op") == "context.closed"
    state, changed, sync = release_pending(state, ids, "failed", op=op_id, pr=pr, repo=data["repo"], drop_pr=drop_pr)
    for cid, closed_info in (data.get("closed") or {}).items():
        cr, cpr = closed_info if isinstance(closed_info, (list, tuple)) else (data["repo"], closed_info)
        state, more_c, _ = release_pending(state, (cid,), "failed", pr=cpr, repo=cr, drop_pr=True, sync=sync)
        changed = changed or more_c
    if not (changed or pr is None):
        return state, []
    state, effects = wake_lanes(state, event, affected_lanes(state, data["repo"], data.get("lane")))
    state, more = sync_reads(state, event, sync, data.get("lane"), len(effects))
    return state, [*effects, *more]


prev_failed = HANDLERS["effect.failed"]


@on("effect.failed")
def effect_failed(state: State, event: Event) -> Result:
    state, effects = prev_failed(state, event)
    if not isinstance(op := failed_op(state, event), Pending):
        return state, effects
    state = fail_op(state, op, event.at, str(event.data.get("error") or ""))
    ids = ([r for r, _ in op.records] or ([op.record] if op.record else ())) if op.op == "context.write" else ()
    state, _, sync = release_pending(state, ids, "failed", op=op.id, repo=op.repo)
    state, more = wake_lanes(state, event, affected_lanes(state, op.repo, op.lane))
    state, syncs = sync_reads(state, event, sync, op.lane, len(effects) + len(more))
    return state, [*effects, *more, *syncs]


def apply_entry(
    state: State, rn: str, sha: str, item: Mapping[str, Any], at: float, run_id: str | None, *, rev: int = 0
) -> tuple[State, str | None]:
    project, rid, status = item["project"], item["id"], item["status"]
    kind, cites = PREFIXES.get(rid.partition("/")[2][:2], item["kind"]), tuple(item.get("cites") or ())
    lane, existing = bound_lane(state, rn, project, item.get("lane")), state.subjects.get(rid)
    ok_dev = kind == "deviation" and status == "open" and qualifies(state, cites, item.get("criterion"))
    wait = until(lane.id) if ok_dev and lane is not None else None
    rec = Record(id=rid, wait=wait, kind=kind, path=item["path"], title=item["title"], status=status)
    rec = replace(
        rec,
        cites=cites,
        lane=lane.id if lane else item.get("lane"),
        commit=sha,
        repo=rn,
        run=run_id,
        rev=max(existing.rev if isinstance(existing, Record) else 0, rev),
    )
    state = state.put(rec)
    if kind == "ruling" and status != "superseded":
        s = item.get("supersedes")
        sup = (f"ruling-{project}/{s}" if "/" not in s else f"ruling-{s}") if s and not s.startswith("ruling-") else s
        words, scope = item.get("words") or rec.title, lane.id if lane is not None else project
        ruling = Ruling(
            id=f"ruling-{rid}",
            wait=None,
            words=words,
            at=at,
            supersedes=sup,
            scope=scope,
            source=item.get("source", ""),
        )
        state = state.put(ruling)
    elif kind == "ruling" and f"ruling-{rid}" in state.subjects:
        state = state.drop(f"ruling-{rid}")
    return state, (lane.id if wait and lane and not (isinstance(existing, Record) and existing.open) else None)


@on("context.indexed")
def indexed(state: State, event: Event) -> Result:
    repo_name, commit, data, wake = event.subject, event.data["commit"], event.data, set()
    if (op_id := data.get("op")) and op_id in state.subjects:
        state = state.drop(op_id)
    base, proj, rev = data.get("base"), data.get("project"), int(data.get("rev") or 0)
    merged_prs = {int(x) for x in (*(data.get("merged") or ()), data.get("number")) if x is not None}
    closed_prs = {int(x) for x in (data.get("closed") or ()) if x is not None} - merged_prs
    settled, removed_paths = closed_prs | merged_prs, set(data.get("removed") or ())
    upserted = {item["id"] for item in data["records"]}
    pfx = f"{base.strip('/')}/" if base else ""
    recovered_bases = set(data.get("recovered_bases") or ())
    drop_ids: list[str] = []
    for rec in state.of(Record):
        if rec.id in upserted or rec.repo not in ("", repo_name):
            continue
        locked = rec.status == "queued" or (
            rec.status == "pending" and not (rec.repo in ("", repo_name) and rec.pr in settled)
        )
        ln = bound_lane(state, repo_name, rec.id.partition("/")[0], rec.lane)
        obsolete = bool(rev and (rec.rev > rev or (ln is not None and ln.indexed_rev > rev)))
        gone = rec.path in removed_paths or bool(pfx and rec.commit and rec.path.startswith(pfx))
        if not locked and not obsolete and gone:
            drop_ids += [rec.id, *([f"ruling-{rec.id}"] if f"ruling-{rec.id}" in state.subjects else [])]
    state = state.drop(*drop_ids) if drop_ids else state
    for item in data["records"]:
        ex = state.subjects.get(item["id"])
        ln = bound_lane(state, repo_name, item["project"], item.get("lane"))
        if rev and ((isinstance(ex, Record) and ex.rev > rev) or (ln is not None and ln.indexed_rev > rev)):
            continue
        if isinstance(ex, Record) and (
            ex.status == "queued" or (ex.status == "pending" and not (ex.repo in ("", repo_name) and ex.pr in settled))
        ):
            continue
        was_closed = (
            isinstance(ex, Record) and ex.status == "pending" and ex.repo in ("", repo_name) and ex.pr in closed_prs
        )
        rec_run = (ex.prior.get("run") if ex.prior else None) if was_closed else getattr(ex, "run", None)
        state, woke = apply_entry(state, repo_name, commit, item, event.at, rec_run, rev=rev)
        if woke:
            wake.add(woke)
    for pr in sorted(closed_prs):
        rel = [r.id for r in state.of(Record) if r.repo in ("", repo_name) and r.status == "pending" and r.pr == pr]
        state, _, _ = release_pending(state, rel, "failed", pr=pr, drop_pr=True)
    covered_bases = ({base.strip("/")} if base else set()) | recovered_bases
    seen = set(data.get("synced") or ()) | {item["path"] for item in data["records"]} | removed_paths
    repo_lanes = [ln for ln in state.of(Lane) if ln.context and split_context(ln.context)[0] == repo_name]
    repo_stale = bool(rev and any(ln.indexed_rev > rev for ln in repo_lanes))
    for marker in [p for p in state.of(Pending) if p.op == "context.read" and p.repo == repo_name and p.error]:
        if marker.records:
            left = tuple((p, prj) for p, prj in marker.records if p not in seen and not (pfx and p.startswith(pfx)))
            if left != marker.records:
                state = state.put(replace(marker, records=left)) if left else state.drop(marker.id)
        elif marker.path:
            mb = marker.path.strip("/")
            b_stale = bool(
                rev and any(ln.indexed_rev > rev for ln in repo_lanes if split_context(ln.context or "")[1] == mb)
            )
            if mb in covered_bases and not b_stale:
                state = state.drop(marker.id)
        elif not data.get("scoped") and base is None and not repo_stale:
            state = state.drop(marker.id)
    full_root = f"{fr.strip('/')}/" if (fr := data.get("full_root")) else ""
    for lane in () if data.get("scoped") else list(repo_lanes):
        parts = split_context(lane.context or "")
        full = (
            parts[1] in covered_bases
            or bool(full_root and parts[1].startswith(full_root))
            or bool(proj and not base and Path(parts[1]).name == proj)
        )
        if (full or (base is None and lane.indexed is not None)) and not (rev and lane.indexed_rev > rev):
            state = state.put(replace(lane, indexed=commit, indexed_rev=max(lane.indexed_rev, rev)))
    return wake_lanes(state, event, wake)


def recover_reads(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    if event.kind not in ("daemon.started", "host.woke", "github.missed"):
        return after, effects
    busy = {p.repo for p in after.of(Pending) if p.op == "context.read" and (not p.error or p.wait is not None)}
    by_repo: dict[str, list[Pending]] = {}
    for p in after.of(Pending):
        if p.op == "context.read" and p.error and p.wait is None and p.repo not in busy:
            by_repo.setdefault(p.repo, []).append(p)
    more: list[Effect] = []
    for rn, ops in sorted(by_repo.items()):
        paths = {p: prj for o in ops for p, prj in o.records}
        bases = {o.path.strip("/"): o.lane for o in ops if o.path}
        post = any(not o.path and not o.records for o in ops)
        oid = f"ctx-op-{event.seq}.{len(effects) + len(more)}"
        if not post and len(bases) == 1 and not paths:
            ((b, ln),) = bases.items()
            op, eff = make_read(after, rn, oid, base=b, lane=ln, tries=READ_TRIES)
            after = after.drop(*(o.id for o in ops))
        elif not post and not bases and paths:
            op, eff = make_read(
                after, rn, oid, lane=next((o.lane for o in ops if o.lane), None), paths=paths, tries=READ_TRIES
            )
            after = after.drop(*(o.id for o in ops))
        else:
            op, eff = make_read(after, rn, oid, tries=READ_TRIES)
            # Keep base/path markers in state for context.read to absorb; drop duplicate post-merge markers.
            after = after.drop(*(o.id for o in ops if not o.path and not o.records))
        after, more = after.put(op), [*more, eff]
    return after, [*effects, *more]


def cited(doc: Mapping[str, Any]) -> tuple[str, ...]:
    about = (doc["about"],) if isinstance(doc.get("about"), str) and doc["about"] else ()
    return tuple(dict.fromkeys((*about, *(target for target, _ in REF.findall(json.dumps(doc))))))


def deviations(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    citing: dict[str, list[str]] = {}
    for d in after.live(Decision):
        for id in cited(d.doc):
            citing.setdefault(id, []).append(d.id)
    for rec in after.of(Record):
        ok = rec.open or (rec.status == "open" and (rec.id in citing or qualifies(after, rec.cites)))
        if rec.kind != "deviation" or not ok:
            continue
        lane_open = bool(rec.lane and rec.lane in after.subjects and after[rec.lane].open)
        want = until(*citing[rec.id]) if rec.id in citing else until(rec.lane) if lane_open else None
        after = after.put(replace(rec, wait=want)) if rec.wait != want else after
    return after, effects


AFTER.append(deviations)
AFTER.append(recover_reads)
WAKE[Pending] = retry_read


async def git(clone: Path, *args: str) -> str:
    code, said = await spawned("git", "-C", str(clone), *args)
    if code:
        raise RuntimeError(f"git {' '.join(args)}: {said.strip() or f'exited {code}'}")
    return said


async def fetch(clone: Path, ref: str = "HEAD", *, track: bool = True, timeout: float | None = None) -> str:
    """Return origin's REF, fetched into a ref only this call writes, so another fetch of the clone, ccu's or another
    tool's, holds no lock this fetch can fail on. origin's REF then moves forward to it only from the value read."""
    into, g = f"refs/ccu/fetch/{uuid.uuid4().hex}", ("git", "-C", str(clone))
    try:
        op = git(clone, "fetch", "-q", "--no-tags", "--no-write-fetch-head", "--refmap=", "origin", f"+{ref}:{into}")
        await (op if timeout is None else asyncio.wait_for(op, timeout))
        sha = (await git(clone, "rev-parse", into)).strip()
    except TimeoutError as e:
        if timeout is None or str(e):
            raise
        raise TimeoutError(f"git fetch origin {ref} timed out after {timeout:g}s") from None
    finally:
        await spawned(*g, "update-ref", "-d", into)
    code, old = await spawned(*g, "rev-parse", "-q", "--verify", tracked := f"refs/remotes/origin/{ref}")
    if track and code == 0 and (await spawned(*g, "merge-base", "--is-ancestor", old.strip(), sha))[0] == 0:
        await spawned(*g, "update-ref", tracked, sha, old.strip())
    return sha


@executor("config.fetch")
async def refetch(id: str, effect: Effect, state: State) -> Outcome:
    base, lock = effect.data["base"], CONFIG_LOCK.setdefault(asyncio.get_running_loop(), asyncio.Lock())
    for attempt in range(len(CONFIG_BACKOFF) + 1):
        async with lock:
            name, clone, head = config.target()
            if (await git(clone, "rev-parse", "--abbrev-ref", "origin/HEAD")).strip() != f"origin/{base}":
                return None
            try:
                await fetch(clone, base, timeout=CONFIG_TIMEOUT)
            except (RuntimeError, TimeoutError) as e:
                ok = isinstance(e, TimeoutError) or TRANSIENT_FETCH.search(str(e))
                if not ok or attempt >= len(CONFIG_BACKOFF):
                    raise
            else:
                config.found.cache_clear(), config.repo_file.cache_clear()
                new = config.target()[2]
                break
        await config_wait(CONFIG_BACKOFF[attempt])
    if not (diff := await git(clone, "diff", "--name-only", head, new, "--", CONFIG, PLUGIN)):
        return None
    code, said = await spawned(sys.executable, "-m", "cc_unichat", "daemon", "--check")
    if not code:
        asyncio.get_running_loop().call_soon(os.kill, os.getpid(), signal.SIGTERM)
        return None
    error = next((line[2:] for line in said.splitlines() if line.startswith("- ")), said.splitlines()[-1])
    commit = (await git(clone, "log", "-1", "--format=%h", new, "--", CONFIG, PLUGIN)).strip()
    files = " and ".join(diff.split())
    text = f"ccu kept the config it loaded: {files} at {commit} fails startup, as a restart would: {error}"
    told = {"about": name, "lane": "ccu", "text": text}
    return await EXECUTORS["operator.tell"](f"config-refused-{commit}", Effect("operator.tell", told), state)


HANDLERS["config.merged"] = lambda state, event: (state, [Effect("config.fetch", {"base": event.data["base"]})])


def checkout_dir(repo_name: str, home: Path | None = None) -> Path:
    owner, _, name = repo_name.partition("/")
    return (home or HOME) / "context" / f"{check(owner, 'repo owner')}__{check(name, 'repo name')}"


def diff_paths(out: str) -> tuple[list[str], list[str]]:
    rows = [line.split("\t") for line in out.splitlines() if "\t" in line]
    removed = [p[1] for p in rows if p[0] == "D" or (p[0].startswith("R") and len(p) >= 3)]
    return [p[-1] for p in rows if p[0] != "D"], removed


def record_entry(project: str, path: str, content: str) -> dict[str, Any] | None:
    meta, body = parse(content)
    kind, lane = str(meta.get("kind") or "").strip(), str(meta["lane"]).strip() if meta.get("lane") else None
    local_id = str(meta.get("id") or "").strip() or (
        f"notes-{lane}" if kind == "notes" and lane else "requirements" if kind == "requirements" else ""
    )
    if not local_id:
        return None
    kind, title = PREFIXES.get(local_id[:2], kind), title_of(meta, body, local_id)
    entry = {"id": f"{project}/{local_id}", "project": project, "kind": kind, "path": path, "title": title}
    entry |= {"status": str(meta.get("status") or "open"), "cites": list(as_cites(meta.get("cites"))), "lane": lane}
    if kind == "ruling":
        q = m[1].strip() if (m := QUOTE.search(body)) else title
        entry["words"] = str(meta["words"]).strip() if meta.get("words") else q
        entry["source"] = str(meta.get("source") or "")
        entry |= {"supersedes": str(s)} if (s := meta.get("supersedes")) else {}
    entry |= {"criterion": str(c)} if kind == "deviation" and (c := meta.get("criterion")) else {}
    return entry


async def pr_state(repo_name: str, pr: int) -> str:
    try:
        st = str(json.loads(await gh("pr", "view", str(pr), "-R", repo_name, "--json", "state")).get("state") or "")
        return st.upper() if st.upper() in ("OPEN", "MERGED", "CLOSED") else "UNKNOWN"
    except Exception:
        return "UNKNOWN"


@executor("context.write")
async def write(id: str, effect: Effect, state: State) -> Outcome:
    data, repo_name, rel_path, record_id = effect.data, effect.data["repo"], effect.data["path"], effect.data["id"]
    one = {"id": record_id, "path": rel_path, "text": data.get("text", ""), "title": data["title"]}
    files = data.get("files") or [one | {k: data[k] for k in ("cites", "pending") if k in data}]
    ids, paths = [f["id"] for f in files], [f["path"] for f in files]
    multi, claimed = {"ids": ids, "paths": paths} if len(files) > 1 else {}, {}
    try:
        if (target := repo(repo_name)).clone is None:
            raise RuntimeError(f"{repo_name} has no local clone")
        if probed := [(f, f["pending"]) for f in files if "pending" in f]:
            keys = list({(p["repo"], p["pr"]): 0 for _, p in probed if isinstance(p, Mapping) and p.get("pr")})
            got = dict(zip(keys, await asyncio.gather(*(pr_state(r, n) for r, n in keys))))
            blocked: str | None = None
            for f, p in probed:
                ppr = p.get("pr") if isinstance(p, Mapping) else None
                st = got.get((p["repo"], ppr), "UNKNOWN") if ppr is not None else "UNKNOWN"
                if st in ("MERGED", "CLOSED"):
                    claimed[f["id"]] = {"repo": p["repo"], "pr": ppr, "state": st}
                elif blocked is None:
                    why = "PR unknown" if ppr is None else f"PR #{ppr} {'is open' if st == 'OPEN' else 'state unknown'}"
                    blocked = f"{f['id']} already has a pending put ({why})"
            if blocked is not None:
                raise RuntimeError(blocked)
        head = await fetch(target.clone)
        rev = int((await git(target.clone, "rev-list", "--count", head)).strip())
        branch, (project, _, local_id) = f"ccu-context-{id.replace('.', '-')}", record_id.partition("/")
        tag = ", ".join(i.partition("/")[2] for i in ids) if len(files) > 1 else f"{local_id} {data['title']}"
        headline = f"context({project}): {tag}"[:72]
        await git(target.clone, "worktree", "prune")
        for block in (await git(target.clone, "worktree", "list", "--porcelain")).split("\n\n"):
            if f"branch refs/heads/{branch}" in (lines := block.splitlines()):
                await git(target.clone, "worktree", "remove", "--force", lines[0].removeprefix("worktree "))
        await spawned("git", "-C", str(target.clone), "branch", "-D", branch)
        with tempfile.TemporaryDirectory(prefix="ccu-ctx-") as tmp:
            wt = Path(tmp) / "wt"
            await git(target.clone, "worktree", "add", "-b", branch, str(wt), head)
            try:
                g, root, rd = ("git", "-C", str(wt)), wt.resolve(), str(data.get("read") or "").strip()
                targets, found = [(safe_dest(wt, data["base"], f["path"]), f) for f in files], {}
                if rd and (not HEX.fullmatch(rd) or (await spawned(*g, "cat-file", "-e", f"{rd}^{{commit}}"))[0]):
                    raise RuntimeError(f"invalid --read commit {rd!r}: pass the commit SHA you read on main")
                out = {"repo": repo_name, "path": rel_path} | multi | ({"op": data["op"]} if data.get("op") else {})
                if claimed:
                    ed = {f["id"]: {k: f.get(k, []) for k in ("title", "cites")} for f in files if f["id"] in claimed}
                    out |= {"claimed": claimed, "lane": data["lane"], "head": head, "rev": rev, "edits": ed}
                    out |= {"run": data["run"]} if "run" in data else {}
                if all(dest.exists() and dest.read_bytes() == f["text"].encode() for dest, f in targets):
                    noop = bool(rd) and all(
                        [
                            (await spawned(*g, "rev-parse", f"{rd}:{f['path']}"))
                            == (await spawned(*g, "rev-parse", f"HEAD:{f['path']}"))
                            for _, f in targets
                        ]
                    )
                    same = {f["id"]: e for f in files if (e := record_entry(project, f["path"], f["text"]))}
                    return (
                        "context.written",
                        record_id,
                        out | {"unchanged": True, "noop": noop, "head": head, "rev": rev, "found": same},
                    )
                for dest, f in targets:
                    lid, fp = f["id"].partition("/")[2], f["path"]
                    for other in dest.parent.glob(f"{lid}*.md") if PREFIXES.get(lid[:2]) in NUMBERED else ():
                        if other != dest and (other.stem == lid or other.stem.startswith(f"{lid}-")):
                            raise RuntimeError(
                                f"{f['id']} already exists on main at {other.relative_to(root).as_posix()}"
                            )
                    was = await spawned(*g, "rev-parse", f"{rd}:{fp}") if rd else (1, "")
                    now = await spawned(*g, "rev-parse", f"HEAD:{fp}")
                    gone = bool(rd and was[0] == 0 and now[0] != 0)
                    if gone or (now[0] == 0 and (not rd or was[0] != 0 or now[1] != was[1])):
                        tail = f"changed on main since {rd}: re-read at main" if rd else "is on main"
                        raise RuntimeError(f"{fp} {tail}: pass --read <commit you read>")
                    if f["id"] in claimed and now[0] == 0:
                        sc, cur = await spawned(*g, "show", f"HEAD:{fp}")
                        if sc == 0 and (entry := record_entry(project, fp, cur)):
                            found[f["id"]] = entry
                if found:
                    out |= {"found": found}
                for dest, f in targets:
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_text(f["text"])
                await git(wt, "add", *paths)
                if (await spawned(*g, "diff", "--cached", "--quiet"))[0] == 0:
                    same = {f["id"]: e for f in files if (e := record_entry(project, f["path"], f["text"]))}
                    return (
                        "context.written",
                        record_id,
                        out | {"unchanged": True, "noop": True, "head": head, "rev": rev, "found": same},
                    )
                await git(wt, "commit", "-m", headline)
                await git(wt, "push", "-u", "--force", "origin", branch)
                lines = "\n".join(f"- `{f['id']}` (`{f['path']}`)" for f in files)
                one_line = f"Context record `{record_id}` (`{rel_path}`)."
                body = f"Context records:\n{lines}" if len(files) > 1 else one_line
                pr_args = ("pr", "create", "-R", repo_name, "--head", branch, "--title", headline, "--body", body)
                try:
                    url = (await gh(*pr_args)).strip()
                except RuntimeError as error:
                    if "already exists" not in str(error).lower():
                        raise
                    url = (await gh("pr", "view", branch, "-R", repo_name, "--json", "url", "--jq", ".url")).strip()
                try:
                    await gh("pr", "merge", url, "--rebase", "--auto")
                except RuntimeError as error:
                    if "is in clean status" not in str(error):
                        raise
                    await gh("pr", "merge", url, "--rebase")
                return "context.written", record_id, out | {"pr": url}
            finally:
                await spawned("git", "-C", str(target.clone), "worktree", "remove", "--force", str(wt))
                await spawned("git", "-C", str(target.clone), "branch", "-D", branch)
    except Exception as error:
        closed = {cid: [c["repo"], c["pr"]] for cid, c in claimed.items() if c["state"] == "CLOSED"}
        err = {"op": "context.write", "id": record_id, "repo": repo_name, "path": rel_path}
        err |= {"lane": data["lane"], "error": repr(error)} | multi | ({"op_id": data["op"]} if data.get("op") else {})
        return "context.failed", record_id, err | ({"closed": closed} if closed else {})


@executor("context.read")
async def read(id: str, effect: Effect, state: State) -> Outcome:
    data = effect.data
    repo_name, base, commit = data["repo"], data.get("base"), data.get("commit", "")
    number, only = data.get("number"), data.get("paths")
    try:
        target = repo(repo_name)
        if target.clone is None or (base is None and only is None and not target.context()):
            raise RuntimeError(f"{repo_name} has no clone or context root")
        lock = READ_LOCK.setdefault(asyncio.get_running_loop(), {}).setdefault(repo_name, asyncio.Lock())
        async with lock:
            has_base = base is not None
            root = (base if has_base else target.context()).strip("/")
            prefix = f"{root}/"
            recs = [r for r in state.of(Record) if r.repo in ("", repo_name)]

            def in_scope(path: str) -> bool:
                return path.startswith(prefix) and path.endswith(".md") and (has_base or "/" in path[len(prefix) :])

            merged_prs = {int(number)} if number is not None else set()
            closed_prs: set[int] = set()
            failed_reads = [s for s in state.of(Pending) if s.op == "context.read" and s.repo == repo_name and s.error]
            stale = {p: prj for s in failed_reads for p, prj in s.records if not has_base or in_scope(p)}
            recover_bases = (
                {s.path.strip("/"): Path(s.path).name for s in failed_reads if s.path} if only is None else {}
            )
            if only is not None:
                only_map = stale | (dict(only) if isinstance(only, Mapping) else dict.fromkeys(only))
                sha = await fetch(target.clone)
                rev = int((await git(target.clone, "rev-list", "--count", sha)).strip())
                present, removed = list(only_map), []
                keep_missing = {r.path for r in recs if not r.commit}
            else:
                only_map = None
                pending = [r for r in recs if r.status == "pending" and in_scope(r.path)]
                check_prs = sorted({r.pr for r in pending if r.pr is not None and r.pr not in merged_prs})
                for pr, st in zip(check_prs, await asyncio.gather(*(pr_state(repo_name, p) for p in check_prs))):
                    if st == "MERGED":
                        merged_prs.add(pr)
                    elif st == "CLOSED":
                        closed_prs.add(pr)
                sha = await fetch(target.clone)
                rev = int((await git(target.clone, "rev-list", "--count", sha)).strip())
                full_scan = False
                if has_base:
                    out = await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", root)
                    present, removed = [ln for ln in out.splitlines() if ln], []
                else:
                    # Main's head against the oldest indexed commit, so a read that failed is caught up by the next one.
                    g, s = ("git", "-C", str(target.clone)), data.get("since") or []
                    code, fork = await spawned(*g, "merge-base", "--octopus", *([s] if isinstance(s, str) else s), sha)
                    if s and code == 0:
                        present, removed = diff_paths(
                            await git(target.clone, "diff", "--name-status", "-M", fork.strip(), sha)
                        )
                    else:
                        full_scan = True
                        listed = await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", root)
                        present = listed.splitlines()
                        removed = [r.path for r in recs if r.commit and r.path not in present]
                for rb in sorted(recover_bases):
                    rb_out = await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", rb)
                    present += [ln for ln in rb_out.splitlines() if ln]
                present += [r.path for r in pending if r.pr in (merged_prs | closed_prs)] + list(stale)
                keep_missing = {
                    r.path for r in recs if not r.commit and (r.path in stale or (r in pending and r.pr in closed_prs))
                }
            if not ((dest := checkout_dir(repo_name)) / ".git").exists():
                dest.mkdir(parents=True, exist_ok=True)
                await git(dest, "init", "-q")
            await git(dest, "fetch", "--no-tags", str(target.clone), sha)
            await git(dest, "checkout", "--detach", "--force", "FETCH_HEAD")
            await git(dest, "clean", "-fdx")

            kept_removed, records = [p for p in dict.fromkeys(removed) if in_scope(p)], []
            rb_prefixes = [(f"{rb}/", prj) for rb, prj in recover_bases.items()]
            for path in dict.fromkeys(present):
                rb_proj = next((prj for pfx, prj in rb_prefixes if path.startswith(pfx)), None)
                if not (only_map is not None or in_scope(path) or path in stale or (rb_proj and path.endswith(".md"))):
                    continue
                proj = (only_map or stale).get(path) or rb_proj
                project = proj or (data["project"] if has_base else path.removeprefix(prefix).split("/", 1)[0])
                show_code, content = await spawned("git", "-C", str(target.clone), "show", f"{sha}:{path}")
                if show_code != 0:
                    if path not in keep_missing:
                        kept_removed.append(path)
                elif entry := record_entry(project, path, content):
                    records.append(entry)
            out_data: dict[str, Any] = {
                "commit": sha,
                "rev": rev,
                "records": records,
                "removed": list(dict.fromkeys(kept_removed)),
            }
            out_data |= {k: data[k] for k in ("base", "project", "lane", "op") if data.get(k) is not None}
            out_data |= {"merged": sorted(merged_prs)} if merged_prs else {}
            out_data |= {"closed": sorted(closed_prs)} if closed_prs else {}
            out_data |= {"synced": sorted(stale)} if stale else {}
            out_data |= {"recovered_bases": sorted(recover_bases)} if recover_bases and only_map is None else {}
            out_data |= {"full_root": root} if only_map is None and not has_base and full_scan else {}
            out_data |= {"scoped": True} if only_map is not None else {}
            return "context.indexed", repo_name, out_data
    except Exception as error:
        keys = (("op", "op_id"), ("lane", "lane"), ("project", "project"), ("number", "number"))
        err: dict[str, Any] = {"op": "context.read", "repo": repo_name, "commit": commit, "error": repr(error)}
        err |= {d: data[s] for s, d in keys if data.get(s) is not None}
        return "context.failed", data.get("lane") or repo_name, err
