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


def target_path(base: str, kind: str, local_id: str, title: str, lane: str | None) -> str:
    check(base, "context path", rel=True)
    check(local_id, "record id")
    if kind == "master-plan":
        return f"{base}/plans/master.md"
    if kind in NUMBERED:
        slug = SLUG.sub("-", title.lower()).strip("-")[:48]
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
    )
    state = state.put(lane)
    made = [Effect("channel.create", {"lane": lane.id})] if lane.context and lane.channel.startswith(model.WEB) else []
    for d in (d for d in state.live(Decision) if d.lane == lane.id and old is existing and old.channel != lane.channel):
        state, more = publish(state, event, addressed(state, event, f"post-{event.seq}.{d.id}", d.id, d.doc))
        made += more
    stale = [p.id for p in state.of(Pending) if p.op == "context.read" and p.lane == lane.id and p.path]
    if not lane.context or (
        same_ctx and not (lane.indexed is None and any(state[i].error and not state[i].open for i in stale))
    ):
        return state, made
    state = state.drop(*stale) if stale else state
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


RULES["lane.configured"] = lambda _s, _subject, data: (
    f"unknown model {m}: expected one of {', '.join(MODELS)}"
    if (m := data.get("model")) is not None and m not in MODELS
    else "context must be owner/repo:path"
    if (c := data.get("context")) is not None and not (split_context(c)[0] and valid_rel(split_context(c)[1]))
    else None
)


def update_pending(state: State, ids: Iterable[str], **kw: Any) -> State:
    recs = [replace(r, **kw) for i in ids if isinstance(r := state.subjects.get(i), Record) and r.status == "pending"]
    return state.put(*recs) if recs else state


def make_read(state: State, rn: str, oid: str, **kw: Any) -> tuple[Pending, Effect]:
    base, lane, tries = kw.get("base"), kw.get("lane"), kw.get("tries", 0)
    if base is not None:
        data = {"repo": rn, "op": oid, "base": base, "project": Path(base).name} | ({"lane": lane} if lane else {})
    else:
        prev = sorted({ln.indexed for ln in state.of(Lane) if ln.indexed and split_context(ln.context or "")[0] == rn})
        extra = {k: kw.get(k) for k in ("commit", "number", "paths")} | {"since": prev}
        data = {"repo": rn, "op": oid} | {k: v for k, v in extra.items() if v not in (None, "", [])}
    op = Pending(id=oid, wait=None, op="context.read", repo=rn, lane=lane, path=base, tries=tries)
    return op, Effect("context.read", data)


def op_seq(op_id: str | None, fallback: int = 0) -> int:
    head = op_id.removeprefix("ctx-op-").partition(".")[0] if op_id else ""
    return int(head) if head.isdigit() else fallback


def find_op(state: State, raw_id: str | None, kind: str | None = None) -> Pending | None:
    if not raw_id:
        return None
    for cid in (raw_id, f"ctx-op-{raw_id}", f"ctx-op-{raw_id.partition('.')[0]}"):
        if isinstance(op := state.subjects.get(cid), Pending) and kind in (None, op.op):
            return op
    return None


def next_id(state: State, project: str, prefix: str, width: int) -> str:
    head = f"{project}/{prefix}"
    nums = [int(m[1]) for r in state.of(Record) if r.id.startswith(head) and (m := DIGITS.fullmatch(r.id[len(head) :]))]
    return f"{prefix}{max(nums, default=0) + 1:0{width}d}"


def resolve_one(state: State, subject: str, data: Mapping[str, Any], seq: int = 0) -> dict[str, Any]:
    text, raw_name = data.get("text", ""), data.get("name")
    meta, body = parse(text)
    if (lane := resolve_lane(state, subject, data, meta)) is None or not lane.context:
        raise ValueError("no lane with a bound context: bind one with ccu lane <lane> --context <repo>:<path>")
    repo_name, base = split_context(lane.context)
    project = Path(check(base, "context path", rel=True)).name
    raw_id = check(raw, "record id") if (raw := str(meta.get("id") or "").strip()) else ""
    dv = DV_ID.fullmatch(raw_id)
    rec_lane = check((dv[1] if dv else str(meta.get("lane") or "").strip()) or lane.id, "lane")
    kind = PREFIXES.get(raw_id[:2], str(meta.get("kind") or "").strip()) or (
        "master-plan" if raw_id == "master" else "requirements" if not raw_id and raw_name == "requirements.md" else ""
    )
    if kind == "edge" and not raw_id:
        raise ValueError("edge records require an id")
    fixed = {"master-plan": "master", "notes": f"notes-{rec_lane}", "requirements": "requirements"}
    derived = fixed.get(kind) or (f"RS-{rec_lane}" if kind == "research" and not raw_id else raw_id)
    existing = state.subjects.get(f"{project}/{derived}") if derived else None
    if isinstance(existing, Record):
        local_id, rel_path, kind = derived, existing.path, existing.kind or kind
        if not (valid_rel(rel_path) and rel_path.startswith(f"{base}/")):
            raise ValueError(f"{rel_path} escapes {base}")
        if kind in NUMBERED and (n := str(raw_name or "")).startswith(f"{local_id}-") and n != Path(rel_path).name:
            raise ValueError(f"{n} != {Path(rel_path).name}; retry with stored filename (edit) or omit id (new record)")
    else:
        if kind in NUMBERED or (kind == "deviation" and not raw_id):
            if lane.indexed is None:
                raise PermissionError(f"{lane.id} has not finished indexing {lane.context}")
            prefix, width = (NUMBERED[kind][0], NUMBERED[kind][2]) if kind in NUMBERED else (f"DV-{rec_lane}-", 2)
            local_id = next_id(state, project, prefix, width)
        elif derived:
            local_id = check(derived, "record id")
        else:
            if isinstance(raw_name, str) and ("/" in raw_name or "\\" in raw_name):
                raise ValueError(f"invalid record name: {raw_name!r}")
            local_id = check(Path(raw_name or f"rec-{seq}").stem, "record id")
        rel_path = target_path(base, kind, local_id, title_of(meta, body, local_id), rec_lane)
    return {
        "lane": lane,
        "repo": repo_name,
        "base": base,
        "id": f"{project}/{local_id}",
        "local": local_id,
        "kind": kind,
        "path": rel_path,
        "title": title_of(meta, body, local_id),
        "rec_lane": rec_lane,
        "existing": existing,
        "meta": meta,
        "text": text,
    }


def resolve_put(state: State, subject: str, data: Mapping[str, Any], seq: int = 0) -> list[dict[str, Any]]:
    raw_files = data.get("files")
    if raw_files is not None and (not isinstance(raw_files, list) or not raw_files):
        raise ValueError("context.put files must be a non-empty list")
    shared = {k: data[k] for k in ("run", "lane") if data.get(k)}
    items = [shared | item for item in raw_files] if raw_files is not None else [dict(data)]
    work, out, paths = state, [], set()
    for i, item in enumerate(items):
        p = resolve_one(work, subject, item, seq + i)
        if out and (p["repo"], p["base"]) != (out[0]["repo"], out[0]["base"]):
            raise ValueError("context.put files must target one context directory")
        if p["path"] in paths:
            raise ValueError(f"duplicate target path in context.put: {p['path']}")
        paths.add(p["path"])
        out.append(p)
        work = work.put(Record(id=p["id"], wait=None, kind=p["kind"], path=p["path"], title="", status="pending"))
    return out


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
    day, first, files, records = datetime.fromtimestamp(event.at, UTC).date().isoformat(), items[0], [], []
    for p in items:
        ex, rel_path = p["existing"], p["path"]
        skip = rel_path.rpartition("/")[0] == p["base"] and Path(rel_path).name in ROOT_IDLESS
        lid = None if p["kind"] in IDLESS_KINDS else p["local"]
        text = p["text"] if skip else stamp(p["text"], lid, p["rec_lane"], kind=p["kind"], updated=day)
        if not skip:
            records.append(
                Record(
                    id=p["id"],
                    wait=ex.wait if isinstance(ex, Record) else None,
                    kind=p["kind"],
                    path=rel_path,
                    title=p["title"],
                    status="pending",
                    cites=as_cites(p["meta"].get("cites")),
                    lane=first["lane"].id,
                    commit=ex.commit if isinstance(ex, Record) else "",
                    repo=p["repo"],
                    run=event.data.get("run"),
                    rev=ex.rev if isinstance(ex, Record) else 0,
                )
            )
        files.append({"id": p["id"], "path": rel_path, "text": text, "title": p["title"]})
    op = Pending(
        id=f"ctx-op-{event.seq}",
        wait=None,
        op="context.write",
        repo=first["repo"],
        lane=first["lane"].id,
        record=first["id"],
        path=first["path"],
        records=tuple((p["id"], p["path"]) for p in items),
    )
    payload: dict[str, Any] = {
        "repo": first["repo"],
        "base": first["base"],
        "path": first["path"],
        "id": first["id"],
        "title": first["title"],
        "lane": first["lane"].id,
        "op": op.id,
        "read": event.data.get("read", ""),
        **({"files": files} if len(files) > 1 else {"text": files[0]["text"]}),
    }
    return state.put(*records, op), [Effect("context.write", payload)]


@on("context.written")
def written(state: State, event: Event) -> Result:
    if (op_id := event.data.get("op")) and op_id in state.subjects:
        state = state.drop(op_id)
    if raw := event.data.get("pr"):
        pr = int(str(raw).rstrip("/").rpartition("/")[2])
        state = update_pending(state, event.data.get("ids") or (event.subject,), pr=pr)
    elif event.data.get("unchanged") and (rn := event.data.get("repo")):
        paths = event.data.get("paths") or ([event.data["path"]] if event.data.get("path") else None)
        op, eff = make_read(state, rn, f"ctx-op-{event.seq}", paths=paths)
        return state.put(op), [eff]
    return state, []


def check_failed(state: State, repo_name: str, data: Mapping[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    required = repo(repo_name).config.get("required", ())
    red = {k: v for k, v in (data.get("check") or {}).items() if k in required and v in RED - {"cancelled"}}
    if not (red and (numbers := set(data.get("numbers") or ()))):
        return []
    by_pr: dict[int, list[Record]] = {}
    for rec in sorted(state.of(Record), key=lambda r: r.id):
        if rec.repo == repo_name and rec.status == "pending" and rec.pr is not None and rec.pr in numbers:
            by_pr.setdefault(rec.pr, []).append(rec)
    detail = ", ".join(f"{k}: {v}" for k, v in sorted(red.items()))
    return [
        (
            recs[0].id,
            {
                "op": "context.check",
                "id": recs[0].id,
                "path": recs[0].path,
                "repo": repo_name,
                "lane": recs[0].lane,
                "pr": pr,
                "error": f"PR #{pr} check failed ({detail})",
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
    if op.op == "context.read" and op.error:
        return state
    wait = (
        Wait(deadline=at + READ_RETRY * (op.tries + 1)) if op.op == "context.read" and op.tries < READ_TRIES else None
    )
    return state.put(replace(op, wait=wait, error=err or "failed"))


def retry_read(state: State, event: Event, op: Pending) -> Result:
    if op.op != "context.read":
        return state.put(replace(op, wait=None)), []
    if op.path and op.lane:
        ln = state.subjects.get(op.lane)
        if not (isinstance(ln, Lane) and ln.context and split_context(ln.context) == (op.repo, op.path.strip("/"))):
            return state.drop(op.id), []
    nxt, eff = make_read(state, op.repo, f"ctx-op-{event.seq}", base=op.path, lane=op.lane, tries=op.tries + 1)
    return state.drop(op.id).put(nxt), [eff]


@on("context.failed")
def ctx_failed(state: State, event: Event) -> Result:
    data = event.data
    op = find_op(state, data.get("op_id"))
    if op is not None and op.op == "context.read":
        state = fail_op(state, op, event.at, str(data.get("error") or ""))
    elif op is not None:
        state = state.drop(op.id)
    state = update_pending(state, data.get("ids") or ([data["id"]] if data.get("id") else ()), status="failed")
    return wake_lanes(state, event, affected_lanes(state, data["repo"], data.get("lane")))


prev_failed = HANDLERS["effect.failed"]


@on("effect.failed")
def effect_failed(state: State, event: Event) -> Result:
    state, effects = prev_failed(state, event)
    if (op := find_op(state, event.subject, event.data.get("kind"))) is None:
        return state, effects
    state = fail_op(state, op, event.at, str(event.data.get("error") or ""))
    ids = ([r for r, _ in op.records] or ([op.record] if op.record else ())) if op.op == "context.write" else ()
    state = update_pending(state, ids, status="failed")
    state, more = wake_lanes(state, event, affected_lanes(state, op.repo, op.lane))
    return state, [*effects, *more]


@on("context.indexed")
def indexed(state: State, event: Event) -> Result:
    repo_name, commit, data, wake = event.subject, event.data["commit"], event.data, set()
    if (op_id := data.get("op")) and op_id in state.subjects:
        state = state.drop(op_id)
    base, proj, rev = data.get("base"), data.get("project"), int(data.get("rev") or 0)
    removed_paths, upserted = set(data.get("removed") or ()), {item["id"] for item in data["records"]}
    pfx = f"{base.strip('/')}/" if base else ""

    def stale_for(ln: Lane | None, rec: Subject | None = None) -> bool:
        return bool(rev and ((isinstance(rec, Record) and rec.rev > rev) or (ln is not None and ln.indexed_rev > rev)))

    drop_ids = [
        id
        for rec in state.of(Record)
        if rec.id not in upserted
        and rec.repo in ("", repo_name)
        and not stale_for(bound_lane(state, repo_name, rec.id.partition("/")[0], rec.lane), rec)
        and (rec.path in removed_paths or bool(pfx and rec.commit and rec.path.startswith(pfx)))
        for id in (rec.id, *([f"ruling-{rec.id}"] if f"ruling-{rec.id}" in state.subjects else []))
    ]
    state = state.drop(*drop_ids) if drop_ids else state
    for item in data["records"]:
        project, record_id = item["project"], item["id"]
        kind = PREFIXES.get(record_id.partition("/")[2][:2], item["kind"])
        status, cites = item["status"], tuple(item.get("cites") or ())
        lane, existing = bound_lane(state, repo_name, project, item.get("lane")), state.subjects.get(record_id)
        if stale_for(lane, existing):
            continue
        wait: Wait | None = None
        if kind == "deviation" and status == "open" and qualifies(state, cites, item.get("criterion")):
            wait = until(lane.id) if lane is not None else None
        rec = Record(
            id=record_id,
            wait=wait,
            kind=kind,
            path=item["path"],
            title=item["title"],
            status=status,
            cites=cites,
            lane=lane.id if lane else item.get("lane"),
            commit=commit,
            repo=repo_name,
            run=existing.run if isinstance(existing, Record) else None,
            rev=max(existing.rev if isinstance(existing, Record) else 0, rev),
        )
        state = state.put(rec)
        if kind == "ruling" and status != "superseded":
            sup = item.get("supersedes")
            if sup and not sup.startswith("ruling-"):
                sup = f"ruling-{project}/{sup}" if "/" not in sup else f"ruling-{sup}"
            state = state.put(
                Ruling(
                    id=f"ruling-{record_id}",
                    wait=None,
                    words=item.get("words") or rec.title,
                    at=event.at,
                    supersedes=sup,
                    scope=lane.id if lane is not None else project,
                    source=item.get("source", ""),
                )
            )
        elif kind == "ruling" and f"ruling-{record_id}" in state.subjects:
            state = state.drop(f"ruling-{record_id}")
        if wait is not None and lane is not None and not (isinstance(existing, Record) and existing.open):
            wake.add(lane.id)
    repo_lanes = [ln for ln in state.of(Lane) if ln.context and split_context(ln.context)[0] == repo_name]
    seq_ok = op_seq(op_id, event.seq)
    repo_stale = bool(rev and any(ln.indexed_rev > rev for ln in repo_lanes))
    full_root = f"{fr.strip('/')}/" if (fr := data.get("full_root")) else ""
    for marker in [p for p in state.of(Pending) if p.op == "context.read" and p.repo == repo_name and p.error]:
        if op_seq(marker.id) > seq_ok:
            continue
        if marker.path:
            mb = marker.path.strip("/")
            b_stale = bool(
                rev and any(ln.indexed_rev > rev for ln in repo_lanes if split_context(ln.context or "")[1] == mb)
            )
            covered = (base and base.strip("/") == mb) or bool(full_root and mb.startswith(full_root))
            if covered and not b_stale:
                state = state.drop(marker.id)
        elif base is None and not repo_stale:
            state = state.drop(marker.id)
    for lane in repo_lanes:
        parts = split_context(lane.context or "")
        full = (
            (base and parts[1] == base.strip("/"))
            or bool(full_root and parts[1].startswith(full_root))
            or (proj and not base and Path(parts[1]).name == proj)
        )
        if (full or (base is None and lane.indexed is not None)) and not stale_for(lane):
            state = state.put(replace(lane, indexed=commit, indexed_rev=max(lane.indexed_rev, rev)))
    return wake_lanes(state, event, wake)


def recover_reads(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    if event.kind not in ("daemon.started", "host.woke", "github.missed"):
        return after, effects
    reads = [p for p in after.of(Pending) if p.op == "context.read"]
    busy = {(p.repo, p.path.strip("/") if p.path else "") for p in reads if not p.error or p.wait is not None}
    bases: dict[tuple[str, str], tuple[str | None, list[Pending]]] = {
        split_context(ln.context): (ln.id, []) for ln in after.of(Lane) if ln.context and ln.indexed is None
    }
    repos: dict[str, list[Pending]] = {r.repo: [] for r in after.of(Record) if r.status == "pending" and r.repo}
    repos |= {split_context(ln.context)[0]: [] for ln in after.of(Lane) if ln.context and ln.indexed is not None}
    for p in reads:
        if p.error and p.wait is None:
            if p.path:
                bases.setdefault((p.repo, p.path.strip("/")), (p.lane, []))[1].append(p)
            else:
                repos.setdefault(p.repo, []).append(p)
    more: list[Effect] = []
    targets = [
        *((rn, base, ln_id, ops) for (rn, base), (ln_id, ops) in sorted(bases.items()) if (rn, base) not in busy),
        *((rn, None, None, ops) for rn, ops in sorted(repos.items())),
    ]
    for rn, base, ln_id, ops in targets:
        if (rn, "") in busy:
            continue
        oid = f"ctx-op-{event.seq}.{len(effects) + len(more)}"
        op, eff = make_read(after, rn, oid, base=base, lane=ln_id, tries=READ_TRIES if ops else 0)
        after, more = after.drop(*(o.id for o in ops)).put(op), [*more, eff]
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


@executor("context.write")
async def write(id: str, effect: Effect, state: State) -> Outcome:
    data, repo_name, rel_path, record_id = effect.data, effect.data["repo"], effect.data["path"], effect.data["id"]
    files = data.get("files") or [{"id": record_id, "path": rel_path, "text": data["text"], "title": data["title"]}]
    ids, paths = [f["id"] for f in files], [f["path"] for f in files]
    multi = {"ids": ids, "paths": paths} if len(files) > 1 else {}
    try:
        if (target := repo(repo_name)).clone is None:
            raise RuntimeError(f"{repo_name} has no local clone")
        head = await fetch(target.clone)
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
                targets, read = [(safe_dest(wt, data["base"], f["path"]), f) for f in files], data.get("read", "")
                out = {"repo": repo_name, "path": rel_path} | multi | ({"op": data["op"]} if data.get("op") else {})
                if all(dest.exists() and dest.read_bytes() == f["text"].encode() for dest, f in targets):
                    return "context.written", record_id, out | {"unchanged": True}
                for _, f in targets:
                    was = await spawned("git", "-C", str(wt), "rev-parse", f"{read}:{f['path']}")
                    now = await spawned("git", "-C", str(wt), "rev-parse", f"HEAD:{f['path']}")
                    if now[0] == 0 and (not read or was[0] != 0 or now[1] != was[1]):
                        raise RuntimeError(f"{f['path']} changed on main since {read or 'no --read'}")
                for dest, f in targets:
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_text(f["text"])
                await git(wt, "add", *paths)
                if (await spawned("git", "-C", str(wt), "diff", "--cached", "--quiet"))[0] == 0:
                    return "context.written", record_id, out | {"unchanged": True}
                await git(wt, "commit", "-m", headline)
                await git(wt, "push", "-u", "--force", "origin", branch)
                lines = "\n".join(f"- `{f['id']}` (`{f['path']}`)" for f in files)
                one = f"Context record `{record_id}` (`{rel_path}`)."
                body = f"Context records:\n{lines}" if len(files) > 1 else one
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
        err = {"op": "context.write", "id": record_id, "repo": repo_name, "path": rel_path}
        err |= {"lane": data["lane"], "error": repr(error)} | multi | ({"op_id": data["op"]} if data.get("op") else {})
        return "context.failed", record_id, err


@executor("context.read")
async def read(id: str, effect: Effect, state: State) -> Outcome:
    data = effect.data
    repo_name, base, commit, number = data["repo"], data.get("base"), data.get("commit", ""), data.get("number")
    try:
        target = repo(repo_name)
        if target.clone is None or (base is None and not target.context()):
            raise RuntimeError(f"{repo_name} has no clone or context root")
        lock = READ_LOCK.setdefault(asyncio.get_running_loop(), {}).setdefault(repo_name, asyncio.Lock())
        async with lock:
            sha = await fetch(target.clone)
            rev = int((await git(target.clone, "rev-list", "--count", sha)).strip())
            root = (base if base is not None else target.context()).strip("/")
            prefix = f"{root}/"

            def in_scope(p: str) -> bool:
                return p.startswith(prefix) and p.endswith(".md") and (base is not None or "/" in p[len(prefix) :])

            keep_missing, full_scan = set(), False
            if base is not None:
                out = await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", base)
                present, removed = [ln for ln in out.splitlines() if ln], []
            else:
                # Main's head against the oldest indexed commit, so a read that failed is caught up by the next one.
                g, s = ("git", "-C", str(target.clone)), data.get("since") or []
                code, fork = await spawned(*g, "merge-base", "--octopus", *([s] if isinstance(s, str) else s), sha)
                if s and code == 0:
                    diff = await git(target.clone, "diff", "--name-status", "-M", fork.strip(), sha)
                    present, removed = diff_paths(diff)
                else:
                    full_scan = True
                    present = (await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", root)).splitlines()
                    removed = [
                        r.path
                        for r in state.of(Record)
                        if r.repo in ("", repo_name) and r.commit and r.path not in present
                    ]
                pending = [
                    r
                    for r in state.of(Record)
                    if r.repo in ("", repo_name) and r.status == "pending" and in_scope(r.path)
                ]
                merged_prs: set[int] = set()
                for r in pending:
                    if not r.commit:
                        present.append(r.path)
                        keep_missing.add(r.path)
                        if (await spawned(*g, "cat-file", "-e", f"{sha}:{r.path}"))[0] == 0 and r.pr is not None:
                            merged_prs.add(r.pr)
                    else:
                        was, now = await asyncio.gather(
                            spawned(*g, "rev-parse", f"{r.commit}:{r.path}"),
                            spawned(*g, "rev-parse", f"{sha}:{r.path}"),
                        )
                        if was[0] == 0 and now[0] == 0 and was[1] != now[1]:
                            present.append(r.path)
                            merged_prs |= {r.pr} if r.pr is not None else set()
                if number is not None:
                    lag = any(r.pr == number for r in pending) and s and code == 0 and fork.strip() == sha
                    if lag and number not in merged_prs:
                        raise RuntimeError(f"PR #{number} not yet on origin/HEAD ({sha[:8]})")
                    merged_prs.add(number)
                present += [r.path for r in pending if r.pr in merged_prs] + list(data.get("paths") or ())
            if not ((dest := checkout_dir(repo_name)) / ".git").exists():
                dest.mkdir(parents=True, exist_ok=True)
                await git(dest, "init", "-q")
            await git(dest, "fetch", "--no-tags", str(target.clone), sha)
            if (await spawned("git", "-C", str(dest), "merge-base", "--is-ancestor", sha, "HEAD"))[0] != 0:
                await git(dest, "checkout", "--detach", "--force", "FETCH_HEAD")
                await git(dest, "clean", "-fdx")

            kept_removed, records = [p for p in dict.fromkeys(removed) if in_scope(p)], []
            for path in dict.fromkeys(present):
                if not in_scope(path):
                    continue
                project = data["project"] if base is not None else path.removeprefix(prefix).split("/", 1)[0]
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
            out_data |= {"full_root": root} if base is None and full_scan else {}
            return "context.indexed", repo_name, out_data
    except Exception as error:
        keys = (("op", "op_id"), ("lane", "lane"), ("project", "project"), ("number", "number"))
        err: dict[str, Any] = {"op": "context.read", "repo": repo_name, "commit": commit, "error": repr(error)}
        err |= {d: data[s] for s, d in keys if data.get(s) is not None}
        return "context.failed", data.get("lane") or repo_name, err
