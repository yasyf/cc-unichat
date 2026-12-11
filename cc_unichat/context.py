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
from .model import OWNER, Ask, Decision, Effect, Event, Lane, Record, Ruling, Run, State, Subject, until
from .reduce import AFTER, HANDLERS, RULES, Result, addressed, deliver, on, publish, settle

FOLDERS, IDLESS_KINDS = {"research": "research", "edge": "edges"}, frozenset({"notes", "requirements"})
NUMBERED = {"ruling": ("RL", "rulings", 3), "question": ("QN", "questions", 2), "chunk": ("CH", "plans", 2)}
NUMBERED |= {"constraint": ("CN", "constraints", 3), "observation": ("OB", "observations", 3)}
PREFIXES = {"RL": "ruling", "QN": "question", "CH": "chunk", "RS": "research", "EC": "edge", "DV": "deviation"}
PREFIXES |= {"CN": "constraint", "OB": "observation"}
ROOT_IDLESS = frozenset({"PRIMER.md", "RULES.md", "brief.md", "architecture.md", "terms.md"})
FRONT = re.compile(r"\A---\r?\n(.*?)\r?\n---(?:\r?\n|\Z)", re.DOTALL)
HEADING, QUOTE = re.compile(r"^#\s+(.+)$", re.MULTILINE), re.compile(r"^>\s*(.+)$", re.MULTILINE)
DIGITS, DV_ID, HEX = re.compile(r"(\d+)"), re.compile(r"DV-(.+)-(\d+)"), re.compile(r"[0-9a-fA-F]{4,40}")
SLUG, PART = re.compile(r"[^a-z0-9]+"), re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
MODELS, CONFIG_BACKOFF, CONFIG_TIMEOUT, config_wait = ("fable", "opus", "sonnet"), (2.0, 4.0, 8.0, 16.0), 60.0, wait
CONFIG_LOCK: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = WeakKeyDictionary()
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
    queued: Mapping[str, Any] | None = None
    effect: str | None = None


def valid_rel(path: str) -> bool:
    return bool(parts := path.split("/")) and all(PART.fullmatch(p) for p in parts)


def check(value: str, label: str, *, rel: bool = False) -> str:
    if not (valid_rel(value) if rel else bool(PART.fullmatch(value))):
        raise ValueError(f"invalid {label}: {value!r}")
    return value


def split_context(ctx: str) -> tuple[str, str]:
    return (p := ctx.partition(":"))[0], p[2].strip("/")


def project_of(ctx: str) -> str:
    return Path(split_context(ctx)[1]).name


def as_cites(value: Any) -> tuple[str, ...]:
    s = value.strip() if isinstance(value, str) else ""
    return tuple(str(v) for v in value if v) if isinstance(value, list) else (s,) if s else ()


def parse(text: str) -> tuple[dict[str, Any], str]:
    if not (m := FRONT.match(text)):
        return {}, text
    meta, cur = {}, None
    unq = lambda v: s[1:-1] if len(s := v.strip()) >= 2 and s[0] == s[-1] and s[0] in ("'", '"') else s  # noqa: E731
    for line in (r.strip() for r in m[1].splitlines() if r.strip()):
        if cur and line.startswith("- "):
            meta.setdefault(cur, []).append(unq(line[2:]))
        elif ":" not in line:
            cur = None
        else:
            name, val = (p := line.partition(":"))[0].strip(), p[2].strip()
            arr = val[:1] == "[" and val[-1:] == "]"
            items = [unq(x) for x in val[1:-1].split(",") if x.strip()] if arr else unq(val)
            meta[name], cur = ([], name) if not val else (items, None)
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
    return "---\n" + "\n".join(out + [f"{k}: {v}" for k, v in defaults if k not in seen]) + "\n---\n" + body


def title_of(meta: Mapping[str, Any], body: str, fallback: str) -> str:
    return str(t).strip() if (t := meta.get("title")) else (m[1].strip() if (m := HEADING.search(body)) else fallback)


def target_path(base: str, kind: str, local_id: str, title: str, lane: str | None) -> str:
    check(base, "context path", rel=True), check(local_id, "record id")
    if kind in NUMBERED:
        slug = SLUG.sub("-", title.lower()).strip("-")[:48]
        return f"{base}/{NUMBERED[kind][1]}/{f'{local_id}-{slug}' if slug else local_id}.md"
    if kind in ("master-plan", *FOLDERS):
        return f"{base}/plans/master.md" if kind == "master-plan" else f"{base}/{FOLDERS[kind]}/{local_id}.md"
    if kind in ("deviation", "notes"):
        return f"{base}/lanes/{check(lane or 'main', 'lane')}/{f'{local_id}.md' if kind == 'deviation' else 'notes.md'}"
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
    lanes = [ln.id for ln in state.of(Lane) if ln.context and split_context(ln.context)[0] == repo_name]
    return [lane_id] if lane_id and lane_id in state.subjects else lanes


def index_rows(state: State, ctx: str) -> list[str]:
    pfx = f"{project_of(ctx)}/"
    recs = sorted((r for r in state.of(Record) if r.commit and r.id.startswith(pfx)), key=lambda r: r.id)
    out = [f"{r.id} [{r.kind} {r.status}] {r.title}" + (f" cites:{','.join(r.cites)}" if r.cites else "") for r in recs]
    return [s if len(s) <= 120 else f"{s[:119]}…" for s in out]


async def owner_words(ctx: str) -> dict[str, str]:
    repo_name, base = split_context(ctx)
    if (target := REPOS.get(repo_name)) is None or (clone := target.clone) is None:
        return {}
    g = ("git", "-C", str(clone))
    code, listed = await spawned(*g, "ls-tree", "--name-only", "origin/HEAD", f"{base}/constraints/")
    paths = [f"{base}/RULES.md", f"{base}/brief.md", *(listed.split() if code == 0 else [])]
    shown = await asyncio.gather(*(spawned(*g, "show", f"origin/HEAD:{p}") for p in paths))
    return {p.removeprefix(f"{base}/"): text.strip() for p, (c, text) in zip(paths, shown) if c == 0}


async def notes_for(ctx: str, lane: str) -> dict[str, str]:
    repo_name, base = split_context(ctx)
    if (target := REPOS.get(repo_name)) is None or (clone := target.clone) is None:
        return {}
    g, path = ("git", "-C", str(clone)), f"{base}/lanes/{lane}/notes.md"
    (_, sha), (code, text) = await asyncio.gather(
        spawned(*g, "rev-parse", "origin/HEAD"), spawned(*g, "show", f"origin/HEAD:{path}")
    )
    return {"read": sha.strip(), "text": text} if code == 0 else {}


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
    d, existing, new_ctx = event.data, state.subjects.get(event.subject), event.data.get("context")
    fresh = Lane(id=event.subject, wait=OWNER, channel=model.dashboard(event.subject))
    old = existing if isinstance(existing, Lane) else fresh
    same = old is existing and (new_ctx is None or old.context == new_ctx)
    upd = {"model": d.get("model") or old.model, "context": new_ctx or old.context}
    upd |= {"indexed": old.indexed if same else None, "channel": d.get("channel") or old.channel}
    upd |= {"brief": d.get("brief", old.brief), "briefed": len(old.ledger) if "brief" in d else old.briefed}
    upd |= {"curated": event.at if d.get("fresh") else old.curated}
    state = state.put(lane := replace(old, **upd, context_held=d.get("context_held", old.context_held)))
    made = [Effect("channel.create", {"lane": lane.id})] if lane.context and lane.channel.startswith(model.WEB) else []
    moved = old is existing and old.channel != lane.channel
    for dec in (x for x in state.live(Decision) if moved and x.lane == lane.id):
        state, more = publish(state, event, addressed(state, event, f"post-{event.seq}.{dec.id}", dec.id, dec.doc))
        made += more
    for p in () if lane.context_held else queued_ops(state, lane.id):
        state = update_pending(state, (r for r, _ in p.records), match="queued", status="pending")
        state = state.put(replace(p, queued=None, effect=f"{event.seq}.{len(made)}"))
        made.append(Effect("context.write", dict(p.queued)))
    if not lane.context or same:
        return state, made
    repo_name, base = split_context(lane.context)
    project, op_id = Path(base).name, f"ctx-op-{event.seq}"
    op = Pending(id=op_id, wait=None, op="context.read", repo=repo_name, lane=lane.id)
    rd = {"repo": repo_name, "base": base, "project": project, "lane": lane.id, "op": op_id}
    state, effects = state.put(op), [*made, Effect("context.read", rd)]
    devs = (r for r in state.live(Record) if r.kind == "deviation" and r.lane in (None, lane.id))
    if not (orphans := [r for r in devs if r.id.startswith(f"{project}/")]):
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


def update_pending(state: State, ids: Iterable[str], *, match: str = "pending", **kw: Any) -> State:
    recs = [replace(r, **kw) for i in ids if isinstance(r := state.subjects.get(i), Record) and r.status == match]
    return state.put(*recs) if recs else state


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
    else:
        if kind in NUMBERED or (kind == "deviation" and not raw_id):
            if lane.indexed is None:
                raise PermissionError(f"{lane.id} has not finished indexing {lane.context}")
            prefix, width = (NUMBERED[kind][0], NUMBERED[kind][2]) if kind in NUMBERED else (f"DV-{rec_lane}-", 2)
            local_id = next_id(state, project, prefix, width)
        elif derived:
            local_id = check(derived, "record id")
        elif isinstance(raw_name, str) and ("/" in raw_name or "\\" in raw_name):
            raise ValueError(f"invalid record name: {raw_name!r}")
        else:
            local_id = check(Path(raw_name or f"rec-{seq}").stem, "record id")
        rel_path = target_path(base, kind, local_id, title_of(meta, body, local_id), rec_lane)
    head = {"lane": lane, "repo": repo_name, "base": base, "id": f"{project}/{local_id}", "local": local_id}
    rest = {"kind": kind, "path": rel_path, "title": title_of(meta, body, local_id), "rec_lane": rec_lane}
    return head | rest | {"existing": existing, "meta": meta, "text": text}


def resolve_put(state: State, subject: str, data: Mapping[str, Any], seq: int = 0) -> list[dict[str, Any]]:
    if (raw := data.get("files")) is not None and (not isinstance(raw, list) or not raw):
        raise ValueError("context.put files must be a non-empty list")
    shared = {k: data[k] for k in ("run", "lane") if data.get(k)}
    items = [shared | item for item in raw] if raw is not None else [dict(data)]
    work, out, paths, ids = state, [], set(), set()
    for i, item in enumerate(items):
        p = resolve_one(work, subject, item, seq + i)
        if out and (p["repo"], p["base"]) != (out[0]["repo"], out[0]["base"]):
            raise ValueError("context.put files must target one context directory")
        if p["path"] in paths or p["id"] in ids:
            what, val = ("target path", p["path"]) if p["path"] in paths else ("record id", p["id"])
            raise ValueError(f"duplicate {what} in context.put: {val}")
        paths.add(p["path"]), ids.add(p["id"]), out.append(p)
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
    p = pending_for(state, ev) if state is not None and k == "effect.failed" else None
    mine = p.id == op if p is not None else ev.subject.startswith(f"{op[7:]}.")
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
        if seq <= (stream := state["cci:context"]).cursor:
            return state, []
        state = state.put(replace(stream, cursor=seq))
    items = resolve_put(state, event.subject, event.data, event.seq)
    day, first, files, records = datetime.fromtimestamp(event.at, UTC).date().isoformat(), items[0], [], []
    held, st = first["lane"].context_held, "queued" if first["lane"].context_held else "pending"
    for p in items:
        old, rel_path = p["existing"] if isinstance(p["existing"], Record) else None, p["path"]
        skip = rel_path.rpartition("/")[0] == p["base"] and Path(rel_path).name in ROOT_IDLESS
        lid = None if p["kind"] in IDLESS_KINDS else p["local"]
        text = p["text"] if skip else stamp(p["text"], lid, p["rec_lane"], kind=p["kind"], updated=day)
        if not skip:
            rec = {"id": p["id"], "wait": old.wait if old else None, "kind": p["kind"], "path": rel_path}
            rec |= {"title": p["title"], "status": st, "cites": as_cites(p["meta"].get("cites"))}
            rec |= {"lane": first["lane"].id, "commit": old.commit if old else "", "repo": p["repo"]}
            records.append(Record(**rec, run=event.data.get("run")))
        files.append({"id": p["id"], "path": rel_path, "text": text, "title": p["title"]})
    om = {"repo": first["repo"], "lane": first["lane"].id, "record": first["id"], "path": first["path"]}
    recs, op_id = tuple((p["id"], p["path"]) for p in items), f"ctx-op-{event.seq}"
    extra = {"read": event.data.get("read", ""), **({"files": files} if len(files) > 1 else {"text": files[0]["text"]})}
    payload = {k: first[k] for k in ("repo", "base", "path", "id", "title")} | {"lane": first["lane"].id, "op": op_id}
    op = Pending(id=op_id, wait=None, op="context.write", records=recs, queued=payload | extra if held else None, **om)
    return state.put(*records, op), ([] if held else [Effect("context.write", payload | extra)])


@on("context.written")
def written(state: State, event: Event) -> Result:
    state = state.drop(op_id) if (op_id := event.data.get("op")) and op_id in state.subjects else state
    if raw := event.data.get("pr"):
        pr = int(str(raw).rstrip("/").rpartition("/")[2])
        state = update_pending(state, event.data.get("ids") or (event.subject,), pr=pr)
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
    detail, out = ", ".join(f"{k}: {v}" for k, v in sorted(red.items())), []
    for pr, recs in sorted(by_pr.items()):
        r0, extra = recs[0], {"ids": [r.id for r in recs], "paths": [r.path for r in recs]} if len(recs) > 1 else {}
        info = {"op": "context.check", "id": r0.id, "path": r0.path, "repo": repo_name, "lane": r0.lane, "pr": pr}
        out.append((r0.id, info | {"error": f"PR #{pr} check failed ({detail})"} | extra))
    return out


@on("context.merged")
def merged(state: State, event: Event) -> Result:
    s, number, commit = event.subject, event.data.get("number"), event.data["commit"]
    op = Pending(id=f"ctx-op-{event.seq}", wait=None, op="context.read", repo=s)
    prev = sorted({ln.indexed for ln in state.of(Lane) if ln.indexed and split_context(ln.context or "")[0] == s})
    extra = ({"number": number} if number is not None else {}) | ({"since": prev} if prev else {})
    return state.put(op), [Effect("context.read", {"repo": s, "commit": commit, "op": op.id} | extra)]


@on("context.failed")
def ctx_failed(state: State, event: Event) -> Result:
    d = event.data
    state = state.drop(op_id) if (op_id := d.get("op_id")) and op_id in state.subjects else state
    state = update_pending(state, d.get("ids") or ([d["id"]] if d.get("id") else ()), status="failed")
    return wake_lanes(state, event, affected_lanes(state, d["repo"], d.get("lane")))


prev_failed = HANDLERS["effect.failed"]


def pending_for(state: State, event: Event) -> Pending | None:
    oid = r["op"] if isinstance(r := event.data.get("refused"), Mapping) and isinstance(r.get("op"), str) else ""
    by_eff = next((p for p in state.of(Pending) if p.effect == event.subject), None)
    op = state.subjects.get(oid) if oid else by_eff or state.subjects.get(f"ctx-op-{event.subject.partition('.')[0]}")
    return op if isinstance(op, Pending) else None


@on("effect.failed")
def effect_failed(state: State, event: Event) -> Result:
    state, effects = prev_failed(state, event)
    if (op := pending_for(state, event)) is None or event.data.get("kind") != op.op:
        return state, effects
    state = state.put(replace(op, error=str(event.data.get("error") or "")))
    state = update_pending(state, [r for r, _ in op.records] or ([op.record] if op.record else ()), status="failed")
    state, more = wake_lanes(state, event, affected_lanes(state, op.repo, op.lane))
    return state, [*effects, *more]


@on("context.indexed")
def indexed(state: State, event: Event) -> Result:
    repo_name, commit, wake = event.subject, event.data["commit"], set()
    state = state.drop(op_id) if (op_id := event.data.get("op")) and op_id in state.subjects else state
    base, proj = event.data.get("base"), event.data.get("project")
    removed_paths, upserted = set(event.data.get("removed") or ()), {item["id"] for item in event.data["records"]}
    pfx = f"{base.strip('/')}/" if base else ""
    gone = (r for r in state.of(Record) if r.id not in upserted and r.repo in ("", repo_name))
    gone = (r for r in gone if r.path in removed_paths or (pfx and r.commit and r.path.startswith(pfx)))
    drop_ids = [i for r in gone for i in (r.id, *([f"ruling-{r.id}"] if f"ruling-{r.id}" in state.subjects else []))]
    state = state.drop(*drop_ids) if drop_ids else state
    for item in event.data["records"]:
        project, record_id = item["project"], item["id"]
        kind = PREFIXES.get(record_id.partition("/")[2][:2], item["kind"])
        status, cites = item["status"], tuple(item.get("cites") or ())
        lane, existing = bound_lane(state, repo_name, project, item.get("lane")), state.subjects.get(record_id)
        ok_d = kind == "deviation" and status == "open" and qualifies(state, cites, item.get("criterion"))
        wait = until(lane.id) if ok_d and lane is not None else None
        rf = {"id": record_id, "wait": wait, "kind": kind, "path": item["path"], "title": item["title"]}
        rf |= {"status": status, "cites": cites, "lane": lane.id if lane else item.get("lane")}
        rf |= {"commit": commit, "repo": repo_name, "run": existing.run if isinstance(existing, Record) else None}
        state = state.put(rec := Record(**rf))
        if kind == "ruling" and status != "superseded":
            sup = item.get("supersedes")
            if sup and not sup.startswith("ruling-"):
                sup = f"ruling-{project}/{sup}" if "/" not in sup else f"ruling-{sup}"
            rl = {"id": f"ruling-{record_id}", "wait": None, "words": item.get("words") or rec.title, "at": event.at}
            rl |= {"supersedes": sup, "scope": lane.id if lane else project, "source": item.get("source", "")}
            state = state.put(Ruling(**rl))
        elif kind == "ruling" and f"ruling-{record_id}" in state.subjects:
            state = state.drop(f"ruling-{record_id}")
        if wait is not None and lane is not None and not (isinstance(existing, Record) and existing.open):
            wake.add(lane.id)
    for lane in list(state.of(Lane)):
        if lane.context and (parts := split_context(lane.context))[0] == repo_name:
            full = (base and parts[1] == base.strip("/")) or (proj and not base and Path(parts[1]).name == proj)
            if full or (base is None and lane.indexed is not None):
                state = state.put(replace(lane, indexed=commit))
    return wake_lanes(state, event, wake)


def cited(doc: Mapping[str, Any]) -> tuple[str, ...]:
    about = (doc["about"],) if isinstance(doc.get("about"), str) and doc["about"] else ()
    return tuple(dict.fromkeys((*about, *(target for target, _ in REF.findall(json.dumps(doc))))))


def deviations(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    citing: dict[str, list[str]] = {}
    for d in after.live(Decision):
        for id in cited(d.doc):
            citing.setdefault(id, []).append(d.id)
    for r in after.of(Record):
        if r.kind == "deviation" and (r.open or (r.status == "open" and (r.id in citing or qualifies(after, r.cites)))):
            lane_open = bool(r.lane and r.lane in after.subjects and after[r.lane].open)
            want = until(*citing[r.id]) if r.id in citing else until(r.lane) if lane_open else None
            after = after.put(replace(r, wait=want)) if r.wait != want else after
    return after, effects


AFTER.append(deviations)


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
    auto = f"notes-{lane}" if kind == "notes" and lane else "requirements" if kind == "requirements" else ""
    if not (local_id := str(meta.get("id") or "").strip() or auto):
        return None
    kind, title = PREFIXES.get(local_id[:2], kind), title_of(meta, body, local_id)
    entry = {"id": f"{project}/{local_id}", "project": project, "kind": kind, "path": path, "title": title}
    entry |= {"status": str(meta.get("status") or "open"), "cites": list(as_cites(meta.get("cites"))), "lane": lane}
    if kind == "ruling":
        q = m[1].strip() if (m := QUOTE.search(body)) else title
        words = str(meta["words"]).strip() if meta.get("words") else q
        entry |= {"words": words, "source": str(meta.get("source") or "")}
        entry |= {"supersedes": str(s)} if (s := meta.get("supersedes")) else {}
    return entry | ({"criterion": str(c)} if kind == "deviation" and (c := meta.get("criterion")) else {})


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
            await git(target.clone, "worktree", "add", "-b", branch, str(wt := Path(tmp) / "wt"), head)
            try:
                g, root, read = ("git", "-C", str(wt)), wt.resolve(), str(data.get("read") or "").strip()
                targets = [(safe_dest(wt, data["base"], f["path"]), f) for f in files]
                if read and (not HEX.fullmatch(read) or (await spawned(*g, "cat-file", "-e", f"{read}^{{commit}}"))[0]):
                    raise RuntimeError(f"invalid --read commit {read!r}: pass the commit SHA you read on main")
                for dest, f in targets:
                    lid = f["id"].partition("/")[2]
                    for other in dest.parent.glob(f"{lid}*.md") if PREFIXES.get(lid[:2]) in NUMBERED else ():
                        if other != dest and (other.stem == lid or other.stem.startswith(f"{lid}-")):
                            rel = other.relative_to(root).as_posix()
                            raise RuntimeError(f"{f['id']} already exists on main at {rel}")
                    was = await spawned(*g, "rev-parse", f"{read}:{f['path']}") if read else (1, "")
                    now = await spawned(*g, "rev-parse", f"HEAD:{f['path']}")
                    if (read and was[0] == 0 and now[0]) or (now[0] == 0 and (not read or was[0] or now[1] != was[1])):
                        tail = f"changed on main since {read}: re-read at main" if read else "is on main"
                        raise RuntimeError(f"{f['path']} {tail}: pass --read <commit you read>")
                for dest, f in targets:
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_text(f["text"])
                await git(wt, "add", *paths)
                out = {"repo": repo_name, "path": rel_path} | multi | ({"op": data["op"]} if data.get("op") else {})
                if (await spawned(*g, "diff", "--cached", "--quiet"))[0] == 0:
                    return "context.written", record_id, out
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
        err = {"op": "context.write", "id": record_id, "repo": repo_name, "path": rel_path, "lane": data["lane"]}
        err |= {"error": repr(error)} | multi | ({"op_id": data["op"]} if data.get("op") else {})
        return "context.failed", record_id, err


@executor("context.read")
async def read(id: str, effect: Effect, state: State) -> Outcome:
    data = effect.data
    repo_name, base, commit, number = data["repo"], data.get("base"), data.get("commit", ""), data.get("number")
    try:
        if (target := repo(repo_name)).clone is None or (base is None and not target.context()):
            raise RuntimeError(f"{repo_name} has no clone or context root")
        sha, g = await fetch(target.clone), ("git", "-C", str(target.clone))
        if base is not None:
            out = await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", base)
            present, removed, prefix = [ln for ln in out.splitlines() if ln], [], f"{base.strip('/')}/"
        else:
            s = data.get("since") or []
            code, fork = await spawned(*g, "merge-base", "--octopus", *([s] if isinstance(s, str) else s), sha)
            if s and code == 0:
                present, removed = diff_paths(await git(target.clone, "diff", "--name-status", "-M", fork.strip(), sha))
            else:
                listed = await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", target.context())
                present = listed.splitlines()
                in_repo = (r for r in state.of(Record) if r.repo == repo_name and r.commit)
                removed = [r.path for r in in_repo if r.path not in present]
            key = (repo_name, "pending", number)
            present += [r.path for r in state.of(Record) if number is not None and (r.repo, r.status, r.pr) == key]
            prefix = f"{target.context().strip('/')}/"
        if not ((dest := checkout_dir(repo_name)) / ".git").exists():
            dest.mkdir(parents=True, exist_ok=True)
            await git(dest, "init", "-q")
        await git(dest, "fetch", "--no-tags", str(target.clone), sha)
        await git(dest, "checkout", "--detach", "--force", "FETCH_HEAD")
        await git(dest, "clean", "-fdx")
        ok = lambda p: p.startswith(prefix) and p.endswith(".md") and (base is not None or "/" in p[len(prefix) :])  # noqa: E731
        kept_removed, records = [p for p in dict.fromkeys(removed) if ok(p)], []
        for path in (p for p in dict.fromkeys(present) if ok(p)):
            project = data["project"] if base is not None else path.removeprefix(prefix).split("/", 1)[0]
            show_code, content = await spawned(*g, "show", f"{sha}:{path}")
            if show_code != 0:
                kept_removed.append(path)
            elif entry := record_entry(project, path, content):
                records.append(entry)
        out_data: dict[str, Any] = {"commit": sha, "records": records, "removed": list(dict.fromkeys(kept_removed))}
        out_data |= {k: data[k] for k in ("base", "project", "lane", "op") if data.get(k) is not None}
        return "context.indexed", repo_name, out_data
    except Exception as error:
        keys = (("op", "op_id"), ("lane", "lane"), ("project", "project"), ("number", "number"))
        err: dict[str, Any] = {"op": "context.read", "repo": repo_name, "commit": commit, "error": repr(error)}
        err |= {d: data[s] for s, d in keys if data.get(s) is not None}
        return "context.failed", data.get("lane") or repo_name, err
