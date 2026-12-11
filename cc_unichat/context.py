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

from . import config, model
from .changes import CONFIG, PLUGIN, RED, REPOS, gh, repo, spawned
from .doc import REF
from .effects import EXECUTORS, HOME, Outcome, Refused, executor
from .model import OWNER, Ask, Decision, Effect, Event, Lane, Record, Ruling, Run, State, Subject, Wait, until
from .reduce import AFTER, HANDLERS, RULES, Result, addressed, deliver, on, publish, settle

MODELS = ("fable", "opus", "sonnet")
NUMBERED = {"ruling": ("RL", "rulings", 3), "question": ("QN", "questions", 2), "chunk": ("CH", "plans", 2)}
NUMBERED |= {"constraint": ("CN", "constraints", 3), "observation": ("OB", "observations", 3)}
PREFIXES = {"RL": "ruling", "QN": "question", "CH": "chunk", "RS": "research", "EC": "edge", "DV": "deviation"}
PREFIXES |= {"CN": "constraint", "OB": "observation"}
FOLDERS = {"research": "research", "edge": "edges"}
ROOT_IDLESS = frozenset({"PRIMER.md", "RULES.md", "brief.md", "architecture.md", "terms.md"})
IDLESS_KINDS = frozenset({"notes", "requirements"})
FRONT = re.compile(r"\A---\r?\n(.*?)\r?\n---(?:\r?\n|\Z)", re.DOTALL)
HEADING, QUOTE = re.compile(r"^#\s+(.+)$", re.MULTILINE), re.compile(r"^>\s*(.+)$", re.MULTILINE)
DIGITS, DV_ID, HEX = re.compile(r"(\d+)"), re.compile(r"DV-(.+)-(\d+)"), re.compile(r"[0-9a-fA-F]{7,40}")
SLUG, PART = re.compile(r"[^a-z0-9]+"), re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


@dataclass(frozen=True, kw_only=True)
class Pending(Subject):
    op: str
    repo: str
    lane: str | None = None
    record: str | None = None
    path: str | None = None
    records: tuple[tuple[str, str], ...] = ()
    error: str = ""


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
    if meta.get("title"):
        return str(meta["title"]).strip()
    return m[1].strip() if (m := HEADING.search(body)) else fallback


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
    lane = replace(old, model=data.get("model") or old.model, context=new_ctx or old.context)
    lane = replace(lane, indexed=old.indexed if same_ctx else None, channel=data.get("channel") or old.channel)
    lane = replace(
        lane, brief=data.get("brief", old.brief), briefed=len(old.ledger) if "brief" in data else old.briefed
    )
    lane = replace(lane, curated=event.at if data.get("fresh") else old.curated)
    state = state.put(lane)
    made = [Effect("channel.create", {"lane": lane.id})] if lane.context and lane.channel.startswith(model.WEB) else []
    for d in (d for d in state.live(Decision) if d.lane == lane.id and old is existing and old.channel != lane.channel):
        state, more = publish(state, event, addressed(state, event, f"post-{event.seq}.{d.id}", d.id, d.doc))
        made += more
    if not lane.context or same_ctx:
        return state, made
    repo_name, base = split_context(lane.context)
    project = Path(base).name
    op = Pending(id=f"ctx-op-{event.seq}", wait=None, op="context.read", repo=repo_name, lane=lane.id)
    read_data = {"repo": repo_name, "base": base, "project": project, "lane": lane.id, "op": op.id}
    state, effects = state.put(op), [*made, Effect("context.read", read_data)]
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


def owns(r: Record, op: str | None = None, pr: int | None = None, claimed: Iterable[str] = ()) -> bool:
    return r.id in claimed or (r.pr == pr if pr is not None else (r.op == op if r.op else r.pr is None) if op else True)


def release_pending(state: State, ids: Iterable[str], status: str, **kw: Any) -> tuple[State, bool]:
    op, pr, claimed = kw.get("op"), kw.get("pr"), kw.get("claimed", ())
    drop_pr, head, recs = kw.get("drop_pr", False), kw.get("head"), []
    for i in ids:
        if isinstance(r := state.subjects.get(i), Record) and r.status == "pending" and owns(r, op, pr, claimed):
            c = head if head and r.id in claimed else r.commit
            s, ln, p = (r.prior[0], r.prior[1], None) if r.prior else (status, r.lane, None if drop_pr else r.pr)
            recs.append(replace(r, status=s, lane=ln, pr=p, prior=None, op=None, commit=c))
    return (state.put(*recs), True) if recs else (state, False)


def next_id(state: State, project: str, prefix: str, width: int) -> str:
    head = f"{project}/{prefix}"
    nums = [int(m[1]) for r in state.of(Record) if r.id.startswith(head) and (m := DIGITS.fullmatch(r.id[len(head) :]))]
    return f"{prefix}{max(nums, default=0) + 1:0{width}d}"


def resolve_one(
    state: State, subject: str, data: Mapping[str, Any], seq: int = 0, ids_state: State | None = None
) -> dict[str, Any]:
    text, raw_name, read = data.get("text", ""), data.get("name"), str(data.get("read") or "").strip()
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
    existing, probe = state.subjects.get(f"{project}/{derived}") if derived else None, False
    if isinstance(existing, Record):
        local_id, rel_path, kind = derived, existing.path, existing.kind or kind
        if not (valid_rel(rel_path) and rel_path.startswith(f"{base}/")):
            raise ValueError(f"{rel_path} escapes {base}")
        if raw_id and (kind in NUMBERED or kind == "deviation") and existing.status == "pending":
            busy = any(
                s.op == "context.write" and not s.error and any(i == existing.id for i, _ in s.records)
                for s in state.of(Pending)
            )
            if busy or not read:
                tail = "" if busy else "; pass --read <commit> if already merged"
                raise ValueError(f"{existing.id} already has a pending put{tail}")
            probe = True
    else:
        if kind in NUMBERED or (kind == "deviation" and not raw_id):
            if lane.indexed is None:
                raise PermissionError(f"{lane.id} has not finished indexing {lane.context}")
            if raw_id and kind in NUMBERED:
                msg = f"{project}/{raw_id} is not indexed; wait for indexing before updating it,"
                raise ValueError(f"{msg} or omit id: only to create a new {kind}")
            prefix, width = (NUMBERED[kind][0], NUMBERED[kind][2]) if kind in NUMBERED else (f"DV-{rec_lane}-", 2)
            local_id = next_id(ids_state or state, project, prefix, width)
        elif derived:
            local_id = check(derived, "record id")
        else:
            if isinstance(raw_name, str) and ("/" in raw_name or "\\" in raw_name):
                raise ValueError(f"invalid record name: {raw_name!r}")
            local_id = check(Path(raw_name or f"rec-{seq}").stem, "record id")
        rel_path = target_path(base, kind, local_id, title_of(meta, body, local_id), rec_lane)
    title = title_of(meta, body, local_id)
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
        if p["path"] in paths or p["id"] in ids:
            label, val = ("target path", p["path"]) if p["path"] in paths else ("record id", p["id"])
            raise ValueError(f"duplicate {label} in context.put: {val}")
        paths.add(p["path"]), ids.add(p["id"]), out.append(p)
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
    day, first, op_id = datetime.fromtimestamp(event.at, UTC).date().isoformat(), items[0], f"ctx-op-{event.seq}"
    lid0, files, records = first["lane"].id, [], []
    for p in items:
        ex, rel_path, probe = p["existing"], p["path"], p["probe"]
        skip = rel_path.rpartition("/")[0] == p["base"] and Path(rel_path).name in ROOT_IDLESS
        lid = None if p["kind"] in IDLESS_KINDS else p["local"]
        text = p["text"] if skip else stamp(p["text"], lid, p["rec_lane"], kind=p["kind"], updated=day)
        if not skip and not probe:
            if isinstance(ex, Record) and ex.commit:
                prior = ex.prior or ((ex.status, ex.lane) if ex.status != "pending" else ("open", ex.lane))
                rec = replace(ex, status="pending", lane=lid0, pr=None, prior=prior, op=op_id)
            else:
                cites, run_id = as_cites(p["meta"].get("cites")), event.data.get("run")
                rec = Record(id=p["id"], wait=None, kind=p["kind"], path=rel_path, title=p["title"], status="pending")
                rec = replace(rec, cites=cites, lane=lid0, repo=p["repo"], run=run_id, op=op_id)
            records.append(rec)
        extra = {"pending": ex.commit} if probe else {}
        files.append({"id": p["id"], "path": rel_path, "text": text, "title": p["title"]} | extra)
    op = Pending(id=op_id, wait=None, op="context.write", repo=first["repo"], lane=lid0)
    op = replace(op, record=first["id"], path=first["path"], records=tuple((p["id"], p["path"]) for p in items))
    single = {"text": files[0]["text"]} | ({"pending": files[0]["pending"]} if "pending" in files[0] else {})
    head = {"repo": first["repo"], "base": first["base"], "path": first["path"], "id": first["id"]}
    tail = {"title": first["title"], "lane": lid0, "op": op.id, "read": event.data.get("read", "")}
    payload = head | tail | ({"files": files} if len(files) > 1 else single)
    return state.put(*records, op), [Effect("context.write", payload)]


@on("context.written")
def written(state: State, event: Event) -> Result:
    if (op_id := event.data.get("op")) and op_id in state.subjects:
        state = state.drop(op_id)
    ids, claimed = event.data.get("ids") or (event.subject,), set(event.data.get("claimed") or ())
    head = event.data.get("head")
    if raw := event.data.get("pr"):
        pr, lane, recs = int(str(raw).rstrip("/").rpartition("/")[2]), event.data.get("lane"), []
        for i in ids:
            if not (isinstance(r := state.subjects.get(i), Record) and r.status == "pending"):
                continue
            if owns(r, op_id, claimed=claimed):
                ext = {"lane": lane or r.lane, "prior": r.prior or ("open", r.lane), "op": op_id}
                recs.append(replace(r, pr=pr, **(ext | {"commit": head or r.commit} if r.id in claimed else {})))
        state = state.put(*recs) if recs else state
    elif event.data.get("unchanged"):
        state, _ = release_pending(state, ids, "open", op=op_id, claimed=claimed, drop_pr=True, head=head)
    return state, []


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
    op, out = "context.closed" if closed else "context.check", []
    for pr, recs in sorted(by_pr.items()):
        err = f"PR #{pr} closed without merging" if closed else f"PR #{pr} check failed ({detail})"
        base = {"op": op, "id": recs[0].id, "path": recs[0].path, "repo": repo_name, "lane": recs[0].lane, "pr": pr}
        multi = {"ids": [r.id for r in recs], "paths": [r.path for r in recs]} if len(recs) > 1 else {}
        out.append((recs[0].id, base | {"error": err} | multi))
    return out


@on("context.merged")
def merged(state: State, event: Event) -> Result:
    number, commit = event.data.get("number"), event.data["commit"]
    op = Pending(id=f"ctx-op-{event.seq}", wait=None, op="context.read", repo=event.subject)
    prev = sorted(
        {ln.indexed for ln in state.of(Lane) if ln.indexed and split_context(ln.context or "")[0] == event.subject}
    )
    extra = ({"number": number} if number is not None else {}) | ({"since": prev} if prev else {})
    return state.put(op), [Effect("context.read", {"repo": event.subject, "commit": commit, "op": op.id} | extra)]


@on("context.failed")
def ctx_failed(state: State, event: Event) -> Result:
    data = event.data
    if (op_id := data.get("op_id")) and op_id in state.subjects:
        state = state.drop(op_id)
    ids, pr = data.get("ids") or ([data["id"]] if data.get("id") else ()), data.get("pr")
    state, changed = release_pending(state, ids, "failed", op=op_id, pr=pr, drop_pr=data.get("op") == "context.closed")
    if pr is not None and not changed:
        return state, []
    return wake_lanes(state, event, affected_lanes(state, data["repo"], data.get("lane")))


prev_failed = HANDLERS["effect.failed"]


@on("effect.failed")
def effect_failed(state: State, event: Event) -> Result:
    state, effects = prev_failed(state, event)
    op = state.subjects.get(f"ctx-op-{event.subject.partition('.')[0]}")
    if not isinstance(op, Pending) or event.data.get("kind") != op.op:
        return state, effects
    state = state.put(replace(op, error=str(event.data.get("error") or "")))
    ids = [r for r, _ in op.records] or ([op.record] if op.record else ())
    state, _ = release_pending(state, ids, "failed", op=op.id)
    state, more = wake_lanes(state, event, affected_lanes(state, op.repo, op.lane))
    return state, [*effects, *more]


prev_ended = HANDLERS["run.ended"]


@on("run.ended")
def filed(state: State, event: Event) -> Result:
    was_open, (state, effects) = state[event.subject].open, prev_ended(state, event)
    run, lane = state[event.subject], state.subjects.get(state[event.subject].lane or "")
    done = run.role == "research" and run.outcome == "ok" and run.result and lane and lane.context
    if not was_open or not done or any(r.run == run.id for r in state.of(Record)):
        return state, effects
    text = f"---\nid: RS-{run.about}\n---\n\n# {state[run.about].brief.splitlines()[0]}\n\n{run.result}\n"
    return state, [*effects, Effect("context.file", {"lane": lane.id, "text": text, "run": run.id})]


@executor("context.file")
async def file_result(id: str, effect: Effect, state: State) -> Outcome:
    return "context.put", effect.data["lane"], {"text": effect.data["text"], "run": effect.data["run"]}


@on("context.indexed")
def indexed(state: State, event: Event) -> Result:
    repo_name, commit, wake = event.subject, event.data["commit"], set()
    if (op_id := event.data.get("op")) and op_id in state.subjects:
        state = state.drop(op_id)
    base, proj = event.data.get("base"), event.data.get("project")
    removed_paths, upserted = set(event.data.get("removed") or ()), {item["id"] for item in event.data["records"]}
    drop_ids = [
        id
        for rec in state.of(Record)
        if rec.id not in upserted
        and rec.repo in ("", repo_name)
        and (rec.path in removed_paths or bool(base and rec.commit and rec.path.startswith(f"{base.strip('/')}/")))
        for id in (rec.id, *([f"ruling-{rec.id}"] if f"ruling-{rec.id}" in state.subjects else []))
    ]
    state = state.drop(*drop_ids) if drop_ids else state
    for item in event.data["records"]:
        project, record_id = item["project"], item["id"]
        kind = PREFIXES.get(record_id.partition("/")[2][:2], item["kind"])
        status, cites = item["status"], tuple(item.get("cites") or ())
        lane, existing = bound_lane(state, repo_name, project, item.get("lane")), state.subjects.get(record_id)
        wait: Wait | None = None
        if kind == "deviation" and status == "open" and qualifies(state, cites, item.get("criterion")):
            wait = until(lane.id) if lane is not None else None
        rec = Record(id=record_id, wait=wait, kind=kind, path=item["path"], title=item["title"], status=status)
        run_id = existing.run if isinstance(existing, Record) else None
        rec = replace(
            rec, cites=cites, lane=lane.id if lane else item.get("lane"), commit=commit, repo=repo_name, run=run_id
        )
        state = state.put(rec)
        if kind == "ruling" and status != "superseded":
            sup = item.get("supersedes")
            if sup and not sup.startswith("ruling-"):
                sup = f"ruling-{project}/{sup}" if "/" not in sup else f"ruling-{sup}"
            scope, words = lane.id if lane is not None else project, item.get("words") or rec.title
            ruling = Ruling(id=f"ruling-{record_id}", wait=None, words=words, at=event.at, supersedes=sup, scope=scope)
            state = state.put(replace(ruling, source=item.get("source", "")))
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
    open_devs = [
        r
        for r in after.of(Record)
        if r.kind == "deviation" and (r.open or (r.status == "open" and (r.id in citing or qualifies(after, r.cites))))
    ]
    for rec in open_devs:
        lane_open = bool(rec.lane and rec.lane in after.subjects and after[rec.lane].open)
        want = until(*citing[rec.id]) if rec.id in citing else until(rec.lane) if lane_open else None
        after = after.put(replace(rec, wait=want)) if rec.wait != want else after
    return after, effects


AFTER.append(deviations)


async def git(clone: Path, *args: str) -> str:
    code, said = await spawned("git", "-C", str(clone), *args)
    if code:
        raise RuntimeError(f"git {' '.join(args)}: {said.strip() or f'exited {code}'}")
    return said


async def fetch(clone: Path, ref: str = "HEAD", *, track: bool = True) -> str:
    """Return origin's REF, fetched into a ref only this call writes, so another fetch of the clone, ccu's or another
    tool's, holds no lock this fetch can fail on. origin's REF then moves forward to it only from the value read."""
    into, g = f"refs/ccu/fetch/{uuid.uuid4().hex}", ("git", "-C", str(clone))
    try:
        await git(clone, "fetch", "-q", "--no-tags", "--no-write-fetch-head", "--refmap=", "origin", f"+{ref}:{into}")
        sha = (await git(clone, "rev-parse", into)).strip()
    finally:
        await spawned(*g, "update-ref", "-d", into)
    code, old = await spawned(*g, "rev-parse", "-q", "--verify", tracked := f"refs/remotes/origin/{ref}")
    if track and code == 0 and (await spawned(*g, "merge-base", "--is-ancestor", old.strip(), sha))[0] == 0:
        await spawned(*g, "update-ref", tracked, sha, old.strip())
    return sha


@executor("config.fetch")
async def refetch(id: str, effect: Effect, state: State) -> Outcome:
    name, clone, head = config.target()
    if (await git(clone, "rev-parse", "--abbrev-ref", "origin/HEAD")).strip() != f"origin/{effect.data['base']}":
        return None
    await fetch(clone, effect.data["base"])
    config.found.cache_clear(), config.repo_file.cache_clear()
    if not (diff := await git(clone, "diff", "--name-only", head, (new := config.target()[2]), "--", CONFIG, PLUGIN)):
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
    entry: dict[str, Any] = {
        "id": f"{project}/{local_id}",
        "project": project,
        "kind": kind,
        "path": path,
        "title": title,
    }
    entry |= {"status": str(meta.get("status") or "open"), "cites": list(as_cites(meta.get("cites"))), "lane": lane}
    if kind == "ruling":
        q = m[1].strip() if (m := QUOTE.search(body)) else title
        entry["words"] = str(meta["words"]).strip() if meta.get("words") else q
        entry["source"] = str(meta.get("source") or "")
        if meta.get("supersedes"):
            entry["supersedes"] = str(meta["supersedes"])
    if kind == "deviation" and meta.get("criterion"):
        entry["criterion"] = str(meta["criterion"])
    return entry


@executor("context.write")
async def write(id: str, effect: Effect, state: State) -> Outcome:
    data, repo_name, rel_path, record_id = effect.data, effect.data["repo"], effect.data["path"], effect.data["id"]
    files = data.get("files") or [
        {"id": record_id, "path": rel_path, "text": data["text"], "title": data["title"]}
        | ({"pending": data["pending"]} if "pending" in data else {})
    ]
    ids, paths = [f["id"] for f in files], [f["path"] for f in files]
    multi = {"ids": ids, "paths": paths} if len(files) > 1 else {}
    claimed = [f["id"] for f in files if "pending" in f]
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
                g, wt_root = ("git", "-C", str(wt)), wt.resolve()
                targets, read = [(safe_dest(wt, data["base"], f["path"]), f) for f in files], data.get("read", "")
                if read and (
                    not HEX.fullmatch(read) or (await spawned(*g, "rev-parse", "--verify", f"{read}^{{commit}}"))[0]
                ):
                    raise RuntimeError(f"unknown --read commit {read!r}")
                for dest, f in targets:
                    lid, fp = f["id"].partition("/")[2], f["path"]
                    for p in dest.parent.glob(f"{lid}*.md") if PREFIXES.get(lid[:2]) in NUMBERED else ():
                        if p != dest and (p.stem == lid or p.stem.startswith(f"{lid}-")):
                            at = p.relative_to(wt_root).as_posix()
                            raise RuntimeError(f"{f['id']} already exists on main at {at}")
                    was = await spawned(*g, "rev-parse", f"{read}:{fp}") if read else (1, "")
                    now = await spawned(*g, "rev-parse", f"HEAD:{fp}")
                    if (pc := f.get("pending")) is not None:
                        prev = await spawned(*g, "rev-parse", f"{pc}:{fp}") if pc else (1, "")
                        if now[0] != 0 or (prev[0] == 0 and prev[1] == now[1]):
                            raise RuntimeError(f"{f['id']} already has a pending put")
                    deleted = read and was[0] == 0 and now[0] != 0
                    if deleted or (now[0] == 0 and (not read or was[0] != 0 or now[1] != was[1])):
                        raise RuntimeError(f"{fp} changed on main since {read or 'no --read'}")
                for dest, f in targets:
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_text(f["text"])
                await git(wt, "add", *paths)
                out = {"repo": repo_name, "path": rel_path} | multi | ({"op": data["op"]} if data.get("op") else {})
                out |= {"claimed": claimed, "lane": data["lane"], "head": head} if claimed else {}
                if (await spawned(*g, "diff", "--cached", "--quiet"))[0] == 0:
                    return "context.written", record_id, out | {"unchanged": True}
                await git(wt, "commit", "-m", headline)
                await git(wt, "push", "-u", "--force", "origin", branch)
                lines = "\n".join(f"- `{f['id']}` (`{f['path']}`)" for f in files)
                one_body = f"Context record `{record_id}` (`{rel_path}`)."
                body = f"Context records:\n{lines}" if len(files) > 1 else one_body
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
        sha = await fetch(target.clone)
        probe_pending: set[str] = set()
        if base is not None:
            out = await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", base)
            present, removed, prefix = [ln for ln in out.splitlines() if ln], [], f"{base.strip('/')}/"
        else:
            # Main's head against the oldest indexed commit, so a read that failed is caught up by the next one.
            g, s = ("git", "-C", str(target.clone)), data.get("since") or []
            code, fork = await spawned(*g, "merge-base", "--octopus", *([s] if isinstance(s, str) else s), sha)
            if s and code == 0:
                present, removed = diff_paths(await git(target.clone, "diff", "--name-status", "-M", fork.strip(), sha))
            else:
                listed = await git(target.clone, "ls-tree", "-r", "--name-only", sha, "--", target.context())
                present = listed.splitlines()
                removed = [
                    r.path for r in state.of(Record) if r.repo == repo_name and r.commit and r.path not in present
                ]
            key, recs = (repo_name, "pending", number), list(state.of(Record))
            present += [r.path for r in recs if number is not None and (r.repo, r.status, r.pr) == key]
            seen = set(present)
            probe_pending = {
                r.path for r in recs if r.repo == repo_name and r.status == "pending" and not r.commit
            } - seen
            prefix = f"{target.context().strip('/')}/"
        if not ((dest := checkout_dir(repo_name)) / ".git").exists():
            dest.mkdir(parents=True, exist_ok=True)
            await git(dest, "init", "-q")
        await git(dest, "fetch", "--no-tags", str(target.clone), sha)
        await git(dest, "checkout", "--detach", "--force", "FETCH_HEAD")
        await git(dest, "clean", "-fdx")

        def in_scope(path: str) -> bool:
            return path.startswith(prefix) and path.endswith(".md") and (base is not None or "/" in path[len(prefix) :])

        kept_removed, records = [p for p in dict.fromkeys(removed) if in_scope(p)], []
        for path in dict.fromkeys([*present, *sorted(probe_pending)]):
            if not in_scope(path):
                continue
            project = data["project"] if base is not None else path.removeprefix(prefix).split("/", 1)[0]
            show_code, content = await spawned("git", "-C", str(target.clone), "show", f"{sha}:{path}")
            if show_code != 0:
                if path not in probe_pending:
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
