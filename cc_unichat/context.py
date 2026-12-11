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
from .reduce import AFTER, HANDLERS, RULES, WAKE, Result, addressed, deliver, on, publish, settle

MODELS, READ_RETRY, READ_TRIES = ("fable", "opus", "sonnet"), 30.0, 2
NUMBERED = {"ruling": ("RL", "rulings", 3), "question": ("QN", "questions", 2), "chunk": ("CH", "plans", 2)}
NUMBERED |= {"constraint": ("CN", "constraints", 3), "observation": ("OB", "observations", 3)}
PREFIXES = {"RL": "ruling", "QN": "question", "CH": "chunk", "RS": "research", "EC": "edge", "DV": "deviation"}
PREFIXES |= {"CN": "constraint", "OB": "observation"}
FOLDERS, IDLESS_KINDS = {"research": "research", "edge": "edges"}, frozenset({"notes", "requirements"})
ROOT_IDLESS = frozenset({"PRIMER.md", "RULES.md", "brief.md", "architecture.md", "terms.md"})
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
    run: str | None = None
    tries: int = 0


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


def as_cites(v: Any) -> tuple[str, ...]:
    s = v.strip() if isinstance(v, str) else ""
    return tuple(str(x) for x in v if x) if isinstance(v, list) else (s,) if s else ()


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
            arr = val.startswith("[") and val.endswith("]")
            items = [unq(x) for x in val[1:-1].split(",") if x.strip()] if arr else unq(val)
            meta[name], cur = ([], name) if not val else (items, None)
    return {k: ("" if v == [] and k != "cites" else v) for k, v in meta.items()}, text[m.end() :]


def stamp(text: str, local_id: str | None, lane: str | None = None, *, kind: str = "", updated: str = "") -> str:
    defaults = [p for p in (("kind", kind), ("status", "open"), ("updated", updated), ("lane", lane)) if p[1]]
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
    return str(t).strip() if (t := meta.get("title")) else m[1].strip() if (m := HEADING.search(body)) else fallback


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
        (loc := ref.rpartition("/")[2]).startswith(("RQ", "RL", "AC"))
        or (loc.startswith("CH") and (":" in loc or "#" in loc))
        or (isinstance(f := state.subjects.get(ref), Record) and f.kind == "ruling")
        for ref in cites
    )


def bound_lane(state: State, repo_name: str, project: str, lane_id: str | None = None) -> Lane | None:
    if lane_id and isinstance(found := state.subjects.get(lane_id), Lane):
        return found
    lanes = (ln for ln in state.of(Lane) if ln.context and split_context(ln.context)[0] == repo_name)
    return next((ln for ln in lanes if Path(split_context(ln.context or "")[1]).name == project), None)


def resolve_lane(state: State, subject: str, data: Mapping[str, Any], meta: Mapping[str, Any]) -> Lane | None:
    run = state.subjects.get(data.get("run") or "")
    cands = [subject, run.lane if isinstance(run, Run) else None, data.get("lane"), meta.get("lane")]
    found = next((ln for c in cands if c and isinstance(ln := state.subjects.get(str(c)), Lane) and ln.context), None)
    bound = [ln for ln in state.of(Lane) if ln.context] if not found and not any(cands[:3]) else []
    return found or (bound[0] if len(bound) == 1 else None)


def wake_lanes(state: State, ev: Event, lanes: Any, sync: Any = (), lane: str | None = None, rn: str = "") -> Result:
    if lanes is None:
        all_ln = [ln.id for ln in state.of(Lane) if ln.context and split_context(ln.context)[0] == rn]
        lanes = [lane] if lane and lane in state.subjects else all_ln
    effs: list[Effect] = []
    for lid in sorted(set(lanes) & state.subjects.keys()):
        state, more = settle(deliver(state, lid, ev), lid, ev)
        effs += more
    for r, paths in sorted((k, v) for k, v in (sync or {}).items() if k and v):
        oid, recs = f"ctx-op-{ev.seq}.{len(effs)}", tuple(sorted(paths.items()))
        state = state.put(Pending(id=oid, wait=None, op="context.read", repo=r, lane=lane, records=recs))
        p = {"repo": r, "paths": dict(paths), "op": oid} | ({"lane": lane} if lane else {})
        effs.append(Effect("context.read", p))
    return state, effs


def index_rows(state: State, ctx: str) -> list[str]:
    pfx = f"{Path(split_context(ctx)[1]).name}/"
    recs = sorted((r for r in state.of(Record) if r.commit and r.id.startswith(pfx)), key=lambda r: r.id)
    out = [f"{r.id} [{r.kind} {r.status}] {r.title}" + (f" cites:{','.join(r.cites)}" if r.cites else "") for r in recs]
    return [ln if len(ln) <= 120 else f"{ln[:119]}…" for ln in out]


async def owner_words(ctx: str) -> dict[str, str]:
    if not ((t := REPOS.get((p := split_context(ctx))[0])) and t.clone):
        return {}
    base, g = p[1], ("git", "-C", str(t.clone))
    code, listed = await spawned(*g, "ls-tree", "--name-only", "origin/HEAD", f"{base}/constraints/")
    paths = [f"{base}/RULES.md", f"{base}/brief.md", *(listed.split() if code == 0 else [])]
    shown = await asyncio.gather(*(spawned(*g, "show", f"origin/HEAD:{p}") for p in paths))
    return {p.removeprefix(f"{base}/"): txt.strip() for p, (c, txt) in zip(paths, shown) if c == 0}


async def notes_for(ctx: str, lane: str) -> dict[str, str]:
    if not ((t := REPOS.get((p := split_context(ctx))[0])) and t.clone):
        return {}
    fp, g = f"{p[1]}/lanes/{lane}/notes.md", ("git", "-C", str(t.clone))
    a, b = spawned(*g, "rev-parse", "origin/HEAD"), spawned(*g, "show", f"origin/HEAD:{fp}")
    (_, cm), (c, txt) = await asyncio.gather(a, b)
    return {"read": cm.strip(), "text": txt} if c == 0 else {}


async def rules_for(ctx: str) -> str:
    words = await owner_words(ctx)
    told = [f"`{p}`, the owner's words verbatim:\n\n{t}" for p, t in words.items() if p != "RULES.md"]
    return "\n\n".join(filter(None, [words.get("RULES.md", ""), *told]))


def deliverable_of(ask: Ask) -> str:
    cfg = (d[ask.lane] for r in REPOS.values() if ask.lane in (d := r.config.get("deliverables", {})))
    return ask.deliverable or next(cfg, "")


@on("lane.configured")
def configured(state: State, event: Event) -> Result:
    d, ex, new_ctx = event.data, state.subjects.get(event.subject), event.data.get("context")
    fresh = Lane(id=event.subject, wait=OWNER, channel=model.dashboard(event.subject))
    old, same_ctx = (ex if isinstance(ex, Lane) else fresh), isinstance(ex, Lane) and new_ctx in (None, ex.context)
    lane = replace(old, model=d.get("model") or old.model, context=new_ctx or old.context)
    lane = replace(lane, indexed=old.indexed if same_ctx else None, channel=d.get("channel") or old.channel)
    b, bf = d.get("brief", old.brief), len(old.ledger) if "brief" in d else old.briefed
    state = state.put(lane := replace(lane, brief=b, briefed=bf, curated=event.at if d.get("fresh") else old.curated))
    made = [Effect("channel.create", {"lane": lane.id})] if lane.context and lane.channel.startswith(model.WEB) else []
    for dec in [x for x in state.live(Decision) if x.lane == lane.id and old is ex and old.channel != lane.channel]:
        state, more = publish(state, event, addressed(state, event, f"post-{event.seq}.{dec.id}", dec.id, dec.doc))
        made += more
    if not lane.context or same_ctx:
        return state, made
    rn, base = split_context(lane.context)
    proj, oid = Path(base).name, f"ctx-op-{event.seq}"
    rd = {"repo": rn, "base": base, "project": proj, "lane": lane.id, "op": oid}
    op = Pending(id=oid, wait=None, op="context.read", repo=rn, lane=lane.id)
    state, effs = state.put(op), [*made, Effect("context.read", rd)]
    devs = (r for r in state.live(Record) if r.kind == "deviation" and r.lane in (None, lane.id))
    if not (orphans := [r for r in devs if r.id.startswith(f"{proj}/")]):
        return state, effs
    state = state.put(*(replace(r, lane=lane.id, wait=until(lane.id)) for r in orphans))
    state, more = settle(deliver(state, lane.id, event), lane.id, event)
    return state, [*effs, *more]


def owns(r: Record, op: str | None = None, pr: int | None = None, cl: Any = None, rn: str | None = None) -> bool:
    if (want := cl.get("repo") if cl is not None else rn) and r.repo not in ("", want):
        return False
    if cl is not None or pr is not None:
        return r.pr == (cl["pr"] if cl is not None else pr)
    return (r.op == op if r.op else r.pr is None) if op else r.pr is None


def snap(r: Record, m: Mapping[str, Any] | None = None, run: Any = ...) -> dict[str, Any]:
    s, ln = (m["status"], m.get("lane") or r.lane) if m else ("open" if r.status == "pending" else r.status, r.lane)
    ti, ci = (m["title"], tuple(m.get("cites") or ())) if m else (r.title, r.cites)
    return {"status": s, "lane": ln, "title": ti, "cites": ci, "run": r.run if run is ... else run}


def release_pending(state: State, ids: Iterable[str], status: str, **kw: Any) -> tuple[State, bool, dict]:
    op, pr, clm, rn, lost = kw.get("op"), kw.get("pr"), kw.get("claimed") or {}, kw.get("repo"), kw.get("lost")
    dp, head, recs, sync = kw.get("drop_pr", False), kw.get("head"), [], ({} if kw.get("sync") is None else kw["sync"])
    for i in ids:
        cl = clm.get(i)
        if not (isinstance(r := state.subjects.get(i), Record) and r.status == "pending" and owns(r, op, pr, cl, rn)):
            continue
        lost += [r.run] if lost is not None and r.run else []
        c = head if head and cl is not None and (cl["state"] == "MERGED" or not r.commit) else r.commit
        upd = r.prior | {"pr": None} if r.prior else {"status": status, "pr": None if dp else r.pr}
        recs.append(nr := replace(r, **upd, prior=None, op=None, commit=c))
        sr = r.repo or (cl.get("repo") if cl else rn)
        if nr.pr is None and sr and (r.commit or r.prior or dp or r.kind not in NUMBERED):
            sync.setdefault(sr, {})[r.path] = r.id.partition("/")[0]
    return (state.put(*recs), True, sync) if recs else (state, False, sync)


def resolve_one(state: State, subject: str, data: Mapping[str, Any], seq: int = 0, ids: State | None = None) -> dict:
    text, raw_name, read = data.get("text", ""), data.get("name"), str(data.get("read") or "").strip()
    meta, body = parse(text)
    if (lane := resolve_lane(state, subject, data, meta)) is None or not lane.context:
        raise ValueError("no lane with a bound context: bind one with ccu lane <lane> --context <repo>:<path>")
    repo_name, base = split_context(lane.context)
    project = Path(check(base, "context path", rel=True)).name
    raw_id = check(raw, "record id") if (raw := str(meta.get("id") or "").strip()) else ""
    dv, ml = DV_ID.fullmatch(raw_id), str(meta.get("lane") or "").strip()
    rec_lane = check((dv[1] if dv else ml) or lane.id, "lane")
    fb = "master-plan" if raw_id == "master" else "requirements" if not raw_id and raw_name == "requirements.md" else ""
    kind = PREFIXES.get(raw_id[:2], str(meta.get("kind") or "").strip()) or fb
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
            live_w = (s for s in state.of(Pending) if s.op == "context.write" and not s.error)
            busy = any(i == existing.id for s in live_w for i, _ in s.records)
            if busy or not read or existing.pr is None:
                ref = f" (PR #{existing.pr})" if existing.pr is not None else " (PR unknown)" if not busy else ""
                tail = "" if busy or existing.pr is None else "; pass --read <commit> if already merged or closed"
                raise ValueError(f"{existing.id} already has a pending put{ref}{tail}")
            probe = True
    else:
        if kind in NUMBERED or (kind == "deviation" and not raw_id):
            if lane.indexed is None:
                raise PermissionError(f"{lane.id} has not finished indexing {lane.context}")
            if raw_id and kind in NUMBERED:
                m = f"{project}/{raw_id} is not indexed; wait for indexing before updating it,"
                raise ValueError(f"{m} or omit id: only to create a new {kind}")
            pfx, w = (NUMBERED[kind][0], NUMBERED[kind][2]) if kind in NUMBERED else (f"DV-{rec_lane}-", 2)
            hd, src = f"{project}/{pfx}", (ids or state).of(Record)
            ns = [int(m[1]) for r in src if r.id.startswith(hd) and (m := DIGITS.fullmatch(r.id[len(hd) :]))]
            local_id = f"{pfx}{max(ns, default=0) + 1:0{w}d}"
        elif derived:
            local_id = check(derived, "record id")
        elif isinstance(raw_name, str) and ("/" in raw_name or "\\" in raw_name):
            raise ValueError(f"invalid record name: {raw_name!r}")
        else:
            local_id = check(Path(raw_name or f"rec-{seq}").stem, "record id")
        rel_path = target_path(base, kind, local_id, title_of(meta, body, local_id), rec_lane)
    t, fid = title_of(meta, body, local_id), f"{project}/{local_id}"
    head = {"lane": lane, "repo": repo_name, "base": base, "id": fid, "local": local_id, "kind": kind}
    mid = {"path": rel_path, "title": t, "rec_lane": rec_lane, "probe": probe}
    return head | mid | {"existing": existing, "meta": meta, "text": text}


def resolve_put(state: State, subject: str, data: Mapping[str, Any], seq: int = 0) -> list[dict[str, Any]]:
    if (raw := data.get("files")) is not None and (not isinstance(raw, list) or not raw):
        raise ValueError("context.put files must be a non-empty list")
    shared = {k: data[k] for k in ("run", "lane", "read") if data.get(k)}
    items = [shared | item for item in raw] if raw is not None else [dict(data)]
    work, out, paths, ids = state, [], set(), set()
    for i, item in enumerate(items):
        p = resolve_one(state, subject, item, seq + i, work)
        if out and (p["repo"], p["base"]) != (out[0]["repo"], out[0]["base"]):
            raise ValueError("context.put files must target one context directory")
        if p["path"] in paths or p["id"] in ids:
            lbl, val = ("target path", p["path"]) if p["path"] in paths else ("record id", p["id"])
            raise ValueError(f"duplicate {lbl} in context.put: {val}")
        paths.add(p["path"]), ids.add(p["id"]), out.append(p)
        work = work.put(Record(id=p["id"], wait=None, kind=p["kind"], path=p["path"], title="", status="pending"))
    return out


def put_rule(subjects: Mapping[str, Subject], subject: str, data: Mapping[str, Any]) -> str | None:
    try:
        resolve_put(State(subjects=subjects), subject, data)
    except (ValueError, PermissionError) as error:
        return str(error)


RULES["context.put"] = put_rule
prev_failed, prev_ended = HANDLERS["effect.failed"], HANDLERS["run.ended"]
RULES["lane.configured"] = lambda _s, _sub, d: (
    f"unknown model {m}: expected one of {', '.join(MODELS)}"
    if (m := d.get("model")) is not None and m not in MODELS
    else "context must be owner/repo:path"
    if (c := d.get("context")) is not None and not (split_context(c)[0] and valid_rel(split_context(c)[1]))
    else None
)


@on("context.put")
def put(state: State, event: Event) -> Result:
    if (seq := event.data.get("cci")) is not None:
        if seq <= (stream := state["cci:context"]).cursor:
            return state, []
        state = state.put(replace(stream, cursor=seq))
    items = resolve_put(state, event.subject, event.data, event.seq)
    day, first, op_id = datetime.fromtimestamp(event.at, UTC).date().isoformat(), items[0], f"ctx-op-{event.seq}"
    lid0, run_id, files, records = first["lane"].id, event.data.get("run"), [], []
    for p in items:
        ex, rel_path, probe, cites = p["existing"], p["path"], p["probe"], as_cites(p["meta"].get("cites"))
        skip = rel_path.rpartition("/")[0] == p["base"] and Path(rel_path).name in ROOT_IDLESS
        lid = None if p["kind"] in IDLESS_KINDS else p["local"]
        text = p["text"] if skip else stamp(p["text"], lid, p["rec_lane"], kind=p["kind"], updated=day)
        if not skip and not probe:
            has = isinstance(ex, Record) and bool(ex.commit)
            base_r = ex if has else Record(id=p["id"], wait=None, kind=p["kind"], path=rel_path, title="", status="")
            kw_r = {"title": p["title"], "status": "pending", "cites": cites, "lane": lid0, "repo": p["repo"]}
            pr_r = (ex.prior or snap(ex)) if has else None
            records.append(replace(base_r, **kw_r, pr=None, run=run_id, prior=pr_r, op=op_id))
        extra = {"pending": {"repo": ex.repo or p["repo"], "pr": ex.pr}} if probe else {}
        extra |= {"cites": list(cites)} if cites else {}
        files.append({"id": p["id"], "path": rel_path, "text": text, "title": p["title"]} | extra)
    put_run = run_id if records or any(p["probe"] for p in items) else None
    op = Pending(id=op_id, wait=None, op="context.write", repo=first["repo"], lane=lid0, run=put_run)
    op = replace(op, record=first["id"], path=first["path"], records=tuple((p["id"], p["path"]) for p in items))
    single = {"text": files[0]["text"]} | {k: files[0][k] for k in ("pending", "cites") if k in files[0]}
    head = {"repo": first["repo"], "base": first["base"], "path": first["path"], "id": first["id"]}
    tail = {"title": first["title"], "lane": lid0, "op": op.id, "read": event.data.get("read", "")}
    tail |= {"run": run_id} if run_id is not None else {}
    payload = head | tail | ({"files": files} if len(files) > 1 else single)
    return state.put(*records, op), [Effect("context.write", payload)]


@on("context.written")
def written(state: State, event: Event) -> Result:
    d = event.data
    state = state.drop(op_id) if (op_id := d.get("op")) and op_id in state.subjects else state
    ids, claimed, head = d.get("ids") or (event.subject,), d.get("claimed") or {}, d.get("head")
    found, edits, rn, lost = d.get("found") or {}, d.get("edits") or {}, d.get("repo") or "", []
    if raw := d.get("pr"):
        pr, lane, recs = int(str(raw).rstrip("/").rpartition("/")[2]), d.get("lane"), []
        for i in ids:
            r, cl = state.subjects.get(i), claimed.get(i)
            if not (isinstance(r, Record) and r.status == "pending" and owns(r, op_id, None, cl, rn)):
                continue
            if cl is None:
                recs.append(replace(r, pr=pr))
            else:
                lost += [r.run] if cl["state"] == "CLOSED" and r.run else []
                ed, base, ext = edits.get(i), found.get(i), {"lane": lane or r.lane, "op": op_id}
                ext |= {"title": ed["title"], "cites": tuple(ed.get("cites") or ()), "run": d.get("run")} if ed else {}
                if cl["state"] == "MERGED" or (cl["state"] == "CLOSED" and r.commit and base):
                    pr_r = r.prior
                    kr = r.run if cl["state"] == "MERGED" else (pr_r["run"] if pr_r and "run" in pr_r else None)
                    ext |= {"prior": snap(r, base, kr) if base else (pr_r or snap(r)), "commit": head or r.commit}
                recs.append(replace(r, pr=pr, **ext))
        return reconcile_filed(state.put(*recs) if recs else state, [], lost)
    if not d.get("unchanged"):
        return state, []
    wake, sync = set(), {}
    for i in ids:
        r, cl = state.subjects.get(i), claimed.get(i)
        if not (isinstance(r, Record) and r.status == "pending" and owns(r, op_id, None, cl, rn)):
            continue
        is_closed = bool(cl and cl["state"] == "CLOSED")
        if item := found.get(i):
            lost += [r.run] if is_closed and r.run else []
            rep, pr_c = r.repo or (cl.get("repo") if cl else rn), r.prior
            ln = bound_lane(state, rep, item["project"], item.get("lane"))
            cur = (item["status"], item["title"], tuple(item.get("cites") or ()), ln.id if ln else item.get("lane"))
            same = pr_c and cur == tuple(pr_c.get(k) for k in ("status", "title", "cites", "lane"))
            c = r.commit if cl is None and r.commit and same else head or r.commit
            fb = pr_c["run"] if pr_c and "run" in pr_c else (None if cl else r.run)
            state, woke = apply_entry(state, rep, c, item, event.at, r.run if cl and cl["state"] == "MERGED" else fb)
            wake |= {woke} if woke else set()
        else:
            kw = {"op": op_id, "claimed": claimed, "repo": rn, "drop_pr": True, "head": head, "sync": sync}
            state, _, _ = release_pending(state, (i,), "open", **kw, lost=lost if is_closed else None)
    return reconcile_filed(*wake_lanes(state, event, wake, sync, d.get("lane")), lost)


def check_failed(state: State, rn: str, d: Mapping[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    closed, req = d.get("event") == "pull_request" and d.get("state") == "closed", repo(rn).config.get("required", ())
    red = {k: v for k, v in (d.get("check") or {}).items() if k in req and v in RED - {"cancelled"}}
    if not ((closed or red) and (numbers := set(d.get("numbers") or ()))):
        return []
    by_pr, out = {}, []
    for r in sorted(state.of(Record), key=lambda r: r.id):
        if r.repo == rn and r.status == "pending" and r.pr is not None and r.pr in numbers:
            by_pr.setdefault(r.pr, []).append(r)
    detail, op = ", ".join(f"{k}: {v}" for k, v in sorted(red.items())), "context.closed" if closed else "context.check"
    for pr, recs in sorted(by_pr.items()):
        err = f"PR #{pr} closed without merging" if closed else f"PR #{pr} check failed ({detail})"
        base = {"op": op, "id": recs[0].id, "path": recs[0].path, "repo": rn, "lane": recs[0].lane, "pr": pr}
        multi = {"ids": [r.id for r in recs], "paths": [r.path for r in recs]} if len(recs) > 1 else {}
        out.append((recs[0].id, base | {"error": err} | multi))
    return out


@on("context.merged")
def merged(state: State, event: Event) -> Result:
    number, commit, s = event.data.get("number"), event.data["commit"], event.subject
    op = Pending(id=f"ctx-op-{event.seq}", wait=None, op="context.read", repo=s)
    prev = sorted({ln.indexed for ln in state.of(Lane) if ln.indexed and split_context(ln.context or "")[0] == s})
    ext = ({"number": number} if number is not None else {}) | ({"since": prev} if prev else {})
    return state.put(op), [Effect("context.read", {"repo": s, "commit": commit, "op": op.id} | ext)]


def fail_op(state: State, op: Pending, at: float, err: str) -> State:
    is_rd = op.op == "context.read" and bool(op.records)
    w = Wait(deadline=at + READ_RETRY * (op.tries + 1)) if is_rd and op.tries < READ_TRIES else None
    return state if is_rd and op.error else state.put(replace(op, wait=w, error=err or "failed"))


def retry_read(state: State, event: Event, op: Pending) -> Result:
    if op.op != "context.read" or not op.records:
        return state.put(replace(op, wait=None)), []
    oid, nxt = f"ctx-op-{event.seq}", replace(op, id=f"ctx-op-{event.seq}", wait=None, error="", tries=op.tries + 1)
    p = {"repo": op.repo, "paths": dict(op.records), "op": oid} | ({"lane": op.lane} if op.lane else {})
    return state.drop(op.id).put(nxt), [Effect("context.read", p)]


def failed_op(state: State, event: Event) -> Pending | None:
    k, s = event.data.get("kind"), event.subject
    ops = (state.subjects.get(x) for x in (event.data.get("op"), f"ctx-op-{s}", f"ctx-op-{s.partition('.')[0]}") if x)
    return next((o for o in ops if isinstance(o, Pending) and k in (None, o.op)), None)


def reconcile_filed(state: State, effects: list[Effect], runs: Iterable[str]) -> Result:
    out = list(effects)
    for rid in dict.fromkeys(r for r in runs if r):
        r = state.subjects.get(rid)
        ln = state.subjects.get(r.lane or "") if isinstance(r, Run) else None
        ok = isinstance(r, Run) and not r.open and not r.filed and r.role == "research" and r.outcome == "ok"
        if not (ok and r.result and r.about in state.subjects and isinstance(ln, Lane) and ln.context):
            continue
        live_w = any(s.op == "context.write" and not s.error and s.run == r.id for s in state.of(Pending))
        recs = (x for x in state.of(Record) if x.run == r.id)
        if not live_w and not any(x.status == "pending" or (x.status != "failed" and x.commit) for x in recs):
            text = f"---\nid: RS-{r.about}\n---\n\n# {state[r.about].brief.splitlines()[0]}\n\n{r.result}\n"
            state = state.put(replace(r, filed=True))
            out.append(Effect("context.file", {"lane": ln.id, "text": text, "run": r.id}))
    return state, out


@on("context.failed")
def ctx_failed(state: State, event: Event) -> Result:
    d, op = event.data, state.subjects.get(op_id) if (op_id := event.data.get("op_id")) else None
    lost = [op.run] if isinstance(op, Pending) and op.op == "context.write" and op.run else []
    if isinstance(op, Pending) and op.op == "context.read" and op.records:
        state = fail_op(state, op, event.at, str(d.get("error") or ""))
    elif op_id and op_id in state.subjects:
        state = state.drop(op_id)
    ids, pr, dp = d.get("ids") or ([d["id"]] if d.get("id") else ()), d.get("pr"), d.get("op") == "context.closed"
    state, ch, sync = release_pending(state, ids, "failed", op=op_id, pr=pr, repo=d["repo"], drop_pr=dp, lost=lost)
    for cid, c in (d.get("closed") or {}).items():
        cr, cpr = c if isinstance(c, (list, tuple)) else (d["repo"], c)
        state, m, _ = release_pending(state, (cid,), "failed", pr=cpr, repo=cr, drop_pr=True, sync=sync, lost=lost)
        ch = ch or m
    res = wake_lanes(state, event, None, sync, d.get("lane"), d["repo"]) if ch or pr is None else (state, [])
    return reconcile_filed(*res, lost)


@on("effect.failed")
def effect_failed(state: State, event: Event) -> Result:
    state, effects = prev_failed(state, event)
    if not isinstance(op := failed_op(state, event), Pending):
        return state, effects
    state = fail_op(state, op, event.at, str(event.data.get("error") or ""))
    ids = ([r for r, _ in op.records] or ([op.record] if op.record else ())) if op.op == "context.write" else ()
    lost = [op.run] if op.op == "context.write" and op.run else []
    state, _, sync = release_pending(state, ids, "failed", op=op.id, repo=op.repo, lost=lost)
    state, more = wake_lanes(state, event, None, sync, op.lane, op.repo)
    return reconcile_filed(state, [*effects, *more], lost)


@on("run.ended")
def filed(state: State, event: Event) -> Result:
    was_open = state[event.subject].open
    return reconcile_filed(*prev_ended(state, event), (event.subject,) if was_open else ())


@executor("context.file")
async def file_result(id: str, effect: Effect, state: State) -> Outcome:
    return "context.put", effect.data["lane"], {"text": effect.data["text"], "run": effect.data["run"]}


def apply_entry(state: State, rn: str, sha: str, item: Mapping, at: float, run: str | None) -> tuple[State, str | None]:
    project, rid = item["project"], item["id"]
    ex, kind = state.subjects.get(rid), PREFIXES.get(rid.partition("/")[2][:2], item["kind"])
    status, cites = item["status"], tuple(item.get("cites") or ())
    lane = bound_lane(state, rn, project, item.get("lane"))
    ok_dev = kind == "deviation" and status == "open" and qualifies(state, cites, item.get("criterion"))
    wait, lid = (until(lane.id) if ok_dev and lane is not None else None), (lane.id if lane else item.get("lane"))
    rec = Record(id=rid, wait=wait, kind=kind, path=item["path"], title=item["title"], status=status)
    state = state.put(replace(rec, cites=cites, lane=lid, commit=sha, repo=rn, run=run))
    if kind == "ruling" and status != "superseded":
        s = item.get("supersedes")
        sup = (f"ruling-{project}/{s}" if "/" not in s else f"ruling-{s}") if s and not s.startswith("ruling-") else s
        sc, w, src = lane.id if lane is not None else project, item.get("words") or rec.title, item.get("source", "")
        state = state.put(Ruling(id=f"ruling-{rid}", wait=None, words=w, at=at, supersedes=sup, scope=sc, source=src))
    elif kind == "ruling" and f"ruling-{rid}" in state.subjects:
        state = state.drop(f"ruling-{rid}")
    return state, (lane.id if wait and lane and not (isinstance(ex, Record) and ex.open) else None)


@on("context.indexed")
def indexed(state: State, event: Event) -> Result:
    rn, commit, d, wake, lost = event.subject, event.data["commit"], event.data, set(), []
    state = state.drop(op_id) if (op_id := d.get("op")) and op_id in state.subjects else state
    base, proj, drops = d.get("base"), d.get("project"), []
    m_prs = {int(x) for x in (*(d.get("merged") or ()), d.get("number")) if x is not None}
    closed = {int(x) for x in (d.get("closed") or ()) if x is not None} - m_prs
    settled, rem, up = closed | m_prs, set(d.get("removed") or ()), {i["id"] for i in d["records"]}
    pfx = f"{base.strip('/')}/" if base else ""
    for r in state.of(Record):
        lock = r.status == "pending" and not (r.repo in ("", rn) and r.pr in settled)
        gone = r.path in rem or (pfx and r.commit and r.path.startswith(pfx))
        if r.id not in up and r.repo in ("", rn) and not lock and gone:
            lost += [r.run] if r.status == "pending" and r.pr in closed and r.run else []
            drops += [r.id, *([f"ruling-{r.id}"] if f"ruling-{r.id}" in state.subjects else [])]
    state = state.drop(*drops) if drops else state
    for item in d["records"]:
        ex = state.subjects.get(item["id"])
        if isinstance(ex, Record) and ex.status == "pending" and not (ex.repo in ("", rn) and ex.pr in settled):
            continue
        was_closed = isinstance(ex, Record) and ex.status == "pending" and ex.repo in ("", rn) and ex.pr in closed
        lost += [ex.run] if was_closed and ex.run else []
        rec_run = (ex.prior.get("run") if ex.prior else None) if was_closed else getattr(ex, "run", None)
        state, woke = apply_entry(state, rn, commit, item, event.at, rec_run)
        wake |= {woke} if woke else set()
    for pr in sorted(closed):
        rel = [r.id for r in state.of(Record) if r.repo in ("", rn) and r.status == "pending" and r.pr == pr]
        state, _, _ = release_pending(state, rel, "failed", pr=pr, drop_pr=True, lost=lost)
    seen = set(d.get("synced") or ()) | {i["path"] for i in d["records"]} | rem
    for s in [s for s in state.of(Pending) if s.op == "context.read" and s.repo == rn and s.error and s.records]:
        left = tuple((p, prj) for p, prj in s.records if p not in seen and not (pfx and p.startswith(pfx)))
        state = state.put(replace(s, records=left)) if left else state.drop(s.id)
    for ln in () if d.get("scoped") else list(state.of(Lane)):
        if ln.context and (parts := split_context(ln.context))[0] == rn:
            full = (base and parts[1] == base.strip("/")) or (proj and not base and Path(parts[1]).name == proj)
            if full or (base is None and ln.indexed is not None):
                state = state.put(replace(ln, indexed=commit))
    return reconcile_filed(*wake_lanes(state, event, wake), lost)


def cited(doc: Mapping[str, Any]) -> tuple[str, ...]:
    about = (doc["about"],) if isinstance(doc.get("about"), str) and doc["about"] else ()
    return tuple(dict.fromkeys((*about, *(t for t, _ in REF.findall(json.dumps(doc))))))


def deviations(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    citing: dict[str, list[str]] = {}
    [citing.setdefault(i, []).append(d.id) for d in after.live(Decision) for i in cited(d.doc)]
    for rec in after.of(Record):
        need = rec.open or (rec.status == "open" and (rec.id in citing or qualifies(after, rec.cites)))
        if rec.kind == "deviation" and need:
            ln_ok = bool(rec.lane and rec.lane in after.subjects and after[rec.lane].open)
            want = until(*citing[rec.id]) if rec.id in citing else until(rec.lane) if ln_ok else None
            after = after.put(replace(rec, wait=want)) if rec.wait != want else after
    return after, effects


AFTER.append(deviations)
WAKE[Pending] = retry_read
HANDLERS["config.merged"] = lambda state, event: (state, [Effect("config.fetch", {"base": event.data["base"]})])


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
    await fetch(clone, effect.data["base"]), config.found.cache_clear(), config.repo_file.cache_clear()
    if not (diff := await git(clone, "diff", "--name-only", head, (new := config.target()[2]), "--", CONFIG, PLUGIN)):
        return None
    code, said = await spawned(sys.executable, "-m", "cc_unichat", "daemon", "--check")
    if not code:
        return asyncio.get_running_loop().call_soon(os.kill, os.getpid(), signal.SIGTERM) and None
    error = next((ln[2:] for ln in said.splitlines() if ln.startswith("- ")), said.splitlines()[-1])
    commit = (await git(clone, "log", "-1", "--format=%h", new, "--", CONFIG, PLUGIN)).strip()
    files = " and ".join(diff.split())
    text = f"ccu kept the config it loaded: {files} at {commit} fails startup, as a restart would: {error}"
    told = {"about": name, "lane": "ccu", "text": text}
    return await EXECUTORS["operator.tell"](f"config-refused-{commit}", Effect("operator.tell", told), state)


def checkout_dir(repo_name: str, home: Path | None = None) -> Path:
    owner, _, name = repo_name.partition("/")
    return (home or HOME) / "context" / f"{check(owner, 'repo owner')}__{check(name, 'repo name')}"


def record_entry(project: str, path: str, content: str) -> dict[str, Any] | None:
    meta, body = parse(content)
    kind, lane = str(meta.get("kind") or "").strip(), str(meta["lane"]).strip() if meta.get("lane") else None
    fb = f"notes-{lane}" if kind == "notes" and lane else "requirements" if kind == "requirements" else ""
    if not (lid := str(meta.get("id") or "").strip() or fb):
        return None
    kind, title = PREFIXES.get(lid[:2], kind), title_of(meta, body, lid)
    entry: dict[str, Any] = {"id": f"{project}/{lid}", "project": project, "kind": kind, "path": path, "title": title}
    entry |= {"status": str(meta.get("status") or "open"), "cites": list(as_cites(meta.get("cites"))), "lane": lane}
    if kind == "ruling":
        q = m[1].strip() if (m := QUOTE.search(body)) else title
        w, sup = str(meta["words"]).strip() if meta.get("words") else q, meta.get("supersedes")
        entry |= {"words": w, "source": str(meta.get("source") or "")} | ({"supersedes": str(sup)} if sup else {})
    return entry | ({"criterion": str(meta["criterion"])} if kind == "deviation" and meta.get("criterion") else {})


async def pr_state(repo_name: str, pr: int) -> str:
    try:
        st = str(json.loads(await gh("pr", "view", str(pr), "-R", repo_name, "--json", "state")).get("state") or "")
        return st.upper() if st.upper() in ("OPEN", "MERGED", "CLOSED") else "UNKNOWN"
    except Exception:
        return "UNKNOWN"


@executor("context.write")
async def write(id: str, effect: Effect, state: State) -> Outcome:
    d, rn, rel_path, record_id = effect.data, effect.data["repo"], effect.data["path"], effect.data["id"]
    one = {"id": record_id, "path": rel_path, "text": d.get("text", ""), "title": d["title"]}
    files = d.get("files") or [one | {k: d[k] for k in ("cites", "pending") if k in d}]
    ids, paths = [f["id"] for f in files], [f["path"] for f in files]
    multi, claimed = {"ids": ids, "paths": paths} if len(files) > 1 else {}, {}
    try:
        if (target := repo(rn)).clone is None:
            raise RuntimeError(f"{rn} has no local clone")
        if probed := [(f, f["pending"]) for f in files if "pending" in f]:
            pairs = ((p["repo"], p["pr"]) for _, p in probed if isinstance(p, Mapping) and p.get("pr"))
            keys = list(dict.fromkeys(pairs))
            got, blocked = dict(zip(keys, await asyncio.gather(*(pr_state(r, n) for r, n in keys)))), None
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
        head, branch = await fetch(target.clone), f"ccu-context-{id.replace('.', '-')}"
        project, _, local_id = record_id.partition("/")
        tag = ", ".join(i.partition("/")[2] for i in ids) if len(files) > 1 else f"{local_id} {d['title']}"
        headline, g_clone = f"context({project}): {tag}"[:72], ("git", "-C", str(target.clone))
        await git(target.clone, "worktree", "prune")
        for block in (await git(target.clone, "worktree", "list", "--porcelain")).split("\n\n"):
            if f"branch refs/heads/{branch}" in (lines := block.splitlines()):
                await git(target.clone, "worktree", "remove", "--force", lines[0].removeprefix("worktree "))
        await spawned(*g_clone, "branch", "-D", branch)
        with tempfile.TemporaryDirectory(prefix="ccu-ctx-") as tmp:
            await git(target.clone, "worktree", "add", "-b", branch, str(wt := Path(tmp) / "wt"), head)
            try:
                g, root, rd = ("git", "-C", str(wt)), wt.resolve(), d.get("read", "")
                targets, found = [(safe_dest(wt, d["base"], f["path"]), f) for f in files], {}
                chk = ("rev-parse", "--verify", f"{rd}^{{commit}}")
                if rd and (not HEX.fullmatch(rd) or (await spawned(*g, *chk))[0]):
                    raise RuntimeError(f"unknown --read commit {rd!r}")
                for dest, f in targets:
                    lid, fp = f["id"].partition("/")[2], f["path"]
                    for p in dest.parent.glob(f"{lid}*.md") if PREFIXES.get(lid[:2]) in NUMBERED else ():
                        if p != dest and (p.stem == lid or p.stem.startswith(f"{lid}-")):
                            raise RuntimeError(f"{f['id']} already exists on main at {p.relative_to(root).as_posix()}")
                    was = await spawned(*g, "rev-parse", f"{rd}:{fp}") if rd else (1, "")
                    now = await spawned(*g, "rev-parse", f"HEAD:{fp}")
                    gone = rd and was[0] == 0 and now[0] != 0
                    if gone or (now[0] == 0 and (not rd or was[0] != 0 or now[1] != was[1])):
                        raise RuntimeError(f"{fp} changed on main since {rd or 'no --read'}")
                    if f["id"] in claimed and now[0] == 0:
                        sc, cur = await spawned(*g, "show", f"HEAD:{fp}")
                        if sc == 0 and (e := record_entry(project, fp, cur)):
                            found[f["id"]] = e
                for dest, f in targets:
                    dest.parent.mkdir(parents=True, exist_ok=True), dest.write_text(f["text"])
                await git(wt, "add", *paths)
                out = {"repo": rn, "path": rel_path} | multi | ({"op": d["op"]} if d.get("op") else {})
                if claimed:
                    ed = {f["id"]: {k: f.get(k, []) for k in ("title", "cites")} for f in files if f["id"] in claimed}
                    out |= {"claimed": claimed, "lane": d["lane"], "head": head, "edits": ed}
                    out |= ({"run": d["run"]} if "run" in d else {}) | ({"found": found} if found else {})
                if (await spawned(*g, "diff", "--cached", "--quiet"))[0] == 0:
                    same = {f["id"]: e for f in files if (e := record_entry(project, f["path"], f["text"]))}
                    return "context.written", record_id, out | {"unchanged": True, "head": head, "found": same}
                await git(wt, "commit", "-m", headline), await git(wt, "push", "-u", "--force", "origin", branch)
                lines = "\n".join(f"- `{f['id']}` (`{f['path']}`)" for f in files)
                one_b = f"Context record `{record_id}` (`{rel_path}`)."
                body = f"Context records:\n{lines}" if len(files) > 1 else one_b
                pr_args = ("pr", "create", "-R", rn, "--head", branch, "--title", headline, "--body", body)
                try:
                    url = (await gh(*pr_args)).strip()
                except RuntimeError as err:
                    if "already exists" not in str(err).lower():
                        raise
                    url = (await gh("pr", "view", branch, "-R", rn, "--json", "url", "--jq", ".url")).strip()
                try:
                    await gh("pr", "merge", url, "--rebase", "--auto")
                except RuntimeError as err:
                    if "is in clean status" not in str(err):
                        raise
                    await gh("pr", "merge", url, "--rebase")
                return "context.written", record_id, out | {"pr": url}
            finally:
                await spawned(*g_clone, "worktree", "remove", "--force", str(wt))
                await spawned(*g_clone, "branch", "-D", branch)
    except Exception as error:
        closed = {cid: [c["repo"], c["pr"]] for cid, c in claimed.items() if c["state"] == "CLOSED"}
        err = {"op": "context.write", "id": record_id, "repo": rn, "path": rel_path, "lane": d["lane"]}
        err |= {"error": repr(error)} | multi | ({"op_id": d["op"]} if d.get("op") else {})
        return "context.failed", record_id, err | ({"closed": closed} if closed else {})


@executor("context.read")
async def read(id: str, effect: Effect, state: State) -> Outcome:
    d, repo_name, base = effect.data, effect.data["repo"], effect.data.get("base")
    commit, number, only = d.get("commit", ""), d.get("number"), d.get("paths")
    try:
        if (target := repo(repo_name)).clone is None or (base is None and only is None and not target.context()):
            raise RuntimeError(f"{repo_name} has no clone or context root")
        has_base, root = base is not None, (base if base is not None else target.context()).strip("/")
        prefix, recs = f"{root}/", [r for r in state.of(Record) if r.repo in ("", repo_name)]
        in_sc = lambda p: p.startswith(prefix) and p.endswith(".md") and (has_base or "/" in p[len(prefix) :])  # noqa: E731
        merged, closed = ({number} if number is not None else set()), set()
        failed_r = (s for s in state.of(Pending) if s.op == "context.read" and s.repo == repo_name and s.error)
        stale = {p: prj for s in failed_r for p, prj in s.records if not has_base or in_sc(p)}
        if only is not None:
            only = stale | (dict(only) if isinstance(only, Mapping) else dict.fromkeys(only))
            sha, present, removed = await fetch(target.clone), list(only), []
            keep_m = {r.path for r in recs if not r.commit}
        else:
            pending = [r for r in recs if r.status == "pending" and in_sc(r.path)]
            check_prs = sorted({r.pr for r in pending if r.pr is not None and r.pr not in merged})
            for pr, st in zip(check_prs, await asyncio.gather(*(pr_state(repo_name, p) for p in check_prs))):
                if st in ("MERGED", "CLOSED"):
                    (merged if st == "MERGED" else closed).add(pr)
            sha, ls = await fetch(target.clone), ("ls-tree", "-r", "--name-only")
            if has_base:
                present, removed = (await git(target.clone, *ls, sha, "--", root)).splitlines(), []
            else:
                g, s = ("git", "-C", str(target.clone)), d.get("since") or []
                code, fork = await spawned(*g, "merge-base", "--octopus", *([s] if isinstance(s, str) else s), sha)
                if s and code == 0:
                    diff_s = await git(target.clone, "diff", "--name-status", "-M", fork.strip(), sha)
                    rows = [ln.split("\t") for ln in diff_s.splitlines() if "\t" in ln]
                    present = [p[-1] for p in rows if p[0] != "D"]
                    removed = [p[1] for p in rows if p[0] == "D" or (p[0].startswith("R") and len(p) >= 3)]
                else:
                    present = (await git(target.clone, *ls, sha, "--", root)).splitlines()
                    removed = [r.path for r in recs if r.commit and r.path not in present]
            present += [r.path for r in pending if r.pr in (merged | closed)] + list(stale)
            keep_m = {r.path for r in recs if not r.commit and (r.path in stale or (r in pending and r.pr in closed))}
        if not ((dest := checkout_dir(repo_name)) / ".git").exists():
            dest.mkdir(parents=True, exist_ok=True), await git(dest, "init", "-q")
        await git(dest, "fetch", "--no-tags", str(target.clone), sha)
        await git(dest, "checkout", "--detach", "--force", "FETCH_HEAD"), await git(dest, "clean", "-fdx")
        kept_removed, records = [p for p in dict.fromkeys(removed) if in_sc(p)], []
        for path in (p for p in dict.fromkeys(present) if only is not None or in_sc(p) or p in stale):
            proj = (only or stale).get(path)
            project = proj or (d["project"] if has_base else path.removeprefix(prefix).split("/", 1)[0])
            sc, content = await spawned("git", "-C", str(target.clone), "show", f"{sha}:{path}")
            if sc != 0 and path not in keep_m:
                kept_removed.append(path)
            elif sc == 0 and (entry := record_entry(project, path, content)):
                records.append(entry)
        out: dict[str, Any] = {"commit": sha, "records": records, "removed": list(dict.fromkeys(kept_removed))}
        out |= {k: d[k] for k in ("base", "project", "lane", "op") if d.get(k) is not None}
        out |= ({"merged": sorted(merged)} if merged else {}) | ({"closed": sorted(closed)} if closed else {})
        out |= ({"synced": sorted(stale)} if stale else {}) | ({"scoped": True} if only is not None else {})
        return "context.indexed", repo_name, out
    except Exception as error:
        keys = (("op", "op_id"), ("lane", "lane"), ("project", "project"), ("number", "number"))
        err: dict[str, Any] = {"op": "context.read", "repo": repo_name, "commit": commit, "error": repr(error)}
        return "context.failed", d.get("lane") or repo_name, err | {k: d[s] for s, k in keys if d.get(s) is not None}
