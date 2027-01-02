from __future__ import annotations

import asyncio
import dataclasses
import fcntl
import json
import math
import os
import sqlite3
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, suppress
from decimal import Decimal, localcontext
from pathlib import Path
from types import MappingProxyType
from typing import Any

from ccu import diag

from . import meta
from .model import (
    Ask, Decision, Effect, Event, Run, State, Subject, Task, Undo, Wait,
    live_post, ref_changes, ref_targets, until,
)
from .reduce import drive_lane, reduce

SCHEMA = """
pragma journal_mode = wal; pragma synchronous = normal; pragma checkpoint_fullfsync = 1;
create table if not exists events (seq integer primary key, at real not null, kind text not null,
    subject text not null, data text not null);
create index if not exists events_kind on events (kind);
create index if not exists events_subject on events (subject);
create index if not exists events_answer_req on events (json_extract(data, '$.request_id')) where kind = 'decision.answered' and json_extract(data, '$.request_id') is not null;
create table if not exists outbox (id text primary key, kind text not null, data text not null);
create table if not exists subjects (id text primary key, kind text not null, data text not null);
create index if not exists subjects_open on subjects (kind, id) where json_valid(data) and json_extract(data, '$.wait') is not null;
create index if not exists subjects_kind on subjects (kind);
create index if not exists subjects_lane on subjects (json_extract(data, '$.lane'), kind) where json_valid(data) and json_extract(data, '$.lane') is not null;
create index if not exists subjects_ask on subjects (json_extract(data, '$.ask'), kind) where json_valid(data) and json_extract(data, '$.ask') is not null;
create index if not exists subjects_about on subjects (json_extract(data, '$.about'), kind) where json_valid(data) and json_extract(data, '$.about') is not null;
create index if not exists subjects_run_finished on subjects (json_extract(data, '$.finished')) where kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null;
create index if not exists subjects_work on subjects (json_extract(data, '$.ask')) where kind = 'Task' and json_valid(data) and json_extract(data, '$.needs.node') = 'work';
create index if not exists subjects_task_state on subjects (coalesce(json_type(data, '$.wait'), 'null'), data ->> '$.outcome', data ->> '$.ask') where kind = 'Task' and json_valid(data);
create index if not exists subjects_dec_answered on subjects (coalesce(json_extract(data, '$.answered_at'), 0.0) desc, coalesce(json_extract(data, '$.answer_seq'), 0) desc, id desc) where kind in ('Decision', 'Raise') and json_valid(data) and json_extract(data, '$.wait') is null and json_extract(data, '$.answer') is not null;
create index if not exists subjects_merged on subjects (json_extract(data, '$.active')) where kind = 'Change' and json_valid(data) and json_extract(data, '$.status') = 'merged';
create index if not exists subjects_done_post on subjects (json_extract(data, '$.at')) where kind = 'Post' and json_valid(data) and json_extract(data, '$.done') = 1;
create index if not exists subjects_ask_source on subjects (json_extract(data, '$.source')) where kind = 'Ask' and json_valid(data);
create index if not exists subjects_ask_parent on subjects (json_extract(data, '$.parent')) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.parent') is not null;
create index if not exists subjects_ask_project on subjects (json_extract(data, '$.lane')) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.project') is not null;
create index if not exists subjects_ask_prio on subjects (id) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.priorities."~t"[0]') is not null;
create index if not exists subjects_change_num on subjects (json_extract(data, '$.repo'), json_extract(data, '$.number')) where kind = 'Change' and json_valid(data);
create index if not exists subjects_post_to on subjects (json_extract(data, '$.to')) where kind = 'Post' and json_valid(data) and json_extract(data, '$.to') is not null;
create table if not exists state (key text primary key, value text not null);
create table if not exists inbox (id integer primary key, kind text not null,
    subject text not null, data text not null, frame text unique);
create table if not exists heard (frame text primary key) without rowid;
create virtual table if not exists search using fts5(drive, data, content='', tokenize='trigram case_sensitive 1');
"""
TASK_BUCKET_EXPR = (
    "case when json_extract(data, '$.wait') is not null then 'working' "
    "when (data ->> '$.outcome') = 'due' then '' "
    "when (data ->> '$.outcome') = 'stopped' then 'stopped' "
    "when (data ->> '$.outcome') in ('ok', 'handoff', 'forwarded', 'answered') then 'done' "
    "when (data ->> '$.outcome') = 'held' then 'held' "
    "else 'ask:' || coalesce(data ->> '$.ask', '') end"
)
OK_TASK_OUTCOMES = frozenset(("ok", "handoff", "forwarded", "answered"))
DRIVE_SCHEMA = f"""
pragma journal_mode = wal; pragma synchronous = normal; pragma checkpoint_fullfsync = 1;
create table if not exists events (seq integer primary key, drive text not null check (drive != ''), at real not null,
    kind text not null, subject text not null, data text not null);
create index if not exists events_drive on events (drive, seq);
create index if not exists events_drive_kind on events (drive, kind, seq);
create index if not exists events_drive_subject on events (drive, subject, seq);
create index if not exists events_answer_req on events (drive, json_extract(data, '$.request_id')) where kind = 'decision.answered' and json_extract(data, '$.request_id') is not null;
create table if not exists outbox (drive text not null check (drive != ''), id text primary key, kind text not null,
    data text not null);
create table if not exists subjects (drive text not null check (drive != ''), id text not null, kind text not null,
    data text not null, primary key (drive, id));
create index if not exists subjects_id on subjects (id);
create index if not exists subjects_open on subjects (drive, kind, id) where json_valid(data) and json_extract(data, '$.wait') is not null;
create index if not exists subjects_kind on subjects (drive, kind);
create index if not exists subjects_lane on subjects (drive, json_extract(data, '$.lane'), kind) where json_valid(data) and json_extract(data, '$.lane') is not null;
create index if not exists subjects_ask on subjects (drive, json_extract(data, '$.ask'), kind) where json_valid(data) and json_extract(data, '$.ask') is not null;
create index if not exists subjects_about on subjects (drive, json_extract(data, '$.about'), kind) where json_valid(data) and json_extract(data, '$.about') is not null;
create index if not exists subjects_run_finished on subjects (drive, json_extract(data, '$.finished')) where kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null;
create index if not exists subjects_work on subjects (drive, json_extract(data, '$.ask')) where kind = 'Task' and json_valid(data) and json_extract(data, '$.needs.node') = 'work';
create index if not exists subjects_task_state on subjects (drive, coalesce(json_type(data, '$.wait'), 'null'), data ->> '$.outcome', data ->> '$.ask') where kind = 'Task' and json_valid(data);
create index if not exists subjects_task_bucket on subjects (drive, {TASK_BUCKET_EXPR}) where kind = 'Task' and json_valid(data);
create index if not exists subjects_dec_answered on subjects (drive, coalesce(json_extract(data, '$.answered_at'), 0.0) desc, coalesce(json_extract(data, '$.answer_seq'), 0) desc, id desc) where kind in ('Decision', 'Raise') and json_valid(data) and json_extract(data, '$.wait') is null and json_extract(data, '$.answer') is not null;
create index if not exists subjects_merged on subjects (drive, json_extract(data, '$.active')) where kind = 'Change' and json_valid(data) and json_extract(data, '$.status') = 'merged';
create index if not exists subjects_done_post on subjects (drive, json_extract(data, '$.at')) where kind = 'Post' and json_valid(data) and json_extract(data, '$.done') = 1;
create index if not exists subjects_ask_source on subjects (drive, json_extract(data, '$.source')) where kind = 'Ask' and json_valid(data);
create index if not exists subjects_ask_parent on subjects (drive, json_extract(data, '$.parent')) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.parent') is not null;
create index if not exists subjects_ask_project on subjects (drive, json_extract(data, '$.lane')) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.project') is not null;
create index if not exists subjects_ask_prio on subjects (drive, id) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.priorities."~t"[0]') is not null;
create index if not exists subjects_change_num on subjects (drive, json_extract(data, '$.repo'), json_extract(data, '$.number')) where kind = 'Change' and json_valid(data);
create index if not exists subjects_post_to on subjects (drive, json_extract(data, '$.to')) where kind = 'Post' and json_valid(data) and json_extract(data, '$.to') is not null;
create trigger if not exists one_drive before insert on subjects
    when new.kind not in ('Budget', 'Ruling', 'Heard', 'Hold', 'Follower', 'Transport')
    and exists (select 1 from subjects where id = new.id and drive != new.drive)
    begin select raise(abort, 'subject id belongs to another drive'); end;
create table if not exists state (drive text not null check (drive != ''), key text not null, value text not null,
    primary key (drive, key));
create table if not exists inbox (id integer primary key, drive text not null check (drive != ''), kind text not null,
    subject text not null, data text not null, frame text, unique (drive, frame));
create table if not exists deliveries (id integer primary key, repo text not null, guid text not null,
    data text not null, unique (repo, guid));
create table if not exists heard (drive text not null check (drive != ''), frame text not null,
    primary key (drive, frame)) without rowid;
create table if not exists unclaimed (frame text primary key, kind text not null, subject text not null,
    data text not null, at real not null, sent integer not null default 0) without rowid;
create table if not exists refs (drive text not null check (drive != ''), subject text not null,
    kind text not null, target text not null, primary key (drive, subject, kind, target));
create index if not exists refs_target on refs (kind, target, drive);
create table if not exists task_agg (drive text primary key check (drive != ''), seq integer not null,
    working integer not null, stopped integer not null, done integer not null, failed integer not null,
    proven integer not null, remaining integer not null) without rowid;
create table if not exists task_ask (drive text not null check (drive != ''), ask text not null,
    cnt integer not null, ask_closed integer not null, min_rowid integer not null,
    primary key (drive, ask)) without rowid;
create index if not exists task_ask_min on task_ask (drive, ask_closed, min_rowid);
create table if not exists task_progress (drive text not null check (drive != ''), ask text not null,
    work text not null, node text not null, check_id text not null, demand integer not null, passed integer not null,
    primary key (drive, ask, work, node, check_id)) without rowid;
create table if not exists spend_agg (drive text primary key check (drive != ''), seq integer not null,
    all_time text not null) without rowid;
create table if not exists spend_bucket (drive text not null check (drive != ''), bucket integer not null,
    total text not null, primary key (drive, bucket)) without rowid;
create virtual table if not exists search using fts5(drive, data, content='', tokenize='trigram case_sensitive 1');
"""
SHARED_KINDS = frozenset(("Budget", "Ruling", "Heard", "Hold", "Follower", "Transport"))
DRIVE_SUB = (
    "insert into subjects values(?,?,?,?) on conflict(drive, id) do update set kind=excluded.kind, data=excluded.data"
)
DRIVE_META = "insert into state values(?,?,?) on conflict(drive, key) do update set value=excluded.value"
ARCHIVE_REF = "archive"
UPSERT_SUB = "insert into subjects values(?,?,?) on conflict(id) do update set kind=excluded.kind, data=excluded.data"
UPSERT_META = "insert into state values(?,?) on conflict(key) do update set value=excluded.value"
INBOX_INS = "insert into inbox (kind, subject, data) values (?, ?, ?)"
INDEX = "insert into search(rowid, drive, data) values(?,?,?)"
SCALARS = (str, int, float, bool, type(None))
LOCK_PATH: Path | None = None

Outbox = list[tuple[str, Effect]]
Row = tuple[str, str, Mapping[str, Any]]
Sent = dict[str, tuple[str, dict[str, Any]]]
MIGRATE: dict[tuple[str, str], Callable[[Any], Any]] = {}


class StateError(RuntimeError): ...


_FIELD_IDX: dict[tuple[str, tuple[str, ...]], tuple[str, str]] = {
    ("to", ("Post",)): ("subjects_post_to", " and kind = 'Post'"),
    ("source", ("Ask",)): ("subjects_ask_source", " and kind = 'Ask'"),
}


def _ro_uri(path: Path) -> str:
    escaped = os.path.realpath(path).replace("%", "%25").replace("?", "%3F").replace("#", "%23")
    return f"file://{escaped}?mode=ro" if escaped.startswith("/") else f"file:{escaped}?mode=ro"


def _indexed(db: sqlite3.Connection, index: str, sql: str, params: Sequence[Any] = ()) -> sqlite3.Cursor:
    try:
        return db.execute(sql.replace("from subjects ", f"from subjects indexed by {index} ", 1), params)
    except sqlite3.OperationalError:
        return db.execute(sql, params)


def _base_bucket(is_open: bool, outcome: Any) -> str | None:
    if is_open:
        return "working"
    if outcome == "due":
        return None
    if outcome == "stopped":
        return "stopped"
    if outcome in OK_TASK_OUTCOMES:
        return "done"
    return "failed" if outcome == "held" else "ask"


def _enc_key(v: Any) -> str:
    return json.dumps(v, sort_keys=True, separators=(",", ":"))


def _progress_parts(
    tid: str, ask: Any, outcome: Any, needs: Any
) -> tuple[dict[tuple[str, str, str, str], int], tuple[str, str, str, str] | None]:
    if not isinstance(needs, Mapping):
        return {}, None
    node = needs.get("node")
    if node == "work" and not needs.get("dropped") and (crit := needs.get("criteria")):
        ak, wk, out = _enc_key(ask), _enc_key(tid), dict[tuple[str, str, str, str], int]()
        for c in crit:
            k = (ak, wk, "check", _enc_key(c["check"])) if "check" in c else (ak, wk, "review", "null")
            out[k] = out.get(k, 0) + 1
        return out, None
    if node in ("check", "review") and outcome == "ok":
        return {}, (_enc_key(ask), _enc_key(needs.get("work")), node, _enc_key(needs.get("check_id")))
    return {}, None


def _rebuild_task_agg(db: sqlite3.Connection, drive: str, seq_n: int) -> None:
    db.execute("delete from task_ask where drive = ?", (drive,))
    db.execute("delete from task_progress where drive = ?", (drive,))
    closed_asks = {
        aid
        for (aid,) in db.execute(
            "select id from subjects where drive = ? and kind = 'Ask' and json_valid(data) and json_extract(data, '$.wait') is null",
            (drive,),
        )
    }
    counts = {"working": 0, "stopped": 0, "done": 0, "failed": 0}
    by_ask, prog = dict[str, list[int]](), dict[tuple[str, str, str, str], list[int]]()
    for rowid, tid, raw_s in db.execute(
        "select rowid, id, data from subjects where drive = ? and kind = 'Task' and json_valid(data)", (drive,)
    ):
        if not isinstance(raw := dec(json.loads(raw_s)), dict):
            continue
        ask_v = raw.get("ask")
        ask_s = ask_v if isinstance(ask_v, str) else ""
        b = _base_bucket(raw.get("wait") is not None, raw.get("outcome"))
        if b == "ask":
            counts["stopped" if ask_s in closed_asks else "failed"] += 1
            if (cur := by_ask.get(ask_s)) is None:
                by_ask[ask_s] = [1, int(rowid)]
            else:
                cur[0], cur[1] = cur[0] + 1, min(cur[1], int(rowid))
        elif b is not None:
            counts[b] += 1
        dems, passed = _progress_parts(tid, ask_v, raw.get("outcome"), raw.get("needs"))
        for k, n in dems.items():
            prog.setdefault(k, [0, 0])[0] += n
        if passed is not None:
            prog.setdefault(passed, [0, 0])[1] += 1
    proven, remaining = sum(d for d, p in prog.values() if p > 0), sum(d for d, p in prog.values() if p == 0)
    if by_ask:
        db.executemany(
            "insert into task_ask values(?,?,?,?,?)",
            [(drive, a, cnt, int(a in closed_asks), mr) for a, (cnt, mr) in by_ask.items()],
        )
    if prog:
        db.executemany("insert into task_progress values(?,?,?,?,?,?,?)", [(drive, *k, d, p) for k, (d, p) in prog.items()])
    db.execute(
        "insert into task_agg values(?,?,?,?,?,?,?,?) on conflict(drive) do update set "
        "seq=excluded.seq, working=excluded.working, stopped=excluded.stopped, done=excluded.done, "
        "failed=excluded.failed, proven=excluded.proven, remaining=excluded.remaining",
        (drive, seq_n, counts["working"], counts["stopped"], counts["done"], counts["failed"], proven, remaining),
    )


SPEND_BUCKET = 900


def _dec_sum(vals: Iterable[Decimal]) -> Decimal:
    with localcontext() as ctx:
        ctx.prec = 50
        return sum(vals, Decimal("0"))


def _pos_dec(v: Any) -> Decimal:
    return _dec(float(v)) if isinstance(v, int | float) and not isinstance(v, bool) and math.isfinite(v) and v > 0 else Decimal("0")


def _spend_parts(is_open: bool, held: Any, dollars: Any, finished: Any) -> tuple[Decimal, tuple[int, Decimal] | None]:
    if held is not None or not (usd := _pos_dec(dollars)):
        return Decimal("0"), None
    if not is_open and isinstance(finished, int | float) and not isinstance(finished, bool) and math.isfinite(finished):
        return usd, (math.floor(float(finished)) // SPEND_BUCKET, usd)
    return usd, None


def _spend_parts_raw(kind: str, raw_s: str) -> tuple[Decimal, tuple[int, Decimal] | None]:
    if kind != "Run" or not isinstance(raw := json.loads(raw_s), dict):
        return Decimal("0"), None
    return _spend_parts(raw.get("wait") is not None, raw.get("held"), raw.get("dollars"), raw.get("finished"))


def _spend_parts_sub(sub: Subject | None) -> tuple[Decimal, tuple[int, Decimal] | None]:
    return _spend_parts(sub.open, sub.held, sub.dollars, sub.finished) if isinstance(sub, Run) else (Decimal("0"), None)


def _rebuild_spend_agg(db: sqlite3.Connection, drive: str, seq_n: int) -> None:
    db.execute("delete from spend_bucket where drive = ?", (drive,))
    all_vals: list[Decimal] = []
    buckets: dict[int, list[Decimal]] = {}
    for (raw_s,) in db.execute(
        "select data from subjects where drive = ? and kind = 'Run' and json_valid(data)", (drive,)
    ):
        usd, bkt = _spend_parts_raw("Run", raw_s)
        if usd:
            all_vals.append(usd)
        if bkt is not None:
            buckets.setdefault(bkt[0], []).append(bkt[1])
    if rows := [(drive, b, str(t)) for b, vs in buckets.items() if (t := _dec_sum(vs)) > 0]:
        db.executemany("insert into spend_bucket values(?,?,?)", rows)
    tot = _dec_sum(all_vals)
    db.execute(
        "insert into spend_agg values(?,?,?) on conflict(drive) do update set seq=excluded.seq, all_time=excluded.all_time",
        (drive, seq_n, "0" if tot == 0 else str(tot)),
    )


def scope(state: State, subject: str, data: Mapping[str, Any]) -> str | None:
    d = drive_lane(state, subject) or drive_lane(state, data.get("run") or "")
    return f"\x1f{d}\x1f" if d else None


def kinds(cls: type[Subject] = Subject) -> dict[str, type[Subject]]:
    return {cls.__name__: cls} | {k: v for sub in cls.__subclasses__() for k, v in kinds(sub).items()}


def schema(table: Mapping[str, type[Subject]] | None = None) -> dict[str, dict[str, str]]:
    return {n: {f.name: str(f.type) for f in dataclasses.fields(c) if f.init} for n, c in (table or kinds()).items()}


def enc(v: Any) -> Any:
    if type(v) in SCALARS:
        return v
    match v:
        case list():
            return [enc(x) for x in v]
        case Wait():
            return {"~w": [sorted(v.until), v.deadline, v.owner]}
        case frozenset():
            return {"~s": [enc(x) for x in sorted(v)]}
        case tuple():
            return {"~t": [enc(x) for x in v]}
        case dict() | Mapping():
            d = {k: enc(x) for k, x in v.items()}
            return {"~d": d} if len(d) == 1 and isinstance(k := next(iter(d)), str) and k.startswith("~") else d
    return v


def dec(v: Any) -> Any:
    if type(v) is dict:
        if len(v) == 1:
            match next(iter(v.items())):
                case ("~w", [list(u), d, bool(o)]) if d is None or type(d) in (int, float):
                    return Wait(frozenset(u), d, o)
                case ("~s", list(xs)):
                    return frozenset(dec(x) for x in xs)
                case ("~t", list(xs)):
                    return tuple(dec(x) for x in xs)
                case ("~d", dict(m)):
                    return {k: dec(x) for k, x in m.items()}
                case ("~w" | "~s" | "~t" | "~d", _):
                    raise ValueError(f"invalid tag payload: {v!r}")
        return {k: dec(x) for k, x in v.items()}
    return [dec(x) for x in v] if type(v) is list else v


def row(subject: Subject) -> tuple[str, str, str]:
    fields = {f.name: enc(getattr(subject, f.name)) for f in dataclasses.fields(subject) if f.init}
    return subject.id, type(subject).__name__, json.dumps(fields)


def decode(cls: type[Subject], data: str, known: Collection[str], moved: Collection[str] = (), id: str = "") -> Subject:
    name, at = cls.__name__, ""
    try:
        if not isinstance(raw := json.loads(data), dict):
            raise ValueError("subject row must be a JSON object")
        vals = {
            k: fn(dec(v)) if k in moved and (fn := MIGRATE.get((name, k))) else dec(v)
            for k, v in raw.items()
            if k in known and (at := f".{k}")
        }
        at = ""
        return cls(**vals)
    except Exception as e:
        who = f"{name}{at}" if at else f"{name} {id}".rstrip()
        raise StateError(f"saved state cannot load {who}: {e}") from e


def load_state(
    db: sqlite3.Connection, *drive: str
) -> tuple[State | None, dict[str, Any], dict[str, dict[str, str]], dict[str, set[str]]]:
    track = diag.ENABLED and diag.current_span() is not None
    t0 = time.monotonic_ns() if track else 0
    on = "drive = ? and " if drive else ""
    meta = dict(db.execute(f"select key, value from state where {on}key in ('seq', 'defects', 'schema')", drive))
    if "seq" not in meta:
        return None, {}, {}, {}
    try:
        seq, defects = json.loads(meta["seq"]), json.loads(meta.get("defects", "{}"))
        saved = json.loads(meta["schema"]) if "schema" in meta else {}
        if type(seq) is not int or not isinstance(defects, dict) or not isinstance(saved, dict):
            raise ValueError("invalid metadata")
    except ValueError as e:
        raise StateError(f"saved state metadata invalid: {e}") from e
    current, moved = schema(table := kinds()), {}
    for k, fs in saved.items():
        if not isinstance(fs, dict):
            raise StateError(f"saved state schema for {k} invalid")
        for f, t in fs.items() if (cur := current.get(k)) is not None else ():
            if f in cur and cur[f] != t:
                if (k, f) not in MIGRATE:
                    raise StateError(f"saved state cannot load {k}.{f}: type changed from {t!r} to {cur[f]!r}")
                moved.setdefault(k, set()).add(f)
    t1 = time.monotonic_ns() if track else 0
    rows = db.execute(f"select id, kind, data from subjects where {on}1 order by rowid", drive).fetchall()
    t2 = time.monotonic_ns() if track else 0
    if bad := next(((k, i) for i, k, _ in rows if k not in table), None):
        raise StateError(f"saved state cannot load {bad[0]} ({bad[1]}): unknown subject class")
    subjects = {id: decode(table[kind], data, current[kind], moved.get(kind, ()), id) for id, kind, data in rows}
    t3 = time.monotonic_ns() if track else 0
    st = State(MappingProxyType(subjects), seq, MappingProxyType(defects))
    if track:
        t4 = time.monotonic_ns()
        diag.add_phase("load_meta_ms", (t1 - t0) / 1e6)
        diag.add_phase("load_sql_ms", (t2 - t1) / 1e6)
        diag.add_phase("decode_ms", (t3 - t2) / 1e6)
        diag.add_phase("state_init_ms", (t4 - t3) / 1e6)
        diag.add_count("rows", len(rows))
        raw_bytes = 0
        kc: dict[str, int] = {}
        for _, kind, data in rows:
            raw_bytes += len(data)
            kc[kind] = kc.get(kind, 0) + 1
        diag.add_count("raw_bytes", raw_bytes)
        if (sp := diag.current_span()) is not None:
            sp["kind_counts"] = kc
    return st, saved, current, moved


def baselines(rows: Iterable[tuple[str, str]]) -> Sent:
    out: Sent = {}
    for k, v in rows:
        try:
            p = dec(json.loads(v))
            if not (type(p) is tuple and len(p) == 2 and type(p[0]) is str and type(p[1]) is dict):
                raise ValueError("invalid sent baseline")
        except Exception as e:
            raise StateError(f"saved state cannot load {k}: {e}") from e
        out[k.removeprefix("sent:")] = p
    return out


def _dec(x: float) -> Decimal:
    return Decimal(str(x))


def owned(state: State, effects: Sequence[Effect]) -> dict[str, tuple[str, State]]:
    return {
        e.data["about"]: (e.data["run"], state) for e in effects if e.kind == "run.start" and e.data["role"] == "owner"
    }


def projected(began: Mapping[str, tuple[str, State]]) -> Sent:
    from .run import projection

    return {about: (run, projection(state, about)) for about, (run, state) in began.items()}


def unfired(state: State, before: float) -> State:
    lapsed = [r for r in state.live(Run) if r.wait and r.wait.deadline is not None and r.wait.deadline < before]
    never = [r for r in lapsed if r.role == "side" and r.stream is None]
    held = [a for r in never if (a := state[r.about]).front == r.id]
    freed = [dataclasses.replace(a, front=None, wait=None if a.wait == until(a.front) else a.wait) for a in held]
    state = state.drop(*(r.id for r in never)).put(*freed)
    stale = [s for s in state.subjects.values() if s.wait and s.wait.deadline is not None and s.wait.deadline < before]
    quiet = [dataclasses.replace(s, wait=dataclasses.replace(s.wait, deadline=None) or None) for s in stale]
    return state.put(*quiet).drop(*(s.id for s in stale if isinstance(s, Undo))) if quiet else state


def _events(rows: Iterable[tuple[int, float, str, str, str]]) -> list[Event]:
    return [Event(seq, at, kind, subject, json.loads(data)) for seq, at, kind, subject, data in rows]


def is_drive_log(path: Path | str) -> bool:
    p = Path(path)
    if not p.is_file():
        return False
    with closing(sqlite3.connect(_ro_uri(p), uri=True, isolation_level=None, timeout=30.0)) as db:
        return any(r[1] == "drive" for r in db.execute("pragma table_info(events)"))


def _sync_fd(fd: int, *, full: bool = True) -> None:
    fcntl.fcntl(fd, fcntl.F_FULLFSYNC) if full and hasattr(fcntl, "F_FULLFSYNC") else os.fsync(fd)


def _sync_path(path: Path, *, directory: bool = False) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        _sync_fd(fd, full=not directory)
    finally:
        os.close(fd)


class WalSync:
    """Flush SQLite WAL off-loop before external effects dispatch; fail closed on sync error."""

    def __init__(self, path: Path) -> None:
        self.path, self.gen, self.durable, self._db_synced = path, 1, 0, False
        self.error: BaseException | None = None
        self.on_fail: Callable[[BaseException], None] | None = None
        self._waiters: list[tuple[int, asyncio.Future[None]]] = []
        self._task: asyncio.Task[None] | None = None
        self._wal_ino: int | None = None

    def sync(self) -> None:
        if str(self.path) == ":memory:":
            return
        t0 = time.monotonic_ns() if diag.ENABLED else 0
        wal_bytes = -1
        if dir_done := not self._db_synced:
            _sync_path(self.path.parent, directory=True)
            _sync_path(self.path)
            self._db_synced = True
        try:
            fd = os.open(Path(f"{self.path}-wal"), os.O_RDONLY)
        except FileNotFoundError:
            dir_done or _sync_path(self.path)
            self._wal_ino = None
            if diag.ENABLED:
                t1 = time.monotonic_ns()
                diag.record({"type": "wal_sync", "t0_ns": t0, "t1_ns": t1, "dur_ms": (t1 - t0) / 1e6, "gen": self.gen, "wal_bytes": 0, "no_wal": True})
            return
        try:
            st = os.fstat(fd)
            wal_bytes = st.st_size
            if (ino := st.st_ino) != self._wal_ino and not dir_done:
                _sync_path(self.path.parent, directory=True)
            _sync_fd(fd)
            self._wal_ino = ino
        finally:
            os.close(fd)
            if diag.ENABLED:
                t1 = time.monotonic_ns()
                diag.record({"type": "wal_sync", "t0_ns": t0, "t1_ns": t1, "dur_ms": (t1 - t0) / 1e6, "gen": self.gen, "wal_bytes": wal_bytes})

    async def wait(self, target: int) -> None:
        if self.error is not None:
            raise self.error
        if target <= self.durable:
            return
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiters.append((target, fut))
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="wal.sync")
        await fut

    async def _run(self) -> None:
        while self._waiters:
            self._waiters, target = [(n, f) for n, f in self._waiters if not f.done()], self.gen
            if not self._waiters:
                return
            try:
                await asyncio.to_thread(self.sync)
            except asyncio.CancelledError:
                raise
            except BaseException as err:
                self.error, waiters, self._waiters = err, self._waiters, []
                [f.done() or f.set_exception(err) for _, f in waiters]
                self.on_fail and self.on_fail(err)
                return
            self.durable, keep = max(self.durable, target), []
            for need, fut in self._waiters:
                if not fut.done():
                    fut.set_result(None) if need <= self.durable else keep.append((need, fut))
            self._waiters = keep

    async def close(self) -> None:
        [f.cancel() for _, f in self._waiters]
        self._waiters.clear()
        if (task := self._task) is not None and not task.done():
            await asyncio.gather(task, return_exceptions=True)
        self._task = None


class Log:
    _on: tuple[str, tuple[str, ...]] = ("", ())

    def __init__(self, path: Path | str, *, readonly: bool = False) -> None:
        self.path, self.on_commit = Path(path), None
        self._wal = WalSync(self.path)
        target = _ro_uri(self.path) if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
            if any(r[1] == "drive" for r in self.db.execute("pragma table_info(events)")):
                self.db.close()
                raise StateError(f"{self.path} is a multi-drive DriveLog; open it with DriveLog, not legacy Log")
            self.db.executescript(SCHEMA)

    @property
    def wal_gen(self) -> int:
        return self._wal.gen

    async def wait_durable(self, target: int) -> None:
        await self._wal.wait(target)

    def _committed(self) -> None:
        self._wal.gen += 1
        if (cb := self.store.on_commit if isinstance(self, DriveSlice) else self.on_commit) is not None:
            cb()

    @contextmanager
    def _tx(self) -> Iterator[None]:
        if not diag.ENABLED:
            self.db.execute("begin immediate")
            with self.db:
                yield
            self._committed()
            return
        t0 = time.monotonic_ns()
        self.db.execute("begin immediate")
        t1 = time.monotonic_ns()
        diag.add_phase("tx_begin_ms", (t1 - t0) / 1e6)
        try:
            yield
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("rollback")
            raise
        tc0 = time.monotonic_ns()
        self.db.commit()
        tc1 = time.monotonic_ns()
        diag.add_phase("tx_commit_ms", (tc1 - tc0) / 1e6)
        ts0 = time.monotonic_ns()
        self._committed()
        ts1 = time.monotonic_ns()
        diag.add_phase("on_commit_ms", (ts1 - ts0) / 1e6)

    @contextmanager
    def snapshot(self) -> Iterator[int]:
        if not diag.ENABLED or (sub := diag.current_subspan()) is None:
            self.db.execute("begin deferred")
            try:
                yield self.saved_seq()
            finally:
                if self.db.in_transaction:
                    self.db.execute("rollback")
            return
        t0 = time.monotonic_ns()
        self.db.execute("begin deferred")
        seq_n = self.saved_seq()
        t1 = time.monotonic_ns()
        try:
            yield seq_n
        finally:
            t2 = time.monotonic_ns()
            if self.db.in_transaction:
                self.db.execute("rollback")
            t3 = time.monotonic_ns()
            diag.add_sub("snapshot", snapshot_ms=((t1 - t0) + (t3 - t2)) / 1e6, queries=1, sub=sub)

    def saved_seq(self) -> int:
        on, d = self._on
        row_s = self.db.execute(f"select value from state where {on}key = 'seq'", d).fetchone()
        return int(json.loads(row_s[0])) if row_s is not None else 0

    def _spend_agg(self) -> Decimal | None:
        _, d = self._on
        if not d:
            return None
        try:
            got = self.db.execute(
                "select a.all_time "
                "from spend_agg a join state s on s.drive = a.drive and s.key = 'seq' "
                "where a.drive = ? and a.seq = cast(s.value as integer)",
                d,
            ).fetchone()
        except sqlite3.OperationalError:
            return None
        return Decimal(got[0]) if got is not None else None

    def _spend_total_scan(self) -> float:
        on, d = self._on
        q = f"select json_extract(data, '$.dollars') from subjects where {on}kind = 'Run' and json_valid(data) and json_extract(data, '$.held') is null and json_extract(data, '$.dollars') > 0"
        return float(_dec_sum(_pos_dec(v) for (v,) in _indexed(self.db, "subjects_kind", q, d)))

    def spend_total(self) -> float:
        return float(agg) if (agg := self._spend_agg()) is not None else self._spend_total_scan()

    def order_subs(self, subs: Mapping[str, Subject]) -> dict[str, Subject]:
        if len(subs) <= 1:
            return dict(subs)
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        ids, ordered, qn = list(subs), list[tuple[int, str]](), 0
        for off in range(0, len(ids), 400):
            chunk = ids[off : off + 400]
            q = f"select rowid, id from subjects where {on}id in ({','.join('?' * len(chunk))})"
            ordered.extend(self.db.execute(q, (*d, *chunk)))
            qn += 1
        t1 = time.monotonic_ns() if sub is not None else 0
        ordered.sort()
        out = {sid: subs[sid] for _, sid in ordered}
        if sub is not None:
            diag.add_sub("order_subs", sql_ms=(t1 - t0) / 1e6, rows=len(ordered), queries=qn, sub=sub)
        return out

    def state(self, subs: Mapping[str, Subject], seq_n: int) -> State:
        return State(MappingProxyType(self.order_subs(subs)), seq_n)

    def decode_rows(self, rows: Iterable[tuple[str, str, str]], *, _op: str = "decode") -> dict[str, Subject]:
        if not diag.ENABLED or (sub := diag.current_subspan()) is None:
            table = kinds()
            known = {n: frozenset(f.name for f in dataclasses.fields(c) if f.init) for n, c in table.items()}
            return {sid: decode(table[k], d, known[k], id=sid) for sid, k, d in rows if k in table}
        t0 = time.monotonic_ns()
        materialized = rows if isinstance(rows, list) else list(rows)
        t1 = time.monotonic_ns()
        table = kinds()
        known = {n: frozenset(f.name for f in dataclasses.fields(c) if f.init) for n, c in table.items()}
        t2 = time.monotonic_ns()
        out = {sid: decode(table[k], d, known[k], id=sid) for sid, k, d in materialized if k in table}
        t3 = time.monotonic_ns()
        diag.add_sub(
            _op,
            sql_ms=(t1 - t0) / 1e6 if not isinstance(rows, list) else 0.0,
            decode_ms=(t3 - t1) / 1e6,
            schema_ms=(t2 - t1) / 1e6,
            row_ms=(t3 - t2) / 1e6,
            rows=len(materialized),
            queries=0,
            sub=sub,
        )
        return out

    def by_ids(self, ids: Iterable[str]) -> dict[str, Subject]:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        need, rows, qn = list(dict.fromkeys(i for i in ids if i)), list[tuple[str, str, str]](), 0
        for off in range(0, len(need), 400):
            chunk = need[off : off + 400]
            q = f"select id, kind, data from subjects where {on}id in ({','.join('?' * len(chunk))})"
            rows.extend(self.db.execute(q, (*d, *chunk)))
            qn += 1
        if sub is not None:
            t1 = time.monotonic_ns()
            diag.add_sub("by_ids", sql_ms=(t1 - t0) / 1e6, queries=qn, sub=sub)
            return self.decode_rows(rows, _op="by_ids")
        return self.decode_rows(rows)

    def archived_citations(self, ids: Iterable[str] | None = None) -> dict[str, tuple[str, Subject]]:
        _, d = self._on
        if not d:
            return {}
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        base = (
            "select distinct s.id, s.drive, s.kind, s.data from refs r "
            "join state st on st.key = 'inert' "
            "join subjects s on s.drive = st.drive and s.id = r.target "
            "where r.kind = ? and r.drive = ?"
        )
        rows: list[tuple[str, str, str, str]] = []
        qn = 0
        if ids is None:
            rows.extend(self.db.execute(f"{base} order by st.drive", (ARCHIVE_REF, d[0])))
            qn = 1
        else:
            need = list(dict.fromkeys(i for i in ids if i))
            for off in range(0, len(need), 400):
                chunk = need[off : off + 400]
                q = f"{base} and r.target in ({','.join('?' * len(chunk))}) order by st.drive"
                rows.extend(self.db.execute(q, (ARCHIVE_REF, d[0], *chunk)))
                qn += 1
        if sub is not None:
            diag.add_sub("archived_citations", sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=qn, sub=sub)
        by_id, arch_of = dict[str, tuple[str, str, str]](), dict[str, str]()
        for sid, arch, kind, data in rows:
            if sid not in by_id:
                by_id[sid], arch_of[sid] = (sid, kind, data), arch
        return {sid: (arch_of[sid], sub_obj) for sid, sub_obj in self.decode_rows(list(by_id.values()), _op="archived_citations").items()}

    def open_subjects(self, kinds_filter: Sequence[str] = ()) -> dict[str, Subject]:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        tail = f" and kind in ({','.join('?' * len(kinds_filter))})" if kinds_filter else ""
        q = f"select id, kind, data from subjects where {on}json_valid(data) and json_extract(data, '$.wait') is not null{tail} order by rowid"
        if sub is not None:
            rows = _indexed(self.db, "subjects_open", q, (*d, *kinds_filter)).fetchall()
            diag.add_sub("open_subjects", sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=1, sub=sub)
            return self.decode_rows(rows, _op="open_subjects")
        return self.decode_rows(_indexed(self.db, "subjects_open", q, (*d, *kinds_filter)))

    def by_kind(self, *kinds_filter: str) -> dict[str, Subject]:
        if not kinds_filter:
            return {}
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        q = f"select id, kind, data from subjects where {on}kind in ({','.join('?' * len(kinds_filter))}) order by rowid"
        if sub is not None:
            op = f"by_kind:{','.join(kinds_filter)}"
            rows = self.db.execute(q, (*d, *kinds_filter)).fetchall()
            diag.add_sub(op, sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=1, sub=sub)
            return self.decode_rows(rows, _op=op)
        return self.decode_rows(self.db.execute(q, (*d, *kinds_filter)))

    def by_field(self, field: str, values: Iterable[str], kinds_filter: Sequence[str] = ()) -> dict[str, Subject]:
        on, d = self._on
        vals, rows = list(dict.fromkeys(v for v in values if v)), list[tuple[str, str, str]]()
        if not vals:
            return {}
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        spec = _FIELD_IDX.get((field, tuple(kinds_filter)))
        idx = spec[0] if spec else "subjects_about" if field == "about" else None
        kf = spec[1] if spec else (f" and kind in ({','.join('?' * len(kinds_filter))})" if kinds_filter else "")
        kp = () if spec else tuple(kinds_filter)
        nn = f" and json_extract(data, '$.{field}') is not null" if field != "source" else ""
        qn = 0
        for off in range(0, len(vals), 400):
            chunk = vals[off : off + 400]
            q = f"select id, kind, data from subjects where {on}json_valid(data){nn} and json_extract(data, '$.{field}') in ({','.join('?' * len(chunk))}){kf} order by rowid"
            rows.extend(_indexed(self.db, idx, q, (*d, *chunk, *kp)) if idx else self.db.execute(q, (*d, *chunk, *kp)))
            qn += 1
        if sub is not None:
            op = f"by_field:{field}"
            diag.add_sub(op, sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=qn, sub=sub)
            return self.decode_rows(rows, _op=op)
        return self.decode_rows(rows)

    def has_open_ask(self) -> bool:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        q = f"select 1 from subjects where {on}kind = 'Ask' and json_valid(data) and json_extract(data, '$.wait') is not null and coalesce(json_extract(data, '$.deleted'), 0) = 0 limit 1"
        got = _indexed(self.db, "subjects_open", q, d).fetchone() is not None
        if sub is not None:
            diag.add_sub("has_open_ask", sql_ms=(time.monotonic_ns() - t0) / 1e6, rows=int(got), queries=1, sub=sub)
        return got

    def _task_agg(self) -> tuple[int, int, int, int, int, int] | None:
        _, d = self._on
        if not d:
            return None
        try:
            got = self.db.execute(
                "select a.working, a.stopped, a.done, a.failed, a.proven, a.remaining "
                "from task_agg a join state s on s.drive = a.drive and s.key = 'seq' "
                "where a.drive = ? and a.seq = cast(s.value as integer)",
                d,
            ).fetchone()
        except sqlite3.OperationalError:
            return None
        return (int(got[0]), int(got[1]), int(got[2]), int(got[3]), int(got[4]), int(got[5])) if got is not None else None

    def _min_bucket_rowid(self, drive: str, key: str) -> int | None:
        got = self.db.execute(
            f"select rowid from subjects indexed by subjects_task_bucket "
            f"where drive = ? and kind = 'Task' and json_valid(data) and ({TASK_BUCKET_EXPR}) = ? "
            "order by rowid asc limit 1",
            (drive, key),
        ).fetchone()
        return int(got[0]) if got is not None else None

    def _task_counts_scan(self) -> dict[str, int]:
        on, d = self._on
        same, t_on = ("a.drive = t.drive and ", "t.drive = ? and ") if d else ("", "")
        q1 = (
            "select coalesce(json_type(data, '$.wait'), 'null'), data ->> '$.outcome', count(*), min(rowid) "
            f"from subjects where {on}kind = 'Task' and json_valid(data) group by 1, 2"
        )
        buckets: dict[str, tuple[int, int]] = {}
        check_outcomes: list[str | None] = []

        def add(b: str, n: int, r: int) -> None:
            buckets[b] = (buckets[b][0] + n, min(buckets[b][1], r)) if b in buckets else (n, r)

        for wt, out, n, r in _indexed(self.db, "subjects_task_state", q1, d):
            if wt != "null":
                add("working", int(n), int(r))
            elif out == "due":
                continue
            elif out == "stopped":
                add("stopped", int(n), int(r))
            elif out in ("ok", "handoff", "forwarded", "answered"):
                add("done", int(n), int(r))
            elif out == "held":
                add("failed", int(n), int(r))
            else:
                check_outcomes.append(out)
        if check_outcomes:
            non_null = [o for o in check_outcomes if o is not None]
            parts = (["(t.data ->> '$.outcome') is null"] if None in check_outcomes else []) + (
                [f"(t.data ->> '$.outcome') in ({','.join('?' * len(non_null))})"] if non_null else []
            )
            q2 = (
                "select case when exists ("
                f"select 1 from subjects a where {same}a.id = (t.data ->> '$.ask') "
                "and a.kind = 'Ask' and json_valid(a.data) and json_extract(a.data, '$.wait') is null"
                ") then 'stopped' else 'failed' end, count(*), min(t.rowid) "
                f"from subjects t where {t_on}t.kind = 'Task' and json_valid(t.data) "
                f"and coalesce(json_type(t.data, '$.wait'), 'null') = 'null' and ({' or '.join(parts)}) group by 1"
            )
            for b, n, r in self.db.execute(q2, (*d, *non_null)):
                add(b, int(n), int(r))
        return {b: n for b, (n, _) in sorted(buckets.items(), key=lambda kv: kv[1][1])}

    def task_counts(self) -> dict[str, int]:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        out: dict[str, int] | None = None
        if (agg := self._task_agg()) is not None:
            drive = self._on[1][0]
            present = [(b, n) for b, n in zip(("working", "stopped", "done", "failed"), agg[:4], strict=True) if n > 0]
            if len(present) <= 1:
                out = dict(present)
            else:
                try:
                    order: list[tuple[int, str, int]] = []
                    for b, n in present:
                        cands: list[int] = []
                        if (r := self._min_bucket_rowid(drive, "held" if b == "failed" else b)) is not None:
                            cands.append(r)
                        if b in ("stopped", "failed") and (
                            r2 := self.db.execute(
                                "select min_rowid from task_ask indexed by task_ask_min "
                                "where drive = ? and ask_closed = ? order by min_rowid asc limit 1",
                                (drive, 1 if b == "stopped" else 0),
                            ).fetchone()
                        ) is not None:
                            cands.append(int(r2[0]))
                        if not cands:
                            out = self._task_counts_scan()
                            break
                        order.append((min(cands), b, n))
                    if out is None:
                        order.sort()
                        out = {b: n for _, b, n in order}
                except sqlite3.OperationalError:
                    pass
        if out is None:
            out = self._task_counts_scan()
        if sub is not None:
            diag.add_sub("task_counts", sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=1, sub=sub)
        return out

    def _spend_finished_scan(self, start: float, end: float) -> Decimal:
        on, d = self._on
        q = (
            f"select json_extract(data, '$.dollars') from subjects where {on}kind = 'Run' and json_valid(data) "
            "and json_extract(data, '$.finished') is not null "
            "and json_extract(data, '$.finished') >= ? and json_extract(data, '$.finished') < ? "
            "and json_extract(data, '$.wait') is null and json_extract(data, '$.held') is null "
            "and json_extract(data, '$.dollars') > 0"
        )
        rows = _indexed(self.db, "subjects_run_finished", q, (*d, start, end))
        return _dec_sum(_pos_dec(v) for (v,) in rows)

    def spend_finished(self, start: float, end: float) -> Decimal:
        if not (math.isfinite(start) and math.isfinite(end)) or start >= end:
            return Decimal("0")
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        _, d = self._on
        out: Decimal | None = None
        if d:
            b0, b1 = math.floor(start) // SPEND_BUCKET, math.floor(end) // SPEND_BUCKET
            if start == b0 * SPEND_BUCKET and end == b1 * SPEND_BUCKET and self._spend_agg() is not None:
                rows = self.db.execute(
                    "select total from spend_bucket where drive = ? and bucket >= ? and bucket < ?",
                    (d[0], b0, b1),
                ).fetchall()
                out = _dec_sum(Decimal(v) for (v,) in rows)
        if out is None:
            out = self._spend_finished_scan(start, end)
        if sub is not None:
            diag.add_sub("spend_finished", sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=1, sub=sub)
        return out

    def _drive_progress_scan(self) -> dict[str, int] | None:
        on, d = self._on
        wq = (
            f"select id, json_extract(data, '$.ask'), json_extract(data, '$.needs.criteria') "
            f"from subjects where {on}kind = 'Task' and json_valid(data) "
            "and json_extract(data, '$.needs.node') = 'work' "
            "and not coalesce(json_extract(data, '$.needs.dropped'), 0) "
            "and json_extract(data, '$.needs.criteria') is not null"
        )
        works = _indexed(self.db, "subjects_work", wq, d).fetchall()
        if not works:
            return None
        pq = (
            f"select json_extract(data, '$.ask'), json_extract(data, '$.needs.work'), "
            f"json_extract(data, '$.needs.node'), json_extract(data, '$.needs.check_id') "
            f"from subjects where {on}kind = 'Task' and json_valid(data) "
            "and json_extract(data, '$.outcome') = 'ok' "
            "and json_extract(data, '$.needs.node') in ('check', 'review')"
        )
        passed = set(self.db.execute(pq, d))
        proven = remaining = 0
        for tid, ask_id, raw_c in works:
            if not isinstance(raw_c, str):
                continue
            for c in dec(json.loads(raw_c)) or ():
                proof = (ask_id, tid, "check", c["check"]) if "check" in c else (ask_id, tid, "review", None)
                if proof in passed:
                    proven += 1
                else:
                    remaining += 1
        return {"proven": proven, "remaining": remaining} if proven or remaining else None

    def drive_progress(self) -> dict[str, int] | None:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        if (agg := self._task_agg()) is not None:
            out = {"proven": agg[4], "remaining": agg[5]} if agg[4] or agg[5] else None
        else:
            out = self._drive_progress_scan()
        if sub is not None:
            diag.add_sub("drive_progress", sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=1, sub=sub)
        return out

    def read_runs(self, ids: Iterable[str]) -> dict[str, Subject]:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        need, rows, qn = list(dict.fromkeys(i for i in ids if i)), list[tuple[str, str, str]](), 0
        for off in range(0, len(need), 400):
            chunk = need[off : off + 400]
            q = f"select id, kind, data from subjects where {on}id in ({','.join('?' * len(chunk))}) and +kind = 'Run' and json_valid(data) and coalesce(json_extract(data, '$.read'), 0) > 0"
            rows.extend(self.db.execute(q, (*d, *chunk)))
            qn += 1
        if sub is not None:
            diag.add_sub("read_runs", sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=qn, sub=sub)
            return self.decode_rows(rows, _op="read_runs")
        return self.decode_rows(rows)

    def past_decisions(self, limit: int) -> list[Decision]:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        q = (
            f"select id, data from subjects where {on}kind in ('Decision', 'Raise') and json_valid(data) "
            "and json_extract(data, '$.wait') is null and json_extract(data, '$.answer') is not null "
            "order by coalesce(json_extract(data, '$.answered_at'), 0.0) desc, "
            "coalesce(json_extract(data, '$.answer_seq'), 0) desc, id desc limit ?"
        )
        raw_rows = _indexed(self.db, "subjects_dec_answered", q, (*d, limit)).fetchall()
        t1 = time.monotonic_ns() if sub is not None else 0
        out: list[Decision] = []
        for sid, raw_s in raw_rows:
            raw = json.loads(raw_s)
            picked = raw.get("picked")
            out.append(
                Decision(
                    id=sid, wait=None, title=raw.get("title"), ask=raw.get("ask"), lane=raw.get("lane", ""),
                    doc=raw.get("doc") or {}, answer=raw.get("answer"), answer_seq=raw.get("answer_seq"),
                    answered_at=raw.get("answered_at"), picked=tuple(dec(picked)) if picked else (), run=raw.get("run"),
                )
            )
        if sub is not None:
            t2 = time.monotonic_ns()
            diag.add_sub("past_decisions", sql_ms=(t1 - t0) / 1e6, decode_ms=(t2 - t1) / 1e6, row_ms=(t2 - t1) / 1e6, rows=len(raw_rows), queries=1, sub=sub)
        return out

    def answered_approvals(self) -> dict[str, Subject]:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        q = (
            f"select id, kind, data from subjects where {on}kind = 'Approval' and json_valid(data) "
            "and json_extract(data, '$.wait') is null and json_extract(data, '$.answer') is not null order by rowid"
        )
        if sub is not None:
            rows = _indexed(self.db, "subjects_kind", q, d).fetchall()
            diag.add_sub("answered_approvals", sql_ms=(time.monotonic_ns() - t0) / 1e6, queries=1, sub=sub)
            return self.decode_rows(rows, _op="answered_approvals")
        return self.decode_rows(_indexed(self.db, "subjects_kind", q, d))

    def has_finished_runs(self) -> bool:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        q = (
            f"select 1 from subjects where {on}kind = 'Run' and json_valid(data)"
            " and json_extract(data, '$.finished') is not null and json_extract(data, '$.wait') is null"
            " and coalesce(json_extract(data, '$.role'), '') != 'judge' limit 1"
        )
        got = _indexed(self.db, "subjects_run_finished", q, d).fetchone() is not None
        if sub is not None:
            diag.add_sub("has_finished_runs", sql_ms=(time.monotonic_ns() - t0) / 1e6, rows=int(got), queries=1, sub=sub)
        return got

    def finished_runs_page(self, limit: int, before: tuple[float, str] | None = None) -> list[Run]:
        on, d = self._on
        cond = " and json_extract(data, '$.finished') <= ? and (json_extract(data, '$.finished') < ? or id < ?)" if before is not None else ""
        params: tuple[Any, ...] = (*d, before[0], before[0], before[1], limit) if before is not None else (*d, limit)
        q = (
            f"select id, kind, data from subjects where {on}kind = 'Run' and json_valid(data)"
            " and json_extract(data, '$.finished') is not null and json_extract(data, '$.wait') is null"
            f" and coalesce(json_extract(data, '$.role'), '') != 'judge'{cond}"
            " order by json_extract(data, '$.finished') desc, id desc limit ?"
        )
        rows = _indexed(self.db, "subjects_run_finished", q, params).fetchall()
        decoded = self.decode_rows(rows)
        return [s for sid, _, _ in rows if isinstance(s := decoded.get(sid), Run)]

    def changes_by_num(self, pairs: Iterable[tuple[str, int]]) -> dict[str, Subject]:
        on, d = self._on
        rows: list[tuple[str, str, str]] = []
        q = f"select id, kind, data from subjects where {on}kind = 'Change' and json_valid(data) and json_extract(data, '$.repo') = ? and json_extract(data, '$.number') = ? order by rowid"
        for repo, num in dict.fromkeys(pairs):
            rows.extend(self.db.execute(q, (*d, repo, num)))
        return self.decode_rows(rows)

    def prioritized_asks(self) -> dict[str, Subject]:
        on, d = self._on
        q = f"select id, kind, data from subjects where {on}kind = 'Ask' and json_valid(data) and json_extract(data, '$.priorities.\"~t\"[0]') is not null order by rowid"
        return self.decode_rows(_indexed(self.db, "subjects_ask_prio", q, d))

    def has_non_meta_ref(self, ask_id: str) -> dict[str, Subject]:
        on, d = self._on
        for field in ("ask", "about"):
            q = f"select id, kind, data from subjects where {on}json_valid(data) and json_extract(data, '$.{field}') is not null and json_extract(data, '$.{field}') = ? and kind not in ('Ask', 'Run', 'Defect') limit 1"
            if hit := self.db.execute(q, (*d, ask_id)).fetchone():
                return self.decode_rows((hit,))
        return {}

    def lane_name_asks(self, lane_ids: Iterable[str]) -> dict[str, Subject]:
        on, d = self._on
        rows: list[tuple[str, str, str]] = []
        q1 = f"select id, kind, data from subjects where {on}json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Ask' order by rowid limit 5"
        q2 = f"select id, kind, data from subjects where {on}json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Ask' and json_extract(data, '$.project') is not null limit 1"
        for lid in dict.fromkeys(lane_ids):
            rows.extend(self.db.execute(q1, (*d, lid)))
            rows.extend(_indexed(self.db, "subjects_ask_project", q2, (*d, lid)))
        return self.decode_rows(rows)

    def mail_asks(self) -> dict[str, Subject]:
        on, d = self._on
        return self.decode_rows(self.db.execute(f"select id, kind, data from subjects where {on}kind = 'Ask' and json_valid(data) and json_extract(data, '$.mail') is not null", d))

    def owner_run_ids(self, lane: str) -> list[str]:
        on, d = self._on
        return [rid for (rid,) in self.db.execute(f"select id from subjects where {on}json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind = 'Run' and json_extract(data, '$.role') = 'owner' and json_extract(data, '$.held') is null", (*d, lane))]

    def events(self, seqs: Sequence[int] | None = None, *, after: int = 0) -> list[Event]:
        on, d = self._on
        cond = f"seq in ({', '.join('?' * len(seqs))})" if seqs is not None else "seq > ?" if after else "1"
        params: Sequence[Any] = (*d, *(seqs if seqs is not None else (after,) if after else ()))
        return _events(self.db.execute(f"select seq, at, kind, subject, data from events where {on}{cond} order by seq", params))

    def page(
        self, where: str, after: int, before: int, limit: int, params: Sequence[str] = (), *, index: str = ""
    ) -> list[Event]:
        sub = diag.current_subspan() if diag.ENABLED else None
        t0 = time.monotonic_ns() if sub is not None else 0
        on, d = self._on
        source = f"events indexed by {index}" if index and not d else "events"
        query = f"select seq, at, kind, subject, data from {source} where {on}seq > ? and seq < ? and ({where})"
        rows = self.db.execute(f"{query} order by seq desc limit ?", (*d, after, before, *params, limit)).fetchall()
        t1 = time.monotonic_ns() if sub is not None else 0
        evs = _events(reversed(rows))
        if sub is not None:
            t2 = time.monotonic_ns()
            diag.add_sub("events_page", sql_ms=(t1 - t0) / 1e6, decode_ms=(t2 - t1) / 1e6, rows=len(rows), queries=1, sub=sub)
        return evs

    def search(
        self, drive: str, text: str, where: str, after: int, before: int, limit: int, params: Sequence[str] = ()
    ) -> list[Event]:
        _, d = self._on
        dr = d[0] if d else drive
        ev_drive = "events.drive = ? and " if d else ""
        query = "select seq, at, kind, subject, events.data from search cross join events on seq = search.rowid where"
        query += f" search match ? and {ev_drive}search.rowid > ? and search.rowid < ? and ({where}) order by search.rowid desc"
        match = f'drive : "\x1f{dr.replace('"', '""')}\x1f" AND data : "{text.replace('"', '""')}"'
        return _events(reversed(self.db.execute(f"{query} limit ?", (match, *d, after, before, *params, limit)).fetchall()))

    def _sync_refs(
        self, drive: str, bsub: Mapping[str, Subject], asub: Mapping[str, Subject], ids: Sequence[str], full: bool
    ) -> None:
        if full:
            if rows := [(drive, s.id, k, t) for s in asub.values() for k, t in ref_targets(s)]:
                self.db.executemany("insert or ignore into refs values(?,?,?,?)", rows)
            return
        drop, add = [], []
        for i in ids:
            old, new = bsub.get(i), asub.get(i)
            if live_post(old) and live_post(new) and old.doc is new.doc and old.about == new.about:
                continue
            if (was := ref_targets(old)) != (now := ref_targets(new)):
                drop.extend((drive, i, k, t) for k, t in was - now)
                add.extend((drive, i, k, t) for k, t in now - was)
        if drop:
            self.db.executemany("delete from refs where drive = ? and subject = ? and kind = ? and target = ?", drop)
        if add:
            self.db.executemany("insert or ignore into refs values(?,?,?,?)", add)

    def _route_refs(self, drive: str, seq: int, before: State, after: State) -> tuple[str, ...]:
        moved, hits = ref_changes(before, after)
        if not (moved or hits):
            return ()
        wanted: dict[tuple[str, str], dict[str, bool]] = {}
        for kind, targets in (("m", moved), ("h", hits)):
            if not targets:
                continue
            sql = f"select distinct drive, target from refs where kind = ? and target in ({', '.join('?' * len(targets))}) and drive != ?"
            for dr, target in self.db.execute(sql, (kind, *sorted(targets), drive)):
                wanted.setdefault((dr, target), {})["moved" if kind == "m" else "hit"] = True
        if not wanted:
            return ()
        rows = [(dr, "ref.changed", t, json.dumps(f), f"ref:{seq}:{t}") for (dr, t), f in sorted(wanted.items())]
        self.db.executemany("insert or ignore into inbox (drive, kind, subject, data, frame) values (?, ?, ?, ?, ?)", rows)
        return tuple(dict.fromkeys(dr for dr, _ in sorted(wanted)))

    def _diff(
        self, before: State, after: State, sent: Sent, full: bool = False, refresh: Mapping[str, Mapping[str, str]] | None = None
    ) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]], Sequence[str], list[tuple[Any, ...]]]:
        _, d = self._on
        upserts, gone, ids = list[tuple[Any, ...]](), list[tuple[Any, ...]](), ()
        if full or after.subjects is not before.subjects:
            asub, ids = after.subjects, () if full else after.changed(before)
            changed = list(asub.values()) if full else [s for i in ids if (s := asub.get(i)) is not None]
            upserts = [(*d, *row(s)) for s in changed]
            gone = [(*d, i) for i in ids if i not in asub]
        meta_rows = [("seq", json.dumps(after.seq))]
        if full or refresh is not None or not before.seq:
            meta_rows.append(("schema", json.dumps(schema() if refresh is None else refresh, sort_keys=True)))
        meta_rows += [("defects", json.dumps(dict(after.defects)))] if full or after.defects is not before.defects else []
        meta_rows += [(f"sent:{about}", json.dumps(enc(pair))) for about, pair in sent.items()]
        return upserts, gone, ids, [(*d, k, v) for k, v in meta_rows]

    def _sync_task_agg(
        self, drive: str, before: State, after: State, ids: Sequence[str], full: bool
    ) -> None:
        if full or not before.subjects:
            _rebuild_task_agg(self.db, drive, after.seq)
            return
        cur = self.db.execute(
            "select seq, working, stopped, done, failed, proven, remaining from task_agg where drive = ?",
            (drive,),
        ).fetchone()
        if cur is None or int(cur[0]) != before.seq:
            _rebuild_task_agg(self.db, drive, after.seq)
            return
        if after.subjects is before.subjects:
            if after.seq != int(cur[0]):
                self.db.execute("update task_agg set seq = ? where drive = ?", (after.seq, drive))
            return
        bsub, asub = before.subjects, after.subjects
        counts = {"working": int(cur[1]), "stopped": int(cur[2]), "done": int(cur[3]), "failed": int(cur[4])}
        proven, remaining, dirty = int(cur[5]), int(cur[6]), False
        for i in ids:
            old, new = bsub.get(i), asub.get(i)
            oc, nc = int(isinstance(old, Ask) and not old.open), int(isinstance(new, Ask) and not new.open)
            if oc != nc and (
                row_a := self.db.execute("select cnt, ask_closed from task_ask where drive = ? and ask = ?", (drive, i)).fetchone()
            ) is not None and int(row_a[1]) != nc:
                cnt = int(row_a[0])
                self.db.execute("update task_ask set ask_closed = ? where drive = ? and ask = ?", (nc, drive, i))
                counts["stopped"] += cnt if nc else -cnt
                counts["failed"] += -cnt if nc else cnt
                dirty = True
        ask_deltas, prog_deltas = dict[str, int](), dict[tuple[str, str, str, str], list[int]]()
        for i in ids:
            old, new = bsub.get(i), asub.get(i)
            if not (isinstance(old, Task) or isinstance(new, Task)):
                continue
            ob = _base_bucket(old.open, old.outcome) if isinstance(old, Task) else None
            nb = _base_bucket(new.open, new.outcome) if isinstance(new, Task) else None
            oa = (old.ask if isinstance(old.ask, str) else "") if ob == "ask" and isinstance(old, Task) else None
            na = (new.ask if isinstance(new.ask, str) else "") if nb == "ask" and isinstance(new, Task) else None
            if ob != nb or oa != na:
                dirty = True
                if ob == "ask" and oa is not None:
                    ask_deltas[oa] = ask_deltas.get(oa, 0) - 1
                elif ob is not None:
                    counts[ob] -= 1
                if nb == "ask" and na is not None:
                    ask_deltas[na] = ask_deltas.get(na, 0) + 1
                elif nb is not None:
                    counts[nb] += 1
            od, op = _progress_parts(old.id, old.ask, old.outcome, old.needs) if isinstance(old, Task) else ({}, None)
            nd, np = _progress_parts(new.id, new.ask, new.outcome, new.needs) if isinstance(new, Task) else ({}, None)
            if od != nd or op != np:
                for k, v in od.items():
                    prog_deltas.setdefault(k, [0, 0])[0] -= v
                for k, v in nd.items():
                    prog_deltas.setdefault(k, [0, 0])[0] += v
                if op is not None:
                    prog_deltas.setdefault(op, [0, 0])[1] -= 1
                if np is not None:
                    prog_deltas.setdefault(np, [0, 0])[1] += 1
        for ask_id, delta in ask_deltas.items():
            row_a = self.db.execute("select cnt, ask_closed from task_ask where drive = ? and ask = ?", (drive, ask_id)).fetchone()
            old_cnt = int(row_a[0]) if row_a is not None else 0
            closed = int(row_a[1]) if row_a is not None else int(isinstance(a := asub.get(ask_id), Ask) and not a.open)
            counts["stopped" if closed else "failed"] += delta
            if (new_cnt := old_cnt + delta) <= 0:
                self.db.execute("delete from task_ask where drive = ? and ask = ?", (drive, ask_id))
            else:
                mr = self._min_bucket_rowid(drive, f"ask:{ask_id}") or 0
                self.db.execute(
                    "insert into task_ask values(?,?,?,?,?) on conflict(drive, ask) do update set "
                    "cnt=excluded.cnt, ask_closed=excluded.ask_closed, min_rowid=excluded.min_rowid",
                    (drive, ask_id, new_cnt, closed, mr),
                )
        for k, (dd, dp) in prog_deltas.items():
            if dd == 0 and dp == 0:
                continue
            dirty = True
            row_p = self.db.execute(
                "select demand, passed from task_progress where drive = ? and ask = ? and work = ? and node = ? and check_id = ?",
                (drive, *k),
            ).fetchone()
            d0, p0 = (int(row_p[0]), int(row_p[1])) if row_p is not None else (0, 0)
            d1, p1 = d0 + dd, p0 + dp
            proven += (d1 if p1 > 0 else 0) - (d0 if p0 > 0 else 0)
            remaining += (d1 if p1 == 0 else 0) - (d0 if p0 == 0 else 0)
            if d1 <= 0 and p1 <= 0:
                self.db.execute(
                    "delete from task_progress where drive = ? and ask = ? and work = ? and node = ? and check_id = ?",
                    (drive, *k),
                )
            else:
                self.db.execute(
                    "insert into task_progress values(?,?,?,?,?,?,?) on conflict(drive, ask, work, node, check_id) "
                    "do update set demand=excluded.demand, passed=excluded.passed",
                    (drive, *k, d1, p1),
                )
        if dirty:
            self.db.execute(
                "update task_agg set seq=?, working=?, stopped=?, done=?, failed=?, proven=?, remaining=? where drive=?",
                (after.seq, counts["working"], counts["stopped"], counts["done"], counts["failed"], proven, remaining, drive),
            )
        elif after.seq != int(cur[0]):
            self.db.execute("update task_agg set seq = ? where drive = ?", (after.seq, drive))

    def _spend_sync_base(
        self, drive: str, before: State, after: State, ids: Sequence[str], full: bool
    ) -> tuple[int, Decimal, list[str], dict[str, tuple[Decimal, tuple[int, Decimal] | None]]] | None:
        if full or not before.subjects:
            return None
        cur = self.db.execute(
            "select a.seq, a.all_time "
            "from spend_agg a join state s on s.drive = a.drive and s.key = 'seq' "
            "where a.drive = ? and a.seq = cast(s.value as integer)",
            (drive,),
        ).fetchone()
        if cur is None:
            return None
        bsub, asub = before.subjects, after.subjects
        run_ids = [i for i in ids if isinstance(bsub.get(i), Run) or isinstance(asub.get(i), Run)]
        prev: dict[str, tuple[Decimal, tuple[int, Decimal] | None]] = {}
        for off in range(0, len(run_ids), 400):
            chunk = run_ids[off : off + 400]
            q = f"select id, kind, data from subjects where drive = ? and id in ({','.join('?' * len(chunk))})"
            for sid, kind, raw_s in self.db.execute(q, (drive, *chunk)):
                prev[sid] = _spend_parts_raw(kind, raw_s)
        return int(cur[0]), Decimal(cur[1]), run_ids, prev

    def _sync_spend_agg(
        self,
        drive: str,
        after: State,
        base: tuple[int, Decimal, list[str], dict[str, tuple[Decimal, tuple[int, Decimal] | None]]] | None,
    ) -> None:
        if base is None:
            _rebuild_spend_agg(self.db, drive, after.seq)
            return
        agg_seq, all_time, run_ids, prev = base
        if not run_ids:
            if after.seq != agg_seq:
                self.db.execute("update spend_agg set seq = ? where drive = ?", (after.seq, drive))
            return
        asub = after.subjects
        all_deltas: list[Decimal] = []
        bkt_d: dict[int, list[Decimal]] = {}
        for i in run_ids:
            old_usd, old_bkt = prev.get(i, (Decimal("0"), None))
            new_usd, new_bkt = _spend_parts_sub(asub.get(i))
            if old_usd != new_usd:
                all_deltas.extend((new_usd, -old_usd))
            if old_bkt != new_bkt:
                if old_bkt is not None:
                    bkt_d.setdefault(old_bkt[0], []).append(-old_bkt[1])
                if new_bkt is not None:
                    bkt_d.setdefault(new_bkt[0], []).append(new_bkt[1])
        all_delta = _dec_sum(all_deltas) if all_deltas else Decimal("0")
        for b, ds in bkt_d.items():
            if not (delta := _dec_sum(ds)):
                continue
            row_b = self.db.execute("select total from spend_bucket where drive = ? and bucket = ?", (drive, b)).fetchone()
            nxt = _dec_sum((Decimal(row_b[0]) if row_b is not None else Decimal("0"), delta))
            if nxt == 0:
                self.db.execute("delete from spend_bucket where drive = ? and bucket = ?", (drive, b))
            else:
                self.db.execute(
                    "insert into spend_bucket values(?,?,?) on conflict(drive, bucket) do update set total=excluded.total",
                    (drive, b, str(nxt)),
                )
        if all_delta or after.seq != agg_seq:
            tot = _dec_sum((all_time, all_delta))
            self.db.execute(
                "update spend_agg set seq = ?, all_time = ? where drive = ?",
                (after.seq, "0" if tot == 0 else str(tot), drive),
            )

    def foreign_subject(self, before: State, after: State) -> str | None:
        if not (d := self._on[1]) or after.subjects is before.subjects:
            return None
        asub = after.subjects
        ids = [i for i in after.changed(before) if (s := asub.get(i)) and type(s).__name__ not in SHARED_KINDS]
        for off in range(0, len(ids), 400):
            chunk = ids[off : off + 400]
            q = f"select id from subjects where drive != ? and id in ({','.join('?' * len(chunk))}) limit 1"
            if (hit := self.db.execute(q, (d[0], *chunk)).fetchone()) is not None:
                return str(hit[0])
        return None

    def persist(
        self, before: State, after: State, sent: Sent, *, full: bool = False, refresh: Mapping[str, Mapping[str, str]] | None = None
    ) -> None:
        on, d = self._on
        track = diag.ENABLED and diag.current_span() is not None
        t0 = time.monotonic_ns() if track else 0
        upserts, gone, ids, meta_rows = self._diff(before, after, sent, full, refresh)
        t1 = time.monotonic_ns() if track else 0
        spend_base = self._spend_sync_base(d[0], before, after, ids, full) if d else None
        t2 = time.monotonic_ns() if track else 0
        if full:
            self.db.execute(f"delete from subjects where {on}1", d)
            self.db.execute(f"delete from state where {on}key like 'sent:%'", d)
            if d:
                self.db.execute("delete from refs where drive = ?", d)
        if upserts:
            self.db.executemany(DRIVE_SUB if d else UPSERT_SUB, upserts)
        if gone:
            self.db.executemany(f"delete from subjects where {on}id = ?", gone)
        t3 = time.monotonic_ns() if track else 0
        if d and (full or after.subjects is not before.subjects):
            self._sync_refs(d[0], before.subjects, after.subjects, ids, full)
        t4 = time.monotonic_ns() if track else 0
        if d:
            self._sync_task_agg(d[0], before, after, ids, full)
            t5 = time.monotonic_ns() if track else 0
            self._sync_spend_agg(d[0], after, spend_base)
            t6 = time.monotonic_ns() if track else 0
        else:
            t5 = t6 = t4
        self.db.executemany(DRIVE_META if d else UPSERT_META, meta_rows)
        if track:
            t7 = time.monotonic_ns()
            diag.add_phase("persist_diff_ms", (t1 - t0) / 1e6)
            diag.add_phase("persist_spend_base_ms", (t2 - t1) / 1e6)
            diag.add_phase("persist_subjects_sql_ms", (t3 - t2) / 1e6)
            diag.add_phase("persist_refs_ms", (t4 - t3) / 1e6)
            diag.add_phase("persist_task_agg_ms", (t5 - t4) / 1e6)
            diag.add_phase("persist_spend_agg_ms", (t6 - t5) / 1e6)
            diag.add_phase("persist_meta_sql_ms", (t7 - t6) / 1e6)
            diag.add_count("persist_upserts", len(upserts))
            diag.add_count("persist_gone", len(gone))

    def replay(self, *, rebuild: bool = False) -> State:
        loaded, saved, cur, moved = (None, {}, {}, {}) if rebuild else load_state(self.db)
        if loaded is not None:
            self.sent()
        state, began, last = (base := State() if loaded is None else loaded), {}, None
        for last in self.events(after=base.seq):
            try:
                state, effects = reduce(state, last)
            except Exception as e:
                if loaded is None:
                    raise
                raise StateError(f"saved state failed folding event seq {last.seq} ({last.kind}): {e}") from e
            began |= owned(state, effects)
        if loaded is None and last is not None:
            state = unfired(state, last.at - 60.0)
        cand = {k: saved.get(k, {}) | cur.get(k, {}) for k in saved | cur} if loaded is not None else None
        merged = cand if cand is not None and cand != saved else None
        if rebuild or (loaded is None and state.seq) or state.seq > base.seq or merged is not None:
            with self._tx():
                self.persist(base, state, projected(began) if began else {}, full=loaded is None, refresh=merged)
                if moved:
                    rows = [row(s) for s in state.subjects.values() if type(s).__name__ in moved]
                    self.db.executemany(UPSERT_SUB, rows)
        return state

    def sent(self) -> Sent:
        t0 = time.monotonic_ns() if diag.ENABLED else 0
        on, d = self._on
        out = baselines(self.db.execute(f"select key, value from state where {on}key like 'sent:%' order by rowid", d))
        if diag.ENABLED:
            diag.add_phase("sent_ms", (time.monotonic_ns() - t0) / 1e6)
        return out

    def answer_request(self, request_id: str) -> tuple[int, str, dict[str, Any]] | None:
        t0 = time.monotonic_ns() if diag.ENABLED else 0
        on, d = self._on
        q = f"select seq, subject, data from events where {on}kind = 'decision.answered' and json_extract(data, '$.request_id') = ? order by seq limit 1"
        row = self.db.execute(q, (*d, request_id)).fetchone()
        if diag.ENABLED:
            diag.add_phase("answer_req_sql_ms", (time.monotonic_ns() - t0) / 1e6)
        return (row[0], row[1], json.loads(row[2])) if row else None

    def receipt(self, prefix: str, request_id: str) -> dict[str, Any] | None:
        on, d = self._on
        found = self.db.execute(f"select value from state where {on}key = ?", (*d, f"{prefix}:{request_id}")).fetchone()
        return json.loads(found[0]) if found else None

    def receipts(self, prefix: str) -> list[dict[str, Any]]:
        on, d = self._on
        rows = self.db.execute(f"select value from state where {on}key >= ? and key < ?", (*d, f"{prefix}:", f"{prefix};")).fetchall()
        return [json.loads(r[0]) for r in rows]

    def enqueue(self, kind: str, subject: str, data: Mapping[str, Any]) -> None:
        _, d = self._on
        cols, qs = ("drive, ", "?, ") if d else ("", "")
        with self._tx():
            sql = f"insert or ignore into inbox ({cols}kind, subject, data, frame) values ({qs}?, ?, ?, ?)"
            self.db.execute(sql, (*d, kind, subject, json.dumps(data), data.get("frame")))

    def receive(self, frame: str, rows: Sequence[Row]) -> None:
        if not rows:
            return
        with self._tx():
            if self.db.execute("insert or ignore into heard values (?)", (frame,)).rowcount:
                self.db.executemany(INBOX_INS, [(k, s, json.dumps(d)) for k, s, d in rows])

    def replace_queued(self, row_id: int, rows: Sequence[Row] = ()) -> None:
        on, d = self._on
        cols, qs = ("drive, ", "?, ") if d else ("", "")
        with self._tx():
            self.db.execute(f"delete from inbox where {on}id = ?", (*d, row_id))
            self.db.executemany(
                f"insert into inbox ({cols}kind, subject, data) values ({qs}?, ?, ?)",
                [(*d, k, s, json.dumps(data)) for k, s, data in rows],
            )

    def queued(self, *, limit: int | None = None, skip: str = "") -> list[tuple[int, str, str, dict[str, Any]]]:
        on, d = self._on
        cond = f"{on}{'kind != ?' if skip else '1'}"
        params = (*d, skip) if skip else d
        sql = f"select id, kind, subject, data from inbox where {cond} order by id{f' limit {limit}' if limit else ''}"
        return [(id, kind, subject, json.loads(data)) for id, kind, subject, data in self.db.execute(sql, params)]

    def next_seq(self, seq: int) -> int:
        return max(seq, int(self.db.execute("select coalesce(max(seq), 0) from events").fetchone()[0])) + 1

    def _append_rows(
        self, state: State, at: float, rows: Sequence[Row], *, done: str | None = None, queued: int | None = None,
        build: Callable[[int], Mapping[str, Any]] | None = None,
    ) -> tuple[State, Outbox, list[Event]]:
        if not rows:
            return state, [], []
        track = diag.ENABLED and diag.current_span() is not None
        on, d = self._on
        qs, routed = ("?, " if d else ""), ()
        self.routed: tuple[str, ...] = ()
        tok = meta.DRIVE.set(d[0] if d else "")
        mb = self.store.fault_mailbox if isinstance(self, DriveSlice) else None
        mb_tok = meta.MAILBOX.set(mb) if mb is not None else None
        cur, box, sent_map, evs = state, list[tuple[str, Effect]](), dict[str, tuple[str, dict[str, Any]]](), list[Event]()
        try:
            with self._tx():
                for kind, subject, data in rows:
                    t0 = time.monotonic_ns() if track else 0
                    seq = self.next_seq(cur.seq)
                    t1 = time.monotonic_ns() if track else 0
                    payload = build(seq) if build is not None else data
                    encoded = json.dumps(payload)
                    ev = Event(seq, at, kind, subject, json.loads(encoded))
                    cur, effects = reduce(cur, ev)
                    evs.append(ev)
                    step_box = [(f"{seq}.{index}", effect) for index, effect in enumerate(effects)]
                    box.extend(step_box)
                    if began := owned(cur, effects):
                        sent_map.update(projected(began))
                    idx_drive = f"\x1f{d[0]}\x1f" if d else scope(cur, subject, payload)
                    t2 = time.monotonic_ns() if track else 0
                    self.db.execute(f"insert into events values(?,{qs}?,?,?,?)", (seq, *d, at, kind, subject, encoded))
                    t3 = time.monotonic_ns() if track else 0
                    if idx_drive:
                        self.db.execute(INDEX, (seq, idx_drive, encoded))
                    t4 = time.monotonic_ns() if track else 0
                    if step_box:
                        self.db.executemany(
                            f"insert into outbox values({qs}?,?,?)",
                            [(*d, i, e.kind, json.dumps(e.data)) for i, e in step_box],
                        )
                    t5 = time.monotonic_ns() if track else 0
                    if isinstance(rid := payload.get("request_id"), str):
                        if kind == "cci.record":
                            key, rec = f"steer:{rid}", {"seq": seq, "lane": (payload.get("to") or [""])[0].partition("@")[0], "text": payload.get("text", "")}
                        elif kind == "owner.said":
                            key, rec = f"question:{rid}", {"seq": seq, "ask": f"ask-{seq}", "source": subject, "about": payload.get("about"), "text": payload.get("text", ""), "request_id": rid}
                        elif kind == "task.stopped":
                            key, rec = f"stop:{rid}", {"seq": seq, "task": subject, "expected_run": payload.get("expected_run"), "why": payload.get("why", ""), "request_id": rid}
                        else:
                            key, rec = "", None
                        if rec is not None:
                            self.db.execute(DRIVE_META if d else UPSERT_META, (*d, key, json.dumps(rec)))
                    if track:
                        t6 = time.monotonic_ns()
                        diag.add_phase("next_seq_sql_ms", (t1 - t0) / 1e6)
                        diag.add_phase("reduce_ms", (t2 - t1) / 1e6)
                        diag.add_phase("sql_events_insert_ms", (t3 - t2) / 1e6)
                        diag.add_phase("sql_fts_insert_ms", (t4 - t3) / 1e6)
                        diag.add_phase("sql_outbox_insert_ms", (t5 - t4) / 1e6)
                        diag.add_phase("sql_receipt_meta_ms", (t6 - t5) / 1e6)
                        diag.add_count("outbox_rows", len(step_box))
                        diag.add_count("fts_bytes", len(encoded) if idx_drive else 0)
                td0 = time.monotonic_ns() if track else 0
                if done is not None:
                    self.db.execute(f"delete from outbox where {on}id = ?", (*d, done))
                if queued is not None:
                    self.db.execute(f"delete from inbox where {on}id = ?", (*d, queued))
                td1 = time.monotonic_ns() if track else 0
                self.persist(state, cur, sent_map)
                td2 = time.monotonic_ns() if track else 0
                if d:
                    routed = self._route_refs(d[0], cur.seq, state, cur)
                if track:
                    td3 = time.monotonic_ns()
                    diag.add_phase("sql_done_queued_del_ms", (td1 - td0) / 1e6)
                    diag.add_phase("persist_total_ms", (td2 - td1) / 1e6)
                    diag.add_phase("route_refs_ms", (td3 - td2) / 1e6)
        finally:
            if mb_tok is not None:
                meta.MAILBOX.reset(mb_tok)
            meta.DRIVE.reset(tok)
        self.routed = routed
        return cur, box, evs

    def append(
        self, state: State, at: float, kind: str, subject: str, data: Mapping[str, Any],
        done: str | None = None, queued: int | None = None, *, build: Callable[[int], Mapping[str, Any]] | None = None,
    ) -> tuple[State, Outbox]:
        after, box, _ = self._append_rows(state, at, ((kind, subject, data),), done=done, queued=queued, build=build)
        return after, box

    def append_batch(self, state: State, at: float, rows: Sequence[Row]) -> tuple[State, Outbox, list[Event]]:
        return self._append_rows(state, at, rows)

    def pending(self, kind: str = "%") -> Outbox:
        on, d = self._on
        rows = self.db.execute(f"select id, kind, data from outbox where {on}kind like ? order by rowid", (*d, kind))
        return [(id, Effect(kind, json.loads(data))) for id, kind, data in rows]

    def drop(self, *ids: str) -> None:
        if not ids:
            return
        on, d = self._on
        self.db.execute(f"delete from outbox where {on}id in ({', '.join('?' * len(ids))})", (*d, *ids))
        self._committed()


class DriveSlice(Log):
    """One drive's Log view over a DriveLog; every read and write is bound to that drive."""

    def __init__(self, store: DriveLog, drive: str) -> None:
        self.store, self.drive, self._on, self.path, self.db, self._wal = store, drive, ("drive = ? and ", (drive,)), store.path, store.db, store._wal

    def replay(self, *, rebuild: bool = False) -> State:
        return self.store.load(self.drive)

    def _completing(self, done: Any) -> bool:
        if not isinstance(done, str):
            return False
        row = self.db.execute("select kind from outbox where drive = ? and id = ?", (self.drive, done)).fetchone()
        return row is not None and row[0] not in ("subscribe", "cci.follow")

    def _append_rows(self, state: State, at: float, rows: Sequence[Row], **kw: Any) -> tuple[State, Outbox, list[Event]]:
        t0 = time.monotonic_ns() if diag.ENABLED else 0
        if self.store.inert(self.drive):
            raise StateError(f"drive {self.drive} is inert")
        if self.store.paused(self.drive):
            ok = len(rows) == 1 and (
                rows[0][0] == "drive.resumed"
                or (rows[0][0] != "effect.failed" and kw.get("queued") is None and self._completing(kw.get("done")))
            )
            if not ok:
                raise StateError(f"drive {self.drive} is paused")
        if diag.ENABLED:
            diag.add_phase("inert_paused_sql_ms", (time.monotonic_ns() - t0) / 1e6)
        return super()._append_rows(state, at, rows, **kw)

    def enqueue(self, kind: str, subject: str, data: Mapping[str, Any]) -> None:
        if self.store.inert(self.drive):
            raise StateError(f"drive {self.drive} is inert")
        super().enqueue(kind, subject, data)

    def queued(self, *, limit: int | None = None, skip: str = "") -> list[tuple[int, str, str, dict[str, Any]]]:
        return [] if self.store.paused(self.drive) else super().queued(limit=limit, skip=skip)

    def pending(self, kind: str = "%") -> Outbox:
        return [] if self.store.paused(self.drive) else super().pending(kind)


class DriveLog:
    """The event log with every row owned by one drive, named by its root ask id; each call names its drive."""

    def __init__(self, path: Path | str, *, readonly: bool = False) -> None:
        self.path, self.readonly, self.fault_mailbox, self.on_commit = Path(path), readonly, None, None
        self._wal = WalSync(self.path)
        t0 = time.monotonic_ns() if diag.ENABLED and not readonly else 0
        target = _ro_uri(self.path) if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
            cols = {r[1] for r in self.db.execute("pragma table_info(events)")}
            if cols and "drive" not in cols:
                self.db.close()
                raise StateError(f"{self.path} is a legacy single-log DB, not a DriveLog")
            self.db.executescript(DRIVE_SCHEMA)
            t1 = time.monotonic_ns() if diag.ENABLED else 0
            self._ensure_aggs()
            if diag.ENABLED:
                t2 = time.monotonic_ns()
                diag.add_phase("store_connect_schema_ms", (t1 - t0) / 1e6)
                diag.add_phase("store_ensure_aggs_ms", (t2 - t1) / 1e6)

    def _stale_drives(self, table: str) -> list[tuple[str, int]]:
        stale = self.db.execute(
            f"select s.drive, s.value from state s "
            f"left join {table} a on a.drive = s.drive "
            "where s.key = 'seq' and (a.drive is null or a.seq != cast(s.value as integer))"
        ).fetchall()
        ready: list[tuple[str, int]] = []
        for dr, raw_v in stale:
            try:
                if type(seq_n := json.loads(raw_v)) is int:
                    ready.append((dr, seq_n))
            except ValueError:
                continue
        return ready

    def _ensure_aggs(self) -> None:
        t_ready, s_ready = self._stale_drives("task_agg"), self._stale_drives("spend_agg")
        if diag.ENABLED:
            diag.add_count("stale_task_agg", len(t_ready))
            diag.add_count("stale_spend_agg", len(s_ready))
        if not (t_ready or s_ready):
            return
        self.db.execute("begin immediate")
        with self.db:
            for dr, seq_n in t_ready:
                _rebuild_task_agg(self.db, dr, seq_n)
            for dr, seq_n in s_ready:
                _rebuild_spend_agg(self.db, dr, seq_n)

    _committed, _tx, wal_gen, wait_durable = Log._committed, Log._tx, Log.wal_gen, Log.wait_durable

    def of(self, drive: str) -> DriveSlice:
        return DriveSlice(self, drive)

    def drives(self) -> list[str]:
        q = "select drive from state where key = 'seq' and drive not in (select drive from state where key = 'inert')"
        return [d for (d,) in self.db.execute(f"{q} order by drive")]

    def archives(self) -> list[str]:
        return [d for (d,) in self.db.execute("select drive from state where key = 'inert' order by drive")]

    def inert(self, drive: str) -> bool:
        return bool(self.db.execute("select 1 from state where drive = ? and key = 'inert'", (drive,)).fetchone())

    def paused(self, drive: str) -> bool:
        if self.inert(drive):
            return True
        q = "select 1 from subjects where drive = ? and kind = 'Lane' and json_valid(data) and json_extract(data, '$.paused') is not null limit 1"
        return bool(self.db.execute(q, (drive,)).fetchone())

    def _set_paused(self, drive: str, value: str | None) -> None:
        with self._tx():
            rows = self.db.execute("select id, data from subjects where drive = ? and kind = 'Lane'", (drive,)).fetchall()
            updates = []
            for sid, raw in rows:
                d = json.loads(raw)
                if d.get("paused") != value:
                    d["paused"] = value
                    updates.append((drive, sid, "Lane", json.dumps(d)))
            if value is not None:
                for sid, raw in self.db.execute("select id, data from subjects where drive = ? and kind = 'Ask'", (drive,)):
                    d = json.loads(raw)
                    if d.get("operator_session") is not None:
                        d["operator_session"] = None
                        updates.append((drive, sid, "Ask", json.dumps(d)))
            if updates:
                self.db.executemany(DRIVE_SUB, updates)

    def pause(self, drive: str) -> None:
        self._set_paused(drive, "paused")

    def resume(self, drive: str) -> None:
        if self.inert(drive):
            raise StateError(f"drive {drive} is an inert archive and cannot be resumed")
        self._set_paused(drive, None)

    def run_drives(self, run_id: str) -> list[tuple[str, dict[str, Any]]]:
        q = "select drive, data from subjects where id = ? and kind = 'Run'"
        return [(dr, json.loads(raw)) for dr, raw in self.db.execute(q, (run_id,))]

    def subject_drives(self, id: str) -> list[tuple[str, str]]:
        return [(dr, kind) for dr, kind in self.db.execute("select drive, kind from subjects where id = ?", (id,))]

    def load(self, drive: str) -> State:
        loaded, saved, current, _ = load_state(self.db, drive)
        if loaded is not None and saved != current and not self.readonly:
            t0 = time.monotonic_ns() if diag.ENABLED else 0
            with self._tx():
                self.of(drive).persist(State(), loaded, {})
            if diag.ENABLED:
                diag.add_phase("schema_persist_ms", (time.monotonic_ns() - t0) / 1e6)
        return State() if loaded is None else loaded

    def receive_delivery(self, repo: str, guid: str, data: Mapping[str, Any]) -> None:
        with self._tx():
            self.db.execute(
                "insert or ignore into deliveries (repo, guid, data) values (?, ?, ?)",
                (repo, guid, json.dumps(data)),
            )

    def has_deliveries(self) -> bool:
        return self.db.execute("select 1 from deliveries limit 1").fetchone() is not None

    def fan_out_delivery(self, drives: Collection[str]) -> bool:
        row_d = self.db.execute("select id, repo, guid, data from deliveries order by id limit 1").fetchone()
        if row_d is None:
            return False
        del_id, repo, guid, raw = row_d
        frame = f"github:{repo}:{guid}"
        with self._tx():
            for dr in sorted(drives):
                if self.db.execute("insert or ignore into heard values (?, ?)", (dr, frame)).rowcount:
                    self.db.execute(
                        "insert into inbox (drive, kind, subject, data) values (?, ?, ?, ?)",
                        (dr, "github.delivery", repo, raw),
                    )
            self.db.execute("delete from deliveries where id = ?", (del_id,))
        return True

    def save_unclaimed(self, frame: str, kind: str, subject: str, data: Mapping[str, Any], at: float) -> bool:
        with self._tx():
            return bool(
                self.db.execute(
                    "insert or ignore into unclaimed (frame, kind, subject, data, at, sent) values (?, ?, ?, ?, ?, 0)",
                    (frame, kind, subject, json.dumps(data), at),
                ).rowcount
            )

    def pending_unclaimed(self) -> list[tuple[str, str, str, dict[str, Any], float]]:
        rows = self.db.execute("select frame, kind, subject, data, at from unclaimed where sent = 0 order by at, frame")
        return [(f, k, s, json.loads(d), a) for f, k, s, d, a in rows]

    def mark_unclaimed_sent(self, frame: str) -> None:
        with self._tx():
            self.db.execute("update unclaimed set sent = 1 where frame = ?", (frame,))


def writer_lock_path(path: Path | None = None) -> Path:
    if path is not None:
        return path
    if custom := os.environ.get("CCU_LOG_LOCK"):
        return Path(custom)
    if LOCK_PATH is not None:
        return LOCK_PATH
    return Path.home() / ".local" / "state" / "cc-unichat" / "log.lock"


class WriterLock:
    def __init__(self, who: str = "writer", *, path: Path | None = None) -> None:
        self._fd: int | None = None
        self.path = writer_lock_path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                holder = os.pread(fd, 256, 0).decode(errors="replace").strip()
                note = f" ({holder})" if holder else ""
                raise StateError(f"log writer lock {self.path} is held{note}; stop the active writer first") from None
            os.ftruncate(fd, 0)
            os.pwrite(fd, f"pid={os.getpid()} {who}\n".encode(), 0)
        except BaseException:
            os.close(fd)
            raise
        self._fd = fd

    def close(self) -> None:
        if (fd := self._fd) is not None:
            self._fd = None
            try:
                with suppress(OSError):
                    os.ftruncate(fd, 0)
            finally:
                os.close(fd)

    def __enter__(self) -> WriterLock:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

