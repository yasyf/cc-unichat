from __future__ import annotations

import dataclasses
import fcntl
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import tomllib
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, nullcontext, suppress
from decimal import ROUND_FLOOR, ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from types import MappingProxyType
from typing import Any

from ccu.ro import SPEND_BUCKET, _dec_sum, _pos_dec, pick_model

from . import clock, doc, meta
from .model import (
    OWNER,
    Ask,
    Decision,
    Effect,
    Event,
    Hold,
    Lane,
    Post,
    Record,
    Release,
    Ruling,
    Run,
    State,
    Subject,
    Task,
    Undo,
    Wait,
    live_post,
    ref_changes,
    ref_targets,
    until,
)
from .reduce import drive_lane, drive_mail, drive_of, named, reduce, sync_lanes

SCHEMA = """
pragma journal_mode = wal; pragma synchronous = normal;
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
create index if not exists subjects_run_local on subjects (json_extract(data, '$.finished')) where kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null and json_extract(data, '$.started') is not null and (json_extract(data, '$.host') = 'local' or json_extract(data, '$.role') in ('owner', 'side', 'operator', 'find', 'research', 'review'));
create index if not exists subjects_raise_day on subjects (json_extract(data, '$.day')) where kind = 'Raise' and json_valid(data);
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
pragma journal_mode = wal; pragma synchronous = normal;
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
create index if not exists subjects_run_local on subjects (drive, json_extract(data, '$.finished')) where kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null and json_extract(data, '$.started') is not null and (json_extract(data, '$.host') = 'local' or json_extract(data, '$.role') in ('owner', 'side', 'operator', 'find', 'research', 'review'));
create index if not exists subjects_raise_day on subjects (drive, json_extract(data, '$.day')) where kind = 'Raise' and json_valid(data);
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
create table if not exists carried (drive text not null check (drive != ''), row text not null, why text not null,
    data text not null, primary key (drive, row));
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
create table if not exists spend_roll (drive text not null check (drive != ''), bucket integer not null,
    lane text not null, role text not null, model text not null, scope text not null, dollars text not null,
    primary key (drive, bucket, lane, role, model, scope)) without rowid;
create table if not exists spend_meta (drive text not null check (drive != ''), bucket integer not null,
    kind text not null, k text not null, count integer not null,
    primary key (drive, bucket, kind, k)) without rowid;
create virtual table if not exists search using fts5(drive, data, content='', tokenize='trigram case_sensitive 1');
"""
DRIVE_SUB = (
    "insert into subjects values(?,?,?,?) on conflict(drive, id) do update set kind=excluded.kind, data=excluded.data"
)
DRIVE_META = "insert into state values(?,?,?) on conflict(drive, key) do update set value=excluded.value"
OWNING = tuple("asks parent about ask change decision run release record target source lane scope".split())
LISTENER_OUTBOX = frozenset({"subscribe", "cci.follow", "hear", "cci.reads"})
DRIVE_TABLES = frozenset("events outbox subjects state inbox carried".split())
FENCE_TABLES = (
    "events", "outbox", "subjects", "state", "inbox", "deliveries", "heard", "unclaimed", "refs", "carried",
    "task_agg", "task_ask", "task_progress", "spend_agg", "spend_bucket", "spend_roll", "spend_meta",
)
FENCE_CHECK = "select 1 from sqlite_schema where type = 'trigger' and name = 'fence_events_i'"
LEGACY_CCI_DRIVES = frozenset("ccu context github trunk".split())
ZEROED_OLD_FOLLOWERS = frozenset({"cci:github", "cci:trunk"})
ARCHIVE_REF = "archive"
CITED_RULING = re.compile(r"(?<![A-Za-z0-9_/-])ruling-[0-9]+(?![A-Za-z0-9_/-])")
LEGACY_STATE_KEYS = frozenset("seq schema defects inert source_log search.below".split())
OLD_RETURN_SHA = "04ee5bd6342dedb1e74465ddd931fd7926bc3655"
RANKS = frozenset({"0", "1", "2", "meta"})
REQUIRED_RANK_CEILINGS = ("0", "1", "2")
CREATED = re.compile(r"[a-z]+-(\d+)")
TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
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


SpendParts = tuple[
    Decimal,
    tuple[int, Decimal] | None,
    tuple[int, str, str, str, str, Decimal] | None,
    tuple[tuple[int, str, int], ...],
    tuple[int, str] | None,
]
ZERO_SPEND: SpendParts = (Decimal("0"), None, None, (), None)
_SubLookup = Callable[[str], tuple[str, Mapping[str, Any]] | None]


def _dec_str(v: Decimal) -> str:
    return "0" if v == 0 else str(v)


def _raw_asks(v: Any) -> list[str]:
    if isinstance(v, Mapping) and len(v) == 1:
        k, inner = next(iter(v.items()))
        if k in ("~s", "~t") and isinstance(inner, list):
            v = inner
    return sorted(str(x) for x in v) if isinstance(v, list | tuple | set | frozenset) else []


def _raw_tokens(v: Any) -> Mapping[str, int]:
    if isinstance(v, Mapping) and len(v) == 1 and "~d" in v and isinstance(v["~d"], Mapping):
        return v["~d"]
    return v if isinstance(v, Mapping) else {}


def _about_scope(get_sub: _SubLookup, about: str, asks: Any) -> str:
    if not about:
        return "A:"
    if (first := get_sub(about)) is not None and first[0] == "Lane":
        return "L:" + json.dumps(_raw_asks(asks), separators=(",", ":"))
    cur, seen = about, set[str]()
    while cur and cur not in seen and (entry := get_sub(cur)) is not None:
        seen.add(cur)
        kind, s = entry
        if kind == "Ask":
            return f"A:{cur}"
        if kind == "Run" and isinstance(ab := s.get("about"), str) and (ae := get_sub(ab)) is not None and ae[0] == "Lane":
            return "L:" + json.dumps(_raw_asks(s.get("asks")), separators=(",", ":"))
        if isinstance(nxt := s.get("about"), str) and nxt:
            cur = nxt
            continue
        if isinstance(aid := s.get("ask"), str) and aid:
            return f"A:{aid}" if (ae := get_sub(aid)) is not None and ae[0] == "Ask" else "A:"
        return "A:"
    return "A:"


def _spend_parts(
    is_open: bool, held: Any, dollars: Any, finished: Any, lane: Any, about: Any, role: Any, model: Any,
    tokens: Any, asks: Any, stream: Any, host: Any, get_sub: _SubLookup,
) -> SpendParts:
    usd, unheld = _pos_dec(dollars), held is None
    all_u = usd if unheld else Decimal("0")
    if is_open or not (isinstance(finished, int | float) and not isinstance(finished, bool) and math.isfinite(finished)):
        return all_u, None, None, (), None
    b, tok_map = math.floor(float(finished)) // SPEND_BUCKET, _raw_tokens(tokens)
    toks: dict[str, int] = {}
    for tk, tc in tok_map.items():
        if isinstance(tc, int) and not isinstance(tc, bool) and tc:
            kk = str(tk).rpartition("/")[2]
            toks[kk] = toks.get(kk, 0) + tc
    role_s, host_s, about_s = (v if isinstance(v, str) else "" for v in (role, host, about))
    fin_b = (b, usd) if unheld and usd else None
    if usd:
        lane_ref = f"?{about_s}" if lane is None and about_s else (lane if isinstance(lane, str) else "")
        mdl = pick_model(model if isinstance(model, str) else None, tok_map) or ""
        roll_i: tuple[int, str, str, str, str, Decimal] | None = (b, lane_ref, role_s, mdl, _about_scope(get_sub, about_s, asks), usd)
    else:
        roll_i = None
    return all_u, fin_b, roll_i, tuple((b, kk, tc) for kk, tc in sorted(toks.items())), (b, f"{role_s}\x00{host_s}") if stream else None


def _spend_parts_raw(kind: str, raw_s: str, get_sub: _SubLookup) -> SpendParts:
    if kind != "Run":
        return ZERO_SPEND
    try:
        raw = json.loads(raw_s)
    except ValueError:
        return ZERO_SPEND
    if not isinstance(raw, dict):
        return ZERO_SPEND
    g = raw.get
    return _spend_parts(
        g("wait") is not None, g("held"), g("dollars"), g("finished"), g("lane"), g("about"), g("role"), g("model"),
        g("tokens"), g("asks"), g("stream"), g("host"), get_sub,
    )


def _spend_parts_sub(sub: Subject | None, get_sub: _SubLookup) -> SpendParts:
    if not isinstance(sub, Run):
        return ZERO_SPEND
    return _spend_parts(
        sub.open, sub.held, sub.dollars, sub.finished, sub.lane, sub.about, sub.role, sub.model,
        sub.tokens, sub.asks, sub.stream, sub.host, get_sub,
    )


def _db_sub_lookup(db: sqlite3.Connection, drive: str) -> _SubLookup:
    cache: dict[str, tuple[str, dict[str, Any]] | None] = {}

    def get_sub(sid: str) -> tuple[str, Mapping[str, Any]] | None:
        if sid in cache:
            return cache[sid]
        got = db.execute("select kind, data from subjects where drive = ? and id = ?", (drive, sid)).fetchone()
        if got is None:
            cache[sid] = None
            return None
        try:
            raw = json.loads(got[1])
            val = (got[0], raw) if isinstance(raw, dict) else None
        except ValueError:
            val = None
        cache[sid] = val
        return val

    return get_sub


def _mem_sub_lookup(subs: Mapping[str, Subject]) -> _SubLookup:
    def get_sub(sid: str) -> tuple[str, Mapping[str, Any]] | None:
        if (s := subs.get(sid)) is None:
            return None
        return type(s).__name__, {"about": getattr(s, "about", None), "ask": getattr(s, "ask", None), "asks": getattr(s, "asks", ())}

    return get_sub


def _rebuild_spend_agg(db: sqlite3.Connection, drive: str, seq_n: int) -> None:
    db.execute("delete from spend_bucket where drive = ?", (drive,))
    db.execute("delete from spend_roll where drive = ?", (drive,))
    db.execute("delete from spend_meta where drive = ?", (drive,))
    get_sub = _db_sub_lookup(db, drive)
    all_vals: list[Decimal] = []
    buckets: dict[int, list[Decimal]] = {}
    rolls: dict[tuple[int, str, str, str, str], list[Decimal]] = {}
    meta_c: dict[tuple[int, str, str], int] = {}
    for (raw_s,) in db.execute(
        "select data from subjects where drive = ? and kind = 'Run' and json_valid(data)", (drive,)
    ):
        all_u, fin_b, roll_i, tok_is, rel_i = _spend_parts_raw("Run", raw_s, get_sub)
        if all_u:
            all_vals.append(all_u)
        if fin_b is not None:
            buckets.setdefault(fin_b[0], []).append(fin_b[1])
        if roll_i is not None:
            rolls.setdefault(roll_i[:5], []).append(roll_i[5])
        for b, tk, tc in tok_is:
            k = (b, "t", tk)
            meta_c[k] = meta_c.get(k, 0) + tc
        if rel_i is not None:
            k = (rel_i[0], "r", rel_i[1])
            meta_c[k] = meta_c.get(k, 0) + 1
    if b_rows := [(drive, b, _dec_str(t)) for b, vs in buckets.items() if (t := _dec_sum(vs)) > 0]:
        db.executemany("insert into spend_bucket values(?,?,?)", b_rows)
    if r_rows := [(drive, *k, _dec_str(t)) for k, vs in rolls.items() if (t := _dec_sum(vs)) > 0]:
        db.executemany("insert into spend_roll values(?,?,?,?,?,?,?)", r_rows)
    if m_rows := [(drive, *k, c) for k, c in meta_c.items() if c > 0]:
        db.executemany("insert into spend_meta values(?,?,?,?,?)", m_rows)
    db.execute(
        "insert into spend_agg values(?,?,?) on conflict(drive) do update set seq=excluded.seq, all_time=excluded.all_time",
        (drive, seq_n, _dec_str(_dec_sum(all_vals))),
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
    rows = db.execute(f"select id, kind, data from subjects where {on}1 order by rowid", drive).fetchall()
    if bad := next(((k, i) for i, k, _ in rows if k not in table), None):
        raise StateError(f"saved state cannot load {bad[0]} ({bad[1]}): unknown subject class")
    subjects = {id: decode(table[kind], data, current[kind], moved.get(kind, ()), id) for id, kind, data in rows}
    return State(MappingProxyType(subjects), seq, MappingProxyType(defects)), saved, current, moved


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


@dataclasses.dataclass(frozen=True)
class CarryReport:
    drives: tuple[str, ...]
    archive: str
    paused: tuple[str, ...]
    source: str
    closed_asks: Mapping[str, Any]
    unplaceable_rulings: tuple[Mapping[str, Any], ...]
    moved_charges: tuple[Mapping[str, Any], ...]
    charges: Mapping[str, Any]
    budgets: Mapping[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


def _dec(x: float) -> Decimal:
    return Decimal(str(x))


def _cents(amount: Decimal) -> int:
    return int((amount * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _reconcile_cents(amounts: Mapping[str, Decimal], total: int) -> dict[str, int]:
    exact = {k: v * 100 for k, v in amounts.items()}
    base = {k: int(e.to_integral_value(rounding=ROUND_FLOOR)) for k, e in exact.items()}
    for k in sorted(amounts, key=lambda k: (-(exact[k] - base[k]), k))[: max(0, total - sum(base.values()))]:
        base[k] += 1
    return base


def read_state(legacy: Log) -> State:
    loaded, _, _, _ = load_state(legacy.db)
    state, last = (State() if loaded is None else loaded), None
    for last in legacy.events(after=state.seq):
        state, _ = reduce(state, last)
    return unfired(state, last.at - 60.0) if loaded is None and last is not None else state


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


class Log:
    _on: tuple[str, tuple[str, ...]] = ("", ())

    def __init__(self, path: Path | str, *, readonly: bool = False) -> None:
        self.path, self.on_commit = Path(path), None
        target = _ro_uri(self.path) if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
            if any(r[1] == "drive" for r in self.db.execute("pragma table_info(events)")):
                self.db.close()
                raise StateError(f"{self.path} is a multi-drive DriveLog; open it with DriveLog, not legacy Log")
            self.db.executescript(SCHEMA)

    def _committed(self) -> None:
        if (cb := self.store.on_commit if isinstance(self, DriveSlice) else self.on_commit) is not None:
            cb()

    @contextmanager
    def _tx(self) -> Iterator[None]:
        self.db.execute("begin immediate")
        with self.db:
            yield
        self._committed()

    @contextmanager
    def snapshot(self) -> Iterator[int]:
        self.db.execute("begin deferred")
        try:
            yield self.saved_seq()
        finally:
            if self.db.in_transaction:
                self.db.execute("rollback")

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
        if got is None:
            return None
        try:
            return Decimal(got[0])
        except InvalidOperation:
            return None

    def _spend_total_scan(self) -> float:
        on, d = self._on
        q = f"select json_extract(data, '$.dollars') from subjects where {on}kind = 'Run' and json_valid(data) and json_extract(data, '$.held') is null and json_extract(data, '$.dollars') > 0"
        return float(_dec_sum(_pos_dec(v) for (v,) in _indexed(self.db, "subjects_kind", q, d)))

    def spend_total(self) -> float:
        if (agg := self._spend_agg()) is not None:
            return float(agg)
        return self._spend_total_scan()

    def order_subs(self, subs: Mapping[str, Subject]) -> dict[str, Subject]:
        if len(subs) <= 1:
            return dict(subs)
        on, d = self._on
        ids, ordered = list(subs), list[tuple[int, str]]()
        for off in range(0, len(ids), 400):
            chunk = ids[off : off + 400]
            q = f"select rowid, id from subjects where {on}id in ({','.join('?' * len(chunk))})"
            ordered.extend(self.db.execute(q, (*d, *chunk)))
        ordered.sort()
        return {sid: subs[sid] for _, sid in ordered}

    def state(self, subs: Mapping[str, Subject], seq_n: int) -> State:
        return State(MappingProxyType(self.order_subs(subs)), seq_n)

    def decode_rows(self, rows: Iterable[tuple[str, str, str]]) -> dict[str, Subject]:
        table = kinds()
        known = {n: frozenset(f.name for f in dataclasses.fields(c) if f.init) for n, c in table.items()}
        return {sid: decode(table[k], d, known[k], id=sid) for sid, k, d in rows if k in table}

    def by_ids(self, ids: Iterable[str]) -> dict[str, Subject]:
        on, d = self._on
        need, rows = list(dict.fromkeys(i for i in ids if i)), list[tuple[str, str, str]]()
        for off in range(0, len(need), 400):
            chunk = need[off : off + 400]
            q = f"select id, kind, data from subjects where {on}id in ({','.join('?' * len(chunk))})"
            rows.extend(self.db.execute(q, (*d, *chunk)))
        return self.decode_rows(rows)

    def archived_citations(self, ids: Iterable[str] | None = None) -> dict[str, tuple[str, Subject]]:
        _, d = self._on
        if not d:
            return {}
        base = (
            "select distinct s.id, s.drive, s.kind, s.data from refs r "
            "join state st on st.key = 'inert' "
            "join subjects s on s.drive = st.drive and s.id = r.target "
            "where r.kind = ? and r.drive = ?"
        )
        rows: list[tuple[str, str, str, str]] = []
        if ids is None:
            rows.extend(self.db.execute(f"{base} order by st.drive", (ARCHIVE_REF, d[0])))
        else:
            need = list(dict.fromkeys(i for i in ids if i))
            for off in range(0, len(need), 400):
                chunk = need[off : off + 400]
                q = f"{base} and r.target in ({','.join('?' * len(chunk))}) order by st.drive"
                rows.extend(self.db.execute(q, (ARCHIVE_REF, d[0], *chunk)))
        by_id, arch_of = dict[str, tuple[str, str, str]](), dict[str, str]()
        for sid, arch, kind, data in rows:
            if sid not in by_id:
                by_id[sid], arch_of[sid] = (sid, kind, data), arch
        return {sid: (arch_of[sid], sub) for sid, sub in self.decode_rows(by_id.values()).items()}

    def open_subjects(self, kinds_filter: Sequence[str] = ()) -> dict[str, Subject]:
        on, d = self._on
        tail = f" and kind in ({','.join('?' * len(kinds_filter))})" if kinds_filter else ""
        q = f"select id, kind, data from subjects where {on}json_valid(data) and json_extract(data, '$.wait') is not null{tail} order by rowid"
        return self.decode_rows(_indexed(self.db, "subjects_open", q, (*d, *kinds_filter)))

    def by_kind(self, *kinds_filter: str) -> dict[str, Subject]:
        if not kinds_filter:
            return {}
        on, d = self._on
        q = f"select id, kind, data from subjects where {on}kind in ({','.join('?' * len(kinds_filter))}) order by rowid"
        return self.decode_rows(self.db.execute(q, (*d, *kinds_filter)))

    def by_field(self, field: str, values: Iterable[str], kinds_filter: Sequence[str] = ()) -> dict[str, Subject]:
        on, d = self._on
        vals, rows = list(dict.fromkeys(v for v in values if v)), list[tuple[str, str, str]]()
        if not vals:
            return {}
        spec = _FIELD_IDX.get((field, tuple(kinds_filter)))
        idx = spec[0] if spec else "subjects_about" if field == "about" else None
        kf = spec[1] if spec else (f" and kind in ({','.join('?' * len(kinds_filter))})" if kinds_filter else "")
        kp = () if spec else tuple(kinds_filter)
        nn = f" and json_extract(data, '$.{field}') is not null" if field != "source" else ""
        for off in range(0, len(vals), 400):
            chunk = vals[off : off + 400]
            q = f"select id, kind, data from subjects where {on}json_valid(data){nn} and json_extract(data, '$.{field}') in ({','.join('?' * len(chunk))}){kf} order by rowid"
            rows.extend(_indexed(self.db, idx, q, (*d, *chunk, *kp)) if idx else self.db.execute(q, (*d, *chunk, *kp)))
        return self.decode_rows(rows)

    def has_open_ask(self) -> bool:
        on, d = self._on
        q = f"select 1 from subjects where {on}kind = 'Ask' and json_valid(data) and json_extract(data, '$.wait') is not null and coalesce(json_extract(data, '$.deleted'), 0) = 0 limit 1"
        return _indexed(self.db, "subjects_open", q, d).fetchone() is not None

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
        if (agg := self._task_agg()) is not None:
            drive = self._on[1][0]
            present = [(b, n) for b, n in zip(("working", "stopped", "done", "failed"), agg[:4], strict=True) if n > 0]
            if len(present) <= 1:
                return dict(present)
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
                        return self._task_counts_scan()
                    order.append((min(cands), b, n))
                order.sort()
                return {b: n for _, b, n in order}
            except sqlite3.OperationalError:
                pass
        return self._task_counts_scan()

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
        _, d = self._on
        if d:
            b0, b1 = math.floor(start) // SPEND_BUCKET, math.floor(end) // SPEND_BUCKET
            if start == b0 * SPEND_BUCKET and end == b1 * SPEND_BUCKET and self._spend_agg() is not None:
                try:
                    rows = self.db.execute(
                        "select total from spend_bucket where drive = ? and bucket >= ? and bucket < ?",
                        (d[0], b0, b1),
                    ).fetchall()
                    return _dec_sum(Decimal(v) for (v,) in rows)
                except (sqlite3.OperationalError, InvalidOperation):
                    pass
        return self._spend_finished_scan(start, end)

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
        if (agg := self._task_agg()) is not None:
            return {"proven": agg[4], "remaining": agg[5]} if agg[4] or agg[5] else None
        return self._drive_progress_scan()

    def read_runs(self, ids: Iterable[str]) -> dict[str, Subject]:
        on, d = self._on
        need, rows = list(dict.fromkeys(i for i in ids if i)), list[tuple[str, str, str]]()
        for off in range(0, len(need), 400):
            chunk = need[off : off + 400]
            q = f"select id, kind, data from subjects where {on}id in ({','.join('?' * len(chunk))}) and kind = 'Run' and json_valid(data) and coalesce(json_extract(data, '$.read'), 0) > 0"
            rows.extend(self.db.execute(q, (*d, *chunk)))
        return self.decode_rows(rows)

    def past_decisions(self, limit: int) -> list[Decision]:
        on, d = self._on
        q = (
            f"select id, data from subjects where {on}kind in ('Decision', 'Raise') and json_valid(data) "
            "and json_extract(data, '$.wait') is null and json_extract(data, '$.answer') is not null "
            "order by coalesce(json_extract(data, '$.answered_at'), 0.0) desc, "
            "coalesce(json_extract(data, '$.answer_seq'), 0) desc, id desc limit ?"
        )
        out: list[Decision] = []
        for sid, raw_s in _indexed(self.db, "subjects_dec_answered", q, (*d, limit)):
            raw = json.loads(raw_s)
            picked = raw.get("picked")
            out.append(
                Decision(
                    id=sid,
                    wait=None,
                    title=raw.get("title"),
                    ask=raw.get("ask"),
                    lane=raw.get("lane", ""),
                    doc=raw.get("doc") or {},
                    answer=raw.get("answer"),
                    answer_seq=raw.get("answer_seq"),
                    answered_at=raw.get("answered_at"),
                    picked=tuple(dec(picked)) if picked else (),
                    run=raw.get("run"),
                )
            )
        return out

    def answered_approvals(self) -> dict[str, Subject]:
        on, d = self._on
        q = (
            f"select id, kind, data from subjects where {on}kind = 'Approval' and json_valid(data) "
            "and json_extract(data, '$.wait') is null and json_extract(data, '$.answer') is not null order by rowid"
        )
        return self.decode_rows(_indexed(self.db, "subjects_kind", q, d))

    def has_finished_runs(self) -> bool:
        on, d = self._on
        q = (
            f"select 1 from subjects where {on}kind = 'Run' and json_valid(data)"
            " and json_extract(data, '$.finished') is not null and json_extract(data, '$.wait') is null"
            " and coalesce(json_extract(data, '$.role'), '') != 'judge' limit 1"
        )
        return _indexed(self.db, "subjects_run_finished", q, d).fetchone() is not None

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

    def drive_work_rows(self) -> dict[str, Subject]:
        on, d = self._on
        q = f"select id, kind, data from subjects where {on}kind = 'Task' and json_valid(data) and json_extract(data, '$.needs.node') = 'work' group by json_extract(data, '$.ask')"
        return self.decode_rows(_indexed(self.db, "subjects_work", q, d))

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

    def events(self, seqs: Sequence[int] | None = None, *, after: int = 0) -> list[Event]:
        on, d = self._on
        cond = f"seq in ({', '.join('?' * len(seqs))})" if seqs is not None else "seq > ?" if after else "1"
        params: Sequence[Any] = (*d, *(seqs if seqs is not None else (after,) if after else ()))
        return _events(self.db.execute(f"select seq, at, kind, subject, data from events where {on}{cond} order by seq", params))

    def page(
        self, where: str, after: int, before: int, limit: int, params: Sequence[str] = (), *, index: str = ""
    ) -> list[Event]:
        on, d = self._on
        source = f"events indexed by {index}" if index and not d else "events"
        query = f"select seq, at, kind, subject, data from {source} where {on}seq > ? and seq < ? and ({where})"
        rows = self.db.execute(f"{query} order by seq desc limit ?", (*d, after, before, *params, limit)).fetchall()
        return _events(reversed(rows))

    def search(
        self, drive: str, text: str, where: str, after: int, before: int, limit: int, params: Sequence[str] = ()
    ) -> list[Event]:
        on, d = self._on
        dr = d[0] if d else drive
        ev_drive = "events.drive = ? and " if d else ""
        wm = self.db.execute("select value from state where drive = ? and key = 'search.below'", d).fetchone() if d else None
        below = json.loads(wm[0]) if wm else 0
        query = "select seq, at, kind, subject, events.data from search cross join events on seq = search.rowid where"
        query += f" search match ? and {ev_drive}search.rowid > ? and search.rowid < ? and ({where}) order by search.rowid desc"
        match = f'drive : "\x1f{dr.replace('"', '""')}\x1f" AND data : "{text.replace('"', '""')}"'
        if below > 1:
            hi_after = max(after, below - 1)
            rows = self.db.execute(f"{query} limit ?", (match, *d, hi_after, before, *params, limit)).fetchall() if hi_after + 1 < before else []
            if (rem := limit - len(rows)) > 0 and after + 1 < (cut := min(before, below)):
                tq = f"select seq, at, kind, subject, data from events where {on}seq > ? and seq < ? and ({where}) and instr(data, ?) > 0 order by seq desc limit ?"
                rows += self.db.execute(tq, (*d, after, cut, *params, text, rem)).fetchall()
            return _events(reversed(rows))
        return _events(reversed(self.db.execute(f"{query} limit ?", (match, *d, after, before, *params, limit)).fetchall()))

    def fill(self, state: State, batch: int = 1000) -> int:
        on, d = self._on
        if d:
            query = "select seq, data from events where drive = ? and seq not in (select rowid from search) order by seq desc limit ?"
            filled = 0
            while rows := self.db.execute(query, (d[0], batch)).fetchall():
                found = [(seq, f"\x1f{d[0]}\x1f", data) for seq, data in rows]
                with self._tx():
                    self.db.executemany(INDEX, found)
                filled += len(found)
            return filled
        first = self.db.execute("select rowid from search order by rowid limit 1").fetchone()
        below, filled = first[0] if first else 1 << 62, 0
        query = "select seq, subject, data from events where seq < ? order by seq desc limit ?"
        while rows := self.db.execute(query, (below, batch)).fetchall():
            found = [(seq, to, data) for seq, subject, data in rows if (to := scope(state, subject, json.loads(data)))]
            with self._tx():
                self.db.executemany(INDEX, found)
            below, filled = rows[-1][0], filled + len(found)
        return filled

    def last_at(self, kind: str, subjects: Sequence[str]) -> dict[str, float]:
        if not subjects:
            return {}
        on, d = self._on
        marks = ", ".join("?" * len(subjects))
        query = f"select subject, at, max(seq) from events where {on}kind = ? and subject in ({marks}) group by subject"
        return {subject: at for subject, at, _ in self.db.execute(query, (*d, kind, *subjects))}

    def seq_at(self, kind: str, ats: Mapping[str, float | None]) -> dict[str, int]:
        if not ats:
            return {}
        on, d = self._on
        marks = ", ".join("?" * len(ats))
        q = f"select subject, at, max(seq) from events where {on}kind = ? and subject in ({marks}) group by subject, at"
        return {subject: seq for subject, at, seq in self.db.execute(q, (*d, kind, *ats)) if at == ats[subject]}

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
        self,
        before: State,
        after: State,
        sent: Sent,
        full: bool = False,
        refresh: Mapping[str, Mapping[str, str]] | None = None,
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
    ) -> tuple[int, Decimal, list[str], dict[str, SpendParts]] | None:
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
        try:
            agg_seq, all_time = int(cur[0]), Decimal(cur[1])
        except (ValueError, InvalidOperation):
            return None
        bsub, asub = before.subjects, after.subjects
        run_ids: list[str] = []
        for i in ids:
            old, new = bsub.get(i), asub.get(i)
            if isinstance(old, Run) or isinstance(new, Run):
                run_ids.append(i)
            elif old is not None and (
                (new is None and isinstance(old, Lane | Ask | Task | Decision | Post) or (new is None and type(old).__name__ == "Change"))
                or (new is not None and (type(old) is not type(new) or getattr(old, "ask", None) != getattr(new, "ask", None) or getattr(old, "about", None) != getattr(new, "about", None)))
            ):
                return None
        prev: dict[str, SpendParts] = {}
        if run_ids:
            get_sub = _db_sub_lookup(self.db, drive)
            for off in range(0, len(run_ids), 400):
                chunk = run_ids[off : off + 400]
                q = f"select id, kind, data from subjects where drive = ? and id in ({','.join('?' * len(chunk))})"
                for sid, kind, raw_s in self.db.execute(q, (drive, *chunk)):
                    prev[sid] = _spend_parts_raw(kind, raw_s, get_sub)
        return agg_seq, all_time, run_ids, prev

    def _sync_spend_agg(
        self,
        drive: str,
        after: State,
        base: tuple[int, Decimal, list[str], dict[str, SpendParts]] | None,
    ) -> None:
        if base is None:
            _rebuild_spend_agg(self.db, drive, after.seq)
            return
        agg_seq, all_time, run_ids, prev = base
        if not run_ids:
            if after.seq != agg_seq:
                self.db.execute("update spend_agg set seq = ? where drive = ?", (after.seq, drive))
            return
        asub, get_sub = after.subjects, _mem_sub_lookup(after.subjects)
        all_deltas: list[Decimal] = []
        bkt_d: dict[int, list[Decimal]] = {}
        roll_d: dict[tuple[int, str, str, str, str], list[Decimal]] = {}
        meta_d: dict[tuple[int, str, str], int] = {}
        for i in run_ids:
            old_p = prev.get(i, ZERO_SPEND)
            new_p = _spend_parts_sub(asub.get(i), get_sub)
            if old_p == new_p:
                continue
            o_all, o_bkt, o_roll, o_toks, o_rel = old_p
            n_all, n_bkt, n_roll, n_toks, n_rel = new_p
            if o_all != n_all:
                all_deltas.extend((n_all, -o_all))
            if o_bkt != n_bkt:
                if o_bkt is not None:
                    bkt_d.setdefault(o_bkt[0], []).append(-o_bkt[1])
                if n_bkt is not None:
                    bkt_d.setdefault(n_bkt[0], []).append(n_bkt[1])
            if o_roll != n_roll:
                if o_roll is not None:
                    roll_d.setdefault(o_roll[:5], []).append(-o_roll[5])
                if n_roll is not None:
                    roll_d.setdefault(n_roll[:5], []).append(n_roll[5])
            if o_toks != n_toks:
                for b, tk, tc in o_toks:
                    k = (b, "t", tk)
                    meta_d[k] = meta_d.get(k, 0) - tc
                for b, tk, tc in n_toks:
                    k = (b, "t", tk)
                    meta_d[k] = meta_d.get(k, 0) + tc
            if o_rel != n_rel:
                if o_rel is not None:
                    k = (o_rel[0], "r", o_rel[1])
                    meta_d[k] = meta_d.get(k, 0) - 1
                if n_rel is not None:
                    k = (n_rel[0], "r", n_rel[1])
                    meta_d[k] = meta_d.get(k, 0) + 1
        all_delta = _dec_sum(all_deltas) if all_deltas else Decimal("0")
        if all_delta:
            all_time = _dec_sum((all_time, all_delta))
            if all_time < 0:
                _rebuild_spend_agg(self.db, drive, after.seq)
                return
        for b, ds in bkt_d.items():
            if not (delta := _dec_sum(ds)):
                continue
            row_b = self.db.execute("select total from spend_bucket where drive = ? and bucket = ?", (drive, b)).fetchone()
            nxt = _dec_sum((Decimal(row_b[0]) if row_b is not None else Decimal("0"), delta))
            if nxt < 0:
                _rebuild_spend_agg(self.db, drive, after.seq)
                return
            if nxt == 0:
                self.db.execute("delete from spend_bucket where drive = ? and bucket = ?", (drive, b))
            else:
                self.db.execute(
                    "insert into spend_bucket values(?,?,?) on conflict(drive, bucket) do update set total=excluded.total",
                    (drive, b, _dec_str(nxt)),
                )
        for rk, ds in roll_d.items():
            if not (delta := _dec_sum(ds)):
                continue
            row_r = self.db.execute(
                "select dollars from spend_roll where drive = ? and bucket = ? and lane = ? and role = ? and model = ? and scope = ?",
                (drive, *rk),
            ).fetchone()
            nxt = _dec_sum((Decimal(row_r[0]) if row_r is not None else Decimal("0"), delta))
            if nxt < 0:
                _rebuild_spend_agg(self.db, drive, after.seq)
                return
            if nxt == 0:
                self.db.execute(
                    "delete from spend_roll where drive = ? and bucket = ? and lane = ? and role = ? and model = ? and scope = ?",
                    (drive, *rk),
                )
            else:
                self.db.execute(
                    "insert into spend_roll values(?,?,?,?,?,?,?) "
                    "on conflict(drive, bucket, lane, role, model, scope) do update set dollars=excluded.dollars",
                    (drive, *rk, _dec_str(nxt)),
                )
        for mk, dc in meta_d.items():
            if not dc:
                continue
            row_m = self.db.execute(
                "select count from spend_meta where drive = ? and bucket = ? and kind = ? and k = ?",
                (drive, *mk),
            ).fetchone()
            nxt_c = (int(row_m[0]) if row_m is not None else 0) + dc
            if nxt_c < 0:
                _rebuild_spend_agg(self.db, drive, after.seq)
                return
            if nxt_c == 0:
                self.db.execute(
                    "delete from spend_meta where drive = ? and bucket = ? and kind = ? and k = ?",
                    (drive, *mk),
                )
            else:
                self.db.execute(
                    "insert into spend_meta values(?,?,?,?,?) "
                    "on conflict(drive, bucket, kind, k) do update set count=excluded.count",
                    (drive, *mk, nxt_c),
                )
        if all_delta or after.seq != agg_seq:
            self.db.execute(
                "update spend_agg set seq = ?, all_time = ? where drive = ?",
                (after.seq, _dec_str(all_time), drive),
            )

    def persist(
        self,
        before: State,
        after: State,
        sent: Sent,
        *,
        full: bool = False,
        refresh: Mapping[str, Mapping[str, str]] | None = None,
    ) -> None:
        on, d = self._on
        upserts, gone, ids, meta_rows = self._diff(before, after, sent, full, refresh)
        spend_base = self._spend_sync_base(d[0], before, after, ids, full) if d else None
        if full:
            self.db.execute(f"delete from subjects where {on}1", d)
            self.db.execute(f"delete from state where {on}key like 'sent:%'", d)
            if d:
                self.db.execute("delete from refs where drive = ?", d)
        if upserts:
            self.db.executemany(DRIVE_SUB if d else UPSERT_SUB, upserts)
        if gone:
            self.db.executemany(f"delete from subjects where {on}id = ?", gone)
        if d and (full or after.subjects is not before.subjects):
            self._sync_refs(d[0], before.subjects, after.subjects, ids, full)
        if d:
            self._sync_task_agg(d[0], before, after, ids, full)
            self._sync_spend_agg(d[0], after, spend_base)
        self.db.executemany(DRIVE_META if d else UPSERT_META, meta_rows)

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
        on, d = self._on
        return baselines(self.db.execute(f"select key, value from state where {on}key like 'sent:%' order by rowid", d))

    def answer_request(self, request_id: str) -> tuple[int, str, dict[str, Any]] | None:
        on, d = self._on
        q = f"select seq, subject, data from events where {on}kind = 'decision.answered' and json_extract(data, '$.request_id') = ? order by seq limit 1"
        row = self.db.execute(q, (*d, request_id)).fetchone()
        return (row[0], row[1], json.loads(row[2])) if row else None

    def receipt(self, prefix: str, request_id: str) -> dict[str, Any] | None:
        on, d = self._on
        found = self.db.execute(f"select value from state where {on}key = ?", (*d, f"{prefix}:{request_id}")).fetchone()
        return json.loads(found[0]) if found else None

    def receipts(self, prefix: str) -> list[dict[str, Any]]:
        on, d = self._on
        rows = self.db.execute(f"select value from state where {on}key >= ? and key < ?", (*d, f"{prefix}:", f"{prefix};")).fetchall()
        return [json.loads(r[0]) for r in rows]

    def steer_receipt(self, request_id: str) -> dict[str, Any] | None:
        return self.receipt("steer", request_id)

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
        self,
        state: State,
        at: float,
        rows: Sequence[Row],
        *,
        done: str | None = None,
        queued: int | None = None,
        build: Callable[[int], Mapping[str, Any]] | None = None,
    ) -> tuple[State, Outbox, list[Event]]:
        if not rows:
            return state, [], []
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
                    seq = self.next_seq(cur.seq)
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
                    self.db.execute(f"insert into events values(?,{qs}?,?,?,?)", (seq, *d, at, kind, subject, encoded))
                    if idx_drive:
                        self.db.execute(INDEX, (seq, idx_drive, encoded))
                    if step_box:
                        self.db.executemany(
                            f"insert into outbox values({qs}?,?,?)",
                            [(*d, i, e.kind, json.dumps(e.data)) for i, e in step_box],
                        )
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
                if done is not None:
                    self.db.execute(f"delete from outbox where {on}id = ?", (*d, done))
                if queued is not None:
                    self.db.execute(f"delete from inbox where {on}id = ?", (*d, queued))
                self.persist(state, cur, sent_map)
                if d:
                    routed = self._route_refs(d[0], cur.seq, state, cur)
        finally:
            if mb_tok is not None:
                meta.MAILBOX.reset(mb_tok)
            meta.DRIVE.reset(tok)
        self.routed = routed
        return cur, box, evs

    def append(
        self,
        state: State,
        at: float,
        kind: str,
        subject: str,
        data: Mapping[str, Any],
        done: str | None = None,
        queued: int | None = None,
        *,
        build: Callable[[int], Mapping[str, Any]] | None = None,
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
        self.store, self.drive, self._on, self.path, self.db = store, drive, ("drive = ? and ", (drive,)), store.path, store.db

    def replay(self, *, rebuild: bool = False) -> State:
        return self.store.load(self.drive)

    def _append_rows(
        self, state: State, at: float, rows: Sequence[Row], **kw: Any
    ) -> tuple[State, Outbox, list[Event]]:
        if self.store.inert(self.drive):
            raise StateError(f"drive {self.drive} is inert")
        if self.store.paused(self.drive) and not (len(rows) == 1 and rows[0][0] == "drive.resumed"):
            raise StateError(f"drive {self.drive} is paused")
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
        target = _ro_uri(self.path) if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
            cols = {r[1] for r in self.db.execute("pragma table_info(events)")}
            if cols and "drive" not in cols:
                self.db.close()
                raise StateError(f"{self.path} is a legacy single-log DB; transfer it explicitly with carry()")
            if self.fenced():
                self.db.close()
                raise StateError(f"{self.path} is fenced after carry_back and cannot be opened for writing")
            self.db.executescript(DRIVE_SCHEMA)
            self._ensure_aggs()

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
        if not (t_ready or s_ready):
            return
        self.db.execute("begin immediate")
        with self.db:
            for dr, seq_n in t_ready:
                _rebuild_task_agg(self.db, dr, seq_n)
            for dr, seq_n in s_ready:
                _rebuild_spend_agg(self.db, dr, seq_n)

    _committed, _tx = Log._committed, Log._tx

    def fenced(self) -> bool:
        return bool(self.db.execute(FENCE_CHECK).fetchone())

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

    def deadlines(self, drive: str) -> list[tuple[float, str]]:
        return [] if self.paused(drive) else clock.deadlines(self.load(drive))

    def owner(self, id: str) -> str:
        match self.db.execute("select drive from subjects where id = ?", (id,)).fetchall():
            case [(drive,)]:
                return drive
        raise KeyError(id)

    def run_drives(self, run_id: str) -> list[tuple[str, dict[str, Any]]]:
        q = "select drive, data from subjects where id = ? and kind = 'Run'"
        return [(dr, json.loads(raw)) for dr, raw in self.db.execute(q, (run_id,))]

    def subject_drives(self, id: str) -> list[tuple[str, str]]:
        return [(dr, kind) for dr, kind in self.db.execute("select drive, kind from subjects where id = ?", (id,))]

    def load(self, drive: str) -> State:
        loaded, saved, current, _ = load_state(self.db, drive)
        if loaded is not None and saved != current and not self.readonly:
            with self._tx():
                self.persist(drive, State(), loaded, {})
        return State() if loaded is None else loaded

    def fill(self, batch: int = 1000, *, steps: int | None = None) -> int:
        _fail(self.fenced(), f"{self.path} is fenced after carry_back")
        filled, done_steps = 0, 0
        marks = self.db.execute("select drive, value from state where key = 'search.below' order by drive").fetchall()
        for dr, raw in marks:
            below = json.loads(raw)
            while below > 1 and (steps is None or done_steps < steps):
                rows = self.db.execute(
                    "select seq, data from events where drive = ? and seq < ? order by seq desc limit ?",
                    (dr, below, batch),
                ).fetchall()
                done_steps += 1
                with self._tx():
                    if rows:
                        self.db.executemany(INDEX, [(seq, f"\x1f{dr}\x1f", data) for seq, data in rows])
                    if len(rows) < batch or rows[-1][0] <= 1:
                        self.db.execute("delete from state where drive = ? and key = 'search.below'", (dr,))
                        below = 0
                    else:
                        below = rows[-1][0]
                        self.db.execute(DRIVE_META, (dr, "search.below", json.dumps(below)))
                filled += len(rows)
                if not rows:
                    break
        if marks or (steps is not None and done_steps >= steps):
            return filled
        query = "select seq, drive, data from events where seq not in (select rowid from search) order by seq desc limit ?"
        while (steps is None or done_steps < steps) and (rows := self.db.execute(query, (batch,)).fetchall()):
            done_steps += 1
            found = [(seq, f"\x1f{dr}\x1f", data) for seq, dr, data in rows]
            with self._tx():
                self.db.executemany(INDEX, found)
            filled += len(found)
        return filled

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

    def __getattr__(self, name: str) -> Any:
        if name in (
            "events",
            "sent",
            "persist",
            "append",
            "enqueue",
            "queued",
            "replace_queued",
            "pending",
            "drop",
            "page",
            "search",
            "last_at",
            "seq_at",
            "answer_request",
            "receipt",
            "receipts",
            "steer_receipt",
            "spend_total",
            "has_finished_runs",
            "finished_runs_page",
            "archived_citations",
        ):
            return lambda drive, *a, **kw: getattr(self.of(drive), name)(*a, **kw)
        raise AttributeError(name)


def carry(
    legacy: Log,
    store: DriveLog,
    lanes: Mapping[str, str],
    *,
    archive: str = "archive",
    paused: bool | Collection[str] = False,
    close: Collection[str] | Mapping[str, str] = (),
    rulings: Mapping[str, str | Collection[str]] | None = None,
    assign: Mapping[str, str] | None = None,
    at: float | None = None,
    export: Path | str | None = None,
) -> CarryReport:
    """Transfer a legacy log into drive-scoped stores via an explicit lane -> main-ask mapping (one lane, one drive)."""
    from . import context, spend
    from .changes import Change
    from .intake import REDELIVERY, Follower, Heard, Transport
    from .model import Record

    if not archive:
        raise StateError("archive name must be non-empty")
    state, raw = read_state(legacy), dict(legacy.db.execute("select id, data from subjects"))
    lane_drive: dict[str, str] = {}
    for ln, drv in lanes.items():
        if not ln or not drv or drv == archive or not isinstance(state.subjects.get(drv), Ask):
            raise StateError(f"invalid lane mapping: {ln!r} -> {drv!r}")
        lane_drive[ln] = drv
    for ln, drv in lane_drive.items():
        if (a_ln := state[drv].lane) in lane_drive and lane_drive[a_ln] != drv:
            raise StateError(f"lane {ln} maps to {drv}, whose lane {a_ln} maps to {lane_drive[a_ln]}")
    active_drives = tuple(sorted(set(lane_drive.values())))
    active_set = set(active_drives)

    def norm(ref: str) -> str:
        if (target := lane_drive.get(ref, ref)) not in active_set and target != archive:
            raise StateError(f"unknown target drive {ref!r}")
        return target

    assign_map = {k: norm(v) for k, v in (assign or {}).items()}
    paused_set = (
        set(active_drives) if paused is True else set() if paused is False else {norm(x) for x in paused} - {archive}
    )
    close_map = dict(close) if isinstance(close, Mapping) else dict.fromkeys(close, "explicitly closed on carry")
    if bad_close := [aid for aid in close_map if not isinstance(state.subjects.get(aid), Ask)]:
        raise StateError(f"cannot close {bad_close[0]}: not an ask")
    open_close, closed_items = {aid for aid in close_map if state[aid].open}, list[dict[str, Any]]()
    if open_close:
        zero_ev = dict.fromkeys(("open_tasks", "open_decisions", "open_changes", "open_runs", "open_posts"), 0)
        zero_ev |= {"open_children": 0, "explicit": True}
        for aid in sorted(open_close):
            live_work = (
                [
                    s.id
                    for s in state.subjects.values()
                    if s.open and isinstance(s, Task | Decision | Change) and s.ask == aid
                ]
                + [r.id for r in state.live(Run) if r.about == aid or aid in r.asks or spend.ask_of(state, r.id) == aid]
                + [
                    s.id
                    for s in state.subjects.values()
                    if s.open and type(s).__name__ in ("Post", "Page") and s.about == aid
                ]
                + [a.id for a in state.live(Ask) if a.parent == aid and a.id not in open_close]
            )
            if live_work:
                raise StateError(f"cannot close {aid}: still has open work ({', '.join(sorted(live_work)[:10])})")
            row_ev = {"id": aid, "lane": state[aid].lane, "reason": close_map[aid], "evidence": dict(zero_ev)}
            closed_items.append(row_ev)
        updates: list[Subject] = [
            dataclasses.replace(state[a], wait=None, front=None, stopped=state[a].stopped or close_map[a])
            for a in open_close
        ]
        updates += [dataclasses.replace(ln, asks=ln.asks - open_close) for ln in state.of(Lane) if ln.asks & open_close]
        state = state.put(*updates)

    budget_sub: Any = s if type(s := state.subjects.get("budget")).__name__ == "Budget" else None
    memo: dict[str, frozenset[str]] = {}

    def resolve_refs(refs: Iterable[Any]) -> frozenset[str]:
        for ref in refs:
            group = (ref,) if isinstance(ref, str) else ref if isinstance(ref, frozenset | tuple | list) else ()
            if found := frozenset().union(*(resolve_id(i) for i in group if isinstance(i, str))):
                return found
        return frozenset()

    def resolve_run(r: Run) -> frozenset[str]:
        if r.asks:
            ds = frozenset().union(*(resolve_id(a) for a in r.asks))
            return active if (active := ds - {archive}) else ds
        if not isinstance(state.subjects.get(r.about), Lane):
            if (aid := spend.ask_of(state, r.about)) and (ds := resolve_id(aid)):
                return ds
            if ds := resolve_id(r.about):
                return ds
        elif r.about in lane_drive or r.about in state.subjects:
            return frozenset({lane_drive.get(r.about, archive)})
        return frozenset({lane_drive.get(r.lane, archive)}) if r.lane is not None else frozenset()

    def pick_one(ds: Collection[str], what: str) -> tuple[str | None, str]:
        active = sorted(set(ds) - {archive})
        if len(active) == 1:
            return active[0], ""
        if len(active) > 1:
            return None, f"{what} is ambiguous across drives {', '.join(active)}"
        return None, f"{what} belongs to closed history" if archive in ds else f"{what} has no active drive"

    def cleanup_drive(lane_id: str | None) -> str | None:
        seen_lns, cur = set[str](), lane_id
        while cur and cur not in seen_lns:
            seen_lns.add(cur)
            if cur in lane_drive:
                return lane_drive[cur]
            ln = state.subjects.get(cur)
            cur = ln.cleanup_owner if isinstance(ln, Lane) and ln.stopped is not None else None
        return None

    def run_owner(r: Run) -> frozenset[str]:
        if len(active := resolve_id(r.id) - {archive}) == 1:
            return active
        return frozenset({lane_drive[r.lane]}) if r.lane in lane_drive else frozenset()

    def resolve_release(rel_id: str, stream: str = "") -> tuple[str | None, str]:
        rid = rel_id.removeprefix("release-")
        if len(active := resolve_id(rid) - {archive}) == 1:
            return next(iter(active)), ""
        r = state.subjects.get(rid)
        if isinstance(r, Run):
            if r.lane in lane_drive:
                return lane_drive[r.lane], ""
            if cd := cleanup_drive(r.lane) or (
                cleanup_drive(r.about) if isinstance(state.subjects.get(r.about), Lane) else None
            ):
                return cd, ""
            if r.workspace and (
                ds := frozenset().union(*(run_owner(o) for o in state.of(Run) if o.workspace == r.workspace))
            ):
                return pick_one(ds, f"workspace {r.workspace}")
        if stream and (ds := frozenset().union(*(run_owner(o) for o in state.of(Run) if o.stream == stream))):
            return pick_one(ds, f"stream for {rel_id}")
        if rid and (not isinstance(r, Run) or not r.lane):
            q = legacy.db.execute("select data from events where subject = ?", (rid,))
            if ds := frozenset().union(*(resolve_refs(json.loads(d).get(f) for f in OWNING) - {archive} for (d,) in q)):
                return pick_one(ds, f"run {rid} events")
        if isinstance(r, Run):
            ln = r.lane or (r.about if isinstance(state.subjects.get(r.about), Lane) else "")
            co = getattr(state.subjects.get(ln), "cleanup_owner", None) if ln else None
            msg = f"closed lane {ln}" + (f" (cleanup_owner={co})" if co else "") if ln else f"unowned run {rid}"
            return None, msg
        return None, f"unknown run {rid}"

    def resolve_id(id: str) -> frozenset[str]:
        if id in assign_map or id in lane_drive or id in active_set:
            return frozenset({assign_map.get(id, lane_drive.get(id, id))})
        if id in memo:
            return memo[id]
        if id.startswith("release-"):
            rel = state.subjects.get(id)
            dest, _ = resolve_release(id, rel.stream if hasattr(rel, "stream") else "")
            return frozenset({dest}) if dest else resolve_id(id.removeprefix("release-"))
        if not (s := state.subjects.get(id)) or isinstance(s, Lane | Ruling) or s is budget_sub:
            return frozenset()
        memo[id] = frozenset()
        ln = getattr(s, "lane", None)
        found = (
            resolve_run(s)
            if isinstance(s, Run)
            else frozenset({lane_drive.get(ln, archive)})
            if ln is not None
            else resolve_refs(getattr(s, f, None) for f in OWNING)
        )
        if not found and type(s).__name__ == "Defect":
            found = frozenset({lane_drive.get(spend.META, archive)})
        memo[id] = found
        return found

    skip_open = frozenset({"Follower", "Transport", "Heard", "Hold", "Defect"})
    if unmapped := sorted(
        f"{s.id} (lane {ln})" if (ln := getattr(s, "lane", None)) else s.id
        for s in state.subjects.values()
        if s.open and not isinstance(s, Lane | Ruling) and s is not budget_sub
        and type(s).__name__ not in skip_open and len(resolve_id(s.id) - {archive}) != 1
    ):
        raise StateError(f"{len(unmapped)} open subjects have no single mapped drive: {', '.join(unmapped[:20])}")

    kept, homes, home_why = list[tuple[str, str, str, str]](), dict[str, str](), dict[str, str]()
    for s in state.subjects.values():
        if s is budget_sub or isinstance(s, Ruling | Follower | Heard):
            continue
        if isinstance(s, Lane):
            homes[s.id] = lane_drive.get(s.id, archive)
            if s.id not in lane_drive:
                home_why[s.id] = "closed lane"
                kept.append((archive, s.id, "closed lane", raw.get(s.id) or row(s)[2]))
            continue
        ds = resolve_id(s.id)
        if len(active := ds - {archive}) == 1:
            homes[s.id] = next(iter(active))
        else:
            why_s = (
                f"cross-lane: {' '.join(sorted(active))}"
                if active
                else "closed ask"
                if s.id in open_close
                else "closed history"
                if archive in ds
                else "unowned"
            )
            homes[s.id], home_why[s.id] = archive, why_s
            kept.append((archive, s.id, why_s, raw.get(s.id) or row(s)[2]))

    def ref_drive(ref: str) -> str | None:
        if not ref:
            return None
        if ref in active_set or ref in lane_drive or ref in homes:
            return lane_drive.get(ref, homes.get(ref, ref))
        return homes[f] if (f := named(state, ref)) and f in homes else None

    ruling_runs = {
        f"ruling-{seq}": homes[run]
        for seq, data in legacy.db.execute("select seq, data from events where kind = 'ruling'")
        if isinstance(run := json.loads(data).get("run"), str) and isinstance(state.subjects.get(run), Run)
    }
    ruling_override, ruling_targets, unplaceable = rulings or {}, dict[str, tuple[str, ...]](), list[dict[str, Any]]()
    for r in sorted(state.of(Ruling), key=lambda x: (x.at, x.id)):
        targets, reason = (), ""
        if r.id in ruling_override:
            vals = (v,) if isinstance(v := ruling_override[r.id], str) else tuple(v)
            res = tuple(sorted({norm(x) for x in vals}))
            if len(res) > 1 and archive in res:
                raise StateError(f"ruling {r.id} cannot target both archive and active drives")
            targets, reason = ((), "explicitly archived") if res == (archive,) else (res, "")
        elif r.id in assign_map:
            targets, reason = ((), "explicitly archived") if (d := assign_map[r.id]) == archive else ((d,), "")
        elif (exact := ref_drive(r.scope)) in active_set:
            targets = (exact,)
        elif exact is None and (
            toks := {lane_drive.get(t, t) for t in TOKEN.findall(r.scope) if t in lane_drive or t in active_set}
        ):
            targets = tuple(sorted(toks))
        elif (src := ref_drive(r.source)) in active_set:
            targets = (src,)
        elif (run_home := ruling_runs.get(r.id)) in active_set:
            targets = (run_home,)
        else:
            src_why = f"closed source: {r.source}" if src == archive else "unowned"
            reason = f"closed scope: {r.scope}" if exact == archive else src_why
        ruling_targets[r.id] = targets
        if not targets:
            home_why[r.id] = reason
            kept.append((archive, r.id, reason, raw.get(r.id) or row(r)[2]))
            first = next((ln.strip() for ln in r.words.splitlines() if ln.strip()), "")
            unplaceable.append({"id": r.id, "time": r.at, "first_line": first, "reason": reason})

    made, made_judge = dict[int, list[str]](), dict[int, list[str]]()
    for id, s in state.subjects.items():
        if m := CREATED.match(id):
            (made_judge if isinstance(s, Run) and s.role == "judge" else made).setdefault(int(m[1]), []).append(id)

    by_mail = {f"cci:{a.mail}": a for a in state.of(Ask) if a.mail}
    mail_drive = {sid: d for sid, a in by_mail.items() if a.open and (d := homes.get(a.id)) in active_set}
    outbox_event_dest: dict[int, str] = {}

    def event_drive(seq: int, kind: str, subject: str, data: Mapping[str, Any]) -> tuple[str, str]:
        if (lbl := f"event {seq}") in assign_map:
            return assign_map[lbl], ""
        if kind == "ruling" and (rid := f"ruling-{seq}") in ruling_targets:
            ts = ruling_targets[rid]
            if len(ts) == 1:
                return ts[0], ""
            return archive, f"multi-lane: {' '.join(ts)}" if ts else home_why.get(rid, "unowned")
        if kind == "cci.record" and subject in mail_drive:
            return mail_drive[subject], ""
        if kind == "config.merged" and spend.META in lane_drive:
            return lane_drive[spend.META], ""
        if kind in ("budget.configured", "daemon.started", "host.woke") or kind.startswith(("transport.", "cci.")):
            return archive, "global"
        if created := made.get(seq) or made_judge.get(seq) or ():
            if ds := {homes[i] for i in created if i in homes}:
                if len(active := ds - {archive}) == 1:
                    return next(iter(active)), ""
                return archive, f"cross-lane: {' '.join(sorted(active))}" if active else "closed history"
        if subject in homes:
            return homes[subject], home_why.get(subject, "") if homes[subject] == archive else ""
        ds = frozenset().union(*(resolve_refs([data.get(f)]) for f in OWNING))
        if len(active := ds - {archive}) == 1:
            return next(iter(active)), ""
        if seq in outbox_event_dest:
            return outbox_event_dest[seq], ""
        why_e = (
            f"cross-lane: {' '.join(sorted(active))}" if active else "closed history" if archive in ds else "unowned"
        )
        return archive, why_e

    legacy_outbox = legacy.db.execute("select id, kind, data from outbox order by rowid").fetchall()
    ctx_lanes = [(ln, *context.split_context(ln.context)) for ln in state.of(Lane) if ln.context]

    def path_drives(repo_name: str, paths: Iterable[Any]) -> frozenset[str]:
        return frozenset(
            lane_drive.get(ln.id, archive)
            for p in paths
            if isinstance(p, str) and p
            for ln, r, b in ctx_lanes
            if r == repo_name and (p == b or p.startswith(f"{b}/"))
        )

    pr_drives: dict[tuple[str, int], set[str]] = {}
    if any(k in ("context.read", "context.pr") for _, k, _ in legacy_outbox):
        for rec in state.of(Record):
            if rec.pr is not None:
                rname = rec.repo or (
                    context.split_context(ln.context)[0]
                    if rec.lane and isinstance(ln := state.subjects.get(rec.lane), Lane) and ln.context
                    else ""
                )
                if rname:
                    pr_drives.setdefault((rname, rec.pr), set()).update(
                        resolve_id(rec.id) or path_drives(rname, (rec.path,))
                    )
        for ch in state.of(Change):
            if ch.repo and ch.number is not None:
                pr_drives.setdefault((ch.repo, ch.number), set()).update(resolve_id(ch.id))
        put_cache: dict[int, frozenset[str]] = {}

        def put_drives(op_id: Any) -> frozenset[str]:
            if not isinstance(op_id, str) or not op_id.startswith("ctx-op-"):
                return frozenset()
            if (ds := resolve_id(op_id)) or not (raw_s := op_id.removeprefix("ctx-op-")).isdigit():
                return ds
            if (pseq := int(raw_s)) not in put_cache:
                ev_r = legacy.db.execute("select subject, data from events where seq = ?", (pseq,)).fetchone()
                put_cache[pseq] = (
                    resolve_id(ev_r[0]) or resolve_refs(json.loads(ev_r[1]).get(f) for f in OWNING)
                    if ev_r
                    else frozenset()
                )
            return put_cache[pseq]

        for ev_sub, ev_raw in legacy.db.execute(
            "select subject, data from events where kind in ('context.written', 'context.failed')"
        ):
            ed = json.loads(ev_raw)
            rname, raw_pr = ed.get("repo"), ed.get("pr")
            tail = "" if raw_pr is None else str(raw_pr).rstrip("/").rpartition("/")[2]
            if isinstance(rname, str) and rname and tail.isdigit() and (
                ds := resolve_refs((ed.get("lane"), ev_sub, ed.get("id"), ed.get("ids")))
                or put_drives(ed.get("op") or ed.get("op_id"))
                or path_drives(rname, (ed.get("path"), *(ed.get("paths") or ())))
            ):
                pr_drives.setdefault((rname, int(tail)), set()).update(ds)

    def resolve_context(data: Mapping[str, Any]) -> tuple[str | None, str]:
        op = state.subjects.get(op_id) if isinstance(op_id := data.get("op"), str) else None
        ln_id = data.get("lane") or (op.lane if isinstance(op, context.Pending) else None)
        if isinstance(ln_id, str) and ln_id:
            return (lane_drive[ln_id], "") if ln_id in lane_drive else (None, f"closed lane {ln_id}")
        if isinstance(op, context.Pending) and (ds := resolve_refs(([op.record, *(r for r, _ in op.records)],))):
            return pick_one(ds, f"pending op {op.id}")
        repo_name = data.get("repo") or (op.repo if isinstance(op, context.Pending) else "")
        if not isinstance(repo_name, str) or not repo_name:
            return None, "missing context repo"
        if type(num := data.get("number")) is int and (ds := pr_drives.get((repo_name, num))):
            return pick_one(ds, f"PR {repo_name}#{num}")
        if isinstance(base := data.get("base"), str) and base:
            b = base.strip("/")
            if ds := {lane_drive.get(ln.id, archive) for ln, r, lb in ctx_lanes if r == repo_name and lb == b}:
                return pick_one(ds, f"context {repo_name}:{b}")
        if isinstance(proj := data.get("project"), str) and proj:
            if ds := {
                lane_drive.get(ln.id, archive) for ln, r, lb in ctx_lanes if r == repo_name and Path(lb).name == proj
            }:
                return pick_one(ds, f"context project {repo_name}:{proj}")
        if isinstance(op, context.Pending) and op.path and (ds := path_drives(repo_name, (op.path,))):
            return pick_one(ds, f"context path {repo_name}:{op.path}")
        active_repo = sorted({lane_drive[ln.id] for ln, r, _ in ctx_lanes if r == repo_name and ln.id in lane_drive})
        if len(active_repo) == 1:
            return active_repo[0], ""
        return None, (
            f"repo {repo_name} is shared by active drives {', '.join(active_repo)}"
            if active_repo
            else f"no active drive binds context repo {repo_name}"
        )

    outbox_plan, outbox_archived = list[tuple[str, str, str, str]](), list[tuple[str, str, str, str]]()
    outbox_sub_dest, outbox_ev_drives, unresolved_outbox = dict[str, str](), dict[int, set[str]](), list[str]()
    for oid, kind, raw_data in legacy_outbox:
        if kind in LISTENER_OUTBOX:
            outbox_archived.append((archive, f"outbox {oid}", "archived outbox", raw_data))
            continue
        data = json.loads(raw_data)
        head = oid.split(".", 1)[0]
        oseq = int(head) if head.isdigit() else None
        explicit_keys = (
            f"outbox {oid}",
            *(k for k in (data.get("op"), data.get("release")) if isinstance(k, str)),
            *((f"event {oseq}",) if oseq is not None else ()),
        )
        explicit = next((assign_map[k] for k in explicit_keys if k in assign_map), None)
        dest, why_o = None, ""
        if explicit is not None:
            if explicit == archive:
                outbox_archived.append((archive, f"outbox {oid}", "explicitly archived", raw_data))
                continue
            dest = explicit
        elif kind == "config.fetch":
            dest = lane_drive.get(spend.META)
            why_o = "" if dest else f"{spend.META} is not mapped"
        elif kind in ("context.read", "context.pr"):
            dest, why_o = resolve_context(data)
        elif kind == "host.release":
            rel_id = data.get("release") if isinstance(data.get("release"), str) else ""
            stream = data.get("stream") if isinstance(data.get("stream"), str) else ""
            dest, why_o = resolve_release(rel_id, stream)
        else:
            ds = resolve_refs(data.get(f) for f in (*OWNING, "post", "op"))
            if len(active := ds - {archive}) == 1:
                dest = next(iter(active))
            elif len(active) > 1:
                why_o = f"ambiguous across drives {', '.join(sorted(active))}"
            elif oseq is not None and (
                ev_row := legacy.db.execute("select kind, subject, data from events where seq = ?", (oseq,)).fetchone()
            ):
                edest, ewhy = event_drive(oseq, ev_row[0], ev_row[1], json.loads(ev_row[2]))
                dest, why_o = (edest, "") if edest != archive else (None, ewhy or "archived event")
            else:
                why_o = "closed history" if archive in ds else "unowned"
        if dest is None:
            if kind in ("config.fetch", "context.read"):
                outbox_archived.append((archive, f"outbox {oid}", f"refetch on demand: {why_o}", raw_data))
                continue
            tags = ", ".join(
                f"{k}={data[k]!r}"
                for k in ("base", "repo", "number", "release", "op", "lane")
                if data.get(k) is not None
            )
            info = f"{kind}, {tags}" if tags else kind
            hint = f"assign={{'outbox {oid}': '<drive-or-{archive}>'}}"
            unresolved_outbox.append(f"outbox {oid} ({info}): {why_o}; map its owner or pass {hint}")
            continue
        outbox_plan.append((dest, oid, kind, raw_data))
        if oseq is not None:
            outbox_ev_drives.setdefault(oseq, set()).add(dest)
        for sid_key in ("op", "release"):
            if isinstance(sid := data.get(sid_key), str) and sid in state.subjects and homes.get(sid) == archive:
                outbox_sub_dest[sid] = dest
    if unresolved_outbox:
        raise StateError(
            f"{len(unresolved_outbox)} pending outbox actions have no single mapped drive: "
            f"{'; '.join(unresolved_outbox[:20])}"
        )
    if outbox_sub_dest:
        for sid, dest in outbox_sub_dest.items():
            homes[sid] = dest
            home_why.pop(sid, None)
        moved_sids = set(outbox_sub_dest)
        kept = [row_k for row_k in kept if row_k[1] not in moved_sids]
    outbox_event_dest.update({s: next(iter(ds)) for s, ds in outbox_ev_drives.items() if len(ds) == 1})

    if at is None:
        ev_max = legacy.db.execute("select max(at) from events").fetchone()[0]
        times = (ev_max, *(t for r in state.of(Run) for t in (r.finished, r.started)), *(h.at for h in state.of(Heard)))
        at = max((t for t in times if t is not None), default=0.0)

    legacy_usd, archive_usd, by_drive_usd = Decimal("0"), Decimal("0"), dict.fromkeys(active_drives, Decimal("0"))
    moved_charges: list[dict[str, Any]] = []
    for r in sorted(state.of(Run), key=lambda x: x.id):
        amt, dest = _dec(r.dollars), homes[r.id]
        legacy_usd += amt
        if dest == archive:
            archive_usd += amt
        else:
            by_drive_usd[dest] += amt
        if amt > 0:
            own_ask, lane_dest, why_m = spend.ask_of(state, r.id), lane_drive.get(r.lane) if r.lane else None, ""
            if dest == archive:
                why_m = home_why.get(r.id, "archived")
            elif own_ask is not None and (own_ask != dest or (r.lane is not None and lane_dest != dest)):
                tail = f" (was lane {r.lane})" if r.lane else ""
                why_m = (
                    f"owning ask {own_ask} on mapped lane {r.lane} -> {dest}"
                    if lane_dest == dest
                    else f"follows owning ask {own_ask} -> {dest}{tail}"
                )
            elif own_ask is None:
                why_m = f"lane {r.about if isinstance(state.subjects.get(r.about), Lane) else r.lane} -> {dest}"
            if why_m:
                moved_charges.append(
                    {"run": r.id, "dollars": r.dollars, "cents": _cents(amt), "ask": own_ask, "lane": r.lane}
                    | {"drive": dest, "why": why_m}
                )

    defects_home = assign_map.get("defects", lane_drive.get(spend.META, archive)) if state.defects else None
    drive_states: dict[str, State] = {}
    for d in active_drives:
        subs = {id: s for id, s in state.subjects.items() if homes.get(id) == d}
        subs |= {r.id: r for r in state.of(Ruling) if d in ruling_targets[r.id]}
        if d in paused_set:
            subs = {
                id: (
                    dataclasses.replace(s, paused=s.paused or "paused")
                    if isinstance(s, Lane)
                    else dataclasses.replace(s, operator_session=None)
                    if isinstance(s, Ask) and s.operator_session is not None
                    else s
                )
                for id, s in subs.items()
            }
        d_def = state.defects if d == defects_home else MappingProxyType({})
        drive_states[d] = sync_lanes(State(), State(MappingProxyType(subs), state.seq, d_def))
    arch_subs = {id: s for id, s in state.subjects.items() if homes.get(id) == archive}
    arch_subs |= {r.id: r for r in state.of(Ruling) if not ruling_targets[r.id]}
    ruling_by_id = {r.id: r for r in state.of(Ruling)}
    cite_refs, cited_by = list[tuple[str, str, str, str]](), dict[str, set[str]]()
    for d in active_drives:
        for sid, s in drive_states[d].subjects.items():
            raw_s = row(s)[2]
            hits = {t for t, _ in doc.REF.findall(raw_s) if t in ruling_by_id}
            hits.update(t for t in CITED_RULING.findall(raw_s) if t in ruling_by_id)
            if isinstance(s, Record):
                hits.update(c for c in s.cites if c in ruling_by_id)
            if isinstance(s, Ruling) and s.supersedes and s.supersedes in ruling_by_id:
                hits.add(s.supersedes)
            hits.discard(sid)
            for rid in sorted(hits):
                if d not in ruling_targets[rid]:
                    cite_refs.append((d, sid, ARCHIVE_REF, rid))
                    cited_by.setdefault(rid, set()).add(d)
    for rid, citers in sorted(cited_by.items()):
        r = ruling_by_id[rid]
        arch_subs[rid] = r
        if ruling_targets[rid]:
            kept.append((archive, rid, f"cited cross-drive by: {' '.join(sorted(citers))}", raw.get(rid) or row(r)[2]))

    legacy_plan = spend.budget(state)
    zone, day = legacy_plan.zone, spend.today(at, legacy_plan.zone)
    legacy_runs = spend.spent(state, at, zone)
    budgets_report: dict[str, Any] = {}
    if active_drives and (budget_sub is not None or any(r.dollars for r in legacy_runs)):
        def_ceil = legacy_plan.ceilings.get("2", float(spend.DEFAULT["ceilings"]["2"]))
        rank_ceil = {rk: float(legacy_plan.ceilings.get(rk, def_ceil)) for rk in ("0", "1", "2")}
        day_wait = Wait(deadline=spend.bounds(at, zone)[1])
        drive_budgets: dict[str, Any] = {}
        for d in active_drives:
            s_d = drive_states[d]
            d_asks = {a.id for a in s_d.of(Ask)}
            ask_ceil = {k: float(v) for k, v in legacy_plan.ceilings.items() if k not in RANKS and k in d_asks}
            ceil_d = rank_ceil | ask_ceil
            has_meta = isinstance(s_d.subjects.get(spend.META), Lane)
            meta_rate, meta_b = (legacy_plan.meta, legacy_plan.meta_base) if has_meta else (0.0, None)
            plan_d = dataclasses.replace(
                legacy_plan, wait=day_wait, ceilings=ceil_d, meta=meta_rate, meta_base=meta_b, scoped=True
            )
            s_d = drive_states[d] = s_d.put(plan_d)
            runs_d, works_d = spend.spent(s_d, at, zone), spend.drives(s_d)
            by_d, adds_d = spend.tally(s_d, runs_d, works_d), spend.raised(s_d.of(spend.Raise), day)

            def rem(k: str) -> float:
                return float(max(Decimal("0"), _dec(spend.ceiling(s_d, k, at, adds_d)) - _dec(by_d.get(k, 0.0))))

            entry: dict[str, Any] = {
                "daily": dict(rank_ceil),
                "ranks": {rk: rem(rk) for rk in ("0", "1", "2")},
                "work": {w: rem(w) for w in sorted(works_d)},
            }
            if has_meta:
                entry["meta"] = rem("meta")
            drive_budgets[d] = entry
        budgets_report = {"day": day, "drives": drive_budgets}
    if budget_sub is not None:
        arch_subs[budget_sub.id] = dataclasses.replace(
            budget_sub,
            wait=None,
            ceilings={"0": 0.0, "1": 0.0, "2": 0.0},
            drive=0.0,
            meta=0.0,
            meta_base=None,
            scoped=True,
        )

    listener_outbox: list[tuple[str, str, str, str]] = []
    transport_targets: tuple[str, ...] = ()
    ctx_drives = tuple(d for d in active_drives if any(ln.context for ln in drive_states[d].of(Lane)))
    for s in sorted(state.of(Follower), key=lambda x: x.id):
        att, is_tr = max(1, s.attempt), isinstance(s, Transport)
        if s.id in assign_map:
            targets = () if (t := assign_map[s.id]) == archive else (t,)
        elif is_tr or (s.id not in by_mail and not s.id.startswith("cci:ccu-") and s.id != "cci:context"):
            targets = active_drives
        else:
            targets = ctx_drives if s.id == "cci:context" else (d,) if (d := mail_drive.get(s.id)) else ()
        if is_tr:
            transport_targets = targets
        if not targets:
            why_l = "explicitly archived" if s.id in assign_map else "closed mail" if s.id in by_mail else "unowned"
            arch_subs[s.id] = s
            kept.append((archive, s.id, why_l, raw.get(s.id) or row(s)[2]))
            continue
        for d in targets:
            cur = s.cursor
            if s.id in by_mail and (a := drive_states[d].subjects.get(by_mail[s.id].id)) is not None:
                cur = max(cur, a.mail_cursor)
                if a.mail_cursor < cur:
                    drive_states[d] = drive_states[d].put(dataclasses.replace(a, mail_cursor=cur))
            sub: Subject = (
                Transport(id=s.id, wait=None, attempt=att, tries=0, up=None)
                if is_tr
                else Follower(id=s.id, wait=None, attempt=att, tries=0, up=None, cursor=cur, anchored=s.anchored or cur > 0)
            )
            eff = ("subscribe", {"attempt": att}) if is_tr else (
                "cci.follow",
                {"drive": s.id.removeprefix("cci:"), "attempt": att},
            )
            drive_states[d] = drive_states[d].put(sub)
            listener_outbox.append((d, f"carry:{d}:{s.id}", eff[0], json.dumps(eff[1])))

    sent_by: dict[str, Sent] = {d: {} for d in (*active_drives, archive)}
    for a, pair in legacy.sent().items():
        sent_by[homes.get(a, assign_map.get(f"sent:{a}", archive))][a] = pair

    chan_drive = {ln.channel: lane_drive[ln.id] for ln in state.of(Lane) if ln.id in lane_drive and ln.channel}
    frame_drive, max_seq_by_drive = dict[str, str](), dict[str, int]()
    store.db.execute("begin immediate")
    with store.db:
        ev_sql = "select seq, at, kind, subject, data from events order by seq"
        for seq, ev_at, kind, subject, data in legacy.db.execute(ev_sql):
            ev_data = json.loads(data)
            dest, why_e = event_drive(seq, kind, subject, ev_data)
            if isinstance(fid := ev_data.get("frame"), str):
                f_dest = dest if dest in active_set else chan_drive.get(ev_data.get("channel") or "", archive)
                if f_dest in active_set or fid not in frame_drive:
                    frame_drive[fid] = f_dest
            if dest == archive and why_e:
                kept.append((archive, f"event {seq}", why_e, data))
            store.db.execute("insert into events values(?,?,?,?,?,?)", (seq, dest, ev_at, kind, subject, data))
            max_seq_by_drive[dest] = seq
        for h in sorted(state.of(Heard), key=lambda x: x.id):
            fid, stale = h.id.removeprefix("heard:"), h.at < at - REDELIVERY
            if h.id in assign_map:
                targets = () if (t := assign_map[h.id]) == archive else (t,)
            elif stale:
                targets = ()
            elif fid in frame_drive:
                targets = (d,) if (d := frame_drive[fid]) in active_set else ()
            else:
                targets = transport_targets
            if not targets:
                why_h = "explicitly archived" if h.id in assign_map else "stale heard" if stale else "closed history"
                arch_subs[h.id] = h
                kept.append((archive, h.id, why_h, raw.get(h.id) or row(h)[2]))
            else:
                for d in targets:
                    drive_states[d] = drive_states[d].put(h)
        if outbox_plan:
            store.db.executemany("insert into outbox values(?,?,?,?)", outbox_plan)
        if listener_outbox:
            store.db.executemany("insert into outbox values(?,?,?,?)", listener_outbox)
        kept.extend(outbox_archived)
        for id, kind, subject, data, frame in legacy.db.execute("select * from inbox order by id"):
            active = (resolve_id(subject) | resolve_refs(json.loads(data).get(f) for f in OWNING)) - {archive}
            if len(active) == 1:
                vals = (id, next(iter(active)), kind, subject, data, frame)
                store.db.execute("insert into inbox values(?,?,?,?,?,?)", vals)
            else:
                kept.append((archive, f"queued {id}", "archived inbox", data))
        for d in active_drives:
            store.persist(d, State(), drive_states[d], sent_by[d], full=True)
        a_def = state.defects if archive == defects_home else MappingProxyType({})
        store.persist(archive, State(), State(MappingProxyType(arch_subs), state.seq, a_def), sent_by[archive], full=True)
        store.db.executemany(
            DRIVE_META,
            [
                (archive, "inert", "true"),
                (archive, "source_log", str(legacy.path)),
                *((d, "search.below", json.dumps(s + 1)) for d, s in max_seq_by_drive.items()),
            ],
        )
        if cite_refs:
            store.db.executemany("insert or ignore into refs values(?,?,?,?)", cite_refs)
        store.db.executemany("insert or replace into carried values(?,?,?,?)", kept)

    drives_usd = sum(by_drive_usd.values(), Decimal("0"))
    total_cents = _cents(drives_usd + archive_usd)
    split = _reconcile_cents({"drives": drives_usd, "archive": archive_usd}, total_cents)
    report = CarryReport(
        drives=active_drives,
        archive=archive,
        paused=tuple(sorted(paused_set)),
        source=str(legacy.path),
        closed_asks={"count": len(closed_items), "ids": [c["id"] for c in closed_items], "items": closed_items},
        unplaceable_rulings=tuple(unplaceable),
        moved_charges=tuple(moved_charges),
        charges={
            "legacy_cents": _cents(legacy_usd),
            "drives_cents": split["drives"],
            "archive_cents": split["archive"],
            "total_cents": total_cents,
            "by_drive_cents": _reconcile_cents(by_drive_usd, split["drives"]),
        },
        budgets=budgets_report,
    )
    if export is not None:
        Path(export).write_text(json.dumps(report.to_dict(), indent=2, sort_keys=True) + "\n")
    return report


def _fail(bad: object, msg: str) -> None:
    if bad:
        raise StateError(msg)


def _source_stamp(db: sqlite3.Connection, tbls: Collection[str]) -> str:
    h = hashlib.sha256()
    for tbl, q in (
        ("events", "select seq, drive, at, kind, subject, data from events order by seq, drive"),
        ("subjects", "select drive, id, kind, data from subjects order by drive, id"),
        ("state", "select drive, key, value from state order by drive, key"),
        ("outbox", "select drive, id, kind, data from outbox order by drive, id"),
        ("inbox", "select id, drive, kind, subject, data, frame from inbox order by id"),
        ("carried", "select drive, row, why, data from carried order by drive, row"),
        ("heard", "select frame from heard order by frame"),
        ("deliveries", "select id, repo, guid, data from deliveries order by id"),
        ("unclaimed", "select frame, kind, subject, data, at, sent from unclaimed order by frame"),
    ):
        if tbl not in tbls:
            continue
        h.update(tbl.encode() + b"\0")
        for r in db.execute(q):
            h.update(json.dumps(r, separators=(",", ":")).encode() + b"\n")
    return h.hexdigest()


def _write_private_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    raw = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode()
    try:
        fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            os.write(fd, raw)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _load_budget_config(config_path: Path | str | None) -> dict[str, Any]:
    if config_path is None:
        return {}
    try:
        raw = tomllib.loads(Path(config_path).read_text())
    except (OSError, ValueError) as e:
        raise StateError(
            f"OLD {OLD_RETURN_SHA} startup proof failed before activation: cannot read config {config_path}: {e}"
        ) from e
    return dict(b) if isinstance(b := raw.get("budget"), Mapping) else {}


def _prove_old_startup(
    staged_tmp: Path,
    *,
    config_path: Path | str | None = None,
    held_ids: Collection[str] = (),
    parked_ids: Collection[str] = (),
    paused_lanes: Collection[str] = (),
    dead_ids: Collection[str] = (),
) -> None:
    repo = Path(__file__).resolve().parent.parent
    budget_cfg = _load_budget_config(config_path)
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="ccu-old-proof-") as td_str:
        td = Path(td_str)
        arc = subprocess.run(["git", "-C", str(repo), "archive", OLD_RETURN_SHA, "cc_unichat"], capture_output=True)
        if arc.returncode != 0:
            detail = arc.stderr.decode(errors="replace").strip() or "commit missing from git object store"
            raise StateError(f"OLD {OLD_RETURN_SHA} startup proof failed before activation: {detail}")
        tar = subprocess.run(["tar", "-x", "-C", str(td)], input=arc.stdout, capture_output=True)
        if tar.returncode != 0:
            raise StateError(f"OLD {OLD_RETURN_SHA} startup proof failed before activation: {tar.stderr.decode(errors='replace').strip()}")
        home_root, state_root, cfg_root = td / "home", td / "xdg-state", td / "xdg-cfg"
        old_home = state_root / "cc-unichat"
        for d in (home_root, old_home, cfg_root / "unichat"):
            d.mkdir(parents=True, exist_ok=True)
        shutil.copy2(staged_tmp, old_home / "log.db")
        (old_home / "config.toml").write_text('owner = "U0"\n')
        env = {k: v for k, v in os.environ.items() if k not in ("CCU_URL", "CCU_RUN", "CCU_RUN_FILE", "CCU_DRIVE")} | {
            "HOME": str(home_root),
            "XDG_STATE_HOME": str(state_root),
            "XDG_CONFIG_HOME": str(cfg_root),
            "CCU_LOG_LOCK": str(old_home / "log.lock"),
        }
        held_set, parked_set, paused_set, dead_list = sorted(held_ids), sorted(parked_ids), sorted(paused_lanes), sorted(dead_ids)
        probe = textwrap.dedent(f"""
            import asyncio, json, sys
            from pathlib import Path
            sys.path.insert(0, {str(td)!r})
            import cc_unichat
            assert Path(cc_unichat.__file__).resolve().is_relative_to(Path({str(td)!r}).resolve())
            from cc_unichat import cci, hosts, intake, reduce, spend
            from cc_unichat.daemon import Daemon
            from cc_unichat.effects import EXECUTORS
            from cc_unichat.log import Log
            from cc_unichat.model import Event, Lane, Run, Task
            from cc_unichat.run import replay_remembering_sent

            pi_cfg = hosts.PROFILES["pi"]
            assert pi_cfg["packages"] == [] and "pi-trial" not in json.dumps(hosts.PROFILES), pi_cfg

            HELD, PARKED, PAUSED, DEAD = set({held_set!r}), set({parked_set!r}), set({paused_set!r}), {dead_list!r}
            BUDGET_CFG = json.loads({json.dumps(budget_cfg)!r})

            async def main() -> None:
                async def inert(*_):
                    await asyncio.Event().wait()
                lg = Log(Path({str(old_home / "log.db")!r}))
                last_at = lg.db.execute("select max(at) from events").fetchone()[0]
                at = max(1000.0, (1000.0 if last_at is None else last_at) + 1.0)
                execs = dict.fromkeys(list(EXECUTORS) + ["cci.follow", "cci.reads", "hear", "publish", "run.check", "run.follow", "run.start", "run.steer", "run.stop", "subscribe"], inert)
                dm = Daemon(lg, execs, replay=replay_remembering_sent, now=lambda: at)
                before_defects = dict(dm.state.defects)
                before_tasks = {{t.id for t in dm.state.of(Task)}}
                dm.started()
                dm.submit("budget.configured", spend.BUDGET, spend.DEFAULT | BUDGET_CFG)
                spend.summary(dm.state, at)
                dm.resume()
                dm.submit("transport.start", intake.TRANSPORT, {{}})
                for drv in cci.drives():
                    dm.submit("cci.start", f"cci:{{drv}}", {{}})
                pre_dead = {{eff.data.get("run", "") for _, eff in lg.pending("run.start")}}
                for rid in DEAD:
                    if isinstance(r := dm.state.subjects.get(rid), Run) and r.open:
                        dm.submit("run.ended", rid, {{"outcome": "lost", "result": "lost: proven dead"}})
                after_dead = {{eff.data.get("run", "") for _, eff in lg.pending("run.start")}} - pre_dead
                sched_ev = Event(dm.state.seq + 1, at, "probe.schedule", "daemon", {{}})
                sched_state, sched_effs = reduce.schedule(dm.state, sched_ev)
                news_effs = []
                for ln in sched_state.of(Lane):
                    if ln.run is None and ln.pending:
                        sched_state, more = reduce.settle(sched_state, ln.id, sched_ev)
                        news_effs.extend(more)
                loop = asyncio.get_running_loop()
                for _ in range(2):
                    tick = loop.create_future()
                    loop.call_soon(tick.set_result, None)
                    await tick
                starts, seen_s, bad_pub, auto_pub = [], set(), [], []
                def record_start(data, *, queued=False, news=False):
                    rid, role, lane, about = data.get("run", ""), data.get("role", ""), data.get("lane", ""), data.get("about", "")
                    key = (rid, role, lane, about)
                    if key in seen_s:
                        return
                    seen_s.add(key)
                    tags = []
                    if rid in HELD:
                        tags.append("held")
                    if rid in after_dead:
                        tags.append("dead_retry")
                    if role == hosts.JOB:
                        tags.append("job")
                    if ".defect-" in str(about) or (str(about).startswith("task-") and about not in before_tasks and lane == hosts.META):
                        tags.append("repair")
                    if lane in PAUSED:
                        tags.append("paused_drive")
                    if news:
                        tags.append("queued_news")
                    elif queued:
                        tags.append("queued_schedule")
                    if not tags:
                        tags.append("unexpected")
                    starts.append({{"run": rid, "role": role, "lane": lane, "about": about, "reasons": tags}})
                def record_pub(data):
                    pid = data.get("post", "")
                    if pid in PARKED:
                        bad_pub.append(pid)
                    elif pid and pid not in auto_pub:
                        auto_pub.append(pid)
                for _oid, eff in lg.pending():
                    if eff.kind == "run.start":
                        record_start(eff.data)
                    elif eff.kind == "publish":
                        record_pub(eff.data)
                for eff in sched_effs:
                    if eff.kind == "run.start":
                        record_start(eff.data, queued=True)
                    elif eff.kind == "publish":
                        record_pub(eff.data)
                for eff in news_effs:
                    if eff.kind == "run.start":
                        record_start(eff.data, news=True)
                    elif eff.kind == "publish":
                        record_pub(eff.data)
                for r in dm.state.live(Run):
                    if (r.lane or "") in PAUSED:
                        key = (r.id, r.role, r.lane or "", r.about)
                        if key not in seen_s:
                            seen_s.add(key)
                            starts.append({{"run": r.id, "role": r.role, "lane": r.lane or "", "about": r.about, "reasons": ["paused_drive", *(["held"] if r.held is not None else [])]}})
                if dm.timer:
                    dm.timer.cancel()
                for t in list(dm.running):
                    t.cancel()
                if dm.running:
                    await asyncio.gather(*dm.running, return_exceptions=True)
                lg.db.close()
                problems = []
                if dict(dm.state.defects) != before_defects:
                    problems.append(f"new startup defects: {{dict(dm.state.defects)}} != {{before_defects}}")
                if bad_pub:
                    problems.append(f"parked Post/Undo would auto-publish: {{sorted(set(bad_pub))}}")
                if auto_pub:
                    plines = [f"WOULD PUBLISH: post={{pid}} about={{getattr(sched_state.subjects.get(pid), 'about', '')}} [auto_card_edit]" for pid in auto_pub]
                    problems.append(f"unexpected OLD automatic card edits ({{len(auto_pub)}}) until cleared on source:\\n" + "\\n".join(plines))
                if starts:
                    lines = [f"WOULD START: run={{s['run']}} role={{s['role']}} lane={{s['lane']}} about={{s['about']}} [{{','.join(s['reasons'])}}]" for s in starts]
                    problems.append(f"unexpected OLD startup starts ({{len(starts)}}) until stopped on source:\\n" + "\\n".join(lines))
                if problems:
                    sys.stderr.write("\\n".join(problems) + "\\n")
                    raise SystemExit(2)

            asyncio.run(main())
        """)
        try:
            res = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, env=env, timeout=30)
        except subprocess.TimeoutExpired as e:
            raise StateError(f"OLD {OLD_RETURN_SHA} startup proof failed before activation: timed out after {e.timeout}s") from None
        if res.returncode != 0:
            detail = (res.stderr or res.stdout).strip() or f"exit {res.returncode}"
            raise StateError(f"OLD {OLD_RETURN_SHA} startup proof failed before activation:\n{detail}")


def _unfence_drive_db(store: DriveLog | Path | str, src: Path, tbls: Collection[str]) -> None:
    use_open = isinstance(store, DriveLog) and not store.readonly
    if isinstance(store, DriveLog) and store.readonly and not src.is_file():
        return
    with suppress(sqlite3.Error):
        with nullcontext(store.db) if use_open else closing(sqlite3.connect(src, isolation_level=None, timeout=30.0)) as wdb:
            wdb.execute("begin immediate")
            with wdb:
                for tbl in (t for t in FENCE_TABLES if t in tbls):
                    for op in ("insert", "update", "delete"):
                        wdb.execute(f"drop trigger if exists fence_{tbl}_{op[0]}")
            wdb.execute("pragma wal_checkpoint(truncate)")


def _fence_drive_db(
    store: DriveLog | Path | str, src: Path, tbls: Collection[str], *, expected_stamp: str | None = None
) -> None:
    use_open = isinstance(store, DriveLog) and not store.readonly
    _fail(isinstance(store, DriveLog) and store.readonly and not src.is_file(), f"cannot fence read-only source {src}")
    try:
        with nullcontext(store.db) if use_open else closing(sqlite3.connect(src, isolation_level=None, timeout=30.0)) as wdb:
            wdb.execute("begin immediate")
            with wdb:
                if expected_stamp is not None and _source_stamp(wdb, tbls) != expected_stamp:
                    raise StateError(f"source {src} changed after copy; aborting return before activation")
                for tbl in (t for t in FENCE_TABLES if t in tbls):
                    for op in ("insert", "update", "delete"):
                        wdb.execute(f"create trigger if not exists fence_{tbl}_{op[0]} before {op} on {tbl} begin select raise(abort, 'DriveLog is fenced after carry_back'); end")
            wdb.execute("pragma wal_checkpoint(truncate)")
    except sqlite3.Error as e:
        raise StateError(f"cannot fence source {src} against writes: {e}") from e


def _same[S: Subject](label: str, items: Mapping[str, S], skip: Collection[str], notes: list[str]) -> S:
    kept_drive, first = next(iter(items.items()))
    for f in dataclasses.fields(first):
        if f.name not in skip and any(getattr(x, f.name) != getattr(first, f.name) for x in items.values()):
            vals = ", ".join(f"{d}={getattr(x, f.name)!r}" for d, x in items.items())
            notes.append(f"{label} differs on {f.name} across drives ({vals}); kept {kept_drive}")
    return first


@dataclasses.dataclass(frozen=True)
class ReturnPreflight:
    source: str
    target_sha: str
    source_stamp: str
    drives: tuple[str, ...]
    inert: tuple[str, ...]
    blockers: tuple[str, ...]
    manual: tuple[str, ...]
    unrepresentable: tuple[str, ...]
    holds: tuple[Mapping[str, Any], ...]
    dead_local_runs: tuple[Mapping[str, Any], ...]
    shared_mailbox: Mapping[str, Any]
    independent_mailboxes: Mapping[str, Mapping[str, Any]]
    spend_ceilings: Mapping[str, Any]
    archive: Mapping[str, Any]
    queues: Mapping[str, Any]

    @property
    def ok(self) -> bool:
        return not self.blockers

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self) | {"ok": self.ok}

    def format(self) -> str:
        sm, sp = self.shared_mailbox, self.spend_ceilings
        ho = "ok" if sm.get("handoff_verified") else "manual" if sm.get("handoff_required") else "not-needed"
        status = (
            f"BLOCKED ({len(self.blockers)} blocker(s))"
            if self.blockers
            else f"READY ({len(self.manual)} manual handoff item(s))"
            if self.manual
            else "READY"
        )
        lines = [
            f"Return preflight ({self.source} -> {self.target_sha}): {status}",
            f"Source stamp: {self.source_stamp}",
            f"Drives: active={list(self.drives)} inert={list(self.inert)}",
            "Blockers:" + ("" if self.blockers else " (none)"), *(f"  - {b}" for b in self.blockers),
            *(["Manual handoff items (clear or carry by hand):", *(f"  - {m}" for m in self.manual)] if self.manual else []),
            *([f"Unrepresentable on OLD {self.target_sha[:12]}:", *(f"  - {u}" for u in self.unrepresentable)] if self.unrepresentable else []),
            *(["Open holds (carried; clear by hand):", *(f"  - {h['id']} (drives={h['drives']}, deadline={h['deadline']}, why={h['why']})" for h in self.holds)] if self.holds else []),
            *([f"Dead local runs passing unchanged (OLD {self.target_sha[:12]} ends & retries once):", *(f"  - {r['drive']}:{r['run']} (role={r['role']}, about={r['about']}, pid={r['pid']})" for r in self.dead_local_runs)] if self.dead_local_runs else []),
            f"Shared mailbox cci:ccu: cursors={dict(sm.get('cursors') or {})} max={sm.get('max_cursor', 0)} skewed={sm.get('skewed', False)} handoff={ho}",
            *(["Independent mailboxes (own sequence space; unrepresentable on OLD):", *(f"  - {mb} (drive={m['drive']}, cursor={m['cursor']}, high_water={m.get('high_water')}, status={m['status']})" for mb, m in sorted(self.independent_mailboxes.items()))] if self.independent_mailboxes else []),
            "Spend ceilings to review before OLD startup (no automatic config.toml edits):",
            *([f"  zone={sp['zone']} drive={sp['drive']} meta={sp['meta']} meta_base={sp['meta_base']} ranks={sp['ranks']}", *(f"  CHANGED {d['key']}: saved={d['saved']} vs config={d['config']}" for d in sp.get("config_diffs") or ()), *([sp["review_toml"]] if sp.get("review_toml") else [])] if sp.get("available") else ["  (unavailable)"]),
        ]
        return "\n".join(lines) + "\n"

    __str__ = format


def _record_evidence(rec: Mapping[str, Any], label: str) -> str:
    raw_text, refs = rec.get("text"), rec.get("refs")
    _fail((raw_text is not None and not isinstance(raw_text, str)) or (refs is not None and not isinstance(refs, Mapping)), f"invalid evidence for {label}")
    raw_path, file_text = refs.get("path") if isinstance(refs, Mapping) and "path" in refs else rec.get("path"), ""
    if raw_path is not None:
        _fail(not isinstance(raw_path, str) or not raw_path.strip() or not (p := Path(raw_path)).is_file(), f"missing retrievable record evidence file {raw_path!r} for {label}")
        try:
            file_text = p.read_text()
        except OSError as e:
            raise StateError(f"unreadable record evidence file {raw_path!r} for {label}: {e}") from e
        _fail(not file_text.strip(), f"empty record evidence file {raw_path!r} for {label}")
    text_val = raw_text if isinstance(raw_text, str) and raw_text.strip() else file_text
    _fail(not text_val.strip(), f"missing retrievable record evidence for {label}")
    return text_val


def _probe_pid(pid: Any, gates: Collection[Path], *, check_group: bool = False) -> tuple[str, str]:
    if type(pid) is not int or pid <= 0:
        return "unknown", f"invalid pid {pid!r}"
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        if not check_group:
            return "dead", f"pid {pid} not running"
        try:
            os.killpg(pid, 0)
            return "live", f"process group {pid} still running"
        except ProcessLookupError:
            return "dead", f"pid {pid} not running"
        except PermissionError:
            return "unknown", f"pgid {pid} permission denied"
        except OSError as e:
            return "unknown", f"pgid {pid} probe failed: {e}"
    except PermissionError:
        return "unknown", f"pid {pid} permission denied"
    except OSError as e:
        return "unknown", f"pid {pid} probe failed: {e}"
    try:
        res = subprocess.run(["ps", "-ww", "-o", "command=", "-p", str(pid)], capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.SubprocessError) as e:
        return "unknown", f"pid {pid} ps check failed: {e}"
    if res.returncode != 0 or not (cmd := res.stdout.strip()):
        return "unknown", f"pid {pid} alive but command unknown"
    return ("live", f"pid {pid} is running") if any(str(g) in cmd for g in gates) else ("reused", f"reused PID {pid} ({cmd[:80]})")


def _check_run_liveness(d: str, r: Run, st: State, inerts: Collection[str]) -> tuple[bool, str, int | None, str]:
    from . import hosts, pi
    from .reduce import task_stopped

    tag = f"{d}:{r.id}"
    if hosts.boxed(r) or r.workspace or r.host not in (None, "local"):
        return False, f"{tag} (working remote box {r.workspace or r.host or 'remote'})", None, ""
    if not r.stream or not (stream := Path(r.stream)).is_file():
        return False, f"{tag} (unknown liveness: {'missing stream ' + str(r.stream) if r.stream else 'no stream'})", None, ""
    try:
        with stream.open("rb") as f:
            line = f.readline()
        head = json.loads(line) if line.endswith(b"\n") else None
    except (OSError, ValueError):
        head = None
    if not isinstance(head, dict) or not head:
        return False, f"{tag} (unknown liveness: invalid stream header)", None, ""
    if "step" in head or stream.with_suffix(".step").is_file() or head.get("workspace") or head.get("host") not in (None, "local"):
        return False, f"{tag} (working remote box)", None, ""
    gates = sorted(p for p in stream.parent.glob(f"{stream.stem}*.pid") if p.name == f"{stream.stem}.pid" or p.name.startswith(f"{stream.stem}."))
    if (main_gate := stream.with_suffix(".pid")) not in gates and main_gate.exists():
        gates.append(main_gate)
    pids: dict[int, bool] = {}
    for g in gates:
        try:
            gpid = int(g.read_text().strip())
        except (OSError, ValueError):
            return False, f"{tag} (unknown liveness: unreadable pid file {g.name})", None, ""
        if gpid <= 0:
            return False, f"{tag} (unknown liveness: invalid pid {gpid})", None, ""
        pids[gpid] = True
    for key, is_grp in ((r.pid, True), (head.get("pgid"), True), (head.get("pi_pid"), False)):
        if key is not None:
            if type(key) is not int or key <= 0:
                return False, f"{tag} (unknown liveness: invalid pid {key!r})", None, ""
            pids[key] = pids.get(key, False) or is_grp
    if not pids:
        return False, f"{tag} (unknown liveness: no pid)", None, ""
    for p, grp in pids.items():
        if (st_p := _probe_pid(p, [*gates, stream], check_group=grp))[0] != "dead":
            return False, f"{tag} ({st_p[0]}: {st_p[1]})", None, ""
    notes: list[str] = []
    if d in inerts:
        notes.append("inert drive")
    if r.role in ("side", "judge", "parent", hosts.JOB):
        notes.append(f"unsupported role {r.role}")
    if task_stopped(st, r):
        notes.append("stopped/fenced")
    ln = st.subjects.get(r.lane or "")
    if not isinstance(ln, Lane) or ln.stopped is not None or ln.paused is not None:
        notes.append("lane unavailable/stopped/paused")
    elif r.role == "owner":
        if r.about != ln.id or ln.run != r.id:
            notes.append("detached coordinator")
        if r.driver == pi.DRIVER or ln.driver == pi.DRIVER or head.get("resident") or head.get("driver") == pi.DRIVER or pi.is_resident("owner", hosts.PROFILES["role"]["owner"], r.model or ln.model):
            notes.append("resident Pi")
    else:
        task = st.subjects.get(r.about)
        if not (isinstance(task, Task) and task.open and task.lane == ln.id):
            notes.append("non-active worker task")
        elif r.driver == pi.DRIVER or head.get("driver") == pi.DRIVER or pi.is_pi(r.role, hosts.PROFILES["role"].get(r.role, {}), ln.model, task_model=r.model or task.model):
            notes.append("Pi worker")
    note_txt = "; ".join(notes)
    return True, f"{tag} (dead local{f': {note_txt}' if note_txt else ''})", r.pid if isinstance(r.pid, int) else next(iter(pids)), note_txt


def _check_resident_pi_dir(pi_dir: Path, blockers: list[str]) -> None:
    for p in sorted(pi_dir.glob("*.json")) if pi_dir.is_dir() else ():
        try:
            meta = json.loads(p.read_text())
        except (OSError, ValueError) as e:
            blockers.append(f"resident Pi metadata {p.name} unreadable: {e}")
            continue
        if not isinstance(meta, dict):
            blockers.append(f"resident Pi metadata {p.name} invalid")
            continue
        gates = [Path(o).with_suffix(".pid"), Path(o)] if isinstance(o := meta.get("out"), str) and o else []
        if not (present := [(pid, grp) for pid, grp in ((meta.get("pgid"), True), (meta.get("pi_pid"), False)) if pid is not None]):
            blockers.append(f"resident Pi metadata {p.name} has unknown pid")
            continue
        for pid, grp in present:
            if (st_p := _probe_pid(pid, gates, check_group=grp))[0] != "dead":
                blockers.append(f"resident Pi ({p.name}) is {st_p[0]}: {st_p[1]}")
                break


def json_mail_source(path: Path | str) -> Callable[[str, int], Mapping[str, Any]]:
    raw = json.loads(Path(path).read_text())
    if not isinstance(raw, dict):
        raise StateError(f"invalid mail source {path}: expected JSON object")

    def read(drive: str, _since: int) -> Mapping[str, Any]:
        if drive in raw:
            return raw[drive]
        if (alt := f"cci:{drive}") in raw:
            return raw[alt]
        raise StateError(f"mail source {path} missing drive {drive!r}")

    return read


def _read_mail_snapshot(
    mail_source: Callable[[str, int], Mapping[str, Any]] | None,
    drive: str, since: int, min_hw: int, upper_bound: int | None,
    known_seqs: Collection[int], known_full: Mapping[int, Mapping[str, Any]], blockers: list[str],
) -> dict[str, Any] | None:
    mb = f"cci:{drive}"
    if mail_source is None:
        blockers.append(f"missing authoritative independent mail source for {mb} (since={since}, through>={min_hw})")
        return None
    try:
        snap = mail_source(drive, since)
    except Exception as e:
        blockers.append(f"authoritative mail source failed for {mb}: {e}")
        return None
    if not isinstance(snap, Mapping):
        blockers.append(f"invalid authoritative mail source snapshot for {mb}: expected object")
        return None
    s_since, hw, raw_recs = snap.get("since"), snap.get("high_water"), snap.get("records")
    if snap.get("drive") != drive or type(s_since) is not int or not (0 <= s_since <= since) or type(hw) is not int or hw < 0 or not isinstance(raw_recs, list):
        blockers.append(f"invalid authoritative mail source snapshot metadata for {mb}")
        return None
    bad = False
    if hw < min_hw:
        blockers.append(f"authoritative mail source for {mb} has stale high_water={hw} < required {min_hw}")
        bad = True
    if known_seqs and max(known_seqs) > hw:
        blockers.append(f"authoritative mail source for {mb} has high_water={hw} behind saved event seq {max(known_seqs)}")
        bad = True
    by_seq: dict[int, Mapping[str, Any]] = {}
    seen_any: set[int] = set()
    for rec in raw_recs:
        if not isinstance(rec, Mapping):
            blockers.append(f"invalid authoritative source record for {mb}: expected object")
            bad = True
            continue
        if "drive" in rec and rec["drive"] != drive:
            blockers.append(f"authoritative source record for {mb} has wrong drive {rec['drive']!r}")
            bad = True
            continue
        rseq = rec.get("seq")
        if type(rseq) is not int or rseq <= 0:
            blockers.append(f"invalid seq {rseq!r} in authoritative source for {mb}")
            bad = True
            continue
        if rseq > hw:
            blockers.append(f"authoritative source record seq={rseq} exceeds high_water={hw} for {mb}")
            bad = True
            continue
        if rseq <= since or (upper_bound is not None and rseq > upper_bound):
            continue
        if rseq in seen_any:
            blockers.append(f"duplicate seq={rseq} in authoritative source for {mb}")
            bad = True
            continue
        seen_any.add(rseq)
        raw_to = rec.get("to")
        if not isinstance(raw_to, list | tuple) or any(not isinstance(t, str) for t in raw_to):
            blockers.append(f"incomplete authoritative source record for {mb} seq={rseq}: missing recipients (to)")
            bad = True
            continue
        if (kf := known_full.get(rseq)) is not None:
            kf_to, kf_txt, kf_id = kf.get("to"), kf.get("text"), kf.get("id")
            if (isinstance(kf_to, list | tuple) and set(kf_to) != set(raw_to)) or (isinstance(kf_txt, str) and isinstance(rec.get("text"), str) and kf_txt != rec["text"]) or (isinstance(kf_id, str) and isinstance(rec.get("id"), str) and kf_id != rec["id"]):
                blockers.append(f"authoritative source conflicts with saved event for {mb} seq={rseq}")
                bad = True
        by_seq[rseq] = rec
    return {"high_water": hw, "records": by_seq, "complete": not bad}


def _check_handoff(
    handoff: Path | str | None, cursors: Mapping[str, int], lanes_by_drive: Mapping[str, set[str]],
    lane_to_drive: Mapping[str, str], ops_by_drive: Mapping[str, set[str]], min_cur: int, max_cur: int,
    known_seqs: Collection[int], known_full: Mapping[int, Mapping[str, Any]],
    indep_mbs: Mapping[str, dict[str, Any]], blockers: list[str],
    mail_source: Callable[[str, int], Mapping[str, Any]] | None = None,
) -> tuple[bool, dict[str, str]]:
    need_shared, need_indep = min_cur < max_cur, bool(indep_mbs)
    indep_status = {mb: "conflict" if m["bad"] else "unresolved" for mb, m in indep_mbs.items()}
    if not (need_shared or need_indep or handoff is not None):
        return False, indep_status

    def shared_targets(raw_to: Any, seq_n: int) -> set[tuple[str, str]]:
        if not isinstance(raw_to, list | tuple) or any(not isinstance(t, str) for t in raw_to):
            return set()
        out: set[tuple[str, str]] = set()
        for t in raw_to:
            if "@" in t and not t.endswith("@ccu"):
                continue
            name = t.removesuffix("@ccu")
            if (drv := lane_to_drive.get(name)) is not None:
                if cursors[drv] < seq_n <= max_cur:
                    out.add((drv, name))
            else:
                matched = [drv for drv, ops in sorted(ops_by_drive.items()) if name in ops and cursors[drv] < seq_n <= max_cur]
                if matched:
                    out.update((drv, name) for drv in matched)
                elif name == "operator" and min_cur < seq_n <= max_cur:
                    out.add(("operator", "operator"))
        return out

    def check_payload(src_rec: Mapping[str, Any] | None, kf_rec: Mapping[str, Any] | None, entry: Mapping[str, Any], text_val: str, label: str, errs: list[str]) -> None:
        if src_rec is not None:
            try:
                src_txt = _record_evidence(src_rec, f"source {label}")
            except StateError as e:
                errs.append(str(e))
                return
            if src_txt != text_val or (isinstance(src_rec.get("id"), str) and "id" in entry and src_rec["id"] != entry["id"]) or ("to" in entry and isinstance(src_rec.get("to"), list | tuple) and set(entry["to"]) != set(src_rec["to"])):
                errs.append(f"ambiguous {label}: payload mismatch")
        elif kf_rec is not None:
            if (isinstance(kf_rec.get("text"), str) and kf_rec["text"] != text_val) or (isinstance(kf_rec.get("id"), str) and "id" in entry and kf_rec["id"] != entry["id"]):
                errs.append(f"ambiguous {label}: payload mismatch")

    shared_snap = _read_mail_snapshot(mail_source, "ccu", min_cur, max_cur, max_cur, known_seqs, known_full, blockers) if need_shared else None
    required_shared: dict[tuple[int, str, str], Mapping[str, Any]] = {}
    if shared_snap is not None:
        for rseq, rec in sorted(shared_snap["records"].items()):
            for drv, tgt in sorted(shared_targets(rec["to"], rseq)):
                required_shared[(rseq, drv, tgt)] = rec
    else:
        for rseq, rec in sorted(known_full.items()):
            for drv, tgt in sorted(shared_targets(rec.get("to"), rseq)):
                required_shared[(rseq, drv, tgt)] = rec

    indep_snaps: dict[str, dict[str, Any] | None] = {}
    required_indep: dict[str, dict[tuple[int, str], Mapping[str, Any]]] = {}
    for mb, info in sorted(indep_mbs.items()):
        if info["bad"]:
            continue
        cur, valid_t, box = info["cursor"], info["targets"], f"@{mb.removeprefix('cci:')}"
        snap = _read_mail_snapshot(mail_source, mb.removeprefix("cci:"), cur, cur, None, info["known_seqs"], info["known_full"], blockers)
        indep_snaps[mb] = snap
        info["high_water"] = snap["high_water"] if snap is not None else None
        req_m: dict[tuple[int, str], Mapping[str, Any]] = {}
        recs = snap["records"] if snap is not None else {s: r for s, r in info["known_full"].items() if s > cur}
        for rseq, rec in sorted(recs.items()):
            raw_to = rec.get("to")
            if isinstance(raw_to, list | tuple):
                for t in raw_to:
                    if isinstance(t, str) and ("@" not in t or t.endswith(box)) and (tgt := t.removesuffix(box)) in valid_t:
                        req_m[(rseq, tgt)] = rec
        required_indep[mb] = req_m

    def emit_indep_tail(mb_id: str, info_m: Mapping[str, Any]) -> None:
        d_m, cur_m, hw_m = info_m["drive"], info_m["cursor"], info_m.get("high_water")
        blockers.append(
            f"independent follower {mb_id} (drive={d_m}, cursor={cur_m}, high_water={hw_m}): "
            f"snapshot is not live drain proof; verify unresolved tail > {cur_m} by hand"
        )
        for rseq_m, tgt_m in sorted(required_indep.get(mb_id, {})):
            blockers.append(f"missing unread independent mail {mb_id} seq={rseq_m} drive={d_m} target={tgt_m}")

    doc: dict[str, Any] | None = None
    hpath: Path | None = None
    if handoff is None:
        if need_shared:
            blockers.append(f"skewed cci:ccu cursors ({dict(sorted(cursors.items()))}): carry unread shared mail by hand")
        if need_indep:
            blockers.append(f"independent mailbox(es) to drain or carry by hand: {', '.join(sorted(indep_mbs))}")
    elif not (hpath := Path(handoff)).is_file():
        blockers.append(f"missing cci:ccu handoff list: {hpath}")
    else:
        try:
            parsed = json.loads(hpath.read_text())
        except (OSError, ValueError) as e:
            blockers.append(f"invalid cci:ccu handoff list {hpath}: {e}")
        else:
            if not isinstance(parsed, dict):
                blockers.append(f"handoff list {hpath} must be a cci:ccu JSON object")
            else:
                doc = parsed

    if doc is None:
        for rseq, drv, tgt in sorted(required_shared):
            blockers.append(f"missing unread shared mail cci:ccu seq={rseq} drive={drv} target={tgt}")
        for mb, info in sorted(indep_mbs.items()):
            emit_indep_tail(mb, info)
        return False, indep_status

    shared_ok = False
    if need_shared or not need_indep or any(k != "independent" for k in doc):
        shared_errs: list[str] = []
        if doc.get("mailbox") != "cci:ccu":
            shared_errs.append(f"handoff list {hpath} must be a cci:ccu JSON object")
        if type(doc.get("cursor")) is not int or doc["cursor"] != max_cur or doc.get("cursors") != dict(sorted(cursors.items())):
            shared_errs.append(f"handoff cursors do not match non-inert drives (max {max_cur})")
        if type(doc.get("since")) is not int or doc["since"] > min_cur or type(doc.get("through")) is not int or doc["through"] < max_cur:
            shared_errs.append("handoff list has incomplete source coverage (since/through)")
        cov = doc.get("covered_seqs")
        cov_set: set[int] = set()
        if not isinstance(cov, list) or any(type(s) is not int for s in cov) or len(set(cov)) != len(cov):
            shared_errs.append("handoff list has invalid or duplicate covered_seqs")
        else:
            cov_set = set(cov)
            need_cov = set(known_seqs) | (set(shared_snap["records"]) if shared_snap is not None else set())
            if miss := sorted(need_cov - cov_set):
                shared_errs.append(f"handoff list has incomplete source coverage: missing seqs {miss}")
        entries = doc.get("entries")
        seen_triples: set[tuple[int, str, str]] = set()
        if not isinstance(entries, list):
            shared_errs.append("handoff list entries must be a list")
        else:
            for entry in entries:
                if not isinstance(entry, dict) or ("mailbox" in entry and entry["mailbox"] != "cci:ccu"):
                    shared_errs.append(f"handoff entry uses independent mailbox {entry.get('mailbox') if isinstance(entry, dict) else entry!r}")
                    continue
                rseq, drv = entry.get("seq"), entry.get("drive")
                if "target" in entry and "lane" in entry and entry["target"] != entry["lane"]:
                    shared_errs.append(f"ambiguous target/lane in cci:ccu entry seq {rseq!r}")
                    continue
                tgt = entry.get("target") if "target" in entry else entry.get("lane")
                valid_target = isinstance(tgt, str) and (
                    (drv == "operator" and tgt == "operator")
                    or (isinstance(drv, str) and drv in cursors and tgt in (lanes_by_drive[drv] | ops_by_drive[drv]))
                )
                if type(rseq) is not int or rseq <= 0 or not valid_target:
                    shared_errs.append(f"invalid handoff entry ({rseq!r}, {drv!r}, {tgt!r})")
                    continue
                in_win = (min_cur < rseq <= max_cur) if drv == "operator" else (cursors[drv] < rseq <= max_cur)
                if not in_win or rseq not in cov_set:
                    shared_errs.append(f"handoff entry ({rseq}, {drv}) outside unread window")
                    continue
                triple = (rseq, drv, tgt)
                if triple in seen_triples:
                    shared_errs.append(f"duplicate handoff entry ({rseq}, {drv}, {tgt})")
                    continue
                if "to" in entry and (drv, tgt) not in shared_targets(entry["to"], rseq):
                    shared_errs.append(f"handoff entry ({rseq}, {drv}) does not target {tgt} on cci:ccu")
                    continue
                try:
                    ev_txt = _record_evidence(entry, f"cci:ccu seq {rseq}")
                except StateError as e:
                    shared_errs.append(str(e))
                    continue
                src_rec = shared_snap["records"].get(rseq) if shared_snap is not None else None
                if src_rec is not None and triple not in required_shared:
                    shared_errs.append(f"handoff entry ({rseq}, {drv}, {tgt}) not targeted by authoritative cci:ccu record")
                    continue
                check_payload(src_rec, known_full.get(rseq), entry, ev_txt, f"handoff entry ({rseq}, {drv}, {tgt})", shared_errs)
                seen_triples.add(triple)
        for rseq, drv, tgt in sorted(required_shared):
            if (rseq, drv, tgt) not in seen_triples:
                shared_errs.append(f"missing unread shared mail cci:ccu seq={rseq} drive={drv} target={tgt} (missing unread targeted record ({rseq}, {drv}))")
        blockers.extend(shared_errs)
        shared_ok = (not shared_errs) and (not need_shared or (shared_snap is not None and shared_snap["complete"]))

    raw_indep = doc.get("independent")
    if not need_indep:
        if raw_indep is not None and raw_indep != {}:
            blockers.append("unexpected independent mailbox handoff entries")
        return shared_ok, indep_status
    if not isinstance(raw_indep, dict):
        blockers.append(f"handoff list missing independent mailbox evidence for: {', '.join(sorted(indep_mbs))}")
        for mb, info in sorted(indep_mbs.items()):
            emit_indep_tail(mb, info)
        return shared_ok, indep_status
    if "cci:ccu" in raw_indep:
        blockers.append("independent mailbox handoff must not contain shared cci:ccu")
    if extra := sorted(set(raw_indep) - set(indep_mbs) - {"cci:ccu"}):
        blockers.append(f"unexpected independent mailbox(es) in handoff: {', '.join(extra)}")
    for mb, info in sorted(indep_mbs.items()):
        if info["bad"]:
            continue
        d, cur, valid_t, k_seqs, k_full = info["drive"], info["cursor"], info["targets"], info["known_seqs"], info["known_full"]
        snap, req_m = indep_snaps.get(mb), required_indep.get(mb, {})
        box = f"@{mb.removeprefix('cci:')}"
        if mb not in raw_indep:
            blockers.append(f"handoff list missing independent mailbox evidence for {mb}")
            emit_indep_tail(mb, info)
            continue
        if not isinstance(m := raw_indep[mb], dict):
            blockers.append(f"independent handoff for {mb} must be a JSON object")
            emit_indep_tail(mb, info)
            continue
        mb_errs: list[str] = []
        if m.get("mailbox") != mb or m.get("drive") != d:
            mb_errs.append(f"independent handoff for {mb} has wrong mailbox/drive ({m.get('mailbox')!r}, {m.get('drive')!r})")
        if type(m.get("cursor")) is not int or m["cursor"] != cur:
            mb_errs.append(f"independent handoff for {mb} cursor {m.get('cursor')!r} does not match saved cursor {cur}")
        through = m.get("through")
        if type(m.get("since")) is not int or not (0 <= m["since"] <= cur) or type(through) is not int or through < max(cur, max(k_seqs, default=cur)):
            mb_errs.append(f"independent handoff for {mb} has incomplete since/through")
        drained = m.get("drained")
        if type(drained) is not bool:
            mb_errs.append(f"independent handoff for {mb} missing boolean drained flag")
        cov = m.get("covered_seqs")
        cov_set_i: set[int] = set()
        if not isinstance(cov, list) or (type(through) is int and any(type(s) is not int or not (0 < s <= through) for s in cov)) or len(set(cov)) != len(cov):
            mb_errs.append(f"independent handoff for {mb} has invalid or duplicate covered_seqs")
        else:
            cov_set_i = set(cov)
            if miss := sorted(set(k_seqs) - cov_set_i):
                mb_errs.append(f"independent handoff for {mb} has incomplete source coverage: missing seqs {miss}")
        entries_i = m.get("entries")
        seen_i: set[tuple[int, str]] = set()
        if not isinstance(entries_i, list):
            mb_errs.append(f"independent handoff for {mb} entries must be a list")
            for rseq, tgt in sorted(req_m):
                mb_errs.append(f"missing unread independent mail {mb} seq={rseq} drive={d} target={tgt}")
        elif drained is True:
            if through != cur or bool(entries_i) or any(s > cur for s in cov_set_i):
                mb_errs.append(f"ambiguous independent handoff for {mb}: drained=true conflicts with through={through}, entries={len(entries_i)}")
            if snap is not None and snap["high_water"] > cur:
                mb_errs.append(f"independent mailbox {mb} is not drained: new arrival(s) through seq {snap['high_water']} exceed cursor {cur}")
                for rseq, tgt in sorted(req_m):
                    mb_errs.append(f"missing unread independent mail {mb} seq={rseq} drive={d} target={tgt}")
            if not mb_errs and snap is not None and snap["complete"]:
                indep_status[mb] = "snapshot_only"
        elif drained is False:
            if type(through) is not int or through <= cur or through not in cov_set_i:
                mb_errs.append(f"incomplete independent handoff for {mb}: through={through} must exceed cursor={cur} and be in covered_seqs")
            if snap is not None:
                hw = snap["high_water"]
                if hw <= cur:
                    mb_errs.append(f"ambiguous independent handoff for {mb}: drained=false conflicts with authoritative high_water={hw} <= cursor={cur}")
                elif type(through) is int and through < hw:
                    mb_errs.append(f"independent mailbox {mb} handoff is stale: new arrival(s) through seq {hw} exceed through={through}")
                elif type(through) is int and through > hw:
                    mb_errs.append(f"independent mailbox {mb} handoff through={through} exceeds authoritative high_water={hw}")
                if miss_hw := sorted(set(snap["records"]) - cov_set_i):
                    mb_errs.append(f"independent handoff for {mb} has incomplete source coverage: missing seqs {miss_hw}")

            def indep_targets(raw_to: Any) -> set[str]:
                if not isinstance(raw_to, list | tuple) or any(not isinstance(t, str) for t in raw_to):
                    return set()
                return {t.removesuffix(box) for t in raw_to if ("@" not in t or t.endswith(box)) and t.removesuffix(box) in valid_t}

            for entry in entries_i:
                if not isinstance(entry, dict) or entry.get("mailbox") != mb:
                    mb_errs.append(f"independent handoff entry for {mb} has wrong mailbox {entry.get('mailbox') if isinstance(entry, dict) else entry!r}")
                    continue
                rseq, edrv = entry.get("seq"), entry.get("drive")
                if "target" in entry and "lane" in entry and entry["target"] != entry["lane"]:
                    mb_errs.append(f"ambiguous target/lane in {mb} entry seq {rseq!r}")
                    continue
                tgt = entry.get("target") if "target" in entry else entry.get("lane")
                if type(rseq) is not int or type(through) is not int or not (cur < rseq <= through) or rseq not in cov_set_i:
                    mb_errs.append(f"independent handoff entry ({rseq!r}, {mb}) outside unread window")
                    continue
                if edrv != d or not isinstance(tgt, str) or tgt not in valid_t:
                    mb_errs.append(f"invalid independent handoff entry ({rseq}, {edrv!r}, {tgt!r}) for {mb}")
                    continue
                pair = (rseq, tgt)
                if pair in seen_i:
                    mb_errs.append(f"duplicate independent handoff entry ({rseq}, {tgt}) for {mb}")
                    continue
                if "to" in entry and tgt not in indep_targets(entry["to"]):
                    mb_errs.append(f"independent handoff entry ({rseq}, {mb}) does not target {tgt} on {mb}")
                    continue
                try:
                    ev_txt = _record_evidence(entry, f"{mb} seq {rseq}")
                except StateError as e:
                    mb_errs.append(str(e))
                    continue
                src_rec = snap["records"].get(rseq) if snap is not None else None
                if src_rec is not None and pair not in req_m:
                    mb_errs.append(f"independent handoff entry ({rseq}, {tgt}) not targeted by authoritative {mb} record")
                    continue
                check_payload(src_rec, k_full.get(rseq), entry, ev_txt, f"independent handoff entry ({rseq}, {mb})", mb_errs)
                seen_i.add(pair)
            for rseq, tgt in sorted(req_m):
                if (rseq, tgt) not in seen_i:
                    mb_errs.append(f"missing unread independent mail {mb} seq={rseq} drive={d} target={tgt} (missing unread targeted record ({rseq}, {tgt}))")
            if not mb_errs and snap is not None and snap["complete"]:
                indep_status[mb] = "unread_listed"
        else:
            for rseq, tgt in sorted(req_m):
                mb_errs.append(f"missing unread independent mail {mb} seq={rseq} drive={d} target={tgt}")
        blockers.extend(mb_errs)
    return shared_ok, indep_status


def _spend_review(
    merged_budget: Any, config_path: Path | str | None, notes: list[str],
    active_states: Mapping[str, State] = (),
) -> dict[str, Any]:
    from . import spend

    if merged_budget is None:
        return {"available": False, "config_diffs": [], "pooled_rank_changes": [], "review_toml": ""}
    ranks = {k: float(v) for k, v in sorted(merged_budget.ceilings.items()) if k in RANKS}
    drives = {k: float(v) for k, v in sorted(merged_budget.ceilings.items()) if k not in RANKS}
    for rk in REQUIRED_RANK_CEILINGS:
        if rk not in ranks:
            notes.append(f"saved budget missing rank ceiling ceilings.{rk}")
    pooled_changes: list[dict[str, Any]] = []
    if len(active_states) > 1:
        now_at = time.time()
        day = spend.today(now_at, merged_budget.zone)
        for rk in ("0", "1"):
            rank_int = int(rk)
            drvs_with_spend, rank_raises = {}, []
            for d, st in sorted(active_states.items()):
                r_lanes = {ln.id for ln in st.of(Lane) if ln.rank == rank_int}
                usd = sum(r.dollars for r in spend.spent(st, now_at, merged_budget.zone) if r.lane in r_lanes and r.dollars > 0)
                if usd > 0 or r_lanes:
                    drvs_with_spend[d] = round(usd, 4)
                for rz in sorted(spend.raises_on(st, day), key=lambda x: x.id):
                    if rz.key == rk and rz.answer is not None:
                        rank_raises.append({"drive": d, "id": rz.id, "day": rz.day, "amount": rz.amount, "answer": rz.answer})
            if len(drvs_with_spend) > 1 or rank_raises:
                pooled_changes.append({"rank": rk, "ceiling": ranks.get(rk), "drives": drvs_with_spend, "raises": rank_raises})
                r_txt = f"; raises={[r['id'] for r in rank_raises]}" if rank_raises else ""
                notes.append(
                    f"OLD pools rank {rk} spend and same-day rank Raises globally across drives "
                    f"({', '.join(f'{d}=${u:.2f}' for d, u in drvs_with_spend.items()) or 'none'}{r_txt})"
                )
    full_ceil = dict(ranks) | dict(drives)
    full_toml = "\n".join(["[budget.ceilings]", *(f"{k} = {v}" for k, v in full_ceil.items())]) if full_ceil else ""
    out: dict[str, Any] = {
        "available": True, "zone": merged_budget.zone, "drive": merged_budget.drive,
        "meta": merged_budget.meta, "meta_base": merged_budget.meta_base, "ranks": ranks, "drives": drives,
        "config_diffs": [], "pooled_rank_changes": pooled_changes, "review_toml": full_toml,
    }
    if config_path is None:
        notes.append("missing OLD config.toml path (config_path) to verify spend ceilings")
        return out
    cp = Path(config_path)
    try:
        raw = tomllib.loads(cp.read_text())
    except (OSError, ValueError) as e:
        notes.append(f"cannot read config {cp} for spend review: {e}")
        return out
    raw_budget = raw.get("budget") if isinstance(raw.get("budget"), Mapping) else {}
    cfg = spend.DEFAULT | raw_budget
    raw_ceil = raw_budget.get("ceilings")
    explicit_ceil: dict[str, float] = {}
    if not isinstance(raw_ceil, Mapping):
        notes.append(f"OLD config {cp} missing explicit [budget.ceilings] table")
    else:
        for k, v in raw_ceil.items():
            if type(v) is bool or not isinstance(v, int | float):
                notes.append(f"OLD config {cp} has invalid ceiling ceilings.{k}={v!r}")
            else:
                explicit_ceil[str(k)] = float(v)
    diffs: list[dict[str, Any]] = []
    for field in ("zone", "drive", "meta", "meta_base"):
        sv, cv = getattr(merged_budget, field), cfg.get(field)
        if isinstance(sv, float) and isinstance(cv, int | float) and type(cv) is not bool:
            cv = float(cv)
        if sv != cv:
            diffs.append({"key": field, "saved": sv, "config": cv})
            notes.append(f"OLD config bad budget.{field}: config={cv!r} != saved={sv!r}")
    for rk in sorted(set(REQUIRED_RANK_CEILINGS) | set(ranks)):
        sv = ranks.get(rk)
        if rk not in explicit_ceil:
            diffs.append({"key": f"ceilings.{rk}", "saved": sv, "config": None})
            notes.append(f"OLD config missing explicit rank ceiling ceilings.{rk} (saved={sv})")
        elif explicit_ceil[rk] != sv:
            diffs.append({"key": f"ceilings.{rk}", "saved": sv, "config": explicit_ceil[rk]})
            notes.append(f"OLD config bad rank ceiling ceilings.{rk}: config={explicit_ceil[rk]} != saved={sv}")
    for dk, sv in sorted(drives.items()):
        if dk not in explicit_ceil:
            diffs.append({"key": f"ceilings.{dk}", "saved": sv, "config": None})
            notes.append(f"OLD config missing explicit drive ceiling ceilings.{dk} (saved={sv})")
        elif explicit_ceil[dk] != sv:
            diffs.append({"key": f"ceilings.{dk}", "saved": sv, "config": explicit_ceil[dk]})
            notes.append(f"OLD config bad drive ceiling ceilings.{dk}: config={explicit_ceil[dk]} != saved={sv}")
    for ek, cv in sorted(explicit_ceil.items()):
        if ek not in RANKS and ek not in drives:
            diffs.append({"key": f"ceilings.{ek}", "saved": None, "config": cv})
            notes.append(f"OLD config extra drive ceiling ceilings.{ek}: config={cv} (absent in saved budget)")
    out["config_diffs"] = diffs
    out["review_toml"] = full_toml if diffs else ""
    return out


def _inspect_carry_back(
    db: sqlite3.Connection, src: Path, tbls: Collection[str], *,
    handoff: Path | str | None = None, config_path: Path | str | None = None, home: Path | str | None = None,
    mail_source: Callable[[str, int], Mapping[str, Any]] | None = None, source_stamp: str = "",
) -> tuple[ReturnPreflight, dict[str, Any]]:
    from . import context, hosts, spend
    from .intake import Follower, Heard, Transport
    from .meta import Defect

    blockers: list[str] = []
    manual: list[str] = []
    unrep: list[str] = []

    def note(bad: object, msg: str, into: list[str] | None = None) -> bool:
        if bad:
            (blockers if into is None else into).append(msg)
        return bool(bad)

    note(db.execute(FENCE_CHECK).fetchone(), f"source {src} is already fenced after a previous return")
    q_deliv, q_uncl, q_out, q_in = [], [], [], []
    for did, repo, guid in (db.execute("select id, repo, guid from deliveries order by id").fetchall() if "deliveries" in tbls else ()):
        msg = f"pending webhook deliveries: {did} ({repo}:{guid}) must be cleared or carried by hand"
        manual.append(msg)
        q_deliv.append({"id": did, "repo": repo, "guid": guid})
    if q_deliv:
        unrep.append(f"deliveries table ({len(q_deliv)} pending row(s)) has no legacy table on OLD {OLD_RETURN_SHA[:12]}")
    for fid, kind, sub in (db.execute("select frame, kind, subject from unclaimed where sent = 0 order by at, frame").fetchall() if "unclaimed" in tbls else ()):
        tag = " [undrainable without faults.mailbox]" if kind == "transport.unread" else ""
        manual.append(f"unsent unclaimed frames: {fid} ({kind} on {sub}){tag} must be cleared or carried by hand")
        q_uncl.append({"frame": fid, "kind": kind, "subject": sub})
    if q_uncl:
        unrep.append(f"unclaimed table ({len(q_uncl)} unsent frame(s)) has no legacy table on OLD {OLD_RETURN_SHA[:12]}")
    if extra := sorted(k for (k,) in db.execute("select distinct key from state") if k not in LEGACY_STATE_KEYS and not k.startswith(("sent:", "steer:", "question:", "stop:"))):
        manual.append(f"unsupported state keys: {', '.join(extra)}")
        unrep.append(f"unsupported state keys omitted from OLD {OLD_RETURN_SHA[:12]}: {', '.join(extra)}")
    inerts: set[str] = set()
    for d, raw_v in db.execute("select drive, value from state where key = 'inert'"):
        inerts.add(d) if raw_v.strip() == "true" else blockers.append(f"invalid inert flag on drive {d}")
    if inerts:
        manual.append(f"inert/archive drive(s) present: {', '.join(sorted(inerts))}")
        unrep.append(f"inert drive flags ({', '.join(sorted(inerts))}) have no inert table/flag on OLD {OLD_RETURN_SHA[:12]}")
    drives = [d for (d,) in db.execute("select drive from state where key = 'seq' order by drive")]
    seen = {d for t in ("subjects", "state", "events", "outbox", "inbox") for (d,) in db.execute(f"select distinct drive from {t}")}
    _fail(no_seq := sorted(seen - set(drives)), f"drives missing state seq: {', '.join(no_seq)}")
    states, non_inert = {d: st for d in drives if (st := load_state(db, d)[0]) is not None}, [d for d in drives if d not in inerts]
    note(behind := [f"{d} ({t})" for d, t in db.execute("select drive, max(seq) from events group by drive") if d not in states or t > states[d].seq], f"unfolded events behind saved state: {', '.join(behind)}")
    crows = db.execute("select drive, row, why from carried order by rowid").fetchall()
    dup_carried = len({r for _, r, _ in crows}) < len(crows)
    if dup_carried:
        manual.append("carried row exists in multiple drives")
    if bad_w := [r for _, r, w in crows if w.startswith("split")]:
        manual.append(f"unsupported carried provenance: {', '.join(bad_w)}")
    for cdr, crow, cwhy in crows:
        manual.append(f"carried archive row: drive={cdr} row={crow} why={cwhy}")
    if crows:
        unrep.append(f"carried provenance table ({len(crows)} row(s)) has no legacy table on OLD {OLD_RETURN_SHA[:12]}")
    open_runs, dead_local, held_runs, held_ids, ref_runs, box_releases, repairs, inflight, paused = [], [], [], [], [], [], [], [], []
    paused_lanes: set[str] = set()
    cursors, lanes_by_drive, lane_to_drive, ops_by_drive, by_id = dict[str, int](), dict[str, set[str]](), dict[str, str](), dict[str, set[str]](), dict[str, dict[str, Subject]]()
    indep_mbs: dict[str, dict[str, Any]] = {}
    sig_defects: dict[str, list[str]] = {}
    for d, st in states.items():
        rids = {r.id for r in st.of(Run) if r.open}
        for r in sorted((r for r in st.of(Run) if r.open), key=lambda x: x.id):
            if r.held is not None and d not in inerts:
                held_runs.append(f"{d}:{r.id} (held)")
                held_ids.append(r.id)
                continue
            ok_dead, detail, pid, note_txt = _check_run_liveness(d, r, st, inerts)
            if ok_dead:
                dead_local.append({"drive": d, "run": r.id, "role": r.role, "about": r.about, "lane": r.lane, "pid": pid, "stream": r.stream, **({"note": note_txt} if note_txt else {})})
                if note_txt:
                    manual.append(f"dead local run {detail}: OLD {OLD_RETURN_SHA[:12]} daemon_started will run.check/run.stop unless unsafe start")
            else:
                open_runs.append(detail)
        for r in sorted((r for r in st.of(Run) if not r.open and r.released is False and (r.workspace or hosts.boxed(r))), key=lambda x: x.id):
            open_runs.append(f"{d}:{r.id} (unreleased remote box {r.workspace or r.host or 'remote'})")
        ref_runs.extend(f"{d}:{ln.id}->{ln.run}" for ln in st.of(Lane) if ln.run is not None and ln.run not in rids)
        ref_runs.extend(f"{d}:{a.id}->{a.front}" for a in st.of(Ask) if a.front is not None and a.front not in rids)
        paused_lanes.update(ln.id for ln in st.of(Lane) if ln.paused is not None)
        for rel in sorted(st.of(Release), key=lambda x: x.id):
            (box_releases if rel.open else repairs).append(f"{d}:{rel.id}")
        repairs.extend(f"{d}:{s.id}" for s in st.of(context.Pending))
        repairs.extend(f"{d}:{a.id}" for a in st.of(Ask) if a.open and a.source.startswith("defect-"))
        for df in sorted(st.of(Defect), key=lambda x: x.id):
            if df.open or (isinstance(da := st.subjects.get(df.ask or ""), Ask) and da.open):
                repairs.append(f"{d}:{df.id}")
            if isinstance(df.ask, str) and df.ask.startswith("mail-"):
                manual.append(f"unresolved mail-linked defect {d}:{df.id} (ask={df.ask}, signatures={', '.join(df.signatures)})")
            for sig in df.signatures:
                sig_defects.setdefault(sig, []).append(f"{d}:{df.id}")
        inflight.extend(f"{d}:{s.id}" for s in (*st.of(Post), *st.of(Undo)) if s.open)
        for sid, s in st.subjects.items():
            by_id.setdefault(sid, {})[d] = s
        if d not in inerts:
            fl = st.subjects.get("cci:ccu")
            cur = fl.cursor if isinstance(fl, Follower) else 0
            cur = 0 if note((fl is not None and not isinstance(fl, Follower)) or type(cur) is not int or cur < 0, f"drive {d} has invalid cci:ccu cursor {cur!r}", manual) else cur
            cursors[d], lanes_by_drive[d] = cur, (d_lanes := {s.id for s in st.of(Lane)})
            ops_by_drive[d] = {(a.operator or "operator") for a in st.of(Ask) if a.open}
            for lid in sorted(d_lanes):
                lane_to_drive.setdefault(lid, d)
            if any(s.paused is not None for s in st.of(Lane)):
                paused.append(d)
            fl_indep = {s.id: s for s in st.of(Follower) if s.id.startswith("cci:ccu-")}
            ask_indep: dict[str, list[Ask]] = {}
            for a in st.of(Ask):
                if a.open and a.mail and a.mail != "ccu":
                    mb = f"cci:{a.mail}"
                    if mb.startswith("cci:ccu-"):
                        ask_indep.setdefault(mb, []).append(a)
                    else:
                        manual.append(f"unsupported drive mailbox {mb} on {d} for {OLD_RETURN_SHA}")
                        unrep.append(f"unsupported drive mailbox {mb} on {d} cannot run on OLD {OLD_RETURN_SHA[:12]}")
            for mb in sorted(fl_indep.keys() | ask_indep.keys()):
                if note(mb in indep_mbs, f"independent mailbox {mb} exists in multiple drives", manual):
                    continue
                fl_i, asks_i, cur_vals, bad_cur = fl_indep.get(mb), ask_indep.get(mb, []), set[int](), False
                if fl_i is not None:
                    bad_cur = note(type(fl_i.cursor) is not int or fl_i.cursor < 0, f"drive {d} has invalid {mb} cursor {fl_i.cursor!r}", manual)
                    if not bad_cur:
                        cur_vals.add(fl_i.cursor)
                for a in asks_i:
                    if note(type(a.mail_cursor) is not int or a.mail_cursor < 0, f"drive {d} ask {a.id} has invalid {mb} cursor {a.mail_cursor!r}", manual):
                        bad_cur = True
                    else:
                        cur_vals.add(a.mail_cursor)
                if not bad_cur and note(len(cur_vals) > 1, f"independent mailbox {mb} on {d} has conflicting cursors {sorted(cur_vals)}", manual):
                    bad_cur = True
                tgts = set(d_lanes) | {a.operator for a in asks_i if isinstance(a.operator, str) and a.operator} | {"operator"}
                indep_mbs[mb] = {"drive": d, "cursor": next(iter(cur_vals)) if cur_vals and not bad_cur else 0, "targets": tgts, "known_seqs": set(), "known_full": {}, "bad": bad_cur, "high_water": None}
    for sig, refs in sorted(sig_defects.items()):
        if len(refs) > 1:
            manual.append(f"duplicate defect signature {sig!r} across {', '.join(refs)}")
    if indep_mbs:
        unrep.append(f"independent mailbox followers dropped on OLD {OLD_RETURN_SHA[:12]}: {', '.join(sorted(indep_mbs))}")
    if (pi_base := Path(home) if home is not None else (src.parent if src.is_file() else None)) is not None:
        _check_resident_pi_dir(pi_base / "pi", blockers)
    dead_local_streams = {(r["drive"], r["run"]): r["stream"] for r in dead_local}
    for label, items in (
        ("active run(s) must be stopped or ended", open_runs),
        ("box release(s) in flight must finish before return", box_releases),
    ):
        note(items, f"{label}: {', '.join(items)}")
    for label, items in (
        ("closed run pointer(s) on lane/ask to review by hand", ref_runs),
        ("held run(s) to clear or carry by hand", held_runs),
        ("repair(s) in flight to review by hand", list(dict.fromkeys(repairs))),
        ("pending post/undo delivery in flight (parked without deadline for manual action)", inflight),
    ):
        note(items, f"{label}: {', '.join(items)}", manual)
    arch_queues: list[str] = []
    for dr, oid, kind, raw_d in db.execute("select drive, id, kind, data from outbox order by rowid"):
        if dr not in inerts and kind in LISTENER_OUTBOX:
            continue
        if dr not in inerts and kind == "run.follow":
            try:
                pdata = json.loads(raw_d)
            except ValueError:
                pdata = None
            if isinstance(pdata, dict) and dead_local_streams.get((dr, pdata.get("run"))) == pdata.get("stream"):
                continue
        tag = " [inert/undrainable]" if dr in inerts else ""
        msg = f"pending outbox action(s): {dr}:{oid}({kind}){tag}"
        manual.append(msg)
        q_out.append({"drive": dr, "id": oid, "kind": kind, "inert": dr in inerts})
        if dr in inerts:
            arch_queues.append(msg)
    for iid, dr, kind, sub in db.execute("select id, drive, kind, subject from inbox order by id"):
        tag = " [inert/undrainable]" if dr in inerts else ""
        msg = f"queued inbox row(s): {dr}:{iid}({kind} {sub}){tag}"
        manual.append(msg)
        q_in.append({"id": iid, "drive": dr, "kind": kind, "subject": sub, "inert": dr in inerts})
        if dr in inerts:
            arch_queues.append(msg)
    if paused:
        pmsg = f"paused drive(s) {', '.join(sorted(paused))}: OLD {OLD_RETURN_SHA[:12]} strips Lane.paused in log.decode and will run its queued work unless stopped on source"
        manual.append(pmsg)
        unrep.append(pmsg)
    min_cur, max_cur = min(cursors.values(), default=0), max(cursors.values(), default=0)
    known_seqs, known_full, active_set = set[int](), dict[int, dict[str, Any]](), set(non_inert)
    if min_cur < max_cur:
        for dr, raw_d in db.execute("select drive, data from events where kind = 'cci.record' and subject = 'cci:ccu' order by seq"):
            if dr in active_set and type(rseq := (ev_d := json.loads(raw_d)).get("seq")) is int and min_cur < rseq <= max_cur:
                known_seqs.add(rseq)
                if "to" in ev_d:
                    note((prev := known_full.get(rseq)) is not None and any(k in prev and k in ev_d and prev[k] != ev_d[k] for k in ("to", "text", "id", "lane", "kind")), f"ambiguous cci:ccu event payload for seq {rseq}", manual)
                    known_full[rseq] = ev_d
    if indep_mbs:
        for dr, sub, raw_d in db.execute("select drive, subject, data from events where kind = 'cci.record' and subject like 'cci:ccu-%' order by seq"):
            if (info := indep_mbs.get(sub)) is not None and dr == info["drive"] and not info["bad"] and type(rseq := (ev_d := json.loads(raw_d)).get("seq")) is int and rseq > info["cursor"]:
                info["known_seqs"].add(rseq)
                if "to" in ev_d:
                    note((prev := info["known_full"].get(rseq)) is not None and any(k in prev and k in ev_d and prev[k] != ev_d[k] for k in ("to", "text", "id", "lane", "kind")), f"ambiguous {sub} event payload for seq {rseq}", manual)
                    info["known_full"][rseq] = ev_d
    shared_ok, indep_status = _check_handoff(handoff, cursors, lanes_by_drive, lane_to_drive, ops_by_drive, min_cur, max_cur, known_seqs, known_full, indep_mbs, manual, mail_source=mail_source)
    note(any(type(n) is not int or n < 0 for st in states.values() for n in st.defects.values()), "invalid defect count")
    defects = {k: sum(st.defects.get(k, 0) for st in states.values()) for st in states.values() for k in st.defects}
    srows = db.execute("select key, value from state where key like 'sent:%' order by rowid").fetchall()
    note(len({k for k, _ in srows}) < len(srows), "sent baseline exists in multiple drives")
    try:
        sent = baselines(srows)
    except StateError as e:
        sent, _ = {}, blockers.append(str(e))
    steers: dict[str, str] = {}
    for k, raw_v in db.execute("select key, value from state where key like 'steer:%' or key like 'question:%' or key like 'stop:%' order by rowid"):
        prefix = k.partition(":")[0]
        try:
            rec = json.loads(raw_v)
            if not isinstance(rec, dict) or type(rec.get("seq")) is not int:
                ok = False
            elif prefix == "steer":
                ok = isinstance(rec.get("lane"), str) and isinstance(rec.get("text"), str)
            elif prefix == "question":
                ok = (
                    isinstance(rec.get("ask"), str)
                    and isinstance(rec.get("source"), str)
                    and (rec.get("about") is None or isinstance(rec.get("about"), str))
                    and isinstance(rec.get("text"), str)
                    and isinstance(rec.get("request_id"), str)
                )
            else:
                ok = (
                    isinstance(rec.get("task"), str)
                    and (rec.get("expected_run") is None or isinstance(rec.get("expected_run"), str))
                    and isinstance(rec.get("why"), str)
                    and isinstance(rec.get("request_id"), str)
                )
        except ValueError:
            ok = False
        if not note(k in steers, f"{prefix} receipt {k} exists in multiple drives") and not note(not ok, f"invalid {prefix} receipt {k}"):
            steers[k] = raw_v
    subs, owners, budgets, transports, followers = dict[str, Subject](), dict[str, str](), dict[str, Any](), dict[str, Any](), dict[str, dict[str, Any]]()
    open_holds, parked_ids, alerts = list[dict[str, Any]](), list[str](), list[tuple[str, meta.Alert]]()
    legacy_fls = {f"cci:{d}" for d in LEGACY_CCI_DRIVES}
    for sid, copies in by_id.items():
        if note(len(ks := {type(s) for s in copies.values()}) > 1, f"subject {sid} has conflicting kinds across drives"):
            continue
        kind = next(iter(ks))
        if kind.__name__ == "Budget" and sid == "budget":
            budgets = copies
        elif kind is Transport and sid == "transport":
            transports = copies
        elif kind is Follower:
            if sid.startswith("cci:ccu-"):
                continue
            if sid not in legacy_fls:
                manual.append(f"unsupported follower {sid} for {OLD_RETURN_SHA}")
                unrep.append(f"unsupported follower {sid} dropped on OLD {OLD_RETURN_SHA[:12]}")
            else:
                followers[sid] = copies
        elif kind is Ruling:
            active_r = {d: v for d, v in sorted(copies.items()) if d not in inerts}
            ordered_r = active_r or dict(sorted(copies.items()))
            kept_d = next(iter(ordered_r))
            if active_r and any(v != active_r[kept_d] for d, v in copies.items() if d in inerts):
                vals = ", ".join(f"{d}={v.words!r}" for d, v in sorted(copies.items()))
                manual.append(f"archive ruling {sid} differs from active drive copy ({vals}); kept {kept_d}")
            subs[sid] = _same(f"ruling {sid}", ordered_r, (), manual)
        elif kind is Heard:
            subs[sid] = dataclasses.replace(_same(f"heard {sid}", dict(sorted(copies.items())), ("at",), manual), at=max(h.at for h in copies.values()))
        elif kind is Hold:
            opens = [(d, h) for d, h in sorted(copies.items()) if h.open]
            chosen = max((h for _, h in opens), key=lambda h: (h.wait.deadline is not None, h.wait.deadline or 0.0)) if opens else next(iter(copies.values()))
            subs[sid] = chosen
            if opens:
                h_row = {"id": sid, "drives": [d for d, _ in opens], "deadline": chosen.wait.deadline if chosen.wait else None, "why": chosen.why}
                open_holds.append(h_row)
                manual.append(f"open hold {sid} on {', '.join(h_row['drives'])} (deadline={h_row['deadline']}, why={h_row['why']})")
        elif kind is meta.Alert:
            if not note(len(copies) > 1, f"subject {sid} is owned by multiple drives"):
                alerts.append(next(iter(copies.items())))
        elif not note(len(copies) > 1, f"subject {sid} is owned by multiple drives"):
            own_d, sub_v = next(iter(copies.items()))
            owners[sid] = own_d
            if isinstance(sub_v, Post | Undo) and sub_v.open:
                subs[sid] = dataclasses.replace(sub_v, wait=OWNER)
                parked_ids.append(sid)
            else:
                subs[sid] = sub_v
    if active_b := {d: b for d, b in budgets.items() if d not in inerts}:
        has_meta = (meta_owner := owners.get(spend.META)) in active_b
        b_map = ({meta_owner: active_b[meta_owner]} | {d: b for d, b in sorted(active_b.items()) if d != meta_owner}) if has_meta else dict(sorted(active_b.items()))
        kept_b = next(iter(b_map))
        b0 = _same("budget", b_map, ("wait", "ceilings", "scoped", *(("meta", "meta_base") if has_meta else ())), manual)
        ranks = {k: v for k, v in b0.ceilings.items() if k in RANKS}
        if any({k: v for k, v in b.ceilings.items() if k in RANKS} != ranks for b in active_b.values()):
            vals = ", ".join(f"{d}={{{', '.join(f'{rk}:{rv}' for rk, rv in sorted(b.ceilings.items()) if rk in RANKS)}}}" for d, b in b_map.items())
            manual.append(f"budget has conflicting rank ceilings across drives ({vals}); kept {kept_b}")
        if has_meta and (bad_m := [d for d, b in active_b.items() if d != meta_owner and (b.meta != 0.0 or b.meta_base is not None)]):
            manual.append(f"budget has non-zero meta authority outside {spend.META}: {', '.join(sorted(bad_m))}")
        ceilings, c_from = dict(ranks), dict[str, dict[str, float]]()
        for d, b in b_map.items():
            for k, v in sorted((k, v) for k, v in b.ceilings.items() if k not in RANKS):
                c_from.setdefault(k, {})[d] = v
        for k, per_d in sorted(c_from.items()):
            own_k = owners.get(k)
            keep_d = own_k if own_k in per_d else next(iter(per_d))
            ceilings[k] = per_d[keep_d]
            if len(set(per_d.values())) > 1:
                vals = ", ".join(f"{d}={v}" for d, v in per_d.items())
                manual.append(f"budget has conflicting ceiling for {k} across drives ({vals}); kept {keep_d}={per_d[keep_d]}")
        dls = [b.wait.deadline for b in active_b.values() if b.wait and b.wait.deadline is not None]
        mb = active_b[meta_owner] if has_meta else b0
        subs["budget"] = dataclasses.replace(b0, wait=Wait(deadline=max(dls)) if dls else None, ceilings=ceilings, meta=mb.meta, meta_base=mb.meta_base, scoped=False)
    return_outbox: list[tuple[str, str, str]] = []
    if active_tr := [t for d, t in transports.items() if d not in inerts]:
        att = max(max(1, t.attempt) for t in active_tr)
        subs["transport"] = Transport(id="transport", wait=None, attempt=att, tries=0, up=None)
        return_outbox.append(("return:transport", "subscribe", json.dumps({"attempt": att})))
    for fid, copies in sorted(followers.items()):
        if not (active_fl := {d: fl for d, fl in sorted(copies.items()) if d not in inerts}):
            continue
        att, fl_curs = max(max(1, fl.attempt) for fl in active_fl.values()), {fl.cursor for fl in active_fl.values()}
        if fid in ZEROED_OLD_FOLLOWERS:
            kept_cur = 0
            if max(fl_curs) > 0:
                vals = ", ".join(f"{d}={fl.cursor}" for d, fl in active_fl.items())
                manual.append(
                    f"follower {fid} cursor reset to 0 for OLD {OLD_RETURN_SHA[:12]} "
                    f"(source cursors: {vals}; source retained; check unread tail > {min(fl_curs)} by hand)"
                )
        else:
            kept_cur = max_cur if fid == "cci:ccu" else max(fl_curs)
            if fid != "cci:ccu" and len(fl_curs) > 1:
                vals = ", ".join(f"{d}={fl.cursor}" for d, fl in active_fl.items())
                manual.append(f"follower {fid} has skewed cursors across drives ({vals}); kept {kept_cur}")
        subs[fid] = Follower(id=fid, wait=None, attempt=att, tries=0, up=None, cursor=kept_cur)
        return_outbox.append((f"return:{fid}", "cci.follow", json.dumps({"drive": fid.removeprefix("cci:"), "attempt": att})))
    defect_adjustments: list[str] = []
    for sid, sub_v in sorted(subs.items()):
        if not (isinstance(sub_v, Defect) and sub_v.signatures and not sub_v.open and sub_v.ask is None):
            continue
        if (own_d := owners.get(sid)) is None or own_d not in states:
            continue
        thresh = 1 if any(s.startswith(meta.BLOCKING) for s in sub_v.signatures) else 2
        own_cnt = sum(states[own_d].defects.get(s, 0) for s in sub_v.signatures)
        comb_cnt = sum(defects.get(s, 0) for s in sub_v.signatures)
        if own_cnt - sub_v.tasked < thresh and comb_cnt > own_cnt and comb_cnt - sub_v.tasked >= thresh:
            subs[sid] = dataclasses.replace(sub_v, tasked=comb_cnt)
            adj = f"combined defect count marked handled on return: {own_d}:{sid} (signatures={', '.join(sub_v.signatures)}, own={own_cnt}, combined={comb_cnt}, tasked={sub_v.tasked}->{comb_cnt})"
            defect_adjustments.append(adj)
            manual.append(adj)
    if alerts:
        by_d: dict[str, int] = {}
        for own_d, al in sorted(alerts, key=lambda x: (x[0], x[1].at, x[1].fields.get("seq", 0), x[1].id)):
            by_d[own_d] = by_d.get(own_d, 0) + 1
            safe = meta.alert_fields(al.category, al.fields)
            refs = ", ".join(f"{k}={v}" for k, v in sorted(safe.items()))
            manual.append(
                f"undelivered alert {own_d}:{al.id} ({al.category}; at={al.at}"
                f"{f'; {refs}' if refs else ''}) excluded from OLD {OLD_RETURN_SHA[:12]}: "
                "source retained, review by hand (no resend)"
            )
        per_d = ", ".join(f"{d}={n}" for d, n in by_d.items())
        unrep.append(
            f"Alert subjects ({len(alerts)} across {len(by_d)} drive(s): {per_d}) "
            f"excluded from OLD {OLD_RETURN_SHA[:12]}; source retained for manual review (no resend)"
        )
    spend_info = _spend_review(subs.get("budget"), config_path, manual, {d: states[d] for d in non_inert if d in states})
    preflight = ReturnPreflight(
        source=str(src), target_sha=OLD_RETURN_SHA, source_stamp=source_stamp,
        drives=tuple(non_inert), inert=tuple(sorted(inerts)),
        blockers=tuple(blockers), manual=tuple(manual), unrepresentable=tuple(unrep),
        holds=tuple(open_holds), dead_local_runs=tuple(dead_local),
        shared_mailbox={"cursors": dict(sorted(cursors.items())), "min_cursor": min_cur, "max_cursor": max_cur, "skewed": min_cur < max_cur, "handoff_required": min_cur < max_cur, "handoff_verified": shared_ok},
        independent_mailboxes={mb: {"drive": info["drive"], "cursor": info["cursor"], "high_water": info["high_water"], "targets": sorted(info["targets"]), "status": indep_status[mb]} for mb, info in sorted(indep_mbs.items())},
        spend_ceilings=spend_info,
        archive={"inert_drives": sorted(inerts), "carried_rows": len(crows), "carried": [{"drive": cdr, "row": crow, "why": cwhy} for cdr, crow, cwhy in crows], "duplicate_carried": dup_carried, "split_carried": bad_w, "queue_rows": arch_queues},
        queues={"deliveries": q_deliv, "unclaimed": q_uncl, "outbox": q_out, "inbox": q_in},
    )
    return preflight, {"subs": subs, "states": states, "defects": defects, "sent": sent, "steers": steers, "return_outbox": return_outbox, "held_ids": held_ids, "parked_ids": parked_ids, "paused_lanes": sorted(paused_lanes), "dead_ids": [r["run"] for r in dead_local], "defect_adjustments": defect_adjustments}


def carry_back_preflight(
    store: DriveLog | Path | str, *,
    handoff: Path | str | None = None, config_path: Path | str | None = None, home: Path | str | None = None,
    mail_source: Callable[[str, int], Mapping[str, Any]] | None = None, report_path: Path | str | None = None,
) -> ReturnPreflight:
    """Read-only preflight before stopping the daemon or calling carry_back(); never acquires WriterLock or mutates."""
    is_log = isinstance(store, DriveLog)
    src = store.path if is_log else Path(store)
    _fail(not is_log and not src.exists(), f"{src} does not exist")
    with nullcontext(store.db) if is_log else closing(open_live_read(src)) as db:
        tbls = {n for (n,) in db.execute("select name from sqlite_schema where type = 'table'")}
        _fail(DRIVE_TABLES - tbls or "drive" not in {r[1] for r in db.execute("pragma table_info(subjects)")}, f"{src} is not a DriveLog")
        db.execute("begin deferred")
        try:
            stamp = _source_stamp(db, tbls)
            rep = _inspect_carry_back(db, src, tbls, handoff=handoff, config_path=config_path, home=home, mail_source=mail_source, source_stamp=stamp)[0]
        finally:
            with suppress(sqlite3.Error):
                db.execute("rollback")
    if report_path is not None:
        _write_private_json(Path(report_path), rep.to_dict() | {"formatted": rep.format()})
    return rep


def carry_back(
    store: DriveLog | Path | str, dest: Path | str, *,
    lock_path: Path | None = None, handoff: Path | str | None = None, config_path: Path | str | None = None,
    home: Path | str | None = None, mail_source: Callable[[str, int], Mapping[str, Any]] | None = None,
    expected_stamp: str | None = None, report_path: Path | str | None = None,
) -> int:
    """Return a DriveLog into a fresh legacy Log for OLD_RETURN_SHA, prove OLD startup, write durable private handoff, and fence the source."""
    with WriterLock("carry_back", path=lock_path):
        is_log, out = isinstance(store, DriveLog), Path(dest)
        src = store.path if is_log else Path(store)
        _fail(not is_log and not src.exists(), f"{src} does not exist")
        _fail(src.resolve() == out.resolve(), f"{src} and {out} are the same file")
        _fail(out.exists(), f"{out} already exists; reverse transfer writes a fresh file")
        with nullcontext(store.db) if is_log else closing(open_live_read(src)) as db:
            tbls = {n for (n,) in db.execute("select name from sqlite_schema where type = 'table'")}
            _fail(DRIVE_TABLES - tbls or "drive" not in {r[1] for r in db.execute("pragma table_info(subjects)")}, f"{src} is not a DriveLog")
            db.execute("begin deferred")
            try:
                read_stamp = _source_stamp(db, tbls)
                _fail(
                    expected_stamp is not None and read_stamp != expected_stamp,
                    f"source {src} changed after copy/preflight (expected {expected_stamp[:12] if expected_stamp else ''}, got {read_stamp[:12]})",
                )
                preflight, plan = _inspect_carry_back(
                    db, src, tbls, handoff=handoff, config_path=config_path, home=home, mail_source=mail_source, source_stamp=read_stamp
                )
                _fail(preflight.blockers, f"cannot return {src} to {OLD_RETURN_SHA}; clear {len(preflight.blockers)} blocker(s) and rerun:\n" + "\n".join(f"- {b}" for b in preflight.blockers))
                heard_rows = db.execute("select distinct frame from heard order by frame").fetchall() if "heard" in tbls else []
                ev_rows = db.execute("select seq, at, kind, subject, data from events order by seq").fetchall()
            finally:
                with suppress(sqlite3.Error):
                    db.execute("rollback")
        merged = sync_lanes(State(), State(MappingProxyType(plan["subs"]), max((s.seq for s in plan["states"].values()), default=0), MappingProxyType(plan["defects"])))
        with closing((staged := Log("")).db):
            staged.db.executemany("insert into events values(?,?,?,?,?)", ev_rows)
            staged.db.executemany("insert into outbox values(?,?,?)", plan["return_outbox"])
            if heard_rows:
                staged.db.executemany("insert or ignore into heard values(?)", heard_rows)
            staged.persist(State(), merged, plan["sent"], full=True)
            if plan["steers"]:
                staged.db.executemany(UPSERT_META, list(plan["steers"].items()))
            out.parent.mkdir(parents=True, exist_ok=True)
            tmp = out.with_name(f".{out.name}.{os.getpid()}.tmp")
            handoff_out = Path(report_path) if report_path is not None else out.with_name(f"{out.name}.handoff.json")
            try:
                os.close(os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600))
                with closing(sqlite3.connect(tmp, isolation_level=None)) as dst:
                    staged.db.backup(dst)
                with open(tmp, "r+b") as tf:
                    os.fsync(tf.fileno())
                _prove_old_startup(
                    tmp,
                    config_path=config_path,
                    held_ids=plan["held_ids"],
                    parked_ids=plan["parked_ids"],
                    paused_lanes=plan["paused_lanes"],
                    dead_ids=plan["dead_ids"],
                )
                _write_private_json(handoff_out, preflight.to_dict() | {"formatted": preflight.format()})
                _fence_drive_db(store, src, tbls, expected_stamp=read_stamp)
                try:
                    os.replace(tmp, out)
                except BaseException:
                    _unfence_drive_db(store, src, tbls)
                    raise
                for adj in plan["defect_adjustments"]:
                    print(adj)
            except BaseException:
                for p in (tmp, Path(f"{tmp}-wal"), Path(f"{tmp}-shm")):
                    p.unlink(missing_ok=True)
                raise
        return merged.seq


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


def open_live_read(live: Path) -> sqlite3.Connection:
    db = sqlite3.connect(f"{live.resolve().as_uri()}?mode=rw", uri=True, isolation_level=None, timeout=30.0)
    try:
        db.execute("pragma query_only = on")
    except BaseException:
        db.close()
        raise
    return db


def import_mail(
    copy: Path | str, roots: Mapping[str, str] | Iterable[tuple[str, str]]
) -> dict[str, tuple[str, str]]:
    if not (path := Path(copy)).is_file():
        raise StateError(f"{path} does not exist")
    if isinstance(roots, str | bytes):
        raise StateError("roots must map writing lane to owning drive root")
    mapped: dict[str, str] = {}
    for entry in roots.items() if isinstance(roots, Mapping) else roots:
        if isinstance(entry, str | bytes) or not isinstance(entry, Sequence) or len(entry) != 2:
            raise StateError(f"invalid mapping entry: {entry!r}")
        lane, aid = entry
        if not (isinstance(lane, str) and lane and isinstance(aid, str) and aid) or mapped.get(lane, aid) != aid:
            raise StateError(f"ambiguous or invalid mapping for {lane!r}: {aid!r}")
        mapped[lane] = aid
    with closing(sqlite3.connect(path, isolation_level=None, timeout=30.0)) as db:
        if (state := load_state(db)[0]) is None:
            raise StateError(f"{path} has no saved state")
        updates, result = list[Ask](), dict[str, tuple[str, str]]()
        for lane, aid in mapped.items():
            if not isinstance(state.subjects.get(lane), Lane):
                raise StateError(f"unknown lane {lane!r}")
            if not isinstance(ask := state.subjects.get(aid), Ask) or ask.deleted or ask.lane != lane:
                raise StateError(f"{aid!r} is not an ask on lane {lane!r}")
            if ask.mail == "" or ask.operator == "":
                raise StateError(f"{aid} has blank mail/operator")
            if others := [a.id for a in state.live(Ask) if a.lane == lane and a.id != aid and a.mail is not None]:
                raise StateError(f"ambiguous mail identity on {lane}: {', '.join(others)} already established")
            want = {k: v if getattr(ask, k) is None else getattr(ask, k) for k, v in drive_mail(ask.id).items()}
            result[aid] = (want["mail"], want["operator"])
            if (updated := dataclasses.replace(ask, **want)) != ask:
                updates.append(updated)
        after = state.put(*updates) if updates else state
        for lane, aid in mapped.items():
            if (got := drive_of(after.subjects, lane)) is None or got.id != aid:
                raise StateError(f"{lane} resolves to {got.id if got else None!r}, not {aid!r}")
        owners = {a.mail: a.id for a in state.of(Ask) if a.mail is not None and a.id not in result}
        for aid, (mail, _) in result.items():
            if (prev := owners.setdefault(mail, aid)) != aid:
                raise StateError(f"mail namespace {mail!r} collides between {prev} and {aid}")
        if updates:
            db.execute("begin immediate")
            with db:
                db.executemany(UPSERT_SUB, [row(s) for s in updates])
    return result
