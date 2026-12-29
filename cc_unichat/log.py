from __future__ import annotations

import dataclasses
import fcntl
import json
import os
import sqlite3
import subprocess
import tomllib
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, nullcontext, suppress
from decimal import Decimal
from pathlib import Path
from types import MappingProxyType
from typing import Any

from . import clock, meta
from .model import (
    Ask,
    Effect,
    Event,
    Hold,
    Lane,
    Post,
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
from .reduce import drive_lane, reduce, sync_lanes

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
create index if not exists subjects_work on subjects (json_extract(data, '$.ask')) where kind = 'Task' and json_valid(data) and json_extract(data, '$.needs.node') = 'work';
create index if not exists subjects_merged on subjects (json_extract(data, '$.active')) where kind = 'Change' and json_valid(data) and json_extract(data, '$.status') = 'merged';
create index if not exists subjects_done_post on subjects (json_extract(data, '$.at')) where kind = 'Post' and json_valid(data) and json_extract(data, '$.done') = 1;
create index if not exists subjects_ask_source on subjects (json_extract(data, '$.source')) where kind = 'Ask' and json_valid(data);
create index if not exists subjects_ask_parent on subjects (json_extract(data, '$.parent')) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.parent') is not null;
create index if not exists subjects_ask_prio on subjects (id) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.priorities."~t"[0]') is not null;
create index if not exists subjects_change_num on subjects (json_extract(data, '$.repo'), json_extract(data, '$.number')) where kind = 'Change' and json_valid(data);
create index if not exists subjects_produced on subjects (json_extract(data, '$.run')) where kind in ('Record', 'Change') and json_valid(data) and json_extract(data, '$.run') is not null;
create index if not exists subjects_post_to on subjects (json_extract(data, '$.to')) where kind = 'Post' and json_valid(data) and json_extract(data, '$.to') is not null;
create table if not exists state (key text primary key, value text not null);
create table if not exists inbox (id integer primary key, kind text not null,
    subject text not null, data text not null, frame text unique);
create table if not exists heard (frame text primary key) without rowid;
create virtual table if not exists search using fts5(drive, data, content='', tokenize='trigram case_sensitive 1');
"""
DRIVE_SCHEMA = """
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
create index if not exists subjects_work on subjects (drive, json_extract(data, '$.ask')) where kind = 'Task' and json_valid(data) and json_extract(data, '$.needs.node') = 'work';
create index if not exists subjects_merged on subjects (drive, json_extract(data, '$.active')) where kind = 'Change' and json_valid(data) and json_extract(data, '$.status') = 'merged';
create index if not exists subjects_done_post on subjects (drive, json_extract(data, '$.at')) where kind = 'Post' and json_valid(data) and json_extract(data, '$.done') = 1;
create index if not exists subjects_ask_source on subjects (drive, json_extract(data, '$.source')) where kind = 'Ask' and json_valid(data);
create index if not exists subjects_ask_parent on subjects (drive, json_extract(data, '$.parent')) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.parent') is not null;
create index if not exists subjects_ask_prio on subjects (drive, id) where kind = 'Ask' and json_valid(data) and json_extract(data, '$.priorities."~t"[0]') is not null;
create index if not exists subjects_change_num on subjects (drive, json_extract(data, '$.repo'), json_extract(data, '$.number')) where kind = 'Change' and json_valid(data);
create index if not exists subjects_produced on subjects (drive, json_extract(data, '$.run')) where kind in ('Record', 'Change') and json_valid(data) and json_extract(data, '$.run') is not null;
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
create virtual table if not exists search using fts5(drive, data, content='', tokenize='trigram case_sensitive 1');
"""
DRIVE_SUB = (
    "insert into subjects values(?,?,?,?) on conflict(drive, id) do update set kind=excluded.kind, data=excluded.data"
)
DRIVE_META = "insert into state values(?,?,?) on conflict(drive, key) do update set value=excluded.value"
LISTENER_OUTBOX = frozenset({"subscribe", "cci.follow", "hear", "cci.reads"})
DRIVE_TABLES = frozenset("events outbox subjects state inbox carried".split())
FENCE_TABLES = ("events", "outbox", "subjects", "state", "inbox", "deliveries", "heard", "unclaimed", "refs", "carried")
FENCE_CHECK = "select 1 from sqlite_schema where type = 'trigger' and name = 'fence_events_i'"
LEGACY_CCI_DRIVES = frozenset("ccu context github trunk".split())
ARCHIVE_REF = "archive"
LEGACY_STATE_KEYS = frozenset("seq schema defects inert source_log search.below".split())
OLD_RETURN_SHA = "cf85f5d6440577e7816742e95c5f0cf4c7142f8f"
RANKS = frozenset({"0", "1", "2", "meta"})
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


def _ro_uri(path: Path) -> str:
    escaped = os.path.realpath(path).replace("%", "%25").replace("?", "%3F").replace("#", "%23")
    return f"file://{escaped}?mode=ro" if escaped.startswith("/") else f"file:{escaped}?mode=ro"


def _indexed(db: sqlite3.Connection, index: str, sql: str, params: Sequence[Any] = ()) -> sqlite3.Cursor:
    try:
        return db.execute(sql.replace("from subjects ", f"from subjects indexed by {index} ", 1), params)
    except sqlite3.OperationalError:
        return db.execute(sql, params)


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
        self.path = Path(path)
        target = _ro_uri(self.path) if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
            if any(r[1] == "drive" for r in self.db.execute("pragma table_info(events)")):
                self.db.close()
                raise StateError(f"{self.path} is a multi-drive DriveLog; open it with DriveLog, not legacy Log")
            self.db.executescript(SCHEMA)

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

    def spend_total(self) -> float:
        on, d = self._on
        q = f"select json_extract(data, '$.dollars') from subjects where {on}kind = 'Run' and json_valid(data) and json_extract(data, '$.held') is null and json_extract(data, '$.dollars') > 0"
        return float(sum((Decimal(str(float(v))) for (v,) in _indexed(self.db, "subjects_kind", q, d) if isinstance(v, int | float) and not isinstance(v, bool) and v > 0), Decimal("0")))

    def state(self, subs: Mapping[str, Subject], seq_n: int) -> State:
        on, d = self._on
        ids, ordered = list(subs), list[tuple[int, str]]()
        for off in range(0, len(ids), 400):
            chunk = ids[off : off + 400]
            q = f"select rowid, id from subjects where {on}id in ({','.join('?' * len(chunk))})"
            ordered.extend(self.db.execute(q, (*d, *chunk)))
        ordered.sort()
        return State(MappingProxyType({sid: subs[sid] for _, sid in ordered}), seq_n)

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
        kf = f" and kind in ({','.join('?' * len(kinds_filter))})" if kinds_filter else ""
        nn = f" and json_extract(data, '$.{field}') is not null" if field != "source" else ""
        for off in range(0, len(vals), 400):
            chunk = vals[off : off + 400]
            q = f"select id, kind, data from subjects where {on}json_valid(data){nn} and json_extract(data, '$.{field}') in ({','.join('?' * len(chunk))}){kf} order by rowid"
            rows.extend(self.db.execute(q, (*d, *chunk, *kinds_filter)))
        return self.decode_rows(rows)

    def runs_finished(self, start: float, end: float | None = None) -> dict[str, Subject]:
        on, d = self._on
        hi = " and json_extract(data, '$.finished') < ?" if end is not None else ""
        params = (*d, start, end) if end is not None else (*d, start)
        q = f"select id, kind, data from subjects where {on}kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null and json_extract(data, '$.finished') >= ?{hi} order by rowid"
        return self.decode_rows(_indexed(self.db, "subjects_run_finished", q, params))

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

    def merged_changes(self, start: float, end: float) -> dict[str, Subject]:
        on, d = self._on
        q = f"select id, kind, data from subjects where {on}kind = 'Change' and json_valid(data) and json_extract(data, '$.status') = 'merged' and json_extract(data, '$.active') >= ? and json_extract(data, '$.active') < ? order by rowid"
        return self.decode_rows(_indexed(self.db, "subjects_merged", q, (*d, start, end)))

    def done_posts(self, start: float, end: float) -> dict[str, Subject]:
        on, d = self._on
        q = f"select id, kind, data from subjects where {on}kind = 'Post' and json_valid(data) and json_extract(data, '$.done') = 1 and json_extract(data, '$.at') >= ? and json_extract(data, '$.at') < ? order by rowid"
        return self.decode_rows(_indexed(self.db, "subjects_done_post", q, (*d, start, end)))

    def changes_by_num(self, pairs: Iterable[tuple[str, int]]) -> dict[str, Subject]:
        on, d = self._on
        rows: list[tuple[str, str, str]] = []
        q = f"select id, kind, data from subjects where {on}kind = 'Change' and json_valid(data) and json_extract(data, '$.repo') = ? and json_extract(data, '$.number') = ? order by rowid"
        for repo, num in dict.fromkeys(pairs):
            rows.extend(self.db.execute(q, (*d, repo, num)))
        return self.decode_rows(rows)

    def change_repos(self) -> list[str]:
        on, d = self._on
        q = f"select distinct json_extract(data, '$.repo') from subjects where {on}kind = 'Change' and json_valid(data) order by 1"
        return [r[0] for r in self.db.execute(q, d) if r[0]]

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

    def latest_owner_run(self, lane_id: str, asked: Collection[str]) -> dict[str, Subject]:
        on, d = self._on
        q = f"select id, kind, data from subjects where {on}json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind = 'Run' order by rowid desc"
        for sid, k, raw_d in self.db.execute(q, (*d, lane_id)):
            raw = json.loads(raw_d)
            asks = raw.get("asks")
            items = asks.get("~s", ()) if isinstance(asks, dict) else asks or ()
            if not asked or set(items) & set(asked):
                return self.decode_rows(((sid, k, raw_d),))
        return {}

    def records_with_prefix(self, prefix: str) -> dict[str, Subject]:
        on, d = self._on
        q = f"select id, kind, data from subjects where {on}kind = 'Record' and id >= ? and id < ? order by id"
        return self.decode_rows(self.db.execute(q, (*d, prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1))))

    def lane_name_asks(self, lane_ids: Iterable[str]) -> dict[str, Subject]:
        on, d = self._on
        rows: list[tuple[str, str, str]] = []
        q1 = f"select id, kind, data from subjects where {on}json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Ask' order by rowid limit 5"
        q2 = f"select id, kind, data from subjects where {on}json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Ask' and json_extract(data, '$.project') is not null limit 1"
        for lid in dict.fromkeys(lane_ids):
            rows.extend(self.db.execute(q1, (*d, lid)))
            rows.extend(self.db.execute(q2, (*d, lid)))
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
        _, d = self._on
        dr = d[0] if d else drive
        ev_drive = "events.drive = ? and " if d else ""
        query = "select seq, at, kind, subject, events.data from search cross join events on seq = search.rowid where"
        query += f" search match ? and {ev_drive}search.rowid > ? and search.rowid < ? and ({where}) order by search.rowid desc"
        match = f'drive : "\x1f{dr.replace('"', '""')}\x1f" AND data : "{text.replace('"', '""')}"'
        return _events(reversed(self.db.execute(f"{query} limit ?", (match, *d, after, before, *params, limit)).fetchall()))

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

    def persist(
        self,
        before: State,
        after: State,
        sent: Sent,
        *,
        full: bool = False,
        refresh: Mapping[str, Mapping[str, str]] | None = None,
        _pre: tuple[list[tuple[Any, ...]], list[tuple[Any, ...]], Sequence[str], list[tuple[Any, ...]]] | None = None,
    ) -> None:
        on, d = self._on
        upserts, gone, ids, meta_rows = _pre if _pre is not None else self._diff(before, after, sent, full, refresh)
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
            self.db.execute("begin immediate")
            with self.db:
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
        self.db.execute("begin immediate")
        with self.db:
            sql = f"insert or ignore into inbox ({cols}kind, subject, data, frame) values ({qs}?, ?, ?, ?)"
            self.db.execute(sql, (*d, kind, subject, json.dumps(data), data.get("frame")))

    def receive(self, frame: str, rows: Sequence[Row]) -> None:
        if not rows:
            return
        self.db.execute("begin immediate")
        with self.db:
            if self.db.execute("insert or ignore into heard values (?)", (frame,)).rowcount:
                self.db.executemany(INBOX_INS, [(k, s, json.dumps(d)) for k, s, d in rows])

    def replace_queued(self, row_id: int, rows: Sequence[Row] = ()) -> None:
        on, d = self._on
        cols, qs = ("drive, ", "?, ") if d else ("", "")
        self.db.execute("begin immediate")
        with self.db:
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
        on, d = self._on
        qs, routed = ("?, " if d else ""), ()
        self.routed: tuple[str, ...] = ()
        tok = meta.DRIVE.set(d[0] if d else "")
        mb = self.store.fault_mailbox if isinstance(self, DriveSlice) else None
        mb_tok = meta.MAILBOX.set(mb) if mb is not None else None
        try:
            self.db.execute("begin immediate")
            with self.db:
                seq = self.next_seq(state.seq)
                payload = build(seq) if build is not None else data
                encoded = json.dumps(payload)
                after, effects = reduce(state, Event(seq, at, kind, subject, json.loads(encoded)))
                box = [(f"{seq}.{index}", effect) for index, effect in enumerate(effects)]
                sent_map = projected(began) if (began := owned(after, effects)) else {}
                pre = self._diff(state, after, sent_map)
                idx_drive = f"\x1f{d[0]}\x1f" if d else scope(after, subject, payload)
                out_rows = [(*d, i, e.kind, json.dumps(e.data)) for i, e in box]
                self.db.execute(f"insert into events values(?,{qs}?,?,?,?)", (seq, *d, at, kind, subject, encoded))
                if idx_drive:
                    self.db.execute(INDEX, (seq, idx_drive, encoded))
                if out_rows:
                    self.db.executemany(f"insert into outbox values({qs}?,?,?)", out_rows)
                self.db.execute(f"delete from outbox where {on}id = ?", (*d, done))
                self.db.execute(f"delete from inbox where {on}id = ?", (*d, queued))
                self.persist(state, after, sent_map, _pre=pre)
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
                if d:
                    routed = self._route_refs(d[0], seq, state, after)
        finally:
            if mb_tok is not None:
                meta.MAILBOX.reset(mb_tok)
            meta.DRIVE.reset(tok)
        self.routed = routed
        return after, box

    def pending(self, kind: str = "%") -> Outbox:
        on, d = self._on
        rows = self.db.execute(f"select id, kind, data from outbox where {on}kind like ? order by rowid", (*d, kind))
        return [(id, Effect(kind, json.loads(data))) for id, kind, data in rows]

    def drop(self, *ids: str) -> None:
        if not ids:
            return
        on, d = self._on
        self.db.execute(f"delete from outbox where {on}id in ({', '.join('?' * len(ids))})", (*d, *ids))


class DriveSlice(Log):
    """One drive's Log view over a DriveLog; every read and write is bound to that drive."""

    def __init__(self, store: DriveLog, drive: str) -> None:
        self.store, self.drive, self._on, self.path, self.db = store, drive, ("drive = ? and ", (drive,)), store.path, store.db

    def replay(self, *, rebuild: bool = False) -> State:
        return self.store.load(self.drive)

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
        if self.store.inert(self.drive):
            raise StateError(f"drive {self.drive} is inert")
        if self.store.paused(self.drive) and kind != "drive.resumed":
            raise StateError(f"drive {self.drive} is paused")
        return super().append(state, at, kind, subject, data, done, queued, build=build)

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
        self.path, self.readonly, self.fault_mailbox = Path(path), readonly, None
        target = _ro_uri(self.path) if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
            cols = {r[1] for r in self.db.execute("pragma table_info(events)")}
            if cols and "drive" not in cols:
                self.db.close()
                raise StateError(f"{self.path} is a legacy single-log DB, not a DriveLog")
            if self.fenced():
                self.db.close()
                raise StateError(f"{self.path} is fenced after carry_back and cannot be opened for writing")
            self.db.executescript(DRIVE_SCHEMA)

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
        self.db.execute("begin immediate")
        with self.db:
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
            self.db.execute("begin immediate")
            with self.db:
                self.persist(drive, State(), loaded, {})
        return State() if loaded is None else loaded

    def receive_delivery(self, repo: str, guid: str, data: Mapping[str, Any]) -> None:
        self.db.execute("begin immediate")
        with self.db:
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
        self.db.execute("begin immediate")
        with self.db:
            for dr in sorted(drives):
                if self.db.execute("insert or ignore into heard values (?, ?)", (dr, frame)).rowcount:
                    self.db.execute(
                        "insert into inbox (drive, kind, subject, data) values (?, ?, ?, ?)",
                        (dr, "github.delivery", repo, raw),
                    )
            self.db.execute("delete from deliveries where id = ?", (del_id,))
        return True

    def save_unclaimed(self, frame: str, kind: str, subject: str, data: Mapping[str, Any], at: float) -> bool:
        self.db.execute("begin immediate")
        with self.db:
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
        self.db.execute("begin immediate")
        with self.db:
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


def _fail(bad: object, msg: str) -> None:
    if bad:
        raise StateError(msg)


def _fence_drive_db(store: DriveLog | Path | str, src: Path, tbls: Collection[str]) -> None:
    use_open = isinstance(store, DriveLog) and not store.readonly
    _fail(isinstance(store, DriveLog) and store.readonly and not src.is_file(), f"cannot fence read-only source {src}")
    try:
        with nullcontext(store.db) if use_open else closing(sqlite3.connect(src, isolation_level=None, timeout=30.0)) as wdb:
            wdb.execute("begin immediate")
            with wdb:
                for tbl in (t for t in FENCE_TABLES if t in tbls):
                    for op in ("insert", "update", "delete"):
                        wdb.execute(f"create trigger if not exists fence_{tbl}_{op[0]} before {op} on {tbl} begin select raise(abort, 'DriveLog is fenced after carry_back'); end")
            wdb.execute("pragma wal_checkpoint(truncate)")
    except sqlite3.Error as e:
        raise StateError(f"cannot fence source {src} against writes: {e}") from e


def _same[S: Subject](label: str, items: Collection[S], skip: Collection[str], blockers: list[str]) -> S:
    first = next(iter(items))
    if diff := [f.name for f in dataclasses.fields(first) if f.name not in skip and any(getattr(x, f.name) != getattr(first, f.name) for x in items)]:
        blockers.append(f"{label} has conflicting {', '.join(diff)} across drives")
    return first


@dataclasses.dataclass(frozen=True)
class ReturnPreflight:
    source: str
    target_sha: str
    drives: tuple[str, ...]
    inert: tuple[str, ...]
    blockers: tuple[str, ...]
    dead_local_runs: tuple[Mapping[str, Any], ...]
    shared_mailbox: Mapping[str, Any]
    independent_mailboxes: Mapping[str, Mapping[str, Any]]
    spend_ceilings: Mapping[str, Any]

    @property
    def ok(self) -> bool:
        return not self.blockers

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self) | {"ok": self.ok}

    def format(self) -> str:
        sm, sp = self.shared_mailbox, self.spend_ceilings
        ho = "ok" if sm.get("handoff_verified") else "required" if sm.get("handoff_required") else "not-needed"
        lines = [
            f"Return preflight ({self.source} -> {self.target_sha}): {'READY' if self.ok else f'BLOCKED ({len(self.blockers)} blocker(s))'}",
            f"Drives: active={list(self.drives)} inert={list(self.inert)}",
            "Blockers:" + ("" if self.blockers else " (none)"), *(f"  - {b}" for b in self.blockers),
            *([f"Dead local runs passing unchanged (OLD {self.target_sha[:12]} ends & retries once):", *(f"  - {r['drive']}:{r['run']} (role={r['role']}, about={r['about']}, pid={r['pid']})" for r in self.dead_local_runs)] if self.dead_local_runs else []),
            f"Shared mailbox cci:ccu: cursors={dict(sm.get('cursors') or {})} max={sm.get('max_cursor', 0)} skewed={sm.get('skewed', False)} handoff={ho}",
            *(["Independent mailboxes (own sequence space):", *(f"  - {mb} (drive={m['drive']}, cursor={m['cursor']}, status={m['status']})" for mb, m in sorted(self.independent_mailboxes.items()))] if self.independent_mailboxes else []),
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


def _check_run_liveness(d: str, r: Run, st: State, inerts: Collection[str]) -> tuple[bool, str, int | None]:
    from . import hosts, pi
    from .reduce import task_stopped

    tag = f"{d}:{r.id}"
    if d in inerts or r.held is not None:
        return False, f"{tag} ({'inert drive' if d in inerts else 'held'})", None
    if hosts.boxed(r) or r.workspace or r.host not in (None, "local"):
        return False, f"{tag} (working remote box {r.workspace or r.host or 'remote'})", None
    if r.role in ("side", "judge", "parent") or task_stopped(st, r):
        return False, f"{tag} ({f'unsupported role {r.role}' if r.role in ('side', 'judge', 'parent') else 'stopped/fenced'})", None
    if not isinstance(ln := st.subjects.get(r.lane or ""), Lane) or ln.stopped is not None or ln.paused is not None:
        return False, f"{tag} (lane unavailable/stopped/paused)", None
    if r.role == "owner":
        if r.about != ln.id or ln.run != r.id:
            return False, f"{tag} (detached coordinator)", None
        if r.driver == pi.DRIVER or ln.driver == pi.DRIVER or pi.is_resident("owner", hosts.PROFILES["role"]["owner"], r.model or ln.model):
            return False, f"{tag} (resident Pi)", None
    elif not (isinstance(task := st.subjects.get(r.about), Task) and task.open and task.lane == ln.id):
        return False, f"{tag} (non-active worker task)", None
    if not r.stream or not (stream := Path(r.stream)).is_file():
        return False, f"{tag} (unknown liveness: {'missing stream ' + str(r.stream) if r.stream else 'no stream'})", None
    try:
        with stream.open("rb") as f:
            line = f.readline()
        head = json.loads(line) if line.endswith(b"\n") else None
    except (OSError, ValueError):
        head = None
    if not isinstance(head, dict) or not head:
        return False, f"{tag} (unknown liveness: invalid stream header)", None
    if "step" in head or stream.with_suffix(".step").is_file() or head.get("workspace") or head.get("host") not in (None, "local"):
        return False, f"{tag} (working remote box)", None
    if head.get("resident") or (r.role == "owner" and head.get("driver") == pi.DRIVER):
        return False, f"{tag} (resident Pi)", None
    gates = sorted(stream.parent.glob(f"{stream.stem}*.pid"))
    if (main_gate := stream.with_suffix(".pid")) not in gates and main_gate.exists():
        gates.append(main_gate)
    pids: dict[int, bool] = {}
    for g in gates:
        try:
            gpid = int(g.read_text().strip())
        except (OSError, ValueError):
            return False, f"{tag} (unknown liveness: unreadable pid file {g.name})", None
        if gpid <= 0:
            return False, f"{tag} (unknown liveness: invalid pid {gpid})", None
        pids[gpid] = True
    is_pi = r.driver == pi.DRIVER or head.get("driver") == pi.DRIVER
    for key, is_grp in ((r.pid, not is_pi), (head.get("pgid"), True), (head.get("pi_pid"), False)):
        if key is not None:
            if type(key) is not int or key <= 0:
                return False, f"{tag} (unknown liveness: invalid pid {key!r})", None
            pids[key] = pids.get(key, False) or is_grp
    if is_pi and (cp := pi.ccu_pid(stream)) is not None:
        pids.setdefault(cp, False)
    if (is_pi and not any(pids.values())) or not pids:
        return False, f"{tag} (unknown liveness: {'missing pi pgid' if is_pi else 'no pid'})", None
    for p, grp in pids.items():
        if (st_p := _probe_pid(p, [*gates, stream], check_group=grp))[0] != "dead":
            return False, f"{tag} ({st_p[0]}: {st_p[1]})", None
    return True, f"{tag} (dead local)", r.pid if isinstance(r.pid, int) else next(iter(pids))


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


def _check_handoff(
    handoff: Path | str | None, cursors: Mapping[str, int], lanes_by_drive: Mapping[str, set[str]],
    lane_to_drive: Mapping[str, str], min_cur: int, max_cur: int,
    known_seqs: Collection[int], known_full: Mapping[int, Mapping[str, Any]],
    indep_mbs: Mapping[str, Mapping[str, Any]], blockers: list[str],
) -> tuple[bool, dict[str, str]]:
    need_shared, need_indep = min_cur < max_cur, bool(indep_mbs)
    indep_status = {mb: "conflict" if m["bad"] else "unverified" for mb, m in indep_mbs.items()}
    if not (need_shared or need_indep or handoff is not None):
        return False, indep_status
    if handoff is None:
        if need_shared:
            blockers.append(f"skewed cci:ccu cursors ({dict(sorted(cursors.items()))}) require a durable manual handoff list before return")
        if need_indep:
            blockers.append(f"independent mailbox(es) require durable drain or unread handoff evidence: {', '.join(sorted(indep_mbs))}")
        return False, indep_status
    if not (hpath := Path(handoff)).is_file():
        blockers.append(f"missing cci:ccu handoff list: {hpath}")
        return False, indep_status
    try:
        doc = json.loads(hpath.read_text())
    except (OSError, ValueError) as e:
        blockers.append(f"invalid cci:ccu handoff list {hpath}: {e}")
        return False, indep_status
    if not isinstance(doc, dict):
        blockers.append(f"handoff list {hpath} must be a cci:ccu JSON object")
        return False, indep_status

    def targets(raw_to: Any, seq_n: int) -> set[tuple[str, str]]:
        _fail(not isinstance(raw_to, list | tuple) or any(not isinstance(t, str) for t in raw_to), f"missing or invalid target list for cci:ccu seq {seq_n}")
        return {(drv, lid) for t in raw_to if ("@" not in t or t.endswith("@ccu")) and (drv := lane_to_drive.get(lid := t.removesuffix("@ccu"))) is not None}

    def match_known(ev_full: Mapping[str, Any] | None, entry: Mapping[str, Any], text_val: str, label: str) -> None:
        if ev_full is not None:
            _fail((isinstance(ev_full.get("text"), str) and ev_full["text"] != text_val) or (isinstance(ev_full.get("id"), str) and "id" in entry and ev_full["id"] != entry["id"]), f"ambiguous {label}: payload mismatch")

    shared_ok = False
    if need_shared or not need_indep or any(k != "independent" for k in doc):
        try:
            _fail(doc.get("mailbox") != "cci:ccu", f"handoff list {hpath} must be a cci:ccu JSON object")
            _fail(type(doc.get("cursor")) is not int or doc["cursor"] != max_cur or doc.get("cursors") != dict(sorted(cursors.items())), f"handoff cursors do not match non-inert drives (max {max_cur})")
            _fail(type(doc.get("since")) is not int or doc["since"] > min_cur or type(doc.get("through")) is not int or doc["through"] < max_cur, "handoff list has incomplete source coverage (since/through)")
            cov = doc.get("covered_seqs")
            _fail(not isinstance(cov, list) or any(type(s) is not int for s in cov) or len(set(cov)) != len(cov), "handoff list has invalid or duplicate covered_seqs")
            _fail(miss := sorted(set(known_seqs) - (cov_set := set(cov))), f"handoff list has incomplete source coverage: missing seqs {miss}")
            _fail(not isinstance(entries := doc.get("entries"), list), "handoff list entries must be a list")
            seen_pairs: set[tuple[int, str]] = set()
            for entry in entries:
                _fail(not isinstance(entry, dict) or ("mailbox" in entry and entry["mailbox"] != "cci:ccu"), f"handoff entry uses independent mailbox {entry.get('mailbox') if isinstance(entry, dict) else entry!r}")
                rseq, drv, lid = entry.get("seq"), entry.get("drive"), entry.get("lane")
                _fail(type(rseq) is not int or rseq <= 0 or not isinstance(drv, str) or drv not in cursors or not isinstance(lid, str) or lid not in lanes_by_drive[drv], f"invalid handoff entry ({rseq!r}, {drv!r}, {lid!r})")
                _fail(not (cursors[drv] < rseq <= max_cur) or rseq not in cov_set, f"handoff entry ({rseq}, {drv}) outside unread window")
                _fail((pair := (rseq, drv)) in seen_pairs, f"duplicate handoff entry ({rseq}, {drv})")
                _fail("to" in entry and (drv, lid) not in targets(entry["to"], rseq), f"handoff entry ({rseq}, {drv}) does not target {lid} on cci:ccu")
                match_known(known_full.get(rseq), entry, _record_evidence(entry, f"cci:ccu seq {rseq}"), f"handoff entry ({rseq}, {drv})")
                seen_pairs.add(pair)
            for rseq, ev_full in known_full.items():
                for drv, _ in targets(ev_full.get("to"), rseq):
                    _fail(cursors[drv] < rseq <= max_cur and (rseq, drv) not in seen_pairs, f"handoff list missing unread targeted record ({rseq}, {drv})")
            shared_ok = True
        except StateError as e:
            blockers.append(str(e))

    raw_indep = doc.get("independent")
    if not need_indep:
        if raw_indep is not None and raw_indep != {}:
            blockers.append("unexpected independent mailbox handoff entries")
        return shared_ok, indep_status
    if not isinstance(raw_indep, dict):
        blockers.append(f"handoff list missing independent mailbox evidence for: {', '.join(sorted(indep_mbs))}")
        return shared_ok, indep_status
    if "cci:ccu" in raw_indep:
        blockers.append("independent mailbox handoff must not contain shared cci:ccu")
    if extra := sorted(set(raw_indep) - set(indep_mbs) - {"cci:ccu"}):
        blockers.append(f"unexpected independent mailbox(es) in handoff: {', '.join(extra)}")
    for mb, info in sorted(indep_mbs.items()):
        if info["bad"]:
            continue
        try:
            _fail(mb not in raw_indep, f"handoff list missing independent mailbox evidence for {mb}")
            _fail(not isinstance(m := raw_indep[mb], dict), f"independent handoff for {mb} must be a JSON object")
            d, cur, valid_t, k_seqs, k_full = info["drive"], info["cursor"], info["targets"], info["known_seqs"], info["known_full"]
            box = f"@{mb.removeprefix('cci:')}"
            _fail(m.get("mailbox") != mb or m.get("drive") != d, f"independent handoff for {mb} has wrong mailbox/drive ({m.get('mailbox')!r}, {m.get('drive')!r})")
            _fail(type(m.get("cursor")) is not int or m["cursor"] != cur, f"independent handoff for {mb} cursor {m.get('cursor')!r} does not match saved cursor {cur}")
            _fail(type(m.get("since")) is not int or not (0 <= m["since"] <= cur) or type(m.get("through")) is not int or m["through"] < max(cur, max(k_seqs, default=cur)), f"independent handoff for {mb} has incomplete since/through")
            _fail(type(m.get("drained")) is not bool, f"independent handoff for {mb} missing boolean drained flag")
            cov = m.get("covered_seqs")
            _fail(not isinstance(cov, list) or any(type(s) is not int or not (0 < s <= m["through"]) for s in cov) or len(set(cov)) != len(cov), f"independent handoff for {mb} has invalid or duplicate covered_seqs")
            _fail(miss := sorted(set(k_seqs) - (cov_set := set(cov))), f"independent handoff for {mb} has incomplete source coverage: missing seqs {miss}")
            _fail(not isinstance(entries := m.get("entries"), list), f"independent handoff for {mb} entries must be a list")
            if m["drained"]:
                _fail(m["through"] != cur or bool(entries) or any(s > cur for s in cov_set), f"ambiguous independent handoff for {mb}: drained=true conflicts with through={m['through']}, entries={len(entries)}")
                _record_evidence(m, f"{mb} drain")
                indep_status[mb] = "drained"
            else:
                _fail(m["through"] <= cur or m["through"] not in cov_set, f"incomplete independent handoff for {mb}: through={m['through']} must exceed cursor={cur} and be in covered_seqs")
                if not entries:
                    _record_evidence(m, f"{mb} unread scan")
                def indep_targets(raw_to: Any, seq_n: int) -> set[str]:
                    _fail(not isinstance(raw_to, list | tuple) or any(not isinstance(t, str) for t in raw_to), f"missing or invalid target list for {mb} seq {seq_n}")
                    return {t.removesuffix(box) for t in raw_to if ("@" not in t or t.endswith(box)) and t.removesuffix(box) in valid_t}
                seen_i: set[tuple[int, str]] = set()
                for entry in entries:
                    _fail(not isinstance(entry, dict) or entry.get("mailbox") != mb, f"independent handoff entry for {mb} has wrong mailbox {entry.get('mailbox') if isinstance(entry, dict) else entry!r}")
                    rseq, edrv = entry.get("seq"), entry.get("drive")
                    _fail("target" in entry and "lane" in entry and entry["target"] != entry["lane"], f"ambiguous target/lane in {mb} entry seq {rseq!r}")
                    tgt = entry.get("target") if "target" in entry else entry.get("lane")
                    _fail(type(rseq) is not int or not (cur < rseq <= m["through"]) or rseq not in cov_set, f"independent handoff entry ({rseq!r}, {mb}) outside unread window")
                    _fail(edrv != d or not isinstance(tgt, str) or tgt not in valid_t, f"invalid independent handoff entry ({rseq}, {edrv!r}, {tgt!r}) for {mb}")
                    _fail((pair := (rseq, tgt)) in seen_i, f"duplicate independent handoff entry ({rseq}, {tgt}) for {mb}")
                    _fail("to" in entry and tgt not in indep_targets(entry["to"], rseq), f"independent handoff entry ({rseq}, {mb}) does not target {tgt} on {mb}")
                    match_known(k_full.get(rseq), entry, _record_evidence(entry, f"{mb} seq {rseq}"), f"independent handoff entry ({rseq}, {mb})")
                    seen_i.add(pair)
                for rseq, ev_full in k_full.items():
                    if cur < rseq <= m["through"]:
                        for tgt in indep_targets(ev_full.get("to"), rseq):
                            _fail((rseq, tgt) not in seen_i, f"independent handoff for {mb} missing unread targeted record ({rseq}, {tgt})")
                indep_status[mb] = "unread_listed"
        except StateError as e:
            blockers.append(str(e))
    return shared_ok, indep_status


def _spend_review(merged_budget: Any, config_path: Path | str | None, blockers: list[str]) -> dict[str, Any]:
    from . import spend

    if merged_budget is None:
        return {"available": False, "config_diffs": [], "review_toml": ""}
    ranks = {k: float(v) for k, v in sorted(merged_budget.ceilings.items()) if k in RANKS}
    drives = {k: float(v) for k, v in sorted(merged_budget.ceilings.items()) if k not in RANKS}
    out: dict[str, Any] = {
        "available": True, "zone": merged_budget.zone, "drive": merged_budget.drive,
        "meta": merged_budget.meta, "meta_base": merged_budget.meta_base, "ranks": ranks, "drives": drives,
        "config_diffs": [],
        "review_toml": "\n".join(["[budget.ceilings]", *(f"{k} = {v}" for k, v in drives.items())]) if drives else "",
    }
    if config_path is not None:
        cp = Path(config_path)
        try:
            raw = tomllib.loads(cp.read_text())
        except (OSError, ValueError) as e:
            blockers.append(f"cannot read config {cp} for spend review: {e}")
            return out
        cfg = spend.DEFAULT | (raw.get("budget") or {})
        cfg_ceil = {str(k): float(v) for k, v in (cfg.get("ceilings") or {}).items()}
        cfg_drive = float(cfg["drive"]) if cfg.get("drive") is not None else cfg_ceil.get("2")
        diffs: list[dict[str, Any]] = []
        for field in ("zone", "drive", "meta", "meta_base"):
            if (sv := getattr(merged_budget, field)) != (cv := cfg.get(field)):
                diffs.append({"key": field, "saved": sv, "config": cv})
        for k, sv in ranks.items():
            if cfg_ceil.get(k) != sv:
                diffs.append({"key": f"ceilings.{k}", "saved": sv, "config": cfg_ceil.get(k)})
        needed = {k: sv for k, sv in drives.items() if (eff := cfg_ceil.get(k, cfg_drive)) != sv and not diffs.append({"key": f"ceilings.{k}", "saved": sv, "config": eff})}
        out["config_diffs"] = diffs
        out["review_toml"] = "\n".join(["[budget.ceilings]", *(f"{k} = {v}" for k, v in needed.items())]) if needed else ""
    return out


def _inspect_carry_back(
    db: sqlite3.Connection, src: Path, tbls: Collection[str], *,
    handoff: Path | str | None = None, config_path: Path | str | None = None, home: Path | str | None = None,
) -> tuple[ReturnPreflight, dict[str, Any]]:
    from . import context, hosts, spend
    from .intake import Follower, Heard, Transport
    from .meta import Defect

    blockers: list[str] = []
    def note(bad: object, msg: str) -> bool:
        if bad:
            blockers.append(msg)
        return bool(bad)
    note(db.execute(FENCE_CHECK).fetchone(), f"source {src} is already fenced after a previous return")
    nd = db.execute("select count(*) from deliveries").fetchone()[0] if "deliveries" in tbls else 0
    nu = db.execute("select count(*) from unclaimed where sent = 0").fetchone()[0] if "unclaimed" in tbls else 0
    note(nd, f"pending webhook deliveries ({nd}) must be drained before return to {OLD_RETURN_SHA}")
    note(nu, f"unsent unclaimed frames ({nu}) must be delivered before return")
    note(extra := sorted(k for (k,) in db.execute("select distinct key from state") if k not in LEGACY_STATE_KEYS and not k.startswith(("sent:", "steer:", "question:", "stop:"))), f"unsupported state keys: {', '.join(extra)}")
    inerts: set[str] = set()
    for d, raw_v in db.execute("select drive, value from state where key = 'inert'"):
        inerts.add(d) if raw_v.strip() == "true" else blockers.append(f"invalid inert flag on drive {d}")
    drives = [d for (d,) in db.execute("select drive from state where key = 'seq' order by drive")]
    seen = {d for t in ("subjects", "state", "events", "outbox", "inbox") for (d,) in db.execute(f"select distinct drive from {t}")}
    _fail(no_seq := sorted(seen - set(drives)), f"drives missing state seq: {', '.join(no_seq)}")
    states, non_inert = {d: st for d in drives if (st := load_state(db, d)[0]) is not None}, [d for d in drives if d not in inerts]
    note(behind := [f"{d} ({t})" for d, t in db.execute("select drive, max(seq) from events group by drive") if d not in states or t > states[d].seq], f"unfolded events behind saved state: {', '.join(behind)}")
    crows = db.execute("select row, why from carried order by rowid").fetchall()
    note(len({r for r, _ in crows}) < len(crows), "carried row exists in multiple drives")
    note(bad_w := [r for r, w in crows if w.startswith("split")], f"unsupported carried provenance: {', '.join(bad_w)}")
    open_runs, dead_local, ref_runs, repairs, inflight, paused = [], [], [], [], [], []
    cursors, lanes_by_drive, lane_to_drive, by_id = dict[str, int](), dict[str, set[str]](), dict[str, str](), dict[str, dict[str, Subject]]()
    indep_mbs: dict[str, dict[str, Any]] = {}
    for d, st in states.items():
        rids = {r.id for r in st.of(Run) if r.open}
        for r in sorted((r for r in st.of(Run) if r.open), key=lambda x: x.id):
            ok_dead, detail, pid = _check_run_liveness(d, r, st, inerts)
            if ok_dead:
                dead_local.append({"drive": d, "run": r.id, "role": r.role, "about": r.about, "lane": r.lane, "pid": pid, "stream": r.stream})
            else:
                open_runs.append(detail)
        for r in sorted((r for r in st.of(Run) if not r.open and r.released is False and (r.workspace or hosts.boxed(r))), key=lambda x: x.id):
            open_runs.append(f"{d}:{r.id} (unreleased remote box {r.workspace or r.host or 'remote'})")
        ref_runs.extend(f"{d}:{ln.id}->{ln.run}" for ln in st.of(Lane) if ln.run is not None and ln.run not in rids)
        ref_runs.extend(f"{d}:{a.id}->{a.front}" for a in st.of(Ask) if a.front is not None and a.front not in rids)
        repairs.extend(f"{d}:{s.id}" for s in (*st.of(Release), *st.of(context.Pending)))
        repairs.extend(f"{d}:{a.id}" for a in st.of(Ask) if a.open and a.source.startswith("defect-"))
        repairs.extend(f"{d}:{df.id}" for df in st.of(Defect) if df.open or (isinstance(da := st.subjects.get(df.ask or ""), Ask) and da.open))
        inflight.extend(f"{d}:{s.id}" for s in (*st.of(Post), *st.of(Undo)) if s.open)
        for sid, s in st.subjects.items():
            by_id.setdefault(sid, {})[d] = s
        if d not in inerts:
            fl = st.subjects.get("cci:ccu")
            cur = fl.cursor if isinstance(fl, Follower) else 0
            cur = 0 if note((fl is not None and not isinstance(fl, Follower)) or type(cur) is not int or cur < 0, f"drive {d} has invalid cci:ccu cursor {cur!r}") else cur
            cursors[d], lanes_by_drive[d] = cur, (d_lanes := {s.id for s in st.of(Lane)})
            for lid in sorted(d_lanes):
                lane_to_drive.setdefault(lid, d)
            if any(s.paused is not None for s in st.of(Lane)):
                paused.append(d)
            fl_indep = {s.id: s for s in st.of(Follower) if s.id.startswith("cci:ccu-")}
            ask_indep: dict[str, list[Ask]] = {}
            for a in st.of(Ask):
                if a.open and a.mail and a.mail != "ccu":
                    mb = f"cci:{a.mail}"
                    ask_indep.setdefault(mb, []).append(a) if mb.startswith("cci:ccu-") else blockers.append(f"unsupported drive mailbox {mb} on {d} for {OLD_RETURN_SHA}")
            for mb in sorted(fl_indep.keys() | ask_indep.keys()):
                if note(mb in indep_mbs, f"independent mailbox {mb} exists in multiple drives"):
                    continue
                fl_i, asks_i, cur_vals, bad_cur = fl_indep.get(mb), ask_indep.get(mb, []), set[int](), False
                if fl_i is not None:
                    bad_cur = note(type(fl_i.cursor) is not int or fl_i.cursor < 0, f"drive {d} has invalid {mb} cursor {fl_i.cursor!r}")
                    if not bad_cur:
                        cur_vals.add(fl_i.cursor)
                for a in asks_i:
                    if note(type(a.mail_cursor) is not int or a.mail_cursor < 0, f"drive {d} ask {a.id} has invalid {mb} cursor {a.mail_cursor!r}"):
                        bad_cur = True
                    else:
                        cur_vals.add(a.mail_cursor)
                if not bad_cur and note(len(cur_vals) > 1, f"independent mailbox {mb} on {d} has conflicting cursors {sorted(cur_vals)}"):
                    bad_cur = True
                tgts = set(d_lanes) | {a.operator for a in asks_i if isinstance(a.operator, str) and a.operator}
                indep_mbs[mb] = {"drive": d, "cursor": next(iter(cur_vals)) if cur_vals and not bad_cur else 0, "targets": tgts, "known_seqs": set(), "known_full": {}, "bad": bad_cur}
    if (pi_base := Path(home) if home is not None else (src.parent if src.is_file() else None)) is not None:
        _check_resident_pi_dir(pi_base / "pi", blockers)
    for label, items in (
        ("active run(s) must be stopped or ended", open_runs),
        ("active lane/ask run reference(s)", ref_runs),
        ("repair(s) in flight must finish or be cleared", list(dict.fromkeys(repairs))),
        ("pending post/undo delivery in flight", inflight),
        ("pending outbox action(s) must be drained before return", [f"{dr}:{oid}({k})" for dr, oid, k in db.execute("select drive, id, kind from outbox order by rowid") if k not in LISTENER_OUTBOX or dr in inerts]),
        ("queued inbox row(s) must be drained before return", [f"{dr}:{iid}({k})" for iid, dr, k in db.execute("select id, drive, kind from inbox order by id")]),
    ):
        note(items, f"{label}: {', '.join(items)}")
    note(paused, f"paused drive(s) {', '.join(sorted(paused))} cannot return to {OLD_RETURN_SHA}: old daemon strips Lane.paused in log.decode and lacks pause guards in reduce/intake/daemon/clock")
    min_cur, max_cur = min(cursors.values(), default=0), max(cursors.values(), default=0)
    known_seqs, known_full, active_set = set[int](), dict[int, dict[str, Any]](), set(non_inert)
    if min_cur < max_cur:
        for dr, raw_d in db.execute("select drive, data from events where kind = 'cci.record' and subject = 'cci:ccu' order by seq"):
            if dr in active_set and type(rseq := (ev_d := json.loads(raw_d)).get("seq")) is int and min_cur < rseq <= max_cur:
                known_seqs.add(rseq)
                if "to" in ev_d:
                    note((prev := known_full.get(rseq)) is not None and any(k in prev and k in ev_d and prev[k] != ev_d[k] for k in ("to", "text", "id", "lane", "kind")), f"ambiguous cci:ccu event payload for seq {rseq}")
                    known_full[rseq] = ev_d
    if indep_mbs:
        for dr, sub, raw_d in db.execute("select drive, subject, data from events where kind = 'cci.record' and subject like 'cci:ccu-%' order by seq"):
            if (info := indep_mbs.get(sub)) is not None and dr == info["drive"] and not info["bad"] and type(rseq := (ev_d := json.loads(raw_d)).get("seq")) is int and rseq > info["cursor"]:
                info["known_seqs"].add(rseq)
                if "to" in ev_d:
                    note((prev := info["known_full"].get(rseq)) is not None and any(k in prev and k in ev_d and prev[k] != ev_d[k] for k in ("to", "text", "id", "lane", "kind")), f"ambiguous {sub} event payload for seq {rseq}")
                    info["known_full"][rseq] = ev_d
    shared_ok, indep_status = _check_handoff(handoff, cursors, lanes_by_drive, lane_to_drive, min_cur, max_cur, known_seqs, known_full, indep_mbs, blockers)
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
            if not sid.startswith("cci:ccu-") and not note(sid not in legacy_fls, f"unsupported follower {sid} for {OLD_RETURN_SHA}"):
                followers[sid] = copies
        elif kind is Ruling:
            active_r = [v for d, v in copies.items() if d not in inerts]
            subs[sid] = _same(f"ruling {sid}", active_r or copies.values(), (), blockers)
        elif kind is Heard:
            subs[sid] = dataclasses.replace(_same(f"heard {sid}", copies.values(), ("at",), blockers), at=max(h.at for h in copies.values()))
        elif kind is Hold:
            opens = [h for h in copies.values() if h.open]
            subs[sid] = max(opens, key=lambda h: (h.wait.deadline is not None, h.wait.deadline or 0.0)) if opens else next(iter(copies.values()))
        elif not note(len(copies) > 1, f"subject {sid} is owned by multiple drives"):
            owners[sid], subs[sid] = next(iter(copies.items()))
    if active_b := {d: b for d, b in budgets.items() if d not in inerts}:
        has_meta = (meta_owner := owners.get(spend.META)) in active_b
        b0 = _same("budget", active_b.values(), ("wait", "ceilings", "scoped", *(("meta", "meta_base") if has_meta else ())), blockers)
        ranks = {k: v for k, v in b0.ceilings.items() if k in RANKS}
        note(any({k: v for k, v in b.ceilings.items() if k in RANKS} != ranks for b in active_b.values()), "budget has conflicting rank ceilings across drives")
        if has_meta:
            note(bad_m := [d for d, b in active_b.items() if d != meta_owner and (b.meta != 0.0 or b.meta_base is not None)], f"budget has non-zero meta authority outside {spend.META}: {', '.join(sorted(bad_m))}")
        ceilings = dict(ranks)
        for d, b in active_b.items():
            for k, v in ((k, v) for k, v in b.ceilings.items() if k not in RANKS):
                bad_c = ceilings.get(k, v) != v or ((o := owners.get(k)) in active_b and o != d and active_b[o].ceilings.get(k) != v)
                if not note(bad_c, f"budget has conflicting ceiling for {k} across drives"):
                    ceilings[k] = v
        dls = [b.wait.deadline for b in active_b.values() if b.wait and b.wait.deadline is not None]
        mb = active_b[meta_owner] if has_meta else b0
        subs["budget"] = dataclasses.replace(b0, wait=Wait(deadline=max(dls)) if dls else None, ceilings=ceilings, meta=mb.meta, meta_base=mb.meta_base, scoped=False)
    return_outbox: list[tuple[str, str, str]] = []
    if active_tr := [t for d, t in transports.items() if d not in inerts]:
        att = max(max(1, t.attempt) for t in active_tr)
        subs["transport"] = Transport(id="transport", wait=None, attempt=att, tries=0, up=None)
        return_outbox.append(("return:transport", "subscribe", json.dumps({"attempt": att})))
    for fid, copies in sorted(followers.items()):
        if not (active_fl := {d: fl for d, fl in copies.items() if d not in inerts}):
            continue
        att, fl_curs = max(max(1, fl.attempt) for fl in active_fl.values()), {fl.cursor for fl in active_fl.values()}
        note(fid != "cci:ccu" and len(fl_curs) > 1, f"follower {fid} has skewed cursors across drives")
        subs[fid] = Follower(id=fid, wait=None, attempt=att, tries=0, up=None, cursor=max_cur if fid == "cci:ccu" else max(fl_curs))
        return_outbox.append((f"return:{fid}", "cci.follow", json.dumps({"drive": fid.removeprefix("cci:"), "attempt": att})))
    spend_info = _spend_review(subs.get("budget"), config_path, blockers)
    preflight = ReturnPreflight(
        source=str(src), target_sha=OLD_RETURN_SHA, drives=tuple(non_inert), inert=tuple(sorted(inerts)),
        blockers=tuple(blockers), dead_local_runs=tuple(dead_local),
        shared_mailbox={"cursors": dict(sorted(cursors.items())), "min_cursor": min_cur, "max_cursor": max_cur, "skewed": min_cur < max_cur, "handoff_required": min_cur < max_cur, "handoff_verified": shared_ok},
        independent_mailboxes={mb: {"drive": info["drive"], "cursor": info["cursor"], "targets": sorted(info["targets"]), "status": indep_status[mb]} for mb, info in sorted(indep_mbs.items())},
        spend_ceilings=spend_info,
    )
    return preflight, {"subs": subs, "states": states, "defects": defects, "sent": sent, "steers": steers, "return_outbox": return_outbox}


def carry_back_preflight(
    store: DriveLog | Path | str, *,
    handoff: Path | str | None = None, config_path: Path | str | None = None, home: Path | str | None = None,
) -> ReturnPreflight:
    """Read-only preflight before stopping the daemon or calling carry_back(); never acquires WriterLock or mutates."""
    is_log = isinstance(store, DriveLog)
    src = store.path if is_log else Path(store)
    _fail(not is_log and not src.exists(), f"{src} does not exist")
    with nullcontext(store.db) if is_log else closing(open_live_read(src)) as db:
        tbls = {n for (n,) in db.execute("select name from sqlite_schema where type = 'table'")}
        _fail(DRIVE_TABLES - tbls or "drive" not in {r[1] for r in db.execute("pragma table_info(subjects)")}, f"{src} is not a DriveLog")
        return _inspect_carry_back(db, src, tbls, handoff=handoff, config_path=config_path, home=home)[0]


def carry_back(
    store: DriveLog | Path | str, dest: Path | str, *,
    lock_path: Path | None = None, handoff: Path | str | None = None, home: Path | str | None = None,
) -> int:
    """Return a quiet one-lane-one-drive DriveLog into a fresh legacy Log for OLD_RETURN_SHA and fence the source."""
    with WriterLock("carry_back", path=lock_path):
        is_log, out = isinstance(store, DriveLog), Path(dest)
        src = store.path if is_log else Path(store)
        _fail(not is_log and not src.exists(), f"{src} does not exist")
        _fail(src.resolve() == out.resolve(), f"{src} and {out} are the same file")
        _fail(out.exists(), f"{out} already exists; reverse transfer writes a fresh file")
        with nullcontext(store.db) if is_log else closing(open_live_read(src)) as db:
            tbls = {n for (n,) in db.execute("select name from sqlite_schema where type = 'table'")}
            _fail(DRIVE_TABLES - tbls or "drive" not in {r[1] for r in db.execute("pragma table_info(subjects)")}, f"{src} is not a DriveLog")
            preflight, plan = _inspect_carry_back(db, src, tbls, handoff=handoff, home=home)
            _fail(preflight.blockers, f"cannot return {src} to {OLD_RETURN_SHA}; clear {len(preflight.blockers)} blocker(s) and rerun:\n" + "\n".join(f"- {b}" for b in preflight.blockers))
            heard_rows = db.execute("select distinct frame from heard order by frame").fetchall() if "heard" in tbls else []
            ev_rows = db.execute("select seq, at, kind, subject, data from events order by seq").fetchall()
        merged = sync_lanes(State(), State(MappingProxyType(plan["subs"]), max((s.seq for s in plan["states"].values()), default=0), MappingProxyType(plan["defects"])))
        with closing((staged := Log("")).db):
            staged.db.executemany("insert into events values(?,?,?,?,?)", ev_rows)
            staged.db.executemany("insert into outbox values(?,?,?)", plan["return_outbox"])
            if heard_rows:
                staged.db.executemany("insert or ignore into heard values(?)", heard_rows)
            staged.persist(State(), merged, plan["sent"], full=True)
            if plan["steers"]:
                staged.db.executemany(UPSERT_META, list(plan["steers"].items()))
            try:
                staged.replay(), staged.events(), staged.pending(), staged.queued()
            except ValueError as e:
                raise StateError(f"reverse transfer produced unreadable legacy log: {e}") from e
            out.parent.mkdir(parents=True, exist_ok=True)
            tmp = out.with_name(f".{out.name}.{os.getpid()}.tmp")
            try:
                os.close(os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600))
                with closing(sqlite3.connect(tmp, isolation_level=None)) as dst:
                    staged.db.backup(dst)
                with open(tmp, "r+b") as tf:
                    os.fsync(tf.fileno())
                _fence_drive_db(store, src, tbls)
                os.replace(tmp, out)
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

