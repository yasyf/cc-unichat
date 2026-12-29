from __future__ import annotations

import dataclasses
import fcntl
import hashlib
import json
import os
import sqlite3
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, suppress
from pathlib import Path
from types import MappingProxyType
from typing import Any

from . import clock, meta
from .model import (
    Effect,
    Event,
    Lane,  # noqa: F401 - retained for reverse conversion
    Ruling,  # noqa: F401 - retained for reverse conversion
    Run,
    State,
    Subject,
    Undo,
    Wait,
    live_post,
    ref_changes,
    ref_targets,
    until,
)
from .reduce import drive_lane, reduce, sync_lanes  # noqa: F401 - sync_lanes retained for reverse conversion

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
RANKS = frozenset({"0", "1", "2", "meta"})
UPSERT_SUB = "insert into subjects values(?,?,?) on conflict(id) do update set kind=excluded.kind, data=excluded.data"
UPSERT_META = "insert into state values(?,?) on conflict(key) do update set value=excluded.value"
INBOX_INS = "insert into inbox (kind, subject, data) values (?, ?, ?)"
INDEX = "insert into search(rowid, drive, data) values(?,?,?)"
SCALARS = (str, int, float, bool, type(None))
EMPTY_DIGEST = hashlib.sha256().hexdigest()
HANDOVER_KEYS = frozenset(("seq", "count", "gen", "inbox", "outbox"))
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

    def steer_receipt(self, request_id: str) -> dict[str, Any] | None:
        on, d = self._on
        found = self.db.execute(f"select value from state where {on}key = ?", (*d, f"steer:{request_id}")).fetchone()
        return json.loads(found[0]) if found else None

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
                if kind == "cci.record" and isinstance(rid := payload.get("request_id"), str):
                    rec = json.dumps({"seq": seq, "lane": (payload.get("to") or [""])[0].partition("@")[0], "text": payload.get("text", "")})
                    self.db.execute(DRIVE_META if d else UPSERT_META, (*d, f"steer:{rid}", rec))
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
            self.db.executescript(DRIVE_SCHEMA)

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
            "steer_receipt",
        ):
            return lambda drive, *a, **kw: getattr(self.of(drive), name)(*a, **kw)
        raise AttributeError(name)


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


def digest(db: sqlite3.Connection, sql: str) -> str:
    h = hashlib.sha256()
    for r in db.execute(sql):
        h.update(json.dumps(r, separators=(",", ":")).encode() + b"\n")
    return h.hexdigest()


def stamp(db: sqlite3.Connection) -> dict[str, Any]:
    tables = {name for (name,) in db.execute("select name from sqlite_schema where type = 'table'")}
    q_ev = "select coalesce(max(seq), 0), count(*) from events"
    seq, count = db.execute(q_ev).fetchone() if "events" in tables else (0, 0)
    gen = db.execute("select value from state where key = 'handover.gen'").fetchone() if "state" in tables else None
    q_in = "select id, kind, subject, data, frame from inbox order by id"
    q_out = "select id, kind, data from outbox order by id"
    return {
        "seq": seq,
        "count": count,
        "gen": json.loads(gen[0]) if gen else 0,
        "inbox": digest(db, q_in) if "inbox" in tables else EMPTY_DIGEST,
        "outbox": digest(db, q_out) if "outbox" in tables else EMPTY_DIGEST,
    }


def open_live_read(live: Path) -> sqlite3.Connection:
    db = sqlite3.connect(f"{live.resolve().as_uri()}?mode=rw", uri=True, isolation_level=None, timeout=30.0)
    try:
        db.execute("pragma query_only = on")
    except BaseException:
        db.close()
        raise
    return db


def load_handover(db: sqlite3.Connection, copy: Path) -> dict[str, Any]:
    found = db.execute("select value from state where key = 'handover'").fetchone()
    try:
        base = json.loads(found[0]) if found else None
    except ValueError as e:
        raise StateError(f"{copy} handover baseline invalid: {e}") from e
    ints, strs = ("seq", "count", "gen"), ("inbox", "outbox")
    bad = not isinstance(base, dict) or base.keys() != HANDOVER_KEYS
    if bad or any(type(base[k]) is not int for k in ints) or any(type(base[k]) is not str for k in strs):
        raise StateError(f"{copy} has no compatible handover baseline")
    return base


def check_live(dst: sqlite3.Connection, base: Mapping[str, Any], live: Path) -> None:
    cur = stamp(dst)
    if cur["seq"] != base["seq"]:
        raise StateError(
            f"{live} moved from seq {base['seq']} to {cur['seq']} after the handover; only one copy may write"
        )
    if cur != base:
        changed = ", ".join(k for k in ("gen", "count", "inbox", "outbox") if cur[k] != base[k])
        raise StateError(f"{live} changed ({changed}) after the handover; only one copy may write")


def hand_over(live: Path, copy: Path, *, lock_path: Path | None = None) -> int:
    with WriterLock("handover", path=lock_path):
        if not live.exists():
            raise StateError(f"{live} does not exist")
        if is_drive_log(live):
            raise StateError(f"{live} is a multi-drive DriveLog; legacy handover supports single-log stores only")
        if copy.exists():
            raise StateError(f"{copy} already exists; a handover writes a fresh copy")
        with closing(open_live_read(live)) as src:
            mark = stamp(src)
            try:
                with closing(sqlite3.connect(copy, isolation_level=None)) as dst:
                    src.backup(dst)
                    dst.executescript(SCHEMA)
                    dst.execute(UPSERT_META, ("handover", json.dumps(mark)))
            except BaseException:
                for p in (copy, Path(f"{copy}-wal"), Path(f"{copy}-shm")):
                    p.unlink(missing_ok=True)
                raise
        return mark["seq"]


def give_back(copy: Path, live: Path, *, lock_path: Path | None = None) -> int:
    with WriterLock("give_back", path=lock_path):
        if not copy.exists() or not live.exists():
            raise StateError(f"{copy if not copy.exists() else live} does not exist")
        if is_drive_log(copy) or is_drive_log(live):
            raise StateError("legacy handover --back supports single-log stores only; DriveLog has no reverse path")
        if copy.resolve() == live.resolve():
            raise StateError(f"{copy} and {live} are the same file")
        with closing((back := Log(copy)).db) as src:
            base = load_handover(src, copy)
            with closing(open_live_read(live)) as check:
                check_live(check, base, live)
            back.replay()
            with closing(sqlite3.connect("", isolation_level=None)) as staged:
                src.backup(staged)
                staged.execute("delete from state where key = 'handover'")
                staged.execute(UPSERT_META, ("handover.gen", json.dumps(base["gen"] + 1)))
                with closing(sqlite3.connect(live, isolation_level=None, timeout=30.0)) as dst:
                    check_live(dst, base, live)
                    staged.backup(dst)
                    return high_water(dst)


def high_water(db: sqlite3.Connection) -> int:
    return db.execute("select coalesce(max(seq), 0) from events").fetchone()[0]
