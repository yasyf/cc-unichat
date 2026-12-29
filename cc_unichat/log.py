from __future__ import annotations

import dataclasses
import fcntl
import hashlib
import json
import os
import re
import sqlite3
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, nullcontext, suppress
from decimal import ROUND_FLOOR, ROUND_HALF_UP, Decimal
from pathlib import Path
from types import MappingProxyType
from typing import Any

from . import clock, doc, meta
from .model import (
    Ask,
    Decision,
    Effect,
    Event,
    Hold,
    Lane,
    Record,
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
OWNING = tuple("asks parent about ask change decision run release record target source lane scope".split())
LISTENER_OUTBOX = frozenset({"subscribe", "cci.follow", "hear", "cci.reads"})
DRIVE_TABLES = frozenset("events outbox subjects state inbox carried".split())
LEGACY_CCI_DRIVES = frozenset("ccu context github trunk".split())
ARCHIVE_REF = "archive"
CITED_RULING = re.compile(r"(?<![A-Za-z0-9_/-])ruling-[0-9]+(?![A-Za-z0-9_/-])")
LEGACY_STATE_KEYS = frozenset("seq schema defects inert source_log search.below".split())
LEGACY_CARRIED_EXACT = frozenset(
    (
        "closed lane", "closed ask", "closed history", "unowned", "explicitly archived",
        "global", "archived outbox", "closed mail", "stale heard", "archived inbox",
    )
)
LEGACY_CARRIED_PREFIX = ("cross-lane: ", "closed scope: ", "closed source: ", "multi-lane: ", "refetch on demand: ")
LEGACY_ONLY_REREAD = frozenset(("config.fetch", "context.read"))
NEW_ONLY_HANDLERS = frozenset("drive.paused drive.resumed operator.bound ref.changed slots.available".split())
LEGACY_EXECUTORS = frozenset(
    "cci.reads change.compare change.grade change.port change.read channel.create config.fetch context.file "
    "context.pr context.read context.write enqueue hear host.release judge lane.stop operator.tell publish react "
    "run.check run.follow run.start run.steer run.stop status title withdraw subscribe cci.follow canvas rewrite".split()
)
OLD_RETURN_SHA = "14c08725b2b272297ee0b177d40253a895d5009f"
RANKS = frozenset({"0", "1", "2", "meta"})
CREATED = re.compile(r"[a-z]+-(\d+)")
TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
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
                self.db.execute("begin immediate")
                with self.db:
                    self.db.executemany(INDEX, found)
                filled += len(found)
            return filled
        first = self.db.execute("select rowid from search order by rowid limit 1").fetchone()
        below, filled = first[0] if first else 1 << 62, 0
        query = "select seq, subject, data from events where seq < ? order by seq desc limit ?"
        while rows := self.db.execute(query, (below, batch)).fetchall():
            found = [(seq, to, data) for seq, subject, data in rows if (to := scope(state, subject, json.loads(data)))]
            self.db.execute("begin immediate")
            with self.db:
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
                raise StateError(f"{self.path} is a legacy single-log DB; transfer it explicitly with carry()")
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

    def fill(self, batch: int = 1000, *, steps: int | None = None) -> int:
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
                self.db.execute("begin immediate")
                with self.db:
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
            self.db.execute("begin immediate")
            with self.db:
                self.db.executemany(INDEX, found)
            filled += len(found)
        return filled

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
                else Follower(id=s.id, wait=None, attempt=att, tries=0, up=None, cursor=cur)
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


def _same[S: Subject](label: str, items: Collection[S], skip: Collection[str]) -> S:
    first = next(iter(items))
    diff = [f.name for f in dataclasses.fields(first) if f.name not in skip and any(getattr(x, f.name) != getattr(first, f.name) for x in items)]
    _fail(diff, f"{label} has conflicting {', '.join(diff)} across drives")
    return first


@contextmanager
def _open_drive_db(store: DriveLog | Path | str) -> Iterator[sqlite3.Connection]:
    is_log = isinstance(store, DriveLog)
    src = store.path if is_log else Path(store)
    _fail(not is_log and not src.exists(), f"{src} does not exist")
    with nullcontext(store.db) if is_log else closing(open_live_read(src)) as db:
        tbls = {n for (n,) in db.execute("select name from sqlite_schema where type = 'table'")}
        cols = {r[1] for r in db.execute("pragma table_info(subjects)")}
        _fail(DRIVE_TABLES - tbls or "drive" not in cols, f"{src} is not a DriveLog")
        yield db


def _drive_states(db: sqlite3.Connection) -> tuple[list[str], set[str], list[str], dict[str, State]]:
    inerts: set[str] = set()
    for d, raw_v in db.execute("select drive, value from state where key = 'inert'"):
        try:
            _fail(json.loads(raw_v) is not True, f"invalid inert flag on drive {d}")
        except ValueError as e:
            raise StateError(f"invalid inert flag on drive {d}: {e}") from e
        inerts.add(d)
    drives = [d for (d,) in db.execute("select drive from state where key = 'seq' order by drive")]
    seen = {d for t in ("subjects", "state", "events", "outbox", "inbox") for (d,) in db.execute(f"select distinct drive from {t}")}
    _fail(no_seq := sorted(seen - set(drives)), f"drives missing state seq: {', '.join(no_seq)}")
    states = {d: st for d in drives if (st := load_state(db, d)[0]) is not None}
    return drives, inerts, [d for d in drives if d not in inerts], states


def _ccu_meta(db: sqlite3.Connection, states: Mapping[str, State], non_inert: Sequence[str]) -> tuple[Any, ...]:
    from .intake import Follower

    cursors, lanes_by_drive, lane_to_drive, paused = dict[str, int](), dict[str, set[str]](), dict[str, str](), []
    for d in non_inert:
        fl = (st := states[d]).subjects.get("cci:ccu")
        _fail(fl is not None and not isinstance(fl, Follower), f"drive {d} has invalid cci:ccu subject")
        cur = fl.cursor if isinstance(fl, Follower) else 0
        _fail(type(cur) is not int or cur < 0, f"drive {d} has invalid cci:ccu cursor {cur!r}")
        cursors[d], lanes_by_drive[d] = cur, (d_lanes := {s.id for s in st.of(Lane)})
        for lid in sorted(d_lanes):
            _fail(lid in lane_to_drive, f"lane {lid} is owned by multiple drives")
            lane_to_drive[lid] = d
        if any(s.paused is not None for s in st.of(Lane)):
            paused.append(d)
    min_cur, max_cur = min(cursors.values(), default=0), max(cursors.values(), default=0)
    known_seqs, known_full, active_set = set[int](), dict[int, dict[str, Any]](), set(non_inert)
    if min_cur < max_cur:
        q = "select drive, data from events where kind = 'cci.record' and subject = 'cci:ccu' order by seq"
        for dr, raw_d in db.execute(q):
            if dr not in active_set:
                continue
            ev_data = json.loads(raw_d)
            if type(rseq := ev_data.get("seq")) is int and min_cur < rseq <= max_cur:
                known_seqs.add(rseq)
                if "to" in ev_data:
                    prev = known_full.get(rseq)
                    clash = prev is not None and any(k in prev and k in ev_data and prev[k] != ev_data[k] for k in ("to", "text", "id", "lane", "kind"))
                    _fail(clash, f"ambiguous cci:ccu event payload for seq {rseq}")
                    known_full[rseq] = ev_data
    return cursors, min_cur, max_cur, sorted(paused), lanes_by_drive, lane_to_drive, known_seqs, known_full


def _record_evidence(rec: Mapping[str, Any], seq_n: int) -> tuple[str, str | None]:
    raw_text, refs = rec.get("text"), rec.get("refs")
    _fail(raw_text is not None and not isinstance(raw_text, str), f"invalid text for cci:ccu seq {seq_n}")
    _fail(refs is not None and not isinstance(refs, Mapping), f"invalid refs for cci:ccu seq {seq_n}")
    raw_path = refs.get("path") if isinstance(refs, Mapping) and "path" in refs else rec.get("path")
    path_val, file_text = None, ""
    if raw_path is not None:
        _fail(not isinstance(raw_path, str) or not raw_path.strip(), f"invalid evidence path for cci:ccu seq {seq_n}")
        _fail(not (p := Path(raw_path)).is_file(), f"missing retrievable record evidence file {raw_path!r} for cci:ccu seq {seq_n}")
        try:
            file_text = p.read_text()
        except OSError as e:
            raise StateError(f"unreadable record evidence file {raw_path!r} for cci:ccu seq {seq_n}: {e}") from e
        _fail(not file_text.strip(), f"empty record evidence file {raw_path!r} for cci:ccu seq {seq_n}")
        path_val = raw_path
    text_val = raw_text if isinstance(raw_text, str) and raw_text.strip() else file_text
    _fail(not text_val.strip(), f"missing retrievable record evidence for cci:ccu seq {seq_n}")
    return text_val, path_val


def _ccu_targets(raw_to: Any, seq_n: int, lane_to_drive: Mapping[str, str]) -> list[tuple[str, str]]:
    _fail(not isinstance(raw_to, list | tuple) or any(not isinstance(t, str) for t in raw_to), f"missing or invalid target list for cci:ccu seq {seq_n}")
    out: dict[str, str] = {}
    for t in raw_to:
        if ("@" not in t or t.endswith("@ccu")) and (drv := lane_to_drive.get(lid := t.removesuffix("@ccu"))) is not None:
            out.setdefault(drv, lid)
    return list(out.items())


def _parse_ccu_records(
    records: Iterable[Mapping[str, Any]], lane_to_drive: Mapping[str, str], cursors: Mapping[str, int],
    paused: Collection[str], min_cur: int, max_cur: int, known_seqs: Collection[int],
    known_full: Mapping[int, Mapping[str, Any]], since: int | None, through: int | None,
) -> dict[str, Any]:
    by_seq: dict[int, tuple[Mapping[str, Any], dict[str, Any]]] = {}
    for rec in records:
        _fail(not isinstance(rec, Mapping), "cci:ccu record must be a mapping")
        _fail("drive" in rec and rec["drive"] != "ccu", f"independent mailbox {rec.get('drive')!r} cannot be combined with cci:ccu")
        _fail("mailbox" in rec and rec["mailbox"] != "cci:ccu", f"independent mailbox {rec.get('mailbox')!r} cannot be combined with cci:ccu")
        _fail(type(rseq := rec.get("seq")) is not int or rseq <= 0, f"invalid cci:ccu record seq {rseq!r}")
        canon = {k: rec[k] for k in ("drive", "seq", "id", "kind", "lane", "to", "text", "refs", "re", "topic") if k in rec}
        if rseq in by_seq:
            _fail(canon != by_seq[rseq][1], f"ambiguous duplicate cci:ccu record seq {rseq}")
            continue
        by_seq[rseq] = (rec, canon)
    eff_since, eff_through = (min_cur if since is None else since), (max(by_seq, default=0) if through is None else through)
    _fail(type(eff_since) is not int or eff_since < 0, f"invalid since cursor {since!r}")
    _fail(type(eff_through) is not int or eff_through < 0, f"invalid through cursor {through!r}")
    covered = sorted(s for s in by_seq if min_cur < s <= max_cur)
    if min_cur < max_cur:
        _fail(eff_since > min_cur, f"incomplete cci:ccu source coverage: since {eff_since} > min cursor {min_cur}")
        _fail(eff_through < max_cur, f"incomplete cci:ccu source coverage: through {eff_through} < max cursor {max_cur}")
        _fail(miss := sorted(set(known_seqs) - set(covered)), f"incomplete cci:ccu source coverage: missing seqs {miss}")
    paused_set, entries = set(paused), list[dict[str, Any]]()
    for rseq in covered:
        rec = by_seq[rseq][0]
        _fail("to" not in rec, f"incomplete cci:ccu record seq {rseq}: missing 'to' targets")
        targets = _ccu_targets(rec["to"], rseq, lane_to_drive)
        if (ev_full := known_full.get(rseq)) is not None:
            for k in ("to", "id", "lane", "kind"):
                _fail(k in ev_full and k in rec and ev_full[k] != rec[k], f"ambiguous cci:ccu record seq {rseq} ({k})")
            _fail(isinstance(ev_full.get("text"), str) and isinstance(rec.get("text"), str) and ev_full["text"] != rec["text"], f"ambiguous cci:ccu record seq {rseq} (text)")
        if not (unread := [(drv, lid) for drv, lid in targets if cursors[drv] < rseq <= max_cur]):
            continue
        text_val, path_val = _record_evidence(rec, rseq)
        _fail((ev_full := known_full.get(rseq)) is not None and isinstance(ev_full.get("text"), str) and ev_full["text"] != text_val, f"ambiguous cci:ccu record seq {rseq} (text)")
        extra = {dst: rec[src] for src, dst in (("id", "id"), ("lane", "from"), ("kind", "kind")) if isinstance(rec.get(src), str) and rec[src]}
        if path_val is not None:
            extra["path"] = path_val
        for drv, lid in sorted(unread):
            entries.append({"seq": rseq, "drive": drv, "lane": lid, "paused": drv in paused_set, "mailbox": "cci:ccu", "to": list(rec["to"]), "text": text_val} | extra)
    return {
        "mailbox": "cci:ccu", "cursor": max_cur, "min_cursor": min_cur, "cursors": dict(sorted(cursors.items())),
        "paused": sorted(paused_set), "since": eff_since, "through": max(eff_through, max_cur) if min_cur == max_cur else eff_through,
        "covered_seqs": covered, "entries": entries,
    }


def build_cci_handoff(
    store: DriveLog | Path | str, records: Iterable[Mapping[str, Any]], dest: Path | str,
    *, since: int | None = None, through: int | None = None,
) -> dict[str, Any]:
    """Write a durable private handoff list of unread targeted cci:ccu (seq, drive) records through max cursor."""
    _fail((out := Path(dest)).exists(), f"{out} already exists; handoff writes a fresh file")
    with _open_drive_db(store) as db:
        _, _, non_inert, states = _drive_states(db)
        cursors, min_cur, max_cur, paused, _, lane_to_drive, known_seqs, known_full = _ccu_meta(db, states, non_inert)
        payload = _parse_ccu_records(records, lane_to_drive, cursors, paused, min_cur, max_cur, known_seqs, known_full, since, through)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(f".{out.name}.{os.getpid()}.tmp")
    try:
        with os.fdopen(os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
            f.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        os.replace(tmp, out)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return payload


def _check_handoff(
    handoff: Path | str | None, cursors: Mapping[str, int], lanes_by_drive: Mapping[str, set[str]],
    lane_to_drive: Mapping[str, str], paused: Sequence[str], min_cur: int, max_cur: int,
    known_seqs: Collection[int], known_full: Mapping[int, Mapping[str, Any]], cci_records: Iterable[Mapping[str, Any]] | None,
) -> None:
    _fail(handoff is None, f"skewed cci:ccu cursors ({dict(sorted(cursors.items()))}) require a durable private handoff list before return")
    _fail(not (hpath := Path(handoff)).is_file(), f"missing cci:ccu handoff list: {hpath}")  # type: ignore[arg-type]
    try:
        doc = json.loads(hpath.read_text())
    except (OSError, ValueError) as e:
        raise StateError(f"invalid cci:ccu handoff list {hpath}: {e}") from e
    _fail(not isinstance(doc, dict), f"invalid cci:ccu handoff list {hpath}: expected JSON object")
    _fail(doc.get("mailbox") != "cci:ccu", f"handoff list mailbox must be 'cci:ccu', got {doc.get('mailbox')!r}")
    _fail(type(doc.get("cursor")) is not int or doc["cursor"] != max_cur, f"handoff cursor must equal {max_cur}")
    _fail(doc.get("cursors") != dict(sorted(cursors.items())), "handoff cursors do not match non-inert drives")
    _fail(type(doc.get("since")) is not int or doc["since"] > min_cur, "handoff list has incomplete source coverage (since)")
    _fail(type(doc.get("through")) is not int or doc["through"] < max_cur, "handoff list has incomplete source coverage (through)")
    cov = doc.get("covered_seqs")
    _fail(not isinstance(cov, list) or any(type(s) is not int for s in cov) or len(set(cov)) != len(cov), "handoff list has invalid or duplicate covered_seqs")
    cov_set = set(cov)
    _fail(miss := sorted(set(known_seqs) - cov_set), f"handoff list has incomplete source coverage: missing seqs {miss}")
    _fail(not isinstance(entries := doc.get("entries"), list), "handoff list entries must be a list")
    seen_pairs: dict[tuple[int, str], dict[str, Any]] = {}
    for entry in entries:
        _fail(not isinstance(entry, dict), "handoff list entry must be an object")
        _fail(entry.get("mailbox") != "cci:ccu", f"handoff entry uses independent mailbox {entry.get('mailbox')!r}")
        rseq, drv, lid = entry.get("seq"), entry.get("drive"), entry.get("lane")
        _fail(type(rseq) is not int or rseq <= 0, f"invalid handoff entry seq {rseq!r}")
        _fail(not isinstance(drv, str) or drv not in cursors, f"handoff entry names unknown drive {drv!r}")
        _fail(not isinstance(lid, str) or lid not in lanes_by_drive[drv], f"handoff entry lane {lid!r} not on {drv}")
        _fail(not (cursors[drv] < rseq <= max_cur) or rseq not in cov_set, f"handoff entry ({rseq}, {drv}) outside unread window")
        _fail((pair := (rseq, drv)) in seen_pairs, f"duplicate handoff entry ({rseq}, {drv})")
        text_val, _ = _record_evidence(entry, rseq)
        if (ev_full := known_full.get(rseq)) is not None:
            _fail(isinstance(ev_full.get("text"), str) and ev_full["text"] != text_val, f"ambiguous handoff entry ({rseq}, {drv}): text mismatch")
            _fail(isinstance(ev_full.get("id"), str) and "id" in entry and ev_full["id"] != entry["id"], f"ambiguous handoff entry ({rseq}, {drv}): id mismatch")
        seen_pairs[pair] = entry | {"text": text_val}
    for rseq, ev_full in known_full.items():
        for drv, _ in _ccu_targets(ev_full.get("to"), rseq, lane_to_drive):
            _fail(cursors[drv] < rseq <= max_cur and (rseq, drv) not in seen_pairs, f"handoff list missing unread targeted record ({rseq}, {drv})")
    if cci_records is not None:
        exp = _parse_ccu_records(cci_records, lane_to_drive, cursors, paused, min_cur, max_cur, known_seqs, known_full, doc["since"], doc["through"])
        exp_pairs = {(e["seq"], e["drive"]): e for e in exp["entries"]}
        _fail(seen_pairs.keys() != exp_pairs.keys(), "handoff list entries do not match cci:ccu source records")
        for pair, want in exp_pairs.items():
            got = seen_pairs[pair]
            _fail(got["lane"] != want["lane"] or got["text"] != want["text"], f"ambiguous handoff entry {pair}: evidence does not match cci:ccu source")


def carry_back(
    store: DriveLog | Path | str, dest: Path | str, *,
    lock_path: Path | None = None, handoff: Path | str | None = None,
    cci_records: Iterable[Mapping[str, Any]] | None = None,
) -> int:
    """Merge a one-lane-one-drive DriveLog back into a fresh legacy Log for OLD_RETURN_SHA under writer exclusion."""
    from . import spend
    from .intake import Follower, Heard, Transport
    from .reduce import HANDLERS

    with WriterLock("carry_back", path=lock_path):
        is_log, out = isinstance(store, DriveLog), Path(dest)
        src = store.path if is_log else Path(store)
        _fail(not is_log and not src.exists(), f"{src} does not exist")
        _fail(src.resolve() == out.resolve(), f"{src} and {out} are the same file")
        _fail(out.exists(), f"{out} already exists; reverse transfer writes a fresh file")
        with _open_drive_db(store) as db:
            tbls = {n for (n,) in db.execute("select name from sqlite_schema where type = 'table'")}
            _fail("deliveries" in tbls and db.execute("select 1 from deliveries limit 1").fetchone(), f"pending webhook deliveries must be drained before return to {OLD_RETURN_SHA}")
            _fail("unclaimed" in tbls and db.execute("select 1 from unclaimed where sent = 0 limit 1").fetchone(), "unsent unclaimed frames must be delivered before return")
            extra = sorted(k for (k,) in db.execute("select distinct key from state") if k not in LEGACY_STATE_KEYS and not k.startswith(("sent:", "steer:")))
            _fail(extra, f"unsupported state keys: {', '.join(extra)}")
            drives, inerts, non_inert, states = _drive_states(db)
            ev_top = db.execute("select drive, max(seq) from events group by drive").fetchall()
            _fail(behind := [f"{d} ({t})" for d, t in ev_top if d not in states or t > states[d].seq], f"behind: {behind}")
            crows = db.execute("select row, why from carried order by rowid").fetchall()
            _fail(len({r for r, _ in crows}) < len(crows), "carried row exists in multiple drives")
            _fail(bad_w := [r for r, w in crows if w not in LEGACY_CARRIED_EXACT and not w.startswith(LEGACY_CARRIED_PREFIX)], f"unsupported carried provenance: {', '.join(bad_w)}")
            cursors, min_cur, max_cur, paused, lanes_by_drive, lane_to_drive, known_seqs, known_full = _ccu_meta(db, states, non_inert)
            if min_cur < max_cur or handoff is not None:
                _check_handoff(handoff, cursors, lanes_by_drive, lane_to_drive, paused, min_cur, max_cur, known_seqs, known_full, cci_records)
            _fail(
                paused,
                f"cannot return paused drive(s) {', '.join(paused)} to {OLD_RETURN_SHA}: old daemon strips Lane.paused "
                "in log.decode and lacks pause guards in reduce (schedule/settle/deliver), intake (cci_record/reading), "
                "daemon (resume/started), and clock.deadlines; paused work and incoming mail would silently resume",
            )
            _fail(any(type(n) is not int or n < 0 for st in states.values() for n in st.defects.values()), "invalid defect")
            defects = {k: sum(st.defects.get(k, 0) for st in states.values()) for st in states.values() for k in st.defects}
            q_s = "select key, value from state where drive = ? and key like 'sent:%' order by rowid"
            srows = [(a, p) for d in drives for a, p in baselines(db.execute(q_s, (d,))).items()]
            _fail(len({a for a, _ in srows}) < len(srows), "sent baseline exists in multiple drives")
            sent, steers = dict(srows), dict[str, str]()
            for _, k, raw_v in db.execute("select drive, key, value from state where key like 'steer:%' order by rowid"):
                _fail(k in steers, f"steer receipt {k} exists in multiple drives")
                try:
                    rec = json.loads(raw_v)
                except ValueError as e:
                    raise StateError(f"invalid steer receipt {k}: {e}") from e
                _fail(not isinstance(rec, dict) or type(rec.get("seq")) is not int or not isinstance(rec.get("lane"), str) or not isinstance(rec.get("text"), str), f"invalid steer receipt {k}")
                steers[k] = raw_v
            by_id: dict[str, dict[str, Subject]] = {}
            for d, st in states.items():
                for sid, s in st.subjects.items():
                    by_id.setdefault(sid, {})[d] = s
            subs, owners, budgets, transports, followers = dict[str, Subject](), dict[str, str](), dict[str, Any](), dict[str, Any](), dict[str, dict[str, Any]]()
            legacy_fls = {f"cci:{d}" for d in LEGACY_CCI_DRIVES}
            for sid, copies in by_id.items():
                _fail(len(ks := {type(s) for s in copies.values()}) > 1, f"subject {sid} has conflicting kinds across drives")
                kind = next(iter(ks))
                if kind.__name__ == "Budget" and sid == "budget":
                    budgets = copies
                elif kind is Transport and sid == "transport":
                    transports = copies
                elif kind is Follower:
                    if not sid.startswith("cci:ccu-"):
                        _fail(sid not in legacy_fls, f"unsupported follower {sid} for {OLD_RETURN_SHA}")
                        followers[sid] = copies
                elif kind is Ruling:
                    active_r = [v for d, v in copies.items() if d not in inerts]
                    subs[sid] = _same(f"ruling {sid}", active_r or copies.values(), ())
                elif kind is Heard:
                    subs[sid] = dataclasses.replace(_same(f"heard {sid}", copies.values(), ("at",)), at=max(h.at for h in copies.values()))
                elif kind is Hold:
                    opens = [h for h in copies.values() if h.open]
                    subs[sid] = max(opens, key=lambda h: (h.wait.deadline is not None, h.wait.deadline or 0.0)) if opens else next(iter(copies.values()))
                else:
                    _fail(len(copies) > 1, f"subject {sid} is owned by multiple drives")
                    owners[sid], subs[sid] = next(iter(copies.items()))
            if active_b := {d: b for d, b in budgets.items() if d not in inerts}:
                b0 = _same("budget", active_b.values(), ("wait", "ceilings", "meta", "meta_base", "drive", "scoped"))
                ranks = {k: v for k, v in b0.ceilings.items() if k in RANKS}
                _fail(any({k: v for k, v in b.ceilings.items() if k in RANKS} != ranks for b in active_b.values()), "budget has conflicting rank ceilings across drives")
                if (meta_owner := owners.get(spend.META)) in active_b:
                    meta_val, meta_base_val = active_b[meta_owner].meta, active_b[meta_owner].meta_base
                    _fail(bad_m := [d for d, b in active_b.items() if d != meta_owner and (b.meta != 0.0 or b.meta_base is not None)], f"budget has non-zero meta authority outside {spend.META}: {', '.join(sorted(bad_m))}")
                else:
                    _same("budget", active_b.values(), ("wait", "ceilings", "drive", "scoped"))
                    meta_val, meta_base_val = b0.meta, b0.meta_base
                ceilings = dict(ranks)
                for d, b in active_b.items():
                    for k, v in ((k, v) for k, v in b.ceilings.items() if k not in RANKS):
                        other = (o := owners.get(k)) and o != d and o in active_b and active_b[o].ceilings.get(k) != v
                        _fail(ceilings.get(k, v) != v or other, f"budget has conflicting ceiling for {k} across drives")
                        ceilings[k] = v
                no_work = [d for d in active_b if not spend.drives(states[d])]
                drive_val = active_b[meta_owner].drive if meta_owner in active_b else active_b[no_work[0]].drive if no_work else b0.drive
                for d, b in active_b.items():
                    if b.drive != drive_val:
                        _fail(b.drive is None or not (d_works := spend.drives(states[d])), "budget has conflicting drive ceiling across drives")
                        for w in sorted(d_works):
                            ceilings.setdefault(w, float(b.drive))
                deadlines = [b.wait.deadline for b in active_b.values() if b.wait and b.wait.deadline is not None]
                subs["budget"] = dataclasses.replace(b0, wait=Wait(deadline=max(deadlines)) if deadlines else None, ceilings=ceilings, meta=meta_val, meta_base=meta_base_val, drive=drive_val, scoped=False)
            return_outbox: list[tuple[str, str, str]] = []
            if active_tr := [t for d, t in transports.items() if d not in inerts]:
                att = max(max(1, t.attempt) for t in active_tr)
                subs["transport"] = Transport(id="transport", wait=None, attempt=att, tries=0, up=None)
                return_outbox.append(("return:transport", "subscribe", json.dumps({"attempt": att})))
            for fid, copies in sorted(followers.items()):
                if not (active_fl := {d: fl for d, fl in copies.items() if d not in inerts}):
                    continue
                att = max(max(1, fl.attempt) for fl in active_fl.values())
                if fid == "cci:ccu":
                    cur = max_cur
                else:
                    _fail(len(fl_curs := {fl.cursor for fl in active_fl.values()}) > 1, f"follower {fid} has skewed cursors across drives")
                    cur = next(iter(fl_curs))
                subs[fid] = Follower(id=fid, wait=None, attempt=att, tries=0, up=None, cursor=cur)
                return_outbox.append((f"return:{fid}", "cci.follow", json.dumps({"drive": fid.removeprefix("cci:"), "attempt": att})))
            outbox_rows, seen_outbox = list[tuple[str, str, str]](), set[str]()
            for dr, oid, kind, raw_data in db.execute("select drive, id, kind, data from outbox order by rowid"):
                if kind in LISTENER_OUTBOX or (dr in inerts and kind in LEGACY_ONLY_REREAD):
                    continue
                _fail(dr in inerts, f"inert drive {dr} has waiting outbox action {oid} ({kind})")
                _fail(kind not in LEGACY_EXECUTORS, f"unsupported outbox action {oid} ({kind}) for {OLD_RETURN_SHA}")
                _fail(oid in seen_outbox, f"duplicate outbox id {oid} across drives")
                seen_outbox.add(oid)
                outbox_rows.append((oid, kind, raw_data))
            for oid, kind, raw_data in return_outbox:
                _fail(oid in seen_outbox, f"outbox id collision on {oid}")
                outbox_rows.append((oid, kind, raw_data))
            legacy_handlers = HANDLERS.keys() - NEW_ONLY_HANDLERS
            inbox_rows, seen_frames = list[tuple[int, str, str, str, str | None]](), set[str]()
            for iid, dr, kind, subject, raw_data, frame in db.execute("select id, drive, kind, subject, data, frame from inbox order by id"):
                _fail(dr in inerts, f"inert drive {dr} has queued inbox row {iid} ({kind})")
                _fail(kind not in legacy_handlers, f"unsupported queued inbox kind {kind} for {OLD_RETURN_SHA}")
                _fail(kind == "cci.record" and (subject != "cci:ccu" or "seq" not in json.loads(raw_data)), f"incompatible queued cci.record ({subject}) for {OLD_RETURN_SHA}")
                if frame is not None:
                    _fail(frame in seen_frames, f"duplicate queued inbox frame {frame} across drives")
                    seen_frames.add(frame)
                inbox_rows.append((iid, kind, subject, raw_data, frame))
            heard_rows = db.execute("select distinct frame from heard order by frame").fetchall() if "heard" in tbls else []
            ev_rows = db.execute("select seq, at, kind, subject, data from events order by seq").fetchall()
            merged = sync_lanes(State(), State(MappingProxyType(subs), max((s.seq for s in states.values()), default=0), MappingProxyType(defects)))
            with closing((staged := Log("")).db):
                staged.db.executemany("insert into events values(?,?,?,?,?)", ev_rows)
                staged.db.executemany("insert into outbox values(?,?,?)", outbox_rows)
                staged.db.executemany("insert into inbox values(?,?,?,?,?)", inbox_rows)
                if heard_rows:
                    staged.db.executemany("insert or ignore into heard values(?)", heard_rows)
                staged.persist(State(), merged, sent, full=True)
                if steers:
                    staged.db.executemany(UPSERT_META, list(steers.items()))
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
            raise StateError("legacy handover --back supports single-log stores only; use carry_back() for DriveLog")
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
