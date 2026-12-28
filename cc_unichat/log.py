from __future__ import annotations

import dataclasses
import json
import re
import sqlite3
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from decimal import ROUND_DOWN, ROUND_FLOOR, ROUND_HALF_UP, Decimal
from pathlib import Path
from types import MappingProxyType
from typing import Any

from . import clock
from .model import Ask, Decision, Effect, Event, Lane, Ruling, Run, State, Subject, Task, Undo, Wait, until
from .reduce import named, reduce, sync_lanes

SCHEMA = """
pragma journal_mode = wal; pragma synchronous = normal;
create table if not exists events (seq integer primary key, at real not null, kind text not null,
    subject text not null, data text not null);
create index if not exists events_kind on events (kind);
create index if not exists events_subject on events (subject);
create table if not exists outbox (id text primary key, kind text not null, data text not null);
create table if not exists subjects (id text primary key, kind text not null, data text not null);
create table if not exists state (key text primary key, value text not null);
create table if not exists inbox (id integer primary key, kind text not null,
    subject text not null, data text not null, frame text unique);
"""
DRIVE_SCHEMA = """
pragma journal_mode = wal; pragma synchronous = normal;
create table if not exists events (seq integer primary key, drive text not null check (drive != ''), at real not null,
    kind text not null, subject text not null, data text not null);
create index if not exists events_drive on events (drive, seq);
create table if not exists outbox (drive text not null check (drive != ''), id text primary key, kind text not null,
    data text not null);
create table if not exists subjects (drive text not null check (drive != ''), id text not null, kind text not null,
    data text not null, primary key (drive, id));
create index if not exists subjects_id on subjects (id);
create trigger if not exists one_drive before insert on subjects when new.kind not in ('Budget', 'Ruling')
    and exists (select 1 from subjects where id = new.id and drive != new.drive)
    begin select raise(abort, 'subject id belongs to another drive'); end;
create table if not exists carried (drive text not null check (drive != ''), row text not null, why text not null,
    data text not null, primary key (drive, row));
create table if not exists state (drive text not null check (drive != ''), key text not null, value text not null,
    primary key (drive, key));
create table if not exists inbox (id integer primary key, drive text not null check (drive != ''), kind text not null,
    subject text not null, data text not null, frame text unique);
"""
DRIVE_SUB = (
    "insert into subjects values(?,?,?,?) on conflict(drive, id) do update set kind=excluded.kind, data=excluded.data"
)
DRIVE_META = "insert into state values(?,?,?) on conflict(drive, key) do update set value=excluded.value"
OWNING = ("asks", "parent", "about", "ask", "change", "decision", "run", "record", "target", "source", "lane", "scope")
RANKS = frozenset({"0", "1", "2", "meta"})
CREATED = re.compile(r"[a-z]+-(\d+)")
TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
UPSERT_SUB = "insert into subjects values(?,?,?) on conflict(id) do update set kind=excluded.kind, data=excluded.data"
UPSERT_META = "insert into state values(?,?) on conflict(key) do update set value=excluded.value"
SCALARS = (str, int, float, bool, type(None))

Outbox = list[tuple[str, Effect]]
Sent = dict[str, tuple[str, dict[str, Any]]]
MIGRATE: dict[tuple[str, str], Callable[[Any], Any]] = {}


class StateError(RuntimeError): ...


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


def _floor_cent(amount: Decimal) -> Decimal:
    return max(Decimal("0.00"), amount.quantize(Decimal("0.01"), rounding=ROUND_DOWN))


def _reconcile_cents(amounts: Mapping[str, Decimal], total: int) -> dict[str, int]:
    exact = {k: v * 100 for k, v in amounts.items()}
    base = {k: int(e.to_integral_value(rounding=ROUND_FLOOR)) for k, e in exact.items()}
    for k in sorted(amounts, key=lambda k: (-(exact[k] - base[k]), k))[: max(0, total - sum(base.values()))]:
        base[k] += 1
    return base


def _split_cents(total: Decimal, keys: Sequence[str]) -> dict[str, Decimal]:
    q, r = divmod(max(0, _cents(total)), len(keys))
    return {k: Decimal(q + (i < r)) / 100 for i, k in enumerate(keys)}


def _bound(wants: Mapping[str, Decimal], cap: Decimal) -> dict[str, Decimal]:
    if (total := sum(wants.values(), Decimal("0"))) <= cap:
        return dict(wants)
    return {d: _floor_cent(w * cap / total) for d, w in wants.items()} if cap > 0 else dict.fromkeys(wants, Decimal())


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


class Log:
    def __init__(self, path: Path | str, *, readonly: bool = False) -> None:
        self.path = Path(path)
        target = f"{self.path.resolve().as_uri()}?mode=ro" if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
            self.db.executescript(SCHEMA)

    def events(self, seqs: Sequence[int] | None = None, *, after: int = 0) -> list[Event]:
        where = f"where seq in ({', '.join('?' * len(seqs))})" if seqs is not None else "where seq > ?" if after else ""
        params: Sequence[int] = seqs if seqs is not None else (after,) if after else ()
        rows = self.db.execute(f"select seq, at, kind, subject, data from events {where} order by seq", params)
        return [Event(seq, at, kind, subject, json.loads(data)) for seq, at, kind, subject, data in rows]

    def page(
        self, where: str, after: int, before: int, limit: int, params: Sequence[str] = (), *, index: str = ""
    ) -> list[Event]:
        source = f"events indexed by {index}" if index else "events"
        query = f"select seq, at, kind, subject, data from {source} where seq > ? and seq < ? and ({where})"
        rows = self.db.execute(f"{query} order by seq desc limit ?", (after, before, *params, limit)).fetchall()
        return [Event(seq, at, kind, subject, json.loads(data)) for seq, at, kind, subject, data in reversed(rows)]

    def last_at(self, kind: str, subjects: Sequence[str]) -> dict[str, float]:
        if not subjects:
            return {}
        marks = ", ".join("?" * len(subjects))
        query = f"select subject, at, max(seq) from events where kind = ? and subject in ({marks}) group by subject"
        return {subject: at for subject, at, _ in self.db.execute(query, (kind, *subjects))}

    def seq_at(self, kind: str, ats: Mapping[str, float | None]) -> dict[str, int]:
        marks = ", ".join("?" * len(ats))
        query = f"select subject, at, max(seq) from events where kind = ? and subject in ({marks}) group by subject, at"
        return {subject: seq for subject, at, seq in self.db.execute(query, (kind, *ats)) if at == ats[subject]}

    def persist(
        self,
        before: State,
        after: State,
        sent: Sent,
        *,
        full: bool = False,
        refresh: Mapping[str, Mapping[str, str]] | None = None,
    ) -> None:
        if full:
            self.db.execute("delete from subjects")
            self.db.execute("delete from state where key like 'sent:%'")
        if full or after.subjects is not before.subjects:
            bsub, bget, asub = before.subjects, before.subjects.get, after.subjects
            changed = list(asub.values()) if full else [s for k, s in asub.items() if s is not bget(k)]
            if changed:
                self.db.executemany(UPSERT_SUB, [row(s) for s in changed])
            if not full and len(bsub) - len(asub) + sum(s.id not in bsub for s in changed):
                self.db.executemany("delete from subjects where id = ?", [(i,) for i in bsub.keys() - asub.keys()])
        meta = [("seq", json.dumps(after.seq))]
        if full or refresh is not None or not before.seq:
            meta.append(("schema", json.dumps(schema() if refresh is None else refresh, sort_keys=True)))
        meta += [("defects", json.dumps(dict(after.defects)))] if full or after.defects is not before.defects else []
        meta += [(f"sent:{about}", json.dumps(enc(pair))) for about, pair in sent.items()]
        self.db.executemany(UPSERT_META, meta)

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
        return baselines(self.db.execute("select key, value from state where key like 'sent:%' order by rowid"))

    def enqueue(self, kind: str, subject: str, data: Mapping[str, Any]) -> None:
        self.db.execute("begin immediate")
        with self.db:
            self.db.execute(
                "insert or ignore into inbox (kind, subject, data, frame) values (?, ?, ?, ?)",
                (kind, subject, json.dumps(data), data.get("frame")),
            )

    def queued(self) -> list[tuple[int, str, str, dict[str, Any]]]:
        rows = self.db.execute("select id, kind, subject, data from inbox order by id")
        return [(id, kind, subject, json.loads(data)) for id, kind, subject, data in rows]

    def append(
        self,
        state: State,
        at: float,
        kind: str,
        subject: str,
        data: Mapping[str, Any],
        done: str | None = None,
        queued: int | None = None,
    ) -> tuple[State, Outbox]:
        encoded = json.dumps(data)
        self.db.execute("begin immediate")
        with self.db:
            seq = self.db.execute("insert into events values(null,?,?,?,?)", (at, kind, subject, encoded)).lastrowid
            after, effects = reduce(state, Event(seq, at, kind, subject, json.loads(encoded)))
            box = [(f"{seq}.{index}", effect) for index, effect in enumerate(effects)]
            self.db.executemany("insert into outbox values(?,?,?)", [(i, e.kind, json.dumps(e.data)) for i, e in box])
            self.db.execute("delete from outbox where id = ?", (done,))
            self.db.execute("delete from inbox where id = ?", (queued,))
            self.persist(state, after, projected(began) if (began := owned(after, effects)) else {})
        return after, box

    def pending(self, kind: str = "%") -> Outbox:
        rows = self.db.execute("select id, kind, data from outbox where kind like ? order by rowid", (kind,))
        return [(id, Effect(kind, json.loads(data))) for id, kind, data in rows]

    def drop(self, *ids: str) -> None:
        self.db.execute(f"delete from outbox where id in ({', '.join('?' * len(ids))})", ids)


class DriveLog:
    """The event log with every row owned by one drive, named by its root ask id; each call names its drive."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.db = sqlite3.connect(path, isolation_level=None, timeout=30.0)
        self.db.executescript(DRIVE_SCHEMA)

    def drives(self) -> list[str]:
        q = "select drive from state where key = 'seq' and drive not in (select drive from state where key = 'inert')"
        return [d for (d,) in self.db.execute(f"{q} order by drive")]

    def archives(self) -> list[str]:
        return [d for (d,) in self.db.execute("select drive from state where key = 'inert' order by drive")]

    def inert(self, drive: str) -> bool:
        return bool(self.db.execute("select 1 from state where drive = ? and key = 'inert'", (drive,)).fetchone())

    def paused(self, drive: str) -> bool:
        q = "select 1 from state where drive = ? and key in ('paused', 'inert')"
        return bool(self.db.execute(q, (drive,)).fetchone())

    def pause(self, drive: str) -> None:
        self.db.execute("begin immediate")
        with self.db:
            self.db.execute(DRIVE_META, (drive, "paused", "true"))

    def resume(self, drive: str) -> None:
        if self.inert(drive):
            raise StateError(f"drive {drive} is an inert archive and cannot be resumed")
        self.db.execute("begin immediate")
        with self.db:
            self.db.execute("delete from state where drive = ? and key = 'paused'", (drive,))

    def deadlines(self, drive: str) -> list[tuple[float, str]]:
        return [] if self.paused(drive) else clock.deadlines(self.load(drive))

    def owner(self, id: str) -> str:
        match self.db.execute("select drive from subjects where id = ?", (id,)).fetchall():
            case [(drive,)]:
                return drive
        raise KeyError(id)

    def load(self, drive: str) -> State:
        loaded, saved, current, _ = load_state(self.db, drive)
        if loaded is not None and saved != current:
            self.db.execute("begin immediate")
            with self.db:
                self.persist(drive, State(), loaded, {})
        return State() if loaded is None else loaded

    def events(self, drive: str, *, after: int = 0) -> list[Event]:
        query = "select seq, at, kind, subject, data from events where drive = ? and seq > ? order by seq"
        return [Event(seq, at, k, s, json.loads(d)) for seq, at, k, s, d in self.db.execute(query, (drive, after))]

    def sent(self, drive: str) -> Sent:
        query = "select key, value from state where drive = ? and key like 'sent:%' order by rowid"
        return baselines(self.db.execute(query, (drive,)))

    def persist(self, drive: str, before: State, after: State, sent: Sent) -> None:
        if after.subjects is not before.subjects:
            bsub, bget, asub = before.subjects, before.subjects.get, after.subjects
            if changed := [s for k, s in asub.items() if s is not bget(k)]:
                self.db.executemany(DRIVE_SUB, [(drive, *row(s)) for s in changed])
            if len(bsub) - len(asub) + sum(s.id not in bsub for s in changed):
                gone = [(drive, i) for i in bsub.keys() - asub.keys()]
                self.db.executemany("delete from subjects where drive = ? and id = ?", gone)
        meta = [("seq", json.dumps(after.seq))] + [("schema", json.dumps(schema(), sort_keys=True))] * (not before.seq)
        meta += [("defects", json.dumps(dict(after.defects)))] if after.defects is not before.defects else []
        meta += [(f"sent:{about}", json.dumps(enc(pair))) for about, pair in sent.items()]
        self.db.executemany(DRIVE_META, [(drive, k, v) for k, v in meta])

    def append(
        self,
        drive: str,
        state: State,
        at: float,
        kind: str,
        subject: str,
        data: Mapping[str, Any],
        done: str | None = None,
        queued: int | None = None,
    ) -> tuple[State, Outbox]:
        if self.paused(drive):
            raise StateError(f"drive {drive} is {'inert' if self.inert(drive) else 'paused'}")
        encoded = json.dumps(data)
        self.db.execute("begin immediate")
        with self.db:
            values = (drive, at, kind, subject, encoded)
            seq = self.db.execute("insert into events values(null,?,?,?,?,?)", values).lastrowid
            after, effects = reduce(state, Event(seq, at, kind, subject, json.loads(encoded)))
            box = [(f"{seq}.{index}", effect) for index, effect in enumerate(effects)]
            rows = [(drive, i, e.kind, json.dumps(e.data)) for i, e in box]
            self.db.executemany("insert into outbox values(?,?,?,?)", rows)
            self.db.execute("delete from outbox where drive = ? and id = ?", (drive, done))
            self.db.execute("delete from inbox where drive = ? and id = ?", (drive, queued))
            self.persist(drive, state, after, projected(began) if (began := owned(after, effects)) else {})
        return after, box

    def enqueue(self, drive: str, kind: str, subject: str, data: Mapping[str, Any]) -> None:
        if self.inert(drive):
            raise StateError(f"drive {drive} is inert")
        self.db.execute("begin immediate")
        with self.db:
            values = (drive, kind, subject, json.dumps(data), data.get("frame"))
            self.db.execute(
                "insert or ignore into inbox (drive, kind, subject, data, frame) values (?,?,?,?,?)", values
            )

    def queued(self, drive: str) -> list[tuple[int, str, str, dict[str, Any]]]:
        if self.paused(drive):
            return []
        rows = self.db.execute("select id, kind, subject, data from inbox where drive = ? order by id", (drive,))
        return [(id, kind, subject, json.loads(data)) for id, kind, subject, data in rows]

    def pending(self, drive: str, kind: str = "%") -> Outbox:
        if self.paused(drive):
            return []
        query = "select id, kind, data from outbox where drive = ? and kind like ? order by rowid"
        return [(id, Effect(kind, json.loads(data))) for id, kind, data in self.db.execute(query, (drive, kind))]

    def drop(self, drive: str, *ids: str) -> None:
        self.db.execute(f"delete from outbox where drive = ? and id in ({', '.join('?' * len(ids))})", (drive, *ids))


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
    from . import spend
    from .changes import Change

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

    def resolve_id(id: str) -> frozenset[str]:
        if id in assign_map or id in lane_drive or id in active_set:
            return frozenset({assign_map.get(id, lane_drive.get(id, id))})
        if id in memo:
            return memo[id]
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
        if s is budget_sub or isinstance(s, Ruling):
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

    def event_drive(seq: int, kind: str, subject: str, data: Mapping[str, Any]) -> tuple[str, str]:
        if (lbl := f"event {seq}") in assign_map:
            return assign_map[lbl], ""
        if kind == "ruling" and (rid := f"ruling-{seq}") in ruling_targets:
            ts = ruling_targets[rid]
            if len(ts) == 1:
                return ts[0], ""
            return archive, f"multi-lane: {' '.join(ts)}" if ts else home_why.get(rid, "unowned")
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
        why_e = (
            f"cross-lane: {' '.join(sorted(active))}" if active else "closed history" if archive in ds else "unowned"
        )
        return archive, why_e

    if at is None:
        ev_max = legacy.db.execute("select max(at) from events").fetchone()[0]
        times = (ev_max, *(t for r in state.of(Run) for t in (r.finished, r.started)))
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
        d_def = state.defects if d == defects_home else MappingProxyType({})
        drive_states[d] = sync_lanes(State(), State(MappingProxyType(subs), state.seq, d_def))
    arch_subs = {id: s for id, s in state.subjects.items() if homes.get(id) == archive}
    arch_subs |= {r.id: r for r in state.of(Ruling) if not ruling_targets[r.id]}

    legacy_plan = spend.budget(state)
    zone, day = legacy_plan.zone, spend.today(at, legacy_plan.zone)
    legacy_runs, legacy_works = spend.spent(state, at, zone), spend.drives(state)
    legacy_adds = spend.raised(state.of(spend.Raise), day)
    legacy_by = spend.tally(state, legacy_runs, legacy_works)
    budgets_report: dict[str, Any] = {}
    if active_drives and (budget_sub is not None or any(r.dollars for r in legacy_runs)):
        def_ceil = legacy_plan.ceilings.get("2", float(spend.DEFAULT["ceilings"]["2"]))
        default_drive = _dec(legacy_plan.drive if legacy_plan.drive is not None else def_ceil)

        def old_rem(k: str) -> Decimal:
            return max(Decimal("0"), _dec(spend.ceiling(state, k, at, legacy_adds)) - _dec(legacy_by.get(k, 0.0)))

        def spec_rem(k: str, by_lane: bool) -> Decimal:
            cap = _dec(legacy_plan.ceilings.get(k, float(default_drive))) + _dec(legacy_adds.get(k, 0.0))
            of = spend.lane_of if by_lane else spend.ask_of
            inc = sum((_dec(r.dollars) for r in legacy_runs if of(state, r.id) == k), Decimal())
            return max(Decimal("0"), cap - inc)

        def rem_of(d: str, k: str, base: Decimal) -> Decimal:
            return max(Decimal("0"), base + _dec(d_adds[d].get(k, 0.0)) - _dec(d_by[d].get(k, 0.0)))

        def cap_day(d: str, k: str, base: Decimal, lim: Decimal) -> None:
            if (b := _dec(d_by[d].get(k, 0.0)) + lim - _dec(d_adds[d].get(k, 0.0))) < base:
                day_caps[d][k] = float(b)

        def split_ceil(v: float) -> dict[str, Decimal]:
            return _split_cents(_dec(v), active_drives)

        shares = {rk: split_ceil(legacy_plan.ceilings.get(rk, def_ceil)) for rk in ("0", "1", "2")}
        meta_shares = split_ceil(legacy_plan.meta_base) if legacy_plan.meta_base is not None else None
        day_wait = Wait(deadline=spend.bounds(at, zone)[1])
        d_by, d_adds, d_lanes, d_asks = {}, {}, {}, {}
        day_caps: dict[str, dict[str, float]] = {d: {} for d in active_drives}
        d_work_rem: dict[str, dict[str, float]] = {d: {} for d in active_drives}
        for d in active_drives:
            s_d = drive_states[d]
            d_lanes[d], d_asks[d] = {ln.id: str(ln.rank) for ln in s_d.of(Lane)}, {a.id for a in s_d.of(Ask)}
            ceil_d = {rk: float(shares[rk][d]) for rk in ("0", "1", "2")} | {
                k: float(v) for k, v in legacy_plan.ceilings.items() if k not in RANKS and k in d_asks[d]
            }
            meta_b = float(meta_shares[d]) if meta_shares is not None else None
            plan_d = dataclasses.replace(
                legacy_plan, wait=day_wait, ceilings=ceil_d, meta_base=meta_b, scoped=True, day_ceilings={}
            )
            s_d = drive_states[d] = s_d.put(plan_d)
            runs_d, works_d = spend.spent(s_d, at, zone), spend.drives(s_d)
            d_by[d], d_adds[d] = spend.tally(s_d, runs_d, works_d), spend.raised(s_d.of(spend.Raise), day)
            for w in sorted(works_d):
                w_ln, rem_w = getattr(state.subjects.get(w), "lane", None), old_rem(w)
                if w_ln and (w_ln in legacy_plan.ceilings or w_ln in legacy_adds):
                    rem_w = min(rem_w, spec_rem(w_ln, True))
                base_w = _dec(spend.allowance(s_d, w, at, d_adds[d]))
                uncon_w = rem_of(d, w, base_w)
                if uncon_w > rem_w:
                    cap_day(d, w, base_w, rem_w)
                d_work_rem[d][w] = float(min(uncon_w, rem_w))
        legacy_rem_ranks, rank_allocs = dict[str, float](), dict[str, dict[str, Decimal]]()
        spec_pool = (set(legacy_plan.ceilings) | set(legacy_adds)) - set(RANKS) - legacy_works
        for rk in ("0", "1", "2"):
            former_r = old_rem(rk)
            legacy_rem_ranks[rk], wants = float(former_r), {}
            for d in active_drives:
                rem_d = rem_of(d, rk, shares[rk][d])
                spec = [
                    k for k in sorted(spec_pool & (set(d_lanes[d]) | d_asks[d]))
                    if (d_lanes[d].get(k) or d_lanes[d].get(getattr(state.subjects.get(k), "lane", ""), "2")) == rk
                ]
                wants[d] = min(rem_d, sum((spec_rem(k, k in d_lanes[d]) for k in spec), Decimal())) if spec else rem_d
            alloc = rank_allocs[rk] = _bound(wants, former_r)
            for d in active_drives:
                cap_day(d, rk, shares[rk][d], alloc[d])
        def meta_base_for(d: str) -> Decimal:
            if meta_shares is not None:
                return meta_shares[d]
            mr = str(getattr(drive_states[d].subjects.get(spend.META), "rank", 2))
            mr_eff = max(Decimal(), _dec(day_caps[d].get(mr, float(shares[mr][d]))) + _dec(d_adds[d].get(mr, 0.0)))
            return _dec(legacy_plan.meta) * mr_eff

        meta_base_d = {d: meta_base_for(d) for d in active_drives}
        meta_alloc = _bound({d: rem_of(d, "meta", meta_base_d[d]) for d in active_drives}, old_rem("meta"))
        for d in active_drives:
            cap_day(d, "meta", meta_base_d[d], meta_alloc[d])
            if day_caps[d]:
                drive_states[d] = drive_states[d].put(
                    dataclasses.replace(drive_states[d][spend.BUDGET], day_ceilings={day: day_caps[d]})
                )
        budgets_report = {
            "day": day,
            "legacy_remaining": legacy_rem_ranks | {w: float(old_rem(w)) for w in sorted(legacy_works)},
            "drives": {
                d: {
                    "daily": {rk: float(shares[rk][d]) for rk in ("0", "1", "2")},
                    "ranks": {rk: float(rank_allocs[rk].get(d, Decimal())) for rk in ("0", "1", "2")},
                    "work": d_work_rem[d],
                }
                for d in active_drives
            },
        }
    if budget_sub is not None:
        arch_subs[budget_sub.id] = dataclasses.replace(
            budget_sub, wait=None, ceilings={"0": 0.0, "1": 0.0, "2": 0.0}, drive=0.0, meta_base=0.0
        )

    sent_by: dict[str, Sent] = {d: {} for d in (*active_drives, archive)}
    for a, pair in legacy.sent().items():
        sent_by[homes.get(a, assign_map.get(f"sent:{a}", archive))][a] = pair

    event_dest: dict[int, str] = {}
    store.db.execute("begin immediate")
    with store.db:
        ev_sql = "select seq, at, kind, subject, data from events order by seq"
        for seq, ev_at, kind, subject, data in legacy.db.execute(ev_sql):
            dest, why_e = event_drive(seq, kind, subject, json.loads(data))
            event_dest[seq] = dest
            if dest == archive and why_e:
                kept.append((archive, f"event {seq}", why_e, data))
            store.db.execute("insert into events values(?,?,?,?,?,?)", (seq, dest, ev_at, kind, subject, data))
        for id, kind, data in legacy.db.execute("select id, kind, data from outbox order by rowid"):
            active = resolve_refs(json.loads(data).get(f) for f in OWNING) - {archive}
            dest = next(iter(active)) if len(active) == 1 else event_dest.get(int(id.split(".")[0]), archive)
            if dest == archive:
                kept.append((archive, f"outbox {id}", "archived outbox", data))
            else:
                store.db.execute("insert into outbox values(?,?,?,?)", (dest, id, kind, data))
        for id, kind, subject, data, frame in legacy.db.execute("select * from inbox order by id"):
            active = (resolve_id(subject) | resolve_refs(json.loads(data).get(f) for f in OWNING)) - {archive}
            if len(active) == 1:
                vals = (id, next(iter(active)), kind, subject, data, frame)
                store.db.execute("insert into inbox values(?,?,?,?,?,?)", vals)
            else:
                kept.append((archive, f"queued {id}", "archived inbox", data))
        for d in active_drives:
            store.persist(d, State(), drive_states[d], sent_by[d])
            if d in paused_set:
                store.db.execute(DRIVE_META, (d, "paused", "true"))
        a_def = state.defects if archive == defects_home else MappingProxyType({})
        store.persist(archive, State(), State(MappingProxyType(arch_subs), state.seq, a_def), sent_by[archive])
        store.db.executemany(DRIVE_META, [(archive, "inert", "true"), (archive, "source_log", str(legacy.path))])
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
