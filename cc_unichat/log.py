from __future__ import annotations

import dataclasses
import json
import re
import sqlite3
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from contextlib import closing, nullcontext
from pathlib import Path
from types import MappingProxyType
from typing import Any

from .model import Ask, Effect, Event, Lane, Run, State, Subject, Task, Undo, Wait, until
from .reduce import reduce, sync_lanes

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
create trigger if not exists one_drive before insert on subjects when new.kind not in ('Lane', 'Budget')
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
UPSERT_SUB = "insert into subjects values(?,?,?) on conflict(id) do update set kind=excluded.kind, data=excluded.data"
UPSERT_META = "insert into state values(?,?) on conflict(key) do update set value=excluded.value"
SCALARS = (str, int, float, bool, type(None))
LANE_SPLIT = frozenset(("wait", "run", "session", "brief", "ledger", "briefed", "pending", "held", "asks"))
DRIVE_TABLES = frozenset(("events", "outbox", "subjects", "state", "inbox", "carried"))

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


def decode[S: Subject](cls: type[S], data: str, cols: Collection[str], moved: Collection[str] = (), id: str = "") -> S:
    name, at = cls.__name__, ""
    try:
        if not isinstance(raw := json.loads(data), dict):
            raise ValueError("subject row must be a JSON object")
        vals = {
            k: fn(dec(v)) if k in moved and (fn := MIGRATE.get((name, k))) else dec(v)
            for k, v in raw.items()
            if k in cols and (at := f".{k}")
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


def owning(state: State, assign: Mapping[str, str]) -> Callable[[Iterable[Any]], frozenset[str]]:
    roots = {t.ask for t in state.of(Task) if t.needs.get("node") == "work"} | {
        a.id for a in state.of(Ask) if a.parent is None
    }
    def pick(resolve: Callable[[str], frozenset[str]], refs: Iterable[Any]) -> frozenset[str]:
        groups = ((r,) if isinstance(r, str) else r if isinstance(r, frozenset | tuple | list) else () for r in refs)
        found = (frozenset().union(*(resolve(i) for i in group if isinstance(i, str))) for group in groups)
        return next((d for d in found if d), frozenset())
    def walker(memo: dict[str, frozenset[str]], *, skip_lanes: bool = False) -> Callable[[str], frozenset[str]]:
        def of(id: str) -> frozenset[str]:
            if id in assign or id in roots:
                return frozenset({assign.get(id, id)})
            if not (s := state.subjects.get(id)) or (skip_lanes and isinstance(s, Lane)):
                return frozenset()
            if id not in memo:
                memo[id] = frozenset()
                memo[id] = pick(of, (getattr(s, f, None) for f in OWNING))
            return memo[id]
        return of

    direct = walker({}, skip_lanes=True)
    lanes = {ln.id: set[str]().union(*(direct(a) for a in ln.asks)) for ln in state.of(Lane)}
    for s in state.subjects.values():
        if not isinstance(s, Lane) and (ln := getattr(s, "lane", None)) in lanes:
            lanes[ln].update(direct(s.id))
    of = walker({id: frozenset(ds) for id, ds in lanes.items() if ds})
    return lambda refs: pick(of, refs)


def why(found: frozenset[str]) -> str:
    return f"ambiguous: {' '.join(sorted(found))}" if found else "unowned"


def split(lane: Lane, drive: str, homes: Mapping[str, str], of: Callable[[int], str]) -> Lane:
    return dataclasses.replace(
        lane, run=None, session=None, brief="", ledger=(), briefed=0,
        pending=tuple(q for q in lane.pending if of(q) == drive),
        held=tuple(q for q in lane.held if of(q) == drive),
        asks=frozenset(a for a in lane.asks if homes.get(a) == drive),
    )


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


def save_state(
    db: sqlite3.Connection, before: State, after: State, sent: Sent, *drive: str, full: bool = False,
    refresh: Mapping[str, Mapping[str, str]] | None = None,
) -> None:
    on = "drive = ? and " if drive else ""
    if full:
        db.execute(f"delete from subjects {'where drive = ?' if drive else ''}", drive)
        db.execute(f"delete from state where {on}key like 'sent:%'", drive)
    if full or after.subjects is not before.subjects:
        bsub, asub = before.subjects, after.subjects
        changed = list(asub.values()) if full else [s for k, s in asub.items() if s is not bsub.get(k)]
        if changed:
            db.executemany(DRIVE_SUB if drive else UPSERT_SUB, [(*drive, *row(s)) for s in changed])
        if not full and len(bsub) - len(asub) + sum(s.id not in bsub for s in changed):
            db.executemany(f"delete from subjects where {on}id = ?", [(*drive, i) for i in bsub.keys() - asub.keys()])
    sch = json.dumps(schema() if refresh is None else refresh, sort_keys=True)
    meta = [("seq", json.dumps(after.seq))] + [("schema", sch)] * (full or refresh is not None or not before.seq)
    meta += [("defects", json.dumps(dict(after.defects)))] if full or after.defects is not before.defects else []
    meta += [(f"sent:{about}", json.dumps(enc(pair))) for about, pair in sent.items()]
    db.executemany(DRIVE_META if drive else UPSERT_META, [(*drive, k, v) for k, v in meta])


def append_event(
    db: sqlite3.Connection, state: State, at: float, kind: str, subject: str, data: Mapping[str, Any],
    done: str | None, queued: int | None, *drive: str,
) -> tuple[State, Outbox]:
    encoded, on = json.dumps(data), "drive = ? and " if drive else ""
    db.execute("begin immediate")
    with db:
        q = f"insert into events values(null,{','.join('?' * (4 + len(drive)))})"
        seq = db.execute(q, (*drive, at, kind, subject, encoded)).lastrowid
        after, effects = reduce(state, Event(seq, at, kind, subject, json.loads(encoded)))
        box = [(f"{seq}.{index}", effect) for index, effect in enumerate(effects)]
        q_out = f"insert into outbox values({','.join('?' * (3 + len(drive)))})"
        db.executemany(q_out, [(*drive, i, e.kind, json.dumps(e.data)) for i, e in box])
        db.execute(f"delete from outbox where {on}id = ?", (*drive, done))
        db.execute(f"delete from inbox where {on}id = ?", (*drive, queued))
        save_state(db, state, after, projected(began) if (began := owned(after, effects)) else {}, *drive)
    return after, box


def enqueue_row(db: sqlite3.Connection, kind: str, subject: str, data: Mapping[str, Any], *drive: str) -> None:
    cols = "(drive, kind, subject, data, frame)" if drive else "(kind, subject, data, frame)"
    vals = (*drive, kind, subject, json.dumps(data), data.get("frame"))
    db.execute("begin immediate")
    with db:
        db.execute(f"insert or ignore into inbox {cols} values ({','.join('?' * len(vals))})", vals)


class Log:
    def __init__(self, path: Path | str, *, readonly: bool = False) -> None:
        self.path, target = Path(path), f"{Path(path).resolve().as_uri()}?mode=ro" if readonly else path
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

    def persist(self, before: State, after: State, sent: Sent, *, full: bool = False,
                refresh: Mapping[str, Mapping[str, str]] | None = None) -> None:
        save_state(self.db, before, after, sent, full=full, refresh=refresh)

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
        enqueue_row(self.db, kind, subject, data)

    def queued(self) -> list[tuple[int, str, str, dict[str, Any]]]:
        q = "select id, kind, subject, data from inbox order by id"
        return [(i, k, s, json.loads(d)) for i, k, s, d in self.db.execute(q)]

    def append(self, state: State, at: float, kind: str, subject: str, data: Mapping[str, Any],
               done: str | None = None, queued: int | None = None) -> tuple[State, Outbox]:
        return append_event(self.db, state, at, kind, subject, data, done, queued)

    def pending(self, kind: str = "%") -> Outbox:
        q = "select id, kind, data from outbox where kind like ? order by rowid"
        return [(i, Effect(k, json.loads(d))) for i, k, d in self.db.execute(q, (kind,))]

    def drop(self, *ids: str) -> None:
        self.db.execute(f"delete from outbox where id in ({', '.join('?' * len(ids))})", ids)


class DriveLog:
    """The event log with every row owned by one drive, named by its root ask id; each call names its drive."""

    def __init__(self, path: Path | str) -> None:
        self.path, self.db = Path(path), sqlite3.connect(path, isolation_level=None, timeout=30.0)
        self.db.executescript(DRIVE_SCHEMA)

    def drives(self) -> list[str]:
        return [d for (d,) in self.db.execute("select drive from state where key = 'seq' order by drive")]

    def owner(self, id: str) -> str:
        if len(rows := self.db.execute("select drive from subjects where id = ?", (id,)).fetchall()) == 1:
            return rows[0][0]
        raise KeyError(id)

    def load(self, drive: str) -> State:
        loaded, saved, current, _ = load_state(self.db, drive)
        if loaded is not None and saved != current:
            self.db.execute("begin immediate")
            with self.db:
                self.persist(drive, State(), loaded, {})
        return State() if loaded is None else loaded

    def events(self, drive: str, *, after: int = 0) -> list[Event]:
        q = "select seq, at, kind, subject, data from events where drive = ? and seq > ? order by seq"
        return [Event(seq, at, k, s, json.loads(d)) for seq, at, k, s, d in self.db.execute(q, (drive, after))]

    def sent(self, drive: str) -> Sent:
        q = "select key, value from state where drive = ? and key like 'sent:%' order by rowid"
        return baselines(self.db.execute(q, (drive,)))

    def persist(self, drive: str, before: State, after: State, sent: Sent) -> None:
        save_state(self.db, before, after, sent, drive)

    def append(self, drive: str, state: State, at: float, kind: str, subject: str, data: Mapping[str, Any],
               done: str | None = None, queued: int | None = None) -> tuple[State, Outbox]:
        return append_event(self.db, state, at, kind, subject, data, done, queued, drive)

    def enqueue(self, drive: str, kind: str, subject: str, data: Mapping[str, Any]) -> None:
        enqueue_row(self.db, kind, subject, data, drive)

    def queued(self, drive: str) -> list[tuple[int, str, str, dict[str, Any]]]:
        q = "select id, kind, subject, data from inbox where drive = ? order by id"
        return [(i, k, s, json.loads(d)) for i, k, s, d in self.db.execute(q, (drive,))]

    def pending(self, drive: str, kind: str = "%") -> Outbox:
        q = "select id, kind, data from outbox where drive = ? and kind like ? order by rowid"
        return [(i, Effect(k, json.loads(d))) for i, k, d in self.db.execute(q, (drive, kind))]

    def drop(self, drive: str, *ids: str) -> None:
        self.db.execute(f"delete from outbox where drive = ? and id in ({', '.join('?' * len(ids))})", (drive, *ids))


def carry(
    legacy: Log, store: DriveLog, assign: Mapping[str, str] | None = None, *, maintenance: str | None = None
) -> list[str]:
    """Copy a legacy log under the one drive each row's owners name, as an import into a disposable store.

    `assign` settles rows by id. Rows still without one owner go to the `maintenance` drive, each with why and its
    original bytes in `carried`; with no maintenance drive they fail the copy and nothing is written. A lane several
    drives use is copied into each, holding only that drive's queued events and asks and none of the shared session.
    """
    state, assign = legacy.replay(), assign or {}
    first, made, bad, used = owning(state, assign), dict[int, list[str]](), dict[str, frozenset[str]](), set[str]()
    raw = dict(legacy.db.execute("select id, data from subjects"))
    meta, kept = dict(legacy.db.execute("select key, value from state")), list[tuple[str, str, str, str]]()
    for id in state.subjects:
        if m := CREATED.match(id):
            made.setdefault(int(m[1]), []).append(id)

    def one(label: str, seq: int | None, subject: str, data: Mapping[str, Any], original: str) -> str:
        extra = [*(data.get(f) for f in OWNING), f"ask-{seq}" if seq else None, made.get(seq or 0, ())]
        refs = [*extra, subject] if isinstance(state.subjects.get(subject), Lane) else [subject, *extra]
        if len(found := first(refs)) == 1:
            used.update(found)
            return next(iter(found))
        if maintenance is None:
            bad[label] = found
            return "?"
        kept.append((maintenance, label, why(found), original))
        used.add(maintenance)
        return maintenance

    def of(seq: int) -> str:
        return store.db.execute("select drive from events where seq = ?", (seq,)).fetchone()[0]

    budget: Any = s if type(s := state.subjects.get("budget")).__name__ == "Budget" else None
    live_about = {r.about for r in state.live(Run)}
    store.db.execute("begin immediate")
    with store.db:
        for seq, at, kind, subject, data in legacy.db.execute("select seq, at, kind, subject, data from events"):
            d = one(f"event {seq}", seq, subject, json.loads(data), data)
            store.db.execute("insert into events values(?,?,?,?,?,?)", (seq, d, at, kind, subject, data))
        for id, kind, data in legacy.db.execute("select id, kind, data from outbox order by rowid"):
            store.db.execute("insert into outbox values(?,?,?,?)", (of(int(id.split(".")[0])), id, kind, data))
        for id, kind, subject, data, frame in legacy.db.execute("select * from inbox order by id"):
            d = one(f"queued {id}", None, subject, json.loads(data), data)
            store.db.execute("insert into inbox values(?,?,?,?,?,?)", (id, d, kind, subject, data, frame))
        plain = [s for s in state.subjects.values() if not isinstance(s, Lane) and s is not budget]
        homes = {s.id: one(s.id, None, s.id, {}, raw[s.id]) for s in plain}
        users, lanes = dict[str, set[str]](), dict[tuple[str, str], Lane]()
        splits, open_lanes = dict[str, list[str]](), list[str]()
        for s in plain:
            if name := getattr(s, "lane", None):
                users.setdefault(name, set()).add(homes[s.id])
        for lane in state.of(Lane):
            on = users.get(lane.id, set()) | {homes[a] for a in lane.asks if a in homes}
            if len(on := on | {of(q) for q in lane.pending + lane.held}) > 1:
                if lane.run or lane.id in live_about:
                    open_lanes.append(lane.id)
                splits[lane.id] = (names := sorted(on))
                if maintenance is not None:
                    kept.append((maintenance, lane.id, f"split across {' '.join(names)}", raw[lane.id]))
                elif lane.brief or lane.ledger or lane.briefed:
                    bad[lane.id] = frozenset(on)
                lanes |= {(d, lane.id): split(lane, d, homes, of) for d in on}
            else:
                homes[lane.id] = on.pop() if on else one(lane.id, None, lane.id, {}, raw[lane.id])
        sent: dict[str, tuple[str, tuple[str, dict[str, Any]]]] = {}
        for a, pair in legacy.sent().items():
            if names := splits.get(a):
                if maintenance is None:
                    bad[f"sent:{a}"] = frozenset(names)
                else:
                    kept.append((maintenance, f"sent:{a}", f"split across {' '.join(names)}", meta[f"sent:{a}"]))
            else:
                sent[a] = (homes[a] if a in homes else one(f"sent:{a}", None, a, {}, meta[f"sent:{a}"]), pair)
        keep = one("defects", None, "defects", {}, meta["defects"]) if state.defects else None
        if open_lanes:
            raise StateError(f"shared lanes have open turns; drain before carry: {', '.join(sorted(open_lanes))}")
        if bad:
            shown = ", ".join(f"{k} ({why(d)})" for k, d in bad.items())
            raise StateError(f"{len(bad)} rows have no single owning drive: {shown[:4000]}")
        for drive in sorted(used):
            subs = {id: s for id, s in state.subjects.items() if homes.get(id) == drive}
            subs |= {id: lane for (d, id), lane in lanes.items() if d == drive}
            if budget is not None:
                ceilings = {k: v for k, v in budget.ceilings.items() if k in RANKS or homes.get(k) == drive}
                subs[budget.id] = dataclasses.replace(budget, ceilings=ceilings)
            defects = state.defects if drive == keep else MappingProxyType({})
            mine = sync_lanes(State(), State(MappingProxyType(subs), state.seq, defects))
            store.persist(drive, State(), mine, {a: p for a, (d, p) in sent.items() if d == drive})
        store.db.executemany("insert into carried values(?,?,?,?)", kept)
    return sorted(used)


def carry_back(store: DriveLog | Path | str, dest: Path | str) -> int:
    """Merge a drive-scoped store back into a fresh legacy Log file, refusing any conflict or lossy state."""
    def fail(bad: object, msg: str) -> None:
        if bad:
            raise StateError(msg)
    def same[S: Subject](label: str, items: Collection[S], skip: Collection[str]) -> S:
        first = next(iter(items))
        fixed = (f.name for f in dataclasses.fields(first) if f.name not in skip)
        diff = [f for f in fixed if any(getattr(x, f) != getattr(first, f) for x in items)]
        fail(diff, f"{label} has conflicting {', '.join(diff)} across drives")
        return first
    is_log, out = isinstance(store, DriveLog), Path(dest)
    src = store.path if is_log else Path(store)
    fail(out.exists(), f"{out} already exists; reverse transfer writes a fresh file")
    fail(not is_log and not src.exists(), f"{src} does not exist")
    fail(src.resolve() == out.resolve(), f"{src} and {out} are the same file")
    ro = f"{src.resolve().as_uri()}?mode=rw"
    with (nullcontext(store.db) if is_log else closing(sqlite3.connect(ro, uri=True, isolation_level=None))) as db:
        if not is_log:
            db.execute("pragma query_only = on")
        tbls = {n for (n,) in db.execute("select name from sqlite_schema where type = 'table'")}
        cols = {r[1] for r in db.execute("pragma table_info(subjects)")}
        fail(DRIVE_TABLES - tbls or "drive" not in cols, f"{src} is not a DriveLog")
        q_ex = "select distinct key from state where key not in ('seq','schema','defects') and key not like 'sent:%'"
        fail(extra := sorted(k for (k,) in db.execute(q_ex)), f"unsupported state keys: {', '.join(extra)}")
        drives = [d for (d,) in db.execute("select drive from state where key = 'seq' order by drive")]
        seen = {d for t in ("subjects", "state") for (d,) in db.execute(f"select distinct drive from {t}")}
        fail(no_seq := sorted(seen - set(drives)), f"drives missing state seq: {', '.join(no_seq)}")
        states = {d: st for d in drives if (st := load_state(db, d)[0]) is not None}
        ev_top = db.execute("select drive, max(seq) from events group by drive").fetchall()
        fail(behind := [f"{d} ({t})" for d, t in ev_top if d not in states or t > states[d].seq], f"behind: {behind}")
        crows = db.execute("select row, why, data from carried order by rowid").fetchall()
        fail(len({r for r, _, _ in crows}) < len(crows), "carried row exists in multiple drives")
        bad_w = [r for r, w, _ in crows if w != "unowned" and not w.startswith(("ambiguous: ", "split across "))]
        fail(bad_w, f"unsupported carried provenance: {', '.join(bad_w)}")
        sp = [(r, d) for r, w, d in crows if w.startswith("split across ")]
        ssent, lcols = baselines([(r, d) for r, d in sp if r.startswith("sent:")]), schema()["Lane"]
        slanes = {r: decode(Lane, d, lcols, id=r) for r, d in sp if not r.startswith("sent:")}
        fail(any(type(n) is not int or n < 0 for st in states.values() for n in st.defects.values()), "invalid defect")
        defects = {k: sum(st.defects.get(k, 0) for st in states.values()) for st in states.values() for k in st.defects}
        q_s = "select key, value from state where drive = ? and key like 'sent:%' order by rowid"
        srows = [(a, d, p) for d in drives for a, p in baselines(db.execute(q_s, (d,))).items()]
        fail(len({a for a, _, _ in srows}) < len(srows), "sent baseline exists in multiple drives")
        sent, sent_on = {a: p for a, _, p in srows}, {a: d for a, d, _ in srows}
        live, by_id = {d: {r.about for r in st.live(Run)} for d, st in states.items()}, dict[str, dict[str, Subject]]()
        for d, st in states.items():
            for id, s in st.subjects.items():
                by_id.setdefault(id, {})[d] = s
        lids = {i for i, cs in by_id.items() if all(type(s) is Lane for s in cs.values())}
        fail(gone := sorted((slanes.keys() | ssent.keys()) - lids), f"carried split lanes missing: {', '.join(gone)}")
        subs, owners, budgets = dict[str, Subject](), dict[str, str](), dict[str, Any]()
        for id, copies in by_id.items():
            fail(len(ks := {type(s) for s in copies.values()}) > 1, f"subject {id} has conflicting kinds across drives")
            kind = next(iter(ks))
            if kind is Lane and (len(copies) > 1 or id in slanes):
                lns: dict[str, Lane] = copies  # type: ignore[assignment]
                first, orig = same(f"split lane {id}", lns.values(), LANE_SPLIT), slanes.get(id)
                pend, held = [q for ln in lns.values() for q in ln.pending], [q for ln in lns.values() for q in ln.held]
                asks = [a for ln in lns.values() for a in ln.asks]
                dups = any(len(set(x)) < len(x) for x in (pend, held, asks)) or bool(set(pend) & set(held))
                fail(dups, f"split lane {id} has duplicate queued events or asks across drives")
                act = [d for d, ln in lns.items() if ln.run or ln.session or sent_on.get(id) == d or id in live[d]]
                fail(len(act) > 1, f"split lane {id} has conflicting turns or sessions: {', '.join(sorted(act))}")
                noted = [ln for ln in lns.values() if ln.brief or ln.ledger or ln.briefed]
                b, g, f = (orig.brief, orig.ledger, orig.briefed) if orig else ("", (), 0)
                n = noted[0] if noted else None
                fail(len(noted) > 1 or bool(n and (b or g or f) and (n.brief or n.briefed)), f"split lane {id} notes")
                notes = ((b, g + n.ledger, f) if (b or g or f) else (n.brief, n.ledger, n.briefed)) if n else (b, g, f)
                run_id, sess = (lns[act[0]].run, lns[act[0]].session) if act else (None, orig.session if orig else None)
                subs[id] = dataclasses.replace(
                    first, run=run_id, session=sess, brief=notes[0], ledger=notes[1], briefed=notes[2],
                    pending=tuple(sorted(pend)), held=tuple(sorted(held)), asks=frozenset(asks))
                if not act and id not in sent and id in ssent:
                    sent[id] = ssent[id]
            elif kind.__name__ == "Budget" and id == "budget":
                budgets = copies
            else:
                fail(len(copies) > 1, f"subject {id} is owned by multiple drives")
                owners[id], subs[id] = next(iter(copies.items()))
        if budgets:
            b0 = same("budget", budgets.values(), ("ceilings",))
            ranks = {k: v for k, v in b0.ceilings.items() if k in RANKS}
            bad_r = any({k: v for k, v in b.ceilings.items() if k in RANKS} != ranks for b in budgets.values())
            fail(bad_r, "budget has conflicting rank ceilings across drives")
            ceilings = dict(ranks)
            for d, b in budgets.items():
                for k, v in ((k, v) for k, v in b.ceilings.items() if k not in RANKS):
                    other = (o := owners.get(k)) and o != d and o in budgets and budgets[o].ceilings.get(k) != v
                    fail(ceilings.get(k, v) != v or other, f"budget has conflicting ceiling for {k} across drives")
                    ceilings[k] = v
            subs["budget"] = dataclasses.replace(b0, ceilings=ceilings)
        top = max((s.seq for s in states.values()), default=0)
        merged = sync_lanes(State(), State(MappingProxyType(subs), top, MappingProxyType(defects)))
        with closing((staged := Log("")).db):
            for tbl, q in (("events values(?,?,?,?,?)", "seq, at, kind, subject, data from events order by seq"),
                           ("outbox values(?,?,?)", "id, kind, data from outbox order by rowid"),
                           ("inbox values(?,?,?,?,?)", "id, kind, subject, data, frame from inbox order by id")):
                staged.db.executemany(f"insert into {tbl}", db.execute(f"select {q}"))
            staged.persist(State(), merged, sent, full=True)
            try:
                staged.replay(), staged.events(), staged.pending(), staged.queued()
                with closing(sqlite3.connect(out, isolation_level=None)) as dst:
                    staged.db.backup(dst)
            except ValueError as e:
                raise StateError(f"reverse transfer produced unreadable legacy log: {e}") from e
            except BaseException:
                for p in (out, Path(f"{out}-wal"), Path(f"{out}-shm")):
                    p.unlink(missing_ok=True)
                raise
        return merged.seq
