from __future__ import annotations

import dataclasses
import json
import re
import sqlite3
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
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
        lane,
        run=None,
        session=None,
        brief="",
        ledger=(),
        briefed=0,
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
        return [d for (d,) in self.db.execute("select drive from state where key = 'seq' order by drive")]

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
        self.db.execute("begin immediate")
        with self.db:
            values = (drive, kind, subject, json.dumps(data), data.get("frame"))
            self.db.execute(
                "insert or ignore into inbox (drive, kind, subject, data, frame) values (?,?,?,?,?)", values
            )

    def queued(self, drive: str) -> list[tuple[int, str, str, dict[str, Any]]]:
        rows = self.db.execute("select id, kind, subject, data from inbox where drive = ? order by id", (drive,))
        return [(id, kind, subject, json.loads(data)) for id, kind, subject, data in rows]

    def pending(self, drive: str, kind: str = "%") -> Outbox:
        query = "select id, kind, data from outbox where drive = ? and kind like ? order by rowid"
        return [(id, Effect(kind, json.loads(data))) for id, kind, data in self.db.execute(query, (drive, kind))]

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
    raw, meta, kept = (
        dict(legacy.db.execute("select id, data from subjects")),
        dict(legacy.db.execute("select key, value from state")),
        list[tuple[str, str, str, str]](),
    )
    for id, s in state.subjects.items():
        if not (isinstance(s, Run) and s.role == "judge") and (m := CREATED.match(id)):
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
            values = (seq, one(f"event {seq}", seq, subject, json.loads(data), data), at, kind, subject, data)
            store.db.execute("insert into events values(?,?,?,?,?,?)", values)
        for id, kind, data in legacy.db.execute("select id, kind, data from outbox order by rowid"):
            found = first(json.loads(data).get(f) for f in OWNING)
            drive = next(iter(found)) if len(found) == 1 else of(int(id.split(".")[0]))
            store.db.execute("insert into outbox values(?,?,?,?)", (drive, id, kind, data))
        for id, kind, subject, data, frame in legacy.db.execute("select * from inbox order by id"):
            values = (id, one(f"queued {id}", None, subject, json.loads(data), data), kind, subject, data, frame)
            store.db.execute("insert into inbox values(?,?,?,?,?,?)", values)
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
