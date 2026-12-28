from __future__ import annotations

import dataclasses
import json
import re
import sqlite3
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import Any

from .model import Ask, Effect, Event, Run, State, Subject, Task, Undo, Wait, live_post, ref_changes, ref_targets, until
from .reduce import reduce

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
create trigger if not exists one_drive before insert on subjects
    when new.kind not in ('Budget', 'Spent', 'Heard', 'Hold', 'Follower') and new.id not in ('lane-meta', 'lane-main')
    and exists (select 1 from subjects where id = new.id and drive != new.drive)
    begin select raise(abort, 'subject id belongs to another drive'); end;
create table if not exists state (drive text not null check (drive != ''), key text not null, value text not null,
    primary key (drive, key));
create table if not exists inbox (id integer primary key, drive text not null check (drive != ''), kind text not null,
    subject text not null, data text not null, frame text, unique (drive, frame));
create table if not exists refs (drive text not null check (drive != ''), subject text not null,
    kind text not null, target text not null, primary key (drive, subject, kind, target));
create index if not exists refs_target on refs (kind, target, drive);
"""
DRIVE_SUB = "insert into subjects values(?,?,?,?) on conflict(drive, id) do update set kind=excluded.kind, data=excluded.data"
DRIVE_META = "insert into state values(?,?,?) on conflict(drive, key) do update set value=excluded.value"
OWNING = ("asks", "parent", "about", "ask", "change", "decision", "run", "record", "target", "lane")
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
    works, memo = {t.ask for t in state.of(Task) if t.needs.get("node") == "work"}, dict[str, frozenset[str]]()

    def of(id: str) -> frozenset[str]:
        if id in assign or id in works:
            return frozenset({assign.get(id, id)})
        if id not in memo:
            memo[id] = frozenset()
            memo[id] = first(getattr(s, f, None) for f in OWNING) if (s := state.subjects.get(id)) else frozenset()
        return memo[id]

    def first(refs: Iterable[Any]) -> frozenset[str]:
        groups = ((r,) if isinstance(r, str) else r if isinstance(r, frozenset | tuple | list) else () for r in refs)
        found = (frozenset().union(*(of(i) for i in group if isinstance(i, str))) for group in groups)
        return next((d for d in found if d), frozenset())

    return first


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
    _on: tuple[str, tuple[str, ...]] = ("", ())

    def __init__(self, path: Path | str, *, readonly: bool = False) -> None:
        self.path = Path(path)
        target = f"{self.path.resolve().as_uri()}?mode=ro" if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
            self.db.executescript(SCHEMA)

    def events(self, seqs: Sequence[int] | None = None, *, after: int = 0) -> list[Event]:
        on, d = self._on
        cond = f"seq in ({', '.join('?' * len(seqs))})" if seqs is not None else "seq > ?" if after else "1"
        params: Sequence[Any] = (*d, *(seqs if seqs is not None else (after,) if after else ()))
        rows = self.db.execute(f"select seq, at, kind, subject, data from events where {on}{cond} order by seq", params)
        return [Event(seq, at, kind, subject, json.loads(data)) for seq, at, kind, subject, data in rows]

    def page(
        self, where: str, after: int, before: int, limit: int, params: Sequence[str] = (), *, index: str = ""
    ) -> list[Event]:
        on, d = self._on
        source = f"events indexed by {index}" if index and not d else "events"
        query = f"select seq, at, kind, subject, data from {source} where {on}seq > ? and seq < ? and ({where})"
        rows = self.db.execute(f"{query} order by seq desc limit ?", (*d, after, before, *params, limit)).fetchall()
        return [Event(seq, at, kind, subject, json.loads(data)) for seq, at, kind, subject, data in reversed(rows)]

    def last_at(self, kind: str, subjects: Sequence[str]) -> dict[str, float]:
        if not subjects:
            return {}
        on, d = self._on
        marks = ", ".join("?" * len(subjects))
        query = f"select subject, at, max(seq) from events where {on}kind = ? and subject in ({marks}) group by subject"
        return {subject: at for subject, at, _ in self.db.execute(query, (*d, kind, *subjects))}

    def seq_at(self, kind: str, ats: Mapping[str, float | None]) -> dict[str, int]:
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

    def persist(
        self, before: State, after: State, sent: Sent, *, full: bool = False, refresh: Mapping[str, Mapping[str, str]] | None = None
    ) -> None:
        on, d = self._on
        if full:
            self.db.execute(f"delete from subjects where {on}1", d)
            self.db.execute(f"delete from state where {on}key like 'sent:%'", d)
            if d:
                self.db.execute("delete from refs where drive = ?", d)
        if full or after.subjects is not before.subjects:
            asub, ids = after.subjects, () if full else after.changed(before)
            changed = list(asub.values()) if full else [s for i in ids if (s := asub.get(i)) is not None]
            gone = [(*d, i) for i in ids if i not in asub]
            if changed:
                self.db.executemany(DRIVE_SUB if d else UPSERT_SUB, [(*d, *row(s)) for s in changed])
            if gone:
                self.db.executemany(f"delete from subjects where {on}id = ?", gone)
            if d:
                self._sync_refs(d[0], before.subjects, asub, ids, full)
        meta = [("seq", json.dumps(after.seq))]
        if full or refresh is not None or not before.seq:
            meta.append(("schema", json.dumps(schema() if refresh is None else refresh, sort_keys=True)))
        meta += [("defects", json.dumps(dict(after.defects)))] if full or after.defects is not before.defects else []
        meta += [(f"sent:{about}", json.dumps(enc(pair))) for about, pair in sent.items()]
        self.db.executemany(DRIVE_META if d else UPSERT_META, [(*d, k, v) for k, v in meta])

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

    def enqueue(self, kind: str, subject: str, data: Mapping[str, Any]) -> None:
        _, d = self._on
        cols, qs = ("drive, ", "?, ") if d else ("", "")
        self.db.execute("begin immediate")
        with self.db:
            sql = f"insert or ignore into inbox ({cols}kind, subject, data, frame) values ({qs}?, ?, ?, ?)"
            self.db.execute(sql, (*d, kind, subject, json.dumps(data), data.get("frame")))

    def queued(self) -> list[tuple[int, str, str, dict[str, Any]]]:
        on, d = self._on
        rows = self.db.execute(f"select id, kind, subject, data from inbox where {on}1 order by id", d)
        return [(id, kind, subject, json.loads(data)) for id, kind, subject, data in rows]

    def append(
        self, state: State, at: float, kind: str, subject: str, data: Mapping[str, Any], done: str | None = None, queued: int | None = None
    ) -> tuple[State, Outbox]:
        on, d = self._on
        qs, encoded, routed = ("?, " if d else ""), json.dumps(data), ()
        self.routed: tuple[str, ...] = ()
        self.db.execute("begin immediate")
        with self.db:
            ev_sql = f"insert into events values(null,{qs}?,?,?,?)"
            seq = self.db.execute(ev_sql, (*d, at, kind, subject, encoded)).lastrowid
            after, effects = reduce(state, Event(seq, at, kind, subject, json.loads(encoded)))
            box = [(f"{seq}.{index}", effect) for index, effect in enumerate(effects)]
            out_rows = [(*d, i, e.kind, json.dumps(e.data)) for i, e in box]
            self.db.executemany(f"insert into outbox values({qs}?,?,?)", out_rows)
            self.db.execute(f"delete from outbox where {on}id = ?", (*d, done))
            self.db.execute(f"delete from inbox where {on}id = ?", (*d, queued))
            self.persist(state, after, projected(began) if (began := owned(after, effects)) else {})
            if d:
                routed = self._route_refs(d[0], seq, state, after)
        self.routed = routed
        return after, box

    def pending(self, kind: str = "%") -> Outbox:
        on, d = self._on
        rows = self.db.execute(f"select id, kind, data from outbox where {on}kind like ? order by rowid", (*d, kind))
        return [(id, Effect(kind, json.loads(data))) for id, kind, data in rows]

    def drop(self, *ids: str) -> None:
        on, d = self._on
        self.db.execute(f"delete from outbox where {on}id in ({', '.join('?' * len(ids))})", (*d, *ids))


class DriveSlice(Log):
    """One drive's Log view over a DriveLog; every read and write is bound to that drive."""

    def __init__(self, store: DriveLog, drive: str) -> None:
        self.store, self.drive, self._on, self.path, self.db = store, drive, ("drive = ? and ", (drive,)), store.path, store.db

    def replay(self, *, rebuild: bool = False) -> State:
        return self.store.load(self.drive)


class DriveLog:
    """The event log with every row owned by one drive, named by its root ask id; each call names its drive."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.db = sqlite3.connect(path, isolation_level=None, timeout=30.0)
        self.db.executescript(DRIVE_SCHEMA)

    def of(self, drive: str) -> DriveSlice:
        return DriveSlice(self, drive)

    def drives(self) -> list[str]:
        return [d for (d,) in self.db.execute("select drive from state where key = 'seq' order by drive")]

    def owner(self, id: str) -> str:
        if (found := self.db.execute("select drive from subjects where id = ?", (id,)).fetchone()) is None:
            raise KeyError(id)
        return found[0]

    def load(self, drive: str) -> State:
        loaded, saved, current, _ = load_state(self.db, drive)
        if loaded is not None and saved != current:
            self.db.execute("begin immediate")
            with self.db:
                self.persist(drive, State(), loaded, {})
        return State() if loaded is None else loaded

    def __getattr__(self, name: str) -> Any:
        if name in ("events", "sent", "persist", "append", "enqueue", "queued", "pending", "drop", "page", "last_at", "seq_at"):
            return lambda drive, *a, **kw: getattr(self.of(drive), name)(*a, **kw)
        raise AttributeError(name)


def carry(legacy: Log, store: DriveLog, assign: Mapping[str, str] | None = None) -> list[str]:
    """Copy a legacy log under the one drive each row's owners name; `assign` settles the rest or nothing is written."""
    state, assign = legacy.replay(), assign or {}
    first, made, bad, used = owning(state, assign), dict[int, list[str]](), dict[str, frozenset[str]](), set[str]()
    for id in state.subjects:
        if m := CREATED.match(id):
            made.setdefault(int(m[1]), []).append(id)

    def one(label: str, seq: int | None, subject: str, data: Mapping[str, Any]) -> str:
        if len(found := first([subject, *(data.get(f) for f in OWNING), made.get(seq or 0, ())])) != 1:
            bad[label] = found
        used.update(found)
        return min(found, default="?")

    store.db.execute("begin immediate")
    with store.db:
        for seq, at, kind, subject, data in legacy.db.execute("select seq, at, kind, subject, data from events"):
            values = (seq, one(f"event {seq}", seq, subject, json.loads(data)), at, kind, subject, data)
            store.db.execute("insert into events values(?,?,?,?,?,?)", values)
        for id, e in legacy.pending():
            evs = legacy.events([int(id.split(".")[0])]) if id.split(".")[0].isdigit() else []
            sub, edata = (evs[0].subject, evs[0].data) if evs else (e.data.get("about", ""), e.data)
            dr, ed = one(f"effect {id}", evs[0].seq if evs else None, sub, edata), dict(e.data)
            if e.kind == "operator.tell" and not (ed.get("mail") and (ed.get("to") or ed.get("operator"))):
                ed["mail"] = ed.get("mail") or f"ccu-{dr}"
                ed["operator"] = ed.get("operator") or f"operator@{ed['mail']}"
            store.db.execute("insert into outbox values(?,?,?,?)", (dr, id, e.kind, json.dumps(ed)))
        for id, kind, subject, data in legacy.queued():
            values = (id, one(f"queued {id}", None, subject, data), kind, subject, json.dumps(data), data.get("frame"))
            store.db.execute("insert into inbox values(?,?,?,?,?,?)", values)
        homes = {id: one(id, None, id, {}) for id in state.subjects}
        sent = {about: (one(f"sent:{about}", None, about, {}), pair) for about, pair in legacy.sent().items()}
        keep = one("defects", None, "defects", {}) if state.defects else None
        if bad:
            shown = ", ".join(
                f"{k} ({'ambiguous: ' + ' '.join(sorted(d)) if d else 'unowned'})" for k, d in bad.items()
            )
            raise StateError(f"{len(bad)} rows have no single owning drive: {shown[:4000]}")
        for drive in sorted(used):
            subs = {id: s for id, s in state.subjects.items() if homes[id] == drive}
            if isinstance(root := subs.get(drive), Ask) and not (root.mail and root.operator):
                subs[drive] = dataclasses.replace(root, mail=root.mail or f"ccu-{drive}", operator=root.operator or "operator")
            mine = State(MappingProxyType(subs), state.seq, state.defects if drive == keep else MappingProxyType({}))
            store.persist(drive, State(), mine, {a: p for a, (d, p) in sent.items() if d == drive})
    return sorted(used)
