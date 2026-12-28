from __future__ import annotations

import dataclasses
import fcntl
import hashlib
import json
import os
import sqlite3
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import closing, suppress
from pathlib import Path
from types import MappingProxyType
from typing import Any

from .model import Effect, Event, Run, State, Subject, Undo, Wait, until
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
UPSERT_SUB = "insert into subjects values(?,?,?) on conflict(id) do update set kind=excluded.kind, data=excluded.data"
UPSERT_META = "insert into state values(?,?) on conflict(key) do update set value=excluded.value"
SCALARS = (str, int, float, bool, type(None))
EMPTY_DIGEST = hashlib.sha256().hexdigest()
HANDOVER_KEYS = frozenset(("seq", "count", "gen", "inbox", "outbox"))
LOCK_PATH: Path | None = None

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
    db: sqlite3.Connection,
) -> tuple[State | None, dict[str, Any], dict[str, dict[str, str]], dict[str, set[str]]]:
    meta = dict(db.execute("select key, value from state where key in ('seq', 'defects', 'schema')"))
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
    rows = db.execute("select id, kind, data from subjects order by rowid").fetchall()
    if bad := next(((k, i) for i, k, _ in rows if k not in table), None):
        raise StateError(f"saved state cannot load {bad[0]} ({bad[1]}): unknown subject class")
    subjects = {id: decode(table[kind], data, current[kind], moved.get(kind, ()), id) for id, kind, data in rows}
    return State(MappingProxyType(subjects), seq, MappingProxyType(defects)), saved, current, moved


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
        out: Sent = {}
        for k, v in self.db.execute("select key, value from state where key like 'sent:%' order by rowid"):
            try:
                p = dec(json.loads(v))
                if not (type(p) is tuple and len(p) == 2 and type(p[0]) is str and type(p[1]) is dict):
                    raise ValueError("invalid sent baseline")
            except Exception as e:
                raise StateError(f"saved state cannot load {k}: {e}") from e
            out[k.removeprefix("sent:")] = p
        return out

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
