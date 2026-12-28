from __future__ import annotations

import dataclasses
import json
import sqlite3
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from pathlib import Path
from types import MappingProxyType
from typing import Any

from .model import Ask, Effect, Event, Lane, Run, State, Subject, Undo, Wait, until
from .reduce import drive_lane, drive_mail, drive_of, reduce

SCHEMA = """
pragma journal_mode = wal; pragma synchronous = normal;
create table if not exists events (seq integer primary key, at real not null, kind text not null,
    subject text not null, data text not null);
create index if not exists events_kind on events (kind);
create index if not exists events_subject on events (subject);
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
create virtual table if not exists search using fts5(drive, data, content='', tokenize='trigram case_sensitive 1');
"""
UPSERT_SUB = "insert into subjects values(?,?,?) on conflict(id) do update set kind=excluded.kind, data=excluded.data"
UPSERT_META = "insert into state values(?,?) on conflict(key) do update set value=excluded.value"
INDEX = "insert into search(rowid, drive, data) values(?,?,?)"
SCALARS = (str, int, float, bool, type(None))

Outbox = list[tuple[str, Effect]]
Sent = dict[str, tuple[str, dict[str, Any]]]
MIGRATE: dict[tuple[str, str], Callable[[Any], Any]] = {}


class StateError(RuntimeError): ...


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


def _events(rows: Iterable[tuple[int, float, str, str, str]]) -> list[Event]:
    return [Event(seq, at, kind, subject, json.loads(data)) for seq, at, kind, subject, data in rows]


class Log:
    def __init__(self, path: Path | str, *, readonly: bool = False) -> None:
        self.path = Path(path)
        target = f"{self.path.resolve().as_uri()}?mode=ro" if readonly else path
        self.db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30.0)
        if not readonly:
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
        row = self.db.execute("select value from state where key = 'seq'").fetchone()
        return int(json.loads(row[0])) if row is not None else 0

    def state(self, subs: Mapping[str, Subject], seq_n: int) -> State:
        ids, ordered = list(subs), list[tuple[int, str]]()
        for off in range(0, len(ids), 400):
            chunk = ids[off : off + 400]
            q = f"select rowid, id from subjects where id in ({','.join('?' * len(chunk))})"
            ordered.extend(self.db.execute(q, chunk))
        ordered.sort()
        return State(MappingProxyType({sid: subs[sid] for _, sid in ordered}), seq_n)

    def decode_rows(self, rows: Iterable[tuple[str, str, str]]) -> dict[str, Subject]:
        table = kinds()
        known = {n: frozenset(f.name for f in dataclasses.fields(c) if f.init) for n, c in table.items()}
        return {sid: decode(table[k], d, known[k], id=sid) for sid, k, d in rows if k in table}

    def by_ids(self, ids: Iterable[str]) -> dict[str, Subject]:
        need, rows = list(dict.fromkeys(i for i in ids if i)), list[tuple[str, str, str]]()
        for off in range(0, len(need), 400):
            chunk = need[off : off + 400]
            q = f"select id, kind, data from subjects where id in ({','.join('?' * len(chunk))})"
            rows.extend(self.db.execute(q, chunk))
        return self.decode_rows(rows)

    def open_subjects(self, kinds_filter: Sequence[str] = ()) -> dict[str, Subject]:
        if kinds_filter:
            q = f"select id, kind, data from subjects where json_valid(data) and json_extract(data, '$.wait') is not null and kind in ({','.join('?' * len(kinds_filter))}) order by rowid"
            return self.decode_rows(self.db.execute(q, kinds_filter))
        return self.decode_rows(self.db.execute("select id, kind, data from subjects where json_valid(data) and json_extract(data, '$.wait') is not null order by rowid"))

    def by_kind(self, *kinds_filter: str) -> dict[str, Subject]:
        if not kinds_filter:
            return {}
        q = f"select id, kind, data from subjects where kind in ({','.join('?' * len(kinds_filter))}) order by rowid"
        return self.decode_rows(self.db.execute(q, kinds_filter))

    def by_field(self, field: str, values: Iterable[str], kinds_filter: Sequence[str] = ()) -> dict[str, Subject]:
        vals, rows = list(dict.fromkeys(v for v in values if v)), list[tuple[str, str, str]]()
        if not vals:
            return {}
        kf = f" and kind in ({','.join('?' * len(kinds_filter))})" if kinds_filter else ""
        nn = f" and json_extract(data, '$.{field}') is not null" if field != "source" else ""
        for off in range(0, len(vals), 400):
            chunk = vals[off : off + 400]
            q = f"select id, kind, data from subjects where json_valid(data){nn} and json_extract(data, '$.{field}') in ({','.join('?' * len(chunk))}){kf} order by rowid"
            rows.extend(self.db.execute(q, (*chunk, *kinds_filter)))
        return self.decode_rows(rows)

    def runs_finished(self, start: float, end: float | None = None) -> dict[str, Subject]:
        if end is None:
            q = "select id, kind, data from subjects where kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null and json_extract(data, '$.finished') >= ? order by rowid"
            return self.decode_rows(self.db.execute(q, (start,)))
        q = "select id, kind, data from subjects where kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null and json_extract(data, '$.finished') >= ? and json_extract(data, '$.finished') < ? order by rowid"
        return self.decode_rows(self.db.execute(q, (start, end)))

    def drive_work_rows(self) -> dict[str, Subject]:
        q = "select id, kind, data from subjects where kind = 'Task' and json_valid(data) and json_extract(data, '$.needs.node') = 'work' group by json_extract(data, '$.ask')"
        return self.decode_rows(self.db.execute(q))

    def merged_changes(self, start: float, end: float) -> dict[str, Subject]:
        q = "select id, kind, data from subjects where kind = 'Change' and json_valid(data) and json_extract(data, '$.status') = 'merged' and json_extract(data, '$.active') >= ? and json_extract(data, '$.active') < ? order by rowid"
        return self.decode_rows(self.db.execute(q, (start, end)))

    def done_posts(self, start: float, end: float) -> dict[str, Subject]:
        q = "select id, kind, data from subjects where kind = 'Post' and json_valid(data) and json_extract(data, '$.done') = 1 and json_extract(data, '$.at') >= ? and json_extract(data, '$.at') < ? order by rowid"
        return self.decode_rows(self.db.execute(q, (start, end)))

    def changes_by_num(self, pairs: Iterable[tuple[str, int]]) -> dict[str, Subject]:
        rows: list[tuple[str, str, str]] = []
        q = "select id, kind, data from subjects where kind = 'Change' and json_valid(data) and json_extract(data, '$.repo') = ? and json_extract(data, '$.number') = ? order by rowid"
        for repo, num in dict.fromkeys(pairs):
            rows.extend(self.db.execute(q, (repo, num)))
        return self.decode_rows(rows)

    def change_repos(self) -> list[str]:
        return [r[0] for r in self.db.execute("select distinct json_extract(data, '$.repo') from subjects where kind = 'Change' and json_valid(data) order by 1") if r[0]]

    def prioritized_asks(self) -> dict[str, Subject]:
        q = "select id, kind, data from subjects where kind = 'Ask' and json_valid(data) and json_extract(data, '$.priorities.\"~t\"[0]') is not null order by rowid"
        return self.decode_rows(self.db.execute(q))

    def has_non_meta_ref(self, ask_id: str) -> dict[str, Subject]:
        for field in ("ask", "about"):
            q = f"select id, kind, data from subjects where json_valid(data) and json_extract(data, '$.{field}') is not null and json_extract(data, '$.{field}') = ? and kind not in ('Ask', 'Run', 'Defect') limit 1"
            if row := self.db.execute(q, (ask_id,)).fetchone():
                return self.decode_rows((row,))
        return {}

    def latest_owner_run(self, lane_id: str, asked: Collection[str]) -> dict[str, Subject]:
        q = "select id, kind, data from subjects where json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind = 'Run' order by rowid desc"
        for sid, k, d in self.db.execute(q, (lane_id,)):
            raw = json.loads(d)
            asks = raw.get("asks")
            items = asks.get("~s", ()) if isinstance(asks, dict) else asks or ()
            if not asked or set(items) & set(asked):
                return self.decode_rows(((sid, k, d),))
        return {}

    def records_with_prefix(self, prefix: str) -> dict[str, Subject]:
        q = "select id, kind, data from subjects where kind = 'Record' and id >= ? and id < ? order by id"
        return self.decode_rows(self.db.execute(q, (prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1))))

    def lane_name_asks(self, lane_ids: Iterable[str]) -> dict[str, Subject]:
        rows: list[tuple[str, str, str]] = []
        q1 = "select id, kind, data from subjects where json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Ask' order by rowid limit 5"
        q2 = "select id, kind, data from subjects where json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Ask' and json_extract(data, '$.project') is not null limit 1"
        for lid in dict.fromkeys(lane_ids):
            rows.extend(self.db.execute(q1, (lid,)))
            rows.extend(self.db.execute(q2, (lid,)))
        return self.decode_rows(rows)

    def events(self, seqs: Sequence[int] | None = None, *, after: int = 0) -> list[Event]:
        where = f"where seq in ({', '.join('?' * len(seqs))})" if seqs is not None else "where seq > ?" if after else ""
        params: Sequence[int] = seqs if seqs is not None else (after,) if after else ()
        return _events(self.db.execute(f"select seq, at, kind, subject, data from events {where} order by seq", params))

    def page(
        self, where: str, after: int, before: int, limit: int, params: Sequence[str] = (), *, index: str = ""
    ) -> list[Event]:
        source = f"events indexed by {index}" if index else "events"
        query = f"select seq, at, kind, subject, data from {source} where seq > ? and seq < ? and ({where})"
        rows = self.db.execute(f"{query} order by seq desc limit ?", (after, before, *params, limit)).fetchall()
        return _events(reversed(rows))

    def search(
        self, drive: str, text: str, where: str, after: int, before: int, limit: int, params: Sequence[str] = ()
    ) -> list[Event]:
        query = "select seq, at, kind, subject, events.data from search cross join events on seq = search.rowid where"
        query += f" search match ? and search.rowid > ? and search.rowid < ? and ({where}) order by search.rowid desc"
        match = f'drive : "\x1f{drive.replace('"', '""')}\x1f" AND data : "{text.replace('"', '""')}"'
        return _events(reversed(self.db.execute(f"{query} limit ?", (match, after, before, *params, limit)).fetchall()))

    def fill(self, state: State, batch: int = 1000) -> int:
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
            if full:
                changed, gone = list(asub.values()), []
            else:
                keys = asub if (ids := after.changed(before)) is None else ids
                changed = [s for k in keys if (s := asub.get(k)) is not None and s is not bget(k)]
                gone = [k for k in (bsub.keys() - asub.keys() if ids is None else ids) if k in bsub and k not in asub]
            if changed:
                self.db.executemany(UPSERT_SUB, [row(s) for s in changed])
            if gone:
                self.db.executemany("delete from subjects where id = ?", [(i,) for i in gone])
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
        sql = "insert or ignore into inbox (kind, subject, data, frame) values (?, ?, ?, ?)"
        self.db.execute("begin immediate")
        with self.db:
            self.db.execute(sql, (kind, subject, json.dumps(data), data.get("frame")))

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
            if drive := scope(after, subject, data):
                self.db.execute(INDEX, (seq, drive, encoded))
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


def hand_over(live: Path, copy: Path) -> int:
    if copy.exists():
        raise StateError(f"{copy} already exists; a handover writes a fresh copy")
    with closing(Log(live, readonly=True).db) as src, closing(sqlite3.connect(copy, isolation_level=None)) as dst:
        src.backup(dst)
        dst.execute(UPSERT_META, ("handover", json.dumps(seq := high_water(dst))))
    return seq


def give_back(copy: Path, live: Path) -> int:
    with closing((back := Log(copy)).db) as src, closing(Log(live).db) as dst:
        base = json.loads(src.execute("select value from state where key = 'handover'").fetchone()[0])
        if (seq := high_water(dst)) != base:
            raise StateError(f"{live} moved from seq {base} to {seq} after the handover; only one copy may write")
        back.replay()
        src.backup(dst)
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
