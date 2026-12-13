from __future__ import annotations

import dataclasses
import json
import sqlite3
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

from . import judge, spend
from . import reduce as reducers
from .hosts import JOB
from .hosts import seq as id_seq
from .model import Effect, Event, Run, State, Subject, Task, Undo, Wait, until
from .reduce import reduce

SESSION_SQL = (
    "coalesce(json_extract(data, '$.session'), "
    "case when json_extract(data, '$.host') like 'cursor:_%' then substr(json_extract(data, '$.host'), 8) end)"
)
SESSION_WHERE = (
    "kind in ('run.started', 'run.alive', 'run.ended', 'run.usage') and "
    "(json_extract(data, '$.session') is not null or json_extract(data, '$.host') like 'cursor:_%')"
)
SCHEMA = f"""
pragma journal_mode = wal; pragma synchronous = normal;
create table if not exists events (seq integer primary key, at real not null, kind text not null,
    subject text not null, data text not null);
create index if not exists events_subject on events (subject, seq);
create index if not exists events_session on events ({SESSION_SQL}) where {SESSION_WHERE};
create table if not exists outbox (id text primary key, kind text not null, data text not null);
create table if not exists subjects (id text primary key, kind text not null, data text not null);
create table if not exists state (key text primary key, value text not null);
create table if not exists inbox (id integer primary key, kind text not null,
    subject text not null, data text not null, frame text unique);
"""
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
    db: sqlite3.Connection, *, prune: bool = True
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
    state = State(MappingProxyType(subjects), seq, MappingProxyType(defects))
    if prune and (row_at := db.execute("select at from events where seq = ?", (seq,)).fetchone()):
        state = spend.prune(state, row_at[0])
    return state, saved, current, moved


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


def run_spec(rid: str, state: State, live: bool = False) -> tuple[int, str, str, str | None, str | None] | None:
    if live and isinstance(r := state.subjects.get(rid), Run):
        t, info = state.subjects.get(r.about), (id_seq(rid), r.role, r.about, r.lane)
    elif rid.startswith("run-") and (p := rid[4:].partition("-"))[0].isdigit():
        if not isinstance(t := state.subjects.get(p[2] if p[1] else f"task-{p[0]}"), Task):
            return None
        info = (int(p[0]), t.role, t.id, t.lane)
    else:
        return None
    return (*info, "local" if isinstance(t, Task) and t.role == JOB and t.needs.get("host") == "local" else None)


def ev_sid(data: Mapping[str, Any]) -> str | None:
    if sid := data.get("session"):
        return sid
    h = data.get("host")
    return h[7:] if isinstance(h, str) and h.startswith("cursor:") and h[7:] else None


def fold_run(mini: State, ev: Event, full: State) -> State:
    d, r = ev.data, mini.subjects.get(ev.subject)
    match ev.kind:
        case "host.released":
            return reducers.host_released(mini, ev)[0]
        case "titled" if isinstance(r, Run):
            return judge.titled(mini, ev)[0]
        case "run.usage" if isinstance(r, Run):
            return spend.record(mini, mini, ev, [])[0]
        case "run.started" if isinstance(r, Run):
            cur = reducers.started(mini, ev)[0]
            return cur.put(replace(cur[r.id], started=ev.at)) if r.started is None else cur
        case "run.held" if isinstance(r, Run) and r.open:
            return mini.put(replace(r, started=None))
        case "run.alive" if isinstance(r, Run) and r.open:
            return spend.record(mini, reducers.alive(mini, ev)[0], ev, [])[0]
        case "run.ended" if isinstance(r, Run) and r.open:
            return spend.record(mini, mini.put(reducers.finish_run(r, ev, d["outcome"])), ev, [])[0]
        case "deadline.fired" if isinstance(r, Run) and r.open:
            if r.stream is not None and r.lapses < reducers.HEARTBEAT_LIMIT:
                return mini.put(replace(r, lapses=r.lapses + 1))
            stopped = isinstance(t := full.subjects.get(r.about), Task) and t.outcome == "stopped"
            early = (
                r.stream is None
                and stopped
                and (r.started is None or d.get("deadline", 0) < r.started + reducers.RUN_LEASE)
            )
            out = reducers.stopped_outcome(full, r) if early else {}
            miss = f"lost: no heartbeat ({reducers.HEARTBEAT_LIMIT - 1} checks)"
            why = out.get("result") or (
                "lost: run never started" if r.stream is None else "lost: stop did not finish" if stopped else miss
            )
            u = reducers.finish_run(r, ev, out.get("outcome", "lost"), why)
            return spend.record(mini, mini.put(u), ev, [])[0]
    return mini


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

    def page(self, where: str, after: int, before: int, limit: int, params: Sequence[str] = ()) -> list[Event]:
        query = f"select seq, at, kind, subject, data from events where seq > ? and seq < ? and ({where})"
        rows = self.db.execute(f"{query} order by seq desc limit ?", (after, before, *params, limit)).fetchall()
        return [Event(seq, at, kind, subject, json.loads(data)) for seq, at, kind, subject, data in reversed(rows)]

    def last_at(self, kind: str, subjects: Sequence[str]) -> dict[str, float]:
        if not subjects:
            return {}
        marks = ", ".join("?" * len(subjects))
        query = f"select subject, at, max(seq) from events where kind = ? and subject in ({marks}) group by subject"
        return {subject: at for subject, at, _ in self.db.execute(query, (kind, *subjects))}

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
        loaded, saved, cur, moved = (None, {}, {}, {}) if rebuild else load_state(self.db, prune=False)
        if loaded is not None:
            self.sent()
        state, began, last = (base := State() if loaded is None else loaded), {}, None
        if loaded is not None and (
            at := self.db.execute("select at from events where seq = ?", (base.seq,)).fetchone()
        ):
            state = spend.prune(state, at[0])
        for last in self.events(after=base.seq):
            try:
                state, effects = reduce(state, last)
            except Exception as e:
                if loaded is None:
                    raise
                raise StateError(f"saved state failed folding event seq {last.seq} ({last.kind}): {e}") from e
            began |= owned(state, effects)
        if loaded is None and last is not None:
            state = spend.prune(unfired(state, last.at - 60.0), last.at)
        cand = {k: saved.get(k, {}) | cur.get(k, {}) for k in saved | cur} if loaded is not None else None
        merged = cand if cand is not None and cand != saved else None
        pruned_saved = loaded is not None and state.subjects is not base.subjects
        if rebuild or (loaded is None and state.seq) or state.seq > base.seq or pruned_saved or merged is not None:
            self.db.execute("begin immediate")
            with self.db:
                self.persist(base, state, projected(began) if began else {}, full=loaded is None, refresh=merged)
                if moved:
                    rows = [row(s) for s in state.subjects.values() if type(s).__name__ in moved]
                    self.db.executemany(UPSERT_SUB, rows)
        return state

    def run(self, id: str, state: State) -> Run | None:
        return state.subjects[id] if isinstance(state.subjects.get(id), Run) else self.runs((id,), state).get(id)

    def task_runs(self, task_id: str, state: State) -> list[Run]:
        live = {r.id: r for r in state.of(Run) if r.about == task_id and r.role != "judge"}
        own = f"run-{task_id[5:]}" if task_id.startswith("task-") and task_id[5:].isdigit() else ""
        sql = (
            "select distinct subject from events where subject = ? "
            "or (subject >= 'run-' and subject < 'run.' and subject like ?)"
        )
        found = {
            s
            for (s,) in self.db.execute(sql, (own, f"run-%-{task_id}"))
            if s == own or ((p := s[4:].partition("-"))[0].isdigit() and p[2] == task_id)
        }
        old = self.runs(found - live.keys(), state) if found - live.keys() else {}
        return sorted((live | old).values(), key=lambda r: id_seq(r.id))

    def runs(self, ids: Collection[str], state: State) -> dict[str, Run]:
        out: dict[str, Run] = {i: r for i in ids if isinstance(r := state.subjects.get(i), Run)}
        todo = {i for i in ids if i not in out and i.startswith("run-")}
        if not todo:
            return out
        if jevs := {int(p[0]) for r in todo if (p := r[4:].partition(".jev"))[1] and p[0].isdigit() and p[2].isdigit()}:
            tmp = state
            for e in self.events(sorted(jevs)):
                tmp, _ = spend.record(tmp, tmp, e, [])
            out |= {r: s for r in todo if isinstance(s := tmp.subjects.get(r), Run)}
        if not (specs := {r: sp for r in todo if r not in out and (sp := run_spec(r, state)) is not None}):
            return out
        evs = self._run_events(specs)
        if sids := {v for e in evs if (v := ev_sid(e.data))}:
            marks = ", ".join("?" * len(sids))
            q = f"select distinct subject from events where {SESSION_WHERE} and {SESSION_SQL} in ({marks})"
            if extra := {
                s: sp
                for (s,) in self.db.execute(q, tuple(sids))
                if s not in specs and (sp := run_spec(s, state, True)) is not None
            }:
                specs |= extra
                evs = sorted([*evs, *self._run_events(extra)], key=lambda e: e.seq)
        present = {e.subject for e in evs if e.subject in specs}
        if not present:
            return out
        by_seq = {e.seq: e.at for e in self.events(list({specs[r][0] for r in present}))}
        seeds = [
            (
                s,
                0,
                Run(
                    id=r,
                    wait=Wait(deadline=(at or 0.0) + reducers.RUN_LEASE),
                    role=role,
                    about=about,
                    lane=lane,
                    host=h,
                    started=at,
                ),
            )
            for r in present
            for s, role, about, lane, h in (specs[r],)
            for at in (by_seq.get(s),)
        ]
        mini = State()
        for _, kind, item in sorted([*seeds, *((e.seq, 1, e) for e in evs)], key=lambda x: (x[0], x[1])):
            mini = mini.put(item) if kind == 0 else fold_run(mini, item, state)
        return out | {r: s for r in todo & present if isinstance(s := mini.subjects.get(r), Run) and not s.open}

    def _run_events(self, specs: Mapping[str, Any]) -> list[Event]:
        subs = [s for rid in specs for s in (rid, f"release-{rid}")]
        marks = ", ".join("?" * len(subs))
        q = f"select seq, at, kind, subject, data from events where subject in ({marks}) order by seq"
        return [Event(s, a, k, sub, json.loads(d)) for s, a, k, sub, d in self.db.execute(q, subs)]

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
