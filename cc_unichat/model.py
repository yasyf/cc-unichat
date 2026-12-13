from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import Any

WEB = "web/"


class Stall(Exception):
    pass


@dataclass(frozen=True)
class Wait:
    until: frozenset[str] = frozenset()
    deadline: float | None = None
    owner: bool = False

    def __bool__(self) -> bool:
        return bool(self.until) or self.deadline is not None or self.owner


OWNER = Wait(owner=True)


def until(*ids: str) -> Wait:
    return Wait(until=frozenset(ids))


def dashboard(id: str) -> str:
    return f"{WEB}{id}"


# Persisted in log.db by class and init field names: unknown fields drop, missing defaulted fields take defaults;
# incompatible changes refuse to start (never auto-refold) unless a log.MIGRATE conversion is shipped.
@dataclass(frozen=True, kw_only=True)
class Subject:
    id: str
    wait: Wait | None
    title: str | None = None
    title_digest: str | None = None

    def __post_init__(self) -> None:
        if self.wait is not None and not self.wait:
            raise Stall(self.id)

    @property
    def open(self) -> bool:
        return self.wait is not None


@dataclass(frozen=True, kw_only=True)
class Lane(Subject):
    channel: str
    rank: int = 2
    run: str | None = None
    pending: tuple[int, ...] = ()
    held: tuple[int, ...] = ()
    asks: frozenset[str] = frozenset()
    model: str | None = None
    context: str | None = None
    indexed: str | None = None
    brief: str = ""
    ledger: tuple[str, ...] = ()
    briefed: int = 0
    curated: float = 0.0
    parent: str | None = None
    stopped: str | None = None
    stopped_at: float | None = None
    cleanup_owner: str | None = None


@dataclass(frozen=True, kw_only=True)
class Ask(Subject):
    words: str
    source: str
    lane: str | None = None
    project: str | None = None
    priorities: tuple[str, ...] = ()
    front: str | None = None
    about: str | None = None
    deleted: bool = False
    parent: str | None = None
    origin: str | None = None
    brief: str | None = None
    deliverable: str = ""
    doing: str = ""
    stopped: str | None = None
    kinds: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)


@dataclass(frozen=True, kw_only=True)
class Task(Subject):
    ask: str
    lane: str
    brief: str
    needs: Mapping[str, Any] = field(default_factory=dict)
    group: str | None = None
    rank: int = 2
    role: str = "builder"
    repo: str | None = None
    effort: str | None = None
    outcome: str | None = None
    why: str | None = None
    advances: str = ""
    pick: str = ""
    after: tuple[str, ...] = ()
    priority: int = 0


@dataclass(frozen=True, kw_only=True)
class Decision(Subject):
    ask: str | None
    lane: str
    doc: Mapping[str, Any]
    answer: str | None = None
    answered_at: float | None = None
    picked: tuple[str, ...] = ()
    closed: str | None = None
    closed_at: float | None = None


@dataclass(frozen=True, kw_only=True)
class Post(Subject):
    about: str
    channel: str
    doc: Mapping[str, Any]
    at: float
    to: str | None = None
    ref: str | None = None
    drawn: str | None = None
    tries: int = 1
    gone: bool = False
    done: bool = False
    draft: bool = False
    broadcast: bool = False
    returned: tuple[str, ...] = ()
    needs: bool = False
    folded: bool = False
    kept: bool = False
    cover: str | None = None
    supersedes: str | None = None
    lands: float | None = None

    @property
    def where(self) -> str:
        return self.to or self.channel


@dataclass(frozen=True, kw_only=True)
class Run(Subject):
    role: str
    about: str
    lane: str | None = None
    host: str | None = None
    workspace: str | None = None
    attach: list[str] | None = None
    model: str | None = None
    tokens: Mapping[str, int] = field(default_factory=dict)
    dollars: float = 0.0
    progress: str | None = None
    stepped: float | None = None
    outcome: str | None = None
    stream: str | None = None
    pid: int | None = None
    session: str | None = None
    started: float | None = None
    finished: float | None = None
    held: Mapping[str, Any] | None = None
    lapses: int = 0
    result: str | None = None
    asks: frozenset[str] = frozenset()
    context: int = 0
    inbox: tuple[int, ...] = ()
    read: int = 0
    wakes: frozenset[int] = frozenset()
    warned: bool = False
    released: bool | None = None


@dataclass(frozen=True, kw_only=True)
class Release(Subject):
    stream: str
    tries: int = 0


@dataclass(frozen=True, kw_only=True)
class Undo(Subject):
    decision: str


@dataclass(frozen=True, kw_only=True)
class Ruling(Subject):
    words: str
    scope: str
    at: float
    supersedes: str | None = None
    source: str = ""


@dataclass(frozen=True, kw_only=True)
class Record(Subject):
    kind: str
    path: str
    title: str
    status: str
    cites: tuple[str, ...] = ()
    lane: str | None = None
    commit: str = ""
    repo: str = ""
    pr: int | None = None
    run: str | None = None


@dataclass(frozen=True)
class Event:
    seq: int
    at: float
    kind: str
    subject: str
    data: Mapping[str, Any]


@dataclass(frozen=True)
class Effect:
    kind: str
    data: Mapping[str, Any]


DONE_REC = frozenset({"done", "ruled", "superseded", "closed"})


def _aux_subject(subs: Mapping[str, Subject], s: Subject) -> bool:
    if isinstance(s, Lane) or type(s).__name__ == "Idle":
        return True
    if isinstance(s, Record):
        return s.status not in DONE_REC
    return isinstance(s, Post) and (
        bool(s.returned and not s.ref) or (isinstance(d := subs.get(s.about), Decision) and d.open)
    )


@dataclass(frozen=True)
class State:
    subjects: Mapping[str, Subject] = MappingProxyType({})
    seq: int = 0
    defects: Mapping[str, int] = MappingProxyType({})
    _live: Mapping[str, Subject] | None = field(default=None, repr=False, compare=False)
    _aux: Mapping[str, Subject] | None = field(default=None, repr=False, compare=False)

    def _index(self) -> tuple[Mapping[str, Subject], Mapping[str, Subject]]:
        if self._live is not None and self._aux is not None:
            return self._live, self._aux
        live, aux, subs = {}, {}, self.subjects
        for k, s in subs.items():
            if s.open:
                live[k] = s
            if _aux_subject(subs, s):
                aux[k] = s
        lp, ap = MappingProxyType(live), MappingProxyType(aux)
        object.__setattr__(self, "_live", lp)
        object.__setattr__(self, "_aux", ap)
        return lp, ap

    def __getitem__(self, id: str) -> Any:
        return self.subjects[id]

    def put(self, *subjects: Subject) -> State:
        if not subjects:
            return self
        old_live, old_aux = self._index()
        subs = MappingProxyType({**self.subjects, **{s.id: s for s in subjects}})
        live = dict(old_live)
        for s in subjects:
            if s.open:
                live[s.id] = s
            else:
                live.pop(s.id, None)
        flipped = [
            s for s in subjects if isinstance(s, Decision) and (o := self.subjects.get(s.id)) and o.open != s.open
        ]
        if flipped or any(_aux_subject(subs, s) or s.id in old_aux for s in subjects):
            aux = dict(old_aux)
            for s in subjects:
                if _aux_subject(subs, s):
                    aux[s.id] = s
                else:
                    aux.pop(s.id, None)
            if closed := {s.id for s in flipped if not s.open}:
                for k in [
                    k for k, v in aux.items() if isinstance(v, Post) and v.about in closed and not _aux_subject(subs, v)
                ]:
                    aux.pop(k, None)
            if reopened := {s.id for s in flipped if s.open}:
                aux |= {k: v for k, v in subs.items() if isinstance(v, Post) and v.about in reopened}
            new_aux: Mapping[str, Subject] = MappingProxyType(aux)
        else:
            new_aux = old_aux
        return replace(self, subjects=subs, _live=MappingProxyType(live), _aux=new_aux)

    def drop(self, *ids: str) -> State:
        if not (drop_set := {i for i in ids if i in self.subjects}):
            return self
        old_live, old_aux = self._index()
        subs = MappingProxyType({k: v for k, v in self.subjects.items() if k not in drop_set})
        live = MappingProxyType({k: v for k, v in old_live.items() if k not in drop_set})
        decs = {i for i in drop_set if isinstance(self.subjects.get(i), Decision)}
        aux = (
            MappingProxyType(
                {
                    k: v
                    for k, v in old_aux.items()
                    if k not in drop_set and not (isinstance(v, Post) and v.about in decs and not _aux_subject(subs, v))
                }
            )
            if decs or any(i in old_aux for i in drop_set)
            else old_aux
        )
        return replace(self, subjects=subs, _live=live, _aux=aux)

    def of[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.subjects.values() if isinstance(s, cls))

    def live[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self._index()[0].values() if isinstance(s, cls))

    def tracked[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self._index()[1].values() if isinstance(s, cls))

    def defect(self, signature: str) -> State:
        return replace(self, defects=MappingProxyType({**self.defects, signature: self.defects.get(signature, 0) + 1}))
