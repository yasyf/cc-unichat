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
    head: str | None = None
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
    usage: str | None = None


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


type TypeMap = dict[type[Subject], dict[str, Any]]
type StateIndex = tuple[Mapping[str, Subject], TypeMap, TypeMap]


def build_index(subjects: Mapping[str, Subject]) -> StateIndex:
    by: TypeMap = {}
    live: TypeMap = {}
    for s in subjects.values():
        for cls in (mro := type(s).__mro__)[: mro.index(Subject)]:
            by.setdefault(cls, {})[s.id] = s
            if s.open:
                live.setdefault(cls, {})[s.id] = s
    return subjects, by, live


def put_index(
    before: Mapping[str, Subject], after: Mapping[str, Subject], index: StateIndex, added: Mapping[str, Subject]
) -> StateIndex | None:
    _, old_by, old_live = index
    by, live = dict(old_by), dict(old_live)
    for k, s in added.items():
        old = before.get(k)
        if old is not None and (type(old) is not type(s) or (not old.open and s.open)):
            return None
        for cls in (mro := type(s).__mro__)[: mro.index(Subject)]:
            if by.get(cls) is old_by.get(cls):
                by[cls] = dict(old_by.get(cls, ()))
            by[cls][k] = s
            if s.open or (old is not None and old.open):
                if live.get(cls) is old_live.get(cls):
                    live[cls] = dict(old_live.get(cls, ()))
                if s.open:
                    live[cls][k] = s
                else:
                    live[cls].pop(k, None)
    return after, by, live


@dataclass(frozen=True)
class State:
    subjects: Mapping[str, Subject] = MappingProxyType({})
    seq: int = 0
    defects: Mapping[str, int] = MappingProxyType({})
    _index: StateIndex | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self._index is not None and self._index[0] is not self.subjects:
            object.__setattr__(self, "_index", None)

    def __getitem__(self, id: str) -> Any:
        return self.subjects[id]

    def put(self, *subjects: Subject) -> State:
        if not subjects:
            return self
        added = {s.id: s for s in subjects}
        after = MappingProxyType({**self.subjects, **added})
        idx = put_index(self.subjects, after, self._index, added) if self._index is not None else None
        return replace(self, subjects=after, _index=idx)

    def drop(self, *ids: str) -> State:
        if not (dead := set(ids) & self.subjects.keys()):
            return self
        return replace(self, subjects=MappingProxyType({k: v for k, v in self.subjects.items() if k not in dead}))

    def indexed(self) -> tuple[TypeMap, TypeMap]:
        if (idx := self._index) is None:
            object.__setattr__(self, "_index", idx := build_index(self.subjects))
        return idx[1], idx[2]

    def of[S: Subject](self, cls: type[S]) -> Iterator[S]:
        if cls is Subject:
            return iter(self.subjects.values())
        return iter(bucket.values()) if (bucket := self.indexed()[0].get(cls)) else iter(())

    def live[S: Subject](self, cls: type[S]) -> Iterator[S]:
        if cls is Subject:
            return (s for s in self.subjects.values() if s.open)
        return iter(bucket.values()) if (bucket := self.indexed()[1].get(cls)) else iter(())

    def defect(self, signature: str) -> State:
        return replace(self, defects=MappingProxyType({**self.defects, signature: self.defects.get(signature, 0) + 1}))
