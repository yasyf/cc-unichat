from __future__ import annotations

from bisect import bisect_left, insort
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field, replace
from functools import cached_property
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
class Hold(Subject):
    why: str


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


PATCH_LIMIT = 64


class _Overlay(Mapping[str, Subject]):
    __slots__ = ("_base", "_patch", "_added")

    def __init__(self, base: Mapping[str, Subject], patch: dict[str, Subject], added: int) -> None:
        self._base, self._patch, self._added = base, patch, added

    def __getitem__(self, key: str) -> Subject:
        return self._patch[key] if key in self._patch else self._base[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self._patch[key] if key in self._patch else self._base.get(key, default)

    def __contains__(self, key: object) -> bool:
        return key in self._patch or key in self._base

    def __len__(self) -> int:
        return len(self._base) + self._added

    def __iter__(self) -> Iterator[str]:
        yield from self._base
        for k in self._patch:
            if k not in self._base:
                yield k

    def __or__(self, other: Mapping[Any, Any]) -> dict[Any, Any]:
        return {**self._base, **self._patch, **other}


def diff_subjects(before: Mapping[str, Subject], after: Mapping[str, Subject]) -> tuple[list[Subject], bool]:
    if before is after:
        return [], False
    if isinstance(after, _Overlay):
        same = isinstance(before, _Overlay) and after._base is before._base
        if after._base is before or (same and before._patch.keys() <= after._patch.keys()):
            return [s for k, s in after._patch.items() if s is not before.get(k)], False
    bget = before.get
    moved = [s for k, s in after.items() if s is not bget(k)]
    return moved, bool(len(before) - len(after) + sum(s.id not in before for s in moved))


def _due(subject: Subject | None) -> float | None:
    return subject.wait.deadline if subject is not None and subject.wait is not None else None


@dataclass(frozen=True)
class State:
    subjects: Mapping[str, Subject] = MappingProxyType({})
    seq: int = 0
    defects: Mapping[str, int] = MappingProxyType({})
    deadlines: tuple[tuple[float, str], ...] | None = field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        if self.deadlines is None and not self.subjects:
            object.__setattr__(self, "deadlines", ())

    def __getitem__(self, id: str) -> Any:
        return self.subjects[id]

    def put(self, *subjects: Subject) -> State:
        if not subjects:
            return self
        updates = {s.id: s for s in subjects}
        dls = self.deadlines
        if dls is not None:
            get = self.subjects.get
            moves = [(k, old, new) for k, s in updates.items() if (old := _due(get(k))) != (new := _due(s))]
            if moves:
                lst = list(dls)
                for k, old, new in moves:
                    if old is not None:
                        del lst[bisect_left(lst, (old, k))]
                    if new is not None:
                        insort(lst, (new, k))
                dls = tuple(lst)
        if isinstance(cur := self.subjects, _Overlay):
            patch = {**cur._patch, **updates}
            added = cur._added + sum(1 for k in updates if k not in cur._patch and k not in cur._base)
            nxt: Mapping[str, Subject] = (
                MappingProxyType({**cur._base, **patch})
                if added > cur._added and len(patch) >= PATCH_LIMIT
                else _Overlay(cur._base, patch, added)
            )
        elif not cur:
            nxt = MappingProxyType(updates)
        else:
            nxt = _Overlay(cur, updates, sum(1 for k in updates if k not in cur))
        return replace(self, subjects=nxt, deadlines=dls)

    def drop(self, *ids: str) -> State:
        gone = {i for i in ids if i in self.subjects}
        if not gone:
            return self
        dls = self.deadlines
        if dls is not None:
            rem = {(d, i) for i in gone if (d := _due(self.subjects[i])) is not None}
            dls = tuple(x for x in dls if x not in rem) if rem else dls
        kept = MappingProxyType({k: v for k, v in self.subjects.items() if k not in gone})
        return replace(self, subjects=kept, deadlines=dls)

    def of[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.subjects.values() if isinstance(s, cls))

    def live[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.of(cls) if s.open)

    def defect(self, signature: str) -> State:
        return replace(self, defects=MappingProxyType({**self.defects, signature: self.defects.get(signature, 0) + 1}))

    @cached_property
    def running_about(self) -> frozenset[str]:
        return frozenset(r.about for r in self.live(Run) if r.held is None and r.role != "judge")
