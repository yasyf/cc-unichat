from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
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

    @property
    def working(self) -> bool:
        return self.open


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
    session: str | None = None
    driver: str | None = None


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
    mail: str | None = None
    operator: str | None = None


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
    model: str | None = None
    outcome: str | None = None
    why: str | None = None
    advances: str = ""
    pick: str = ""
    after: tuple[str, ...] = ()
    priority: int = 0

    @property
    def working(self) -> bool:
        return self.open or "pending" in self.needs


@dataclass(frozen=True, kw_only=True)
class Decision(Subject):
    ask: str | None
    lane: str
    doc: Mapping[str, Any]
    answer: str | None = None
    answered_at: float | None = None
    answer_seq: int | None = None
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
    driver: str | None = None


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


@dataclass(frozen=True)
class State:
    subjects: Mapping[str, Subject] = MappingProxyType({})
    seq: int = 0
    defects: Mapping[str, int] = MappingProxyType({})
    # (seq, base, ids, subjects): this event's puts and drops changed only ids since base, so a save skips the rest.
    trail: tuple[int, Mapping[str, Subject], Mapping[str, None], Mapping[str, Subject]] | None = field(
        default=None, compare=False, repr=False
    )
    index: dict[str, Subject] | None = field(default=None, compare=False, repr=False)

    def __getitem__(self, id: str) -> Any:
        return self.subjects[id]

    @property
    def active(self) -> Mapping[str, Subject]:
        """The working subjects, kept current by each put and drop so a scheduling pass never reads history."""
        if (idx := self.index) is None:
            idx = {k: s for k, s in self.subjects.items() if s.working}
            object.__setattr__(self, "index", idx)
        return idx

    @property
    def opened(self) -> Mapping[str, Subject]:
        return {k: s for k, s in self.active.items() if s.open}

    def put(self, *subjects: Subject) -> State:
        new, act = {s.id: s for s in subjects}, dict(self.active)
        for s in subjects:
            if s.working:
                act[s.id] = s
            else:
                act.pop(s.id, None)
        return self.moved(MappingProxyType({**self.subjects, **new}), new, act)

    def drop(self, *ids: str) -> State:
        kept = MappingProxyType({k: v for k, v in self.subjects.items() if k not in ids})
        return self.moved(kept, ids, {k: v for k, v in self.active.items() if k not in ids})

    def moved(self, subjects: Mapping[str, Subject], ids: Iterable[str], index: dict[str, Subject]) -> State:
        seq, base, seen, at = self.trail or (self.seq, self.subjects, {}, self.subjects)
        if seq != self.seq or at is not self.subjects:
            base, seen = self.subjects, {}
        seen = dict(seen)
        for id in ids:
            if id not in self.subjects:
                seen.pop(id, None)
            seen[id] = None
        return replace(self, subjects=subjects, trail=(self.seq, base, seen, subjects), index=index)

    def changed(self, before: State) -> Mapping[str, None] | None:
        """Ids whose subjects may differ from before's, or None when puts and drops did not lead here from it."""
        t = self.trail
        return t[2] if t is not None and t[1] is before.subjects and t[3] is self.subjects else None

    def of[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.subjects.values() if isinstance(s, cls))

    def working[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.active.values() if isinstance(s, cls))

    def live[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.working(cls) if s.open)

    def defect(self, signature: str) -> State:
        return replace(self, defects=MappingProxyType({**self.defects, signature: self.defects.get(signature, 0) + 1}))

    @cached_property
    def running_about(self) -> frozenset[str]:
        return frozenset(r.about for r in self.live(Run) if r.held is None and r.role != "judge")
