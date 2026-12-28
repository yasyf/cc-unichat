from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection, ItemsView, Iterable, Iterator, Mapping, ValuesView
from dataclasses import dataclass, field, replace
from functools import cached_property, reduce
from itertools import chain
from types import MappingProxyType
from typing import Any, Self

from . import doc

WEB = "web/"
LEAF, TOP = 32, 30
EMPTY: Mapping[Any, Any] = MappingProxyType({})
REF_KINDS = {"post_ref": "m", "page_about": "m", "closed_ref": "h"}

type Row = tuple[int, Any]
type Node = tuple[Node, ...] | Mapping[Any, Any]
type Bucket = frozenset[str] | Ordered[str, bool]
type Links = Ordered[tuple[str, str], Bucket]


def live_post(s: Subject | None) -> bool:
    return isinstance(s, Post) and bool(s.ref) and not (s.gone or s.draft or s.folded)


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

    def edges(self) -> set[tuple[str, str]]:
        if self.closed is None:
            return set()
        return {("closed_ref", t) for t, _ in doc.REF.findall(self.closed) if t != self.id}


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

    def edges(self, *, refs: bool = True) -> set[tuple[str, str]]:
        out: set[tuple[str, str]] = set()
        if self.folded and self.cover and not self.gone:
            out.add(("cover", self.cover))
        if self.ref and not (self.gone or self.draft):
            out.add(("post_about", self.about))
        if refs and live_post(self):
            out.update(("post_ref", t) for t in doc.doc_refs(self.doc) if not t.startswith("https://"))
        return out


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


def found(node: Node, key: object) -> Row | None:
    h, shift = hash(key), TOP
    while type(node) is tuple:
        node, shift = node[h >> shift & 31], shift - 5
    return node.get(key)


def placed(node: Node, key: Any, value: Any, h: int, bits: Callable[[Any], int], shift: int = TOP) -> Node:
    if type(node) is tuple:
        i = h >> shift & 31
        node = (*node[:i], placed(node[i], key, value, h, bits, shift - 5), *node[i + 1 :])
        return node if any(node) else EMPTY
    return split({k: v for k, v in node.items() if k != key} if value is None else {**node, key: value}, shift, bits)


def split(leaf: dict[Any, Any], shift: int, bits: Callable[[Any], int]) -> Node:
    if len(leaf) <= LEAF or shift < 0:
        return leaf
    kids: list[dict[Any, Any]] = [{} for _ in range(32)]
    for key, value in leaf.items():
        kids[bits(key) >> shift & 31][key] = value
    return tuple(split(kid, shift - 5, bits) for kid in kids)


def leaves(node: Node) -> Iterable[Mapping[Any, Any]]:
    return (leaf for kid in node if kid for leaf in leaves(kid)) if type(node) is tuple else (node,)


def differ(a: Node, b: Node) -> Iterable[tuple[Any, Row | None, Row | None]]:
    if a is b:
        return ()
    if type(a) is tuple and type(b) is tuple:
        return (d for x, y in zip(a, b) if x is not y for d in differ(x, y))
    old, new = ({k: r for leaf in leaves(n) for k, r in leaf.items()} for n in (a, b))
    rows = ((k, old.get(k), new.get(k)) for k in old.keys() | new.keys())
    return ((k, o, n) for k, o, n in rows if not (o and n and o[1] is n[1]))


class Ordered[K, V](Mapping[K, V]):
    __slots__ = ("at", "rows", "size", "end")

    def __init__(self, pairs: Iterable[tuple[K, V]] = ()) -> None:
        values = dict(pairs)
        where = {k: n for n, k in enumerate(values)}
        self.at = split({k: (where[k], v) for k, v in values.items()}, TOP, hash)
        self.rows, self.size, self.end = split(values, TOP, where.__getitem__), len(values), len(values)

    def __getitem__(self, key: K) -> V:
        if (row := found(self.at, key)) is None:
            raise KeyError(key)
        return row[1]

    def __contains__(self, key: object) -> bool:
        return found(self.at, key) is not None

    def __iter__(self) -> Iterator[K]:
        return chain.from_iterable(leaves(self.rows))

    def __len__(self) -> int:
        return self.size

    def get(self, key: K, default: Any = None) -> Any:
        return default if (row := found(self.at, key)) is None else row[1]

    def values(self) -> ValuesView[V]:
        return Values(self)

    def items(self) -> ItemsView[K, V]:
        return Items(self)

    def ordinal(self, key: K) -> int:
        return found(self.at, key)[0]

    def set(self, key: K, value: V | None) -> Self:
        if ((old := found(self.at, key)) and old[1]) is value:
            return self
        n = self.end if old is None else old[0]
        at = placed(self.at, key, None if value is None else (n, value), hash(key), hash)
        new = object.__new__(type(self))
        new.at, new.rows = at, placed(self.rows, key, value, n, lambda k: found(at, k)[0])
        new.size, new.end = self.size + (old is None) - (value is None), self.end + (old is None)
        return new

    def changed(self, before: Ordered[K, V]) -> list[K]:
        pairs = list(differ(before.at, self.at))
        now, gone = sorted((n[0], k) for k, _, n in pairs if n), sorted((o[0], k) for k, o, n in pairs if not n)
        return [k for _, k in (*now, *gone)]


class Values(ValuesView[Any]):
    def __iter__(self) -> Iterator[Any]:
        return chain.from_iterable(leaf.values() for leaf in leaves(self._mapping.rows))


class Items(ItemsView[Any, Any]):
    def __iter__(self) -> Iterator[tuple[Any, Any]]:
        return chain.from_iterable(leaf.items() for leaf in leaves(self._mapping.rows))


def edges_of(s: Subject | None, *, refs: bool = True) -> set[tuple[str, str]]:
    if isinstance(s, Post):
        return s.edges(refs=refs)
    return fn() if (fn := getattr(s, "edges", None)) is not None else set()


def ref_targets(s: Subject | None) -> set[tuple[str, str]]:
    if s is None:
        return set()
    skip = s.about if isinstance(s, Post) else None
    return {(k, t) for e, t in edges_of(s) if (k := REF_KINDS.get(e)) and t != skip and not t.startswith("https://")}


def ref_changes(before: State, after: State) -> tuple[set[str], set[str]]:
    if before.subjects is after.subjects:
        return set(), set()
    was, subs, moved, hits = before.subjects, after.subjects, set(), set()
    for i in after.changed(before):
        if (s := subs.get(i)) is None:
            continue
        b = was.get(i)
        if isinstance(s, Decision) and isinstance(b, Decision):
            if b.open != s.open:
                moved.add(i)
            if s.closed is not None and b.closed != s.closed:
                hits.add(i)
        elif isinstance(s, Post) and s.ref and not (s.gone or s.folded):
            if not isinstance(b, Post) or not b.ref or b.folded:
                hits.update((s.id, s.about))
    return moved, hits


def packed(ids: set[str]) -> Bucket:
    return Ordered((x, True) for x in ids) if len(ids) > LEAF else frozenset(ids)


def add_id(bucket: Bucket | None, id: str) -> Bucket:
    if bucket is None:
        return frozenset((id,))
    if type(bucket) is frozenset:
        out = bucket | {id}
        return Ordered((x, True) for x in out) if len(out) > LEAF else out
    return bucket.set(id, True)


def drop_id(bucket: Bucket, id: str) -> Bucket | None:
    if type(bucket) is frozenset:
        return (bucket - {id}) or None
    out = bucket.set(id, None)
    return (frozenset(out) if len(out) <= LEAF else out) if out else None


def patch(links: Links, id: str, was: set[tuple[str, str]], now: set[tuple[str, str]]) -> Links:
    for e in was - now:
        links = links.set(e, drop_id(links[e], id))
    for e in now - was:
        links = links.set(e, add_id(links.get(e), id))
    return links


class Subjects(Ordered[str, Subject]):
    __slots__ = ("links",)

    def __init__(self, subjects: Mapping[str, Subject] = EMPTY) -> None:
        super().__init__(pairs := [*subjects.items()])
        ties: defaultdict[tuple[str, str], set[str]] = defaultdict(set)
        for id, s in pairs:
            for e in edges_of(s):
                ties[e].add(id)
        self.links = Ordered((e, packed(ids)) for e, ids in ties.items())

    def set(self, id: str, s: Subject | None) -> Subjects:
        if (old := self.get(id)) is s:
            return self
        new = super().set(id, s)
        same_doc = live_post(old) and live_post(s) and old.doc is s.doc
        new.links = patch(self.links, id, edges_of(old, refs=not same_doc), edges_of(s, refs=not same_doc))
        return new


@dataclass(frozen=True)
class State:
    subjects: Subjects = field(default_factory=Subjects)
    seq: int = 0
    defects: Mapping[str, int] = MappingProxyType({})

    def __post_init__(self) -> None:
        if type(self.subjects) is not Subjects:
            object.__setattr__(self, "subjects", Subjects(self.subjects))

    def __getitem__(self, id: str) -> Any:
        return self.subjects[id]

    def put(self, *subjects: Subject) -> State:
        return replace(self, subjects=reduce(lambda sub, s: sub.set(s.id, s), subjects, self.subjects))

    def drop(self, *ids: str) -> State:
        return replace(self, subjects=reduce(lambda sub, id: sub.set(id, None), ids, self.subjects))

    def changed(self, before: State) -> list[str]:
        return self.subjects.changed(before.subjects)

    def linked(self, link: str, id: str) -> Collection[str]:
        return self.subjects.links.get((link, id), frozenset())

    def of[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.subjects.values() if isinstance(s, cls))

    def live[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.of(cls) if s.open)

    def defect(self, signature: str) -> State:
        return replace(self, defects=MappingProxyType({**self.defects, signature: self.defects.get(signature, 0) + 1}))

    @cached_property
    def running_about(self) -> frozenset[str]:
        return frozenset(r.about for r in self.live(Run) if r.held is None and r.role != "judge")
