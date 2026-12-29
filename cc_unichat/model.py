from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Collection, ItemsView, Iterable, Iterator, Mapping, ValuesView
from dataclasses import dataclass, field, replace
from functools import reduce
from itertools import chain
from types import MappingProxyType
from typing import Any, Self

from . import doc

WEB = "web/"
LEAF, TOP = 32, 30
EMPTY: Mapping[Any, Any] = MappingProxyType({})
OPEN_REC, DONE_REC = ("question", "deviation", "edge", "chunk", "decision"), ("done", "ruled", "superseded", "closed")
RUN_TITLE_WORDS = 6
RULING_ID = re.compile(r"ruling-[0-9]+")
REF_KINDS = {"post_ref": "m", "page_about": "m", "closed_ref": "h"}

type Row = tuple[int, Any]
type Node = tuple[Node, ...] | Mapping[Any, Any]
type Bucket = frozenset[str] | Ordered[str, bool]
type Links = Ordered[tuple[str, str], Bucket]


def project_prefix(ctx: str) -> str:
    return f"{ctx.partition(':')[2].strip('/').rsplit('/', 1)[-1]}/"


def child_of(s: Subject) -> str | None:
    if isinstance(s, Post):
        return s.about if s.draft or s.done else None
    return s.parent if isinstance(s, Ask) else getattr(s, "ask", None)


def live_post(s: Subject | None) -> bool:
    return isinstance(s, Post) and bool(s.ref) and not (s.gone or s.draft or s.folded)


def title_edges(s: Subject, text: str | None) -> set[tuple[str, str]]:
    if not text:
        return set()
    d, bad = s.title_digest or "", not s.title or not doc.usable_title(s.title, text)
    stale = (
        bad
        or (s.open and isinstance(s, Ask | Task))
        or (isinstance(s, Ask) and s.title is not None and s.title.strip().lower() == text.strip().lower())
    )
    out = {("title_stale", d)} if stale else set()
    return out | {("title_bad", d)} if s.title and bad else out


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

    def edges(self) -> set[tuple[str, str]]:
        return {("child", p)} if self.open and (p := getattr(self, "ask", None)) is not None else set()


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
    paused: str | None = None
    stopped: str | None = None
    stopped_at: float | None = None
    cleanup_owner: str | None = None
    session: str | None = None
    driver: str | None = None

    def edges(self) -> set[tuple[str, str]]:
        out = {("lane", "")}
        if self.parent:
            out.add(("lane_parent", self.parent))
        if self.context and self.parent is None:
            out.add(("proj_lane", project_prefix(self.context)))
        return out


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
    stopped: str | None = None
    kinds: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    mail: str | None = None
    operator: str | None = None
    operator_session: str | None = None
    mail_cursor: int = 0

    def edges(self) -> set[tuple[str, str]]:
        out = title_edges(self, None if self.title_digest == doc.MANUAL else self.words or None)
        if self.parent:
            out.add(("ask_parent", self.parent))
        if self.lane is not None:
            out.add(("ask_lane", self.lane))
        if self.mail:
            out.add(("ask_mail_any", ""))
        if self.operator_session:
            out.add(("ask_op_sess", ""))
        if self.open:
            out |= {("source", self.source), *(("wait", i) for i in self.wait.until)}
            if self.parent is not None:
                out.add(("child", self.parent))
            if self.lane is not None:
                out.add(("lane_ask", self.lane))
            if self.about is not None:
                out.add(("ask_about", self.about))
            if self.mail:
                out.add(("ask_mail", ""))
        return out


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

    def edges(self) -> set[tuple[str, str]]:
        out = title_edges(self, self.brief or None)
        if self.needs.get("node") == "work":
            out.add(("work_ask", self.ask))
            if self.needs.get("teardown") and not self.needs.get("dropped"):
                out.add(("teardown_work", self.lane))
        if self.open:
            out |= {("ask", self.ask), ("child", self.ask), *(("wait", i) for i in self.wait.until)}
            out.update(("dep", d) for d in self.after if isinstance(d, str) and d)
        return out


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
    run: str | None = None
    request_id: str | None = None

    def edges(self) -> set[tuple[str, str]]:
        out = super().edges()
        if self.closed is not None:
            out.update(("closed_ref", t) for t, _ in doc.REF.findall(self.closed) if t != self.id)
        return out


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
        out: set[tuple[str, str]] = {("post_ret" if self.returned else "post_ok", self.about)}
        if self.open and (self.draft or self.done):
            out.add(("child", self.about))
        if self.done and self.ref:
            out.add(("reply", self.about))
        if self.ref or self.open:
            out.add(("post_live", self.about))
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
    read_at: Mapping[str, float] = field(default_factory=dict)
    wakes: frozenset[int] = frozenset()
    warned: bool = False
    released: bool | None = None
    usage: str | None = None
    driver: str | None = None

    def edges(self) -> set[tuple[str, str]]:
        titled = self.outcome == "ok" and len((self.result or "").split()) >= RUN_TITLE_WORDS
        out = title_edges(self, self.result if titled else None)
        out.add(("run_of", self.about))
        if self.open:
            if self.held is None:
                out.add(("live_run", ""))
            if self.role != "judge":
                out.add(("run_about", self.about))
            for aid in self.asks if self.role == "owner" else (self.about,) if self.role == "side" else ():
                out.add(("run_ask", aid))
        if self.finished is not None:
            out.add(("run_day", str(int(self.finished // 86400))))
            kept = self.driver == "pi" and self.outcome in ("ok", "failed") and self.released is not True
            if kept and self.host and self.workspace and self.session:
                out.add(("pi_kept", ""))
        if self.session:
            out.add(("run_session", self.session))
        return out


@dataclass(frozen=True, kw_only=True)
class Release(Subject):
    stream: str
    tries: int = 0
    release_after: float | None = None


@dataclass(frozen=True, kw_only=True)
class Undo(Subject):
    decision: str


@dataclass(frozen=True, kw_only=True)
class Hold(Subject):
    why: str

    def edges(self) -> set[tuple[str, str]]:
        return {("hold", "")} if self.open and self.wait.deadline is not None else set()


@dataclass(frozen=True, kw_only=True)
class Ruling(Subject):
    words: str
    scope: str
    at: float
    supersedes: str | None = None
    source: str = ""

    def edges(self) -> set[tuple[str, str]]:
        out = {("ruling_scope", self.scope)}
        if (s := self.supersedes) and s != self.id and RULING_ID.fullmatch(s):
            out.add(("ruling_sup", s))
        return out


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

    def edges(self) -> set[tuple[str, str]]:
        out: set[tuple[str, str]] = set()
        if self.commit and self.kind != "ruling" and "/" in self.id:
            out.add(("ctx_rec", f"{self.id.partition('/')[0]}/"))
        if self.kind == "deviation" and (self.open or self.status == "open"):
            if self.lane:
                out.add(("dev_lane", self.lane))
            if self.status == "open":
                out.update(("dev_cite", c) for c in self.cites)
        if self.kind not in OPEN_REC or self.status in DONE_REC:
            return out
        out.add(("open_rec", ""))
        if self.lane:
            out.add(("rec_lane", self.lane))
        if "/" in self.id:
            out.add(("rec_prefix", f"{self.id.partition('/')[0]}/"))
        return out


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
    if type(a) is tuple and type(b) is tuple:
        return (d for x, y in zip(a, b) if x is not y for d in differ(x, y))
    old, new = ({k: r for leaf in leaves(n) for k, r in leaf.items()} for n in (a, b))
    rows = ((k, old.get(k), new.get(k)) for k in old.keys() | new.keys())
    return ((k, o, n) for k, o, n in rows if not (o and n and o[1] is n[1]))


class Ordered[K, V](Mapping[K, V]):
    """An immutable mapping in insertion order whose set copies O(log n) small nodes, leaving the old map whole.

    Values are never None. `at` finds each key's (ordinal, value) by hash; `rows` files the values by ordinal in dict
    leaves, so iterating the map iterates those dicts.

    Example:
        >>> list(Ordered([("a", 1), ("b", 2)]).set("a", 3).set("b", None).items())
        [('a', 3)]
    """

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
        """Where key sits in this map's order: a larger ordinal iterates later."""
        return found(self.at, key)[0]

    def set(self, key: K, value: V | None) -> Self:
        """This map with key set to value, kept in its place if present and last if new, or without key for None."""
        if ((old := found(self.at, key)) and old[1]) is value:
            return self
        n = self.end if old is None else old[0]
        at = placed(self.at, key, None if value is None else (n, value), hash(key), hash)
        new = object.__new__(type(self))
        new.at, new.rows = at, placed(self.rows, key, value, n, lambda k: found(at, k)[0])
        new.size, new.end = self.size + (old is None) - (value is None), self.end + (old is None)
        return new

    def changed(self, before: Ordered[K, V]) -> list[K]:
        """Keys whose values differ from before's: this map's in its order, then the ones only before holds."""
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
    if s is None:
        return set()
    fn = getattr(s, "edges", None)
    out = s.edges(refs=refs) if isinstance(s, Post) else fn() if fn is not None else set()
    if refs and isinstance(s, Decision) and s.open:
        out.update(("dec_cite", t) for t in doc.doc_cited(s.doc))
    if a := getattr(s, "ask", None):
        out.add(("of_ask", a))
    if getattr(s, "open", False) and not isinstance(s, Task | Run) and (ln := getattr(s, "lane", None)):
        out.add(("lane_open", ln))
    return out


def post_chain(subjects: Mapping[str, Subject], post: Post) -> set[tuple[str, str]]:
    s = subjects.get(post.about)
    out = {("post_told", k) for k in (post.about, getattr(s, "ask", None), getattr(s, "parent", None)) if k}
    if post.returned:
        return out
    cur, seen = getattr(s, "ask", None) or post.about, set()
    while cur and cur not in seen:
        seen.add(cur)
        out.add(("heard", cur))
        cur = a.parent if isinstance(a := subjects.get(cur), Ask) else None
    return out


def ok_owner(s: Subject | None) -> bool:
    return isinstance(s, Run) and s.role == "owner" and s.outcome == "ok"


def owner_of(subjects: Mapping[str, Subject], links: Links, lane: str | None) -> Run | None:
    return subjects[next(iter(ids))] if lane and (ids := links.get(("owner_last", lane))) else None


def unseen_ask(subjects: Mapping[str, Subject], owners: Links | dict[str, Run], r: Subject | None) -> str | None:
    if not (isinstance(r, Run) and r.role != "judge" and r.finished is not None):
        return None
    if not (isinstance(t := subjects.get(r.about), Task) and t.outcome != "stopped"):
        return None
    if not (isinstance(a := subjects.get(t.ask), Ask) and a.open):
        return None
    last = (owners.get(a.lane) if type(owners) is dict else owner_of(subjects, owners, a.lane)) if a.lane else None
    return a.id if last is None or r.finished > (last.started or 0.0) else None


def unseen_edge(subjects: Mapping[str, Subject], links: Links, r: Subject | None) -> set[tuple[str, str]]:
    return {("unseen_run", aid)} if (aid := unseen_ask(subjects, links, r)) else set()


def ask_unseen(subjects: Mapping[str, Subject], links: Links, aid: str) -> Bucket | None:
    last = owner_of(subjects, links, subjects[aid].lane)
    after = (last.started or 0.0) if last else 0.0
    ids = {
        rid
        for tid in links.get(("of_ask", aid), ())
        if isinstance(t := subjects.get(tid), Task) and t.outcome != "stopped"
        for rid in links.get(("run_of", tid), ())
        if (r := subjects[rid]).role != "judge" and r.finished is not None and (last is None or r.finished > after)
    }
    return packed(ids) if ids else None


def sync_owner(old: Subjects, new: Ordered[str, Subject], links: Links, lane: str, id: str, s: Subject | None) -> Links:
    prev = owner_of(old, old.links, lane)
    pid, nid = (prev.id if prev else None), None
    if ok_owner(s) and s.about == lane and prev is not None and pid != id:
        nid = id if (s.finished or 0.0, -new.ordinal(id)) > (prev.finished or 0.0, -new.ordinal(pid)) else pid
    elif ok_owner(s) and s.about == lane and (prev is None or (s.finished or 0.0) >= (prev.finished or 0.0)):
        nid = id
    elif pid == id:
        runs = (r for rid in links.get(("run_of", lane), ()) if ok_owner(r := new[rid]))
        win = max(runs, key=lambda r: (r.finished or 0.0, -new.ordinal(r.id)), default=None)
        nid = win.id if win else None
    else:
        nid = pid
    if nid != pid:
        links = links.set(("owner_last", lane), frozenset((nid,)) if nid else None)
    cur = new[nid] if nid else None
    p_at = (prev is not None, (prev.started or 0.0) if prev else 0.0)
    c_at = (cur is not None, (cur.started or 0.0) if cur else 0.0)
    if p_at == c_at:
        return links
    fwd = cur is not None and (prev is None or c_at[1] >= p_at[1])
    for aid in links.get(("lane_ask", lane), ()):
        if not fwd:
            links = links.set(("unseen_run", aid), ask_unseen(new, links, aid))
        elif ids := links.get(("unseen_run", aid)):
            kept = {rid for rid in ids if new[rid].finished > c_at[1]}
            links = links.set(("unseen_run", aid), packed(kept) if kept else None)
    return links


def ask_cross(subjects: Mapping[str, Subject], ask: Ask) -> set[tuple[str, str]]:
    if ask.lane and ask.parent and isinstance(up := subjects.get(ask.parent), Ask) and up.lane and up.lane != ask.lane:
        return {("lane_down_ask", up.lane), ("lane_up_ask", ask.lane)}
    return set()


def ruling_global(subjects: Mapping[str, Subject], r: Ruling) -> set[tuple[str, str]]:
    return {("ruling_global", "")} if r.scope not in subjects else set()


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


def patch(
    links: Links, digests: frozenset[str], id: str, was: set[tuple[str, str]], now: set[tuple[str, str]]
) -> tuple[Links, frozenset[str]]:
    for e in was - now:
        bucket = drop_id(links[e], id)
        links = links.set(e, bucket)
        if bucket is None and e[0] == "title_stale":
            digests = digests - {e[1]}
    for e in now - was:
        prev = links.get(e)
        links = links.set(e, add_id(prev, id))
        if prev is None and e[0] == "title_stale":
            digests = digests | {e[1]}
    return links, digests


def tied(
    links: Links, digests: frozenset[str], id: str, old: Subject | None, new: Subject | None
) -> tuple[Links, frozenset[str]]:
    same_post = live_post(old) and live_post(new) and old.doc is new.doc
    same_dec = isinstance(old, Decision) and isinstance(new, Decision) and old.open and new.open and old.doc is new.doc
    refs = not (same_post or same_dec)
    return patch(links, digests, id, edges_of(old, refs=refs), edges_of(new, refs=refs))


class Subjects(Ordered[str, Subject]):
    """The subjects by id, with working subjects and per-snapshot links kept current beside them on each set."""

    __slots__ = ("active", "links", "digests")

    def __init__(self, subjects: Mapping[str, Subject] = EMPTY) -> None:
        super().__init__(pairs := [*subjects.items()])
        ties: defaultdict[tuple[str, str], set[str]] = defaultdict(set)
        owners: dict[str, Run] = {}
        for id, s in pairs:
            for e in edges_of(s):
                ties[e].add(id)
            if isinstance(s, Post):
                for e in post_chain(self, s):
                    ties[e].add(id)
            elif isinstance(s, Ask):
                for e in ask_cross(self, s):
                    ties[e].add(id)
            elif isinstance(s, Ruling):
                for e in ruling_global(self, s):
                    ties[e].add(id)
            elif ok_owner(s):
                if (prev := owners.get(s.about)) is None or (s.finished or 0.0) > (prev.finished or 0.0):
                    owners[s.about] = s
        for lane, r in owners.items():
            ties[("owner_last", lane)].add(r.id)
        for id, s in pairs:
            if aid := unseen_ask(subjects, owners, s):
                ties[("unseen_run", aid)].add(id)
        self.active = Ordered((id, s) for id, s in pairs if s.working)
        self.links = Ordered((e, packed(ids)) for e, ids in ties.items())
        self.digests = frozenset(k[1] for k in ties if k[0] == "title_stale")

    def set(self, id: str, s: Subject | None) -> Subjects:
        if (old := self.get(id)) is s:
            return self
        new = super().set(id, s)
        links, digests = tied(self.links, self.digests, id, old, s)
        if isinstance(old, Post) or isinstance(s, Post):
            same_heard = (
                isinstance(old, Post)
                and isinstance(s, Post)
                and bool(old.returned) == bool(s.returned)
                and old.about == s.about
            )
            if not same_heard:
                was_h = post_chain(self, old) if isinstance(old, Post) else set()
                now_h = post_chain(new, s) if isinstance(s, Post) else set()
                links, digests = patch(links, digests, id, was_h, now_h)
        if isinstance(old, Ask) or isinstance(s, Ask):
            if not (isinstance(old, Ask) and isinstance(s, Ask) and old.lane == s.lane and old.parent == s.parent):
                was_x = ask_cross(self, old) if isinstance(old, Ask) else set()
                now_x = ask_cross(new, s) if isinstance(s, Ask) else set()
                links, digests = patch(links, digests, id, was_x, now_x)
        if (old.lane or None if isinstance(old, Ask) else None) != (s.lane or None if isinstance(s, Ask) else None):
            for cid in self.links.get(("ask_parent", id), ()):
                if cid != id and isinstance(child := new.get(cid), Ask):
                    links, digests = patch(links, digests, cid, ask_cross(self, child), ask_cross(new, child))
        if isinstance(old, Ruling) or isinstance(s, Ruling):
            if not (isinstance(old, Ruling) and isinstance(s, Ruling) and old.scope == s.scope):
                was_r = ruling_global(self, old) if isinstance(old, Ruling) else set()
                now_r = ruling_global(new, s) if isinstance(s, Ruling) else set()
                links, digests = patch(links, digests, id, was_r, now_r)
        if (old is None) != (s is None):
            for rid in self.links.get(("ruling_scope", id), ()):
                if rid != id and isinstance(r := new.get(rid), Ruling):
                    links, digests = patch(links, digests, rid, ruling_global(self, r), ruling_global(new, r))
        if isinstance(old, Run) or isinstance(s, Run):
            ofin = isinstance(old, Run) and old.role != "judge" and old.finished is not None
            nfin = isinstance(s, Run) and s.role != "judge" and s.finished is not None
            if (ofin or nfin) and not (ofin and nfin and old.about == s.about and old.finished == s.finished):
                was_u = unseen_edge(self, self.links, old) if ofin else set()
                now_u = unseen_edge(new, self.links, s) if nfin else set()
                links, digests = patch(links, digests, id, was_u, now_u)
            oown, nown = (old.about if ok_owner(old) else None), (s.about if ok_owner(s) else None)
            if (oown or nown) and not (oown == nown and old.finished == s.finished and old.started == s.started):
                for ln in dict.fromkeys(x for x in (oown, nown) if x):
                    links = sync_owner(self, new, links, ln, id, s)
        old_tk = old.ask if isinstance(old, Task) and old.outcome != "stopped" else None
        new_tk = s.ask if isinstance(s, Task) and s.outcome != "stopped" else None
        if old_tk != new_tk:
            for rid in links.get(("run_of", id), ()):
                if isinstance(r := new.get(rid), Run) and r.role != "judge" and r.finished is not None:
                    links, digests = patch(
                        links, digests, rid, unseen_edge(self, self.links, r), unseen_edge(new, links, r)
                    )
        old_ak = (True, old.lane) if isinstance(old, Ask) and old.open else None
        new_ak = (True, s.lane) if isinstance(s, Ask) and s.open else None
        if old_ak != new_ak:
            links = links.set(("unseen_run", id), ask_unseen(new, links, id) if new_ak else None)
        relink: set[str] = set()
        if any(getattr(old, k, None) != getattr(s, k, None) for k in ("ask", "parent")):
            relink.update(self.links.get(("post_ok", id), ()), self.links.get(("post_ret", id), ()))
        if (old.parent if isinstance(old, Ask) else None) != (s.parent if isinstance(s, Ask) else None):
            relink.update(self.links.get(("heard", id), ()))
        for pid in relink:
            if isinstance(post := new.get(pid), Post):
                links, digests = patch(links, digests, pid, post_chain(self, post), post_chain(new, post))
        new.active, new.links, new.digests = self.active.set(id, s if s and s.working else None), links, digests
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

    @property
    def active(self) -> Mapping[str, Subject]:
        """The working subjects, kept current by each put and drop so a scheduling pass never reads history."""
        return self.subjects.active

    @property
    def opened(self) -> Mapping[str, Subject]:
        return {k: s for k, s in self.active.items() if s.open}

    def put(self, *subjects: Subject) -> State:
        return replace(self, subjects=reduce(lambda sub, s: sub.set(s.id, s), subjects, self.subjects))

    def drop(self, *ids: str) -> State:
        return replace(self, subjects=reduce(lambda sub, id: sub.set(id, None), ids, self.subjects))

    def changed(self, before: State) -> list[str]:
        """Ids whose subjects differ from before's: this state's in its order, then the ones it dropped."""
        return self.subjects.changed(before.subjects)

    def linked(self, link: str, id: str) -> Collection[str]:
        """Ids tied to id by link in this snapshot."""
        return self.subjects.links.get((link, id), frozenset())

    def of[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.subjects.values() if isinstance(s, cls))

    def working[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.active.values() if isinstance(s, cls))

    def live[S: Subject](self, cls: type[S]) -> Iterator[S]:
        return (s for s in self.working(cls) if s.open)

    def defect(self, signature: str) -> State:
        return replace(self, defects=MappingProxyType({**self.defects, signature: self.defects.get(signature, 0) + 1}))
