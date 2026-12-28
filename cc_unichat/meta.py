from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace

from .changes import Change, spawned
from .effects import Outcome, executor, wait
from .hosts import META, seq
from .model import OWNER, Ask, Effect, Event, Lane, State, Subject, Task, Wait, dashboard
from .reduce import AFTER, HANDLERS, JUDGE_LEASE, WAKE, Result, child_of, deliver, drive_of, mail, on, schedule, settle

BLOCKING, REPORTED, BUS_DOWN, RETELL, TALLY_CAP, tell_wait = "ask.", "reported: ", 75, 30.0, 8, wait


@dataclass(frozen=True, kw_only=True)
class Defect(Subject):
    signatures: tuple[str, ...]
    tasked: int = 0
    ask: str | None = None


@dataclass
class Tally:
    defects: Mapping[str, int]
    kept: dict[str, int] = field(default_factory=dict)
    strays: set[str] = field(default_factory=set)
    clusters: dict[str, str] = field(default_factory=dict)
    by_sig: dict[str, tuple[str, ...]] = field(default_factory=dict)
    by_ask: dict[str, tuple[str, ...]] = field(default_factory=dict)
    closed_ask: set[str] = field(default_factory=set)
    ready: dict[str, None] = field(default_factory=dict)
    untracked: dict[str, None] = field(default_factory=dict)
    ask_root: dict[str, str] = field(default_factory=dict)
    ask_tree: dict[str, tuple[str, ...]] = field(default_factory=dict)
    merged: dict[str, tuple[str, ...]] = field(default_factory=dict)

    def copy(self) -> Tally:
        return Tally(
            self.defects, dict(self.kept), set(self.strays), dict(self.clusters), dict(self.by_sig), dict(self.by_ask),
            set(self.closed_ask), dict(self.ready), dict(self.untracked), dict(self.ask_root), dict(self.ask_tree),
            dict(self.merged),
        )


TALLIES: dict[int, tuple[Mapping[str, Subject], Tally]] = {}


def kept_of(defect: Defect) -> set[str]:
    return {s for i, s in enumerate(defect.signatures) if not i or s.startswith(REPORTED)}


def can_earn(defects: Mapping[str, int], defect: Defect) -> bool:
    need = 1 if any(s.startswith(BLOCKING) for s in defect.signatures) else 2
    return defect.ask is None and sum(defects.get(s, 0) for s in defect.signatures) - defect.tasked >= need


def add_link(table: dict[str, tuple[str, ...]], key: str, value: str) -> None:
    if value not in (cur := table.get(key, ())):
        table[key] = (*cur, value)


def drop_link(table: dict[str, tuple[str, ...]], key: str, value: str) -> None:
    if cur := tuple(v for v in table.get(key, ()) if v != value):
        table[key] = cur
    else:
        table.pop(key, None)


def drop_defect(tally: Tally, defect: Defect) -> None:
    if not defect.signatures:
        return
    for s in kept_of(defect):
        if (n := tally.kept.get(s, 0) - 1) > 0:
            tally.kept[s] = n
        elif tally.kept.pop(s, None) is not None and s in tally.defects:
            tally.untracked[s] = None
    tally.strays.discard(defect.id)
    if tally.clusters.pop(defect.id, None) is not None:
        for s in dict.fromkeys(defect.signatures):
            drop_link(tally.by_sig, s, defect.id)
        if defect.ask:
            drop_link(tally.by_ask, defect.ask, defect.id)
        tally.closed_ask.discard(defect.id)
        tally.ready.pop(defect.id, None)


def add_defect(tally: Tally, subjects: Mapping[str, Subject], defect: Defect) -> None:
    if not defect.signatures:
        return
    for s in kept_of(defect):
        tally.kept[s] = tally.kept.get(s, 0) + 1
        tally.untracked.pop(s, None)
    if any(i and not s.startswith(REPORTED) for i, s in enumerate(defect.signatures)):
        tally.strays.add(defect.id)
    if defect.open:
        return
    tally.clusters[defect.id] = defect.signatures[0]
    for s in dict.fromkeys(defect.signatures):
        add_link(tally.by_sig, s, defect.id)
    if defect.ask:
        add_link(tally.by_ask, defect.ask, defect.id)
        if (ask := subjects.get(defect.ask)) is not None and not ask.open:
            tally.closed_ask.add(defect.id)
    if can_earn(tally.defects, defect):
        tally.ready[defect.id] = None


def seed_trees(tally: Tally, subjects: Mapping[str, Subject], roots: Iterable[str]) -> None:
    if not (want := [r for r in roots if r not in tally.ask_tree]):
        return
    kids: dict[str, list[str]] = {}
    merged: dict[str, list[str]] = {}
    for s in subjects.values():
        if isinstance(s, Ask) and s.parent:
            kids.setdefault(s.parent, []).append(s.id)
        elif isinstance(s, Change) and s.status == "merged" and s.ask:
            merged.setdefault(s.ask, []).append(s.id)
    for root in want:
        tree, stack = [], [root]
        while stack:
            if (aid := stack.pop()) not in tally.ask_root:
                tally.ask_root[aid] = root
                tree.append(aid)
                stack.extend(kids.get(aid, ()))
        tally.ask_tree[root] = tuple(tree)
        if found := tuple(cid for aid in tree for cid in merged.get(aid, ())):
            tally.merged[root] = found


def sync_defects(
    tally: Tally, subjects: Mapping[str, Subject], defects: Mapping[str, int], *, copied: bool = False
) -> Tally:
    if defects is tally.defects:
        return tally
    tally = tally if copied else tally.copy()
    old, tally.defects = tally.defects, defects
    for s in [*(s for s, n in defects.items() if old.get(s) != n), *(s for s in old if s not in defects)]:
        if s in defects and s not in tally.kept:
            tally.untracked[s] = None
        else:
            tally.untracked.pop(s, None)
        for did in tally.by_sig.get(s, ()):
            if isinstance(d := subjects.get(did), Defect) and can_earn(defects, d):
                tally.ready[did] = None
            else:
                tally.ready.pop(did, None)
    return tally


def build(state: State) -> Tally:
    tally = Tally(state.defects, untracked=dict.fromkeys(state.defects))
    for d in state.of(Defect):
        add_defect(tally, state.subjects, d)
    if tally.by_ask:
        seed_trees(tally, state.subjects, tally.by_ask)
    return tally


def relevant(tally: Tally, id: str, old: Subject | None, new: Subject | None) -> bool:
    if isinstance(old, Defect) or isinstance(new, Defect) or id in tally.by_ask:
        return True
    if not tally.ask_root:
        return False
    return any(
        (isinstance(s, Ask) and (s.id in tally.ask_root or (s.parent is not None and s.parent in tally.ask_root)))
        or (isinstance(s, Change) and s.status == "merged" and s.ask is not None and s.ask in tally.ask_root)
        for s in (old, new)
    )


def advance(base: Tally, old_subjects: Mapping[str, Subject], state: State, ids: Iterable[str]) -> Tally:
    subjects = state.subjects
    pairs = [(i, o, n) for i in ids if (o := old_subjects.get(i)) is not (n := subjects.get(i))]
    if not any(relevant(base, i, o, n) for i, o, n in pairs):
        return sync_defects(base, subjects, state.defects)
    tally = base.copy()
    for _, old, new in pairs:
        if isinstance(old, Defect):
            drop_defect(tally, old)
        if isinstance(new, Defect):
            add_defect(tally, subjects, new)
    for root in [r for r in tally.ask_tree if r not in tally.by_ask]:
        for aid in tally.ask_tree.pop(root):
            tally.ask_root.pop(aid, None)
        tally.merged.pop(root, None)
    stale = [r for r in tally.by_ask if r not in tally.ask_tree and r in old_subjects]
    for r in tally.by_ask:
        if r not in tally.ask_tree and r not in old_subjects:
            tally.ask_tree[r], tally.ask_root[r] = (r,), r
    if stale:
        seed_trees(tally, subjects, stale)
    if tally.ask_root:
        asks = [(a.id, a.parent) for _, _, a in pairs if isinstance(a, Ask) and a.parent]
        while moved := [(aid, p) for aid, p in asks if aid not in tally.ask_root and p in tally.ask_root]:
            for aid, p in moved:
                tally.ask_root[aid] = (root := tally.ask_root[p])
                add_link(tally.ask_tree, root, aid)
        for _, old, new in pairs:
            if isinstance(old, Change) and old.status == "merged" and old.ask and old.ask in tally.ask_root:
                drop_link(tally.merged, tally.ask_root[old.ask], old.id)
            if isinstance(new, Change) and new.status == "merged" and new.ask and new.ask in tally.ask_root:
                add_link(tally.merged, tally.ask_root[new.ask], new.id)
    for id, _, new in pairs:
        for did in tally.by_ask.get(id, ()):
            tally.closed_ask.add(did) if new is not None and not new.open else tally.closed_ask.discard(did)
    return sync_defects(tally, subjects, state.defects, copied=True)


def remember(subjects: Mapping[str, Subject], tally: Tally) -> Tally:
    key = id(subjects)
    TALLIES.pop(key, None)
    TALLIES[key] = (subjects, tally)
    while len(TALLIES) > TALLY_CAP:
        TALLIES.pop(next(iter(TALLIES)))
    return tally


def tally_of(state: State) -> Tally:
    subjects = state.subjects
    if (hit := TALLIES.get(id(subjects))) is not None and hit[0] is subjects:
        return remember(subjects, sync_defects(hit[1], subjects, state.defects))
    if (t := state.trail) is not None and t[3] is subjects:
        if (base := TALLIES.get(id(t[1]))) is not None and base[0] is t[1]:
            remember(t[1], base[1])
            return remember(subjects, advance(base[1], t[1], state, t[2]))
    return remember(subjects, build(state))


def put_defects(state: State, tally: Tally, *defects: Defect) -> tuple[State, Tally]:
    if not defects:
        return state, tally
    nxt = state.put(*defects)
    return nxt, advance(tally, state.subjects, nxt, (d.id for d in defects))


def clusters(state: State) -> list[Defect]:
    return [state[did] for did in tally_of(state).clusters]


def count(state: State, defect: Defect) -> int:
    return sum(state.defects.get(signature, 0) for signature in defect.signatures)


def detach(state: State, event: Event, defect: Defect, pre: int, origin: int = 0) -> Result:
    if count(state, defect) <= pre or not (isinstance(ask := state.subjects.get(defect.ask or ""), Ask) and ask.open):
        return state, []
    if ask.front is not None:
        return state, []
    tally = tally_of(state)
    asks = tally.ask_tree.get(ask.id, (ask.id,))
    if any(s.open and child_of(s) in asks for s in state.active.values()) or not tally.merged.get(ask.id):
        return state, []
    state = state.put(detached := replace(defect, ask=None, tasked=pre))
    if earns(state, detached) or not (origin or event.kind == "problem") or ask.lane not in state.subjects:
        return state, []
    if origin and origin != event.seq:
        state = deliver(state, ask.lane, replace(event, seq=origin), ask.id, wake=False, live=True)
    return settle(deliver(state, ask.lane, event, ask.id, live=True), ask.lane, event)


def earns(state: State, defect: Defect) -> bool:
    return can_earn(state.defects, defect)


def earn(state: State, event: Event, defect: Defect) -> Result:
    total = count(state, defect)
    seen = total - defect.tasked
    words = (
        f"The defect {', '.join(defect.signatures)} happened {seen} times. Find its cause in the log, which `ccu log`"
        " reads from any host, and make the whole class impossible, removing the patches it made necessary."
    )
    lane = state.subjects.get(META) or Lane(id=META, wait=OWNER, channel=dashboard(META))
    rank = 1 if any(s.startswith(BLOCKING) for s in defect.signatures) else lane.rank
    ask = Ask(id=f"ask-{event.seq}.{defect.id}", wait=OWNER, words=words, source=defect.id, lane=META)
    task = Task(id=f"task-{event.seq}.{defect.id}", wait=OWNER, ask=ask.id, lane=META, brief=words, rank=rank)
    state, effects = schedule(state.put(lane, ask, task, replace(defect, tasked=total, ask=ask.id)), event)
    state, more = settle(state, META, event)
    return state, [*effects, *more]


def tallied(before: State, state: State, event: Event, effects: list[Effect]) -> Result:
    if state.subjects is before.subjects or state.changed(before) is not None:
        tally_of(before)
    tally, strays = tally_of(state), set[str]()
    if tally.strays and (
        strays := {
            s
            for did in tally.strays
            if isinstance(d := state.subjects.get(did), Defect)
            for i, s in enumerate(d.signatures)
            if i and not s.startswith(REPORTED) and s not in tally.kept
        }
    ):
        trimmed = [
            replace(t, tasked=min(d.tasked, count(state, t)))
            for did in list(tally.strays)
            if isinstance(d := state.subjects.get(did), Defect) and strays.intersection(d.signatures)
            for t in (replace(d, signatures=tuple(s for s in d.signatures if s not in strays)),)
        ]
        state, tally = put_defects(state, tally, *trimmed)
    missing = [s for s in state.defects if s in tally.untracked] if len(tally.untracked) > 1 else list(tally.untracked)
    for n, signature in enumerate(missing):
        reported, seen = signature.startswith(REPORTED), state.defects[signature] if signature in strays else 0
        wait = Wait(deadline=event.at + JUDGE_LEASE) if reported else None
        defect = Defect(id=f"defect-{event.seq}.{n}", wait=wait, signatures=(signature,), tasked=seen)
        if reported:
            judge = {"question": "defect", "about": defect.id, "defect": signature, "clusters": dict(tally.clusters)}
            effects = [*effects, Effect("judge", judge)]
        state, tally = put_defects(state, tally, defect)
    if before.defects is not state.defects:
        bumped = [s for s, n in state.defects.items() if n > before.defects.get(s, 0)]
        for did in dict.fromkeys(did for s in bumped for did in tally.by_sig.get(s, ())):
            if isinstance(d := state.subjects.get(did), Defect) and d.ask:
                prev = state
                state, more = detach(state, event, d, count(before, d))
                tally, effects = tally_of(state) if state is not prev else tally, [*effects, *more]
    if tally.closed_ask:
        fixed = [
            replace(d, ask=None, tasked=count(state, d))
            for did in list(tally.closed_ask)
            if isinstance(d := state.subjects.get(did), Defect)
        ]
        state, tally = put_defects(state, tally, *fixed)
    for did in list(tally.ready):
        if isinstance(d := state.subjects.get(did), Defect) and earns(state, d):
            prev = state
            state, more = earn(state, event, d)
            tally, effects = tally_of(state) if state is not prev else tally, [*effects, *more]
    remember(state.subjects, tally)
    return state, effects


AFTER.append(tallied)


def forwarded(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    id = event.subject if event.kind == "judge.answered" else f"ask-{event.seq}"
    ask, was = after.subjects.get(id), before.subjects.get(id)
    if event.kind not in ("owner.said", "judge.answered") or not isinstance(ask, Ask) or ask.lane != META:
        return after, effects
    if getattr(was, "lane", None) == META or (drive := drive_of(after.subjects, META)) is None:
        return after, effects
    text = f"The owner wrote to lane-meta ({ask.id}): “{ask.words}” {ask.source}"
    return after, [*effects, mail(drive, ask.id, META, text, kind="owner")]


AFTER.append(forwarded)


@executor("operator.tell")
async def tell(id: str, effect: Effect, state: State) -> Outcome:
    data = effect.data
    argv = ["--drive", data["mail"], "--lane", data["lane"], "--kind", data.get("kind", "report"), "--id", f"ccu-{id}"]
    argv += ["--to", data.get("to") or data["operator"], "--path", "-"]
    while (posted := await spawned("cci", "post", *argv, stdin=data["text"], warned=True))[0] == BUS_DOWN:
        await tell_wait(RETELL)  # cci stored nothing; the same --id lands the tell once its bus answers
    code, said = posted
    if code and "to" not in data:
        raise RuntimeError(f"cci post: {said.strip() or f'exited {code}'}")
    how = "did not deliver to {}:" if code else "stored the tell to {} and said:"
    told = {"text": f"cci {how.format(data['to'])} {said.strip()}"} if "to" in data and (code or said.strip()) else {}
    return "operator.told", data["about"], told


HANDLERS["operator.told"] = lambda state, event: HANDLERS["tell"](state, event) if "text" in event.data else (state, [])
HANDLERS["problem"] = lambda state, event: (state.defect(f"{REPORTED}{event.data['words']}"), [])
HANDLERS["tool.refused"] = lambda state, event: (state.defect(event.data["signature"]), [])


def joined(state: State, event: Event, defect: Defect, cluster: str) -> Result:
    defect = replace(defect, wait=None)
    if not (isinstance(into := state.subjects.get(cluster), Defect) and into.signatures and not into.open):
        return state.put(defect), []
    tally_of(state)
    merged = replace(into, signatures=(*into.signatures, *defect.signatures))
    return detach(state.put(merged, replace(defect, signatures=())), event, merged, count(state, into), seq(defect.id))


@on("judge:defect")
def clustered(state: State, event: Event) -> Result:
    defect = state[event.subject]
    return joined(state, event, defect, event.data["cluster"]) if defect.open else (state, [])


WAKE[Defect] = lambda state, event, defect: joined(state, event, defect, "new")
