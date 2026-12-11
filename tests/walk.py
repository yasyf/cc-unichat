from __future__ import annotations

from collections.abc import Iterator
from random import Random

from cc_unichat.changes import Approval, Change, PastQueue, checking
from cc_unichat.intake import TRANSPORT, Follower
from cc_unichat.meta import Defect
from cc_unichat.model import Ask, Decision, Effect, Event, Lane, Post, Record, Release, Run, State, Task
from cc_unichat.reduce import RULES, reduce
from cc_unichat.spend import KEEP, Raise

SAID = {"blocks": [{"kind": "text", "text": "on it"}]}
ASKED = {"title": "Ship?", "blocks": [{"kind": "options", "options": [{"label": "Merge"}, {"label": "Hold"}]}]}


def transport(state: State, random: Random, frame: dict) -> Iterator[tuple[str, str, dict]]:
    link = f"https://acme.slack.com/archives/C1/p{state.seq}"
    yield "owner.said", link, {**frame, "text": "do the thing", "channel": "C1", "user": "U1"}
    yield "person.said", link, {**frame, "text": "hi", "channel": "C1", "user": "U2"}
    yield "transport.start", TRANSPORT, {}
    if TRANSPORT in state.subjects:
        attempt = state[TRANSPORT].attempt - random.choice([0, 1])
        yield "transport.up", TRANSPORT, {"attempt": attempt}
        yield "transport.lost", TRANSPORT, {"attempt": attempt, "error": "gone"}


def cci(state: State, random: Random) -> Iterator[tuple[str, str, dict]]:
    yield "cci.start", "cci:github", {}
    if isinstance(follower := state.subjects.get("cci:github"), Follower):
        attempt = {"attempt": follower.attempt - random.choice([0, 1])}
        yield "cci.up", follower.id, attempt
        yield "cci.lost", follower.id, {**attempt, "error": "gone"}
        yield "cci.unread", follower.id, {"error": "KeyError('fields')"}


def context_moves(state: State, random: Random) -> Iterator[tuple[str, str, dict]]:
    yield "lane.configured", "lane-a", {"model": "fable", "context": "o/docs:context/store-v2"}
    yield "context.merged", "o/docs", {"commit": f"c{state.seq}", "number": state.seq}
    if isinstance(lane := state.subjects.get("lane-a"), Lane) and lane.context and lane.indexed:
        yield "context.put", "lane-a", {"name": "r.md", "text": "---\nkind: chunk\nstatus: open\n---\n# Chunk\n"}
    yield (
        "context.indexed",
        "o/docs",
        {
            "commit": f"c{state.seq}",
            "base": "context/store-v2",
            "project": "store-v2",
            "records": [
                {
                    "id": "store-v2/DV-lane-a-01",
                    "project": "store-v2",
                    "kind": "deviation",
                    "path": "context/store-v2/lanes/lane-a/DV-lane-a-01.md",
                    "title": "Deviation",
                    "status": random.choice(["open", "ruled"]),
                    "cites": ["CH01:AC1"],
                    "lane": "lane-a",
                }
            ],
            "removed": ["context/store-v2/plans/CH01-chunk.md"] if random.random() < 0.3 else [],
        },
    )
    if isinstance(lane := state.subjects.get("lane-a"), Lane) and lane.context:
        yield (
            "context.failed",
            "lane-a",
            {"op": "context.read", "repo": "o/docs", "lane": "lane-a", "commit": f"c{state.seq}", "error": "boom"},
        )


def moves(state: State, random: Random, slack: bool) -> Iterator[tuple[str, str, dict]]:
    yield "owner.said", f"C1/{state.seq}", {"text": "do the thing", "channel": "C1"}
    roots = [*[a.source for a in state.live(Ask)][-3:], *[p.ref for p in state.of(Post) if p.ref][-3:]]
    for root in roots:
        thread = root.rsplit("/p", 1)[-1]
        yield "owner.said", f"{root}x{state.seq}", {"text": "and this", "channel": "C1", "thread": thread}
        if slack:
            picked = {"text": ["Merge", "a"][state.seq % 2], "channel": "C1", "thread": thread}
            yield "owner.said", f"{root}y{state.seq}", picked
    yield "daemon.started", "daemon", {}
    yield "owner.said", f"web/{state.seq}", {"text": "what is left?"}
    own = Random(state.seq)
    slack = slack and own.random() < 0.15
    frame = {"frame": own.choice(["again", f"f{state.seq}"])}
    if slack:
        yield from transport(state, own, frame)
        yield from cci(state, own)
        yield from context_moves(state, own)
    for subject in list(state.subjects.values()):
        if not subject.open:
            continue
        if subject.wait.deadline is not None:
            yield "deadline.fired", subject.id, {"deadline": subject.wait.deadline}
        if slack and isinstance(subject, Ask):
            yield "owner.edited", subject.source, {**frame, "text": f"reworded {state.seq}"}
            yield "owner.reacted", subject.source, {**frame, "emoji": "thumbsup", "added": True}
            yield "owner.deleted", subject.source, frame
        match subject:
            case Run(held={}):
                pass
            case Ask(lane=None):
                lane = random.choice(["lane-a", "lane-b"])
                yield "judge.answered", subject.id, {"question": "route", "lane": lane, "status": False}
                yield "judge.answered", subject.id, {"question": "route", "lane": "lane-a", "status": True}
                if subject.about:
                    yield "judge.answered", subject.id, {"question": "route", "answers": True, "channel": "C1"}
                opened = f"lane-{subject.id}"
                yield (
                    "judge.answered",
                    subject.id,
                    {"question": "route", "lane": opened, "opens": {opened: 1, "lane-p": 2}, "channel": "C1"},
                )
            case Run(role="builder") if isinstance(state.subjects.get(subject.about), Task):
                port = {"port_of": "o/old#1"} if random.random() < 0.3 else {}
                yield "change.reported", f"o/r#{state.seq}", {"run": subject.id, "head": f"h{state.seq}", **port}
                yield "box.ran", subject.id, {"ref": "spike", "exit": random.choice([0, 1, None]), "seconds": 60}
                yield "run.ended", subject.id, {"outcome": "ok"}
            case Run():
                yield "run.alive", subject.id, {"progress": "Bash: make"}
                yield "run.alive", subject.id, {"offset": state.seq, "progress": "Bash: make", "dollars": 0.05}
                if subject.stream is None and own.random() < 0.2:
                    yield (
                        "run.held",
                        subject.id,
                        {"run": subject.id, "role": subject.role, "about": subject.about, "lane": subject.lane},
                    )
                yield "run.started", subject.id, {"host": "h", "model": "m", "stream": f"/s/{subject.id}", "pid": 1}
                outcome = random.choice(["ok", "failed", "lost"])
                yield "run.ended", subject.id, {"outcome": outcome, "dollars": 0.1, "session": f"s-{subject.id}"}
                if subject.role in ("owner", "front"):
                    if subject.lane in state.subjects:
                        yield (
                            "decide",
                            subject.lane,
                            {"doc": ASKED, **({"opens": True} if random.random() < 0.5 else {})},
                        )
                    for rec in (r for r in state.live(Record) if r.lane == subject.lane):
                        yield "decide", rec.id, {"doc": ASKED}
                    for ask in (a for a in state.live(Ask) if a.lane == subject.lane):
                        eta = {"eta": state.seq + 20.0} if random.random() < 0.3 else {}
                        yield "say", ask.id, {"doc": SAID, "done": random.random() < 0.5, **eta}
                        yield "decide", ask.id, {"doc": ASKED}
                        for rec in state.live(Record):
                            yield "decide", ask.id, {"doc": {**ASKED, "about": rec.id}}
                        for decision in state.live(Decision):
                            text = f"see {{{decision.id}|the question}}"
                            yield "say", ask.id, {"doc": {"blocks": [{"kind": "text", "text": text}]}}
                        yield "say", ask.id, {"doc": {"blocks": [{"kind": "text", "text": "see https://example.com"}]}}
                        needs = {"needs": {"eta": state.seq + 20.0}} if random.random() < 0.3 else {}
                        role = random.choice(["builder", "operator"])
                        yield "task", ask.id, {"brief": "build", "role": role, **needs}
                        yield "task", ask.id, {"brief": "check back", "at": state.seq + 100.0}
                if subject.role == "owner":
                    yield "lane.asked", subject.lane, {"text": "note for later", "run": subject.id}
                    lane_obj = state[subject.lane]
                    own_asks = [a for a in state.live(Ask) if a.lane == subject.lane]
                    if not lane_obj.parent:
                        if own_asks and not any(ln.parent for ln in state.of(Lane)):
                            ask = own_asks[0]
                            yield "lane.asked", f"child-{ask.id}", {"text": "subtask", "parent": ask.id}
                        for task in state.live(Task):
                            if task.role == "parent" and state[task.lane].parent == subject.lane:
                                yield "task.stopped", task.id, {"run": subject.id, "why": "go ahead"}
                    else:
                        for ask in own_asks[:1]:
                            yield "task", ask.id, {"run": subject.id, "brief": "check?", "role": "parent"}
                            fyi = {"fyi": True, "ref": ask.id, "done": random.random() < 0.5}
                            data = {"run": subject.id, "brief": "update", "role": "parent", "needs": fyi}
                            yield "task", ask.id, data
                        if not own_asks:
                            closed_asks = [a for a in state.of(Ask) if a.lane == subject.lane and not a.open]
                            for ask in closed_asks[-1:]:
                                fyi = {"fyi": True, "ref": ask.id}
                                data = {"run": subject.id, "brief": "late", "role": "parent", "needs": fyi}
                                yield "task", ask.id, data
                    for task in (t for t in state.live(Task) if t.lane == subject.lane):
                        yield "task.stopped", task.id, {"run": subject.id, "why": "no longer wanted"}
                        if random.random() < 0.2:
                            yield (
                                "task.stopped",
                                task.id,
                                {"run": subject.id, "why": "stop", "followup": "verify cleanup", "role": "operator"},
                            )
                        if random.random() < 0.2:
                            yield "task.stopped", task.id, {"run": subject.id, "why": "handoff", "handoff": "operator"}
            case Change():
                yield (
                    "owner.said",
                    f"web/review/{subject.id}@{subject.head}",
                    {"text": "review", "about": subject.id, "review": True},
                )
                yield from changes(state, subject, random)
            case PastQueue():
                answer = random.choice(["Merge past the queue", "Keep it in the queue"])
                yield "decision.answered", subject.id, {"answer": answer}
                yield "decision.undone", subject.id, {}
            case Approval():
                head = random.choice([state[subject.change].head] * 3 + [None, "stale"])
                yield (
                    "decision.answered",
                    subject.id,
                    {"answer": random.choice(["Merge", "Merge", "Hold", "only if X"]), "head": head},
                )
            case Decision():
                yield "decision.answered", subject.id, {"answer": "a"}
                yield "owner.said", f"web/{state.seq}", {"text": "why?", "about": subject.id}
                if slack:
                    yield "decision.explain", subject.id, frame
            case Post(draft=True):
                yield "judge.answered", subject.id, {"question": "post"}
            case Post():
                yield (
                    "post.published",
                    subject.id,
                    {"ref": f"https://acme.slack.com/archives/C1/p{state.seq}", "drawn": "d"},
                )
            case Lane():
                yield "say", subject.id, {"doc": SAID}
            case Release():
                yield "host.released", subject.id, {"host": "h", "workspace": "w"}
                yield "resource.unverified", subject.id, {"why": "unsupported"}
                yield "resource.handed_off", subject.id, {"owner": "operator", "why": "take over"}
    for late in (r for r in state.of(Run) if not r.open and r.stream is None):
        yield "run.started", late.id, {"host": "m-1", "stream": f"/s/{late.id}", "pid": 1}


def changes(state: State, change: Change, random: Random) -> Iterator[tuple[str, str, dict]]:
    head, guid = random.choice([change.head, f"h{state.seq}"]), f"g{random.randrange(6)}"
    below = random.choice(["main", *(c.branch for c in state.of(Change) if c.number < change.number and c.branch)])
    pr = {"numbers": [change.number], "title": "t", "body": "", "base": below, "branch": f"b{change.number}"}
    yield (
        "github",
        change.repo,
        {**pr, "guid": guid, "event": "pull_request", "action": "synchronize", "head": head, "state": "open"},
    )
    yield (
        "github",
        change.repo,
        {**pr, "guid": guid, "event": "pull_request", "action": "dequeued", "head": change.head, "state": "open"},
    )
    if random.random() < 0.2:
        yield (
            "github",
            change.repo,
            {**pr, "guid": guid, "event": "pull_request", "action": "closed", "head": change.head, "state": "merged"},
        )
    check = random.choice(["success", "failure", "in_progress"])
    yield (
        "github",
        change.repo,
        {"guid": guid, "event": "check_run", "numbers": [change.number], "head": change.head, "check": {"ci": check}},
    )
    kind = random.choice([None, None, "tooling"])
    yield (
        "change.graded",
        change.id,
        {"head": change.head, "read": change.read, "kind": kind, "verdict": random.choice(["green", "red", "pending"])},
    )
    yield (
        "change.read",
        change.id,
        {**pr, "asked": change.head, "head": head, "state": "open", "files": [], "comments": [], "checks": {}},
    )
    yield "change.reported", change.id, random.choice([{"ready": True}, {"ready": False, "why": "cutover"}])
    yield "change.reported", change.id, {"past_queue": "users are down"}
    if change.judging:
        bound = {"tap": change.tap["seq"], "approved": change.approved, "head": change.judging}
        facts = {"same_patch": random.random() < 0.5, "commits": ["c"], "files": []}
        yield "change.compared", change.id, {**bound, **facts}
        yield "judge.answered", change.id, {"compatible": True, **bound, "tap": -1}
        yield "judge.answered", change.id, {"compatible": random.random() < 0.5, **bound, **facts}
    if checking(change, change.span):
        yield "change.matched", change.id, {"span": change.span, **random.choice([{}, {"source": {}, "port": {}}])}
        yield "judge.answered", change.id, {"question": "port", "faithful": random.random() < 0.5, "span": change.span}
    if change.queued:
        yield (
            "change.landing",
            change.id,
            random.choice([{"head": change.queued}, {"head": change.queued, "error": "x"}]),
        )


def closed(state: State) -> Iterator[tuple[str, str, dict]]:
    for decision in state.of(Decision):
        if not decision.open and RULES["decision.undone"](state.subjects, decision.id, {}) is None:
            yield "decision.undone", decision.id, {}


CEILINGS = {"0": 0.4, "1": 0.3, "2": 0.2}


def spending(state: State, random: Random) -> Iterator[tuple[str, str, dict]]:
    if state.seq > 40:
        cfg = {"ceilings": CEILINGS, "meta": 0.15, "zone": "America/New_York"}
        yield "budget.configured", "budget", cfg
    for raised in state.live(Raise):
        yield "decision.answered", raised.id, {"answer": random.choice([raised.label, KEEP])}
    for defect in state.live(Defect):
        known = [d.id for d in state.of(Defect) if d.signatures and not d.open]
        spent = [{"model": "jev-1", "tokens": {"input": 900}, "dollars": 0.05}]
        cluster = random.choice(["new", *known])
        yield "judge.answered", defect.id, {"question": "defect", "cluster": cluster, "spent": spent}


def ccu_records(state: State, random: Random) -> Iterator[tuple[str, str, dict]]:
    if lanes := [ln.id for ln in state.of(Lane)]:
        stream = state.subjects.get("cci:ccu")
        cursor = stream.cursor if isinstance(stream, Follower) else 0
        rec_seq = random.choice([state.seq + 1, max(1, cursor)])
        yield (
            "cci.record",
            "cci:ccu",
            {
                "kind": random.choice(["report", "answer", "note"]),
                "lane": "cursor-local",
                "text": f"msg {state.seq}",
                "seq": rec_seq,
                "to": [random.choice(lanes)],
            },
        )


def walk(seed: int, steps: int, slack: bool = True) -> Iterator[tuple[State, Event, list[Effect]]]:
    random, state = Random(seed), State()
    for seq in range(1, steps + 1):
        pool = [*moves(state, random, slack), *closed(state), *spending(state, random), *ccu_records(state, random)]
        kind, subject, data = random.choice(pool)
        event = Event(seq, float(seq), kind, subject, data)
        state, effects = reduce(state, event)
        yield state, event, effects


def play_steps(steps: list[tuple[str, str, dict]]) -> Iterator[tuple[State, Event, list[Effect]]]:
    state = State()
    for seq, (kind, subject, data) in enumerate(steps, 1):
        event = Event(seq, float(seq), kind, subject, data)
        state, effects = reduce(state, event)
        yield state, event, effects


def enqueue_paths() -> list[tuple[str, Iterator[tuple[State, Event, list[Effect]]]]]:
    cfg = {"ceilings": CEILINGS, "meta": 0.15, "zone": "America/New_York"}
    h1, h2 = "1" * 40, "2" * 40
    pr1 = {
        "asked": h1,
        "head": h1,
        "title": "fix",
        "body": "",
        "base": "main",
        "branch": "b1",
        "state": "open",
        "files": [],
        "comments": [],
        "checks": {},
    }
    tapped = [
        ("budget.configured", "budget", cfg),
        ("owner.said", "C1/1", {"text": "ship fix", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "status": False}),
        ("lane.asked", "child-ask-2", {"text": "own PR", "parent": "ask-2"}),
        ("task", "ask-4", {"brief": "build", "role": "builder"}),
        ("change.reported", "o/r#1", {"run": "run-5", "head": h1}),
        ("change.read", "o/r#1", pr1),
        ("change.graded", "o/r#1", {"head": h1, "read": h1, "kind": None, "verdict": "green"}),
        ("change.reported", "o/r#1", {"ready": True}),
        ("decision.answered", f"o/r#1@{h1[:7]}", {"answer": "Merge", "head": h1}),
    ]
    pr2 = {**pr1, "asked": h2, "head": h2, "title": "lint", "branch": "b2"}
    tooling = [
        ("budget.configured", "budget", cfg),
        ("owner.said", "C1/2", {"text": "bump lint", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "status": False}),
        ("task", "ask-2", {"brief": "build", "role": "builder"}),
        ("change.reported", "o/r#2", {"run": "run-4", "head": h2}),
        ("change.read", "o/r#2", pr2),
        ("change.graded", "o/r#2", {"head": h2, "read": h2, "kind": "tooling", "verdict": "green"}),
        ("change.reported", "o/r#2", {"ready": True}),
    ]
    return [("child-tapped", play_steps(tapped)), ("root-tooling", play_steps(tooling))]
