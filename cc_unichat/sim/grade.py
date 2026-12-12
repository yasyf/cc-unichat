from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from typing import Any

from ..hosts import deps, failed_ancestor, queued, runnable
from ..model import Ask, Post, Run, State, Subject, Task
from . import Scenario, Trace, renamed


def has_ancestor(state: State, task: Task, targets: set[str]) -> bool:
    seen, stack = set(), [task.id]
    while stack:
        if (cid := stack.pop()) in seen:
            continue
        if cid in targets:
            return True
        seen.add(cid)
        if isinstance(cur := state.subjects.get(cid), Task):
            stack.extend(deps(cur))
    return False


def stuck(state: State, task: Task) -> bool:
    if task.wait is None or task.wait.deadline is not None or task.role == "parent":
        return False
    if task.wait.owner:
        return runnable(state, task) and task in queued(state)
    if not (al := set(task.needs.get("always_after") or ())) or not task.wait.until:
        return False
    return all(
        isinstance(t := state.subjects.get(id), Task) and failed_ancestor(state, t) and has_ancestor(state, t, al)
        for id in task.wait.until
    )


def grounded(state: State, subject: Subject, seen: frozenset[str] = frozenset()) -> bool:
    wait = subject.wait
    if wait is None or subject.id in seen or (isinstance(subject, Task) and stuck(state, subject)):
        return False
    if wait.owner or wait.deadline is not None:
        return True
    return any(id in state.subjects and grounded(state, state[id], seen | {subject.id}) for id in wait.until)


def dangling(state: State) -> list[str]:
    waits = [(s.id, id) for s in state.subjects.values() if s.wait for id in s.wait.until]
    return [f"{s}->{id}" for s, id in waits if id not in state.subjects or not state[id].open]


def stalled(state: State) -> list[str]:
    return [s.id for s in state.subjects.values() if s.open and not grounded(state, s)]


def reactions(trace: Trace) -> list[float]:
    said = {e.subject: e.at for e in trace.events if e.kind == "owner.said"}
    seen = {e.subject: e.at for e in reversed(trace.events) if e.kind == "reacted" and e.data["emoji"] == "eyes"}
    return [seen.get(ref, float("inf")) - at for ref, at in said.items()]


def answers(trace: Trace) -> list[float]:
    asked = {f"ask-{e.seq}": e.at for e in trace.events if e.kind == "owner.said"}
    posted = {e.subject: e.at for e in reversed(trace.events) if e.kind == "post.published"}
    first: dict[str, float] = {}
    for post in trace.state.of(Post):
        about = trace.state[post.about]
        ask = about.id if isinstance(about, Ask) else getattr(about, "ask", None) or getattr(about, "about", about.id)
        first[ask] = min(first.get(ask, float("inf")), posted.get(post.id, float("inf")))
    return [first.get(ask, float("inf")) - at for ask, at in asked.items()]


def says(trace: Trace) -> list[float]:
    posted = {e.subject: e.at for e in trace.events if e.kind == "post.published"}
    return [posted[f"post-{e.seq}"] - e.at for e in trace.events if e.kind == "say" and f"post-{e.seq}" in posted]


def routes(trace: Trace) -> list[tuple[float, bool]]:
    asked = {f"ask-{e.seq}": e.at for e in trace.events if e.kind == "owner.said"}
    routed = [e for e in trace.events if e.kind == "judge.answered" and e.data.get("question") == "route"]
    return [(e.at - asked[e.subject], any("sonnet" in c["model"] for c in e.data.get("spent", ()))) for e in routed]


def p(share: float, samples: list[float]) -> float:
    ordered = sorted(samples)
    return ordered[max(0, math.ceil(share * len(ordered)) - 1)] if ordered else 0.0


def latency(*traces: Trace) -> str:
    def seconds(name: str, samples: list[float]) -> str:
        return f"{name} p50 {p(0.5, samples):.1f} s p90 {p(0.9, samples):.1f} s" if samples else ""

    answered = seconds("answer", [s for t in traces for s in answers(t)])
    said = seconds("say", [s for t in traces for s in says(t)])
    routed = [r for t in traces for r in routes(t)]
    jev, sonnet = [at for at, up in routed if not up], [at for at, up in routed if up]
    route = f"route escalated {len(sonnet)}/{len(routed)}" if routed else ""
    alone, escalated = seconds("route by Jev alone", jev), seconds("route with Sonnet", sonnet)
    return ", ".join(filter(None, [answered, said, route, alone, escalated, f"over {len(traces)} runs"]))


def model_calls(trace: Trace) -> int:
    judged = (e.kind == "judge.answered" and e.data["question"] != "post" for e in trace.events)
    return sum(judged) + sum(e.kind in ("run.ended", "post.rewritten") for e in trace.events)


def caused(trace: Trace, kind: str, cause: str | list[str]) -> bool:
    seqs = (int(e.data["effect"].split(".")[0]) for e in trace.events if e.kind == kind and "effect" in e.data)
    return {trace.events[seq - 1].kind for seq in seqs} == ({cause} if isinstance(cause, str) else set(cause))


def grade(scenario: Scenario, *traces: Trace) -> list[str]:
    def each(check: Callable[[Trace, Mapping[str, Any]], bool]) -> bool:
        return all(check(trace, renamed(scenario.expect, trace.ids)) for trace in traces)

    def p90(name: str, samples: Callable[[Trace], list[float]]) -> bool:
        return p(0.9, [s for trace in traces for s in samples(trace)]) <= scenario.expect.get(name, float("inf"))

    checks = {
        "no open subject lacks a waker": each(lambda t, x: not stalled(t.state) and not dangling(t.state)),
        "no defects": each(lambda t, x: dict(t.state.defects) == x.get("defects", {})),
        "reaction_s": p90("reaction_s", reactions),
        "answer_s": p90("answer_s", answers),
        "say_s": p90("say_s", says),
        "dollars": each(lambda t, x: sum(run.dollars for run in t.state.of(Run)) <= x.get("dollars", float("inf"))),
        "model_calls": each(lambda t, x: model_calls(t) <= x.get("model_calls", float("inf"))),
        "closed": each(lambda t, x: {*x.get("closed", [])} <= {k for k, s in t.state.subjects.items() if not s.open}),
        "open": each(lambda t, x: {*x.get("open", [])} <= {k for k, s in t.state.subjects.items() if s.open}),
        "absent": each(lambda t, x: all(id not in t.state.subjects for id in x.get("absent", []))),
        "caused": each(lambda t, x: all(caused(t, kind, cause) for kind, cause in x.get("caused", {}).items())),
    }
    return [name for name, passed in checks.items() if not passed]
