from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import time
from collections.abc import Callable, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any, NamedTuple

import spawnllm
from spawnllm import BackendCallError, ClaudeCliBackend, ClaudeConfig, GeminiCliBackend, RunSpec
from spawnllm.backends.openai_endpoint import OpenAiEndpointBackend

from . import config, context, hosts, spend
from .changes import Approval, Change
from .doc import Doc, clean_title, title_rules, usable_title
from .effects import Outcome, executor
from .model import Ask, Decision, Effect, Event, Lane, Run, State, Subject, Task, until
from .pages import Page, answered_card, page_title, run_titled
from .reduce import AFTER, MAIN, Result, on, owning, unanswered
from .speak import flat, problems

MODEL = "jev-1.14.0"
JEV_DOLLARS_PER_TOKEN = 0.042 / 1_000_000
YES, NO, PICKED = 0.7, 0.3, 0.6
JEV_SECONDS, SONNET_SECONDS, NOTE_SECONDS = 4.0, 15, 90
ALERT = ("source", "title", "text", "service", "count")
ROUTE_ASKS = 5
RETITLE_INFLIGHT = 8
SONNET_RULES = (
    "You answer small typed questions about the JSON `state` you are given, for a system that runs software work "
    "for one owner. Each question names the fields of `state` it asks about by backticked path. A question with "
    "`yes` and `no` asks yes or no: answer true or false, reading `yes` and `no` as what each answer means. A "
    "question with `options` asks you to pick one: answer with exactly one option's value, reading what each means "
    "beside it. Read the owner's words for what they mean, as a careful colleague would, never by keyword and never "
    "past what they say."
)


class Yes(NamedTuple):
    ask: str
    yes: str | None = None
    no: str | None = None


class Pick(NamedTuple):
    ask: str
    options: Mapping[str, str | None]


class Note(NamedTuple):
    ask: str


Questions = dict[str, Yes | Pick | Note]
Answers = Mapping[str, bool | str]
Builder = Callable[[State, Mapping[str, Any]], tuple[dict[str, Any], Questions]]
Reader = Callable[[State, Mapping[str, Any], Answers], dict[str, Any]]
QUESTIONS: dict[str, tuple[Builder, Reader]] = {}


def question(name: str, reader: Reader) -> Callable[[Builder], Builder]:
    return lambda builder: QUESTIONS.update({name: (builder, reader)}) or builder


def named(fields: Mapping[str, Any], names: tuple[str, ...]) -> dict[str, Any]:
    return {name: fields[name] for name in names if name in fields}


RELEVANT = Yes(
    "Is `alert` a real problem with the systems being run that needs someone to investigate or fix it now?",
    yes="A sustained error, an outage or a regression in a system we own, hurting users or work.",
    no="A blip that recovered, a noisy monitor, a 403 from a CDN or bot filter, an upstream model provider error that a"
    " fallback absorbed, or another team's outage that is theirs to fix.",
)
SINCE = (
    " `same_patch` is true when the pull request's own patch is unchanged, as after a pure rebase. `commits` are the"
    " messages of its commits added since, and `files` each file whose part of its patch changed since, with its"
    " status on GitHub and the patch lines added and removed."
)
CARRIES = Yes(
    "The owner approved the pull request `change`, and it has changed since. Does it still do what they approved, with"
    " the same behaviour, scope and risk?" + SINCE + " `scope`, when present, is their own words with the approval.",
    yes="Its own patch is unchanged, or only review fixes, typo or comment fixes, tests or renames were added, all"
    " within `scope` when they gave one.",
    no="It changes what the change does, widens it, adds a migration, a delete or a new dependency, goes outside"
    " `scope`, or nothing here shows what changed since the approval.",
)
APPROVES = Yes(
    "The owner answered the card asking them to merge the pull request `change` with their own words, `scope`. Taking"
    " their words as a condition on the change, do `files` and `commits` satisfy it?",
    yes="Their words approve, and every file and commit is within what they allow.",
    no="Their words hold the change, or a file or commit falls outside what they allow, or nothing here shows the"
    " change.",
)

PORTS = Yes(
    "`port` says it ports the merged pull request `source` to another place in the codebase, where paths and"
    " language may differ. Reading both patches, does `port` make the same change as `source`, and nothing else?",
    yes="It makes the same change adapted to its new place: other paths, names, imports or idioms, the same behaviour.",
    no="It adds, drops or alters behaviour `source` does not change, such as an unrelated fix, a new feature, a"
    " migration or a delete, or the patches do not show the same change.",
)
ANSWERS = Yes(
    "`message` is the owner's reply under `card`, which asks them `card.question` with the buttons `card.options`."
    " Does `message` answer it: pick an option, approve, refuse, or give their own answer or condition?",
    yes='It answers: "go with the second", "merge it but skip the migration", "no, hold it", "yes".',
    no='It asks a question or adds a note and leaves the choice open: "what does the second cost?", "why not both?",'
    ' "FYI the flag is already off", "let me think".',
)
CHECKBACK = Yes(
    "The lane set a timed check-back `brief` for the owner's ask `ask`. Does it only wait for something that already"
    " wakes the lane by itself: a pull request in `tracked` merging or closing, CI finishing on one, a review or a"
    " requested change on one, or a message from the owner?",
    yes="Checking whether a pull request in `tracked` merged, closed, passed CI or got a review, or whether the owner"
    " replied.",
    no="A reminder at a time the owner named, a pull request not in `tracked`, or a wait on a task, research or"
    " anything else nothing wakes the lane for.",
)
OPENS = Pick(
    "Does `message` name a new project or a new priority for its work, one no lane in `lanes` already is? Most"
    " messages name neither: they ask, order, correct or add work, even work no lane fits.",
    {
        "none": "It names no new project or priority, or names one already in `lanes`.",
        "project": 'It names a new project to open for its work: "start a project for the billing rewrite", "new'
        ' project: search on the catalog".',
        "priority": 'It makes its work a priority of its own: "make the EU invoice fix top priority", "this is'
        ' incident priority, get on it".',
    },
)


def routed(state: State, data: Mapping[str, Any], answers: Answers) -> dict[str, Any]:
    if "answers" in answers:
        return {"answers": answers["answers"], "channel": data["channel"]}
    priorities = [key.removeprefix("priority.") for key, yes in answers.items() if key.startswith("priority.") and yes]
    project, opened, new = answers.get("project", MAIN), answers.get("opens", "none"), f"lane-{data['about']}"
    opens = {}
    if opened == "priority":
        priorities, opens = [new, *priorities], {new: 1}
    elif opened == "project" and project == MAIN:
        project, opens = new, {new: 2}
    lane = (priorities or [project])[0]
    return {"lane": lane, "project": project, "priorities": priorities, "opens": opens, "channel": data["channel"]}


@question("route", routed)
def route(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    message = state[data["about"]]
    if isinstance(card := state.subjects.get(message.about), Decision):
        doc = Doc.of(card.doc)
        question = doc.title or (f"Merge “{state[card.change].title}”?" if isinstance(card, Approval) else "")
        labels = [o.label for o in doc.options.options] if doc.options else []
        return {"message": message.words, "card": {"question": question, "options": labels}}, {"answers": ANSWERS}
    lanes = {lane.id: lane for lane in state.of(Lane)}
    live = [a for a in state.live(Ask) if a.id != message.id]
    asks = {id: [a.title or a.words for a in live if id in (a.lane, a.project)][-ROUTE_ASKS:] for id in lanes}
    kinds = {id: "priority" if lane.rank < 2 else "project" for id, lane in lanes.items()}
    pg = {id: page_title(state, p) for id in lanes if isinstance(p := state.subjects.get(f"page-{id}"), Page)}
    rows = {
        k: {"kind": kinds[k], "channel": lane.channel, "page": pg.get(k, ""), "asks": asks[k]}
        | ({"title": lane.title} if lane.title else {})
        for k, lane in lanes.items()
    }
    context = {"message": message.words, "channel": data.get("channel"), "lanes": rows}
    projects = {MAIN: "No other project fits, or the message is about the work as a whole."} | {
        id: f"The project in `lanes.{id}` (`channel`, `page` title and `asks`)."
        for id, lane in lanes.items()
        if lane.rank >= 2 and id != MAIN
    }
    questions: Questions = {"opens": OPENS}
    if len(projects) > 1:
        questions["project"] = Pick(
            "Which project in `lanes` does `message` (in `channel`) belong to: the one whose `channel`, `page` or"
            " `asks` it continues, answers, corrects, asks status of or adds to? A message in a project's own"
            " `channel` belongs there unless it clearly names another.",
            projects,
        )
    for id in (id for id, lane in lanes.items() if lane.rank < 2):
        questions[f"priority.{id}"] = Yes(
            f"Does `message` (in `channel`) belong to the priority `lanes.{id}`: does it continue, answer, correct,"
            f" ask status of or add to `lanes.{id}` (`channel`, `page` or `asks`)?",
            no="It is about other work, even work in the same project.",
        )
    return context, questions


def owner_lines(words: Mapping[str, str]) -> list[str]:
    brief = enumerate(words.get("brief.md", "").splitlines(), 1)
    told = [f"brief.md line {n}: {text}" for n, text in brief if text.strip()]
    heads = ((path, context.HEADING.search(text)) for path, text in words.items() if path.startswith("constraints/"))
    return told + [f"{Path(path).stem.partition('-')[0]}: {head[1]}" for path, head in heads if head]


ADVICE = Note(
    "`post` has already gone to the owner, with any `visuals` or decision `card` with it. Weigh the whole post or page"
    " against the owner's burden, given `wrote` (what it answers), `owner` (their standing words), `open` (other"
    " decisions waiting on them) and `reports` (what runs reported): what they must read to act, what waits on them,"
    " where a picture, `compare` or interactive applet would carry the point better than words, and what already works"
    " and must stay so a rewrite does not drop it. Terms they used or that a picture shows need no definition. Give one"
    " short note — empty `quote` for the whole piece, or one exact sentence — or none if nothing needs reconsidering."
)


def advised(state: State, data: Mapping[str, Any], answers: Answers) -> dict[str, Any]:
    about = state[data["about"]]
    docs = (
        [] if isinstance(about, Page | Task) else [about.doc, *([about.doc["thread"]] if "thread" in about.doc else [])]
    )
    found = [problem for doc in docs for problem in problems(Doc.of(doc), state)]
    said = [f"“{q}”: {c['note']}" if (q := c["quote"].strip()) else c["note"] for c in answers.get("note", [])]
    return {"note": "\n".join([*found, *said]) or None}


@question("advice", advised)
def advice(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    about = state[data["about"]]
    if isinstance(about, Page | Task):
        ids = () if isinstance(about, Task) else (about.id.removeprefix("page-"), about.about)
        card = next((s for k in ids if isinstance(s := state.subjects.get(k), Decision)), None)
        ask = owning(state, about.ask if isinstance(about, Task) else (card.ask if card and card.ask else about.about))
        head = {} if isinstance(about, Task) else about.head or {}
        drawn = about.brief if isinstance(about, Task) else {"title": about.title, **head, "blocks": list(about.blocks)}
        told = {"post": drawn, "wrote": [ask.words] if ask else [], "owner": data.get("owner", [])}
        return told | ({"card": card.doc} if card else {}), {"note": ADVICE}
    asked = [ask := owning(state, about.about), *unanswered(state, about)]
    wrote = [a.words for a in asked if a]
    tasks = {t.id: t.brief for t in state.of(Task) if ask and t.ask == ask.id}
    reports = {tasks[r.about]: r.result for r in state.of(Run) if r.about in tasks and r.result}
    opened = {d.id: flat(d.doc) for d in state.live(Decision) if ask and d.ask == ask.id and d.id != about.about}
    docs = (about.doc, about.doc["thread"]) if "thread" in about.doc else (about.doc,)
    visuals = [b for d in docs for b in d.get("blocks", ()) if b.get("kind") == "visual"]
    told = {"post": flat(about.doc), "wrote": wrote, "owner": data.get("owner", []), "open": opened}
    extra = ({"visuals": visuals} if visuals else {}) | ({"reports": json.dumps(reports)[-8000:]} if reports else {})
    return told | extra, {"note": ADVICE}


UNTITLED, TITLE = set[str](), config.settings()["title"]


def title_digest(body: str) -> str:
    return hashlib.sha256(f"{body}\n{title_rules()}".encode()).hexdigest()[:16]


TITLE_DIGEST = title_digest(config.text("voice/titles.md").strip())


def labels(decision: Decision) -> list[str]:
    return [o["label"] for b in decision.doc.get("blocks", ()) for o in b.get("options", ())]


@question(
    "picks",
    lambda state, data, answers: {
        "answer": state[data["about"]].answer,
        "picked": [label for n, label in enumerate(labels(state[data["about"]])) if answers.get(str(n))],
    },
)
def picks(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    card = state[data["about"]]
    ask = "`answer` is the owner's own words answering `card`. Does it pick `options.{}`, alone or with others?"
    no = "It names a different option, or an answer of their own that no option names."
    options = dict(enumerate(labels(card)))
    return {"card": card.doc, "answer": card.answer, "options": options}, {
        str(n): Yes(ask.format(n), "It picks that option, alone or combined with another.", no) for n in options
    }


@question("relevant", lambda state, data, answers: {"relevant": answers["relevant"]})
def relevant(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    return {"alert": named(data["alert"], ALERT)}, {"relevant": RELEVANT}


def carried(state: State, data: Mapping[str, Any], answers: Answers) -> dict[str, Any]:
    return {"compatible": answers["compatible"], **named(data, ("tap", "approved", "head", "commits", "files"))}


@question("port", lambda state, data, answers: {"faithful": answers["faithful"], "span": data["span"]})
def port(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    return named(data, ("source", "port")), {"faithful": PORTS}


@question("compatible", carried)
def compatible(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    change = state[data["about"]]
    context = {"change": {"title": change.title, "body": change.body}}
    context |= named(data, ("scope", "same_patch", "commits", "files"))
    return context, {"compatible": CARRIES if data.get("approved") else APPROVES}


def checkback_noted(state: State, data: Mapping[str, Any], answers: Answers) -> dict[str, Any]:
    reason = "a pull request's merge, CI or review already wakes you, so it may not be needed"
    return {"note": f"{data['about']}'s check-back: {reason}" if answers["redundant"] else None}


@question("checkback_note", checkback_noted)
def checkback_note(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    task, ask = (t := state[data["about"]]), state[t.ask]
    tracked = {
        c.id: c.title for c in state.live(Change) if c.lane == t.lane or c.id in t.brief or f"#{c.number}" in t.brief
    }
    return {"brief": task.brief, "ask": ask.words, "tracked": tracked}, {"redundant": CHECKBACK}


@question("defect", lambda state, data, answers: {"cluster": answers.get("cluster", "new")})
def defect(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    clusters = data["clusters"]
    options = {"new": "None of them: a different fault, even in the same code.", **dict.fromkeys(clusters)}
    ask = "Which known defect in `clusters` is `defect` another case of: the same fault, whatever its words?"
    return {"defect": data["defect"], "clusters": clusters}, {"cluster": Pick(ask, options)} if clusters else {}


def grouped(state: State, data: Mapping[str, Any], answers: Answers) -> dict[str, Any]:
    parent = {id: id for id in data["tasks"]}

    def root(id: str) -> str:
        return id if parent[id] == id else root(parent[id])

    for id, other in answers.items():
        if other != "alone":
            parent[root(id)] = root(other)
    roots = {id: root(id) for id in data["tasks"]}
    named = {root: state[id].group for id, root in roots.items() if state[id].group}
    return {"groups": {id: named.get(root, root) for id, root in roots.items()}}


@question("group", grouped)
def group(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    tasks = [state[id] for id in data["tasks"]]
    context = {"tasks": {task.id: {"brief": task.brief, "needs": dict(task.needs)} for task in tasks}}
    alone = {"alone": "None of them: it is separate work, even in the same code."}
    questions: Questions = {
        task.id: Pick(
            f"Which task in `tasks` does `tasks.{task.id}` belong with: the same change, so one builder does both in"
            " one pull request?",
            alone | {other.id: None for other in tasks if other.id != task.id},
        )
        for task in tasks
        if task.group is None and len(tasks) > 1
    }
    return context, questions


async def jev(context: dict[str, Any], questions: Questions) -> tuple[Answers, list[dict[str, Any]]]:
    from spawnllm import Binary, BinaryAnswer, DecideError, DecideKeyMissing, Label, LabelAnswer, Provider, decide

    if any(isinstance(q, Note) for q in questions.values()):
        return await sonnet(context, questions, [])
    asked = {key: Label(*q) if isinstance(q, Pick) else Binary(*q[:3]) for key, q in questions.items()}
    try:
        decision = await decide(context, asked, provider=Provider("jev", MODEL), timeout=JEV_SECONDS)
    except (TimeoutError, ValueError, DecideError, DecideKeyMissing):
        return await sonnet(context, questions, [])
    tokens = decision.input_tokens
    spent = [{"model": decision.model, "tokens": {"input": tokens}, "dollars": tokens * JEV_DOLLARS_PER_TOKEN}]
    answers: dict[str, bool | str] = {}
    for key, got in decision.answers.items():
        match got:
            case BinaryAnswer(p_yes=p) if p >= YES or p < NO:
                answers[key] = p >= YES
            case LabelAnswer(choice=choice, probabilities=chances) if chances[choice] >= PICKED:
                answers[key] = choice
            case _:
                return await sonnet(context, questions, spent)
    return answers, spent


async def sonnet(
    context: dict[str, Any], questions: Questions, spent: list[dict[str, Any]], *, cwd: str | None = None
) -> tuple[Answers, list[dict[str, Any]]]:
    fields = {"quote": {"type": "string"}, "note": {"type": "string"}}
    item = {"type": "object", "properties": fields, "required": list(fields), "additionalProperties": False}
    QUOTED = {"type": "array", "items": item}
    shapes = {
        k: {"enum": list(q.options)} if isinstance(q, Pick) else QUOTED if isinstance(q, Note) else {"type": "boolean"}
        for k, q in questions.items()
    }
    schema = {"type": "object", "properties": shapes, "required": list(questions), "additionalProperties": False}
    told = {k: q._asdict() for k, q in questions.items()}
    noted = any(isinstance(q, Note) for q in questions.values())
    claude_kw = {"tools": ("Read",), "permission_mode": "bypassPermissions"} if cwd else {"tools": ()}
    spec = RunSpec(
        prompt=json.dumps({"state": context, "questions": told}, ensure_ascii=False),
        model="sonnet",
        schema=schema,
        timeout=240 if cwd else NOTE_SECONDS if noted else max(SONNET_SECONDS, len(questions)),
        max_attempts=1,
        provider_configs={"claude": ClaudeConfig(system_prompt=SONNET_RULES, **claude_kw)},
        **({"agent": True, "cwd": cwd} if cwd else {}),
    )
    backend = ClaudeCliBackend()
    response = await spawnllm.run(spec, backend=backend)
    if response.error is not None:
        raise response.error.ex
    dollars, usage = backend.accounting(response.output.raw)
    raw = json.loads(response.output.raw)
    ev = next((e for e in reversed(raw) if e.get("type") == "result"), {}) if isinstance(raw, list) else raw
    model = max((mu := ev.get("modelUsage") or {}), key=lambda m: mu[m].get("costUSD", 0.0), default="sonnet")
    tokens = {kind: usage[f"{kind}_tokens"] for kind in ("input", "cache_creation_input", "cache_read_input", "output")}
    return json.loads(response.result.raw), [*spent, {"model": model, "tokens": tokens, "dollars": dollars}]


async def answer(name: str, state: State, data: Mapping[str, Any]) -> dict[str, Any]:
    build, reader = QUESTIONS[name]
    context, questions = build(state, data)
    answers, spent = await jev(context, questions) if questions else ({}, [])
    dollars = sum(call["dollars"] for call in spent)
    chars = len(json.dumps(context, ensure_ascii=False))
    return {"question": name, **reader(state, data, answers), "spent": spent, "dollars": dollars, "state_chars": chars}


@executor("judge")
async def judge(id: str, effect: Effect, state: State) -> Outcome | None:
    try:
        about = effect.data["about"]
        run = Run(id=f"run-{id}", wait=until(spend.BUDGET), role="judge", about=about, lane=spend.lane_of(state, about))
        if spend.stopped(state.put(run), run, time.time()):
            return "judge.held", about, dict(effect.data)
        lane = state.subjects.get(run.lane or "")
        bound = lane.context if effect.data["question"] == "advice" and isinstance(lane, Lane) else None
        data = effect.data | ({"owner": owner_lines(await context.owner_words(bound))} if bound else {})
        return "judge.answered", about, await answer(effect.data["question"], state, data)
    except Exception as error:
        q, target = effect.data.get("question"), effect.data.get("about")
        print(f"ccu: judge {q} on {target} dropped: {error}", file=sys.stderr)
        return None


def raw(s: Subject | None, state: State) -> str | None:
    if isinstance(s, Ask) and answered_card(state, s) is not None:
        return None
    return getattr(
        s,
        {Ask: "words", Task: "brief"}.get(type(s), "result" if isinstance(s, Run) and run_titled(s) else "_"),
        None,
    )


def title_order(s: Subject) -> tuple[int, str]:
    part = s.id.split("-")[1].split(".", 1)[0] if "-" in s.id else ""
    return (int(part) if part.isdigit() else -1, s.id)


def stale_title(s: Subject, state: State) -> bool:
    return bool(
        isinstance(s, Ask | Task | Run)
        and (text := raw(s, state))
        and s.title_digest != TITLE_DIGEST
        and (
            (s.title is None and s.title_digest is None)
            or (
                s.title
                and (
                    (s.open and isinstance(s, Ask | Task))
                    or not usable_title(s.title, text)
                    or (isinstance(s, Ask) and s.title.strip().lower() == text.strip().lower())
                )
            )
        )
    )


def unfinished(s: Subject, state: State) -> bool:
    return bool(
        isinstance(s, Ask | Task | Run)
        and s.title
        and s.title_digest == TITLE_DIGEST
        and (text := raw(s, state))
        and not usable_title(s.title, text)
    )


def titling(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    was = before.subjects
    changed = [
        s
        for s in after.subjects.values()
        if s is not (p := was.get(s.id)) and (text := raw(s, after)) and text != raw(p, before)
    ]
    if event.kind == "daemon.started":
        seen = set(event.data.get("titling", ()))
        stale = sorted((s for s in after.subjects.values() if stale_title(s, after)), key=title_order, reverse=True)
        if already := [s for s in stale if s.id in seen]:
            after = after.put(*(replace(s, title_digest=TITLE_DIGEST) for s in already))
        inflight = sum(1 for id in seen if (s := after.subjects.get(id)) and s.title_digest == TITLE_DIGEST)
        retry = sorted(
            (s for s in after.subjects.values() if s.id not in seen and unfinished(s, after)),
            key=title_order,
            reverse=True,
        )
        if batch := ([s for s in stale if s.id not in seen] + retry)[: max(0, RETITLE_INFLIGHT - inflight)]:
            if fresh := [s for s in batch if s.title_digest != TITLE_DIGEST]:
                after = after.put(*(replace(s, title_digest=TITLE_DIGEST) for s in fresh))
            changed += batch
    elif event.kind == "titled" and (prev := was.get(event.subject)) is not None and prev.title_digest == TITLE_DIGEST:
        if more := max((s for s in after.subjects.values() if stale_title(s, after)), key=title_order, default=None):
            after = after.put(replace(more, title_digest=TITLE_DIGEST))
            changed.append(more)
    return after, [*effects, *(Effect("title", {"about": s.id, "text": raw(s, after)}) for s in changed)]


AFTER.append(titling)


@executor("title")
async def title(id: str, effect: Effect, state: State) -> Outcome:
    name, about, text = TITLE["key_env"], effect.data["about"], effect.data["text"]
    if not (key := await config.secret(name)):
        if name not in UNTITLED:
            UNTITLED.add(name)
            print(f"no titles until [secrets] {name} gives a key", file=sys.stderr)
        return "title.off", about, {}
    sub, ask = state.subjects.get(about), state.subjects.get(spend.ask_of(state, about) or "")
    meta = [f"Kind: {type(sub).__name__.lower()}"] if sub else []
    meta += (
        [f"Ask: {ask.title}"] if isinstance(ask, Ask) and ask.id != about and usable_title(ask.title, ask.words) else []
    )
    body = config.text("voice/titles.md").strip()
    prompt = "\n".join([body, "", *meta, f"Record:\n{text}"])
    try:
        said = await spawnllm.call(prompt, backend=small(key))
    except BackendCallError:
        said = await spawnllm.call(prompt, backend=small(await config.secret(name, fresh=True) or key))
    digest = title_digest(body)
    cleaned = clean_title(said)
    return "titled", about, {"title": cleaned if usable_title(cleaned, text) else None, "text": text, "digest": digest}


def small(key: str) -> OpenAiEndpointBackend:
    return OpenAiEndpointBackend(TITLE["url"], TITLE["model"], api_key=key, reasoning_effort="low")


on("title.off")(lambda state, event: (state, []))


@on("titled")
def titled(state: State, event: Event) -> Result:
    if (s := state.subjects.get(event.subject)) and event.data.get("text") in (None, src := raw(s, state)):
        if isinstance(s, Ask) and answered_card(state, s) is not None or isinstance(s, Run) and not run_titled(s):
            return (state.put(replace(s, title=None)), []) if s.title is not None else (state, [])
        got = clean_title(event.data.get("title"))
        if usable_title(got, src):
            return state.put(replace(s, title=got, title_digest=event.data.get("digest") or s.title_digest)), []
        keep = clean_title(s.title) if usable_title(s.title, src) else None
        digest = event.data.get("digest") or s.title_digest
        if keep != s.title or digest != s.title_digest:
            return state.put(replace(s, title=keep, title_digest=digest)), []
    return state, []


on("judge.held")(lambda state, event: (state, [Effect("judge", dict(event.data))]))


@executor("rewrite")
async def rewrite(id: str, effect: Effect, state: State) -> Outcome | None:
    pid, doc, c, r = effect.data["post"], effect.data["doc"], (s := config.settings())["rewrite"], s["prices"]["gemini"]
    p = Run(id=f"run-{id}", wait=until(spend.BUDGET), role="judge", about=pid, lane=spend.lane_of(state, pid))
    if spend.stopped(state.put(p), p, time.time()):
        return None
    with tempfile.TemporaryDirectory() as d:
        (g := Path(d) / ".gemini").mkdir()
        mc = {"model": c["model"], "generateContentConfig": {"thinkingConfig": {"thinkingLevel": c["thinking_level"]}}}
        cfg = {"modelConfigs": {"customAliases": {c["alias"]: {"extends": "chat-base-3", "modelConfig": mc}}}}
        (g / "settings.json").write_text(json.dumps(cfg | {"tools": {"core": []}}))
        (Path(d) / "system.md").write_text(config.text("voice/rewrite.md"))
        env = {"GEMINI_SYSTEM_MD": f"{d}/system.md", "GEMINI_CLI_TRUST_WORKSPACE": "true"}
        spec = RunSpec(json.dumps(doc, ensure_ascii=False), c["alias"], cwd=d, env=env, timeout=180, max_attempts=1)
        res = await spawnllm.run(spec, backend=GeminiCliBackend())
    if res.error is not None:
        raise res.error.ex
    t, raw = json.loads(res.output.raw)["stats"]["models"][c["model"]]["tokens"], res.result.raw.strip().strip("`")
    k = {"input": t["prompt"] - t["cached"], "cache_read_input": t["cached"], "output": t["candidates"] + t["thoughts"]}
    call = {"model": c["model"], "tokens": k, "dollars": sum(n * r[f"{m}_tokens"] for m, n in k.items()) / 1e6}
    return "post.rewritten", pid, {"doc": hosts.parse_json(raw.removeprefix("json")), "was": doc, "spent": [call]}
