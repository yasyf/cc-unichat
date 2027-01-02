from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import sys
import tempfile
import time
from collections.abc import Callable, Mapping
from dataclasses import replace
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, NamedTuple
from weakref import WeakKeyDictionary

import httpx
import spawnllm
from jsonschema import Draft202012Validator
from spawnllm import GeminiCliBackend, RunSpec
from spawnllm.backends.openai_endpoint import OpenAiEndpointBackend
from spawnllm.proc import acapture_cli
from spawnllm.structured import extract_json_block

from . import config, context, hosts, pi, spend
from .changes import Approval, Change
from .doc import MANUAL, Doc, clean_title, title_rules, usable_title
from .effects import HOME, Outcome, executor, wait
from .model import OWNER, Ask, Decision, Effect, Event, Lane, Run, State, Subject, Task, dashboard, until
from .pages import Page, answered_card, option_labels, page_title, run_titled
from .reduce import AFTER, Result, drive_root_lane, on, owning, unanswered
from .speak import AUTHOR_SECONDS, flat, prefix, problems

MODEL, JEV_DOLLARS_PER_TOKEN = "jev-1.14.0", 0.042 / 1_000_000
YES, NO, PICKED = 0.7, 0.3, 0.6
JEV_SECONDS, SONNET_SECONDS, NOTE_SECONDS = 4.0, 15, 90
ROUTE_ASKS, RETITLE_INFLIGHT = 5, 8
UNTITLED, TITLE, title_wait = set[str](), config.settings()["title"], wait
TITLE_BACKOFF, TITLE_MAX_WAIT, TITLE_TIMEOUT, TITLE_LIMIT = (2.0, 4.0, 8.0, 16.0), 60.0, 30, 2
TITLE_GATE: WeakKeyDictionary[asyncio.AbstractEventLoop, list[Any]] = WeakKeyDictionary()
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
    default = drive_root_lane(state.subjects)
    priorities = [key.removeprefix("priority.") for key, yes in answers.items() if key.startswith("priority.") and yes]
    project, opened, new = answers.get("project", default), answers.get("opens", "none"), f"lane-{data['about']}"
    opens = {}
    if opened == "priority":
        priorities, opens = [new, *priorities], {new: 1}
    elif opened == "project" and project == default:
        project, opens = new, {new: 2}
    lane = (priorities or [project])[0]
    return {"lane": lane, "project": project, "priorities": priorities, "opens": opens, "channel": data["channel"]}


@question("route", routed)
def route(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    msg = state[data["about"]]
    if isinstance(card := state.subjects.get(msg.about), Decision):
        doc = Doc.of(card.doc)
        q = doc.title or (f"Merge “{state[card.change].title}”?" if isinstance(card, Approval) else "")
        opts = [o.label for o in doc.options.options] if doc.options else []
        return {"message": msg.words, "card": {"question": q, "options": opts}}, {"answers": ANSWERS}
    default = drive_root_lane(state.subjects)
    lanes = {default: Lane(id=default, wait=OWNER, channel=dashboard(default))} | {
        ln.id: ln for ln in state.of(Lane) if ln.stopped is None
    }
    live = [a for a in state.live(Ask) if a.id != msg.id]
    asks = {id: [a.title or a.words for a in live if id in (a.lane, a.project)][-ROUTE_ASKS:] for id in lanes}
    kinds = {k: "priority" if ln.rank < 2 else "project" for k, ln in lanes.items()}
    pg = {id: page_title(state, p) for id in lanes if isinstance(p := state.subjects.get(f"page-{id}"), Page)}
    rows = {
        k: {"kind": kinds[k], "channel": ln.channel, "page": pg.get(k, ""), "asks": asks[k]}
        | ({"title": ln.title} if ln.title else {})
        for k, ln in lanes.items()
    }
    projects = {default: "No other project fits, or the message is about the work as a whole."} | {
        k: f"The project in `lanes.{k}` (`channel`, `page` title and `asks`)."
        for k, ln in lanes.items()
        if ln.rank >= 2 and k != default
    }
    questions: Questions = {"opens": OPENS}
    if len(projects) > 1:
        questions["project"] = Pick(
            "Which project in `lanes` does `message` (in `channel`) belong to: the one whose `channel`, `page` or"
            " `asks` it continues, answers, corrects, asks status of or adds to? A message in a project's own"
            " `channel` belongs there unless it clearly names another.",
            projects,
        )
    for k in (k for k, ln in lanes.items() if ln.rank < 2):
        questions[f"priority.{k}"] = Yes(
            f"Does `message` (in `channel`) belong to the priority `lanes.{k}`: does it continue, answer, correct,"
            f" ask status of or add to `lanes.{k}` (`channel`, `page` or `asks`)?",
            no="It is about other work, even work in the same project.",
        )
    return {"message": msg.words, "channel": data.get("channel"), "lanes": rows}, questions


def owner_lines(words: Mapping[str, str]) -> list[str]:
    brief = enumerate(words.get("brief.md", "").splitlines(), 1)
    told = [f"brief.md line {n}: {text}" for n, text in brief if text.strip()]
    heads = ((path, context.HEADING.search(text)) for path, text in words.items() if path.startswith("constraints/"))
    return told + [f"{Path(path).stem.partition('-')[0]}: {head[1]}" for path, head in heads if head]


ADVICE = Note(
    "`post` has already gone to the owner (an async edit may still reword it; this note will not), with any"
    " `visuals` or decision `card`. Weigh it against the owner's burden, given `wrote`, `owner` (standing words),"
    " `open` (other waiting decisions) and `reports`: what they must read to act, what waits on them, and where a"
    " picture, `compare` or applet beats words. Skip defining terms they used or shown in a picture. Give one short"
    " note of forward guidance for later posts (empty `quote` or one exact sentence), or none if nothing changes."
)
TASK_ADVICE = Note(
    "`post` is a task brief for a worker, not a post. Flag any conflict with `wrote` (the ask) or `owner` (standing"
    " brief/constraints) in one short note (empty `quote` or one exact sentence), or none if nothing conflicts."
)


def advised(state: State, data: Mapping[str, Any], answers: Answers) -> dict[str, Any]:
    a = state[data["about"]]
    docs = [] if isinstance(a, Page | Task) else ([a.doc, a.doc["thread"]] if "thread" in a.doc else [a.doc])
    found = [p for d in docs for p in problems(Doc.of(d), state)]
    said = [f"“{q}”: {c['note']}" if (q := c["quote"].strip()) else c["note"] for c in answers.get("note", [])]
    return {"note": "\n".join([*found, *said]) or None}


@question("advice", advised)
def advice(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    about = state[data["about"]]
    if isinstance(about, Page | Task):
        ids = () if isinstance(about, Task) else (about.id.removeprefix("page-"), about.about)
        card = next((s for k in ids if isinstance(s := state.subjects.get(k), Decision)), None)
        ask = owning(state, about.ask if isinstance(about, Task) else (card.ask if card and card.ask else about.about))
        drawn = about.brief if isinstance(about, Task) else about.doc
        told = {"post": drawn, "wrote": [ask.words] if ask else [], "owner": data.get("owner", [])}
        return told | ({"card": card.doc} if card else {}), {"note": TASK_ADVICE if isinstance(about, Task) else ADVICE}
    ask = owning(state, about.about)
    wrote = [a.words for a in (ask, *unanswered(state, about)) if a]
    tasks = {t.id: t.brief for t in state.of(Task) if ask and t.ask == ask.id}
    reports = {tasks[r.about]: r.result for r in state.of(Run) if r.about in tasks and r.result}
    opened = {d.id: flat(d.doc) for d in state.live(Decision) if ask and d.ask == ask.id and d.id != about.about}
    docs = (about.doc, about.doc["thread"]) if "thread" in about.doc else (about.doc,)
    visuals = [b for d in docs for b in d.get("blocks", ()) if b.get("kind") == "visual"]
    told = {"post": flat(about.doc), "wrote": wrote, "owner": data.get("owner", []), "open": opened}
    extra = ({"visuals": visuals} if visuals else {}) | ({"reports": json.dumps(reports)[-8000:]} if reports else {})
    return told | extra, {"note": ADVICE}


def title_digest(body: str) -> str:
    return hashlib.sha256(f"{body}\n{title_rules()}".encode()).hexdigest()[:16]


TITLE_DIGEST = title_digest(config.text("voice/titles.md").strip())


def picked(s: State, d: Mapping[str, Any], a: Answers) -> dict[str, Any]:
    c = s[d["about"]]
    return {"answer": c.answer, "picked": [lb for n, lb in enumerate(option_labels(c)) if a.get(str(n))]}


@question("picks", picked)
def picks(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    c, opts = (card := state[data["about"]]), dict(enumerate(option_labels(card)))
    ask = "`answer` is the owner's own words answering `card`. Does it pick `options.{}`, alone or with others?"
    yes = "It picks that option, alone or combined with another."
    no = "It names a different option, or an answer of their own that no option names."
    return {"card": c.doc, "answer": c.answer, "options": opts}, {str(n): Yes(ask.format(n), yes, no) for n in opts}


def carried(state: State, data: Mapping[str, Any], answers: Answers) -> dict[str, Any]:
    return {"compatible": answers["compatible"], **named(data, ("tap", "approved", "head", "commits", "files"))}


@question("port", lambda state, data, answers: {"faithful": answers["faithful"], "span": data["span"]})
def port(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    return named(data, ("source", "port")), {"faithful": PORTS}


@question("compatible", carried)
def compatible(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    c = state[data["about"]]
    ctx = {"change": {"title": c.title, "body": c.body}} | named(data, ("scope", "same_patch", "commits", "files"))
    return ctx, {"compatible": CARRIES if data.get("approved") else APPROVES}


def checkback_noted(state: State, data: Mapping[str, Any], answers: Answers) -> dict[str, Any]:
    reason = "a pull request's merge, CI or review already wakes you, so it may not be needed"
    return {"note": f"{data['about']}'s check-back: {reason}" if answers["redundant"] else None}


@question("checkback_note", checkback_noted)
def checkback_note(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    t = state[data["about"]]
    tr = {c.id: c.title for c in state.live(Change) if c.lane == t.lane or c.id in t.brief or f"#{c.number}" in t.brief}
    return {"brief": t.brief, "ask": state[t.ask].words, "tracked": tr}, {"redundant": CHECKBACK}


@question("defect", lambda state, data, answers: {"cluster": answers.get("cluster", "new")})
def defect(state: State, data: Mapping[str, Any]) -> tuple[dict[str, Any], Questions]:
    clusters = data["clusters"]
    options = {"new": "None of them: a different fault, even in the same code.", **dict.fromkeys(clusters)}
    ask = "Which known defect in `clusters` is `defect` another case of: the same fault, whatever its words?"
    return {"defect": data["defect"], "clusters": clusters}, {"cluster": Pick(ask, options)} if clusters else {}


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
    f = {"quote": {"type": "string"}, "note": {"type": "string"}}
    item = {"type": "object", "properties": f, "required": list(f), "additionalProperties": False}
    qt = {"type": "array", "items": item}
    sh = {
        k: {"enum": list(q.options)} if isinstance(q, Pick) else qt if isinstance(q, Note) else {"type": "boolean"}
        for k, q in questions.items()
    }
    schema = {"type": "object", "properties": sh, "required": list(questions), "additionalProperties": False}
    told, noted = {k: q._asdict() for k, q in questions.items()}, any(isinstance(q, Note) for q in questions.values())
    to = 240 if cwd else NOTE_SECONDS if noted else max(SONNET_SECONDS, len(questions))
    p = json.dumps({"state": context, "questions": told}, ensure_ascii=False)
    rules = f"{SONNET_RULES}\n\nReply with only one JSON object matching this JSON Schema:\n{json.dumps(schema)}"
    out, call = await pi_once(p, "sonnet", rules, effort="medium", timeout=to, cwd=cwd)
    answers = json.loads(extract_json_block(out))
    Draft202012Validator(schema).validate(answers)
    return answers, [*spent, call]


async def pi_once(
    prompt: str, model: str, rules: str, *, effort: str, timeout: float, cwd: str | None = None
) -> tuple[str, dict[str, Any]]:
    profile = {
        "pi_mcp": False,
        "args": ["--no-session", "--system-prompt", rules, *(("--tools", "read") if cwd else ("--no-tools",))],
    }
    provider, resolved = pi.resolve_model("judge", {"model": model})
    agent_dir, _ = pi.prepare_home(HOME / "pi", "judge", profile, ())
    key = await config.secret("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_API_KEY", "")
    env = (
        os.environ | {"PI_CODING_AGENT_DIR": str(agent_dir), "ANTHROPIC_API_KEY": key} | config.settings()["pi"]["env"]
    )
    argv = pi.pi_argv(provider, resolved, effort, profile, mode="json")
    got = await acapture_cli(argv, input=prompt, env=env, cwd=cwd, timeout=timeout)
    tr = pi.Translator()
    res = next((r for e in pi.iter_ndjson(got.stdout.encode()) if (r := tr.translate(e)).get("type") == "result"), None)
    if res is None or res["is_error"]:
        raise RuntimeError(res["result"] if res else got.stderr.strip() or f"pi exited {got.returncode}")
    [(used, u)] = res["modelUsage"].items()
    inp, cr, cw5, cw1, out = tr.usage[used]
    tokens = {"input": inp, "cache_creation_input": cw5 + cw1, "cache_read_input": cr, "output": out}
    return res["result"], {"model": used, "tokens": tokens, "dollars": u["costUSD"]}


async def answer(name: str, state: State, data: Mapping[str, Any]) -> dict[str, Any]:
    build, reader = QUESTIONS[name]
    ctx, qs = build(state, data)
    ans, spent = await jev(ctx, qs) if qs else ({}, [])
    dollars, chars = sum(c["dollars"] for c in spent), len(json.dumps(ctx, ensure_ascii=False))
    return {"question": name, **reader(state, data, ans), "spent": spent, "dollars": dollars, "state_chars": chars}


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
        q, to = effect.data.get("question"), effect.data.get("about")
        print(f"ccu: judge {q} on {to} dropped: {error}", file=sys.stderr)
        return None


def raw(s: Subject | None, state: State) -> str | None:
    if isinstance(s, Ask) and (s.title_digest == MANUAL or answered_card(state, s) is not None):
        return None
    attr = {Ask: "words", Task: "brief"}.get(type(s), "result" if isinstance(s, Run) and run_titled(s) else "_")
    return getattr(s, attr, None)


def title_order(s: Subject) -> tuple[int, str]:
    part = s.id.split("-")[1].split(".", 1)[0] if "-" in s.id else ""
    return (int(part) if part.isdigit() else -1, s.id)


def stale_title(s: Subject, state: State) -> bool:
    if not (isinstance(s, Ask | Task | Run) and s.title_digest != TITLE_DIGEST and (t := raw(s, state))):
        return False
    same = isinstance(s, Ask) and bool(s.title) and s.title.strip().lower() == t.strip().lower()
    return (s.open and isinstance(s, Ask | Task)) or not usable_title(s.title, t) or same


def unfinished(s: Subject, state: State) -> bool:
    t = raw(s, state) if isinstance(s, Ask | Task | Run) and s.title and s.title_digest == TITLE_DIGEST else None
    return bool(t and not usable_title(s.title, t))


def titling(before: State, after: State, event: Event, effects: list[Effect]) -> Result:
    was, subs = before.subjects, after.subjects
    changed = [
        s
        for i in after.changed(before)
        if (s := subs.get(i)) is not None and (t := raw(s, after)) and t != raw(was.get(i), before)
    ]
    stale_out: list[Subject] = []
    if event.kind == "daemon.started":
        seen = set(event.data.get("titling", ()))
        uncurrent = (subs[i] for d in subs.digests if d != TITLE_DIGEST for i in after.linked("title_stale", d))
        stale = sorted((s for s in uncurrent if stale_title(s, after)), key=title_order, reverse=True)
        inflight = event.data.get("retitling", 0)
        retry = sorted(
            (s for i in after.linked("title_bad", TITLE_DIGEST) if i not in seen and unfinished(s := subs[i], after)),
            key=title_order,
            reverse=True,
        )
        stale_out = ([s for s in stale if s.id not in seen] + retry)[: max(0, RETITLE_INFLIGHT - inflight)]
        if mark := [s for s in stale if s.id in seen] + [s for s in stale_out if s.title_digest != TITLE_DIGEST]:
            after = after.put(*(replace(s, title_digest=TITLE_DIGEST) for s in mark))
    elif event.kind == "titled" and event.data.get("stale"):
        seen = set(event.data.get("titling", ()))
        cands = (
            subs[i]
            for d in subs.digests
            if d != TITLE_DIGEST
            for i in after.linked("title_stale", d)
            if i not in seen
        )
        if more := next((s for s in sorted(cands, key=title_order, reverse=True) if stale_title(s, after)), None):
            after = after.put(replace(more, title_digest=TITLE_DIGEST))
            stale_out = [more]
    made = [Effect("title", {"about": s.id, "text": raw(s, after)}) for s in changed]
    made += [Effect("title", {"about": s.id, "text": raw(s, after), "stale": True}) for s in stale_out]
    return after, [*effects, *made]


AFTER.append(titling)


def retry_after(raw: str | None) -> float | None:
    if not (val := (raw or "").strip()):
        return None
    try:
        return max(0.0, s) if math.isfinite(s := float(val)) else None
    except ValueError:
        try:
            return max(0.0, dt.timestamp() - time.time()) if (dt := parsedate_to_datetime(val)).tzinfo else None
        except (TypeError, ValueError):
            return None


async def call_title(name: str, key: str, prompt: str) -> str:
    loop, attempt, refreshed, waited_to = asyncio.get_running_loop(), 0, False, 0.0
    gate = TITLE_GATE.setdefault(loop, [asyncio.Semaphore(TITLE_LIMIT), 0.0])
    while True:
        async with gate[0]:
            if (due := gate[1]) > (base := max(loop.time(), waited_to)):
                await title_wait(due - base)
                waited_to = due
            try:
                return await spawnllm.call(prompt, backend=small(key))
            except (httpx.HTTPStatusError, httpx.TransportError, TimeoutError) as err:
                status = err.response.status_code if isinstance(err, httpx.HTTPStatusError) else None
                ra = retry_after(err.response.headers.get("retry-after")) if status is not None else None
                if status == 401 and not refreshed:
                    refreshed, fresh = True, await config.secret(name, fresh=True)
                    if not fresh or fresh == key:
                        raise
                    key = fresh
                    continue
                ok = status is None or status in (408, 429) or 500 <= status < 600
                if not ok or attempt >= len(TITLE_BACKOFF) or (ra is not None and ra > TITLE_MAX_WAIT):
                    raise
                delay, target = (d := max(TITLE_BACKOFF[attempt], ra or 0.0)), loop.time() + d
                if status == 429 or ra is not None:
                    gate[1] = max(gate[1], target)
        await title_wait(delay)
        waited_to, attempt = target, attempt + 1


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
    meta += [f"Ask: {ask.title}"] if isinstance(ask, Ask) and ask.id != about and usable_title(ask.title) else []
    body = config.text("voice/titles.md").strip()
    c = clean_title(await call_title(name, key, "\n".join([body, "", *meta, f"Record:\n{text}"])))
    return "titled", about, {"title": c if usable_title(c, text) else None, "text": text, "digest": title_digest(body)}


def small(key: str) -> OpenAiEndpointBackend:
    be = OpenAiEndpointBackend(TITLE["url"], TITLE["model"], api_key=key, reasoning_effort="low")
    go, res = be.aexecute, be.resolve

    def resolve(r: httpx.Response, spec: RunSpec) -> Any:
        if not r.is_success:
            raise httpx.HTTPStatusError(f"HTTP {r.status_code}: {r.text[:240]}", request=r.request, response=r)
        if (out := res(r, spec)).error is not None:
            raise out.error.ex
        return out

    be.resolve, be.aexecute = resolve, lambda s: go(replace(s, timeout=min(s.timeout, TITLE_TIMEOUT)))
    return be


on("title.off")(lambda state, event: (state, []))
on("judge.held")(lambda state, event: (state, [Effect("judge", dict(event.data))]))


@on("titled")
def titled(state: State, event: Event) -> Result:
    if (s := state.subjects.get(event.subject)) and event.data.get("text") in (None, src := raw(s, state)):
        if isinstance(s, Ask) and answered_card(state, s) is not None or isinstance(s, Run) and not run_titled(s):
            return (state.put(replace(s, title=None)), []) if s.title is not None else (state, [])
        got, digest = clean_title(event.data.get("title")), event.data.get("digest") or s.title_digest
        keep = got if usable_title(got, src) else clean_title(s.title) if usable_title(s.title, src) else None
        if keep != s.title or digest != s.title_digest:
            return state.put(replace(s, title=keep, title_digest=digest)), []
    return state, []


@on("ask.title")
def manual_title(state: State, event: Event) -> Result:
    text = " ".join(clean_title(event.data.get("title")).split())
    return state.put(replace(state[event.subject], title=text, title_digest=MANUAL)), []


@executor("author")
async def author(id: str, effect: Effect, state: State) -> Outcome:
    pid, doc = effect.data["post"], effect.data["doc"]
    p = Run(id=f"run-{id}", wait=until(spend.BUDGET), role="judge", about=pid, lane=spend.lane_of(state, pid))
    if spend.stopped(state.put(p), p, time.time()):
        return "post.authored", pid, {"doc": doc, "was": doc}
    try:
        told = "\n\n".join((prefix(), config.text("voice/author.md"), config.text("voice/keep.md")))
        prompt = json.dumps(doc, ensure_ascii=False)
        out, call = await pi_once(prompt, "opus", told, effort="low", timeout=AUTHOR_SECONDS)
        return "post.authored", pid, {"doc": unfenced(out), "was": doc, "spent": [call]}
    except Exception as error:
        print(f"ccu: author {pid} goes out as drafted: {error}", file=sys.stderr)
        return "post.authored", pid, {"doc": doc, "was": doc}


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
        (Path(d) / "system.md").write_text("\n\n".join(map(config.text, ("voice/rewrite.md", "voice/keep.md"))))
        env = {"GEMINI_SYSTEM_MD": f"{d}/system.md", "GEMINI_CLI_TRUST_WORKSPACE": "true"}
        spec = RunSpec(json.dumps(doc, ensure_ascii=False), c["alias"], cwd=d, env=env, timeout=180, max_attempts=1)
        res = await spawnllm.run(spec, backend=GeminiCliBackend())
    if res.error is not None:
        raise res.error.ex
    t = json.loads(res.output.raw)["stats"]["models"][c["model"]]["tokens"]
    k = {"input": t["prompt"] - t["cached"], "cache_read_input": t["cached"], "output": t["candidates"] + t["thoughts"]}
    call = {"model": c["model"], "tokens": k, "dollars": sum(n * r[f"{m}_tokens"] for m, n in k.items()) / 1e6}
    return "post.rewritten", pid, {"doc": unfenced(res.result.raw), "was": doc, "spent": [call]}


def unfenced(raw: str) -> Any:
    return hosts.parse_json(raw.strip().strip("`").removeprefix("json"))
