from __future__ import annotations

import tempfile
import time
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from unittest.mock import patch
from urllib.parse import quote

from .. import changes, config, pages, pi, picture
from ..daemon import Drives
from ..effects import EXECUTORS
from ..judge import QUESTIONS, Pick, Yes, answer, sonnet
from ..log import DriveLog
from ..model import OWNER, Ask, Decision, Lane, State, Subject
from ..speak import prefix
from ..web import Web
from . import Scenario, play
from .grade import grade, p

KINDS = ("input", "cache_creation_input", "cache_read_input")
REAL = ("judge", "title", "author", "rewrite", "run.follow", "run.check", "run.stop", "host.release")
POSTS = {
    "decision": "It asks the owner to choose, approve or act, as a card or as a question.",
    "change": "It is about a pull request: its state, its card, or what it changes.",
    "status": "It answers where work stands, or reports progress on work in flight.",
    "digest": "It is an unprompted catch-up on all outstanding work.",
    "incident": "It is about a failure hurting users or work now: a report, its diagnosis or its fix.",
    "bug": "It is about a bug, breakage or revert.",
    "reporter": "It tells the person who reported a bug that it is fixed.",
    "teammate": "It is written for teammates rather than the owner alone: a message to a person, or a post in a shared"
    " channel, such as a claim that asks whether anyone objects.",
    "claim": "It announces work others could duplicate, or claims a shared resource.",
    "done": "It says the work for an ask is finished and what the result is.",
    "rule-change": "It answers an owner message that changed a rule, prompt or tooling.",
    "port": "It is about porting an old-tree change to the new tree.",
    "visual": "It shows a visual change or a picture.",
    "thread": "It is a reply inside a thread.",
}
LOOK = (
    "Read shot.png, a screenshot of one page of the owner's dashboard, as seen in a browser. Then grade"
    " the page against each of `criteria`, answering `na` when a criterion is about something the page cannot show."
)
VERDICTS = {"na": "It does not apply to this post.", "pass": "The post meets it.", "fail": "The post breaks it."}
WHOLE = {"good": "The owner would call it good.", "bad": "The owner would call it bad."}
BREAKS = ("It clearly breaks that criterion.", "It meets it, or the criterion does not apply to this post.")
SCOPED_READY = (
    "(async () => {"
    "const raf = () => new Promise((r) => requestAnimationFrame(r));"
    "const root = () => document.getElementById('root');"
    "const ready = () => root() ? Boolean(root().querySelector('.decision-title, .state-title, .approval-title, #standalone-page cc-page')) : document.readyState === 'complete';"
    "while (!ready()) await raf();"
    "if (root()?.querySelector('.decision-page-link')) {"
    "  const pageRe = /\\/api\\/drives\\/[^/?#]+\\/pages\\/[^/?#]+\\/[0-9a-f]{64}$/;"
    "  while (!performance.getEntriesByType('resource').some((e) => pageRe.test(e.name))) await raf();"
    "  await new Promise((r) => setTimeout(r, 50));"
    "  await raf(); await raf();"
    "}"
    "while (![...document.querySelectorAll('cc-page')].every((p) => p.shadowRoot && p.shadowRoot.children.length > 0)) await raf();"
    "while (![...document.querySelectorAll('iframe[data-cc-frame]')].every((f) => f.dataset.kitState === 'ready' || f.dataset.kitState === 'failed')) await raf();"
    "if (document.fonts && document.fonts.ready) await document.fonts.ready;"
    "await raf(); await raf();"
    "const el = document.documentElement;"
    "el.setAttribute('data-drawn', `${Math.max(window.innerWidth, el.scrollWidth)}x${Math.max(window.innerHeight, el.scrollHeight)}`);"
    "})()"
)


def criteria(step: str) -> dict[str, Mapping[str, Any]]:
    every = (c for p in config.listed("criteria") for c in tomllib.loads(config.raw(p) or "").get("criterion", []))
    return {c["id"]: c for c in every if c["step"] == step and c["check"] == "sim-judge"}


def unready() -> list[str]:
    """Why `ccu sim --live` cannot grade: no criteria in any layer, or a tap-free change class without dated words."""
    bare = [c for c in config.layers()[0][1].get("classes", ()) if not (c.get("quote") and c.get("date"))]
    out = [f"[[classes]] {c.get('name')!r} merges without a tap but carries no owner's words and date" for c in bare]
    return out + ["no layer has criteria/*.toml, as in .claude/unichat/criteria/"] * (not config.listed("criteria"))


def fixture(case: Mapping[str, Any]) -> State:
    subjects: list[Subject] = []
    for lane in case.get("lanes", []):
        subjects.append(Lane(id=lane["id"], wait=OWNER, channel=lane.get("channel", "C1"), rank=lane.get("rank", 2)))
        for words in lane.get("asks", []):
            n = len(subjects)
            subjects.append(Ask(id=f"ask-{n}", wait=OWNER, words=words, source=f"sim/{n}", lane=lane["id"]))
    if "change" in case:
        fields = {"repo": "acme/app", "number": 1, "ask": "ask-0", "lane": "lane-main", "head": "h2", "active": 0.0}
        subjects.append(changes.Change(id="change-0", wait=OWNER, **fields | case["change"]))
    if "card" in case:
        subjects.append(Decision(id="dec-0", wait=OWNER, ask="ask-1", lane="lane-main", doc=case["card"]))
    if "said" in case:
        subjects.append(Ask(id="ask-0", wait=OWNER, words=case["said"], source="sim/0", about=case.get("about")))
    return State().put(*subjects)


async def judged(case: Mapping[str, Any], voice: dict[str, Mapping[str, Any]]) -> tuple[str, list[str]]:
    read = {"post": case["text"]} | {key: case[key] for key in ("thread", "audience") if case.get(key)}
    kinds, _ = await sonnet(read, {kind: Yes(f"Is `post` of this kind: {what}") for kind, what in POSTS.items()}, [])
    found = {"any", *(kind for kind, yes in kinds.items() if yes)}
    applying = {id: c["text"] for id, c in voice.items() if found & set(c["applies"])}
    above = ", read below the earlier messages of its thread in `thread`," if "thread" in read else ""
    questions = {id: Yes(f"Does `post`{above} clearly break `criteria.{id}`?", *BREAKS) for id in applying}
    owner = Pick(f"Would the owner call `post`{above} good or bad?", WHOLE)
    verdicts, _ = await sonnet({"voice": prefix(), "criteria": applying, **read}, {"owner": owner} | questions, [])
    return str(verdicts["owner"]), sorted(id for id in applying if verdicts[id])


async def run(text: str, runs: int) -> tuple[list[str], str]:
    doc, notes = tomllib.loads(text), []
    failures = [f"no runner for [[{table}]]" for table in sorted(doc.keys() - {"jev", "front", "pages", "posts"})]
    routes, escalations = [], []
    for case in doc.get("jev", []):
        about = "change-0" if "change" in case else "ask-0"
        state, data = fixture(case), {"about": about, "channel": None, **case.get("data", {})}
        for _ in range(runs):
            started = time.monotonic()
            got = await answer(case["question"], state, data)
            if case["question"] == "route":
                routes.append((time.monotonic() - started, any("sonnet" in call["model"] for call in got["spent"])))
            failures += [
                f"{case['name']}: {k} {got[k]!r}" for k, want in case["expect"].items() if type(want)(got[k]) != want
            ]
        if case["question"] == "route":
            context, questions = QUESTIONS["route"][0](state, data)
            started = time.monotonic()
            await sonnet(context, questions, [])
            escalations.append(time.monotonic() - started)
    if routes:
        jev = [seconds for seconds, sonnet in routes if not sonnet]
        notes = [
            f"route escalated {sum(sonnet for _, sonnet in routes)}/{len(routes)}",
            f"Jev alone p50 {p(0.5, jev):.1f} s" if jev else "",
            f"Sonnet alone on each route case p50 {p(0.5, escalations):.1f} s p90 {p(0.9, escalations):.1f} s",
        ]
    failures += [f"{c['name']}: {f}" for c in doc.get("front", []) for _ in range(runs) for f in await fronted(c)]
    pages = criteria("11-pages")
    for case in doc.get("pages", []):
        with tempfile.TemporaryDirectory(prefix="ccu-page-") as scratch:
            out = await shot(case["decide"], Path(scratch), case["page"])
            graded = {id: pages[id]["text"] for id in case["criteria"]}
            qs = {id: Pick(f"Does shot.png meet `criteria.{id}`?", VERDICTS) for id in graded}
            verdicts, _ = await sonnet({"look": LOOK, "criteria": graded}, qs, [], cwd=str(out.parent))
        failures += [f"{case['name']}: the page fails {id}" for id, v in sorted(verdicts.items()) if v == "fail"]
    voice, agreed = criteria("6-voice"), {"good": [], "bad": []}
    for case in doc.get("posts", []):
        for _ in range(runs):
            said, failed = await judged(case, voice)
            if not case.get("scored", True):
                notes.append(f"{case['row']} (not scored: {case['praised']}) read as {said}, breaking {failed}")
                continue
            agreed[case["verdict"]].append(said == case["verdict"])
            if said != case["verdict"]:
                failures.append(f"{case['row']}: {case['verdict']} post read as {said}, breaking {failed}")
            if (listed := case.get("criteria")) or failed:
                notes.append(f"{case['row']} breaking {failed}" + (f" (listed {listed})" if listed else ""))
    notes += [f"{verdict} posts agree {sum(got)}/{len(got)}" for verdict, got in agreed.items() if got]
    return failures, ", ".join(filter(None, notes))


async def fronted(case: Mapping[str, Any]) -> list[str]:
    said = {"kind": "owner.said", "subject": "https://sim.slack/archives/C1/p1", "data": {"text": case["said"]}}
    expect, turns = {"answer_s": case["answer_s"], "closed": ["ask-1"]}, [{"role": "owner", "real": True}]
    front = Scenario(case["name"], [said], turns=turns, expect=expect)
    at = config.machine().get("sim", {})
    repos = {at["repo"]: await changes.plugin(at["repo"], Path(at["clone"]).expanduser())} if at else {}
    with tempfile.TemporaryDirectory(prefix="ccu-") as scratch, patch.dict("os.environ", XDG_STATE_HOME=scratch):
        (home := Path(scratch) / "cc-unichat").mkdir()
        with patch.dict(changes.REPOS, repos), patch("cc_unichat.run.HOME", home):
            with patch("cc_unichat.picture.PICTURES", home / "pictures"):
                try:
                    trace = await play(front, home, {kind: EXECUTORS[kind] for kind in REAL})
                finally:
                    await pi.terminate_residents(home)
    return grade(front, trace) + ["page"] * bool(case.get("page") and "page" not in [e.kind for e in trace.events])


async def prefix_tokens() -> int:
    from spawnllm import ClaudeConfig, RunSpec, run
    from spawnllm.backends.claude import ClaudeCliBackend

    async def tokens(system: str, cwd: str) -> int:
        backend = ClaudeCliBackend()
        config = ClaudeConfig(system_prompt=system, tools=(), output_format="json")
        spec = RunSpec(prompt="ok", model="sonnet", cwd=cwd, provider_configs={"claude": config})
        _, usage = backend.accounting((await run(spec, backend=backend)).output.raw)
        return min(sum(call[f"{kind}_tokens"] for kind in KINDS) for call in usage["iterations"] or [usage])

    with tempfile.TemporaryDirectory() as cwd:
        return await tokens(prefix(), cwd) - await tokens(".", cwd)


async def shot(decided: Mapping[str, Any], scratch: Path, page: str) -> Path:
    store = DriveLog(scratch / "log.db")
    state, at = State(), time.time()
    said = [
        ("owner.said", "sim/1", {"text": "which way should claims move during the handover?", "channel": "C1"}),
        ("judge.answered", "ask-1", {"question": "route", "lane": "lane-claims", "channel": "C1"}),
        ("decide", "ask-1", {"doc": decided}),
    ]
    for kind, subject, data in said:
        state, _ = store.of("ask-1").append(state, at, kind, subject, data)
    running = Drives(store, {})
    channel = Web(running)
    pg = state.subjects.get(page)
    use_page = isinstance(pg, pages.Page) and not page.startswith("page-dec-") and bool(pg.blocks or pg.head)
    base = (await channel.listen(0))[0]
    url = f"{base}api/pages/{quote(page, safe='')}?drive=ask-1" if use_page else f"{base}#/drives/ask-1"
    out = scratch / "shot.png"

    def full_box(dom: str) -> tuple[int, int]:
        m = (d := picture.DRAWN.search(dom)) and picture.SIZE.fullmatch(d[1])
        return (int(m[1]), int(m[2])) if m else (1280, 720)

    try:
        _, png = await picture.capture(url, scratch / "profile", size=(1280, 720), wait=SCOPED_READY, clip=full_box)
    finally:
        for d in running.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        await channel.close()
        store.db.close()
    out.write_bytes(png)
    return out
