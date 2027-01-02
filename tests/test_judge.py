from __future__ import annotations

import json
import os
import sys
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import jsonschema
import pytest
import spawnllm

from cc_unichat import changes, config, doc, judge, pages, run, spend, web
from cc_unichat.changes import Change
from cc_unichat.curate import Curation
from cc_unichat.daemon import Daemon
from cc_unichat.judge import JEV_DOLLARS_PER_TOKEN, MODEL, QUESTIONS, Note, Pick, Yes, answer
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Run, State, Task
from cc_unichat.reduce import MAIN
from tests.test_reduce import Story

pytestmark = pytest.mark.anyio
CONTEXT_CHARS = 10_000


CARD = {"title": "Ship when?", "blocks": [{"kind": "options", "options": [{"label": "Friday"}, {"label": "Monday"}]}]}
SAID_DOC = {"blocks": [{"kind": "text", "text": "Packages are drafted."}]}


def lanes() -> State:
    return State().put(
        Lane(id="lane-main", wait=OWNER, channel="C1"),
        Lane(id="lane-uploads", wait=OWNER, channel="C1"),
        Lane(id="lane-launch", wait=OWNER, channel="C1", rank=1),
        Ask(id="ask-1", wait=OWNER, words="uploads time out on big files", source="C1/1.0", lane="lane-uploads"),
        Ask(id="ask-2", wait=OWNER, words="also retry once", source="C1/2.0"),
        Post(
            id="post-3",
            wait=OWNER,
            about="ask-1",
            channel="C1",
            doc={"blocks": [{"kind": "text", "text": "Fixed."}]},
            at=0.0,
        ),
        Task(id="task-4", wait=OWNER, ask="ask-1", lane="lane-uploads", brief="retry uploads"),
        Task(id="task-5", wait=OWNER, ask="ask-1", lane="lane-uploads", brief="test retries", group="g1"),
        Task(id="task-6", wait=OWNER, ask="ask-1", lane="lane-uploads", brief="bump the timeout"),
        Change(id="o/r#7", wait=OWNER, repo="o/r", number=7, ask="ask-1", lane="lane-uploads", head="h2", active=0.0),
        Curation(id="curate-lane-uploads", wait=OWNER, lane="lane-uploads"),
        Decision(id="dec-7", wait=None, ask="ask-1", lane="lane-uploads", doc=CARD, answer="ship monday, tell QA"),
        pages.Page(
            id="page-dec-7",
            wait=OWNER,
            about="ask-1",
            lane="lane-uploads",
            title="When?",
            at=0.0,
            blocks=(
                {"kind": "custom", "html": "x" * 50_000},
                {"kind": "text", "text": "Monday is safer."},
            ),
        ),
    )


CALLS: dict[str, dict[str, Any]] = {
    "route": {"about": "ask-2", "channel": "C1"},
    "advice": {"about": "post-3", "owner": ["brief.md line 1: Uploads never time out."]},
    "checkback_note": {"about": "task-4"},
    "compatible": {"about": "o/r#7", "approved": "h1", "head": "h2", "reviews": ["x" * 50_000]},
    "port": {
        "about": "o/r#8",
        "span": "main...h2",
        "source": {"title": "t"},
        "port": {"title": "t"},
        "raw": "x" * 50_000,
    },
    "defect": {"about": "defect-1", "defect": "say timed out", "clusters": {"c1": "slack send times out"}},
    "curate": {"about": "curate-lane-uploads", "thread": "C1"},
    "picks": {"about": "dec-7"},
}


def test_the_checkback_judge_sees_the_brief_the_ask_and_the_pull_requests_ccu_tracks_and_only_advises() -> None:
    build, read = QUESTIONS["checkback_note"]
    context, questions = build(lanes(), CALLS["checkback_note"])
    assert context == {"brief": "retry uploads", "ask": "uploads time out on big files", "tracked": {"o/r#7": ""}}
    assert questions == {"redundant": judge.CHECKBACK}
    note = "task-4's check-back: a pull request's merge, CI or review already wakes you, so it may not be needed"
    assert read(lanes(), CALLS["checkback_note"], {"redundant": True}) == {"note": note}
    assert read(lanes(), CALLS["checkback_note"], {"redundant": False}) == {"note": None}
    words = "remind me at 3pm to check the timeouts fix"
    state = lanes().put(
        Ask(id="ask-1", wait=OWNER, words=words, title="Fix timeouts", source="C1/1.0", lane="lane-uploads"),
        Change(id="o/r#8", wait=OWNER, repo="o/r", number=8, ask="ask-2", lane="lane-launch", head="h3", active=0.0),
        Change(id="o/r#9", wait=OWNER, repo="o/r", number=9, ask="ask-2", lane="lane-launch", head="h4", active=0.0),
        Task(id="task-4", wait=OWNER, ask="ask-1", lane="lane-uploads", brief="check o/r#9"),
    )
    scoped, _ = build(state, CALLS["checkback_note"])
    assert scoped == {"brief": "check o/r#9", "ask": words, "tracked": {"o/r#7": "", "o/r#9": ""}}


def test_every_question_has_a_context_builder_and_a_call_here() -> None:
    assert QUESTIONS.keys() == CALLS.keys()


@pytest.mark.parametrize("name", CALLS)
def test_each_context_is_small_by_construction_and_holds_only_named_fields(name: str) -> None:
    build, _ = QUESTIONS[name]
    context, questions = build(lanes(), CALLS[name])
    assert len(json.dumps(context)) < CONTEXT_CHARS
    assert "x" * 100 not in json.dumps(context)
    assert all(isinstance(q, Yes | Pick | Note) for q in questions.values())
    assert all(len(q.options) >= 2 for q in questions.values() if isinstance(q, Pick))


def test_the_route_context_sends_the_message_and_each_lane_with_its_open_asks() -> None:
    page = pages.Page(
        id="page-lane-uploads",
        wait=OWNER,
        about="lane-uploads",
        lane="lane-uploads",
        title="Uploads plan",
        at=0.0,
        blocks=({"kind": "text", "text": "In flight."},),
    )
    context, questions = QUESTIONS["route"][0](lanes().put(page), CALLS["route"])
    assert context == {
        "message": "also retry once",
        "channel": "C1",
        "lanes": {
            "lane-main": {"kind": "project", "channel": "C1", "page": "", "asks": []},
            "lane-uploads": {
                "kind": "project",
                "channel": "C1",
                "page": "Uploads plan",
                "asks": ["uploads time out on big files"],
            },
            "lane-launch": {"kind": "priority", "channel": "C1", "page": "", "asks": []},
        },
    }
    assert list(questions) == ["opens", "project", "priority.lane-launch"]
    assert list(questions["project"].options) == ["lane-main", "lane-uploads"]


def test_a_fresh_install_offers_lane_main_as_a_row_beside_its_only_lane() -> None:
    state = State().put(
        Lane(id="lane-meta", wait=OWNER, channel="web/lane-meta"),
        Ask(id="ask-2", wait=OWNER, words="finish phase one", source="C1/2.0"),
    )
    context, questions = QUESTIONS["route"][0](state, CALLS["route"])
    assert context["lanes"] == {
        "lane-main": {"kind": "project", "channel": "web/lane-main", "page": "", "asks": []},
        "lane-meta": {"kind": "project", "channel": "web/lane-meta", "page": "", "asks": []},
    }
    assert list(questions) == ["opens", "project"]
    assert list(questions["project"].options) == ["lane-main", "lane-meta"]


def test_a_routed_message_works_in_its_first_priority_and_is_listed_in_its_project() -> None:
    read = QUESTIONS["route"][1]
    answers = {"project": "lane-uploads", "priority.lane-launch": True}
    assert read(lanes(), CALLS["route"], answers) == {
        "lane": "lane-launch",
        "project": "lane-uploads",
        "priorities": ["lane-launch"],
        "opens": {},
        "channel": "C1",
    }


def test_a_lane_opens_only_for_a_project_or_priority_he_names() -> None:
    read = QUESTIONS["route"][1]
    priority = read(lanes(), CALLS["route"], {"opens": "priority", "project": "lane-uploads"})
    assert (priority["lane"], priority["project"], priority["opens"]) == (
        "lane-ask-2",
        "lane-uploads",
        {"lane-ask-2": 1},
    )
    project = read(lanes(), CALLS["route"], {"opens": "project", "project": "lane-main"})
    assert (project["lane"], project["project"], project["opens"]) == ("lane-ask-2", "lane-ask-2", {"lane-ask-2": 2})
    fitted = read(lanes(), CALLS["route"], {"opens": "project", "project": "lane-uploads"})
    assert (fitted["lane"], fitted["opens"]) == ("lane-uploads", {})
    unnamed = read(lanes(), CALLS["route"], {"opens": "none"})
    assert (unnamed["lane"], unnamed["opens"]) == ("lane-main", {})


def test_an_ask_worked_in_a_priority_is_listed_under_its_project_too() -> None:
    state = lanes().put(
        Ask(id="ask-9", wait=OWNER, words="EU invoices", source="C1/9.0", lane="lane-launch", project="lane-uploads")
    )
    context, _ = QUESTIONS["route"][0](state, CALLS["route"])
    assert context["lanes"]["lane-uploads"]["asks"] == ["uploads time out on big files", "EU invoices"]
    assert context["lanes"]["lane-launch"]["asks"] == ["EU invoices"]


def test_route_sends_lane_title_and_newest_ask_titles_capped() -> None:
    extra = [
        Ask(
            id=f"ask-{10 + i}",
            wait=OWNER,
            words="x" * 2000,
            title=f"Task {i}",
            source=f"C1/{10 + i}.0",
            lane="lane-uploads",
        )
        for i in range(6)
    ]
    state = lanes().put(Lane(id="lane-uploads", wait=OWNER, channel="C1", title="Uploads"), *extra)
    context, _ = QUESTIONS["route"][0](state, CALLS["route"])
    assert context["lanes"]["lane-uploads"] == {
        "kind": "project",
        "channel": "C1",
        "page": "",
        "title": "Uploads",
        "asks": [f"Task {i}" for i in range(1, 6)],
    }


def test_the_advice_context_renders_links_as_their_words_and_keeps_bare_ids() -> None:
    linked = Post(
        id="post-linked",
        wait=OWNER,
        about="ask-1",
        channel="C1",
        doc={
            "blocks": [
                {
                    "kind": "text",
                    "text": (
                        "Truncate fix is ready: [the diff](https://github.com/o/r/pull/6).\n"
                        "{o/r#6@6abf5c0|Merge the truncate PR}"
                    ),
                }
            ]
        },
        at=0.0,
    )
    bare = Post(
        id="post-bare",
        wait=OWNER,
        about="ask-1",
        channel="C1",
        doc={"blocks": [{"kind": "text", "text": "Ready to merge o/r#6@6abf5c0."}]},
        at=0.0,
    )
    state = lanes().put(linked, bare)
    linked_context, _ = QUESTIONS["advice"][0](state, {"about": "post-linked"})
    wrote = ["uploads time out on big files"]
    want = {"post": "Truncate fix is ready: the diff.\nMerge the truncate PR", "wrote": wrote, "owner": [], "open": {}}
    assert linked_context == want
    assert "o/r#6@6abf5c0" not in linked_context["post"]
    bare_context, _ = QUESTIONS["advice"][0](state, {"about": "post-bare"})
    assert bare_context == {"post": "Ready to merge o/r#6@6abf5c0.", "wrote": wrote, "owner": [], "open": {}}


def test_advice_reads_a_post_against_his_words_it_answers_and_his_unanswered_messages_in_its_thread() -> None:
    root, thread = "https://acme.slack.com/archives/C1/p1000000001", "?thread_ts=1000.000001"
    state = lanes().put(
        Ask(id="ask-7", wait=OWNER, words="finish the research", source=root, lane="lane-uploads"),
        Ask(id="ask-8", wait=OWNER, words="is lean still in?", source=f"{root.removesuffix('1')}2{thread}"),
        Post(id="post-9", wait=OWNER, about="ask-7", channel="C1", doc=SAID_DOC, at=0.0, to=root, draft=True),
    )
    told, _ = QUESTIONS["advice"][0](state, {"about": "post-9"})
    assert told["wrote"] == ["finish the research", "is lean still in?"]


def test_advice_on_a_decision_card_sees_the_other_decisions_open_on_its_ask() -> None:
    again = {"title": "Ship Monday or Friday?", "blocks": CARD["blocks"]}
    state = lanes().put(
        Decision(id="dec-8", wait=OWNER, ask="ask-1", lane="lane-uploads", doc=CARD),
        Decision(id="dec-9", wait=OWNER, ask="ask-1", lane="lane-uploads", doc=again),
        Post(id="post-9", wait=OWNER, about="dec-9", channel="C1", doc=again, at=0.0),
    )
    told, _ = QUESTIONS["advice"][0](state, {"about": "post-9"})
    assert list(told["open"]) == ["dec-8"]


def test_advice_reads_what_the_writers_runs_reported_for_the_ask() -> None:
    state = lanes().put(Run(id="run-4", wait=None, role="research", about="task-4", result="p99 is 2.1s, over 1s"))
    told, _ = QUESTIONS["advice"][0](state, {"about": "post-3"})
    assert json.loads(told["reports"]) == {"retry uploads": "p99 is 2.1s, over 1s"}


def test_the_compatible_context_sends_only_what_changed_and_his_words() -> None:
    build, read = QUESTIONS["compatible"]
    facts = {"same_patch": False, "commits": ["fix typo"], "files": [{"file": "a.py", "status": "modified"}]}
    context, questions = build(lanes(), CALLS["compatible"] | facts | {"scope": "only the new tree"})
    assert context == {"change": {"title": "", "body": ""}, "scope": "only the new tree", **facts}
    assert questions == {"compatible": judge.CARRIES}
    _, worded = build(lanes(), {"about": "o/r#7", "approved": None, "head": "h2", "scope": "only the new tree"})
    assert worded == {"compatible": judge.APPROVES}
    assert read(lanes(), facts, {"compatible": False}) == {
        "compatible": False,
        "commits": ["fix typo"],
        "files": facts["files"],
    }


def decided(answers: Mapping[str, Any], tokens: int = 1000) -> Any:
    async def decide(state: Any, questions: Any, **_: Any) -> spawnllm.Decision:
        return spawnllm.Decision(answers, MODEL, tokens, 120.0)

    return decide


async def test_a_sure_jev_answer_is_used_and_costed_with_no_escalation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(spawnllm, "decide", decided({"compatible": spawnllm.BinaryAnswer(0.9, 0.8)}))
    got = await answer("compatible", lanes(), CALLS["compatible"])
    assert got["compatible"] is True
    assert got["spent"] == [{"model": MODEL, "tokens": {"input": 1000}, "dollars": 1000 * JEV_DOLLARS_PER_TOKEN}]
    assert got["dollars"] == 1000 * JEV_DOLLARS_PER_TOKEN
    assert got["state_chars"] == len(json.dumps({"change": {"title": "", "body": ""}}, ensure_ascii=False))


async def test_an_answer_in_the_uncertain_band_goes_to_sonnet_and_both_calls_are_costed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(spawnllm, "decide", decided({"compatible": spawnllm.BinaryAnswer(0.5, 0.0)}))

    async def sonnet(context: Any, questions: Any, spent: list[dict[str, Any]]) -> Any:
        return {"compatible": False}, [*spent, {"model": "sonnet", "tokens": {"input": 9}, "dollars": 0.01}]

    monkeypatch.setattr(judge, "sonnet", sonnet)
    got = await answer("compatible", lanes(), CALLS["compatible"])
    assert got["compatible"] is False
    assert [call["model"] for call in got["spent"]] == [MODEL, "sonnet"]
    assert got["dollars"] == pytest.approx(0.01 + 1000 * JEV_DOLLARS_PER_TOKEN)


async def test_a_posts_advice_is_one_sonnet_note(monkeypatch: pytest.MonkeyPatch) -> None:
    told: list[Any] = []

    async def sonnet(context: Any, questions: Any, spent: list[dict[str, Any]]) -> Any:
        told.append(questions)
        spent = [{"model": "sonnet", "tokens": {"input": 9}, "dollars": 0.01}]
        return {
            "note": [
                {"quote": "", "note": "Keep the picture; cut the opening paragraph."},
                {"quote": "Fixed.", "note": "Say which retry limit you picked."},
            ]
        }, spent

    monkeypatch.setattr(judge, "sonnet", sonnet)
    got = await answer("advice", lanes(), CALLS["advice"])
    want = "Keep the picture; cut the opening paragraph.\n“Fixed.”: Say which retry limit you picked."
    assert (got["note"], list(told[0])) == (want, ["note"])
    assert "async edit may still reword it" in judge.ADVICE.ask and "later posts" in judge.ADVICE.ask


async def test_a_raw_url_rides_the_advice_note_and_a_page_is_advised_with_every_block_and_its_card(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def sonnet(context: Any, questions: Any, spent: list[dict[str, Any]]) -> Any:
        return {"note": []}, []

    monkeypatch.setattr(judge, "sonnet", sonnet)
    raw = {"blocks": [{"kind": "text", "text": "Fixed in #12, see https://ci.example/b/9"}]}
    state = lanes().put(Post(id="post-9", wait=OWNER, about="ask-1", channel="C1", doc=raw, at=0.0))
    got = await answer("advice", state, {"about": "post-9"})
    assert got["note"] == "a raw URL: https://ci.example/b/9\na bare number: #12"
    context, page_questions = QUESTIONS["advice"][0](lanes(), {"about": "page-dec-7"})
    assert page_questions == {"note": judge.ADVICE}
    assert context["post"]["blocks"] == [
        {"kind": "custom", "html": "x" * 50_000},
        {"kind": "text", "text": "Monday is safer."},
    ]
    assert context["card"] == CARD
    assert (await answer("advice", lanes(), {"about": "page-dec-7"}))["note"] is None
    visual = {"kind": "visual", "visual": "mermaid", "source": "graph LR\nA-->B", "caption": "Upload flow"}
    with_pic = Post(id="post-10", wait=OWNER, about="ask-1", channel="C1", doc={"blocks": [visual]}, at=0.0)
    pic_context, _ = QUESTIONS["advice"][0](lanes().put(with_pic), {"about": "post-10"})
    assert pic_context["visuals"] == [visual]


async def test_the_executor_answers_with_one_judge_answered_event(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        spawnllm, "decide", decided({"cluster": spawnllm.LabelAnswer("c1", {"new": 0.1, "c1": 0.9}, 0.8)})
    )
    kind, about, data = await judge.judge("1.0", Effect("judge", {"question": "defect", **CALLS["defect"]}), lanes())
    assert (kind, about, data["question"], data["cluster"]) == ("judge.answered", "defect-1", "defect", "c1")


FAKE_PI = """
import json, os, sys
from pathlib import Path
Path(os.environ["FAKE_PI_CALL"]).write_text(json.dumps({
    "argv": sys.argv[1:], "stdin": sys.stdin.read(), "cwd": os.getcwd(),
    "key": os.environ.get("ANTHROPIC_API_KEY"), "agent_dir": os.environ.get("PI_CODING_AGENT_DIR"),
    "env": sorted(os.environ),
}))
usage = {"input": 10, "output": 5, "cacheRead": 30, "cacheWrite": 20}
model = os.environ.get("FAKE_PI_MODEL", "claude-sonnet-5-6")
reply = {"role": "assistant", "model": model, "usage": usage, "stopReason": os.environ["FAKE_PI_STOP"],
         "content": [{"type": "text", "text": os.environ["FAKE_PI_REPLY"]}], "errorMessage": "overloaded"}
for event in ({"type": "session", "id": "s1"}, {"type": "message_end", "message": reply}, {"type": "agent_settled"}):
    print(json.dumps(event))
"""
SONNET_CALL = {
    "model": "claude-sonnet-5-6",
    "tokens": {"input": 10, "cache_creation_input": 20, "cache_read_input": 30, "output": 5},
    "dollars": pytest.approx((10 * 2.0 + 5 * 10.0 + 30 * 0.1 + 20 * 2.5) / 1_000_000),
}


def fake_pi(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str) -> Path:
    fake = tmp_path / "pi"
    fake.write_text(f"#!{sys.executable}\n{script}")
    fake.chmod(0o755)
    monkeypatch.setitem(config.settings(), "pi", {**config.settings()["pi"], "binary": str(fake)})
    monkeypatch.setitem(config.KEYS, "ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.setenv("FAKE_PI_CALL", str(call := tmp_path / "call.json"))
    monkeypatch.setenv("FAKE_PI_STOP", "stop")
    return call


@pytest.mark.parametrize("cwd", [False, True])
async def test_sonnet_runs_on_pi_with_sonnets_model_effort_tools_and_timeout_and_costs_its_usage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cwd: bool
) -> None:
    call = fake_pi(tmp_path, monkeypatch, FAKE_PI)
    monkeypatch.setenv("FAKE_PI_REPLY", '```json\n{"compatible": false}\n```')
    workdir = str(tmp_path) if cwd else None
    answers, spent = await judge.sonnet({"change": {}}, {"compatible": judge.CARRIES}, [], cwd=workdir)
    assert (answers, spent) == ({"compatible": False}, [SONNET_CALL])
    ran = json.loads(call.read_text())
    argv = ran["argv"]
    flag = {a: argv[i + 1] for i, a in enumerate(argv[:-1]) if a.startswith("--")}
    assert (flag["--mode"], flag["--provider"], flag["--model"], flag["--thinking"]) == (
        "json",
        "anthropic",
        "claude-sonnet-5-6",
        "medium",
    )
    assert {"--no-session", "--no-mcp", "--no-context-files", "--no-skills"} <= set(argv)
    assert flag["--system-prompt"].startswith(judge.SONNET_RULES) and '"compatible"' in flag["--system-prompt"]
    assert (flag.get("--tools"), "--no-tools" in argv) == (("read", False) if cwd else (None, True))
    assert ran["stdin"] == json.dumps(
        {"state": {"change": {}}, "questions": {"compatible": judge.CARRIES._asdict()}}, ensure_ascii=False
    )
    assert (ran["cwd"] == str(tmp_path)) is cwd and ran["key"] == "sk-test"
    assert Path(ran["agent_dir"]).is_relative_to(judge.HOME / "pi")


@pytest.mark.parametrize(
    ("stop", "reply", "cause"),
    [
        ("error", "{}", RuntimeError),
        ("stop", "no json here", ValueError),
        ("stop", '{"cluster": "c9"}', jsonschema.ValidationError),
    ],
)
async def test_a_failed_sonnet_reply_books_jevs_and_pis_spend_once_and_applies_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stop: str, reply: str, cause: type[Exception]
) -> None:
    fake_pi(tmp_path, monkeypatch, FAKE_PI)
    monkeypatch.setenv("FAKE_PI_STOP", stop)
    monkeypatch.setenv("FAKE_PI_REPLY", reply)
    unsure = spawnllm.LabelAnswer("c1", {"new": 0.5, "c1": 0.5}, 0.5)
    monkeypatch.setattr(spawnllm, "decide", decided({"cluster": unsure}))
    jev = {"model": MODEL, "tokens": {"input": 1000}, "dollars": 1000 * JEV_DOLLARS_PER_TOKEN}
    with pytest.raises(judge.Unanswered) as failed:
        await answer("defect", lanes(), CALLS["defect"])
    assert isinstance(failed.value.__cause__, cause) and failed.value.spent == [jev, SONNET_CALL]
    outcome = await judge.judge("1.0", Effect("judge", {"question": "defect", **CALLS["defect"]}), lanes())
    assert outcome == ("judge.failed", "defect-1", {"question": "defect", "spent": [jev, SONNET_CALL]})
    story = Story()
    before = story.state
    assert story(outcome[0], outcome[1], **outcome[2]) == []
    booked = [story.state[i] for i in story.state.changed(before)]
    want = [("judge", c["model"], c["dollars"]) for c in (jev, SONNET_CALL)]
    assert [(r.role, r.model, r.dollars) for r in booked] == want


def test_titling_emits_once_per_changed_subject_and_surfaces_prefer_the_stored_title() -> None:
    story = Story()
    said = story("owner.said", "C1/1.0", text="Fix the flaky parser test on main", channel="C1")
    assert Effect("title", {"about": "ask-1", "text": "Fix the flaky parser test on main"}) in said
    routed_effects = story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    assert all(e.kind != "title" for e in routed_effects)
    tasked = story("task", "ask-1", brief="Write regression test for parser edge case")
    assert Effect("title", {"about": "task-3", "text": "Write regression test for parser edge case"}) in tasked
    dec_doc = {
        "title": "Ship parser fix before Friday?",
        "blocks": [{"kind": "options", "options": [{"label": "Ship"}, {"label": "Wait"}]}],
    }
    decided = story("decide", "ask-1", doc=dec_doc)
    assert all(e.kind != "title" for e in decided)
    replaced = story("decide", "ask-1", doc={**dec_doc, "title": "Ship parser fix today?"}, replaces="dec-4")
    assert all(e.kind != "title" for e in replaced)
    ended = story("run.ended", "run-3", outcome="ok", result="All parser tests pass on main")
    assert Effect("title", {"about": "run-3", "text": "All parser tests pass on main"}) in ended

    assert story("titled", "ask-1", title="Fix flaky parser test") == []
    assert story("titled", "task-3", title="Add parser regression test") == []
    assert story("titled", "run-3", title="Parser tests pass") == []

    detail = web.drive_detail("ask-1", story.state, 0.0, {"history": [], "more": None})
    assert detail["name"] == "Fix flaky parser test"
    assert detail["decisions"][0]["title"] == "Ship parser fix today?"
    assert web.run_title(story.state, story.state["run-3"]) == "Parser tests pass"
    assert pages.lane_name(story.state, "lane-a") == "Fix flaky parser test"
    assert pages.page_title(story.state, story.state["page-lane-a"]) == "Fix flaky parser test"
    assert pages.ask_heading(story.state, story.state["ask-1"], 72) == "Fix flaky parser test"
    assert pages.heading(story.state["task-3"].title, story.state["task-3"].brief) == "Add parser regression test"
    proj = run.projection(story.state, "lane-a")
    assert proj["tasks"] == [
        {"id": "task-3", "role": "builder", "title": "Add parser regression test", "outcome": "ok"}
    ]


@pytest.mark.parametrize(
    ("outcome", "result"),
    [
        pytest.param("stopped", "stopped: owner undid dec-7", id="stopped"),
        pytest.param("lost", "lost: local process 4242 is gone", id="lost"),
        pytest.param("unstarted", "KeyError: 'cursor_env'", id="unstarted"),
        pytest.param("failed", "RuntimeError: missing fixture", id="failed"),
    ],
)
def test_a_run_that_did_not_finish_ok_is_never_titled_from_its_reason(outcome: str, result: str) -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="Fix the flaky parser test on main", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="Write regression test for parser edge case")
    ended = story("run.ended", "run-3", outcome=outcome, result=result)
    assert [e for e in ended if e.kind == "title"] == []
    ev = Event(story.state.seq, story.at, "run.ended", "run-3", {"outcome": outcome, "result": result})
    m = web.moment(ev, story.state, web.lane_names(story.state))
    assert m is not None and m["text"] == "Write regression test for parser edge case"
    assert story.state["run-3"].result == result


def test_terse_run_shows_task_heading_without_titling_while_nine_word_result_keeps_own_title() -> None:
    story = Story()
    story("owner.said", "C1/1.0", text="Fix the flaky parser test on main", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="Write regression test for parser edge case")
    story("titled", "task-3", title="Add parser regression test", text="Write regression test for parser edge case")

    terse_ended = story("run.ended", "run-3", outcome="ok", result="Handled.")
    terse_ev = Event(story.state.seq, story.at, "run.ended", "run-3", {"outcome": "ok", "result": "Handled."})
    assert [e for e in terse_ended if e.kind == "title"] == []
    assert judge.raw(story.state["run-3"], story.state) is None

    pre_titled = story.state.put(replace(story.state["run-3"], title="Handled", title_digest="old"))
    story.state = pre_titled
    assert [e for e in story("daemon.started", "daemon") if e.kind == "title" and e.data["about"] == "run-3"] == []
    assert web.run_title(story.state, story.state["run-3"]) is None
    terse_m = web.moment(terse_ev, story.state, web.lane_names(story.state))
    assert terse_m and terse_m["subject"] == "run-3" and terse_m["text"] == "Add parser regression test"

    five_words = "Handled. No owner action needed."
    owner_ended = story("run.ended", "run-2", outcome="ok", result=five_words)
    assert [e for e in owner_ended if e.kind == "title"] == []
    story.state = story.state.put(replace(story.state["run-2"], title="No action needed", title_digest="old"))
    assert web.run_title(story.state, story.state["run-2"]) is None
    assert web.about_title(story.state, "run-2", web.lane_names(story.state)) == ("ask-1", "Fix the flaky parser test on main")

    story("task", "ask-1", brief="Checkout repo on worker host")
    long_run = f"run-{story.state.seq}"
    nine_words = "Git checkout failed because the target directory already exists."
    assert len(nine_words.split()) == 9
    long_ended = story("run.ended", long_run, outcome="ok", result=nine_words)
    long_ev = Event(story.state.seq, story.at, "run.ended", long_run, {"outcome": "ok", "result": nine_words})
    assert Effect("title", {"about": long_run, "text": nine_words}) in long_ended
    story("titled", long_run, title="Git checkout failed: directory already exists", text=nine_words)

    assert web.run_title(story.state, story.state[long_run]) == "Git checkout failed: directory already exists"
    long_m = web.moment(long_ev, story.state, web.lane_names(story.state))
    assert (
        long_m and long_m["subject"] == long_run and long_m["text"] == "Git checkout failed: directory already exists"
    )


async def test_the_title_executor_reads_its_key_from_its_secret_command_never_the_env_and_rereads_it_once_rotated(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    keys, asked, seen = ["csk-first"], [], []

    async def keychain(*argv: str, **_: object) -> tuple[int, str]:
        asked.append(list(argv))
        return 0, f"{keys[-1]}\n"

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append((str(request.url), request.headers.get("authorization"), json.loads(request.content)))
        if request.headers.get("authorization") != f"Bearer {keys[-1]}":
            return httpx.Response(401, json={"error": {"message": "Wrong API Key"}})
        return httpx.Response(200, json={"choices": [{"message": {"content": "  Fix flaky parser test\u0000  "}}]})

    real = judge.OpenAiEndpointBackend
    mocked = httpx.MockTransport(handle)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked, **kw))
    monkeypatch.setattr(changes, "spawned", keychain)
    monkeypatch.setitem(config.settings(), "secrets", {"CEREBRAS_API_KEY": ["keychain", "read", "cerebras"]})
    monkeypatch.delenv("CEREBRAS_API_KEY", raising=False)
    await run.remember_secrets()
    assert asked == [] and "CEREBRAS_API_KEY" not in os.environ

    effect = Effect("title", {"about": "ask-1", "text": "Fix flaky parser on main"})
    want = (
        "titled",
        "ask-1",
        {"title": "Fix flaky parser test", "text": "Fix flaky parser on main", "digest": judge.TITLE_DIGEST},
    )
    assert await judge.title("1.0", effect, State()) == want
    assert await judge.title("2.0", effect, State()) == want
    title_cfg = config.settings()["title"]
    url = f"{title_cfg['url'].rstrip('/')}/chat/completions"
    assert [(at, key) for at, key, _ in seen] == [(url, "Bearer csk-first")] * 2
    assert seen[0][2]["model"] == title_cfg["model"] and seen[0][2]["reasoning_effort"] == "low"
    assert asked == [["keychain", "read", "cerebras"]]
    assert "CEREBRAS_API_KEY" not in os.environ and "CEREBRAS_API_KEY" not in await run.environment("run-1", "owner")

    keys.append("csk-second")
    assert await judge.title("3.0", effect, State()) == want
    assert [key for _, key, _ in seen[2:]] == ["Bearer csk-first", "Bearer csk-second"] and len(asked) == 2
    monkeypatch.setenv("CEREBRAS_API_KEY", "csk-second")
    assert "CEREBRAS_API_KEY" not in await run.environment("run-1", "owner") and capsys.readouterr().err == ""

    titled_ask = Ask(id="ask-1", wait=OWNER, words="uploads time out", source="C1/1.0", title="Upload timeouts")
    task_state = lanes().put(titled_ask)
    await judge.title("4.0", Effect("title", {"about": "task-4", "text": "retry uploads"}), task_state)
    sent = seen[-1][2]["messages"][-1]["content"]
    assert config.text("voice/titles.md").strip() in sent
    assert "\nKind: task\nAsk: Upload timeouts\nRecord:\nretry uploads" in sent


async def test_with_no_title_key_titles_go_quietly_off_said_once_with_no_failed_effect_or_defect(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(judge, "UNTITLED", set())
    monkeypatch.setitem(config.settings(), "secrets", {})
    effect = Effect("title", {"about": "ask-1", "text": "Fix flaky parser on main"})
    assert [await judge.title(f"{n}.0", effect, State()) for n in range(3)] == [("title.off", "ask-1", {})] * 3
    assert capsys.readouterr().err.count("no titles until [secrets] CEREBRAS_API_KEY gives a key") == 1
    story = Story()
    story("owner.said", "https://acme.slack.com/archives/C1/p1700000000000100", text="Fix the parser", channel="C1")
    story("title.off", "ask-1")
    assert story.state.defects == {} and story.state["ask-1"].title is None


def test_stale_title_reply_is_ignored_while_matching_and_legacy_titled_events_apply() -> None:
    link = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", link, text="Fix the old flaky parser test", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("owner.edited", link, text="Fix the new lexer crash", previous="Fix the old flaky parser test")
    story("titled", "ask-1", title="Fix new lexer crash", text="Fix the new lexer crash")
    assert story.state["ask-1"].title == "Fix new lexer crash"
    story("titled", "ask-1", title="Fix old parser test", text="Fix the old flaky parser test")
    assert story.state["ask-1"].title == "Fix new lexer crash"

    doc = {"title": "Old card?", "blocks": [{"kind": "options", "options": [{"label": "A"}, {"label": "B"}]}]}
    story("decide", "ask-1", doc=doc)
    story("decide", "ask-1", doc=doc | {"title": "New card?"}, replaces="dec-6")
    story("titled", "dec-6", title="New card", text="New card?")
    assert story.state["dec-6"].title is None

    story("titled", "ask-1", title="Legacy replay title")
    assert story.state["ask-1"].title == "Legacy replay title"
    assert story.state["ask-1"].title_digest is None


def test_daemon_started_retitles_open_asks_and_tasks_once_when_prompt_digest_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = Story()
    story("owner.said", "web/1", text="Fix parser crash")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel=None)
    story("task", "ask-1", brief="Add regression test for parser", role="builder")
    story("titled", "ask-1", title="Old ask title", text="Fix parser crash")
    story("titled", "task-3", title="Old task title", text="Add regression test for parser", digest="stale")
    story("run.ended", "run-3", outcome="ok", result="Fixed it.")
    story("titled", "run-3", title="Old run title", text="Fixed it.")
    story("owner.said", "web/2", text="Already done ask")
    story("judge.answered", "ask-8", question="route", lane="lane-a", channel=None)
    story("titled", "ask-8", title="Closed ask title", text="Already done ask")
    story("say", "ask-8", doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
    story("post.published", "post-11", ref="web://post-11", drawn="h1")

    fresh = judge.TITLE_DIGEST
    effects = [e for e in story("daemon.started", "daemon") if e.kind == "title"]
    assert effects == [Effect("title", {"about": "ask-1", "text": "Fix parser crash", "stale": True})]

    story("task", "ask-1", brief="Check edge cases", role="builder")
    story("titled", "task-14", title="Old edge title", text="Check edge cases", digest="stale")
    effects = [e for e in story("daemon.started", "daemon") if e.kind == "title"]
    assert effects == [Effect("title", {"about": "task-14", "text": "Check edge cases", "stale": True})]

    story("titled", "ask-1", title="Fix parser crash", text="Fix parser crash", digest=fresh)
    story("titled", "task-14", title="Check edge cases", text="Check edge cases", digest=fresh)
    assert (story.state["ask-1"].title_digest, story.state["task-14"].title_digest) == (fresh, fresh)
    assert [e for e in story("daemon.started", "daemon") if e.kind == "title"] == []

    monkeypatch.setattr(judge, "TITLE_DIGEST", "new-digest")
    assert [e for e in story("daemon.started", "daemon") if e.kind == "title"] == [
        Effect("title", {"about": "task-14", "text": "Check edge cases", "stale": True}),
        Effect("title", {"about": "ask-1", "text": "Fix parser crash", "stale": True}),
    ]
    assert [e for e in story("daemon.started", "daemon") if e.kind == "title"] == []


def test_daemon_started_retries_failed_and_off_titles_after_fresh_and_skips_inflight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    body = config.text("voice/titles.md").strip()
    before_digest = judge.title_digest(body)
    monkeypatch.setattr(judge, "title_rules", lambda: "v2-rules")
    assert judge.title_digest(body) != before_digest

    story = Story()
    story.state = story.state.put(
        Lane(id="lane-a", wait=OWNER, channel="web/lane-a"),
        Ask(
            id="ask-pending",
            wait=OWNER,
            words="Check pending call",
            source="web/1",
            lane="lane-a",
            title="Ask: Check pending call",
            title_digest="old",
        ),
        Ask(
            id="ask-off",
            wait=None,
            words="Check title off",
            source="web/2",
            lane="lane-a",
            title="Brief Title Summarizing the Request",
            title_digest="old",
        ),
        Task(
            id="task-fail",
            wait=None,
            brief="Check failure handling",
            ask="ask-pending",
            lane="lane-a",
            outcome="ok",
            title="Task: Check failure handling",
            title_digest="old",
        ),
    )

    first = [e for e in story("daemon.started", "daemon") if e.kind == "title"]
    assert {e.data["about"] for e in first} == {"ask-pending", "ask-off", "task-fail"}
    assert [
        e
        for e in story("daemon.started", "daemon", titling=["ask-pending", "ask-off", "task-fail"])
        if e.kind == "title"
    ] == []

    assert [e for e in story("title.off", "ask-off") if e.kind == "title"] == []
    assert [e for e in story("effect.failed", "9.0", kind="title", error="timeout") if e.kind == "title"] == []

    story.state = story.state.put(
        Ask(
            id="ask-fresh",
            wait=None,
            words="Check never tried",
            source="web/3",
            lane="lane-a",
            title="Brief Title Summarizing the Request",
            title_digest="old",
        )
    )
    retried = [e.data["about"] for e in story("daemon.started", "daemon", titling=["ask-pending"]) if e.kind == "title"]
    assert retried == ["ask-fresh", "task-fail", "ask-off"]
    assert story.state["ask-fresh"].title_digest == judge.TITLE_DIGEST

    story("titled", "ask-fresh", title="Check never tried", text="Check never tried", digest=judge.TITLE_DIGEST)
    story("titled", "ask-off", title="Check title off", text="Check title off", digest=judge.TITLE_DIGEST)
    story("titled", "ask-pending", title="Check pending call", text="Check pending call", digest=judge.TITLE_DIGEST)
    story(
        "titled",
        "task-fail",
        title="Brief Title Summarizing the Request",
        text="Check failure handling",
        digest=judge.TITLE_DIGEST,
    )
    assert story.state["task-fail"].title is None
    assert [e for e in story("daemon.started", "daemon") if e.kind == "title"] == []


async def test_daemon_started_reuses_pending_title_effect_without_duplicating_outbox(tmp_path: Path) -> None:
    path = tmp_path / "log.db"
    daemon = Daemon(Log(path), {})
    link1 = "https://acme.slack.com/archives/C1/p1800000000000100"
    link2 = "https://acme.slack.com/archives/C1/p1800000000000200"
    daemon.submit("owner.said", link1, {"text": "Check latency", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": MAIN, "channel": "C1"})
    daemon.submit("titled", "ask-1", {"title": "Old title", "text": "Check latency", "digest": "old"})
    daemon.submit("owner.said", link2, {"text": "Audit metrics", "channel": "C1"})
    ask2 = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask2, {"question": "route", "lane": MAIN, "channel": "C1"})
    daemon.submit("titled", ask2, {"title": "Old metrics title", "text": "Audit metrics", "digest": "old"})
    daemon.log.drop(*(id for id, e in daemon.log.pending() if e.kind == "title"))

    daemon.submit("owner.edited", link1, {"text": "Check tail latency"})
    assert [e for _, e in daemon.log.pending() if e.kind == "title"] == [
        Effect("title", {"about": "ask-1", "text": "Check tail latency"})
    ]
    for task in daemon.running:
        task.cancel()
    if daemon.timer:
        daemon.timer.cancel()
    daemon.log.db.close()

    restarted = Daemon(Log(path), {})
    restarted.started()
    assert [e for _, e in restarted.log.pending() if e.kind == "title"] == [
        Effect("title", {"about": "ask-1", "text": "Check tail latency"}),
        Effect("title", {"about": ask2, "text": "Audit metrics", "stale": True}),
    ]
    assert restarted.state["ask-1"].title_digest == judge.TITLE_DIGEST
    assert restarted.state[ask2].title_digest == judge.TITLE_DIGEST
    for task in restarted.running:
        task.cancel()
    if restarted.timer:
        restarted.timer.cancel()
    restarted.log.db.close()


async def test_placeholder_and_markdown_titles_are_rejected_and_bad_closed_subjects_retitle_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = Story()
    story("owner.said", "web/1", text="Actually recreate it")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel=None)
    story("titled", "ask-1", title="Brief Title Summarizing the Request", text="Actually recreate it", digest="old")
    assert story.state["ask-1"].title is None
    story("titled", "ask-1", title="**Bold Heading**\n\nLong handoff body", text="Actually recreate it")
    assert story.state["ask-1"].title is None
    story("titled", "ask-1", title="Ask: Actually recreate it", text="Actually recreate it")
    assert story.state["ask-1"].title is None
    story("titled", "ask-1", title="Recreate the cluster", text="Actually recreate it", digest="old")
    assert story.state["ask-1"].title == "Recreate the cluster"
    story("titled", "ask-1", title="Brief Title Summarizing the Request", text="Actually recreate it")
    assert story.state["ask-1"].title == "Recreate the cluster"

    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Done."}]}, done=True)
    story("post.published", "post-4", ref="web://post-4", drawn="h1")
    story.state = story.state.put(
        replace(story.state["ask-1"], title="Brief Title Summarizing the Request", title_digest=None),
        Ask(
            id="ask-raw",
            wait=None,
            words="And ok fix it",
            source="web/2",
            lane="lane-a",
            title="And ok fix it",
        ),
        Ask(
            id="ask-md",
            wait=None,
            words="Inspect the ledger design",
            source="web/3",
            lane="lane-a",
            title="**Understanding the Ledger**",
        ),
        Task(
            id="task-bad",
            wait=None,
            brief="Fix local launcher",
            ask="ask-1",
            lane="lane-a",
            outcome="ok",
            title="Task: And ok fix it – fix launcher",
        ),
        Run(
            id="run-bad",
            wait=None,
            role="builder",
            about="task-bad",
            lane="lane-a",
            outcome="ok",
            result="Updated local launcher scripts and verified clean startup.",
            title="Brief Title for Quick Identification",
        ),
    )

    effects = [e for e in story("daemon.started", "daemon") if e.kind == "title"]
    assert {e.data["about"] for e in effects} == {"ask-1", "ask-raw", "ask-md", "task-bad", "run-bad"}
    for aid, clean in (
        ("ask-1", "Recreate the cluster"),
        ("ask-raw", "Apply the agreed fix"),
        ("ask-md", "Inspect the ledger design"),
        ("task-bad", "Fix local launcher"),
    ):
        story("titled", aid, title=clean, text=judge.raw(story.state[aid], story.state), digest=judge.TITLE_DIGEST)
    story(
        "titled",
        "run-bad",
        title="Brief Title for Quick Identification",
        text="Updated local launcher scripts and verified clean startup.",
        digest=judge.TITLE_DIGEST,
    )
    assert story.state["run-bad"].title is None
    assert story.state["run-bad"].title_digest == judge.TITLE_DIGEST
    assert [e for e in story("daemon.started", "daemon") if e.kind == "title"] == []

    monkeypatch.setattr(config, "secret", lambda name, fresh=False: _async("csk-key"))
    monkeypatch.setattr(judge.spawnllm, "call", lambda prompt, backend: _async("Brief Title Summarizing the Request"))
    kind, subject, data = await judge.title("1.0", Effect("title", {"about": "ask-1", "text": "Hi"}), story.state)
    assert (kind, subject, data["title"]) == ("titled", "ask-1", None)

    doubled = "Status update: missing item and remaining inventoryStatus update: missing item and remaining inventory"
    monkeypatch.setattr(judge.spawnllm, "call", lambda prompt, backend: _async(doubled))
    _, _, data = await judge.title("2.0", Effect("title", {"about": "ask-1", "text": "Hi"}), story.state)
    assert data["title"] == "Status update: missing item and remaining inventory"

    monkeypatch.setattr(judge.spawnllm, "call", lambda prompt, backend: _async("Why recording takes an hour\x03"))
    _, _, data = await judge.title("3.0", Effect("title", {"about": "ask-1", "text": "Hi"}), story.state)
    assert data["title"] == "Why recording takes an hour"

    monkeypatch.setattr(
        judge.spawnllm, "call", lambda prompt, backend: _async("Ported Unichat Guidance and Criteria After Rebase")
    )
    _, _, data = await judge.title("4.0", Effect("title", {"about": "ask-1", "text": "Hi"}), story.state)
    assert data["title"] is None

    story("titled", "ask-1", title=doubled, text=judge.raw(story.state["ask-1"], story.state))
    assert story.state["ask-1"].title == "Status update: missing item and remaining inventory"
    story("titled", "ask-1", title="Why recording takes an hour\x03", text=judge.raw(story.state["ask-1"], story.state))
    assert story.state["ask-1"].title == "Why recording takes an hour"


def test_title_validator_refuses_subject_ids_semicolons_and_title_case_and_retitles_once() -> None:
    from cc_unichat.doc import clean_title, usable_title

    for bad in (
        "Operator confirmed readback…; withdrew dec-73904 and closed ask-73899",
        "Operator confirmed readback; closed it",
        "Withdrew dec-73904",
        "Closed ask-73899",
        "Retried run-42",
        "Stopped task-9",
        "Ported Unichat Guidance and Criteria After Rebase",
        "Add OpenDAL Support for SQL Cache",
        "Status Update: Missing Item and Remaining Inventory",
        "Why Recording Takes an Hour",
        "All Pushes Originated from bx_brwr3bcb Clone",
        "Final Tooling Options Baskets for GRPC\u2011v2",
        "Replay Check of PR #123 for cc\u2011unichat",
        "PR opened with head 10592ca9f6b…",
        "Fast\u2011forward PR #5 to commit 3a2948c",
        "The defect say:KeyError happened 2 times",
        "Defect effect.failed:title still open",
        "No new action. The archive instruction supersedes this earlier report.",
        "Open PRs in cc-unichat show failing checks.",
    ):
        assert not usable_title(bad)

    for bad, src in (
        ("Port Private Guidance from alice to Acme\u2011Org", "port private guidance from alice to the Acme-Org org"),
        ("Make ccu and cc-ui Repos Public Safely", "Make ccu and cc-ui repos public on GitHub safely"),
        (
            "Raft Handovers Proven Under 100 ms, No Data Loss",
            "Built a spike in Rust for raft with handovers proven under 100 ms and no data loss.",
        ),
    ):
        assert not usable_title(bad, src)

    for good, src in (
        ("Move GitHub Actions to Namespace runners", "move github actions to namespace runners"),
        ("Move GitHub Actions to Namespace runners", "Move github actions to namespace runners"),
        ("Fix multi-task queue", "Please fix the multi-task queue when two jobs race."),
        ("Check Dec 10 release", "Check the Dec 10 release notes before tagging."),
        ("Add pre-run check", "Add a pre-run check for missing keys."),
        ("Fix CI on PR #5", "Fix CI on PR #5 after rebase."),
        ("Reply in Slack", "Reply in Slack once tests finish."),
        ("Ported Unichat guidance and criteria after rebase", "Ported Unichat guidance and criteria after rebase."),
        ("Add OpenDAL support for SQL cache", "Add OpenDAL support for the SQL cache layer."),
        ("Fix Slack and Orca sync", "fix the Slack and Orca sync"),
        ("Update cc-unichat, restart daemon, verify live", "Update cc-unichat, restart daemon, and verify live."),
        ("Compare Redis vs. Postgres for the cache", "Compare Redis vs. Postgres for the cache."),
        ("Fix U.S. date parsing", "Fix U.S. date parsing."),
    ):
        assert usable_title(good)
        assert usable_title(good, src)
        assert clean_title(good) == good

    story = Story()
    story.state = story.state.put(
        Lane(id="lane-a", wait=OWNER, channel="web/lane-a"),
        Run(
            id="run-ids",
            wait=None,
            role="owner",
            about="lane-a",
            lane="lane-a",
            outcome="ok",
            result="Operator confirmed readback on staging and closed the task.",
            title="Operator confirmed readback…; withdrew dec-73904 and closed ask-73899",
            title_digest="old",
        ),
        Run(
            id="run-tc",
            wait=None,
            role="builder",
            about="task-tc",
            lane="lane-a",
            outcome="ok",
            result="Make ccu and cc-ui repos public on GitHub safely across every branch.",
            title="Make ccu and cc-ui Repos Public Safely",
            title_digest="old",
        ),
        Task(
            id="task-tc",
            wait=None,
            brief="Port unichat guidance after rebase",
            ask="ask-1",
            lane="lane-a",
            outcome="ok",
            title="Ported Unichat Guidance and Criteria After Rebase",
            title_digest="old",
        ),
        Task(
            id="task-ok",
            wait=None,
            brief="Keep clean title",
            ask="ask-1",
            lane="lane-a",
            outcome="ok",
            title="Ported Unichat guidance and criteria after rebase",
            title_digest="old",
        ),
        Task(
            id="task-untitled",
            wait=None,
            brief="Repo acme/app, base branch dev. Fix flaky parser timeout.",
            ask="ask-1",
            lane="lane-a",
            outcome="ok",
        ),
        Task(
            id="task-refused",
            wait=None,
            brief="Repo acme/app, base branch dev. Retry flaky worker startup.",
            ask="ask-1",
            lane="lane-a",
            outcome="ok",
        ),
        Task(
            id="task-old-refused",
            wait=None,
            brief="Repo acme/app, base branch dev. Clear stale cache entries.",
            ask="ask-1",
            lane="lane-a",
            outcome="ok",
            title=None,
            title_digest="old",
        ),
    )
    assert judge.stale_title(story.state["task-untitled"], story.state)
    assert judge.stale_title(story.state["task-refused"], story.state)
    story(
        "titled",
        "task-refused",
        title=None,
        text="Repo acme/app, base branch dev. Retry flaky worker startup.",
        digest=judge.TITLE_DIGEST,
    )
    assert story.state["task-refused"].title is None
    assert story.state["task-refused"].title_digest == judge.TITLE_DIGEST
    assert not judge.stale_title(story.state["task-refused"], story.state)
    assert judge.stale_title(story.state["task-old-refused"], story.state)
    story(
        "titled",
        "task-old-refused",
        title=None,
        text="Repo acme/app, base branch dev. Clear stale cache entries.",
        digest=judge.TITLE_DIGEST,
    )
    assert story.state["task-old-refused"].title is None
    assert story.state["task-old-refused"].title_digest == judge.TITLE_DIGEST
    assert not judge.stale_title(story.state["task-old-refused"], story.state)
    assert web.run_title(story.state, story.state["run-tc"]) is None
    effects = [e for e in story("daemon.started", "daemon") if e.kind == "title"]
    assert {e.data["about"] for e in effects} == {"run-ids", "run-tc", "task-tc", "task-untitled"}
    assert [
        e
        for e in story("daemon.started", "daemon", titling=["run-ids", "run-tc", "task-tc", "task-untitled"])
        if e.kind == "title"
    ] == []
    story(
        "titled",
        "run-ids",
        title="Confirmed readback and closed",
        text="Operator confirmed readback on staging and closed the task.",
        digest=judge.TITLE_DIGEST,
    )
    story(
        "titled",
        "run-tc",
        title="Make ccu and cc-ui repos public safely",
        text="Make ccu and cc-ui repos public on GitHub safely across every branch.",
        digest=judge.TITLE_DIGEST,
    )
    story(
        "titled",
        "task-tc",
        title="Ported Unichat guidance and criteria after rebase",
        text="Port unichat guidance after rebase",
        digest=judge.TITLE_DIGEST,
    )
    story(
        "titled",
        "task-untitled",
        title="Fix flaky parser timeout",
        text="Repo acme/app, base branch dev. Fix flaky parser timeout.",
        digest=judge.TITLE_DIGEST,
    )
    assert web.run_title(story.state, story.state["run-tc"]) == "Make ccu and cc-ui repos public safely"
    assert [e for e in story("daemon.started", "daemon") if e.kind == "title"] == []


def test_daemon_started_retitles_stale_subjects_bounded_newest_first_and_advances_on_completion() -> None:
    story = Story()
    subjects: list[Any] = [Lane(id="lane-a", wait=OWNER, channel="web/lane-a")]
    for n in range(1, 21):
        title = f"Title Case Heading Number {n}"
        if n % 3 == 0:
            subjects.append(
                Run(
                    id=f"run-{n}",
                    wait=None,
                    role="builder",
                    about="task-1",
                    lane="lane-a",
                    outcome="ok",
                    result=f"Finished implementing and verifying work item {n} cleanly.",
                    title=title,
                    title_digest="old",
                )
            )
        elif n % 2 == 0:
            subjects.append(
                Task(
                    id=f"task-{n}",
                    wait=None,
                    brief=f"Work item {n}",
                    ask="ask-1",
                    lane="lane-a",
                    outcome="ok",
                    title=title,
                    title_digest="old",
                )
            )
        else:
            subjects.append(
                Ask(
                    id=f"ask-{n}",
                    wait=None,
                    words=f"Request item {n}",
                    source=f"web/{n}",
                    lane="lane-a",
                    title=title,
                    title_digest="old",
                )
            )
    story.state = replace(story.state.put(*subjects), seq=100)

    def sid(n: int) -> str:
        return f"run-{n}" if n % 3 == 0 else f"task-{n}" if n % 2 == 0 else f"ask-{n}"

    seeded = {sid(n) for n in range(1, 21)}

    def retitled(effects: list[Effect]) -> list[str]:
        return [e.data["about"] for e in effects if e.kind == "title" and e.data["about"] in seeded]

    started = retitled(story("daemon.started", "daemon"))
    assert len(started) == judge.RETITLE_INFLIGHT == 8
    assert started == [sid(n) for n in range(20, 12, -1)]
    assert all(story.state[sid(n)].title_digest == judge.TITLE_DIGEST for n in range(13, 21))
    assert all(story.state[sid(n)].title_digest == "old" for n in range(1, 13))

    said = [e for e in story("owner.said", "web/100", text="Brand new urgent request") if e.kind == "title"]
    new_ask = f"ask-{story.state.seq}"
    assert [e.data["about"] for e in said] == [new_ask]
    assert retitled(story("titled", new_ask, title="Brand new urgent request", digest=judge.TITLE_DIGEST)) == []

    assert retitled(story("effect.failed", "99.0", kind="publish", error="boom")) == []

    emitted: list[str] = []
    for n in range(20, 15, -1):
        more = retitled(story("titled", sid(n), title=f"Retitled item {n}", digest=judge.TITLE_DIGEST, stale=True))
        assert len(more) == 1
        emitted.append(more[0])
    assert emitted == [sid(n) for n in range(12, 7, -1)]

    assert retitled(story("effect.failed", "10.0", kind="title", error="rate limited")) == []
    assert retitled(story("title.off", sid(15))) == []
    assert retitled(story("effect.failed", "11.0", kind="title", error="timeout")) == []
    defects = [s.id for s in story.state.subjects.values() if s.id not in seeded and judge.stale_title(s, story.state)]
    assert len(defects) == 2 and all(".defect-" in d and story.state[d].title is None for d in defects)
    for d in defects:
        assert retitled(story("titled", d, title="Retry the title backend", digest=judge.TITLE_DIGEST)) == []

    rest: list[str] = []
    for n in range(12, 7, -1):
        more = retitled(story("titled", sid(n), title=f"Retitled item {n}", digest=judge.TITLE_DIGEST, stale=True))
        assert len(more) == 1
        rest.append(more[0])
    assert rest == [sid(n) for n in range(7, 2, -1)]
    assert all(story.state[sid(n)].title_digest == judge.TITLE_DIGEST for n in range(3, 21))
    assert all(story.state[sid(n)].title_digest == "old" for n in range(1, 3))

    resumed = retitled(story("daemon.started", "daemon", titling=[sid(n) for n in range(7, 2, -1)], retitling=5))
    assert resumed == [sid(2), sid(1), sid(15)]
    assert all(story.state[sid(n)].title_digest == judge.TITLE_DIGEST for n in range(1, 21))

    for n in (7, 6, 5, 4, 3, 2, 1, 15):
        assert retitled(story("titled", sid(n), title=f"Retitled item {n}", digest=judge.TITLE_DIGEST, stale=True)) == []

    assert retitled(story("daemon.started", "daemon")) == [sid(14), sid(13)]
    assert retitled(story("titled", sid(14), title="Retitled item 14", digest=judge.TITLE_DIGEST, stale=True)) == []
    assert (
        retitled(
            story(
                "titled",
                sid(13),
                title="Brief Title Summarizing the Request",
                digest=judge.TITLE_DIGEST,
                stale=True,
            )
        )
        == []
    )
    assert story.state[sid(13)].title is None
    assert retitled(story("daemon.started", "daemon")) == []


def test_titled_handoff_selects_in_title_order_and_stops_at_first_stale(monkeypatch: pytest.MonkeyPatch) -> None:
    story = Story()
    story.state = story.state.put(
        Lane(id="lane-a", wait=OWNER, channel="web/lane-a"),
        Task(id="task-1", wait=None, brief="Old stale", ask="ask-1", lane="lane-a", outcome="ok", title_digest="old"),
        Task(id="task-2", wait=None, brief="Top stale", ask="ask-1", lane="lane-a", outcome="ok", title_digest="old"),
        Task(
            id="task-3",
            wait=None,
            brief="Usable closed task",
            ask="ask-1",
            lane="lane-a",
            outcome="ok",
            title="Usable closed task",
            title_digest="old",
        ),
        Task(
            id="task-4",
            wait=None,
            brief="In-flight stale task",
            ask="ask-1",
            lane="lane-a",
            outcome="ok",
            title="Title Case Heading",
            title_digest=judge.TITLE_DIGEST,
        ),
    )
    checked: list[str] = []
    real = judge.stale_title
    monkeypatch.setattr(judge, "stale_title", lambda s, state: checked.append(s.id) or real(s, state))

    ev = story(
        "titled",
        "task-4",
        title="In-flight stale task",
        text="In-flight stale task",
        digest=judge.TITLE_DIGEST,
        stale=True,
    )
    assert [e.data["about"] for e in ev if e.kind == "title"] == ["task-2"]
    assert checked == ["task-2"]


async def test_only_stale_refreshes_hand_off_and_new_text_is_never_duplicated_in_outbox(tmp_path: Path) -> None:
    import asyncio
    from collections import defaultdict

    path = tmp_path / "log.db"
    seed_log = Log(path)
    seeded_subs: list[Any] = [
        Lane(id=MAIN, wait=OWNER, channel="C1"),
        *(
            Ask(
                id=f"ask-{n}",
                wait=None,
                words=f"Stale item {n}",
                source=f"web/{n}",
                lane=MAIN,
                title=f"Title Case Item {n}",
                title_digest="old",
            )
            for n in range(1, 12)
        ),
    ]
    seed_log.db.execute("insert into events values(20, 0.0, 'title.off', 'seed', '{}')")
    seed_log.persist(State(), replace(State().put(*seeded_subs), seq=20), {}, full=True)
    seed_log.db.close()

    def make_daemon() -> tuple[Daemon, dict[str, asyncio.Event]]:
        gates: dict[str, asyncio.Event] = {}

        async def fake_title(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
            await gates.setdefault(id, asyncio.Event()).wait()
            data = {
                "title": f"Retitled item {effect.data['about'].split('-')[1]}",
                "text": effect.data["text"],
                "digest": judge.TITLE_DIGEST,
            }
            return "titled", effect.data["about"], data

        async def noop(*_: Any) -> None:
            return None

        return Daemon(Log(path), defaultdict(lambda: noop, title=fake_title)), gates

    async def finish(d: Daemon, gates: dict[str, asyncio.Event], about: str) -> None:
        [eid] = [i for i, e in d.log.pending("title") if e.data["about"] == about]
        gates.setdefault(eid, asyncio.Event()).set()
        await next(t for t in list(d.running) if t.get_name() == eid)

    async def stop(d: Daemon) -> None:
        for task in list(d.running):
            task.cancel()
        await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()

    def pending_titles(d: Daemon) -> list[tuple[str, bool]]:
        return sorted((e.data["about"], bool(e.data.get("stale"))) for _, e in d.log.pending("title"))

    daemon, gates = make_daemon()
    daemon.started()
    daemon.submit("owner.said", "C1/22", {"text": "Brand new request", "channel": "C1"})
    new_ask = f"ask-{daemon.state.seq}"

    await finish(daemon, gates, "ask-11")
    expected = sorted([(f"ask-{n}", True) for n in range(3, 11)] + [(new_ask, False)])
    assert pending_titles(daemon) == expected
    await stop(daemon)

    restarted, rgates = make_daemon()
    restarted.started()
    restarted.resume()
    assert pending_titles(restarted) == expected

    await finish(restarted, rgates, new_ask)
    assert restarted.state["ask-2"].title_digest == "old"
    assert pending_titles(restarted) == sorted((f"ask-{n}", True) for n in range(3, 11))

    await finish(restarted, rgates, "ask-10")
    assert pending_titles(restarted) == sorted((f"ask-{n}", True) for n in range(2, 10))
    await stop(restarted)


async def _async(value: str) -> str:
    return value


def test_advice_on_a_task_draft_reads_it_against_every_line_of_the_owners_words() -> None:
    words = {
        "RULES.md": "Cite rows.",
        "brief.md": "# Brief\n\nOur focus is the central servers.",
        "constraints/CN003-a-replica-is-off.md": "---\nid: CN003\n---\n# A replica is off the write path\n> words\n",
    }
    lines = judge.owner_lines(words)
    assert lines == [
        "brief.md line 1: # Brief",
        "brief.md line 3: Our focus is the central servers.",
        "CN003: A replica is off the write path",
    ]
    doc = {
        "title": "",
        "blocks": [{"kind": "text", "text": "Size for the journal databases"}],
        "task": {"id": "task-9"},
    }
    state = lanes().put(Post(id="post-9", wait=OWNER, about="ask-1", channel="C1", doc=doc, at=0.0, draft=True))
    build, read = QUESTIONS["advice"]
    told, questions = build(state, {"about": "post-9", "owner": lines})
    wrote = ["uploads time out on big files"]
    assert told == {"post": "Size for the journal databases", "wrote": wrote, "owner": lines, "open": {}}
    assert list(questions) == ["note"]
    assert read(state, {"about": "post-9", "owner": lines}, {"note": []}) == {"note": None}

    task_told, task_questions = build(lanes(), {"about": "task-4", "owner": lines})
    assert task_told == {"post": "retry uploads", "wrote": wrote, "owner": lines}
    assert list(task_questions) == ["note"] and task_questions["note"] == judge.TASK_ADVICE
    assert questions["note"] == judge.ADVICE
    assert "later posts" not in judge.TASK_ADVICE.ask and "future posts" not in judge.TASK_ADVICE.ask
    assert "already gone to the owner" not in judge.TASK_ADVICE.ask
    assert read(lanes(), {"about": "task-4", "owner": lines}, {"note": []}) == {"note": None}


async def test_a_judge_timeout_or_error_drops_silently_with_no_effect_failed_or_defect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from cc_unichat.daemon import Daemon
    from cc_unichat.log import Log

    async def timed_out(*args: Any, **kwargs: Any) -> Any:
        raise TimeoutError("claude timed out after 15s")

    monkeypatch.setattr(judge, "answer", timed_out)

    async def noop(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        if effect.kind == "publish":
            return "post.published", effect.data["post"], {"ref": f"C1/{id}"}
        if effect.kind == "rewrite":
            return "post.rewritten", effect.data["post"], {"doc": effect.data["doc"], "was": effect.data["doc"]}
        if effect.kind == "title":
            return "titled", effect.data["about"], {"title": "t"}
        return "reacted", "C1/1.0", {"emoji": "eyes"}

    table = {
        "judge": judge.judge,
        "react": noop,
        "publish": noop,
        "rewrite": noop,
        "title": noop,
        "run.start": noop,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), table, lambda: 0.0)
    daemon.submit("owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        import asyncio

        await asyncio.gather(*pending)
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("say", "ask-1", {"doc": SAID_DOC})
    while pending := [t for t in daemon.running if not t.done()]:
        import asyncio

        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()

    assert [e for e in daemon.log.events() if e.kind == "effect.failed"] == []
    assert daemon.state.defects == {}
    assert daemon.log.pending() == []
    assert "claude timed out after 15s" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("responses", "expected_waits"),
    [
        pytest.param(
            [httpx.ConnectError("connection reset"), httpx.ConnectError("dns blip")],
            [2.0, 4.0],
            id="connect-errors-then-ok",
        ),
        pytest.param(
            [httpx.ReadTimeout("read timed out")],
            [2.0],
            id="read-timeout-then-ok",
        ),
        pytest.param(
            [
                httpx.Response(
                    429,
                    headers={"Retry-After": "5"},
                    json={"message": "Requests per minute limit exceeded", "type": "too_many_requests_error"},
                )
            ],
            [5.0],
            id="429-without-rate-limit-phrase-and-retry-after",
        ),
        pytest.param(
            [httpx.Response(429, json={"type": "too_many_requests_error"})],
            [2.0],
            id="429-without-retry-after",
        ),
        pytest.param(
            [httpx.Response(503, headers={"Retry-After": "3"}, text="upstream restarting")],
            [3.0],
            id="503-with-retry-after",
        ),
        pytest.param(
            [httpx.Response(408, text="request timeout")],
            [2.0],
            id="408-then-ok",
        ),
    ],
)
async def test_title_executor_retries_transient_connection_and_rate_limit_errors_with_backoff_and_retry_after(
    monkeypatch: pytest.MonkeyPatch,
    responses: list[httpx.Response | Exception],
    expected_waits: list[float],
) -> None:
    calls, waited, refreshed = 0, [], []
    queue: list[httpx.Response | Exception] = [
        *responses,
        httpx.Response(200, json={"choices": [{"message": {"content": "Fix parser crash"}}]}),
    ]

    async def secret(name: str, *, fresh: bool = False) -> str:
        refreshed.append(fresh)
        return "csk-live"

    async def wait(seconds: float) -> None:
        waited.append(seconds)

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        item = queue[calls]
        calls += 1
        if isinstance(item, Exception):
            raise item
        return item

    real = judge.OpenAiEndpointBackend
    mocked = httpx.MockTransport(handle)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked, **kw))
    monkeypatch.setattr(config, "secret", secret)
    monkeypatch.setattr(judge, "title_wait", wait)

    effect = Effect("title", {"about": "ask-1", "text": "Fix the parser crash on empty input"})
    got = await judge.title("1.0", effect, State())
    assert got == (
        "titled",
        "ask-1",
        {"title": "Fix parser crash", "text": "Fix the parser crash on empty input", "digest": judge.TITLE_DIGEST},
    )
    assert calls == len(responses) + 1
    assert waited == expected_waits
    assert refreshed == [False]


async def test_title_executor_honors_http_date_retry_after_and_real_title_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from email.utils import formatdate

    waited: list[float] = []
    target_date = formatdate(timeval=judge.time.time() + 7.0, usegmt=True)
    calls = 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(429, headers={"Retry-After": target_date}, text="slow down")
        return httpx.Response(200, json={"choices": [{"message": {"content": "Fix date parser"}}]})

    async def fake_secret(name: str, *, fresh: bool = False) -> str:
        return "csk-live"

    async def record_wait(seconds: float) -> None:
        waited.append(seconds)

    real = judge.OpenAiEndpointBackend
    mocked = httpx.MockTransport(handle)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked, **kw))
    monkeypatch.setattr(config, "secret", fake_secret)
    monkeypatch.setattr(judge, "title_wait", record_wait)

    got = await judge.title("1.0", Effect("title", {"about": "ask-1", "text": "Fix date parser"}), State())
    assert got[0] == "titled" and got[2]["title"] == "Fix date parser"
    assert calls == 2 and len(waited) == 1 and 5.0 <= waited[0] <= 8.5

    assert judge.retry_after(None) is None
    assert judge.retry_after("not-a-date") is None
    assert judge.retry_after("nan") is None
    assert judge.retry_after("inf") is None
    assert judge.retry_after("-3") == 0.0

    monkeypatch.undo()
    await judge.title_wait(0.0)
    await judge.title_wait(0.005)
    task = asyncio.create_task(judge.title_wait(60.0))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.parametrize(
    ("status", "headers", "body"),
    [
        pytest.param(400, {}, '{"error": {"message": "bad request"}}', id="400-bad-request"),
        pytest.param(403, {}, '{"error": {"message": "forbidden"}}', id="403-forbidden"),
        pytest.param(404, {}, '{"error": {"message": "model not found"}}', id="404-not-found"),
        pytest.param(422, {}, '{"error": {"message": "unprocessable"}}', id="422-unprocessable"),
        pytest.param(429, {"Retry-After": "120"}, '{"message": "quota exhausted"}', id="429-over-max-wait"),
    ],
)
async def test_title_executor_does_not_retry_permanent_errors_or_overlong_retry_after(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    headers: dict[str, str],
    body: str,
) -> None:
    calls, waited, secret_calls = 0, [], []

    async def secret(name: str, *, fresh: bool = False) -> str:
        secret_calls.append(fresh)
        return "csk-live"

    async def wait(seconds: float) -> None:
        waited.append(seconds)

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status, headers=headers, text=body)

    real = judge.OpenAiEndpointBackend
    mocked = httpx.MockTransport(handle)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked, **kw))
    monkeypatch.setattr(config, "secret", secret)
    monkeypatch.setattr(judge, "title_wait", wait)

    effect = Effect("title", {"about": "ask-1", "text": "Fix parser"})
    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        await judge.title("1.0", effect, State())
    assert f"HTTP {status}:" in str(exc_info.value)
    assert calls == 1
    assert waited == []
    assert secret_calls == [False]


async def test_title_executor_stops_after_one_401_key_refresh_and_does_not_retry_malformed_200(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waited: list[float] = []

    async def wait(seconds: float) -> None:
        waited.append(seconds)

    monkeypatch.setattr(judge, "title_wait", wait)
    real = judge.OpenAiEndpointBackend
    effect = Effect("title", {"about": "ask-1", "text": "Fix parser"})

    # 1. Unchanged key on 401 fails without sending a duplicate HTTP request.
    calls, secret_calls = 0, []

    async def same_secret(name: str, *, fresh: bool = False) -> str:
        secret_calls.append(fresh)
        return "csk-same"

    def always_401(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(401, text="invalid key")

    mocked = httpx.MockTransport(always_401)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked, **kw))
    monkeypatch.setattr(config, "secret", same_secret)
    with pytest.raises(httpx.HTTPStatusError):
        await judge.title("1.0", effect, State())
    assert calls == 1 and secret_calls == [False, True] and waited == []

    # 2. Rotated key that also gets 401 stops after trying the rotated key once.
    calls, secret_calls, seen_auth = 0, [], []

    async def rotated_secret(name: str, *, fresh: bool = False) -> str:
        secret_calls.append(fresh)
        return "csk-rotated" if fresh else "csk-old"

    def record_401(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        seen_auth.append(request.headers.get("authorization"))
        return httpx.Response(401, text="still invalid")

    mocked2 = httpx.MockTransport(record_401)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked2, **kw))
    monkeypatch.setattr(config, "secret", rotated_secret)
    with pytest.raises(httpx.HTTPStatusError):
        await judge.title("2.0", effect, State())
    assert calls == 2 and seen_auth == ["Bearer csk-old", "Bearer csk-rotated"]
    assert secret_calls == [False, True] and waited == []

    # 3. Malformed 200 payload raises BackendCallError immediately with no retries.
    calls = 0

    def bad_200(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"choices": []})

    mocked3 = httpx.MockTransport(bad_200)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked3, **kw))
    with pytest.raises(spawnllm.BackendCallError):
        await judge.title("3.0", effect, State())
    assert calls == 1 and waited == []


@pytest.mark.parametrize(
    ("failure", "exc_type"),
    [
        pytest.param(httpx.ConnectError("no route to host"), httpx.ConnectError, id="exhausted-connect-error"),
        pytest.param(
            httpx.Response(429, json={"message": "Requests per minute limit exceeded"}),
            httpx.HTTPStatusError,
            id="exhausted-429",
        ),
    ],
)
async def test_title_executor_exhausts_bounded_retries_with_paced_backoff(
    monkeypatch: pytest.MonkeyPatch,
    failure: httpx.Response | Exception,
    exc_type: type[Exception],
) -> None:
    calls, waited = 0, []

    async def secret(name: str, *, fresh: bool = False) -> str:
        return "csk-live"

    async def wait(seconds: float) -> None:
        waited.append(seconds)

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if isinstance(failure, Exception):
            raise failure
        return failure

    real = judge.OpenAiEndpointBackend
    mocked = httpx.MockTransport(handle)
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=mocked, **kw))
    monkeypatch.setattr(config, "secret", secret)
    monkeypatch.setattr(judge, "title_wait", wait)

    with pytest.raises(exc_type):
        await judge.title("1.0", Effect("title", {"about": "ask-1", "text": "Fix parser"}), State())
    assert calls == 1 + len(judge.TITLE_BACKOFF)
    assert waited == list(judge.TITLE_BACKOFF)


async def test_title_executor_paces_concurrent_bursts_and_shares_rate_limit_cooldown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    inflight = max_inflight = calls = 0
    waited: list[float] = []

    class PacingTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal inflight, max_inflight, calls
            inflight += 1
            max_inflight = max(max_inflight, inflight)
            calls += 1
            n = calls
            try:
                await asyncio.sleep(0.01)
                if n == 1:
                    return httpx.Response(429, headers={"Retry-After": "5"}, text="too many requests")
                return httpx.Response(200, json={"choices": [{"message": {"content": f"Heading {n}"}}]})
            finally:
                inflight -= 1

    async def secret(name: str, *, fresh: bool = False) -> str:
        return "csk-live"

    async def wait(seconds: float) -> None:
        waited.append(seconds)
        await asyncio.sleep(0)

    real = judge.OpenAiEndpointBackend
    transport = PacingTransport()
    monkeypatch.setattr(judge, "OpenAiEndpointBackend", lambda *a, **kw: real(*a, transport=transport, **kw))
    monkeypatch.setattr(config, "secret", secret)
    monkeypatch.setattr(judge, "title_wait", wait)

    results = await asyncio.gather(
        *(
            judge.title(f"{i}.0", Effect("title", {"about": f"ask-{i}", "text": f"Fix item {i}"}), State())
            for i in range(4)
        )
    )
    assert all(kind == "titled" and data["title"] for kind, _, data in results)
    assert max_inflight <= judge.TITLE_LIMIT
    assert calls == 5
    # Request #1 waited 5.0s, and queued requests #3/#4 observed the shared cooldown (~5s) before sending.
    assert len(waited) >= 2 and waited[0] == 5.0 and all(4.0 <= w <= 5.0 for w in waited)


async def test_manual_drive_title_persists_in_spend_and_dashboard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path, daemons = tmp_path / "log.db", []
    try:
        daemon = Daemon(Log(path), {}, now=lambda: 1000.0)
        daemons.append(daemon)
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        drive = {"deliverable": "Long drive brief", "items": [{"id": "a1", "worker": "builder", "brief": "do a1"}]}
        started = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": drive}})
        ask_id = started["ask"]
        work_run = next(r.id for r in daemon.state.live(Run) if r.about == started["tasks"]["a1"])
        daemon.submit("run.ended", work_run, {"outcome": "ok", "dollars": 12.5})
        daemon.submit(
            "titled", ask_id, {"title": "One late test suite", "text": "Long drive brief", "digest": judge.TITLE_DIGEST}
        )
        daemon.log.drop(*(i for i, e in daemon.log.pending() if e.kind == "title"))
        manual = "Decision Applets and One-Drive Dashboard"
        assert not doc.usable_title(manual)
        assert "seq" in daemon.answer({"kind": "ask.title", "subject": ask_id, "data": {"title": f"  {manual}\n"}})
        daemon.log.db.close()

        monkeypatch.setattr(judge, "TITLE_DIGEST", "rotated-digest")
        restarted = Daemon(Log(path), {}, now=lambda: 1000.0)
        daemons.append(restarted)
        restarted.started()
        assert (restarted.state[ask_id].title, restarted.state[ask_id].title_digest) == (manual, doc.MANUAL)
        assert [e for _, e in restarted.log.pending("title") if e.data["about"] == ask_id] == []
        assert f"drive {manual} ({ask_id})" in spend.summary(restarted.state, 1000.0)["ceilings"]
        assert web.drive_summary(ask_id, restarted.state)["name"] == manual
    finally:
        for d in daemons:
            for t in d.running:
                t.cancel()
            if d.timer:
                d.timer.cancel()
            d.log.db.close()


def test_titling_bound_across_drives_and_old_snapshots_without_history_walk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert not hasattr(judge, "TITLE_INDEX")

    def make_drive(tag: str) -> State:
        items: list[Any] = [Lane(id="lane-a", wait=OWNER, channel="web/lane-a")]
        for i in range(1, 81):
            items.append(
                Task(
                    id=f"task-{i}",
                    wait=None,
                    ask="ask-1",
                    lane="lane-a",
                    brief=f"Work item {tag} {i}",
                    outcome="ok",
                    title=f"Done work {tag} {i}",
                    title_digest=judge.TITLE_DIGEST,
                )
            )
        for i in range(1, 41):
            items.append(Post(id=f"post-{i}", wait=None, about="ask-1", channel="C1", doc=SAID_DOC, at=1.0))
        for i in (90, 91):
            items.append(
                Task(
                    id=f"task-{i}",
                    wait=None,
                    ask="ask-1",
                    lane="lane-a",
                    brief=f"Stale work {tag} {i}",
                    outcome="ok",
                    title=f"Title Case Old {i}",
                    title_digest="old",
                )
            )
        return replace(State().put(*items), seq=100)

    drive_a, drive_b = make_drive("a"), make_drive("b")

    seen_raw: list[str | None] = []
    seen_stale: list[str] = []
    real_raw, real_stale = judge.raw, judge.stale_title
    monkeypatch.setattr(State, "of", lambda *_: pytest.fail("unrelated history traversed"))
    monkeypatch.setattr(judge, "raw", lambda s, st: seen_raw.append(s.id if s else None) or real_raw(s, st))
    monkeypatch.setattr(judge, "stale_title", lambda s, st: seen_stale.append(s.id) or real_stale(s, st))

    # Drive A new task -> touches only task-101.
    s1 = drive_a.put(Task(id="task-101", wait=OWNER, ask="ask-1", lane="lane-a", brief="New item"))
    after1, effs1 = judge.titling(drive_a, s1, Event(101, 2.0, "task", "task-101", {}), [])
    assert [e.data["about"] for e in effs1] == ["task-101"]
    assert {x for x in seen_raw if x is not None} == {"task-101"} and seen_stale == []

    # Switch to Drive B -> touches only task-201 without traversing drive A or B history.
    seen_raw.clear()
    b1 = drive_b.put(Task(id="task-201", wait=OWNER, ask="ask-1", lane="lane-a", brief="Other drive item"))
    _, effs_b = judge.titling(drive_b, b1, Event(101, 2.0, "task", "task-201", {}), [])
    assert [e.data["about"] for e in effs_b] == ["task-201"]
    assert {x for x in seen_raw if x is not None} == {"task-201"} and seen_stale == []

    # Identical snapshot -> changed() is [] and zero work.
    base2 = replace(after1, seq=101)
    seen_raw.clear()
    seen_stale.clear()
    assert base2.changed(base2) == []
    assert judge.titling(base2, base2, Event(102, 3.0, "ping", "lane-a", {}), [])[1] == []
    assert seen_raw == [] and seen_stale == []

    # Stale retitling inspects only uncurrent digest bucket, never the 80 current historical tasks.
    s3 = base2.put(replace(base2["task-101"], title="New item", title_digest=judge.TITLE_DIGEST))
    after3, effs3 = judge.titling(base2, s3, Event(103, 4.0, "titled", "task-101", {"stale": True}), [])
    assert [e.data["about"] for e in effs3] == ["task-91"]
    assert seen_stale == ["task-91"]

    # Revisit old drive_b snapshot on daemon.started: finds both stale tasks without touching current history.
    seen_raw.clear()
    seen_stale.clear()
    _, effs_b_start = judge.titling(drive_b, drive_b, Event(104, 5.0, "daemon.started", "daemon", {}), [])
    assert [e.data["about"] for e in effs_b_start] == ["task-91", "task-90"]
    assert set(seen_stale) == {"task-90", "task-91"}

    # On base4 (after task-91 was marked current but kept unusable title), daemon.started finds task-90 (stale) + task-91 (title_bad).
    base4 = replace(after3, seq=103)
    seen_stale.clear()
    after4, effs4 = judge.titling(base4, base4, Event(104, 5.0, "daemon.started", "daemon", {}), [])
    assert [e.data["about"] for e in effs4] == ["task-90", "task-91"]
    assert seen_stale == ["task-90"]

    # Detached State({...}) diffs structurally without fallback.
    extra = Task(id="task-105", wait=OWNER, ask="ask-1", lane="lane-a", brief="Detached item")
    detached = State({**after4.subjects, extra.id: extra}, seq=after4.seq)
    assert detached.changed(after4) == ["task-105"]
    _, effs5 = judge.titling(after4, detached, Event(105, 6.0, "task", extra.id, {}), [])
    assert [e.data["about"] for e in effs5] == ["task-105"]


def test_titling_skips_old_digest_usable_titles_and_preserves_order_seen_and_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    items: list[Any] = [Lane(id="lane-a", wait=OWNER, channel="web/lane-a")]
    for i in range(1, 301):
        d = "old" if i % 2 else ("older" if i % 3 == 0 else None)
        if i % 3 == 0:
            res = f"Finished implementing and verifying work item {i} cleanly."
            items.append(
                Run(
                    id=f"run-{i}",
                    wait=None,
                    role="builder",
                    about="task-1",
                    lane="lane-a",
                    outcome="ok",
                    result=res,
                    title=f"Verified work item {i}",
                    title_digest=d,
                )
            )
        elif i % 3 == 1:
            items.append(
                Task(
                    id=f"task-{i}",
                    wait=None,
                    ask="ask-1",
                    lane="lane-a",
                    brief=f"Work item {i}",
                    outcome="ok",
                    title=f"Done work item {i}",
                    title_digest=d,
                )
            )
        else:
            items.append(
                Ask(
                    id=f"ask-{i}",
                    wait=None,
                    words=f"Please check request item {i}",
                    source=f"web/{i}",
                    lane="lane-a",
                    title=f"Check request item {i}",
                    title_digest=d,
                )
            )
    items += [
        Ask(
            id="ask-901",
            wait=OWNER,
            words="Please inspect upload retries",
            source="web/901",
            lane="lane-a",
            title="Inspect upload retries",
            title_digest="old",
        ),
        Ask(
            id="ask-902",
            wait=None,
            words="Fix upload retry",
            source="web/902",
            lane="lane-a",
            title="Fix upload retry",
            title_digest="old",
        ),
        Task(
            id="task-903",
            wait=None,
            ask="ask-1",
            lane="lane-a",
            brief="Check missing title",
            outcome="ok",
            title_digest="old",
        ),
        Task(
            id="task-904",
            wait=None,
            ask="ask-1",
            lane="lane-a",
            brief="Check bad task title",
            outcome="ok",
            title="Title Case Bad Heading",
            title_digest="old",
        ),
        Run(
            id="run-905",
            wait=None,
            role="builder",
            about="task-1",
            lane="lane-a",
            outcome="ok",
            result="Finished implementing and verifying the stale run cleanly.",
            title="Title Case Run Heading",
            title_digest="older",
        ),
        Task(
            id="task-906",
            wait=None,
            ask="ask-1",
            lane="lane-a",
            brief="Retry bad title",
            outcome="ok",
            title="Title Case Retry Heading",
            title_digest=judge.TITLE_DIGEST,
        ),
        Task(
            id="task-907",
            wait=None,
            ask="ask-1",
            lane="lane-a",
            brief="Seen bad title",
            outcome="ok",
            title="Title Case Seen Heading",
            title_digest="old",
        ),
    ]
    state = replace(State().put(*items), seq=1000)

    checked: list[str] = []
    real_stale = judge.stale_title
    monkeypatch.setattr(State, "of", lambda *_: pytest.fail("unrelated history traversed"))
    monkeypatch.setattr(judge, "stale_title", lambda s, st: checked.append(s.id) or real_stale(s, st))

    s1, eff1 = judge.titling(
        state, state, Event(1001, 1.0, "daemon.started", "daemon", {"titling": ["task-907"], "retitling": 6}), []
    )
    assert [e.data["about"] for e in eff1] == ["run-905", "task-904"] and all(e.data.get("stale") for e in eff1)
    assert set(checked) == {"ask-901", "ask-902", "task-903", "task-904", "run-905", "task-907"}
    assert [s1[i].title_digest for i in ("task-907", "run-905", "task-904")] == [judge.TITLE_DIGEST] * 3
    assert [s1[i].title_digest for i in ("task-903", "ask-902", "ask-901")] == ["old"] * 3

    checked.clear()
    ev2 = Event(
        1002,
        2.0,
        "titled",
        "run-905",
        {
            "title": "Verified the stale run",
            "text": s1["run-905"].result,
            "digest": judge.TITLE_DIGEST,
            "stale": True,
            "titling": ["task-903"],
        },
    )
    s2, eff2 = judge.titling(s1, judge.titled(s1, ev2)[0], ev2, [])
    assert [e.data["about"] for e in eff2] == ["ask-902"] and checked == ["ask-902"]
    assert s2["ask-902"].title_digest == judge.TITLE_DIGEST

    checked.clear()
    s3, eff3 = judge.titling(
        s2, s2, Event(1003, 3.0, "daemon.started", "daemon", {"titling": ["task-904", "ask-902"]}), []
    )
    assert [e.data["about"] for e in eff3] == ["task-903", "ask-901", "task-907", "task-906"]
    assert set(checked) == {"task-903", "ask-901"}

    checked.clear()
    ev4 = Event(
        1004,
        4.0,
        "titled",
        "task-903",
        {"title": "Fixed missing title", "text": "Check missing title", "digest": judge.TITLE_DIGEST, "stale": True},
    )
    s4, eff4 = judge.titling(s3, judge.titled(s3, ev4)[0], ev4, [])
    assert eff4 == [] and checked == []

    s5 = s4.put(replace(s4["ask-901"], wait=None), replace(s4["task-1"], title="Title Case Broken Later"))
    checked.clear()
    _, eff5 = judge.titling(s5, s5, Event(1005, 5.0, "titled", "task-903", {"stale": True}), [])
    assert [e.data["about"] for e in eff5] == ["task-1"] and checked == ["task-1"]

    monkeypatch.setattr(judge, "TITLE_DIGEST", "rotated-digest")
    checked.clear()
    _, eff6 = judge.titling(s5, s5, Event(1006, 6.0, "daemon.started", "daemon", {}), [])
    assert [e.data["about"] for e in eff6] == ["task-907", "task-906", "task-904", "ask-902", "task-1"]
    assert set(checked) == {"task-1", "ask-902", "task-904", "task-906", "task-907"}
