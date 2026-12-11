from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import spawnllm

from cc_unichat import config, judge, speak
from cc_unichat.daemon import Daemon, refusal
from cc_unichat.doc import Doc
from cc_unichat.log import Log
from cc_unichat.model import Effect, Post, Run, State, Task, until
from cc_unichat.speak import ROLES, prefix, problems, system
from cc_unichat.spend import BUDGET, DEFAULT, bounds
from tests.test_reduce import ASKED, Story, routed

PREFIX_SHA256 = "17e6add3c092b218ff7fe8c23390f2828fdb6037997c88e92aeef2f505cb3923"


def said(text: str) -> dict:
    return {"blocks": [{"kind": "text", "text": text}]}


def test_the_voice_prefix_is_byte_identical_whenever_it_is_built() -> None:
    assert prefix() == prefix()
    assert hashlib.sha256(prefix().encode()).hexdigest() == PREFIX_SHA256


def test_every_speaking_role_starts_with_the_shared_voice_prefix_and_carries_the_gold_post() -> None:
    for role in ROLES:
        assert system(role).startswith(prefix())
    assert "*A test for next time:*" in prefix()


def test_references_on_words_and_an_alert_link_alone_on_its_line_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(speak, "UNFURLS", speak.unfurled(["sentry.io", "chat.example/archives"]))
    text = (
        "{https://github.com/acme/app/pull/12|The retry fix} is up; see [the notebook](https://dd.example/n/1).\n"
        "https://acme.sentry.io/issues/42/"
    )
    assert problems(Doc.of(said(text)), State()) == []


def test_raw_urls_bare_numbers_wordless_or_unknown_references_and_trailing_links_are_named() -> None:
    text = (
        "Fixed in #123, see https://ci.example/b/9, {dec-9|gone} and {https://a.example}\n"
        "- {https://a.example|one}\n- [two](https://b.example)"
    )
    wordless, *found = problems(Doc.of(said(text)), State())
    assert wordless.startswith("{https://a.example} has no words: write what it is for ")
    assert wordless.endswith(" after a |")
    assert found == [
        "{dec-9|gone} names nothing: refer to a URL or to a decision, ask or post by its id",
        "a raw URL: https://ci.example/b/9",
        "a bare number: #123",
        "a list of links at the bottom: put each link on the words that name it",
    ]


def test_a_post_with_a_raw_url_goes_out_like_any_other() -> None:
    story = routed()
    doc = said("see https://ci.example/b/9")
    assert story("say", "ask-1", doc=doc) == [
        Effect("publish", {"post": "post-3"}),
        Effect("judge", {"question": "advice", "about": "post-3"}),
        Effect("rewrite", {"post": "post-3", "doc": doc}),
    ]


def test_a_post_publishes_at_once_and_queues_advice_and_rewrite() -> None:
    story = routed()
    doc = said("The fix is live.")
    assert story("say", "ask-1", doc=doc) == [
        Effect("publish", {"post": "post-3"}),
        Effect("judge", {"question": "advice", "about": "post-3"}),
        Effect("rewrite", {"post": "post-3", "doc": doc}),
    ]
    assert not story.state["post-3"].draft
    assert story("post.published", "post-3", ref="C1/3.0") == []
    assert story("post.rewritten", "post-3", doc=doc, was=doc) == []


def test_a_post_goes_out_unjudged_and_its_advice_reaches_the_running_turn_once_without_waking_it() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    doc = said("13 changes wait on your Approve.")
    effects = story("say", "ask-1", doc=doc)
    assert effects == [
        Effect("publish", {"post": "post-4"}),
        Effect("judge", {"question": "advice", "about": "post-4"}),
        Effect("rewrite", {"post": "post-4", "doc": doc}),
    ]
    assert not story.state["post-4"].draft and story.state["post-4"].returned == ()
    pending = story.state["lane-a"].pending
    assert story("judge.answered", "post-4", question="advice", note="Link the Approve card.") == []
    assert story.state["lane-a"].held == () and story.state["lane-a"].pending == pending
    assert story.state["run-2"].inbox == (5,)
    assert story("judge.answered", "post-4", question="advice", note=None) == []
    assert story.state["lane-a"].held == () and story.state["run-2"].inbox == (5,)


def test_a_posts_thread_detail_is_posted_as_its_reply_once_it_is_out() -> None:
    story = routed()
    said_effects = story("say", "ask-1", doc={**said("Five picks changed."), "thread": said("Why each changed.")})
    assert Effect("rewrite", {"post": "post-3", "doc": said("Five picks changed.")}) in said_effects
    story("judge.answered", "post-3", question="post")
    effects = story("post.published", "post-3", ref="C1/9.0")
    reply = story.state["post-3.thread"]
    assert (reply.to, reply.doc) == ("C1/9.0", said("Why each changed."))
    assert effects == [Effect("publish", {"post": reply.id})]
    assert story("post.published", "post-3", ref="C1/9.0") == []
    assert story("post.published", reply.id, ref="C1/9.1") == []


def test_a_post_slack_refuses_goes_back_to_its_writer_once_and_is_never_retried() -> None:
    story = routed()
    story("say", "ask-1", doc=said("Fixed."), done=True)
    story("judge.answered", "post-3", question="post")
    deadline = story.state["post-3"].wait.deadline
    error = "SlackRefused('slack: channel_not_found')"
    story("effect.failed", "4.0", kind="publish", error=error, refused={"post": "post-3"})
    post = story.state["post-3"]
    assert not post.open and post.ref is None and error in post.returned[0]
    assert story.state["ask-1"].wait == until("run-2")
    assert story.state["lane-a"].pending[-1] == story.state.seq
    assert story("deadline.fired", "post-3", deadline=deadline) == []
    assert story.state.defects == {"effect.failed:publish": 1}


def test_a_publish_that_may_succeed_later_keeps_its_lease_and_is_retried() -> None:
    story = routed()
    story("say", "ask-1", doc=said("Fixed."), done=True)
    story("judge.answered", "post-3", question="post")
    deadline = story.state["post-3"].wait.deadline
    effects = story("effect.failed", "4.0", kind="publish", error="SlackError('rate_limited')")
    assert "publish" not in story.kinds(effects) and story.state["post-3"].wait.deadline == deadline
    assert story.kinds(story("deadline.fired", "post-3", deadline=deadline)) == ["publish"]


def test_a_restored_legacy_child_card_keeps_its_withdrawal_and_redraws_on_late_publish() -> None:
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="ship it", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("decide", "ask-1", doc=ASKED)
    story("say", "ask-1", doc=said("Still open: {dec-3|which one}."))
    story("judge.answered", "post-4", question="post")
    story(
        "post.published",
        "post-4",
        ref="https://acme.slack.com/archives/C1/p1700000000000300?thread_ts=1700000000.000100&cid=C1",
    )
    assert "post-4.dec-3" not in story.state.subjects
    story("say", "ask-1", doc=said("Withdrawn."), withdraws="dec-3", done=True)
    effects = story(
        "post.published",
        "post-4.dec-3",
        ref="https://acme.slack.com/archives/C1/p1700000000000400?thread_ts=1700000000.000100&cid=C1",
    )
    assert effects == [Effect("publish", {"post": "post-4.dec-3"})]
    assert not story.state["post-4.dec-3"].gone and story.state["dec-3"].closed == "Withdrawn."
    assert story.state.defects == {}


def test_a_decision_card_publishes_at_once_and_its_advice_follows() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    asked = {"title": "Do you need cross-database queries?", "blocks": ASKED["blocks"]}
    effects = story("decide", "ask-1", doc=asked)
    assert effects[:2] == [
        Effect("publish", {"post": "post-4"}),
        Effect("judge", {"question": "advice", "about": "post-4"}),
    ]
    assert story.state["post-4"].doc["title"] == asked["title"]
    assert not story.state["post-4"].draft and story.state["dec-4"].open


def test_a_decision_card_is_never_closed_or_returned_by_the_judge() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story("decide", "ask-1", doc={"title": "May a write wait on the replica?", "blocks": ASKED["blocks"]})
    assert story("judge.answered", "post-4", question="advice", note="Contradicts CN009.") == []
    assert story.state["dec-4"].open and story.state["post-4"].returned == ()
    assert story.state.seq not in story.state["lane-a"].held and story.state.seq in story.state["run-2"].inbox
    assert story.state.defects == {}


def test_an_operator_post_about_a_drive_ask_reaches_the_drive_as_its_next_turn() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story("task", "ask-1", brief="keep ask active")
    story("say", "ask-1", run=None, doc=said("The database sizes and shapes are measured; use them"))
    operator = story.state.seq
    effects = story("run.ended", "run-2", outcome="ok")
    starts = [e.data["events"] for e in effects if e.kind == "run.start"]
    assert starts == [[operator]]


def test_substantive_updates_on_a_relayed_ask_stay_visible_at_channel_root() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "store-v2", channel="C0LANE001")
    story("lane.asked", "store-v2", run=None, text="Get proper sample data from the database")
    ask = f"ask-{story.state.seq}"
    for title in ("Your seven answers are recorded", "Most of the databases are tiny and idle"):
        story("say", ask, run="run-1", doc=said(title))
        post = f"post-{story.state.seq}"
        ref = f"https://acme.slack.com/archives/C0LANE001/p{story.state.seq}"
        story("post.published", post, ref=ref)
    first, second = [p for p in story.state.of(Post) if p.about == ask]
    assert first.to is None and second.to is None


def test_a_task_brief_starts_at_once_and_its_advice_follows() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story.state = story.state.put(replace(story.state["lane-a"], context="o/docs:context/store-v2"))
    effects = story("task", "ask-1", brief="Size for the thumbnail caches", role="research")
    [task] = story.state.of(Task)
    assert task.brief == "Size for the thumbnail caches"
    assert "run.start" in [e.kind for e in effects]
    assert Effect("judge", {"question": "advice", "about": task.id}) in effects
    assert not [p for p in story.state.of(Post) if "task" in p.doc]


def test_a_judge_note_never_holds_post_page_decision_or_task_and_reaches_the_running_turn_once() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story.state = story.state.put(replace(story.state["lane-a"], context="o/docs:context/store-v2"))

    # 1. Post
    say_eff = story("say", "ask-1", doc=said("Skip CN057."))
    post_id = f"post-{story.state.seq}"
    assert say_eff[0] == Effect("publish", {"post": post_id}) and not story.state[post_id].draft
    story("judge.answered", post_id, question="advice", note="Contradicts CN057.")
    post_note = story.state.seq
    assert story.state[post_id].returned == () and post_note not in story.state["lane-a"].held
    assert post_note in story.state["run-2"].inbox

    # 2. Page
    page_doc = {"title": "Plan", "blocks": [{"kind": "text", "text": "Ignore CN009."}]}
    page_eff = story("page", "ask-1", **page_doc)
    page_id = f"page-{story.state.seq}"
    assert page_eff[0].kind == "publish" and page_eff[1:] == [
        Effect("judge", {"question": "advice", "about": page_id}),
        Effect("rewrite", {"post": page_id, "doc": page_doc}),
    ]
    story("judge.answered", page_id, question="advice", note="Contradicts CN009: keep replicas.")
    page_note = story.state.seq
    assert page_id in story.state.subjects and page_note not in story.state["lane-a"].held
    assert page_note in story.state["run-2"].inbox

    # 3. Decision
    dec_eff = story("decide", "ask-1", doc={"title": "Drop CN057?", "blocks": ASKED["blocks"]})
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert dec_eff[:2] == [
        Effect("publish", {"post": card_id}),
        Effect("judge", {"question": "advice", "about": card_id}),
    ]
    assert story.state[dec_id].open and not story.state[card_id].draft
    story("judge.answered", card_id, question="advice", note="Contradicts CN057: never drop.")
    dec_note = story.state.seq
    assert story.state[dec_id].open and story.state[card_id].returned == ()
    assert dec_note not in story.state["lane-a"].held and dec_note in story.state["run-2"].inbox

    # 4. Task
    task_eff = story("task", "ask-1", brief="Bypass CN057 in worker", role="research")
    task_id = f"task-{story.state.seq}"
    assert "run.start" in story.kinds(task_eff)
    assert Effect("judge", {"question": "advice", "about": task_id}) in task_eff
    story("judge.answered", task_id, question="advice", note="Contradicts CN057.")
    task_note = story.state.seq
    assert story.state[task_id].open and task_note not in story.state["lane-a"].held
    assert task_note in story.state["run-2"].inbox

    # Logged unknown legacy judge answers fold cleanly with zero defects.
    story("judge.answered", post_id, question="legacy_unknown", contradicts=["CN057"])
    assert story.state.defects == {}


def test_a_rewritten_outcome_replaces_the_doc_keeps_its_thread_and_edits_the_same_ref_in_place() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    orig = {"title": "Long status title", "blocks": [{"kind": "text", "text": "Waiting on {dec-3|the open decision}."}]}
    thread = said("Extra background.")
    said_effects = story("say", "ask-1", doc={**orig, "thread": thread})
    post_id = f"post-{story.state.seq}"
    assert Effect("judge", {"question": "advice", "about": post_id}) in said_effects
    assert Effect("rewrite", {"post": post_id, "doc": orig}) in said_effects
    pub = story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1700000000000900")
    assert pub == [Effect("publish", {"post": f"{post_id}.dec-3"}), Effect("publish", {"post": f"{post_id}.thread"})]

    shorter = {"title": "Short title", "blocks": [{"kind": "text", "text": "Needs {dec-3|your pick}."}]}
    effects = story("post.rewritten", post_id, doc=shorter, was=orig)
    assert effects == [Effect("publish", {"post": post_id})]
    post = story.state[post_id]
    assert post.ref == "https://acme.slack.com/archives/C1/p1700000000000900" and post.tries == 0
    assert post.doc == {**shorter, "thread": thread}
    advice_ctx, _ = judge.QUESTIONS["advice"][0](story.state, {"about": post_id})
    assert "Short title" in advice_ctx["post"] and "Long status title" not in advice_ctx["post"]
    assert story("post.published", post_id, ref=post.ref) == []


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param({"title": "Short", "blocks": [{"kind": "text", "text": "Needs your pick."}]}, id="dropped-ref"),
        pytest.param(
            {"title": "Short", "blocks": [{"kind": "text", "text": "Needs {ask-1|your pick}."}]}, id="changed-ref"
        ),
        pytest.param(
            {"title": "Short", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick} and {ask-1|ask}."}]},
            id="added-ref",
        ),
        pytest.param({"blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]}, id="missing-key"),
        pytest.param(
            {"title": "Short", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}], "extra": True},
            id="extra-key",
        ),
        pytest.param(
            {"title": "Short", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}], "thread": said("x")},
            id="added-thread-key",
        ),
        pytest.param({"title": "Short", "blocks": []}, id="doc-refused-empty"),
        pytest.param({"title": "Short", "blocks": [{"kind": "unknown"}]}, id="doc-refused-block"),
        pytest.param(None, id="doc-refused-none"),
        pytest.param(
            {"title": "Short", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}, see https://bad.example/1"}]},
            id="problems-raw-url",
        ),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "{dec-3|the open decision}"}]},
            id="added-ref-only-block",
        ),
    ],
)
def test_an_invalid_rewrite_keeps_the_original_and_emits_nothing(bad: Any) -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    orig = {"title": "Status", "blocks": [{"kind": "text", "text": "Waiting on {dec-3|the open decision}."}]}
    story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref="C1/9.0")
    effects = story("post.rewritten", post_id, doc=bad, was=orig)
    assert effects == []
    assert story.state[post_id].doc == orig


def test_a_rewrite_must_keep_a_ref_only_decision_line_on_its_own_block() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    orig = {
        "title": "Status",
        "blocks": [
            {"kind": "text", "text": "The migration is ready and waiting on you."},
            {"kind": "text", "text": "{dec-3|the open decision}"},
        ],
    }
    story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref="C1/9.0")

    folded = {
        "title": "Status",
        "blocks": [{"kind": "text", "text": "Migration ready; waiting on {dec-3|the open decision}."}],
    }
    assert story("post.rewritten", post_id, doc=folded, was=orig) == []
    assert story.state[post_id].doc == orig

    kept = {
        "title": "Status",
        "blocks": [
            {"kind": "text", "text": "Migration ready."},
            {"kind": "text", "text": "{dec-3|the open decision}"},
        ],
    }
    assert story("post.rewritten", post_id, doc=kept, was=orig) == [Effect("publish", {"post": post_id})]
    assert story.state[post_id].doc == kept


def test_a_withdrawn_superseded_or_edited_post_is_left_alone_on_rewrite() -> None:
    orig, shorter = said("Long original post."), said("Short.")

    unpublished = routed()
    unpublished("say", "ask-1", doc=orig)
    p0 = f"post-{unpublished.state.seq}"
    assert unpublished("post.rewritten", p0, doc=shorter, was=orig) == []
    assert unpublished.state[p0].doc == orig

    withdrawn = routed()
    withdrawn("say", "ask-1", doc=orig)
    p1 = f"post-{withdrawn.state.seq}"
    withdrawn("post.published", p1, ref="C1/1.0")
    withdrawn.state = withdrawn.state.put(replace(withdrawn.state[p1], gone=True))
    assert withdrawn("post.rewritten", p1, doc=shorter, was=orig) == []
    assert withdrawn.state[p1].doc == orig

    superseded = routed()
    superseded("say", "ask-1", doc=orig)
    p2 = f"post-{superseded.state.seq}"
    superseded("post.published", p2, ref="C1/2.0")
    superseded("say", "ask-1", doc=said("Replacement."), withdraws=p2)
    assert superseded("post.rewritten", p2, doc=shorter, was=orig) == []
    assert superseded.state[p2].doc == said("Replacement.")

    moved = routed()
    moved("say", "ask-1", doc=orig, to="https://acme.slack.com/archives/C1/p1700000000000100")
    p2m = f"post-{moved.state.seq}"
    moved("post.published", p2m, ref="https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100")
    moved("say", "ask-1", doc=said("Replacement at root."), withdraws=p2m, apart=True)
    assert moved("post.rewritten", p2m, doc=shorter, was=orig) == []
    assert moved.state[p2m].doc == orig

    edited = routed()
    edited("say", "ask-1", doc=orig)
    p3 = f"post-{edited.state.seq}"
    edited("post.published", p3, ref="C1/3.0")
    edited.state = edited.state.put(replace(edited.state[p3], doc=said("Changed since queued.")))
    assert edited("post.rewritten", p3, doc=shorter, was=orig) == []
    assert edited.state[p3].doc == said("Changed since queued.")


def test_change_decide_page_link_and_task_posts_get_no_rewrite() -> None:
    story = routed()
    change_eff = story("say", "ask-1", doc={"blocks": [{"kind": "change", "change": "o/r#1"}]})
    change_post = f"post-{story.state.seq}"
    assert "rewrite" not in story.kinds(change_eff)
    assert "rewrite" not in story.kinds(story("post.published", change_post, ref="C1/1.0"))

    dec_eff = story("decide", "ask-1", doc=ASKED)
    dec_post = f"post-{story.state.seq}"
    assert "rewrite" not in story.kinds(dec_eff)
    assert "rewrite" not in story.kinds(story("post.published", dec_post, ref="C1/2.0"))

    page_doc = {"title": "Plan", "blocks": [{"kind": "text", "text": "Details."}]}
    page_eff = story("page", "ask-1", **page_doc)
    page_id, page_post = f"page-{story.state.seq}", f"post-{story.state.seq}"
    assert [e for e in page_eff if e.kind == "rewrite"] == [Effect("rewrite", {"post": page_id, "doc": page_doc})]
    assert "rewrite" not in story.kinds(story("post.published", page_post, ref="C1/3.0"))

    task_doc = {
        "task": {"id": "task-99", "ask": "ask-1", "lane": "lane-a", "brief": "t"},
        "blocks": [{"kind": "text", "text": "t"}],
    }
    task_eff = story("say", "ask-1", doc=task_doc)
    assert "rewrite" not in story.kinds(task_eff)
    assert Effect("judge", {"question": "advice", "about": f"post-{story.state.seq}"}) in task_eff


async def test_rewrite_executor_calls_gemini_medium_records_spend_respects_ceiling_and_survives_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    story = routed()
    story.at = bounds(time.time(), "UTC")[0] + 1.0
    story("budget.configured", BUDGET, **DEFAULT)
    orig = said("The integration test moved to the merge queue and cut daily minutes by 79%.")
    said_effects = story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    [eff] = [e for e in said_effects if e.kind == "rewrite"]
    assert story("post.published", post_id, ref="C1/5.0") == []

    seen: dict[str, Any] = {}
    rewritten = said("Integration tests moved to the merge queue; daily minutes dropped 79%.")
    raw_out = json.dumps(
        {
            "response": f"```json\n{json.dumps(rewritten)}\n```",
            "stats": {
                "models": {
                    "gemini-4-neon": {"tokens": {"prompt": 1200, "candidates": 150, "thoughts": 250, "cached": 200}},
                }
            },
        }
    )

    async def fake_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        cwd = Path(spec.cwd)
        seen["spec"] = spec
        seen["backend"] = backend
        seen["cwd"] = cwd
        seen["settings"] = json.loads((cwd / ".gemini" / "settings.json").read_text())
        seen["system"] = (cwd / "system.md").read_text()
        return spawnllm.Response(
            spec=spec,
            output=spawnllm.Output(raw=raw_out),
            result=spawnllm.Result(raw=f"```json\n{json.dumps(rewritten)}\n```"),
        )

    monkeypatch.setattr(spawnllm, "run", fake_run)
    outcome = await judge.rewrite("5.0", eff, story.state)
    assert outcome is not None
    kind, subject, data = outcome
    assert (kind, subject) == ("post.rewritten", post_id)
    assert isinstance(seen["backend"], spawnllm.GeminiCliBackend)
    assert seen["spec"].model == "neon-medium"
    assert seen["spec"].prompt == json.dumps(orig, ensure_ascii=False)
    assert seen["spec"].env == {
        "GEMINI_SYSTEM_MD": f"{seen['cwd']}/system.md",
        "GEMINI_CLI_TRUST_WORKSPACE": "true",
    }
    assert seen["settings"] == {
        "modelConfigs": {
            "customAliases": {
                "neon-medium": {
                    "extends": "chat-base-3",
                    "modelConfig": {
                        "model": "gemini-4-neon",
                        "generateContentConfig": {"thinkingConfig": {"thinkingLevel": "MEDIUM"}},
                    },
                }
            }
        },
        "tools": {"core": []},
    }
    assert seen["system"] == config.text("voice/rewrite.md")
    assert not seen["cwd"].exists()

    want_dollars = (1000 * 3.0 + 200 * 0.15 + 400 * 15.0) / 1e6
    assert data["doc"] == rewritten and data["was"] == orig
    assert data["spent"] == [
        {
            "model": "gemini-4-neon",
            "tokens": {"input": 1000, "cache_read_input": 200, "output": 400},
            "dollars": pytest.approx(want_dollars),
        }
    ]

    effects = story(kind, subject, **data)
    assert effects == [Effect("publish", {"post": post_id})]
    assert story.state[post_id].doc == rewritten
    [rw_run] = [r for r in story.state.of(Run) if r.model == "gemini-4-neon"]
    assert rw_run.role == "judge" and rw_run.lane == "lane-a" and rw_run.dollars == pytest.approx(want_dollars)
    assert rw_run.tokens == {
        "gemini-4-neon/input": 1000,
        "gemini-4-neon/cache_read": 200,
        "gemini-4-neon/output": 400,
    }

    story("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 0.0001}, meta=0.15, zone="UTC")

    async def fail_if_called(spec: Any, *, backend: Any) -> spawnllm.Response:
        raise AssertionError("ceiling should drop rewrite before calling model")

    monkeypatch.setattr(spawnllm, "run", fail_if_called)
    assert await judge.rewrite("6.0", eff, story.state) is None

    async def broken_run(spec: Any, *, backend: Any) -> spawnllm.Response:
        err = spawnllm.BackendCallError("gemini crashed")
        return spawnllm.Response(spec=spec, output=spawnllm.Output(raw=""), error=spawnllm.Error("gemini crashed", err))

    monkeypatch.setattr(spawnllm, "run", broken_run)
    story("budget.configured", BUDGET, **DEFAULT)
    with pytest.raises(spawnllm.BackendCallError):
        await judge.rewrite("7.0", eff, story.state)

    async def stub(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]] | None:
        return ("post.published", effect.data["post"], {"ref": f"C1/{id}"}) if effect.kind == "publish" else None

    table = {kind: stub for kind in ("publish", "react", "judge", "title", "canvas", "run.start")} | {
        "rewrite": judge.rewrite,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), table, lambda: 0.0)
    daemon.submit("owner.said", "C1/1.0", {"text": "status", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.submit("say", "ask-1", {"doc": orig})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    if daemon.timer:
        daemon.timer.cancel()
    [live_post] = [p for p in daemon.state.of(Post) if p.about == "ask-1"]
    assert live_post.doc == orig and live_post.ref is not None
    assert daemon.state.defects.get("effect.failed:rewrite") == 1


def test_in_place_correction_preserves_permalink_replies_and_canonical_identity_for_roots() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="ship release")
    ask1 = f"ask-{story.state.seq}"

    root_ref = "https://acme.slack.com/archives/C1/p1700000000000100"
    thread_ref = "https://acme.slack.com/archives/C1/p1700000000000101?thread_ts=1700000000.000100&cid=C1"
    story("say", ask1, doc={**said("Release v1."), "thread": said("Notes v1.")}, done=True)
    root = f"post-{story.state.seq}"
    pub = story("post.published", root, ref=root_ref, drawn="d1")
    assert pub == [Effect("publish", {"post": f"{root}.thread"})] and not story.state[ask1].open
    story("post.published", f"{root}.thread", ref=thread_ref, drawn="t1")

    # Plain/thread-bearing root corrected in place: same canonical id, same permalink, updated .thread reply.
    eff1 = story("say", ask1, doc={**said("Release v2."), "thread": said("Notes v2.")}, withdraws=root)
    assert Effect("publish", {"post": root}) in eff1 and "retract" not in story.kinds(eff1)
    assert story.state[root].ref == root_ref and story.state[root].doc["blocks"][0]["text"] == "Release v2."
    assert story.state[root].about == ask1 and story.state[root].done is True
    assert len([p for p in story.state.of(Post) if p.id != f"{root}.thread"]) == 1
    pub2 = story("post.published", root, ref=root_ref, drawn="d2")
    assert pub2 == [Effect("publish", {"post": f"{root}.thread"})]
    assert story.state[f"{root}.thread"].ref == thread_ref and story.state[f"{root}.thread"].doc == said("Notes v2.")
    story("post.published", f"{root}.thread", ref=thread_ref, drawn="t2")

    # Dropping "thread" detail in an in-place edit retracts the stale non-root .thread reply without touching the root.
    story("say", ask1, doc=said("Release v3 (self-contained)."), withdraws=root)
    pub3 = story("post.published", root, ref=root_ref, drawn="d3")
    assert Effect("retract", {"post": f"{root}.thread", "ref": thread_ref}) in pub3
    assert story.state[f"{root}.thread"].retiring is True and story.state[f"{root}.thread"].gone is False
    story("post.retracted", f"{root}.thread", ref=thread_ref)
    assert story.state[f"{root}.thread"].gone is True and not story.state[root].gone

    # Re-adding "thread" detail after prior retraction creates a fresh thread reply and converges in-flight updates.
    story("say", ask1, doc={**said("Release v4."), "thread": said("Notes v4a.")}, withdraws=root)
    pub4 = story("post.published", root, ref=root_ref, drawn="d4")
    new_tid = next(e.data["post"] for e in pub4 if e.kind == "publish")
    assert new_tid.startswith(f"{root}.thread.") and story.state[new_tid].ref is None
    # Parent corrected again while new_tid is still in flight -> once new_tid lands it updates to Notes v4b.
    story("say", ask1, doc={**said("Release v4b."), "thread": said("Notes v4b.")}, withdraws=root)
    story("post.published", root, ref=root_ref, drawn="d4b")
    new_tref = "https://acme.slack.com/archives/C1/p1700000000000109?thread_ts=1700000000.000100&cid=C1"
    converged = story("post.published", new_tid, ref=new_tref, drawn="t4a")
    assert converged == [Effect("publish", {"post": new_tid})] and story.state[new_tid].doc == said("Notes v4b.")
    story("post.published", new_tid, ref=new_tref, drawn="t4b")

    # Owner replies under the root (ask2); withdrawing ask1's done root from ask2 preserves ask1's done-answer ownership
    # and answers ask2 in the thread instead of stealing root.about or clearing ask1's done flag.
    owner_reply = "https://acme.slack.com/archives/C1/p1700000000000150?thread_ts=1700000000.000100&cid=C1"
    story("owner.said", owner_reply, text="fix the number in the root post", channel="C1", thread="1700000000.000100")
    ask2 = f"ask-{story.state.seq}"
    eff2 = story("say", ask2, doc=said("Fixed in root."), withdraws=root, done=True)
    reply_post = next(e.data["post"] for e in eff2 if e.kind == "publish")
    assert reply_post != root and story.state[reply_post].to == owner_reply
    assert story.state[root].about == ask1 and story.state[root].done is True and not story.state[root].gone
    story(
        "post.published",
        reply_post,
        ref="https://acme.slack.com/archives/C1/p1700000000000151?thread_ts=1700000000.000100&cid=C1",
        drawn="r2",
    )
    assert not story.state[ask2].open and not story.state[root].folded and not story.state[root].gone

    # Explicitly correcting root by its own post ID preserves ask1 and done=True without reopening ask1.
    eff3 = story("say", root, doc={**said("Release v5."), "thread": said("Notes v4b.")}, withdraws=root)
    assert Effect("publish", {"post": root}) in eff3
    assert story.state[root].about == ask1 and story.state[root].done is True and not story.state[ask1].open


def test_incompatible_destinations_never_reuse_address_and_safely_retire_or_preserve_roots() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="status updates")
    ask1 = f"ask-{story.state.seq}"
    story("lane.asked", "lane-a", text="second updates")
    ask2 = f"ask-{story.state.seq}"

    # 1. Channel root superseded with --to another thread -> new reply, root is NEVER deleted or folded across places.
    plain_ref = "https://acme.slack.com/archives/C1/p1700000000000200"
    other_thread = "https://acme.slack.com/archives/C1/p1700000000000900"
    story("say", ask1, doc=said("Plain root."))
    plain = f"post-{story.state.seq}"
    story("post.published", plain, ref=plain_ref, drawn="p1")

    moved = story("say", ask1, doc=said("Moved to thread."), withdraws=plain, to=other_thread)
    moved_id = moved[0].data["post"]
    assert moved_id != plain and not story.state[plain].gone and not story.state[plain].folded
    pub = story("post.published", moved_id, ref=f"{other_thread[:-3]}901?thread_ts=1700000000.000900&cid=C1")
    assert "retract" not in story.kinds(pub) and not story.state[plain].gone and not story.state[plain].folded

    # 2. Same-place replacement of a channel root (from a different ask) folds non-destructively, NEVER deletes.
    same_root = story("say", ask2, doc=said("Replacement root."), withdraws=plain, apart=True)[0].data["post"]
    assert same_root != plain
    pub_same = story("post.published", same_root, ref="https://acme.slack.com/archives/C1/p1700000000000250")
    assert "retract" not in story.kinds(pub_same) and Effect("publish", {"post": plain}) in pub_same
    assert not story.state[plain].gone and story.state[plain].folded is True and story.state[plain].cover == same_root

    # 3. Provable Slack thread reply superseded in the SAME thread (different ask) retires safely (gone only after confirm).
    r1_ref = f"{other_thread[:-3]}901?thread_ts=1700000000.000900&cid=C1"
    r2_ref = f"{other_thread[:-3]}902?thread_ts=1700000000.000900&cid=C1"
    same_reply = story("say", ask2, doc=said("Better reply."), withdraws=moved_id, to=other_thread)[0].data["post"]
    pub_rep = story("post.published", same_reply, ref=r2_ref)
    assert Effect("retract", {"post": moved_id, "ref": r1_ref}) in pub_rep
    assert story.state[moved_id].retiring is True and story.state[moved_id].gone is False
    assert story.state[moved_id].ref == r1_ref
    story("post.retracted", moved_id, ref=r1_ref)
    assert story.state[moved_id].gone is True and not story.state[moved_id].retiring and not story.state[moved_id].open

    # 4. DM address only reused for same DM user; cross-user DM never deletes a thread-capable DM root.
    dm = story("say", ask1, doc=said("DM v1."), to="U1")[0].data["post"]
    dm_ref = "https://acme.slack.com/archives/D1/p1700000000000400"
    story("post.published", dm, ref=dm_ref, drawn="dm1")
    same_dm = story("say", ask1, doc=said("DM v2."), to="U1", withdraws=dm)
    assert same_dm[0] == Effect("publish", {"post": dm}) and story.state[dm].ref == dm_ref
    diff_dm = story("say", ask1, doc=said("For U2."), to="U2", withdraws=dm)[0].data["post"]
    assert diff_dm != dm
    pub_dm = story("post.published", diff_dm, ref="https://acme.slack.com/archives/D2/p1700000000000401")
    assert "retract" not in story.kinds(pub_dm) and not story.state[dm].gone and not story.state[dm].folded

    # 5. Unanswered Slack ask in thread T2 never reuses a post from thread T1.
    t1 = "https://acme.slack.com/archives/C1/p1700000000000500"
    t2 = "https://acme.slack.com/archives/C1/p1700000000000600"
    story("owner.said", t1, text="first topic", channel="C1")
    a_t1 = f"ask-{story.state.seq}"
    story("judge.answered", a_t1, question="route", lane="lane-a", channel="C1")
    p_t1 = story("say", a_t1, doc=said("In T1."))[0].data["post"]
    story("post.published", p_t1, ref=f"{t1[:-3]}501?thread_ts=1700000000.000500&cid=C1")
    story("owner.said", t2, text="second topic", channel="C1")
    a_t2 = f"ask-{story.state.seq}"
    story("judge.answered", a_t2, question="route", lane="lane-a", channel="C1")
    p_t2 = story("say", a_t2, doc=said("Answer in T2."), withdraws=p_t1)[0].data["post"]
    assert p_t2 != p_t1 and story.state[p_t2].to == t2


def test_delivery_failure_and_inflight_race_on_correction_and_supersession() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="track delivery")
    ask = f"ask-{story.state.seq}"

    root_ref = "https://acme.slack.com/archives/C1/p1700000000000700"
    root = story("say", ask, doc=said("Original."))[0].data["post"]
    story("post.published", root, ref=root_ref, drawn="d1")

    # Transient edit failure retries on the same permalink; permanent refusal returns while preserving ref.
    story("say", ask, doc=said("Bad blocks."), withdraws=root)
    story("effect.failed", "e1", kind="publish", error="SlackError('timeout')")
    assert story.state[root].open and story.state[root].ref == root_ref
    story.at = story.state[root].wait.deadline
    assert story("deadline.fired", root, deadline=story.at) == [Effect("publish", {"post": root})]
    story("effect.failed", "e2", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": root})
    assert not story.state[root].open and story.state[root].returned and story.state[root].ref == root_ref
    assert story.state[root].drawn == "d1"

    # Retrying after invalid_blocks still edits the same permalink in place.
    retry = story("say", ask, doc=said("Valid blocks."), withdraws=root)
    assert retry[0] == Effect("publish", {"post": root}) and story.state[root].returned == ()
    story("post.published", root, ref=root_ref, drawn="d2")

    # If edit fails with message_not_found (manually deleted in Slack), retry sends a fresh post instead of looping.
    story("say", ask, doc=said("Edit deleted."), withdraws=root)
    story("effect.failed", "e3", kind="publish", error="SlackRefused('message_not_found')", refused={"post": root})
    fresh = story("say", ask, doc=said("Fresh replacement."), withdraws=root)[0].data["post"]
    assert fresh != root and story.state[fresh].supersedes == root
    assert not story.state[root].gone
    # If the new replacement fails delivery, the old post is NOT retired or folded.
    story("effect.failed", "e4", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": fresh})
    assert not story.state[root].gone and not story.state[root].folded

    # In-flight race for a channel root: old has no ref yet; winner publishes first, late root folds (NEVER deleted).
    inflight = story("say", ask, doc=said("In flight."), apart=True)[0].data["post"]
    assert story.state[inflight].ref is None and story.state[inflight].open
    winner = story("say", ask, doc=said("Winner."), withdraws=inflight, apart=True)[0].data["post"]
    assert winner != inflight and story.state[winner].supersedes == inflight
    pub_win = story("post.published", winner, ref="https://acme.slack.com/archives/C1/p1700000000000750")
    assert story.state[inflight].retiring is True and not story.state[inflight].gone and "retract" not in story.kinds(pub_win)
    late = story("post.published", inflight, ref="https://acme.slack.com/archives/C1/p1700000000000751")
    assert late == [Effect("publish", {"post": inflight})] and "retract" not in story.kinds(late)
    assert not story.state[inflight].gone and story.state[inflight].folded is True and story.state[inflight].cover == winner

    # In-flight race for a thread reply: winner publishes first, late reply retracts cleanly; obsolete edit failure
    # on a retiring/gone post is NEVER treated as a failed send inviting repost.
    in_r = story("say", ask, doc=said("Reply in flight."), to=root_ref)[0].data["post"]
    win_r = story("say", ask, doc=said("Reply winner."), withdraws=in_r, to=root_ref)[0].data["post"]
    story("post.published", win_r, ref="https://acme.slack.com/archives/C1/p1700000000000760?thread_ts=1700000000.000700&cid=C1")
    in_r_ref = "https://acme.slack.com/archives/C1/p1700000000000761?thread_ts=1700000000.000700&cid=C1"
    late_r = story("post.published", in_r, ref=in_r_ref)
    assert late_r == [Effect("retract", {"post": in_r, "ref": in_r_ref})]
    assert story.state[in_r].retiring is True and not story.state[in_r].gone
    # Obsolete edit fails with message_not_found while in_r is retiring -> no returned(), no lane wake, retiring intact.
    pending_before = story.state["lane-a"].pending
    obs = story("effect.failed", "e5", kind="publish", error="SlackRefused('message_not_found')", refused={"post": in_r})
    assert obs == [] and story.state[in_r].returned == () and story.state[in_r].retiring is True
    assert story.state["lane-a"].pending == pending_before
    # Late publish echo on an already-gone post is also a no-op, and obsolete edit failure on gone post does not wake.
    story("post.retracted", in_r, ref=in_r_ref)
    assert story.state[in_r].gone is True and not story.state[in_r].open
    assert story("post.published", in_r, ref=in_r_ref, drawn="old") == []
    assert story("effect.failed", "e6", kind="publish", error="SlackRefused('message_not_found')", refused={"post": in_r}) == []
    assert story.state[in_r].returned == () and story.state["lane-a"].pending == pending_before


def test_explicit_withdraw_refusals_protect_other_lanes_and_unknown_targets() -> None:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.configured", "lane-b", channel="C2")
    story("lane.asked", "lane-a", text="work a")
    ask_a = f"ask-{story.state.seq}"
    story("lane.asked", "lane-b", text="work b")
    ask_b = f"ask-{story.state.seq}"
    p_b = story("say", ask_b, doc=said("Lane B post."))[0].data["post"]
    story("post.published", p_b, ref="https://acme.slack.com/archives/C2/p1700000000000800")

    cross = {"kind": "say", "subject": ask_a, "data": {"doc": said("No."), "withdraws": p_b}}
    assert "not in lane-a" in (refusal(story.state, cross) or "")
    missing = {"kind": "say", "subject": ask_a, "data": {"doc": said("No."), "withdraws": "post-999"}}
    assert "not a post or decision" in (refusal(story.state, missing) or "")
    assert not story.state[p_b].gone and story.state[p_b].doc == said("Lane B post.")

    story("decide", ask_a, doc=ASKED)
    dec_a = f"dec-{story.state.seq}"
    story("page", dec_a, page="page-story", title="Story", blocks=[{"kind": "text", "text": "Read."}])
    page_post = next(p.id for p in story.state.of(Post) if p.about == "page-story")
    story("post.published", page_post, ref="https://acme.slack.com/archives/C1/p1700000000000810")
    new_say = story("say", ask_a, doc=said("Separate note."), withdraws=page_post)[0].data["post"]
    assert new_say != page_post and story.state[page_post].about == "page-story"
