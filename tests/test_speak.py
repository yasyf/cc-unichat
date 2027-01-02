from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import config, judge, slack, speak
from cc_unichat.doc import Doc
from cc_unichat.log import Log
from cc_unichat.model import Effect, Post, Run, State, Task, until
from cc_unichat.speak import ROLES, prefix, problems, system
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_judge import FAKE_PI, SONNET_CALL, fake_pi
from tests.test_reduce import ASKED, Story, routed

WORDS = " ".join(f"w{i}" for i in range(50))
PREFIX_SHA256 = "35a4ea1cc26dfe9529148e9854309b6c7accc23208f4f03c2cdf11220e8ac1e5"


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
    ]


def test_a_post_of_fifty_body_words_publishes_at_once_then_its_rewrite_edits_it_in_place() -> None:
    story = routed()
    doc, short = {"title": "The fix is live", **said(WORDS)}, {"title": "The fix is live", **said("w0")}
    assert story("say", "ask-1", doc=doc) == [
        Effect("publish", {"post": "post-3"}),
        Effect("judge", {"question": "advice", "about": "post-3"}),
        Effect("rewrite", {"post": "post-3", "doc": doc}),
    ]
    assert not story.state["post-3"].draft
    assert story("post.published", "post-3", ref="C1/3.0") == []
    assert story("post.rewritten", "post-3", doc=short, was=doc) == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].doc == short
    fewer = said(f"{WORDS.rsplit(' ', 1)[0]} https://ci.example/b/9")
    assert "rewrite" not in story.kinds(story("say", "ask-1", doc=fewer))


def test_a_post_from_a_model_other_than_opus_goes_out_as_opus_wrote_it_then_gemini_edits_it_in_place() -> None:
    story = routed()
    story.state = story.state.put(replace(story.state["run-2"], model="gpt-6.3-astra"))
    draft, opus, human = ({"title": "The fix is live", **said(f"{w} {WORDS}")} for w in ("draft", "opus", "human"))
    effects = story("say", "ask-1", run="run-2", doc=draft)
    assert Effect("author", {"post": "post-3", "doc": draft}) in effects and "publish" not in story.kinds(effects)
    assert story.state["post-3"].draft and story.state["post-3"].wait.deadline == speak.AUTHOR_SECONDS
    assert story("post.authored", "post-3", doc=opus, was=draft) == [
        Effect("publish", {"post": "post-3"}),
        Effect("rewrite", {"post": "post-3", "doc": opus}),
    ]
    assert story("post.authored", "post-3", doc=human, was=draft) == []
    story("post.published", "post-3", ref="C1/3.0")
    assert story("post.rewritten", "post-3", doc=human, was=opus) == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].doc == human
    assert story("post.rewritten", "post-3", doc=opus, was=draft) == []
    story.state = story.state.put(replace(story.state["run-2"], model="claude-opus-5-6"))
    assert "author" not in story.kinds(story("say", "ask-1", run="run-2", doc=draft))


def test_an_opus_draft_that_touches_anything_but_text_goes_out_as_the_agent_drafted_it() -> None:
    story = routed()
    story.state = story.state.put(replace(story.state["run-2"], model="gpt-6.3-astra"))
    table = {"kind": "table", "columns": ["Region", "p99"], "rows": [["EU", "2.6 s"]]}
    draft = {"title": "EU uploads are slow", "blocks": [said("The fix is in review.")["blocks"][0], table]}
    story("say", "ask-1", run="run-2", doc=draft)
    moved = {**draft, "blocks": [said("The fix is in review now.")["blocks"][0], {**table, "rows": [["EU", "2 s"]]}]}
    assert story("post.authored", "post-3", doc=moved, was=draft) == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].doc == draft and not story.state["post-3"].draft


def test_a_held_draft_goes_out_unchanged_once_its_author_limit_passes_and_a_late_opus_post_is_dropped() -> None:
    story = routed()
    story.state = story.state.put(replace(story.state["run-2"], model="gpt-6.3-astra"))
    draft, opus = ({"title": "The fix is live", **said(f"{w} {WORDS}")} for w in ("draft", "opus"))
    story("say", "ask-1", run="run-2", doc=draft)
    story.at = speak.AUTHOR_SECONDS
    assert story("deadline.fired", "post-3", deadline=speak.AUTHOR_SECONDS) == [Effect("publish", {"post": "post-3"})]
    assert story.state["post-3"].doc == draft and not story.state["post-3"].draft
    assert story("post.authored", "post-3", doc=opus, was=draft) == []
    assert story.state["post-3"].doc == draft


async def test_the_author_step_asks_opus_once_on_pi_with_no_tools_and_returns_its_post(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    call = fake_pi(tmp_path, monkeypatch, FAKE_PI)
    monkeypatch.setenv("OPENAI_API_KEY", "x")
    draft, opus = ({"title": "The fix is live", **said(f"{w} {WORDS}")} for w in ("draft", "opus"))
    monkeypatch.setenv("FAKE_PI_REPLY", f"```json\n{json.dumps(opus)}\n```")
    kind, pid, data = await judge.author("e-1", Effect("author", {"post": "post-3", "doc": draft}), routed().state)
    assert (kind, pid, data["doc"], data["was"], len(data["spent"])) == ("post.authored", "post-3", opus, draft, 1)
    ran = json.loads(call.read_text())
    argv = ran["argv"]
    flag = {a: argv[i + 1] for i, a in enumerate(argv[:-1]) if a.startswith("--")}
    assert (flag["--mode"], flag["--provider"], flag["--model"]) == ("json", "anthropic", "claude-opus-5-6")
    assert {"--no-session", "--no-tools", "--no-mcp"} <= set(argv) and "--tools" not in argv
    assert flag["--system-prompt"].startswith(prefix()) and json.loads(ran["stdin"]) == draft
    assert ran["key"] == "sk-test" and "OPENAI_API_KEY" not in ran["env"]


@pytest.mark.parametrize("script", ["import time\ntime.sleep(5)", "import sys\nsys.exit(1)"])
async def test_the_author_step_sends_the_draft_unchanged_when_opus_is_slow_or_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str
) -> None:
    fake_pi(tmp_path, monkeypatch, script)
    monkeypatch.setattr(judge, "AUTHOR_SECONDS", 0.5)
    draft = {"title": "The fix is live", **said(WORDS)}
    got = await judge.author("e-1", Effect("author", {"post": "post-3", "doc": draft}), routed().state)
    assert got == ("post.authored", "post-3", {"doc": draft, "was": draft, "spent": []})


@pytest.mark.parametrize(("stop", "reply"), [("error", "{}"), ("stop", "not a post")])
async def test_a_paid_opus_failure_sends_the_draft_unchanged_and_books_its_call_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stop: str, reply: str
) -> None:
    fake_pi(tmp_path, monkeypatch, FAKE_PI)
    monkeypatch.setenv("FAKE_PI_STOP", stop)
    monkeypatch.setenv("FAKE_PI_REPLY", reply)
    story = routed()
    story.state = story.state.put(replace(story.state["run-2"], model="gpt-6.3-astra"))
    draft = {"title": "The fix is live", **said(WORDS)}
    story("say", "ask-1", run="run-2", doc=draft)
    kind, pid, data = await judge.author("e-1", Effect("author", {"post": "post-3", "doc": draft}), story.state)
    assert (kind, pid, data["spent"]) == ("post.authored", "post-3", [SONNET_CALL])
    before = story.state
    assert Effect("publish", {"post": "post-3"}) in story(kind, pid, **data)
    assert story.state["post-3"].doc == draft and not story.state["post-3"].draft
    booked = [r for i in story.state.changed(before) if isinstance(r := story.state[i], Run) and r.role == "judge"]
    assert [r.dollars for r in booked] == [SONNET_CALL["dollars"]]


async def test_the_rewrite_step_asks_neon_on_pi_with_only_its_providers_credentials_and_returns_its_edit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    call = fake_pi(tmp_path, monkeypatch, FAKE_PI)
    monkeypatch.setitem(config.settings(), "secrets", {"KEPT_KEY": {"command": ["true"], "inherit": False}})
    hidden = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "EXA_API_KEY", "CCU_URL", "CLAUDECODE", "KEPT_KEY")
    for name in (*hidden, "GEMINI_API_KEY"):
        monkeypatch.setenv(name, "x")
    monkeypatch.setenv("FAKE_PI_MODEL", "gemini-4-neon")
    sent, edited = said(f"sent {WORDS}"), said(f"edited {WORDS}")
    monkeypatch.setenv("FAKE_PI_REPLY", json.dumps(edited))
    kind, pid, data = await judge.rewrite("e-1", Effect("rewrite", {"post": "post-3", "doc": sent}), routed().state)
    tokens = {"input": 10, "cache_creation_input": 20, "cache_read_input": 30, "output": 5}
    dollars = pytest.approx((10 * 3.0 + 5 * 15.0 + 30 * 0.15) / 1_000_000)
    spent = [{"model": "gemini-4-neon", "tokens": tokens, "dollars": dollars}]
    assert (kind, pid, data) == ("post.rewritten", "post-3", {"doc": edited, "was": sent, "spent": spent})
    ran = json.loads(call.read_text())
    flag = {a: ran["argv"][i + 1] for i, a in enumerate(ran["argv"][:-1]) if a.startswith("--")}
    assert (flag["--provider"], flag["--model"], flag["--thinking"]) == ("google", "gemini-4-neon", "medium")
    assert "--no-tools" in ran["argv"] and json.loads(ran["stdin"]) == sent
    assert flag["--system-prompt"] == "\n\n".join(map(config.text, ("voice/rewrite.md", "voice/keep.md")))
    assert {"GEMINI_API_KEY", "PI_CODING_AGENT_DIR", *config.settings()["pi"]["env"]} <= set(ran["env"])
    assert not set(hidden) & set(ran["env"])


async def test_a_failed_rewrite_keeps_the_sent_words_and_books_once_what_pi_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    effect = Effect("rewrite", {"post": "post-3", "doc": said(WORDS)})
    fake_pi(tmp_path, monkeypatch, "import sys\nsys.exit(1)")
    with pytest.raises(RuntimeError, match="pi exited 1"):
        await judge.rewrite("e-1", effect, routed().state)
    fake_pi(tmp_path, monkeypatch, FAKE_PI)
    monkeypatch.setenv("FAKE_PI_STOP", "error")
    monkeypatch.setenv("FAKE_PI_REPLY", json.dumps(said(f"edited {WORDS}")))
    story = routed()
    story("say", "ask-1", doc=said(WORDS))
    story("post.published", "post-3", ref="C1/3.0")
    outcome = await judge.rewrite("e-1", effect, story.state)
    assert outcome == ("judge.failed", "post-3", {"spent": [SONNET_CALL]})
    before = story.state
    assert story(outcome[0], outcome[1], **outcome[2]) == []
    assert story.state["post-3"].doc == said(WORDS)
    assert [(story.state[i].role, story.state[i].dollars) for i in story.state.changed(before)] == [
        ("judge", SONNET_CALL["dollars"])
    ]


def test_a_post_goes_out_unjudged_and_its_advice_is_held_for_future_turns_without_waking() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    doc = said("13 changes wait on your Approve.")
    effects = story("say", "ask-1", doc=doc)
    assert effects == [
        Effect("publish", {"post": "post-4"}),
        Effect("judge", {"question": "advice", "about": "post-4"}),
    ]
    assert not story.state["post-4"].draft and story.state["post-4"].returned == ()
    pending = story.state["lane-a"].pending
    assert story("judge.answered", "post-4", question="advice", note="Link the Approve card.") == []
    note_seq = story.state.seq
    assert story.state["lane-a"].held == (note_seq,) and story.state["lane-a"].pending == pending
    assert story.state["run-2"].inbox == ()
    assert story("judge.answered", "post-4", question="advice", note=None) == []
    assert story.state["lane-a"].held == (note_seq,) and story.state["run-2"].inbox == ()
    assert story("run.ended", "run-2", outcome="ok") == []
    assert story.state["lane-a"].run is None and story.state["lane-a"].held == (note_seq,)
    woke = story("lane.asked", "lane-a", text="next ask")
    assert [(e.data["role"], e.data["events"]) for e in woke if e.kind == "run.start"] == [
        ("owner", [note_seq, story.state.seq])
    ]
    assert story.state["lane-a"].held == ()


def test_a_posts_thread_detail_is_posted_as_its_reply_once_it_is_out() -> None:
    story = routed()
    said_effects = story("say", "ask-1", doc={**said(WORDS), "thread": said("Why each changed.")})
    assert Effect("rewrite", {"post": "post-3", "doc": said(WORDS)}) in said_effects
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


def test_a_judge_note_holds_writing_advice_for_future_turns_and_delivers_task_advice_live() -> None:
    story = routed()
    story("budget.configured", BUDGET, **DEFAULT)
    story.state = story.state.put(replace(story.state["lane-a"], context="o/docs:context/store-v2"))

    # 1. Post
    say_eff = story("say", "ask-1", doc=said("Skip CN057."))
    post_id = f"post-{story.state.seq}"
    assert say_eff[0] == Effect("publish", {"post": post_id}) and not story.state[post_id].draft
    story("judge.answered", post_id, question="advice", note="Contradicts CN057.")
    post_note = story.state.seq
    assert story.state[post_id].returned == () and post_note in story.state["lane-a"].held
    assert post_note not in story.state["run-2"].inbox

    # 2. Page
    page_doc = {"title": "Plan", "blocks": [{"kind": "text", "text": "Ignore CN009."}]}
    page_eff = story("page", "ask-1", **page_doc)
    page_id = f"page-{story.state.seq}"
    assert page_eff[0].kind == "publish" and page_eff[1:] == [
        Effect("judge", {"question": "advice", "about": page_id}),
    ]
    story("judge.answered", page_id, question="advice", note="Contradicts CN009: keep replicas.")
    page_note = story.state.seq
    assert page_id in story.state.subjects and page_note in story.state["lane-a"].held
    assert page_note not in story.state["run-2"].inbox

    # 3. Decision
    dec_eff = story("decide", "ask-1", doc={"title": "Drop CN057?", "blocks": ASKED["blocks"]})
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    assert dec_eff[:2] == [
        Effect("publish", {"post": card_id}),
        Effect("judge", {"question": "advice", "about": card_id}),
    ]
    assert story.state[dec_id].open and not story.state[card_id].draft
    assert story("judge.answered", card_id, question="advice", note="Contradicts CN057: never drop.") == []
    dec_note = story.state.seq
    assert story.state[dec_id].open and story.state[card_id].returned == ()
    assert dec_note in story.state["lane-a"].held and dec_note not in story.state["run-2"].inbox

    task_eff = story("task", "ask-1", brief="Bypass CN057 in worker", role="research")
    task_id = f"task-{story.state.seq}"
    assert "run.start" in story.kinds(task_eff)
    assert Effect("judge", {"question": "advice", "about": task_id}) in task_eff
    story("judge.answered", task_id, question="advice", note="Contradicts CN057.")
    task_note = story.state.seq
    assert story.state[task_id].open and task_note in story.state["run-2"].inbox
    assert task_note not in story.state["lane-a"].held

    cb_eff = story("task", "ask-1", brief="Check PR #4", at=900.0)
    cb_id = f"task-{story.state.seq}"
    assert Effect("judge", {"question": "checkback_note", "about": cb_id}) in cb_eff
    story("judge.answered", cb_id, question="checkback_note", note="PR merge already wakes you.")
    cb_note = story.state.seq
    assert cb_note in story.state["run-2"].inbox and cb_note not in story.state["lane-a"].held

    # Logged unknown legacy judge answers fold cleanly with zero defects.
    story("judge.answered", post_id, question="legacy_unknown", contradicts=["CN057"])
    assert story.state.defects == {}


def test_a_rewritten_outcome_keeps_an_authored_title_and_thread_while_editing_the_body_in_place() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    orig = {"title": "Long status title", "blocks": [{"kind": "text", "text": "Waiting on {dec-3|the open decision}."}]}
    thread = said("Extra background.")
    story.at = 100.0
    said_effects = story("say", "ask-1", doc={**orig, "thread": thread})
    post_id = f"post-{story.state.seq}"
    assert Effect("judge", {"question": "advice", "about": post_id}) in said_effects
    story.at = 101.0
    pub = story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1700000000000900")
    assert pub == [Effect("publish", {"post": f"{post_id}.thread"})]

    story.at = 122.0
    re_titled = {"title": "Short title", "blocks": [{"kind": "text", "text": "Needs {dec-3|your pick}."}]}
    assert story("post.rewritten", post_id, doc=re_titled, was=orig) == []
    assert story.state[post_id].doc == {**orig, "thread": thread}

    shorter = {"title": "Long status title", "blocks": [{"kind": "text", "text": "Needs {dec-3|your pick}."}]}
    effects = story("post.rewritten", post_id, doc=shorter, was=orig)
    assert effects == [Effect("publish", {"post": post_id})]
    post = story.state[post_id]
    assert post.ref == "https://acme.slack.com/archives/C1/p1700000000000900" and post.tries == 0
    assert post.doc == {**shorter, "thread": thread}
    advice_ctx, _ = judge.QUESTIONS["advice"][0](story.state, {"about": post_id})
    assert "Long status title" in advice_ctx["post"] and "Needs your pick." in advice_ctx["post"]
    assert story("post.published", post_id, ref=post.ref) == []


def test_authored_slack_post_title_stays_stable_when_delayed_rewrite_arrives_15_to_30s_later() -> None:
    story = routed()
    orig = {
        "title": "Uploads CI costs 79% less",
        "blocks": [{"kind": "text", "text": "The integration test moved to the merge queue."}],
    }
    story.at = 1000.0
    said_effects = story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    assert Effect("publish", {"post": post_id}) in said_effects

    story.at = 1001.0
    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1700000000001000")
    assert story.state[post_id].to is None
    first = slack.layout(Doc.of(story.state[post_id].doc), slack.View())
    assert first.text == "ℹ️ Uploads CI costs 79% less"
    assert first.blocks[0] == {
        "type": "header",
        "text": {"type": "plain_text", "text": "ℹ️ Uploads CI costs 79% less", "emoji": True},
    }

    story.at = 1020.0
    title_only = {"title": "CI savings", "blocks": orig["blocks"]}
    assert story("post.rewritten", post_id, doc=title_only, was=orig) == []

    story.at = 1028.0
    title_and_body = {
        "title": "CI savings",
        "blocks": [{"kind": "text", "text": "Integration tests moved to the merge queue."}],
    }
    assert story("post.rewritten", post_id, doc=title_and_body, was=orig) == []

    after = slack.layout(Doc.of(story.state[post_id].doc), slack.View())
    assert after == first
    assert story.state[post_id].doc == orig
    assert story.state[post_id].to is None


@pytest.mark.parametrize(
    "orig",
    [
        pytest.param(
            {"blocks": [{"kind": "text", "text": "Integration tests moved to the merge queue."}]},
            id="no-key",
        ),
        pytest.param(
            {"title": "", "blocks": [{"kind": "text", "text": "Integration tests moved to the merge queue."}]},
            id="empty-title",
        ),
        pytest.param(
            {"title": "   ", "blocks": [{"kind": "text", "text": "Integration tests moved to the merge queue."}]},
            id="blank-title",
        ),
    ],
)
def test_untitled_post_publishes_immediately_and_accepts_one_generated_title_without_re_rewriting(orig: dict) -> None:
    story = routed()
    thread = said("Extra thread context.")
    story.at = 2000.0
    said_effects = story("say", "ask-1", doc={**orig, "thread": thread})
    post_id = f"post-{story.state.seq}"
    assert Effect("publish", {"post": post_id}) in said_effects

    story.at = 2001.0
    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p1700000000002000")

    story.at = 2020.0
    generated = {
        "title": "Integration tests moved to the merge queue",
        "blocks": [{"kind": "text", "text": "Daily CI minutes dropped 79%."}],
    }
    effects = story("post.rewritten", post_id, doc=generated, was=orig)
    assert effects == [Effect("publish", {"post": post_id})]
    assert story.state[post_id].doc == {**generated, "thread": thread}

    story.at = 2035.0
    second = {**generated, "title": "Another title"}
    assert story("post.rewritten", post_id, doc=second, was=orig) == []
    assert story("post.rewritten", post_id, doc=second, was=generated) == []
    assert story.state[post_id].doc == {**generated, "thread": thread}


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param({"title": "", "blocks": [{"kind": "text", "text": "Short."}]}, id="added-empty-title"),
        pytest.param({"title": "   ", "blocks": [{"kind": "text", "text": "Short."}]}, id="added-blank-title"),
        pytest.param({"title": "Line 1\nLine 2", "blocks": [{"kind": "text", "text": "Short."}]}, id="multiline-title"),
        pytest.param({"title": ["bad"], "blocks": [{"kind": "text", "text": "Short."}]}, id="non-string-title"),
        pytest.param({"title": "x" * 151, "blocks": [{"kind": "text", "text": "Short."}]}, id="too-long-title"),
        pytest.param(
            {"title": "See https://bad.example/1", "blocks": [{"kind": "text", "text": "Short."}]},
            id="raw-url-in-generated-title",
        ),
        pytest.param(
            {"title": "Fixed #123", "blocks": [{"kind": "text", "text": "Short."}]},
            id="bare-number-in-generated-title",
        ),
        pytest.param(
            {"title": "Generated", "blocks": [{"kind": "text", "text": "Short."}], "extra": True},
            id="generated-title-with-extra-key",
        ),
    ],
)
def test_invalid_generated_title_for_untitled_post_is_rejected(bad: Any) -> None:
    story = routed()
    orig = said("Long original update.")
    story("say", "ask-1", doc=orig)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref="C1/9.0")
    assert story("post.rewritten", post_id, doc=bad, was=orig) == []
    assert story.state[post_id].doc == orig


def test_late_rewrite_never_overrides_explicit_correction_of_untitled_post() -> None:
    orig = said("Initial unconfirmed update.")
    generated = {"title": "Generated title", "blocks": [{"kind": "text", "text": "Short update."}]}

    corrected = routed()
    corrected.at = 3000.0
    corrected("say", "ask-1", doc=orig)
    p1 = f"post-{corrected.state.seq}"
    corrected.at = 3001.0
    corrected("post.published", p1, ref="C1/3.0")
    explicit = {"title": "Explicitly corrected title", "blocks": [{"kind": "text", "text": "Verified fix."}]}
    corrected.state = corrected.state.put(replace(corrected.state[p1], doc=explicit))
    corrected.at = 3022.0
    assert corrected("post.rewritten", p1, doc=generated, was=orig) == []
    assert corrected.state[p1].doc == explicit

    superseded = routed()
    superseded.at = 3000.0
    superseded("say", "ask-1", doc=orig)
    p2 = f"post-{superseded.state.seq}"
    superseded.at = 3001.0
    superseded("post.published", p2, ref="C1/4.0")
    superseded.at = 3010.0
    superseded("say", "ask-1", doc=explicit, withdraws=p2)
    replacement = f"post-{superseded.state.seq}"
    superseded.at = 3025.0
    assert superseded("post.rewritten", p2, doc=generated, was=orig) == []
    assert superseded.state[p2].doc == orig
    assert superseded.state[p2].to is None and superseded.state[replacement].to is None


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param({"title": "Status", "blocks": [{"kind": "text", "text": "Needs your pick."}]}, id="dropped-ref"),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {ask-1|your pick}."}]}, id="changed-ref"
        ),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick} and {ask-1|ask}."}]},
            id="added-ref",
        ),
        pytest.param({"blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]}, id="missing-key"),
        pytest.param(
            {"title": "Short", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]},
            id="changed-authored-title",
        ),
        pytest.param(
            {"title": "", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]},
            id="blanked-authored-title",
        ),
        pytest.param(
            {"title": ["Status"], "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}]},
            id="non-string-title",
        ),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}], "extra": True},
            id="extra-key",
        ),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}."}], "thread": said("x")},
            id="added-thread-key",
        ),
        pytest.param({"title": "Status", "blocks": []}, id="doc-refused-empty"),
        pytest.param({"title": "Status", "blocks": [{"kind": "unknown"}]}, id="doc-refused-block"),
        pytest.param(None, id="doc-refused-none"),
        pytest.param(
            {"title": "Status", "blocks": [{"kind": "text", "text": "Needs {dec-3|pick}, see https://bad.example/1"}]},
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
    assert superseded.state[p2].doc == orig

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
    assert "rewrite" not in story.kinds(page_eff)
    assert Effect("judge", {"question": "advice", "about": page_id}) in page_eff
    assert "rewrite" not in story.kinds(story("post.published", page_post, ref="C1/3.0"))

    task_doc = {
        "task": {"id": "task-99", "ask": "ask-1", "lane": "lane-a", "brief": "t"},
        "blocks": [{"kind": "text", "text": WORDS}],
    }
    task_eff = story("say", "ask-1", doc=task_doc)
    assert "rewrite" not in story.kinds(task_eff)
    assert Effect("judge", {"question": "advice", "about": f"post-{story.state.seq}"}) in task_eff


def test_withdrawing_a_decision_preserves_its_replacement_reference_across_doc_shapes() -> None:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("decide", "ask-1", doc={**ASKED, "title": "Rollout plan"})
    story("page", "lane-a", title="Plan", blocks=[{"kind": "text", "text": "Summary."}])
    old_id, new_id = "dec-3", "dec-4"

    # Separate title with replacement ref in a later block (including trailing ref-only decision line)
    titled = {
        "title": "Superseded",
        "blocks": [
            {"kind": "text", "text": "Split the rollout into two phases."},
            {"kind": "text", "text": f"{{{new_id}|Rollout plan}}"},
        ],
    }
    assert speak.withdrawal(story.state, titled, old_id) == f"Superseded — {{{new_id}|Rollout plan}}"

    # Same title and ref label avoids stuttering
    same_title = {"title": "Rollout plan", "blocks": [{"kind": "text", "text": f"See {{{new_id}|Rollout plan}}."}]}
    assert speak.withdrawal(story.state, same_title, old_id) == f"{{{new_id}|Rollout plan}}"

    # Inline ref on line 1 is kept intact
    inline = said(f"Replaced by {{{new_id}|the revised pick}}.")
    assert speak.withdrawal(story.state, inline, old_id) == f"Replaced by {{{new_id}|the revised pick}}."

    # Long line (>120 chars) never slices inside {target|words}
    long_doc = said(f"{'x' * 130} see {{{new_id}|revised pick}}")
    long_why = speak.withdrawal(story.state, long_doc, old_id)
    assert long_why.endswith(f"— {{{new_id}|revised pick}}") and "{" not in long_why.split(" — ", 1)[0]

    # Prefers open replacement decision over page ref and ignores self-ref to withdrawn decision
    multi = said(f"Withdrew {{{old_id}|old}}, see {{page-5|Plan}} and {{{new_id}|Rollout plan}}.")
    assert speak.withdrawal(story.state, multi, old_id) == (
        f"Withdrew {{{old_id}|old}}, see {{page-5|Plan}} and {{{new_id}|Rollout plan}}."
    )
    multi_titled = {"title": "Superseded", "blocks": multi["blocks"]}
    assert speak.withdrawal(story.state, multi_titled, old_id) == f"Superseded — {{{new_id}|Rollout plan}}"

    # Self-ref only drops raw braces instead of linking to itself
    self_only = said(f"Closing {{{old_id}|the old question}}.")
    assert speak.withdrawal(story.state, self_only, old_id) == "Closing the old question."

    # Markdown URL link is preserved when no decision ref is present
    md_url = {
        "title": "Superseded",
        "blocks": [{"kind": "text", "text": "See [new card](https://acme.slack.com/archives/C1/p2)."}],
    }
    assert (
        speak.withdrawal(story.state, md_url, old_id) == "Superseded — {https://acme.slack.com/archives/C1/p2|new card}"
    )

    # Plain withdrawal without any ref stays verbatim
    assert speak.withdrawal(story.state, said("No longer needed"), old_id) == "No longer needed"


def test_historical_judge_post_replay_delivers_advice_without_republishing(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    state = State()
    for at, kind, subject, data in (
        (0.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (1.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (2.0, "say", "ask-1", {"doc": said("Ready.")}),
    ):
        state, _ = log.append(state, at, kind, subject, data)
    assert not state["post-3"].draft
    state, outbox = log.append(state, 3.0, "judge.answered", "post-3", {"question": "post", "note": "Cite the PR."})
    assert outbox == [] and state.seq in state["lane-a"].held and state.seq not in state["run-2"].inbox
    assert state.defects == {}
    rebuilt = log.replay(rebuild=True)
    assert not rebuilt["post-3"].draft and rebuilt.seq in rebuilt["lane-a"].held
    assert rebuilt.seq not in rebuilt["run-2"].inbox and rebuilt.defects == {}


def test_failed_gemini_edit_on_already_sent_post_or_non_card_reply_never_wakes_or_returns() -> None:
    orig, shorter = said("Long original update."), said("Short update.")
    ref1 = "https://acme.slack.com/archives/C1/p1700000000000300"

    for mode in ("refused", "timed_out", "decision_reply"):
        story = routed()
        target = "ask-1"
        if mode == "decision_reply":
            story("decide", "ask-1", doc=ASKED)
            target = f"dec-{story.state.seq}"
            story("post.published", f"post-{story.state.seq}", ref=ref1[:-3] + "200")
        story("say", target, doc=orig)
        pid = f"post-{story.state.seq}"
        story("post.published", pid, ref=ref1)
        story("run.ended", "run-2", outcome="ok")
        assert story("post.rewritten", pid, doc=shorter, was=orig) == [Effect("publish", {"post": pid})]
        if mode == "timed_out":
            effects: list[Effect] = []
            while story.state[pid].open:
                effects = story("deadline.fired", pid, deadline=story.state[pid].wait.deadline)
            want_defects = {"post.lost": 1}
        else:
            cant = {"kind": "publish", "error": "SlackRefused('cant_update')", "refused": {"post": pid}}
            effects = story("effect.failed", "9.0", **cant)
            want_defects = {"effect.failed:publish": 1}
        assert effects == []
        assert not story.state[pid].open and story.state[pid].ref == ref1 and story.state[pid].returned == ()
        assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
        assert story.state.defects == want_defects


def test_idle_advice_and_budget_held_lane_keep_writing_forward_only_and_task_notes_timely() -> None:
    idle = routed()
    idle("budget.configured", BUDGET, **DEFAULT)
    idle.state = idle.state.put(replace(idle.state["lane-a"], context="o/docs:context/store-v2"))
    idle("say", "ask-1", doc=said("Update."))
    pid = f"post-{idle.state.seq}"
    idle("page", "ask-1", title="Plan", blocks=[{"kind": "text", "text": "Body."}])
    page_id = f"page-{idle.state.seq}"
    idle("decide", "ask-1", doc=ASKED)
    card_id = f"post-{idle.state.seq}"
    idle("task", "ask-1", brief="Do work", role="research")
    task_id = f"task-{idle.state.seq}"
    idle("task", "ask-1", brief="Check PR", at=900.0)
    cb_id = f"task-{idle.state.seq}"
    idle("run.ended", "run-2", outcome="ok")
    assert idle.state["lane-a"].run is None

    notes: list[int] = []
    for subj, q in (
        (pid, "advice"),
        (page_id, "advice"),
        (card_id, "advice"),
        (task_id, "advice"),
        (cb_id, "checkback_note"),
    ):
        assert idle("judge.answered", subj, question=q, note=f"note for {subj}") == []
        notes.append(idle.state.seq)
    assert idle.state["lane-a"].run is None and idle.state["lane-a"].held == tuple(notes)
    woke = idle("lane.asked", "lane-a", text="next ask")
    assert [(e.data["role"], e.data["events"]) for e in woke if e.kind == "run.start"] == [
        ("owner", [*notes, idle.state.seq])
    ]
    assert idle.state["lane-a"].held == ()

    held = routed()
    held("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 0.01}, meta=0.15, zone="UTC")
    held.state = held.state.put(replace(held.state["lane-a"], context="o/docs:context/store-v2"))
    held("say", "ask-1", doc=said("Sent earlier."))
    sent_id = f"post-{held.state.seq}"
    held("post.published", sent_id, ref="https://acme.slack.com/archives/C1/p1700000000000301")
    held("task", "ask-1", brief="Worker task", role="research")
    t_id = f"task-{held.state.seq}"
    held("run.ended", "run-2", outcome="ok", dollars=0.05)
    assert held.state["lane-a"].run is None

    held("lane.asked", "lane-a", text="follow up")
    held_run = held.state["lane-a"].run
    assert held_run is not None and held.state[held_run].held is not None

    assert held("judge.answered", sent_id, question="advice", note="Be briefer next time.") == []
    writing_note = held.state.seq
    assert writing_note in held.state["lane-a"].held and writing_note not in held.state[held_run].inbox

    assert held("judge.answered", t_id, question="advice", note="Check CN057.") == []
    task_note = held.state.seq
    assert task_note in held.state[held_run].inbox and task_note not in held.state["lane-a"].held

    held("say", "ask-1", doc=said("Never delivered."))
    bad_id = f"post-{held.state.seq}"
    cant = {"kind": "publish", "error": "SlackRefused('channel_not_found')", "refused": {"post": bad_id}}
    assert held("effect.failed", "9.0", **cant) == []
    fail_seq = held.state.seq
    assert held.state["lane-a"].run == held_run and held.state["lane-a"].pending == (fail_seq,)

    released = held("budget.configured", BUDGET, ceilings={"0": 3.0, "1": 2.0, "2": 10.0}, meta=0.15, zone="UTC")
    assert any(e.kind == "run.start" and e.data["run"] == held_run for e in released)
    assert task_note in held.state[held_run].inbox
    held("inbox.read", held_run, read=len(held.state[held_run].inbox))
    next_turn = held("run.ended", held_run, outcome="ok")
    assert [(e.data["role"], e.data["events"]) for e in next_turn if e.kind == "run.start"] == [
        ("owner", [writing_note, fail_seq])
    ]
    assert held.state["lane-a"].held == () and held.state["lane-a"].pending == ()


def test_async_gemini_edit_success_failure_unsent_recovery_and_decision_card_states() -> None:
    orig, shorter = said("Long original update."), said("Short update.")
    ref1 = "https://acme.slack.com/archives/C1/p1700000000000400"

    ok = routed()
    ok("say", "ask-1", doc=orig)
    pid = f"post-{ok.state.seq}"
    ok("post.published", pid, ref=ref1)
    ok("run.ended", "run-2", outcome="ok")
    assert ok("post.rewritten", pid, doc=shorter, was=orig) == [Effect("publish", {"post": pid})]
    assert ok("post.published", pid, ref=ref1) == []
    assert ok.state[pid].doc == shorter and not ok.state[pid].open and ok.state["lane-a"].run is None

    done = routed()
    done("say", "ask-1", doc=orig, done=True)
    done_pid = f"post-{done.state.seq}"
    done("post.published", done_pid, ref=ref1)
    done("run.ended", "run-2", outcome="ok")
    assert not done.state["ask-1"].open and done.state["lane-a"].run is None
    assert done("post.rewritten", done_pid, doc=shorter, was=orig) == [Effect("publish", {"post": done_pid})]
    cant = {"kind": "publish", "error": "SlackRefused('cant_update')", "refused": {"post": done_pid}}
    assert done("effect.failed", "9.0", **cant) == []
    assert not done.state["ask-1"].open and done.state["lane-a"].run is None and done.state[done_pid].returned == ()

    for kind in ("say", "decide", "decision_reply"):
        for fail_mode in ("refused", "timed_out"):
            s = routed()
            if kind == "decide":
                s("decide", "ask-1", doc=ASKED)
            elif kind == "decision_reply":
                s("decide", "ask-1", doc=ASKED)
                dec_id = f"dec-{s.state.seq}"
                s("post.published", f"post-{s.state.seq}", ref=ref1[:-3] + "200")
                s("say", dec_id, doc=orig)
            else:
                s("say", "ask-1", doc=orig)
            p_id = f"post-{s.state.seq}"
            s("run.ended", "run-2", outcome="ok")
            if fail_mode == "refused":
                ev = {"kind": "publish", "error": "SlackRefused('invalid_blocks')", "refused": {"post": p_id}}
                woke = s("effect.failed", "9.0", **ev)
            else:
                woke = []
                while s.state[p_id].open:
                    woke = s("deadline.fired", p_id, deadline=s.state[p_id].wait.deadline)
            assert [e.kind for e in woke] == ["run.start"]
            assert s.state[p_id].ref is None and not s.state[p_id].open and s.state[p_id].returned

    for close_mode in ("answered", "closed"):
        for fail_mode in ("refused", "timed_out"):
            s = routed()
            s("decide", "ask-1", doc=ASKED)
            dec_id, card_id = f"dec-{s.state.seq}", f"post-{s.state.seq}"
            s("post.published", card_id, ref=ref1)
            s("run.ended", "run-2", outcome="ok")
            if close_mode == "answered":
                woke = s("decision.answered", dec_id, answer="Wait for Friday")
                for e in woke:
                    if e.kind == "run.start":
                        s("run.ended", e.data["run"], outcome="ok")
            else:
                s("say", "ask-1", doc=said("No longer needed."), withdraws=dec_id)
                s("post.published", f"post-{s.state.seq}", ref=ref1[:-3] + "450")
            assert not s.state[dec_id].open and s.state[card_id].open and s.state["lane-a"].run is None
            if fail_mode == "refused":
                ev = {"kind": "publish", "error": "SlackRefused('cant_update')", "refused": {"post": card_id}}
                effects = s("effect.failed", "11.0", **ev)
            else:
                effects = []
                while s.state[card_id].open:
                    effects = s("deadline.fired", card_id, deadline=s.state[card_id].wait.deadline)
            assert effects == []
            assert not s.state[card_id].open and s.state[card_id].ref == ref1 and s.state[card_id].returned == ()
            assert s.state["lane-a"].run is None and s.state["lane-a"].pending == ()


def test_late_publish_successes_duplicate_failures_and_replay_with_canvas_history(tmp_path: Path) -> None:
    ref1 = "https://acme.slack.com/archives/C1/p1700000000000500"
    ref2 = "https://acme.slack.com/archives/C1/p1700000000000501"
    orig, shorter = said("Long original update."), said("Short update.")

    story = routed()
    story("say", "ask-1", doc=orig)
    unsent_id = f"post-{story.state.seq}"
    story("run.ended", "run-2", outcome="ok")
    bad = {"kind": "publish", "error": "SlackRefused('channel_not_found')", "refused": {"post": unsent_id}}
    first = story("effect.failed", "9.0", **bad)
    assert [e.kind for e in first] == ["run.start"]
    story("run.ended", first[0].data["run"], outcome="ok")
    dup = story("effect.failed", "9.0", **bad)
    assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in dup)
    assert story.state["lane-a"].run is None and story.state["lane-a"].pending == ()
    assert story.state.defects["effect.failed:publish"] == 2
    assert story("post.published", unsent_id, ref=ref1) == []
    assert story.state[unsent_id].ref == ref1 and story.state[unsent_id].returned == ()
    late_fail = story("effect.failed", "9.1", **bad)
    assert not any(e.kind == "run.start" and e.data.get("lane") == "lane-a" for e in late_fail)
    assert (
        story.state["lane-a"].run is None
        and story.state[unsent_id].ref == ref1
        and story.state[unsent_id].returned == ()
    )
    assert story("deadline.fired", unsent_id, deadline=30.0) == []
    assert story.state["lane-a"].run is None and "post.lost" not in story.state.defects

    db_path = tmp_path / "replay.db"
    log, state = Log(db_path), State()
    head_events = [
        (0.0, "budget.configured", BUDGET, DEFAULT),
        (1.0, "owner.said", "C1/1.0", {"text": "ship it", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "lane.configured", "lane-a", {"context": "o/docs:context/store-v2"}),
        (4.0, "canvas.drawn", "lane-a", {"digest": "legacy"}),
        (5.0, "effect.failed", "4.0", {"kind": "canvas", "lane": "lane-a", "error": "OSError('gone')"}),
        (6.0, "say", "ask-2", {"doc": orig}),
        (7.0, "post.published", "post-7", {"ref": ref1}),
        (8.0, "judge.answered", "post-7", {"question": "post", "note": "Keep it brief."}),
        (9.0, "task", "ask-2", {"brief": "Verify constraint", "role": "research"}),
        (10.0, "judge.answered", "task-10", {"question": "advice", "note": "Watch CN057."}),
        (11.0, "post.rewritten", "post-7", {"doc": shorter, "was": orig}),
        (
            12.0,
            "effect.failed",
            "11.0",
            {"kind": "publish", "error": "SlackRefused('cant_update')", "refused": {"post": "post-7"}},
        ),
    ]
    for at, kind, subject, data in head_events:
        state, _ = log.append(state, at, kind, subject, data)

    tail_events = [
        (13.0, "run.ended", "run-3", {"outcome": "ok"}),
        (14.0, "decide", "ask-2", {"doc": ASKED}),
        (15.0, "post.published", "post-15", {"ref": ref2}),
        (16.0, "decide", "ask-2", {"doc": {**ASKED, "title": "Updated?"}, "replaces": "dec-15"}),
        (
            17.0,
            "effect.failed",
            "16.0",
            {"kind": "publish", "error": "SlackRefused('invalid_blocks')", "refused": {"post": "post-15"}},
        ),
    ]
    with log.db:
        log.db.executemany(
            "insert into events values(null,?,?,?,?)",
            [(at, kind, subject, json.dumps(data)) for at, kind, subject, data in tail_events],
        )
    log.db.close()

    replayed = Log(db_path).replay()
    rebuilt = Log(db_path).replay(rebuild=True)
    assert replayed == rebuilt
    assert replayed["post-7"].doc == shorter and replayed["post-7"].ref == ref1 and replayed["post-7"].returned == ()
    assert replayed["dec-15"].open and replayed["post-15"].ref == ref2 and replayed["post-15"].returned == ()
    assert replayed["lane-a"].run is not None
    assert replayed.defects == {"effect.failed:canvas": 1, "effect.failed:publish": 2}
