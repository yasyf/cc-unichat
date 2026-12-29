from __future__ import annotations

import json
from pathlib import Path

from cc_unichat import threads
from cc_unichat.intake import event_of
from cc_unichat.model import Effect, Lane
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import ASKED, SAID, Story


def said(story: Story, ts: str, thread: str | None = None, text: str = "and retry once") -> list:
    link = f"https://acme.slack.com/archives/C1/p{ts.replace('.', '')}"
    return story("owner.said", link, text=text, channel="C1", **({"thread": thread} if thread else {}))


def side_lane(story: Story, ask: str) -> str:
    return story.state[story.state[ask].front].lane


def routed() -> Story:
    story = Story()
    said(story, "1800000000.000100", text="uploads time out on big files")
    priority = {"project": "lane-uploads", "priorities": ["lane-launch"]}
    story("judge.answered", "ask-1", question="route", lane="lane-launch", channel="C1", **priority)
    return story


def test_a_reply_in_the_thread_of_his_message_joins_its_lane_with_no_model_call() -> None:
    story = routed()
    effects = said(story, "1800000000.000900", thread="1800000000.000100")
    assert "judge" not in story.kinds(effects) and "react" in story.kinds(effects)
    ask = story.state[f"ask-{story.state.seq}"]
    assert (ask.lane, ask.project, ask.priorities) == ("lane-launch", "lane-uploads", ("lane-launch",))
    assert side_lane(story, f"ask-{story.state.seq}") == "lane-launch"


def test_a_reply_under_a_lane_post_in_its_channel_joins_the_lane_with_no_model_call() -> None:
    story = routed()
    story("say", "ask-1", doc=SAID)
    post = f"post-{story.state.seq}"
    story("judge.answered", post, question="post")
    story("post.published", post, ref="https://acme.slack.com/archives/C1/p1800000000000500")
    effects = said(
        story, "1800000000.000900", thread="1800000000.000500", text="are we comparing the newer options too?"
    )
    assert "judge" not in story.kinds(effects) and "react" in story.kinds(effects)
    assert story.state[f"ask-{story.state.seq}"].lane == "lane-launch"
    assert side_lane(story, f"ask-{story.state.seq}") == "lane-launch"


def carded() -> Story:
    story = routed()
    story("decide", "ask-1", doc=ASKED)
    story("post.published", "post-3", ref="https://acme.slack.com/archives/C1/p1800000000000500")
    return story


def test_a_reply_under_a_card_that_names_an_option_answers_it_with_no_model_call() -> None:
    story = carded()
    effects = said(story, "1800000000.000900", thread="1800000000.000500", text=" B ")
    reply = story.state[f"ask-{story.state.seq}"]
    assert "judge" not in story.kinds(effects)
    assert (story.state["dec-3"].answer, reply.open, reply.about) == ("b", False, "dec-3")
    assert Effect("react", {"ref": reply.source, "emoji": "white_check_mark"}) in effects


def test_a_question_under_a_card_leaves_it_open_and_reaches_its_lane_as_an_event_about_the_card() -> None:
    story = carded()
    effects = said(story, "1800000000.000900", thread="1800000000.000500", text="what does b cost?")
    ask = f"ask-{story.state.seq}"
    assert Effect("judge", {"question": "route", "about": ask, "channel": "C1"}) in effects
    story("judge.answered", ask, question="route", answers=False, status=False, channel="C1")
    reply = story.state[ask]
    assert (reply.about, reply.lane, reply.project) == ("dec-3", "lane-launch", "lane-uploads")
    assert story.state["dec-3"].open and side_lane(story, ask) == "lane-launch"


def test_his_own_words_under_a_card_answer_it_when_the_judge_reads_them_as_an_answer() -> None:
    story = carded()
    said(story, "1800000000.000900", thread="1800000000.000500", text="b, but keep the old flag")
    story("judge.answered", "ask-5", question="route", answers=True, status=False, channel="C1")
    assert story.state["dec-3"].answer == "b, but keep the old flag"
    assert (story.state["ask-5"].open, story.state["ask-5"].lane) == (False, "lane-launch")


def test_a_lane_the_owner_named_is_opened_in_the_channel_he_wrote_in() -> None:
    story = Story()
    said(story, "1800000000.000100", text="make the EU invoice fix top priority")
    opened = {"lane-ask-1": 1}
    story(
        "judge.answered", "ask-1", question="route", lane="lane-ask-1", opens=opened, channel="C1", project="lane-main"
    )
    lane = story.state["lane-ask-1"]
    assert isinstance(lane, Lane) and (lane.rank, lane.channel) == (1, "C1")
    assert story.state["ask-1"].lane == "lane-ask-1"


def test_a_lane_is_never_opened_for_an_ask_already_routed() -> None:
    story = routed()
    story("judge.answered", "ask-1", question="route", lane="lane-ask-1", opens={"lane-ask-1": 1}, channel="C1")
    assert "lane-ask-1" not in story.state.subjects


def test_his_two_dropped_replies_under_drive_posts_reach_the_drive_with_eyes_and_no_model_call() -> None:
    owner, channel = "U0OWNER01", "C0LANE001"
    frames = [
        json.loads(line)
        for line in (Path(__file__).parent / "fixtures/dropped-drive-replies.ndjson").read_text().splitlines()
    ]
    story = Story()
    story(
        "owner.said",
        "https://acme.slack.com/archives/D0OWNER01/p1700015000000100",
        text="Run the store-v2 tooling research pass now",
        channel="D0OWNER01",
    )
    story("judge.answered", "ask-1", question="route", lane="store-v2", channel=channel)
    for root in sorted({frame["thread_ts"] for frame in frames}):
        story("say", "ask-1", doc=SAID)
        post = f"post-{story.state.seq}"
        story("judge.answered", post, question="post")
        story(
            "post.published",
            post,
            ref=f"https://acme.slack.com/archives/{channel}/p{root.replace('.', '')}",
        )
    for frame in frames:
        kind, subject, data = event_of(frame, owner)
        effects = story(kind, subject, **data)
        assert "judge" not in story.kinds(effects)
        assert Effect("react", {"ref": frame["link"], "emoji": "eyes"}) in effects
        assert story.state[f"ask-{story.state.seq}"].lane == "store-v2"
        assert side_lane(story, f"ask-{story.state.seq}") == "store-v2"


def curated_child() -> tuple[Story, str]:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    said(story, "1800000000.000100", text="drive the migration")
    story(
        "judge.answered",
        "ask-2",
        question="route",
        lane="lane-root",
        channel="C1",
        project="lane-mig",
        priorities=["lane-root"],
    )
    story("lane.asked", "lane-child", text="own storage", parent="ask-2")
    return story, f"ask-{story.state.seq}"


def test_reply_under_child_coordinator_post_reaches_child_lane_with_no_model_call() -> None:
    story, child_ask = curated_child()
    story("say", child_ask, doc=SAID)
    post = f"post-{story.state.seq}"
    story("judge.answered", post, question="post")
    story("post.published", post, ref="https://acme.slack.com/archives/C1/p1800000000000500")
    effects = said(story, "1800000000.000900", thread="1800000000.000500", text="check WAL latency too")
    assert "judge" not in story.kinds(effects) and "react" in story.kinds(effects)
    assert story.state[f"ask-{story.state.seq}"].lane == "lane-child"
    assert side_lane(story, f"ask-{story.state.seq}") == "lane-child"
    assert story.state.seq not in story.state["lane-root"].pending


def test_reply_under_post_about_child_task_reaches_child_lane_not_root() -> None:
    story, child_ask = curated_child()
    story("task", child_ask, brief="benchmark wal writes", role="research")
    task = f"task-{story.state.seq}"
    story("say", task, doc=SAID)
    post = f"post-{story.state.seq}"
    story("judge.answered", post, question="post")
    story("post.published", post, ref="https://acme.slack.com/archives/C1/p1800000000000500")
    assert threads.bound(story.state, "C1", "1800000000.000500") == ("lane-child", story.state[child_ask], None)
    effects = said(story, "1800000000.000900", thread="1800000000.000500", text="include fsync numbers")
    assert "judge" not in story.kinds(effects) and "react" in story.kinds(effects)
    assert story.state[f"ask-{story.state.seq}"].lane == "lane-child"
    assert side_lane(story, f"ask-{story.state.seq}") == "lane-child"
    assert story.state.seq not in story.state["lane-root"].pending


def test_reply_under_post_about_subject_with_no_owning_ask_reaches_subjects_lane() -> None:
    story, _ = curated_child()
    story("lane.configured", "lane-child", context="o/r:ctx/proj")
    rec = {
        "id": "proj/RL001",
        "project": "proj",
        "kind": "ruling",
        "path": "ctx/proj/rulings/RL001.md",
        "title": "Use WAL",
        "status": "open",
        "lane": "lane-child",
    }
    story("context.indexed", "o/r", commit="c1", base="ctx/proj", project="proj", lane="lane-child", records=[rec])
    story("say", "proj/RL001", doc=SAID)
    post = f"post-{story.state.seq}"
    story("judge.answered", post, question="post")
    story("post.published", post, ref="https://acme.slack.com/archives/C1/p1800000000000500")
    assert threads.bound(story.state, "C1", "1800000000.000500") == ("lane-child", None, None)
    effects = said(story, "1800000000.000900", thread="1800000000.000500", text="what about checkpoints?")
    assert "judge" not in story.kinds(effects) and "react" in story.kinds(effects)
    assert story.state[f"ask-{story.state.seq}"].lane == "lane-child"
    assert side_lane(story, f"ask-{story.state.seq}") == "lane-child"
    assert story.state.seq not in story.state["lane-root"].pending


def test_his_two_dropped_replies_under_child_coordinator_posts_reach_child_with_eyes_and_no_model_call() -> None:
    owner, channel = "U0OWNER01", "C0LANE001"
    frames = [
        json.loads(line)
        for line in (Path(__file__).parent / "fixtures/dropped-drive-replies.ndjson").read_text().splitlines()
    ]
    story = Story()
    story(
        "owner.said",
        "https://acme.slack.com/archives/D0OWNER01/p1700015000000100",
        text="Run the store-v2 tooling research pass now",
        channel="D0OWNER01",
    )
    story("judge.answered", "ask-1", question="route", lane="store-v2", channel=channel)
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.asked", "store-v2-caching", text="Evaluate caching strategies", parent="ask-1")
    child_ask = f"ask-{story.state.seq}"
    story("task", child_ask, brief="Survey caching strategies beyond LRU", role="research")
    child_task = f"task-{story.state.seq}"
    roots = sorted({frame["thread_ts"] for frame in frames})
    for subject, root in zip((child_ask, child_task), roots, strict=True):
        story("say", subject, doc=SAID)
        post = f"post-{story.state.seq}"
        story("judge.answered", post, question="post")
        story(
            "post.published",
            post,
            ref=f"https://acme.slack.com/archives/{channel}/p{root.replace('.', '')}",
        )
    for frame in frames:
        kind, subject, data = event_of(frame, owner)
        effects = story(kind, subject, **data)
        assert "judge" not in story.kinds(effects)
        assert Effect("react", {"ref": frame["link"], "emoji": "eyes"}) in effects
        assert story.state[f"ask-{story.state.seq}"].lane == "store-v2-caching"
        assert side_lane(story, f"ask-{story.state.seq}") == "store-v2-caching"
        assert story.state.seq not in story.state["store-v2"].pending


def test_his_reply_under_another_sessions_card_is_left_to_that_session() -> None:
    frame = json.loads((Path(__file__).parent / "fixtures/foreign-thread-reply.ndjson").read_text())
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    kind, subject, data = event_of(frame, "U0OWNER01")
    effects = story(kind, subject, **data)
    assert f"ask-{story.state.seq}" not in story.state.subjects
    assert Effect("react", {"ref": frame["link"], "emoji": "eyes"}) not in effects


def test_early_thread_reply_preserves_order_on_busy_and_stopped_lanes() -> None:
    # Busy non-resident lane: root + early reply share one side run in order, and reopen in order if unanswered.
    story = routed()
    said(story, "1800000000.000200", text="second topic")
    root = f"ask-{story.state.seq}"
    e_reply = said(story, "1800000000.000250", thread="1800000000.000200", text="early detail")
    reply = f"ask-{story.state.seq}"
    assert "judge" not in story.kinds(e_reply) and story.state[reply].about == root
    placed = story("judge.answered", root, question="route", lane="lane-launch", channel="C1")
    starts = [e for e in placed if e.kind == "run.start"]
    assert len(starts) == 1 and starts[0].data["role"] == "side"
    want = [int(root.split("-")[1]), int(reply.split("-")[1])]
    assert starts[0].data["events"] == want and story.state[reply].about is None
    assert story.state[story.state["lane-launch"].run].inbox[-2:] == tuple(want)
    story("run.ended", starts[0].data["run"], outcome="ok")
    assert story.state["lane-launch"].pending[-2:] == tuple(want) and story.state[reply].front is None

    # Stopped lane: fallback carries both root and early reply in order to surviving lane.
    stopped = routed()
    stopped("lane.stopped", "lane-launch", why="done")
    said(stopped, "1800000000.000300", text="after stop")
    s_root = f"ask-{stopped.state.seq}"
    said(stopped, "1800000000.000350", thread="1800000000.000300", text="early after stop")
    s_reply = f"ask-{stopped.state.seq}"
    fb = stopped("judge.answered", s_root, question="route", lane="lane-launch", channel="C1")
    fb_starts = [e for e in fb if e.kind == "run.start"]
    assert len(fb_starts) == 1 and fb_starts[0].data["lane"] == "lane-main"
    assert fb_starts[0].data["events"] == [int(s_root.split("-")[1]), int(s_reply.split("-")[1])]
    assert (stopped.state[s_root].lane, stopped.state[s_reply].lane) == ("lane-main", "lane-main")
