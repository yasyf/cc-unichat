from __future__ import annotations

import asyncio
import json
import os
import re
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, cli, clock, doc, intake, log, marks, pages, picture, prcard, reduce, slack
from cc_unichat.daemon import Daemon, Drives
from cc_unichat.doc import Doc
from cc_unichat.effects import EXECUTORS, Refused
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Lane, Post, State, Task, Undo
from cc_unichat.slack import Drawn, Slack, SlackError, SlackRefused, View, layout, rebind
from tests.cases import CASES, DECISION, GOLDEN, MERGE, QUESTION, rendered
from tests.changes import ONE, QUEUE
from tests.test_reduce import Story, routed

ROOT = "https://acme.slack.com/archives/C1/p1700000000000000"
OTHER = json.dumps({"id": DECISION, "label": "Other", "q": QUESTION["title"], "o": ["Ship today", "Wait for Friday"]})
BARE_URL = re.compile(r"(?<![<|(])https?://")


class Fake:
    def __init__(self, *failures: str) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.cards: list[dict[str, Any]] = []
        self.failures = list(failures)

    async def __call__(self, *args: str) -> dict[str, Any]:
        self.calls.append(args)
        if self.failures:
            raise SlackError(self.failures.pop(0))
        match args:
            case ("card", "render", "--card", path):
                self.cards.append(json.loads(Path(path).read_text()))
                return {"blocks": rendered("pr-card")}
            case ("send", *_):
                return {"permalink": f"https://acme.slack.com/archives/C1/p1700000000{len(self.calls):06d}"}
            case ("reply", *_):
                found = reduce.PERMALINK.search(flag(args, "--url"))
                assert found is not None
                ch, ts = found[1], f"{found[3]}.{found[4]}" if found[3] else f"{found[2][:-6]}.{found[2][-6:]}"
                url = f"https://acme.slack.com/archives/{ch}/p1700000000{len(self.calls):06d}"
                return {"permalink": f"{url}?thread_ts={ts}&cid={ch}"}
        return {}

    def sent(self, verb: str) -> list[tuple[str, ...]]:
        return [call for call in self.calls if call[0] == verb]


def flag(call: tuple[str, ...], name: str) -> str:
    return call[call.index(name) + 1]


def texts(blocks: list[dict[str, Any]]) -> str:
    return json.dumps(blocks, ensure_ascii=False)


def buttons(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    found = [b.get("accessory", {}) for b in blocks] + [e for b in blocks for e in b.get("elements", ())]
    return [e for e in found if e.get("type") == "button"]


def actions(blocks: list[dict[str, Any]]) -> list[tuple[str, str]]:
    return [(e["action_id"], e.get("value", "")) for e in buttons(blocks) if "action_id" in e]


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> Fake:
    fake = Fake()
    monkeypatch.setattr(slack, "cc_slack", fake)
    return fake


def checked(story: Any, said: list[Effect]) -> list[Effect]:
    return said


async def run(story: Any, effect: Effect) -> Any:
    executor = slack.published if effect.kind == "publish" else slack.reacted
    kind, subject, data = await executor("x", effect, story.state)
    return story(kind, subject, **data)


def asked() -> Any:
    story = routed()
    story("decide", "ask-1", doc=QUESTION)
    return story


def published_effect(story: Any) -> Effect:
    return next(e for e in reversed(story.effects) if e.kind == "publish")


@pytest.mark.parametrize("name", sorted(CASES))
def test_each_block_kind_and_card_draws_as_its_golden(name: str) -> None:
    assert CASES[name]() == json.loads((GOLDEN / f"{name}.json").read_text())


def test_a_decision_card_lists_each_option_once_beside_its_own_button_and_offers_other() -> None:
    blocks = CASES["options-rich"]()["blocks"]
    assert actions(blocks) == [
        (f"ccu:{DECISION}:0", "Ship today"),
        (f"ccu:{DECISION}:1", "Wait for Friday"),
        (f"ccu:other:{DECISION}", OTHER),
    ]
    assert [b["type"] for b in blocks].count("table") == 1


def test_options_without_detail_draw_as_one_actions_row_and_rows_never_repeat_a_buttons_label() -> None:
    bare = {
        "title": "Which ellipsis should truncate use?",
        "blocks": [
            {
                "kind": "options",
                "options": [{"label": "Keep single …"}, {"label": "Use ASCII ..."}, {"label": "Drop ellipsis"}],
            }
        ],
    }
    drawn = layout(Doc.of(bare), View(DECISION)).blocks
    assert [b["type"] for b in drawn] == ["header", "actions"]
    assert [e["text"]["text"] for e in drawn[1]["elements"]] == [
        "Keep single …",
        "Use ASCII ...",
        "Drop ellipsis",
        "Other",
    ]
    assert actions(drawn)[:3] == [
        (f"ccu:{DECISION}:0", "Keep single …"),
        (f"ccu:{DECISION}:1", "Use ASCII ..."),
        (f"ccu:{DECISION}:2", "Drop ellipsis"),
    ]

    detailed = {
        "title": "Which ellipsis should truncate use?",
        "blocks": [
            {
                "kind": "options",
                "options": [
                    {"label": "Keep single …", "detail": "No change; truncate stays as merged."},
                    {"label": "Use ASCII ...", "detail": "Three ASCII periods instead of ….", "cost": "2 extra chars"},
                    {"label": "Drop ellipsis"},
                ],
                "recommended": "Keep single …",
            }
        ],
    }
    drawn = layout(Doc.of(detailed), View(DECISION)).blocks
    assert [b["type"] for b in drawn] == ["header", "section", "section", "actions"]
    assert drawn[1]["text"]["text"] == "*Keep single …*\nNo change; truncate stays as merged."
    assert drawn[1]["accessory"]["text"]["text"] == "Keep single …"
    assert drawn[1]["text"]["text"] != drawn[1]["accessory"]["text"]["text"]
    assert drawn[2]["text"]["text"] == "*Use ASCII ...*\nThree ASCII periods instead of ….\n_Costs:_ 2 extra chars"
    assert drawn[2]["accessory"]["text"]["text"] == "Use ASCII ..."
    assert drawn[2]["text"]["text"] != drawn[2]["accessory"]["text"]["text"]
    assert [e["text"]["text"] for e in drawn[3]["elements"]] == ["Drop ellipsis", "Other"]
    assert actions(drawn)[:3] == [
        (f"ccu:{DECISION}:0", "Keep single …"),
        (f"ccu:{DECISION}:1", "Use ASCII ..."),
        (f"ccu:{DECISION}:2", "Drop ellipsis"),
    ]


def test_every_control_on_a_drawn_card_maps_to_an_input_event() -> None:
    for name in ("options-rich", "options-yes-no", "pr-card", "stack-card", "decision-answered"):
        for action, value in actions(CASES[name]()["blocks"]):
            match intake.heard(action, value):
                case None:
                    assert action.startswith(("ccu:open:", "ccu:other:"))
                case ("decision.answered", decision, {"answer": answer}):
                    assert (decision, answer) == (DECISION, json.loads(value)["label"] if value[:1] == "{" else value)
                case ("decision.explain", decision, {}):
                    assert decision == DECISION
                case heard:
                    assert heard == ("decision.undone", DECISION, {})
    other = next(json.loads(v) for a, v in actions(CASES["pr-card"]()["blocks"]) if a.startswith("ccu:other:"))
    wrote = json.dumps(other | {"label": "B in A's style"})
    assert intake.heard(f"ccu:wrote:{DECISION}", wrote) == (
        "decision.answered",
        DECISION,
        {"answer": "B in A's style", "head": other["head"]},
    )
    with pytest.raises(ValueError):
        intake.heard("cc-slack-card:wait:0:dec-7", "Merge")


def test_the_pr_card_keeps_cc_slacks_layout_with_the_daemons_controls_and_no_clock() -> None:
    blocks = rebind(rendered("pr-card"), DECISION, "1" * 40, "", {})
    assert not [action for action, _ in actions(blocks) if action.startswith("cc-slack-card:")]
    assert "card-tag" not in [b.get("block_id") for b in blocks]
    assert [b["type"] for b in blocks][-1] == "actions"
    with pytest.raises(SlackError):
        unknown = [{"type": "actions", "elements": [{"type": "button", "action_id": "cc-slack-card:new:x"}]}]
        rebind(unknown, DECISION, "1" * 40, "", {})


def test_a_pr_card_shows_no_shas_or_filler_sections() -> None:
    drawn = texts(CASES["pr-card"]()["blocks"])
    assert "4f9e2a1c" not in drawn
    assert not re.search(r"(?i)waits on|where it stands", drawn)


async def test_a_post_that_names_an_open_decision_links_to_active_root_and_promotes_only_legacy_cards(
    fake: Fake,
) -> None:
    story = asked()
    await run(story, published_effect(story))
    root_card = story.state["post-3"]
    said = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "One question waits: {dec-3|ship day}."}]})
    effects = checked(story, said)
    assert await run(story, effects[0]) == []
    root = story.state[effects[0].data["post"]]
    sent = fake.sent("send")[-1]
    assert f"[ship day]({root_card.ref})" in flag(sent, "--blocks")
    assert not BARE_URL.search(flag(sent, "--blocks"))
    assert f"{root.id}.dec-3" not in story.state.subjects
    assert not story.state["post-3"].folded
    assert slack.resolved("dec-3", story.state) == root_card.ref
    assert story("post.published", root.id, ref=root.ref, drawn=root.drawn) == []

    # Legacy broadcast card in a thread is NOT a root: referencing it promotes to ONE channel-root post.
    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    legacy = Story()
    legacy("owner.said", thread, text="ship it", channel="C1")
    legacy("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    legacy("decide", "ask-1", doc=QUESTION)
    legacy.state = legacy.state.put(replace(legacy.state["post-3"], to=thread, broadcast=True))
    await run(legacy, published_effect(legacy))
    old_card = legacy.state["post-3"]
    assert "thread_ts=" in (old_card.ref or "")
    ref_effs = legacy("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Needs call: {dec-3|ship day}."}]})
    ref_post_id = next(e.data["post"] for e in ref_effs if e.kind == "publish")
    promoted = await run(legacy, next(e for e in ref_effs if e.kind == "publish"))
    assert [e.data["post"] for e in promoted if e.kind == "publish"] == [f"{ref_post_id}.dec-3"]
    assert not legacy.state["post-3"].folded
    sends_before = len(fake.sent("send"))
    await drain_publishes(legacy, promoted)
    assert len(fake.sent("send")) == sends_before + 1
    new_send = fake.sent("send")[-1]
    assert new_send[:3] == ("send", "--channel", "C1")
    assert not any(f in new_send for f in ("reply", "--url", "--broadcast"))
    assert ("ccu:dec-3:1", "Wait for Friday") in actions(json.loads(flag(new_send, "--blocks")))
    new_card = legacy.state[f"{ref_post_id}.dec-3"]
    assert new_card.to is None and new_card.broadcast is False and "thread_ts=" not in (new_card.ref or "")
    assert legacy.state["post-3"].folded is True and legacy.state["post-3"].cover == new_card.id
    assert slack.resolved("dec-3", legacy.state) == new_card.ref
    ref_edits = [call for call in fake.sent("edit") if flag(call, "--url") == legacy.state[ref_post_id].ref]
    assert f"[ship day]({new_card.ref})" in flag(ref_edits[-1], "--blocks")


async def test_an_answer_redraws_every_card_of_the_decision_collapsed_with_undo_and_undo_brings_buttons_back(
    fake: Fake,
) -> None:
    story = asked()
    await run(story, published_effect(story))
    effects = story("decision.answered", "dec-3", answer="Wait for Friday")
    await run(story, effects[0])
    edited = json.loads(flag(fake.sent("edit")[-1], "--blocks"))
    assert actions(edited) == [("ccu:dec-3:undo", "Undo")]
    assert "✅ *Wait for Friday*" in texts(edited)
    effects = story("decision.undone", "dec-3")
    await run(story, effects[0])
    assert ("ccu:dec-3:0", "Ship today") in actions(json.loads(flag(fake.sent("edit")[-1], "--blocks")))


async def test_a_publish_rerun_after_a_restart_never_posts_twice(fake: Fake) -> None:
    story = asked()
    effect = published_effect(story)
    first = await slack.published("x", effect, story.state)
    retried = story("deadline.fired", "post-3", deadline=story.state["post-3"].wait.deadline)
    await slack.published("y", retried[0], story.state)
    assert [flag(call, "--request-key") for call in fake.sent("send")] == ["0-post-3", "0-post-3"]
    story(*first[:2], **first[2])
    await run(story, effect)
    assert len(fake.sent("send")) == 2
    assert fake.sent("edit") == []


async def test_a_forced_publish_edits_a_post_even_when_its_drawing_is_unchanged(fake: Fake) -> None:
    story = asked()
    effect = published_effect(story)
    await run(story, effect)
    await run(story, Effect("publish", {**effect.data, "force": True}))
    assert len(fake.sent("edit")) == 1


async def test_a_restart_redraws_no_post(fake: Fake) -> None:
    story = asked()
    await run(story, published_effect(story))
    assert [e for e in story("daemon.started", "daemon") if e.kind == "publish"] == []
    assert fake.sent("edit") == []


async def test_a_post_goes_to_its_thread_its_person_or_its_lane_channel(fake: Fake) -> None:
    for to, verb, where in ((ROOT, "reply", ROOT), ("U2", "send", "U2"), (None, "send", "C1")):
        story = routed()
        said = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "hi"}]}, **({"to": to} if to else {}))
        effects = checked(story, said)
        await run(story, effects[0])
        call = fake.calls[-1]
        assert call[0] == verb and where in call and "--request-key" in call
        assert flag(call, "--sender") == "claude · Ship it"
    story = Story()
    story("owner.said", ROOT, text="check status", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-main", channel="C1")
    effects = checked(story, story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "all green"}]}))
    await run(story, effects[0])
    assert flag(fake.calls[-1], "--sender") == "claude · Your asks"


async def test_a_post_to_an_ask_decision_or_post_lands_where_that_subjects_thread_is(fake: Fake) -> None:
    story = asked()
    await run(story, published_effect(story))
    card = story.state["post-3"].ref
    for to, verb, where in (("dec-3", "reply", card), ("post-3", "reply", card), ("ask-1", "send", "C1")):
        effects = checked(story, story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "hi"}]}, to=to))
        await run(story, effects[0])
        assert fake.calls[-1][0] == verb and where in fake.calls[-1]
    assert story.state.defects == {}


async def test_an_answer_to_his_slack_message_replies_in_its_thread(fake: Fake) -> None:
    story = routed()
    story("owner.said", ROOT, text="whats the status", channel="C1")
    story("judge.answered", "ask-3", question="route", lane="lane-a", channel="C1")
    effects = checked(story, story("say", "ask-3", doc={"blocks": [{"kind": "text", "text": "in review"}]}, done=True))
    await run(story, next(e for e in effects if e.kind == "publish"))
    call = fake.calls[-1]
    assert call[0] == "reply" and flag(call, "--url") == ROOT


def test_no_retract_executor_or_delete_transport_verb_exists() -> None:
    assert "retract" not in EXECUTORS and "delete" not in slack.TRANSPORT_VERBS
    assert "canvas" not in EXECUTORS and "canvas" not in slack.TRANSPORT_VERBS
    assert not hasattr(slack, "canvas") and not hasattr(slack, "canvas_draw") and not hasattr(slack, "canvassed")


async def test_a_reaction_goes_to_the_message_it_marks(fake: Fake) -> None:
    story = routed()
    await run(story, Effect("react", {"ref": ROOT, "emoji": "eyes"}))
    await run(story, Effect("react", {"ref": ROOT, "emoji": "eyes", "remove": True}))
    assert fake.calls == [
        ("react", "--url", ROOT, "--name", "eyes"),
        ("react", "--url", ROOT, "--name", "eyes", "--remove"),
    ]


async def test_a_loader_line_is_set_and_cleared_in_his_messages_thread(fake: Fake) -> None:
    for text in ("Reading where it stands", ""):
        shown = await marks.status("x", Effect("status", {"ref": ROOT, "text": text}), State())
        assert shown == ("status.shown", ROOT, {"text": text})
    assert fake.calls == [("status", "--url", ROOT, "--status", t) for t in ("Reading where it stands", "")]


def test_a_reference_resolves_to_slack_for_open_and_answered_cards_and_to_words_before_publish() -> None:
    story = asked()
    doc = Doc.of({"blocks": [{"kind": "text", "text": "{dec-3|ship day} {post-3|the card} {ask-1|the ask}"}]})
    assert slack.links(doc, story.state) == {}
    before = texts(layout(doc, View(links=slack.links(doc, story.state))).blocks)
    assert "ship day" in before and "https://" not in before
    story("post.published", "post-3", ref=ROOT, drawn="d")
    assert slack.links(doc, story.state) == {"dec-3": ROOT, "post-3": ROOT}
    opened = texts(layout(doc, View(links=slack.links(doc, story.state))).blocks)
    assert f"[ship day]({ROOT})" in opened and f"[the card]({ROOT})" in opened and "the ask" in opened
    deadline = story.state["dec-3"].wait.deadline
    story.at = deadline
    story("deadline.fired", "dec-3", deadline=deadline)
    assert slack.links(doc, story.state) == {"dec-3": ROOT, "post-3": ROOT}
    said = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Summary: {dec-3|ship day}."}]})
    summary_id = said[0].data["post"]
    story("post.published", summary_id, ref=f"{ROOT[:-1]}5")
    assert slack.links(doc, story.state) == {"dec-3": ROOT, "post-3": ROOT}
    story("decision.answered", "dec-3", answer="Ship today")
    assert slack.links(doc, story.state) == {"dec-3": ROOT, "post-3": ROOT}
    drawn = layout(doc, View(links=slack.links(doc, story.state)))
    assert f"[ship day]({ROOT})" in texts(drawn.blocks) and "the ask" in texts(drawn.blocks)

    # Legacy threaded card keeps its link while root promotion is pending, then switches on delivery.
    legacy = asked()
    old_thread = f"{ROOT[:-1]}2?thread_ts=1700000000.000000&cid=C1"
    legacy.state = legacy.state.put(replace(legacy.state["post-3"], to=ROOT, broadcast=False))
    legacy("post.published", "post-3", ref=old_thread, drawn="d")
    due = legacy.state["dec-3"].wait.deadline
    legacy.at = due
    legacy("deadline.fired", "dec-3", deadline=due)
    assert slack.links(doc, legacy.state) == {"dec-3": old_thread, "post-3": old_thread}
    newer = f"{ROOT[:-1]}9"
    legacy("post.published", "post-5.dec-3", ref=newer, drawn="d2")
    assert slack.links(doc, legacy.state) == {"dec-3": newer, "post-3": old_thread}
    assert f"[ship day]({newer})" in texts(layout(doc, View(links=slack.links(doc, legacy.state))).blocks)


def test_a_tap_is_recorded_against_its_decision_with_no_card_or_session_alive() -> None:
    story = asked()
    kind, subject, data = intake.heard("ccu:dec-3:1", "Wait for Friday")
    story(kind, subject, **data)
    assert story.state["dec-3"].answer == "Wait for Friday"


async def test_a_post_in_a_cards_own_thread_does_not_draw_the_card_under_itself(fake: Fake) -> None:
    story = asked()
    await run(story, published_effect(story))
    card = story.state["post-3"].ref
    doc = {"blocks": [{"kind": "text", "text": "Ask me about {dec-3|this} here."}]}
    effects = checked(story, story("say", "ask-1", doc=doc, to=card))
    assert await run(story, effects[0]) == []
    assert [p.id for p in story.state.of(Post) if p.about == "dec-3"] == ["post-3"]


def test_a_pr_card_title_fits_cc_slacks_limit_without_cutting_a_word() -> None:
    words = "claim every host in one call " * 8
    title = prcard.titled(words)
    assert len(title) <= prcard.TITLE_CHARS and title.endswith("…") and words.startswith(f"{title[:-1]} ")
    assert prcard.titled("  claim  hosts ") == "claim hosts"


def test_a_pr_card_keeps_indented_fenced_code_in_show_me() -> None:
    block = "```yaml\nproviders:\n  boat:\n    ttl: 8h\n    sha: 4f9e2a1c\n```"
    body = f"## Show me\nConfig for the boat provider (see 4f9e2a1c).\n\n{block}\n\nReady. Tracked in cci #42."
    drawn = prcard.row({"url": "https://github.com/acme/queue/pull/1", "title": "boat ttl", "body": body})
    assert drawn["show_me"] == f"Config for the boat provider.\n\n{block}\n\nReady."


def test_a_resurfaced_pr_card_says_it_still_waits_until_he_answers() -> None:
    raw = {
        "blocks": [
            {"kind": "change", "change": "change-1"},
            MERGE,
            {"kind": "status", "state": "waiting", "text": "Still waiting on you"},
        ]
    }
    shown = {"changes": {"change-1": ONE}, "cards": {"change-1": rendered("pr-card")}}
    assert "Still waiting on you" in texts(layout(Doc.of(raw), View(DECISION, **shown)).blocks)
    assert "Still waiting on you" not in texts(layout(Doc.of(raw), View(DECISION, answer="Merge", **shown)).blocks)


@pytest.mark.parametrize(("said", "refused"), [("slack: channel_not_found", True), ("slack: ratelimited", False)])
async def test_slack_refusing_a_post_is_terminal_and_anything_else_may_be_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, said: str, refused: bool
) -> None:
    bin = tmp_path / "cc-slack"
    bin.write_text(f"#!/bin/sh\necho '{said}' >&2\nexit 1\n")
    bin.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    with pytest.raises(SlackError) as raised:
        await slack.cc_slack("send", "--channel", "C1")
    assert (isinstance(raised.value, Refused), str(raised.value)) == (refused, said)


async def test_a_pr_cards_waits_action_ids_and_request_key_satisfy_cc_slacks_pattern_and_taps_answer_it(
    fake: Fake,
) -> None:
    pattern = re.compile(r"^[A-Za-z0-9._:-]{1,64}$")
    channel = Slack(fake, GOLDEN)
    long_repo = "very-long-organization-name/extremely-long-repository-name-here"
    for pr in ("yasyf/ccu-rehearsal#2", "yasyf/my_repo:v2#99", f"{long_repo}#12345"):
        story = routed()
        story.at = 1_796_340_363.336
        story("task", "ask-1", brief="open the pr")
        story("change.reported", pr, run="run-3", head=ONE["head"])
        story(
            "change.read",
            pr,
            asked=ONE["head"],
            head=ONE["head"],
            title=ONE["title"],
            body="",
            state="open",
            base="main",
            branch="fix",
            files=["a.py"],
            comments=[],
            checks={},
        )
        story("change.graded", pr, head=ONE["head"], read=ONE["head"], verdict="pending")
        decision_id = f"{pr}@{ONE['head'][:7]}"
        post = next(p for p in story.state.of(Post) if p.about == decision_id)
        await channel.publish(post, story.state)
        assert pattern.match(fake.cards[-1]["waits"])
        sent = fake.sent("send")[-1]
        assert pattern.match(flag(sent, "--request-key"))
        drawn_actions = actions(json.loads(flag(sent, "--blocks")))
        assert drawn_actions
        for action_id, value in drawn_actions:
            assert pattern.match(action_id)
            match intake.heard(action_id, value):
                case None:
                    assert action_id.startswith(("ccu:open:", "ccu:other:"))
                case ("decision.answered", subject, {"answer": answer, "head": head}):
                    assert (subject, head) == (decision_id, ONE["head"])
                    assert answer in ("Merge", "Hold")
                case ("decision.explain", subject, {}):
                    assert subject == decision_id
                case unexpected:
                    raise AssertionError(unexpected)
        merge = next((a, v) for a, v in drawn_actions if a.endswith(":0"))
        kind, subject, data = intake.heard(*merge)
        story(kind, subject, **data)
        assert story.state[decision_id].answer == "Merge"
        other = next(json.loads(v) for a, v in drawn_actions if a.startswith("ccu:other:"))
        assert intake.heard(f"ccu:wrote:{decision_id}", json.dumps(other | {"label": "Ship tomorrow"})) == (
            "decision.answered",
            decision_id,
            {"answer": "Ship tomorrow", "head": ONE["head"]},
        )
        undo_button = slack.undo(decision_id)["elements"][0]
        assert pattern.match(undo_button["action_id"])
        assert intake.heard(undo_button["action_id"], undo_button["value"]) == ("decision.undone", decision_id, {})


def test_an_answered_pr_card_draws_what_the_tap_did_without_a_stale_label_line() -> None:
    raw = {"blocks": [{"kind": "change", "change": "change-1"}, MERGE]}
    cases = (
        ("Merge", "Approved"),
        ("Hold", "Held"),
        ("Merge past the queue", "Approved past the queue"),
        ("Keep it in the queue", "Kept in the queue"),
        ("Ship after lunch", "Ship after lunch"),
    )
    for answer, expected in cases:
        drawn = layout(Doc.of(raw), View(DECISION, answer=answer, changes={"change-1": ONE}))
        assert f"· {expected}" in texts(drawn.blocks)
        assert "Merged" not in texts(drawn.blocks)
        assert not [b for b in drawn.blocks if b["type"] == "context"]
        assert actions(drawn.blocks) == [(f"ccu:{DECISION}:undo", "Undo")]
    for state_name, label in (("MERGED", "🟣 Merged"), ("CLOSED", "⚪ Closed without merging")):
        landed = ONE | {"prs": [{**ONE["prs"][0], "state": state_name}]}
        shown = layout(Doc.of(raw), View(DECISION, answer="Merge", changes={"change-1": landed}))
        assert f"· {label}" in texts(shown.blocks)
        assert not [b for b in shown.blocks if b["type"] == "context"]
        assert actions(shown.blocks) == []


def test_no_drawn_card_has_a_button_with_an_empty_value_and_explain_still_resolves_its_decision() -> None:
    for name in ("pr-card", "stack-card", "options-rich", "options-yes-no", "decision-answered", "pr-card.answered"):
        drawn = buttons(CASES[name]()["blocks"])
        assert drawn
        assert all("value" not in button or button["value"] for button in drawn)
    for decision_id in (DECISION, "yasyf/ccu-rehearsal#5@33fc94e", f"{'a' * 60}#5@33fc94e"):
        drawn = buttons(rebind(rendered("pr-card"), decision_id, ONE["head"], "", {}))
        assert all("value" not in button or button["value"] for button in drawn)
        explain = next(b for b in drawn if b["action_id"].startswith("ccu:explain:"))
        assert explain["value"]
        assert intake.heard(explain["action_id"], explain["value"]) == ("decision.explain", decision_id, {})


@pytest.mark.anyio
async def test_channel_created_calls_transport_channel_create_private_with_owner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "config.toml").write_text('owner = "UOWNER"\n')
    monkeypatch.setattr(slack, "HOME", tmp_path)
    seen: list[tuple[str, ...]] = []

    async def fake_spawned(*argv: str, stdin: str | None = None) -> tuple[int, str]:
        seen.append(argv)
        return 0, json.dumps({"channel": "C98765432", "name": "ccu-store-v2"})

    monkeypatch.setattr(slack.changes, "spawned", fake_spawned)
    outcome = await slack.channel_created("1.0", Effect("channel.create", {"lane": "store-v2"}), State())
    assert outcome == ("lane.configured", "store-v2", {"channel": "C98765432"})
    assert seen == [
        ("cc-slack", "transport", "channel-create", "--name", "ccu-store-v2", "--private", "--user", "UOWNER")
    ]


def test_a_table_with_a_blank_column_header_draws_with_no_empty_text_element() -> None:
    doc = Doc.of({"blocks": [{"kind": "table", "columns": ["", "A"], "rows": [["", "1"]]}]})
    lead, drawn = layout(doc, View()).blocks
    assert lead == slack.context("ℹ️")
    headers = [cell["elements"][0]["elements"][0]["text"] for cell in drawn["rows"][0]]
    assert headers == ["—", "A"]
    assert all(
        el["text"]
        for row in drawn["rows"]
        for cell in row
        for el in (cell["elements"][0]["elements"] if cell["type"] == "rich_text" else [cell])
    )
    spaced = Doc.of({"blocks": [{"kind": "table", "columns": ["   ", "A"], "rows": [[" ", "1"]]}]})
    lead_spaced, drawn_spaced = layout(spaced, View()).blocks
    assert lead_spaced == slack.context("ℹ️")
    assert [cell["elements"][0]["elements"][0]["text"] for cell in drawn_spaced["rows"][0]] == ["—", "A"]


def test_recommended_reason_renders_on_decision_and_pr_approval_cards() -> None:
    detailed = {
        "title": "Ship today?",
        "blocks": [
            {
                "kind": "options",
                "options": [
                    {"label": "Ship today", "detail": "Hotfix release."},
                    {"label": "Wait for Friday", "detail": "Rides the regular release."},
                ],
                "recommended": "Wait for Friday",
                "reason": "Avoids skipping the RC",
            }
        ],
    }
    drawn = layout(Doc.of(detailed), View(DECISION)).blocks
    expected = "*Wait for Friday*\nRides the regular release.\n_Recommended:_ Avoids skipping the RC"
    assert drawn[2]["text"]["text"] == expected
    assert drawn[2]["accessory"]["text"]["text"] == "Wait for Friday"

    bare = {
        "title": "Ship today?",
        "blocks": [
            {
                "kind": "options",
                "options": [{"label": "Yes"}, {"label": "No"}],
                "recommended": "Yes",
                "reason": "Staging is green",
            }
        ],
    }
    bare_drawn = layout(Doc.of(bare), View(DECISION)).blocks
    assert bare_drawn[1]["type"] == "section"
    assert bare_drawn[1]["text"]["text"] == "*Yes*\n_Recommended:_ Staging is green"
    assert bare_drawn[1]["accessory"]["text"]["text"] == "Yes"

    pr_doc = {
        "blocks": [
            {"kind": "change", "change": "change-1"},
            {
                "kind": "options",
                "options": [{"label": "Merge"}, {"label": "Hold"}],
                "recommended": "Hold",
                "reason": "Hold: test (3.13) failed",
            },
        ]
    }
    pr_drawn = layout(
        Doc.of(pr_doc),
        View(DECISION, changes={"change-1": ONE}, cards={"change-1": rendered("pr-card")}),
    ).blocks
    assert pr_drawn[-1]["type"] == "actions"
    assert pr_drawn[-2] == slack.context("_Recommended:_ Hold: test (3.13) failed")


async def test_hear_names_channels_through_the_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[str, ...]] = []

    async def fake_spawned(*argv: str) -> tuple[int, str]:
        seen.append(argv)
        return 0, "{}"

    monkeypatch.setattr(slack.changes, "spawned", fake_spawned)
    monkeypatch.setitem(slack.changes.REPOS, "o/r", slack.changes.Repo("o/r", {"hear": ["C0", "C2"]}, Path(".")))
    heard = await slack.hear("1.0", Effect("hear", {"channels": ["C1", "C2"]}), State())
    assert heard == ("transport.heard", "transport", {"channels": ["C0", "C1", "C2"]})
    assert seen == [(("cc-slack", "transport", "hear", "--channel", "C0", "--channel", "C1", "--channel", "C2"))]


@pytest.mark.anyio
async def test_an_unstubbed_hear_in_a_test_never_renames_the_live_daemons_channels() -> None:
    with pytest.raises(SlackError, match="tests never reach the live cc-slack daemon"):
        await slack.hear("1.0", Effect("hear", {"channels": ["web/lane-a", "web/lane-meta"]}), State())


@pytest.mark.anyio
async def test_missing_cc_ui_fails_picture_draw_and_slack_omits_the_image(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(picture, "MODULES", tmp_path / "missing")
    with pytest.raises(picture.PictureError, match="not installed"):
        await picture.draw("mermaid", "flowchart LR\n  A --> B", tmp_path / "pics")

    story = routed()
    post = Post(
        id="post-2",
        wait=None,
        about="ask-1",
        channel="C1",
        at=0.0,
        doc={
            "title": "Flow",
            "blocks": [
                {"kind": "text", "text": "Summary."},
                {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B", "caption": "Diagram"},
            ],
        },
    )
    drawn = await Slack(Fake(), tmp_path / "pics").draw(post, story.state)
    assert drawn.text == "ℹ️ Flow"
    assert [b["type"] for b in drawn.blocks] == ["header", "markdown"]
    assert drawn.blocks[0]["text"]["text"] == "ℹ️ Flow"
    assert drawn.undrawn == ("cc-ui is not installed yet",)


@pytest.mark.anyio
async def test_slack_publish_reports_undrawn_pictures_and_omits_key_when_drawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    story = routed()
    post = Post(
        id="post-2",
        wait=None,
        about="ask-1",
        channel="C1",
        at=0.0,
        doc={
            "title": "Flow",
            "blocks": [
                {"kind": "text", "text": "Summary."},
                {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B", "caption": "Diagram"},
            ],
        },
    )

    async def fail(kind: str, source: str, folder: Path) -> Path:
        raise picture.PictureError("boom")

    monkeypatch.setattr(picture, "draw", fail)
    fake = Fake()
    channel = Slack(fake, tmp_path / "pics")
    failed = await channel.publish(post, story.state)
    assert failed[0] == "post.published" and failed[1] == "post-2"
    assert failed[2]["undrawn"] == ["boom"]
    assert set(failed[2]) == {"ref", "drawn", "undrawn"}

    folded_drawn = await channel.draw(replace(post, folded=True), story.state)
    assert folded_drawn.undrawn == ("boom",)
    assert Drawn("Flow", []).digest == Drawn("Flow", [], ("boom",)).digest

    sent_post = replace(post, ref=failed[2]["ref"], drawn=failed[2]["drawn"])
    unchanged = await channel.publish(sent_post, story.state)
    expected = {"ref": sent_post.ref, "drawn": sent_post.drawn, "undrawn": ["boom"]}
    assert unchanged == ("post.published", "post-2", expected)
    assert fake.sent("edit") == []

    async def ok(kind: str, source: str, folder: Path) -> Path:
        return folder / "ok.png"

    monkeypatch.setattr(picture, "draw", ok)
    drawn = await channel.publish(post, story.state)
    assert drawn[0] == "post.published" and drawn[1] == "post-2"
    assert "undrawn" not in drawn[2]
    assert set(drawn[2]) == {"ref", "drawn"}

    updated = await channel.publish(sent_post, story.state)
    assert updated == ("post.published", "post-2", {"ref": sent_post.ref, "drawn": drawn[2]["drawn"]})
    assert "undrawn" not in updated[2]
    assert len(fake.sent("edit")) == 1


async def test_fyi_and_needs_you_draw_markdown_blocks_and_open_page_button(tmp_path: Path) -> None:
    story = asked()
    story("post.published", "post-3", ref=ROOT)
    story("page", "lane-a", title="Release plan", blocks=[{"kind": "text", "text": "Current numbers."}])

    fyi_text = (
        "## Summary\n"
        "Measured *fast* and **steady** paths (~old~, _note_ & <raw>):\n"
        "- {page-lane-a|Release plan}\n"
        "  - [Benchmarks](https://example.com/bench)\n"
        "```\n*not bold* & a < b\n```\n"
        "Sources: {page-lane-a|Release plan} · {https://example.com/bench|Benchmarks}"
    )
    fyi_id = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": fyi_text}]})[0].data["post"]
    channel = Slack(Fake(), tmp_path / "pics")
    fyi = await channel.draw(story.state[fyi_id], story.state)
    assert fyi.text == "ℹ️ Summary"
    assert [b["type"] for b in fyi.blocks] == ["markdown", "context", "actions"]
    assert fyi.blocks[0]["text"] == (
        "## ℹ️ Summary\n"
        "Measured **fast** and **steady** paths (~~old~~, _note_ & <raw>):\n"
        f"- [Release plan]({pages.url('page-lane-a')})\n"
        "  - [Benchmarks](https://example.com/bench)\n"
        "```\n*not bold* & a < b\n```"
    )
    assert fyi.blocks[1] == slack.context(
        f"Sources: <{pages.url('page-lane-a')}|Release plan> · <https://example.com/bench|Benchmarks>"
    )
    (open_btn,) = buttons(fyi.blocks)
    assert open_btn["text"]["text"] == "Open page"
    assert open_btn["url"] == pages.url("page-lane-a") and open_btn["action_id"] == "ccu:open:page-lane-a"
    assert "value" not in open_btn and intake.heard(open_btn["action_id"], "") is None

    steps = "\n".join(f"**Step {i}**\n- item {i}" for i in range(26))
    steps_id = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": steps}]})[0].data["post"]
    steps_drawn = await channel.draw(story.state[steps_id], story.state)
    assert [b["type"] for b in steps_drawn.blocks] == ["markdown"]
    assert steps_drawn.blocks[0]["text"] == f"ℹ️ {steps}"

    plain_doc = {"blocks": [{"kind": "text", "text": "Can you decide later?"}]}
    plain_id = story("say", "ask-1", doc=plain_doc)[0].data["post"]
    plain = await channel.draw(story.state[plain_id], story.state)
    assert buttons(plain.blocks) == []
    assert plain.text == "ℹ️ Can you decide later?"
    assert plain.blocks == [{"type": "markdown", "text": "ℹ️ Can you decide later?"}]

    lone_link = layout(Doc.of({"blocks": [{"kind": "text", "text": "https://example.com/only"}]}), View())
    assert [b["type"] for b in lone_link.blocks] == ["markdown"]
    in_fence = layout(Doc.of({"blocks": [{"kind": "text", "text": "Example:\n```\nhttps://example.com/in"}]}), View())
    assert [b["type"] for b in in_fence.blocks] == ["markdown"]

    trailing_doc = {
        "blocks": [
            {"kind": "text", "text": "Ready for your call."},
            {"kind": "text", "text": "{page-lane-a|Release plan} · {https://example.com/bench|Benchmarks}"},
            {"kind": "text", "text": "{dec-3|Ship today or Friday}"},
        ]
    }
    waiting_id = story("say", "ask-1", doc=trailing_doc)[0].data["post"]
    waiting = await channel.draw(story.state[waiting_id], story.state)
    assert waiting.text == "🙋 Ready for your call."
    assert [b["type"] for b in waiting.blocks] == ["context", "markdown", "context", "actions", "actions"]
    assert waiting.blocks[0]["elements"][0]["text"].startswith("🙋 *Needs you:* ")
    assert waiting.blocks[2] == slack.context(
        f"<{pages.url('page-lane-a')}|Release plan> · <https://example.com/bench|Benchmarks>"
    )
    labels = [b["text"]["text"] for b in buttons(waiting.blocks)]
    assert labels == ["Open page", "Ship today", "Wait for Friday", "Other"]


async def test_blank_picture_draw_fails_with_reason_and_is_not_posted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    modules = tmp_path / "node_modules"
    (modules / "cc-ui").mkdir(parents=True)
    (modules / "cc-ui/package.json").write_text("{}")
    monkeypatch.setattr(picture, "MODULES", modules)

    async def blank(url: str, profile: Path, **kw: Any) -> tuple[str, bytes]:
        dom = '<html data-drawn="empty"></html>'
        if clip := kw.get("clip"):
            clip(dom)
        return dom, b""

    monkeypatch.setattr(picture, "capture", blank)
    spec = '{"type":"bar","data":{"labels":["a"],"datasets":[{"data":[1]}]}}'
    with pytest.raises(picture.PictureError, match="Vega-Lite"):
        await picture.draw("chart", spec, tmp_path / "pics")

    story = routed()
    doc = {"blocks": [{"kind": "visual", "visual": "chart", "source": spec, "caption": "Latency"}]}
    post = Post(id="post-9", wait=None, about="ask-1", channel="C1", doc=doc, at=1.0)
    drawn = await Slack(Fake(), tmp_path / "pics").draw(post, story.state)
    assert not any(b["type"] == "image" for b in drawn.blocks)
    assert len(drawn.undrawn) == 1 and "Vega-Lite" in drawn.undrawn[0]

    with pytest.raises(picture.PictureError, match="node or edge"):
        await picture.draw("dot", "digraph {}", tmp_path / "pics")
    with pytest.raises(picture.PictureError, match="the mermaid drew nothing"):
        await picture.draw("mermaid", "graph TD", tmp_path / "pics")


async def test_an_answered_card_draws_its_time_token_and_undo(tmp_path: Path) -> None:
    token = "<!date^1700000000^{date_short_pretty} {time}|Nov 14 22:13 UTC>"
    drawn = layout(Doc.of(QUESTION), View(DECISION, answer="Wait for Friday", answered_at=1_700_000_000.0))
    assert [b["type"] for b in drawn.blocks] == ["header", "context", "actions"]
    assert drawn.blocks[0]["text"]["text"] == QUESTION["title"]
    assert drawn.blocks[1] == slack.context(f"✅ *Wait for Friday* · {token}")
    assert actions(drawn.blocks) == [(f"ccu:{DECISION}:undo", "Undo")]

    pr_raw = {"blocks": [{"kind": "change", "change": "change-1"}, MERGE]}
    pr_view = View(DECISION, answer="Merge", changes={"change-1": ONE}, answered_at=1_700_000_000.0)
    pr_drawn = layout(Doc.of(pr_raw), pr_view)
    assert f"· Approved · {token}" in texts(pr_drawn.blocks)
    assert actions(pr_drawn.blocks) == [(f"ccu:{DECISION}:undo", "Undo")]

    story = asked()
    story("post.published", "post-3", ref=ROOT)
    story.at = 1_700_000_000.0
    story("decision.answered", "dec-3", answer="Wait for Friday")
    rendered_card = await Slack(Fake(), tmp_path / "pics").draw(story.state["post-3"], story.state)
    assert rendered_card.blocks[1] == slack.context(f"✅ *Wait for Friday* · {token}")
    assert actions(rendered_card.blocks) == [("ccu:dec-3:undo", "Undo")]


async def test_a_withdrawn_card_draws_its_question_and_withdrawn_line_with_no_buttons(tmp_path: Path) -> None:
    token = "<!date^1700003600^{date_short_pretty} {time}|Nov 14 23:13 UTC>"
    drawn = layout(Doc.of(QUESTION), View(DECISION, closed="No longer needed", closed_at=1_700_003_600.0))
    assert [b["type"] for b in drawn.blocks] == ["header", "context"]
    assert drawn.blocks[0]["text"]["text"] == QUESTION["title"]
    assert drawn.blocks[1] == slack.context(f"Withdrawn: No longer needed · {token}")
    assert buttons(drawn.blocks) == []

    pr_raw = {
        "blocks": [
            {"kind": "change", "change": "change-1"},
            MERGE,
            {"kind": "status", "state": "waiting", "text": "Still waiting on you"},
        ]
    }
    pr_drawn = layout(
        Doc.of(pr_raw),
        View(DECISION, changes={"change-1": ONE}, closed="the PR was held", closed_at=1_700_003_600.0),
    )
    assert [b["type"] for b in pr_drawn.blocks] == ["header", "context"]
    assert pr_drawn.blocks[0]["text"]["text"] == prcard.card(ONE, "", None)["title"]
    assert pr_drawn.blocks[1] == slack.context(f"Withdrawn: the PR was held · {token}")
    assert buttons(pr_drawn.blocks) == []

    story = asked()
    story("post.published", "post-3", ref=ROOT)
    story.at = 1_700_003_600.0
    effects = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "No longer needed"}]}, withdraws="dec-3")
    assert Effect("publish", {"post": "post-3"}) in effects and "retract" not in story.kinds(effects)
    assert not story.state["post-3"].gone
    rendered_card = await Slack(Fake(), tmp_path / "pics").draw(story.state["post-3"], story.state)
    assert [b["type"] for b in rendered_card.blocks] == ["header", "context"]
    assert rendered_card.blocks[0]["text"]["text"] == QUESTION["title"]
    assert rendered_card.blocks[1] == slack.context(f"Withdrawn: No longer needed · {token}")
    assert buttons(rendered_card.blocks) == []


async def test_a_card_answered_then_withdrawn_keeps_his_answer_with_no_undo(tmp_path: Path) -> None:
    ans_token = "<!date^1700000000^{date_short_pretty} {time}|Nov 14 22:13 UTC>"
    wd_token = "<!date^1700003600^{date_short_pretty} {time}|Nov 14 23:13 UTC>"
    drawn = layout(
        Doc.of(QUESTION),
        View(
            DECISION,
            answer="Wait for Friday",
            answered_at=1_700_000_000.0,
            closed="No longer needed",
            closed_at=1_700_003_600.0,
        ),
    )
    assert [b["type"] for b in drawn.blocks] == ["header", "context", "context"]
    assert drawn.blocks[0]["text"]["text"] == QUESTION["title"]
    assert drawn.blocks[1] == slack.context(f"✅ *Wait for Friday* · {ans_token}")
    assert drawn.blocks[2] == slack.context(f"Withdrawn: No longer needed · {wd_token}")
    assert buttons(drawn.blocks) == []

    pr_raw = {
        "blocks": [
            {"kind": "change", "change": "change-1"},
            MERGE,
            {"kind": "status", "state": "waiting", "text": "Still waiting on you"},
        ]
    }
    pr_drawn = layout(
        Doc.of(pr_raw),
        View(
            DECISION,
            answer="Merge",
            changes={"change-1": ONE},
            answered_at=1_700_000_000.0,
            closed="the PR changed",
            closed_at=1_700_003_600.0,
        ),
    )
    assert [b["type"] for b in pr_drawn.blocks] == ["header", "context", "context"]
    assert pr_drawn.blocks[0]["text"]["text"] == prcard.card(ONE, "", None)["title"]
    assert pr_drawn.blocks[1] == slack.context(f"✅ *Approved* · {ans_token}")
    assert pr_drawn.blocks[2] == slack.context(f"Withdrawn: the PR changed · {wd_token}")
    assert buttons(pr_drawn.blocks) == []

    from tests.test_changes import APPROVAL, CARD, H1, H2, MIGRATION, built, grade, pull, read, verdict

    story = built(verdict="green")
    story("post.published", CARD, ref=ROOT)
    story.at = 1_700_000_000.0
    story("decision.answered", APPROVAL, answer="Merge", head=H1)
    story.at = 1_700_003_600.0
    story("github", "o/r", **pull("g1", H2))
    read(story, H2)
    grade(story, H2, verdict="green")
    verdict(story, False, **MIGRATION)
    rendered_card = await Slack(Fake(), tmp_path / "pics").draw(story.state[CARD], story.state)
    assert [b["type"] for b in rendered_card.blocks] == ["header", "context", "context"]
    assert rendered_card.blocks[1] == slack.context(f"✅ *Approved* · {ans_token}")
    assert rendered_card.blocks[2] == slack.context(f"Withdrawn: the PR changed · {wd_token}")
    assert buttons(rendered_card.blocks) == []


@pytest.mark.anyio
async def test_undo_window_reopens_inside_window_drops_undo_in_place_at_deadline_and_refuses_late_undo(
    fake: Fake,
) -> None:
    story = asked()
    await run(story, published_effect(story))

    story.at = 1_700_000_000.0
    story("decision.answered", "dec-3", answer="Wait for Friday")
    assert not story.state["dec-3"].open
    assert isinstance(undo := story.state["undo-dec-3"], Undo) and undo.open
    assert undo.wait.deadline == 1_700_000_600.0
    assert (1_700_000_600.0, "undo-dec-3") in clock.deadlines(story.state)
    assert "undo-dec-3" not in story.state["lane-a"].wait.until and not story.state["lane-a"].wait.owner
    await run(story, published_effect(story))
    assert actions(json.loads(flag(fake.sent("edit")[-1], "--blocks"))) == [("ccu:dec-3:undo", "Undo")]

    story.at = 1_700_000_300.0
    story("decision.undone", "dec-3")
    assert story.state["dec-3"].open and "undo-dec-3" not in story.state.subjects
    await run(story, published_effect(story))
    assert ("ccu:dec-3:0", "Ship today") in actions(json.loads(flag(fake.sent("edit")[-1], "--blocks")))

    story.at = 1_700_001_000.0
    story("decision.answered", "dec-3", answer="Wait for Friday")
    await run(story, published_effect(story))
    assert actions(json.loads(flag(fake.sent("edit")[-1], "--blocks"))) == [("ccu:dec-3:undo", "Undo")]

    sends_before, edits_before = len(fake.sent("send")), len(fake.sent("edit"))
    posts_before = [p.id for p in story.state.of(Post)]
    story.at = 1_700_001_600.0
    expired = story("deadline.fired", "undo-dec-3", deadline=1_700_001_600.0)
    assert expired == [Effect("publish", {"post": "post-3"})]
    assert [p.id for p in story.state.of(Post)] == posts_before
    assert not story.state["post-3"].gone and not story.state["undo-dec-3"].open
    assert reduce.undo_until(story.state, "dec-3") is None

    await run(story, published_effect(story))
    assert len(fake.sent("send")) == sends_before
    assert len(fake.sent("edit")) == edits_before + 1
    assert fake.sent("delete") == []
    edited_blocks = json.loads(flag(fake.sent("edit")[-1], "--blocks"))
    assert actions(edited_blocks) == []
    assert "✅ *Wait for Friday*" in texts(edited_blocks)

    pr_raw = {"blocks": [{"kind": "change", "change": "change-1"}, MERGE]}
    pr_drawn = layout(Doc.of(pr_raw), View(DECISION, answer="Merge", changes={"change-1": ONE}, undo=False))
    assert actions(pr_drawn.blocks) == []

    assert reduce.RULES["decision.undone"](story.state.subjects, "dec-3", {}) == reduce.UNDO_PASSED
    late = Event(story.state.seq + 1, 1_700_001_601.0, "decision.undone", "dec-3", {})
    with pytest.raises(PermissionError, match=re.escape(reduce.UNDO_PASSED)):
        reduce.applied(story.state, late)


@pytest.mark.anyio
async def test_startup_redraws_stale_answered_cards_without_undo_once_and_is_idempotent(fake: Fake) -> None:
    story = asked()
    await run(story, published_effect(story))
    story("decide", "ask-1", doc=QUESTION)
    recent_dec = f"dec-{story.state.seq}"
    await run(story, published_effect(story))
    story("decide", "ask-1", doc=QUESTION)
    legacy_dec, legacy_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    await run(story, published_effect(story))

    story.at = 1_700_000_000.0
    story("decision.answered", "dec-3", answer="Wait for Friday")
    await run(story, published_effect(story))
    story.at = 1_700_009_820.0
    story("decision.answered", recent_dec, answer="Ship today")
    await run(story, published_effect(story))
    story.at = 1_700_000_100.0
    story("decision.answered", legacy_dec, answer="Ship today")
    await run(story, published_effect(story))

    legacy = replace(story.state[legacy_dec], answered_at=None)
    story.state = story.state.put(legacy).drop("undo-dec-3", f"undo-{recent_dec}", f"undo-{legacy_dec}")
    sends_before, edits_before = len(fake.sent("send")), len(fake.sent("edit"))

    story.at = 1_700_010_000.0
    first = [e for e in story("daemon.started", "daemon") if e.kind == "publish"]
    assert {e.data["post"] for e in first} == {"post-3", legacy_post}
    assert not story.state["undo-dec-3"].open and not story.state[f"undo-{legacy_dec}"].open
    assert story.state[f"undo-{recent_dec}"].open
    assert story.state[f"undo-{recent_dec}"].wait.deadline == 1_700_009_820.0 + reduce.UNDO_WINDOW

    for effect in first:
        await run(story, effect)
    assert len(fake.sent("send")) == sends_before
    assert len(fake.sent("edit")) == edits_before + 2
    assert fake.sent("delete") == []
    for call in fake.sent("edit")[-2:]:
        assert actions(json.loads(flag(call, "--blocks"))) == []

    story.at = 1_700_010_060.0
    second = [e for e in story("daemon.started", "daemon") if e.kind == "publish"]
    assert second == []
    assert len(fake.sent("edit")) == edits_before + 2


@pytest.mark.anyio
async def test_stale_answer_edit_landing_after_expiry_triggers_redraw_without_undo(fake: Fake) -> None:
    story = asked()
    await run(story, published_effect(story))

    story.at = 1_700_000_000.0
    story("decision.answered", "dec-3", answer="Wait for Friday")
    stale_effect = published_effect(story)
    stale_state = story.state

    story.at = 1_700_000_600.0
    expired = story("deadline.fired", "undo-dec-3", deadline=1_700_000_600.0)
    assert expired == [Effect("publish", {"post": "post-3"})]
    assert await run(story, expired[0]) == []
    assert actions(json.loads(flag(fake.sent("edit")[-1], "--blocks"))) == []

    kind, subject, data = await slack.published("stale", stale_effect, stale_state)
    assert data["drawn"].endswith(":undo")
    assert actions(json.loads(flag(fake.sent("edit")[-1], "--blocks"))) == [("ccu:dec-3:undo", "Undo")]

    repair = story(kind, subject, **data)
    assert repair == [Effect("publish", {"post": "post-3"})]
    assert await run(story, repair[0]) == []
    final_blocks = json.loads(flag(fake.sent("edit")[-1], "--blocks"))
    assert actions(final_blocks) == []
    assert "✅ *Wait for Friday*" in texts(final_blocks)


@pytest.mark.anyio
async def test_status_blocks_drop_when_folded_or_ask_closes_and_closing_republishes_them(
    fake: Fake, tmp_path: Path
) -> None:
    def flat(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [item for b in blocks for item in (b, *b.get("child_blocks", ()))]

    story = routed()
    story(
        "say",
        "ask-1",
        doc={
            "title": "Build progress",
            "blocks": [
                {"kind": "text", "text": "Started the run."},
                {"kind": "status", "state": "working", "text": "Running CI"},
            ],
        },
    )
    status_post = published_effect(story).data["post"]
    await run(story, published_effect(story))
    assert "Running CI" in texts(json.loads(flag(fake.sent("send")[-1], "--blocks")))

    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Plain note."}]}, apart=True)
    plain_post = published_effect(story).data["post"]
    await run(story, published_effect(story))

    story("curated", "lane-a", fold=[status_post], covers={status_post: plain_post})
    folded_drawn = await Slack(fake, tmp_path / "pics").draw(story.state[status_post], story.state)
    assert "Running CI" not in texts(flat(folded_drawn.blocks))

    story("curated", "lane-a", keep=[status_post])
    open_drawn = await Slack(fake, tmp_path / "pics").draw(story.state[status_post], story.state)
    assert "Running CI" in texts(open_drawn.blocks)

    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "All done."}]}, done=True)
    close_effects = await run(story, published_effect(story))
    assert not story.state["ask-1"].open
    assert [e for e in close_effects if e.kind == "publish"] == [Effect("publish", {"post": status_post})]
    assert plain_post not in {e.data["post"] for e in close_effects if e.kind == "publish"}

    edits_before = len(fake.sent("edit"))
    assert await run(story, Effect("publish", {"post": status_post})) == []
    assert len(fake.sent("edit")) == edits_before + 1
    redrawn = json.loads(flag(fake.sent("edit")[-1], "--blocks"))
    assert "Running CI" not in texts(redrawn)
    assert "Started the run." in texts(redrawn)

    story("owner.said", "C1/9.0", text="Quiet check", channel="C1")
    ask_q = f"ask-{story.state.seq}"
    story("judge.answered", ask_q, question="route", lane="lane-a", channel="C1")
    story(
        "say",
        ask_q,
        doc={
            "blocks": [
                {"kind": "text", "text": "Checking status."},
                {"kind": "status", "state": "waiting", "text": "Waiting on pick"},
            ]
        },
    )
    q_post = published_effect(story).data["post"]
    await run(story, published_effect(story))
    story(
        "decide",
        ask_q,
        doc={
            "title": "Keep?",
            "blocks": [{"kind": "options", "options": [{"label": "Done", "quiet": True}, {"label": "More"}]}],
        },
    )
    dec_q = f"dec-{story.state.seq}"
    await run(story, published_effect(story))
    answered_effects = story("decision.answered", dec_q, answer="Done")
    assert not story.state[ask_q].open
    assert Effect("publish", {"post": q_post}) in answered_effects
    q_drawn = await Slack(fake, tmp_path / "pics").draw(story.state[q_post], story.state)
    assert "Waiting on pick" not in texts(q_drawn.blocks)


@pytest.mark.anyio
async def test_a_typed_answer_folds_to_picked_option_or_answered_and_never_raw_text(tmp_path: Path, fake: Fake) -> None:
    doc = {
        "title": "How should we handle CI minutes?",
        "blocks": [{"kind": "options", "options": [{"label": "Lift the $0 limit"}, {"label": "Public repo"}]}],
    }
    token = "<!date^1700000000^{date_short_pretty} {time}|Nov 14 22:13 UTC>"
    story = routed()
    story("decide", "ask-1", doc=doc)
    dec_id, post_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    await run(story, published_effect(story))

    typed = "Make it public after the audit"
    story.at = 1_700_000_000.0
    story("decision.answered", dec_id, answer=typed)
    channel = Slack(fake, tmp_path / "pics")
    no_pick = await channel.draw(story.state[post_id], story.state)
    assert no_pick.blocks[1] == slack.context(f"✅ *answered* · {token}")
    assert typed not in texts(no_pick.blocks)
    assert story("judge.answered", dec_id, question="picks", answer=typed, picked=[]) == []

    picked_effects = story("judge.answered", dec_id, question="picks", answer=typed, picked=["Public repo"])
    assert Effect("publish", {"post": post_id}) in picked_effects
    picked_drawn = await channel.draw(story.state[post_id], story.state)
    assert picked_drawn.blocks[1] == slack.context(f"✅ *Public repo* · {token}")
    assert typed not in texts(picked_drawn.blocks)

    story("decide", "ask-1", doc=doc)
    tapped_dec, tapped_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("decision.answered", tapped_dec, answer="Public repo")
    tapped_drawn = await channel.draw(story.state[tapped_post], story.state)
    assert tapped_drawn.blocks[1] == slack.context(f"✅ *Public repo* · {token}")


@pytest.mark.anyio
async def test_superseded_decision_links_replacement_handles_late_or_failed_delivery_and_chains(
    tmp_path: Path, fake: Fake
) -> None:
    channel = Slack(fake, tmp_path / "pics")
    story = asked()
    await run(story, published_effect(story))
    old_ref = story.state["post-3"].ref

    # Open replacement dec-B (unpublished so far) and withdraw dec-3 pointing to it via separate title + body ref.
    story("decide", "ask-1", doc=QUESTION | {"title": "Updated ship day?"})
    dec_b, post_b = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story.at = 1_700_003_600.0
    token = "<!date^1700003600^{date_short_pretty} {time}|Nov 14 23:13 UTC>"
    wd_doc = {
        "title": "Superseded",
        "blocks": [
            {"kind": "text", "text": "Revised with fresh numbers."},
            {"kind": "text", "text": f"{{{dec_b}|Updated ship day}}"},
        ],
    }
    wd_effects = story("say", "ask-1", doc=wd_doc, withdraws="dec-3")
    wd_post = next(e.data["post"] for e in wd_effects if e.kind == "publish" and e.data["post"] != "post-3")
    assert Effect("publish", {"post": "post-3"}) in wd_effects
    assert story.state[wd_post].to is None
    assert markers(await channel.draw(story.state[wd_post], story.state)) == (0, 1, 0, 1)

    # Before dec-B publishes (or while its delivery fails), old card renders clean words without raw braces or dead URL.
    story("effect.failed", "9.0", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": post_b})
    before_pub = await channel.draw(story.state["post-3"], story.state)
    assert markers(before_pub) == (0, 0, 0, 0) and buttons(before_pub.blocks) == []
    assert before_pub.blocks[1] == slack.context(f"Withdrawn: Superseded — Updated ship day · {token}")
    assert f"{{{dec_b}|" not in before_pub.blocks[1]["elements"][0]["text"]

    # Repair dec-B via --replace and publish it: dec-3 automatically redraws with a live clickable link to dec-B.
    story("decide", "ask-1", doc=QUESTION | {"title": "Updated ship day?"}, replaces=dec_b)
    ref_b = "https://acme.slack.com/archives/C1/p1700000000000200"
    pub_b_effects = story("post.published", post_b, ref=ref_b, drawn="db")
    assert Effect("publish", {"post": "post-3"}) in pub_b_effects
    assert story.state["post-3"].tries == 1
    with_link = await channel.draw(story.state["post-3"], story.state)
    assert with_link.blocks[1] == slack.context(f"Withdrawn: Superseded — <{ref_b}|Updated ship day> · {token}")
    assert story("post.published", "post-3", ref=old_ref, drawn=with_link.digest) == []

    # Referencing live root dec-B from a summary post keeps post_b live at root and keeps dec-3 pointing at ref_b.
    summary_said = story(
        "say", "ask-1", doc={"blocks": [{"kind": "text", "text": f"Summary for {{{dec_b}|Updated ship day}}."}]}
    )
    summary_id = summary_said[0].data["post"]
    assert story.state[summary_id].to is None
    assert story("post.published", summary_id, ref="https://acme.slack.com/archives/C1/p1700000000000240") == []
    assert not story.state[post_b].folded

    # If a legacy folded post_b had a pending root replacement that fails and uncovered restores post_b,
    # dec-3 automatically redraws to point back to post_b's restored live card.
    pending_id = f"post-99.{dec_b}"
    pending_post = Post(id=pending_id, wait=OWNER, about=dec_b, channel="C1", doc=story.state[dec_b].doc, at=story.at)
    story.state = story.state.put(replace(story.state[post_b], folded=True, cover=pending_id), pending_post)
    restored_effects = story(
        "effect.failed",
        "10.0",
        kind="publish",
        error="SlackRefused('invalid_blocks')",
        refused={"post": pending_id},
    )
    assert {post_b, "post-3"} <= {e.data["post"] for e in restored_effects if e.kind == "publish"}
    assert not story.state[post_b].folded
    restored_draw = await channel.draw(story.state["post-3"], story.state)
    assert restored_draw.blocks[1] == slack.context(f"Withdrawn: Superseded — <{ref_b}|Updated ship day> · {token}")

    # Legacy threaded dec-B relocated to a channel root: dec-3 keeps pointing at the old threaded card until the
    # new root card confirms delivery, then automatically redraws to point to the new root card.
    ref_b_thread = "https://acme.slack.com/archives/C1/p1700000000000251?thread_ts=1700000000.000250&cid=C1"
    story.state = story.state.put(
        replace(story.state[post_b], to="https://acme.slack.com/archives/C1/p1700000000000250", ref=ref_b_thread)
    )
    reloc_effs = story("decide", "ask-1", doc=QUESTION | {"title": "Updated ship day? (root)"}, replaces=dec_b)
    reloc_id = next(e.data["post"] for e in reloc_effs if e.kind == "publish")
    assert not story.state[post_b].folded
    pending_draw = await channel.draw(story.state["post-3"], story.state)
    assert pending_draw.blocks[1] == slack.context(
        f"Withdrawn: Superseded — <{ref_b_thread}|Updated ship day> · {token}"
    )
    ref_b_root = "https://acme.slack.com/archives/C1/p1700000000000260"
    moved_effects = story("post.published", reloc_id, ref=ref_b_root, drawn="dbr")
    assert {post_b, "post-3"} <= {e.data["post"] for e in moved_effects if e.kind == "publish"}
    assert story.state[post_b].folded is True and story.state[post_b].cover == reloc_id
    moved_draw = await channel.draw(story.state["post-3"], story.state)
    assert moved_draw.blocks[1] == slack.context(f"Withdrawn: Superseded — <{ref_b_root}|Updated ship day> · {token}")

    # Multi-hop replacement chain dec-3 -> dec-B -> dec-C:
    # While dec-C is still unpublished, dec-3 falls back to dec-B's live card; once dec-C publishes, both jump to dec-C.
    story("decide", "ask-1", doc=QUESTION | {"title": "Final ship day?"})
    dec_c, post_c = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story(
        "say",
        "ask-1",
        doc={"blocks": [{"kind": "text", "text": f"Replaced by {{{dec_c}|Final ship day}}."}]},
        withdraws=dec_b,
    )
    fallback_draw = await channel.draw(story.state["post-3"], story.state)
    assert fallback_draw.blocks[1] == slack.context(
        f"Withdrawn: Superseded — <{ref_b_root}|Updated ship day> · {token}"
    )

    ref_c = "https://acme.slack.com/archives/C1/p1700000000000300"
    pub_c_effects = story("post.published", post_c, ref=ref_c, drawn="dc")
    assert {"post-3", reloc_id} <= {e.data["post"] for e in pub_c_effects if e.kind == "publish"}
    chain_draw = await channel.draw(story.state["post-3"], story.state)
    assert chain_draw.blocks[1] == slack.context(f"Withdrawn: Superseded — <{ref_c}|Updated ship day> · {token}")

    # Answering dec-C does not spuriously redraw dec-3 and keeps its link intact.
    ans_effects = story("decision.answered", dec_c, answer="Ship today")
    assert "post-3" not in {e.data["post"] for e in ans_effects if e.kind == "publish"}
    after_ans = await channel.draw(story.state["post-3"], story.state)
    assert after_ans.blocks[1] == slack.context(f"Withdrawn: Superseded — <{ref_c}|Updated ship day> · {token}")

    # Cycle in closed refs terminates safely without recursion errors.
    story.state = story.state.put(replace(story.state[dec_c], closed="Loop {dec-3|back}"))
    assert slack.trail("dec-3", story.state)


@pytest.mark.anyio
async def test_superseded_pr_approval_links_to_the_newer_approval_card_once_published(
    tmp_path: Path, fake: Fake
) -> None:
    from tests.test_changes import APPROVAL, CARD, H2, built, grade, pull, read

    story = built(verdict="green")
    story("post.published", CARD, ref=ROOT)
    story.at = 1_700_003_600.0
    token = "<!date^1700003600^{date_short_pretty} {time}|Nov 14 23:13 UTC>"
    story("github", "o/r", **pull("g1", H2))
    read(story, H2)
    grade(story, H2, verdict="green")
    new_approval = f"o/r#7@{H2[:7]}"
    new_post = next(p for p in story.state.of(Post) if p.about == new_approval)

    channel = Slack(fake, tmp_path / "pics")
    before = await channel.draw(story.state[CARD], story.state)
    assert before.blocks[1] == slack.context(f"Withdrawn: the PR changed · {token}")

    new_ref = "https://acme.slack.com/archives/C1/p1700000000000400"
    pub_effects = story("post.published", new_post.id, ref=new_ref, drawn="d2")
    assert Effect("publish", {"post": CARD}) in pub_effects
    after = await channel.draw(story.state[CARD], story.state)
    assert after.blocks[1] == slack.context(f"Withdrawn: <{new_ref}|the PR changed> · {token}")
    assert story.state[APPROVAL].closed == "the PR changed"


def markers(drawn: Drawn) -> tuple[int, int, int, int]:
    body = texts(drawn.blocks)
    return drawn.text.count("ℹ️"), drawn.text.count("🙋"), body.count("ℹ️"), body.count("🙋")


@pytest.mark.anyio
async def test_updates_use_quiet_info_mark_without_fyi_prefix_across_title_only_and_full_shapes(
    tmp_path: Path,
) -> None:
    story = asked()
    story("post.published", "post-3", ref=ROOT)
    story("page", "lane-a", title="Release plan", blocks=[{"kind": "text", "text": "Current status."}])
    channel = Slack(Fake(), tmp_path / "pics")

    full_doc = {
        "title": "Uploads meet the 2 s target",
        "blocks": [
            {"kind": "text", "text": "EU p99 dropped to 1.5 s.\nSources: {page-lane-a|Release plan}"},
            {"kind": "table", "columns": ["Region", "p99"], "rows": [["US", "1.4 s"], ["EU", "1.5 s"]]},
        ],
    }
    full_id = story("say", "ask-1", doc=full_doc)[0].data["post"]
    full = await channel.draw(story.state[full_id], story.state)
    assert full.text == "ℹ️ Uploads meet the 2 s target"
    assert full.blocks[0]["text"]["text"] == "ℹ️ Uploads meet the 2 s target"
    assert markers(full) == (1, 0, 1, 0)
    assert "FYI" not in full.text and "FYI" not in texts(full.blocks)
    assert [b["text"]["text"] for b in buttons(full.blocks)] == ["Open page"]

    title_only_ref = story(
        "say", "ask-1", doc={"title": "Release check", "blocks": [{"kind": "text", "text": "{dec-3|Ship day}"}]}
    )[0].data["post"]
    story("post.published", title_only_ref, ref=f"{ROOT[:-1]}1")
    open_ref = await channel.draw(story.state[title_only_ref], story.state)
    assert open_ref.text == "🙋 Release check"
    assert open_ref.blocks[0]["text"]["text"] == "🙋 Release check"
    assert markers(open_ref) == (0, 1, 0, 1)

    story("decision.answered", "dec-3", answer="Wait for Friday")
    settled_ref = await channel.draw(story.state[title_only_ref], story.state)
    assert settled_ref.text == "ℹ️ Release check"
    assert [b["type"] for b in settled_ref.blocks] == ["header"]
    assert settled_ref.blocks[0]["text"]["text"] == "ℹ️ Release check"
    assert markers(settled_ref) == (1, 0, 1, 0) and buttons(settled_ref.blocks) == []

    status_only_id = story(
        "say",
        "ask-1",
        doc={"title": "Build progress", "blocks": [{"kind": "status", "state": "working", "text": "Running CI"}]},
    )[0].data["post"]
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "All done."}]}, done=True)
    story("post.published", f"post-{story.state.seq}", ref=f"{ROOT[:-1]}2")
    title_only_closed = await channel.draw(story.state[status_only_id], story.state)
    assert title_only_closed.text == "ℹ️ Build progress"
    assert [b["type"] for b in title_only_closed.blocks] == ["header"]
    assert title_only_closed.blocks[0]["text"]["text"] == "ℹ️ Build progress"
    assert markers(title_only_closed) == (1, 0, 1, 0)

    one_line = layout(Doc.of({"blocks": [{"kind": "text", "text": "All green."}]}), View())
    assert one_line.text == "ℹ️ All green."
    assert one_line.blocks == [{"type": "markdown", "text": "ℹ️ All green."}]
    assert markers(one_line) == (1, 0, 1, 0) and "FYI" not in texts(one_line.blocks)

    for raw_text, expected_text in (("- first item\n- second item", "ℹ️ - first item"), ("```\nok\n```", "ℹ️ ```")):
        drawn = layout(Doc.of({"blocks": [{"kind": "text", "text": raw_text}]}), View())
        assert drawn.text == expected_text
        assert drawn.blocks[0] == slack.context("ℹ️") and drawn.blocks[1]["type"] == "markdown"
        assert markers(drawn) == (1, 0, 1, 0)

    info_pr = layout(
        Doc.of({"blocks": [{"kind": "change", "change": "change-1"}]}),
        View(changes={"change-1": ONE}, cards={"change-1": rendered("pr-card-info")}),
    )
    assert info_pr.text == "ℹ️ claim every host in one call"
    assert info_pr.blocks[0]["text"]["text"] == "ℹ️ claim every host in one call"
    assert actions(info_pr.blocks) == [("ccu:open:github-412", "")]
    assert markers(info_pr) == (1, 0, 1, 0)

    for long_title in ("a" * 150, "🚀" * 100):
        clipped = layout(Doc.of({"title": long_title, "blocks": [{"kind": "text", "text": "Body."}]}), View())
        head_text = clipped.blocks[0]["text"]["text"]
        assert head_text.startswith(f"ℹ️ {long_title[0]}") and head_text.endswith("…")
        assert len(head_text.encode("utf-16-le")) // 2 <= 150
        assert markers(clipped) == (1, 0, 1, 0)


@pytest.mark.anyio
async def test_markers_derive_from_structured_state_and_open_refs_not_phrasing_or_unrelated_decisions(
    tmp_path: Path,
) -> None:
    story = asked()
    story("post.published", "post-3", ref=ROOT)
    channel = Slack(Fake(), tmp_path / "pics")

    phrasing_doc = {
        "title": "Needs you: please approve or decide now?",
        "blocks": [{"kind": "text", "text": "Waiting on your call once the deploy lands."}],
    }
    phrasing_id = story("say", "ask-1", doc=phrasing_doc)[0].data["post"]
    phrasing = await channel.draw(story.state[phrasing_id], story.state)
    assert phrasing.text == "ℹ️ Needs you: please approve or decide now?"
    assert phrasing.blocks[0]["text"]["text"] == "ℹ️ Needs you: please approve or decide now?"
    assert markers(phrasing) == (1, 0, 1, 0) and buttons(phrasing.blocks) == []

    thread_reply_id = story("say", "dec-3", doc={"blocks": [{"kind": "text", "text": "Extra benchmark note."}]})[
        0
    ].data["post"]
    thread_reply = await channel.draw(story.state[thread_reply_id], story.state)
    assert thread_reply.text == "ℹ️ Extra benchmark note."
    assert markers(thread_reply) == (1, 0, 1, 0) and buttons(thread_reply.blocks) == []

    titled_notice_id = story(
        "say",
        "ask-1",
        doc={
            "title": "Release ready for your call",
            "blocks": [
                {"kind": "text", "text": "Staging is green."},
                {"kind": "text", "text": "{dec-3|Ship today or Friday}"},
            ],
        },
    )[0].data["post"]
    titled_notice = await channel.draw(story.state[titled_notice_id], story.state)
    assert titled_notice.text == "🙋 Release ready for your call"
    assert titled_notice.blocks[0]["text"]["text"] == "🙋 Release ready for your call"
    assert titled_notice.blocks[1] == slack.context(f"*Needs you:* <{ROOT}|Ship today or Friday>")
    assert markers(titled_notice) == (0, 1, 0, 1)
    assert [b["text"]["text"] for b in buttons(titled_notice.blocks)] == ["Ship today", "Wait for Friday", "Other"]
    story("post.published", titled_notice_id, ref=f"{ROOT[:-1]}1")

    inline_id = story(
        "say",
        "ask-1",
        doc={"blocks": [{"kind": "text", "text": "One question waits: {dec-3|ship day}."}]},
    )[0].data["post"]
    inline_open = await channel.draw(story.state[inline_id], story.state)
    assert inline_open.text == "🙋 One question waits: ship day."
    assert inline_open.blocks[0]["text"] == f"🙋 One question waits: [ship day]({ROOT})."
    assert markers(inline_open) == (0, 1, 0, 1)
    assert [b["text"]["text"] for b in buttons(inline_open.blocks)] == ["Ship today", "Wait for Friday", "Other"]
    story("post.published", inline_id, ref=f"{ROOT[:-1]}2")

    story("page", "dec-3", title="Release analysis", blocks=[{"kind": "text", "text": "Details."}])
    page_post = next(p for p in story.state.of(Post) if p.about == "page-dec-3")
    story("post.published", page_post.id, ref=f"{ROOT[:-1]}3")
    page_open = await channel.draw(story.state[page_post.id], story.state)
    assert page_open.text == "🙋 Release analysis"
    assert markers(page_open) == (0, 1, 0, 1)
    assert [b["text"]["text"] for b in buttons(page_open.blocks)] == [
        "Open page",
        "Ship today",
        "Wait for Friday",
        "Other",
    ]

    answered = story("decision.answered", "dec-3", answer="Wait for Friday")
    redrawn_posts = {e.data["post"] for e in answered if e.kind == "publish"}
    assert {titled_notice_id, inline_id, page_post.id} <= redrawn_posts

    titled_after = await channel.draw(story.state[titled_notice_id], story.state)
    assert titled_after.text == "ℹ️ Release ready for your call"
    assert titled_after.blocks[0]["text"]["text"] == "ℹ️ Release ready for your call"
    assert markers(titled_after) == (1, 0, 1, 0) and buttons(titled_after.blocks) == []

    inline_after = await channel.draw(story.state[inline_id], story.state)
    assert inline_after.text == "ℹ️ One question waits: ship day."
    assert inline_after.blocks[0]["text"] == f"ℹ️ One question waits: [ship day]({ROOT})."
    assert markers(inline_after) == (1, 0, 1, 0) and buttons(inline_after.blocks) == []

    page_after = await channel.draw(story.state[page_post.id], story.state)
    assert page_after.text == "ℹ️ Release analysis"
    assert markers(page_after) == (1, 0, 1, 0)
    assert [b["text"]["text"] for b in buttons(page_after.blocks)] == ["Open page"]

    closed_ref_id = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Shipped per {dec-3|your pick}."}]})[
        0
    ].data["post"]
    closed_ref = await channel.draw(story.state[closed_ref_id], story.state)
    assert closed_ref.text == "ℹ️ Shipped per your pick."
    assert markers(closed_ref) == (1, 0, 1, 0) and buttons(closed_ref.blocks) == []

    undone = story("decision.undone", "dec-3")
    assert {titled_notice_id, inline_id, page_post.id} <= {e.data["post"] for e in undone if e.kind == "publish"}
    assert markers(await channel.draw(story.state[titled_notice_id], story.state)) == (0, 1, 0, 1)
    assert markers(await channel.draw(story.state[page_post.id], story.state)) == (0, 1, 0, 1)


@pytest.mark.anyio
async def test_terminal_redrawn_cards_duplicate_prefixes_and_publish_retries_keep_one_accurate_marker(
    tmp_path: Path,
) -> None:
    story = asked()
    fake = Fake("slack: ratelimited")
    channel = Slack(fake, tmp_path / "pics")

    with pytest.raises(SlackError, match="ratelimited"):
        await channel.publish(story.state["post-3"], story.state)
    story("deadline.fired", "post-3", deadline=story.state["post-3"].wait.deadline)
    kind, subject, data = await channel.publish(story.state["post-3"], story.state)
    story(kind, subject, **data)

    first_send, retry_send = fake.sent("send")
    assert flag(first_send, "--text") == flag(retry_send, "--text") == f"🙋 {QUESTION['title']}"
    assert flag(first_send, "--blocks") == flag(retry_send, "--blocks")
    sent_blocks = json.loads(flag(retry_send, "--blocks"))
    assert markers(Drawn(flag(retry_send, "--text"), sent_blocks)) == (0, 1, 0, 1)
    other_payload = next(json.loads(v) for a, v in actions(sent_blocks) if a.startswith("ccu:other:"))
    assert other_payload["q"] == QUESTION["title"]

    await channel.publish(story.state["post-3"], story.state, force=True)
    forced_edit = fake.sent("edit")[-1]
    assert flag(forced_edit, "--text") == f"🙋 {QUESTION['title']}"
    assert flag(forced_edit, "--blocks") == flag(retry_send, "--blocks")

    story.at = 1_700_000_000.0
    story("decision.answered", "dec-3", answer="Wait for Friday")
    answered_card = await channel.draw(story.state["post-3"], story.state)
    assert answered_card.text == QUESTION["title"]
    assert answered_card.blocks[0]["text"]["text"] == QUESTION["title"]
    assert markers(answered_card) == (0, 0, 0, 0)
    assert actions(answered_card.blocks) == [("ccu:dec-3:undo", "Undo")]

    story("decision.undone", "dec-3")
    reopened_card = await channel.draw(story.state["post-3"], story.state)
    assert reopened_card.text == f"🙋 {QUESTION['title']}"
    assert reopened_card.blocks[0]["text"]["text"] == f"🙋 {QUESTION['title']}"
    assert markers(reopened_card) == (0, 1, 0, 1)

    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "No longer needed"}]}, withdraws="dec-3")
    withdrawn_card = await channel.draw(story.state["post-3"], story.state)
    assert withdrawn_card.text == QUESTION["title"]
    assert withdrawn_card.blocks[0]["text"]["text"] == QUESTION["title"]
    assert markers(withdrawn_card) == (0, 0, 0, 0) and buttons(withdrawn_card.blocks) == []

    pr_raw = {"blocks": [{"kind": "change", "change": "change-1"}, MERGE]}
    pr_open = layout(Doc.of(pr_raw), View(DECISION, changes={"change-1": ONE}, cards={"change-1": rendered("pr-card")}))
    assert pr_open.text == "🙋 claim every host in one call"
    assert pr_open.blocks[0]["text"]["text"] == "🙋 claim every host in one call"
    assert markers(pr_open) == (0, 1, 0, 1)
    pr_ans = layout(Doc.of(pr_raw), View(DECISION, answer="Merge", changes={"change-1": ONE}))
    assert pr_ans.text == "claim every host in one call" and markers(pr_ans) == (0, 0, 0, 0)
    pr_wd = layout(Doc.of(pr_raw), View(DECISION, closed="the PR was held", changes={"change-1": ONE}))
    assert pr_wd.text == "claim every host in one call" and markers(pr_wd) == (0, 0, 0, 0)

    for title, expected in (
        ("ℹ️ Already marked", "ℹ️ Already marked"),
        ("ℹ Bare info", "ℹ️ Bare info"),
        ("ℹ️ ℹ️ Double", "ℹ️ Double"),
        ("🙋 Wrong mark", "ℹ️ Wrong mark"),
    ):
        upd = layout(Doc.of({"title": title, "blocks": [{"kind": "text", "text": "Body."}]}), View())
        assert upd.text == expected and upd.blocks[0]["text"]["text"] == expected
        assert markers(upd) == (1, 0, 1, 0)

    for raw_text, expected_body, expected_text in (
        ("ℹ️ Body already marked.", "ℹ️ Body already marked.", "ℹ️ Body already marked."),
        ("🙋 Wrong hand on update.", "ℹ️ Wrong hand on update.", "ℹ️ Wrong hand on update."),
        ("## ℹ️ Already marked heading\nBody.", "## ℹ️ Already marked heading\nBody.", "ℹ️ Already marked heading"),
    ):
        upd = layout(Doc.of({"blocks": [{"kind": "text", "text": raw_text}]}), View())
        assert upd.text == expected_text and upd.blocks[0]["text"] == expected_body
        assert markers(upd) == (1, 0, 1, 0)

    prefixed_dec = {
        "title": "🙋 Ship now?",
        "blocks": [{"kind": "options", "options": [{"label": "Go"}, {"label": "No"}]}],
    }
    open_prefixed = layout(Doc.of(prefixed_dec), View(DECISION))
    assert open_prefixed.text == "🙋 Ship now?" and open_prefixed.blocks[0]["text"]["text"] == "🙋 Ship now?"
    assert markers(open_prefixed) == (0, 1, 0, 1)
    done_prefixed = layout(Doc.of(prefixed_dec), View(DECISION, answer="Go"))
    assert done_prefixed.text == "Ship now?" and done_prefixed.blocks[0]["text"]["text"] == "Ship now?"
    assert markers(done_prefixed) == (0, 0, 0, 0)


async def drain_publishes(story: Any, effects: list[Effect]) -> list[Effect]:
    queue, seen = [e for e in effects if e.kind == "publish"], []
    while queue:
        eff = queue.pop(0)
        seen.append(eff)
        more = await run(story, eff)
        queue.extend(e for e in more if e.kind == "publish")
    return seen


def flat_blocks(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [item for b in blocks for item in (b, *b.get("child_blocks", ()))]


@pytest.mark.anyio
async def test_reported_root_update_open_decision_and_followup_stays_visible_at_root_through_curation(
    fake: Fake,
) -> None:
    from cc_unichat import curate
    from cc_unichat.spend import BUDGET, DEFAULT

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Check staging readiness")
    ask = f"ask-{story.state.seq}"

    root_effs = story("say", ask, doc={"title": "Staging update", "blocks": [{"kind": "text", "text": "Build green."}]})
    root_id = next(e.data["post"] for e in root_effs if e.kind == "publish")
    await drain_publishes(story, root_effs)
    root = story.state[root_id]
    assert root.to is None and root.ref is not None
    assert fake.sent("send")[-1][:3] == ("send", "--channel", "C1")

    dec_effs = story("decide", ask, doc=QUESTION)
    dec_id, card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    sends_before = len(fake.sent("send"))
    await drain_publishes(story, dec_effs)
    card = story.state[card_id]
    assert card.to is None and card.broadcast is False and "thread_ts=" not in (card.ref or "")
    assert len(fake.sent("send")) == sends_before + 1
    card_call = fake.sent("send")[-1]
    assert card_call[:3] == ("send", "--channel", "C1")
    assert not any(f in card_call for f in ("reply", "--url", "--broadcast"))
    assert actions(json.loads(flag(card_call, "--blocks")))[:2] == [
        (f"ccu:{dec_id}:0", "Ship today"),
        (f"ccu:{dec_id}:1", "Wait for Friday"),
    ]

    story.at += 1
    f1_effs = story("say", ask, doc={"blocks": [{"kind": "text", "text": "Benchmarks finished."}]}, to=root_id)
    f1_id = next(e.data["post"] for e in f1_effs if e.kind == "publish")
    await drain_publishes(story, f1_effs)
    assert story.state[f1_id].to == root.ref and story.state[f1_id].broadcast is False
    assert "--broadcast" not in fake.sent("reply")[-1]

    story.at = story.state["curate-lane-a"].wait.deadline
    assert story("deadline.fired", "curate-lane-a", deadline=story.at) == []
    assert not story.state[root_id].folded
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [root_id]}) is not None
    assert story("curated", "lane-a", fold=[root_id]) == []
    assert not story.state[root_id].folded

    wd_effs = story(
        "say", ask, doc={"blocks": [{"kind": "text", "text": "Same thread note."}]}, to=root_id, withdraws=root_id
    )
    f2_id = next(e.data["post"] for e in wd_effs if e.kind == "publish")
    await drain_publishes(story, wd_effs)
    assert not story.state[root_id].folded and story.state[root_id].cover is None

    story.at = story.state["curate-lane-a"].wait.deadline
    cur_effs = story("deadline.fired", "curate-lane-a", deadline=story.at)
    assert [e.data["thread"] for e in cur_effs] == [reduce.thread_key(root)]
    ctx, qs = curate.ask(story.state, cur_effs[0].data)
    assert list(ctx["posts"]) == [f1_id, f2_id] and list(qs) == [f1_id]
    ans = curate.picked(story.state, cur_effs[0].data, {f1_id: f2_id})
    assert ans == {"fold": [f1_id], "covers": {f1_id: f2_id}}
    fold_effs = story("judge.answered", "curate-lane-a", question="curate", **ans)
    await drain_publishes(story, fold_effs)
    assert not story.state[root_id].folded and story.state[f1_id].folded is True and story.state[f1_id].cover == f2_id

    ans_effs = story("decision.answered", dec_id, answer="Wait for Friday")
    await drain_publishes(story, ans_effs)
    edited_card = json.loads(flag(fake.sent("edit")[-1], "--blocks"))
    assert "✅ *Wait for Friday*" in texts(edited_card)
    assert actions(edited_card) == [(f"ccu:{dec_id}:undo", "Undo")]

    story.at += 1
    later_effs = story(
        "say", ask, doc={"title": "Final summary", "blocks": [{"kind": "text", "text": "All wrapped up."}]}, apart=True
    )
    later_id = next(e.data["post"] for e in later_effs if e.kind == "publish")
    await drain_publishes(story, later_effs)
    legit_fold = story("curated", "lane-a", fold=[root_id], covers={root_id: later_id})
    assert legit_fold == [Effect("publish", {"post": root_id})]
    await drain_publishes(story, legit_fold)
    assert story.state[root_id].folded is True and story.state[root_id].cover == later_id
    folded_root_blocks = json.loads(flag(fake.sent("edit")[-1], "--blocks"))
    assert folded_root_blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": story.state[later_id].ref, "text": "a later post covers it"},
    ]


@pytest.mark.anyio
async def test_replacing_already_threaded_open_card_relocates_to_root_without_duplicates(fake: Fake) -> None:
    from cc_unichat import curate
    from cc_unichat.model import Decision
    from cc_unichat.spend import BUDGET, DEFAULT

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Decide rollout window")
    ask = f"ask-{story.state.seq}"

    root_effs = story("say", ask, doc={"title": "Rollout status", "blocks": [{"kind": "text", "text": "Ready."}]})
    root_id = next(e.data["post"] for e in root_effs if e.kind == "publish")
    await drain_publishes(story, root_effs)
    root = story.state[root_id]

    dec_effs = story("decide", ask, doc=QUESTION)
    dec_id, old_card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story.state = story.state.put(replace(story.state[old_card_id], to=root.ref, broadcast=False))
    await drain_publishes(story, dec_effs)
    old_card = story.state[old_card_id]
    assert old_card.to == root.ref and old_card.broadcast is False and old_card.ref is not None

    f1_effs = story("say", ask, doc={"blocks": [{"kind": "text", "text": "Details added in thread."}]}, to=root_id)
    await drain_publishes(story, f1_effs)
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [root_id]}) is not None

    updated = {**QUESTION, "title": "Ship today or wait for Friday? (updated)"}
    sends_before = len(fake.sent("send"))
    edits_before = len(fake.sent("edit"))
    reloc_effs = story("decide", ask, doc=updated, replaces=dec_id, apart=True)
    new_card_id = f"post-{story.state.seq}"
    assert [e.data["post"] for e in reloc_effs if e.kind == "publish"] == [new_card_id]
    assert not story.state[old_card_id].folded and len(fake.sent("edit")) == edits_before
    await drain_publishes(story, reloc_effs)

    assert [d.id for d in story.state.of(Decision)] == [dec_id]
    assert len(fake.sent("send")) == sends_before + 1
    root_send = fake.sent("send")[-1]
    assert root_send[:3] == ("send", "--channel", "C1")
    assert not any(f in root_send for f in ("reply", "--url", "--broadcast"))
    new_card = story.state[new_card_id]
    assert new_card.about == dec_id and new_card.to is None and new_card.broadcast is False and not new_card.folded
    assert "thread_ts=" not in (new_card.ref or "")
    assert actions(json.loads(flag(root_send, "--blocks")))[:2] == [
        (f"ccu:{dec_id}:0", "Ship today"),
        (f"ccu:{dec_id}:1", "Wait for Friday"),
    ]

    old_after = story.state[old_card_id]
    assert old_after.folded is True and old_after.cover == new_card_id
    old_edits = [call for call in fake.sent("edit") if flag(call, "--url") == old_card.ref]
    final_old_blocks = json.loads(flag(old_edits[-1], "--blocks"))
    assert not any(b["type"] == "actions" or "accessory" in b for b in flat_blocks(final_old_blocks))
    assert final_old_blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": new_card.ref, "text": "a later post covers it"},
    ]

    live_dec_posts = [p for p in story.state.of(Post) if p.about == dec_id and not (p.gone or p.folded)]
    assert [p.id for p in live_dec_posts] == [new_card_id]
    assert curate.refused(story.state.subjects, "lane-a", {"fold": [root_id]}) is not None
    assert not story.state[root_id].folded

    sends_after_reloc = len(fake.sent("send"))
    updated2 = {**QUESTION, "title": "Ship today or wait for Friday? (v3)"}
    repeat_apart = story("decide", ask, doc=updated2, replaces=dec_id, apart=True)
    await drain_publishes(story, repeat_apart)
    updated3 = {**QUESTION, "title": "Ship today or wait for Friday? (v4)"}
    repeat_plain = story("decide", ask, doc=updated3, replaces=dec_id)
    await drain_publishes(story, repeat_plain)
    assert len(fake.sent("send")) == sends_after_reloc
    live_dec_posts = [p for p in story.state.of(Post) if p.about == dec_id and not (p.gone or p.folded)]
    assert [p.id for p in live_dec_posts] == [new_card_id]
    root_edits = [call for call in fake.sent("edit") if flag(call, "--url") == new_card.ref]
    assert actions(json.loads(flag(root_edits[-1], "--blocks")))[:2] == [
        (f"ccu:{dec_id}:0", "Ship today"),
        (f"ccu:{dec_id}:1", "Wait for Friday"),
    ]

    ans_effs = story("decision.answered", dec_id, answer="Ship today")
    await drain_publishes(story, ans_effs)
    root_ans = [call for call in fake.sent("edit") if flag(call, "--url") == new_card.ref][-1]
    assert "✅ *Ship today*" in texts(json.loads(flag(root_ans, "--blocks")))
    assert actions(json.loads(flag(root_ans, "--blocks"))) == [(f"ccu:{dec_id}:undo", "Undo")]
    old_ans = [call for call in fake.sent("edit") if flag(call, "--url") == old_card.ref][-1]
    assert not any(
        b["type"] == "actions" or "accessory" in b for b in flat_blocks(json.loads(flag(old_ans, "--blocks")))
    )


@pytest.mark.anyio
async def test_replacing_legacy_broadcast_card_without_apart_relocates_to_root_and_preserves_controls_across_retries(
    fake: Fake,
) -> None:
    from cc_unichat.spend import BUDGET, DEFAULT

    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Decide schema")
    ask = f"ask-{story.state.seq}"

    root_effs = story("say", ask, doc={"title": "Schema status", "blocks": [{"kind": "text", "text": "Drafted."}]})
    root_id = next(e.data["post"] for e in root_effs if e.kind == "publish")
    await drain_publishes(story, root_effs)
    root = story.state[root_id]

    dec_effs = story("decide", ask, doc=QUESTION)
    dec_id, old_card_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story.state = story.state.put(replace(story.state[old_card_id], to=root.ref, broadcast=True))
    await drain_publishes(story, dec_effs)
    old_card = story.state[old_card_id]
    assert old_card.to == root.ref and old_card.broadcast is True and "thread_ts=" in (old_card.ref or "")

    # Plain --replaces (without --apart) STILL relocates legacy broadcast to an actual channel-root post.
    updated = {**QUESTION, "title": "Ship today or wait for Friday? (root)"}
    sends_before, replies_before = len(fake.sent("send")), len(fake.sent("reply"))
    reloc_effs = story("decide", ask, doc=updated, replaces=dec_id)
    root_card_id = f"post-{story.state.seq}"
    assert [e.data["post"] for e in reloc_effs if e.kind == "publish"] == [root_card_id]
    assert not story.state[old_card_id].folded
    await drain_publishes(story, reloc_effs)

    assert len(fake.sent("send")) == sends_before + 1 and len(fake.sent("reply")) == replies_before
    root_send = fake.sent("send")[-1]
    assert root_send[:3] == ("send", "--channel", "C1")
    assert not any(f in root_send for f in ("reply", "--url", "--broadcast"))
    assert actions(json.loads(flag(root_send, "--blocks")))[:2] == [
        (f"ccu:{dec_id}:0", "Ship today"),
        (f"ccu:{dec_id}:1", "Wait for Friday"),
    ]
    assert story.state[root_card_id].to is None and story.state[root_card_id].broadcast is False
    assert "thread_ts=" not in (story.state[root_card_id].ref or "")
    assert story.state[old_card_id].folded is True and story.state[old_card_id].cover == root_card_id

    # Repeat replace redraws the active root in place with no new channel send.
    sends_after = len(fake.sent("send"))
    again = story("decide", ask, doc={**QUESTION, "title": "Ship today? (v2)"}, replaces=dec_id)
    await drain_publishes(story, again)
    assert len(fake.sent("send")) == sends_after
    assert [p.id for p in story.state.of(Post) if p.about == dec_id and not (p.gone or p.folded)] == [root_card_id]

    # Retry & refusal: old controls stay live until confirmed delivery of the replacement root.
    retry_story = Story()
    retry_story("budget.configured", BUDGET, **DEFAULT)
    retry_story("lane.configured", "lane-a", channel="C1")
    retry_story("lane.asked", "lane-a", text="Retry relocation")
    r_ask = f"ask-{retry_story.state.seq}"
    r_root_effs = retry_story("say", r_ask, doc={"blocks": [{"kind": "text", "text": "Root update."}]})
    r_root_id = next(e.data["post"] for e in r_root_effs if e.kind == "publish")
    await drain_publishes(retry_story, r_root_effs)
    r_dec_effs = retry_story("decide", r_ask, doc=QUESTION)
    r_dec_id, r_old_id = f"dec-{retry_story.state.seq}", f"post-{retry_story.state.seq}"
    retry_story.state = retry_story.state.put(
        replace(retry_story.state[r_old_id], to=retry_story.state[r_root_id].ref, broadcast=False)
    )
    await drain_publishes(retry_story, r_dec_effs)

    reloc = retry_story("decide", r_ask, doc=updated, replaces=r_dec_id)
    r_new_id = f"post-{retry_story.state.seq}"
    assert [e.data["post"] for e in reloc if e.kind == "publish"] == [r_new_id]
    assert not retry_story.state[r_old_id].folded

    # Permanent refusal keeps old card live with its actionable controls.
    retry_story(
        "effect.failed", "fail-1", kind="publish", error="SlackRefused('invalid_blocks')", refused={"post": r_new_id}
    )
    assert not retry_story.state[r_old_id].folded and retry_story.state[r_new_id].ref is None

    # A fixed replace reuses r_new_id, survives transient retry, and retires r_old_id ONLY after delivery confirms.
    fixed = retry_story("decide", r_ask, doc={**QUESTION, "title": "Fixed?"}, replaces=r_dec_id)
    assert [e.data["post"] for e in fixed if e.kind == "publish"] == [r_new_id]
    assert not retry_story.state[r_old_id].folded
    first_try = await slack.published("r1", fixed[0], retry_story.state)
    retried = retry_story("deadline.fired", r_new_id, deadline=retry_story.state[r_new_id].wait.deadline)
    assert not retry_story.state[r_old_id].folded
    await slack.published("r2", retried[0], retry_story.state)
    assert [flag(call, "--request-key") for call in fake.sent("send")[-2:]] == [f"0-{r_new_id}", f"0-{r_new_id}"]
    retire = retry_story(*first_try[:2], **first_try[2])
    assert [e.data["post"] for e in retire if e.kind == "publish"] == [r_old_id]
    assert retry_story.state[r_old_id].folded is True and retry_story.state[r_old_id].cover == r_new_id
    assert [p.id for p in retry_story.state.of(Post) if p.about == r_dec_id and not (p.gone or p.folded)] == [r_new_id]
    await drain_publishes(retry_story, retire)
    folded_old = await Slack(fake, Path("/tmp")).draw(retry_story.state[r_old_id], retry_story.state)
    assert folded_old.blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": retry_story.state[r_new_id].ref, "text": "a later post covers it"},
    ]


@pytest.mark.anyio
async def test_actual_top_level_transport_sends_root_with_buttons_for_all_actionable_decisions_and_keeps_normal_replies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cc_unichat import changes, spend

    calls: list[tuple[str, ...]] = []

    async def fake_spawned(*argv: str, stdin: str | None = None, warned: bool = False) -> tuple[int, str]:
        calls.append(argv)
        if argv[:3] == ("cc-slack", "card", "render"):
            return 0, json.dumps({"blocks": rendered("pr-card")})
        if argv[:3] == ("cc-slack", "transport", "send"):
            return 0, json.dumps({"permalink": f"https://acme.slack.com/archives/C1/p1700000000{len(calls):06d}"})
        if argv[:3] == ("cc-slack", "transport", "reply"):
            found = reduce.PERMALINK.search(flag(argv, "--url"))
            assert found is not None
            ch, ts = found[1], f"{found[3]}.{found[4]}" if found[3] else f"{found[2][:-6]}.{found[2][-6:]}"
            url = f"https://acme.slack.com/archives/{ch}/p1700000000{len(calls):06d}?thread_ts={ts}&cid={ch}"
            return 0, json.dumps({"permalink": url})
        return 0, "{}"

    monkeypatch.setattr(changes, "spawned", fake_spawned)

    def assert_top_level_with_buttons(call: tuple[str, ...], dec_id: str) -> None:
        assert call[:5] == ("cc-slack", "transport", "send", "--channel", "C1")
        assert not any(tok in call for tok in ("reply", "--url", "--broadcast", "--thread-ts", "thread_ts"))
        blks = json.loads(flag(call, "--blocks"))
        acts = actions(blks)
        assert any(aid.startswith(f"ccu:{slack.wire(dec_id)}:") for aid, _ in acts), acts

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("budget.configured", spend.BUDGET, **spend.DEFAULT)
    story("owner.said", thread, text="ship the release", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")

    # 1. Implicit decision from threaded ask -> top-level channel send with buttons.
    dec_effs = story("decide", "ask-2", doc=QUESTION)
    dec_id, dec_post = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    await drain_publishes(story, dec_effs)
    assert_top_level_with_buttons(calls[-1], dec_id)
    assert "thread_ts=" not in (story.state[dec_post].ref or "")

    # 2. Normal reply to the threaded ask -> STILL transport reply into thread (no broadcast).
    say_effs = story("say", "ask-2", doc={"blocks": [{"kind": "text", "text": "Working on it."}]})
    await drain_publishes(story, say_effs)
    assert calls[-1][:5] == ("cc-slack", "transport", "reply", "--url", thread)
    assert "--broadcast" not in calls[-1]

    # 3. Explicit discussion reply about the decision -> replies under the root card, never folds or takes over it.
    note_effs = story("say", dec_id, doc={"blocks": [{"kind": "text", "text": "Context on {dec-4|this choice}."}]})
    await drain_publishes(story, note_effs)
    assert calls[-1][:5] == ("cc-slack", "transport", "reply", "--url", story.state[dec_post].ref)
    assert "--broadcast" not in calls[-1] and not story.state[dec_post].folded

    # 4. Approval PR card on threaded ask -> top-level channel send with Merge/Hold buttons.
    story("task", "ask-2", brief="open pr")
    task_run = f"run-{story.state.seq}"
    pr = "o/r#7"
    story("change.reported", pr, run=task_run, head=ONE["head"])
    story(
        "change.read",
        pr,
        asked=ONE["head"],
        head=ONE["head"],
        title=ONE["title"],
        body="",
        state="open",
        base="main",
        branch="fix",
        files=["a.py"],
        comments=[],
        checks={"ci": "success"},
    )
    app_effs = story("change.graded", pr, head=ONE["head"], read=ONE["head"], kind=None, verdict="green")
    app_id = f"{pr}@{ONE['head'][:7]}"
    await drain_publishes(story, app_effs)
    assert_top_level_with_buttons(calls[-1], app_id)
    app_post = next(p for p in story.state.of(Post) if p.about == app_id and not p.folded)
    assert app_post.to is None and app_post.broadcast is False and "thread_ts=" not in (app_post.ref or "")

    # 5. PastQueue decision on threaded ask -> top-level channel send with buttons.
    pq_effs = story("change.reported", pr, head=ONE["head"], past_queue="blocks hotfix")
    pq_id = f"{pr}@{ONE['head'][:7]}.past"
    await drain_publishes(story, pq_effs)
    assert_top_level_with_buttons(calls[-1], pq_id)
    pq_post = next(p for p in story.state.of(Post) if p.about == pq_id and not p.folded)
    assert pq_post.to is None and pq_post.broadcast is False and "thread_ts=" not in (pq_post.ref or "")

    # 6. Raise spend-ceiling decision on threaded ask -> top-level channel send with buttons.
    story("run.ended", task_run, outcome="ok", dollars=spend.DEFAULT["ceilings"]["2"])
    raise_effs = story("task", "ask-2", brief="blocked by spend")
    raise_dec = next(d for d in story.state.of(spend.Raise))
    await drain_publishes(story, raise_effs)
    assert_top_level_with_buttons(calls[-1], raise_dec.id)
    raise_post = next(p for p in story.state.of(Post) if p.about == raise_dec.id and not p.folded)
    assert raise_post.to is None and raise_post.broadcast is False and "thread_ts=" not in (raise_post.ref or "")

    # 7. Resurface of a live root edits it IN PLACE (no extra send or stub).
    sends_before = sum(1 for c in calls if c[:3] == ("cc-slack", "transport", "send"))
    due = story.state[dec_id].wait.deadline
    story.at = due
    nudge_effs = story("deadline.fired", dec_id, deadline=due)
    assert [e.data["post"] for e in nudge_effs if e.kind == "publish"] == [dec_post]
    await drain_publishes(story, nudge_effs)
    assert sum(1 for c in calls if c[:3] == ("cc-slack", "transport", "send")) == sends_before
    assert calls[-1][:5] == ("cc-slack", "transport", "edit", "--url", story.state[dec_post].ref)
    assert any(
        aid.startswith(f"ccu:{slack.wire(dec_id)}:") for aid, _ in actions(json.loads(flag(calls[-1], "--blocks")))
    )

    # 8. Resurface of a legacy threaded/broadcast-only card sends ONE true root with buttons, retires old on delivery,
    # and subsequent reminders edit the new root in place.
    leg_effs = story("decide", "ask-2", doc={**QUESTION, "title": "Legacy threaded?"})
    leg_dec, leg_old = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story.state = story.state.put(replace(story.state[leg_old], to=thread, broadcast=True))
    await drain_publishes(story, leg_effs)
    assert "thread_ts=" in (story.state[leg_old].ref or "")
    leg_due = story.state[leg_dec].wait.deadline
    story.at = leg_due
    leg_nudge = story("deadline.fired", leg_dec, deadline=leg_due)
    leg_root = next(e.data["post"] for e in leg_nudge if e.kind == "publish")
    assert leg_root != leg_old and not story.state[leg_old].folded
    retire_effs = await run(story, leg_nudge[0])
    assert_top_level_with_buttons(calls[-1], leg_dec)
    assert [e.data["post"] for e in retire_effs if e.kind == "publish"] == [leg_old]
    await drain_publishes(story, retire_effs)
    assert story.state[leg_old].folded is True and story.state[leg_old].cover == leg_root
    sends_after_reloc = sum(1 for c in calls if c[:3] == ("cc-slack", "transport", "send"))
    calls_after_reloc = len(calls)
    leg_due2 = story.state[leg_dec].wait.deadline
    story.at = leg_due2
    leg_nudge2 = story("deadline.fired", leg_dec, deadline=leg_due2)
    assert [e.data["post"] for e in leg_nudge2 if e.kind == "publish"] == [leg_root]
    await drain_publishes(story, leg_nudge2)
    assert sum(1 for c in calls if c[:3] == ("cc-slack", "transport", "send")) == sends_after_reloc
    assert len(calls) == calls_after_reloc  # identical reminder digest skips redundant Slack edit
    leg_upd = story("decide", "ask-2", doc={**QUESTION, "title": "Legacy threaded? (updated)"}, replaces=leg_dec)
    assert [e.data["post"] for e in leg_upd if e.kind == "publish"] == [leg_root]
    await drain_publishes(story, leg_upd)
    assert sum(1 for c in calls if c[:3] == ("cc-slack", "transport", "send")) == sends_after_reloc
    assert calls[-1][:5] == ("cc-slack", "transport", "edit", "--url", story.state[leg_root].ref)


@pytest.mark.anyio
async def test_valid_cover_narrow_decision_exception_wrong_decision_approval_resurface_and_chained_guard(
    fake: Fake,
) -> None:
    from cc_unichat import spend

    story = Story()
    story("budget.configured", spend.BUDGET, **spend.DEFAULT)
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Rollout checks")
    ask = f"ask-{story.state.seq}"

    r0_effs = story("say", ask, doc={"blocks": [{"kind": "text", "text": "Root 0"}]})
    r0 = next(e.data["post"] for e in r0_effs if e.kind == "publish")
    await drain_publishes(story, r0_effs)

    r1_effs = story("say", ask, doc={"blocks": [{"kind": "text", "text": "Root 1"}]})
    r1 = next(e.data["post"] for e in r1_effs if e.kind == "publish")
    await drain_publishes(story, r1_effs)

    reply_effs = story("say", ask, doc={"blocks": [{"kind": "text", "text": "Thread reply under r1"}]}, to=r1)
    reply_id = next(e.data["post"] for e in reply_effs if e.kind == "publish")
    await drain_publishes(story, reply_effs)

    # Legacy broadcast decision card in r1's thread.
    d1_effs = story("decide", ask, doc=QUESTION)
    d1, c1_old = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story.state = story.state.put(replace(story.state[c1_old], to=story.state[r1].ref, broadcast=True))
    await drain_publishes(story, d1_effs)

    # A second distinct decision at channel root.
    d2_effs = story("decide", ask, doc={**QUESTION, "title": "Second choice?"})
    c2_root = f"post-{story.state.seq}"
    await drain_publishes(story, d2_effs)

    # Discussion note on d1 (no options) is not a decision card.
    note_effs = story("say", d1, doc={"blocks": [{"kind": "text", "text": "Extra note."}]})
    note_id = next(e.data["post"] for e in note_effs if e.kind == "publish")
    await drain_publishes(story, note_effs)

    r2_effs = story("say", ask, doc={"blocks": [{"kind": "text", "text": "Root 2"}]})
    r2 = next(e.data["post"] for e in r2_effs if e.kind == "publish")
    await drain_publishes(story, r2_effs)

    # Wrong-decision, non-card, cross-place and own-reply covers are all rejected.
    assert reduce.valid_cover(story.state, story.state[c1_old], c2_root) is None
    assert reduce.valid_cover(story.state, story.state[c1_old], note_id) is None
    assert reduce.valid_cover(story.state, story.state[r1], c2_root) is None
    assert reduce.valid_cover(story.state, story.state[r1], reply_id) is None
    assert reduce.valid_cover(story.state, story.state[reply_id], r2) is None
    bad_folded = replace(story.state[c1_old], folded=True, cover=c2_root)
    bad_drawn = await Slack(fake, Path("/tmp")).draw(bad_folded, story.state.put(bad_folded))
    assert bad_drawn.blocks[0]["elements"][0]["elements"] == [{"type": "text", "text": "Folded"}]

    # Tidy cover chain respects own-thread guard: r1 hosts hidden open d1, so r0 folds to r1 while r1 stays live.
    story.state, tidy_effs = reduce.tidy(
        story.state, Event(999, story.at, "curated", "lane-a", {}), (r0, r1), {r0: r1, r1: r2}
    )
    assert [e.data["post"] for e in tidy_effs] == [r0]
    assert story.state[r0].folded is True and story.state[r0].cover == r1 and not story.state[r1].folded

    # Narrow exception: confirmed replacement root card of the SAME decision covers legacy threaded card,
    # and subsequent resurface edits that root in place while keeping thread replies and old cover link intact.
    reloc_effs = story("decide", ask, doc={**QUESTION, "title": "First root?"}, replaces=d1)
    c1_root1 = f"post-{story.state.seq}"
    assert reduce.valid_cover(story.state, story.state[c1_old], c1_root1) is None
    await drain_publishes(story, reloc_effs)
    assert reduce.valid_cover(story.state, story.state[c1_old], c1_root1) == c1_root1
    assert story.state[c1_old].folded is True and story.state[c1_old].cover == c1_root1
    assert not story.state[reply_id].folded

    due = story.state[d1].wait.deadline
    story.at = due
    nudge_effs = story("deadline.fired", d1, deadline=due)
    assert [e.data["post"] for e in nudge_effs if e.kind == "publish"] == [c1_root1]
    await drain_publishes(story, nudge_effs)
    assert not story.state[c1_root1].folded and story.state[c1_old].cover == c1_root1
    old_drawn = await Slack(fake, Path("/tmp")).draw(story.state[c1_old], story.state)
    assert old_drawn.blocks[0]["elements"][0]["elements"] == [
        {"type": "text", "text": "Folded: "},
        {"type": "link", "url": story.state[c1_root1].ref, "text": "a later post covers it"},
    ]

    # Once hidden d1 is at root, r1 can fold to r2 and r0's cover forwards to r2.
    cur_effs = story("curated", "lane-a", fold=[r1], covers={r1: r2})
    assert {e.data["post"] for e in cur_effs} == {r1, r0}
    assert story.state[r1].cover == r2 and story.state[r0].cover == r2

    # Legacy threaded Approval card resurface orders post-<id>.<seq> before post-<seq>.<id>, retires the old card on
    # confirmed root delivery, and subsequent resurface edits the new root approval card in place.
    story("task", ask, brief="open pr")
    task_run = f"run-{story.state.seq}"
    pr = "o/r#9"
    story("change.reported", pr, run=task_run, head=ONE["head"])
    story(
        "change.read",
        pr,
        asked=ONE["head"],
        head=ONE["head"],
        title=ONE["title"],
        body="",
        state="open",
        base="main",
        branch="fix",
        files=["a.py"],
        comments=[],
        checks={"ci": "success"},
    )
    app_effs = story("change.graded", pr, head=ONE["head"], read=ONE["head"], kind=None, verdict="green")
    app_id = f"{pr}@{ONE['head'][:7]}"
    app_post1 = next(p for p in story.state.of(Post) if p.about == app_id and not p.folded)
    story.state = story.state.put(replace(app_post1, to=story.state[r2].ref, broadcast=True))
    await drain_publishes(story, app_effs)
    app_due = story.state[app_id].wait.deadline
    story.at = app_due
    app_nudge = story("deadline.fired", app_id, deadline=app_due)
    app_post2 = next(e.data["post"] for e in app_nudge if e.kind == "publish")
    assert not story.state[app_post1.id].folded
    await drain_publishes(story, app_nudge)
    assert story.state[app_post1.id].folded is True and story.state[app_post1.id].cover == app_post2
    assert (
        not story.state[app_post2].folded
        and reduce.valid_cover(story.state, story.state[app_post1.id], app_post2) == app_post2
    )
    app_due2 = story.state[app_id].wait.deadline
    story.at = app_due2
    app_nudge2 = story("deadline.fired", app_id, deadline=app_due2)
    assert [e.data["post"] for e in app_nudge2 if e.kind == "publish"] == [app_post2]


@pytest.mark.anyio
async def test_informational_pr_card_through_say_omits_ack_pause_and_fold_while_preserving_links(
    tmp_path: Path,
) -> None:
    bare_doc = {"blocks": [{"kind": "change", "change": QUEUE.id}]}
    status_doc = {
        "blocks": [
            {"kind": "change", "change": QUEUE.id},
            {"kind": "status", "state": "working", "text": "CI running"},
        ]
    }
    assert cli.check_doc("say", json.dumps(bare_doc)) == bare_doc
    assert cli.check_doc("say", json.dumps(status_doc)) == status_doc

    daemon = Daemon(Log(tmp_path / "log.db"), {})
    daemon.submit("owner.said", ROOT, {"text": "show me the PR", "channel": "C1"})
    daemon.submit("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"})
    daemon.state = daemon.state.put(QUEUE)

    sent_cards: list[dict[str, Any]] = []
    sent_blocks: list[list[dict[str, Any]]] = []
    no_fold = [b for b in rendered("pr-card-info") if b.get("block_id") != "card-fold"]

    async def renderer(*args: str) -> dict[str, Any]:
        if args[:3] == ("card", "render", "--card"):
            card = json.loads(Path(args[3]).read_text())
            sent_cards.append(card)
            if card.get("waits"):
                return {"blocks": rendered("pr-card")}
            has_desc = any(pr.get("description") for pr in card.get("prs", ()))
            return {"blocks": rendered("pr-card-info") if has_desc else no_fold}
        sent_blocks.append(json.loads(flag(args, "--blocks")))
        return {"permalink": f"https://acme.slack.com/archives/C1/p1700000000{len(sent_blocks):06d}"}

    channel = Slack(renderer, tmp_path / "pics")

    # 1. Body-bearing informational PR card through daemon say (emits Ack, Pause, and fold in cc-slack).
    reply = await daemon.respond({"kind": "say", "subject": "ask-1", "data": {"doc": status_doc}})
    assert "refused" not in reply
    post = daemon.state[f"post-{reply['seq']}"]
    outcome = await channel.publish(post, daemon.state)
    assert outcome[0] == "post.published" and outcome[1] == post.id
    assert sent_cards[-1]["status"] == "info"
    assert "options" not in sent_cards[-1] and "waits" not in sent_cards[-1]
    blocks = sent_blocks[-1]
    assert blocks[0]["text"]["text"] == "ℹ️ claim every host in one call"
    assert not [b for b in blocks if b["type"] == "actions"]
    assert "card-tag" not in [b.get("block_id") for b in blocks]
    assert actions(blocks) == [("ccu:open:github-412", "")]
    assert buttons(blocks)[0]["url"] == QUEUE.url
    assert intake.heard("ccu:open:github-412", "") is None
    assert "🚧 CI running" in texts(blocks)

    # 2. Bodyless informational PR card through daemon say (emits Ack and Pause without card-fold).
    bodyless = replace(QUEUE, id="acme/queue#413", number=413, body="")
    daemon.state = daemon.state.put(bodyless)
    reply2 = await daemon.respond(
        {"kind": "say", "subject": "ask-1", "data": {"doc": {"blocks": [{"kind": "change", "change": bodyless.id}]}}}
    )
    assert "refused" not in reply2
    await channel.publish(daemon.state[f"post-{reply2['seq']}"], daemon.state)
    assert not any(pr.get("description") for pr in sent_cards[-1]["prs"])
    assert not [b for b in sent_blocks[-1] if b["type"] == "actions"]
    assert actions(sent_blocks[-1]) == [("ccu:open:github-412", "")]

    # 3. Informational PR card posted via say about an open or answered Decision never inherits decision controls.
    dec_doc = {
        "title": "Ship today?",
        "blocks": [{"kind": "options", "options": [{"label": "Ship today"}, {"label": "Wait for Friday"}]}],
    }
    dec_reply = await daemon.respond({"kind": "decide", "subject": "ask-1", "data": {"doc": dec_doc, "opens": True}})
    assert "refused" not in dec_reply
    dec_id = f"dec-{dec_reply['seq']}"
    say_open = await daemon.respond({"kind": "say", "subject": dec_id, "data": {"doc": bare_doc}})
    assert "refused" not in say_open
    await channel.publish(daemon.state[f"post-{say_open['seq']}"], daemon.state)
    assert sent_blocks[-1][0]["text"]["text"] == "ℹ️ claim every host in one call"
    assert actions(sent_blocks[-1]) == [("ccu:open:github-412", "")]
    daemon.submit("decision.answered", dec_id, {"answer": "Wait for Friday"})
    say_ans = await daemon.respond({"kind": "say", "subject": dec_id, "data": {"doc": bare_doc}})
    assert "refused" not in say_ans
    await channel.publish(daemon.state[f"post-{say_ans['seq']}"], daemon.state)
    assert sent_blocks[-1][0]["text"]["text"] == "ℹ️ claim every host in one call"
    assert actions(sent_blocks[-1]) == [("ccu:open:github-412", "")]


def test_pr_card_rebind_omits_ack_pause_fold_only_without_decision_and_fails_closed() -> None:
    head = ONE["head"]
    # Decision PR card preserves links, head-bound wait/other controls, and working Explain.
    dec_blocks = rebind(rendered("pr-card"), DECISION, head, "CI is green", {})
    assert actions(dec_blocks)[0] == ("ccu:open:github-412", "")
    wait0 = next(json.loads(v) for a, v in actions(dec_blocks) if a == f"ccu:{DECISION}:0")
    assert wait0 == {"label": "Merge", "head": head}
    other = next(json.loads(v) for a, v in actions(dec_blocks) if a == f"ccu:other:{DECISION}")
    assert other["id"] == DECISION and other["head"] == head
    explain_val = next(v for a, v in actions(dec_blocks) if a == f"ccu:explain:{DECISION}")
    assert intake.heard(f"ccu:explain:{DECISION}", explain_val) == ("decision.explain", DECISION, {})

    # Decision PR card with no decision refuses wait/other controls (fail-closed).
    with pytest.raises(SlackRefused):
        rebind(rendered("pr-card"), None, head, "", {})

    # Decision PR card still refuses Ack, Pause, and fold (fail-closed).
    for action_id in ("cc-slack-card:ack", "cc-slack-card:pause", "cc-slack-card:fold"):
        card = [{"type": "actions", "elements": [{"type": "button", "action_id": action_id, "value": "x"}]}]
        with pytest.raises(SlackRefused):
            rebind(card, DECISION, head, "", {})

    # Informational PR card omits Ack/Pause/fold in actions blocks while preserving links in the same actions block.
    mixed = [
        {
            "type": "actions",
            "block_id": "card-actions",
            "elements": [
                {"type": "button", "action_id": "cc-slack-card:ack", "value": "Ack"},
                {"type": "button", "action_id": "cc-slack-card:pause", "value": "Pause"},
                {"type": "button", "action_id": "cc-slack-card:link:docs", "url": "https://example.com/docs"},
            ],
        }
    ]
    kept = rebind(mixed, None, head, "", {})
    assert actions(kept) == [("ccu:open:docs", "")] and kept[0]["elements"][0]["url"] == "https://example.com/docs"

    # Informational PR card refuses genuine action controls and unknown/malformed controls (fail-closed).
    refused_info = [
        ("cc-slack-card:wait:0:dec-7", json.dumps({"label": "Merge"})),
        ("cc-slack-card:other:dec-7", json.dumps({"label": "Other"})),
        ("cc-slack-card:opt:0", "Merge"),
        ("cc-slack-card:ask:a1", json.dumps({"label": "Yes"})),
        ("cc-slack-card:row:0:r1", json.dumps({"label": "Pick"})),
        ("cc-slack-card:undo:dec-7", "Undo"),
        ("cc-slack-card:new:x", "x"),
        ("cc-slack-card:ack:extra", "Ack"),
        ("cc-slack-card:pause:extra", "Pause"),
        ("cc-slack-card:fold:extra", "Explain more"),
        ("ack", "Ack"),
        ("pause", "Pause"),
        ("fold", "Explain more"),
        ("link:github-412", ""),
    ]
    for action_id, value in refused_info:
        card = [{"type": "actions", "elements": [{"type": "button", "action_id": action_id, "value": value}]}]
        with pytest.raises(SlackRefused):
            rebind(card, None, head, "", {})
        if action_id not in ("cc-slack-card:wait:0:dec-7", "cc-slack-card:other:dec-7"):
            with pytest.raises(SlackRefused):
                rebind(card, DECISION, head, "", {})

    # Ack/Pause/fold/explain placed in a section accessory must also fail closed rather than setting accessory=None.
    for action_id in ("cc-slack-card:ack", "cc-slack-card:pause", "cc-slack-card:fold", "cc-slack-card:explain:dec-7"):
        section = [
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": "PR"},
                "accessory": {"type": "button", "action_id": action_id, "value": "x"},
            }
        ]
        with pytest.raises(SlackRefused):
            rebind(section, None, head, "", {})


def test_marked_and_uncovered_bound_across_drives_and_old_snapshots_without_history_walk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def text_doc(text: str) -> dict[str, Any]:
        return {"blocks": [{"kind": "text", "text": text}]}

    def mk_post(id: str, about: str, raw_doc: dict[str, Any], at: float, ref: str | None = None, **kw: Any) -> Post:
        return Post(id=id, wait=OWNER if ref is None else None, about=about, channel="C1", doc=raw_doc, at=at, ref=ref, **kw)

    def make_drive(tag: str) -> State:
        items: list[Any] = [
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Ask(id="ask-1", wait=OWNER, words="ship", source="web/1", lane="lane-a"),
        ]
        for i in range(60):
            did, pid = f"dec-{tag}-{i}", f"post-{tag}-{i}"
            items.extend(
                (
                    Decision(id=did, wait=None, ask="ask-1", lane="lane-a", doc=QUESTION, closed=f"old {i}", closed_at=1.0),
                    mk_post(pid, "ask-1", text_doc(f"See {{{did}|h}}"), 1.0, f"{ROOT}{tag}h{i}"),
                    mk_post(f"post-fold-{tag}-{i}", "ask-1", text_doc("old"), 0.5, f"{ROOT}{tag}f{i}", folded=True, cover=pid),
                )
            )
        items.extend(
            (
                Decision(id="dec-open", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION),
                mk_post("post-open-card", "dec-open", QUESTION, 1.0, f"{ROOT}{tag}1"),
                mk_post("post-ref", "ask-1", text_doc("Call: {dec-open|ship day}"), 1.0, f"{ROOT}{tag}2"),
                pages.Page(id="page-ref", wait=None, about="dec-open", lane="lane-a", title="Notes", at=1.0),
                mk_post("post-page", "page-ref", text_doc("Page link"), 1.0, f"{ROOT}{tag}3"),
                Decision(id="dec-next", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION),
                mk_post("post-next", "dec-next", QUESTION, 2.0),
                Decision(
                    id="dec-old",
                    wait=None,
                    ask="ask-1",
                    lane="lane-a",
                    doc=QUESTION,
                    closed="Use {dec-next|next}",
                    closed_at=1.0,
                ),
                mk_post("post-old", "dec-old", QUESTION, 1.0, f"{ROOT}{tag}4"),
                changes.Change(
                    id=f"acme/{tag}#1",
                    wait=None,
                    repo=f"acme/{tag}",
                    number=1,
                    ask="ask-1",
                    lane="lane-a",
                    head="a" * 40,
                    active=1.0,
                    approval="dec-next",
                ),
                changes.Approval(
                    id="app-old",
                    wait=None,
                    ask="ask-1",
                    lane="lane-a",
                    doc=QUESTION,
                    change=f"acme/{tag}#1",
                    closed="replaced",
                    closed_at=1.0,
                ),
                mk_post("post-app-old", "app-old", QUESTION, 1.0, f"{ROOT}{tag}a"),
                mk_post("post-cover", "ask-1", text_doc("cover"), 2.0, f"{ROOT}{tag}5"),
                mk_post("post-covered", "ask-1", text_doc("covered"), 1.0, f"{ROOT}{tag}6", folded=True, cover="post-cover"),
            )
        )
        return replace(State().put(*items), seq=100)

    drive_a, drive_b = make_drive("a"), make_drive("b")

    def fail_scan(*_: Any, **__: Any) -> Any:
        raise AssertionError("unrelated history traversed")

    parsed_docs: list[Any] = []
    real_doc_refs = doc.doc_refs
    monkeypatch.setattr(State, "of", fail_scan)
    monkeypatch.setattr(slack, "trail", fail_scan)
    monkeypatch.setattr(doc, "doc_refs", lambda raw: parsed_docs.append(raw) or real_doc_refs(raw))

    s1 = drive_a.put(replace(drive_a["dec-open"], wait=None, answer="Ship today"))
    after1, effs1 = slack.marked(drive_a, s1, Event(101, 2.0, "decision.answered", "dec-open", {}), [])
    assert {e.data["post"] for e in effs1 if e.kind == "publish"} == {"post-ref", "post-page"}
    assert parsed_docs == []

    b1 = drive_b.put(replace(drive_b["dec-open"], wait=None, answer="Ship today"))
    _, effs_b1 = slack.marked(drive_b, b1, Event(101, 2.0, "decision.answered", "dec-open", {}), [])
    assert {e.data["post"] for e in effs_b1 if e.kind == "publish"} == {"post-ref", "post-page"}
    assert parsed_docs == []

    base2 = replace(after1, seq=101)
    s2 = base2.put(replace(base2["post-next"], wait=None, ref=f"{ROOT}7"))
    after2, effs2 = slack.marked(base2, s2, Event(102, 3.0, "post.published", "post-next", {}), [])
    assert {e.data["post"] for e in effs2 if e.kind == "publish"} == {"post-old", "post-app-old"}

    base3 = replace(after2, seq=102)
    s3 = base3.put(replace(base3["post-cover"], folded=True, cover="post-next"))
    after3, effs3 = slack.uncovered(base3, s3, Event(103, 4.0, "curated", "lane-a", {}), [])
    assert {e.data["post"] for e in effs3 if e.kind == "publish"} == {"post-covered"}
    assert after3["post-covered"].folded is False and after3["post-covered"].cover is None

    base4 = replace(after3, seq=103)
    assert base4.changed(base4) == []
    assert slack.uncovered(base4, base4, Event(104, 5.0, "ping", "lane-a", {}), [])[1] == []
    assert slack.marked(base4, base4, Event(104, 5.0, "ping", "lane-a", {}), [])[1] == []
    assert slack.marked(drive_b, drive_b, Event(104, 5.0, "ping", "lane-a", {}), [])[1] == []

    reopened = replace(base4["dec-open"], wait=OWNER, answer=None)
    detached = State({**base4.subjects, "dec-open": reopened}, seq=base4.seq)
    assert detached.changed(base4) == ["dec-open"]
    _, effs4 = slack.marked(base4, detached, Event(105, 6.0, "decision.undone", "dec-open", {}), [])
    assert {e.data["post"] for e in effs4 if e.kind == "publish"} == {"post-ref", "post-page"}


@pytest.mark.anyio
async def test_seven_cross_drive_answers_refresh_nine_posts_once_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = Fake()
    channel = Slack(fake, tmp_path / "pics")
    dec_owners = {f"dec-{i}": ("ask-a" if i <= 4 else "ask-b") for i in range(1, 8)}
    dec_lanes = {"ask-a": ("lane-a", "C1"), "ask-b": ("lane-b", "C2"), "ask-c": ("lane-c", "C3"), "ask-d": ("lane-d", "C4")}
    ref_specs = [
        ("post-ref-1", "ask-b", "dec-1"),
        ("post-ref-2", "ask-b", "dec-1"),
        ("post-ref-3", "ask-b", "dec-2"),
        ("post-ref-4", "ask-b", "dec-3"),
        ("post-ref-5", "ask-b", "dec-4"),
        ("post-ref-6", "ask-c", "dec-5"),
        ("post-ref-7", "ask-c", "dec-5"),
        ("post-ref-8", "ask-c", "dec-6"),
        ("post-ref-9", "ask-c", "dec-7"),
    ]
    items: list[Any] = []
    for aid, (lid, ch) in dec_lanes.items():
        items.extend(
            (
                Lane(id=lid, wait=OWNER, channel=ch, asks=frozenset({aid})),
                Ask(id=aid, wait=OWNER, words=f"goal {aid}", source=f"web/{aid}", lane=lid),
                Task(id=f"task-{aid}", wait=None, ask=aid, lane=lid, brief="w", outcome="ok", needs={"node": "work"}),
            )
        )
    for did, aid in dec_owners.items():
        lid, ch = dec_lanes[aid]
        qdoc = QUESTION | {"title": f"Choice for {did}?"}
        items.extend(
            (
                Decision(id=did, wait=OWNER, ask=aid, lane=lid, doc=qdoc),
                Post(id=f"post-{did}", wait=OWNER, about=did, channel=ch, doc=qdoc, at=1.0),
            )
        )
    for pid, aid, did in ref_specs:
        ch = dec_lanes[aid][1]
        rdoc = {"blocks": [{"kind": "text", "text": f"Waiting on {{{did}|call {did}}}."}]}
        items.append(Post(id=pid, wait=OWNER, about=aid, channel=ch, doc=rdoc, at=2.0))
    unrel_ids = [f"post-unrel-{aid}" for aid in dec_lanes]
    for aid, pid in zip(dec_lanes, unrel_ids):
        ch = dec_lanes[aid][1]
        items.append(Post(id=pid, wait=OWNER, about=aid, channel=ch, doc={"blocks": [{"kind": "text", "text": f"Note {aid}."}]}, at=2.0))
    items.append(
        Post(
            id="post-folded-b",
            wait=None,
            about="ask-b",
            channel="C2",
            doc={"blocks": [{"kind": "text", "text": "Old {dec-1|call dec-1}."}]},
            at=1.5,
            ref=f"{ROOT}fold",
            drawn="old/fold",
            folded=True,
            cover="post-unrel-ask-b",
        )
    )
    legacy_state = replace(State().put(*items), seq=20)
    card_ids = [f"post-dec-{i}" for i in range(1, 8)]
    ref_ids = [pid for pid, _, _ in ref_specs]
    for pid in (*card_ids, *ref_ids, *unrel_ids):
        _, _, pub = await channel.publish(legacy_state[pid], legacy_state)
        legacy_state = legacy_state.put(replace(legacy_state[pid], wait=None, ref=pub["ref"], drawn=pub["drawn"]))
    assert all(flag(c, "--text").startswith("🙋 ") for c in fake.sent("send")[7:16])

    legacy_path, drives_path = tmp_path / "legacy.db", tmp_path / "drives.db"
    legacy = Log(legacy_path)
    legacy.db.execute("begin immediate")
    with legacy.db:
        legacy.persist(State(), legacy_state, {}, full=True)
    store = log.DriveLog(drives_path)
    try:
        mapping = {lid: aid for aid, (lid, _) in dec_lanes.items()}
        assert log.carry(legacy, store, mapping).drives == ("ask-a", "ask-b", "ask-c", "ask-d")
    finally:
        legacy.db.close()

    async def do_publish(_id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return await channel.publish(state[effect.data["post"]], state, effect.data.get("force", False))

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    executors = {
        "publish": do_publish,
        "run.start": noop,
        "run.follow": noop,
        "judge": noop,
        "title": noop,
        "react": noop,
        "operator.tell": noop,
    }

    async def close_drives(dr: Drives, st: log.DriveLog) -> None:
        tasks = [t for d in dr.daemons.values() for t in list(d.running)]
        for d in dr.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        st.db.close()

    async def drain(dr: Drives) -> None:
        while tasks := [t for d in dr.daemons.values() for t in list(d.running) if not t.done()]:
            await asyncio.gather(*tasks)

    assert sorted(store.db.execute("select drive, subject, kind, target from refs").fetchall()) == sorted(
        (aid, pid, "m", did) for pid, aid, did in ref_specs
    )
    monkeypatch.setattr(slack, "trail", lambda *_, **__: (_ for _ in ()).throw(AssertionError("trail walked")))
    fake.calls.clear()
    now = [100.0]
    drives1 = Drives(store, executors, now=lambda: now[0])
    try:
        # Hold ask-c unready so dec-5..dec-7 refreshes stay in SQLite inbox across crash while dec-1..dec-4 reach outbox.
        drives1.daemons["ask-c"].ready = False
        answers = {f"dec-{i}": ("Ship today" if i % 2 else "Wait for Friday") for i in range(1, 8)}
        for did, ans in answers.items():
            drives1.daemons[dec_owners[did]].submit("decision.answered", did, {"answer": ans})
        queued_c = store.queued("ask-c")
        assert {(k, s, tuple(d.items())) for _, k, s, d in queued_c} == {
            ("ref.changed", did, (("moved", True),)) for did in ("dec-5", "dec-6", "dec-7")
        }
        assert store.queued("ask-d") == [] and store.pending("ask-d") == []
    finally:
        await close_drives(drives1, store)

    # Restart #1: both inbox-queued (ask-c) and outbox-queued (ask-a, ask-b) refreshes drain once.
    store2 = log.DriveLog(drives_path)
    drives2 = Drives(store2, executors, now=lambda: now[0])
    try:
        drives2.resume()
        await drain(drives2)
        edits = fake.sent("edit")
        by_url: dict[str, list[tuple[str, ...]]] = {}
        for call in edits:
            by_url.setdefault(flag(call, "--url"), []).append(call)
        for did, ans in answers.items():
            ref = legacy_state[f"post-{did}"].ref
            assert len(by_url.get(ref, ())) == 1
            assert f"✅ *{ans}*" in texts(json.loads(flag(by_url[ref][0], "--blocks")))
        for pid in ref_ids:
            ref = legacy_state[pid].ref
            assert len(by_url.get(ref, ())) == 1
            assert flag(by_url[ref][0], "--text").startswith("ℹ️ ")
            assert buttons(json.loads(flag(by_url[ref][0], "--blocks"))) == []
        for pid in (*unrel_ids, "post-folded-b"):
            assert legacy_state[pid].ref not in by_url
        assert len(edits) == 16
        assert store2.events("ask-d") == []
        for aid in dec_lanes:
            assert store2.queued(aid) == [] and store2.pending(aid) == []
        assert not any(did in drives2.daemons["ask-b"].state.subjects for did in ("dec-1", "dec-2", "dec-3", "dec-4"))
        assert not any(did in drives2.daemons["ask-c"].state.subjects for did in ("dec-5", "dec-6", "dec-7"))
    finally:
        await close_drives(drives2, store2)

    # Restart #2: nothing repeats.
    store3 = log.DriveLog(drives_path)
    drives3 = Drives(store3, executors, now=lambda: now[0])
    try:
        drives3.resume()
        await drain(drives3)
        assert len(fake.sent("edit")) == 16
    finally:
        await close_drives(drives3, store3)


@pytest.mark.anyio
async def test_decision_with_page_delivers_rendered_picture_preserving_buttons_links_idempotency_and_privacy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    card = {
        "title": "Which WAL sync mode for CedarStore?",
        "blocks": [
            {"kind": "text", "text": "Crash tests showed 14 ms p99 write spikes under full sync."},
            {
                "kind": "table",
                "columns": ["Option", "Write p99", "Crash window"],
                "rows": [["Group commit", "3.2 ms", "0 rows"], ["Async flush", "0.8 ms", "500 ms"]],
            },
            {
                "kind": "options",
                "options": [{"label": "Group commit"}, {"label": "Async flush"}],
                "recommended": "Group commit",
                "reason": "Keeps zero-loss durability under 5 ms.",
            },
        ],
    }
    secret = "topsecretvalueXYZ"
    applet_marker = "UNTRUSTED_APPLET_MARKER"
    page_data = {
        "title": "WAL sync trade-off",
        "summary": f"Cuts p99 to 3.2 ms (Authorization: Bearer {secret}).",
        "glance": {"tone": "warn", "status": "Waiting on pick", "next": "Choose WAL sync mode"},
        "blocks": [
            {
                "kind": "custom",
                "html": f"<button data-option='Group commit'>Group commit</button><p>{applet_marker}</p>",
                "code": f"throw new Error('{applet_marker}');",
            },
            {"kind": "risk", "text": "Overturns pick if burst writers exceed 200."},
            {
                "kind": "table",
                "fold": True,
                "title": "Where the numbers come from",
                "columns": ["Measure", "Value", "Source"],
                "rows": [
                    ["Group commit p99", "3.2 ms", "bench run alpha"],
                    ["Burst writer threshold", "200", "load profile beta"],
                ],
            },
        ],
    }

    seen_sources: list[tuple[str, str]] = []
    real_draw = picture.draw

    async def spy_draw(kind: str, source: str, folder: Path) -> Path:
        seen_sources.append((kind, source))
        return await real_draw(kind, source, folder)

    monkeypatch.setattr(picture, "draw", spy_draw)
    fake = Fake()
    channel = Slack(fake, tmp_path / "pics")

    # 1. No-page case: initial decision card sends without image or Open page button.
    story = routed()
    story("decide", "ask-1", doc=card)
    dec_id, post_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    initial = await channel.publish(story.state[post_id], story.state)
    story(initial[0], initial[1], **initial[2])
    initial_blocks = json.loads(flag(fake.sent("send")[0], "--blocks"))
    assert not any(b["type"] == "image" for b in initial_blocks)
    assert [b["text"]["text"] for b in buttons(initial_blocks)] == ["Group commit", "Async flush", "Other"]

    # 2. Populating canonical decision page keeps page.about, redraws published card with real PNG, buttons & link.
    effects = story("page", "lane-a", page=f"page-{dec_id}", **page_data)
    assert story.state[f"page-{dec_id}"].about == dec_id
    assert Effect("publish", {"post": post_id}) in effects
    updated = await channel.publish(story.state[post_id], story.state)
    story(updated[0], updated[1], **updated[2])
    edit_blocks = json.loads(flag(fake.sent("edit")[0], "--blocks"))
    images = [b for b in edit_blocks if b["type"] == "image"]
    assert len(images) == 1
    png_path = Path(images[0]["image_url"])
    assert png_path.is_file() and png_path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
    assert images[0]["alt_text"] == "WAL sync trade-off"
    assert [b["text"]["text"] for b in buttons(edit_blocks)] == ["Group commit", "Async flush", "Other", "Open page"]
    assert next(b for b in buttons(edit_blocks) if b["text"]["text"] == "Open page")["url"] == pages.url(f"page-{dec_id}")
    assert actions(edit_blocks)[:2] == [(f"ccu:{dec_id}:0", "Group commit"), (f"ccu:{dec_id}:1", "Async flush")]
    assert seen_sources and all(secret not in src and applet_marker not in src for _, src in seen_sources)
    assert any("Authorization: Bearer …" in json.dumps(json.loads(src), ensure_ascii=False) for _, src in seen_sources)

    # 3. Idempotent republish sends no duplicate edit.
    again = await channel.publish(story.state[post_id], story.state)
    assert len(fake.sent("edit")) == 1 and again[2]["drawn"] == updated[2]["drawn"]

    # 4. In-flight race: page arrives before initial post.published returns -> triggers in-place edit.
    race = routed()
    race("decide", "ask-1", doc=card)
    r_dec, r_post = f"dec-{race.state.seq}", f"post-{race.state.seq}"
    stale_receipt = await Slack(Fake(), tmp_path / "pics").publish(race.state[r_post], race.state)
    assert race("page", "lane-a", page=f"page-{r_dec}", **page_data) == [Effect("judge", {"question": "advice", "about": f"page-{r_dec}"})]
    assert Effect("publish", {"post": r_post}) in race(stale_receipt[0], stale_receipt[1], **stale_receipt[2])

    # 5. Page with broken primary visual falls back to safe synthesized compare visual and records undrawn.
    fb_story = routed()
    fb_story("decide", "ask-1", doc=card)
    fb_dec, fb_post = f"dec-{fb_story.state.seq}", f"post-{fb_story.state.seq}"
    fb_story(
        "page",
        "lane-a",
        page=f"page-{fb_dec}",
        title="Fallback case",
        blocks=[
            {"kind": "diagram", "format": "mermaid", "source": "graph TD"},
            {"kind": "risk", "text": "Fallback still renders page risk."},
        ],
    )
    fb_fake = Fake()
    fb_out = await Slack(fb_fake, tmp_path / "pics").publish(fb_story.state[fb_post], fb_story.state)
    fb_blocks = json.loads(flag(fb_fake.sent("send")[0], "--blocks"))
    assert len([b for b in fb_blocks if b["type"] == "image"]) == 1
    assert len(fb_out[2]["undrawn"]) == 1

    # 6. Valid page diagram renders directly on both the decision card and a decision page link post.
    diag_story = routed()
    diag_story("decide", "ask-1", doc=card)
    d_dec, d_post = f"dec-{diag_story.state.seq}", f"post-{diag_story.state.seq}"
    diag_story(
        "page",
        d_dec,
        title="WAL flow",
        blocks=[{"kind": "diagram", "format": "mermaid", "source": "flowchart LR\n  Write --> GroupCommit"}],
    )
    d_page_post = next(p for p in diag_story.state.of(Post) if p.about == f"page-{d_dec}")
    d_fake = Fake()
    seen_sources.clear()
    await Slack(d_fake, tmp_path / "pics").publish(diag_story.state[d_post], diag_story.state)
    await Slack(d_fake, tmp_path / "pics").publish(d_page_post, diag_story.state)
    assert seen_sources and all(kind == "mermaid" for kind, _ in seen_sources)
    for sent_call in d_fake.sent("send"):
        sent_blocks = json.loads(flag(sent_call, "--blocks"))
        assert len([b for b in sent_blocks if b["type"] == "image"]) == 1
        assert {"Group commit", "Async flush", "Other", "Open page"} <= {b["text"]["text"] for b in buttons(sent_blocks)}

    # 7. Explicit card visual is preserved (no duplicate synthesized image) while keeping Open page link.
    exp_card = {
        **card,
        "blocks": [
            *card["blocks"][:-1],
            {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  Write --> WAL", "caption": "Author diagram"},
            card["blocks"][-1],
        ],
    }
    exp_story = routed()
    exp_story("decide", "ask-1", doc=exp_card)
    exp_dec, exp_post = f"dec-{exp_story.state.seq}", f"post-{exp_story.state.seq}"
    exp_story("page", "lane-a", page=f"page-{exp_dec}", **page_data)
    exp_fake = Fake()
    await Slack(exp_fake, tmp_path / "pics").publish(exp_story.state[exp_post], exp_story.state)
    exp_blocks = json.loads(flag(exp_fake.sent("send")[0], "--blocks"))
    exp_imgs = [b for b in exp_blocks if b["type"] == "image"]
    assert len(exp_imgs) == 1 and exp_imgs[0]["alt_text"] == "Author diagram"
    assert any(b["text"]["text"] == "Open page" for b in buttons(exp_blocks))


@pytest.mark.anyio
async def test_decision_page_picture_failure_refuses_silent_send_and_recovers_on_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    story = routed()
    story("decide", "ask-1", doc=QUESTION)
    dec_id, post_id = f"dec-{story.state.seq}", f"post-{story.state.seq}"
    story("page", "lane-a", page=f"page-{dec_id}", title="Release plan", blocks=[{"kind": "text", "text": "Cutover steps."}])

    async def fail_draw(kind: str, source: str, folder: Path) -> Path:
        raise picture.PictureError("chrome unavailable")

    fake = Fake()
    channel = Slack(fake, tmp_path / "pics")
    monkeypatch.setattr(picture, "draw", fail_draw)
    with pytest.raises(SlackError, match="decision page picture failed: chrome unavailable"):
        await channel.publish(story.state[post_id], story.state)
    assert fake.calls == []

    # Ordinary post without a decision page still publishes cleanly with no picture.
    say_id = story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "Build is green."}]})[0].data["post"]
    await channel.publish(story.state[say_id], story.state)
    assert not any(b["type"] == "image" for b in json.loads(flag(fake.sent("send")[0], "--blocks")))

    # Retry succeeds once picture rendering recovers, keeping the exact request key.
    story("effect.failed", "9.0", kind="publish", error="SlackError('decision page picture failed: chrome unavailable')")
    retry_effects = story("deadline.fired", post_id, deadline=story.state[post_id].wait.deadline)
    assert retry_effects == [Effect("publish", {"post": post_id})]
    png = tmp_path / "recovered.png"
    png.write_bytes(b"\x89PNG\r\n\x1a\n")

    async def ok_draw(kind: str, source: str, folder: Path) -> Path:
        return png

    monkeypatch.setattr(picture, "draw", ok_draw)
    recovered = await channel.publish(story.state[post_id], story.state)
    assert recovered[0] == "post.published" and "undrawn" not in recovered[2]
    sent_call = fake.sent("send")[-1]
    assert flag(sent_call, "--request-key") == f"{int(story.state[post_id].at * 1000)}-{slack.wire(post_id)}"
    assert [b["image_url"] for b in json.loads(flag(sent_call, "--blocks")) if b["type"] == "image"] == [str(png)]

